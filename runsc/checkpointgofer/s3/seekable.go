// Copyright 2026 The gVisor Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package s3

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/pierrec/lz4/v4"
	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
	"gvisor.dev/gvisor/pkg/sync"
)

// A pages file may be stored compressed, as a seekable file of LZ4 blocks:
// independent LZ4 blocks (lz4's doc/lz4_Block_format.md), each holding a run
// of the pages file's bytes, then a skippable frame holding the seek table of
// zstd's seekable format (zstd's
// contrib/seekable_format/zstd_seekable_compression_format.md), which says how
// many bytes each block holds stored and decompressed, and the CRC-32 (IEEE)
// of the bytes it decompresses to, and whose footer ends the file. Its
// object's key is the pages file's with compressedPagesSuffix. It is the one
// codec a FileServer reads (CompressedPages.Codec).
const (
	compressedPagesCodec  = "lz4"
	compressedPagesSuffix = ".lz4"

	seekableSkippableMagic = 0x184D2A5E
	seekableMagic          = 0x8F92EAB1
	// seekableHeaderBytes is the size of the skippable frame's header, its
	// magic and the size of what follows it.
	seekableHeaderBytes = 8
	// seekableFooterBytes is the size of the seek table's footer: the number
	// of frames, the descriptor and the magic.
	seekableFooterBytes = 9
	// seekableChecksumFlag, in the descriptor, says that each entry holds the
	// checksum of its frame's decompressed bytes, which the blocks, unlike
	// zstd's frames, have none of their own of: it is set, and the
	// descriptor's other bits, reserved, are 0.
	seekableChecksumFlag = 0x80
	// seekableEntryBytes is the size of an entry: the frame's size stored and
	// decompressed, and its checksum.
	seekableEntryBytes = 12
	// seekableMaxFrames bounds the number of frames, as zstd's own reader of
	// the format does (ZSTD_SEEKABLE_MAXFRAMES).
	seekableMaxFrames = 0x8000000

	// seekableMaxFrameBytes is the most bytes a frame may decompress to:
	// what bounds the memory of each frame in flight.
	seekableMaxFrameBytes = 4 << 20
)

// errCorruptFrames is returned by a read of a compressed pages file whose
// frames, delivered whole by the store, do not decompress to what its seek
// table says they hold, or fail their checksums; errBadSeekTable by
// one whose seek table is not one, or not the one its options describe.
// Neither is retried; both are EBADMSG (mapError).
var (
	errCorruptFrames = errors.New("the stored frames are corrupt")
	errBadSeekTable  = errors.New("the seek table is not the stored file's")
)

// seekTable holds where each frame of a seekable file begins, decompressed
// (logical) and stored (physical),
// with a last entry for the end of the last, and each frame's checksum.
type seekTable struct {
	logical   []int64
	physical  []int64
	checksums []uint32
}

// parseSeekTable parses table, the seek table that ends a seekable file of
// size bytes: the skippable frame that holds it, whole.
func parseSeekTable(table []byte, size int64) (*seekTable, error) {
	if len(table) < seekableHeaderBytes+seekableFooterBytes {
		return nil, fmt.Errorf("a seek table of %d bytes is shorter than its header and footer", len(table))
	}
	if int64(len(table)) > size {
		return nil, fmt.Errorf("a seek table of %d bytes in a file of %d", len(table), size)
	}
	footer := table[len(table)-seekableFooterBytes:]
	if binary.LittleEndian.Uint32(footer[5:]) != seekableMagic {
		return nil, errors.New("the file does not end in a seek table's footer")
	}
	if descriptor := footer[4]; descriptor != seekableChecksumFlag {
		return nil, fmt.Errorf("the seek table's descriptor is %#x, not %#x: its entries' checksums, and no reserved bits", descriptor, seekableChecksumFlag)
	}
	frames := int64(binary.LittleEndian.Uint32(footer))
	if frames > seekableMaxFrames {
		return nil, fmt.Errorf("a seek table of %d frames, more than %d", frames, seekableMaxFrames)
	}
	if want := seekableHeaderBytes + frames*seekableEntryBytes + seekableFooterBytes; int64(len(table)) != want {
		return nil, fmt.Errorf("a seek table of %d frames takes %d bytes, not %d", frames, want, len(table))
	}
	if magic, n := binary.LittleEndian.Uint32(table), int64(binary.LittleEndian.Uint32(table[4:])); magic != seekableSkippableMagic || n != int64(len(table))-seekableHeaderBytes {
		return nil, fmt.Errorf("the seek table is not a skippable frame of its size (magic %#x, size %d)", magic, n)
	}
	t := &seekTable{logical: make([]int64, frames+1), physical: make([]int64, frames+1), checksums: make([]uint32, frames)}
	for i := range frames {
		entry := table[seekableHeaderBytes+i*seekableEntryBytes:]
		stored, decompressed := int64(binary.LittleEndian.Uint32(entry)), int64(binary.LittleEndian.Uint32(entry[4:]))
		if stored == 0 || decompressed == 0 || decompressed > seekableMaxFrameBytes || stored > storedBound(decompressed) {
			return nil, fmt.Errorf("frame %d holds %d bytes stored and %d decompressed; each must hold some, at most %d decompressed, stored in at most what LZ4 takes for them", i, stored, decompressed, seekableMaxFrameBytes)
		}
		t.checksums[i] = binary.LittleEndian.Uint32(entry[8:])
		t.physical[i+1] = t.physical[i] + stored
		t.logical[i+1] = t.logical[i] + decompressed
	}
	if t.physical[frames]+int64(len(table)) != size {
		return nil, fmt.Errorf("the seek table's frames hold %d bytes of a file whose frames take %d", t.physical[frames], size-int64(len(table)))
	}
	return t, nil
}

// storedBound returns the most bytes an LZ4 block of n bytes is stored in,
// LZ4_COMPRESSBOUND's.
func storedBound(n int64) int64 {
	return n + n/255 + 16
}

// size returns the logical size of the file.
func (t *seekTable) size() int64 {
	return t.logical[len(t.logical)-1]
}

// frameAt returns the index of the frame that holds the logical byte off, or
// the number of frames if off is at or past the end of the file.
func (t *seekTable) frameAt(off int64) int {
	return sort.Search(len(t.logical)-1, func(i int) bool { return t.logical[i+1] > off })
}

// compressedFile is a pages file stored compressed, which a FileServer reads
// (FileServerOptions.CompressedPages), and its seek table, read by the first
// of its readers that needs it and kept, once read, for the FileServer's
// others.
type compressedFile struct {
	// size is the file's logical size, stored the size of its object,
	// tableBytes the size of its seek table and tableSHA256 its SHA-256, as
	// the options say them.
	size        int64
	stored      int64
	tableBytes  int64
	tableSHA256 [sha256.Size]byte

	// mu serializes the reads of the seek table: one at a time, each of a
	// reader that needs it while none has read it yet.
	mu    sync.Mutex
	table *seekTable
}

// newCompressedFile returns the compressedFile that c describes.
func newCompressedFile(c CompressedPages) (*compressedFile, error) {
	if c.Codec != compressedPagesCodec {
		return nil, fmt.Errorf("it is stored with codec %q, not %q", c.Codec, compressedPagesCodec)
	}
	f := &compressedFile{size: c.Size, stored: c.StoredSize, tableBytes: c.SeekTableBytes}
	if len(c.SeekTableSHA256) != hex.EncodedLen(sha256.Size) {
		return nil, fmt.Errorf("its seek table's SHA-256 %q is not %d bytes in lowercase hex", c.SeekTableSHA256, sha256.Size)
	}
	if _, err := hex.Decode(f.tableSHA256[:], []byte(c.SeekTableSHA256)); err != nil || c.SeekTableSHA256 != hex.EncodeToString(f.tableSHA256[:]) {
		return nil, fmt.Errorf("its seek table's SHA-256 %q is not %d bytes in lowercase hex", c.SeekTableSHA256, sha256.Size)
	}
	return f, nil
}

// readFramesOf has r read f, the file it reads, as stored compressed, and
// begins to read its seek table in the background, so that opening the file
// waits for no GET and its first read finds the table read, as a rule. r must
// not be used yet.
//
// r's reads hold a frame in flight per slot: one each that a GET is
// delivering, and as many as can be decoded at once besides, so that every
// GET delivers as decoding goes on.
func (r *Reader) readFramesOf(f *compressedFile) {
	r.compressed = f
	r.size.Store(f.size)
	r.slots = make(chan *frameSlot, cap(r.subs)+cap(r.fs.decoding))
	for range cap(r.slots) {
		r.slots <- &frameSlot{}
	}
	go r.seekTable(r.fs.ctx)
}

// seekTable returns the seek table of r's compressed file, read with one GET
// of it if no reader of the file has read it yet. A table read and checked is
// kept for every reader of the file; a failure is not, so that the next read
// of the file reads it again, as read retries a GET that fails as one may that
// succeeds later.
func (r *Reader) seekTable(ctx context.Context) (*seekTable, error) {
	f := r.compressed
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.table != nil {
		return f.table, nil
	}
	t, err := r.readSeekTable(ctx, f)
	if err != nil {
		return nil, err
	}
	f.table = t
	return t, nil
}

// readSeekTable reads the seek table of f, r's file, with one GET of the
// object's last f.tableBytes bytes, and checks that it is the one of
// f.tableSHA256 and says the file holds f.size bytes. Errors of the GET are the
// client's, which read maps; a table that is not one, or not the file's, is
// errBadSeekTable.
func (r *Reader) readSeekTable(ctx context.Context, f *compressedFile) (*seekTable, error) {
	ctx, cancel := context.WithTimeout(ctx, r.retry.deadline(uint64(f.tableBytes)))
	defer cancel()
	at := f.stored - f.tableBytes
	in := &s3.GetObjectInput{
		Bucket: aws.String(r.obj.bucket),
		Key:    aws.String(r.obj.key),
		Range:  aws.String(fmt.Sprintf("bytes=%d-%d", at, f.stored-1)),
	}
	if r.etag != "" {
		in.IfMatch = aws.String(r.etag)
	}
	if r.served != nil {
		r.served.get()
	}
	var optFns []func(*s3.Options)
	if r.whileRunning {
		// Made once by the client, as read retries it after a backoff of its own.
		optFns = append(optFns, func(o *s3.Options) { o.RetryMaxAttempts = 1 })
	}
	out, err := r.fs.getObject(ctx, r.path, r.obj, in, optFns...)
	if err != nil {
		return nil, err
	}
	defer out.Body.Close()
	table, err := io.ReadAll(io.LimitReader(out.Body, f.tableBytes))
	if err != nil {
		return nil, fmt.Errorf("%w: the seek table's: %v", errShortBody, err)
	}
	if int64(len(table)) != f.tableBytes {
		return nil, fmt.Errorf("%w: the seek table's, %d bytes of %d", errShortBody, len(table), f.tableBytes)
	}
	if want := fmt.Sprintf("bytes %d-%d/%d", at, f.stored-1, f.stored); aws.ToString(out.ContentRange) != want {
		return nil, fmt.Errorf("%s: %w: the store answered its GET with Content-Range %q, not %q", r.obj, errBadSeekTable, aws.ToString(out.ContentRange), want)
	}
	if sum := sha256.Sum256(table); sum != f.tableSHA256 {
		return nil, fmt.Errorf("%s: %w: its SHA-256 is %x, not %x", r.obj, errBadSeekTable, sum, f.tableSHA256)
	}
	t, err := parseSeekTable(table, f.stored)
	if err != nil {
		return nil, fmt.Errorf("%s: %w: %v", r.obj, errBadSeekTable, err)
	}
	if t.size() != f.size {
		return nil, fmt.Errorf("%s: %w: it says the file holds %d bytes, not %d", r.obj, errBadSeekTable, t.size(), f.size)
	}
	return t, nil
}

// frameSlot holds a frame of a compressed file in flight, from the GET that
// delivers it to the read that delivers its bytes: its stored bytes, and the
// bytes they decode to or why they do not. A Reader's slots are reused, each
// buffer growing to the largest frame's.
type frameSlot struct {
	in  []byte
	out []byte
	// err is why the frame is not as the seek table says, and took how long
	// decoding it took.
	err  error
	took time.Duration
	// done is closed as the frame is decoded, or fails to be.
	done chan struct{}
}

// decode decodes frame i of r's compressed file, whose seek table is t, from
// s.in into s.out, with one of its FileServer's decoding tokens, and closes
// s.done: the frame must decode to exactly the bytes its entry says it holds,
// of its entry's checksum.
func (r *Reader) decode(s *frameSlot, t *seekTable, i int) {
	defer close(s.done)
	r.fs.decoding <- struct{}{}
	defer func() { <-r.fs.decoding }()
	stored, bytes := t.physical[i+1]-t.physical[i], t.logical[i+1]-t.logical[i]
	if int64(cap(s.out)) < bytes {
		s.out = make([]byte, bytes)
	}
	s.out = s.out[:bytes]
	begun := time.Now()
	// A block that would decode to more fails: s.out holds no more.
	n, err := lz4.UncompressBlock(s.in[:stored], s.out)
	switch {
	case err != nil:
		s.err = fmt.Errorf("frame %d: %v", i, err)
	case int64(n) != bytes:
		s.err = fmt.Errorf("frame %d decodes to %d bytes, where the seek table says %d", i, n, bytes)
	case crc32.ChecksumIEEE(s.out[:n]) != t.checksums[i]:
		s.err = fmt.Errorf("frame %d decodes to bytes of CRC-32 %#08x, where the seek table says %#08x", i, crc32.ChecksumIEEE(s.out[:n]), t.checksums[i])
	}
	s.took = time.Since(begun)
}

// frames reads the frames first to last of a compressed file, whose seek
// table is t, from body, which holds them back to back from the first's
// start, and gives the bytes they decode to, in order, a frame at a time: each
// read whole, of the size its table entry says it is stored in, then decoded
// alone, to the size and checksum its entry says, before any byte of it is
// given. So a body cut short ends at the
// start of a frame (cut), and a frame that is not as the table says fails
// (corrupt), however its neighbours compensate.
//
// A goroutine of its own (fetch) reads the body as fast as it arrives, while
// the frames read are decoded, each by a goroutine of its own, as many at once
// as the FileServer has decoding tokens; a frame read waits for a slot of the
// Reader's, so that it holds no more frames in flight than it has slots.
type frames struct {
	r      *Reader
	t      *seekTable
	body   io.Reader
	closer io.Closer

	// ordered holds the slots of the frames read, in order, until the read
	// delivers them, and is closed once fetch reads no more. stop, closed,
	// has fetch read no more.
	ordered chan *frameSlot
	stop    chan struct{}
	// cut is why fetch read no more before the last frame, which it sets
	// before it closes ordered.
	cut error

	// cur is the slot of the frame whose bytes are given, from pos.
	cur *frameSlot
	pos int
	// corrupt is why the frames could not be given: one is not as the seek
	// table says.
	corrupt error
	// decoding is how long decoding the frames given took.
	decoding time.Duration
}

// newFrames returns the frames first to last of r's compressed file, whose
// seek table is t, from body, which holds them back to back and which closer
// closes. Their bytes are given by their Read, and close must be called once
// they are no longer read.
func (r *Reader) newFrames(body io.Reader, closer io.Closer, t *seekTable, first, last int) *frames {
	f := &frames{
		r:       r,
		t:       t,
		body:    body,
		closer:  closer,
		ordered: make(chan *frameSlot, cap(r.slots)),
		stop:    make(chan struct{}),
	}
	go f.fetch(first, last)
	return f
}

// fetch reads the frames first to last from f's body, each into a slot of f's
// Reader, which it then has decoded, until it reads the last, f.stop is closed
// or the body ends.
func (f *frames) fetch(first, last int) {
	defer close(f.ordered)
	for i := first; i <= last; i++ {
		var s *frameSlot
		select {
		case s = <-f.r.slots:
		case <-f.stop:
			return
		}
		stored := f.t.physical[i+1] - f.t.physical[i]
		if int64(cap(s.in)) < stored {
			s.in = make([]byte, stored)
		}
		if _, err := io.ReadFull(f.body, s.in[:stored]); err != nil {
			f.r.slots <- s
			f.cut = fmt.Errorf("frame %d: %w", i, err)
			return
		}
		s.err, s.done = nil, make(chan struct{})
		go f.r.decode(s, f.t, i)
		// Never blocks: ordered holds as many slots as there are.
		f.ordered <- s
	}
}

// Read implements io.Reader.Read.
func (f *frames) Read(b []byte) (int, error) {
	for f.cur == nil || f.pos == len(f.cur.out) {
		if f.corrupt != nil {
			return 0, f.corrupt
		}
		f.release()
		s, ok := <-f.ordered
		if !ok {
			if f.cut != nil {
				return 0, f.cut
			}
			return 0, io.EOF
		}
		<-s.done
		f.cur, f.pos = s, 0
		f.decoding += s.took
		if s.err != nil {
			f.corrupt = s.err
			return 0, f.corrupt
		}
	}
	n := copy(b, f.cur.out[f.pos:])
	f.pos += n
	return n, nil
}

// release returns the slot of the frame given, if any, to f's Reader.
func (f *frames) release() {
	if f.cur != nil {
		f.r.slots <- f.cur
		f.cur = nil
	}
}

// close has f read no more, closing its body, and returns its slots to its
// Reader once the frames in them are decoded.
func (f *frames) close() {
	close(f.stop)
	f.closer.Close()
	f.release()
	for s := range f.ordered {
		<-s.done
		f.r.slots <- s
	}
}

// readFrames reads up to total bytes of r's compressed file at the logical
// offset off, which is within it, into dst, with one GET of the frames that
// hold them, decoded as they arrive (frames). As readOnce, it returns io.EOF
// if the file ends before them. A body that ends before its frames do is
// errShortBody, the bytes delivered those of the frames it held whole, which
// read continues from the frame that holds the next byte; frames that arrive
// and do not decode, or not to what the seek table says each holds, are
// errCorruptFrames. The seek table's GET, where it is not read yet, fails as a
// read's GET does.
func (r *Reader) readFrames(ctx context.Context, off int64, total uint64, dst *stateio.LocalClientRanges, s *readState, kind stateio.ReadKind, worker int) (n uint64, err error) {
	t, err := r.seekTable(ctx)
	if err != nil {
		return 0, err
	}
	want := min(total, uint64(t.size()-off))
	first, last := t.frameAt(off), t.frameAt(off+int64(want)-1)
	from, to := t.physical[first], t.physical[last+1]
	ctx, cancel := context.WithTimeout(ctx, r.retry.deadline(uint64(to-from)))
	defer cancel()
	var (
		answered time.Time
		fr       *frames
	)
	if r.trace {
		begun := time.Now()
		defer func() {
			var decoding time.Duration
			if fr != nil {
				decoding = fr.decoding
			}
			r.gets.Add(1)
			r.bytes.Add(n)
			log.Infof("S3 read trace: %s %s off %d bytes %d got %d stored %d-%d worker %d begun %d answered %d ended %d decoding %d err %v", r.obj, kind, off, total, n, from, to, worker, begun.UnixNano(), answered.UnixNano(), time.Now().UnixNano(), decoding.Nanoseconds(), err)
		}()
	}
	var optFns []func(*s3.Options)
	if r.whileRunning {
		optFns = append(optFns, func(o *s3.Options) { o.RetryMaxAttempts = 1 })
		s.watch(pagesRetryWatchdogTimeout)
		defer s.unwatch()
	}
	in := &s3.GetObjectInput{
		Bucket: aws.String(r.obj.bucket),
		Key:    aws.String(r.obj.key),
		Range:  aws.String(fmt.Sprintf("bytes=%d-%d", from, to-1)),
	}
	if r.etag != "" {
		in.IfMatch = aws.String(r.etag)
	}
	if r.served != nil {
		r.served.get()
	}
	out, err := r.fs.getObject(ctx, r.path, r.obj, in, optFns...)
	answered = time.Now()
	if err != nil {
		return 0, err
	}
	body := io.Reader(out.Body)
	if r.whileRunning {
		s.progress()
		body = progressReader{body, s}
	}
	fr = r.newFrames(body, out.Body, t, first, last)
	defer fr.close()
	var readErr error
	if _, readErr = io.CopyN(io.Discard, fr, off-t.logical[first]); readErr == nil {
		// The bytes of the pages file delivered are those served, as of a
		// file stored as it is.
		delivered := io.Reader(fr)
		if r.served != nil {
			counted := r.served.count(fr, r.path, off)
			defer counted.flush()
			delivered = counted
		}
		if r.cacheFile != nil {
			n, readErr = r.readCached(delivered, dst, off, want)
		} else {
			n, readErr = readInto(delivered, dst, 0, want)
		}
	}
	switch {
	case readErr == nil && n == total:
		return n, nil
	case readErr == nil:
		return n, io.EOF
	case fr.corrupt != nil:
		log.Warningf("s3: frames %d-%d of %s, bytes %d-%d of the object, are not as its seek table says: %v", first, last, r.obj, from, to-1, fr.corrupt)
		return n, fmt.Errorf("%s: %w: %v", r.obj, errCorruptFrames, fr.corrupt)
	default:
		return n, fmt.Errorf("%w after %d of %d bytes: %v", errShortBody, n, want, readErr)
	}
}

// decodingCPUs returns how many frames a FileServer decodes at once: as many
// as the CPUs its process may use, the least of GOMAXPROCS and the CPU limit of
// its cgroup (cgroupCPUs), which GOMAXPROCS need not reflect: a restore under
// a limit of 2 CPUs found it 4.
func decodingCPUs() int {
	n := runtime.GOMAXPROCS(0)
	self, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		log.Warningf("s3: decoding as many frames at once as GOMAXPROCS, %d: reading the process's cgroup: %v", n, err)
		return n
	}
	cpus, err := cgroupCPUs(self, "/sys/fs/cgroup")
	if err != nil {
		log.Warningf("s3: decoding as many frames at once as GOMAXPROCS, %d: %v", n, err)
		return n
	}
	if cpus > 0 {
		n = min(n, cpus)
	}
	return n
}

// cgroupCPUs returns how many CPUs the cgroup v2 cgroup that self, the
// contents of a process's /proc/<pid>/cgroup, names may use, its hierarchy
// mounted at root: the least of its own and its ancestors' cpu.max limits,
// quota over period rounded up, or 0 if none limits it or the process is in no
// cgroup v2 cgroup.
func cgroupCPUs(self []byte, root string) (int, error) {
	var dir string
	found := false
	for _, line := range strings.Split(string(self), "\n") {
		if p, ok := strings.CutPrefix(line, "0::"); ok {
			dir, found = p, true
			break
		}
	}
	if !found {
		return 0, nil
	}
	cpus := 0
	for dir = path.Clean("/" + dir); ; dir = path.Dir(dir) {
		file := path.Join(root, dir, "cpu.max")
		b, err := os.ReadFile(file)
		switch {
		case errors.Is(err, os.ErrNotExist):
		case err != nil:
			return 0, fmt.Errorf("reading %s: %w", file, err)
		default:
			fields := strings.Fields(string(b))
			if len(fields) != 2 {
				return 0, fmt.Errorf("%s is %q, not a quota and a period", file, b)
			}
			if fields[0] != "max" {
				quota, qerr := strconv.ParseUint(fields[0], 10, 63)
				period, perr := strconv.ParseUint(fields[1], 10, 63)
				if qerr != nil || perr != nil || quota == 0 || period == 0 {
					return 0, fmt.Errorf("%s is %q, not a quota and a period", file, b)
				}
				n := int(math.Ceil(float64(quota) / float64(period)))
				if cpus == 0 || n < cpus {
					cpus = n
				}
			}
		}
		if dir == "/" {
			return cpus, nil
		}
	}
}
