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
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pierrec/lz4/v4"
	"golang.org/x/sys/unix"
	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointfiles"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
	"gvisor.dev/gvisor/runsc/checkpointgofer/s3/s3test"
)

// testFrameBytes is the size of the frames of the test's compressed pages
// files, decompressed: small, so that reads of a few pages cross several.
const testFrameBytes = 4096

// TestParseSeekTable checks that a seek table is parsed into where each frame
// begins, logically and as stored, and each frame's checksum.
func TestParseSeekTable(t *testing.T) {
	data := testObject(3*testFrameBytes + 100)
	file, tableBytes := s3test.Seekable(t, data, testFrameBytes)
	table, err := parseSeekTable(file[int64(len(file))-tableBytes:], int64(len(file)))
	if err != nil {
		t.Fatalf("parseSeekTable: %v", err)
	}
	if got, want := table.logical, []int64{0, testFrameBytes, 2 * testFrameBytes, 3 * testFrameBytes, int64(len(data))}; !slices.Equal(got, want) {
		t.Errorf("logical offsets %v, want %v", got, want)
	}
	if got := table.physical[len(table.physical)-1]; got != int64(len(file))-tableBytes {
		t.Errorf("frames end at %d, want %d", got, int64(len(file))-tableBytes)
	}
	// Each frame decodes, alone, to its bytes, of its checksum.
	for i := 0; i+1 < len(table.logical); i++ {
		got := make([]byte, table.logical[i+1]-table.logical[i])
		n, err := lz4.UncompressBlock(file[table.physical[i]:table.physical[i+1]], got)
		if want := data[table.logical[i]:table.logical[i+1]]; err != nil || n != len(want) || !bytes.Equal(got, want) || table.checksums[i] != crc32.ChecksumIEEE(want) {
			t.Errorf("frame %d decodes to %d bytes, %v, checksum %#08x; want its own", i, n, err, table.checksums[i])
		}
	}
}

// TestParseSeekTableRefuses checks that a seek table that is not one, or does
// not describe the file it ends, is refused.
func TestParseSeekTableRefuses(t *testing.T) {
	data := testObject(3 * testFrameBytes)
	file, tableBytes := s3test.Seekable(t, data, testFrameBytes)
	table := file[int64(len(file))-tableBytes:]
	size := int64(len(file))
	footer := len(table) - seekableFooterBytes
	for _, tc := range []struct {
		name string
		// change changes a copy of table, and returns the size of the file
		// it ends.
		change func(b []byte) ([]byte, int64)
		want   string
	}{
		{name: "too short", change: func(b []byte) ([]byte, int64) { return b[len(b)-seekableFooterBytes:], size }, want: "shorter than its header and footer"},
		{name: "longer than the file", change: func(b []byte) ([]byte, int64) { return b, int64(len(b)) - 1 }, want: "in a file of"},
		{name: "no footer's magic", change: func(b []byte) ([]byte, int64) { b[len(b)-1] ^= 1; return b, size }, want: "does not end in a seek table's footer"},
		{name: "reserved bits", change: func(b []byte) ([]byte, int64) { b[footer+4] |= 0x01; return b, size }, want: "descriptor"},
		{name: "no checksums", change: func(b []byte) ([]byte, int64) { b[footer+4] = 0; return b, size }, want: "descriptor"},
		{name: "too many frames", change: func(b []byte) ([]byte, int64) {
			binary.LittleEndian.PutUint32(b[footer:], seekableMaxFrames+1)
			return b, size
		}, want: "more than"},
		{name: "frames the table does not hold", change: func(b []byte) ([]byte, int64) {
			binary.LittleEndian.PutUint32(b[footer:], 4)
			return b, size
		}, want: "a seek table of 4 frames takes"},
		{name: "no skippable frame", change: func(b []byte) ([]byte, int64) { b[0] ^= 1; return b, size }, want: "not a skippable frame"},
		{name: "a skippable frame of another size", change: func(b []byte) ([]byte, int64) { b[4]++; return b, size }, want: "not a skippable frame"},
		{name: "an empty frame", change: func(b []byte) ([]byte, int64) {
			binary.LittleEndian.PutUint32(b[seekableHeaderBytes+seekableEntryBytes+4:], 0)
			return b, size
		}, want: "frame 1 holds"},
		{name: "a frame too large", change: func(b []byte) ([]byte, int64) {
			binary.LittleEndian.PutUint32(b[seekableHeaderBytes+4:], seekableMaxFrameBytes+1)
			return b, size
		}, want: "frame 0 holds"},
		{name: "frames that do not fill the file", change: func(b []byte) ([]byte, int64) { return b, size + 1 }, want: "frames hold"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, n := tc.change(bytes.Clone(table))
			if _, err := parseSeekTable(b, n); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("parseSeekTable: %v, want an error saying %q", err, tc.want)
			}
		})
	}
}

// FuzzParseSeekTable checks that parseSeekTable never panics, and that what it
// accepts describes frames that fill the file before the table, in order.
func FuzzParseSeekTable(f *testing.F) {
	file, tableBytes := s3test.Seekable(f, testObject(3*testFrameBytes+5), testFrameBytes)
	f.Add(file[int64(len(file))-tableBytes:], int64(len(file)))
	f.Fuzz(func(t *testing.T, table []byte, size int64) {
		st, err := parseSeekTable(table, size)
		if err != nil {
			return
		}
		for i := 0; i+1 < len(st.logical); i++ {
			if st.logical[i+1] <= st.logical[i] || st.physical[i+1] <= st.physical[i] {
				t.Fatalf("frame %d is empty: %v, %v", i, st.logical, st.physical)
			}
		}
		if st.physical[len(st.physical)-1]+int64(len(table)) != size {
			t.Fatalf("frames end at %d of a file of %d with a table of %d", st.physical[len(st.physical)-1], size, len(table))
		}
	})
}

// TestSeekTableFrameAt checks that the frame of each logical offset is the one
// that holds it, and that offsets at or past the end are the frame count.
func TestSeekTableFrameAt(t *testing.T) {
	st := &seekTable{logical: []int64{0, 10, 20, 25}, physical: []int64{0, 3, 6, 8}}
	for _, tc := range []struct {
		off  int64
		want int
	}{{0, 0}, {9, 0}, {10, 1}, {19, 1}, {20, 2}, {24, 2}, {25, 3}, {1000, 3}} {
		if got := st.frameAt(tc.off); got != tc.want {
			t.Errorf("frameAt(%d) = %d, want %d", tc.off, got, tc.want)
		}
	}
}

// compressedPagesStore returns a store holding pages as the compressed pages
// file at path under "image/", and the options that tell a FileServer of it.
func compressedPagesStore(t *testing.T, path string, pages []byte) (*s3test.Store, []byte, FileServerOptions) {
	t.Helper()
	file, tableBytes := s3test.Seekable(t, pages, testFrameBytes)
	s := s3test.NewStore(t)
	s.SetObject("image/"+path+compressedPagesSuffix, file)
	return s, file, FileServerOptions{
		AllowCheckpointReads: true,
		ObjectPrefix:         "image/",
		CompressedPages: map[string]CompressedPages{
			path: compressedPagesOf(pages, file, tableBytes),
		},
	}
}

// compressedPagesOf returns the options of file, pages stored compressed, whose
// seek table takes tableBytes.
func compressedPagesOf(pages, file []byte, tableBytes int64) CompressedPages {
	return CompressedPages{Codec: compressedPagesCodec, Size: int64(len(pages)), StoredSize: int64(len(file)), SeekTableBytes: tableBytes, SeekTableSHA256: s3test.SeekTableSHA256(file, tableBytes)}
}

// storedRange returns the Range header of a GET of the frames first to last
// of file, whose seek table takes tableBytes.
func storedRange(t *testing.T, file []byte, tableBytes int64, first, last int) string {
	t.Helper()
	st, err := parseSeekTable(file[int64(len(file))-tableBytes:], int64(len(file)))
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("bytes=%d-%d", st.physical[first], st.physical[last+1]-1)
}

// framesRequests returns the requests of reqs other than the GET of the seek
// table of file, which takes tableBytes: those of frames.
func framesRequests(reqs []s3test.Request, file []byte, tableBytes int64) []s3test.Request {
	table := fmt.Sprintf("bytes=%d-%d", int64(len(file))-tableBytes, len(file)-1)
	return slices.DeleteFunc(reqs, func(req s3test.Request) bool { return req.Range == table })
}

// TestCompressedPagesRead checks that a pages file stored compressed is read
// as the file it holds: its seek table with one GET of it, and each read with
// one GET of the frames that hold its bytes, within a frame, across frames,
// to its last, shorter, frame, and at and past its end, where reads end
// without a GET.
func TestCompressedPagesRead(t *testing.T) {
	layerPages := checkpointimage.LayerPath(checkpointimage.Digest{1}, checkpointfiles.PagesFileName)
	pages := testObject(5*testFrameBytes + 1000)
	s, file, opts := compressedPagesStore(t, layerPages, pages)
	tableBytes := opts.CompressedPages[layerPages].SeekTableBytes
	r := openRead(t, newTestFileServer(t, s, opts), layerPages)

	for _, tc := range []struct {
		name        string
		off         int64
		bufs        []int
		wantN       int
		wantErr     error
		first, last int
	}{
		{name: "within a frame", off: testFrameBytes + 100, bufs: []int{200}, wantN: 200, first: 1, last: 1},
		{name: "across three frames, as a readv", off: testFrameBytes - 10, bufs: []int{1000, testFrameBytes + 20}, wantN: testFrameBytes + 1020, first: 0, last: 2},
		{name: "to the end, through the last frame", off: 4*testFrameBytes + 500, bufs: []int{testFrameBytes + 500}, wantN: testFrameBytes + 500, first: 4, last: 5},
		{name: "across the end", off: int64(len(pages)) - 10, bufs: []int{100}, wantN: 10, wantErr: io.EOF, first: 5, last: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bufs := make([][]byte, len(tc.bufs))
			for i, n := range tc.bufs {
				bufs[i] = make([]byte, n)
			}
			before := len(framesRequests(s.Requests(), file, tableBytes))
			c := read(t, r, tc.off, bufs...)
			got := bytes.Join(bufs, nil)[:c.N]
			if c.N != uint64(tc.wantN) || c.Err != tc.wantErr || !bytes.Equal(got, pages[tc.off:tc.off+int64(tc.wantN)]) {
				t.Errorf("read at %d: %d bytes, %v; want %d bytes of the pages, %v", tc.off, c.N, c.Err, tc.wantN, tc.wantErr)
			}
			reqs := framesRequests(s.Requests(), file, tableBytes)[before:]
			if len(reqs) != 1 || reqs[0].Range != storedRange(t, file, tableBytes, tc.first, tc.last) {
				t.Errorf("requests %+v, want one GET of frames %d-%d, %s", reqs, tc.first, tc.last, storedRange(t, file, tableBytes, tc.first, tc.last))
			}
		})
	}
	before := len(s.Requests())
	for _, off := range []int64{int64(len(pages)), int64(len(pages)) + testFrameBytes} {
		if c := read(t, r, off, make([]byte, 100)); c.N != 0 || c.Err != io.EOF {
			t.Errorf("read at %d: %d bytes, %v; want 0 bytes, EOF", off, c.N, c.Err)
		}
	}
	if got := len(s.Requests()) - before; got != 0 {
		t.Errorf("%d requests for reads at or past the end, want none", got)
	}
	// The seek table was read once, with the first read, whole.
	var tableGets []string
	for _, req := range s.Requests() {
		if req.Range == fmt.Sprintf("bytes=%d-%d", int64(len(file))-tableBytes, len(file)-1) {
			tableGets = append(tableGets, req.Key)
		}
	}
	if len(tableGets) != 1 || tableGets[0] != "image/"+layerPages+compressedPagesSuffix {
		t.Errorf("GETs of the seek table: %q, want one of %s", tableGets, "image/"+layerPages+compressedPagesSuffix)
	}
}

// TestCompressedPagesSeekTableOnce checks that the readers of a compressed
// pages file that a FileServer opens share its seek table, read once with the
// file's ETag, and that its other files are read as before.
func TestCompressedPagesSeekTableOnce(t *testing.T) {
	pages := testObject(3 * testFrameBytes)
	s, file, opts := compressedPagesStore(t, checkpointfiles.PagesFileName, pages)
	state := testObject(1000)
	s.SetObject("image/"+checkpointfiles.StateFileName, state)
	etag := s3test.ETag(file)
	opts.ETags = map[string]string{checkpointfiles.PagesFileName: etag}
	srv := newTestFileServer(t, s, opts)
	for i := 0; i < 3; i++ {
		buf := make([]byte, testFrameBytes)
		if c := read(t, openRead(t, srv, checkpointfiles.PagesFileName), int64(i)*testFrameBytes, buf); c.N != testFrameBytes || c.Err != nil || !bytes.Equal(buf, pages[i*testFrameBytes:(i+1)*testFrameBytes]) {
			t.Errorf("read of frame %d by reader %d: %d bytes, %v", i, i, c.N, c.Err)
		}
	}
	buf := make([]byte, len(state))
	if c := read(t, openRead(t, srv, checkpointfiles.StateFileName), 0, buf); c.N != uint64(len(state)) || c.Err != nil || !bytes.Equal(buf, state) {
		t.Errorf("read of the state file: %d bytes, %v", c.N, c.Err)
	}
	var gets []string
	for _, req := range s.Requests() {
		if req.Key == "image/"+checkpointfiles.PagesFileName+compressedPagesSuffix {
			gets = append(gets, req.Range)
			if req.IfMatch != etag {
				t.Errorf("GET %s with If-Match %q, want %q", req.Range, req.IfMatch, etag)
			}
		}
	}
	if len(gets) != 4 {
		t.Errorf("GETs of the compressed pages file: %q, want the seek table's and one per read", gets)
	}
}

// TestCompressedPagesShortBody checks that a read whose answer ends early
// continues with a GET from the frame that holds the next byte it did not
// deliver.
func TestCompressedPagesShortBody(t *testing.T) {
	pages := testObject(4 * testFrameBytes)
	s, file, opts := compressedPagesStore(t, checkpointfiles.PagesFileName, pages)
	tableBytes := opts.CompressedPages[checkpointfiles.PagesFileName].SeekTableBytes
	st, err := parseSeekTable(file[int64(len(file))-tableBytes:], int64(len(file)))
	if err != nil {
		t.Fatal(err)
	}
	s.Fault = func(w http.ResponseWriter, r *http.Request, op string, n int) bool {
		// The first GET is the seek table's; the second, of every frame,
		// ends within the third.
		if op != "GetObject" || n != 1 {
			return false
		}
		cut := st.physical[2] + 2
		s3test.ResetConnection(t, w, fmt.Sprintf("HTTP/1.1 206 Partial Content\r\nContent-Length: %d\r\nContent-Range: bytes 0-%d/%d\r\n\r\n%s", st.physical[4], st.physical[4]-1, len(file), file[:cut]))
		return true
	}
	r := openRead(t, newTestFileServer(t, s, opts), checkpointfiles.PagesFileName)
	buf := make([]byte, len(pages))
	if c := read(t, r, 0, buf); c.N != uint64(len(pages)) || c.Err != nil || !bytes.Equal(buf, pages) {
		t.Errorf("read: %d bytes, %v; want the pages", c.N, c.Err)
	}
	reqs := s.Requests()
	if len(reqs) != 3 {
		t.Fatalf("%d requests, want 3: %+v", len(reqs), reqs)
	}
	if got, want := reqs[2].Range, storedRange(t, file, tableBytes, 2, 3); got != want {
		t.Errorf("the GET after the short body asked %q, want %q, from the frame of the next byte", got, want)
	}
}

// TestCompressedPagesCorrupt checks that frames that arrive whole and do not
// decode fail the read, at once, with EBADMSG, whether or not pages reads retry
// while the sandbox runs; and that a seek table that does not describe the
// file the options say fails every read of it.
func TestCompressedPagesCorrupt(t *testing.T) {
	pages := testObject(3 * testFrameBytes)
	for _, whileRunning := range []bool{false, true} {
		t.Run(fmt.Sprintf("while running %v", whileRunning), func(t *testing.T) {
			s, file, opts := compressedPagesStore(t, checkpointfiles.PagesFileName, pages)
			opts.PagesRetryWhileRunning = whileRunning
			st, err := parseSeekTable(file[int64(len(file))-opts.CompressedPages[checkpointfiles.PagesFileName].SeekTableBytes:], int64(len(file)))
			if err != nil {
				t.Fatal(err)
			}
			corrupt := bytes.Clone(file)
			// The last byte of frame 1, a literal, which only its checksum catches.
			corrupt[st.physical[2]-1] ^= 0xff
			s.SetObject("image/"+checkpointfiles.PagesFileName+compressedPagesSuffix, corrupt)
			r := openRead(t, newTestFileServer(t, s, opts), checkpointfiles.PagesFileName)
			if c := read(t, r, 0, make([]byte, testFrameBytes)); c.N != testFrameBytes || c.Err != nil {
				t.Errorf("read of frame 0: %d bytes, %v; want it whole", c.N, c.Err)
			}
			before := len(s.Requests())
			c := read(t, r, testFrameBytes+10, make([]byte, 10))
			if !errors.Is(c.Err, unix.EBADMSG) || !strings.Contains(c.Err.Error(), errCorruptFrames.Error()) {
				t.Errorf("read within the corrupt frame: %d bytes, %v; want EBADMSG, corrupt frames", c.N, c.Err)
			}
			if got := len(s.Requests()) - before; got != 1 {
				t.Errorf("%d requests, want 1: not retried", got)
			}
		})
	}
	// A read of a frame's first bytes fails as well: the frame is decoded and
	// checked whole before any of its bytes is given.
	t.Run("a large frame changed at its end", func(t *testing.T) {
		const frameBytes = 256 << 10
		pages := testObject(2 * frameBytes)
		file, tableBytes := s3test.Seekable(t, pages, frameBytes)
		st, err := parseSeekTable(file[int64(len(file))-tableBytes:], int64(len(file)))
		if err != nil {
			t.Fatal(err)
		}
		corrupt := bytes.Clone(file)
		corrupt[st.physical[1]-1] ^= 0xff
		s := s3test.NewStore(t)
		s.SetObject(checkpointfiles.PagesFileName+compressedPagesSuffix, corrupt)
		r := openRead(t, newTestFileServer(t, s, FileServerOptions{
			AllowCheckpointReads: true,
			CompressedPages:      map[string]CompressedPages{checkpointfiles.PagesFileName: compressedPagesOf(pages, file, tableBytes)},
		}), checkpointfiles.PagesFileName)
		if c := read(t, r, 0, make([]byte, 10)); !errors.Is(c.Err, unix.EBADMSG) || !strings.Contains(c.Err.Error(), errCorruptFrames.Error()) {
			t.Errorf("read of the corrupt frame's first bytes: %d bytes, %v; want EBADMSG, corrupt frames", c.N, c.Err)
		}
		if c := read(t, r, frameBytes, make([]byte, 10)); c.N != 10 || c.Err != nil {
			t.Errorf("read of the next frame: %d bytes, %v; want it", c.N, c.Err)
		}
	})
	for _, tc := range []struct {
		name   string
		change func(c *CompressedPages)
		want   string
	}{
		{name: "another size", change: func(c *CompressedPages) { c.Size++ }, want: "says the file holds"},
		{name: "another seek table's size", change: func(c *CompressedPages) { c.SeekTableBytes += 8 }, want: "SHA-256"},
		{name: "another seek table", change: func(c *CompressedPages) { c.SeekTableSHA256 = strings.Repeat("0", 64) }, want: "SHA-256"},
		{name: "another stored size", change: func(c *CompressedPages) { c.StoredSize-- }, want: "Content-Range"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, opts := compressedPagesStore(t, checkpointfiles.PagesFileName, pages)
			c := opts.CompressedPages[checkpointfiles.PagesFileName]
			tc.change(&c)
			opts.CompressedPages[checkpointfiles.PagesFileName] = c
			r := openRead(t, newTestFileServer(t, s, opts), checkpointfiles.PagesFileName)
			for i := 0; i < 2; i++ {
				if c := read(t, r, 0, make([]byte, 10)); c.N != 0 || !errors.Is(c.Err, unix.EBADMSG) || !strings.Contains(c.Err.Error(), tc.want) {
					t.Errorf("read %d: %d bytes, %v; want EBADMSG saying %q", i, c.N, c.Err, tc.want)
				}
			}
		})
	}
}

// TestCompressedPagesServedAndCached checks that the bytes of a compressed
// pages file that a FileServer reads are counted as the bytes of the pages
// file they deliver, each once, as those of one stored as it is, and are cached
// as the file they hold, at their offsets in it, those a restore reads and
// those that completing the cache reads for itself.
func TestCompressedPagesServedAndCached(t *testing.T) {
	pages, meta := cacheTestImage(t, cacheTestPages)
	s, _, opts := compressedPagesStore(t, checkpointfiles.PagesFileName, pages)
	s.SetObject("image/"+checkpointfiles.PagesMetadataFileName, meta)
	dir, cacheDir := cacheTestDir(t, int64(len(pages)))
	opts.CacheDir = cacheDir
	opts.ServedFile = filepath.Join(t.TempDir(), "served")
	srv := newTestFileServer(t, s, opts)
	// The restore reads all but the last 8 pages.
	r := openRead(t, srv, checkpointfiles.PagesFileName)
	upTo := (cacheTestPages - 8) * cachePage
	for off := 0; off < upTo; off += 16 * cachePage {
		buf := make([]byte, min(16*cachePage, upTo-off))
		if c := read(t, r, int64(off), buf); c.N != uint64(len(buf)) || c.Err != nil || !bytes.Equal(buf, pages[off:off+len(buf)]) {
			t.Fatalf("read at %d: %d bytes, %v", off, c.N, c.Err)
		}
	}
	if st := srv.CacheStatus(); !st.Complete || st.Filled != 8*cachePage || st.Mismatched != 0 || st.Error != "" {
		t.Errorf("cache status %+v: want complete, %d bytes filled, nothing mismatched", st, 8*cachePage)
	}
	if got, err := os.ReadFile(filepath.Join(dir, checkpointfiles.PagesFileName)); err != nil || !bytes.Equal(got, pages) {
		t.Errorf("cached pages file differs from the pages (%v)", err)
	}
	// The served file is written again within servedFileEvery of a change.
	var served, gets int
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		b, err := os.ReadFile(opts.ServedFile)
		if err == nil {
			if _, err := fmt.Sscanf(string(b), "%d %d\n", &served, &gets); err != nil {
				t.Fatalf("served file %q: %v", b, err)
			}
		}
		if served == len(pages) || time.Now().After(deadline) {
			break
		}
	}
	if served != len(pages) {
		t.Errorf("served %d bytes, want the pages file's %d", served, len(pages))
	}
}

// TestCompressedPagesByURL checks that a FileServer given URLs reads a
// compressed pages file, its seek table and its frames, at the URL of its
// object, which is the one its URL names.
func TestCompressedPagesByURL(t *testing.T) {
	pages := testObject(3 * testFrameBytes)
	file, tableBytes := s3test.Seekable(t, pages, testFrameBytes)
	s := newURLStore(t)
	key := "image/" + checkpointfiles.PagesFileName + compressedPagesSuffix
	s.SetObject(key, file)
	opts := FileServerOptions{
		AllowCheckpointReads: true,
		Bucket:               s3test.Bucket,
		ObjectPrefix:         "image/",
		URLsFile:             filepath.Join(t.TempDir(), "urls.json"),
		CompressedPages:      map[string]CompressedPages{checkpointfiles.PagesFileName: compressedPagesOf(pages, file, tableBytes)},
	}
	writeURLs(t, opts.URLsFile, map[string]string{checkpointfiles.PagesFileName: s.urlOf(key)})
	srv, err := NewFileServer(t.Context(), &opts)
	if err != nil {
		t.Fatalf("NewFileServer: %v", err)
	}
	t.Cleanup(srv.Destroy)
	buf := make([]byte, len(pages)-100)
	if c := read(t, openRead(t, srv, checkpointfiles.PagesFileName), 100, buf); c.N != uint64(len(buf)) || c.Err != nil || !bytes.Equal(buf, pages[100:]) {
		t.Errorf("read: %d bytes, %v; want the pages from 100", c.N, c.Err)
	}
	reqs := s.gotRequests()
	if len(reqs) != 2 {
		t.Fatalf("%d requests, want the seek table's and the frames'", len(reqs))
	}
	for _, req := range reqs {
		if got, want := s.hs.URL+req.path+"?"+req.query, s.urlOf(key); got != want {
			t.Errorf("asked %q, want %q", got, want)
		}
	}
}

// TestCompressedPagesTrace checks that a traced read of a compressed pages file
// says which of the stored bytes its GET asked for.
func TestCompressedPagesTrace(t *testing.T) {
	pages := testObject(3 * testFrameBytes)
	s, file, opts := compressedPagesStore(t, checkpointfiles.PagesFileName, pages)
	opts.Trace = true
	r := openRead(t, newTestFileServer(t, s, opts), checkpointfiles.PagesFileName)
	lines := &traceLines{prefix: "S3 read trace:"}
	prev := log.Log()
	log.SetTarget(lines)
	defer log.SetTarget(prev.Emitter)
	read(t, r, testFrameBytes, make([]byte, 100))
	lines.mu.Lock()
	defer lines.mu.Unlock()
	tableBytes := opts.CompressedPages[checkpointfiles.PagesFileName].SeekTableBytes
	st, err := parseSeekTable(file[int64(len(file))-tableBytes:], int64(len(file)))
	if err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf(" off %d bytes 100 got 100 stored %d-%d ", testFrameBytes, st.physical[1], st.physical[2])
	if len(lines.lines) != 1 || !strings.Contains(lines.lines[0], want) {
		t.Errorf("trace %q, want one line containing %q", lines.lines, want)
	}
}

// TestNewFileServerCompressedPages checks the options of compressed pages
// files that a FileServer refuses.
func TestNewFileServerCompressedPages(t *testing.T) {
	ok := CompressedPages{Codec: compressedPagesCodec, Size: 4096, StoredSize: 100, SeekTableBytes: 25, SeekTableSHA256: strings.Repeat("ab", 32)}
	type testCase struct {
		name string
		opts FileServerOptions
		want string
	}
	cases := []testCase{
		{name: "not a pages file", opts: FileServerOptions{AllowCheckpointReads: true, CompressedPages: map[string]CompressedPages{checkpointfiles.StateFileName: ok}}, want: "is not a pages file"},
		{name: "a server that writes", opts: FileServerOptions{AllowCheckpointReads: true, AllowCheckpointWrites: true, CompressedPages: map[string]CompressedPages{checkpointfiles.PagesFileName: ok}}, want: "cannot be written"},
		{name: "empty", opts: FileServerOptions{AllowCheckpointReads: true, CompressedPages: map[string]CompressedPages{checkpointfiles.PagesFileName: {Codec: compressedPagesCodec, StoredSize: 100, SeekTableBytes: 25}}}, want: "must hold some"},
		{name: "a seek table too short", opts: FileServerOptions{AllowCheckpointReads: true, CompressedPages: map[string]CompressedPages{checkpointfiles.PagesFileName: {Codec: compressedPagesCodec, Size: 4096, StoredSize: 100, SeekTableBytes: 16}}}, want: "must hold some"},
		{name: "no frames before the seek table", opts: FileServerOptions{AllowCheckpointReads: true, CompressedPages: map[string]CompressedPages{checkpointfiles.PagesFileName: {Codec: compressedPagesCodec, Size: 4096, StoredSize: 25, SeekTableBytes: 25}}}, want: "must hold some"},
	}
	for _, codec := range []string{"", "zstd", "LZ4"} {
		c := ok
		c.Codec = codec
		cases = append(cases, testCase{name: fmt.Sprintf("codec %q", codec), opts: FileServerOptions{AllowCheckpointReads: true, CompressedPages: map[string]CompressedPages{checkpointfiles.PagesFileName: c}}, want: "codec"})
	}
	for _, sha := range []string{"", strings.Repeat("ab", 31), strings.Repeat("ab", 33), strings.Repeat("AB", 32), strings.Repeat("ab", 31) + "zz"} {
		c := ok
		c.SeekTableSHA256 = sha
		cases = append(cases, testCase{name: fmt.Sprintf("seek table SHA-256 %q", sha), opts: FileServerOptions{AllowCheckpointReads: true, CompressedPages: map[string]CompressedPages{checkpointfiles.PagesFileName: c}}, want: "lowercase hex"})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o := tc.opts
			o.Bucket = s3test.Bucket
			o.Endpoint = "http://store.invalid"
			if _, err := NewFileServer(t.Context(), &o); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("NewFileServer: %v, want an error saying %q", err, tc.want)
			}
		})
	}
	layer := checkpointimage.LayerPath(checkpointimage.Digest{1}, checkpointfiles.PagesFileName)
	o := FileServerOptions{AllowCheckpointReads: true, Bucket: s3test.Bucket, Endpoint: "http://store.invalid", CompressedPages: map[string]CompressedPages{checkpointfiles.PagesFileName: ok, layer: ok}}
	srv, err := NewFileServer(t.Context(), &o)
	if err != nil {
		t.Fatalf("NewFileServer of an image's and a layer's compressed pages files: %v", err)
	}
	srv.Destroy()
}

// TestCompressedPagesFrameSizes checks that each frame of a read must decode to
// the bytes its own seek table entry says it holds: a table whose entries are
// out of step with its frames, their sums equal, fails the read with EBADMSG, and
// delivers none of the frames' bytes at offsets they are not at.
func TestCompressedPagesFrameSizes(t *testing.T) {
	// Pages much alike, which compress, each frame's its own.
	pages := bytes.Repeat([]byte("pages of a heap "), 6<<10/16)
	for i := range pages {
		pages[i] += byte(i / 1024)
	}
	file, tableBytes := s3test.SeekableOf(t, [][]byte{pages[:2<<10], pages[2<<10 : 5<<10], pages[5<<10:]})
	// The first and last entries' decompressed sizes swapped: 1, 3 and 2 KiB, where the frames hold 2, 3 and 1.
	table := file[int64(len(file))-tableBytes:]
	lastEntry := seekableHeaderBytes + 2*seekableEntryBytes
	first, last := binary.LittleEndian.Uint32(table[seekableHeaderBytes+4:]), binary.LittleEndian.Uint32(table[lastEntry+4:])
	binary.LittleEndian.PutUint32(table[seekableHeaderBytes+4:], last)
	binary.LittleEndian.PutUint32(table[lastEntry+4:], first)
	s := s3test.NewStore(t)
	s.SetObject(checkpointfiles.PagesFileName+compressedPagesSuffix, file)
	r := openRead(t, newTestFileServer(t, s, FileServerOptions{
		AllowCheckpointReads: true,
		CompressedPages:      map[string]CompressedPages{checkpointfiles.PagesFileName: compressedPagesOf(pages, file, tableBytes)},
	}), checkpointfiles.PagesFileName)
	buf := make([]byte, len(pages))
	if c := read(t, r, 0, buf); c.N != 0 || !errors.Is(c.Err, unix.EBADMSG) || !strings.Contains(c.Err.Error(), errCorruptFrames.Error()) {
		t.Errorf("read of every frame: %d bytes, %v; want none, EBADMSG, corrupt frames", c.N, c.Err)
	}
	// The last frame alone, which its entry says holds 2 KiB from 4 KiB on, decodes whole to the 1 KiB of its checksum.
	if c := read(t, r, 4<<10, make([]byte, 2<<10)); c.N != 0 || !errors.Is(c.Err, unix.EBADMSG) || !strings.Contains(c.Err.Error(), "decodes to 1024 bytes") {
		t.Errorf("read of the last frame: %d bytes, %v; want none, EBADMSG, decoding to fewer bytes than its entry says", c.N, c.Err)
	}
}

// TestCompressedPagesSeekTableRetried checks that a seek table that could not
// be read is read again by the next read, as a GET that fails as one may that
// succeeds later is, at once of a read that retries while the sandbox runs; and
// that a seek table of an object written over since its ETag was taken fails
// the read with ESTALE, as a raw file's GET does.
func TestCompressedPagesSeekTableRetried(t *testing.T) {
	pages := testObject(3 * testFrameBytes)
	for _, tc := range []struct {
		name  string
		fault func(t *testing.T, w http.ResponseWriter)
	}{
		{name: "unavailable", fault: func(t *testing.T, w http.ResponseWriter) {
			s3test.WriteError(w, http.StatusServiceUnavailable, "ServiceUnavailable")
		}},
		{name: "reset", fault: func(t *testing.T, w http.ResponseWriter) { s3test.ResetConnection(t, w, "") }},
	} {
		for _, whileRunning := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, while running %v", tc.name, whileRunning), func(t *testing.T) {
				s, _, opts := compressedPagesStore(t, checkpointfiles.PagesFileName, pages)
				opts.MaxAttempts = 1
				opts.PagesRetryWhileRunning = whileRunning
				s.Fault = func(w http.ResponseWriter, r *http.Request, op string, n int) bool {
					if op != "GetObject" || n != 0 {
						return false
					}
					tc.fault(t, w)
					return true
				}
				r := openRead(t, newTestFileServer(t, s, opts), checkpointfiles.PagesFileName)
				// However the first read fares as the table's GET fails, one after it reads the file.
				read(t, r, 0, make([]byte, testFrameBytes))
				buf := make([]byte, len(pages))
				if c := read(t, r, 0, buf); c.N != uint64(len(pages)) || c.Err != nil || !bytes.Equal(buf, pages) {
					t.Errorf("read after the seek table's GET failed: %d bytes, %v; want the pages", c.N, c.Err)
				}
			})
		}
	}
	t.Run("written over", func(t *testing.T) {
		s, file, opts := compressedPagesStore(t, checkpointfiles.PagesFileName, pages)
		opts.ETags = map[string]string{checkpointfiles.PagesFileName: s3test.ETag(file)}
		s.SetObject("image/"+checkpointfiles.PagesFileName+compressedPagesSuffix, append(bytes.Clone(file), 0))
		r := openRead(t, newTestFileServer(t, s, opts), checkpointfiles.PagesFileName)
		if c := read(t, r, 0, make([]byte, 10)); c.N != 0 || !errors.Is(c.Err, unix.ESTALE) {
			t.Errorf("read of an object written over: %d bytes, %v; want ESTALE", c.N, c.Err)
		}
	})
}

// TestCompressedPagesShortBodyDeliversCheckedFrames checks that an answer cut
// short within a frame delivers none of that frame's bytes, which it never
// had whole, and that the read goes on from the frame's start,
// whether or not pages reads retry while the sandbox runs: so a body that is
// both corrupt and cut short leaves no byte of its corruption behind.
func TestCompressedPagesShortBodyDeliversCheckedFrames(t *testing.T) {
	// Random, so that each frame is stored as literals, whose bytes a byte changed changes alone.
	pages := make([]byte, 2*(256<<10))
	rand.NewChaCha8([32]byte{1}).Read(pages)
	for _, whileRunning := range []bool{false, true} {
		t.Run(fmt.Sprintf("while running %v", whileRunning), func(t *testing.T) {
			file, tableBytes := s3test.Seekable(t, pages, (256 << 10))
			st, err := parseSeekTable(file[int64(len(file))-tableBytes:], int64(len(file)))
			if err != nil {
				t.Fatal(err)
			}
			s := s3test.NewStore(t)
			s.SetObject(checkpointfiles.PagesFileName+compressedPagesSuffix, file)
			s.Fault = func(w http.ResponseWriter, r *http.Request, op string, n int) bool {
				// The first GET is the seek table's; the second, of both frames, delivers a changed byte of
				// the second frame's first block, then ends within that frame.
				if op != "GetObject" || n != 1 {
					return false
				}
				changed := bytes.Clone(file[:st.physical[2]])
				changed[st.physical[1]+(64<<10)] ^= 0xff
				s3test.ResetConnection(t, w, fmt.Sprintf("HTTP/1.1 206 Partial Content\r\nContent-Length: %d\r\nContent-Range: bytes 0-%d/%d\r\n\r\n%s", st.physical[2], st.physical[2]-1, len(file), changed[:st.physical[1]+(130<<10)]))
				return true
			}
			r := openRead(t, newTestFileServer(t, s, FileServerOptions{
				AllowCheckpointReads:   true,
				PagesRetryWhileRunning: whileRunning,
				CompressedPages:        map[string]CompressedPages{checkpointfiles.PagesFileName: compressedPagesOf(pages, file, tableBytes)},
			}), checkpointfiles.PagesFileName)
			buf := make([]byte, len(pages))
			if c := read(t, r, 0, buf); c.N != uint64(len(pages)) || c.Err != nil || !bytes.Equal(buf, pages) {
				t.Errorf("read: %d bytes, %v, the pages %v; want the pages", c.N, c.Err, bytes.Equal(buf, pages))
			}
			reqs := s.Requests()
			if len(reqs) != 3 || reqs[2].Range != fmt.Sprintf("bytes=%d-%d", st.physical[1], st.physical[2]-1) {
				t.Errorf("requests %+v, want the seek table's, the one cut short, and one from the second frame's start", reqs)
			}
		})
	}
}

// TestCompressedPagesBesideRawLayer checks that a FileServer reads an image's
// pages file stored as it is and a layer's stored compressed, each as its
// options say it is stored.
func TestCompressedPagesBesideRawLayer(t *testing.T) {
	layerPages := checkpointimage.LayerPath(checkpointimage.Digest{1}, checkpointfiles.PagesFileName)
	own, layer := testObject(2*testFrameBytes), testObject(3*testFrameBytes+7)
	s, _, opts := compressedPagesStore(t, layerPages, layer)
	s.SetObject("image/"+checkpointfiles.PagesFileName, own)
	srv := newTestFileServer(t, s, opts)
	for path, want := range map[string][]byte{checkpointfiles.PagesFileName: own, layerPages: layer} {
		buf := make([]byte, len(want))
		if c := read(t, openRead(t, srv, path), 0, buf); c.N != uint64(len(want)) || c.Err != nil || !bytes.Equal(buf, want) {
			t.Errorf("read of %s: %d bytes, %v; want its bytes", path, c.N, c.Err)
		}
	}
}

// TestCompressedPagesCorruptFrameNotCached checks that no page of a frame that
// does not decode is cached as held.
func TestCompressedPagesCorruptFrameNotCached(t *testing.T) {
	pages, meta := cacheTestImage(t, cacheTestPages)
	s, file, opts := compressedPagesStore(t, checkpointfiles.PagesFileName, pages)
	st, err := parseSeekTable(file[int64(len(file))-opts.CompressedPages[checkpointfiles.PagesFileName].SeekTableBytes:], int64(len(file)))
	if err != nil {
		t.Fatal(err)
	}
	corrupt := bytes.Clone(file)
	corrupt[st.physical[3]-1] ^= 0xff
	s.SetObject("image/"+checkpointfiles.PagesFileName+compressedPagesSuffix, corrupt)
	s.SetObject("image/"+checkpointfiles.PagesMetadataFileName, meta)
	dir, cacheDir := cacheTestDir(t, int64(len(pages)))
	opts.CacheDir = cacheDir
	srv := newTestFileServer(t, s, opts)
	r := openRead(t, srv, checkpointfiles.PagesFileName)
	for frame := 0; frame < 4; frame++ {
		read(t, r, int64(frame*testFrameBytes), make([]byte, testFrameBytes))
	}
	if st := srv.CacheStatus(); st.Complete || st.Held > uint64(len(pages))-cachePage {
		t.Errorf("cache status %+v: want it incomplete, the corrupt frame's page not held", st)
	}
	// None of its bytes written.
	cached, err := os.ReadFile(filepath.Join(dir, checkpointfiles.PagesFileName))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(cached[2*cachePage:3*cachePage], make([]byte, cachePage)) {
		t.Errorf("bytes of the corrupt frame were written to the cache")
	}
}

// TestCompressedPagesSeekTableChecked checks that a seek table that is not the
// one the options name, its entries swapped elsewhere than at the frames a read
// asks for, fails the read with EBADMSG, at each read, as no read can tell from
// its own frames.
func TestCompressedPagesSeekTableChecked(t *testing.T) {
	pages := testObject(10 << 10)
	file, tableBytes := s3test.SeekableOf(t, [][]byte{pages[:4<<10], pages[4<<10 : 6<<10], pages[6<<10 : 9<<10], pages[9<<10:]})
	opts := compressedPagesOf(pages, file, tableBytes)
	// The entries of frames 1 and 2 swapped: a table of the same frames, sizes and size, in another order.
	swapped := bytes.Clone(file)
	entries := swapped[int64(len(swapped))-tableBytes+seekableHeaderBytes:]
	one, two := bytes.Clone(entries[seekableEntryBytes:2*seekableEntryBytes]), bytes.Clone(entries[2*seekableEntryBytes:3*seekableEntryBytes])
	copy(entries[seekableEntryBytes:], two)
	copy(entries[2*seekableEntryBytes:], one)
	if _, err := parseSeekTable(swapped[int64(len(swapped))-tableBytes:], int64(len(swapped))); err != nil {
		t.Fatalf("the swapped table does not parse: %v", err)
	}
	s := s3test.NewStore(t)
	s.SetObject(checkpointfiles.PagesFileName+compressedPagesSuffix, swapped)
	r := openRead(t, newTestFileServer(t, s, FileServerOptions{
		AllowCheckpointReads: true,
		CompressedPages:      map[string]CompressedPages{checkpointfiles.PagesFileName: opts},
	}), checkpointfiles.PagesFileName)
	for i := 0; i < 2; i++ {
		// Frame 0, which the swapped entries leave where it is.
		if c := read(t, r, 0, make([]byte, 4<<10)); c.N != 0 || !errors.Is(c.Err, unix.EBADMSG) || !strings.Contains(c.Err.Error(), errBadSeekTable.Error()) {
			t.Errorf("read %d of frame 0: %d bytes, %v; want none, EBADMSG, a seek table not the file's", i, c.N, c.Err)
		}
	}
}

// TestCompressedPagesFramesInFlight checks that a read holds no more frames in
// flight than its Reader has slots, one for each of its workers and one for each
// frame its FileServer decodes at once, that it decodes no frame without a
// decoding token, and that its frames' slots are all returned once it ends.
func TestCompressedPagesFramesInFlight(t *testing.T) {
	pages := testObject(64 * testFrameBytes)
	s, _, opts := compressedPagesStore(t, checkpointfiles.PagesFileName, pages)
	srv := newTestFileServer(t, s, opts)
	r := openRead(t, srv, checkpointfiles.PagesFileName).(*Reader)
	if got, want := cap(r.slots), r.MaxParallel()+cap(srv.decoding); got != want {
		t.Errorf("%d slots, want %d: one per worker, one per frame decoded at once", got, want)
	}
	// No frame can be decoded while the test holds every token.
	for range cap(srv.decoding) {
		srv.decoding <- struct{}{}
	}
	buf := make([]byte, len(pages))
	done := make(chan stateio.Completion, 1)
	go func() { done <- read(t, r, 0, buf) }()
	for deadline := time.Now().Add(10 * time.Second); len(r.slots) != 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d slots free after 10s of a read of 64 frames", len(r.slots), cap(r.slots))
		}
	}
	select {
	case c := <-done:
		t.Fatalf("the read ended without a frame decoded: %d bytes, %v", c.N, c.Err)
	case <-time.After(100 * time.Millisecond):
	}
	for range cap(srv.decoding) {
		<-srv.decoding
	}
	if c := <-done; c.N != uint64(len(pages)) || c.Err != nil || !bytes.Equal(buf, pages) {
		t.Errorf("read: %d bytes, %v; want the pages", c.N, c.Err)
	}
	if len(r.slots) != cap(r.slots) {
		t.Errorf("%d of %d slots free after the read, want all", len(r.slots), cap(r.slots))
	}
}

// TestCompressedPagesSlotsReturned checks that a read that ends early, cut
// short, at a corrupt frame or at the end of the reads it serves, returns the
// slots of the frames it held in flight.
func TestCompressedPagesSlotsReturned(t *testing.T) {
	pages := testObject(16 * testFrameBytes)
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, s *s3test.Store, file []byte, st *seekTable)
	}{
		{name: "cut short", change: func(t *testing.T, s *s3test.Store, file []byte, st *seekTable) {
			s.Fault = func(w http.ResponseWriter, r *http.Request, op string, n int) bool {
				if op != "GetObject" || n != 1 {
					return false
				}
				s3test.ResetConnection(t, w, fmt.Sprintf("HTTP/1.1 206 Partial Content\r\nContent-Length: %d\r\nContent-Range: bytes 0-%d/%d\r\n\r\n%s", st.physical[16], st.physical[16]-1, len(file), file[:st.physical[8]+2]))
				return true
			}
		}},
		{name: "a corrupt frame", change: func(t *testing.T, s *s3test.Store, file []byte, st *seekTable) {
			corrupt := bytes.Clone(file)
			corrupt[st.physical[3]-1] ^= 0xff
			s.SetObject("image/"+checkpointfiles.PagesFileName+compressedPagesSuffix, corrupt)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, file, opts := compressedPagesStore(t, checkpointfiles.PagesFileName, pages)
			opts.MaxAttempts = 1
			st, err := parseSeekTable(file[int64(len(file))-opts.CompressedPages[checkpointfiles.PagesFileName].SeekTableBytes:], int64(len(file)))
			if err != nil {
				t.Fatal(err)
			}
			tc.change(t, s, file, st)
			r := openRead(t, newTestFileServer(t, s, opts), checkpointfiles.PagesFileName).(*Reader)
			read(t, r, 0, make([]byte, len(pages)))
			if len(r.slots) != cap(r.slots) {
				t.Errorf("%d of %d slots free after the read, want all", len(r.slots), cap(r.slots))
			}
		})
	}
}

// TestCompressedPagesChecksum checks that a frame that decodes to the size its
// seek table entry says, but not to bytes of its checksum, fails the read with
// EBADMSG, and that the file's other frames are read.
func TestCompressedPagesChecksum(t *testing.T) {
	pages := testObject(3 * testFrameBytes)
	file, tableBytes := s3test.Seekable(t, pages, testFrameBytes)
	// Frame 1's checksum changed, and the table's SHA-256 the options give with it.
	checksum := file[int64(len(file))-tableBytes+seekableHeaderBytes+seekableEntryBytes+8:]
	checksum[0] ^= 1
	s := s3test.NewStore(t)
	s.SetObject(checkpointfiles.PagesFileName+compressedPagesSuffix, file)
	r := openRead(t, newTestFileServer(t, s, FileServerOptions{
		AllowCheckpointReads: true,
		CompressedPages:      map[string]CompressedPages{checkpointfiles.PagesFileName: compressedPagesOf(pages, file, tableBytes)},
	}), checkpointfiles.PagesFileName)
	if c := read(t, r, testFrameBytes, make([]byte, 10)); c.N != 0 || !errors.Is(c.Err, unix.EBADMSG) || !strings.Contains(c.Err.Error(), "CRC-32") {
		t.Errorf("read of frame 1: %d bytes, %v; want none, EBADMSG, its CRC-32 not its entry's", c.N, c.Err)
	}
	for _, off := range []int64{0, 2 * testFrameBytes} {
		buf := make([]byte, testFrameBytes)
		if c := read(t, r, off, buf); c.N != testFrameBytes || c.Err != nil || !bytes.Equal(buf, pages[off:off+testFrameBytes]) {
			t.Errorf("read at %d: %d bytes, %v; want its frame", off, c.N, c.Err)
		}
	}
}

// TestCgroupCPUs checks that the CPUs a process may use are the least limit of
// its cgroup and its ancestors, rounded up, and that no limit, or no cgroup v2
// cgroup, is 0.
func TestCgroupCPUs(t *testing.T) {
	root := t.TempDir()
	for dir, max := range map[string]string{
		"":                     "",
		"kubepods":             "max 100000\n",
		"kubepods/pod":         "250000 100000\n",
		"kubepods/pod/sandbox": "max 100000\n",
		"kubepods/pod/tight":   "50000 100000\n",
		"kubepods/free":        "",
		"kubepods/bad":         "lots\n",
	} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
		if max != "" {
			if err := os.WriteFile(filepath.Join(root, dir, "cpu.max"), []byte(max), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, tc := range []struct {
		self    string
		want    int
		wantErr bool
	}{
		{self: "0::/kubepods/pod/sandbox\n", want: 3},
		{self: "0::/kubepods/pod/tight\n", want: 1},
		{self: "0::/kubepods/free\n", want: 0},
		{self: "12:cpu,cpuacct:/kubepods/pod\n", want: 0},
		{self: "0::/kubepods/bad\n", wantErr: true},
	} {
		got, err := cgroupCPUs([]byte(tc.self), root)
		if got != tc.want || (err != nil) != tc.wantErr {
			t.Errorf("cgroupCPUs(%q) = %d, %v; want %d, an error %v", tc.self, got, err, tc.want, tc.wantErr)
		}
	}
}
