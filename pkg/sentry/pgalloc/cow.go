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

package pgalloc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"runtime"
	"slices"
	"sort"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"golang.org/x/sys/unix"
	"gvisor.dev/gvisor/pkg/gohacks"
	"gvisor.dev/gvisor/pkg/hostarch"
	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/metric"
	"gvisor.dev/gvisor/pkg/sentry/memmap"
	pgallocpb "gvisor.dev/gvisor/pkg/sentry/pgalloc/pgalloc_metadata_go_proto"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
	"gvisor.dev/gvisor/pkg/sync"
)

// Copy-on-write saves.
//
// A copy-on-write save defines the image at a save point, inside the pause
// of a save (FreezeForCoWSave), and copies the pages it saves after the pause
// ends, while tasks run. Every write to a page of the MemoryFile passes one of
// its dirty marks before it can land (dirty.go): the mark of a first write to
// write-protected application memory, MapInternal's, decommit's, tmpfs's.
// While a save is copying, each mark first copies the pages it covers that the
// save has not copied yet ("captures" them, to a staging buffer), and only
// then lets the write proceed. The save's copiers, one for each MemoryFile,
// capture the rest in file order. Each page is captured exactly once, by
// whichever comes first, under CoWSave.mu; its captured contents are its
// contents at the save point, and the copier writes the image from them,
// never from the MemoryFile's mappings. Pages released after the save point
// are not captured by a mark: the releaser waits for the copier to capture
// them first, so that releasing memory costs the save no staging.
//
// This requires that no writer bypass the marks after the save point: the
// MemoryManagers' write-protection must be armed at the save point
// (kernel.Kernel arms it there), and writers that keep internal mappings
// across the pause (MarkAlwaysDirty's) are captured at the save point. It is
// the contract of SwapDirty with paused true, which dirty tracking
// verification checks; with --TESTONLY-cow-verify, a save also hashes every
// page at the save point and checks the captured pages against the hashes.
// Devices that write to application memory by DMA bypass the marks: a
// copy-on-write save must not be made of a sandbox that has them.
//
// The MemoryFiles of one save share its staging: the save holds their
// captured pages in at most StagingMax bytes of buffers, and at most
// cowStagingReserve bytes beyond for writes that waited StagingWait, until it
// has written them. Beyond that, it holds per page that it saves an 8-byte
// hash and a 4-byte result (and an 8-byte hash at the save point with
// verification), as a save without copy-on-write holds the image's hashes.

// CoWOpts are the options of a copy-on-write save.
type CoWOpts struct {
	// StagingMax is the most bytes of buffers that the save holds captured
	// pages in, for all the MemoryFiles it saves, until it has written them:
	// the pages that writes captured, and those that its copiers read
	// ahead. It is counted in buffers of cowBufSize bytes, one at least. A
	// write that would capture more waits for the copiers to write what is
	// held.
	StagingMax uint64

	// StagingWait is the longest that a write waits for captured pages to be
	// written, in all: then it captures into a reserve of cowStagingReserve
	// bytes beyond StagingMax, and if that is full too, the save fails with
	// ErrCoWStagingFull and the write proceeds; unless the save is a
	// release (Release), whose write waits on.
	StagingWait time.Duration

	// If Verify is true, FreezeForCoWSave hashes every page that the save
	// captures, and SaveTo fails if a captured page differs from its hash
	// (ErrCoWEscapes).
	Verify bool

	// If Release is true, the save is a release, whose tasks stay paused
	// while it copies: a write that finds the reserve full too waits for
	// the copiers as long as they take, as the tasks of a save that stops
	// them do, rather than fail the save. Such writes come from the Sentry
	// itself. A release that is aborted resumes its tasks, and ends this
	// first (CoWSave.EndRelease): from then on the save is a live one,
	// and fails rather than block the tasks without bound.
	Release bool

	// CopyDelay delays the copiers, so that tests make the marks capture
	// most pages. It must only be used by tests.
	CopyDelay time.Duration

	// If FailCopy is true, the copiers fail once CopyDelay has passed, with
	// errCoWCopyFailed, so that tests reach the paths of a save that fails
	// after its save point. It must only be used by tests.
	FailCopy bool
}

// errCoWCopyFailed fails the copiers of a save with CoWOpts.FailCopy.
var errCoWCopyFailed = errors.New("copy-on-write copy failed, as tests asked (FailCopy)")

// ErrCoWEscapes fails a copy-on-write save of which a page was written
// between the save point and its capture without a mark capturing it first.
var ErrCoWEscapes = errors.New("pages written without being captured")

// ErrCoWStagingFull fails a copy-on-write save of which a write waited
// CoWOpts.StagingWait for captured pages to be written, and found the
// reserve full too: the write proceeds, and the save is abandoned. A release
// never fails so, until it is aborted (CoWSave.EndRelease).
var ErrCoWStagingFull = errors.New("copy-on-write staging and its reserve are full")

// cowStagingFullSaves counts the copy-on-write saves that failed with
// ErrCoWStagingFull: a failed save has no summary.
var cowStagingFullSaves = metric.MustCreateNewUint64Metric("/checkpoint/cow_staging_full_saves", metric.Uint64Metadata{
	Cumulative:  true,
	Description: "Copy-on-write saves that failed because a write waited for their staging, and found it and its reserve full.",
})

// ErrCoWLoading fails FreezeForCoWSave for a MemoryFile of which pages that
// the save would read are still being loaded asynchronously: the copier
// cannot read them, and the save point must not wait for them. The save can
// be made without copy-on-write instead, whose waits for them are bounded.
var ErrCoWLoading = errors.New("pages that the save reads are still loading")

// cowStagingReserve is the most bytes of buffers that a save holds beyond
// CoWOpts.StagingMax, for writes that waited CoWOpts.StagingWait.
const cowStagingReserve = 8 << 20

// cowSweepBytes is the most bytes that a copier captures at once, with
// CoWSave.mu locked.
const cowSweepBytes = 256 << 10

// cowSweepInFlightMax is the most bytes that the copiers of a save keep
// captured and not yet written, all together, of CoWOpts.StagingMax: the
// rest is left to writes.
const cowSweepInFlightMax = 16 << 20

// cowBufSize is the size of the buffers that pages are captured to. Captures
// fill one buffer after another, whoever makes them; a buffer is reused once
// every page captured to it is written.
const cowBufSize = 64 << 10

// cowBuf is a buffer that pages are captured to.
type cowBuf struct {
	data [cowBufSize]byte

	// left is the number of bytes captured to the buffer that are not yet
	// written to the pages file nor found not to need writing. left is
	// protected by the CoWSave's mu.
	left uint64
}

// cowRun is a run of pages captured together, to one buffer.
type cowRun struct {
	fr   memmap.FileRange
	data []byte
	buf  *cowBuf
	// sweep is true if a copier captured the run, or the save point did, and
	// false if a mark did.
	sweep bool
}

// Page results: the result of each captured page, from which SaveTo builds the
// image's extents. Other values are 1 + the index of the page in the pages
// file.
const (
	cowPageUncaptured = 0
	cowPageZero       = ^uint32(0)
	cowPageBase       = ^uint32(0) - 1
)

// CoWSave is a copy-on-write save of the MemoryFiles that FreezeForCoWSave
// froze at one save point. They share its staging.
type CoWSave struct {
	opts CoWOpts

	// limit and reserveLimit are the most buffers that the save holds, without
	// and with the reserve; sweepMax is the most bytes that the copiers hold
	// captured and not yet written.
	limit        int
	reserveLimit int
	sweepMax     uint64

	// failed is closed when the save fails.
	failed chan struct{}

	// If copyGate is not nil, the copiers wait for it to be closed before
	// they start, as for CopyDelay. Only tests set it, before the save
	// starts its copiers.
	copyGate chan struct{}

	// copiers counts the copiers running.
	copiers sync.WaitGroup

	mu cowMutex

	// cond is broadcast when buffers are freed, when pages that a release
	// waits for are captured, and when the save fails.
	cond sync.Cond

	// files are the MemoryFiles frozen for the save, in the order they were.
	//
	// +checklocks:mu
	files []*cowFile

	// started is true once the copiers have started (SaveTo).
	//
	// +checklocks:mu
	started bool

	// release is opts.Release until EndRelease.
	//
	// +checklocks:mu
	release bool

	// If err is not nil, the save failed: marks stop capturing, and copiers
	// stop.
	//
	// +checklocks:mu
	err error

	// bufs is the number of buffers allocated; free holds those that hold no
	// captured page. fill is the buffer that captures are appended to, if
	// any, of which fillLen bytes are used: fillLen < cowBufSize.
	//
	// +checklocks:mu
	bufs int
	// +checklocks:mu
	free []*cowBuf
	// +checklocks:mu
	fill *cowBuf
	// +checklocks:mu
	fillLen uint64

	// sweepInFlight is the number of bytes captured by the copiers or the
	// save point and not yet written.
	//
	// +checklocks:mu
	sweepInFlight uint64

	// markWaiters is the number of marks waiting for buffers: copiers leave
	// buffers to them. releaseWaiters is the number of releases waiting for
	// copiers to capture their pages.
	//
	// +checklocks:mu
	markWaiters int
	// +checklocks:mu
	releaseWaiters int

	// Counters for the summary and logging.
	//
	// +checklocks:mu
	markCaptures uint64
	// +checklocks:mu
	markBytes uint64
	// +checklocks:mu
	markWaits uint64
	// markWaited is how long marks waited for buffers, in all, and
	// markWaitedLongest the longest that one mark did.
	//
	// +checklocks:mu
	markWaited time.Duration
	// +checklocks:mu
	markWaitedLongest time.Duration
	// reserveCaptures is how many times a mark captured into the reserve,
	// past its wait.
	//
	// +checklocks:mu
	reserveCaptures uint64
	// metadataBytes is the size of the per-page arrays of the save.
	//
	// +checklocks:mu
	metadataBytes uint64

	// residency is trimHoleLocked's buffer for mincore, one byte per page
	// of cowSweepBytes.
	//
	// +checklocks:mu
	residency [cowSweepBytes / hostarch.PageSize]byte
}

// NewCoWSave returns a copy-on-write save with the given options, to freeze
// MemoryFiles for with FreezeForCoWSave.
func NewCoWSave(opts CoWOpts) *CoWSave {
	s := &CoWSave{
		opts:     opts,
		limit:    int(max(opts.StagingMax/cowBufSize, 1)),
		sweepMax: max(min(cowSweepInFlightMax, opts.StagingMax/4), cowBufSize),
		failed:   make(chan struct{}),
		release:  opts.Release,
	}
	s.reserveLimit = s.limit + cowStagingReserve/cowBufSize
	s.cond.L = &s.mu
	return s
}

// cowFile is the copy-on-write save of one MemoryFile, from FreezeForCoWSave
// until SaveTo has written its metadata.
type cowFile struct {
	s *CoWSave
	f *MemoryFile

	// Immutable after FreezeForCoWSave:

	// meta is f's metadata at the save point. Its MemAcct is the memory
	// accounting at the save point, which SaveTo replaces with the
	// commitment it finds.
	meta *pgallocpb.MemoryFileMetadataProto
	base *checkpointimage.MemoryFileImage

	// size is the size of f at the save point; pages beyond it are not saved.
	size uint64

	// saved marks the pages that the save saves, one bit per page, and
	// ranks holds the number of them before each word of saved: the arrays
	// below are indexed by the rank of a page among them (index).
	saved []uint64
	ranks []uint64

	// tHashes holds the XXH64 of each saved page at the save point, if
	// opts.Verify.
	tHashes []uint64

	// results holds the result of each captured page (cowPage*), and hashes
	// its XXH64. They are written by the copier, and with mu locked for the
	// pages found zero without reading them.
	results []uint32
	hashes  []uint64

	// wake is notified when a run is captured, when a write completes, and
	// when the save fails.
	wake chan struct{}

	// done is closed when the copier returns, with copyErr its error.
	done    chan struct{}
	copyErr error

	// Copier results, written by the copier before done is closed.
	copyStats cowCopyStats

	// pending marks the pages that are still to be captured, one bit per
	// page.
	//
	// +checklocks:s.mu
	pending []uint64

	// +checklocks:s.mu
	pendingBytes uint64

	// captured holds the runs captured and not yet taken by the copier.
	//
	// +checklocks:s.mu
	captured []cowRun

	// priority holds the ranges that releases wait for the copier to
	// capture.
	//
	// +checklocks:s.mu
	priority []memmap.FileRange

	// holeBytes is the number of bytes of pages found zero without reading
	// them, and holeEscapes those of them that were not zero at the save
	// point.
	//
	// +checklocks:s.mu
	holeBytes uint64
	// +checklocks:s.mu
	holeEscapes []uint64

	// holeCache is the last hole of the backing file that trimHoleLocked
	// found, from where it seeked to the next data, so that it seeks once
	// for each hole rather than for each piece of it. It may be stale, but
	// a pending page in it is still zero (see trimHoleLocked).
	//
	// +checklocks:s.mu
	holeCache memmap.FileRange

	// skipped holds the pending pages that writes of the path whose
	// captures TestOnlyDisableCoWCapturePath disabled did not capture, at
	// most cowSkippedRanges ranges of them, and skippedBytes counts them
	// all, so that a test can tell that the escapes the save finds are
	// that path's.
	//
	// +checklocks:s.mu
	skipped []memmap.FileRange
	// +checklocks:s.mu
	skippedBytes uint64
}

// cowCopyStats are the results of a copier.
type cowCopyStats struct {
	writtenBytes, baseBytes, zeroBytes uint64
	escapes                            uint64
	firstEscapes                       []uint64
	took                               time.Duration
}

// FreezeForCoWSave freezes f for s at its save point, defining f's contents
// that SaveTo with the same options then saves. opts are the options SaveTo
// will be called with. If opts.Base and opts.Dirty are not nil, the save is a
// delta, and only the pages in opts.Dirty are read; otherwise every page is.
// Every MemoryFile frozen for s must be saved to the same pages file.
//
// FreezeForCoWSave does not wait for pages being loaded asynchronously: if any
// page that the save reads is still loading, it fails with ErrCoWLoading, and f
// is left as it was.
//
// Preconditions:
//   - No writer runs from before the call until it returns, as for
//     SwapDirty(paused=true).
//   - Writers that keep mappings returned by MapInternal across the pause
//     are registered with MarkAlwaysDirty.
//   - f is dirty-tracked, and every write to it is marked before it lands.
//   - No device writes to f's pages directly.
//   - f.mu must not be locked.
func (f *MemoryFile) FreezeForCoWSave(opts *SaveOpts, s *CoWSave) error {
	if !opts.PageHashes {
		return fmt.Errorf("a copy-on-write save requires page hashes")
	}
	if opts.Precopy != nil {
		return fmt.Errorf("a copy-on-write save cannot complete a pre-copy")
	}
	if !f.dirty.tracked.Load() {
		return fmt.Errorf("a copy-on-write save requires dirty tracking")
	}
	var dirty *DirtySet
	if opts.Base != nil {
		dirty = opts.Dirty
	}
	start := gohacks.Nanotime()

	// Writers that keep internal mappings write without marks: their pages
	// are captured at the save point. Their registrations do not change
	// while writers are paused.
	f.dirty.swapMu.Lock()
	always := slices.Clone(f.dirty.always)
	f.dirty.swapMu.Unlock()

	CoWTrace("freeze-start", int64(len(always)), 0, 0)
	f.mu.Lock()
	defer f.mu.Unlock()
	CoWTrace("freeze-locked", 0, 0, 0)
	var wasteSpins int64
	for f.haveWaste {
		f.mu.Unlock()
		runtime.Gosched()
		wasteSpins++
		f.mu.Lock()
	}
	CoWTrace("freeze-no-waste", wasteSpins, 0, 0)
	if len(f.evictable) != 0 {
		panic(fmt.Sprintf("evictions still pending for %d users; call StartEvictions and WaitForEvictions before FreezeForCoWSave", len(f.evictable)))
	}
	if f.cowFrozen != nil {
		return fmt.Errorf("a copy-on-write save of MemoryFile %p is already in progress", f)
	}

	size := uint64(len(f.chunksLoad())) * chunkSize
	pages := size / hostarch.PageSize
	words := (pages + 63) / 64
	c := &cowFile{
		s:     s,
		f:     f,
		meta:  f.exportMetadataProto(),
		base:  opts.Base,
		size:  size,
		saved: make([]uint64, words),
		ranks: make([]uint64, words),
		wake:  make(chan struct{}, 1),
		done:  make(chan struct{}),
	}
	for seg := f.memAcct.FirstSegment(); seg.Ok(); seg = seg.NextSegment() {
		if seg.ValuePtr().wasteOrReleasing {
			panic(fmt.Sprintf("found waste or releasing pages %v during pgalloc.MemoryFile.FreezeForCoWSave()", seg.Range()))
		}
		fr := seg.Range()
		for page := fr.Start / hostarch.PageSize; page < fr.End/hostarch.PageSize; page++ {
			c.saved[page/64] |= 1 << (page % 64)
		}
	}
	if dirty != nil {
		for i := range c.saved {
			if i < len(dirty.words) {
				c.saved[i] &= dirty.words[i]
			} else {
				c.saved[i] = 0
			}
		}
	}
	CoWTrace("freeze-bitmap", int64(size), 0, 0)
	var savedPages uint64
	for i, w := range c.saved {
		c.ranks[i] = savedPages
		savedPages += uint64(bits.OnesCount64(w))
	}
	if loads := f.asyncPageLoad.Load(); loads != nil {
		var frs []memmap.FileRange
		(&DirtySet{words: c.saved}).ForEachRange(memmap.FileRange{0, size}, func(fr memmap.FileRange) bool {
			frs = append(frs, fr)
			return true
		})
		if loading := loads.unloadedIn(frs); len(loading) != 0 {
			var n uint64
			for _, fr := range loading {
				n += fr.Length()
			}
			return fmt.Errorf("%d bytes of MemoryFile %p: %w", n, f, ErrCoWLoading)
		}
	}
	c.results = make([]uint32, savedPages)
	c.hashes = make([]uint64, savedPages)
	metadataBytes := savedPages*(4+8) + words*(8+8+8)
	if s.opts.Verify {
		c.tHashes = make([]uint64, savedPages)
		metadataBytes += savedPages * 8
		(&DirtySet{words: c.saved}).ForEachRange(memmap.FileRange{0, size}, func(fr memmap.FileRange) bool {
			i := c.index(fr.Start / hostarch.PageSize)
			f.forEachMappingSlice(fr, func(bs []byte) {
				for off := 0; off < len(bs); off += hostarch.PageSize {
					c.tHashes[i] = xxhash.Sum64(bs[off : off+hostarch.PageSize])
					i++
				}
			})
			return true
		})
	}

	CoWTrace("freeze-hashed", int64(savedPages), 0, 0)
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	if err := c.freezeLocked(always, savedPages, metadataBytes); err != nil {
		return err
	}
	CoWTrace("freeze-end", int64(savedPages), 0, 0)
	f.cowFrozen = c
	log.Infof("MemoryFile(%p): copy-on-write save point: %d bytes pending of %d bytes, %d bytes of per-page metadata, frozen in %s", f, savedPages*hostarch.PageSize, size, metadataBytes, time.Duration(gohacks.Nanotime()-start))
	return nil
}

// freezeLocked makes c's saved pages pending, captures the pages of always,
// and adds c to its save.
//
// +checklocks:c.s.mu
func (c *cowFile) freezeLocked(always []memmap.FileRange, savedPages, metadataBytes uint64) error {
	if c.s.started {
		return fmt.Errorf("a copy-on-write save cannot freeze MemoryFiles once it is copying")
	}
	if c.s.err != nil {
		return c.s.err
	}
	c.s.files = append(c.s.files, c)
	c.s.metadataBytes += metadataBytes
	c.pending = slices.Clone(c.saved)
	c.pendingBytes = savedPages * hostarch.PageSize
	if c.pendingBytes != 0 {
		c.f.cow.Store(c)
	}
	for _, fr := range always {
		if cowCapturePathEnabled(DirtyMarkIOUring) {
			c.captureLocked(fr, cowCaptureSavePoint)
		} else {
			c.skipLocked(fr)
		}
	}
	return nil
}

// index returns the index of a saved page in c's per-page arrays.
func (c *cowFile) index(page uint64) uint64 {
	w := page / 64
	return c.ranks[w] + uint64(bits.OnesCount64(c.saved[w]&(1<<(page%64)-1)))
}

// firstPendingLocked returns the first maximal run of pending pages in fr, or
// an empty range if there is none.
//
// +checklocks:c.s.mu
func (c *cowFile) firstPendingLocked(fr memmap.FileRange) memmap.FileRange {
	var run memmap.FileRange
	(&DirtySet{words: c.pending}).ForEachRange(fr, func(r memmap.FileRange) bool {
		run = r
		return false
	})
	return run
}

// anyPendingLocked returns true if a page of fr is pending.
//
// +checklocks:c.s.mu
func (c *cowFile) anyPendingLocked(fr memmap.FileRange) bool {
	fr.End = min(fr.End, c.size)
	if fr.Start >= fr.End {
		return false
	}
	for start := fr.Start; start < fr.End; start += cowScanWindow {
		if c.firstPendingLocked(memmap.FileRange{start, min(fr.End, start+cowScanWindow)}).Length() != 0 {
			return true
		}
	}
	return false
}

// cowSkippedRanges is the most ranges that cowFile.skipped holds.
const cowSkippedRanges = 1 << 16

// skipLocked records the pending pages of fr, which a write of the path whose
// captures are disabled does not capture.
//
// +checklocks:c.s.mu
func (c *cowFile) skipLocked(fr memmap.FileRange) {
	fr.Start = hostarch.PageRoundDown(fr.Start)
	fr.End = min(hostarch.MustPageRoundUp(fr.End), c.size)
	for fr.Start < fr.End {
		r := c.firstPendingLocked(memmap.FileRange{fr.Start, min(fr.End, fr.Start+cowScanWindow)})
		if r.Length() == 0 {
			fr.Start = min(fr.End, fr.Start+cowScanWindow)
			continue
		}
		c.skippedBytes += r.Length()
		if n := len(c.skipped); n != 0 && c.skipped[n-1].End == r.Start {
			c.skipped[n-1].End = r.End
		} else if n < cowSkippedRanges {
			c.skipped = append(c.skipped, r)
		}
		fr.Start = r.End
	}
}

// skippedLocked returns how many of offs are of pages that skipLocked
// recorded.
//
// +checklocks:c.s.mu
func (c *cowFile) skippedLocked(offs []uint64) int {
	n := 0
	for _, off := range offs {
		for _, r := range c.skipped {
			if r.Contains(off) {
				n++
				break
			}
		}
	}
	return n
}

// unpendLocked makes the pages of fr, which are all pending, captured.
//
// +checklocks:c.s.mu
func (c *cowFile) unpendLocked(fr memmap.FileRange) {
	for page := fr.Start / hostarch.PageSize; page < fr.End/hostarch.PageSize; page++ {
		c.pending[page/64] &^= 1 << (page % 64)
	}
	c.pendingBytes -= fr.Length()
	if c.pendingBytes == 0 {
		// Marks have nothing left to capture.
		c.f.cow.CompareAndSwap(c, nil)
	}
	if c.s.releaseWaiters != 0 {
		c.s.cond.Broadcast()
	}
	c.notify()
}

// cowCaptureMode is who captures pages.
type cowCaptureMode int

const (
	// cowCaptureMark is a write's mark: it waits CoWOpts.StagingWait at most
	// for buffers, then captures into the reserve, or fails the save; or, in
	// a release, waits on (CoWOpts.Release).
	cowCaptureMark cowCaptureMode = iota

	// cowCaptureSavePoint is the save point, which captures the pages of
	// writers that keep internal mappings, and never waits.
	cowCaptureSavePoint
)

// cowBeforeWrite captures the pages of fr that a copy-on-write save of f
// still has to capture, before they are written by a writer whose mark is
// made by path p.
func (f *MemoryFile) cowBeforeWrite(p DirtyMarkPath, fr memmap.FileRange) {
	c := f.cow.Load()
	if c == nil {
		return
	}
	tracing := CoWTraceOn()
	var t0, t1 int64
	if tracing {
		t0 = gohacks.Nanotime()
	}
	c.s.mu.Lock()
	if tracing {
		t1 = gohacks.Nanotime()
	}
	if !cowCapturePathEnabled(p) {
		c.skipLocked(fr)
		c.s.mu.Unlock()
		return
	}
	before := c.s.markBytes
	c.captureLocked(fr, cowCaptureMark)
	captured := int64(c.s.markBytes - before)
	c.s.mu.Unlock()
	if tracing {
		t2 := gohacks.Nanotime()
		if since := CoWTraceSinceResume(); captured != 0 && since >= 0 && since < 300*time.Millisecond || t2-t0 > 200_000 {
			// mark: lock wait ns, total ns, bytes captured.
			CoWTraceAt(t0, "mark", t1-t0, t2-t0, captured)
		}
	}
}

// cowBeforeRelease waits for a copy-on-write save of f to capture the pages of
// fr that it still has to, before the releaser decommits them: the copier
// captures them ahead of the rest, so that the release costs the save no
// staging beyond the copiers'. Only the releaser may wait so, since it holds
// no lock that writers need.
func (f *MemoryFile) cowBeforeRelease(fr memmap.FileRange) {
	c := f.cow.Load()
	if c == nil {
		return
	}
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	if !cowCapturePathEnabled(DirtyMarkDecommit) {
		c.skipLocked(fr)
		return
	}
	fr.End = min(fr.End, c.size)
	if fr.Start >= fr.End || c.firstPendingLocked(fr).Length() == 0 {
		return
	}
	c.priority = append(c.priority, fr)
	c.notify()
	c.s.releaseWaiters++
	for c.s.err == nil && c.firstPendingLocked(fr).Length() != 0 {
		c.s.cond.Wait()
	}
	c.s.releaseWaiters--
}

// cowScanWindow is the most bytes of the pending bitmap that a capture scans
// at once for the next pending pages, so that a large range costs in
// proportion to its length, however long its runs.
const cowScanWindow = 4 << 20

// captureLocked captures the pending pages of fr for a mark or the save
// point.
//
// +checklocks:c.s.mu
func (c *cowFile) captureLocked(fr memmap.FileRange, mode cowCaptureMode) {
	fr.Start = hostarch.PageRoundDown(fr.Start)
	fr.End = min(hostarch.MustPageRoundUp(fr.End), c.size)
	var (
		waited   time.Duration
		captured bool
	)
	for c.s.err == nil && c.pendingBytes != 0 && fr.Start < fr.End {
		win := memmap.FileRange{fr.Start, min(fr.End, fr.Start+cowScanWindow)}
		run := c.firstPendingLocked(win)
		if run.Length() == 0 {
			fr.Start = win.End
			continue
		}
		run, hole, err := c.trimHoleLocked(run)
		if err != nil {
			c.s.failLocked(err)
			break
		}
		if hole {
			fr.Start = run.End
			continue
		}
		if mode == cowCaptureMark && !c.s.spaceLocked(c.s.limit) {
			if wait := c.s.opts.StagingWait; waited < wait {
				waited += c.s.waitForBuffersLocked(wait - waited)
				// The copier may have captured pages of fr meanwhile.
				continue
			}
			if !c.s.spaceLocked(c.s.reserveLimit) && c.s.release {
				// A release never fails for its staging: the write
				// waits for the copiers, as long as they take.
				waited += c.s.waitForBuffersLocked(0)
				continue
			}
			if !c.s.spaceLocked(c.s.reserveLimit) {
				cowStagingFullSaves.Increment()
				c.s.failLocked(fmt.Errorf("a write waited %v for captured pages to be written: %w", waited, ErrCoWStagingFull))
				break
			}
			c.s.reserveCaptures++
		}
		fr.Start = c.capturePieceLocked(run, mode == cowCaptureSavePoint)
		captured = true
	}
	if mode == cowCaptureMark {
		if captured {
			c.s.markCaptures++
		}
		if waited != 0 {
			c.s.markWaited += waited
			c.s.markWaitedLongest = max(c.s.markWaitedLongest, waited)
		}
	}
}

// waitForBuffersLocked waits for buffers to be freed, at most d if d is not
// zero, and returns how long it waited.
//
// +checklocks:s.mu
func (s *CoWSave) waitForBuffersLocked(d time.Duration) time.Duration {
	s.markWaits++
	s.markWaiters++
	var timer *time.Timer
	if d != 0 {
		// Wake the mark once its wait is over, if a write has not by then.
		timer = time.AfterFunc(d, func() {
			s.mu.Lock()
			s.cond.Broadcast()
			s.mu.Unlock()
		})
	}
	start := gohacks.Nanotime()
	s.cond.Wait()
	waited := time.Duration(gohacks.Nanotime() - start)
	if timer != nil {
		timer.Stop()
	}
	s.markWaiters--
	if s.markWaiters == 0 {
		// Copiers left buffers to marks.
		s.notifyAllLocked()
	}
	return waited
}

// spaceLocked returns true if a capture fits in limit buffers.
//
// +checklocks:s.mu
func (s *CoWSave) spaceLocked(limit int) bool {
	return s.fill != nil || s.bufs-len(s.free) < limit
}

// takeFillLocked returns the buffer that captures are appended to, taking a
// free buffer, or allocating one, if there is none.
//
// +checklocks:s.mu
func (s *CoWSave) takeFillLocked() *cowBuf {
	if s.fill == nil {
		if n := len(s.free); n != 0 {
			s.fill = s.free[n-1]
			s.free = s.free[:n-1]
		} else {
			s.fill = new(cowBuf)
			s.bufs++
		}
		s.fillLen = 0
	}
	return s.fill
}

// capturePieceLocked copies the first pages of run, which are all pending, to
// the buffer being filled, as many as it holds, makes them captured, and
// returns the end of the pages it captured.
//
// Preconditions: s.spaceLocked(limit) for the limit that applies.
//
// +checklocks:c.s.mu
func (c *cowFile) capturePieceLocked(run memmap.FileRange, sweep bool) uint64 {
	buf := c.s.takeFillLocked()
	piece := memmap.FileRange{run.Start, run.Start + min(run.Length(), cowBufSize-c.s.fillLen)}
	data := buf.data[c.s.fillLen : c.s.fillLen+piece.Length()]
	n := 0
	c.f.forEachMappingSlice(piece, func(bs []byte) {
		n += copy(data[n:], bs)
	})
	buf.left += piece.Length()
	c.s.fillLen += piece.Length()
	if c.s.fillLen == cowBufSize {
		c.s.fill = nil
	}
	if sweep {
		c.s.sweepInFlight += piece.Length()
	} else {
		c.s.markBytes += piece.Length()
	}
	c.captured = append(c.captured, cowRun{fr: piece, data: data, buf: buf, sweep: sweep})
	c.unpendLocked(piece)
	return piece.End
}

// trimHoleLocked returns the first pages of run, which are all pending, at
// most cowSweepBytes of them: if they were never committed, as far as the save
// point's memory accounting knows, and the backing file has no data there,
// they are zero, and trimHoleLocked records them so, without reading them,
// which would commit them, and returns true; otherwise it returns the pages
// of run up to the first such hole, and false.
//
// It asks the host which of the pages it looks at are in memory (mincore of
// the Sentry's mapping), and only for one that is not whether the file holds
// data there (SEEK_DATA), which may be swapped out, or where the hole it
// starts ends: so it costs as much as the pages it returns, never as much as
// the data around them, which seeking the end of the data (SEEK_HOLE) would
// walk page by page (about 16 ms per GiB on shmem), with every write that
// captures waiting for it. Pages that it returns as data are read, whatever
// they have become since the save point; and a pending page that it finds a
// hole is still zero, since only a write or a punch, which capture it first,
// can make it otherwise.
//
// +checklocks:c.s.mu
func (c *cowFile) trimHoleLocked(run memmap.FileRange) (memmap.FileRange, bool, error) {
	segs := c.meta.MemAcct
	i := sort.Search(len(segs), func(i int) bool { return segs[i].End > run.Start })
	if i == len(segs) || segs[i].Start > run.Start {
		panic(fmt.Sprintf("pending page %#x of MemoryFile %p is not in its memory accounting", run.Start, c.f))
	}
	run.End = min(run.End, segs[i].End, run.Start+cowSweepBytes)
	if segs[i].KnownCommitted || c.f.opts.DiskBackedFile {
		// Filesystems such as FUSE may answer SEEK_DATA without accounting
		// for dirty page cache pages.
		return run, false, nil
	}
	data, err := c.findDataLocked(run, segs[i].End)
	if err != nil {
		return memmap.FileRange{}, false, err
	}
	if hole := (memmap.FileRange{run.Start, data.Start}); hole.Length() != 0 {
		for page := hole.Start / hostarch.PageSize; page < hole.End/hostarch.PageSize; page++ {
			i := c.index(page)
			c.results[i] = cowPageZero
			c.hashes[i] = zeroPageXXH64
			if c.tHashes != nil && c.tHashes[i] != zeroPageXXH64 {
				c.holeEscapes = append(c.holeEscapes, page*hostarch.PageSize)
			}
		}
		c.holeBytes += hole.Length()
		c.unpendLocked(hole)
		return hole, true, nil
	}
	return data, false, nil
}

// findDataLocked returns the first data of the backing file in run, which
// ends no further than segEnd, the end of its memory accounting segment, as
// trimHoleLocked says: the pages from run.Start that are in memory, or the
// first page that holds data after the hole that run starts with, or an
// empty range at run.End if run is all hole.
//
// +checklocks:c.s.mu
func (c *cowFile) findDataLocked(run memmap.FileRange, segEnd uint64) (memmap.FileRange, error) {
	if c.holeCache.Contains(run.Start) {
		end := min(c.holeCache.End, run.End)
		return memmap.FileRange{end, end}, nil
	}
	resident := c.s.residency[:run.Length()/hostarch.PageSize]
	var (
		n   int
		err error
	)
	c.f.forEachMappingSlice(run, func(bs []byte) {
		if err == nil {
			err = cowMincore(bs, resident[n:n+len(bs)/hostarch.PageSize])
			n += len(bs) / hostarch.PageSize
		}
	})
	if err != nil {
		return memmap.FileRange{}, fmt.Errorf("failed to find the pages of MemoryFile backing file in memory: %w", err)
	}
	if cowResidentHook != nil {
		cowResidentHook(run, resident)
	}
	if resident[0]&1 != 0 {
		k := 1
		for k < len(resident) && resident[k]&1 != 0 {
			k++
		}
		return memmap.FileRange{run.Start, run.Start + uint64(k)*hostarch.PageSize}, nil
	}
	// The next data up to the end of the segment, so that the hole is
	// cached for the pieces of it that follow.
	next, err := cowNextData(c.f.FD(), run.Start, segEnd)
	if err != nil {
		return memmap.FileRange{}, fmt.Errorf("failed to find data ranges in MemoryFile backing file: %w", err)
	}
	c.holeCache = memmap.FileRange{run.Start, next}
	if next >= run.End {
		return memmap.FileRange{run.End, run.End}, nil
	}
	// A page that holds data but is not in memory is swapped out: it is
	// read, which swaps it in; and so are the pages not in memory that
	// follow it, up to the next one that is, cowSwappedRunPages at most, as
	// one piece, rather than a look and a seek each, as a swapped-out range
	// would otherwise take. The piece is read with s.mu held, so marks wait
	// for its swap-ins, cowSwappedRunPages of them at most (some ms from
	// zswap, more from a disk); and those of its pages that are holes are
	// read as zero, which commits them, cowSwappedRunPages-1 at most.
	start := (next - run.Start) / hostarch.PageSize
	end := start + 1
	for end < uint64(len(resident)) && end-start < cowSwappedRunPages && resident[end]&1 == 0 {
		end++
	}
	return memmap.FileRange{next, run.Start + end*hostarch.PageSize}, nil
}

// cowSwappedRunPages is the most pages, swapped out or holes, that
// findDataLocked returns as one piece after a page that holds data but is not
// in memory: those of a dirty tracking unit.
const cowSwappedRunPages = 16

// cowMincore and cowSeek are mincore and unix.Seek, which call cowSysHook
// first, if it is not nil; and findDataLocked calls cowResidentHook, if it is
// not nil, with what mincore found of a run, which it may change. Only tests
// set them.
var (
	cowSysHook      func(sysno uintptr, whence int)
	cowResidentHook func(run memmap.FileRange, resident []byte)
)

func cowMincore(s []byte, buf []byte) error {
	if cowSysHook != nil {
		cowSysHook(unix.SYS_MINCORE, 0)
	}
	return mincore(s, buf)
}

func cowSeek(fd int, off int64, whence int) (int64, error) {
	if cowSysHook != nil {
		cowSysHook(unix.SYS_LSEEK, whence)
	}
	return unix.Seek(fd, off, whence)
}

// cowNextData returns the offset of the first page of the file at fd at or
// after off that holds data, or end if there is none before end.
func cowNextData(fd int, off, end uint64) (uint64, error) {
	data, err := cowSeek(fd, int64(off), unix.SEEK_DATA)
	if err == unix.ENXIO || (err == nil && uint64(data) >= end) {
		return end, nil
	}
	if err != nil {
		return 0, fmt.Errorf("SEEK_DATA from %#x: %w", off, err)
	}
	if data < int64(off) {
		return 0, fmt.Errorf("SEEK_DATA from %#x returned %#x", off, data)
	}
	return max(hostarch.PageRoundDown(uint64(data)), off), nil
}

func (c *cowFile) notify() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// +checklocks:s.mu
func (s *CoWSave) notifyAllLocked() {
	for _, c := range s.files {
		c.notify()
	}
}

// written releases n bytes of r once they are written or found not to need
// writing; its buffer is reused once all of its bytes are.
func (s *CoWSave) written(r cowRun, n uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.buf.left -= n; r.buf.left == 0 {
		if r.buf == s.fill {
			s.fillLen = 0
		} else {
			s.free = append(s.free, r.buf)
		}
	}
	if r.sweep {
		s.sweepInFlight -= n
	}
	s.cond.Broadcast()
	// Every copier may be waiting for buffers.
	s.notifyAllLocked()
}

// failLocked fails the save: marks stop capturing, those waiting return, and
// copiers stop.
//
// +checklocks:s.mu
func (s *CoWSave) failLocked(err error) {
	if s.err != nil {
		return
	}
	s.err = err
	close(s.failed)
	for _, c := range s.files {
		c.f.cow.CompareAndSwap(c, nil)
	}
	s.notifyAllLocked()
	s.cond.Broadcast()
}

func (s *CoWSave) fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failLocked(err)
}

// Cancel fails the save with err, unless it ended: it stops copying, writes
// stop capturing, and SaveTo of its MemoryFiles fails promptly. MemoryFiles
// that SaveTo did not save can be frozen again.
func (s *CoWSave) Cancel(err error) {
	s.mu.Lock()
	files := slices.Clone(s.files)
	s.failLocked(fmt.Errorf("copy-on-write save cancelled: %w", err))
	s.mu.Unlock()
	for _, c := range files {
		c.f.mu.Lock()
		if c.f.cowFrozen == c {
			c.f.cowFrozen = nil
		}
		c.f.mu.Unlock()
	}
}

// EndRelease ends the release semantics of s (CoWOpts.Release), for a release
// that is aborted before its tasks resume: from then on, a write that finds
// the staging and its reserve full fails the save, as one of a live save
// does, rather than wait for the copiers without bound. Writes waiting so
// already wait no longer than StagingWait in all.
func (s *CoWSave) EndRelease() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.release {
		return
	}
	s.release = false
	s.cond.Broadcast()
}

// Copying returns true once SaveTo of one of s's MemoryFiles started s's
// copiers.
func (s *CoWSave) Copying() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.started
}

// takeCoWSave returns the copy-on-write save of f that FreezeForCoWSave
// started, if any, and ends it as far as f is concerned.
func (f *MemoryFile) takeCoWSave() *cowFile {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.cowFrozen
	f.cowFrozen = nil
	return c
}

// startCopies starts the copier of every MemoryFile of s, writing to pf, once.
func (s *CoWSave) startCopies(pf *AsyncPagesFileSave) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return
	}
	s.started = true
	for _, c := range s.files {
		s.copiers.Add(1)
		go func() {
			defer s.copiers.Done()
			err := c.copy(pf)
			if err != nil {
				s.fail(err)
			}
			c.copyErr = err
			close(c.done)
		}()
	}
}

// cowSaveTo is SaveTo for a MemoryFile frozen by FreezeForCoWSave: it starts
// the copiers of every MemoryFile of the save, waits for f's to have written
// its pages to opts.PagesFile, and writes the metadata of f at the save point
// to w.
func (f *MemoryFile) cowSaveTo(ctx context.Context, w io.Writer, c *cowFile, opts *SaveOpts) (retErr error) {
	s := c.s
	defer func() {
		if retErr != nil {
			// No copier may write to the pages file once SaveTo fails, and
			// what they enqueued is not written.
			s.fail(retErr)
			s.copiers.Wait()
			if opts.PagesFile != nil {
				opts.PagesFile.abort(retErr)
			}
		}
	}()
	if opts.PagesFile == nil || opts.PagesFile.aw.NeedRegisterSourceFD() {
		return fmt.Errorf("a copy-on-write save requires a pages file written from the Sentry's buffers")
	}
	s.startCopies(opts.PagesFile)
	<-c.done
	if c.copyErr != nil {
		return c.copyErr
	}
	st := &c.copyStats
	c.s.mu.Lock()
	escapes := st.escapes + uint64(len(c.holeEscapes))
	firstEscapes := append(slices.Clone(c.holeEscapes), st.firstEscapes...)
	firstEscapes = firstEscapes[:min(len(firstEscapes), maxDirtyEscapesReported)]
	zeroBytes := st.zeroBytes + c.holeBytes
	skippedBytes, skippedEscapes := c.skippedBytes, c.skippedLocked(firstEscapes)
	c.s.mu.Unlock()
	if escapes != 0 {
		var skipped string
		if DirtyMarkPath(disabledCoWCapturePath.Load()) != DirtyMarkNone {
			skipped = fmt.Sprintf("; the path whose captures are disabled skipped %d pending pages, which hold %d of the first %d", skippedBytes/hostarch.PageSize, skippedEscapes, len(firstEscapes))
		}
		log.Warningf("MemoryFile(%p): copy-on-write save: %d pages written without being captured, starting at %#x%s", f, escapes, firstEscapes, skipped)
		return fmt.Errorf("copy-on-write save of MemoryFile %p: %d %w", f, escapes, ErrCoWEscapes)
	}

	// Build the metadata from the save point's memory accounting and the
	// captured pages, as SaveTo's scan does.
	timeMetadataStart := gohacks.Nanotime()
	img, err := newImageSaver(f, opts, nil)
	if err != nil {
		return err
	}
	pb := c.meta
	memAcct := pb.MemAcct
	pb.MemAcct = nil
	appendMemAcct := func(s *pgallocpb.MemAcctRangeProto, fr memmap.FileRange, committed bool) {
		if n := len(pb.MemAcct); n != 0 {
			last := pb.MemAcct[n-1]
			if last.End == fr.Start && last.Kind == s.Kind && last.MemCgId == s.MemCgId && last.KnownCommitted == committed {
				last.End = fr.End
				return
			}
		}
		pb.MemAcct = append(pb.MemAcct, &pgallocpb.MemAcctRangeProto{
			Start:          fr.Start,
			End:            fr.End,
			Kind:           s.Kind,
			MemCgId:        s.MemCgId,
			KnownCommitted: committed,
		})
	}
	var committedBytes uint64
	for _, ma := range memAcct {
		for off := ma.Start; off < ma.End; off += hostarch.PageSize {
			page := off / hostarch.PageSize
			var (
				e         checkpointimage.Extent
				hasExtent bool
				baseHash  uint64
				hasHash   bool
			)
			if img.base != nil {
				e, hasExtent, baseHash, hasHash = img.baseCursor.Lookup(off)
			}
			clean := img.isClean(off)
			var (
				result uint32
				i      uint64
				zero   bool
			)
			if clean {
				zero = !hasExtent
			} else {
				if c.saved[page/64]&(1<<(page%64)) == 0 {
					panic(fmt.Sprintf("page %#x of MemoryFile %p is neither clean nor saved", off, f))
				}
				i = c.index(page)
				result = c.results[i]
				if result == cowPageUncaptured {
					panic(fmt.Sprintf("page %#x of MemoryFile %p is neither clean nor captured", off, f))
				}
				zero = result == cowPageZero
			}
			committed := !zero || (ma.KnownCommitted && !opts.ExcludeCommittedZeroPages)
			appendMemAcct(ma, memmap.FileRange{off, off + hostarch.PageSize}, committed)
			if !committed {
				continue
			}
			committedBytes += hostarch.PageSize
			pageFR := memmap.FileRange{off, off + hostarch.PageSize}
			switch {
			case clean:
				if !hasHash {
					baseHash = zeroPageXXH64
				}
				img.appendHash(baseHash)
				if hasExtent {
					img.emitBase(e, off)
				}
			case result == cowPageZero:
				img.appendHash(zeroPageXXH64)
			case result == cowPageBase:
				img.appendHash(c.hashes[i])
				if !hasExtent {
					panic(fmt.Sprintf("page %#x of MemoryFile %p refers to a base page that has no extent", off, f))
				}
				img.emitBase(e, off)
			default:
				img.appendHash(c.hashes[i])
				img.appendExtent(pageFR, 0, uint64(result-1)*hostarch.PageSize)
			}
		}
	}
	pb.Extents = img.extents
	pb.PageHashes = img.hashes
	if err := checkpointimage.WriteRecord(w, pb); err != nil {
		return fmt.Errorf("failed to write metadata: %w", err)
	}

	s.mu.Lock()
	markCaptures, markBytes, markWaits, markWaited, markWaitedLongest, reserveCaptures := s.markCaptures, s.markBytes, s.markWaits, s.markWaited, s.markWaitedLongest, s.reserveCaptures
	peakBytes, metadataBytes := uint64(s.bufs)*cowBufSize, s.metadataBytes
	s.mu.Unlock()
	if st := opts.Stats; st != nil {
		st.WrittenBytes += c.copyStats.writtenBytes
		st.BaseBytes += c.copyStats.baseBytes
		st.ZeroBytes += zeroBytes
		st.Extents += len(pb.Extents)
		// The save's own counters, for all of its MemoryFiles: those saved
		// before f ended their copies before f's.
		st.CoWCaptures = markCaptures
		st.CoWCapturedBytes = markBytes
		st.CoWStagingWaits = markWaits
		st.CoWStagingWaited = markWaited
		st.CoWStagingLongestWait = markWaitedLongest
		st.CoWStagingPeakBytes = peakBytes
		st.CoWStagingReserveCaptures = reserveCaptures
		st.CoWMetadataBytes = metadataBytes
	}
	log.Infof("MemoryFile(%p): copy-on-write save copied in %s: %d bytes written to the pages file, %d bytes in the base image, %d bytes zero, %d bytes committed; metadata in %s. The save so far: marks captured %d bytes in %d marks (%d pieces into the reserve), waited %d times for %s, one mark %s at most; %d bytes of buffers, %d bytes of per-page metadata",
		f, c.copyStats.took, c.copyStats.writtenBytes, c.copyStats.baseBytes, zeroBytes, committedBytes, time.Duration(gohacks.Nanotime()-timeMetadataStart), markBytes, markCaptures, reserveCaptures, markWaits, markWaited, markWaitedLongest, peakBytes, metadataBytes)
	return nil
}

// copy captures every page of c still pending, and writes the captured pages
// to pf, until none is pending or the save fails.
func (c *cowFile) copy(pf *AsyncPagesFileSave) error {
	if d := c.s.opts.CopyDelay; d != 0 || c.s.copyGate != nil {
		var delay <-chan time.Time
		if d != 0 {
			delay = time.After(d)
		}
		select {
		case <-delay:
		case <-c.s.copyGate:
		case <-c.s.failed:
		}
	}
	if c.s.opts.FailCopy {
		return errCoWCopyFailed
	}
	start := gohacks.Nanotime()
	amfs := &asyncMemoryFileSave{f: c.f, pf: pf}
	st := &c.copyStats
	var processErr error
	// process writes the pages of r that hold data that is not in base.
	process := func(r cowRun) {
		release := func(n uint64) { c.s.written(r, n) }
		var runStart uint64
		var runData []byte
		flush := func() {
			if len(runData) == 0 {
				return
			}
			fr := memmap.FileRange{runStart, runStart + uint64(len(runData))}
			off := pf.enqueue(apsRange{amfs: amfs, FileRange: fr, src: runData, release: release})
			if (off+fr.Length())/hostarch.PageSize >= uint64(cowPageBase) {
				processErr = fmt.Errorf("pages file of %d bytes too large for a copy-on-write save", off+fr.Length())
			}
			i := c.index(fr.Start / hostarch.PageSize)
			for k := uint64(0); k < fr.Length()/hostarch.PageSize; k++ {
				c.results[i+k] = uint32(1 + off/hostarch.PageSize + k)
			}
			st.writtenBytes += fr.Length()
			runData = nil
		}
		var unwritten uint64
		for k := 0; k < len(r.data); k += hostarch.PageSize {
			off := r.fr.Start + uint64(k)
			i := c.index(off / hostarch.PageSize)
			pg := r.data[k : k+hostarch.PageSize]
			h := xxhash.Sum64(pg)
			c.hashes[i] = h
			if c.tHashes != nil && c.tHashes[i] != h {
				st.escapes++
				if len(st.firstEscapes) < maxDirtyEscapesReported {
					st.firstEscapes = append(st.firstEscapes, off)
				}
			}
			result := uint32(cowPageUncaptured)
			if c.base != nil {
				if _, hasExtent := c.base.ExtentAt(off); hasExtent {
					if bh, hasHash := c.base.HashAt(off); hasHash && bh == h {
						result = cowPageBase
					}
				}
			}
			if result == cowPageUncaptured && h == zeroPageXXH64 && bytes.Equal(pg, zeroPageBytes[:]) {
				result = cowPageZero
			}
			if result != cowPageUncaptured {
				flush()
				c.results[i] = result
				unwritten += hostarch.PageSize
				if result == cowPageBase {
					st.baseBytes += hostarch.PageSize
				} else {
					st.zeroBytes += hostarch.PageSize
				}
				continue
			}
			if len(runData) == 0 {
				runStart = off
				runData = pg
			} else {
				runData = runData[:len(runData)+hostarch.PageSize]
			}
		}
		flush()
		if unwritten != 0 {
			c.s.written(r, unwritten)
		}
	}

	var sweepNext uint64
	CoWTrace("copier-start", 0, 0, 0)
	defer CoWTrace("copier-end", 0, 0, 0)
	for {
		tl0 := gohacks.Nanotime()
		c.s.mu.Lock()
		tl1 := gohacks.Nanotime()
		runs := c.captured
		c.captured = nil
		err := c.s.err
		swept := false
		if err == nil && len(runs) == 0 && c.pendingBytes != 0 && c.s.sweepInFlight < c.s.sweepMax && c.s.markWaiters == 0 && c.s.spaceLocked(c.s.limit) {
			swept, err = c.sweepLocked(&sweepNext)
			runs = c.captured
			c.captured = nil
		}
		pendingBytes := c.pendingBytes
		c.s.mu.Unlock()
		if tl2 := gohacks.Nanotime(); tl2-tl1 > 200_000 || tl1-tl0 > 200_000 {
			// copier lock: wait ns, hold ns, swept.
			sw := int64(0)
			if swept {
				sw = 1
			}
			CoWTraceAt(tl0, "copier-lock", tl1-tl0, tl2-tl1, sw)
		}
		if err != nil {
			return err
		}
		if err := pf.exitError(); err != nil {
			return err
		}
		for _, r := range runs {
			process(r)
		}
		if processErr != nil {
			return processErr
		}
		if len(runs) != 0 || swept {
			continue
		}
		if pendingBytes == 0 {
			break
		}
		// Have the pages enqueued so far written, rather than held until
		// more fill the pages file's write, before waiting for buffers.
		pf.push()
		<-c.wake
	}
	st.took = time.Duration(gohacks.Nanotime() - start)
	return nil
}

// sweepLocked captures the next pending pages of c, those that releases wait
// for first, up to cowSweepBytes, as far as the copiers' share of buffers
// allows; pages never committed are found zero without reading them. It
// returns true if it made progress.
//
// +checklocks:c.s.mu
func (c *cowFile) sweepLocked(next *uint64) (bool, error) {
	var run memmap.FileRange
	for len(c.priority) != 0 && run.Length() == 0 {
		fr := c.priority[0]
		win := memmap.FileRange{fr.Start, min(fr.End, fr.Start+cowScanWindow)}
		if run = c.firstPendingLocked(win); run.Length() == 0 {
			if win.End < fr.End {
				c.priority[0].Start = win.End
			} else {
				c.priority = c.priority[1:]
			}
		}
	}
	inOrder := run.Length() == 0
	if inOrder {
		// Pages before next were all captured: the sweep captured or
		// found zero those that marks and releases did not.
		if *next >= c.size {
			panic(fmt.Sprintf("%d bytes pending, none before %#x", c.pendingBytes, *next))
		}
		win := memmap.FileRange{*next, min(c.size, *next+cowScanWindow)}
		if run = c.firstPendingLocked(win); run.Length() == 0 {
			*next = win.End
			return true, nil
		}
	}
	run.End = min(run.End, run.Start+cowSweepBytes)
	run, hole, err := c.trimHoleLocked(run)
	if err != nil {
		return false, err
	}
	end := run.End
	if !hole {
		end = run.Start
		for end < run.End && c.s.sweepInFlight < c.s.sweepMax && c.s.spaceLocked(c.s.limit) {
			end = c.capturePieceLocked(memmap.FileRange{end, run.End}, true /* sweep */)
		}
	}
	if inOrder {
		*next = end
	}
	return true, nil
}

// enqueue enqueues r for writing and returns the offset in the pages file at
// which it will be written.
func (apfs *AsyncPagesFileSave) enqueue(r apsRange) uint64 {
	apfs.mu.Lock()
	off := apfs.saveOff
	apfs.unsaved.PushBack(r)
	apfs.saveOff += r.Length()
	apfs.mu.Unlock()
	apfs.stStatus.Notify(apsSTPending)
	return off
}

// exitError returns the error that ended async page saving early, if it did.
func (apfs *AsyncPagesFileSave) exitError() error {
	apfs.mu.Lock()
	defer apfs.mu.Unlock()
	if apfs.exited && apfs.exitErr != nil {
		return apfs.exitErr
	}
	return nil
}

// Negative controls of copy-on-write saves: as dirty tracking's marks,
// captures can be disabled one path at a time, so that tests check that
// CoWOpts.Verify catches the writes they then miss.

// disabledCoWCapturePath is the DirtyMarkPath whose captures are disabled
// by TestOnlyDisableCoWCapturePath, or DirtyMarkNone.
var disabledCoWCapturePath atomic.Uint32

// TestOnlyDisableCoWCapturePath disables the captures made before the writes
// that p marks, and enables those of every other path; DirtyMarkNone enables
// every path. Only the paths for which CoWCapturePathGated is true have
// captures to disable. It must only be used by tests.
func TestOnlyDisableCoWCapturePath(p DirtyMarkPath) {
	disabledCoWCapturePath.Store(uint32(p))
}

// CoWCapturePathGated returns true if p's captures can be disabled by
// TestOnlyDisableCoWCapturePath: p is a path that copy-on-write saves capture
// before.
func CoWCapturePathGated(p DirtyMarkPath) bool {
	switch p {
	case DirtyMarkMapInternal, DirtyMarkDecommit, DirtyMarkTmpfsWrite, DirtyMarkIOUring, DirtyMarkWriteProtectFault:
		return true
	default:
		return false
	}
}

// cowCapturePathEnabled returns false if p's captures were disabled by
// TestOnlyDisableCoWCapturePath.
func cowCapturePathEnabled(p DirtyMarkPath) bool {
	d := DirtyMarkPath(disabledCoWCapturePath.Load())
	return d == DirtyMarkNone || d != p
}
