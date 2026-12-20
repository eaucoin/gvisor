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

//go:build !pagesize_64k

package pgalloc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	"golang.org/x/sys/unix"
	"gvisor.dev/gvisor/pkg/hostarch"
	"gvisor.dev/gvisor/pkg/safemem"
	"gvisor.dev/gvisor/pkg/sentry/memmap"
	pgallocpb "gvisor.dev/gvisor/pkg/sentry/pgalloc/pgalloc_metadata_go_proto"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
	"gvisor.dev/gvisor/pkg/sentry/usage"
	"gvisor.dev/gvisor/pkg/sync"
)

// cowWriter writes pages of fr after a save point, as one of the writers that
// copy-on-write saves capture before, and returns the pages it changed.
type cowWriter struct {
	name string
	path DirtyMarkPath
	// write changes pages of fr, which f allocated, after f was frozen, and
	// returns the offsets of the pages it changed.
	write func(t *testing.T, f *MemoryFile, fr memmap.FileRange) []uint64
}

var cowWriters = []cowWriter{
	{
		// The Sentry's own writes: page cache fills, copy-on-write breaks,
		// CopyOut through MemoryManagers' internal mappings.
		name: "MapInternal",
		path: DirtyMarkMapInternal,
		write: func(t *testing.T, f *MemoryFile, fr memmap.FileRange) []uint64 {
			written := pageRange(fr, 3, 2)
			ims, err := f.MapInternal(written, hostarch.Write)
			if err != nil {
				t.Fatalf("MapInternal: %v", err)
			}
			if _, err := safemem.ZeroSeq(ims); err != nil {
				t.Fatalf("ZeroSeq: %v", err)
			}
			return pageOffsets(written)
		},
	},
	{
		// The application's first write to write-protected memory, which
		// the MemoryManager marks before it makes the memory writable.
		name: "fault",
		path: DirtyMarkWriteProtectFault,
		write: func(t *testing.T, f *MemoryFile, fr memmap.FileRange) []uint64 {
			written := pageRange(fr, 16, 16)
			f.MarkDirtyBy(DirtyMarkWriteProtectFault, written)
			for _, off := range pageOffsets(written) {
				fillPage(f, off, 7)
			}
			return pageOffsets(written)
		},
	},
	{
		// tmpfs's writes to a disk-backed MemoryFile, through its FD.
		name: "tmpfs",
		path: DirtyMarkTmpfsWrite,
		write: func(t *testing.T, f *MemoryFile, fr memmap.FileRange) []uint64 {
			written := pageRange(fr, 50, 2)
			f.MarkDirtyBy(DirtyMarkTmpfsWrite, written)
			pg := make([]byte, page)
			for _, off := range pageOffsets(written) {
				patternPage(pg, off, 8)
				if _, err := unix.Pwrite(f.FD(), pg, int64(off)); err != nil {
					t.Fatalf("Pwrite: %v", err)
				}
			}
			return pageOffsets(written)
		},
	},
	{
		name: "Decommit",
		path: DirtyMarkDecommit,
		write: func(t *testing.T, f *MemoryFile, fr memmap.FileRange) []uint64 {
			decommitted := pageRange(fr, 40, 2)
			f.Decommit(decommitted)
			return pageOffsets(decommitted)
		},
	},
	{
		// Pages freed after the save point, released once the copier has
		// captured them, and allocated again.
		name: "release",
		path: DirtyMarkDecommit,
		write: func(t *testing.T, f *MemoryFile, fr memmap.FileRange) []uint64 {
			freed := pageRange(fr, 60, 4)
			f.DecRef(freed)
			waitForRelease(t, f)
			if again := allocate(t, f, freed.Length(), AllocOpts{Kind: usage.Anonymous}); again != freed {
				t.Fatalf("pages %v allocated again as %v", freed, again)
			}
			return pageOffsets(freed)
		},
	},
}

// newCoWTestFile returns an imageTestFile of n pages, tracked, as
// copy-on-write saves require.
func newCoWTestFile(t *testing.T, n uint64) *imageTestFile {
	t.Helper()
	tf := newImageTestFile(t, n)
	trackForCoW(tf.f)
	return tf
}

// trackForCoW makes f tracked, as copy-on-write saves require.
func trackForCoW(f *MemoryFile) {
	f.EnableDirtyTracking()
	f.SwapDirty(true /* paused */)
}

// contents returns a copy of the pages of fr in f.
func contents(f *MemoryFile, fr memmap.FileRange) []byte {
	var b []byte
	f.forEachMappingSlice(fr, func(bs []byte) {
		b = append(b, bs...)
	})
	return b
}

// checkContents checks that the pages of fr in f are want.
func checkContents(t *testing.T, f *MemoryFile, fr memmap.FileRange, want []byte) {
	t.Helper()
	if err := f.AwaitLoadAll(); err != nil {
		t.Fatalf("AwaitLoadAll: %v", err)
	}
	got := contents(f, fr)
	bad := 0
	for i := 0; i < len(want); i += page {
		if !bytes.Equal(got[i:i+page], want[i:i+page]) {
			if bad < 8 {
				t.Errorf("page %#x: got %s, want %s", fr.Start+uint64(i), describePage(got[i:i+page]), describePage(want[i:i+page]))
			}
			bad++
		}
	}
	if bad != 0 {
		t.Errorf("%d pages differ from the save point", bad)
	}
}

// freezeCoW freezes tf.f for a copy-on-write save with opts, a delta of
// parent if parent is not nil, and returns the options to save it with and
// the save.
func freezeCoW(t *testing.T, tf *imageTestFile, parent *testImage, opts CoWOpts) (SaveOpts, *CoWSave) {
	t.Helper()
	s := NewCoWSave(opts)
	saveOpts := SaveOpts{PageHashes: true}
	if parent != nil {
		saveOpts.Dirty = dirtySetOf(tf.f, tf.clean)
		saveOpts.Base = parent.mfImage()
	}
	if err := tf.f.FreezeForCoWSave(&saveOpts, s); err != nil {
		t.Fatalf("FreezeForCoWSave: %v", err)
	}
	return saveOpts, s
}

// saveCoW saves files, frozen for one copy-on-write save, in order, each with
// its options, to one image whose pages file pw writes, and returns the first
// error.
func saveCoW(pw *testPagesWriter, files []*MemoryFile, opts []SaveOpts) error {
	ip := &pgallocpb.ImageProto{Layers: []*pgallocpb.LayerProto{{}}, PageHash: checkpointimage.PageHashXXH64}
	w := checkpointimage.NewWriter(&bytes.Buffer{}, ip)
	var err error
	for i, f := range files {
		opts[i].PagesFile = pw.apfs
		if err = f.SaveTo(context.Background(), w, &opts[i]); err != nil {
			break
		}
	}
	pw.apfs.MemoryFilesDone()
	if perr := <-pw.done; perr != nil && err == nil {
		err = perr
	}
	return err
}

// newCoWPagesWriter returns a testPagesWriter that writes its pages file to
// w, or to its buffer if w is nil, maxWriteBytes at most at once.
func newCoWPagesWriter(t *testing.T, w io.Writer, maxWriteBytes uint64) *testPagesWriter {
	t.Helper()
	pw := &testPagesWriter{done: make(chan error, 1)}
	if w == nil {
		w = &pw.buf
	}
	apfs, err := StartAsyncPagesFileSave(stateio.NewIOWriter(w, maxWriteBytes, 16, 4), func(err error) { pw.done <- err })
	if err != nil {
		t.Fatalf("StartAsyncPagesFileSave: %v", err)
	}
	pw.apfs = apfs
	return pw
}

// stagingOf returns how many buffers s allocated, how many bytes marks
// captured, how many times they waited and captured into the reserve, and the
// longest that one waited.
func stagingOf(s *CoWSave) (bufs int, markBytes, waits, reserved uint64, longest time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bufs, s.markBytes, s.markWaits, s.reserveCaptures, s.markWaitedLongest
}

// waitFor polls cond until it returns true, failing the test after
// testWaitTimeout.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(testWaitTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestCoWSaveIsSavePoint checks that a copy-on-write save, whole or a delta,
// saves the memory of its save point although every kind of writer changes
// it while the save copies it, and that its image is the image that a save
// of the same moment writes, but for where in its pages file it puts pages.
func TestCoWSaveIsSavePoint(t *testing.T) {
	for _, delta := range []bool{false, true} {
		t.Run(fmt.Sprintf("delta=%v", delta), func(t *testing.T) {
			tf := newCoWTestFile(t, 64)
			var parent *testImage
			if delta {
				parent = saveTestImage(t, tf.f, nil, nil)
				tf.write(1, 1)
				tf.write(3, 1)
				tf.zero(4)
				tf.rewrite(5)
				tf.write(20, 1)
				tf.write(61, 1)
			}
			// A save of the save point, for comparison, and its memory.
			var reference *testImage
			if delta {
				reference = saveTestImage(t, tf.f, parent, tf.clean)
			} else {
				reference = saveTestImage(t, tf.f, nil, nil)
			}
			want := contents(tf.f, tf.fr)

			// The copier starts late, so that writers capture most pages
			// they write.
			opts, _ := freezeCoW(t, tf, parent, CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Minute, Verify: true, CopyDelay: 100 * time.Millisecond})
			finish := newTestPagesWriter(t).startSave(tf.f, parent, opts)
			var written []uint64
			for _, w := range cowWriters {
				written = append(written, w.write(t, tf.f, tf.fr)...)
			}
			ti := finish(t)
			// The next epoch holds every page written after the save point,
			// those freed, released and allocated again included, whether the
			// copier or a writer captured them.
			next := tf.f.SwapDirty(true /* paused */)
			for _, off := range written {
				if !next.Contains(off) {
					t.Errorf("page %#x, written after the save point, is not dirty in the next epoch", off)
				}
			}

			restored := loadTestImage(t, ti)
			checkContents(t, restored, tf.fr, want)
			gm, wm := ti.mfImage(), reference.mfImage()
			for off := tf.fr.Start; off < tf.fr.End; off += page {
				gh, gok := gm.HashAt(off)
				wh, wok := wm.HashAt(off)
				if gok != wok || gh != wh {
					t.Errorf("page %#x: hash %#x, %t; the reference's %#x, %t", off, gh, gok, wh, wok)
				}
				ge, gext := gm.ExtentAt(off)
				we, wext := wm.ExtentAt(off)
				if gext != wext || (gext && ge.Layer != we.Layer) {
					t.Errorf("page %#x: extent %+v, %t; the reference's %+v, %t", off, ge, gext, we, wext)
				}
			}
			if got, want := committedOf(ti), committedOf(reference); !slices.Equal(got, want) {
				t.Errorf("known-committed ranges %v, the reference's %v", got, want)
			}
			if got, max := uint64(len(ti.pages)), uint64(len(reference.pages)); got != max {
				t.Errorf("wrote %d bytes of pages, the reference %d", got, max)
			}
		})
	}
}

// committedOf returns the known-committed ranges of ti's MemoryFile, merged.
func committedOf(ti *testImage) []memmap.FileRange {
	var frs []memmap.FileRange
	for _, s := range ti.img.MemoryFiles[0].MemAcct {
		if !s.KnownCommitted {
			continue
		}
		if n := len(frs); n != 0 && frs[n-1].End == s.Start {
			frs[n-1].End = s.End
		} else {
			frs = append(frs, memmap.FileRange{s.Start, s.End})
		}
	}
	return frs
}

// TestCoWSaveNegativeControls checks that CoWOpts.Verify catches the writes
// of each writer when its captures are disabled, and only then.
func TestCoWSaveNegativeControls(t *testing.T) {
	for _, w := range cowWriters {
		for _, disabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/disabled=%v", w.name, disabled), func(t *testing.T) {
				tf := newCoWTestFile(t, 64)
				// Every written page holds data at the save point.
				for _, off := range pageOffsets(tf.fr) {
					fillPage(tf.f, off, 2)
				}
				opts, _ := freezeCoW(t, tf, nil, CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Minute, Verify: true, CopyDelay: 100 * time.Millisecond})
				if disabled {
					TestOnlyDisableCoWCapturePath(w.path)
					t.Cleanup(func() { TestOnlyDisableCoWCapturePath(DirtyMarkNone) })
				}
				pw := newTestPagesWriter(t)
				saved := make(chan error, 1)
				go func() {
					saved <- saveCoW(pw, []*MemoryFile{tf.f}, []SaveOpts{opts})
				}()
				c := tf.f.cow.Load()
				written := w.write(t, tf.f, tf.fr)
				TestOnlyDisableCoWCapturePath(DirtyMarkNone)
				if err := <-saved; disabled != errors.Is(err, ErrCoWEscapes) {
					t.Errorf("SaveTo: %v, want ErrCoWEscapes: %t", err, disabled)
				}
				// The pages written are recorded as skipped by the
				// disabled path, and only then, so that the escapes can
				// be told to be that path's.
				c.s.mu.Lock()
				skippedBytes, skipped := c.skippedBytes, c.skippedLocked(written)
				c.s.mu.Unlock()
				if !disabled && (skippedBytes != 0 || skipped != 0) {
					t.Errorf("%d bytes recorded as skipped, %d of the %d pages written, want none", skippedBytes, skipped, len(written))
				}
				if disabled && (skippedBytes == 0 || skipped != len(written)) {
					t.Errorf("%d bytes recorded as skipped, %d of the %d pages written, want all of them", skippedBytes, skipped, len(written))
				}
			})
		}
	}
}

// TestCoWSaveCapturesAlwaysDirty checks that the save point captures the pages
// of writers that keep internal mappings (MarkAlwaysDirty), which write
// without marks, and that CoWOpts.Verify catches their writes when that
// capture is disabled.
func TestCoWSaveCapturesAlwaysDirty(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("disabled=%v", disabled), func(t *testing.T) {
			tf := newCoWTestFile(t, 64)
			for _, off := range pageOffsets(tf.fr) {
				fillPage(tf.f, off, 2)
			}
			ring := pageRange(tf.fr, 8, 2)
			tf.f.MarkAlwaysDirty(ring)
			defer tf.f.ClearAlwaysDirty(ring)
			if disabled {
				TestOnlyDisableCoWCapturePath(DirtyMarkIOUring)
				t.Cleanup(func() { TestOnlyDisableCoWCapturePath(DirtyMarkNone) })
			}
			opts, _ := freezeCoW(t, tf, nil, CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Minute, Verify: true, CopyDelay: 100 * time.Millisecond})
			TestOnlyDisableCoWCapturePath(DirtyMarkNone)
			pw := newTestPagesWriter(t)
			saved := make(chan error, 1)
			go func() {
				saved <- saveCoW(pw, []*MemoryFile{tf.f}, []SaveOpts{opts})
			}()
			// The ring's writer writes through its mapping, unmarked.
			for _, off := range pageOffsets(ring) {
				fillPage(tf.f, off, 5)
			}
			if err := <-saved; disabled != errors.Is(err, ErrCoWEscapes) {
				t.Errorf("SaveTo: %v, want ErrCoWEscapes: %t", err, disabled)
			}
		})
	}
}

// TestCoWSaveStagingMax checks that writers that capture more than
// CoWOpts.StagingMax wait for the copier to write what they captured, that
// the save holds no more buffers than StagingMax however scattered the pages
// they capture are, and that the save is still of its save point.
func TestCoWSaveStagingMax(t *testing.T) {
	tf := newCoWTestFile(t, 512)
	want := contents(tf.f, tf.fr)
	// The copier starts late, so that the writer captures pages and waits
	// for them to be written.
	const limit = 2
	opts, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: limit * cowBufSize, StagingWait: time.Minute, Verify: true, CopyDelay: 100 * time.Millisecond})
	finish := newTestPagesWriter(t).startSave(tf.f, nil, opts)
	// Every other page, so that no two pages that a write captures are
	// adjacent.
	for i, off := range pageOffsets(tf.fr) {
		if i%2 == 0 {
			tf.f.MarkDirtyBy(DirtyMarkWriteProtectFault, memmap.FileRange{off, off + page})
			fillPage(tf.f, off, 9)
		}
	}
	ti := finish(t)
	bufs, markBytes, waits, reserved, _ := stagingOf(s)
	if bufs > limit {
		t.Errorf("the save allocated %d buffers, want at most %d", bufs, limit)
	}
	if waits == 0 || reserved != 0 {
		t.Errorf("the writer waited %d times for captured pages to be written and captured %d times into the reserve, want to wait and never use the reserve", waits, reserved)
	}
	if markBytes == 0 {
		t.Errorf("the writer captured no page")
	}
	checkContents(t, loadTestImage(t, ti), tf.fr, want)
}

// TestCoWSaveStagingWait checks that a writer that captures more than
// CoWOpts.StagingMax waits for the copier at most about CoWOpts.StagingWait,
// then captures into the reserve beyond StagingMax, however late the copier
// is, and that the save is still of its save point.
func TestCoWSaveStagingWait(t *testing.T) {
	tf := newCoWTestFile(t, 64)
	want := contents(tf.f, tf.fr)
	const (
		wait      = 20 * time.Millisecond
		copyDelay = 500 * time.Millisecond
	)
	opts, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: cowBufSize, StagingWait: wait, Verify: true, CopyDelay: copyDelay})
	finish := newTestPagesWriter(t).startSave(tf.f, nil, opts)
	var longest time.Duration
	for _, off := range pageOffsets(tf.fr) {
		start := time.Now()
		tf.f.MarkDirtyBy(DirtyMarkWriteProtectFault, memmap.FileRange{off, off + page})
		longest = max(longest, time.Since(start))
		fillPage(tf.f, off, 9)
	}
	ti := finish(t)
	bufs, _, waits, reserved, markLongest := stagingOf(s)
	if waits == 0 || reserved == 0 {
		t.Errorf("the writer waited %d times and captured %d times into the reserve, want both", waits, reserved)
	}
	// The writer waits once for its wait, at most, before every page lands
	// in the reserve, which 64 pages do not fill; never for the copier.
	if longest >= copyDelay/2 || markLongest >= copyDelay/2 {
		t.Errorf("a write waited %v (a mark %v), want about %v, far less than the copier's delay of %v", longest, markLongest, wait, copyDelay)
	}
	if max := 1 + cowStagingReserve/cowBufSize; bufs > max {
		t.Errorf("the save allocated %d buffers, want at most %d", bufs, max)
	}
	checkContents(t, loadTestImage(t, ti), tf.fr, want)
}

// TestCoWSaveStagingFull checks that a write that waited CoWOpts.StagingWait
// and found the reserve full fails the save with ErrCoWStagingFull, rather
// than wait for the copier, and proceeds; and that the save then ends
// promptly, however late its copier.
func TestCoWSaveStagingFull(t *testing.T) {
	// More than StagingMax and the reserve hold.
	tf := newCoWTestFile(t, (2*cowBufSize+cowStagingReserve)/page)
	const wait = 20 * time.Millisecond
	opts, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: cowBufSize, StagingWait: wait, CopyDelay: time.Hour})
	pw := newTestPagesWriter(t)
	saved := make(chan error, 1)
	go func() {
		saved <- saveCoW(pw, []*MemoryFile{tf.f}, []SaveOpts{opts})
	}()
	failed := cowStagingFullSaves.Value()
	start := time.Now()
	tf.f.MarkDirtyBy(DirtyMarkWriteProtectFault, tf.fr)
	if got := cowStagingFullSaves.Value() - failed; got != 1 {
		t.Errorf("%d saves counted as failed for their staging, want 1", got)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("a write waited %v, want about %v", took, wait)
	}
	if c := tf.f.cow.Load(); c != nil {
		t.Errorf("writes still capture after the save failed")
	}
	select {
	case err := <-saved:
		if !errors.Is(err, ErrCoWStagingFull) {
			t.Errorf("SaveTo: %v, want ErrCoWStagingFull", err)
		}
	case <-time.After(testWaitTimeout):
		t.Fatalf("SaveTo did not return after the save failed")
	}
	if bufs, _, _, _, _ := stagingOf(s); bufs > s.reserveLimit {
		t.Errorf("the save allocated %d buffers, want at most %d", bufs, s.reserveLimit)
	}
}

// TestCoWSaveStagingFullRelease checks that a release's write that waited
// CoWOpts.StagingWait and found the reserve full waits for the copiers rather
// than fail the save, and that the save is still of its save point.
func TestCoWSaveStagingFullRelease(t *testing.T) {
	tf := newCoWTestFile(t, (2*cowBufSize+cowStagingReserve)/page)
	want := contents(tf.f, tf.fr)
	opts, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: cowBufSize, StagingWait: 20 * time.Millisecond, Verify: true, CopyDelay: 200 * time.Millisecond, Release: true})
	finish := newTestPagesWriter(t).startSave(tf.f, nil, opts)
	tf.f.MarkDirtyBy(DirtyMarkWriteProtectFault, tf.fr)
	for _, off := range pageOffsets(tf.fr) {
		fillPage(tf.f, off, 9)
	}
	ti := finish(t)
	if bufs, _, _, _, _ := stagingOf(s); bufs > s.reserveLimit {
		t.Errorf("the save allocated %d buffers, want at most %d", bufs, s.reserveLimit)
	}
	checkContents(t, loadTestImage(t, ti), tf.fr, want)
}

// TestCoWSaveEndRelease checks that a release's write that waits for the
// copiers returns once the release is aborted (CoWSave.EndRelease), failing
// the save with ErrCoWStagingFull as a live save's write does, rather than
// wait for the copiers without bound.
func TestCoWSaveEndRelease(t *testing.T) {
	// More than StagingMax and the reserve hold.
	tf := newCoWTestFile(t, (2*cowBufSize+cowStagingReserve)/page)
	opts, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: cowBufSize, StagingWait: 20 * time.Millisecond, CopyDelay: time.Hour, Release: true})
	pw := newTestPagesWriter(t)
	saved := make(chan error, 1)
	go func() {
		saved <- saveCoW(pw, []*MemoryFile{tf.f}, []SaveOpts{opts})
	}()
	marked := make(chan struct{})
	go func() {
		tf.f.MarkDirtyBy(DirtyMarkWriteProtectFault, tf.fr)
		close(marked)
	}()
	select {
	case <-marked:
		t.Fatalf("a release's write returned before its copier wrote, with the staging and its reserve full")
	case <-time.After(200 * time.Millisecond):
	}
	s.EndRelease()
	select {
	case <-marked:
	case <-time.After(testWaitTimeout):
		t.Fatalf("a write still waits for the copier after the release ended")
	}
	select {
	case err := <-saved:
		if !errors.Is(err, ErrCoWStagingFull) {
			t.Errorf("SaveTo: %v, want ErrCoWStagingFull", err)
		}
	case <-time.After(testWaitTimeout):
		t.Fatalf("SaveTo did not return after the save failed")
	}
}

// TestCoWSaveRecyclesOnlyCapturedPages checks that pages freed after the save
// point that are still to be copied are not recycled for a new allocation
// while the save copies, which would capture them, but that pages that are
// not, as pages allocated after the save point, are.
func TestCoWSaveRecyclesOnlyCapturedPages(t *testing.T) {
	tf := newCoWTestFile(t, 64)
	_, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Hour, CopyDelay: time.Hour})
	defer s.Cancel(errors.New("test"))
	// The releaser takes the first pages freed, and waits for the copier,
	// which never runs: the pages freed next stay waste, recyclable.
	tf.f.DecRef(pageRange(tf.fr, 0, 8))
	time.Sleep(50 * time.Millisecond)
	// Pages allocated after the save point, never pending.
	fresh := allocate(t, tf.f, 8*page, AllocOpts{Kind: usage.Anonymous, Mode: AllocateAndWritePopulate})
	pending := pageRange(tf.fr, 16, 8)
	tf.f.DecRef(pending)
	tf.f.DecRef(fresh)
	got := allocate(t, tf.f, 8*page, AllocOpts{Kind: usage.Anonymous, Mode: AllocateAndWritePopulate})
	defer tf.f.DecRef(got)
	if got != fresh {
		t.Errorf("allocated %v, want the waste pages allocated after the save point %v recycled (not the pending %v)", got, fresh, pending)
	}
	if _, markBytes, _, _, _ := stagingOf(s); markBytes != 0 {
		t.Errorf("writes captured %d bytes, want 0", markBytes)
	}
}

// TestCoWSaveRecyclesPastManyPendingRanges checks that, with more waste ranges
// still to be captured than an allocation looks at, pages allocated and freed
// after the save point are recycled rather than allocated fresh again, so that
// the file does not grow with every allocation freed.
func TestCoWSaveRecyclesPastManyPendingRanges(t *testing.T) {
	const pending = cowRecycleGaps + 1
	tf := newCoWTestFile(t, 2*pending+16)
	_, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Hour, CopyDelay: time.Hour})
	defer s.Cancel(errors.New("test"))
	// The releaser takes the first pages freed, and waits for the copier,
	// which never runs: the pages freed next stay waste, recyclable.
	tf.f.DecRef(pageRange(tf.fr, 0, 8))
	time.Sleep(50 * time.Millisecond)
	// Pending waste ranges of one page each, apart.
	for i := uint64(0); i < pending; i++ {
		tf.f.DecRef(pageRange(tf.fr, 16+2*i, 1))
	}
	first := allocate(t, tf.f, page, AllocOpts{Kind: usage.Anonymous, Mode: AllocateAndWritePopulate})
	tf.f.DecRef(first)
	again := allocate(t, tf.f, page, AllocOpts{Kind: usage.Anonymous, Mode: AllocateAndWritePopulate})
	defer tf.f.DecRef(again)
	if again != first {
		t.Errorf("allocated %v after freeing %v: want it recycled, not fresh pages", again, first)
	}
	if !tf.fr.IsSupersetOf(first) {
		t.Errorf("allocated fresh pages %v with %d waste ranges to recycle in %v", first, pending, tf.fr)
	}
}

// TestCoWSaveDoesNotRecycleFreedPages checks that pages freed after the save
// point, still to be copied, are not recycled for a new allocation while the
// save copies, which would capture them, but fresh pages are allocated.
func TestCoWSaveDoesNotRecycleFreedPages(t *testing.T) {
	tf := newCoWTestFile(t, 64)
	_, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Hour, CopyDelay: time.Hour})
	defer s.Cancel(errors.New("test"))
	// The releaser takes the first pages freed, and waits for the copier,
	// which never runs: the pages freed next stay waste, recyclable.
	tf.f.DecRef(pageRange(tf.fr, 0, 8))
	time.Sleep(50 * time.Millisecond)
	freed := pageRange(tf.fr, 16, 8)
	tf.f.DecRef(freed)
	got := allocate(t, tf.f, freed.Length(), AllocOpts{Kind: usage.Anonymous, Mode: AllocateAndWritePopulate})
	defer tf.f.DecRef(got)
	if got.Overlaps(freed) {
		t.Errorf("allocated %v, recycling pages %v freed after the save point", got, freed)
	}
	if _, markBytes, _, _, _ := stagingOf(s); markBytes != 0 {
		t.Errorf("writes captured %d bytes, want 0", markBytes)
	}
}

// cowSyscalls counts the system calls that a save makes to tell data from
// holes in the backing file, while it is set (cowSysHook).
type cowSyscalls struct {
	mincore, seekData, seekHole atomic.Int64
}

func countCoWSyscalls(t *testing.T) *cowSyscalls {
	var n cowSyscalls
	cowSysHook = func(sysno uintptr, whence int) {
		switch {
		case sysno == unix.SYS_MINCORE:
			n.mincore.Add(1)
		case whence == unix.SEEK_DATA:
			n.seekData.Add(1)
		case whence == unix.SEEK_HOLE:
			n.seekHole.Add(1)
		}
	}
	t.Cleanup(func() { cowSysHook = nil })
	return &n
}

// TestCoWSaveFindsDataByResidency checks that a save tells data from holes
// that its memory accounting does not know committed by asking which pages
// are in memory, and seeks the backing file only where they are not: a write
// to one page of a large range of data asks once and seeks never, and a save
// of data and holes seeks once a hole; never for the end of data
// (SEEK_HOLE), which walks every page of the data before it, as long as 16
// ms per GiB with the save's lock held. The image is the save point's.
func TestCoWSaveFindsDataByResidency(t *testing.T) {
	f := newTestMemoryFile(t, testMemoryFileOpts{})
	const size = 16 << 20
	fr := allocate(t, f, size, AllocOpts{Kind: usage.Anonymous, Mode: AllocateUncommitted})
	// Data in [0, 8 MiB) and [12 MiB, 16 MiB), a hole between.
	want := make([]byte, size)
	for off := fr.Start; off < fr.End; off += page {
		if i := off - fr.Start; i < 8<<20 || i >= 12<<20 {
			fillPage(f, off, 1)
			patternPage(want[i:i+page], off, 2)
		}
	}
	trackForCoW(f)
	tf := &imageTestFile{f: f, fr: fr, modified: make(map[uint64]bool)}
	opts, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Hour})
	gate := make(chan struct{})
	s.copyGate = gate
	defer s.Cancel(errors.New("test failed"))
	n := countCoWSyscalls(t)
	f.MarkDirtyBy(DirtyMarkWriteProtectFault, pageRange(fr, (4<<20)/page, 1))
	fillPage(f, fr.Start+4<<20, 3)
	if m, d, h := n.mincore.Load(), n.seekData.Load(), n.seekHole.Load(); m != 1 || d != 0 || h != 0 {
		t.Errorf("a write to one page of data called mincore %d times and seeked data %d times and holes %d, want once, never, never", m, d, h)
	}
	finish := newTestPagesWriter(t).startSave(f, nil, opts)
	close(gate)
	img := finish(t)
	if d, h := n.seekData.Load(), n.seekHole.Load(); d != 1 || h != 0 {
		t.Errorf("the save seeked data %d times and holes %d, want once (the hole) and never", d, h)
	}
	checkContents(t, loadTestImage(t, img), fr, want)
}

// TestCoWSaveHolesStayRight checks that a save finds right the pages it still
// has to capture as the file's data changes around them: a pending page of a
// hole is read, which makes it zero data, before a write captures it, and
// pages no longer pending in data and in holes are freed, allocated again, or
// written. The image must be the save point's. (Verification would read every
// page at the save point, which makes the holes zero data: the image is
// checked instead.) The copier is held until the writes are done.
func TestCoWSaveHolesStayRight(t *testing.T) {
	f := newTestMemoryFile(t, testMemoryFileOpts{})
	// Data at pages [0, 8) and [24, 32), holes elsewhere, of which the save
	// point's memory accounting knows nothing. Reading the holes would make
	// them data: what the save point holds is built aside.
	fr := allocate(t, f, 64*page, AllocOpts{Kind: usage.Anonymous, Mode: AllocateUncommitted})
	want := make([]byte, fr.Length())
	for _, p := range [][2]uint64{{0, 8}, {24, 32}} {
		for i := p[0]; i < p[1]; i++ {
			fillPage(f, fr.Start+i*page, 1)
			patternPage(want[i*page:(i+1)*page], fr.Start+i*page, 2)
		}
	}
	trackForCoW(f)
	tf := &imageTestFile{f: f, fr: fr, modified: make(map[uint64]bool)}
	opts, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Minute})
	// The copier waits until the writes below are done.
	gate := make(chan struct{})
	s.copyGate = gate
	defer s.Cancel(errors.New("test failed"))
	finish := newTestPagesWriter(t).startSave(f, nil, opts)

	// A write to page 0 captures it; page 0, no longer pending, is freed,
	// released, allocated again, and written.
	f.MarkDirtyBy(DirtyMarkWriteProtectFault, pageRange(fr, 0, 1))
	f.DecRef(pageRange(fr, 0, 1))
	waitForRelease(t, f)
	again := allocate(t, f, page, AllocOpts{Kind: usage.Anonymous, Mode: AllocateAndWritePopulate})
	defer f.DecRef(again)
	if again != pageRange(fr, 0, 1) {
		t.Fatalf("allocated %v, want page 0 %v again", again, pageRange(fr, 0, 1))
	}
	fillPage(f, again.Start, 2)
	// A write to page 8 finds it a hole; page 8, no longer pending, is
	// written.
	f.MarkDirtyBy(DirtyMarkWriteProtectFault, pageRange(fr, 8, 1))
	fillPage(f, fr.Start+8*page, 2)
	// A read of pending page 12, in the hole, makes it zero data.
	if b := f.pageSlice(fr.Start + 12*page); b[0] != 0 {
		t.Fatalf("page 12 holds %#x, want zero", b[0])
	}
	// Writes to every page still pending of [1, 32), page 12 included.
	f.MarkDirtyBy(DirtyMarkWriteProtectFault, pageRange(fr, 1, 31))
	for i := uint64(1); i < 32; i++ {
		fillPage(f, fr.Start+i*page, 3)
	}
	close(gate)
	checkContents(t, loadTestImage(t, finish(t)), fr, want)
}

// TestCoWSaveReadsSwappedOutPages checks that pages that hold data but are not
// in memory, swapped out, are saved as they are, not found holes: they are
// read, which swaps them in, a run of them at once, with one seek, rather than
// one seek each. The host's answer that pages 5 to 12 are in memory is changed
// to say that they are not.
func TestCoWSaveReadsSwappedOutPages(t *testing.T) {
	f := newTestMemoryFile(t, testMemoryFileOpts{})
	fr := allocate(t, f, 16*page, AllocOpts{Kind: usage.Anonymous, Mode: AllocateUncommitted})
	want := make([]byte, fr.Length())
	for i := uint64(0); i < 16; i++ {
		fillPage(f, fr.Start+i*page, 1)
		patternPage(want[i*page:(i+1)*page], fr.Start+i*page, 2)
	}
	out := pageRange(fr, 5, 8)
	cowResidentHook = func(run memmap.FileRange, resident []byte) {
		for i := range resident {
			if out.Contains(run.Start + uint64(i)*page) {
				resident[i] = 0
			}
		}
	}
	defer func() { cowResidentHook = nil }()
	n := countCoWSyscalls(t)
	trackForCoW(f)
	tf := &imageTestFile{f: f, fr: fr, modified: make(map[uint64]bool)}
	opts, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Minute})
	defer s.Cancel(errors.New("test failed"))
	checkContents(t, loadTestImage(t, newTestPagesWriter(t).startSave(f, nil, opts)(t)), fr, want)
	if d := n.seekData.Load(); d != 1 {
		t.Errorf("the save seeked data %d times for %d pages swapped out in a row, want once", d, out.Length()/page)
	}
}

// TestCoWSaveCapsSwappedOutRuns checks that a range of pages swapped out is
// captured in pieces of cowSwappedRunPages at most, a seek each, so that a
// capture holds the save's lock across a bounded number of swap-ins, and
// commits a bounded number of holes. The host's answer that pages 4 to 35 are
// in memory is changed to say that they are not.
func TestCoWSaveCapsSwappedOutRuns(t *testing.T) {
	f := newTestMemoryFile(t, testMemoryFileOpts{})
	fr := allocate(t, f, 48*page, AllocOpts{Kind: usage.Anonymous, Mode: AllocateUncommitted})
	want := make([]byte, fr.Length())
	for i := uint64(0); i < 48; i++ {
		fillPage(f, fr.Start+i*page, 1)
		patternPage(want[i*page:(i+1)*page], fr.Start+i*page, 2)
	}
	out := pageRange(fr, 4, 2*cowSwappedRunPages)
	cowResidentHook = func(run memmap.FileRange, resident []byte) {
		for i := range resident {
			if out.Contains(run.Start + uint64(i)*page) {
				resident[i] = 0
			}
		}
	}
	defer func() { cowResidentHook = nil }()
	n := countCoWSyscalls(t)
	trackForCoW(f)
	tf := &imageTestFile{f: f, fr: fr, modified: make(map[uint64]bool)}
	opts, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Minute})
	defer s.Cancel(errors.New("test failed"))
	checkContents(t, loadTestImage(t, newTestPagesWriter(t).startSave(f, nil, opts)(t)), fr, want)
	if d := n.seekData.Load(); d != 2 {
		t.Errorf("the save seeked data %d times for %d pages swapped out in a row, want 2: pieces of %d pages", d, out.Length()/page, cowSwappedRunPages)
	}
}

// TestCoWSaveFreesLargeRanges checks that freeing or decommitting a range far
// larger than CoWOpts.StagingMax while the save copies, such as a 1 GiB
// MADV_DONTNEED, holds no more buffers than StagingMax, and reads no page that
// was never committed; and that the save is still of its save point.
func TestCoWSaveFreesLargeRanges(t *testing.T) {
	const (
		size       = 1 << 30
		dataStride = 16
		limit      = 16
	)
	for _, release := range []bool{false, true} {
		t.Run(fmt.Sprintf("release=%v", release), func(t *testing.T) {
			f := newTestMemoryFile(t, testMemoryFileOpts{})
			fr := allocate(t, f, size, AllocOpts{Kind: usage.Anonymous, Mode: AllocateUncommitted})
			// One page of every dataStride holds data; the others were never
			// committed.
			var data []uint64
			for off := fr.Start; off < fr.End; off += dataStride * page {
				fillPage(f, off, 3)
				data = append(data, off)
			}
			trackForCoW(f)
			s := NewCoWSave(CoWOpts{StagingMax: limit * cowBufSize, StagingWait: time.Hour, CopyDelay: 100 * time.Millisecond})
			opts := SaveOpts{PageHashes: true}
			if err := f.FreezeForCoWSave(&opts, s); err != nil {
				t.Fatalf("FreezeForCoWSave: %v", err)
			}
			finish := newTestPagesWriter(t).startSave(f, nil, opts)
			if release {
				f.DecRef(fr)
				waitForRelease(t, f)
			} else {
				f.Decommit(fr)
			}
			ti := finish(t)
			bufs, markBytes, _, reserved, _ := stagingOf(s)
			if bufs > limit || reserved != 0 {
				t.Errorf("the save allocated %d buffers and captured %d times into the reserve, want at most %d buffers", bufs, reserved, limit)
			}
			wantMarkBytes := uint64(len(data)) * page
			if release {
				// The releaser waits for the copier instead.
				wantMarkBytes = 0
			}
			if markBytes != wantMarkBytes {
				t.Errorf("writes captured %d bytes, want %d: the pages holding data", markBytes, wantMarkBytes)
			}
			if got, want := uint64(len(ti.pages)), uint64(len(data))*page; got != want {
				t.Errorf("wrote %d bytes of pages, want %d", got, want)
			}
			m := ti.mfImage()
			pg := make([]byte, page)
			for i, off := range data {
				if i%257 != 0 {
					continue
				}
				patternPage(pg, off, 4)
				if h, ok := m.HashAt(off); !ok || h != xxhash.Sum64(pg) {
					t.Errorf("page %#x: hash %#x, %t, want the save point's", off, h, ok)
				}
				if h, ok := m.HashAt(off + page); ok && h != zeroPageXXH64 {
					t.Errorf("page %#x: hash %#x, want zero", off+page, h)
				}
			}
		})
	}
}

// TestCoWSaveSharesStaging checks that the MemoryFiles of one save share its
// staging: writes to all of them hold no more buffers than StagingMax.
func TestCoWSaveSharesStaging(t *testing.T) {
	const limit = 4
	s := NewCoWSave(CoWOpts{StagingMax: limit * cowBufSize, StagingWait: time.Hour, Verify: true, CopyDelay: 100 * time.Millisecond})
	tfs := []*imageTestFile{newCoWTestFile(t, 256), newCoWTestFile(t, 256)}
	var (
		files []*MemoryFile
		opts  []SaveOpts
	)
	for _, tf := range tfs {
		o := SaveOpts{PageHashes: true}
		if err := tf.f.FreezeForCoWSave(&o, s); err != nil {
			t.Fatalf("FreezeForCoWSave: %v", err)
		}
		files = append(files, tf.f)
		opts = append(opts, o)
	}
	pw := newTestPagesWriter(t)
	saved := make(chan error, 1)
	go func() {
		saved <- saveCoW(pw, files, opts)
	}()
	var wg sync.WaitGroup
	for _, tf := range tfs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, off := range pageOffsets(tf.fr) {
				tf.f.MarkDirtyBy(DirtyMarkWriteProtectFault, memmap.FileRange{off, off + page})
				fillPage(tf.f, off, 9)
			}
		}()
	}
	wg.Wait()
	if err := <-saved; err != nil {
		t.Fatalf("SaveTo: %v", err)
	}
	if bufs, _, _, reserved, _ := stagingOf(s); bufs > limit || reserved != 0 {
		t.Errorf("the save allocated %d buffers and captured %d times into the reserve, want at most %d buffers", bufs, reserved, limit)
	}
}

// gatedWriter is an io.Writer whose writes wait for gate to be closed.
type gatedWriter struct {
	gate chan struct{}
	// If started is not nil, it is closed once a write is under way.
	started     chan struct{}
	startedOnce sync.Once
	buf         bytes.Buffer
}

// Write implements io.Writer.Write.
func (g *gatedWriter) Write(p []byte) (int, error) {
	if g.started != nil {
		g.startedOnce.Do(func() { close(g.started) })
	}
	<-g.gate
	return g.buf.Write(p)
}

// TestCoWSaveCopiesConcurrently checks that the copiers of all the MemoryFiles
// of a save start with the first SaveTo, so that writes to a MemoryFile saved
// after another do not wait for the other's copy.
func TestCoWSaveCopiesConcurrently(t *testing.T) {
	s := NewCoWSave(CoWOpts{StagingMax: 64 << 20, StagingWait: time.Hour, Verify: true})
	first, second := newCoWTestFile(t, 1024), newCoWTestFile(t, 64)
	var opts []SaveOpts
	for _, tf := range []*imageTestFile{first, second} {
		o := SaveOpts{PageHashes: true}
		if err := tf.f.FreezeForCoWSave(&o, s); err != nil {
			t.Fatalf("FreezeForCoWSave: %v", err)
		}
		opts = append(opts, o)
	}
	// No page is written until the second MemoryFile's copier has captured
	// its pages: the first's copy cannot end before.
	gw := &gatedWriter{gate: make(chan struct{})}
	pw := newCoWPagesWriter(t, gw, 64<<10)
	saved := make(chan error, 1)
	go func() {
		saved <- saveCoW(pw, []*MemoryFile{first.f, second.f}, opts)
	}()
	c := second.f.cow.Load()
	if c == nil {
		t.Fatalf("the second MemoryFile has no page to capture")
	}
	deadline := time.Now().Add(testWaitTimeout)
	for {
		c.s.mu.Lock()
		pending := c.pendingBytes
		c.s.mu.Unlock()
		if pending == 0 {
			break
		}
		if time.Now().After(deadline) {
			close(gw.gate)
			t.Fatalf("the second MemoryFile's copier did not capture its pages while the first's copy waited: %d bytes pending", pending)
		}
		time.Sleep(time.Millisecond)
	}
	close(gw.gate)
	if err := <-saved; err != nil {
		t.Fatalf("SaveTo: %v", err)
	}
}

// TestCoWSaveCancel checks that a cancelled copy-on-write save stops
// capturing, that writers waiting for buffers return, and that its
// MemoryFiles can be frozen again.
func TestCoWSaveCancel(t *testing.T) {
	tf := newCoWTestFile(t, 64)
	_, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: cowBufSize, StagingWait: time.Hour})
	// The first write fills the only buffer; the second waits for the
	// copier, which never runs.
	tf.f.MarkDirtyBy(DirtyMarkWriteProtectFault, pageRange(tf.fr, 0, cowBufSize/page))
	done := make(chan struct{})
	go func() {
		tf.f.MarkDirtyBy(DirtyMarkWriteProtectFault, pageRange(tf.fr, 32, 1))
		close(done)
	}()
	s.Cancel(errors.New("test"))
	<-done
	if c := tf.f.cow.Load(); c != nil {
		t.Errorf("writers still capture after the save was cancelled")
	}
	// A save can start again.
	_, s = freezeCoW(t, tf, nil, CoWOpts{StagingMax: cowBufSize})
	s.Cancel(errors.New("test"))
}

// TestCoWSaveCancelStopsCopy checks that cancelling a save whose copier is
// under way ends SaveTo promptly, rather than once every page is written.
func TestCoWSaveCancelStopsCopy(t *testing.T) {
	tf := newCoWTestFile(t, 64)
	opts, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Hour, CopyDelay: time.Hour})
	pw := newTestPagesWriter(t)
	saved := make(chan error, 1)
	go func() {
		saved <- saveCoW(pw, []*MemoryFile{tf.f}, []SaveOpts{opts})
	}()
	// SaveTo has taken the save.
	waitFor(t, "SaveTo to start the copier", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.started
	})
	cancelled := errors.New("the state file failed")
	s.Cancel(cancelled)
	select {
	case err := <-saved:
		if !errors.Is(err, cancelled) {
			t.Errorf("SaveTo: %v, want %v", err, cancelled)
		}
	case <-time.After(testWaitTimeout):
		t.Fatalf("SaveTo did not return after the save was cancelled")
	}
	if c := tf.f.cow.Load(); c != nil {
		t.Errorf("writers still capture after the save was cancelled")
	}
	_, s = freezeCoW(t, tf, nil, CoWOpts{StagingMax: cowBufSize})
	s.Cancel(cancelled)
}

// TestCoWSaveCancelDropsUnwrittenPages checks that a save that fails while
// pages are still to be written to the pages file does not write them, but
// only those whose writes were under way.
func TestCoWSaveCancelDropsUnwrittenPages(t *testing.T) {
	tf := newCoWTestFile(t, 64)
	// The copier holds one buffer's worth of pages at most, and waits for
	// it to be written.
	opts, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: cowBufSize, StagingWait: time.Hour})
	gw := &gatedWriter{gate: make(chan struct{}), started: make(chan struct{})}
	pw := &testPagesWriter{done: make(chan error, 1)}
	// One write of a page at a time.
	apfs, err := StartAsyncPagesFileSave(stateio.NewIOWriter(gw, page, 1, 1), func(err error) { pw.done <- err })
	if err != nil {
		t.Fatalf("StartAsyncPagesFileSave: %v", err)
	}
	pw.apfs = apfs
	saved := make(chan error, 1)
	go func() {
		saved <- saveCoW(pw, []*MemoryFile{tf.f}, []SaveOpts{opts})
	}()
	<-gw.started
	cancelled := errors.New("the state file failed")
	s.Cancel(cancelled)
	// Let the write under way end once the save has failed.
	time.Sleep(100 * time.Millisecond)
	close(gw.gate)
	if err := <-saved; !errors.Is(err, cancelled) {
		t.Errorf("SaveTo: %v, want %v", err, cancelled)
	}
	if got := gw.buf.Len(); got > page {
		t.Errorf("wrote %d bytes of pages after the save failed, want the write under way only (%d bytes)", got, page)
	}
}

// TestCoWSavePushesPartialWrites checks that the copier has the pages it
// enqueued written before it waits for buffers, although they do not fill a
// write of the pages file.
func TestCoWSavePushesPartialWrites(t *testing.T) {
	tf := newCoWTestFile(t, 1024)
	opts, _ := freezeCoW(t, tf, nil, CoWOpts{StagingMax: 4 * cowBufSize, StagingWait: time.Hour, Verify: true})
	// Writes of up to 32 MiB: the save never holds that many bytes
	// captured.
	pw := newCoWPagesWriter(t, nil, 32<<20)
	saved := make(chan error, 1)
	go func() {
		saved <- saveCoW(pw, []*MemoryFile{tf.f}, []SaveOpts{opts})
	}()
	select {
	case err := <-saved:
		if err != nil {
			t.Fatalf("SaveTo: %v", err)
		}
	case <-time.After(testWaitTimeout):
		t.Fatalf("the save did not end: its copier waits for writes that wait for more pages")
	}
}

// TestCoWSaveClearAlwaysDirtyWithoutSwapMu checks that ClearAlwaysDirty does
// not hold the lock of swaps while its mark captures pages, which may wait
// for buffers.
func TestCoWSaveClearAlwaysDirtyWithoutSwapMu(t *testing.T) {
	tf := newCoWTestFile(t, 64)
	_, s := freezeCoW(t, tf, nil, CoWOpts{StagingMax: cowBufSize, StagingWait: time.Hour})
	defer s.Cancel(errors.New("test"))
	// Fill the only buffer.
	tf.f.MarkDirtyBy(DirtyMarkWriteProtectFault, pageRange(tf.fr, 0, cowBufSize/page))
	ring := pageRange(tf.fr, 40, 1)
	tf.f.MarkAlwaysDirty(ring)
	cleared := make(chan struct{})
	go func() {
		tf.f.ClearAlwaysDirty(ring)
		close(cleared)
	}()
	waitFor(t, "ClearAlwaysDirty's mark to wait for buffers", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.markWaiters != 0
	})
	other := pageRange(tf.fr, 50, 1)
	registered := make(chan struct{})
	go func() {
		tf.f.MarkAlwaysDirty(other)
		close(registered)
	}()
	select {
	case <-registered:
	case <-time.After(testWaitTimeout):
		t.Errorf("MarkAlwaysDirty waited for ClearAlwaysDirty's capture")
	}
	s.Cancel(errors.New("test"))
	<-cleared
	<-registered
	tf.f.ClearAlwaysDirty(other)
}

// TestCoWSaveMetadataPerSavedPage checks that a save holds its per-page arrays
// for the pages it saves only, not for every page of the file.
func TestCoWSaveMetadataPerSavedPage(t *testing.T) {
	tf := newCoWTestFile(t, 64)
	parent := saveTestImage(t, tf.f, nil, nil)
	tf.write(1, 1)
	tf.write(30, 1)
	tf.write(31, 1)
	opts, s := freezeCoW(t, tf, parent, CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Hour, Verify: true})
	c := tf.f.cow.Load()
	if c == nil {
		t.Fatalf("no page to capture")
	}
	if got := len(c.results); got != 3 {
		t.Errorf("the save holds results for %d pages, want 3", got)
	}
	if got := len(c.hashes); got != 3 {
		t.Errorf("the save holds hashes for %d pages, want 3", got)
	}
	want := contents(tf.f, tf.fr)
	ti := newTestPagesWriter(t).save(t, tf.f, parent, opts)
	s.mu.Lock()
	metadataBytes := s.metadataBytes
	s.mu.Unlock()
	if pages := tf.f.TotalSize() / page; metadataBytes >= pages*4 {
		t.Errorf("the save holds %d bytes of per-page metadata for %d pages of file: more than its bitmaps", metadataBytes, pages)
	}
	checkContents(t, loadTestImage(t, ti), tf.fr, want)
}

// TestCoWSaveDuringLoad checks that a copy-on-write save does not wait for
// pages still being loaded asynchronously: it fails with ErrCoWLoading if any
// page it would read is still loading, leaving the MemoryFile as it was, and
// freezes a delta whose dirty pages have all loaded, referring the others to
// the layers they are loading from, as a save without copy-on-write does.
func TestCoWSaveDuringLoad(t *testing.T) {
	tf := newImageTestFile(t, 8)
	parent := saveTestImage(t, tf.f, nil, nil)
	pageAt := func(i uint64) uint64 { return tf.fr.Start + i*page }

	gate := &gatedReader{r: bytes.NewReader(parent.layers[0]), gate: make(chan struct{})}
	f2 := loadTestImage(t, parent, stateio.NewIOReader(gate, 64<<10, 16, 4))
	var openGate sync.Once
	defer openGate.Do(func() { close(gate.gate) })
	trackForCoW(f2)

	freeze := func(opts *SaveOpts) error {
		start := time.Now()
		err := f2.FreezeForCoWSave(opts, NewCoWSave(CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Hour, Verify: true}))
		if d := time.Since(start); d > 5*time.Second {
			t.Errorf("FreezeForCoWSave took %s: it waits for pages still loading", d)
		}
		return err
	}
	// A whole save reads every page, of which none has loaded.
	if err := freeze(&SaveOpts{PageHashes: true}); !errors.Is(err, ErrCoWLoading) {
		t.Fatalf("FreezeForCoWSave of a whole save during loading: %v, want ErrCoWLoading", err)
	}
	// So does a delta whose dirty pages include one still loading.
	dirtyLoading := dirtySetOf(f2, func(off uint64) bool { return off != pageAt(1) })
	if err := freeze(&SaveOpts{PageHashes: true, Base: parent.mfImage(), Dirty: dirtyLoading}); !errors.Is(err, ErrCoWLoading) {
		t.Fatalf("FreezeForCoWSave of a delta reading a page still loading: %v, want ErrCoWLoading", err)
	}
	if f2.cow.Load() != nil || f2.takeCoWSave() != nil {
		t.Fatalf("a failed FreezeForCoWSave left a copy-on-write save in progress")
	}

	// A delta with no dirty page reads none: it freezes while loading goes on,
	// and its pages refer to the image being loaded.
	opts := SaveOpts{PageHashes: true, Base: parent.mfImage(), Dirty: &DirtySet{}}
	if err := freeze(&opts); err != nil {
		t.Fatalf("FreezeForCoWSave of a delta reading no page during loading: %v", err)
	}
	delta := newTestPagesWriter(t).save(t, f2, parent, opts)
	if got := len(delta.pages); got != 0 {
		t.Errorf("delta wrote %d bytes of pages, want 0", got)
	}

	// Once loading is done, a whole save freezes.
	openGate.Do(func() { close(gate.gate) })
	if err := f2.AwaitLoadAll(); err != nil {
		t.Fatalf("AwaitLoadAll: %v", err)
	}
	whole := SaveOpts{PageHashes: true}
	if err := freeze(&whole); err != nil {
		t.Fatalf("FreezeForCoWSave of a whole save after loading: %v", err)
	}
	ti := newTestPagesWriter(t).save(t, f2, nil, whole)
	checkSameContents(t, loadTestImage(t, ti), tf.f, tf.fr)
	checkSameContents(t, loadTestImage(t, delta), tf.f, tf.fr)
}

// TestCoWSaveCopierGivesWay checks that a copier gives way to other goroutines
// after each sweep and each piece it writes: with one processor, a goroutine
// that is ready to run waits for one sweep of the copier at most, not for the
// copier to run out of pages to write or to be preempted.
func TestCoWSaveCopierGivesWay(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	tf := newCoWTestFile(t, (32<<20)/page)
	opts, _ := freezeCoW(t, tf, nil, CoWOpts{StagingMax: 64 << 20, StagingWait: time.Minute})
	c := tf.f.cow.Load()
	if c == nil {
		t.Fatalf("the MemoryFile has no page to capture")
	}
	// The other goroutine looks at the pages still pending each time it
	// runs, and gives way at once.
	longest := make(chan uint64, 1)
	go func() {
		var most uint64
		c.s.mu.Lock()
		last := c.pendingBytes
		c.s.mu.Unlock()
		for last != 0 {
			sync.Goyield()
			c.s.mu.Lock()
			pending := c.pendingBytes
			c.s.mu.Unlock()
			most = max(most, last-pending)
			last = pending
		}
		longest <- most
	}()
	newTestPagesWriter(t).startSave(tf.f, nil, opts)(t)
	if most := <-longest; most > cowSweepBytes {
		t.Errorf("the copier captured %d bytes while another goroutine was ready to run, want at most a sweep's %d", most, cowSweepBytes)
	}
}
