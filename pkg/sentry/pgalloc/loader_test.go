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
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"gvisor.dev/gvisor/pkg/errors/linuxerr"
	"gvisor.dev/gvisor/pkg/goid"
	"gvisor.dev/gvisor/pkg/hostarch"
	"gvisor.dev/gvisor/pkg/sentry/memmap"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
	"gvisor.dev/gvisor/pkg/sentry/usage"
)

// loaderTestImage returns a MemoryFile holding one allocation of length bytes
// written with generation 1, its expected contents, and its saved image. The
// allocation is saved as one pages file range starting at offset 0, so its
// MemoryFile offset off is at pages file offset off-fr.Start.
func loaderTestImage(t *testing.T, length uint64) (memmap.FileRange, pageGens, *testImage) {
	t.Helper()
	f := newTestMemoryFile(t, testMemoryFileOpts{})
	fr := allocate(t, f, length, AllocOpts{Kind: usage.Anonymous})
	t.Cleanup(func() { f.DecRef(fr) })
	gens := make(pageGens)
	gens.write(t, f, fr, 1)
	return fr, gens, saveImage(t, SaveOpts{}, f)
}

// waitForWaiters waits until n goroutines are waiting for pages from apfl.
func waitForWaiters(t *testing.T, apfl *AsyncPagesFileLoad, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		apfl.mu.Lock()
		numWaiters := apfl.numWaiters
		apfl.mu.Unlock()
		if numWaiters == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d waiters (have %d)", n, numWaiters)
		}
		time.Sleep(time.Millisecond)
	}
}

// awaitAsync reads fr through MapInternal in a new goroutine, as a page fault
// or a syscall does, and returns a channel that receives the result when the
// pages are loaded.
func awaitAsync(f *MemoryFile, fr memmap.FileRange) <-chan error {
	ch := make(chan error, 1)
	go func() {
		_, err := f.MapInternal(fr, hostarch.Read)
		ch <- err
	}()
	return ch
}

// receive receives the result of an operation from ch, failing the test if it
// takes longer than testWaitTimeout.
func receive(t *testing.T, ch <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(testWaitTimeout):
		t.Fatalf("timed out after %v waiting for %s", testWaitTimeout, what)
		return nil
	}
}

// Pages file models for the loader's timing tests: reads of 256 KiB from a
// disk throttled to 100 MiB/s (experiment 07's bench), from a local disk at
// 1.5 GiB/s, and reads of 4 MiB from an object store serving 8 at a time, each
// at 64 MiB/s with 1 ms of latency.
var (
	testDisk = testPagesFileOpts{
		maxReadBytes: 256 << 10,
		maxParallel:  128,
		bandwidth:    100 << 20,
		latency:      100 * time.Microsecond,
	}
	testFastDisk = testPagesFileOpts{
		maxReadBytes: 256 << 10,
		maxParallel:  128,
		bandwidth:    1536 << 20,
		latency:      100 * time.Microsecond,
	}
	testObjectStore = testPagesFileOpts{
		maxReadBytes: 4 << 20,
		maxParallel:  8,
		channels:     8,
		bandwidth:    64 << 20,
		latency:      time.Millisecond,
	}
)

// testContendedObjectStore models an object store sharing its CPUs between
// requests, as SeaweedFS on 4 shared vCPUs did on the bench: reads of 1 MiB,
// each at 128 MiB/s alone with 1 ms of latency, n of which transfer at
// sqrt(n) times one read's bandwidth, each taking sqrt(n) times as long.
var testContendedObjectStore = testPagesFileOpts{
	maxReadBytes: 1 << 20,
	maxParallel:  16,
	channels:     16,
	bandwidth:    128 << 20,
	latency:      time.Millisecond,
	contention:   0.5,
}

// testParallelObjectStore is testObjectStore saying that it serves every read
// that loading may have in flight at once (stateio.ParallelAsyncReader).
var testParallelObjectStore = func() testPagesFileOpts {
	opts := testObjectStore
	opts.parallelReads = opts.maxParallel - 1
	return opts
}()

// transferTime returns how long opts's device takes to transfer n bytes.
func (opts testPagesFileOpts) transferTime(n uint64) time.Duration {
	return time.Duration(n * uint64(time.Second) / opts.bandwidth)
}

// waitOnlyReader hides the WaitOr method of a stateio.WaitOrAsyncReader.
type waitOnlyReader struct {
	stateio.AsyncReader
}

// TestAsyncLoadFaultWait checks how long a page fault waits for its page in
// the middle of a background restore: its read is enqueued at once, although
// the loader is waiting for background reads to complete, and the background
// reads in flight ahead of it are bounded: on a disk, which serves reads in
// order, to about one read and aplQueueDelay; on an object store, which serves
// them in parallel, to none, since a slot and a channel are left for it.
// Before these bounds, the fault waited for every background read in flight:
// 128 reads of 256 KiB at 100 MiB/s, 320 ms.
func TestAsyncLoadFaultWait(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts testPagesFileOpts
		size uint64
		// at is when the fault happens, once loading is steady.
		at time.Duration
		// maxWait is the longest the fault may wait for its page.
		maxWait time.Duration
	}{
		{
			name: "disk",
			opts: testDisk,
			size: 16 << 20,
			at:   50 * time.Millisecond,
			// The background reads in flight, at most a read and
			// aplQueueDelay, then the fault's own read.
			maxWait: testDisk.transferTime(testDisk.maxReadBytes) + aplQueueDelay +
				testDisk.transferTime(hostarch.PageSize) + 2*testDisk.latency,
		},
		{
			name:    "object store",
			opts:    testObjectStore,
			size:    64 << 20,
			at:      60 * time.Millisecond,
			maxWait: testObjectStore.transferTime(hostarch.PageSize) + testObjectStore.latency,
		},
		{
			// Every slot but the fault's holds a background read from
			// the start, as the pages file serves them all at once.
			name:    "object store serving reads in parallel",
			opts:    testParallelObjectStore,
			size:    64 << 20,
			at:      60 * time.Millisecond,
			maxWait: testParallelObjectStore.transferTime(hostarch.PageSize) + testParallelObjectStore.latency,
		},
		{
			// While probing raises the reads in flight, which slows each
			// read but not the fault's much: it transfers at a quarter of
			// its bandwidth alone with 16 reads in flight.
			name:    "contended object store",
			opts:    testContendedObjectStore,
			size:    64 << 20,
			at:      60 * time.Millisecond,
			maxWait: testContendedObjectStore.transferTime(4*hostarch.PageSize) + testContendedObjectStore.latency,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fr, gens, img := loaderTestImage(t, tc.size)
			opts := tc.opts
			opts.manual = true
			r := newTestPagesFile(t, img.pages, opts)
			r.useClock()
			restored := newTestMemoryFile(t, testMemoryFileOpts{})
			l := startLoad(t, img, r, restored)
			t.Cleanup(func() { releaseAll(t, restored) })

			for r.advanceToNext().completed < tc.at {
			}
			r.waitPending()
			last := memmap.FileRange{fr.End - hostarch.PageSize, fr.End}
			lastOff := int64(last.Start - fr.Start)
			if _, ok := r.readAt(lastOff); ok {
				t.Fatalf("the last page was read before the fault; load a larger image")
			}
			faultAt := time.Duration(r.nanotime())
			done := awaitAsync(restored, last)
			waitForWaiters(t, l.apfl, 1)
			// The loader may still be blocked in the wait that the fault's
			// wake interrupts: virtual time must not move before it has
			// submitted the fault's read.
			r.waitSubmitted(lastOff)
			for rd := r.advanceToNext(); rd.off != lastOff; rd = r.advanceToNext() {
			}
			if err := receive(t, done, "the awaited page"); err != nil {
				t.Fatalf("MapInternal(%v): %v", last, err)
			}

			awaited, _ := r.readAt(lastOff)
			if awaited.submitted != faultAt {
				t.Errorf("awaited read submitted at %v, want at once, at the fault's %v", awaited.submitted, faultAt)
			}
			if awaited.len != hostarch.PageSize {
				t.Errorf("awaited read is %d bytes, want one page", awaited.len)
			}
			waited := awaited.completed - faultAt
			t.Logf("the fault waited %v for its page", waited)
			if waited > tc.maxWait {
				t.Errorf("the fault waited %v for its page, want at most %v", waited, tc.maxWait)
			}

			r.finish()
			if err := l.wait(t); err != nil {
				t.Fatalf("async page loading: %v", err)
			}
			gens.checkPages(t, restored, fr)
			checkInvariants(t, restored)
		})
	}
}

// TestAsyncLoadFaultWaitWithoutWaitOr checks that a pages file that cannot
// interrupt its waits still serves faults first, at its next completion.
func TestAsyncLoadFaultWaitWithoutWaitOr(t *testing.T) {
	fr, gens, img := loaderTestImage(t, 4<<20)
	opts := testDisk
	opts.manual = true
	r := newTestPagesFile(t, img.pages, opts)
	r.useClock()
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, waitOnlyReader{r}, restored)
	t.Cleanup(func() { releaseAll(t, restored) })

	next := r.waitPending()
	last := memmap.FileRange{fr.End - hostarch.PageSize, fr.End}
	lastOff := int64(last.Start - fr.Start)
	done := awaitAsync(restored, last)
	waitForWaiters(t, l.apfl, 1)
	for rd := r.advanceToNext(); rd.off != lastOff; rd = r.advanceToNext() {
	}
	if err := receive(t, done, "the awaited page"); err != nil {
		t.Fatalf("MapInternal(%v): %v", last, err)
	}
	if awaited, _ := r.readAt(lastOff); awaited.submitted != next.completed {
		t.Errorf("awaited read submitted at %v, want at the next completion, %v", awaited.submitted, next.completed)
	}

	r.finish()
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	gens.checkPages(t, restored, fr)
}

// TestAsyncLoadBackgroundThroughput checks that bounding background reads
// does not slow loading: the whole image loads within 10% of the time the
// pages file takes to deliver it with every read it can have in flight but
// one. The cases include a pages file so slow that its bandwidth-delay
// product is less than one read, which loading still keeps busy.
func TestAsyncLoadBackgroundThroughput(t *testing.T) {
	slowDisk := testDisk
	slowDisk.bandwidth = 1 << 20
	for _, tc := range []struct {
		name string
		opts testPagesFileOpts
		size uint64
	}{
		{"disk", testDisk, 16 << 20},
		{"fast disk", testFastDisk, 16 << 20},
		{"slow disk", slowDisk, 2 << 20},
		{"object store", testObjectStore, 64 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fr, gens, img := loaderTestImage(t, tc.size)
			r := newTestPagesFile(t, img.pages, tc.opts)
			r.useClock()
			restored := newTestMemoryFile(t, testMemoryFileOpts{})
			l := startLoad(t, img, r, restored)
			t.Cleanup(func() { releaseAll(t, restored) })
			if err := l.wait(t); err != nil {
				t.Fatalf("async page loading: %v", err)
			}
			gens.checkPages(t, restored, fr)

			var took time.Duration
			for _, rd := range r.readsSnapshot() {
				took = max(took, rd.completed)
			}
			// Reads are served in rounds of as many as the pages file
			// transfers at once, background reads leaving a slot free.
			reads := tc.size / tc.opts.maxReadBytes
			parallel := uint64(min(max(tc.opts.channels, 1), tc.opts.maxParallel-1))
			rounds := (reads + parallel - 1) / parallel
			ideal := time.Duration(rounds)*tc.opts.transferTime(tc.opts.maxReadBytes) + tc.opts.latency
			if parallel == 1 {
				ideal = tc.opts.transferTime(tc.size) + tc.opts.latency
			}
			t.Logf("loading took %v, ideally %v", took, ideal)
			if took > ideal*11/10 {
				t.Errorf("loading took %v, want at most 10%% more than %v", took, ideal)
			}
		})
	}
}

// TestAsyncLoadProbesParallelPagesFile checks that loading from a pages file
// whose reads slow down as more are in flight, but which delivers more with
// more in flight, probes for the reads that it delivers the most with.
func TestAsyncLoadProbesParallelPagesFile(t *testing.T) {
	const size = 64 << 20
	opts := testContendedObjectStore
	fr, gens, img := loaderTestImage(t, size)
	r := newTestPagesFile(t, img.pages, opts)
	r.useClock()
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	gens.checkPages(t, restored, fr)

	var took time.Duration
	for _, rd := range r.readsSnapshot() {
		took = max(took, rd.completed)
	}
	// One read at a time, and every slot but one at once.
	one := opts.transferTime(size) + opts.latency
	parallel := float64(opts.maxParallel - 1)
	all := time.Duration(float64(opts.transferTime(size))/math.Pow(parallel, 1-opts.contention)) + opts.latency
	t.Logf("loading took %v: %v with one read at a time, %v with %v at once; %v", took, one, all, parallel, &l.apfl.bgBudget)
	// Without probing, the budget settled at one read after the slow start,
	// and loading took 492 ms.
	if took > 2*all {
		t.Errorf("loading took %v, want at most twice the %v that %v reads at once take", took, all, parallel)
	}
}

// TestAsyncLoadParallelReads checks that loading from a pages file that says
// how many reads it serves at once keeps at least that many background reads
// in flight from its start to its last reads, on a store whose reads slow as
// more are in flight, where the slow start ends at a few reads and the
// bandwidth-delay product is about one.
func TestAsyncLoadParallelReads(t *testing.T) {
	const (
		size     = 64 << 20
		parallel = 8
	)
	opts := testContendedObjectStore
	opts.parallelReads = parallel
	fr, gens, img := loaderTestImage(t, size)
	r := newTestPagesFile(t, img.pages, opts)
	r.useClock()
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	gens.checkPages(t, restored, fr)

	reads := r.readsSnapshot()
	var lastSubmitted time.Duration
	for _, rd := range reads {
		lastSubmitted = max(lastSubmitted, rd.submitted)
	}
	// At each completion before the last read was submitted, once the reads
	// that it lets start are submitted.
	least := len(reads)
	for _, c := range reads {
		if c.completed >= lastSubmitted {
			continue
		}
		inflight := 0
		for _, rd := range reads {
			if rd.submitted <= c.completed && rd.completed > c.completed {
				inflight++
			}
		}
		least = min(least, inflight)
	}
	t.Logf("at least %d reads in flight until the last was submitted; %v", least, &l.apfl.bgBudget)
	if least < parallel {
		t.Errorf("as few as %d reads in flight before the last was submitted, want at least the %d that the pages file serves at once", least, parallel)
	}
}

// TestAsyncLoadAwaitedReadsInArrivalOrder checks that awaited ranges are read
// before unawaited ones, in the order in which they were first awaited, one
// read at a time (the rest of a range longer than a read goes to the back of
// the queue, so that it does not delay later waiters), and that a waiter
// wakes only when all of its range is loaded.
func TestAsyncLoadAwaitedReadsInArrivalOrder(t *testing.T) {
	fr, gens, img := loaderTestImage(t, 64*hostarch.PageSize)
	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: hostarch.PageSize,
		maxParallel:  1,
		latency:      time.Millisecond,
		manual:       true,
	})
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	r.waitInflight(1)

	page := func(i uint64) memmap.FileRange {
		return memmap.FileRange{fr.Start + i*hostarch.PageSize, fr.Start + (i+1)*hostarch.PageSize}
	}
	// Three waiters, in this order: page 50; pages 30-31; page 40.
	first := awaitAsync(restored, page(50))
	waitForWaiters(t, l.apfl, 1)
	second := awaitAsync(restored, memmap.FileRange{page(30).Start, page(31).End})
	waitForWaiters(t, l.apfl, 2)
	third := awaitAsync(restored, page(40))
	waitForWaiters(t, l.apfl, 3)

	// Complete the background read in flight, then the awaited reads one at
	// a time.
	r.advanceToNext()
	for _, want := range []struct {
		page uint64
		done <-chan error
	}{
		{50, first},
		{30, nil},
		{40, third},
		{31, second},
	} {
		rd := r.advanceToNext()
		if got := uint64(rd.off) / hostarch.PageSize; got != want.page {
			t.Fatalf("read page %d, want page %d", got, want.page)
		}
		if want.done == nil {
			continue
		}
		if err := receive(t, want.done, "a waiter"); err != nil {
			t.Fatalf("MapInternal: %v", err)
		}
		if want.page == 40 {
			select {
			case err := <-second:
				t.Fatalf("waiter for pages 30-31 woke (%v) with page 31 unloaded", err)
			default:
			}
		}
	}

	r.finish()
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	gens.checkPages(t, restored, fr)
}

// TestAsyncLoadCompletionAccounting checks the loader's tracking of the first
// unloaded offset, which lets MapInternal skip locking for loaded pages, and
// its completion of MemoryFile loading.
func TestAsyncLoadCompletionAccounting(t *testing.T) {
	fr, gens, img := loaderTestImage(t, 4*hostarch.PageSize)
	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: hostarch.PageSize,
		maxParallel:  1,
		latency:      time.Millisecond,
		manual:       true,
	})
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })

	loads := restored.asyncPageLoad.Load()
	if loads == nil {
		t.Fatalf("IsAsyncLoading() = false before any page is loaded")
	}
	amfl := loads.amfls[0]
	for i := uint64(0); i < 4; i++ {
		r.waitPending()
		if got, want := amfl.minUnloaded.Load(), fr.Start+i*hostarch.PageSize; got != want {
			t.Errorf("before loading page %d: minUnloaded = %#x, want %#x", i, got, want)
		}
		r.advanceToNext()
	}
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	if err := receive(t, l.mfErrs, "MemoryFile loading"); err != nil {
		t.Errorf("MemoryFile load completed with error %v", err)
	}
	if got := amfl.minUnloaded.Load(); got != math.MaxUint64 {
		t.Errorf("after loading: minUnloaded = %#x, want MaxUint64", got)
	}
	if restored.IsAsyncLoading() {
		t.Errorf("IsAsyncLoading() = true after loading completed")
	}
	l.apfl.mu.Lock()
	bytesLoaded := l.apfl.bytesLoaded
	l.apfl.mu.Unlock()
	if bytesLoaded != fr.Length() {
		t.Errorf("bytesLoaded = %d, want %d", bytesLoaded, fr.Length())
	}
	gens.checkPages(t, restored, fr)
}

// TestAsyncLoadCancelWasteLoad checks that pages freed before they are loaded
// are never read.
func TestAsyncLoadCancelWasteLoad(t *testing.T) {
	f := newTestMemoryFile(t, testMemoryFileOpts{})
	kept := allocate(t, f, 8*hostarch.PageSize, AllocOpts{Kind: usage.Anonymous})
	freed := allocate(t, f, 8*hostarch.PageSize, AllocOpts{Kind: usage.Anonymous})
	t.Cleanup(func() {
		f.DecRef(kept)
		f.DecRef(freed)
	})
	gens := make(pageGens)
	gens.write(t, f, kept, 1)
	gens.write(t, f, freed, 1)
	img := saveImage(t, SaveOpts{}, f)

	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: hostarch.PageSize,
		maxParallel:  1,
		latency:      time.Millisecond,
		manual:       true,
	})
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	r.waitInflight(1)
	// The application frees the second allocation while the loader reads the
	// first.
	restored.DecRef(freed)
	r.finish()
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	freedOff := int64(freed.Start - kept.Start)
	for _, rd := range r.readsSnapshot() {
		if rd.off+int64(rd.len) > freedOff {
			t.Errorf("read of pages file range [%#x, %#x) includes freed pages", rd.off, rd.off+int64(rd.len))
		}
	}
	gens.checkPages(t, restored, kept)
	restored.DecRef(kept)
	checkInvariants(t, restored)
}

// TestAsyncLoadCanceledBytes checks that the bytes that loading has left to
// load no longer count the pages freed or decommitted before their read
// started, which it never reads, so that it has loaded all it had to once it
// completes.
func TestAsyncLoadCanceledBytes(t *testing.T) {
	f := newTestMemoryFile(t, testMemoryFileOpts{})
	kept := allocate(t, f, 16*hostarch.PageSize, AllocOpts{Kind: usage.Anonymous})
	freed := allocate(t, f, 8*hostarch.PageSize, AllocOpts{Kind: usage.Anonymous})
	t.Cleanup(func() {
		f.DecRef(kept)
		f.DecRef(freed)
	})
	gens := make(pageGens)
	gens.write(t, f, kept, 1)
	gens.write(t, f, freed, 1)
	img := saveImage(t, SaveOpts{}, f)

	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: 4 * hostarch.PageSize,
		maxParallel:  1,
		latency:      time.Millisecond,
		manual:       true,
	})
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	checkInvariants(t, restored)
	totals := func() (total, loaded, canceled uint64) {
		l.apfl.mu.Lock()
		defer l.apfl.mu.Unlock()
		return l.apfl.bytesTotal, l.apfl.bytesLoaded, l.apfl.bytesCanceled
	}
	// The read of the first four pages of kept is in flight. The application
	// decommits page 8 of kept and frees the second allocation, whose reads
	// have not started.
	r.waitInflight(1)
	page8 := memmap.FileRange{kept.Start + 8*hostarch.PageSize, kept.Start + 9*hostarch.PageSize}
	restored.Decommit(page8)
	gens.set(page8, 0)
	restored.DecRef(freed)
	if total, _, canceled := totals(); total != 15*hostarch.PageSize || canceled != 9*hostarch.PageSize {
		t.Errorf("after the decommit and the free: %d bytes to load, %d canceled; want %d and %d", total, canceled, 15*hostarch.PageSize, 9*hostarch.PageSize)
	}
	checkInvariants(t, restored)

	r.finish()
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	if total, loaded, _ := totals(); loaded != total {
		t.Errorf("loading completed with %d of %d bytes loaded", loaded, total)
	}
	gens.checkPages(t, restored, kept)
	checkInvariants(t, restored)
}

// TestAsyncLoadErrorIsSticky checks that a failed read stops loading and fails
// every waiter for pages that are not loaded, now and later, while loaded
// pages stay usable.
func TestAsyncLoadErrorIsSticky(t *testing.T) {
	fr, gens, img := loaderTestImage(t, 16*hostarch.PageSize)
	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: hostarch.PageSize,
		maxParallel:  1,
		latency:      time.Millisecond,
		manual:       true,
	})
	r.failAt(8 * hostarch.PageSize)
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	r.waitInflight(1)
	page := func(i uint64) memmap.FileRange {
		return memmap.FileRange{fr.Start + i*hostarch.PageSize, fr.Start + (i+1)*hostarch.PageSize}
	}
	failed := awaitAsync(restored, page(8))
	waitForWaiters(t, l.apfl, 1)

	r.finish()
	if err := receive(t, failed, "the waiter for the failed page"); err != linuxerr.EIO {
		t.Errorf("waiter for the failed page: got %v, want EIO", err)
	}
	if err := l.wait(t); err != linuxerr.EIO {
		t.Errorf("async page loading: got %v, want EIO", err)
	}
	if err := receive(t, l.mfErrs, "MemoryFile loading"); err != linuxerr.EIO {
		t.Errorf("MemoryFile load completed with %v, want EIO", err)
	}
	// The loader stopped at the failure: the page it loaded before is
	// usable, the others fail.
	gens.checkPages(t, restored, page(0))
	for _, i := range []uint64{1, 8, 15} {
		if _, err := restored.MapInternal(page(i), hostarch.Read); err != linuxerr.EIO {
			t.Errorf("MapInternal(page %d) after the failure: got %v, want EIO", i, err)
		}
	}
	if err := restored.AwaitLoadAll(); err != linuxerr.EIO {
		t.Errorf("AwaitLoadAll after the failure: got %v, want EIO", err)
	}
}

// TestAsyncLoadAwaitCanceled checks that CancelAwaits cuts short a
// goroutine's awaits of pages being loaded, the one it is in and those it
// starts after, until ForgetCanceledAwaits: each returns EINTR at once, its
// waiter withdrawn, while other goroutines' awaits of the same pages, and the
// loading of the pages, go on as before.
func TestAsyncLoadAwaitCanceled(t *testing.T) {
	fr, gens, img := loaderTestImage(t, 16*hostarch.PageSize)
	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: hostarch.PageSize,
		maxParallel:  2,
		latency:      time.Millisecond,
		manual:       true,
	})
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	r.waitInflight(1)
	page := func(i uint64) memmap.FileRange {
		return memmap.FileRange{fr.Start + i*hostarch.PageSize, fr.Start + (i+1)*hostarch.PageSize}
	}

	// A goroutine awaiting a page, cut short, and its later awaits.
	type step struct {
		fr memmap.FileRange
		// then is closed when the goroutine may await fr.
		then chan struct{}
	}
	steps := []step{
		{page(8), nil},
		{page(9), make(chan struct{})},
		{page(10), make(chan struct{})},
	}
	gid := make(chan int64, 1)
	results := make(chan error, len(steps))
	go func() {
		gid <- goid.Get()
		for _, s := range steps {
			if s.then != nil {
				<-s.then
			}
			_, err := restored.MapInternal(s.fr, hostarch.Read)
			results <- err
		}
	}()
	g := <-gid
	// Another goroutine's await of the same page goes on.
	other := awaitAsync(restored, page(8))
	waitForWaiters(t, l.apfl, 2)

	CancelAwaits(g)
	if err := receive(t, results, "the await cut short"); err != linuxerr.EINTR {
		t.Errorf("await cut short: got %v, want EINTR", err)
	}
	waitForWaiters(t, l.apfl, 1)
	// Cut short until forgotten: its next await of a page not loaded
	// returns at once.
	close(steps[1].then)
	if err := receive(t, results, "an await after the goroutine was cut short"); err != linuxerr.EINTR {
		t.Errorf("await after the goroutine was cut short: got %v, want EINTR", err)
	}

	// Forgotten, it waits again.
	ForgetCanceledAwaits(g)
	close(steps[2].then)
	waitForWaiters(t, l.apfl, 2)

	// The pages load; the awaits end as they do.
	r.finish()
	if err := receive(t, other, "the other goroutine's await"); err != nil {
		t.Errorf("other goroutine's await: got %v, want success", err)
	}
	if err := receive(t, results, "an await once forgotten"); err != nil {
		t.Errorf("await once forgotten: got %v, want success", err)
	}
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading failed: %v", err)
	}
	gens.checkPages(t, restored, fr)
	l.apfl.mu.Lock()
	numWaiters := l.apfl.numWaiters
	l.apfl.mu.Unlock()
	if numWaiters != 0 {
		t.Errorf("%d waiters remain once loaded", numWaiters)
	}
	checkInvariants(t, restored)
}

// TestAsyncLoadAwaitCanceledPagesFreed checks that the pages a goroutine
// awaits can be freed once its await is cut short while their read is in
// flight, as a killed task's process frees its memory as it exits: the read
// holds its own reference on them until it completes, so that they do not
// become waste while they are read into.
func TestAsyncLoadAwaitCanceledPagesFreed(t *testing.T) {
	f := newTestMemoryFile(t, testMemoryFileOpts{})
	kept := allocate(t, f, 8*hostarch.PageSize, AllocOpts{Kind: usage.Anonymous})
	freed := allocate(t, f, 8*hostarch.PageSize, AllocOpts{Kind: usage.Anonymous})
	t.Cleanup(func() {
		f.DecRef(kept)
		f.DecRef(freed)
	})
	gens := make(pageGens)
	gens.write(t, f, kept, 1)
	gens.write(t, f, freed, 1)
	img := saveImage(t, SaveOpts{}, f)

	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: hostarch.PageSize,
		maxParallel:  2,
		latency:      time.Millisecond,
		manual:       true,
	})
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	// A background read of the first page, and the slot left to awaited
	// reads.
	r.waitInflight(1)

	// A goroutine awaits a page of freed; its read is in flight when its
	// await is cut short.
	awaited := memmap.FileRange{Start: freed.Start + 4*hostarch.PageSize, End: freed.Start + 5*hostarch.PageSize}
	gid := make(chan int64, 1)
	result := make(chan error, 1)
	go func() {
		gid <- goid.Get()
		_, err := restored.MapInternal(awaited, hostarch.Read)
		result <- err
	}()
	g := <-gid
	waitForWaiters(t, l.apfl, 1)
	r.waitInflight(2)
	CancelAwaits(g)
	defer ForgetCanceledAwaits(g)
	if err := receive(t, result, "the await cut short"); err != linuxerr.EINTR {
		t.Errorf("await cut short: got %v, want EINTR", err)
	}

	// Its process frees the pages, their read still in flight; then the
	// reads complete.
	restored.DecRef(freed)
	r.finish()
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading failed: %v", err)
	}
	gens.checkPages(t, restored, kept)
	restored.DecRef(kept)
	checkInvariants(t, restored)
}

// checkReleased checks that no page of f is used: every reference taken on its
// pages has been dropped.
func checkReleased(t *testing.T, f *MemoryFile) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	for seg := f.memAcct.FirstSegment(); seg.Ok(); seg = seg.NextSegment() {
		if !seg.ValuePtr().wasteOrReleasing {
			t.Errorf("pages %v are still used", seg.Range())
		}
	}
}

// TestAsyncLoadAwaitCanceledPagesFreedReadFails checks that the read of pages
// whose await was cut short, and which their process freed, may fail: loading
// ends with the error, and the pages are released once the read's reference on
// them is dropped, as pages that will never be loaded, rather than while they
// are still recorded as being read into, which panicked ("becoming waste during
// inflight read").
func TestAsyncLoadAwaitCanceledPagesFreedReadFails(t *testing.T) {
	f := newTestMemoryFile(t, testMemoryFileOpts{})
	kept := allocate(t, f, 8*hostarch.PageSize, AllocOpts{Kind: usage.Anonymous})
	freed := allocate(t, f, 8*hostarch.PageSize, AllocOpts{Kind: usage.Anonymous})
	t.Cleanup(func() {
		f.DecRef(kept)
		f.DecRef(freed)
	})
	gens := make(pageGens)
	gens.write(t, f, kept, 1)
	gens.write(t, f, freed, 1)
	img := saveImage(t, SaveOpts{}, f)

	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: hostarch.PageSize,
		maxParallel:  2,
		latency:      time.Millisecond,
		manual:       true,
	})
	// The read of the awaited page fails.
	awaited := memmap.FileRange{Start: freed.Start + 4*hostarch.PageSize, End: freed.Start + 5*hostarch.PageSize}
	r.failAt(int64(awaited.Start - kept.Start))
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	// A background read of the first page, and the slot left to awaited
	// reads.
	r.waitInflight(1)

	// A goroutine awaits a page of freed; its read is in flight when its
	// await is cut short.
	gid := make(chan int64, 1)
	result := make(chan error, 1)
	go func() {
		gid <- goid.Get()
		_, err := restored.MapInternal(awaited, hostarch.Read)
		result <- err
	}()
	g := <-gid
	waitForWaiters(t, l.apfl, 1)
	r.waitInflight(2)
	CancelAwaits(g)
	defer ForgetCanceledAwaits(g)
	if err := receive(t, result, "the await cut short"); err != linuxerr.EINTR {
		t.Errorf("await cut short: got %v, want EINTR", err)
	}

	// Its process frees the pages, their read still in flight; then the
	// reads complete, the awaited one failing.
	restored.DecRef(freed)
	r.finish()
	if err := l.wait(t); err != linuxerr.EIO {
		t.Fatalf("async page loading: got %v, want EIO", err)
	}
	restored.DecRef(kept)
	checkInvariants(t, restored)
	checkReleased(t, restored)
}

// TestAsyncLoadWaitErrorDropsReadReferences checks that when waiting for reads
// fails, which ends loading with the reads in flight stopped, the references
// those reads hold on their pages are dropped, so that pages freed while they
// were read into are released.
func TestAsyncLoadWaitErrorDropsReadReferences(t *testing.T) {
	fr, _, img := loaderTestImage(t, 16*hostarch.PageSize)
	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: hostarch.PageSize,
		maxParallel:  2,
		latency:      time.Millisecond,
		manual:       true,
	})
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	// A background read of the first page is in flight when the application
	// frees all of its pages.
	r.waitInflight(1)
	restored.DecRef(fr)

	// Closing the pages file fails the loader's wait for its read.
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := l.wait(t); err != linuxerr.EIO {
		t.Fatalf("async page loading: got %v, want EIO", err)
	}
	checkInvariants(t, restored)
	checkReleased(t, restored)
}

// TestFailAsyncPageLoads checks that FailAsyncPageLoads ends a load whose
// reads hang as a failed read ends it, wherever its loader waits for them:
// what waits for its pages, a save's wait among them, fails, as SaveTo would
// ("previous async page loading failed"), and its reads in flight are
// stopped; and that it ends no load that has completed.
func TestFailAsyncPageLoads(t *testing.T) {
	for _, tc := range []struct {
		name string
		// If awaited, a task waits for a page that no read loads yet, whose
		// read takes the last slot: the loader can add no read, and waits for
		// one to complete alone.
		awaited bool
	}{
		{name: "with a slot free"},
		{name: "with every slot busy", awaited: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fr, _, img := loaderTestImage(t, 16*hostarch.PageSize)
			r := newTestPagesFile(t, img.pages, testPagesFileOpts{
				maxReadBytes: hostarch.PageSize,
				maxParallel:  2,
				latency:      time.Millisecond,
				manual:       true,
			})
			restored := newTestMemoryFile(t, testMemoryFileOpts{})
			l := startLoad(t, img, r, restored)
			t.Cleanup(func() { releaseAll(t, restored) })
			r.waitInflight(1)
			var waited <-chan error
			if tc.awaited {
				waited = awaitAsync(restored, memmap.FileRange{fr.Start + 8*hostarch.PageSize, fr.Start + 9*hostarch.PageSize})
				waitForWaiters(t, l.apfl, 1)
				r.waitInflight(2)
			}
			saved := make(chan error, 1)
			go func() { saved <- restored.AwaitSaveLoads(&SaveOpts{}, time.Time{}) }()

			if n := FailAsyncPageLoads("the test fails it"); n != 1 {
				t.Errorf("FailAsyncPageLoads ended %d loads, want the test's", n)
			}
			if err := l.wait(t); err != linuxerr.EIO {
				t.Fatalf("async page loading: got %v, want EIO", err)
			}
			if err := receive(t, saved, "the save's wait"); !errors.Is(err, linuxerr.EIO) || !strings.Contains(err.Error(), "previous async page loading failed") {
				t.Errorf("save's wait: got %v, want the failure (EIO), as SaveTo says it", err)
			}
			if waited != nil {
				if err := receive(t, waited, "the task's await"); err == nil {
					t.Errorf("await of a page never loaded: got success, want an error")
				}
			}
			r.mu.Lock()
			closed := r.closed
			r.mu.Unlock()
			if !closed {
				t.Errorf("the pages file is open once loading failed, its reads in flight not stopped")
			}
		})
	}

	t.Run("once loaded", func(t *testing.T) {
		fr, gens, img := loaderTestImage(t, 4*hostarch.PageSize)
		r := newTestPagesFile(t, img.pages, testPagesFileOpts{latency: time.Millisecond})
		restored := newTestMemoryFile(t, testMemoryFileOpts{})
		l := startLoad(t, img, r, restored)
		t.Cleanup(func() { releaseAll(t, restored) })
		if err := l.wait(t); err != nil {
			t.Fatalf("async page loading failed: %v", err)
		}
		if n := FailAsyncPageLoads("the test fails it"); n != 0 {
			t.Errorf("FailAsyncPageLoads ended %d loads once the test's had loaded, want none", n)
		}
		if err := restored.AwaitSaveLoads(&SaveOpts{}, time.Time{}); err != nil {
			t.Errorf("save's wait once loaded: got %v, want success", err)
		}
		gens.checkPages(t, restored, fr)
	})
}

// staleWakeReader is a testPagesFile whose every other WaitOr returns at
// once, without completions, as stateipc's client does when its server holds
// a wake forwarded after the wait it was meant for had returned.
type staleWakeReader struct {
	*testPagesFile
	// stale is true if the last WaitOr returned at once. Only the loader's
	// goroutine calls WaitOr.
	stale bool
}

// WaitOr implements stateio.WaitOrAsyncReader.WaitOr.
func (r *staleWakeReader) WaitOr(cs []stateio.Completion, wake <-chan struct{}) ([]stateio.Completion, error) {
	r.stale = !r.stale
	if r.stale {
		return cs, nil
	}
	return r.testPagesFile.WaitOr(cs, wake)
}

// TestAsyncLoadStaleWake checks that a load whose pages file's WaitOr returns
// without completions while every read slot is busy, as one that a stale wake
// ends does, waits again rather than add a read it has no slot for, and loads
// every page.
func TestAsyncLoadStaleWake(t *testing.T) {
	fr, gens, img := loaderTestImage(t, 8*hostarch.PageSize)
	r := &staleWakeReader{testPagesFile: newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: hostarch.PageSize,
		maxParallel:  1,
		latency:      time.Millisecond,
	})}
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	gens.checkPages(t, restored, fr)
	checkInvariants(t, restored)
}

// TestAsyncPageLoadProgress checks what a load says it does: loading while it
// has pages left to load, and stalled only while it keeps waiters waiting as
// its pages file's reader retries a read that failed; and that
// CurrentAsyncPageLoadProgress says it of every load in progress, from its
// start until it ends.
func TestAsyncPageLoadProgress(t *testing.T) {
	fr, gens, img := loaderTestImage(t, 16*hostarch.PageSize)
	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: hostarch.PageSize,
		maxParallel:  2,
		latency:      time.Millisecond,
		manual:       true,
	})
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	r.waitInflight(1)
	check := func(what string, want AsyncPageLoadProgress) {
		t.Helper()
		if got := l.apfl.progress(); got != want {
			t.Errorf("progress %s: got %+v, want %+v", what, got, want)
		}
		// Other tests' loads may still be ending, but none is stalled.
		if got := CurrentAsyncPageLoadProgress(); !got.Loading && want.Loading || got.Stalled != want.Stalled {
			t.Errorf("CurrentAsyncPageLoadProgress %s: got %+v, want %+v", what, got, want)
		}
	}

	// Its reads not completing, but with no waiter: loading.
	check("with no waiter", AsyncPageLoadProgress{Loading: true})
	// Its reader retrying, with no waiter: still no stall.
	r.retrying.Store(true)
	check("retrying with no waiter", AsyncPageLoadProgress{Loading: true})

	// A waiter, as the reader retries: stalled.
	waited := awaitAsync(restored, memmap.FileRange{fr.Start + 8*hostarch.PageSize, fr.Start + 9*hostarch.PageSize})
	waitForWaiters(t, l.apfl, 1)
	check("retrying with a waiter", AsyncPageLoadProgress{Loading: true, Stalled: true})
	// The reader no more retrying, the waiter still waiting: no stall.
	r.retrying.Store(false)
	check("not retrying with a waiter", AsyncPageLoadProgress{Loading: true})

	// Loaded, the load has no page left, and is no more in progress once it
	// ended.
	r.finish()
	if err := receive(t, waited, "the waiter's await"); err != nil {
		t.Errorf("await: got %v, want success", err)
	}
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading failed: %v", err)
	}
	if got := l.apfl.progress(); got.Loading || got.Stalled {
		t.Errorf("progress once loaded: got %+v, want neither loading nor stalled", got)
	}
	activeLoads.mu.Lock()
	_, ok := activeLoads.loads[l.apfl]
	activeLoads.mu.Unlock()
	if ok {
		t.Errorf("the load is in progress once it ended")
	}
	gens.checkPages(t, restored, fr)
}

// TestAsyncLoadErrorWakesLoadedWaiters checks that when a read fails, the
// waiters for pages loaded by reads completed in the same batch are woken.
func TestAsyncLoadErrorWakesLoadedWaiters(t *testing.T) {
	fr, gens, img := loaderTestImage(t, 2*hostarch.PageSize)
	// Both reads complete at the same virtual time, so that the loader gets
	// both completions from one Wait: first page 0's, then page 1's, which
	// fails. (Background reads leave one of the three slots free.)
	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: hostarch.PageSize,
		maxParallel:  3,
		latency:      time.Millisecond,
		manual:       true,
	})
	r.failAt(hostarch.PageSize)
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	r.waitInflight(2)
	page0 := memmap.FileRange{fr.Start, fr.Start + hostarch.PageSize}
	loaded := awaitAsync(restored, page0)
	waitForWaiters(t, l.apfl, 1)

	r.finish()
	if err := receive(t, loaded, "the waiter for the loaded page"); err != nil {
		t.Errorf("waiter for the loaded page: got %v, want success", err)
	}
	if err := l.wait(t); err != linuxerr.EIO {
		t.Errorf("async page loading: got %v, want EIO", err)
	}
	gens.checkPages(t, restored, page0)
}

// TestAsyncLoadDecommit checks that pages decommitted while they are being
// loaded read as zeros once loading has completed, rather than as the data
// that loading would write over them: pages whose read has not started are no
// longer loaded, and their waiters are woken at once; pages whose read is in
// flight are decommitted again as the read completes.
func TestAsyncLoadDecommit(t *testing.T) {
	fr, gens, img := loaderTestImage(t, 16*hostarch.PageSize)
	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: 4 * hostarch.PageSize,
		maxParallel:  1,
		latency:      time.Millisecond,
		manual:       true,
	})
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	page := func(i uint64) memmap.FileRange {
		return memmap.FileRange{fr.Start + i*hostarch.PageSize, fr.Start + (i+1)*hostarch.PageSize}
	}
	// A background read of the first four pages takes the only slot.
	r.waitInflight(1)
	// A goroutine awaits page 8, whose read cannot start before that slot
	// is free.
	waited := awaitAsync(restored, page(8))
	waitForWaiters(t, l.apfl, 1)

	// Page 1, being read, and page 8, not, are decommitted.
	restored.Decommit(page(1))
	restored.Decommit(page(8))
	gens.set(page(1), 0)
	gens.set(page(8), 0)
	// Page 8 needs no read anymore: its waiter is woken at once.
	if err := receive(t, waited, "the waiter for the decommitted page"); err != nil {
		t.Errorf("waiter for the decommitted page: got %v, want success", err)
	}

	r.finish()
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	gens.checkPages(t, restored, fr)
	checkInvariants(t, restored)
}

// deliveredHookReader is a testPagesFile that calls delivered with the
// completions that Wait or WaitOr returns, once their reads have written their
// pages and before the loader processes them.
type deliveredHookReader struct {
	*testPagesFile
	delivered func(cs []stateio.Completion)
}

// Wait implements stateio.AsyncReader.Wait.
func (r *deliveredHookReader) Wait(cs []stateio.Completion, minCompletions int) ([]stateio.Completion, error) {
	n := len(cs)
	cs, err := r.testPagesFile.Wait(cs, minCompletions)
	if len(cs) > n {
		r.delivered(cs[n:])
	}
	return cs, err
}

// WaitOr implements stateio.WaitOrAsyncReader.WaitOr.
func (r *deliveredHookReader) WaitOr(cs []stateio.Completion, wake <-chan struct{}) ([]stateio.Completion, error) {
	n := len(cs)
	cs, err := r.testPagesFile.WaitOr(cs, wake)
	if len(cs) > n {
		r.delivered(cs[n:])
	}
	return cs, err
}

// TestAsyncLoadDecommitAfterReadDelivered checks that a page decommitted after
// its read has written it, but before the loader has processed the read's
// completion, reads as zeros once loading has completed.
func TestAsyncLoadDecommitAfterReadDelivered(t *testing.T) {
	fr, gens, img := loaderTestImage(t, 8*hostarch.PageSize)
	pf := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: 4 * hostarch.PageSize,
		maxParallel:  1,
		latency:      time.Millisecond,
		manual:       true,
	})
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	page := func(i uint64) memmap.FileRange {
		return memmap.FileRange{fr.Start + i*hostarch.PageSize, fr.Start + (i+1)*hostarch.PageSize}
	}
	// Only the loader's goroutine calls delivered.
	decommitted := false
	r := &deliveredHookReader{pf, func([]stateio.Completion) {
		if decommitted {
			return
		}
		decommitted = true
		// The read of pages 0-3, the first, has written them.
		restored.Decommit(page(1))
	}}
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	pf.waitInflight(1)
	gens.set(page(1), 0)

	pf.finish()
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	if !decommitted {
		t.Fatalf("no read completed")
	}
	gens.checkPages(t, restored, fr)
	checkInvariants(t, restored)
}

// TestAsyncLoadDecommitFailedRead checks that a page decommitted while its
// read is in flight reads as zeros, without waiting, after the read fails and
// loading ends with it, while the other pages of the read, not decommitted,
// fail: the read wrote the page before it failed, and nothing will load it.
func TestAsyncLoadDecommitFailedRead(t *testing.T) {
	fr, gens, img := loaderTestImage(t, 8*hostarch.PageSize)
	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: 4 * hostarch.PageSize,
		maxParallel:  1,
		latency:      time.Millisecond,
		manual:       true,
	})
	// The read of pages 0-3 writes pages 0 and 1, then fails.
	r.failAt(2 * hostarch.PageSize)
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	page := func(i uint64) memmap.FileRange {
		return memmap.FileRange{fr.Start + i*hostarch.PageSize, fr.Start + (i+1)*hostarch.PageSize}
	}
	r.waitInflight(1)
	// A goroutine awaits page 1, which the read in flight loads.
	waited := awaitAsync(restored, page(1))
	waitForWaiters(t, l.apfl, 1)
	restored.Decommit(page(1))
	gens.set(page(1), 0)

	r.finish()
	if err := receive(t, waited, "the waiter for the decommitted page"); err != nil {
		t.Errorf("waiter for the decommitted page: got %v, want success", err)
	}
	if err := l.wait(t); err != linuxerr.EIO {
		t.Errorf("async page loading: got %v, want EIO", err)
	}
	gens.checkPages(t, restored, page(1))
	for _, i := range []uint64{0, 2, 4} {
		if _, err := restored.MapInternal(page(i), hostarch.Read); err != linuxerr.EIO {
			t.Errorf("MapInternal(page %d) after the failure: got %v, want EIO", i, err)
		}
	}
}

// TestSaveDuringAsyncLoad checks that saving a MemoryFile whose pages are
// still loading waits for them and saves them all.
func TestSaveDuringAsyncLoad(t *testing.T) {
	fr, gens, img := loaderTestImage(t, 32*hostarch.PageSize)
	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: 4 * hostarch.PageSize,
		maxParallel:  1,
		latency:      time.Millisecond,
		manual:       true,
	})
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	r.waitInflight(1)

	var (
		meta, pages bytes.Buffer
		saveImg     *checkpointimage.Image
	)
	saved := make(chan error, 1)
	go func() {
		var err error
		saveImg, err = saveImageTo(&meta, stateio.NewIOWriter(&pages, 256<<10, 64, 4), SaveOpts{}, restored)
		saved <- err
	}()
	waitForWaiters(t, l.apfl, 1)
	r.finish()
	if err := receive(t, saved, "saving"); err != nil {
		t.Fatalf("saving during loading: %v", err)
	}
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	img2 := &testImage{meta: meta.Bytes(), pages: pages.Bytes(), img: saveImg, layers: [][]byte{pages.Bytes()}}
	if !bytes.Equal(img2.pages, img.pages) {
		t.Errorf("image saved during loading differs from the image loaded")
	}
	again := newTestMemoryFile(t, testMemoryFileOpts{})
	loadImage(t, img2, again)
	t.Cleanup(func() { releaseAll(t, again) })
	gens.checkPages(t, again, fr)
}

// TestAsyncLoadWaitMetrics checks that loading reports the waits for pages
// that it served in its metrics.
func TestAsyncLoadWaitMetrics(t *testing.T) {
	fr, gens, img := loaderTestImage(t, 1<<20)
	opts := testDisk
	opts.manual = true
	r := newTestPagesFile(t, img.pages, opts)
	r.useClock()
	waits, waitBytes, waitNanoseconds := asyncLoadWaits.Value(), asyncLoadWaitBytes.Value(), asyncLoadWaitNanoseconds.Value()
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })

	r.waitPending()
	last := memmap.FileRange{fr.End - hostarch.PageSize, fr.End}
	faultAt := time.Duration(r.nanotime())
	done := awaitAsync(restored, last)
	waitForWaiters(t, l.apfl, 1)
	r.finish()
	if err := receive(t, done, "the awaited page"); err != nil {
		t.Fatalf("MapInternal(%v): %v", last, err)
	}
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	awaited, _ := r.readAt(int64(last.Start - fr.Start))
	if got := asyncLoadWaits.Value() - waits; got != 1 {
		t.Errorf("waits = %d, want 1", got)
	}
	if got := asyncLoadWaitBytes.Value() - waitBytes; got != hostarch.PageSize {
		t.Errorf("bytes waited for = %d, want %d", got, hostarch.PageSize)
	}
	if got, want := time.Duration(asyncLoadWaitNanoseconds.Value()-waitNanoseconds), awaited.completed-faultAt; got != want {
		t.Errorf("time waited = %v, want %v", got, want)
	}
	gens.checkPages(t, restored, fr)
}

// TestAsyncLoadScatteredLayer checks loading from the parent layer of a delta,
// whose pages that the delta left to it are scattered across its pages file in
// runs of a page or two, as the pages that a delta replaced, and those that
// later rounds of a live save copied again, scatter a layer's: its background
// reads read through the gaps between them and drop their bytes, none of which
// reaches the MemoryFile, so that the layer loads in about as few reads as a
// whole image of its pages file length, and as fast, from an object store;
// and, from a disk, no slower than it would read the whole pages file. Before
// reads read through gaps, they read each run alone: 6144 reads from the
// object store, which took 5 times as long; and before reads short of a full
// read by less than a gap counted as full-size, the budget never grew past
// its first reads, which took a third longer.
func TestAsyncLoadScatteredLayer(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts testPagesFileOpts
		// maxSlowdown bounds the time to load the layer over the time to load
		// a whole image of its pages file length.
		maxSlowdown float64
		// fewReads is true if the layer must be read in about as many reads
		// as a whole image.
		fewReads bool
	}{
		{name: "object store", opts: testObjectStore, maxSlowdown: 1.25, fewReads: true},
		{name: "disk", opts: testDisk, maxSlowdown: 1.1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// One range per page of a read, as readers of pages files
			// provision (stateio.NewPagesFileFDReader).
			tc.opts.maxRanges = int(tc.opts.maxReadBytes / hostarch.PageSize)
			// The parent holds every page but every third, which is zero; the
			// delta writes every fourth page and zeroes the page after it,
			// leaving the parent the third and fourth of every four.
			const pages = 24576
			tf := newImageTestFile(t, pages)
			parent := saveTestImage(t, tf.f, nil, nil)
			for i := uint64(0); i < pages; i += 4 {
				tf.write(i, 1)
				tf.zero(i + 1)
			}
			delta := saveTestImage(t, tf.f, parent, tf.clean)
			parentPages := delta.layers[1]

			_, _, whole := loaderTestImage(t, uint64(len(parentPages)))
			ref := newTestPagesFile(t, whole.pages, tc.opts)
			ref.useClock()
			wholeRestored := newTestMemoryFile(t, testMemoryFileOpts{})
			l := startLoad(t, whole, ref, wholeRestored)
			t.Cleanup(func() { releaseAll(t, wholeRestored) })
			if err := l.wait(t); err != nil {
				t.Fatalf("async page loading of a whole image: %v", err)
			}

			r := &registeringPagesFile{testPagesFile: newTestPagesFile(t, parentPages, tc.opts)}
			r.useClock()
			restored := loadTestImage(t, delta, stateio.NewIOReader(bytes.NewReader(delta.layers[0]), 64<<10, 16, 4), r)
			// Awaiting the pages would read them for the waiter, in order, not
			// in the background.
			for deadline := time.Now().Add(testWaitTimeout); restored.IsAsyncLoading(); time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("timed out after %v waiting for async page loading to complete", testWaitTimeout)
				}
			}
			// The pages that the delta zeroed are zero, although the parent's
			// pages file holds what they were in its gaps.
			checkSameContents(t, restored, tf.f, tf.fr)

			var loaded uint64
			for _, e := range delta.mfImage().Extents {
				if e.Layer == 1 {
					loaded += e.End - e.Start
				}
			}
			var read uint64
			reads := r.readsSnapshot()
			for _, rd := range reads {
				read += rd.len
			}
			r.mu.Lock()
			discarded := r.discarded
			r.mu.Unlock()
			if read != loaded+discarded {
				t.Errorf("read %d bytes, want the %d bytes of the parent's pages and the %d bytes of gaps read through", read, loaded, discarded)
			}
			took, wholeTook := r.lastCompletion(), ref.lastCompletion()
			wholeReads := (uint64(len(parentPages)) + tc.opts.maxReadBytes - 1) / tc.opts.maxReadBytes
			t.Logf("loaded %d bytes in %d reads of %d bytes, %d bytes of gaps, in %v; a whole image of %d bytes loads in %v", loaded, len(reads), read, discarded, took, len(parentPages), wholeTook)
			if tc.fewReads && uint64(len(reads)) > 2*wholeReads {
				t.Errorf("loaded the layer in %d reads, want at most twice the %d reads of a whole image", len(reads), wholeReads)
			}
			if limit := time.Duration(float64(wholeTook) * tc.maxSlowdown); took > limit {
				t.Errorf("loading the layer took %v, want at most %v (%.2f times the %v that a whole image takes)", took, limit, tc.maxSlowdown, wholeTook)
			}
		})
	}
}

// TestLoadWaitAfterFailure checks that a save's wait for pages whose loading
// has failed fails with that failure, as SaveTo would ("previous async page
// loading failed"), rather than with ErrLoadWaitExpired, even with its
// deadline past: the pages will never load, and the save is not one to try
// again.
func TestLoadWaitAfterFailure(t *testing.T) {
	fr, _, img := loaderTestImage(t, 16*hostarch.PageSize)
	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes: hostarch.PageSize,
		maxParallel:  1,
		latency:      time.Millisecond,
		manual:       true,
	})
	r.failAt(8 * hostarch.PageSize)
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	r.waitInflight(1)
	r.finish()
	if err := l.wait(t); err != linuxerr.EIO {
		t.Fatalf("async page loading: got %v, want EIO", err)
	}
	restored.EnableDirtyTracking()
	restored.MarkDirty(memmap.FileRange{Start: fr.Start + 8*hostarch.PageSize, End: fr.Start + 9*hostarch.PageSize})
	past := time.Now().Add(-time.Second)
	// The deadline passed, the wait's own expiry races the failure it finds:
	// tried again and again, the failure must win every time.
	for i := 0; i < 100; i++ {
		for name, wait := range map[string]func() error{
			"every page":     func() error { return restored.AwaitSaveLoads(&SaveOpts{}, past) },
			"the dirty page": func() error { return restored.AwaitDirtyLoads(past) },
		} {
			err := wait()
			if !errors.Is(err, linuxerr.EIO) || errors.Is(err, ErrLoadWaitExpired) || !strings.Contains(err.Error(), "previous async page loading failed") {
				t.Fatalf("wait for %s after the failure, its deadline past: got %v, want the failure (EIO), as SaveTo says it", name, err)
			}
		}
	}
}

// readaheadTestLoad starts loading a 64 MiB whole image from a pages file whose
// reads complete only as the test advances its clock, background reads filling
// its slots from the pages file's start, and returns the allocation's range,
// the MemoryFile loaded into and the pages file.
func readaheadTestLoad(t *testing.T) (memmap.FileRange, *MemoryFile, *testPagesFile) {
	t.Helper()
	fr, _, img := loaderTestImage(t, 64<<20)
	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes:  256 << 10,
		maxParallel:   8,
		channels:      8,
		bandwidth:     64 << 20,
		latency:       time.Millisecond,
		parallelReads: 4,
		manual:        true,
	})
	r.useClock()
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	r.waitPending()
	return fr, restored, r
}

// faultLoaded maps the 64 KiB at off in f, as a page fault does, completing the
// pages file's reads one at a time until the pages are loaded.
func faultLoaded(t *testing.T, f *MemoryFile, r *testPagesFile, off uint64) memmap.FileRange {
	t.Helper()
	fr := memmap.FileRange{Start: off, End: off + 64<<10}
	done := awaitAsync(f, fr)
	for deadline := time.Now().Add(testWaitTimeout); ; {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("MapInternal(%v): %v", fr, err)
			}
			return fr
		case <-time.After(time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for the pages of %v", testWaitTimeout, fr)
		}
		r.advanceToNext()
	}
}

// readCovering completes the pages file's reads one at a time, at most n, until
// one covering pages file offset off has been submitted, and returns the first
// such read, which the test fails without.
func readCovering(t *testing.T, r *testPagesFile, off int64, n int) testRead {
	t.Helper()
	for i := 0; ; i++ {
		if rd, ok := r.readAt(off); ok {
			return rd
		}
		if i == n {
			t.Fatalf("no read of pages file offset %d after %d completions", off, n)
		}
		r.advanceToNext()
		// Let the loader enqueue its next reads.
		time.Sleep(time.Millisecond)
	}
}

// sweptBefore returns whether the first read of pages file offset off was
// submitted after the sweep, which reads the pages file in order, had read
// pages file offset before: whether off was read by the sweep rather than
// ahead of it.
func sweptBefore(r *testPagesFile, off, before int64) bool {
	// The reads, in the order they were submitted.
	first := func(reads []testRead, off int64) int {
		for i, rd := range reads {
			if rd.off <= off && off < rd.off+int64(rd.len) {
				return i
			}
		}
		return -1
	}
	reads := r.readsSnapshot()
	swept := first(reads, before)
	return swept >= 0 && swept < first(reads, off)
}

// TestAsyncLoadReadahead checks that faults walking forward through a
// MemoryFile have the pages after them read ahead, before the next fault and
// before the sweep reaches them: after three faults, each mapping the 64 KiB
// after the last, the pages after the third are read before the sweep comes
// near them; and a fault on pages read ahead, past the middle of the range
// read ahead, reads the next window ahead without awaiting a page. Before,
// each fault awaited its own 64 KiB read, and the pages after it were read
// only as the next one faulted, or as the sweep reached them.
func TestAsyncLoadReadahead(t *testing.T) {
	fr, restored, r := readaheadTestLoad(t)
	// Near the pages file's end, which the sweep reads last.
	off := fr.Start + 62<<20
	near := int64(off-fr.Start) - 1<<20
	a := faultLoaded(t, restored, r, off)
	b := faultLoaded(t, restored, r, a.End)
	c := faultLoaded(t, restored, r, b.End)
	readCovering(t, r, int64(c.End-fr.Start), 2000)
	if sweptBefore(r, int64(c.End-fr.Start), near) {
		t.Fatalf("the pages after three faults in a row (from %#x) were read only as the sweep reached them", c.End)
	}
	// The window after the third fault: 512 KiB.
	ahead := memmap.FileRange{Start: c.End, End: c.End + 512<<10}
	for deadline := time.Now().Add(testWaitTimeout); !restored.IsLoaded(ahead); r.advanceToNext() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %v, read ahead, to load", testWaitTimeout, ahead)
		}
		time.Sleep(time.Millisecond)
	}
	// A fault on pages read ahead, past the middle of the range: no await,
	// and the next window, 1 MiB, read ahead.
	faultLoaded(t, restored, r, ahead.Start+256<<10)
	readCovering(t, r, int64(ahead.End-fr.Start), 2000)
	if sweptBefore(r, int64(ahead.End-fr.Start), near) {
		t.Errorf("the window after %v, read ahead, was read only as the sweep reached it, though a fault found the range's second half loaded", ahead)
	}
}

// TestAsyncLoadReadaheadEndsOnJump checks that a fault that does not continue
// the last one's range ends the run of faults: nothing is read ahead after it,
// whose pages are read as the sweep reaches them.
func TestAsyncLoadReadaheadEndsOnJump(t *testing.T) {
	fr, restored, r := readaheadTestLoad(t)
	a := faultLoaded(t, restored, r, fr.Start+62<<20)
	faultLoaded(t, restored, r, a.End)
	// Elsewhere, and before the run.
	d := faultLoaded(t, restored, r, fr.Start+56<<20)
	readCovering(t, r, int64(d.End-fr.Start), 2000)
	if !sweptBefore(r, int64(d.End-fr.Start), int64(d.Start-fr.Start)-1<<20) {
		t.Errorf("the pages after %v, a fault that continued no run, were read ahead of the sweep", d)
	}
}
