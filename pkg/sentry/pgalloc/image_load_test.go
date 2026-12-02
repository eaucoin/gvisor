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
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"gvisor.dev/gvisor/pkg/hostarch"
	"gvisor.dev/gvisor/pkg/sentry/memmap"
	pgallocpb "gvisor.dev/gvisor/pkg/sentry/pgalloc/pgalloc_metadata_go_proto"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
)

// twoLayerImage returns a MemoryFile of n pages, none of them zero, and its
// image as a delta of an image of all of them, whose top layer holds the pages
// i for which top(i) is true, and its parent layer the others.
func twoLayerImage(t *testing.T, n uint64, top func(i uint64) bool) (*imageTestFile, *testImage) {
	t.Helper()
	tf := newImageTestFile(t, n)
	for i := uint64(0); i < n; i += 3 {
		fillPage(tf.f, tf.fr.Start+i*page, 0)
	}
	parent := saveTestImage(t, tf.f, nil, nil)
	for i := uint64(0); i < n; i++ {
		if top(i) {
			tf.write(i, 1)
		}
	}
	return tf, saveTestImage(t, tf.f, parent, tf.clean)
}

// loadImageAsOne loads ti into a new MemoryFile as a restore does: its layers'
// pages files, read from readers, are loaded as one image's
// (AsyncPagesFileLoadOpts.Image), with its working set as prefetch says. It
// returns the MemoryFile without waiting for loading to complete.
func loadImageAsOne(t *testing.T, ti *testImage, prefetch PrefetchPolicy, readers ...stateio.AsyncReader) *MemoryFile {
	t.Helper()
	f, _ := loadImageLayers(t, ti, prefetch, AsyncPagesFileLoadOpts{}, readers...)
	return f
}

// loadImageLayers is loadImageAsOne with the options apflOpts for each layer's
// loader, whose Image it sets. It returns the loaders too.
func loadImageLayers(t *testing.T, ti *testImage, prefetch PrefetchPolicy, apflOpts AsyncPagesFileLoadOpts, readers ...stateio.AsyncReader) (*MemoryFile, []*AsyncPagesFileLoad) {
	t.Helper()
	f := newTestMemoryFile(t, testMemoryFileOpts{})
	apflOpts.Image = NewAsyncImageLoad()
	opts := LoadOpts{Image: ti.img.Proto, WorkingSet: true, Prefetch: prefetch}
	for i, ar := range readers {
		done := make(chan struct{})
		// A load that fails fails the waits for its pages, which the tests
		// check.
		apfl, err := StartAsyncPagesFileLoad(ar, func(error) { close(done) }, nil, apflOpts)
		if err != nil {
			t.Fatalf("StartAsyncPagesFileLoad: %v", err)
		}
		t.Cleanup(func() {
			if r, ok := ar.(*testPagesFile); ok {
				r.finish()
			}
			apfl.Unthrottle()
			apfl.MemoryFilesDone()
			select {
			case <-done:
			case <-time.After(testWaitTimeout):
				t.Errorf("timed out after %v waiting for async page loading from layer %d to stop", testWaitTimeout, i)
			}
		})
		opts.PagesFiles = append(opts.PagesFiles, apfl)
	}
	if err := f.LoadFrom(context.Background(), ti.img.MemoryFileRecords(), &opts); err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	for _, apfl := range opts.PagesFiles {
		apfl.MemoryFilesDone()
	}
	return f, opts.PagesFiles
}

// waitLoaded waits until f has loaded every page.
func waitLoaded(t *testing.T, f *MemoryFile) {
	t.Helper()
	for deadline := time.Now().Add(testWaitTimeout); f.IsAsyncLoading(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for async page loading to complete", testWaitTimeout)
		}
	}
}

// inflightNow returns the number of reads in flight in r.
func (r *testPagesFile) inflightNow() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.inflight)
}

// TestAsyncImageLoadBoundsLayersTogether checks that the background reads of
// an image's layers, which reach one store, are bounded together: no more of
// them are in flight across the layers than the reads the store says it serves
// at once. Before, each layer's loader bounded its own, so that a chain of two
// layers kept twice as many in flight, and a chain of 16 up to 16 times.
func TestAsyncImageLoadBoundsLayersTogether(t *testing.T) {
	const (
		n        = 4096
		parallel = 4
	)
	tf, ti := twoLayerImage(t, n, func(i uint64) bool { return i < n/2 })
	opts := testPagesFileOpts{
		maxReadBytes:  256 << 10,
		maxRanges:     64,
		maxParallel:   8,
		channels:      8,
		bandwidth:     64 << 20,
		latency:       time.Millisecond,
		parallelReads: parallel,
		manual:        true,
	}
	top := newTestPagesFile(t, ti.layers[0], opts)
	parent := newTestPagesFile(t, ti.layers[1], opts)
	restored := loadImageAsOne(t, ti, PrefetchOff, top, parent)
	t.Cleanup(func() { releaseAll(t, restored) })

	// Every layer's pages are contiguous, so that every background read is
	// full-size; none completes until the test lets them.
	most := 0
	for deadline := time.Now().Add(200 * time.Millisecond); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		most = max(most, top.inflightNow()+parent.inflightNow())
	}
	if most != parallel {
		t.Errorf("%d background reads of the image's two layers in flight at once, want the %d that the store serves at once", most, parallel)
	}
	top.finish()
	parent.finish()
	waitLoaded(t, restored)
	checkSameContents(t, restored, tf.f, tf.fr)
}

// TestAsyncLoadTwoFaultsAtOnce checks that two pages awaited at once, as two
// of a restored application's threads fault on as it resumes, are both read
// at once, while background reads fill every op that they may. Before, the
// background reads left one op free, and the second awaited read waited for a
// background read to complete.
func TestAsyncLoadTwoFaultsAtOnce(t *testing.T) {
	const size = 16 << 20
	fr, gens, img := loaderTestImage(t, size)
	r := newTestPagesFile(t, img.pages, testPagesFileOpts{
		maxReadBytes:  256 << 10,
		maxParallel:   4,
		channels:      4,
		bandwidth:     64 << 20,
		latency:       time.Millisecond,
		parallelReads: 3,
		manual:        true,
	})
	r.useClock()
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })

	r.waitPending()
	faultAt := time.Duration(r.nanotime())
	a := memmap.FileRange{fr.End - hostarch.PageSize, fr.End}
	b := memmap.FileRange{fr.End - size/2, fr.End - size/2 + hostarch.PageSize}
	doneA, doneB := awaitAsync(restored, a), awaitAsync(restored, b)
	waitForWaiters(t, l.apfl, 2)
	for _, awaited := range []memmap.FileRange{a, b} {
		off := int64(awaited.Start - fr.Start)
		if rd := r.waitSubmitted(off); rd.submitted != faultAt {
			t.Errorf("awaited read of %v submitted at %v, want at once, at the faults' %v", awaited, rd.submitted, faultAt)
		}
	}
	r.finish()
	for _, done := range []<-chan error{doneA, doneB} {
		if err := receive(t, done, "an awaited page"); err != nil {
			t.Fatalf("MapInternal: %v", err)
		}
	}
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	gens.checkPages(t, restored, fr)
}

// TestAsyncImageLoadHotSetFirst checks that the hot set of an image is read
// before the other pages that no one waits for, whichever layer holds it,
// which load at half of the budget meanwhile: with a working set in the
// parent layer alone, scattered so that its reads are short, the parent reads
// the set before its other pages, and the top layer's pages hold half of the
// budget, not all of it, nor none. Before, each layer's loader read its own
// pages from the start, at a budget of its own, the working set only once its
// first reads had completed.
func TestAsyncImageLoadHotSetFirst(t *testing.T) {
	const (
		n        = 4096
		parallel = 4
		readSize = 256 << 10
	)
	tf, ti := twoLayerImage(t, n, func(i uint64) bool { return i < n/2 })
	// The working set: 12 pages of the parent's, 512 KiB apart, more than the
	// parent's reads that may be in flight at once, each a short read.
	setOff := uint64(n/2) * page
	var set []memmap.FileRange
	for i := uint64(0); i < 12; i++ {
		start := tf.fr.Start + setOff + i*(512<<10)
		set = append(set, memmap.FileRange{Start: start, End: start + page})
	}
	ti.img.Proto = proto.Clone(ti.img.Proto).(*pgallocpb.ImageProto)
	ti.img.Proto.WorkingSet = workingSetOf(64*kib, set...)
	opts := testPagesFileOpts{
		maxReadBytes:  readSize,
		maxRanges:     64,
		maxParallel:   8,
		channels:      8,
		bandwidth:     64 << 20,
		latency:       time.Millisecond,
		parallelReads: parallel,
		manual:        true,
	}
	top := newTestPagesFile(t, ti.layers[0], opts)
	parent := newTestPagesFile(t, ti.layers[1], opts)
	restored := loadImageAsOne(t, ti, PrefetchAuto, top, parent)
	t.Cleanup(func() { releaseAll(t, restored) })

	// The parent's pages file holds every page of the image it was saved as,
	// in MemoryFile order.
	inSet := func(rd testRead) bool {
		for _, fr := range set {
			off := fr.Start - tf.fr.Start
			if uint64(rd.off) < off+fr.Length() && off < uint64(rd.off)+rd.len {
				return true
			}
		}
		return false
	}
	// Until the test lets reads complete, the parent's background reads read
	// the set, and the top layer's pages hold at most half of the budget's 4
	// full-size reads.
	var hot, other int
	for deadline := time.Now().Add(200 * time.Millisecond); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		hot, other = 0, len(top.readsSnapshot())
		for _, rd := range parent.readsSnapshot() {
			if inSet(rd) {
				hot++
			} else {
				other++
			}
		}
	}
	if hot == 0 {
		t.Errorf("no read of the working set in flight")
	}
	if other == 0 || other > parallel/2 {
		t.Errorf("%d full-size reads of other pages in flight while the working set has reads left, want some, at most %d, half of the budget", other, parallel/2)
	}
	top.finish()
	parent.finish()
	waitLoaded(t, restored)
	checkSameContents(t, restored, tf.f, tf.fr)
	var lastSet, firstOther uint64
	firstOther = ^uint64(0)
	for _, rd := range parent.readsSnapshot() {
		if inSet(rd) {
			lastSet = max(lastSet, rd.seq)
		} else {
			firstOther = min(firstOther, rd.seq)
		}
	}
	if lastSet > firstOther {
		t.Errorf("the parent read a page outside its working set before the last of the set's: want the set first")
	}
}

// TestAsyncImageLoadHoldSweep checks that a load that holds the sweep
// (AsyncPagesFileLoadOpts.HoldSweep) reads the image's hot set and the pages
// awaited, and no other page, until it is unthrottled, then every page: a
// background restore so holds the reads of the whole image until its kernel is
// restored. Before, the sweep read every page from the start, and took the
// CPUs of a node of a few that the creation of the sandbox's other containers
// and the kernel's restore waited for.
func TestAsyncImageLoadHoldSweep(t *testing.T) {
	const n = 4096
	tf, ti := twoLayerImage(t, n, func(i uint64) bool { return i < n/2 })
	// The working set: 12 pages of the parent's, 512 KiB apart, farther than
	// the store's bandwidth-delay product of 64 KB, so that its reads read
	// no page between them.
	setOff := uint64(n/2) * page
	var set []memmap.FileRange
	for i := uint64(0); i < 12; i++ {
		start := tf.fr.Start + setOff + i*(512<<10)
		set = append(set, memmap.FileRange{Start: start, End: start + page})
	}
	ti.img.Proto = proto.Clone(ti.img.Proto).(*pgallocpb.ImageProto)
	ti.img.Proto.WorkingSet = workingSetOf(64*kib, set...)
	opts := testPagesFileOpts{
		maxReadBytes:  256 << 10,
		maxRanges:     64,
		maxParallel:   8,
		channels:      8,
		bandwidth:     64 << 20,
		latency:       time.Millisecond,
		parallelReads: 4,
		timed:         true,
	}
	top := newTestPagesFile(t, ti.layers[0], opts)
	parent := newTestPagesFile(t, ti.layers[1], opts)
	restored, apfls := loadImageLayers(t, ti, PrefetchAuto, AsyncPagesFileLoadOpts{HoldSweep: true}, top, parent)
	t.Cleanup(func() { releaseAll(t, restored) })

	// The parent's pages file holds every page of the image it was saved as,
	// in MemoryFile order.
	inSet := func(rd testRead) bool {
		for _, fr := range set {
			off := fr.Start - tf.fr.Start
			if uint64(rd.off) < off+fr.Length() && off < uint64(rd.off)+rd.len {
				return true
			}
		}
		return false
	}
	// A page of the top layer, which a fault awaits meanwhile.
	awaited := memmap.FileRange{Start: tf.fr.Start + 7*page, End: tf.fr.Start + 8*page}
	if err := receive(t, awaitAsync(restored, awaited), "an awaited page"); err != nil {
		t.Fatalf("MapInternal: %v", err)
	}
	// Until the load is unthrottled, the parent reads the set alone, and the
	// top layer the awaited page alone, however long it waits.
	time.Sleep(200 * time.Millisecond)
	hot, other := 0, 0
	for _, rd := range parent.readsSnapshot() {
		if inSet(rd) {
			hot++
		} else {
			other++
		}
	}
	if hot == 0 || other != 0 {
		t.Errorf("the parent read %d times its working set and %d times other pages before the load was unthrottled, want some and none", hot, other)
	}
	other = 0
	for _, rd := range top.readsSnapshot() {
		if off := awaited.Start - tf.fr.Start; uint64(rd.off) >= off+page || off >= uint64(rd.off)+rd.len {
			other++
		}
	}
	if other != 0 {
		t.Errorf("the top layer read %d times other pages than the awaited one before the load was unthrottled, want none", other)
	}
	if !restored.IsAsyncLoading() {
		t.Errorf("loading ended before the load was unthrottled, with pages left to read")
	}
	for _, apfl := range apfls {
		apfl.Unthrottle()
	}
	waitLoaded(t, restored)
	checkSameContents(t, restored, tf.f, tf.fr)
}

// TestAsyncLoadHotReadsLoadBetween checks that a read of the hot set that
// reaches the set's next range through a gap short enough loads the pages of
// the layer in between, rather than reading them through as a gap and
// dropping them, to read them again later. Before, the hot set's reads
// dropped them.
func TestAsyncLoadHotReadsLoadBetween(t *testing.T) {
	const n = 4096
	tf, ti := twoLayerImage(t, n, func(i uint64) bool { return i < n/2 })
	// The working set: ranges of 64 KiB of the parent's pages, 512 KiB apart,
	// closer than the store's bandwidth-delay product of 1.6 MB.
	setOff := uint64(n/2) * page
	var set []memmap.FileRange
	for off := setOff; off+64*kib <= uint64(n)*page; off += 512 << 10 {
		set = append(set, memmap.FileRange{Start: tf.fr.Start + off, End: tf.fr.Start + off + 64*kib})
	}
	ti.img.Proto = proto.Clone(ti.img.Proto).(*pgallocpb.ImageProto)
	ti.img.Proto.WorkingSet = workingSetOf(64*kib, set...)
	opts := testPagesFileOpts{
		maxReadBytes: 4 << 20,
		maxRanges:    1024,
		maxParallel:  4,
		channels:     4,
		bandwidth:    160_000_000,
		latency:      10 * time.Millisecond,
		timed:        true,
	}
	top := newTestPagesFile(t, ti.layers[0], opts)
	parent := &registeringPagesFile{testPagesFile: newTestPagesFile(t, ti.layers[1], opts)}
	restored := loadImageAsOne(t, ti, PrefetchAuto, top, parent)
	t.Cleanup(func() { releaseAll(t, restored) })
	waitLoaded(t, restored)
	checkSameContents(t, restored, tf.f, tf.fr)

	parent.mu.Lock()
	discarded := parent.discarded
	parent.mu.Unlock()
	var read uint64
	for _, rd := range parent.readsSnapshot() {
		read += rd.len
	}
	t.Logf("the parent's %d bytes read in %d reads, %d bytes of them dropped", read, len(parent.readsSnapshot()), discarded)
	// The sweep may read through a range of the set that its read loaded,
	// once, but no read drops the pages between them.
	if limit := uint64(len(set)) * 64 * kib; discarded > limit {
		t.Errorf("dropped %d bytes of the parent's pages, more than the %d bytes of its working set that the sweep may read through", discarded, limit)
	}
}

// TestAsyncLoadGapBound checks that background reads read through no gap
// between pages longer than the pages file's bandwidth-delay product, before
// or after the first read completes, from a store whose reads say their times
// to a first byte and to transfer: from a store transferring 160 MB/s per read
// after 10 ms, gaps of 4 MiB are not read through. Before, the reads issued
// before a read quicker than a full-size one had completed read through gaps
// as long as a full-size read.
func TestAsyncLoadGapBound(t *testing.T) {
	// The parent layer holds runs of 512 KiB, 4 MiB apart in its pages file:
	// the delta wrote the pages between them.
	const run, gap, runs = 128, 1024, 12
	tf, ti := twoLayerImage(t, runs*(run+gap), func(i uint64) bool { return i%(run+gap) >= run })
	opts := testPagesFileOpts{
		maxReadBytes: 16 << 20,
		maxRanges:    4096,
		maxParallel:  8,
		channels:     8,
		bandwidth:    160_000_000,
		latency:      10 * time.Millisecond,
		timed:        true,
	}
	top := newTestPagesFile(t, ti.layers[0], opts)
	parent := &registeringPagesFile{testPagesFile: newTestPagesFile(t, ti.layers[1], opts)}
	restored := loadTestImage(t, ti, top, parent)
	t.Cleanup(func() { releaseAll(t, restored) })
	waitLoaded(t, restored)
	checkSameContents(t, restored, tf.f, tf.fr)

	parent.mu.Lock()
	discarded := parent.discarded
	parent.mu.Unlock()
	reads := parent.readsSnapshot()
	t.Logf("the parent's pages read in %d reads, %d bytes of gaps read through", len(reads), discarded)
	if discarded != 0 {
		t.Errorf("read through %d bytes of gaps of 4 MiB between pages, want none past the store's bandwidth-delay product of 1.6 MB", discarded)
	}
}

// TestAsyncImageLoadHotLayerFails checks that a layer whose loading fails
// before it has read its part of the hot set does not hold the other layers'
// pages back: they load as without the set.
func TestAsyncImageLoadHotLayerFails(t *testing.T) {
	const n = 4096
	tf, ti := twoLayerImage(t, n, func(i uint64) bool { return i < n/2 })
	// The working set: 8 MiB of the parent's pages, more than the reads that
	// the store serves at once, the parent's first read of which fails.
	setOff := uint64(n/2) * page
	set := memmap.FileRange{Start: tf.fr.Start + setOff, End: tf.fr.Start + setOff + 8<<20}
	ti.img.Proto = proto.Clone(ti.img.Proto).(*pgallocpb.ImageProto)
	ti.img.Proto.WorkingSet = workingSetOf(64*kib, set)
	opts := testPagesFileOpts{
		maxReadBytes:  256 << 10,
		maxRanges:     64,
		maxParallel:   8,
		channels:      8,
		bandwidth:     64 << 20,
		latency:       time.Millisecond,
		parallelReads: 4,
	}
	top := newTestPagesFile(t, ti.layers[0], opts)
	parent := newTestPagesFile(t, ti.layers[1], opts)
	parent.failAt(int64(setOff))
	restored := loadImageAsOne(t, ti, PrefetchAuto, top, parent)
	t.Cleanup(func() { releaseAll(t, restored) })

	topPages := memmap.FileRange{Start: tf.fr.Start, End: tf.fr.Start + setOff}
	for deadline := time.Now().Add(testWaitTimeout); !restored.IsLoaded(topPages); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the top layer's pages did not load within %v of the parent's failure", testWaitTimeout)
		}
	}
}
