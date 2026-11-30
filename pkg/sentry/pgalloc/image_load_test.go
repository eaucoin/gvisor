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
	f := newTestMemoryFile(t, testMemoryFileOpts{})
	img := NewAsyncImageLoad()
	opts := LoadOpts{Image: ti.img.Proto, WorkingSet: true, Prefetch: prefetch}
	for i, ar := range readers {
		done := make(chan struct{})
		// A load that fails fails the waits for its pages, which the tests
		// check.
		apfl, err := StartAsyncPagesFileLoad(ar, func(error) { close(done) }, nil, AsyncPagesFileLoadOpts{Image: img})
		if err != nil {
			t.Fatalf("StartAsyncPagesFileLoad: %v", err)
		}
		t.Cleanup(func() {
			if r, ok := ar.(*testPagesFile); ok {
				r.finish()
			}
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
	return f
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
// before any other page that no one waits for, whichever layer holds it: with
// a working set in the parent layer alone, its pages are read before either
// layer's other pages. Before, each layer's loader read its own pages from the
// start, the working set only once its first reads had completed.
func TestAsyncImageLoadHotSetFirst(t *testing.T) {
	const n = 4096
	tf, ti := twoLayerImage(t, n, func(i uint64) bool { return i < n/2 })
	// The working set: 1 MiB of the parent's pages, three quarters in.
	setOff := uint64(3*n/4) * page
	set := memmap.FileRange{Start: tf.fr.Start + setOff, End: tf.fr.Start + setOff + 1<<20}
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
	restored := loadImageAsOne(t, ti, PrefetchAuto, top, parent)
	t.Cleanup(func() { releaseAll(t, restored) })
	waitLoaded(t, restored)
	checkSameContents(t, restored, tf.f, tf.fr)

	// The parent's pages file holds every page of the image it was saved as,
	// in MemoryFile order.
	inSet := func(rd testRead) bool {
		return uint64(rd.off) < setOff+uint64(set.Length()) && setOff < uint64(rd.off)+rd.len
	}
	var lastSet, firstOther uint64
	firstOther = ^uint64(0)
	for _, rd := range parent.readsSnapshot() {
		if inSet(rd) {
			lastSet = max(lastSet, rd.seq)
		} else {
			firstOther = min(firstOther, rd.seq)
		}
	}
	for _, rd := range top.readsSnapshot() {
		firstOther = min(firstOther, rd.seq)
	}
	if lastSet == 0 {
		t.Fatalf("no read of the working set")
	}
	if lastSet > firstOther {
		t.Errorf("a read of a page outside the working set was submitted before the last read of the set, in the parent layer: want the set first")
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
