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
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"gvisor.dev/gvisor/pkg/sentry/memmap"
	pgallocpb "gvisor.dev/gvisor/pkg/sentry/pgalloc/pgalloc_metadata_go_proto"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
)

// startHeldLoad starts loading an image of size bytes, whose working set is
// set, relative to the image's start, from an object store that completes its
// reads as the test advances its clock, with a hold.
func startHeldLoad(t *testing.T, size uint64, set ...memmap.FileRange) (*LoadHold, *testPagesFile, *MemoryFile, memmap.FileRange, *testLoad, func()) {
	t.Helper()
	fr, gens, img := loaderTestImage(t, size)
	if len(set) != 0 {
		var abs []memmap.FileRange
		for _, s := range set {
			abs = append(abs, memmap.FileRange{Start: fr.Start + s.Start, End: fr.Start + s.End})
		}
		img.img.Proto = proto.Clone(img.img.Proto).(*pgallocpb.ImageProto)
		img.img.Proto.WorkingSet = workingSetOf(64*kib, abs...)
	}
	opts := testParallelObjectStore
	opts.manual = true
	r := newTestPagesFile(t, img.pages, opts)
	r.useClock()
	hold := NewLoadHold()
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoadWithOpts(t, img, r, PrefetchAuto, AsyncPagesFileLoadOpts{Hold: hold}, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	return hold, r, restored, fr, l, func() {
		t.Helper()
		r.finish()
		if err := l.wait(t); err != nil {
			t.Fatalf("async page loading failed: %v", err)
		}
		gens.checkPages(t, restored, fr)
	}
}

// pendingReads returns the reads in flight.
func pendingReads(r *testPagesFile) []testRead {
	now := time.Duration(r.nanotime())
	var pending []testRead
	for _, rd := range r.readsSnapshot() {
		if rd.completed > now {
			pending = append(pending, rd)
		}
	}
	return pending
}

// TestLoadHold checks that a held load reads the working set before any other
// page, that it then reads one read at a time, and that it reads as many as it
// otherwise would once the hold ends.
func TestLoadHold(t *testing.T) {
	const size = 128 << 20
	set := []memmap.FileRange{
		{Start: 20 << 20, End: 22 << 20},
		{Start: 40 << 20, End: 41 << 20},
	}
	hold, r, _, _, _, finish := startHeldLoad(t, size, set...)
	inSet := func(rd testRead) bool {
		for _, s := range set {
			if uint64(rd.off) >= s.Start && uint64(rd.off)+rd.len <= s.End {
				return true
			}
		}
		return false
	}
	var setBytes uint64
	for setBytes < 3<<20 {
		rd := *r.advanceToNext()
		if !inSet(rd) {
			t.Fatalf("read %d bytes at %#x after %d bytes of the working set, want the whole set first", rd.len, rd.off, setBytes)
		}
		setBytes += rd.len
	}
	for i := 0; i < 8; i++ {
		r.waitPending()
		if n := len(pendingReads(r)); n != 1 {
			t.Fatalf("%d reads in flight while the load is held, want 1", n)
		}
		r.advanceToNext()
	}
	hold.HoldFor(0)
	// The next completion lets the loader see that the hold ended.
	r.advanceToNext()
	r.waitInflight(4)
	finish()
}

// TestLoadHoldAgain checks that a hold that ended holds again when asked to,
// as the first resume of a sandbox restored paused asks.
func TestLoadHoldAgain(t *testing.T) {
	hold, r, _, _, _, finish := startHeldLoad(t, 128<<20, memmap.FileRange{Start: 0, End: 64 * kib})
	hold.HoldFor(0)
	r.advanceToNext()
	r.waitInflight(4)
	hold.HoldFor(time.Hour)
	// Let the reads in flight complete.
	r.waitPending()
	for n := len(pendingReads(r)); n > 0; n-- {
		r.advanceToNext()
	}
	for i := 0; i < 8; i++ {
		r.waitPending()
		if n := len(pendingReads(r)); n != 1 {
			t.Fatalf("%d reads in flight while the load is held again, want 1", n)
		}
		r.advanceToNext()
	}
	finish()
}

// TestLoadHoldAwaited checks that a held load serves an awaited page at once,
// and that the hold ends once the application awaited much outside the set.
func TestLoadHoldAwaited(t *testing.T) {
	const size = 96 << 20
	hold, r, restored, fr, l, finish := startHeldLoad(t, size, memmap.FileRange{Start: 0, End: 64 * kib})
	r.advanceToNext()
	r.waitPending()
	page := memmap.FileRange{Start: fr.End - checkpointimage.PageSize, End: fr.End}
	at := time.Duration(r.nanotime())
	done := awaitAsync(restored, page)
	waitForWaiters(t, l.apfl, 1)
	if rd := r.waitSubmitted(int64(page.Start - fr.Start)); rd.submitted != at {
		t.Errorf("awaited read submitted at %v, want at once, at %v", rd.submitted, at)
	}
	if !hold.held() {
		t.Errorf("one awaited page ended the hold")
	}
	many := memmap.FileRange{Start: fr.Start + 32<<20, End: fr.Start + 80<<20}
	doneMany := awaitAsync(restored, many)
	for hold.held() {
		r.advanceToNext()
	}
	hold.HoldFor(time.Hour)
	if hold.held() {
		t.Errorf("the hold started again after awaited reads ended it")
	}
	finish()
	for _, ch := range []<-chan error{done, doneMany} {
		if err := receive(t, ch, "awaited pages"); err != nil {
			t.Errorf("MapInternal: %v", err)
		}
	}
}

// TestLoadHoldWithoutWorkingSet checks that an image without a working set
// loads as it does without a hold.
func TestLoadHoldWithoutWorkingSet(t *testing.T) {
	hold, r, _, _, _, finish := startHeldLoad(t, 64<<20)
	if hold.held() {
		t.Errorf("the load of an image without a working set is held")
	}
	r.advanceToNext()
	r.waitInflight(4)
	finish()
}
