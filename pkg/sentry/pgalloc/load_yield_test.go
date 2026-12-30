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

	"gvisor.dev/gvisor/pkg/atomicbitops"
	"gvisor.dev/gvisor/pkg/sentry/memmap"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
)

// holdYields has yields end only by a wake until the returned function is
// called, as time stands still between a test's faults.
func holdYields(t *testing.T) func() {
	var let atomicbitops.Bool
	newTimer := aplNewTimer
	aplNewTimer = func(time.Duration) *time.Timer {
		if let.Load() {
			return time.NewTimer(0)
		}
		return time.NewTimer(time.Hour)
	}
	t.Cleanup(func() { aplNewTimer = newTimer })
	return func() { let.Store(true) }
}

// faultAt faults on the page at pages file offset off of fr, restored by l
// from r, and returns its read, once it completed, and how long it waited.
func faultAt(t *testing.T, r *testPagesFile, l *testLoad, f *MemoryFile, fr memmap.FileRange, off uint64) (testRead, time.Duration) {
	t.Helper()
	at := time.Duration(r.nanotime())
	done := awaitAsync(f, memmap.FileRange{fr.Start + off, fr.Start + off + checkpointimage.PageSize})
	waitForWaiters(t, l.apfl, 1)
	r.waitSubmitted(int64(off))
	for rd := r.advanceToNext(); rd.off != int64(off); rd = r.advanceToNext() {
	}
	if err := receive(t, done, "the awaited page"); err != nil {
		t.Fatalf("MapInternal: %v", err)
	}
	rd, _ := r.readAt(int64(off))
	return rd, rd.completed - at
}

// TestAsyncLoadYieldsToFaults checks that background reads from a disk yield
// to an application that faults on one page after another: one is in flight at
// a time, for every aplYieldReads faults, the other faults wait for their own
// reads alone, and each reads ahead.
func TestAsyncLoadYieldsToFaults(t *testing.T) {
	const (
		size   = 32 << 20
		stride = 256 << 10
		faults = 40
	)
	fr, gens, img := loaderTestImage(t, size)
	opts := testDisk
	opts.manual = true
	r := newTestPagesFile(t, img.pages, opts)
	r.useClock()
	let := holdYields(t)
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	for r.advanceToNext().completed < 20*time.Millisecond {
	}
	r.waitPending()

	// The first fault waits for the background reads in flight before it.
	faultAt(t, r, l, restored, fr, size-stride)
	before := len(r.readsSnapshot())
	own := opts.transferTime(aplReadAhead) + opts.latency
	behind := 0
	for i := uint64(2); i <= faults; i++ {
		rd, waited := faultAt(t, r, l, restored, fr, size-i*stride)
		if rd.len != aplReadAhead {
			t.Errorf("fault %d read %d bytes, want %d, reading ahead", i, rd.len, aplReadAhead)
		}
		if waited > own+time.Microsecond {
			behind++
		}
		if most := own + opts.transferTime(opts.maxReadBytes) + opts.latency; waited > most {
			t.Errorf("fault %d waited %v for its page, want at most %v", i, waited, most)
		}
	}
	background := len(r.readsSnapshot()) - before - (faults - 1)
	if most := faults/aplYieldReads + 1; background > most || behind > most {
		t.Errorf("%d background reads started during %d faults, and %d of these waited for one, want at most %d", background, faults, behind, most)
	}
	if background < faults/aplYieldReads-2 {
		t.Errorf("%d background reads started during %d faults, want about one for every %d", background, faults, aplYieldReads)
	}

	// Once the application faults no more, loading goes on by itself.
	let()
	faultAt(t, r, l, restored, fr, size-(faults+1)*stride)
	r.finish()
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	gens.checkPages(t, restored, fr)
	checkInvariants(t, restored)
}

// TestAsyncLoadYieldEnds checks that an application that faults without end
// makes loading take longer by aplYieldShare at most, and what the reads that
// its faults still wait behind take.
func TestAsyncLoadYieldEnds(t *testing.T) {
	const (
		size   = 32 << 20
		stride = 256 << 10
	)
	fr, gens, img := loaderTestImage(t, size)
	opts := testDisk
	opts.manual = true
	r := newTestPagesFile(t, img.pages, opts)
	r.useClock()
	holdYields(t)()
	restored := newTestMemoryFile(t, testMemoryFileOpts{})
	l := startLoad(t, img, r, restored)
	t.Cleanup(func() { releaseAll(t, restored) })
	r.waitPending()
	for off := uint64(size - stride); off > 0; off -= stride {
		if restored.IsLoaded(memmap.FileRange{fr.Start + off, fr.Start + off + checkpointimage.PageSize}) {
			break
		}
		if _, ok := r.readAt(int64(off)); ok {
			break
		}
		faultAt(t, r, l, restored, fr, off)
	}
	r.finish()
	if err := l.wait(t); err != nil {
		t.Fatalf("async page loading: %v", err)
	}
	took, want := r.lastCompletion(), time.Duration(float64(opts.transferTime(size))*(1+aplYieldShare+0.1))
	t.Logf("loading took %v", took)
	if took > want {
		t.Errorf("loading took %v while the application faulted, want at most %v", took, want)
	}
	gens.checkPages(t, restored, fr)
	checkInvariants(t, restored)
}
