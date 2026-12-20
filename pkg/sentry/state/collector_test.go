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

package state

import (
	"runtime"
	"runtime/debug"
	"testing"
)

// sink keeps the tests' allocations from being optimized away.
var sink []byte

// allocate allocates n bytes of garbage, a MiB at a time.
func allocate(n int) {
	for ; n > 0; n -= 1 << 20 {
		sink = make([]byte, 1<<20)
	}
	sink = nil
}

func gcCycles() uint64 {
	return readUint64Metrics(gcCyclesMetric)[0]
}

// TestPausedCollectorStartsNoCollection checks that no collection starts
// while the collector is paused, however far allocations go past the heap's
// goal within the allowance, and that the collector runs again, with its
// memory limit as it was, once released.
func TestPausedCollectorStartsNoCollection(t *testing.T) {
	defer func(a int64) { pausedCollectorHeapAllowance = a }(pausedCollectorHeapAllowance)
	pausedCollectorHeapAllowance = 256 << 20
	limit := debug.SetMemoryLimit(-1)
	runtime.GC()

	c := pauseCollector()
	// The test's heap is a few MiB: 64 MiB of garbage is many times its
	// goal, which starts collections unless the collector is off.
	allocate(64 << 20)
	if n := c.release(); n != 0 {
		t.Errorf("%d collections ended while the collector was paused, want none", n)
	}
	if got := debug.SetMemoryLimit(-1); got != limit {
		t.Errorf("memory limit %d after release, want %d", got, limit)
	}

	before := gcCycles()
	allocate(64 << 20)
	if gcCycles() == before {
		t.Errorf("no collection after release while 64 MiB of garbage was allocated")
	}
}

// TestPausedCollectorKeepsMemoryLimit checks that the memory limit still
// makes the collector run while it is paused, once the runtime's memory grows
// past the allowance.
func TestPausedCollectorKeepsMemoryLimit(t *testing.T) {
	defer func(a int64) { pausedCollectorHeapAllowance = a }(pausedCollectorHeapAllowance)
	pausedCollectorHeapAllowance = 32 << 20
	runtime.GC()

	c := pauseCollector()
	allocate(256 << 20)
	if n := c.release(); n == 0 {
		t.Errorf("no collection while 256 MiB of garbage was allocated with an allowance of 32 MiB")
	}
}

// TestCollectBeforeLiveSave checks that the collection before a live save
// runs a collection and frees the garbage before it.
func TestCollectBeforeLiveSave(t *testing.T) {
	sink = make([]byte, 64<<20)
	sink = nil
	before := gcCycles()
	var ms runtime.MemStats
	collectBeforeLiveSave()
	runtime.ReadMemStats(&ms)
	if gcCycles() == before {
		t.Errorf("no collection")
	}
	if ms.HeapAlloc >= 64<<20 {
		t.Errorf("heap in use %d bytes after the collection, want the 64 MiB of garbage freed", ms.HeapAlloc)
	}
}
