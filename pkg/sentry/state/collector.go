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
	"runtime/metrics"
	"time"

	"gvisor.dev/gvisor/pkg/log"
)

// A live save keeps the Go collector out of its pause.
//
// A collection that runs while a live save's tasks are paused lengthens the
// pause: its mark workers take processors from the save's own goroutine,
// which, in a sandbox held to a few CPUs (as many processors as CPUs), waits
// for one while a mark worker and the save's background work (the
// copy-on-write copier, the memory files' concurrent save) hold the others;
// and what the save allocates meanwhile assists the marking. A sandbox's first
// live save starts one in the pause as a rule: its heap is near the goal that
// its last collection set, and the save point's own allocations cross it.
//
// So a live save collects as it starts, while its tasks run, which leaves its
// pause a heap far from the goal; and a copy-on-write one turns the collector
// off from its pause to its resume, which no collection can then start in but
// for the memory limit (pausedCollectorHeapAllowance). A live save without
// copy-on-write leaves the collector on: it writes the sandbox's memory in its
// pause, allocating in proportion to it, hundreds of megabytes for a sandbox
// of a few gigabytes, which the Sentry would otherwise hold until the save
// ends.

// pausedCollectorHeapAllowance is how many bytes the Go runtime's memory may
// grow by during a copy-on-write save's pause, the collector off, before the
// memory limit makes it collect all the same: far more than such a pause
// allocates. A variable for tests.
var pausedCollectorHeapAllowance int64 = 64 << 20

// gcCyclesMetric counts the Go collector's completed cycles.
const gcCyclesMetric = "/gc/cycles/total:gc-cycles"

// totalMemoryMetric is all the memory that the Go runtime maps.
const totalMemoryMetric = "/memory/classes/total:bytes"

// readUint64Metrics returns the values of the uint64 runtime metrics names.
func readUint64Metrics(names ...string) []uint64 {
	samples := make([]metrics.Sample, len(names))
	for i, name := range names {
		samples[i].Name = name
	}
	metrics.Read(samples)
	values := make([]uint64, len(names))
	for i, s := range samples {
		if s.Value.Kind() == metrics.KindUint64 {
			values[i] = s.Value.Uint64()
		}
	}
	return values
}

// collectBeforeLiveSave collects the garbage of the sandbox as a live save
// starts, its tasks running, so that its pause starts with a heap that the
// collection's goal leaves room for.
func collectBeforeLiveSave() {
	start := time.Now()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	runtime.GC()
	runtime.ReadMemStats(&after)
	log.Infof("Collected before the save, tasks running, in %v, the world stopped for %v of it: heap in use %d -> %d bytes", time.Since(start), time.Duration(after.PauseTotalNs-before.PauseTotalNs), before.HeapAlloc, after.HeapAlloc)
}

// pausedCollector is the Go collector turned off for a live save's pause.
type pausedCollector struct {
	gcPercent   int
	memoryLimit int64
	cycles      uint64
}

// pauseCollector turns the collector off until release, the memory limit
// lowered to the runtime's memory now plus pausedCollectorHeapAllowance unless
// it is lower already.
func pauseCollector() *pausedCollector {
	m := readUint64Metrics(gcCyclesMetric, totalMemoryMetric)
	c := &pausedCollector{cycles: m[0]}
	c.memoryLimit = debug.SetMemoryLimit(-1)
	if limit := int64(m[1]) + pausedCollectorHeapAllowance; limit < c.memoryLimit {
		debug.SetMemoryLimit(limit)
	}
	c.gcPercent = debug.SetGCPercent(-1)
	return c
}

// release turns the collector back on as it was before pauseCollector, and
// returns the number of collections that ended since: those under way as the
// pause started, and those that the memory limit made.
func (c *pausedCollector) release() uint64 {
	debug.SetGCPercent(c.gcPercent)
	debug.SetMemoryLimit(c.memoryLimit)
	return readUint64Metrics(gcCyclesMetric)[0] - c.cycles
}
