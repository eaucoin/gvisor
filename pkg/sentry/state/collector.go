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
// pause a heap far from the goal; and a copy-on-write one raises the goal from
// its pause to its resume (pausedCollectorHeapAllowance), which few saves then
// reach. One that saves hundreds of thousands of objects does, and collects a
// few times, as its heap grows by a factor each time: a fixed limit would make
// it collect again and again once reached, as what the save allocates is in
// use until it ends. A live save without copy-on-write leaves the goal as it
// is: it writes the sandbox's memory in its
// pause, allocating in proportion to it, hundreds of megabytes for a sandbox
// of a few gigabytes, which the Sentry would otherwise hold until the save
// ends.

// pausedCollectorHeapAllowance is how many bytes the heap may at least grow by
// from the last collection to its goal during a copy-on-write save's pause:
// far more than such a pause allocates, but for one that saves very many
// objects. A collection starts somewhat before the goal.
const pausedCollectorHeapAllowance = 128 << 20

// minHeap is the least live heap that the collector's goal is relative to.
const minHeap = 4 << 20

// gcCyclesMetric counts the Go collector's completed cycles.
const gcCyclesMetric = "/gc/cycles/total:gc-cycles"

// liveHeapMetric is the memory that the last collection found in use.
const liveHeapMetric = "/gc/heap/live:bytes"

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

// pausedCollector is the Go collector held back for a live save's pause.
type pausedCollector struct {
	gcPercent int
	cycles    uint64
}

// pausedGCPercent returns the percentage of a live heap of live bytes that the
// heap may grow by before it is collected during a pause, instead of
// gcPercent: as much, and pausedCollectorHeapAllowance at least.
func pausedGCPercent(gcPercent int, live uint64) int {
	live = max(live, minHeap)
	return max(gcPercent, int((100*pausedCollectorHeapAllowance+live-1)/live))
}

// pauseCollector raises the goal of the collector until release, unless the
// collector is off.
func pauseCollector() *pausedCollector {
	m := readUint64Metrics(gcCyclesMetric, liveHeapMetric)
	c := &pausedCollector{cycles: m[0], gcPercent: debug.SetGCPercent(-1)}
	if c.gcPercent >= 0 {
		debug.SetGCPercent(pausedGCPercent(c.gcPercent, m[1]))
	}
	return c
}

// release sets the collector's goal back to what it was before pauseCollector, and
// returns the number of collections that ended since.
func (c *pausedCollector) release() uint64 {
	debug.SetGCPercent(c.gcPercent)
	return readUint64Metrics(gcCyclesMetric)[0] - c.cycles
}
