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
	"runtime"
	"runtime/metrics"
	"sync/atomic"
	"time"

	"gvisor.dev/gvisor/pkg/gohacks"
	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/sync"
)

// A measurement build's trace of a save: where the time of a save's pause,
// and of what follows it, goes. Recording starts with CoWTraceStart and ends
// with CoWTraceDump, which logs every event with its wall time.

type cowTraceEvent struct {
	ns      int64
	name    string
	a, b, c int64
}

const cowTraceMax = 100000

var (
	cowTraceOn     atomic.Bool
	cowTraceResume atomic.Int64 // nanotime of the last resume, 0 if none
	cowTraceGen    atomic.Uint64

	cowTraceMu       sync.Mutex
	cowTraceEvents   []cowTraceEvent
	cowTraceDropped  int
	cowTraceWall     time.Time
	cowTraceNs       int64
	cowTraceMetrics0 []metrics.Sample
)

var cowTraceMetricNames = []string{
	"/sched/latencies:seconds",
	"/sync/mutex/wait/total:seconds",
	"/gc/cycles/total:gc-cycles",
	"/cpu/classes/gc/total:cpu-seconds",
	"/cpu/classes/user:cpu-seconds",
	"/cpu/classes/idle:cpu-seconds",
}

func cowTraceReadMetrics() []metrics.Sample {
	s := make([]metrics.Sample, len(cowTraceMetricNames))
	for i, n := range cowTraceMetricNames {
		s[i].Name = n
	}
	metrics.Read(s)
	return s
}

// cowTraceDumping is held while a dump waits to be logged.
var cowTraceDumping sync.WaitGroup

// CoWTraceStart starts recording a save's trace.
func CoWTraceStart() {
	cowTraceDumping.Wait()
	cowTraceMu.Lock()
	defer cowTraceMu.Unlock()
	cowTraceEvents = cowTraceEvents[:0]
	cowTraceDropped = 0
	cowTraceWall = time.Now()
	cowTraceNs = gohacks.Nanotime()
	cowTraceResume.Store(0)
	cowTraceMetrics0 = cowTraceReadMetrics()
	cowTraceOn.Store(true)
}

// CoWTraceNow returns the trace's clock.
func CoWTraceNow() int64 {
	return gohacks.Nanotime()
}

// CoWTraceOn returns true while a trace records.
func CoWTraceOn() bool {
	return cowTraceOn.Load()
}

// CoWTraceGen returns the number of resumes traced so far.
func CoWTraceGen() uint64 {
	return cowTraceGen.Load()
}

// CoWTraceSinceResume returns how long ago the traced save resumed its tasks,
// or a negative duration if it has not.
func CoWTraceSinceResume() time.Duration {
	r := cowTraceResume.Load()
	if r == 0 {
		return -1
	}
	return time.Duration(gohacks.Nanotime() - r)
}

// CoWTraceResumed records that the traced save resumed its tasks.
func CoWTraceResumed() {
	if !cowTraceOn.Load() {
		return
	}
	cowTraceResume.Store(gohacks.Nanotime())
	cowTraceGen.Add(1)
	CoWTrace("resumed", 0, 0, 0)
}

// CoWTrace records an event.
func CoWTrace(name string, a, b, c int64) {
	if !cowTraceOn.Load() {
		return
	}
	ns := gohacks.Nanotime()
	cowTraceMu.Lock()
	if len(cowTraceEvents) < cowTraceMax {
		cowTraceEvents = append(cowTraceEvents, cowTraceEvent{ns, name, a, b, c})
	} else {
		cowTraceDropped++
	}
	cowTraceMu.Unlock()
}

// CoWTraceAt records an event that happened at nanotime ns.
func CoWTraceAt(ns int64, name string, a, b, c int64) {
	if !cowTraceOn.Load() {
		return
	}
	cowTraceMu.Lock()
	if len(cowTraceEvents) < cowTraceMax {
		cowTraceEvents = append(cowTraceEvents, cowTraceEvent{ns, name, a, b, c})
	} else {
		cowTraceDropped++
	}
	cowTraceMu.Unlock()
}

// cowTraceAfterResume is how long a trace records after its save resumed
// the tasks, at least.
const cowTraceAfterResume = 150 * time.Millisecond

// CoWTraceDump ends the trace, cowTraceAfterResume after the save resumed its
// tasks at the earliest, and logs it.
func CoWTraceDump() {
	if !cowTraceOn.Load() {
		return
	}
	cowTraceDumping.Add(1)
	go func() {
		defer cowTraceDumping.Done()
		if since := CoWTraceSinceResume(); since >= 0 && since < cowTraceAfterResume {
			time.Sleep(cowTraceAfterResume - since)
		}
		cowTraceDump()
	}()
}

func cowTraceDump() {
	if !cowTraceOn.Swap(false) {
		return
	}
	end := gohacks.Nanotime()
	m1 := cowTraceReadMetrics()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	cowTraceMu.Lock()
	defer cowTraceMu.Unlock()
	wallOf := func(ns int64) time.Time { return cowTraceWall.Add(time.Duration(ns - cowTraceNs)) }
	// Go's stop-the-world pauses within the trace.
	startWall, endWall := cowTraceWall, wallOf(end)
	for i := 0; i < len(ms.PauseEnd); i++ {
		pe := time.Unix(0, int64(ms.PauseEnd[i]))
		if ms.PauseEnd[i] == 0 || pe.Before(startWall) || pe.After(endWall) {
			continue
		}
		pns := int64(ms.PauseNs[i])
		log.Infof("cowtrace %d %.3f gc-stw-end %d 0 0", pe.UnixMicro(), float64(pe.Sub(startWall))/1e6, pns)
	}
	for _, e := range cowTraceEvents {
		w := wallOf(e.ns)
		log.Infof("cowtrace %d %.3f %s %d %d %d", w.UnixMicro(), float64(e.ns-cowTraceNs)/1e6, e.name, e.a, e.b, e.c)
	}
	for i := range m1 {
		m0 := cowTraceMetrics0[i]
		switch m1[i].Value.Kind() {
		case metrics.KindUint64:
			log.Infof("cowtrace-metric %s %d", m1[i].Name, m1[i].Value.Uint64()-m0.Value.Uint64())
		case metrics.KindFloat64:
			log.Infof("cowtrace-metric %s %.6f", m1[i].Name, m1[i].Value.Float64()-m0.Value.Float64())
		case metrics.KindFloat64Histogram:
			h1, h0 := m1[i].Value.Float64Histogram(), m0.Value.Float64Histogram()
			// Counts per bucket over the trace, for buckets at or above 100us.
			var total uint64
			for j := range h1.Counts {
				total += h1.Counts[j] - h0.Counts[j]
			}
			line := ""
			for j := range h1.Counts {
				n := h1.Counts[j] - h0.Counts[j]
				if n == 0 || h1.Buckets[j] < 100e-6 {
					continue
				}
				line += " " + time.Duration(h1.Buckets[j]*1e9).String() + ":" + itoa(n)
			}
			log.Infof("cowtrace-metric %s total %d;%s", m1[i].Name, total, line)
		}
	}
	log.Infof("cowtrace-end %d events, %d dropped, GOMAXPROCS %d, NumCPU %d", len(cowTraceEvents), cowTraceDropped, runtime.GOMAXPROCS(0), runtime.NumCPU())
}

func itoa(n uint64) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
