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
	"time"
)

// A pages file served in order, such as a disk, serves an awaited read only
// once it has served the background reads in flight before it. The background
// reads' budget bounds that wait, but a restored application faults on one
// page after another, hundreds of times until it first answers, and each fault
// pays it: restoring 1.2 GiB from a disk of 430 MB/s, 660 faults waited 2.2 ms
// each for 30 KiB, which the disk alone reads in 0.4 ms.
//
// On such a pages file, background reads therefore yield to awaited ones, as an
// I/O scheduler's idle class does: while an awaited read is in flight, and for
// aplYieldFor after one completes, since the application likely faults again,
// background reads start only one at a time, one for every aplYieldReads
// awaited reads, so that loading goes on. The awaited reads read ahead
// (aplReadAhead), as the kernel does for the faults of a mapped file.
//
// An application that touches most of its memory is served better by loading
// everything soon, in order, than by its faults, and which kind one is only
// shows as it runs. Yielding ends for good once it took aplYieldShare times the
// time that the pages file needs for what is left to load: as in the ski-rental
// problem, an application is then delayed by at most as long as it would have
// waited for everything to load at once.
const (
	aplYieldFor   = 2 * time.Millisecond
	aplYieldReads = 4
	aplYieldShare = 1.0
	aplReadAhead  = 128 << 10
)

// aplNewTimer returns the timer that ends a yield, replaced by tests.
var aplNewTimer = time.NewTimer

// aplYield says whether background reads yield to awaited ones.
//
// aplYield is exclusive to the async page loader goroutine.
type aplYield struct {
	// until is when background reads no longer yield unless an awaited read
	// is in flight, in aplNanotime() nanoseconds.
	until int64

	// reads is the number of awaited reads completed since a background read
	// last started.
	reads int

	// last is when an awaited read last completed, and spent how long
	// background reads have yielded.
	last  int64
	spent time.Duration

	// over is true once background reads no longer yield.
	over bool

	// heldBack is true if a background read was not started because it
	// yielded, since the loader last looked for reads to start.
	heldBack bool
}

// awaitedReadCompleted records the completion at now of an awaited read issued
// at issued. left is how long the pages file needs for what is left to load,
// or 0 if that is not known.
func (y *aplYield) awaitedReadCompleted(now, issued int64, left time.Duration) {
	y.spent += time.Duration(min(now-y.last, now-issued+aplYieldFor.Nanoseconds()))
	y.last = now
	y.until = now + aplYieldFor.Nanoseconds()
	y.reads++
	if left != 0 && y.spent.Seconds() >= aplYieldShare*left.Seconds() {
		y.over = true
	}
}

// yields returns true if background reads yield to awaited reads, on a pages
// file served in order.
//
// Preconditions: apfl.canEnqueue() == true.
func (apfl *AsyncPagesFileLoad) yields() bool {
	return !apfl.yield.over && apfl.servedInOrder() && (apfl.awaitedInflight != 0 || aplNanotime() < apfl.yield.until)
}

// servedInOrder returns true if apfl's pages file serves reads one after
// another, as far as is known.
func (apfl *AsyncPagesFileLoad) servedInOrder() bool {
	return apfl.bgBudget.parallelReads == 0 && !apfl.bgBudget.parallel
}

// timeLeft returns how long the pages file needs to deliver what is left to
// load, or 0 if its bandwidth is not known.
func (b *aplBackgroundBudget) timeLeft() time.Duration {
	bandwidth := b.maxBandwidth
	if b.latencyKnown && b.minLatency > 0 {
		bandwidth = max(bandwidth, float64(b.minBytes)/b.minLatency.Seconds())
	}
	if bandwidth == 0 {
		return 0
	}
	return time.Duration(float64(b.unloaded) / bandwidth * float64(time.Second))
}

// awaitYield waits until background reads no longer yield, or something else
// is to be done. No read is in flight, so nothing else would end the wait.
func (apfl *AsyncPagesFileLoad) awaitYield() {
	timer := aplNewTimer(time.Duration(apfl.yield.until - aplNanotime()))
	defer timer.Stop()
	select {
	case <-timer.C:
		apfl.yield.until = 0
	case <-apfl.wake:
	case <-apfl.failC:
	}
}
