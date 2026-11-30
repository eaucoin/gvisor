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
	"fmt"

	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
)

// AsyncImageLoad is the loading of the pages files of an image's layers,
// whose async page loaders read from one store: one plan of the reads that no
// one waits for and one budget of them in flight, over every layer.
//
// Each layer's loader keeps its own reads, its own reader and its own reads
// that pages are awaited for, since a page is in one layer's pages file. What
// the layers share is what they share at the store. Their background reads
// reach it through one client, so the budget (aplBackgroundBudget) bounds the
// bytes of every layer's background reads in flight, and measures the store
// by every layer's reads, rather than each layer bounding its own and taking
// another's load for queueing: a chain of layers kept up to a floor of reads
// in flight per layer, and the reads of the state file, which the restore of
// the kernel waits for, queued behind them all. And the reads that no one
// waits for follow one plan across the layers: the image's hot set first, its
// working set or, without one, the top layer's pages, which the last save
// wrote, each layer's part in its pages file's order, while the other pages
// load at half of the budget (see mayStartBackgroundRead), then the other
// pages at all of it (see asyncMemoryFileLoads.planHotSet).
//
// A loader that the budget or the plan holds back, with pages to read, is
// woken as another layer's completions make room or the hot set's last reads
// are issued.
type AsyncImageLoad struct {
	mu apliMutex

	// loads are the loaders of the image's layers. loads is protected by mu.
	loads []*AsyncPagesFileLoad

	// started is true once a loader started loading, which starts budget.
	// started is protected by mu.
	started bool

	// budget bounds bgInflight, the bytes of background reads in flight
	// across the layers, sweepInflight of them those of reads of pages not in
	// the hot set. awaitedInflight is the number of awaited reads in flight
	// across the layers. unloaded is the number of bytes left to load across
	// them, the sum of their loaders' imgUnloaded. These fields are protected
	// by mu.
	budget          aplBackgroundBudget
	bgInflight      uint64
	sweepInflight   uint64
	awaitedInflight int
	unloaded        uint64

	// hot is the number of the layers' MemoryFile loads whose part of the hot
	// set has reads left to issue (asyncMemoryFileLoad.hot): until it is 0,
	// reads of the other pages hold at most half of the budget. hot is
	// protected by mu.
	hot int
}

// NewAsyncImageLoad returns the loading of an image's pages files, which the
// loader of each of its layers joins (AsyncPagesFileLoadOpts.Image).
func NewAsyncImageLoad() *AsyncImageLoad {
	return &AsyncImageLoad{}
}

// join adds apfl to the loaders of img.
func (img *AsyncImageLoad) join(apfl *AsyncPagesFileLoad) {
	img.mu.Lock()
	defer img.mu.Unlock()
	img.loads = append(img.loads, apfl)
}

// start starts img's budget at now, unless a loader started it first, for
// reads of readBytes, with at most maxBytes in flight, from a store that
// serves parallelReads reads at once (see aplBackgroundBudget.init). The
// loaders of an image's layers read from one gofer with the same limits.
func (img *AsyncImageLoad) start(now int64, readBytes, maxBytes, parallelReads uint64) {
	img.mu.Lock()
	defer img.mu.Unlock()
	if img.started {
		return
	}
	img.started = true
	img.budget.init(now, readBytes, maxBytes, parallelReads)
}

// mayStartBackgroundRead returns true if apfl may start a background read of
// readBytes more, of the hot set if hot is true: if the image's budget has
// room for it, or no background read of any layer is in flight; and, for a
// read of other pages while the hot set has reads left to issue, if reads of
// other pages hold at most half of the budget with it, or none is in flight.
// The hot set's reads go first, wherever its pages are, and the other pages
// load at half the budget meanwhile, rather than not at all: a hot set
// scattered across a layer is read a read per range or so, each taking the
// store's latency, at a rate bound by the reads in flight more than the
// store's bandwidth. Otherwise apfl is held until another layer's completions
// make room, or the hot set's last reads are issued.
func (img *AsyncImageLoad) mayStartBackgroundRead(apfl *AsyncPagesFileLoad, readBytes uint64, hot bool) bool {
	img.mu.Lock()
	defer img.mu.Unlock()
	if img.bgInflight != 0 && img.bgInflight+readBytes > img.budget.bytes {
		apfl.imgHeld = true
		return false
	}
	if !hot && img.hot != 0 && img.sweepInflight != 0 && img.sweepInflight+readBytes > img.budget.bytes/2 {
		apfl.imgHeld = true
		return false
	}
	return true
}

// addHot records that a layer's MemoryFile load has a part of the hot set to
// read.
func (img *AsyncImageLoad) addHot() {
	img.mu.Lock()
	defer img.mu.Unlock()
	img.hot++
}

// hotIssued records that every read of a part of the hot set that addHot
// recorded has been issued, or never will be, and lets the loaders that the
// plan held go on once every part's has.
func (img *AsyncImageLoad) hotIssued() {
	img.mu.Lock()
	defer img.mu.Unlock()
	img.hot--
	if img.hot == 0 {
		img.wakeHeldLocked()
	}
}

// issued records that a loader issued op's read, and returns the bytes of
// background reads and the number of awaited reads of every layer in flight
// then, the read's own included if it is a background read and excluded if it
// is an awaited one.
func (img *AsyncImageLoad) issued(op *aplOp) (bgInflight uint64, awaitedInflight int) {
	img.mu.Lock()
	defer img.mu.Unlock()
	if op.background {
		img.bgInflight += op.total
		if !op.hot {
			img.sweepInflight += op.total
		}
	}
	bgInflight, awaitedInflight = img.bgInflight, img.awaitedInflight
	if !op.background {
		img.awaitedInflight++
	}
	return bgInflight, awaitedInflight
}

// readCompleted records the completion c at now of op's read (see
// aplBackgroundBudget.readCompleted and readTimed).
func (img *AsyncImageLoad) readCompleted(now int64, c *stateio.Completion, op *aplOp, kind aplReadKind) {
	img.mu.Lock()
	defer img.mu.Unlock()
	if op.background {
		img.bgInflight -= op.total
		if !op.hot {
			img.sweepInflight -= op.total
		}
	} else {
		img.awaitedInflight--
	}
	img.budget.readTimed(c.N, c.FirstByte, c.Transfer)
	img.budget.readCompleted(now, c.N, op.issued, kind, op.bgInflight, op.awaitedInflight)
}

// update records that apfl has unloaded bytes left to load at now, updates the
// budget (see aplBackgroundBudget.update), and wakes the loaders that it held,
// if it has room for another read.
func (img *AsyncImageLoad) update(now int64, apfl *AsyncPagesFileLoad, unloaded uint64) {
	img.mu.Lock()
	defer img.mu.Unlock()
	img.unloaded += unloaded - apfl.imgUnloaded
	apfl.imgUnloaded = unloaded
	img.budget.unloaded = img.unloaded
	img.budget.update(now)
	if img.bgInflight == 0 || img.bgInflight+img.budget.minBytes <= img.budget.bytes {
		img.wakeHeldLocked()
	}
}

// ended records that apfl will issue no more reads, since its loading ended,
// with bgStopped bytes of background reads, sweepStopped of them not of the
// hot set, and awaitedStopped awaited reads in flight, which its end stopped:
// neither they nor its bytes left to load count for the other layers' loaders
// any more, which it wakes if that makes room for their reads.
func (img *AsyncImageLoad) ended(apfl *AsyncPagesFileLoad, bgStopped, sweepStopped uint64, awaitedStopped int) {
	img.mu.Lock()
	defer img.mu.Unlock()
	img.bgInflight -= bgStopped
	img.sweepInflight -= sweepStopped
	img.awaitedInflight -= awaitedStopped
	img.unloaded -= apfl.imgUnloaded
	img.budget.unloaded = img.unloaded
	apfl.imgUnloaded = 0
	apfl.imgHeld = false
	img.wakeHeldLocked()
}

// held returns true if img holds apfl, which has pages to read, until another
// layer's completions or the plan let it go on.
func (img *AsyncImageLoad) held(apfl *AsyncPagesFileLoad) bool {
	img.mu.Lock()
	defer img.mu.Unlock()
	return apfl.imgHeld
}

// gapBytes returns the longest gap between pages that a background read reads
// through (see aplBackgroundBudget.gapBytes).
func (img *AsyncImageLoad) gapBytes() uint64 {
	img.mu.Lock()
	defer img.mu.Unlock()
	return img.budget.gapBytes()
}

// wakeHeldLocked wakes the loaders that img holds, wherever they wait: for
// their reads to complete (WaitOr on wake), or, with none in flight, for
// pages to load (lfStatus).
//
// Preconditions: img.mu must be locked.
func (img *AsyncImageLoad) wakeHeldLocked() {
	for _, apfl := range img.loads {
		if !apfl.imgHeld {
			continue
		}
		apfl.imgHeld = false
		select {
		case apfl.wake <- struct{}{}:
		default:
		}
		apfl.lfStatus.Notify(aplLFPending)
	}
}

// traced returns what the trace of each read says of img's budget: its bound,
// floor and drops.
func (img *AsyncImageLoad) traced() (bytes, floor uint64, drops int) {
	img.mu.Lock()
	defer img.mu.Unlock()
	return img.budget.bytes, img.budget.floor, img.budget.drops
}

// describe returns img's budget's bound and a description of its state, as
// loading's completion logs them.
func (img *AsyncImageLoad) describe() (uint64, string) {
	img.mu.Lock()
	defer img.mu.Unlock()
	return img.budget.bytes, fmt.Sprintf("%v; %d layers", &img.budget, len(img.loads))
}
