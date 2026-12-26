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
	"math"
	"time"

	"gvisor.dev/gvisor/pkg/atomicbitops"
	"gvisor.dev/gvisor/pkg/log"
)

// aplHoldMaxAwaited is how many bytes the application may await outside the
// working set before a LoadHold ends: an application that reads that much
// that its last run did not is served better by loading everything soon.
const aplHoldMaxAwaited = 32 << 20

// A LoadHold holds back the background reads of an image's pages outside its
// working set while the application comes back: each layer's loader reads the
// working set first, from its start, and then one read of other pages at a
// time, rather than as many as the pages file delivers. Those many reads take
// CPU time and bandwidth from the restore of the kernel, the application's
// first instructions and the pages it awaits, just as someone waits for it.
//
// A LoadHold begins held, for as long as the kernel is being restored, until
// HoldFor sets when it ends. It has no effect on an image without a working
// set, whose application would await most of its pages.
//
// All methods may be called on a nil LoadHold, which holds nothing.
type LoadHold struct {
	// until is when the hold ends, in aplNanotime() nanoseconds.
	until atomicbitops.Int64

	// armed is true once a MemoryFile with a working set loads.
	armed atomicbitops.Bool

	// awaited is the number of bytes of awaited reads started.
	awaited atomicbitops.Uint64
}

// NewLoadHold returns a LoadHold that holds until HoldFor is called.
func NewLoadHold() *LoadHold {
	return &LoadHold{until: atomicbitops.FromInt64(math.MaxInt64)}
}

// HoldFor makes h end d from now, whether or not it has ended before. A hold
// that the application's awaited reads ended does not start again.
//
// A loader holding back has a read in flight while it has pages left to read,
// and looks at h again as that read completes, so nothing needs to wake it.
func (h *LoadHold) HoldFor(d time.Duration) {
	if h != nil {
		h.until.Store(aplNanotime() + d.Nanoseconds())
	}
}

// arm lets h hold, for an image with a working set.
func (h *LoadHold) arm() {
	if h != nil {
		h.armed.Store(true)
	}
}

// noteAwaited records the start of an awaited read of n bytes.
func (h *LoadHold) noteAwaited(n uint64) {
	if h == nil || !h.armed.Load() {
		return
	}
	if total := h.awaited.Add(n); total >= aplHoldMaxAwaited && total-n < aplHoldMaxAwaited {
		log.Infof("Async page loading: no longer holding back pages outside the working set, since %d bytes of them were awaited", total)
	}
}

// held returns true if background reads of pages outside the working set are
// to be held back.
func (h *LoadHold) held() bool {
	return h != nil && h.armed.Load() && h.awaited.Load() < aplHoldMaxAwaited && aplNanotime() < h.until.Load()
}
