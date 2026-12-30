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

package mm

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"testing"
	"time"

	"gvisor.dev/gvisor/pkg/context"
	"gvisor.dev/gvisor/pkg/hostarch"
	"gvisor.dev/gvisor/pkg/sentry/arch"
	"gvisor.dev/gvisor/pkg/sentry/contexttest"
	"gvisor.dev/gvisor/pkg/sentry/memmap"
	"gvisor.dev/gvisor/pkg/sentry/pgalloc"
	"gvisor.dev/gvisor/pkg/sentry/platform"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
	"gvisor.dev/gvisor/pkg/state"
	"gvisor.dev/gvisor/pkg/usermem"
)

// recordingPlatform is a platform.Platform whose AddressSpaces record what
// they map, so that tests start no platform processes: as, if not nil, else a
// new recordingAddressSpace.
type recordingPlatform struct {
	platform.Platform
	as platform.AddressSpace
}

// NewAddressSpace implements platform.Platform.NewAddressSpace.
func (p recordingPlatform) NewAddressSpace(platform.AddressSpaceOptions) (platform.AddressSpace, error) {
	if p.as != nil {
		return p.as, nil
	}
	return &recordingAddressSpace{}, nil
}

// dirtyTestMM returns a MemoryManager whose AddressSpace records mappings,
// over the MemoryFile of ctx, with dirty tracking enabled on it.
func dirtyTestMM(t testing.TB, ctx context.Context) (*MemoryManager, *recordingAddressSpace) {
	t.Helper()
	mm, as := recordingTestMM(t, ctx)
	mm.mf.EnableDirtyTracking()
	mm.mf.SwapDirty(true)
	return mm, as
}

// recordingTestMM returns a MemoryManager whose AddressSpace records
// mappings, over the MemoryFile of ctx.
func recordingTestMM(t testing.TB, ctx context.Context) (*MemoryManager, *recordingAddressSpace) {
	t.Helper()
	p := recordingPlatform{Platform: platform.FromContext(ctx)}
	mf := pgalloc.MemoryFileFromContext(ctx)
	mm, err := NewMemoryManager(p, mf)
	if err != nil {
		t.Fatalf("NewMemoryManager: %v", err)
	}
	t.Cleanup(func() { mm.DecUsers(ctx) })
	mm.layout = arch.MmapLayout{
		MinAddr:          p.MinUserAddress(),
		MaxAddr:          p.MaxUserAddress(),
		BottomUpBase:     p.MinUserAddress(),
		TopDownBase:      p.MaxUserAddress(),
		DefaultDirection: arch.MmapBottomUp,
	}
	return mm, mm.as.(*recordingAddressSpace)
}

// mmap maps n anonymous pages in mm.
func mmap(t testing.TB, ctx context.Context, mm *MemoryManager, n uint64, private bool) hostarch.AddrRange {
	t.Helper()
	addr, err := mm.MMap(ctx, memmap.MMapOpts{
		Length:   n * checkpointimage.PageSize,
		Private:  private,
		Perms:    hostarch.ReadWrite,
		MaxPerms: hostarch.AnyAccess,
	})
	if err != nil {
		t.Fatalf("MMap: %v", err)
	}
	return hostarch.AddrRange{addr, addr + hostarch.Addr(n*checkpointimage.PageSize)}
}

// fault simulates an application access of type at to addr.
func fault(t *testing.T, ctx context.Context, mm *MemoryManager, addr hostarch.Addr, at hostarch.AccessType) {
	t.Helper()
	if err := mm.HandleUserFault(ctx, addr, at, 0); err != nil {
		t.Fatalf("HandleUserFault(%#x, %v): %v", addr, at, err)
	}
}

// copyOut writes n bytes at addr as the Sentry does on behalf of the
// application.
func copyOut(t *testing.T, ctx context.Context, mm *MemoryManager, addr hostarch.Addr, n int) {
	t.Helper()
	if _, err := mm.CopyOut(ctx, addr, make([]byte, n), usermem.IOOpts{}); err != nil {
		t.Fatalf("CopyOut(%#x, %d): %v", addr, n, err)
	}
}

// dirtyPages returns the pages of ar that are in the dirty set swapped from
// mm's MemoryFile, as page indices into ar.
func dirtyPages(t *testing.T, mm *MemoryManager, ar hostarch.AddrRange) []uint64 {
	t.Helper()
	return dirtyPagesOf(mm, mm.mf.SwapDirty(true), ar)
}

// dirtyPagesOf returns the pages of ar in s, as page indices into ar.
func dirtyPagesOf(mm *MemoryManager, s *pgalloc.DirtySet, ar hostarch.AddrRange) []uint64 {
	var pages []uint64
	mm.activeMu.RLock()
	defer mm.activeMu.RUnlock()
	for addr := ar.Start; addr < ar.End; addr += checkpointimage.PageSize {
		pseg := mm.pmas.FindSegment(addr)
		if !pseg.Ok() {
			continue
		}
		if s.Contains(pseg.fileRangeOf(hostarch.AddrRange{addr, addr + checkpointimage.PageSize}).Start) {
			pages = append(pages, uint64(addr-ar.Start)/checkpointimage.PageSize)
		}
	}
	return pages
}

// pageRange returns the pages [first, first+n) of ar.
func pageRange(ar hostarch.AddrRange, first, n uint64) []uint64 {
	var pages []uint64
	for i := first; i < first+n && ar.Start+hostarch.Addr(i*checkpointimage.PageSize) < ar.End; i++ {
		pages = append(pages, i)
	}
	return pages
}

func page(ar hostarch.AddrRange, i uint64) hostarch.Addr {
	return ar.Start + hostarch.Addr(i*checkpointimage.PageSize)
}

func TestDirtyTrackingApplicationWrites(t *testing.T) {
	for _, unit := range []uint64{checkpointimage.PageSize, 64 << 10} {
		t.Run(fmt.Sprintf("unit=%d", unit), func(t *testing.T) {
			ctx := contexttest.Context(t)
			mm, as := dirtyTestMM(t, ctx)
			ar := mmap(t, ctx, mm, 64, true /* private */)
			// Fault the memory in before arming, as written by a previous
			// epoch.
			for i := uint64(0); i < 64; i++ {
				fault(t, ctx, mm, page(ar, i), hostarch.Write)
			}
			mm.mf.SwapDirty(true)

			mm.ArmDirtyTracking(unit)
			if at, ok := as.pages[page(ar, 20)]; ok && at.Write {
				t.Fatalf("page 20 still mapped writable after arming")
			}
			// Reads do not disarm.
			fault(t, ctx, mm, page(ar, 20), hostarch.Read)
			if at := as.pages[page(ar, 20)]; at.Write {
				t.Errorf("page 20 mapped writable after a read")
			}
			// The first write disarms its unit, which becomes writable and
			// dirty.
			fault(t, ctx, mm, page(ar, 20), hostarch.Write)
			unitPages := unit / checkpointimage.PageSize
			first := 20 / unitPages * unitPages
			want := pageRange(ar, first, unitPages)
			for _, p := range want {
				if at := as.pages[page(ar, p)]; !at.Write {
					t.Errorf("page %d of the written unit is not mapped writable", p)
				}
			}
			if got := dirtyPages(t, mm, ar); !slices.Equal(got, want) {
				t.Errorf("dirty pages after one write: got %v, want %v", got, want)
			}
			// Further writes to the unit in the same epoch do not fault.
			mm.activeMu.RLock()
			armed := mm.pmas.FindSegment(page(ar, 20)).ValuePtr().dirtyArmed
			mm.activeMu.RUnlock()
			if armed {
				t.Errorf("written unit still armed")
			}
		})
	}
}

func TestDirtyTrackingSentryWrites(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, _ := dirtyTestMM(t, ctx)
	ar := mmap(t, ctx, mm, 32, true /* private */)
	copyOut(t, ctx, mm, ar.Start, int(ar.Length()))
	mm.mf.SwapDirty(true)

	mm.ArmDirtyTracking(checkpointimage.PageSize)
	// CopyOut through cached internal mappings must not bypass tracking.
	copyOut(t, ctx, mm, page(ar, 5)+100, 2*checkpointimage.PageSize)
	if got, want := dirtyPagesOf(mm, mm.mf.SwapDirty(false /* paused */), ar), []uint64{5, 6, 7}; !slices.Equal(got, want) {
		t.Errorf("dirty pages after CopyOut: got %v, want %v", got, want)
	}
	// The MemoryManager tracks the writes through its internal mappings
	// itself, so obtaining them for new memory does not make the pages dirty
	// again in the next epoch, as MapInternal's writers do when the dirty
	// set is swapped while writers run.
	fresh := mmap(t, ctx, mm, 4, true /* private */)
	copyOut(t, ctx, mm, page(fresh, 1), checkpointimage.PageSize)
	if got, want := dirtyPagesOf(mm, mm.mf.SwapDirty(false /* paused */), fresh), []uint64{1}; !slices.Equal(got, want) {
		t.Errorf("dirty pages after CopyOut to new memory: got %v, want %v", got, want)
	}
	if got := dirtyPages(t, mm, fresh); len(got) != 0 {
		t.Errorf("dirty pages reported again by the next swap: %v", got)
	}
	// Nothing else became dirty: reading did not mark the pma.
	if _, err := mm.CopyIn(ctx, ar.Start, make([]byte, ar.Length()), usermem.IOOpts{}); err != nil {
		t.Fatalf("CopyIn: %v", err)
	}
	if got := dirtyPages(t, mm, ar); len(got) != 0 {
		t.Errorf("dirty pages after CopyIn: %v", got)
	}
}

func TestDirtyTrackingArmInSteps(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, as := dirtyTestMM(t, ctx)
	// Three vmas, each written and armed, then written again in every other
	// page: 96 pages in about 50 pmas.
	var ars []hostarch.AddrRange
	for v := 0; v < 3; v++ {
		ar := mmap(t, ctx, mm, 32, true /* private */)
		for i := uint64(0); i < 32; i++ {
			fault(t, ctx, mm, page(ar, i), hostarch.Write)
		}
		ars = append(ars, ar)
	}
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	for _, ar := range ars {
		for i := uint64(0); i < 32; i += 2 {
			fault(t, ctx, mm, page(ar, i), hostarch.Write)
		}
	}
	mm.mf.SwapDirty(true)

	// Steps of 8 pages arm the 48 written pages in 6 steps or more, and the
	// result is that of one arm.
	steps, _, _ := mm.ArmDirtyTrackingInSteps(checkpointimage.PageSize, 8*checkpointimage.PageSize)
	if steps < 6 {
		t.Errorf("armed in %d steps, want at least 6", steps)
	}
	mm.activeMu.RLock()
	for pseg := mm.pmas.FirstSegment(); pseg.Ok(); pseg = pseg.NextSegment() {
		if !pseg.ValuePtr().dirtyArmed {
			t.Errorf("pma %v not armed", pseg.Range())
		}
	}
	mm.activeMu.RUnlock()
	for addr, at := range as.pages {
		if at.Write {
			t.Errorf("page %#x still mapped writable", addr)
		}
	}
	// Each write is recorded once more.
	for _, ar := range ars {
		fault(t, ctx, mm, page(ar, 9), hostarch.Write)
		if got, want := dirtyPages(t, mm, ar), []uint64{9}; !slices.Equal(got, want) {
			t.Errorf("dirty pages after one write: got %v, want %v", got, want)
		}
	}
	// A full arm merges what the steps left apart: one pma per vma.
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	mm.activeMu.RLock()
	npmas := 0
	for pseg := mm.pmas.FirstSegment(); pseg.Ok(); pseg = pseg.NextSegment() {
		npmas++
	}
	mm.activeMu.RUnlock()
	if npmas > len(ars) {
		t.Errorf("%d pmas after a full arm, want at most %d", npmas, len(ars))
	}
}

func TestDirtyTrackingArmInStepsSplitsLargePMAs(t *testing.T) {
	ctx := contexttest.Context(t)
	// Memory written before tracking starts, as a session's first save
	// finds it, lies in pmas as large as their allocations.
	mm, as := recordingTestMM(t, ctx)
	const length = 8 << 20
	addr, err := mm.MMap(ctx, memmap.MMapOpts{
		Length:         length,
		Private:        true,
		Perms:          hostarch.ReadWrite,
		MaxPerms:       hostarch.AnyAccess,
		PlatformEffect: memmap.PlatformEffectCommit,
	})
	if err != nil {
		t.Fatalf("MMap: %v", err)
	}
	ar := hostarch.AddrRange{addr, addr + length}
	copyOut(t, ctx, mm, ar.Start, length)
	mm.mf.EnableDirtyTracking()
	mm.mf.SwapDirty(true)

	// Steps of a huge page arm the mapping a huge page at a time, however
	// large its pmas: each step leaves its own pma.
	steps, _, _ := mm.ArmDirtyTrackingInSteps(checkpointimage.PageSize, hugePageSize)
	if want := length / hugePageSize; steps < want {
		t.Errorf("armed in %d steps, want at least %d", steps, want)
	}
	mm.activeMu.RLock()
	for pseg := mm.pmas.LowerBoundSegment(ar.Start); pseg.Ok() && pseg.Start() < ar.End; pseg = pseg.NextSegment() {
		if !pseg.ValuePtr().dirtyArmed {
			t.Errorf("pma %v not armed", pseg.Range())
		}
		if pseg.Range().Length() > hugePageSize {
			t.Errorf("pma %v armed in one step, longer than a huge page", pseg.Range())
		}
	}
	mm.activeMu.RUnlock()
	for a, at := range as.pages {
		if ar.Contains(a) && at.Write {
			t.Errorf("page %#x still mapped writable", a)
		}
	}
	copyOut(t, ctx, mm, page(ar, 700), 1)
	if got, want := dirtyPages(t, mm, ar), []uint64{700}; !slices.Equal(got, want) {
		t.Errorf("dirty pages after one write: got %v, want %v", got, want)
	}
}

func TestDirtyTrackingArmInStepsBoundsVisits(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, _ := dirtyTestMM(t, ctx)
	// Many pmas, apart so that they do not merge, all armed: a step arms
	// nothing, but visits each.
	const nvmas = 3 * dirtyArmStepPMAs
	for v := 0; v < nvmas; v++ {
		addr, err := mm.MMap(ctx, memmap.MMapOpts{
			Length:   checkpointimage.PageSize,
			Addr:     hostarch.Addr(64<<30 + v*16*checkpointimage.PageSize),
			Fixed:    true,
			Private:  true,
			Perms:    hostarch.ReadWrite,
			MaxPerms: hostarch.AnyAccess,
		})
		if err != nil {
			t.Fatalf("MMap: %v", err)
		}
		fault(t, ctx, mm, addr, hostarch.Write)
	}
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	steps, _, _ := mm.ArmDirtyTrackingInSteps(checkpointimage.PageSize, hugePageSize)
	if want := nvmas / dirtyArmStepPMAs; steps < want {
		t.Errorf("armed %d armed pmas in %d steps, want at least %d: a step visits at most %d", nvmas, steps, want, dirtyArmStepPMAs)
	}
}

func TestDirtyTrackingArmInStepsBoundsHold(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, _ := dirtyTestMM(t, ctx)
	// Pmas apart, so that they do not merge, each written since tracking
	// started: a step arms each, and finds the clock 300 us later every time
	// it looks, as an arm slowed down by the host would.
	const nvmas = 32
	for v := 0; v < nvmas; v++ {
		addr, err := mm.MMap(ctx, memmap.MMapOpts{
			Length:   checkpointimage.PageSize,
			Addr:     hostarch.Addr(64<<30 + v*16*checkpointimage.PageSize),
			Fixed:    true,
			Private:  true,
			Perms:    hostarch.ReadWrite,
			MaxPerms: hostarch.AnyAccess,
		})
		if err != nil {
			t.Fatalf("MMap: %v", err)
		}
		fault(t, ctx, mm, addr, hostarch.Write)
	}
	now := time.Unix(0, 0)
	dirtyArmClock = func() time.Time {
		now = now.Add(300 * time.Microsecond)
		return now
	}
	defer func() { dirtyArmClock = time.Now }()
	// Neither the step's bytes nor its visits bound it: its time does, at
	// about four pmas a step.
	steps, _, _ := mm.ArmDirtyTrackingInSteps(checkpointimage.PageSize, 1<<30)
	if want := nvmas / 4; steps < want {
		t.Errorf("armed %d pmas in %d steps, want at least %d: a step holds the locks for at most %v", nvmas, steps, want, dirtyArmStepHold)
	}
	mm.activeMu.RLock()
	defer mm.activeMu.RUnlock()
	for pseg := mm.pmas.FirstSegment(); pseg.Ok(); pseg = pseg.NextSegment() {
		if !pseg.ValuePtr().dirtyArmed {
			t.Errorf("pma %v not armed", pseg.Range())
		}
	}
}

func TestDirtyTrackingArmInStepsSplitsAtHugePages(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, _ := recordingTestMM(t, ctx)
	// A mapping that does not start at a huge page boundary.
	const length = 8 << 20
	hint := hostarch.Addr(64 << 30)
	addr, err := mm.MMap(ctx, memmap.MMapOpts{
		Length:         length,
		Addr:           hint + checkpointimage.PageSize,
		Fixed:          true,
		Private:        true,
		Perms:          hostarch.ReadWrite,
		MaxPerms:       hostarch.AnyAccess,
		PlatformEffect: memmap.PlatformEffectCommit,
	})
	if err != nil {
		t.Fatalf("MMap: %v", err)
	}
	ar := hostarch.AddrRange{addr, addr + length}
	copyOut(t, ctx, mm, ar.Start, length)
	mm.mf.EnableDirtyTracking()
	mm.mf.SwapDirty(true)
	mm.ArmDirtyTrackingInSteps(checkpointimage.PageSize, hugePageSize)
	mm.activeMu.RLock()
	defer mm.activeMu.RUnlock()
	for pseg := mm.pmas.LowerBoundSegment(ar.Start); pseg.Ok() && pseg.Start() < ar.End; pseg = pseg.NextSegment() {
		if end := pseg.End(); end < ar.End && end.HugePageOffset() != 0 {
			t.Errorf("pma %v split off at %#x, not at a huge page boundary", pseg.Range(), end)
		}
	}
}

// TestDirtyTrackingArmUnmapsTogether checks that arming unmaps mappings that
// lie apart with one call, as thread stacks between their guard pages do, but
// not across a page that stays mapped.
func TestDirtyTrackingArmUnmapsTogether(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, as := dirtyTestMM(t, ctx)
	// Every other page of a range is a mapping of its own, between pages with
	// no access.
	const nvmas = 8
	addr, err := mm.MMap(ctx, memmap.MMapOpts{
		Length:   2 * nvmas * checkpointimage.PageSize,
		Private:  true,
		MaxPerms: hostarch.AnyAccess,
	})
	if err != nil {
		t.Fatalf("MMap: %v", err)
	}
	ar := hostarch.AddrRange{addr, addr + 2*nvmas*checkpointimage.PageSize}
	for i := uint64(0); i < nvmas; i++ {
		if err := mm.MProtect(page(ar, 2*i), checkpointimage.PageSize, hostarch.ReadWrite, false /* growsDown */); err != nil {
			t.Fatalf("MProtect: %v", err)
		}
	}
	arm := func(want int) {
		t.Helper()
		for i := uint64(0); i < nvmas; i++ {
			fault(t, ctx, mm, page(ar, 2*i), hostarch.Write)
		}
		before := as.unmaps
		mm.ArmDirtyTracking(checkpointimage.PageSize)
		if got := as.unmaps - before; got != want {
			t.Errorf("armed with %d unmaps, want %d", got, want)
		}
		for i := uint64(0); i < nvmas; i++ {
			if at, ok := as.pages[page(ar, 2*i)]; ok && at.Write {
				t.Errorf("page %d still mapped writable", 2*i)
			}
		}
	}
	arm(1)

	// A page only read, in a mapping between two of them, stays mapped.
	middle := page(ar, nvmas+1)
	if err := mm.MProtect(middle, checkpointimage.PageSize, hostarch.Read, false /* growsDown */); err != nil {
		t.Fatalf("MProtect: %v", err)
	}
	fault(t, ctx, mm, middle, hostarch.Read)
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	fault(t, ctx, mm, middle, hostarch.Read)
	arm(2)
	if _, ok := as.pages[middle]; !ok {
		t.Errorf("page %d was unmapped, though only read", nvmas+1)
	}
}

func TestDirtyTrackingRearm(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, as := dirtyTestMM(t, ctx)
	ar := mmap(t, ctx, mm, 64, true /* private */)
	for i := uint64(0); i < 64; i++ {
		fault(t, ctx, mm, page(ar, i), hostarch.Write)
	}
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	for _, i := range []uint64{1, 3, 5, 7, 40} {
		fault(t, ctx, mm, page(ar, i), hostarch.Write)
	}
	mm.mf.SwapDirty(true)

	// Re-arming makes the written units write-protected again, with one unmap
	// for the vma however many units were written, and merges the pmas.
	unmaps := as.unmaps
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	if got := as.unmaps - unmaps; got != 1 {
		t.Errorf("re-arming unmapped %d times, want once", got)
	}
	mm.activeMu.RLock()
	npmas := 0
	for pseg := mm.pmas.LowerBoundSegment(ar.Start); pseg.Ok() && pseg.Start() < ar.End; pseg = pseg.NextSegment() {
		npmas++
	}
	mm.activeMu.RUnlock()
	if npmas != 1 {
		t.Errorf("%d pmas after re-arming, want 1", npmas)
	}
	fault(t, ctx, mm, page(ar, 3), hostarch.Write)
	if got, want := dirtyPages(t, mm, ar), []uint64{3}; !slices.Equal(got, want) {
		t.Errorf("dirty pages in the next epoch: got %v, want %v", got, want)
	}
}

func TestDirtyTrackingMProtect(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, _ := dirtyTestMM(t, ctx)
	ar := mmap(t, ctx, mm, 8, true /* private */)
	for i := uint64(0); i < 8; i++ {
		fault(t, ctx, mm, page(ar, i), hostarch.Write)
	}
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	mm.mf.SwapDirty(true)
	// Making the memory read-only and then writable again must not make it
	// writable without tracking.
	if err := mm.MProtect(ar.Start, uint64(ar.Length()), hostarch.Read, false); err != nil {
		t.Fatalf("MProtect(Read): %v", err)
	}
	if err := mm.MProtect(ar.Start, uint64(ar.Length()), hostarch.ReadWrite, false); err != nil {
		t.Fatalf("MProtect(ReadWrite): %v", err)
	}
	mm.activeMu.RLock()
	pma := mm.pmas.FindSegment(page(ar, 2)).ValuePtr()
	writable, armed := pma.effectivePerms.Write, pma.dirtyArmed
	mm.activeMu.RUnlock()
	if writable || !armed {
		t.Errorf("after mprotect: writable=%v armed=%v, want an armed read-only pma", writable, armed)
	}
	fault(t, ctx, mm, page(ar, 2), hostarch.Write)
	if got, want := dirtyPages(t, mm, ar), []uint64{2}; !slices.Equal(got, want) {
		t.Errorf("dirty pages: got %v, want %v", got, want)
	}
}

func TestDirtyTrackingForkCopyOnWrite(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, as := dirtyTestMM(t, ctx)
	ar := mmap(t, ctx, mm, 8, true /* private */)
	for i := uint64(0); i < 8; i++ {
		fault(t, ctx, mm, page(ar, i), hostarch.Write)
	}
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	mm.mf.SwapDirty(true)

	child, err := mm.Fork(ctx)
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	// The child's write copies the page; the copy is dirty.
	copyOut(t, ctx, child, page(ar, 1), 8)
	// Once the child exits, the parent owns its pages again without a
	// copy; its writes must still be tracked: the page it writes is dirty,
	// and the others are not mapped writable.
	child.DecUsers(ctx)
	fault(t, ctx, mm, page(ar, 6), hostarch.Write)
	fault(t, ctx, mm, page(ar, 2), hostarch.Read)
	if at := as.pages[page(ar, 2)]; at.Write {
		t.Errorf("page 2 mapped writable after the parent took ownership of it")
	}
	s := mm.mf.SwapDirty(true)
	mm.activeMu.RLock()
	parentPage := mm.pmas.FindSegment(page(ar, 6))
	written := parentPage.fileRangeOf(hostarch.AddrRange{page(ar, 6), page(ar, 7)})
	mm.activeMu.RUnlock()
	if !s.Contains(written.Start) {
		t.Errorf("the parent's write after the child exited is not dirty")
	}
	if s.Bytes() < 2*checkpointimage.PageSize {
		t.Errorf("dirty set has %d bytes, want at least the child's copy and the parent's write", s.Bytes())
	}
}

func TestDirtyTrackingSharedMemory(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, _ := dirtyTestMM(t, ctx)
	ar := mmap(t, ctx, mm, 8, false /* private */)
	for i := uint64(0); i < 8; i++ {
		fault(t, ctx, mm, page(ar, i), hostarch.Write)
	}
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	mm.mf.SwapDirty(true)
	fault(t, ctx, mm, page(ar, 4), hostarch.Write)
	if got, want := dirtyPages(t, mm, ar), []uint64{4}; !slices.Equal(got, want) {
		t.Errorf("dirty pages of shared memory: got %v, want %v", got, want)
	}
}

func TestDirtyTrackingNewPMAs(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, _ := dirtyTestMM(t, ctx)
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	// Memory first touched after arming is tracked from its first write.
	ar := mmap(t, ctx, mm, 16, true /* private */)
	fault(t, ctx, mm, page(ar, 0), hostarch.Read)
	fault(t, ctx, mm, page(ar, 9), hostarch.Write)
	if got, want := dirtyPages(t, mm, ar), []uint64{9}; !slices.Equal(got, want) {
		t.Errorf("dirty pages of new memory: got %v, want %v", got, want)
	}
}

func TestDirtyTrackingMRemap(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, _ := dirtyTestMM(t, ctx)
	ar := mmap(t, ctx, mm, 8, true /* private */)
	for i := uint64(0); i < 8; i++ {
		fault(t, ctx, mm, page(ar, i), hostarch.Write)
	}
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	mm.mf.SwapDirty(true)
	newAddr, err := mm.MRemap(ctx, ar.Start, uint64(ar.Length()), 2*uint64(ar.Length()), MRemapOpts{Move: MRemapMayMove})
	if err != nil {
		t.Fatalf("MRemap: %v", err)
	}
	newAR := hostarch.AddrRange{newAddr, newAddr + 2*ar.Length()}
	// Moved pmas stay armed.
	fault(t, ctx, mm, page(newAR, 3), hostarch.Write)
	if got, want := dirtyPages(t, mm, newAR), []uint64{3}; !slices.Equal(got, want) {
		t.Errorf("dirty pages after mremap: got %v, want %v", got, want)
	}
}

func TestDirtyTrackingHugePMAs(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, _ := dirtyTestMM(t, ctx)
	ar := mmap(t, ctx, mm, 2*hugePageSize/checkpointimage.PageSize, true /* private */)
	fault(t, ctx, mm, ar.Start, hostarch.Write)
	mm.activeMu.Lock()
	for pseg := mm.pmas.LowerBoundSegment(ar.Start); pseg.Ok() && pseg.Start() < ar.End; pseg = pseg.NextSegment() {
		// Make the pmas huge, as with ExpectHugepages.
		pseg.ValuePtr().huge = true
	}
	mm.activeMu.Unlock()
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	mm.mf.SwapDirty(true)
	fault(t, ctx, mm, page(ar, 3), hostarch.Write)
	// Huge pmas disarm whole huge pages.
	if got := uint64(len(dirtyPages(t, mm, ar))); got != hugePageSize/checkpointimage.PageSize {
		t.Errorf("%d dirty pages after a write to a huge pma, want a huge page", got)
	}
}

// TestDirtyTrackingSaveRestore checks that pmas armed when they are saved
// become writable, and record writes, after they are restored, whether or not
// the restored MemoryFile is tracked: the permissions that arming withholds
// are saved with the pmas. (Otherwise, an application write faults forever:
// the fault maps the pma without write permission again.)
func TestDirtyTrackingSaveRestore(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, as := dirtyTestMM(t, ctx)
	ar := mmap(t, ctx, mm, 4, true)
	copyOut(t, ctx, mm, ar.Start, int(ar.Length()))
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	mm.mf.SwapDirty(true)

	// Save and load mm's pmas, as a save and restore of mm do.
	mm.mf.MarkSavable()
	mm.activeMu.Lock()
	var buf bytes.Buffer
	if _, err := state.Save(ctx, &buf, &mm.pmas); err != nil {
		mm.activeMu.Unlock()
		t.Fatalf("saving pmas: %v", err)
	}
	var restored pmaSet
	if _, err := state.Load(ctx, &buf, &restored); err != nil {
		mm.activeMu.Unlock()
		t.Fatalf("loading pmas: %v", err)
	}
	// restored holds the references that mm.pmas held.
	mm.pmas = restored
	mm.activeMu.Unlock()

	fault(t, ctx, mm, page(ar, 1), hostarch.Write)
	if at := as.pages[page(ar, 1)]; !at.Write {
		t.Errorf("page 1 mapped %v after a write fault, want writable", at)
	}
	copyOut(t, ctx, mm, page(ar, 2), checkpointimage.PageSize)
	if got, want := dirtyPages(t, mm, ar), []uint64{1, 2}; !slices.Equal(got, want) {
		t.Errorf("dirty pages after restore: got %v, want %v", got, want)
	}
}

// TestDirtyTrackingNegativeControls checks that verification catches the
// writes to write-protected memory when write-protection's arming or its
// fault path's mark is disabled, as runsc's --TESTONLY-dirty-tracking-break
// disables them, and only then.
func TestDirtyTrackingNegativeControls(t *testing.T) {
	for _, tc := range []struct {
		name string
		path pgalloc.DirtyMarkPath
	}{
		{"fault", pgalloc.DirtyMarkWriteProtectFault},
		{"arm", pgalloc.DirtyMarkWriteProtectArm},
	} {
		for _, disabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/disabled=%v", tc.name, disabled), func(t *testing.T) {
				ctx := contexttest.Context(t)
				mm, _ := dirtyTestMM(t, ctx)
				ar := mmap(t, ctx, mm, 16, true /* private */)
				// The memory was written during an earlier epoch, which ends
				// with a save.
				if _, err := mm.CopyOut(ctx, ar.Start, bytes.Repeat([]byte{1}, int(ar.Length())), usermem.IOOpts{}); err != nil {
					t.Fatalf("CopyOut: %v", err)
				}
				if err := mm.mf.SaveTo(ctx, io.Discard, &pgalloc.SaveOpts{}); err != nil {
					t.Fatalf("SaveTo: %v", err)
				}
				mm.mf.SwapDirty(true /* paused */)
				if err := mm.mf.RecordPageHashes(); err != nil {
					t.Fatalf("RecordPageHashes: %v", err)
				}

				if disabled {
					pgalloc.TestOnlyDisableDirtyMarkPath(tc.path)
					t.Cleanup(func() { pgalloc.TestOnlyDisableDirtyMarkPath(pgalloc.DirtyMarkNone) })
				}
				mm.ArmDirtyTracking(checkpointimage.PageSize)
				for _, i := range []uint64{3, 9} {
					if _, err := mm.CopyOut(ctx, page(ar, i), []byte{2}, usermem.IOOpts{}); err != nil {
						t.Fatalf("CopyOut: %v", err)
					}
				}

				if err := mm.mf.SaveTo(ctx, io.Discard, &pgalloc.SaveOpts{}); err != nil {
					t.Fatalf("SaveTo: %v", err)
				}
				v, err := mm.mf.VerifyDirty(mm.mf.SwapDirty(true /* paused */))
				if err != nil {
					t.Fatalf("VerifyDirty: %v", err)
				}
				want := uint64(0)
				if disabled {
					want = 2
				}
				if v.Escapes != want {
					t.Errorf("%d escapes %v, want %d", v.Escapes, v.First, want)
				}
			})
		}
	}
}

// TestDirtyLimiter checks the delays that limit the rate at which tasks dirty
// memory, all MemoryManagers together.
func TestDirtyLimiter(t *testing.T) {
	ctx := contexttest.Context(t)
	mm, _ := dirtyTestMM(t, ctx)
	ar := mmap(t, ctx, mm, 16, true)
	copyOut(t, ctx, mm, ar.Start, int(ar.Length()))
	mm.ArmDirtyTracking(checkpointimage.PageSize)
	other, _ := dirtyTestMM(t, ctx)
	otherAR := mmap(t, ctx, other, 16, true)
	copyOut(t, ctx, other, otherAR.Start, int(otherAR.Length()))
	other.ArmDirtyTracking(checkpointimage.PageSize)
	const (
		limit = 40 * checkpointimage.PageSize // bytes per second; 4 pages of burst
		ms    = int64(time.Millisecond)
	)
	var l DirtyLimiter
	delay := func(m *MemoryManager, session uint64, now int64) time.Duration {
		return l.Delay(m.TakeDirtied(session), limit, session, now)
	}

	// A MemoryManager's first call of a session charges nothing dirtied
	// before it.
	copyOut(t, ctx, mm, page(ar, 0), checkpointimage.PageSize)
	if d := delay(mm, 1, 0); d != 0 {
		t.Errorf("first delay of a session: got %v, want 0", d)
	}
	// Within the burst, no delay.
	copyOut(t, ctx, mm, page(ar, 1), 3*checkpointimage.PageSize)
	if d := delay(mm, 1, 0); d != 0 {
		t.Errorf("delay within the burst: got %v, want 0", d)
	}
	// 6 pages more: 5 over the limit, which takes 125 ms to make up.
	copyOut(t, ctx, mm, page(ar, 4), 6*checkpointimage.PageSize)
	if d, want := delay(mm, 1, 0), 125*time.Millisecond; d != want {
		t.Errorf("delay over the limit: got %v, want %v", d, want)
	}
	// 125 ms later, the deficit is made up.
	if d := delay(mm, 1, 125*ms); d != 0 {
		t.Errorf("delay after making up the deficit: got %v, want 0", d)
	}
	// Writes to disarmed units are not charged.
	copyOut(t, ctx, mm, page(ar, 4), 6*checkpointimage.PageSize)
	if d := delay(mm, 1, 125*ms); d != 0 {
		t.Errorf("delay after rewriting dirty units: got %v, want 0", d)
	}
	// Another MemoryManager's first call of the session charges nothing
	// either; then its tasks dirty against the same limit: 4 pages of each
	// use the refilled burst, and the delay goes to the one that charges
	// past it.
	copyOut(t, ctx, other, page(otherAR, 0), 2*checkpointimage.PageSize)
	if d := delay(other, 1, 125*ms); d != 0 {
		t.Errorf("first delay of another MemoryManager in the session: got %v, want 0", d)
	}
	copyOut(t, ctx, mm, page(ar, 10), 4*checkpointimage.PageSize)
	if d := delay(mm, 1, 225*ms); d != 0 {
		t.Errorf("delay within the shared burst: got %v, want 0", d)
	}
	copyOut(t, ctx, other, page(otherAR, 2), 4*checkpointimage.PageSize)
	if d, want := delay(other, 1, 225*ms), 100*time.Millisecond; d != want {
		t.Errorf("delay of another MemoryManager over the shared limit: got %v, want %v", d, want)
	}
	// A new session starts with full credit.
	copyOut(t, ctx, other, page(otherAR, 6), 6*checkpointimage.PageSize)
	if d := delay(other, 2, 225*ms); d != 0 {
		t.Errorf("first delay of a new session: got %v, want 0", d)
	}
}

// BenchmarkFirstWrite measures a first write to write-protected memory: the
// fault that disarms its unit, alone and with the copy that a copy-on-write
// save makes of the unit before the write (pgalloc's cow.go), at the default
// unit and at a huge page's. Each operation is the fault of one unit; the
// AddressSpace only records mappings, so the fault is the Sentry's part of it.
func BenchmarkFirstWrite(b *testing.B) {
	const size = 64 << 20
	for _, unit := range []uint64{DefaultDirtyTrackingUnit, hugePageSize} {
		for _, cow := range []bool{false, true} {
			b.Run(fmt.Sprintf("unit=%dK/cow=%v", unit>>10, cow), func(b *testing.B) {
				ctx := contexttest.Context(b)
				mm, _ := dirtyTestMM(b, ctx)
				ar := mmap(b, ctx, mm, size/checkpointimage.PageSize, true /* private */)
				if _, err := mm.CopyOut(ctx, ar.Start, bytes.Repeat([]byte{1}, size), usermem.IOOpts{}); err != nil {
					b.Fatalf("CopyOut: %v", err)
				}
				// Units are aligned to their size, as disarming aligns them.
				base := (ar.Start + hostarch.Addr(unit) - 1) &^ hostarch.Addr(unit-1)
				units := uint64(ar.End-base) / unit
				// arm starts an epoch, and a copy-on-write save whose save
				// point is its start.
				var cs *pgalloc.CoWSave
				cancel := func() {
					if cs != nil {
						cs.Cancel(errors.New("benchmark epoch ended"))
						cs = nil
					}
				}
				arm := func() {
					cancel()
					mm.ArmDirtyTracking(unit)
					mm.mf.SwapDirty(true /* paused */)
					if cow {
						cs = pgalloc.NewCoWSave(pgalloc.CoWOpts{StagingMax: math.MaxUint64, StagingWait: time.Hour})
						if err := mm.mf.FreezeForCoWSave(&pgalloc.SaveOpts{PageHashes: true}, cs); err != nil {
							b.Fatalf("FreezeForCoWSave: %v", err)
						}
					}
				}
				b.Cleanup(cancel)
				b.SetBytes(int64(unit))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					u := uint64(i) % units
					if u == 0 {
						b.StopTimer()
						arm()
						b.StartTimer()
					}
					if err := mm.HandleUserFault(ctx, base+hostarch.Addr(u*unit), hostarch.Write, 0); err != nil {
						b.Fatalf("HandleUserFault: %v", err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(unit/checkpointimage.PageSize), "ns/page")
			})
		}
	}
}

// BenchmarkUnitCopy measures the copy of a unit of memory into a new buffer,
// the part of a copy-on-write save's capture that its size decides.
func BenchmarkUnitCopy(b *testing.B) {
	for _, unit := range []int{DefaultDirtyTrackingUnit, hugePageSize} {
		b.Run(fmt.Sprintf("unit=%dK", unit>>10), func(b *testing.B) {
			src := bytes.Repeat([]byte{1}, 64<<20)
			units := len(src) / unit
			b.SetBytes(int64(unit))
			for i := 0; i < b.N; i++ {
				u := i % units
				dst := make([]byte, unit)
				copy(dst, src[u*unit:])
			}
		})
	}
}
