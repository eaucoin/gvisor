// Copyright 2018 The gVisor Authors.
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
	"fmt"

	"gvisor.dev/gvisor/pkg/context"
	"gvisor.dev/gvisor/pkg/errors/linuxerr"
	"gvisor.dev/gvisor/pkg/hostarch"
	"gvisor.dev/gvisor/pkg/sentry/memmap"
	"gvisor.dev/gvisor/pkg/sentry/pgalloc"
	"gvisor.dev/gvisor/pkg/sentry/platform"
)

// AddressSpace returns the platform.AddressSpace bound to mm.
//
// Preconditions: mm.users != 0.
func (mm *MemoryManager) AddressSpace() platform.AddressSpace {
	return mm.as
}

// PrepareForPtrace prepares mm for ptrace access, preserving this state
// across fork and restore.
//
// Preconditions: The caller must hold a user reference on mm.
func (mm *MemoryManager) PrepareForPtrace(ctx context.Context) error {
	if err := mm.AddressSpace().PrepareForPtrace(ctx, mm); err != nil {
		return err
	}

	mm.activeMu.Lock()
	mm.syscallPatchingDisabled = true
	mm.activeMu.Unlock()
	return nil
}

// UserModifiedGS notifies the address space that the user has modified the GS
// register.
func (mm *MemoryManager) UserModifiedGS(ctx context.Context) error {
	as := mm.AddressSpace()
	if err := as.UserModifiedGS(ctx, mm); err != nil {
		return err
	}

	mm.activeMu.Lock()
	mm.syscallPatchingDisabled = true
	mm.activeMu.Unlock()
	return nil
}

// asyncLoadMapUnit is the length above which the internal mappings of a pma
// whose MemoryFile is still being loaded asynchronously are not cached
// (internalMappingsUncached): mapping it whole would wait for all of it to be
// loaded.
const asyncLoadMapUnit = 32 << 20

// asyncLoadingMapUnit is the map unit of mapASLocked for pmas whose
// MemoryFile is still being loaded asynchronously: a first touch waits for
// this much to be loaded. It is the unit Linux's fault-around maps by default
// (fault_around_bytes), small enough that a fault waits for about one read of
// a pages file, large enough to keep the number of faults during loading
// moderate.
const asyncLoadingMapUnit = 64 << 10

// mapRangeLocked returns the range that mapASLocked maps to map ar, of which
// it maps the part that pmas from pseg up to ar.End hold.
//
// Preconditions: As for mapASLocked.
//
// +checklocksread:mm.activeMu
func (mm *MemoryManager) mapRangeLocked(pseg pmaIterator, ar hostarch.AddrRange, platformEffect memmap.MMapPlatformEffect) hostarch.AddrRange {
	// By default, map entire pmas at a time, under the assumption that there
	// is no cost to mapping more of a pma than necessary.
	mapAR := hostarch.AddrRange{0, ^hostarch.Addr(hostarch.PageSize - 1)}
	setMapUnit := func(mapUnit uint64) {
		mapMask := hostarch.Addr(mapUnit - 1)
		mapAR.Start = ar.Start &^ mapMask
		// If rounding ar.End up overflows, just keep the existing mapAR.End.
		if end := (ar.End + mapMask) &^ mapMask; end >= ar.End {
			mapAR.End = end
		}
	}
	mf, isMF := pseg.ValuePtr().file.(*pgalloc.MemoryFile)
	var wsUnit uint64
	if isMF {
		wsUnit = mf.WorkingSetUnit()
	}
	if platformEffect != memmap.PlatformEffectDefault {
		// When explicitly committing, only map ar, since overmapping may incur
		// unexpected resource usage. When explicitly populating, do the same
		// since an underlying device file may be sensitive to the mapped
		// range.
		mapAR = ar
	} else if isMF && mf.IsAsyncLoading() {
		// platform.AddressSpace.MapFile() => mf.DataFD() or mf.MapInternal()
		// waits for every page in the mapped range to be loaded, so a first
		// touch waits for its whole map unit: map a small unit while loading,
		// keeping hugepage-backed pmas' huge pages whole.
		if pseg.ValuePtr().huge {
			setMapUnit(uint64(hostarch.HugePageSize))
		} else if wsUnit != 0 {
			setMapUnit(min(wsUnit, asyncLoadingMapUnit))
		} else {
			setMapUnit(asyncLoadingMapUnit)
		}
	} else if wsUnit != 0 && !pseg.ValuePtr().huge {
		// While mf records its working set, map what is touched in its unit,
		// so that mapping records no more than was touched.
		setMapUnit(wsUnit)
	} else if mapUnit := mm.p.MapUnit(); mapUnit != 0 {
		// Limit the range we map to ar, aligned to mapUnit.
		setMapUnit(mapUnit)
	}
	if checkInvariants {
		if !mapAR.IsSupersetOf(ar) {
			panic(fmt.Sprintf("mapAR %#v is not a superset of ar %#v", mapAR, ar))
		}
	}
	return mapAR
}

// mapASLocked maps addresses in ar into mm.as.
//
// Preconditions:
//   - ar.Length() != 0.
//   - ar must be page-aligned.
//   - pseg == mm.pmas.LowerBoundSegment(ar.Start).
//
// +checklocksread:mm.activeMu
func (mm *MemoryManager) mapASLocked(ctx context.Context, pseg pmaIterator, ar hostarch.AddrRange, platformEffect memmap.MMapPlatformEffect) error {
	if platformEffect == memmap.PlatformEffectCommit && ar.Length() > (1<<30) {
		// FIXME(b/445932215, b/445939339): Don't precommit very large ranges
		// via platform.AddressSpace.MapFile() for now, since holding locks
		// while doing so causes problems.
		platformEffect = memmap.PlatformEffectPopulate
	}
	mapAR := mm.mapRangeLocked(pseg, ar, platformEffect)

	// Since this checks ar.End and not mapAR.End, we will never map a pma that
	// is not required.
	for pseg.Ok() && pseg.Start() < ar.End {
		pma := pseg.ValuePtr()
		pmaAR := pseg.Range()
		pmaMapAR := pmaAR.Intersect(mapAR)
		perms := pma.effectivePerms
		if pma.needCOW {
			perms.Write = false
		}
		if perms.Any() { // MapFile precondition
			if mf, ok := pma.file.(*pgalloc.MemoryFile); ok {
				mf.RecordTouch(pseg.fileRangeOf(pmaMapAR))
			}
			// If the length of the mapping exceeds singleMapThreshold, call
			// AddressSpace.MapFile() on singleMapThreshold-aligned chunks so
			// we can check ctx.Killed() reasonably frequently.
			const singleMapThreshold = 1 << 30
			if pmaMapAR.Length() <= singleMapThreshold {
				if err := mm.as.MapFile(pmaMapAR.Start, pma.file, pseg.fileRangeOf(pmaMapAR), perms, platformEffect == memmap.PlatformEffectCommit); err != nil {
					return err
				}
				if ctx.Killed() {
					return linuxerr.EINTR
				}
			} else {
				for windowStart := pmaMapAR.Start &^ (singleMapThreshold - 1); windowStart < pmaMapAR.End; windowStart += singleMapThreshold {
					windowAR := hostarch.AddrRange{windowStart, windowStart + singleMapThreshold}
					thisMapAR := pmaMapAR.Intersect(windowAR)
					if err := mm.as.MapFile(thisMapAR.Start, pma.file, pseg.fileRangeOf(thisMapAR), perms, platformEffect == memmap.PlatformEffectCommit); err != nil {
						return err
					}
					if ctx.Killed() {
						return linuxerr.EINTR
					}
				}
			}
		}
		pseg = pseg.NextSegment()
	}
	return nil
}

// unloadedFaultRangeLocked returns the MemoryFile and the range of it that
// mapASLocked would wait to be loaded, asynchronously from a checkpoint,
// before it maps the faulting page ar on an application fault; or a nil
// MemoryFile if mapASLocked would wait for no page. The caller may wait for
// the range to be loaded once it has unlocked mm.activeMu, holding no
// reference on it: the mm's other tasks may then unmap the pages or copy them
// away, and pages freed meanwhile end the wait
// (pgalloc.MemoryFile.AwaitLoad).
//
// Preconditions:
//   - ar is the page of an application fault.
//   - pseg == mm.pmas.LowerBoundSegment(ar.Start), and its pma holds ar.
//
// +checklocksread:mm.activeMu
func (mm *MemoryManager) unloadedFaultRangeLocked(pseg pmaIterator, ar hostarch.AddrRange) (*pgalloc.MemoryFile, memmap.FileRange) {
	pma := pseg.ValuePtr()
	mf, ok := pma.file.(*pgalloc.MemoryFile)
	if !ok || !mf.IsAsyncLoading() {
		return nil, memmap.FileRange{}
	}
	perms := pma.effectivePerms
	if pma.needCOW {
		perms.Write = false
	}
	if !perms.Any() {
		// mapASLocked maps nothing.
		return nil, memmap.FileRange{}
	}
	fr := pseg.fileRangeOf(pseg.Range().Intersect(mm.mapRangeLocked(pseg, ar, memmap.PlatformEffectDefault)))
	if mf.IsLoaded(fr) {
		return nil, memmap.FileRange{}
	}
	// Record the touch as mapASLocked would have before waiting, so that the
	// working set keeps the order in which the application first touched it.
	mf.RecordTouch(fr)
	return mf, fr
}

// UnmapAddressSpace removes every AddressSpace mapping of mm, keeping its
// pmas: the application's next access to each page faults, and maps it again
// without allocating or copying anything. A MemoryFile recording its working
// set (pgalloc.MemoryFile.StartWorkingSetRecording) so sees every page that
// the application touches from then on, as after a restore, whose
// AddressSpaces start empty.
//
// +checklocksexclude:mm.activeMu
func (mm *MemoryManager) UnmapAddressSpace() {
	mm.activeMu.Lock()
	defer mm.activeMu.Unlock()
	mm.unmapASLocked(mm.applicationAddrRange())
}

// unmapASLocked removes all AddressSpace mappings for addresses in ar.
//
// +checklocksread:mm.activeMu
func (mm *MemoryManager) unmapASLocked(ar hostarch.AddrRange) {
	if ar.Length() == 0 {
		return
	}
	if mm.as == nil {
		// Being called from mm.DecUsers() after AddressSpace release.
		return
	}
	// unmapASLocked doesn't require vmas or pmas to exist for ar, so it can be
	// passed ranges that include addresses that can't be mapped by the
	// application.
	ar = ar.Intersect(mm.applicationAddrRange())
	mm.as.Unmap(ar.Start, uint64(ar.Length()))
}
