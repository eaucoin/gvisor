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

package pgalloc

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"runtime"
	"slices"
	"sort"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
	"gvisor.dev/gvisor/pkg/abi/linux"
	"gvisor.dev/gvisor/pkg/atomicbitops"
	"gvisor.dev/gvisor/pkg/bitmap"
	"gvisor.dev/gvisor/pkg/errors/linuxerr"
	"gvisor.dev/gvisor/pkg/gohacks"
	"gvisor.dev/gvisor/pkg/goid"
	"gvisor.dev/gvisor/pkg/hostarch"
	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/metric"
	"gvisor.dev/gvisor/pkg/ringdeque"
	"gvisor.dev/gvisor/pkg/sentry/checkpoint"
	"gvisor.dev/gvisor/pkg/sentry/memmap"
	pgallocpb "gvisor.dev/gvisor/pkg/sentry/pgalloc/pgalloc_metadata_go_proto"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
	"gvisor.dev/gvisor/pkg/sentry/usage"
	"gvisor.dev/gvisor/pkg/state"
	"gvisor.dev/gvisor/pkg/state/wire"
	"gvisor.dev/gvisor/pkg/sync"
	"gvisor.dev/gvisor/pkg/syncevent"
	"gvisor.dev/gvisor/pkg/timing"
)

// MarkSavable marks f as savable.
func (f *MemoryFile) MarkSavable() {
	f.savable.Store(true)
}

// IsSavable returns true if f is savable.
func (f *MemoryFile) IsSavable() bool {
	return f.savable.Load()
}

// ResourceID returns the resource ID for f.
func (f *MemoryFile) ResourceID() checkpoint.ResourceID {
	return f.opts.ResourceID
}

func (f *MemoryFile) exportMetadataProto() *pgallocpb.MemoryFileMetadataProto {
	pb := &pgallocpb.MemoryFileMetadataProto{
		Version:     checkpointimage.MemoryFileMetadataVersion,
		Subreleased: make(map[uint64]uint64, len(f.subreleased)),
	}
	for k, v := range f.subreleased {
		pb.Subreleased[k] = v
	}
	chunks := f.chunksLoad()
	pb.Chunks = make([]*pgallocpb.ChunkInfoProto, len(chunks))
	for i, c := range chunks {
		pb.Chunks[i] = &pgallocpb.ChunkInfoProto{
			Huge: c.huge,
		}
	}
	for s := f.memAcct.FirstSegment(); s.Ok(); s = s.NextSegment() {
		val := s.Value()
		pb.MemAcct = append(pb.MemAcct, &pgallocpb.MemAcctRangeProto{
			Start:          s.Start(),
			End:            s.End(),
			Kind:           uint32(val.kind),
			MemCgId:        val.memCgID,
			KnownCommitted: val.knownCommitted,
		})
	}
	for s := f.unfreeSmall.FirstSegment(); s.Ok(); s = s.NextSegment() {
		val := s.Value()
		pb.UnfreeSmall = append(pb.UnfreeSmall, &pgallocpb.UnfreeRangeProto{
			Start: s.Start(),
			End:   s.End(),
			Refs:  val.refs,
		})
	}
	for s := f.unfreeHuge.FirstSegment(); s.Ok(); s = s.NextSegment() {
		val := s.Value()
		pb.UnfreeHuge = append(pb.UnfreeHuge, &pgallocpb.UnfreeRangeProto{
			Start: s.Start(),
			End:   s.End(),
			Refs:  val.refs,
		})
	}
	for s := f.unwasteSmall.FirstSegment(); s.Ok(); s = s.NextSegment() {
		pb.UnwasteSmall = append(pb.UnwasteSmall, &pgallocpb.FileRangeProto{
			Start: s.Start(),
			End:   s.End(),
		})
	}
	for s := f.unwasteHuge.FirstSegment(); s.Ok(); s = s.NextSegment() {
		pb.UnwasteHuge = append(pb.UnwasteHuge, &pgallocpb.FileRangeProto{
			Start: s.Start(),
			End:   s.End(),
		})
	}
	return pb
}

// importMetadataProto imports pb into f.
//
// Preconditions: pb has passed checkpointimage.ValidateMemoryFile.
func (f *MemoryFile) importMetadataProto(pb *pgallocpb.MemoryFileMetadataProto) error {
	fileSize := uint64(len(pb.Chunks)) * chunkSize
	if n := len(pb.MemAcct); n != 0 && pb.MemAcct[n-1].End > fileSize {
		return fmt.Errorf("memory accounting range %#x-%#x is beyond the end of the %d chunks", pb.MemAcct[n-1].Start, pb.MemAcct[n-1].End, len(pb.Chunks))
	}
	f.subreleased = make(map[uint64]uint64, len(pb.Subreleased))
	for k, v := range pb.Subreleased {
		f.subreleased[k] = v
	}
	chunks := make([]chunkInfo, len(pb.Chunks))
	for i, c := range pb.Chunks {
		chunks[i] = chunkInfo{
			huge: c.Huge,
		}
	}
	f.chunks.Store(&chunks)

	f.memAcct.RemoveAll()
	for _, s := range pb.MemAcct {
		f.memAcct.InsertRange(memmap.FileRange{Start: s.Start, End: s.End}, memAcctInfo{
			kind:           usage.MemoryKind(s.Kind),
			memCgID:        s.MemCgId,
			knownCommitted: s.KnownCommitted,
		})
	}
	f.unfreeSmall.RemoveAll()
	for _, s := range pb.UnfreeSmall {
		f.unfreeSmall.InsertRange(memmap.FileRange{Start: s.Start, End: s.End}, unfreeInfo{refs: s.Refs})
	}
	f.unfreeHuge.RemoveAll()
	for _, s := range pb.UnfreeHuge {
		f.unfreeHuge.InsertRange(memmap.FileRange{Start: s.Start, End: s.End}, unfreeInfo{refs: s.Refs})
	}
	f.unwasteSmall.RemoveAll()
	for _, s := range pb.UnwasteSmall {
		f.unwasteSmall.InsertRange(memmap.FileRange{Start: s.Start, End: s.End}, unwasteInfo{})
	}
	f.unwasteHuge.RemoveAll()
	for _, s := range pb.UnwasteHuge {
		f.unwasteHuge.InsertRange(memmap.FileRange{Start: s.Start, End: s.End}, unwasteInfo{})
	}
	return nil
}

// SaveOpts provides options to MemoryFile.SaveTo().
type SaveOpts struct {
	// If PagesFile is not nil, then page contents will be written to PagesFile
	// rather than to w.
	PagesFile *AsyncPagesFileSave

	// If ExcludeCommittedZeroPages is true, SaveTo() will scan both committed
	// and possibly-committed pages to find zero pages, whose contents are
	// saved implicitly rather than explicitly to reduce checkpoint size. If
	// ExcludeCommittedZeroPages is false, SaveTo() will scan only
	// possibly-committed pages to find zero pages.
	//
	// Enabling ExcludeCommittedZeroPages will usually increase the time taken
	// by SaveTo() (due to the larger number of pages that must be scanned),
	// but may instead improve SaveTo() and LoadFrom() time, and checkpoint
	// size, if the application has many committed zero pages.
	ExcludeCommittedZeroPages bool

	// If ExitAfterSaving is true, the sentry exits soon after SaveTo()
	// returns, so SaveTo() may leave zero pages that are already committed on
	// the host in place rather than decommit them.
	ExitAfterSaving bool

	// If Base is not nil, SaveTo saves f as a delta of Base, f's part of an
	// image saved earlier: pages whose contents are unchanged since Base was
	// saved refer to Base's data instead of being written to PagesFile. Clean
	// pages (see Dirty) are unchanged by definition (their hash is Base's, and
	// they are not read); others are unchanged if their hash is Base's. (Page hashes are not cryptographic: an application that writes
	// a page colliding with its Base page gets the Base page back on restore,
	// contents that were its own memory when Base was saved.) Base's layer i
	// is layer BaseLayers[i] of the image being saved. Base requires
	// PagesFile and PageHashes.
	Base       *checkpointimage.MemoryFileImage
	BaseLayers []uint32

	// If Dirty is not nil, the pages of f that are not in Dirty are clean:
	// known not to have changed since Base was saved, or since their last
	// copy by Precopy. SaveTo neither reads clean pages nor waits for them to
	// be loaded: if f is still loading pages asynchronously from Base or an
	// image that Base refers to for them, the pages not yet loaded are clean,
	// and SaveTo saves while loading continues. SaveTo reads every other page
	// once it is loaded, waiting for those that are not, such as pages
	// decommitted while their read was in flight. If Dirty is nil, no page is
	// known to be clean. Without Base or Precopy, Dirty has no effect.
	Dirty *DirtySet

	// If PageHashes is true, SaveTo records the page hash (XXH64) of every
	// known-committed page in its record, for an image whose
	// ImageProto.page_hash is checkpointimage.PageHashXXH64:
	// checkpointimage.Writer moves them to the page hashes section of the
	// pages metadata file. Records that are not written through a
	// checkpointimage.Writer, such as a filesystem checkpoint's, have none.
	// PageHashes requires PagesFile.
	PageHashes bool

	// If Precopy is not nil, it is a pre-copy of f to PagesFile, which SaveTo
	// completes: clean pages that Precopy copied refer to their last copy.
	// Pages that Precopy neither copied nor knows to be zero refer to Base.
	Precopy *Precopy

	// If Stats is not nil and PagesFile is not nil, SaveTo adds to it where
	// the pages of f went.
	Stats *SaveStats
}

// SaveStats sums up where MemoryFile.SaveTo put the known-committed pages of
// MemoryFiles that it saved to a pages file, as its log says per MemoryFile.
type SaveStats struct {
	// WrittenBytes is the number of bytes of pages written to the pages file.
	WrittenBytes uint64

	// PrecopiedBytes is the number of bytes of pages that refer to their last
	// copy by SaveOpts.Precopy.
	PrecopiedBytes uint64

	// BaseBytes is the number of bytes of clean pages that refer to
	// SaveOpts.Base's data, and UnchangedByHashBytes the number of bytes of
	// pages that do too since their hash is unchanged.
	BaseBytes            uint64
	UnchangedByHashBytes uint64

	// ZeroBytes is the number of bytes of pages that are recorded as zero
	// rather than written.
	ZeroBytes uint64

	// Extents is the number of extents of the MemoryFiles' pages.
	Extents int

	// The counters of a copy-on-write save (cow.go), for all of its
	// MemoryFiles: CoWCaptures and CoWCapturedBytes are how many writes
	// captured pages before they landed, and how many bytes;
	// CoWStagingWaits is how many times a write waited for captured pages
	// to be written, CoWStagingWaited how long in all, and
	// CoWStagingLongestWait how long one did at most; CoWStagingPeakBytes is
	// the most bytes of buffers that the save held captured pages in, and
	// CoWMetadataBytes the size of its per-page arrays.
	CoWCaptures           uint64
	CoWCapturedBytes      uint64
	CoWStagingWaits       uint64
	CoWStagingWaited      time.Duration
	CoWStagingLongestWait time.Duration
	CoWStagingPeakBytes   uint64
	CoWMetadataBytes      uint64

	// CoWStagingReserveCaptures is how many times a write captured pages
	// into the staging reserve, having waited CoWOpts.StagingWait.
	CoWStagingReserveCaptures uint64
}

// SaveTo writes f's state to the given stream.
//
// If opts.PagesFile is not nil, SaveTo writes f's metadata to w as a
// checkpointimage record, with the extents of its pages in the image's layers
// (layer 0 is opts.PagesFile) and, if opts.PageHashes, their page hashes.
// Otherwise, it writes the metadata, as a record framed as data that is not
// an object of the state file (checkpointimage.WriteStateRecord), followed by
// the pages, framed likewise.
//
// If FreezeForCoWSave froze f, SaveTo saves f's contents at that save point
// (see cow.go) while f's users run.
func (f *MemoryFile) SaveTo(ctx context.Context, w io.Writer, opts *SaveOpts) error {
	if c := f.takeCoWSave(); c != nil {
		return f.cowSaveTo(ctx, w, c, opts)
	}
	if (opts.Base != nil || opts.Precopy != nil) && opts.PagesFile == nil {
		return fmt.Errorf("saving a delta or completing a pre-copy requires a pages file")
	}
	if opts.Base != nil && !opts.PageHashes {
		return fmt.Errorf("saving a delta requires page hashes")
	}
	if opts.PageHashes && opts.PagesFile == nil {
		return fmt.Errorf("page hashes require a pages file")
	}

	// If saving to a pages file, img decides where each known-committed page's
	// data is: written to the pages file, in Base, in Precopy's copies, or
	// nowhere (zero). amfs, which writes the pages, is set below.
	var (
		amfs *asyncMemoryFileSave
		img  *imageSaver
	)
	if opts.PagesFile != nil {
		var err error
		img, err = newImageSaver(f, opts, func(fr memmap.FileRange) uint64 {
			amfs.pf.mu.Lock()
			off := amfs.pf.saveOff
			amfs.pf.unsaved.PushBack(apsRange{
				amfs:      amfs,
				FileRange: fr,
			})
			amfs.pf.saveOff += fr.Length()
			amfs.pf.mu.Unlock()
			amfs.pf.stStatus.Notify(apsSTPending)
			return off
		})
		if err != nil {
			return err
		}
	}

	// Pages still loading are clean unless they were dirtied as they loaded,
	// as decommitting them or a mark coarser than the writes it records does
	// (writing them requires loading them first), so a save with Dirty refers
	// to the data of clean pages in the layers it is loading from instead of
	// waiting for it. Every other page is read, once it is loaded.
	if img == nil || img.dirty == nil {
		if err := f.AwaitLoadAll(); err != nil {
			return fmt.Errorf("previous async page loading failed: %w", err)
		}
	} else if _, err := f.awaitUncleanLoads(img, time.Time{}); err != nil {
		return fmt.Errorf("previous async page loading failed: %w", err)
	}

	// Wait for memory release.
	f.mu.Lock()
	defer f.mu.Unlock()
	for f.haveWaste {
		f.mu.Unlock()
		runtime.Gosched()
		f.mu.Lock()
	}

	// Ensure that there are no pending evictions.
	if len(f.evictable) != 0 {
		panic(fmt.Sprintf("evictions still pending for %d users; call StartEvictions and WaitForEvictions before SaveTo", len(f.evictable)))
	}

	// Register this MemoryFile with async page saving if a pages file has been
	// provided.
	if opts.PagesFile != nil {
		var sf stateio.SourceFile
		if opts.PagesFile.aw.NeedRegisterSourceFD() {
			fileSize := uint64(len(f.chunksLoad())) * chunkSize
			var err error
			sf, err = opts.PagesFile.aw.RegisterSourceFD(int32(f.file.Fd()), fileSize, f.getClientFileRangeSettings(fileSize))
			if err != nil {
				return fmt.Errorf("failed to register MemoryFile with pages file: %w", err)
			}
		}
		amfs = &asyncMemoryFileSave{
			f:  f,
			pf: opts.PagesFile,
			sf: sf,
		}
	}

	// We only want to explicitly include pages containing non-zero bytes in
	// the checkpoint, to reduce the size of the checkpoint and improve restore
	// performance. Scan pages for non-zero bytes and ensure that they are
	// marked known-committed.
	//
	// If async page saving is enabled, emit writes to the pages file during
	// scanning, which is feasible since the pages metadata file and pages file
	// are distinct. If async page saving is disabled, we can't do this since
	// pages would be written to the state file before the metadata needed to
	// determine where to load them to. (We could instead emit one memAcct
	// segment at a time, immediately before the contents of the pages it
	// represents. However, each call to state.Save() writes some overhead
	// (header and type information), which would bloat the state file and slow
	// down loading when the number of memAcct segments is large.)
	timeScanStart := gohacks.Nanotime()
	var (
		allocatedBytes          uint64
		alreadyCommittedBytes   uint64
		newCommittedBytes       uint64
		alreadyUncommittedBytes uint64
		newUncommittedBytes     uint64
		hostHoleBytes           uint64
	)

	// Reading an uncommitted page to determine if it is zero-filled will cause
	// it to become committed. Thus, we need to decommit zero-filled pages that
	// were not previously known to be committed to avoid increasing memory
	// usage during scanning. Batch decommitment of transiently-committed pages
	// to reduce host syscalls.
	var (
		decommitWarnOnce  sync.Once
		decommitPendingFR memmap.FileRange
		decommitCount     uint64
	)
	decommitNow := func(fr memmap.FileRange) {
		decommitCount++
		if err := f.decommitFile(fr); err != nil {
			// This doesn't impact the correctness of saved memory, it just
			// means that we're incrementally more likely to OOM. Complain, but
			// don't abort saving.
			decommitWarnOnce.Do(func() {
				log.Warningf("Decommitting MemoryFile offsets %v while saving failed: %v", fr, err)
			})
		}
	}
	decommitAddPage := func(off uint64) {
		// Invariants:
		// (1) All of decommitPendingFR lies within a single huge page.
		// (2) decommitPendingFR.End is hugepage-aligned iff
		// decommitPendingFR.Length() == 0.
		end := off + uint64(hostarch.PageSize)
		if decommitPendingFR.End == off {
			// Merge with the existing range. By invariants, the page {off,
			// end} must be within the same huge page as the rest of
			// decommitPendingFR.
			decommitPendingFR.End = end
		} else {
			// Decommit the existing range and start a new one.
			if decommitPendingFR.Length() != 0 {
				decommitNow(decommitPendingFR)
			}
			decommitPendingFR = memmap.FileRange{off, end}
		}
		// Maintain invariants by decommitting if we've reached the end of the
		// containing huge page.
		if hostarch.IsHugePageAligned(end) {
			decommitNow(decommitPendingFR)
			decommitPendingFR = memmap.FileRange{}
		}
	}

	// Batch updates to f.memAcct to reduce set mutation overhead.
	//
	// Invariant: If updatePendingFR.Length() != 0, all of updatePendingFR
	// corresponds to a single segment in f.memAcct.
	var (
		updatePendingFR           memmap.FileRange
		updatePendingWasCommitted bool
		updatePendingNowCommitted bool
	)
	updateNow := func(maseg memAcctIterator, fr memmap.FileRange, wasCommitted, nowCommitted bool) memAcctIterator {
		amount := fr.Length()
		if amount == 0 {
			return maseg
		}
		if wasCommitted != nowCommitted {
			maseg = f.memAcct.Isolate(maseg, fr)
			ma := maseg.ValuePtr()
			if nowCommitted {
				ma.knownCommitted = true
				ma.commitSeq = 0
				f.knownCommittedBytes += amount
				if !f.opts.DisableMemoryAccounting {
					usage.MemoryAccounting.Inc(amount, ma.kind, ma.memCgID)
				}
			} else {
				ma.knownCommitted = false
				ma.commitSeq = f.commitSeq
				f.knownCommittedBytes -= amount
				if !f.opts.DisableMemoryAccounting {
					usage.MemoryAccounting.Dec(amount, ma.kind, ma.memCgID)
				}
			}
			maseg = f.memAcct.Unisolate(maseg)
		}
		if nowCommitted && img != nil {
			img.emit(fr)
		}
		return maseg
	}
	// Precondition: maseg.Range().IsSupersetOf(fr).
	// Postcondition: The returned memAcctIterator.Range().IsSupersetOf(fr).
	updateAddRange := func(maseg memAcctIterator, fr memmap.FileRange, wasCommitted, nowCommitted bool) memAcctIterator {
		if updatePendingFR.End == fr.Start && updatePendingWasCommitted == wasCommitted && updatePendingNowCommitted == nowCommitted {
			updatePendingFR.End = fr.End
			return maseg
		}
		if updatePendingFR.Length() != 0 {
			maseg = updateNow(maseg, updatePendingFR, updatePendingWasCommitted, updatePendingNowCommitted)
			if maseg.End() == fr.Start {
				maseg = maseg.NextSegment()
			}
		}
		updatePendingFR = fr
		updatePendingWasCommitted = wasCommitted
		updatePendingNowCommitted = nowCommitted
		return maseg
	}
	updateFlush := func(maseg memAcctIterator) memAcctIterator {
		if updatePendingFR.Length() != 0 {
			maseg = updateNow(maseg, updatePendingFR, updatePendingWasCommitted, updatePendingNowCommitted)
		}
		updatePendingFR = memmap.FileRange{}
		return maseg
	}

	dataSeeker := f.newHostFileDataSeeker()
	// With dataSeeker, every page scanned below is already committed on the
	// host, so keeping committed zero pages in place does not raise memory
	// usage.
	decommitZeroPages := !opts.ExitAfterSaving || dataSeeker == nil
	// f.mu is unlocked below, allowing concurrent calls to f.UpdateUsage() to
	// observe pages that we transiently commit (for comparisons to zero) or
	// leave committed (if opts.ExcludeCommittedZeroPages is true). Set
	// f.isSaving to prevent this.
	if f.isSaving {
		panic(fmt.Sprintf("pgalloc.MemoryFile(%p).SaveTo() called concurrently", f))
	}
	f.isSaving = true
	defer func() { f.isSaving = false }()
	// An f.updateUsageLocked() that is still in progress skips merging the
	// segments it split in f.memAcct, since we hold an iterator into it
	// across f.mu unlocks below.
	f.memAcct.MergeAll()
	// Reset f.commitSeq and memAcctInfo.commitSeq to 0 to make more segments
	// in f.memAcct mergeable. This is safe because f.updateUsageLocked() is
	// excluded by f.isSaving being set to true.
	f.commitSeq = 0
	maseg := f.memAcct.FirstSegment()
	unscannedStart := uint64(0)
	scanRange := func(fr memmap.FileRange, wasCommitted bool) {
		if fr.Length() == 0 {
			return
		}
		f.forEachChunk(fr, func(chunk *chunkInfo, chunkFR memmap.FileRange) bool {
			bs := chunk.sliceAt(chunkFR)
			pageSize := int(hostarch.PageSize)
			for pgoff := 0; pgoff < len(bs); pgoff += pageSize {
				pg := bs[pgoff : pgoff+pageSize]
				off := chunkFR.Start + uint64(pgoff)
				var isZeroed, read bool
				if img != nil && img.isClean(off) {
					// The page is unchanged since Base was saved or since
					// its last copy by Precopy, so it is zero if neither
					// holds data for it. (A clean page that is still loading
					// reads as zeroes.)
					isZeroed = !img.cleanHasData(off)
				} else {
					isZeroed = bytes.Equal(pg, zeroPageBytes[:])
					read = true
				}
				if isZeroed {
					if !wasCommitted {
						alreadyUncommittedBytes += uint64(hostarch.PageSize)
						// Only reading the page may have committed it. A
						// clean page was not read, and decommitting it
						// would destroy any write that dirty tracking
						// missed, in the running sandbox, instead of
						// leaving it to verification and comparisons with
						// full saves.
						if read && decommitZeroPages {
							decommitAddPage(off)
						}
					} else {
						newUncommittedBytes += uint64(hostarch.PageSize)
					}
				} else {
					if !wasCommitted {
						newCommittedBytes += uint64(hostarch.PageSize)
					} else {
						alreadyCommittedBytes += uint64(hostarch.PageSize)
					}
				}
				maseg = updateAddRange(maseg, memmap.FileRange{Start: off, End: off + uint64(hostarch.PageSize)}, wasCommitted, !isZeroed)
			}
			// f.UpdateUsage() may be called concurrently with f.SaveTo();
			// occasionally unlock f.mu to ensure that the former can promptly
			// observe f.isSaving and return. Assume that maseg is not
			// invalidated while f.mu is unlocked, since it should still be the
			// case that nothing is concurrently trying to mutate f.
			f.mu.Unlock()
			f.mu.Lock()
			return true
		})
	}
	scanPossiblyCommittedRange := func(fr memmap.FileRange) error {
		if dataSeeker == nil {
			scanRange(fr, false /* wasCommitted */)
			return nil
		}
		for fr.Length() != 0 {
			data, err := dataSeeker.dataAtOrAfter(fr.Start)
			if err != nil {
				return err
			}
			hole := memmap.FileRange{fr.Start, min(data.Start, fr.End)}
			if hole.Length() != 0 {
				alreadyUncommittedBytes += hole.Length()
				hostHoleBytes += hole.Length()
				maseg = updateAddRange(maseg, hole, false /* wasCommitted */, false /* nowCommitted */)
			}
			dataFR := memmap.FileRange{hole.End, min(data.End, fr.End)}
			scanRange(dataFR, false /* wasCommitted */)
			fr.Start = dataFR.End
		}
		return nil
	}
	var scanErr error
	for maseg.Ok() {
		ma := maseg.ValuePtr()
		if ma.wasteOrReleasing {
			// This shouldn't be possible since we waited for memory release
			// above, and f shouldn't be mutated during saving.
			panic(fmt.Sprintf("found waste or releasing pages %v during pgalloc.MemoryFile.SaveTo()", maseg.Range()))
		}
		fr := maseg.Range()
		if fr.Start < unscannedStart {
			fr.Start = unscannedStart
		}
		unscannedStart = fr.End
		allocatedBytes += fr.Length()
		ma.commitSeq = 0
		wasCommitted := ma.knownCommitted
		switch {
		case scanErr != nil:
			// Keep resetting commitSeq above; the save fails below.
		case wasCommitted && !opts.ExcludeCommittedZeroPages:
			alreadyCommittedBytes += fr.Length()
			maseg = updateAddRange(maseg, fr, true /* wasCommitted */, true /* nowCommitted */)
		case wasCommitted:
			scanRange(fr, true /* wasCommitted */)
		default:
			scanErr = scanPossiblyCommittedRange(fr)
		}
		// We need to flush batched updates to f.memAcct whenever potentially
		// reaching the end of a segment, in order to maintain the invariant
		// that updatePendingFR corresponds to a single segment.
		maseg = updateFlush(maseg)
		// maseg might already include offsets beyond unscannedStart if it was
		// merged with a successor segment.
		if maseg.End() == unscannedStart {
			maseg = maseg.NextSegment()
		}
	}
	if decommitPendingFR.Length() != 0 {
		decommitNow(decommitPendingFR)
		decommitPendingFR = memmap.FileRange{}
	}
	if scanErr != nil {
		return fmt.Errorf("failed to find data ranges in MemoryFile backing file: %w", scanErr)
	}

	durScan := time.Duration(gohacks.Nanotime() - timeScanStart)
	log.Infof("MemoryFile(%p): save scanning took %s for %d allocated bytes: %d bytes of zero pages (%d bytes expected including %d bytes of host holes, decommitted in %d syscalls, + %d bytes new), %d bytes of non-zero pages (%d bytes expected + %d bytes new); ExcludeCommittedZeroPages=%v ExitAfterSaving=%v",
		f,
		durScan,
		allocatedBytes,
		alreadyUncommittedBytes+newUncommittedBytes,
		alreadyUncommittedBytes,
		hostHoleBytes,
		decommitCount,
		newUncommittedBytes,
		alreadyCommittedBytes+newCommittedBytes,
		alreadyCommittedBytes,
		newCommittedBytes,
		opts.ExcludeCommittedZeroPages,
		opts.ExitAfterSaving)

	// Save metadata.
	timeMetadataStart := gohacks.Nanotime()
	pb := f.exportMetadataProto()
	if img != nil {
		img.finish(pb)
		log.Infof("MemoryFile(%p): %d bytes written to the pages file, %d bytes in the base image (+ %d bytes found unchanged by hash), %d bytes pre-copied, %d bytes zero; %d extents; hashed in %s",
			f, img.writtenBytes, img.baseBytes, img.refinedBytes, img.precopyBytes, img.zeroBytes, len(pb.Extents), time.Duration(gohacks.Nanotime()-timeMetadataStart))
		if st := opts.Stats; st != nil {
			st.WrittenBytes += img.writtenBytes
			st.PrecopiedBytes += img.precopyBytes
			st.BaseBytes += img.baseBytes
			st.UnchangedByHashBytes += img.refinedBytes
			st.ZeroBytes += img.zeroBytes
			st.Extents += len(pb.Extents)
		}
	}
	writeRecord := checkpointimage.WriteRecord
	if amfs == nil {
		// The metadata precedes the pages in the state file.
		writeRecord = checkpointimage.WriteStateRecord
	}
	if err := writeRecord(w, pb); err != nil {
		return fmt.Errorf("failed to write metadata: %w", err)
	}
	log.Infof("MemoryFile(%p): saved metadata in %s", f, time.Duration(gohacks.Nanotime()-timeMetadataStart))

	if amfs == nil {
		// Save committed pages.
		ww := wire.Writer{Writer: w}
		timePagesStart := gohacks.Nanotime()
		bytesSaved := uint64(0)
		for maseg := f.memAcct.FirstSegment(); maseg.Ok(); maseg = maseg.NextSegment() {
			if !maseg.ValuePtr().knownCommitted {
				continue
			}
			maFR := maseg.Range()
			// Write a header to distinguish from objects.
			if err := state.WriteHeader(&ww, maFR.Length(), false); err != nil {
				return err
			}
			// Write out data.
			var ioErr error
			f.forEachMappingSlice(maFR, func(s []byte) {
				if ioErr != nil {
					return
				}
				_, ioErr = w.Write(s)
			})
			if ioErr != nil {
				return ioErr
			}
			bytesSaved += maFR.Length()
		}
		durPages := time.Duration(gohacks.Nanotime() - timePagesStart)
		log.Infof("MemoryFile(%p): saved pages in %s (%d bytes, %.3f MB/s)", f, durPages, bytesSaved, float64(bytesSaved)*1e-6/durPages.Seconds())
	}

	return nil
}

// hostFileDataSeeker iterates over the data ranges of a MemoryFile's backing
// file.
type hostFileDataSeeker struct {
	fd   int
	size uint64
	cur  memmap.FileRange
}

// newHostFileDataSeeker returns nil if SEEK_DATA hole-skipping is disabled or
// f's backing file may be on a filesystem whose SEEK_DATA does not report
// dirty page cache pages.
func (f *MemoryFile) newHostFileDataSeeker() *hostFileDataSeeker {
	if f.opts.DisableSeekData {
		return nil
	}
	if f.opts.DiskBackedFile && !f.seekDataReportsDirtyPages() {
		return nil
	}
	return &hostFileDataSeeker{fd: f.FD(), size: f.TotalSize()}
}

// seekDataReportsDirtyPages reports whether SEEK_DATA on f's backing file
// reports dirty page cache pages. This is an allowlist: FUSE forwards SEEK_DATA
// to its server, which has not seen pages that are not written back, and
// fstatfs on overlayfs does not identify the filesystem that answers SEEK_DATA.
func (f *MemoryFile) seekDataReportsDirtyPages() bool {
	var statfs unix.Statfs_t
	if err := unix.Fstatfs(f.FD(), &statfs); err != nil {
		log.Warningf("PERF: MemoryFile(%p): fstatfs failed, scanning all possibly committed pages: %v", f, err)
		return false
	}
	switch statfs.Type {
	case linux.TMPFS_MAGIC, linux.EXT_SUPER_MAGIC, linux.XFS_SUPER_MAGIC, linux.BTRFS_SUPER_MAGIC:
		return true
	default:
		return false
	}
}

// dataAtOrAfter returns the first page-aligned data range at or after off, or
// an empty range at the end of the file if there is none.
//
// Preconditions: off must be >= the off passed to any previous call.
func (d *hostFileDataSeeker) dataAtOrAfter(off uint64) (memmap.FileRange, error) {
	if d.cur.End <= off {
		data, err := unix.Seek(d.fd, int64(off), unix.SEEK_DATA)
		if err == unix.ENXIO {
			d.cur = memmap.FileRange{d.size, d.size}
			return d.cur, nil
		}
		if err != nil {
			return memmap.FileRange{}, fmt.Errorf("SEEK_DATA from %#x: %w", off, err)
		}
		hole, err := unix.Seek(d.fd, data, unix.SEEK_HOLE)
		if err != nil {
			return memmap.FileRange{}, fmt.Errorf("SEEK_HOLE from %#x: %w", data, err)
		}
		if data < int64(off) || uint64(data) >= d.size || hole <= data {
			return memmap.FileRange{}, fmt.Errorf("SEEK_DATA from %#x returned %#x, SEEK_HOLE returned %#x, file size %#x", off, data, hole, d.size)
		}
		d.cur = memmap.FileRange{
			Start: hostarch.PageRoundDown(uint64(data)),
			End:   min(hostarch.MustPageRoundUp(uint64(hole)), d.size),
		}
	}
	return memmap.FileRange{max(off, d.cur.Start), d.cur.End}, nil
}

// AsyncPagesFileSave holds async page saving state for a single pages file.
type AsyncPagesFileSave struct {
	mu apfsMutex

	// saveOff is the offset in the pages file at which the next page to be
	// inserted into unsaved will be saved. saveOff is protected by mu.
	saveOff uint64

	// unsaved tracks pages that have not been saved. unsaved is protected by mu.
	unsaved ringdeque.Deque[apsRange]

	// flushes are the calls to Flush waiting for pages to be written.
	// flushes is protected by mu.
	flushes []apsFlush

	// If exited is true, the async page saver goroutine has exited, with
	// error exitErr. exited and exitErr are protected by mu.
	exited  bool
	exitErr error

	// If abortErr is not nil, the async page saver goroutine exits with it
	// once its in-flight writes end, without making the others (abort).
	// abortErr is protected by mu.
	abortErr error

	// stStatus communicates state from MemoryFile.SaveTo() and its callers to
	// the goroutine.
	stStatus syncevent.Waiter

	// Padding before fields used mostly by the async page saver goroutine:
	_ [hostarch.CacheLineSize]byte

	// bytesSaved is the number of write-completed bytes. bytesSaved is
	// protected by statsMu.
	bytesSaved uint64

	// When async page saving is enabled, MemoryFile.SaveTo() enqueues writes
	// while scanning for zero pages, and skips writing zero pages.
	// Consequently, if MemoryFile.SaveTo() finds a large number of zero pages
	// in close proximity, unsaved may become empty, causing writing to stall
	// and observed write throughput to drop. To differentiate this case from
	// write throughput being limited by I/O limitations, separately record and
	// report throughput for when the I/O queue is full (qavail == 0).
	//
	// bytesFull is the number of write-completed bytes while the I/O queue was
	// full. timeFullStart was the value of gohacks.Nanotime() when the I/O
	// queue last became full; if it is currently not full, timeFullStart is
	// MaxInt64. durFull is the duration elapsed while the I/O queue was full,
	// not counting time elapsed since timeFullStart. These fields are
	// protected by statsMu.
	bytesFull     uint64
	timeFullStart int64
	durFull       time.Duration

	// Following fields are exclusive to the async page saver goroutine.

	doneCallback func(error) // immutable

	// aw is the pages file. aw is immutable.
	aw stateio.AsyncWriter

	// maxWriteBytes is hostarch.PageRoundDown(ar.MaxWriteBytes()), cached to
	// avoid interface method calls and recomputation. maxWriteBytes is
	// immutable.
	maxWriteBytes uint64

	// qavail is unused capacity in aw.
	qavail int

	// Pages file writes are always contiguous, even when the corresponding
	// memmap.FileRanges and mappings are not. If curOp is not nil, it is the
	// current apsOp under construction, and curOpID is its index into ops.
	curOp   *apsOp
	curOpID uint32

	// opsBusy tracks which apsOps in ops are in use (correspond to
	// inflight operations or curOp).
	opsBusy bitmap.Bitmap

	// ops stores all apsOps.
	ops []apsOp

	// If err is not nil, it is the error that has terminated async page
	// saving. Note that unlike AsyncPagesFileLoad.err(),
	// AsyncPagesFileSave.err is never returned to application syscalls and
	// hence is not constrained to being an errno.
	err error
}

// Possible events in AsyncPagesFileSave.stStatus:
const (
	apsSTPending syncevent.Set = 1 << iota
	apsSTDone
	apsSTFlush
)

// apsFlush is a call to Flush, waiting for the first target bytes of the
// pages file to be written, or to push, which does not wait (done is nil).
type apsFlush struct {
	target uint64
	done   chan error
}

// asyncMemoryFileSave holds state for async page saving from a single
// MemoryFile.
type asyncMemoryFileSave struct {
	// Immutable fields:
	f  *MemoryFile
	pf *AsyncPagesFileSave
	sf stateio.SourceFile
}

type apsRange struct {
	amfs *asyncMemoryFileSave
	memmap.FileRange

	// If src is not nil, it holds the contents of the range, src[0] being
	// the byte at Start, which are written from it rather than from the
	// MemoryFile's mappings: the pages captured by a copy-on-write save
	// (cow.go).
	src []byte

	// If release is not nil, it is called with the number of bytes of the
	// range once their write completes, or async page saving ends without
	// writing them.
	release func(uint64)
}

// advance removes the first n bytes from r.
func (r *apsRange) advance(n uint64) {
	r.Start += n
	if r.src != nil {
		r.src = r.src[n:]
	}
}

// apsRelease is a call to an apsRange's release that an apsOp makes once it
// completes.
type apsRelease struct {
	release func(uint64)
	n       uint64
}

// apsOp tracks async page save state corresponding to a single AIO write
// operation.
type apsOp struct {
	// total is the number of bytes to be written by the operation.
	total uint64

	// amfs represents the MemoryFile being saved.
	amfs *asyncMemoryFileSave

	// frs are the MemoryFile ranges being saved.
	frs []memmap.FileRange

	// iovecs contains mappings of frs.
	iovecs []unix.Iovec

	// releases are made once the operation completes.
	releases []apsRelease
}

// StartAsyncPagesFileSave constructs asynchronous saving state for the pages
// file aw. It takes ownership of aw, even if it returns a non-nil error.
func StartAsyncPagesFileSave(aw stateio.AsyncWriter, doneCallback func(error)) (*AsyncPagesFileSave, error) {
	maxWriteBytes := hostarch.PageRoundDown(aw.MaxWriteBytes())
	if maxWriteBytes <= 0 {
		aw.Close()
		return nil, fmt.Errorf("stateio.AsyncWriter.MaxWriteBytes() (%d) must be at least one page)", aw.MaxWriteBytes())
	}
	// Cap maxParallel due to the uint32 range of bitmap.Bitmap.
	maxParallel := min(aw.MaxParallel(), 1<<30)
	apfs := &AsyncPagesFileSave{
		timeFullStart: math.MaxInt64,
		doneCallback:  doneCallback,
		aw:            aw,
		maxWriteBytes: maxWriteBytes,
		qavail:        maxParallel,
		opsBusy:       bitmap.New(uint32(maxParallel)),
		ops:           make([]apsOp, maxParallel),
	}
	// Mark ops in opsBusy that don't actually exist as permanently busy.
	for i, n := maxParallel, apfs.opsBusy.Size(); i < n; i++ {
		apfs.opsBusy.Add(uint32(i))
	}
	// Pre-allocate slices in ops.
	maxRanges := aw.MaxRanges()
	for i := range apfs.ops {
		op := &apfs.ops[i]
		op.frs = make([]memmap.FileRange, 0, maxRanges)
		op.iovecs = make([]unix.Iovec, 0, maxRanges)
	}
	apfs.stStatus.Init()
	go apfs.main()
	return apfs, nil
}

// MemoryFilesDone must be called after calling SaveTo() for all MemoryFiles
// saving to apfs. MemoryFilesDone may be called multiple times; subsequent
// calls have no effect.
func (apfs *AsyncPagesFileSave) MemoryFilesDone() {
	apfs.stStatus.Notify(apsSTDone)
}

// PagesFileOffset returns the offset into the pages file of the next page to
// be written.
func (apfs *AsyncPagesFileSave) PagesFileOffset() uint64 {
	return apfs.saveOff
}

// Flush waits until every page enqueued so far is written, and returns the
// error that terminated async page saving, if any.
func (apfs *AsyncPagesFileSave) Flush() error {
	apfs.mu.Lock()
	if apfs.exited {
		err := apfs.exitErr
		if err == nil && apfs.bytesSaved < apfs.saveOff {
			err = errAPFSCompleted
		}
		apfs.mu.Unlock()
		return err
	}
	if apfs.bytesSaved >= apfs.saveOff {
		apfs.mu.Unlock()
		return nil
	}
	done := make(chan error, 1)
	apfs.flushes = append(apfs.flushes, apsFlush{target: apfs.saveOff, done: done})
	apfs.mu.Unlock()
	apfs.stStatus.Notify(apsSTFlush)
	return <-done
}

// abort ends async page saving with err as soon as the writes in flight end:
// the pages enqueued and not yet being written are not written, their ranges
// released. A save that failed calls it, so that it does not wait for the
// pages it will not use to be written.
func (apfs *AsyncPagesFileSave) abort(err error) {
	apfs.mu.Lock()
	if !apfs.exited && apfs.abortErr == nil {
		apfs.abortErr = err
	}
	apfs.mu.Unlock()
	apfs.stStatus.Notify(apsSTFlush)
}

// push has every page enqueued so far written, as Flush does, without waiting
// for them: a write that they do not fill is made rather than held for more
// pages.
func (apfs *AsyncPagesFileSave) push() {
	apfs.mu.Lock()
	if apfs.exited || apfs.bytesSaved >= apfs.saveOff {
		apfs.mu.Unlock()
		return
	}
	apfs.flushes = append(apfs.flushes, apsFlush{target: apfs.saveOff})
	apfs.mu.Unlock()
	apfs.stStatus.Notify(apsSTFlush)
}

// errAPFSCompleted is returned by Flush when async page saving completed,
// after MemoryFilesDone, before writing the pages it waits for.
var errAPFSCompleted = errors.New("async page saving completed before all pages were written")

// completeFlushesLocked completes the calls to Flush whose pages are written,
// or all of them with err if err is not nil.
//
// Preconditions: apfs.mu must be locked.
func (apfs *AsyncPagesFileSave) completeFlushesLocked(err error) {
	waiting := apfs.flushes[:0]
	for _, fl := range apfs.flushes {
		if err != nil {
			if fl.done != nil {
				fl.done <- err
			}
		} else if apfs.bytesSaved >= fl.target {
			if fl.done != nil {
				fl.done <- nil
			}
		} else {
			waiting = append(waiting, fl)
		}
	}
	apfs.flushes = waiting
}

func (apfs *AsyncPagesFileSave) canEnqueue() bool {
	return apfs.qavail > 0
}

// Preconditions: apfs.canEnqueue() == true.
func (apfs *AsyncPagesFileSave) enqueueCurOp() {
	if apfs.qavail <= 0 {
		panic("queue full")
	}
	op := apfs.curOp
	if op.total == 0 {
		panic("invalid write of 0 bytes")
	}
	if op.total > apfs.maxWriteBytes {
		panic(fmt.Sprintf("write of %d bytes exceeds per-write limit of %d bytes", op.total, apfs.maxWriteBytes))
	}

	apfs.qavail--
	apfs.curOp = nil
	if len(op.frs) == 1 && len(op.iovecs) == 1 {
		// Perform a non-vectorized write to save an indirection (and possible
		// userspace-to-kernelspace copy) in the AsyncWriter implementation.
		apfs.aw.AddWrite(int(apfs.curOpID), op.amfs.sf, op.frs[0], stateio.SliceFromIovec(op.iovecs[0]))
	} else {
		apfs.aw.AddWritev(int(apfs.curOpID), op.total, op.amfs.sf, op.frs, op.iovecs)
	}
}

// Preconditions:
// - apfs.canEnqueue() == true.
// - mfr.Length() > 0.
// - mfr must be page-aligned.
func (apfs *AsyncPagesFileSave) enqueueRange(mfr apsRange) uint64 {
	for {
		if apfs.curOp == nil {
			id, err := apfs.opsBusy.FirstZero(0)
			if err != nil {
				panic(fmt.Sprintf("all ops busy with qavail=%d: %v", apfs.qavail, err))
			}
			apfs.opsBusy.Add(id)
			op := &apfs.ops[id]
			op.total = 0
			op.frs = op.frs[:0]
			op.iovecs = op.iovecs[:0]
			op.releases = op.releases[:0]
			apfs.curOp = op
			apfs.curOpID = id
		}
		n := apfs.combine(mfr)
		if n > 0 {
			return n
		}
		// Flush the existing (conflicting) op and try again with a new one.
		apfs.enqueueCurOp()
		if !apfs.canEnqueue() {
			return 0
		}
	}
}

// combine adds as much of the given save as possible to apfs.curOp and returns
// the number of bytes added.
//
// Preconditions:
// - mfr.Length() > 0.
// - mfr must be page-aligned.
func (apfs *AsyncPagesFileSave) combine(mfr apsRange) uint64 {
	op := apfs.curOp
	if op.total != 0 {
		if op.amfs != mfr.amfs {
			// Differing MemoryFile.
			return 0
		}
		if len(op.frs) == cap(op.frs) && op.frs[len(op.frs)-1].End != mfr.Start {
			// Non-contiguous in the MemoryFile, and we're out of space for
			// FileRanges.
			return 0
		}
	}

	// Apply direct length limits.
	n := mfr.Length()
	if op.total+n >= apfs.maxWriteBytes {
		n = apfs.maxWriteBytes - op.total
	}
	if n == 0 {
		return 0
	}
	mfr.End = mfr.Start + n

	// Collect iovecs, which may further limit length.
	n = 0
	forEachSlice := mfr.amfs.f.forEachMappingSlice
	if mfr.src != nil {
		forEachSlice = func(fr memmap.FileRange, fn func([]byte)) {
			fn(mfr.src[:fr.Length()])
		}
	}
	forEachSlice(mfr.FileRange, func(bs []byte) {
		if len(op.iovecs) > 0 {
			if canMergeIovecAndSlice(op.iovecs[len(op.iovecs)-1], bs) {
				op.iovecs[len(op.iovecs)-1].Len += uint64(len(bs))
				n += uint64(len(bs))
				return
			}
			if len(op.iovecs) == cap(op.iovecs) {
				return
			}
		}
		op.iovecs = append(op.iovecs, unix.Iovec{
			Base: &bs[0],
			Len:  uint64(len(bs)),
		})
		n += uint64(len(bs))
	})
	if n == 0 {
		return 0
	}
	mfr.End = mfr.Start + n

	// With the length decided, finish updating op.
	if op.total == 0 {
		op.amfs = mfr.amfs
	}
	op.total += n
	if len(op.frs) > 0 && op.frs[len(op.frs)-1].End == mfr.Start {
		op.frs[len(op.frs)-1].End = mfr.End
	} else {
		op.frs = append(op.frs, mfr.FileRange)
	}
	if mfr.release != nil {
		op.releases = append(op.releases, apsRelease{mfr.release, n})
	}
	return n
}

func (apfs *AsyncPagesFileSave) main() {
	defer func() {
		if apfs.err != nil {
			log.Warningf("Async page saving failed: %v", apfs.err)
		}
		apfs.mu.Lock()
		apfs.exited = true
		apfs.exitErr = apfs.err
		if apfs.err != nil {
			apfs.completeFlushesLocked(apfs.err)
		} else {
			apfs.completeFlushesLocked(errAPFSCompleted)
		}
		// Writes that will not be made release their ranges.
		var releases []apsRelease
		for i := range apfs.ops {
			releases = append(releases, apfs.ops[i].releases...)
			apfs.ops[i].releases = nil
		}
		for !apfs.unsaved.Empty() {
			if r := apfs.unsaved.PeekFrontPtr(); r.release != nil {
				releases = append(releases, apsRelease{r.release, r.Length()})
			}
			apfs.unsaved.RemoveFront()
		}
		apfs.mu.Unlock()
		if err := apfs.aw.Close(); err != nil {
			// Saving success is independent of err, so log it rather than
			// propagating it.
			log.Warningf("Async page saving: stateio.AsyncWriter.Close failed: %v", err)
		}
		for _, r := range releases {
			r.release(r.n)
		}
		if apfs.doneCallback != nil {
			apfs.doneCallback(apfs.err)
		}
	}()

	maxParallel := apfs.aw.MaxParallel()
	// Storage reused between main loop iterations:
	var completions []stateio.Completion

	// Don't start timing until we have pages to save.
	apfs.stStatus.Wait()
	timeStart := gohacks.Nanotime()
	if log.IsLogging(log.Debug) {
		log.Debugf("Async page saving started")
		progressTicker := time.NewTicker(5 * time.Second)
		progressStopC := make(chan struct{})
		defer func() { close(progressStopC) }()
		go func() {
			timeLast := timeStart
			bytesSavedLast := uint64(0)
			for {
				select {
				case <-progressStopC:
					progressTicker.Stop()
					return
				case <-progressTicker.C:
					// Take a snapshot of our progress.
					apfs.mu.Lock()
					bytesSaved := apfs.bytesSaved
					bytesFull := apfs.bytesFull
					timeFullStart := apfs.timeFullStart
					durFull := apfs.durFull
					apfs.mu.Unlock()
					now := gohacks.Nanotime()
					durTotal := time.Duration(now - timeStart)
					if timeFullStart < now {
						durFull += time.Duration(now - timeFullStart)
					}
					durDelta := time.Duration(now - timeLast)
					bytesSavedDelta := bytesSaved - bytesSavedLast
					bandwidthTotal := float64(bytesSaved) * 1e-6 / durTotal.Seconds()
					bandwidthFull := float64(bytesFull) * 1e-6 / durFull.Seconds()
					bandwidthSinceLast := float64(bytesSavedDelta) * 1e-6 / durDelta.Seconds()
					log.Infof("Async page saving in progress for %s (%d bytes, %.3f MB/s); queue full for %s (%d bytes, %.3f MB/s); since last update %s ago: %d bytes, %.3f MB/s",
						durTotal.Round(time.Millisecond),
						bytesSaved,
						bandwidthTotal,
						durFull.Round(time.Millisecond),
						bytesFull,
						bandwidthFull,
						durDelta.Round(time.Millisecond),
						bytesSavedDelta,
						bandwidthSinceLast)
					timeLast = now
					bytesSavedLast = bytesSaved
				}
			}
		}()
	}

	prevFull := false
	for {
		// Enqueue as many writes as possible.
		if !apfs.canEnqueue() {
			panic("main loop invariant failed")
		}
		apfs.mu.Lock()
		if err := apfs.abortErr; err != nil {
			// The writes that will not be made release their ranges, as
			// the deferred function does once in-flight writes end.
			apfs.mu.Unlock()
			apfs.err = err
			return
		}
		apfs.aw.Reserve(apfs.saveOff)
		for !apfs.unsaved.Empty() {
			mfr := apfs.unsaved.PeekFrontPtr()
			n := apfs.enqueueRange(*mfr)
			if n == mfr.Length() {
				apfs.unsaved.RemoveFront()
			} else if n != 0 {
				mfr.advance(n)
			} else {
				break
			}
			if !apfs.canEnqueue() {
				break
			}
		}
		full := apfs.qavail == 0
		if full && !prevFull {
			apfs.timeFullStart = gohacks.Nanotime()
		} else if !full && prevFull {
			apfs.durFull += time.Duration(gohacks.Nanotime() - apfs.timeFullStart)
			apfs.timeFullStart = math.MaxInt64
		}
		prevFull = full
		flushing := len(apfs.flushes) != 0
		apfs.mu.Unlock()
		// Don't flush pending op unless it's the last one, or a call to Flush
		// waits for it; this differs from async page loading since writers
		// are likely to be more sensitive to write size than readers are to
		// read size, and saving is less latency-sensitive that loading.
		if apfs.curOp != nil && (flushing || apfs.stStatus.Pending()&apsSTDone != 0) {
			apfs.enqueueCurOp()
		}

		if apfs.qavail == maxParallel {
			// We are out of work to do.
			ev := apfs.stStatus.Wait()
			if ev&apsSTPending != 0 {
				// We may have raced with MemoryFile.SaveTo() inserting into
				// apfs.unsaved.
				apfs.stStatus.Ack(apsSTPending)
				continue
			}
			if ev&apsSTFlush != 0 {
				// A call to Flush may wait for the pending op.
				apfs.stStatus.Ack(apsSTFlush)
				continue
			}
			if ev&apsSTDone != 0 {
				if apfs.curOp != nil {
					// Enqueue and complete the final write before finalizing.
					continue
				}
				if err := apfs.aw.Finalize(); err != nil {
					apfs.err = fmt.Errorf("stateio.AsyncWriter.Finalize failed: %w", err)
					return
				}
				// Successfully completed all saving for all MemoryFiles.
				durTotal := time.Duration(gohacks.Nanotime() - timeStart)
				apfs.mu.Lock()
				bytesTotal := apfs.bytesSaved
				bytesFull := apfs.bytesFull
				durFull := apfs.durFull
				apfs.mu.Unlock()
				bandwidthTotal := float64(bytesTotal) * 1e-6 / durTotal.Seconds()
				bandwidthFull := float64(bytesFull) * 1e-6 / durFull.Seconds()
				log.Infof("Async page saving completed in %s (%d bytes, %.3f MB/s); queue full for %s (%d bytes, %.3f MB/s)",
					durTotal.Round(time.Millisecond),
					bytesTotal,
					bandwidthTotal,
					durFull.Round(time.Millisecond),
					bytesFull,
					bandwidthFull)
				return
			}
			panic(fmt.Sprintf("unknown events in stStatus: %#x", ev))
		}

		// Wait for any number of writes to complete.
		var err error
		completions, err = apfs.aw.Wait(completions[:0], 1 /* minCompletions */)
		if err != nil {
			apfs.err = fmt.Errorf("stateio.AsyncWriter.Wait failed: %w", err)
			return
		}

		// Process completions.
		var releases []apsRelease
		apfs.mu.Lock()
		for _, c := range completions {
			op := &apfs.ops[c.ID]
			apfs.opsBusy.Remove(uint32(c.ID))
			apfs.qavail++
			if c.Err != nil {
				apfs.mu.Unlock()
				apfs.err = fmt.Errorf("write for MemoryFile(%p) pages %v failed: %w", op.amfs.f, op.frs, c.Err)
				return
			}
			if c.N != op.total {
				apfs.mu.Unlock()
				apfs.err = fmt.Errorf("write for MemoryFile(%p) pages %v (total %d bytes) returned %d bytes", op.amfs.f, op.frs, op.total, c.N)
				return
			}
			apfs.bytesSaved += op.total
			if full {
				apfs.bytesFull += op.total
			}
		}
		for _, c := range completions {
			op := &apfs.ops[c.ID]
			releases = append(releases, op.releases...)
			op.releases = op.releases[:0]
		}
		apfs.completeFlushesLocked(nil)
		apfs.mu.Unlock()
		for _, r := range releases {
			r.release(r.n)
		}
	}
}

// LoadOpts provides options to MemoryFile.LoadFrom().
type LoadOpts struct {
	// Image is the image-level metadata of the image being loaded.
	Image *pgallocpb.ImageProto

	// If PagesFiles is not empty, page contents will be read from the pages
	// files of the image's layers, PagesFiles[i] being layer i's, rather than
	// from r.
	//
	// Reading from PagesFiles may continue after LoadFrom returns. If
	// DoneCallback is not nil, it will be called when reading for this
	// MemoryFile completes. DoneCallback will be called whether or not
	// LoadFrom returns a non-nil error.
	PagesFiles   []*AsyncPagesFileLoad
	DoneCallback func(error)

	// Optional timeline for the restore process.
	// If async page loading is enabled, a forked timeline will be created, so
	// ownership of this timeline remains in the hands of the caller of
	// LoadFrom.
	Timeline *timing.Timeline

	// If WorkingSet is true, the image's working set (Image.WorkingSet), if
	// any, is the MemoryFile's (see MemoryFile.SetWorkingSet), and async page
	// loading reads its pages before the other pages of each pages file, as
	// Prefetch decides.
	WorkingSet bool
	Prefetch   PrefetchPolicy
}

// PrefetchPolicy is how async page loading reads the working set of a
// MemoryFile.
type PrefetchPolicy int

const (
	// PrefetchAuto reads the working set first from a pages file that serves
	// reads in parallel, unless it delivers all of its pages within
	// aplPrefetchMinLoadTime.
	PrefetchAuto PrefetchPolicy = iota

	// PrefetchOff reads the pages that no one waits for in pages file order.
	PrefetchOff
)

// aplPrefetchMinLoadTime is the time to load a pages file below which
// reading its working set first cannot shorten waits enough to be worth its
// smaller, scattered reads: restores of images loading whole within
// 0.15-0.35 s gained nothing from it (gvisor-work experiment 08).
const aplPrefetchMinLoadTime = 300 * time.Millisecond

// LoadFrom loads MemoryFile state from the given stream.
func (f *MemoryFile) LoadFrom(ctx context.Context, r io.Reader, opts *LoadOpts) (err error) {
	mfTimeline := opts.Timeline.Fork(fmt.Sprintf("mf:%p", f)).Lease()
	defer mfTimeline.End()

	// doneCallback is called when LoadFrom returns, unless async page loading
	// takes it over.
	doneCallback := opts.DoneCallback
	defer func() {
		if doneCallback != nil {
			doneCallback(err)
		}
	}()

	// Load metadata.
	timeMetadataStart := gohacks.Nanotime()
	inline := len(opts.PagesFiles) == 0
	if !inline && len(opts.PagesFiles) != len(opts.Image.GetLayers()) {
		return fmt.Errorf("%d pages files for an image of %d layers", len(opts.PagesFiles), len(opts.Image.GetLayers()))
	}
	var pb pgallocpb.MemoryFileMetadataProto
	readRecord := checkpointimage.ReadRecord
	if inline {
		readRecord = checkpointimage.ReadStateRecord
	}
	if err := readRecord(r, &pb, checkpointimage.MaxBodySize); err != nil {
		return fmt.Errorf("failed to read metadata: %w", err)
	}
	if err := checkpointimage.ValidateMemoryFile(&pb, opts.Image, inline); err != nil {
		return err
	}
	if err := f.importMetadataProto(&pb); err != nil {
		return fmt.Errorf("failed to import metadata: %w", err)
	}
	if opts.WorkingSet {
		f.SetWorkingSet(opts.Image.GetWorkingSet())
	}
	chunks := f.chunksLoad()
	if f.dirty.tracked.Load() {
		// Dirty tracking was enabled before the metadata was loaded.
		f.mu.Lock()
		f.dirty.growLocked(len(chunks))
		f.mu.Unlock()
	}
	mfTimeline.Reached("metadata loaded")
	log.Infof("MemoryFile(%p): loaded metadata in %s", f, time.Duration(gohacks.Nanotime()-timeMetadataStart))

	fileSize := uint64(len(chunks)) * chunkSize
	if err := f.file.Truncate(int64(fileSize)); err != nil {
		return fmt.Errorf("failed to truncate MemoryFile: %w", err)
	}
	// Obtain chunk mappings, then madvise them concurrently with loading data.
	var (
		madviseEnd  atomicbitops.Uint64
		madviseChan = make(chan struct{}, 1)
		madviseWG   sync.WaitGroup
	)
	if len(chunks) != 0 {
		m, _, errno := unix.Syscall6(
			unix.SYS_MMAP,
			0,
			uintptr(fileSize),
			unix.PROT_READ|unix.PROT_WRITE,
			unix.MAP_SHARED,
			f.file.Fd(),
			0)
		if errno != 0 {
			return fmt.Errorf("failed to mmap MemoryFile: %w", errno)
		}
		mfTimeline.Reached("mmaped chunks")
		for i := range chunks {
			chunk := &chunks[i]
			chunk.mapping = m
			m += chunkSize
		}
		madviseWG.Add(1)
		go func() {
			defer madviseWG.Done()
			for i := range chunks {
				chunk := &chunks[i]
				f.madviseChunkMapping(chunk.mapping, chunkSize, chunk.huge)
				madviseEnd.Add(chunkSize)
				select {
				case madviseChan <- struct{}{}:
				default:
				}
			}
		}()
	}
	defer madviseWG.Wait()
	// Wait for all chunks spanned by fr to be madvised.
	awaitMadvise := func(fr memmap.FileRange) {
		for madviseEnd.Load() < fr.End {
			<-madviseChan
		}
	}

	// Account for restored pages. We need to do this here since these
	// segments are marked as "known committed", and will be skipped over on
	// accounting scans.
	for maseg := f.memAcct.FirstSegment(); maseg.Ok(); maseg = maseg.NextSegment() {
		if ma := maseg.ValuePtr(); ma.knownCommitted {
			amount := maseg.Range().Length()
			f.knownCommittedBytes += amount
			if !f.opts.DisableMemoryAccounting {
				usage.MemoryAccounting.Inc(amount, ma.kind, ma.memCgID)
			}
		}
	}

	timePagesStart := gohacks.Nanotime()
	if inline {
		// Load committed pages.
		wr := wire.Reader{Reader: r}
		for maseg := f.memAcct.FirstSegment(); maseg.Ok(); maseg = maseg.NextSegment() {
			if !maseg.ValuePtr().knownCommitted {
				continue
			}
			maFR := maseg.Range()
			awaitMadvise(maFR)
			// Verify header.
			length, object, err := state.ReadHeader(&wr)
			if err != nil {
				return fmt.Errorf("failed to read header: %w", err)
			}
			if object {
				// Not expected.
				return fmt.Errorf("unexpected object")
			}
			if length != maFR.Length() {
				// Size mismatch.
				return fmt.Errorf("mismatched segment: expected %d, got %d", maFR.Length(), length)
			}
			// Read data.
			var ioErr error
			f.forEachMappingSlice(maFR, func(s []byte) {
				if ioErr != nil {
					return
				}
				_, ioErr = io.ReadFull(r, s)
			})
			if ioErr != nil {
				return fmt.Errorf("failed to read pages: %w", ioErr)
			}
		}
		durPages := time.Duration(gohacks.Nanotime() - timePagesStart)
		log.Infof("MemoryFile(%p): loaded pages in %s (%d bytes, %.3f MB/s)", f, durPages, f.knownCommittedBytes, float64(f.knownCommittedBytes)*1e-6/durPages.Seconds())
		return nil
	}

	// Register this MemoryFile with async page loading from the pages file of
	// each layer that holds some of its pages.
	loadMapping, err := f.mapLoadMapping(chunks, fileSize)
	if err != nil {
		return err
	}
	loads, err := f.startAsyncLoads(&pb, opts.PagesFiles, fileSize, loadMapping, doneCallback, mfTimeline.Transfer())
	if err != nil {
		return err
	}
	doneCallback = nil
	defer loads.lfDone()

	// Record where to read data. Data is read into the MemoryFile only after
	// its chunks have been madvised.
	minUnloadedInit := make([]bool, len(loads.amfls))
	for _, e := range pb.Extents {
		fr := memmap.FileRange{Start: e.Start, End: e.End}
		awaitMadvise(fr)
		amfl := loads.amfls[e.Layer]
		amfl.pf.mu.Lock()
		if !minUnloadedInit[e.Layer] {
			minUnloadedInit[e.Layer] = true
			amfl.minUnloaded.Store(fr.Start)
		}
		amfl.unloaded.InsertRange(fr, aplUnloadedInfo{
			off: e.Offset,
		})
		amfl.pf.bytesTotal += fr.Length()
		amfl.pf.mu.Unlock()
	}
	if ws := opts.Image.GetWorkingSet(); opts.WorkingSet && ws != nil && opts.Prefetch != PrefetchOff {
		loads.setPrefetch(ws, pb.Extents)
	}
	// Let each layer's loader read the pages it holds in pages file order.
	for _, amfl := range loads.amfls {
		if amfl != nil {
			amfl.startSweep(pb.Extents)
		}
	}
	durPages := time.Duration(gohacks.Nanotime() - timePagesStart)
	log.Infof("MemoryFile(%p): loaded %d extents in %s; async loading %d bytes from %d layers", f, len(pb.Extents), durPages, f.knownCommittedBytes, loads.layers())
	return nil
}

// Metrics of async page loading, so that its users can tell how long their
// applications waited for pages, as QEMU reports postcopy "blocktime". They
// are updated when loading from a pages file ends.
var (
	asyncLoadWaits = metric.MustCreateNewUint64Metric("/checkpoint/async_load_waits", metric.Uint64Metadata{
		Cumulative:  true,
		Description: "Number of times application threads or the sentry waited for pages that a background restore had not loaded yet.",
	})
	asyncLoadWaitBytes = metric.MustCreateNewUint64Metric("/checkpoint/async_load_wait_bytes", metric.Uint64Metadata{
		Cumulative:  true,
		Description: "Bytes of pages that application threads or the sentry waited for while a background restore loaded them.",
	})
	asyncLoadWaitNanoseconds = metric.MustCreateNewUint64Metric("/checkpoint/async_load_wait_nanoseconds", metric.Uint64Metadata{
		Cumulative:  true,
		Description: "Total time that application threads or the sentry waited for pages that a background restore loaded, summed over the waits.",
	})
)

// AsyncPagesFileLoad holds async page loading state for a single pages file.
type AsyncPagesFileLoad struct {
	mu apflMutex

	// If errVal is not nil, it is an error that has terminated asynchronous
	// page loading. errVal can only be set by the async page loader goroutine,
	// and can only transition from nil to non-nil once, after which it is
	// immutable. errVal is stored with mu locked.
	errVal atomic.Value

	// priority contains possibly-unstarted ranges with at least one waiter.
	// priority is protected by mu.
	priority ringdeque.Deque[aplFileRange]

	// If throttled is true, a read of pages without waiters starts only when
	// no other read is in flight.
	throttled atomicbitops.Bool

	// hold, if not nil, holds back reads of pages without waiters outside the
	// working set (see LoadHold). hold is immutable.
	hold *LoadHold

	// wake is notified when a range is added to priority, so that the async
	// page loader goroutine enqueues its read without waiting for an inflight
	// read to complete, if ar implements stateio.WaitOrAsyncReader. wake is
	// immutable.
	wake chan struct{}

	// lfStatus communicates MemoryFile.LoadFrom() state to the async page
	// loader goroutine.
	lfStatus syncevent.Waiter

	// failReason, once not nil, is why FailAsyncPageLoads asked the async
	// page loader goroutine to end loading as a failed read does; failC is
	// closed then, so that the goroutine stops waiting for reads in flight to
	// complete (see main). failReason and failC are set once, by failOnce.
	// failC is immutable.
	failReason atomic.Pointer[string]
	failC      chan struct{}
	failOnce   sync.Once

	// endedByFail is true once the async page loader goroutine ended
	// loading for failReason; ended is closed as the goroutine ends. ended
	// is immutable.
	endedByFail atomicbitops.Bool
	ended       chan struct{}

	// Padding before state used mostly by the async page loader goroutine:
	_ [hostarch.CacheLineSize]byte

	// amfls tracks MemoryFiles that are currently loading from the pages file.
	// amfls is protected by amflsMu.
	amflsMu amflsMutex
	amfls   asyncMemoryFileLoadList

	// numWaiters is the current number of waiting waiters. numWaiters is
	// protected by mu.
	numWaiters int

	// totalWaiters is the number of waiters that have ever waited for pages
	// from this pages file. totalWaiters is protected by mu.
	totalWaiters int

	// timeStartWaiters was the value of aplNanotime() when numWaiters
	// most recently transitioned from 0 to 1. If numWaiters is 0,
	// timeStartWaiters is MaxInt64. timeStartWaiters is protected by mu.
	timeStartWaiters int64

	// nsWaitedOne is the duration for which at least one waiter was waiting
	// for a load. nsWaitedTotal is the duration for which waiters were waiting
	// for loads, summed across all waiters. bytesWaited is the number of bytes
	// for which at least one waiter waited. These fields are protected by mu.
	durWaitedOne   time.Duration
	durWaitedTotal time.Duration
	bytesWaited    uint64

	// bytesLoaded is the number of bytes that have been loaded so far.
	// bytesLoaded is protected by mu.
	bytesLoaded uint64

	// stats describes the loading once it has completed. stats is protected
	// by mu.
	stats AsyncPagesFileLoadStats

	// bytesTotal is the number of bytes that the MemoryFiles registered so
	// far load from the pages file, counted as their pages join the unloaded
	// sets, before any of their loads can be canceled, and prefetchTotal the
	// number of bytes of their working sets. bytesCanceled is the number of
	// bytes of bytesTotal that no read loads, their pages freed or decommitted
	// before their read started, which bytesTotal no longer counts. These
	// fields are protected by mu.
	bytesTotal    uint64
	prefetchTotal uint64
	bytesCanceled uint64

	// Following fields are exclusive to the async page loader goroutine.

	timeline     *timing.Timeline // immutable
	doneCallback func(error)      // immutable

	// ar is the pages file. ar is immutable.
	ar stateio.AsyncReader

	// waitOr is ar if it implements stateio.WaitOrAsyncReader, and nil
	// otherwise. waitOr is immutable.
	waitOr stateio.WaitOrAsyncReader

	// retrying is ar if it implements stateio.RetryingAsyncReader, and nil
	// otherwise. Unlike ar, it may be used by any goroutine
	// (CurrentAsyncPageLoadProgress). retrying is immutable.
	retrying stateio.RetryingAsyncReader

	// kinds is ar if it implements stateio.KindAsyncReader, which is told
	// whether each read is awaited or made in the background, and nil
	// otherwise. kinds is immutable.
	kinds stateio.KindAsyncReader

	// If trace is true, each read is logged as it completes
	// (AsyncPagesFileLoadOpts.Trace). trace is immutable.
	trace bool

	// parallelReads is the number of reads that ar serves at once, each at
	// the rate of one alone, if it implements stateio.ParallelAsyncReader,
	// and 0 otherwise. parallelReads is immutable.
	parallelReads uint64

	// maxReadBytes is hostarch.PageRoundDown(ar.MaxReadBytes()), cached to
	// avoid interface method calls and recomputation. maxReadBytes is
	// immutable.
	maxReadBytes uint64

	// discard is the memory that reads put the bytes of the gaps they read
	// through, and drop, into (see appendGap): a slot of discardSlot bytes per
	// op, standing for the same slot of the bytes to discard past each
	// MemoryFile's that it registered with ar. discard and discardSlot are
	// immutable.
	discard     []byte
	discardSlot uint64

	// qavail is unused capacity in ar.
	qavail int

	// bgInflight is the number of bytes of background reads (reads of pages
	// that had no waiters when they were enqueued) in flight. bgBudget bounds
	// it.
	bgInflight uint64
	bgBudget   aplBackgroundBudget

	// awaitedInflight is the number of awaited reads (reads of pages that had
	// waiters when they were enqueued) in flight.
	awaitedInflight int

	// yield has background reads yield to awaited ones.
	yield aplYield

	// prefetch is true once the loader decided to read the working sets of
	// the MemoryFiles first (see decidePrefetch), and prefetched is the
	// number of bytes of background reads of working sets.
	prefetch   bool
	prefetched uint64

	// The first round is the background reads issued before one of them
	// completed: firstRoundReads of them, the first issued at
	// firstRoundStart, of which firstRoundDone, totalling firstRoundBytes,
	// have completed. firstRoundClosed is true once one of them completed.
	// Their bytes over the time they took are the bandwidth of the pages file
	// with as many reads in flight as loading starts with, which decides
	// whether to read working sets first (see decidePrefetch). These fields
	// are exclusive to the async page loader goroutine.
	firstRoundReads  uint64
	firstRoundDone   uint64
	firstRoundBytes  uint64
	firstRoundStart  int64
	firstRoundClosed bool

	// gapBytesRead is the number of bytes of gaps that completed reads read
	// through and dropped.
	gapBytesRead uint64

	// The async page loader combines multiple loads with contiguous pages file
	// offsets (the common case), or background loads separated by short gaps
	// (see combine), into a single read, even if their corresponding
	// memmap.FileRanges and mappings are discontiguous. If curOp
	// is not nil, it is the current aplOp under construction, and curOpID is
	// its index into ops.
	curOp   *aplOp
	curOpID uint32

	// opsBusy tracks which aplOps in ops are in use (correspond to
	// inflight operations or curOp).
	opsBusy bitmap.Bitmap

	// ops stores all aplOps.
	ops []aplOp
}

// Possible events in AsyncPagesFileLoad.lfStatus:
const (
	aplLFPending syncevent.Set = 1 << iota
	aplLFDone
	// aplLFFail is notified by fail.
	aplLFFail
)

type aplFileRange struct {
	amfl *asyncMemoryFileLoad
	memmap.FileRange
}

func (apfl *AsyncPagesFileLoad) err() error {
	if v := apfl.errVal.Load(); v != nil {
		return v.(error)
	}
	return nil
}

// asyncMemoryFileLoads holds async page loading state for a single
// MemoryFile, which loads from the pages file of one or more layers.
type asyncMemoryFileLoads struct {
	// Immutable fields:
	f        *MemoryFile
	timeline *timing.Timeline

	// If loadMapping is not 0, it is the address of a mapping of the
	// MemoryFile's first fileSize bytes through which pages are loaded,
	// rather than through its chunks' mappings; see write_tracking.go. It is
	// unmapped when loading from every layer has completed.
	loadMapping uintptr
	fileSize    uint64

	// amfls holds the state of loading from each layer: amfls[i] loads from
	// layer i's pages file, or is nil if no page of f is in layer i. amfls is
	// immutable.
	amfls []*asyncMemoryFileLoad

	// mu protects the following fields.
	mu sync.Mutex

	// remaining is the number of entries of amfls that have not completed.
	remaining int

	// err is the first error that terminated loading from a layer.
	err error

	// doneCallback is called when loading from every layer has completed.
	doneCallback func(error)

	// done is closed when loading from every layer has completed, err then
	// set. done is immutable.
	done chan struct{}
}

// asyncMemoryFileLoad holds async page loading state for a single MemoryFile
// and a single pages file.
type asyncMemoryFileLoad struct {
	// Immutable fields:
	f     *MemoryFile
	pf    *AsyncPagesFileLoad
	df    stateio.DestinationFile
	loads *asyncMemoryFileLoads

	// minUnloaded is the MemoryFile offset of the first unloaded byte.
	minUnloaded atomicbitops.Uint64

	// unloaded tracks pages in the MemoryFile that have not been loaded.
	// unloaded is protected by pf.mu.
	unloaded aplUnloadedSet

	// lfDone is true if MemoryFile.LoadFrom() has finished inserting into
	// unloaded. lfDone is protected by pf.mu.
	lfDone bool

	// done is true if completion of loading from pf has been reported to
	// loads. done is protected by pf.mu.
	done bool

	// prefetch holds the ranges of the MemoryFile's working set whose pages
	// are in this pages file, in pages file order. The async page loader
	// reads their pages that are not awaited before the other pages of the
	// sweep. prefetch is set at most once, by MemoryFile.LoadFrom() before
	// it sets sweep; it is protected by pf.mu.
	//
	// Once the async page loader decided to read working sets first
	// (AsyncPagesFileLoad.prefetch), prefetch also holds the pages between
	// those of the set that its reads would read through and drop, and
	// prefetchFilled is true (see fillPrefetchLocked).
	prefetch       []aplPrefetchRange
	prefetchFilled bool

	// sweep holds the extents of the MemoryFile in this pages file, merged
	// and sorted by pages file offset. The async page loader reads pages
	// that are not awaited in this order, so that the pages file is read
	// sequentially. sweep is set once, by MemoryFile.LoadFrom() after it has
	// inserted every extent into unloaded; it is protected by pf.mu.
	sweep []aplExtent

	// asyncMemoryFileLoadEntry links into pf.amfls. asyncMemoryFileLoadEntry
	// is protected by pf.amflsMu.
	asyncMemoryFileLoadEntry

	// Padding before state exclusive to the async page loader goroutine:
	_ [hostarch.CacheLineSize]byte

	// sweepIndex is the index in sweep of the extent that the loader is
	// sweeping, and sweepNext is the MemoryFile offset in that extent from
	// which it continues. prefetchIndex and prefetchNext are the same for
	// prefetch.
	sweepIndex    int
	sweepNext     uint64
	prefetchIndex int
	prefetchNext  uint64
}

// aplExtent is a range of MemoryFile offsets and the pages file offset of its
// data.
type aplExtent struct {
	memmap.FileRange
	off uint64
}

// aplPrefetchRange is an extent to read before the sweep's; inSet is true if
// its pages are the working set's, and false if they lie between them.
type aplPrefetchRange struct {
	aplExtent
	inSet bool
}

// startAsyncLoads registers f for async page loading from pagesFiles, one per
// layer, of the pages of the layers that hold some of f's pages per pb.
func (f *MemoryFile) startAsyncLoads(pb *pgallocpb.MemoryFileMetadataProto, pagesFiles []*AsyncPagesFileLoad, fileSize uint64, loadMapping uintptr, doneCallback func(error), timeline *timing.Timeline) (*asyncMemoryFileLoads, error) {
	loads := &asyncMemoryFileLoads{
		f:            f,
		timeline:     timeline,
		loadMapping:  loadMapping,
		fileSize:     fileSize,
		amfls:        make([]*asyncMemoryFileLoad, len(pagesFiles)),
		doneCallback: doneCallback,
		done:         make(chan struct{}),
	}
	for _, e := range pb.Extents {
		if loads.amfls[e.Layer] == nil {
			loads.amfls[e.Layer] = &asyncMemoryFileLoad{
				f:     f,
				pf:    pagesFiles[e.Layer],
				loads: loads,
			}
			loads.remaining++
		}
	}
	// Every layer's loader may report completion as soon as its
	// asyncMemoryFileLoad is registered, so loads.remaining must count all of
	// them first.
	for i, amfl := range loads.amfls {
		if amfl == nil {
			continue
		}
		if amfl.pf.ar.NeedRegisterDestinationFD() {
			// Past the MemoryFile's bytes, a slot per read to put the bytes of
			// the gaps it reads through into (see appendGap).
			var err error
			amfl.df, err = amfl.pf.ar.RegisterDestinationFD(int32(f.file.Fd()), fileSize, uint64(len(amfl.pf.discard)), f.getClientFileRangeSettings(fileSize))
			if err != nil {
				loads.unregister(i)
				return nil, fmt.Errorf("failed to register MemoryFile with the pages file of layer %d: %w", i, err)
			}
		}
		amfl.pf.amflsMu.Lock()
		if err := amfl.pf.err(); err != nil {
			amfl.pf.amflsMu.Unlock()
			loads.unregister(i)
			return nil, err
		}
		amfl.pf.amfls.PushBack(amfl)
		amfl.pf.amflsMu.Unlock()
	}
	f.asyncPageLoad.Store(loads)
	return loads, nil
}

// unregister undoes startAsyncLoads after a failure to register the
// asyncMemoryFileLoad of layer n, before any page was recorded as unloaded:
// the loaders of the layers registered before it must neither load nor report
// anything.
func (loads *asyncMemoryFileLoads) unregister(n int) {
	for _, amfl := range loads.amfls[:n] {
		if amfl == nil {
			continue
		}
		amfl.pf.amflsMu.Lock()
		amfl.pf.mu.Lock()
		amfl.done = true
		amfl.pf.amfls.Remove(amfl)
		amfl.pf.mu.Unlock()
		amfl.pf.amflsMu.Unlock()
	}
	loads.releaseLoadMapping()
	loads.timeline.End()
}

// layers returns the number of layers that loads loads from.
func (loads *asyncMemoryFileLoads) layers() int {
	n := 0
	for _, amfl := range loads.amfls {
		if amfl != nil {
			n++
		}
	}
	return n
}

// lfDone is called when MemoryFile.LoadFrom() has finished recording what to
// load.
func (loads *asyncMemoryFileLoads) lfDone() {
	if loads.layers() == 0 {
		// There is nothing to load.
		loads.f.asyncPageLoad.Store(nil)
		close(loads.done)
		loads.releaseLoadMapping()
		loads.timeline.End()
		if loads.doneCallback != nil {
			loads.doneCallback(nil)
		}
		return
	}
	for _, amfl := range loads.amfls {
		if amfl == nil {
			continue
		}
		pf := amfl.pf
		pf.amflsMu.Lock()
		pf.mu.Lock()
		amfl.lfDone = true
		if amfl.unloaded.IsEmpty() {
			// The async page loader goroutine does this when it transitions
			// amfl.unloaded from non-empty to empty with amfl.lfDone == true,
			// but since amfl.unloaded is already empty (async page loading
			// from this pages file finished before we got here), we have to
			// do so instead.
			amfl.completeLocked()
		}
		pf.mu.Unlock()
		pf.amflsMu.Unlock()
	}
}

// completeLocked is called when all pages of amfl have been loaded.
//
// Preconditions:
//   - amfl.pf.amflsMu and amfl.pf.mu must be locked.
//   - amfl.lfDone == true.
//   - amfl.unloaded.IsEmpty() == true.
func (amfl *asyncMemoryFileLoad) completeLocked() {
	amfl.minUnloaded.Store(math.MaxUint64)
	amfl.pf.amfls.Remove(amfl)
	amfl.doneLocked(nil)
}

// doneLocked reports that loading from amfl's pages file has completed,
// successfully if err is nil. Only its first call has an effect.
//
// Preconditions: amfl.pf.mu must be locked.
func (amfl *asyncMemoryFileLoad) doneLocked(err error) {
	if amfl.done {
		return
	}
	amfl.done = true
	amfl.loads.amflDone(err)
}

// amflDone is called when loading from one of loads.amfls has completed,
// successfully if err is nil.
func (loads *asyncMemoryFileLoads) amflDone(err error) {
	loads.mu.Lock()
	if loads.err == nil {
		loads.err = err
	}
	loads.remaining--
	done := loads.remaining == 0
	err = loads.err
	loads.mu.Unlock()
	if !done {
		return
	}
	if err == nil {
		// Leave f.asyncPageLoad set after a failure, so that loads.awaitLoad()
		// reports the failure for pages that will never be loaded.
		loads.f.asyncPageLoad.Store(nil)
	}
	close(loads.done)
	// No read into the MemoryFile is in flight anymore.
	loads.releaseLoadMapping()
	loads.timeline.End()
	if loads.doneCallback != nil {
		loads.doneCallback(err)
	}
}

// releaseLoadMapping unmaps loads.loadMapping, if any. Its callers may hold
// the loader's locks, and unmapping a large mapping can take a while, so it
// is done asynchronously.
//
// Preconditions: No read into the MemoryFile is in flight or will be issued.
func (loads *asyncMemoryFileLoads) releaseLoadMapping() {
	if m := loads.loadMapping; m != 0 {
		go unmapLoadMapping(m, loads.fileSize) // S/R-SAFE: unmaps nothing saved.
	}
}

// forEachLoadSlice calls fn on a sequence of slices of the mappings through
// which pages are loaded, which together span fr, in order.
func (loads *asyncMemoryFileLoads) forEachLoadSlice(fr memmap.FileRange, fn func([]byte)) {
	if loads.loadMapping == 0 {
		loads.f.forEachMappingSlice(fr, fn)
		return
	}
	fn(loadSliceAt(loads.loadMapping, fr))
}

// startSweep sets amfl.sweep to the extents in amfl's pages file among
// extents.
func (amfl *asyncMemoryFileLoad) startSweep(extents []*pgallocpb.ExtentProto) {
	var sweep []aplExtent
	for _, e := range extents {
		if amfl.loads.amfls[e.Layer] != amfl {
			continue
		}
		sweep = append(sweep, aplExtent{memmap.FileRange{Start: e.Start, End: e.End}, e.Offset})
	}
	sort.Slice(sweep, func(i, j int) bool { return sweep[i].off < sweep[j].off })
	// Merge extents that are contiguous in both the MemoryFile and the pages
	// file, as amfl.unloaded merges their segments.
	merged := sweep[:0]
	for _, e := range sweep {
		if n := len(merged); n != 0 && merged[n-1].End == e.Start && merged[n-1].off+merged[n-1].Length() == e.off {
			merged[n-1].End = e.End
			continue
		}
		merged = append(merged, e)
	}
	amfl.pf.mu.Lock()
	amfl.sweep = merged
	amfl.pf.mu.Unlock()
	amfl.pf.lfStatus.Notify(aplLFPending)
}

// setPrefetch makes the async page loader of each layer read the pages of the
// working set ws that the layer holds, per the MemoryFile's extents, before
// its other pages that no one waits for, in the order of the layer's pages
// file.
//
// A working set is recorded in units of 64 KiB, in the order the application
// first touched them, scattered across the MemoryFile. Read in that order,
// each unit is a read of its own, which on an object store takes the store's
// latency to a first byte: from an S3-like store, the loader read 65 MB of a
// working set in 8 s, at 15 such reads in flight and 8 MB/s, while the rest
// of the pages file waited. In the pages file's order, background reads read
// on through the short gaps between them (see combine), as the sweep does, at
// full-size reads; first-touch order matters less once the whole working set
// loads within seconds.
func (loads *asyncMemoryFileLoads) setPrefetch(ws *pgallocpb.WorkingSetProto, extents []*pgallocpb.ExtentProto) {
	byLayer := make([][]aplExtent, len(loads.amfls))
	var bytes uint64
	for _, r := range ws.GetExtents() {
		fr := memmap.FileRange{Start: r.GetStart(), End: r.GetEnd()}
		// extents are sorted by MemoryFile offset.
		i := sort.Search(len(extents), func(i int) bool { return extents[i].End > fr.Start })
		for ; i < len(extents) && extents[i].Start < fr.End; i++ {
			e := extents[i]
			pfr := fr.Intersect(memmap.FileRange{Start: e.Start, End: e.End})
			byLayer[e.Layer] = append(byLayer[e.Layer], aplExtent{pfr, e.Offset + (pfr.Start - e.Start)})
			bytes += pfr.Length()
		}
	}
	for i, amfl := range loads.amfls {
		if amfl == nil || len(byLayer[i]) == 0 {
			continue
		}
		rs := byLayer[i]
		sort.Slice(rs, func(i, j int) bool { return rs[i].off < rs[j].off })
		var prefetch []aplPrefetchRange
		for _, r := range rs {
			// Merge ranges contiguous in both the MemoryFile and the pages
			// file, as amfl.unloaded merges their segments.
			if n := len(prefetch); n != 0 && prefetch[n-1].End == r.Start && prefetch[n-1].off+prefetch[n-1].Length() == r.off {
				prefetch[n-1].End = r.End
				continue
			}
			prefetch = append(prefetch, aplPrefetchRange{r, true})
		}
		amfl.pf.mu.Lock()
		amfl.prefetch = prefetch
		for _, pfr := range prefetch {
			amfl.pf.prefetchTotal += pfr.Length()
		}
		amfl.pf.mu.Unlock()
	}
	if bytes != 0 {
		// Every layer's loader holds back, also one that holds none of the
		// working set. None has pages to sweep before startSweep.
		for _, amfl := range loads.amfls {
			if amfl != nil {
				amfl.pf.hold.arm()
			}
		}
	}
	log.Infof("MemoryFile(%p): the working set holds %d bytes of loaded pages, in %d ranges recorded over %v", loads.f, bytes, len(ws.GetExtents()), time.Duration(ws.GetWindowNs()))
}

// aplUnloadedInfo is the value type of asyncMemoryFileLoad.unloaded.
type aplUnloadedInfo struct {
	// off is the offset into the pages file at which the represented pages
	// begin.
	off uint64

	// started is true if a read has been enqueued for these pages.
	started bool

	// decommitted is true if the pages were decommitted while their read was
	// in flight (see cancelDecommittedLoad): the loader decommits them again
	// once the read has written them, before it reports them loaded, or, if
	// the read fails, as loading ends.
	decommitted bool

	// waiters queues goroutines waiting for these pages to be loaded.
	waiters []*aplWaiter
}

type aplWaiter struct {
	// wakeup is used by a caller of MemoryFile.awaitLoad() to block until all
	// pages in fr are loaded. wakeup is internally synchronized. fr is
	// immutable after initialization.
	wakeup syncevent.Waiter
	fr     memmap.FileRange

	// timeStart was the value of aplNanotime() when this waiter started
	// waiting. timeStart is immutable after initialization.
	timeStart int64

	// pending is the number of unloaded bytes that this waiter is waiting for.
	// pending is mutated with aplShared.mu locked, before the waiter is woken
	// as it becomes zero; finishAwait reads it without the lock.
	pending atomicbitops.Uint64

	// canceled is true once the await of the goroutine that registered this
	// waiter is cut short (CancelAwaits), which then withdraws the waiter
	// from the pages that remain to be loaded (withdrawAwait).
	canceled atomicbitops.Bool
}

var aplWaiterPool = sync.Pool{
	New: func() any {
		var w aplWaiter
		w.wakeup.Init()
		return &w
	},
}

// aplOp tracks async page load state corresponding to a single AIO read
// operation.
type aplOp struct {
	// total is the number of bytes to be read by the operation.
	total uint64

	// end is the pages file offset at which the read ends.
	end uint64

	// amfl represents the MemoryFile being loaded.
	amfl *asyncMemoryFileLoad

	// frs are the MemoryFile ranges being loaded, and the ranges past the
	// MemoryFile's that the bytes of gaps between them are read into and
	// dropped from (see appendGap).
	frs []memmap.FileRange

	// iovecs contains mappings of frs.
	iovecs []unix.Iovec

	// gap is the number of bytes of gaps that the read drops.
	gap uint64

	// background is true for background reads, of pages that had no waiters
	// when the read was enqueued, and false for awaited reads. Either holds a
	// reference on the pages in frs that it loads, dropped after completion.
	background bool

	// issued is the value of aplNanotime() when the read was enqueued,
	// bgInflight the number of bytes of background reads in flight then, the
	// read's own included if it is a background read, and awaitedInflight the
	// number of awaited reads in flight then, the read's own excluded.
	issued          int64
	bgInflight      uint64
	awaitedInflight int

	// firstRound is true if the read is one of the first round (see
	// AsyncPagesFileLoad.firstRoundReads).
	firstRound bool
}

func (op *aplOp) off() int64 {
	return int64(op.end - op.total)
}

// loads returns true if fr, one of op.frs, is a range of the MemoryFile rather
// than one of the bytes it drops.
func (op *aplOp) loads(fr memmap.FileRange) bool {
	return fr.Start < op.amfl.loads.fileSize
}

// AsyncPagesFileLoadOpts contains options to StartAsyncPagesFileLoad.
type AsyncPagesFileLoadOpts struct {
	// If Throttled is true, reads of pages without waiters are throttled
	// until AsyncPagesFileLoad.Unthrottle() is called.
	Throttled bool

	// Hold, if not nil, holds back reads of pages without waiters outside the
	// image's working set. The loads of all layers of an image share it.
	Hold *LoadHold

	// If Trace is true, the async page loader logs each read as it completes,
	// as a line beginning "Async page loading trace:": its kind, pages file
	// offset, bytes and bytes of gaps, when it was issued and completed (Unix
	// nanoseconds), the bytes of background reads in flight as it was issued,
	// and the budget's bound, floor and drops then.
	Trace bool
}

// StartAsyncPagesFileLoad constructs asynchronous loading state for the pages
// file ar. It takes ownership of ar, even if it returns a non-nil error.
func StartAsyncPagesFileLoad(ar stateio.AsyncReader, doneCallback func(error), timeline *timing.Timeline, opts AsyncPagesFileLoadOpts) (*AsyncPagesFileLoad, error) {
	maxReadBytes := hostarch.PageRoundDown(ar.MaxReadBytes())
	if maxReadBytes <= 0 {
		ar.Close()
		return nil, fmt.Errorf("stateio.AsyncReader.MaxReadBytes() (%d) must be at least one page)", ar.MaxReadBytes())
	}
	// Cap maxParallel due to the uint32 range of bitmap.Bitmap.
	maxParallel := min(ar.MaxParallel(), 1<<30)
	discardSlot := min(aplDiscardSlotBytes, maxReadBytes)
	discard, err := unix.Mmap(-1, 0 /* offset */, int(discardSlot)*maxParallel, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS|unix.MAP_NORESERVE)
	if err != nil {
		ar.Close()
		return nil, fmt.Errorf("failed to map memory for the bytes of gaps between pages: %w", err)
	}
	apfl := &AsyncPagesFileLoad{
		timeStartWaiters: math.MaxInt64,
		timeline:         timeline.Fork("async page loading"),
		doneCallback:     doneCallback,
		wake:             make(chan struct{}, 1),
		failC:            make(chan struct{}),
		ended:            make(chan struct{}),
		ar:               ar,
		maxReadBytes:     maxReadBytes,
		throttled:        atomicbitops.FromBool(opts.Throttled),
		hold:             opts.Hold,
		trace:            opts.Trace,
		discard:          discard,
		discardSlot:      discardSlot,
		qavail:           maxParallel,
		opsBusy:          bitmap.New(uint32(maxParallel)),
		ops:              make([]aplOp, maxParallel),
	}
	apfl.waitOr, _ = ar.(stateio.WaitOrAsyncReader)
	apfl.retrying, _ = ar.(stateio.RetryingAsyncReader)
	apfl.kinds, _ = ar.(stateio.KindAsyncReader)
	if pr, ok := ar.(stateio.ParallelAsyncReader); ok {
		apfl.parallelReads = uint64(max(pr.ParallelReads(), 0))
	}
	// Mark ops in opsBusy that don't actually exist as permanently busy.
	for i, n := maxParallel, apfl.opsBusy.Size(); i < n; i++ {
		apfl.opsBusy.Add(uint32(i))
	}
	// Pre-allocate slices in ops.
	maxRanges := ar.MaxRanges()
	for i := range apfl.ops {
		op := &apfl.ops[i]
		op.frs = make([]memmap.FileRange, 0, maxRanges)
		op.iovecs = make([]unix.Iovec, 0, maxRanges)
	}
	apfl.lfStatus.Init()
	activeLoads.add(apfl)
	go apfl.main()
	return apfl, nil
}

// activeLoads holds the asynchronous loads of pages files in progress, from
// StartAsyncPagesFileLoad until their async page loader goroutines end, for
// CurrentAsyncPageLoadProgress.
var activeLoads aplRegistry

// aplRegistry is a set of AsyncPagesFileLoads.
type aplRegistry struct {
	mu    sync.Mutex
	loads map[*AsyncPagesFileLoad]struct{}
}

func (r *aplRegistry) add(apfl *AsyncPagesFileLoad) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.loads == nil {
		r.loads = make(map[*AsyncPagesFileLoad]struct{})
	}
	r.loads[apfl] = struct{}{}
}

func (r *aplRegistry) remove(apfl *AsyncPagesFileLoad) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.loads, apfl)
}

// AsyncPageLoadProgress is what the asynchronous page loads in progress, of
// every pages file, are doing at one moment.
type AsyncPageLoadProgress struct {
	// Loading is true if one of them has pages left to load.
	Loading bool

	// Stalled is true if one of them keeps waiters waiting for pages while
	// its pages file's reader retries a read that failed
	// (stateio.RetryingAsyncReader), as the reader of a store that is away
	// for a while does (pages_retry): the waiters wait for the store, not for
	// the load's own pace. It is of the load, not of each waiter: some load
	// has waiters and some read of its pages file retries, whether or not
	// that read is of the pages the waiters wait for; as the reads of one
	// pages file reach the same store, the time it says so is bounded by
	// that read's failures.
	Stalled bool
}

// CurrentAsyncPageLoadProgress returns what the asynchronous page loads in
// progress are doing now.
func CurrentAsyncPageLoadProgress() AsyncPageLoadProgress {
	activeLoads.mu.Lock()
	loads := make([]*AsyncPagesFileLoad, 0, len(activeLoads.loads))
	for apfl := range activeLoads.loads {
		loads = append(loads, apfl)
	}
	activeLoads.mu.Unlock()
	var p AsyncPageLoadProgress
	for _, apfl := range loads {
		lp := apfl.progress()
		p.Loading = p.Loading || lp.Loading
		p.Stalled = p.Stalled || lp.Stalled
	}
	return p
}

// progress returns what apfl is doing now, as CurrentAsyncPageLoadProgress
// says of every load.
func (apfl *AsyncPagesFileLoad) progress() AsyncPageLoadProgress {
	apfl.amflsMu.Lock()
	apfl.mu.Lock()
	left := !apfl.amfls.Empty()
	waiters := apfl.numWaiters
	apfl.mu.Unlock()
	apfl.amflsMu.Unlock()
	// Asked with no lock held, as the reader may ask another process.
	return AsyncPageLoadProgress{
		Loading: left,
		Stalled: waiters > 0 && apfl.retrying != nil && apfl.retrying.Retrying(),
	}
}

// AsyncPagesFileLoadStats describes the loading of the pages of a pages file.
type AsyncPagesFileLoadStats struct {
	// Done is true once the loading has completed successfully. The other
	// fields are zero until then.
	Done bool

	// Bytes is the number of bytes that the loading read, in Duration.
	Bytes    uint64
	Duration time.Duration

	// Waiters is the number of waiters that waited for pages from the pages
	// file. WaitedOne is how long at least one of them was waiting,
	// WaitedTotal how long they waited in all, and WaitedBytes the number of
	// bytes that at least one of them waited for.
	Waiters     uint64
	WaitedOne   time.Duration
	WaitedTotal time.Duration
	WaitedBytes uint64

	// WorkingSetBytes is the number of bytes of the working sets of the
	// MemoryFiles that the pages file holds (LoadOpts.WorkingSet), unless
	// LoadOpts.Prefetch is PrefetchOff, and WorkingSetReadFirstBytes the
	// number of them that the loading read before the other pages.
	WorkingSetBytes          uint64
	WorkingSetReadFirstBytes uint64
}

// Stats describes the loading of apfl's pages file, once it has completed.
func (apfl *AsyncPagesFileLoad) Stats() AsyncPagesFileLoadStats {
	apfl.mu.Lock()
	defer apfl.mu.Unlock()
	return apfl.stats
}

// FailAsyncPageLoads ends every asynchronous page load in progress as a read
// of its pages file that fails ends it: its reads in flight are stopped, the
// pages it has not loaded are never loaded, and what waits for them fails, as
// a save of the sandbox does ("previous async page loading failed"). Unlike a
// failed read, it does not wait for the pages file to answer: a load whose
// reads hang, as on a store that is away, ends at once. reason is logged. It
// returns the number of loads it ended, once each has ended, within
// failAsyncPageLoadsWait: a load that completed as it was asked, before its
// loader saw the request, is not among them; one that has not ended within
// the wait, as one whose pages file cannot be woken (not a
// stateio.WaitOrAsyncReader) and ends at its next completion, is.
func FailAsyncPageLoads(reason string) int {
	activeLoads.mu.Lock()
	loads := make([]*AsyncPagesFileLoad, 0, len(activeLoads.loads))
	for apfl := range activeLoads.loads {
		loads = append(loads, apfl)
	}
	activeLoads.mu.Unlock()
	for _, apfl := range loads {
		apfl.fail(reason)
	}
	deadline := time.After(failAsyncPageLoadsWait)
	ended := 0
	for _, apfl := range loads {
		select {
		case <-apfl.ended:
		case <-deadline:
			// Past the wait, the loads not ended yet are taken as ended
			// for reason, at their next completion.
			deadline = closedTimeChan
		}
		select {
		case <-apfl.ended:
			if apfl.endedByFail.Load() {
				ended++
			}
		default:
			ended++
		}
	}
	return ended
}

// failAsyncPageLoadsWait bounds how long FailAsyncPageLoads waits for the
// loads it asked to end. It is a variable for tests.
var failAsyncPageLoadsWait = 10 * time.Second

// closedTimeChan is a channel of times that is always ready, which a wait
// whose deadline has passed waits on.
var closedTimeChan = func() <-chan time.Time {
	c := make(chan time.Time)
	close(c)
	return c
}()

// fail asks the async page loader goroutine to end loading as a failed read
// does, for reason, wherever it waits (see main). It is idempotent: the first
// reason is kept.
func (apfl *AsyncPagesFileLoad) fail(reason string) {
	apfl.failOnce.Do(func() {
		apfl.failReason.Store(&reason)
		close(apfl.failC)
	})
	// Wake the goroutine where it waits for reads that it could add to
	// (WaitOr on wake), or for pages to load.
	select {
	case apfl.wake <- struct{}{}:
	default:
	}
	apfl.lfStatus.Notify(aplLFFail)
}

// Unthrottle allows apfl to read pages without waiters at full parallelism.
// It is idempotent.
func (apfl *AsyncPagesFileLoad) Unthrottle() {
	if apfl.throttled.Swap(false) {
		apfl.lfStatus.Notify(aplLFPending)
	}
}

// MemoryFilesDone must be called after calling LoadFrom() for all MemoryFiles
// loading from apfl. MemoryFilesDone may be called multiple times; subsequent
// calls have no effect.
func (apfl *AsyncPagesFileLoad) MemoryFilesDone() {
	apfl.lfStatus.Notify(aplLFDone)
}

// IsAsyncLoading returns true if async page loading is in progress or has
// failed permanently.
func (f *MemoryFile) IsAsyncLoading() bool {
	return f.asyncPageLoad.Load() != nil
}

// AwaitLoadAll blocks until async page loading has completed. If async page
// loading is not in progress, AwaitLoadAll returns immediately.
func (f *MemoryFile) AwaitLoadAll() error {
	if loads := f.asyncPageLoad.Load(); loads != nil {
		return loads.awaitLoad(memmap.FileRange{0, hostarch.PageRoundDown(uint64(math.MaxUint64))})
	}
	return nil
}

// ErrLoadWaitExpired is returned, wrapped, by the waits for pages being
// loaded asynchronously that have a deadline, once it has passed. The pages
// go on loading.
var ErrLoadWaitExpired = errors.New("the save's load wait expired")

// awaitLoadingDone blocks until async page loading has completed, until
// deadline if it is not zero, after which it fails with ErrLoadWaitExpired.
// Unlike AwaitLoadAll, it awaits none of the pages that remain to be loaded,
// so that they are read in the order they would be without it: a task's
// fault meanwhile is still served first, rather than after all of them. It
// returns the error that ended async page loading, if any.
//
// A loading that failed fails it with its error, whether or not the deadline
// has passed: its pages will never load.
func (f *MemoryFile) awaitLoadingDone(deadline time.Time) error {
	loads := f.asyncPageLoad.Load()
	if loads == nil {
		return nil
	}
	if err := loads.failure(); err != nil {
		return err
	}
	if deadline.IsZero() {
		<-loads.done
	} else {
		start := gohacks.Nanotime()
		t := time.NewTimer(time.Until(deadline))
		defer t.Stop()
		select {
		case <-loads.done:
		case <-t.C:
			if err := loads.failure(); err != nil {
				return err
			}
			return loads.expired(time.Duration(gohacks.Nanotime()-start), loads.unloadedBytes(), ErrLoadWaitExpired)
		}
	}
	loads.mu.Lock()
	defer loads.mu.Unlock()
	return loads.err
}

// failure returns the error that ended loading from one of loads' layers,
// whose pages that remain to be loaded will never be, or nil if none did.
func (loads *asyncMemoryFileLoads) failure() error {
	for _, amfl := range loads.amfls {
		if amfl == nil {
			continue
		}
		if err := amfl.pf.err(); err != nil {
			return err
		}
	}
	return nil
}

// AwaitSaveLoads blocks until every page that SaveTo(opts) waits for has been
// loaded, so that SaveTo then waits for none of them: a caller bounds the
// wait with a deadline, if it is not zero, after which AwaitSaveLoads fails
// with ErrLoadWaitExpired. The pages go on loading. opts.PagesFile is not
// used: a save without one waits for every page, as without opts.Dirty.
//
// A wait for every page awaits none (see awaitLoadingDone): with the
// sandbox running, the pages that its tasks fault on are read first. A wait
// for some pages, such as those dirtied as they loaded, awaits them, so that
// they are read first. Pages whose loading failed fail it with "previous
// async page loading failed", as they fail SaveTo, whether or not the
// deadline has passed.
//
// Preconditions: f.mu must not be locked.
func (f *MemoryFile) AwaitSaveLoads(opts *SaveOpts, deadline time.Time) error {
	if opts.Dirty == nil || (opts.Base == nil && opts.Precopy == nil) {
		return saveLoadError(f.awaitLoadingDone(deadline))
	}
	_, err := f.awaitUncleanLoads(&imageSaver{dirty: opts.Dirty, precopy: opts.Precopy}, deadline)
	return saveLoadError(err)
}

// AwaitDirtyLoads blocks until every page of f that is dirty now, and still
// loading, has been loaded: those that a delta save would read if it began
// now. It waits until deadline if it is not zero, then fails with
// ErrLoadWaitExpired. The pages go on loading.
//
// Preconditions:
//   - Dirty tracking is enabled for f.
//   - f.mu must not be locked.
func (f *MemoryFile) AwaitDirtyLoads(deadline time.Time) error {
	_, err := f.awaitUncleanLoads(&imageSaver{dirty: f.dirtyNow()}, deadline)
	return saveLoadError(err)
}

// saveLoadError returns err, the error of a save's wait for pages still
// loading, as SaveTo says that their loading failed, which a wait whose
// deadline passed (ErrLoadWaitExpired) did not find.
func saveLoadError(err error) error {
	if err == nil || errors.Is(err, ErrLoadWaitExpired) {
		return err
	}
	return fmt.Errorf("previous async page loading failed: %w", err)
}

// deadlineBlock returns a block function (see awaitThrough) that ends the
// wait at deadline with ErrLoadWaitExpired, or nil if deadline is zero.
func deadlineBlock(deadline time.Time) func(<-chan struct{}) error {
	if deadline.IsZero() {
		return nil
	}
	return func(C <-chan struct{}) error {
		t := time.NewTimer(time.Until(deadline))
		defer t.Stop()
		select {
		case <-C:
			return nil
		case <-t.C:
			return ErrLoadWaitExpired
		}
	}
}

// awaitThrough calls wait, which waits for pages being loaded, through block
// if it is not nil: block blocks until C is ready, or returns an error to end
// the wait at once. wait then runs on a goroutine of its own, whose awaits
// are cut short (CancelAwaits) if block returns an error first, and
// awaitThrough returns that error, unless wait failed by itself meanwhile, as
// it does at once for pages whose loading failed, whose error it returns
// then. Without block, awaitThrough returns what wait returns.
func awaitThrough(block func(C <-chan struct{}) error, wait func() error) error {
	if block == nil {
		return wait()
	}
	var (
		g    = make(chan int64, 1)
		done = make(chan struct{})
		err  error
	)
	go func() {
		g <- goid.Get()
		err = wait()
		close(done)
	}()
	waiter := <-g
	if berr := block(done); berr != nil {
		CancelAwaits(waiter)
		<-done
		ForgetCanceledAwaits(waiter)
		if err != nil && err != linuxerr.EINTR {
			return err
		}
		return berr
	}
	return err
}

// expired returns the error of a wait for n bytes of pages being loaded by
// loads, which err ended after d, as its deadline passed.
func (loads *asyncMemoryFileLoads) expired(d time.Duration, n uint64, err error) error {
	log.Warningf("MemoryFile(%p): waited %s for %d bytes of pages still loading, past the wait's deadline", loads.f, d, n)
	return fmt.Errorf("save waited %s for %d bytes of pages still loading: %w", d.Round(time.Millisecond), n, err)
}

// unloadedBytes returns the number of bytes of pages that remain to be
// loaded by loads.
func (loads *asyncMemoryFileLoads) unloadedBytes() uint64 {
	var n uint64
	for _, amfl := range loads.amfls {
		if amfl == nil {
			continue
		}
		amfl.pf.mu.Lock()
		for ulseg := amfl.unloaded.FirstSegment(); ulseg.Ok(); ulseg = ulseg.NextSegment() {
			n += ulseg.Range().Length()
		}
		amfl.pf.mu.Unlock()
	}
	return n
}

// awaitUncleanLoads blocks until every page that the save of img reads, every
// page that is not clean, has been loaded, as a save that refers to the
// others' data in the layers they are being loaded from requires. Pages still
// loading are clean unless they were dirtied as they loaded, so that there are
// few or none to wait for. It returns the number of bytes it waited for, as
// awaitLoads does, which waits until deadline if it is not zero.
//
// Preconditions:
//   - img.dirty != nil.
//   - f.mu must not be locked.
func (f *MemoryFile) awaitUncleanLoads(img *imageSaver, deadline time.Time) (uint64, error) {
	loads := f.asyncPageLoad.Load()
	if loads == nil {
		return 0, nil
	}
	// Find the pages that remain to be loaded, then those of them that are
	// not clean, a word of the dirty set at a time, without holding the
	// loaders' locks.
	var unloaded []memmap.FileRange
	for _, amfl := range loads.amfls {
		if amfl == nil {
			continue
		}
		amfl.pf.mu.Lock()
		for ulseg := amfl.unloaded.FirstSegment(); ulseg.Ok(); ulseg = ulseg.NextSegment() {
			unloaded = append(unloaded, ulseg.Range())
		}
		amfl.pf.mu.Unlock()
	}
	var unclean []memmap.FileRange
	for _, fr := range mergeFileRanges(unloaded) {
		img.forEachUnclean(fr, func(ufr memmap.FileRange) {
			if n := len(unclean); n != 0 && unclean[n-1].End == ufr.Start {
				unclean[n-1].End = ufr.End
			} else {
				unclean = append(unclean, ufr)
			}
		})
	}
	return f.awaitLoads(loads, unclean, deadline)
}

// mergeFileRanges sorts frs and merges those that overlap or abut, in place,
// and returns the result.
func mergeFileRanges(frs []memmap.FileRange) []memmap.FileRange {
	slices.SortFunc(frs, func(a, b memmap.FileRange) int {
		return cmp.Compare(a.Start, b.Start)
	})
	merged := frs[:0]
	for _, fr := range frs {
		if n := len(merged); n != 0 && merged[n-1].End >= fr.Start {
			merged[n-1].End = max(merged[n-1].End, fr.End)
		} else {
			merged = append(merged, fr)
		}
	}
	return merged
}

// awaitLoads blocks until every page of frs has been loaded by loads, holding
// a reference on the pages that remain to be loaded while it waits for them,
// so that their data is still theirs once they are loaded. It returns the
// number of bytes of frs that remained to be loaded, which it waited for, and
// logs them with the time it waited: a save waits for them while the sandbox
// is paused. If deadline is not zero, it waits until deadline, then fails
// with ErrLoadWaitExpired, unless loading failed: it fails with that failure
// then, whether or not the deadline has passed.
//
// Preconditions:
//   - frs are sorted by offset and do not overlap.
//   - f.mu must not be locked.
func (f *MemoryFile) awaitLoads(loads *asyncMemoryFileLoads, frs []memmap.FileRange, deadline time.Time) (uint64, error) {
	// Find the pages of frs that remain to be loaded without f.mu locked:
	// frs may be many ranges, such as those of a dirty set, and allocations
	// and frees wait for f.mu.
	candidates := loads.unloadedIn(frs)
	if len(candidates) == 0 {
		return 0, nil
	}
	// With f.mu locked, the pages that remain to be loaded are in use: pages
	// leave the unloaded sets as they become waste (cancelWasteLoad). Pages
	// never join them, so those that remain are among the candidates.
	f.mu.Lock()
	held := loads.unloadedIn(candidates)
	var waited uint64
	for _, fr := range held {
		f.incRefLocked(fr)
		waited += fr.Length()
	}
	f.mu.Unlock()
	if waited == 0 {
		return 0, nil
	}
	start := gohacks.Nanotime()
	err := awaitThrough(deadlineBlock(deadline), func() error {
		var err error
		for _, fr := range held {
			if werr := loads.awaitLoad(fr); werr != nil && err == nil {
				err = werr
			}
		}
		return err
	})
	for _, fr := range held {
		f.DecRef(fr)
	}
	dur := time.Duration(gohacks.Nanotime() - start)
	if errors.Is(err, ErrLoadWaitExpired) {
		// The deadline can end the wait before it finds pages whose loading
		// failed, at once if it has passed: their failure ends it then, as
		// it ends awaitLoadingDone's, since those pages will never load.
		ferr := loads.failure()
		if ferr == nil {
			return waited, loads.expired(dur, waited, err)
		}
		err = ferr
	}
	if err != nil {
		log.Warningf("MemoryFile(%p): waited %s for %d bytes of dirty pages still loading, whose loading failed: %v", f, dur, waited, err)
	} else {
		log.Infof("MemoryFile(%p): waited %s for %d bytes of dirty pages still loading", f, dur, waited)
	}
	return waited, err
}

// unloadedIn returns the pages of frs that remain to be loaded by any of
// loads' layers, sorted by offset and merged. It looks up each layer's
// unloaded set no more than once per alternation between frs and the set's
// segments, skipping the ranges that end below the layer's first unloaded
// page without locking it.
//
// Preconditions: frs are sorted by offset and do not overlap.
func (loads *asyncMemoryFileLoads) unloadedIn(frs []memmap.FileRange) []memmap.FileRange {
	var out []memmap.FileRange
	for _, amfl := range loads.amfls {
		if amfl == nil {
			continue
		}
		minUnloaded := amfl.minUnloaded.Load()
		i := sort.Search(len(frs), func(i int) bool { return frs[i].End > minUnloaded })
		if i == len(frs) {
			continue
		}
		amfl.pf.mu.Lock()
		ulseg := amfl.unloaded.LowerBoundSegment(frs[i].Start)
		for i < len(frs) && ulseg.Ok() {
			fr := frs[i]
			switch {
			case ulseg.End() <= fr.Start:
				ulseg = amfl.unloaded.LowerBoundSegment(fr.Start)
			case fr.End <= ulseg.Start():
				start := ulseg.Start()
				i += sort.Search(len(frs)-i, func(j int) bool { return frs[i+j].End > start })
			default:
				out = append(out, fr.Intersect(ulseg.Range()))
				if ulseg.End() < fr.End {
					ulseg = ulseg.NextSegment()
				} else {
					i++
				}
			}
		}
		amfl.pf.mu.Unlock()
	}
	return mergeFileRanges(out)
}

// IsLoaded returns true if no page of fr remains to be loaded asynchronously,
// so that accessing fr through MapInternal or DataFD waits for no load. Pages
// whose loading has failed permanently are never loaded.
func (f *MemoryFile) IsLoaded(fr memmap.FileRange) bool {
	loads := f.asyncPageLoad.Load()
	if loads == nil {
		return true
	}
	fr.Start = hostarch.PageRoundDown(fr.Start)
	fr.End = hostarch.MustPageRoundUp(fr.End)
	for _, amfl := range loads.amfls {
		// Lockless fast path:
		if amfl == nil || fr.End <= amfl.minUnloaded.Load() {
			continue
		}
		amfl.pf.mu.Lock()
		loaded := amfl.unloaded.IsEmptyRange(fr)
		amfl.pf.mu.Unlock()
		if !loaded {
			return false
		}
	}
	return true
}

// AwaitLoad blocks until every page of fr has been loaded, and returns an
// error if pages of fr will never be loaded. A caller that must not wait for
// pages while holding its own locks waits for them with AwaitLoad first, then
// accesses them without waiting.
//
// The caller need hold no reference on the pages of fr: pages freed while it
// waits end its wait as if they were loaded, as no contents of theirs remain
// to wait for. It must hold none of its own locks that the pages' loading or
// freeing may need.
//
// If block is not nil, AwaitLoad waits through it: block blocks until C is
// ready, or until the caller is interrupted, in which case it returns an
// error, which ends the wait at once and which AwaitLoad returns. Otherwise,
// AwaitLoad's wait ends early only as the await of the calling goroutine is
// cut short (CancelAwaits), in which case it returns linuxerr.EINTR.
func (f *MemoryFile) AwaitLoad(fr memmap.FileRange, block func(C <-chan struct{}) error) error {
	loads := f.asyncPageLoad.Load()
	if loads == nil || f.IsLoaded(fr) {
		return nil
	}
	return awaitThrough(block, func() error { return loads.awaitLoad(fr) })
}

// awaitLoad blocks until data has been loaded for all pages in fr, or until
// the await of the calling goroutine is cut short (CancelAwaits), in which case
// it returns linuxerr.EINTR. Pages of fr that become waste end the wait as if
// they were loaded (cancelWasteLoad).
func (loads *asyncMemoryFileLoads) awaitLoad(fr memmap.FileRange) error {
	// Register a waiter with the loader of every layer that has unloaded
	// pages in fr, so that all of their reads are prioritized, then wait for
	// each.
	var (
		waitersBuf [4]aplAwait
		waiters    = waitersBuf[:0]
		err        error
		g          int64
	)
	for _, amfl := range loads.amfls {
		// Lockless fast path:
		if amfl == nil || fr.End <= amfl.minUnloaded.Load() {
			continue
		}
		if g == 0 {
			g = goid.Get()
			if awaitCanceled(g) {
				return linuxerr.EINTR
			}
		}
		w, werr := amfl.startAwait(fr)
		if werr != nil && err == nil {
			err = werr
		}
		if w != nil {
			waiters = append(waiters, aplAwait{amfl, w})
		}
	}
	if len(waiters) == 0 {
		return err
	}
	registerAwait(g, waiters)
	canceled := false
	for _, aw := range waiters {
		werr := aw.amfl.finishAwait(aw.w)
		if werr == linuxerr.EINTR {
			canceled = true
		} else if werr != nil && err == nil {
			err = werr
		}
	}
	// Only once CancelAwaits can reach them no more are the waiters reused.
	unregisterAwait(g)
	for _, aw := range waiters {
		aplWaiterPool.Put(aw.w)
	}
	if canceled {
		return linuxerr.EINTR
	}
	return err
}

// awaitCancels holds, by goroutine ID, the goroutines whose awaits of pages
// being loaded are cut short (CancelAwaits), and the waiters of those that
// await such pages now.
var awaitCancels struct {
	mu sync.Mutex

	// canceled is the set of goroutines whose awaits are cut short.
	canceled map[int64]struct{}

	// waiting holds the waiters of each goroutine that awaits pages now.
	waiting map[int64][]aplAwait
}

// CancelAwaits cuts short the awaits of pages being loaded asynchronously, by
// any MemoryFile, of the goroutine with ID goid, now and until
// ForgetCanceledAwaits(goid): MemoryFile methods that wait for such pages,
// MapInternal and DataFD among them, return linuxerr.EINTR for the pages not
// loaded yet, rather than wait for them, however long their reads take. A
// task's goroutine is cut short as the task is killed, so that it ends at once
// rather than when its pages are loaded: a page's read may wait as long as
// its pages file's reader does, which may be for good (one reading from a
// store that went away, and that retries for as long as the sandbox runs).
// Pages loaded meanwhile load as before, the waiters cut short with them.
func CancelAwaits(goid int64) {
	awaitCancels.mu.Lock()
	defer awaitCancels.mu.Unlock()
	if awaitCancels.canceled == nil {
		awaitCancels.canceled = make(map[int64]struct{})
	}
	awaitCancels.canceled[goid] = struct{}{}
	for _, aw := range awaitCancels.waiting[goid] {
		aw.w.canceled.Store(true)
		aw.w.wakeup.Notify(1)
	}
}

// ForgetCanceledAwaits ends the effect of CancelAwaits(goid), as the goroutine
// with ID goid ends.
func ForgetCanceledAwaits(goid int64) {
	awaitCancels.mu.Lock()
	defer awaitCancels.mu.Unlock()
	delete(awaitCancels.canceled, goid)
}

// awaitCanceled returns true if the awaits of goroutine goid are cut short.
func awaitCanceled(goid int64) bool {
	awaitCancels.mu.Lock()
	defer awaitCancels.mu.Unlock()
	_, ok := awaitCancels.canceled[goid]
	return ok
}

// registerAwait records waiters as goroutine goid's, cutting them short at
// once if its awaits were cut short since awaitLoad checked.
func registerAwait(goid int64, waiters []aplAwait) {
	awaitCancels.mu.Lock()
	defer awaitCancels.mu.Unlock()
	if awaitCancels.waiting == nil {
		awaitCancels.waiting = make(map[int64][]aplAwait)
	}
	awaitCancels.waiting[goid] = waiters
	if _, ok := awaitCancels.canceled[goid]; ok {
		for _, aw := range waiters {
			aw.w.canceled.Store(true)
			aw.w.wakeup.Notify(1)
		}
	}
}

// unregisterAwait forgets the waiters of goroutine goid, which awaitLoad
// registered with registerAwait.
func unregisterAwait(goid int64) {
	awaitCancels.mu.Lock()
	defer awaitCancels.mu.Unlock()
	delete(awaitCancels.waiting, goid)
}

// aplAwait is a waiter registered with the loader of one layer.
type aplAwait struct {
	amfl *asyncMemoryFileLoad
	w    *aplWaiter
}

// startAwait prioritizes loading of the unloaded pages of fr in amfl. If any
// remain to be loaded, it returns a waiter that must be passed to
// amfl.finishAwait(). It returns an error if pages of fr will never be loaded.
func (amfl *asyncMemoryFileLoad) startAwait(fr memmap.FileRange) (*aplWaiter, error) {
	// fr might not be page-aligned; everything else involved in async page
	// loading requires page-aligned FileRanges.
	fr.Start = hostarch.PageRoundDown(fr.Start)
	fr.End = hostarch.MustPageRoundUp(fr.End)

	apfl := amfl.pf
	apfl.mu.Lock()
	defer apfl.mu.Unlock()
	if err := apfl.err(); err != nil {
		if amfl.unloaded.IsEmptyRange(fr) {
			// fr is already loaded.
			return nil, nil
		}
		// A previous error means that fr will never be loaded.
		return nil, err
	}
	w := aplWaiterPool.Get().(*aplWaiter)
	w.fr = fr
	w.pending.Store(0)
	w.canceled.Store(false)
	prioritized := false
	amfl.unloaded.MutateRange(fr, func(ulseg aplUnloadedIterator) bool {
		ul := ulseg.ValuePtr()
		ulFR := ulseg.Range()
		ullen := ulFR.Length()
		if len(ul.waiters) == 0 {
			apfl.bytesWaited += ullen
			if !ul.started {
				apfl.priority.PushBack(aplFileRange{amfl, ulFR})
				prioritized = true
				select {
				case apfl.wake <- struct{}{}:
				default:
				}
			}
			if logAwaitedLoads {
				log.Infof("MemoryFile(%p): prioritize %v", amfl.f, ulFR)
			}
		}
		ul.waiters = append(ul.waiters, w)
		w.pending.Add(ullen)
		return true
	})
	if w.pending.Load() == 0 {
		aplWaiterPool.Put(w)
		return nil, nil
	}
	if prioritized {
		// The loader may be idle, with no read in flight to complete.
		apfl.lfStatus.Notify(aplLFPending)
	}
	w.timeStart = aplNanotime()
	if apfl.numWaiters == 0 {
		apfl.timeStartWaiters = w.timeStart
	}
	apfl.numWaiters++
	apfl.totalWaiters++
	return w, nil
}

// finishAwait blocks until all pages awaited by w, returned by
// amfl.startAwait(), have been loaded, or until w is cut short
// (CancelAwaits), in which case it withdraws w from the pages that remain to
// be loaded and returns linuxerr.EINTR. Either way, w is no longer reachable
// by the loader when finishAwait returns.
func (amfl *asyncMemoryFileLoad) finishAwait(w *aplWaiter) error {
	if logAwaitedLoads {
		log.Infof("MemoryFile(%p): awaitLoad goid %d start: %v (%d bytes)", amfl.f, goid.Get(), w.fr, w.fr.Length())
	}
	canceled := false
	for {
		// A wakeup does not say that w's pages are loaded, or that w was cut
		// short: it may be a late one, of an earlier await that used w. The
		// loader and CancelAwaits may each wake a waiter, and the second to do
		// so may come once the first ended the await, and w was reused.
		w.wakeup.WaitAndAckAll()
		if w.canceled.Load() {
			canceled = amfl.withdrawAwait(w)
			break
		}
		if w.pending.Load() == 0 {
			break
		}
	}
	if logAwaitedLoads {
		waitNS := aplNanotime() - w.timeStart
		log.Infof("MemoryFile(%p): awaitLoad goid %d waited %v: %v (%d bytes)", amfl.f, goid.Get(), time.Duration(waitNS), w.fr, w.fr.Length())
	}
	if canceled {
		return linuxerr.EINTR
	}
	fr := w.fr
	if err := amfl.pf.err(); err != nil {
		// Pages loaded before the failure are usable.
		amfl.pf.mu.Lock()
		loaded := amfl.unloaded.IsEmptyRange(fr)
		amfl.pf.mu.Unlock()
		if !loaded {
			return err
		}
	}
	return nil
}

// withdrawAwait removes w, cut short, from the waiters of the pages it awaits
// that remain to be loaded, if any, and returns true if there were any.
func (amfl *asyncMemoryFileLoad) withdrawAwait(w *aplWaiter) bool {
	apfl := amfl.pf
	apfl.mu.Lock()
	defer apfl.mu.Unlock()
	if w.pending.Load() == 0 {
		return false
	}
	// startAwait split amfl.unloaded around w.fr, and its segments with
	// waiters are never merged.
	unawaited := false
	for ulseg := amfl.unloaded.LowerBoundSegment(w.fr.Start); ulseg.Ok() && ulseg.Start() < w.fr.End; ulseg = ulseg.NextSegment() {
		ul := ulseg.ValuePtr()
		i := slices.Index(ul.waiters, w)
		if i < 0 {
			continue
		}
		// Elements of ul.waiters may be shared with other segments' (see
		// aplUnloaded's split), so a new slice holds the others.
		ul.waiters = slices.Concat(ul.waiters[:i:i], ul.waiters[i+1:])
		w.pending.Add(-ulseg.Range().Length())
		if len(ul.waiters) == 0 && !ul.started {
			unawaited = true
		}
	}
	if pending := w.pending.Load(); pending != 0 {
		panic(fmt.Sprintf("MemoryFile(%p): waiter for %v withdrawn with %d bytes pending in no unloaded segment", amfl.f, w.fr, pending))
	}
	if unawaited {
		apfl.prunePriorityLocked()
	}
	now := aplNanotime()
	apfl.durWaitedTotal += time.Duration(now - w.timeStart)
	apfl.numWaiters--
	if apfl.numWaiters == 0 {
		apfl.durWaitedOne += time.Duration(now - apfl.timeStartWaiters)
		apfl.timeStartWaiters = math.MaxInt64
	}
	return true
}

// prunePriorityLocked removes from apfl.priority the pages that no read loads
// yet and that no waiter awaits anymore, those of waiters cut short: they are
// read in the background, as pages never awaited are, rather than before the
// pages that waiters await later, as a task's fault after a save's wait for
// many pages expired.
//
// Preconditions: apfl.mu must be locked.
func (apfl *AsyncPagesFileLoad) prunePriorityLocked() {
	for n := apfl.priority.Len(); n > 0; n-- {
		fr := apfl.priority.PopFront()
		// fr's pages were split from the others as startAwait added them,
		// and segments with waiters are never merged: each segment is
		// awaited or not as a whole. Pages that no longer need loading are
		// no longer in fr.amfl.unloaded.
		for ulseg := fr.amfl.unloaded.LowerBoundSegment(fr.Start); ulseg.Ok() && ulseg.Start() < fr.End; ulseg = ulseg.NextSegment() {
			if ul := ulseg.ValuePtr(); !ul.started && len(ul.waiters) != 0 {
				apfl.priority.PushBack(aplFileRange{fr.amfl, ulseg.Range().Intersect(fr.FileRange)})
			}
		}
	}
}

func (apfl *AsyncPagesFileLoad) canEnqueue() bool {
	return apfl.qavail > 0
}

// mayStartBackgroundRead returns true if a new background read may be
// started: if a full-size read more stays within the background reads'
// budget, or none is in flight, background reads leave a slot free for awaited
// reads, so that an awaited read never waits for a slot, and they do not yield
// to awaited reads (see aplYield).
//
// Preconditions:
// - apfl.canEnqueue() == true.
// - apfl.curOp == nil.
func (apfl *AsyncPagesFileLoad) mayStartBackgroundRead() bool {
	if apfl.yields() && (apfl.bgInflight != 0 || apfl.yield.reads < aplYieldReads) {
		apfl.yield.heldBack = true
		return false
	}
	withinBudget := apfl.bgInflight == 0 || apfl.bgInflight+apfl.maxReadBytes <= apfl.bgBudget.bytes
	return withinBudget && (apfl.qavail > 1 || len(apfl.ops) == 1)
}

// Preconditions: apfl.canEnqueue() == true.
func (apfl *AsyncPagesFileLoad) enqueueCurOp() {
	if apfl.qavail <= 0 {
		panic("queue full")
	}
	op := apfl.curOp
	if op.total == 0 {
		panic("invalid read of 0 bytes")
	}
	if op.total > apfl.maxReadBytes {
		panic(fmt.Sprintf("read of %d bytes exceeds per-read limit of %d bytes", op.total, apfl.maxReadBytes))
	}

	apfl.qavail--
	apfl.curOp = nil
	op.issued = aplNanotime()
	if op.background {
		apfl.bgInflight += op.total
		apfl.yield.reads = 0
	}
	op.bgInflight = apfl.bgInflight
	op.awaitedInflight = apfl.awaitedInflight
	if !op.background {
		apfl.awaitedInflight++
		apfl.hold.noteAwaited(op.total)
	}
	op.firstRound = op.background && !apfl.firstRoundClosed
	if op.firstRound {
		if apfl.firstRoundReads == 0 {
			apfl.firstRoundStart = op.issued
		}
		apfl.firstRoundReads++
	}
	if apfl.kinds != nil {
		kind := stateio.ReadAwaited
		if op.background {
			kind = stateio.ReadBackground
		}
		apfl.kinds.SetReadKind(int(apfl.curOpID), kind)
	}
	if len(op.frs) == 1 && len(op.iovecs) == 1 {
		// Perform a non-vectorized read to save an indirection (and possible
		// userspace-to-kernelspace copy) in the AsyncReader implementation.
		apfl.ar.AddRead(int(apfl.curOpID), op.off(), op.amfl.df, op.frs[0], stateio.SliceFromIovec(op.iovecs[0]))
	} else {
		apfl.ar.AddReadv(int(apfl.curOpID), op.off(), op.total, op.amfl.df, op.frs, op.iovecs)
	}
	if logAwaitedLoads && !op.background {
		log.Infof("MemoryFile(%p): awaited opid %d start, read %d bytes: %v", op.amfl.f, apfl.curOpID, op.total, op.frs)
	}
}

// Preconditions:
// - apfl.canEnqueue() == true.
// - fr.Length() > 0.
// - fr must be page-aligned.
func (apfl *AsyncPagesFileLoad) enqueueRange(amfl *asyncMemoryFileLoad, fr memmap.FileRange, off uint64, background bool) uint64 {
	for {
		if apfl.curOp == nil {
			if background && !apfl.mayStartBackgroundRead() {
				return 0
			}
			id, err := apfl.opsBusy.FirstZero(0)
			if err != nil {
				panic(fmt.Sprintf("all ops busy with qavail=%d: %v", apfl.qavail, err))
			}
			apfl.opsBusy.Add(id)
			op := &apfl.ops[id]
			op.total = 0
			op.gap = 0
			op.frs = op.frs[:0]
			op.iovecs = op.iovecs[:0]
			apfl.curOp = op
			apfl.curOpID = id
		}
		n := apfl.combine(amfl, fr, off, background)
		if n > 0 {
			return n
		}
		// Flush the existing (conflicting) op and try again with a new one.
		apfl.enqueueCurOp()
		if !apfl.canEnqueue() {
			return 0
		}
	}
}

// combine adds as much of the given load as possible to g.curOp and returns
// the number of bytes added.
//
// Preconditions:
// - fr.Length() > 0.
// - fr must be page-aligned.
func (apfl *AsyncPagesFileLoad) combine(amfl *asyncMemoryFileLoad, fr memmap.FileRange, off uint64, background bool) uint64 {
	op := apfl.curOp
	if op.total != 0 {
		if op.amfl != amfl {
			// Differing MemoryFile.
			return 0
		}
		if op.background != background {
			// Awaited and background reads are accounted apart (bgInflight,
			// awaitedInflight, the floor's measures), and it's very unlikely
			// that an awaited load will happen to be followed by an
			// unawaited load at the correct offset.
			return 0
		}
		if op.end != off {
			// Non-contiguous in the pages file. A background read reads on
			// through a gap short enough (see aplBackgroundBudget.gapBytes)
			// and drops its bytes: pages that another layer replaced, or that
			// this pages file holds again later, scatter a layer's pages in
			// its pages file, which reads of each run alone would cost a
			// read's latency each. The first background read reads through
			// no gap: short where pages are scattered, it takes about the
			// pages file's latency, which bounds the gaps of later reads.
			if !background || off < op.end || apfl.firstRoundReads == 0 {
				return 0
			}
			gap := off - op.end
			// The gap's ranges, then at least a page of fr.
			ranges := int((gap + apfl.discardSlot - 1) / apfl.discardSlot)
			if gap > apfl.bgBudget.gapBytes() || op.total+gap >= apfl.maxReadBytes || len(op.frs)+ranges >= cap(op.frs) || len(op.iovecs)+ranges >= cap(op.iovecs) {
				return 0
			}
			apfl.appendGap(gap)
		} else if len(op.frs) == cap(op.frs) && op.frs[len(op.frs)-1].End != fr.Start {
			// Non-contiguous in the MemoryFile, and we're out of space for
			// FileRanges.
			return 0
		}
	}

	// Apply direct length limits.
	n := fr.Length()
	if op.total+n >= apfl.maxReadBytes {
		n = apfl.maxReadBytes - op.total
	}
	if n == 0 {
		return 0
	}
	fr.End = fr.Start + n

	// Collect iovecs, which may further limit length.
	n = 0
	amfl.loads.forEachLoadSlice(fr, func(bs []byte) {
		if len(op.iovecs) > 0 {
			if canMergeIovecAndSlice(op.iovecs[len(op.iovecs)-1], bs) {
				op.iovecs[len(op.iovecs)-1].Len += uint64(len(bs))
				n += uint64(len(bs))
				return
			}
			if len(op.iovecs) == cap(op.iovecs) {
				return
			}
		}
		op.iovecs = append(op.iovecs, unix.Iovec{
			Base: &bs[0],
			Len:  uint64(len(bs)),
		})
		n += uint64(len(bs))
	})
	if n == 0 {
		return 0
	}
	fr.End = fr.Start + n

	// With the length decided, finish updating op.
	if op.total == 0 {
		op.end = off
		op.amfl = amfl
	}
	op.end += n
	op.total += n
	op.background = background
	if len(op.frs) > 0 && op.frs[len(op.frs)-1].End == fr.Start {
		op.frs[len(op.frs)-1].End = fr.End
	} else {
		op.frs = append(op.frs, fr)
	}
	return n
}

// aplFullReadSlack divides maxReadBytes into what a background read may lack of
// it and still count as full-size (aplReadFullBackground): a read through gaps
// ends where the next gap and the pages past it no longer fit, short of
// maxReadBytes by up to a gap.
const aplFullReadSlack = 8

// aplDiscardSlotBytes is the size of the memory that each read puts the bytes
// of the gaps it reads through into, as many times over as they need: the
// larger, the fewer of a read's ranges a gap takes; the smaller, the less
// memory reads write to.
const aplDiscardSlotBytes = 64 << 10

// appendGap appends to apfl.curOp the next gap bytes of the pages file, which
// it reads into the discard slot of its own, as many times over as they need,
// and drops.
//
// Preconditions:
//   - apfl.curOp.total != 0.
//   - apfl.curOp has room for the gap's ranges.
func (apfl *AsyncPagesFileLoad) appendGap(gap uint64) {
	op := apfl.curOp
	slot := uint64(apfl.curOpID) * apfl.discardSlot
	// The MemoryFile's bytes to discard follow the first fileSize bytes that
	// it registered with the pages file (see startAsyncLoads).
	start := op.amfl.loads.fileSize + slot
	for rem := gap; rem != 0; {
		n := min(rem, apfl.discardSlot)
		op.frs = append(op.frs, memmap.FileRange{Start: start, End: start + n})
		op.iovecs = append(op.iovecs, unix.Iovec{Base: &apfl.discard[slot], Len: n})
		rem -= n
	}
	op.end += gap
	op.total += gap
	op.gap += gap
}

func (apfl *AsyncPagesFileLoad) main() {
	// Storage reused between main loop iterations:
	var completions []stateio.Completion
	var wakeups []*aplWaiter
	var decRefs []aplFileRange

	dropDelayedDecRefs := func() {
		if len(decRefs) != 0 {
			for _, fr := range decRefs {
				fr.amfl.f.decAsyncLoadTempRef(fr.FileRange)
			}
			decRefs = decRefs[:0]
		}
	}

	defer func() {
		// Close ar first since this synchronously stops inflight I/O.
		if err := apfl.ar.Close(); err != nil {
			// Completed reads are complete irrespective of err, so log err
			// rather than propagating it.
			log.Warningf("Async page loading: stateio.AsyncReader.Close failed: %v", err)
		}
		if err := unix.Munmap(apfl.discard); err != nil {
			log.Warningf("Async page loading: failed to unmap the memory for the bytes of gaps between pages: %v", err)
		}
		apfl.timeline.End()
		// Wake up any remaining waiters so that they can observe apfl.err().
		// Leave the other segments in asyncMemoryFileLoad.unloaded so that new
		// callers of awaitLoad() will still observe the correct (permanently
		// unloaded) segments.
		apfl.amflsMu.Lock()
		apfl.mu.Lock()
		for amfl := apfl.amfls.Front(); amfl != nil; amfl = amfl.Next() {
			for ulseg := amfl.unloaded.FirstSegment(); ulseg.Ok(); {
				ul := ulseg.ValuePtr()
				ullen := ulseg.Range().Length()
				for _, w := range ul.waiters {
					if w.pending.Add(-ullen) == 0 {
						w.wakeup.Notify(1)
					}
				}
				if ul.decommitted {
					// The pages were decommitted while their read was in
					// flight, and the read failed or was stopped, after
					// writing any or all of them: they hold zeros again, as
					// after the decommit, and need no read, as pages
					// decommitted before their read started need none
					// (cancelDecommittedLoad).
					amfl.f.zeroFile(ulseg.Range())
					ulseg = amfl.unloaded.Remove(ulseg).NextSegment()
					continue
				}
				ul.started = false
				ul.waiters = nil
				ulseg = ulseg.NextSegment()
			}
			amfl.doneLocked(apfl.err())
		}
		asyncLoadWaits.IncrementBy(uint64(apfl.totalWaiters))
		asyncLoadWaitBytes.IncrementBy(apfl.bytesWaited)
		asyncLoadWaitNanoseconds.IncrementBy(uint64(apfl.durWaitedTotal.Nanoseconds()))
		apfl.mu.Unlock()
		apfl.amflsMu.Unlock()
		// Drop the references of the reads that loading ends with: those of
		// the completions processed last, among them a failed read's, and
		// those of the reads that ar.Close() stopped in flight. Only now that
		// their pages are no longer started may they become waste, as
		// dropping the last reference on them makes them (cancelWasteLoad).
		apfl.opsBusy.ForEach(0, uint32(len(apfl.ops)), func(id uint32) bool {
			op := &apfl.ops[id]
			for _, fr := range op.frs {
				if op.loads(fr) {
					decRefs = append(decRefs, aplFileRange{op.amfl, fr})
				}
			}
			return true
		})
		dropDelayedDecRefs()
		activeLoads.remove(apfl)
		if apfl.doneCallback != nil {
			apfl.doneCallback(apfl.err())
		}
		close(apfl.ended)
	}()

	maxParallel := apfl.ar.MaxParallel()
	// prefetchDecided is true once decidePrefetch was called.
	prefetchDecided := false

	// Don't start timing until we have pages to load.
	apfl.lfStatus.Wait()
	timeStart := aplNanotime()
	// The trace's times are Unix nanoseconds: aplNanotime() plus wallOffset.
	wallOffset := time.Now().UnixNano() - timeStart
	// Background reads may use every slot but one, which is kept for awaited
	// reads (see mayStartBackgroundRead).
	apfl.bgBudget.init(timeStart, apfl.maxReadBytes, uint64(max(maxParallel-1, 1))*apfl.maxReadBytes, apfl.parallelReads)
	apfl.timeline.Reached("async page loading started")
	if log.IsLogging(log.Debug) {
		log.Debugf("Async page loading started")
		progressTicker := time.NewTicker(5 * time.Second)
		progressStopC := make(chan struct{})
		defer func() { close(progressStopC) }()
		go func() {
			timeLast := timeStart
			bytesLoadedLast := uint64(0)
			for {
				select {
				case <-progressStopC:
					progressTicker.Stop()
					return
				case <-progressTicker.C:
					// Take a snapshot of our progress.
					apfl.mu.Lock()
					totalWaiters := apfl.totalWaiters
					timeStartWaiters := apfl.timeStartWaiters
					durWaitedOne := apfl.durWaitedOne
					durWaitedTotal := apfl.durWaitedTotal
					bytesWaited := apfl.bytesWaited
					bytesLoaded := apfl.bytesLoaded
					apfl.mu.Unlock()
					now := aplNanotime()
					durTotal := time.Duration(now - timeStart)
					// apfl can have at least one waiter for a very long time
					// due to new waiters enqueueing before old ones are
					// served; avoid apparent jumps in durWaitedOne.
					if timeStartWaiters < now {
						durWaitedOne += time.Duration(now - timeStartWaiters)
					}
					durDelta := time.Duration(now - timeLast)
					bytesLoadedDelta := bytesLoaded - bytesLoadedLast
					bandwidthSinceLast := float64(bytesLoadedDelta) * 1e-6 / durDelta.Seconds()
					apfl.timeline.Reached(fmt.Sprintf("%.3f MB/s", bandwidthSinceLast))
					log.Infof("Async page loading in progress for %s (%d bytes, %.3f MB/s); since last update %s ago: %d bytes, %.3f MB/s; %d waiters waited %v~%v for %d bytes", durTotal.Round(time.Millisecond), bytesLoaded, float64(bytesLoaded)*1e-6/durTotal.Seconds(), durDelta.Round(time.Millisecond), bytesLoadedDelta, bandwidthSinceLast, totalWaiters, durWaitedOne.Round(time.Millisecond), durWaitedTotal.Round(time.Millisecond), bytesWaited)
					timeLast = now
					bytesLoadedLast = bytesLoaded
				}
			}
		}()
	}

	for {
		// FailAsyncPageLoads ends loading as a failed read does, the reads
		// in flight stopped as it ends.
		if reason := apfl.failReason.Load(); reason != nil {
			log.Warningf("Async page loading failed: %s", *reason)
			apfl.mu.Lock()
			apfl.errVal.Store(linuxerr.EIO)
			apfl.mu.Unlock()
			apfl.endedByFail.Store(true)
			return
		}

		// Enqueue as many reads as possible.
		apfl.yield.heldBack = false
		if !apfl.canEnqueue() {
			panic("main loop invariant failed")
		}
		// Prioritize reading pages with waiters. As for pages without waiters
		// below, a reference is taken on the pages each read loads, and
		// dropped once it completes: a waiter holds a reference on the pages
		// it awaits only until it stops waiting, which it may do before they
		// are loaded, cut short (CancelAwaits), and the pages must not become
		// waste while they are read into (which would allow them to be racily
		// released or recycled). This takes f.mu of the MemoryFile that the
		// pages at the front of apfl.priority belong to before apfl.mu, as
		// lock order requires, for as long as the front's pages are its.
		for apfl.canEnqueue() {
			apfl.mu.Lock()
			if apfl.priority.Empty() {
				apfl.mu.Unlock()
				break
			}
			amfl := apfl.priority.PeekFront().amfl
			apfl.mu.Unlock()
			amfl.f.mu.Lock()
			apfl.mu.Lock()
			for apfl.canEnqueue() && !apfl.priority.Empty() && apfl.priority.PeekFront().amfl == amfl {
				fr := apfl.priority.PopFront()
				// All pages in apfl.priority had non-zero waiters when they
				// were added, and were split around fr by
				// fr.amfl.awaitLoad(), and fr.amfl.unloaded never merges
				// segments with waiters. Thus, we don't need to split around
				// fr again, and fr.Intersect(ulseg.Range()) ==
				// ulseg.Range(). Pages whose waiters were cut short since may
				// have become waste, and pages may have been decommitted,
				// either of which removed them from fr.amfl.unloaded; those
				// that remain there have references, since amfl.f.mu is
				// locked.
				ulseg := fr.amfl.unloaded.LowerBoundSegment(fr.Start)
				for ulseg.Ok() && ulseg.Start() < fr.End {
					ul := ulseg.ValuePtr()
					ulFR := ulseg.Range()
					if ul.started {
						fr.Start = ulFR.End
						ulseg = ulseg.NextSegment()
						continue
					}
					n := apfl.enqueueRange(fr.amfl, ulFR, ul.off, false /* background */)
					if n == 0 {
						// Try again in the next iteration of the main loop,
						// when we have space in the queue again.
						apfl.priority.PushFront(fr)
						break
					}
					ulFR.End = ulFR.Start + n
					ulseg = fr.amfl.unloaded.SplitAfter(ulseg, ulFR.End)
					ulseg.ValuePtr().started = true
					amfl.f.incAsyncLoadTempRefLocked(ulFR)
					fr.Start = ulFR.End
					if fr.Length() > 0 {
						// Cycle the rest of fr to the end of apl.priority.
						// This prevents large awaited reads from starving
						// other waiters.
						apfl.priority.PushBack(fr)
						break
					}
					ulseg = apfl.readAheadLocked(ulseg).NextSegment()
				}
			}
			apfl.mu.Unlock()
			amfl.f.mu.Unlock()
		}
		// Fill remaining queue with reads for pages with no waiters.
		throttled := apfl.throttled.Load()
		maySweep := !throttled || (apfl.qavail == maxParallel && apfl.curOp == nil)
		if apfl.hold.held() {
			// Read the working sets of all MemoryFiles now, without waiting
			// for the first round to tell whether they are worth reading
			// first (see decidePrefetch), and other pages only once no
			// background read is in flight, one read at a time.
			if apfl.canEnqueue() {
				apfl.enqueuePrefetch()
			}
			throttled = true
			maySweep = apfl.bgInflight == 0 && apfl.curOp == nil
		}
		if apfl.canEnqueue() && maySweep {
			apfl.amflsMu.Lock()
			// Unawaited loads from earlier MemoryFiles are prioritized over
			// unawaited loads from later MemoryFiles. Callers of
			// MemoryFile.LoadFrom() (in //pkg/sentry/kernel) always load the
			// MemoryFile containing application memory before other
			// MemoryFiles (which most often store disk state); thus, this
			// property ensures that application memory is prioritized over
			// disk state. This is reasonable since memory latency is
			// significantly lower than disk latency, so applications are
			// likely to be more sensitive to elevated memory latency due to
			// awaited loads vs. elevated disk latency.
			for amfl := apfl.amfls.Front(); amfl != nil; amfl = amfl.Next() {
				amfl.f.mu.Lock()
				apfl.mu.Lock()
				full := apfl.prefetch && apfl.enqueuePrefetchLocked(amfl)
				for !full && amfl.sweepIndex < len(amfl.sweep) {
					e := &amfl.sweep[amfl.sweepIndex]
					ulseg := amfl.unloaded.LowerBoundSegment(max(e.Start, amfl.sweepNext))
					for ulseg.Ok() && ulseg.Start() < e.End {
						ul := ulseg.ValuePtr()
						ulFR := ulseg.Range()
						if ul.started {
							amfl.sweepNext = ulFR.End
							ulseg = ulseg.NextSegment()
							continue
						}
						// We need to take page references during reading to
						// prevent pages from becoming waste due to concurrent
						// dropping of the last reference.
						var n uint64
						if throttled && apfl.curOp != nil {
							// Only extend the single throttled read.
							n = apfl.combine(amfl, ulFR, ul.off, true /* background */)
						} else {
							n = apfl.enqueueRange(amfl, ulFR, ul.off, true /* background */)
						}
						if n == 0 {
							full = true
							break
						}
						partial := n < ulFR.Length()
						ulFR.End = ulFR.Start + n
						ulseg = amfl.unloaded.SplitAfter(ulseg, ulFR.End)
						ulseg.ValuePtr().started = true
						amfl.sweepNext = ulFR.End
						amfl.f.incAsyncLoadTempRefLocked(ulFR)
						if (throttled && partial) || !apfl.canEnqueue() {
							full = true
							break
						}
						ulseg = ulseg.NextSegment()
					}
					if !full {
						amfl.sweepIndex++
						amfl.sweepNext = 0
					}
				}
				apfl.mu.Unlock()
				amfl.f.mu.Unlock()
				if full {
					break
				}
			}
			apfl.amflsMu.Unlock()
		}
		// Flush pending op.
		if apfl.curOp != nil {
			apfl.enqueueCurOp()
		}

		if apfl.qavail == maxParallel && apfl.yield.heldBack {
			// Nothing is in flight, and what is left to load yields.
			apfl.awaitYield()
			continue
		}
		if apfl.qavail == maxParallel {
			// We are out of work to do.
			ev := apfl.lfStatus.Wait()
			if ev&aplLFPending != 0 {
				// We may have raced with MemoryFile.LoadFrom() inserting into
				// asyncMemoryFileLoad.unloaded.
				apfl.lfStatus.Ack(aplLFPending)
				continue
			}
			if ev&aplLFDone == 0 && ev&aplLFFail != 0 {
				// FailAsyncPageLoads ends loading, at the top of the loop.
				continue
			}
			if ev&aplLFDone != 0 {
				// Successfully completed all loading for all MemoryFiles.
				durTotal := time.Duration(aplNanotime() - timeStart)
				apfl.mu.Lock()
				log.Infof("Async page loading completed in %s (%d bytes, %.3f MB/s; %d bytes not read, freed or decommitted first); %d waiters waited %v~%v for %d bytes; background reads in flight bounded to %d bytes (%s); %d bytes of gaps between pages read through", durTotal.Round(time.Millisecond), apfl.bytesLoaded, float64(apfl.bytesLoaded)*1e-6/durTotal.Seconds(), apfl.bytesCanceled, apfl.totalWaiters, apfl.durWaitedOne.Round(time.Millisecond), apfl.durWaitedTotal.Round(time.Millisecond), apfl.bytesWaited, apfl.bgBudget.bytes, &apfl.bgBudget, apfl.gapBytesRead)
				apfl.stats = AsyncPagesFileLoadStats{
					Done:                     true,
					Bytes:                    apfl.bytesLoaded,
					Duration:                 durTotal,
					Waiters:                  uint64(apfl.totalWaiters),
					WaitedOne:                apfl.durWaitedOne,
					WaitedTotal:              apfl.durWaitedTotal,
					WaitedBytes:              apfl.bytesWaited,
					WorkingSetBytes:          apfl.prefetchTotal,
					WorkingSetReadFirstBytes: apfl.prefetched,
				}
				if apfl.prefetchTotal != 0 {
					log.Infof("Async page loading read %d of %d bytes of working sets first", apfl.prefetched, apfl.prefetchTotal)
				}
				apfl.mu.Unlock()
				return
			}
			panic(fmt.Sprintf("unknown events in lfStatus: %#x", ev))
		}

		// Wait for any number of reads to complete, or, if a read can be
		// enqueued, for a waiter to need one; or for FailAsyncPageLoads, which
		// wakes both waits (fail), to end loading. A pages file that cannot
		// wait so (a stateio.AsyncReader that is not a WaitOrAsyncReader) ends
		// it at its next completion.
		var err error
		switch {
		case apfl.waitOr != nil && apfl.canEnqueue():
			completions, err = apfl.waitOr.WaitOr(completions[:0], apfl.wake)
		case apfl.waitOr != nil:
			// With no read to add, only a completion or FailAsyncPageLoads
			// ends this wait. A WaitOr may still return without completions,
			// as stateipc's does for a wake forwarded to its server after
			// the wait it was meant for had returned: the loop's top, which
			// adds reads, must not run then.
			for {
				completions, err = apfl.waitOr.WaitOr(completions[:0], apfl.failC)
				if err != nil || len(completions) != 0 || apfl.failReason.Load() != nil {
					break
				}
			}
		default:
			completions, err = apfl.ar.Wait(completions[:0], 1 /* minCompletions */)
		}
		if err == nil && len(completions) == 0 {
			continue
		}
		if err != nil {
			log.Warningf("Async page loading failed: stateio.AsyncReader.Wait failed: %v", err)
			apfl.mu.Lock()
			apfl.errVal.Store(linuxerr.EIO)
			apfl.mu.Unlock()
			return
		}

		// Process completions.
		now := aplNanotime()
		apfl.amflsMu.Lock()
		apfl.mu.Lock()
		apfl.bgBudget.unloaded = apfl.bytesTotal - apfl.bytesLoaded
		failed := false
		for _, c := range completions {
			op := &apfl.ops[c.ID]
			apfl.opsBusy.Remove(uint32(c.ID))
			apfl.qavail++
			kind := aplReadAwaited
			if op.background {
				kind = aplReadBackground
				if op.total >= apfl.maxReadBytes-apfl.maxReadBytes/aplFullReadSlack {
					kind = aplReadFullBackground
				}
			}
			if !op.background {
				apfl.awaitedInflight--
				apfl.yield.awaitedReadCompleted(now, op.issued, apfl.bgBudget.timeLeft())
			}
			apfl.bgBudget.readCompleted(now, c.N, op.issued, kind, op.bgInflight, op.awaitedInflight)
			if apfl.trace {
				log.Infof("Async page loading trace: loader %p op %d %s off %d bytes %d gap %d issued %d completed %d bg-inflight %d budget %d floor %d drops %d", apfl, c.ID, kind, op.off(), op.total, op.gap, op.issued+wallOffset, now+wallOffset, op.bgInflight, apfl.bgBudget.bytes, apfl.bgBudget.floor, apfl.bgBudget.drops)
			}
			if op.firstRound {
				apfl.firstRoundClosed = true
				apfl.firstRoundDone++
				apfl.firstRoundBytes += c.N
			}
			if op.background {
				apfl.bgInflight -= op.total
			}
			// Delay f.decAsyncLoadTempRef(fr) until after dropping locks. This is required
			// to avoid lock recursion via dropping the last reference =>
			// asyncMemoryFileLoad.cancelWasteLoad() => apfl.mu.Lock().
			for _, fr := range op.frs {
				if op.loads(fr) {
					decRefs = append(decRefs, aplFileRange{op.amfl, fr})
				}
			}
			if failed {
				continue
			}
			if c.N != op.total {
				log.Warningf("Async page loading failed: read for MemoryFile(%p) pages %v (total %d bytes) returned %d bytes, error: %v", op.amfl.f, op.frs, op.total, c.N, c.Err)
				apfl.errVal.Store(linuxerr.EIO)
				// Still release the references of the other completions
				// (the deferred cleanup drops them, once their pages are
				// no longer started), and wake the waiters of those already
				// processed: their pages are loaded and no longer in
				// unloaded, where the deferred cleanup finds the waiters to
				// wake.
				failed = true
				continue
			}
			apfl.bytesLoaded += op.total - op.gap
			apfl.gapBytesRead += op.gap
			amfl := op.amfl
			haveWaiters := false
			for _, fr := range op.frs {
				if !op.loads(fr) {
					continue
				}
				// All pages in fr have been started and were split around fr
				// when they were started (above), and fr.amfl.unloaded never
				// merges started segments. Thus, we don't need to split around
				// fr again, and fr.Intersect(ulseg.Range()) == ulseg.Range().
				for ulseg := amfl.unloaded.FindSegment(fr.Start); ulseg.Ok() && ulseg.Start() < fr.End; ulseg = amfl.unloaded.Remove(ulseg).NextSegment() {
					ul := ulseg.ValuePtr()
					ullen := ulseg.Range().Length()
					if !ul.started {
						panic(fmt.Sprintf("MemoryFile(%p): completion of %v includes pages %v that were never started", amfl.f, fr, ulseg.Range()))
					}
					if ul.decommitted {
						// The read wrote pages decommitted while it was in
						// flight; they must read as zeros, as they did after
						// the decommit, before anyone can find them loaded.
						amfl.f.zeroFile(ulseg.Range())
					}
					for _, w := range ul.waiters {
						haveWaiters = true
						if w.pending.Add(-ullen) == 0 {
							wakeups = append(wakeups, w)
							// This definition of "wait time" skips the time
							// taken for w to wake up (bad), but avoids having
							// to lock apfl.mu again in apfl.awaitLoad()
							// (good).
							apfl.durWaitedTotal += time.Duration(now - w.timeStart)
							apfl.numWaiters--
							if apfl.numWaiters == 0 {
								apfl.durWaitedOne += time.Duration(now - apfl.timeStartWaiters)
								apfl.timeStartWaiters = math.MaxInt64
							}
						}
					}
				}
			}
			if logAwaitedLoads && haveWaiters {
				log.Infof("MemoryFile(%p): awaited opid %d complete, read %d bytes: %v", op.amfl.f, c.ID, op.total, op.frs)
			}
			// Keep amfl.minUnloaded up to date. We can only determine this
			// accurately if insertions into amfl.unloaded are complete.
			if amfl.lfDone {
				if amfl.unloaded.IsEmpty() {
					amfl.completeLocked()
				} else {
					amfl.minUnloaded.Store(amfl.unloaded.FirstSegment().Start())
				}
			}
		}
		apfl.mu.Unlock()
		apfl.amflsMu.Unlock()
		for _, w := range wakeups {
			w.wakeup.Notify(1)
		}
		wakeups = wakeups[:0]
		if failed {
			return
		}
		dropDelayedDecRefs()
		apfl.bgBudget.update(now)
		if !prefetchDecided && apfl.firstRoundClosed && apfl.firstRoundDone == apfl.firstRoundReads {
			prefetchDecided = true
			apfl.decidePrefetch(float64(apfl.firstRoundBytes) / time.Duration(now-apfl.firstRoundStart).Seconds())
		}
	}
}

// readAheadLocked extends the awaited read under construction, whose last pages
// are ulseg's, with the pages after them in both the MemoryFile and the pages
// file, up to aplReadAhead bytes in all, if the pages file is served in order:
// the application likely needs them next, and reading them now costs less than
// another read. It returns the segment of the last pages the read loads.
//
// Preconditions: As for apfl.combine; ulseg.Ok(); the MemoryFile's mu and
// apfl.mu must be locked.
func (apfl *AsyncPagesFileLoad) readAheadLocked(ulseg aplUnloadedIterator) aplUnloadedIterator {
	for apfl.curOp != nil && apfl.curOp.total < aplReadAhead && apfl.servedInOrder() {
		amfl := apfl.curOp.amfl
		next := ulseg.NextSegment()
		if !next.Ok() || next.Start() != ulseg.End() || next.ValuePtr().started || len(next.ValuePtr().waiters) != 0 || next.ValuePtr().off != apfl.curOp.end {
			break
		}
		fr := next.Range()
		fr.End = min(fr.End, fr.Start+aplReadAhead-apfl.curOp.total)
		n := apfl.combine(amfl, fr, next.ValuePtr().off, false /* background */)
		if n == 0 {
			break
		}
		fr.End = fr.Start + n
		ulseg = amfl.unloaded.SplitAfter(next, fr.End)
		ulseg.ValuePtr().started = true
		amfl.f.incAsyncLoadTempRefLocked(fr)
	}
	return ulseg
}

// decidePrefetch decides, once the first round of background reads has
// completed, whether to read the working sets of the MemoryFiles loading from
// the pages file before their other pages. Not if the pages file serves reads
// in order, as a disk does: background reads yield to awaited ones there (see
// aplYield), which read ahead, so that the application's first pages come first
// without the set, while the set's scattered reads delay them: restoring 1.1 GB
// from a disk of 420 MB/s, a working set of 46 MiB in 621 ranges read first
// brought an application's first answer after 1.2 s rather than 0.84 s. Nor if
// the pages file, delivering bandwidth bytes per second as it did to the first
// round, would deliver all of their pages within aplPrefetchMinLoadTime. The
// first round measures the bandwidth of as many reads as loading starts with,
// in parallel on an object store as in order on a disk: the first read alone
// delivers all of a disk's bandwidth, but only a fraction of an object store's.
func (apfl *AsyncPagesFileLoad) decidePrefetch(bandwidth float64) {
	apfl.mu.Lock()
	remaining, prefetchTotal := apfl.bytesTotal-apfl.bytesLoaded, apfl.prefetchTotal
	apfl.mu.Unlock()
	if prefetchTotal == 0 {
		return
	}
	if apfl.servedInOrder() {
		log.Infof("Async page loading: not reading working sets first, since the pages file serves reads in order")
		return
	}
	estimate := time.Duration(float64(remaining) / bandwidth * float64(time.Second))
	if estimate < aplPrefetchMinLoadTime {
		log.Infof("Async page loading: not reading working sets first, since the rest of the pages file loads in about %v", estimate.Round(time.Millisecond))
		return
	}
	apfl.prefetch = true
	log.Infof("Async page loading: reading working sets (%d bytes) first; the rest of the pages file loads in about %v", prefetchTotal, estimate.Round(time.Millisecond))
}

// enqueuePrefetch enqueues background reads of the pages of the working sets
// of all MemoryFiles that are not being loaded, as far as it can.
//
// Preconditions: apfl.canEnqueue() == true.
func (apfl *AsyncPagesFileLoad) enqueuePrefetch() {
	apfl.amflsMu.Lock()
	defer apfl.amflsMu.Unlock()
	for amfl := apfl.amfls.Front(); amfl != nil; amfl = amfl.Next() {
		amfl.f.mu.Lock()
		apfl.mu.Lock()
		full := apfl.enqueuePrefetchLocked(amfl)
		apfl.mu.Unlock()
		amfl.f.mu.Unlock()
		if full {
			return
		}
	}
}

// fillPrefetchLocked adds to amfl.prefetch the pages between those of the
// working set in the pages file that background reads would read through and
// drop (see combine), for them to load instead. Dropped, they were read twice,
// the second time in the sweep: of an image of 1.5 GB, whose working set of 471
// MiB lay scattered over all of it, loading read 1.1 GB twice from an S3-like
// store, and the application's first answer came after 9.7 s rather than 7.8 s.
// Loaded, a set scattered so is read as the sweep would, and a compact one
// first, as before.
//
// Preconditions: amfl.f.mu and apfl.mu must be locked.
func (apfl *AsyncPagesFileLoad) fillPrefetchLocked(amfl *asyncMemoryFileLoad) {
	amfl.prefetchFilled = true
	// At most half a read, so that a read holds more of the set's pages, or
	// of pages near them, than of one gap.
	maxGap := min(apfl.bgBudget.gapBytes(), apfl.maxReadBytes/2)
	filled := make([]aplPrefetchRange, 0, len(amfl.prefetch))
	sweep := amfl.sweep
	var end uint64
	for i, pfr := range amfl.prefetch {
		if i != 0 && pfr.off > end && pfr.off-end <= maxGap {
			for len(sweep) != 0 && sweep[0].off+sweep[0].Length() <= end {
				sweep = sweep[1:]
			}
			for j := 0; j < len(sweep) && sweep[j].off < pfr.off; j++ {
				e := sweep[j]
				from, to := max(e.off, end), min(e.off+e.Length(), pfr.off)
				filled = append(filled, aplPrefetchRange{aplExtent{memmap.FileRange{Start: e.Start + (from - e.off), End: e.Start + (to - e.off)}, from}, false})
			}
		}
		filled = append(filled, pfr)
		end = pfr.off + pfr.Length()
	}
	amfl.prefetch = filled
	// Pages being loaded already are passed over.
	amfl.prefetchIndex, amfl.prefetchNext = 0, 0
}

// enqueuePrefetchLocked enqueues background reads of the pages of amfl's
// working set, and of those that fillPrefetchLocked added, that are not being
// loaded, in pages file order, and returns true if it could not enqueue all of
// them.
//
// Preconditions:
//   - amfl.f.mu and apfl.mu must be locked.
//   - apfl.canEnqueue() == true.
func (apfl *AsyncPagesFileLoad) enqueuePrefetchLocked(amfl *asyncMemoryFileLoad) bool {
	// The sweep is set after the working set (see MemoryFile.LoadFrom).
	if apfl.prefetch && !amfl.prefetchFilled && len(amfl.prefetch) != 0 && len(amfl.sweep) != 0 {
		apfl.fillPrefetchLocked(amfl)
	}
	for amfl.prefetchIndex < len(amfl.prefetch) {
		pfr := amfl.prefetch[amfl.prefetchIndex]
		ulseg := amfl.unloaded.LowerBoundSegment(max(pfr.Start, amfl.prefetchNext))
		for ulseg.Ok() && ulseg.Start() < pfr.End {
			if ulseg.ValuePtr().started {
				amfl.prefetchNext = ulseg.End()
				ulseg = ulseg.NextSegment()
				continue
			}
			ulFR := ulseg.Range().Intersect(pfr.FileRange)
			ulseg = amfl.unloaded.Isolate(ulseg, ulFR)
			// As in the sweep, take page references during reading.
			n := apfl.enqueueRange(amfl, ulFR, ulseg.ValuePtr().off, true /* background */)
			if n == 0 {
				return true
			}
			ulFR.End = ulFR.Start + n
			ulseg = amfl.unloaded.SplitAfter(ulseg, ulFR.End)
			ulseg.ValuePtr().started = true
			amfl.prefetchNext = ulFR.End
			amfl.f.incAsyncLoadTempRefLocked(ulFR)
			if pfr.inSet {
				apfl.prefetched += n
			}
			if !apfl.canEnqueue() {
				return true
			}
			ulseg = ulseg.NextSegment()
		}
		amfl.prefetchIndex++
		amfl.prefetchNext = 0
	}
	return false
}

// cancelWasteLoad cancels loading of pages in fr.
//
// Preconditions:
// - All pages in fr must be becoming waste pages.
// - fr must be page-aligned.
func (loads *asyncMemoryFileLoads) cancelWasteLoad(fr memmap.FileRange) {
	for _, amfl := range loads.amfls {
		if amfl != nil {
			amfl.cancelWasteLoad(fr)
		}
	}
}

// Preconditions:
// - All pages in fr must be becoming waste pages.
// - fr must be page-aligned.
func (amfl *asyncMemoryFileLoad) cancelWasteLoad(fr memmap.FileRange) {
	// Lockless fast path:
	if fr.End <= amfl.minUnloaded.Load() {
		return
	}

	apfl := amfl.pf
	var wakeups []*aplWaiter
	apfl.mu.Lock()
	now := aplNanotime()
	amfl.unloaded.RemoveRangeWith(fr, func(ulseg aplUnloadedIterator) {
		ul := ulseg.ValuePtr()
		if ul.started {
			// This shouldn't be possible since page references are held while
			// reading (see MemoryFile.asyncPageLoadMain()).
			panic(fmt.Sprintf("pages %v becoming waste during inflight read from async loading", ulseg.Range()))
		}
		// Waiters need not hold references on the pages they wait for
		// (MemoryFile.AwaitLoad): pages freed while they wait have no
		// contents left to wait for.
		ullen := ulseg.Range().Length()
		wakeups = apfl.unwaitLocked(ul, ullen, now, wakeups)
		apfl.cancelLocked(ullen)
	})
	apfl.mu.Unlock()
	for _, w := range wakeups {
		w.wakeup.Notify(1)
	}
}

// unwaitLocked records that the ullen bytes of ul's pages will not be loaded,
// so that its waiters no longer wait for them, and appends to wakeups, which
// it returns, the waiters that wait for no other page and must be woken.
//
// Preconditions: apfl.mu must be locked.
func (apfl *AsyncPagesFileLoad) unwaitLocked(ul *aplUnloadedInfo, ullen uint64, now int64, wakeups []*aplWaiter) []*aplWaiter {
	for _, w := range ul.waiters {
		if w.pending.Add(-ullen) == 0 {
			wakeups = append(wakeups, w)
			apfl.durWaitedTotal += time.Duration(now - w.timeStart)
			apfl.numWaiters--
			if apfl.numWaiters == 0 {
				apfl.durWaitedOne += time.Duration(now - apfl.timeStartWaiters)
				apfl.timeStartWaiters = math.MaxInt64
			}
		}
	}
	return wakeups
}

// cancelLocked records that n bytes of the MemoryFiles' pages will not be
// loaded, their pages freed or decommitted before their read started, so
// that the bytes left to load (bytesTotal - bytesLoaded) no longer count them.
//
// Preconditions: apfl.mu must be locked.
func (apfl *AsyncPagesFileLoad) cancelLocked(n uint64) {
	apfl.bytesTotal -= n
	apfl.bytesCanceled += n
}

// cancelDecommittedLoad cancels loading of the pages of fr, which are being
// decommitted (MemoryFile.Decommit), so that they read as zeros from then on
// rather than as the data that loading would write over them: pages whose
// read has not started are no longer loaded, their waiters woken as their
// read's completion would wake them, and pages whose read is in flight are
// decommitted again by the loader as the read completes, or as loading ends
// if the read fails.
//
// Preconditions:
// - At least one reference must be held on all pages in fr.
// - fr must be page-aligned.
func (loads *asyncMemoryFileLoads) cancelDecommittedLoad(fr memmap.FileRange) {
	for _, amfl := range loads.amfls {
		if amfl != nil {
			amfl.cancelDecommittedLoad(fr)
		}
	}
}

// Preconditions: As for asyncMemoryFileLoads.cancelDecommittedLoad.
func (amfl *asyncMemoryFileLoad) cancelDecommittedLoad(fr memmap.FileRange) {
	// Lockless fast path:
	if fr.End <= amfl.minUnloaded.Load() {
		return
	}

	apfl := amfl.pf
	var wakeups []*aplWaiter
	apfl.mu.Lock()
	now := aplNanotime()
	for ulseg := amfl.unloaded.LowerBoundSegment(fr.Start); ulseg.Ok() && ulseg.Start() < fr.End; {
		ulseg = amfl.unloaded.Isolate(ulseg, fr)
		ul := ulseg.ValuePtr()
		if ul.started {
			// The completion of the read finds every segment of the
			// ranges it reads, whether or not they were split since.
			ul.decommitted = true
			ulseg = ulseg.NextSegment()
			continue
		}
		ullen := ulseg.Range().Length()
		wakeups = apfl.unwaitLocked(ul, ullen, now, wakeups)
		apfl.cancelLocked(ullen)
		ulseg = amfl.unloaded.Remove(ulseg).NextSegment()
	}
	apfl.mu.Unlock()
	for _, w := range wakeups {
		w.wakeup.Notify(1)
	}
}

type aplUnloadedSetFunctions struct{}

func (aplUnloadedSetFunctions) MinKey() uint64 {
	return 0
}

func (aplUnloadedSetFunctions) MaxKey() uint64 {
	return math.MaxUint64
}

func (aplUnloadedSetFunctions) ClearValue(ul *aplUnloadedInfo) {
	ul.waiters = nil
}

func (aplUnloadedSetFunctions) Merge(fr1 memmap.FileRange, ul1 aplUnloadedInfo, fr2 memmap.FileRange, ul2 aplUnloadedInfo) (aplUnloadedInfo, bool) {
	if ul1.off+fr1.Length() != ul2.off {
		return aplUnloadedInfo{}, false
	}
	if ul1.started || ul2.started || len(ul1.waiters) != 0 || len(ul2.waiters) != 0 {
		// Merging would be counterproductive, since we expect that these
		// segments will shortly be removed (separately) based on AIO
		// completions, which would just necessitate splitting again.
		return aplUnloadedInfo{}, false
	}
	return ul1, true
}

func (aplUnloadedSetFunctions) Split(fr memmap.FileRange, ul aplUnloadedInfo, splitAt uint64) (aplUnloadedInfo, aplUnloadedInfo) {
	ul2 := aplUnloadedInfo{
		off:         ul.off + (splitAt - fr.Start),
		started:     ul.started,
		decommitted: ul.decommitted,
		// Setting cap(ul2.waiters) == len(ul2.waiters) makes ul2
		// "copy-on-append", saving an allocation if ul2 is never appended-to.
		// This is safe since existing elements in ul.waiters will never be
		// mutated.
		waiters: ul.waiters[:len(ul.waiters):len(ul.waiters)],
	}
	return ul, ul2
}

func (f *MemoryFile) getClientFileRangeSettings(fileSize uint64) []stateio.ClientFileRangeSetting {
	if !f.opts.AdviseHugepage && !f.opts.AdviseNoHugepage {
		return nil
	}
	var cfrs []stateio.ClientFileRangeSetting
	f.forEachChunk(memmap.FileRange{0, fileSize}, func(chunk *chunkInfo, chunkFR memmap.FileRange) bool {
		if chunk.huge {
			if f.opts.AdviseHugepage {
				cfrs = append(cfrs, stateio.ClientFileRangeSetting{
					FileRange: chunkFR,
					Property:  stateio.PropertyHugepage,
				})
			}
		} else {
			if f.opts.AdviseNoHugepage {
				cfrs = append(cfrs, stateio.ClientFileRangeSetting{
					FileRange: chunkFR,
					Property:  stateio.PropertyNoHugepage,
				})
			}
		}
		return true
	})
	return cfrs
}
