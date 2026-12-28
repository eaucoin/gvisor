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

package kernel

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"gvisor.dev/gvisor/pkg/context"
	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/metric"
	"gvisor.dev/gvisor/pkg/sentry/checkpoint"
	"gvisor.dev/gvisor/pkg/sentry/pgalloc"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
	"gvisor.dev/gvisor/pkg/sync"
)

// Dirty tracking.
//
// With dirty tracking, the Kernel records which pages of its savable
// MemoryFiles are written between saves, so that a save can write only the
// pages changed since the image the Kernel was last saved to or restored from
// (pgalloc's dirty.go describes the MemoryFile side). Tracking starts at the
// end of every successful save and at every restore, and is divided into
// epochs: DirtyEpoch ends one, returning the pages dirtied during it, and
// starts the next.
//
// MemoryFiles see the writes of the Sentry. Application stores through the
// platform's mappings of MemoryFiles are reported by dirty sources.

// A DirtySource moves writes that MemoryFile marks cannot see (application
// stores through page tables) into MemoryFile dirty sets.
type DirtySource interface {
	// Name returns the source's name, for logging.
	Name() string

	// Arm makes the next write to every tracked page observable. If paused
	// is true, the kernel is paused, and quiesced, for the duration of the
	// call; otherwise tasks may run, and Arm must not lose writes racing with
	// it.
	Arm(ctx context.Context, paused bool) error

	// Harvest moves the writes observed since the last call to Arm or
	// Harvest into the MemoryFiles' dirty sets, with
	// pgalloc.MemoryFile.MarkDirty.
	Harvest(ctx context.Context) error
}

// DirtyTrackingOpts configures dirty tracking.
type DirtyTrackingOpts struct {
	// Sources report application writes. Dirty tracking is enabled if
	// Sources is not empty.
	Sources []DirtySource

	// If Verify is true, every save checks that every page whose contents
	// changed since the previous save or restore was reported dirty, and
	// fails if one was not ("escaped"). Verification hashes every page at the
	// end of every save and restore, and restores wait for every page to be
	// loaded; it is meant for tests and debugging.
	Verify bool

	// If CoW is not nil, saves that resume the Kernel and write a pages file
	// from the Sentry's buffers are copy-on-write (pgalloc's cow.go): their
	// pause ends at their save point, and their pages are written while tasks
	// run. CoW requires tracking by write-protection, which marks every write
	// before it lands.
	CoW *pgalloc.CoWOpts
}

// dirtyTracking is the dirty tracking state of a Kernel.
type dirtyTracking struct {
	DirtyTrackingOpts

	// mfs are the tracked MemoryFiles, the application MemoryFile first.
	// mfs is only mutated with the Kernel paused, during saves and
	// restores.
	mfs []*pgalloc.MemoryFile

	// last is the image that the Kernel was last saved to or restored from,
	// if it has a pages file: the parent of the next incremental save. last
	// is only mutated during saves and restores, which are serialized, with
	// the Kernel paused but at the end of a copy-on-write save: those whose
	// pages are written in the background mutate it in the background, and
	// readers wait for them first (WaitCoWSave).
	last *checkpointimage.Image

	// If copying is not nil, it waits for the pages of the copy-on-write save
	// that SaveTo returned from at its save point to be written, and ends the
	// save; see TakeCoWSave.
	copying func() error

	// copyingSave is the copy-on-write save that copying ends.
	copyingSave *pgalloc.CoWSave

	// copiedMu protects copied.
	copiedMu sync.Mutex

	// If copied is not nil, it is closed once the copy-on-write save whose
	// pages are written in the background (CopyCoWSaveInBackground) has
	// written them.
	//
	// +checklocks:copiedMu
	copied chan struct{}
}

var dirtyEscapes = metric.MustCreateNewUint64Metric("/checkpoint/dirty_tracking_escapes", metric.Uint64Metadata{
	Cumulative:  true,
	Description: "Pages found changed without being reported dirty by dirty tracking verification.",
})

// ErrCoWPinned fails a copy-on-write save of a Kernel of which memory was
// pinned (mm.MemoryManager.Pin), as devices that write to it directly, by
// DMA, pin it: their writes are not marked, so the save cannot copy the
// memory before them.
var ErrCoWPinned = errors.New("memory is pinned for devices")

// ErrDirtyTrackingEscapes fails a save whose verification found pages changed
// without being reported dirty.
var ErrDirtyTrackingEscapes = errors.New("pages changed without being reported dirty")

// SetDirtyTracking configures dirty tracking. It must be called before the
// Kernel is started or restored.
func (k *Kernel) SetDirtyTracking(opts DirtyTrackingOpts) {
	k.dirty.DirtyTrackingOpts = opts
}

// DirtyTrackingEnabled returns true if dirty tracking is enabled.
func (k *Kernel) DirtyTrackingEnabled() bool {
	return len(k.dirty.Sources) != 0
}

// CoWSavesEnabled returns true if saves that leave the Kernel running may be
// copy-on-write (see CoWSaveApplies).
func (k *Kernel) CoWSavesEnabled() bool {
	return k.dirty.CoW != nil
}

// LastImageDigest returns the digest of the image that k was last saved to or
// restored from, which an incremental save may have as its parent, and true;
// or false if there is none.
func (k *Kernel) LastImageDigest() (checkpointimage.Digest, bool) {
	// A copy-on-write save writing its pages in the background ends first:
	// its image is the last.
	k.WaitCoWSave()
	if k.dirty.last == nil {
		return checkpointimage.Digest{}, false
	}
	return k.dirty.last.Digest, true
}

// DirtyEpochResult holds the pages dirtied during a dirty tracking epoch.
type DirtyEpochResult struct {
	// Sets holds the pages dirtied during the epoch, for each tracked
	// MemoryFile.
	Sets map[*pgalloc.MemoryFile]*pgalloc.DirtySet
}

// Abort returns the pages in e to their MemoryFiles' dirty sets, so that the
// next epoch reports them again. It is called when the save that consumed e
// failed.
func (e *DirtyEpochResult) Abort() {
	for mf, s := range e.Sets {
		mf.UnswapDirty(s)
	}
}

// DirtyEpoch ends the current dirty tracking epoch, returning the pages
// dirtied during it, and starts the next: it harvests every source, swaps the
// dirty set of every tracked MemoryFile, and re-arms every source.
//
// If paused is false, tasks may run during and after DirtyEpoch. Pages written
// between the swap and the re-arming are in the returned sets (they were
// writable, hence already dirtied during the epoch that ended), so callers that
// read the returned pages after DirtyEpoch returns read their latest
// contents.
//
// Preconditions: Dirty tracking must have started: k was saved or restored
// with dirty tracking enabled.
func (k *Kernel) DirtyEpoch(ctx context.Context, paused bool) (*DirtyEpochResult, error) {
	e, err := k.swapDirty(ctx, paused)
	if err != nil {
		return nil, err
	}
	if err := k.armDirtySources(ctx, paused); err != nil {
		e.Abort()
		return nil, err
	}
	return e, nil
}

// swapDirty harvests every source and swaps the dirty set of every tracked
// MemoryFile.
func (k *Kernel) swapDirty(ctx context.Context, paused bool) (*DirtyEpochResult, error) {
	if len(k.dirty.mfs) == 0 {
		panic("Kernel.DirtyEpoch called before dirty tracking started")
	}
	for _, s := range k.dirty.Sources {
		if err := s.Harvest(ctx); err != nil {
			return nil, fmt.Errorf("dirty source %s: harvesting: %w", s.Name(), err)
		}
	}
	e := &DirtyEpochResult{Sets: make(map[*pgalloc.MemoryFile]*pgalloc.DirtySet, len(k.dirty.mfs))}
	for _, mf := range k.dirty.mfs {
		e.Sets[mf] = mf.SwapDirty(paused)
	}
	return e, nil
}

func (k *Kernel) armDirtySources(ctx context.Context, paused bool) error {
	for _, s := range k.dirty.Sources {
		if err := s.Arm(ctx, paused); err != nil {
			return fmt.Errorf("dirty source %s: arming: %w", s.Name(), err)
		}
	}
	return nil
}

// trackDirty makes mfs, the application MemoryFile and the private
// MemoryFiles that the Kernel was just saved with or restored from, the
// tracked MemoryFiles, and arms every source. MemoryFiles that are already
// tracked stay tracked; new ones are tracked from now on; MemoryFiles no
// longer saved are no longer swapped.
//
// Preconditions:
//   - Dirty tracking is enabled.
//   - The Kernel is paused.
//   - Every allocated page of mfs is either known-committed or zero, as
//     after saving or loading them.
func (k *Kernel) trackDirty(ctx context.Context, mfs []*pgalloc.MemoryFile) error {
	for _, mf := range mfs {
		if slices.Contains(k.dirty.mfs, mf) {
			continue
		}
		mf.EnableDirtyTracking()
		if k.dirty.Verify {
			if err := mf.RecordPageHashes(); err != nil {
				return fmt.Errorf("recording page hashes of MemoryFile %p: %w", mf, err)
			}
		}
	}
	k.dirty.mfs = mfs
	return k.armDirtySources(ctx, true /* paused */)
}

// beginDirtySave ends the dirty tracking epoch at the start of a save, if
// tracking has started, and returns its dirty sets, which the save consumes.
// endDirtySave must follow.
//
// Preconditions: The Kernel is paused.
func (k *Kernel) beginDirtySave(ctx context.Context) (*DirtyEpochResult, error) {
	if len(k.dirty.mfs) == 0 {
		return nil, nil
	}
	return k.swapDirty(ctx, true /* paused */)
}

// endDirtySave ends a save that began with beginDirtySave, which returned e.
// If the save succeeded (err is nil), saved holds the MemoryFiles it saved and
// image is the image it wrote, if it has a pages file: with verification,
// every page of saved that changed during e's epoch must be in e, else
// endDirtySave fails the save; then tracking continues with saved, and image
// becomes the parent of the next incremental save. If the save failed, e's
// pages are returned to the dirty sets, so that the next save writes them,
// and the parent of the next incremental save is unchanged. endDirtySave
// returns err, or the error that fails the save.
//
// Preconditions: The Kernel is paused.
func (k *Kernel) endDirtySave(ctx context.Context, e *DirtyEpochResult, saved []*pgalloc.MemoryFile, image *checkpointimage.Image, err error) error {
	if err == nil && e != nil && k.dirty.Verify {
		err = verifyDirty(e, saved)
	}
	if err != nil {
		if e != nil {
			e.Abort()
		}
		if armErr := k.armDirtySources(ctx, true /* paused */); armErr != nil {
			log.Warningf("Failed to re-arm dirty tracking after a failed save: %v", armErr)
		}
		return err
	}
	k.dirty.last = image
	return k.trackDirty(ctx, saved)
}

// CoWSaveApplies returns true if a save with these arguments, as SaveTo takes
// them, is copy-on-write: it resumes the Kernel, and writes a pages file of its
// own from the Sentry's buffers, without completing a pre-copy or saving split
// filesystems.
func (k *Kernel) CoWSaveApplies(resume bool, pagesMetadata io.WriteCloser, pagesFile stateio.AsyncWriter, precopy *Precopy, fsOpts *FSSaveOpts) bool {
	return k.dirty.CoW != nil && k.DirtyTrackingEnabled() && resume && pagesMetadata != nil && pagesFile != nil && !pagesFile.NeedRegisterSourceFD() && precopy == nil && fsOpts == nil
}

// PreArmCoWSave prepares a copy-on-write save, with tasks running, just
// before it pauses them for its save point: it makes the MemoryFiles that the
// save saves tracked, and arms write protection in every MemoryManager it
// reaches, in steps, so that the arm at the save point covers only the memory
// first written since. Completeness rests on that arm, not on this one. It
// returns the number of steps of the arm, the longest that a step held a
// MemoryManager's locks, and how long the steps waited for them in all.
func (k *Kernel) PreArmCoWSave(ctx context.Context) (steps int, longest, waited time.Duration) {
	k.mf.EnableDirtyTracking()
	for _, mf := range k.privateMemoryFiles(ctx) {
		mf.EnableDirtyTracking()
	}
	return k.preArmDirtySources(ctx)
}

// preArmDirtySources arms the write-protection source, if k has one, while
// tasks run, in every MemoryManager it reaches, in steps, so that the arm that
// must follow with tasks paused covers only the memory first written since. It
// returns what PreArmCoWSave does.
//
// If it follows swapDirty in an epoch that ends while tasks run (DirtyEpoch),
// pages written before a step arms them are in the sets swapped, and those
// written after are marked again, as for the arm that follows.
func (k *Kernel) preArmDirtySources(ctx context.Context) (steps int, longest, waited time.Duration) {
	start := time.Now()
	for _, s := range k.dirty.Sources {
		if wp, ok := s.(*WriteProtectDirtySource); ok {
			n, wpSteps, wpLongest, wpWaited := wp.preArm(ctx)
			steps += wpSteps
			longest = max(longest, wpLongest)
			waited += wpWaited
			log.Infof("Dirty tracking: pre-armed %d MemoryManagers in %v, in %d steps, the longest holding their locks %v, waiting %v for them in all", n, time.Since(start), wpSteps, wpLongest, wpWaited)
		}
	}
	return steps, longest, waited
}

// beginCoWSave starts a copy-on-write save at its save point, after beginSave
// returned e and delta: it verifies e (with verification), freezes the
// contents of saved for SaveTo to write, makes saved the tracked MemoryFiles
// and arms every source, so that every write after the save point is marked
// before it lands. owners identifies the private MemoryFiles of saved. It
// returns the save, a release if release is true (see cowOpts).
//
// If a page that the save reads is still being loaded asynchronously,
// beginCoWSave fails with pgalloc.ErrCoWLoading, and if memory was pinned for
// devices, with ErrCoWPinned, having changed nothing: the save can then be
// made without copy-on-write. If it fails otherwise, the save must fail with
// endCoWSave.
//
// Preconditions: The Kernel is paused and quiesced.
func (k *Kernel) beginCoWSave(ctx context.Context, e *DirtyEpochResult, saved []*pgalloc.MemoryFile, owners map[*pgalloc.MemoryFile]*checkpoint.ResourceID, delta *incrementalSave, appMFExcludeCommittedZeroPages, release bool) (*pgalloc.CoWSave, error) {
	for _, s := range k.dirty.Sources {
		if _, ok := s.(*WriteProtectDirtySource); !ok {
			return nil, fmt.Errorf("copy-on-write saves require dirty tracking by write-protection, not %q", s.Name())
		}
	}
	// Devices write to pinned memory directly, by DMA, without marks.
	for _, m := range k.memoryManagersPaused() {
		if m.HasPinned() {
			return nil, ErrCoWPinned
		}
	}
	cs := pgalloc.NewCoWSave(k.cowOpts(release))
	for _, mf := range saved {
		mf.EnableDirtyTracking()
		opts := pgalloc.SaveOpts{
			ExcludeCommittedZeroPages: mf == k.mf && appMFExcludeCommittedZeroPages,
			PageHashes:                true,
		}
		setMemoryFileSaveOpts(&opts, mf, owners[mf], delta, nil /* precopy */, nil /* lastRound */)
		if err := mf.FreezeForCoWSave(&opts, cs); err != nil {
			err = fmt.Errorf("MemoryFile %p: %w", mf, err)
			cs.Cancel(err)
			return nil, err
		}
	}
	if e != nil && k.dirty.Verify {
		if err := verifyDirty(e, saved); err != nil {
			return cs, err
		}
	}
	return cs, k.trackDirty(ctx, saved)
}

// endCoWSave ends a copy-on-write save cs that began with beginCoWSave, as
// endDirtySave ends other saves: if the save succeeded (err is nil), image
// becomes the parent of the next incremental save; otherwise cs stops
// copying, and e's pages are returned to the dirty sets, so that the next save
// writes them, and every source is armed again. Tracking continued with the
// saved MemoryFiles at the save point, unless the save failed before it. cs is
// nil if beginCoWSave failed to freeze.
func (k *Kernel) endCoWSave(ctx context.Context, e *DirtyEpochResult, cs *pgalloc.CoWSave, image *checkpointimage.Image, err error) error {
	if err != nil {
		if cs != nil {
			cs.Cancel(err)
		}
		if e != nil {
			e.Abort()
		}
		if armErr := k.armDirtySources(ctx, false /* paused */); armErr != nil {
			log.Warningf("Failed to re-arm dirty tracking after a failed copy-on-write save: %v", armErr)
		}
		return err
	}
	k.dirty.last = image
	return nil
}

// abandonCoWSave fails a copy-on-write save cs that failed in its pause, with
// err: it stops cs's copiers first, so that the pause does not last until
// they would have written every page, then waits for the save of the
// MemoryFiles (mfSaveWg) to return, and ends cs with endCoWSave.
func (k *Kernel) abandonCoWSave(ctx context.Context, e *DirtyEpochResult, cs *pgalloc.CoWSave, mfSaveWg *sync.WaitGroup, err error) error {
	if cs != nil {
		cs.Cancel(err)
	}
	mfSaveWg.Wait()
	return k.endCoWSave(ctx, e, cs, nil /* image */, err)
}

// cowOpts returns the options of a copy-on-write save, a release if release
// is true: a save that keeps its tasks paused while it copies, unless
// aborted, and so never fails for its staging (pgalloc.CoWOpts.Release).
func (k *Kernel) cowOpts(release bool) pgalloc.CoWOpts {
	opts := *k.dirty.CoW
	opts.Release = release
	return opts
}

// TakeCoWSave returns a function that waits for the pages of the
// copy-on-write save that SaveTo just returned from to be written, and returns
// the save's result; or nil if that save was not copy-on-write. Tasks may run
// while the function waits. It also returns a function that ends the save's
// release semantics (pgalloc.CoWSave.EndRelease), for a release that is
// aborted, whose tasks resume.
func (k *Kernel) TakeCoWSave() (copying func() error, endRelease func()) {
	copying, cs := k.dirty.copying, k.dirty.copyingSave
	k.dirty.copying, k.dirty.copyingSave = nil, nil
	if cs == nil {
		return copying, func() {}
	}
	return copying, cs.EndRelease
}

// CopyCoWSaveInBackground has the copy-on-write save that copying ends
// (TakeCoWSave) write its pages in the background, and calls done with its
// result. The next save, and Release, wait for it (WaitCoWSave), as do the
// readers of the image it saves to (LastImageDigest, AwaitSaveLoads, Precopy).
func (k *Kernel) CopyCoWSaveInBackground(copying func() error, done func(error)) {
	copied := make(chan struct{})
	k.dirty.copiedMu.Lock()
	k.dirty.copied = copied
	k.dirty.copiedMu.Unlock()
	go func() {
		defer close(copied)
		done(copying())
	}()
}

// WaitCoWSave waits for the copy-on-write save whose pages are written in the
// background, if any, to have written them.
func (k *Kernel) WaitCoWSave() {
	k.dirty.copiedMu.Lock()
	copied := k.dirty.copied
	k.dirty.copiedMu.Unlock()
	if copied != nil {
		<-copied
	}
}

// verifyDirty checks that every page of the MemoryFiles in saved that are in
// e, and that changed during the epoch e ended, is in e; then it starts the
// next verification epoch. It returns an error if a page escaped.
//
// Preconditions: Every allocated page of saved is either known-committed or
// zero, as after saving them.
func verifyDirty(e *DirtyEpochResult, saved []*pgalloc.MemoryFile) error {
	var (
		escapes uint64
		vs      []*pgalloc.DirtyVerification
	)
	for _, mf := range saved {
		s, ok := e.Sets[mf]
		if !ok {
			// mf was not tracked during the epoch.
			continue
		}
		v, err := mf.VerifyDirty(s)
		if err != nil {
			return fmt.Errorf("dirty tracking verification: MemoryFile %p: %w", mf, err)
		}
		if v.Escapes != 0 {
			log.Warningf("Dirty tracking verification: MemoryFile %p: %d pages changed without being dirty, starting with %v", mf, v.Escapes, v.First)
			escapes += v.Escapes
		}
		vs = append(vs, v)
	}
	if escapes != 0 {
		dirtyEscapes.IncrementBy(escapes)
		return fmt.Errorf("dirty tracking verification: %d %w", escapes, ErrDirtyTrackingEscapes)
	}
	for _, v := range vs {
		v.Commit()
	}
	return nil
}
