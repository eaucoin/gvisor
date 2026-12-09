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

// Package state provides high-level state wrappers.
package state

import (
	"errors"
	"fmt"
	"io"
	"time"

	"gvisor.dev/gvisor/pkg/abi/linux"
	"gvisor.dev/gvisor/pkg/context"
	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/sentry/checkpoint"
	"gvisor.dev/gvisor/pkg/sentry/kernel"
	"gvisor.dev/gvisor/pkg/sentry/pgalloc"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
	"gvisor.dev/gvisor/pkg/sentry/state/summary"
	"gvisor.dev/gvisor/pkg/sentry/vfs"
	"gvisor.dev/gvisor/pkg/sentry/watchdog"
	"gvisor.dev/gvisor/pkg/state/statefile"
)

var previousMetadata map[string]string

const (
	// GvisorCPUUsageKey is the metadata key to store and retrieve CPU time usage
	// across save restore.
	GvisorCPUUsageKey = "gvisor_cpu_usage"
	// GvisorWallTimeKey is the metadata key to store and retrieve wall time
	// across save restore.
	GvisorWallTimeKey = "gvisor_wall_time"
)

// SaveOpts contains save-related options.
type SaveOpts struct {
	// Destination is the save target.
	Destination io.Writer

	// PagesMetadata is the file into which MemoryFile metadata is stored if
	// PagesMetadata is non-nil. Otherwise this content is stored in Destination.
	PagesMetadata io.WriteCloser

	// PagesFile is the file in which all MemoryFile pages are stored if
	// PagesFile is non-nil. Otherwise this content is stored in Destination.
	PagesFile stateio.AsyncWriter

	// Key is used to enable state integrity check.
	Key []byte

	// Metadata is save metadata.
	Metadata map[string]string

	// AppMFExcludeCommittedZeroPages is the value of
	// pgalloc.SaveOpts.ExcludeCommittedZeroPages for the application memory
	// file.
	AppMFExcludeCommittedZeroPages bool

	// Resume indicates if the statefile is used for save-resume.
	Resume bool

	// Autosave indicates if the statefile is used for autosave.
	Autosave bool

	// StartTime stores the start time of the sandbox.
	StartTime time.Time

	// CudaCheckpointPath is the path to the cuda-checkpoint binary.
	CudaCheckpointPath string

	// CudaCheckpointSequential indicates whether cuda-checkpoint should be run
	// sequentially (rather than in parallel).
	CudaCheckpointSequential bool

	// ValidateMetadata indicates whether filesystem implementations backed by
	// remote filesystems should refresh metadata during save so that restore
	// can validate file sizes and/or modification timestamps.
	ValidateMetadata bool

	// If PrepareFilesystemsRunning is true, the save prepares filesystems
	// for itself as far as they can while the sandbox runs, before pausing it
	// (vfs.FilesystemImplPrepareSaveRunningExtension), so that its pause does
	// less: filesystems backed by remote filesystems evict their cached
	// dentries then.
	PrepareFilesystemsRunning bool

	// If RestoreValidatesFile is not nil, filesystems backed by remote
	// filesystems save the remote metadata of only the regular files for
	// which it returns true, those that the restore will validate. See
	// vfs.PrepareSaveOptions.RestoreValidatesFile.
	RestoreValidatesFile func(fsID checkpoint.ResourceID, path string) bool

	// FSSaveOpts contains options for filesystem checkpoint. If non-nil, we
	// should split filesystem to separate pages from the full checkpoint.
	FSSaveOpts *kernel.FSSaveOpts

	// GraphEngine, when non-nil, overrides the process-wide state engine for
	// this save operation.
	GraphEngine *bool

	// If Parent is not nil, the save is incremental: it saves only the
	// memory changed since the image the sandbox was last saved to or
	// restored from, whose digest *Parent must be. See kernel.Kernel.SaveTo.
	Parent *checkpointimage.Digest

	// If Precopy is not nil, the save writes memory while the sandbox runs
	// before pausing it, as Precopy configures. See kernel.Kernel.Precopy.
	Precopy *kernel.PrecopyOpts

	// If LoadWaitDeadline is not zero, the save's waits for the pages that
	// are still being loaded asynchronously end then, and it fails with
	// pgalloc.ErrLoadWaitExpired: pre-copy rounds' waits, the sandbox
	// running, and the save's wait in the pause, before it writes the
	// kernel's state or any memory but what pre-copy rounds wrote. The
	// sandbox then runs on, whether or not Resume is set. See also
	// control.SaveWithOpts.
	LoadWaitDeadline time.Time

	// If Summary is not nil, the save records in it how long its parts took
	// and what it wrote: summary.Checkpoint but for the image, which its
	// caller describes once the image is complete.
	Summary *summary.Checkpoint

	// If WorkingSetAfterResume is not nil, a save that resumes the sandbox
	// records the application's working set once it is resumed, as a restore
	// does, if the sandbox holds none: see
	// kernel.Kernel.RecordWorkingSetAfterSave.
	WorkingSetAfterResume *WorkingSetRecording

	// If TestOnlySkipRunningLoadWait is true, a save with a load wait does
	// not wait for the pages still loading before the save/restore binary
	// runs (control.SaveWithOpts), so that tests reach its waits in
	// the binary and in the pause.
	TestOnlySkipRunningLoadWait bool

	// ReleaseAborted is set by Save if the save did not resume the sandbox
	// (Resume was false) but was a copy-on-write release that was aborted
	// (AbortRelease): it then set Resume, and the sandbox runs on, whether
	// or not the save then succeeds.
	ReleaseAborted bool

	// If OnResume is not nil, Save calls it as soon as it resumes the tasks
	// before it ends, which a copy-on-write save does at its save point and
	// an aborted copy-on-write release at its abort: what its caller does
	// once the sandbox runs again (control.PostResume), it can then do
	// while the pages are written. Save calls it at most once.
	OnResume func()

	// ResumedEarly is set by Save if it called OnResume.
	ResumedEarly bool
}

// resumedEarly calls OnResume, as Save resumes the tasks before it ends.
func (opts *SaveOpts) resumedEarly() {
	if opts.ResumedEarly {
		return
	}
	opts.ResumedEarly = true
	if opts.OnResume != nil {
		opts.OnResume()
	}
}

// WorkingSetRecording configures the recording of a working set.
type WorkingSetRecording struct {
	// Unit is the recording granularity in bytes, a power of 2 multiple of
	// the page size.
	Unit uint64

	// Window is how long the recording lasts.
	Window time.Duration
}

// Close releases resources owned by opts.
func (opts *SaveOpts) Close() error {
	var err error
	if c, ok := opts.Destination.(io.Closer); ok {
		err = errors.Join(err, c.Close())
		opts.Destination = nil
	}
	if opts.PagesMetadata != nil {
		err = errors.Join(err, opts.PagesMetadata.Close())
		opts.PagesMetadata = nil
	}
	if opts.PagesFile != nil {
		err = errors.Join(err, opts.PagesFile.Close())
		opts.PagesFile = nil
	}
	if opts.FSSaveOpts != nil {
		err = errors.Join(err, opts.FSSaveOpts.Close())
	}
	return err
}

// Save saves the system state.
func (opts *SaveOpts) Save(ctx context.Context, k *kernel.Kernel, w *watchdog.Watchdog) error {
	// A copy-on-write save still writing its pages in the background ends
	// first.
	k.WaitCoWSave()
	pgalloc.CoWTraceStart()
	defer pgalloc.CoWTraceDump()
	t, err := CPUTime()
	if err != nil {
		log.Warningf("Error getting cpu time: %v", err)
	}
	log.Infof("Before save CPU usage: %s", t.String())

	// Get the current time before save to calculate wall time.
	var wt time.Duration
	curTime := time.Now()
	if opts.StartTime.IsZero() {
		log.Warningf("Cannot calculate wall time as start time is not available")
	} else {
		wt = curTime.Sub(opts.StartTime)
		log.Infof("Before save wall time: %s", wt.String())
	}

	// A copy-on-write release (a save that does not resume the sandbox)
	// saves as a live save does, so that its tasks can resume if it is
	// aborted, but keeps them paused until its pages are written.
	cow := k.CoWSaveApplies(true /* resume */, opts.PagesMetadata, opts.PagesFile, nil /* precopy */, opts.FSSaveOpts)
	if cow && opts.Precopy != nil {
		// The pause of a copy-on-write save writes no memory: there is
		// nothing for a pre-copy to take out of it.
		log.Infof("Copy-on-write save: no pre-copy.")
		opts.Precopy = nil
	}
	var precopy *kernel.Precopy
	if opts.Precopy != nil {
		if opts.PagesFile == nil {
			return fmt.Errorf("pre-copy requires a pages file")
		}
		log.Infof("Pre-copying memory while tasks run.")
		precopyOpts := *opts.Precopy
		precopyOpts.LoadWaitDeadline = opts.LoadWaitDeadline
		precopy, err = k.Precopy(ctx, opts.PagesFile, opts.Parent, precopyOpts) // transfers ownership of opts.PagesFile
		opts.PagesFile = nil
		if err != nil {
			return fmt.Errorf("pre-copy: %w", err)
		}
		if opts.Summary != nil {
			opts.Summary.Precopy = precopy.Summary()
		}
	}

	if opts.PrepareFilesystemsRunning {
		prepareStart := time.Now()
		k.VFS().PrepareSaveRunning(ctx)
		log.Infof("Filesystems prepared for save while tasks run in [%s].", time.Since(prepareStart))
	}

	var rel *release
	if cow {
		if !opts.Resume {
			rel = beginRelease()
			defer endRelease()
		}
		// Arm write protection while tasks run, so that the arm at the save
		// point covers only what they write first from now on.
		preArmStart := time.Now()
		pgalloc.CoWTrace("pre-arm-start", 0, 0, 0)
		preArmSteps, preArmLongest, preArmWaited := k.PreArmCoWSave(ctx)
		preArm := time.Since(preArmStart)
		pgalloc.CoWTrace("pre-arm-end", int64(preArmSteps), int64(preArmLongest), int64(preArmWaited))
		// Kernel.SaveTo describes the copy-on-write save, if it is one.
		defer func() {
			if c := opts.cowSummary(); c != nil {
				c.PreArm = summary.Duration(preArm)
				c.PreArmSteps = preArmSteps
				c.PreArmLongestStep = summary.Duration(preArmLongest)
				c.PreArmLockWait = summary.Duration(preArmWaited)
			}
		}()
	}

	log.Infof("Sandbox save started, pausing all tasks.")
	pauseStart := time.Now()
	pgalloc.CoWTrace("pause-start", 0, 0, 0)
	k.Pause()
	pgalloc.CoWTrace("paused", 0, 0, 0)
	k.ReceiveTaskStates()
	w.Stop()
	pgalloc.CoWTrace("task-states-received", 0, 0, 0)
	// A copy-on-write save resumes tasks at its save point, before it ends.
	paused := true
	unpause := func() {
		if !paused {
			return
		}
		paused = false
		pgalloc.CoWTrace("unpause-start", 0, 0, 0)
		w.Start()
		k.Unpause()
		pgalloc.CoWTraceResumed()
		pause := time.Since(pauseStart)
		log.Infof("Tasks resumed after save, paused for %v.", pause)
		if opts.Summary != nil {
			opts.Summary.Save.Pause = summary.Duration(pause)
		}
		if precopy != nil {
			precopy.RecordPause(pause)
		}
	}
	defer unpause()
	// resumed is true once tasks resumed before the save ended.
	resumed := false

	// Supplement the metadata.
	if opts.Metadata == nil {
		opts.Metadata = make(map[string]string)
	}
	if previousMetadata != nil {
		// Update CPU time and wall time based on the previous runs.
		p, err := time.ParseDuration(previousMetadata[GvisorCPUUsageKey])
		if err != nil {
			log.Warningf("Error parsing previous runs' cpu time: %v", err)
		}
		t += p

		w, err := time.ParseDuration(previousMetadata[GvisorWallTimeKey])
		if err != nil {
			log.Warningf("Error parsing previous runs' wall time: %v", err)
		}
		wt += w
	}
	opts.Metadata[GvisorCPUUsageKey] = t.String()
	if wt != 0 {
		opts.Metadata[GvisorWallTimeKey] = wt.String()
	}
	addSaveMetadata(opts.Metadata, k)
	if opts.PagesMetadata != nil {
		opts.Metadata[checkpointimage.FormatMetadataKey] = checkpointimage.FormatVersion()
	}
	if opts.Parent != nil {
		opts.Metadata[checkpointimage.ParentMetadataKey] = opts.Parent.String()
	}

	// Open the statefile.
	wc, err := statefile.NewWriter(opts.Destination, opts.Key, opts.Metadata) // transfers ownership of opts.Destination to wc if err == nil
	if err != nil {
		err = fmt.Errorf("statefile.NewWriter failed: %w", err)
		if precopy != nil {
			precopy.Release()
		}
	} else {
		opts.Destination = nil
		// Save the kernel.
		vfsOpts := vfs.PrepareSaveOptions{
			ValidateMetadata:     opts.ValidateMetadata,
			RestoreValidatesFile: opts.RestoreValidatesFile,
		}
		// A release never fails for its staging, until it is aborted; a live
		// save may, and the next one saves what it would have.
		err = k.SaveTo(ctx, wc, opts.PagesMetadata, opts.PagesFile, opts.AppMFExcludeCommittedZeroPages, opts.Resume || rel != nil, rel != nil, opts.FSSaveOpts, vfsOpts, opts.GraphEngine, opts.Parent, precopy, opts.LoadWaitDeadline, opts.Summary) // transfers ownership of wc, opts.PagesMetadata, opts.PagesFile, opts.FSSaveOpts, precopy
		opts.PagesMetadata = nil
		opts.PagesFile = nil
		opts.FSSaveOpts = nil
		pgalloc.CoWTrace("saveto-returned", 0, 0, 0)
		if copying, endRelease := k.TakeCoWSave(); copying != nil && rel != nil {
			// A copy-on-write release keeps its tasks paused until its
			// pages are written, unless it is aborted first: its tasks
			// resume then, and the save goes on as a live one, which they
			// never wait for without bound.
			copyStart := time.Now()
			var aborted bool
			var resumedAfterAbort time.Duration
			aborted, resumedAfterAbort, err = rel.copy(copying, func() {
				endRelease()
				opts.Resume = true
				opts.ReleaseAborted = true
				k.BeforeResume(ctx)
				opts.recordWorkingSetAfterResume(k)
				unpause()
				opts.resumedEarly()
			})
			resumed = aborted
			if c := opts.cowSummary(); c != nil {
				c.Copy = summary.Duration(time.Since(copyStart))
				c.Release = &summary.CoWRelease{Aborted: aborted}
				if aborted {
					c.Release.ResumedAfterAbort = summary.Millis(resumedAfterAbort)
				}
			}
		} else if copying != nil {
			// A copy-on-write save writes its pages while tasks run.
			k.BeforeResume(ctx)
			pgalloc.CoWTrace("before-resume-done", 0, 0, 0)
			opts.recordWorkingSetAfterResume(k)
			resumed = true
			unpause()
			opts.resumedEarly()
			if opts.Autosave {
				// A test goes on while its save writes, as a sandbox does
				// beside a live save, so that its writes are captured before
				// they land.
				k.CopyCoWSaveInBackground(copying, func(err error) {
					if err == nil {
						return
					}
					log.Warningf("Copy-on-write autosave failed: %v", err)
					if errors.Is(err, pgalloc.ErrCoWEscapes) || errors.Is(err, kernel.ErrDirtyTrackingEscapes) {
						k.Kill(linux.WaitStatusExit(1))
					}
				})
			} else {
				copyStart := time.Now()
				err = copying()
				pgalloc.CoWTrace("copy-done", 0, 0, 0)
				log.Infof("Copy-on-write save: pages written %v after tasks resumed.", time.Since(copyStart))
				if c := opts.cowSummary(); c != nil {
					c.Copy = summary.Duration(time.Since(copyStart))
				}
			}
		}
	}

	if rel != nil && !resumed && rel.end() {
		// The release was asked to abort, but its save did not resume the
		// tasks itself, as one that failed or was made without copy-on-write
		// does: they resume all the same.
		opts.Resume = true
		opts.ReleaseAborted = true
	}

	t1, _ := CPUTime()
	log.Infof("Save CPU usage: %s", (t1 - t).String())
	expired := errors.Is(err, pgalloc.ErrLoadWaitExpired)
	switch {
	case err == nil:
		log.Infof("Save succeeded: exiting...")
		k.SetSaveSuccess(opts.Autosave)
	case expired:
		log.Warningf("Save deferred, the sandbox runs on: %v", err)
	default:
		log.Warningf("Save failed: exiting... %v", err)
		k.SetSaveError(err)
	}
	if opts.Resume || expired {
		// A save whose load wait expired wrote none of the kernel's state:
		// the sandbox runs on, as the save's caller expects of a failed
		// save that waited for pages too long, so that it can save it
		// again later.
		if !resumed {
			k.BeforeResume(ctx)
			pgalloc.CoWTrace("before-resume-done", 0, 0, 0)
			if err == nil && opts.Resume {
				opts.recordWorkingSetAfterResume(k)
			}
		}
	} else {
		// Kill the sandbox. An autosave that dirty tracking verification
		// failed fails the test that made it: the image is complete, and the
		// test would otherwise go on from it.
		status := linux.WaitStatusExit(0)
		if opts.Autosave && errors.Is(err, kernel.ErrDirtyTrackingEscapes) {
			status = linux.WaitStatusExit(1)
		}
		k.Kill(status)
	}
	return err
}

// cowSummary returns the description of the copy-on-write save in
// opts.Summary, or nil if there is none.
func (opts *SaveOpts) cowSummary() *summary.CoW {
	if opts.Summary == nil {
		return nil
	}
	return opts.Summary.CoW
}

// recordWorkingSetAfterResume starts recording the working set of k once it
// is resumed after a save, as opts.WorkingSetAfterResume says.
//
// Preconditions: k is paused.
func (opts *SaveOpts) recordWorkingSetAfterResume(k *kernel.Kernel) {
	if ws := opts.WorkingSetAfterResume; ws != nil && k.RecordWorkingSetAfterSave(ws.Unit, ws.Window) {
		log.Infof("Recording the working set from the resume after the save, the sandbox holding none.")
	}
}

// NewStatefileReader returns the statefile's metadata and a reader for it.
// The ownership of source is transferred to the returned reader.
//
// Callers that use the data must call Verify on the reader when they stop
// reading. See statefile.Reader.
func NewStatefileReader(source io.ReadCloser, key []byte) (statefile.Reader, map[string]string, error) {
	r, m, err := statefile.NewReader(source, key)
	if err != nil {
		return nil, nil, fmt.Errorf("statefile.NewReader failed: %w", err)
	}
	previousMetadata = m
	return r, m, nil
}
