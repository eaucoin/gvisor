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

package controlapi

import (
	"time"

	"gvisor.dev/gvisor/pkg/sentry/fscheckpoint"
	"gvisor.dev/gvisor/pkg/sentry/state/summary"
	"gvisor.dev/gvisor/pkg/urpc"
)

// DefaultSaveRestoreExecTimeout is the default timeout for the save/restore
// binary.
const DefaultSaveRestoreExecTimeout = 10 * time.Minute

// SaveOpts contains options for the Save RPC call.
type SaveOpts struct {
	// Key is used to enable state integrity check.
	Key []byte `json:"key"`

	// Metadata is the set of metadata to prepend to the state file.
	Metadata map[string]string `json:"metadata"`

	// AppMFExcludeCommittedZeroPages is the value of
	// pgalloc.SaveOpts.ExcludeCommittedZeroPages for the application memory
	// file.
	AppMFExcludeCommittedZeroPages bool `json:"app_mf_exclude_committed_zero_pages"`

	// HavePagesFile indicates whether the pages file and its corresponding
	// metadata file is provided.
	HavePagesFile bool `json:"have_pages_file"`

	// FilePayload contains the following:
	// 1. checkpoint state file.
	// 2. optional checkpoint pages metadata file (if HavePagesFile is true).
	// 3. optional checkpoint pages file (if HavePagesFile is true).
	// 4. 4 files (manifest, multi-tar, pages metadata, pages) per bundle in
	//    SplitFSCheckpointPaths, in bundle order.
	urpc.FilePayload

	// Resume indicates if the sandbox process should continue running
	// after checkpointing.
	Resume bool

	// ExecOpts contains options for executing a binary during save/restore.
	ExecOpts SaveRestoreExecOpts

	// If UseCheckpointGofer is true, the first and only file in FilePayload is
	// a Unix domain socket connected to a URPC server implementing
	// stateipc.AsyncFileServer and providing checkpoint files.
	UseCheckpointGofer bool `json:"use_checkpoint_gofer"`

	// CudaCheckpointPath is the path to the cuda-checkpoint binary.
	CudaCheckpointPath string `json:"cuda_checkpoint_path"`

	// CudaCheckpointSequential indicates whether cuda-checkpoint should be run
	// sequentially (rather than in parallel).
	CudaCheckpointSequential bool `json:"cuda_checkpoint_sequential"`

	// SplitFSCheckpointPaths lists the filesystem checkpoint bundles to save in
	// separate files. Filesystems not in any bundle are saved in the regular
	// checkpoint files. Use the path "all-tmpfs" to include all tmpfs mounts.
	SplitFSCheckpointPaths []fscheckpoint.Bundle `json:"split_fs_checkpoint_paths"`

	// RunscVersion is the runsc binary version.
	RunscVersion string `json:"runsc_version"`

	// ValidateMetadata indicates whether filesystem implementations backed by
	// remote filesystems should refresh metadata during save so that restore
	// can validate file sizes and/or modification timestamps.
	ValidateMetadata bool `json:"validate_metadata"`

	// GraphEngine, when non-nil, overrides the process-wide state engine used
	// for this checkpoint operation. When nil, the sandbox's configured state
	// engine is used.
	GraphEngine *bool `json:"graph_engine,omitempty"`

	// ParentImageDigest, if not empty, makes the save incremental: it is the
	// digest (checkpointimage.Digest.String) of the image the sandbox was last
	// saved to or restored from, of which the save writes only the changes.
	ParentImageDigest string `json:"parent_image_digest"`

	// Precopy, if not empty, makes the save pre-copy memory while the
	// sandbox runs: "on", or "auto" to skip pre-copy when the previous save's
	// write cost says that the save would write its pages within
	// PrecopyBudget anyway. See kernel.PrecopyOpts.
	Precopy string `json:"precopy"`

	// PrecopyBudget is the time that pre-copy rounds aim to leave to the
	// save's pause for writing pages.
	PrecopyBudget time.Duration `json:"precopy_budget"`

	// PrecopyMaxRounds is the maximum number of pre-copy rounds.
	PrecopyMaxRounds int `json:"precopy_max_rounds"`

	// PrecopyThrottle makes pre-copy throttle the tasks that dirty memory
	// fast rather than stop when a round does not halve the memory left to
	// write. See kernel.PrecopyOpts.Throttle.
	PrecopyThrottle bool `json:"precopy_throttle"`

	// LoadWait, if not zero, bounds the time that the save waits for the
	// pages that are still being loaded asynchronously from the checkpoint
	// the sandbox was restored from, those it reads and those the
	// save/restore binary waits for: once it has passed, the save fails with
	// pgalloc.ErrLoadWaitExpired, the sandbox running on as it was, whether
	// or not Resume is set, and what it wrote is incomplete. It does not
	// bound the save/restore binary's own run time, writing the save, nor a
	// pause held by a task blocked in a system call on such pages. See
	// control.SaveWithOpts.
	LoadWait time.Duration `json:"load_wait"`

	// If Summary is true, the save answers with its summary
	// (SaveReply.Summary), where its RPC answers with a SaveReply.
	Summary bool `json:"summary"`
}

// SaveReply is the answer to a save.
type SaveReply struct {
	// Summary is the save's summary if SaveOpts.Summary was true, without
	// the description of the image (summary.Checkpoint.Image), which the
	// caller has. It is nil otherwise.
	Summary *summary.Checkpoint `json:"summary,omitempty"`

	// Aborted is true if the save did not leave the sandbox running
	// (SaveOpts.Resume was false), but was a copy-on-write release that was
	// aborted: the sandbox then runs on, as after a save with Resume.
	Aborted bool `json:"aborted,omitempty"`

	// AbortedSaveError is the error of a save whose release was aborted,
	// and which then failed: the sandbox runs on, but its image is not
	// complete. The RPC itself then succeeds, so that the reply says the
	// sandbox runs on.
	AbortedSaveError string `json:"aborted_save_error,omitempty"`
}

// SaveRestoreExecOpts contains options for executing a binary
// during save/restore.
type SaveRestoreExecOpts struct {
	// Argv is the argv of the save/restore binary split by spaces.
	// The first element is the path to the binary.
	Argv string

	// Socket, if not empty, is the path, in the container's mount namespace,
	// of a Unix stream socket that the Sentry sends each mode's request to in
	// place of running a binary, which Argv must then not name: what it sends
	// and what it waits for are runsc checkpoint's --save-restore-exec-socket's.
	Socket string

	// Timeout is the timeout for waiting for the save/restore binary.
	Timeout time.Duration

	// SaveTimeout, if not zero, bounds the wait for the save and resume
	// modes, Timeout then bounding the restore mode's alone: a restore's
	// may wait on pages loading lazily, which a save's and a resume's
	// need not.
	SaveTimeout time.Duration

	// Sync, which requires Socket, has the save sync all of the sandbox's
	// filesystems once the save mode's request is answered, before the save
	// goes on, and tell the socket so in that request: what the sandbox wrote
	// then reaches what backs its filesystems, as of the save, without a sync
	// of the listener's own. A sync that fails fails the save, the sandbox
	// running on as after a save that left it running.
	Sync bool

	// ContainerID is the ID of the container that the save/restore binary executes in.
	ContainerID string
}
