// Copyright 2023 The gVisor Authors.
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

package boot

import (
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	time2 "time"

	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"

	"gvisor.dev/gvisor/pkg/abi/linux"
	"gvisor.dev/gvisor/pkg/cleanup"
	"gvisor.dev/gvisor/pkg/context"
	"gvisor.dev/gvisor/pkg/devutil"
	"gvisor.dev/gvisor/pkg/errors/linuxerr"
	"gvisor.dev/gvisor/pkg/fd"
	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/sentry/checkpoint"
	"gvisor.dev/gvisor/pkg/sentry/control"
	"gvisor.dev/gvisor/pkg/sentry/control/controlapi"
	"gvisor.dev/gvisor/pkg/sentry/devices/nvproxy/nvconf"
	"gvisor.dev/gvisor/pkg/sentry/fsimpl/host"
	"gvisor.dev/gvisor/pkg/sentry/fsimpl/proc"
	"gvisor.dev/gvisor/pkg/sentry/kernel"
	"gvisor.dev/gvisor/pkg/sentry/kernel/auth"
	"gvisor.dev/gvisor/pkg/sentry/pgalloc"
	"gvisor.dev/gvisor/pkg/sentry/platform"
	"gvisor.dev/gvisor/pkg/sentry/socket/hostinet"
	"gvisor.dev/gvisor/pkg/sentry/state"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
	"gvisor.dev/gvisor/pkg/sentry/state/stateipc"
	"gvisor.dev/gvisor/pkg/sentry/state/summary"
	"gvisor.dev/gvisor/pkg/sentry/time"
	"gvisor.dev/gvisor/pkg/sentry/vfs"
	"gvisor.dev/gvisor/pkg/sentry/watchdog"
	"gvisor.dev/gvisor/pkg/state/statefile"
	"gvisor.dev/gvisor/pkg/sync"
	"gvisor.dev/gvisor/pkg/timing"
	"gvisor.dev/gvisor/pkg/urpc"
	"gvisor.dev/gvisor/runsc/boot/pprof"
	"gvisor.dev/gvisor/runsc/boot/sentryapi"
	"gvisor.dev/gvisor/runsc/config"
	"gvisor.dev/gvisor/runsc/specutils"
	"gvisor.dev/gvisor/runsc/starttime"
	"gvisor.dev/gvisor/runsc/version"
)

const (
	// VersionKey is the key used to save runsc version in the save metadata and compare
	// it across checkpoint restore.
	VersionKey = "runsc_version"
	// ContainerCountKey is the key used to save number of containers in the save metadata.
	ContainerCountKey = "container_count"
	// ContainerSpecsKey is the key used to add and pop the container specs to the
	// metadata during save/restore.
	ContainerSpecsKey = "container_specs"
	// PlatformKey is the key used to save the name of the platform in the save
	// metadata, for tools that check where an image can be restored.
	PlatformKey = "platform"

	// TSC snapshot metadata keys. These are written by the save side in
	// pkg/sentry/state and consumed by computeTSCOffset.
	//
	// The cycle is in the guest TSC domain, i.e. it is the TSC value the
	// application observed at save time, including any guest TSC offset
	// applied by the platform. This keeps the application TSC continuous
	// across repeated save/restore cycles.
	metadataTSCSnapshotCycleKey        = "gvisor_tsc_snapshot_cycle"
	metadataTSCSnapshotFrequencyKey    = "gvisor_tsc_snapshot_frequency"
	metadataTSCSnapshotRealtimeNsecKey = "gvisor_tsc_snapshot_realtime_nsec"

	// annotationCheckpointResume indicates whether the sandbox should continue running after the
	// checkpoint. Optional, defaults to false.
	annotationCheckpointResume = sentryapi.AnnotationCheckpointPrefix + "resume"

	// annotationCheckpointExcludeCommittedZeroPages indicates whether the checkpoint should exclude
	// committed zero pages. Optional, defaults to false.
	annotationCheckpointExcludeCommittedZeroPages = sentryapi.AnnotationCheckpointPrefix + "exclude-committed-zero-pages"

	// annotationCheckpointCudaCheckpointPath is the path to the cuda-checkpoint binary. It's required
	// if the workload has CUDA processes.
	annotationCheckpointCudaCheckpointPath = sentryapi.AnnotationCheckpointPrefix + "cuda-checkpoint-path"

	// annotationCheckpointCudaCheckpointSequential indicates whether cuda-checkpoint should be run
	// sequentially. Optional, defaults to false.
	annotationCheckpointCudaCheckpointSequential = sentryapi.AnnotationCheckpointPrefix + "cuda-checkpoint-sequential"

	// annotationCheckpointEnable indicates whether files under /proc/gvisor should be present in
	// the container to allow the workload to trigger a checkpoint.
	annotationCheckpointEnable = sentryapi.AnnotationCheckpointPrefix + "enable"

	// annotationSaveRestoreExecArgv is the argv to use for the save/restore exec
	// binary.
	annotationSaveRestoreExecArgv = sentryapi.AnnotationCheckpointPrefix + "save-restore-exec-argv"

	// annotationSaveRestoreExecTimeout is the timeout to use for the save/restore
	// exec binary.
	annotationSaveRestoreExecTimeout = sentryapi.AnnotationCheckpointPrefix + "save-restore-exec-timeout"

	networkKey = "network"

	// noRootContainerKey marks a checkpoint of a sandbox with no root container.
	noRootContainerKey = "no_root_container"

	// hostFSKey is the metadata key for the access to the host filesystem
	// that the seccomp filters of the checkpointed sandbox allow.
	hostFSKey = "host_fs"
)

// SaveAsync starts a goroutine to save the kernel. Implements kernel.Saver.
func (l *Loader) SaveAsync() (err error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	cu := cleanup.Make(func() {
		// Save failed, unblock the callers as the workload will resume.
		l.k.OnCheckpointAttempt(err)
	})
	defer cu.Clean()

	// Save either not configured or already done.
	if len(l.saveFDs) == 0 {
		return linuxerr.ENXIO
	}

	o, err := saveOptsFromSpec(l.root.spec, l.saveFDs, l.saveCheckpointGofer)
	if err != nil {
		return err
	}
	// Close all FDs and set saveFDs to nil to mark that save has already
	// been triggered. So further attempts to save won't reuse and corrupt the files.
	for _, fd := range l.saveFDs {
		_ = fd.Close()
	}
	l.saveFDs = nil

	go func() {
		_, _ = l.save(o, nil /* sum */)
	}()
	// Loader.save() takes over the responsibility of calling OnCheckpointAttempt() when
	// it completes.
	cu.Release()

	return nil
}

// saveOptsFromSpec returns the saveOpts based on annotations from the spec. `fds` are
// no longer needed and can be closed after this is called.
func saveOptsFromSpec(spec *specs.Spec, fds []*fd.FD, useCheckpointGofer bool) (*controlapi.SaveOpts, error) {
	// Convert the FDs to files which is required by the saveOpts.
	files := make([]*os.File, len(fds))
	for i, fd := range fds {
		var err error
		files[i], err = fd.File()
		if err != nil {
			return nil, err
		}
	}

	comp, err := sentryapi.GetAnnotationCheckpointCompression(spec)
	if err != nil {
		return nil, err
	}

	saveOpts := &controlapi.SaveOpts{
		AppMFExcludeCommittedZeroPages: specutils.AnnotationToBool(spec, annotationCheckpointExcludeCommittedZeroPages),
		FilePayload: urpc.FilePayload{
			Files: files,
		},
		Metadata:                 comp.ToMetadata(),
		HavePagesFile:            len(files) > 1,
		Resume:                   specutils.AnnotationToBool(spec, annotationCheckpointResume),
		CudaCheckpointSequential: specutils.AnnotationToBool(spec, annotationCheckpointCudaCheckpointSequential),
	}
	if cudaPath, ok := spec.Annotations[annotationCheckpointCudaCheckpointPath]; ok {
		saveOpts.CudaCheckpointPath = cudaPath
	}
	if useCheckpointGofer {
		saveOpts.UseCheckpointGofer = true
		if comp == statefile.CompressionLevelNone {
			saveOpts.HavePagesFile = true
		}
	}

	if spec.Annotations[annotationSaveRestoreExecArgv] != "" {
		saveRestoreExecTimeout := controlapi.DefaultSaveRestoreExecTimeout
		if spec.Annotations[annotationSaveRestoreExecTimeout] != "" {
			saveRestoreExecTimeout, err = time2.ParseDuration(spec.Annotations[annotationSaveRestoreExecTimeout])
			if err != nil {
				return nil, fmt.Errorf("failed to parse save-restore-exec-timeout: %w", err)
			}
		}
		saveOpts.ExecOpts = controlapi.SaveRestoreExecOpts{
			Argv:    spec.Annotations[annotationSaveRestoreExecArgv],
			Timeout: saveRestoreExecTimeout,
		}
	}
	return saveOpts, nil
}

func newProcInternalData(conf *config.Config, spec *specs.Spec, containerName string) *proc.InternalData {
	data := &proc.InternalData{
		GVisorMarkerFile:    conf.GVisorMarkerFile,
		OverrideProcs:       procFiles(conf),
		SaveTriggerEnabled:  specutils.AnnotationToBool(spec, annotationCheckpointEnable),
		FSCheckpointEnabled: specutils.AnnotationToBool(spec, annotationFSCheckpointEnable),
		ContainerName:       containerName,
	}
	if spec.Process != nil {
		data.ContainerUID = auth.KUID(spec.Process.User.UID)
		data.ContainerGID = auth.KGID(spec.Process.User.GID)
	}
	return data
}

// restorer manages a restore session for a sandbox. It stores information about
// all containers and triggers the full sandbox restore after the last
// container is restored.
type restorer struct {
	mu sync.Mutex

	// totalContainers is the number of containers expected to be restored in
	// the sandbox. Sandbox restore can only happen, after all containers have
	// been restored.
	totalContainers int

	// containers is the list of containers restored so far.
	containers []*containerInfo

	// stateFile is a reader for the statefile.
	stateFile statefile.Reader

	// metadata is the metadata contained in the statefile.
	metadata map[string]string

	// timer is the timer for the restore process.
	// The `restorer` owns the timer and will end it when restore is complete.
	timer *timing.Timer

	// start is when the sandbox was asked to restore (containerManager.Restore).
	start time2.Time

	// sum sums up the restore, as it goes.
	sum summary.Restore

	// If background is true, pagesFile may continue to be read after
	// restorer.restore() returns.
	background bool

	// If paused is true, the restored kernel is left paused until
	// containerManager.Resume, which does the post-restore work.
	paused bool

	// postRestored, which is nil if paused is true, is closed once the
	// post-restore work has ended (Loader.postRestored).
	postRestored chan struct{}

	// mainMF is the main MemoryFile of the sandbox.
	// It is created as soon as possible, and may be restored to as soon as
	// the first container is restored, which is earlier than when the sandbox's
	// kernel object is created.
	mainMF *pgalloc.MemoryFile

	// asyncMFLoader is used to load the MemoryFile pages. It handles the
	// asynchronous loading of the memory pages.
	asyncMFLoader *kernel.AsyncMFLoader

	// gofer, if not nil, is the client of the checkpoint gofer that the
	// checkpoint is read through, held to ask it of its cache once the pages
	// are loaded (reportCache). gofer is protected by mu.
	gofer *stateipc.AsyncFileClient

	// deviceFile is the required to start the platform.
	deviceFile *fd.FD

	// cm is the container manager that is used to restore the sandbox.
	cm *containerManager

	// checkpointedSpecs contains the map of container specs used during
	// checkpoint.
	checkpointedSpecs map[string]*specs.Spec

	// extractRootFsMode is true if we only want to extract the upper layer of
	// a rootfs overlay.
	extractRootFsMode bool

	// rootFsOutputTar is the file to write the rootfs upper layer tar archive to.
	rootFsOutputTar *os.File
}

// restoreSubcontainer restores a subcontainer.
// It returns whether this started the kernel.
func (r *restorer) restoreSubcontainer(spec *specs.Spec, conf *config.Config, l *Loader, cid string, stdioFDs, goferFDs, goferFilestoreFDs []*fd.FD, devGoferFD *fd.FD, goferMountConfs []specutils.GoferMountConf) (bool, error) {
	containerName := r.registerContainer(l, spec, cid)
	info := &containerInfo{
		cid:               cid,
		containerName:     containerName,
		conf:              conf,
		spec:              spec,
		stdioFDs:          stdioFDs,
		goferFDs:          goferFDs,
		devGoferFD:        devGoferFD,
		goferFilestoreFDs: goferFilestoreFDs,
		goferMountConfs:   goferMountConfs,
	}
	return r.restoreContainerInfo(l, info)
}

// registerContainer registers container cid. A container without a name gets
// the lowest unnamed container name in the checkpoint that is not yet taken.
//
// +checklocksexclude:l.mu
func (r *restorer) registerContainer(l *Loader, spec *specs.Spec, cid string) string {
	l.mu.Lock()
	defer l.mu.Unlock()

	if specutils.ContainerName(spec) != "" {
		return l.registerContainerLocked(spec, cid)
	}
	var free []int
	for name := range r.checkpointedSpecs {
		if n, ok := unnamedContainerNumber(name); ok {
			if _, taken := l.containerIDs[name]; !taken {
				free = append(free, n)
			}
		}
	}
	if len(free) == 0 {
		return l.registerContainerLocked(spec, cid)
	}
	containerName := unnamedContainerPrefix + strconv.Itoa(slices.Min(free))
	l.registerContainerNameLocked(spec, cid, containerName)
	return containerName
}

// restoreContainerInfo restores a container.
// It returns whether this started the kernel.
func (r *restorer) restoreContainerInfo(l *Loader, info *containerInfo) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Counted in, a container that the checkpoint does not hold would start
	// the restore before one that it does.
	if _, ok := r.checkpointedSpecs[info.containerName]; !ok {
		return false, fmt.Errorf("container %q is not in the checkpoint", info.containerName)
	}
	for _, container := range r.containers {
		if container.containerName == info.containerName {
			return false, fmt.Errorf("container %q already restored", info.containerName)
		}
		if container.cid == info.cid {
			return false, fmt.Errorf("container CID %q already belongs to container %q", info.cid, container.containerName)
		}
	}

	r.containers = append(r.containers, info)

	if log.IsLogging(log.Debug) {
		for i, fd := range info.stdioFDs {
			log.Debugf("Restore app FD: %d host FD: %d", i, fd.FD())
		}
	}
	log.Infof("Restored container %d of %d", len(r.containers), r.totalContainers)
	r.timer.Reached(fmt.Sprintf("restore cont %d/%d", len(r.containers), r.totalContainers))

	// Non-container-specific restore work:

	if len(r.containers) == r.totalContainers {
		// Trigger the restore if this is the last container.
		if err := r.restore(l); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

type restoreMounts struct {
	fdmap             map[checkpoint.ResourceID]int
	mfmap             map[checkpoint.ResourceID]*pgalloc.MemoryFile
	sharedMfs         map[string]bool
	fsCheckpointedMfs map[checkpoint.ResourceID]struct{}
}

func (r *restoreMounts) String() string {
	return fmt.Sprintf("fdmap: %#v, mfmap: %v, fsCheckpointedMfs: %v", r.fdmap, r.mfmap, r.fsCheckpointedMfs)
}

// completeRestoreOptions returns the options with which the restored
// filesystems complete their restore, checking the files that
// conf.RestoreValidateFiles selects in the containers that containerSpecs
// holds by name, and reopening conf.RestoreFileParallelism files at once.
func completeRestoreOptions(conf *config.Config, containerSpecs map[string]*specs.Spec) *vfs.CompleteRestoreOptions {
	opts := &vfs.CompleteRestoreOptions{Parallelism: conf.RestoreFileParallelism}
	if conf.RestoreValidateFiles != config.RestoreValidateFilesNone {
		opts.ValidateFileSizes = true
		opts.ValidateFileModificationTimestamps = true
		opts.ValidateFile = restoreValidatesFile(conf, containerSpecs)
	}
	return opts
}

// restoreValidatesFile returns whether a restore under conf checks a regular
// file for changes since the checkpoint, given the unique ID of its
// filesystem and its path relative to the filesystem's root: one that
// conf.RestoreValidateFiles selects in the containers that containerSpecs
// holds by name.
func restoreValidatesFile(conf *config.Config, containerSpecs map[string]*specs.Spec) func(fsID checkpoint.ResourceID, p string) bool {
	if conf.RestoreValidateFiles == config.RestoreValidateFilesNone {
		return func(checkpoint.ResourceID, string) bool { return false }
	}
	// A container's filesystems have the unique ID {container name, mount
	// destination} (createMountNamespace), "/" for its root filesystem.
	//
	// Mount points are not checked: their mounts hide them, and runsc or the
	// container manager may have created them for the mounts, so they are new
	// files in a root filesystem that is new at restore. containerd does so for
	// Kubernetes' /etc/hosts.
	//
	// Nor are the files under the paths that conf.RestoreValidateFilesExclude
	// holds, which the container manager rewrites for every restore.
	mountPoints := make(map[checkpoint.ResourceID]struct{})
	for name, spec := range containerSpecs {
		for _, m := range spec.Mounts {
			mountPoints[checkpoint.ResourceID{ContainerName: name, Path: path.Clean(m.Destination)}] = struct{}{}
		}
	}
	rootfsOnly := conf.RestoreValidateFiles == config.RestoreValidateFilesRootfs
	return func(fsID checkpoint.ResourceID, p string) bool {
		if rootfsOnly && fsID.Path != "/" {
			return false
		}
		full := path.Join(fsID.Path, p)
		if conf.RestoreValidateFilesExclude.Excludes(full) {
			return false
		}
		_, isMountPoint := mountPoints[checkpoint.ResourceID{ContainerName: fsID.ContainerName, Path: full}]
		return !isMountPoint
	}
}

func (r *restorer) restore(l *Loader) error {
	log.Infof("Starting to restore %d containers", len(r.containers))

	// Validate the container specs to ensure they did not meaningfully change
	// between checkpoint and restore.
	if err := specutils.RestoreValidateSpec(r.checkpointedSpecs, l.GetContainerSpecs(), l.root.conf); err != nil {
		return fmt.Errorf("failed to handle restore spec validation: %w", err)
	}
	if l.root.conf.Network != config.NetworkSandbox && l.root.conf.Network != config.NetworkNone && l.root.conf.Network != config.NetworkHost {
		return fmt.Errorf("checkpoint not supported when using %s networking", l.root.conf.Network)
	}
	// Checkpoints without the network key predate hostinet support.
	savedNetwork, ok := r.metadata[networkKey]
	if !ok {
		savedNetwork = config.NetworkSandbox.String()
	}
	savedHost := savedNetwork == config.NetworkHost.String()
	if restoreHost := l.root.conf.Network == config.NetworkHost; savedHost != restoreHost {
		return fmt.Errorf("checkpoint created with %s networking cannot be restored with %s networking", savedNetwork, l.root.conf.Network)
	}
	hostFS, err := l.restoreHostFSAccess(r.containers, r.metadata)
	if err != nil {
		return err
	}
	r.timer.Reached("specs validated")

	tscOffset, willJumpBackwards := r.computeTSCOffset()
	p, err := createPlatform(l.root.conf, l.root.applicationCores, r.deviceFile, l.sandboxID, r.timer, l.parkedFDs.add, tscOffset, l.writeTrackingProcFS)
	if err != nil {
		return fmt.Errorf("creating platform: %v", err)
	}
	if _, ok := p.(platform.TSCAdjustablePlatform); !ok && willJumpBackwards {
		log.Warningf("Platform %q does not support TSC offsetting; host TSC is behind snapshot base cycle, timestamps will go backwards", l.root.conf.Platform)
	}

	// Calibrating the clocks takes two samples. Take the first sample now,
	// so that the second sample, which the kernel takes when it starts to
	// use the clocks once loaded, completes the calibration. This lets the
	// application read the time through the VDSO, without system calls, as
	// soon as it resumes, rather than up to ApproxUpdateInterval later.
	//
	// The platform is created first, as it can change the TSC domain.
	clocks := time.NewCalibratedClocks(shouldEnableClockMonotonicRaw(l.root.spec, l.root.conf))
	clocks.Update(false)

	// Start the old watchdog before replacing it with a new one below.
	l.watchdog.Start()

	// Release the kernel and replace it with a new one that will be restored into.
	var oldNvidiaDriverVersion nvconf.DriverVersion
	if l.k != nil {
		oldNvidiaDriverVersion = l.k.NvidiaDriverVersion
		l.k.Release()
	}
	l.k = &kernel.Kernel{
		Platform: p,
	}
	tracker, err := l.writeTracker(p)
	if err != nil {
		return err
	}
	if err := configureDirtyTracking(l.k, l.root.conf, l.uffdDirtyTracking, tracker); err != nil {
		return err
	}
	l.k.SetMemoryFile(r.mainMF)

	if l.root.conf.ProfileEnable {
		// pprof.Initialize opens /proc/self/maps, so has to be called before
		// installing seccomp filters.
		pprof.Initialize()
	}

	if l.root.conf.Network == config.NetworkHost {
		ports := hostinet.ReadPortRange()
		l.hostinetPortRange = &ports
		devFile, err := os.Open("/proc/net/dev")
		if err != nil {
			log.Warningf("Failed to open /proc/net/dev during restore: %v", err)
		} else {
			l.hostinetNetDevFile = devFile
		}
		snmpFile, err := os.Open("/proc/net/snmp")
		if err != nil {
			log.Warningf("Failed to open /proc/net/snmp during restore: %v", err)
		} else {
			l.hostinetNetSNMPFile = snmpFile
		}
		defer func() {
			l.hostinetPortRange = nil
			if l.hostinetNetDevFile != nil {
				l.hostinetNetDevFile.Close()
				l.hostinetNetDevFile = nil
			}
			if l.hostinetNetSNMPFile != nil {
				l.hostinetNetSNMPFile.Close()
				l.hostinetNetSNMPFile = nil
			}
		}()
	}

	// Seccomp filters have to be applied before vfs restore and before parsing
	// the state file. Hold l.mu across filter installation and recording
	// l.hostFS, matching Loader.run.
	l.mu.Lock()
	cu := cleanup.Make(func() {
		l.mu.Unlock()
	})
	defer cu.Clean()
	if err := l.installSeccompFilters(hostFS); err != nil {
		return err
	}
	l.hostFS = hostFS

	restoreMnts := restoreMounts{
		fdmap:             make(map[checkpoint.ResourceID]int),
		mfmap:             make(map[checkpoint.ResourceID]*pgalloc.MemoryFile),
		sharedMfs:         make(map[string]bool),
		fsCheckpointedMfs: make(map[checkpoint.ResourceID]struct{}),
	}
	cleanMnts := cleanup.Make(func() {
		cleanedMFs := make(map[*pgalloc.MemoryFile]struct{})
		for _, mf := range restoreMnts.mfmap {
			if _, ok := cleanedMFs[mf]; !ok {
				cleanedMFs[mf] = struct{}{}
				if !mf.IsAsyncLoading() {
					mf.Destroy()
				}
			}
		}
		closedFDs := make(map[int]struct{})
		for _, rawFD := range restoreMnts.fdmap {
			if _, closed := closedFDs[rawFD]; !closed {
				closedFDs[rawFD] = struct{}{}
				_ = unix.Close(rawFD)
			}
		}
	})
	defer cleanMnts.Clean()

	for _, cont := range r.containers {
		// The sandbox has no filesystem or stdios to restore.
		if l.noRootContainer.enabled && cont.cid == l.root.cid {
			continue
		}
		// TODO(b/298078576): Need to process hints here probably
		mntr := l.newContainerMounter(cont)
		if err = mntr.configureRestore(&restoreMnts); err != nil {
			return fmt.Errorf("configuring filesystem restore: %v", err)
		}

		for i, fd := range cont.stdioFDs {
			key := host.MakeResourceID(cont.containerName, i)
			restoreMnts.fdmap[key] = fd.Release()
		}
		for _, customFD := range cont.passFDs {
			key := host.MakeResourceID(cont.containerName, customFD.guest)
			restoreMnts.fdmap[key] = customFD.host.Release()
		}
	}

	log.Debugf("Restore using mounts: %v", &restoreMnts)
	ctx := l.k.SupervisorContext()
	ctxValues := map[any]any{
		vfs.CtxRestoreFilesystemFDMap:     restoreMnts.fdmap,
		pgalloc.CtxMemoryFileMap:          restoreMnts.mfmap,
		devutil.CtxDevGoferClientProvider: l.k,
	}
	ctx = context.WithValues(ctx, ctxValues)
	if l.fsRestore != nil {
		ctx = kernel.WithFSRestore(ctx, restoreMnts.fsCheckpointedMfs)
	}

	if r.asyncMFLoader != nil {
		// Now that private memory files are known, kick off their loading in the
		// background goroutine.
		r.asyncMFLoader.KickoffPrivate(ctx, restoreMnts.mfmap)
	}
	cleanMnts.Release()

	ctx, err = r.prepareNvproxyRestoreContextLocked(ctx, l)
	if err != nil {
		return err
	}
	ctx, err = r.prepareTPURestoreContextLocked(ctx, l)
	if err != nil {
		return err
	}

	// Load the state.
	r.timer.Reached("loading kernel")
	if r.extractRootFsMode {
		if err := l.k.ExtractRootfsUpperLayer(ctx, r.stateFile, r.asyncMFLoader, nil, clocks, r.rootFsOutputTar); err != nil {
			return fmt.Errorf("failed to extract rootfs upper layer: %w", err)
		}
		r.timer.Reached("rootfs upper layer extracted")
		return nil
	}
	if err := l.k.LoadFrom(ctx, r.stateFile, r.asyncMFLoader, nil, l, clocks, completeRestoreOptions(l.root.conf, l.containerSpecs), r.timer.Fork("kernel load"), &r.sum); err != nil {
		return fmt.Errorf("failed to load kernel: %w", err)
	}
	r.sum.OverallLoad = summary.Duration(time2.Since(r.start))
	// Stop the restore if a hash does not cover all of the statefile data.
	if err := r.stateFile.Verify(); err != nil {
		return fmt.Errorf("statefile integrity check failed: %w", err)
	}
	r.timer.Reached("kernel loaded")
	if oldNvidiaDriverVersion.Major() > 0 && !l.k.NvidiaDriverVersion.Equals(oldNvidiaDriverVersion) {
		return fmt.Errorf("nvidia driver version changed during restore: was %v, now %v", oldNvidiaDriverVersion, l.k.NvidiaDriverVersion)
	}

	if r.asyncMFLoader != nil {
		if r.background {
			if err := r.asyncMFLoader.WaitMetadata(); err != nil {
				return err
			}
			r.timer.Reached("MF metadata loaded")
			// The kernel is restored; load the remaining pages at full speed,
			// but for those that --restore-bulk-hold holds back a while yet.
			r.asyncMFLoader.Unthrottle()
			r.cm.loadHold.HoldFor(l.root.conf.RestoreBulkHold)
		} else {
			if err := r.asyncMFLoader.Wait(); err != nil {
				return err
			}
			r.timer.Reached("MFs loaded")
		}
	}

	// Since we have a new kernel we also must make a new watchdog.
	dogOpts := watchdog.DefaultOpts
	if err := dogOpts.TaskTimeoutAction.Set(l.root.conf.WatchdogAction); err != nil {
		return fmt.Errorf("setting watchdog action: %w", err)
	}
	dogOpts.StartupTimeout = 3 * time2.Minute // Give extra time for all containers to restore.
	dog := watchdog.New(l.k, dogOpts)

	// Change the loader fields to reflect the changes made when restoring.
	l.watchdog.Stop()
	l.watchdog = dog
	l.root.procArgs = kernel.CreateProcessArgs{}
	l.sandboxID = l.root.cid

	// Update all tasks in the system with:
	// 1. their respective new container IDs.
	// 2. the new hostname and domainname.
	visitedUTS := make(map[*kernel.UTSNamespace]struct{})
	for _, task := range l.k.TaskSet().Root.Tasks() {
		oldCid := task.ContainerID()
		name := l.k.ContainerName(oldCid)
		newCid, ok := l.containerIDs[name]
		if !ok {
			return fmt.Errorf("unable to remap task with CID %q (name: %q). Available names: %v", task.ContainerID(), name, l.containerIDs)
		}
		task.RestoreContainerID(newCid)

		if utsns := task.UTSNamespace(); utsns != nil {
			if _, ok := visitedUTS[utsns]; !ok {
				visitedUTS[utsns] = struct{}{}
				utsns.RestoreSpecValues(l.root.spec.Hostname, l.root.spec.Domainname)
			}
		}
	}

	// Rebuild `processes` map with containers' root process from the restored kernel.
	specsByCID := make(map[string]*specs.Spec, len(l.containerIDs))
	for name, cid := range l.containerIDs {
		specsByCID[cid] = l.containerSpecs[name]
	}
	for _, tg := range l.k.RootPIDNamespace().ThreadGroups() {
		// Find all container init processes. A process with no parent is not
		// enough: in a sandbox with no root container, orphans have none.
		if tg.IsContainerInit() {
			cid := tg.Leader().ContainerID()
			proc := l.processes[execID{cid: cid}]
			if proc == nil {
				return fmt.Errorf("unable to find container root process with CID %q, processes: %v", cid, l.processes)
			}
			proc.tg = tg
			l.restoreNamespacePathsLocked(proc, specsByCID[cid], cid == l.root.cid)
		}
	}

	// Kill all processes that have been exec'd since they cannot be properly
	// restored -- the caller is no longer connected.
	log.Debugf("Killing any exec session that existed previously")
	for _, tg := range l.k.RootPIDNamespace().ThreadGroups() {
		if tg.Leader().Origin == kernel.OriginExec {
			log.Infof("Killing exec'd process, PID: %d", tg.ID())
			if err := l.k.SendExternalSignalThreadGroup(tg, &linux.SignalInfo{Signo: int32(linux.SIGKILL)}); err != nil {
				log.Warningf("Failed to kill exec process after restore: %v", err)
			}
		}
	}

	l.k.RestoreContainerMapping(l.containerIDs)
	for cid, spec := range specsByCID {
		if spec != nil && spec.Process != nil {
			l.k.SetContainerEnv(cid, spec.Process.Env)
		}
	}
	l.k.SetSaver(l)
	l.createNvproxyDeviceFilesAfterRestore(ctx)

	// Refresh the control server with the newly created kernel.
	l.ctrl.refreshHandlers()

	// Release `l.mu` before calling into callbacks.
	cu.Clean()

	l.lifecycleCPUs.releaseForRestore()

	if r.paused {
		// Paused before it starts, the kernel starts its tasks stopped, and a
		// task that starts stopped does nothing before it enters the stop: the
		// application runs nothing until the kernel is resumed.
		r.cm.pauseRestored()
		r.timer.Reached("kernel paused")
	} else {
		// Record the memory that the application touches first, which the next
		// checkpoint saves as the image's working set. A kernel restored paused
		// starts recording at its first resume (containerManager.Resume), when
		// its application starts running.
		l.startWorkingSetRecording()
	}

	r.timer.Reached("Starting sandbox")
	if err := r.cm.onStart(); err != nil {
		return fmt.Errorf("restorer.readyToStart callback failed: %w", err)
	}

	r.stateFile.Close()

	// Transfer ownership of the `timer` to a new goroutine.
	// This is because `timer.Log` blocks until all timed tasks are finished,
	// but some restore tasks may still run in the background, and we don't
	// want to block this function until they finish.
	postRestoreTimeline := r.timer.Fork("postRestore")
	if !r.paused {
		r.postRestored = make(chan struct{})
		l.postRestored = r.postRestored
	}
	go r.postRestore(l.k, postRestoreTimeline, r.timer)
	r.timer = nil

	return nil
}

// restoreNamespacePathsLocked lets containers started after restore join the
// namespaces of the restored container proc by path.
//
// +checklocks:l.mu
func (l *Loader) restoreNamespacePathsLocked(proc *execProcess, spec *specs.Spec, isRoot bool) {
	if ns, ok := specutils.GetNS(specs.PIDNamespace, spec); ok && !isRoot && proc.pidns == nil {
		proc.pidnsPath = ns.Path
		proc.pidns = proc.tg.PIDNamespace()
		proc.pidns.IncRef()
	}
	if ns, ok := specutils.GetNS(specs.CgroupNamespace, spec); ok {
		proc.cgroupnsPath = ns.Path
	}
}

func (r *restorer) postRestore(k *kernel.Kernel, timeline *timing.Timeline, timer *timing.Timer) {
	defer timer.Log()
	defer timeline.End()
	timeline.Reached("scheduled")
	// Saves wait for the post-restore work (Loader.waitPostRestoreForSave), but
	// not for the pages that keep loading after it: they have waits of their own.
	postRestored := cleanup.Make(func() {
		if r.postRestored != nil {
			close(r.postRestored)
		}
	})
	defer postRestored.Clean()

	fail := func(err error) {
		r.cm.onRestoreFailed(err)
		log.Warningf("Killing the sandbox after restore failed: %v", err)
		k.Kill(linux.WaitStatusTerminationSignal(linux.SIGKILL))
		r.cm.l.stopIfKilled()
	}
	// PostRestore may wait for an application hook. Observe page loading
	// independently so its failures are reported immediately.
	// Both workers must be able to finish sending after a failure returns.
	postRestoreResult := make(chan error, 1)
	pageLoadResult := make(chan error, 1)
	if r.paused {
		// A kernel restored paused does this work at its first resume instead
		// (postRestoreResumed), once its application runs.
		postRestoreResult <- nil
	} else {
		work := timeline.Fork("work")
		go func() {
			defer work.End()
			postRestoreResult <- doPostRestore(k, work, "" /* reason */)
		}()
	}
	if r.asyncMFLoader == nil {
		pageLoadResult <- nil
	} else {
		go func() {
			pageLoadResult <- r.asyncMFLoader.Wait()
		}()
	}

	var postRestoreErr error
	select {
	case postRestoreErr = <-postRestoreResult:
	case err := <-pageLoadResult:
		if err != nil {
			fail(fmt.Errorf("async MemoryFile loading failed: %w", err))
			return
		}
		pageLoadResult = nil
		postRestoreErr = <-postRestoreResult
	}
	if postRestoreErr != nil {
		fail(fmt.Errorf("post restore work failed: %w", postRestoreErr))
		return
	}
	postRestored.Clean()

	if pageLoadResult != nil {
		if err := <-pageLoadResult; err != nil {
			fail(fmt.Errorf("async MemoryFile loading failed: %w", err))
			return
		}
	}

	r.reportCache()

	var s sentryapi.Savings
	if err := r.calculateCPUSavings(&s); err != nil {
		log.Warningf("Failed to calculate CPU savings: %v", err)
	}
	if err := r.calculateWallTimeSavings(&s); err != nil {
		log.Warningf("Failed to calculate walltime savings: %v", err)
	}

	r.cm.onRestoreDone(s, r.summarize())
	timeline.Reached("kernel notified")
	log.Infof("Restore successful")
}

// summarize returns the summary of the restore, which has just succeeded.
func (r *restorer) summarize() *summary.WaitRestore {
	sum := &summary.WaitRestore{
		Schema:  summary.Schema,
		Restore: r.sum,
		Loading: []summary.Loading{},
	}
	sum.Restore.Boot = summary.Duration(r.start.Sub(starttime.Get()))
	sum.Restore.Restore = summary.Duration(time2.Since(r.start))
	if r.asyncMFLoader != nil {
		for _, st := range r.asyncMFLoader.LoadStats() {
			l := summary.Loading{
				Bytes:       st.Bytes,
				Duration:    summary.Duration(st.Duration),
				Waiters:     st.Waiters,
				Waited:      summary.Duration(st.WaitedTotal),
				WaitedBytes: st.WaitedBytes,
				WaitedAny:   summary.Duration(st.WaitedOne),
			}
			if st.Duration > 0 {
				l.BackgroundBandwidth = float64(st.Bytes) * 1e-6 / st.Duration.Seconds()
			}
			sum.Loading = append(sum.Loading, l)
			sum.Restore.WorkingSetBytes += st.WorkingSetBytes
			sum.Restore.WorkingSetReadFirstBytes += st.WorkingSetReadFirstBytes
		}
	}
	return sum
}

// reportCache asks the checkpoint gofer that the restore read its checkpoint
// through, if any, to complete its cache of the image's pages files, now that
// they are loaded, says what it holds, and releases the gofer.
func (r *restorer) reportCache() {
	gofer := r.takeGofer()
	if gofer == nil {
		return
	}
	defer gofer.DecRef()
	st, err := gofer.CacheStatus()
	switch {
	case err != nil:
		log.Warningf("Asking the checkpoint gofer of its cache failed: %v", err)
	case st.Enabled:
		log.Infof("Checkpoint gofer's cache of %d pages files: complete %t, %d of %d referenced bytes held, %d of them read for the cache alone; %d bytes not written, %d pages mismatched %s", st.Files, st.Complete, st.Held, st.Referenced, st.Filled, st.Dropped, st.Mismatched, st.Error)
	}
}

// takeGofer returns r's checkpoint gofer client, which r holds no longer.
func (r *restorer) takeGofer() *stateipc.AsyncFileClient {
	r.mu.Lock()
	defer r.mu.Unlock()
	gofer := r.gofer
	r.gofer = nil
	return gofer
}

// startWorkingSetRecording starts recording the working set of the restored
// application for --working-set-window, if it is not 0.
func (l *Loader) startWorkingSetRecording() {
	if conf := l.root.conf; conf.WorkingSetWindow > 0 {
		l.k.MemoryFile().StartWorkingSetRecording(uint64(conf.WorkingSetUnit), conf.WorkingSetWindow)
	}
}

// doPostRestore does the work that follows a restore, once the restored kernel
// runs, telling a save/restore socket reason, if it is not empty, as why the
// sandbox stopped before it (see control.PostRestore).
func doPostRestore(k *kernel.Kernel, timeline *timing.Timeline, reason string) error {
	if err := control.PostRestore(k, timeline, reason); err != nil {
		return err
	}
	timeline.Reached("post restore done")

	// Now that post restore work succeeded, increment the checkpoint gen
	// manually. The count was saved while the previous kernel was being saved
	// and checkpoint success was unknown at that time. Now we know the had
	// checkpoint succeeded. Allow the application to proceed while pages may
	// keep loading in the background.
	k.IncCheckpointGenOnRestore()
	return nil
}

// postRestoreResumed does the post-restore work of a kernel restored paused,
// once it is resumed: the save/restore exec hook runs then, in its restore
// mode rather than its resume mode, told reason as why the sandbox stopped if
// it is a save/restore socket and reason is not empty. If the work fails, the
// sandbox is killed, as it is when the work fails after a restore that leaves
// it running.
func postRestoreResumed(k *kernel.Kernel, reason string) error {
	if err := doPostRestore(k, nil /* timeline */, reason); err != nil {
		log.Warningf("Killing the sandbox after post restore work failed: %v", err)
		k.Kill(linux.WaitStatusTerminationSignal(linux.SIGKILL))
		return fmt.Errorf("post restore work failed: %w", err)
	}
	return nil
}

// Calculate the CPU time saved for restore.
func (r *restorer) calculateCPUSavings(s *sentryapi.Savings) error {
	t, err := state.CPUTime()
	if err != nil {
		return fmt.Errorf("failed to get CPU time usage for restore, err: %w", err)
	}
	savedTimeStr, ok := r.metadata[state.GvisorCPUUsageKey]
	if !ok {
		return fmt.Errorf("failed to retrieve CPU time usage from the metadata")
	}
	savedTime, err := time2.ParseDuration(savedTimeStr)
	if err != nil {
		return fmt.Errorf("cpu time usage in metadata %v is invalid, err: %w", savedTimeStr, err)
	}

	s.CPUTimeSaved = savedTime - t
	log.Infof("CPU time saved with restore: %v ms, restore CPU time: %v ms", s.CPUTimeSaved.Milliseconds(), t.Milliseconds())
	return nil
}

// Calculate the walltime saved for restore.
func (r *restorer) calculateWallTimeSavings(s *sentryapi.Savings) error {
	savedWtStr, ok := r.metadata[state.GvisorWallTimeKey]
	if !ok {
		return fmt.Errorf("failed to retrieve walltime from the metadata")
	}
	savedWt, err := time2.ParseDuration(savedWtStr)
	if err != nil {
		return fmt.Errorf("walltime in metadata %v is invalid, err: %w", savedWtStr, err)
	}

	wt := time2.Since(starttime.Get())
	s.WallTimeSaved = savedWt - wt
	log.Infof("Walltime saved with restore: %v ms, restore walltime: %v ms", s.WallTimeSaved.Milliseconds(), wt.Milliseconds())
	return nil
}

// computeTSCOffset returns the guest TSC offset to apply on restore, and whether
// timestamps will go backwards if the offset is not applied (i.e. host TSC is
// behind the snapshot base cycle).
//
// If the snapshot captured TSC timekeeping parameters and host timekeeping
// parameters are available, the offset is computed based on elapsed real
// time and host TSC cycle delta.
func (r *restorer) computeTSCOffset() (uint64, bool) {
	cycleStr, ok := r.metadata[metadataTSCSnapshotCycleKey]
	if !ok {
		return 0, false
	}
	freqStr, ok := r.metadata[metadataTSCSnapshotFrequencyKey]
	if !ok {
		return 0, false
	}
	realtimeStr, ok := r.metadata[metadataTSCSnapshotRealtimeNsecKey]
	if !ok {
		return 0, false
	}

	baseCycle, err := strconv.ParseUint(cycleStr, 10, 64)
	if err != nil {
		log.Warningf("Failed to parse snapshot TSC cycle %q: %v", cycleStr, err)
		return 0, false
	}
	baseFreq, err := strconv.ParseUint(freqStr, 10, 64)
	if err != nil {
		log.Warningf("Failed to parse snapshot TSC frequency %q: %v", freqStr, err)
		return 0, false
	}
	baseRealtime, err := strconv.ParseUint(realtimeStr, 10, 64)
	if err != nil {
		log.Warningf("Failed to parse snapshot TSC realtime %q: %v", realtimeStr, err)
		return 0, false
	}

	curCycle, curRealtime, ok := hostTSCRealtime()
	if !ok {
		return 0, false
	}

	offset, ok := tscOffsetFromSnapshot(baseCycle, baseFreq, baseRealtime, curCycle, curRealtime)
	if !ok {
		return 0, false
	}
	log.Infof("Computed snapshot TSC offset: %d", offset)
	return offset, curCycle < baseCycle
}

// tscOffsetFromSnapshot returns the guest TSC offset that places the guest TSC
// at baseCycle plus the cycles elapsed at baseFreq since baseRealtime, given
// that the host TSC reads curCycle at curRealtime. It returns false if the
// elapsed cycle count does not fit in 64 bits.
func tscOffsetFromSnapshot(baseCycle, baseFreq, baseRealtime, curCycle, curRealtime uint64) (uint64, bool) {
	const nsPerSec = 1_000_000_000
	deltaNs := int64(curRealtime) - int64(baseRealtime)
	if deltaNs < 0 {
		log.Warningf("Realtime clock (%d ns) is behind the snapshot realtime (%d ns), assuming no time passed", curRealtime, baseRealtime)
		deltaNs = 0
	}
	// deltaNs * baseFreq overflows 64 bits after only a few seconds, so
	// compute it with a 128-bit intermediate.
	hi, lo := bits.Mul64(uint64(deltaNs), baseFreq)
	if hi >= nsPerSec {
		log.Warningf("Elapsed TSC cycles overflow: %d ns at %d Hz", deltaNs, baseFreq)
		return 0, false
	}
	deltaCycles, _ := bits.Div64(hi, lo, nsPerSec)
	oldMachineCycles := baseCycle + deltaCycles
	return oldMachineCycles - curCycle, true
}

// save saves the sandbox as o says. If sum is not nil, it records in sum how
// long the parts of the save took and what it wrote (state.SaveOpts.Summary).
// It returns whether the save was a copy-on-write release that was aborted,
// so that the sandbox runs on (state.SaveOpts.ReleaseAborted).
func (l *Loader) save(o *controlapi.SaveOpts, sum *summary.Checkpoint) (releaseAborted bool, err error) {
	saveOpts, err := control.ConvertToStateSaveOpts(o)
	if err != nil {
		l.k.OnCheckpointAttempt(err)
		if len(o.SplitFSCheckpointPaths) > 0 {
			l.k.SignalAllFSSaveWaiters(err)
		}
		return false, err
	}
	defer saveOpts.Close()
	if rate := l.root.conf.TestOnlyCheckpointWriteRate; rate != 0 && saveOpts.PagesFile != nil {
		saveOpts.PagesFile = stateio.NewRateLimitedWriter(saveOpts.PagesFile, rate)
	}
	saveOpts.TestOnlySkipRunningLoadWait = l.root.conf.TestOnlySaveRunningLoadWait == config.SaveRunningLoadWaitSkip
	saveOpts.Summary = sum
	if conf := l.root.conf; conf.WorkingSetAfterSave == config.WorkingSetAfterSaveIfNone && conf.WorkingSetWindow > 0 {
		saveOpts.WorkingSetAfterResume = &state.WorkingSetRecording{Unit: uint64(conf.WorkingSetUnit), Window: conf.WorkingSetWindow}
	}

	err = l.saveWithOpts(saveOpts, &o.ExecOpts)
	return saveOpts.ReleaseAborted, err
}

// saveWithOpts saves the kernel with the given options.
func (l *Loader) saveWithOpts(saveOpts *state.SaveOpts, execOpts *controlapi.SaveRestoreExecOpts) (err error) {
	// Fully serialize save operations, including post-save cleanup. See
	// Loader.saveMu.
	l.saveMu.Lock()
	defer l.saveMu.Unlock()

	hasFSSave := saveOpts.FSSaveOpts != nil
	var resume func() error
	defer func() {
		// This closure is required to capture the final value of err.
		if resume != nil {
			if resumeErr := l.startAsyncResume(resume, err); resumeErr != nil {
				if err == nil {
					err = resumeErr
				}
				l.k.OnCheckpointAttempt(err)
			}
		} else {
			l.k.OnCheckpointAttempt(err)
		}
		if hasFSSave {
			l.k.SignalAllFSSaveWaiters(err)
		}
	}()

	// The work after the restore, and after the save before, which runs once
	// its caller was answered, ends first: a save would race the save/restore
	// binary's restore or resume with its own preparation. A save with a load
	// wait waits for them no longer than for its pages, then fails as one
	// whose wait expired, having done nothing.
	if err := l.waitPostRestoreForSave(saveOpts.LoadWaitDeadline); err != nil {
		return err
	}
	if err := l.waitResumeForSave(saveOpts.LoadWaitDeadline); err != nil {
		if errors.Is(err, errLoaderDestroyed) || errors.Is(err, pgalloc.ErrLoadWaitExpired) {
			return err
		}
		return fmt.Errorf("previous resume failed: %w", err)
	}

	hostFS, err := l.hostFSAccessForSave()
	if err != nil {
		return err
	}

	if saveOpts.Metadata == nil {
		saveOpts.Metadata = make(map[string]string)
	}
	// The containers the checkpoint holds: a restore waits for as many, and
	// pairs each with its spec by name.
	containerSpecs := l.checkpointContainerSpecs()
	saveOpts.Metadata[ContainerCountKey] = strconv.Itoa(len(containerSpecs))

	// Save runsc version.
	saveOpts.Metadata[VersionKey] = version.Version()

	saveOpts.Metadata[networkKey] = l.root.conf.Network.String()
	saveOpts.Metadata[PlatformKey] = l.root.conf.Platform
	if l.noRootContainer.enabled {
		saveOpts.Metadata[noRootContainerKey] = "true"
	}
	saveOpts.Metadata[hostFSKey] = hostFS.String()

	// Save the sandbox's CPU features.
	saveOpts.Metadata[sentryapi.CPUFeaturesKey] = strings.Join(l.k.FeatureSet().FeatureNames(), ",")

	// Save container specs.
	specsStr, err := specutils.ConvertSpecsToString(containerSpecs)
	if err != nil {
		return err
	}
	saveOpts.Metadata[ContainerSpecsKey] = specsStr

	// The remote metadata of the files that the restore checks, under this
	// sandbox's configuration, or of all.
	if l.root.conf.SaveRemoteMetadata == config.SaveRemoteMetadataValidated {
		saveOpts.RestoreValidatesFile = restoreValidatesFile(l.root.conf, containerSpecs)
	}
	saveOpts.PrepareFilesystemsRunning = l.root.conf.SaveDentryEviction == config.SaveDentryEvictionRunning

	// Save start time of the runsc process.
	saveOpts.StartTime = starttime.Get()

	if err := l.setNvproxyDeviceRemapMetadata(saveOpts); err != nil {
		return err
	}
	if err := l.setTPUDeviceRemapMetadata(saveOpts); err != nil {
		return err
	}

	defer l.stopIfKilled()
	resume, err = control.Save(l.k, l.watchdog, saveOpts, execOpts)
	return err
}

// resume runs post-resume work, work, for op, and then completes the
// checkpoint attempt, which ended with saveErr: nil, or an error after which
// the sandbox runs on as after a save that resumes it: the expiry of its load
// wait, the failure of its sync of the sandbox's filesystems after the
// save/restore socket's save request, or the failure of a copy-on-write save
// that resumed the sandbox at its save point (a live save, or a release that
// was aborted), such as its staging filling up. The checkpoint's caller was
// answered before, so that its answer is not held by the save/restore binary's
// resume, which may wait for the very pages that the load wait gave up on: a
// sandbox whose post-resume work fails is killed either way, as the end of a
// sandbox that its caller left running, and the checkpoint attempt's waiters
// (Kernel.CheckpointWait) are told why.
func (l *Loader) resume(op *resumeOp, work func() error, saveErr error) {
	err := work()
	attemptErr := err
	switch {
	case err == nil:
		attemptErr = saveErr
	case saveErr != nil:
		attemptErr = fmt.Errorf("post resume work after a save that failed (%v): %w", saveErr, err)
	}
	// Record checkpoint completion before unblocking the next save.
	l.k.OnCheckpointAttempt(attemptErr)
	if err != nil {
		log.Warningf("Killing the sandbox after resume work failed: %v", attemptErr)
		l.k.Kill(linux.WaitStatusTerminationSignal(linux.SIGKILL))
		l.stopIfKilled()
	}
	op.finish(err)
}

func procFiles(conf *config.Config) []string {
	if conf.OverrideProcs == "" {
		return nil
	}
	return strings.Split(conf.OverrideProcs, ",")
}
