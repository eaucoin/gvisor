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

package boot

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	gtime "time"

	"golang.org/x/sys/unix"

	"gvisor.dev/gvisor/pkg/abi/linux"
	"gvisor.dev/gvisor/pkg/cleanup"
	"gvisor.dev/gvisor/pkg/control/server"
	"gvisor.dev/gvisor/pkg/fd"
	"gvisor.dev/gvisor/pkg/fspath"
	"gvisor.dev/gvisor/pkg/hostarch"
	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/sentry/control"
	"gvisor.dev/gvisor/pkg/sentry/control/controlapi"
	"gvisor.dev/gvisor/pkg/sentry/fsimpl/erofs"
	"gvisor.dev/gvisor/pkg/sentry/kernel"
	"gvisor.dev/gvisor/pkg/sentry/memmap"
	"gvisor.dev/gvisor/pkg/sentry/pgalloc"
	"gvisor.dev/gvisor/pkg/sentry/seccheck"
	"gvisor.dev/gvisor/pkg/sentry/socket/netstack"
	"gvisor.dev/gvisor/pkg/sentry/socket/plugin"
	"gvisor.dev/gvisor/pkg/sentry/state"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointfiles"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
	"gvisor.dev/gvisor/pkg/sentry/state/stateipc"
	"gvisor.dev/gvisor/pkg/sentry/state/summary"
	"gvisor.dev/gvisor/pkg/sentry/vfs"
	"gvisor.dev/gvisor/pkg/sync"
	"gvisor.dev/gvisor/pkg/tcpip/link/fdbased"
	"gvisor.dev/gvisor/pkg/unet"
	"gvisor.dev/gvisor/pkg/urpc"
	"gvisor.dev/gvisor/runsc/boot/procfs"
	"gvisor.dev/gvisor/runsc/boot/sentryapi"
	"gvisor.dev/gvisor/runsc/config"
	"gvisor.dev/gvisor/runsc/specutils"
	"gvisor.dev/gvisor/runsc/starttime"
	"gvisor.dev/gvisor/runsc/version"
)

// controller holds the control server, and is used for communication into the
// sandbox.
type controller struct {
	// srv is the control server.
	srv *server.Server

	// manager holds the containerManager methods.
	manager *containerManager

	// stopRPCTimeout is the grace period given to in-flight RPCs when the
	// control server is shut down. See the documentation of urpc.Server.Stop
	// for the precise semantics. Configured via --control-rpc-stop-timeout.
	stopRPCTimeout gtime.Duration
}

// newController creates a new controller. The caller must call
// controller.srv.StartServing() to start the controller.
func newController(fd int, l *Loader) (*controller, error) {
	srv, err := server.CreateFromFD(fd)
	if err != nil {
		return nil, err
	}

	ctrl := &controller{
		manager: &containerManager{
			startChan:       make(chan struct{}),
			startResultChan: make(chan error),
			l:               l,
		},
		srv:            srv,
		stopRPCTimeout: l.root.conf.ControlRPCStopTimeout,
	}
	ctrl.registerHandlers()
	return ctrl, nil
}

func (c *controller) registerHandlers() {
	l := c.manager.l
	c.srv.Register(c.manager)
	c.srv.Register(&control.Cgroups{Kernel: l.k})
	c.srv.Register(&control.Fs{
		Kernel:             l.k,
		CheckDirectFSMount: l.checkDirectFSMount,
	})
	c.srv.Register(&control.Lifecycle{Kernel: l.k})
	c.srv.Register(&control.Logging{})
	c.srv.Register(&control.Proc{Kernel: l.k})
	c.srv.Register(&control.Usage{Kernel: l.k})
	c.srv.Register(&control.Metrics{})
	c.srv.Register(&debug{})

	if eps, ok := l.k.RootNetworkNamespace().Stack().(*netstack.Stack); ok {
		c.srv.Register(&Network{
			Stack:  eps.Stack,
			Kernel: l.k,
		})
	}

	if pluginStack, ok := l.k.RootNetworkNamespace().Stack().(plugin.PluginStack); ok {
		c.srv.Register(&Network{PluginStack: pluginStack})
	}

	if l.root.conf.ProfileEnable {
		c.srv.Register(control.NewProfile(l.k))
	}
}

// refreshHandlers resets the server and re-registers all handlers using l.
// Useful when l.k has been replaced (e.g. during a restore).
func (c *controller) refreshHandlers() {
	c.srv.ResetServer()
	c.registerHandlers()
}

func (c *controller) stop() {
	c.srv.Stop(c.stopRPCTimeout)
}

// containerManager manages sandbox containers.
type containerManager struct {
	// startChan is used to signal when the root container process should
	// be started.
	startChan chan struct{}

	// startResultChan is used to signal when the root container has
	// started. Any errors encountered during startup will be sent to the
	// channel. A nil value indicates success.
	startResultChan chan error

	// l is the loader that creates containers and sandboxes.
	l *Loader

	// restorer is set when the sandbox in being restored. It stores the state
	// of all containers and perform all actions required by restore.
	restorer *restorer

	// pauseMu serializes pausing and resuming the kernel.
	pauseMu sync.Mutex

	// paused is true if the kernel is paused by Pause, or was restored
	// paused, and has not been resumed since. The kernel's own pause count
	// cannot tell: an operation such as a checkpoint, or a signal to all of
	// a container's processes, pauses it for its own duration.
	//
	// +checklocks:pauseMu
	paused bool

	// postRestorePending is true if the kernel was restored paused and has
	// not been resumed since: its first resume does the post-restore work.
	//
	// +checklocks:pauseMu
	postRestorePending bool

	// loadHold holds back the pages outside the working set of the image
	// being restored in the background, for --restore-bulk-hold; it is nil
	// if nothing does. It is set before the restored kernel is loaded.
	loadHold *pgalloc.LoadHold
}

// StartRoot will start the root container process.
func (cm *containerManager) StartRoot(args *sentryapi.StartRootArgs, _ *struct{}) error {
	log.Debugf("containerManager.StartRoot, cid: %s", args.CID)
	if len(args.Files) > 0 {
		cm.l.parkedFDs.setSocket(args.Files[0])
	}
	cm.l.mu.Lock()
	state := cm.l.state
	cm.l.mu.Unlock()
	if state != created {
		return fmt.Errorf("sandbox is not in created state, cannot start root container: state=%s", state)
	}
	defer cm.l.lifecycleCPUs.releaseForRestore()
	// Tell the root container to start and wait for the result.
	return cm.onStart()
}

// onStart notifies that sandbox is ready to start and wait for the result.
func (cm *containerManager) onStart() error {
	cm.startChan <- struct{}{}
	if err := <-cm.startResultChan; err != nil {
		return fmt.Errorf("starting sandbox: %v", err)
	}
	return nil
}

// Processes retrieves information about processes running in the sandbox.
func (cm *containerManager) Processes(cid *string, out *[]*controlapi.Process) error {
	log.Debugf("containerManager.Processes, cid: %s", *cid)
	return control.Processes(cm.l.k, *cid, out)
}

// CreateSubcontainer creates a container within a sandbox.
func (cm *containerManager) CreateSubcontainer(args *sentryapi.CreateArgs, _ *struct{}) error {
	log.Debugf("containerManager.CreateSubcontainer: %s", args.CID)

	if len(args.Files) > 1 {
		return fmt.Errorf("start arguments must have at most 1 files for TTY")
	}
	var tty *fd.FD
	if len(args.Files) == 1 {
		var err error
		tty, err = fd.NewFromFile(args.Files[0])
		if err != nil {
			return fmt.Errorf("error dup'ing TTY file: %w", err)
		}
	}
	return cm.l.createSubcontainer(args.CID, tty)
}

// StartSubcontainer runs a created container within a sandbox.
func (cm *containerManager) StartSubcontainer(args *sentryapi.StartArgs, reply *sentryapi.RestoreReply) error {
	// Validate arguments.
	if args == nil {
		return errors.New("start missing arguments")
	}
	log.Debugf("containerManager.StartSubcontainer, cid: %s, args: %+v", args.CID, args)
	if args.Spec == nil {
		return errors.New("start arguments missing spec")
	}
	if args.Conf == nil {
		return errors.New("start arguments missing config")
	}
	if args.CID == "" {
		return errors.New("start argument missing container ID")
	}
	cm.l.mu.Lock()
	state := cm.l.state
	cm.l.mu.Unlock()
	if state != started && state != restored {
		if state == restoringUnstarted {
			// Translate the `runsc start` to `runsc restore`.
			// TODO(b/441106898): Move this to the shim once single-shim-per-pod is implemented.
			log.Warningf("StartSubcontainer called on a restoring sandbox, restoring subcontainer instead: id=%s", args.CID)
			return cm.RestoreSubcontainer(args, reply)
		}
		return fmt.Errorf("sandbox is not in started state, cannot start subcontainer: state=%s", state)
	}
	expectedFDs := 1 // At least one FD for the root filesystem.
	expectedFDs += args.NumGoferFilestoreFDs
	if args.IsDevIoFilePresent {
		expectedFDs++
	}
	if !args.Spec.Process.Terminal {
		expectedFDs += 3
	}
	if args.IsRootfsUpperTarFilePresent {
		if cm.l.fsRestore != nil {
			return fmt.Errorf("rootfs upper tar file is mutually exclusive with filesystem checkpoint restore")
		}
		expectedFDs++
	}
	if len(args.Files) < expectedFDs {
		return fmt.Errorf("start arguments must contain at least %d FDs, but only got %d", expectedFDs, len(args.Files))
	}

	// All validation passed, logs the spec for debugging.
	specutils.LogSpecDebug(args.Spec, args.Conf.OCISeccomp)

	goferFiles := args.Files
	var stdios []*fd.FD
	if !args.Spec.Process.Terminal {
		// When not using a terminal, stdios come as the first 3 files in the
		// payload.
		var err error
		stdios, err = fd.NewFromFiles(goferFiles[:3])
		if err != nil {
			return fmt.Errorf("error dup'ing stdio files: %w", err)
		}
		goferFiles = goferFiles[3:]
	}
	defer func() {
		for _, fd := range stdios {
			_ = fd.Close()
		}
	}()

	var goferFilestoreFDs []*fd.FD
	for i := 0; i < args.NumGoferFilestoreFDs; i++ {
		goferFilestoreFD, err := fd.NewFromFile(goferFiles[i])
		if err != nil {
			return fmt.Errorf("error dup'ing gofer filestore file: %w", err)
		}
		goferFilestoreFDs = append(goferFilestoreFDs, goferFilestoreFD)
	}
	goferFiles = goferFiles[args.NumGoferFilestoreFDs:]
	defer func() {
		for _, fd := range goferFilestoreFDs {
			_ = fd.Close()
		}
	}()

	var devGoferFD *fd.FD
	if args.IsDevIoFilePresent {
		var err error
		devGoferFD, err = fd.NewFromFile(goferFiles[0])
		if err != nil {
			return fmt.Errorf("error dup'ing dev gofer file: %w", err)
		}
		goferFiles = goferFiles[1:]
		defer devGoferFD.Close()
	}

	var rootfsUpperTarFD *fd.FD
	if args.IsRootfsUpperTarFilePresent {
		var err error
		rootfsUpperTarFD, err = fd.NewFromFile(goferFiles[0])
		if err != nil {
			return fmt.Errorf("error dup'ing rootfs upper tar file: %w", err)
		}
		goferFiles = goferFiles[1:]
		defer rootfsUpperTarFD.Close()
	}

	goferFDs, err := fd.NewFromFiles(goferFiles)
	if err != nil {
		return fmt.Errorf("error dup'ing gofer files: %w", err)
	}
	defer func() {
		for _, fd := range goferFDs {
			_ = fd.Close()
		}
	}()

	if err := cm.l.startSubcontainer(args.Spec, args.Conf, args.CID, stdios, goferFDs, goferFilestoreFDs, devGoferFD, args.GoferMountConfs, rootfsUpperTarFD); err != nil {
		log.Debugf("containerManager.StartSubcontainer failed, cid: %s, args: %+v, err: %v", args.CID, args, err)
		return err
	}
	log.Debugf("Container started, cid: %s", args.CID)
	cm.l.releaseStartupHeapWhenIdle()
	return nil
}

// DestroySubcontainer stops a container if it is still running and cleans up
// its filesystem.
func (cm *containerManager) DestroySubcontainer(cid *string, _ *struct{}) error {
	log.Debugf("containerManager.DestroySubcontainer, cid: %s", *cid)
	return cm.l.destroySubcontainer(*cid)
}

// ExecuteAsync starts running a command on a created or running sandbox. It
// returns the PID of the new process.
func (cm *containerManager) ExecuteAsync(args *control.ExecArgs, pid *int32) error {
	log.Debugf("containerManager.ExecuteAsync, cid: %s, args: %+v", args.ContainerID, args)
	tgid, err := cm.l.executeAsync(args)
	if err != nil {
		log.Debugf("containerManager.ExecuteAsync failed, cid: %s, args: %+v, err: %v", args.ContainerID, args, err)
		return err
	}
	*pid = int32(tgid)
	return nil
}

// Checkpoint pauses a sandbox and saves its state.
func (cm *containerManager) Checkpoint(o *controlapi.SaveOpts, reply *controlapi.SaveReply) error {
	log.Debugf("containerManager.Checkpoint")
	o.RunscVersion = version.Version()
	cm.l.lifecycleCPUs.hold()
	defer cm.l.lifecycleCPUs.release()
	var sum *summary.Checkpoint
	if o.Summary {
		sum = &summary.Checkpoint{Schema: summary.Schema}
	}
	aborted, err := cm.l.save(o, sum)
	if err == nil {
		reply.Summary = sum
	}
	// An aborted release leaves the sandbox running, even if its save then
	// failed: the reply says so, rather than fail as a release that killed
	// it does.
	return control.AnswerSave(reply, aborted, err)
}

// AbortRelease aborts the copy-on-write release under way, a checkpoint that
// kills the sandbox: its tasks resume once its save point is taken, and the
// sandbox runs on. It fails with sentryapi.AbortReleaseCoWOff in a sandbox
// that does not take copy-on-write checkpoints, whose releases never can be;
// otherwise if there is none to abort, or if its pages are already written.
func (cm *containerManager) AbortRelease(_ *struct{}, _ *struct{}) error {
	log.Debugf("containerManager.AbortRelease")
	// The sandbox's configuration, not its kernel, which a restore replaces
	// before it configures copy-on-write in the new one.
	if cm.l.root.conf.CoW != config.CoWOn {
		return errors.New(sentryapi.AbortReleaseCoWOff)
	}
	if !state.AbortRelease() {
		return fmt.Errorf("no copy-on-write release to abort")
	}
	return nil
}

// PortForward initiates a port forward to the container.
func (cm *containerManager) PortForward(opts *sentryapi.PortForwardOpts, _ *struct{}) error {
	log.Debugf("containerManager.PortForward, cid: %s, port: %d", opts.ContainerID, opts.Port)
	if err := cm.l.portForward(opts); err != nil {
		log.Debugf("containerManager.PortForward failed, opts: %+v, err: %v", opts, err)
		return err
	}
	return nil
}

// Restore loads a container from a statefile.
// The container's current kernel is destroyed, a restore environment is
// created, and the kernel is recreated with the restore state file. The
// container then sends the signal to start.
func (cm *containerManager) Restore(o *sentryapi.RestoreOpts, reply *sentryapi.RestoreReply) (retErr error) {
	start := gtime.Now()
	timer := starttime.Timer("Restore")
	timer.Reached("cm.Restore RPC")
	log.Debugf("containerManager.Restore")

	if o.HaveFDParkingSocket {
		if socket, err := popRestoreFile(o); err == nil {
			cm.l.parkedFDs.setSocket(socket)
		}
	}
	cm.l.mu.Lock()
	cu := cleanup.Make(cm.l.mu.Unlock)
	defer cu.Clean()

	if cm.l.state != created {
		return fmt.Errorf("cannot restore a container in state=%s", cm.l.state)
	}
	defer func() {
		if retErr != nil {
			cu.Clean() // Release `cm.l.mu` as onRestoreFailed will acquire it.
			cm.onRestoreFailed(fmt.Errorf("Restore failed: %w", retErr))
		}
	}()
	cm.l.lifecycleCPUs.holdForRestore()

	// If filesystem restore files were donated to the loader during sandbox
	// creation, we must perform a split filesystem restore. Restoring a split
	// checkpoint without split-fsrestore enabled is not supported.
	if (cm.l.fsRestore != nil) != o.SplitFSRestore {
		if o.SplitFSRestore {
			return fmt.Errorf("split filesystem restore requested, but sandbox was created without filesystem restore files")
		}
		return fmt.Errorf("filesystem restore files were donated during sandbox creation, but split filesystem restore was not requested")
	}

	readerCPUs := cm.l.lifecycleCPUs.num
	if o.Background {
		// Most page reads run after the application starts, under its CPU
		// limit.
		readerCPUs = cm.l.root.applicationCores
	}
	stateFile, image, pagesFiles, layers, gofer, err := getRestoreReaders(o, readerCPUs)
	if err != nil {
		return err
	}
	defer func() {
		if gofer != nil {
			gofer.DecRef()
		}
	}()
	if rate := cm.l.root.conf.TestOnlyRestoreReadRate; rate != 0 {
		for i, pagesFile := range pagesFiles {
			pagesFiles[i] = stateio.NewRateLimitedReader(pagesFile, rate)
		}
	}
	defer func() {
		if stateFile != nil {
			stateFile.Close()
		}
		for _, pagesFile := range pagesFiles {
			pagesFile.Close()
		}
	}()
	timer.Reached("got restore readers")

	cm.restorer = &restorer{
		cm:         cm,
		background: o.Background,
		paused:     o.Paused,
		timer:      timer,
		start:      start,
		gofer:      gofer,
	}
	gofer = nil

	// Create the main MemoryFile.
	cm.restorer.mainMF, err = createMemoryFile(cm.l.root.conf.AppHugePages, cm.l.hostTHP)
	if err != nil {
		return fmt.Errorf("creating memory file: %v", err)
	}
	timer.Reached("created MemoryFile")

	if o.HavePagesFile {
		// This immediately starts loading the main MemoryFile asynchronously.
		prefetch := pgalloc.PrefetchAuto
		if cm.l.root.conf.WorkingSetPrefetch == config.WorkingSetPrefetchOff {
			prefetch = pgalloc.PrefetchOff
		}
		// Not throttled, unlike upstream's background restore: the fork's
		// loader bounds its background reads by a budget that leaves a slot
		// to awaited reads, and its slow start measures the pages file from
		// the first reads, which a throttle phase would serialize.
		if o.Background && cm.l.root.conf.RestoreBulkHold > 0 {
			cm.loadHold = pgalloc.NewLoadHold()
		}
		cm.restorer.asyncMFLoader = kernel.NewAsyncMFLoader(image, pagesFiles, cm.restorer.mainMF, prefetch, timer.Fork("PagesFileLoader"), pgalloc.AsyncPagesFileLoadOpts{
			Hold:  cm.loadHold,
			Trace: cm.l.root.conf.AsyncLoadTrace == config.AsyncLoadTraceAll,
		}) // transfers ownership
		pagesFiles = nil
		timer.Reached("created async MF loader")
	}

	cm.restorer.stateFile, cm.restorer.metadata, err = state.NewStatefileReader(stateFile /* transfers ownership on success */, nil)
	if err == nil {
		stateFile = nil
	}
	timer.Reached("created statefile reader")

	// An image whose files are not all there fails the restore of the
	// sandbox, before any other container is restored. The state file's first
	// bytes were waited for meanwhile.
	if err := layers.wait(); err != nil {
		return err
	}
	timer.Reached("image layers checked")
	if err != nil {
		return fmt.Errorf("creating statefile reader: %w", err)
	}

	cm.l.state = restoringUnstarted

	// Release `cm.l.mu`.
	cu.Clean()

	if o.HaveDeviceFile {
		cm.restorer.deviceFile, err = popRestoreFD(o)
		if err != nil {
			return err
		}
	}

	// Pause the kernel while we build a new one.
	cm.l.k.Pause()

	countStr, ok := cm.restorer.metadata[ContainerCountKey]
	if !ok {
		return errors.New("container count not present in state file")
	}
	count, err := strconv.Atoi(countStr)
	if err != nil {
		return fmt.Errorf("invalid container count: %w", err)
	}
	if count < 1 {
		return fmt.Errorf("invalid container count value: %v", count)
	}
	cm.restorer.totalContainers = count
	log.Infof("Restoring a total of %d containers", cm.restorer.totalContainers)

	containerSpecs, ok := cm.restorer.metadata[ContainerSpecsKey]
	if !ok {
		return fmt.Errorf("container specs not found in metadata during restore")
	}
	specs, err := specutils.GetSpecsFromString(containerSpecs)
	if err != nil {
		return err
	}
	cm.restorer.checkpointedSpecs = specs
	cm.l.mu.Lock()
	cm.l.checkpointedContainers = slices.Sorted(maps.Keys(specs))
	cm.l.mu.Unlock()

	checkpointVersion := cm.restorer.metadata[VersionKey]
	currentVersion := version.Version()
	if checkpointVersion != currentVersion {
		return fmt.Errorf("runsc version does not match across checkpoint restore, checkpoint: %v current: %v", checkpointVersion, currentVersion)
	}
	if saved := cm.restorer.metadata[noRootContainerKey] == "true"; saved != cm.l.noRootContainer.enabled {
		return fmt.Errorf("checkpoint taken with no-root-container=%t cannot be restored with no-root-container=%t", saved, cm.l.noRootContainer.enabled)
	}
	timer.Reached("restorer initialized")
	reply.KernelStarted, err = cm.restorer.restoreContainerInfo(cm.l, &cm.l.root)
	return err
}

// popRestoreFile removes the first file from `o.Files` and returns it.
// The files of `o` are taken in `sentryapi.RestoreOpts`'s order.
func popRestoreFile(o *sentryapi.RestoreOpts) (*os.File, error) {
	if len(o.Files) == 0 {
		return nil, errors.New("too few files passed to Restore")
	}
	file := o.Files[0]
	o.Files = o.Files[1:]
	return file, nil
}

// popRestoreFD is `popRestoreFile`, but returns a duplicate of the file.
// The underlying `*os.File` is still popped from `o`.
func popRestoreFD(o *sentryapi.RestoreOpts) (*fd.FD, error) {
	file, err := popRestoreFile(o)
	if err != nil {
		return nil, err
	}
	return fd.NewFromFile(file)
}

// getRestoreReaders returns the readers of the checkpoint files in o: the
// state file and, if o.HavePagesFile, the image read from the pages metadata
// file and the pages file of each of its layers (appropriate for `cpus`
// CPUs); and, if they are read through a checkpoint gofer, the check of its
// layers, which goes on as it returns, and a reference on the gofer's client.
// The pages metadata file is checked before anything is loaded, and the
// caller must wait for the check of the layers before it answers that the
// sandbox is restored.
func getRestoreReaders(o *sentryapi.RestoreOpts, cpus int) (io.ReadCloser, *checkpointimage.Image, []stateio.AsyncReader, *layersCheck, *stateipc.AsyncFileClient, error) {
	if o.UseCheckpointGofer {
		return getRestoreReadersForCheckpointGofer(o)
	}
	stateFile, image, pagesFiles, err := getRestoreReadersForLocalCheckpointFiles(o, cpus)
	return stateFile, image, pagesFiles, nil, nil, err
}

func getRestoreReadersForLocalCheckpointFiles(o *sentryapi.RestoreOpts, cpus int) (io.ReadCloser, *checkpointimage.Image, []stateio.AsyncReader, error) {
	stateFile, err := popRestoreFD(o)
	if err != nil {
		return nil, nil, nil, err
	}
	cu := cleanup.Make(func() { stateFile.Close() })
	defer cu.Clean()
	var stat unix.Stat_t
	if err := unix.Fstat(stateFile.FD(), &stat); err != nil {
		return nil, nil, nil, err
	}
	if stat.Size == 0 {
		return nil, nil, nil, fmt.Errorf("statefile cannot be empty")
	}

	if !o.HavePagesFile {
		cu.Release()
		return stateFile, nil, nil, nil
	}
	pagesMetadataFile, err := popRestoreFD(o)
	if err != nil {
		return nil, nil, nil, err
	}
	pagesMetadata := bufio.NewReader(pagesMetadataFile)
	image, err := checkpointimage.ReadMetadata(pagesMetadata)
	if err != nil {
		pagesMetadataFile.Close()
		return nil, nil, nil, fmt.Errorf("reading pages metadata file: %w", err)
	}
	// Loading needs only the metadata; incremental saves need the page
	// hashes too.
	image.ReadHashesAsync(pagesMetadata, func() { pagesMetadataFile.Close() })
	layers := image.Layers()
	if len(layers) != 1+o.LayerFiles {
		return nil, nil, nil, fmt.Errorf("image has %d layers, but %d pages files were passed", len(layers), 1+o.LayerFiles)
	}
	var pagesFiles []stateio.AsyncReader
	cu.Add(func() {
		for _, pagesFile := range pagesFiles {
			pagesFile.Close()
		}
	})
	for i, layer := range layers {
		pagesFile, err := popRestoreFD(o)
		if err != nil {
			return nil, nil, nil, err
		}
		if err := unix.Fstat(pagesFile.FD(), &stat); err != nil {
			pagesFile.Close()
			return nil, nil, nil, err
		}
		if uint64(stat.Size) != layer.PagesSize {
			pagesFile.Close()
			return nil, nil, nil, fmt.Errorf("pages file of layer %d (%v) is %d bytes, the image expects %d", i, layer.Digest, stat.Size, layer.PagesSize)
		}
		pagesFiles = append(pagesFiles, stateio.NewPagesFileFDReaderDefault(int32(pagesFile.Release()), cpus))
	}
	cu.Release()
	return stateFile, image, pagesFiles, nil
}

func getRestoreReadersForCheckpointGofer(o *sentryapi.RestoreOpts) (io.ReadCloser, *checkpointimage.Image, []stateio.AsyncReader, *layersCheck, *stateipc.AsyncFileClient, error) {
	clientFile, err := popRestoreFD(o)
	if err != nil {
		return nil, nil, nil, nil, nil, fmt.Errorf("failed to get checkpoint gofer client FD: %w", err)
	}
	clientFD := clientFile.Release()
	clientSock, err := unet.NewSocket(clientFD)
	if err != nil {
		unix.Close(clientFD)
		return nil, nil, nil, nil, nil, fmt.Errorf("failed to create unet.Socket for checkpoint gofer client FD: %w", err)
	}
	afc, err := stateipc.NewAsyncFileClient(urpc.NewClient(clientSock) /* transfers ownership */)
	if err != nil {
		return nil, nil, nil, nil, nil, fmt.Errorf("failed to create stateipc client: %w", err)
	}
	defer afc.DecRef()

	stateFileAsync, err := afc.OpenRead(checkpointfiles.StateFileName)
	if err != nil {
		return nil, nil, nil, nil, nil, fmt.Errorf("failed to open state file: %w", err)
	}
	stateFile, err := stateio.NewBufReader(stateFileAsync /* transfers ownership */, 8<<20 /* size = 8 MiB */)
	if err != nil {
		return nil, nil, nil, nil, nil, fmt.Errorf("failed to buffer state file: %w", err)
	}
	cu := cleanup.Make(func() { stateFile.Close() })
	defer cu.Clean()
	// Each read below waits for its first byte, which from an object store
	// takes as long as reading many pages: read the state file, which the
	// caller reads first, while the pages metadata is read.
	stateFile.Prefetch()

	pagesMetadata, err := afc.OpenRead(checkpointfiles.PagesMetadataFileName)
	if err != nil {
		// This might be fs.ErrNotExist or unix.ENOENT, but this detail is lost
		// by URPC (which only preserves the error string), so log and continue
		// under the assumption that it is.
		log.Infof("Failed to open pages metadata file: %v", err)
		o.HavePagesFile = false
		cu.Release()
		return stateFile, nil, nil, nil, nil, nil
	}
	image, err := readImage(pagesMetadata /* transfers ownership */, checkpointfiles.PagesMetadataFileName, true /* hashes */)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	var pagesFiles []stateio.AsyncReader
	cu.Add(func() {
		for _, pagesFile := range pagesFiles {
			pagesFile.Close()
		}
	})
	layers := image.Layers()
	names := make([]string, len(layers))
	for i, layer := range layers {
		names[i] = checkpointfiles.PagesFileName
		if i != 0 {
			names[i] = checkpointimage.LayerPath(layer.Digest, checkpointfiles.PagesFileName)
		}
	}
	// The checks take as long as a store's first byte, so pages are loaded
	// meanwhile.
	check := startLayersCheck(afc, layers, names)
	for _, name := range names {
		pagesFile, err := afc.OpenRead(name)
		if err != nil {
			err = fmt.Errorf("failed to open pages file %s: %w", name, err)
			if checkErr := check.wait(); checkErr != nil {
				// It says which layer lacks what.
				err = checkErr
			}
			return nil, nil, nil, nil, nil, err
		}
		pagesFiles = append(pagesFiles, pagesFile)
	}
	o.HavePagesFile = true
	cu.Release()
	// The caller asks the checkpoint gofer of its cache once the pages are
	// loaded (restorer.postRestore).
	afc.IncRef()
	return stateFile, image, pagesFiles, check, afc, nil
}

// layersCheck is the check of an image's layers that runs while the image is
// loaded.
type layersCheck struct {
	// done is closed once the check has ended, with error err.
	done chan struct{}
	err  error
}

// startLayersCheck starts checking the identity of every one of layers, an
// image's, but the first, the image itself, and that every layer's pages file,
// which afc serves by its name in names, can be read to its end: all at once,
// so that a chain's depth adds no read to wait for.
func startLayersCheck(afc *stateipc.AsyncFileClient, layers []checkpointimage.Layer, names []string) *layersCheck {
	var checks []func() error
	for i, layer := range layers {
		if i != 0 {
			checks = append(checks, func() error { return checkLayer(afc, i, layer) })
		}
		checks = append(checks, func() error { return checkPagesFile(afc, i, names[i], layer.PagesSize) })
	}
	c := &layersCheck{done: make(chan struct{})}
	afc.IncRef()
	go func() {
		defer close(c.done)
		defer afc.DecRef()
		errs := make([]error, len(checks))
		var wg sync.WaitGroup
		for j, check := range checks {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[j] = check()
			}()
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				c.err = err
				return
			}
		}
	}()
	return c
}

// wait waits for the check to end, and returns its error. A nil c checks
// nothing.
func (c *layersCheck) wait() error {
	if c == nil {
		return nil
	}
	<-c.done
	return c.err
}

// checkLayer checks that the pages metadata file of layer i of an image,
// served by afc, is the layer's.
func checkLayer(afc *stateipc.AsyncFileClient, i int, layer checkpointimage.Layer) error {
	metaName := checkpointimage.LayerPath(layer.Digest, checkpointfiles.PagesMetadataFileName)
	layerMetadata, err := afc.OpenRead(metaName)
	if err != nil {
		return fmt.Errorf("layer %d (%v): failed to open %s: %w", i, layer.Digest, metaName, err)
	}
	layerImage, err := readImage(layerMetadata /* transfers ownership */, metaName, false /* hashes */)
	if err != nil {
		return fmt.Errorf("layer %d (%v): %w", i, layer.Digest, err)
	}
	if layerImage.Digest != layer.Digest {
		return fmt.Errorf("layer %d: %s has digest %v", i, metaName, layerImage.Digest)
	}
	return nil
}

// checkPagesFile checks that the pages file of layer i of an image, named name
// and of size bytes, served by afc, can be read to its end, by reading its last
// byte: one read, which fails where the checkpoint gofer lacks the file, holds
// a shorter one, or knows it to be another version of the file (as an object
// store's does that is given the files' ETags).
func checkPagesFile(afc *stateipc.AsyncFileClient, i int, name string, size uint64) error {
	if size == 0 {
		return nil
	}
	ar, err := afc.OpenRead(name)
	if err != nil {
		return fmt.Errorf("layer %d: failed to open %s: %w", i, name, err)
	}
	defer ar.Close()
	memfd, buf, err := stateio.CreateMappedMemoryFD("runsc.checkPagesFile", int(hostarch.PageSize))
	if err != nil {
		return err
	}
	defer unix.Munmap(buf)
	df, err := ar.RegisterDestinationFD(memfd, uint64(hostarch.PageSize), 0 /* discard */, nil)
	unix.Close(int(memfd))
	if err != nil {
		return fmt.Errorf("layer %d: %s: failed to register a buffer: %w", i, name, err)
	}
	ar.AddRead(0 /* id */, int64(size-1), df, memmap.FileRange{Start: 0, End: 1}, buf[:1])
	cs, err := ar.Wait(nil, 1 /* minCompletions */)
	switch {
	case err != nil:
	case len(cs) != 1:
		err = fmt.Errorf("%d completions", len(cs))
	case cs[0].Err != nil && cs[0].Err != io.EOF:
		err = cs[0].Err
	case cs[0].N != 1:
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return fmt.Errorf("layer %d: %s: reading its last byte, at %d: %w", i, name, size-1, err)
	}
	return nil
}

// readImage reads the metadata of the pages metadata file f, named name, and if
// hashes is true, its page hashes in the background
// (checkpointimage.ReadHashesAsync). It takes ownership of f.
func readImage(f stateio.AsyncReader, name string, hashes bool) (*checkpointimage.Image, error) {
	r, err := stateio.NewBufReader(f /* transfers ownership */, 1<<20 /* size = 1 MiB */)
	if err != nil {
		return nil, fmt.Errorf("failed to buffer %s: %w", name, err)
	}
	image, err := checkpointimage.ReadMetadata(r)
	if err != nil {
		r.Close()
		return nil, fmt.Errorf("reading %s: %w", name, err)
	}
	if hashes {
		image.ReadHashesAsync(r, func() { r.Close() })
	} else {
		r.Close()
	}
	return image, nil
}

func (cm *containerManager) onRestoreFailed(err error) {
	if cm.restorer != nil {
		if gofer := cm.restorer.takeGofer(); gofer != nil {
			gofer.DecRef()
		}
	}
	cm.l.lifecycleCPUs.releaseForRestore()
	cm.l.mu.Lock()
	cm.l.state = restoreFailed
	cm.l.restoreErr = err
	cm.l.mu.Unlock()
	cm.l.restoreDone.Broadcast()
	cm.restorer = nil
}

// onRestoreDone completes a restore that succeeded, which saved s and which
// sum sums up.
func (cm *containerManager) onRestoreDone(s sentryapi.Savings, sum *summary.WaitRestore) {
	cm.l.mu.Lock()
	cm.l.state = restored
	cm.l.savings = s
	cm.l.restoreSummary = sum
	cm.l.mu.Unlock()
	cm.l.restoreDone.Broadcast()
	cm.restorer = nil
	cm.l.releaseStartupHeapWhenIdle()
}

func (cm *containerManager) RestoreSubcontainer(args *sentryapi.StartArgs, reply *sentryapi.RestoreReply) (retErr error) {
	log.Debugf("containerManager.RestoreSubcontainer, cid: %s, args: %+v", args.CID, args)
	cm.l.mu.Lock()
	state := cm.l.state
	cm.l.mu.Unlock()
	if state != restoringUnstarted {
		return fmt.Errorf("sandbox is not being restored, cannot restore subcontainer: state=%s", state)
	}
	defer func() {
		if retErr != nil {
			cm.onRestoreFailed(fmt.Errorf("RestoreSubcontainer failed: %w", retErr))
		}
	}()

	// Validate arguments.
	if args.Spec == nil {
		return errors.New("start arguments missing spec")
	}
	if args.Conf == nil {
		return errors.New("start arguments missing config")
	}
	if args.CID == "" {
		return errors.New("start argument missing container ID")
	}
	expectedFDs := 1 // At least one FD for the root filesystem.
	expectedFDs += args.NumGoferFilestoreFDs
	if args.IsDevIoFilePresent {
		expectedFDs++
	}
	if !args.Spec.Process.Terminal {
		expectedFDs += 3
	}
	if args.IsRootfsUpperTarFilePresent {
		return errors.New("rootfs upper tar file is not supported during restore")
	}
	if len(args.Files) < expectedFDs {
		return fmt.Errorf("restore arguments must contain at least %d FDs, but only got %d", expectedFDs, len(args.Files))
	}

	// All validation passed, logs the spec for debugging.
	specutils.LogSpecDebug(args.Spec, args.Conf.OCISeccomp)

	goferFiles := args.Files
	var stdios []*fd.FD
	if !args.Spec.Process.Terminal {
		// When not using a terminal, stdios come as the first 3 files in the
		// payload.
		var err error
		stdios, err = fd.NewFromFiles(goferFiles[:3])
		if err != nil {
			return fmt.Errorf("error dup'ing stdio files: %w", err)
		}
		goferFiles = goferFiles[3:]
	}

	var goferFilestoreFDs []*fd.FD
	for i := 0; i < args.NumGoferFilestoreFDs; i++ {
		overlayFilestoreFD, err := fd.NewFromFile(goferFiles[i])
		if err != nil {
			return fmt.Errorf("error dup'ing overlay filestore file: %w", err)
		}
		goferFilestoreFDs = append(goferFilestoreFDs, overlayFilestoreFD)
	}
	goferFiles = goferFiles[args.NumGoferFilestoreFDs:]

	var devGoferFD *fd.FD
	if args.IsDevIoFilePresent {
		var err error
		devGoferFD, err = fd.NewFromFile(goferFiles[0])
		if err != nil {
			return fmt.Errorf("error dup'ing dev gofer file: %w", err)
		}
		goferFiles = goferFiles[1:]
	}

	goferFDs, err := fd.NewFromFiles(goferFiles)
	if err != nil {
		return fmt.Errorf("error dup'ing gofer files: %w", err)
	}

	reply.KernelStarted, err = cm.restorer.restoreSubcontainer(args.Spec, args.Conf, cm.l, args.CID, stdios, goferFDs, goferFilestoreFDs, devGoferFD, args.GoferMountConfs)
	if err != nil {
		log.Debugf("containerManager.RestoreSubcontainer failed, cid: %s, args: %+v, err: %v", args.CID, args, err)
		return err
	}
	log.Debugf("Container restored, cid: %s", args.CID)
	return nil
}

// Pause pauses all tasks, blocking until they are stopped. It does nothing if
// they are paused already: pausing and resuming apply to the whole sandbox,
// and a sandbox is paused or not, however many of its containers were paused.
func (cm *containerManager) Pause(_, _ *struct{}) error {
	cm.pauseMu.Lock()
	defer cm.pauseMu.Unlock()
	if cm.paused {
		return nil
	}
	cm.l.k.Pause()
	cm.paused = true
	return nil
}

// pauseRestored pauses the restored kernel before it starts, so that its
// tasks start stopped, and leaves the post-restore work to Resume.
func (cm *containerManager) pauseRestored() {
	cm.pauseMu.Lock()
	defer cm.pauseMu.Unlock()
	cm.l.k.Pause()
	cm.paused = true
	cm.postRestorePending = true
}

// Resume resumes all tasks. It does nothing if they are not paused: pausing
// and resuming apply to the whole sandbox, and each container of a sandbox
// restored paused is resumed, the first of them resuming the sandbox.
func (cm *containerManager) Resume(args *sentryapi.ResumeArgs, _ *struct{}) error {
	if _, err := cm.resumableSandbox(); err != nil {
		return err
	}

	cm.pauseMu.Lock()
	defer cm.pauseMu.Unlock()
	if !cm.paused {
		return nil
	}
	cm.paused = false
	if cm.postRestorePending {
		// The application of a kernel restored paused runs from now on.
		cm.postRestorePending = false
		defer cm.l.stopIfKilled()
		cm.l.startWorkingSetRecording()
		cm.loadHold.HoldFor(cm.l.root.conf.RestoreBulkHold)
		cm.l.k.Unpause()
		reason := ""
		if args != nil {
			reason = args.SaveRestoreReason
		}
		return postRestoreResumed(cm.l.k, reason)
	}
	cm.l.k.Unpause()
	return control.PostResume(cm.l.k, nil)
}

// KillPaused sends SIGKILL to a container, as Signal does, and then resumes
// the sandbox if it is paused, so that the signal takes effect: a task handles
// a pending SIGKILL before it returns to the application, so the processes
// killed run nothing more.
//
// Every task of the sandbox is killed instead, so that nothing in the sandbox
// runs before it ends, if the container is the root container, whose exit
// ends the sandbox, or if the sandbox was restored paused and has not been
// resumed since: it has not started yet, and killing any of its containers
// abandons the restore. Its application runs nothing, not even the containers
// not killed, which would run before the node is ready for them (see
// RestoreOpts.Paused).
//
// The resume does no post-resume work: it runs the save/restore exec hook in
// the application, which is being killed. If the sandbox's other containers
// go on running, they do without it.
func (cm *containerManager) KillPaused(args *sentryapi.SignalArgs, _ *struct{}) error {
	log.Debugf("containerManager.KillPaused: cid: %s, mode: %v", args.CID, args.Mode)
	if args.Signo != int32(linux.SIGKILL) {
		return fmt.Errorf("KillPaused sends only SIGKILL, not signal %d", args.Signo)
	}
	sandboxID, err := cm.resumableSandbox()
	if err != nil {
		return err
	}
	defer cm.l.stopIfKilled()

	cm.pauseMu.Lock()
	defer cm.pauseMu.Unlock()
	if cm.postRestorePending || (args.CID == sandboxID && args.PID == 0) {
		// Validate the container as Signal does before killing everything.
		if _, err := cm.l.threadGroupFromID(execID{cid: args.CID}); err != nil {
			return err
		}
		cm.l.k.Kill(linux.WaitStatusTerminationSignal(linux.SIGKILL))
	} else if err := cm.l.signal(args.CID, args.PID, args.Signo, args.Mode); err != nil {
		return err
	}
	if !cm.paused {
		return nil
	}
	cm.l.k.Unpause()
	cm.paused = false
	cm.postRestorePending = false
	return nil
}

// FailLoad ends the loading of the pages of the sandbox's restore that goes on
// in the background as a failed read of its pages file ends it, for reason,
// which is logged: the pages not loaded yet are never loaded, so that a save of
// the sandbox, which would wait for them, fails ("previous async page loading
// failed") rather than wait, as one that waits already does at once; whether
// or not the pages file answers, as a store that is away does not. ended is
// how many loads it ended: none where the sandbox loads none.
func (cm *containerManager) FailLoad(reason *string, ended *int) error {
	log.Debugf("containerManager.FailLoad: %s", *reason)
	*ended = pgalloc.FailAsyncPageLoads(*reason)
	return nil
}

// RestoreContainers returns the names of the containers that the checkpoint
// that the sandbox was restored from holds, sorted: those that its restore
// brings back, which RestoreSubcontainer restores. It answers from the restore
// of the root container on, for the sandbox's life: a container whose name the
// checkpoint does not hold, created as the restore goes on or after it ended,
// is not the checkpoint's. It fails for a sandbox that was not restored from a
// checkpoint, or whose root container's restore has not read it yet.
func (cm *containerManager) RestoreContainers(_ *struct{}, names *[]string) error {
	log.Debugf("containerManager.RestoreContainers")
	cm.l.mu.Lock()
	defer cm.l.mu.Unlock()
	if cm.l.checkpointedContainers == nil {
		return fmt.Errorf("sandbox was not restored from a checkpoint, or has not read it yet: state=%s", cm.l.state)
	}
	*names = slices.Clone(cm.l.checkpointedContainers)
	return nil
}

// resumableSandbox returns the sandbox's ID, or an error if its kernel cannot
// be resumed: until all of its containers are restored, the kernel is the one
// that the restore replaces, which Restore paused.
func (cm *containerManager) resumableSandbox() (string, error) {
	cm.l.mu.Lock()
	defer cm.l.mu.Unlock()
	if cm.l.state == restoringUnstarted {
		return "", fmt.Errorf("cannot resume a sandbox before all of its containers are restored: state=%s", cm.l.state)
	}
	return cm.l.sandboxID, nil
}

// Wait waits for the init process in the given container.
func (cm *containerManager) Wait(cid *string, waitStatus *uint32) error {
	log.Debugf("containerManager.Wait, cid: %s", *cid)
	err := cm.l.waitContainer(*cid, waitStatus)
	log.Debugf("containerManager.Wait returned, cid: %s, waitStatus: %#x, err: %v", *cid, *waitStatus, err)
	return err
}

// WaitPID waits for the process with PID 'pid' in the sandbox.
func (cm *containerManager) WaitPID(args *sentryapi.WaitPIDArgs, waitStatus *uint32) error {
	log.Debugf("containerManager.Wait, cid: %s, pid: %d", args.CID, args.PID)
	err := cm.l.waitPID(kernel.ThreadID(args.PID), args.CID, waitStatus)
	log.Debugf("containerManager.Wait, cid: %s, pid: %d, waitStatus: %#x, err: %v", args.CID, args.PID, *waitStatus, err)
	return err
}

// WaitCheckpoint waits for the Kernel to have been successfully checkpointed.
func (cm *containerManager) WaitCheckpoint(*struct{}, *struct{}) error {
	log.Debugf("containerManager.WaitCheckpoint")
	err := cm.l.k.WaitForCheckpoint()
	log.Debugf("containerManager.WaitCheckpoint done, err = %v", err)
	return err
}

// WaitResume waits for the latest checkpoint resume work to finish.
// For a checkpoint taken while paused, Resume runs and reports deferred work.
func (cm *containerManager) WaitResume(*struct{}, *struct{}) error {
	log.Debugf("containerManager.WaitResume")
	err := cm.l.waitResume()
	log.Debugf("containerManager.WaitResume done, err = %v", err)
	return err
}

func (cm *containerManager) WaitRestore(opts *sentryapi.WaitRestoreOpts, reply *sentryapi.WaitRestoreReply) error {
	log.Debugf("containerManager.WaitRestore")
	err := cm.l.waitRestore()
	log.Debugf("containerManager.WaitRestore done, err = %v", err)
	if err == nil && opts.Summary {
		cm.l.mu.Lock()
		reply.Summary = cm.l.restoreSummary
		cm.l.mu.Unlock()
	}
	return err
}

// +checklocksexclude:cm.l.k.fsSaveMu
func (cm *containerManager) WaitFSCheckpoint(*struct{}, *struct{}) error {
	log.Debugf("containerManager.WaitFSCheckpoint")
	err := cm.l.k.WaitForFSSave()
	log.Debugf("containerManager.WaitFSCheckpoint done, err = %v", err)
	return err
}

func (cm *containerManager) WaitFSRestore(args *sentryapi.WaitFSRestoreArgs, _ *struct{}) error {
	log.Debugf("containerManager.WaitFSRestore")
	err := cm.l.fsRestore.wait(args.CID)
	log.Debugf("containerManager.WaitFSRestore done, err = %v", err)
	return err
}

// Signal sends a signal to one or more processes in a container. If args.PID
// is 0, then the container init process is used. Depending on the
// args.SignalDeliveryMode option, the signal may be sent directly to the
// indicated process, to all processes in the container, or to the foreground
// process group.
func (cm *containerManager) Signal(args *sentryapi.SignalArgs, _ *struct{}) error {
	log.Debugf("containerManager.Signal: cid: %s, PID: %d, signal: %d, mode: %v", args.CID, args.PID, args.Signo, args.Mode)
	return cm.l.signal(args.CID, args.PID, args.Signo, args.Mode)
}

// CreateTraceSession creates a new trace session.
func (cm *containerManager) CreateTraceSession(args *sentryapi.CreateTraceSessionArgs, _ *struct{}) error {
	log.Debugf("containerManager.CreateTraceSession: config: %+v", args.Config)
	if len(args.SinkIndexes) != len(args.Files) {
		return fmt.Errorf("got %d sink indexes for %d sink endpoints", len(args.SinkIndexes), len(args.Files))
	}
	for i, sinkFile := range args.Files {
		sinkIdx := args.SinkIndexes[i]
		if sinkIdx < 0 || sinkIdx >= len(args.Config.Sinks) {
			return fmt.Errorf("sink index %d of endpoint %d is out of range, session has %d sinks", sinkIdx, i, len(args.Config.Sinks))
		}
		fd, err := fd.NewFromFile(sinkFile)
		if err != nil {
			return err
		}
		args.Config.Sinks[sinkIdx].FD = fd
	}
	return seccheck.Create(&args.Config, args.Force)
}

// DeleteTraceSession deletes an existing trace session.
func (cm *containerManager) DeleteTraceSession(name *string, _ *struct{}) error {
	log.Debugf("containerManager.DeleteTraceSession: name: %q", *name)
	return seccheck.Delete(*name)
}

// ListTraceSessions lists trace sessions.
func (cm *containerManager) ListTraceSessions(_ *struct{}, out *[]seccheck.SessionConfig) error {
	log.Debugf("containerManager.ListTraceSessions")
	seccheck.List(out)
	return nil
}

// ProcfsDump dumps procfs state of the sandbox.
//
// Callers must not hold any thread-group leader's Task.mu in the sandbox.
// checklocks cannot name the leader mutexes in the slice returned by
// PIDNamespace.ThreadGroups.
func (cm *containerManager) ProcfsDump(_ *struct{}, out *[]procfs.ProcessProcfsDump) error {
	log.Debugf("containerManager.ProcfsDump")
	ts := cm.l.k.TaskSet()
	pidns := ts.Root
	tgs := pidns.ThreadGroups()
	*out = make([]procfs.ProcessProcfsDump, 0, len(tgs))
	for _, tg := range tgs {
		pid := pidns.IDOfThreadGroup(tg)
		procDump, err := dumpProcfs(tg.Leader(), pid, pidns)
		if err != nil {
			log.Warningf("skipping procfs dump for PID %s: %v", pid, err)
			continue
		}
		*out = append(*out, procDump)
	}
	return nil
}

// DrainDentryCache drains unused dentries without changing cache policy or
// pausing guest tasks.
func (cm *containerManager) DrainDentryCache(args *sentryapi.DrainDentryCacheArgs, _ *struct{}) error {
	if !path.IsAbs(args.Path) || strings.ContainsRune(args.Path, 0) || len(args.Path) >= linux.PATH_MAX {
		return fmt.Errorf("a valid absolute path shorter than PATH_MAX must be provided")
	}
	cm.l.mu.Lock()
	defer cm.l.mu.Unlock()
	ep, ok := cm.l.processes[execID{cid: args.ContainerID}]
	if !ok {
		return fmt.Errorf("container %q is deleted", args.ContainerID)
	}
	if ep.tg == nil {
		return fmt.Errorf("container %q isn't started", args.ContainerID)
	}
	t := ep.tg.Leader()
	if t == nil {
		return fmt.Errorf("container %q has no init process", args.ContainerID)
	}
	ctx := t.AsyncContext()
	root := t.FSContext().RootDirectory()
	if !root.Ok() {
		return fmt.Errorf("container %q init process has exited", args.ContainerID)
	}
	defer root.DecRef(ctx)
	pop := vfs.PathOperation{
		Root:               root,
		Start:              root,
		Path:               fspath.Parse(args.Path),
		FollowFinalSymlink: true,
	}
	return t.Kernel().VFS().DrainDentryCache(ctx, t.Credentials(), &pop)
}

const initTID kernel.ThreadID = 1

// Mount mounts a filesystem in a container.
func (cm *containerManager) Mount(args *sentryapi.MountArgs, _ *struct{}) error {
	log.Debugf("containerManager.Mount, cid: %s, args: %+v", args.ContainerID, args)

	var cu cleanup.Cleanup
	defer cu.Clean()

	cm.l.mu.Lock()
	defer cm.l.mu.Unlock()
	eid := execID{cid: args.ContainerID}
	ep, ok := cm.l.processes[eid]
	if !ok {
		return fmt.Errorf("container %v is deleted", args.ContainerID)
	}
	if ep.tg == nil {
		return fmt.Errorf("container %v isn't started", args.ContainerID)
	}

	t := ep.tg.PIDNamespace().TaskWithID(initTID)
	if t == nil {
		return fmt.Errorf("failed to find init process")
	}

	source := args.Source
	dest := path.Clean(args.Destination)
	fstype := args.FsType

	if dest[0] != '/' {
		return fmt.Errorf("absolute path must be provided for destination")
	}

	var opts vfs.MountOptions
	switch fstype {
	case erofs.Name:
		if len(args.FilePayload.Files) != 1 {
			return fmt.Errorf("exactly one image file must be provided")
		}

		imageFD, err := unix.Dup(int(args.FilePayload.Files[0].Fd()))
		if err != nil {
			return fmt.Errorf("failed to dup image FD: %v", err)
		}
		cu.Add(func() { unix.Close(imageFD) })

		opts = vfs.MountOptions{
			ReadOnly: true,
			GetFilesystemOptions: vfs.GetFilesystemOptions{
				InternalMount: true,
				Data:          fmt.Sprintf("ifd=%d", imageFD),
			},
		}

	default:
		return fmt.Errorf("unsupported filesystem type: %v", fstype)
	}

	ctx := t.Kernel().SupervisorContext()
	root := t.FSContext().RootDirectory()
	defer root.DecRef(ctx)

	pop := vfs.PathOperation{
		Root:  root,
		Start: root,
		Path:  fspath.Parse(dest),
	}

	// EROFS consumes the image FD even if mounting fails.
	cu.Release()
	if _, err := t.Kernel().VFS().MountAt(ctx, t.Credentials(), source, &pop, fstype, &opts); err != nil {
		return err
	}
	log.Infof("Mounted %q to %q type: %s, internal-options: %q, in container %q", source, dest, fstype, opts.GetFilesystemOptions.Data, args.ContainerID)
	return nil
}

// ContainerRuntimeState returns the runtime state of a container.
func (cm *containerManager) ContainerRuntimeState(cid *string, state *sentryapi.ContainerRuntimeState) error {
	log.Debugf("containerManager.ContainerRuntimeState: cid: %s", *cid)
	*state = cm.l.containerRuntimeState(*cid)
	return nil
}

// FSSave collects a filesystem checkpoint.
//
// +checklocksexclude:cm.l.k.fsSaveMu
func (cm *containerManager) FSSave(args *sentryapi.FSSaveArgs, _ *struct{}) error {
	log.Debugf("containerManager.FSSave")
	kopts, err := convertToKernelFSSaveOpts(args)
	if err != nil {
		cm.l.k.SignalAllFSSaveWaiters(err)
		return err
	}
	defer cm.l.stopIfKilled()
	return cm.l.k.FSSave(cm.l.k.SupervisorContext(), &kopts)
}

// GetSavings returns the savings for restored sandboxes.
func (cm *containerManager) GetSavings(_ *struct{}, s *sentryapi.Savings) error {
	log.Debugf("containerManager.GetSavings")
	cm.l.mu.Lock()
	*s = cm.l.savings
	cm.l.mu.Unlock()
	return nil
}

// SetNetworkArgs sets the network arguments. It configures host sockets
// (packet fanout groups) before seccomp is installed, but does not create
// the netstack links and routes.
func (cm *containerManager) SetNetworkArgs(args *sentryapi.CreateLinksAndRoutesArgs, _ *struct{}) error {
	log.Debugf("containerManager.SetNetworkArgs")
	if args == nil {
		return fmt.Errorf("cannot set nil networkArgs")
	}

	cm.l.mu.Lock()
	state := cm.l.state
	cm.l.mu.Unlock()
	if state == started || state == restored || state == restoringStarted {
		log.Warningf("SetNetworkArgs called after sandbox started (state=%s), ignoring", state)
		return nil
	}

	// Create a new CreateLinksAndRoutesArgs variable to store in the loader
	// as the FDs associated with the original argument passed to this urpc
	// will be closed when it returns.
	networkArgs := *args
	dupedFDs, err := fd.NewFromFiles(args.FilePayload.Files)
	if err != nil {
		return fmt.Errorf("failed to dup network FDs: %w", err)
	}
	c := cleanup.Make(func() {
		for _, f := range dupedFDs {
			_ = f.Close()
		}
	})
	defer c.Clean()

	// Configure FDs before seccomp is installed.
	fdIdx := 0
	for i := range networkArgs.FDBasedLinks {
		link := &networkArgs.FDBasedLinks[i]
		link.IsPacket = make([]bool, link.NumChannels)

		fid := int32(-1)
		for ch := 0; ch < link.NumChannels; ch++ {
			if fdIdx >= len(dupedFDs) {
				return fmt.Errorf("insufficient FDs provided for link %q", link.Name)
			}
			f := dupedFDs[fdIdx]
			fdIdx++
			isSocket, err := fdbased.IsSocketFD(f.FD())
			if err != nil {
				return err
			}

			isPacket, err := fdbased.IsPacketSocket(f.FD(), isSocket)
			if err != nil {
				return err
			}
			link.IsPacket[ch] = isPacket

			if isPacket {
				if fid < 0 {
					fid, err = fdbased.CreatePacketFanoutGroup(f.FD())
				} else {
					err = fdbased.JoinPacketFanoutGroup(f.FD(), fid)
				}
				if err != nil {
					return fmt.Errorf("pre-configuring PACKET_FANOUT failed for link %q: %w", link.Name, err)
				}
			}
		}
		if networkArgs.PCAP {
			// Skip PCAP fd.
			fdIdx++
		}
		link.PreConfigured = true
	}

	// Release the duplicated FDs back to os.File objects and store them in the copy.
	networkArgs.FilePayload.Files = fd.ReleaseToFiles(dupedFDs, "network-fd")
	c.Release()

	cm.l.mu.Lock()
	cm.l.networkArgs = &networkArgs
	cm.l.mu.Unlock()
	return nil
}

// GetNetworkConfig returns the network interfaces and routes.
func (cm *containerManager) GetNetworkConfig(_ *struct{}, networkArgs *sentryapi.CreateLinksAndRoutesArgs) error {
	log.Debugf("containerManager.GetNetworkConfig")
	cm.l.mu.Lock()
	if cm.l.networkArgs != nil {
		*networkArgs = *cm.l.networkArgs
	}
	cm.l.mu.Unlock()

	if networkArgs == nil {
		log.Debugf("networks args is nil")
	}
	return nil
}
