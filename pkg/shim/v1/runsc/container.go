// Copyright 2026 The gVisor Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package runsc

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/BurntSushi/toml"
	cgroups "github.com/containerd/cgroups/v3"
	cgroupsstats "github.com/containerd/cgroups/v3/cgroup1/stats"
	cgroupsv2stats "github.com/containerd/cgroups/v3/cgroup2/stats"
	"github.com/containerd/console"
	task "github.com/containerd/containerd/api/runtime/task/v3"
	types "github.com/containerd/containerd/api/types"
	"github.com/containerd/containerd/v2/core/mount"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/containerd/v2/pkg/stdio"
	"github.com/containerd/errdefs"
	errgrpc "github.com/containerd/errdefs/pkg/errgrpc"
	runc "github.com/containerd/go-runc"
	"github.com/containerd/log"
	typeurl "github.com/containerd/typeurl/v2"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/anypb"
	"gvisor.dev/gvisor/pkg/cleanup"
	"gvisor.dev/gvisor/pkg/shim/v1/extension"
	"gvisor.dev/gvisor/pkg/shim/v1/proc"
	"gvisor.dev/gvisor/pkg/shim/v1/runsccmd"
	"gvisor.dev/gvisor/pkg/shim/v1/runtimeoptions"
)

// CgroupMode is the cgroups mode that is being used by the container.
// Accepts values from the containerd cgroups package.
// Legacy for cgroups v1 and Unified for cgroups v2.
type CgroupMode int

// Container for operating on a runsc container and its processes
type Container struct {
	mu sync.Mutex

	// ID of the container
	ID string

	// Bundle path
	Bundle string

	// task is the main process that is running the container, unless the
	// container is absent from the checkpoint it was created from.
	task *proc.Init

	// absent is the main process of a container absent from the checkpoint it
	// was created from, which runs nothing; task is nil then.
	absent *absentProcess

	// processes maps ExecId to processes running through exec.
	//
	// +checklocks:mu
	processes map[string]extension.Process

	// cgroup is the cgroups mode that is being used by the container.
	cgroup CgroupMode

	// restoreConf makes Start restore the init process instead of starting it.
	// It is nil unless the container was created from a checkpoint.
	//
	// +checklocks:mu
	restoreConf *extension.RestoreConfig

	// standby is non-nil while the container is a standby's that no restore
	// has been made into yet (standby.go): Start reports it started, but runsc
	// keeps it created. It holds the restore options of the container's
	// runsc options, which a restore into it takes.
	//
	// +checklocks:mu
	standby *extension.RestoreConfig

	// standbySandbox is the process of the container's sandbox where the
	// container was created as a standby's, which the standby watches and
	// kills it through; nil otherwise.
	standbySandbox *standbySandbox

	// logPath is the shim log file of the container, or empty if there is
	// none. See shimLog.
	logPath string

	// releaseLogOnce releases logPath once, when the container is deleted.
	releaseLogOnce sync.Once
}

// shimLog is the output of the shim's logger once a container with a shim log
// file (log_path) is created. With shim grouping, one shim serves every
// container of a pod, so shimLog writes to the logger's original output and to
// the log file of every container the shim serves, from the creation of the
// container to its deletion. See shimLogWriter.release for the last one.
var shimLog shimLogWriter

// installShimLog makes shimLog the output of the shim's logger.
var installShimLog = sync.OnceFunc(func() {
	std := logrus.StandardLogger()
	shimLog.base = std.Out
	std.SetOutput(&shimLog)
})

// shimLogFile is a log file opened by shimLogWriter.
type shimLogFile struct {
	f *os.File
	// refs is the number of containers that use the file. Containers share a
	// file when log_path does not contain the container ID.
	refs int
	// retained is set when no container uses the file anymore but it is kept
	// open because it is the last log file. See release.
	retained bool
}

// shimLogWriter writes to base and to a set of log files.
type shimLogWriter struct {
	// base is the output of the shim's logger before shimLog replaced it. It
	// is set once, by installShimLog, before shimLog is used.
	base io.Writer

	mu sync.Mutex

	// files maps the path of each open log file to the file.
	//
	// +checklocks:mu
	files map[string]*shimLogFile
}

// add opens the log file at path, unless it is open already, and writes the
// log to it until release is called for path as many times as add.
//
// +checklocksexclude:w.mu
func (w *shimLogWriter) add(path string) error {
	path = filepath.Clean(path)
	w.mu.Lock()
	defer w.mu.Unlock()
	if lf, ok := w.files[path]; ok {
		lf.refs++
		lf.retained = false
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0777); err != nil {
		return fmt.Errorf("failed to create log dir: %w", err)
	}
	// Append rather than truncate: containers whose log_path does not contain
	// the container ID share a file, which may be opened again after an
	// earlier container that used it was deleted.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		return fmt.Errorf("failed to create log file: %w", err)
	}
	// A file kept open only because it was the last one is not needed
	// anymore now that there is another.
	for p, lf := range w.files {
		if lf.retained {
			w.closeLocked(p, lf)
		}
	}
	if w.files == nil {
		w.files = make(map[string]*shimLogFile)
	}
	w.files[path] = &shimLogFile{f: f, refs: 1}
	return nil
}

// release undoes one add for path, and stops writing to and closes the log
// file once no container uses it anymore.
//
// The last open log file is kept open until another one is added, or until
// the shim exits. A shim keeps logging after its last container is deleted,
// as it shuts down, and those messages belong in that container's file. This
// also means that without grouping, where a shim serves a single container,
// its log file stays open for the life of the shim.
//
// +checklocksexclude:w.mu
func (w *shimLogWriter) release(path string) {
	path = filepath.Clean(path)
	w.mu.Lock()
	defer w.mu.Unlock()
	lf, ok := w.files[path]
	if !ok || lf.refs == 0 {
		return
	}
	if lf.refs--; lf.refs > 0 {
		return
	}
	if len(w.files) == 1 {
		lf.retained = true
		return
	}
	w.closeLocked(path, lf)
}

// closeLocked stops writing to the log file at path and closes it.
//
// +checklocks:w.mu
func (w *shimLogWriter) closeLocked(path string, lf *shimLogFile) {
	delete(w.files, path)
	if err := lf.f.Close(); err != nil {
		fmt.Fprintf(w.base, "failed to close shim log file %q: %v\n", path, err)
	}
}

// Write implements io.Writer. It writes p to every output, even when some of
// them fail, unlike io.MultiWriter. It returns the error of base, if any, or
// else the first error of a log file.
//
// +checklocksexclude:w.mu
func (w *shimLogWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var fileErr error
	for path, lf := range w.files {
		if _, err := lf.f.Write(p); err != nil && fileErr == nil {
			fileErr = fmt.Errorf("write shim log file %q: %w", path, err)
		}
	}
	n, err := w.base.Write(p)
	if err != nil {
		return n, err
	}
	return n, fileErr
}

// ContainerConfig contains configuration for creating a container.
type ContainerConfig struct {
	ID                 string
	Bundle             string
	Rootfs             []*types.Mount
	Options            *anypb.Any
	Terminal           bool
	Stdin              string
	Stdout             string
	Stderr             string
	FSRestoreImagePath string
	FSRestoreDirect    bool

	// RestoreImagePath is the checkpoint the container is restored from. Setting
	// it makes Start restore the init process rather than start it.
	//
	// Set it on every container of the sandbox being restored. runsc reads the
	// image only for the root container, whose restore brings back the whole
	// sandbox; on the others it only selects restore over start.
	//
	// runsc pairs a container with its state in the image by the name
	// annotation on the container's spec. Containers whose spec carries no name
	// are matched by creation order instead, so an unnamed set must be restored
	// in the order it was created. A named container that the image does not
	// hold runs nothing: it exits with status 0 once started (absentProcess).
	RestoreImagePath string

	// RestoreDirect and RestoreBackground restore with --direct and
	// --background, in addition to the containers whose options ask for them.
	RestoreDirect     bool
	RestoreBackground bool

	// RestoreLayerPaths are directories in which runsc looks for the layers
	// of the image at RestoreImagePath (--layer-path), such as the parent of
	// an incremental checkpoint.
	RestoreLayerPaths []string

	// RestorePaused restores with --paused: the container is paused once
	// restored, until resumed. Set it on every container of the sandbox
	// being restored, as RestoreImagePath.
	RestorePaused bool

	// Standby makes the container a standby's: created, and reported started,
	// but running nothing until a checkpoint is restored into its sandbox
	// (standby.go). Set it on every container of the sandbox, without
	// RestoreImagePath.
	Standby bool
}

// NewContainer returns a new runsc container
func NewContainer(ctx context.Context, platform stdio.Platform, conf *ContainerConfig) (*Container, error) {
	ns, err := namespaces.NamespaceRequired(ctx)
	if err != nil {
		return nil, fmt.Errorf("create namespace: %w", err)
	}
	var opts Options
	if conf.Options != nil {
		runtimeOptions := &runtimeoptions.Options{}
		if err := typeurl.UnmarshalTo(conf.Options, runtimeOptions); err != nil {
			return nil, fmt.Errorf("unmarshal runtime options: %w", err)
		}

		path := runtimeOptions.GetConfigPath()
		if path != "" {
			// Read runsc options from the config file.
			if _, err = toml.DecodeFile(path, &opts); err != nil {
				return nil, fmt.Errorf("decode config file %q: %w", path, err)
			}
		}
	}

	// Fail here rather than at Start, which would leave a booted sandbox behind
	// for a restore that was never going to work.
	if conf.RestoreImagePath != "" {
		fi, err := os.Stat(conf.RestoreImagePath)
		if err != nil {
			return nil, fmt.Errorf("checkpoint %q: %w", conf.RestoreImagePath, err)
		}
		if !fi.IsDir() {
			return nil, fmt.Errorf("checkpoint %q: not a directory", conf.RestoreImagePath)
		}
	}

	if len(opts.LogLevel) != 0 {
		lvl, err := logrus.ParseLevel(opts.LogLevel)
		if err != nil {
			return nil, err
		}
		logrus.SetLevel(lvl)
	}
	var logPath string
	if len(opts.LogPath) != 0 {
		logPath = runsccmd.FormatShimLogPath(opts.LogPath, conf.ID)
		// Install shimLog before using it, so that its base is set.
		installShimLog()
		if err := shimLog.add(logPath); err != nil {
			return nil, err
		}

		log.L.Debugf("Create runsc container")
		log.L.Debugf("***************************")
		log.L.Debugf("Args: %s", os.Args)
		log.L.Debugf("PID: %d", os.Getpid())
		log.L.Debugf("ID: %s", conf.ID)
		log.L.Debugf("Options: %+v", opts)
		log.L.Debugf("Bundle: %s", conf.Bundle)
		log.L.Debugf("Terminal: %t", conf.Terminal)
		log.L.Debugf("stdin: %s", conf.Stdin)
		log.L.Debugf("stdout: %s", conf.Stdout)
		log.L.Debugf("stderr: %s", conf.Stderr)
		log.L.Debugf("***************************")
		if log.L.Logger.IsLevelEnabled(logrus.DebugLevel) {
			setDebugSigHandler()
		}
	}
	// Stop logging to the container's log file if it is not created.
	logCleanup := cleanup.Make(func() {
		if logPath != "" {
			shimLog.release(logPath)
		}
	})
	defer logCleanup.Clean()

	// Save state before any action is taken to ensure Cleanup() will have all
	// the information it needs to undo the operations.
	st := State{
		Rootfs:  filepath.Join(conf.Bundle, "rootfs"),
		Options: opts,
	}
	if err := st.Save(conf.Bundle); err != nil {
		return nil, err
	}

	if err := os.Mkdir(st.Rootfs, 0711); err != nil && !os.IsExist(err) {
		return nil, err
	}

	if conf.RestoreImagePath != "" {
		held, err := checkpointHolds(ctx, conf.Bundle, ns, &opts)
		if err != nil {
			return nil, err
		}
		if !held {
			log.L.Infof("Container %s is not in checkpoint %q, and runs nothing", conf.ID, conf.RestoreImagePath)
			logCleanup.Release()
			return &Container{
				ID:     conf.ID,
				Bundle: conf.Bundle,
				absent: newAbsentProcess(conf.ID, stdio.Stdio{
					Stdin:    conf.Stdin,
					Stdout:   conf.Stdout,
					Stderr:   conf.Stderr,
					Terminal: conf.Terminal,
				}),
				processes: make(map[string]extension.Process),
				logPath:   logPath,
			}, nil
		}
	}

	// Convert from types.Mount to proc.Mount.
	var mounts []proc.Mount
	for _, m := range conf.Rootfs {
		mounts = append(mounts, proc.Mount{
			Type:    m.Type,
			Source:  m.Source,
			Target:  m.Target,
			Options: m.Options,
		})
	}

	// Cleans up all mounts in case of failure.
	cu := cleanup.Make(func() {
		if err := mount.UnmountAll(st.Rootfs, 0); err != nil {
			log.L.Warningf("failed to cleanup rootfs mount: %v", err)
		}
	})

	defer cu.Clean()
	for _, rm := range mounts {
		m := &mount.Mount{
			Type:    rm.Type,
			Source:  rm.Source,
			Options: rm.Options,
		}
		if err := m.Mount(st.Rootfs); err != nil {
			return nil, fmt.Errorf("failed to mount rootfs component %v: %w", m, err)
		}
	}

	config := &proc.CreateConfig{
		ID:                 conf.ID,
		Bundle:             conf.Bundle,
		Runtime:            opts.BinaryName,
		Rootfs:             mounts,
		Terminal:           conf.Terminal,
		Stdin:              conf.Stdin,
		Stdout:             conf.Stdout,
		Stderr:             conf.Stderr,
		FSRestoreImagePath: conf.FSRestoreImagePath,
		FSRestoreDirect:    conf.FSRestoreDirect,
	}

	process, err := newInit(filepath.Join(conf.Bundle, "work"), ns, platform, config, &opts, st.Rootfs)
	if err != nil {
		return nil, err
	}
	if err := process.Create(ctx, config); err != nil {
		return nil, err
	}
	var sandbox *standbySandbox
	if conf.Standby {
		// Pinned as soon as runsc create named its PID, so that the PID cannot
		// have gone to another process in between unless it exited already.
		if sandbox, err = openStandbySandbox(process.Pid()); err != nil {
			return nil, err
		}
	}
	// Set up cgroup mode.
	cgroupMode := CgroupMode(cgroups.Legacy)
	if opts.RunscConfig["systemd-cgroup"] == "true" {
		cgroupMode = CgroupMode(cgroups.Unified)
	}

	// Success
	cu.Release()
	var restoreConf *extension.RestoreConfig
	if conf.RestoreImagePath != "" {
		restoreConf = &extension.RestoreConfig{
			ImagePath:  conf.RestoreImagePath,
			Direct:     opts.RestoreDirect || conf.RestoreDirect,
			Background: opts.RestoreBackground || conf.RestoreBackground,
			LayerPaths: conf.RestoreLayerPaths,
			Paused:     conf.RestorePaused,
		}
	}
	var standby *extension.RestoreConfig
	if conf.Standby {
		standby = &extension.RestoreConfig{
			Direct:     opts.RestoreDirect,
			Background: opts.RestoreBackground,
		}
	}
	logCleanup.Release()
	c := Container{
		ID:             conf.ID,
		Bundle:         conf.Bundle,
		task:           process,
		cgroup:         cgroupMode,
		processes:      make(map[string]extension.Process),
		restoreConf:    restoreConf,
		standby:        standby,
		standbySandbox: sandbox,
		logPath:        logPath,
	}
	return &c, nil
}

// Pid of the main process of a container
func (c *Container) Pid() int {
	return c.init().Pid()
}

// init returns the main process of the container.
func (c *Container) init() extension.Process {
	if c.absent != nil {
		return c.absent
	}
	return c.task
}

// runscInit returns the main process of the container that runsc runs.
func (c *Container) runscInit() (*proc.Init, error) {
	if c.absent != nil {
		return nil, fmt.Errorf("container %s is not in the checkpoint it was created from, and runs nothing: %w", c.ID, errdefs.ErrFailedPrecondition)
	}
	if c.task == nil {
		return nil, fmt.Errorf("container must be created: %w", errdefs.ErrFailedPrecondition)
	}
	return c.task, nil
}

// All processes in the container.
func (c *Container) All() []extension.Process {
	c.mu.Lock()
	defer c.mu.Unlock()

	o := make([]extension.Process, 0, len(c.processes)+1)
	for _, p := range c.processes {
		o = append(o, p)
	}
	if c.task != nil || c.absent != nil {
		o = append(o, c.init())
	}
	return o
}

// Process returns the process by id.
// If id is empty, return the init process.
func (c *Container) Process(id string) (extension.Process, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if id == "" {
		if c.task == nil && c.absent == nil {
			return nil, fmt.Errorf("container must be created: %w", errdefs.ErrFailedPrecondition)
		}
		return c.init(), nil
	}
	p, ok := c.processes[id]
	if !ok {
		return nil, fmt.Errorf("process does not exist %s: %w", id, errdefs.ErrNotFound)
	}
	return p, nil
}

// ProcessAdd adds a process to the container.
func (c *Container) ProcessAdd(p extension.Process) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.processes[p.ID()] = p
}

// ProcessRemove removes the process by id from the container.
func (c *Container) ProcessRemove(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.processes, id)
}

// Start a container process.
func (c *Container) Start(ctx context.Context, r *task.StartRequest) (extension.Process, error) {
	// A standby's container runs nothing until a restore is made into it.
	if r.ExecID == "" && c.isStandby() {
		return c.init(), nil
	}
	// An exec starts normally even in a restored container.
	if restoreConf := c.restoreConfig(); restoreConf != nil && r.ExecID == "" {
		p, err := c.Restore(ctx, &extension.RestoreRequest{Start: r, Conf: *restoreConf})
		if err != nil {
			return nil, err
		}
		// The init process is back; anything started after it starts normally.
		c.clearRestoreConfig()
		return p, nil
	}
	p, err := c.Process(r.ExecID)
	if err != nil {
		return nil, err
	}
	if err := p.Start(ctx); err != nil {
		return nil, err
	}
	return p, nil
}

// restoreConfig returns the config Start restores from, or nil if there is
// nothing to restore: the container was not created from a checkpoint, or its
// restore already succeeded.
func (c *Container) restoreConfig() *extension.RestoreConfig {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.restoreConf
}

// isStandby returns true if the container is a standby's that no restore has
// been made into yet.
func (c *Container) isStandby() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.standby != nil
}

// takeStandby returns the restore options of a standby's container, and makes
// it a standby's no more, so that at most one restore is made into it; nil if
// it is not a standby's, or no more.
func (c *Container) takeStandby() *extension.RestoreConfig {
	c.mu.Lock()
	defer c.mu.Unlock()
	conf := c.standby
	c.standby = nil
	return conf
}

// clearRestoreConfig drops the config, so that a restore happens at most once.
func (c *Container) clearRestoreConfig() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.restoreConf = nil
}

// Delete the container or a process by id
func (c *Container) Delete(ctx context.Context, r *task.DeleteRequest) (extension.Process, error) {
	p, err := c.Process(r.ExecID)
	if err != nil {
		return nil, err
	}
	if err := p.Delete(ctx); err != nil {
		return nil, err
	}
	// When ExecID is empty, it removes the init task in the container.
	if r.ExecID != "" {
		c.ProcessRemove(r.ExecID)
	} else {
		c.releaseLog()
	}
	return p, nil
}

// releaseLog stops writing the shim's log to the container's log file. With
// shim grouping, the shim outlives the containers of the pod that are deleted
// before the last one.
func (c *Container) releaseLog() {
	if c.logPath == "" {
		return
	}
	c.releaseLogOnce.Do(func() { shimLog.release(c.logPath) })
}

// Exec starts an additional process in the container.
func (c *Container) Exec(ctx context.Context, r *task.ExecProcessRequest) (extension.Process, error) {
	if c.task == nil {
		return nil, fmt.Errorf("container must be created")
	}
	p, err := c.task.Exec(ctx, c.Bundle, &proc.ExecConfig{
		ID:       r.ExecID,
		Terminal: r.Terminal,
		Stdin:    r.Stdin,
		Stdout:   r.Stdout,
		Stderr:   r.Stderr,
		Spec:     r.Spec,
	})
	if err != nil {
		return nil, err
	}
	c.ProcessAdd(p)
	return p, nil
}

// ResizePty of a process
func (c *Container) ResizePty(ctx context.Context, r *task.ResizePtyRequest) error {
	p, err := c.Process(r.ExecID)
	if err != nil {
		return err
	}
	ws := console.WinSize{
		Width:  uint16(r.Width),
		Height: uint16(r.Height),
	}
	return p.Resize(ws)
}

// Pause the container.
func (c *Container) Pause(ctx context.Context, r *task.PauseRequest) error {
	if c.task == nil {
		log.L.Debugf("Pause error, id: %s: container not created", r.ID)
		return fmt.Errorf("container must be created")
	}
	return c.task.RuntimeCall(ctx, func(ctx context.Context, runtime *runsccmd.Runsc) error {
		return runtime.Pause(ctx, r.ID)
	})
}

// Resume the container.
func (c *Container) Resume(ctx context.Context, r *task.ResumeRequest) error {
	if c.task == nil {
		log.L.Debugf("Resume error, id: %s: container not created", r.ID)
		return fmt.Errorf("container must be created")
	}
	return c.task.RuntimeCall(ctx, func(ctx context.Context, runtime *runsccmd.Runsc) error {
		return runtime.Resume(ctx, r.ID)
	})
}

// Kill a process with the provided signal
func (c *Container) Kill(ctx context.Context, r *task.KillRequest) error {
	p, err := c.Process(r.ExecID)
	if err != nil {
		log.L.Debugf("Kill failed: %v", err)
		return err
	}
	return p.Kill(ctx, r.Signal, r.All)
}

// CloseIO of a process.
func (c *Container) CloseIO(ctx context.Context, r *task.CloseIORequest) error {
	p, err := c.Process(r.ExecID)
	if err != nil {
		return err
	}
	if stdin := p.Stdin(); stdin != nil {
		if err := stdin.Close(); err != nil {
			return fmt.Errorf("close stdin: %w", err)
		}
	}
	return nil
}

// Update applies cgroup resource limits for the init task.
func (c *Container) Update(ctx context.Context, r *task.UpdateTaskRequest) error {
	if r.Resources == nil {
		return fmt.Errorf("resources are required: %w", errdefs.ErrInvalidArgument)
	}
	p, err := c.runscInit()
	if err != nil {
		return err
	}
	return p.Update(ctx, r.Resources)
}

// Restore a process in the container.
func (c *Container) Restore(ctx context.Context, r *extension.RestoreRequest) (extension.Process, error) {
	p, err := c.Process(r.Start.ExecID)
	if err != nil {
		return nil, err
	}
	if err := p.Restore(ctx, &r.Conf); err != nil {
		return nil, err
	}
	// TODO: Set the cgroup and oom notifications on restore.
	return p, nil
}

// CheckpointSandbox checkpoints the sandbox.
func (c *Container) CheckpointSandbox(ctx context.Context, opts *runsccmd.CheckpointOpts) error {
	p, err := c.runscInit()
	if err != nil {
		return err
	}
	return p.CheckpointSandbox(ctx, opts)
}

// Stats returns the stats for the container.
func (c *Container) Stats(ctx context.Context) (*task.StatsResponse, error) {
	p, err := c.runscInit()
	if err != nil {
		return nil, errgrpc.ToGRPC(err)
	}
	stats, err := p.Stats(ctx, c.ID)
	if err != nil {
		log.L.Debugf("Stats error, id: %s: %v", c.ID, err)
		return nil, err
	}
	switch c.cgroup {
	case CgroupMode(cgroups.Legacy):
		return c.getV1Stats(stats)
	case CgroupMode(cgroups.Unified):
		return c.getV2Stats(stats)
	default:
		return nil, errdefs.ErrInvalidArgument
	}
}

func (c *Container) getV1Stats(stats *runc.Stats) (*task.StatsResponse, error) {
	metrics := &cgroupsstats.Metrics{
		CPU: &cgroupsstats.CPUStat{
			Usage: &cgroupsstats.CPUUsage{
				Total:  stats.Cpu.Usage.Total,
				Kernel: stats.Cpu.Usage.Kernel,
				User:   stats.Cpu.Usage.User,
				PerCPU: stats.Cpu.Usage.Percpu,
			},
			Throttling: &cgroupsstats.Throttle{
				Periods:          stats.Cpu.Throttling.Periods,
				ThrottledPeriods: stats.Cpu.Throttling.ThrottledPeriods,
				ThrottledTime:    stats.Cpu.Throttling.ThrottledTime,
			},
		},
		Memory: &cgroupsstats.MemoryStat{
			Cache: stats.Memory.Cache,
			Usage: &cgroupsstats.MemoryEntry{
				Limit:   stats.Memory.Usage.Limit,
				Usage:   stats.Memory.Usage.Usage,
				Max:     stats.Memory.Usage.Max,
				Failcnt: stats.Memory.Usage.Failcnt,
			},
			Swap: &cgroupsstats.MemoryEntry{
				Limit:   stats.Memory.Swap.Limit,
				Usage:   stats.Memory.Swap.Usage,
				Max:     stats.Memory.Swap.Max,
				Failcnt: stats.Memory.Swap.Failcnt,
			},
			Kernel: &cgroupsstats.MemoryEntry{
				Limit:   stats.Memory.Kernel.Limit,
				Usage:   stats.Memory.Kernel.Usage,
				Max:     stats.Memory.Kernel.Max,
				Failcnt: stats.Memory.Kernel.Failcnt,
			},
			KernelTCP: &cgroupsstats.MemoryEntry{
				Limit:   stats.Memory.KernelTCP.Limit,
				Usage:   stats.Memory.KernelTCP.Usage,
				Max:     stats.Memory.KernelTCP.Max,
				Failcnt: stats.Memory.KernelTCP.Failcnt,
			},
		},
		Pids: &cgroupsstats.PidsStat{
			Current: stats.Pids.Current,
			Limit:   stats.Pids.Limit,
		},
	}
	data, err := typeurl.MarshalAnyToProto(metrics)
	if err != nil {
		log.L.Debugf("Stats error v1, id: %s: %v", c.ID, err)
		return nil, err
	}
	return &task.StatsResponse{
		Stats: data,
	}, nil
}

func (c *Container) getV2Stats(stats *runc.Stats) (*task.StatsResponse, error) {
	metrics := &cgroupsv2stats.Metrics{
		// The CGroup V2 stats are in microseconds instead of nanoseconds so divide by 1000
		CPU: &cgroupsv2stats.CPUStat{
			UsageUsec:     stats.Cpu.Usage.Total / 1000,
			UserUsec:      stats.Cpu.Usage.User / 1000,
			SystemUsec:    stats.Cpu.Usage.Kernel / 1000,
			NrPeriods:     stats.Cpu.Throttling.Periods,
			NrThrottled:   stats.Cpu.Throttling.ThrottledPeriods,
			ThrottledUsec: stats.Cpu.Throttling.ThrottledTime / 1000,
		},
		Memory: &cgroupsv2stats.MemoryStat{
			Usage:      stats.Memory.Usage.Usage,
			UsageLimit: stats.Memory.Usage.Limit,
			SwapUsage:  stats.Memory.Swap.Usage,
			SwapLimit:  stats.Memory.Swap.Limit,
			Slab:       stats.Memory.Kernel.Usage,
			File:       stats.Memory.Cache,
		},
		Pids: &cgroupsv2stats.PidsStat{
			Current: stats.Pids.Current,
			Limit:   stats.Pids.Limit,
		},
	}
	data, err := typeurl.MarshalAnyToProto(metrics)
	if err != nil {
		log.L.Debugf("Stats error v2, id: %s: %v", c.ID, err)
		return nil, err
	}
	return &task.StatsResponse{
		Stats: data,
	}, nil
}
