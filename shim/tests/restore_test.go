// Copyright 2026 The gVisor Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package shim_test

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	task "github.com/containerd/containerd/api/runtime/task/v3"
	runctypes "github.com/containerd/containerd/api/types/runc/options"
	tasktype "github.com/containerd/containerd/api/types/task"
	typeurl "github.com/containerd/typeurl/v2"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointfiles"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
	pb "gvisor.dev/gvisor/pkg/shim/v1/taskserver/task_server_go_proto"
	"gvisor.dev/gvisor/pkg/test/testutil"
	"gvisor.dev/gvisor/runsc/checkpointgofer/s3/s3test"
	"gvisor.dev/gvisor/runsc/specutils"
	"gvisor.dev/gvisor/shim/shimutils"
)

// TestRestoreSandbox verifies the checkpoint/restore round trip over the task
// service: a create carrying a checkpoint path followed by a start brings the
// container back where it left off, rather than starting a fresh one.
//
// Restore is driven one container at a time, root container first. The root
// call restores the whole sandbox from the image; the rest reattach each
// container's gofer and stdio to processes that are already back.
func TestRestoreSandbox(t *testing.T) {
	for _, tc := range []struct {
		name string
		// subcontainers is the number of application containers to run in the
		// sandbox alongside its root container.
		subcontainers int
		// named annotates every spec with a container name, the key runsc
		// matches a container to the image by. Without it runsc falls back to
		// creation order, so both paths are worth covering.
		named bool
		// taskCheckpoint checkpoints through the containerd task service's
		// Checkpoint, rather than gVisor's own.
		taskCheckpoint bool
		// annotations restores from the restore annotations on the
		// containers' specs, rather than from CreateTaskRequest.checkpoint.
		annotations bool
		// resourcesChanged restores the root container with a memory limit
		// and an OOM score adjustment it was not checkpointed with, as a pod
		// restored with a different memory request has.
		resourcesChanged bool
	}{
		{
			name: "root container only",
		},
		{
			name:           "containerd checkpoint",
			subcontainers:  1,
			taskCheckpoint: true,
		},
		{
			name:          "restore annotations",
			subcontainers: 1,
			named:         true,
			annotations:   true,
		},
		{
			name:             "resources changed",
			resourcesChanged: true,
		},
		{
			name:          "with subcontainer",
			subcontainers: 1,
		},
		{
			name:          "with named subcontainer",
			subcontainers: 1,
			named:         true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Keep the runsc state directory out of the working directory. The
			// container spec bind-mounts the working directory into the
			// sandbox, and runsc's own mounts underneath it break that bind.
			rootTmp, err := os.MkdirTemp("/tmp", "runsc-root-")
			if err != nil {
				t.Fatalf("failed to create temp root: %v", err)
			}
			t.Cleanup(func() {
				os.RemoveAll(rootTmp)
			})

			containerd := shimutils.NewMockContainerd(t, map[string]any{
				"root": rootTmp,
			}, map[string]any{
				"ignore-cgroups": "true",
			})

			// Markers go under testutil.TmpDir, which the spec already mounts
			// read-write. Everything else the container sees is the read-only
			// host root, and gVisor shadows /tmp with its own tmpfs.
			markerDir, err := os.MkdirTemp(testutil.TmpDir(), "markers-")
			if err != nil {
				t.Fatalf("failed to create marker dir: %v", err)
			}
			t.Cleanup(func() {
				os.RemoveAll(markerDir)
			})

			sandboxMarker := markerPath(markerDir, "sandbox")
			sandboxSpec := shimutils.NewSandboxSpec()
			sandboxSpec.Process.Args = markerArgs(sandboxMarker)
			runAsMappedRoot(sandboxSpec)
			if tc.named {
				nameContainer(sandboxSpec, "sandbox")
			}
			sandbox, client := setupSandboxWithSpec(t, containerd, sandboxSpec)

			opts, err := containerd.GetRuntimeOptions()
			if err != nil {
				t.Fatalf("failed to get runtime options: %v", err)
			}

			// Containers in restore order: the root container, then the
			// application containers that joined it.
			containers := []*shimutils.Container{sandbox}
			markers := []string{sandboxMarker}
			for i := 0; i < tc.subcontainers; i++ {
				marker := markerPath(markerDir, fmt.Sprintf("container-%d", i))
				spec := shimutils.NewContainerSpec(sandbox.ID(), markerArgs(marker))
				runAsMappedRoot(spec)
				if tc.named {
					nameContainer(spec, fmt.Sprintf("container-%d", i))
				}
				container, err := shimutils.NewContainer(spec, containerd)
				if err != nil {
					t.Fatalf("failed to create container %d: %v", i, err)
				}
				if err := createAndWaitForContainer(t.Context(), client, container, opts); err != nil {
					t.Fatalf("failed to create container %d: %v", i, err)
				}
				if err := startAndWaitForContainer(t.Context(), client, container.ID(), containerd); err != nil {
					t.Fatalf("failed to start container %d: %v", i, err)
				}
				containers = append(containers, container)
				markers = append(markers, marker)
			}

			// Let every container get past its marker before checkpointing, so
			// that a marker written twice can only mean a restart.
			for _, marker := range markers {
				if err := waitForMarker(t.Context(), marker); err != nil {
					t.Fatalf("container did not start: %v", err)
				}
			}

			// Checkpoint takes the whole sandbox, not just the container it is
			// addressed to, and tears it down on the way out.
			imagePath, err := os.MkdirTemp(containerd.WorkingDir(), "checkpoint-")
			if err != nil {
				t.Fatalf("failed to create checkpoint dir: %v", err)
			}
			if tc.taskCheckpoint {
				checkpointOpts, err := typeurl.MarshalAnyToProto(&runctypes.CheckpointOptions{Exit: true})
				if err != nil {
					t.Fatalf("failed to marshal checkpoint options: %v", err)
				}
				checkpointReq := &task.CheckpointTaskRequest{
					ID:      sandbox.ID(),
					Path:    imagePath,
					Options: checkpointOpts,
				}
				if _, err := client.Checkpoint(t.Context(), checkpointReq); err != nil {
					t.Fatalf("failed to checkpoint sandbox: %v", err)
				}
			} else {
				// gVisor's own service is on the same socket as everything
				// else.
				gvisorClient := containerd.GetTTRPCClient(t)
				checkpointReq := &pb.CheckpointRequest{
					Id:        sandbox.ID(),
					ImagePath: imagePath,
				}
				if err := gvisorClient.Call(t.Context(), "gvisor.task.TTRPCTaskService", "Checkpoint", checkpointReq, &pb.CheckpointResponse{}); err != nil {
					t.Fatalf("failed to checkpoint sandbox: %v", err)
				}
			}

			// Restore onto a fresh shim and a fresh runsc state directory,
			// neither holding a record of the checkpointed containers, which
			// leaves their IDs free to reuse. runsc itself matches a container
			// to the image by the name annotation on its spec, falling back to
			// creation order for a spec that carries no name.
			restoredRootTmp, err := os.MkdirTemp("/tmp", "runsc-restore-root-")
			if err != nil {
				t.Fatalf("failed to create temp root for restore: %v", err)
			}
			t.Cleanup(func() {
				os.RemoveAll(restoredRootTmp)
			})
			restored := shimutils.NewMockContainerdWithSuffix(t, "restore", map[string]any{
				"root": restoredRootTmp,
			}, map[string]any{
				"ignore-cgroups": "true",
			})
			if err := restored.StartShim(t, sandbox); err != nil {
				t.Fatalf("failed to start shim for restore: %v", err)
			}
			restoredClient := restored.GetClient(t)
			restoredOpts, err := restored.GetRuntimeOptions()
			if err != nil {
				t.Fatalf("failed to get runtime options for restore: %v", err)
			}

			// The checkpoint on the create request is what makes the following
			// start restore the container instead of starting it.
			for i, container := range containers {
				createReq := &task.CreateTaskRequest{
					ID:         container.ID(),
					Bundle:     container.Bundle(),
					Options:    restoredOpts,
					Checkpoint: imagePath,
				}
				if tc.annotations {
					createReq.Checkpoint = ""
					annotateSpec(t, container.Bundle(), map[string]string{
						"dev.gvisor.internal.restore.host-image-path": imagePath,
						"dev.gvisor.internal.restore.background":      "true",
					})
				}
				if tc.resourcesChanged && container == sandbox {
					editSpec(t, container.Bundle(), func(spec *specs.Spec) {
						// Kubernetes derives the OOM score adjustment of a
						// burstable pod's containers from its memory request.
						oomScoreAdj := 968
						spec.Process.OOMScoreAdj = &oomScoreAdj
						limit := int64(512 << 20)
						spec.Linux.Resources = &specs.LinuxResources{
							Memory: &specs.LinuxMemory{Limit: &limit},
						}
					})
				}
				if _, err := restoredClient.Create(t.Context(), createReq); err != nil {
					t.Fatalf("failed to create %s from checkpoint: %v", container.ID(), err)
				}
				// A container created from a checkpoint is CREATED until it
				// is started, as CRI's RestorePod wants it: the start, CRI's
				// StartContainer, restores it.
				createdResp, err := restoredClient.State(t.Context(), &task.StateRequest{ID: container.ID()})
				if err != nil {
					t.Fatalf("failed to get state of %s created from checkpoint: %v", container.ID(), err)
				}
				if createdResp.Status != tasktype.Status_CREATED {
					t.Fatalf("%s created from checkpoint has status %v, want %v", container.ID(), createdResp.Status, tasktype.Status_CREATED)
				}
				if err := startAndWaitForContainer(t.Context(), restoredClient, container.ID(), restored); err != nil {
					t.Fatalf("failed to restore %s: %v", container.ID(), err)
				}
				stateResp, err := restoredClient.State(t.Context(), &task.StateRequest{ID: container.ID()})
				if err != nil {
					t.Fatalf("failed to get state of restored %s: %v", container.ID(), err)
				}
				if stateResp.Status != tasktype.Status_RUNNING {
					t.Fatalf("restored %s has status %v, want %v", container.ID(), stateResp.Status, tasktype.Status_RUNNING)
				}
				if err := checkMarker(markers[i]); err != nil {
					t.Errorf("container %s was restarted, not restored: %v", container.ID(), err)
				}
			}

			if err := killAndWaitForContainer(t.Context(), restoredClient, sandbox.ID(), restored); err != nil {
				t.Fatalf("failed to kill and wait for restored sandbox: %v", err)
			}
		})
	}
}

// TestRestorePaused verifies that a pod restored with the paused restore
// annotation has its containers PAUSED once started, runs nothing until they
// are resumed, and can be killed whether it is resumed or not. Resumed as the
// kubelet resumes a pod, its app container only, the pod has every container
// RUNNING, its sandbox container included. Killed without being resumed, its
// app container first, as containerd stops a pod, the whole pod ends without
// anything in it running.
func TestRestorePaused(t *testing.T) {
	t.Run("resumed", func(t *testing.T) { testRestorePaused(t, true /* resume */) })
	t.Run("killed", func(t *testing.T) { testRestorePaused(t, false /* resume */) })
}

func testRestorePaused(t *testing.T, resume bool) {
	rootTmp, err := os.MkdirTemp("/tmp", "runsc-root-")
	if err != nil {
		t.Fatalf("failed to create temp root: %v", err)
	}
	t.Cleanup(func() {
		os.RemoveAll(rootTmp)
	})
	containerd := shimutils.NewMockContainerd(t, map[string]any{
		"root": rootTmp,
	}, map[string]any{
		"ignore-cgroups": "true",
	})
	markerDir, err := os.MkdirTemp(testutil.TmpDir(), "markers-")
	if err != nil {
		t.Fatalf("failed to create marker dir: %v", err)
	}
	t.Cleanup(func() {
		os.RemoveAll(markerDir)
	})

	sandboxMarker := markerPath(markerDir, "sandbox")
	sandboxSpec := shimutils.NewSandboxSpec()
	sandboxSpec.Process.Args = tickerArgs(sandboxMarker)
	runAsMappedRoot(sandboxSpec)
	nameContainer(sandboxSpec, "sandbox")
	sandbox, client := setupSandboxWithSpec(t, containerd, sandboxSpec)
	opts, err := containerd.GetRuntimeOptions()
	if err != nil {
		t.Fatalf("failed to get runtime options: %v", err)
	}

	appMarker := markerPath(markerDir, "app")
	appSpec := shimutils.NewContainerSpec(sandbox.ID(), tickerArgs(appMarker))
	runAsMappedRoot(appSpec)
	nameContainer(appSpec, "app")
	app, err := shimutils.NewContainer(appSpec, containerd)
	if err != nil {
		t.Fatalf("failed to create app container: %v", err)
	}
	if err := createAndWaitForContainer(t.Context(), client, app, opts); err != nil {
		t.Fatalf("failed to create app container: %v", err)
	}
	if err := startAndWaitForContainer(t.Context(), client, app.ID(), containerd); err != nil {
		t.Fatalf("failed to start app container: %v", err)
	}
	markers := []string{sandboxMarker, appMarker}
	for _, marker := range markers {
		if err := waitForMarker(t.Context(), marker); err != nil {
			t.Fatalf("container did not start: %v", err)
		}
	}

	imagePath, err := os.MkdirTemp(containerd.WorkingDir(), "checkpoint-")
	if err != nil {
		t.Fatalf("failed to create checkpoint dir: %v", err)
	}
	checkpointReq := &pb.CheckpointRequest{
		Id:        sandbox.ID(),
		ImagePath: imagePath,
	}
	if err := containerd.GetTTRPCClient(t).Call(t.Context(), "gvisor.task.TTRPCTaskService", "Checkpoint", checkpointReq, &pb.CheckpointResponse{}); err != nil {
		t.Fatalf("failed to checkpoint sandbox: %v", err)
	}

	restoredRootTmp, err := os.MkdirTemp("/tmp", "runsc-restore-root-")
	if err != nil {
		t.Fatalf("failed to create temp root for restore: %v", err)
	}
	t.Cleanup(func() {
		os.RemoveAll(restoredRootTmp)
	})
	restored := shimutils.NewMockContainerdWithSuffix(t, "restore", map[string]any{
		"root": restoredRootTmp,
	}, map[string]any{
		"ignore-cgroups": "true",
	})
	if err := restored.StartShim(t, sandbox); err != nil {
		t.Fatalf("failed to start shim for restore: %v", err)
	}
	restoredClient := restored.GetClient(t)
	restoredOpts, err := restored.GetRuntimeOptions()
	if err != nil {
		t.Fatalf("failed to get runtime options for restore: %v", err)
	}

	containers := []*shimutils.Container{sandbox, app}
	for _, container := range containers {
		id := container.ID()
		annotateSpec(t, container.Bundle(), map[string]string{
			"dev.gvisor.internal.restore.host-image-path": imagePath,
			"dev.gvisor.internal.restore.paused":          "true",
		})
		createReq := &task.CreateTaskRequest{
			ID:      id,
			Bundle:  container.Bundle(),
			Options: restoredOpts,
		}
		if _, err := restoredClient.Create(t.Context(), createReq); err != nil {
			t.Fatalf("failed to create %s from checkpoint: %v", id, err)
		}
		if err := startAndWaitForContainer(t.Context(), restoredClient, id, restored); err != nil {
			t.Fatalf("failed to restore %s: %v", id, err)
		}
		if stateResp, err := restoredClient.State(t.Context(), &task.StateRequest{ID: id}); err != nil || stateResp.Status != tasktype.Status_PAUSED {
			t.Fatalf("%s restored paused: State() = %v, %v, want status %v", id, stateResp, err, tasktype.Status_PAUSED)
		}
	}

	// The containers write their markers every 100ms when they run.
	ticks := make([]int, len(markers))
	for i, marker := range markers {
		if ticks[i], err = countLines(marker); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(time.Second)
	for i, marker := range markers {
		if n, err := countLines(marker); err != nil {
			t.Fatal(err)
		} else if n != ticks[i] {
			t.Fatalf("marker %q of a pod restored paused went from %d lines to %d", marker, ticks[i], n)
		}
	}

	if !resume {
		// As containerd stops a pod, SIGKILL its app container first: that
		// ends the restore, and the whole pod, without anything in it
		// running.
		if err := killAndWaitForContainer(t.Context(), restoredClient, app.ID(), restored); err != nil {
			t.Fatalf("failed to kill and wait for restored app container: %v", err)
		}
		if err := testutil.Poll(func() error {
			stateResp, err := restoredClient.State(t.Context(), &task.StateRequest{ID: sandbox.ID()})
			if err != nil {
				return err
			}
			if stateResp.Status != tasktype.Status_STOPPED {
				return fmt.Errorf("sandbox status %v, want %v", stateResp.Status, tasktype.Status_STOPPED)
			}
			return nil
		}, 30*time.Second); err != nil {
			t.Fatalf("sandbox did not end with its app container: %v", err)
		}
		time.Sleep(time.Second)
		for i, marker := range markers {
			if n, err := countLines(marker); err != nil {
				t.Fatal(err)
			} else if n != ticks[i] {
				t.Errorf("marker %q of a pod restored paused and killed went from %d lines to %d", marker, ticks[i], n)
			}
		}
		return
	}

	// The kubelet resumes the app container only, which resumes the sandbox:
	// every container is RUNNING, and resuming again does nothing.
	for range 2 {
		if _, err := restoredClient.Resume(t.Context(), &task.ResumeRequest{ID: app.ID()}); err != nil {
			t.Fatalf("failed to resume %s: %v", app.ID(), err)
		}
		for _, container := range containers {
			id := container.ID()
			if stateResp, err := restoredClient.State(t.Context(), &task.StateRequest{ID: id}); err != nil || stateResp.Status != tasktype.Status_RUNNING {
				t.Fatalf("%s resumed: State() = %v, %v, want status %v", id, stateResp, err, tasktype.Status_RUNNING)
			}
		}
	}
	for i, marker := range markers {
		if err := testutil.Poll(func() error {
			n, err := countLines(marker)
			if err != nil {
				return err
			}
			if n <= ticks[i] {
				return fmt.Errorf("marker %q has %d lines, want more than %d", marker, n, ticks[i])
			}
			return nil
		}, 10*time.Second); err != nil {
			t.Errorf("container did not run once resumed: %v", err)
		}
	}

	if err := killAndWaitForContainer(t.Context(), restoredClient, sandbox.ID(), restored); err != nil {
		t.Fatalf("failed to kill and wait for restored sandbox: %v", err)
	}
}

// TestRestoreAbsentContainer verifies that a container the checkpoint does not
// hold, as it does not hold a Kubernetes init container that ran to
// completion before it, is created from it and exits with status 0 once
// started, without running again, while the containers it holds are restored
// around it.
func TestRestoreAbsentContainer(t *testing.T) {
	testRestoreAbsentContainer(t, func(string) {})
}

// TestRestoreAbsentContainerS3 verifies the same for a checkpoint in an
// S3-compatible object store, whose image path holds only the checkpoint
// gofer's options file: the shim learns which containers the checkpoint holds
// from runsc, which reads them through the checkpoint gofer.
func TestRestoreAbsentContainerS3(t *testing.T) {
	store := s3test.NewStore(t)
	srv := httptest.NewServer(store)
	defer srv.Close()
	const prefix = "image/"
	imagePath := testRestoreAbsentContainer(t, func(imagePath string) {
		opts := fmt.Sprintf(`{"endpoint": %q, "bucket": %q, "object_prefix": %q, "credentials": {"access_key_id": "key", "secret_access_key": "secret"}}`, srv.URL, s3test.Bucket, prefix)
		if err := os.WriteFile(filepath.Join(imagePath, "s3_opts.json"), []byte(opts), 0600); err != nil {
			t.Fatalf("failed to write S3 options: %v", err)
		}
	})
	if _, ok := store.Object(prefix + checkpointfiles.StateFileName); !ok {
		t.Errorf("checkpoint did not write %s to the object store", checkpointfiles.StateFileName)
	}
	entries, err := os.ReadDir(imagePath)
	if err != nil {
		t.Fatalf("failed to read checkpoint dir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "s3_opts.json" {
		t.Errorf("checkpoint dir holds %v, want s3_opts.json alone", entries)
	}
}

// testRestoreAbsentContainer runs TestRestoreAbsentContainer's checks, with
// prepare called on the checkpoint's image path before the checkpoint, and
// returns the image path.
func testRestoreAbsentContainer(t *testing.T, prepare func(imagePath string)) string {
	rootTmp, err := os.MkdirTemp("/tmp", "runsc-root-")
	if err != nil {
		t.Fatalf("failed to create temp root: %v", err)
	}
	t.Cleanup(func() {
		os.RemoveAll(rootTmp)
	})
	containerd := shimutils.NewMockContainerd(t, map[string]any{
		"root": rootTmp,
	}, map[string]any{
		"ignore-cgroups": "true",
	})
	markerDir, err := os.MkdirTemp(testutil.TmpDir(), "markers-")
	if err != nil {
		t.Fatalf("failed to create marker dir: %v", err)
	}
	t.Cleanup(func() {
		os.RemoveAll(markerDir)
	})

	sandboxMarker := markerPath(markerDir, "sandbox")
	sandboxSpec := shimutils.NewSandboxSpec()
	sandboxSpec.Process.Args = markerArgs(sandboxMarker)
	runAsMappedRoot(sandboxSpec)
	nameContainer(sandboxSpec, "sandbox")
	sandbox, client := setupSandboxWithSpec(t, containerd, sandboxSpec)
	opts, err := containerd.GetRuntimeOptions()
	if err != nil {
		t.Fatalf("failed to get runtime options: %v", err)
	}

	// The init container runs to completion, and is deleted, as containerd
	// deletes a container's task once it exits.
	initMarker := markerPath(markerDir, "init")
	initSpec := shimutils.NewContainerSpec(sandbox.ID(), []string{"sh", "-c", fmt.Sprintf("echo started >>%q", initMarker)})
	runAsMappedRoot(initSpec)
	nameContainer(initSpec, "init")
	initContainer, err := shimutils.NewContainer(initSpec, containerd)
	if err != nil {
		t.Fatalf("failed to create init container: %v", err)
	}
	if err := createAndWaitForContainer(t.Context(), client, initContainer, opts); err != nil {
		t.Fatalf("failed to create init container: %v", err)
	}
	if err := startAndWaitForContainer(t.Context(), client, initContainer.ID(), containerd); err != nil {
		t.Fatalf("failed to start init container: %v", err)
	}
	if waitResp, err := client.Wait(t.Context(), &task.WaitRequest{ID: initContainer.ID()}); err != nil || waitResp.ExitStatus != 0 {
		t.Fatalf("init container: Wait() = %v, %v, want exit status 0", waitResp, err)
	}
	if _, err := client.Delete(t.Context(), &task.DeleteRequest{ID: initContainer.ID()}); err != nil {
		// runsc destroys the container in the sandbox before the cgroup
		// cleanup that a rootless environment refuses.
		if !strings.Contains(err.Error(), "operation not permitted") {
			t.Fatalf("failed to delete init container: %v", err)
		}
		t.Logf("Ignoring expected delete error in rootless environment: %v", err)
	}

	appMarker := markerPath(markerDir, "app")
	appSpec := shimutils.NewContainerSpec(sandbox.ID(), markerArgs(appMarker))
	runAsMappedRoot(appSpec)
	nameContainer(appSpec, "app")
	app, err := shimutils.NewContainer(appSpec, containerd)
	if err != nil {
		t.Fatalf("failed to create app container: %v", err)
	}
	if err := createAndWaitForContainer(t.Context(), client, app, opts); err != nil {
		t.Fatalf("failed to create app container: %v", err)
	}
	if err := startAndWaitForContainer(t.Context(), client, app.ID(), containerd); err != nil {
		t.Fatalf("failed to start app container: %v", err)
	}
	for _, marker := range []string{sandboxMarker, appMarker} {
		if err := waitForMarker(t.Context(), marker); err != nil {
			t.Fatalf("container did not start: %v", err)
		}
	}

	imagePath, err := os.MkdirTemp(containerd.WorkingDir(), "checkpoint-")
	if err != nil {
		t.Fatalf("failed to create checkpoint dir: %v", err)
	}
	prepare(imagePath)
	checkpointReq := &pb.CheckpointRequest{
		Id:        sandbox.ID(),
		ImagePath: imagePath,
	}
	if err := containerd.GetTTRPCClient(t).Call(t.Context(), "gvisor.task.TTRPCTaskService", "Checkpoint", checkpointReq, &pb.CheckpointResponse{}); err != nil {
		t.Fatalf("failed to checkpoint sandbox: %v", err)
	}

	restoredRootTmp, err := os.MkdirTemp("/tmp", "runsc-restore-root-")
	if err != nil {
		t.Fatalf("failed to create temp root for restore: %v", err)
	}
	t.Cleanup(func() {
		os.RemoveAll(restoredRootTmp)
	})
	restored := shimutils.NewMockContainerdWithSuffix(t, "restore", map[string]any{
		"root": restoredRootTmp,
	}, map[string]any{
		"ignore-cgroups": "true",
	})
	if err := restored.StartShim(t, sandbox); err != nil {
		t.Fatalf("failed to start shim for restore: %v", err)
	}
	restoredClient := restored.GetClient(t)
	restoredOpts, err := restored.GetRuntimeOptions()
	if err != nil {
		t.Fatalf("failed to get runtime options for restore: %v", err)
	}

	// In the order the kubelet runs a pod's containers: the init container
	// between the root container and the app container.
	for _, tc := range []struct {
		container *shimutils.Container
		marker    string
	}{
		{container: sandbox, marker: sandboxMarker},
		{container: initContainer, marker: initMarker},
		{container: app, marker: appMarker},
	} {
		id := tc.container.ID()
		createReq := &task.CreateTaskRequest{
			ID:         id,
			Bundle:     tc.container.Bundle(),
			Options:    restoredOpts,
			Checkpoint: imagePath,
		}
		if _, err := restoredClient.Create(t.Context(), createReq); err != nil {
			t.Fatalf("failed to create %s from checkpoint: %v", id, err)
		}
		if stateResp, err := restoredClient.State(t.Context(), &task.StateRequest{ID: id}); err != nil || stateResp.Status != tasktype.Status_CREATED {
			t.Fatalf("%s created from checkpoint: State() = %v, %v, want status %v", id, stateResp, err, tasktype.Status_CREATED)
		}
		if err := startAndWaitForContainer(t.Context(), restoredClient, id, restored); err != nil {
			t.Fatalf("failed to start %s: %v", id, err)
		}
		want := tasktype.Status_RUNNING
		if tc.container == initContainer {
			waitResp, err := restoredClient.Wait(t.Context(), &task.WaitRequest{ID: id})
			if err != nil || waitResp.ExitStatus != 0 {
				t.Fatalf("%s absent from the checkpoint: Wait() = %v, %v, want exit status 0", id, waitResp, err)
			}
			want = tasktype.Status_STOPPED
		}
		if stateResp, err := restoredClient.State(t.Context(), &task.StateRequest{ID: id}); err != nil || stateResp.Status != want {
			t.Fatalf("%s after its start: State() = %v, %v, want status %v", id, stateResp, err, want)
		}
		if err := checkMarker(tc.marker); err != nil {
			t.Errorf("container %s ran again: %v", id, err)
		}
	}
	if _, err := restoredClient.Delete(t.Context(), &task.DeleteRequest{ID: initContainer.ID()}); err != nil {
		t.Errorf("failed to delete %s absent from the checkpoint: %v", initContainer.ID(), err)
	}

	if err := killAndWaitForContainer(t.Context(), restoredClient, sandbox.ID(), restored); err != nil {
		t.Fatalf("failed to kill and wait for restored sandbox: %v", err)
	}
	return imagePath
}

// TestRestoreSubcontainerBeforeRoot verifies that restoring a subcontainer
// before the root container fails with an error naming the sandbox state.
func TestRestoreSubcontainerBeforeRoot(t *testing.T) {
	rootTmp, err := os.MkdirTemp("/tmp", "runsc-root-")
	if err != nil {
		t.Fatalf("failed to create temp root: %v", err)
	}
	t.Cleanup(func() {
		os.RemoveAll(rootTmp)
	})

	containerd := shimutils.NewMockContainerd(t, map[string]any{
		"root": rootTmp,
	}, map[string]any{
		"ignore-cgroups": "true",
	})
	sandbox, client := setupSandboxWithSpec(t, containerd, shimutils.NewSandboxSpec())
	opts, err := containerd.GetRuntimeOptions()
	if err != nil {
		t.Fatalf("failed to get runtime options: %v", err)
	}

	sub, err := shimutils.NewContainer(shimutils.NewContainerSpec(sandbox.ID(), []string{"sleep", "100000"}), containerd)
	if err != nil {
		t.Fatalf("failed to create subcontainer: %v", err)
	}
	if err := createAndWaitForContainer(t.Context(), client, sub, opts); err != nil {
		t.Fatalf("failed to create subcontainer: %v", err)
	}
	if err := startAndWaitForContainer(t.Context(), client, sub.ID(), containerd); err != nil {
		t.Fatalf("failed to start subcontainer: %v", err)
	}

	imagePath, err := os.MkdirTemp(containerd.WorkingDir(), "checkpoint-")
	if err != nil {
		t.Fatalf("failed to create checkpoint dir: %v", err)
	}
	checkpointReq := &pb.CheckpointRequest{
		Id:        sandbox.ID(),
		ImagePath: imagePath,
	}
	if err := containerd.GetTTRPCClient(t).Call(t.Context(), "gvisor.task.TTRPCTaskService", "Checkpoint", checkpointReq, &pb.CheckpointResponse{}); err != nil {
		t.Fatalf("failed to checkpoint sandbox: %v", err)
	}

	restoredRootTmp, err := os.MkdirTemp("/tmp", "runsc-restore-root-")
	if err != nil {
		t.Fatalf("failed to create temp root for restore: %v", err)
	}
	t.Cleanup(func() {
		os.RemoveAll(restoredRootTmp)
	})
	restored := shimutils.NewMockContainerdWithSuffix(t, "restore", map[string]any{
		"root": restoredRootTmp,
	}, map[string]any{
		"ignore-cgroups": "true",
	})
	if err := restored.StartShim(t, sandbox); err != nil {
		t.Fatalf("failed to start shim for restore: %v", err)
	}
	restoredClient := restored.GetClient(t)
	restoredOpts, err := restored.GetRuntimeOptions()
	if err != nil {
		t.Fatalf("failed to get runtime options for restore: %v", err)
	}

	for _, container := range []*shimutils.Container{sandbox, sub} {
		createReq := &task.CreateTaskRequest{
			ID:         container.ID(),
			Bundle:     container.Bundle(),
			Options:    restoredOpts,
			Checkpoint: imagePath,
		}
		if _, err := restoredClient.Create(t.Context(), createReq); err != nil {
			t.Fatalf("failed to create %s from checkpoint: %v", container.ID(), err)
		}
	}

	if _, err := restoredClient.Start(t.Context(), &task.StartRequest{ID: sub.ID()}); err == nil {
		t.Errorf("restoring subcontainer %s before the root container succeeded, want an error", sub.ID())
	} else if want := "sandbox is not being restored"; !strings.Contains(err.Error(), want) {
		t.Errorf("restoring subcontainer %s before the root container: got error %v, want it to contain %q", sub.ID(), err, want)
	}

	// The create left a sandbox running, with nothing restored into it.
	if _, err := restoredClient.Kill(t.Context(), &task.KillRequest{ID: sandbox.ID(), Signal: 9, All: true}); err != nil {
		t.Logf("failed to kill sandbox %s: %v", sandbox.ID(), err)
	}
}

// TestRestoreIncremental verifies incremental checkpoints over the shim: a
// sandbox that tracks dirty pages is checkpointed in full, then incrementally,
// of the full checkpoint (gVisor's CheckpointRequest.parent_image_path); the
// incremental image refers to the full one for the pages it does not hold,
// and the sandbox is restored from it through containerd's create request,
// whose parent checkpoint lets runsc find the full one.
func TestRestoreIncremental(t *testing.T) {
	rootTmp, err := os.MkdirTemp("/tmp", "runsc-root-")
	if err != nil {
		t.Fatalf("failed to create temp root: %v", err)
	}
	t.Cleanup(func() {
		os.RemoveAll(rootTmp)
	})
	containerd := shimutils.NewMockContainerd(t, map[string]any{
		"root": rootTmp,
	}, map[string]any{
		"ignore-cgroups": "true",
		"dirty-tracking": "wp",
	})
	markerDir, err := os.MkdirTemp(testutil.TmpDir(), "markers-")
	if err != nil {
		t.Fatalf("failed to create marker dir: %v", err)
	}
	t.Cleanup(func() {
		os.RemoveAll(markerDir)
	})
	marker := markerPath(markerDir, "sandbox")
	spec := shimutils.NewSandboxSpec()
	spec.Process.Args = markerArgs(marker)
	runAsMappedRoot(spec)
	sandbox, _ := setupSandboxWithSpec(t, containerd, spec)
	if err := waitForMarker(t.Context(), marker); err != nil {
		t.Fatalf("sandbox did not start: %v", err)
	}

	gvisorClient := containerd.GetTTRPCClient(t)
	checkpoint := func(req *pb.CheckpointRequest) {
		t.Helper()
		if err := gvisorClient.Call(t.Context(), "gvisor.task.TTRPCTaskService", "Checkpoint", req, &pb.CheckpointResponse{}); err != nil {
			t.Fatalf("failed to checkpoint sandbox: %v", err)
		}
	}
	parentPath, err := os.MkdirTemp(containerd.WorkingDir(), "checkpoint-full-")
	if err != nil {
		t.Fatalf("failed to create checkpoint dir: %v", err)
	}
	checkpoint(&pb.CheckpointRequest{
		Id:           sandbox.ID(),
		ImagePath:    parentPath,
		LeaveRunning: true,
		Compression:  "none",
	})
	imagePath, err := os.MkdirTemp(containerd.WorkingDir(), "checkpoint-incremental-")
	if err != nil {
		t.Fatalf("failed to create checkpoint dir: %v", err)
	}
	checkpoint(&pb.CheckpointRequest{
		Id:              sandbox.ID(),
		ImagePath:       imagePath,
		Compression:     "none",
		ParentImagePath: parentPath,
	})
	img, err := checkpointimage.ReadMetadataFile(filepath.Join(imagePath, "pages_meta.img"))
	if err != nil {
		t.Fatalf("failed to read the incremental image: %v", err)
	}
	parentDigest, err := checkpointimage.FileDigest(filepath.Join(parentPath, "pages_meta.img"))
	if err != nil {
		t.Fatalf("failed to read the full image: %v", err)
	}
	if layers := img.Layers(); len(layers) != 2 || layers[1].Digest != parentDigest {
		t.Fatalf("incremental image's layers: got %+v, want itself and %v", layers, parentDigest)
	}

	restoredRootTmp, err := os.MkdirTemp("/tmp", "runsc-restore-root-")
	if err != nil {
		t.Fatalf("failed to create temp root for restore: %v", err)
	}
	t.Cleanup(func() {
		os.RemoveAll(restoredRootTmp)
	})
	restored := shimutils.NewMockContainerdWithSuffix(t, "restore", map[string]any{
		"root": restoredRootTmp,
	}, map[string]any{
		"ignore-cgroups": "true",
	})
	if err := restored.StartShim(t, sandbox); err != nil {
		t.Fatalf("failed to start shim for restore: %v", err)
	}
	restoredClient := restored.GetClient(t)
	restoredOpts, err := restored.GetRuntimeOptions()
	if err != nil {
		t.Fatalf("failed to get runtime options for restore: %v", err)
	}
	createReq := &task.CreateTaskRequest{
		ID:               sandbox.ID(),
		Bundle:           sandbox.Bundle(),
		Options:          restoredOpts,
		Checkpoint:       imagePath,
		ParentCheckpoint: parentPath,
	}
	if _, err := restoredClient.Create(t.Context(), createReq); err != nil {
		t.Fatalf("failed to create %s from the incremental checkpoint: %v", sandbox.ID(), err)
	}
	if err := startAndWaitForContainer(t.Context(), restoredClient, sandbox.ID(), restored); err != nil {
		t.Fatalf("failed to restore %s: %v", sandbox.ID(), err)
	}
	if err := checkMarker(marker); err != nil {
		t.Errorf("sandbox was restarted, not restored: %v", err)
	}
	if err := killAndWaitForContainer(t.Context(), restoredClient, sandbox.ID(), restored); err != nil {
		t.Fatalf("failed to kill and wait for restored sandbox: %v", err)
	}
}

// TestRestoreAnnotationsMissingCheckpoint verifies that a container whose
// restore annotation names a checkpoint that does not exist fails to create,
// rather than starting afresh.
func TestRestoreAnnotationsMissingCheckpoint(t *testing.T) {
	containerd := shimutils.NewMockContainerd(t, nil, map[string]any{
		"ignore-cgroups": "true",
	})
	spec := shimutils.NewSandboxSpec()
	spec.Annotations["dev.gvisor.internal.restore.host-image-path"] = filepath.Join(containerd.WorkingDir(), "no-checkpoint")
	sandbox, err := shimutils.NewContainer(spec, containerd)
	if err != nil {
		t.Fatalf("failed to create sandbox: %v", err)
	}
	if err := containerd.StartShim(t, sandbox); err != nil {
		t.Fatalf("failed to start shim: %v", err)
	}
	opts, err := containerd.GetRuntimeOptions()
	if err != nil {
		t.Fatalf("failed to get runtime options: %v", err)
	}
	createReq := &task.CreateTaskRequest{
		ID:      sandbox.ID(),
		Bundle:  sandbox.Bundle(),
		Options: opts,
	}
	if _, err := containerd.GetClient(t).Create(t.Context(), createReq); err == nil {
		t.Errorf("creating %s from a missing checkpoint succeeded, want an error", sandbox.ID())
	} else if want := "no such file or directory"; !strings.Contains(err.Error(), want) {
		t.Errorf("creating %s from a missing checkpoint: got error %v, want it to contain %q", sandbox.ID(), err, want)
	}
}

// annotateSpec adds annotations to the spec in a container's bundle, as
// containerd does with the pod annotations its runtime passes on.
func annotateSpec(t *testing.T, bundle string, annotations map[string]string) {
	t.Helper()
	editSpec(t, bundle, func(spec *specs.Spec) {
		maps.Copy(spec.Annotations, annotations)
	})
}

// editSpec changes the spec in a container's bundle with edit.
func editSpec(t *testing.T, bundle string, edit func(*specs.Spec)) {
	t.Helper()
	path := filepath.Join(bundle, "config.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read spec: %v", err)
	}
	var spec specs.Spec
	if err := json.Unmarshal(data, &spec); err != nil {
		t.Fatalf("failed to parse spec: %v", err)
	}
	edit(&spec)
	if data, err = json.Marshal(&spec); err != nil {
		t.Fatalf("failed to marshal spec: %v", err)
	}
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("failed to write spec: %v", err)
	}
}

// runAsMappedRoot runs the container as the only user the spec maps into its
// user namespace, so that it can write files the test can read back.
func runAsMappedRoot(spec *specs.Spec) {
	spec.Process.User = specs.User{}
}

// nameContainer annotates a spec with the container name containerd would set,
// which is how runsc pairs a container with its state in the checkpoint image.
func nameContainer(spec *specs.Spec, name string) {
	spec.Annotations[specutils.ContainerdContainerNameAnnotation] = name
}

// markerPath returns the marker path for a container, visible at the same path
// inside the sandbox and out.
func markerPath(dir, name string) string {
	return filepath.Join(dir, "marker-"+name)
}

// markerArgs returns the process args for a container that appends to the
// marker file once and then sleeps. The marker tells a restore from a fresh
// start: a restored process comes back inside the sleep, so it never appends a
// second time.
func markerArgs(marker string) []string {
	return []string{"sh", "-c", fmt.Sprintf("echo started >>%q; exec sleep 10000", marker)}
}

// tickerArgs returns the process args for a container that appends a line to
// the marker file every 100ms, for as long as it runs.
func tickerArgs(marker string) []string {
	return []string{"sh", "-c", fmt.Sprintf("while true; do echo tick >>%q; sleep 0.1; done", marker)}
}

// countLines returns the number of lines in a marker file.
func countLines(marker string) (int, error) {
	b, err := os.ReadFile(marker)
	if err != nil {
		return 0, err
	}
	return strings.Count(string(b), "\n"), nil
}

// waitForMarker waits for a container to write its marker.
func waitForMarker(ctx context.Context, marker string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	for {
		if _, err := os.Stat(marker); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out waiting for marker %q", marker)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// checkMarker verifies that the marker file was written exactly once.
func checkMarker(marker string) error {
	b, err := os.ReadFile(marker)
	if err != nil {
		return err
	}
	if lines := strings.Count(string(b), "\n"); lines != 1 {
		return fmt.Errorf("marker %q was written %d times, want 1", marker, lines)
	}
	return nil
}
