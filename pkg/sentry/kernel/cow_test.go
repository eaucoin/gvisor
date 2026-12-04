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
	"os"
	"path/filepath"
	"testing"
	"time"

	"gvisor.dev/gvisor/pkg/sentry/contexttest"
	"gvisor.dev/gvisor/pkg/sentry/pgalloc"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointfiles"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
	"gvisor.dev/gvisor/pkg/sync"
)

// TestCoWSaveFailedInPauseEndsPromptly checks that a copy-on-write save that
// fails in its pause, after its save point, as when its state file cannot be
// written, stops its copiers before it waits for the save of the MemoryFiles,
// rather than keep the tasks paused until every page is written.
func TestCoWSaveFailedInPauseEndsPromptly(t *testing.T) {
	ctx := contexttest.Context(t)
	k, _, _ := dirtyTestKernel(t, ctx, false /* verify */)
	e, err := k.beginDirtySave(ctx)
	if err != nil {
		t.Fatalf("beginDirtySave: %v", err)
	}
	// The copier would take an hour.
	cs := pgalloc.NewCoWSave(pgalloc.CoWOpts{StagingMax: 64 << 20, StagingWait: time.Second, CopyDelay: time.Hour})
	if err := k.mf.FreezeForCoWSave(&pgalloc.SaveOpts{PageHashes: true}, cs); err != nil {
		t.Fatalf("FreezeForCoWSave: %v", err)
	}
	dir := t.TempDir()
	meta, err := os.Create(filepath.Join(dir, checkpointfiles.PagesMetadataFileName))
	if err != nil {
		t.Fatalf("creating the pages metadata file: %v", err)
	}
	pagesFile, err := os.Create(filepath.Join(dir, checkpointfiles.PagesFileName))
	if err != nil {
		t.Fatalf("creating the pages file: %v", err)
	}
	// As saveToLocked does: the MemoryFiles are saved while the pause goes
	// on.
	var (
		mfSaveWg  sync.WaitGroup
		mfSaveErr error
	)
	mfSaveWg.Add(1)
	go func() {
		defer mfSaveWg.Done()
		_, mfSaveErr = k.saveMemoryFiles(ctx, nil, meta, stateio.NewIOWriter(pagesFile, 64<<10, 16, 4), nil /* mfsToSave */, false /* appMFExcludeCommittedZeroPages */, true /* resume */, nil /* delta */, nil /* precopy */, nil /* lastRound */, nil /* sum */)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for !cs.Copying() {
		if time.Now().After(deadline) {
			t.Fatalf("the MemoryFile's save did not start copying")
		}
		time.Sleep(time.Millisecond)
	}

	failed := errors.New("the state file failed")
	start := time.Now()
	if err := k.abandonCoWSave(ctx, e, cs, &mfSaveWg, failed); !errors.Is(err, failed) {
		t.Errorf("abandonCoWSave: %v, want %v", err, failed)
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("the failed save ended %v after it failed: it waited for its copier", took)
	}
	if !errors.Is(mfSaveErr, failed) {
		t.Errorf("the MemoryFiles' save: %v, want %v", mfSaveErr, failed)
	}
}

// TestCoWSaveInBackgroundIsLastImage checks that the image of a copy-on-write
// save that writes its pages in the background is the last image to those
// who read it while it writes: they wait for it.
func TestCoWSaveInBackgroundIsLastImage(t *testing.T) {
	ctx := contexttest.Context(t)
	k, _, _ := dirtyTestKernel(t, ctx, false /* verify */)
	img := &checkpointimage.Image{Digest: checkpointimage.Digest{1}}
	written := make(chan struct{})
	k.CopyCoWSaveInBackground(func() error {
		<-written
		return k.endCoWSave(ctx, nil /* e */, nil /* cs */, img, nil /* err */)
	}, func(error) {})
	got := make(chan checkpointimage.Digest, 1)
	go func() {
		d, _ := k.LastImageDigest()
		got <- d
	}()
	awaited := make(chan error, 1)
	go func() {
		awaited <- k.AwaitSaveLoads(ctx, true /* incremental */, time.Now().Add(time.Minute))
	}()
	// The readers ask while the save writes.
	time.Sleep(50 * time.Millisecond)
	close(written)
	if d := <-got; d != img.Digest {
		t.Errorf("LastImageDigest returned %v while the save wrote its pages, want its image's %v", d, img.Digest)
	}
	if err := <-awaited; err != nil {
		t.Errorf("AwaitSaveLoads: %v", err)
	}
	k.WaitCoWSave()
}

// TestCoWReleaseOptions checks that the saves that SaveTo makes as releases are
// copy-on-write saves that never fail for their staging, and only those.
func TestCoWReleaseOptions(t *testing.T) {
	k := &Kernel{}
	k.SetDirtyTracking(DirtyTrackingOpts{CoW: &pgalloc.CoWOpts{StagingMax: 64 << 20, StagingWait: 10 * time.Millisecond}})
	for _, release := range []bool{true, false} {
		opts := k.cowOpts(release)
		if opts.Release != release || opts.StagingMax != 64<<20 || opts.StagingWait != 10*time.Millisecond {
			t.Errorf("cowOpts(%t): options %+v, want Release %t and the configured staging", release, opts, release)
		}
		if k.dirty.CoW.Release {
			t.Errorf("cowOpts(%t) changed the configured options", release)
		}
	}
}
