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

package container

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/sentry/pgalloc"
	"gvisor.dev/gvisor/pkg/sentry/state/summary"
	"gvisor.dev/gvisor/pkg/state/statefile"
	"gvisor.dev/gvisor/pkg/sync"
	"gvisor.dev/gvisor/pkg/test/testutil"
	"gvisor.dev/gvisor/runsc/config"
	"gvisor.dev/gvisor/runsc/sandbox"
)

// cowVariant is a configuration that the copy-on-write tests run in.
type cowVariant struct {
	conf *config.Config

	// file is the file that the A-B writer keeps its buffer in, if not in
	// anonymous memory.
	file string

	// base is true for the variant of each platform that every case runs
	// in; the others run fewer.
	base bool
}

// writerArgs returns the A-B writer's arguments for a buffer of mib MiB
// rewritten at mibps MiB/s, after opts, in v.
func (v cowVariant) writerArgs(opts []string, mib, mibps string) []string {
	args := slices.Clone(opts)
	if v.file != "" {
		args = append(args, "-f", v.file)
	}
	return append(args, mib, mibps)
}

// cowVariants returns the variants of the copy-on-write tests for each
// platform: without application huge pages nor overlay (the base); with
// application huge pages, which write-protection arms and captures in 2 MiB
// units; and with the root filesystem's overlay in a file store, a private
// memory file that checkpoints save beside the application's, the A-B
// writer's buffer in a file of it.
func cowVariants(t *testing.T) map[string]cowVariant {
	vs := make(map[string]cowVariant)
	for name, conf := range configs(t, true /* noOverlay */) {
		base := *conf
		base.AppHugePages = false
		vs[name] = cowVariant{conf: &base, base: true}
		thp := *conf
		thp.AppHugePages = true
		vs[name+"-thp"] = cowVariant{conf: &thp}
		overlay := *conf
		overlay.AppHugePages = false
		filestore, err := os.MkdirTemp(testutil.TmpDir(), "filestore")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.RemoveAll(filestore) })
		if err := os.Chmod(filestore, 0777); err != nil {
			t.Fatal(err)
		}
		if err := overlay.Overlay2.Set("root:dir=" + filestore); err != nil {
			t.Fatal(err)
		}
		vs[name+"-overlay"] = cowVariant{conf: &overlay, file: "/abwriter.buf"}
	}
	return vs
}

// cowConf returns a copy of conf whose sandboxes track dirty pages with
// write-protection, verified, write checkpoints at writeRate bytes per second
// if it is not 0, and take copy-on-write checkpoints, verified, if cow is
// true, with captures disabled on the path brk.
func cowConf(t *testing.T, conf *config.Config, writeRate uint64, cow bool, brk config.DirtyTrackingBreak) *config.Config {
	c := precopyConf(conf, writeRate)
	if cow {
		c.CoW = config.CoWOn
		c.TestOnlyCoWVerify = config.DirtyTrackingVerifyHash
	}
	c.TestOnlyCoWBreak = brk
	return withRootDir(t, c)
}

// gap returns the longest time that abwriter was kept from running since it
// was last asked.
func (w *abwriter) gap() time.Duration {
	w.t.Helper()
	if err := w.cont.SignalContainer(unix.SIGUSR2, false /* all */); err != nil {
		w.t.Fatalf("error signaling abwriter: %v", err)
	}
	got, err := w.out.next(w.cont)
	if err != nil {
		w.t.Fatalf("abwriter did not report its longest gap: %v", err)
	}
	us, ok := strings.CutPrefix(got, "GAP ")
	if !ok {
		w.t.Fatalf("abwriter reported %q, want its longest gap", got)
	}
	n, err := strconv.ParseUint(us, 10, 64)
	if err != nil {
		w.t.Fatalf("abwriter reported %q: %v", got, err)
	}
	return time.Duration(n) * time.Microsecond
}

// cowABDeltas is the number of deltas that TestCheckpointCoWAB takes of each
// writer after its whole image, each of the one before.
const cowABDeltas = 5

// cowABSample is what TestCheckpointCoWAB measured of one checkpoint.
type cowABSample struct {
	// gap is the writer's longest gap during the checkpoint, and pause the
	// pause that the sandbox reported.
	gap, pause time.Duration
	// cow is the checkpoint's copy-on-write summary, nil if it had none.
	cow *summary.CoW
}

// cowABArm collects the samples of one arm of TestCheckpointCoWAB: the whole
// checkpoints, and the deltas.
type cowABArm struct {
	whole, deltas []cowABSample
}

// percentile returns the p-th percentile of ds, by nearest rank.
func percentile(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	ds = slices.Clone(ds)
	slices.Sort(ds)
	i := int(p/100*float64(len(ds))+0.5) - 1
	return ds[min(max(i, 0), len(ds)-1)]
}

// describeCoWAB sums up samples in one line: the gap, the pause and what is left of
// the gap beyond the pause, at p50 and the most; and of copy-on-write saves,
// the freeze, the longest pre-arm step, the pre-arm's wait for locks, the copy,
// and the longest staging wait.
func describeCoWAB(samples []cowABSample) string {
	var gaps, pauses, beyond, freezes, steps, lockWaits, copies, waits []time.Duration
	for _, s := range samples {
		gaps = append(gaps, s.gap)
		pauses = append(pauses, s.pause)
		beyond = append(beyond, s.gap-s.pause)
		if c := s.cow; c != nil {
			freezes = append(freezes, time.Duration(c.Freeze))
			steps = append(steps, time.Duration(c.PreArmLongestStep))
			lockWaits = append(lockWaits, time.Duration(c.PreArmLockWait))
			copies = append(copies, time.Duration(c.Copy))
			waits = append(waits, time.Duration(c.StagingLongestWait))
		}
	}
	ms := func(d time.Duration) string { return fmt.Sprintf("%.1f", float64(d)/float64(time.Millisecond)) }
	line := fmt.Sprintf("n=%d gap %s/%s pause %s/%s beyond %s/%s", len(samples), ms(percentile(gaps, 50)), ms(percentile(gaps, 100)), ms(percentile(pauses, 50)), ms(percentile(pauses, 100)), ms(percentile(beyond, 50)), ms(percentile(beyond, 100)))
	if len(freezes) != 0 {
		line += fmt.Sprintf(" freeze %s pre-arm-step %s/%s pre-arm-lock-wait %s/%s copy %s staging-wait %s", ms(percentile(freezes, 50)), ms(percentile(steps, 50)), ms(percentile(steps, 100)), ms(percentile(lockWaits, 50)), ms(percentile(lockWaits, 100)), ms(percentile(copies, 50)), ms(percentile(waits, 100)))
	}
	return line + " (ms, p50/max)"
}

// TestCheckpointCoWAB takes copy-on-write checkpoints of the A-B writer while
// it rewrites random pages of its 64 MiB at 1 to 200 MiB/s (at 50 MiB/s only
// in the variants other than the base, cowVariants), to the local disk and to
// a store that takes 16 MiB/s, a whole image (whose save point starts
// dirty tracking) and then deltas, each of the one before, with dirty tracking
// and the captured pages verified: every page that a checkpoint writes must be
// the page at its save point, and the images, restored, must pass the
// writer's check of every page. The writer's longest gap during each
// checkpoint, which is how long the checkpoint kept the sandbox from running,
// and the pause that the sandbox reports, are summed up per arm beside those
// of checkpoints that are not copy-on-write, which write their pages in the
// pause, in a few lines at the end: the sandboxes' own logs are kept quiet,
// so that the test's output stays small enough to be shown.
func TestCheckpointCoWAB(t *testing.T) {
	log.SetLevel(log.Info)
	defer log.SetLevel(log.Debug)
	var (
		mu   sync.Mutex
		arms = make(map[string]*cowABArm)
		keys []string
	)
	t.Cleanup(func() {
		slices.Sort(keys)
		for _, k := range keys {
			t.Logf("%s whole: %s", k, describeCoWAB(arms[k].whole))
			t.Logf("%s deltas: %s", k, describeCoWAB(arms[k].deltas))
		}
	})
	for name, v := range cowVariants(t) {
		rates := []int{1, 10, 50, 200}
		if !v.base {
			rates = []int{50}
		}
		for _, store := range []struct {
			name string
			rate uint64
		}{
			{"local", 0},
			{"16MiBps", 16 << 20},
		} {
			for _, rateMiB := range rates {
				for _, cow := range []bool{false, true} {
					key := fmt.Sprintf("%s/%s/%dMiBps/cow=%v", name, store.name, rateMiB, cow)
					t.Run(key, func(t *testing.T) {
						c := cowConf(t, v.conf, store.rate, cow, config.DirtyTrackingBreakNone)
						c.Debug, c.Strace, c.LogPackets = false, false, false
						w := startABWriter(t, c, v.writerArgs(nil, "64", fmt.Sprint(rateMiB))...)
						w.gap()
						var arm cowABArm
						take := func(parent string) (string, cowABSample) {
							t.Helper()
							var sum summary.Checkpoint
							image, err := w.checkpoint(sandbox.CheckpointOpts{ParentImagePath: parent, Summary: &sum})
							if err != nil {
								t.Fatalf("error checkpointing (parent %q): %v", parent, err)
							}
							s := cowABSample{gap: w.gap(), pause: time.Duration(sum.Save.Pause), cow: sum.CoW}
							checkCoWSummary(t, image, &sum, cow)
							return image, s
						}
						whole, s := take("")
						arm.whole = append(arm.whole, s)
						chain := []string{whole}
						for i := 0; i < cowABDeltas; i++ {
							delta, s := take(chain[len(chain)-1])
							arm.deltas = append(arm.deltas, s)
							chain = append(chain, delta)
						}
						mu.Lock()
						arms[key] = &arm
						keys = append(keys, key)
						mu.Unlock()

						w.restore(whole, nil)
						if got := w.check(); !strings.HasPrefix(got, "PASS ") {
							t.Errorf("abwriter's check after restoring the whole image: %s", got)
						}
						w.restore(chain[len(chain)-1], chain[:len(chain)-1])
						if got := w.check(); !strings.HasPrefix(got, "PASS ") {
							t.Errorf("abwriter's check after restoring the last delta: %s", got)
						}
					})
				}
			}
		}
	}
}

// checkCoWSummary checks that the summary of a checkpoint describes its
// copy-on-write save if cow is true, one that was not a fallback, that copied
// its memory and held at most the default staging cap and its reserve copied;
// and none otherwise.
func checkCoWSummary(t *testing.T, name string, sum *summary.Checkpoint, cow bool) {
	t.Helper()
	c := sum.CoW
	switch {
	case !cow && c != nil:
		t.Errorf("%s: the summary describes a copy-on-write save: %+v", name, *c)
	case !cow:
	case c == nil:
		t.Errorf("%s: the summary describes no copy-on-write save", name)
	case c.Fallback != "" || c.Copy <= 0 || c.Freeze <= 0 || c.PreArmSteps == 0 || c.StagingPeakBytes > (64+8)<<20:
		t.Errorf("%s: copy-on-write summary %+v: want no fallback, a copy, a freeze, a pre-arm, and a staging peak of at most 72 MiB", name, *c)
	default:
		t.Logf("%s: copy-on-write summary %+v", name, *c)
	}
}

// bootLogSince returns the lines that the sandboxes' boot logs wrote since
// start and that hold one of phrases, without their prefix.
func bootLogSince(t *testing.T, start time.Time, phrases ...string) []string {
	t.Helper()
	logs, err := filepath.Glob(filepath.Join(os.Getenv("TEST_UNDECLARED_OUTPUTS_DIR"), "*boot*"))
	if err != nil {
		t.Fatal(err)
	}
	// Lines start as "I1101 11:30:34.109107": the month, day and time, of
	// the local time zone.
	since := start.Format("0102 15:04:05.000000")
	var said []string
	for _, path := range logs {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(data), "\n") {
			if len(line) < 1+len(since) || line[1:1+len(since)] < since {
				continue
			}
			for _, phrase := range phrases {
				if strings.Contains(line, phrase) {
					said = append(said, line[1:1+len(since)]+" "+line[strings.Index(line, "]")+2:])
					break
				}
			}
		}
	}
	slices.Sort(said)
	return said
}

// release checkpoints the container without leaving it running, to a new
// image directory, and returns the directory. If abortAfter is not negative,
// it asks the release to abort abortAfter after it starts, and returns
// whether the abort was taken: the release may have written its pages
// already. It returns the release's summary too.
func (w *abwriter) release(abortAfter time.Duration) (string, bool, *summary.Checkpoint, error) {
	w.t.Helper()
	w.images++
	image := filepath.Join(w.dir, fmt.Sprint("image-", w.images))
	if err := os.Mkdir(image, 0755); err != nil {
		w.t.Fatal(err)
	}
	var (
		sum     summary.Checkpoint
		aborted bool
	)
	done := make(chan error, 1)
	go func() {
		done <- w.cont.Checkpoint(w.conf, image, sandbox.CheckpointOpts{Compression: statefile.CompressionLevelNone, Summary: &sum, Aborted: &aborted})
	}()
	if abortAfter < 0 {
		err := <-done
		if aborted {
			w.t.Errorf("the checkpoint's reply says its release was aborted; none was asked to")
		}
		return image, false, &sum, err
	}
	time.Sleep(abortAfter)
	// The release can be aborted once the sandbox begins it.
	for {
		err := w.cont.Sandbox.AbortRelease()
		if err == nil {
			err := <-done
			if !aborted {
				w.t.Errorf("the checkpoint's reply does not say that its release was aborted")
			}
			if w.cont.Sandbox.Checkpointed {
				w.t.Errorf("the sandbox is marked checkpointed although its release was aborted and it runs on")
			}
			return image, true, &sum, err
		}
		select {
		case err := <-done:
			return image, false, &sum, err
		case <-time.After(time.Millisecond):
		}
	}
}

// TestCheckpointCoWRelease releases the A-B writer, rewriting random pages of
// its 256 MiB at 50 MiB/s, with checkpoints that do not leave it running, to
// the local disk and to a store that takes 16 MiB/s, with dirty tracking and
// the captured pages verified. A copy-on-write release keeps the writer
// paused until its pages are written, then kills it; its image must pass the
// writer's check of every page once restored. A release asked to abort, at
// once (before its save point) or 300 ms in (while its pages are written),
// must resume the writer, which must pass its check running, and write an
// image that passes it restored. The writer's longest gap and the sandbox's
// lines on the release are logged beside those of a release that is not
// copy-on-write.
func TestCheckpointCoWRelease(t *testing.T) {
	for name, conf := range configs(t, true /* noOverlay */) {
		for _, store := range []struct {
			name string
			rate uint64
		}{
			{"local", 0},
			{"16MiBps", 16 << 20},
		} {
			for _, test := range []struct {
				name       string
				cow        bool
				abortAfter time.Duration
			}{
				{"release/cow=false", false, -1},
				{"release/cow=true", true, -1},
				{"abort-at-once", true, 0},
				{"abort-300ms", true, 300 * time.Millisecond},
			} {
				t.Run(fmt.Sprintf("%s/%s/%s", name, store.name, test.name), func(t *testing.T) {
					start := time.Now()
					w := startABWriter(t, cowConf(t, conf, store.rate, test.cow, config.DirtyTrackingBreakNone), "256", "50")
					w.gap()
					image, aborted, sum, err := w.release(test.abortAfter)
					if err != nil {
						t.Fatalf("error releasing: %v", err)
					}
					checkCoWSummary(t, "release", sum, test.cow)
					if c := sum.CoW; test.cow && c != nil && (c.Release == nil || c.Release.Aborted != aborted || aborted != (c.Release.ResumedAfterAbort != nil)) {
						t.Errorf("release summary %+v, aborted %t: want it to say whether it was aborted, and when it resumed if it was", c.Release, aborted)
					}
					if aborted {
						t.Logf("aborted; longest gap %v; the sandbox's lines: %v", w.gap(), releaseLines(t, start))
						if got := w.check(); !strings.HasPrefix(got, "PASS ") {
							t.Errorf("abwriter's check running after the aborted release: %s", got)
						}
					} else {
						if test.abortAfter >= 0 {
							t.Logf("not aborted: the release had written its pages")
						}
						t.Logf("released; the sandbox's lines: %v", releaseLines(t, start))
					}
					w.restore(image, nil)
					if got := w.check(); !strings.HasPrefix(got, "PASS ") {
						t.Errorf("abwriter's check after restoring the release's image: %s", got)
					}
				})
			}
		}
	}
}

// releaseLines returns the lines that the sandboxes' boot logs wrote since
// start on their saves' pauses and releases.
func releaseLines(t *testing.T, start time.Time) []string {
	return bootLogSince(t, start, "paused for", "Save point taken", "pre-armed", "Dirty tracking: armed", "Kernel save took", "copy-on-write save copied in", "Copy-on-write release", "Release asked")
}

// TestCheckpointCoWChurn takes copy-on-write checkpoints of the A-B writer
// while it churns memory as well (it allocates, fills and frees regions,
// discards pages with MADV_DONTNEED, and forks children that write their
// copies of its pages), so that pages are freed and reused while they are
// still to be copied, copying late so that its writes reach the pages before
// the copier does: a whole image and a delta of it, whose captures must be
// the memory of their save points and whose dirty tracking must have missed
// no write since the first, and whose restore must pass the writer's check.
// It runs in every variant (cowVariants), the writer's buffer in anonymous
// memory. As negative controls, in the base variant, with the captures before
// first writes or before decommits disabled, or with the arming of
// write-protection at the save point (and before it) disabled, the first
// checkpoint must find pages written without being captured.
func TestCheckpointCoWChurn(t *testing.T) {
	const storeRate = 16 << 20
	type control struct {
		// cow disables captures on a path, and arm the arming of
		// write-protection.
		cow config.DirtyTrackingBreak
		arm bool
	}
	for name, v := range cowVariants(t) {
		controls := []control{{}}
		if v.base {
			controls = append(controls, control{cow: config.DirtyTrackingBreakFault}, control{cow: config.DirtyTrackingBreakDecommit}, control{arm: true})
		}
		for _, ctl := range controls {
			label := ctl.cow.String()
			if ctl.arm {
				label = "arm"
			}
			t.Run(fmt.Sprintf("%s/%s", name, label), func(t *testing.T) {
				c := cowConf(t, v.conf, storeRate, true /* cow */, ctl.cow)
				c.TestOnlyCoWCopyDelay = 500 * time.Millisecond
				// Writes wait for the copier longer than it is delayed.
				c.CoWStagingWait = 5 * time.Second
				if ctl.arm {
					c.TestOnlyDirtyTrackingBreak = config.DirtyTrackingBreakArm
				}
				broken := ctl != control{}
				w := startABWriter(t, c, "-c", "64", "50")
				whole, err := w.checkpoint(sandbox.CheckpointOpts{})
				if broken {
					if err == nil || !strings.Contains(err.Error(), pgalloc.ErrCoWEscapes.Error()) {
						t.Errorf("checkpoint with %s disabled: got %v, want pages written without being captured", label, err)
					}
					return
				}
				if err != nil {
					t.Fatalf("error checkpointing: %v", err)
				}
				delta, err := w.checkpoint(sandbox.CheckpointOpts{ParentImagePath: whole})
				if err != nil {
					t.Fatalf("error checkpointing incrementally: %v", err)
				}
				w.restore(whole, nil)
				if got := w.check(); !strings.HasPrefix(got, "PASS ") {
					t.Errorf("abwriter's check after restoring the whole image: %s", got)
				}
				w.restore(delta, []string{whole})
				if got := w.check(); !strings.HasPrefix(got, "PASS ") {
					t.Errorf("abwriter's check after restoring the delta: %s", got)
				}
			})
		}
	}
}

// TestCheckpointCoWIOUring takes copy-on-write checkpoints of a program that
// submits io_uring no-ops without end, with io_uring enabled, copying late:
// the Sentry writes their completions into the ring after the save point,
// through the mapping it keeps, without marks, so a checkpoint is exact only
// if it copied the ring at its save point; a whole image, and a delta of it.
// As a negative control, with that copy disabled (--TESTONLY-cow-break=
// iouring), the first checkpoint must find pages written without being
// captured.
func TestCheckpointCoWIOUring(t *testing.T) {
	for name, v := range cowVariants(t) {
		if !v.base {
			continue
		}
		for _, brk := range []config.DirtyTrackingBreak{config.DirtyTrackingBreakNone, config.DirtyTrackingBreakIOUring} {
			t.Run(fmt.Sprintf("%s/%v", name, brk), func(t *testing.T) {
				c := cowConf(t, v.conf, 0 /* writeRate */, true /* cow */, brk)
				c.IOUring = true
				c.TestOnlyCoWCopyDelay = 500 * time.Millisecond
				// Writes wait for the copier longer than it is delayed.
				c.CoWStagingWait = 5 * time.Second
				w := startPrecopyApp(t, c, "uringloop")
				whole, err := w.checkpoint(sandbox.CheckpointOpts{})
				if brk != config.DirtyTrackingBreakNone {
					if err == nil || !strings.Contains(err.Error(), pgalloc.ErrCoWEscapes.Error()) {
						t.Errorf("checkpoint with the io_uring ring's copy disabled: got %v, want pages written without being captured", err)
					}
					return
				}
				if err != nil {
					t.Fatalf("error checkpointing: %v", err)
				}
				if _, err := w.checkpoint(sandbox.CheckpointOpts{ParentImagePath: whole}); err != nil {
					t.Fatalf("error checkpointing incrementally: %v", err)
				}
			})
		}
	}
}

// TestCheckpointCoWDuringLoad checkpoints the A-B writer copy-on-write while
// it is restored in the background from an image whose pages load at 8 MiB/s,
// its 64 MiB taking 8 s to load: a copy-on-write save point never waits for
// pages still loading. A delta, which reads only the pages written since the
// restore, all loaded, is copy-on-write as loading goes on. A whole checkpoint
// with a load wait waits for the pages it reads while the writer runs, within
// that wait, and fails as one whose wait expired when they take longer, the
// writer running on. A whole checkpoint without one, whose save point finds
// pages still loading, is saved without copy-on-write after all (its summary
// says "loading"), its pause waiting for them as any save's does. The writer
// then passes its check running, and every image restored passes it too.
func TestCheckpointCoWDuringLoad(t *testing.T) {
	for name, conf := range configs(t, true /* noOverlay */) {
		t.Run(name, func(t *testing.T) {
			c := cowConf(t, conf, 0 /* writeRate */, true /* cow */, config.DirtyTrackingBreakNone)
			c.TestOnlyRestoreReadRate = 8 << 20
			// Dirty tracking verification has restores wait for every page
			// to be loaded; the captures are still verified.
			c.DirtyTrackingVerify = config.DirtyTrackingVerifyOff
			w := startABWriter(t, c, "64", "10")
			parent, err := w.checkpoint(sandbox.CheckpointOpts{})
			if err != nil {
				t.Fatalf("error checkpointing: %v", err)
			}
			w.cont.Destroy()
			w.cont = w.newContainer()
			if err := w.cont.Restore(w.conf, parent, sandbox.RestoreOpts{Background: true}); err != nil {
				t.Fatalf("error restoring %s in the background: %v", parent, err)
			}

			// A delta of the image being loaded reads only what was written
			// since, which has loaded: copy-on-write, loading going on.
			var deltaSum summary.Checkpoint
			delta, err := w.checkpoint(sandbox.CheckpointOpts{ParentImagePath: parent, Summary: &deltaSum})
			if err != nil {
				t.Fatalf("error checkpointing a delta during loading: %v", err)
			}
			checkCoWSummary(t, "delta during loading", &deltaSum, true /* cow */)

			// A whole checkpoint whose load wait is shorter than loading fails
			// as its wait expires, the writer running on.
			start := time.Now()
			_, err = w.checkpoint(sandbox.CheckpointOpts{LoadWait: 500 * time.Millisecond})
			if err == nil || !strings.Contains(err.Error(), pgalloc.ErrLoadWaitExpired.Error()) {
				t.Fatalf("whole checkpoint with a load wait during loading: %v, want %q", err, pgalloc.ErrLoadWaitExpired)
			}
			if took := time.Since(start); took > 10*time.Second {
				t.Errorf("whole checkpoint with a load wait of 500ms failed after %v", took)
			}

			// A whole checkpoint without one finds pages still loading at its
			// save point: saved without copy-on-write. (The writer's check,
			// which reads every page, would load them: it comes after.)
			var wholeSum summary.Checkpoint
			whole, err := w.checkpoint(sandbox.CheckpointOpts{Summary: &wholeSum})
			if err != nil {
				t.Fatalf("error checkpointing whole during loading: %v", err)
			}
			if c := wholeSum.CoW; c == nil || c.Fallback != "loading" {
				t.Errorf("whole checkpoint during loading: copy-on-write summary %+v, want a fallback for loading", c)
			}
			if got := w.check(); !strings.HasPrefix(got, "PASS ") {
				t.Errorf("abwriter's check running after the checkpoints during loading: %s", got)
			}

			w.restore(delta, []string{parent})
			if got := w.check(); !strings.HasPrefix(got, "PASS ") {
				t.Errorf("abwriter's check after restoring the delta taken during loading: %s", got)
			}
			w.restore(whole, nil)
			if got := w.check(); !strings.HasPrefix(got, "PASS ") {
				t.Errorf("abwriter's check after restoring the whole image taken during loading: %s", got)
			}
		})
	}
}
