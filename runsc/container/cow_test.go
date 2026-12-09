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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"
	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/sentry/control/controlapi"
	"gvisor.dev/gvisor/pkg/sentry/pgalloc"
	"gvisor.dev/gvisor/pkg/sentry/state/summary"
	"gvisor.dev/gvisor/pkg/state/statefile"
	"gvisor.dev/gvisor/pkg/sync"
	"gvisor.dev/gvisor/pkg/test/testutil"
	"gvisor.dev/gvisor/runsc/config"
	"gvisor.dev/gvisor/runsc/sandbox"
	"gvisor.dev/gvisor/runsc/specutils"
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

// gap returns the longest time that abwriter's ticker process was kept from
// running since abwriter was last asked.
func (w *abwriter) gap() time.Duration {
	w.t.Helper()
	process, _ := w.gaps()
	return process
}

// gaps returns the longest times that abwriter's ticker process and its
// ticker thread, which shares its memory manager, were kept from running since
// abwriter was last asked.
func (w *abwriter) gaps() (process, thread time.Duration) {
	w.t.Helper()
	if err := w.cont.SignalContainer(unix.SIGUSR2, false /* all */); err != nil {
		w.t.Fatalf("error signaling abwriter: %v", err)
	}
	got, err := w.out.next(w.cont)
	if err != nil {
		w.t.Fatalf("abwriter did not report its longest gap: %v", err)
	}
	us, ok := strings.CutPrefix(got, "GAP ")
	fields := strings.Fields(us)
	// The trace build's abwriter reports each ticker's gap with its wall
	// times: process gap, start, end, ticker pid, thread gap, start, end.
	if !ok || len(fields) < 5 {
		w.t.Fatalf("abwriter reported %q, want its longest gaps", got)
	}
	var gaps [2]time.Duration
	for i, f := range []string{fields[0], fields[4]} {
		n, err := strconv.ParseUint(f, 10, 64)
		if err != nil {
			w.t.Fatalf("abwriter reported %q: %v", got, err)
		}
		gaps[i] = time.Duration(n) * time.Microsecond
	}
	return gaps[0], gaps[1]
}

// gapTrace returns abwriter's whole report of its longest gaps, with their
// wall times, since it was last asked.
func (w *abwriter) gapTrace() string {
	w.t.Helper()
	if err := w.cont.SignalContainer(unix.SIGUSR2, false /* all */); err != nil {
		w.t.Fatalf("error signaling abwriter: %v", err)
	}
	got, err := w.out.next(w.cont)
	if err != nil {
		w.t.Fatalf("abwriter did not report its longest gap: %v", err)
	}
	return got
}

// TestCheckpointCoWGapTrace is the trace build's: it takes live checkpoints,
// copy-on-write and not, of the A-B writer, without verification, as alasio
// takes them, with the sandbox held to 2 CPUs by its cgroup or not, and logs
// for each the writers' longest gaps with their wall times and the
// checkpoint's summary, which the Sentry's trace lines (cowtrace) are read
// against. It fails at the end, so that its logs are kept.
func TestCheckpointCoWGapTrace(t *testing.T) {
	log.SetLevel(log.Info)
	defer log.SetLevel(log.Debug)
	for name, conf := range configs(t, true /* noOverlay */) {
		for _, arm := range []struct {
			mib, rate, cpus int
		}{
			{64, 10, 0},
			{1024, 200, 0},
			{1024, 200, 2},
			{1024, 500, 2},
		} {
			for _, cow := range []bool{false, true} {
				key := fmt.Sprintf("%s/%dMiB/%dMiBps/cpus%d/cow=%v", name, arm.mib, arm.rate, arm.cpus, cow)
				t.Run(key, func(t *testing.T) {
					base := *conf
					base.AppHugePages = false
					c := cowConf(t, &base, 0, cow, config.DirtyTrackingBreakNone)
					c.DirtyTrackingVerify = config.DirtyTrackingVerifyOff
					c.TestOnlyCoWVerify = config.DirtyTrackingVerifyOff
					c.Debug, c.Strace, c.LogPackets = false, false, false
					precopyAppCPUs = arm.cpus
					defer func() { precopyAppCPUs = 0 }()
					w := startABWriter(t, c, fmt.Sprint(arm.mib), fmt.Sprint(arm.rate))
					w.gapTrace()
					parent := ""
					for i := 0; i < 8; i++ {
						var sum summary.Checkpoint
						start := time.Now()
						image, err := w.checkpoint(sandbox.CheckpointOpts{ParentImagePath: parent, Summary: &sum})
						end := time.Now()
						if err != nil {
							t.Logf("COWTRACE-FAILED %s %d: %v", key, i, err)
							break
						}
						rest := w.gapTrace()
						saveJSON, _ := json.Marshal(sum.Save)
						cowJSON, _ := json.Marshal(sum.CoW)
						t.Logf("COWTRACE-SAMPLE %s %d gap=[%s] call=[%d %d] cpu=[%s] save=%s cow=%s", key, i, rest, start.UnixMicro(), end.UnixMicro(), precopyAppCPUStat(), saveJSON, cowJSON)
						parent = image
						// Leave the writer a second between checkpoints.
						time.Sleep(time.Second)
						w.gapTrace()
					}
				})
			}
		}
	}
	t.Errorf("trace build: failing so that the logs are kept")
}

// hugeCaptures returns true if the sandboxes of conf back application memory
// with huge pages, as the loader decides from the host's transparent huge
// page settings (boot.createMemoryFile): a copy-on-write save then captures
// 2 MiB at each first write, and a writer that outpaces the store can fill
// the staging and its reserve.
func hugeCaptures(t *testing.T, conf *config.Config) bool {
	t.Helper()
	if !conf.AppHugePages {
		return false
	}
	selected := func(name string) string {
		data, err := os.ReadFile(filepath.Join("/sys/kernel/mm/transparent_hugepage", name))
		if err != nil {
			return ""
		}
		_, after, ok := strings.Cut(string(data), "[")
		if !ok {
			return ""
		}
		value, _, _ := strings.Cut(after, "]")
		return value
	}
	switch selected("shmem_enabled") {
	case "always", "within_size", "force":
		return true
	case "advise":
		switch selected("defrag") {
		case "always", "defer", "never":
			return true
		}
	}
	return false
}

// cowABDeltas is the number of deltas that TestCheckpointCoWAB takes of each
// writer after its whole image, each of the one before.
const cowABDeltas = 5

// cowABSample is what TestCheckpointCoWAB measured of one checkpoint.
type cowABSample struct {
	// gap is the writer's ticker process's longest gap during the
	// checkpoint, threadGap its ticker thread's, which waits for what the
	// writer's own faults wait for, and pause the pause that the sandbox
	// reported.
	gap, threadGap, pause time.Duration
	// cow is the checkpoint's copy-on-write summary, nil if it had none.
	cow *summary.CoW
}

// cowABArm collects the samples of one arm of TestCheckpointCoWAB: the whole
// checkpoints, and the deltas; and whether a checkpoint failed on its staging
// (stagingFull), which ends the arm.
type cowABArm struct {
	whole, deltas []cowABSample
	stagingFull   bool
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

// describeCoWAB sums up samples in one line: the gap of the ticker process,
// that of the ticker thread, the pause and what is left of each gap beyond the
// pause, at p50 and the most; and of copy-on-write saves, the freeze, the
// longest pre-arm step, the pre-arm's wait for locks, the copy, and the
// longest staging wait.
func describeCoWAB(samples []cowABSample) string {
	var gaps, threadGaps, pauses, beyond, threadBeyond, freezes, steps, lockWaits, copies, waits []time.Duration
	for _, s := range samples {
		gaps = append(gaps, s.gap)
		threadGaps = append(threadGaps, s.threadGap)
		pauses = append(pauses, s.pause)
		beyond = append(beyond, s.gap-s.pause)
		threadBeyond = append(threadBeyond, s.threadGap-s.pause)
		if c := s.cow; c != nil {
			freezes = append(freezes, time.Duration(c.Freeze))
			steps = append(steps, time.Duration(c.PreArmLongestStep))
			lockWaits = append(lockWaits, time.Duration(c.PreArmLockWait))
			copies = append(copies, time.Duration(c.Copy))
			waits = append(waits, time.Duration(c.StagingLongestWait))
		}
	}
	ms := func(d time.Duration) string { return fmt.Sprintf("%.1f", float64(d)/float64(time.Millisecond)) }
	line := fmt.Sprintf("n=%d gap %s/%s thread-gap %s/%s pause %s/%s beyond %s/%s thread-beyond %s/%s", len(samples), ms(percentile(gaps, 50)), ms(percentile(gaps, 100)), ms(percentile(threadGaps, 50)), ms(percentile(threadGaps, 100)), ms(percentile(pauses, 50)), ms(percentile(pauses, 100)), ms(percentile(beyond, 50)), ms(percentile(beyond, 100)), ms(percentile(threadBeyond, 50)), ms(percentile(threadBeyond, 100)))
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
// writer's check of every page. The longest gaps of the writer's ticker
// process and of its ticker thread during each checkpoint, which are how long
// the checkpoint kept the sandbox, and the writer's own memory manager, from
// running, and the pause that the sandbox reports, are summed up per arm
// beside those of checkpoints that are not copy-on-write, which write their
// pages in the pause, in a few lines at the end: the sandboxes' own logs are
// kept quiet, so that the test's output stays small enough to be shown. Where
// application memory is backed by huge pages (hugeCaptures), a copy-on-write
// checkpoint whose writer outpaces its store may fail on its staging, as a
// live save may, and the next one saves what it would have: that ends its arm,
// which says so, and an arm whose first checkpoint failed so checks the writer
// running on instead, its memory intact; the arms ended so are counted.
// Elsewhere every checkpoint must succeed.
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
		endedAtWhole := 0
		for _, k := range keys {
			if arms[k].stagingFull && len(arms[k].whole) == 0 {
				endedAtWhole++
			}
			t.Logf("%s whole: %s", k, describeCoWAB(arms[k].whole))
			t.Logf("%s deltas: %s", k, describeCoWAB(arms[k].deltas))
			if arms[k].stagingFull {
				t.Logf("%s: a checkpoint failed on its staging, which ended the arm", k)
			}
		}
		t.Logf("%d of %d arms ended at their first checkpoint, which failed on its staging", endedAtWhole, len(keys))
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
						// A live copy-on-write save that captures
						// huge pages, whose writer outpaces its store,
						// may fill its staging and its reserve, and
						// fail (pgalloc.ErrCoWStagingFull): the next
						// one saves what it would have. That ends the
						// arm, whose checkpoints so far are still
						// checked.
						outpaced := cow && store.rate != 0 && uint64(rateMiB)<<20 > store.rate && hugeCaptures(t, c)
						take := func(parent string) (string, cowABSample, bool) {
							t.Helper()
							var sum summary.Checkpoint
							image, err := w.checkpoint(sandbox.CheckpointOpts{ParentImagePath: parent, Summary: &sum})
							if err != nil {
								if outpaced && strings.Contains(err.Error(), pgalloc.ErrCoWStagingFull.Error()) {
									t.Logf("checkpoint (parent %q) failed on its staging, its writer outpacing its store: %v", parent, err)
									arm.stagingFull = true
									return "", cowABSample{}, false
								}
								t.Fatalf("error checkpointing (parent %q): %v", parent, err)
							}
							gap, threadGap := w.gaps()
							s := cowABSample{gap: gap, threadGap: threadGap, pause: time.Duration(sum.Save.Pause), cow: sum.CoW}
							checkCoWSummary(t, image, &sum, cow)
							return image, s, true
						}
						whole, s, ok := take("")
						chain := []string{whole}
						if ok {
							arm.whole = append(arm.whole, s)
							for i := 0; i < cowABDeltas; i++ {
								delta, s, ok := take(chain[len(chain)-1])
								if !ok {
									break
								}
								arm.deltas = append(arm.deltas, s)
								chain = append(chain, delta)
							}
						}
						mu.Lock()
						arms[key] = &arm
						keys = append(keys, key)
						mu.Unlock()
						if !ok {
							// The first checkpoint failed: it wrote no
							// image to restore, but the writer must run
							// on, its memory intact.
							if len(arm.whole) == 0 {
								if got := w.check(); !strings.HasPrefix(got, "PASS ") {
									t.Errorf("abwriter's check running after its first checkpoint failed on its staging: %s", got)
								}
							}
							return
						}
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
// image that passes it restored; or, as the live save it then is, where
// application memory is backed by huge pages (hugeCaptures), fail on its
// staging if the writer outpaces the store by more than the staging holds,
// the container running on without an image. The writer's longest gap and
// the sandbox's lines on the release are logged beside those of a release
// that is not copy-on-write.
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
					c := cowConf(t, conf, store.rate, test.cow, config.DirtyTrackingBreakNone)
					w := startABWriter(t, c, "256", "50")
					w.gap()
					image, aborted, sum, err := w.release(test.abortAfter)
					// An aborted release goes on as a live save,
					// which fails rather than hold its resumed
					// writer on the store without bound, if the
					// writer outpaces the store by more than the
					// staging holds, as it does with huge pages:
					// the container runs on, without an image.
					imageFailed := aborted && store.rate != 0 && hugeCaptures(t, c) && errors.Is(err, sandbox.ErrAbortedReleaseFailed) && strings.Contains(err.Error(), pgalloc.ErrCoWStagingFull.Error())
					if err != nil && !imageFailed {
						t.Fatalf("error releasing: %v", err)
					}
					if imageFailed {
						t.Logf("aborted; its image then failed on its staging, as a live save's may: %v", err)
						if got := w.check(); !strings.HasPrefix(got, "PASS ") {
							t.Errorf("abwriter's check running after the aborted release: %s", got)
						}
						return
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

// cowSaveLines returns the lines that the sandboxes' boot logs wrote since
// start on their copy-on-write saves.
func cowSaveLines(t *testing.T, start time.Time) []string {
	return bootLogSince(t, start, "copy-on-write save point", "copy-on-write save copied in", "Copy-on-write", "copy-on-write save:", "Release", "io_uring", "paused for")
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
// memory. In the base variant, it also runs as outside tests: the copier
// starting at once, to the local disk, writes waiting --cow-staging-wait's
// default. As negative controls, in the base variant, with the captures before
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
		// defaults runs the copier at once, writes waiting
		// --cow-staging-wait's default, as outside tests.
		defaults bool
	}
	for name, v := range cowVariants(t) {
		controls := []control{{}}
		if v.base {
			controls = append(controls, control{defaults: true}, control{cow: config.DirtyTrackingBreakFault}, control{cow: config.DirtyTrackingBreakDecommit}, control{arm: true})
		}
		for _, ctl := range controls {
			label := ctl.cow.String()
			switch {
			case ctl.arm:
				label = "arm"
			case ctl.defaults:
				label = "default-wait"
			}
			t.Run(fmt.Sprintf("%s/%s", name, label), func(t *testing.T) {
				rate := uint64(storeRate)
				if ctl.defaults {
					rate = 0
				}
				c := cowConf(t, v.conf, rate, true /* cow */, ctl.cow)
				if !ctl.defaults {
					c.TestOnlyCoWCopyDelay = 500 * time.Millisecond
					// Writes wait for the copier longer than it is
					// delayed.
					c.CoWStagingWait = 5 * time.Second
				}
				if ctl.arm {
					c.TestOnlyDirtyTrackingBreak = config.DirtyTrackingBreakArm
				}
				broken := ctl.cow != config.DirtyTrackingBreakNone || ctl.arm
				rateMiB := "50"
				if broken {
					// Writes capture the 64 KiB units around them: few of
					// them leave most pages for the disabled path to miss.
					rateMiB = "1"
				}
				w := startABWriter(t, c, "-c", "64", rateMiB)
				start := time.Now()
				whole, err := w.checkpoint(sandbox.CheckpointOpts{})
				if broken {
					if err == nil || !strings.Contains(err.Error(), pgalloc.ErrCoWEscapes.Error()) {
						t.Errorf("checkpoint with %s disabled: got %v, want pages written without being captured; the sandbox's lines: %v", label, err, cowSaveLines(t, start))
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
				// completed returns the no-ops that uringloop completed.
				completed := func() uint64 {
					t.Helper()
					if err := w.cont.SignalContainer(unix.SIGUSR1, false /* all */); err != nil {
						t.Fatalf("error signaling uringloop: %v", err)
					}
					got, err := w.out.next(w.cont)
					if err != nil {
						t.Fatalf("uringloop did not report: %v", err)
					}
					n, ok := strings.CutPrefix(got, "COMPLETED ")
					if !ok {
						t.Fatalf("uringloop reported %q, want its completions", got)
					}
					v, err := strconv.ParseUint(n, 10, 64)
					if err != nil {
						t.Fatalf("uringloop reported %q: %v", got, err)
					}
					return v
				}
				before := completed()
				start := time.Now()
				whole, err := w.checkpoint(sandbox.CheckpointOpts{})
				// The Sentry wrote completions while the checkpoint copied.
				if after := completed(); after < before+100 {
					t.Errorf("uringloop completed %d no-ops during the checkpoint, want many", after-before)
				}
				if brk != config.DirtyTrackingBreakNone {
					if err == nil || !strings.Contains(err.Error(), pgalloc.ErrCoWEscapes.Error()) {
						t.Errorf("checkpoint with the io_uring ring's copy disabled: got %v, want pages written without being captured; the sandbox's lines: %v", err, cowSaveLines(t, start))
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

// pwriterWritten returns the 64 KiB chunks that pwriter, which w runs, wrote
// (or read) since it was ready.
func pwriterWritten(t *testing.T, w *abwriter) uint64 {
	t.Helper()
	if err := w.cont.SignalContainer(unix.SIGUSR1, false /* all */); err != nil {
		t.Fatalf("error signaling pwriter: %v", err)
	}
	got, err := w.out.next(w.cont)
	if err != nil {
		t.Fatalf("pwriter did not report: %v", err)
	}
	n, ok := strings.CutPrefix(got, "WRITTEN ")
	if !ok {
		t.Fatalf("pwriter reported %q, want what it wrote", got)
	}
	v, err := strconv.ParseUint(n, 10, 64)
	if err != nil {
		t.Fatalf("pwriter reported %q: %v", got, err)
	}
	return v
}

// checkpointPWriter takes copy-on-write checkpoints of pwriter, which w runs
// with the captures of brk disabled, copying late, and checks that pwriter
// wrote during the first: a whole image, and a delta of it; or, if brk is not
// DirtyTrackingBreakNone, that the first finds pages written without being
// captured.
func checkpointPWriter(t *testing.T, w *abwriter, brk config.DirtyTrackingBreak) {
	t.Helper()
	before := pwriterWritten(t, w)
	start := time.Now()
	whole, err := w.checkpoint(sandbox.CheckpointOpts{})
	// pwriter wrote while the checkpoint copied.
	if after := pwriterWritten(t, w); after < before+100 {
		t.Errorf("pwriter wrote %d chunks during the checkpoint, want many", after-before)
	}
	if brk != config.DirtyTrackingBreakNone {
		if err == nil || !strings.Contains(err.Error(), pgalloc.ErrCoWEscapes.Error()) {
			t.Errorf("checkpoint with the copies of %v disabled: got %v, want pages written without being captured; the sandbox's lines: %v", brk, err, cowSaveLines(t, start))
		}
		return
	}
	if err != nil {
		t.Fatalf("error checkpointing: %v", err)
	}
	if _, err := w.checkpoint(sandbox.CheckpointOpts{ParentImagePath: whole}); err != nil {
		t.Fatalf("error checkpointing incrementally: %v", err)
	}
}

// TestCheckpointCoWTmpfs takes copy-on-write checkpoints of a program that
// rewrites a file of the root filesystem's overlay with write system calls,
// 64 KiB at a time, the overlay's file store a private memory file on disk,
// copying late: the overlay's tmpfs writes the file through the memory file's
// host file, which checkpoints copy the pages before (its tmpfs mark); a whole
// image, and a delta of it. As a negative control, with those copies disabled
// (--TESTONLY-cow-break=tmpfs), the first checkpoint must find pages written
// without being captured.
func TestCheckpointCoWTmpfs(t *testing.T) {
	for name, v := range cowVariants(t) {
		if v.file == "" {
			// The variants with an overlay file store.
			continue
		}
		for _, brk := range []config.DirtyTrackingBreak{config.DirtyTrackingBreakNone, config.DirtyTrackingBreakTmpfs} {
			t.Run(fmt.Sprintf("%s/%v", name, brk), func(t *testing.T) {
				c := cowConf(t, v.conf, 0 /* writeRate */, true /* cow */, brk)
				c.TestOnlyCoWCopyDelay = 500 * time.Millisecond
				// Writes wait for the copier longer than it is delayed.
				c.CoWStagingWait = 5 * time.Second
				checkpointPWriter(t, startPrecopyApp(t, c, "pwriter", "/pwriter.file", "16"), brk)
			})
		}
	}
}

// TestCheckpointCoWMapInternal takes copy-on-write checkpoints of a program
// that reads a file into a buffer of anonymous memory with read system calls,
// 64 KiB at a time, and never writes the buffer itself, copying late: the
// Sentry writes the buffer through its internal mappings, which checkpoints
// copy the pages before (its mapinternal mark); a whole image, and a delta of
// it. As a negative control, with those copies disabled
// (--TESTONLY-cow-break=mapinternal), the first checkpoint must find pages
// written without being captured.
func TestCheckpointCoWMapInternal(t *testing.T) {
	for name, v := range cowVariants(t) {
		if !v.base {
			continue
		}
		for _, brk := range []config.DirtyTrackingBreak{config.DirtyTrackingBreakNone, config.DirtyTrackingBreakMapInternal} {
			t.Run(fmt.Sprintf("%s/%v", name, brk), func(t *testing.T) {
				c := cowConf(t, v.conf, 0 /* writeRate */, true /* cow */, brk)
				c.TestOnlyCoWCopyDelay = 500 * time.Millisecond
				// Writes wait for the copier longer than it is delayed.
				c.CoWStagingWait = 5 * time.Second
				// The file is in the spec's tmpfs at /etc.
				checkpointPWriter(t, startPrecopyApp(t, c, "pwriter", "-r", "/etc/pwriter.file", "16"), brk)
			})
		}
	}
}

// TestCheckpointCoWAbortExitStatus checks that runsc checkpoint, the binary,
// exits with status 3 for a copy-on-write release that was aborted and whose
// image is written, and 4 for one whose image then failed, the container
// running on in both cases.
func TestCheckpointCoWAbortExitStatus(t *testing.T) {
	for name, v := range cowVariants(t) {
		if !v.base {
			continue
		}
		for _, fail := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fail=%t", name, fail), func(t *testing.T) {
				c := cowConf(t, v.conf, 0 /* writeRate */, true /* cow */, config.DirtyTrackingBreakNone)
				// The copy outlasts the abort.
				c.TestOnlyCoWCopyDelay = 2 * time.Second
				c.CoWStagingWait = 5 * time.Second
				if fail {
					c.TestOnlyCoWCopy = config.CoWCopyFail
				}
				w := startABWriter(t, c, "64", "10")
				image := filepath.Join(w.dir, "image")
				cmd := exec.Command(specutils.ExePath, append(c.ToFlags(), "checkpoint", "--image-path", image, "--compression=none", w.cont.ID)...)
				var out strings.Builder
				cmd.Stdout, cmd.Stderr = &out, &out
				if err := cmd.Start(); err != nil {
					t.Fatalf("starting runsc checkpoint: %v", err)
				}
				done := make(chan error, 1)
				go func() { done <- cmd.Wait() }()
				for {
					if err := w.cont.Sandbox.AbortRelease(); err == nil {
						break
					}
					select {
					case err := <-done:
						t.Fatalf("runsc checkpoint ended (%v) before its release could be aborted: %s", err, out.String())
					case <-time.After(time.Millisecond):
					}
				}
				want := 3
				if fail {
					want = 4
				}
				var exitErr *exec.ExitError
				if err := <-done; !errors.As(err, &exitErr) || exitErr.ExitCode() != want {
					t.Errorf("runsc checkpoint of an aborted release: %v, want exit status %d: %s", err, want, out.String())
				}
				if got := w.check(); !strings.HasPrefix(got, "PASS ") {
					t.Errorf("abwriter's check running after the aborted release: %s", got)
				}
			})
		}
	}
}

// TestCheckpointAbortReleaseCoWOff checks that an abort of a release is
// refused apart in a sandbox that does not take copy-on-write checkpoints,
// whose releases cannot be aborted: Sandbox.AbortRelease fails with ErrCoWOff,
// and runsc checkpoint --abort-release, the binary, exits with status 6;
// whereas in one that does, with no release under way, the abort fails
// otherwise. The container runs on either way.
func TestCheckpointAbortReleaseCoWOff(t *testing.T) {
	for name, v := range cowVariants(t) {
		if !v.base {
			continue
		}
		for _, cow := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cow=%t", name, cow), func(t *testing.T) {
				c := cowConf(t, v.conf, 0 /* writeRate */, cow, config.DirtyTrackingBreakNone)
				w := startABWriter(t, c, "64", "10")
				err := w.cont.Sandbox.AbortRelease()
				if err == nil {
					t.Fatalf("AbortRelease with no release under way succeeded")
				}
				if got := errors.Is(err, sandbox.ErrCoWOff); got != !cow {
					t.Errorf("AbortRelease: %v; ErrCoWOff %t, want %t", err, got, !cow)
				}
				cmd := exec.Command(specutils.ExePath, append(c.ToFlags(), "checkpoint", "--abort-release", w.cont.ID)...)
				out, err := cmd.CombinedOutput()
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) {
					t.Fatalf("runsc checkpoint --abort-release with no release under way: %v, want it to fail: %s", err, out)
				}
				if got := exitErr.ExitCode() == 6; got != !cow {
					t.Errorf("runsc checkpoint --abort-release: exit status %d, want 6: %t: %s", exitErr.ExitCode(), !cow, out)
				}
				if got := w.check(); !strings.HasPrefix(got, "PASS ") {
					t.Errorf("abwriter's check after the refused abort: %s", got)
				}
			})
		}
	}
}

// cowSocketListener runs test_app's save/restore listener in a container with
// conf, on a socket that copy-on-write checkpoints are given.
type cowSocketListener struct {
	t       *testing.T
	conf    *config.Config
	cont    *Container
	dir     string
	logPath string
	opts    sandbox.CheckpointOpts
	images  int
}

// startCoWSocketListener starts a cowSocketListener with conf.
func startCoWSocketListener(t *testing.T, conf *config.Config) *cowSocketListener {
	t.Helper()
	app, err := testutil.FindFile("test/cmd/test_app/test_app")
	if err != nil {
		t.Fatalf("error finding test_app: %v", err)
	}
	dir, err := os.MkdirTemp(testutil.TmpDir(), "cow-socket")
	if err != nil {
		t.Fatalf("os.MkdirTemp failed: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	if err := os.Chmod(dir, 0777); err != nil {
		t.Fatal(err)
	}
	l := &cowSocketListener{t: t, conf: conf, dir: dir, logPath: filepath.Join(dir, "requests")}
	logFile, err := createWriteableOutputFile(l.logPath)
	if err != nil {
		t.Fatalf("error creating the listener's log: %v", err)
	}
	t.Cleanup(func() { logFile.Close() })
	// In a tmpfs of the sandbox's own: a path under the test's directory may
	// be longer than a Unix socket's may be.
	socket := "/save-restore/listener.sock"
	spec := testutil.NewSpecWithArgs(app, "save-restore-listener", "--socket", socket, "--log", l.logPath)
	spec.Mounts = append(spec.Mounts, specs.Mount{Destination: "/save-restore", Type: "tmpfs", Source: "tmpfs"})
	_, bundleDir, cleanup, err := testutil.SetupContainer(spec, conf)
	if err != nil {
		t.Fatalf("error setting up container: %v", err)
	}
	t.Cleanup(cleanup)
	l.cont, err = New(conf, Args{ID: testutil.RandomContainerID(), Spec: spec, BundleDir: bundleDir})
	if err != nil {
		t.Fatalf("error creating container: %v", err)
	}
	t.Cleanup(func() { l.cont.Destroy() })
	if err := l.cont.Start(conf); err != nil {
		t.Fatalf("error starting container: %v", err)
	}
	if err := waitForFileNotEmpty(logFile); err != nil {
		t.Fatalf("the listener did not start: %v", err)
	}
	l.opts = sandbox.CheckpointOpts{
		Compression:                statefile.CompressionLevelNone,
		SaveRestoreExecSocket:      socket,
		SaveRestoreExecTimeout:     controlapi.DefaultSaveRestoreExecTimeout,
		SaveRestoreExecSaveTimeout: 30 * time.Second,
		SaveRestoreExecContainerID: l.cont.ID,
	}
	return l
}

// log returns what the listener was asked.
func (l *cowSocketListener) log() string {
	l.t.Helper()
	got, err := os.ReadFile(l.logPath)
	if err != nil {
		l.t.Fatalf("error reading the listener's log: %v", err)
	}
	return string(got)
}

// startCheckpoint starts a checkpoint of the listener with opts, to a new image
// directory, and returns a channel that receives its error.
func (l *cowSocketListener) startCheckpoint(opts sandbox.CheckpointOpts) <-chan error {
	l.t.Helper()
	l.images++
	image := filepath.Join(l.dir, fmt.Sprint("image-", l.images))
	if err := os.Mkdir(image, 0755); err != nil {
		l.t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- l.cont.Checkpoint(l.conf, image, opts)
	}()
	return done
}

// awaitLog waits until the listener's log is want, and fails the test if it
// is not after timeout, or if done receives first.
func (l *cowSocketListener) awaitLog(want string, done <-chan error) {
	l.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if l.log() == want {
			return
		}
		select {
		case err := <-done:
			l.t.Fatalf("the checkpoint ended (%v) before the listener was asked %q: its log is %q", err, want, l.log())
		default:
		}
	}
	l.t.Fatalf("the listener's log is %q, want %q", l.log(), want)
}

// TestCheckpointCoWSaveRestoreSocket checks that a copy-on-write checkpoint
// tells the save/restore socket to resume as the container's tasks resume, at
// the save point of one that leaves it running and at the abort of an aborted
// release, while their memory is still being written, rather than once it is
// written; and that it does even if the checkpoint then fails, as the
// container runs on: an aborted release whose image fails says that it was
// aborted, the container running, and does not mark it checkpointed.
func TestCheckpointCoWSaveRestoreSocket(t *testing.T) {
	for name, v := range cowVariants(t) {
		if !v.base {
			continue
		}
		for _, fail := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fail=%t", name, fail), func(t *testing.T) {
				c := cowConf(t, v.conf, 0 /* writeRate */, true /* cow */, config.DirtyTrackingBreakNone)
				// The copy outlasts the test's waits for the resume.
				c.TestOnlyCoWCopyDelay = 3 * time.Second
				c.CoWStagingWait = 5 * time.Second
				if fail {
					c.TestOnlyCoWCopy = config.CoWCopyFail
				}
				l := startCoWSocketListener(t, c)

				// Leaving the container running: resumed at the save point.
				leaveRunning := l.opts
				leaveRunning.Resume = true
				done := l.startCheckpoint(leaveRunning)
				l.awaitLog("listening\nsave leave-running\nresume\n", done)
				if err := <-done; fail != (err != nil) {
					t.Errorf("checkpoint leaving the container running: %v, want an error: %t", err, fail)
				}

				// A release, aborted while its memory is written: resumed at
				// the abort. (The checkpoint above marked the sandbox
				// checkpointed if it succeeded.)
				l.cont.Sandbox.Checkpointed = false
				var aborted bool
				release := l.opts
				release.Aborted = &aborted
				done = l.startCheckpoint(release)
				for {
					if err := l.cont.Sandbox.AbortRelease(); err == nil {
						break
					}
					select {
					case err := <-done:
						t.Fatalf("the release ended (%v) before it could be aborted", err)
					case <-time.After(time.Millisecond):
					}
				}
				l.awaitLog("listening\nsave leave-running\nresume\nsave\nresume\n", done)
				err := <-done
				switch {
				case !aborted:
					t.Errorf("the aborted release's reply does not say it was aborted (%v)", err)
				case fail && !errors.Is(err, sandbox.ErrAbortedReleaseFailed):
					t.Errorf("aborted release whose image failed: %v, want ErrAbortedReleaseFailed", err)
				case !fail && err != nil:
					t.Errorf("aborted release: %v", err)
				}
				if l.cont.Sandbox.Checkpointed {
					t.Errorf("the sandbox is marked checkpointed although its release was aborted")
				}
				if running, err := l.cont.IsSandboxRunning(); err != nil || !running {
					t.Errorf("the sandbox is not running after its release was aborted: %t, %v", running, err)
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
