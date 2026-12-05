# Copy-on-Write Checkpoints

Status as of 2026-12-04: Implemented behind `--cow=on`, off by default; requires
dirty tracking by write-protection, and refused with device proxies.

## Synopsis

Let a checkpoint pause the sandbox only while it takes its *save point*: its
tasks stopped, its kernel state written and its memory write-protected. The
memory is written afterwards, while the sandbox runs, each page copied before
the sandbox's first write to it:

```bash
runsc --dirty-tracking=wp --cow=on ... checkpoint --leave-running --image-path=<image> <container id>
```

Goals:

-   A checkpoint's pause does not depend on how much memory it writes, nor on
    how fast the memory is written.
-   The image is the memory of the save point, exactly, whatever the sandbox
    writes while it is written.
-   A checkpoint that does not leave the sandbox running (a *release*) can be
    aborted while its memory is written, and the sandbox runs on.

Non-goals:

-   Shortening the rest of the pause: quiescing the sandbox, preparing its
    filesystems and encoding its kernel state take what they take without
    copy-on-write too.
-   Replacing pre-copy where the host cannot track writes by write-protection.

This builds on [dirty page tracking](dirty_tracking.md), whose write-protection
marks every write before it lands, and on
[incremental checkpoints](incremental_checkpoints.md), whose deltas it can
write.

## Background

A checkpoint that leaves the sandbox running writes its memory with the sandbox
paused: about 0.34 ms per MiB with `O_DIRECT`, so a 1 GiB working set pauses an
interpreter for several hundred milliseconds, and a whole-heap writer saved by a
release for 2.6 to 9.7 s at 1 and 3 GiB. Pre-copy writes most memory before the
pause, but a writer that dirties memory as fast as it is written keeps it from
converging, and the pause then writes what is left.

Write-protection already sees every first write after a checkpoint, before it
lands: that is how dirty tracking records it. Copying the page there, instead of
only recording it, defines the image at the moment write-protection was armed.

## Design

### The save point

At the save point, with tasks paused and quiesced, each saved MemoryFile is
*frozen* (`pgalloc.MemoryFile.FreezeForCoWSave`): the pages the save reads, every
allocated page or, for a delta, those dirtied since its parent, become
*pending*, and write-protection is armed in every MemoryManager. The kernel's
state is written, and the tasks resume.

Arming every MemoryManager in the pause costs 37 to 96 ms per GiB on systrap.
The save therefore arms first while tasks run (`Kernel.PreArmCoWSave`), in steps
of at most 64 MiB of pmas and 256 pmas visited per MemoryManager, splitting
larger pmas at huge page boundaries, so that a task that faults meanwhile waits
for one step. The arm at the save point then covers only what tasks wrote first
in between; completeness rests on it, not on the pre-arm.

### Captures

Every write to a MemoryFile passes one of its dirty marks before it lands: a
first write to write-protected application memory, `MapInternal`'s mark,
decommit's, tmpfs's. While a save is copying, each mark first copies the
pending pages it covers into a staging buffer (*captures* them), and only then
lets the write proceed; pages never committed, which hold zeroes, are recorded
so without being read. Each saved MemoryFile, the application's and the private
ones (such as a root filesystem overlay's file store), has a copier that
captures its remaining pages in file order, 256 KiB at a time; the copiers all
start with the save's first MemoryFile and run at once, so that writes to one
never wait for another's copy. Each page is captured exactly once, by whichever
comes first, under the save's lock, and the pages file is written from the
captured pages, never from the MemoryFile's mappings. Writers that keep internal
mappings across the pause (`MarkAlwaysDirty`) are captured at the save point.

Memory freed after the save point is not captured by a mark: the releaser,
which decommits freed pages in the background, waits for the copier to capture
those still pending first, and the copier captures them ahead of the rest. A
1 GiB `MADV_DONTNEED` while the save copies so costs the save no staging. The
memory freed is returned to the host as the copier passes it: the releaser
waits for the copier on at most 128 MiB of freed memory at a time, and the
memory freed later waits behind it, until the copy ends or fails at the
latest. Nor are freed
pages that are still pending recycled for new allocations while others can be,
which would capture them for memory thrown away: until no page is left
pending, the MemoryFile recycles freed pages that are no longer pending (copied
already, or allocated after the save point), among the first 64 free ranges
large enough, then beyond the save point's file size. It allocates fresh pages
only if every free range large enough holds pending pages and there are fewer
than 64; past 64, it recycles the first one all the same, whose zeroing
captures its pending pages. The cost is memory: a freed page stays committed
until the copier has captured it, so the sandbox holds at most its memory at
the save point, until that is written, plus what it allocates meanwhile,
however much it frees and allocates again, and however slow the store; as the
save point's memory is written, it is freed and reused. Allocations take the
save's lock while it copies, so one may wait for a capture under way.

All the MemoryFiles of a save share its staging: captured pages are packed into
64 KiB buffers, reused once written, of which the save holds at most
`--cow-staging-max` (64 MiB), the copiers' read-ahead included (16 MiB at most,
or a quarter of the cap). A mark that needs more waits for the copiers, for at
most `--cow-staging-wait` (10 ms) in all, then captures into a reserve of 8 MiB
beyond the cap; if that is full too, the save fails
(`pgalloc.ErrCoWStagingFull`) and the write proceeds. A write never waits for
the store longer than that; the price is that a single write to more saved
memory than the cap and the reserve hold, and than the copiers write in the
wait, fails the save; the next save writes what it would have. A release
never fails so: its tasks stay paused while it copies, and a write that finds
the reserve full, from the Sentry itself, waits for the copiers as long as
they take, as the tasks of a save that stops them do. An aborted release
resumes its tasks as a live save does, and so ends that first: from the
abort on, it fails as a live save does, rather than block its tasks on the
store without bound. A failed save is counted
(`/checkpoint/cow_staging_full_saves`), since it has no summary. Either way,
the save holds at most 72 MiB of buffers per sandbox, plus the io_uring rings
that it captures at the save point (about 3 MiB each at most), plus 12 bytes
for each page it saves (its hashes and where each page went), 20 with
verification, as a save without copy-on-write holds the image's hashes.

### Pages still loading

A save point never waits for pages still being loaded asynchronously after a
lazy restore: the copier cannot read them, and the pause must not grow with
the store's latency. A delta reads only its dirty pages, and refers the others
to the layers they come from; its dirty pages have mostly loaded, as a write
loads a page first, but pages decommitted while loading are dirty and not
loaded. If a page that the save reads is still loading, the freeze fails
(`pgalloc.ErrCoWLoading`) and the save is made without copy-on-write, as
before; its waits for those pages are bounded by `--load-wait` as any save's
are. A checkpoint with `--load-wait`
waits for the pages it reads while the sandbox runs, before the save point, so
that the save point finds none.

### Devices

Devices that write to the sandbox's memory directly, by DMA, bypass the marks:
the image would hold what they write after the save point. Copy-on-write
checkpoints are therefore refused with device proxies: `--cow=on` with
`--nvproxy`, `--tpuproxy` or `--rdmaproxy` is a configuration error, and a
container whose spec enables a proxy (GPU, TPU, VFIO or RDMA devices) fails
to start. As a last guard, a save of a sandbox of which memory was ever pinned
for a device (`mm.MemoryManager.Pin`) is made without copy-on-write
(`"fallback": "pinned"`).

### Failures

A save that fails after its save point, while its tasks are still paused (its
state file cannot be written, for example), stops its copiers before it waits
for its MemoryFiles' save, and the pages they enqueued are not written but for
the writes under way, so that its pause does not last until every page would
have been written. A save that fails leaves its files incomplete: a state file
that may be complete, beside a partial pages file and partial metadata, which
nothing adopts; its caller discards them.

### Releases and their abort

A checkpoint without `--leave-running` saves as one that leaves the sandbox
running does, so that its tasks can resume, but keeps them paused after its
save point while its memory is written, so that nothing they do outside memory
postdates the image; then it kills the sandbox. `runsc checkpoint
--abort-release` aborts it: asked while its memory is written, the tasks resume
at once and the rest is written while they run; asked before the save point,
they resume as soon as it is taken. Either way the sandbox runs on, and the
image is a live checkpoint's, if it is written: from the abort on, the save is
a live one, which a write that finds its staging full fails rather than
waits for. The checkpoint's answer says so (`aborted`, with the image's error
if its writing then fails), and `runsc checkpoint` prints it and exits with
status 3, or 4 if the image failed; it returns the sandbox to its application
CPU limit and does not mark it checkpointed. If that limit cannot be restored,
runsc stops the sandbox, as it does whenever it cannot keep one within its
limit, and exits with status 5 if the image is written; the summary of an
aborted release says `aborted` even if the sandbox could not send its own. The
sandbox never looks dead while it runs, nor alive once stopped.

A save/restore socket is told of a release as of a save that does not leave
the sandbox running. It is told to resume as the tasks resume: at the save
point of a copy-on-write save that leaves the sandbox running, at the abort of
an aborted release, while their memory is still being written, and whether
or not that writing then fails.

### Verification

`--TESTONLY-cow-verify=hash` hashes every pending page at the save point and
fails a checkpoint of which a page was written without being captured.
`--TESTONLY-cow-break` disables the captures of one mark path (`mapinternal`,
`decommit`, `tmpfs`, `iouring` or `fault`; the other paths have no captures,
and are refused), as a negative control under which verification must fail;
`--TESTONLY-dirty-tracking-break=arm` disables the arm at the save point, under
which it must fail too. The syscall tests have a save-resume variant with
copy-on-write saves, verified, on systrap and kvm, and a negative control of it
(madvise_test with the captures before first writes disabled) that passes only
if a save finds pages written without being captured.

## Summary

A checkpoint's summary (`--summary-file`) describes the copy-on-write save under
`cow`: the pre-arm, the freeze, the copy, the captures, the staging waits, the
bytes of buffers and of per-page metadata held, and whether a release was
aborted; or `"fallback": "loading"` or `"pinned"` for a save made without
copy-on-write after all.

## Measurements

On the prototype, local disk, systrap, medians of 20 checkpoints that leave the
sandbox running, with the workload's ticker measuring how long it was kept from
running (the longest gap):

Case            | Quiesce | Dentry eviction | Freeze | Arm at the save point | Encode | Pause  | Longest gap
--------------- | ------- | --------------- | ------ | --------------------- | ------ | ------ | -----------
poller/1024     | 45.9 ms | 32.1 ms         | 3.9 ms | 0.8 ms                | 75.2 ms | 130 ms | 142 ms
poller/3072     | 38.5 ms | 27.9 ms         | 6.6 ms | 0.5 ms                | 68.1 ms | 120 ms | 134 ms
saturating/1024 | 38.0 ms | 23.2 ms         | 3.5 ms | 0.3 ms                | 72.8 ms | 115 ms | 138 ms
saturating/3072 | 45.1 ms | 29.6 ms         | 7.3 ms | 0.9 ms                | 78.9 ms | 118 ms | 147 ms

The pause no longer depends on the memory written: the same writers' releases
without copy-on-write paused them for 2.6 s at 1 GiB and 9.7 s at 3 GiB. What
remains is quiescing, the gofer's dentry eviction and encoding the kernel's
state, which this design does not change. Writing memory after the save point
takes about 2.5 s per GiB. A release aborted while its memory is written
resumes its tasks 0.04 to 0.25 ms after the abort is asked.

## Alternatives

-   **Per-capture Go buffers** instead of a fixed pool: the Sentry was killed
    for its memory at 1.9 GB in 2 of 5 checkpoints at 3 GiB.
-   **A larger staging pool** (512 MiB): no write waited, but the pauses were
    the same, at up to 370 MiB of the Sentry's memory per checkpoint.
-   **Writing through on a full pool**, letting the copier write a waiting
    write's pages first: the capped wait and reserve bound the wait with less
    machinery, and a save whose reserve is full fails rather than make the
    write wait for the store.
-   **A staging budget per MemoryFile**, each copied after the other: a write
    to a private MemoryFile waited for the whole application MemoryFile's copy,
    and the ceiling grew with the number of MemoryFiles.
-   **userfaultfd write-protection** as the capture source: its marks follow
    the write, too late to copy the page before it.
