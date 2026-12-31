# Checkpoint/Restore

[TOC]

gVisor has the ability to checkpoint a process, save its current state in a
state file, and restore into a new container using the state file.

## How to use checkpoint/restore

Checkpoint/restore functionality is currently available via raw `runsc`
commands. To use the checkpoint command, first run a container.

```bash
runsc run <container id>
```

To checkpoint the container, the `--image-path` flag must be provided. This is
the directory path within which the checkpoint related files will be created.
All necessary directories will be created if they do not yet exist.

> Note: Two checkpoints cannot be saved to the same directory; every image-path
> provided must be unique.

```bash
runsc checkpoint --image-path=<path> <container id>
```

There is also an optional `--leave-running` flag that allows the container to
continue to run after the checkpoint has been made. (By default, containers stop
their processes after committing a checkpoint.)

> Note: All top-level runsc flags needed when calling run must be provided to
> checkpoint if `--leave-running` is used.

```bash
runsc checkpoint --image-path=<path> --leave-running <container id>
```

To restore, provide the image path to the directory containing all the files
created during the checkpoint. Because containers stop by default after
checkpointing, restore needs to happen in a new container (restore is a command
which parallels start).

```bash
runsc create <container id>

runsc restore --image-path=<path> <container id>
```

> Note: All top-level runsc flags needed when calling run must be provided to
> `restore`.

### Restoring paused

With `--paused`, `runsc restore` leaves the restored sandbox paused, as `runsc
pause` leaves a sandbox: its kernel is restored, and with `--background` its
memory keeps loading, but its application runs nothing until `runsc resume`.
`runsc state` reports the container `paused` until then. An orchestrator can so
finish preparing what the restored application needs before it runs, such as the
network policy of the sandbox's new address, so that the application never sends
or answers a packet before it is in place.

```bash
runsc restore --image-path=<path> --paused <container id>
# ...
runsc resume <container id>
```

Pausing and resuming apply to the whole sandbox. Restore each container of the
sandbox with `--paused`, so that each reports `paused`: the first `runsc resume`
of any of them resumes the sandbox, and reports every container of the sandbox
`running`, including those never resumed, such as a pod's sandbox container.
Resuming a `running` container then does nothing. The sandbox cannot be resumed
before all of its containers are restored.

The save/restore exec binary (see
[Application-Driven Checkpoint/Restore](#application-driven-checkpointrestore))
runs at the first resume, in its `restore` mode, rather than once the restore
is done: it runs in the restored application's containers, which run nothing
before. `runsc resume` returns once it has run, and fails, killing the sandbox,
if it fails. `runsc wait --restore` does not wait for the resume: it returns
once the kernel and its memory are restored.

Until the sandbox is resumed:

-   Nothing in it answers, so health checks that run in it or connect to it,
    such as Kubernetes' liveness and readiness probes, fail. Resume it before
    they fail too often, or delay them.
-   The sandbox has not started yet: `SIGKILL` sent to any of its containers
    with `runsc kill` ends the restore, and every container of the sandbox,
    without anything in it running, not even the save/restore exec binary.
    Containerd stops a pod by killing its app containers before its sandbox
    container, and none of them runs meanwhile. A signal other than `SIGKILL`
    takes effect once the sandbox is resumed.

Once a sandbox has run, a signal that `runsc kill` sends to one of its
containers while it is paused takes effect once it is resumed, except
`SIGKILL`, which resumes the sandbox so that the processes that it kills die
without running anything more. The sandbox's other containers then run.
`SIGKILL` sent to the root container ends every container of the sandbox.

## Optimizations

gVisor supports several performance optimizations during checkpoint and restore.
These can be configured via flags provided to the `runsc checkpoint` and `runsc
restore` commands.

### Compression

By providing the `--compression` flag to `runsc checkpoint`, users can specify
the compression level of the generated snapshot files. Supported values are
`none` (default) and `flate-best-speed`.

Note that `--compression=none` consumes less CPU and is faster. The generated
snapshot contains multiple files. As a result, it allows the kernel and memory
restores to proceed in parallel. Furthermore, several other optimizations
described below require `--compression=none`.

### Exclude Committed Zero Pages

By default, `runsc checkpoint` skips saving memory pages that are committed but
contain only zeros. This can significantly reduce the checkpoint size for
applications that have large, zero-filled memory regions (like LLMs), thereby
speeding up restore. However, it may increase checkpoint duration, as it
requires scanning all committed pages to determine if they are zero-filled. Pass
`--exclude-committed-zero-pages=false` to skip the scan.

### Direct I/O

The `--direct-io` flag of `runsc restore` controls whether gVisor uses
`O_DIRECT` when reading the pages file, bypassing the host page cache. This
optimization requires `--compression=none` during checkpoint and is only
supported on filesystems that support direct I/O.

This is particularly advantageous when the snapshot is being read for the first
time from disk and will not be restored on the same machine again, making
caching in the host page cache undesirable.

The default, `--direct-io=auto`, uses `O_DIRECT` for GPU restores if the
filesystem containing the pages file supports it. `--direct-io=on` always uses
`O_DIRECT` and `--direct-io=off` always reads through the page cache.

`runsc checkpoint --direct` likewise uses `O_DIRECT` when writing the pages
file.

### Background Restore

By default, `runsc restore` lets the application start execution as soon as the
kernel state is loaded. The remaining application memory and file data are
restored asynchronously in the background while the application is running. This
optimization requires `--compression=none` during checkpoint. Pass
`--background=false` to make `runsc restore` wait for all data to be loaded
instead.

If the application accesses a memory page that has not yet been restored, gVisor
prioritizes loading that page immediately to unblock the application thread.
This can dramatically reduce the "Time to First Instruction" for large
applications. The thread's page fault waits for the page without holding the
locks of the application's memory, as Linux's does, so the application's other
threads go on running and faulting on pages of their own meanwhile.

A page the application touches waits for its own read, not for the background
reads already under way. gVisor maps memory that is still loading 64 KiB at a
time. Its own accesses to that memory, such as a system call's to its buffers,
wait for the pages they access alone, but in a mapping of at most 32 MiB, which
they map whole. It bounds the background reads it keeps in flight to what keeps
the storage busy: the bandwidth the storage delivers times the latency of a
background read, plus 2 ms. Background reads keep the size that the storage
reads best (256 KiB from a file, 16 MiB through the checkpoint gofer), and the
bound is never less than one of them: slow storage gets fewer reads, never
smaller ones, which would deliver less (an object store delivers half as much
with reads of 1 MiB as with reads of 16 MiB). On a disk, which serves reads in
order, a touched page then waits for about one background read and 2 ms; on a
store that serves reads in parallel, such as an object store behind the
checkpoint gofer, it does not wait for them at all. Loading starts with four reads in flight and grows
until reads begin to queue, as TCP's slow start does. The checkpoint gofer's
store serves each read on a connection of its own, at the rate of one alone,
and says so: loading from it keeps all of its reads in flight but one, which is
left for the pages the application touches, from the start, whatever the
bandwidth of fewer reads suggests, unless a touched page's read takes longer
than it would alone, which drops them back for a while. The log line "Async page
loading completed" reports how many times and how long the application waited
for pages, as do the metrics `/checkpoint/async_load_waits`,
`/checkpoint/async_load_wait_bytes` and `/checkpoint/async_load_wait_nanoseconds`
(see [observability](observability.md)). For debugging, `--async-load-trace=all`
logs each read as it completes, with its kind (awaited, background or
full-background), pages file offset, bytes, bytes of gaps, times of issue and
completion, and the bound on background reads in flight then, in lines
beginning "Async page loading trace:"; and the S3 checkpoint gofer, which is
told whether each read it serves is awaited or made in the background, logs
each GET of a pages file as it ends, with that kind, its worker and the times it
began, was answered and ended, in lines beginning "S3 read trace:".

The pages that an image keeps in a parent layer are scattered across that
layer's pages file, between the pages that later layers replaced. A background
read reads on through a gap between them and drops its bytes, rather than end
there and leave the pages past it to a read of their own, as long as the gap
is no longer than what a full-size read delivers in the time the quickest read
took, which is about what another read would spend before delivering
anything; so a parent layer loads in about as many full-size reads as an
image of its length would, rather than in a read per run of pages. The log
line "Async page loading completed" reports the bytes of gaps read through.

A thread waiting for a page still loading is killable, as a Linux task waiting
for I/O in a page fault is: killed (`SIGKILL`, `runsc kill`, the end of its
process or of its container), it stops waiting and exits, however long the
page's read takes, and `runsc kill --all` and `runsc delete` do not wait for
the read. Its page goes on loading for the threads that remain. A thread whose
fault waits so also stops waiting when it must stop, as for a checkpoint's
pause, which so does not wait for the page either: it faults again once it
runs on.

A checkpoint of a sandbox whose memory is still loading waits for the pages it
saves: every page, or, for an incremental checkpoint, the pages dirtied as they
loaded, which are few. Its save/restore exec binary waits for the pages it
touches too. With a store that is away, these waits last until the store is
back. `runsc checkpoint --load-wait=<duration>` bounds them: once it has
passed, the checkpoint fails with "the save's load wait expired", and the
sandbox runs on as it was, even without `--leave-running`, its pages loading
on, for a later checkpoint to save. The checkpoint waits for the pages it saves
before it runs the save/restore exec binary and pauses the sandbox, without
hurrying them before those its tasks fault on; the binary, whose timeout does
not count the time it waits for a store that is away, is killed if it waits
past the deadline, then run to resume; pre-copy rounds, then, paused, the save
wait for the pages dirtied meanwhile, few or none, within what remains of the
wait. Pages whose loading failed fail the checkpoint at once, as they would
without the deadline. A checkpoint asked while the binary still resumes the
sandbox after one whose wait ran out waits for it within its own wait. What the checkpoint wrote before it failed, such as the state file's
header and pre-copied pages, is incomplete and must be discarded. The deadline
does not bound the binary's own run time, which its timeout does, nor writing
the checkpoint, nor the pause: a task blocked in a system call on pages still
loading, such as a read of a tmpfs file, stops only once they have loaded,
which can happen to an incremental checkpoint, whose first wait is for the
dirty pages only.

`runsc fail-load <container id>` ends a background restore's loading as a
failed read of its pages ends it, whether or not the store answers: the pages
not loaded yet are never loaded, and a checkpoint that waits for them, or
would, fails with "previous async page loading failed", without waiting for the
store. It suits a host that bounds how long a checkpoint may wait on a store it cannot
reach. It prints the number of loads it ended (`{"ended": 1}`), none once the
restore has loaded its pages.

Note that when this is enabled, the sandbox may continue to have an open FD on
the snapshot files even after the sandboxed application has started. This means
that until the sandbox has fully restored (async page loading has completed):

-   Deleting the pages file may not free disk space immediately on POSIX
    filesystems.
-   Deleting the pages file may not be possible on non-POSIX filesystems.
-   The mount containing the snapshot files cannot be unmounted.

You can use `runsc wait --restore` to wait for restore to complete fully, after
which you can clean up the `--image-path` directory if necessary.

## Checkpoint images and their layers

An uncompressed checkpoint image is a directory of three files:

-   `checkpoint.img`: the state of the sandbox's kernel, and metadata such as
    the version of runsc that saved it. A runsc binary restores only images
    saved by the same version.
-   `pages.img`: the contents of memory pages, page-aligned, in any order.
-   `pages_meta.img`: where the contents of each saved page are, then a hash of
    each saved page. It starts with the magic `gVisorPM` and a major and minor
    format version (a build of runsc reads only its own major version, and
    minor versions up to its own), and its header and contents are protected by
    CRC-64 checksums, which `runsc restore` checks before reading anything
    else. A restore does not wait for the page hashes, which are 2 MiB per GiB
    of memory.

The SHA-256 of `pages_meta.img` up to its page hashes identifies the image: it
covers the location of every saved page and the digest of the page hashes, so
it changes whenever the image's memory does. `runsc image inspect` prints it.
The metadata at the start of `checkpoint.img` gives the version of the format
of `pages_meta.img` as `image_format`. The
[checkpoint image format](../proposals/checkpoint_image_format.md) describes
these files byte by byte, and how images refer to their layers.

The pages of an image may be held by the `pages.img` of other images, its
*layers*, which `pages_meta.img` names by their identity. However long the
chain of images that produced it, every range of memory is read directly from
the layer that holds it. To restore such an image, `runsc restore` looks for
each layer, in order:

1.  in the image's own directory, at `layers/<identity>/` (a directory holding
    the layer's `pages_meta.img` and `pages.img`, or a symbolic link to one);
2.  in each directory given with `--layer-path`, which may be the layer's image
    directory itself or a directory of image directories named by their
    identity.

`runsc restore` checks the identity of each layer it finds and the size of its
`pages.img`, and fails before starting the sandbox if a layer is missing or
does not match:

```bash
runsc restore --image-path=<path> --layer-path=<parent image path> <container id>
```

Images read through a checkpoint gofer (such as `gs://` image paths) find their
layers under the image's prefix, as objects `layers/<identity>/pages_meta.img`
and `layers/<identity>/pages.img`. The identities of all layers, and that each
layer's `pages.img` can be read to its end, are checked at once, while the
image is loaded, so that such a restore waits for one round trip to the store
before it loads anything, however many layers the image has. It fails before
the sandbox is restored if any file is missing (or, with `etags`, another
version of it is found).

With `--background`, pages are loaded from every layer in parallel, each
layer's `pages.img` read from start to end, and an access to a page that is not
loaded yet waits for the layer that holds it.

### Inspecting and rewriting images

`runsc image` reads, checks and rewrites uncompressed checkpoint images without
a sandbox. It never modifies an image: commands that rewrite one write a new
image directory, synced before they succeed.

-   `runsc image inspect [--json] IMAGE` prints the image's identity, format
    version, state file metadata (runsc version, image format, platform, CPU
    features, time), the names of the containers it holds, its layers and where
    they were found, the memory of each MemoryFile and which layers hold it,
    and its working set. Of a compressed checkpoint, a single state file, it
    prints the state file metadata and the containers. The JSON output is meant
    for other tools, such as checkpoint managers listing the checkpoints of
    every runtime; fields are only ever added to it.
-   `runsc image verify [--pages] [--host] IMAGE` checks the checksums and
    consistency of `pages_meta.img` and the identity and size of every layer;
    with `--pages`, it reads every page and checks it against its hash; with
    `--host`, it checks that this runsc can restore the image on this host (the
    same runsc version, the platform, and every CPU feature the image was saved
    with). Its exit status is 3 if the image is invalid or corrupt, 4 if a layer
    is missing, and 5 if the image cannot be restored here.
-   `runsc image flatten --output=DIR IMAGE` writes an image with the same
    memory, all of it in its own `pages.img`: no layers.
-   `runsc image compact --output=DIR [--keep-layer=DIGEST]... IMAGE` does the
    same, but pages held by the kept layers stay there. The new `pages.img` holds
    only data that the image refers to.
-   `runsc image rebase --onto=BASE --output=DIR IMAGE` writes an image with the
    same memory whose pages refer to BASE wherever BASE has the same page at the
    same place, as is the case for much of the memory of a sandbox restored from
    BASE: images of sandboxes restored from a common template can share its
    pages.
-   `runsc image layers IMAGE` prints the identity of each image that IMAGE
    refers to, for an image store's garbage collection: an image can be deleted
    when no image kept lists it.

The commands that rewrite an image take `--working-set-first`: the pages of the
working set recorded in the image then come first in the new `pages.img`, in
the order the sandbox touched them, so that a restore, which loads `pages.img`
in order in the background, loads them first. All of them take
`--layer-path`, as `runsc restore` does.

`inspect`, `verify` and `layers` also read the checkpoint archives that
container engines make of runsc containers, such as those of the kubelet's
checkpoint API through containerd or CRI-O, or of `podman container checkpoint
--export`: tar files, uncompressed or compressed with gzip or zstd, whose
`checkpoint/` directory holds the runsc image. `inspect` then also shows the
container's name, pod, engine and runtime, read from the archive's `spec.dump`
and `config.dump`. Layers are looked for in the archive and with
`--layer-path`.

`inspect` and `layers` also read an image in an object store (see
[Checkpoint images in object stores](#checkpoint-images-in-object-stores)),
given its image path, which holds only the options file: they read its
metadata, and its layers' in its `layers/` directory, through a checkpoint
gofer, and none of its pages. `inspect` then shows the objects' URIs as the
paths of the pages files, and no state file size, which the store does not
report. The other commands refuse such an image.

### Summaries of checkpoints and restores

A program that drives runsc can get what a checkpoint wrote and how long the
parts of a checkpoint or a restore took as JSON, rather than from runsc's logs:

-   `runsc checkpoint --summary-file=PATH` writes, once the checkpoint has
    succeeded, one JSON object to `PATH`, atomically (a temporary file renamed
    to `PATH`): the image (`image`: its identity, runsc version, the CPU
    features it was saved with, which a restore requires of the host, and its
    layers as `runsc image inspect --json` and `runsc image layers` give them,
    the bytes
    of each MemoryFile in each layer, and the files of the image directory),
    how long the save's parts took (`save`: the pause, preparing the
    filesystems, writing the kernel's state and the memory files), its
    pre-copy (`precopy`, or `null` without one), and where its pages went
    (`pages`: written, pre-copied, in the parent image, zero).
-   `runsc wait --restore --summary` prints, once the restore has completed and
    every page has loaded, one JSON object on one line: how long the restore's
    parts took (`restore`: loading the kernel's state, until the sandbox was
    runnable, until every page had loaded) and how the pages of each layer
    loaded (`loading`: bytes, time, and the waits of the application for pages
    not loaded yet).

Durations are in milliseconds, as floats, and every object has a `schema`
version. Keys are only ever added to a schema: readers should ignore those they
do not know. `pkg/sentry/state/summary` documents every key. A checkpoint
without `--summary-file` measures nothing for it; a restore keeps the few
numbers of its summary whether or not it is asked for.

### Using checkpointctl

[checkpointctl](https://github.com/checkpoint-restore/checkpointctl) reads the
checkpoint archives of CRIU-based runtimes. Version 1.6.0 and later run
executables named `checkpointctl-<name>` found in `PATH` as `checkpointctl
<name>`. Installed under the name `checkpointctl-runsc`, runsc is such a plugin,
and runs `runsc image` with the plugin's arguments:

```bash
sudo ln -s "$(which runsc)" /usr/local/bin/checkpointctl-runsc
checkpointctl plugin list
checkpointctl runsc inspect checkpoint-counter.tar
checkpointctl runsc verify --pages --layer-path=<parent image path> checkpoint-counter.tar
```

`checkpointctl show` lists runsc archives as it does others (container, engine,
runtime, sizes); `checkpointctl inspect` and `memparse` read CRIU images, which
runsc archives do not have.

## Incremental checkpoints

With `--dirty-tracking=wp` (a runsc flag, given when the sandbox is created or
restored), the sandbox tracks the memory pages written between checkpoints. A
checkpoint can then be incremental: given the image the container was last
checkpointed to or restored from, it writes only the pages written since, and
refers to that image, its parent, for the others:

```bash
runsc --dirty-tracking=wp run <container id>
runsc checkpoint --image-path=<image 1> --leave-running <container id>
runsc checkpoint --image-path=<image 2> --parent-image-path=<image 1> --leave-running <container id>
runsc checkpoint --image-path=<image 3> --parent-image-path=<image 2> <container id>
```

The parent and the images it refers to become layers of the new image (see
above), so restoring it needs them:

```bash
runsc --dirty-tracking=wp restore --image-path=<image 3> --layer-path=<image 1> --layer-path=<image 2> <container id>
```

A page is read from the image that holds its latest contents, and an image
refers only to the layers that hold some of its pages: a chain of incremental
checkpoints shortens itself as pages are rewritten. The parent must be the
image the container was last checkpointed to or restored from (the checkpoint
fails otherwise), and a failed checkpoint leaves it so; the first checkpoint of
a container, and the first after enabling dirty tracking, are full. An
incremental checkpoint records its parent's identity in its state file
metadata as `parent_id`, which `runsc image inspect` prints.

Tracking makes the first write to a page after a checkpoint fault into the
sandbox's kernel: `--dirty-tracking-unit` (64 KiB by default) is the size of
the memory that one such fault marks written, trading the cost of writes after
a checkpoint (more faults with a smaller unit) for the size of the next
incremental image (more pages with a larger one).
`--dirty-tracking-verify=hash` makes every checkpoint also check, by hashing
every page, that no page changed without being tracked, and fail if one did;
it is meant for tests and debugging. [Dirty page tracking](../proposals/dirty_tracking.md)
describes how the sandbox tracks writes, and what tracking costs, and
[incremental checkpoints](../proposals/incremental_checkpoints.md) how
checkpoints use it.

### Templates

Any image can be the parent of many incremental checkpoints: every container
restored from it starts its own chain. A template, such as a checkpoint of an
interpreter that has imported its libraries, is then stored once and its pages
are shared by the checkpoints of every container restored from it; most of
them stay unchanged (83 % of a Python REPL with numpy and pandas imported,
after a session that built a DataFrame, ran pytest and edited code):

```bash
runsc checkpoint --image-path=<template> <container id>
runsc --dirty-tracking=wp restore --image-path=<template> <container a>
runsc --dirty-tracking=wp restore --image-path=<template> <container b>
runsc checkpoint --image-path=<a 1> --parent-image-path=<template> <container a>
runsc checkpoint --image-path=<b 1> --parent-image-path=<template> <container b>
```

`runsc image rebase --onto=<template>` makes an image taken without
`--parent-image-path`, or of another chain, refer to the template's pages
where they are the same.

### Compacting chains

A chain grows by each of its checkpoints, and restoring an image opens every
image it refers to. Rewrite a long chain into one image, off the restore path,
and restore from that image, whose next incremental checkpoint is then of it:

```bash
runsc image flatten --layer-path=<image 1> --layer-path=<image 2> --output=<flat> <image 3>
runsc image compact --keep-layer=<template digest> --layer-path=<template> --layer-path=<a 1> --working-set-first --output=<compacted> <a 2>
```

`flatten` writes every page into the new image; `compact --keep-layer` keeps
referring to a template's pages, and `--working-set-first` puts the working
set that the image records first in the new `pages.img`, which background
restores then load first. A full
checkpoint (without `--parent-image-path`) also starts a new chain.

Interpreters and development servers change 0.5 to 2 MiB of memory per small
command once they have started, but some rewrite 5 to 14 MiB whenever their
garbage collector runs while idle. A policy that follows those measurements
compacts a chain when the sum of its incremental checkpoints reaches the size
of its first image, when one incremental checkpoint exceeds half of the image
(a full checkpoint then costs about as much), or when the chain is deeper than
16 images.

### Tracking writes with the host kernel

With `--dirty-tracking=uffd`, the host kernel records the writes instead
(userfaultfd write-protection in asynchronous mode, read with `PAGEMAP_SCAN`;
Linux 6.7 or later), at 4 KiB. On systrap, a first write after a checkpoint
costs about 1.5 µs per page, against about 25 µs at 4 KiB and 3 µs per page
at 64 KiB with `wp`. Its other costs grow with the sandbox's memory: page
tables for the whole tracked memory (2 MiB per GiB), and reading what was
written, about 3 ms per GiB in each checkpoint. Write-protection also splits
huge pages. It is available on the KVM and systrap platforms;
`--dirty-tracking=auto` selects it on KVM, when the host supports it and
without `--app-huge-pages`, and `wp` otherwise.

On systrap, the application runs in host processes (stubs) whose page tables
the host kernel tracks for the sandbox. `uffd` widens what the sandbox's
kernel (the Sentry) may ask of the host, which is why `auto` does not select
it there. Application code cannot use either grant: it runs in stub threads
whose seccomp filter traps every system call to the Sentry.

-   The stubs may call `userfaultfd(2)` and `mprotect(2)` when the Sentry
    makes them: `userfaultfd` only with exactly the flags `O_CLOEXEC |
    O_NONBLOCK | UFFD_USER_MODE_ONLY`, so that the host kernel never stalls on
    a fault it takes itself, which is what makes userfaultfds an aid to
    kernel exploits; `mprotect` only to `PROT_NONE` or to a protection that
    includes `PROT_WRITE`, as the Sentry makes a tracked mapping writable
    once it is write-protected, and inaccessible before it reads what was
    written through it and unmaps it.
-   The Sentry keeps a descriptor of the procfs it starts with (that of the
    sandbox's PID namespace, unless the sandbox runs without its own root) and
    may open files through it, read-only: it opens the stubs'
    `/proc/PID/pagemap`, but seccomp cannot check paths, so it could open any
    file of that procfs, or of its own root (an empty, read-only directory).
    `/proc` itself is not mounted in the sandbox, as without dirty tracking.
    Where that procfs is of an ancestor PID namespace, the Sentry may also
    open pidfds, to find its stubs' PIDs there.

[Dirty tracking with userfaultfd write-protection](../proposals/uffd_wp_dirty_tracking.md)
describes the design, the reasoning behind each grant, and the measurements.

## Pre-copy

A checkpoint pauses the container while it writes its memory. With
`--precopy=on` (or `auto`), `runsc checkpoint` first writes memory while the
container runs, in rounds: the first writes all of memory (or, with
`--parent-image-path`, the memory written since the parent), and each next
round writes the memory written during the previous one, as VM live migration
does. Rounds stop when the memory written during the last one would take at
most `--precopy-budget` (100 ms by default) to write, at the speed measured
during that round; after `--precopy-max-rounds` rounds (8); or when a round
does not halve the memory left to write, as when the container writes memory
at least half as fast as the checkpoint can write it, where more rounds would
only write the same memory again. Then the container is paused, and the
checkpoint writes only the memory written since the last round, besides the
rest of its state. The image refers to the latest copy of every page, and is
restored as any other.

```bash
runsc --dirty-tracking=wp run <container id>
runsc checkpoint --image-path=<path> --precopy=on --direct <container id>
```

A container that writes memory faster than half the checkpoint's write speed
keeps the rounds from converging. With `--precopy-throttle=on`, the first round
that does not halve the memory left to write does not stop the rounds: from then
on until the checkpoint completes, the container's processes may dirty memory at
most at a quarter of the write speed measured, all together, and the processes
that write are delayed after the page faults that record their first writes, as
QEMU's dirty-limit does for vCPUs. The rounds then converge, at the cost of
slowing those processes during the checkpoint. Throttling requires
`--dirty-tracking=wp`: with `uffd`, which records writes without faults that
could delay them, a checkpoint with `--precopy-throttle=on` fails.

`--dirty-tracking=wp` records first writes to huge pages whole, a write
dirtying 2 MiB (see `--dirty-tracking-unit`). Where the application's memory
is backed by huge pages (`--app-huge-pages`, the default, on a host whose
transparent huge pages back shared memory), scattered writes therefore leave
far more memory to write after each round than they wrote, and the rounds
converge only when the container writes rarely or close together;
`--app-huge-pages=false` lets them converge as with small pages, without huge
pages' faster memory accesses.

The rounds write the memory of the container's processes and of its
memory-backed filesystems, and the files that a checkpoint saves with it from
filesystems backed by a file on disk: overlays with the `self` medium (the
root filesystem's by default) or `dir=` (`--overlay2`), and tmpfs mounts so
backed.

Pre-copy requires `--dirty-tracking` and an uncompressed image. It pays when
writing memory takes longer than the budget, as with large containers or slow
stores. `--precopy=auto` skips the rounds when the last write speed measured,
by a checkpoint or a pre-copy round of the same container, says that the pause
would write memory within the budget anyway; the first checkpoint, which has
no such measure, runs the first round, which measures it (and stops the
rounds after it if memory fits the budget, since the round then lasted at
most the budget). The speed is the container's own, whatever the store: a
container checkpointed to a fast disk and then to a slow store first skips
pre-copy when it would have paid. A restored container measures it anew. The
pause also includes saving the rest of the container's state, which does not
depend on its memory size. `--direct` is recommended: writes with `O_DIRECT`
cost a third of buffered ones per MiB.

These metrics (see [observability](observability.md)) describe pre-copies:

-   `/checkpoint/precopy_rounds` and `/checkpoint/precopy_bytes`: the rounds
    run, and the bytes they wrote.
-   `/checkpoint/precopy_round_bytes` and `/checkpoint/precopy_pending_bytes`:
    distributions of the bytes that each round wrote, and of the bytes left to
    write after it.
-   `/checkpoint/pages_write_cost`: the time per MiB that the last checkpoint
    or round that wrote at least 1 MiB took to write, which the stop rule and
    `--precopy=auto` use.
-   `/checkpoint/precopy_stops`: pre-copies by why their rounds stopped
    (`reason`: `converged`, `round_cap`, `not_halved`, or `skipped` by
    `--precopy=auto`).
-   `/checkpoint/precopy_pause`: a distribution of the pauses of the
    checkpoints that completed a pre-copy.
-   `/checkpoint/precopy_longest_stall`: a distribution, over pre-copies, of
    the longest time that a pre-copy kept tasks from running while the
    container ran: to start dirty tracking, at the first checkpoint, to
    re-arm it for a round, of which `--dirty-tracking=wp` leaves only the
    memory written meanwhile to do with tasks stopped, or to throttle a task's
    dirtying.
-   `/checkpoint/precopy_throttled_ns`: the time that throttling delayed
    tasks.

[Incremental checkpoints](../proposals/incremental_checkpoints.md#pre-copy)
describes the design and its measurements.

## How to use checkpoint/restore in Docker:

Run a container:

```bash
docker run [options] --runtime=runsc --name=<container-name> <image>
```

Checkpoint the container:

```bash
docker checkpoint create <container-name> <checkpoint-name>
```

Restore into the same container:

```bash
docker start --checkpoint <checkpoint-name> <container-name>
```

### Issues Preventing Compatibility with Docker

-   **[Moby #37360][leave-running]:** Docker version 18.03.0-ce and earlier
    hangs when checkpointing and does not create the checkpoint. To successfully
    use this feature, install a custom version of docker-ce from the moby
    repository. This issue is caused by an improper implementation of the
    `--leave-running` flag. This issue is fixed in newer releases.
-   **Docker does not support restoration into new containers:** Docker
    currently expects the container which created the checkpoint to be the same
    container used to restore. This is needed to support container migration.
-   **[Moby #37344][checkpoint-dir]:** Docker does not currently support the
    `--checkpoint-dir` flag but this will be required when restoring from a
    checkpoint made in another container.

## How to use checkpoint/restore with containerd

The gVisor containerd shim, `containerd-shim-runsc-v1`, checkpoints a sandbox
through containerd's task service:

```bash
ctr task checkpoint --image-path=<path> [--exit] <container id>
```

The checkpoint holds the whole sandbox, whichever of its containers it is asked
for. With `--exit` the sandbox stops after the checkpoint; otherwise it keeps
running.

A task that containerd creates from a checkpoint (`CreateTaskRequest.checkpoint`,
which containerd sets from a checkpoint directory or a checkpoint in its content
store) is restored, rather than started, when it is started. Create and start the
sandbox's root container first: its restore brings back the whole sandbox, and
those of the other containers reattach them. Two options of the runtime's shim
configuration file (its `ConfigPath`, see
[Containerd Advanced Configuration](containerd/configuration.md)) apply to these
restores:

```toml
restore_direct = true      # runsc restore --direct
restore_background = true  # runsc restore --background
```

This is the shape of Kubernetes' pod checkpoint and restore
([KEP-5823](https://github.com/kubernetes/enhancements/tree/master/keps/sig-node/5823-pod-level-checkpoint-restore)):
a CRI `CheckpointPod` maps onto the task service's `Checkpoint` of the pod's
sandbox, with its output path as the image path, and a `RestorePod` onto tasks
created with `CreateTaskRequest.checkpoint`. A container created from a
checkpoint stays `CREATED`, as CRI wants it, until the kubelet's
`StartContainer` restores it, and the sandbox resumes once all of its
containers are restored. CRI also wants a runtime to reject the restore options
it does not know; containerd does not implement `RestorePod` yet, so no such
options reach the shim, and there is nothing for it to check.

A checkpoint holds the containers its sandbox had when it was taken, and not
one deleted before, such as a Kubernetes init container that ran to completion.
A container created from the checkpoint whose name
(`io.kubernetes.cri.container-name`) the checkpoint does not hold runs nothing:
it is created, and exits with status 0 once started, without runsc. So a pod
restores with its init containers completed, as they were when it was
checkpointed, rather than running them again; and so does a container added to
the pod after the checkpoint, whenever it is created. The shim asks the sandbox,
restored from the checkpoint since its root container was, which containers the
checkpoint holds (`runsc restore-containers`): the checkpoint is not read again,
nor a checkpoint gofer started again for one in an object store.

### Incremental checkpoints through the shim

containerd's task service carries no parent for a checkpoint, so incremental
checkpoints (see above) go through gVisor's own task service,
`gvisor.task.TaskService`, on the shim's socket: its `CheckpointRequest` takes
`parent_image_path`, passed on as `runsc checkpoint --parent-image-path`, and
`compression = "none"`, which incremental checkpoints require. The sandbox must
run with `dirty-tracking = "wp"` in its runsc options.

To restore such a checkpoint, containerd's `CreateTaskRequest.parent_checkpoint`,
which runc passes to CRIU as the parent images of the checkpoint being
restored, names where the images that the checkpoint refers to are: the shim
passes it on as `runsc restore --layer-path`, so it is either the parent image
of a checkpoint whose parent was itself a full checkpoint, or a directory of
image directories named by their identity, which holds every image of a longer
chain.

### Restoring a pod from its annotations

On Kubernetes versions whose CRI has no `RestorePod`, the kubelet never sets
`CreateTaskRequest.checkpoint`. Pod annotations select the same restore
instead, once containerd passes them to the containers' specs:

```toml
[plugins."io.containerd.cri.v1.runtime".containerd.runtimes.runsc]
  runtime_type = "io.containerd.runsc.v1"
  pod_annotations = [ "dev.gvisor.internal.restore.*" ]
```

-   `dev.gvisor.internal.restore.host-image-path`: the host path of the
    checkpoint to restore the pod from. A pod whose checkpoint does not exist
    fails to start; it does not start afresh.
-   `dev.gvisor.internal.restore.direct`: `true` restores with `--direct`.
-   `dev.gvisor.internal.restore.background`: `true` restores with
    `--background`.
-   `dev.gvisor.internal.restore.paused`: `true` restores with `--paused` (see
    [Restoring paused](#restoring-paused)). The pod's containers are `PAUSED`
    once started, and its sandbox runs nothing until one of them is resumed
    through the task service's `Resume` (`ctr task resume`), which resumes them
    all; resuming the others then does nothing. The kubelet never resumes
    them: something else must, such as a node agent that does once the pod's
    network policy is programmed for its new address. If containerd restarts
    while a task is paused, CRI reports its container's state as unknown.
    Stopping or deleting a pod that was never resumed ends the whole pod at
    the first `SIGKILL` of any of its containers, without anything in it
    running, as [Restoring paused](#restoring-paused) describes.

The image path may hold the checkpoint in an object store (see
[Checkpoint images in object stores](#checkpoint-images-in-object-stores)):
the shim learns which containers a checkpoint holds from `runsc image
inspect`, which reads the image wherever runsc restores it from.

The shim removes these annotations from the specs it passes to runsc, and
refuses any other annotation with the `dev.gvisor.internal.restore.` prefix.
The restored pod's spec is validated against the checkpointed one as with any
restore (see below), so the containers that the checkpoint holds must have the
same names, images and commands.

## Restore validation

A restore checks that the sandbox it brings back still matches what it finds on
the host, and fails rather than letting the application run on top of
something else.

### Specs

The `--restore-spec-validation` flag (`enforce` by default, or `warning` or
`ignore`) compares each restored container's OCI spec with the spec it was
checkpointed with. What places a container on the host may change: its
environment, hostname, cgroup (including the pod cgroup that the containerd
shim records in `dev.gvisor.spec.cgroup-parent`), resources and OOM score
adjustment, and the sources of its mounts. What the checkpointed processes
depend on may not: among others their arguments, user, capabilities, mounts'
destinations and options, and the image the container was created from, as its
container manager names it (`io.kubernetes.cri.image-name` for containerd,
`io.kubernetes.cri-o.ImageName` for CRI-O). So a sandbox may be restored into a
new Kubernetes pod whose name, UID, IP address, labels, memory request and
limit differ, but not with another image or another command.

### Files

A checkpoint does not contain the files of the filesystems that gVisor reaches
through its gofer, such as the containers' root filesystems: the restored sandbox
reopens them. The `--restore-validate-files` flag selects the files whose size
and modification time a restore compares with the checkpoint's, failing if
either changed:

-   `rootfs` (default): the files of the containers' root filesystems, that is,
    their images.
-   `all`: also the files of the containers' mounts.
-   `none`: no file.

Only the files that the checkpoint holds, such as running executables and their
libraries and open files, are checked: the checkpoint knows no others. A
container restored onto another version of its image, whose executable or
libraries differ, fails to restore instead of crashing. Mounts are not checked
by default because their contents may legitimately change between checkpoint
and restore: Kubernetes writes `/etc/hosts`, `/etc/hostname` and
`/etc/resolv.conf` for each pod, and a volume may be written by other
containers, pods or the host while the sandbox is checkpointed. `all` suits
sandboxes whose mounts do not change, such as read-only volumes.

`--restore-validate-files-exclude` takes comma-separated absolute paths under
which, in every container, a restore checks no file, whatever
`--restore-validate-files` says: the mounts whose files the container manager
writes anew for every restore, such as credentials or configuration it hands
the restored sandbox, which a process that held one open at the checkpoint
would otherwise fail the restore with. With `--restore-validate-files=all
--restore-validate-files-exclude=/run/secrets`, the restore checks the files of
every mount but those under `/run/secrets`. A path excludes everything under
it, whether a mount or a directory of the root filesystem.

To compare them, a checkpoint reads the size and modification time of each file
it holds from the host, a `stat` each while the sandbox is paused. By default
(`--save-remote-metadata=all`) it reads them for every file, whatever a restore
will check. With `--save-remote-metadata=validated`, it reads them only for the
files that a restore under the sandbox's own `--restore-validate-files` checks,
which shortens the pause of a sandbox holding many files that it does not
check; a restore under another `--restore-validate-files` that checks a file
whose metadata the checkpoint did not read fails.

The files that a checkpoint holds are those that something in the sandbox pins
as it is saved: an open file, a mapped one (such as a running executable, even
with its file descriptor closed), a working or root directory, a mount point, a
bound socket, a watched file, and their directories. A checkpoint evicts every
other file from the gofer's dentry cache before it saves: by default in its
pause, or, with `--save-dentry-eviction=running`, while the sandbox runs, just
before the pause, which then evicts only the files looked up since; evicting
files takes the checkpoint's pause tens of milliseconds where they are many. So
a container checkpointed with `--leave-running`, which runs on and changes its
files, may be restored as long as no pinned file is gone or, where checked,
changed: one it only looked up is looked up again, as it is on the host. A
restore that fails stops the sandbox and the gofer that it started, so that
waiting on the container returns.

A restore reopens the files that the checkpoint holds one at a time, each after
its directory, at the cost of a lookup on the host each: a few milliseconds
each on a root filesystem freshly mounted for the restored container.
`--restore-file-parallelism=N` reopens up to N of each filesystem's files at
once, the files of a directory once the directory is reopened, so that the
restore takes about as many lookups as the tree of files is deep. A parallel
restore that fails to reopen several files reports the first of them by path.

## Checkpoint images in object stores

`runsc checkpoint` and `runsc restore` can keep an image in an object store
instead of the image path: the image path then holds only a file of options
that selects the store, and a separate process, the checkpoint gofer, reads and
writes the image's files as objects named by an object prefix and the file's
name (`checkpoint.img`, `pages_meta.img`, `pages.img`, and
`layers/<identity>/pages_meta.img` and `layers/<identity>/pages.img` for the
image's layers). Checkpoint with `--compression=none` to restore with
`--background`, which then loads pages from the store while the application
runs.

For Google Cloud Storage, the file is `gcs_opts.json`:
`{"bucket": "<bucket>", "object_prefix": "<prefix>"}`.

For an S3-compatible object store (Amazon S3, MinIO, SeaweedFS, Ceph's RADOS
Gateway and others), the file is `s3_opts.json`:

```json
{
  "endpoint": "https://s3.example.com",
  "bucket": "checkpoints",
  "object_prefix": "my-sandbox/",
  "credentials": {"access_key_id": "<id>", "secret_access_key": "<secret>"}
}
```

-   `endpoint`: the URL of the store; without it, the store is Amazon S3 in
    `region`.
-   `socket`: the absolute path of a Unix domain socket on which the store at
    `endpoint` is served, as by a proxy on the host. Requests connect to it,
    whatever `endpoint`'s host, and not through a proxy of the environment;
    each connection dials it anew, so a store that restarts on a new socket at
    the same path is found again (with `pages_retry`, a background restore
    waits for it meanwhile). It requires an `endpoint`.
-   `region`: the region requests are signed for (default: the AWS SDK's
    configuration, such as `AWS_REGION`, or `us-east-1` with an `endpoint`).
-   `bucket` and `object_prefix`: where the objects are; the prefix is
    prepended to file names as is (end it with `/` to make it a directory).
-   `layers_prefix`: where the image's layers are, if not under
    `object_prefix` in `layers/`: the files of the layer `<identity>` are then
    `<layers_prefix><identity>/pages_meta.img` and `.../pages.img`. A store
    that keeps each image once, as `<layers_prefix><identity>/`, restores any
    of them with `object_prefix` set to its directory and `layers_prefix` to
    their parent.
-   `etags`: the ETag of each file to read that has one, by its path in the
    image (`"pages.img"`, `"layers/<identity>/pages.img"`, ...), as the store
    answered its upload. Every read of such a file asks the store for that
    version of its object (`If-Match`), and fails without retrying where the
    store holds another version or none, so that a restore whose files were
    lost or written over fails before it loads anything.
-   `urls_file`: the absolute path of a file holding, as a JSON object, the URL
    of each file to read, by its path in the image, as for `etags`, presigned
    for `GET` with the store's query authentication (such as Signature Version
    4's `X-Amz-Signature`) by a host that holds the store's credentials: the
    checkpoint gofer then holds none and signs nothing, and reads each file at
    its URL as given, with the `Range` and `If-Match` it asks, which such a URL
    does not sign, and none of the store's own `x-amz-*` headers, which its
    signature would have to. It reads no file without a URL and writes none, so
    it suits a restore; `credentials`, `credentials_file` and `profile` must not
    be given. The host signs the URLs for a short time and signs them again as
    they near their expiry, replacing the file whole (written beside it and
    renamed over it): the gofer reads it again once a URL has less than a third
    of its life left (`X-Amz-Date`, `X-Amz-Expires`), and once where the store
    refuses a URL (403), if the file has changed since; otherwise a refusal fails
    the read at once, as refused credentials do. The file must be readable by its
    owner alone, as `credentials` are, and a URL's query is never logged. Keep it
    apart from the image path, on a tmpfs: once its host stops signing the URLs
    again, they lapse within their short life.
-   `served_file`: the absolute path of a file that the checkpoint gofer keeps
    the number of bytes of pages files it has read in, and the number of GETs
    of them it made (two decimal numbers, a space between them, and a
    newline): of `pages.img`, the image's and its layers', the bytes of the
    ranges the store delivered, each counted once however often it was read,
    as they arrive; and each GET as it is made, answered or not: how far a
    restore's reads have gone, as a host bounding a checkpoint's wait on them
    can tell, and whether they go on while the store delivers nothing, as one
    that is away does. The gofer removes a file left at that path as it starts,
    writes it once it has made a GET of a pages file, and replaces it whole, a
    new file renamed over it, within a quarter of a second of each change and
    as it ends, so a reader always reads whole counts. A gofer that reads no
    pages file, as `runsc image inspect`'s, never writes it.
-   `addressing`: `path` (`https://host/bucket/key`, the default with an
    `endpoint`, as most stores other than Amazon S3 require) or `virtual`
    (`https://bucket.host/key`).
-   `credentials` (`access_key_id`, `secret_access_key`, `session_token`), or
    `credentials_file` and `profile` (a file in the format of
    `~/.aws/credentials`); without them, the AWS SDK's default chain provides
    credentials (environment variables, shared files, web identity, container
    and instance metadata). The checkpoint gofer refuses an options file or
    `credentials_file` owned by a user other than root and the one that runs
    runsc, or that users other than its owner may write, or, if it holds
    credentials, read: make them readable and writable by their owner only
    (`chmod 600`).
-   `max_attempts` (default 5): requests are retried on throttling, server
    errors and connection errors, with exponential backoff; a read whose
    response ends early continues where it ended.
-   `request_timeout_seconds` (default 30): each request, with its retries,
    fails after this time plus the time its bytes take at 1 MiB/s, so that a
    stalled store fails a checkpoint or restore rather than hangs it.
-   `read_bytes` and `read_parallel` (default 16 MiB and 8): the size of reads
    of `pages.img` and the number in flight, each on a connection of its own.
    A background restore keeps all of them in flight but one; an S3 connection
    delivers 85-90 MB/s, so `read_parallel` sets the bandwidth a restore asks
    of the store.
-   `pages_retry` (default none): `"while-running"` retries reads of
    `pages.img`, the image's and its layers', for as long as the sandbox runs
    rather than `max_attempts` times, after a backoff of up to 10 seconds that
    grows from 1 second, each attempt still bounded by
    `request_timeout_seconds`. A restore whose pages are loaded in the
    background (`--background`) then waits for a store that is away for a
    while, as when it restarts, instead of failing the load and ending the
    sandbox: meanwhile, an application that touches a page not yet loaded
    waits for it. So does the save/restore exec binary that runs after the
    restore, whose timeout skips the time while tasks wait for pages and the
    pages file's reader retries reads that failed: a store away for longer
    than the timeout does not end the sandbox through it, and a binary that
    hangs otherwise is still killed at its timeout, which ends the sandbox.
    Such a read's GET is made once by the S3 client (`max_attempts` does not
    apply to it), and while the store neither begins to answer it nor sends a
    byte of its answer for 10 seconds, the read counts as retrying, its GET
    going on within its own time: a store that is away, or accepts requests
    and never answers them, is known as such within seconds, and one that is
    only slow still delivers. Errors that recur,
    as a missing object or refused credentials, still fail the restore at
    once, and the other files are read as `max_attempts` says, so that a
    restore whose store is away fails before it begins. A store that stays
    away keeps the sandbox waiting until it is killed, which waits for none of
    its reads (see [Background Restore](#background-restore)).
-   `write_part_bytes` and `write_parallel` (default 32 MiB and 4): `pages.img`
    is uploaded in a multipart upload of parts of this size (at least 5 MiB; a
    file smaller than a part is uploaded at once), this many at a time. A
    failed checkpoint aborts its upload; a checkpoint gofer that is killed
    cannot, so configure the bucket to delete incomplete multipart uploads
    after a day, as stores allow with a lifecycle rule.

A restore from an S3-compatible store can leave the node a copy of the pages
files it reads, so that the node holds the image without downloading it again.
Stage the image path with a directory `pages-cache` that holds, for each pages
file to keep, a file of its size at the path the gofer reads it at
(`pages-cache/pages.img`, `pages-cache/layers/<identity>/pages.img`), sparse as
`truncate` makes it. The checkpoint gofer allocates each file's blocks as it
opens it, and does not cache a file for which the disk has no room. It writes
the bytes of each read of a pages file into that file, at their offsets, from
buffers of its own rather than the sandbox's memory, behind the read and with
`O_DIRECT`, one write at a time and, while the restore loads, writing at most
half the time, so that the restore's reads keep the rest of a disk the store
shares (a write that does not fit its 64 MiB queue is skipped). It checks
each page the image refers to against the page hashes of `pages_meta.img`, which
it reads from the store itself. Once the restore has loaded every page, it reads
from the store the pages not checked yet, syncs the files, and writes beside
each file its marks (`pages.img.marks`): a bitmap of the pages checked, and a
flag set where every page the image refers to is. It does so within a minute,
and writes nothing to the files after: a file without complete marks then is
not to be used. `runsc wait --restore` returns once the marks are written; the
restore's log says what the cache holds.

## Working sets

With `--working-set-window` (a runsc flag, given when the sandbox is
restored), gVisor records which memory the application touches after a
restore, in the order it touches it, for that long (`3s` covers the first
requests a restored application serves) or until the next checkpoint, in units
of `--working-set-unit` (`64K` by default, or `4K`). The next checkpoint saves
this working set in its image; a checkpoint of a sandbox that was not restored
since, or that was restored without recording, keeps the set it was restored
with. A sandbox restored with `--paused` starts recording when it is first
resumed, since its application runs nothing before.

A sandbox that was never restored, or restored from an image without a set,
has no set to save, so a restore of its image reads its memory in file order
alone, and every first touch waits for its own read. With
`--working-set-after-save=if-none`, a checkpoint that leaves such a sandbox
running (`--leave-running`) records its set as it resumes, as a restore does,
so that its next image carries what the application touched first after the
checkpoint. Its memory stays where it is; the checkpoint unmaps it from the
application as it resumes, so that each first touch takes a page fault and is
seen.

Recording is off by default (`--working-set-window=0`), since it costs every
restore some speed: while it lasts, gVisor maps memory into the application in
units of `--working-set-unit`, so that the set holds no more than was touched,
and the application takes a page fault for each unit it touches first. At
64 KiB on systrap that is about 0.2-0.5 ms per MiB touched: an application
touching all of 512 MiB right after a restore took 0.17-0.25 s longer
(0.10-0.15 s for a Python one). `4K` records no memory that was not touched,
at the cost of a page fault for every page.

Since what an application touches first after a restore varies little from
one restore to the next, a background restore of an image that holds a working
set (`--background`) reads the set's pages before the rest of `pages.img`,
while faults still come first, unless `--working-set-prefetch=off`. It does so
only from a store that serves reads in parallel, as an object store does, and
only if the image takes longer than 300 ms to load whole: on a disk, where
faults go before all other reads and read ahead, reading the set first delayed
them. Pages between the set's that its reads would skip are loaded with it.
With `--restore-bulk-hold` (a duration, `0` by default), it reads the set at
once, whatever the image's size, and then the rest one read at a time until
that long after the restore, and again until that long after the first resume
of a sandbox restored with `--paused`: reading the rest at full speed takes CPU
time and bandwidth from the application just as it comes back. The hold ends
early once the application has waited for 32 MiB of memory outside the set.
Rewriting the image with `--working-set-first` makes reading it one sequential
read of the head of `pages.img`, which matters on object stores, where every
read is a request.

The restore's log reports how much of what the application touched the
restored image's working set held, and how much of it was not touched; the
metrics `/checkpoint/working_set_hit_bytes`, `/checkpoint/working_set_miss_bytes`
and `/checkpoint/working_set_unused_bytes` count the same.

## Networking

Checkpoint/restore is supported with `--network=sandbox` (default),
`--network=none`, and `--network=host`.

With `--network=host`, host sockets cannot be saved, so:

-   Checkpoint with `--leave-running` does not touch the running sandbox's
    sockets. It keeps using them as before.
-   TCP listening sockets are re-created during restore and keep accepting new
    connections. Connections that were pending in the backlog at checkpoint time
    are lost. If the listen address cannot be bound on the restoring host, the
    listener socket will fail to restore (subsequent operations on it will
    return errors), but the sandbox restore operation will still succeed.
-   Sockets that were connected at checkpoint time return `ECONNRESET`, and
    `epoll_wait` on them returns `EPOLLERR | EPOLLHUP` immediately. Applications
    must reconnect after restore.
-   Network configuration visible inside the sandbox (interface statistics, TCP
    buffer sizes) reflects the host the sandbox was restored on.

## Clocks

The clocks behave across checkpoint and restore as they do across a Linux system
suspend and resume:

-   `CLOCK_MONOTONIC` does not count the time that the sandbox spends
    checkpointed, or restoring. When the restored application resumes, it
    continues from its value at checkpoint time. Timers and timeouts based on
    it, such as `sleep(3)`, `poll(2)` and `epoll_wait(2)` timeouts, and
    `CLOCK_MONOTONIC` timers, keep at least the time that they had left at
    checkpoint time. They do not all expire at once on restore.
-   `CLOCK_BOOTTIME` counts the time that the sandbox spends checkpointed. After
    restore, it jumps forward by that time. `CLOCK_BOOTTIME` timers that became
    due during that time expire on restore.
-   `CLOCK_REALTIME` is the time of day on the host that the sandbox was
    restored on, so it also jumps forward by the time that the sandbox spent
    checkpointed. Timers set for an absolute `CLOCK_REALTIME` time that passed
    during that time expire on restore. As on Linux, relative `CLOCK_REALTIME`
    sleeps and timers measure their duration with `CLOCK_MONOTONIC`.

## Checkpoint & Restore with different CPU features

When restoring a state file, gVisor verifies that the target host machine
possesses all the CPU features enabled on the machine where the checkpoint
snapshot was created.

gVisor allows users to specify a list of *allowed* CPU features using the
annotation `dev.gvisor.internal.cpufeatures`. Only the host CPU features present
in this annotation list will be enabled. By doing this, users are able to
stabilize the list of CPU features that will be exposed to applications in the
sandbox, which makes it possible to checkpoint and restore among machines with
different set of CPU features.

CPU features in the annotation should be comma-separated. A comprehensive list
of all supported CPU features can be found
[here](https://github.com/gvisor/gvisor/blob/61f4c77225e1f5128cad8982f3af0d4278494bd4/pkg/cpuid/features_amd64.go#L457).

The runsc command `runsc cpu-features` lists all CPU features on the current
machine.

Example to retrieve the cpu-features from statefile and `runsc cpu-features`:

```bash
runsc statefile --get cpu_features <image-path>/checkpoint.img | tr , '\n' | sort > checkpoint.txt
runsc cpu-features | tr , '\n' | sort > host.txt
comm -23 checkpoint.txt host.txt  # Prints features missing on this host.
```

Both commands also accept `--bitmask` to output the CPU features as
comma-separated hex `uint32` block bitmasks:

```bash
runsc statefile --get cpu_features --bitmask <image-path>/checkpoint.img
runsc cpu-features --bitmask
```

## GPU Checkpoint/Restore

gVisor supports checkpointing and restoring containers that use GPUs by
leveraging [cuda-checkpoint](https://github.com/NVIDIA/cuda-checkpoint).

When a snapshot is created via `runsc checkpoint`, the user can provide the
`--cuda-checkpoint-path` flag to indicate the path to the `cuda-checkpoint`
binary in the container filesystem. This enables `cuda-checkpoint` automation.

Before pausing the container, gVisor will collect all the CUDA processes in the
sandbox and checkpoint them using `cuda-checkpoint`. Note that `cuda-checkpoint`
is invoked in parallel across all processes for performance. Once all
`cuda-checkpoint` invocations succeed, the regular gVisor checkpointing
procedure continues.

On restore, after the kernel is restored and started, all CUDA processes which
were checkpointed earlier are toggled back on using `cuda-checkpoint`. `runsc
restore` does not require any special flags. If the snapshot was created with
`runsc checkpoint --cuda-checkpoint-path`, then the same configuration will
automatically be used on restore.

### Limitation

GPU checkpoint/restore is not supported on the arm64 architecture due to lack of
support in [cuda-checkpoint](https://github.com/NVIDIA/cuda-checkpoint).

[leave-running]: https://github.com/moby/moby/pull/37360
[checkpoint-dir]: https://github.com/moby/moby/issues/37344

## Application-Driven Checkpoint/Restore

In addition to the `runsc checkpoint` CLI command, gVisor lets the workload
*inside* the sandbox trigger checkpoints and synchronize with restore, without
any external call to `runsc`. This is useful for applications that want to
checkpoint at a specific, self-determined point (for example, after warming up a
cache or finishing initialization) and for applications that need to react to
being restored.

This functionality is configured through OCI runtime spec
**annotations** and is exposed to the workload through files under
`/proc/gvisor/`.

### Enabling and Configuration

The files `/proc/gvisor/checkpoint` and `/proc/gvisor/spec_environ` are always
present in the sandbox.

By default, `/proc/gvisor/checkpoint` is read-only (mode `0444`): a workload can
read it to *wait* for the next resume/restore (which might be triggered
externally, e.g., via `runsc checkpoint`).

To allow the workload to *trigger* a checkpoint from within the container:

1.  Specify where the checkpoint files should be written by setting the
    `dev.gvisor.internal.checkpoint.path` annotation on the **root/first
    container**.
2.  Enable write access to the checkpoint file by setting
    `dev.gvisor.internal.checkpoint.enable=true` on the specific container that
    needs to trigger the checkpoint. This makes `/proc/gvisor/checkpoint`
    writable (mode `0666`) for that container.

Note that `dev.gvisor.internal.checkpoint.enable` is a per-container setting,
allowing some containers to trigger checkpoints while others can only observe
them. However, the `path` annotation must be set on the root container to
configure the snapshot destination for the entire sandbox; if `path` is not set,
attempts to trigger a checkpoint will fail.

> Note: The `path` annotation must be set on the root container; it configures
> the snapshot destination for the whole sandbox. The `enable` annotation is
> evaluated per container.

### Checkpoint options

When checkpointing is driven by the workload, the options normally passed as
flags to `runsc checkpoint` are instead provided as annotations on the
root/first container:

Annotation                                                    | Description                                                                                           | Default
------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- | -------
`dev.gvisor.internal.checkpoint.path`                         | Directory where checkpoint files are written. Required to enable.                                     | (required)
`dev.gvisor.internal.checkpoint.enable`                       | Per-container; makes `/proc/gvisor/checkpoint` writable so the workload can trigger a checkpoint.     | `false`
`dev.gvisor.internal.checkpoint.resume`                       | Keep the sandbox running after the checkpoint (analogous to `--leave-running`).                       | `false`
`dev.gvisor.internal.checkpoint.compression`                  | Compression level: `none` or `flate-best-speed` (see [Compression](#compression)).                    | none
`dev.gvisor.internal.checkpoint.direct`                       | Use `O_DIRECT` for checkpoint I/O (see [Direct I/O](#direct-io)).                                     | `false`
`dev.gvisor.internal.checkpoint.exclude-committed-zero-pages` | Skip saving committed zero pages (see [Exclude Committed Zero Pages](#exclude-committed-zero-pages)). | `false`
`dev.gvisor.internal.checkpoint.cuda-checkpoint-path`         | Path to the `cuda-checkpoint` binary (see [GPU Checkpoint/Restore](#gpu-checkpointrestore)).          | (unset)
`dev.gvisor.internal.checkpoint.cuda-checkpoint-sequential`   | Run `cuda-checkpoint` sequentially instead of in parallel.                                            | `false`
`dev.gvisor.internal.checkpoint.save-restore-exec-argv`       | Argv of a binary to exec around save/restore.                                                         | (unset)
`dev.gvisor.internal.checkpoint.save-restore-exec-timeout`    | Timeout for the save/restore exec binary (e.g. `30s`).                                                | 10 minutes

### Triggering and waiting via `/proc/gvisor/checkpoint`

The `/proc/gvisor/checkpoint` file is the workload's interface to the
checkpoint/restore machinery. It behaves like a character device with the
following protocol:

1.  **Open** the file. The open registers interest in the *next* checkpoint.
    This means you can open the file and then trigger a checkpoint without
    racing against it completing.
2.  **Write** `1` (or `1\n`, so `echo 1` works) to trigger a checkpoint. Writing
    requires `dev.gvisor.internal.checkpoint.enable=true`. Writing is optional —
    a process can simply read the file to passively wait for a checkpoint
    triggered by some other process. Triggering a second save by writing to the
    same file will fail with `ENXIO`.
3.  **Read** the file. The read blocks until the checkpoint completes and then
    returns one of the following lines:
    -   `resume` — the checkpoint completed and the original workload has
        resumed running (this is what the process that triggered the checkpoint
        sees when the sandbox keeps running).
    -   `restore` — execution is continuing inside a freshly *restored*
        instance, i.e. this process is running in the restored sandbox.
    -   `error` — the checkpoint failed; the workload resumes running anyway.

After the result is determined, reads always return the same value. To wait for
a *subsequent* checkpoint, the file must be opened again.

The `resume` vs. `restore` distinction lets a workload tell whether it is the
original (post-checkpoint) process or the restored copy, which is handy for
performing different post-checkpoint vs. post-restore actions on the same code
path.

For example, from a shell inside an enabled container:

```bash
# Open FD 3, trigger a checkpoint, then read the outcome.
exec 3<>/proc/gvisor/checkpoint
echo 1 >&3
cat <&3   # blocks until resume/restore completes, prints "resume" or "restore"
```

### Reading restore-time environment via `/proc/gvisor/spec_environ`

When application-driven checkpointing is enabled, gVisor also exposes
`/proc/gvisor/spec_environ`. It contains the environment variables from the
container's spec (NULL-separated, in the same format as `/proc/<pid>/environ`).
Like `/proc/<pid>/environ`, it has mode `0400` and is owned by the container's
user (`process.user` in the spec), so only that user and root can read it.

Because the environment variables in the spec used to *restore* a container can
differ from the one used to create it, this file gives the workload a way to
read environment variables supplied at restore time. A common pattern is to wait
on `/proc/gvisor/checkpoint`, and once it reports `restore`, re-read
`/proc/gvisor/spec_environ` to pick up new configuration injected by the
restoring environment.
