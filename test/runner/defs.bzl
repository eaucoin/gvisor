"""Defines a rule for syscall test targets."""

load("//tools:defs.bzl", "default_platform", "platform_capabilities", "platforms", "save_restore_platforms")

# Maps platform names to a GVISOR_PLATFORM_SUPPORT environment variable consumed by platform_util.cc
_platform_support_env_vars = {
    platform: ",".join(sorted([
        ("%s:%s" % (capability, "TRUE" if supported else "FALSE"))
        for capability, supported in support.items()
    ]))
    for platform, support in platform_capabilities.items()
}

def _runner_test_impl(ctx):
    # Generate a runner binary.
    runner = ctx.actions.declare_file(ctx.label.name)
    setup = ""
    if ctx.attr.requires_atime:
        setup = "%s --require-atime " % ctx.executable._setup_container.short_path
    runner_content = "\n".join([
        "#!/bin/bash",
        "set -euf -x -o pipefail",
        "if [[ -n \"${TEST_UNDECLARED_OUTPUTS_DIR}\" ]]; then",
        "  mkdir -p \"${TEST_UNDECLARED_OUTPUTS_DIR}\"",
        "  chmod a+rwx \"${TEST_UNDECLARED_OUTPUTS_DIR}\"",
        "fi",
        "exec %s%s %s \"$@\" %s\n" % (
            setup,
            ctx.files.runner[0].short_path,
            " ".join(ctx.attr.runner_args),
            ctx.files.test[0].short_path,
        ),
    ])
    ctx.actions.write(runner, runner_content, is_executable = True)

    # Return with all transitive files.
    runfiles = ctx.runfiles(
        transitive_files = depset(transitive = [
            target.data_runfiles.files
            for target in (ctx.attr.runner, ctx.attr.test)
            if hasattr(target, "data_runfiles")
        ]),
        files = ctx.files.runner + ctx.files.test,
        collect_default = True,
        collect_data = True,
    )
    if ctx.attr.requires_atime:
        runfiles = runfiles.merge(ctx.attr._setup_container[DefaultInfo].default_runfiles)
        runfiles = runfiles.merge(ctx.runfiles(files = [ctx.executable._setup_container]))
    return [DefaultInfo(executable = runner, runfiles = runfiles)]

_runner_test = rule(
    attrs = {
        "runner": attr.label(
            default = "//test/runner:runner",
        ),
        "test": attr.label(
            mandatory = True,
        ),
        "runner_args": attr.string_list(),
        "requires_atime": attr.bool(
            doc = "Enable host-backed atime updates; requires CAP_SYS_ADMIN on noatime mounts.",
        ),
        "_setup_container": attr.label(
            default = "//test/runner/setup_container",
            executable = True,
            cfg = "target",
        ),
        "data": attr.label_list(
            allow_files = True,
        ),
    },
    test = True,
    implementation = _runner_test_impl,
)

def _syscall_test(
        test,
        platform,
        use_tmpfs,
        tags,
        debug,
        network = "none",
        limit_ephemeral_ports = False,
        file_access = "exclusive",
        overlay = False,
        add_host_uds = False,
        add_host_connector = False,
        add_host_fifo = False,
        add_host_tty = False,
        iouring = False,
        container = None,
        one_sandbox = True,
        fusefs = False,
        directfs = False,
        leak_check = False,
        save = False,
        save_background = False,
        save_resume = False,
        dirty_tracking_verify = False,
        dirty_tracking_unit = 0,
        dirty_tracking = "wp",
        save_incremental = False,
        cow = False,
        cow_break = "",
        nftables = False,
        kvm_use_cpu_nums = True,
        in_sandbox_cgroup = "v1",
        requires_atime = False,
        **kwargs):
    limit_ephemeral_ports = limit_ephemeral_ports and (network == "host" or platform == "native")
    if limit_ephemeral_ports:
        container = True

    # Prepend "runsc" to non-native platform names.
    full_platform = platform if platform == "native" else "runsc_" + platform

    # Name the test appropriately.
    name = test.split(":")[1] + "_" + full_platform
    if file_access == "shared":
        name += "_shared"
    if overlay:
        name += "_overlay"
    if network != "none":
        name += "_" + network + "net"
    if fusefs:
        name += "_fuse"
    if directfs:
        name += "_directfs"
    if save:
        name += "_save"
    if save_background:
        name += "_background"
    if save_resume:
        name += "_save_resume"
    if dirty_tracking_verify:
        name += "_verify"
    if dirty_tracking_unit:
        name += "_%dk" % (dirty_tracking_unit // 1024)
    if (dirty_tracking_verify or save_incremental) and dirty_tracking != "wp":
        name += "_" + dirty_tracking
    if save_incremental:
        name += "_incremental"
    if cow:
        name += "_cow"
    if cow_break:
        name += "_break_" + cow_break
    if nftables:
        name += "_nftables"

    # Apply all tags.
    if tags == None:
        tags = []

    # Add the full_platform and file access in a tag to make it easier to run
    # all the tests on a specific flavor. Use --test_tag_filters=runsc_systrap,file_shared.
    tags = list(tags)
    tags += [full_platform, "file_" + file_access]

    if save or save_resume:
        tags.append("allsave")
        if platform in save_restore_platforms:
            if save_incremental:
                tags.append("save_incremental")
            elif dirty_tracking_verify:
                tags.append("save_verify")
            elif save:
                tags.append("save_restore")
            if cow:
                # Its own tag only: the save_resume tier leaves it out.
                tags.append("save_cow")
            elif save_resume:
                tags.append("save_resume")

    # Hash this target into one of 15 buckets. This can be used to
    # randomly split targets between different workflows.
    hash15 = hash(native.package_name() + name) % 15
    tags.append("hash15:" + str(hash15))
    tags.append("hash15")

    # Disable off-host networking.
    tags.append("requires-net:loopback")
    tags.append("requires-net:ipv4")
    tags.append("block-network")

    # gotsan makes sense only if tests are running in gVisor.
    if platform == "native":
        tags.append("nogotsan")

    if container == None:
        # Containerize in the following cases:
        #  - "container" is explicitly specified as a tag
        #  - Running tests natively
        #  - Running tests with host networking
        container = "container" in tags or network == "host"

    if platform == "native":
        # The "native" platform supports everything.
        platform_support = ",".join(sorted([
            ("%s:TRUE" % key)
            for key in platform_capabilities[default_platform].keys()
        ]))
    else:
        platform_support = _platform_support_env_vars.get(platform, "")

    runner_args = [
        # Arguments are passed directly to runner binary.
        "--platform=" + platform,
        "--platform-support=" + platform_support,
        "--network=" + network,
        "--use-tmpfs=" + str(use_tmpfs),
        "--fusefs=" + str(fusefs),
        "--file-access=" + file_access,
        "--overlay=" + str(overlay),
        "--add-host-uds=" + str(add_host_uds),
        "--add-host-connector=" + str(add_host_connector),
        "--add-host-fifo=" + str(add_host_fifo),
        "--add-host-tty=" + str(add_host_tty),
        "--strace=" + str(debug),
        "--debug=" + str(debug),
        "--container=" + str(container),
        "--one-sandbox=" + str(one_sandbox),
        "--iouring=" + str(iouring),
        "--directfs=" + str(directfs),
        "--leak-check=" + str(leak_check),
        "--save=" + str(save),
        "--save-background=" + str(save_background),
        "--save-resume=" + str(save_resume),
        "--dirty-tracking-verify=" + str(dirty_tracking_verify),
        "--dirty-tracking-unit=" + str(dirty_tracking_unit),
        "--save-incremental=" + str(save_incremental),
        "--dirty-tracking=" + dirty_tracking,
        "--cow=" + str(cow),
        "--cow-break=" + cow_break,
        "--nftables=" + str(nftables),
        "--kvm-use-cpu-nums=" + str(kvm_use_cpu_nums),
    ]

    if in_sandbox_cgroup:
        runner_args.append("--in-sandbox-cgroup=" + in_sandbox_cgroup)

    if limit_ephemeral_ports:
        runner_args.append("--limit-ephemeral-ports")

    # Trace points are platform agnostic, so enable them for ptrace only.
    if platform == "ptrace":
        runner_args.append("--trace")

    # Call the rule above.
    _runner_test(
        name = name,
        test = test,
        # Native always uses a host directory; FUSE variants use guest tmpfs.
        requires_atime = requires_atime and (platform == "native" or not use_tmpfs),
        runner_args = runner_args,
        tags = tags,
        **kwargs
    )

def dirty_sources(platform):
    """Returns the dirty sources that the save variants of platform track with."""
    if platform in ["kvm", "systrap"]:
        return ["wp", "uffd"]
    return ["wp"]

def all_platforms():
    """All platforms returns a list of all platforms."""
    available = dict(platforms.items())
    available[default_platform] = platforms.get(default_platform, [])
    return available.items()

def syscall_test_variants(
        test,
        use_tmpfs = False,
        add_fusefs = False,
        add_overlay = False,
        add_host_uds = False,
        add_host_connector = False,
        add_host_fifo = False,
        add_host_tty = False,
        add_hostinet = False,
        add_directfs = True,
        one_sandbox = True,
        iouring = False,
        allow_native = True,  # buildifier: disable=unused-variable
        leak_check = True,
        debug = True,
        container = None,
        tags = None,
        save = False,
        save_resume = False,
        size = "medium",
        timeout = None,
        overlay = False,
        nftables = False,
        kvm_use_cpu_nums = False,
        in_sandbox_cgroup = "v1",
        **kwargs):
    """Generates syscall tests for all variants.

    Args:
      test: the test target.
      use_tmpfs: use tmpfs in the defined tests.
      add_fusefs: add a fusefs test.
      add_overlay: add an overlay test.
      add_host_uds: setup bound UDS on the host.
      add_host_connector: setup host threads to connect to bound UDS created by sandbox.
      add_host_fifo: setup FIFO files on the host.
      add_host_tty: setup host TTY at /dev/tty.
      add_hostinet: add a hostinet test.
      add_directfs: add a directfs test.
      one_sandbox: runs each unit test in a new sandbox instance.
      iouring: enable IO_URING support.
      allow_native: generate a native test variant.
      debug: enable debug output.
      container: Run the test in a container. If None, determined from other information.
      tags: starting test tags.
      leak_check: enables leak check.
      save: save restore test.
      size: test size.
      timeout: timeout for the test.
      save_resume: save resume test.
      overlay: add overlayfs test variants.
      nftables: if nftables is true, enable nftables.
      kvm_use_cpu_nums: use cpu numbers in kvm platform.
      in_sandbox_cgroup: cgroup version to use inside the sandbox.
      **kwargs: Additional test arguments; requires_atime enables host atime updates.
    """
    for platform, platform_tags in all_platforms():
        # Add directfs to the default platform variant.
        directfs = add_directfs and platform == default_platform
        _syscall_test(
            test = test,
            platform = platform,
            use_tmpfs = use_tmpfs,
            add_host_uds = add_host_uds,
            add_host_connector = add_host_connector,
            add_host_fifo = add_host_fifo,
            add_host_tty = add_host_tty,
            tags = platform_tags + tags,
            iouring = iouring,
            directfs = directfs,
            debug = debug,
            container = container,
            one_sandbox = one_sandbox,
            leak_check = leak_check,
            save = save,
            save_resume = save_resume,
            size = size,
            timeout = timeout,
            overlay = overlay,
            nftables = nftables,
            kvm_use_cpu_nums = kvm_use_cpu_nums,
            in_sandbox_cgroup = in_sandbox_cgroup,
            **kwargs
        )

    if add_overlay:
        _syscall_test(
            test = test,
            platform = default_platform,
            use_tmpfs = use_tmpfs,
            add_host_uds = add_host_uds,
            add_host_connector = add_host_connector,
            add_host_fifo = add_host_fifo,
            add_host_tty = add_host_tty,
            tags = platforms.get(default_platform, []) + tags,
            debug = debug,
            iouring = iouring,
            container = container,
            one_sandbox = one_sandbox,
            overlay = True,
            leak_check = leak_check,
            save = save,
            save_resume = save_resume,
            size = size,
            timeout = timeout,
            nftables = nftables,
            kvm_use_cpu_nums = kvm_use_cpu_nums,
            in_sandbox_cgroup = in_sandbox_cgroup,
            **kwargs
        )

    # Connected host sockets do not survive restore, so the save tests are
    # skipped and only the save_resume tests are generated.
    if add_hostinet and not save:
        _syscall_test(
            test = test,
            platform = default_platform,
            use_tmpfs = use_tmpfs,
            network = "host",
            add_host_uds = add_host_uds,
            add_host_connector = add_host_connector,
            add_host_fifo = add_host_fifo,
            add_host_tty = add_host_tty,
            tags = platforms.get(default_platform, []) + tags,
            debug = debug,
            iouring = iouring,
            container = container,
            one_sandbox = one_sandbox,
            leak_check = leak_check,
            save = save,
            save_resume = save_resume,
            size = size,
            timeout = timeout,
            nftables = nftables,
            kvm_use_cpu_nums = kvm_use_cpu_nums,
            in_sandbox_cgroup = in_sandbox_cgroup,
            **kwargs
        )
    if not use_tmpfs:
        # Also test shared gofer access.
        _syscall_test(
            test = test,
            platform = default_platform,
            use_tmpfs = use_tmpfs,
            add_host_uds = add_host_uds,
            add_host_connector = add_host_connector,
            add_host_fifo = add_host_fifo,
            add_host_tty = add_host_tty,
            tags = platforms.get(default_platform, []) + tags,
            iouring = iouring,
            debug = debug,
            container = container,
            one_sandbox = one_sandbox,
            file_access = "shared",
            leak_check = leak_check,
            save = save,
            save_resume = save_resume,
            size = size,
            timeout = timeout,
            nftables = nftables,
            kvm_use_cpu_nums = kvm_use_cpu_nums,
            in_sandbox_cgroup = in_sandbox_cgroup,
            **kwargs
        )
    if add_fusefs:
        _syscall_test(
            test = test,
            platform = default_platform,
            use_tmpfs = True,
            fusefs = True,
            add_host_uds = add_host_uds,
            add_host_connector = add_host_connector,
            add_host_fifo = add_host_fifo,
            add_host_tty = add_host_tty,
            tags = platforms.get(default_platform, []) + tags,
            debug = debug,
            container = container,
            one_sandbox = one_sandbox,
            leak_check = leak_check,
            save = save,
            save_resume = save_resume,
            size = size,
            timeout = timeout,
            nftables = nftables,
            kvm_use_cpu_nums = kvm_use_cpu_nums,
            in_sandbox_cgroup = in_sandbox_cgroup,
            **kwargs
        )

def syscall_test(
        test,
        use_tmpfs = False,
        add_fusefs = False,
        add_overlay = False,
        add_host_uds = False,
        add_host_connector = False,
        add_host_fifo = False,
        add_host_tty = False,
        add_hostinet = False,
        add_directfs = True,
        one_sandbox = True,
        iouring = False,
        allow_native = True,  # buildifier: disable=unused-variable
        leak_check = True,
        debug = None,
        container = None,
        tags = None,
        save = None,
        size = "medium",
        overlay = False,
        nftables = False,
        perf = False,
        kvm_use_cpu_nums = False,
        in_sandbox_cgroup = "v1",
        cow_negative_control = "",
        **kwargs):
    """syscall_test is a macro that will create targets for all platforms.

    Args:
      test: the test target.
      use_tmpfs: use tmpfs in the defined tests.
      add_fusefs: add a fusefs test.
      add_overlay: add an overlay test.
      add_host_uds: setup bound UDS on the host.
      add_host_connector: setup host threads to connect to bound UDS created by sandbox.
      add_host_fifo: setup FIFO files on the host.
      add_host_tty: setup host TTY at /dev/tty.
      add_hostinet: add a hostinet test.
      add_directfs: add a directfs test.
      one_sandbox: runs each unit test in a new sandbox instance.
      iouring: enable IO_URING support.
      allow_native: generate a native test variant.
      debug: enable debug output.
      container: Run the test in a container. If None, determined from other information.
      tags: starting test tags.
      leak_check: enables leak check.
      save: enables save/restore and save/resume test variants.
      size: test size.
      overlay: add overlayfs test variants.
      nftables: if nftables is true, enable nftables.
      perf: test is a benchmark.
      kvm_use_cpu_nums: use cpu numbers in kvm platform.
      in_sandbox_cgroup: cgroup version to use inside the sandbox.
      cow_negative_control: if not empty, a dirty tracking path (as
        --TESTONLY-cow-break names it) whose copies a negative control of the
        copy-on-write variant disables, on systrap: it passes only if a save
        of one of its test cases finds pages written without being captured by
        that path, and the other test cases pass.
      **kwargs: Additional test arguments; requires_atime enables host atime updates.
    """
    if not tags:
        tags = []

    # Debug logs and save/save_resume test variants are disabled by default for
    # benchmarks and enabled by default otherwise.
    if debug == None:
        debug = not perf
    if save == None:
        # add_host_tty is not compatible with save/resume
        save = not perf and not add_host_tty
    if perf:
        tags.append("perf")

    if allow_native:
        _syscall_test(
            test = test,
            platform = "native",
            use_tmpfs = False,
            add_host_uds = add_host_uds,
            add_host_connector = add_host_connector,
            add_host_fifo = add_host_fifo,
            add_host_tty = add_host_tty,
            tags = tags,
            iouring = iouring,
            debug = debug,
            container = container,
            one_sandbox = one_sandbox,
            kvm_use_cpu_nums = kvm_use_cpu_nums,
            in_sandbox_cgroup = in_sandbox_cgroup,
            **kwargs
        )

    syscall_test_variants(
        test,
        use_tmpfs,
        add_fusefs,
        add_overlay,
        add_host_uds,
        add_host_connector,
        add_host_fifo,
        add_host_tty,
        add_hostinet,
        add_directfs,
        one_sandbox,
        iouring,
        allow_native,
        leak_check,
        debug,
        container,
        tags,
        False,  # save, generate all tests without save variant.
        False,  # save_resume, generate all tests without save_resume variant.
        size,
        overlay = overlay,
        nftables = nftables,
        kvm_use_cpu_nums = kvm_use_cpu_nums,
        in_sandbox_cgroup = in_sandbox_cgroup,
        **kwargs
    )

    # Add save and save_resume variants to all other variants generated above.
    if save:
        # Disable go sanitizers for save tests.
        tags.append("nogotsan")
        syscall_test_variants(
            test,
            use_tmpfs,
            add_fusefs,
            add_overlay,
            add_host_uds,
            add_host_connector,
            add_host_fifo,
            add_host_tty,
            add_hostinet,
            add_directfs,
            one_sandbox,
            iouring,
            allow_native,
            leak_check,
            debug,
            container,
            tags,
            True,  # save, generate all tests with save variant.
            False,  # save_resume, generate all tests without save_resume variant.
            "large",  # size, use size as large by default for all S/R tests.
            "long",  # timeout, use long timeout for S/R tests.
            nftables = nftables,
            kvm_use_cpu_nums = kvm_use_cpu_nums,
            in_sandbox_cgroup = in_sandbox_cgroup,
            **kwargs
        )

        # Restore lazily, loading memory while the test runs, on the default
        # platform.
        _syscall_test(
            test = test,
            platform = default_platform,
            use_tmpfs = use_tmpfs,
            add_host_uds = add_host_uds,
            add_host_connector = add_host_connector,
            add_host_fifo = add_host_fifo,
            add_host_tty = add_host_tty,
            tags = platforms.get(default_platform, []) + tags,
            iouring = iouring,
            debug = debug,
            container = container,
            one_sandbox = one_sandbox,
            leak_check = leak_check,
            save = True,
            save_background = True,
            size = "large",
            timeout = "long",
            nftables = nftables,
            kvm_use_cpu_nums = kvm_use_cpu_nums,
            in_sandbox_cgroup = in_sandbox_cgroup,
            **kwargs
        )

        # Add a save variant on every platform, and dirty source it supports,
        # in which the sandbox tracks the pages written between saves and
        # every save verifies that no write escaped tracking.
        for platform, platform_tags in all_platforms():
            for dirty_tracking in dirty_sources(platform):
                _syscall_test(
                    test = test,
                    platform = platform,
                    use_tmpfs = use_tmpfs,
                    add_host_uds = add_host_uds,
                    add_host_connector = add_host_connector,
                    add_host_fifo = add_host_fifo,
                    add_host_tty = add_host_tty,
                    tags = platform_tags + tags,
                    iouring = iouring,
                    directfs = add_directfs and platform == default_platform,
                    debug = debug,
                    container = container,
                    one_sandbox = one_sandbox,
                    leak_check = leak_check,
                    save = True,
                    dirty_tracking_verify = True,
                    dirty_tracking = dirty_tracking,
                    size = "large",
                    timeout = "long",
                    nftables = nftables,
                    kvm_use_cpu_nums = kvm_use_cpu_nums,
                    in_sandbox_cgroup = in_sandbox_cgroup,
                    **kwargs
                )

        # And at the smallest tracking unit, a page, at which writes split
        # pmas the most, on the default platform.
        _syscall_test(
            test = test,
            platform = default_platform,
            use_tmpfs = use_tmpfs,
            add_host_uds = add_host_uds,
            add_host_connector = add_host_connector,
            add_host_fifo = add_host_fifo,
            add_host_tty = add_host_tty,
            tags = platforms.get(default_platform, []) + tags,
            iouring = iouring,
            directfs = add_directfs,
            debug = debug,
            container = container,
            one_sandbox = one_sandbox,
            leak_check = leak_check,
            save = True,
            dirty_tracking_verify = True,
            dirty_tracking_unit = 4096,
            size = "large",
            timeout = "long",
            nftables = nftables,
            kvm_use_cpu_nums = kvm_use_cpu_nums,
            in_sandbox_cgroup = in_sandbox_cgroup,
            **kwargs
        )

        # Add a save variant on every platform, and dirty source it supports,
        # in which saves are incremental, of the image the sandbox was
        # restored from, in chains of 16 images that each start with a full
        # save (the runner's incrementalChainLength), and restores read the
        # chain of images. Saves verify tracking too: a write that escaped it
        # fails the save, which names the pages, and so the test.
        for platform, platform_tags in all_platforms():
            for dirty_tracking in dirty_sources(platform):
                _syscall_test(
                    test = test,
                    platform = platform,
                    use_tmpfs = use_tmpfs,
                    add_host_uds = add_host_uds,
                    add_host_connector = add_host_connector,
                    add_host_fifo = add_host_fifo,
                    add_host_tty = add_host_tty,
                    tags = platform_tags + tags,
                    iouring = iouring,
                    directfs = add_directfs and platform == default_platform,
                    debug = debug,
                    container = container,
                    one_sandbox = one_sandbox,
                    leak_check = leak_check,
                    save = True,
                    dirty_tracking_verify = True,
                    dirty_tracking = dirty_tracking,
                    save_incremental = True,
                    size = "large",
                    timeout = "long",
                    nftables = nftables,
                    kvm_use_cpu_nums = kvm_use_cpu_nums,
                    in_sandbox_cgroup = in_sandbox_cgroup,
                    **kwargs
                )

        # Add a save-resume variant on systrap and kvm in which saves are
        # copy-on-write: the test goes on while each save writes its memory,
        # and every save checks that the memory it writes is the memory at
        # its save point, and that dirty tracking missed no write. Copy-on-write
        # saves are off by default, so these run only when asked for: tagged
        # save_cow, which no tier selects.
        for platform, platform_tags in all_platforms():
            if platform not in ["systrap", "kvm"]:
                continue
            _syscall_test(
                test = test,
                platform = platform,
                use_tmpfs = use_tmpfs,
                add_host_uds = add_host_uds,
                add_host_connector = add_host_connector,
                add_host_fifo = add_host_fifo,
                add_host_tty = add_host_tty,
                tags = platform_tags + tags,
                iouring = iouring,
                debug = debug,
                container = container,
                one_sandbox = one_sandbox,
                leak_check = leak_check,
                save_resume = True,
                dirty_tracking_verify = True,
                cow = True,
                size = "large",
                timeout = "long",
                nftables = nftables,
                kvm_use_cpu_nums = kvm_use_cpu_nums,
                in_sandbox_cgroup = in_sandbox_cgroup,
                **kwargs
            )
            if cow_negative_control and platform == "systrap":
                _syscall_test(
                    test = test,
                    platform = platform,
                    use_tmpfs = use_tmpfs,
                    add_host_uds = add_host_uds,
                    add_host_connector = add_host_connector,
                    add_host_fifo = add_host_fifo,
                    add_host_tty = add_host_tty,
                    tags = platform_tags + tags,
                    iouring = iouring,
                    debug = debug,
                    container = container,
                    one_sandbox = one_sandbox,
                    leak_check = leak_check,
                    save_resume = True,
                    dirty_tracking_verify = True,
                    cow = True,
                    cow_break = cow_negative_control,
                    size = "large",
                    timeout = "long",
                    nftables = nftables,
                    kvm_use_cpu_nums = kvm_use_cpu_nums,
                    in_sandbox_cgroup = in_sandbox_cgroup,
                    # One shard: the control passes if any of its test
                    # cases' saves find escapes.
                    **dict(kwargs, shard_count = 1)
                )

        # Add save resume variant to all other variants generated above.
        syscall_test_variants(
            test,
            use_tmpfs,
            add_fusefs,
            add_overlay,
            add_host_uds,
            add_host_connector,
            add_host_fifo,
            add_host_tty,
            add_hostinet,
            add_directfs,
            one_sandbox,
            iouring,
            allow_native,
            leak_check,
            debug,
            container,
            tags,
            False,  # save, generate all tests without save variant.
            True,  # save_resume, generate all tests with save_resume variant.
            "large",  # size, use size as large by default for all S/R tests.
            "long",  # timeout, use long timeout for S/R tests.
            nftables = nftables,
            kvm_use_cpu_nums = kvm_use_cpu_nums,
            in_sandbox_cgroup = in_sandbox_cgroup,
            **kwargs
        )
