"""Defines a rule for runtime test targets."""

load("@bazel_skylib//rules:native_binary.bzl", "native_test")
load("//tools:defs.bzl", "go_test", "local_test_tags")

def runtime_test(name, lang, batch = 50, exclude_file = None, args = [], **kwargs):
    """Runs a language runtime suite with the Go test runner.

    Args:
      name: Test target and runtime image name.
      lang: Runtime understood by the proctor.
      batch: Maximum cases per proctor invocation.
      exclude_file: Optional CSV of cases to skip.
      args: Additional test arguments.
      **kwargs: Other Bazel test attributes.
    """
    runner_args = [
        "--lang",
        lang,
        "--image",
        name,  # Resolved as images/runtimes/%s.
        "--batch",
        str(batch),
    ]
    data = [
        "//:release",
        "//test/runtimes/proctor:proctor_bin",
    ]
    if exclude_file:
        runner_args += ["--exclude_file", "$(rootpath %s)" % exclude_file]
        data.append(exclude_file)
    native_test(
        name = name,
        src = "//test/runtimes/runner:runner",
        out = name,
        args = runner_args + args,
        data = data,
        tags = [
            "no-sandbox",
            "manual",
        ] + local_test_tags,
        **kwargs,
    )

def exclude_test(name, exclude_file):
    """Test that a exclude file parses correctly."""
    go_test(
        name = name + "_exclude_test",
        library = ":runner",
        srcs = ["exclude_test.go"],
        args = ["--exclude_file", "test/runtimes/" + exclude_file],
        data = [exclude_file],
    )
