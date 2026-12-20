load("//tools:defs.bzl", "go_library", "go_test")

package(
    default_applicable_licenses = ["//:license"],
    licenses = ["notice"],
)

go_library(
    name = "state",
    srcs = [
        "collector.go",
        "prepare.go",
        "release.go",
        "state.go",
        "state_metadata.go",
        "state_tsc.go",
        "state_unsafe.go",
    ],
    visibility = ["//pkg/sentry:internal"],
    deps = [
        "//pkg/abi/linux",
        "//pkg/context",
        "//pkg/log",
        "//pkg/sentry/checkpoint",
        "//pkg/sentry/kernel",
        "//pkg/sentry/pgalloc",
        "//pkg/sentry/platform",
        "//pkg/sentry/state/checkpointimage",
        "//pkg/sentry/state/stateio",
        "//pkg/sentry/state/summary",
        "//pkg/sentry/time",
        "//pkg/sentry/vfs",
        "//pkg/sentry/watchdog",
        "//pkg/state",
        "//pkg/state/statefile",
        "//pkg/sync",
        "@org_golang_x_sys//unix:go_default_library",
    ],
)

go_test(
    name = "state_test",
    size = "small",
    srcs = [
        "collector_test.go",
        "prepare_test.go",
    ],
    library = ":state",
    deps = ["//pkg/state"],
)
