load("//tools:defs.bzl", "go_library")

package(
    default_applicable_licenses = ["//:license"],
    licenses = ["notice"],
)

go_library(
    name = "state",
    srcs = [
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
        "//pkg/state/statefile",
        "//pkg/sync",
        "@org_golang_x_sys//unix:go_default_library",
    ],
)
