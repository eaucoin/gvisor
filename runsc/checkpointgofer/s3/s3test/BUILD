load("//tools:defs.bzl", "go_library")

package(
    default_applicable_licenses = ["//:license"],
    licenses = ["notice"],
)

go_library(
    name = "s3test",
    testonly = 1,
    srcs = [
        "s3test.go",
        "seekable.go",
    ],
    visibility = [
        "//runsc:__subpackages__",
        "//shim/tests:__pkg__",
    ],
    deps = [
        "//pkg/sync",
        "@com_github_pierrec_lz4_v4//:go_default_library",
    ],
)
