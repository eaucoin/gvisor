load("//tools:defs.bzl", "cc_binary")

package(
    default_applicable_licenses = ["//:license"],
    licenses = ["notice"],
)

cc_binary(
    name = "abwriter",
    testonly = 1,
    srcs = ["abwriter.c"],
    linkopts = ["-lpthread"],
    linkstatic = 1,
    visibility = ["//runsc/container:__pkg__"],
)

cc_binary(
    name = "pwriter",
    testonly = 1,
    srcs = ["pwriter.c"],
    linkstatic = 1,
    visibility = ["//runsc/container:__pkg__"],
)

cc_binary(
    name = "uringloop",
    testonly = 1,
    srcs = ["uringloop.c"],
    linkstatic = 1,
    visibility = ["//runsc/container:__pkg__"],
)
