load("//tools:defs.bzl", "go_library", "go_test")

package(
    default_applicable_licenses = ["//:license"],
    licenses = ["notice"],
)

go_library(
    name = "s3",
    srcs = [
        "cache.go",
        "errors.go",
        "reader.go",
        "s3.go",
        "seekable.go",
        "served.go",
        "url.go",
        "writer.go",
    ],
    visibility = [
        "//:__pkg__",
        "//runsc:__subpackages__",
    ],
    deps = [
        "//pkg/log",
        "//pkg/sentry/memmap",
        "//pkg/sentry/state/checkpointfiles",
        "//pkg/sentry/state/checkpointimage",
        "//pkg/sentry/state/stateio",
        "//pkg/sentry/state/stateipc",
        "//pkg/sync",
        "@com_github_aws_aws_sdk_go_v2//aws:go_default_library",
        "@com_github_aws_aws_sdk_go_v2//aws/ratelimit:go_default_library",
        "@com_github_aws_aws_sdk_go_v2//aws/retry:go_default_library",
        "@com_github_aws_aws_sdk_go_v2//aws/transport/http:go_default_library",
        "@com_github_aws_aws_sdk_go_v2_config//:go_default_library",
        "@com_github_aws_aws_sdk_go_v2_service_s3//:go_default_library",
        "@com_github_aws_aws_sdk_go_v2_service_s3//types:go_default_library",
        "@com_github_aws_smithy_go//:go_default_library",
        "@com_github_aws_smithy_go//middleware:go_default_library",
        "@com_github_aws_smithy_go//transport/http:go_default_library",
        "@com_github_cespare_xxhash_v2//:go_default_library",
        "@com_github_pierrec_lz4_v4//:go_default_library",
        "@org_golang_x_sys//unix:go_default_library",
    ],
)

go_test(
    name = "s3_test",
    size = "small",
    srcs = [
        "cache_test.go",
        "s3_test.go",
        "seekable_test.go",
        "served_test.go",
        "url_test.go",
    ],
    library = ":s3",
    deps = [
        "//pkg/atomicbitops",
        "//pkg/log",
        "//pkg/sentry/memmap",
        "//pkg/sentry/pgalloc:pgalloc_metadata_go_proto",
        "//pkg/sentry/state/checkpointfiles",
        "//pkg/sentry/state/checkpointimage",
        "//pkg/sentry/state/stateio",
        "//pkg/sentry/state/stateipc",
        "//pkg/sync",
        "//pkg/unet",
        "//pkg/urpc",
        "//runsc/checkpointgofer/s3/s3test",
        "@com_github_aws_aws_sdk_go_v2_credentials//:go_default_library",
        "@com_github_cespare_xxhash_v2//:go_default_library",
        "@com_github_pierrec_lz4_v4//:go_default_library",
        "@org_golang_x_sys//unix:go_default_library",
    ],
)
