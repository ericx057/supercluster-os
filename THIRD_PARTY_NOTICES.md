# Third-Party Notices

This repository contains no vendored or copied third-party source code. The generated
files `data/sdk-wire/data.pb.go` and `data/sdk-wire/data_grpc.pb.go` are produced from
this project's own `data.proto` by `protoc` 29.6, `protoc-gen-go` v1.36.12 and
`protoc-gen-go-grpc` v1.5.1.

Dependencies are declared in `go.mod`/`go.sum` (Go), `data/sdk/ts/package.json` and
`package-lock.json` (TypeScript) and `data/sdk/python/pyproject.toml` (Python). Each is
distributed under its own license, as listed below. None are copyleft.

Generated on 2026-12-01 with `go-licenses report ./...` (default build tags) and
`package-lock.json`. Regenerate this file after any dependency change.

## Go modules linked into the default build

| Module | Version | License |
| --- | --- | --- |
| `cel.dev/expr` | v0.25.2 | Apache-2.0 |
| `cloud.google.com/go` | v0.123.0 | Apache-2.0 |
| `cloud.google.com/go/auth` | v0.24.1-0.20261001053825-dbc26066f70a | Apache-2.0 |
| `cloud.google.com/go/auth/oauth2adapt` | v0.3.0 | Apache-2.0 |
| `cloud.google.com/go/bigquery` | v1.86.1 | Apache-2.0 |
| `cloud.google.com/go/compute/metadata` | v0.10.0 | Apache-2.0 |
| `cloud.google.com/go/iam` | v1.14.0 | Apache-2.0 |
| `github.com/antlr4-go/antlr/v4` | v4.13.1 | BSD-3-Clause |
| `github.com/apache/arrow/go/v15` | v15.0.2 | Apache-2.0, BSD-2-Clause, BSD-3-Clause, BSL-1.0, LicenseRef-C-Ares, MIT, NCSA, OpenSSL, Zlib |
| `github.com/aws/aws-sdk-go-v2` | v1.47.8 | Apache-2.0, BSD-3-Clause |
| `github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream` | v1.7.25 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/config` | v1.33.13 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/credentials` | v1.20.13 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/feature/ec2/imds` | v1.20.5 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/internal/configsources` | v1.5.11 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/internal/endpoints/v2` | v2.8.11 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/internal/v4a` | v1.5.8 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/service/dynamodb` | v1.72.3 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding` | v1.13.23 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/service/internal/checksum` | v1.11.9 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/service/internal/endpoint-discovery` | v1.13.8 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/service/internal/presigned-url` | v1.14.8 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/service/internal/s3shared` | v1.20.8 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/service/s3` | v1.114.6 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/service/signin` | v1.12.1 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/service/sso` | v1.39.1 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/service/ssooidc` | v1.44.1 | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/service/sts` | v1.51.6 | Apache-2.0 |
| `github.com/aws/smithy-go` | v1.28.8 | Apache-2.0, BSD-3-Clause |
| `github.com/beorn7/perks` | v1.0.1 | MIT |
| `github.com/cespare/xxhash/v2` | v2.3.0 | MIT |
| `github.com/coreos/go-semver` | v0.3.1 | Apache-2.0 |
| `github.com/coreos/go-systemd/v22` | v22.7.0 | Apache-2.0 |
| `github.com/felixge/httpsnoop` | v1.1.0 | MIT |
| `github.com/go-logr/logr` | v1.4.4 | Apache-2.0 |
| `github.com/go-logr/stdr` | v1.2.2 | Apache-2.0 |
| `github.com/goccy/go-json` | v0.10.5 | MIT |
| `github.com/golang/protobuf` | v1.5.4 | BSD-3-Clause |
| `github.com/google/cel-go` | v0.29.0 | Apache-2.0, BSD-3-Clause |
| `github.com/google/flatbuffers` | v25.2.10+incompatible | Apache-2.0 |
| `github.com/google/jsonschema-go` | v0.4.3 | MIT |
| `github.com/google/s2a-go` | v0.1.11 | Apache-2.0 |
| `github.com/google/uuid` | v1.6.0 | BSD-3-Clause |
| `github.com/googleapis/enterprise-certificate-proxy` | v0.3.23 | Apache-2.0 |
| `github.com/googleapis/gax-go/v2` | v2.27.0 | BSD-3-Clause |
| `github.com/grpc-ecosystem/grpc-gateway/v2` | v2.30.0 | BSD-3-Clause |
| `github.com/klauspost/compress` | v1.20.2 | Apache-2.0, BSD-3-Clause, MIT |
| `github.com/modelcontextprotocol/go-sdk` | v1.8.0 | Apache-2.0, MIT |
| `github.com/munnerz/goautoneg` | v0.0.0-20191010083416-a7dc8b61c822 | BSD-3-Clause |
| `github.com/pierrec/lz4/v4` | v4.1.22 | BSD-3-Clause |
| `github.com/prometheus/client_golang` | v1.25.0 | Apache-2.0 |
| `github.com/prometheus/client_model` | v0.6.3 | Apache-2.0 |
| `github.com/prometheus/common` | v0.72.0 | Apache-2.0 |
| `github.com/segmentio/asm` | v1.1.3 | MIT |
| `github.com/segmentio/encoding` | v0.5.4 | MIT |
| `github.com/tetratelabs/wazero` | v1.12.0 | Apache-2.0 |
| `github.com/vektah/gqlparser/v2` | v2.5.64 | MIT |
| `github.com/yosida95/uritemplate/v3` | v3.0.2 | BSD-3-Clause |
| `github.com/youmark/pkcs8` | v0.0.0-20240726163527-a2c0da244d78 | MIT |
| `github.com/zeebo/xxh3` | v1.0.2 | BSD-2-Clause |
| `go.etcd.io/etcd/api/v3` | v3.7.3 | Apache-2.0 |
| `go.etcd.io/etcd/client/pkg/v3` | v3.7.3 | Apache-2.0 |
| `go.etcd.io/etcd/client/v3` | v3.7.3 | Apache-2.0 |
| `go.opentelemetry.io/auto/sdk` | v1.2.1 | Apache-2.0 |
| `go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc` | v0.70.0 | Apache-2.0, BSD-3-Clause |
| `go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp` | v0.70.0 | Apache-2.0, BSD-3-Clause |
| `go.opentelemetry.io/otel` | v1.47.0 | Apache-2.0, BSD-3-Clause |
| `go.opentelemetry.io/otel/log` | v1.47.0 | Apache-2.0, BSD-3-Clause |
| `go.opentelemetry.io/otel/metric` | v1.47.0 | Apache-2.0, BSD-3-Clause |
| `go.opentelemetry.io/otel/trace` | v1.47.0 | Apache-2.0, BSD-3-Clause |
| `go.uber.org/multierr` | v1.11.0 | MIT |
| `go.uber.org/zap` | v1.27.1 | MIT |
| `go.yaml.in/yaml/v3` | v3.0.5 | MIT |
| `golang.org/x/crypto` | v0.58.0 | BSD-3-Clause |
| `golang.org/x/exp` | v0.0.0-20250408133849-7e4ce0ab07d0 | BSD-3-Clause |
| `golang.org/x/net` | v0.61.0 | BSD-3-Clause |
| `golang.org/x/oauth2` | v0.37.0 | BSD-3-Clause |
| `golang.org/x/sync` | v0.24.0 | BSD-3-Clause |
| `golang.org/x/sys` | v0.49.0 | BSD-3-Clause |
| `golang.org/x/text` | v0.43.0 | BSD-3-Clause |
| `golang.org/x/time` | v0.16.0 | BSD-3-Clause |
| `golang.org/x/xerrors` | v0.0.0-20240903120638-7835f813f4da | BSD-3-Clause |
| `google.golang.org/api` | v0.304.0 | BSD-3-Clause |
| `google.golang.org/genproto` | v0.0.0-20261012220534-4341edf3f941 | Apache-2.0 |
| `google.golang.org/genproto/googleapis/api` | v0.0.0-20261012220534-4341edf3f941 | Apache-2.0 |
| `google.golang.org/genproto/googleapis/rpc` | v0.0.0-20261012220534-4341edf3f941 | Apache-2.0 |
| `google.golang.org/grpc` | v1.84.0 | Apache-2.0 |
| `google.golang.org/protobuf` | v1.36.12 | BSD-3-Clause |
| `gopkg.in/yaml.v3` | v3.0.1 | MIT |

`github.com/apache/arrow/go/v15` is Apache-2.0. Its license file also reproduces the
notices of code it bundles (BSL-1.0, OpenSSL, zlib, NCSA, c-ares, BSD, MIT). All are
permissive and compatible with Apache-2.0 distribution.

## TypeScript SDK (`data/sdk/ts`, development dependencies only)

The published SDK has no runtime dependencies.

| Package | Version | License |
| --- | --- | --- |
| `typescript` | 5.9.3 | Apache-2.0 |
| `@types/node` | 22.20.1 | MIT |
| `undici-types` | 6.21.0 | MIT |

## Python SDK (`data/sdk/python`)

No runtime dependencies. The optional `test` extra uses `pytest` (MIT).
