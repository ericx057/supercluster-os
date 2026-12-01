# Supercluster Open Source release

A governed data plane for AI agents: every read and write an agent makes against a
data source is checked against policy, fails closed, and leaves a sealed audit record.
The code runs next to your data, with your credentials.

## What is here

| Path | Purpose |
| --- | --- |
| `data/adapter` | Source adapters: Postgres, MySQL, MongoDB, DynamoDB, S3, BigQuery, Snowflake, REST, GraphQL, gRPC, Salesforce, Zendesk, Google Calendar and Meet |
| `data/adapter-sdk` | SDK for writing adapters, including sandboxed WASM adapters |
| `data/conformance` | Conformance suite every adapter must pass |
| `data/policy` | Policy engine: YAML policies, CEL conditions, row filters, redaction, approvals |
| `data/federation` | Cross-source query planning and execution under policy |
| `data/gateway` | Gateway library: HTTP, gRPC and MCP surfaces over the federation layer |
| `data/audit` | Tamper-evident audit records (HMAC seals, hash chains) |
| `data/lineage`, `data/parcel`, `data/residency` | Data lineage, sealed data handoffs, residency rules |
| `data/cleanse`, `data/quality` | Data profiling and cleansing previews |
| `data/sdk`, `data/sdk-wire` | Go, TypeScript and Python clients and the wire schema |

`data/sdk/README.md` covers the client SDKs. `examples/policies` holds sample policies.

## Build and test

Requires Go 1.26.11 or later.

    go build ./...
    go test -race ./...

Integration tests that need real databases are behind the `integration` build tag.

## Releases

Releases are tagged with [Semantic Versioning](https://semver.org/) (`vMAJOR.MINOR.PATCH`).
Pin a tag to evaluate a reproducible version:

    go get github.com/ericx057/supercluster-os@v0.1.0

See [CHANGELOG.md](CHANGELOG.md) for what each release contains.

## Configuration and secrets

No credentials are stored in this repository. Adapter configs carry a `secret_ref`
that your secrets manager resolves at runtime; raw secrets are never marshalled. The `AKIA...` and similar values
in `*_test.go` files are fake fixtures; `.gitleaksignore` lists them by fingerprint.

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) and
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) for dependency licenses.
