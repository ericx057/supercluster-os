# Data-plane SDK

Clients for the data-plane gateway in Go, TypeScript and Python, plus typed errors for
canonical error codes. The wire schema is `data/sdk-wire/data.proto`.

| Language   | Path              | Package                                                  | Transport  |
| ---------- | ----------------- | -------------------------------------------------------- | ---------- |
| Go         | `data/sdk/go`     | `github.com/ericx057/supercluster-dataplane/data/sdk/go` | gRPC, mTLS |
| TypeScript | `data/sdk/ts`     | `@supercluster/data-sdk`                                 | HTTP/JSON  |
| Python     | `data/sdk/python` | `supercluster_data_sdk`                                  | HTTP/JSON  |

Each client exposes `profile`, `cleanse preview` and `clean job status`. Federated
queries, the catalog and parcels are not wrapped: call them through the generated
`data/sdk-wire` gRPC client, or over HTTP (`POST /v1/federated-query` takes `FilterDoc`
predicates as proto3 JSON).

## Typed errors

| Code | Constant           | Type             | Extra field                       |
| ---- | ------------------ | ---------------- | --------------------------------- |
| 2    | `RATE_LIMITED`     | `RateLimited`    | `retry_after_ms` (0 means no hint) |
| 6    | `RESULT_TOO_LARGE` | `ResultTooLarge` | `continuation` (resume cursor)    |
| 19   | `QUARANTINED`      | `Quarantined`    |                                   |

Other codes are returned unmapped. `ErrorCode` integers mirror `core.ErrorCode` in
every language; `parity_test/errorcodes.json` is the shared fixture.

## Go

```go
c, err := sdk.Dial(addr, sdk.DialOpts{CertPEM: cert, KeyPEM: key, CAPEM: ca, Bearer: token})
```

```bash
go test ./data/sdk/go/...
```

## TypeScript

Requires Node 22+ (tests run under `--experimental-strip-types`, no build step).

```bash
cd data/sdk/ts
npm install
npm test
```

```js
import { Client, ErrorCode, fromError } from "@supercluster/data-sdk";
```

For `https://` URLs pass a `fetch` bound to an mTLS agent.

## Python

Requires Python 3.9+ and no runtime dependencies. Tests need pytest.

```bash
cd data/sdk/python
python3 -m pytest -q
```

```python
from supercluster_data_sdk import Client, ErrorCode, from_error
```

`https://` URLs require `ca_path`, `cert_path` and `key_path`.

## Parity tests

```bash
python3 -m pytest data/sdk/parity_test/py_parity_test.py
cd data/sdk/parity_test && node --experimental-strip-types --test ts_parity_test.mjs
go test ./data/sdk/go/ -run Parity
```
