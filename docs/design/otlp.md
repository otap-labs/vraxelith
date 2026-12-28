# OTLP Server Behaviour

Reference: OTLP specification 1.x. For sources, see
`docs/research/competitive-analysis.md`, "OTLP server obligations".

What is stored per OTLP field is in
[otlp-preservation.md](otlp-preservation.md).

## Conformance scope

| Area | Status | Plan |
|---|---|---|
| OTLP/gRPC (protobuf) | Mandatory; implemented | - |
| OTLP/HTTP with protobuf bodies | Mandatory; implemented, including `google.rpc.Status` error bodies (3) | - |
| OTLP/HTTP with JSON bodies | Optional; not supported (415, with a `google.rpc.Status` body) | Milestone 8+, PLAN step 32 |
| Invalid UTF-8 replacement | Not supported (2) | Milestone 8+, PLAN step 32 |

Numbers refer to the notes under [Notes and deviations](#notes-and-deviations).

## Responses by situation

| Situation | OTLP/gRPC | OTLP/HTTP | Client should |
|---|---|---|---|
| All records accepted | OK, no `partial_success` | 200, protobuf response | - |
| Some records invalid | OK with `partial_success` (1) | 200 with `partial_success` | Not retry (spec) |
| All records invalid | OK with `partial_success` (count = all) | 200 with `partial_success` | Not retry |
| Malformed protobuf / too large | `INVALID_ARGUMENT` / `OUT_OF_RANGE` (2) | 400 / 413 | Not retry |
| Missing / invalid key | `UNAUTHENTICATED` | 401 | Fix credentials |
| Wrong role, tenant mismatch | `PERMISSION_DENIED` | 403 | Fix credentials |
| Memory budget exceeded (memtables, or requests in flight: `server.ingest_memory_limit_bytes`) | `UNAVAILABLE` | 503 + `Retry-After: 1` | Retry with backoff |
| Shutting down / engine read-only | `UNAVAILABLE` | 503 + `Retry-After` | Retry (another replica or later) |
| Duplicate request (client retry) | Stored again (at-least-once) | same | - |
| Out-of-order / old timestamps | Accepted | Accepted | - |
| Unsupported content type (JSON) | n/a | 415 | Use protobuf |
| Wrong HTTP method (e.g. GET) | n/a | 405 | Use POST |

Every OTLP/HTTP 4xx/5xx response carries a `google.rpc.Status` body; see
[OTLP/HTTP error bodies](#otlphttp-error-bodies).

1. `partial_success.rejected_*` and the first error message.
2. tonic refuses a message above `max_request_bytes` from its frame header,
   before buffering it, with `OUT_OF_RANGE` (tonic 0.14.9; earlier versions
   of this table said `RESOURCE_EXHAUSTED`).

## OTLP/HTTP error bodies

Every 4xx/5xx response of `/v1/logs`, `/v1/traces` and `/v1/metrics` is a protobuf
`google.rpc.Status` with content type `application/x-protobuf`:

* `code`: gRPC status code mapped from the HTTP status (table below);
* `message`: the error text;
* `details`: never populated.

It is applied by an axum `map_response` layer on the OTLP routes
(`crates/vraxelith-server/src/http.rs`), so it covers handler errors **and**
framework errors (413 from the body limit, 405 method not allowed). The HTTP status
code and headers such as `Retry-After` are kept.

| HTTP status | `google.rpc.Status.code` |
|---|---|
| 400, 415 | 3 `INVALID_ARGUMENT` |
| 401 | 16 `UNAUTHENTICATED` |
| 403 | 7 `PERMISSION_DENIED` |
| 404 | 5 `NOT_FOUND` |
| 405 | 12 `UNIMPLEMENTED` |
| 408 | 4 `DEADLINE_EXCEEDED` |
| 413, 429 | 8 `RESOURCE_EXHAUSTED` |
| 500 | 13 `INTERNAL` |
| 503 | 14 `UNAVAILABLE` |
| Any other | 2 `UNKNOWN` |

Test: `otlp_http_errors_are_google_rpc_status` (`crates/vraxelith-server/tests/server.rs`)
covers a missing key, a wrong role, a JSON content type, bad protobuf, bad gzip, a raw
body over the limit, a decompressed body over the limit, overload (503 +
`Retry-After`) and GET (405).

The query and admin APIs (`/api/v1/*`, `/admin/*`) are not OTLP and keep their JSON
error bodies.

## Notes and deviations

| Topic | Behaviour |
|---|---|
| Durability of OK | With the default `wal_sync = "always"`, OK means fsynced (1) |
| Invalid UTF-8 | Whole message rejected with `INVALID_ARGUMENT` (2) |
| HTTP error bodies | Protobuf `google.rpc.Status` on all OTLP/HTTP errors (3) |
| Request limits | `server.max_request_bytes`, default 32 MiB (4) |
| Compression | gzip and zstd on both transports |

1. See `docs/requirements.md` Section 4. With `wal_sync = "interval"`, OK
   means written to the OS page cache, not fsynced (RISKS R-32).
2. The spec asks servers to replace invalid sequences in string fields. `prost` rejects
   the whole message instead (RISKS R-16; PLAN step 32).
3. The spec says HTTP error responses MUST carry a protobuf
   `google.rpc.Status` body. Implemented in milestone 3B (PLAN step 11,
   RISKS R-29 resolved); see [OTLP/HTTP error bodies](#otlphttp-error-bodies).
   This is mandatory protobuf-path conformance, separate from optional JSON
   support, which is still unsupported.
4. Applies to the decoded gRPC message and to the HTTP body after decompression
   (protection against compression bombs). The spec's suggested 64 MiB can be
   configured.
