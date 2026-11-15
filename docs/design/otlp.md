# OTLP Server Behaviour

Reference: OTLP specification 1.x. For sources, see
`docs/research/competitive-analysis.md`, "OTLP server obligations".

What is stored per OTLP field is in
[otlp-preservation.md](otlp-preservation.md).

## Conformance scope

| Area | Status | Plan |
|---|---|---|
| OTLP/gRPC (protobuf) | Mandatory; implemented | - |
| OTLP/HTTP with protobuf bodies | Mandatory; implemented except error bodies (3) | Error bodies: milestone 3B, PLAN step 11 |
| OTLP/HTTP with JSON bodies | Optional; not supported (415) | Milestone 8+, PLAN step 32 |
| Invalid UTF-8 replacement | Not supported (2) | Milestone 8+, PLAN step 32 |

Numbers refer to the notes under [Notes and deviations](#notes-and-deviations).

## Responses by situation

| Situation | OTLP/gRPC | OTLP/HTTP | Client should |
|---|---|---|---|
| All records accepted | OK, no `partial_success` | 200, protobuf response | - |
| Some records invalid | OK with `partial_success` (1) | 200 with `partial_success` | Not retry (spec) |
| All records invalid | OK with `partial_success` (count = all) | 200 with `partial_success` | Not retry |
| Malformed protobuf / too large | `INVALID_ARGUMENT` / `RESOURCE_EXHAUSTED` (2) | 400 / 413 | Not retry |
| Missing / invalid key | `UNAUTHENTICATED` | 401 | Fix credentials |
| Wrong role, tenant mismatch | `PERMISSION_DENIED` | 403 | Fix credentials |
| Memory budget exceeded | `UNAVAILABLE` | 503 + `Retry-After: 1` | Retry with backoff |
| Shutting down / engine read-only | `UNAVAILABLE` | 503 + `Retry-After` | Retry (another replica or later) |
| Duplicate request (client retry) | Stored again (at-least-once) | same | - |
| Out-of-order / old timestamps | Accepted | Accepted | - |
| Unsupported content type (JSON) | n/a | 415 | Use protobuf |

1. `partial_success.rejected_*` and the first error message.
2. `RESOURCE_EXHAUSTED` comes from the tonic limit.

## Notes and deviations

| Topic | Behaviour |
|---|---|
| Durability of OK | With the default `wal_sync = "always"`, OK means fsynced (1) |
| Invalid UTF-8 | Whole message rejected with `INVALID_ARGUMENT` (2) |
| HTTP error bodies | JSON `{"error": "..."}`, not protobuf `google.rpc.Status`: **non-conformant** (3) |
| Request limits | `server.max_request_bytes`, default 32 MiB (4) |
| Compression | gzip and zstd on both transports |

1. See `docs/requirements.md` Section 4. With `wal_sync = "interval"`, OK
   means written to the OS page cache, not fsynced (RISKS R-32).
2. The spec asks servers to replace invalid sequences in string fields. `prost` rejects
   the whole message instead (RISKS R-16; PLAN step 32).
3. The spec says HTTP error responses MUST carry a protobuf
   `google.rpc.Status` body (RISKS R-29). Scheduled in milestone 3B (PLAN
   step 11), with tests for errors from auth, body limits, decompression,
   decoding and overload. This is part of mandatory protobuf-path
   conformance, separate from optional JSON support.
4. Applies to the decoded gRPC message and to the HTTP body after decompression
   (protection against compression bombs). The spec's suggested 64 MiB can be
   configured.
