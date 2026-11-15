# OTLP Server Behaviour

Reference: OTLP specification 1.x. For sources, see
`docs/research/competitive-analysis.md`, "OTLP server obligations".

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
| HTTP error bodies | JSON `{"error": "..."}`, not protobuf `google.rpc.Status` (3) |
| Request limits | `server.max_request_bytes`, default 32 MiB (4) |
| Compression | gzip and zstd on both transports |

1. See `docs/requirements.md` Section 4.
2. The spec asks servers to replace invalid sequences in string fields. `prost` rejects
   the whole message instead (RISKS R-16).
3. The spec recommends `google.rpc.Status`; to fix in Phase 5.
4. Applies to the decoded gRPC message and to the HTTP body after decompression
   (protection against compression bombs). The spec's suggested 64 MiB can be
   configured.
