# OTLP Server Behaviour

Reference: OTLP specification 1.x (see `docs/research/competitive-analysis.md`,
"OTLP server obligations", for sources).

| Situation | OTLP/gRPC | OTLP/HTTP | Client should |
|---|---|---|---|
| All records accepted | OK, no `partial_success` | 200, protobuf response | — |
| Some records invalid | OK with `partial_success.rejected_*` and first error message | 200 with `partial_success` | Not retry (spec) |
| All records invalid | OK with `partial_success` (count = all) | 200 with `partial_success` | Not retry |
| Malformed protobuf / too large | `INVALID_ARGUMENT` / `RESOURCE_EXHAUSTED` (tonic limit) | 400 / 413 | Not retry |
| Missing / invalid key | `UNAUTHENTICATED` | 401 | Fix credentials |
| Wrong role, tenant mismatch | `PERMISSION_DENIED` | 403 | Fix credentials |
| Memory budget exceeded | `UNAVAILABLE` | 503 + `Retry-After: 1` | Retry with backoff |
| Shutting down / engine read-only | `UNAVAILABLE` | 503 + `Retry-After` | Retry (another replica or later) |
| Duplicate request (client retry) | Stored again (at-least-once) | same | — |
| Out-of-order / old timestamps | Accepted | Accepted | — |
| Unsupported content type (JSON) | n/a | 415 | Use protobuf |

Notes and deviations:

* **Durability of OK**: see `docs/requirements.md` §4 — with the default
  `wal_sync = "always"`, OK means fsynced.
* **Invalid UTF-8** in string fields: the spec asks servers to replace
  invalid sequences; `prost` rejects the whole message, so we return
  `INVALID_ARGUMENT` (RISKS R-16).
* **HTTP error bodies** are JSON `{"error": "..."}`, not a protobuf
  `google.rpc.Status` as the spec recommends (to fix in Phase 5).
* **Request limits**: `server.max_request_bytes` (default 32 MiB) applies to
  the decoded gRPC message and to the HTTP body after decompression
  (protection against compression bombs). The spec's suggested 64 MiB can be
  configured.
* **Compression**: gzip and zstd on both transports.
