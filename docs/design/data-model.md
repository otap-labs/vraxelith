# Data Model and OTLP Mapping

Schemas are defined in `crates/vraxelith-model/src/schema.rs`; conversion in
`crates/vraxelith-model/src/convert.rs`. All timestamps are
`Timestamp(Nanosecond, "UTC")`. Ids are lowercase hex strings.

## Tables

### `logs` (one row per OTLP LogRecord)

| Column | Type | From OTLP |
|---|---|---|
| timestamp | ts | `time_unix_nano`; if 0, `observed_time_unix_nano`; if also 0, server receive time |
| observed_timestamp | ts | `observed_time_unix_nano`, or server receive time if 0 |
| service_name | utf8? | resource attribute `service.name` (string values only) |
| severity_number / severity_text | int32 / utf8? | as sent |
| body | utf8? | AnyValue rendered (§Attributes) |
| trace_id / span_id | utf8? | hex; null if empty or all-zero |
| flags, event_name | uint32, utf8? | as sent |
| attributes, resource_attributes, scope_attributes | map<utf8,utf8> | §Attributes |
| scope_name / scope_version | utf8? | instrumentation scope |
| dropped_attributes_count | uint32 | as sent |

### `spans` (one row per Span)

`trace_id`, `span_id`, `parent_span_id` (null for roots), `trace_state`,
`name`, `kind`, `start_time`, `end_time`, `duration_ns` (end − start),
`status_code`, `status_message`, `service_name`, `flags`, `attributes`,
`resource_attributes`, `scope_name`, `scope_version`,
`events: list<struct{time, name, attributes, dropped_attributes_count}>`,
`links: list<struct{trace_id, span_id, trace_state, attributes, dropped_attributes_count, flags}>`,
`dropped_attributes_count`, `dropped_events_count`, `dropped_links_count`.

Spans of one trace may arrive in any order and in different requests (late
or partial traces); each span is stored independently and `trace-by-id`
returns whatever spans have arrived.

### `metrics` (one row per data point)

`metric_name`, `metric_type` (`gauge`, `sum`, `histogram`,
`exponential_histogram`, `summary`), `description`, `unit`, `temporality`
(OTel enum: 0 unspecified, 1 delta, 2 cumulative), `is_monotonic` (sums),
`service_name`, `series_id`, `start_timestamp` (null if 0), `timestamp`,
`value_double` / `value_int` (number points), `count`, `sum`, `min`, `max`,
`bucket_counts` + `explicit_bounds` (histograms),
`exp_scale`, `exp_zero_count`, `exp_zero_threshold`,
`exp_positive_offset/bucket_counts`, `exp_negative_offset/bucket_counts`
(exponential histograms), `quantiles: list<struct{quantile,value}>`
(summaries), `exemplars: list<struct{time, value_double, value_int, trace_id, span_id, filtered_attributes}>`,
`flags`, `attributes`, `resource_attributes`, `scope_name`, `scope_version`.

`series_id` = xxh3-64 over length-prefixed, key-sorted resource attributes,
scope name/version, metric name, type, unit, and key-sorted point
attributes. It is stable across attribute ordering.

## Attributes

Stored as `Map<Utf8, Utf8>`, query with `attributes['key']`. Values:
strings verbatim; ints/doubles/bools in canonical text (`NaN`, `Infinity`
spelled out); bytes as standard base64; arrays and key-value lists as JSON.
**The original value type is not preserved** (RISKS R-07). Duplicate keys
(invalid in OTLP) are kept as sent.

## Validation (rejected → OTLP partial success)

| Signal | Rejected when |
|---|---|
| logs | `trace_id` length not 0 or 16; `span_id` length not 0 or 8; timestamp > i64::MAX ns |
| spans | `trace_id` not 16 non-zero bytes; `span_id` not 8 non-zero bytes; `parent_span_id` length not 0/8; timestamps out of range; any event timestamp out of range; any link with invalid ids |
| metrics | empty metric name; point timestamp 0 or out of range; number point without value; histogram `bucket_counts` length ≠ bounds + 1; exemplar with bad ids/timestamp |

A metric with no data (`data` unset) has no points and is ignored.
Out-of-order and old timestamps are accepted.

## Semantics not (yet) applied

* No delta↔cumulative conversion; temporality is stored per point.
* No deduplication of retried requests (at-least-once; RISKS R-04).
* `StringValueStrindex` (profiles-only) renders as empty.
