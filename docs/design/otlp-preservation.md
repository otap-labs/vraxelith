# OTLP Preservation Matrix

> **Status as of commit 7452299; milestone 3B changes (typed attributes,
> scope/resource schema_url, series identity, no-recorded-value) are in
> progress and this matrix will be updated with them.**

Field-by-field record of what Vraxelith keeps from each OTLP message. It is
derived from the code, not from intent:

* Schemas: `crates/vraxelith-model/src/schema.rs`
* Conversion: `crates/vraxelith-model/src/convert.rs`
* Value rendering: `crates/vraxelith-model/src/anyvalue.rs`
* OTLP messages: `opentelemetry-proto` 0.33 (logs, trace, metrics, common,
  resource)

Column types and table layout are in [data-model.md](data-model.md); server
responses are in [otlp.md](otlp.md).

## Summary

* Every attribute value and every log body is **rendered to a string**: the
  OTel type (int, double, bool, bytes, array, kvlist) is lost (RISKS R-07,
  PLAN step 6).
* **Scope attributes** are kept for logs only; spans and metrics drop them
  (R-26, PLAN step 7).
* **`schema_url`** (resource and scope) and resource/scope
  **`dropped_attributes_count`** are not stored for any signal (R-26).
* Metric points without a value are rejected, even when they set the
  no-recorded-value flag (R-27, PLAN step 9).
* `series_id` ignores scope attributes, schema URL, temporality and
  monotonicity, and hashes rendered strings (R-25, PLAN step 8).
* Preservation through flush, compaction and recovery is not yet checked by
  conformance fixtures (PLAN step 5).

## Contents

* [Status values](#status-values)
* [Where information can be lost](#where-information-can-be-lost)
* [1. Envelope: ResourceX and ScopeX](#1-envelope-resourcex-and-scopex)
* [2. Resource](#2-resource)
* [3. InstrumentationScope](#3-instrumentationscope)
* [4. AnyValue and KeyValue](#4-anyvalue-and-keyvalue)
* [5. Logs](#5-logs)
* [6. Traces](#6-traces)
* [7. Metrics](#7-metrics)
* [8. Derived columns](#8-derived-columns)
* [9. Whole-request behaviour](#9-whole-request-behaviour)
* [10. Gaps and where they are fixed](#10-gaps-and-where-they-are-fixed)

## Status values

| Status | Meaning |
|---|---|
| **Preserved** | Stored; the original value can be recovered exactly (1) |
| **Transformed** | Stored, but changed in a way that can lose information |
| **Rejected-when** | The record or data point is rejected under the stated condition (2) |
| **Omitted** | Not stored |

1. Lossless representation changes count as Preserved: ids as lowercase hex,
   and an empty proto3 string stored as null (proto3 cannot tell empty from
   unset).
2. Rejections are reported through OTLP partial success; the rest of the
   request is stored. See [Section 9](#9-whole-request-behaviour) for
   whole-request rejections.

## Where information can be lost

```mermaid
flowchart LR
    req["OTLP request"] --> wal["WAL record<br/>(original request)"]
    req --> conv["Converter<br/>(convert.rs)"]
    conv -->|"Omitted or<br/>Transformed fields"| lost["Not in Arrow rows"]
    conv --> rows["Arrow rows<br/>(memtable)"]
    rows -->|"flush"| seg["Parquet segments"]
    wal -->|"reclaimed after flush"| gone["Original request gone"]
```

The WAL keeps the original request until its rows are flushed; replay re-runs
the converter (R-03). Once the WAL is reclaimed, information the converter
discarded cannot be reconstructed by a later schema upgrade.

## 1. Envelope: ResourceX and ScopeX

Applies to `ResourceLogs` / `ResourceSpans` / `ResourceMetrics` and
`ScopeLogs` / `ScopeSpans` / `ScopeMetrics`.

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `ResourceX.resource` | resource columns of every row | Preserved / Transformed | Copied to each row; see [Section 2](#2-resource) |
| `ResourceX.schema_url` | - | Omitted | R-26, PLAN step 7 |
| `ScopeX.scope` | scope columns of every row | Preserved / Transformed / Omitted | See [Section 3](#3-instrumentationscope) |
| `ScopeX.schema_url` | - | Omitted | R-26, PLAN step 7 |
| `ScopeX.log_records` / `spans` / `metrics` | one row per record / span / data point | - | See Sections 5-7 |

## 2. Resource

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `attributes` | `resource_attributes` | Transformed | Values rendered to strings ([Section 4](#4-anyvalue-and-keyvalue)) |
| `attributes["service.name"]` | `service_name` (also in `resource_attributes`) | Preserved | String values only; otherwise `service_name` is null |
| `dropped_attributes_count` | - | Omitted | R-26 |
| `entity_refs` | - | Omitted | |

## 3. InstrumentationScope

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `name` | `scope_name` | Preserved | Empty -> null |
| `version` | `scope_version` | Preserved | Empty -> null |
| `attributes` (logs) | `scope_attributes` | Transformed | Values rendered to strings |
| `attributes` (spans, metrics) | - | Omitted | R-26, PLAN step 7 |
| `dropped_attributes_count` | - | Omitted | All signals; R-26 |

## 4. AnyValue and KeyValue

Used by every attribute map (`attributes`, `resource_attributes`,
`scope_attributes`, event/link attributes, exemplar `filtered_attributes`)
and by the log `body`. Maps are `Map<Utf8, Utf8>`.

### KeyValue

| OTLP field | Stored as | Status | Notes |
|---|---|---|---|
| `key` | map key | Preserved | Entries kept in request order; duplicate keys kept as sent |
| `value` unset, or `AnyValue` with no value | null map value (null `body`) | Preserved | |
| `key_strindex` | - | Omitted | Profiles only |

### AnyValue variants

| OTLP variant | Stored as | Status | Notes |
|---|---|---|---|
| `string_value` | the string | Transformed | Value kept; cannot be told apart from a rendered non-string (1) |
| `bool_value` | `true` / `false` | Transformed | Type lost |
| `int_value` | decimal text | Transformed | Type lost: int `1` and string `"1"` both store `1` |
| `double_value` | Rust `{}` text | Transformed | Type lost; `NaN`, `Infinity`, `-Infinity` spelled out |
| `bytes_value` | standard base64 | Transformed | Type lost |
| `array_value` | JSON text | Transformed | (2) |
| `kvlist_value` | JSON object text | Transformed | (2), (3) |
| `string_value_strindex` | empty string | Omitted | Profiles only; null inside JSON |

1. R-07, PLAN step 6.
2. Inside JSON: bytes become base64 strings, non-finite doubles become JSON
   strings, empty values become `null`.
3. JSON object keys are sorted, and duplicate keys collapse (last wins).

## 5. Logs

Table `logs`, one row per `LogRecord`.

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `time_unix_nano` | `timestamp` | Transformed; Rejected-when | 0 -> observed time (1); rejected if > i64::MAX ns |
| `observed_time_unix_nano` | `observed_timestamp` | Transformed; Rejected-when | 0 -> server receive time; rejected if > i64::MAX ns |
| `severity_number` | `severity_number` | Preserved | int32, as sent |
| `severity_text` | `severity_text` | Preserved | Empty -> null |
| `body` | `body` | Transformed | Rendered to a string; type lost ([Section 4](#4-anyvalue-and-keyvalue)) |
| `attributes` | `attributes` | Transformed | Rendered strings |
| `dropped_attributes_count` | `dropped_attributes_count` | Preserved | |
| `flags` | `flags` | Preserved | uint32, as sent |
| `trace_id` | `trace_id` | Transformed; Rejected-when | Hex; empty or all-zero -> null; rejected if length not 0 or 16 |
| `span_id` | `span_id` | Transformed; Rejected-when | Hex; empty or all-zero -> null; rejected if length not 0 or 8 |
| `event_name` | `event_name` | Preserved | Empty -> null |

1. If `time_unix_nano` is 0, `observed_time_unix_nano` is used; if that is
   also 0, the server receive time. The original 0 is not recoverable.

## 6. Traces

### Span

Table `spans`, one row per `Span`.

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `trace_id` | `trace_id` | Preserved; Rejected-when | Hex; rejected unless 16 non-zero bytes |
| `span_id` | `span_id` | Preserved; Rejected-when | Hex; rejected unless 8 non-zero bytes |
| `trace_state` | `trace_state` | Preserved | Empty -> null |
| `parent_span_id` | `parent_span_id` | Transformed; Rejected-when | Hex; empty or all-zero -> null; rejected if length not 0 or 8 |
| `flags` | `flags` | Preserved | uint32, as sent |
| `name` | `name` | Preserved | |
| `kind` | `kind` | Preserved | int32, as sent |
| `start_time_unix_nano` | `start_time` | Preserved; Rejected-when | Rejected if > i64::MAX ns |
| `end_time_unix_nano` | `end_time` | Preserved; Rejected-when | Rejected if > i64::MAX ns |
| `attributes` | `attributes` | Transformed | Rendered strings |
| `dropped_attributes_count` | `dropped_attributes_count` | Preserved | |
| `events` | `events` (list of struct) | See below | |
| `dropped_events_count` | `dropped_events_count` | Preserved | |
| `links` | `links` (list of struct) | See below | |
| `dropped_links_count` | `dropped_links_count` | Preserved | |
| `status.code` | `status_code` | Preserved | Absent status -> 0 (unset) |
| `status.message` | `status_message` | Preserved | Empty -> null |

### Span.Event

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `time_unix_nano` | `events.time` | Preserved; Rejected-when | Whole span rejected if > i64::MAX ns |
| `name` | `events.name` | Preserved | |
| `attributes` | `events.attributes` | Transformed | Rendered strings |
| `dropped_attributes_count` | `events.dropped_attributes_count` | Preserved | |

### Span.Link

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `trace_id` | `links.trace_id` | Preserved; Rejected-when | Hex; whole span rejected unless 16 non-zero bytes |
| `span_id` | `links.span_id` | Preserved; Rejected-when | Hex; whole span rejected unless 8 non-zero bytes |
| `trace_state` | `links.trace_state` | Preserved | Empty -> null |
| `attributes` | `links.attributes` | Transformed | Rendered strings |
| `dropped_attributes_count` | `links.dropped_attributes_count` | Preserved | |
| `flags` | `links.flags` | Preserved | |

## 7. Metrics

Table `metrics`, one row per data point. Rejection is per data point.

### Metric

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `name` | `metric_name` | Preserved; Rejected-when | All points rejected if empty |
| `description` | `description` | Preserved | Empty -> null |
| `unit` | `unit` | Preserved | Empty -> null |
| `metadata` | - | Omitted | |
| `data` (which type) | `metric_type` | Preserved | `gauge`, `sum`, `histogram`, `exponential_histogram`, `summary` |
| `data` unset | - | Omitted | No points; nothing stored or rejected |
| `Sum.aggregation_temporality` | `temporality` | Preserved | int32 enum |
| `Histogram.aggregation_temporality` | `temporality` | Preserved | |
| `ExponentialHistogram.aggregation_temporality` | `temporality` | Preserved | |
| (Gauge, Summary) | `temporality` = 0 | - | No such OTLP field |
| `Sum.is_monotonic` | `is_monotonic` | Preserved | Null for other types |

### Fields common to all point types

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `attributes` | `attributes` | Transformed | Rendered strings; also hashed into `series_id` |
| `start_time_unix_nano` | `start_timestamp` | Preserved; Rejected-when | 0 -> null; rejected if > i64::MAX ns |
| `time_unix_nano` | `timestamp` | Preserved; Rejected-when | Rejected if 0 or > i64::MAX ns |
| `flags` | `flags` | Preserved | uint32, as sent |
| `exemplars` | `exemplars` | See [Exemplar](#exemplar) | Not on summary points |

### NumberDataPoint (gauge, sum)

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `as_double` | `value_double` | Preserved | |
| `as_int` | `value_int` | Preserved | |
| `value` unset | - | Rejected-when | Always rejected, even with the no-recorded-value flag (R-27) |

### HistogramDataPoint

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `count` | `count` | Preserved | |
| `sum` | `sum` | Preserved | Null when unset |
| `bucket_counts` | `bucket_counts` | Preserved; Rejected-when | Rejected if non-empty and length != bounds + 1 |
| `explicit_bounds` | `explicit_bounds` | Preserved | |
| `min` | `min` | Preserved | Null when unset |
| `max` | `max` | Preserved | Null when unset |

### ExponentialHistogramDataPoint

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `count` | `count` | Preserved | |
| `sum` | `sum` | Preserved | Null when unset |
| `scale` | `exp_scale` | Preserved | |
| `zero_count` | `exp_zero_count` | Preserved | |
| `zero_threshold` | `exp_zero_threshold` | Preserved | |
| `positive.offset` | `exp_positive_offset` | Transformed | Absent `positive` -> 0 (1) |
| `positive.bucket_counts` | `exp_positive_bucket_counts` | Transformed | Absent `positive` -> empty list (1) |
| `negative.offset` | `exp_negative_offset` | Transformed | Absent `negative` -> 0 (1) |
| `negative.bucket_counts` | `exp_negative_bucket_counts` | Transformed | Absent `negative` -> empty list (1) |
| `min` | `min` | Preserved | Null when unset |
| `max` | `max` | Preserved | Null when unset |

1. An absent `Buckets` message cannot be told apart from one with offset 0
   and no counts.

### SummaryDataPoint

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `count` | `count` | Preserved | |
| `sum` | `sum` | Preserved | |
| `quantile_values[].quantile` | `quantiles.quantile` | Preserved | |
| `quantile_values[].value` | `quantiles.value` | Preserved | |

### Exemplar

An invalid exemplar rejects its whole data point.

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `time_unix_nano` | `exemplars.time` | Preserved; Rejected-when | Rejected if > i64::MAX ns |
| `as_double` | `exemplars.value_double` | Preserved | |
| `as_int` | `exemplars.value_int` | Preserved | Both value columns null when unset |
| `trace_id` | `exemplars.trace_id` | Preserved; Rejected-when | Hex; empty -> null; rejected if length not 0 or 16 |
| `span_id` | `exemplars.span_id` | Preserved; Rejected-when | Hex; empty -> null; rejected if length not 0 or 8 |
| `filtered_attributes` | `exemplars.filtered_attributes` | Transformed | Rendered strings |

## 8. Derived columns

Columns computed by the converter, not sent by the client.

| Column | Table | Derived from |
|---|---|---|
| `service_name` | all | Resource attribute `service.name` (string values only) |
| `duration_ns` | `spans` | `end_time - start_time` |
| `metric_type` | `metrics` | Which `Metric.data` variant is set |
| `series_id` | `metrics` | xxh3-64 of resource attributes, scope name/version, metric name/type/unit, point attributes (1) |

1. Attribute values are hashed as rendered strings. Scope attributes, schema
   URLs, temporality and monotonicity are not included, so distinct streams
   can share a `series_id` (R-25, PLAN step 8). Details in
   [data-model.md](data-model.md#series-id).

## 9. Whole-request behaviour

| Situation | Result | Reference |
|---|---|---|
| Invalid UTF-8 in any string field | Whole request rejected (`INVALID_ARGUMENT`) | R-16, [otlp.md](otlp.md) |
| Request above `server.max_request_bytes` | Whole request rejected | [otlp.md](otlp.md) |
| OTLP/HTTP JSON | Rejected with 415 | R-16 |
| Client retry of an acknowledged request | Stored again (at-least-once) | R-04 |
| Out-of-order or old timestamps | Accepted | R-14 |

## 10. Gaps and where they are fixed

| Gap | Risk | PLAN step |
|---|---|---|
| Typed attribute values and log bodies | R-07 | 6 |
| Scope attributes on spans and metrics; `schema_url`; resource/scope dropped counts | R-26 | 7 |
| Series identity incomplete and untyped | R-25 | 8 |
| No-recorded-value points rejected | R-27 | 9 |
| No conformance fixtures through flush, compaction, recovery | - | 5 |
| `Metric.metadata`, `Resource.entity_refs` | - | Not yet scheduled |
| OTLP/HTTP JSON, invalid-UTF-8 replacement | R-16 | 32 |
