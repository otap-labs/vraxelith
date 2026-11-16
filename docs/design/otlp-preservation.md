# OTLP Preservation Matrix

> **Status as of milestone 3B** (table schema version 2). What remains:
>
> * `Resource.entity_refs` is omitted (development status in OTel).
> * Invalid UTF-8 replacement and OTLP/HTTP JSON are not supported (R-16,
>   PLAN step 32).
> * Metric query semantics (resets, gaps, staleness, temporality mixing) are
>   not defined yet (R-08, PLAN step 10).
> * A few lossy edge cases remain: see [Section 10](#10-gaps-and-where-they-are-fixed).

Field-by-field record of what Vraxelith keeps from each OTLP message. It is
derived from the code, not from intent:

* Schemas: `crates/vraxelith-model/src/schema.rs`
* Conversion: `crates/vraxelith-model/src/convert.rs`
* Value rendering and type codes: `crates/vraxelith-model/src/anyvalue.rs`
* OTLP messages: `opentelemetry-proto` 0.33 (logs, trace, metrics, common,
  resource)

Column types and table layout are in [data-model.md](data-model.md); server
responses are in [otlp.md](otlp.md). The typed-attribute design is
[ADR-0008](../adr/0008-typed-attributes.md).

## Summary

* Every attribute value and every log body keeps its **OTel type**: the
  value is stored as lossless text, and a sibling `*_types` map (or
  `body_type`) holds the type code of every non-string value (R-07,
  resolved).
* Arrays and kvlists are stored as **OTLP/JSON**, keeping element types, key
  order and duplicate keys.
* **Resource and scope** are mapped completely on all three tables:
  attributes, `schema_url` and `dropped_attributes_count` (R-26, resolved).
  Only `Resource.entity_refs` is omitted.
* `Metric.metadata` is stored (`metadata`, `metadata_types`).
* Points with the **no-recorded-value** flag are stored with null values,
  not rejected (R-27, resolved).
* `series_id` v2 is typed and covers every identifying property (R-25,
  resolved).
* Conformance fixtures check that rows read back identical after flush,
  compaction and WAL recovery (`crates/vraxelith-storage/tests/fidelity.rs`).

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
* [11. Conformance fixtures](#11-conformance-fixtures)

## Status values

| Status | Meaning |
|---|---|
| **Preserved** | Stored; the original value can be recovered exactly (1) |
| **Transformed** | Stored, but changed in a way that can lose information |
| **Rejected-when** | The record or data point is rejected under the stated condition (2) |
| **Omitted** | Not stored |

1. Lossless representation changes count as Preserved: ids as lowercase hex,
   an empty proto3 string stored as null (proto3 cannot tell empty from
   unset), and attribute values stored as text plus a type code.
2. Rejections are reported through OTLP partial success; the rest of the
   request is stored. See [Section 9](#9-whole-request-behaviour) for
   whole-request rejections.

## Where information can be lost

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    req["OTLP request"] --> wal["WAL record<br/>(original request)"]
    req --> conv["Converter<br/>(convert.rs)"]
    conv -->|"Omitted or<br/>Transformed fields"| lost["Not in Arrow rows"]
    conv --> rows["Arrow rows<br/>(memtable)"]
    rows -->|"flush"| seg["Parquet segments"]
    wal -->|"reclaimed after flush"| gone["Original request<br/>gone"]
```

The WAL keeps the original request until its rows are flushed; replay re-runs
the converter (R-03). Once the WAL is reclaimed, information the converter
discarded cannot be reconstructed by a later schema upgrade.

## 1. Envelope: ResourceX and ScopeX

Applies to `ResourceLogs` / `ResourceSpans` / `ResourceMetrics` and
`ScopeLogs` / `ScopeSpans` / `ScopeMetrics`. The same resource and scope
columns end every table.

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `ResourceX.resource` | resource columns of every row | Preserved / Omitted | Copied to each row; see [Section 2](#2-resource) |
| `ResourceX.schema_url` | `resource_schema_url` | Preserved | Empty -> null |
| `ScopeX.scope` | scope columns of every row | Preserved | See [Section 3](#3-instrumentationscope) |
| `ScopeX.schema_url` | `scope_schema_url` | Preserved | Empty -> null |
| `ScopeX.log_records` / `spans` / `metrics` | one row per record / span / data point | - | See Sections 5-7 |

## 2. Resource

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `attributes` | `resource_attributes`, `resource_attribute_types` | Preserved | Typed ([Section 4](#4-anyvalue-and-keyvalue)) |
| `attributes["service.name"]` | `service_name` (also in `resource_attributes`) | Preserved | String values only; otherwise `service_name` is null |
| `dropped_attributes_count` | `resource_dropped_attributes_count` | Preserved | uint32 |
| `entity_refs` | - | Omitted | Development status in OTel |

## 3. InstrumentationScope

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `name` | `scope_name` | Preserved | Empty -> null |
| `version` | `scope_version` | Preserved | Empty -> null |
| `attributes` | `scope_attributes`, `scope_attribute_types` | Preserved | All tables; typed |
| `dropped_attributes_count` | `scope_dropped_attributes_count` | Preserved | All tables; uint32 |

## 4. AnyValue and KeyValue

Used by every attribute map and by the log `body`:

| Attribute map | Type-code map |
|---|---|
| `attributes` (logs, spans, metric points) | `attribute_types` |
| `resource_attributes` | `resource_attribute_types` |
| `scope_attributes` | `scope_attribute_types` |
| `events[].attributes`, `links[].attributes` | `events[].attribute_types`, `links[].attribute_types` |
| `exemplars[].filtered_attributes` | `exemplars[].filtered_attribute_types` |
| `metadata` (metrics) | `metadata_types` |
| `body` (logs, a single value) | `body_type` (uint8) |

Value maps are `Map<Utf8, Utf8>`; type-code maps are `Map<Utf8, UInt8>` and
hold **only non-string, non-empty** values. Type codes and text forms:
[data-model.md](data-model.md#attributes).

### KeyValue

| OTLP field | Stored as | Status | Notes |
|---|---|---|---|
| `key` | map key | Preserved | Entries kept in request order; duplicate keys kept as sent |
| `value` unset, or `AnyValue` with no value | null map value, no type entry (null `body`, `body_type` 0) | Preserved | Unset and empty cannot be told apart (1) |
| `key_strindex` | - | Omitted | Profiles only |

1. Inside OTLP/JSON (nested values) they can: an unset value omits
   `"value"`, an empty one is `{}`.

### AnyValue variants

| OTLP variant | Code | Stored as | Status |
|---|---|---|---|
| (no value) | 0 | null | Preserved |
| `string_value` | 1 | the string; no type entry | Preserved |
| `bool_value` | 2 | `true` / `false` | Preserved |
| `int_value` | 3 | decimal text | Preserved |
| `double_value` | 4 | shortest round-trip decimal; `NaN`, `Infinity`, `-Infinity` | Preserved |
| `array_value` | 5 | OTLP/JSON of the `AnyValue` (1) | Preserved |
| `kvlist_value` | 6 | OTLP/JSON of the `AnyValue` (1) | Preserved |
| `bytes_value` | 7 | standard base64 | Preserved |
| `string_value_strindex` | 8 | decimal text | Preserved (profiles only) |

1. Example: `{"arrayValue":{"values":[{"intValue":"1"},{"stringValue":"x"}]}}`.
   int64 is a decimal string; element types, key order and duplicate keys
   are kept. This replaces the earlier "friendly" JSON (`{"a":[1,"b"]}`),
   which lost types, key order and duplicates.

## 5. Logs

Table `logs`, one row per `LogRecord`.

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `time_unix_nano` | `timestamp` | Transformed; Rejected-when | 0 -> observed time (1); rejected if > i64::MAX ns |
| `observed_time_unix_nano` | `observed_timestamp` | Transformed; Rejected-when | 0 -> server receive time; rejected if > i64::MAX ns |
| `severity_number` | `severity_number` | Preserved | int32, as sent |
| `severity_text` | `severity_text` | Preserved | Empty -> null |
| `body` | `body`, `body_type` | Preserved | Typed ([Section 4](#4-anyvalue-and-keyvalue)) |
| `attributes` | `attributes`, `attribute_types` | Preserved | Typed |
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
| `attributes` | `attributes`, `attribute_types` | Preserved | Typed |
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
| `attributes` | `events.attributes`, `events.attribute_types` | Preserved | Typed |
| `dropped_attributes_count` | `events.dropped_attributes_count` | Preserved | |

### Span.Link

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `trace_id` | `links.trace_id` | Preserved; Rejected-when | Hex; whole span rejected unless 16 non-zero bytes |
| `span_id` | `links.span_id` | Preserved; Rejected-when | Hex; whole span rejected unless 8 non-zero bytes |
| `trace_state` | `links.trace_state` | Preserved | Empty -> null |
| `attributes` | `links.attributes`, `links.attribute_types` | Preserved | Typed |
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
| `metadata` | `metadata`, `metadata_types` | Preserved | Typed; copied to each point; not part of `series_id` |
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
| `attributes` | `attributes`, `attribute_types` | Preserved | Typed; also hashed into `series_id` |
| `start_time_unix_nano` | `start_timestamp` | Preserved; Rejected-when | 0 -> null; rejected if > i64::MAX ns |
| `time_unix_nano` | `timestamp` | Preserved; Rejected-when | Rejected if 0 or > i64::MAX ns |
| `flags` | `flags` | Preserved | uint32, as sent |
| `exemplars` | `exemplars` | See [Exemplar](#exemplar) | Not on summary points |

### No-recorded-value points

A point whose `flags & 1` is set (`DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK`)
is **stored**, for every point type:

* All value columns are null: `value_double`, `value_int`, `count`, `sum`,
  `min`, `max`, buckets, quantiles. Per the spec, other value fields of
  such a point are ignored.
* Histogram bucket validation is skipped.
* `flags` keeps the flag; exemplars are kept.

### NumberDataPoint (gauge, sum)

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `as_double` | `value_double` | Preserved | |
| `as_int` | `value_int` | Preserved | |
| `value` unset, no-recorded-value flag set | both null | Preserved | See [above](#no-recorded-value-points) |
| `value` unset, flag not set | - | Rejected-when | Always rejected |

### HistogramDataPoint

| OTLP field | Vraxelith column | Status | Notes |
|---|---|---|---|
| `count` | `count` | Preserved | |
| `sum` | `sum` | Preserved | Null when unset |
| `bucket_counts` | `bucket_counts` | Preserved; Rejected-when | Rejected if non-empty and length != bounds + 1 (1) |
| `explicit_bounds` | `explicit_bounds` | Preserved | |
| `min` | `min` | Preserved | Null when unset |
| `max` | `max` | Preserved | Null when unset |

1. Not checked for no-recorded-value points.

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
| `filtered_attributes` | `exemplars.filtered_attributes`, `exemplars.filtered_attribute_types` | Preserved | Typed |

## 8. Derived columns

Columns computed by the converter, not sent by the client.

| Column | Table | Derived from |
|---|---|---|
| `service_name` | all | Resource attribute `service.name` (string values only) |
| `duration_ns` | `spans` | `end_time - start_time` |
| `metric_type` | `metrics` | Which `Metric.data` variant is set |
| `series_id` | `metrics` | xxh3-64 of the stream identity, v2 (1) |
| `body_type` | `logs` | Type code of `body`; 0 = no body |
| `*_types` maps | all | Type codes of non-string attribute values |

1. Typed and complete: resource (attributes, schema URL), scope (name,
   version, attributes, schema URL), metric name, point type, unit,
   temporality, monotonicity and point attributes. Description and
   metadata are not identifying. Every input is also a column, so a 64-bit
   collision can be resolved. Details in
   [data-model.md](data-model.md#series-id).

## 9. Whole-request behaviour

| Situation | Result | Reference |
|---|---|---|
| Invalid UTF-8 in any string field | Whole request rejected (`INVALID_ARGUMENT`) | R-16, [otlp.md](otlp.md) |
| Request above `server.max_request_bytes` | Whole request rejected | [otlp.md](otlp.md) |
| OTLP/HTTP JSON | Rejected with 415 (`google.rpc.Status` body) | R-16 |
| Client retry of an acknowledged request | Stored again (at-least-once) | R-04 |
| Out-of-order or old timestamps | Accepted | R-14 |

## 10. Gaps and where they are fixed

| Gap | Risk | PLAN step |
|---|---|---|
| `Resource.entity_refs` omitted | - | Not yet scheduled (development status in OTel) |
| Log timestamp 0 replaced; absent exp-histogram `Buckets` = empty | - | Not scheduled (see Sections 5, 7) |
| Metric query semantics (resets, gaps, staleness, temporalities) undefined | R-08 | 10 |
| OTLP/HTTP JSON, invalid-UTF-8 replacement | R-16 | 32 |

Closed in milestone 3B: typed attributes and log bodies (R-07, step 6);
scope attributes on spans and metrics, `schema_url`, resource/scope dropped
counts (R-26, step 7); series identity (R-25, step 8); no-recorded-value
points (R-27, step 9); `Metric.metadata`; conformance fixtures (step 5).

## 11. Conformance fixtures

`crates/vraxelith-storage/tests/fidelity.rs`,
`typed_and_complete_rows_survive_flush_compaction_and_recovery`: one request
per signal carrying

* typed attributes,
* all resource and scope fields,
* kvlist log bodies with duplicate keys,
* metric metadata,
* spans with events and links,
* all five metric point types (gauge, sum, histogram, exponential histogram,
  summary) with exemplars,
* staleness markers (no-recorded-value points).

Rows must read back column-for-column identical to the converter output:

1. from the memtable,
2. after flush,
3. after compaction (3 segments -> 1),
4. after WAL replay (crash without shutdown) and reopen.

Storage fixtures cover every metric point type; conversion is also checked
in `crates/vraxelith-model/tests/convert.rs`.
