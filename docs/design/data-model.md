# Data Model and OTLP Mapping

Source files:

* Schemas: `crates/vraxelith-model/src/schema.rs`
* Conversion: `crates/vraxelith-model/src/convert.rs`

## Summary

* Three tables: `logs` (one row per LogRecord), `spans` (one row per Span), `metrics`
  (one row per data point).
* All timestamps are `Timestamp(Nanosecond, "UTC")`. Ids are lowercase hex strings.
* Attributes are `Map<Utf8, Utf8>`; the original value type is not preserved.
* Invalid records are rejected individually and reported as OTLP partial success.
* Field-by-field status (preserved, transformed, rejected, omitted):
  [otlp-preservation.md](otlp-preservation.md).

## Contents

* [Tables](#tables)
  * [`logs`](#logs-one-row-per-otlp-logrecord)
  * [`spans`](#spans-one-row-per-span)
  * [`metrics`](#metrics-one-row-per-data-point)
* [Attributes](#attributes)
* [Validation](#validation-rejected---otlp-partial-success)
* [Semantics not (yet) applied](#semantics-not-yet-applied)

## Tables

Type notation used below:

| Notation | Meaning |
|---|---|
| `ts` | `Timestamp(Nanosecond, "UTC")` |
| `?` suffix | Nullable column |
| `map` | `map<utf8,utf8>`, see [Attributes](#attributes) |
| `list<T>` | Arrow list of `T` |

### `logs` (one row per OTLP LogRecord)

#### Timing

| Column | Type | From OTLP |
|---|---|---|
| timestamp | ts | `time_unix_nano` (1) |
| observed_timestamp | ts | `observed_time_unix_nano`, or server receive time if 0 |

1. If `time_unix_nano` is 0, `observed_time_unix_nano` is used; if that is also 0, the
   server receive time.

#### Content and identity

| Column | Type | From OTLP |
|---|---|---|
| service_name | utf8? | Resource attribute `service.name` (string values only) |
| severity_number | int32 | As sent |
| severity_text | utf8? | As sent |
| body | utf8? | AnyValue rendered, see [Attributes](#attributes) |
| trace_id | utf8? | Hex; null if empty or all-zero |
| span_id | utf8? | Hex; null if empty or all-zero |
| flags | uint32 | As sent |
| event_name | utf8? | As sent |
| dropped_attributes_count | uint32 | As sent |

#### Attributes and scope

| Column | Type | From OTLP |
|---|---|---|
| attributes | map | See [Attributes](#attributes) |
| resource_attributes | map | See [Attributes](#attributes) |
| scope_attributes | map | See [Attributes](#attributes) |
| scope_name | utf8? | Instrumentation scope |
| scope_version | utf8? | Instrumentation scope |

### `spans` (one row per Span)

#### Identity

| Column | Type | Notes |
|---|---|---|
| trace_id | utf8 | Hex |
| span_id | utf8 | Hex |
| parent_span_id | utf8? | Null for roots |
| trace_state | utf8? | |
| name | utf8 | |
| kind | int32 | |
| service_name | utf8? | |
| flags | uint32 | |

#### Timing

| Column | Type | Notes |
|---|---|---|
| start_time | ts | |
| end_time | ts | |
| duration_ns | int64 | end - start |

#### Status

| Column | Type | Notes |
|---|---|---|
| status_code | int32 | |
| status_message | utf8? | |

#### Attributes and scope

| Column | Type | Notes |
|---|---|---|
| attributes | map | See [Attributes](#attributes) |
| resource_attributes | map | See [Attributes](#attributes) |
| scope_name | utf8? | |
| scope_version | utf8? | |

#### Events and links

| Column | Type | Notes |
|---|---|---|
| events | `list<struct>` | One struct per span event, see below |
| links | `list<struct>` | One struct per span link, see below |

Fields of each `events` element:

| Field | Type |
|---|---|
| time | ts |
| name | utf8 |
| attributes | map |
| dropped_attributes_count | uint32 |

Fields of each `links` element:

| Field | Type |
|---|---|
| trace_id | utf8 |
| span_id | utf8 |
| trace_state | utf8? |
| attributes | map |
| dropped_attributes_count | uint32 |
| flags | uint32 |

#### Dropped counts

| Column | Type |
|---|---|
| dropped_attributes_count | uint32 |
| dropped_events_count | uint32 |
| dropped_links_count | uint32 |

#### Late and partial traces

Spans of one trace may arrive in any order and in different requests (late or partial
traces). Each span is stored independently, and `trace-by-id` returns whatever spans
have arrived.

### `metrics` (one row per data point)

Point types (`metric_type`): `gauge`, `sum`, `histogram`, `exponential_histogram`,
`summary`. All share one schema; columns specific to one point type are nullable.

#### Identity

| Column | Type | Notes |
|---|---|---|
| metric_name | utf8 | |
| metric_type | utf8 | `gauge`, `sum`, `histogram`, `exponential_histogram`, `summary` |
| description | utf8? | |
| unit | utf8? | |
| temporality | int32 | OTel enum: 0 unspecified, 1 delta, 2 cumulative |
| is_monotonic | bool? | Sums |
| service_name | utf8? | |
| series_id | uint64 | See [Series id](#series-id) |

#### Timing

| Column | Type | Notes |
|---|---|---|
| start_timestamp | ts? | Null if 0 |
| timestamp | ts | |

#### Values

| Column | Type | Used by |
|---|---|---|
| value_double | float64? | Number points (gauge, sum) |
| value_int | int64? | Number points (gauge, sum) |
| count | uint64? | Histogram, exponential histogram, summary |
| sum | float64? | Histogram, exponential histogram, summary |
| min | float64? | Histogram, exponential histogram |
| max | float64? | Histogram, exponential histogram |

#### Histogram only

| Column | Type | Notes |
|---|---|---|
| bucket_counts | `list<uint64>?` | Length must be `explicit_bounds` + 1 |
| explicit_bounds | `list<float64>?` | |

#### Exponential histogram only

| Column | Type |
|---|---|
| exp_scale | int32? |
| exp_zero_count | uint64? |
| exp_zero_threshold | float64? |
| exp_positive_offset | int32? |
| exp_positive_bucket_counts | `list<uint64>?` |
| exp_negative_offset | int32? |
| exp_negative_bucket_counts | `list<uint64>?` |

#### Summary only

| Column | Type | Notes |
|---|---|---|
| quantiles | `list<struct>?` | One struct per quantile value |

Fields of each `quantiles` element:

| Field | Type |
|---|---|
| quantile | float64 |
| value | float64 |

#### Exemplars

| Column | Type | Notes |
|---|---|---|
| exemplars | `list<struct>` | One struct per exemplar |

Fields of each `exemplars` element:

| Field | Type |
|---|---|
| time | ts |
| value_double | float64? |
| value_int | int64? |
| trace_id | utf8? |
| span_id | utf8? |
| filtered_attributes | map |

#### Attributes, scope, and flags

| Column | Type | Notes |
|---|---|---|
| flags | uint32 | |
| attributes | map | Point attributes, see [Attributes](#attributes) |
| resource_attributes | map | See [Attributes](#attributes) |
| scope_name | utf8? | |
| scope_version | utf8? | |

#### Series id

`series_id` = xxh3-64 over length-prefixed values of:

1. key-sorted resource attributes,
2. scope name/version,
3. metric name, type, unit,
4. key-sorted point attributes.

It is stable across attribute ordering. It does not include scope attributes, schema
URLs, temporality or monotonicity, and hashes rendered (untyped) attribute values, so
distinct streams can share a `series_id` (RISKS R-25, PLAN step 8).

## Attributes

Stored as `Map<Utf8, Utf8>`. Query with `attributes['key']`.

| OTLP value | Stored as |
|---|---|
| string | Verbatim |
| int, double, bool | Canonical text (`NaN`, `Infinity` spelled out) |
| bytes | Standard base64 |
| array, key-value list | JSON |

* **The original value type is not preserved** (RISKS R-07, PLAN step 6).
* Duplicate keys (invalid in OTLP) are kept as sent.

## Validation (rejected -> OTLP partial success)

**logs** - a record is rejected when:

* `trace_id` length is not 0 or 16;
* `span_id` length is not 0 or 8;
* the timestamp is > i64::MAX ns.

**spans** - a span is rejected when:

* `trace_id` is not 16 non-zero bytes;
* `span_id` is not 8 non-zero bytes;
* `parent_span_id` length is not 0/8;
* timestamps are out of range;
* any event timestamp is out of range;
* any link has invalid ids.

**metrics** - a data point is rejected when:

* the metric name is empty;
* the point timestamp is 0 or out of range;
* a number point has no value (even when it sets the no-recorded-value flag; RISKS R-27);
* a histogram's `bucket_counts` length != bounds + 1;
* an exemplar has bad ids/timestamp.

Other rules:

* A metric with no data (`data` unset) has no points and is ignored.
* Out-of-order and old timestamps are accepted.

## Semantics not (yet) applied

* No delta<->cumulative conversion; temporality is stored per point (RISKS R-08,
  PLAN steps 10 and 23).
* No deduplication of retried requests (at-least-once; RISKS R-04).
* `StringValueStrindex` (profiles-only) renders as empty.
