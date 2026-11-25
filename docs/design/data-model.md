# Data Model and OTLP Mapping

Source files:

* Schemas: `crates/vraxelith-model/src/schema.rs`
* Conversion: `crates/vraxelith-model/src/convert.rs`
* Value rendering and type codes: `crates/vraxelith-model/src/anyvalue.rs`
* Schema version: `vraxelith_model::SCHEMA_VERSION` (`crates/vraxelith-model/src/lib.rs`)

## Summary

* Three tables: `logs` (one row per LogRecord), `spans` (one row per Span), `metrics`
  (one row per data point).
* All timestamps are `Timestamp(Nanosecond, "UTC")`. Ids are lowercase hex strings.
* Attributes are `Map<Utf8, Utf8>` (lossless text) plus a sibling `Map<Utf8, UInt8>`
  type map holding only non-string values ([ADR-0008](../adr/0008-typed-attributes.md)).
* Every table ends with the same resource and scope columns.
* `series_id` v2 is a typed hash of every identifying stream property.
* Table schema version: `SCHEMA_VERSION = 2`.
* Invalid records are rejected individually and reported as OTLP partial success.
* Field-by-field status (preserved, transformed, rejected, omitted):
  [otlp-preservation.md](otlp-preservation.md).

## Contents

* [Tables](#tables)
  * [`logs`](#logs-one-row-per-otlp-logrecord)
  * [`spans`](#spans-one-row-per-span)
  * [`metrics`](#metrics-one-row-per-data-point)
  * [Resource and scope (all tables)](#resource-and-scope-all-tables)
* [Attributes](#attributes)
* [No-recorded-value points](#no-recorded-value-points)
* [Validation](#validation-rejected---otlp-partial-success)
* [Schema version](#schema-version)
* [Semantics not (yet) applied](#semantics-not-yet-applied)

## Tables

Type notation used below:

| Notation | Meaning |
|---|---|
| `ts` | `Timestamp(Nanosecond, "UTC")` |
| `?` suffix | Nullable column |
| `map` | `map<utf8,utf8>`, attribute values as text, see [Attributes](#attributes) |
| `types` | `map<utf8,uint8>`, type codes of the non-string entries of the paired `map` |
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
| body | utf8? | AnyValue as lossless text, see [Attributes](#attributes) |
| body_type | uint8 | Type code of the body; 0 = no body |
| trace_id | utf8? | Hex; null if empty or all-zero |
| span_id | utf8? | Hex; null if empty or all-zero |
| flags | uint32 | As sent |
| event_name | utf8? | As sent |
| dropped_attributes_count | uint32 | As sent |

#### Attributes

| Column | Type | From OTLP |
|---|---|---|
| attributes | map | See [Attributes](#attributes) |
| attribute_types | types | See [Attributes](#attributes) |

Followed by the [resource and scope columns](#resource-and-scope-all-tables).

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

#### Attributes

| Column | Type | Notes |
|---|---|---|
| attributes | map | See [Attributes](#attributes) |
| attribute_types | types | See [Attributes](#attributes) |

Followed by the [resource and scope columns](#resource-and-scope-all-tables).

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
| attribute_types | types |
| dropped_attributes_count | uint32 |

Fields of each `links` element:

| Field | Type |
|---|---|
| trace_id | utf8 |
| span_id | utf8 |
| trace_state | utf8? |
| attributes | map |
| attribute_types | types |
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
| description | utf8? | Not identifying |
| unit | utf8? | |
| metadata | map | `Metric.metadata`; not identifying |
| metadata_types | types | |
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

All value columns are null for [no-recorded-value points](#no-recorded-value-points).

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
| filtered_attribute_types | types |

#### Flags and attributes

| Column | Type | Notes |
|---|---|---|
| flags | uint32 | Bit 0 = no recorded value |
| attributes | map | Point attributes, see [Attributes](#attributes) |
| attribute_types | types | |

Followed by the [resource and scope columns](#resource-and-scope-all-tables).

#### Series id

`series_id` (v2, schema version 2) = xxh3-64 over the domain string
`"vraxelith.series_id.v2"` followed by the **identifying** properties of the stream:

| # | Input | Encoding |
|---|---|---|
| 1 | Resource attributes | Typed, unordered set |
| 2 | Resource `schema_url` | String |
| 3 | Scope name, version | Strings |
| 4 | Scope attributes | Typed, unordered set |
| 5 | Scope `schema_url` | String |
| 6 | Metric name, point type (`metric_type`), unit | Strings |
| 7 | Temporality | i32 |
| 8 | Monotonicity | none / false / true |
| 9 | Point attributes | Typed, unordered set |

* **Typed:** int `1`, string `"1"` and double `1.0` hash differently.
* **Unordered set:** entries are sorted before hashing, so sender ordering does not
  matter.
* **Not identifying:** `description` and `metadata`.
* **Collisions:** every input is also stored as a column. A (vanishingly unlikely)
  64-bit collision can be resolved by grouping on the identity columns instead of
  `series_id` alone.

The earlier v1 hash (schema version 1) covered only resource attributes, scope
name/version, metric name/type/unit and point attributes, hashed as rendered strings.

### Resource and scope (all tables)

`logs`, `spans` and `metrics` all end with the same columns, in this order:

| Column | Type | From OTLP |
|---|---|---|
| resource_attributes | map | `Resource.attributes` |
| resource_attribute_types | types | |
| resource_dropped_attributes_count | uint32 | `Resource.dropped_attributes_count` |
| resource_schema_url | utf8? | `ResourceX.schema_url`; empty -> null |
| scope_name | utf8? | `InstrumentationScope.name` |
| scope_version | utf8? | `InstrumentationScope.version` |
| scope_attributes | map | `InstrumentationScope.attributes` |
| scope_attribute_types | types | |
| scope_dropped_attributes_count | uint32 | `InstrumentationScope.dropped_attributes_count` |
| scope_schema_url | utf8? | `ScopeX.schema_url`; empty -> null |

Before schema version 2, spans and metrics had no `scope_attributes`, and no table had
schema URLs or resource/scope dropped counts. `Resource.entity_refs` is not stored.

## Attributes

Design and alternatives: [ADR-0008](../adr/0008-typed-attributes.md).

Every attribute set is stored as two columns:

| Column | Arrow type | Holds |
|---|---|---|
| `X` (e.g. `attributes`) | `Map<Utf8, Utf8>` | Every key, value as lossless text |
| `X` types (e.g. `attribute_types`) | `Map<Utf8, UInt8>` | Type code of every **non-string** value |

| Value column | Type column |
|---|---|
| `attributes` | `attribute_types` |
| `resource_attributes` | `resource_attribute_types` |
| `scope_attributes` | `scope_attribute_types` |
| `events[].attributes`, `links[].attributes` | `events[].attribute_types`, `links[].attribute_types` |
| `exemplars[].filtered_attributes` | `exemplars[].filtered_attribute_types` |
| `metadata` (metrics) | `metadata_types` |
| `body` (logs, a single value) | `body_type` (uint8 column) |

* Strings are the implicit default: a key absent from the types map holds a string
  (or an empty value).
* Empty values are null in the value map and absent from the types map.
* So string-only data costs ~nothing extra.
* Duplicate keys (invalid in OTLP) are kept as sent, in request order.

### Type codes

Codes are the field numbers of the OTLP `AnyValue.value` oneof.

| Code | OTLP type | Text form |
|---|---|---|
| 0 | (empty) | null |
| 1 | string | Verbatim (not in the types map) |
| 2 | bool | `true` / `false` |
| 3 | int | Decimal |
| 4 | double | Shortest round-trip decimal; `NaN`, `Infinity`, `-Infinity` |
| 5 | array | OTLP/JSON encoding of the `AnyValue` |
| 6 | kvlist | OTLP/JSON encoding of the `AnyValue` |
| 7 | bytes | Standard base64 |
| 8 | string_value_strindex | Decimal |

The text form is lossless given the code.

### Nested values (array, kvlist): OTLP/JSON

Nested values use the OTLP/JSON (protobuf JSON) encoding of the `AnyValue`:

```json
{"arrayValue":{"values":[{"intValue":"1"},{"stringValue":"x"}]}}
```

* int64 is a decimal string; bytes are base64; non-finite doubles are `"NaN"`,
  `"Infinity"`, `"-Infinity"`.
* Element types, key order and duplicate keys are kept.

**Breaking change (schema version 2):** nested values used to be "friendly" JSON such
as `{"a":[1,"b"]}`, which lost element types, key order and duplicate keys.

### Querying

`attributes['http.status_code']` is still a string. To find out what the client sent,
read the type map: `attribute_types['http.status_code'] = 3` means it was an int.

## No-recorded-value points

A metric data point with `flags & 1` (`DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK`, e.g.
a staleness marker) is **stored, not rejected**, for every point type (number,
histogram, exponential histogram, summary):

* all value columns are null: `value_double`, `value_int`, `count`, `sum`, `min`,
  `max`, bucket columns, `quantiles` (per the spec, other value fields are ignored);
* histogram bucket validation is skipped;
* `flags` keeps the flag, and exemplars are kept.

A number point without a value and **without** the flag is still rejected.

Non-finite doubles (NaN, +Infinity, -Infinity) are stored as sent. The HTTP
query endpoint returns them as the strings `"NaN"`, `"Infinity"` and
`"-Infinity"`; SQL nulls are omitted. See `docs/operations.md`, "Query
results as JSON".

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
* a number point has no value and does not set the no-recorded-value flag;
* a histogram's `bucket_counts` length != bounds + 1 (not checked for
  no-recorded-value points);
* an exemplar has bad ids/timestamp.

Other rules:

* A metric with no data (`data` unset) has no points and is ignored.
* Out-of-order and old timestamps are accepted.

## Schema version

`vraxelith_model::SCHEMA_VERSION = 2` versions the table schemas and the `series_id`
definition.

| Version | Content |
|---|---|
| 1 | Initial schema |
| 2 | Typed attributes (`*_types`, OTLP/JSON for nested values), `body_type`, complete resource/scope columns, metric `metadata`, `series_id` v2 |

Where it is recorded:

| Place | Field | Absent means |
|---|---|---|
| `MANIFEST` | `table_schema_version` | 1 |
| Each `SegmentMeta` in the manifest | `schema_version` | 1 |
| Each Parquet segment | key-value metadata `vraxelith.schema_version` | - |

Reader rule: a build opens a data directory only if its `table_schema_version` equals
`SCHEMA_VERSION`. A directory without segments is upgraded in place (its WAL holds raw
OTLP, converted on replay). The upgrade is persisted only after every WAL payload
decoded with the current converter version; payloads of an older converter version
fail with `IncompatibleSchema` (RISKS R-03). Otherwise open fails with
`IncompatibleSchema`; no migrations exist yet (RISKS R-30).
Operator view: [operations.md](../operations.md#upgrades).

## Semantics not (yet) applied

* No delta<->cumulative conversion; temporality is stored per point (RISKS R-08,
  PLAN steps 10 and 23).
* Query semantics for staleness markers, resets, gaps and similar are not defined
  yet (PLAN step 10).
* No deduplication of retried requests (at-least-once; RISKS R-04).
