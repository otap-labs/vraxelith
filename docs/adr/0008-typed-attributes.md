# ADR-0008: Typed attribute values as sibling type-code maps

* Status: Accepted (milestone 3B, table schema version 2)
* Context: RISKS R-07, PLAN step 6, [`docs/design/otlp-preservation.md`](../design/otlp-preservation.md)

## Context

Before schema version 2, attributes were `Map<Utf8, Utf8>` columns and every
`AnyValue` was rendered to a string. The OTel type was lost: int `1` and string `"1"`
stored the same text, and nested values used "friendly" JSON (`{"a":[1,"b"]}`) that
lost element types, key order and duplicate keys.

Requirements for the fix:

* lossless: the original `AnyValue` can be recovered;
* `attributes['k']` keeps working as a plain string lookup in SQL;
* string-only data, the common case, should cost ~nothing extra.

## Decision

Every attribute column `X` (`Map<Utf8, Utf8>`) gets a sibling type column
(`Map<Utf8, UInt8>`):

| Attribute column | Type column |
|---|---|
| `attributes` | `attribute_types` |
| `resource_attributes` | `resource_attribute_types` |
| `scope_attributes` | `scope_attribute_types` |
| `events[].attributes`, `links[].attributes` | `events[].attribute_types`, `links[].attribute_types` |
| `exemplars[].filtered_attributes` | `exemplars[].filtered_attribute_types` |
| `metadata` (metrics) | `metadata_types` |

The log body gets a `body_type` (UInt8) column.

1. **Only non-string entries** are in the type map. Strings are the implicit default;
   empty values are null in the value map and absent from the type map.
2. **Type codes** are the field numbers of the OTLP `AnyValue.value` oneof: 1 string,
   2 bool, 3 int, 4 double, 5 array, 6 kvlist, 7 bytes, 8 string_value_strindex;
   0 = empty.
3. **Lossless text** given the code: string verbatim; bool `true`/`false`; int
   decimal; double shortest round-trip decimal (`NaN`, `Infinity`, `-Infinity`);
   bytes standard base64; strindex decimal.
4. **Nested values** (array, kvlist) use the OTLP/JSON encoding of the `AnyValue`,
   e.g. `{"arrayValue":{"values":[{"intValue":"1"},{"stringValue":"x"}]}}`: int64 as a
   decimal string, element types, key order and duplicate keys kept.

Implementation: `crates/vraxelith-model/src/anyvalue.rs`, `convert.rs`, `schema.rs`.
Column reference: [`docs/design/data-model.md`](../design/data-model.md#attributes).

## Alternatives considered

| Alternative | Why not |
|---|---|
| Map of structs (value + type per entry) | Breaks `attributes['k']` string queries |
| Parallel full type map (every key, strings included) | Duplicates all keys |
| Raw protobuf blob column | Lossless, but doubles storage and is opaque to SQL |
| Arrow/Parquet Variant type | Not mature in arrow 59 / DataFusion 55 |

## Consequences

* **Breaking change** in how nested values are rendered: OTLP/JSON instead of the
  earlier friendly JSON. Together with the other 3B column changes this is table
  schema version 2 (`SCHEMA_VERSION = 2`); see
  [data-model.md](../design/data-model.md#schema-version).
* Storage cost is ~0 for string-only data: the type maps are empty.
* Queries keep using `attributes['k']` as a string. Queries that need the original
  type read the type map, e.g. `attribute_types['http.status_code'] = 3` (int).
* Series identity (`series_id` v2) hashes typed values, so int `1`, string `"1"` and
  double `1.0` are different streams (RISKS R-25).
