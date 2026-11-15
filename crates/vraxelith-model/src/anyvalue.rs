//! Lossless storage form of OpenTelemetry `AnyValue`s.
//!
//! Attribute values are stored in two maps per attribute set (ADR-0008):
//!
//! * `<name>`: `Map<Utf8, Utf8>` with the value rendered as text, so attributes
//!   stay directly queryable from SQL (`attributes['http.method']`);
//! * `<name>_types`: `Map<Utf8, UInt8>` with the [`value_type`] of every value
//!   that is **not** a plain string. A key absent from the types map holds a
//!   string (or an empty value, stored as null).
//!
//! Rendering is lossless given the type code:
//!
//! | Type | Code | Text form |
//! |---|---|---|
//! | string | 1 | verbatim |
//! | bool | 2 | `true` / `false` |
//! | int | 3 | decimal |
//! | double | 4 | shortest round-trip decimal; `NaN`, `Infinity`, `-Infinity` |
//! | array | 5 | OTLP/JSON encoding of the `AnyValue` |
//! | kvlist | 6 | OTLP/JSON encoding of the `AnyValue` |
//! | bytes | 7 | standard base64 |
//! | string_value_strindex | 8 | decimal |
//!
//! Codes are the field numbers of the `AnyValue.value` oneof in the OTLP
//! protobuf; 0 means the value is empty. Nested values use the OTLP/JSON
//! encoding (`{"intValue":"1"}`, ...) because it keeps element types, key
//! order, and duplicate keys.

use base64::Engine;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use xxhash_rust::xxh3::Xxh3;

pub const TYPE_EMPTY: u8 = 0;
pub const TYPE_STRING: u8 = 1;
pub const TYPE_BOOL: u8 = 2;
pub const TYPE_INT: u8 = 3;
pub const TYPE_DOUBLE: u8 = 4;
pub const TYPE_ARRAY: u8 = 5;
pub const TYPE_KVLIST: u8 = 6;
pub const TYPE_BYTES: u8 = 7;
pub const TYPE_STRINDEX: u8 = 8;

/// Type code of a value (see the module docs).
pub fn value_type(v: Option<&AnyValue>) -> u8 {
    value_type_of(v.and_then(|v| v.value.as_ref()))
}

/// Append the text form of `v` to `out`. Empty values render as nothing.
pub fn render_any_value(v: &AnyValue, out: &mut String) {
    use std::fmt::Write;
    match &v.value {
        None => {}
        Some(Value::StringValue(s)) => out.push_str(s),
        Some(Value::BoolValue(b)) => out.push_str(if *b { "true" } else { "false" }),
        Some(Value::IntValue(i)) => {
            let _ = write!(out, "{i}");
        }
        Some(Value::DoubleValue(d)) => render_f64(*d, out),
        Some(Value::BytesValue(b)) => {
            out.push_str(&base64::engine::general_purpose::STANDARD.encode(b))
        }
        Some(Value::ArrayValue(_)) | Some(Value::KvlistValue(_)) => write_otlp_json(v, out),
        Some(Value::StringValueStrindex(i)) => {
            let _ = write!(out, "{i}");
        }
    }
}

pub fn any_value_to_string(v: &AnyValue) -> String {
    let mut s = String::new();
    render_any_value(v, &mut s);
    s
}

fn render_f64(d: f64, out: &mut String) {
    use std::fmt::Write;
    if d.is_nan() {
        out.push_str("NaN");
    } else if d.is_infinite() {
        out.push_str(if d > 0.0 { "Infinity" } else { "-Infinity" });
    } else {
        // `Display` for f64 prints the shortest string that parses back to the
        // same value, so this is lossless.
        let _ = write!(out, "{d}");
    }
}

fn write_json_str(s: &str, out: &mut String) {
    out.push_str(&serde_json::Value::String(s.to_owned()).to_string());
}

/// OTLP/JSON encoding of an `AnyValue` (protobuf JSON mapping as used by
/// OTLP/HTTP JSON): int64 as a decimal string, bytes as base64, non-finite
/// doubles as `"NaN"` / `"Infinity"` / `"-Infinity"`.
pub fn write_otlp_json(v: &AnyValue, out: &mut String) {
    use std::fmt::Write;
    match &v.value {
        None => out.push_str("{}"),
        Some(Value::StringValue(s)) => {
            out.push_str(r#"{"stringValue":"#);
            write_json_str(s, out);
            out.push('}');
        }
        Some(Value::BoolValue(b)) => {
            let _ = write!(out, r#"{{"boolValue":{b}}}"#);
        }
        Some(Value::IntValue(i)) => {
            let _ = write!(out, r#"{{"intValue":"{i}"}}"#);
        }
        Some(Value::DoubleValue(d)) => {
            out.push_str(r#"{"doubleValue":"#);
            if d.is_finite() {
                match serde_json::Number::from_f64(*d) {
                    Some(n) => out.push_str(&n.to_string()),
                    None => render_f64(*d, out),
                }
            } else {
                out.push('"');
                render_f64(*d, out);
                out.push('"');
            }
            out.push('}');
        }
        Some(Value::BytesValue(b)) => {
            let _ = write!(
                out,
                r#"{{"bytesValue":"{}"}}"#,
                base64::engine::general_purpose::STANDARD.encode(b)
            );
        }
        Some(Value::ArrayValue(a)) => {
            out.push_str(r#"{"arrayValue":{"values":["#);
            for (i, e) in a.values.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_otlp_json(e, out);
            }
            out.push_str("]}}");
        }
        Some(Value::KvlistValue(kv)) => {
            out.push_str(r#"{"kvlistValue":{"values":["#);
            for (i, e) in kv.values.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(r#"{"key":"#);
                write_json_str(&e.key, out);
                if let Some(val) = &e.value {
                    out.push_str(r#","value":"#);
                    write_otlp_json(val, out);
                }
                out.push('}');
            }
            out.push_str("]}}");
        }
        Some(Value::StringValueStrindex(i)) => {
            let _ = write!(out, r#"{{"stringValueStrindex":{i}}}"#);
        }
    }
}

fn hash_bytes(h: &mut Xxh3, b: &[u8]) {
    h.update(&(b.len() as u64).to_le_bytes());
    h.update(b);
}

/// Feed a typed, canonical encoding of `v` into `h`. Values of different
/// types never collide by construction (`1` and `"1"` hash differently).
pub fn hash_any_value(h: &mut Xxh3, v: Option<&AnyValue>) {
    let v = v.and_then(|v| v.value.as_ref());
    h.update(&[value_type_of(v)]);
    match v {
        None => {}
        Some(Value::StringValue(s)) => hash_bytes(h, s.as_bytes()),
        Some(Value::BoolValue(b)) => h.update(&[*b as u8]),
        Some(Value::IntValue(i)) => h.update(&i.to_le_bytes()),
        Some(Value::DoubleValue(d)) => {
            let bits = if d.is_nan() {
                f64::NAN.to_bits()
            } else {
                d.to_bits()
            };
            h.update(&bits.to_le_bytes());
        }
        Some(Value::BytesValue(b)) => hash_bytes(h, b),
        Some(Value::ArrayValue(a)) => {
            h.update(&(a.values.len() as u64).to_le_bytes());
            for e in &a.values {
                hash_any_value(h, Some(e));
            }
        }
        Some(Value::KvlistValue(kv)) => {
            h.update(&(kv.values.len() as u64).to_le_bytes());
            for e in &kv.values {
                hash_bytes(h, e.key.as_bytes());
                hash_any_value(h, e.value.as_ref());
            }
        }
        Some(Value::StringValueStrindex(i)) => h.update(&i.to_le_bytes()),
    }
}

fn value_type_of(v: Option<&Value>) -> u8 {
    match v {
        None => TYPE_EMPTY,
        Some(Value::StringValue(_)) => TYPE_STRING,
        Some(Value::BoolValue(_)) => TYPE_BOOL,
        Some(Value::IntValue(_)) => TYPE_INT,
        Some(Value::DoubleValue(_)) => TYPE_DOUBLE,
        Some(Value::ArrayValue(_)) => TYPE_ARRAY,
        Some(Value::KvlistValue(_)) => TYPE_KVLIST,
        Some(Value::BytesValue(_)) => TYPE_BYTES,
        Some(Value::StringValueStrindex(_)) => TYPE_STRINDEX,
    }
}

/// Hash an attribute set as an unordered set: entries are sorted by key, then
/// by their typed value encoding, so sender ordering does not matter.
pub fn hash_attr_set(h: &mut Xxh3, kvs: &[KeyValue]) {
    let mut entries: Vec<(&str, u64)> = kvs
        .iter()
        .map(|kv| {
            let mut vh = Xxh3::new();
            hash_any_value(&mut vh, kv.value.as_ref());
            (kv.key.as_str(), vh.digest())
        })
        .collect();
    entries.sort_unstable();
    h.update(&(entries.len() as u64).to_le_bytes());
    for (k, vh) in entries {
        hash_bytes(h, k.as_bytes());
        h.update(&vh.to_le_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{ArrayValue, KeyValueList};

    fn av(v: Value) -> AnyValue {
        AnyValue { value: Some(v) }
    }

    #[test]
    fn scalars() {
        assert_eq!(
            any_value_to_string(&av(Value::StringValue("x y".into()))),
            "x y"
        );
        assert_eq!(any_value_to_string(&av(Value::IntValue(-5))), "-5");
        assert_eq!(any_value_to_string(&av(Value::BoolValue(true))), "true");
        assert_eq!(any_value_to_string(&av(Value::DoubleValue(1.5))), "1.5");
        assert_eq!(
            any_value_to_string(&av(Value::DoubleValue(f64::NAN))),
            "NaN"
        );
        assert_eq!(
            any_value_to_string(&av(Value::BytesValue(vec![1, 2, 3]))),
            "AQID"
        );
    }

    #[test]
    fn doubles_round_trip() {
        for d in [0.1, 1.0, -0.0, 1e300, 5e-324, 123456.789, f64::MAX] {
            let s = any_value_to_string(&av(Value::DoubleValue(d)));
            assert_eq!(s.parse::<f64>().unwrap().to_bits(), d.to_bits(), "{s}");
        }
    }

    #[test]
    fn nested_values_use_lossless_otlp_json() {
        let v = av(Value::KvlistValue(KeyValueList {
            values: vec![
                KeyValue {
                    key: "a".into(),
                    value: Some(av(Value::ArrayValue(ArrayValue {
                        values: vec![
                            av(Value::IntValue(1)),
                            av(Value::StringValue("1".into())),
                            av(Value::DoubleValue(1.0)),
                            av(Value::BytesValue(vec![1])),
                            av(Value::DoubleValue(f64::INFINITY)),
                        ],
                    }))),
                    ..Default::default()
                },
                KeyValue {
                    key: "a".into(),
                    value: Some(av(Value::BoolValue(false))),
                    ..Default::default()
                },
            ],
        }));
        assert_eq!(
            any_value_to_string(&v),
            concat!(
                r#"{"kvlistValue":{"values":[{"key":"a","value":{"arrayValue":{"values":["#,
                r#"{"intValue":"1"},{"stringValue":"1"},{"doubleValue":1.0},"#,
                r#"{"bytesValue":"AQ=="},{"doubleValue":"Infinity"}]}}},"#,
                r#"{"key":"a","value":{"boolValue":false}}]}}"#
            )
        );
        // Valid JSON.
        serde_json::from_str::<serde_json::Value>(&any_value_to_string(&v)).unwrap();
    }

    #[test]
    fn typed_hash_distinguishes_types_and_ignores_order() {
        let kv = |k: &str, v: Value| KeyValue {
            key: k.into(),
            value: Some(av(v)),
            ..Default::default()
        };
        let digest = |kvs: &[KeyValue]| {
            let mut h = Xxh3::new();
            hash_attr_set(&mut h, kvs);
            h.digest()
        };
        assert_ne!(
            digest(&[kv("a", Value::IntValue(1))]),
            digest(&[kv("a", Value::StringValue("1".into()))])
        );
        assert_ne!(
            digest(&[kv("a", Value::IntValue(1))]),
            digest(&[kv("a", Value::DoubleValue(1.0))])
        );
        assert_eq!(
            digest(&[kv("a", Value::IntValue(1)), kv("b", Value::BoolValue(true))]),
            digest(&[kv("b", Value::BoolValue(true)), kv("a", Value::IntValue(1))])
        );
    }
}
