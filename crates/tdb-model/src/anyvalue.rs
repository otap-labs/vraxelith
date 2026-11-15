//! Rendering of OpenTelemetry `AnyValue`s into strings for storage.
//!
//! Attribute values are stored as `Map<Utf8, Utf8>`. Strings are stored
//! verbatim; scalars use a canonical text form; bytes use standard base64;
//! arrays and key/value lists are rendered as JSON. This mirrors the schema of
//! the OpenTelemetry Collector ClickHouse exporter and keeps attributes
//! directly queryable from SQL (`attributes['http.method']`). The scalar type
//! of a non-string attribute is not preserved (`1` and `"1"` both render as
//! `1`); see `docs/design/data-model.md`.

use base64::Engine;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};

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
        Some(Value::ArrayValue(_)) | Some(Value::KvlistValue(_)) => {
            out.push_str(&to_json(v).to_string());
        }
        // String-table references are only defined for the profiles signal.
        Some(Value::StringValueStrindex(_)) => {}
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
        let _ = write!(out, "{d}");
    }
}

/// JSON form of an `AnyValue`, used for nested values.
pub fn to_json(v: &AnyValue) -> serde_json::Value {
    use serde_json::Value as J;
    match &v.value {
        None | Some(Value::StringValueStrindex(_)) => J::Null,
        Some(Value::StringValue(s)) => J::String(s.clone()),
        Some(Value::BoolValue(b)) => J::Bool(*b),
        Some(Value::IntValue(i)) => J::from(*i),
        Some(Value::DoubleValue(d)) => serde_json::Number::from_f64(*d)
            .map(J::Number)
            .unwrap_or_else(|| {
                let mut s = String::new();
                render_f64(*d, &mut s);
                J::String(s)
            }),
        Some(Value::BytesValue(b)) => {
            J::String(base64::engine::general_purpose::STANDARD.encode(b))
        }
        Some(Value::ArrayValue(a)) => J::Array(a.values.iter().map(to_json).collect()),
        Some(Value::KvlistValue(kv)) => J::Object(kvs_to_json(&kv.values)),
    }
}

fn kvs_to_json(kvs: &[KeyValue]) -> serde_json::Map<String, serde_json::Value> {
    kvs.iter()
        .map(|kv| {
            (
                kv.key.clone(),
                kv.value
                    .as_ref()
                    .map(to_json)
                    .unwrap_or(serde_json::Value::Null),
            )
        })
        .collect()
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
    fn nested_values_render_as_json() {
        let v = av(Value::KvlistValue(KeyValueList {
            values: vec![KeyValue {
                key: "a".into(),
                value: Some(av(Value::ArrayValue(ArrayValue {
                    values: vec![av(Value::IntValue(1)), av(Value::StringValue("b".into()))],
                }))),
                ..Default::default()
            }],
        }));
        assert_eq!(any_value_to_string(&v), r#"{"a":[1,"b"]}"#);
    }
}
