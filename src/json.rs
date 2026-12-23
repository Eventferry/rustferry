use serde_json::{Map, Value};

use crate::traits::Serializer;
use crate::types::{BoxError, OutboxRecord};

/// Writes the payload exactly as `JSON.stringify` would.
#[derive(Debug, Clone, Copy, Default)]
pub struct JsonSerializer;

impl Serializer for JsonSerializer {
    fn content_type(&self) -> &str {
        "application/json"
    }

    async fn serialize(&self, record: &OutboxRecord) -> Result<Vec<u8>, BoxError> {
        Ok(to_js_json(&record.payload))
    }
}

/// Compact JSON with the byte layout of JavaScript's `JSON.stringify`.
///
/// Integers stay exact (the TS relay would round those above 2^53); floats use
/// the JS number-to-string algorithm; array-index keys sort first, ascending.
pub(crate) fn to_js_json(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    write_value(&mut out, value);
    out
}

fn write_value(out: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                out.extend_from_slice(i.to_string().as_bytes());
            } else if let Some(u) = n.as_u64() {
                out.extend_from_slice(u.to_string().as_bytes());
            } else {
                // serde_json never holds NaN or infinity; a number that does not fit f64
                // (only possible with `arbitrary_precision`) becomes `null`, like `JSON.stringify(Infinity)`.
                match n.as_f64() {
                    Some(f) => {
                        out.extend_from_slice(ryu_js::Buffer::new().format_finite(f).as_bytes())
                    }
                    None => out.extend_from_slice(b"null"),
                }
            }
        }
        Value::String(s) => write_string(out, s),
        Value::Array(items) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_value(out, item);
            }
            out.push(b']');
        }
        Value::Object(map) => write_object(out, map),
    }
}

fn write_string(out: &mut Vec<u8>, s: &str) {
    // Writing a &str to a Vec cannot fail.
    serde_json::to_writer(&mut *out, s).expect("string serialization is infallible");
}

/// A canonical array index: `0..=4294967294` with no leading zeros or sign.
fn array_index(key: &str) -> Option<u32> {
    let n: u32 = key.parse().ok()?;
    (n != u32::MAX && n.to_string() == key).then_some(n)
}

fn write_object(out: &mut Vec<u8>, map: &Map<String, Value>) {
    let mut indexed: Vec<(u32, &String, &Value)> = Vec::new();
    let mut named: Vec<(&String, &Value)> = Vec::new();
    for (k, v) in map {
        match array_index(k) {
            Some(n) => indexed.push((n, k, v)),
            None => named.push((k, v)),
        }
    }
    indexed.sort_by_key(|(n, ..)| *n);

    out.push(b'{');
    let entries = indexed.into_iter().map(|(_, k, v)| (k, v)).chain(named);
    for (i, (k, v)) in entries.enumerate() {
        if i > 0 {
            out.push(b',');
        }
        write_string(out, k);
        out.push(b':');
        write_value(out, v);
    }
    out.push(b'}');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_json_stringify() {
        for (input, expected) in [
            (r#"{"b":1.0,"a":2}"#, r#"{"b":1,"a":2}"#),
            ("-0", "0"),
            ("1e21", "1e+21"),
            ("1e20", "100000000000000000000"),
            ("1e-7", "1e-7"),
            ("0.000001", "0.000001"),
            ("123456789.123456789", "123456789.12345679"),
            ("51.248178375505404", "51.248178375505404"),
            ("31.245270191439438", "31.245270191439438"),
            ("5e-324", "5e-324"),
            ("1.7976931348623157e308", "1.7976931348623157e+308"),
            ("9007199254740991", "9007199254740991"),
            // JS moves array-index keys (0..=4294967294, canonical form) to the front, ascending.
            (
                r#"{"b":1,"10":2,"2":3,"01":4,"4294967294":5,"4294967295":6,"-1":7}"#,
                r#"{"2":3,"10":2,"4294967294":5,"b":1,"01":4,"4294967295":6,"-1":7}"#,
            ),
            (
                r#""\u001f\u007f\u2028/ş😀""#,
                "\"\\u001f\u{7f}\u{2028}/ş😀\"",
            ),
            (
                r#"[null,true,false,"",{},[]]"#,
                r#"[null,true,false,"",{},[]]"#,
            ),
        ] {
            let value: Value = serde_json::from_str(input).unwrap();
            assert_eq!(
                String::from_utf8(to_js_json(&value)).unwrap(),
                expected,
                "input {input}"
            );
        }
    }

    #[test]
    fn keeps_integers_above_2_pow_53_exact() {
        // deliberate difference from the TS relay
        let value: Value = serde_json::from_str("9007199254740993").unwrap();
        assert_eq!(to_js_json(&value), b"9007199254740993");
    }
}
