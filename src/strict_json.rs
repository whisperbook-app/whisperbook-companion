//! Private wire parsing: reject ambiguous JSON before computing content identity.
use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, SeqAccess, Visitor},
};
use serde_json::{Map, Number, Value};
use std::fmt;
const MAX_SAFE: u64 = 9_007_199_254_740_991;
struct Strict(Value);
impl<'de> Deserialize<'de> for Strict {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct JsonVisitor;
        impl<'de> Visitor<'de> for JsonVisitor {
            type Value = Strict;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("unambiguous JSON with safe integers")
            }
            fn visit_bool<E: de::Error>(self, v: bool) -> Result<Strict, E> {
                Ok(Strict(Value::Bool(v)))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Strict, E> {
                Ok(Strict(Value::Null))
            }
            fn visit_none<E: de::Error>(self) -> Result<Strict, E> {
                Ok(Strict(Value::Null))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Strict, E> {
                Ok(Strict(Value::String(v.into())))
            }
            fn visit_string<E: de::Error>(self, v: String) -> Result<Strict, E> {
                Ok(Strict(Value::String(v)))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Strict, E> {
                if v.unsigned_abs() > MAX_SAFE {
                    return Err(E::custom("integer exceeds IEEE-754 safe range"));
                }
                Ok(Strict(Value::Number(v.into())))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Strict, E> {
                if v > MAX_SAFE {
                    return Err(E::custom("integer exceeds IEEE-754 safe range"));
                }
                Ok(Strict(Value::Number(v.into())))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Strict, E> {
                if !v.is_finite() || (v.fract() == 0.0 && v.abs() > MAX_SAFE as f64) {
                    return Err(E::custom("number exceeds interoperable JSON range"));
                }
                Ok(Strict(Value::Number(
                    Number::from_f64(v).ok_or_else(|| E::custom("nonfinite JSON number"))?,
                )))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Strict, A::Error> {
                let mut out = vec![];
                while let Some(v) = a.next_element::<Strict>()? {
                    out.push(v.0);
                }
                Ok(Strict(Value::Array(out)))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Strict, A::Error> {
                let mut out = Map::new();
                while let Some(key) = a.next_key::<String>()? {
                    if out.contains_key(&key) {
                        return Err(de::Error::custom("duplicate JSON object key"));
                    }
                    let value = a.next_value::<Strict>()?;
                    out.insert(key, value.0);
                }
                Ok(Strict(Value::Object(out)))
            }
        }
        deserializer.deserialize_any(JsonVisitor)
    }
}
pub fn parse(bytes: &[u8]) -> Result<Value, String> {
    serde_json::from_slice::<Strict>(bytes)
        .map(|v| v.0)
        .map_err(|e| e.to_string())
}
pub fn safe_numbers(value: &Value) -> Result<(), String> {
    match value {
        Value::Number(n) => {
            if n.as_i64().is_some_and(|v| v.unsigned_abs() > MAX_SAFE)
                || n.as_u64().is_some_and(|v| v > MAX_SAFE)
                || n.as_f64().is_some_and(|v| {
                    !v.is_finite() || (v.fract() == 0.0 && v.abs() > MAX_SAFE as f64)
                })
            {
                return Err("number exceeds IEEE-754 safe integer range".into());
            }
        }
        Value::Array(values) => {
            for v in values {
                safe_numbers(v)?;
            }
        }
        Value::Object(values) => {
            for v in values.values() {
                safe_numbers(v)?;
            }
        }
        _ => {}
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn duplicate_and_unsafe_numbers_rejected_before_identity() {
        for input in [
            r#"{"x":1,"x":2}"#,
            r#"{"nested":{"x":1,"x":1}}"#,
            "9007199254740992",
            "-9007199254740992",
            "9007199254740992.0",
            "1e100",
        ] {
            assert!(parse(input.as_bytes()).is_err(), "{input}");
        }
        for input in [
            "9007199254740991",
            "-9007199254740991",
            "1.5",
            r#"{"é":[null,true,1]}"#,
        ] {
            assert!(parse(input.as_bytes()).is_ok(), "{input}");
        }
    }
}
