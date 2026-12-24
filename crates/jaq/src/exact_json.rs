//! Number-preserving JSON for the result of a JAQ program.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Rendering exact number text and checking whether a format can keep a number.
//! - **Depends on.** JAQ values, BigDecimal and serde's raw JSON writer.
//! - **Must not know.** Nervix schemas or what the caller will do with a program's result.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "projects JAQ values to exact JSON")
)]

use std::str::FromStr;

use bigdecimal::BigDecimal;
use jaq_json::{Num, Val};
use serde::{
    Serialize, Serializer,
    ser::{Error as _, SerializeMap as _, SerializeSeq as _},
};
use serde_json::value::RawValue;

pub(super) struct Exact<'a>(pub(super) &'a Val);

impl Serialize for Exact<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Val::Null => serializer.serialize_unit(),
            Val::Bool(value) => serializer.serialize_bool(*value),
            Val::Num(value) => {
                let text = number_text(value)
                    .ok_or_else(|| S::Error::custom("a non-finite number has no JSON form"))?;
                let number = RawValue::from_string(text)
                    .map_err(|_| S::Error::custom("invalid JSON number"))?;
                number.serialize(serializer)
            }
            Val::TStr(bytes) => {
                let text = std::str::from_utf8(bytes)
                    .map_err(|_| S::Error::custom("invalid JSON text"))?;
                serializer.serialize_str(text)
            }
            Val::BStr(_) => Err(S::Error::custom("a binary string has no JSON form")),
            Val::Arr(items) => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items.iter() {
                    seq.serialize_element(&Self(item))?;
                }
                seq.end()
            }
            Val::Obj(entries) => {
                let mut map = serializer.serialize_map(Some(entries.len()))?;
                for (key, value) in entries.iter() {
                    let Val::TStr(key) = key else {
                        return Err(S::Error::custom("a JSON object key must be text"));
                    };
                    let key = std::str::from_utf8(key)
                        .map_err(|_| S::Error::custom("invalid JSON object key"))?;
                    map.serialize_entry(key, &Self(value))?;
                }
                map.end()
            }
        }
    }
}

fn number_text(number: &Num) -> Option<String> {
    let Num::Float(number) = number else {
        return Some(number.to_string());
    };
    binary_float_text(*number)
}

pub(super) fn binary_float_text(number: f64) -> Option<String> {
    let decimal = BigDecimal::try_from(number).ok()?;
    if number == 0.0 && number.is_sign_negative() {
        return Some("-0.0".to_string());
    }
    let mut text = decimal.to_plain_string();
    // Keep the JSON projection of an integral float distinct from an integer value.
    if !text.contains('.') {
        text.push_str(".0");
    }
    Some(text)
}

/// Whether TOML or the JAQ CBOR writer carries every number in the value exactly.
pub(super) fn numbers_fit(value: &Val, toml: bool) -> bool {
    match value {
        Val::Num(Num::BigInt(number)) if toml => i64::try_from(number.as_ref()).is_ok(),
        Val::Num(Num::Dec(text)) => number_fits(text, toml),
        Val::Arr(values) => values.iter().all(|value| numbers_fit(value, toml)),
        Val::Obj(values) => values.iter().all(|(_, value)| numbers_fit(value, toml)),
        _ => true,
    }
}

fn number_fits(text: &str, toml: bool) -> bool {
    if !text.contains(['.', 'e', 'E']) {
        return !toml || text.parse::<i64>().is_ok();
    }
    let Ok(decimal) = BigDecimal::from_str(text) else {
        return false;
    };
    let Some(binary) = text
        .parse::<f64>()
        .ok()
        .and_then(|binary| BigDecimal::try_from(binary).ok())
    else {
        return false;
    };
    decimal == binary
}
