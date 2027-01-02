//! How a schemaful codec carries one field's `DURATION` values.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The form a codec's `ENCODE` rule and a field's wire type select for a `DURATION`
//!   field and every element of a list field, and reading a wire value of that form into the
//!   field's Arrow builder with the codec's typed refusals.
//! - **Depends on.** The codec rule vocabulary and `nervix-duration-interchange`, which owns every
//!   conversion, each form and their refusals.
//! - **Must not know.** Payload syntax, which each format's engine reads and writes, or relays,
//!   emitters and ingestors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use ahash::{HashMap, HashMapExt as _};
use arrow_array::builder::{ArrayBuilder, DurationNanosecondBuilder};
use arrow_schema::DataType as ArrowDataType;
use error_stack::Report;
use nervix_duration_interchange::{Form, ReadFailure, Rounding, Unit, UnitCount, WireValue};
use nervix_models::{CodecEncoding, CodecEncodingRule, DurationRounding, FixedPointScale};

use super::{RuntimeSchemaError, RuntimeValueLocationRef, typed_arrow_builder};

/// The number type of the wire value a `DURATION` field, or each element of a list field, takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DurationWire {
    Text,
    Integer,
    Float,
    /// An array whose items the format does not type.
    Untyped,
}

/// A codec's encoding rules by the field each names, as its compiled wire schema reads them.
pub(super) struct FieldRules<'a> {
    by_field: HashMap<&'a str, CodecEncoding>,
}

impl<'a> FieldRules<'a> {
    pub(super) fn new(rules: &'a [CodecEncodingRule]) -> Self {
        let mut by_field = HashMap::with_capacity(rules.len());
        for rule in rules {
            by_field.insert(rule.field.as_str(), rule.encoding);
        }
        Self { by_field }
    }

    /// The form the rule for `field` gives it in a wire type of the number type `wire`, or `None`
    /// when the codec declares no duration rule for the field.
    pub(super) fn duration_form(&self, field: &str, wire: DurationWire) -> Option<Form> {
        let encoding = *self.by_field.get(field)?;
        if encoding == CodecEncoding::Iso8601 {
            return Some(Form::Text);
        }
        let count = unit_count(encoding)?;
        match wire {
            DurationWire::Integer => Some(Form::Whole(count)),
            DurationWire::Float => Some(Form::Float(count)),
            DurationWire::Untyped => Some(Form::Fitting(count)),
            DurationWire::Text => None,
        }
    }
    /// The fixed-point wire scale declared for `field`, or `None` when the codec declares no
    /// `FIXED POINT` rule for it.
    pub(super) fn fixed_point_scale(&self, field: &str) -> Option<FixedPointScale> {
        let encoding = *self.by_field.get(field)?;
        encoding.fixed_point_scale()
    }
}

/// The unit and rounding of a rule that writes a duration as a number, or `None` for any other
/// rule.
fn unit_count(encoding: CodecEncoding) -> Option<UnitCount> {
    let unit = match encoding {
        CodecEncoding::Nanos => Unit::Nanoseconds,
        CodecEncoding::Micros { .. } => Unit::Microseconds,
        CodecEncoding::Millis { .. } => Unit::Milliseconds,
        CodecEncoding::Seconds { .. } => Unit::Seconds,
        CodecEncoding::Rfc3339
        | CodecEncoding::Base64
        | CodecEncoding::Iso8601
        | CodecEncoding::FixedPoint { .. } => return None,
    };
    let rounding = encoding.rounding().map(|rounding| match rounding {
        DurationRounding::Round => Rounding::HalfAwayFromZero,
        DurationRounding::Ceil => Rounding::Ceiling,
        DurationRounding::Floor => Rounding::Floor,
    });
    Some(UnitCount { unit, rounding })
}

/// Reads `value` in `form` and appends the duration it names to `builder`.
///
/// A value of a kind the form does not read is the format's own type mismatch, which `mismatch`
/// builds; a value that names no duration is refused with the conversion's reason beneath. A
/// field reaching here without a form breaks the registry's rule that every `DURATION` field of a
/// schemaful codec has one.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "each format's decoder supplies its own type mismatch report, built only for a \
                  value of a kind the form does not read"
    )
)]
pub(super) fn append_duration(
    builder: &mut dyn ArrayBuilder,
    expected: &ArrowDataType,
    form: Option<Form>,
    value: WireValue<'_>,
    location: &RuntimeValueLocationRef<'_>,
    mismatch: impl FnOnce() -> Report<RuntimeSchemaError>,
) -> error_stack::Result<(), RuntimeSchemaError> {
    let Some(form) = form else {
        return Err(Report::new(RuntimeSchemaError::DurationRuleMissing {
            location: location.to_runtime_location(),
        }));
    };
    let refused = || RuntimeSchemaError::DurationValue {
        location: location.to_runtime_location(),
    };
    let nanoseconds = match form.read(value) {
        Ok(nanoseconds) => nanoseconds,
        Err(ReadFailure::WrongKind) => return Err(mismatch()),
        Err(ReadFailure::Text(refusal)) => return Err(refusal.change_context(refused())),
        Err(ReadFailure::Number(refusal)) => return Err(refusal.change_context(refused())),
    };
    typed_arrow_builder::<DurationNanosecondBuilder>(builder, expected, location)?
        .append_value(nanoseconds);
    Ok(())
}
