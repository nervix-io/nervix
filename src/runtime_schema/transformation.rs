//! A codec program's JSON input and output, including exact decimal numbers.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Selecting the number representation at a codec program boundary.
//! - **Depends on.** Compiled JAQ programs, serde JSON and the protobuf message encoder.
//! - **Must not know.** Connector configuration or how a graph uses the transformed row.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the JSON boundary of a codec program")
)]

use bytes::Bytes;
use nervix_jaq::{JaqFormatError, JaqOutput};
use serde_json::value::{RawValue, to_raw_value};

use super::*;

/// The result of a program, or the input of a program that combines several results.
#[derive(Debug, Clone)]
pub(super) enum TransformedValue {
    Json(JsonValue),
    Exact(Box<RawValue>),
}

impl Serialize for TransformedValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Json(value) => value.serialize(serializer),
            Self::Exact(value) => value.serialize(serializer),
        }
    }
}

impl TransformedValue {
    pub(super) fn from_output(
        output: JaqOutput,
        exact: bool,
    ) -> error_stack::Result<Self, JaqProgramError> {
        if exact {
            return Ok(Self::Exact(output.into_exact_json()?));
        }
        Ok(Self::Json(JsonValue::try_from(output)?))
    }

    pub(super) fn run(
        self,
        program: &CompiledJaqProgram,
    ) -> error_stack::Result<Self, JaqProgramError> {
        match self {
            Self::Json(value) => Ok(Self::Json(program.run_single(value)?)),
            Self::Exact(value) => {
                let input = JaqNativeFormat::Json
                    .read_single_input(&Bytes::copy_from_slice(value.get().as_bytes()))
                    .change_context(JaqProgramError::InputConversion)?;
                Self::from_output(program.run_single_output(input)?, true)
            }
        }
    }

    pub(super) fn write(
        &self,
        format: JaqNativeFormat,
        output: &mut impl io::Write,
    ) -> error_stack::Result<(), JaqFormatError> {
        match self {
            Self::Json(value) => format.write_value_into(value, output),
            Self::Exact(value) => format.write_exact_value_into(value, output),
        }
    }

    pub(super) fn protobuf(
        &self,
        message: &MessageDescriptor,
    ) -> error_stack::Result<Vec<u8>, RuntimeSchemaError> {
        match self {
            Self::Json(value) => encode_protobuf_payload(message, value),
            Self::Exact(value) => super::protobuf_decimal::encode(message, value),
        }
    }

    pub(super) fn exact(value: &impl Serialize) -> error_stack::Result<Self, JaqProgramError> {
        to_raw_value(value)
            .change_context(JaqProgramError::ExactJson)
            .map(Self::Exact)
    }
}

impl ArrowCodecRow<'_> {
    pub(super) fn transform(
        &self,
        program: &CompiledJaqProgram,
    ) -> error_stack::Result<TransformedValue, CodecError> {
        let context = || CodecError::JaqTransform {
            codec: self.codec.name.as_str().to_string(),
        };
        let input = if self.codec.schema.has_decimals {
            TransformedValue::exact(self).change_context_lazy(context)?
        } else {
            TransformedValue::Json(self.to_json_value()?)
        };
        input.run(program).change_context_lazy(context)
    }
}
