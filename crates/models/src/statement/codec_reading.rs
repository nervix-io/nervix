//! Whether a codec reads an ingested payload value by value as it arrives, or whole.
//!
//! Layer: vocabulary.
//! - **Owns.** Which codec formats and JAQ transformations decode a payload value by value.
//! - **Depends on.** The wire formats, JAQ formats and JAQ transformations of a codec statement.
//! - **Must not know.** Decoders, connectors or how a payload's bytes arrive.

use super::{CodecJaqFormat, CodecJaqTransformations, CodecWireFormat};

impl CodecJaqTransformations {
    /// Whether a JAQ codec of `format` with these transformations decodes an ingested payload
    /// value by value as it arrives: an `ON INGESTION` program over a format read value by value.
    pub fn decode_value_by_value(&self, format: CodecJaqFormat) -> bool {
        self.on_ingestion.is_some() && format.reads_value_by_value()
    }
}

impl CodecJaqFormat {
    /// Whether a payload of this format is read value by value as it arrives: a JSON or CBOR
    /// payload is a sequence of values, each of which ends where its last byte does, while YAML,
    /// TOML and XML need their whole text.
    pub fn reads_value_by_value(self) -> bool {
        match self {
            Self::Json | Self::Cbor => true,
            Self::Yaml | Self::Toml | Self::Xml => false,
        }
    }
}

impl CodecWireFormat {
    /// Whether this format decodes an ingested payload value by value as it arrives, so the
    /// payload's messages move on before it ends and its size is not known while they flow: a
    /// `JAQ JSON` or `JAQ CBOR` codec with an `ON INGESTION` program. Every other codec decodes a
    /// payload whole.
    pub fn decodes_value_by_value(&self) -> bool {
        match self {
            Self::JaqNative {
                format,
                transformations,
            } => transformations.decode_value_by_value(*format),
            Self::Json { .. }
            | Self::Cbor { .. }
            | Self::Avro { .. }
            | Self::Syslog
            | Self::Protobuf(_) => false,
        }
    }
}
