//! Codecs: the wire format a payload is read and written in, and the schema it becomes.

use meticulous::ResultExt as _;
use nervix_models::{
    AlterCodec, AlterCodecOperation, CodecEncoding, CodecEncodingRule, CodecJaqFormat,
    CodecJaqTransformations, CodecProtobufConfig, CodecWireFormat, CreateCodec,
    DecimalFixedPointScale, DurationRounding, FixedPointScale, RequestedResourceVersion,
    WireCodecKind,
};

use crate::Arbitrary;

/// The most encoding rules a generated codec declares.
const ENCODING_RULES: usize = 3;

impl Arbitrary<'_> {
    /// A codec of any wire format, with the transformations and encoding rules that format allows.
    ///
    /// A `SYSLOG` codec's record shape is fixed, so it declares no encoding rules; a codec whose
    /// format runs JAQ programs declares at least one direction, and a batch program only beside
    /// the emitting program it combines.
    pub fn create_codec(&mut self) -> CreateCodec<RequestedResourceVersion> {
        let name = self.name();
        let wire_format = match self.entropy.byte() % 6 {
            0 => CodecWireFormat::Json {
                wire_schema: self.name(),
            },
            1 => CodecWireFormat::Cbor {
                wire_schema: self.name(),
            },
            2 => CodecWireFormat::Avro {
                wire_schema: self.name(),
            },
            3 => CodecWireFormat::Syslog,
            4 => CodecWireFormat::JaqNative {
                format: self.entropy.pick([
                    CodecJaqFormat::Json,
                    CodecJaqFormat::Yaml,
                    CodecJaqFormat::Toml,
                    CodecJaqFormat::Xml,
                    CodecJaqFormat::Cbor,
                ]),
                transformations: self.jaq_transformations(),
            },
            _ => CodecWireFormat::Protobuf(CodecProtobufConfig {
                resource: self.name(),
                resource_version: self.requested_version(),
                config: self.protobuf_config_entries(),
                message: self.string(),
                batch_message: if self.entropy.flag() {
                    Some(self.string())
                } else {
                    None
                },
                transformations: self.jaq_transformations(),
            }),
        };
        let schema = self.name();
        let encoding_rules = if wire_format == CodecWireFormat::Syslog {
            Vec::new()
        } else {
            let fields = self.distinct_names(0, ENCODING_RULES);
            let mut rules = Vec::with_capacity(fields.len());
            for field in fields {
                let encoding = self.codec_encoding();
                rules.push(CodecEncodingRule { field, encoding });
            }
            rules
        };
        CreateCodec {
            labels: Default::default(),
            name,
            wire_format,
            schema,
            encoding_rules,
        }
    }

    /// Any current encoding rule: a text rule, a duration rule (with or without its rounding
    /// word), or a fixed-point rule with a valid scale `0..=76`.
    pub(crate) fn codec_encoding(&mut self) -> CodecEncoding {
        let rounding = self.entropy.pick([
            None,
            Some(DurationRounding::Round),
            Some(DurationRounding::Ceil),
            Some(DurationRounding::Floor),
        ]);
        let scale_raw = match self.entropy.byte() % 6 {
            0 => 0,
            1 => 1,
            2 => 2,
            3 => 3,
            4 => DecimalFixedPointScale::MAX_SCALE,
            _ => self.entropy.byte() % (DecimalFixedPointScale::MAX_SCALE + 1),
        };
        let scale = FixedPointScale::new(u64::from(scale_raw))
            .verified("drawn fixed-point scale is within 0..=76");
        self.entropy.pick([
            CodecEncoding::Rfc3339,
            CodecEncoding::Base64,
            CodecEncoding::Iso8601,
            CodecEncoding::Nanos,
            CodecEncoding::Micros { rounding },
            CodecEncoding::Millis { rounding },
            CodecEncoding::Seconds { rounding },
            CodecEncoding::FixedPoint { scale },
        ])
    }

    /// A schemaful codec alteration (`ALTER WIRE JSON|CBOR|AVRO CODEC`) with one or more
    /// operations.
    pub(crate) fn alter_codec(&mut self) -> AlterCodec {
        let kind = self.entropy.pick([
            WireCodecKind::Json,
            WireCodecKind::Cbor,
            WireCodecKind::Avro,
        ]);
        let count = usize::from(self.entropy.byte() % 3) + 1;
        let mut operations = Vec::with_capacity(count);
        for _ in 0..count {
            let operation = match self.entropy.byte() % 4 {
                0 => AlterCodecOperation::SetWireSchema {
                    wire_schema: self.name(),
                },
                1 => AlterCodecOperation::SetSchema {
                    schema: self.name(),
                },
                2 => AlterCodecOperation::SetEncode {
                    rule: CodecEncodingRule {
                        field: self.name(),
                        encoding: self.codec_encoding(),
                    },
                },
                _ => AlterCodecOperation::DropEncode { field: self.name() },
            };
            operations.push(operation);
        }
        AlterCodec {
            kind,
            codec: self.name(),
            operations,
        }
    }

    /// JAQ programs for at least one direction, with a batch program only beside an emitting one.
    fn jaq_transformations(&mut self) -> CodecJaqTransformations {
        let (on_ingestion, on_emitting) = match self.entropy.byte() % 3 {
            0 => (Some(self.string()), None),
            1 => (None, Some(self.string())),
            _ => (Some(self.string()), Some(self.string())),
        };
        let on_emitting_batch = if on_emitting.is_some() && self.entropy.flag() {
            Some(self.string())
        } else {
            None
        };
        CodecJaqTransformations {
            on_ingestion,
            on_emitting,
            on_emitting_batch,
        }
    }
}
