//! Browser draft and semantic conversion for codec creation.
//!
//! Layer: edges.
//!
//! - **Owns.** Incomplete format, direction, transformation, encoding, and reference controls.
//! - **Depends on.** Current codec Models and the create dialog's selected references.
//! - **Must not know.** Codec compilation, registry contents, or resource installation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::collections::BTreeSet;

use error_stack::Report;
use nervix_models::{
    CodecEncoding, CodecEncodingRule, CodecJaqFormat, CodecJaqTransformations, CodecName,
    CodecProtobufConfig, CodecWireFormat, CreateCodec, DurationRounding, FieldName,
    FixedPointScale, ModelKind, NodeRef, RequestedResourceVersion, SchemaName, WireSchemaName,
};
use thiserror::Error;

use super::{
    SelectedReference,
    resource_binding_draft::{ResourceBindingDraft, ResourceDraftError},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CodecFormatKind {
    WireJson,
    WireCbor,
    WireAvro,
    Syslog,
    JaqJson,
    JaqYaml,
    JaqToml,
    JaqXml,
    JaqCbor,
    Protobuf,
}

impl CodecFormatKind {
    pub(super) const ALL: [Self; 10] = [
        Self::WireJson,
        Self::WireCbor,
        Self::WireAvro,
        Self::Syslog,
        Self::JaqJson,
        Self::JaqYaml,
        Self::JaqToml,
        Self::JaqXml,
        Self::JaqCbor,
        Self::Protobuf,
    ];

    pub(super) fn key(self) -> &'static str {
        match self {
            Self::WireJson => "wire-json",
            Self::WireCbor => "wire-cbor",
            Self::WireAvro => "wire-avro",
            Self::Syslog => "syslog",
            Self::JaqJson => "json",
            Self::JaqYaml => "yaml",
            Self::JaqToml => "toml",
            Self::JaqXml => "xml",
            Self::JaqCbor => "cbor",
            Self::Protobuf => "protobuf",
        }
    }

    pub(super) fn label(self) -> &'static str {
        match self {
            Self::WireJson => "WIRE JSON CODEC",
            Self::WireCbor => "WIRE CBOR CODEC",
            Self::WireAvro => "WIRE AVRO CODEC",
            Self::Syslog => "SYSLOG CODEC",
            Self::JaqJson => "JAQ JSON CODEC",
            Self::JaqYaml => "JAQ YAML CODEC",
            Self::JaqToml => "JAQ TOML CODEC",
            Self::JaqXml => "JAQ XML CODEC",
            Self::JaqCbor => "JAQ CBOR CODEC",
            Self::Protobuf => "PROTOBUF CODEC",
        }
    }

    fn jaq_format(self) -> Option<CodecJaqFormat> {
        match self {
            Self::JaqJson => Some(CodecJaqFormat::Json),
            Self::JaqYaml => Some(CodecJaqFormat::Yaml),
            Self::JaqToml => Some(CodecJaqFormat::Toml),
            Self::JaqXml => Some(CodecJaqFormat::Xml),
            Self::JaqCbor => Some(CodecJaqFormat::Cbor),
            _ => None,
        }
    }

    pub(super) fn wire_schema_kind(self) -> Option<ModelKind> {
        match self {
            Self::WireJson => Some(ModelKind::WireJsonSchema),
            Self::WireCbor => Some(ModelKind::WireCborSchema),
            Self::WireAvro => Some(ModelKind::WireAvroSchema),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct JaqTransformDraft {
    pub(super) ingestion: Option<String>,
    pub(super) emitting: Option<String>,
    pub(super) emitting_batch: Option<String>,
}

impl JaqTransformDraft {
    fn build(&self) -> error_stack::Result<CodecJaqTransformations, CodecDraftError> {
        if self.ingestion.is_none() && self.emitting.is_none() {
            return Err(Report::new(CodecDraftError::DirectionRequired));
        }
        for (label, program) in [
            ("ingestion", self.ingestion.as_deref()),
            ("emitting", self.emitting.as_deref()),
            ("emitting batch", self.emitting_batch.as_deref()),
        ] {
            if program.is_some_and(|program| program.trim().is_empty()) {
                return Err(Report::new(CodecDraftError::ProgramRequired {
                    direction: label,
                }));
            }
        }
        if self.emitting_batch.is_some() && self.emitting.is_none() {
            return Err(Report::new(CodecDraftError::BatchNeedsEmitting));
        }
        Ok(CodecJaqTransformations {
            on_ingestion: self.ingestion.clone(),
            on_emitting: self.emitting.clone(),
            on_emitting_batch: self.emitting_batch.clone(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CodecFormatDraft {
    Wire {
        kind: CodecFormatKind,
        schema: Option<SelectedReference<WireSchemaName>>,
    },
    Syslog,
    Jaq {
        kind: CodecFormatKind,
        transformations: JaqTransformDraft,
    },
    Protobuf {
        binding: ResourceBindingDraft,
        message: String,
        batch_message: String,
        transformations: JaqTransformDraft,
    },
}

impl CodecFormatDraft {
    pub(super) fn kind(&self) -> CodecFormatKind {
        match self {
            Self::Wire { kind, .. } | Self::Jaq { kind, .. } => *kind,
            Self::Syslog => CodecFormatKind::Syslog,
            Self::Protobuf { .. } => CodecFormatKind::Protobuf,
        }
    }

    fn build(
        &self,
    ) -> error_stack::Result<CodecWireFormat<RequestedResourceVersion>, CodecDraftError> {
        match self {
            Self::Wire { kind, schema } => {
                let Some(schema) = schema else {
                    return Err(Report::new(CodecDraftError::WireSchemaRequired));
                };
                let schema = schema
                    .current_name()
                    .ok_or_else(|| Report::new(CodecDraftError::WireSchemaChanged))?
                    .clone();
                Ok(match kind {
                    CodecFormatKind::WireJson => CodecWireFormat::Json {
                        wire_schema: schema,
                    },
                    CodecFormatKind::WireCbor => CodecWireFormat::Cbor {
                        wire_schema: schema,
                    },
                    CodecFormatKind::WireAvro => CodecWireFormat::Avro {
                        wire_schema: schema,
                    },
                    _ => return Err(Report::new(CodecDraftError::FormatRequired)),
                })
            }
            Self::Syslog => Ok(CodecWireFormat::Syslog),
            Self::Jaq {
                kind,
                transformations,
            } => {
                let format = kind
                    .jaq_format()
                    .ok_or_else(|| Report::new(CodecDraftError::FormatRequired))?;
                Ok(CodecWireFormat::JaqNative {
                    format,
                    transformations: transformations.build()?,
                })
            }
            Self::Protobuf {
                binding,
                message,
                batch_message,
                transformations,
            } => {
                let binding = {
                    let mapping_input = binding.build();
                    match mapping_input {
                        Ok(mapped_value) => Ok(mapped_value),
                        Err(error) => Err({
                            let context =
                                CodecDraftError::Resource(error.current_context().clone());
                            error.change_context(context)
                        }),
                    }
                }?;
                if message.trim().is_empty() {
                    return Err(Report::new(CodecDraftError::MessageRequired));
                }
                let transformations = transformations.build()?;
                if transformations.on_emitting_batch.is_some() && batch_message.trim().is_empty() {
                    return Err(Report::new(CodecDraftError::BatchMessageRequired));
                }
                Ok(CodecWireFormat::Protobuf(CodecProtobufConfig {
                    resource: binding.resource,
                    resource_version: binding.version,
                    config: binding.config,
                    message: message.clone(),
                    batch_message: if batch_message.is_empty() {
                        None
                    } else {
                        Some(batch_message.clone())
                    },
                    transformations,
                }))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct EncodingRuleDraft {
    pub(super) field: String,
    pub(super) encoding: CodecEncoding,
    pub(super) fixed_point_scale: String,
}

impl Default for EncodingRuleDraft {
    fn default() -> Self {
        Self {
            field: String::new(),
            encoding: CodecEncoding::Rfc3339,
            fixed_point_scale: "0".to_string(),
        }
    }
}

impl EncodingRuleDraft {
    /// Selects the rule of `encoding`'s kind, keeping the rounding word already chosen when that
    /// rule takes one too, as a switch from `SECONDS ROUND` to `MILLIS` keeps `ROUND`, and keeping
    /// a typed fixed-point scale across repeated clicks on `FIXED POINT`.
    pub(super) fn select_encoding(&mut self, encoding: CodecEncoding) {
        if let Some(scale) = encoding.fixed_point_scale() {
            if !self.encoding.takes_fixed_point_scale() {
                self.fixed_point_scale = scale.to_string();
                self.encoding = encoding;
            }
            return;
        }
        self.encoding = match encoding.with_rounding(self.encoding.rounding()) {
            Some(rounded) => rounded,
            None => encoding,
        };
    }

    /// Sets the rounding word of a rule that takes one; a rule that takes none is left as it is.
    pub(super) fn select_rounding(&mut self, rounding: Option<DurationRounding>) {
        if let Some(rounded) = self.encoding.with_rounding(rounding) {
            self.encoding = rounded;
        }
    }

    /// Updates the raw fixed-point scale text and, when valid (`0..=76`), updates the rule's
    /// semantic scale.
    pub(super) fn set_fixed_point_scale(&mut self, raw: String) {
        self.fixed_point_scale = raw;
        if self.encoding.takes_fixed_point_scale()
            && let Ok(parsed) = self.fixed_point_scale.trim().parse::<u64>()
            && let Ok(scale) = FixedPointScale::new(parsed)
        {
            self.encoding = CodecEncoding::FixedPoint { scale };
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct CodecDraft {
    pub(super) name: String,
    pub(super) if_not_exists: bool,
    pub(super) schema: Option<SelectedReference<SchemaName>>,
    pub(super) format: Option<CodecFormatDraft>,
    pub(super) encoding_rules: Vec<EncodingRuleDraft>,
}

impl CodecDraft {
    pub(super) fn set_format(&mut self, kind: CodecFormatKind) {
        if self
            .format
            .as_ref()
            .is_some_and(|format| format.kind() == kind)
        {
            return;
        }
        self.format = Some(match kind {
            CodecFormatKind::WireJson | CodecFormatKind::WireCbor | CodecFormatKind::WireAvro => {
                CodecFormatDraft::Wire { kind, schema: None }
            }
            CodecFormatKind::Syslog => CodecFormatDraft::Syslog,
            CodecFormatKind::Protobuf => CodecFormatDraft::Protobuf {
                binding: ResourceBindingDraft::default(),
                message: String::new(),
                batch_message: String::new(),
                transformations: JaqTransformDraft::default(),
            },
            _ => CodecFormatDraft::Jaq {
                kind,
                transformations: JaqTransformDraft::default(),
            },
        });
        if kind == CodecFormatKind::Syslog {
            self.encoding_rules.clear();
        }
    }

    pub(super) fn select_schema(&mut self, node: &NodeRef) {
        if node.kind == ModelKind::Schema {
            self.schema = Some(SelectedReference::chosen(SchemaName::from(
                &node.identifier,
            )));
        }
    }

    pub(super) fn select_wire_schema(&mut self, node: &NodeRef) {
        if let Some(CodecFormatDraft::Wire { kind, schema }) = &mut self.format
            && kind.wire_schema_kind() == Some(node.kind)
        {
            *schema = Some(SelectedReference::chosen(WireSchemaName::from(
                &node.identifier,
            )));
        }
    }

    pub(super) fn invalidate_references(&mut self) {
        if let Some(schema) = &mut self.schema {
            schema.invalidate();
        }
        match &mut self.format {
            Some(CodecFormatDraft::Wire {
                schema: Some(schema),
                ..
            }) => schema.invalidate(),
            Some(CodecFormatDraft::Protobuf { binding, .. }) => binding.invalidate(),
            _ => {}
        }
    }

    pub(super) fn binding(&self) -> Option<&ResourceBindingDraft> {
        match &self.format {
            Some(CodecFormatDraft::Protobuf { binding, .. }) => Some(binding),
            _ => None,
        }
    }

    pub(super) fn binding_mut(&mut self) -> Option<&mut ResourceBindingDraft> {
        match &mut self.format {
            Some(CodecFormatDraft::Protobuf { binding, .. }) => Some(binding),
            _ => None,
        }
    }

    pub(super) fn transformations_mut(&mut self) -> Option<&mut JaqTransformDraft> {
        match &mut self.format {
            Some(CodecFormatDraft::Jaq {
                transformations, ..
            })
            | Some(CodecFormatDraft::Protobuf {
                transformations, ..
            }) => Some(transformations),
            _ => None,
        }
    }

    pub(super) fn transformations(&self) -> Option<&JaqTransformDraft> {
        match &self.format {
            Some(CodecFormatDraft::Jaq {
                transformations, ..
            })
            | Some(CodecFormatDraft::Protobuf {
                transformations, ..
            }) => Some(transformations),
            _ => None,
        }
    }

    pub(super) fn build(
        &self,
    ) -> error_stack::Result<CreateCodec<RequestedResourceVersion>, CodecDraftError> {
        let name = CodecName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(CodecDraftError::Name))?;
        let schema = self
            .schema
            .as_ref()
            .ok_or_else(|| Report::new(CodecDraftError::SchemaRequired))?
            .current_name()
            .ok_or_else(|| Report::new(CodecDraftError::SchemaChanged))?
            .clone();
        let wire_format = self
            .format
            .as_ref()
            .ok_or_else(|| Report::new(CodecDraftError::FormatRequired))?
            .build()?;
        if matches!(wire_format, CodecWireFormat::Syslog) && !self.encoding_rules.is_empty() {
            return Err(Report::new(CodecDraftError::SyslogEncoding));
        }
        let mut fields = BTreeSet::new();
        let mut encoding_rules = Vec::new();
        for (index, rule) in self.encoding_rules.iter().enumerate() {
            let field = FieldName::parse(rule.field.trim()).map_err(|cause| {
                cause.change_context(CodecDraftError::EncodingField { entry: index + 1 })
            })?;
            if !fields.insert(field.clone()) {
                return Err(Report::new(CodecDraftError::DuplicateEncodingField {
                    field,
                }));
            }
            let encoding = if rule.encoding.takes_fixed_point_scale() {
                let parsed = rule
                    .fixed_point_scale
                    .trim()
                    .parse::<u64>()
                    .map_err(|cause| {
                        Report::new(cause)
                            .change_context(CodecDraftError::FixedPointScale { entry: index + 1 })
                    })?;
                let scale = FixedPointScale::new(parsed).map_err(|cause| {
                    Report::new(cause)
                        .change_context(CodecDraftError::FixedPointScale { entry: index + 1 })
                })?;
                CodecEncoding::FixedPoint { scale }
            } else {
                rule.encoding
            };
            encoding_rules.push(CodecEncodingRule { field, encoding });
        }
        Ok(CreateCodec {
            labels: Default::default(),
            name,
            wire_format,
            schema,
            encoding_rules,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(super) enum CodecDraftError {
    #[error("Codec name is invalid")]
    Name,
    #[error("Choose an internal schema")]
    SchemaRequired,
    #[error("The selected internal schema belongs to a changed context; select it again")]
    SchemaChanged,
    #[error("Choose a codec family and format")]
    FormatRequired,
    #[error("Choose a wire schema of the selected format")]
    WireSchemaRequired,
    #[error("The selected wire schema belongs to a changed context; select it again")]
    WireSchemaChanged,
    #[error("Choose ingestion or emitting for the jaq program")]
    DirectionRequired,
    #[error("The {direction} jaq program is required")]
    ProgramRequired { direction: &'static str },
    #[error("Batch transformation requires an emitting transformation")]
    BatchNeedsEmitting,
    #[error("Protobuf message is required")]
    MessageRequired,
    #[error("Protobuf batch message is required for a batch transformation")]
    BatchMessageRequired,
    #[error("{0}")]
    Resource(#[from] ResourceDraftError),
    #[error("Encoding rule {entry} needs a field name")]
    EncodingField { entry: usize },
    #[error("Encoding rule {entry} needs a fixed-point scale between 0 and 76")]
    FixedPointScale { entry: usize },
    #[error("Field {field} has more than one encoding rule")]
    DuplicateEncodingField { field: FieldName },
    #[error("SYSLOG does not support field encoding rules")]
    SyslogEncoding,
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_arbitrary::{Arbitrary, Domain};
    use nervix_models::{
        CodecEncoding, CodecName, CreateStatement, DurationRounding, Model, ModelKind, ModelName,
        NodeRef, RequestedResourceVersion, ResourceName, SchemaName, Statement, WireSchemaName,
    };
    use nervix_plexus::client_statement::{ClientStatement, parse_client_statement};
    use strum::IntoEnumIterator as _;

    use super::{
        CodecDraft, CodecDraftError, CodecFormatDraft, CodecFormatKind, EncodingRuleDraft,
        JaqTransformDraft,
    };

    fn node(kind: ModelKind, name: &str) -> NodeRef {
        NodeRef::new(kind, ModelName::parse(name).assured("test names are valid"))
    }

    fn draft(kind: CodecFormatKind) -> CodecDraft {
        let mut draft = CodecDraft {
            name: "visual_codec".to_string(),
            ..CodecDraft::default()
        };
        draft.select_schema(&node(ModelKind::Schema, "payload"));
        draft.set_format(kind);
        draft
    }

    fn round_trip(draft: &CodecDraft) -> String {
        let codec = draft
            .build()
            .assured("the test codec has all required fields");
        let statement = Statement::Create(CreateStatement::new(
            Box::new(Model::<RequestedResourceVersion>::Codec(codec)),
            draft.if_not_exists,
        ));
        let source = statement
            .to_canonical_plexus()
            .assured("the completed codec renders");
        assert_eq!(
            parse_client_statement(&source).assured("canonical codec must parse"),
            ClientStatement::Server(statement),
        );
        source
    }

    #[test]
    fn bolero_codec_drafts_preserve_complete_models_and_family_heads() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Plexus);
                for kind in CodecFormatKind::ALL {
                    let mut draft = draft(kind);
                    draft.name = arbitrary.name::<CodecName>().as_str().to_string();
                    draft.if_not_exists = arbitrary.entropy().flag();
                    let schema = arbitrary.name::<SchemaName>();
                    draft.select_schema(&node(ModelKind::Schema, schema.as_str()));
                    if let Some(wire_kind) = kind.wire_schema_kind() {
                        let wire = arbitrary.name::<WireSchemaName>();
                        draft.select_wire_schema(&node(wire_kind, wire.as_str()));
                    }
                    if let Some(binding) = draft.binding_mut() {
                        binding.select_resource(arbitrary.name::<ResourceName>());
                        binding.select_version(arbitrary.requested_version());
                        binding.file = format!("{}.proto", arbitrary.name::<CodecName>());
                        binding.include = arbitrary.string();
                    }
                    if let Some(CodecFormatDraft::Protobuf {
                        message,
                        batch_message,
                        ..
                    }) = &mut draft.format
                    {
                        *message = format!("pkg.{}", arbitrary.name::<CodecName>());
                        *batch_message = "pkg.Batch".to_string();
                    }
                    if let Some(transformations) = draft.transformations_mut() {
                        if arbitrary.entropy().flag() {
                            transformations.ingestion = Some(format!(". # {}", arbitrary.string()));
                        }
                        if transformations.ingestion.is_none() || arbitrary.entropy().flag() {
                            transformations.emitting = Some(format!(". # {}", arbitrary.string()));
                            if arbitrary.entropy().flag() {
                                transformations.emitting_batch =
                                    Some(format!(". # {}", arbitrary.string()));
                            }
                        }
                    }
                    if kind != CodecFormatKind::Syslog {
                        for index in 0..arbitrary.entropy().count(3) {
                            let mut rule = EncodingRuleDraft {
                                field: format!("field_{index}"),
                                ..EncodingRuleDraft::default()
                            };
                            let encodings = CodecEncoding::iter().collect::<Vec<_>>();
                            let last = encodings
                                .len()
                                .checked_sub(1)
                                .assured("codecs have encoding rules");
                            rule.select_encoding(encodings[arbitrary.entropy().count(last)]);
                            let rounding = arbitrary.entropy().pick([
                                None,
                                Some(DurationRounding::Round),
                                Some(DurationRounding::Ceil),
                                Some(DurationRounding::Floor),
                            ]);
                            rule.select_rounding(rounding);
                            if rule.encoding.takes_fixed_point_scale() {
                                let scale = arbitrary.entropy().count(76);
                                rule.set_fixed_point_scale(scale.to_string());
                            }
                            draft.encoding_rules.push(rule);
                        }
                        if arbitrary.entropy().flag() {
                            draft.encoding_rules.reverse();
                        }
                    }
                    let source = round_trip(&draft);
                    let prefix = if draft.if_not_exists {
                        "CREATE IF NOT EXISTS"
                    } else {
                        "CREATE"
                    };
                    assert!(source.starts_with(&format!("{prefix} {} ", kind.label())));
                }
            });
    }

    #[test]
    fn every_schemaful_and_fixed_codec_format_round_trips_with_its_exact_wire_kind() {
        for (kind, model_kind, clause) in [
            (
                CodecFormatKind::WireJson,
                ModelKind::WireJsonSchema,
                "WIRE JSON",
            ),
            (
                CodecFormatKind::WireCbor,
                ModelKind::WireCborSchema,
                "WIRE CBOR",
            ),
            (
                CodecFormatKind::WireAvro,
                ModelKind::WireAvroSchema,
                "WIRE AVRO",
            ),
        ] {
            let mut draft = draft(kind);
            draft.select_wire_schema(&node(ModelKind::Schema, "wire_payload"));
            assert_eq!(
                draft
                    .build()
                    .err()
                    .map(|error| error.current_context().clone()),
                Some(CodecDraftError::WireSchemaRequired)
            );
            draft.select_wire_schema(&node(model_kind, "wire_payload"));
            draft.if_not_exists = true;
            let source = round_trip(&draft);
            assert!(source.contains(&format!("{clause} CODEC visual_codec")));
            assert!(source.contains("FROM WIRE SCHEMA wire_payload"));
        }
        let source = round_trip(&draft(CodecFormatKind::Syslog));
        assert!(source.contains("SYSLOG CODEC visual_codec"));
    }

    #[test]
    fn all_native_formats_keep_jaq_direction_and_batch_program_text() {
        for kind in [
            CodecFormatKind::JaqJson,
            CodecFormatKind::JaqYaml,
            CodecFormatKind::JaqToml,
            CodecFormatKind::JaqXml,
            CodecFormatKind::JaqCbor,
        ] {
            let mut draft = draft(kind);
            if let Some(CodecFormatDraft::Jaq {
                transformations, ..
            }) = &mut draft.format
            {
                *transformations = JaqTransformDraft {
                    ingestion: Some("{message: .message, quote: \"a'b\"}".to_string()),
                    emitting: Some("{message: .message}".to_string()),
                    emitting_batch: Some("{records: .}".to_string()),
                };
            }
            let source = round_trip(&draft);
            assert!(source.contains("ON INGESTION"));
            assert!(source.contains("ON EMITTING BATCH"));
            assert!(source.contains("a'b"));
        }
    }

    #[test]
    fn protobuf_keeps_resource_latest_compiler_inputs_and_batch_message() {
        let mut draft = draft(CodecFormatKind::Protobuf);
        if let Some(CodecFormatDraft::Protobuf {
            binding,
            message,
            batch_message,
            transformations,
        }) = &mut draft.format
        {
            binding.select_resource(
                nervix_models::ResourceName::parse("proto_bundle").assured("valid name"),
            );
            binding.select_version(RequestedResourceVersion::Latest);
            binding.file = "bundle.proto".to_string();
            binding.include = "imports".to_string();
            *message = "pkg.Payload".to_string();
            *batch_message = "pkg.Batch".to_string();
            transformations.ingestion = Some(".".to_string());
            transformations.emitting = Some(".".to_string());
            transformations.emitting_batch = Some("{rows: .}".to_string());
        }
        let source = round_trip(&draft);
        assert!(source.contains("USING RESOURCE proto_bundle VERSION LATEST"));
        assert!(source.contains("file = 'bundle.proto'"));
        assert!(source.contains("include = 'imports'"));
        assert!(source.contains("BATCH MESSAGE 'pkg.Batch'"));
        if let Some(CodecFormatDraft::Protobuf { binding, .. }) = &mut draft.format {
            binding.select_version(RequestedResourceVersion::Number(7));
        }
        draft.encoding_rules.push(EncodingRuleDraft {
            encoding: CodecEncoding::Rfc3339,
            field: "created_at".to_string(),
            ..EncodingRuleDraft::default()
        });
        let numbered = round_trip(&draft);
        assert!(numbered.contains("USING RESOURCE proto_bundle VERSION 7"));
        assert!(numbered.contains("created_at AS RFC3339"));
    }

    #[test]
    fn a_duration_rule_keeps_its_rounding_word_across_coarse_units() {
        let kind = CodecFormatKind::WireJson;
        let mut draft = draft(kind);
        let wire = kind
            .wire_schema_kind()
            .assured("a schemaful format names a wire schema");
        draft.select_wire_schema(&node(wire, "timed_wire"));
        let mut rule = EncodingRuleDraft {
            field: "wait".to_string(),
            ..EncodingRuleDraft::default()
        };
        rule.select_encoding(CodecEncoding::Seconds { rounding: None });
        rule.select_rounding(Some(DurationRounding::Round));
        draft.encoding_rules.push(rule.clone());
        assert!(round_trip(&draft).contains("ENCODE wait AS SECONDS ROUND"));

        rule.select_encoding(CodecEncoding::Millis { rounding: None });
        assert_eq!(
            rule.encoding,
            CodecEncoding::Millis {
                rounding: Some(DurationRounding::Round)
            }
        );
        // A rule without a rounding word drops it, and a later coarse unit starts without one.
        rule.select_encoding(CodecEncoding::Nanos);
        rule.select_rounding(Some(DurationRounding::Floor));
        assert_eq!(rule.encoding, CodecEncoding::Nanos);
        rule.select_encoding(CodecEncoding::Micros { rounding: None });
        assert_eq!(rule.encoding, CodecEncoding::Micros { rounding: None });
        rule.select_rounding(Some(DurationRounding::Ceil));
        draft.encoding_rules = vec![rule];
        assert!(round_trip(&draft).contains("ENCODE wait AS MICROS CEIL"));
    }

    #[test]
    fn byte_text_encodings_retain_the_selected_kind() {
        for kind in [CodecFormatKind::WireJson, CodecFormatKind::WireAvro] {
            let mut draft = draft(kind);
            let wire = kind
                .wire_schema_kind()
                .assured("both schemaful formats name a wire schema");
            draft.select_wire_schema(&node(wire, "binary_wire"));
            draft.encoding_rules.push(EncodingRuleDraft {
                field: "payload".to_string(),
                encoding: CodecEncoding::Base64,
                ..EncodingRuleDraft::default()
            });
            assert!(round_trip(&draft).contains("ENCODE payload AS BASE64"));
        }
    }

    #[test]
    fn fixed_point_encoding_validates_and_round_trips_scale() {
        let mut draft = draft(CodecFormatKind::WireJson);
        draft.select_wire_schema(&node(ModelKind::WireJsonSchema, "meter_wire"));
        let mut rule = EncodingRuleDraft {
            field: "voltage".to_string(),
            ..EncodingRuleDraft::default()
        };
        rule.select_encoding(CodecEncoding::FixedPoint {
            scale: nervix_models::FixedPointScale::ZERO,
        });
        rule.set_fixed_point_scale("1".to_string());
        draft.encoding_rules.push(rule);
        assert!(round_trip(&draft).contains("ENCODE voltage AS FIXED POINT 1"));

        draft.encoding_rules[0].set_fixed_point_scale("77".to_string());
        assert_eq!(
            draft
                .build()
                .err()
                .map(|error| error.current_context().clone()),
            Some(CodecDraftError::FixedPointScale { entry: 1 })
        );
    }

    #[test]
    fn incomplete_directions_and_changed_references_are_rejected_locally() {
        let mut draft = draft(CodecFormatKind::JaqJson);
        assert_eq!(
            draft
                .build()
                .err()
                .map(|error| error.current_context().clone()),
            Some(CodecDraftError::DirectionRequired)
        );
        draft
            .transformations_mut()
            .verified("the selected format is jaq")
            .ingestion = Some("".to_string());
        assert_eq!(
            draft
                .build()
                .err()
                .map(|error| error.current_context().clone()),
            Some(CodecDraftError::ProgramRequired {
                direction: "ingestion"
            })
        );
        draft
            .transformations_mut()
            .verified("the selected format is jaq")
            .ingestion = Some(".".to_string());
        draft.invalidate_references();
        assert_eq!(
            draft
                .build()
                .err()
                .map(|error| error.current_context().clone()),
            Some(CodecDraftError::SchemaChanged)
        );
    }
}
