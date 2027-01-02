//! What a codec can carry, and whether a schema fits through it.
//!
//! Layer: decisions.
//!
//! - **Owns.** The wire schemas a domain declares, the decode and encode capabilities of each
//!   codec, and the field-by-field compatibility between a wire form and an internal schema.
//! - **Depends on.** The codec and wire-schema Models and the schema rules.
//! - **Must not know.** How a codec is instantiated at runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::fmt;

use ahash::{HashMap, HashMapExt};
use error_stack::Report;
use nervix_jaq::CompiledJaqProgram;
use nervix_models::{
    AvroType, CborType, CodecEncoding, CodecEncodingRule, CodecJaqTransformations, CodecName,
    CodecWireFormat, CreateCodec, CreateLookup, CreateRelay, CreateSchema, CreateWireSchema,
    DomainName, FieldName, IngestorInput, JsonType, LookupName, Model, ModelIndex, ModelKind,
    ModelName, ParseAsType, RelayName, ResolvedCodecWireFormat, WireSchemaField, WireSchemaLookup,
    WireSchemaName,
};

use crate::registry::{error::RegistryError, validation::schema::expect_schema_model};

/// The wire schemas of a domain's proposed configuration, as a codec's format looks them up.
///
/// The reference the format names is resolved against the store the whole configuration is
/// validated from, and the format decides which kind is read, so a codec never sees a wire schema
/// of another kind.
pub(in crate::registry) struct DomainModelWireSchemas<'a> {
    pub(in crate::registry) domain: &'a DomainName,
    pub(in crate::registry) identifier: &'a ModelName,
    pub(in crate::registry) models: &'a ModelIndex,
}

impl<'a> DomainModelWireSchemas<'a> {
    fn require<T>(
        &self,
        kind: ModelKind,
        referenced: &WireSchemaName,
        extract: impl Fn(&'a Model) -> Option<&'a CreateWireSchema<T>>,
    ) -> Result<&'a CreateWireSchema<T>, Report<RegistryError>> {
        self.models
            .narrowed(kind, referenced.clone(), extract)
            .ok_or_else(|| {
                Report::new(RegistryError::MissingReference {
                    domain: self.domain.as_str().to_string(),
                    identifier: self.identifier.as_str().to_string(),
                    expected_kind: kind.as_str(),
                    reference: referenced.as_str().to_string(),
                })
            })
    }
}

impl WireSchemaLookup for DomainModelWireSchemas<'_> {
    type Error = Report<RegistryError>;

    fn json_wire_schema(
        &self,
        name: &WireSchemaName,
    ) -> Result<nervix_models::WireSchemaRef<'_, nervix_models::JsonType>, Self::Error> {
        self.require(ModelKind::WireJsonSchema, name, |model| match model {
            Model::WireJsonSchema(schema) => Some(schema),
            _ => None,
        })
        .map(CreateWireSchema::definition)
    }

    fn cbor_wire_schema(
        &self,
        name: &WireSchemaName,
    ) -> Result<nervix_models::WireSchemaRef<'_, nervix_models::CborType>, Self::Error> {
        self.require(ModelKind::WireCborSchema, name, |model| match model {
            Model::WireCborSchema(schema) => Some(schema),
            _ => None,
        })
        .map(CreateWireSchema::definition)
    }

    fn avro_wire_schema(
        &self,
        name: &WireSchemaName,
    ) -> Result<nervix_models::WireSchemaRef<'_, nervix_models::AvroType>, Self::Error> {
        self.require(ModelKind::WireAvroSchema, name, |model| match model {
            Model::WireAvroSchema(schema) => Some(schema),
            _ => None,
        })
        .map(CreateWireSchema::definition)
    }
}

pub(in crate::registry) fn expect_codec_model<'a>(
    domain: &DomainName,
    identifier: &ModelName,
    models: &'a ModelIndex,
    referenced: impl Into<ModelName>,
) -> Result<&'a CreateCodec, Report<RegistryError>> {
    let referenced = referenced.into();
    models
        .configured::<CreateCodec>(referenced.clone())
        .ok_or_else(|| {
            Report::new(RegistryError::MissingReference {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                expected_kind: ModelKind::Codec.as_str(),
                reference: referenced.as_str().to_string(),
            })
        })
}

pub(in crate::registry) fn ensure_codec_supports_decoding(
    domain: &DomainName,
    identifier: &ModelName,
    codec: &CreateCodec,
) -> Result<(), Report<RegistryError>> {
    if codec.wire_format.supports_decoding() {
        return Ok(());
    }

    Err(Report::new(RegistryError::InvalidModel {
        domain: domain.as_str().to_string(),
        identifier: identifier.as_str().to_string(),
        reason: format!(
            "codec '{}' cannot be used for decoding because it does not declare an ON INGESTION \
             transformation",
            codec.name.as_str()
        ),
    }))
}

pub(in crate::registry) fn ensure_codec_supports_encoding(
    domain: &DomainName,
    identifier: &ModelName,
    codec: &CreateCodec,
    schema: &CreateSchema,
) -> Result<(), Report<RegistryError>> {
    if !codec.wire_format.supports_encoding() {
        return Err(Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!(
                "codec '{}' cannot be used for encoding because it does not declare an ON \
                 EMITTING transformation",
                codec.name.as_str()
            ),
        }));
    }

    if let CodecWireFormat::Syslog = codec.wire_format {
        let missing = ["facility", "severity", "message"]
            .into_iter()
            .filter(|required| {
                !schema
                    .fields
                    .iter()
                    .any(|field| field.name.as_str() == *required)
            })
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            return Err(Report::new(RegistryError::InvalidModel {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: format!(
                    "SYSLOG codec '{}' cannot be used for encoding because schema '{}' is missing \
                     required field{} {}",
                    codec.name.as_str(),
                    schema.name.as_str(),
                    if missing.len() == 1 { "" } else { "s" },
                    missing.join(", "),
                ),
            }));
        }
    }

    Ok(())
}

pub(in crate::registry) fn schema_for_codec_model<'a>(
    domain: &DomainName,
    identifier: &ModelName,
    models: &'a ModelIndex,
    codec_id: &CodecName,
) -> Result<&'a CreateSchema, Report<RegistryError>> {
    let codec = expect_codec_model(domain, identifier, models, codec_id)?;
    expect_schema_model(domain, identifier, models, &codec.schema)
}

/// The input schema of an ingestor: what its codec decodes a transport's payloads into, or the
/// schema a client ingestor's batches carry. Filters, routes and timestamps read this schema.
pub(in crate::registry) fn ingestor_input_schema<'a>(
    domain: &DomainName,
    identifier: &ModelName,
    models: &'a ModelIndex,
    input: &IngestorInput,
) -> Result<&'a CreateSchema, Report<RegistryError>> {
    match input {
        IngestorInput::Transport(input) => {
            schema_for_codec_model(domain, identifier, models, &input.codec)
        }
        IngestorInput::Client(source) => {
            expect_schema_model(domain, identifier, models, &source.schema)
        }
    }
}

pub(in crate::registry) fn schema_for_ack_model<'a>(
    domain: &DomainName,
    identifier: &ModelName,
    models: &'a ModelIndex,
    relay_id: &RelayName,
) -> Result<&'a CreateSchema, Report<RegistryError>> {
    let Some(relay) = models.configured::<CreateRelay>(relay_id.clone()) else {
        return Err(Report::new(RegistryError::MissingReference {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            expected_kind: ModelKind::Relay.as_str(),
            reference: relay_id.as_str().to_string(),
        }));
    };

    expect_schema_model(domain, identifier, models, &relay.schema)
}

pub(in crate::registry) fn schema_for_lookup_model<'a>(
    domain: &DomainName,
    identifier: &ModelName,
    models: &'a ModelIndex,
    lookup_id: &LookupName,
) -> Result<&'a CreateSchema, Report<RegistryError>> {
    let Some(lookup) = models.configured::<CreateLookup>(lookup_id.clone()) else {
        return Err(Report::new(RegistryError::MissingReference {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            expected_kind: ModelKind::Lookup.as_str(),
            reference: lookup_id.as_str().to_string(),
        }));
    };

    schema_for_codec_model(domain, identifier, models, &lookup.decode_using_codec)
}

pub(in crate::registry) fn ensure_codec_schema_compatibility(
    domain: &DomainName,
    identifier: &ModelName,
    wire_format: ResolvedCodecWireFormat<'_>,
    schema: &CreateSchema,
    encoding_rules: &[CodecEncodingRule],
) -> Result<(), Report<RegistryError>> {
    if matches!(wire_format, ResolvedCodecWireFormat::Syslog) {
        ensure_codec_carries_no_decimal(domain, identifier, schema)?;
    }
    let field_encodings = if let ResolvedCodecWireFormat::Syslog = wire_format {
        if !encoding_rules.is_empty() {
            return Err(Report::new(RegistryError::InvalidModel {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: "SYSLOG codecs do not support ENCODE field rules".to_string(),
            }));
        }
        HashMap::new()
    } else {
        ensure_supported_codec_encoding_rules(domain, identifier, schema, encoding_rules)?
    };
    match wire_format {
        ResolvedCodecWireFormat::Syslog => ensure_syslog_field_contract(domain, identifier, schema),
        ResolvedCodecWireFormat::Json(json) => ensure_wire_field_set_matches(
            domain,
            identifier,
            json.fields,
            schema,
            "json",
            &field_encodings,
        ),
        ResolvedCodecWireFormat::Cbor(cbor) => ensure_wire_field_set_matches(
            domain,
            identifier,
            cbor.fields,
            schema,
            "cbor",
            &field_encodings,
        ),
        ResolvedCodecWireFormat::Avro(avro) => ensure_wire_field_set_matches(
            domain,
            identifier,
            avro.fields,
            schema,
            "avro",
            &field_encodings,
        ),
        ResolvedCodecWireFormat::JaqNative {
            transformations, ..
        } => {
            if !transformations.has_any() {
                Err(Report::new(RegistryError::InvalidModel {
                    domain: domain.as_str().to_string(),
                    identifier: identifier.as_str().to_string(),
                    reason: "JAQ-native codec must declare a JAQ transformation".to_string(),
                }))
            } else {
                ensure_codec_jaq_programs(domain, identifier, transformations)
            }
        }
        ResolvedCodecWireFormat::Protobuf(config) => {
            if !config.transformations.has_any() {
                Err(Report::new(RegistryError::InvalidModel {
                    domain: domain.as_str().to_string(),
                    identifier: identifier.as_str().to_string(),
                    reason: "protobuf codec must declare a JAQ transformation".to_string(),
                }))
            } else {
                ensure_codec_jaq_programs(domain, identifier, &config.transformations)
            }
        }
    }
}

/// Refuses the first scalar or list `DECIMAL` field on the fixed Syslog format.
fn ensure_codec_carries_no_decimal(
    domain: &DomainName,
    identifier: &ModelName,
    schema: &CreateSchema,
) -> Result<(), Report<RegistryError>> {
    for field in &schema.fields {
        if field.ty.holds_decimal() {
            return Err(Report::new(RegistryError::CodecDecimalField {
                domain: domain.clone(),
                codec: identifier.clone(),
                field: field.name.clone(),
            }));
        }
    }
    Ok(())
}

fn ensure_codec_jaq_programs(
    domain: &DomainName,
    identifier: &ModelName,
    transformations: &CodecJaqTransformations,
) -> Result<(), Report<RegistryError>> {
    for (direction, program) in [
        ("ingestion", transformations.on_ingestion.as_deref()),
        ("emitting", transformations.on_emitting.as_deref()),
        (
            "emitting batch",
            transformations.on_emitting_batch.as_deref(),
        ),
    ] {
        if let Some(program) = program {
            CompiledJaqProgram::compile(program).map_err(|error| {
                error.change_context(RegistryError::InvalidCodecJaq {
                    domain: domain.clone(),
                    codec: identifier.clone(),
                    direction,
                })
            })?;
        }
    }
    Ok(())
}

fn ensure_syslog_field_contract(
    domain: &DomainName,
    identifier: &ModelName,
    schema: &CreateSchema,
) -> Result<(), Report<RegistryError>> {
    for field in &schema.fields {
        let expected = match field.name.as_str() {
            "facility" | "severity" => Some((ParseAsType::U8, false)),
            "timestamp" => Some((ParseAsType::Datetime, true)),
            "hostname" | "app_name" | "proc_id" | "msg_id" | "structured_data" => {
                Some((ParseAsType::String, true))
            }
            "message" => Some((ParseAsType::String, false)),
            _ => None,
        };
        let Some((expected_type, expected_optional)) = expected else {
            return Err(Report::new(RegistryError::IncompatibleSchema {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: format!(
                    "SYSLOG schema field '{}' is outside the fixed field contract",
                    field.name.as_str()
                ),
            }));
        };
        if field.ty != expected_type || field.optional != expected_optional {
            return Err(Report::new(RegistryError::IncompatibleSchema {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: format!(
                    "SYSLOG field '{}' must be {}{}, found {}{}",
                    field.name.as_str(),
                    expected_type,
                    if expected_optional { " OPTIONAL" } else { "" },
                    field.ty,
                    if field.optional { " OPTIONAL" } else { "" },
                ),
            }));
        }
    }
    Ok(())
}

fn ensure_supported_codec_encoding_rules(
    domain: &DomainName,
    identifier: &ModelName,
    schema: &CreateSchema,
    encoding_rules: &[CodecEncodingRule],
) -> Result<HashMap<FieldName, CodecEncoding>, Report<RegistryError>> {
    let mut field_encodings = HashMap::new();
    for rule in encoding_rules {
        let Some(schema_field) = schema
            .fields
            .iter()
            .find(|schema_field| schema_field.name == rule.field)
        else {
            return Err(Report::new(RegistryError::InvalidModel {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: format!(
                    "codec encoding rule references unknown schema field '{}'",
                    rule.field.as_str()
                ),
            }));
        };

        // A rule on a list field governs its innermost scalar elements.
        if !rule
            .encoding
            .matches_internal_type(schema_field.ty.innermost_element())
        {
            let expected = rule.encoding.expected_internal_type_name();
            return Err(Report::new(RegistryError::InvalidModel {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: format!(
                    "codec encoding rule field '{}' must be {expected} or a list of {expected} \
                     elements, found {}",
                    rule.field.as_str(),
                    schema_field.ty
                ),
            }));
        }

        if field_encodings
            .insert(rule.field.clone(), rule.encoding)
            .is_some()
        {
            return Err(Report::new(RegistryError::InvalidModel {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: format!(
                    "duplicate codec encoding rule for field '{}'",
                    rule.field.as_str()
                ),
            }));
        }
    }
    Ok(field_encodings)
}

/// Why one wire field cannot carry an internal field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WireBindingRefusal {
    /// The wire type holds another kind of value than the internal type.
    Type,
    /// The JSON field requires a number, or an array with decimal elements.
    JsonDecimal(JsonType),
    /// The AVRO arrays nest to another depth than the internal `ARRAY` and `VEC` levels.
    Depth { wire: usize, internal: usize },
    /// The innermost internal values travel in the wire type only under one of these rules, none
    /// of which the codec declares for the field.
    EncodingRequired(RequiredEncoding),
    /// The codec declares this text rule for bytes the wire type carries natively.
    EncodingRefused(CodecEncoding),
}

impl WireBindingRefusal {
    /// The refusal as the reason of an incompatible schema relationship, naming the field and
    /// both types.
    fn reason(
        self,
        wire_kind: &str,
        field: &FieldName,
        wire: &dyn fmt::Display,
        internal: &ParseAsType,
    ) -> String {
        let field = field.as_str();
        match self {
            Self::Type => {
                format!(
                    "{wire_kind} field '{field}' type mismatch: wire {wire}, internal {internal}"
                )
            }
            Self::JsonDecimal(expected) => {
                format!("json field '{field}' needs wire {expected} for its {internal}")
            }
            Self::Depth {
                wire: wire_depth,
                internal: internal_depth,
            } => {
                let levels = if wire_depth == 1 { "level" } else { "levels" };
                format!(
                    "{wire_kind} field '{field}' array depth mismatch: wire {wire} has \
                     {wire_depth} array {levels}, internal {internal} has {internal_depth}"
                )
            }
            Self::EncodingRequired(required) => {
                let values = if internal.list_depth() == 0 {
                    "value"
                } else {
                    "elements"
                };
                format!(
                    "{wire_kind} field '{field}' needs ENCODE {field} AS {required} for its {} \
                     {values}",
                    internal.innermost_element()
                )
            }
            Self::EncodingRefused(encoding) => format!(
                "{wire_kind} field '{field}' carries {} natively, so ENCODE {field} AS {} does \
                 not apply",
                internal.innermost_element(),
                encoding.as_ref()
            ),
        }
    }
}

/// The internal types one format's wire type carries, and under which codec rule.
trait WireTypeBinding: fmt::Display {
    /// Why this wire type cannot carry an internal value of type `ty` whose field declares
    /// `encoding`, or `None` when it carries it exactly.
    fn refusal(
        &self,
        ty: &ParseAsType,
        encoding: Option<CodecEncoding>,
    ) -> Option<WireBindingRefusal>;
}

/// JSON's `array` is bare: an element is written as a scalar field of its type would be.
impl WireTypeBinding for JsonType {
    fn refusal(
        &self,
        ty: &ParseAsType,
        encoding: Option<CodecEncoding>,
    ) -> Option<WireBindingRefusal> {
        if ty.holds_decimal() {
            if ty.list_depth() > 0 {
                return match self {
                    Self::Array => match encoding {
                        None | Some(CodecEncoding::FixedPoint { .. }) => None,
                        Some(_) => Some(WireBindingRefusal::EncodingRequired(
                            RequiredEncoding::FixedPoint,
                        )),
                    },
                    _ => Some(WireBindingRefusal::JsonDecimal(Self::Array)),
                };
            }
            return match self {
                Self::Number => encoding.map(WireBindingRefusal::EncodingRefused),
                Self::Integer => required_encoding(encoding, RequiredEncoding::FixedPoint),
                _ => Some(WireBindingRefusal::JsonDecimal(Self::Number)),
            };
        }
        match self {
            Self::String => text_refusal(ty, encoding),
            Self::Number => number_refusal(ty, encoding, ty_is_float(ty)),
            Self::Integer => number_refusal(ty, encoding, ty_is_integer(ty)),
            Self::Boolean => refused_unless(*ty == ParseAsType::Bool),
            Self::Array => {
                if ty.list_depth() == 0 {
                    return Some(WireBindingRefusal::Type);
                }
                match ty.innermost_element() {
                    ParseAsType::Datetime => {
                        required_encoding(encoding, RequiredEncoding::Rule(CodecEncoding::Rfc3339))
                    }
                    ParseAsType::Bytes => {
                        required_encoding(encoding, RequiredEncoding::Rule(CodecEncoding::Base64))
                    }
                    ParseAsType::Duration => {
                        required_encoding(encoding, RequiredEncoding::AnyDuration)
                    }
                    _ => None,
                }
            }
        }
    }
}

/// CBOR's `array` is bare: an element is written as a scalar field of its type would be, bytes as
/// native byte strings.
impl WireTypeBinding for CborType {
    fn refusal(
        &self,
        ty: &ParseAsType,
        encoding: Option<CodecEncoding>,
    ) -> Option<WireBindingRefusal> {
        match self {
            Self::Text => match ty {
                ParseAsType::String => None,
                ParseAsType::Datetime => {
                    required_encoding(encoding, RequiredEncoding::Rule(CodecEncoding::Rfc3339))
                }
                ParseAsType::Duration => {
                    required_encoding(encoding, RequiredEncoding::Rule(CodecEncoding::Iso8601))
                }
                _ => Some(WireBindingRefusal::Type),
            },
            Self::Bytes => native_bytes_refusal(ty, encoding),
            Self::Float => number_refusal(ty, encoding, ty_is_float(ty)),
            Self::Integer => {
                if matches!(ty, ParseAsType::Decimal(_)) {
                    return required_encoding(encoding, RequiredEncoding::FixedPoint);
                }
                number_refusal(ty, encoding, ty_is_integer(ty))
            }
            Self::Boolean => refused_unless(*ty == ParseAsType::Bool),
            Self::Decimal => match (ty, encoding) {
                (ParseAsType::Decimal(_), None) => None,
                (ParseAsType::Decimal(_), Some(encoding)) => {
                    Some(WireBindingRefusal::EncodingRefused(encoding))
                }
                _ => Some(WireBindingRefusal::Type),
            },
            Self::Array => {
                if ty.list_depth() == 0 {
                    return Some(WireBindingRefusal::Type);
                }
                match ty.innermost_element() {
                    ParseAsType::Datetime => {
                        required_encoding(encoding, RequiredEncoding::Rule(CodecEncoding::Rfc3339))
                    }
                    element @ ParseAsType::Bytes => native_bytes_refusal(element, encoding),
                    ParseAsType::Duration => {
                        required_encoding(encoding, RequiredEncoding::AnyDuration)
                    }
                    ParseAsType::Decimal(_) => match encoding {
                        Some(CodecEncoding::FixedPoint { .. }) => None,
                        _ => Some(WireBindingRefusal::Type),
                    },
                    _ => None,
                }
            }
        }
    }
}

/// An AVRO array names its item type, so it binds a list nested exactly as deep whose innermost
/// element its innermost item binds as a field of that type would.
impl WireTypeBinding for AvroType {
    fn refusal(
        &self,
        ty: &ParseAsType,
        encoding: Option<CodecEncoding>,
    ) -> Option<WireBindingRefusal> {
        let wire = self.array_depth();
        let internal = ty.list_depth();
        if wire != internal && wire > 0 && internal > 0 {
            return Some(WireBindingRefusal::Depth { wire, internal });
        }
        avro_item_refusal(self, ty, encoding)
    }
}

/// Binds an AVRO type to an internal type one level at a time: an array binds a list whose
/// elements its items bind, and a primitive type binds the scalar it names.
fn avro_item_refusal(
    wire: &AvroType,
    ty: &ParseAsType,
    encoding: Option<CodecEncoding>,
) -> Option<WireBindingRefusal> {
    match (wire, ty) {
        (
            AvroType::Array(item),
            ParseAsType::Array { element, .. } | ParseAsType::Vec { element },
        ) => avro_item_refusal(item, element, encoding),
        (AvroType::Boolean, ParseAsType::Bool)
        | (AvroType::Int, ParseAsType::I32)
        | (AvroType::Long, ParseAsType::I64)
        | (AvroType::Float, ParseAsType::F32)
        | (AvroType::Double, ParseAsType::F64) => None,
        (AvroType::Decimal(wire), ParseAsType::Decimal(internal)) if wire == internal => {
            encoding.map(WireBindingRefusal::EncodingRefused)
        }
        (AvroType::Int | AvroType::Long, ParseAsType::Decimal(_)) => {
            required_encoding(encoding, RequiredEncoding::FixedPoint)
        }
        // A DURATION counts 64 bits of nanoseconds, so of AVRO's numbers only the 64-bit `long`
        // and `double` carry one; `int` and `float` would narrow it.
        (AvroType::Long | AvroType::Double, ParseAsType::Duration) => {
            required_encoding(encoding, RequiredEncoding::DurationCount)
        }
        (AvroType::String, element) => text_refusal(element, encoding),
        (AvroType::Bytes, element) => native_bytes_refusal(element, encoding),
        _ => Some(WireBindingRefusal::Type),
    }
}

/// A text wire type carries `STRING` as it is, `DATETIME` under `RFC3339`, `BYTES` under `BASE64`
/// and `DURATION` under `ISO8601`.
fn text_refusal(ty: &ParseAsType, encoding: Option<CodecEncoding>) -> Option<WireBindingRefusal> {
    match ty {
        ParseAsType::String => None,
        ParseAsType::Datetime => {
            required_encoding(encoding, RequiredEncoding::Rule(CodecEncoding::Rfc3339))
        }
        ParseAsType::Bytes => {
            required_encoding(encoding, RequiredEncoding::Rule(CodecEncoding::Base64))
        }
        ParseAsType::Duration => {
            required_encoding(encoding, RequiredEncoding::Rule(CodecEncoding::Iso8601))
        }
        _ => Some(WireBindingRefusal::Type),
    }
}

/// A number wire type carries the numbers it binds as they are, and a `DURATION` as a number of
/// a unit under `NANOS`, `MICROS`, `MILLIS` or `SECONDS`.
fn number_refusal(
    ty: &ParseAsType,
    encoding: Option<CodecEncoding>,
    binds: bool,
) -> Option<WireBindingRefusal> {
    if *ty == ParseAsType::Duration {
        return required_encoding(encoding, RequiredEncoding::DurationCount);
    }
    refused_unless(binds)
}

/// A native byte type carries `BYTES` as its own octets, under no text rule.
fn native_bytes_refusal(
    ty: &ParseAsType,
    encoding: Option<CodecEncoding>,
) -> Option<WireBindingRefusal> {
    match (ty, encoding) {
        (ParseAsType::Bytes, None) => None,
        (ParseAsType::Bytes, Some(encoding)) => Some(WireBindingRefusal::EncodingRefused(encoding)),
        _ => Some(WireBindingRefusal::Type),
    }
}

/// The rules under which a wire type carries the innermost values of a field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RequiredEncoding {
    /// Exactly this rule, which takes no rounding word.
    Rule(CodecEncoding),
    /// A number of a unit: `NANOS`, `MICROS`, `MILLIS` or `SECONDS`, with any rounding word.
    DurationCount,
    /// Any duration rule, for the elements of an array that declares no item type.
    AnyDuration,
    /// `FIXED POINT <scale>`, for an integer wire type carrying an exact `DECIMAL`.
    FixedPoint,
}

impl RequiredEncoding {
    fn admits(self, declared: CodecEncoding) -> bool {
        match self {
            Self::Rule(rule) => declared == rule,
            Self::DurationCount => declared.counts_units(),
            Self::AnyDuration => declared.is_duration(),
            Self::FixedPoint => declared.takes_fixed_point_scale(),
        }
    }
}

impl fmt::Display for RequiredEncoding {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rule(rule) => write!(formatter, "{rule}"),
            Self::DurationCount => formatter.write_str("NANOS, MICROS, MILLIS or SECONDS"),
            Self::AnyDuration => formatter.write_str("ISO8601, NANOS, MICROS, MILLIS or SECONDS"),
            Self::FixedPoint => formatter.write_str("FIXED POINT <scale>"),
        }
    }
}

fn required_encoding(
    declared: Option<CodecEncoding>,
    required: RequiredEncoding,
) -> Option<WireBindingRefusal> {
    match declared {
        Some(declared) if required.admits(declared) => None,
        Some(_) | None => Some(WireBindingRefusal::EncodingRequired(required)),
    }
}

fn refused_unless(binds: bool) -> Option<WireBindingRefusal> {
    if binds {
        None
    } else {
        Some(WireBindingRefusal::Type)
    }
}

fn ensure_wire_field_set_matches<T: WireTypeBinding>(
    domain: &DomainName,
    identifier: &ModelName,
    wire_fields: &[WireSchemaField<T>],
    schema: &CreateSchema,
    wire_kind: &str,
    field_encodings: &HashMap<FieldName, CodecEncoding>,
) -> Result<(), Report<RegistryError>> {
    let mut wire_fields_by_name = HashMap::with_capacity(wire_fields.len());
    for wire_field in wire_fields {
        wire_fields_by_name
            .entry(&wire_field.name)
            .or_insert(wire_field);
    }
    for schema_field in &schema.fields {
        let Some(wire_field) = wire_fields_by_name.get(&schema_field.name) else {
            return Err(Report::new(RegistryError::IncompatibleSchema {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: format!(
                    "{wire_kind} wire schema is missing field '{}'",
                    schema_field.name.as_str()
                ),
            }));
        };

        let encoding = field_encodings.get(&schema_field.name).copied();
        if let Some(refusal) = wire_field.ty.refusal(&schema_field.ty, encoding) {
            return Err(Report::new(RegistryError::IncompatibleSchema {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: refusal.reason(
                    wire_kind,
                    &schema_field.name,
                    &wire_field.ty,
                    &schema_field.ty,
                ),
            }));
        }
        if wire_field.optional != schema_field.optional {
            return Err(Report::new(RegistryError::IncompatibleSchema {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: format!(
                    "{wire_kind} field '{}' optionality mismatch: wire {}, internal {}",
                    schema_field.name.as_str(),
                    wire_field.optional,
                    schema_field.optional
                ),
            }));
        }
    }

    if wire_fields.len() != schema.fields.len() {
        return Err(Report::new(RegistryError::IncompatibleSchema {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!(
                "{wire_kind} wire schema field set must exactly match internal schema '{}'",
                schema.name.as_str()
            ),
        }));
    }

    Ok(())
}

fn ty_is_float(ty: &ParseAsType) -> bool {
    matches!(ty, ParseAsType::F32 | ParseAsType::F64)
}

fn ty_is_integer(ty: &ParseAsType) -> bool {
    matches!(
        ty,
        ParseAsType::U8
            | ParseAsType::I8
            | ParseAsType::U16
            | ParseAsType::I16
            | ParseAsType::U32
            | ParseAsType::I32
            | ParseAsType::U64
            | ParseAsType::I64
    )
}

#[cfg(test)]
mod tests {

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        DurationRounding, EmitterEntity, SchemaField, SchemaName, SyslogCollectorEmitter,
        SyslogEmitter, WireSchemaField,
    };
    use rstest::rstest;

    use super::*;
    use crate::registry::{
        test_fixtures::{
            avro_codec, avro_wire_schema_with_type, client_model, codec, emitter, ingestor,
            jaq_native_codec, json_wire_schema_with_type, named, protobuf_codec, relay,
            rfc3339_json_codec_for_field, schema, syslog_client, syslog_codec, wire_schema,
        },
        view::Registry,
    };
    #[derive(Debug)]
    enum CodecTypeCase {
        Json {
            internal: ParseAsType,
            wire: JsonType,
            rfc3339_field: Option<&'static str>,
        },
        Avro {
            internal: ParseAsType,
            wire: nervix_models::AvroType,
        },
    }

    impl CodecTypeCase {
        fn models(self) -> Vec<Model> {
            let internal = match &self {
                Self::Json { internal, .. } | Self::Avro { internal, .. } => internal.clone(),
            };
            let schema = Model::Schema(CreateSchema {
                labels: Default::default(),
                name: named("event_schema"),
                fields: vec![SchemaField {
                    name: named("value"),
                    ty: internal,
                    optional: false,
                    sensitive: false,
                }],
            });

            match self {
                Self::Json {
                    wire,
                    rfc3339_field,
                    ..
                } => {
                    let codec = if let Some(field) = rfc3339_field {
                        rfc3339_json_codec_for_field(
                            "event_codec",
                            "event_wire",
                            "event_schema",
                            field,
                        )
                    } else {
                        codec("event_codec", "event_schema")
                    };
                    vec![
                        schema,
                        json_wire_schema_with_type("event_wire", wire),
                        codec,
                    ]
                }
                Self::Avro { wire, .. } => vec![
                    schema,
                    avro_wire_schema_with_type("event_wire", wire),
                    avro_codec("event_codec", "event_wire", "event_schema"),
                ],
            }
        }
    }

    #[test]
    fn codec_jaq_syntax_is_checked_before_model_commit_for_every_direction() {
        let domain = DomainName::parse("example").assured("example is a valid domain");
        let identifier =
            ModelName::parse("event_codec").assured("event_codec is a valid model name");
        let schema = CreateSchema {
            labels: Default::default(),
            name: named("event_schema"),
            fields: Vec::new(),
        };
        for (direction, transformations) in [
            (
                "ingestion",
                CodecJaqTransformations {
                    on_ingestion: Some("[".to_string()),
                    ..CodecJaqTransformations::default()
                },
            ),
            (
                "emitting",
                CodecJaqTransformations {
                    on_emitting: Some("[".to_string()),
                    ..CodecJaqTransformations::default()
                },
            ),
            (
                "emitting batch",
                CodecJaqTransformations {
                    on_emitting: Some(".".to_string()),
                    on_emitting_batch: Some("[".to_string()),
                    ..CodecJaqTransformations::default()
                },
            ),
        ] {
            let error = ensure_codec_schema_compatibility(
                &domain,
                &identifier,
                ResolvedCodecWireFormat::JaqNative {
                    format: nervix_models::CodecJaqFormat::Json,
                    transformations: &transformations,
                },
                &schema,
                &[],
            )
            .err()
            .verified("the malformed jaq program is rejected");
            assert!(
                matches!(error.current_context(), RegistryError::InvalidCodecJaq { direction: actual, .. } if *actual == direction)
            );
        }
    }

    #[test]
    fn a_jaq_codec_takes_a_duration_and_the_syslog_contract_refuses_one() {
        let domain = DomainName::parse("example").assured("example is a valid domain");
        let identifier =
            ModelName::parse("timed_codec").assured("timed_codec is a valid model name");
        let transformations = CodecJaqTransformations {
            on_ingestion: Some(".".to_string()),
            ..CodecJaqTransformations::default()
        };
        for ty in [
            ParseAsType::Duration,
            ParseAsType::Vec {
                element: Box::new(ParseAsType::Duration),
            },
        ] {
            let schema = CreateSchema {
                labels: Default::default(),
                name: named("timed"),
                fields: vec![
                    SchemaField {
                        name: named("id"),
                        ty: ParseAsType::String,
                        optional: false,
                        sensitive: false,
                    },
                    SchemaField {
                        name: named("wait"),
                        ty: ty.clone(),
                        optional: false,
                        sensitive: false,
                    },
                ],
            };
            // A JAQ program sees the duration as ISO 8601 text in the row's JSON view, so the
            // codec needs no rule; a rule it declares is checked against its field all the same.
            let jaq = ResolvedCodecWireFormat::JaqNative {
                format: nervix_models::CodecJaqFormat::Json,
                transformations: &transformations,
            };
            ensure_codec_schema_compatibility(&domain, &identifier, jaq, &schema, &[])
                .assured("a JAQ codec carries a DURATION in its JSON view");
            let rule = CodecEncodingRule {
                field: named("wait"),
                encoding: CodecEncoding::Seconds {
                    rounding: Some(DurationRounding::Round),
                },
            };
            let jaq = ResolvedCodecWireFormat::JaqNative {
                format: nervix_models::CodecJaqFormat::Json,
                transformations: &transformations,
            };
            ensure_codec_schema_compatibility(&domain, &identifier, jaq, &schema, &[rule])
                .assured("a duration rule fits a DURATION field");

            let error = ensure_codec_schema_compatibility(
                &domain,
                &identifier,
                ResolvedCodecWireFormat::Syslog,
                &schema,
                &[],
            )
            .err()
            .verified("SYSLOG's fixed contract holds no DURATION");
            assert!(
                matches!(
                    error.current_context(),
                    RegistryError::IncompatibleSchema { .. }
                ),
                "{ty}: {error:?}"
            );
        }
    }

    #[derive(Debug)]
    enum CodecTypeExpectation {
        Accepted,
        IncompatibleSchema,
        InvalidModel,
    }

    #[test]
    fn ingestor_rejects_codec_without_decode_capability() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        let error = registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    jaq_native_codec("event_codec", "event_schema", None, Some("{payload: .}")),
                    client_model("kafka_main"),
                    relay("notifications", "event_schema"),
                    ingestor("ing", "notifications", "event_codec", "kafka_main"),
                ],
            )
            .expect_err("ingestor must reject encode-only codec");

        assert!(
            format!("{error:#}").contains(
                "codec 'event_codec' cannot be used for decoding because it does not declare an \
                 ON INGESTION transformation"
            ),
            "unexpected error: {error:#}"
        );
    }

    #[test]
    fn emitter_rejects_codec_without_encode_capability() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        let error = registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    jaq_native_codec("event_codec", "event_schema", Some("."), None),
                    client_model("broker_out"),
                    relay("notifications", "event_schema"),
                    emitter("emit", "notifications", "event_codec", "broker_out"),
                ],
            )
            .expect_err("emitter must reject decode-only codec");

        assert!(
            format!("{error:#}").contains(
                "codec 'event_codec' cannot be used for encoding because it does not declare an \
                 ON EMITTING transformation"
            ),
            "unexpected error: {error:#}"
        );
    }

    #[test]
    fn apply_batch_rejects_incompatible_codec_schema() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        let err = registry
            .apply_batch(
                &domain,
                vec![
                    Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: SchemaName::parse("event_schema").expect("valid identifier"),
                        fields: vec![SchemaField {
                            name: FieldName::parse("value").expect("valid identifier"),
                            ty: nervix_models::ParseAsType::U32,
                            optional: false,
                            sensitive: false,
                        }],
                    }),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                ],
            )
            .expect_err("incompatible codec schema should fail");

        assert!(matches!(
            err.current_context(),
            RegistryError::IncompatibleSchema { .. }
        ));
    }

    #[test]
    fn syslog_codec_accepts_an_exact_subset_of_its_field_contract() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: named("syslog_event"),
                        fields: vec![
                            SchemaField {
                                name: named("facility"),
                                ty: ParseAsType::U8,
                                optional: false,
                                sensitive: false,
                            },
                            SchemaField {
                                name: named("timestamp"),
                                ty: ParseAsType::Datetime,
                                optional: true,
                                sensitive: true,
                            },
                            SchemaField {
                                name: named("message"),
                                ty: ParseAsType::String,
                                optional: false,
                                sensitive: false,
                            },
                        ],
                    }),
                    syslog_codec("syslog_codec", "syslog_event"),
                ],
            )
            .expect("an exact SYSLOG field subset should be accepted");
    }

    #[test]
    fn syslog_codec_rejects_fields_outside_or_mismatching_its_contract() {
        for (field, expected_reason) in [
            (
                SchemaField {
                    name: named("facility"),
                    ty: ParseAsType::U16,
                    optional: false,
                    sensitive: false,
                },
                "SYSLOG field 'facility' must be U8",
            ),
            (
                SchemaField {
                    name: named("hostname"),
                    ty: ParseAsType::String,
                    optional: false,
                    sensitive: false,
                },
                "SYSLOG field 'hostname' must be STRING OPTIONAL",
            ),
            (
                SchemaField {
                    name: named("payload"),
                    ty: ParseAsType::String,
                    optional: false,
                    sensitive: false,
                },
                "SYSLOG schema field 'payload' is outside the fixed field contract",
            ),
        ] {
            let registry = Registry::new();
            let domain = DomainName::parse("default").expect("valid domain");
            let error = registry
                .apply_batch(
                    &domain,
                    vec![
                        Model::Schema(CreateSchema {
                            labels: Default::default(),
                            name: named("syslog_event"),
                            fields: vec![field],
                        }),
                        syslog_codec("syslog_codec", "syslog_event"),
                    ],
                )
                .expect_err("invalid SYSLOG schema field must be rejected");
            assert!(
                format!("{error:#}").contains(expected_reason),
                "unexpected error: {error:#}"
            );
        }
    }

    #[test]
    fn syslog_emitter_requires_priority_and_message_fields() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");
        let Model::Emitter(mut emitter) = emitter("emit", "events", "syslog_codec", "syslog_out")
        else {
            unreachable!("emitter helper must build an emitter")
        };
        emitter.connector = Box::new(EmitterEntity::Syslog(SyslogEmitter::Collector(
            SyslogCollectorEmitter {
                mode: nervix_models::SyslogCollectorPublishingMode::NoAck {
                    retry_policy: nervix_models::EmitterRetryPolicy {
                        pacing: nervix_models::RetryPolicy {
                            backoff: "250ms".to_string(),
                            max_backoff: "30s".to_string(),
                        },
                        give_up_after: None,
                        lost_in_flight: None,
                    },
                },
                client: named("syslog_out"),
            },
        )));

        let error = registry
            .apply_batch(
                &domain,
                vec![
                    Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: named("syslog_event"),
                        fields: vec![SchemaField {
                            name: named("message"),
                            ty: ParseAsType::String,
                            optional: false,
                            sensitive: false,
                        }],
                    }),
                    syslog_codec("syslog_codec", "syslog_event"),
                    syslog_client("syslog_out"),
                    relay("events", "syslog_event"),
                    Model::Emitter(emitter),
                ],
            )
            .expect_err("SYSLOG emitter codec must declare facility and severity");
        let rendered = format!("{error:#}");
        assert!(
            rendered.contains("missing required fields facility, severity"),
            "{rendered}"
        );
    }

    /// One wire field type of any declared format.
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum WireCase {
        Json(JsonType),
        Cbor(CborType),
        Avro(AvroType),
    }

    #[derive(Debug)]
    struct CodecBindingCase {
        wire: WireCase,
        internal: ParseAsType,
        rules: Vec<CodecEncodingRule>,
    }

    impl CodecBindingCase {
        /// A field `value` of `internal` type, bound by `wire`, whose codec declares `encoding`.
        fn new(wire: WireCase, internal: ParseAsType, encoding: Option<CodecEncoding>) -> Self {
            let rules = encoding
                .into_iter()
                .map(|encoding| CodecEncodingRule {
                    field: named("value"),
                    encoding,
                })
                .collect();
            Self {
                wire,
                internal,
                rules,
            }
        }

        fn validate(&self) -> Result<(), Report<RegistryError>> {
            let schema = CreateSchema {
                labels: Default::default(),
                name: named("binary_schema"),
                fields: vec![SchemaField {
                    name: named("value"),
                    ty: self.internal.clone(),
                    optional: false,
                    sensitive: false,
                }],
            };
            let domain = named("example");
            let identifier = named("binary_codec");
            macro_rules! validate_binding {
                ($format:ident, $ty:expr) => {
                    ensure_codec_schema_compatibility(
                        &domain,
                        &identifier,
                        ResolvedCodecWireFormat::$format(
                            (&CreateWireSchema {
                                labels: Default::default(),
                                name: named("binary_wire"),
                                strictness: Default::default(),
                                fields: vec![WireSchemaField {
                                    name: named("value"),
                                    ty: $ty,
                                    optional: false,
                                }],
                            })
                                .into(),
                        ),
                        &schema,
                        &self.rules,
                    )
                };
            }
            match &self.wire {
                WireCase::Json(ty) => validate_binding!(Json, *ty),
                WireCase::Cbor(ty) => validate_binding!(Cbor, *ty),
                WireCase::Avro(ty) => validate_binding!(Avro, ty.clone()),
            }
        }
    }

    #[test]
    fn validates_every_json_cbor_and_avro_field_binding() {
        struct BindingRow {
            wire: WireCase,
            types: Vec<ParseAsType>,
            encodings: Vec<Option<CodecEncoding>>,
        }
        use ParseAsType::{
            Bool, Bytes, Datetime, Duration, F32, F64, I8, I16, I32, I64, String, U8, U16, U32, U64,
        };
        use WireCase::{Avro, Cbor, Json};
        let lists = vec![
            ParseAsType::Vec {
                element: Box::new(String),
            },
            ParseAsType::Array {
                element: Box::new(I64),
                len: std::num::NonZeroU32::MIN,
            },
            ParseAsType::Vec {
                element: Box::new(Duration),
            },
        ];
        let plain_lists = vec![lists[0].clone(), lists[1].clone()];
        let duration_list = lists[2].clone();
        let digits = nervix_models::DecimalType::new(10, 2).assured("valid example digits");
        let decimal = ParseAsType::Decimal(digits);
        let decimal_list = ParseAsType::Vec {
            element: Box::new(decimal.clone()),
        };
        let counts = vec![
            Some(CodecEncoding::Nanos),
            Some(CodecEncoding::Micros { rounding: None }),
            Some(CodecEncoding::Millis {
                rounding: Some(DurationRounding::Round),
            }),
            Some(CodecEncoding::Seconds { rounding: None }),
            Some(CodecEncoding::Seconds {
                rounding: Some(DurationRounding::Floor),
            }),
        ];
        let mut any_duration = counts.clone();
        any_duration.push(Some(CodecEncoding::Iso8601));
        let iso8601 = vec![Some(CodecEncoding::Iso8601)];
        let row =
            |wire: WireCase, types: Vec<ParseAsType>, encodings: Vec<Option<CodecEncoding>>| {
                BindingRow {
                    wire,
                    types,
                    encodings,
                }
            };
        let rows = [
            row(Json(JsonType::String), vec![String], vec![None]),
            row(
                Json(JsonType::String),
                vec![Datetime],
                vec![Some(CodecEncoding::Rfc3339)],
            ),
            row(
                Json(JsonType::String),
                vec![Bytes],
                vec![Some(CodecEncoding::Base64)],
            ),
            row(Json(JsonType::String), vec![Duration], iso8601.clone()),
            row(
                Json(JsonType::Integer),
                vec![U8, I8, U16, I16, U32, I32, U64, I64],
                vec![None],
            ),
            row(Json(JsonType::Integer), vec![Duration], counts.clone()),
            row(
                Json(JsonType::Number),
                vec![F32, F64, decimal.clone()],
                vec![None],
            ),
            row(Json(JsonType::Number), vec![Duration], counts.clone()),
            row(Json(JsonType::Boolean), vec![Bool], vec![None]),
            row(Json(JsonType::Array), plain_lists.clone(), vec![None]),
            row(
                Json(JsonType::Array),
                vec![decimal_list.clone()],
                vec![None],
            ),
            row(
                Json(JsonType::Array),
                vec![duration_list.clone()],
                any_duration.clone(),
            ),
            row(Cbor(CborType::Text), vec![String], vec![None]),
            row(
                Cbor(CborType::Text),
                vec![Datetime],
                vec![Some(CodecEncoding::Rfc3339)],
            ),
            row(Cbor(CborType::Text), vec![Duration], iso8601.clone()),
            row(
                Cbor(CborType::Integer),
                vec![U8, I8, U16, I16, U32, I32, U64, I64],
                vec![None],
            ),
            row(Cbor(CborType::Integer), vec![Duration], counts.clone()),
            row(Cbor(CborType::Float), vec![F32, F64], vec![None]),
            row(Cbor(CborType::Float), vec![Duration], counts.clone()),
            row(Cbor(CborType::Boolean), vec![Bool], vec![None]),
            row(Cbor(CborType::Bytes), vec![Bytes], vec![None]),
            row(Cbor(CborType::Decimal), vec![decimal.clone()], vec![None]),
            row(Cbor(CborType::Array), plain_lists.clone(), vec![None]),
            row(
                Cbor(CborType::Array),
                vec![duration_list.clone()],
                any_duration.clone(),
            ),
            row(Avro(AvroType::Boolean), vec![Bool], vec![None]),
            row(Avro(AvroType::Int), vec![I32], vec![None]),
            row(Avro(AvroType::Long), vec![I64], vec![None]),
            row(Avro(AvroType::Long), vec![Duration], counts.clone()),
            row(Avro(AvroType::Float), vec![F32], vec![None]),
            row(Avro(AvroType::Double), vec![F64], vec![None]),
            row(Avro(AvroType::Double), vec![Duration], counts.clone()),
            row(Avro(AvroType::String), vec![String], vec![None]),
            row(
                Avro(AvroType::String),
                vec![Datetime],
                vec![Some(CodecEncoding::Rfc3339)],
            ),
            row(
                Avro(AvroType::String),
                vec![Bytes],
                vec![Some(CodecEncoding::Base64)],
            ),
            row(Avro(AvroType::String), vec![Duration], iso8601.clone()),
            row(Avro(AvroType::Bytes), vec![Bytes], vec![None]),
            row(Avro(AvroType::Decimal(digits)), vec![decimal], vec![None]),
            row(
                Avro(AvroType::array_of(AvroType::Decimal(digits))),
                vec![decimal_list.clone()],
                vec![None],
            ),
            row(
                Avro(AvroType::array_of(AvroType::String)),
                vec![lists[0].clone()],
                vec![None],
            ),
            row(
                Avro(AvroType::array_of(AvroType::String)),
                vec![duration_list.clone()],
                iso8601.clone(),
            ),
            row(
                Avro(AvroType::array_of(AvroType::Long)),
                vec![lists[1].clone()],
                vec![None],
            ),
            row(
                Avro(AvroType::array_of(AvroType::Long)),
                vec![duration_list.clone()],
                counts.clone(),
            ),
            row(
                Avro(AvroType::array_of(AvroType::Double)),
                vec![duration_list.clone()],
                counts.clone(),
            ),
        ];
        let mut types = every_scalar_type();
        types.extend(lists);
        types.push(decimal_list);
        let wires = [
            Json(JsonType::String),
            Json(JsonType::Integer),
            Json(JsonType::Number),
            Json(JsonType::Boolean),
            Json(JsonType::Array),
            Cbor(CborType::Text),
            Cbor(CborType::Integer),
            Cbor(CborType::Float),
            Cbor(CborType::Boolean),
            Cbor(CborType::Bytes),
            Cbor(CborType::Array),
            Cbor(CborType::Decimal),
            Avro(AvroType::Boolean),
            Avro(AvroType::Int),
            Avro(AvroType::Long),
            Avro(AvroType::Float),
            Avro(AvroType::Double),
            Avro(AvroType::String),
            Avro(AvroType::Bytes),
            Avro(AvroType::Decimal(digits)),
            Avro(AvroType::array_of(AvroType::Decimal(digits))),
            Avro(AvroType::array_of(AvroType::String)),
            Avro(AvroType::array_of(AvroType::Long)),
            Avro(AvroType::array_of(AvroType::Double)),
        ];
        let mut encodings = vec![
            None,
            Some(CodecEncoding::Rfc3339),
            Some(CodecEncoding::Base64),
            Some(CodecEncoding::Iso8601),
        ];
        encodings.extend(counts.iter().copied());
        for wire in &wires {
            for internal in &types {
                for encoding in &encodings {
                    // The oracle is this finite public matrix of rows, each naming at most eight
                    // types and the rules that bind them.
                    let accepted = rows.iter().any(|row| {
                        row.wire == *wire
                            && row.encodings.contains(encoding)
                            && row.types.contains(internal)
                    });
                    let case = CodecBindingCase::new(wire.clone(), internal.clone(), *encoding);
                    let result = case.validate();
                    assert_eq!(result.is_ok(), accepted, "{case:?}: {result:?}");
                    if let Err(error) = result {
                        let rendered = format!("{error:#}");
                        assert!(rendered.contains("binary_codec"), "{rendered}");
                        assert!(rendered.contains("value"), "{rendered}");
                    }
                }
            }
        }
    }

    #[rstest]
    #[case::text_needs_iso8601(
        WireCase::Json(JsonType::String),
        ParseAsType::Duration,
        Some(CodecEncoding::Seconds { rounding: None }),
        "json field 'value' needs ENCODE value AS ISO8601 for its DURATION value"
    )]
    #[case::a_number_needs_a_unit(
        WireCase::Cbor(CborType::Integer),
        ParseAsType::Duration,
        Some(CodecEncoding::Iso8601),
        "cbor field 'value' needs ENCODE value AS NANOS, MICROS, MILLIS or SECONDS for its \
         DURATION value"
    )]
    #[case::a_bare_array_takes_any_duration_rule(
        WireCase::Json(JsonType::Array),
        ParseAsType::Vec { element: Box::new(ParseAsType::Duration) },
        None,
        "json field 'value' needs ENCODE value AS ISO8601, NANOS, MICROS, MILLIS or SECONDS for \
         its DURATION elements"
    )]
    #[case::avro_int_would_narrow_it(
        WireCase::Avro(AvroType::Int),
        ParseAsType::Duration,
        Some(CodecEncoding::Seconds { rounding: None }),
        "avro field 'value' type mismatch: wire int, internal DURATION"
    )]
    #[case::avro_float_would_narrow_it(
        WireCase::Avro(AvroType::array_of(AvroType::Float)),
        ParseAsType::Vec { element: Box::new(ParseAsType::Duration) },
        Some(CodecEncoding::Millis { rounding: None }),
        "avro field 'value' type mismatch: wire array<float>, internal VEC<DURATION>"
    )]
    fn a_duration_names_the_rules_its_wire_type_takes(
        #[case] wire: WireCase,
        #[case] internal: ParseAsType,
        #[case] encoding: Option<CodecEncoding>,
        #[case] reason: &str,
    ) {
        let case = CodecBindingCase::new(wire, internal, encoding);
        let error = case.validate().err().verified("the binding is refused");
        let rendered = format!("{error:#}");
        assert!(rendered.contains(reason), "{rendered}");
    }

    #[test]
    fn a_duration_rule_needs_a_duration_field() {
        let case = CodecBindingCase::new(
            WireCase::Json(JsonType::String),
            ParseAsType::String,
            Some(CodecEncoding::Seconds {
                rounding: Some(DurationRounding::Ceil),
            }),
        );
        let error = case
            .validate()
            .err()
            .verified("the rule's field holds no DURATION");
        let rendered = format!("{error:#}");
        assert!(
            rendered.contains(
                "codec encoding rule field 'value' must be DURATION or a list of DURATION \
                 elements, found STRING"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn base64_rules_reject_unknown_and_duplicate_fields() {
        for fields in [&["missing"][..], &["value", "value"][..]] {
            let case = CodecBindingCase {
                wire: WireCase::Json(JsonType::String),
                internal: ParseAsType::Bytes,
                rules: fields
                    .iter()
                    .map(|field| CodecEncodingRule {
                        field: named(field),
                        encoding: CodecEncoding::Base64,
                    })
                    .collect(),
            };
            let error = case
                .validate()
                .err()
                .assured("a rule cannot reference an absent field or declare the same field twice");
            assert!(matches!(
                error.current_context(),
                RegistryError::InvalidModel { .. }
            ));
            let rendered = format!("{error:#}");
            assert!(rendered.contains("binary_codec"), "{rendered}");
            assert!(rendered.contains(fields[0]), "{rendered}");
        }
    }

    /// The list `element` wrapped in `depth` levels, alternating `VEC` and three-element `ARRAY`.
    fn listed(element: &ParseAsType, depth: usize) -> ParseAsType {
        let mut internal = element.clone();
        for level in 0..depth {
            internal = if level % 2 == 0 {
                ParseAsType::Vec {
                    element: Box::new(internal),
                }
            } else {
                ParseAsType::Array {
                    element: Box::new(internal),
                    len: nonzero_ext::nonzero!(3u32),
                }
            };
        }
        internal
    }

    /// The AVRO `item` inside `depth` arrays.
    fn avro_array(item: &AvroType, depth: usize) -> AvroType {
        let mut wire = item.clone();
        for _ in 0..depth {
            wire = AvroType::array_of(wire);
        }
        wire
    }

    #[test]
    fn avro_array_items_bind_the_elements_their_scalar_fields_bind_at_every_depth() {
        let fixed_point = CodecEncoding::FixedPoint {
            scale: nervix_models::FixedPointScale::new(2).assured("valid fixed-point scale"),
        };
        let encodings = [
            None,
            Some(CodecEncoding::Rfc3339),
            Some(CodecEncoding::Base64),
            Some(fixed_point),
        ];
        let digits = nervix_models::DecimalType::new(10, 2).assured("valid example digits");
        for item in AvroType::scalar_variants()
            .iter()
            .chain([&AvroType::Decimal(digits)])
        {
            for element in &every_scalar_type() {
                for encoding in encodings {
                    let scalar = CodecBindingCase::new(
                        WireCase::Avro(item.clone()),
                        element.clone(),
                        encoding,
                    )
                    .validate();
                    for depth in 1..=3 {
                        let case = CodecBindingCase::new(
                            WireCase::Avro(avro_array(item, depth)),
                            listed(element, depth),
                            encoding,
                        );
                        let result = case.validate();
                        assert_eq!(
                            result.is_ok(),
                            scalar.is_ok(),
                            "{case:?}: {result:?}, while the scalar binding gives {scalar:?}"
                        );
                    }
                }
            }
        }
    }

    /// One type of every scalar kind, a `DECIMAL` of ten digits, two after the point, for its kind.
    fn every_scalar_type() -> Vec<ParseAsType> {
        let decimal =
            nervix_models::DecimalType::new(10, 2).assured("ten digits, two after the point");
        nervix_models::ScalarKind::ALL
            .into_iter()
            .map(|kind| kind.with_decimal(decimal))
            .collect()
    }

    #[test]
    fn a_json_codec_requires_number_for_a_decimal_and_array_for_a_list() {
        let decimal = ParseAsType::Decimal(
            nervix_models::DecimalType::new(40, 4).assured("forty digits, four after the point"),
        );
        let list = ParseAsType::Vec {
            element: Box::new(decimal.clone()),
        };
        for (wire, internal, needed) in [
            (JsonType::String, &decimal, "number"),
            (JsonType::Boolean, &decimal, "number"),
            (JsonType::Number, &list, "array"),
        ] {
            let error = CodecBindingCase::new(WireCase::Json(wire), internal.clone(), None)
                .validate()
                .expect_err("a JSON schema must name the wire type the decimal needs");
            assert!(
                matches!(error.current_context(), RegistryError::IncompatibleSchema { reason, .. }
                    if reason.contains(&format!("json field 'value' needs wire {needed}"))),
                "{error:#}"
            );
        }
        let missing_rule = CodecBindingCase::new(WireCase::Json(JsonType::Integer), decimal, None)
            .validate()
            .expect_err("a JSON integer carrying a decimal requires a FIXED POINT rule");
        assert!(
            matches!(
                missing_rule.current_context(),
                RegistryError::IncompatibleSchema { reason, .. }
                    if reason.contains(
                        "json field 'value' needs ENCODE value AS FIXED POINT <scale> for its DECIMAL<40, 4> value"
                    )
            ),
            "{missing_rule:#}"
        );
    }

    #[test]
    fn fixed_point_binding_matrix_matches_exact_integer_contracts() {
        let scale = nervix_models::FixedPointScale::new(1).assured("valid fixed-point scale");
        let rule = Some(CodecEncoding::FixedPoint { scale });
        let narrow = ParseAsType::Decimal(
            nervix_models::DecimalType::new(6, 2).assured("valid 128-bit decimal"),
        );
        let wide = ParseAsType::Decimal(
            nervix_models::DecimalType::new(40, 2).assured("valid 256-bit decimal"),
        );
        for decimal in [&narrow, &wide] {
            let list = listed(decimal, 1);
            let nested = listed(decimal, 2);

            // Accepted bindings across JSON, CBOR, and AVRO (scalar and nested lists).
            for (wire, internal) in [
                (WireCase::Json(JsonType::Integer), decimal.clone()),
                (WireCase::Json(JsonType::Array), list.clone()),
                (WireCase::Json(JsonType::Array), nested.clone()),
                (WireCase::Cbor(CborType::Integer), decimal.clone()),
                (WireCase::Cbor(CborType::Array), list.clone()),
                (WireCase::Cbor(CborType::Array), nested.clone()),
                (WireCase::Avro(AvroType::Int), decimal.clone()),
                (WireCase::Avro(AvroType::Long), decimal.clone()),
                (WireCase::Avro(avro_array(&AvroType::Int, 1)), list.clone()),
                (WireCase::Avro(avro_array(&AvroType::Long, 1)), list.clone()),
                (
                    WireCase::Avro(avro_array(&AvroType::Long, 2)),
                    nested.clone(),
                ),
            ] {
                CodecBindingCase::new(wire.clone(), internal.clone(), rule)
                    .validate()
                    .unwrap_or_else(|err| {
                        panic!(
                            "expected fixed-point binding {wire:?} <-> {internal:?} to pass: \
                             {err:#}"
                        )
                    });
            }

            // Missing FIXED POINT rule on integer wire fields is refused with EncodingRequired.
            for (wire, internal, expected_fragment) in [
                (
                    WireCase::Json(JsonType::Integer),
                    decimal.clone(),
                    "needs ENCODE value AS FIXED POINT <scale>",
                ),
                (
                    WireCase::Cbor(CborType::Integer),
                    decimal.clone(),
                    "needs ENCODE value AS FIXED POINT <scale>",
                ),
                (
                    WireCase::Avro(AvroType::Int),
                    decimal.clone(),
                    "needs ENCODE value AS FIXED POINT <scale>",
                ),
                (
                    WireCase::Avro(AvroType::Long),
                    decimal.clone(),
                    "needs ENCODE value AS FIXED POINT <scale>",
                ),
                (
                    WireCase::Avro(avro_array(&AvroType::Int, 1)),
                    list.clone(),
                    "needs ENCODE value AS FIXED POINT <scale>",
                ),
            ] {
                let err = CodecBindingCase::new(wire, internal, None)
                    .validate()
                    .expect_err(
                        "integer wire field carrying DECIMAL without FIXED POINT must fail",
                    );
                let rendered = format!("{err:#}");
                assert!(rendered.contains(expected_fragment), "{rendered}");
            }

            // Native decimal wire fields refuse FIXED POINT.
            let digits = match decimal {
                ParseAsType::Decimal(digits) => *digits,
                _ => unreachable!(),
            };
            for (wire, internal) in [
                (WireCase::Json(JsonType::Number), decimal.clone()),
                (WireCase::Cbor(CborType::Decimal), decimal.clone()),
                (WireCase::Avro(AvroType::Decimal(digits)), decimal.clone()),
                (
                    WireCase::Avro(avro_array(&AvroType::Decimal(digits), 1)),
                    list.clone(),
                ),
            ] {
                let err = CodecBindingCase::new(wire, internal, rule)
                    .validate()
                    .expect_err("native decimal wire field must refuse FIXED POINT");
                let rendered = format!("{err:#}");
                assert!(rendered.contains("does not apply"), "{rendered}");
            }

            // Non-integer wire types refuse FIXED POINT.
            for wire in [
                WireCase::Json(JsonType::String),
                WireCase::Cbor(CborType::Float),
                WireCase::Cbor(CborType::Text),
                WireCase::Avro(AvroType::Float),
                WireCase::Avro(AvroType::Double),
                WireCase::Avro(AvroType::String),
            ] {
                let err = CodecBindingCase::new(wire, decimal.clone(), rule)
                    .validate()
                    .expect_err("non-integer wire field must refuse FIXED POINT");
                assert!(
                    matches!(
                        err.current_context(),
                        RegistryError::IncompatibleSchema { .. }
                    ),
                    "{err:#}"
                );
            }
        }

        // FIXED POINT on a non-DECIMAL internal field fails validation.
        let non_decimal_err =
            CodecBindingCase::new(WireCase::Json(JsonType::Integer), ParseAsType::I64, rule)
                .validate()
                .expect_err("FIXED POINT on I64 must fail");
        let rendered = format!("{non_decimal_err:#}");
        assert!(rendered.contains("DECIMAL"), "{rendered}");
    }

    #[test]
    fn an_avro_array_nested_to_another_depth_than_its_list_is_refused() {
        for (wire, internal, reason) in [
            (
                avro_array(&AvroType::Long, 1),
                ParseAsType::Array {
                    element: Box::new(ParseAsType::Array {
                        element: Box::new(ParseAsType::I64),
                        len: nonzero_ext::nonzero!(3u32),
                    }),
                    len: nonzero_ext::nonzero!(2u32),
                },
                "avro field 'value' array depth mismatch: wire array<long> has 1 array level, \
                 internal ARRAY<ARRAY<I64, 3>, 2> has 2",
            ),
            (
                avro_array(&AvroType::Long, 2),
                listed(&ParseAsType::I64, 1),
                "avro field 'value' array depth mismatch: wire array<array<long>> has 2 array \
                 levels, internal VEC<I64> has 1",
            ),
            (
                avro_array(&AvroType::Long, 1),
                ParseAsType::I64,
                "avro field 'value' type mismatch: wire array<long>, internal I64",
            ),
            (
                AvroType::Long,
                listed(&ParseAsType::I64, 1),
                "avro field 'value' type mismatch: wire long, internal VEC<I64>",
            ),
            (
                avro_array(&AvroType::Long, 1),
                listed(&ParseAsType::I32, 1),
                "avro field 'value' type mismatch: wire array<long>, internal VEC<I32>",
            ),
        ] {
            let error = CodecBindingCase::new(WireCase::Avro(wire), internal, None)
                .validate()
                .err()
                .assured("each case pairs an AVRO array with a list it cannot carry");
            assert!(
                matches!(
                    error.current_context(),
                    RegistryError::IncompatibleSchema { identifier, .. } if identifier == "binary_codec"
                ),
                "{error:#}"
            );
            let rendered = format!("{error:#}");
            assert!(rendered.contains(reason), "{rendered}");
        }
    }

    #[test]
    fn list_elements_bind_through_the_fields_encode_rule_in_every_format() {
        use CodecEncoding::{Base64, Iso8601, Millis, Nanos, Rfc3339, Seconds};
        use ParseAsType::{Bytes, Datetime, Duration};
        let nested_bytes = listed(&Bytes, 2);
        let cases = [
            (
                WireCase::Json(JsonType::Array),
                listed(&Datetime, 1),
                None,
                Err("json field 'value' needs ENCODE value AS RFC3339 for its DATETIME elements"),
            ),
            (
                WireCase::Json(JsonType::Array),
                listed(&Datetime, 1),
                Some(Rfc3339),
                Ok(()),
            ),
            (
                WireCase::Json(JsonType::Array),
                nested_bytes.clone(),
                None,
                Err("json field 'value' needs ENCODE value AS BASE64 for its BYTES elements"),
            ),
            (
                WireCase::Json(JsonType::Array),
                nested_bytes.clone(),
                Some(Base64),
                Ok(()),
            ),
            (
                WireCase::Json(JsonType::String),
                Datetime,
                None,
                Err("json field 'value' needs ENCODE value AS RFC3339 for its DATETIME value"),
            ),
            (
                WireCase::Cbor(CborType::Array),
                listed(&Datetime, 1),
                None,
                Err("cbor field 'value' needs ENCODE value AS RFC3339 for its DATETIME elements"),
            ),
            (
                WireCase::Cbor(CborType::Array),
                listed(&Datetime, 1),
                Some(Rfc3339),
                Ok(()),
            ),
            (
                WireCase::Cbor(CborType::Array),
                nested_bytes.clone(),
                None,
                Ok(()),
            ),
            (
                WireCase::Cbor(CborType::Array),
                nested_bytes.clone(),
                Some(Base64),
                Err(
                    "cbor field 'value' carries BYTES natively, so ENCODE value AS BASE64 does \
                     not apply",
                ),
            ),
            (
                WireCase::Cbor(CborType::Bytes),
                Bytes,
                Some(Base64),
                Err(
                    "cbor field 'value' carries BYTES natively, so ENCODE value AS BASE64 does \
                     not apply",
                ),
            ),
            (
                WireCase::Avro(avro_array(&AvroType::String, 1)),
                listed(&Datetime, 1),
                None,
                Err("avro field 'value' needs ENCODE value AS RFC3339 for its DATETIME elements"),
            ),
            (
                WireCase::Avro(avro_array(&AvroType::String, 1)),
                listed(&Datetime, 1),
                Some(Rfc3339),
                Ok(()),
            ),
            (
                WireCase::Avro(avro_array(&AvroType::String, 2)),
                nested_bytes.clone(),
                Some(Base64),
                Ok(()),
            ),
            (
                WireCase::Avro(avro_array(&AvroType::Bytes, 2)),
                nested_bytes.clone(),
                None,
                Ok(()),
            ),
            (
                WireCase::Avro(avro_array(&AvroType::Bytes, 2)),
                nested_bytes,
                Some(Base64),
                Err(
                    "avro field 'value' carries BYTES natively, so ENCODE value AS BASE64 does \
                     not apply",
                ),
            ),
            (
                WireCase::Json(JsonType::Array),
                listed(&Duration, 2),
                None,
                Err(
                    "json field 'value' needs ENCODE value AS ISO8601, NANOS, MICROS, MILLIS or \
                     SECONDS for its DURATION elements",
                ),
            ),
            (
                WireCase::Json(JsonType::Array),
                listed(&Duration, 2),
                Some(Millis {
                    rounding: Some(DurationRounding::Round),
                }),
                Ok(()),
            ),
            (
                WireCase::Cbor(CborType::Array),
                listed(&Duration, 1),
                Some(Iso8601),
                Ok(()),
            ),
            (
                WireCase::Avro(avro_array(&AvroType::Long, 1)),
                listed(&Duration, 1),
                Some(Iso8601),
                Err(
                    "avro field 'value' needs ENCODE value AS NANOS, MICROS, MILLIS or SECONDS \
                     for its DURATION elements",
                ),
            ),
            (
                WireCase::Avro(avro_array(&AvroType::Double, 2)),
                listed(&Duration, 2),
                Some(Seconds { rounding: None }),
                Ok(()),
            ),
            (
                WireCase::Avro(avro_array(&AvroType::String, 1)),
                listed(&Duration, 1),
                Some(Nanos),
                Err("avro field 'value' needs ENCODE value AS ISO8601 for its DURATION elements"),
            ),
        ];
        for (wire, internal, encoding, expected) in cases {
            let case = CodecBindingCase::new(wire, internal, encoding);
            let result = case.validate();
            match expected {
                Ok(()) => {
                    result.unwrap_or_else(|error| panic!("{case:?} must bind: {error:#}"));
                }
                Err(reason) => {
                    let error = result
                        .err()
                        .assured("this case pairs a list element with a rule it cannot use");
                    assert!(
                        matches!(
                            error.current_context(),
                            RegistryError::IncompatibleSchema { .. }
                        ),
                        "{case:?}: {error:#}"
                    );
                    let rendered = format!("{error:#}");
                    assert!(rendered.contains(reason), "{case:?}: {rendered}");
                }
            }
        }
    }

    #[test]
    fn a_rule_on_a_list_field_needs_its_innermost_elements_to_be_the_rules_type() {
        for (internal, encoding, reason) in [
            (
                listed(&ParseAsType::String, 1),
                CodecEncoding::Rfc3339,
                "codec encoding rule field 'value' must be DATETIME or a list of DATETIME \
                 elements, found VEC<STRING>",
            ),
            (
                listed(&ParseAsType::Datetime, 2),
                CodecEncoding::Base64,
                "codec encoding rule field 'value' must be BYTES or a list of BYTES elements, \
                 found ARRAY<VEC<DATETIME>, 3>",
            ),
        ] {
            let error =
                CodecBindingCase::new(WireCase::Json(JsonType::Array), internal, Some(encoding))
                    .validate()
                    .err()
                    .assured("the rule names a field whose elements are of another type");
            assert!(
                matches!(error.current_context(), RegistryError::InvalidModel { .. }),
                "{error:#}"
            );
            let rendered = format!("{error:#}");
            assert!(rendered.contains(reason), "{rendered}");
        }
    }

    #[rstest]
    #[case::requires_explicit_rfc3339_for_json_string_datetime(
        CodecTypeCase::Json {
            internal: ParseAsType::Datetime,
            wire: JsonType::String,
            rfc3339_field: None,
        },
        CodecTypeExpectation::IncompatibleSchema
    )]
    #[case::accepts_explicit_rfc3339_for_json_string_datetime(
        CodecTypeCase::Json {
            internal: ParseAsType::Datetime,
            wire: JsonType::String,
            rfc3339_field: Some("value"),
        },
        CodecTypeExpectation::Accepted
    )]
    #[case::rejects_rfc3339_for_unknown_field(
        CodecTypeCase::Json {
            internal: ParseAsType::Datetime,
            wire: JsonType::String,
            rfc3339_field: Some("missing"),
        },
        CodecTypeExpectation::InvalidModel
    )]
    #[case::rejects_rfc3339_for_non_datetime_field(
        CodecTypeCase::Json {
            internal: ParseAsType::String,
            wire: JsonType::String,
            rfc3339_field: Some("value"),
        },
        CodecTypeExpectation::InvalidModel
    )]
    #[case::rejects_rfc3339_without_json_string_wire_datetime(
        CodecTypeCase::Json {
            internal: ParseAsType::Datetime,
            wire: JsonType::Number,
            rfc3339_field: Some("value"),
        },
        CodecTypeExpectation::IncompatibleSchema
    )]
    #[case::accepts_json_integer_for_internal_u32(
        CodecTypeCase::Json {
            internal: ParseAsType::U32,
            wire: JsonType::Integer,
            rfc3339_field: None,
        },
        CodecTypeExpectation::Accepted
    )]
    #[case::accepts_json_number_for_internal_f32(
        CodecTypeCase::Json {
            internal: ParseAsType::F32,
            wire: JsonType::Number,
            rfc3339_field: None,
        },
        CodecTypeExpectation::Accepted
    )]
    #[case::requires_base64_for_json_string_bytes(
        CodecTypeCase::Json {
            internal: ParseAsType::Bytes,
            wire: JsonType::String,
            rfc3339_field: None,
        },
        CodecTypeExpectation::IncompatibleSchema
    )]
    #[case::accepts_avro_bytes_for_internal_bytes(
        CodecTypeCase::Avro {
            internal: ParseAsType::Bytes,
            wire: nervix_models::AvroType::Bytes,
        },
        CodecTypeExpectation::Accepted
    )]
    #[case::rejects_avro_bytes_for_internal_text(
        CodecTypeCase::Avro {
            internal: ParseAsType::String,
            wire: nervix_models::AvroType::Bytes,
        },
        CodecTypeExpectation::IncompatibleSchema
    )]
    #[case::rejects_avro_long_internal_i32_coercion(
        CodecTypeCase::Avro {
            internal: ParseAsType::I32,
            wire: nervix_models::AvroType::Long,
        },
        CodecTypeExpectation::IncompatibleSchema
    )]
    fn validates_codec_schema_type_matrix(
        #[case] codec_type: CodecTypeCase,
        #[case] expected: CodecTypeExpectation,
    ) {
        let case = format!("{codec_type:?}");
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");
        let result = registry.apply_batch(&domain, codec_type.models());

        match expected {
            CodecTypeExpectation::Accepted => {
                result.unwrap_or_else(|error| panic!("{case} should be accepted: {error:#}"));
            }
            CodecTypeExpectation::IncompatibleSchema => {
                let error = result.expect_err("incompatible codec types must be rejected");
                assert!(
                    matches!(
                        error.current_context(),
                        RegistryError::IncompatibleSchema { .. }
                    ),
                    "unexpected error for {case}: {error:#}"
                );
            }
            CodecTypeExpectation::InvalidModel => {
                let error = result.expect_err("invalid codec configuration must be rejected");
                assert!(
                    matches!(error.current_context(), RegistryError::InvalidModel { .. }),
                    "unexpected error for {case}: {error:#}"
                );
            }
        }
    }

    #[test]
    fn apply_batch_rejects_wire_and_internal_optionality_mismatch() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        let err = registry
            .apply_batch(
                &domain,
                vec![
                    Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: SchemaName::parse("event_schema").expect("valid identifier"),
                        fields: vec![SchemaField {
                            name: FieldName::parse("value").expect("valid identifier"),
                            ty: nervix_models::ParseAsType::String,
                            optional: false,
                            sensitive: false,
                        }],
                    }),
                    Model::WireJsonSchema(CreateWireSchema {
                        labels: Default::default(),
                        name: WireSchemaName::parse("event_wire").expect("valid identifier"),
                        strictness: Default::default(),
                        fields: vec![WireSchemaField {
                            name: FieldName::parse("value").expect("valid identifier"),
                            ty: JsonType::String,
                            optional: true,
                        }],
                    }),
                    codec("event_codec", "event_schema"),
                ],
            )
            .expect_err("wire/internal optionality mismatch should fail");

        assert!(
            format!("{err:#}").contains("optionality mismatch"),
            "unexpected error: {err:#}"
        );
    }

    #[test]
    fn ingestor_rejects_protobuf_codec_without_decode_capability() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        let error = registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    protobuf_codec("event_codec", "event_schema", None, Some("{payload: .}")),
                    client_model("kafka_main"),
                    relay("notifications", "event_schema"),
                    ingestor("ing", "notifications", "event_codec", "kafka_main"),
                ],
            )
            .expect_err("ingestor must reject encode-only protobuf codec");

        assert!(
            format!("{error:#}").contains(
                "codec 'event_codec' cannot be used for decoding because it does not declare an \
                 ON INGESTION transformation"
            ),
            "unexpected error: {error:#}"
        );
    }

    #[test]
    fn emitter_rejects_protobuf_codec_without_encode_capability() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        let error = registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    protobuf_codec("event_codec", "event_schema", Some("."), None),
                    client_model("broker_out"),
                    relay("notifications", "event_schema"),
                    emitter("emit", "notifications", "event_codec", "broker_out"),
                ],
            )
            .expect_err("emitter must reject decode-only protobuf codec");

        assert!(
            format!("{error:#}").contains(
                "codec 'event_codec' cannot be used for encoding because it does not declare an \
                 ON EMITTING transformation"
            ),
            "unexpected error: {error:#}"
        );
    }

    /// Every codec the schemaful codec properties generate is one this validation accepts, so the
    /// properties cover only codecs a domain can declare and every shape a domain can declare is
    /// one they may generate.
    #[test]
    fn generated_schemaful_codecs_are_accepted() {
        use nervix_arbitrary::{Arbitrary, Domain};

        use crate::runtime_schema::codec_properties::CodecCase;

        let domain = DomainName::parse("generated").assured("a literal domain name");
        for seed in 0..=u8::MAX {
            let mut bytes = Vec::with_capacity(1024);
            for index in 0..1024_usize {
                let spread = index
                    .checked_mul(31)
                    .and_then(|spread| spread.checked_add(usize::from(seed)))
                    .assured("a small index times a small factor fits in usize");
                bytes.push(u8::try_from(spread % 256).assured("a remainder of 256 is one byte"));
            }
            let mut arbitrary = Arbitrary::new(&bytes, Domain::Vocabulary);
            let case = CodecCase::new(&mut arbitrary);
            let identifier = ModelName::from(&case.model.name);
            ensure_codec_schema_compatibility(
                &domain,
                &identifier,
                case.wire.resolved(),
                &case.schema.model,
                &case.model.encoding_rules,
            )
            .unwrap_or_else(|refused| {
                panic!("seed {seed} generated a codec the registry refuses: {refused:#}")
            });
        }
    }
}
