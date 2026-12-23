//! Browser drafts for schema, wire schema, and parametrizer creation.
//!
//! Layer: edges.
//!
//! - **Owns.** Incomplete editor state and its one-way conversion into current semantic Models.
//! - **Depends on.** Vocabulary Models, names, and the model-owned scalar and wire type catalogs.
//! - **Must not know.** Registry state, session transport, or canonical Plexus parsing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{
    collections::BTreeSet,
    num::{NonZeroU16, NonZeroU32, NonZeroU64},
};

use error_stack::Report;
use nervix_models::{
    AvroType, CborType, CreateParametrizer, CreateSchema, CreateWireSchema, DecimalType, FieldName,
    JsonType, Model, ModelKind, NodeRef, ParametrizerName, ParametrizerPartitions,
    ParametrizerPartitionsKind, ParseAsType, ScalarKind, SchemaField, SchemaName, WireSchemaField,
    WireSchemaName, WireSchemaStrictness,
};
use thiserror::Error;

use super::SelectedReference;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum WireFormat {
    Json,
    Cbor,
    Avro,
}

impl WireFormat {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Json => "JSON",
            Self::Cbor => "CBOR",
            Self::Avro => "AVRO",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct SchemaDraft {
    pub(super) name: String,
    pub(super) if_not_exists: bool,
    pub(super) fields: Vec<SchemaFieldDraft>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct SchemaFieldDraft {
    pub(super) name: String,
    pub(super) ty: SchemaTypeDraft,
    pub(super) optional: bool,
    pub(super) sensitive: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct SchemaTypeDraft {
    pub(super) scalar: Option<ScalarKind>,
    /// The digits a `DECIMAL` scalar names, as written; read only when the scalar is one.
    pub(super) decimal: DecimalDigitsDraft,
    /// Collection layers in inside-to-outside order. Adding a layer wraps the current type.
    pub(super) layers: Vec<CollectionLayer>,
}

/// A decimal's precision and scale as an editor holds them before the type is built.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct DecimalDigitsDraft {
    pub(super) precision: String,
    pub(super) scale: String,
}

impl DecimalDigitsDraft {
    /// The decimal type the digits name, refused naming field `field` when either is not a whole
    /// number or no decimal declares them.
    fn build(&self, field: usize) -> error_stack::Result<DecimalType, SchemaDraftError> {
        let refused = || Report::new(SchemaDraftError::DecimalDigits { field });
        let precision = self.precision.trim().parse::<u64>().map_err(|cause| {
            Report::new(cause).change_context(SchemaDraftError::DecimalDigits { field })
        })?;
        let scale = self.scale.trim().parse::<u64>().map_err(|cause| {
            Report::new(cause).change_context(SchemaDraftError::DecimalDigits { field })
        })?;
        match DecimalType::new(precision, scale) {
            Ok(decimal) => Ok(decimal),
            Err(cause) => Err(refused().attach_printable(cause.to_string())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CollectionLayer {
    Vector,
    Array { length: String },
}

impl SchemaTypeDraft {
    pub(super) fn build(&self, field: usize) -> error_stack::Result<ParseAsType, SchemaDraftError> {
        let Some(kind) = self.scalar else {
            return Err(Report::new(SchemaDraftError::FieldTypeRequired { field }));
        };
        let mut ty = match kind.parameterless() {
            Some(ty) => ty,
            None => ParseAsType::Decimal(self.decimal.build(field)?),
        };
        for (position, layer) in self.layers.iter().enumerate() {
            ty = match layer {
                CollectionLayer::Vector => ParseAsType::Vec {
                    element: Box::new(ty),
                },
                CollectionLayer::Array { length } => {
                    let parsed = length.trim().parse::<NonZeroU32>().map_err(|cause| {
                        Report::new(cause).change_context(SchemaDraftError::ArrayLength {
                            field,
                            layer: position + 1,
                        })
                    })?;
                    if parsed.get() > i32::MAX.unsigned_abs() {
                        return Err(Report::new(SchemaDraftError::ArrayLength {
                            field,
                            layer: position + 1,
                        }));
                    }
                    ParseAsType::Array {
                        element: Box::new(ty),
                        len: parsed,
                    }
                }
            };
        }
        Ok(ty)
    }
}

impl SchemaDraft {
    pub(super) fn move_field_up(&mut self, index: usize) {
        move_item_up(&mut self.fields, index);
    }

    pub(super) fn move_field_down(&mut self, index: usize) {
        move_item_down(&mut self.fields, index);
    }

    pub(super) fn remove_field(&mut self, index: usize) {
        remove_item(&mut self.fields, index);
    }

    pub(super) fn set_field_name(&mut self, index: usize, name: String) {
        if let Some(field) = self.fields.get_mut(index) {
            field.name = name;
        }
    }

    pub(super) fn set_field_scalar(&mut self, index: usize, kind: ScalarKind) {
        if let Some(field) = self.fields.get_mut(index) {
            field.ty.scalar = Some(kind);
        }
    }

    pub(super) fn push_field_layer(&mut self, index: usize, layer: CollectionLayer) {
        if let Some(field) = self.fields.get_mut(index) {
            field.ty.layers.push(layer);
        }
    }

    pub(super) fn set_array_length(&mut self, index: usize, layer: usize, value: String) {
        if let Some(field) = self.fields.get_mut(index)
            && let Some(CollectionLayer::Array { length }) = field.ty.layers.get_mut(layer)
        {
            *length = value;
        }
    }

    pub(super) fn remove_field_layer(&mut self, index: usize, layer: usize) {
        if let Some(field) = self.fields.get_mut(index) {
            remove_item(&mut field.ty.layers, layer);
        }
    }

    pub(super) fn set_field_optional(&mut self, index: usize, optional: bool) {
        if let Some(field) = self.fields.get_mut(index) {
            field.optional = optional;
        }
    }

    pub(super) fn set_field_sensitive(&mut self, index: usize, sensitive: bool) {
        if let Some(field) = self.fields.get_mut(index) {
            field.sensitive = sensitive;
        }
    }

    pub(super) fn build(&self) -> error_stack::Result<CreateSchema, SchemaDraftError> {
        let name = SchemaName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(SchemaDraftError::SchemaName))?;
        if self.fields.is_empty() {
            return Err(Report::new(SchemaDraftError::FieldsRequired));
        }
        let mut names = BTreeSet::new();
        let mut fields = Vec::with_capacity(self.fields.len());
        for (index, draft) in self.fields.iter().enumerate() {
            let field = index + 1;
            let name = FieldName::parse(draft.name.trim())
                .map_err(|cause| cause.change_context(SchemaDraftError::FieldName { field }))?;
            if !names.insert(name.clone()) {
                return Err(Report::new(SchemaDraftError::DuplicateField { name }));
            }
            fields.push(SchemaField {
                name,
                ty: draft.ty.build(field)?,
                optional: draft.optional,
                sensitive: draft.sensitive,
            });
        }
        Ok(CreateSchema {
            labels: Default::default(),
            name,
            fields,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum WireFieldType {
    Json(JsonType),
    Cbor(CborType),
    /// The complete AVRO type, the arrays that wrap the picked item type included.
    Avro(AvroType),
    AvroDecimal {
        digits: DecimalDigitsDraft,
        arrays: usize,
    },
}

impl WireFieldType {
    fn json(&self) -> Option<JsonType> {
        if let Self::Json(ty) = self {
            Some(*ty)
        } else {
            None
        }
    }

    fn cbor(&self) -> Option<CborType> {
        if let Self::Cbor(ty) = self {
            Some(*ty)
        } else {
            None
        }
    }

    fn avro(&self, field: usize) -> error_stack::Result<Option<AvroType>, SchemaDraftError> {
        match self {
            Self::Avro(ty) => Ok(Some(ty.clone())),
            Self::AvroDecimal { digits, arrays } => {
                let item = AvroType::Decimal(digits.build(field)?);
                Ok(Some(wrap_avro_item(item, *arrays)))
            }
            _ => Ok(None),
        }
    }

    /// Whether this type is built from the editor's `choice`: the same type, or for AVRO the item
    /// type its arrays wrap.
    pub(super) fn is_built_from(&self, choice: &Self) -> bool {
        if let (Self::Avro(ty), Self::Avro(item)) = (self, choice) {
            return ty.innermost() == item;
        }
        matches!(
            (self, choice),
            (Self::AvroDecimal { .. }, Self::AvroDecimal { .. })
        ) || self == choice
    }
}

fn wrap_avro_item(mut item: AvroType, depth: usize) -> AvroType {
    for _ in 0..depth {
        item = AvroType::array_of(item);
    }
    item
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct WireFieldDraft {
    pub(super) name: String,
    pub(super) ty: Option<WireFieldType>,
    pub(super) optional: bool,
}

impl WireFieldDraft {
    fn array_depth(&self) -> usize {
        match &self.ty {
            Some(WireFieldType::Avro(ty)) => ty.array_depth(),
            Some(WireFieldType::AvroDecimal { arrays, .. }) => *arrays,
            _ => 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct WireSchemaDraft {
    pub(super) name: String,
    pub(super) if_not_exists: bool,
    pub(super) mode: Option<WireSchemaStrictness>,
    pub(super) fields: Vec<WireFieldDraft>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct StructuredDrafts {
    pub(super) schema: SchemaDraft,
    pub(super) wire_json: WireSchemaDraft,
    pub(super) wire_cbor: WireSchemaDraft,
    pub(super) wire_avro: WireSchemaDraft,
    pub(super) parametrizer: ParametrizerDraft,
}

impl StructuredDrafts {
    pub(super) fn wire(&self, format: WireFormat) -> &WireSchemaDraft {
        match format {
            WireFormat::Json => &self.wire_json,
            WireFormat::Cbor => &self.wire_cbor,
            WireFormat::Avro => &self.wire_avro,
        }
    }

    pub(super) fn wire_mut(&mut self, format: WireFormat) -> &mut WireSchemaDraft {
        match format {
            WireFormat::Json => &mut self.wire_json,
            WireFormat::Cbor => &mut self.wire_cbor,
            WireFormat::Avro => &mut self.wire_avro,
        }
    }

    pub(super) fn decimal_digits(
        &self,
        index: usize,
        format: Option<WireFormat>,
    ) -> Option<&DecimalDigitsDraft> {
        let Some(format) = format else {
            return self.schema.fields.get(index).map(|field| &field.ty.decimal);
        };
        let WireFieldType::AvroDecimal { digits, .. } =
            self.wire(format).fields.get(index)?.ty.as_ref()?
        else {
            return None;
        };
        Some(digits)
    }

    pub(super) fn decimal_digits_mut(
        &mut self,
        index: usize,
        format: Option<WireFormat>,
    ) -> Option<&mut DecimalDigitsDraft> {
        let Some(format) = format else {
            return self
                .schema
                .fields
                .get_mut(index)
                .map(|field| &mut field.ty.decimal);
        };
        let WireFieldType::AvroDecimal { digits, .. } =
            self.wire_mut(format).fields.get_mut(index)?.ty.as_mut()?
        else {
            return None;
        };
        Some(digits)
    }
}

impl WireSchemaDraft {
    pub(super) fn move_field_up(&mut self, index: usize) {
        move_item_up(&mut self.fields, index);
    }

    pub(super) fn move_field_down(&mut self, index: usize) {
        move_item_down(&mut self.fields, index);
    }

    pub(super) fn remove_field(&mut self, index: usize) {
        remove_item(&mut self.fields, index);
    }

    pub(super) fn set_field_name(&mut self, index: usize, name: String) {
        if let Some(field) = self.fields.get_mut(index) {
            field.name = name;
        }
    }

    /// Sets the field's type to the picked `ty`. An AVRO field keeps its array layers, so picking
    /// another item type replaces only the type they wrap.
    pub(super) fn set_field_type(&mut self, index: usize, ty: WireFieldType) {
        let Some(field) = self.fields.get_mut(index) else {
            return;
        };
        if matches!(
            (&field.ty, &ty),
            (
                Some(WireFieldType::AvroDecimal { .. }),
                WireFieldType::AvroDecimal { .. }
            )
        ) {
            return;
        }
        let depth = field.array_depth();
        let ty = match ty {
            WireFieldType::Avro(item) => WireFieldType::Avro(wrap_avro_item(item, depth)),
            WireFieldType::AvroDecimal { digits, .. } => WireFieldType::AvroDecimal {
                digits,
                arrays: depth,
            },
            other => other,
        };
        field.ty = Some(ty);
    }

    /// Whether the field's type is built from the editor's `choice`, the item type of an AVRO
    /// array included.
    pub(super) fn field_is_built_from(&self, index: usize, choice: &WireFieldType) -> bool {
        let Some(field) = self.fields.get(index) else {
            return false;
        };
        let Some(written) = &field.ty else {
            return false;
        };
        written.is_built_from(choice)
    }

    /// The array layers around an AVRO field's item type: none for a JSON or CBOR field, whose
    /// arrays are bare, or a field without a type.
    pub(super) fn field_array_layers(&self, index: usize) -> usize {
        let Some(field) = self.fields.get(index) else {
            return 0;
        };
        field.array_depth()
    }

    /// Whether the field has an AVRO type its next array layer can wrap.
    pub(super) fn field_wraps_in_array(&self, index: usize) -> bool {
        let Some(field) = self.fields.get(index) else {
            return false;
        };
        matches!(
            field.ty,
            Some(WireFieldType::Avro(_) | WireFieldType::AvroDecimal { .. })
        )
    }

    /// Wraps an AVRO field's type in one more array; the other formats' arrays are bare.
    pub(super) fn push_field_array_layer(&mut self, index: usize) {
        if let Some(field) = self.fields.get_mut(index) {
            field.ty = match field.ty.take() {
                Some(WireFieldType::Avro(ty)) => Some(WireFieldType::Avro(AvroType::array_of(ty))),
                Some(WireFieldType::AvroDecimal { digits, mut arrays }) => {
                    if let Some(next) = arrays.checked_add(1) {
                        arrays = next;
                    }
                    Some(WireFieldType::AvroDecimal { digits, arrays })
                }
                other => other,
            };
        }
    }

    /// Removes one of an AVRO field's array layers. Every layer is alike, so the outermost goes.
    pub(super) fn remove_field_array_layer(&mut self, index: usize) {
        if let Some(field) = self.fields.get_mut(index) {
            field.ty = match field.ty.take() {
                Some(WireFieldType::Avro(AvroType::Array(item))) => {
                    Some(WireFieldType::Avro(*item))
                }
                Some(WireFieldType::AvroDecimal { digits, mut arrays }) => {
                    if let Some(next) = arrays.checked_sub(1) {
                        arrays = next;
                    }
                    Some(WireFieldType::AvroDecimal { digits, arrays })
                }
                other => other,
            };
        }
    }

    pub(super) fn set_field_optional(&mut self, index: usize, optional: bool) {
        if let Some(field) = self.fields.get_mut(index) {
            field.optional = optional;
        }
    }

    pub(super) fn build(&self, format: WireFormat) -> error_stack::Result<Model, SchemaDraftError> {
        let name = WireSchemaName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(SchemaDraftError::WireSchemaName))?;
        let Some(strictness) = self.mode else {
            return Err(Report::new(SchemaDraftError::WireModeRequired));
        };
        if self.fields.is_empty() {
            return Err(Report::new(SchemaDraftError::FieldsRequired));
        }
        match format {
            WireFormat::Json => Ok(Model::WireJsonSchema(CreateWireSchema {
                labels: Default::default(),
                name,
                strictness,
                fields: self.build_fields(|ty, _| Ok(ty.json()))?,
            })),
            WireFormat::Cbor => Ok(Model::WireCborSchema(CreateWireSchema {
                labels: Default::default(),
                name,
                strictness,
                fields: self.build_fields(|ty, _| Ok(ty.cbor()))?,
            })),
            WireFormat::Avro => Ok(Model::WireAvroSchema(CreateWireSchema {
                labels: Default::default(),
                name,
                strictness,
                fields: self.build_fields(WireFieldType::avro)?,
            })),
        }
    }

    fn build_fields<T>(
        &self,
        extract: impl Fn(&WireFieldType, usize) -> error_stack::Result<Option<T>, SchemaDraftError>,
    ) -> error_stack::Result<Vec<WireSchemaField<T>>, SchemaDraftError> {
        let mut names = BTreeSet::new();
        let mut fields = Vec::with_capacity(self.fields.len());
        for (index, draft) in self.fields.iter().enumerate() {
            let field = index + 1;
            let name = FieldName::parse(draft.name.trim())
                .map_err(|cause| cause.change_context(SchemaDraftError::FieldName { field }))?;
            if !names.insert(name.clone()) {
                return Err(Report::new(SchemaDraftError::DuplicateField { name }));
            }
            let Some(written) = &draft.ty else {
                return Err(Report::new(SchemaDraftError::FieldTypeRequired { field }));
            };
            let Some(ty) = extract(written, field)? else {
                return Err(Report::new(SchemaDraftError::FieldTypeRequired { field }));
            };
            fields.push(WireSchemaField {
                name,
                ty,
                optional: draft.optional,
            });
        }
        Ok(fields)
    }
}

fn move_item_up<T>(items: &mut [T], index: usize) {
    if index > 0 && index < items.len() {
        items.swap(index, index - 1);
    }
}

fn move_item_down<T>(items: &mut [T], index: usize) {
    if let Some(next) = index.checked_add(1)
        && next < items.len()
    {
        items.swap(index, next);
    }
}

fn remove_item<T>(items: &mut Vec<T>, index: usize) {
    if index < items.len() {
        items.remove(index);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ParametrizerDraft {
    pub(super) name: String,
    pub(super) if_not_exists: bool,
    /// A changed domain keeps the prior reference visible until it is reselected.
    pub(super) schema: Option<SelectedReference<SchemaName>>,
    pub(super) ttl: String,
    /// The kind of partition declaration chosen. A new draft declares the single direct partition
    /// every parametrizer has when its declaration writes no count.
    pub(super) partitions_kind: ParametrizerPartitionsKind,
    /// The partition count as typed. Only a kind that writes a count reads it, and choosing
    /// another kind keeps it for the next kind that does.
    pub(super) partitions: String,
    pub(super) max_branches: String,
}

impl Default for ParametrizerDraft {
    fn default() -> Self {
        let partitions = ParametrizerPartitions::ONE;
        Self {
            name: String::new(),
            if_not_exists: false,
            schema: None,
            ttl: String::new(),
            partitions_kind: ParametrizerPartitionsKind::from(partitions),
            // A direct declaration is written as its count.
            partitions: partitions.to_string(),
            max_branches: String::new(),
        }
    }
}

impl ParametrizerDraft {
    pub(super) fn select_schema(&mut self, node: &NodeRef) {
        if node.kind == ModelKind::Schema {
            self.schema = Some(SelectedReference::chosen(SchemaName::from(
                &node.identifier,
            )));
        }
    }

    pub(super) fn selects_schema(&self, node: &NodeRef) -> bool {
        match &self.schema {
            Some(schema) => schema.selects(ModelKind::Schema, node),
            None => false,
        }
    }

    /// Keeps the selected key schema visible after the draft moved to another domain, but
    /// requires selecting it again.
    pub(super) fn invalidate_references(&mut self) {
        if let Some(schema) = &mut self.schema {
            schema.invalidate();
        }
    }

    pub(super) fn build(&self) -> error_stack::Result<CreateParametrizer, SchemaDraftError> {
        let name = ParametrizerName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(SchemaDraftError::ParametrizerName))?;
        let Some(schema) = &self.schema else {
            return Err(Report::new(SchemaDraftError::SchemaReferenceRequired));
        };
        let Some(schema) = schema.current_name() else {
            return Err(Report::new(SchemaDraftError::SchemaReferenceChanged));
        };
        let ttl = self.ttl.trim();
        if ttl.is_empty() {
            return Err(Report::new(SchemaDraftError::TtlRequired));
        }
        let partitions = self.partitions_kind.declare(|| self.partition_count())?;
        let max_branches = self
            .max_branches
            .trim()
            .parse::<NonZeroU64>()
            .map_err(|cause| Report::new(cause).change_context(SchemaDraftError::MaxBranches))?;
        // A count the declaration writes, direct or grouped, divides the parametrizer's maximum
        // into the shares of its partitions, and every partition needs room for one branch. An
        // inherited count is observed after the commit, so nothing checks it here, as registry
        // validation also decides.
        if let Some(count) = partitions.declared_count()
            && max_branches.get() < u64::from(count.get())
        {
            return Err(Report::new(SchemaDraftError::MaxBranchesBelowPartitions {
                partitions: count,
            }));
        }
        Ok(CreateParametrizer {
            labels: Default::default(),
            name,
            schema: schema.clone(),
            ttl: ttl.to_string(),
            partitions,
            max_branches,
        })
    }

    /// The typed partition count, read only for a declaration kind that writes one.
    fn partition_count(&self) -> error_stack::Result<NonZeroU16, SchemaDraftError> {
        self.partitions
            .trim()
            .parse::<NonZeroU16>()
            .map_err(|cause| Report::new(cause).change_context(SchemaDraftError::Partitions))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(super) enum SchemaDraftError {
    #[error("Schema name is invalid")]
    SchemaName,
    #[error("Wire schema name is invalid")]
    WireSchemaName,
    #[error("Parametrizer name is invalid")]
    ParametrizerName,
    #[error("Add at least one field")]
    FieldsRequired,
    #[error("Field {field} has an invalid name")]
    FieldName { field: usize },
    #[error("Field {field} needs a type")]
    FieldTypeRequired { field: usize },
    #[error("Field '{name}' is declared more than once")]
    DuplicateField { name: FieldName },
    #[error("Field {field} has an invalid fixed-array length at layer {layer}")]
    ArrayLength { field: usize, layer: usize },
    #[error(
        "Field {field} needs a DECIMAL precision from 1 to 76 and a scale from 0 to the precision"
    )]
    DecimalDigits { field: usize },
    #[error("Choose STRICT or LOOSE mode")]
    WireModeRequired,
    #[error("Choose a schema for the parametrizer")]
    SchemaReferenceRequired,
    #[error("The selected schema belongs to a changed context; select it again")]
    SchemaReferenceChanged,
    #[error("Branch TTL is required")]
    TtlRequired,
    #[error("Partitions must be a whole number from 1 through 65535")]
    Partitions,
    #[error("Maximum branches must be a positive integer")]
    MaxBranches,
    #[error("Maximum branches must be at least the partition count, {partitions}")]
    MaxBranchesBelowPartitions { partitions: NonZeroU16 },
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::num::NonZeroU32;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        AvroType, CreateStatement, JsonType, Model, ParseAsType, RequestedResourceVersion,
        SchemaName, Statement, WireSchemaStrictness,
    };
    use nervix_plexus::client_statement::{ClientStatement, parse_client_statement};
    use strum::IntoEnumIterator;

    use super::*;

    fn draft_error<T>(result: error_stack::Result<T, SchemaDraftError>) -> SchemaDraftError {
        result
            .err()
            .verified("the draft in this assertion has a required value missing or invalid")
            .current_context()
            .clone()
    }

    fn assert_canonical_round_trip(model: Model, if_not_exists: bool) {
        let model: Model<RequestedResourceVersion> = model.into();
        let statement = Statement::Create(CreateStatement::new(Box::new(model), if_not_exists));
        let source = statement
            .to_canonical_plexus()
            .assured("every completed current Model has a canonical command");
        let parsed = parse_client_statement(&source)
            .assured("the canonical command must parse back to the same Model");
        assert_eq!(parsed, ClientStatement::Server(statement));
    }

    #[test]
    fn all_scalar_and_nested_types_keep_order_and_exact_modifiers() {
        let mut fields = Vec::new();
        for (index, kind) in ScalarKind::ALL.into_iter().enumerate() {
            fields.push(SchemaFieldDraft {
                name: format!("field_{index}"),
                ty: SchemaTypeDraft {
                    scalar: Some(kind),
                    decimal: DecimalDigitsDraft {
                        precision: "40".to_string(),
                        scale: " 4 ".to_string(),
                    },
                    layers: Vec::new(),
                },
                optional: index % 2 == 0,
                sensitive: index % 3 == 0,
            });
        }
        fields.push(SchemaFieldDraft {
            name: "nested".to_string(),
            ty: SchemaTypeDraft {
                scalar: Some(ScalarKind::F32),
                decimal: DecimalDigitsDraft::default(),
                layers: vec![
                    CollectionLayer::Array {
                        length: "6".to_string(),
                    },
                    CollectionLayer::Vector,
                    CollectionLayer::Array {
                        length: "2".to_string(),
                    },
                ],
            },
            optional: true,
            sensitive: true,
        });
        let built = SchemaDraft {
            name: "complete".to_string(),
            if_not_exists: false,
            fields,
        }
        .build()
        .assured("every test field has a distinct valid name and a complete type");
        assert_eq!(built.fields.len(), ScalarKind::ALL.len() + 1);
        let decimal = built
            .fields
            .iter()
            .find(|field| ScalarKind::of(&field.ty) == Some(ScalarKind::Decimal))
            .assured("the DECIMAL kind built a field");
        assert_eq!(
            decimal.ty,
            ParseAsType::Decimal(
                DecimalType::new(40, 4).assured("forty digits, four after the point")
            )
        );
        assert_eq!(built.fields[0].name.as_str(), "field_0");
        assert!(built.fields[0].optional && built.fields[0].sensitive);
        assert_eq!(
            built
                .fields
                .last()
                .assured("the nested field was appended")
                .ty,
            ParseAsType::Array {
                element: Box::new(ParseAsType::Vec {
                    element: Box::new(ParseAsType::Array {
                        element: Box::new(ParseAsType::F32),
                        len: NonZeroU32::new(6).assured("six is nonzero"),
                    }),
                }),
                len: NonZeroU32::new(2).assured("two is nonzero"),
            }
        );
        assert_canonical_round_trip(Model::Schema(built), true);
    }

    #[test]
    fn each_wire_format_builds_its_own_model_with_every_type() {
        for format in [WireFormat::Json, WireFormat::Cbor, WireFormat::Avro] {
            let types = match format {
                WireFormat::Json => JsonType::iter()
                    .map(WireFieldType::Json)
                    .collect::<Vec<_>>(),
                WireFormat::Cbor => CborType::iter()
                    .map(WireFieldType::Cbor)
                    .collect::<Vec<_>>(),
                WireFormat::Avro => AvroType::scalar_variants()
                    .iter()
                    .cloned()
                    .chain([AvroType::array_of(AvroType::array_of(AvroType::Double))])
                    .map(WireFieldType::Avro)
                    .collect::<Vec<_>>(),
            };
            let fields = types
                .into_iter()
                .enumerate()
                .map(|(index, ty)| WireFieldDraft {
                    name: format!("field_{index}"),
                    ty: Some(ty),
                    optional: index % 2 == 0,
                })
                .collect();
            let draft = WireSchemaDraft {
                name: "shared".to_string(),
                if_not_exists: false,
                mode: Some(WireSchemaStrictness::Loose),
                fields,
            };
            let model = draft
                .build(format)
                .assured("the wire types belong to their selected format");
            assert_canonical_round_trip(model.clone(), true);
            match (format, model) {
                (WireFormat::Json, Model::WireJsonSchema(schema)) => {
                    assert_eq!(schema.fields.len(), JsonType::iter().count())
                }
                (WireFormat::Cbor, Model::WireCborSchema(schema)) => {
                    assert_eq!(schema.fields.len(), CborType::iter().count())
                }
                (WireFormat::Avro, Model::WireAvroSchema(schema)) => {
                    assert_eq!(schema.fields.len(), AvroType::scalar_variants().len() + 1)
                }
                _ => panic!("each format must keep its model identity"),
            }
        }
    }

    #[test]
    fn the_avro_form_wraps_its_item_type_in_arrays_it_keeps_across_picks() {
        let mut draft = WireSchemaDraft {
            name: "lists".to_string(),
            if_not_exists: false,
            mode: Some(WireSchemaStrictness::Strict),
            fields: vec![WireFieldDraft {
                name: "matrix".to_string(),
                ty: None,
                optional: false,
            }],
        };
        draft.push_field_array_layer(0);
        assert_eq!(draft.fields[0].ty, None);
        assert!(!draft.field_wraps_in_array(0));
        assert!(!draft.field_is_built_from(0, &WireFieldType::Avro(AvroType::Long)));

        draft.set_field_type(0, WireFieldType::Avro(AvroType::Long));
        draft.push_field_array_layer(0);
        draft.push_field_array_layer(0);
        assert_eq!(draft.field_array_layers(0), 2);
        draft.set_field_type(0, WireFieldType::Avro(AvroType::Double));
        let nested = AvroType::array_of(AvroType::array_of(AvroType::Double));
        assert_eq!(
            draft.fields[0].ty,
            Some(WireFieldType::Avro(nested.clone()))
        );
        assert!(
            draft.fields[0]
                .ty
                .as_ref()
                .assured("the field was given a type")
                .is_built_from(&WireFieldType::Avro(AvroType::Double))
        );

        draft.remove_field_array_layer(0);
        assert_eq!(draft.field_array_layers(0), 1);
        let model = draft
            .build(WireFormat::Avro)
            .assured("the field has a name and a complete AVRO type");
        let Model::WireAvroSchema(schema) = &model else {
            panic!("an AVRO draft builds an AVRO wire schema");
        };
        assert_eq!(schema.fields[0].ty, AvroType::array_of(AvroType::Double));
        assert_canonical_round_trip(model, false);

        draft.remove_field_array_layer(0);
        draft.remove_field_array_layer(0);
        assert_eq!(
            draft.fields[0].ty,
            Some(WireFieldType::Avro(AvroType::Double))
        );

        let mut json = WireSchemaDraft {
            fields: vec![WireFieldDraft {
                name: "items".to_string(),
                ty: Some(WireFieldType::Json(JsonType::Array)),
                optional: false,
            }],
            ..draft
        };
        json.push_field_array_layer(0);
        json.remove_field_array_layer(0);
        assert_eq!(
            json.fields[0].ty,
            Some(WireFieldType::Json(JsonType::Array))
        );
        assert_eq!(json.field_array_layers(0), 0);
        assert!(!json.field_wraps_in_array(0));
    }

    #[test]
    fn branch_limit_and_invalid_drafts_keep_exact_required_values() {
        let schema = SchemaName::parse("branch_key").assured("the test name is valid");
        let mut selected = SelectedReference::chosen(schema.clone());
        selected.invalidate();
        let mut parametrizer = ParametrizerDraft {
            name: "by_key".to_string(),
            schema: Some(selected),
            ttl: "5m".to_string(),
            max_branches: u64::MAX.to_string(),
            ..ParametrizerDraft::default()
        };
        assert_eq!(
            draft_error(parametrizer.build()),
            SchemaDraftError::SchemaReferenceChanged
        );
        parametrizer.schema = Some(SelectedReference::chosen(schema.clone()));
        let model = parametrizer
            .build()
            .assured("the selected schema and positive limit are valid");
        assert_eq!(model.schema, schema);
        assert_eq!(model.max_branches, NonZeroU64::MAX);
        assert_canonical_round_trip(Model::Parametrizer(model), false);
        parametrizer.max_branches.clear();
        assert_eq!(
            draft_error(parametrizer.build()),
            SchemaDraftError::MaxBranches
        );
        parametrizer.max_branches = "0".to_string();
        assert_eq!(
            draft_error(parametrizer.build()),
            SchemaDraftError::MaxBranches
        );
    }

    #[test]
    fn a_maximum_below_the_partition_count_is_refused_and_one_per_partition_is_kept() {
        let schema = SchemaName::parse("branch_key").assured("the test name is valid");
        let mut parametrizer = ParametrizerDraft {
            name: "by_key".to_string(),
            schema: Some(SelectedReference::chosen(schema)),
            ttl: "5m".to_string(),
            partitions: "4".to_string(),
            max_branches: "3".to_string(),
            ..ParametrizerDraft::default()
        };
        let error = draft_error(parametrizer.build());
        assert_eq!(
            error,
            SchemaDraftError::MaxBranchesBelowPartitions {
                partitions: std::num::NonZeroU16::new(4).assured("positive test count"),
            }
        );
        assert_eq!(
            error.to_string(),
            "Maximum branches must be at least the partition count, 4"
        );

        parametrizer.max_branches = "4".to_string();
        let model = parametrizer
            .build()
            .assured("every partition has room for one branch");
        assert_eq!(
            model.max_branches,
            NonZeroU64::new(4).assured("positive test maximum")
        );
        assert_canonical_round_trip(Model::Parametrizer(model), false);
    }

    #[test]
    fn parametrizer_partitions_default_to_one_and_keep_the_typed_count() {
        let schema = SchemaName::parse("branch_key").assured("the test name is valid");
        let mut parametrizer = ParametrizerDraft {
            name: "by_key".to_string(),
            schema: Some(SelectedReference::chosen(schema)),
            ttl: "5m".to_string(),
            max_branches: "10".to_string(),
            ..ParametrizerDraft::default()
        };
        assert_eq!(
            parametrizer.partitions_kind,
            ParametrizerPartitionsKind::Direct
        );
        assert_eq!(parametrizer.partitions, "1");
        let model = parametrizer
            .build()
            .assured("a new draft declares the default single partition");
        assert_eq!(model.partitions, nervix_models::ParametrizerPartitions::ONE);

        parametrizer.partitions = " 4 ".to_string();
        let model = parametrizer
            .build()
            .assured("four partitions are a valid count");
        assert_eq!(
            model.partitions,
            nervix_models::ParametrizerPartitions::Direct(
                std::num::NonZeroU16::new(4).assured("positive test count")
            )
        );
        assert_canonical_round_trip(Model::Parametrizer(model), false);

        for invalid in ["0", "65536", "", "four", "-1"] {
            parametrizer.partitions = invalid.to_string();
            assert_eq!(
                draft_error(parametrizer.build()),
                SchemaDraftError::Partitions,
                "{invalid:?} is not a partition count"
            );
        }
    }

    #[test]
    fn every_partition_declaration_builds_its_model_and_canonical_text() {
        let schema = SchemaName::parse("tenant_key").assured("the test name is valid");
        let mut parametrizer = ParametrizerDraft {
            name: "by_tenant".to_string(),
            schema: Some(SelectedReference::chosen(schema)),
            ttl: "5m".to_string(),
            partitions: "65535".to_string(),
            max_branches: "65535".to_string(),
            ..ParametrizerDraft::default()
        };
        let largest = NonZeroU16::MAX;
        for (kind, declaration, written) in [
            (
                ParametrizerPartitionsKind::Direct,
                ParametrizerPartitions::Direct(largest),
                "PARTITIONS 65535",
            ),
            (
                ParametrizerPartitionsKind::Inherited,
                ParametrizerPartitions::Inherited,
                "PARTITIONS INHERITED",
            ),
            (
                ParametrizerPartitionsKind::InheritedGrouped,
                ParametrizerPartitions::InheritedGrouped(largest),
                "PARTITIONS 65535 INHERITED",
            ),
        ] {
            parametrizer.partitions_kind = kind;
            let model = parametrizer
                .build()
                .assured("the largest count fits an equal maximum");
            assert_eq!(model.partitions, declaration);
            assert_eq!(
                model
                    .to_canonical_plexus()
                    .assured("a complete parametrizer has a canonical command"),
                format!(
                    "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m {written} MAX \
                     BRANCHES 65535 EVICT LRU;"
                )
            );
            assert_canonical_round_trip(Model::Parametrizer(model), false);
        }

        // A grouped declaration of one partition still writes its count, unlike the direct one.
        parametrizer.partitions = "1".to_string();
        let grouped = parametrizer
            .build()
            .assured("one partition fits any maximum");
        assert_eq!(
            grouped
                .to_canonical_plexus()
                .assured("a complete parametrizer has a canonical command"),
            "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 1 INHERITED MAX \
             BRANCHES 65535 EVICT LRU;"
        );
    }

    #[test]
    fn only_a_count_the_declaration_writes_is_held_to_the_branch_maximum() {
        let schema = SchemaName::parse("tenant_key").assured("the test name is valid");
        let mut parametrizer = ParametrizerDraft {
            name: "by_tenant".to_string(),
            schema: Some(SelectedReference::chosen(schema)),
            ttl: "5m".to_string(),
            partitions: "8".to_string(),
            max_branches: "3".to_string(),
            ..ParametrizerDraft::default()
        };
        let eight = NonZeroU16::new(8).assured("positive test count");
        for kind in [
            ParametrizerPartitionsKind::Direct,
            ParametrizerPartitionsKind::InheritedGrouped,
        ] {
            parametrizer.partitions_kind = kind;
            assert_eq!(
                draft_error(parametrizer.build()),
                SchemaDraftError::MaxBranchesBelowPartitions { partitions: eight },
                "{kind:?} declares eight partitions for three branches"
            );
        }

        parametrizer.partitions_kind = ParametrizerPartitionsKind::Inherited;
        let inherited = parametrizer
            .build()
            .assured("an inherited count is observed after the commit");
        assert_eq!(inherited.partitions, ParametrizerPartitions::Inherited);
        assert_eq!(
            inherited.max_branches,
            NonZeroU64::new(3).assured("positive test maximum")
        );
        // The inherited declaration never reads the typed count, so no count can refuse it.
        for unread in ["0", "65536", "", "four"] {
            parametrizer.partitions = unread.to_string();
            assert_eq!(
                parametrizer
                    .build()
                    .assured("an inherited declaration writes no count"),
                inherited,
                "{unread:?} is not read"
            );
        }
        parametrizer.partitions_kind = ParametrizerPartitionsKind::InheritedGrouped;
        assert_eq!(
            draft_error(parametrizer.build()),
            SchemaDraftError::Partitions,
            "a grouped declaration reads the count it writes"
        );
    }

    #[test]
    fn bolero_parametrizer_drafts_preserve_every_partition_declaration() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary =
                    nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Plexus);
                let parametrizer = arbitrary.create_parametrizer();
                let declared = parametrizer.partitions.declared_count();
                // A declaration that writes no count leaves whatever was typed unread.
                let partitions = match declared {
                    Some(count) => count.to_string(),
                    None => arbitrary.positive_u64().to_string(),
                };
                let draft = ParametrizerDraft {
                    name: parametrizer.name.as_str().to_string(),
                    if_not_exists: arbitrary.entropy().flag(),
                    schema: Some(SelectedReference::chosen(parametrizer.schema.clone())),
                    ttl: parametrizer.ttl.clone(),
                    partitions_kind: ParametrizerPartitionsKind::from(parametrizer.partitions),
                    partitions,
                    max_branches: parametrizer.max_branches.to_string(),
                };
                if let Some(count) = declared
                    && parametrizer.max_branches.get() < u64::from(count.get())
                {
                    assert_eq!(
                        draft_error(draft.build()),
                        SchemaDraftError::MaxBranchesBelowPartitions { partitions: count },
                        "a declared count above the maximum is refused, as registry validation \
                         refuses it"
                    );
                    return;
                }
                assert_eq!(
                    draft
                        .build()
                        .assured("valid names, a TTL and a count within its maximum complete it"),
                    parametrizer
                );
                assert_canonical_round_trip(Model::Parametrizer(parametrizer), draft.if_not_exists);
            });
    }

    #[test]
    fn missing_types_modes_and_duplicate_names_do_not_become_models() {
        let mut schema = SchemaDraft {
            name: "record".to_string(),
            fields: vec![SchemaFieldDraft {
                name: "same".to_string(),
                ty: SchemaTypeDraft {
                    scalar: Some(ScalarKind::U32),
                    ..SchemaTypeDraft::default()
                },
                ..SchemaFieldDraft::default()
            }],
            ..SchemaDraft::default()
        };
        schema.fields.push(schema.fields[0].clone());
        assert_eq!(
            draft_error(schema.build()),
            SchemaDraftError::DuplicateField {
                name: FieldName::parse("same").assured("the test field name is valid"),
            }
        );
        schema.fields.pop();
        schema.fields[0].ty.scalar = None;
        assert_eq!(
            draft_error(schema.build()),
            SchemaDraftError::FieldTypeRequired { field: 1 }
        );

        let wire = WireSchemaDraft {
            name: "wire".to_string(),
            fields: vec![WireFieldDraft {
                name: "value".to_string(),
                ty: Some(WireFieldType::Json(JsonType::String)),
                optional: false,
            }],
            ..WireSchemaDraft::default()
        };
        assert_eq!(
            draft_error(wire.build(WireFormat::Json)),
            SchemaDraftError::WireModeRequired
        );
    }

    #[test]
    fn a_decimal_type_needs_digits_a_decimal_declares() {
        let mut decimal = SchemaTypeDraft {
            scalar: Some(ScalarKind::Decimal),
            decimal: DecimalDigitsDraft::default(),
            layers: vec![CollectionLayer::Vector],
        };
        for (precision, scale) in [
            ("", ""),
            ("0", "0"),
            ("77", "0"),
            ("10", "11"),
            ("ten", "2"),
        ] {
            decimal.decimal = DecimalDigitsDraft {
                precision: precision.to_string(),
                scale: scale.to_string(),
            };
            assert_eq!(
                draft_error(decimal.build(3)),
                SchemaDraftError::DecimalDigits { field: 3 },
                "DECIMAL<{precision}, {scale}>"
            );
        }
        decimal.decimal = DecimalDigitsDraft {
            precision: "76".to_string(),
            scale: "76".to_string(),
        };
        assert_eq!(
            decimal
                .build(3)
                .assured("76 digits, all after the point, are digits"),
            ParseAsType::Vec {
                element: Box::new(ParseAsType::Decimal(
                    DecimalType::new(76, 76).assured("valid digits")
                )),
            }
        );
    }

    #[test]
    fn incomplete_collection_wire_and_branch_choices_remain_explicit_errors() {
        let mut collection = SchemaTypeDraft {
            scalar: Some(ScalarKind::U32),
            decimal: DecimalDigitsDraft::default(),
            layers: vec![CollectionLayer::Array {
                length: "0".to_string(),
            }],
        };
        assert_eq!(
            draft_error(collection.build(1)),
            SchemaDraftError::ArrayLength { field: 1, layer: 1 }
        );
        collection.layers[0] = CollectionLayer::Array {
            length: "2147483648".to_string(),
        };
        assert_eq!(
            draft_error(collection.build(1)),
            SchemaDraftError::ArrayLength { field: 1, layer: 1 }
        );

        let schema = SchemaDraft {
            name: "record".to_string(),
            ..SchemaDraft::default()
        };
        assert_eq!(
            draft_error(schema.build()),
            SchemaDraftError::FieldsRequired
        );

        let mut wire = WireSchemaDraft {
            name: "wire".to_string(),
            mode: Some(WireSchemaStrictness::Strict),
            ..WireSchemaDraft::default()
        };
        assert_eq!(
            draft_error(wire.build(WireFormat::Json)),
            SchemaDraftError::FieldsRequired
        );
        wire.fields.push(WireFieldDraft {
            name: "payload".to_string(),
            ty: Some(WireFieldType::Json(JsonType::String)),
            optional: false,
        });
        assert_eq!(
            draft_error(wire.build(WireFormat::Avro)),
            SchemaDraftError::FieldTypeRequired { field: 1 }
        );
        wire.fields.push(wire.fields[0].clone());
        assert_eq!(
            draft_error(wire.build(WireFormat::Json)),
            SchemaDraftError::DuplicateField {
                name: FieldName::parse("payload").assured("valid field name"),
            }
        );

        let mut parametrizer = ParametrizerDraft {
            name: "by_tenant".to_string(),
            ..ParametrizerDraft::default()
        };
        assert_eq!(
            draft_error(parametrizer.build()),
            SchemaDraftError::SchemaReferenceRequired
        );
        parametrizer.schema = Some(SelectedReference::chosen(
            SchemaName::parse("tenant_key").assured("valid schema name"),
        ));
        assert_eq!(
            draft_error(parametrizer.build()),
            SchemaDraftError::TtlRequired
        );
    }

    #[test]
    fn ordered_schema_edits_keep_nested_types_and_ignore_stale_field_callbacks() {
        let mut draft = SchemaDraft {
            name: "ordered".to_string(),
            fields: vec![SchemaFieldDraft::default(); 3],
            ..SchemaDraft::default()
        };
        for (index, name) in ["first", "second", "third"].into_iter().enumerate() {
            draft.set_field_name(index, name.to_string());
            draft.set_field_scalar(index, ScalarKind::U32);
        }
        draft.move_field_up(2);
        draft.move_field_down(0);
        draft.remove_field(2);
        draft.push_field_layer(0, CollectionLayer::Vector);
        draft.remove_field_layer(0, 0);
        draft.push_field_layer(0, CollectionLayer::Vector);
        draft.push_field_layer(
            0,
            CollectionLayer::Array {
                length: String::new(),
            },
        );
        draft.set_array_length(0, 1, "3".to_string());
        draft.set_field_optional(1, true);
        draft.set_field_sensitive(1, true);

        let snapshot = draft.clone();
        draft.move_field_up(0);
        draft.move_field_down(usize::MAX);
        draft.remove_field(usize::MAX);
        draft.set_field_name(usize::MAX, "stale".to_string());
        draft.set_field_scalar(usize::MAX, ScalarKind::String);
        draft.push_field_layer(usize::MAX, CollectionLayer::Vector);
        draft.set_array_length(0, 0, "99".to_string());
        draft.remove_field_layer(0, usize::MAX);
        draft.set_field_optional(usize::MAX, false);
        draft.set_field_sensitive(usize::MAX, false);
        assert_eq!(draft, snapshot);

        let model = draft
            .build()
            .assured("the edited fields have names and scalar types");
        assert_eq!(
            model
                .fields
                .iter()
                .map(|field| field.name.as_ref())
                .collect::<Vec<_>>(),
            ["third", "first"]
        );
        assert_eq!(
            model.fields[0].ty,
            ParseAsType::Array {
                element: Box::new(ParseAsType::Vec {
                    element: Box::new(ParseAsType::U32),
                }),
                len: NonZeroU32::new(3).assured("three is positive"),
            }
        );
        assert!(model.fields[1].optional);
        assert!(model.fields[1].sensitive);
        assert_canonical_round_trip(Model::Schema(model), false);
    }

    #[test]
    fn ordered_wire_edits_keep_field_identity_and_ignore_stale_field_callbacks() {
        let mut draft = WireSchemaDraft {
            name: "ordered_wire".to_string(),
            mode: Some(WireSchemaStrictness::Strict),
            fields: vec![WireFieldDraft::default(); 3],
            ..WireSchemaDraft::default()
        };
        for (index, name) in ["first", "second", "third"].into_iter().enumerate() {
            draft.set_field_name(index, name.to_string());
            draft.set_field_type(index, WireFieldType::Json(JsonType::String));
        }
        draft.move_field_down(0);
        draft.move_field_up(2);
        draft.remove_field(1);
        draft.set_field_optional(0, true);

        let snapshot = draft.clone();
        draft.move_field_up(0);
        draft.move_field_down(usize::MAX);
        draft.remove_field(usize::MAX);
        draft.set_field_name(usize::MAX, "stale".to_string());
        draft.set_field_type(usize::MAX, WireFieldType::Json(JsonType::String));
        draft.set_field_optional(usize::MAX, false);
        draft.push_field_array_layer(usize::MAX);
        draft.remove_field_array_layer(usize::MAX);
        assert_eq!(draft, snapshot);
        assert!(!draft.field_is_built_from(usize::MAX, &WireFieldType::Json(JsonType::String)));
        assert!(!draft.field_wraps_in_array(usize::MAX));
        assert_eq!(draft.field_array_layers(usize::MAX), 0);

        let model = draft
            .build(WireFormat::Json)
            .assured("the edited wire fields have types");
        let Model::WireJsonSchema(schema) = &model else {
            panic!("the selected JSON format keeps its model identity");
        };
        assert_eq!(
            schema
                .fields
                .iter()
                .map(|field| field.name.as_ref())
                .collect::<Vec<_>>(),
            ["second", "first"]
        );
        assert!(schema.fields[0].optional);
        assert_canonical_round_trip(model, false);
    }
}
