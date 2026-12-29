//! BigQuery `tables.get` metadata verification and self-contained proto2 descriptor synthesis.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Parsing BigQuery REST `tables.get` JSON responses, verifying the table kind,
//!   column names, unmapped column omission rules, recursive scalar/list/struct compatibility
//!   against the projected Arrow schema, and building a self-contained proto2 `DescriptorProto`
//!   containing only mapped columns.
//! - **Depends on.** Arrow schema types, `prost-types`, driver-free BigQuery declarations, and
//!   `serde`.
//! - **Must not know.** Network transports, row encoding buffers, retries or runtime batches.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns BigQuery table schema verification and proto2 descriptor synthesis"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use arrow_schema::{DataType, Field, Schema};
use error_stack::Report;
use nervix_connector::SqlDecimalDigits;
use nervix_connector_bigquery_declarations as bigquery_decl;
use prost_types::{
    DescriptorProto, FieldDescriptorProto,
    field_descriptor_proto::{Label, Type as ProtoType},
};
use serde::Deserialize;
use thiserror::Error;

/// BigQuery's documented maximum nesting depth for `RECORD`/`STRUCT` columns.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "BigQuery enforces a maximum of 15 levels of nested RECORD/STRUCT fields"
    )
)]
pub(crate) const MAX_RECORD_DEPTH: usize = 15;

/// Default precision and scale of an unparameterized BigQuery `NUMERIC` column.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "BigQuery defines unparameterized NUMERIC as precision 38, scale 9"
    )
)]
const DEFAULT_NUMERIC_PRECISION: u16 = 38;
const DEFAULT_NUMERIC_SCALE: i16 = 9;

/// Default precision and scale of an unparameterized BigQuery `BIGNUMERIC` column.
///
/// BigQuery `BIGNUMERIC` supports 38 full integer digits and 38 fractional digits (up to 76 total
/// full digits in parameterized form `BIGNUMERIC(76, 38)`).
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "BigQuery defines parameterized BIGNUMERIC precision up to 76 digits"
    )
)]
const DEFAULT_BIGNUMERIC_PRECISION: u16 = 76;
const DEFAULT_BIGNUMERIC_SCALE: i16 = 38;

/// The REST `tables.get` JSON payload subset inspected by the BigQuery emitter.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct TableMetadata {
    #[serde(rename = "type")]
    pub(crate) kind: Option<String>,
    pub(crate) schema: Option<TableSchemaJson>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct TableSchemaJson {
    #[serde(default)]
    pub(crate) fields: Vec<TableFieldJson>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct TableFieldJson {
    pub(crate) name: String,
    #[serde(rename = "type")]
    pub(crate) field_type: String,
    #[serde(default)]
    pub(crate) mode: Option<String>,
    #[serde(default)]
    pub(crate) fields: Vec<TableFieldJson>,
    #[serde(rename = "maxLength", default)]
    pub(crate) max_length: Option<String>,
    #[serde(default)]
    pub(crate) precision: Option<String>,
    #[serde(default)]
    pub(crate) scale: Option<String>,
    #[serde(rename = "defaultValueExpression", default)]
    pub(crate) default_value_expression: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColumnMode {
    Nullable,
    Required,
    Repeated,
}

impl TableFieldJson {
    fn parsed_mode(&self) -> Result<ColumnMode, TableSchemaError> {
        match self.mode.as_deref().map(str::to_ascii_uppercase).as_deref() {
            None | Some("") | Some("NULLABLE") => Ok(ColumnMode::Nullable),
            Some("REQUIRED") => Ok(ColumnMode::Required),
            Some("REPEATED") => Ok(ColumnMode::Repeated),
            Some(other) => Err(TableSchemaError::UnsupportedColumnMode {
                column: self.name.clone(),
                mode: other.to_owned(),
            }),
        }
    }

    fn normalized_type(&self) -> String {
        self.field_type.to_ascii_uppercase()
    }

    fn allows_omission(&self) -> Result<bool, TableSchemaError> {
        match self.parsed_mode()? {
            ColumnMode::Nullable | ColumnMode::Repeated => Ok(true),
            ColumnMode::Required => Ok(self
                .default_value_expression
                .as_deref()
                .is_some_and(|expr| !expr.trim().is_empty())),
        }
    }

    fn parse_max_length(&self) -> Result<Option<usize>, TableSchemaError> {
        let Some(raw) = self.max_length.as_deref() else {
            return Ok(None);
        };
        let parsed =
            raw.parse::<usize>()
                .map_err(|_| TableSchemaError::InvalidColumnConstraint {
                    column: self.name.clone(),
                    detail: format!("invalid maxLength '{raw}'"),
                })?;
        Ok(Some(parsed))
    }

    fn parse_decimal_digits(
        &self,
        is_bignumeric: bool,
    ) -> Result<SqlDecimalDigits, TableSchemaError> {
        let default_precision = if is_bignumeric {
            DEFAULT_BIGNUMERIC_PRECISION
        } else {
            DEFAULT_NUMERIC_PRECISION
        };
        let default_scale = if is_bignumeric {
            DEFAULT_BIGNUMERIC_SCALE
        } else {
            DEFAULT_NUMERIC_SCALE
        };
        let precision = match self.precision.as_deref() {
            Some(raw) => {
                raw.parse::<u16>()
                    .map_err(|_| TableSchemaError::InvalidColumnConstraint {
                        column: self.name.clone(),
                        detail: format!("invalid precision '{raw}'"),
                    })?
            }
            None => default_precision,
        };
        let scale = match self.scale.as_deref() {
            Some(raw) => {
                raw.parse::<i16>()
                    .map_err(|_| TableSchemaError::InvalidColumnConstraint {
                        column: self.name.clone(),
                        detail: format!("invalid scale '{raw}'"),
                    })?
            }
            None => default_scale,
        };
        if scale < 0 || i32::from(scale) > i32::from(precision) {
            return Err(TableSchemaError::InvalidColumnConstraint {
                column: self.name.clone(),
                detail: format!("invalid decimal precision {precision} and scale {scale}"),
            });
        }
        Ok(SqlDecimalDigits { precision, scale })
    }
}

/// Why a BigQuery table's schema cannot accept the emitter's mapped Arrow columns.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "schema verification produces a typed incompatibility without quoting row values"
    )
)]
pub(crate) enum TableSchemaError {
    #[error("BigQuery destination has type '{kind}', expected 'TABLE'")]
    NotATable { kind: String },
    #[error("BigQuery table metadata contains no schema")]
    MissingSchema,
    #[error("mapped column count {mapped} does not match Arrow schema width {arrow}")]
    ColumnCountMismatch { mapped: usize, arrow: usize },
    #[error("BigQuery column name '{column}' is reserved or invalid")]
    InvalidColumnName { column: String },
    #[error(
        "BigQuery mapped column '{column}' collides case-insensitively with another mapped column"
    )]
    DuplicateMappedColumn { column: String },
    #[error(
        "BigQuery table schema has duplicate column '{column}' under case-insensitive matching"
    )]
    DuplicateTableColumn { column: String },
    #[error("BigQuery table has no column named '{column}'")]
    UnknownColumn { column: String },
    #[error("unmapped REQUIRED BigQuery column '{column}' has no defaultValueExpression")]
    UnmappedRequiredColumn { column: String },
    #[error("BigQuery column '{column}' has unsupported mode '{mode}'")]
    UnsupportedColumnMode { column: String, mode: String },
    #[error("BigQuery column '{column}' has invalid metadata constraint: {detail}")]
    InvalidColumnConstraint { column: String, detail: String },
    #[error(
        "BigQuery column '{column}' has type '{actual}' (mode '{mode}') which is incompatible \
         with mapped Plexus type {expected}"
    )]
    IncompatibleType {
        column: String,
        expected: String,
        actual: String,
        mode: String,
    },
    #[error(
        "optional list column '{column}' cannot map to a bare REPEATED column; BigQuery requires \
         a NULLABLE STRUCT<items ARRAY<...>>"
    )]
    OptionalListOnBareRepeated { column: String },
    #[error(
        "list wrapper column '{column}' must be a RECORD/STRUCT with exactly one REPEATED field \
         named 'items'"
    )]
    InvalidListWrapper { column: String },
    #[error(
        "BigQuery column '{column}' exceeds the maximum {MAX_RECORD_DEPTH} nested RECORD/STRUCT \
         levels"
    )]
    RecordDepthExceeded { column: String },
}

/// Exact compiled scalar encoding target for one leaf column or list element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScalarTarget {
    Bool,
    Int64,
    Float64,
    String { max_length: Option<usize> },
    Bytes { max_length: Option<usize> },
    TimestampMicros,
    NumericFromU64 { digits: SqlDecimalDigits },
    NumericFromDecimal { digits: SqlDecimalDigits },
}

impl ScalarTarget {
    fn proto_type(self) -> ProtoType {
        match self {
            Self::Bool => ProtoType::Bool,
            Self::Int64 | Self::TimestampMicros => ProtoType::Int64,
            Self::Float64 => ProtoType::Double,
            Self::String { .. } | Self::NumericFromU64 { .. } | Self::NumericFromDecimal { .. } => {
                ProtoType::String
            }
            Self::Bytes { .. } => ProtoType::Bytes,
        }
    }
}

/// Recursive encoding plan for one column or nested list element.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ValuePlan {
    Scalar(ScalarTarget),
    /// Direct repeated field (used for a required top-level list).
    Repeated {
        fixed_len: Option<usize>,
        element: Box<ElementPlan>,
    },
    /// A `RECORD`/`STRUCT` with one `REPEATED` field named `items` (field tag 1), used for an
    /// optional top-level list or any list nested inside another list.
    WrappedList {
        fixed_len: Option<usize>,
        items_field_number: u32,
        element: Box<ElementPlan>,
    },
}

/// Element encoding inside a `REPEATED` field (never null in BigQuery arrays).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ElementPlan {
    Scalar(ScalarTarget),
    /// Nested list wrapped in a `RECORD`/`STRUCT` containing one `REPEATED` `items` field.
    WrappedList {
        fixed_len: Option<usize>,
        items_field_number: u32,
        element: Box<ElementPlan>,
    },
}

/// Compiled mapping for one top-level mapped Arrow column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnPlan {
    /// Operator-written external column name (used in diagnostics as `bigquery.<name>`).
    pub(crate) mapped_name: String,
    /// Exact column name reported by BigQuery `tables.get` (used in `DescriptorProto`).
    pub(crate) table_name: String,
    /// Proto2 field tag number (1-based) in the root `Row` message.
    pub(crate) field_number: u32,
    /// Whether BigQuery marks this top-level column as `REQUIRED`.
    pub(crate) required: bool,
    /// How values of this column are validated and encoded.
    pub(crate) value: ValuePlan,
}

/// Verified BigQuery table schema paired with its self-contained proto2 `DescriptorProto`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CompiledTableSchema {
    pub(crate) descriptor: DescriptorProto,
    pub(crate) columns: Vec<ColumnPlan>,
}

struct DescriptorBuilder {
    nested_types: Vec<DescriptorProto>,
}

impl DescriptorBuilder {
    fn new() -> Self {
        Self {
            nested_types: Vec::new(),
        }
    }

    fn allocate_wrapper(&mut self, items_name: &str, element_proto: ProtoFieldSpec) -> String {
        let index = self.nested_types.len() + 1;
        let short_name = format!("Nested_{index}");
        let field = FieldDescriptorProto {
            name: Some(items_name.to_owned()),
            number: Some(1),
            label: Some(Label::Repeated.into()),
            r#type: Some(element_proto.proto_type.into()),
            type_name: element_proto.type_name,
            ..FieldDescriptorProto::default()
        };
        self.nested_types.push(DescriptorProto {
            name: Some(short_name.clone()),
            field: vec![field],
            ..DescriptorProto::default()
        });
        format!(".Row.{short_name}")
    }
}

struct ProtoFieldSpec {
    proto_type: ProtoType,
    type_name: Option<String>,
}

impl CompiledTableSchema {
    /// Verifies `metadata` against the emitter's mapped `target_columns` and projected Arrow
    /// `arrow_schema`, returning the compiled encoder plan and self-contained proto2 descriptor.
    pub(crate) fn compile(
        metadata: &TableMetadata,
        target_columns: &[String],
        arrow_schema: &Schema,
    ) -> Result<Self, Report<TableSchemaError>> {
        let kind = metadata.kind.as_deref().unwrap_or("");
        if !kind.eq_ignore_ascii_case("TABLE") {
            return Err(Report::new(TableSchemaError::NotATable {
                kind: kind.to_owned(),
            }));
        }
        let table_schema = metadata
            .schema
            .as_ref()
            .ok_or_else(|| Report::new(TableSchemaError::MissingSchema))?;
        if target_columns.len() != arrow_schema.fields().len() {
            return Err(Report::new(TableSchemaError::ColumnCountMismatch {
                mapped: target_columns.len(),
                arrow: arrow_schema.fields().len(),
            }));
        }

        // Index table columns case-insensitively.
        let mut table_fields_by_lower: BTreeMap<String, &TableFieldJson> = BTreeMap::new();
        for field in &table_schema.fields {
            let lower = field.name.to_ascii_lowercase();
            if table_fields_by_lower.insert(lower, field).is_some() {
                return Err(Report::new(TableSchemaError::DuplicateTableColumn {
                    column: field.name.clone(),
                }));
            }
        }

        let mut mapped_lower: BTreeSet<String> = BTreeSet::new();
        let mut builder = DescriptorBuilder::new();
        let mut root_fields = Vec::with_capacity(target_columns.len());
        let mut columns = Vec::with_capacity(target_columns.len());

        for (index, mapped_name) in target_columns.iter().enumerate() {
            if !bigquery_decl::is_valid_column_name(mapped_name)
                || bigquery_decl::is_reserved_pseudocolumn(mapped_name)
            {
                return Err(Report::new(TableSchemaError::InvalidColumnName {
                    column: mapped_name.clone(),
                }));
            }
            let lower = mapped_name.to_ascii_lowercase();
            if !mapped_lower.insert(lower.clone()) {
                return Err(Report::new(TableSchemaError::DuplicateMappedColumn {
                    column: mapped_name.clone(),
                }));
            }
            let table_field = table_fields_by_lower.get(&lower).copied().ok_or_else(|| {
                Report::new(TableSchemaError::UnknownColumn {
                    column: mapped_name.clone(),
                })
            })?;
            let arrow_field = arrow_schema.field(index);
            let field_number = u32::try_from(index + 1).map_err(|_| {
                Report::new(TableSchemaError::InvalidColumnConstraint {
                    column: mapped_name.clone(),
                    detail: "too many mapped columns for protobuf tags".to_owned(),
                })
            })?;
            let (value_plan, label, proto_spec) =
                compile_top_level_column(mapped_name, arrow_field, table_field, &mut builder)?;
            let required = table_field.parsed_mode()? == ColumnMode::Required;
            root_fields.push(FieldDescriptorProto {
                name: Some(table_field.name.clone()),
                number: Some(i32::try_from(field_number).unwrap_or(i32::MAX)),
                label: Some(label.into()),
                r#type: Some(proto_spec.proto_type.into()),
                type_name: proto_spec.type_name,
                ..FieldDescriptorProto::default()
            });
            columns.push(ColumnPlan {
                mapped_name: mapped_name.clone(),
                table_name: table_field.name.clone(),
                field_number,
                required,
                value: value_plan,
            });
        }

        // Check every unmapped top-level column allows omission by BigQuery's rules.
        for field in &table_schema.fields {
            let lower = field.name.to_ascii_lowercase();
            if !mapped_lower.contains(&lower) && !field.allows_omission()? {
                return Err(Report::new(TableSchemaError::UnmappedRequiredColumn {
                    column: field.name.clone(),
                }));
            }
        }

        let descriptor = DescriptorProto {
            name: Some("Row".to_owned()),
            field: root_fields,
            nested_type: builder.nested_types,
            ..DescriptorProto::default()
        };
        Ok(Self {
            descriptor,
            columns,
        })
    }
}

fn compile_top_level_column(
    column: &str,
    arrow_field: &Field,
    table_field: &TableFieldJson,
    builder: &mut DescriptorBuilder,
) -> Result<(ValuePlan, Label, ProtoFieldSpec), Report<TableSchemaError>> {
    match arrow_field.data_type() {
        DataType::List(item) => compile_top_level_list(
            column,
            arrow_field.is_nullable(),
            None,
            item.as_ref(),
            table_field,
            builder,
        ),
        DataType::FixedSizeList(item, fixed_len) => {
            let fixed_len = usize::try_from(*fixed_len).map_err(|_| {
                Report::new(TableSchemaError::InvalidColumnConstraint {
                    column: column.to_owned(),
                    detail: format!("negative fixed list length {fixed_len}"),
                })
            })?;
            compile_top_level_list(
                column,
                arrow_field.is_nullable(),
                Some(fixed_len),
                item.as_ref(),
                table_field,
                builder,
            )
        }
        other => {
            let mode = table_field.parsed_mode()?;
            if mode == ColumnMode::Repeated {
                return Err(Report::new(TableSchemaError::IncompatibleType {
                    column: column.to_owned(),
                    expected: format!("{other:?}"),
                    actual: table_field.field_type.clone(),
                    mode: "REPEATED".to_owned(),
                }));
            }
            let target = compile_scalar(column, other, table_field)?;
            Ok((
                ValuePlan::Scalar(target),
                Label::Optional,
                ProtoFieldSpec {
                    proto_type: target.proto_type(),
                    type_name: None,
                },
            ))
        }
    }
}

fn compile_top_level_list(
    column: &str,
    nullable: bool,
    fixed_len: Option<usize>,
    item_field: &Field,
    table_field: &TableFieldJson,
    builder: &mut DescriptorBuilder,
) -> Result<(ValuePlan, Label, ProtoFieldSpec), Report<TableSchemaError>> {
    let mode = table_field.parsed_mode()?;
    if nullable {
        if mode == ColumnMode::Repeated {
            return Err(Report::new(TableSchemaError::OptionalListOnBareRepeated {
                column: column.to_owned(),
            }));
        }
        if mode == ColumnMode::Required {
            return Err(Report::new(TableSchemaError::IncompatibleType {
                column: column.to_owned(),
                expected: "optional list (NULLABLE STRUCT<items ARRAY<...>>)".to_owned(),
                actual: table_field.field_type.clone(),
                mode: "REQUIRED".to_owned(),
            }));
        }
        let (element_plan, items_name, element_proto) =
            compile_wrapped_record(column, item_field, table_field, 1, builder)?;
        let type_name = builder.allocate_wrapper(&items_name, element_proto);
        Ok((
            ValuePlan::WrappedList {
                fixed_len,
                items_field_number: 1,
                element: Box::new(element_plan),
            },
            Label::Optional,
            ProtoFieldSpec {
                proto_type: ProtoType::Message,
                type_name: Some(type_name),
            },
        ))
    } else {
        if mode != ColumnMode::Repeated {
            return Err(Report::new(TableSchemaError::IncompatibleType {
                column: column.to_owned(),
                expected: "required list (REPEATED column)".to_owned(),
                actual: table_field.field_type.clone(),
                mode: table_field
                    .mode
                    .clone()
                    .unwrap_or_else(|| "NULLABLE".to_owned()),
            }));
        }
        let (element_plan, element_proto) =
            compile_repeated_element(column, item_field, table_field, 0, builder)?;
        Ok((
            ValuePlan::Repeated {
                fixed_len,
                element: Box::new(element_plan),
            },
            Label::Repeated,
            element_proto,
        ))
    }
}

fn compile_wrapped_record(
    column: &str,
    item_field: &Field,
    record_field: &TableFieldJson,
    record_depth: usize,
    builder: &mut DescriptorBuilder,
) -> Result<(ElementPlan, String, ProtoFieldSpec), Report<TableSchemaError>> {
    if record_depth > MAX_RECORD_DEPTH {
        return Err(Report::new(TableSchemaError::RecordDepthExceeded {
            column: column.to_owned(),
        }));
    }
    let normalized = record_field.normalized_type();
    if normalized != "RECORD" && normalized != "STRUCT" {
        return Err(Report::new(TableSchemaError::InvalidListWrapper {
            column: column.to_owned(),
        }));
    }
    if record_field.fields.len() != 1 {
        return Err(Report::new(TableSchemaError::InvalidListWrapper {
            column: column.to_owned(),
        }));
    }
    let items_field = &record_field.fields[0];
    if !items_field.name.eq_ignore_ascii_case("items")
        || items_field.parsed_mode()? != ColumnMode::Repeated
    {
        return Err(Report::new(TableSchemaError::InvalidListWrapper {
            column: column.to_owned(),
        }));
    }
    let (element_plan, element_proto) =
        compile_repeated_element(column, item_field, items_field, record_depth, builder)?;
    Ok((element_plan, items_field.name.clone(), element_proto))
}

fn compile_repeated_element(
    column: &str,
    item_field: &Field,
    repeated_field: &TableFieldJson,
    record_depth: usize,
    builder: &mut DescriptorBuilder,
) -> Result<(ElementPlan, ProtoFieldSpec), Report<TableSchemaError>> {
    match item_field.data_type() {
        DataType::List(inner) => {
            let (inner_plan, items_name, inner_proto) = compile_wrapped_record(
                column,
                inner.as_ref(),
                repeated_field,
                record_depth + 1,
                builder,
            )?;
            let type_name = builder.allocate_wrapper(&items_name, inner_proto);
            Ok((
                ElementPlan::WrappedList {
                    fixed_len: None,
                    items_field_number: 1,
                    element: Box::new(inner_plan),
                },
                ProtoFieldSpec {
                    proto_type: ProtoType::Message,
                    type_name: Some(type_name),
                },
            ))
        }
        DataType::FixedSizeList(inner, fixed_len) => {
            let fixed_len = usize::try_from(*fixed_len).map_err(|_| {
                Report::new(TableSchemaError::InvalidColumnConstraint {
                    column: column.to_owned(),
                    detail: format!("negative fixed list length {fixed_len}"),
                })
            })?;
            let (inner_plan, items_name, inner_proto) = compile_wrapped_record(
                column,
                inner.as_ref(),
                repeated_field,
                record_depth + 1,
                builder,
            )?;
            let type_name = builder.allocate_wrapper(&items_name, inner_proto);
            Ok((
                ElementPlan::WrappedList {
                    fixed_len: Some(fixed_len),
                    items_field_number: 1,
                    element: Box::new(inner_plan),
                },
                ProtoFieldSpec {
                    proto_type: ProtoType::Message,
                    type_name: Some(type_name),
                },
            ))
        }
        other => {
            let target = compile_scalar(column, other, repeated_field)?;
            Ok((
                ElementPlan::Scalar(target),
                ProtoFieldSpec {
                    proto_type: target.proto_type(),
                    type_name: None,
                },
            ))
        }
    }
}

fn compile_scalar(
    column: &str,
    arrow_type: &DataType,
    table_field: &TableFieldJson,
) -> Result<ScalarTarget, Report<TableSchemaError>> {
    let bq_type = table_field.normalized_type();
    let mismatch = || {
        Report::new(TableSchemaError::IncompatibleType {
            column: column.to_owned(),
            expected: format!("{arrow_type:?}"),
            actual: table_field.field_type.clone(),
            mode: table_field
                .mode
                .clone()
                .unwrap_or_else(|| "NULLABLE".to_owned()),
        })
    };

    match arrow_type {
        DataType::Boolean => {
            if bq_type == "BOOL" || bq_type == "BOOLEAN" {
                Ok(ScalarTarget::Bool)
            } else {
                Err(mismatch())
            }
        }
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => {
            if bq_type == "INT64" || bq_type == "INTEGER" {
                Ok(ScalarTarget::Int64)
            } else {
                Err(mismatch())
            }
        }
        DataType::UInt64 => match bq_type.as_str() {
            "NUMERIC" => {
                let digits = table_field.parse_decimal_digits(false)?;
                Ok(ScalarTarget::NumericFromU64 { digits })
            }
            "BIGNUMERIC" => {
                let digits = table_field.parse_decimal_digits(true)?;
                Ok(ScalarTarget::NumericFromU64 { digits })
            }
            _ => Err(mismatch()),
        },
        DataType::Float64 => {
            if bq_type == "FLOAT64" || bq_type == "FLOAT" {
                Ok(ScalarTarget::Float64)
            } else {
                Err(mismatch())
            }
        }
        DataType::Utf8 | DataType::LargeUtf8 => {
            if bq_type == "STRING" {
                let max_length = table_field.parse_max_length()?;
                Ok(ScalarTarget::String { max_length })
            } else {
                Err(mismatch())
            }
        }
        DataType::Binary | DataType::LargeBinary => {
            if bq_type == "BYTES" {
                let max_length = table_field.parse_max_length()?;
                Ok(ScalarTarget::Bytes { max_length })
            } else {
                Err(mismatch())
            }
        }
        DataType::Timestamp(_, _) => {
            // Never accept civil DATETIME for a Plexus UTC DATETIME/TIMESTAMP value.
            if bq_type == "TIMESTAMP" {
                Ok(ScalarTarget::TimestampMicros)
            } else {
                Err(mismatch())
            }
        }
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => match bq_type.as_str() {
            "NUMERIC" => {
                let digits = table_field.parse_decimal_digits(false)?;
                Ok(ScalarTarget::NumericFromDecimal { digits })
            }
            "BIGNUMERIC" => {
                let digits = table_field.parse_decimal_digits(true)?;
                Ok(ScalarTarget::NumericFromDecimal { digits })
            }
            _ => Err(mismatch()),
        },
        _ => Err(mismatch()),
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests BigQuery table schema compilation and descriptor rules"
    )
)]
mod tests {
    use arrow_schema::TimeUnit;
    use nervix_primitives::sync::StdArc as Arc;
    use serde_json::json;

    use super::*;

    fn parse_meta(val: serde_json::Value) -> TableMetadata {
        serde_json::from_value(val).expect("valid table metadata JSON")
    }

    #[test]
    fn rejects_non_table_and_unmapped_required_column_without_default() {
        let view = parse_meta(json!({
            "type": "VIEW",
            "schema": { "fields": [{ "name": "a", "type": "STRING", "mode": "NULLABLE" }] }
        }));
        let arrow = Schema::new(vec![Field::new("a", DataType::Utf8, true)]);
        let err = CompiledTableSchema::compile(&view, &["a".into()], &arrow)
            .expect_err("VIEW must be rejected");
        assert!(matches!(
            err.current_context(),
            TableSchemaError::NotATable { .. }
        ));

        let missing_default = parse_meta(json!({
            "type": "TABLE",
            "schema": { "fields": [
                { "name": "a", "type": "STRING", "mode": "REQUIRED" },
                { "name": "b", "type": "INT64", "mode": "REQUIRED" }
            ]}
        }));
        let err = CompiledTableSchema::compile(&missing_default, &["a".into()], &arrow)
            .expect_err("unmapped REQUIRED column without default must be rejected");
        assert!(matches!(
            err.current_context(),
            TableSchemaError::UnmappedRequiredColumn { column } if column == "b"
        ));

        let with_default = parse_meta(json!({
            "type": "TABLE",
            "schema": { "fields": [
                { "name": "a", "type": "STRING", "mode": "REQUIRED" },
                { "name": "b", "type": "INT64", "mode": "REQUIRED", "defaultValueExpression": "0" }
            ]}
        }));
        let compiled = CompiledTableSchema::compile(&with_default, &["a".into()], &arrow)
            .expect("unmapped REQUIRED column with defaultValueExpression is allowed");
        assert_eq!(compiled.descriptor.field.len(), 1);
    }

    #[test]
    fn enforces_optional_list_struct_wrapper_and_rejects_civil_datetime() {
        let bare_repeated = parse_meta(json!({
            "type": "TABLE",
            "schema": { "fields": [
                { "name": "vals", "type": "INTEGER", "mode": "REPEATED" }
            ]}
        }));
        let opt_list_schema = Schema::new(vec![Field::new(
            "vals",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
            true,
        )]);
        let err = CompiledTableSchema::compile(&bare_repeated, &["vals".into()], &opt_list_schema)
            .expect_err("optional list on bare repeated column must be rejected");
        assert!(matches!(
            err.current_context(),
            TableSchemaError::OptionalListOnBareRepeated { .. }
        ));

        let civil_datetime = parse_meta(json!({
            "type": "TABLE",
            "schema": { "fields": [
                { "name": "ts", "type": "DATETIME", "mode": "NULLABLE" }
            ]}
        }));
        let ts_schema = Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        )]);
        let err = CompiledTableSchema::compile(&civil_datetime, &["ts".into()], &ts_schema)
            .expect_err("civil DATETIME must be rejected");
        assert!(matches!(
            err.current_context(),
            TableSchemaError::IncompatibleType { .. }
        ));
    }

    #[test]
    fn compiles_nested_lists_into_self_contained_descriptor() {
        let meta = parse_meta(json!({
            "type": "TABLE",
            "schema": { "fields": [
                { "name": "opt_list", "type": "RECORD", "mode": "NULLABLE", "fields": [
                    { "name": "items", "type": "INTEGER", "mode": "REPEATED" }
                ]},
                { "name": "matrix", "type": "RECORD", "mode": "REPEATED", "fields": [
                    { "name": "items", "type": "INTEGER", "mode": "REPEATED" }
                ]}
            ]}
        }));
        let arrow = Schema::new(vec![
            Field::new(
                "opt_list",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
                true,
            ),
            Field::new(
                "matrix",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
                    false,
                ))),
                false,
            ),
        ]);
        let compiled =
            CompiledTableSchema::compile(&meta, &["opt_list".into(), "matrix".into()], &arrow)
                .expect("nested lists compile cleanly");
        assert_eq!(compiled.descriptor.field.len(), 2);
        assert_eq!(compiled.descriptor.nested_type.len(), 2);
    }
}
