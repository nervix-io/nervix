//! Text and JSON projections of the same verified inspection envelope.
//!
//! Each projection is written within a byte limit: a writer that refuses to grow past it holds the
//! rendering, so a projection that does not fit is never built whole. A projection that fits is
//! byte for byte the one written without a limit.

use std::{
    fmt::{self, Write as _},
    io,
};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use serde::{
    Serialize, Serializer,
    ser::{SerializeMap as _, SerializeSeq as _},
};

use super::*;
use crate::{CellView, CellsView, RowBatchView, WireDecodeError};

/// A projection of an inspection written within a byte limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundedRendering {
    /// The whole projection, at most the limit's bytes long.
    Within(String),
    /// The projection needs more than `limit` bytes; the writer stopped at the limit.
    Exceeds { limit: usize },
}

impl BoundedRendering {
    /// The whole projection, unless it exceeded its limit.
    pub fn within(self) -> Option<String> {
        match self {
            Self::Within(text) => Some(text),
            Self::Exceeds { .. } => None,
        }
    }
}

/// Why a text projection stopped: its rows did not decode, or its writer reached the limit.
enum TextStop {
    Rows(Report<WireDecodeError>),
    Exceeded,
}

impl From<Report<WireDecodeError>> for TextStop {
    fn from(error: Report<WireDecodeError>) -> Self {
        Self::Rows(error)
    }
}

/// Text that refuses to grow past `limit` bytes, so nothing beyond the limit is ever allocated.
struct BoundedText {
    text: String,
    limit: usize,
}

impl BoundedText {
    fn new(limit: usize) -> Self {
        Self {
            text: String::new(),
            limit,
        }
    }

    /// Writes `arguments`, or stops at the limit.
    fn put(&mut self, arguments: fmt::Arguments<'_>) -> Result<(), TextStop> {
        // The writer refuses only at its limit, so a failed write means the limit was reached.
        self.write_fmt(arguments)
            .map_err(|_limit| TextStop::Exceeded)
    }

    fn rendering(
        result: Result<Self, TextStop>,
        limit: usize,
    ) -> Result<BoundedRendering, Report<WireDecodeError>> {
        match result {
            Ok(written) => Ok(BoundedRendering::Within(written.text)),
            Err(TextStop::Exceeded) => Ok(BoundedRendering::Exceeds { limit }),
            Err(TextStop::Rows(error)) => Err(error),
        }
    }
}

impl fmt::Write for BoundedText {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let Some(end) = self.text.len().checked_add(text.len()) else {
            return Err(fmt::Error);
        };
        if end > self.limit {
            return Err(fmt::Error);
        }
        self.text.push_str(text);
        Ok(())
    }
}

/// JSON bytes that refuse to grow past `limit` bytes, so nothing beyond the limit is ever
/// allocated.
struct BoundedJson {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl io::Write for BoundedJson {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let fits = match self.bytes.len().checked_add(bytes.len()) {
            Some(end) => end <= self.limit,
            None => false,
        };
        if !fits {
            self.exceeded = true;
            return Err(io::Error::other("the rendering reached its byte limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl StateInspection {
    pub fn display_text(&self) -> Result<String, Report<WireDecodeError>> {
        let rendering = self.display_text_within(usize::MAX)?;
        Ok(rendering
            .within()
            .assured("no text is longer than usize::MAX bytes"))
    }

    /// The text projection, written within `limit` bytes.
    pub fn display_text_within(
        &self,
        limit: usize,
    ) -> Result<BoundedRendering, Report<WireDecodeError>> {
        let written = self.write_text(BoundedText::new(limit));
        BoundedText::rendering(written, limit)
    }

    fn write_text(&self, mut output: BoundedText) -> Result<BoundedText, TextStop> {
        if let StateInspectionEntity::DomainNode(entity) = &self.entity {
            output.put(format_args!(
                "kind: {}\nentity: {}\ndomain: {}\n",
                entity.node.kind.keyword_phrase(),
                entity.node.identifier,
                entity.domain
            ))?;
        }
        let page = match &self.result {
            StateInspectionResult::Page(page) => page,
            StateInspectionResult::Table(table) => {
                return state_table_text(table, output);
            }
            StateInspectionResult::Rejected(refusal) => {
                match &refusal.detail {
                    Some(detail) => output.put(format_args!(
                        "inspection refused: {}: {detail}\n",
                        refusal.reason.as_ref()
                    ))?,
                    None => output.put(format_args!(
                        "inspection refused: {}\n",
                        refusal.reason.as_ref()
                    ))?,
                }
                return Ok(output);
            }
        };
        if self.entity == StateInspectionEntity::ClusterLicense {
            return license_text(page, output);
        }
        if self.entity == StateInspectionEntity::ClusterOperations {
            return operations_text(page, output);
        }
        output.put(format_args!(
            "branches: {}\nrows: {}\nbytes: {}\nunits: {}\n",
            page.counts.branches, page.counts.rows, page.counts.bytes, page.unit_count
        ))?;
        for unit in &page.units {
            write_page_unit(unit, &mut output)?;
        }
        if let Some(continuation) = &page.continuation {
            output.put(format_args!("continuation: {continuation}\n"))?;
        }
        Ok(output)
    }

    pub fn to_json(&self) -> String {
        self.to_json_within(usize::MAX)
            .within()
            .assured("no JSON text is longer than usize::MAX bytes")
    }

    /// The JSON projection, pretty-printed, written within `limit` bytes.
    pub fn to_json_within(&self, limit: usize) -> BoundedRendering {
        let mut output = BoundedJson {
            bytes: Vec::new(),
            limit,
            exceeded: false,
        };
        let serialized = serde_json::to_writer_pretty(&mut output, self);
        if output.exceeded {
            return BoundedRendering::Exceeds { limit };
        }
        serialized.assured("the inspection serializer writes only valid JSON values");
        let text = String::from_utf8(output.bytes).assured("serde_json writes UTF-8 text");
        BoundedRendering::Within(text)
    }
}

fn write_page_unit(
    unit: &super::StateInspectionUnit,
    output: &mut BoundedText,
) -> Result<(), TextStop> {
    let label = match unit.unit.kind() {
        nervix_models::UnitKind::Single => "single".to_string(),
        _ => unit.unit.label_suffix().trim_start().to_string(),
    };
    let replicas = unit
        .replicas
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    output.put(format_args!(
        "unit: {}\nowner: {}\nreplicas: {}\norigin: {} generation={} revision={} stage={}\n",
        label,
        unit.owner,
        replicas,
        unit.origin.node,
        unit.origin.generation,
        unit.origin.revision,
        unit.origin.stage.as_ref()
    ))?;
    if let Some(memory) = unit.counts.resident_memory {
        output.put(format_args!(
            "private state bytes: {}\nshared memory held by node: {}\n",
            memory.private_bytes, memory.shared_input_bytes
        ))?;
    }
    for section in &unit.sections {
        output.put(format_args!(
            "section: {} omitted_rows={}\n",
            section.name, section.omitted_rows
        ))?;
        for frame in &section.frames {
            let lines = frame
                .batch()
                .display_lines(&section.schema)
                .map_err(|error| {
                    error.change_context(WireDecodeError::InvalidValue {
                        field: "StateInspectionSection.frames",
                        kind: "rows conforming to their schema",
                    })
                })?;
            for line in lines {
                output.put(format_args!("{line}\n"))?;
            }
        }
    }
    Ok(())
}

fn state_table_text(
    table: &StateTablePage,
    mut output: BoundedText,
) -> Result<BoundedText, TextStop> {
    let schema = table.row_schema();
    output.put(format_args!(
        "table: {}\nrows: {}\n",
        table.table, table.rows
    ))?;
    let columns = table
        .columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            crate::row_text::RenderedField::shown_as(index, &column.display_name(), &column.field)
        })
        .collect::<Vec<_>>();
    for frame in &table.frames {
        let batch = frame.batch();
        batch.conform(&schema).map_err(|error| {
            error.change_context(WireDecodeError::InvalidValue {
                field: "StateTablePage.frames",
                kind: "flat rows conforming to the state table columns",
            })
        })?;
        for row in batch.rows() {
            let line = crate::row_text::render_state_table_row(row, &columns);
            output.put(format_args!("{line}\n"))?;
        }
    }
    for failure in &table.branch_failures {
        let branch = match &failure.branch_fingerprint {
            Some(fingerprint) => fingerprint.to_string(),
            None => "unparametrized".to_string(),
        };
        match &failure.detail {
            Some(detail) => output.put(format_args!(
                "branch failure: branch={branch} reason={}: {detail}\n",
                failure.reason.as_ref()
            ))?,
            None => output.put(format_args!(
                "branch failure: branch={branch} reason={}\n",
                failure.reason.as_ref()
            ))?,
        }
    }
    if let Some(continuation) = &table.continuation {
        output.put(format_args!("continuation: {continuation}\n"))?;
    }
    Ok(output)
}

struct StateTableColumnsJson<'a>(&'a [StateTableColumn]);

impl Serialize for StateTableColumnsJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct ColumnJson<'a> {
            scope: &'static str,
            name: &'a nervix_models::FieldName,
            display_name: String,
            #[serde(rename = "type")]
            ty: &'a nervix_models::ParseAsType,
            optional: bool,
            sensitive: bool,
        }
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for column in self.0 {
            let scope = match column.scope {
                StateTableColumnScope::Partition => "partition",
                StateTableColumnScope::Branch => "branch",
                StateTableColumnScope::State => "state",
                StateTableColumnScope::OrderingKey => nervix_models::ORDERING_KEY_SCOPE,
                StateTableColumnScope::CorrelationKey => nervix_models::CORRELATION_KEY_SCOPE,
            };
            seq.serialize_element(&ColumnJson {
                scope,
                name: &column.field.name,
                display_name: column.display_name(),
                ty: &column.field.ty,
                optional: column.field.optional,
                sensitive: column.field.sensitive,
            })?;
        }
        seq.end()
    }
}

fn license_text(
    page: &StateInspectionPage,
    mut output: BoundedText,
) -> Result<BoundedText, TextStop> {
    for unit in &page.units {
        for section in &unit.sections {
            for frame in &section.frames {
                for row in frame.batch().rows() {
                    if section.name == "capabilities" {
                        let condition = display_cell(row.get(0))?;
                        let state = match (row.get(1), row.get(2)) {
                            (Some(CellView::String("enabled")), Some(CellView::Null)) => {
                                "enabled".to_string()
                            }
                            (Some(CellView::String("disabled")), Some(CellView::Null)) => {
                                "disabled".to_string()
                            }
                            (
                                Some(CellView::String("permitted")),
                                deadline @ Some(CellView::Datetime(_)),
                            ) => format!("permitted until {}", display_cell(deadline)?),
                            _ => {
                                return Err(TextStop::Rows(Report::new(
                                    WireDecodeError::InvalidValue {
                                        field: "StateInspection.capabilities",
                                        kind: "an enabled, disabled or deadline-bound permitted \
                                               capability",
                                    },
                                )));
                            }
                        };
                        output.put(format_args!("capability {condition}: {state}\n"))?;
                    } else {
                        for (index, field) in section.schema.fields.iter().enumerate() {
                            if field.name.as_str() == "cluster_key_generation" {
                                continue;
                            }
                            let label = field.name.as_str().replace('_', " ");
                            let value = display_cell(row.get(index))?;
                            if field.name.as_str() == "cluster_key" {
                                let generation = display_cell(row.get(index + 1))?;
                                output.put(format_args!(
                                    "{label}: {value} (generation {generation})\n"
                                ))?;
                            } else {
                                output.put(format_args!("{label}: {value}\n"))?;
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(output)
}

/// One line per waiting operation, then one per entity it waits for, each a `name=value` list of
/// the row's columns.
fn operations_text(
    page: &StateInspectionPage,
    mut output: BoundedText,
) -> Result<BoundedText, TextStop> {
    let mut written = false;
    for unit in &page.units {
        for section in &unit.sections {
            for frame in &section.frames {
                for row in frame.batch().rows() {
                    let mut line = section.name.trim_end_matches('s').to_string();
                    for (index, field) in section.schema.fields.iter().enumerate() {
                        let value = display_cell(row.get(index))?;
                        write!(line, " {}={value}", field.name)
                            .assured("writing to a String succeeds");
                    }
                    output.put(format_args!("{line}\n"))?;
                    written = true;
                }
            }
        }
    }
    if !written {
        output.put(format_args!("no operation waits\n"))?;
    }
    Ok(output)
}

/// The text of one licensing or operations cell. A boolean reads `true` or `false`, and a null cell, a fact that
/// has no value, such as a decision without a validity bound, reads `none`.
fn display_cell(cell: Option<CellView<'_>>) -> Result<String, Report<WireDecodeError>> {
    Ok(match cell {
        Some(CellView::String(value)) => value.to_string(),
        Some(CellView::U64(value)) => value.to_string(),
        Some(CellView::Datetime(value)) => value.to_string(),
        Some(CellView::Bool(value)) => value.to_string(),
        Some(CellView::Null) => "none".to_string(),
        Some(value) => format!("{value:?}"),
        None => {
            return Err(Report::new(WireDecodeError::InvalidValue {
                field: "StateInspection.license",
                kind: "a complete licensing row",
            }));
        }
    })
}

impl Serialize for StateInspection {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_map(None)?;
        #[derive(Serialize)]
        struct Entity<'a> {
            domain: &'a nervix_models::DomainName,
            kind: nervix_models::ModelKind,
            name: &'a nervix_models::ModelName,
        }
        match &self.entity {
            StateInspectionEntity::DomainNode(entity) => {
                output.serialize_entry("scope", "domain_node")?;
                output.serialize_entry(
                    "entity",
                    &Entity {
                        domain: &entity.domain,
                        kind: entity.node.kind,
                        name: &entity.node.identifier,
                    },
                )?;
            }
            StateInspectionEntity::ClusterLicense => {
                output.serialize_entry("scope", "cluster_license")?
            }
            StateInspectionEntity::ClusterOperations => {
                output.serialize_entry("scope", "cluster_operations")?
            }
        }
        match &self.result {
            StateInspectionResult::Page(page) => {
                output.serialize_entry("outcome", "page")?;
                output.serialize_entry("counts", &page.counts)?;
                output.serialize_entry("unit_count", &page.unit_count)?;
                output.serialize_entry("units", &page.units)?;
                output.serialize_entry("continuation", &page.continuation)?;
            }
            StateInspectionResult::Table(table) => {
                output.serialize_entry("outcome", "table")?;
                output.serialize_entry("table", &table.table)?;
                output.serialize_entry("columns", &StateTableColumnsJson(&table.columns))?;
                output.serialize_entry("frames", &table.frames)?;
                output.serialize_entry("rows", &table.rows)?;
                output.serialize_entry("continuation", &table.continuation)?;
                if !table.branch_failures.is_empty() {
                    output.serialize_entry("branch_failures", &table.branch_failures)?;
                }
            }
            StateInspectionResult::Rejected(refusal) => {
                output.serialize_entry("outcome", "rejected")?;
                output.serialize_entry("rejection", refusal.reason.as_ref())?;
                if let Some(detail) = &refusal.detail {
                    output.serialize_entry("detail", detail)?;
                }
            }
        }
        output.end()
    }
}

impl Serialize for StateInspectionSection {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_map(Some(5))?;
        output.serialize_entry("name", &self.name)?;
        output.serialize_entry("schema", &SchemaJson(&self.schema))?;
        output.serialize_entry("frames", &self.frames)?;
        output.serialize_entry("omitted_rows", &self.omitted_rows)?;
        output.serialize_entry("watermarks", &self.watermarks)?;
        output.end()
    }
}

struct SchemaJson<'a>(&'a RowSchema);
impl Serialize for SchemaJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_map(Some(2))?;
        output.serialize_entry("fields", &self.0.fields)?;
        let parametrization =
            self.0
                .parametrization
                .as_ref()
                .map(|parametrization| ParametrizationJson {
                    parametrizer: parametrization.parametrizer(),
                    fields: parametrization.fields(),
                });
        output.serialize_entry("parametrization", &parametrization)?;
        output.end()
    }
}

#[derive(Serialize)]
struct ParametrizationJson<'a> {
    parametrizer: &'a nervix_models::ParametrizerName,
    fields: &'a [nervix_models::SchemaField],
}

impl Serialize for StateRowFrame {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.batch().serialize(serializer)
    }
}

impl Serialize for RowBatchView<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_map(Some(2))?;
        output.serialize_entry("branch_key", &self.branch_key())?;
        struct Rows<'a>(RowBatchView<'a>);
        impl Serialize for Rows<'_> {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut rows = serializer.serialize_seq(Some(self.0.len()))?;
                for row in self.0.rows() {
                    rows.serialize_element(&row)?;
                }
                rows.end()
            }
        }
        output.serialize_entry("rows", &Rows(*self))?;
        output.end()
    }
}

impl Serialize for CellsView<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut values = serializer.serialize_seq(Some(self.len()))?;
        for value in self.iter() {
            values.serialize_element(&value)?;
        }
        values.end()
    }
}

impl Serialize for CellView<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut value = serializer.serialize_map(None)?;
        macro_rules! scalar {
            ($kind:literal, $data:expr) => {{
                value.serialize_entry("type", $kind)?;
                value.serialize_entry("value", $data)?;
            }};
        }
        match self {
            CellView::Null => value.serialize_entry("type", "null")?,
            CellView::Redacted => value.serialize_entry("type", "redacted")?,
            CellView::U8(data) => scalar!("u8", data),
            CellView::I8(data) => scalar!("i8", data),
            CellView::U16(data) => scalar!("u16", data),
            CellView::I16(data) => scalar!("i16", data),
            CellView::U32(data) => scalar!("u32", data),
            CellView::I32(data) => scalar!("i32", data),
            CellView::U64(data) => scalar!("u64", data),
            CellView::I64(data) => scalar!("i64", data),
            CellView::F32(data) => {
                value.serialize_entry("type", "f32")?;
                value.serialize_entry("bits", &data.to_bits())?;
            }
            CellView::F64(data) => {
                value.serialize_entry("type", "f64")?;
                value.serialize_entry("bits", &data.to_bits())?;
            }
            CellView::Bool(data) => scalar!("bool", data),
            CellView::String(data) => scalar!("string", data),
            CellView::Bytes(data) => {
                scalar!("bytes", &base64_simd::STANDARD.encode_to_string(data))
            }
            CellView::Datetime(data) => scalar!("datetime", &data.unix_nanos()),
            CellView::Duration(data) => scalar!("duration", &data.nanoseconds()),
            // The section's schema, beside its frames, gives the scale the unscaled integer is read
            // under; the text projection writes the canonical text.
            CellView::Decimal(data) => {
                value.serialize_entry("type", "decimal")?;
                value.serialize_entry("unscaled", &data.unscaled().to_string())?;
            }
            CellView::List(data) => scalar!("list", data),
        }
        value.end()
    }
}
