//! The text a client displays for a row.
//!
//! A row renders as one compact JSON object holding its present fields in field-name order. A null
//! field is left out, and a sensitive field renders as the string `"<masked>"`, because its value
//! never leaves the server. The row of a parametrized relay is prefixed with the branch key,
//! as `key=<object> payload=<object>`, the key object holding its fields in key order. Datetimes
//! render in RFC 3339, durations as a string in their Plexus literal form such as `"1h 30m"`,
//! decimal cells as JSON numbers such as `19.90` with every digit of their scale written, bytes
//! as padded standard base64, and floats as the shortest JSON number that reads back as the same
//! value, a single-precision float widened to double precision first. Branch keys use the
//! decimal's exact text as a JSON string.
//!
//! Every client that shows rows as text renders them here, so one batch reads the same in the CLI,
//! the console and any other client built on this crate. Rendering writes JSON; it never parses
//! any.

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{DecimalType, SchemaField};

use crate::row::{CellView, CellsView, RowBatchView, RowConformanceError, RowSchema};

/// What a sensitive field renders as.
const MASKED: &str = "<masked>";

impl RowBatchView<'_> {
    /// The display text of every row of the batch, in batch order.
    ///
    /// The batch is first held to `schema`, the one its subscription announced, so every cell is
    /// rendered under the field it belongs to.
    pub fn display_lines(
        &self,
        schema: &RowSchema,
    ) -> Result<Vec<String>, Report<RowConformanceError>> {
        self.conform(schema)?;
        let key = match (self.branch_key(), &schema.parametrization) {
            (Some(key), Some(parametrization)) => {
                let names = parametrization
                    .fields()
                    .iter()
                    .enumerate()
                    .map(RenderedField::new)
                    .collect::<Vec<_>>();
                Some(render_object(key, &names, DecimalText::String))
            }
            _ => None,
        };
        let mut names = schema
            .fields
            .iter()
            .enumerate()
            .map(RenderedField::new)
            .collect::<Vec<_>>();
        names.sort_by(|left, right| {
            schema.fields[left.index]
                .name
                .as_str()
                .cmp(schema.fields[right.index].name.as_str())
        });
        let mut lines = Vec::with_capacity(self.len());
        for row in self.rows() {
            let payload = render_object(row, &names, DecimalText::Number);
            let line = match &key {
                Some(key) => format!("key={key} payload={payload}"),
                None => payload,
            };
            lines.push(line);
        }
        Ok(lines)
    }
}

/// A field a row renders: its cell's position, its name escaped once for the whole batch, and the
/// decimal type its decimal cells are read under, at any list depth.
pub(crate) struct RenderedField {
    index: usize,
    name: String,
    decimal: Option<DecimalType>,
}

impl RenderedField {
    fn new((index, field): (usize, &SchemaField)) -> Self {
        Self::shown_as(index, field.name.as_str(), field)
    }

    /// The field `field` at `index`, rendered under the name `shown`, as a state table shows a
    /// column under its display name.
    pub(crate) fn shown_as(index: usize, shown: &str, field: &SchemaField) -> Self {
        let name = serde_json::to_string(shown)
            .assured("serializing a field name to JSON has no failing case");
        Self {
            index,
            name,
            decimal: field.ty.innermost_decimal(),
        }
    }
}

/// Renders a flat state-table row under its columns, in column order. The batch was held to the
/// table's row schema, so each cell holds a value of its column's type.
pub(crate) fn render_state_table_row(cells: CellsView<'_>, columns: &[RenderedField]) -> String {
    render_object(cells, columns, DecimalText::Number)
}

#[derive(Clone, Copy)]
enum DecimalText {
    Number,
    String,
}

/// Renders a row or branch key under its fields. The cells were already held to the schema, so
/// there is one per field and each holds a value of its field's type.
fn render_object(
    cells: CellsView<'_>,
    fields: &[RenderedField],
    decimal_text: DecimalText,
) -> String {
    let mut object = String::from("{");
    let mut first = true;
    for field in fields {
        let Some(cell) = cells.get(field.index) else {
            continue;
        };
        if let CellView::Null = cell {
            continue;
        }
        if !first {
            object.push(',');
        }
        first = false;
        object.push_str(&field.name);
        object.push(':');
        push_cell(&mut object, cell, field.decimal, decimal_text);
    }
    object.push('}');
    object
}

/// Appends one cell as a JSON value. `decimal` is the decimal type of the field the cell belongs
/// to, at any list depth, under which a decimal cell is read.
fn push_cell(
    output: &mut String,
    cell: CellView<'_>,
    decimal: Option<DecimalType>,
    decimal_text: DecimalText,
) {
    match cell {
        CellView::Null => output.push_str("null"),
        CellView::Redacted => push_json_string(output, MASKED),
        CellView::U8(value) => output.push_str(&value.to_string()),
        CellView::I8(value) => output.push_str(&value.to_string()),
        CellView::U16(value) => output.push_str(&value.to_string()),
        CellView::I16(value) => output.push_str(&value.to_string()),
        CellView::U32(value) => output.push_str(&value.to_string()),
        CellView::I32(value) => output.push_str(&value.to_string()),
        CellView::U64(value) => output.push_str(&value.to_string()),
        CellView::I64(value) => output.push_str(&value.to_string()),
        CellView::F32(value) => push_float(output, f64::from(value)),
        CellView::F64(value) => push_float(output, value),
        CellView::Bool(value) => output.push_str(if value { "true" } else { "false" }),
        CellView::String(value) => push_json_string(output, value),
        CellView::Bytes(value) => {
            let encoded = base64_simd::STANDARD.encode_to_string(value);
            push_json_string(output, &encoded);
        }
        CellView::Datetime(value) => push_json_string(output, &value.as_datetime().to_rfc3339()),
        CellView::Duration(value) => push_json_string(output, &value.to_string()),
        CellView::Decimal(cell) => {
            let decimal = decimal.verified(
                "a rendered batch was held to its schema, so a decimal cell belongs to a DECIMAL \
                 field",
            );
            let value = cell.value(decimal).verified(
                "a rendered batch was held to its schema, so a decimal cell fits its field's \
                 digits",
            );
            let text = value.to_string();
            match decimal_text {
                DecimalText::Number => output.push_str(&text),
                DecimalText::String => push_json_string(output, &text),
            }
        }
        CellView::List(elements) => {
            output.push('[');
            for (index, element) in elements.iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                push_cell(output, element, decimal, decimal_text);
            }
            output.push(']');
        }
    }
}

/// Appends a float as the shortest JSON number that reads back as the same value. JSON has no
/// number for a NaN or an infinity, so such a value renders as the string Rust prints for it.
fn push_float(output: &mut String, value: f64) {
    match serde_json::Number::from_f64(value) {
        Some(number) => output.push_str(&number.to_string()),
        None => push_json_string(output, &value.to_string()),
    }
}

/// Appends a string as a JSON string, escaped exactly as `serde_json` escapes it.
fn push_json_string(output: &mut String, value: &str) {
    let escaped = serde_json::to_string(value)
        .assured("serializing a string slice to JSON has no failing case");
    output.push_str(&escaped);
}
