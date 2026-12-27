//! What runtime values and projected rows take in each representation they pass through.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The sizes a runtime value's remote form takes and writes when archived, and what
//!   converting it back and rendering its canonical JSON text take; what the rows of an Arrow array
//!   carry, however much longer the array they were cut from is; and the buffer layout a projection
//!   of rows into new arrays allocates, writes into an Arrow IPC body and gathers through, counted
//!   from the rows themselves, with the capacities that build exactly that layout.
//! - **Depends on.** The runtime value and row representations, the remote value forms, Arrow's
//!   buffer layout and the IPC writer's padding, and the collection sizes std defines.
//! - **Must not know.** Who charges these sizes, which memory class they draw on, or what the
//!   values mean.
//!
//! Every size here is an upper bound its owner tests measure against what building the
//! representation allocates.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::ops::Range;

use arch_into::ArchInto as _;
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray as _};
use arrow_data::transform::{Capacities, MutableArrayData};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_models::{DecimalValue, RemoteDecimal, RemoteRuntimeElementValue, RemoteRuntimeValue};
use serde_json::Value as JsonValue;

use super::{RuntimeRecordBatch, RuntimeRow, RuntimeSchemaError, RuntimeValue, arrow_body};
use crate::std_collection_memory::{grown_vector_peak, hash_set_bytes, hash_table_peak};

/// The string chrono's RFC 3339 writer renders a datetime's remote text into before it writes a
/// byte.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "chrono's RFC 3339 writer renders into a string it creates with a capacity of 32 \
                  bytes"
    )
)]
pub(crate) const REMOTE_DATETIME_WRITER_CAPACITY: u64 = 32;

/// What a datetime's remote text holds at most, and so what its archive writes beyond the
/// archived value: the longest datetime chrono represents, six-digit year, nanoseconds and offset
/// included, stays within one doubling of the string its writer starts from, which it frees as it
/// grows ([`REMOTE_DATETIME_WRITER_CAPACITY`]).
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "chrono's longest RFC 3339 text fits one doubling of the 32-byte string its \
                  writer starts from"
    )
)]
pub(crate) const REMOTE_DATETIME_TEXT_CAPACITY: u64 = REMOTE_DATETIME_WRITER_CAPACITY * 2;

/// What one value's remote form takes and what archiving it writes, by the representation of the
/// remote forms ([`RemoteRuntimeValue`] and [`RemoteRuntimeElementValue`], which carry the same
/// payloads and have the same archived size).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RemoteFootprint {
    /// The heap the remote value owns: its text, or its elements and theirs.
    pub(crate) heap: u64,
    /// What its archive writes beyond the archived value its parent holds inline: its text, or its
    /// elements, each list behind the padding that aligns it, and theirs.
    pub(crate) archived: u64,
    /// The serializer resolvers that writing it holds at once: those of the elements of one list,
    /// beside those of the one element written at that moment.
    pub(crate) resolvers: u64,
    /// The most any one of its texts' writers holds beside the text it grows into, for the moment
    /// it moves: the string it started from. Each text is written apart, so one at most.
    pub(crate) growing: u64,
}

impl RemoteFootprint {
    /// What a list of `elements` takes in its remote form: the elements' remote values and their
    /// own heap; their archived values, aligned, and their own archives; and one resolver per
    /// element, aligned, beside the most any one element's archive holds.
    fn of_elements(elements: &[RuntimeValue]) -> Option<Self> {
        type Element = RemoteRuntimeElementValue;
        let count = elements.len();
        let heap = count.checked_mul(std::mem::size_of::<Element>())?;
        let archived = count
            .checked_mul(std::mem::size_of::<rkyv::Archived<Element>>())?
            .checked_add(alignment_padding::<rkyv::Archived<Element>>())?;
        let resolvers = count
            .checked_mul(std::mem::size_of::<rkyv::Resolver<Element>>())?
            .checked_add(alignment_padding::<rkyv::Resolver<Element>>())?;
        let mut footprint = Self {
            heap: u64::try_from(heap).ok()?,
            archived: u64::try_from(archived).ok()?,
            resolvers: u64::try_from(resolvers).ok()?,
            growing: 0,
        };
        let mut nested = 0_u64;
        for element in elements {
            let element = element.remote_footprint()?;
            footprint.heap = footprint.heap.checked_add(element.heap)?;
            footprint.archived = footprint.archived.checked_add(element.archived)?;
            footprint.growing = footprint.growing.max(element.growing);
            nested = nested.max(element.resolvers);
        }
        footprint.resolvers = footprint.resolvers.checked_add(nested)?;
        Some(footprint)
    }
}

/// The longest text a float renders to in canonical JSON: serde_json writes the shortest text that
/// reads back as the same `f64`, which is never longer than its most negative subnormal's
/// scientific form.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the shortest round-trip text of an f64 is at most twenty-four characters"
    )
)]
const JSON_FLOAT_TEXT_BYTES: u64 = 24;

/// The longest text a duration renders to: its literal form, from days down to nanoseconds, of the
/// most negative count of nanoseconds a duration holds.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the literal text of i64::MIN nanoseconds is thirty-nine characters"
    )
)]
const DURATION_TEXT_BYTES: u64 = 39;

/// The characters a decimal's canonical text holds beyond its precision's digits: a sign, the zero
/// before the point of a decimal with no digit before it, and the point.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "canonical decimal text adds at most a minus sign, a leading zero and a point to \
                  the precision's digits"
    )
)]
const DECIMAL_TEXT_EXTRA_BYTES: u64 = 3;

/// What converting one remote value into a runtime value takes, and what rendering that value's
/// canonical JSON text takes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ValueConversion {
    /// The heap the runtime value owns: a text moved in from the remote value, or a list of
    /// runtime elements and their heap.
    pub(crate) decoded_heap: u64,
    /// The length of the value's canonical JSON text, at most.
    pub(crate) json_text: u64,
    /// The heap of the JSON value the text is rendered through, at most.
    pub(crate) json_heap: u64,
}

/// One remote value or list element, as the payload both remote enums carry alike.
enum RemoteValuePart<'a> {
    Text(&'a String),
    Datetime,
    Duration,
    /// A decimal of the precision its remote form names, which bounds its canonical text.
    Decimal {
        precision: u8,
    },
    Integer(i128),
    Float,
    Bool(bool),
    List(&'a [RemoteRuntimeElementValue]),
}

impl<'a> RemoteValuePart<'a> {
    fn of_value(value: &'a RemoteRuntimeValue) -> Self {
        match value {
            RemoteRuntimeValue::U8(v) => Self::Integer((*v).into()),
            RemoteRuntimeValue::I8(v) => Self::Integer((*v).into()),
            RemoteRuntimeValue::U16(v) => Self::Integer((*v).into()),
            RemoteRuntimeValue::I16(v) => Self::Integer((*v).into()),
            RemoteRuntimeValue::U32(v) => Self::Integer((*v).into()),
            RemoteRuntimeValue::I32(v) => Self::Integer((*v).into()),
            RemoteRuntimeValue::U64(v) => Self::Integer((*v).into()),
            RemoteRuntimeValue::I64(v) => Self::Integer((*v).into()),
            RemoteRuntimeValue::Bool(v) => Self::Bool(*v),
            RemoteRuntimeValue::String(text) => Self::Text(text),
            RemoteRuntimeValue::Datetime(_) => Self::Datetime,
            RemoteRuntimeValue::Duration(_) => Self::Duration,
            RemoteRuntimeValue::Decimal(decimal) => Self::Decimal {
                precision: decimal.precision,
            },
            RemoteRuntimeValue::F32(_) | RemoteRuntimeValue::F64(_) => Self::Float,
            RemoteRuntimeValue::Array(elements) | RemoteRuntimeValue::Vec(elements) => {
                Self::List(elements)
            }
        }
    }

    fn of_element(value: &'a RemoteRuntimeElementValue) -> Self {
        match value {
            RemoteRuntimeElementValue::U8(v) => Self::Integer((*v).into()),
            RemoteRuntimeElementValue::I8(v) => Self::Integer((*v).into()),
            RemoteRuntimeElementValue::U16(v) => Self::Integer((*v).into()),
            RemoteRuntimeElementValue::I16(v) => Self::Integer((*v).into()),
            RemoteRuntimeElementValue::U32(v) => Self::Integer((*v).into()),
            RemoteRuntimeElementValue::I32(v) => Self::Integer((*v).into()),
            RemoteRuntimeElementValue::U64(v) => Self::Integer((*v).into()),
            RemoteRuntimeElementValue::I64(v) => Self::Integer((*v).into()),
            RemoteRuntimeElementValue::Bool(v) => Self::Bool(*v),
            RemoteRuntimeElementValue::String(text) => Self::Text(text),
            RemoteRuntimeElementValue::Datetime(_) => Self::Datetime,
            RemoteRuntimeElementValue::Duration(_) => Self::Duration,
            RemoteRuntimeElementValue::Decimal(decimal) => Self::Decimal {
                precision: decimal.precision,
            },
            RemoteRuntimeElementValue::F32(_) | RemoteRuntimeElementValue::F64(_) => Self::Float,
            RemoteRuntimeElementValue::Array(elements)
            | RemoteRuntimeElementValue::Vec(elements) => Self::List(elements),
        }
    }

    /// What [`RuntimeValue::from_remote`] builds from this part and [`RuntimeValue::to_json_value`]
    /// renders it through. A text keeps the remote string it is moved from; a datetime and a
    /// duration render as quoted text, a datetime's within the capacity its RFC 3339 writer holds
    /// and a duration's within its literal form's longest text, and their JSON values hold a string
    /// grown to that text; an integer renders as its exact decimal text, a float within its longest
    /// round-trip text and a boolean as its word, none of them on the heap; a list holds its
    /// elements and renders them between brackets, separated by commas.
    fn conversion(&self) -> Option<ValueConversion> {
        match self {
            Self::Text(text) => Some(ValueConversion {
                decoded_heap: text.capacity().arch_into(),
                json_text: json_string_length(text)?,
                json_heap: text.len().arch_into(),
            }),
            Self::Datetime => Some(ValueConversion {
                decoded_heap: 0,
                json_text: REMOTE_DATETIME_TEXT_CAPACITY.checked_add(2)?,
                json_heap: REMOTE_DATETIME_TEXT_CAPACITY,
            }),
            Self::Duration => Some(ValueConversion {
                decoded_heap: 0,
                json_text: DURATION_TEXT_BYTES.checked_add(2)?,
                json_heap: grown_text_capacity(DURATION_TEXT_BYTES)?,
            }),
            // A decimal's runtime value is boxed, and it renders as its canonical text, quoted.
            Self::Decimal { precision } => {
                let text = u64::from(*precision).checked_add(DECIMAL_TEXT_EXTRA_BYTES)?;
                Some(ValueConversion {
                    decoded_heap: std::mem::size_of::<DecimalValue>().arch_into(),
                    json_text: text.checked_add(2)?,
                    json_heap: grown_text_capacity(text)?,
                })
            }
            Self::Integer(value) => Some(ValueConversion {
                decoded_heap: 0,
                json_text: decimal_length(*value),
                json_heap: 0,
            }),
            Self::Float => Some(ValueConversion {
                decoded_heap: 0,
                json_text: JSON_FLOAT_TEXT_BYTES,
                json_heap: 0,
            }),
            Self::Bool(value) => {
                let word = if *value { "true" } else { "false" };
                Some(ValueConversion {
                    decoded_heap: 0,
                    json_text: word.len().arch_into(),
                    json_heap: 0,
                })
            }
            Self::List(elements) => {
                let count = elements.len();
                // The brackets, and a comma between each two elements.
                let separators = nervix_primitives::expect_lint!(
                    nervix::clamped_arithmetic,
                    "an empty or one-element list renders no comma",
                    count.saturating_sub(1)
                );
                let mut conversion = ValueConversion {
                    decoded_heap: u64::try_from(
                        count.checked_mul(std::mem::size_of::<RuntimeValue>())?,
                    )
                    .ok()?,
                    json_text: u64::try_from(separators.checked_add(2)?).ok()?,
                    json_heap: u64::try_from(count.checked_mul(std::mem::size_of::<JsonValue>())?)
                        .ok()?,
                };
                for element in *elements {
                    let element = Self::of_element(element).conversion()?;
                    conversion.decoded_heap =
                        conversion.decoded_heap.checked_add(element.decoded_heap)?;
                    conversion.json_text = conversion.json_text.checked_add(element.json_text)?;
                    conversion.json_heap = conversion.json_heap.checked_add(element.json_heap)?;
                }
                Some(conversion)
            }
        }
    }
}

/// The most characters one byte of a text takes in JSON: a control character without a short form,
/// escaped as `\u00XX`.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 8259 escapes a control character without a short form in six characters"
    )
)]
pub(crate) const JSON_ESCAPED_BYTE_MAX: u64 = 6;

/// The most converting one remote value whose text, if it holds one, takes at most `inline` bytes
/// takes, whatever its kind, by [`RemoteValuePart::conversion`]: the text on the heap, and the
/// longest canonical JSON text any kind renders to, a text of that many bytes each escaped, a
/// datetime, a duration, an integer, a float, a boolean or a list's brackets. A list's elements
/// count apart. Nothing when that does not fit a `u64`.
pub(crate) fn inline_conversion_bound(inline: u64) -> Option<ValueConversion> {
    let text = inline.checked_mul(JSON_ESCAPED_BYTE_MAX)?.checked_add(2)?;
    let json_text = text
        .max(REMOTE_DATETIME_TEXT_CAPACITY.checked_add(2)?)
        .max(DURATION_TEXT_BYTES.checked_add(2)?)
        .max(decimal_length(i128::MIN))
        .max(JSON_FLOAT_TEXT_BYTES)
        .max(5)
        .max(2);
    Some(ValueConversion {
        decoded_heap: inline,
        json_text,
        json_heap: 0,
    })
}

/// The length of `text` as a JSON string: its quotes, and every character as RFC 8259 requires it
/// escaped, as serde_json writes it: a quote, a backslash and the control characters with a short
/// form (backspace, form feed, newline, carriage return, tab) in two characters, every other
/// control character in six (`\u00XX`), and every other character as itself. Nothing when that
/// does not fit a `u64`.
pub(crate) fn json_string_length(text: &str) -> Option<u64> {
    let mut length: u64 = text.len().arch_into();
    for byte in text.bytes() {
        let escape: u64 = match byte {
            b'"' | b'\\' | b'\x08' | b'\x0c' | b'\n' | b'\r' | b'\t' => 1,
            0x00..=0x1f => 5,
            _ => 0,
        };
        length = length.checked_add(escape)?;
    }
    length.checked_add(2)
}

/// The length of `value`'s decimal text, its sign included.
fn decimal_length(value: i128) -> u64 {
    let sign = u64::from(value < 0);
    let digits = match value.unsigned_abs().checked_ilog10() {
        Some(exponent) => u64::from(exponent)
            .checked_add(1)
            .assured("an i128 has at most thirty-nine decimal digits"),
        None => 1,
    };
    sign.checked_add(digits)
        .assured("an i128's decimal text is at most forty characters")
}

/// The capacity a byte vector's first growth takes at least.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "std's vector of one-byte elements grows to at least eight bytes"
    )
)]
const MIN_GROWN_TEXT_CAPACITY: u64 = 8;

/// The capacity a string grown one write at a time holds once it reaches `length` bytes: a
/// vector's growth doubles its capacity or takes what the write needs, from at least eight bytes,
/// so it never holds more than twice its length or those eight bytes. Nothing when that does not
/// fit a `u64`.
pub(crate) fn grown_text_capacity(length: u64) -> Option<u64> {
    Some(length.checked_mul(2)?.max(MIN_GROWN_TEXT_CAPACITY))
}

/// The most padding that aligns a `T` placed after arbitrary bytes: one byte short of its
/// alignment, as an archive writer or an arena pads before an out-of-line value.
pub(crate) fn alignment_padding<T>() -> usize {
    std::mem::align_of::<T>()
        .checked_sub(1)
        .assured("every type is aligned to at least one byte")
}

/// How one array of a schema lays its values out, as a projection of rows builds it and Arrow's
/// IPC writer writes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NodeShape {
    /// A null array has a length and no buffers.
    Null,
    /// Values of a fixed width, in bytes: an integer, a float, a timestamp or a duration.
    Fixed(u64),
    /// One bit per value: a boolean.
    Bits,
    /// Offsets beside a buffer of the bytes they delimit: text or bytes.
    Bytes,
    /// Offsets delimiting the elements of the array that follows: a list.
    List,
    /// A fixed number of elements of the array that follows, and no buffer of its own: a
    /// fixed-size list.
    FixedList(u64),
}

/// One array of a projection: its shape, whether its field or a field it is nested in may hold
/// nulls, and what the rows put in it.
#[derive(Debug, Clone, Copy)]
struct LayoutNode {
    shape: NodeShape,
    may_be_null: bool,
    /// Its elements: one per row for a column, the rows' list elements for a nested array.
    elements: u64,
    /// The bytes its values hold, for text or bytes.
    value_bytes: u64,
}

impl LayoutNode {
    /// What projecting its values allocates: a buffer for each of them as Arrow allocates it, at
    /// a multiple of 64 bytes, sized exactly from these counts; and the validity bitmap, allocated
    /// at its exact size, of an array whose values may be null.
    fn projected_buffers(&self) -> Option<u64> {
        let mut bytes = match self.shape {
            NodeShape::Null => 0,
            NodeShape::Fixed(width) => allocated(self.elements.checked_mul(width)?)?,
            NodeShape::Bits => allocated(self.elements.div_ceil(8))?,
            NodeShape::Bytes => {
                allocated(self.offsets_bytes()?)?.checked_add(allocated(self.value_bytes)?)?
            }
            NodeShape::List => allocated(self.offsets_bytes()?)?,
            NodeShape::FixedList(_) => 0,
        };
        if self.may_be_null {
            bytes = bytes.checked_add(allocated(self.elements.div_ceil(8))?)?;
        }
        Some(bytes)
    }

    /// What Arrow's IPC writer writes for its values into a section's body: each buffer padded to
    /// the 64-byte alignment it writes at, the offsets of an empty array still one offset long,
    /// and the validity bitmap of an array whose values may be null.
    fn body_bytes(&self) -> Option<u64> {
        let mut bytes = match self.shape {
            NodeShape::Null => 0,
            NodeShape::Fixed(width) => padded(self.elements.checked_mul(width)?)?,
            NodeShape::Bits => padded(self.elements.div_ceil(8))?,
            NodeShape::Bytes => {
                padded(self.offsets_bytes()?)?.checked_add(padded(self.value_bytes)?)?
            }
            NodeShape::List => padded(self.offsets_bytes()?)?,
            NodeShape::FixedList(_) => 0,
        };
        if self.may_be_null {
            bytes = bytes.checked_add(padded(self.elements.div_ceil(8))?)?;
        }
        Some(bytes)
    }

    /// The buffers of its own its array data names: its validity, and its offsets or values.
    fn buffers(&self) -> u64 {
        let own = match self.shape {
            NodeShape::Fixed(_) | NodeShape::Bits | NodeShape::List => 1,
            NodeShape::Bytes => 2,
            NodeShape::Null | NodeShape::FixedList(_) => 0,
        };
        own + u64::from(self.may_be_null)
    }

    /// Its offsets: one more than its elements, four bytes each.
    fn offsets_bytes(&self) -> Option<u64> {
        let offsets = self.elements.checked_add(1)?;
        offsets.checked_mul(std::mem::size_of::<i32>().arch_into())
    }
}

/// What a buffer of `bytes` bytes allocates in Arrow, which rounds every buffer it allocates up to
/// a multiple of 64 bytes.
fn allocated(bytes: u64) -> Option<u64> {
    bytes.checked_next_multiple_of(ARROW_BUFFER_ALIGNMENT)
}

/// What a buffer of `bytes` bytes occupies in an IPC body, which pads every buffer to a multiple
/// of 64 bytes.
fn padded(bytes: u64) -> Option<u64> {
    bytes.checked_next_multiple_of(ARROW_BUFFER_ALIGNMENT)
}

/// The alignment Arrow allocates buffers at and its IPC writer pads every buffer and message to.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Arrow allocates buffers in multiples of 64 bytes and its IPC writer aligns to 64"
    )
)]
pub(crate) const ARROW_BUFFER_ALIGNMENT: u64 = 64;

/// What the boxed closures one source array costs a gather of one array: Arrow builds one to copy
/// its values and one to copy its validity bits, each capturing at most two slices and an offset,
/// and keeps a pointer to each and to the source's array data.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "arrow-data's extend closures capture at most two slices and an offset"
    )
)]
const GATHER_EXTEND_CAPTURE_BYTES: usize =
    2 * std::mem::size_of::<&[u8]>() + std::mem::size_of::<usize>();

/// What a projection of rows of one schema holds, array by array of the schema in depth-first
/// order (a column's array, then the array of the item field it nests), counted from the rows
/// themselves: the elements each array holds and the value bytes each text or bytes array holds.
/// [`RuntimeRecordBatch::from_rows`] allocates the projection at exactly these counts.
#[derive(Debug, Clone)]
pub(crate) struct RowsLayout {
    nodes: Vec<LayoutNode>,
    /// Where each column's array is among `nodes`.
    columns: Vec<usize>,
    rows: u64,
}

impl RowsLayout {
    /// The layout of no rows of `schema`, or the field whose type Nervix does not carry.
    pub(crate) fn new(schema: &ArrowSchema) -> error_stack::Result<Self, RuntimeSchemaError> {
        let mut nodes = Vec::new();
        let mut columns = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            columns.push(nodes.len());
            Self::push_nodes(&mut nodes, field, false)?;
        }
        Ok(Self {
            nodes,
            columns,
            rows: 0,
        })
    }

    /// The layout of a direct projection with one count of elements and text or binary bytes per
    /// array. Each column is followed by its nested arrays in schema order.
    pub(crate) fn for_counted_columns(
        schema: &ArrowSchema,
        rows: u64,
        counts: &[(u64, u64)],
    ) -> error_stack::Result<Self, RuntimeSchemaError> {
        let mut layout = Self::new(schema)?;
        if layout.nodes.len() != counts.len() {
            return Err(Report::new(RuntimeSchemaError::LayoutUnaddressable));
        }
        layout.rows = rows;
        for (node, &(elements, value_bytes)) in layout.nodes.iter_mut().zip(counts) {
            node.elements = elements;
            node.value_bytes = value_bytes;
        }
        Ok(layout)
    }

    /// The layout of all rows of `batch`, a slice of a larger batch counting its own rows only.
    pub(crate) fn of_batch(batch: &RecordBatch) -> error_stack::Result<Self, RuntimeSchemaError> {
        let mut layout = Self::new(batch.schema_ref())?;
        let rows = batch.num_rows();
        for column in 0..batch.num_columns() {
            layout.count_rows(column, batch, column, 0..rows)?;
        }
        layout.rows = rows.arch_into();
        Ok(layout)
    }

    /// Appends the arrays `field` lays out, its own and those of the item fields it nests.
    fn push_nodes(
        nodes: &mut Vec<LayoutNode>,
        field: &ArrowField,
        within_nullable: bool,
    ) -> error_stack::Result<(), RuntimeSchemaError> {
        let (shape, item) = match field.data_type() {
            ArrowDataType::Null => (NodeShape::Null, None),
            ArrowDataType::Boolean => (NodeShape::Bits, None),
            ArrowDataType::Utf8 | ArrowDataType::Binary => (NodeShape::Bytes, None),
            ArrowDataType::List(item) => (NodeShape::List, Some(item)),
            ArrowDataType::FixedSizeList(item, size) => {
                let size = u64::try_from(*size).map_err(|_| {
                    Report::new(RuntimeSchemaError::UnsupportedLayout {
                        data_type: field.data_type().clone(),
                    })
                })?;
                (NodeShape::FixedList(size), Some(item))
            }
            data_type => match data_type.primitive_width() {
                Some(width) => (NodeShape::Fixed(width.arch_into()), None),
                None => {
                    return Err(Report::new(RuntimeSchemaError::UnsupportedLayout {
                        data_type: data_type.clone(),
                    }));
                }
            },
        };
        let may_be_null = shape != NodeShape::Null && (within_nullable || field.is_nullable());
        nodes.push(LayoutNode {
            shape,
            may_be_null,
            elements: 0,
            value_bytes: 0,
        });
        match item {
            Some(item) => Self::push_nodes(nodes, item, may_be_null),
            None => Ok(()),
        }
    }

    /// The rows counted so far.
    pub(crate) fn rows(&self) -> u64 {
        self.rows
    }

    /// Counts `row`, whose batch has this layout's schema, as one more row of the projection.
    pub(crate) fn add(&mut self, row: &RuntimeRow) -> error_stack::Result<(), RuntimeSchemaError> {
        let columns = row.batch.batch().num_columns();
        self.expect_columns(columns)?;
        for column in 0..columns {
            self.count_column(column, row, column)?;
        }
        self.count_row(row)
    }

    /// Counts `row` as one more row of the projection, whose columns are `sources` of the row's
    /// batch, in this layout's order.
    pub(crate) fn add_columns(
        &mut self,
        row: &RuntimeRow,
        sources: &[usize],
    ) -> error_stack::Result<(), RuntimeSchemaError> {
        self.expect_columns(sources.len())?;
        for (column, source) in sources.iter().enumerate() {
            self.count_column(column, row, *source)?;
        }
        self.count_row(row)
    }

    /// Refuses a row that gives `found` columns when this layout has another number of them.
    fn expect_columns(&self, found: usize) -> error_stack::Result<(), RuntimeSchemaError> {
        if found == self.columns.len() {
            return Ok(());
        }
        Err(Report::new(RuntimeSchemaError::ColumnCountMismatch {
            expected: self.columns.len(),
            found,
        }))
    }

    /// Counts what `row` holds in column `source` of its batch as this layout's `column`.
    fn count_column(
        &mut self,
        column: usize,
        row: &RuntimeRow,
        source: usize,
    ) -> error_stack::Result<(), RuntimeSchemaError> {
        let batch = row.batch.batch();
        let end = row.row.checked_add(1).ok_or_else(|| {
            Report::new(RuntimeSchemaError::RowOutOfBounds {
                row: row.row,
                rows: batch.num_rows(),
            })
        })?;
        self.count_rows(column, batch, source, row.row..end)
    }

    /// Counts what the rows `rows` of `batch` hold in its column `source` as this layout's
    /// `column`. A text, bytes or list column reads its offsets at both ends of the range only, so
    /// the count takes one step for each array, whatever the number of rows.
    fn count_rows(
        &mut self,
        column: usize,
        batch: &RecordBatch,
        source: usize,
        rows: Range<usize>,
    ) -> error_stack::Result<(), RuntimeSchemaError> {
        let Some(&node) = self.columns.get(column) else {
            return Err(Report::new(RuntimeSchemaError::ColumnOutOfBounds {
                column,
                columns: self.columns.len(),
            }));
        };
        let Some(array) = batch.columns().get(source) else {
            return Err(Report::new(RuntimeSchemaError::ColumnOutOfBounds {
                column: source,
                columns: batch.num_columns(),
            }));
        };
        self.count(node, array.as_ref(), rows.start, rows.end)
    }

    /// Counts `row` itself, once its columns are counted.
    fn count_row(&mut self, row: &RuntimeRow) -> error_stack::Result<(), RuntimeSchemaError> {
        self.rows = self.rows.checked_add(1).ok_or_else(|| {
            Report::new(RuntimeSchemaError::RowOutOfBounds {
                row: row.row,
                rows: row.batch.batch().num_rows(),
            })
        })?;
        Ok(())
    }

    /// Counts the elements `start..end` of `array`, the array of node `node`, and the elements of
    /// the arrays they nest.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "external Arrow arrays and builders own their generic data access effects"
        )
    )]
    fn count(
        &mut self,
        node: usize,
        array: &dyn Array,
        start: usize,
        end: usize,
    ) -> error_stack::Result<(), RuntimeSchemaError> {
        let out_of_bounds = || {
            Report::new(RuntimeSchemaError::RowOutOfBounds {
                row: end,
                rows: array.len(),
            })
        };
        let Some(entry) = self.nodes.get_mut(node) else {
            return Err(Report::new(RuntimeSchemaError::ColumnOutOfBounds {
                column: node,
                columns: self.nodes.len(),
            }));
        };
        let unsupported = || {
            Report::new(RuntimeSchemaError::UnsupportedLayout {
                data_type: array.data_type().clone(),
            })
        };
        let count: u64 = end
            .checked_sub(start)
            .ok_or_else(out_of_bounds)?
            .arch_into();
        entry.elements = entry
            .elements
            .checked_add(count)
            .ok_or_else(out_of_bounds)?;
        match entry.shape {
            NodeShape::Null | NodeShape::Fixed(_) | NodeShape::Bits => Ok(()),
            NodeShape::Bytes => {
                let offsets = if let Some(text) = array.as_string_opt::<i32>() {
                    text.value_offsets()
                } else if let Some(bytes) = array.as_binary_opt::<i32>() {
                    bytes.value_offsets()
                } else {
                    return Err(unsupported());
                };
                let bytes = offset_span(offsets, start, end).ok_or_else(out_of_bounds)?;
                entry.value_bytes = entry
                    .value_bytes
                    .checked_add(bytes.arch_into())
                    .ok_or_else(out_of_bounds)?;
                Ok(())
            }
            NodeShape::List => {
                let list = array.as_list_opt::<i32>().ok_or_else(unsupported)?;
                let offsets = list.value_offsets();
                let first = offsets.get(start).ok_or_else(out_of_bounds)?;
                let last = offsets.get(end).ok_or_else(out_of_bounds)?;
                let first = usize::try_from(*first).map_err(|_| out_of_bounds())?;
                let last = usize::try_from(*last).map_err(|_| out_of_bounds())?;
                let child = node.checked_add(1).ok_or_else(out_of_bounds)?;
                self.count(child, list.values().as_ref(), first, last)
            }
            NodeShape::FixedList(size) => {
                let list = array.as_fixed_size_list_opt().ok_or_else(unsupported)?;
                let size = usize::try_from(size).map_err(|_| out_of_bounds())?;
                let first = start.checked_mul(size).ok_or_else(out_of_bounds)?;
                let last = end.checked_mul(size).ok_or_else(out_of_bounds)?;
                let child = node.checked_add(1).ok_or_else(out_of_bounds)?;
                self.count(child, list.values().as_ref(), first, last)
            }
        }
    }

    /// What projecting the counted rows allocates for their arrays' buffers, each sized exactly
    /// from its counts. Nothing when that does not fit a `u64`.
    pub(crate) fn projected_buffers(&self) -> Option<u64> {
        let mut bytes = 0_u64;
        for node in &self.nodes {
            bytes = bytes.checked_add(node.projected_buffers()?)?;
        }
        Some(bytes)
    }

    /// What Arrow's IPC writer writes for the counted rows into a section's body, at most. Nothing
    /// when that does not fit a `u64`.
    pub(crate) fn body_bytes(&self) -> Option<u64> {
        let mut bytes = 0_u64;
        for node in &self.nodes {
            bytes = bytes.checked_add(node.body_bytes()?)?;
        }
        Some(bytes)
    }

    /// The most Arrow's IPC writer adds to the values of any rows of this layout's schema to align
    /// their buffers, however many rows there are. Nothing when that does not fit a `u64`.
    pub(crate) fn body_padding(&self) -> Option<u64> {
        let mut bytes = 0_u64;
        for node in &self.nodes {
            let padding = node.buffers().checked_mul(ARROW_BUFFER_ALIGNMENT)?;
            bytes = bytes.checked_add(padding)?;
        }
        Some(bytes)
    }

    /// The most each row adds to what a section's body says of nulls. An array says it of all of its
    /// elements once one of them is null. A row has as many elements in a list of fixed size as that
    /// size, and none that is null in a list of any other size. Nothing when that does not fit a
    /// `u64`.
    pub(crate) fn row_validity_bytes(&self) -> Option<u64> {
        let mut bits = 0_u64;
        for (index, start) in self.columns.iter().enumerate() {
            let end = match self.columns.get(index.checked_add(1)?) {
                Some(next) => *next,
                None => self.nodes.len(),
            };
            let mut elements = 1_u64;
            for node in self.nodes.get(*start..end)? {
                if node.may_be_null {
                    bits = bits.checked_add(elements)?;
                }
                match node.shape {
                    NodeShape::FixedList(size) => elements = elements.checked_mul(size)?,
                    NodeShape::List => break,
                    NodeShape::Null | NodeShape::Fixed(_) | NodeShape::Bits | NodeShape::Bytes => {}
                }
            }
        }
        Some(bits.div_ceil(8))
    }

    /// What directly constructing the columns holds: their buffers and shared array allocations,
    /// and the temporary array data and buffer lists used to build null list columns.
    pub(crate) fn direct_projection_bytes(&self) -> Option<u64> {
        let buffers = self.projected_buffers()?;
        let arrays = self.projected_arrays()?;
        let data_buffers = arrow_body::ARRAY_DATA_BUFFERS
            .checked_mul(std::mem::size_of::<arrow_buffer::Buffer>())?;
        let array_data = std::mem::size_of::<arrow_data::ArrayData>().checked_add(data_buffers)?;
        let scratch: u64 = self.nodes.len().checked_mul(array_data)?.arch_into();
        buffers.checked_add(arrays)?.checked_add(scratch)
    }

    /// What gathering the counted rows into new arrays holds beside the arrays' buffers, at most,
    /// counting every row as a batch of its own, which is the most sources a gather can have:
    /// - the row selections, sized for every row; the list of sources and the table that finds a
    ///   source by its batch, each grown one source at a time;
    /// - for the one column gathered at a time: every source's array data, cloned with the list of
    ///   its buffers; the source's array data, the closures that copy its values and validity, and
    ///   the closure state they capture, for every array of the column; and the builder of every
    ///   array of the column with the array data it freezes into;
    /// - and every gathered array's own shared allocation, the shared handle of each of its
    ///   buffers, and the batch's list of columns.
    ///
    /// Nothing when that does not fit a `u64`.
    pub(crate) fn gather_working(&self) -> Option<u64> {
        let rows = usize::try_from(self.rows).ok()?;
        self.row_bookkeeping(rows)?
            .checked_add(self.column_working(rows)?.arch_into())?
            .checked_add(self.projected_arrays()?)
    }

    /// What a gather of `rows` rows keeps for the rows themselves: their selections, the list of
    /// their sources and the table that finds a source by its batch.
    fn row_bookkeeping(&self, rows: usize) -> Option<u64> {
        let selections = rows.checked_mul(std::mem::size_of::<(usize, usize)>())?;
        let sources =
            grown_vector_peak(rows.checked_mul(std::mem::size_of::<&RuntimeRecordBatch>())?)?;
        let lookup = hash_table_peak(hash_set_bytes::<(usize, usize)>(rows)?)?;
        u64::try_from(selections.checked_add(sources)?)
            .ok()?
            .checked_add(lookup)
    }

    /// The most gathering one column of `rows` rows, each from a source of its own, holds while it
    /// builds that column: every source's array data and the closures that copy its values and
    /// validity, for every array of the column, and every array's builder.
    fn column_working(&self, rows: usize) -> Option<usize> {
        let data = std::mem::size_of::<arrow_data::ArrayData>();
        let data_buffers = arrow_body::ARRAY_DATA_BUFFERS
            .checked_mul(std::mem::size_of::<arrow_buffer::Buffer>())?;
        let closure =
            std::mem::size_of::<Box<dyn Fn()>>().checked_add(GATHER_EXTEND_CAPTURE_BYTES)?;
        let per_source_node = data
            .checked_add(data_buffers)?
            .checked_add(std::mem::size_of::<&arrow_data::ArrayData>())?
            .checked_add(closure.checked_mul(2)?)?;
        let per_node = std::mem::size_of::<MutableArrayData<'static>>()
            .checked_add(closure)?
            .checked_add(data)?
            .checked_add(data_buffers)?;
        let mut most = 0_usize;
        for (index, start) in self.columns.iter().enumerate() {
            let end = match self.columns.get(index.checked_add(1)?) {
                Some(next) => *next,
                None => self.nodes.len(),
            };
            let nodes = end.checked_sub(*start)?;
            let sources = rows.checked_mul(nodes)?.checked_mul(per_source_node)?;
            let builders = nodes.checked_mul(per_node)?;
            most = most.max(sources.checked_add(builders)?);
        }
        Some(most)
    }

    /// What the projected arrays hold beside their buffers: every array's own shared allocation,
    /// the shared handle of each of its buffers, and the batch's list of columns.
    fn projected_arrays(&self) -> Option<u64> {
        let array: u64 = arrow_body::decoded_array_bytes()?.arch_into();
        let mut arrays = 0_u64;
        for node in &self.nodes {
            let handles = node
                .buffers()
                .checked_mul(arrow_body::SHARED_BUFFER_BYTES)?;
            arrays = arrays.checked_add(array)?.checked_add(handles)?;
        }
        let columns = self
            .columns
            .len()
            .checked_mul(std::mem::size_of::<ArrayRef>())?;
        arrays.checked_add(columns.arch_into())
    }

    /// Makes this layout's counts those of `other`, a layout of the same schema, keeping this
    /// layout's own allocation.
    pub(crate) fn copy_counts_from(&mut self, other: &Self) {
        self.nodes.clone_from(&other.nodes);
        self.columns.clone_from(&other.columns);
        self.rows = other.rows;
    }

    /// Forgets every row counted so far.
    pub(crate) fn clear_counts(&mut self) {
        for node in &mut self.nodes {
            node.elements = 0;
            node.value_bytes = 0;
        }
        self.rows = 0;
    }

    /// The capacities that gather column `column` at exactly the counted sizes.
    pub(super) fn capacities(&self, column: usize) -> Option<Capacities> {
        let start = *self.columns.get(column)?;
        self.node_capacities(start)
    }

    fn node_capacities(&self, node: usize) -> Option<Capacities> {
        let entry = self.nodes.get(node)?;
        let elements = usize::try_from(entry.elements).ok()?;
        match entry.shape {
            NodeShape::Null | NodeShape::Fixed(_) | NodeShape::Bits => {
                Some(Capacities::Array(elements))
            }
            NodeShape::Bytes => Some(Capacities::Binary(
                elements,
                Some(usize::try_from(entry.value_bytes).ok()?),
            )),
            NodeShape::List | NodeShape::FixedList(_) => {
                let child = self.node_capacities(node.checked_add(1)?)?;
                Some(Capacities::List(elements, Some(Box::new(child))))
            }
        }
    }
}

/// The bytes `offsets` delimit between elements `start` and `end`.
fn offset_span(offsets: &[i32], start: usize, end: usize) -> Option<usize> {
    let first = usize::try_from(*offsets.get(start)?).ok()?;
    let last = usize::try_from(*offsets.get(end)?).ok()?;
    last.checked_sub(first)
}

/// The bytes the rows of `array` carry: what their values, their offsets and the validity bits of
/// `array` take for these rows alone. Nothing for an array Arrow cannot measure.
///
/// An array cut from a longer one shares that array's buffers. Arrow measures the cut of each
/// buffer, but a cut list keeps the elements of every list of the longer array, and Arrow measures
/// them all. So only the elements these rows' own lists hold are measured here.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "external Arrow arrays and builders own their generic data access effects"
    )
)]
pub(crate) fn carried_bytes(array: &dyn Array) -> Option<u64> {
    let (offsets, elements) = if let Some(list) = array.as_list_opt::<i32>() {
        let offsets = list.value_offsets();
        let first = usize::try_from(*offsets.first()?).ok()?;
        let count = offset_span(offsets, 0, list.len())?;
        let offsets = list.len().checked_mul(std::mem::size_of::<i32>())?;
        (offsets, list.values().slice(first, count))
    } else if let Some(list) = array.as_fixed_size_list_opt() {
        // A cut list of a fixed size holds the elements of its own rows only, and no offsets.
        (0, ArrayRef::clone(list.values()))
    } else {
        let bytes = array.to_data().get_slice_memory_size().ok()?;
        return Some(bytes.arch_into());
    };
    let validity = if array.nulls().is_some() {
        array.len().div_ceil(8)
    } else {
        0
    };
    let own: u64 = offsets.checked_add(validity)?.arch_into();
    own.checked_add(carried_bytes(elements.as_ref())?)
}

impl RuntimeValue {
    /// What this value's remote form ([`Self::to_remote`]) takes, as a field value or a list
    /// element alike, by the representation of both remote forms: the heap the remote value owns,
    /// what archiving it writes beyond the archived value its parent holds inline, and the
    /// serializer resolvers that writing holds at once. Nothing when that does not fit a `u64`.
    pub(crate) fn remote_footprint(&self) -> Option<RemoteFootprint> {
        match self {
            Self::String(text) => {
                // A clone is exactly as long as its text, and the archive writes the text at most
                // once beyond the archived value.
                let length: u64 = text.len().arch_into();
                Some(RemoteFootprint {
                    heap: length,
                    archived: length,
                    resolvers: 0,
                    growing: 0,
                })
            }
            Self::Datetime(_) => Some(RemoteFootprint {
                heap: REMOTE_DATETIME_TEXT_CAPACITY,
                archived: REMOTE_DATETIME_TEXT_CAPACITY,
                resolvers: 0,
                growing: REMOTE_DATETIME_WRITER_CAPACITY,
            }),
            Self::Array(elements) | Self::Vec(elements) => RemoteFootprint::of_elements(elements),
            // The remote decimal is boxed, and its archive writes the boxed value out of line
            // behind the padding that aligns it.
            Self::Decimal(_) => {
                let archived = std::mem::size_of::<rkyv::Archived<RemoteDecimal>>()
                    .checked_add(alignment_padding::<rkyv::Archived<RemoteDecimal>>())?;
                Some(RemoteFootprint {
                    heap: std::mem::size_of::<RemoteDecimal>().arch_into(),
                    archived: archived.arch_into(),
                    resolvers: 0,
                    growing: 0,
                })
            }
            Self::U8(_)
            | Self::I8(_)
            | Self::U16(_)
            | Self::I16(_)
            | Self::U32(_)
            | Self::I32(_)
            | Self::U64(_)
            | Self::I64(_)
            | Self::Bool(_)
            | Self::Duration(_)
            | Self::F32(_)
            | Self::F64(_) => Some(RemoteFootprint::default()),
        }
    }

    /// What converting `remote` takes, from the remote value itself: the heap of the runtime value
    /// [`Self::from_remote`] builds from it, and the canonical JSON text [`Self::to_json_value`]
    /// renders that value to, with the heap of the JSON value it renders through. Nothing when that
    /// does not fit a `u64`.
    pub(crate) fn conversion_from_remote(remote: &RemoteRuntimeValue) -> Option<ValueConversion> {
        RemoteValuePart::of_value(remote).conversion()
    }

    /// The heap this value owns: a text's capacity, or a list's elements and theirs. Nothing when
    /// that does not fit a `u64`.
    pub(crate) fn heap_bytes(&self) -> Option<u64> {
        match self {
            Self::String(text) => Some(text.capacity().arch_into()),
            Self::Array(elements) | Self::Vec(elements) => {
                let mut heap = u64::try_from(
                    elements
                        .capacity()
                        .checked_mul(std::mem::size_of::<RuntimeValue>())?,
                )
                .ok()?;
                for element in elements {
                    heap = heap.checked_add(element.heap_bytes()?)?;
                }
                Some(heap)
            }
            Self::U8(_)
            | Self::I8(_)
            | Self::U16(_)
            | Self::I16(_)
            | Self::U32(_)
            | Self::I32(_)
            | Self::U64(_)
            | Self::I64(_)
            | Self::Bool(_)
            | Self::Datetime(_)
            | Self::Duration(_)
            | Self::F32(_)
            | Self::F64(_) => Some(0),
            Self::Decimal(_) => Some(std::mem::size_of::<DecimalValue>().arch_into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, FixedSizeListArray, Int64Array, ListArray, StringArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use nervix_primitives::sync::StdArc;

    use super::*;

    /// How many elements the list of each of the tests' rows holds.
    const LENGTHS: [usize; 5] = [3, 0, 1, 7, 2];

    fn item(array: &ArrayRef) -> StdArc<ArrowField> {
        StdArc::new(ArrowField::new("item", array.data_type().clone(), false))
    }

    /// Lists of [`LENGTHS`] elements taken from `elements` in order.
    fn lists(elements: ArrayRef) -> ArrayRef {
        let offsets = OffsetBuffer::<i32>::from_lengths(LENGTHS);
        StdArc::new(ListArray::new(item(&elements), offsets, elements, None))
    }

    /// Lists of two elements each, taken from `elements` in order.
    fn pairs(elements: ArrayRef) -> ArrayRef {
        StdArc::new(FixedSizeListArray::new(item(&elements), 2, elements, None))
    }

    fn integers(count: i64) -> ArrayRef {
        StdArc::new(Int64Array::from_iter_values(0..count))
    }

    fn texts(count: usize) -> ArrayRef {
        StdArc::new(StringArray::from_iter_values(
            (0..count).map(|index| "x".repeat(index)),
        ))
    }

    fn carried(array: &ArrayRef) -> u64 {
        carried_bytes(array.as_ref()).expect("Arrow measures the test's arrays")
    }

    /// Wherever a column is cut in two, the halves together carry what the whole column does,
    /// also when its rows hold lists.
    #[test]
    fn the_two_halves_of_a_cut_column_carry_what_the_column_does() {
        let elements: usize = LENGTHS.iter().sum();
        assert_eq!(elements, 13);
        let columns = [
            integers(5),
            texts(5),
            lists(integers(13)),
            lists(texts(13)),
            lists(pairs(integers(26))),
            pairs(integers(10)),
            pairs(lists(integers(13)).slice(0, 4)),
        ];
        for column in columns {
            let whole = carried(&column);
            for cut in 0..=column.len() {
                let first = carried(&column.slice(0, cut));
                let rest = carried(&column.slice(cut, column.len() - cut));
                assert_eq!(first + rest, whole, "{} cut at {cut}", column.data_type());
            }
        }
    }

    /// A list carries its offset and its own elements, and a list within it the same. A column
    /// that may hold nulls carries a bit for each row beside them.
    #[test]
    fn a_list_carries_its_offset_and_its_own_elements() {
        let column = lists(integers(13));
        assert_eq!(carried(&column), 5 * 4 + 13 * 8);
        assert_eq!(carried(&column.slice(3, 1)), 4 + 7 * 8);
        assert_eq!(carried(&column.slice(1, 1)), 4);

        let nested = lists(pairs(integers(26)));
        assert_eq!(carried(&nested.slice(3, 1)), 4 + 7 * 2 * 8);

        let elements = integers(13);
        let nullable: ArrayRef = StdArc::new(ListArray::new(
            item(&elements),
            OffsetBuffer::<i32>::from_lengths(LENGTHS),
            elements,
            Some(NullBuffer::from(vec![true, false, true, true, true])),
        ));
        assert_eq!(carried(&nullable), 1 + 5 * 4 + 13 * 8);
        assert_eq!(carried(&nullable.slice(3, 1)), 1 + 4 + 7 * 8);
    }
}
