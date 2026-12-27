//! The native PostgreSQL parameters of one emitter write.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Typed SQLx bindings, the representable shapes of PostgreSQL arrays, and the size
//!   those bindings add to an insert.
//! - **Depends on.** Arrow, the row emitter's mapped records, and SQLx's PostgreSQL codec.
//! - **Must not know.** When an insert retries, how the emitter verifies a table, or graph routing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the PostgreSQL parameter encoding boundary")
)]

use std::{mem::size_of, ops::Range};

use arrow_array::{
    Array, RecordBatch,
    cast::AsArray as _,
    types::{
        Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
        Int64Type, TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_schema::DataType;
use chrono::{DateTime, Utc};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    MappedEmitterMember, MappedEmitterRows, PerRecordOutcome, RejectedEmitterMember,
    SqlDecimalDigits, SqlDecimalRefusal,
};
use sqlx::{
    postgres::{PgArguments, PgBindIterExt, Postgres},
    query::Query,
};

use super::{
    ARRAY_HEADER_BYTES, ColumnType, ELEMENT_LENGTH_BYTES, GUARD_PARAMETERS, PostgresTableEmitter,
    decimals::NumericParameter,
};

/// PostgreSQL's MAXDIM. An outer empty list, unlike a list holding empty sublists, has a native
/// empty-array representation.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "PostgreSQL's MAXDIM is six")
)]
const MAX_DIMENSIONS: usize = 6;

pub(super) type InsertQuery<'a> = Query<'a, Postgres, PgArguments>;

#[derive(Debug, thiserror::Error)]
#[error(
    "{} VALUES column '{column}' has unsupported exact type {data_type}",
    PostgresTableEmitter::KIND
)]
pub(super) struct UnsupportedMappedColumn {
    column: String,
    data_type: DataType,
}

#[derive(Debug, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "an unrepresentable array refuses only its own record"
    )
)]
enum ArrayShapeError {
    #[error("Postgres arrays hold at most six dimensions")]
    Dimensions,
    #[error("Postgres arrays cannot hold a null sublist")]
    NullSublist,
    #[error("Postgres arrays cannot hold an empty sublist")]
    EmptySublist,
    #[error("Postgres arrays require equally long sublists at each level")]
    UnevenSublists,
}

#[derive(Debug, thiserror::Error)]
#[error("mapped column {column} cannot be stored: {cause}")]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(outcome, reason = "the shape refusal names the column of one record")
)]
struct RefusedColumn {
    column: usize,
    cause: ValueRefusal,
}

#[derive(Debug, thiserror::Error)]
enum ValueRefusal {
    #[error(transparent)]
    Array(#[from] ArrayShapeError),
    #[error(transparent)]
    Decimal(#[from] SqlDecimalRefusal),
}

/// A write packs independent one-dimensional driver parameters. For a list column, the first
/// parameter holds its elements in row order and the next parameters describe each row's slice
/// and strides. PostgreSQL builds the row's own array from that slice, including for nested
/// rectangular arrays. This keeps one statement and a fixed number of parameters per insert,
/// independent of the number or shapes of its rows.
pub(super) struct Bindings<'a> {
    columns: Vec<Column<'a>>,
    pub(super) members: Vec<MappedEmitterMember>,
    element_ends: Vec<u64>,
}

impl<'a> Bindings<'a> {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "Arrow supplies the typed arrays of each projected record")
    )]
    pub(super) fn new(
        rows: &MappedEmitterRows<'a>,
        outcome: &mut PerRecordOutcome<nervix_connector::EmitterRecordPosition>,
    ) -> error_stack::Result<Self, UnsupportedMappedColumn> {
        Self::for_members(rows, outcome, rows.members(), &[])
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "Arrow supplies the typed arrays of each projected record")
    )]
    pub(super) fn for_members(
        rows: &MappedEmitterRows<'a>,
        outcome: &mut PerRecordOutcome<nervix_connector::EmitterRecordPosition>,
        members: impl IntoIterator<Item = MappedEmitterMember>,
        decimals: &[Option<SqlDecimalDigits>],
    ) -> error_stack::Result<Self, UnsupportedMappedColumn> {
        let members = members.into_iter();
        let (count, _) = members.size_hint();
        let mut bindings = Self {
            columns: Vec::new(),
            members: Vec::with_capacity(count),
            element_ends: Vec::with_capacity(count),
        };
        let Some(first) = rows.carriers.first() else {
            return Ok(bindings);
        };
        for (column, array) in rows.target_columns.iter().zip(first.batch.columns()) {
            let data_type = array.data_type();
            let Some(binding) = Column::new(data_type) else {
                return Err(Report::new(UnsupportedMappedColumn {
                    column: column.clone(),
                    data_type: data_type.clone(),
                }));
            };
            bindings.columns.push(binding);
        }

        if decimals.is_empty()
            && bindings
                .columns
                .iter()
                .all(|column| column.array_rows.is_none())
        {
            bindings.bind_scalar_rows(rows, members);
            return Ok(bindings);
        }

        let mut slices = Vec::with_capacity(bindings.columns.len());
        let mut bytes = 0;
        for member in members {
            let batch = rows.carriers[member.carrier].batch;
            if let Err(refused) = bindings.slices(batch, member.row, decimals, &mut slices) {
                let name = &rows.target_columns[refused.column];
                outcome.reject(RejectedEmitterMember::invalid(
                    rows.position(member),
                    rows.occurred_at(member),
                    format!(
                        "{} VALUES column '{name}': {}",
                        PostgresTableEmitter::KIND,
                        refused.cause
                    ),
                    [PostgresTableEmitter::mapped_field(name)],
                ));
                continue;
            }
            for (column, slice) in bindings.columns.iter_mut().zip(slices.drain(..)) {
                bytes = add_bytes(bytes, column.append(slice));
            }
            bindings.members.push(member);
            bindings.element_ends.push(bytes);
        }
        Ok(bindings)
    }

    /// Scalar rows carry no list shape or decimal constraint to check before binding.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the selected rows and Arrow columns supply the scalar bindings"
        )
    )]
    fn bind_scalar_rows(
        &mut self,
        rows: &MappedEmitterRows<'a>,
        members: impl Iterator<Item = MappedEmitterMember>,
    ) {
        let mut bytes = 0;
        for member in members {
            let batch = rows.carriers[member.carrier].batch;
            let end = member.row.checked_add(1).assured("the row is in its array");
            for (index, column) in self.columns.iter_mut().enumerate() {
                let array = batch.column(index).as_ref();
                bytes = add_bytes(bytes, column.values.append(array, member.row..end));
            }
            self.members.push(member);
            self.element_ends.push(bytes);
        }
    }

    fn slices(
        &self,
        batch: &'a RecordBatch,
        row: usize,
        decimals: &[Option<SqlDecimalDigits>],
        slices: &mut Vec<ColumnSlice<'a>>,
    ) -> Result<(), RefusedColumn> {
        slices.clear();
        for (index, column) in self.columns.iter().enumerate() {
            let array = batch.column(index).as_ref();
            let slice = column.slice(array, row).map_err(|shape| RefusedColumn {
                column: index,
                cause: shape.into(),
            })?;
            slices.push(slice);
        }
        for (index, (slice, digits)) in slices.iter().zip(decimals).enumerate() {
            if let Some(digits) = digits {
                slice.check_digits(*digits).map_err(|cause| RefusedColumn {
                    column: index,
                    cause: cause.into(),
                })?;
            }
        }
        Ok(())
    }

    pub(super) fn array_columns(&self) -> impl Iterator<Item = usize> {
        self.columns
            .iter()
            .enumerate()
            .filter_map(|(index, column)| column.array_rows.as_ref().map(|_| index))
    }

    pub(super) fn sql(&self, target_types: &[ColumnType]) -> BindingsSql {
        let mut layout = BindingsSql {
            select: Vec::with_capacity(self.columns.len()),
            unnest: Vec::with_capacity(self.columns.len()),
            aliases: Vec::with_capacity(self.columns.len()),
            parameters: 0,
        };
        for (index, (column, target)) in self.columns.iter().zip(target_types).enumerate() {
            let value = layout.parameter();
            let expression = match &column.array_rows {
                Some(arrays) => layout.array_expression(index, &value, arrays.stride_count),
                None => layout.unnest_column(value, format!("value_{index}")),
            };
            layout.select.push(column.values.cast(&expression, target));
        }
        layout
    }

    pub(super) fn bind<'q>(
        &'q self,
        mut query: InsertQuery<'q>,
        members: Range<usize>,
    ) -> InsertQuery<'q> {
        for column in &self.columns {
            query = column.bind(query, members.clone());
        }
        query
    }

    pub(super) fn element_bytes(&self, members: Range<usize>) -> u64 {
        let start = match members.start.checked_sub(1) {
            Some(previous) => self.element_ends[previous],
            None => 0,
        };
        let last = members
            .end
            .checked_sub(1)
            .assured("an insert carries at least one row");
        self.element_ends[last]
            .checked_sub(start)
            .assured("later rows include the size of earlier rows")
    }
}

pub(super) struct BindingsSql {
    pub(super) select: Vec<String>,
    pub(super) unnest: Vec<String>,
    pub(super) aliases: Vec<String>,
    parameters: u64,
}

impl BindingsSql {
    fn parameter(&mut self) -> String {
        self.parameters = add_bytes(self.parameters, 1);
        let position = add_bytes(self.parameters, count(GUARD_PARAMETERS));
        format!("${position}")
    }

    pub(super) fn header_bytes(&self) -> u64 {
        self.parameters
            .checked_mul(ARRAY_HEADER_BYTES)
            .assured("there are only a fixed number of parameters per mapped column")
    }

    fn unnest_column(&mut self, parameter: String, alias: String) -> String {
        self.unnest.push(parameter);
        let expression = format!("t.{alias}");
        self.aliases.push(alias);
        expression
    }

    fn shape_column(&mut self, alias: String) -> String {
        let parameter = self.parameter();
        self.unnest_column(parameter, alias)
    }

    /// The array constructor over a subquery adds a dimension when that subquery returns
    /// equally shaped arrays. Each level visits the slices of one stride in ascending order.
    /// PostgreSQL's array constructor and SQLx's parameter codec own all array syntax and bytes.
    fn array_expression(&mut self, column: usize, value: &str, stride_count: usize) -> String {
        let first = self.shape_column(format!("first_{column}"));
        let last = self.shape_column(format!("last_{column}"));
        let slice = format!("{value}[{first}:{last}]");
        let mut strides = Vec::with_capacity(stride_count);
        for level in 0..stride_count {
            strides.push(self.shape_column(format!("stride_{column}_{level}")));
        }
        let Some(last_stride) = strides.last() else {
            return slice;
        };
        let mut part = format!("part_{stride_count}");
        let mut expression = format!("{value}[{part}:{part} + {last_stride} - 1]");
        for (level, stride) in strides.iter().enumerate().rev() {
            let (lower, upper) = match level.checked_sub(1) {
                None => (first.clone(), last.clone()),
                Some(previous) => {
                    let parent = format!("part_{level}");
                    let upper = format!("{parent} + {} - 1", strides[previous]);
                    (parent, upper)
                }
            };
            expression = format!(
                "ARRAY(SELECT {expression} FROM pg_catalog.generate_series({lower}, {upper}, \
                 {stride}) AS {part} ORDER BY {part})"
            );
            part = format!("part_{level}");
        }
        format!("CASE WHEN {first} IS NULL OR {first} > {last} THEN {slice} ELSE {expression} END")
    }
}

struct Column<'a> {
    values: Values<'a>,
    array_rows: Option<ArrayRows>,
}

struct ArrayRows {
    dimensions: usize,
    stride_count: usize,
    rows: Vec<Option<ArrayRow>>,
}

struct ArrayRow {
    elements: Range<usize>,
    strides: [usize; MAX_DIMENSIONS],
}

enum ColumnSlice<'a> {
    Scalar {
        array: &'a dyn Array,
        row: usize,
    },
    NullArray,
    Array {
        values: &'a dyn Array,
        elements: Range<usize>,
        strides: [usize; MAX_DIMENSIONS],
    },
}

impl ColumnSlice<'_> {
    fn check_digits(&self, digits: SqlDecimalDigits) -> Result<(), SqlDecimalRefusal> {
        match self {
            Self::Scalar { array, row } => Self::check_element(*array, *row, digits),
            Self::NullArray => Ok(()),
            Self::Array {
                values, elements, ..
            } => {
                for element in elements.clone() {
                    Self::check_element(*values, element, digits)?;
                }
                Ok(())
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "Arrow supplies the null and decimal type of the bound element")
    )]
    fn check_element(
        array: &dyn Array,
        row: usize,
        digits: SqlDecimalDigits,
    ) -> Result<(), SqlDecimalRefusal> {
        if array.is_null(row) {
            return Ok(());
        }
        if let DataType::Decimal128(_, _) = array.data_type() {
            return digits.check(&array.as_primitive::<Decimal128Type>().value_as_string(row));
        }
        digits.check(&array.as_primitive::<Decimal256Type>().value_as_string(row))
    }
}

impl<'a> Column<'a> {
    fn new(data_type: &DataType) -> Option<Self> {
        let mut leaf = data_type;
        let mut dimensions: usize = 0;
        while let DataType::List(field) | DataType::FixedSizeList(field, _) = leaf {
            leaf = field.data_type();
            dimensions = dimensions
                .checked_add(1)
                .assured("the Arrow type is held in memory");
        }
        let values = Values::new(leaf)?;
        let array_rows = dimensions.checked_sub(1).map(|stride_count| ArrayRows {
            dimensions,
            stride_count: stride_count.min(MAX_DIMENSIONS),
            rows: Vec::new(),
        });
        Some(Self { values, array_rows })
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "Arrow supplies the projected list column's null bitmap")
    )]
    fn slice(&self, array: &'a dyn Array, row: usize) -> Result<ColumnSlice<'a>, ArrayShapeError> {
        let Some(arrays) = &self.array_rows else {
            return Ok(ColumnSlice::Scalar { array, row });
        };
        if array.is_null(row) {
            return Ok(ColumnSlice::NullArray);
        }
        if arrays.dimensions > MAX_DIMENSIONS {
            return Err(ArrayShapeError::Dimensions);
        }
        arrays.read(array, row)
    }

    fn append(&mut self, slice: ColumnSlice<'a>) -> u64 {
        match slice {
            ColumnSlice::Scalar { array, row } => {
                let end = row.checked_add(1).assured("the row is in its array");
                self.values.append(array, row..end)
            }
            ColumnSlice::NullArray => {
                let arrays = self
                    .array_rows
                    .as_mut()
                    .assured("only a list has an array slice");
                arrays.rows.push(None);
                arrays.shape_bytes(false)
            }
            ColumnSlice::Array {
                values,
                elements,
                strides,
            } => {
                let start = self.values.len();
                let data = self.values.append(values, elements);
                let end = self.values.len();
                let arrays = self
                    .array_rows
                    .as_mut()
                    .assured("only a list has an array slice");
                arrays.rows.push(Some(ArrayRow {
                    elements: start..end,
                    strides,
                }));
                add_bytes(data, arrays.shape_bytes(true))
            }
        }
    }

    fn bind<'q>(&'q self, mut query: InsertQuery<'q>, members: Range<usize>) -> InsertQuery<'q> {
        let Some(arrays) = &self.array_rows else {
            return self.values.bind(query, members);
        };
        let rows = &arrays.rows[members];
        let mut nonempty = rows.iter().flatten();
        let first = nonempty.next();
        let elements = match first {
            Some(first) => {
                let last = nonempty.next_back().unwrap_or(first);
                first.elements.start..last.elements.end
            }
            None => 0..0,
        };
        let origin = elements.start;
        query = self.values.bind(query, elements);
        query = query.bind(
            rows.iter()
                .map(|row| {
                    row.as_ref()
                        .map(|row| parameter_index(row.elements.start, origin, 1))
                })
                .bind_iter(),
        );
        query = query.bind(
            rows.iter()
                .map(|row| {
                    row.as_ref()
                        .map(|row| parameter_index(row.elements.end, origin, 0))
                })
                .bind_iter(),
        );
        for level in 0..arrays.stride_count {
            query = query.bind(
                rows.iter()
                    .map(|row| {
                        row.as_ref()
                            .map(|row| parameter_index(row.strides[level], 0, 0))
                    })
                    .bind_iter(),
            );
        }
        query
    }
}

impl ArrayRows {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "Arrow supplies the null bitmap of each nested list level")
    )]
    fn read<'a>(
        &self,
        mut array: &'a dyn Array,
        row: usize,
    ) -> Result<ColumnSlice<'a>, ArrayShapeError> {
        let end = row.checked_add(1).assured("the row is in its array");
        let mut members = row..end;
        let mut widths = [1; MAX_DIMENSIONS];
        for (level, width) in widths[..self.dimensions].iter_mut().enumerate() {
            let children = ListChildren::of(array)
                .assured("the declared Arrow type has a list at each visited dimension");
            if members.is_empty() {
                array = children.values();
                continue;
            }
            let first = children.members(members.start);
            let last = members
                .end
                .checked_sub(1)
                .assured("the range has an element");
            let end = children.members(last).end;
            *width = first.len();
            if level > 0 && *width == 0 {
                return Err(ArrayShapeError::EmptySublist);
            }
            for child in members {
                if array.is_null(child) {
                    return Err(ArrayShapeError::NullSublist);
                }
                if children.members(child).len() != *width {
                    return Err(ArrayShapeError::UnevenSublists);
                }
            }
            members = first.start..end;
            array = children.values();
        }
        let mut strides = [0; MAX_DIMENSIONS];
        if !members.is_empty() {
            let mut remaining = members.len();
            for (stride, width) in strides.iter_mut().zip(&widths[..self.stride_count]) {
                remaining = remaining
                    .checked_div(*width)
                    .assured("each nonempty axis has a width");
                *stride = remaining;
            }
        }
        Ok(ColumnSlice::Array {
            values: array,
            elements: members,
            strides,
        })
    }

    fn shape_bytes(&self, present: bool) -> u64 {
        let payload = if present { count(size_of::<i32>()) } else { 0 };
        let metadata = add_bytes(count(self.stride_count), 2);
        metadata
            .checked_mul(add_bytes(ELEMENT_LENGTH_BYTES, payload))
            .assured("the number of shape parameters is bounded by PostgreSQL's maximum dimensions")
    }
}

enum ListChildren<'a> {
    Variable(&'a arrow_array::ListArray),
    Fixed(&'a arrow_array::FixedSizeListArray),
}

impl<'a> ListChildren<'a> {
    fn of(array: &'a dyn Array) -> Option<Self> {
        if let Some(list) = array.as_list_opt::<i32>() {
            return Some(Self::Variable(list));
        }
        array.as_fixed_size_list_opt().map(Self::Fixed)
    }

    fn members(&self, row: usize) -> Range<usize> {
        match self {
            Self::Variable(list) => {
                let offsets = list.value_offsets();
                let end = row
                    .checked_add(1)
                    .assured("the list has an offset after its last row");
                let start = usize::try_from(offsets[row]).assured("Arrow offsets are nonnegative");
                let end = usize::try_from(offsets[end]).assured("Arrow offsets are nonnegative");
                start..end
            }
            Self::Fixed(list) => {
                let start = usize::try_from(list.value_offset(row))
                    .assured("Arrow offsets are nonnegative");
                let width =
                    usize::try_from(list.value_length()).assured("Arrow widths are nonnegative");
                let end = start
                    .checked_add(width)
                    .assured("the row ends within its Arrow array");
                start..end
            }
        }
    }

    fn values(&self) -> &'a dyn Array {
        match self {
            Self::Variable(list) => list.values().as_ref(),
            Self::Fixed(list) => list.values().as_ref(),
        }
    }
}

enum Values<'a> {
    Bool(Vec<Option<bool>>),
    Int2(Vec<Option<i16>>),
    Int4(Vec<Option<i32>>),
    Int8(Vec<Option<i64>>),
    Float4(Vec<Option<f32>>),
    Float8(Vec<Option<f64>>),
    Numeric(Vec<Option<NumericParameter>>),
    Text(Vec<Option<&'a str>>),
    Bytea(Vec<Option<&'a [u8]>>),
    Timestamptz(Vec<Option<DateTime<Utc>>>),
}

impl<'a> Values<'a> {
    fn new(data_type: &DataType) -> Option<Self> {
        Some(match data_type {
            DataType::Boolean => Self::Bool(Vec::new()),
            DataType::Int8 | DataType::UInt8 | DataType::Int16 => Self::Int2(Vec::new()),
            DataType::UInt16 | DataType::Int32 => Self::Int4(Vec::new()),
            DataType::UInt32 | DataType::Int64 | DataType::UInt64 => Self::Int8(Vec::new()),
            DataType::Float32 => Self::Float4(Vec::new()),
            DataType::Float64 => Self::Float8(Vec::new()),
            DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => Self::Numeric(Vec::new()),
            DataType::Utf8 => Self::Text(Vec::new()),
            DataType::Binary => Self::Bytea(Vec::new()),
            DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, _) => {
                Self::Timestamptz(Vec::new())
            }
            _ => return None,
        })
    }

    fn len(&self) -> usize {
        match self {
            Self::Bool(values) => values.len(),
            Self::Int2(values) => values.len(),
            Self::Int4(values) => values.len(),
            Self::Int8(values) => values.len(),
            Self::Float4(values) => values.len(),
            Self::Float8(values) => values.len(),
            Self::Numeric(values) => values.len(),
            Self::Text(values) => values.len(),
            Self::Bytea(values) => values.len(),
            Self::Timestamptz(values) => values.len(),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "Arrow supplies the physical type of the projected elements")
    )]
    fn append(&mut self, array: &'a dyn Array, elements: Range<usize>) -> u64 {
        let data_type = array.data_type();
        match self {
            Self::Bool(values) => {
                append_fixed(values, array, elements, 1, |i| array.as_boolean().value(i))
            }
            Self::Int2(values) => {
                append_fixed(
                    values,
                    array,
                    elements,
                    size_of::<i16>(),
                    |i| match data_type {
                        DataType::Int8 => i16::from(array.as_primitive::<Int8Type>().value(i)),
                        DataType::UInt8 => i16::from(array.as_primitive::<UInt8Type>().value(i)),
                        _ => array.as_primitive::<Int16Type>().value(i),
                    },
                )
            }
            Self::Int4(values) => {
                append_fixed(
                    values,
                    array,
                    elements,
                    size_of::<i32>(),
                    |i| match data_type {
                        DataType::UInt16 => i32::from(array.as_primitive::<UInt16Type>().value(i)),
                        _ => array.as_primitive::<Int32Type>().value(i),
                    },
                )
            }
            Self::Int8(values) => {
                append_fixed(
                    values,
                    array,
                    elements,
                    size_of::<i64>(),
                    |i| match data_type {
                        DataType::UInt32 => i64::from(array.as_primitive::<UInt32Type>().value(i)),
                        DataType::UInt64 => {
                            i64::try_from(array.as_primitive::<UInt64Type>().value(i)).assured(
                                "the host rejects U64 values outside the declared signed 64-bit \
                                 domain",
                            )
                        }
                        _ => array.as_primitive::<Int64Type>().value(i),
                    },
                )
            }
            Self::Float4(values) => append_fixed(values, array, elements, size_of::<f32>(), |i| {
                array.as_primitive::<Float32Type>().value(i)
            }),
            Self::Float8(values) => append_fixed(values, array, elements, size_of::<f64>(), |i| {
                array.as_primitive::<Float64Type>().value(i)
            }),
            Self::Numeric(values) => append_values(values, array, elements, |i| {
                let text = if let DataType::Decimal128(_, _) = data_type {
                    array.as_primitive::<Decimal128Type>().value_as_string(i)
                } else {
                    array.as_primitive::<Decimal256Type>().value_as_string(i)
                };
                let encoded = NumericParameter::encode(&text);
                let bytes = encoded.len();
                (encoded, bytes)
            }),
            Self::Text(values) => append_values(values, array, elements, |i| {
                let value = array.as_string::<i32>().value(i);
                (value, value.len())
            }),
            Self::Bytea(values) => append_values(values, array, elements, |i| {
                let value = array.as_binary::<i32>().value(i);
                (value, value.len())
            }),
            Self::Timestamptz(values) => {
                append_fixed(values, array, elements, size_of::<i64>(), |i| {
                    let nanos = array.as_primitive::<TimestampNanosecondType>().value(i);
                    DateTime::from_timestamp_nanos(nanos)
                })
            }
        }
    }

    fn bind<'q>(&'q self, query: InsertQuery<'q>, members: Range<usize>) -> InsertQuery<'q> {
        macro_rules! bind {
            ($values:expr) => {
                query.bind(&$values[members])
            };
        }
        match self {
            Self::Bool(values) => bind!(values),
            Self::Int2(values) => bind!(values),
            Self::Int4(values) => bind!(values),
            Self::Int8(values) => bind!(values),
            Self::Float4(values) => bind!(values),
            Self::Float8(values) => bind!(values),
            Self::Numeric(values) => bind!(values),
            Self::Text(values) => bind!(values),
            Self::Bytea(values) => bind!(values),
            Self::Timestamptz(values) => bind!(values),
        }
    }

    fn cast(&self, expression: &str, target: &ColumnType) -> String {
        let target_name = target.cast_name();
        let needs_utc =
            matches!(self, Self::Timestamptz(_)) && target_name == "timestamp without time zone";
        if needs_utc {
            return format!("pg_catalog.timezone('UTC', {expression})");
        }
        // An explicit numeric cast can turn a boolean into an integer or round a float
        // to an integer. Use the destination's input checks for those conversions.
        let needs_input_check = match self {
            Self::Bool(_) => !matches!(target_name, "boolean" | "boolean[]"),
            Self::Int2(_) | Self::Int4(_) | Self::Int8(_) => {
                matches!(target_name, "boolean" | "boolean[]")
            }
            Self::Float4(_) | Self::Float8(_) => !matches!(
                target_name,
                "real" | "double precision" | "real[]" | "double precision[]"
            ),
            _ => false,
        };
        if needs_input_check {
            let text = if target.is_array { "text[]" } else { "text" };
            return format!("({expression})::{text}::{target_name}");
        }
        format!("({expression})::{target_name}")
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "the caller reads one fixed-width Arrow value")
)]
fn append_fixed<T>(
    values: &mut Vec<Option<T>>,
    array: &dyn Array,
    elements: Range<usize>,
    width: usize,
    value: impl Fn(usize) -> T,
) -> u64 {
    append_values(values, array, elements, |i| (value(i), width))
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "Arrow supplies the null bitmap and the caller reads one non-null element"
    )
)]
fn append_values<T>(
    values: &mut Vec<Option<T>>,
    array: &dyn Array,
    elements: Range<usize>,
    value: impl Fn(usize) -> (T, usize),
) -> u64 {
    let mut bytes = 0;
    for element in elements {
        bytes = add_bytes(bytes, ELEMENT_LENGTH_BYTES);
        if array.is_null(element) {
            values.push(None);
            continue;
        }
        let (item, width) = value(element);
        values.push(Some(item));
        bytes = add_bytes(bytes, count(width));
    }
    bytes
}

fn parameter_index(position: usize, origin: usize, lower_bound: usize) -> i32 {
    let relative = position
        .checked_sub(origin)
        .assured("the array includes the row's slice");
    let index = relative
        .checked_add(lower_bound)
        .assured("the array is held in memory");
    i32::try_from(index).assured("the measured insert holds fewer elements than a Postgres integer")
}

pub(super) fn add_bytes(left: u64, right: u64) -> u64 {
    left.checked_add(right)
        .assured("each term counts bytes held in memory")
}

pub(super) fn count(length: usize) -> u64 {
    u64::try_from(length).assured("Nervix builds for 64-bit targets only, where u64 holds usize")
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests exercise the native bindings")
)]
mod tests;
