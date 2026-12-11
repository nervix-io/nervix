//! The measured body of a ClickHouse insert, built from the mapped Arrow rows.
//!
//! Layer: engines and infrastructure.
//! - Owns typed conversion to the selected table columns, the name and type header, and the
//!   selected rows and byte count of each insert.
//! - Depends on Arrow, the ClickHouse RowBinary writer, the connector's mapped-row contract, and
//!   the names the emitter declares for the connector, the emitter and their mapped fields.
//! - Leaves table discovery, request handling, and retry policy to the emitter.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the binary body of a ClickHouse insert")
)]

use std::{collections::BTreeMap, ops::Range};

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use bytes::{BufMut as _, Bytes, BytesMut};
use clickhouse_rowbinary::{Field, RowBinaryFormat, RowBinaryValueWriter, Schema, TypeDesc};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    EmitterRecordPosition, MappedEmitterMember, MappedEmitterRows, RejectedEmitterMember,
};

use super::{CLICKHOUSE, ClickHouseTableEmitter};

mod values;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests the measured insert through its production owner"
    )
)]
mod tests;

/// The format every insert body is written in, which the rejection of a row over `MAX SIZE`
/// names as what it measured.
pub(super) const FORMAT: RowBinaryFormat = RowBinaryFormat::RowBinaryWithNamesAndTypes;

#[derive(Debug, thiserror::Error)]
pub(super) enum RowEncodingError {
    #[error("the {CLICKHOUSE} write has no projected batch")]
    MissingCarrier,
    #[error("the {CLICKHOUSE} write maps {mapped} column names to {projected} projected columns")]
    ColumnCount { mapped: usize, projected: usize },
    #[error(
        "{} VALUES column '{column}' has unsupported Arrow type {data_type}",
        ClickHouseTableEmitter::KIND
    )]
    UnsupportedColumn { column: String, data_type: DataType },
    #[error(
        "{} VALUES selected row {row} from a batch of {rows} rows",
        ClickHouseTableEmitter::KIND
    )]
    RowOutOfBounds { row: usize, rows: usize },
    #[error("encoding the {CLICKHOUSE} binary insert body failed")]
    Serialization,
}

/// The uncompressed chunks of one insert. The first chunk includes row data with the header.
pub(super) struct InsertBody {
    pub(super) first: Bytes,
    pub(super) rest: Bytes,
}

/// One encoded write. All requests reuse its rows and carry the same names-and-types header.
pub(super) struct EncodedRows {
    pub(super) members: Vec<MappedEmitterMember>,
    pub(super) rejected: Vec<RejectedEmitterMember<EmitterRecordPosition>>,
    bytes: Bytes,
    header_end: usize,
    row_ends: Vec<usize>,
}

impl EncodedRows {
    pub(super) fn encode(
        rows: &MappedEmitterRows<'_>,
        column_types: &BTreeMap<String, TypeDesc>,
    ) -> error_stack::Result<Self, RowEncodingError> {
        for carrier in &rows.carriers {
            Self::check_carrier(carrier.batch, rows.target_columns)?;
        }
        let schema = Self::insert_schema(rows, column_types)?;

        let mut writer = RowBinaryValueWriter::new(Vec::new(), FORMAT, schema.clone());
        writer
            .write_header()
            .change_context(RowEncodingError::Serialization)?;
        let mut bytes = writer.take_inner();
        let header_end = bytes.len();
        let mut members = rows.members();
        let mut row_ends = Vec::with_capacity(members.len());
        let mut rejected = Vec::new();
        let mut fields = Vec::with_capacity(schema.len());
        let mut accepted = 0;
        for index in 0..members.len() {
            let member = members[index];
            let carrier = &rows.carriers[member.carrier];
            if member.row >= carrier.batch.num_rows() {
                return Err(Report::new(RowEncodingError::RowOutOfBounds {
                    row: member.row,
                    rows: carrier.batch.num_rows(),
                }));
            }

            fields.clear();
            let mut refusal = None;
            for (column, field) in carrier.batch.columns().iter().zip(schema.fields()) {
                match values::mapped_value(column.as_ref(), member.row, &field.ty) {
                    Ok(value) => fields.push(value),
                    Err(error) => {
                        refusal = Some(RejectedEmitterMember::invalid(
                            rows.position(member),
                            rows.occurred_at(member),
                            format!(
                                "{} VALUES column '{}': {error:#}",
                                ClickHouseTableEmitter::KIND,
                                field.name
                            ),
                            [ClickHouseTableEmitter::mapped_field(&field.name)],
                        ));
                        break;
                    }
                }
            }
            if let Some(refusal) = refusal {
                rejected.push(refusal);
                continue;
            }

            writer.reset(bytes);
            writer
                .write_row(&fields)
                .change_context(RowEncodingError::Serialization)?;
            bytes = writer.take_inner();
            row_ends.push(bytes.len());
            members[accepted] = member;
            accepted = accepted
                .checked_add(1)
                .assured("each accepted member came from the selected member vector");
        }
        members.truncate(accepted);
        Ok(Self {
            members,
            rejected,
            bytes: Bytes::from(bytes),
            header_end,
            row_ends,
        })
    }

    fn insert_schema(
        rows: &MappedEmitterRows<'_>,
        column_types: &BTreeMap<String, TypeDesc>,
    ) -> error_stack::Result<Schema, RowEncodingError> {
        let carrier = rows
            .carriers
            .first()
            .ok_or(RowEncodingError::MissingCarrier)?;
        let mut fields = Vec::with_capacity(rows.target_columns.len());
        for (name, mapped) in rows
            .target_columns
            .iter()
            .zip(carrier.batch.schema_ref().fields())
        {
            let ty = match column_types.get(name) {
                Some(ty) => ty.clone(),
                // An explicitly named INSERT lets ClickHouse report a missing column. If the
                // column was just added, ClickHouse still validates its type against this header.
                None => values::native_field_type(mapped)
                    .assured("the projected column types were checked above"),
            };
            fields.push(Field {
                name: name.clone(),
                ty,
            });
        }
        Ok(Schema::new(fields))
    }

    fn check_carrier(
        batch: &RecordBatch,
        mapped: &[String],
    ) -> error_stack::Result<(), RowEncodingError> {
        if batch.num_columns() != mapped.len() {
            return Err(Report::new(RowEncodingError::ColumnCount {
                mapped: mapped.len(),
                projected: batch.num_columns(),
            }));
        }
        for (name, column) in mapped.iter().zip(batch.schema_ref().fields()) {
            let data_type = column.data_type();
            if !values::is_supported(data_type) {
                return Err(Report::new(RowEncodingError::UnsupportedColumn {
                    column: name.clone(),
                    data_type: data_type.clone(),
                }));
            }
        }
        Ok(())
    }

    fn row_span(&self, rows: Range<usize>) -> Range<usize> {
        let start = match rows.start.checked_sub(1) {
            Some(previous) => self.row_ends[previous],
            None => self.header_end,
        };
        let last = rows.end.checked_sub(1).assured("an insert contains a row");
        start..self.row_ends[last]
    }

    /// The exact request bytes before driver compression, including its repeated column header.
    pub(super) fn measure(&self, rows: Range<usize>) -> u64 {
        let size = self
            .header_end
            .checked_add(self.row_span(rows).len())
            .assured("the selected rows and header are no larger than the encoded write");
        u64::try_from(size).assured("Nervix's 64-bit targets represent usize as u64")
    }

    pub(super) fn body(&self, rows: Range<usize>) -> InsertBody {
        let first_index = rows.start;
        let span = self.row_span(rows);
        if first_index == 0 {
            return InsertBody {
                first: self.bytes.slice(..span.end),
                rest: Bytes::new(),
            };
        }

        // Send the first byte of row data with the repeated header so the upload tracker starts
        // on row data. Share the rest of the encoded range, even when a single row is large.
        let prefix_end = span
            .start
            .checked_add(span.len().min(1))
            .assured("the prefix fits the selected rows");
        let prefix = &self.bytes[span.start..prefix_end];
        let size = self
            .header_end
            .checked_add(prefix.len())
            .assured("the header and prefix already fit in the encoded write");
        let mut first = BytesMut::with_capacity(size);
        first.put_slice(&self.bytes[..self.header_end]);
        first.put_slice(prefix);
        InsertBody {
            first: first.freeze(),
            rest: self.bytes.slice(prefix_end..span.end),
        }
    }
}
