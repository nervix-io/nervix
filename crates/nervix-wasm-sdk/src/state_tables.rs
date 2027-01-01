use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{Field, Schema};
use error_stack::{Report, Result};
use nervix_wasm_protocol::{
    MAX_STATE_SCAN_POSITION_BYTES, ProcessorField, ProcessorSchema, StateChangeReply,
    StateScanReply, StateTableDeclaration, StateTablesDeclaration,
};

use crate::{envelope::ProcessorTypeArrow as _, error::GuestError};

/// One state table a processor declares for inspection (and optionally changes).
///
/// The declaration is fixed for a module version and validated by the host before a statement
/// referencing the module commits. Every table is read-only by default (`allows_delete = false`,
/// `allows_update = false`). Mark any column that holds sensitive data with `sensitive: true`:
/// Nervix trusts the guest's sensitivity declaration, redacts sensitive columns in `SHOW` replies,
/// and still lets `WHERE` filter on them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateTableSpec {
    pub name: String,
    pub columns: Vec<ProcessorField>,
    pub allows_delete: bool,
    pub allows_update: bool,
}

impl StateTableSpec {
    /// Declares a read-only state table with `name` and `columns`.
    pub fn read_only(name: impl Into<String>, columns: Vec<ProcessorField>) -> Self {
        Self {
            name: name.into(),
            columns,
            allows_delete: false,
            allows_update: false,
        }
    }

    /// Marks this table as accepting `DELETE … STATE` statements.
    #[must_use]
    pub const fn allow_delete(mut self) -> Self {
        self.allows_delete = true;
        self
    }

    /// Marks this table as accepting `UPDATE … STATE` statements.
    #[must_use]
    pub const fn allow_update(mut self) -> Self {
        self.allows_update = true;
        self
    }

    pub(crate) fn into_declaration(self) -> StateTableDeclaration {
        StateTableDeclaration {
            schema: ProcessorSchema {
                name: self.name,
                fields: self.columns,
            },
            allows_delete: self.allows_delete,
            allows_update: self.allows_update,
        }
    }
}

/// Encodes `tables` as a `StateTablesDeclaration` message, or returns `None` when no table is
/// declared (which the ABI reports by returning zero bytes).
pub(crate) fn encode_state_tables(tables: Vec<StateTableSpec>) -> Option<Vec<u8>> {
    if tables.is_empty() {
        return None;
    }
    Some(
        StateTablesDeclaration {
            tables: tables
                .into_iter()
                .map(StateTableSpec::into_declaration)
                .collect(),
        }
        .encode(),
    )
}

/// One batch of rows returned by [`crate::Processor::scan_state_table`], together with the guest's
/// opaque next position (or `None` when the scan reached the end of the table).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateScanBatch {
    reply: StateScanReply,
}

impl StateScanBatch {
    /// Builds one scan reply for `table` from the positional `columns` matching `fields`, with the
    /// opaque `next_position` (or `None` when the scan reached the end of the table).
    ///
    /// Every column must match its field's Arrow type and nullability, every column must have the
    /// same row count, and `next_position` must stay within [`MAX_STATE_SCAN_POSITION_BYTES`].
    pub fn from_columns(
        table: &str,
        fields: &[ProcessorField],
        columns: Vec<ArrayRef>,
        next_position: Option<Vec<u8>>,
    ) -> Result<Self, GuestError> {
        if let Some(position) = &next_position
            && position.len() > MAX_STATE_SCAN_POSITION_BYTES
        {
            return Err(Report::new(GuestError::StateScanPositionTooLarge {
                size: position.len(),
                limit: MAX_STATE_SCAN_POSITION_BYTES,
            }));
        }
        if fields.len() != columns.len() {
            return Err(Report::new(GuestError::StateTableShape {
                table: table.to_string(),
                fields: fields.len(),
                columns: columns.len(),
            }));
        }
        let mut arrow_fields = Vec::with_capacity(fields.len());
        for (field, column) in fields.iter().zip(&columns) {
            let data_type = field.ty.arrow_data_type()?;
            if column.data_type() != &data_type {
                return Err(Report::new(GuestError::StateTableColumnType {
                    table: table.to_string(),
                    field: field.name.clone(),
                }));
            }
            if !field.optional && column.null_count() > 0 {
                return Err(Report::new(GuestError::StateTableNulls {
                    table: table.to_string(),
                    field: field.name.clone(),
                }));
            }
            arrow_fields.push(Field::new(field.name.as_str(), data_type, field.optional));
        }
        let schema = Arc::new(Schema::new(arrow_fields));
        let batch = RecordBatch::try_new(schema.clone(), columns)
            .map_err(|source| Report::new(GuestError::ArrowIpc(source)))?;
        let mut arrow_ipc_batch = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut arrow_ipc_batch, &schema)
                .map_err(|source| Report::new(GuestError::ArrowIpc(source)))?;
            writer
                .write(&batch)
                .map_err(|source| Report::new(GuestError::ArrowIpc(source)))?;
            writer
                .finish()
                .map_err(|source| Report::new(GuestError::ArrowIpc(source)))?;
        }
        Ok(Self {
            reply: StateScanReply {
                arrow_ipc_batch,
                next_position,
            },
        })
    }

    /// Builds an empty final batch (zero rows, `next_position = None`) matching `fields`.
    pub fn empty(table: &str, fields: &[ProcessorField]) -> Result<Self, GuestError> {
        let mut arrow_fields = Vec::with_capacity(fields.len());
        let mut columns = Vec::with_capacity(fields.len());
        for field in fields {
            let data_type = field.ty.arrow_data_type()?;
            columns.push(arrow_array::new_empty_array(&data_type));
            arrow_fields.push(Field::new(field.name.as_str(), data_type, field.optional));
        }
        let _ = table;
        let schema = Arc::new(Schema::new(arrow_fields));
        let batch = RecordBatch::try_new(schema.clone(), columns)
            .map_err(|source| Report::new(GuestError::ArrowIpc(source)))?;
        let mut arrow_ipc_batch = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut arrow_ipc_batch, &schema)
                .map_err(|source| Report::new(GuestError::ArrowIpc(source)))?;
            writer
                .write(&batch)
                .map_err(|source| Report::new(GuestError::ArrowIpc(source)))?;
            writer
                .finish()
                .map_err(|source| Report::new(GuestError::ArrowIpc(source)))?;
        }
        Ok(Self {
            reply: StateScanReply {
                arrow_ipc_batch,
                next_position: None,
            },
        })
    }

    pub(crate) fn encode(self) -> Vec<u8> {
        self.reply.encode()
    }
}

/// Outcome returned by [`crate::Processor::delete_state_rows`] and
/// [`crate::Processor::update_state_rows`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateChangeOutcome {
    /// The processor applied the change and reports how many rows it changed.
    Changed(u64),
    /// The processor refused the change, leaving branch state unchanged and without latching error
    /// state.
    Refused(String),
}

impl StateChangeOutcome {
    pub(crate) fn into_reply(self) -> StateChangeReply {
        match self {
            Self::Changed(rows_changed) => StateChangeReply::Changed { rows_changed },
            Self::Refused(reason) => StateChangeReply::Refused { reason },
        }
    }
}

/// Decodes an Arrow IPC stream carried by a state-change request into record batches.
pub(crate) fn decode_ipc_batches(bytes: &[u8]) -> Result<Vec<RecordBatch>, GuestError> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let reader = StreamReader::try_new(bytes, None)
        .map_err(|source| Report::new(GuestError::ArrowIpc(source)))?;
    reader
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|source| Report::new(GuestError::ArrowIpc(source)))
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int32Array, StringArray, UInt64Array};
    use arrow_ipc::reader::StreamReader;
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_wasm_protocol::ProcessorType;

    use super::*;

    fn field(name: &str, ty: ProcessorType, optional: bool, sensitive: bool) -> ProcessorField {
        ProcessorField {
            name: name.to_string(),
            ty,
            optional,
            sensitive,
        }
    }

    #[test]
    fn no_declared_tables_encodes_nothing() {
        assert!(encode_state_tables(Vec::new()).is_none());
    }

    #[test]
    fn declared_tables_preserve_order_sensitivity_and_change_flags() {
        let specs = vec![
            StateTableSpec::read_only(
                "progress",
                vec![field("processed_rows", ProcessorType::U64, false, false)],
            ),
            StateTableSpec::read_only(
                "profiles",
                vec![
                    field("user_id", ProcessorType::String, false, false),
                    field("secret_note", ProcessorType::String, true, true),
                ],
            )
            .allow_delete()
            .allow_update(),
        ];

        let encoded = encode_state_tables(specs).assured("declared tables encode");
        let decoded = StateTablesDeclaration::decode(&encoded).assured("declaration decodes");

        assert_eq!(decoded.tables.len(), 2);
        assert_eq!(decoded.tables[0].schema.name, "progress");
        assert!(!decoded.tables[0].allows_delete);
        assert!(!decoded.tables[0].allows_update);
        assert_eq!(decoded.tables[1].schema.name, "profiles");
        assert!(decoded.tables[1].allows_delete);
        assert!(decoded.tables[1].allows_update);
        assert!(decoded.tables[1].schema.fields[1].sensitive);
    }

    #[test]
    fn scan_batch_encodes_rows_and_position_and_refuses_mismatches() {
        let fields = vec![
            field("user_id", ProcessorType::String, false, false),
            field("note", ProcessorType::String, true, true),
        ];
        let batch = StateScanBatch::from_columns(
            "profiles",
            &fields,
            vec![
                Arc::new(StringArray::from(vec!["alpha", "beta"])),
                Arc::new(StringArray::from(vec![Some("first"), None])),
            ],
            Some(b"pos-2".to_vec()),
        )
        .assured("matching columns build a scan batch");
        let decoded = StateScanReply::decode(&batch.encode()).assured("scan reply decodes");
        assert_eq!(decoded.next_position.as_deref(), Some(b"pos-2".as_slice()));
        let reader = StreamReader::try_new(decoded.arrow_ipc_batch.as_slice(), None)
            .assured("arrow ipc decodes");
        let batches = reader
            .collect::<std::result::Result<Vec<_>, _>>()
            .assured("batches read");
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 2);

        let empty = StateScanBatch::empty("profiles", &fields).assured("empty batch builds");
        let decoded_empty = StateScanReply::decode(&empty.encode()).assured("empty reply decodes");
        assert_eq!(decoded_empty.next_position, None);

        let wrong_count = StateScanBatch::from_columns("profiles", &fields, Vec::new(), None)
            .expect_err("column count mismatch is refused");
        assert!(matches!(
            wrong_count.current_context(),
            GuestError::StateTableShape { .. }
        ));

        let wrong_type = StateScanBatch::from_columns(
            "profiles",
            &[field("processed_rows", ProcessorType::U64, false, false)],
            vec![Arc::new(Int32Array::from(vec![7]))],
            None,
        )
        .expect_err("type mismatch is refused");
        assert!(matches!(
            wrong_type.current_context(),
            GuestError::StateTableColumnType { .. }
        ));

        let nulls = StateScanBatch::from_columns(
            "profiles",
            &[field("user_id", ProcessorType::String, false, false)],
            vec![Arc::new(StringArray::from(vec![Some("a"), None]))],
            None,
        )
        .expect_err("null in non-optional column is refused");
        assert!(matches!(
            nulls.current_context(),
            GuestError::StateTableNulls { .. }
        ));

        let huge_pos = StateScanBatch::from_columns(
            "profiles",
            &[field("processed_rows", ProcessorType::U64, false, false)],
            vec![Arc::new(UInt64Array::from(vec![1]))],
            Some(vec![0; MAX_STATE_SCAN_POSITION_BYTES + 1]),
        )
        .expect_err("oversized position is refused");
        assert!(matches!(
            huge_pos.current_context(),
            GuestError::StateScanPositionTooLarge { .. }
        ));
    }
}
