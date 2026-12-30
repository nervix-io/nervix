//! Outside the layer order: a table to write to, and mapped rows as the host hands them over.
//!
//! - **Owns.** The table and the context of these tests, an insert for any columns, and batches
//!   with the rows of them that are written.
//! - **Depends on.** The insert statement and the contract's mapped rows.
//! - **Must not know.** What a test expects of a check or a write.

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use nervix_connector::{MappedEmitterCarrier, MappedEmitterRows};
use nervix_models::Timestamp;
use nervix_primitives::sync::{Arc, StdArc};

use crate::{
    sql_api::StatementContext,
    statement::{ColumnFacts, ColumnType, InsertColumn, InsertPlan, TableFacts, TableReference},
    test_catalog::LAST_DDL,
};

pub(super) fn measurements() -> TableReference {
    TableReference {
        database: "LAB".to_owned(),
        schema: "PUBLIC".to_owned(),
        table: "Measurements".to_owned(),
    }
}

pub(super) fn context() -> Arc<StatementContext> {
    Arc::new(StatementContext {
        database: "LAB".to_owned(),
        schema: "PUBLIC".to_owned(),
        warehouse: "COMPUTE_WH".to_owned(),
        role: "READINGS_WRITER".to_owned(),
    })
}

/// A column that takes rows without a value for it.
pub(super) fn column(name: &str, column_type: ColumnType) -> InsertColumn {
    InsertColumn {
        name: name.to_owned(),
        column_type,
        is_required: false,
    }
}

pub(super) fn required(name: &str, column_type: ColumnType) -> InsertColumn {
    InsertColumn {
        is_required: true,
        ..column(name, column_type)
    }
}

pub(super) fn number(precision: u8, scale: u8) -> ColumnType {
    ColumnType::Number { precision, scale }
}

pub(super) fn list(element: ColumnType) -> ColumnType {
    ColumnType::Array {
        element: Box::new(element),
        required: true,
    }
}

/// The insert that fills `columns`, as a check of their table gives it.
pub(super) fn plan(columns: Vec<InsertColumn>) -> InsertPlan {
    let mut facts = Vec::new();
    for column in &columns {
        facts.push(ColumnFacts {
            name: column.name.clone(),
            data_type: "NUMBER".to_owned(),
            sizes: [Some(19), Some(0), None],
        });
    }
    let facts = TableFacts {
        table_type: "BASE TABLE".to_owned(),
        last_ddl: Some(LAST_DDL),
        columns: facts,
    };
    InsertPlan::new(measurements(), facts, columns)
}

/// The schema of mapped values, whose columns are all nullable.
pub(super) fn mapped(columns: &[(&str, DataType)]) -> SchemaRef {
    let mut fields = Vec::new();
    for (name, data_type) in columns {
        fields.push(Field::new(*name, data_type.clone(), true));
    }
    SchemaRef::new(Schema::new(fields))
}

/// One batch of mapped values, column by column.
pub(super) fn batch(columns: &[(&str, ArrayRef)]) -> RecordBatch {
    let mut types = Vec::new();
    let mut arrays = Vec::new();
    for (name, values) in columns {
        types.push((*name, values.data_type().clone()));
        arrays.push(StdArc::clone(values));
    }
    RecordBatch::try_new(mapped(&types), arrays).expect("every column has as many rows")
}

/// The rows of one batch that are written.
#[derive(Debug, Clone)]
pub(super) struct HandedBatch {
    pub(super) batch: RecordBatch,
    pub(super) selected_rows: Vec<usize>,
}

/// Rows as the host hands them over.
#[derive(Debug, Clone)]
pub(super) struct HandedRows {
    target_columns: Vec<String>,
    batches: Vec<HandedBatch>,
}

impl HandedRows {
    pub(super) fn of(batches: Vec<HandedBatch>) -> Self {
        let mut target_columns = Vec::new();
        for field in batches[0].batch.schema().fields() {
            target_columns.push(field.name().clone());
        }
        Self {
            target_columns,
            batches,
        }
    }

    /// Every row of `batch`.
    pub(super) fn every(batch: RecordBatch) -> Self {
        let selected_rows = (0..batch.num_rows()).collect();
        Self::of(vec![HandedBatch {
            batch,
            selected_rows,
        }])
    }

    pub(super) fn rows(&self) -> MappedEmitterRows<'_> {
        let mut carriers = Vec::new();
        for (
            batch_index,
            HandedBatch {
                batch,
                selected_rows,
            },
        ) in self.batches.iter().enumerate()
        {
            carriers.push(MappedEmitterCarrier {
                batch_index,
                batch,
                selected_rows,
                occurred_at: Timestamp::from_unix_nanos(1),
                acknowledgements: None,
            });
        }
        MappedEmitterRows {
            target_columns: &self.target_columns,
            carriers,
        }
    }
}
