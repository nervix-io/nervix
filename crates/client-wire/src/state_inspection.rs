//! Typed, bounded state inspection at the session boundary.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Inspection identities, complete counts, bounded Row sections and typed refusals.
//! - **Depends on.** Shared vocabulary identities and verified Row frames.
//! - **Must not know.** Graph execution, snapshot storage, owner selection or Plexus parsing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the boundary declared above")
)]

use nervix_models::{ClusterNodeName, FieldName, ParseAsType, Unit};
pub use nervix_models::{
    ResidentStateMemory, StateInspectionCounts, StateInspectionEntity, StateInspectionOrigin,
    StateInspectionRefusal, StateInspectionRejection, StateInspectionStage, StateTableColumn,
    StateTableColumnScope, WasmStateBinding, WasmUnitStateInspection,
};

use crate::{RowSchema, StateRowFrame};
mod codec;
mod describe;
mod presentation;
pub use presentation::BoundedRendering;
mod stream;
mod wasm;
pub use describe::{DescribeRecord, DescribeUnitResult, ParametrizerUnitReport};
pub use stream::{BufferedWasmStateRead, WasmStateReadSequence, WasmStateRecord};
pub use wasm::{
    MAX_ENCODED_WASM_BRANCH_ENTRY_BYTES, encoded_wasm_branch_entry_bytes, wasm_unit_summary_lines,
};

/// One read, with either a page from its captured generations, a flat state table page, or a
/// typed refusal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateInspection {
    pub entity: StateInspectionEntity,
    pub result: StateInspectionResult,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateInspectionResult {
    Page(StateInspectionPage),
    Table(StateTablePage),
    Rejected(StateInspectionRefusal),
}

/// One flat table page returned by `SHOW ... STATE <table>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateTablePage {
    pub table: FieldName,
    pub columns: Vec<StateTableColumn>,
    pub frames: Vec<StateRowFrame>,
    pub rows: u64,
    pub continuation: Option<String>,
}

impl StateTablePage {
    /// Flat unparametrized [`RowSchema`] matching [`Self::columns`] positionally.
    pub fn row_schema(&self) -> RowSchema {
        RowSchema {
            fields: self
                .columns
                .iter()
                .map(|column| column.field.clone())
                .collect(),
            parametrization: None,
        }
    }

    /// Checks column scope ordering (`Partition` -> `Branch` -> `State` -> one key scope,
    /// `OrderingKey` or `CorrelationKey`), within-scope name uniqueness, `partition` type
    /// invariants, and total row count across frames. A key column may share its name with a
    /// `State` column: the scopes keep them apart.
    pub fn valid_structure(&self) -> bool {
        if self.columns.is_empty() {
            return false;
        }
        let mut saw_partition = false;
        let mut saw_branch = false;
        let mut saw_state = false;
        // The scope of the key columns seen so far: a table carries one key, in one scope.
        let mut saw_key: Option<StateTableColumnScope> = None;
        let mut branch_names = std::collections::BTreeSet::new();
        let mut state_names = std::collections::BTreeSet::new();
        let mut key_names = std::collections::BTreeSet::new();
        for column in &self.columns {
            match column.scope {
                StateTableColumnScope::Partition => {
                    if saw_partition || saw_branch || saw_state || saw_key.is_some() {
                        return false;
                    }
                    if column.field.name.as_str() != "partition"
                        || column.field.ty != ParseAsType::U32
                        || column.field.optional
                        || column.field.sensitive
                    {
                        return false;
                    }
                    saw_partition = true;
                }
                StateTableColumnScope::Branch => {
                    if !saw_partition || saw_state || saw_key.is_some() {
                        return false;
                    }
                    if !branch_names.insert(column.field.name.as_str()) {
                        return false;
                    }
                    saw_branch = true;
                }
                StateTableColumnScope::State => {
                    if (saw_partition && !saw_branch) || saw_key.is_some() {
                        return false;
                    }
                    if !state_names.insert(column.field.name.as_str()) {
                        return false;
                    }
                    saw_state = true;
                }
                StateTableColumnScope::OrderingKey | StateTableColumnScope::CorrelationKey => {
                    if !saw_state {
                        return false;
                    }
                    if let Some(scope) = saw_key
                        && scope != column.scope
                    {
                        return false;
                    }
                    if !key_names.insert(column.field.name.as_str()) {
                        return false;
                    }
                    saw_key = Some(column.scope);
                }
            }
        }
        if !saw_state {
            return false;
        }
        let mut total = 0_u64;
        for frame in &self.frames {
            let Ok(len) = u64::try_from(frame.batch().len()) else {
                return false;
            };
            let Some(next) = total.checked_add(len) else {
                return false;
            };
            total = next;
        }
        total == self.rows
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateInspectionPage {
    pub counts: StateInspectionCounts,
    pub unit_count: u64,
    pub units: Vec<StateInspectionUnit>,
    pub continuation: Option<String>,
    /// The pinned module of an inspected WASM processor; other kinds have none.
    pub wasm_binding: Option<WasmStateBinding>,
}

/// One execution unit's exact owner, replicas and captured read origin.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct StateInspectionUnit {
    pub unit: Unit,
    pub owner: ClusterNodeName,
    pub replicas: Vec<ClusterNodeName>,
    pub origin: StateInspectionOrigin,
    pub counts: StateInspectionCounts,
    pub sections: Vec<StateInspectionSection>,
    /// A WASM processor unit's guest-state lifetimes, counts and page of branch entries; other
    /// kinds have none.
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "wasm::serialize_unit"
    )]
    pub wasm: Option<WasmUnitStateInspection>,
}

/// A section's frames retain typed cells and their independently verified backing bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateInspectionSection {
    pub name: String,
    pub schema: RowSchema,
    pub frames: Vec<StateRowFrame>,
    pub omitted_rows: u64,
    pub watermarks: Option<StateWatermarkColumns>,
}

/// The watermark columns are identified positionally, so payload field names never collide.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct StateWatermarkColumns {
    pub low: u32,
    pub high: u32,
}

#[cfg(test)]
pub(crate) mod tests;

impl StateInspectionSection {
    fn valid_watermarks(&self) -> bool {
        valid_watermark_columns(&self.schema, self.watermarks)
    }
}

fn valid_watermark_columns(schema: &RowSchema, columns: Option<StateWatermarkColumns>) -> bool {
    let Some(columns) = columns else {
        return true;
    };
    if columns.low == columns.high {
        return false;
    }
    [columns.low, columns.high].into_iter().all(|index| {
        let Ok(index) = usize::try_from(index) else {
            return false;
        };
        let Some(field) = schema.fields.get(index) else {
            return false;
        };
        field.ty == nervix_models::ParseAsType::Datetime && !field.optional && !field.sensitive
    })
}
