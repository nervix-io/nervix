//! The columns a statement that changes a state table reads and sets: whether its condition and its
//! `SET` list are valid against them, and the compiled form of both on the node that runs a unit.
//!
//! Layer: control plane.
//! - **Owns.** The columns of a changed table a condition can read and a `SET` list can read or set,
//!   refusing an invalid condition or list before the statement has any effect, and turning a
//!   statement's change into the form the data plane carries out in one unit.
//! - **Depends on.** The statement's target, the columns and the condition check that reading a
//!   state table uses, the domain's declared functions, and the data plane's compiled condition and
//!   `SET` list.
//! - **Must not know.** Which node runs a unit, how a unit's branches are walked, who asked for the
//!   change, or what the statement answers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_execution::Cancellation;
use nervix_interconnect::state_change::StateTableChange;
use nervix_models::{DomainSchedule, Expression, SchemaField, StateRowChange, Timestamp, Unit};
use nervix_primitives::sync::Arc;
use nervix_roto::UdfExecutor;
use nervix_vm::VmSettings;
use thiserror::Error;

use super::target::{StateChangeRefusal, StateChangeTarget, TargetRows};
use crate::{
    application::observation::{
        deduplicator_key_columns, domain_udf_signatures, materialized_record_fields,
        state_table_plan::partition_number_of_unit, state_table_seek::BranchSeek,
        validate_state_table_where,
    },
    runtime::{
        state_change::{
            ChangedTable, RecordChange, RecordUpdate, SelectedRows, UnitCondition, UnitStateChange,
        },
        state_row_update::{CompiledStateRowUpdate, StateRowColumns},
        state_table_filter::{CompiledStateTableFilter, StateTableScopes},
        state_table_read::StateTableSeek,
    },
};

/// Why the node that runs a unit cannot carry a change out there, although the statement passed
/// every check when it was planned. The cause is beneath.
#[derive(Debug, Error)]
pub(super) enum UnitChangeError {
    #[error("the condition cannot be evaluated here")]
    Condition,
    #[error("the SET list cannot be computed here")]
    Assignments,
    #[error("the table does not accept the change")]
    NotAccepted,
}

/// The columns of a statement's table.
pub(super) struct TableColumns<'a> {
    target: &'a StateChangeTarget,
    /// The fields the table's rows hold themselves, then the columns the node derives for each row.
    state: Vec<SchemaField>,
    /// How many of these columns are the rows' own fields.
    own: usize,
}

impl<'a> TableColumns<'a> {
    /// The columns a read of the same table shows, under the same names.
    pub(super) fn of(target: &'a StateChangeTarget) -> Self {
        let (state, own) = match &target.rows {
            TargetRows::DeduplicatorKeys { key, .. } => (deduplicator_key_columns(key), key.len()),
            TargetRows::RelayRecord { record, .. } => {
                let columns = materialized_record_fields(record, &Cancellation::cooperative())
                    .assured(
                        "a cooperative cancellation is never raised, and a declared column name \
                         with a decimal suffix is a field name",
                    );
                (columns, record.len())
            }
            TargetRows::InferencerState { fields, .. } => (fields.clone(), fields.len()),
            TargetRows::WasmTable { columns, .. } => (columns.clone(), columns.len()),
        };
        Self { target, state, own }
    }

    /// What a condition reads.
    fn scopes(&self) -> StateTableScopes<'_> {
        StateTableScopes {
            parametrized: self.target.parametrizer.is_some(),
            branch: &self.target.branch_fields,
            state: &self.state,
            key: None,
        }
    }

    /// What a `SET` list reads and sets.
    fn row_columns(&self) -> StateRowColumns<'_> {
        let (own, derived) = self.state.split_at(self.own);
        StateRowColumns {
            branch: self
                .target
                .parametrizer
                .as_ref()
                .map(|_| self.target.branch_fields.as_slice()),
            own,
            derived,
        }
    }

    /// Checks what the statement writes against the columns and the functions `schedule` declares:
    /// the `SET` list `change` can have, and its condition.
    pub(super) fn validate(
        &self,
        change: &StateRowChange,
        condition: Option<&Expression>,
        schedule: &DomainSchedule,
    ) -> error_stack::Result<(), StateChangeRefusal> {
        let assignments = match change {
            StateRowChange::Delete => None,
            StateRowChange::Update(assignments) => Some(assignments),
        };
        if assignments.is_none() && condition.is_none() {
            return Ok(());
        }
        let signatures = domain_udf_signatures(schedule);
        if let Some(assignments) = assignments {
            CompiledStateRowUpdate::validate(assignments, self.row_columns(), signatures.clone())
                .map_err(Report::new)
                .change_context(StateChangeRefusal::InvalidAssignments)?;
        }
        if let Some(condition) = condition {
            validate_state_table_where(condition, self.scopes(), signatures)
                .map_err(|refusal| Report::new(StateChangeRefusal::InvalidCondition { refusal }))?;
        }
        Ok(())
    }

    /// `change` as the data plane carries it out in `unit`, with the functions of the domain, under
    /// the node's `settings` of the expression engine and at the domain's time `now`.
    pub(super) fn compile(
        &self,
        change: &StateTableChange,
        unit: Unit,
        functions: &UdfExecutor,
        settings: VmSettings,
        now: Timestamp,
    ) -> error_stack::Result<UnitStateChange, UnitChangeError> {
        let table = match (&self.target.rows, &change.row_change) {
            (TargetRows::DeduplicatorKeys { deduplicator, key }, StateRowChange::Delete) => {
                ChangedTable::DeduplicatorKeys {
                    deduplicator: deduplicator.clone(),
                    key: SchemaField::arrow_schema(key).fields().to_vec(),
                }
            }
            (TargetRows::DeduplicatorKeys { .. }, StateRowChange::Update(_)) => {
                // Planning refuses it, so only a request that no plan made asks for it.
                return Err(Report::new(UnitChangeError::NotAccepted));
            }
            (TargetRows::RelayRecord { relay, record }, row_change) => {
                let change = match row_change {
                    StateRowChange::Delete => RecordChange::Drop,
                    StateRowChange::Update(assignments) => {
                        let assignments = CompiledStateRowUpdate::compile(
                            assignments,
                            self.row_columns(),
                            functions,
                            settings,
                        )
                        .map_err(Report::new)
                        .change_context(UnitChangeError::Assignments)?;
                        RecordChange::Update(Arc::new(RecordUpdate { assignments, now }))
                    }
                };
                ChangedTable::RelayRecord {
                    relay: relay.clone(),
                    fields: record.len(),
                    change,
                }
            }
            (TargetRows::InferencerState { inferencer, .. }, row_change) => {
                let change = match row_change {
                    StateRowChange::Delete => RecordChange::Drop,
                    StateRowChange::Update(assignments) => {
                        let assignments = CompiledStateRowUpdate::compile(
                            assignments,
                            self.row_columns(),
                            functions,
                            settings,
                        )
                        .map_err(Report::new)
                        .change_context(UnitChangeError::Assignments)?;
                        RecordChange::Update(Arc::new(RecordUpdate { assignments, now }))
                    }
                };
                ChangedTable::InferencerState {
                    inferencer: inferencer.clone(),
                    change,
                }
            }
            (
                TargetRows::WasmTable {
                    processor,
                    table,
                    columns,
                },
                row_change,
            ) => {
                let change = match row_change {
                    StateRowChange::Delete => RecordChange::Drop,
                    StateRowChange::Update(assignments) => {
                        let assignments = CompiledStateRowUpdate::compile(
                            assignments,
                            self.row_columns(),
                            functions,
                            settings,
                        )
                        .map_err(Report::new)
                        .change_context(UnitChangeError::Assignments)?;
                        RecordChange::Update(Arc::new(RecordUpdate { assignments, now }))
                    }
                };
                ChangedTable::WasmTable {
                    processor: processor.clone(),
                    table: table.clone(),
                    columns: columns.clone(),
                    change,
                }
            }
        };
        let rows = match &change.condition {
            None => SelectedRows::Every,
            Some(condition) => {
                let filter =
                    CompiledStateTableFilter::compile(condition, self.scopes(), Some(functions))
                        .change_context(UnitChangeError::Condition)?;
                let BranchSeek {
                    fixed,
                    lower,
                    upper,
                } = BranchSeek::of(Some(condition), &self.target.branch_fields);
                SelectedRows::Where {
                    condition: UnitCondition {
                        filter,
                        partition: partition_number_of_unit(unit),
                        now,
                    },
                    seek: Box::new(StateTableSeek {
                        fixed,
                        lower,
                        upper,
                    }),
                }
            }
        };
        Ok(UnitStateChange { table, rows })
    }
}
