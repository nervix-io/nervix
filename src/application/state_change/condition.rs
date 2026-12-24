//! The condition of a statement that changes a state table: which columns it reads, whether it is
//! valid, and its compiled form on the node that runs a unit.
//!
//! Layer: control plane.
//! - **Owns.** The columns of a changed table a condition can read, refusing an invalid condition
//!   before the statement has any effect, and turning a statement's change into the form the data
//!   plane carries out in one unit.
//! - **Depends on.** The statement's target, the columns and the condition check that reading a
//!   state table uses, the domain's declared functions, and the data plane's compiled condition.
//! - **Must not know.** Which node runs a unit, how a unit's branches are walked, who asked for the
//!   change, or what the statement answers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_execution::Cancellation;
use nervix_interconnect::state_change::StateTableChange;
use nervix_models::{DomainSchedule, Expression, SchemaField, Timestamp, Unit};
use nervix_roto::UdfExecutor;

use super::target::{StateChangeRefusal, StateChangeTarget, TargetRows};
use crate::{
    application::observation::{
        deduplicator_key_columns, domain_udf_signatures, materialized_record_fields,
        state_table_plan::{FixedBranch, fixed_branch, partition_number_of_unit},
        validate_state_table_where,
    },
    runtime::{
        BranchKey,
        state_change::{ChangedTable, SelectedRows, UnitCondition, UnitStateChange},
        state_table_filter::{CompiledStateTableFilter, StateTableFilterError, StateTableScopes},
    },
};

/// The columns of a statement's table, which its condition reads.
pub(super) struct TableColumns<'a> {
    target: &'a StateChangeTarget,
    state: Vec<SchemaField>,
}

impl<'a> TableColumns<'a> {
    /// The columns a read of the same table shows, under the same names.
    pub(super) fn of(target: &'a StateChangeTarget) -> Self {
        let state = match &target.rows {
            TargetRows::DeduplicatorKeys { key, .. } => deduplicator_key_columns(key),
            TargetRows::RelayRecord { record, .. } => {
                materialized_record_fields(record, &Cancellation::cooperative()).assured(
                    "a cooperative cancellation is never raised, and a declared column name with \
                     a decimal suffix is a field name",
                )
            }
        };
        Self { target, state }
    }

    fn scopes(&self) -> StateTableScopes<'_> {
        StateTableScopes {
            parametrized: self.target.parametrizer.is_some(),
            branch: &self.target.branch_fields,
            state: &self.state,
            ordering_key: &[],
        }
    }

    /// Checks `condition` against the columns and the functions `schedule` declares.
    pub(super) fn validate(
        &self,
        condition: &Expression,
        schedule: &DomainSchedule,
    ) -> error_stack::Result<(), StateChangeRefusal> {
        let signatures = domain_udf_signatures(schedule);
        validate_state_table_where(condition, self.scopes(), signatures)
            .map_err(|refusal| Report::new(StateChangeRefusal::InvalidCondition { refusal }))
    }

    /// `change` as the data plane carries it out in `unit`, with the functions of the domain and at
    /// the domain's time `now`.
    pub(super) fn compile(
        &self,
        change: &StateTableChange,
        unit: Unit,
        functions: &UdfExecutor,
        now: Timestamp,
    ) -> error_stack::Result<UnitStateChange, StateTableFilterError> {
        let rows = match &change.condition {
            None => SelectedRows::Every,
            Some(condition) => {
                let filter =
                    CompiledStateTableFilter::compile(condition, self.scopes(), Some(functions))?;
                SelectedRows::Where {
                    condition: UnitCondition {
                        filter,
                        partition: partition_number_of_unit(unit),
                        now,
                    },
                    branch: self.named_branch(condition),
                }
            }
        };
        Ok(UnitStateChange {
            operation: change.operation,
            rows,
        })
    }

    /// The one branch `condition` can hold for, when it fixes every field of the branch key to a
    /// literal. A condition that contradicts itself, or a key that cannot be built, names none: the
    /// condition is then evaluated on every branch and holds for none it should not.
    fn named_branch(&self, condition: &Expression) -> Option<BranchKey> {
        let FixedBranch::Key(fields) = fixed_branch(condition, &self.target.branch_fields) else {
            return None;
        };
        BranchKey::from_fields(fields).ok()
    }
}

impl From<&TargetRows> for ChangedTable {
    fn from(rows: &TargetRows) -> Self {
        match rows {
            TargetRows::DeduplicatorKeys { deduplicator, key } => Self::DeduplicatorKeys {
                deduplicator: deduplicator.clone(),
                key: SchemaField::arrow_schema(key).fields().to_vec(),
            },
            TargetRows::RelayRecord { relay, record } => Self::RelayRecord {
                relay: relay.clone(),
                fields: record.len(),
            },
        }
    }
}
