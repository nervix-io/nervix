//! The `SET` list of `UPDATE … STATE <table> SET …`: checking it against a table's columns and
//! computing the values it gives rows.
//!
//! Layer: data plane.
//! - **Owns.** Refusing a list that sets or reads what its table's rows do not offer, or whose
//!   values can differ from one computation to the next; compiling a list into one program over the
//!   columns its values read; giving each row of a chunk its own copy of the values, charged against
//!   Data and the Completion Extra while they are copied; and identifying any rows the list could
//!   not compute.
//! - **Depends on.** Structured assignments, Arrow schemas and arrays, UDF execution, the
//!   expression VM and bounded execution admission.
//! - **Must not know.** Plexus parsing, which rows a statement selects, how their columns are read
//!   or bounded, or how the new values reach the state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::fmt;

use arch_into::ArchInto as _;
use arrow_array::UInt64Array;
use arrow_buffer::BooleanBuffer;
use arrow_select::take::take;
use error_stack::ResultExt as _;
use nervix_execution::{Cancellation, CpuForm, CpuSemaphore, Executor, Reservation};
use nervix_models::{
    AssignmentTarget, AssignmentTargetScope, BuiltinFunctionName, Expression, FieldName,
    FieldReference, FieldScope, SchemaField, StateAssignments, Timestamp, UdfName,
};
use nervix_primitives::sync::Arc;
use nervix_vm::{
    CompileBinding, CompileError, CompileOptions, CompiledProgram, ExecutionContext,
    FrontendErrorKind, OutputMode, TypedArray, TypedBatch, UdfSignatures, VmSettings, Volatility,
    builtin_function_semantics, compile_program_with_options_for_bindings_with_sensitivity,
    execute_program_with_selection_in_context, lower_state_row_update, program::FunctionName,
};

use super::{
    UdfExecutor,
    state_table_filter::{
        ReferencedColumns, arrow_schema_and_sensitivity, collect_referenced_columns,
    },
    vm_compile::runtime_udf_compile_options,
};
use crate::runtime_schema::ReplacedColumn;

/// The columns a state table offers the `SET` list of a statement that updates its rows.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StateRowColumns<'a> {
    /// The key fields of the branch a row belongs to, which a value reads as `branch.`. Nothing
    /// for a graph node that runs unparametrized.
    pub(crate) branch: Option<&'a [SchemaField]>,
    /// The fields the row itself holds. A value reads them as `state.`, and only they can be set.
    pub(crate) own: &'a [SchemaField],
    /// The columns the node derives for the row, which follow its own. A value reads them as
    /// `state.` too, and no statement sets them.
    pub(crate) derived: &'a [SchemaField],
}

impl StateRowColumns<'_> {
    fn settable(&self) -> SettableFields {
        SettableFields(self.own.iter().map(|field| field.name.clone()).collect())
    }

    /// Every column a value can read, as the value spells it.
    fn readable(&self) -> ReadableColumns {
        let mut columns = Vec::new();
        for field in self.branch.unwrap_or_default() {
            columns.push(FieldReference {
                scope: FieldScope::Branch,
                field: field.name.clone(),
            });
        }
        for field in self.own.iter().chain(self.derived) {
            columns.push(FieldReference {
                scope: FieldScope::State,
                field: field.name.clone(),
            });
        }
        ReadableColumns(columns)
    }
}

/// Why the rows of a table cannot take a statement's `SET` list.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a SET list that the rows of its table cannot take is the typed refusal its \
                  statement is answered with, before the statement has any effect"
    )
)]
pub(crate) enum StateRowUpdateRefusal {
    #[error("'{target}' {reason}; {settable}")]
    Target {
        target: AssignmentTarget,
        reason: TargetRefusal,
        settable: SettableFields,
    },
    #[error("unknown column '{column}'; {readable}")]
    UnknownColumn {
        column: FieldReference,
        readable: ReadableColumns,
    },
    #[error(
        "'{function}' is not deterministic; SET calls only functions that give the same row the \
         same value every time"
    )]
    NotDeterministic { function: CalledFunction },
    /// A value reads a scope a state row does not have, or is no expression the engine knows.
    #[error("{0}")]
    Unresolved(FrontendErrorKind),
    /// The engine refused the list: a value has another type than its field, may be null where the
    /// field is required, or would lay a sensitive value open.
    #[error("{}", .0.message)]
    Invalid(CompileError),
}

/// Why an assignment's target cannot be set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "why a statement cannot set a field is part of the refusal it is answered with"
    )
)]
pub(crate) enum TargetRefusal {
    #[error("is a branch key field, which cannot be set")]
    BranchKeyField,
    #[error("is read-only")]
    ReadOnly,
    #[error("is not a field of the table")]
    Unknown,
}

/// The fields a statement can set in the rows of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SettableFields(Vec<FieldName>);

impl fmt::Display for SettableFields {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SET changes: ")?;
        write_list(f, &self.0)
    }
}

/// The columns the values of a `SET` list can read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReadableColumns(Vec<FieldReference>);

impl fmt::Display for ReadableColumns {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SET reads: ")?;
        write_list(f, &self.0)
    }
}

fn write_list(f: &mut fmt::Formatter<'_>, items: &[impl fmt::Display]) -> fmt::Result {
    let mut separator = "";
    for item in items {
        write!(f, "{separator}{item}")?;
        separator = ", ";
    }
    Ok(())
}

/// A function a value calls, by the name the statement calls it by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CalledFunction {
    Builtin(BuiltinFunctionName),
    Udf(UdfName),
}

impl fmt::Display for CalledFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Builtin(name) => write!(f, "{name}"),
            Self::Udf(name) => write!(f, "{name}"),
        }
    }
}

/// Why the values of a chunk of rows were not computed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StateRowUpdateError {
    #[error("failed to project the columns a SET list reads")]
    Projection,
    #[error("failed to compute a SET list over a chunk of rows")]
    Execution,
    #[error("the memory admission of the values of a SET list failed")]
    Admission,
    #[error("failed to build a row from the values of a SET list")]
    Row,
}

/// The names of a table's columns, resolved once for each statement.
struct ColumnNames<'a> {
    branch: ahash::HashSet<&'a str>,
    /// The position of each column among the row's own fields and the derived ones behind them.
    state: ahash::HashMap<&'a str, usize>,
    /// How many of these are the row's own.
    own: usize,
}

impl<'a> ColumnNames<'a> {
    fn of(columns: StateRowColumns<'a>) -> Self {
        let mut branch = ahash::HashSet::default();
        for field in columns.branch.unwrap_or_default() {
            branch.insert(field.name.as_str());
        }
        let mut state = ahash::HashMap::default();
        for (position, field) in columns.own.iter().chain(columns.derived).enumerate() {
            state.insert(field.name.as_str(), position);
        }
        Self {
            branch,
            state,
            own: columns.own.len(),
        }
    }

    /// Why `target` cannot be set, or nothing when it is one of the row's own fields.
    ///
    /// A record can have a field of the same name as a field of its branch key. Such a field is
    /// the record's own data, which the bare name sets, while `branch.` always names the key.
    fn refusal_of(&self, target: &AssignmentTarget) -> Option<TargetRefusal> {
        let field = target.field.as_str();
        let of_the_key = self.branch.contains(field);
        match target.scope {
            AssignmentTargetScope::Bare => match self.state.get(field) {
                Some(position) if *position < self.own => None,
                Some(_) => Some(TargetRefusal::ReadOnly),
                None if of_the_key => Some(TargetRefusal::BranchKeyField),
                None => Some(TargetRefusal::Unknown),
            },
            AssignmentTargetScope::Branch if of_the_key => Some(TargetRefusal::BranchKeyField),
            AssignmentTargetScope::Branch
            | AssignmentTargetScope::Message
            | AssignmentTargetScope::Output => Some(TargetRefusal::Unknown),
        }
    }

    /// Whether `reference` names a column of a scope this table has that the scope does not have. A
    /// scope the table has not is the frontend's to refuse, which says what `SET` reads.
    fn lacks(&self, reference: &FieldReference, parametrized: bool) -> bool {
        let field = reference.field.as_str();
        match reference.scope {
            FieldScope::State => !self.state.contains_key(field),
            FieldScope::Branch => parametrized && !self.branch.contains(field),
            _ => false,
        }
    }
}

/// The columns of a chunk of rows that a compiled `SET` list reads, by scope, each in the order the
/// list takes them: [`CompiledStateRowUpdate::state_columns`] and
/// [`CompiledStateRowUpdate::branch_fields`].
pub(crate) struct ReadColumns {
    pub(crate) state: Vec<TypedArray>,
    pub(crate) branch: Vec<TypedArray>,
}

/// A `SET` list compiled over the columns its values read. It gives the fields it sets and nothing
/// else, so a row keeps everything the list does not name.
#[derive(Debug, Clone)]
pub(crate) struct CompiledStateRowUpdate {
    program: Arc<CompiledProgram>,
    /// The positions of the `state.` columns the values read, among the row's own fields and the
    /// derived columns behind them.
    state_columns: Vec<usize>,
    /// The branch key fields the values read.
    branch_fields: Vec<SchemaField>,
    /// The positions of the fields the list sets among the row's own, in the order the program
    /// gives them.
    assigned: Vec<usize>,
}

impl CompiledStateRowUpdate {
    /// Checks `assignments` against the columns of its table and the functions of its domain, as
    /// [`Self::compile`] does, before the statement that writes them has any effect.
    pub(crate) fn validate(
        assignments: &StateAssignments,
        columns: StateRowColumns<'_>,
        functions: UdfSignatures,
    ) -> Result<(), StateRowUpdateRefusal> {
        let options = CompileOptions {
            udf_signatures: functions,
            ..CompileOptions::default()
        };
        Self::compile_with(assignments, columns, options)?;
        Ok(())
    }

    /// Compiles `assignments` to run on this node, with the functions of the domain and under the
    /// node's engine settings.
    pub(crate) fn compile(
        assignments: &StateAssignments,
        columns: StateRowColumns<'_>,
        functions: &UdfExecutor,
        settings: VmSettings,
    ) -> Result<Self, StateRowUpdateRefusal> {
        let options = CompileOptions {
            settings,
            ..CompileOptions::default()
        };
        Self::compile_with(
            assignments,
            columns,
            runtime_udf_compile_options(Some(functions), options),
        )
    }

    fn compile_with(
        assignments: &StateAssignments,
        columns: StateRowColumns<'_>,
        options: CompileOptions,
    ) -> Result<Self, StateRowUpdateRefusal> {
        let parametrized = columns.branch.is_some();
        let names = ColumnNames::of(columns);
        for assignment in assignments.iter() {
            if let Some(reason) = names.refusal_of(&assignment.target) {
                return Err(StateRowUpdateRefusal::Target {
                    target: assignment.target.clone(),
                    reason,
                    settable: columns.settable(),
                });
            }
            let mut unknown = None;
            assignment.value.visit_fields(&mut |reference| {
                if unknown.is_none() && names.lacks(reference, parametrized) {
                    unknown = Some(reference.clone());
                }
            });
            if let Some(column) = unknown {
                return Err(StateRowUpdateRefusal::UnknownColumn {
                    column,
                    readable: columns.readable(),
                });
            }
            if let Some(function) =
                nondeterministic_call(&assignment.value, &options.udf_signatures)
            {
                return Err(StateRowUpdateRefusal::NotDeterministic { function });
            }
        }

        let row = SchemaField::arrow_schema(columns.own);
        let lowered =
            lower_state_row_update(assignments.iter(), &row, parametrized).map_err(|error| {
                StateRowUpdateRefusal::Unresolved(error.current_context().kind.clone())
            })?;
        let mut read = ReferencedColumns::default();
        for (_, value) in &lowered.inner.set {
            collect_referenced_columns(&value.inner, &mut read);
        }
        let mut state_columns = Vec::new();
        let mut state_fields = Vec::new();
        for (position, field) in columns.own.iter().chain(columns.derived).enumerate() {
            if read.state.contains(field.name.as_str()) {
                state_columns.push(position);
                state_fields.push(field.clone());
            }
        }
        let mut branch_fields = Vec::new();
        for field in columns.branch.unwrap_or_default() {
            if read.branch.contains(field.name.as_str()) {
                branch_fields.push(field.clone());
            }
        }
        let targets = assignments
            .iter()
            .map(|assignment| assignment.target.field.as_str())
            .collect::<ahash::HashSet<_>>();
        let mut assigned = Vec::new();
        let mut assigned_fields = Vec::new();
        for (position, field) in columns.own.iter().enumerate() {
            if targets.contains(field.name.as_str()) {
                assigned.push(position);
                assigned_fields.push(field.clone());
            }
        }

        let (state_schema, state_sensitivity) = arrow_schema_and_sensitivity(&state_fields);
        let mut bindings = vec![
            CompileBinding::writable("state", state_schema).with_sensitivity(state_sensitivity),
        ];
        if !branch_fields.is_empty() {
            let (schema, sensitivity) = arrow_schema_and_sensitivity(&branch_fields);
            bindings.push(CompileBinding::readonly("branch", schema).with_sensitivity(sensitivity));
        }
        let (assigned_schema, assigned_sensitivity) =
            arrow_schema_and_sensitivity(&assigned_fields);
        let program = compile_program_with_options_for_bindings_with_sensitivity(
            &lowered,
            assigned_schema,
            assigned_sensitivity,
            bindings,
            CompileOptions {
                output_mode: OutputMode::ExplicitOnly,
                ..options
            },
        )
        .map_err(|error| StateRowUpdateRefusal::Invalid(error.current_context().clone()))?;
        Ok(Self {
            program: Arc::new(program),
            state_columns,
            branch_fields,
            assigned,
        })
    }

    /// The positions of the `state.` columns the values read, among the row's own fields and the
    /// derived columns behind them.
    pub(crate) fn state_columns(&self) -> &[usize] {
        &self.state_columns
    }

    /// The branch key fields the values read.
    pub(crate) fn branch_fields(&self) -> &[SchemaField] {
        &self.branch_fields
    }

    /// Computes the list over a chunk of `row_count` rows from `read`, the columns it reads of
    /// them, at the domain's time `now`. Whoever gathered these columns bounded what they hold.
    pub(crate) async fn compute(
        &self,
        executor: &Executor,
        read: ReadColumns,
        row_count: usize,
        now: Timestamp,
    ) -> error_stack::Result<ComputedRows, StateRowUpdateError> {
        let ReadColumns { state, branch } = read;
        let mut columns = state;
        columns.extend(branch);
        let input = TypedBatch::try_new_with_row_count(
            self.program.input_schema.clone(),
            columns,
            row_count,
        )
        .change_context(StateRowUpdateError::Projection)?;
        let context = ExecutionContext::new(now);
        let result =
            execute_program_with_selection_in_context(executor, &self.program, &input, &context)
                .await
                .change_context(StateRowUpdateError::Execution)?;
        drop(input);
        nervix_execution::yield_unit().await;
        let batch = result.batch;
        let mut columns = Vec::with_capacity(self.assigned.len());
        for (column, values) in self.assigned.iter().zip(batch.columns()) {
            columns.push(ReplacedColumn {
                column: *column,
                values: values.to_array_ref(),
            });
        }
        Ok(ComputedRows {
            columns,
            missing: batch.rows_missing_required_values(),
            batch,
        })
    }
}

/// The values a `SET` list computed for the rows of one chunk.
pub(crate) struct ComputedRows {
    /// The fields the list sets, each with its value in every row of the chunk.
    columns: Vec<ReplacedColumn>,
    /// The rows that hold no value in a required field.
    missing: Option<BooleanBuffer>,
    /// What the program gave, which knows the rows it failed on.
    batch: TypedBatch,
}

impl ComputedRows {
    /// Returns the computed replacement columns if every row in the chunk succeeded, or `None` if
    /// any row failed evaluation or produced a null for a required field.
    pub(crate) fn into_replaced_columns(self) -> Option<Vec<ReplacedColumn>> {
        for row in 0..self.batch.row_count() {
            if self.failed(row) {
                return None;
            }
        }
        Some(self.columns)
    }

    /// Builds one row after another with `build` from the values the list computed for it, and
    /// from its position in the chunk. A row the list could not compute every value of gives
    /// nothing.
    ///
    /// `build` gets a row's values in memory of their own, so a row that keeps them keeps nothing
    /// else of the chunk. The copies are charged against `nervix_execution::DataKind::Completion` until every row is
    /// built. A chunk whose copies the class can never hold is refused, and its rows can be
    /// computed in smaller chunks. One row cannot be divided, so a row whose values are larger than
    /// the class takes all of it: an update is never refused because memory is short.
    pub(crate) async fn into_rows<T: Send + 'static, E: error_stack::Context>(
        self,
        executor: &Executor,
        build: impl Fn(usize, Vec<ReplacedColumn>) -> error_stack::Result<T, E> + Send + 'static,
    ) -> error_stack::Result<Vec<Option<T>>, StateRowUpdateError> {
        let row_count = self.batch.row_count();
        let capacity = executor.budget_capacity(nervix_execution::DataKind::Completion);
        // Values whose size Arrow cannot tell take the whole class.
        let mut bytes = match self.batch.payload_bytes() {
            Some(bytes) => bytes.max(1),
            None => capacity,
        };
        // Copying one row takes as long as its values are large. A chunk also has a row's worth of
        // small allocations for each of its rows, which are too many for an async worker.
        let form = if row_count == 1 {
            bytes = bytes.min(capacity);
            CpuForm::BySize(CpuSemaphore::DataPath)
        } else {
            CpuForm::Behind(CpuSemaphore::DataPath)
        };
        let charge = executor
            .reserve(nervix_execution::DataKind::Completion, bytes)
            .await
            .change_context(StateRowUpdateError::Admission)?;
        let job = move |_charge: Reservation, cancellation: &Cancellation| {
            let mut rows = Vec::with_capacity(row_count);
            for row in 0..row_count {
                cancellation
                    .check()
                    .change_context(StateRowUpdateError::Row)?;
                if self.failed(row) {
                    rows.push(None);
                    continue;
                }
                let built =
                    build(row, self.values_of(row)?).change_context(StateRowUpdateError::Row)?;
                rows.push(Some(built));
            }
            Ok(rows)
        };
        executor
            .run(form, charge, job)
            .await
            .change_context(StateRowUpdateError::Row)?
    }

    /// Whether the list could not compute every value of the row at `row` in the chunk.
    fn failed(&self, row: usize) -> bool {
        !self.batch.errors().row(row).is_empty()
            || self
                .missing
                .as_ref()
                .is_some_and(|missing| missing.value(row))
    }

    /// Copies the values of the row at `row` in the chunk.
    fn values_of(
        &self,
        row: usize,
    ) -> error_stack::Result<Vec<ReplacedColumn>, StateRowUpdateError> {
        let position: u64 = row.arch_into();
        let row = UInt64Array::from(vec![position]);
        let mut values = Vec::with_capacity(self.columns.len());
        for computed in &self.columns {
            values.push(ReplacedColumn {
                column: computed.column,
                values: take(&computed.values, &row, None)
                    .change_context(StateRowUpdateError::Row)?,
            });
        }
        Ok(values)
    }
}

/// The first function `value` calls that can give the same row another value the next time, or that
/// does something else than give a value. A function nobody declared is the compiler's to refuse.
fn nondeterministic_call(value: &Expression, functions: &UdfSignatures) -> Option<CalledFunction> {
    let mut found = None;
    value.visit_calls(&mut |name, _| {
        let deterministic = match builtin_function_semantics(&FunctionName::parse(name.as_str())) {
            Some(semantics) => {
                semantics.volatility == Volatility::Immutable && !semantics.has_side_effects
            }
            None => true,
        };
        if found.is_none() && !deterministic {
            found = Some(CalledFunction::Builtin(name.clone()));
        }
    });
    if found.is_some() {
        return found;
    }
    value.visit_udf_calls(&mut |name, _| {
        let volatile = functions
            .get(name.as_str())
            .is_some_and(|signature| signature.volatile);
        if found.is_none() && volatile {
            found = Some(CalledFunction::Udf(name.clone()));
        }
    });
    found
}

#[cfg(test)]
#[path = "state_row_update_tests.rs"]
mod tests;
