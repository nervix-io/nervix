//! Owner-side Arrow projection and VM predicate filtering for `SHOW … STATE <table> WHERE …`.
//!
//! Layer: data plane.
//! - **Owns.** Lowering, validating and compiling state-table predicates over their scopes
//!   (`partition`, `branch.`, `state.`, a reorderer's `ordering_key.` and a correlator's
//!   `correlation_key.`), projecting only referenced columns from existing Arrow batches,
//!   measuring what a projected batch takes, and executing the VM predicate over it while its
//!   reader's charge holds it.
//! - **Depends on.** Structured expressions, Arrow schemas/arrays, branch keys, UDF execution,
//!   the expression VM and bounded execution admission.
//! - **Must not know.** Plexus parsing, sessions, continuations, Row frames or presentation formats.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use arrow_array::{Array, ArrayRef, UInt32Array};
use arrow_schema::{
    DataType as ArrowDataType, Field as ArrowField, FieldRef, Schema as ArrowSchema,
};
use error_stack::{Report, ResultExt as _};
use nervix_execution::{Executor, MemoryClass, Reservation};
use nervix_models::{
    CORRELATION_KEY_SCOPE, Expression, ORDERING_KEY_SCOPE, ProcessorStateSection, SchemaField,
    StateTableKeyScope, Timestamp,
};
use nervix_primitives::sync::StdArc;
use nervix_vm::{
    CompileBinding, CompileError, CompileErrorCode, CompiledPredicate, ExecutionContext,
    PredicateCompileOptions, PredicateExecutionResult, RowSelection, SchemaSensitivity,
    SemanticScopePolicy, TypedArray, TypedBatch, UdfSignatures, Volatility,
    compile_predicate_with_options_for_bindings, expr_semantics, lower_expression, program::Expr,
};

use super::{
    BranchKey, RuntimeRow, UdfExecutor, deduplicator::PublishedDeduplicatorKey,
    execute_vm_predicate_in_context, processor_key_columns::named_key_column,
    processor_state_inspection::timestamp_column, vm_input::runtime_values_input_column,
};

/// Maximum number of rows projected and evaluated in one owner-side filter chunk.
///
/// Keeping chunks bounded bounds peak projected memory and lets cooperative yields run between
/// chunks without starving the async worker.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "bounded filter chunk size limits projected column memory and keeps cooperative \
                  yields frequent on large state tables"
    )
)]
pub(crate) const STATE_TABLE_FILTER_CHUNK_ROWS: usize = 1024;

/// Why a state-table `WHERE` condition could not be lowered or compiled against the table's schema.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "state-table WHERE validation projects lowering and VM compilation failures into \
                  a typed client-facing refusal"
    )
)]
pub(crate) enum StateTableWhereError {
    /// A `branch.<field>`, `state.<column>`, `ordering_key.<field>` or `correlation_key.<field>`
    /// reference named a field the table does not offer.
    UnknownColumn { scope: &'static str, column: String },
    /// Any other lowering or VM compile error (unavailable scope on unparametrized node, type
    /// mismatch, out-of-range numeric literal, non-Boolean predicate, disallowed function, etc.).
    InvalidCondition { detail: String },
}

/// The columns a state table offers a `WHERE` condition, by the scope that names them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StateTableScopes<'a> {
    /// Whether the table's node is parametrized, which offers `partition` and `branch.`.
    pub(crate) parametrized: bool,
    pub(crate) branch: &'a [SchemaField],
    pub(crate) state: &'a [SchemaField],
    /// The key the table's rows carry after their `state` columns: a reorderer's `pending` table
    /// offers its ordering key as `ordering_key.`, and a correlator's `left` and `right` tables the
    /// key their records wait under as `correlation_key.`; `None` for every other table.
    pub(crate) key: Option<StateTableKey<'a>>,
}

/// The key a state table's rows carry after their `state` columns, read through the scope its
/// role names.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StateTableKey<'a> {
    pub(crate) scope: StateTableKeyScope,
    pub(crate) fields: &'a [SchemaField],
}

impl<'a> StateTableKey<'a> {
    /// The key the rows of a processor's `section` carry, whose schema declares `fields`: nothing
    /// for a section whose rows carry none.
    pub(crate) fn of_section(
        section: ProcessorStateSection,
        fields: &'a [SchemaField],
    ) -> Option<Self> {
        let scope = section.key_scope()?;
        Some(Self { scope, fields })
    }
}

impl<'a> StateTableScopes<'a> {
    /// The key fields the table offers through `scope`: none when its rows carry no key, or a key
    /// another scope names.
    fn key_fields(self, scope: StateTableKeyScope) -> &'a [SchemaField] {
        match self.key {
            Some(key) if key.scope == scope => key.fields,
            Some(_) | None => &[],
        }
    }
}

/// Why executing a compiled state-table `WHERE` predicate over an owner's rows failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StateTableFilterError {
    #[error("state-table WHERE condition did not compile on the owner")]
    Compile,
    #[error("failed to project state-table columns into a VM filter batch")]
    Projection,
    #[error("state-table filter batch memory admission failed")]
    Admission,
    #[error("state-table filter VM execution failed")]
    Execution,
}

/// A compiled state-table `WHERE` predicate narrowed to only the columns the condition references.
#[derive(Debug, Clone)]
pub(crate) struct CompiledStateTableFilter {
    predicate: CompiledPredicate,
    reads_partition: bool,
    branch_fields: Vec<SchemaField>,
    state_columns: Vec<usize>,
    /// The positions among the key's fields of those the condition reads.
    key_columns: Vec<usize>,
    /// True when the condition reads no `state.*` or key column and uses no volatile
    /// function, so one evaluation per branch decides every row of that branch.
    branch_only_invariant: bool,
}

/// The projected columns of one chunk a compiled condition reads, by scope, each in the order
/// the filter lists the columns it reads: [`CompiledStateTableFilter::state_columns`] and
/// [`CompiledStateTableFilter::key_columns`].
pub(crate) struct ChunkColumns {
    pub(crate) branch: Vec<TypedArray>,
    pub(crate) state: Vec<TypedArray>,
    pub(crate) key: Vec<TypedArray>,
}

impl CompiledStateTableFilter {
    /// Validates `where_clause` against the complete table schema without building a runtime
    /// injector (used by the control plane before planning or contacting any owner).
    pub(crate) fn validate(
        where_clause: &Expression,
        scopes: StateTableScopes<'_>,
        udf_signatures: UdfSignatures,
    ) -> Result<(), StateTableWhereError> {
        let lowered = match lower_expression(
            where_clause,
            SemanticScopePolicy::state_table(scopes.parametrized),
        ) {
            Ok(lowered) => lowered,
            Err(error) => {
                return Err(StateTableWhereError::InvalidCondition {
                    detail: error.current_context().kind.to_string(),
                });
            }
        };
        check_referenced_columns(&lowered.inner, scopes)?;
        let bindings = full_bindings(scopes);
        let options = PredicateCompileOptions {
            udf_signatures,
            ..PredicateCompileOptions::default()
        };
        match compile_predicate_with_options_for_bindings(&lowered, bindings, options) {
            Ok(_) => Ok(()),
            Err(error) => Err(map_compile_error(error.current_context())),
        }
    }

    /// Compiles `where_clause` for owner-side execution, projecting only the columns referenced
    /// by the expression so unreferenced payload columns are never copied or charged for filtering.
    pub(crate) fn compile(
        where_clause: &Expression,
        scopes: StateTableScopes<'_>,
        udfs: Option<&UdfExecutor>,
    ) -> error_stack::Result<Self, StateTableFilterError> {
        let lowered = lower_expression(
            where_clause,
            SemanticScopePolicy::state_table(scopes.parametrized),
        )
        .change_context(StateTableFilterError::Compile)?;
        let mut refs = ReferencedColumns::default();
        collect_referenced_columns(&lowered.inner, &mut refs);

        let mut projected_branch_fields = Vec::new();
        for field in scopes.branch {
            if refs.branch.contains(field.name.as_str()) {
                projected_branch_fields.push(field.clone());
            }
        }
        let mut state_columns = Vec::new();
        let mut projected_state_fields = Vec::new();
        for (index, field) in scopes.state.iter().enumerate() {
            if refs.state.contains(field.name.as_str()) {
                state_columns.push(index);
                projected_state_fields.push(field.clone());
            }
        }
        let mut key_columns = Vec::new();
        let mut projected_key_fields = Vec::new();
        if let Some(key) = scopes.key {
            let read = refs.key(key.scope);
            for (index, field) in key.fields.iter().enumerate() {
                if read.contains(field.name.as_str()) {
                    key_columns.push(index);
                    projected_key_fields.push(field.clone());
                }
            }
        }

        let mut bindings = Vec::new();
        if refs.partition {
            bindings.push(CompileBinding::readonly(
                "partition",
                StdArc::new(ArrowSchema::new(vec![ArrowField::new(
                    "partition",
                    ArrowDataType::UInt32,
                    false,
                )])),
            ));
        }
        if !projected_branch_fields.is_empty() {
            let (schema, sensitivity) = arrow_schema_and_sensitivity(&projected_branch_fields);
            bindings.push(CompileBinding::readonly("branch", schema).with_sensitivity(sensitivity));
        }
        if !projected_state_fields.is_empty()
            || (bindings.is_empty() && projected_key_fields.is_empty())
        {
            let (schema, sensitivity) = arrow_schema_and_sensitivity(&projected_state_fields);
            bindings.push(CompileBinding::readonly("state", schema).with_sensitivity(sensitivity));
        }
        if let Some(key) = scopes.key
            && !projected_key_fields.is_empty()
        {
            let (schema, sensitivity) = arrow_schema_and_sensitivity(&projected_key_fields);
            bindings.push(
                CompileBinding::readonly(key.scope.name(), schema).with_sensitivity(sensitivity),
            );
        }

        let mut options = PredicateCompileOptions::default();
        if let Some(udfs) = udfs {
            options.udf_signatures = udfs.signatures().clone();
            options.injector = Some(nervix_primitives::sync::Arc::new(Box::new(udfs.clone())));
        }

        let predicate = compile_predicate_with_options_for_bindings(&lowered, bindings, options)
            .change_context(StateTableFilterError::Compile)?;

        let immutable = expr_semantics(&lowered)
            .is_some_and(|semantics| semantics.volatility == Volatility::Immutable)
            && !contains_volatile_udf(&lowered.inner, udfs);
        let branch_only_invariant = state_columns.is_empty() && key_columns.is_empty() && immutable;

        Ok(Self {
            predicate,
            reads_partition: refs.partition,
            branch_fields: projected_branch_fields,
            state_columns,
            key_columns,
            branch_only_invariant,
        })
    }

    pub(crate) fn state_columns(&self) -> &[usize] {
        &self.state_columns
    }

    /// The positions among the key's fields of those the condition reads.
    pub(crate) fn key_columns(&self) -> &[usize] {
        &self.key_columns
    }

    pub(crate) fn is_branch_only_invariant(&self) -> bool {
        self.branch_only_invariant
    }

    /// Builds constant 1-value-repeated columns for each referenced `branch.<field>` of one branch.
    pub(crate) fn project_single_branch_columns(
        &self,
        branch: Option<&BranchKey>,
        row_count: usize,
    ) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError> {
        let mut columns = Vec::with_capacity(self.branch_fields.len());
        for field in &self.branch_fields {
            let arrow_field = field.arrow_field();
            let value = branch.and_then(|key| key.field_value(field.name.as_str()));
            let column = runtime_values_input_column(
                std::iter::repeat_n(value, row_count),
                row_count,
                &arrow_field,
            )
            .change_context(StateTableFilterError::Projection)?;
            columns.push(column);
        }
        Ok(columns)
    }

    /// Builds columns for each referenced `branch.<field>` across a chunk of mixed branches.
    pub(crate) fn project_mixed_branch_columns<'a, I>(
        &self,
        branches: I,
        row_count: usize,
    ) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError>
    where
        I: IntoIterator<Item = Option<&'a BranchKey>> + Clone,
    {
        project_branch_columns(&self.branch_fields, branches, row_count)
    }

    /// Projects the `state.` columns this condition reads from rows of a deduplicator's `keys`
    /// table, whose key has the declared `fields`.
    pub(in crate::runtime) fn project_deduplicator_keys<'a>(
        &self,
        fields: &[FieldRef],
        keys: impl Iterator<Item = &'a PublishedDeduplicatorKey> + Clone,
        row_count: usize,
    ) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError> {
        let mut columns = Vec::with_capacity(self.state_columns.len());
        for &column in &self.state_columns {
            let keys = keys.clone();
            columns.push(deduplicator_key_column(fields, column, keys, row_count)?);
        }
        Ok(columns)
    }

    /// Projects the `state.` columns this condition reads from rows of a materialized relay's
    /// `record` table, whose record has `payload_columns` fields.
    pub(in crate::runtime) fn project_materialized_rows(
        &self,
        payload_columns: usize,
        rows: &[&RuntimeRow],
    ) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError> {
        project_record_columns(&self.state_columns, payload_columns, rows)
    }

    /// Evaluates the condition over one projected chunk of `row_count` rows, waiting for the bulk
    /// memory the chunk takes, and tells the rows it holds for from those it failed on.
    pub(in crate::runtime) async fn judge_chunk(
        &self,
        executor: &Executor,
        partition: u32,
        columns: ChunkColumns,
        row_count: usize,
        now: Timestamp,
    ) -> error_stack::Result<JudgedChunk, StateTableFilterError> {
        let chunk = self.chunk(partition, columns, row_count)?;
        let charge = executor
            .reserve(MemoryClass::Commands, chunk.bytes())
            .await
            .change_context(StateTableFilterError::Admission)?;
        let judged = chunk.judge(executor, charge, now).await?;
        nervix_execution::yield_unit().await;
        Ok(judged)
    }

    /// The projected columns of `row_count` rows of one unit, ready for the condition. Nothing is
    /// charged or evaluated yet.
    pub(in crate::runtime) fn chunk(
        &self,
        partition: u32,
        columns: ChunkColumns,
        row_count: usize,
    ) -> error_stack::Result<FilterChunk<'_>, StateTableFilterError> {
        let ChunkColumns { branch, state, key } = columns;
        let mut columns = Vec::with_capacity(
            usize::from(self.reads_partition) + branch.len() + state.len() + key.len(),
        );
        if self.reads_partition {
            columns.push(TypedArray::UInt32(UInt32Array::from_value(
                partition, row_count,
            )));
        }
        columns.extend(branch);
        columns.extend(state);
        columns.extend(key);
        let batch = TypedBatch::try_new_with_row_count(
            self.predicate.input_schema().clone(),
            columns,
            row_count,
        )
        .change_context(StateTableFilterError::Projection)?;
        Ok(FilterChunk {
            predicate: &self.predicate,
            batch,
        })
    }
}

/// Some rows of a state table, projected to the columns a condition reads.
pub(in crate::runtime) struct FilterChunk<'a> {
    predicate: &'a CompiledPredicate,
    batch: TypedBatch,
}

impl FilterChunk<'_> {
    /// The memory the condition is evaluated within.
    pub(in crate::runtime) fn bytes(&self) -> u64 {
        self.batch.payload_bytes().unwrap_or(0).max(1)
    }

    /// Evaluates the condition while `charge` holds the chunk's bytes.
    pub(in crate::runtime) async fn judge(
        self,
        executor: &Executor,
        charge: Reservation,
        now: Timestamp,
    ) -> error_stack::Result<JudgedChunk, StateTableFilterError> {
        let context = ExecutionContext::new(now);
        let result =
            execute_vm_predicate_in_context(executor, self.predicate, &self.batch, &context)
                .await
                .change_context(StateTableFilterError::Execution)?;
        drop(self);
        drop(charge);
        Ok(JudgedChunk { result })
    }
}

/// What a condition said about the rows of one chunk.
///
/// The VM keeps a row its predicate failed on among the rows it selects, and numbers the failures
/// by the order of that selection. A statement that took the selection for the matching rows would
/// therefore show, or change, rows its condition never held for, so this type alone reads it.
pub(in crate::runtime) struct JudgedChunk {
    result: PredicateExecutionResult,
}

impl JudgedChunk {
    /// The rows the condition holds for, by their index in the chunk. A row it is null for, or
    /// fails on, is none of them.
    pub(in crate::runtime) fn matched(&self) -> impl Iterator<Item = usize> + '_ {
        self.kept(false)
    }

    /// The rows the condition could not be evaluated on, by their index in the chunk.
    pub(in crate::runtime) fn failed(&self) -> impl Iterator<Item = usize> + '_ {
        self.kept(true)
    }

    /// [`Self::matched`] as a selection. The VM's own serves when the condition failed on no row.
    pub(in crate::runtime) fn into_matched(self) -> RowSelection {
        if self.result.errors().is_error_free() {
            return self.result.selected_rows().clone();
        }
        RowSelection::Selected(self.matched().collect())
    }

    fn kept(&self, failed: bool) -> impl Iterator<Item = usize> + '_ {
        let errors = self.result.errors();
        self.result
            .selected_rows()
            .iter()
            .enumerate()
            .filter(move |(position, _)| errors.row(*position).is_empty() != failed)
            .map(|(_, row)| row)
    }
}

/// Column `index` of a deduplicator's `keys` table over `row_count` `rows`: the key's declared
/// `fields`, in key order, then `seen_at`.
pub(in crate::runtime) fn deduplicator_key_column<'a>(
    fields: &[FieldRef],
    index: usize,
    rows: impl Iterator<Item = &'a PublishedDeduplicatorKey> + Clone,
    row_count: usize,
) -> error_stack::Result<TypedArray, StateTableFilterError> {
    let array = match fields.get(index) {
        Some(field) => named_key_column(
            field.data_type(),
            rows.map(|row| &row.key.parts()[index]),
            row_count,
        )
        .change_context(StateTableFilterError::Projection)?,
        None if index == fields.len() => timestamp_column(rows.map(|row| row.seen_at)),
        None => return Err(Report::new(StateTableFilterError::Projection)),
    };
    typed_array_from_arrow(array)
}

/// Column `index` of a materialized relay's `record` table over `rows`: the record's
/// `payload_columns` fields, then the low and the high watermark of its ingestion.
pub(in crate::runtime) fn materialized_record_column(
    payload_columns: usize,
    index: usize,
    rows: &[&RuntimeRow],
) -> error_stack::Result<TypedArray, StateTableFilterError> {
    let watermarks = rows.iter().map(|row| row.metadata());
    match index.checked_sub(payload_columns) {
        None => project_runtime_rows_column(rows, index),
        Some(0) => typed_array_from_arrow(timestamp_column(
            watermarks.map(|metadata| metadata.ingested_at_low_watermark()),
        )),
        Some(1) => typed_array_from_arrow(timestamp_column(
            watermarks.map(|metadata| metadata.ingested_at_high_watermark()),
        )),
        Some(_) => Err(Report::new(StateTableFilterError::Projection)),
    }
}

/// Builds the `branch.` column of each of `fields` over `row_count` rows, one for each of
/// `branches`, the branches the rows belong to.
pub(super) fn project_branch_columns<'a, I>(
    fields: &[SchemaField],
    branches: I,
    row_count: usize,
) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError>
where
    I: IntoIterator<Item = Option<&'a BranchKey>> + Clone,
{
    let mut columns = Vec::with_capacity(fields.len());
    for field in fields {
        let arrow_field = field.arrow_field();
        let column = runtime_values_input_column(
            branches
                .clone()
                .into_iter()
                .map(|branch| branch.and_then(|key| key.field_value(field.name.as_str()))),
            row_count,
            &arrow_field,
        )
        .change_context(StateTableFilterError::Projection)?;
        columns.push(column);
    }
    Ok(columns)
}

/// Builds the `branch.` column of each of `fields` for `row_count` rows belonging to one `branch`.
pub(in crate::runtime) fn project_single_branch_columns(
    fields: &[SchemaField],
    branch: Option<&BranchKey>,
    row_count: usize,
) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError> {
    let mut columns = Vec::with_capacity(fields.len());
    for field in fields {
        let arrow_field = field.arrow_field();
        let value = branch.and_then(|key| key.field_value(field.name.as_str()));
        let column = runtime_values_input_column(
            std::iter::repeat_n(value, row_count),
            row_count,
            &arrow_field,
        )
        .change_context(StateTableFilterError::Projection)?;
        columns.push(column);
    }
    Ok(columns)
}

/// Projects `columns` of a materialized relay's `record` table from its `rows`: the record's
/// `payload_columns` fields, then the low and the high watermark of its ingestion.
pub(super) fn project_record_columns(
    columns: &[usize],
    payload_columns: usize,
    rows: &[&RuntimeRow],
) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError> {
    let mut projected = Vec::with_capacity(columns.len());
    for &column in columns {
        projected.push(materialized_record_column(payload_columns, column, rows)?);
    }
    Ok(projected)
}

/// Projects column `column_index` from a slice of `RuntimeRow`s without decoding any row value:
/// - contiguous rows in one Arrow batch slice in zero-copy `O(1)`;
/// - rows spanning multiple batches or non-contiguous indices interleave directly in Arrow.
pub(crate) fn project_runtime_rows_column(
    rows: &[&RuntimeRow],
    column_index: usize,
) -> error_stack::Result<TypedArray, StateTableFilterError> {
    let array = project_runtime_rows_array(rows, column_index)?;
    TypedArray::try_from_array_ref(array).change_context(StateTableFilterError::Projection)
}

/// Projects column `column_index` from `rows` as an Arrow `ArrayRef` by slicing or interleaving
/// the existing published Arrow columns directly.
pub(crate) fn project_runtime_rows_array(
    rows: &[&RuntimeRow],
    column_index: usize,
) -> error_stack::Result<ArrayRef, StateTableFilterError> {
    let first = rows
        .first()
        .ok_or_else(|| Report::new(StateTableFilterError::Projection))?;
    let first_batch = first.batch();
    let first_ptr = nervix_primitives::sync::Arc::as_ptr(first_batch).addr();
    let first_row = first.row_index();

    let contiguous = rows.iter().enumerate().all(|(offset, row)| {
        nervix_primitives::sync::Arc::as_ptr(row.batch()).addr() == first_ptr
            && first_row.checked_add(offset) == Some(row.row_index())
    });
    if contiguous {
        let column = first_batch
            .batch()
            .columns()
            .get(column_index)
            .ok_or_else(|| Report::new(StateTableFilterError::Projection))?;
        return Ok(column.slice(first_row, rows.len()));
    }

    let mut batch_slots: ahash::HashMap<usize, usize> = ahash::HashMap::default();
    let mut owned_columns: Vec<ArrayRef> = Vec::new();
    let mut indices = Vec::with_capacity(rows.len());
    for row in rows {
        let ptr = nervix_primitives::sync::Arc::as_ptr(row.batch()).addr();
        let slot = if let Some(&slot) = batch_slots.get(&ptr) {
            slot
        } else {
            let column = row
                .batch()
                .batch()
                .columns()
                .get(column_index)
                .ok_or_else(|| Report::new(StateTableFilterError::Projection))?;
            let slot = owned_columns.len();
            owned_columns.push(column.clone());
            batch_slots.insert(ptr, slot);
            slot
        };
        indices.push((slot, row.row_index()));
    }
    let refs: Vec<&dyn Array> = owned_columns.iter().map(StdArc::as_ref).collect();
    arrow_select::interleave::interleave(&refs, &indices)
        .change_context(StateTableFilterError::Projection)
}

/// Converts an Arrow `ArrayRef` into a VM `TypedArray`.
pub(crate) fn typed_array_from_arrow(
    array: ArrayRef,
) -> error_stack::Result<TypedArray, StateTableFilterError> {
    TypedArray::try_from_array_ref(array).change_context(StateTableFilterError::Projection)
}

/// The columns the expressions over a state table read, by the scope that names them.
#[derive(Default)]
pub(super) struct ReferencedColumns {
    partition: bool,
    pub(super) branch: ahash::HashSet<String>,
    pub(super) state: ahash::HashSet<String>,
    ordering_key: ahash::HashSet<String>,
    correlation_key: ahash::HashSet<String>,
}

impl ReferencedColumns {
    /// The fields the condition reads through `scope`.
    fn key(&self, scope: StateTableKeyScope) -> &ahash::HashSet<String> {
        match scope {
            StateTableKeyScope::Ordering => &self.ordering_key,
            StateTableKeyScope::Correlation => &self.correlation_key,
        }
    }
}

pub(super) fn collect_referenced_columns(expr: &Expr, out: &mut ReferencedColumns) {
    match expr {
        Expr::FieldRef(field) => match field.relay.as_str() {
            "partition" => out.partition = true,
            "branch" => {
                out.branch.insert(field.field.clone());
            }
            "state" => {
                out.state.insert(field.field.clone());
            }
            ORDERING_KEY_SCOPE => {
                out.ordering_key.insert(field.field.clone());
            }
            CORRELATION_KEY_SCOPE => {
                out.correlation_key.insert(field.field.clone());
            }
            _ => {}
        },
        Expr::Literal(_) | Expr::InternalFieldRef(_) => {}
        Expr::Unary { expr, .. } | Expr::Cast { expr, .. } => {
            collect_referenced_columns(&expr.inner, out);
        }
        Expr::Binary { left, right, .. } => {
            collect_referenced_columns(&left.inner, out);
            collect_referenced_columns(&right.inner, out);
        }
        Expr::Call { args, .. } => {
            for arg in args {
                collect_referenced_columns(&arg.inner, out);
            }
        }
        Expr::Case {
            operand,
            branches,
            else_result,
        } => {
            if let Some(operand) = operand {
                collect_referenced_columns(&operand.inner, out);
            }
            for branch in branches {
                collect_referenced_columns(&branch.when.inner, out);
                collect_referenced_columns(&branch.result.inner, out);
            }
            if let Some(else_result) = else_result {
                collect_referenced_columns(&else_result.inner, out);
            }
        }
        Expr::Membership { operand, set } => {
            collect_referenced_columns(&operand.inner, out);
            for element in set {
                collect_referenced_columns(&element.inner, out);
            }
        }
        Expr::Between { operand, low, high } => {
            collect_referenced_columns(&operand.inner, out);
            collect_referenced_columns(&low.inner, out);
            collect_referenced_columns(&high.inner, out);
        }
        Expr::Json { document, .. } => collect_referenced_columns(&document.inner, out),
    }
}

fn check_referenced_field(
    scope: &str,
    column: &str,
    scopes: StateTableScopes<'_>,
) -> Result<(), StateTableWhereError> {
    match scope {
        "partition" => {
            if !scopes.parametrized {
                return Err(StateTableWhereError::InvalidCondition {
                    detail: "partition is unavailable on an unparametrized node".to_string(),
                });
            }
            Ok(())
        }
        "branch" => {
            if !scopes.parametrized {
                return Err(StateTableWhereError::InvalidCondition {
                    detail: "branch is unavailable on an unparametrized node".to_string(),
                });
            }
            declared_column("branch", column, scopes.branch)
        }
        "state" => declared_column("state", column, scopes.state),
        ORDERING_KEY_SCOPE => declared_column(
            ORDERING_KEY_SCOPE,
            column,
            scopes.key_fields(StateTableKeyScope::Ordering),
        ),
        CORRELATION_KEY_SCOPE => declared_column(
            CORRELATION_KEY_SCOPE,
            column,
            scopes.key_fields(StateTableKeyScope::Correlation),
        ),
        other => Err(StateTableWhereError::InvalidCondition {
            detail: format!("unavailable scope '{other}' in state table condition"),
        }),
    }
}

/// Whether `fields`, the columns of `scope`, declare `column`. It scans the declared columns of
/// one table once for each column a statement's condition names, while the statement is checked,
/// never for a row.
fn declared_column(
    scope: &'static str,
    column: &str,
    fields: &[SchemaField],
) -> Result<(), StateTableWhereError> {
    if fields
        .iter()
        .any(|declared| declared.name.as_str() == column)
    {
        return Ok(());
    }
    Err(StateTableWhereError::UnknownColumn {
        scope,
        column: column.to_string(),
    })
}

fn check_referenced_columns(
    expr: &Expr,
    scopes: StateTableScopes<'_>,
) -> Result<(), StateTableWhereError> {
    match expr {
        Expr::FieldRef(field) => {
            check_referenced_field(field.relay.as_str(), field.field.as_str(), scopes)
        }
        Expr::Literal(_) | Expr::InternalFieldRef(_) => Ok(()),
        Expr::Unary { expr, .. } | Expr::Cast { expr, .. } => {
            check_referenced_columns(&expr.inner, scopes)
        }
        Expr::Binary { left, right, .. } => {
            check_referenced_columns(&left.inner, scopes)?;
            check_referenced_columns(&right.inner, scopes)
        }
        Expr::Call { args, .. } => {
            for arg in args {
                check_referenced_columns(&arg.inner, scopes)?;
            }
            Ok(())
        }
        Expr::Case {
            operand,
            branches,
            else_result,
        } => {
            if let Some(operand) = operand {
                check_referenced_columns(&operand.inner, scopes)?;
            }
            for branch in branches {
                check_referenced_columns(&branch.when.inner, scopes)?;
                check_referenced_columns(&branch.result.inner, scopes)?;
            }
            if let Some(else_result) = else_result {
                check_referenced_columns(&else_result.inner, scopes)?;
            }
            Ok(())
        }
        Expr::Membership { operand, set } => {
            check_referenced_columns(&operand.inner, scopes)?;
            for element in set {
                check_referenced_columns(&element.inner, scopes)?;
            }
            Ok(())
        }
        Expr::Between { operand, low, high } => {
            check_referenced_columns(&operand.inner, scopes)?;
            check_referenced_columns(&low.inner, scopes)?;
            check_referenced_columns(&high.inner, scopes)
        }
        Expr::Json { document, .. } => check_referenced_columns(&document.inner, scopes),
    }
}

fn full_bindings(scopes: StateTableScopes<'_>) -> Vec<CompileBinding> {
    let mut bindings = Vec::new();
    if scopes.parametrized {
        bindings.push(CompileBinding::readonly(
            "partition",
            StdArc::new(ArrowSchema::new(vec![ArrowField::new(
                "partition",
                ArrowDataType::UInt32,
                false,
            )])),
        ));
        let (branch_schema, branch_sensitivity) = arrow_schema_and_sensitivity(scopes.branch);
        bindings.push(
            CompileBinding::readonly("branch", branch_schema).with_sensitivity(branch_sensitivity),
        );
    }
    let (state_schema, state_sensitivity) = arrow_schema_and_sensitivity(scopes.state);
    bindings
        .push(CompileBinding::readonly("state", state_schema).with_sensitivity(state_sensitivity));
    if let Some(key) = scopes.key
        && !key.fields.is_empty()
    {
        let (key_schema, key_sensitivity) = arrow_schema_and_sensitivity(key.fields);
        bindings.push(
            CompileBinding::readonly(key.scope.name(), key_schema)
                .with_sensitivity(key_sensitivity),
        );
    }
    bindings
}

pub(super) fn arrow_schema_and_sensitivity(
    fields: &[SchemaField],
) -> (StdArc<ArrowSchema>, SchemaSensitivity) {
    let schema = StdArc::new(SchemaField::arrow_schema(fields));
    let sensitivity = SchemaSensitivity::from_sensitive_fields(
        fields
            .iter()
            .filter(|field| field.sensitive)
            .map(|field| field.name.as_str()),
    );
    (schema, sensitivity)
}

fn contains_volatile_udf(expr: &Expr, udfs: Option<&UdfExecutor>) -> bool {
    match expr {
        Expr::Call { function, args } => {
            let self_volatile = match function {
                nervix_vm::program::FunctionName::Udf(name) => udfs
                    .and_then(|executor| executor.signatures().get(name))
                    .is_none_or(|signature| signature.volatile),
                _ => false,
            };
            self_volatile
                || args
                    .iter()
                    .any(|arg| contains_volatile_udf(&arg.inner, udfs))
        }
        Expr::Unary { expr, .. } | Expr::Cast { expr, .. } => {
            contains_volatile_udf(&expr.inner, udfs)
        }
        Expr::Binary { left, right, .. } => {
            contains_volatile_udf(&left.inner, udfs) || contains_volatile_udf(&right.inner, udfs)
        }
        Expr::Case {
            operand,
            branches,
            else_result,
        } => {
            operand
                .as_ref()
                .is_some_and(|op| contains_volatile_udf(&op.inner, udfs))
                || branches.iter().any(|branch| {
                    contains_volatile_udf(&branch.when.inner, udfs)
                        || contains_volatile_udf(&branch.result.inner, udfs)
                })
                || else_result
                    .as_ref()
                    .is_some_and(|el| contains_volatile_udf(&el.inner, udfs))
        }
        Expr::Membership { operand, set } => {
            contains_volatile_udf(&operand.inner, udfs)
                || set
                    .iter()
                    .any(|elem| contains_volatile_udf(&elem.inner, udfs))
        }
        Expr::Between { operand, low, high } => {
            contains_volatile_udf(&operand.inner, udfs)
                || contains_volatile_udf(&low.inner, udfs)
                || contains_volatile_udf(&high.inner, udfs)
        }
        Expr::Json { document, .. } => contains_volatile_udf(&document.inner, udfs),
        Expr::Literal(_) | Expr::FieldRef(_) | Expr::InternalFieldRef(_) => false,
    }
}

fn map_compile_error(error: &CompileError) -> StateTableWhereError {
    match error.code {
        CompileErrorCode::UnknownIdentifier => StateTableWhereError::InvalidCondition {
            detail: error.message.clone(),
        },
        _ => StateTableWhereError::InvalidCondition {
            detail: error.message.clone(),
        },
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_execution::Executor;
    use nervix_models::{
        BinaryOperator, FieldName, FieldReference, FieldScope, Literal, ParseAsType, SchemaField,
        Timestamp, UnaryOperator,
    };
    use nervix_primitives::sync::Arc;

    use super::*;
    use crate::runtime_schema::{RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeValue};

    fn field(name: &str, ty: ParseAsType, sensitive: bool) -> SchemaField {
        SchemaField {
            name: FieldName::parse(name).assured("valid fixture field name"),
            ty,
            optional: false,
            sensitive,
        }
    }

    /// A table's scopes without an ordering key.
    fn scopes<'a>(
        parametrized: bool,
        branch: &'a [SchemaField],
        state: &'a [SchemaField],
    ) -> StateTableScopes<'a> {
        StateTableScopes {
            parametrized,
            branch,
            state,
            key: None,
        }
    }

    /// The rows of a chunk `filter` holds for.
    async fn matching_rows(
        filter: &CompiledStateTableFilter,
        partition: u32,
        columns: ChunkColumns,
        rows: usize,
    ) -> Vec<usize> {
        let executor = Executor::default();
        let now = Timestamp::from_unix_nanos(1);
        let judged = filter
            .judge_chunk(&executor, partition, columns, rows, now)
            .await
            .assured("the fixture's bulk class has room for a few rows");
        judged.matched().collect()
    }

    fn bare(name: &str) -> Expression {
        Expression::Field(FieldReference::bare(
            FieldName::parse(name).assured("valid field name"),
        ))
    }

    fn scoped(scope: FieldScope, name: &str) -> Expression {
        Expression::Field(FieldReference::scoped(
            scope,
            FieldName::parse(name).assured("valid field name"),
        ))
    }

    fn int(value: i64) -> Expression {
        if value < 0 {
            Expression::Unary {
                operator: UnaryOperator::Negate,
                expression: Box::new(Expression::Literal(Literal::I64(-value))),
            }
        } else {
            Expression::Literal(Literal::I64(value))
        }
    }

    fn text(value: &str) -> Expression {
        Expression::Literal(Literal::String(value.to_string()))
    }

    fn bin(operator: BinaryOperator, left: Expression, right: Expression) -> Expression {
        Expression::Binary {
            operator,
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    fn eq(left: Expression, right: Expression) -> Expression {
        bin(BinaryOperator::Equal, left, right)
    }

    fn and_all(exprs: impl IntoIterator<Item = Expression>) -> Expression {
        exprs
            .into_iter()
            .reduce(|left, right| bin(BinaryOperator::And, left, right))
            .assured("at least one conjunct")
    }

    #[test]
    fn validate_checks_three_scopes_unparametrized_refusal_unknown_columns_and_numeric_literals() {
        let branch_fields = vec![
            field("tenant", ParseAsType::String, false),
            field("secret_key", ParseAsType::String, true),
        ];
        let state_fields = vec![
            field("count", ParseAsType::U8, false),
            field("value", ParseAsType::I64, false),
            field("secret_val", ParseAsType::String, true),
        ];

        // Three scopes together, including U32 partition and U8 state column via literal inference.
        let valid_all = and_all([
            eq(bare("partition"), int(3)),
            eq(scoped(FieldScope::Branch, "tenant"), text("acme")),
            eq(scoped(FieldScope::Branch, "secret_key"), text("k")),
            eq(scoped(FieldScope::State, "count"), int(42)),
            bin(
                BinaryOperator::GreaterThan,
                scoped(FieldScope::State, "value"),
                int(-10),
            ),
            eq(scoped(FieldScope::State, "secret_val"), text("v")),
        ]);
        assert!(
            CompiledStateTableFilter::validate(
                &valid_all,
                scopes(true, &branch_fields, &state_fields),
                UdfSignatures::default(),
            )
            .is_ok()
        );

        // Out-of-range integer literals for U32 partition or U8 column are refused at compile time.
        assert!(matches!(
            CompiledStateTableFilter::validate(
                &eq(bare("partition"), int(-1)),
                scopes(true, &branch_fields, &state_fields),
                UdfSignatures::default(),
            ),
            Err(StateTableWhereError::InvalidCondition { .. })
        ));
        assert!(matches!(
            CompiledStateTableFilter::validate(
                &eq(scoped(FieldScope::State, "count"), int(300)),
                scopes(true, &branch_fields, &state_fields),
                UdfSignatures::default(),
            ),
            Err(StateTableWhereError::InvalidCondition { .. })
        ));

        // Unknown branch or state columns report UnknownColumn with exact scope and name.
        assert_eq!(
            CompiledStateTableFilter::validate(
                &eq(scoped(FieldScope::Branch, "missing"), text("x")),
                scopes(true, &branch_fields, &state_fields),
                UdfSignatures::default(),
            ),
            Err(StateTableWhereError::UnknownColumn {
                scope: "branch",
                column: "missing".to_string(),
            })
        );
        assert_eq!(
            CompiledStateTableFilter::validate(
                &eq(scoped(FieldScope::State, "missing"), int(1)),
                scopes(true, &branch_fields, &state_fields),
                UdfSignatures::default(),
            ),
            Err(StateTableWhereError::UnknownColumn {
                scope: "state",
                column: "missing".to_string(),
            })
        );

        // Unparametrized tables allow state.* and refuse partition and branch.*.
        assert!(
            CompiledStateTableFilter::validate(
                &eq(scoped(FieldScope::State, "value"), int(5)),
                scopes(false, &[], &state_fields),
                UdfSignatures::default(),
            )
            .is_ok()
        );
        assert!(matches!(
            CompiledStateTableFilter::validate(
                &eq(bare("partition"), int(0)),
                scopes(false, &[], &state_fields),
                UdfSignatures::default(),
            ),
            Err(StateTableWhereError::InvalidCondition { .. })
        ));
        assert!(matches!(
            CompiledStateTableFilter::validate(
                &eq(scoped(FieldScope::Branch, "tenant"), text("acme")),
                scopes(false, &[], &state_fields),
                UdfSignatures::default(),
            ),
            Err(StateTableWhereError::InvalidCondition { .. })
        ));

        // Non-boolean predicates are refused.
        assert!(matches!(
            CompiledStateTableFilter::validate(
                &bin(
                    BinaryOperator::Add,
                    scoped(FieldScope::State, "value"),
                    int(1),
                ),
                scopes(true, &branch_fields, &state_fields),
                UdfSignatures::default(),
            ),
            Err(StateTableWhereError::InvalidCondition { .. })
        ));
    }

    #[test]
    fn compile_projects_only_referenced_columns_and_evaluates_zero_copy_and_interleaved_rows() {
        let branch_fields = vec![
            field("tenant", ParseAsType::String, false),
            field("unused_branch", ParseAsType::I64, false),
        ];
        let state_fields = vec![
            field("value", ParseAsType::I64, false),
            field("payload", ParseAsType::String, false),
        ];

        let branch_only_expr = and_all([
            eq(bare("partition"), int(2)),
            eq(scoped(FieldScope::Branch, "tenant"), text("beta")),
        ]);
        let branch_only = CompiledStateTableFilter::compile(
            &branch_only_expr,
            scopes(true, &branch_fields, &state_fields),
            None,
        )
        .assured("branch-only predicate compiles");
        assert!(branch_only.reads_partition);
        assert_eq!(branch_only.branch_fields.len(), 1);
        assert_eq!(branch_only.branch_fields[0].name.as_str(), "tenant");
        assert!(branch_only.state_columns().is_empty());
        assert!(branch_only.is_branch_only_invariant());

        let combined_expr = and_all([
            eq(bare("partition"), int(2)),
            eq(scoped(FieldScope::Branch, "tenant"), text("beta")),
            bin(
                BinaryOperator::GreaterThanOrEqual,
                scoped(FieldScope::State, "value"),
                int(20),
            ),
        ]);
        let combined = CompiledStateTableFilter::compile(
            &combined_expr,
            scopes(true, &branch_fields, &state_fields),
            None,
        )
        .assured("combined predicate compiles");
        assert!(combined.reads_partition);
        assert_eq!(combined.branch_fields.len(), 1);
        assert_eq!(combined.branch_fields[0].name.as_str(), "tenant");
        assert_eq!(combined.state_columns(), &[0]);
        assert!(!combined.is_branch_only_invariant());

        let arrow_schema = StdArc::new(SchemaField::arrow_schema(&state_fields));
        let batch_a = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                StdArc::new(Int64Array::from(vec![10, 20, 30])),
                StdArc::new(StringArray::from(vec!["p0", "p1", "p2"])),
            ],
        )
        .assured("first batch builds");
        let batch_b = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                StdArc::new(Int64Array::from(vec![40])),
                StdArc::new(StringArray::from(vec!["p3"])),
            ],
        )
        .assured("second batch builds");
        let raw_ptr = batch_a.column(0).to_data().buffers()[0].as_ptr();

        let rt_a = Arc::new(
            RuntimeRecordBatch::from_record_batch(arrow_schema.clone(), batch_a)
                .assured("runtime batch a"),
        );
        let rt_b = Arc::new(
            RuntimeRecordBatch::from_record_batch(arrow_schema, batch_b).assured("runtime batch b"),
        );
        let meta = RuntimeRecordMetadata::from_ingested_at_watermarks(
            Timestamp::from_unix_nanos(1),
            Timestamp::from_unix_nanos(1),
        );
        let r0 = RuntimeRow::new(rt_a.clone(), 0, meta.clone()).assured("row 0");
        let r1 = RuntimeRow::new(rt_a.clone(), 1, meta.clone()).assured("row 1");
        let r2 = RuntimeRow::new(rt_a, 2, meta.clone()).assured("row 2");
        let r3 = RuntimeRow::new(rt_b, 0, meta).assured("row 3");

        // Contiguous slice from one batch is zero-copy: Arrow advances the buffer pointer by
        // `first_row * size_of::<i64>()` inside the same backing allocation.
        let sliced = project_runtime_rows_array(&[&r1, &r2], 0).assured("contiguous slice");
        assert_eq!(
            sliced.to_data().buffers()[0].as_ptr(),
            raw_ptr.wrapping_add(std::mem::size_of::<i64>())
        );
        assert_eq!(sliced.len(), 2);

        // Multi-batch projection interleaves accurately and feeds the VM predicate.
        let alpha = BranchKey::from_fields([
            (
                FieldName::parse("tenant").assured("tenant"),
                RuntimeValue::String("alpha".to_string()),
            ),
            (
                FieldName::parse("unused_branch").assured("unused"),
                RuntimeValue::I64(1),
            ),
        ])
        .assured("alpha key");
        let beta = BranchKey::from_fields([
            (
                FieldName::parse("tenant").assured("tenant"),
                RuntimeValue::String("beta".to_string()),
            ),
            (
                FieldName::parse("unused_branch").assured("unused"),
                RuntimeValue::I64(2),
            ),
        ])
        .assured("beta key");

        let rt = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("test runtime");
        rt.block_on(async {
            for (partition, key, holds) in [(2, &alpha, false), (2, &beta, true), (1, &beta, false)]
            {
                let branch = branch_only
                    .project_single_branch_columns(Some(key), 1)
                    .assured("one branch's columns");
                let columns = ChunkColumns {
                    branch,
                    state: Vec::new(),
                    key: Vec::new(),
                };
                let matched = matching_rows(&branch_only, partition, columns, 1).await;
                assert_eq!(
                    !matched.is_empty(),
                    holds,
                    "{key:?} in partition {partition}"
                );
            }

            let branch_cols = combined
                .project_mixed_branch_columns(
                    [Some(&beta), Some(&alpha), Some(&beta), Some(&beta)],
                    4,
                )
                .assured("mixed branch columns");
            let state_col = project_runtime_rows_column(&[&r0, &r1, &r2, &r3], 0)
                .assured("interleaved state column");
            let columns = ChunkColumns {
                branch: branch_cols,
                state: vec![state_col],
                key: Vec::new(),
            };
            let matched = matching_rows(&combined, 2, columns, 4).await;
            // r0: beta but value=10 (<20); r1: alpha; r2: beta & value=30; r3: beta & value=40.
            assert_eq!(matched, vec![2, 3]);
        });
    }

    /// The VM selects a row its predicate failed on, for a filter that hands the row to an error
    /// arm. A state table has no such arm, so the row is told apart and never taken for a match.
    #[nervix_primitives::test]
    async fn a_row_the_condition_fails_on_or_is_null_for_is_no_match() {
        let divisor = SchemaField {
            optional: true,
            ..field("divisor", ParseAsType::I64, false)
        };
        let filter = CompiledStateTableFilter::compile(
            &bin(
                BinaryOperator::GreaterThan,
                bin(
                    BinaryOperator::Divide,
                    int(100),
                    scoped(FieldScope::State, "divisor"),
                ),
                int(10),
            ),
            scopes(false, &[], &[divisor]),
            None,
        )
        .assured("the condition compiles");
        let executor = Executor::default();
        let now = Timestamp::from_unix_nanos(100);
        let chunk = ChunkColumns {
            branch: Vec::new(),
            state: vec![TypedArray::Int64(Int64Array::from(vec![
                Some(5),
                Some(0),
                Some(50),
                None,
                Some(4),
            ]))],
            key: Vec::new(),
        };

        let judged = filter
            .judge_chunk(&executor, 0, chunk, 5, now)
            .await
            .assured("the chunk is evaluated");
        assert_eq!(judged.matched().collect::<Vec<_>>(), [0, 4]);
        assert_eq!(judged.failed().collect::<Vec<_>>(), [1]);
        assert_eq!(judged.into_matched(), RowSelection::Selected(vec![0, 4]));
    }

    /// A reorderer's `pending` table offers its rows' ordering key as a scope of its own: a
    /// condition reads a key field beside a `state` column of the same name, a table without a key
    /// refuses the scope's column as unknown, and evaluation reads the key's arrays apart from the
    /// row's.
    #[test]
    fn the_ordering_key_scope_reads_key_fields_apart_from_state_columns() {
        let state_fields = vec![field("sequence", ParseAsType::I64, false)];
        let key_fields = vec![field("sequence", ParseAsType::I64, false)];
        let keyed = StateTableScopes {
            parametrized: false,
            branch: &[],
            state: &state_fields,
            key: Some(StateTableKey {
                scope: StateTableKeyScope::Ordering,
                fields: &key_fields,
            }),
        };
        let condition = and_all([
            bin(
                BinaryOperator::LessThan,
                scoped(FieldScope::OrderingKey, "sequence"),
                int(3),
            ),
            bin(
                BinaryOperator::GreaterThan,
                scoped(FieldScope::State, "sequence"),
                int(10),
            ),
        ]);
        assert!(
            CompiledStateTableFilter::validate(&condition, keyed, UdfSignatures::default()).is_ok()
        );
        assert_eq!(
            CompiledStateTableFilter::validate(
                &condition,
                scopes(false, &[], &state_fields),
                UdfSignatures::default(),
            ),
            Err(StateTableWhereError::UnknownColumn {
                scope: ORDERING_KEY_SCOPE,
                column: "sequence".to_string(),
            })
        );
        let filter = CompiledStateTableFilter::compile(&condition, keyed, None)
            .assured("an ordering key condition compiles");
        assert_eq!(filter.state_columns(), &[0]);
        assert_eq!(filter.key_columns(), &[0]);
        assert!(!filter.is_branch_only_invariant());

        let rt = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("test runtime");
        rt.block_on(async {
            // Row 0 holds input 20 under key 1, row 1 input 5 under key 2, row 2 input 30 under
            // key 7: only row 0 reads below 3 in its key and above 10 in its own field.
            let columns = ChunkColumns {
                branch: Vec::new(),
                state: vec![TypedArray::Int64(Int64Array::from(vec![20, 5, 30]))],
                key: vec![TypedArray::Int64(Int64Array::from(vec![1, 2, 7]))],
            };
            assert_eq!(matching_rows(&filter, 0, columns, 3).await, vec![0]);
        });
    }

    /// A correlator's `left` and `right` tables offer the key their records wait under as a scope
    /// of its own: a condition reads a key field beside a `state` column of the same name, and a
    /// table whose rows carry an ordering key refuses the correlation key's column as unknown.
    #[test]
    fn the_correlation_key_scope_reads_key_fields_apart_from_state_columns() {
        let state_fields = vec![field("order_id", ParseAsType::String, false)];
        let key_fields = vec![field("order_id", ParseAsType::String, false)];
        let waiting = StateTableScopes {
            parametrized: false,
            branch: &[],
            state: &state_fields,
            key: Some(StateTableKey {
                scope: StateTableKeyScope::Correlation,
                fields: &key_fields,
            }),
        };
        let condition = bin(
            BinaryOperator::Equal,
            scoped(FieldScope::CorrelationKey, "order_id"),
            scoped(FieldScope::State, "order_id"),
        );
        assert!(
            CompiledStateTableFilter::validate(&condition, waiting, UdfSignatures::default())
                .is_ok()
        );
        let ordered = StateTableScopes {
            key: Some(StateTableKey {
                scope: StateTableKeyScope::Ordering,
                fields: &key_fields,
            }),
            ..waiting
        };
        assert_eq!(
            CompiledStateTableFilter::validate(&condition, ordered, UdfSignatures::default()),
            Err(StateTableWhereError::UnknownColumn {
                scope: CORRELATION_KEY_SCOPE,
                column: "order_id".to_string(),
            })
        );
        let filter = CompiledStateTableFilter::compile(&condition, waiting, None)
            .assured("a correlation key condition compiles");
        assert_eq!(filter.state_columns(), &[0]);
        assert_eq!(filter.key_columns(), &[0]);

        let rt = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("test runtime");
        rt.block_on(async {
            // Only row 1 waits under a key equal to its own order_id.
            let columns = ChunkColumns {
                branch: Vec::new(),
                state: vec![TypedArray::Utf8(arrow_array::StringArray::from(vec![
                    "A-1", "a-2",
                ]))],
                key: vec![TypedArray::Utf8(arrow_array::StringArray::from(vec![
                    "a-1", "a-2",
                ]))],
            };
            assert_eq!(matching_rows(&filter, 0, columns, 2).await, vec![1]);
        });
    }
}
