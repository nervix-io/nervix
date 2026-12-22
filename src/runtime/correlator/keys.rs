//! The keys a correlator's records wait under, and how a side computes them for the records that
//! arrive on it.
//!
//! Layer: data plane.
//! - **Owns.** A record's correlation key value, its equality and hash, the charge of its shared
//!   allocation, the compilation of each side's key program from the typed plan, and computing
//!   every key of an arriving batch at once.
//! - **Depends on.** The typed correlation key plan, the shared named-key projection, Arrow
//!   batches, the node's held-memory line and the bounded executor.
//! - **Must not know.** Plexus parsing, registry validation or how waiting records are indexed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_primitives::sync::blocking::OnceLock;
use nervix_recovery::Discarded as _;

use super::*;
use crate::{
    runtime::{state_memory::slots, vm_compile::compile_named_key_projection},
    std_collection_memory,
};

/// The key one record of a correlator branch was given when it arrived: the key schema's fields in
/// declaration order, as its side computed them. Two keys are equal when every field is: two nulls
/// are equal, and lists are equal element by element in order. Copies share one allocation.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct CorrelationKeyValue(Arc<SharedKey>);

/// The one allocation every copy of a key shares.
#[derive(Debug)]
struct SharedKey {
    parts: Vec<ReorderKeyPart>,
    /// What the allocation is charged with once a record waits under the key. The charge ends with
    /// the allocation, so a copy a publication or an inspection still reads stays counted after the
    /// last record under the key left.
    #[cfg_attr(
        nervix_lint,
        nervix::state(
            installed,
            reason = "the branch that lets the first record wait under the key charges it once"
        )
    )]
    charge: OnceLock<nervix_execution::HeldBytes>,
}

impl PartialEq for CorrelationKeyValue {
    fn eq(&self, other: &Self) -> bool {
        self.0.parts == other.0.parts
    }
}

impl Eq for CorrelationKeyValue {}

impl std::hash::Hash for CorrelationKeyValue {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.parts.hash(state);
    }
}

impl CorrelationKeyValue {
    pub(in crate::runtime) fn new(parts: Vec<ReorderKeyPart>) -> Self {
        Self(Arc::new(SharedKey {
            parts,
            charge: OnceLock::new(),
        }))
    }

    /// The key's fields, in key schema order.
    pub(in crate::runtime) fn parts(&self) -> &[ReorderKeyPart] {
        &self.0.parts
    }

    /// What the key occupies: its shared allocation and every part it owns on the heap.
    pub(in crate::runtime) fn state_allocation_bytes(&self) -> u64 {
        let header = std_collection_memory::shared_allocation_bytes::<SharedKey>()
            .assured("a shared key header fits in memory");
        let parts = self
            .0
            .parts
            .iter()
            .map(ReorderKeyPart::private_heap_bytes)
            .try_fold(
                slots::<ReorderKeyPart>(self.0.parts.capacity()),
                u64::checked_add,
            )
            .assured("the key owns only addressable allocations");
        slots::<u8>(header)
            .checked_add(parts)
            .assured("the shared allocation and parts reside in addressable memory")
    }

    /// Charges the key's allocation to `line` until its last copy is dropped, unless it is charged
    /// already, as the key of a published record is when a replacement task waits on it again.
    pub(super) fn charge(&self, line: &nervix_execution::HeldLine) {
        if self.0.charge.get().is_some() {
            return;
        }
        self.0
            .charge
            .set(line.hold(self.state_allocation_bytes()))
            .discarded("a copy charged in between already counts the one allocation");
    }
}

/// The keys of an arriving batch's records, in row order: each record's key, or `None` for a
/// record whose key could not be computed, which `failed` lists with the error its row raised.
pub(in crate::runtime) struct ArrivingKeys {
    pub(in crate::runtime) keys: Vec<Option<CorrelationKeyValue>>,
    pub(in crate::runtime) failed: Vec<crate::runtime::relay_processor_node::FailedKeyRow>,
}

/// Compiles the key program of each side of a correlator from its typed plan, against the schema
/// of that side's first relay.
pub(in crate::runtime) fn compile_correlator_key_programs(
    processor: &ModelName,
    key: &crate::registry::CorrelationKeyPlan,
    left_schema: &CompiledSchema,
    right_schema: &CompiledSchema,
    udfs: Option<&UdfExecutor>,
    vm_settings: nervix_vm::VmSettings,
) -> error_stack::Result<CompiledCorrelatorKeyPrograms, ProcessorCompileError> {
    let compile = |side: CorrelatorSide, input_schema: &CompiledSchema| {
        let compiled = compile_named_key_projection(
            KeyProjectionKind::Correlator(side),
            processor,
            &key.side(side),
            input_schema,
            udfs,
            vm_settings,
        )
        .change_context_lazy(|| ProcessorCompileError::CorrelatorKeyProgram {
            processor: processor.clone(),
            side,
        })?;
        Ok::<_, Report<ProcessorCompileError>>(CompiledCorrelatorKeyProgram {
            program: Arc::new(compiled.program),
            key_count: key.schema.fields.len(),
            part_errors: compiled.part_errors,
        })
    };
    Ok(CompiledCorrelatorKeyPrograms {
        left: compile(CorrelatorSide::Left, left_schema)?,
        right: compile(CorrelatorSide::Right, right_schema)?,
    })
}

/// Computes the key of every record of `batch`, which arrived on `side`, with one run of that
/// side's key program. A record whose key cannot be computed gets none and is listed with its
/// error; the others are given theirs before anything of the waiting state changes.
pub(in crate::runtime) async fn correlator_arriving_keys(
    run: ProgramRun<'_>,
    program: &CompiledCorrelatorKeyProgram,
    side: CorrelatorSide,
    batch: &RelayRecordBatch,
    materialized_values: &HashMap<String, RuntimeValue>,
) -> error_stack::Result<ArrivingKeys, RelayProcessorError> {
    let ProgramRun {
        executor,
        now: execution_now,
        ack_timing: _,
    } = run;
    let projection = KeyProjectionKind::Correlator(side);
    let lookup_columns = HashMap::default();
    let scope = [side.scope_name()];
    let input = project_vm_input_batch(
        &program.program.input_schema,
        &VmInputProjectionSources {
            carrier: &batch.batch,
            namespace_batches: &[(side.scope_name(), &batch.batch)],
            strict_namespaces: &scope,
            keys: &batch.keys,
            side_inputs: materialized_values,
            ingest_metadata: None,
            lookup_columns: &lookup_columns,
            uninitialized: None,
        },
        None,
    )
    .change_context(RelayProcessorError::KeyInput { projection })?;
    #[cfg(test)]
    CORRELATOR_KEY_VM_EXECUTIONS.with(|executions| executions.set(executions.get() + 1));
    let result = execute_program_with_selection_in_context(
        executor,
        &program.program,
        &input,
        &VmExecutionContext {
            now: execution_now,
            injector: None,
        },
    )
    .await
    .change_context(RelayProcessorError::EvaluateKey { projection })?;
    let rows = batch.acks.len();
    let mut keys = Vec::with_capacity(rows);
    let mut failed = Vec::new();
    for row in 0..rows {
        match super::super::reorderer::row_key_with(
            &result.batch,
            0,
            program.key_count,
            row,
            super::super::processor_key_columns::named_key_part,
        ) {
            RowKey::Parts(parts) => keys.push(Some(CorrelationKeyValue::new(parts))),
            RowKey::Failed(side_error) => {
                keys.push(None);
                failed.push(crate::runtime::relay_processor_node::FailedKeyRow {
                    row,
                    error: program.part_errors.raise(side_error, execution_now),
                });
            }
        }
    }
    Ok(ArrivingKeys { keys, failed })
}
