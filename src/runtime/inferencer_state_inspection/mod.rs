//! Layer: data plane.
//! Owns: bounded Arrow pages over immutable generations of inference state records and captured
//! progress.
//! Depends on: installed plans, publication and replication handles, typed selections and bulk admission.
//! Must not know: Models, Plexus, Row frames, sessions, rendering or mutable ONNX execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns native inference inspection pages")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        observer,
        reason = "operator reads retain existing immutable inference generations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "reads installed inference state plans only")
)]

use std::collections::BTreeSet;

use arrow_array::builder::{Float32Builder, StringBuilder, UInt64Builder};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Cancellation, CpuForm, CpuSemaphore, Executor, MemoryClass, Reservation};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeName, InferencerTensorDimension, ModelKind, NodeUnitRef,
    ProcessorStateSection, StateInspectionBranchSelection, StateInspectionCounts, Unit,
};
use nervix_primitives::sync::StdArc;

use super::{
    BranchKey, RelayProcessorOperationTemplate, Runtime, RuntimeStateKind, RuntimeStatePlacement,
    inferencer_state::{InferencerGeneration, ReplicatedInferencerState},
    processor_state_inspection::{
        PageReply, ProcessorStatePage, ProcessorStatePageBounds, ProcessorStatePageError,
        ProcessorStatePageMemory, ProcessorStatePageRead, ProcessorStateRun,
        ProcessorStateSectionColumns, ProcessorStateTableFilter, ReplyMemory, extend_runs,
        map_processor_filter_error,
    },
    published_generation::Generation,
    state_table_filter::{ChunkColumns, typed_array_from_arrow},
};
use crate::registry::{InferencerStatePlan, InferencerStatePortPlan};

mod capture;
mod columns;
mod page;
mod tables;

#[cfg(all(test, not(any(feature = "shuttle", feature = "loom"))))]
mod tests;

type ReadResult<T> = error_stack::Result<T, ProcessorStatePageError>;

/// What a page reads of one selected branch without retaining its publication: the branch's
/// identity, the revision of its current publication and how far that revision is persisted and
/// confirmed by replicas.
#[derive(Clone)]
struct CapturedBranch {
    key: Option<BranchKey>,
    registration: [u8; 16],
    revision: u64,
    persisted: u64,
    confirmed: u64,
    replicas: u64,
}

/// A branch a page returns the record of, read again with the publication the page retains while
/// it copies the record, so its identity and its record come from one cut.
#[derive(Clone)]
struct RetainedBranch {
    branch: CapturedBranch,
    generation: StdArc<Generation<Option<InferencerGeneration>>>,
}

#[derive(Clone, Copy, strum::AsRefStr)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
enum PersistenceStage {
    Published,
    Persisted,
    ReplicaConfirmed,
}

impl CapturedBranch {
    fn stage(&self) -> PersistenceStage {
        if self.persisted < self.revision {
            PersistenceStage::Published
        } else if self.replicas != 0 && self.confirmed == self.replicas {
            PersistenceStage::ReplicaConfirmed
        } else {
            PersistenceStage::Persisted
        }
    }
}

impl RetainedBranch {
    fn value(&self) -> ReadResult<&InferencerGeneration> {
        self.generation
            .value
            .as_ref()
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unrestored))
    }
}

fn reserve(memory: &mut Reservation, bytes: u64) -> ReadResult<()> {
    let total = memory
        .bytes()
        .checked_add(bytes)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
    memory
        .grow_to(total)
        .change_context(ProcessorStatePageError::Admission)
}

fn checked_add(left: u64, right: u64) -> ReadResult<u64> {
    left.checked_add(right)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))
}
