//! Reading the state inferencers publish.
//!
//! Layer: data plane.
//! - **Owns.** The state tables of inference state records and their progress.
//! - **Depends on.** Installed plans, publication and replication handles, and bulk admission.
//! - **Must not know.** Models, Plexus, Row frames, sessions, rendering or mutable ONNX execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns native inference state observation")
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

use arrow_array::builder::StringBuilder;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Cancellation, Executor, MemoryClass, Reservation};
use nervix_models::{
    ClusterNodeName, DomainName, InferencerTensorDimension, ModelKind, NodeUnitRef,
    ProcessorStateSection,
};
use nervix_primitives::sync::{Arc, StdArc};

use super::{
    BranchKey, RelayProcessorOperationTemplate, Runtime, RuntimeStateKind, RuntimeStatePlacement,
    inferencer_state::{InferencerGeneration, ReplicatedInferencerState},
    processor_state_inspection::{ProcessorStatePageError, map_processor_filter_error},
    published_generation::Generation,
    state_table_filter::typed_array_from_arrow,
};
use crate::registry::{InferencerStatePlan, InferencerStatePortPlan};

pub(in crate::runtime) mod columns;
mod tables;

#[cfg(all(test, not(any(feature = "shuttle", feature = "loom"))))]
mod tests;

type ReadResult<T> = error_stack::Result<T, ProcessorStatePageError>;
