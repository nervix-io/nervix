//! The revision a running domain has installed, for tests of what its units do when their node
//! applies another schedule.
//!
//! Layer: test harness.
//!
//! - **Owns.** Naming the guest-state lifetimes of a WASM processor's units in a revision, and
//!   installing that revision in place of the one a running domain has.
//! - **Depends on.** Execution revisions and the runtime's announcement of the one it installed.
//! - **Must not know.** What a claim, a reset or another owner reads in a revision.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::OptionExt as _;
use nervix_models::{DomainName, NodeRef, Unit, WasmStateGenerations};
use nervix_primitives::sync::Arc;

use super::{ExecutionRevision, Runtime};

/// Has `revision` name `generations` for the guest state of these units of the WASM processor
/// `entity`, which it places already.
pub(super) fn set_test_guest_generations(
    revision: &mut Arc<ExecutionRevision>,
    entity: &NodeRef,
    generations: impl IntoIterator<Item = (Unit, WasmStateGenerations)>,
) {
    let processor = Arc::get_mut(revision)
        .assured("the revision was built here and is not shared yet")
        .nodes
        .get_mut(entity)
        .assured("the revision places the processor's units");
    for (unit, generations) in generations {
        let placed = processor
            .units
            .get_mut(&unit)
            .assured("the revision places the processor's units");
        placed.wasm_state_generations = Some(generations);
    }
}

/// Installs `revision` in place of the one the running `domain` has, and announces it, as a node
/// does last when it applies a schedule.
pub(super) fn replace_test_domain_revision(
    runtime: &Runtime,
    domain: &DomainName,
    revision: Arc<ExecutionRevision>,
) {
    runtime
        .inner
        .executions
        .get_mut(domain)
        .assured("the test installed the domain's first revision")
        .revision = revision;
    runtime.announce_installed_revision(domain);
}
