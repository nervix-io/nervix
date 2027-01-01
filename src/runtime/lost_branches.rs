//! The branches a processor unit lost with its partition's list of branches.
//!
//! One node keeps the list of a partition's branches. When that node is lost, another one goes on
//! from a copy of the list, which can be older. A branch that the copy does not name ends on every
//! node, with whatever each graph node kept of it. The partition decided nothing about it, so a
//! unit that kept state of the branch says what was lost, and counts it.
//!
//! Layer: data plane.
//! - **Owns.** Telling a lost branch from one that the partition ended, for a unit that ends its
//!   part of it, how many of them the unit has yet to report, and that report.
//! - **Depends on.** The branch's count, which the tables on this node told how the branch ended,
//!   the parts the unit holds and the view of its partition they are held in.
//! - **Must not know.** Which branches a unit ends or when, how a partition decides which branches
//!   it has, or what a branch's state holds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::{branch_work::BranchEnd, processor_parts::ProcessorParts, *};

/// The branches a unit lost since its last report.
///
/// A unit ends most of them as it compares what it holds with its partition's list. A batch can end
/// one before that, when the list names another branch of its key by then. The unit reports them
/// together once it has compared.
#[derive(Debug, Default)]
pub(super) struct LostBranches {
    unreported: usize,
}

impl LostBranches {
    /// Take up `branches` lost branches, whose parts the unit has begun to end.
    pub(super) fn add(&mut self, branches: usize) {
        self.unreported = self
            .unreported
            .checked_add(branches)
            .assured("a unit holds each lost branch in memory until it ends it");
    }

    /// Whether the unit has yet to report some.
    pub(super) fn await_report(&self) -> bool {
        self.unreported > 0
    }

    /// Report the lost branches of the unit that runs `template` at `info`, and count them, unless
    /// its processor keeps nothing of a branch.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit reports the branches it lost once for each list that came back older"
        )
    )]
    pub(super) fn report(&mut self, context: &ProcessorRuntimeContext, template: &BranchTemplate) {
        let branches = std::mem::take(&mut self.unreported);
        if branches == 0 {
            return;
        }
        let Some(lost) = template.kept_by_a_branch() else {
            return;
        };
        let node = &template.owner.node;
        context
            .runtime_handle
            .observe_lost_branches(&context.domain, node, branches);
        info!(
            domain = context.domain.as_str(),
            kind = node.kind.as_str(),
            processor = node.identifier.as_str(),
            unit = ?template.owner.unit,
            branches,
            lost,
            "branches ended because their parametrizer's list of branches came back from an older \
             copy that does not name them"
        );
    }
}

impl BranchTemplate {
    /// What the processor keeps of one branch from one message to the next, in words for whoever
    /// reads that it is lost. Nothing for a processor that keeps no such state.
    fn kept_by_a_branch(&self) -> Option<&'static str> {
        let processor = ModelName::from(&self.owner.node.identifier);
        match &self.processors.get(&processor)?.operation {
            RelayProcessorOperationTemplate::WindowProcessor { .. } => {
                Some("the rows in their open windows")
            }
            RelayProcessorOperationTemplate::Deduplicator { .. } => {
                Some("the keys they remembered, so a row they had seen can pass once more")
            }
            RelayProcessorOperationTemplate::Reorderer { .. } => {
                Some("the rows they held, unless their source sends them again")
            }
            RelayProcessorOperationTemplate::Correlator { .. } => {
                Some("the records they kept waiting, unless their source sends them again")
            }
            RelayProcessorOperationTemplate::Inferencer { state: Some(_), .. } => {
                Some("the state their model carried from message to message")
            }
            RelayProcessorOperationTemplate::WasmProcessor { .. } => {
                Some("the state their guest kept")
            }
            RelayProcessorOperationTemplate::Inferencer { state: None, .. }
            | RelayProcessorOperationTemplate::Junction { .. } => None,
        }
    }
}

impl ProcessorParts {
    /// Whether the partition lost the branch of `key`, whose running part `branch` this unit ends
    /// because the partition's list does not name it.
    pub(super) fn has_lost(&self, key: &Option<BranchKey>, branch: &ProcessorBranchTask) -> bool {
        // The unit that claimed the branch goes on with it, and with everything it holds.
        if branch.is_resting_for_claim() {
            return false;
        }
        let end = match &branch.work {
            Some(work) => work.end(),
            None => Some(BranchEnd::Unknown),
        };
        match end {
            Some(BranchEnd::Lost) => true,
            // One that a table still holds is only replaced here.
            Some(BranchEnd::Decided) | None => false,
            Some(BranchEnd::Unknown) => self.owner_began_without(key),
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "lost_branches_tests.rs"]
mod tests;
