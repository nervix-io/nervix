//! A request's ownership of the command it finalizes in a controlled recovery scenario.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Deferring one node's reconciliation of one execution before it takes that execution's guard.
//! - **Depends on.** Vocabulary identities and the shared command pause lifetime.
//! - **Must not know.** Command effects, expected outcomes or how a client retries.

#![cfg_attr(
    nervix_lint,
    nervix::context(outside, reason = "owns a testing-only command reconciliation hold")
)]

use nervix_models::{ClusterNodeName, CommandExecutionReference};
use nervix_recovery::Discarded as _;

use super::{CommandPausePoint, FaultInjection};

impl FaultInjection {
    /// Defers this execution's resumption without holding up the leader's maintenance: the
    /// resumption waits for the release before it owns the execution. Other nodes and executions
    /// remain free to resume; explicit release or scenario cleanup ends the hold.
    pub fn defer_command_reconciliation_on(
        &self,
        node: ClusterNodeName,
        reference: CommandExecutionReference,
    ) {
        self.arm_command_pause(CommandPausePoint::Reconciliation { node, reference });
    }

    /// Releases the resumption waiting for this exact execution.
    pub fn resume_command_reconciliation_on(
        &self,
        node: &ClusterNodeName,
        reference: &CommandExecutionReference,
    ) {
        let point = CommandPausePoint::Reconciliation {
            node: node.clone(),
            reference: reference.clone(),
        };
        let pause = self.command_pause(&point);
        self.inner
            .command_pauses
            .remove(&point)
            .discarded("the scenario ends this exact reconciliation hold");
        pause.release();
    }

    /// Waits at a background worker before it takes ownership of the deferred execution.
    pub(crate) async fn wait_for_command_reconciliation_release(
        &self,
        node: &ClusterNodeName,
        reference: &CommandExecutionReference,
    ) {
        let point = CommandPausePoint::Reconciliation {
            node: node.clone(),
            reference: reference.clone(),
        };
        let Some(pause) = self
            .inner
            .command_pauses
            .get(&point)
            .map(|pause| pause.value().clone())
        else {
            return;
        };
        pause.wait_until_released().await;
    }
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt as _;
    use meticulous::ResultExt as _;
    use nervix_models::{ClusterNodeName, CommandExecutionReference};

    use super::FaultInjection;

    #[test]
    fn a_reconciliation_hold_selects_one_node_and_execution_and_ends_with_its_owner() {
        let faults = FaultInjection::default();
        let node = ClusterNodeName::parse("node-1").assured("the fixture node name is valid");
        let other_node =
            ClusterNodeName::parse("node-2").assured("the other fixture node name is valid");
        let reference = CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000001")
            .assured("the fixture execution reference is UUIDv7");
        let other_reference =
            CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000002")
                .assured("the other fixture execution reference is UUIDv7");
        let released = |node: &ClusterNodeName, reference: &CommandExecutionReference| {
            faults
                .wait_for_command_reconciliation_release(node, reference)
                .now_or_never()
                .is_some()
        };
        faults.defer_command_reconciliation_on(node.clone(), reference.clone());
        assert!(!released(&node, &reference));
        assert!(released(&other_node, &reference));
        assert!(released(&node, &other_reference));
        faults.resume_command_reconciliation_on(&node, &reference);
        assert!(released(&node, &reference));

        faults.defer_command_reconciliation_on(node.clone(), reference.clone());
        assert!(!released(&node, &reference));
        faults.release_all_command_pauses();
        assert!(released(&node, &reference));
    }
}
