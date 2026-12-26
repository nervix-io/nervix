//! Held-memory accounting and per-branch metric series retirement for a parametrized
//! [`BranchRuntime`].
//!
//! Layer: data plane.
//!
//! - **Owns.** Charging a parametrized [`BranchRuntime`]'s fixed retained structures on
//!   [`nervix_models::HeldMemoryHolder::Branches`] and withdrawing its per-branch metric series in
//!   O(1) per edge when the branch ends.
//! - **Depends on.** [`BranchRuntime`], the node's [`nervix_execution::HeldMemory`], and
//!   [`crate::metrics::RuntimeMetrics`].
//! - **Must not know.** Partition ownership handoffs, batch routing, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

impl BranchRuntime {
    /// Accounts for the fixed retained memory of a parametrized branch runtime on the node's
    /// `branches` line. Unparametrized singletons are excluded.
    pub(in crate::runtime) fn attach_held_memory(&mut self) {
        if self.key.is_none() {
            return;
        }
        let relay_bytes = self
            .relays
            .capacity()
            .checked_mul(std::mem::size_of::<(RelayName, ConcreteRelayRuntime)>())
            .assured("allocated relay map capacity in bytes fits in usize");
        let processor_nodes_bytes = self
            .processors
            .len()
            .checked_mul(std::mem::size_of::<RelayProcessorNode>())
            .assured("allocated boxed processor nodes fit in usize");
        let processor_map_bytes = self
            .processors
            .capacity()
            .checked_mul(std::mem::size_of::<(ModelName, Box<RelayProcessorNode>)>())
            .assured("allocated processor map capacity in bytes fits in usize");
        let bytes = std::mem::size_of::<Self>()
            .checked_add(relay_bytes)
            .assured("retained branch runtime byte count fits in usize");
        let bytes = bytes
            .checked_add(processor_nodes_bytes)
            .assured("retained branch runtime byte count fits in usize");
        let bytes = bytes
            .checked_add(processor_map_bytes)
            .assured("retained branch runtime byte count fits in usize");
        self._held = Some(
            self.runtime
                .executor()
                .held_memory()
                .line(nervix_models::HeldMemoryHolder::Branches)
                .hold(bytes.arch_into()),
        );
    }

    /// Accounts for a live parametrized processor branch task's fixed channel blocks and Tokio
    /// task frame on the node's `branches` line. Unparametrized singletons are excluded.
    pub(in crate::runtime) fn hold_processor_branch_task(
        &self,
        input_item_bytes: usize,
        command_item_bytes: usize,
        task_handle_bytes: usize,
    ) -> Option<nervix_execution::HeldBytes> {
        self.key.is_some().then(|| {
            let input_block_bytes = input_item_bytes
                .checked_mul(32)
                .assured("32-slot Tokio mpsc block size fits in usize");
            let command_block_bytes = command_item_bytes
                .checked_mul(32)
                .assured("32-slot Tokio mpsc block size fits in usize");
            let task_overhead = task_handle_bytes
                .checked_add(input_block_bytes)
                .assured("constant processor branch task overhead fits in usize");
            let task_overhead = task_overhead
                .checked_add(command_block_bytes)
                .assured("constant processor branch task overhead fits in usize");
            let task_overhead = task_overhead
                .checked_add(4096)
                .assured("constant processor branch task overhead fits in usize");
            self.runtime
                .executor()
                .held_memory()
                .line(nervix_models::HeldMemoryHolder::Branches)
                .hold(task_overhead.arch_into())
        })
    }

    /// Withdraws the per-branch metric series this branch resolved when it was instantiated, in
    /// O(1) per edge.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "branch retirement removes the exact per-branch metric series it installed"
        )
    )]
    pub(in crate::runtime) fn retire_branch_metrics(&self) {
        let Some(branch) = self.key.as_ref().map(BranchKey::fingerprint) else {
            return;
        };
        let dispatcher = self.runtime.inner.remote_dispatcher.load();
        let physical_node_id = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        let metrics = &self.runtime.inner.metrics;
        if self.metrics.source.is_some() {
            metrics.remove_node_branch_batch_series(crate::metrics::NodeBatchMetricsSpec {
                unit: self.owner.unit,
                domain: &self.domain,
                kind: self.owner.node.kind,
                node: &ModelName::from(&self.owner.node.identifier),
                relay: &self.root_relay,
                physical_node_id,
                direction: "sent",
                branch: Some(branch),
            });
        }
        if self.metrics.source_input.is_some() {
            metrics.remove_unit_branch_message_series(
                &self.domain,
                &self.owner,
                physical_node_id,
                "received",
                branch,
            );
        }
        for processor in self.processors.values() {
            for relay in &processor.input_relays {
                metrics.remove_node_branch_input_series(crate::metrics::NodeBatchMetricsSpec {
                    unit: self.owner.unit,
                    domain: &self.domain,
                    kind: processor.kind,
                    node: &processor.processor,
                    relay,
                    physical_node_id,
                    direction: "received",
                    branch: Some(branch),
                });
            }
            for relay in processor.operation.sent_relays() {
                metrics.remove_node_branch_batch_series(crate::metrics::NodeBatchMetricsSpec {
                    unit: self.owner.unit,
                    domain: &self.domain,
                    kind: processor.kind,
                    node: &processor.processor,
                    relay: &relay,
                    physical_node_id,
                    direction: "sent",
                    branch: Some(branch),
                });
            }
        }
    }
}
