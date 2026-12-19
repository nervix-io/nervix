//! Reclamation eligibility for finished transactions and their retained reports.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The pure retention decision over one coherent replicated state.
//! - **Depends on.** Current transaction states, mutation owners and command execution records.
//! - **Must not know.** Sessions, runtime tasks, transport retries or reconciliation cadence.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use meticulous::OptionExt as _;
use nervix_models::Timestamp;

use crate::{CommandExecution, DomainMutationOwner, StateMachineData};

impl StateMachineData {
    /// Aged tombstones that no applying execution can resume through. Both the leader's cleanup
    /// query and replicated removal use this decision; removal rechecks any intervening admission.
    pub(crate) fn finished_transaction_removals(&self, finished_before: Timestamp) -> Vec<String> {
        let targets = self.command_executions.applying_transaction_targets();
        let mut removals = Vec::new();
        // The finished index holds exactly the finished transactions, by the instant each
        // finished, so the walk stops at the first one that has not aged out.
        for id in self.transactions.finished_through(finished_before) {
            if targets.contains(id) {
                continue;
            }
            let transaction = self
                .transactions
                .get(id)
                .verified("the finished index lists only retained transactions");
            // Internal planning refresh attempts share the command's durable mutation owner;
            // their generated transaction names do not select their retention lifetime.
            if let DomainMutationOwner::Command(reference) = transaction.mutation_owner()
                && self
                    .command_executions
                    .get(reference)
                    .is_some_and(CommandExecution::is_applying)
            {
                continue;
            }
            removals.push(id.to_string());
        }
        removals
    }
}
