//! The hostnames a change of one domain may not claim, because another domain's vhosts serve them.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The hostnames the vhosts of every domain but one serve in one state: each domain's
//!   committed Models, and the Models the applying step of a transaction of the domain found, which
//!   undoing the step gives back.
//! - **Depends on.** The schedule records, the committing transactions and the hostname vocabulary.
//! - **Must not know.** How a claim was planned, or how its refusal reaches a session.
//!
//! A hostname an applying step gave up stays the step's domain's until the step finishes, so no
//! other domain claims it while undoing the step could still give it back.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::collections::BTreeMap;

use nervix_models::{DomainName, DomainSchedule, ModelsWrite, ServedHostnames, vhosts_among};

use crate::{ReplicatedTransaction, StateMachineData, TransactionState};

impl StateMachineData {
    /// The hostnames the vhosts of every domain but `domain` serve, in this state.
    pub(crate) fn hostnames_served_beside(&self, domain: &DomainName) -> ServedHostnames {
        let mut held = BTreeMap::<&DomainName, Vec<&DomainSchedule>>::new();
        for (other, schedule) in self.schedule.schedules() {
            if other != domain {
                held.entry(other).or_default().push(schedule);
            }
        }
        for transaction in self.transactions.committing_transactions() {
            if &transaction.domain == domain {
                continue;
            }
            if let Some(schedule) = undone_schedule(transaction) {
                held.entry(&transaction.domain).or_default().push(schedule);
            }
        }
        let mut served = ServedHostnames::default();
        for (other, schedules) in held {
            for schedule in schedules {
                served.serve(other, vhosts_of(schedule));
            }
        }
        served
    }
}

/// The vhosts `schedule` holds.
pub(crate) fn vhosts_of(
    schedule: &DomainSchedule,
) -> impl Iterator<Item = &nervix_models::CreateVhost> {
    vhosts_among(schedule.nodes.values().map(|node| node.config.as_ref()))
}

/// The Models undoing the applying step of `transaction` would give its domain back.
fn undone_schedule(transaction: &ReplicatedTransaction) -> Option<&DomainSchedule> {
    let TransactionState::Committing(progress) = &transaction.state else {
        return None;
    };
    let preceding = progress.applying.as_ref()?.preceding.as_deref()?;
    match &preceding.models {
        ModelsWrite::Replace(schedule) => Some(schedule),
        ModelsWrite::Keep | ModelsWrite::Clear => None,
    }
}
