//! The units that this leader is preparing another server to take over.
//!
//! Layer: control plane.
//! - **Owns.** Which units those are, each from before the first request to its next server until
//!   the schedule that moves it is applied or given up, and a wake for every change.
//! - **Depends on.** The identities of domains, units and rounds of preparations.
//! - **Must not know.** Why a unit gets another server, which copy that server goes on from, or
//!   what a reader does meanwhile.
//!
//! A server that takes a unit over without a hand-over goes on from a copy that is chosen while its
//! schedule is prepared. The server that runs the unit may answer and save all that time. What it
//! saves after the choice is not in that copy, and the committed state shows nothing of it before
//! the schedule is applied.
//!
//! So a reader that relies on what a server saved reads these units first and the committed state
//! afterwards. Every round about a unit that is not among them has ended by then or has not begun.
//! One that was given up changes nothing, one that was applied shows in the committed state, and
//! one that begins later chooses its copy after the read. Only a round whose leader lost the
//! leadership ends without this server knowing which, and what a reader concluded under that
//! leadership ends with it. Read the other way round, a round that is applied between the two reads
//! would show in neither.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use nervix_models::{CoordinationIdentity, DomainName, NodeUnitRef};
use nervix_primitives::sync::watch;

/// The units one round of preparations gives to other servers.
struct PreparedUnits {
    domain: DomainName,
    units: BTreeSet<NodeUnitRef>,
}

/// The units this leader is preparing another server to take over.
#[derive(Default)]
pub(in crate::application) struct PreparedTakeovers {
    rounds: watch::Sender<BTreeMap<CoordinationIdentity, PreparedUnits>>,
}

/// One round of preparations, whose units stay listed until it is dropped.
pub(in crate::application) struct TakeoverRound<'a> {
    takeovers: &'a PreparedTakeovers,
    identity: CoordinationIdentity,
}

/// Follows the listed units from when it was made.
pub(in crate::application) struct TakeoverWatch {
    rounds: watch::Receiver<BTreeMap<CoordinationIdentity, PreparedUnits>>,
}

impl PreparedTakeovers {
    /// Lists `units` of `domain` until the answered round is dropped. The caller has not asked a
    /// server to prepare any of them yet, and drops the round once the schedule is applied or given
    /// up, never before.
    pub(in crate::application) fn begin(
        &self,
        identity: CoordinationIdentity,
        domain: DomainName,
        units: BTreeSet<NodeUnitRef>,
    ) -> TakeoverRound<'_> {
        self.rounds.send_modify(|rounds| {
            rounds.insert(identity.clone(), PreparedUnits { domain, units });
        });
        TakeoverRound {
            takeovers: self,
            identity,
        }
    }

    pub(in crate::application) fn watch(&self) -> TakeoverWatch {
        TakeoverWatch {
            rounds: self.rounds.subscribe(),
        }
    }
}

impl Drop for TakeoverRound<'_> {
    fn drop(&mut self) {
        self.takeovers.rounds.send_modify(|rounds| {
            rounds.remove(&self.identity);
        });
    }
}

impl TakeoverWatch {
    /// The units of `domain` that another server is being prepared to take over. A round that
    /// begins or ends after this read wakes the next wait.
    pub(in crate::application) fn units_of(
        &mut self,
        domain: &DomainName,
    ) -> BTreeSet<NodeUnitRef> {
        let mut units = BTreeSet::new();
        for round in self.rounds.borrow_and_update().values() {
            if round.domain == *domain {
                units.extend(round.units.iter().cloned());
            }
        }
        units
    }

    /// Resolves once a round began or ended since the last read.
    pub(in crate::application) async fn changed(&mut self) {
        if self.rounds.changed().await.is_err() {
            // The service that lists them is gone, and with it everything that waits here.
            std::future::pending::<()>().await;
        }
    }
}

#[cfg(test)]
#[path = "prepared_takeovers_tests.rs"]
mod tests;
