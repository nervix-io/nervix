//! Controlled backup cut boundaries for public backup scenarios.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Domain-scoped gates a backup cut reaches once it holds its lease, while the cluster
//!   applies its pause, once its pause commits, once its domain is paused, and before its owners
//!   capture state; node-scoped gates at the start and the end of one owner's copy; and how each
//!   gate holds every cut, node wait or copy that reaches it.
//! - **Depends on.** Execution-sensitive watch channels, timers and cooperative budget, and
//!   vocabulary identities.
//! - **Must not know.** Archive contents, the nodes a cut must reach or backup recovery policy.
//!
//! A gate holds every cut that reaches it, not only the first. A backup whose outcome was not
//! recorded runs again under its execution reference and cuts each domain again, and the run whose
//! outcome a scenario observes must be held as the scenario declares. A timed hold counts from
//! each cut's own arrival and ends on the cut's own task, so neither the scenario runner nor the
//! step that timed it decides when a cut continues.
//!
//! The owners of a cut's state copy it at once, each on its own node. A scenario orders two of
//! those copies by holding one owner before its copy until it saw another owner end its own.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns test backup cut gates and the holds they apply to each arriving cut or copy"
    )
)]

use std::{collections::BTreeMap, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{ClusterNodeName, DomainName, DomainState, DomainStatus};
use nervix_primitives::{
    sync::{Arc, watch},
    time::Instant,
};

use super::FaultInjection;

/// Where a backup cut of a domain waits for a scenario to release it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum::EnumIter)]
pub enum BackupCutBoundary {
    /// A separate test operation holds a running domain's node-local alteration guard.
    AlterationGuard,
    /// The section owner has received the opening and still holds its staged copy.
    SectionOpening,
    /// Once a quiesced cut holds its domain's lease, before it checks the nodes it must reach and
    /// before it pauses the domain.
    Lease,
    /// After the replicated pause completes, before the coordinator tries to install it. A hold
    /// here models a pause proposal whose result arrives after the cut's deadline; reconciliation
    /// remains free to install committed revisions while the coordinator waits.
    PauseCommitted,
    /// While the cluster applies a cut's pause: each node's wait for every live node to ready a
    /// runtime revision in which the domain is paused, the cut's own wait and every node's
    /// reconciliation alike. A hold here is a cluster slow to apply the pause, which the cut's
    /// deadline ends. A revision in which the domain runs again passes, so the resume is never
    /// held, and a newer revision ends a hold as it ends that wait.
    PauseApplication,
    /// Once a quiesced cut paused its domain and every live node applied the pause, before the
    /// drain's first poll. A hold here spends the cut's budget, as a slow application of the
    /// pause would.
    Drain,
    /// Before any owner captures state: a quiesced cut after its drain, and a stopped cut once it
    /// holds its lease.
    Capture,
}

/// Which end of one owner's copy of its state a gate stands at.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum BackupCopyBoundary {
    /// Once the owner applied the cut's revision and knows what it copies, before it saves or
    /// reads any of it.
    Start,
    /// Once the owner holds its complete copy, before it answers the cut.
    End,
}

/// What one gate stands in the way of.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum BackupCutGateKey {
    /// One domain's backup cuts, at one boundary.
    Cut {
        domain: DomainName,
        boundary: BackupCutBoundary,
    },
    /// The copies one owner makes of its state for one domain's cuts, at one of their ends.
    Copy {
        domain: DomainName,
        owner: ClusterNodeName,
        boundary: BackupCopyBoundary,
    },
}

/// How a gate holds a cut that reaches it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BackupCutHold {
    /// Until the scenario releases the gate or times its holds.
    UntilReleased,
    /// For this long after the cut reached the gate.
    For(Duration),
    /// Not at all: the scenario released the gate.
    Released,
}

#[derive(Debug, Clone, Copy)]
struct BackupCutGateState {
    hold: BackupCutHold,
    /// When the first cut reached the gate.
    first_arrival: Option<Instant>,
}

/// Holds every backup cut of one domain, or every copy of one owner, that reaches one boundary, as
/// its scenario declares.
#[derive(Debug)]
pub(super) struct BackupCutGate {
    state: watch::Sender<BackupCutGateState>,
}

impl Default for BackupCutGate {
    fn default() -> Self {
        let state = BackupCutGateState {
            hold: BackupCutHold::UntilReleased,
            first_arrival: None,
        };
        Self {
            state: watch::channel(state).0,
        }
    }
}

impl BackupCutGate {
    /// Holds a cut that reaches the gate now until the gate's hold lets it continue.
    async fn hold_arriving_cut(&self) {
        let arrived_at = Instant::now();
        // Subscribed before the arrival is published, so a scenario's answer to it is not missed.
        let mut held = self.state.subscribe();
        self.state.send_modify(|state| {
            if state.first_arrival.is_none() {
                state.first_arrival = Some(arrived_at);
            }
        });
        loop {
            nervix_primitives::task::consume_budget().await;
            let hold = held.borrow_and_update().hold;
            match hold {
                BackupCutHold::Released => return,
                BackupCutHold::UntilReleased => {
                    held.changed()
                        .await
                        .assured("the gate owns its state sender while a cut waits at it");
                }
                BackupCutHold::For(duration) => {
                    let Some(remaining) = duration.checked_sub(arrived_at.elapsed()) else {
                        return;
                    };
                    nervix_primitives::select! {
                        () = nervix_primitives::declare_timer!(pacing, "Makes the injected delay last for the duration supplied by the test", nervix_primitives::time::sleep(remaining)) => return,
                        changed = held.changed() => {
                            changed.assured("the gate owns its state sender while a cut waits at it");
                        }
                    }
                }
            }
        }
    }

    async fn first_arrival(&self) -> Instant {
        let mut arrivals = self.state.subscribe();
        let state = *arrivals
            .wait_for(|state| state.first_arrival.is_some())
            .await
            .assured("the gate owns its state sender while a scenario waits for its first cut");
        state
            .first_arrival
            .verified("the wait ends once the first cut reached the gate")
    }

    fn hold_for(&self, duration: Duration) {
        self.state
            .send_modify(|state| state.hold = BackupCutHold::For(duration));
    }

    fn release(&self) {
        self.state
            .send_modify(|state| state.hold = BackupCutHold::Released);
    }
}

impl FaultInjection {
    pub(crate) fn backup_alteration_is_armed(&self, domain: &DomainName) -> bool {
        self.inner
            .backup_cut_gates
            .contains_key(&BackupCutGateKey::Cut {
                domain: domain.clone(),
                boundary: BackupCutBoundary::AlterationGuard,
            })
    }

    /// Arms the gate of `domain`'s cuts at `boundary`: every cut that reaches it waits there until
    /// the scenario releases the gate or times its holds.
    pub fn pause_backup_cut_on(&self, domain: DomainName, boundary: BackupCutBoundary) {
        self.inner.backup_cut_gates.insert(
            BackupCutGateKey::Cut { domain, boundary },
            Arc::new(BackupCutGate::default()),
        );
    }

    /// Holds every copy `owner` makes of its state for a cut of `domain` before it begins, until
    /// [`Self::release_backup_copy`].
    pub fn hold_backup_copy(&self, domain: DomainName, owner: ClusterNodeName) {
        self.inner.backup_cut_gates.insert(
            BackupCutGateKey::Copy {
                domain,
                owner,
                boundary: BackupCopyBoundary::Start,
            },
            Arc::new(BackupCutGate::default()),
        );
    }

    /// Resolves once `owner`, whose copies for `domain` are held, is about to begin one.
    pub async fn wait_for_held_backup_copy(&self, domain: &DomainName, owner: &ClusterNodeName) {
        let gate = self.armed_backup_cut_gate(&BackupCutGateKey::Copy {
            domain: domain.clone(),
            owner: owner.clone(),
            boundary: BackupCopyBoundary::Start,
        });
        gate.first_arrival().await;
    }

    /// Lets every held copy of `owner` for `domain` begin, and every later one pass.
    pub fn release_backup_copy(&self, domain: &DomainName, owner: &ClusterNodeName) {
        self.armed_backup_cut_gate(&BackupCutGateKey::Copy {
            domain: domain.clone(),
            owner: owner.clone(),
            boundary: BackupCopyBoundary::Start,
        })
        .release();
    }

    /// Watches for the end of a copy `owner` makes of its state for a cut of `domain`, which it
    /// holds up nowhere.
    pub fn watch_backup_copy(&self, domain: DomainName, owner: ClusterNodeName) {
        let gate = BackupCutGate::default();
        gate.release();
        self.inner.backup_cut_gates.insert(
            BackupCutGateKey::Copy {
                domain,
                owner,
                boundary: BackupCopyBoundary::End,
            },
            Arc::new(gate),
        );
    }

    /// Resolves once `owner`, whose copies for `domain` are watched, holds a complete one.
    pub async fn wait_for_backup_copy(&self, domain: &DomainName, owner: &ClusterNodeName) {
        let gate = self.armed_backup_cut_gate(&BackupCutGateKey::Copy {
            domain: domain.clone(),
            owner: owner.clone(),
            boundary: BackupCopyBoundary::End,
        });
        gate.first_arrival().await;
    }

    /// Holds every cut that reaches the armed gate, one already waiting there included, for
    /// `duration` after its own arrival, and then lets it continue.
    pub fn hold_backup_cuts_for(
        &self,
        domain: &DomainName,
        boundary: BackupCutBoundary,
        duration: Duration,
    ) {
        self.backup_cut_gate(domain, boundary).hold_for(duration);
    }

    /// Resolves once a cut reached the armed gate, with the instant the first one did.
    pub async fn wait_for_backup_cut_pause(
        &self,
        domain: &DomainName,
        boundary: BackupCutBoundary,
    ) -> Instant {
        let gate = self.backup_cut_gate(domain, boundary);
        gate.first_arrival().await
    }

    /// Lets every cut waiting at the armed gate continue, and every later one pass it.
    pub fn release_backup_cut_pause(&self, domain: &DomainName, boundary: BackupCutBoundary) {
        self.backup_cut_gate(domain, boundary).release();
    }

    /// Releases every armed gate, of a cut or of one owner's copies, before forgetting them. Cuts,
    /// waits and copies that already borrowed a gate observe its release; those that arrive later
    /// find no gate to hold them. Returns how many gates cleanup released.
    pub fn release_all_backup_cut_pauses(&self) -> usize {
        let released = self.inner.backup_cut_gates.len();
        for gate in &self.inner.backup_cut_gates {
            gate.release();
        }
        self.inner.backup_cut_gates.clear();
        released
    }

    /// Holds a node's wait for every live node to ready a revision whose `domains` pause one with
    /// an armed pause-application gate, as that gate holds every wait that reaches it.
    pub(crate) async fn pause_backup_cut_application_if_armed(
        &self,
        domains: &BTreeMap<DomainName, DomainState>,
    ) {
        for (domain, state) in domains {
            nervix_primitives::task::consume_budget().await;
            if let DomainStatus::Paused = state.status {
                self.pause_backup_cut_if_armed(domain, BackupCutBoundary::PauseApplication)
                    .await;
            }
        }
    }

    pub(crate) async fn pause_backup_cut_if_armed(
        &self,
        domain: &DomainName,
        boundary: BackupCutBoundary,
    ) {
        self.hold_at_backup_cut_gate(&BackupCutGateKey::Cut {
            domain: domain.clone(),
            boundary,
        })
        .await;
    }

    /// Holds the copy `owner` makes of its state for a cut of `domain` at `boundary`, as the
    /// scenario armed it.
    pub(crate) async fn pause_backup_copy_if_armed(
        &self,
        domain: &DomainName,
        owner: &ClusterNodeName,
        boundary: BackupCopyBoundary,
    ) {
        self.hold_at_backup_cut_gate(&BackupCutGateKey::Copy {
            domain: domain.clone(),
            owner: owner.clone(),
            boundary,
        })
        .await;
    }

    async fn hold_at_backup_cut_gate(&self, key: &BackupCutGateKey) {
        let Some(gate) = self
            .inner
            .backup_cut_gates
            .get(key)
            .map(|gate| gate.value().clone())
        else {
            return;
        };
        gate.hold_arriving_cut().await;
    }

    fn backup_cut_gate(
        &self,
        domain: &DomainName,
        boundary: BackupCutBoundary,
    ) -> Arc<BackupCutGate> {
        self.armed_backup_cut_gate(&BackupCutGateKey::Cut {
            domain: domain.clone(),
            boundary,
        })
    }

    fn armed_backup_cut_gate(&self, key: &BackupCutGateKey) -> Arc<BackupCutGate> {
        let Some(gate) = self.inner.backup_cut_gates.get(key) else {
            panic!("no scenario armed the backup cut gate {key:?}");
        };
        gate.value().clone()
    }
}
