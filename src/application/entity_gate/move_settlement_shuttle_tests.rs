//! The settlement of a proposed move after a refused barrier, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** That a barrier refused for an unconfirmed lease is proposed again only once this node
//!   can write, exactly once, whatever else is applied and however leadership or membership changes
//!   meanwhile; and that the node's announcement that it can write racing the end of its tenure
//!   never makes it propose under the ended tenure more than the one proposal consensus refuses,
//!   after which the move settles at the next leadership's entry.
//! - **Depends on.** The production settlement loop and Shuttle's scheduler.
//! - **Must not know.** Raft, or what the move moves.
//!
//! Consensus here is published by hand: whether this node leads the tenure that proposed the move,
//! how many times a majority confirmed its lease, whether an entry of a later leadership applied,
//! and each applied revision and leadership change. A barrier proposed once this node no longer
//! leads is refused for leadership, one proposed before a majority confirmed the lease is refused
//! for the lease, and every other barrier is recorded.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::{
    sync::{CancellationToken, mpsc, watch},
    task,
};
use shuttle::future::block_on;

use super::{BarrierRefusal, LeadershipChanges, MoveConsensus, settle};

const RANDOM_ITERATIONS: usize = 1_000;
const PCT_ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

/// The revision a recorded barrier answers.
const BARRIER_REVISION: u64 = 5;
/// The revision the move is settled at once the next leadership's first entry applied.
const NEXT_LEADERSHIP_REVISION: u64 = 7;

/// Explores `invariant` under random and PCT schedules. The settlement selects among its inputs,
/// which takes random data from the scheduler, and a depth-first search refuses to supply any.
fn explore<F>(invariant: F)
where
    F: Fn() + Clone + Send + Sync + 'static,
{
    check_random(invariant.clone(), RANDOM_ITERATIONS);
    check_pct(invariant, PCT_ITERATIONS, PCT_DEPTH);
}

/// What one barrier proposal met.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Proposal {
    RefusedForLease,
    RefusedForLeadership,
    Recorded,
}

/// Consensus as published by hand.
struct Consensus {
    leads: watch::Receiver<bool>,
    confirmations: watch::Receiver<u64>,
    next_leadership_applied: watch::Receiver<bool>,
    proposed: mpsc::Sender<Proposal>,
}

impl MoveConsensus for Consensus {
    /// The lease confirmations observed when the barrier was refused.
    type Clearing = u64;

    async fn settled_revision(&self) -> Option<u64> {
        (*self.next_leadership_applied.borrow()).then_some(NEXT_LEADERSHIP_REVISION)
    }

    fn leads(&self) -> bool {
        *self.leads.borrow()
    }

    async fn record_barrier(&self) -> Result<u64, BarrierRefusal<u64>> {
        // Read once, before the proposal, as the production settlement captures the lease it
        // proposes under: a refusal waits for a confirmation newer than the one it was refused at.
        let confirmed = *self.confirmations.borrow();
        let proposal = if !*self.leads.borrow() {
            Proposal::RefusedForLeadership
        } else if confirmed == 0 {
            Proposal::RefusedForLease
        } else {
            Proposal::Recorded
        };
        self.proposed
            .try_send(proposal)
            .assured("the model keeps its receiver and a settlement proposes a handful of times");
        match proposal {
            Proposal::RefusedForLease => Err(BarrierRefusal::Clears(confirmed)),
            Proposal::RefusedForLeadership => Err(BarrierRefusal::Leadership),
            Proposal::Recorded => Ok(BARRIER_REVISION),
        }
    }

    async fn cleared(&self, observed: &u64) -> bool {
        let mut confirmations = self.confirmations.clone();
        let mut leads = self.leads.clone();
        loop {
            task::consume_budget().await;
            if !*leads.borrow_and_update() {
                return false;
            }
            if *confirmations.borrow_and_update() != *observed {
                return true;
            }
            nervix_primitives::select! {
                changed = confirmations.changed() => {
                    if changed.is_err() {
                        return std::future::pending().await;
                    }
                }
                changed = leads.changed() => {
                    if changed.is_err() {
                        return std::future::pending().await;
                    }
                }
            }
        }
    }
}

/// Leadership changes, published by hand as a count.
struct Leadership(watch::Receiver<u64>);

impl LeadershipChanges for Leadership {
    async fn leadership_changed(&mut self) -> bool {
        self.0.changed().await.is_ok()
    }
}

/// A settlement on a task of its own, and the hands that change what it reads.
struct Model {
    leads: watch::Sender<bool>,
    confirmations: watch::Sender<u64>,
    next_leadership_applied: watch::Sender<bool>,
    applied: watch::Sender<u64>,
    leadership: watch::Sender<u64>,
    proposed: mpsc::Receiver<Proposal>,
    stop: CancellationToken,
    settlement: task::JoinHandle<Option<u64>>,
}

impl Model {
    fn start() -> Self {
        let (leads, leads_published) = watch::channel(true);
        let (confirmations, confirmations_published) = watch::channel(0_u64);
        let (next_leadership_applied, next_leadership_published) = watch::channel(false);
        let (applied, mut applied_published) = watch::channel(0_u64);
        let (leadership, leadership_published) = watch::channel(0_u64);
        let (proposed_sender, proposed) = mpsc::channel(8);
        let stop = CancellationToken::new();
        let consensus = Consensus {
            leads: leads_published,
            confirmations: confirmations_published,
            next_leadership_applied: next_leadership_published,
            proposed: proposed_sender,
        };
        let stopping = stop.clone();
        let settlement = task::spawn(async move {
            let mut leadership = Leadership(leadership_published);
            settle(
                &consensus,
                &mut applied_published,
                &mut leadership,
                &stopping,
            )
            .await
        });
        Self {
            leads,
            confirmations,
            next_leadership_applied,
            applied,
            leadership,
            proposed,
            stop,
            settlement,
        }
    }

    async fn next_proposal(&mut self) -> Proposal {
        self.proposed
            .recv()
            .await
            .verified("the settlement keeps proposing until the model stops it")
    }

    /// Every proposal made that the model has not read yet.
    fn unread_proposals(&mut self) -> Vec<Proposal> {
        Self::drain(&mut self.proposed)
    }

    /// Every proposal `proposed` holds that nobody read yet.
    fn drain(proposed: &mut mpsc::Receiver<Proposal>) -> Vec<Proposal> {
        let mut unread = Vec::new();
        while let Ok(proposal) = proposed.try_recv() {
            unread.push(proposal);
        }
        unread
    }

    /// Waits for the settlement to end, and returns what it answered and every proposal it made
    /// that the model had not read yet.
    async fn finish(self) -> (Option<u64>, Vec<Proposal>) {
        // The publishers stay bound until the settlement ended, so it never sees one go away.
        let Self {
            leads: _leads,
            confirmations: _confirmations,
            next_leadership_applied: _next_leadership_applied,
            applied: _applied,
            leadership: _leadership,
            mut proposed,
            stop: _stop,
            settlement,
        } = self;
        let settled = settlement
            .await
            .assured("the settlement task ends on its own and is never aborted");
        let unread = Self::drain(&mut proposed);
        (settled, unread)
    }
}

#[test]
fn shuttle_a_barrier_refused_for_the_lease_is_proposed_once_more_once_this_node_can_write() {
    explore(|| {
        block_on(async {
            let mut model = Model::start();
            assert_eq!(model.next_proposal().await, Proposal::RefusedForLease);
            // Entries this node applies meanwhile change nothing that refused the barrier.
            model.applied.send_replace(1);
            model.applied.send_replace(2);
            task::yield_now().await;
            assert!(
                model.unread_proposals().is_empty(),
                "the barrier was proposed again while its lease refusal held"
            );
            model.confirmations.send_replace(1);
            assert_eq!(model.next_proposal().await, Proposal::Recorded);
            let (settled, unread) = model.finish().await;
            assert_eq!(settled, Some(BARRIER_REVISION));
            assert!(
                unread.is_empty(),
                "a confirmed lease cost more than one proposal: {unread:?}"
            );
        });
    });
}

#[test]
fn shuttle_a_topology_change_leaving_the_lease_unconfirmed_costs_no_proposal() {
    explore(|| {
        block_on(async {
            let mut model = Model::start();
            assert_eq!(model.next_proposal().await, Proposal::RefusedForLease);
            // Leadership or membership changes while this node still leads its tenure and no
            // majority confirmed its lease since the refusal: nothing that refused the barrier
            // changed, so the barrier waits for the confirmation alone.
            model.leadership.send_replace(1);
            model.leadership.send_replace(2);
            task::yield_now().await;
            assert!(
                model.unread_proposals().is_empty(),
                "the barrier was proposed again while its lease refusal held"
            );
            model.confirmations.send_replace(1);
            assert_eq!(model.next_proposal().await, Proposal::Recorded);
            let (settled, unread) = model.finish().await;
            assert_eq!(settled, Some(BARRIER_REVISION));
            assert!(
                unread.is_empty(),
                "a confirmed lease cost more than one proposal: {unread:?}"
            );
        });
    });
}

#[test]
fn shuttle_can_write_racing_the_end_of_the_tenure_proposes_nothing_after_a_refusal_for_leadership()
{
    explore(|| {
        block_on(async {
            let mut model = Model::start();
            assert_eq!(model.next_proposal().await, Proposal::RefusedForLease);
            // A majority confirms the lease while another node takes the leadership over.
            model.confirmations.send_replace(1);
            model.leads.send_replace(false);
            model.leadership.send_replace(1);
            model.next_leadership_applied.send_replace(true);
            model.applied.send_replace(1);
            let (settled, proposals) = model.finish().await;
            match settled {
                Some(BARRIER_REVISION) => assert_eq!(
                    proposals,
                    [Proposal::Recorded],
                    "a barrier recorded before the tenure ended must be its last proposal"
                ),
                Some(NEXT_LEADERSHIP_REVISION) => assert!(
                    proposals.is_empty() || proposals == [Proposal::RefusedForLeadership],
                    "after the tenure ended the settlement proposed {proposals:?}"
                ),
                other => panic!("the move settled at {other:?}"),
            }
        });
    });
}

#[test]
fn shuttle_a_stopped_settlement_proposes_nothing_more() {
    explore(|| {
        block_on(async {
            let mut model = Model::start();
            assert_eq!(model.next_proposal().await, Proposal::RefusedForLease);
            model.stop.cancel();
            model.confirmations.send_replace(1);
            let (settled, proposals) = model.finish().await;
            assert!(
                settled.is_none() || settled == Some(BARRIER_REVISION),
                "a stopped settlement answered {settled:?}"
            );
            assert!(
                proposals.len() <= 1,
                "a stopped settlement kept proposing: {proposals:?}"
            );
            if settled.is_none() {
                assert!(
                    proposals.is_empty(),
                    "a settlement that answered its stop had proposed again: {proposals:?}"
                );
            }
        });
    });
}
