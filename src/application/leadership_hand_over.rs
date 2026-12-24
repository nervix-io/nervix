//! Handing leadership over while this node leads without graphs.
//!
//! Layer: control plane.
//! - **Owns.** Deciding, while this node leads and runs no graph because it could not build the
//!   committed ones, which voter leads in its place, and asking the voters to elect it, once in each
//!   term this node leads.
//! - **Depends on.** The application progress this incarnation records and the others report to it,
//!   the leadership and membership consensus publishes, and the cluster's availability view, which
//!   the node's service holds.
//! - **Must not know.** What a graph holds, why it does not build, schedules, or how voters elect.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "decides when a node without graphs gives up leadership"
    )
)]

use std::{collections::BTreeSet, future::Future};

use nervix_consensus::{Administrator, LeaderTenure, Observer};
use nervix_interconnect::ApplicationProgress;
use nervix_models::{ClusterNodeIdentity, ClusterNodeName};
use nervix_primitives::{
    sync::{Arc, CancellationToken},
    task::{self, JoinHandle},
};
use tracing::{info, warn};

use super::{
    completion::{
        ApplicationProgressState,
        observation::{
            AvailabilityWatch as _, LeadershipWatch as _, ObservedAvailability, ObservedLeadership,
        },
    },
    session_service::SessionServiceImpl,
};
use crate::cluster::ClusterHandle;

/// A leadership this node gives up.
#[derive(Debug, PartialEq, Eq)]
struct HandOver {
    /// The tenure that ends.
    tenure: LeaderTenure,
    /// The voter that leads next.
    successor: ClusterNodeName,
}

impl HandOver {
    /// What the node whose record is `local` gives up while it observes `tenure`: the tenure it
    /// leads while it runs no graph, because it could not build the committed ones, to the first of
    /// `voters`, in node order, whose record says that it runs graphs. A leader without graphs moves
    /// no work and answers every change of a graph as failed, so any such voter leads better. Absent
    /// while no voter is known to run graphs, because no other leader could do more then.
    fn decide(
        local: &ApplicationProgress,
        tenure: Option<LeaderTenure>,
        voters: &[ApplicationProgress],
    ) -> Option<Self> {
        let tenure = tenure?;
        if tenure.leader_id() != local.identity.node_id() || !local.runs_no_graph() {
            return None;
        }
        let successor = voters.iter().find(|voter| voter.runs_graphs())?;
        Some(Self {
            tenure,
            successor: successor.identity.node_id().clone(),
        })
    }
}

/// The voters as this node knows them, and the election it can ask of them.
trait Electorate: Send + Sync + 'static {
    /// The leadership this node observes.
    type Leadership: ObservedLeadership;

    /// The availability view this node holds.
    type Availability: ObservedAvailability;

    /// The leadership this node observes. A change of the voters is a change of it.
    fn leadership(&self) -> &Self::Leadership;

    /// The availability view this node holds.
    fn availability(&self) -> &Self::Availability;

    /// The current run of every voter that is live and has not said that it is stopping.
    fn staying_voters(&self) -> impl Future<Output = BTreeSet<ClusterNodeIdentity>> + Send;

    /// Asks the voters to elect `successor` at once. Answers `false` once consensus stopped.
    fn elect(&self, successor: &ClusterNodeName) -> impl Future<Output = bool> + Send;
}

/// The voters of the cluster this node belongs to.
struct ClusterElectorate {
    consensus: Observer,
    administrator: Administrator,
    cluster: Arc<ClusterHandle>,
}

impl Electorate for ClusterElectorate {
    type Availability = ClusterHandle;
    type Leadership = Observer;

    fn leadership(&self) -> &Observer {
        &self.consensus
    }

    fn availability(&self) -> &ClusterHandle {
        &self.cluster
    }

    async fn staying_voters(&self) -> BTreeSet<ClusterNodeIdentity> {
        let voters = self.consensus.membership_voter_ids().await;
        let available = self.cluster.availability_state().await;
        let staying = available.staying_node_ids();
        available
            .live_identities()
            .into_iter()
            .filter(|run| voters.contains(run.node_id()) && staying.contains(run.node_id()))
            .collect()
    }

    async fn elect(&self, successor: &ClusterNodeName) -> bool {
        let asked = self
            .administrator
            .transfer_leadership_to(successor.clone())
            .await;
        match asked {
            Ok(()) => true,
            Err(error) => {
                warn!(
                    %successor,
                    %error,
                    "could not hand leadership over, because this node's consensus stopped"
                );
                false
            }
        }
    }
}

/// Hands leadership over whenever this incarnation leads without graphs.
struct LeadershipHandOver<E> {
    progress: ApplicationProgressState,
    electorate: E,
}

impl<E: Electorate> LeadershipHandOver<E> {
    /// Runs until this incarnation runs graphs, which it then does for as long as it lives, until
    /// `shutdown`, or until consensus stops.
    async fn run(self, shutdown: CancellationToken) {
        let mut progress = self.progress.observer();
        let mut leadership = self.electorate.leadership().watch();
        loop {
            task::consume_budget().await;
            // Registered before the decision reads anything, as the two above are, so a change that
            // races the decision ends the wait below.
            let mut availability = self.electorate.availability().watch().await;
            let local = progress.observe();
            if local.runs_graphs() {
                return;
            }
            let voters = self.electorate.staying_voters().await;
            let reported = self.progress.progress_of(&voters);
            let open = match HandOver::decide(&local, leadership.tenure(), &reported) {
                Some(hand_over) => self.complete(hand_over, &mut leadership, &shutdown).await,
                None => {
                    nervix_primitives::select! {
                        _ = shutdown.cancelled() => false,
                        () = progress.changed() => true,
                        changed = leadership.changed() => changed,
                        () = availability.changed() => true,
                    }
                }
            };
            if !open {
                return;
            }
        }
    }

    /// Asks the voters to elect the successor, and waits until this node's tenure ended. A leader
    /// that asked accepts no more entries and sends no more heartbeats, so when the successor does
    /// not win, the other voters elect a leader once their election timeout passed, and the tenure
    /// ends without a second request. Answers `false` once `shutdown` began or consensus stopped.
    async fn complete(
        &self,
        hand_over: HandOver,
        leadership: &mut <E::Leadership as ObservedLeadership>::Watch,
        shutdown: &CancellationToken,
    ) -> bool {
        info!(
            successor = %hand_over.successor,
            term = hand_over.tenure.term(),
            "this node leads but runs no graph, because it could not build the committed ones; \
             handing leadership to a voter that runs graphs"
        );
        if !self.electorate.elect(&hand_over.successor).await {
            return false;
        }
        nervix_primitives::select! {
            _ = shutdown.cancelled() => false,
            ended = leadership.tenure_differs_from(Some(&hand_over.tenure)) => ended,
        }
    }
}

/// Hands leadership to a voter that runs graphs whenever this node leads without any.
pub(super) fn spawn(service: &SessionServiceImpl, shutdown: CancellationToken) -> JoinHandle<()> {
    let administrator = service.inner.consensus_administrator.clone();
    let hand_over = LeadershipHandOver {
        progress: service.inner.application_progress.clone(),
        electorate: ClusterElectorate {
            consensus: administrator.observer(),
            administrator,
            cluster: service.inner.cluster.clone(),
        },
    };
    task::spawn(hand_over.run(shutdown))
}

#[cfg(test)]
mod model {
    //! The voters the owner tests and the Shuttle check give a hand-over in place of a cluster.

    use nervix_interconnect::ApplicationProgressPhase;
    use nervix_primitives::sync::watch;

    use super::*;
    use crate::application::completion::{
        model::{ModelLeadership, identity, tenure},
        observation::AvailabilityWatch,
    };

    /// `run`'s record once it prepared a revision, so it runs graphs.
    pub(super) fn with_graphs(run: &ClusterNodeIdentity) -> ApplicationProgress {
        let mut record = ApplicationProgress::new(run.clone());
        record.advance(ApplicationProgressPhase::RuntimePrepared, 7);
        record
    }

    /// `run`'s record once it could not build the graphs of its first revision.
    pub(super) fn without_graphs(run: &ClusterNodeIdentity) -> ApplicationProgress {
        let mut record = ApplicationProgress::new(run.clone());
        record.refuse_graphs(7);
        record
    }

    /// The runs of the voters that stay, as the test publishes them.
    #[derive(Clone)]
    pub(super) struct ModelAvailability(watch::Sender<BTreeSet<ClusterNodeIdentity>>);

    pub(super) struct ModelAvailabilityWatch(watch::Receiver<BTreeSet<ClusterNodeIdentity>>);

    impl ObservedAvailability for ModelAvailability {
        type Watch<'a> = ModelAvailabilityWatch;

        async fn watch(&self) -> ModelAvailabilityWatch {
            ModelAvailabilityWatch(self.0.subscribe())
        }

        async fn live(&self) -> BTreeSet<ClusterNodeIdentity> {
            self.0.borrow().clone()
        }
    }

    impl AvailabilityWatch for ModelAvailabilityWatch {
        async fn changed(&mut self) {
            if self.0.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    /// One election this node asked its voters for.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(super) struct Asked {
        pub(super) term: u64,
        pub(super) successor: ClusterNodeName,
    }

    /// Voters that record whom they are asked to elect. The test publishes every election.
    #[derive(Clone)]
    pub(super) struct ModelElectorate {
        leadership: ModelLeadership,
        availability: ModelAvailability,
        asked: watch::Sender<Vec<Asked>>,
    }

    impl ModelElectorate {
        /// Voters that no node leads and of which none is known to stay yet.
        pub(super) fn new() -> Self {
            let (availability, _) = watch::channel(BTreeSet::new());
            let (asked, _) = watch::channel(Vec::new());
            Self {
                leadership: ModelLeadership::new(None),
                availability: ModelAvailability(availability),
                asked,
            }
        }

        /// `run` wins the election of `term`.
        pub(super) fn elected(&self, run: &ClusterNodeIdentity, term: u64) {
            self.leadership.observe(Some(tenure(run, term)));
        }

        /// `run` is a voter that is live and stays.
        pub(super) fn stays(&self, run: &ClusterNodeIdentity) {
            self.availability.0.send_modify(|staying| {
                staying.insert(run.clone());
            });
        }

        /// Every election asked for so far, with a wake for each further one.
        pub(super) fn asked(&self) -> watch::Receiver<Vec<Asked>> {
            self.asked.subscribe()
        }
    }

    impl Electorate for ModelElectorate {
        type Availability = ModelAvailability;
        type Leadership = ModelLeadership;

        fn leadership(&self) -> &ModelLeadership {
            &self.leadership
        }

        fn availability(&self) -> &ModelAvailability {
            &self.availability
        }

        async fn staying_voters(&self) -> BTreeSet<ClusterNodeIdentity> {
            self.availability.live().await
        }

        async fn elect(&self, successor: &ClusterNodeName) -> bool {
            let Some(led) = self.leadership.watch().tenure() else {
                return false;
            };
            self.asked.send_modify(|asked| {
                asked.push(Asked {
                    term: led.term(),
                    successor: successor.clone(),
                });
            });
            true
        }
    }

    /// A hand-over that runs on a node which has not tried its first revision yet, among voters the
    /// test controls.
    pub(super) struct RunningHandOver {
        pub(super) local: ClusterNodeIdentity,
        pub(super) progress: ApplicationProgressState,
        pub(super) electorate: ModelElectorate,
        pub(super) shutdown: CancellationToken,
        pub(super) task: JoinHandle<()>,
    }

    impl RunningHandOver {
        pub(super) fn start() -> Self {
            let local = identity("node-3", 9);
            let progress = ApplicationProgressState::new(local.clone());
            let electorate = ModelElectorate::new();
            let hand_over = LeadershipHandOver {
                progress: progress.clone(),
                electorate: electorate.clone(),
            };
            let shutdown = CancellationToken::new();
            let task = task::spawn(hand_over.run(shutdown.clone()));
            Self {
                local,
                progress,
                electorate,
                shutdown,
                task,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use meticulous::ResultExt as _;
    use nervix_primitives::sync::watch;

    use super::{
        model::{Asked, RunningHandOver, with_graphs, without_graphs},
        *,
    };
    use crate::application::completion::model::{identity, tenure};

    const TERM: u64 = 4;
    const NEXT_TERM: u64 = 5;
    const LATER_TERM: u64 = 6;
    const LAST_TERM: u64 = 7;
    const BOUND: Duration = Duration::from_secs(30);

    #[test]
    fn a_leader_without_graphs_is_followed_by_the_first_voter_that_runs_them() {
        let local = identity("node-3", 9);
        let voters = [
            without_graphs(&identity("node-1", 1)),
            with_graphs(&identity("node-2", 2)),
            without_graphs(&local),
            with_graphs(&identity("node-4", 4)),
        ];
        assert_eq!(
            HandOver::decide(&without_graphs(&local), Some(tenure(&local, TERM)), &voters),
            Some(HandOver {
                tenure: tenure(&local, TERM),
                successor: identity("node-2", 2).node_id().clone(),
            })
        );
    }

    #[test]
    fn a_node_gives_up_nothing_that_another_leader_would_do_better() {
        let local = identity("node-3", 9);
        let other = identity("node-1", 1);
        let running = [with_graphs(&other), without_graphs(&local)];
        let led = Some(tenure(&local, TERM));
        let refused = without_graphs(&local);

        let decide = HandOver::decide;
        assert_eq!(
            decide(&refused, None, &running),
            None,
            "a node that observes no leader leads nothing"
        );
        assert_eq!(
            decide(&refused, Some(tenure(&other, TERM)), &running),
            None,
            "a follower has no leadership to give up"
        );
        assert_eq!(
            decide(&with_graphs(&local), led.clone(), &running),
            None,
            "a leader that runs graphs keeps leading"
        );
        assert_eq!(
            decide(
                &ApplicationProgress::new(local.clone()),
                led.clone(),
                &running
            ),
            None,
            "a leader that has not tried its first revision yet may still build it"
        );
        let refusing = [without_graphs(&other), without_graphs(&local)];
        assert_eq!(
            decide(&refused, led.clone(), &refusing),
            None,
            "no voter runs graphs"
        );
        let silent = [ApplicationProgress::new(other)];
        assert_eq!(
            decide(&refused, led, &silent),
            None,
            "a voter that has not prepared a revision is not known to run graphs"
        );
    }

    /// Waits until the voters were asked for `count` elections in all, and returns them.
    async fn asked_elections(asked: &mut watch::Receiver<Vec<Asked>>, count: usize) -> Vec<Asked> {
        nervix_primitives::time::timeout(BOUND, async {
            loop {
                let all = asked.borrow_and_update().clone();
                if all.len() >= count {
                    return all;
                }
                asked
                    .changed()
                    .await
                    .assured("the test holds the electorate, which owns the sender");
            }
        })
        .await
        .assured("a hand-over is asked for within its test bound")
    }

    /// Lets the task run until it waits again, so an election it should not ask for would be asked.
    async fn settle() {
        for _ in 0..200 {
            task::yield_now().await;
        }
    }

    /// The election of `successor` this node asks for in `term`.
    fn asked_for(successor: &ClusterNodeIdentity, term: u64) -> Asked {
        Asked {
            term,
            successor: successor.node_id().clone(),
        }
    }

    /// Waits until the hand-over ended by itself.
    async fn ended(task: JoinHandle<()>) {
        nervix_primitives::time::timeout(BOUND, task)
            .await
            .assured("the hand-over ends within its test bound")
            .assured("the hand-over ends without panicking");
    }

    #[nervix_primitives::test]
    async fn a_leader_without_graphs_waits_for_a_voter_that_runs_them_and_stays() {
        let node = RunningHandOver::start();
        let mut asked = node.electorate.asked();
        let refusing = identity("node-1", 1);
        let running = identity("node-2", 2);
        let live = BTreeSet::from([refusing.clone(), running.clone()]);

        node.progress.refuse_graphs(7);
        node.electorate.elected(&node.local, TERM);
        node.electorate.stays(&refusing);
        node.progress
            .record_report(without_graphs(&refusing), &live);
        settle().await;
        assert!(asked.borrow().is_empty(), "no voter runs graphs");

        node.progress.record_report(with_graphs(&running), &live);
        settle().await;
        assert!(
            asked.borrow().is_empty(),
            "the voter that runs graphs is not there to lead"
        );

        node.electorate.stays(&running);
        assert_eq!(
            asked_elections(&mut asked, 1).await,
            vec![asked_for(&running, TERM)]
        );
    }

    #[nervix_primitives::test]
    async fn leadership_is_handed_over_once_in_each_term_until_this_node_runs_graphs() {
        let node = RunningHandOver::start();
        let mut asked = node.electorate.asked();
        let voter = identity("node-1", 1);
        let live = BTreeSet::from([voter.clone()]);

        node.electorate.stays(&voter);
        node.progress.record_report(with_graphs(&voter), &live);
        node.progress.refuse_graphs(7);
        node.electorate.elected(&node.local, TERM);
        let first = asked_for(&voter, TERM);
        assert_eq!(asked_elections(&mut asked, 1).await, vec![first.clone()]);

        node.progress.refuse_graphs(8);
        settle().await;
        assert_eq!(
            asked.borrow().len(),
            1,
            "one request ends a tenure, whatever this node learns before the election"
        );
        node.electorate.elected(&voter, NEXT_TERM);
        node.progress.refuse_graphs(9);
        settle().await;
        assert_eq!(
            asked.borrow().len(),
            1,
            "a node that no longer leads asks for nothing"
        );

        node.electorate.elected(&node.local, LATER_TERM);
        assert_eq!(
            asked_elections(&mut asked, 2).await,
            vec![first, asked_for(&voter, LATER_TERM)],
            "a later election is answered like the first"
        );
        node.electorate.elected(&voter, LAST_TERM);
        node.progress.record_runtime_prepared(10, None);
        ended(node.task).await;
        assert!(
            !node.shutdown.is_cancelled(),
            "a node that runs graphs has nothing left to hand over"
        );
    }

    #[nervix_primitives::test]
    async fn a_stop_ends_the_wait_for_an_election_that_has_not_come() {
        let node = RunningHandOver::start();
        let mut asked = node.electorate.asked();
        let voter = identity("node-1", 1);

        node.electorate.stays(&voter);
        node.progress
            .record_report(with_graphs(&voter), &BTreeSet::from([voter.clone()]));
        node.progress.refuse_graphs(7);
        node.electorate.elected(&node.local, TERM);
        asked_elections(&mut asked, 1).await;

        node.shutdown.cancel();
        ended(node.task).await;
        assert_eq!(*asked.borrow(), vec![asked_for(&voter, TERM)]);
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use meticulous::ResultExt as _;
    use nervix_model_harness::shuttle::{check_pct, check_random};
    use nervix_primitives::thread;
    use shuttle::future::block_on;

    use super::{
        model::{Asked, RunningHandOver, with_graphs},
        *,
    };
    use crate::application::completion::model::{MODEL_THREAD_JOINS, identity};

    const RANDOM_ITERATIONS: usize = 2_000;
    const PCT_ITERATIONS: usize = 2_000;
    const PCT_DEPTH: usize = 3;
    const TERM: u64 = 3;
    const NEXT_TERM: u64 = 4;

    /// This node finds that it cannot build its graphs, wins an election, learns that a voter is
    /// live and hears that this voter runs graphs, in any order. The task reads all four and waits
    /// for a change of each, so whichever it learns last makes it ask. It asks once, although the
    /// voter's election reaches it later.
    fn what_a_hand_over_needs_arriving_in_any_order() {
        let RunningHandOver {
            local,
            progress,
            electorate,
            shutdown,
            task,
        } = RunningHandOver::start();
        let voter = identity("node-1", 1);
        let mut asked = electorate.asked();

        let refusing = progress.clone();
        let refusal = thread::spawn(move || refusing.refuse_graphs(7));
        let voters = electorate.clone();
        let discovered = voter.clone();
        let election = thread::spawn(move || {
            voters.elected(&local, TERM);
            voters.stays(&discovered);
        });
        let reported = with_graphs(&voter);
        let live = BTreeSet::from([voter.clone()]);
        let report = thread::spawn(move || progress.record_report(reported, &live));
        refusal.join().assured(MODEL_THREAD_JOINS);
        election.join().assured(MODEL_THREAD_JOINS);
        report.join().assured(MODEL_THREAD_JOINS);

        block_on(async {
            while asked.borrow_and_update().is_empty() {
                asked
                    .changed()
                    .await
                    .assured("the check holds the electorate, which owns the sender");
            }
        });
        electorate.elected(&voter, NEXT_TERM);
        shutdown.cancel();
        block_on(task).assured("the hand-over ends without panicking");
        assert_eq!(
            *asked.borrow(),
            vec![Asked {
                term: TERM,
                successor: voter.node_id().clone(),
            }]
        );
    }

    #[test]
    fn shuttle_a_leader_without_graphs_hands_over_once_whatever_it_learns_last() {
        check_random(
            what_a_hand_over_needs_arriving_in_any_order,
            RANDOM_ITERATIONS,
        );
        check_pct(
            what_a_hand_over_needs_arriving_in_any_order,
            PCT_ITERATIONS,
            PCT_DEPTH,
        );
    }
}
