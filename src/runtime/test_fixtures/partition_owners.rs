//! The owners of a partition that a test has in place of a whole second node.
//!
//! Layer: test harness.
//!
//! - **Owns.** An owner on another node that answers only what a test lets it, and an owner on this
//!   node that a planned move of its partition holds at rest.
//! - **Depends on.** Authenticated loopback transports, the runtime's ownership handoff and the
//!   runtime's test fixtures.
//! - **Must not know.** Who asks the owner, or what becomes of the work that waits for its answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{
    BranchClaimRequest, BranchExchangeRefusal, BranchOwnershipAnswer, BranchOwnershipResponse,
    BranchTableEntryWire, BranchTableStanding,
};
use nervix_models::Unit;

use super::{
    owner_questions::{ClaimAnswers, LateAnswer, OwnerQuestions},
    *,
};

/// The owner of a partition on another node, which takes every question and answers none, as an
/// owner does that is itself held up while its connection stays alive. It answers the questions for
/// its table once a test gives it one, and refuses every question once its node lost its graphs.
pub(in crate::runtime) struct SilentOwner {
    pub(in crate::runtime) node: ClusterNodeName,
    /// The transport of the node beside the owner, which hears of the owner's departure.
    local: Transport,
    /// The owner's own transport, whose listener stays up for as long as the test runs.
    transport: Transport,
    pub(super) asked: watch::Receiver<OwnerQuestions>,
    pub(super) late_answer: watch::Sender<Option<LateAnswer>>,
    /// The whole table, as every question for it is answered.
    table: watch::Sender<Option<BranchOwnershipAnswer>>,
    /// Catalog shards and takeover answers this owner serves during a partition transition.
    claims: watch::Sender<ClaimAnswers>,
}

impl SilentOwner {
    /// Attaches `runtime` to a cluster as `node-1`, whose peer `node-2` is a silent owner.
    pub(in crate::runtime) async fn beside(runtime: &Runtime) -> Self {
        let authority = crate::application::test_fixtures::TestCertificateAuthority::generate();
        let local_node = named::<ClusterNodeName>("node-1");
        let node = named::<ClusterNodeName>("node-2");
        let transport = authority.interconnect("test", &node).await;
        let (asking, asked) = watch::channel(OwnerQuestions::default());
        let asking_for_table = asking.clone();
        let asking_for_claims = asking.clone();
        let (late_answer, answers) = watch::channel(None);
        let refusals = answers.clone();
        let (claims, claim_answers) = watch::channel(ClaimAnswers::default());
        transport
            .register_handler::<BranchClaimRequest, _, _>(move |_context, request| {
                asking_for_claims.send_modify(|asked| asked.note_claim(&request));
                ClaimAnswers::to(request, claim_answers.clone())
            })
            .expect("the owner registers its handler for partition claims once");
        transport
            .register_handler::<nervix_interconnect::BranchOwnershipRequest, _, _>(
                move |_context, request| {
                    asking.send_modify(|asked| asked.note(&request));
                    LateAnswer::to(request, answers.clone())
                },
            )
            .expect("the owner registers its handler for decisions once");
        let (table, tables) = watch::channel(None::<BranchOwnershipAnswer>);
        transport
            .register_handler::<nervix_interconnect::BranchTablePageRequest, _, _>(
                move |_context, _request| {
                    asking_for_table.send_modify(|asked| asked.about_branches = true);
                    let mut tables = tables.clone();
                    let mut refusals = refusals.clone();
                    async move {
                        let lost_graphs =
                            |answer: &Option<LateAnswer>| *answer == Some(LateAnswer::RunsNoGraph);
                        let answer = nervix_primitives::select! {
                            biased;
                            lost = refusals.wait_for(lost_graphs) => match lost {
                                Ok(_) => Some(Err(BranchExchangeRefusal::RunsNoGraph)),
                                Err(_) => None,
                            },
                            table = tables.wait_for(Option::is_some) => match table {
                                Ok(table) => table.clone().map(Ok),
                                Err(_) => None,
                            },
                        };
                        match answer {
                            Some(result) => BranchOwnershipResponse { result },
                            // The test ended before the owner had an answer.
                            None => std::future::pending().await,
                        }
                    }
                },
            )
            .expect("the owner registers its handler for its table once");
        let local = authority.interconnect("test", &local_node).await;
        local.register_outbound_target(node.clone(), transport.local_addr().into());
        attach_loopback_cluster_over(runtime, &local_node, local.clone()).await;
        Self {
            node,
            local,
            transport,
            asked,
            late_answer,
            table,
            claims,
        }
    }

    /// Has the owner answer every question for its table from now on, the ones it has taken already
    /// included: its table is at `version` and holds `branches`.
    pub(in crate::runtime) fn answer_with(
        &self,
        version: u64,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) {
        let mut entries = Vec::new();
        for (key, incarnation) in branches {
            entries.push(BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(key)),
                incarnation,
                standing: BranchTableStanding::Living,
                wasm: nervix_models::BranchWasmStates::none(),
            });
        }
        let total = u64::try_from(entries.len()).expect("a test table has few branches");
        self.table.send_replace(Some(BranchOwnershipAnswer::Table {
            start: parametrizer_partition::test_table_start(),
            version,
            total,
            entries,
        }));
    }

    /// From now on the owner's node runs no graph, as one that restarted and could not build the
    /// committed ones, and says so to everybody who asks or has asked.
    pub(in crate::runtime) fn lose_graphs(&self) {
        self.late_answer.send_replace(Some(LateAnswer::RunsNoGraph));
    }

    /// Waits until this owner was asked about a branch.
    pub(in crate::runtime) async fn until_asked(&mut self) {
        timeout(
            Duration::from_secs(30),
            self.asked.wait_for(|asked| asked.about_branches),
        )
        .await
        .expect("the partition's owner is asked about a branch")
        .expect("the owner keeps its handler");
    }

    /// Takes the owner's node out of the membership of the node beside it, as a node that died or
    /// left is taken out, so that no question to the owner is answered any more.
    pub(in crate::runtime) fn leave(&self) {
        self.local
            .replace_live_nodes(&std::collections::BTreeSet::from([self
                .local
                .node_id()
                .clone()]));
    }

    /// From now on the owner confirms its table to everybody who asks or has asked about it. The
    /// test has put the table in place by then, as an owner does before it confirms one.
    pub(in crate::runtime) fn confirm_table(&self) {
        self.late_answer
            .send_replace(Some(LateAnswer::TableConfirmed));
    }

    /// From now on the owner answers nothing again. Whatever it answered so far stays answered.
    pub(in crate::runtime) fn fall_silent(&self) {
        self.late_answer.send_replace(None);
    }

    /// The owner's node is a member again to the node beside it, as one that is back in reach.
    pub(in crate::runtime) fn come_back(&self) {
        self.local.replace_live_nodes(&BTreeSet::from([
            self.local.node_id().clone(),
            self.node.clone(),
        ]));
        self.local
            .register_outbound_target(self.node.clone(), self.transport.local_addr().into());
    }

    /// Waits until this owner was asked whether the table of the node beside it is still its own.
    pub(in crate::runtime) async fn until_asked_about_its_table(&mut self) {
        self.until_asked_about_its_table_times(1).await;
    }

    /// The same until it was asked `times` times in all.
    pub(in crate::runtime) async fn until_asked_about_its_table_times(&mut self, times: u64) {
        timeout(
            Duration::from_secs(30),
            self.asked.wait_for(|asked| asked.about_table >= times),
        )
        .await
        .expect("the partition's owner is asked about its table")
        .expect("the owner keeps its handler");
    }

    /// How many times it was asked that so far.
    pub(in crate::runtime) fn times_asked_about_its_table(&self) -> u64 {
        self.asked.borrow().about_table
    }

    pub(in crate::runtime) fn was_asked_about_its_table(&self) -> bool {
        self.times_asked_about_its_table() > 0
    }

    /// Sets the keys that `holder`'s claim catalog reports as given to `claimant`.
    pub(in crate::runtime) fn catalog_holds(
        &self,
        holder: Unit,
        claimant: Unit,
        keys: &[BranchKey],
    ) {
        self.claims.send_modify(|claims| {
            claims.catalogs.insert((holder, claimant), keys.to_vec());
        });
    }

    /// Marks `keys` as settled on the claimant so takeover questions answer `Settled`.
    pub(in crate::runtime) fn settle_takeover(&self, keys: &[BranchKey]) {
        self.claims.send_modify(|claims| {
            claims.settled.extend(keys.iter().cloned());
        });
    }

    /// Holds catalog and takeover answers until [`Self::answer_claims`] is called.
    pub(in crate::runtime) fn silence_claims(&self) {
        self.claims.send_modify(|claims| {
            claims.silent = true;
        });
    }

    /// Lets catalog and takeover requests answer according to the configured state.
    pub(in crate::runtime) fn answer_claims(&self) {
        self.claims.send_modify(|claims| {
            claims.silent = false;
        });
    }

    /// How many times a partition claim catalog shard was requested.
    pub(in crate::runtime) fn times_asked_about_catalogs(&self) -> u64 {
        self.asked.borrow().about_catalogs
    }

    /// Observes a new catalog request without letting the owner's answer go through.
    pub(in crate::runtime) async fn until_asked_about_another_catalog(&mut self, before: u64) {
        self.asked
            .wait_for(|asked| asked.about_catalogs > before)
            .await
            .assured("the owner keeps its handler");
    }

    /// How many times a takeover question was asked.
    pub(in crate::runtime) fn times_asked_about_takeovers(&self) -> u64 {
        self.asked.borrow().about_takeovers
    }

    /// Waits until this owner was asked whether a claimant has taken over a given-away key.
    pub(in crate::runtime) async fn until_asked_about_takeover(&mut self) {
        timeout(
            Duration::from_secs(30),
            self.asked.wait_for(|asked| asked.about_takeovers > 0),
        )
        .await
        .expect("the partition's owner is asked to settle a takeover")
        .expect("the owner keeps its handler");
    }
}

/// A planned move of a partition whose owner is on this node, from the copy of the owner's registry
/// on. The owner rests until the move ends.
pub(in crate::runtime) struct RestingOwner {
    runtime: Runtime,
    domain: DomainName,
    /// What the move holds: the partition's unit alone.
    targets: EntityGateTargets,
    /// The step of the move the hold is kept for.
    held_for: nervix_models::GateOperation,
}

impl RestingOwner {
    /// Holds the only partition of `parametrizer` and copies its owner's registry, as the leader of
    /// the move asks this node to.
    pub(in crate::runtime) async fn copied_from(
        runtime: &Runtime,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
    ) -> Self {
        Self::of_partition(runtime, domain, parametrizer, Unit::SINGLE).await
    }

    /// Holds the partition `unit` of `parametrizer` and copies its owner's registry, as the leader
    /// of the move asks this node to.
    pub(in crate::runtime) async fn of_partition(
        runtime: &Runtime,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> Self {
        let partition = NodeRef::new(ModelKind::Parametrizer, ModelName::from(parametrizer));
        let targets = EntityGateTargets::Units(vec![NodeUnitRef::new(partition.clone(), unit)]);
        let held_for = nervix_models::GateOperation::Move(nervix_models::MoveStep {
            id: nervix_models::MoveId::from_u128(1),
            leader: named("node-1"),
            term: 1,
            recorded_at: 1,
        });
        let held = runtime.freeze_drained_ownership_handoff(
            &held_for,
            domain,
            &[],
            &targets,
            nervix_interconnect::EntityGatePurpose::OwnershipHandoff,
        );
        assert!(
            held.is_drained(),
            "no relay feeds a parametrizer, so its hold has nothing to wait for"
        );
        runtime
            .copy_parametrizer_partition_for_move(&held_for, domain, &partition, unit)
            .await
            .expect("the move holds the partition it copies");
        Self {
            runtime: runtime.clone(),
            domain: domain.clone(),
            targets,
            held_for,
        }
    }

    /// Whether a question on this node watches for the end of the move.
    pub(in crate::runtime) fn is_waited_for(&self) -> bool {
        self.runtime
            .inner
            .handoff_releases
            .is_awaited(nervix_interconnect::HandoffRelease::ServicesChanged)
    }

    /// Waits until a question on this node watches for the end of the move.
    pub(in crate::runtime) async fn until_waited_for(&self) {
        timeout(Duration::from_secs(30), async {
            while !self.is_waited_for() {
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("a question meets the owner that rests");
    }

    /// Ends the move without another owner, as this node does once the move is given up.
    pub(in crate::runtime) fn give_up(self) {
        let node = &self.runtime.inner;
        Runtime::lift_ownership_freeze(
            &node.frozen_ownership_handoff_entities,
            &node.handoff_releases,
            &self.domain,
            &self.targets,
            &self.held_for,
        );
    }
}
