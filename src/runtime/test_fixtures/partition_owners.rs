//! The owners of a partition that a test has in place of a whole second node.
//!
//! Layer: test harness.
//!
//! - **Owns.** An owner on another node that answers about its branches only what a test lets it, and
//!   an owner on this node that a planned move of its partition holds at rest.
//! - **Depends on.** Authenticated loopback transports, the runtime's ownership handoff and the
//!   runtime's test fixtures.
//! - **Must not know.** Who asks the owner, or what becomes of the work that waits for its answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{
    BranchExchangeRefusal, BranchOwnershipAnswer, BranchOwnershipResponse, BranchTableEntryWire,
    BranchTableStanding,
};

use super::*;

/// The owner of a partition on another node, which takes every question about its branches and
/// answers none, as an owner does that is itself held up while its connection stays alive. It
/// answers the questions for its table once a test gives it one, and refuses every question once
/// its node lost its graphs.
pub(in crate::runtime) struct SilentOwner {
    pub(in crate::runtime) node: ClusterNodeName,
    /// The transport of the node beside the owner, which hears of the owner's departure.
    local: Transport,
    /// Kept so that the owner's listener stays up for as long as the test runs.
    _transport: Transport,
    asked: watch::Receiver<bool>,
    /// The whole table, as every question for it is answered.
    table: watch::Sender<Option<BranchOwnershipAnswer>>,
    /// Whether the owner's node lost its graphs, so that it answers after all: with nothing.
    without_graphs: watch::Sender<bool>,
}

impl SilentOwner {
    /// Attaches `runtime` to a cluster as `node-1`, whose peer `node-2` is a silent owner.
    pub(in crate::runtime) async fn beside(runtime: &Runtime) -> Self {
        let authority = crate::application::test_fixtures::TestCertificateAuthority::generate();
        let local_node = named::<ClusterNodeName>("node-1");
        let node = named::<ClusterNodeName>("node-2");
        let transport = authority.interconnect("test", &node).await;
        let (asking, asked) = watch::channel(false);
        let asking_for_table = asking.clone();
        let (without_graphs, runs_no_graph) = watch::channel(false);
        let has_no_table = runs_no_graph.clone();
        transport
            .register_handler::<nervix_interconnect::BranchOwnershipRequest, _, _>(
                move |_context, _request| {
                    asking.send_replace(true);
                    let mut runs_no_graph = runs_no_graph.clone();
                    async move {
                        runs_no_graph
                            .wait_for(|runs_no_graph| *runs_no_graph)
                            .await
                            .assured("the owner lives as long as the test asks it");
                        nervix_interconnect::BranchOwnershipResponse {
                            result: Err(nervix_interconnect::BranchExchangeRefusal::RunsNoGraph),
                        }
                    }
                },
            )
            .expect("the owner registers its handler for decisions once");
        let (table, answers) = watch::channel(None::<BranchOwnershipAnswer>);
        transport
            .register_handler::<nervix_interconnect::BranchTablePageRequest, _, _>(
                move |_context, _request| {
                    asking_for_table.send_replace(true);
                    let mut answers = answers.clone();
                    let mut has_no_table = has_no_table.clone();
                    async move {
                        let answer = nervix_primitives::select! {
                            biased;
                            lost = has_no_table.wait_for(|lost| *lost) => match lost {
                                Ok(_) => Some(Err(BranchExchangeRefusal::RunsNoGraph)),
                                Err(_) => None,
                            },
                            table = answers.wait_for(Option::is_some) => match table {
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
            _transport: transport,
            asked,
            table,
            without_graphs,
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
            });
        }
        let total = u64::try_from(entries.len()).expect("a test table has few branches");
        self.table.send_replace(Some(BranchOwnershipAnswer::Table {
            version,
            total,
            entries,
        }));
    }

    /// From now on the owner's node runs no graph, as one that restarted and could not build the
    /// committed ones, and says so to everybody who asks or has asked.
    pub(in crate::runtime) fn lose_graphs(&self) {
        self.without_graphs.send_replace(true);
    }

    /// Waits until this owner was asked about a branch.
    pub(in crate::runtime) async fn until_asked(&mut self) {
        timeout(Duration::from_secs(30), self.asked.wait_for(|asked| *asked))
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
}

/// A planned move of a partition whose owner is on this node, from the copy of the owner's registry
/// on. The owner rests until the move ends.
pub(in crate::runtime) struct RestingOwner {
    runtime: Runtime,
    domain: DomainName,
    /// What the move holds: the partition's unit alone.
    targets: EntityGateTargets,
    coordination: CoordinationIdentity,
}

impl RestingOwner {
    /// Holds the only partition of `parametrizer` and copies its owner's registry, as the leader of
    /// the move asks this node to.
    pub(in crate::runtime) async fn copied_from(
        runtime: &Runtime,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
    ) -> Self {
        let partition = NodeRef::new(ModelKind::Parametrizer, ModelName::from(parametrizer));
        let targets =
            EntityGateTargets::Units(vec![NodeUnitRef::new(partition.clone(), Unit::SINGLE)]);
        let coordination = CoordinationIdentity::new(named("node-1"), 1, 1);
        let held = runtime.freeze_drained_ownership_handoff(&coordination, domain, &[], &targets);
        assert!(
            held.is_drained(),
            "no relay feeds a parametrizer, so its hold has nothing to wait for"
        );
        runtime
            .copy_parametrizer_partition_for_move(&coordination, domain, &partition, Unit::SINGLE)
            .await
            .expect("the move holds the partition it copies");
        Self {
            runtime: runtime.clone(),
            domain: domain.clone(),
            targets,
            coordination,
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
            &self.coordination,
        );
    }
}
