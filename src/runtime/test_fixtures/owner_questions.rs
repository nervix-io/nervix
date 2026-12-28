//! What a [`SilentOwner`] is asked, and what it answers after all.
//!
//! Layer: test harness.
//!
//! - **Owns.** Which kinds of questions such an owner was asked, the answers a test can have it give
//!   late, and what a test sees and says of the owner's table.
//! - **Depends on.** The handler of the owner's transport, which hands every question over.
//! - **Must not know.** Which unit asks, or what it does with the answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{
    BranchExchangeRefusal, BranchOwnershipAnswer, BranchOwnershipRequest, BranchOwnershipResponse,
};

use super::*;

/// What a [`SilentOwner`] was asked so far.
#[derive(Debug, Default)]
pub(super) struct OwnerQuestions {
    /// About one of its branches.
    pub(super) about_branches: bool,
    /// How many times whether the table another node holds is still its own.
    about_table: u64,
}

impl OwnerQuestions {
    /// Takes note of `request`.
    pub(super) fn note(&mut self, request: &BranchOwnershipRequest) {
        if let BranchOwnershipRequest::ConfirmTable { .. } = request {
            self.about_table = self
                .about_table
                .checked_add(1)
                .assured("a test asks an owner a handful of times");
        } else {
            self.about_branches = true;
        }
    }
}

/// What a [`SilentOwner`] answers after all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LateAnswer {
    /// That the table is its own, to whoever asks about its table.
    TableConfirmed,
    /// That it took the activity of a branch, to whoever reports any.
    ActivityTaken,
    /// That its node runs no graph, to everybody.
    RunsNoGraph,
}

impl LateAnswer {
    /// The answer to `request`, once the test has the owner give one.
    pub(super) async fn to(
        request: BranchOwnershipRequest,
        mut answers: watch::Receiver<Option<Self>>,
    ) -> BranchOwnershipResponse {
        loop {
            nervix_primitives::task::consume_budget().await;
            let answer = *answers.borrow_and_update();
            match (answer, &request) {
                (Some(Self::RunsNoGraph), _) => {
                    return BranchOwnershipResponse {
                        result: Err(BranchExchangeRefusal::RunsNoGraph),
                    };
                }
                (Some(Self::TableConfirmed), BranchOwnershipRequest::ConfirmTable { .. }) => {
                    return BranchOwnershipResponse {
                        result: Ok(BranchOwnershipAnswer::TableConfirmed),
                    };
                }
                (Some(Self::ActivityTaken), BranchOwnershipRequest::Report { .. }) => {
                    return BranchOwnershipResponse {
                        result: Ok(BranchOwnershipAnswer::Reported),
                    };
                }
                (Some(Self::TableConfirmed | Self::ActivityTaken) | None, _) => {}
            }
            answers
                .changed()
                .await
                .assured("the owner lives as long as the test asks it");
        }
    }
}

/// The owner of a partition on another node, which takes every question and answers none, as an
/// owner does that is itself held up while its connection stays alive.
pub(in crate::runtime) struct SilentOwner {
    pub(in crate::runtime) node: ClusterNodeName,
    /// The transport of the node beside the owner, which hears of the owner's departure.
    local: Transport,
    /// The owner's own transport, whose listener stays up for as long as the test runs.
    transport: Transport,
    asked: watch::Receiver<OwnerQuestions>,
    late_answer: watch::Sender<Option<LateAnswer>>,
}

impl SilentOwner {
    /// Attaches `runtime` to a cluster as `node-1`, whose peer `node-2` is a silent owner.
    pub(in crate::runtime) async fn beside(runtime: &Runtime) -> Self {
        let authority = crate::application::test_fixtures::TestCertificateAuthority::generate();
        let local_node = named::<ClusterNodeName>("node-1");
        let node = named::<ClusterNodeName>("node-2");
        let transport = authority.interconnect("test", &node).await;
        let (asking, asked) = watch::channel(OwnerQuestions::default());
        let (late_answer, answers) = watch::channel(None);
        transport
            .register_handler::<nervix_interconnect::BranchOwnershipRequest, _, _>(
                move |_context, request| {
                    asking.send_modify(|asked| asked.note(&request));
                    LateAnswer::to(request, answers.clone())
                },
            )
            .expect("the owner registers its handler once");
        let local = authority.interconnect("test", &local_node).await;
        local.register_outbound_target(node.clone(), transport.local_addr().into());
        attach_loopback_cluster_over(runtime, &local_node, local.clone()).await;
        Self {
            node,
            local,
            transport,
            asked,
            late_answer,
        }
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

    /// From now on the owner takes the activity of its branches, so that units take their input in,
    /// and says nothing about its table.
    pub(in crate::runtime) fn take_activity(&self) {
        self.late_answer
            .send_replace(Some(LateAnswer::ActivityTaken));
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
}
