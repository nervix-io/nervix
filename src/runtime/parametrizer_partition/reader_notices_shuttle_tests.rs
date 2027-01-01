//! A partition owner's notices to the nodes with sessions, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that these nodes are told once of every drain and of every removal of
//!   a branch, in the order in which the owner decided them, and never before the owner's followers
//!   heard of it.
//! - **Depends on.** The production follow of a partition's ended branches, the production
//!   decisions and rounds of its owner, and the Shuttle runner of the model harness.
//! - **Must not know.** Which nodes have sessions, or what they do with a notice.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::task::{spawn, yield_now};

use super::{
    super::{
        expiry::tests::{drain_idle, remove_drained},
        followers::{
            FollowerNews, FollowerTellRefusal,
            tests::{Stored, complete_table, node, owner_from, owning, service},
        },
        tests::{at, ordered, tenant},
    },
    *,
};

/// The owner's node, and the one node that follows it.
struct Nodes {
    home: Arc<ParametrizerPartitionService>,
    follower: Arc<ParametrizerPartitionService>,
}

impl FollowerNews for Nodes {
    fn reaches(&self, _follower: &ClusterNodeName) -> bool {
        true
    }

    fn store(&self, _owner: &mut ParametrizerPartition) -> Result<(), RemoteOperationFailure> {
        Ok(())
    }

    async fn tell(
        &self,
        _follower: &ClusterNodeName,
        news: BranchPublicationRequest,
    ) -> Result<HeldBranchTable, FollowerTellRefusal> {
        yield_now().await;
        self.follower
            .take_news(&owning(), &news, FormerViews::default, |version| {
                std::future::ready(complete_table(&self.home, version))
            })
            .await
            .map_err(FollowerTellRefusal::Operation)
    }
}

impl Nodes {
    /// The owner takes a decision, and tells its followers under the same lock.
    async fn decide(
        &self,
        decision: impl FnOnce(&mut ParametrizerPartition) -> Option<BranchTablePublication>,
    ) {
        let mut guard = self.home.owner.lock().await;
        let owner = guard.as_mut().assured("this node keeps its partition");
        let change = decision(owner);
        self.home
            .publish_table(owner, change.as_ref(), &FormerViews::default(), self)
            .await
            .assured("the follower answers whatever it hears");
    }

    /// The owner places the branch of `name`, whose first record came at `accepted_at`.
    async fn place(&self, name: &str, accepted_at: i64) {
        self.decide(|owner| {
            owner
                .place(ordered(&tenant(name)), at(accepted_at))
                .publication
        })
        .await;
    }

    /// The branch of `name`, which the owner's table holds.
    fn branch(&self, name: &str) -> NamedBranch {
        let key = tenant(name);
        let view = self.home.view.load();
        let incarnation = view
            .entry(&key)
            .assured("the check asks for a branch that the owner placed")
            .incarnation;
        NamedBranch { key, incarnation }
    }
}

/// The nodes with sessions. They keep what they are told, and the check follows it.
struct Readers {
    follower: Arc<ParametrizerPartitionService>,
    told: watch::Sender<Vec<NamedBranch>>,
}

impl ReaderNotices for Readers {
    async fn tell_readers(&self, _subject: &BranchPartitionSubject, ended: &EndedBranches) {
        for branch in &ended.branches {
            let view = self.follower.view.load();
            let Some(living) = view.living(&branch.key) else {
                continue;
            };
            assert_ne!(
                living.incarnation(),
                branch.incarnation,
                "the owner's followers hear of the end of a branch first"
            );
        }
        yield_now().await;
        self.told
            .send_modify(|told| told.extend(ended.branches.iter().cloned()));
    }
}

/// The owner evicts one branch for the sake of its limit, drains another one and removes that,
/// while the notices follow from their start. A notice that missed a decision would wait for the
/// next one for good, which Shuttle reports as a deadlock.
fn notices_racing_the_decisions_of_an_owner() {
    shuttle::future::block_on(async {
        let (owner, home) = owner_from(Stored::default(), vec![node("node-2")]);
        *home.owner.lock().await = Some(owner);
        let nodes = Nodes {
            home,
            follower: service(None),
        };
        nodes.place("acme", 1).await;
        nodes.place("beta", 2).await;
        let (acme, beta) = (nodes.branch("acme"), nodes.branch("beta"));

        let (told, mut heard) = watch::channel(Vec::new());
        let readers = Readers {
            follower: nodes.follower.clone(),
            told,
        };
        let notices = spawn(follow_ended_branches(readers, nodes.home.clone()));
        nodes.place("gamma", 3).await;
        nodes.decide(|owner| drain_idle(owner, at(5))).await;
        nodes.decide(remove_drained).await;

        let ended = [acme, beta.clone(), beta];
        let told = heard
            .wait_for(|told| told.len() >= ended.len())
            .await
            .assured("the notices follow for as long as the check runs")
            .clone();
        assert_eq!(
            told, ended,
            "one notice for the evicted branch, one for the drain and one for the removal"
        );
        notices.abort();
    });
}

#[test]
fn shuttle_nodes_with_sessions_hear_of_every_ended_branch_once_and_after_the_followers() {
    const SCHEDULES: usize = 1_000;
    const PCT_DEPTH: usize = 3;

    // Fair select polling requests modeled random data, so both searches supply that data.
    check_random(notices_racing_the_decisions_of_an_owner, SCHEDULES);
    check_pct(
        notices_racing_the_decisions_of_an_owner,
        SCHEDULES,
        PCT_DEPTH,
    );
}
