//! Reads of a partition's published table, against the decisions its owner publishes meanwhile,
//! explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that a table a node shows is one its owner decided, the same for a
//!   lookup and for a walk, and that a read which goes on from its last key passes a branch that
//!   lives throughout exactly once, whatever begins and ends around it.
//! - **Depends on.** The production owner, its rounds, the production views of both nodes, the walk
//!   over them and the model harness's Shuttle runner.
//! - **Must not know.** Connections, the state a branch has, or who asks for a read.
//!
//! A read of a partition's state loads the table its node shows once for each page, and goes on
//! after the key where the page before it ended. The message path looks single keys up in the same
//! table. The owner's node shows the owner's own table, whose branches the two share, while the
//! follower builds its own from the changes it is told, or takes a complete one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::ops::Bound;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::check_interleavings;

use super::{
    super::{
        expiry::tests::{drain_idle, remove_drained},
        tests::{at, ordered, tenant},
    },
    followers::FollowerTellRefusal,
    tests::{Stored, TENANTS, Table, complete_table, node, owner_from, owning, service},
    *,
};
use crate::runtime::branch_key_order::{KeyEdge, KeyRange};

/// The tenant whose branch lives throughout. The keys of the others lie on both sides of its key.
const LASTING: &str = "beta";

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the execution when a model task panics, so no join observes one";

/// What the owner's node and the node of the partition's one follower share.
struct Nodes {
    /// The service on the owner's node, whose view the follower reads the complete table from.
    home: Arc<ParametrizerPartitionService>,
    follower: Arc<ParametrizerPartitionService>,
    /// Every table the owner decided, by its revision.
    decided: blocking::Mutex<BTreeMap<u64, Table>>,
}

/// The way from the owner's node to the follower's in one round.
struct Way<'a> {
    nodes: &'a Nodes,
    /// Whether what the owner sends in this round gets lost.
    loses: bool,
}

impl FollowerNews for Way<'_> {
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
        if self.loses {
            return Err(FollowerTellRefusal::Operation(
                RemoteOperationFailure::failed(
                    subject_failure(news.subject()),
                    "the news got lost on its way",
                ),
            ));
        }
        self.nodes
            .follower
            .take_news(&owning(), &news, FormerViews::default, |version| {
                std::future::ready(complete_table(&self.nodes.home, version))
            })
            .await
            .map_err(FollowerTellRefusal::Operation)
    }
}

/// Whether the news of a decision reaches the follower.
#[derive(Clone, Copy, PartialEq, Eq)]
enum News {
    Arrives,
    /// The follower misses the decision, so the next round brings it the complete table.
    GetsLost,
}

impl Nodes {
    /// The owner publishes the table it has just decided on. `change` is how it got there.
    async fn publish(
        &self,
        owner: &mut ParametrizerPartition,
        change: Option<BranchTablePublication>,
        news: News,
    ) {
        assert!(change.is_some(), "the owner decided something");
        self.decided
            .lock()
            .insert(owner.table.version, Table::of_owner(owner));
        let way = Way {
            nodes: self,
            loses: news == News::GetsLost,
        };
        let told = self
            .home
            .publish_table(owner, change.as_ref(), &FormerViews::default(), &way)
            .await;
        assert_eq!(
            told.is_err(),
            way.loses,
            "a round fails exactly when its news gets lost"
        );
    }

    /// A record of `name` arrives at `accepted_at`, and its branch begins. The partition keeps two
    /// branches, so another one may end for it. The lasting branch had a record just before.
    async fn begin(
        &self,
        owner: &mut ParametrizerPartition,
        name: &str,
        accepted_at: i64,
        news: News,
    ) {
        Self::keep_lasting(owner, accepted_at);
        let begun = owner.place(ordered(&tenant(name)), at(accepted_at));
        self.publish(owner, begun.publication, news).await;
    }

    /// The lasting branch takes a record, so it is not the one that ends next.
    fn keep_lasting(owner: &mut ParametrizerPartition, accepted_at: i64) {
        let kept = owner.place(ordered(&tenant(LASTING)), at(accepted_at));
        assert!(
            kept.publication.is_none(),
            "a record of a running branch changes no table"
        );
    }

    /// The table `service` shows now, which is one the owner decided, whichever way it is read.
    fn shown_by(&self, service: &ParametrizerPartitionService) -> StdArc<BranchTableView> {
        let view = service.view.load_full();
        let shown = Table::shown_by(&view).assured("both nodes had a table before the reads began");
        assert_eq!(
            Some(&shown),
            self.decided.lock().get(&view.version),
            "a node shows whole tables its owner decided"
        );
        let looked_up = TENANTS
            .into_iter()
            .map(tenant)
            .filter(|key| view.entry(key).is_some())
            .collect::<Vec<_>>();
        let walked = BranchWalk::over([view.clone()], every_key())
            .map(|branch| branch.key)
            .collect::<Vec<_>>();
        assert_eq!(
            walked, looked_up,
            "a walk lists the branches a lookup finds, in the order of their keys"
        );
        view
    }

    /// Reads the partition's branches on the node of `service`, one in each page.
    async fn read_in_pages(&self, service: &ParametrizerPartitionService) {
        let mut left = every_key();
        let mut revision = 0;
        let mut passed = Vec::<WalkedBranch>::new();
        loop {
            nervix_primitives::task::yield_now().await;
            let view = self.shown_by(service);
            assert!(
                revision <= view.version,
                "a node never goes back to an earlier table of the same owner"
            );
            revision = view.version;
            let Some(branch) = BranchWalk::over([view], left.clone()).next() else {
                break;
            };
            left = left.starting_at(KeyEdge::after(&branch.sort_key.position()));
            passed.push(branch);
        }
        assert!(
            passed
                .windows(2)
                .all(|pair| pair[0].sort_key < pair[1].sort_key),
            "a read passes its branches in the order of their keys, each once"
        );
        let lasting = passed
            .iter()
            .filter(|branch| branch.key == tenant(LASTING))
            .count();
        assert_eq!(
            lasting, 1,
            "a read passes a branch that lives throughout exactly once"
        );
    }
}

fn every_key() -> KeyRange {
    tenant_order()
        .range(&[], Bound::Unbounded, Bound::Unbounded)
        .assured("a range without values names every key")
}

/// A read goes on page by page on each of the two nodes while branches on both sides of a lasting
/// one begin, end for a newer one and expire. The follower misses one of these decisions, and gets
/// the complete table with the next.
fn pages_while_branches_come_and_go() {
    shuttle::future::block_on(async {
        let (mut owner, home) = owner_from(Stored::default(), vec![node("node-2")]);
        let nodes = Arc::new(Nodes {
            home,
            follower: service(None),
            decided: blocking::Mutex::default(),
        });
        let lasting = owner.place(ordered(&tenant(LASTING)), at(1));
        nodes
            .publish(&mut owner, lasting.publication, News::Arrives)
            .await;
        nodes.begin(&mut owner, "delta", 1, News::Arrives).await;

        let readers = [nodes.home.clone(), nodes.follower.clone()].map(|service| {
            let nodes = nodes.clone();
            nervix_primitives::task::spawn(async move { nodes.read_in_pages(&service).await })
        });

        nodes.begin(&mut owner, "acme", 2, News::Arrives).await;
        nodes.begin(&mut owner, "gamma", 3, News::GetsLost).await;
        Nodes::keep_lasting(&mut owner, 10);
        let drained = drain_idle(&mut owner, at(10));
        nodes.publish(&mut owner, drained, News::Arrives).await;
        let expired = remove_drained(&mut owner);
        nodes.publish(&mut owner, expired, News::Arrives).await;
        nodes.begin(&mut owner, "acme", 11, News::Arrives).await;

        for reader in readers {
            reader.await.assured(MODEL_TASK_JOINS);
        }
        let last = Table::of_owner(&owner);
        for service in [&nodes.home, &nodes.follower] {
            assert_eq!(
                Table::held_by(service),
                Some(last.clone()),
                "both nodes end with the owner's table"
            );
        }
        assert_eq!(
            owner
                .table
                .entry(&tenant(LASTING))
                .map(|entry| entry.incarnation),
            Some(lasting.incarnation),
            "the lasting branch never began again"
        );
    });
}

#[test]
fn shuttle_a_read_in_pages_passes_a_lasting_branch_once_while_others_come_and_go() {
    check_interleavings(pages_while_branches_come_and_go);
}
