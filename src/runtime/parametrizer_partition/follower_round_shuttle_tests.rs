//! A partition owner's rounds against what is left of the rounds that were cut short before them,
//! explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that a follower keeps the table its owner brought it to, whenever the
//!   news of a round that was cut short still reaches it.
//! - **Depends on.** The production owner, its rounds, the production views of both nodes and the
//!   model harness's Shuttle runner.
//! - **Must not know.** Connections, sockets, or whose request a round ended with.
//!
//! A round ends with the request it serves. The follower's node may only then begin with the news
//! that round sent, or still be reading the complete table it announced, while the owner has gone
//! on to its next decision.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::{
    sync::{oneshot, watch},
    task::JoinHandle,
};
use nervix_recovery::Discarded as _;

use super::{
    super::tests::{at, tenant},
    tests::{Stored, Table, complete_table, node, owner_from, owning, service},
    *,
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the execution when a model task panics, so no join observes one";

/// What the owner's node and the node of the partition's one follower share.
struct Nodes {
    /// The service on the owner's node, whose view the follower reads the complete table from.
    home: Arc<ParametrizerPartitionService>,
    follower: Arc<ParametrizerPartitionService>,
    /// Told when the news of the round that runs, or the pages of the table it announced, have left
    /// the owner's node.
    leaving: blocking::Mutex<Option<oneshot::Sender<()>>>,
    /// Whether pages that left the owner's node arrive, or are still on their way.
    pages_arrive: watch::Sender<bool>,
    /// The tasks on which the follower's node answers what it hears, one for each message.
    answering: blocking::Mutex<Vec<JoinHandle<()>>>,
}

impl Nodes {
    fn new(home: Arc<ParametrizerPartitionService>) -> Self {
        Self {
            home,
            follower: service(None),
            leaving: blocking::Mutex::default(),
            pages_arrive: watch::Sender::new(false),
            answering: blocking::Mutex::default(),
        }
    }

    /// Await what leaves the owner's node in the round that starts now.
    fn first_to_leave(&self) -> oneshot::Receiver<()> {
        let (leaving, left) = oneshot::channel();
        *self.leaving.lock() = Some(leaving);
        left
    }

    fn left(&self) {
        if let Some(leaving) = self.leaving.lock().take() {
            leaving
                .send(())
                .discarded("the round ended before its news left");
        }
    }

    /// The pages of the owner's table at `version`, once they arrive.
    async fn pages_of(
        &self,
        version: u64,
    ) -> error_stack::Result<OwnersTable, BranchOwnershipError> {
        let table = complete_table(&self.home, version);
        self.left();
        self.pages_arrive
            .subscribe()
            .wait_for(|arrive| *arrive)
            .await
            .assured("these nodes keep the sending side");
        table
    }
}

/// The way from the owner's node to the follower's.
struct Way {
    nodes: Arc<Nodes>,
}

impl FollowerNews for Way {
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
    ) -> Result<HeldBranchTable, RemoteOperationFailure> {
        let (answer, answered) = oneshot::channel();
        if matches!(news, BranchPublicationRequest::Publish(_)) {
            self.nodes.left();
        }
        let nodes = self.nodes.clone();
        let answering = nervix_primitives::task::spawn(async move {
            let owner = owning();
            let held = nodes
                .follower
                .take_news(&owner, news, FormerViews::default, |version| {
                    nodes.pages_of(version)
                })
                .await;
            answer
                .send(held)
                .discarded("the round that sent this news was cut short");
        });
        self.nodes.answering.lock().push(answering);
        answered.await.assured(MODEL_TASK_JOINS)
    }
}

impl Way {
    /// The owner places the branch of `name` for a request that ends as soon as the news of it has
    /// left the owner's node, whether or not the follower answered by then.
    async fn place_for_a_request_that_ends(
        &self,
        owner: &mut ParametrizerPartition,
        name: &str,
        accepted_at: i64,
    ) {
        let change = owner.place(tenant(name), at(accepted_at)).publication;
        let left = self.nodes.first_to_leave();
        let former = FormerViews::default();
        nervix_primitives::select! {
            biased;
            told = self.nodes.home.publish_table(owner, change.as_ref(), &former, self) => {
                told.assured("the follower answers whatever it hears");
            }
            left = left => left.assured("every round has news to tell"),
        }
    }

    /// The owner places the branch of `name` for a request that waits for its answer. Once the news
    /// of it has left, every page that is still on its way arrives.
    async fn place(&self, owner: &mut ParametrizerPartition, name: &str, accepted_at: i64) {
        let change = owner.place(tenant(name), at(accepted_at)).publication;
        let left = self.nodes.first_to_leave();
        let arrive = async {
            left.await.assured("every round has news to tell");
            self.nodes.pages_arrive.send_replace(true);
        };
        let former = FormerViews::default();
        let home = &self.nodes.home;
        let round = home.publish_table(owner, change.as_ref(), &former, self);
        let (told, ()) = futures_util::join!(round, arrive);
        told.assured("the follower answers whatever it hears");
        assert_eq!(
            Table::held_by(&self.nodes.follower),
            Some(Table::of_owner(owner)),
            "a round that was not cut short leaves the follower with the owner's table"
        );
    }
}

/// Two rounds end with the requests they serve. They leave behind a change the follower has yet to
/// take, and a complete table whose pages are still on their way. All of it arrives while the
/// owner's next two rounds bring the follower its later tables. Each of those rounds leaves the
/// follower with the owner's table, and nothing that arrives late takes it away.
fn rounds_against_the_remains_of_rounds_cut_short() {
    shuttle::future::block_on(async {
        let (mut owner, home) = owner_from(Stored::default(), vec![node("node-2")]);
        let nodes = Arc::new(Nodes::new(home));
        let way = Way {
            nodes: nodes.clone(),
        };
        way.place(&mut owner, "acme", 1).await;

        nodes.pages_arrive.send_replace(false);
        way.place_for_a_request_that_ends(&mut owner, "beta", 2)
            .await;
        way.place_for_a_request_that_ends(&mut owner, "gamma", 3)
            .await;

        way.place(&mut owner, "delta", 4).await;
        way.place(&mut owner, "acme", 5).await;

        let answering = std::mem::take(&mut *nodes.answering.lock());
        for answering in answering {
            answering.await.assured(MODEL_TASK_JOINS);
        }
        assert_eq!(
            Table::held_by(&nodes.follower),
            Some(Table::of_owner(&owner)),
            "nothing that arrived late took the owner's table away"
        );
    });
}

#[test]
fn shuttle_late_news_of_rounds_cut_short_never_takes_back_later_news() {
    check_interleavings(rounds_against_the_remains_of_rounds_cut_short);
}
