//! Leadership inputs a test drives in place of Raft and gossip, shared by the owner's unit tests
//! and its Shuttle checks.
//!
//! Layer: test harness.
//! - **Owns.** A modeled leader watch and modeled endpoint announcements behind the owner's input
//!   contract, the cluster a test starts with, and the names and endpoints the tests use.
//! - **Depends on.** The production owner and publication, governed watch channels and tasks.
//! - **Must not know.** Raft, gossip, frames, transports or elapsed time.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use meticulous::{OptionExt as _, ResultExt as _};
use url::Url;

use super::*;

/// Who leads and the endpoints each node advertises, as a test announces them.
pub(super) struct ModeledInputs {
    leader: watch::Receiver<Option<LeaderTenure>>,
    endpoints: watch::Receiver<BTreeMap<ClusterNodeName, NodeEndpoints>>,
}

impl LeadershipInputs for ModeledInputs {
    async fn changed(&mut self) -> bool {
        nervix_primitives::select! {
            changed = self.leader.changed() => changed.is_ok(),
            changed = self.endpoints.changed() => {
                changed.assured("every test keeps announcing endpoints until its owner ended");
                true
            }
        }
    }

    fn tenure(&mut self) -> Option<LeaderTenure> {
        self.leader.borrow_and_update().clone()
    }

    async fn endpoints(&self, node: ClusterNodeName) -> NodeEndpoints {
        let advertised = self.endpoints.borrow().get(&node).cloned();
        match advertised {
            Some(endpoints) => endpoints,
            None => undiscovered(node),
        }
    }
}

pub(super) fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the tests name their nodes by the name rule")
}

pub(super) fn tenure(name: &str, term: u64) -> LeaderTenure {
    LeaderTenure::new(node(name), term)
}

fn url(text: &str) -> Url {
    Url::parse(text).assured("the tests write their endpoints as valid URLs")
}

/// The endpoints `name` advertises once discovery established them.
pub(super) fn advertised(name: &str) -> NodeEndpoints {
    NodeEndpoints {
        node: node(name),
        grpc_uri: Some(url(&format!("http://{name}:47391/"))),
        web_console_uri: Some(url(&format!("http://{name}:47420/"))),
    }
}

/// A node discovery has established no endpoint for yet.
pub(super) fn undiscovered(node: ClusterNodeName) -> NodeEndpoints {
    NodeEndpoints {
        node,
        grpc_uri: None,
        web_console_uri: None,
    }
}

/// The cluster as a test starts it: node-1 leads with its endpoints, observed from node-3.
pub(super) struct ModeledCluster {
    pub(super) leader: watch::Sender<Option<LeaderTenure>>,
    pub(super) endpoints: watch::Sender<BTreeMap<ClusterNodeName, NodeEndpoints>>,
    pub(super) publication: LeadershipPublication,
    owner: nervix_primitives::task::JoinHandle<()>,
}

impl ModeledCluster {
    /// Subscribes the owner's inputs, then starts the owner, as a node does.
    pub(super) fn start() -> Self {
        let (leader, leader_input) = watch::channel(Some(tenure("node-1", 1)));
        let (endpoints, endpoints_input) =
            watch::channel(BTreeMap::from([(node("node-1"), advertised("node-1"))]));
        let publication = LeadershipPublication::new();
        let inputs = ModeledInputs {
            leader: leader_input,
            endpoints: endpoints_input,
        };
        let owner = LeadershipOwner::new(inputs, node("node-3"), publication.clone()).run();
        Self {
            leader,
            endpoints,
            publication,
            owner: nervix_primitives::task::spawn(owner),
        }
    }

    /// Ends the leadership input, waits for the owner to end, and gives back the publication.
    pub(super) async fn stop(self) -> LeadershipPublication {
        drop(self.leader);
        self.owner
            .await
            .assured("an owner that ends with its input never panics");
        drop(self.endpoints);
        self.publication
    }
}

/// Everything `follower` is told until its publication ends.
pub(super) async fn told_until_the_end(follower: &mut LeadershipFollower) -> Vec<Leadership> {
    let mut told = Vec::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        match follower.next().await {
            Some(leadership) => told.push(leadership),
            None => return told,
        }
    }
}

/// What a session that keeps following is told next.
pub(super) async fn told_next(follower: &mut LeadershipFollower) -> Leadership {
    follower
        .next()
        .await
        .verified("the test holds the publication while the session waits")
}
