//! The leadership owner and a session's subscription, driven through modeled inputs.
//!
//! Layer: test harness.
//! - **Owns.** What the owner publishes for each state of its inputs, that a session is told the
//!   first published value and each later one that differs, and that the owner ends with its
//!   leadership input.
//! - **Depends on.** The production owner, publication and follower, and the shared modeled
//!   inputs.
//! - **Must not know.** Raft, gossip, frames, transports or elapsed time.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::{modeled_inputs::*, *};

#[nervix_primitives::test]
async fn a_session_is_told_the_first_published_value_and_then_each_one_that_differs() {
    let publication = LeadershipPublication::new();
    let mut session = publication.follow();
    let unknown = PublishedLeadership {
        term: None,
        leadership: Leadership::Unknown,
    };
    assert!(publication.publish(unknown.clone()));
    assert_eq!(told_next(&mut session).await, Leadership::Unknown);
    assert!(
        !publication.publish(unknown.clone()),
        "the published value is not published again"
    );
    assert!(publication.publish(PublishedLeadership {
        term: Some(1),
        leadership: Leadership::ServingNode(node("node-3")),
    }));
    assert!(publication.publish(unknown));
    assert!(publication.publish(PublishedLeadership {
        term: Some(2),
        leadership: Leadership::Remote(advertised("node-1")),
    }));
    assert_eq!(
        told_next(&mut session).await,
        Leadership::Remote(advertised("node-1")),
        "a session is told the newest value, not every value it missed"
    );
    drop(publication);
    assert!(
        told_until_the_end(&mut session).await.is_empty(),
        "a session told the newest value is told nothing more"
    );
}

#[nervix_primitives::test]
async fn the_owner_publishes_who_leads_as_this_node_observes_it() {
    let cluster = ModeledCluster::start();
    let mut session = cluster.publication.follow();
    assert_eq!(
        told_next(&mut session).await,
        Leadership::Remote(advertised("node-1")),
        "another node leads, with the endpoints discovery established for it"
    );
    cluster.leader.send_replace(Some(tenure("node-3", 2)));
    assert_eq!(
        told_next(&mut session).await,
        Leadership::ServingNode(node("node-3")),
        "the observing node leads"
    );
    cluster.leader.send_replace(None);
    assert_eq!(
        told_next(&mut session).await,
        Leadership::Unknown,
        "no leader is known, as during an election"
    );
    cluster.stop().await;
}

#[nervix_primitives::test]
async fn a_new_tenure_is_reported_when_the_same_leader_wins_again() {
    let cluster = ModeledCluster::start();
    let mut session = cluster.publication.follow();
    let leader = Leadership::Remote(advertised("node-1"));
    assert_eq!(told_next(&mut session).await, leader);

    // The topology watch may coalesce the election into its result before the owner next runs.
    cluster.leader.send_replace(Some(tenure("node-1", 2)));
    drop(cluster.stop().await);
    assert_eq!(session.next().await, Some(leader));
    assert_eq!(session.next().await, None);
}

#[nervix_primitives::test]
async fn a_leader_whose_endpoints_gossip_lists_later_is_published_again_with_them() {
    let cluster = ModeledCluster::start();
    let mut session = cluster.publication.follow();
    assert_eq!(
        told_next(&mut session).await,
        Leadership::Remote(advertised("node-1"))
    );
    cluster.leader.send_replace(Some(tenure("node-2", 2)));
    assert_eq!(
        told_next(&mut session).await,
        Leadership::Remote(undiscovered(node("node-2"))),
        "a new leader is published before discovery established its endpoints"
    );
    cluster.endpoints.send_modify(|known| {
        known.insert(node("node-2"), advertised("node-2"));
    });
    assert_eq!(
        told_next(&mut session).await,
        Leadership::Remote(advertised("node-2")),
        "the leader's endpoints are published as soon as gossip lists them"
    );
    let publication = cluster.stop().await;
    drop(publication);
    assert!(
        told_until_the_end(&mut session).await.is_empty(),
        "an owner that ended published nothing more"
    );
}
