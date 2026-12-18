//! What a session does with each leadership its node observes, over the sequences an election
//! produces.
//!
//! Layer: test harness.
//! - **Owns.** That a native session is told each leadership an election passes through, and that a
//!   console session stays open while its node cannot name the leader's console, is told so, and is
//!   redirected as soon as its node can.
//! - **Depends on.** The session's leadership steps.
//! - **Must not know.** Frames, transports, Raft or gossip.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_client_wire::NodeEndpoints;
use nervix_models::ClusterNodeName;
use url::Url;

use super::*;

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the tests name their nodes by the name rule")
}

fn url(text: &str) -> Url {
    Url::parse(text).assured("the tests write their endpoints as valid URLs")
}

/// The endpoints `name` advertises once discovery established them.
fn advertised(name: &str) -> NodeEndpoints {
    NodeEndpoints {
        node: node(name),
        grpc_uri: Some(url(&format!("http://{name}:47391/"))),
        web_console_uri: Some(url(&format!("http://{name}:47420/"))),
    }
}

fn redirect_to(name: &str) -> LeadershipStep {
    LeadershipStep::Redirect(WireLeaderRedirect {
        leader: Some(advertised(name)),
    })
}

#[test]
fn a_native_session_forwards_each_leadership_publication() {
    let mut told = ToldLeadership::new(SessionTransport::Grpc);
    assert_eq!(
        told.step(Leadership::ServingNode(node("node-1"))),
        LeadershipStep::Tell(Leadership::ServingNode(node("node-1")))
    );
    assert_eq!(
        told.step(Leadership::Unknown),
        LeadershipStep::Tell(Leadership::Unknown),
        "a native session is told that no leader is known during the election"
    );
    assert_eq!(
        told.step(Leadership::Remote(advertised("node-2"))),
        LeadershipStep::Tell(Leadership::Remote(advertised("node-2")))
    );
    assert_eq!(
        told.step(Leadership::Remote(advertised("node-2"))),
        LeadershipStep::Tell(Leadership::Remote(advertised("node-2"))),
        "another tenure can name the same node and endpoints"
    );
}

#[test]
fn a_console_session_its_node_serves_waits_through_an_election_for_the_node_that_won() {
    let mut told = ToldLeadership::new(SessionTransport::Console);
    assert_eq!(
        told.step(Leadership::ServingNode(node("node-1"))),
        LeadershipStep::Tell(Leadership::ServingNode(node("node-1")))
    );
    assert_eq!(
        told.step(Leadership::Unknown),
        LeadershipStep::Tell(Leadership::Unknown),
        "the console stays open and learns that what needs the leader has to wait"
    );
    assert_eq!(
        told.step(Leadership::Unknown),
        LeadershipStep::Nothing,
        "the console is not told again what it was told last"
    );
    assert_eq!(
        told.step(Leadership::Remote(advertised("node-2"))),
        redirect_to("node-2"),
        "the election ends the console with one redirect, straight to the node that won"
    );
}

#[test]
fn a_console_session_whose_node_wins_the_election_again_is_told_so() {
    let mut told = ToldLeadership::new(SessionTransport::Console);
    assert_eq!(
        told.step(Leadership::ServingNode(node("node-1"))),
        LeadershipStep::Tell(Leadership::ServingNode(node("node-1")))
    );
    assert_eq!(
        told.step(Leadership::Unknown),
        LeadershipStep::Tell(Leadership::Unknown)
    );
    assert_eq!(
        told.step(Leadership::ServingNode(node("node-1"))),
        LeadershipStep::Tell(Leadership::ServingNode(node("node-1"))),
        "the observation the console waits for with everything that needs the leader"
    );
    assert_eq!(
        told.step(Leadership::Remote(advertised("node-2"))),
        redirect_to("node-2")
    );
}

#[test]
fn a_console_session_that_opens_on_a_follower_is_redirected_at_once() {
    let mut told = ToldLeadership::new(SessionTransport::Console);
    assert_eq!(
        told.step(Leadership::Remote(advertised("node-2"))),
        redirect_to("node-2")
    );
}

#[test]
fn a_console_session_that_opens_without_a_leader_stays_open_until_its_node_knows_one() {
    let mut told = ToldLeadership::new(SessionTransport::Console);
    assert_eq!(
        told.step(Leadership::Unknown),
        LeadershipStep::Tell(Leadership::Unknown)
    );
    let mut elected_elsewhere = ToldLeadership::new(SessionTransport::Console);
    assert_eq!(
        elected_elsewhere.step(Leadership::Unknown),
        LeadershipStep::Tell(Leadership::Unknown)
    );
    assert_eq!(
        told.step(Leadership::ServingNode(node("node-1"))),
        LeadershipStep::Tell(Leadership::ServingNode(node("node-1")))
    );
    assert_eq!(
        elected_elsewhere.step(Leadership::Remote(advertised("node-2"))),
        redirect_to("node-2")
    );
}

#[test]
fn a_console_session_waits_for_the_console_of_a_leader_discovery_has_not_established() {
    let undiscovered = NodeEndpoints {
        web_console_uri: None,
        ..advertised("node-2")
    };
    let mut told = ToldLeadership::new(SessionTransport::Console);
    assert_eq!(
        told.step(Leadership::Remote(undiscovered.clone())),
        LeadershipStep::Tell(Leadership::Remote(undiscovered)),
        "a redirect that names no console would send the page nowhere"
    );
    assert_eq!(
        told.step(Leadership::Remote(advertised("node-2"))),
        redirect_to("node-2")
    );
}
