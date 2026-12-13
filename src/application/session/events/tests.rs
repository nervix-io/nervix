//! What a session does with each leadership its node observes, over the sequences an election
//! produces.
//!
//! Layer: test harness.
//! - **Owns.** That a native session is told each leadership an election passes through, that a
//!   console session its node serves waits through an election for the node that won, and that a
//!   console session that opens on a node that does not lead is redirected at once.
//! - **Depends on.** The session's leadership steps.
//! - **Must not know.** Frames, transports, Raft or gossip.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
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
fn a_native_session_is_told_each_leadership_an_election_passes_through() {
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
        LeadershipStep::Nothing,
        "a session is not told again the leadership it was told last"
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
        LeadershipStep::Nothing,
        "the console stays open, told nothing, while no leader is known"
    );
    assert_eq!(
        told.step(Leadership::Remote(advertised("node-2"))),
        redirect_to("node-2"),
        "the election ends the console with one redirect, straight to the node that won"
    );
}

#[test]
fn a_console_session_whose_node_wins_the_election_again_stays_served() {
    let mut told = ToldLeadership::new(SessionTransport::Console);
    assert_eq!(
        told.step(Leadership::ServingNode(node("node-1"))),
        LeadershipStep::Tell(Leadership::ServingNode(node("node-1")))
    );
    assert_eq!(told.step(Leadership::Unknown), LeadershipStep::Nothing);
    assert_eq!(
        told.step(Leadership::ServingNode(node("node-1"))),
        LeadershipStep::Nothing,
        "the console was never told otherwise, so it is not told again that its node leads"
    );
    assert_eq!(
        told.step(Leadership::Unknown),
        LeadershipStep::Nothing,
        "the console waits through each election its node serves it across"
    );
    assert_eq!(
        told.step(Leadership::Remote(advertised("node-2"))),
        redirect_to("node-2")
    );
}

#[test]
fn a_console_session_that_opens_on_a_node_that_does_not_lead_is_redirected_at_once() {
    let mut on_a_follower = ToldLeadership::new(SessionTransport::Console);
    assert_eq!(
        on_a_follower.step(Leadership::Remote(advertised("node-2"))),
        redirect_to("node-2")
    );
    let mut without_a_leader = ToldLeadership::new(SessionTransport::Console);
    assert_eq!(
        without_a_leader.step(Leadership::Unknown),
        LeadershipStep::Redirect(WireLeaderRedirect { leader: None }),
        "a console that opens while its node knows no leader was never served there, so it has no \
         election of its node's to wait for"
    );
}
