//! Which runs' interests stay published while gossip does not list them.
//!
//! Layer: test harness.
//! - **Owns.** The cases a run gossip lost is still served in, and those it is not.
//! - **Depends on.** The membership task's presence reading and hand-made probe results.
//! - **Must not know.** Relay delivery, sessions or a running gossip server.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::net::SocketAddr;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::HealthProbeAnswer;

use super::*;
use crate::cluster::{SubscriptionInterestPublication, subscription_interest_key};

const INTERVAL: Duration = Duration::from_secs(10);

fn run(node: &str, incarnation: u64) -> ClusterNodeIdentity {
    ClusterNodeIdentity::new(
        ClusterNodeName::parse(node).assured("the test node names are valid"),
        ClusterNodeIncarnation::new(incarnation),
    )
}

/// The state `node`'s run advertised with an interest in relay `events` of domain `sales`.
fn interested(node: &str, incarnation: u64) -> (ChitchatId, NodeState) {
    let id = ChitchatId {
        node_id: node.to_string(),
        generation_id: incarnation,
        gossip_advertise_addr: SocketAddr::from(([127, 0, 0, 1], 47392)),
    };
    let mut state = NodeState::for_test();
    state.set(subscription_interest_key("sales", "events"), "1");
    (id, state)
}

/// The presence of a node that follows `recorded`, whose probes of it ended as `answers` says, one
/// each second, the last of them now.
fn presence(recorded: &ClusterNodeIdentity, answers: &[HealthProbeAnswer]) -> RunPresence {
    let incarnation = Some(recorded.incarnation());
    let mut probes = RunProbes::default();
    probes.follow(&BTreeMap::from([(recorded.node_id().clone(), incarnation)]));
    let probed_for =
        Duration::from_secs(u64::try_from(answers.len()).assured("a test's few answers fit a u64"));
    let mut observed_at = Instant::now()
        .checked_sub(probed_for)
        .assured("the monotonic clock is older than a test's few seconds of probes");
    for answer in answers {
        observed_at += Duration::from_secs(1);
        probes.record(
            recorded.node_id(),
            incarnation,
            answer,
            observed_at,
            INTERVAL,
        );
    }
    RunPresence {
        peer_health: watch::channel(PeerHealthStateSnapshot::default()).0,
        run_probes: watch::channel(probes).0,
        interval: StdArc::new(ArcSwap::from_pointee(INTERVAL)),
    }
}

fn answered(run: &ClusterNodeIdentity) -> HealthProbeAnswer {
    HealthProbeAnswer::Answered(run.clone())
}

/// What `presence` finds unheard among `known`, beside the nodes gossip calls live.
fn unheard(
    presence: &RunPresence,
    known: &BTreeMap<ChitchatId, NodeState>,
    heard: &BTreeMap<ChitchatId, NodeState>,
) -> BTreeMap<ChitchatId, NodeState> {
    last_advertised(known, &unheard_runs(heard, presence.present()))
}

#[test]
fn a_run_gossip_lost_keeps_its_interest_while_its_probes_find_it_present() {
    let subscriber = run("node-3", 7);
    let known = BTreeMap::from([interested("node-3", 7)]);
    let publication = SubscriptionInterestPublication::new();
    publication.publish(&known, &BTreeMap::new());

    let answers = [
        vec![answered(&subscriber)],
        vec![
            answered(&subscriber),
            HealthProbeAnswer::Failed,
            HealthProbeAnswer::Failed,
        ],
    ];
    for answers in answers {
        let lost = unheard(&presence(&subscriber, &answers), &known, &BTreeMap::new());
        publication.publish(&BTreeMap::new(), &lost);
        assert!(
            publication
                .load()
                .contains(&subscriber, "sales", "events", 1),
            "the subscriber's node is silent for less than the interval: {answers:?}"
        );
        assert!(
            publication.live_runs.load().names(&BTreeMap::new()),
            "the published process identities stay those gossip calls live"
        );
    }
}

#[test]
fn a_run_silent_for_the_whole_interval_loses_its_interest() {
    let subscriber = run("node-3", 7);
    let known = BTreeMap::from([interested("node-3", 7)]);
    let mut answers = vec![answered(&subscriber)];
    answers.extend(std::iter::repeat_n(HealthProbeAnswer::Failed, 12));
    let lost = unheard(&presence(&subscriber, &answers), &known, &BTreeMap::new());
    assert!(lost.is_empty());
}

#[test]
fn a_run_that_never_answered_is_not_served_unheard() {
    let subscriber = run("node-3", 7);
    let known = BTreeMap::from([interested("node-3", 7)]);
    let lost = unheard(
        &presence(&subscriber, &[HealthProbeAnswer::Failed]),
        &known,
        &BTreeMap::new(),
    );
    assert!(lost.is_empty());
}

#[test]
fn a_later_run_gossip_hears_replaces_the_one_it_lost() {
    let subscriber = run("node-3", 7);
    let (replacement, _) = interested("node-3", 8);
    let heard = BTreeMap::from([(replacement, NodeState::for_test())]);
    let mut known = heard.clone();
    known.extend([interested("node-3", 7)]);
    let lost = unheard(
        &presence(&subscriber, &[answered(&subscriber)]),
        &known,
        &heard,
    );
    assert!(
        lost.is_empty(),
        "run 8 has not subscribed, and run 7 is gone"
    );
}

#[test]
fn a_terminating_run_is_not_waited_for_once_gossip_lost_it() {
    let subscriber = run("node-3", 7);
    let (id, mut state) = interested("node-3", 7);
    state.set(KEY_TERMINATING, "1");
    let known = BTreeMap::from([(id, state)]);
    let lost = unheard(
        &presence(&subscriber, &[answered(&subscriber)]),
        &known,
        &BTreeMap::new(),
    );
    assert!(lost.is_empty());
}

#[test]
fn a_publication_that_lists_the_same_interests_announces_nothing() {
    let subscribed = BTreeMap::from([interested("node-3", 7)]);
    let publication = SubscriptionInterestPublication::new();
    publication.publish(&subscribed, &BTreeMap::new());
    let mut announcements = publication.changed.subscribe();
    announcements.mark_unchanged();
    publication.publish(&subscribed, &BTreeMap::new());
    let announced = announcements
        .has_changed()
        .assured("the publication keeps its change sender");
    assert!(!announced);
}
