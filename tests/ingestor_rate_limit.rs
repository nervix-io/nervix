//! Public timing fixtures for ingestor rate limits.
//!
//! Layer: test harness.
//! - **Owns.** The instant a rate-limit scenario records before its ingestor can admit a payload,
//!   the arrival of each payload the scenario then receives, the lower bounds an allowance puts
//!   on those arrivals, what a step that misses a payload reports about the scenario's sources,
//!   and the Kafka consumer group membership an ingestor keeps meanwhile.
//! - **Depends on.** The scenario's active subscription, its docstring fragment sets, the public
//!   description of its ingestors and its Kafka broker.
//! - **Must not know.** The limiter, its clock, or how a host holds its source back.
//!
//! An allowance starts full no earlier than the recorded instant and refills at a fixed rate, so
//! the n-th admitted payload can be admitted no sooner than the allowance's bound after that
//! instant, and is received later still. Load on the host only delays a receipt, so a lower bound
//! measured from that instant holds on a busy machine, and no step asserts that something has not
//! arrived yet.

use super::*;

#[then(expr = "Kafka consumer group {string} keeps its single stable member for {string}")]
async fn kafka_group_keeps_its_member(world: &mut ScenarioWorld, group: String, duration: String) {
    let group = expand_placeholders(world, &group);
    let duration = parse_duration_text(&duration).assured("the step names a valid duration");
    world
        .cluster()
        .assert_kafka_consumer_group_keeps_member(&group, duration)
        .await
        .assured("rate limiting keeps the same Kafka consumer group member stable");
}

#[then(
    expr = "the stable member of Kafka consumer group {string} is saved as placeholder {string}"
)]
async fn save_kafka_group_member(world: &mut ScenarioWorld, group: String, placeholder: String) {
    let group = expand_placeholders(world, &group);
    let member = world
        .cluster()
        .kafka_consumer_group_stable_member(&group)
        .await
        .assured("the scenario's ingestor holds the group's only stable membership");
    world.placeholders.insert(placeholder, member);
}

/// What a rate-limit scenario observed: when it recorded its start, if it bounds arrivals, and
/// when each matched payload arrived, in arrival order.
#[derive(Debug, Default)]
pub(crate) struct RateLimitObservation {
    started_at: Option<Instant>,
    arrivals: Vec<Instant>,
}

impl RateLimitObservation {
    /// The recorded start, which every bound is measured from.
    pub(crate) fn started_at(&self) -> Instant {
        self.started_at
            .assured("the scenario records its rate limit start before it measures an arrival")
    }
}

#[when("the rate limit start is recorded")]
fn record_rate_limit_start(world: &mut ScenarioWorld) {
    world.rate_limit = RateLimitObservation {
        started_at: Some(Instant::now()),
        arrivals: Vec::new(),
    };
}

/// What a step that misses a payload reports about the scenario's sources: its ingestors as their
/// cluster describes them, and its consumer groups as its Kafka broker knows them, if it has one.
/// Both are asked at once within one [`STATUS_DIAGNOSTIC_BUDGET`], so one that never answers delays
/// the failure the report explains by at most that budget.
async fn describe_sources(world: &ScenarioWorld) -> String {
    let answers = PhaseDeadline::after(STATUS_DIAGNOSTIC_BUDGET);
    let (mut report, groups) = futures_util::future::join(
        describe_ingestors(world, answers),
        world
            .cluster()
            .describe_kafka_groups(&world.test_id, answers),
    )
    .await;
    report.extend(groups);
    report.join("\n")
}

/// Every ingestor of the scenario's domain as `DESCRIBE INGESTOR` prints it, with its status and
/// what its allowance held back.
async fn describe_ingestors(world: &ScenarioWorld, answers: PhaseDeadline) -> Vec<String> {
    let listing = match printed_by_a_node(world, "SHOW INGESTORS;", answers).await {
        Ok(listing) => listing,
        Err(failure) => return vec![failure],
    };
    let mut report = Vec::new();
    for line in listing.lines() {
        nervix_primitives::task::consume_budget().await;
        let Some((ingestor, _)) = line.split_once(" from=") else {
            continue;
        };
        let describe = format!("DESCRIBE INGESTOR {ingestor};");
        match printed_by_a_node(world, &describe, answers).await {
            Ok(description) => report.push(format!("{describe}\n{description}")),
            Err(failure) => report.push(failure),
        }
    }
    report
}

/// What the scenario's first node prints for `command`, which it answers for the whole cluster, or
/// the line that says why it printed nothing before `answers` passed.
async fn printed_by_a_node(
    world: &ScenarioWorld,
    command: &str,
    answers: PhaseDeadline,
) -> Result<String, String> {
    let node = world
        .cluster()
        .node_ids()
        .into_iter()
        .next()
        .assured("a scenario receives its payloads from a cluster of at least one node");
    let printed = answers.bound(run_plexus_commands_on_node(world, &node, command));
    match printed.await {
        BeforeDeadline::Finished(Ok(printed)) => Ok(printed),
        BeforeDeadline::Finished(Err(error)) => Err(format!("{command} failed: {error}")),
        BeforeDeadline::Passed => Err(format!(
            "{command} was not answered within {:?}",
            answers.budget()
        )),
    }
}

/// Waits until every docstring line's `|`-separated fragments are found in exactly one payload,
/// failing on a payload that matches no remaining line, and records when each matched payload
/// arrived. A transport that does not keep order may deliver the lines in any order, so the
/// arrivals are ranked rather than tied to a line.
#[then(
    expr = "within {string} the relay subscription receives one payload for each fragment set and \
            records their arrivals"
)]
async fn receive_and_record_arrivals(
    world: &mut ScenarioWorld,
    duration: String,
    #[step] step: &Step,
) {
    let duration = parse_duration_text(&duration).assured("the step names a valid duration");
    let started_at = world.rate_limit.started_at;
    let expected = docstring_fragment_sets(world, step);
    assert!(
        !expected.is_empty(),
        "the step docstring lists at least one expected payload"
    );
    let mut remaining = match common::fragment_sets::ExpectedFragmentSets::new(expected) {
        Ok(remaining) => remaining,
        Err(error) => panic!("{error}"),
    };
    let deadline = Instant::now() + duration;
    let mut observed = Vec::new();
    let mut arrivals = Vec::with_capacity(remaining.len());
    while !remaining.is_empty() {
        nervix_primitives::task::consume_budget().await;
        let received = world
            .active_session
            .as_mut()
            .assured("the scenario opened its subscription before it receives payloads")
            .try_next_subscription(deadline.saturating_duration_since(Instant::now()))
            .await
            .assured("the scenario's subscription stays open while it receives payloads");
        let Some(event) = received else {
            let sources = describe_sources(world).await;
            panic!(
                "timed out waiting for payloads; still expected {:?}, observed \
                 {observed:?}\n{sources}",
                remaining.remaining()
            );
        };
        let arrived_at = Instant::now();
        let payload = event.payload;
        match started_at {
            Some(started_at) => append_cucumber_log_line(&format!(
                "rate limit arrival after {:?}: {payload}",
                arrived_at.duration_since(started_at)
            )),
            None => append_cucumber_log_line(&format!("rate limit arrival: {payload}")),
        }
        match remaining.take_match(&payload) {
            common::fragment_sets::MatchResult::Matched => {}
            common::fragment_sets::MatchResult::Unmatched => {
                panic!(
                    "payload {payload:?} matches no expected payload; still expected {:?}, \
                     observed {observed:?}",
                    remaining.remaining()
                );
            }
        }
        arrivals.push(arrived_at);
        observed.push(payload);
    }
    world.last_subscription_payload = observed.last().cloned();
    world.rate_limit.arrivals = arrivals;
}

#[then(expr = "arrival {int} came no sooner than {string} after the recorded rate limit start")]
fn arrival_came_no_sooner_than(world: &mut ScenarioWorld, arrival: usize, bound: String) {
    let bound = parse_duration_text(&bound).assured("the step names a valid duration");
    let index = arrival
        .checked_sub(1)
        .assured("the step counts arrivals from 1");
    let started_at = world.rate_limit.started_at();
    let arrivals: Vec<Duration> = world
        .rate_limit
        .arrivals
        .iter()
        .map(|arrived_at| arrived_at.duration_since(started_at))
        .collect();
    let Some(arrived_after) = arrivals.get(index) else {
        panic!(
            "only {} arrivals were recorded, not {arrival}",
            arrivals.len()
        );
    };
    assert!(
        *arrived_after >= bound,
        "arrival {arrival} came {arrived_after:?} after the recorded start, sooner than the \
         allowance permits ({bound:?}); every arrival: {arrivals:?}"
    );
}
