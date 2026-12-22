//! Steps that break an emitter's connection partway through a transfer and observe what its
//! `ON LOST IN FLIGHT` clause did with the messages it had written.
//!
//! Layer: test harness.
//! - **Owns.** A stallable endpoint in front of the scenario's Syslog listener, arming an endpoint to
//!   cut the connection carrying a client's byte past a count with or without its dependency's side,
//!   and the per-branch counts of the records two subscriptions delivered, matched against the
//!   branch whose transfer broke.
//! - **Depends on.** The scenario world, its session's subscriptions and the stallable TCP proxy.
//! - **Must not know.** The collector's framing, the emitter host's settlement or which branch a
//!   node publishes first.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the public observations of a broken transfer")
)]

use super::*;
use crate::common::stallable_tcp_proxy::DependencySide;

/// How long nothing more may arrive once every expected record did, before the counts are judged:
/// a record that arrives twice must never arrive, so this window proves the absence of extras.
const SETTLED_QUIET: Duration = Duration::from_secs(3);

/// How long the Syslog listener behind a stallable endpoint may take to accept connections once
/// its domain started, on a host that runs many scenarios at once.
const LISTENER_START_WITHIN: Duration = Duration::from_secs(60);

/// The kinds of record each branch posts, in the order the branch posts them.
const RECORD_KINDS: [&str; 3] = ["first", "bulk", "last"];

/// Stand a stallable endpoint in front of the scenario's Syslog listener, and record its
/// `host:port` in placeholder `name`.
#[given(expr = "a stallable endpoint {string} stands in front of the Syslog listener")]
async fn given_a_stallable_endpoint_stands_in_front_of_the_syslog_listener(
    world: &mut ScenarioWorld,
    name: String,
) {
    let listener = world.syslog_ingest_addr();
    let listener = listener
        .parse::<std::net::SocketAddr>()
        .unwrap_or_else(|error| {
            panic!("the Syslog listener address '{listener}' is not an address: {error}")
        });
    // The listener starts with its domain, after the collector may dial the endpoint: a client the
    // endpoint accepts first waits for the listener instead of losing what it writes.
    let proxy = StallableTcpProxy::start_waiting_for_dependency(
        listener.ip().to_string(),
        listener.port(),
        LISTENER_START_WITHIN,
    )
    .await
    .unwrap_or_else(|error| panic!("the stallable endpoint '{name}' could not listen: {error}"));
    world
        .placeholders
        .insert(name.clone(), proxy.local_addr().to_string());
    world.stallable_tcp_proxies.insert(name, proxy);
}

/// Arm the endpoint to forward the first `bytes` bytes its clients write, then cut the connection
/// that carries the next one: the client sees that connection reset in the middle of what it
/// writes, and the dependency an orderly end after the forwarded bytes.
#[given(expr = "the stallable endpoint {string} cuts its connection after forwarding {int} bytes")]
fn given_the_stallable_endpoint_cuts_its_connection_after_forwarding(
    world: &mut ScenarioWorld,
    name: String,
    bytes: usize,
) {
    arm_cut(world, &name, bytes, DependencySide::Ends);
}

/// Arm the same cut for the client alone: the dependency's side stays open until the scenario
/// ends, as a client that vanishes leaves it. A dependency may abandon what it read but did not
/// handle yet when its connection ends, so a scenario that expects the forwarded messages there
/// arms the cut this way.
#[given(
    expr = "the stallable endpoint {string} cuts its client off after forwarding {int} bytes and \
            leaves its dependency connected"
)]
fn given_the_stallable_endpoint_cuts_its_client_off_after_forwarding(
    world: &mut ScenarioWorld,
    name: String,
    bytes: usize,
) {
    arm_cut(world, &name, bytes, DependencySide::StaysOpen);
}

fn arm_cut(world: &ScenarioWorld, name: &str, bytes: usize, dependency: DependencySide) {
    world
        .stallable_tcp_proxies
        .get(name)
        .unwrap_or_else(|| panic!("stallable endpoint '{name}' is not configured"))
        .cut_after(bytes, dependency);
}

#[then(expr = "the stallable endpoint {string} eventually cuts a connection")]
async fn then_the_stallable_endpoint_eventually_cuts_a_connection(
    world: &mut ScenarioWorld,
    name: String,
) {
    world
        .stallable_tcp_proxies
        .get(&name)
        .unwrap_or_else(|| panic!("stallable endpoint '{name}' is not configured"))
        .cut_fired(Duration::from_secs(120))
        .await
        .unwrap_or_else(|error| panic!("the stallable endpoint '{name}' cut nothing: {error}"));
}

/// The role a branch plays in a scenario that cuts one connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BranchRole {
    /// The branch whose records the broken connection carried when it was cut.
    Cut,
    /// The branch the emitter wrote on a connection nothing cut.
    Other,
}

impl BranchRole {
    fn parse(cell: &str) -> Self {
        match cell {
            "cut" => Self::Cut,
            "other" => Self::Other,
            other => panic!("a branch role is 'cut' or 'other', found '{other}'"),
        }
    }
}

/// One row of the expectation: how often a subscription delivers each record of one branch, and
/// what every one of those deliveries carries.
#[derive(Debug)]
struct ExpectedBranchRecords {
    subscription: String,
    role: BranchRole,
    /// The count of each kind of record, in the order of [`RECORD_KINDS`].
    counts: [usize; 3],
    carries: Vec<String>,
}

impl ExpectedBranchRecords {
    fn rows(step: &Step) -> Vec<Self> {
        let table = step
            .table
            .as_ref()
            .expect("the step lists the records each subscription receives");
        let mut rows = table.rows.iter();
        let header = rows.next().expect("the table has a header row");
        assert_eq!(
            header,
            &["subscription", "branch", "first", "bulk", "last", "carries"],
            "the table's columns are subscription, branch, first, bulk, last and carries"
        );
        let mut expected = Vec::new();
        for row in rows {
            let count = |cell: &String| {
                cell.parse::<usize>()
                    .unwrap_or_else(|error| panic!("'{cell}' is not a count: {error}"))
            };
            let carries = match row[5].as_str() {
                "-" => Vec::new(),
                fragments => fragments.split_whitespace().map(str::to_string).collect(),
            };
            expected.push(Self {
                subscription: row[0].clone(),
                role: BranchRole::parse(&row[1]),
                counts: [count(&row[2]), count(&row[3]), count(&row[4])],
                carries,
            });
        }
        expected
    }
}

/// Collect what the session's subscriptions deliver until each has delivered as many records as
/// the table expects of it, then for [`SETTLED_QUIET`] more, and judge the counts: exactly one of
/// the two branches must match the `cut` rows and the other the `other` rows.
#[then(
    expr = "within {string} the branches {string} and {string} settle in the subscriptions, one \
            cut and the other not, as"
)]
async fn then_the_branches_settle_in_the_subscriptions(
    world: &mut ScenarioWorld,
    duration: String,
    first_branch: String,
    second_branch: String,
    #[step] step: &Step,
) {
    let expected = ExpectedBranchRecords::rows(step);
    let duration = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let mut awaited = BTreeMap::<String, usize>::new();
    for row in &expected {
        let awaited_of_subscription = awaited.entry(row.subscription.clone()).or_default();
        for count in row.counts {
            *awaited_of_subscription = awaited_of_subscription
                .checked_add(count)
                .verified("a table's counts are a handful of records");
        }
    }
    let deliveries = collect_until_settled(world, duration, &awaited).await;
    let branches = [first_branch, second_branch];
    let assignments = [
        (branches[0].as_str(), branches[1].as_str()),
        (branches[1].as_str(), branches[0].as_str()),
    ];
    let mut matching = Vec::new();
    let mut mismatches = Vec::new();
    for (cut, other) in assignments {
        match judge(&expected, &deliveries, cut, other) {
            Ok(()) => matching.push(cut),
            Err(mismatch) => mismatches.push(format!("with '{cut}' cut: {mismatch}")),
        }
    }
    assert_eq!(
        matching.len(),
        1,
        "exactly one branch must have been cut; matching {matching:?}, mismatches {mismatches:?}, \
         deliveries {:?}",
        summary(&deliveries)
    );
}

/// What the subscriptions delivered, by subscription, in arrival order.
type Deliveries = BTreeMap<String, Vec<String>>;

async fn collect_until_settled(
    world: &mut ScenarioWorld,
    duration: Duration,
    awaited: &BTreeMap<String, usize>,
) -> Deliveries {
    let session = world
        .active_session
        .as_mut()
        .expect("an active session with the subscriptions must exist");
    let deadline = Instant::now() + duration;
    let mut deliveries = Deliveries::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        if reached_awaited(&deliveries, awaited) {
            break;
        }
        let now = Instant::now();
        assert!(
            now < deadline,
            "timed out waiting for {awaited:?} records, delivered {:?}",
            summary(&deliveries)
        );
        let event = session
            .try_next_subscription(deadline.saturating_duration_since(now))
            .await
            .expect("failed while waiting for subscription payloads");
        let Some(event) = event else {
            continue;
        };
        deliveries
            .entry(event.subscription.as_str().to_string())
            .or_default()
            .push(event.payload);
    }
    // Anything that arrives now is beyond what was expected, and is judged with the rest.
    let quiet_until = Instant::now() + SETTLED_QUIET;
    loop {
        nervix_primitives::task::consume_budget().await;
        let now = Instant::now();
        if now >= quiet_until {
            break;
        }
        let event = session
            .try_next_subscription(quiet_until.saturating_duration_since(now))
            .await
            .expect("failed while waiting for subscription payloads");
        let Some(event) = event else {
            break;
        };
        deliveries
            .entry(event.subscription.as_str().to_string())
            .or_default()
            .push(event.payload);
    }
    deliveries
}

/// Whether every subscription delivered at least as many records as awaited of it.
fn reached_awaited(deliveries: &Deliveries, awaited: &BTreeMap<String, usize>) -> bool {
    for (subscription, count) in awaited {
        let delivered = match deliveries.get(subscription) {
            Some(payloads) => payloads.len(),
            None => 0,
        };
        if delivered < *count {
            return false;
        }
    }
    true
}

/// What `subscription` delivered, or nothing.
fn delivered_by<'a>(deliveries: &'a Deliveries, subscription: &str) -> &'a [String] {
    match deliveries.get(subscription) {
        Some(payloads) => payloads,
        None => &[],
    }
}

/// Whether the deliveries match the expectation with branch `cut` cut and `other` not.
fn judge(
    expected: &[ExpectedBranchRecords],
    deliveries: &Deliveries,
    cut: &str,
    other: &str,
) -> Result<(), String> {
    let mut accounted = BTreeMap::<String, usize>::new();
    for row in expected {
        let branch = match row.role {
            BranchRole::Cut => cut,
            BranchRole::Other => other,
        };
        let delivered = delivered_by(deliveries, &row.subscription);
        for (kind, count) in RECORD_KINDS.iter().zip(row.counts) {
            let record = format!("\"record\":\"{branch}-{kind}\"");
            let matched = delivered
                .iter()
                .filter(|payload| payload.contains(&record))
                .collect::<Vec<_>>();
            if matched.len() != count {
                return Err(format!(
                    "{} delivered {branch}-{kind} {} times, expected {count}",
                    row.subscription,
                    matched.len()
                ));
            }
            for payload in matched {
                for fragment in &row.carries {
                    if !payload.contains(fragment.as_str()) {
                        return Err(format!(
                            "{} delivered {branch}-{kind} without {fragment}",
                            row.subscription
                        ));
                    }
                }
            }
            let tally = accounted.entry(row.subscription.clone()).or_default();
            *tally = tally
                .checked_add(count)
                .verified("a table's counts are a handful of records");
        }
    }
    for (subscription, delivered) in deliveries {
        let expected_count = match accounted.get(subscription) {
            Some(count) => *count,
            None => 0,
        };
        if delivered.len() != expected_count {
            return Err(format!(
                "{subscription} delivered {} records, of which the table accounts for \
                 {expected_count}",
                delivered.len()
            ));
        }
    }
    Ok(())
}

/// The record each delivery names, without the large messages, for a readable failure.
fn summary(deliveries: &Deliveries) -> BTreeMap<String, Vec<String>> {
    let mut summary = BTreeMap::new();
    for (subscription, payloads) in deliveries {
        let mut records = Vec::new();
        for payload in payloads {
            records.push(record_of(payload).to_string());
        }
        summary.insert(subscription.clone(), records);
    }
    summary
}

/// The value of the `record` field a delivered JSON row carries.
fn record_of(payload: &str) -> &str {
    let Some((_, after_key)) = payload.split_once("\"record\":\"") else {
        return "<no record>";
    };
    match after_key.split_once('"') {
        Some((record, _)) => record,
        None => "<unterminated record>",
    }
}
