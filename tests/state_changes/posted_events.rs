//! Events a scenario lists, events that tenants keep posting beside its statements, and their exact
//! delivery.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** The posts of a list of events, the lanes that post each event and then a copy of it,
//!   the reader that keeps the scenario's subscription moving beside them, and the comparison of
//!   what arrived with what was posted.
//! - **Depends on.** The scenario world, its acknowledged HTTP publisher and its active session.
//! - **Must not know.** Which graph node drops a copy, or what a statement changes meanwhile.

use std::{collections::BTreeSet, time::Duration};

use cucumber::{gherkin::Step, then, when};
use futures_util::{StreamExt as _, future::join_all, stream};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::parse_duration_text;
use nervix_primitives::{sync::CancellationToken, task::AbortOnDropHandle, time::Instant};

use crate::{
    ScenarioWorld,
    common::{cluster::AcknowledgedHttpPublisher, raw_session::TestSession},
    docstring, expand_placeholders,
};

/// How many events of one tenant are on their way at once.
const LANES_PER_TENANT: i64 = 4;

/// The transactions of one lane begin this far after those of the lane before it, so no lane
/// reaches the transactions of another.
const LANE_TRANSACTIONS: i64 = 1_000_000;

/// How many tenants of a crowd post at once.
const POSTING_TENANTS: usize = 32;

/// How long the graph may take to acknowledge one event.
const ACKNOWLEDGEMENT_WAIT: Duration = Duration::from_secs(60);

/// One event as a tenant posts it and as the subscription delivers it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct PostedEvent {
    tenant: String,
    txn_id: i64,
    attempt: i64,
}

impl PostedEvent {
    fn payload(&self) -> String {
        serde_json::json!({
            "tenant": self.tenant,
            "txn_id": self.txn_id,
            "attempt": self.attempt,
        })
        .to_string()
    }

    fn parse(payload: &str) -> Self {
        let fields: serde_json::Value = serde_json::from_str(payload)
            .unwrap_or_else(|error| panic!("'{payload}' is no JSON event: {error}"));
        Self {
            tenant: fields["tenant"]
                .as_str()
                .assured("an event of these scenarios names its tenant")
                .to_string(),
            txn_id: fields["txn_id"]
                .as_i64()
                .assured("an event of these scenarios names its transaction"),
            attempt: fields["attempt"]
                .as_i64()
                .assured("an event of these scenarios counts its attempts"),
        }
    }

    /// The event in a row of the subscription, which shows the branch key before the payload.
    fn delivered(row: &str) -> Self {
        let (_, payload) = row
            .split_once(" payload=")
            .unwrap_or_else(|| panic!("the subscription row '{row}' shows no payload"));
        Self::parse(payload)
    }
}

/// Posts the events of one tenant one after the other, each of them followed by a copy.
struct Lane {
    publisher: AcknowledgedHttpPublisher,
    tenant: String,
    next_txn: i64,
    posted: BTreeSet<PostedEvent>,
}

impl Lane {
    /// Posts the next event and then its copy. Each post waits until the graph acknowledged it and
    /// is made once, so an event the graph refuses or loses fails the scenario.
    async fn post_next(&mut self) {
        let event = PostedEvent {
            tenant: self.tenant.clone(),
            txn_id: self.next_txn,
            attempt: 1,
        };
        let copy = PostedEvent {
            attempt: 2,
            ..event.clone()
        };
        for posted in [&event, &copy] {
            self.publisher
                .publish_once(&posted.payload())
                .await
                .unwrap_or_else(|error| panic!("{posted:?} was not acknowledged: {error}"));
        }
        self.posted.insert(event);
        self.next_txn = self
            .next_txn
            .checked_add(1)
            .assured("a lane posts far fewer events than an I64 counts");
    }

    async fn post_until(mut self, stop: CancellationToken) -> BTreeSet<PostedEvent> {
        while !stop.is_cancelled() {
            nervix_primitives::task::consume_budget().await;
            self.post_next().await;
        }
        self.posted
    }
}

/// The scenario's session and the rows its subscription delivered while the tenants posted.
pub(crate) struct ReadBesidePosting {
    session: TestSession,
    received: Vec<PostedEvent>,
}

/// Reads the subscription until `stop`, so a full subscription queue never holds the graph back.
async fn read_beside_posting(
    mut session: TestSession,
    stop: CancellationToken,
) -> ReadBesidePosting {
    let mut received = Vec::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            _ = stop.cancelled() => return ReadBesidePosting { session, received },
            row = session.next_subscription() => match row {
                Ok(row) => received.push(PostedEvent::delivered(&row.payload)),
                Err(error) => panic!("the subscription ended while tenants posted: {error}"),
            },
        }
    }
}

/// The events tenants post beside a scenario's statements.
pub(crate) enum PostedEvents {
    Posting {
        stop_posting: CancellationToken,
        lanes: Vec<AbortOnDropHandle<BTreeSet<PostedEvent>>>,
        stop_reading: CancellationToken,
        reader: AbortOnDropHandle<ReadBesidePosting>,
    },
    Stopped {
        posted: BTreeSet<PostedEvent>,
        received: Vec<PostedEvent>,
    },
}

/// The events a step lists, one JSON object a line.
fn listed_events(world: &ScenarioWorld, step: &Step) -> Vec<String> {
    expand_placeholders(world, docstring(step))
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect()
}

/// Posts the listed events in the order of the list, each in a request of its own.
#[when(expr = "these events are posted to node {string} host {string} path {string}")]
async fn when_these_events_are_posted(
    world: &mut ScenarioWorld,
    node: String,
    host: String,
    path: String,
    #[step] step: &Step,
) {
    let node = expand_placeholders(world, &node);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    for event in listed_events(world, step) {
        world
            .cluster()
            .publish_http(&node, &host, &path, &event)
            .await
            .unwrap_or_else(|error| panic!("the event {event} was not accepted: {error}"));
    }
}

/// Posts the listed events in the order of the list. Each post waits until the graph acknowledged
/// it and is made once, so an event the graph refuses or loses fails the scenario.
#[when(
    expr = "these events are acknowledged within {string} by node {string} host {string} path \
            {string}"
)]
async fn when_these_events_are_acknowledged(
    world: &mut ScenarioWorld,
    wait: String,
    node: String,
    host: String,
    path: String,
    #[step] step: &Step,
) {
    let wait = parse_duration_text(&wait).assured("the step's bound is a valid duration");
    let node = expand_placeholders(world, &node);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let publisher = world
        .cluster()
        .acknowledged_http_publisher(&node, &host, &path, wait);
    for event in listed_events(world, step) {
        publisher
            .publish_once(&event)
            .await
            .unwrap_or_else(|error| panic!("the event {event} was not acknowledged: {error}"));
    }
}

/// The tenants `tenant-1`, `tenant-2` and so on post one event each, many of them at once, so a
/// graph gets more branches than one page of a state change takes. Each post waits until the graph
/// acknowledged it and is made once.
#[when(
    expr = "{int} tenants each post transaction {int} to node {string} host {string} path {string}"
)]
async fn when_many_tenants_post_a_transaction(
    world: &mut ScenarioWorld,
    tenants: u32,
    txn_id: i64,
    node: String,
    host: String,
    path: String,
) {
    let node = expand_placeholders(world, &node);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let publisher =
        world
            .cluster()
            .acknowledged_http_publisher(&node, &host, &path, ACKNOWLEDGEMENT_WAIT);
    let publisher = &publisher;
    stream::iter(1..=tenants)
        .for_each_concurrent(POSTING_TENANTS, |tenant| async move {
            let event = PostedEvent {
                tenant: format!("tenant-{tenant}"),
                txn_id,
                attempt: 1,
            };
            publisher
                .publish_once(&event.payload())
                .await
                .unwrap_or_else(|error| panic!("{event:?} was not acknowledged: {error}"));
        })
        .await;
}

/// Every listed tenant posts events until a later step stops it, several at once. The step returns
/// once the graph acknowledged the first event of every lane and its copy, so whatever follows runs
/// beside the posts.
#[when(
    expr = "tenants {string} begin posting events, each with a copy, to node {string} host \
            {string} path {string}"
)]
async fn when_tenants_begin_posting_events(
    world: &mut ScenarioWorld,
    tenants: String,
    node: String,
    host: String,
    path: String,
) {
    assert!(
        world.posted_events.is_none(),
        "tenants of this scenario already post events"
    );
    let node = expand_placeholders(world, &node);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let mut lanes = Vec::new();
    for tenant in tenants.split(',').map(str::trim) {
        for lane in 1..=LANES_PER_TENANT {
            lanes.push(Lane {
                publisher: world.cluster().acknowledged_http_publisher(
                    &node,
                    &host,
                    &path,
                    ACKNOWLEDGEMENT_WAIT,
                ),
                tenant: tenant.to_string(),
                next_txn: lane
                    .checked_mul(LANE_TRANSACTIONS)
                    .assured("a handful of lanes stays far below the I64 range"),
                posted: BTreeSet::new(),
            });
        }
    }
    let session = world
        .active_session
        .take()
        .expect("an active session with a subscription must exist");
    let stop_reading = CancellationToken::new();
    let reader = AbortOnDropHandle::new(nervix_primitives::task::spawn(read_beside_posting(
        session,
        stop_reading.clone(),
    )));
    join_all(lanes.iter_mut().map(Lane::post_next)).await;
    let stop_posting = CancellationToken::new();
    let mut posting = Vec::new();
    for lane in lanes {
        posting.push(AbortOnDropHandle::new(nervix_primitives::task::spawn(
            lane.post_until(stop_posting.clone()),
        )));
    }
    world.posted_events = Some(PostedEvents::Posting {
        stop_posting,
        lanes: posting,
        stop_reading,
        reader,
    });
}

/// Each lane finishes the event it is posting, and the scenario has its session back.
#[when("the tenants stop posting events")]
async fn when_tenants_stop_posting_events(world: &mut ScenarioWorld) {
    let Some(PostedEvents::Posting {
        stop_posting,
        lanes,
        stop_reading,
        reader,
    }) = world.posted_events.take()
    else {
        panic!("no tenant of this scenario posts events");
    };
    stop_posting.cancel();
    let mut posted = BTreeSet::new();
    for lane in lanes {
        let events = lane
            .await
            .unwrap_or_else(|error| panic!("a tenant could not post its events: {error}"));
        posted.extend(events);
    }
    stop_reading.cancel();
    let read = reader
        .await
        .unwrap_or_else(|error| panic!("the subscription could not be read: {error}"));
    world.active_session = Some(read.session);
    world.posted_events = Some(PostedEvents::Stopped {
        posted,
        received: read.received,
    });
}

/// Compares every row the subscription delivered since the tenants began to post with the first
/// copy of each event they posted and with the listed events, one JSON object a line. Each of them
/// arrives exactly once, and nothing else does.
#[then(
    expr = "within {string} the relay subscription receives each posted event once and these \
            events"
)]
async fn then_each_posted_event_arrives_once(
    world: &mut ScenarioWorld,
    limit: String,
    #[step] step: &Step,
) {
    let bound = parse_duration_text(&limit).assured("the step's bound is a valid duration");
    let Some(PostedEvents::Stopped { posted, received }) = world.posted_events.take() else {
        panic!("a preceding step stops the tenants that post events");
    };
    let mut missing = posted;
    for listed in listed_events(world, step) {
        let event = PostedEvent::parse(&listed);
        assert!(
            missing.insert(event.clone()),
            "the step lists {event:?}, which is expected already"
        );
    }
    let expected = missing.len();
    for event in received {
        assert!(
            missing.remove(&event),
            "{event:?} arrived again, or is a copy that was to be dropped"
        );
    }
    let session = world
        .active_session
        .as_mut()
        .verified("the step that stops the tenants gives the session back");
    let deadline = Instant::now() + bound;
    while !missing.is_empty() {
        nervix_primitives::task::consume_budget().await;
        let row = session
            .try_next_subscription(deadline.saturating_duration_since(Instant::now()))
            .await
            .expect("the subscription stays open while the scenario reads it");
        let Some(row) = row else {
            panic!(
                "{} of {expected} events did not arrive within {limit}, such as {:?}",
                missing.len(),
                missing.first()
            );
        };
        let event = PostedEvent::delivered(&row.payload);
        assert!(
            missing.remove(&event),
            "{event:?} arrived again, or is a copy that was to be dropped"
        );
    }
}
