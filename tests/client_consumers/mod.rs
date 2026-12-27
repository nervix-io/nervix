//! Public scenarios for opening and settling native client emitter output.
//!
//! Layer: test harness.
//! - **Owns.** Named consumer attachments on gRPC or console WebSocket, their observed Arrow
//!   attempts and explicit application settlements.
//! - **Depends on.** The Rust client, raw console session and Arrow IPC reader.
//! - **Must not know.** The graph's assignment implementation or the owning node.

use std::{
    collections::BTreeMap,
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_ipc::reader::StreamReader;
use cucumber::{then, when};
use nervix_client_core::{ClientError, ConsumerConnection, EmitterConsumer, EmitterDelivery};
use nervix_client_wire::{
    ClientRequest, CloseEmitterRequest, ConsumerId, EmitterBatchDecision, EmitterBatchReceived,
    EmitterOpenRefusal, EmitterSettlement, OpenEmitterDisposition, OpenEmitterRequest,
    ReadEmitterBatchRequest, ReadEmitterDisposition, ReplyBody, SettleEmitterBatchRequest,
};
use nervix_models::{ClientConsumerLimits, EmitterName, parse_duration_text};
use nervix_primitives::sync::StdArc;

use super::{
    client_producers::{expected_fields, scenario_domain},
    *,
};

const OPEN_WAIT: Duration = Duration::from_secs(30);

#[then(
    expr = "consumer {string} receives {int} interleaved rows with {int}-byte ids exactly once \
            and acknowledges them"
)]
async fn then_consumer_receives_interleaved_rows(
    world: &mut ScenarioWorld,
    consumer: String,
    expected: usize,
    id_bytes: usize,
) {
    let ScenarioConsumer::Native(client) = world
        .consumers
        .open
        .get(&consumer)
        .expect("the native consumer is open")
    else {
        panic!("this check uses the native consumer");
    };
    let deadline = Instant::now() + OPEN_WAIT;
    let mut seen = std::collections::BTreeSet::new();
    let mut branches = BTreeMap::new();
    while seen.len() < expected {
        let received = nervix_primitives::time::timeout_at(deadline, client.next_batch()).await;
        let delivery = match received {
            Ok(delivery) => delivery,
            Err(error) => {
                let admissions = world
                    .fault_injection
                    .capability_relay_admissions(&world.domain);
                let refusals = world
                    .fault_injection
                    .capability_relay_refusals(&world.domain);
                panic!(
                    "all {expected} output rows arrive before their deadline; received row \
                     identities {seen:?} across branches {branches:?}; relay admissions \
                     {admissions:?}; refusals {refusals:?}: {error}"
                );
            }
        }
        .expect("consumer read succeeds")
        .expect("consumer remains open");
        let batch = delivery.record_batch().expect("valid Arrow output");
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("id is STRING");
        let amounts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("amount is I64");
        let tenants = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("tenant is STRING");
        for row in 0..batch.num_rows() {
            let amount = usize::try_from(amounts.value(row)).expect("nonnegative row identity");
            assert!(
                amount < expected && seen.insert(amount),
                "no missing, extra or duplicated input row"
            );
            let tenant = if amount % 2 == 0 { "acme" } else { "globex" };
            let prefix = format!("row-{amount:04}-");
            let padding = id_bytes
                .checked_sub(prefix.len())
                .expect("id holds its identity");
            assert_eq!(ids.value(row), format!("{prefix}{}", "x".repeat(padding)));
            assert_eq!(tenants.value(row), tenant);
            let fingerprint = delivery.branch_fingerprint.expect("branch identity");
            if let Some(prior) = branches.insert(tenant, fingerprint) {
                assert_eq!(prior, fingerprint);
            }
        }
        assert_eq!(
            delivery.ack().await.expect("application acknowledgement"),
            EmitterSettlement::Confirmed
        );
    }
    assert_eq!(branches.len(), 2);
    assert_ne!(branches["acme"], branches["globex"]);
    let remaining =
        nervix_primitives::time::timeout(Duration::from_millis(200), client.next_batch()).await;
    assert!(
        remaining.is_err(),
        "no duplicate output follows the complete row set"
    );
}

#[then(
    expr = "consumer {string} receives {int} rows across {int} distinct branches exactly once and \
            acknowledges them"
)]
async fn then_consumer_receives_distinct_branch_rows(
    world: &mut ScenarioWorld,
    consumer: String,
    expected: usize,
    expected_branches: usize,
) {
    let ScenarioConsumer::Native(client) = world
        .consumers
        .open
        .get(&consumer)
        .expect("the native consumer is open")
    else {
        panic!("this check uses the native consumer");
    };
    let deadline = Instant::now() + OPEN_WAIT;
    let mut seen = std::collections::BTreeSet::new();
    let mut branches = std::collections::BTreeSet::new();
    while seen.len() < expected {
        let delivery = nervix_primitives::time::timeout_at(deadline, client.next_batch())
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "all {expected} output rows arrive before their deadline; received {} across \
                     {} branches: {error}",
                    seen.len(),
                    branches.len()
                )
            })
            .expect("consumer read succeeds")
            .expect("consumer remains open");
        let batch = delivery.record_batch().expect("valid Arrow output");
        let amounts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("amount is I64");
        let tenants = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("tenant is STRING");
        for row in 0..batch.num_rows() {
            let amount = usize::try_from(amounts.value(row)).expect("nonnegative row identity");
            assert!(
                amount < expected && seen.insert(amount),
                "no missing, extra or duplicated input row"
            );
            branches.insert(tenants.value(row).to_string());
        }
        assert_eq!(
            delivery.ack().await.expect("application acknowledgement"),
            EmitterSettlement::Confirmed
        );
    }
    assert_eq!(branches.len(), expected_branches);
}

#[derive(Default)]
pub(crate) struct ScenarioConsumers {
    open: BTreeMap<String, ScenarioConsumer>,
    received: BTreeMap<String, Received>,
    pending_reads: BTreeMap<String, AbortOnDropHandle<EmitterDelivery>>,
    pending_opens: BTreeMap<String, AbortOnDropHandle<EmitterConsumer>>,
}

impl ScenarioConsumers {
    pub(super) fn native(&self, name: &str) -> &EmitterConsumer {
        let Some(ScenarioConsumer::Native(consumer)) = self.open.get(name) else {
            panic!("the scenario opens native consumer {name}");
        };
        consumer
    }
}

enum ScenarioConsumer {
    Native(StdArc<EmitterConsumer>),
    WebSocket { session: String, id: ConsumerId },
}

struct Received {
    consumer: String,
    attempt: Attempt,
}

enum Attempt {
    Native(EmitterDelivery),
    WebSocket(EmitterBatchReceived),
}

impl Attempt {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Native(attempt) => &attempt.batch,
            Self::WebSocket(attempt) => &attempt.batch,
        }
    }

    fn identity(&self) -> (uuid::Uuid, uuid::Uuid) {
        match self {
            Self::Native(attempt) => (attempt.identity, attempt.reference),
            Self::WebSocket(attempt) => (attempt.identity, attempt.reference),
        }
    }
}

fn limits() -> ClientConsumerLimits {
    ClientConsumerLimits {
        batches: NonZeroU32::new(8).expect("literal is nonzero"),
        bytes: NonZeroU64::new(8 * 1024 * 1024).expect("literal is nonzero"),
    }
}

#[then(expr = "within {string} the leader node describes emitter {string} with")]
async fn then_leader_describes_emitter_with(
    world: &mut ScenarioWorld,
    within: String,
    emitter: String,
    #[step] step: &Step,
) {
    let within = parse_duration_text(&within).expect("the step names a valid duration");
    let expected = expand_placeholders(world, docstring(step));
    let emitter = expand_placeholders(world, &emitter);
    let deadline = Instant::now() + within;
    loop {
        nervix_primitives::task::consume_budget().await;
        let leader = running_leader_node(world).await;
        let output = world
            .cluster()
            .run_command(
                &leader,
                &world.domain,
                &format!("DESCRIBE EMITTER {emitter};"),
            )
            .await
            .unwrap_or_else(|error| format!("DESCRIBE failed: {error}"));
        let missing = expected
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !output.contains(line))
            .collect::<Vec<_>>();
        if missing.is_empty() {
            world.last_command_output = Some(output);
            return;
        }
        assert!(
            Instant::now() < deadline,
            "DESCRIBE EMITTER {emitter} never reported {missing:?}; last output:\n{output}"
        );
        nervix_primitives::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn open(
    world: &mut ScenarioWorld,
    session: &str,
    consumer: &str,
    emitter: &str,
    fields: &str,
    websocket: bool,
) {
    let deadline = Instant::now() + OPEN_WAIT;
    let emitter = EmitterName::parse(&expand_placeholders(world, emitter))
        .expect("scenario emitter is a name");
    let fields = expected_fields(&expand_placeholders(world, fields));
    let domain = scenario_domain(world);
    loop {
        let opened = if websocket {
            let raw = world
                .producers
                .sessions
                .get_mut(session)
                .unwrap_or_else(|| panic!("WebSocket session '{session}' is not connected"));
            let request = raw
                .send(ClientRequest::OpenEmitter(OpenEmitterRequest {
                    domain: domain.clone(),
                    emitter: emitter.clone(),
                    expected_fields: fields.clone(),
                    limits: limits(),
                }))
                .await
                .expect("console consumer open sent");
            let reply = raw
                .reply(request, OPEN_WAIT)
                .await
                .expect("console consumer open answered");
            let ReplyBody::OpenEmitter(outcome) = reply.body else {
                panic!("console consumer open got {:?}", reply.body);
            };
            match outcome.disposition {
                OpenEmitterDisposition::Opened(_) => Ok(ScenarioConsumer::WebSocket {
                    session: session.to_string(),
                    id: ConsumerId::opened_by(request),
                }),
                OpenEmitterDisposition::Refused { refusal, .. } => Err(refusal),
            }
        } else {
            let client = world
                .transaction_clients
                .get(session)
                .unwrap_or_else(|| panic!("client '{session}' is not connected"));
            match client
                .subscribe_emitter(domain.clone(), emitter.clone(), fields.clone(), limits())
                .await
            {
                Ok(opened) => Ok(ScenarioConsumer::Native(StdArc::new(opened))),
                Err(report) => match report.current_context() {
                    ClientError::ConsumerRefused { refusal, .. } => Err(*refusal),
                    other => panic!("consumer open failed: {other}"),
                },
            }
        };
        match opened {
            Ok(opened) => {
                assert!(
                    world
                        .consumers
                        .open
                        .insert(consumer.to_string(), opened)
                        .is_none(),
                    "consumer '{consumer}' already exists"
                );
                return;
            }
            Err(EmitterOpenRefusal::EndpointUnavailable) if Instant::now() < deadline => {
                nervix_primitives::time::sleep(Duration::from_millis(50)).await;
            }
            Err(refusal) => panic!("emitter consumer open was refused: {refusal:?}"),
        }
    }
}

#[when(
    expr = "client {string} opens consumer {string} on emitter {string} expecting fields {string}"
)]
async fn when_client_opens_consumer(
    world: &mut ScenarioWorld,
    session: String,
    consumer: String,
    emitter: String,
    fields: String,
) {
    open(world, &session, &consumer, &emitter, &fields, false).await;
}

#[when(
    expr = "WebSocket session {string} opens consumer {string} on emitter {string} expecting \
            fields {string}"
)]
async fn when_console_opens_consumer(
    world: &mut ScenarioWorld,
    session: String,
    consumer: String,
    emitter: String,
    fields: String,
) {
    open(world, &session, &consumer, &emitter, &fields, true).await;
}

/// Starts a native consumer's open without waiting for its answer, so the scenario can act while
/// the open is in flight; `consumer {string} finishes opening` completes it.
#[when(
    expr = "client {string} starts opening consumer {string} on emitter {string} expecting fields \
            {string}"
)]
async fn when_client_starts_opening_consumer(
    world: &mut ScenarioWorld,
    session: String,
    consumer: String,
    emitter: String,
    fields: String,
) {
    let emitter = EmitterName::parse(&expand_placeholders(world, &emitter))
        .expect("scenario emitter is a name");
    let fields = expected_fields(&expand_placeholders(world, &fields));
    let domain = scenario_domain(world);
    let client = world
        .transaction_clients
        .get(&session)
        .unwrap_or_else(|| panic!("client '{session}' is not connected"))
        .clone();
    let opening = nervix_primitives::task::spawn(async move {
        let opened = nervix_primitives::time::timeout(
            OPEN_WAIT,
            client.subscribe_emitter(domain, emitter, fields, limits()),
        )
        .await
        .expect("the consumer opens before its scenario deadline");
        match opened {
            Ok(consumer) => consumer,
            Err(report) => panic!("consumer open failed: {report:?}"),
        }
    });
    assert!(
        world
            .consumers
            .pending_opens
            .insert(consumer, AbortOnDropHandle::new(opening))
            .is_none(),
        "a consumer name starts one open"
    );
}

#[when(expr = "consumer {string} finishes opening")]
async fn when_consumer_finishes_opening(world: &mut ScenarioWorld, consumer: String) {
    let opening = world
        .consumers
        .pending_opens
        .remove(&consumer)
        .unwrap_or_else(|| panic!("no open was started for consumer '{consumer}'"));
    let opened = opening.await.expect("the consumer's open task completes");
    assert!(
        world
            .consumers
            .open
            .insert(
                consumer.clone(),
                ScenarioConsumer::Native(StdArc::new(opened))
            )
            .is_none(),
        "consumer '{consumer}' already exists"
    );
}

/// Drops an application's client right after it started a consumer open, as an application that
/// goes away does: the scenario keeps no handle to the client or to the open, so nothing it holds
/// keeps the session.
#[when(expr = "client {string} goes away without waiting for consumer {string} to open")]
async fn when_client_goes_away_while_consumer_opens(
    world: &mut ScenarioWorld,
    session: String,
    consumer: String,
) {
    let opening = world
        .consumers
        .pending_opens
        .remove(&consumer)
        .unwrap_or_else(|| panic!("no open was started for consumer '{consumer}'"));
    drop(opening);
    let client = world
        .transaction_clients
        .remove(&session)
        .unwrap_or_else(|| panic!("client '{session}' is not connected"));
    drop(client);
}

#[then(
    expr = "client {string} cannot open a consumer on emitter {string} expecting fields {string} \
            because {string}"
)]
async fn then_consumer_open_refused(
    world: &mut ScenarioWorld,
    session: String,
    emitter: String,
    fields: String,
    reason: String,
) {
    open_refused(world, &session, &emitter, &fields, &reason, false).await;
}

#[then(
    expr = "WebSocket session {string} cannot open a consumer on emitter {string} expecting \
            fields {string} because {string}"
)]
async fn then_console_consumer_open_refused(
    world: &mut ScenarioWorld,
    session: String,
    emitter: String,
    fields: String,
    reason: String,
) {
    open_refused(world, &session, &emitter, &fields, &reason, true).await;
}

async fn open_refused(
    world: &mut ScenarioWorld,
    session: &str,
    emitter: &str,
    fields: &str,
    reason: &str,
    websocket: bool,
) {
    let emitter = EmitterName::parse(&expand_placeholders(world, emitter))
        .expect("scenario emitter is a name");
    let fields = expected_fields(&expand_placeholders(world, fields));
    let domain = scenario_domain(world);
    let refusal = if websocket {
        let raw = world
            .producers
            .sessions
            .get_mut(session)
            .unwrap_or_else(|| panic!("WebSocket session '{session}' is not connected"));
        let request = raw
            .send(ClientRequest::OpenEmitter(OpenEmitterRequest {
                domain,
                emitter,
                expected_fields: fields,
                limits: limits(),
            }))
            .await
            .expect("console consumer open sent");
        let reply = raw
            .reply(request, OPEN_WAIT)
            .await
            .expect("console consumer open answered");
        let ReplyBody::OpenEmitter(outcome) = reply.body else {
            panic!("console consumer open got {:?}", reply.body);
        };
        match outcome.disposition {
            OpenEmitterDisposition::Opened(_) => panic!("consumer open unexpectedly succeeded"),
            OpenEmitterDisposition::Refused { refusal, .. } => refusal,
        }
    } else {
        let client = world
            .transaction_clients
            .get(session)
            .unwrap_or_else(|| panic!("client '{session}' is not connected"));
        let report = match client
            .subscribe_emitter(domain, emitter, fields, limits())
            .await
        {
            Ok(_) => panic!("consumer open unexpectedly succeeded"),
            Err(report) => report,
        };
        let ClientError::ConsumerRefused { refusal, .. } = report.current_context() else {
            panic!("consumer open failed for another reason: {report:?}");
        };
        *refusal
    };
    let expected = match reason {
        "schema mismatch" => EmitterOpenRefusal::SchemaMismatch,
        "invalid limits" => EmitterOpenRefusal::InvalidLimits,
        "domain stopped" => EmitterOpenRefusal::DomainStopped,
        "session capacity exhausted" => EmitterOpenRefusal::SessionCapacityExhausted,
        "endpoint unavailable" => EmitterOpenRefusal::EndpointUnavailable,
        other => panic!("undeclared consumer refusal expectation '{other}'"),
    };
    assert_eq!(refusal, expected);
}

#[when(expr = "consumer {string} reads output batch {string}")]
async fn when_consumer_reads(world: &mut ScenarioWorld, consumer: String, batch: String) {
    let attached = world
        .consumers
        .open
        .get(&consumer)
        .unwrap_or_else(|| panic!("consumer '{consumer}' is not open"));
    let attempt = match attached {
        ScenarioConsumer::Native(client) => {
            let delivery = nervix_primitives::time::timeout(OPEN_WAIT, client.next_batch())
                .await
                .expect("consumer read deadline")
                .expect("consumer read reply")
                .expect("consumer endpoint stayed open");
            Attempt::Native(delivery)
        }
        ScenarioConsumer::WebSocket { session, id } => {
            let raw = world
                .producers
                .sessions
                .get_mut(session)
                .expect("console session remains connected");
            let request = raw
                .send(ClientRequest::ReadEmitterBatch(ReadEmitterBatchRequest {
                    consumer: *id,
                }))
                .await
                .expect("console consumer read sent");
            let reply = raw
                .reply(request, OPEN_WAIT)
                .await
                .expect("console consumer read answered");
            let ReplyBody::ReadEmitterBatch(outcome) = reply.body else {
                panic!("console consumer read got {:?}", reply.body);
            };
            let ReadEmitterDisposition::Batch(batch) = outcome.disposition else {
                panic!("console consumer ended while awaiting output");
            };
            Attempt::WebSocket(batch)
        }
    };
    assert!(
        world
            .consumers
            .received
            .insert(batch, Received { consumer, attempt })
            .is_none()
    );
}

#[then(expr = "consumer {string} reports an attachment interruption")]
async fn then_consumer_reports_interruption(world: &mut ScenarioWorld, consumer: String) {
    let ScenarioConsumer::Native(client) = world
        .consumers
        .open
        .get(&consumer)
        .unwrap_or_else(|| panic!("consumer '{consumer}' is not open"))
    else {
        panic!("session interruption requires a native consumer");
    };
    let report = match nervix_primitives::time::timeout(OPEN_WAIT, client.next_batch())
        .await
        .expect("consumer interruption deadline")
    {
        Err(report) => report,
        Ok(_) => panic!("the first read after an attachment gap must report the interruption"),
    };
    assert!(matches!(
        report.current_context(),
        ClientError::ConsumerInterrupted
    ));
}

#[when(expr = "consumer {string} starts waiting for output batch {string}")]
async fn when_consumer_starts_read(world: &mut ScenarioWorld, consumer: String, batch: String) {
    let ScenarioConsumer::Native(client) = world
        .consumers
        .open
        .get(&consumer)
        .unwrap_or_else(|| panic!("consumer '{consumer}' is not open"))
    else {
        panic!("the concurrent read check uses a native client");
    };
    let client = client.clone();
    let wait = nervix_primitives::task::spawn(async move {
        nervix_primitives::time::timeout(OPEN_WAIT, client.next_batch())
            .await
            .expect("consumer read deadline")
            .expect("consumer read reply")
            .expect("consumer endpoint stayed open")
    });
    assert!(
        world
            .consumers
            .pending_reads
            .insert(batch, AbortOnDropHandle::new(wait))
            .is_none()
    );
}

/// Starts a read that drives the consumer's restoration, as `consumer {string} starts waiting for
/// output batch {string}` does, but waits for its batch as long as the step says, so a scenario can
/// outlast a restoration backoff longer than the ordinary read wait.
#[when(expr = "consumer {string} starts waiting up to {string} for output batch {string}")]
async fn when_consumer_starts_bounded_read(
    world: &mut ScenarioWorld,
    consumer: String,
    bound: String,
    batch: String,
) {
    let bound = parse_duration_text(&bound).expect("the step's read bound is a valid duration");
    let ScenarioConsumer::Native(client) = world
        .consumers
        .open
        .get(&consumer)
        .unwrap_or_else(|| panic!("consumer '{consumer}' is not open"))
    else {
        panic!("a read that drives a restoration uses a native client");
    };
    let client = client.clone();
    let wait = nervix_primitives::task::spawn(async move {
        nervix_primitives::time::timeout(bound, client.next_batch())
            .await
            .unwrap_or_else(|_| panic!("the consumer read was not answered within {bound:?}"))
            .expect("consumer read reply")
            .expect("consumer endpoint stayed open")
    });
    assert!(
        world
            .consumers
            .pending_reads
            .insert(batch, AbortOnDropHandle::new(wait))
            .is_none()
    );
}

/// Measures how long after the event saved in a timestamp placeholder the consumer's attachment
/// was restored, and requires it within the step's bound. The wait itself outlasts the bound, so a
/// restoration that only comes back after the client's own backoff fails with its measured delay.
#[then(
    expr = "consumer {string} is attached again within {string} of timestamp placeholder {string}"
)]
async fn then_consumer_is_attached_again_within(
    world: &mut ScenarioWorld,
    consumer: String,
    bound: String,
    anchor: String,
) {
    let bound = parse_duration_text(&bound).expect("the step's delay bound is a valid duration");
    let ScenarioConsumer::Native(client) = world
        .consumers
        .open
        .get(&consumer)
        .unwrap_or_else(|| panic!("consumer '{consumer}' is not open"))
    else {
        panic!("a restored attachment is observed on a native consumer");
    };
    let client = client.clone();
    let what = format!("consumer '{consumer}'");
    let delay = measured_restoration_delay(
        world,
        &anchor,
        &what,
        || client.connection() == ConsumerConnection::Active,
        || format!("{:?}", client.connection()),
    )
    .await;
    assert!(
        delay < bound,
        "consumer '{consumer}' was attached again {delay:?} after timestamp placeholder \
         '{anchor}', not within {bound:?}"
    );
}

#[when(expr = "consumer {string} finishes waiting for output batch {string}")]
async fn when_consumer_finishes_read(world: &mut ScenarioWorld, consumer: String, batch: String) {
    let wait = world
        .consumers
        .pending_reads
        .remove(&batch)
        .unwrap_or_else(|| panic!("no read was started for output batch '{batch}'"));
    let delivery = wait.await.expect("consumer read task completes");
    assert!(
        world
            .consumers
            .received
            .insert(
                batch,
                Received {
                    consumer,
                    attempt: Attempt::Native(delivery),
                }
            )
            .is_none()
    );
}

/// The one Arrow batch an output batch the scenario read carries.
fn decoded_output_batch(world: &ScenarioWorld, batch: &str) -> RecordBatch {
    let received = world
        .consumers
        .received
        .get(batch)
        .unwrap_or_else(|| panic!("output batch '{batch}' was not read"));
    match &received.attempt {
        Attempt::Native(delivery) => delivery
            .record_batch()
            .expect("SDK verifies exact Arrow output"),
        Attempt::WebSocket(_) => {
            let mut reader =
                StreamReader::try_new(std::io::Cursor::new(received.attempt.bytes()), None)
                    .expect("client output is Arrow IPC");
            let decoded = reader
                .next()
                .expect("one Arrow batch")
                .expect("valid Arrow batch");
            assert!(
                reader.next().is_none(),
                "one delivery carries exactly one Arrow batch"
            );
            decoded
        }
    }
}

#[then(expr = "output batch {string} contains id {string} and cents {int}")]
async fn then_output_batch_contains(
    world: &mut ScenarioWorld,
    batch: String,
    id: String,
    cents: i64,
) {
    let decoded = decoded_output_batch(world, &batch);
    assert_eq!(decoded.num_rows(), 1);
    assert_eq!(decoded.schema().fields().len(), 2);
    let ids = decoded
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("id is STRING");
    let values = decoded
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("cents is I64");
    assert_eq!(ids.value(0), id);
    assert_eq!(values.value(0), cents);
}

/// The row a producer submitted with `producer ... submits batch ... with one N-byte id` arrives
/// whole: its id of exactly that many `x` bytes and its amount of one.
#[then(expr = "output batch {string} carries one {int}-byte id")]
async fn then_output_batch_carries_long_id(
    world: &mut ScenarioWorld,
    batch: String,
    length: usize,
) {
    let decoded = decoded_output_batch(world, &batch);
    assert_eq!(
        decoded.num_rows(),
        1,
        "output batch '{batch}' carries one row"
    );
    assert_eq!(decoded.schema().fields().len(), 2);
    let ids = decoded
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("id is STRING");
    let amounts = decoded
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("amount is I64");
    let id = ids.value(0);
    assert_eq!(
        id.len(),
        length,
        "output batch '{batch}' carries an id of {} bytes",
        id.len()
    );
    assert!(
        id.bytes().all(|byte| byte == b'x'),
        "output batch '{batch}' carries the id it was sent"
    );
    assert_eq!(amounts.value(0), 1);
}

#[then(expr = "output batches {string} cover both sources and branches")]
async fn then_output_batches_cover_sources_and_branches(world: &mut ScenarioWorld, names: String) {
    let mut observed = BTreeMap::new();
    for name in names.split(',').map(str::trim) {
        let received = world
            .consumers
            .received
            .get(name)
            .unwrap_or_else(|| panic!("output batch '{name}' was not read"));
        let Attempt::Native(delivery) = &received.attempt else {
            panic!("this source and branch check uses the Rust consumer");
        };
        let decoded = delivery.record_batch().expect("SDK verifies Arrow output");
        assert_eq!(decoded.num_rows(), 1);
        let id = decoded
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("id is STRING")
            .value(0)
            .to_string();
        let cents = decoded
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("cents is I64")
            .value(0);
        let branch = delivery.branch_fingerprint.expect("a branch fingerprint");
        assert!(
            observed
                .insert(
                    (delivery.source_relay.as_str().to_string(), id),
                    (branch, cents)
                )
                .is_none(),
            "one delivery per source and branch"
        );
    }
    assert_eq!(observed.len(), 4);
    for source in ["orders", "invoices"] {
        assert_eq!(observed[&(source.to_string(), "o-1".to_string())].1, 100);
        assert_eq!(observed[&(source.to_string(), "o-2".to_string())].1, 200);
    }
    assert_eq!(
        observed[&("orders".to_string(), "o-1".to_string())].0,
        observed[&("invoices".to_string(), "o-1".to_string())].0,
    );
    assert_eq!(
        observed[&("orders".to_string(), "o-2".to_string())].0,
        observed[&("invoices".to_string(), "o-2".to_string())].0,
    );
    assert_ne!(
        observed[&("orders".to_string(), "o-1".to_string())].0,
        observed[&("orders".to_string(), "o-2".to_string())].0,
    );
}

#[when(expr = "output batch {string} is acknowledged")]
async fn when_output_batch_acknowledged(world: &mut ScenarioWorld, batch: String) {
    assert_eq!(
        settle(world, &batch, EmitterBatchDecision::Ack).await,
        EmitterSettlement::Confirmed
    );
}

#[then(expr = "consumer {string} receives no further output for {string}")]
async fn then_consumer_receives_no_further_output(
    world: &mut ScenarioWorld,
    consumer: String,
    duration: String,
) {
    let wait = parse_duration_text(&duration).expect("valid duration");
    let client = world.consumers.native(&consumer);
    let unexpected = nervix_primitives::time::timeout(wait, client.next_batch()).await;
    assert!(
        unexpected.is_err(),
        "consumer '{consumer}' received an unexpected extra batch within {wait:?}"
    );
}

#[when(expr = "output batch {string} is retried")]
async fn when_output_batch_retried(world: &mut ScenarioWorld, batch: String) {
    assert_eq!(
        settle(world, &batch, EmitterBatchDecision::Retry).await,
        EmitterSettlement::Confirmed
    );
}

#[when(expr = "output batch {string} is rejected because {string}")]
async fn when_output_batch_rejected(world: &mut ScenarioWorld, batch: String, reason: String) {
    assert_eq!(
        settle(world, &batch, EmitterBatchDecision::Reject(reason)).await,
        EmitterSettlement::Confirmed
    );
}

#[then(expr = "output batch {string} has a stale acknowledgement reference")]
async fn then_stale_output_ack(world: &mut ScenarioWorld, batch: String) {
    assert_eq!(
        settle(world, &batch, EmitterBatchDecision::Ack).await,
        EmitterSettlement::StaleReference
    );
}

#[then(expr = "output batches {string} and {string} retain one identity with distinct attempts")]
async fn then_same_delivery_identity(world: &mut ScenarioWorld, first: String, second: String) {
    let first = world
        .consumers
        .received
        .get(&first)
        .expect("first output was read");
    let second = world
        .consumers
        .received
        .get(&second)
        .expect("second output was read");
    let (first_identity, first_reference) = first.attempt.identity();
    let (second_identity, second_reference) = second.attempt.identity();
    assert_eq!(first_identity, second_identity);
    assert_ne!(first_reference, second_reference);
    assert_eq!(first.attempt.bytes(), second.attempt.bytes());
}

async fn settle(
    world: &mut ScenarioWorld,
    batch: &str,
    decision: EmitterBatchDecision,
) -> EmitterSettlement {
    let received = world
        .consumers
        .received
        .get(batch)
        .unwrap_or_else(|| panic!("output batch '{batch}' was not read"));
    match &received.attempt {
        Attempt::Native(delivery) => match decision {
            EmitterBatchDecision::Ack => delivery.ack().await.expect("ACK reply"),
            EmitterBatchDecision::Retry => delivery.retry().await.expect("retry reply"),
            EmitterBatchDecision::Reject(reason) => {
                delivery.reject(reason).await.expect("reject reply")
            }
        },
        Attempt::WebSocket(delivery) => {
            let ScenarioConsumer::WebSocket { session, id } = world
                .consumers
                .open
                .get(&received.consumer)
                .expect("consumer remains open")
            else {
                panic!("consumer transport changed");
            };
            let raw = world
                .producers
                .sessions
                .get_mut(session)
                .expect("console session remains connected");
            let request = raw
                .send(ClientRequest::SettleEmitterBatch(
                    SettleEmitterBatchRequest {
                        consumer: *id,
                        reference: delivery.reference,
                        decision,
                    },
                ))
                .await
                .expect("console ACK sent");
            let reply = raw
                .reply(request, OPEN_WAIT)
                .await
                .expect("console ACK confirmed");
            let ReplyBody::SettleEmitterBatch(outcome) = reply.body else {
                panic!("console ACK got {:?}", reply.body);
            };
            outcome.disposition
        }
    }
}

#[when(expr = "consumer {string} closes")]
async fn when_consumer_closes(world: &mut ScenarioWorld, consumer: String) {
    let attached = world
        .consumers
        .open
        .remove(&consumer)
        .unwrap_or_else(|| panic!("consumer '{consumer}' is not open"));
    match attached {
        ScenarioConsumer::Native(native) => {
            let native = StdArc::try_unwrap(native)
                .unwrap_or_else(|_| panic!("consumer '{consumer}' still has handles"));
            native
                .close()
                .await
                .expect("native consumer close answered");
        }
        ScenarioConsumer::WebSocket { session, id } => {
            let raw = world
                .producers
                .sessions
                .get_mut(&session)
                .expect("console session remains connected");
            let request = raw
                .send(ClientRequest::CloseEmitter(CloseEmitterRequest {
                    consumer: id,
                }))
                .await
                .expect("console consumer close sent");
            let reply = raw
                .reply(request, OPEN_WAIT)
                .await
                .expect("console consumer close answered");
            assert!(matches!(reply.body, ReplyBody::CloseEmitter(_)));
        }
    }
}

#[then(expr = "consumer {string} eventually ends")]
async fn then_consumer_ends(world: &mut ScenarioWorld, consumer: String) {
    let attached = world
        .consumers
        .open
        .get(&consumer)
        .unwrap_or_else(|| panic!("consumer '{consumer}' is not open"));
    match attached {
        ScenarioConsumer::Native(client) => {
            let interrupted = nervix_primitives::time::timeout(OPEN_WAIT, client.next_batch())
                .await
                .expect("consumer end deadline")
                .err()
                .expect("an ended attachment reports interruption");
            assert!(matches!(
                interrupted.current_context(),
                ClientError::ConsumerInterrupted
            ));
            let terminal = nervix_primitives::time::timeout(OPEN_WAIT, client.next_batch())
                .await
                .expect("consumer restoration deadline")
                .err()
                .expect("the changed or removed endpoint requires a new open");
            assert!(matches!(
                terminal.current_context(),
                ClientError::ConsumerReopenRequired(_)
            ));
        }
        ScenarioConsumer::WebSocket { session, id } => {
            let raw = world
                .producers
                .sessions
                .get_mut(session)
                .expect("console session remains connected");
            let request = raw
                .send(ClientRequest::ReadEmitterBatch(ReadEmitterBatchRequest {
                    consumer: *id,
                }))
                .await
                .expect("console consumer end read sent");
            let reply = raw
                .reply(request, OPEN_WAIT)
                .await
                .expect("console consumer end read answered");
            let ReplyBody::ReadEmitterBatch(outcome) = reply.body else {
                panic!("console consumer end read got {:?}", reply.body);
            };
            assert!(matches!(outcome.disposition, ReadEmitterDisposition::Ended));
        }
    }
}

#[then(expr = "consumer {string} requires an explicit new open")]
async fn then_consumer_requires_new_open(world: &mut ScenarioWorld, consumer: String) {
    let attached = world
        .consumers
        .open
        .get(&consumer)
        .unwrap_or_else(|| panic!("consumer '{consumer}' is not open"));
    if let ScenarioConsumer::Native(client) = attached {
        let report = match client.next_batch().await {
            Err(report) => report,
            Ok(_) => panic!("the stopped consumer must not follow the next START"),
        };
        assert!(matches!(
            report.current_context(),
            ClientError::ConsumerReopenRequired(_)
        ));
    }
}
