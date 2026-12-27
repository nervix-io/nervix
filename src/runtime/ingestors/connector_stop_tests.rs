//! A domain stop that meets an ingestor's loop at a read: while the loop waits on its transport,
//! while the host takes in what the read returned, and once the loop waits for something else.
//!
//! Layer: test harness.
//! - **Owns.** Engaging a domain stop while a production loop or the production host is at one step
//!   of a read, and what the node's view of the stopping domain waits for then.
//! - **Depends on.** The unfolding domain fixture of the data-path tests, the arriving answers of
//!   the poll tests, the scripted connector, the production host and loops, and the node's view of a
//!   stopping domain.
//! - **Must not know.** Connector drivers, the leader's rounds over the nodes, or the end of a
//!   domain's clock.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector::{NoIngestHeaders, NoIngestMetadata};
use nervix_connector_fake::{FakeIngestor, FakeMessage, IngestorObservations};
use nervix_models::{
    DataPlaneSettingOverrides, DataPlaneSettings, IngestQuiesceMode, IngestQuiesceOverflow,
};
use nervix_primitives::sync::blocking::Mutex;

use super::{
    super::composition_fixture::byte_allowance,
    data_path_tests::{PACED_INTAKE, UnfoldingDomain, eventually, ingest_bytes, quiesce_control},
    poll_tests::{arriving_intake, handed_poll},
    tests::{SingleOccurrenceCadence, cadence_of, empty_ingestor},
    *,
};
use crate::runtime::reconnect_backoff::reconnect_policy;

/// The intake of an ingestor whose pause only suspends it and whose input nothing acknowledges, as
/// a Kafka topic declares it.
const SUSPENDED_INTAKE: IngestorIntakePolicy = IngestorIntakePolicy::declared(
    nervix_models::IngestorEntityCapabilities::of(nervix_models::IngestorEntityKind::Kafka(
        nervix_models::KafkaIngestorEntity::Topic,
    )),
    IngestorAckPolicy::None,
);

/// The bytes of a payload `{"user_id":<digit>}`.
const PAYLOAD_BYTES: usize = 13;

/// Whether the node's view of the stopping domain still names work in motion, which the stop waits
/// for.
fn stop_waits(fixture: &UnfoldingDomain) -> bool {
    fixture
        .runtime
        .observe_stopping_domain(&fixture.domain)
        .moving()
}

/// The quiesce control the node knows the fixture's ingestor by, governed by `mode`.
fn registered_control(
    fixture: &UnfoldingDomain,
    mode: IngestQuiesceMode,
) -> Arc<IngestorQuiesceControl> {
    let control = quiesce_control(fixture, mode);
    let ingestor = DomainNodeRef::node_in(
        fixture.domain.clone(),
        ModelKind::Ingestor,
        fixture.ingestor.clone(),
    );
    fixture.runtime.inner.ingestor_quiescence.insert(
        DomainNodeUnitRef::new(ingestor, Unit::SINGLE),
        control.clone(),
    );
    control
}

/// The production loop that drives a unit's scripted connector.
#[derive(Debug, Clone, Copy)]
enum UnitLoop {
    /// Reads batches from a broker.
    Broker,
    /// Polls once for each beat of its cadence.
    Paced,
}

/// The fixture's ingestor, whose scripted connector one production loop drives.
struct DrivenUnit {
    observations: Arc<Mutex<IngestorObservations>>,
    shutdown: watch::Sender<bool>,
    running: nervix_primitives::task::JoinHandle<()>,
}

impl DrivenUnit {
    /// How long the loop waits before it tries a failed transport again, which no test reaches.
    const RETRY: Duration = Duration::from_secs(3_600);

    async fn start(
        fixture: &mut UnfoldingDomain,
        unit_loop: UnitLoop,
        connector: FakeIngestor,
    ) -> Self {
        let observations = connector.observations.clone();
        let quiesce = registered_control(fixture, IngestQuiesceMode::Suspend);
        let settings = DataPlaneSettings::resolve(DataPlaneSettingOverrides {
            reconnect_initial: Some(Self::RETRY),
            reconnect_max: Some(Self::RETRY),
            ..Default::default()
        })
        .assured("the reconnect policy starts at its maximum");
        let (shutdown, shutdown_rx) = watch::channel(false);
        let running = match unit_loop {
            UnitLoop::Broker => {
                let host = fixture
                    .host(quiesce, shutdown_rx.clone(), SUSPENDED_INTAKE)
                    .await;
                nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
                    connector,
                    IngestorLoopHost::new(host),
                    BrokerIngestorPolicy::new(
                        IngestorAckPolicy::None,
                        PositionClass::Replayable,
                        settings,
                    ),
                    shutdown_rx,
                    nervix_connector::RetryBackoffSettings::default(),
                ))
            }
            UnitLoop::Paced => {
                let host = fixture
                    .host(quiesce, shutdown_rx.clone(), PACED_INTAKE)
                    .await;
                nervix_primitives::task::spawn(run_paced_ingestor(
                    connector,
                    host,
                    SingleOccurrenceCadence {
                        occurrence: Some(Timestamp::from_unix_nanos(1)),
                    },
                    NonZeroUsize::MIN,
                    shutdown_rx,
                    cadence_of(reconnect_policy(settings)),
                ))
            }
        };
        Self {
            observations,
            shutdown,
            running,
        }
    }

    /// Waits until the loop has asked its transport for input.
    async fn reads(&self) {
        eventually("the loop asks its transport for input", || {
            let observations = self.observations.lock();
            !observations.requests.is_empty() || !observations.paced_polls.is_empty()
        })
        .await;
    }

    async fn stop(self) {
        self.shutdown.send_replace(true);
        self.running
            .await
            .assured("the unit's loop ends without a panic");
    }
}

/// Whatever a read returns after a stop began still enters the graph, so the stop waits until the
/// loop it interrupts has left its read.
#[nervix_primitives::test]
async fn a_stop_waits_until_the_loop_it_interrupts_has_left_its_read() {
    for unit_loop in [UnitLoop::Broker, UnitLoop::Paced] {
        let mut fixture = UnfoldingDomain::start().await;
        let (transport, receiver) = nervix_primitives::sync::mpsc::channel(1);
        let unit = DrivenUnit::start(&mut fixture, unit_loop, FakeIngestor::new(receiver)).await;
        unit.reads().await;

        fixture.runtime.engage_domain_stop_intake(&fixture.domain);
        assert!(
            stop_waits(&fixture),
            "the stop found nothing in motion inside a read of the {unit_loop:?} loop"
        );
        eventually("the stop finds nothing in motion after the read", || {
            !stop_waits(&fixture)
        })
        .await;

        unit.stop().await;
        drop(transport);
        fixture.finish().await;
    }
}

/// A loop whose transport failed reads nothing until its next attempt, so a stop doesn't wait for
/// that attempt.
#[nervix_primitives::test]
async fn a_stop_waits_for_no_loop_between_a_failed_read_and_its_next_attempt() {
    for unit_loop in [UnitLoop::Broker, UnitLoop::Paced] {
        let mut fixture = UnfoldingDomain::start().await;
        let mut connector = FakeIngestor::empty(Arc::default());
        match unit_loop {
            UnitLoop::Broker => connector.failed_reads_left = 1,
            UnitLoop::Paced => {
                let refused = IngestorError::Misconfigured { connector: "fake" };
                connector.polls.push_back(Err(Report::new(refused)));
            }
        }
        let unit = DrivenUnit::start(&mut fixture, unit_loop, connector).await;
        unit.reads().await;

        fixture.runtime.engage_domain_stop_intake(&fixture.domain);
        assert!(
            !stop_waits(&fixture),
            "the stop waits for the next attempt of the {unit_loop:?} loop"
        );

        unit.stop().await;
        fixture.finish().await;
    }
}

/// A stop waits for the in-progress read and its admitted row. The excess payload finishes
/// intake without waiting for the allowance to refill.
#[nervix_primitives::test]
async fn a_stop_finishes_the_read_that_contains_an_excess_payload() {
    let mut fixture = UnfoldingDomain::start().await;
    fixture.rate_limit = Some(byte_allowance(PAYLOAD_BYTES));
    let quiesce = registered_control(&fixture, IngestQuiesceMode::Suspend);
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture.host(quiesce, shutdown, SUSPENDED_INTAKE).await;
    assert!(host.begin_read(), "nothing suspends the ingestor yet");
    fixture.runtime.engage_domain_stop_intake(&fixture.domain);
    assert!(stop_waits(&fixture), "the read is underway");

    let payloads = [br#"{"user_id":7}"#, br#"{"user_id":8}"#];
    let mut messages = Vec::with_capacity(payloads.len());
    for payload in &payloads {
        messages.push(IngestorIntakeMessage {
            payload: payload.as_slice(),
            metadata: IngestMetadataRow::headers(
                &NoIngestHeaders,
                &NoIngestMetadata(PAYLOAD_BYTES),
            ),
        });
    }
    nervix_primitives::time::timeout(
        Duration::from_secs(10),
        host.intake_unacknowledged(messages, None),
    )
    .await
    .expect("intake completes before the spent allowance refills")
    .expect("the ingestor finishes the whole read");
    host.end_read();
    assert!(
        stop_waits(&fixture),
        "the admitted row still needs to flush"
    );
    host.flush()
        .await
        .expect("the suspended broker loop flushes its open group");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    eventually("the admitted row finishes", || !stop_waits(&fixture)).await;
    fixture.finish().await;
}

/// The connector settles a whole mixed batch once, including the excess position, after the graph
/// delivers what the allowance admitted.
#[nervix_primitives::test]
async fn a_parallel_broker_batch_settles_its_excess_position_with_the_admitted_rows() {
    let mut fixture = UnfoldingDomain::start().await;
    fixture.rate_limit = Some(byte_allowance(PAYLOAD_BYTES));
    let quiesce = registered_control(&fixture, IngestQuiesceMode::Suspend);
    let (shutdown_tx, shutdown) = watch::channel(false);
    let kind = nervix_models::IngestorEntityKind::Kafka(nervix_models::KafkaIngestorEntity::Topic);
    let acknowledgement = IngestorAckPolicy::Parallel {
        max_in_flight: NonZeroUsize::new(2).assured("the fixture reads two positions per batch"),
        batch_timeout: Duration::from_millis(10),
        timeout: Duration::from_secs(10),
        retry: nervix_connector::ParsedRetryPolicy {
            backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(2),
        },
    };
    let intake = IngestorIntakePolicy::declared(
        nervix_models::IngestorEntityCapabilities::of(kind),
        acknowledgement,
    );
    let host = fixture.host(quiesce, shutdown.clone(), intake).await;
    let observations = Arc::new(Mutex::new(IngestorObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector.queued().extend([
        FakeMessage::new(7, br#"{"user_id":7}"#.to_vec()),
        FakeMessage::new(8, br#"{"user_id":8}"#.to_vec()),
    ]);
    let running = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
        connector,
        IngestorLoopHost::new(host),
        BrokerIngestorPolicy::new(
            acknowledgement,
            PositionClass::Replayable,
            DataPlaneSettings::default(),
        ),
        shutdown,
        nervix_connector::RetryBackoffSettings::default(),
    ));
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    eventually("the transport confirms the mixed batch", || {
        !observations.lock().acknowledged.is_empty()
    })
    .await;
    shutdown_tx.send_replace(true);
    running.await.expect("the intake loop stops");
    assert_eq!(observations.lock().acknowledged, [vec![7, 8]]);
    fixture.finish().await;
}

/// Nothing that drains under a pause waits for an answer the pause retains as it arrives. A stop
/// sends on whatever its ingestors read, so one that begins meanwhile waits until the answer was
/// read whole and its rows were handed on.
#[nervix_primitives::test]
async fn a_stop_waits_for_an_answer_a_pause_was_retaining() {
    let mut fixture = UnfoldingDomain::start().await;
    let memory = fixture.runtime.executor().held_memory().clone();
    let quiesce = registered_control(
        &fixture,
        IngestQuiesceMode::Buffer {
            max_size: "1MiB".to_string(),
            overflow: IngestQuiesceOverflow::DropOldest,
        },
    );
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    let (shutdown_tx, shutdown) = watch::channel(false);
    let host = fixture
        .host(quiesce, shutdown.clone(), arriving_intake("1KiB"))
        .await;
    let (parts, handed) = nervix_primitives::sync::mpsc::unbounded_channel::<&'static [u8]>();
    let mut connector = empty_ingestor(Arc::new(Mutex::new(IngestorObservations::default())));
    connector.polls.push_back(Ok(handed_poll(handed)));
    let running = nervix_primitives::task::spawn(run_paced_ingestor(
        connector,
        host,
        SingleOccurrenceCadence {
            occurrence: Some(Timestamp::from_unix_nanos(1)),
        },
        NonZeroUsize::MIN,
        shutdown,
        cadence_of(reconnect_policy(DataPlaneSettings::default())),
    ));
    parts
        .send(br#"{"user_id":7}"#)
        .assured("the loop reads the answer until its sender is dropped");
    let arrived: u64 = PAYLOAD_BYTES.arch_into();
    eventually("the pause holds what arrived of the answer", || {
        ingest_bytes(&memory) == arrived
    })
    .await;
    assert!(!stop_waits(&fixture), "no drain under the pause waits");

    fixture.runtime.engage_domain_stop_intake(&fixture.domain);
    assert!(
        stop_waits(&fixture),
        "the stop found nothing in motion while its ingestor read an answer it sends on"
    );

    drop(parts);
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    eventually("the stop finds nothing left in motion", || {
        !stop_waits(&fixture)
    })
    .await;
    shutdown_tx.send_replace(true);
    running.await.assured("the paced loop ends without a panic");
    fixture.finish().await;
}
