//! The service of an ingestor's transport while its loop waits for a step of its host.
//!
//! Layer: test harness.
//! - **Owns.** The reports of a check whose transport needs no service, the unit tests of which
//!   transports the loop services and of each wait for the host it services one through, and the
//!   test of a real host whose rows wait for a relay nobody reads.
//! - **Depends on.** The production broker loop and ingestor host, the gathering ingestor and the
//!   recording host of the read tests, the disturbed ingestor of the cadence tests, and the running
//!   domain of the data-path tests.
//! - **Must not know.** Broker drivers, or what a real transport does to keep its session.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector::{IngestMetadataRow, NoIngestHeaders, NoIngestMetadata};
use nervix_connector_fake::FakeMessage;
use nervix_primitives::sync::{Notify, blocking::Mutex};

use super::{
    super::{
        cadence_tests::DisturbedIngestor,
        data_path_tests::{UnfoldingDomain, WAITING_INTAKE},
        read::ReadEnd,
        read_tests::{
            Fixture, Observers, ReadEvent, RunningLoop, ScriptedAllowance, SeparatelySettled,
            gathering_policy, reach, unacknowledged_policy,
        },
        tests::{cadence_of, empty_ingestor},
    },
    *,
};

/// The reports of a check whose transport's service never fails.
pub(in super::super) struct NeverServiced;

impl IngestorTransportReports for NeverServiced {
    fn record_failed_service(&self, error: &Report<IngestorError>, _retry_after: Duration) {
        panic!("a check whose service never fails reported one that did: {error:#}");
    }
}

/// The service of a loop whose transport never fails, so its cadence decides nothing.
fn service() -> TransportService {
    TransportService::new(
        Box::new(NeverServiced),
        cadence_of(ParsedRetryPolicy {
            backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        }),
    )
}

/// How long after a batch was taken in its open group falls due for a flush.
const FLUSH_EVERY: Duration = Duration::from_millis(250);

/// How the loop settles what its host takes in.
#[derive(Clone, Copy, Debug)]
enum Settled {
    /// Nothing acknowledges what it reads.
    Never,
    /// Each batch is acknowledged as one.
    Together,
    /// Each message is acknowledged on its own.
    OneByOne,
}

/// A broker loop whose transport has a session, over a host whose relays the check fills.
struct ServicedLoop {
    running: RunningLoop,
    observers: Observers,
    service_began: Arc<Notify>,
}

impl ServicedLoop {
    fn start(settled: Settled) -> Self {
        Self::start_on(Fixture::new(), settled)
    }

    fn start_on(fixture: Fixture, settled: Settled) -> Self {
        let policy = match settled {
            Settled::Never => unacknowledged_policy(1),
            Settled::Together | Settled::OneByOne => gathering_policy(1),
        };
        Self::start_with_policy(fixture, settled, policy)
    }

    fn start_with_policy(fixture: Fixture, settled: Settled, policy: BrokerIngestorPolicy) -> Self {
        let Fixture {
            connector,
            host,
            observers,
        } = fixture;
        let service_began = Arc::new(Notify::new());
        let connector = connector.with_hold_maintenance(service_began.clone());
        let host = host.flushing_every(FLUSH_EVERY);
        let running = match settled {
            Settled::Never | Settled::Together => RunningLoop::start(connector, host, policy),
            Settled::OneByOne => RunningLoop::start(SeparatelySettled(connector), host, policy),
        };
        Self {
            running,
            observers,
            service_began,
        }
    }

    /// Lets the loop do everything it can do now: the paused clock moves on only once every task
    /// waits.
    async fn settle(&self) {
        nervix_primitives::time::sleep(Duration::from_millis(1)).await;
    }

    /// Waits until the loop services the session, and checks that it goes on servicing it, and does
    /// nothing else, for as long as its host waits.
    async fn assert_serviced_after(&self, expected: &[ReadEvent]) {
        reach(
            self.service_began.notified(),
            "the loop services the session of its transport",
        )
        .await;
        nervix_primitives::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(self.observers.events(), expected);
    }

    /// Stops the loop, and returns everything it did.
    async fn stop(self) -> Vec<ReadEvent> {
        self.running.stop().await;
        self.observers.events()
    }
}

/// The events of one read that took `position` alone and settled it.
fn read_of(position: u64) -> [ReadEvent; 5] {
    [
        ReadEvent::Began,
        ReadEvent::Took(position),
        ReadEvent::TookIn(vec![position]),
        ReadEvent::Ended,
        ReadEvent::Acknowledged(vec![position]),
    ]
}

/// The events of one read that took nothing before the loop cancelled it.
const CANCELLED_READ: [ReadEvent; 3] = [ReadEvent::Began, ReadEvent::Cancelled, ReadEvent::Ended];

/// A transport is serviced only where the loop would otherwise let its session end: once the loop
/// made it ready, and only when it has a session at all.
#[nervix_primitives::test]
async fn only_a_ready_transport_with_a_session_is_serviced() {
    let service = service();
    let Fixture { mut connector, .. } = Fixture::new();
    assert!(
        matches!(
            service.held(&mut connector, true),
            HeldTransport::Unattended
        ),
        "a transport without a session goes on by itself"
    );

    let mut connector = connector.with_hold_maintenance(Arc::new(Notify::new()));
    assert!(
        matches!(
            service.held(&mut connector, false),
            HeldTransport::Unattended
        ),
        "a transport the loop has yet to resume has no session to keep"
    );
    assert!(matches!(
        service.held(&mut connector, true),
        HeldTransport::Serviced { .. }
    ));
}

/// The host takes a batch in only once its rows are on their way, so a relay whose reader falls
/// behind makes the intake wait. The loop services the session meanwhile, whichever way it settles
/// the batch, and reads nothing further.
#[nervix_primitives::test(start_paused = true)]
async fn the_loop_services_its_transport_while_its_host_takes_a_batch_in() {
    for settled in [Settled::Never, Settled::Together, Settled::OneByOne] {
        let serviced = ServicedLoop::start(settled);
        serviced.observers.control.fill_relays();
        serviced.observers.send(1).await;
        serviced.observers.send(2).await;
        serviced
            .assert_serviced_after(&[
                ReadEvent::Began,
                ReadEvent::Took(1),
                ReadEvent::MaintenanceStarted,
            ])
            .await;

        serviced.observers.control.empty_relays();
        serviced.settle().await;
        let events = serviced.stop().await;
        let mut expected = vec![
            ReadEvent::Began,
            ReadEvent::Took(1),
            ReadEvent::MaintenanceStarted,
            ReadEvent::TookIn(vec![1]),
            ReadEvent::MaintenanceEnded,
            ReadEvent::Ended,
            ReadEvent::Acknowledged(vec![1]),
        ];
        expected.extend(read_of(2));
        expected.extend(CANCELLED_READ);
        expected.extend([ReadEvent::Flushed, ReadEvent::Closed]);
        assert_eq!(events, expected, "{settled:?}");
    }
}

/// What a pause retained is handed on before the loop reads again, which waits like any other
/// hand-over.
#[nervix_primitives::test(start_paused = true)]
async fn the_loop_services_its_transport_while_its_host_replays_what_a_pause_retained() {
    let serviced = ServicedLoop::start(Settled::Never);
    serviced.settle().await;
    serviced.observers.control.fill_relays();
    serviced
        .observers
        .control
        .end_a_pause_that_retained_one_payload();
    let mut expected = CANCELLED_READ.to_vec();
    expected.push(ReadEvent::MaintenanceStarted);
    serviced.assert_serviced_after(&expected).await;

    serviced.observers.control.empty_relays();
    serviced.settle().await;
    let events = serviced.stop().await;
    expected.extend([ReadEvent::Replayed, ReadEvent::MaintenanceEnded]);
    expected.extend(CANCELLED_READ);
    expected.push(ReadEvent::Closed);
    assert_eq!(events, expected);
}

/// A pause hands on the rows of the open group before it suspends the transport, so the session
/// lives until the last of them is on its way.
#[nervix_primitives::test(start_paused = true)]
async fn the_loop_services_its_transport_until_a_pause_may_suspend_it() {
    let serviced = ServicedLoop::start(Settled::Never);
    serviced.observers.send(1).await;
    serviced.settle().await;
    serviced.observers.control.fill_relays();
    serviced.observers.control.suspend_intake();
    let mut expected = read_of(1).to_vec();
    expected.extend(CANCELLED_READ);
    expected.push(ReadEvent::MaintenanceStarted);
    serviced.assert_serviced_after(&expected).await;

    serviced.observers.control.empty_relays();
    serviced.settle().await;
    let events = serviced.stop().await;
    expected.extend([
        ReadEvent::Flushed,
        ReadEvent::MaintenanceEnded,
        ReadEvent::Suspended,
        ReadEvent::Closed,
    ]);
    assert_eq!(events, expected);
}

/// A pause can end while the rows before it still wait. The transport was serviced all along, so the
/// loop neither suspends nor resumes it, and reads on.
#[nervix_primitives::test(start_paused = true)]
async fn a_pause_that_ends_while_the_rows_before_it_wait_leaves_the_transport_alone() {
    let serviced = ServicedLoop::start(Settled::Never);
    serviced.observers.send(1).await;
    serviced.settle().await;
    serviced.observers.control.fill_relays();
    serviced.observers.control.suspend_intake();
    let mut expected = read_of(1).to_vec();
    expected.extend(CANCELLED_READ);
    expected.push(ReadEvent::MaintenanceStarted);
    serviced.assert_serviced_after(&expected).await;

    serviced.observers.control.resume_intake();
    serviced.observers.control.empty_relays();
    serviced.settle().await;
    let events = serviced.stop().await;
    expected.extend([ReadEvent::Flushed, ReadEvent::MaintenanceEnded]);
    // The end of the pause is a change of its own, which the next read learns of.
    expected.extend(CANCELLED_READ);
    expected.extend(CANCELLED_READ);
    expected.push(ReadEvent::Closed);
    assert_eq!(events, expected);
}

/// While the `RATE LIMIT` allowance is spent the loop services the session until the allowance
/// returns, and goes on servicing it through a flush that falls due meanwhile and has to wait.
#[nervix_primitives::test(start_paused = true)]
async fn the_loop_services_its_transport_through_a_flush_inside_an_allowance_hold() {
    let Fixture {
        connector,
        host,
        observers,
    } = Fixture::new();
    // Far beyond the check: only the stop ends the hold.
    let allowance = Arc::new(ScriptedAllowance::spent(Duration::from_secs(3600)));
    allowance.return_room();
    let serviced = ServicedLoop::start_with_policy(
        Fixture {
            connector,
            host: host.with_allowance(allowance.clone()),
            observers,
        },
        Settled::Never,
        unacknowledged_policy(1).with_rate_limit_return(true),
    );
    serviced.settle().await;
    serviced.observers.send(1).await;
    serviced.settle().await;
    allowance.spend();
    serviced.observers.control.fill_relays();
    serviced.observers.send(2).await;
    let mut expected = read_of(1).to_vec();
    expected.extend([
        ReadEvent::Began,
        ReadEvent::Took(2),
        ReadEvent::HeldBack,
        ReadEvent::Ended,
        ReadEvent::Returned(vec![2]),
        ReadEvent::MaintenanceStarted,
    ]);
    reach(
        serviced.service_began.notified(),
        "the loop services the session while the allowance is spent",
    )
    .await;
    assert_eq!(serviced.observers.events(), expected);
    // The flush takes over from the hold: the paused clock reaches the instant it falls due.
    expected.extend([ReadEvent::MaintenanceEnded, ReadEvent::MaintenanceStarted]);
    serviced.assert_serviced_after(&expected).await;

    serviced.observers.control.empty_relays();
    serviced.settle().await;
    let events = serviced.stop().await;
    expected.extend([
        ReadEvent::Flushed,
        ReadEvent::MaintenanceEnded,
        ReadEvent::MaintenanceStarted,
        ReadEvent::MaintenanceEnded,
        ReadEvent::HoldEnded,
        ReadEvent::Closed,
    ]);
    assert_eq!(events, expected);
}

/// The rows taken in before a failure are handed on before the loop waits to try again. A transport
/// that is still ready keeps its session until they are.
#[nervix_primitives::test(start_paused = true)]
async fn the_loop_services_its_transport_through_the_flush_before_a_retry_wait() {
    let Fixture {
        connector,
        host,
        observers,
    } = Fixture::new();
    let service_began = Arc::new(Notify::new());
    let mut connector = connector.with_hold_maintenance(service_began.clone());
    let mut host = IngestorLoopHost::new(host.flushing_every(FLUSH_EVERY));
    host.intake_unacknowledged(vec![IngestorIntakeMessage {
        payload: &[1],
        metadata: IngestMetadataRow::headers(&NoIngestHeaders, &NoIngestMetadata(0)),
    }])
    .await
    .expect("the recording host takes every batch in");
    observers.control.fill_relays();

    let delay = Duration::from_secs(5);
    let started = Instant::now();
    let waiting = nervix_primitives::task::spawn(async move {
        let service = service();
        let (_running, mut shutdown) = watch::channel(false);
        let goes_on = ReadEnd::Returned
            .wait_for_retry(
                service.held(&mut connector, true),
                &mut host,
                &mut shutdown,
                delay,
            )
            .await;
        (goes_on, Instant::now())
    });
    reach(
        service_began.notified(),
        "the loop services the session while the flush waits",
    )
    .await;
    let relays_full = Duration::from_secs(60);
    nervix_primitives::time::sleep(relays_full).await;
    observers.control.empty_relays();

    let (goes_on, ended) = waiting.await.expect("the wait ends without a panic");
    assert!(goes_on, "nothing stops the loop");
    assert!(
        ended.duration_since(started) >= relays_full + delay,
        "the retry delay starts once the rows are on their way"
    );
    assert_eq!(
        observers.events(),
        [
            ReadEvent::TookIn(vec![1]),
            ReadEvent::MaintenanceStarted,
            ReadEvent::Flushed,
            ReadEvent::MaintenanceEnded,
        ]
    );
}

/// A stop hands on the rows of the open group before the loop closes the transport, whose session
/// lives until then.
#[nervix_primitives::test(start_paused = true)]
async fn the_loop_services_its_transport_until_its_last_rows_are_handed_on() {
    let serviced = ServicedLoop::start(Settled::Never);
    serviced.observers.send(1).await;
    serviced.settle().await;
    serviced.observers.control.fill_relays();
    serviced.running.shutdown.send_replace(true);
    let mut expected = read_of(1).to_vec();
    expected.extend(CANCELLED_READ);
    expected.push(ReadEvent::MaintenanceStarted);
    serviced.assert_serviced_after(&expected).await;

    serviced.observers.control.empty_relays();
    let events = serviced.stop().await;
    expected.extend([
        ReadEvent::Flushed,
        ReadEvent::MaintenanceEnded,
        ReadEvent::Closed,
    ]);
    assert_eq!(events, expected);
}

/// Session control that never fails, and shows since when the service under way has lasted.
struct SteadySession {
    since: watch::Sender<Option<Instant>>,
}

#[async_trait]
impl IngestorReadHold for SteadySession {
    async fn maintain(&mut self, _until: Option<Instant>) -> Report<IngestorError> {
        struct UnderWay<'a>(&'a watch::Sender<Option<Instant>>);

        impl Drop for UnderWay<'_> {
            fn drop(&mut self) {
                self.0.send_replace(None);
            }
        }

        self.since.send_replace(Some(Instant::now()));
        let _under_way = UnderWay(&self.since);
        future::pending().await
    }
}

/// Waits until one service of the session has gone on for `lasting`.
async fn until_a_service_lasts(since: &mut watch::Receiver<Option<Instant>>, lasting: Duration) {
    loop {
        nervix_primitives::task::consume_budget().await;
        let began = *since.borrow_and_update();
        let changed = match began {
            Some(began) => {
                nervix_primitives::time::timeout_at(began + lasting, since.changed()).await
            }
            None => Ok(since.changed().await),
        };
        match changed {
            Ok(change) => change.expect("the loop keeps its session until the check ends"),
            Err(_) => return,
        }
    }
}

/// Nobody reads the relay an ingestor writes into, so its batches fill the relay and the way to it,
/// and the next one waits in the host. From then on the loop reads nothing further, and the session
/// of its transport is serviced for as long as that lasts. Once the relay is read, every row arrives
/// once and in order.
#[nervix_primitives::test]
async fn an_ingestor_whose_relay_nobody_reads_keeps_its_transport_serviced_and_reads_no_further() {
    // Far more than the relay and the way to it hold, however many rows a flush joins.
    const MESSAGES: i64 = 1_024;

    let mut fixture = UnfoldingDomain::start().await;
    let (_running, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let host = fixture
        .host(quiesce, shutdown.clone(), WAITING_INTAKE)
        .await;
    let observations = Arc::new(Mutex::new(Default::default()));
    let mut fake = empty_ingestor(observations.clone());
    let mut expected = Vec::new();
    for user_id in 0..MESSAGES {
        fake.queued().push_back(FakeMessage::new(
            u64::try_from(user_id).assured("the check numbers its messages from zero"),
            format!(r#"{{"user_id":{user_id}}}"#).into_bytes(),
        ));
        expected.push(Some(RuntimeValue::I64(user_id)));
    }
    let (since, mut serviced_since) = watch::channel(None);
    let looped = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
        DisturbedIngestor {
            fake,
            suspension: Duration::ZERO,
            hold: Some(Box::new(SteadySession { since })),
        },
        IngestorLoopHost::new(host),
        unacknowledged_policy(1),
        shutdown,
        nervix_connector::RetryBackoffSettings::default(),
    ));

    nervix_primitives::time::timeout(
        Duration::from_secs(30),
        until_a_service_lasts(&mut serviced_since, Duration::from_millis(200)),
    )
    .await
    .expect("the loop services the session while a batch waits for the relay");
    let read = observations.lock().read.len();
    assert!(
        read < expected.len(),
        "the loop read all {read} messages although nobody read the relay"
    );

    assert_eq!(fixture.delivered_user_ids(expected.len()).await, expected);
    nervix_primitives::time::timeout(Duration::from_secs(30), looped)
        .await
        .expect("the loop ends with its transport's input")
        .expect("the loop ends without a panic");
    assert_eq!(observations.lock().read.len(), expected.len());
    fixture.finish().await;
}
