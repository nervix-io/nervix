//! The broker loop's reads, which the host may interrupt but never abandons.
//!
//! Layer: test harness.
//! - **Owns.** The read-in-flight assertion the loop's ingestor doubles share, an ingestor double that
//!   gathers a batch from a channel one message at a time, a host double that records what it took
//!   in and when the loop begins and ends a read and whose steps wait while a test fills its
//!   relays, both of them recording into one ordered log with the check over that log, and the unit
//!   tests of how long a read lasts and of a read that a stop, a quiesce change or a due flush
//!   meets.
//! - **Depends on.** The production broker loop and its read, and the ingestor contract.
//! - **Must not know.** Broker drivers, the runtime ingestor host or the quiesce control.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::{BTreeSet, VecDeque};

use nervix_connector::{
    IngestMessageHeaders, IngestMetadataRow, IngestorBatchAcknowledgementServices,
    IngestorReadCancellation, IngestorReadHold, IngestorResult,
};
use nervix_primitives::sync::{Notify, blocking::Mutex, mpsc};

use super::{
    read::{BrokerRead, ReadEnd},
    transport_service::tests::NeverServiced,
    *,
};

/// Whether an ingestor double has a read in flight.
///
/// The host awaits every read to completion. A read whose future the host dropped leaves its flag
/// set, so a double asked to read again, to suspend or to close while its last read is still in
/// flight was dropped mid-read, which the ingestor contract forbids.
#[derive(Debug, Default)]
pub(super) struct ReadInFlight {
    in_flight: bool,
}

impl ReadInFlight {
    pub(super) fn start(&mut self) {
        assert!(
            !self.in_flight,
            "the host dropped an ingestor read in flight and started another"
        );
        self.in_flight = true;
    }

    pub(super) fn finish(&mut self) {
        self.in_flight = false;
    }

    /// Asserts that no read is in flight when the host performs `operation` on the ingestor.
    pub(super) fn assert_none_before(&self, operation: &str) {
        assert!(
            !self.in_flight,
            "the host had the ingestor {operation} while a read it dropped was still in flight"
        );
    }
}

/// What the gathering ingestor and the recording host did, in the order the loop drove them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ReadEvent {
    /// The loop began a read.
    Began,
    /// The ingestor took this position from its transport.
    Took(u64),
    /// The host cancelled the read the ingestor was waiting in.
    Cancelled,
    /// The host took in a batch of these positions.
    TookIn(Vec<u64>),
    /// The loop ended the read it had begun.
    Ended,
    /// The ingestor confirmed these positions on its transport.
    Acknowledged(Vec<u64>),
    /// The ingestor returned these positions unconsumed on a `RATE LIMIT … PAUSE`.
    Returned(Vec<u64>),
    /// The host flushed the positions it had taken in since its last flush.
    Flushed,
    /// The loop dropped a flush that had not handed its rows on, which loses them.
    FlushDropped,
    /// The host delivered a payload that a pause had retained.
    Replayed,
    /// The host counted payloads the ingestor dropped for their size.
    CountedOversized(NonZeroUsize),
    Suspended,
    Closed,
    /// The host's `RATE LIMIT … PAUSE` allowance had no room, so intake paused and returned.
    HeldBack,
    /// A hold of the loop for the allowance ended.
    HoldEnded,
    /// The loop began to service the session of the ingestor's transport.
    MaintenanceStarted,
    /// The loop stopped servicing the session.
    MaintenanceEnded,
}

/// The ordered log the gathering ingestor and the recording host share.
#[derive(Clone)]
pub(super) struct ReadLog {
    events: Arc<Mutex<Vec<ReadEvent>>>,
}

impl ReadLog {
    pub(super) fn new() -> Self {
        Self {
            events: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn record(&self, event: ReadEvent) {
        self.events.lock().push(event);
    }

    pub(super) fn events(&self) -> Vec<ReadEvent> {
        self.events.lock().clone()
    }
}

/// Checks what the loop guarantees about its reads: every position the ingestor took reached the
/// host's intake exactly once, and before the ingestor was suspended or closed. The read that took
/// it lasts until then and no longer: nothing else the loop does waits inside a read. Every flush
/// that began, during a read or outside one, handed its rows on.
pub(super) fn assert_every_taken_position_taken_in_first(events: &[ReadEvent]) {
    let mut taken = BTreeSet::new();
    let mut taken_in = BTreeSet::new();
    let mut reading = false;
    let mut paused_in_read = false;
    for event in events {
        match event {
            ReadEvent::Began => {
                assert!(!reading, "the loop began a read inside another: {events:?}");
                reading = true;
                paused_in_read = false;
            }
            ReadEvent::Ended => {
                assert!(
                    reading,
                    "the loop ended a read it had not begun: {events:?}"
                );
                if !paused_in_read {
                    assert_eq!(
                        taken, taken_in,
                        "a read ended before the host took in what it returned: {events:?}"
                    );
                }
                reading = false;
                paused_in_read = false;
            }
            ReadEvent::Took(position) => {
                assert!(
                    reading,
                    "the ingestor took {position} outside a read: {events:?}"
                );
                assert!(
                    taken.insert(*position),
                    "the ingestor took {position} twice"
                );
            }
            ReadEvent::TookIn(positions) => {
                for position in positions {
                    assert!(
                        taken_in.insert(*position),
                        "the host took {position} in twice: {events:?}"
                    );
                }
            }
            ReadEvent::Returned(positions) => {
                assert!(
                    !reading,
                    "the loop returned positions inside a read: {events:?}"
                );
                for position in positions {
                    assert!(
                        taken.remove(position),
                        "the ingestor returned {position} without having taken it: {events:?}"
                    );
                    assert!(
                        !taken_in.contains(position),
                        "the ingestor returned {position} after the host took it in: {events:?}"
                    );
                }
            }
            ReadEvent::Suspended | ReadEvent::Closed => {
                assert!(
                    !reading,
                    "the loop suspended or closed the ingestor inside a read: {events:?}"
                );
                assert_eq!(
                    taken, taken_in,
                    "the ingestor was suspended or closed before the host took in what it had \
                     read: {events:?}"
                );
            }
            ReadEvent::Acknowledged(_) | ReadEvent::Replayed => {
                assert!(
                    !reading,
                    "the loop settled or replayed a batch inside a read: {events:?}"
                );
            }
            ReadEvent::HeldBack => {
                assert!(
                    reading,
                    "the host paused an intake outside a read: {events:?}"
                );
                paused_in_read = true;
            }
            ReadEvent::FlushDropped => {
                panic!("the loop dropped a flush that had begun: {events:?}")
            }
            ReadEvent::Cancelled
            | ReadEvent::Flushed
            | ReadEvent::CountedOversized(_)
            | ReadEvent::HoldEnded
            | ReadEvent::MaintenanceStarted
            | ReadEvent::MaintenanceEnded => {}
        }
    }
    assert_eq!(
        taken, taken_in,
        "a position the ingestor took was lost: {events:?}"
    );
}

/// What the tests learn of the gathering ingestor as the loop drives it.
pub(super) struct IngestorSignals {
    /// A read started waiting for its transport.
    pub(super) reading: Notify,
    /// The ingestor took a message from its transport.
    pub(super) took: Notify,
    /// The ingestor suspended.
    pub(super) suspended: Notify,
}

impl IngestorSignals {
    pub(super) fn new() -> Self {
        Self {
            reading: Notify::new(),
            took: Notify::new(),
            suspended: Notify::new(),
        }
    }
}

/// One message of the gathering ingestor, whose payload is its position.
pub(super) struct GatheredMessage {
    position: u64,
    payload: Vec<u8>,
}

impl GatheredMessage {
    fn new(position: u64) -> Self {
        Self {
            position,
            payload: vec![u8::try_from(position).assured("the tests use positions below 256")],
        }
    }
}

impl IngestMessageHeaders for GatheredMessage {
    fn visit(&self, _visit: &mut dyn FnMut(&str, &str)) {}
}

impl IngestorMessage for GatheredMessage {
    type Position = u64;

    fn payload(&self) -> &[u8] {
        &self.payload
    }

    fn position(&self) -> &Self::Position {
        &self.position
    }

    fn headers(&self) -> &dyn IngestMessageHeaders {
        self
    }

    fn metadata(&self) -> IngestMetadataRow<'_> {
        IngestMetadataRow::headers(self, self)
    }
}

/// An ingestor that gathers each batch from a channel one message at a time, waiting for the next one
/// until its batch is full, and that returns what it gathered once the host cancels.
pub(super) struct GatheringIngestor {
    transport: mpsc::Receiver<u64>,
    returned: VecDeque<u64>,
    events: ReadLog,
    signals: Arc<IngestorSignals>,
    read: ReadInFlight,
    maintenance: Option<RecordingMaintenance>,
    /// Ends the first read after its first message without the host cancelling it, which the ingestor
    /// contract forbids.
    interrupts_unasked: bool,
}

impl GatheringIngestor {
    pub(super) fn new(
        transport: mpsc::Receiver<u64>,
        events: ReadLog,
        signals: Arc<IngestorSignals>,
    ) -> Self {
        Self {
            transport,
            returned: VecDeque::new(),
            events,
            signals,
            read: ReadInFlight::default(),
            maintenance: None,
            interrupts_unasked: false,
        }
    }

    /// The ingestor of a transport whose session goes on only while the loop services it. Each
    /// service notifies `started` as it begins.
    pub(super) fn with_hold_maintenance(mut self, started: Arc<Notify>) -> Self {
        self.maintenance = Some(RecordingMaintenance {
            events: self.events.clone(),
            started,
        });
        self
    }

    async fn gather(
        &mut self,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<GatheredMessage>> {
        self.signals.reading.notify_one();
        let mut gathered = Vec::with_capacity(request.max_messages.get());
        while gathered.len() < request.max_messages.get() {
            nervix_primitives::task::consume_budget().await;
            let position = if let Some(position) = self.returned.pop_front() {
                position
            } else {
                let Some(received) = cancellation.unless_cancelled(self.transport.recv()).await
                else {
                    self.events.record(ReadEvent::Cancelled);
                    return Ok(IngestorBatch::Interrupted { gathered });
                };
                let Some(position) = received else {
                    // The transport ended: what the read gathered is still the host's to take in,
                    // and the next read reports the end.
                    if gathered.is_empty() {
                        return Ok(IngestorBatch::Closed);
                    }
                    return Ok(IngestorBatch::Messages(gathered));
                };
                position
            };
            self.events.record(ReadEvent::Took(position));
            gathered.push(GatheredMessage::new(position));
            self.signals.took.notify_one();
            if self.interrupts_unasked {
                self.interrupts_unasked = false;
                return Ok(IngestorBatch::Interrupted { gathered });
            }
        }
        Ok(IngestorBatch::Messages(gathered))
    }
}

impl nervix_connector::ConnectorDeclarations for GatheringIngestor {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_models::defined_names(Self::KIND.connector());
}

#[async_trait]
impl IngestorConnector for GatheringIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Kafka(nervix_models::KafkaIngestorEntity::Topic);

    type Plan = ();

    #[expect(
        clippy::manual_async_fn,
        reason = "async_trait boxes the other lifecycle methods"
    )]
    fn open(
        _plan: Self::Plan,
        _host: &nervix_connector::IngestorHost,
        _instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        async move { panic!("the tests install their ingestor directly") }
    }

    async fn suspend(&mut self) -> IngestorResult<()> {
        self.read.assert_none_before("suspend");
        self.events.record(ReadEvent::Suspended);
        self.signals.suspended.notify_one();
        Ok(())
    }

    async fn close(&mut self) -> IngestorResult<()> {
        self.read.assert_none_before("close");
        self.events.record(ReadEvent::Closed);
        Ok(())
    }
}

#[async_trait]
impl BrokerIngestorConnector for GatheringIngestor {
    type Message = GatheredMessage;
    type Position = u64;

    fn hold_maintenance(&mut self) -> Option<&mut dyn IngestorReadHold> {
        self.maintenance
            .as_mut()
            .map(|maintenance| -> &mut dyn IngestorReadHold { maintenance })
    }

    async fn next_batch(
        &mut self,
        _host: &nervix_connector::IngestorHost,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        self.read.start();
        let batch = self.gather(request, cancellation).await;
        self.read.finish();
        batch
    }

    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.events
            .record(ReadEvent::Acknowledged(positions.to_vec()));
        Ok(())
    }

    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        panic!("the tests acknowledge every batch, yet the host rejected {positions:?}")
    }

    async fn return_positions(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.read.assert_none_before("return");
        self.events.record(ReadEvent::Returned(positions.to_vec()));
        for &position in positions.iter().rev() {
            self.returned.push_front(position);
        }
        Ok(())
    }
}

/// Session control that records when the loop begins and stops servicing the session, and never
/// fails.
struct RecordingMaintenance {
    events: ReadLog,
    started: Arc<Notify>,
}

#[async_trait]
impl IngestorReadHold for RecordingMaintenance {
    async fn maintain(&mut self, _until: Option<Instant>) -> Report<IngestorError> {
        struct InFlight<'a>(&'a ReadLog);

        impl Drop for InFlight<'_> {
            fn drop(&mut self) {
                self.0.record(ReadEvent::MaintenanceEnded);
            }
        }

        self.events.record(ReadEvent::MaintenanceStarted);
        let _in_flight = InFlight(&self.events);
        self.started.notify_one();
        std::future::pending().await
    }
}

/// The rows a flush of the recording host hands on. Dropped before it did, it records their loss.
struct RowsOfAFlush<'a> {
    events: &'a ReadLog,
    handed_on: bool,
}

impl<'a> RowsOfAFlush<'a> {
    fn new(events: &'a ReadLog) -> Self {
        Self {
            events,
            handed_on: false,
        }
    }

    fn hand_on(mut self) {
        self.handed_on = true;
        self.events.record(ReadEvent::Flushed);
    }
}

impl Drop for RowsOfAFlush<'_> {
    fn drop(&mut self) {
        if !self.handed_on {
            self.events.record(ReadEvent::FlushDropped);
        }
    }
}

/// What a test changes of the recording host while the loop runs.
pub(super) struct HostControl {
    suspended: Mutex<bool>,
    quiesce_changed: Notify,
    /// Whether the relays behind the host have room. While they have none, a step of the host that
    /// hands rows on waits.
    relays_have_room: watch::Sender<bool>,
    /// Whether the host has a payload that a pause retained, and delivers it once the loop asks.
    retained: Mutex<bool>,
    /// The host flushed what it had taken in.
    pub(super) flushed: Notify,
    /// The host took in a batch of messages.
    pub(super) took_in: Notify,
}

impl HostControl {
    pub(super) fn new() -> Self {
        Self {
            suspended: Mutex::new(false),
            quiesce_changed: Notify::new(),
            relays_have_room: watch::Sender::new(true),
            retained: Mutex::new(false),
            flushed: Notify::new(),
            took_in: Notify::new(),
        }
    }

    /// Takes the room of the relays behind the host, as a reader does that falls behind, so what
    /// the host hands on from now on waits.
    pub(super) fn fill_relays(&self) {
        self.relays_have_room.send_replace(false);
    }

    /// Gives the relays behind the host room again.
    pub(super) fn empty_relays(&self) {
        self.relays_have_room.send_replace(true);
    }

    async fn until_relays_have_room(&self) {
        self.relays_have_room
            .subscribe()
            .wait_for(|room| *room)
            .await
            .assured("the control keeps the sender its receivers follow");
    }

    /// Leaves the host one payload a pause retained, and tells the loop that the pause ended.
    pub(super) fn end_a_pause_that_retained_one_payload(&self) {
        *self.retained.lock() = true;
        self.quiesce_changed.notify_one();
    }

    /// Suspends intake, as a quiesce engagement that stops reading does, and tells the loop.
    pub(super) fn suspend_intake(&self) {
        *self.suspended.lock() = true;
        self.quiesce_changed.notify_one();
    }

    /// Ends the suspension of intake, as the end of the pause does, and tells the loop.
    pub(super) fn resume_intake(&self) {
        *self.suspended.lock() = false;
        self.quiesce_changed.notify_one();
    }

    /// Tells the loop its quiesce state changed in a way that leaves it reading, as a `BUFFER`
    /// engagement or a release does.
    pub(super) fn change_quiesce(&self) {
        self.quiesce_changed.notify_one();
    }
}

/// A `RATE LIMIT` allowance whose room the test decides: spent until the test returns it.
pub(super) struct ScriptedAllowance {
    spent: Mutex<bool>,
    /// How long after each ask the spent allowance names for its return.
    hold: Duration,
    /// The intake hit the spent allowance and returned the batch to wait.
    pub(super) held_back: Notify,
}

impl ScriptedAllowance {
    /// A spent allowance that names the instant `hold` after each ask as its return.
    pub(super) fn spent(hold: Duration) -> Self {
        Self {
            spent: Mutex::new(true),
            hold,
            held_back: Notify::new(),
        }
    }

    /// Takes the allowance's room, which the loop finds when it next asks for its budget.
    pub(super) fn spend(&self) {
        *self.spent.lock() = true;
    }

    /// Gives the allowance room again. The hold ends when its deadline passes, which the test's
    /// clock decides.
    pub(super) fn return_room(&self) {
        *self.spent.lock() = false;
    }

    fn pause_until(&self, events: &ReadLog) -> Option<Instant> {
        if !*self.spent.lock() {
            return None;
        }
        events.record(ReadEvent::HeldBack);
        self.held_back.notify_one();
        let until = Instant::now()
            .checked_add(self.hold)
            .assured("the tests hold for at most an hour, far within the clock's range");
        Some(until)
    }
}

struct ImmediateAck;

#[async_trait]
impl IngestorBatchAcknowledgementServices for ImmediateAck {
    async fn wait(&mut self, _timeout: Duration) -> IngestorAcknowledgementOutcome {
        IngestorAcknowledgementOutcome::Acknowledged
    }
}

/// A host that records each batch it takes in, whose graph acknowledges every batch at once, and
/// whose ingest group falls due for a flush `flush_every` after it took a batch in.
pub(super) struct RecordingHost {
    events: ReadLog,
    control: Arc<HostControl>,
    flush_every: Option<Duration>,
    flush_due: Option<Instant>,
    reported_errors: Arc<Mutex<Vec<String>>>,
    allowance: Option<Arc<ScriptedAllowance>>,
    /// The handle the loop hands its connector, with the end of the instance it serves, for a
    /// check of what a connector does through its handle. Absent where a test's connector takes
    /// nothing from its node.
    connector: Option<crate::runtime::ingestors::connector_host::IngestorConnectorHost>,
}

impl RecordingHost {
    pub(super) fn new(events: ReadLog, control: Arc<HostControl>) -> Self {
        Self {
            events,
            control,
            flush_every: None,
            flush_due: None,
            reported_errors: Arc::new(Mutex::new(Vec::new())),
            allowance: None,
            connector: None,
        }
    }

    /// The host of a connector that is driven with `connector`'s handle and whose instance ends
    /// when this host is dropped, as the runtime's host ends it.
    #[cfg(feature = "shuttle")]
    pub(super) fn driving(
        mut self,
        connector: crate::runtime::ingestors::connector_host::IngestorConnectorHost,
    ) -> Self {
        self.connector = Some(connector);
        self
    }

    /// The host whose open group falls due for a flush `flush_every` after it took a batch in.
    pub(super) fn flushing_every(mut self, flush_every: Duration) -> Self {
        self.flush_every = Some(flush_every);
        self
    }

    /// The host of an ingestor whose `RATE LIMIT` allowance `allowance` decides whether an intake
    /// pauses and returns.
    pub(super) fn with_allowance(mut self, allowance: Arc<ScriptedAllowance>) -> Self {
        self.allowance = Some(allowance);
        self
    }

    async fn take_in(&mut self, messages: &[IngestorIntakeMessage<'_>]) {
        let mut positions = Vec::with_capacity(messages.len());
        for message in messages {
            let position = message
                .payload
                .first()
                .assured("each test payload is its one-byte position");
            positions.push(u64::from(*position));
        }
        self.control.until_relays_have_room().await;
        self.events.record(ReadEvent::TookIn(positions));
        self.control.took_in.notify_one();
        let Some(flush_every) = self.flush_every else {
            return;
        };
        let due = Instant::now()
            .checked_add(flush_every)
            .assured("the tests flush within a second of the paused clock's start");
        self.flush_due = Some(due);
    }
}

#[async_trait]
impl IngestorLoopServices for RecordingHost {
    fn connector_host(&self) -> nervix_connector::IngestorHost {
        match &self.connector {
            Some(connector) => connector.handle().clone(),
            None => nervix_connector_fake::FakeIngestorHost::default().host(),
        }
    }

    fn transport_reports(&self) -> Box<dyn IngestorTransportReports> {
        Box::new(NeverServiced)
    }

    fn record_read(&self, _outcome: nervix_connector::IngestorReadOutcome) {}
    fn record_read_payloads(&self, _payloads: usize, _bytes: u64) {}

    async fn intake_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<()> {
        self.take_in(&messages).await;
        Ok(())
    }

    async fn intake_unacknowledged_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<IngestorRateLimitSplit> {
        if let Some(until) = self
            .allowance
            .as_ref()
            .and_then(|allowance| allowance.pause_until(&self.events))
        {
            return Ok(IngestorRateLimitSplit {
                consumed: 0,
                pause_until: Some(until),
            });
        }
        let consumed = messages.len();
        self.take_in(&messages).await;
        Ok(IngestorRateLimitSplit {
            consumed,
            pause_until: None,
        })
    }

    async fn intake_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
        self.take_in(&messages).await;
        Ok(IngestorBatchAcknowledgement::new(ImmediateAck))
    }

    async fn intake_acknowledged_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<SplitAcknowledgedIntake> {
        if let Some(until) = self
            .allowance
            .as_ref()
            .and_then(|allowance| allowance.pause_until(&self.events))
        {
            return Ok(SplitAcknowledgedIntake {
                split: IngestorRateLimitSplit {
                    consumed: 0,
                    pause_until: Some(until),
                },
                acknowledgement: None,
            });
        }
        let consumed = messages.len();
        self.take_in(&messages).await;
        Ok(SplitAcknowledgedIntake {
            split: IngestorRateLimitSplit {
                consumed,
                pause_until: None,
            },
            acknowledgement: Some(IngestorBatchAcknowledgement::new(ImmediateAck)),
        })
    }

    async fn flush(&mut self) -> IngestorIntakeResult<()> {
        if self.flush_due.take().is_some() {
            let rows = RowsOfAFlush::new(&self.events);
            self.control.until_relays_have_room().await;
            rows.hand_on();
            self.control.flushed.notify_one();
        }
        Ok(())
    }

    async fn replay_buffered(&mut self) -> IngestorIntakeResult<bool> {
        let retained = std::mem::take(&mut *self.control.retained.lock());
        if retained {
            self.control.until_relays_have_room().await;
            self.events.record(ReadEvent::Replayed);
        }
        Ok(retained)
    }

    fn next_flush(&self) -> Option<Instant> {
        self.flush_due
    }

    fn should_suspend_intake(&self) -> bool {
        *self.control.suspended.lock()
    }

    fn begin_read(&mut self) -> bool {
        if self.should_suspend_intake() {
            return false;
        }
        self.events.record(ReadEvent::Began);
        true
    }

    fn end_read(&mut self) {
        self.events.record(ReadEvent::Ended);
    }

    async fn wait_for_quiesce_change(&mut self) {
        self.control.quiesce_changed.notified().await;
    }

    async fn wait_until_not_suspended(&mut self) {
        // The tests never release a suspension: a suspended loop waits here until it stops.
        std::future::pending::<()>().await;
    }

    async fn wait_until_active(&mut self) -> bool {
        true
    }

    fn mark_ready(&self) {}
    fn mark_unready(&self) {}
    fn record_transport_failure(&self, error: &Report<IngestorError>, _retry_after: Duration) {
        let reason = ingestor_failure_reason(error);
        panic!("a gathering read recorded an unexpected transient error: {reason}");
    }
    fn clear_transient_error(&self) {}
    fn report_error(&self, message: String) {
        self.reported_errors.lock().push(message);
    }
    fn record_acknowledgement(&self, outcome: &IngestorAcknowledgementOutcome) {
        if let IngestorAcknowledgementOutcome::Failed { .. }
        | IngestorAcknowledgementOutcome::TimedOut { .. } = outcome
        {
            panic!("a test graph that acknowledges every batch failed one: {outcome:?}");
        }
    }
    fn record_transport_settlement(
        &self,
        _operation: IngestorSettlementOperation,
        _outcome: IngestorSettlementOutcome,
        _elapsed: Duration,
    ) {
    }
    fn record_resume(&self, _outcome: IngestorResumeOutcome) {}
    fn record_suspend(&self, _cause: IngestorSuspendCause) {}
    fn record_transport_redeliveries(&self, positions: usize) {
        panic!("a replayable test ingestor discarded {positions} positions after a reconnect");
    }
    fn record_oversized_payloads(&self, payloads: NonZeroUsize) {
        self.events.record(ReadEvent::CountedOversized(payloads));
    }
    fn record_unconfirmed_stop(&self, positions: usize) {
        panic!("a test graph that acknowledges at once left {positions} positions unconfirmed");
    }
    fn record_rate_limit_hold_ended(&self, _held: Duration) {
        self.events.record(ReadEvent::HoldEnded);
    }
}

/// A policy that gathers up to `max_in_flight` messages in one batch.
pub(super) fn gathering_policy(max_in_flight: usize) -> BrokerIngestorPolicy {
    let acknowledgement = IngestorAckPolicy::Parallel {
        max_in_flight: NonZeroUsize::new(max_in_flight)
            .assured("the tests gather at least one message"),
        batch_timeout: Duration::from_secs(60),
        timeout: Duration::from_secs(60),
        retry: crate::runtime::reconnect_backoff::reconnect_policy(
            nervix_models::DataPlaneSettings::default(),
        ),
    };
    BrokerIngestorPolicy::new(
        acknowledgement,
        PositionClass::Replayable,
        nervix_models::DataPlaneSettings::default(),
    )
}

/// A policy that reads up to `window` messages at once, which nothing acknowledges.
pub(super) fn unacknowledged_policy(window: usize) -> BrokerIngestorPolicy {
    BrokerIngestorPolicy {
        unacknowledged_poll_batch: NonZeroUsize::new(window)
            .assured("the tests read at least one message"),
        acknowledgement: IngestorAckPolicy::None,
        retry: crate::runtime::reconnect_backoff::reconnect_policy(
            nervix_models::DataPlaneSettings::default(),
        ),
        position_class: PositionClass::None,
        supports_rate_limit_return: false,
    }
}

/// An ingestor the tests feed and the host it reads for, before the loop takes them.
pub(super) struct Fixture {
    pub(super) connector: GatheringIngestor,
    pub(super) host: RecordingHost,
    pub(super) observers: Observers,
}

/// What a test keeps of its fixture once the loop runs the ingestor and the host.
pub(super) struct Observers {
    transport: mpsc::Sender<u64>,
    events: ReadLog,
    pub(super) signals: Arc<IngestorSignals>,
    pub(super) control: Arc<HostControl>,
    reported_errors: Arc<Mutex<Vec<String>>>,
}

impl Fixture {
    pub(super) fn new() -> Self {
        let (transport, receiver) = mpsc::channel(4);
        let events = ReadLog::new();
        let signals = Arc::new(IngestorSignals::new());
        let control = Arc::new(HostControl::new());
        let host = RecordingHost::new(events.clone(), control.clone());
        let observers = Observers {
            transport,
            events: events.clone(),
            signals: signals.clone(),
            control,
            reported_errors: host.reported_errors.clone(),
        };
        Self {
            connector: GatheringIngestor::new(receiver, events, signals),
            host,
            observers,
        }
    }
}

impl Observers {
    pub(super) async fn send(&self, position: u64) {
        self.transport
            .send(position)
            .await
            .assured("the ingestor keeps its transport until the test ends");
    }

    pub(super) fn events(&self) -> Vec<ReadEvent> {
        self.events.events()
    }
}

/// How long a test waits for the loop to reach a step that a working loop reaches at once. Only a
/// broken loop reaches the bound, which fails the test instead of leaving it waiting.
const STEP_BOUND: Duration = Duration::from_secs(30);

/// Waits for `step`, which a working loop reaches at once.
pub(super) async fn reach(step: impl Future<Output = ()>, what: &'static str) {
    let Ok(()) = nervix_primitives::time::timeout(STEP_BOUND, step).await else {
        panic!("{what} did not happen within {STEP_BOUND:?}");
    };
}

/// A broker loop a test started, and the sender of its stop.
pub(super) struct RunningLoop {
    pub(super) shutdown: watch::Sender<bool>,
    task: nervix_primitives::task::JoinHandle<()>,
}

impl RunningLoop {
    pub(super) fn start(
        connector: impl BrokerIngestorConnector,
        host: RecordingHost,
        policy: BrokerIngestorPolicy,
    ) -> Self {
        let (shutdown, shutdown_rx) = watch::channel(false);
        let task = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
            connector,
            IngestorLoopHost::new(host),
            policy,
            shutdown_rx,
            nervix_connector::RetryBackoffSettings::default(),
        ));
        Self { shutdown, task }
    }

    /// Stops the loop and waits for it to end.
    pub(super) async fn stop(self) {
        self.shutdown.send_replace(true);
        nervix_primitives::time::timeout(STEP_BOUND, self.task)
            .await
            .assured("the loop ends at once after its stop")
            .assured("the loop ends without a task panic");
    }
}

#[nervix_primitives::test]
async fn a_stop_during_a_read_takes_in_what_the_ingestor_gathered_before_closing_it() {
    let Fixture {
        connector,
        host,
        observers,
    } = Fixture::new();
    let running = RunningLoop::start(connector, host, gathering_policy(3));
    observers.send(1).await;
    reach(
        observers.signals.took.notified(),
        "the ingestor takes the message",
    )
    .await;
    observers.send(2).await;
    reach(
        observers.signals.took.notified(),
        "the ingestor takes the message",
    )
    .await;

    running.stop().await;

    let events = observers.events();
    assert_eq!(
        events,
        [
            ReadEvent::Began,
            ReadEvent::Took(1),
            ReadEvent::Took(2),
            ReadEvent::Cancelled,
            ReadEvent::TookIn(vec![1, 2]),
            ReadEvent::Ended,
            ReadEvent::Acknowledged(vec![1, 2]),
            ReadEvent::Closed,
        ]
    );
    assert_every_taken_position_taken_in_first(&events);
    assert!(observers.reported_errors.lock().is_empty());
}

/// The gathering ingestor of a transport that settles each message on its own, as a RabbitMQ queue
/// does.
pub(super) struct SeparatelySettled(pub(super) GatheringIngestor);

impl nervix_connector::ConnectorDeclarations for SeparatelySettled {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_models::defined_names(Self::KIND.connector());
}

#[async_trait]
impl IngestorConnector for SeparatelySettled {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::RabbitMq(nervix_models::RabbitMqIngestorEntity::Queue);

    type Plan = ();

    #[expect(
        clippy::manual_async_fn,
        reason = "async_trait boxes the other lifecycle methods"
    )]
    fn open(
        _plan: Self::Plan,
        _host: &nervix_connector::IngestorHost,
        _instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        async move { panic!("the tests install their ingestor directly") }
    }

    async fn suspend(&mut self) -> IngestorResult<()> {
        self.0.suspend().await
    }

    async fn close(&mut self) -> IngestorResult<()> {
        self.0.close().await
    }
}

#[async_trait]
impl BrokerIngestorConnector for SeparatelySettled {
    type Message = GatheredMessage;
    type Position = u64;

    const SETTLEMENT: nervix_connector::IngestorSettlement =
        nervix_connector::IngestorSettlement::Individual;

    fn hold_maintenance(&mut self) -> Option<&mut dyn IngestorReadHold> {
        self.0.hold_maintenance()
    }

    async fn next_batch(
        &mut self,
        host: &nervix_connector::IngestorHost,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        self.0.next_batch(host, request, cancellation).await
    }

    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.0.acknowledge(positions).await
    }

    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.0.reject(positions).await
    }
}

/// The host takes in messages that settle on their own one after another. The read that returned
/// them lasts until the last of them was taken in, and no longer: no message settles inside it.
#[nervix_primitives::test]
async fn a_read_of_separately_settled_messages_ends_once_the_host_took_the_last_one_in() {
    let Fixture {
        connector,
        host,
        observers,
    } = Fixture::new();
    let running = RunningLoop::start(SeparatelySettled(connector), host, gathering_policy(2));
    for position in [1, 2] {
        observers.send(position).await;
        reach(
            observers.signals.took.notified(),
            "the ingestor takes the message",
        )
        .await;
    }

    running.stop().await;

    let events = observers.events();
    assert_eq!(
        events[..6],
        [
            ReadEvent::Began,
            ReadEvent::Took(1),
            ReadEvent::Took(2),
            ReadEvent::TookIn(vec![1]),
            ReadEvent::TookIn(vec![2]),
            ReadEvent::Ended,
        ],
        "{events:?}"
    );
    for position in [1, 2] {
        assert!(
            events.contains(&ReadEvent::Acknowledged(vec![position])),
            "message {position} settled on its own: {events:?}"
        );
    }
    assert_every_taken_position_taken_in_first(&events);
}

#[nervix_primitives::test]
async fn a_spent_allowance_returns_and_holds_through_a_quiesce_change_until_the_ingestor_stops() {
    let Fixture {
        connector,
        host,
        observers,
    } = Fixture::new();
    // Far beyond the test: only a quiesce change or the stop can end the hold.
    let allowance = Arc::new(ScriptedAllowance::spent(Duration::from_secs(3600)));
    let running = RunningLoop::start(
        connector,
        host.with_allowance(allowance.clone()),
        gathering_policy(1).with_rate_limit_return(true),
    );
    observers.send(1).await;
    reach(
        allowance.held_back.notified(),
        "the loop returns the message and holds",
    )
    .await;
    observers.control.change_quiesce();
    reach(
        allowance.held_back.notified(),
        "the loop reads the returned message again after the quiesce change and holds again",
    )
    .await;
    running.stop().await;

    let events = observers.events();
    assert_eq!(
        events,
        [
            ReadEvent::Began,
            ReadEvent::Took(1),
            ReadEvent::HeldBack,
            ReadEvent::Ended,
            ReadEvent::Returned(vec![1]),
            ReadEvent::HoldEnded,
            ReadEvent::Began,
            ReadEvent::Took(1),
            ReadEvent::HeldBack,
            ReadEvent::Ended,
            ReadEvent::Returned(vec![1]),
            ReadEvent::HoldEnded,
            ReadEvent::Closed,
        ],
        "a spent allowance returns the message unconsumed and waits, and the quiesce change and \
         the stop each end a hold"
    );
    assert_every_taken_position_taken_in_first(&events);
    assert!(observers.reported_errors.lock().is_empty());
}

#[nervix_primitives::test]
async fn a_returned_allowance_ends_the_hold_at_its_deadline_and_the_loop_reads() {
    let Fixture {
        connector,
        host,
        observers,
    } = Fixture::new();
    let allowance = Arc::new(ScriptedAllowance::spent(Duration::from_millis(20)));
    let running = RunningLoop::start(
        connector,
        host.with_allowance(allowance.clone()),
        gathering_policy(1).with_rate_limit_return(true),
    );
    observers.send(1).await;
    reach(
        allowance.held_back.notified(),
        "the loop returns the message and holds",
    )
    .await;
    allowance.return_room();
    reach(
        observers.control.took_in.notified(),
        "the loop takes the returned message in once the hold's deadline passed and the allowance \
         has room",
    )
    .await;
    running.stop().await;

    let events = observers.events();
    let took_in = events
        .iter()
        .position(|event| *event == ReadEvent::TookIn(vec![1]))
        .assured("the loop took the message in once the allowance had room");
    assert!(
        events[..took_in].contains(&ReadEvent::HeldBack)
            && events[..took_in].contains(&ReadEvent::Returned(vec![1]))
            && events[..took_in].contains(&ReadEvent::HoldEnded),
        "the message was returned and held before the allowance reopened: {events:?}"
    );
    assert_every_taken_position_taken_in_first(&events);
}

#[nervix_primitives::test]
async fn a_quiesce_change_during_a_read_takes_in_what_the_ingestor_gathered_before_suspending_it() {
    let Fixture {
        connector,
        host,
        observers,
    } = Fixture::new();
    let running = RunningLoop::start(connector, host, gathering_policy(3));
    observers.send(1).await;
    reach(
        observers.signals.took.notified(),
        "the ingestor takes the message",
    )
    .await;

    observers.control.suspend_intake();
    reach(
        observers.signals.suspended.notified(),
        "the loop suspends the ingestor",
    )
    .await;
    running.stop().await;

    let events = observers.events();
    assert_eq!(
        events,
        [
            ReadEvent::Began,
            ReadEvent::Took(1),
            ReadEvent::Cancelled,
            ReadEvent::TookIn(vec![1]),
            ReadEvent::Ended,
            ReadEvent::Acknowledged(vec![1]),
            ReadEvent::Suspended,
            ReadEvent::Closed,
        ]
    );
    assert_every_taken_position_taken_in_first(&events);
    assert!(observers.reported_errors.lock().is_empty());
}

#[nervix_primitives::test]
async fn a_read_cancelled_before_it_took_anything_takes_nothing_in() {
    let Fixture {
        connector,
        host,
        observers,
    } = Fixture::new();
    let running = RunningLoop::start(connector, host, gathering_policy(3));
    reach(observers.signals.reading.notified(), "the loop reads").await;

    running.stop().await;

    assert_eq!(
        observers.events(),
        [
            ReadEvent::Began,
            ReadEvent::Cancelled,
            ReadEvent::Ended,
            ReadEvent::Closed,
        ],
        "an interrupted read that gathered nothing ends the loop without a batch"
    );
    assert!(
        observers.reported_errors.lock().is_empty(),
        "a cancelled read with nothing gathered is not an empty batch"
    );
}

#[nervix_primitives::test]
async fn a_stop_signal_that_changes_without_stopping_restarts_the_read() {
    let Fixture {
        connector,
        host,
        observers,
    } = Fixture::new();
    let running = RunningLoop::start(connector, host, gathering_policy(3));
    reach(observers.signals.reading.notified(), "the loop reads").await;

    running.shutdown.send_replace(false);
    // The loop reads again once the change ended the first read.
    reach(observers.signals.reading.notified(), "the loop reads").await;
    running.stop().await;

    assert_eq!(
        observers.events(),
        [
            ReadEvent::Began,
            ReadEvent::Cancelled,
            ReadEvent::Ended,
            ReadEvent::Began,
            ReadEvent::Cancelled,
            ReadEvent::Ended,
            ReadEvent::Closed,
        ],
        "the change ended the first read, and the stop the second"
    );
    assert!(observers.reported_errors.lock().is_empty());
}

/// A flush that hands its rows on at once needs nothing from the ingestor, so the read goes on, also
/// that of a transport whose session goes on only while the loop drives it.
#[nervix_primitives::test(start_paused = true)]
async fn a_flush_due_while_a_read_waits_happens_without_cancelling_the_read() {
    for has_session in [false, true] {
        let Fixture {
            mut connector,
            host,
            observers,
        } = Fixture::new();
        if has_session {
            connector = connector.with_hold_maintenance(Arc::new(Notify::new()));
        }
        let running = RunningLoop::start(
            connector,
            host.flushing_every(Duration::from_millis(250)),
            unacknowledged_policy(1),
        );
        observers.send(1).await;
        reach(
            observers.signals.took.notified(),
            "the ingestor takes the message",
        )
        .await;
        // The read after the first batch waits on an empty transport, so the paused clock reaches
        // the flush that batch made due while the read is still waiting.
        reach(
            observers.control.flushed.notified(),
            "the loop flushes while the read waits",
        )
        .await;
        observers.send(2).await;
        reach(
            observers.signals.took.notified(),
            "the ingestor takes the message",
        )
        .await;

        running.stop().await;

        let events = observers.events();
        assert_eq!(
            events,
            [
                ReadEvent::Began,
                ReadEvent::Took(1),
                ReadEvent::TookIn(vec![1]),
                ReadEvent::Ended,
                ReadEvent::Acknowledged(vec![1]),
                ReadEvent::Began,
                ReadEvent::Flushed,
                ReadEvent::Took(2),
                ReadEvent::TookIn(vec![2]),
                ReadEvent::Ended,
                ReadEvent::Acknowledged(vec![2]),
                ReadEvent::Began,
                ReadEvent::Cancelled,
                ReadEvent::Ended,
                ReadEvent::Flushed,
                ReadEvent::Closed,
            ],
            "the read that waited through the flush delivered its message without a cancellation"
        );
        assert_every_taken_position_taken_in_first(&events);
    }
}

/// While a flush waits for a relay, the loop can service the session of its transport only outside
/// a read, so the read gives way. What it had gathered is taken in once the flush is done, behind
/// the rows the flush hands on, and the loop reads again.
#[nervix_primitives::test(start_paused = true)]
async fn a_read_gives_way_to_a_flush_that_waits_when_its_transport_has_a_session() {
    let Fixture {
        connector,
        host,
        observers,
    } = Fixture::new();
    let serviced = Arc::new(Notify::new());
    let running = RunningLoop::start(
        connector.with_hold_maintenance(serviced.clone()),
        host.flushing_every(Duration::from_millis(250)),
        unacknowledged_policy(2),
    );
    reach(observers.signals.reading.notified(), "the loop reads").await;
    observers.send(1).await;
    observers.send(2).await;
    reach(observers.signals.reading.notified(), "the loop reads again").await;
    observers.control.fill_relays();
    // The second read gathers this message and waits for another one, so the paused clock reaches
    // the flush the first batch made due.
    observers.send(3).await;
    reach(
        serviced.notified(),
        "the loop services the session while the flush waits",
    )
    .await;

    let mut expected = vec![
        ReadEvent::Began,
        ReadEvent::Took(1),
        ReadEvent::Took(2),
        ReadEvent::TookIn(vec![1, 2]),
        ReadEvent::Ended,
        ReadEvent::Acknowledged(vec![1, 2]),
        ReadEvent::Began,
        ReadEvent::Took(3),
        ReadEvent::Cancelled,
        ReadEvent::MaintenanceStarted,
    ];
    assert_eq!(
        observers.events(),
        expected,
        "the read ended, and what it gathered waits behind the flush"
    );

    observers.control.empty_relays();
    reach(observers.signals.reading.notified(), "the loop reads again").await;
    running.stop().await;

    expected.extend([
        ReadEvent::Flushed,
        ReadEvent::MaintenanceEnded,
        ReadEvent::TookIn(vec![3]),
        ReadEvent::Ended,
        ReadEvent::Acknowledged(vec![3]),
        ReadEvent::Began,
        ReadEvent::Cancelled,
        ReadEvent::Ended,
        ReadEvent::Flushed,
        ReadEvent::Closed,
    ]);
    let events = observers.events();
    assert_eq!(events, expected);
    assert_every_taken_position_taken_in_first(&events);
    assert!(
        observers.reported_errors.lock().is_empty(),
        "the host asked for the interruption"
    );
}

/// A transport without a session needs nothing from the loop, so its read stays in flight while a
/// flush waits, however long that lasts.
#[nervix_primitives::test(start_paused = true)]
async fn a_read_stays_in_flight_through_a_flush_that_waits_when_its_transport_has_no_session() {
    let Fixture {
        connector,
        host,
        observers,
    } = Fixture::new();
    let running = RunningLoop::start(
        connector,
        host.flushing_every(Duration::from_millis(250)),
        unacknowledged_policy(1),
    );
    reach(observers.signals.reading.notified(), "the loop reads").await;
    observers.send(1).await;
    reach(observers.signals.reading.notified(), "the loop reads again").await;
    observers.control.fill_relays();
    // Only the flush is left to wait for: the paused clock passes the instant it falls due.
    nervix_primitives::time::sleep(Duration::from_secs(60)).await;
    let mut expected = vec![
        ReadEvent::Began,
        ReadEvent::Took(1),
        ReadEvent::TookIn(vec![1]),
        ReadEvent::Ended,
        ReadEvent::Acknowledged(vec![1]),
        ReadEvent::Began,
    ];
    assert_eq!(observers.events(), expected);

    observers.control.empty_relays();
    reach(
        observers.control.flushed.notified(),
        "the waiting flush hands its rows on",
    )
    .await;
    observers.send(2).await;
    reach(observers.signals.reading.notified(), "the loop reads again").await;
    running.stop().await;

    expected.extend([
        ReadEvent::Flushed,
        ReadEvent::Took(2),
        ReadEvent::TookIn(vec![2]),
        ReadEvent::Ended,
        ReadEvent::Acknowledged(vec![2]),
        ReadEvent::Began,
        ReadEvent::Cancelled,
        ReadEvent::Ended,
        ReadEvent::Flushed,
        ReadEvent::Closed,
    ]);
    let events = observers.events();
    assert_eq!(events, expected);
    assert_every_taken_position_taken_in_first(&events);
}

#[nervix_primitives::test]
async fn an_interruption_the_host_did_not_ask_for_is_reported_and_its_messages_taken_in() {
    let Fixture {
        mut connector,
        host,
        observers,
    } = Fixture::new();
    connector.interrupts_unasked = true;
    let running = RunningLoop::start(connector, host, gathering_policy(3));
    reach(observers.signals.reading.notified(), "the loop reads").await;
    observers.send(1).await;
    reach(
        observers.signals.took.notified(),
        "the ingestor takes the message",
    )
    .await;
    // The loop reads again once it took the interrupted batch in.
    reach(observers.signals.reading.notified(), "the loop reads").await;

    running.stop().await;

    let events = observers.events();
    assert_eq!(
        events,
        [
            ReadEvent::Began,
            ReadEvent::Took(1),
            ReadEvent::TookIn(vec![1]),
            ReadEvent::Ended,
            ReadEvent::Acknowledged(vec![1]),
            ReadEvent::Began,
            ReadEvent::Cancelled,
            ReadEvent::Ended,
            ReadEvent::Closed,
        ]
    );
    assert_every_taken_position_taken_in_first(&events);
    assert_eq!(
        *observers.reported_errors.lock(),
        ["ingestor interrupted a read the host did not cancel"]
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn only_a_change_that_ended_a_read_ends_its_retry_delay_too() {
    let Fixture { host, .. } = Fixture::new();
    let mut host = IngestorLoopHost::new(host);
    let (_shutdown, mut shutdown_rx) = watch::channel(false);
    let delay = Duration::from_secs(3600);

    let started = Instant::now();
    assert!(
        !ReadEnd::Stopping
            .wait_for_retry(
                HeldTransport::Unattended,
                &mut host,
                &mut shutdown_rx,
                delay
            )
            .await,
        "a read cancelled by a stop ends the loop"
    );
    assert!(
        ReadEnd::Restarting
            .wait_for_retry(
                HeldTransport::Unattended,
                &mut host,
                &mut shutdown_rx,
                delay
            )
            .await,
        "a read cancelled by a quiesce change starts the next turn"
    );
    assert_eq!(
        Instant::now(),
        started,
        "the change that cancelled a read also ended its retry wait"
    );

    for end in [ReadEnd::Returned, ReadEnd::GaveWay] {
        let started = Instant::now();
        assert!(
            end.wait_for_retry(
                HeldTransport::Unattended,
                &mut host,
                &mut shutdown_rx,
                delay
            )
            .await
        );
        assert!(
            started.elapsed() >= delay,
            "nothing changed for the loop when the read ended as {end:?}, so its failure waits \
             out the retry delay"
        );
    }
}

/// Whatever else ends the wait at the same moment, the loop makes no further attempt once it is
/// told to stop.
#[nervix_primitives::test(start_paused = true)]
async fn a_loop_told_to_stop_makes_no_attempt_after_a_failed_one() {
    let Fixture { host, .. } = Fixture::new();
    let mut host = IngestorLoopHost::new(host);
    let (shutdown, unobserved) = watch::channel(false);
    shutdown.send_replace(true);

    for end in [ReadEnd::Returned, ReadEnd::Stopping, ReadEnd::Restarting] {
        // Repeated, because a wait that picked among what ended it would pick the stop at times.
        for _ in 0..64 {
            let mut shutdown = unobserved.clone();
            assert!(
                !end.wait_for_retry(
                    HeldTransport::Unattended,
                    &mut host,
                    &mut shutdown,
                    Duration::ZERO,
                )
                .await,
                "after a read that ended as {end:?}"
            );
        }
    }
}

#[nervix_primitives::test]
async fn payloads_an_ingestor_dropped_for_their_size_are_counted_and_nothing_is_taken_in() {
    let Fixture {
        host, observers, ..
    } = Fixture::new();
    let mut host = IngestorLoopHost::new(host);
    let payloads = NonZeroUsize::new(3).assured("three is nonzero");
    let read = BrokerRead::<GatheredMessage> {
        batch: Ok(IngestorBatch::Oversized { payloads }),
        end: ReadEnd::Returned,
    };

    let ReadOutcome::TakeIn(messages) = read.into_outcome(&mut host) else {
        panic!("an ingestor that dropped oversized payloads leaves the loop reading");
    };

    assert!(messages.is_empty(), "a dropped payload is never taken in");
    assert_eq!(
        observers.events(),
        vec![ReadEvent::CountedOversized(payloads), ReadEvent::Ended],
        "a read that leaves nothing to take in ends as soon as its payloads were counted"
    );
    assert_eq!(
        observers.reported_errors.lock().clone(),
        Vec::<String>::new(),
        "a dropped oversized payload is no ingestor error"
    );
}

impl nervix_connector::IngestMessageMetadata for GatheredMessage {
    fn payload_bytes(&self) -> usize {
        nervix_connector::IngestorMessage::payload(self).len()
    }
    fn visit_metadata(&self, _values: &mut dyn nervix_connector::IngestMetadataValues) {}
}
