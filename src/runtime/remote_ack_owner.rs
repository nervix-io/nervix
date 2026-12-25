//! Delivery-scoped owners and bounded numeric routing for volatile remote correlations.
//!
//! Layer: data plane.
//! - **Owns.** Exact generation identity, what each position holds, ACK progress and retirement.
//! - **Depends on.** The ACK tree, the lanes that hand positions out and execution-sensitive
//!   primitives.
//! - **Must not know.** Graph Models, placement, connectors or persistent storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one delivery slot and its exact registration generation",
        bound = "fixed delivery and admission positions; row state is charged to the relay \
                 budget; no guard crosses await",
        reason = "each delivery owns its acknowledgement rows independently of other deliveries"
    )
)]

use std::convert::Infallible;

#[cfg(test)]
use nervix_execution::MemoryClass;
use nervix_execution::Reservation;
use nervix_models::RemoteAckTiming;
use nervix_primitives::sync::{CancellationToken, Notify, blocking::Mutex, oneshot};

use super::{
    remote_ack_positions::PositionLane,
    remote_dispatch::{RelayAdmissionUpdate, RemoteDispatchError},
    *,
};

// A row's metadata alone exceeds two bytes, so the existing 32-MiB relay wire budget is
// stricter than this address space. Row positions never overlap delivery generations.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "correlation route identity reserves twenty-four bits for row positions"
    )
)]
const ROW_POSITIONS: u64 = 1 << 24;
#[cfg(all(test, not(any(feature = "loom", feature = "shuttle"))))]
const ADMISSION_SWEEPS: u64 =
    REMOTE_RELAY_TOTAL_TIMEOUT.as_secs() / REMOTE_ACK_SWEEP_INTERVAL.as_secs();

/// The node supplies immutable routing positions. A position owns one delivery, with independent
/// record outcomes. Records and admissions each take their positions from a lane of their own, so
/// full record capacity cannot prevent admission. A delivery that finds no position free waits its
/// turn for one. A returned position retains its generation.
pub(super) struct RemoteDispatchRegistry {
    slots: Box<[Mutex<CorrelationSlot>]>,
    deliveries: PositionLane,
    admissions: PositionLane,
    timing: SharedRemoteAckTiming,
    changed: Notify,
    sweep_epoch: Instant,
    next_sweep: Mutex<Option<Instant>>,
    /// Cancelled once the runtime shuts this registry down. An envelope this node keeps sending
    /// until it is delivered ends here too: while the runtime stops, membership no longer updates
    /// the live set that would otherwise end it.
    stopped: CancellationToken,
    /// What a test charges the records to that it registers without a delivery.
    #[cfg(test)]
    executor: Executor,
}

/// A position that a delivery took and that holds nothing yet. The identities of what will be in it
/// are known already, so they can travel in the request that asks for the answers.
#[must_use = "a dropped reservation gives its position back"]
pub(super) struct ReservedPosition<'a> {
    registry: &'a RemoteDispatchRegistry,
    route: u64,
    /// Whether the position holds its correlation, which gives it back as it ends.
    occupied: bool,
}

/// How many positions of each lane deliveries have at one moment.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PositionsInUse {
    /// The ones in which the records of rows wait for their answers.
    pub(super) records: usize,
    /// The ones in which asks wait for their receiver's decision.
    pub(super) admissions: usize,
}

/// What a position that a lane handed out still stands for.
enum PositionIdentity {
    /// The route of the next correlation in it.
    Route(u64),
    /// Nothing, because every route it had was used.
    UsedUp,
    /// Nothing, because the registry ended.
    Ended,
}

enum CorrelationSlot {
    Open {
        generation: u64,
        correlation: Option<RemoteCorrelation>,
    },
    Closed,
}

/// The positions a correlation has ever occupied, deliveries before admissions.
type ClaimedPositions = std::iter::Chain<std::ops::Range<usize>, std::ops::Range<usize>>;

struct RemoteCorrelation {
    route: u64,
    state: RemoteCorrelationState,
}

enum RemoteCorrelationState {
    Records(DeliveryAcks),
    Admission(watch::Sender<RelayAdmissionUpdate>),
}

struct DeliveryAcks {
    /// Ends before the rows, so it is back in its class by the time they tell a delivery that
    /// waits for it.
    memory: Reservation,
    rows: DeliveryRows,
    remaining: usize,
}

/// Keep cohort state in the delivery's existing row allocation. Empty correlation positions
/// retain no timing state, and each row keeps its existing width and allocation count.
struct DeliveryRows(Vec<DeliveryRow>);
enum DeliveryRow {
    Policy {
        timing: SweepPolicy,
        next: Instant,
        /// Held for the delivery that waits for these records to return, when one does. The rows
        /// end with the last record, whether an answer, a sweep or the registry's shutdown ended
        /// it, and dropping this tells that delivery.
        returned: Option<oneshot::Sender<Infallible>>,
    },
    Record(Option<PendingRemoteAck>),
}
/// The rows a delivery keeps ahead of its records: its sweep-policy cohort.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a delivery's rows open with exactly one sweep-policy row, so its record at \
                  index n lives in row n plus one"
    )
)]
const COHORT_ROWS: usize = 1;
const _: () = assert!(size_of::<DeliveryRow>() <= size_of::<Option<PendingRemoteAck>>());
/// What the records of a delivery take beside one row for each of them.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the rows a delivery keeps ahead of its records, each as wide as its type"
    )
)]
const COHORT_BYTES: usize = COHORT_ROWS * size_of::<DeliveryRow>();

/// The return of the records that one ask stored. It resolves once every one of them ended and the
/// relay memory they were stored in is back in its class, all of it at once.
///
/// Whoever waits for it holds none of that memory and has no place in the line for it. The charge at
/// the head of the line keeps everything behind it waiting, and the answers these records wait for
/// can be behind it.
pub(super) struct RecordsReturn(oneshot::Receiver<Infallible>);

impl RecordsReturn {
    pub(super) async fn returned(self) {
        // Nothing is ever sent. The sender ends with the records.
        let Err(_) = self.0.await;
    }
}

#[derive(Clone, Copy)]
struct SweepPolicy {
    interval_nanos: u64,
    admission_nanos: u64,
}
impl SweepPolicy {
    fn new(timing: RemoteAckTiming) -> Self {
        let nanos = |value: std::time::Duration| {
            u64::try_from(value.as_nanos())
                .assured("validated timing durations fit in u64 nanoseconds")
        };
        Self {
            interval_nanos: nanos(timing.remote_ack_sweep_interval),
            admission_nanos: nanos(timing.remote_relay_total_timeout),
        }
    }
    fn interval(self) -> std::time::Duration {
        std::time::Duration::from_nanos(self.interval_nanos)
    }
    fn admission_sweeps(self) -> u64 {
        self.admission_nanos / self.interval_nanos
    }
}

/// Where a receiver run that admitted a forwarded record stands, as membership and the transport's
/// connections to its node decide.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReceiverRunStanding {
    /// Membership keeps the receiver's node, and its connections still bind this run.
    Live,
    /// Membership no longer lists the receiver's node as live.
    Left,
    /// A connection bound a newer run of the receiver's node, which holds none of this run's
    /// acknowledgements.
    Replaced,
}

/// How a registering node learns whether the receiver run its admitted acknowledgements wait for
/// still lives. Liveness and membership decide it beneath every exchange; the registering node
/// only reads their decision.
pub(super) trait ReceiverMembership {
    /// Where `receiver`'s run with process epoch `run` stands.
    fn standing(&self, receiver: &ClusterNodeName, run: u64) -> ReceiverRunStanding;
}

/// A membership view a test drives: every receiver run lives until the test ends that run or
/// removes its node.
#[cfg(test)]
#[derive(Default)]
pub(super) struct TestMembership {
    ended: Mutex<BTreeSet<(ClusterNodeName, u64)>>,
    left: Mutex<BTreeSet<ClusterNodeName>>,
}

#[cfg(test)]
impl TestMembership {
    /// A newer run of `node` replaces its run with process epoch `run`.
    pub(super) fn replace_run(&self, node: &ClusterNodeName, run: u64) {
        self.ended.lock().insert((node.clone(), run));
    }

    /// Membership no longer lists `node` as live.
    pub(super) fn remove_node(&self, node: &ClusterNodeName) {
        self.left.lock().insert(node.clone());
    }
}

#[cfg(test)]
impl ReceiverMembership for TestMembership {
    fn standing(&self, receiver: &ClusterNodeName, run: u64) -> ReceiverRunStanding {
        if self.left.lock().contains(receiver) {
            return ReceiverRunStanding::Left;
        }
        if self.ended.lock().contains(&(receiver.clone(), run)) {
            return ReceiverRunStanding::Replaced;
        }
        ReceiverRunStanding::Live
    }
}

impl ReceiverMembership for Transport {
    fn standing(&self, receiver: &ClusterNodeName, run: u64) -> ReceiverRunStanding {
        if !self.target_is_live(receiver) {
            return ReceiverRunStanding::Left;
        }
        match self.peer_run(receiver) {
            Some(current) if current == run => ReceiverRunStanding::Live,
            Some(_) => ReceiverRunStanding::Replaced,
            None => ReceiverRunStanding::Left,
        }
    }
}

/// Preserve one sweep phase for an interval across all deliveries that capture it.
fn sweep_tick_after(epoch: Instant, now: Instant, interval: std::time::Duration) -> Instant {
    let period = interval.as_nanos();
    let phase = now.saturating_duration_since(epoch).as_nanos() % period;
    let until_next = u64::try_from(period - phase)
        .assured("the remainder of a validated sweep interval fits in u64 nanoseconds");
    now + std::time::Duration::from_nanos(until_next)
}

impl DeliveryRows {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies one immediate monotonic clock read for \
                                   the captured cohort deadline")
    )]
    fn new(
        capacity: usize,
        timing: RemoteAckTiming,
        epoch: Instant,
        now: impl FnOnce() -> Instant,
    ) -> Self {
        let mut rows = Vec::with_capacity(
            capacity
                .checked_add(COHORT_ROWS)
                .assured("wire row count leaves room for its cohort"),
        );
        rows.push(DeliveryRow::Policy {
            timing: SweepPolicy::new(timing),
            next: sweep_tick_after(epoch, now(), timing.remote_ack_sweep_interval),
            returned: None,
        });
        Self(rows)
    }
    fn push(&mut self, row: Option<PendingRemoteAck>) {
        self.0.push(DeliveryRow::Record(row));
    }
    fn get_mut(&mut self, index: usize) -> Option<&mut Option<PendingRemoteAck>> {
        match self.0.get_mut(index.checked_add(COHORT_ROWS)?)? {
            DeliveryRow::Record(row) => Some(row),
            DeliveryRow::Policy { .. } => None,
        }
    }
    fn policy(&mut self) -> (&SweepPolicy, &mut Instant) {
        match &mut self.0[0] {
            DeliveryRow::Policy { timing, next, .. } => (timing, next),
            DeliveryRow::Record(_) => unreachable!("a delivery starts with its cohort"),
        }
    }
    /// The return of these records, for the one delivery that waits for it.
    fn records_return(&mut self) -> RecordsReturn {
        let DeliveryRow::Policy { returned, .. } = &mut self.0[0] else {
            unreachable!("a delivery starts with its cohort");
        };
        let (sender, receiver) = oneshot::channel();
        *returned = Some(sender);
        RecordsReturn(receiver)
    }
    fn iter_mut(&mut self) -> impl Iterator<Item = &mut Option<PendingRemoteAck>> {
        self.0
            .iter_mut()
            .skip(COHORT_ROWS)
            .map(|entry| match entry {
                DeliveryRow::Record(row) => row,
                DeliveryRow::Policy { .. } => unreachable!("cohort precedes every record"),
            })
    }
    fn into_records(self) -> impl Iterator<Item = PendingRemoteAck> {
        self.0.into_iter().filter_map(|entry| match entry {
            DeliveryRow::Record(row) => row,
            DeliveryRow::Policy { .. } => None,
        })
    }
}

enum RetiredCorrelation {
    Record(PendingRemoteAck),
    Admission(watch::Sender<RelayAdmissionUpdate>),
}

struct PendingRemoteAck {
    receiver: ClusterNodeName,
    acks: AckSet,
    phase: RemoteAckPhase,
    required_wait: Option<AckRequiredWait>,
    progress_sequence: Option<u64>,
}

enum RemoteAckPhase {
    AwaitingAdmission {
        sweeps: u64,
    },
    /// The receiver run with process epoch `receiver_run` admitted the record and holds its
    /// acknowledgement for as long as that run lives.
    Admitted {
        receiver_run: u64,
    },
}

/// Why a registering node gave a pending acknowledgement up.
enum RemoteAckExpiry {
    /// The record's delivery reported no admission within its admission bound.
    AdmissionBound,
    /// The run that admitted the record ended as `ReceiverRunStanding` says.
    ReceiverRun(ReceiverRunStanding),
}

impl PendingRemoteAck {
    fn new(receiver: ClusterNodeName, acks: AckSet) -> Self {
        Self {
            receiver,
            acks,
            phase: RemoteAckPhase::AwaitingAdmission { sweeps: 0 },
            required_wait: None,
            progress_sequence: None,
        }
    }

    fn report(&mut self) {
        self.acks.ack_alive();
    }

    fn progress(&mut self, sequence: u64, parked: bool) {
        if self.progress_sequence.is_some_and(|seen| sequence <= seen) {
            return;
        }
        self.progress_sequence = Some(sequence);
        if parked {
            if self.required_wait.is_none() {
                self.required_wait = Some(AckRequiredWait::new([&self.acks]));
            }
        } else {
            self.required_wait = None;
        }
    }

    /// Resolves this record's forwarded share as acknowledged. A holder makes a parked share active
    /// before it acknowledges it, since only an active share leaves the root's handoff tracking as
    /// it resolves. The receiver's report that the share left its wait can be overtaken by the
    /// outcome itself, when the receiver releases the share and resolves it at once, so a share
    /// this registrar still holds parked becomes active here first.
    fn acknowledge(self) {
        let Self {
            acks,
            required_wait,
            ..
        } = self;
        drop(required_wait);
        acks.ack_success();
    }

    /// Counts one sweep of this record, and whether the record is given up: a delivery that never
    /// reported its admission within its admission bound, or a receiver run that ended. A record
    /// whose receiver run lives is never given up, however long it reports nothing.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the membership view that judges the \
                                   record's receiver run: the transport's published membership \
                                   and peer runs, or an owner test's view")
    )]
    fn swept(
        &mut self,
        timing: SweepPolicy,
        membership: &impl ReceiverMembership,
    ) -> Option<RemoteAckExpiry> {
        match &mut self.phase {
            RemoteAckPhase::AwaitingAdmission { sweeps } => {
                *sweeps = sweeps
                    .checked_add(1)
                    .assured("admission sweeps end at the finite admission bound");
                (*sweeps > timing.admission_sweeps()).then_some(RemoteAckExpiry::AdmissionBound)
            }
            RemoteAckPhase::Admitted { receiver_run } => {
                match membership.standing(&self.receiver, *receiver_run) {
                    ReceiverRunStanding::Live => None,
                    ended @ (ReceiverRunStanding::Left | ReceiverRunStanding::Replaced) => {
                        Some(RemoteAckExpiry::ReceiverRun(ended))
                    }
                }
            }
        }
    }

    fn expiration_reason(&self, expiry: &RemoteAckExpiry, timing: SweepPolicy) -> String {
        match expiry {
            RemoteAckExpiry::AdmissionBound => format!(
                "node '{}' did not admit the forwarded record within {}",
                self.receiver,
                humantime::format_duration(std::time::Duration::from_nanos(timing.admission_nanos))
            ),
            RemoteAckExpiry::ReceiverRun(ReceiverRunStanding::Left) => format!(
                "node '{}' left the cluster before it acknowledged the forwarded record",
                self.receiver
            ),
            RemoteAckExpiry::ReceiverRun(
                ReceiverRunStanding::Replaced | ReceiverRunStanding::Live,
            ) => format!(
                "the run of node '{}' that admitted the forwarded record ended before it \
                 acknowledged the record",
                self.receiver
            ),
        }
    }
}

impl RemoteDispatchRegistry {
    pub(super) fn timing(&self) -> RemoteAckTiming {
        self.timing.load()
    }
    pub(super) fn install_timing(&self, timing: RemoteAckTiming) {
        self.timing.install(timing);
    }
    /// The publication this registry installs the node's timing into, which every owner of held
    /// work keeps from its creation.
    pub(super) fn ack_timing(&self) -> &SharedRemoteAckTiming {
        &self.timing
    }

    /// A registry whose two lanes have `capacity` positions each.
    pub(super) fn new(capacity: usize) -> Self {
        assert!(
            capacity > 0,
            "a correlation owner has at least one routing position"
        );
        let total = capacity
            .checked_mul(2)
            .assured("the configured routing capacity fits in usize");
        let mut slots = Vec::with_capacity(total);
        for _ in 0..total {
            slots.push(Mutex::new(CorrelationSlot::Open {
                generation: 0,
                correlation: None,
            }));
        }
        Self {
            slots: slots.into_boxed_slice(),
            deliveries: PositionLane::new(0..capacity),
            admissions: PositionLane::new(capacity..total),
            timing: SharedRemoteAckTiming::default(),
            changed: Notify::new(),
            sweep_epoch: Instant::now(),
            next_sweep: Mutex::new(None),
            stopped: CancellationToken::new(),
            #[cfg(test)]
            executor: Executor::default(),
        }
    }

    /// The token the runtime cancels when it shuts this registry down.
    pub(super) fn stop_token(&self) -> &CancellationToken {
        &self.stopped
    }

    /// Takes a position for the records of one delivery, waiting in turn while none is free. The
    /// caller ends a wait that lasts too long by dropping it.
    pub(super) async fn reserve_records(
        &self,
    ) -> error_stack::Result<ReservedPosition<'_>, RemoteDispatchError> {
        self.reserve(&self.deliveries).await
    }

    /// Takes a position for the admission of one delivery, as [`Self::reserve_records`] does for
    /// its records.
    pub(super) async fn reserve_admission(
        &self,
    ) -> error_stack::Result<ReservedPosition<'_>, RemoteDispatchError> {
        self.reserve(&self.admissions).await
    }

    async fn reserve(
        &self,
        lane: &PositionLane,
    ) -> error_stack::Result<ReservedPosition<'_>, RemoteDispatchError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let taken = lane.take().await;
            if let Some(reserved) = self.identify(lane, taken)? {
                return Ok(reserved);
            }
        }
    }

    /// Gives the position a lane handed out its next identity. `None` when it has none left, and
    /// the delivery takes another position.
    fn identify(
        &self,
        lane: &PositionLane,
        taken: Option<usize>,
    ) -> error_stack::Result<Option<ReservedPosition<'_>>, RemoteDispatchError> {
        let Some(position) = taken else {
            return Err(Report::new(if self.stopped.is_cancelled() {
                RemoteDispatchError::CorrelationOwnerEnded
            } else {
                RemoteDispatchError::CorrelationIdentityExhausted
            }));
        };
        match self.next_identity(position) {
            PositionIdentity::Route(route) => Ok(Some(ReservedPosition {
                registry: self,
                route,
                occupied: false,
            })),
            PositionIdentity::UsedUp => {
                lane.retire();
                Ok(None)
            }
            PositionIdentity::Ended => Err(Report::new(RemoteDispatchError::CorrelationOwnerEnded)),
        }
    }

    /// The identity of the next correlation in `position`, which the caller took from its lane.
    fn next_identity(&self, position: usize) -> PositionIdentity {
        let mut slot = self.slots[position].lock();
        let CorrelationSlot::Open {
            generation,
            correlation,
        } = &mut *slot
        else {
            return PositionIdentity::Ended;
        };
        assert!(
            correlation.is_none(),
            "only an empty position may enter the free queue"
        );
        let capacity = u64::try_from(self.slots.len()).assured("the routing capacity fits in u64");
        let position_number = u64::try_from(position).assured("a routing position fits in u64");
        let route = match generation.checked_add(1) {
            Some(next) => match next.checked_mul(capacity) {
                Some(base) => base.checked_add(position_number),
                None => None,
            },
            None => None,
        };
        let Some(route) = route.filter(|route| *route <= u64::MAX / ROW_POSITIONS) else {
            // Exhaustion irreversibly seals this position; recycling would reuse an identity.
            *slot = CorrelationSlot::Closed;
            return PositionIdentity::UsedUp;
        };
        *generation = generation
            .checked_add(1)
            .verified("the route computation checked its next generation");
        PositionIdentity::Route(route)
    }

    /// Takes a position of `lane` at once, for a test that registers without a delivery.
    #[cfg(test)]
    fn reserve_now(
        &self,
        lane: &PositionLane,
    ) -> error_stack::Result<ReservedPosition<'_>, RemoteDispatchError> {
        loop {
            if let Some(reserved) = self.identify(lane, lane.take_now())? {
                return Ok(reserved);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn register_ack(
        &self,
        receiver: ClusterNodeName,
        acks: AckSet,
    ) -> error_stack::Result<u64, RemoteDispatchError> {
        self.register_ack_with_clock(receiver, acks, Instant::now)
    }

    #[cfg(test)]
    pub(super) fn register_ack_with_clock(
        &self,
        receiver: ClusterNodeName,
        acks: AckSet,
        now: impl FnOnce() -> Instant,
    ) -> error_stack::Result<u64, RemoteDispatchError> {
        let registrations = self.register_acks_with_clock(receiver, vec![acks], now)?;
        Ok(registrations
            .into_iter()
            .next()
            .flatten()
            .assured("the fixture registers a nonempty record acknowledgement"))
    }

    /// The relay memory the records of `acks` take while they wait for `receiver`, or `None` when
    /// no row carries an acknowledgement to store.
    pub(super) fn record_storage_bytes(
        receiver: &ClusterNodeName,
        acks: &[AckSet],
    ) -> error_stack::Result<Option<u64>, RemoteDispatchError> {
        let row_count = u64::try_from(acks.len()).assured("a row allocation length fits in u64");
        if row_count > ROW_POSITIONS {
            return Err(Report::new(
                RemoteDispatchError::CorrelationIdentityExhausted,
            ));
        }
        if acks.iter().all(AckSet::is_empty) {
            return Ok(None);
        }
        let bytes = acks
            .len()
            .checked_mul(Self::record_bytes(receiver))
            .and_then(|bytes| bytes.checked_add(COHORT_BYTES))
            .assured("a valid relay frame's record owners fit in usize");
        Ok(Some(
            u64::try_from(bytes).assured("a record owner allocation fits in u64"),
        ))
    }

    /// How many rows can have their records in `room` bytes of relay memory while they wait for
    /// `receiver`. One delivery numbers no more of them than a position has rows for.
    pub(super) fn rows_recorded_within(receiver: &ClusterNodeName, room: u64) -> usize {
        let cohort = u64::try_from(COHORT_BYTES).assured("the size of a few rows fits in u64");
        let record =
            u64::try_from(Self::record_bytes(receiver)).assured("the size of a record fits in u64");
        let Some(for_records) = room.checked_sub(cohort) else {
            return 0;
        };
        let rows = for_records
            .checked_div(record)
            .assured("a record takes some bytes");
        usize::try_from(rows.min(ROW_POSITIONS)).assured("the rows of one position fit in usize")
    }

    /// What the record of one row takes while it waits for `receiver`.
    fn record_bytes(receiver: &ClusterNodeName) -> usize {
        size_of::<DeliveryRow>()
            .checked_add(receiver.as_str().len())
            .assured("a node name and a record owner fit in usize")
    }

    /// Stores the records of `acks` at once.
    #[cfg(all(test, not(any(feature = "loom", feature = "shuttle"))))]
    pub(super) fn register_acks(
        &self,
        receiver: ClusterNodeName,
        acks: Vec<AckSet>,
    ) -> error_stack::Result<Vec<Option<u64>>, RemoteDispatchError> {
        self.register_acks_with_clock(receiver, acks, Instant::now)
    }

    #[cfg(test)]
    fn register_acks_with_clock(
        &self,
        receiver: ClusterNodeName,
        acks: Vec<AckSet>,
        now: impl FnOnce() -> Instant,
    ) -> error_stack::Result<Vec<Option<u64>>, RemoteDispatchError> {
        let Some(bytes) = Self::record_storage_bytes(&receiver, &acks)? else {
            return Ok(vec![None; acks.len()]);
        };
        let memory = self
            .executor
            .try_reserve(MemoryClass::Relay, bytes)
            .assured("nothing but a few test records is charged to this registry's executor");
        let position = self.reserve_now(&self.deliveries)?;
        let mut registrations = Vec::with_capacity(acks.len());
        for (row, acks) in acks.iter().enumerate() {
            registrations.push((!acks.is_empty()).then(|| position.row_id(row)));
        }
        position.store_records(&receiver, acks.into_iter(), memory, self.timing(), now)?;
        Ok(registrations)
    }

    /// Registers one admission at once.
    #[cfg(test)]
    pub(super) fn register_admission(
        &self,
    ) -> error_stack::Result<(u64, watch::Receiver<RelayAdmissionUpdate>), RemoteDispatchError>
    {
        let position = self.reserve_now(&self.admissions)?;
        let id = position.id();
        let updates = position.store_admission()?;
        Ok((id, updates))
    }

    fn position(&self, id: u64) -> usize {
        let capacity = u64::try_from(self.slots.len()).assured("the routing capacity fits in u64");
        usize::try_from((id / ROW_POSITIONS) % capacity)
            .assured("a modulo-capacity position fits in usize")
    }

    fn recycle(&self, position: usize) {
        if self.deliveries.contains(position) {
            self.deliveries.take_back(position);
        } else {
            self.admissions.take_back(position);
        }
    }

    fn record_mut(correlation: &mut RemoteCorrelation, id: u64) -> Option<&mut PendingRemoteAck> {
        if correlation.route != id / ROW_POSITIONS {
            return None;
        }
        let RemoteCorrelationState::Records(records) = &mut correlation.state else {
            return None;
        };
        let row = usize::try_from(id % ROW_POSITIONS).assured("a wire row fits in usize");
        records.rows.get_mut(row)?.as_mut()
    }

    /// Records that the receiver run with process epoch `receiver_run` admitted the record `id`.
    pub(super) fn admit_ack(&self, id: u64, receiver_run: u64) {
        let mut slot = self.slots[self.position(id)].lock();
        if let CorrelationSlot::Open {
            correlation: Some(correlation),
            ..
        } = &mut *slot
            && let Some(pending) = Self::record_mut(correlation, id)
            && matches!(pending.phase, RemoteAckPhase::AwaitingAdmission { .. })
        {
            pending.phase = RemoteAckPhase::Admitted { receiver_run };
        }
    }

    pub(super) fn report_ack(&self, id: u64) -> bool {
        self.apply_progress(id, None)
    }
    pub(super) fn progress_ack(&self, id: u64, sequence: u64, parked: bool) -> bool {
        self.apply_progress(id, Some((sequence, parked)))
    }

    fn apply_progress(&self, id: u64, progress: Option<(u64, bool)>) -> bool {
        let position = self.position(id);
        let mut slot = self.slots[position].lock();
        let CorrelationSlot::Open {
            correlation: entry, ..
        } = &mut *slot
        else {
            return false;
        };
        let Some(correlation) = entry.as_mut() else {
            return false;
        };
        if correlation.route != id / ROW_POSITIONS {
            return false;
        }
        match &mut correlation.state {
            RemoteCorrelationState::Records(_) => {
                let Some(pending) = Self::record_mut(correlation, id) else {
                    return false;
                };
                if let Some((sequence, parked)) = progress {
                    pending.progress(sequence, parked);
                }
                pending.report();
            }
            RemoteCorrelationState::Admission(admission) => {
                if !id.is_multiple_of(ROW_POSITIONS) {
                    return false;
                }
                if admission.is_closed() {
                    let pending = entry.take();
                    drop(slot);
                    self.recycle(position);
                    drop(pending);
                    return true;
                }
                admission.send_replace(RelayAdmissionUpdate::Alive);
            }
        }
        true
    }

    fn take(&self, id: u64) -> Option<RetiredCorrelation> {
        let position = self.position(id);
        let mut slot = self.slots[position].lock();
        let CorrelationSlot::Open {
            correlation: entry, ..
        } = &mut *slot
        else {
            return None;
        };
        let correlation = entry.as_mut()?;
        if correlation.route != id / ROW_POSITIONS {
            return None;
        }
        match &mut correlation.state {
            RemoteCorrelationState::Records(records) => {
                let row = usize::try_from(id % ROW_POSITIONS).assured("a wire row fits in usize");
                let pending = records.rows.get_mut(row)?.take()?;
                records.remaining = records
                    .remaining
                    .checked_sub(1)
                    .assured("one live record is retired exactly once");
                if records.remaining == 0 {
                    let ended = entry.take();
                    drop(slot);
                    self.recycle(position);
                    drop(ended);
                }
                Some(RetiredCorrelation::Record(pending))
            }
            RemoteCorrelationState::Admission(_) => {
                if !id.is_multiple_of(ROW_POSITIONS) {
                    return None;
                }
                let ended = entry
                    .take()
                    .verified("the exact admission was found under its owner guard");
                drop(slot);
                self.recycle(position);
                let RemoteCorrelationState::Admission(admission) = ended.state else {
                    unreachable!("the admission kind was checked under the owner guard");
                };
                Some(RetiredCorrelation::Admission(admission))
            }
        }
    }

    pub(super) fn resolve_ack(&self, id: u64, outcome: AckOutcome) -> bool {
        let Some(pending) = self.take(id) else {
            return false;
        };
        match pending {
            RetiredCorrelation::Record(pending) => match outcome {
                AckOutcome::Ack => pending.acknowledge(),
                AckOutcome::NoAck(error) => pending.acks.no_ack(error),
            },
            RetiredCorrelation::Admission(admission) => {
                admission.send_replace(match outcome {
                    AckOutcome::Ack => RelayAdmissionUpdate::Admitted,
                    AckOutcome::NoAck(error) => RelayAdmissionUpdate::Rejected(error),
                });
            }
        }
        true
    }

    /// The return of the records that one ask stored, of which `id` names any one. `None` when all
    /// of them have ended already, so nothing of them is left to wait for.
    pub(super) fn records_return(&self, id: u64) -> Option<RecordsReturn> {
        let mut slot = self.slots[self.position(id)].lock();
        let CorrelationSlot::Open {
            correlation: Some(correlation),
            ..
        } = &mut *slot
        else {
            return None;
        };
        if correlation.route != id / ROW_POSITIONS {
            return None;
        }
        match &mut correlation.state {
            RemoteCorrelationState::Records(records) => Some(records.rows.records_return()),
            RemoteCorrelationState::Admission(_) => None,
        }
    }

    pub(super) fn clear_ack(&self, id: u64) {
        drop(self.take(id));
    }

    /// Ends the forwarded share of a record no receiver admitted, or can still admit, without
    /// deciding the record: the record's own share stays with the delivery that carries it next,
    /// and that delivery's outcome decides it.
    pub(super) fn release_ack(&self, id: u64) {
        match self.take(id) {
            Some(RetiredCorrelation::Record(pending)) => pending.acknowledge(),
            Some(RetiredCorrelation::Admission(admission)) => drop(admission),
            None => {}
        }
    }

    /// How many positions deliveries have now.
    #[cfg(test)]
    pub(super) fn positions_in_use(&self) -> PositionsInUse {
        PositionsInUse {
            records: self.deliveries.standing().in_use(),
            admissions: self.admissions.standing().in_use(),
        }
    }

    #[cfg(test)]
    pub(super) fn holds_ack(&self, id: u64) -> bool {
        let mut slot = self.slots[self.position(id)].lock();
        let CorrelationSlot::Open {
            correlation: Some(correlation),
            ..
        } = &mut *slot
        else {
            return false;
        };
        match correlation.state {
            RemoteCorrelationState::Records(_) => Self::record_mut(correlation, id).is_some(),
            RemoteCorrelationState::Admission(_) => {
                correlation.route == id / ROW_POSITIONS && id.is_multiple_of(ROW_POSITIONS)
            }
        }
    }

    /// The positions one sweep of pending acknowledgements visits: those the lanes have handed out
    /// so far.
    ///
    /// A position no delivery has had has never held a correlation, so a sweep takes no guard for
    /// it: a node that forwards nothing sweeps nothing, however many positions it was built with.
    /// The lanes' counts bound the scan and order nothing: the slot guard publishes a correlation,
    /// and no reader relies on a sweep having observed a claim. A first claim these counts do not
    /// show yet registers beside this sweep, and its sweeps are counted from the first sweep that
    /// finds it under its guard.
    fn swept_positions(&self) -> ClaimedPositions {
        self.deliveries.claimed().chain(self.admissions.claimed())
    }

    /// Runs `during` while the guard of `position` is held, for a check of which guards a sweep
    /// may wait for.
    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn while_position_is_held<T>(
        &self,
        position: usize,
        during: impl FnOnce() -> T,
    ) -> T {
        let _held = self.slots[position].lock();
        during()
    }

    /// Sweeps once now, as the sweep task does at a due deadline, under `membership`.
    #[cfg(test)]
    pub(super) fn sweep_pending_acks_once(
        &self,
        membership: &impl ReceiverMembership,
    ) -> BTreeMap<ClusterNodeName, usize> {
        let mut failed = BTreeMap::new();
        PendingAckSweeps::watching(&self.changed, &self.next_sweep).sweep_once(|| {
            let (outcomes, next) = self.sweep_acks(None, membership);
            failed = outcomes;
            next
        });
        failed
    }

    /// Count at most one sweep per delivery, even when its timer runs late. Deliveries sharing
    /// an interval use the same phase. A record whose delivery was admitted is given up only once
    /// `membership` says the receiver run that admitted it ended.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the delivery owns the bounded row iterator; each step only \
                                   borrows its next acknowledgement record")
    )]
    fn sweep_acks(
        &self,
        now: Option<Instant>,
        membership: &impl ReceiverMembership,
    ) -> (BTreeMap<ClusterNodeName, usize>, Option<Instant>) {
        let mut failed = BTreeMap::new();
        let mut next_sweep: Option<Instant> = None;
        let admission_interval = self.timing().remote_ack_sweep_interval;

        for position in self.swept_positions() {
            let mut slot = self.slots[position].lock();
            let CorrelationSlot::Open {
                correlation: entry, ..
            } = &mut *slot
            else {
                continue;
            };
            let Some(correlation) = entry.as_mut() else {
                continue;
            };
            let mut expired = Vec::new();
            let reclaim = match &mut correlation.state {
                RemoteCorrelationState::Records(records) => {
                    let (timing, delivery_next) = records.rows.policy();
                    let timing = *timing;
                    if let Some(now) = now {
                        if now < *delivery_next {
                            next_sweep = Some(match next_sweep {
                                Some(next) => next.min(*delivery_next),
                                None => *delivery_next,
                            });
                            continue;
                        }
                        *delivery_next = sweep_tick_after(self.sweep_epoch, now, timing.interval());
                    }
                    let delivery_next = *delivery_next;
                    for row in records.rows.iter_mut() {
                        if let Some(pending) = row
                            && let Some(expiry) = pending.swept(timing, membership)
                        {
                            let pending = row
                                .take()
                                .verified("the swept row was present under the owner guard");
                            let reason = pending.expiration_reason(&expiry, timing);
                            expired.push((pending, reason));
                            records.remaining = records
                                .remaining
                                .checked_sub(1)
                                .assured("one live record expires exactly once");
                        }
                    }
                    if records.remaining > 0 {
                        next_sweep = Some(match next_sweep {
                            Some(next) => next.min(delivery_next),
                            None => delivery_next,
                        });
                    }
                    records.remaining == 0
                }
                RemoteCorrelationState::Admission(admission) => {
                    if admission.is_closed() {
                        true
                    } else {
                        if let Some(now) = now {
                            let next = sweep_tick_after(self.sweep_epoch, now, admission_interval);
                            next_sweep = Some(match next_sweep {
                                Some(prior) => prior.min(next),
                                None => next,
                            });
                        }
                        false
                    }
                }
            };
            let ended = if reclaim { entry.take() } else { None };
            drop(slot);
            if reclaim {
                self.recycle(position);
            }
            drop(ended);
            for (pending, reason) in expired {
                pending.acks.no_ack(reason);
                let count = failed.entry(pending.receiver).or_insert(0_usize);
                *count = count
                    .checked_add(1)
                    .assured("the charged record count bounds one sweep's outcomes");
            }
        }
        (failed, next_sweep)
    }

    /// Sleep until the earliest retained delivery's next sweep, and apply `membership` and the
    /// admission bound then. Register for new work before scanning, so an arrival cannot be missed
    /// between an empty scan and waiting. Idle registries require no periodic scan. Every
    /// completed scan yields before it can scan again.
    pub(super) async fn sweep_pending_acks(&self, membership: &impl ReceiverMembership) {
        PendingAckSweeps::watching(&self.changed, &self.next_sweep).run(|| {
            let (failed, next) = self.sweep_acks(Some(Instant::now()), membership);
            for (receiver, acknowledgements) in failed {
                warn!(target_node = %receiver, acknowledgements, "remote record acknowledgement owner expired");
            }
            next
        }).await;
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "each delivery consumes its bounded owned row iterator before resolving \
                      those acknowledgement records"
        )
    )]
    pub(super) fn shutdown(&self) {
        self.stopped.cancel();
        // Seal both lanes before the scan, which their seals bound. A position that a delivery took
        // before the seal is included even when nothing is in it yet: the slot guard then decides
        // whether the delivery or the shutdown owns its final state.
        let deliveries = self.deliveries.seal();
        let admissions = self.admissions.seal();
        for position in deliveries.chain(admissions) {
            let slot = &self.slots[position];
            let state = std::mem::replace(&mut *slot.lock(), CorrelationSlot::Closed);
            if let CorrelationSlot::Open {
                correlation: Some(correlation),
                ..
            } = state
            {
                match correlation.state {
                    RemoteCorrelationState::Records(DeliveryAcks { memory, rows, .. }) => {
                        drop(memory);
                        for pending in rows.into_records() {
                            pending.acks.no_ack("remote correlation owner ended");
                        }
                    }
                    RemoteCorrelationState::Admission(admission) => {
                        admission.send_replace(RelayAdmissionUpdate::Rejected(
                            "remote correlation owner ended".to_string(),
                        ));
                    }
                }
            }
        }
    }
}

impl Drop for RemoteDispatchRegistry {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl ReservedPosition<'_> {
    /// The identity of the admission that will be in this position, and of the first row of the
    /// records that will.
    pub(super) fn id(&self) -> u64 {
        self.route
            .checked_mul(ROW_POSITIONS)
            .assured("a lane hands out only routes that leave room for their rows")
    }

    /// The identity of row `row` of the records that will be in this position.
    pub(super) fn row_id(&self, row: usize) -> u64 {
        let row = u64::try_from(row).assured("a wire row fits in u64");
        self.id()
            .checked_add(row)
            .assured("the route reserves every row position without overflow")
    }

    /// Stores what each row of a delivery waits for: `receiver` answers the row, and its answer
    /// resolves the row's share. A row with an empty share waits for nothing. `memory` was charged
    /// for the records and stays with them.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the delivery supplies one bounded iterator over the shares \
                                   of its rows and one immediate monotonic clock read")
    )]
    pub(super) fn store_records(
        self,
        receiver: &ClusterNodeName,
        shares: impl ExactSizeIterator<Item = AckSet>,
        memory: Reservation,
        timing: RemoteAckTiming,
        now: impl FnOnce() -> Instant,
    ) -> error_stack::Result<(), RemoteDispatchError> {
        let registry = self.registry;
        let mut rows = DeliveryRows::new(shares.len(), timing, registry.sweep_epoch, now);
        let mut remaining = 0_usize;
        for acks in shares {
            if acks.is_empty() {
                rows.push(None);
                continue;
            }
            rows.push(Some(PendingRemoteAck::new(receiver.clone(), acks)));
            remaining = remaining
                .checked_add(1)
                .assured("a delivery has no more records than rows");
        }
        assert!(
            remaining > 0,
            "a delivery takes a position for its records only when a row waits for an answer"
        );
        let next_sweep = *rows.policy().1;
        self.occupy(RemoteCorrelationState::Records(DeliveryAcks {
            rows,
            remaining,
            memory,
        }))?;
        PendingAckSweeps::watching(&registry.changed, &registry.next_sweep).announce(next_sweep);
        Ok(())
    }

    /// Stores that a delivery waits for its admission, and returns what it hears about it.
    pub(super) fn store_admission(
        self,
    ) -> error_stack::Result<watch::Receiver<RelayAdmissionUpdate>, RemoteDispatchError> {
        let registry = self.registry;
        let (sender, updates) = watch::channel(RelayAdmissionUpdate::Pending);
        let next_sweep = sweep_tick_after(
            registry.sweep_epoch,
            Instant::now(),
            registry.timing().remote_ack_sweep_interval,
        );
        self.occupy(RemoteCorrelationState::Admission(sender))?;
        PendingAckSweeps::watching(&registry.changed, &registry.next_sweep).announce(next_sweep);
        Ok(updates)
    }

    /// Puts `state` into the position, which gives the position back as it ends.
    fn occupy(
        mut self,
        state: RemoteCorrelationState,
    ) -> error_stack::Result<(), RemoteDispatchError> {
        let registry = self.registry;
        let mut slot = registry.slots[registry.position(self.id())].lock();
        let CorrelationSlot::Open { correlation, .. } = &mut *slot else {
            return Err(Report::new(RemoteDispatchError::CorrelationOwnerEnded));
        };
        let earlier = correlation.replace(RemoteCorrelation {
            route: self.route,
            state,
        });
        assert!(
            earlier.is_none(),
            "a position holds nothing until the delivery that took it stores something"
        );
        self.occupied = true;
        Ok(())
    }
}

impl Drop for ReservedPosition<'_> {
    fn drop(&mut self) {
        if !self.occupied {
            self.registry.recycle(self.registry.position(self.id()));
        }
    }
}

/// The production sweep driver, shared by runtime and cancellation checks.
pub(super) struct PendingAckSweeps<'a> {
    changed: &'a Notify,
    next: &'a Mutex<Option<Instant>>,
}
impl<'a> PendingAckSweeps<'a> {
    pub(super) fn watching(changed: &'a Notify, next: &'a Mutex<Option<Instant>>) -> Self {
        Self { changed, next }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the registry publishes one earliest wake deadline",
            key = "node remote-correlation registry",
            bound = "one inline optional deadline per registry"
        )
    )]
    fn merge_deadline(&self, next: Option<Instant>) -> bool {
        let Some(next) = next else { return false };
        let mut published = self.next.lock();
        match *published {
            Some(current) if current <= next => false,
            _ => {
                *published = Some(next);
                true
            }
        }
    }

    fn announce(&self, next: Instant) {
        if self.merge_deadline(Some(next)) {
            self.changed.notify_one();
        }
    }

    /// Consume preceding announcements before scanning. Registrations racing the scan publish
    /// beside it, and merging its result retains their earlier deadlines. No deadline guard is
    /// held while visiting correlation positions or resolving their acknowledgements.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the owner supplies one bounded registry scan and its deadline")
    )]
    fn sweep_once(&self, sweep: impl FnOnce() -> Option<Instant>) {
        *self.next.lock() = None;
        self.merge_deadline(sweep());
    }

    /// Register before scanning and yield after every synchronous sweep. Even an overdue next
    /// deadline cannot prevent cancellation from running between two sweeps.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies one synchronous bounded registry sweep \
                                   and its next deadline; the driver yields between calls")
    )]
    pub(super) async fn run(self, mut sweep: impl FnMut() -> Option<Instant>) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut changed = std::pin::pin!(self.changed.notified());
            changed.as_mut().enable();
            self.sweep_once(&mut sweep);
            nervix_primitives::task::yield_now().await;
            loop {
                let next = *self.next.lock();
                let notified = if let Some(next) = next {
                    nervix_primitives::select! {
                        _ = &mut changed => true,
                        _ = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Registrar sweep. membership poll and admission bound. https://app.clickup.com/t/86bd5uj3h", sleep_until(next)) => false,
                    }
                } else {
                    changed.as_mut().await;
                    true
                };
                if !notified {
                    break;
                }
                changed.set(self.changed.notified());
                changed.as_mut().enable();
                // An announcement changes only the timer. In particular, ordinary later
                // arrivals must never turn a per-deadline scan into a per-arrival scan.
                nervix_primitives::task::yield_now().await;
            }
        }
    }
}

#[cfg(all(test, not(feature = "loom")))]
#[path = "remote_ack_owner_policy_tests.rs"]
pub(super) mod policy_tests;

#[cfg(all(test, not(any(feature = "loom", feature = "shuttle"))))]
#[path = "remote_ack_owner_model.rs"]
mod model;

#[cfg(all(test, not(any(feature = "loom", feature = "shuttle"))))]
#[path = "remote_ack_owner_properties.rs"]
mod properties;

#[cfg(all(test, not(any(feature = "loom", feature = "shuttle"))))]
#[path = "remote_ack_owner_tests.rs"]
mod tests;

#[cfg(all(test, not(any(feature = "loom", feature = "shuttle"))))]
use super::remote_dispatch::{REMOTE_ACK_SWEEP_INTERVAL, REMOTE_RELAY_TOTAL_TIMEOUT};
