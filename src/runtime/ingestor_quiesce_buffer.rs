//! The volatile queue that retains one ingestor's payloads across a pause.
//!
//! Layer: data plane.
//! - **Owns.** Retention capacity, queue order, delivery ownership and cancellation of held input,
//!   and the count of what it retains in the node's held memory, which a payload read whole hands
//!   over with itself.
//! - **Depends on.** The ingestor's quiesce control, endpoint response guards and the node's held
//!   memory.
//! - **Must not know.** Statement parsing, graph planning or persistence.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns one ingestor's bounded pause buffer"),
    nervix::context(
        recurring,
        reason = "the ingestor host retains and drains admitted input"
    )
)]

use std::collections::BTreeMap;

use super::*;

/// One instance's retained payloads, oldest first.
///
/// The oldest payload may be out for delivery. It is then no longer in `payloads`, but it is still
/// retained: it stays counted in `bytes`, overflow cannot evict it, and nothing behind it is handed
/// out until its delivery ends, so payloads drain in the order they arrived.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the ingestor task checks its retained quiesce state before each admitted \
                  payload or poll"
    )
)]
pub(super) struct IngestorQuiesceBuffer {
    pending: RetainedIngestQueue,
    terminated: bool,
    /// Every retained payload's bytes, including those of a payload out for delivery.
    pub(super) bytes: usize,
    /// The bytes of the oldest payload while it is out for delivery.
    delivering: Option<usize>,
    /// `bytes`, in the node's line for ingest: payloads the ingestor holds before decoding, for a
    /// buffer its ingestor reports to the node's held memory.
    held: Option<nervix_execution::HeldBytes>,
}

#[derive(Debug)]
enum RetainedIngestQueue {
    Transport(VecDeque<BufferedIngestPayload>),
    Endpoint(Box<EndpointRetainedQueue>),
}

#[derive(Debug, Default)]
pub(super) struct EndpointRetainedQueue {
    pub(super) capacity: Arc<EndpointRequestCapacity>,
    /// Immediate responses use a plain FIFO until the first request that needs a reply.
    immediate: VecDeque<BufferedIngestPayload>,
    /// Any arrivals after that request join the index. The two queues drain in that order.
    indexed: Option<BTreeMap<EndpointPauseId, EndpointRetainedEntry>>,
    last_id: u64,
    pub(super) max_size: Option<usize>,
    /// How the quiesce ended for good, after which this queue takes nothing more.
    pub(super) ended: Option<IngestorQuiesceEnd>,
}

impl EndpointRetainedQueue {
    fn reserve_id(&mut self) -> EndpointPauseId {
        self.last_id = self
            .last_id
            .checked_add(1)
            .assured("a single intake cannot receive u64::MAX buffered requests");
        EndpointPauseId(self.last_id)
    }

    fn push_immediate(&mut self, payload: BufferedIngestPayload) {
        if self.indexed.is_none() {
            self.immediate.push_back(payload);
            return;
        }
        let id = self.reserve_id();
        self.push_awaited(id, payload, None);
    }

    /// Opens the indexed tail without walking the immediate FIFO.
    pub(super) fn begin_waiting(&mut self) -> EndpointPauseId {
        self.indexed.get_or_insert_with(BTreeMap::new);
        self.reserve_id()
    }

    pub(super) fn push_awaited(
        &mut self,
        id: EndpointPauseId,
        payload: BufferedIngestPayload,
        reply: Option<EndpointPauseReply>,
    ) {
        let queue = self.indexed.as_mut().verified("this request has an index");
        queue.insert(id, EndpointRetainedEntry { payload, reply });
    }

    pub(super) fn remove_waiting(&mut self, id: EndpointPauseId) -> Option<BufferedIngestPayload> {
        self.indexed
            .as_mut()?
            .remove(&id)
            .map(|entry| entry.payload)
    }

    fn pop(&mut self) -> Option<RetainedIngestEntry> {
        if let Some(payload) = self.immediate.pop_front() {
            return Some(RetainedIngestEntry::ImmediateEndpoint(payload));
        }
        let (id, entry) = self.indexed.as_mut()?.pop_first()?;
        Some(RetainedIngestEntry::Endpoint { id, entry })
    }

    fn close_empty_index(&mut self) {
        if self.indexed.as_ref().is_some_and(BTreeMap::is_empty) {
            self.indexed = None;
        }
    }

    fn len(&self) -> usize {
        let indexed_count = match &self.indexed {
            Some(indexed) => indexed.len(),
            None => 0,
        };
        self.immediate
            .len()
            .checked_add(indexed_count)
            .assured("both queues contain payloads this node holds in memory")
    }
}

#[derive(Debug)]
pub(super) struct EndpointRetainedEntry {
    payload: BufferedIngestPayload,
    reply: Option<EndpointPauseReply>,
}

#[derive(Debug)]
pub(super) enum RetainedIngestEntry {
    Transport(BufferedIngestPayload),
    ImmediateEndpoint(BufferedIngestPayload),
    Endpoint {
        id: EndpointPauseId,
        entry: EndpointRetainedEntry,
    },
}

impl RetainedIngestEntry {
    pub(super) fn payload(&self) -> &BufferedIngestPayload {
        match self {
            Self::Transport(payload) | Self::ImmediateEndpoint(payload) => payload,
            Self::Endpoint { entry, .. } => &entry.payload,
        }
    }

    pub(super) fn reply(&self) -> Option<&EndpointPauseReply> {
        match self {
            Self::Transport(_) | Self::ImmediateEndpoint(_) => None,
            Self::Endpoint { entry, .. } => entry.reply.as_ref(),
        }
    }
}

impl BufferedIngestPayload {
    /// The payload of bytes its ingestor read whole, carrying `count`, the count of those bytes in
    /// the node's line for ingest that the ingestor kept as it read them. The count ends with the
    /// payload, once its delivery is done or a pause drops it, and the pause buffer that retains
    /// the payload takes it over, so the bytes count once at every moment.
    pub(in crate::runtime) fn counted_by(mut self, count: nervix_execution::HeldBytes) -> Self {
        self.count = Some(count);
        self
    }

    /// Ends any pre-admission held-memory count attached to this payload before it waits for
    /// room in Data, so the source holds nothing of Data while it waits.
    pub(in crate::runtime) fn release_count(&mut self) {
        self.count = None;
    }
}

impl IngestorQuiesceBuffer {
    pub(super) fn new(endpoint: bool) -> Self {
        let pending = if endpoint {
            RetainedIngestQueue::Endpoint(Box::default())
        } else {
            RetainedIngestQueue::Transport(VecDeque::new())
        };
        Self {
            pending,
            terminated: false,
            bytes: 0,
            delivering: None,
            held: None,
        }
    }

    /// Show the retained payloads in `line`, the node's line for ingest, from now on.
    pub(super) fn held_in(&mut self, line: &nervix_execution::HeldLine) {
        self.held = Some(line.hold(0));
        self.observe_held();
    }

    fn observe_held(&mut self) {
        if let Some(held) = &mut self.held {
            held.resize(self.bytes.arch_into());
        }
    }

    pub(super) fn charge(&self, bytes: usize) -> usize {
        match &self.pending {
            RetainedIngestQueue::Transport(_) => bytes,
            RetainedIngestQueue::Endpoint(_) => bytes.max(1),
        }
    }

    pub(super) fn endpoint(&mut self) -> &mut EndpointRetainedQueue {
        let RetainedIngestQueue::Endpoint(queue) = &mut self.pending else {
            unreachable!("only an endpoint pause policy retains an endpoint response");
        };
        queue
    }

    /// The bytes this buffer may still admit before it reaches `max_size`.
    ///
    /// Admission is expressed as a remaining budget rather than a projected total so that a
    /// payload is never sized against a sum that could leave `usize`. Saturation is the meaning
    /// here: altering an ingestor may lower `max_size` under an already filled buffer, and such a
    /// buffer has no room left until it drains.
    pub(super) fn remaining_capacity(&self, max_size: usize) -> usize {
        nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "lowering the limit below retained bytes leaves zero admission capacity",
            max_size.saturating_sub(self.bytes)
        )
    }

    /// Whether `payload_bytes` would fit within `max_size` once overflow evicted every payload it
    /// may evict, which is every one but a payload out for delivery.
    pub(super) fn fits_after_eviction(&self, payload_bytes: usize, max_size: usize) -> bool {
        let needed = match self.delivering {
            Some(delivering) => self
                .charge(payload_bytes)
                .checked_add(self.charge(delivering))
                .assured("both operands count bytes of payloads this node holds in memory"),
            None => self.charge(payload_bytes),
        };
        needed <= max_size
    }

    pub(super) fn account(&mut self, payload_bytes: usize) {
        self.bytes = self
            .bytes
            .checked_add(self.charge(payload_bytes))
            .assured("both operands count bytes of payloads this node already holds in memory");
        self.observe_held();
    }

    pub(super) fn admit(&mut self, mut payload: BufferedIngestPayload, payload_bytes: usize) {
        // A payload read whole brings the count of its bytes, which this buffer takes over before
        // it counts the payload among what it retains, so the bytes count once at every moment of
        // the hand-over.
        if let Some(count) = payload.count.take() {
            self.take_over(count);
        }
        self.account(payload_bytes);
        match &mut self.pending {
            RetainedIngestQueue::Transport(pending) => pending.push_back(payload),
            RetainedIngestQueue::Endpoint(queue) => queue.push_immediate(payload),
        }
    }

    /// Takes over `count`, a payload's count in the node's line for ingest, as the count of bytes
    /// this buffer retains: they count on unchanged, and leave with the rest of what it retains.
    fn take_over(&mut self, count: nervix_execution::HeldBytes) {
        let Some(held) = &mut self.held else {
            // A buffer that shows what it retains in no line ends the payload's count with the
            // hand-over, as it counts nothing else it retains.
            drop(count);
            return;
        };
        // A count kept in another line leaves that line as the payload joins this one.
        if let Err(apart) = held.absorb(count) {
            drop(apart);
        }
    }

    pub(super) fn pop_first(&mut self) -> Option<RetainedIngestEntry> {
        match &mut self.pending {
            RetainedIngestQueue::Transport(pending) => {
                pending.pop_front().map(RetainedIngestEntry::Transport)
            }
            RetainedIngestQueue::Endpoint(queue) => queue.pop(),
        }
    }

    pub(super) fn release(&mut self, payload_bytes: usize) {
        self.bytes = self
            .bytes
            .checked_sub(self.charge(payload_bytes))
            .verified("the released payload's bytes were added when it was admitted");
        self.observe_held();
        if self.delivering.is_none()
            && let RetainedIngestQueue::Endpoint(queue) = &mut self.pending
        {
            queue.close_empty_index();
        }
    }

    /// Whether [`Self::take_oldest`] would take a payload out for delivery now.
    pub(super) fn can_take(&self) -> bool {
        self.delivering.is_none() && self.retained_records() > 0
    }

    /// Takes the oldest payload out for delivery, unless one already is.
    pub(super) fn take_oldest(&mut self) -> Option<RetainedIngestEntry> {
        if self.delivering.is_some() {
            return None;
        }
        let entry = self.pop_first()?;
        self.delivering = Some(entry.payload().byte_len());
        Some(entry)
    }

    /// Ends the delivery of the payload out for delivery with the payload leaving, and answers its
    /// bytes, or `None` when this buffer counts no delivery because the ingestor's termination
    /// replaced the buffer that did.
    pub(super) fn finish_delivery(&mut self) -> Option<usize> {
        let bytes = self.delivering.take()?;
        self.release(bytes);
        Some(bytes)
    }

    /// Ends the delivery of the payload out for delivery by putting `payload` back at the front,
    /// unless this buffer counts no delivery, in which case the payload is discarded with the
    /// buffer that counted it.
    pub(super) fn return_delivery(&mut self, payload: RetainedIngestEntry) {
        if self.delivering.take().is_none() {
            return;
        }
        match payload {
            RetainedIngestEntry::Transport(payload) => {
                let RetainedIngestQueue::Transport(pending) = &mut self.pending else {
                    unreachable!("a transport delivery belongs in its transport queue");
                };
                pending.push_front(payload);
            }
            RetainedIngestEntry::Endpoint { id, entry } => {
                self.endpoint().push_awaited(id, entry.payload, entry.reply);
            }
            RetainedIngestEntry::ImmediateEndpoint(payload) => {
                self.endpoint().immediate.push_front(payload)
            }
        }
    }

    /// Every payload this buffer retains, a payload out for delivery included.
    pub(super) fn retained_records(&self) -> usize {
        let pending = match &self.pending {
            RetainedIngestQueue::Transport(queue) => queue.len(),
            RetainedIngestQueue::Endpoint(queue) => queue.len(),
        };
        pending
            .checked_add(usize::from(self.delivering.is_some()))
            .assured("the retained payloads are held in this node's memory")
    }

    pub(super) fn terminated(&self) -> bool {
        self.terminated
    }

    pub(super) fn end(&mut self, end: IngestorQuiesceEnd) {
        self.terminated = true;
        self.bytes = 0;
        self.observe_held();
        self.delivering = None;
        match &mut self.pending {
            RetainedIngestQueue::Transport(queue) => queue.clear(),
            RetainedIngestQueue::Endpoint(queue) => {
                queue.ended = Some(end);
                queue.immediate.clear();
                queue.indexed = None;
            }
        }
    }
}

/// How the delivery of a retained payload ended.
#[derive(Debug)]
pub(super) enum DeliveryEnd {
    /// Its messages were accepted, or its codec rejected it: it leaves the buffer.
    Left,
    /// It could not be delivered now: it goes back to the front of the buffer.
    Returned(RetainedIngestEntry),
}

/// What a buffer does with a payload that does not fit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RetentionOverflow {
    /// Refuse the payload, as an endpoint buffer does: its sender was not answered yet.
    Reject,
    /// Apply the declared `ON OVERFLOW` side.
    Declared(IngestQuiesceOverflow),
}

/// The oldest payload one instance retained, out for delivery.
///
/// The buffer keeps counting the payload, with its bytes, while it is out, and hands out nothing
/// behind it. [`Self::finish`] ends the delivery with the payload leaving the buffer; a delivery
/// dropped before then returns it to the front, so a delivery that was interrupted, refused, or
/// ended with its task leaves the buffer exactly as it was.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the ingestor task delivers one retained payload on each loop turn while its \
                  buffer drains"
    )
)]
pub(in crate::runtime) struct RetainedDelivery<'control> {
    pub(super) control: &'control IngestorQuiesceControl,
    /// Present until [`Self::finish`] takes it or the drop returns it.
    pub(super) payload: Option<RetainedIngestEntry>,
}

impl RetainedDelivery<'_> {
    pub(in crate::runtime) fn payload(&self) -> &BufferedIngestPayload {
        self.payload
            .as_ref()
            .verified("only finishing or dropping the delivery takes its payload")
            .payload()
    }

    pub(in crate::runtime) fn reply(&self) -> Option<&EndpointPauseReply> {
        self.payload
            .as_ref()
            .verified("the delivery owns its payload")
            .reply()
    }

    pub(in crate::runtime) fn is_endpoint(&self) -> bool {
        matches!(
            self.payload,
            Some(RetainedIngestEntry::ImmediateEndpoint(_) | RetainedIngestEntry::Endpoint { .. })
        )
    }

    /// Runs `delivery`, the work that brings the payload to its ingest group, unless `shutdown`
    /// stops the ingestor or the ingestor is quiesced before it completes. Either ends `delivery`
    /// wherever it waits and answers `None`; the payload stays out until the caller ends its
    /// delivery.
    pub(in crate::runtime) async fn run_until_interrupted<T>(
        &self,
        shutdown: &watch::Receiver<bool>,
        delivery: impl Future<Output = T>,
    ) -> Option<T> {
        // A clone watches the stop, so the receiver the caller keeps, and the acknowledgements it
        // hands on, still see the change.
        let mut stopping = shutdown.clone();
        let abandoned = async {
            match self.reply() {
                Some(reply) => reply.wait_for_abandonment().await,
                None => std::future::pending::<()>().await,
            }
        };
        nervix_primitives::select! {
            biased;
            output = delivery => Some(output),
            _ = stopping.wait_for(|stop| *stop) => None,
            () = self.control.wait_until_replay_stops() => None,
            () = abandoned => None,
        }
    }

    /// Ends the delivery with the payload leaving the buffer, and hands it over.
    pub(in crate::runtime) fn finish(mut self) -> BufferedIngestPayload {
        let entry = self.take();
        self.control.end_delivery(DeliveryEnd::Left);
        entry.0
    }

    fn take(&mut self) -> (BufferedIngestPayload, Option<EndpointPauseReply>) {
        let payload = self
            .payload
            .take()
            .verified("only finishing or dropping the delivery takes its payload");
        match payload {
            RetainedIngestEntry::Transport(payload)
            | RetainedIngestEntry::ImmediateEndpoint(payload) => (payload, None),
            RetainedIngestEntry::Endpoint { entry, .. } => (entry.payload, entry.reply),
        }
    }

    pub(in crate::runtime) fn refuse_endpoint(mut self) -> Option<EndpointPauseReply> {
        let (_, reply) = self.take();
        if self.control.end_delivery(DeliveryEnd::Left) {
            self.control.record_dropped(1);
        }
        reply
    }

    pub(in crate::runtime) fn into_endpoint(
        mut self,
        control: &Arc<IngestorQuiesceControl>,
    ) -> OrderedEndpointDelivery {
        let (payload, reply) = self.take();
        OrderedEndpointDelivery {
            payload,
            reply,
            _order: EndpointDeliveryOrder(control.clone()),
        }
    }
}

pub(in crate::runtime) struct OrderedEndpointDelivery {
    pub(in crate::runtime) payload: BufferedIngestPayload,
    pub(in crate::runtime) reply: Option<EndpointPauseReply>,
    _order: EndpointDeliveryOrder,
}

struct EndpointDeliveryOrder(Arc<IngestorQuiesceControl>);

impl Drop for EndpointDeliveryOrder {
    fn drop(&mut self) {
        self.0.end_delivery(DeliveryEnd::Left);
    }
}

impl Drop for RetainedDelivery<'_> {
    fn drop(&mut self) {
        if let Some(payload) = self.payload.take() {
            self.control.end_delivery(DeliveryEnd::Returned(payload));
        }
    }
}

#[cfg(test)]
mod held_tests {
    use super::*;

    /// What `memory` shows for ingest, and in total.
    fn held(memory: &nervix_execution::HeldMemory) -> (u64, u64) {
        let report = memory.report();
        let line = report
            .bytes_of(nervix_models::HeldMemoryHolder::Ingest)
            .expect("a report lists every kind of holder");
        (line, report.total_bytes)
    }

    #[test]
    fn a_paused_ingestor_counts_what_it_retains_before_decoding() {
        let memory = nervix_execution::HeldMemory::new();
        let mut buffer = IngestorQuiesceBuffer::new(false);
        buffer.account(100);
        buffer.held_in(&memory.line(nervix_models::HeldMemoryHolder::Ingest));
        assert_eq!(
            held(&memory),
            (100, 100),
            "payloads held before decoding are the ingestor's own bytes"
        );
        buffer.account(50);
        buffer.release(100);
        assert_eq!(held(&memory), (50, 50));
        buffer.end(IngestorQuiesceEnd::Stopped);
        assert_eq!(held(&memory), (0, 0));
    }

    /// A payload of the 13 bytes `{"user_id":1}`, read whole, that carries the count of its bytes
    /// in `line` its ingestor kept as it read them.
    fn read_whole(line: &nervix_execution::HeldLine) -> BufferedIngestPayload {
        let mut reading = line.hold(13);
        BufferedIngestPayload::batch(
            vec![(
                br#"{"user_id":1}"#.to_vec(),
                BufferedIngestMetadata::without_headers(),
            )],
            Timestamp::from_unix_nanos(1),
        )
        .counted_by(reading.split_off(13))
    }

    /// A quiesce control whose pause `mode` engaged, and whose pause buffer shows what it retains
    /// in `line`, when it has one.
    fn paused_control(
        mode: nervix_models::IngestQuiesceMode,
        line: Option<&nervix_execution::HeldLine>,
    ) -> IngestorQuiesceControl {
        let metrics = RuntimeMetrics::default();
        let labels = metrics.register_ingestor_quiesce(
            &crate::runtime::test_fixtures::domain("default"),
            &crate::runtime::test_fixtures::named("paced_reader"),
            nervix_models::Unit::SINGLE,
            None,
            nervix_models::IngestorEntityKind::Prometheus(
                nervix_models::PrometheusIngestorEntity::Query,
            ),
        );
        let control = IngestorQuiesceControl::held(mode, metrics, labels, line);
        control.engage(IngestorQuiesceCause::EntityHold);
        control
    }

    /// The buffering pause of these tests, which retains up to 1 KiB.
    fn buffering() -> nervix_models::IngestQuiesceMode {
        nervix_models::IngestQuiesceMode::Buffer {
            max_size: "1KiB".to_string(),
            overflow: nervix_models::IngestQuiesceOverflow::DropNewest,
        }
    }

    #[test]
    fn the_buffer_takes_over_the_count_a_payload_read_whole_brings() {
        let memory = nervix_execution::HeldMemory::new();
        let line = memory.line(nervix_models::HeldMemoryHolder::Ingest);
        let mut buffer = IngestorQuiesceBuffer::new(false);
        buffer.held_in(&line);
        let payload = read_whole(&line);
        assert_eq!(
            held(&memory),
            (13, 13),
            "the payload carries its bytes' count"
        );

        buffer.admit(payload, 13);
        assert_eq!(
            held(&memory),
            (13, 13),
            "the buffer counts the bytes it took the count of once"
        );
        let delivery = buffer
            .take_oldest()
            .expect("the buffer retains the payload");
        assert_eq!(
            held(&memory),
            (13, 13),
            "a payload out for delivery counts in its buffer until its delivery ends"
        );
        drop(delivery);
        assert_eq!(buffer.finish_delivery(), Some(13));
        assert_eq!(held(&memory), (0, 0));
    }

    #[test]
    fn a_count_kept_in_another_line_leaves_it_as_the_buffer_takes_the_payload() {
        let buffers = nervix_execution::HeldMemory::new();
        let readers = nervix_execution::HeldMemory::new();
        let mut buffer = IngestorQuiesceBuffer::new(false);
        buffer.held_in(&buffers.line(nervix_models::HeldMemoryHolder::Ingest));
        let payload = read_whole(&readers.line(nervix_models::HeldMemoryHolder::Ingest));

        buffer.admit(payload, 13);
        assert_eq!(held(&buffers), (13, 13));
        assert_eq!(held(&readers), (0, 0));
    }

    #[test]
    fn a_buffer_that_shows_nothing_ends_the_count_of_a_payload_it_retains() {
        let memory = nervix_execution::HeldMemory::new();
        let control = paused_control(buffering(), None);
        let intake = control.intake(
            read_whole(&memory.line(nervix_models::HeldMemoryHolder::Ingest)),
            false,
        );
        assert!(
            matches!(intake, IngestorQuiesceIntake::Buffered),
            "{intake:?}"
        );
        assert_eq!(held(&memory), (0, 0));
    }

    #[test]
    fn a_payload_a_pause_drops_gives_its_count_back_at_once() {
        let memory = nervix_execution::HeldMemory::new();
        let line = memory.line(nervix_models::HeldMemoryHolder::Ingest);
        let control = paused_control(nervix_models::IngestQuiesceMode::Drop, Some(&line));
        let intake = control.intake(read_whole(&line), false);
        assert!(
            matches!(intake, IngestorQuiesceIntake::Dropped),
            "{intake:?}"
        );
        assert_eq!(held(&memory), (0, 0));
    }

    #[test]
    fn a_payload_a_suspension_lets_through_carries_its_count_until_it_ends() {
        let memory = nervix_execution::HeldMemory::new();
        let line = memory.line(nervix_models::HeldMemoryHolder::Ingest);
        let control = paused_control(nervix_models::IngestQuiesceMode::Suspend, Some(&line));
        let IngestorQuiesceIntake::Dispatch(payload) = control.intake(read_whole(&line), false)
        else {
            panic!("a suspension lets a payload in hand dispatch");
        };
        assert_eq!(
            held(&memory),
            (13, 13),
            "the payload counts while it waits to be decoded"
        );
        drop(payload);
        assert_eq!(held(&memory), (0, 0));
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod next_copy_tests {
    use nervix_models::IngestQuiesceMode;

    use super::*;
    use crate::runtime::{
        Runtime,
        test_fixtures::{domain, named, test_ingestor_quiesce_control},
    };

    /// The control of an ingestor that declares `mode`, which nothing pauses.
    fn open_control(mode: IngestQuiesceMode) -> Arc<IngestorQuiesceControl> {
        test_ingestor_quiesce_control(
            &Runtime::default(),
            &domain("default"),
            &named("readings"),
            mode,
        )
    }

    /// A mode that buffers two payloads of [`payload`].
    fn buffering_two(overflow: IngestQuiesceOverflow) -> IngestQuiesceMode {
        IngestQuiesceMode::Buffer {
            max_size: "2B".to_string(),
            overflow,
        }
    }

    /// A payload of the one byte `value`.
    fn payload(value: u8) -> BufferedIngestPayload {
        BufferedIngestPayload::batch(
            vec![(vec![value], BufferedIngestMetadata::without_headers())],
            Timestamp::from_unix_nanos(1),
        )
    }

    /// Everything `control` retains, in the order a copy of its unit delivers it.
    fn delivered(control: &IngestorQuiesceControl) -> Vec<Vec<u8>> {
        let mut delivered = Vec::new();
        while let Some(delivery) = control.take_buffered() {
            delivered.push(delivery.finish().payload().to_vec());
        }
        delivered
    }

    /// No pause is in force as the copy stops, and yet what it has in hand is retained as a pause
    /// would retain it: behind what an earlier one kept, and by the declared bound and overflow.
    #[test]
    fn a_buffering_mode_takes_over_what_a_stopping_copy_has_in_hand() {
        for (overflow, kept) in [
            (IngestQuiesceOverflow::DropOldest, [vec![2], vec![3]]),
            (IngestQuiesceOverflow::DropNewest, [vec![1], vec![2]]),
        ] {
            let control = open_control(buffering_two(overflow));
            control.engage(IngestorQuiesceCause::EntityHold);
            let paused = control.intake(payload(1), false);
            assert!(
                matches!(paused, IngestorQuiesceIntake::Buffered),
                "{paused:?}"
            );
            control.release(IngestorQuiesceCause::EntityHold);

            for value in [2, 3] {
                let left = control.retain_for_next_copy(payload(value));
                assert!(
                    !matches!(left, IngestorQuiesceIntake::Dispatch(_)),
                    "{left:?}"
                );
            }
            assert!(!control.is_quiesced(), "nothing pauses the unit");
            assert_eq!(control.counters().dropped_total, 1, "{overflow:?}");
            assert_eq!(delivered(&control), kept, "{overflow:?}");
        }
    }

    /// The copy keeps what it has in hand where no pause would retain it: under a mode that buffers
    /// nothing, and while a reason holds under which no mode buffers.
    #[test]
    fn a_stopping_copy_keeps_what_no_pause_would_retain() {
        let mut controls = vec![
            open_control(IngestQuiesceMode::Suspend),
            open_control(IngestQuiesceMode::Drop),
        ];
        for cause in [
            IngestorQuiesceCause::Shutdown,
            IngestorQuiesceCause::OwnershipHandoff,
            IngestorQuiesceCause::DomainStop,
            IngestorQuiesceCause::MemoryPressure,
        ] {
            let control = open_control(buffering_two(IngestQuiesceOverflow::DropOldest));
            control.engage(cause);
            controls.push(control);
        }
        for control in controls {
            let left = control.retain_for_next_copy(payload(1));
            assert!(
                matches!(left, IngestorQuiesceIntake::Dispatch(_)),
                "{:?}: {left:?}",
                control.cause()
            );
            assert_eq!(control.counters(), IngestorQuiesceCounters::default());
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod held_shuttle_checks {
    use nervix_model_harness::shuttle::check_interleavings;
    use nervix_models::{IngestQuiesceMode, IngestQuiesceOverflow};
    use nervix_primitives::thread;

    use super::*;
    use crate::runtime::test_fixtures::{domain, named};

    /// The bytes of the one message the model's ingestor read whole.
    const READ: usize = 13;

    /// How many times the observer reads the node's held memory while the message is handed over.
    const OBSERVATIONS: usize = 3;

    /// What `memory` shows for ingest, and in total.
    fn held(memory: &nervix_execution::HeldMemory) -> (u64, u64) {
        let report = memory.report();
        let line = report
            .bytes_of(nervix_models::HeldMemoryHolder::Ingest)
            .assured("a report lists every kind of holder");
        (line, report.total_bytes)
    }

    /// A paced ingestor read one message whole, and its poll's hold counts the message's bytes. It
    /// hands the message to its quiesce control while a pause that retains payloads holds it, as a
    /// poll's intake does, and a reader on another thread, as a metrics scrape is, reads the node's
    /// held memory meanwhile: at every moment, the line for ingest and the total count the
    /// message's bytes exactly once, before, during and after the pause buffer takes it.
    fn a_retained_payload_counts_once_while_it_is_handed_over() {
        let memory = nervix_execution::HeldMemory::new();
        let line = memory.line(nervix_models::HeldMemoryHolder::Ingest);
        // A whole runtime is far heavier than one execution of this model needs, so the control
        // takes the metrics it records into directly.
        let metrics = RuntimeMetrics::default();
        let labels = metrics.register_ingestor_quiesce(
            &domain("default"),
            &named("paced_reader"),
            nervix_models::Unit::SINGLE,
            None,
            nervix_models::IngestorEntityKind::Prometheus(
                nervix_models::PrometheusIngestorEntity::Query,
            ),
        );
        let control = IngestorQuiesceControl::held(
            IngestQuiesceMode::Buffer {
                max_size: "1KiB".to_string(),
                overflow: IngestQuiesceOverflow::DropNewest,
            },
            metrics,
            labels,
            Some(&line),
        );
        control.engage(IngestorQuiesceCause::EntityHold);
        let mut reading = line.hold(READ.arch_into());
        let observer = thread::spawn({
            let memory = memory.clone();
            move || {
                for _ in 0..OBSERVATIONS {
                    assert_eq!(
                        held(&memory),
                        (13, 13),
                        "the message's bytes count once in the line for ingest and in the total"
                    );
                }
            }
        });

        // As a poll's intake does, the payload takes the message's count off the poll's hold and
        // carries it into the control.
        let payload = BufferedIngestPayload::batch(
            vec![(vec![b'x'; READ], BufferedIngestMetadata::without_headers())],
            Timestamp::from_unix_nanos(1),
        )
        .counted_by(reading.split_off(READ.arch_into()));
        let intake = control.intake(payload, false);
        drop(reading);
        assert!(
            matches!(intake, IngestorQuiesceIntake::Buffered),
            "the pause retains the message: {intake:?}"
        );
        observer.join().assured(
            "Shuttle fails the whole execution when a model thread panics, so no join observes one",
        );
        assert_eq!(
            held(&memory),
            (13, 13),
            "the pause buffer holds the message's bytes, and they count once"
        );
    }

    /// A payload a pause retains counts once in the node's held memory at every moment of its
    /// hand-over to the pause buffer, as another thread reads it.
    #[test]
    fn shuttle_a_retained_payload_counts_once_at_every_moment_of_its_hand_over() {
        check_interleavings(a_retained_payload_counts_once_while_it_is_handed_over);
    }
}
