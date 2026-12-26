//! How the records of a batch's parts add up to the records of the batch.
//!
//! Layer: test harness.
//! - **Owns.** Generated batches that a node sends in as many rows at once as it can follow, the
//!   order and the way in which their rows are answered, and what each part takes meanwhile.
//! - **Depends on.** The production registry, its record sizes, the relay memory class and the
//!   acknowledgement roots.
//! - **Must not know.** What a row holds, how a part is encoded, or what else its delivery takes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroUsize;

use futures_util::FutureExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::Entropy;
use nervix_execution::{Executor, MemoryClass};
use nervix_models::ClusterNodeName;
use nonzero_ext::nonzero;

use super::{DeliveryRow, RecordsReturn, RemoteDispatchRegistry, TestMembership};
use crate::runtime_ack::{AckCompletion, AckOutcome, AckSet};

const CASE_BYTES: usize = 256;
const MOST_ROWS: NonZeroUsize = nonzero!(32usize);
const MOST_RECEIVERS: NonZeroUsize = nonzero!(3usize);
/// The longest name the generated receivers have after the letters that tell them apart.
const LONGEST_NAME: usize = 40;
/// The process epoch of the receiver runs that admit the generated records.
const RECEIVER_RUN: u64 = 3;

/// How one record ends.
#[derive(Debug, Clone, Copy)]
enum RecordEnd {
    /// Its receiver reports the row done.
    Acknowledged,
    /// Its receiver reports the row refused.
    Refused,
    /// No receiver admitted it, and the delivery that carries the row next decides it.
    Released,
}

/// A row that waits for one receiver's answer.
struct WaitingRow {
    id: u64,
    completion: AckCompletion,
}

/// A generated batch on its way to its receivers.
struct PartsCase<'bytes> {
    entropy: Entropy<'bytes>,
    registry: RemoteDispatchRegistry,
    executor: Executor,
    receivers: Vec<ClusterNodeName>,
    /// Which of the batch's rows wait for an acknowledgement.
    waiting: Vec<bool>,
    /// The bytes the records of one delivery to every receiver may take together.
    room: u64,
}

impl<'bytes> PartsCase<'bytes> {
    fn new(bytes: &'bytes [u8]) -> Self {
        // Even a direct corpus replay cannot exceed the registered case budget.
        let mut entropy = Entropy::new(&bytes[..bytes.len().min(CASE_BYTES)]);
        let receivers: Vec<_> = (0..entropy.positive_count(MOST_RECEIVERS))
            .map(|receiver| {
                let name = format!("n{receiver}{}", "x".repeat(entropy.count(LONGEST_NAME)));
                ClusterNodeName::parse(&name).assured("a generated name is a node name")
            })
            .collect();
        let rows = entropy.positive_count(MOST_ROWS);
        let mut waiting = Vec::with_capacity(rows);
        while waiting.len() < rows {
            let eight = entropy.byte();
            let left = rows - waiting.len();
            waiting.extend((0..left.min(8)).map(|row| (eight >> row) & 1 == 1));
        }
        // The room for the records of some rows, and some more that is not enough for another one.
        let row: u64 = receivers.iter().map(Self::row_bytes).sum();
        let beside_rows = Self::cohort_bytes() * widened(receivers.len());
        let followed = widened(entropy.positive_count(MOST_ROWS));
        let room = beside_rows + followed * row + entropy.up_to(row - 1);
        Self {
            entropy,
            registry: RemoteDispatchRegistry::new(MOST_RECEIVERS.get()),
            executor: Executor::default(),
            receivers,
            waiting,
            room,
        }
    }

    /// What one row's record takes, stated apart from the code that sizes it.
    fn row_bytes(receiver: &ClusterNodeName) -> u64 {
        Self::cohort_bytes() + widened(receiver.as_str().len())
    }

    /// What a delivery with records takes beside them.
    fn cohort_bytes() -> u64 {
        widened(std::mem::size_of::<DeliveryRow>())
    }

    fn reserved(&self) -> u64 {
        self.executor.memory(MemoryClass::Relay).reserved_bytes
    }

    /// The bytes the records of the rows `waiting` describes take for every receiver together.
    fn record_bytes(&self, waiting: &[bool]) -> u64 {
        self.receivers
            .iter()
            .map(|receiver| {
                let acks: Vec<_> = waiting
                    .iter()
                    .map(|waits| {
                        if *waits {
                            AckSet::root().0
                        } else {
                            AckSet::empty()
                        }
                    })
                    .collect();
                let bytes = RemoteDispatchRegistry::record_storage_bytes(receiver, &acks)
                    .assured("one delivery numbers the generated rows");
                bytes.unwrap_or(0)
            })
            .sum()
    }

    /// The rows this node follows at once are the most whose records fit in its room.
    fn rows_at_once(&self) -> NonZeroUsize {
        let rows = RemoteDispatchRegistry::rows_recorded_within(&self.receivers, self.room);
        assert!(self.record_bytes(&vec![true; rows]) <= self.room);
        assert!(self.record_bytes(&vec![true; rows + 1]) > self.room);
        NonZeroUsize::new(rows).assured("the generated room holds the records of a row")
    }

    /// Sends the batch in parts of as many rows as its node can follow, and has every row of a part
    /// answered before the next one goes.
    fn run(mut self) {
        let rows_at_once = self.rows_at_once();
        let batch = std::mem::take(&mut self.waiting);
        let whole_batch = self.record_bytes(&batch);
        let row: u64 = self.receivers.iter().map(Self::row_bytes).sum();
        let beside_rows = Self::cohort_bytes() * widened(self.receivers.len());

        let mut in_parts = 0;
        let mut parts_with_records = 0;
        let mut rows_without_records = 0;
        for part in batch.chunks(rows_at_once.get()) {
            let bytes = self.follow(part);
            assert!(bytes <= self.room, "a part finds room for its records");
            in_parts += bytes;
            if bytes > 0 {
                parts_with_records += 1;
            } else {
                rows_without_records += widened(part.len());
            }
        }
        // Each part that has records keeps what a delivery keeps beside them, and a part whose rows
        // nobody waits for keeps nothing at all.
        let mut expected = whole_batch;
        if parts_with_records > 0 {
            expected += beside_rows * (parts_with_records - 1);
            expected -= row * rows_without_records;
        }
        assert_eq!(in_parts, expected);
    }

    /// Stores the records of the rows `part` describes for every receiver, answers them all in a
    /// generated order and returns the bytes they took.
    fn follow(&mut self, part: &[bool]) -> u64 {
        assert_eq!(self.reserved(), 0, "the part before this one took its room");
        let bytes = self.record_bytes(part);
        let mut deliveries = Vec::new();
        for receiver in self.receivers.clone() {
            let (acks, completions): (Vec<_>, Vec<_>) = part
                .iter()
                .map(|waits| {
                    if *waits {
                        let (acks, completion) = AckSet::root();
                        (acks, Some(completion))
                    } else {
                        (AckSet::empty(), None)
                    }
                })
                .unzip();
            let registrations = self
                .registry
                .register_acks(&self.executor, receiver, acks)
                .assured("the registry has a position for every receiver");
            let mut rows = Vec::new();
            for (id, completion) in registrations.into_iter().zip(completions) {
                match (id, completion) {
                    (Some(id), Some(completion)) => rows.push(WaitingRow { id, completion }),
                    (None, None) => {}
                    (id, _) => panic!("only a row that waits has a record, not {id:?}"),
                }
            }
            deliveries.push(rows);
        }
        assert_eq!(
            self.reserved(),
            bytes,
            "the records take what they were sized"
        );
        for rows in deliveries {
            self.answer(rows);
        }
        assert_eq!(self.reserved(), 0, "the part gives back all it took");
        bytes
    }

    /// Answers the records of one delivery in a generated order. The delivery asks for their return
    /// at some moment and learns of it with the last answer, or at once when it asks after it. Until
    /// then the registry tells it how many of them are out.
    fn answer(&mut self, mut rows: Vec<WaitingRow>) {
        let Some(first) = rows.first() else {
            return;
        };
        let asked_with = first.id;
        let held = self.reserved();
        let asked_after = self.entropy.count(rows.len());
        let mut returning: Option<RecordsReturn> = None;
        let mut answered = 0;
        while let Some(left) = NonZeroUsize::new(rows.len()) {
            if answered == asked_after {
                let records = self
                    .registry
                    .records_return(asked_with)
                    .assured("records that nobody answered have not returned");
                returning = Some(records);
            }
            assert_eq!(self.reserved(), held, "records return all at once");
            if let Some(records) = &mut returning {
                let returned = records.returned().now_or_never();
                assert_eq!(returned, None, "a record is still held");
                assert_eq!(self.registry.records_out(records), left.get());
            }
            let row = rows.swap_remove(self.entropy.index(left));
            self.end(row);
            answered += 1;
        }
        match returning {
            Some(mut records) => {
                assert_eq!(records.returned().now_or_never(), Some(()));
                assert_eq!(self.registry.records_out(&records), 0);
            }
            None => assert!(self.registry.records_return(asked_with).is_none()),
        }
        assert!(
            self.reserved() < held,
            "the last answer returns the records"
        );
    }

    /// Ends one record in a generated way, and holds its row to the outcome that way gives it.
    fn end(&mut self, row: WaitingRow) {
        let WaitingRow { id, completion } = row;
        let expected = match self.entropy.pick([
            RecordEnd::Acknowledged,
            RecordEnd::Refused,
            RecordEnd::Released,
        ]) {
            RecordEnd::Acknowledged => {
                self.registry.admit_ack(id, RECEIVER_RUN);
                assert!(self.registry.resolve_ack(id, AckOutcome::Ack));
                AckOutcome::Ack
            }
            RecordEnd::Refused => {
                let refused = AckOutcome::NoAck("the receiver refused the row".to_string());
                assert!(self.registry.resolve_ack(id, refused.clone()));
                refused
            }
            RecordEnd::Released => {
                self.registry.release_ack(id);
                AckOutcome::Ack
            }
        };
        assert_eq!(completion.wait().now_or_never(), Some(expected));
        assert!(
            !self.registry.resolve_ack(id, AckOutcome::Ack),
            "a row is answered once"
        );
    }
}

fn widened(count: usize) -> u64 {
    u64::try_from(count).assured("a generated count fits in u64")
}

/// A batch goes to its receivers in parts of as many rows as its node can follow. As many rows go
/// at once as have room for every receiver's records, and one row more would have none. The parts'
/// records together take what the whole batch's would, and what a delivery keeps beside its records
/// once more for each further part. Every row that waits has one record in one part, and a part's
/// records return with the last of them, however each ended and whenever their return was asked for.
#[test]
fn bolero_the_records_of_a_batchs_parts_add_up_to_those_of_the_batch() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|bytes: &[u8]| PartsCase::new(bytes).run());
}

/// Records return to a delivery that waits for them when their receiver's run ends or their registry
/// shuts down, as they do when every row is answered.
#[test]
fn records_return_when_a_sweep_or_a_shutdown_ends_the_last_of_them() {
    records_return_however_they_end();
}

/// The diagnostic process of the acknowledgement sweeps runs it too, over the tracked position
/// guard that a delivery takes to ask for the return of its records.
pub(in crate::runtime) fn records_return_however_they_end() {
    let membership = TestMembership::default();
    let receiver = ClusterNodeName::parse("node-2").assured("the fixture names a node");
    membership.replace_run(&receiver, RECEIVER_RUN);
    let sweep = |registry: &RemoteDispatchRegistry| {
        registry.sweep_pending_acks_once(&membership);
    };
    let ends: [&dyn Fn(&RemoteDispatchRegistry); 2] = [&sweep, &RemoteDispatchRegistry::shutdown];
    for end in ends {
        let registry = RemoteDispatchRegistry::new(1);
        let executor = Executor::default();
        let (acks, completions): (Vec<_>, Vec<_>) = (0..3).map(|_| AckSet::root()).unzip();
        let ids: Vec<_> = registry
            .register_acks(&executor, receiver.clone(), acks)
            .assured("the fixture has a free position")
            .into_iter()
            .flatten()
            .collect();
        for id in &ids {
            registry.admit_ack(*id, RECEIVER_RUN);
        }
        let mut records = registry
            .records_return(ids[0])
            .assured("three records are held");
        assert!(registry.resolve_ack(ids[0], AckOutcome::Ack));
        assert_eq!(records.returned().now_or_never(), None);
        assert_eq!(registry.records_out(&records), 2);

        end(&registry);
        assert_eq!(records.returned().now_or_never(), Some(()));
        assert_eq!(registry.records_out(&records), 0);
        assert_eq!(executor.memory(MemoryClass::Relay).reserved_bytes, 0);
        let outcomes = completions
            .into_iter()
            .map(|completion| completion.wait().now_or_never())
            .collect::<Vec<_>>();
        assert!(matches!(
            outcomes[..],
            [
                Some(AckOutcome::Ack),
                Some(AckOutcome::NoAck(_)),
                Some(AckOutcome::NoAck(_))
            ]
        ));
    }
}
