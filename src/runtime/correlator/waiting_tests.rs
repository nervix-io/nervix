//! How a correlator branch pairs records by key, keeps the others waiting and times them out.

use std::collections::BTreeMap;

use futures_util::FutureExt as _;
use nervix_models::CorrelatorMatchPolicy;
use nervix_primitives::sync::Arc;

use super::*;
use crate::{
    runtime::state_memory,
    runtime_ack::{AckCompletion, AckOutcome, AckProgress, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// The key of `parts`.
fn key(parts: Vec<ReorderKeyPart>) -> CorrelationKeyValue {
    CorrelationKeyValue::new(parts)
}

/// A key of one text field.
fn text_key(value: &str) -> CorrelationKeyValue {
    key(vec![ReorderKeyPart::Utf8(value.to_owned())])
}

/// A record of identity `id`, arriving at `received_at`, with the completion its source observes.
fn arriving(id: u32, received_at: Timestamp) -> (CorrelatorPendingMessage, AckCompletion) {
    let (acks, completion) = AckSet::root();
    (arriving_with(id, received_at, acks), completion)
}

/// A record of identity `id`, arriving at `received_at` with `acks`.
fn arriving_with(id: u32, received_at: Timestamp, acks: AckSet) -> CorrelatorPendingMessage {
    CorrelatorPendingMessage::arriving(
        received_at,
        RelayMessage {
            key: None,
            record: test_runtime_row([("id".to_string(), RuntimeValue::U32(id))]),
            acks,
        },
        Arc::new(CorrelatorSideInputs::default()),
    )
}

/// The identity a record carries in its `id` field.
fn identity(pending: &CorrelatorPendingMessage) -> u32 {
    let Some(RuntimeValue::U32(id)) = row_value(&pending.message.record, "id") else {
        panic!("every record of these tests carries its identity");
    };
    id
}

fn identities(waiting: Vec<&CorrelatorPendingMessage>) -> Vec<u32> {
    waiting.into_iter().map(identity).collect()
}

/// Whether the record behind `completion` has been answered, read without waiting: a record that
/// still waits for its partner only reports that it is alive.
fn answered(completion: &mut AckCompletion) -> bool {
    loop {
        match completion.wait_for_progress().now_or_never() {
            None => return false,
            Some(AckProgress::Alive) => {}
            Some(AckProgress::Complete(_)) => return true,
        }
    }
}

fn at(nanos: i64) -> Timestamp {
    Timestamp::from_unix_nanos(nanos)
}

#[test]
fn an_arrival_pairs_only_with_records_waiting_under_an_equal_key_and_acknowledges_the_others() {
    for (policy, partner, other) in [
        (CorrelatorMatchPolicy::Earliest, 1, 3),
        (CorrelatorMatchPolicy::Latest, 3, 1),
    ] {
        let mut state = CorrelatorBranchState::default();
        let mut completions = BTreeMap::new();
        for (id, order) in [(1, "o1"), (2, "o2"), (3, "o1"), (4, "o3")] {
            let (pending, completion) = arriving(id, at(0));
            state.wait_on(CorrelatorSide::Left, text_key(order), pending);
            completions.insert(id, completion);
        }
        let (payment, mut payment_completion) = arriving(10, at(1));

        let (left, right) = state
            .correlate(CorrelatorSide::Right, policy, text_key("o1"), payment)
            .expect("two orders wait under the payment's key");

        assert_eq!(
            (identity(&left), identity(&right)),
            (partner, 10),
            "{policy:?}"
        );
        let other_completion = completions.remove(&other).expect("the other match waited");
        assert_eq!(
            other_completion.wait().now_or_never(),
            Some(AckOutcome::Ack),
            "the other order of the key leaves with the pair and is acknowledged"
        );
        assert_eq!(
            identities(state.waiting(CorrelatorSide::Left)),
            vec![2, 4],
            "orders waiting under other keys stay, in the order they arrived"
        );
        assert_eq!(state.waiting_records(), 2);
        let mut partner_completion = completions.remove(&partner).expect("the partner waited");
        assert!(
            !answered(&mut partner_completion) && !answered(&mut payment_completion),
            "a pair's records are answered by its routes"
        );
    }
}

#[test]
fn a_record_without_an_equal_key_waits_under_its_own_and_null_and_list_parts_compare_exactly() {
    let mut state = CorrelatorBranchState::default();
    let null_ref = || {
        key(vec![
            ReorderKeyPart::Utf8("north".to_owned()),
            ReorderKeyPart::Null,
        ])
    };
    let trail = |values: Vec<Vec<i64>>| {
        key(vec![ReorderKeyPart::List(
            values
                .into_iter()
                .map(|inner| {
                    ReorderKeyPart::List(inner.into_iter().map(ReorderKeyPart::Int64).collect())
                })
                .collect(),
        )])
    };
    for (id, waiting) in [
        (1, null_ref()),
        (2, trail(vec![vec![1, 2], vec![3]])),
        (3, trail(vec![])),
    ] {
        let (pending, _completion) = arriving(id, at(0));
        assert!(
            state
                .correlate(
                    CorrelatorSide::Left,
                    CorrelatorMatchPolicy::Earliest,
                    waiting,
                    pending
                )
                .is_none(),
            "nothing waits on the right yet"
        );
    }
    // A present value meets no NULL, and a permuted, shorter or changed list meets no list.
    for (id, unequal) in [
        (
            10,
            key(vec![
                ReorderKeyPart::Utf8("north".to_owned()),
                ReorderKeyPart::Utf8("r1".to_owned()),
            ]),
        ),
        (
            11,
            key(vec![
                ReorderKeyPart::Utf8("south".to_owned()),
                ReorderKeyPart::Null,
            ]),
        ),
        (12, trail(vec![vec![3], vec![1, 2]])),
        (13, trail(vec![vec![1, 2]])),
        (14, trail(vec![vec![1, 9], vec![3]])),
    ] {
        let (pending, _completion) = arriving(id, at(0));
        assert!(
            state
                .correlate(
                    CorrelatorSide::Right,
                    CorrelatorMatchPolicy::Earliest,
                    unequal,
                    pending
                )
                .is_none(),
            "record {id} waits under its own key"
        );
    }
    assert_eq!(
        identities(state.waiting(CorrelatorSide::Left)),
        vec![1, 2, 3]
    );
    assert_eq!(
        identities(state.waiting(CorrelatorSide::Right)),
        vec![10, 11, 12, 13, 14]
    );

    // Two NULLs of the same tenant are equal, as are two equal nested lists and two empty lists.
    for (id, equal, partner) in [
        (20, null_ref(), 1),
        (21, trail(vec![vec![1, 2], vec![3]]), 2),
        (22, trail(vec![]), 3),
    ] {
        let (pending, _completion) = arriving(id, at(0));
        let (left, right) = state
            .correlate(
                CorrelatorSide::Right,
                CorrelatorMatchPolicy::Earliest,
                equal,
                pending,
            )
            .unwrap_or_else(|| panic!("record {id} meets record {partner}"));
        assert_eq!((identity(&left), identity(&right)), (partner, id));
    }
    assert!(state.waiting(CorrelatorSide::Left).is_empty());
}

#[test]
fn records_time_out_side_by_side_in_arrival_order_across_their_keys() {
    let mut state = CorrelatorBranchState::default();
    for (side, id, order, received) in [
        (CorrelatorSide::Right, 1, "o1", 0),
        (CorrelatorSide::Left, 2, "o2", 5),
        (CorrelatorSide::Right, 3, "o3", 1),
        (CorrelatorSide::Right, 4, "o1", 9),
        (CorrelatorSide::Left, 5, "o2", 2),
        (CorrelatorSide::Left, 6, "o4", 1),
    ] {
        let (pending, _completion) = arriving(id, at(received));
        state.wait_on(side, text_key(order), pending);
    }
    assert_eq!(state.next_timeout(Duration::from_nanos(10)), Some(at(10)));

    let timed_out = state.take_timed_out(Duration::from_nanos(10), at(12));

    let observed = timed_out
        .iter()
        .map(|(side, message)| {
            let Some(RuntimeValue::U32(id)) = row_value(&message.record, "id") else {
                panic!("a timed-out record keeps its identity");
            };
            (*side, id)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        observed,
        vec![
            (CorrelatorSide::Left, 5),
            (CorrelatorSide::Left, 6),
            (CorrelatorSide::Right, 1),
            (CorrelatorSide::Right, 3),
        ],
        "left first, each side in the order its records arrived, whatever key they waited under"
    );
    assert_eq!(identities(state.waiting(CorrelatorSide::Left)), vec![2]);
    assert_eq!(identities(state.waiting(CorrelatorSide::Right)), vec![4]);
    assert_eq!(state.next_timeout(Duration::from_nanos(10)), Some(at(15)));

    // The key a timed-out record left behind still pairs the record that waits under it.
    let (order, _completion) = arriving(7, at(13));
    let (left, right) = state
        .correlate(
            CorrelatorSide::Left,
            CorrelatorMatchPolicy::Earliest,
            text_key("o1"),
            order,
        )
        .expect("record 4 still waits under o1");
    assert_eq!((identity(&left), identity(&right)), (7, 4));
    let released = state.release_all();
    assert_eq!(released.iter().map(identity).collect::<Vec<_>>(), vec![2]);
    assert_eq!(state.waiting_records(), 0);
    assert_eq!(state.next_timeout(Duration::from_nanos(10)), None);
}

#[test]
fn a_key_is_charged_once_while_records_wait_under_it_and_released_when_they_leave() {
    let runtime = Runtime::new();
    let line = state_memory::line(runtime.executor());
    let mut state = CorrelatorBranchState::counted(&line);
    let empty = state.pending_storage_bytes();
    let long = "k".repeat(4096);
    for id in [1, 2, 3] {
        let (pending, _completion) = arriving(id, at(0));
        state.wait_on(CorrelatorSide::Left, text_key(&long), pending);
    }
    let charged = state.retained_key_bytes();
    assert!(charged >= 4096, "the key's text is charged: {charged}");
    assert_eq!(
        charged,
        text_key(&long).state_allocation_bytes(),
        "three records under one key keep one copy of it"
    );
    assert!(runtime.held_memory_report().total_bytes >= charged);
    assert!(state.pending_storage_bytes() > empty);

    let (payment, _completion) = arriving(4, at(0));
    state
        .correlate(
            CorrelatorSide::Right,
            CorrelatorMatchPolicy::Earliest,
            text_key(&long),
            payment,
        )
        .expect("the payment meets the orders");
    assert_eq!(state.retained_key_bytes(), 0);
    assert_eq!(state.waiting_records(), 0);
    drop(state);
    assert_eq!(runtime.held_memory_report().total_bytes, 0);
}

#[test]
fn a_branch_owes_an_answer_until_no_record_with_a_source_waits() {
    let mut state = CorrelatorBranchState::default();
    for (id, side) in (1..).zip(CorrelatorSide::BOTH) {
        let nobodys = arriving_with(id, at(0), AckSet::empty());
        state.wait_on(side, text_key("o1"), nobodys);
    }
    assert!(
        !state.owes_an_answer(),
        "nobody waits for a record of a DETACHED input"
    );

    let (pending, _source) = arriving(3, at(0));
    state.wait_on(CorrelatorSide::Right, text_key("o2"), pending);
    assert!(state.owes_an_answer());
    let timed_out = state.take_timed_out(Duration::from_nanos(10), at(10));
    assert_eq!(timed_out.len(), 3);
    assert!(!state.owes_an_answer(), "every record timed out");

    for id in [4, 5] {
        let (pending, _source) = arriving(id, at(10));
        state.wait_on(CorrelatorSide::Left, text_key("o1"), pending);
    }
    let (partner, _source) = arriving(6, at(10));
    let pair = state.correlate(
        CorrelatorSide::Right,
        CorrelatorMatchPolicy::Earliest,
        text_key("o1"),
        partner,
    );
    assert!(pair.is_some());
    assert!(
        !state.owes_an_answer(),
        "one match left with the pair and the other one was acknowledged"
    );

    let (pending, _source) = arriving(7, at(10));
    state.wait_on(CorrelatorSide::Left, text_key("o1"), pending);
    assert_eq!(state.release_all().len(), 1);
    assert!(!state.owes_an_answer(), "the branch let go of every record");
}

/// One step of an arrival sequence.
#[derive(Debug, Clone, Copy)]
enum Step {
    /// A record arrives on `side` under one of four keys and settles by `policy`.
    Arrive {
        side: CorrelatorSide,
        key: u8,
        policy: CorrelatorMatchPolicy,
    },
    /// A record arrives whose key could not be computed: it is refused before the waiting state.
    Fail,
    /// The domain clock moves on by `nanos`, and the records that waited `MAX TIME` leave.
    Advance { nanos: i64 },
}

impl Step {
    fn of(script: u8, detail: u8) -> Self {
        let side = if script & 1 == 0 {
            CorrelatorSide::Left
        } else {
            CorrelatorSide::Right
        };
        match script >> 6 {
            0 => Self::Fail,
            1 => Self::Advance {
                nanos: i64::from(detail % 8),
            },
            _ => Self::Arrive {
                side,
                key: detail % 4,
                policy: if script & 2 == 0 {
                    CorrelatorMatchPolicy::Earliest
                } else {
                    CorrelatorMatchPolicy::Latest
                },
            },
        }
    }
}

/// The reference of a correlator branch: each side's waiting records with their keys and arrival
/// times, in the order they arrived.
#[derive(Debug, Default)]
struct Reference {
    left: Vec<(u32, u8, i64)>,
    right: Vec<(u32, u8, i64)>,
}

/// What the reference expects of one arrival: its pair and the other matches it acknowledges, or
/// that it waits.
#[derive(Debug, PartialEq, Eq)]
enum Expected {
    Paired {
        left: u32,
        right: u32,
        acknowledged: Vec<u32>,
    },
    Waiting,
}

impl Reference {
    fn side(&mut self, side: CorrelatorSide) -> &mut Vec<(u32, u8, i64)> {
        match side {
            CorrelatorSide::Left => &mut self.left,
            CorrelatorSide::Right => &mut self.right,
        }
    }

    fn arrive(
        &mut self,
        side: CorrelatorSide,
        key: u8,
        policy: CorrelatorMatchPolicy,
        record: u32,
        now: i64,
    ) -> Expected {
        let opposite = self.side(side.opposite());
        let mut matched = Vec::new();
        let mut remaining = Vec::new();
        for waiting in opposite.iter().copied() {
            if waiting.1 == key {
                matched.push(waiting);
            } else {
                remaining.push(waiting);
            }
        }
        if matched.is_empty() {
            self.side(side).push((record, key, now));
            return Expected::Waiting;
        }
        *opposite = remaining;
        let chosen = match policy {
            CorrelatorMatchPolicy::Earliest => 0,
            CorrelatorMatchPolicy::Latest => matched.len() - 1,
        };
        let (partner, _, _) = matched.remove(chosen);
        let acknowledged = matched.into_iter().map(|(id, _, _)| id).collect();
        match side {
            CorrelatorSide::Left => Expected::Paired {
                left: record,
                right: partner,
                acknowledged,
            },
            CorrelatorSide::Right => Expected::Paired {
                left: partner,
                right: record,
                acknowledged,
            },
        }
    }

    /// The records that waited `max_time` by `now`, left first, each side in arrival order.
    fn time_out(&mut self, max_time: i64, now: i64) -> Vec<(CorrelatorSide, u32)> {
        let mut timed_out = Vec::new();
        for side in CorrelatorSide::BOTH {
            let waiting = self.side(side);
            let mut remaining = Vec::new();
            for (id, key, received) in waiting.iter().copied() {
                if received + max_time <= now {
                    timed_out.push((side, id));
                } else {
                    remaining.push((id, key, received));
                }
            }
            *waiting = remaining;
        }
        timed_out
    }

    fn identities(&self, side: CorrelatorSide) -> Vec<u32> {
        match side {
            CorrelatorSide::Left => self.left.iter().map(|(id, _, _)| *id).collect(),
            CorrelatorSide::Right => self.right.iter().map(|(id, _, _)| *id).collect(),
        }
    }
}

#[test]
fn bolero_correlator_key_arrivals_match_the_reference_for_every_pair_waiting_record_timeout_and_failure()
 {
    const MAX_TIME: i64 = 6;
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .for_each(|bytes: &[u8]| {
            let mut state = CorrelatorBranchState::default();
            let mut reference = Reference::default();
            let mut completions = BTreeMap::new();
            let mut now = 0_i64;
            // Two bytes script one step; a last odd byte scripts nothing.
            let (steps, _) = bytes.as_chunks::<2>();
            for (record, step) in (0_u32..).zip(steps) {
                match Step::of(step[0], step[1]) {
                    Step::Arrive { side, key, policy } => {
                        let (incoming, completion) = arriving(record, at(now));
                        completions.insert(record, completion);
                        let expected = reference.arrive(side, key, policy, record, now);
                        let outcome =
                            state.correlate(side, policy, text_key(&format!("k{key}")), incoming);
                        match (outcome, expected) {
                            (
                                Some((left, right)),
                                Expected::Paired {
                                    left: expected_left,
                                    right: expected_right,
                                    acknowledged,
                                },
                            ) => {
                                assert_eq!(
                                    (identity(&left), identity(&right)),
                                    (expected_left, expected_right),
                                    "record {record} pairs as {policy:?} chooses"
                                );
                                for paired in [&left, &right] {
                                    let mut completion = completions
                                        .remove(&identity(paired))
                                        .expect("a record pairs once");
                                    assert!(
                                        !answered(&mut completion),
                                        "a paired record waits for its pair's routes"
                                    );
                                }
                                for matched in acknowledged {
                                    let completion =
                                        completions.remove(&matched).expect("a record leaves once");
                                    assert_eq!(
                                        completion.wait().now_or_never(),
                                        Some(AckOutcome::Ack),
                                        "record {matched}, a match beside the chosen one, is \
                                         acknowledged"
                                    );
                                }
                            }
                            (None, Expected::Waiting) => {}
                            (outcome, expected) => panic!(
                                "record {record}: expected {expected:?}, paired {:?}",
                                outcome.map(|(left, right)| (identity(&left), identity(&right)))
                            ),
                        }
                    }
                    // A record whose key failed is refused before the state: it changes no waiting
                    // record, which the next arrivals still meet.
                    Step::Fail => {}
                    Step::Advance { nanos } => {
                        now += nanos;
                        let expected = reference.time_out(MAX_TIME, now);
                        let timed_out = state
                            .take_timed_out(Duration::from_nanos(MAX_TIME.cast_unsigned()), at(now))
                            .into_iter()
                            .map(|(side, message)| {
                                let Some(RuntimeValue::U32(id)) = row_value(&message.record, "id")
                                else {
                                    panic!("a timed-out record keeps its identity");
                                };
                                drop(message);
                                (side, id)
                            })
                            .collect::<Vec<_>>();
                        assert_eq!(
                            timed_out, expected,
                            "the records that waited MAX TIME leave"
                        );
                        for (_, id) in timed_out {
                            completions.remove(&id).expect("a record times out once");
                        }
                    }
                }
                for side in CorrelatorSide::BOTH {
                    assert_eq!(
                        identities(state.waiting(side)),
                        reference.identities(side),
                        "after step {record}, every record waits on {side} in its order"
                    );
                }
                assert_eq!(
                    state.waiting_records(),
                    reference.left.len() + reference.right.len()
                );
                assert_eq!(
                    state.owes_an_answer(),
                    !reference.left.is_empty() || !reference.right.is_empty(),
                    "after step {record}, the branch owes an answer while a record waits"
                );
                for (id, completion) in &mut completions {
                    assert!(
                        !answered(completion),
                        "waiting record {id} is still waiting for its partner"
                    );
                }
            }
        });
}
