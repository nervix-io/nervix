//! What the saved copies of a correlator branch keep, when the branch publishes one or takes it
//! back, and which stored copies it refuses.
//!
//! Layer: harness.
//! - **Owns.** Examples of a branch that is saved, lost, continued and ended, each with the records,
//!   roots, bytes and refusals it must leave.
//! - **Depends on.** The test correlators, the production publisher and a state store of its own.
//! - **Must not know.** How a copy is framed, but for the few bytes a damaged one changes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{CheckpointLineage, CorrelatorMatchPolicy, Timestamp};

use super::{
    cases::{
        ArrivingRecord, Branch, Correlator, Storage, Waiting, assert_copy_room_returned,
        bounded_executor, copy_of,
    },
    *,
};
use crate::{
    runtime::{
        CorrelationKeyValue, ReorderKeyPart, Runtime, checked_add_duration_to_timestamp,
        test_fixtures::row_value,
    },
    runtime_schema::RuntimeValue,
};

/// How long the records of these tests wait for a partner.
const MAX_TIME: Duration = Duration::from_nanos(10);

/// The lifetime of the branch most of these tests run.
const LIFETIME: u64 = 7;

fn at(nanos: i64) -> Timestamp {
    Timestamp::from_unix_nanos(nanos)
}

/// The order number and the amount of a record, which name it within its test.
fn identity(message: &RelayMessage) -> (String, i64) {
    let Some(RuntimeValue::String(order)) = row_value(&message.record, "order_id") else {
        panic!("every record of these tests carries its order number");
    };
    let Some(RuntimeValue::I64(amount)) = row_value(&message.record, "amount") else {
        panic!("every record of these tests carries its amount");
    };
    (order, amount)
}

fn named(order: &str, amount: i64) -> (String, i64) {
    (order.to_owned(), amount)
}

/// The reason under `report` that a copy was refused or not written.
fn refusal<C>(report: &Report<C>) -> CorrelatorSnapshotError {
    *report
        .downcast_ref::<CorrelatorSnapshotError>()
        .assured("every failure of a saved copy names its reason")
}

/// A branch of [`LIFETIME`] whose one publication holds three orders and two payments, one order
/// of whose batch met its payment already.
async fn waiting_branch(
    correlator: &Correlator,
    executor: &Executor,
) -> (Arc<ReplicatedCorrelatorState>, Branch) {
    let publication = correlator
        .publication(0, None, executor)
        .assured("a branch without a copy opens");
    let mut branch = correlator
        .branch(&publication, LIFETIME, executor)
        .await
        .assured("a branch without a copy opens");
    branch.wait(
        correlator
            .arrival(CorrelatorSide::Left, 10, &["o1", "o2", "o1"])
            .observing(5, Some("spring")),
    );
    branch.wait(
        correlator
            .arrival(CorrelatorSide::Right, 11, &["p7", "p8"])
            .observing(7, None),
    );
    branch.wait(correlator.arrival(CorrelatorSide::Left, 12, &["o3"]));
    let (order, payment) = branch.pair(
        CorrelatorMatchPolicy::Earliest,
        correlator.arrival(CorrelatorSide::Right, 12, &["o2"]),
    );
    order.message.acks.ack_success();
    payment.message.acks.ack_success();
    branch.publish();
    (publication, branch)
}

/// A server that takes over keeps the branch exactly as the last one published it: every record
/// with its row, its key, its arrival time and what it observed, in the order it arrived. The next
/// payment meets the order its match policy names, and the orders nobody paid for time out when
/// they would have.
#[nervix_primitives::test]
async fn a_restored_branch_pairs_and_times_out_its_records_as_the_running_one_would() {
    let correlator = Correlator::orders_and_payments();
    let executor = Executor::default();
    let (publication, mut running) = waiting_branch(&correlator, &executor).await;
    let saved = Waiting::of(&mut running);
    assert_eq!(saved.records(), 5);
    let copy = copy_of(&publication, &executor).await;

    for (policy, partner) in [
        (CorrelatorMatchPolicy::Earliest, 0),
        (CorrelatorMatchPolicy::Latest, 2),
    ] {
        let reopened = correlator
            .publication(0, Some(copy.clone()), &executor)
            .assured("a stored copy opens");
        let mut restored = correlator
            .branch(&reopened, LIFETIME, &executor)
            .await
            .assured("a branch continues from its stored copy");
        Waiting::of(&mut restored).assert_restored(&saved);
        assert_eq!(
            restored.tracker.outstanding(),
            5,
            "each record holds a drain and a backup back, as the record it stands for did"
        );
        for side in CorrelatorSide::BOTH {
            for pending in restored.state.waiting(side) {
                assert_eq!(pending.message.key, correlator.branch);
            }
        }
        assert_eq!(restored.state.next_timeout(MAX_TIME), Some(at(20)));

        let (order, payment) = restored.pair(
            policy,
            correlator.arrival(CorrelatorSide::Right, 13, &["o1"]),
        );
        assert_eq!(
            identity(&order.message),
            named("o1", partner),
            "{policy:?} picks among the restored orders in the order they arrived"
        );
        assert_eq!(identity(&payment.message), named("o1", 0));
        assert_eq!(
            order
                .materialized_state
                .values()
                .get("relay_state.discounts.label"),
            Some(&RuntimeValue::String("spring".to_owned())),
            "the pair reads the values the order observed when it arrived"
        );

        let timed_out = restored.state.take_timed_out(MAX_TIME, at(21));
        let timed_out = timed_out
            .iter()
            .map(|(side, message)| (*side, identity(message)))
            .collect::<Vec<_>>();
        assert_eq!(
            timed_out,
            vec![
                (CorrelatorSide::Right, named("p7", 0)),
                (CorrelatorSide::Right, named("p8", 1)),
            ],
            "a record times out by the time it first arrived at"
        );
        let waiting = restored.state.waiting(CorrelatorSide::Left);
        let waiting = waiting
            .iter()
            .map(|pending| identity(&pending.message))
            .collect::<Vec<_>>();
        assert_eq!(waiting, vec![named("o3", 0)]);
    }
}

/// A domain can start again at an earlier time than its last copy was taken at. A record that
/// arrived after that time counts as arriving at the start, so it waits for its partner no longer
/// than one that arrives then, and every record keeps its place in the arrival order.
#[nervix_primitives::test]
async fn records_of_a_later_time_wait_no_longer_than_new_ones_after_a_start_at_an_earlier_one() {
    let correlator = Correlator::orders_and_payments();
    let executor = Executor::default();
    let (publication, _running) = waiting_branch(&correlator, &executor).await;
    let copy = copy_of(&publication, &executor).await;

    for (start, arrived) in [(3, [3, 3, 3]), (10, [10, 10, 10]), (11, [10, 10, 11])] {
        let reopened = correlator
            .publication(0, Some(copy.clone()), &executor)
            .assured("a stored copy opens");
        // The next task on the same server continues from the running branch's own publication, any
        // other from the stored copy.
        for source in [&reopened, &publication] {
            let mut restored = correlator
                .branch_at(at(start), source, LIFETIME, &executor)
                .await
                .assured("a branch continues from its last copy");
            let orders = restored.state.waiting(CorrelatorSide::Left);
            let orders = orders
                .iter()
                .map(|pending| (identity(&pending.message), pending.received_at))
                .collect::<Vec<_>>();
            assert_eq!(
                orders,
                vec![
                    (named("o1", 0), at(arrived[0])),
                    (named("o1", 2), at(arrived[1])),
                    (named("o3", 0), at(arrived[2])),
                ],
                "started at {start}"
            );
            let due = checked_add_duration_to_timestamp(at(start), MAX_TIME);
            assert_eq!(
                restored.state.take_timed_out(MAX_TIME, due).len(),
                5,
                "started at {start}: no record waits longer than one that arrives at the start"
            );
        }
    }
}

/// A restored branch continues its publications: it holds nothing new to save until a record
/// arrives or leaves, and its next copy is a later one of the same lifetime.
#[nervix_primitives::test]
async fn a_restored_branch_publishes_again_only_once_its_records_change() {
    let correlator = Correlator::orders_and_payments();
    let executor = Executor::default();
    let (publication, _running) = waiting_branch(&correlator, &executor).await;
    let copy = copy_of(&publication, &executor).await;
    let reopened = correlator
        .publication(0, Some(copy.clone()), &executor)
        .assured("a stored copy opens");
    let mut restored = correlator
        .branch(&reopened, LIFETIME, &executor)
        .await
        .assured("a branch continues from its stored copy");
    assert!(!reopened.generations.is_live_dirty());
    assert_eq!(reopened.published_revision().lsm, copy.lsm);
    assert_eq!(
        copy_of(&reopened, &executor).await,
        copy,
        "the copy it opened stays the copy it answers with"
    );

    restored.wait(correlator.arrival(CorrelatorSide::Left, 14, &["o4"]));
    assert!(reopened.generations.is_live_dirty());
    restored.publish();
    let later = copy_of(&reopened, &executor).await;
    assert!(later.lsm > copy.lsm);
    let saved = Waiting::of(&mut restored);
    assert_eq!(saved.records(), 6);
    let again = correlator
        .publication(0, Some(later), &executor)
        .assured("the later copy opens");
    let mut again = correlator
        .branch(&again, LIFETIME, &executor)
        .await
        .assured("a branch continues from the later copy");
    Waiting::of(&mut again).assert_restored(&saved);
}

/// A branch larger than one snapshot section is saved in pieces that make the very copy a small
/// one is written as, and only once. The server that opens that copy stores the same bytes under
/// its own run before the branch publishes anything new.
#[nervix_primitives::test]
async fn a_branch_beyond_one_section_is_saved_in_pieces_and_stored_again_as_it_is() {
    let correlator = Correlator::orders_and_payments();
    let executor = bounded_executor(16_384, 2048);
    let storage = Storage::open(&executor);
    let publication = correlator
        .publication(1, None, &executor)
        .assured("a branch without a copy opens");
    let mut running = correlator
        .branch(&publication, LIFETIME, &executor)
        .await
        .assured("a branch without a copy opens");
    let mut names = Vec::new();
    for order in 0..256 {
        names.push(format!("{order:-<200}"));
    }
    for (arrival, names) in names.chunks(16).enumerate() {
        let names = names.iter().map(String::as_str).collect::<Vec<_>>();
        let received_at = i64::try_from(arrival).verified("sixteen arrivals");
        running.wait(
            correlator
                .arrival(CorrelatorSide::Left, received_at, &names)
                .observing(received_at, Some("spring")),
        );
    }
    running.publish();
    let saved = Waiting::of(&mut running);
    let whole = copy_of(&publication, &executor).await;
    assert!(
        whole.payload.len() > 4 * 16_384,
        "the copy takes several sections: {}",
        whole.payload.len()
    );

    let store = async |publication: &ReplicatedCorrelatorState, after: Option<u64>| {
        publication
            .store_after(after, &storage.store, &executor, &storage.staging)
            .await
            .assured("a copy within the staging quota is stored")
    };
    let stored = store(&publication, None)
        .await
        .verified("the store held no copy");
    assert_eq!(stored, publication.published_revision());
    let entry = storage
        .store
        .latest_snapshot(&correlator.placement(1))
        .assured("the stored copy reads")
        .verified("it was stored above");
    assert_eq!(entry, whole);
    assert_eq!(
        store(&publication, None).await,
        Some(stored),
        "a copy the store holds is not written again"
    );
    assert_eq!(store(&publication, Some(stored.lsm)).await, None);

    let successor = correlator
        .publication(2, Some(entry), &executor)
        .assured("the stored copy opens under the next owner run");
    let mut restored = correlator
        .branch(&successor, LIFETIME, &executor)
        .await
        .assured("a branch continues from a copy of several sections");
    Waiting::of(&mut restored).assert_restored(&saved);
    let data_before = executor.data_memory().total_bytes;
    let again = store(&successor, None)
        .await
        .verified("the store held no copy of this run");
    assert_eq!(
        again,
        CheckpointRevision::new(CheckpointLineage::new(2), stored.lsm)
    );
    let entry = storage
        .store
        .latest_snapshot(&correlator.placement(2))
        .assured("the stored copy reads")
        .verified("it was stored above");
    assert_eq!(entry.revision(), again);
    assert_eq!(entry.payload, whole.payload);
    assert_copy_room_returned(&executor, data_before);
}

/// A branch within one section is written as one value, which a later run of its owner takes over
/// the same way.
#[nervix_primitives::test]
async fn a_small_branch_is_saved_as_one_value() {
    let correlator = Correlator::orders_and_payments();
    let executor = Executor::default();
    let storage = Storage::open(&executor);
    let (publication, _running) = waiting_branch(&correlator, &executor).await;
    let copy = copy_of(&publication, &executor).await;
    let stored = publication
        .store_after(None, &storage.store, &executor, &storage.staging)
        .await
        .assured("a small copy is stored")
        .verified("the store held no copy");
    assert_eq!(stored, copy.revision());
    let entry = storage
        .store
        .latest_snapshot(&correlator.placement(0))
        .assured("the stored copy reads")
        .verified("it was stored above");
    assert_eq!(entry, copy);

    let successor = correlator
        .publication(3, Some(entry), &executor)
        .assured("the stored copy opens under the next owner run");
    let data_before = executor.data_memory().total_bytes;
    let again = successor
        .store_after(None, &storage.store, &executor, &storage.staging)
        .await
        .assured("a sealed copy is stored as it is")
        .verified("the store held no copy of this run");
    assert_eq!(
        again,
        CheckpointRevision::new(CheckpointLineage::new(3), stored.lsm)
    );
    assert_copy_room_returned(&executor, data_before);
}

/// A branch that holds no record publishes that once: at its first publication, so a server that
/// takes over can tell it from a branch whose copy is missing, and when its last record left. After
/// that it publishes nothing.
#[nervix_primitives::test]
async fn a_branch_that_holds_no_record_publishes_that_once() {
    let correlator = Correlator::orders_and_payments();
    let executor = Executor::default();
    let publication = correlator
        .publication(0, None, &executor)
        .assured("a branch without a copy opens");
    let mut branch = correlator
        .branch(&publication, LIFETIME, &executor)
        .await
        .assured("a branch without a copy opens");
    let untouched = publication.published_revision();
    branch.wait(correlator.arrival(CorrelatorSide::Left, 10, &["o1"]));
    branch.pair(
        CorrelatorMatchPolicy::Earliest,
        correlator.arrival(CorrelatorSide::Right, 11, &["o1"]),
    );
    branch.publish();
    let first = publication.published_revision();
    assert!(first > untouched);
    assert!(publication.generations.load().value.is_none());
    assert!(publication.generations.holds_unsaved_publication());
    branch.publisher.changed();
    branch.publish();
    assert_eq!(publication.published_revision(), first);
    assert!(!publication.generations.is_live_dirty());

    branch.wait(correlator.arrival(CorrelatorSide::Left, 12, &["o2"]));
    branch.publish();
    let holding = publication.published_revision();
    assert!(holding > first);
    branch.pair(
        CorrelatorMatchPolicy::Earliest,
        correlator.arrival(CorrelatorSide::Right, 13, &["o2"]),
    );
    branch.publish();
    let emptied = publication.published_revision();
    assert!(emptied > holding);
    assert!(publication.generations.load().value.is_none());
    branch.publisher.changed();
    branch.publish();
    assert_eq!(publication.published_revision(), emptied);

    let copy = copy_of(&publication, &executor).await;
    assert_eq!(
        copy.payload,
        ReplicatedCorrelatorState::empty_copy(emptied.lsm, &executor)
            .assured("an empty copy encodes")
    );
    let reopened = correlator
        .publication(0, Some(copy), &executor)
        .assured("an empty copy opens");
    let restored = correlator
        .branch(&reopened, LIFETIME, &executor)
        .await
        .assured("a branch continues from an empty copy");
    assert_eq!(restored.state.waiting_records(), 0);
}

/// A returning key never finds the records of its earlier lifetime, and a late start of an earlier
/// lifetime takes nothing from the later one that published since.
#[nervix_primitives::test]
async fn a_branch_continues_only_from_a_copy_of_its_own_lifetime() {
    let correlator = Correlator::orders_and_payments();
    let executor = Executor::default();
    let (publication, _running) = waiting_branch(&correlator, &executor).await;
    let copy = copy_of(&publication, &executor).await;
    for (incarnation, waiting, withdrawn) in [
        (LIFETIME, 5, false),
        (LIFETIME + 1, 0, true),
        (LIFETIME - 1, 0, false),
    ] {
        let reopened = correlator
            .publication(0, Some(copy.clone()), &executor)
            .assured("a stored copy opens");
        let mut branch = correlator
            .branch(&reopened, incarnation, &executor)
            .await
            .assured("a branch opens beside a copy of any lifetime");
        assert_eq!(
            branch.state.waiting_records(),
            waiting,
            "lifetime {incarnation}"
        );
        assert_eq!(
            branch.tracker.outstanding(),
            waiting,
            "lifetime {incarnation}"
        );
        assert_eq!(
            reopened.generations.load().value.is_none(),
            withdrawn,
            "lifetime {incarnation}"
        );

        branch.publisher.begin();
        assert_eq!(
            reopened.generations.load().value.is_none(),
            incarnation != LIFETIME,
            "a key that just appeared takes back any copy but its own"
        );
    }
}

/// A branch that ends in order takes its copy back, so nothing continues records it cuts and
/// reports. A planned move takes the copy back before it knows whether the branch really leaves, so
/// a branch that keeps running saves its records again.
#[nervix_primitives::test]
async fn a_branch_takes_its_copy_back_as_it_ends_and_saves_it_again_when_it_keeps_running() {
    let correlator = Correlator::orders_and_payments();
    let executor = Executor::default();
    let (publication, mut branch) = waiting_branch(&correlator, &executor).await;
    let holding = publication.published_revision();

    branch.publisher.hand_over(&branch.state);
    let handed_over = publication.published_revision();
    assert!(handed_over > holding);
    assert!(publication.generations.load().value.is_none());
    assert!(
        publication.generations.is_live_dirty(),
        "the records that still wait are saved again unless the branch leaves"
    );
    branch.publish();
    assert_eq!(
        publication.published_revision(),
        handed_over,
        "a branch publishes nothing while a move holds it"
    );
    assert!(publication.generations.is_live_dirty());
    branch.publisher.take_back();
    branch.publish();
    assert!(publication.generations.load().value.is_some());

    branch.publisher.end();
    let withdrawn = publication.published_revision();
    assert!(withdrawn > handed_over);
    assert!(publication.generations.load().value.is_none());
    assert!(!publication.generations.is_live_dirty());
    branch.publisher.changed();
    branch.publish();
    branch.publisher.end();
    assert_eq!(
        publication.published_revision(),
        withdrawn,
        "a copy is taken back once, and a branch that ended publishes nothing"
    );
}

/// A task of an earlier lifetime that is still ending never replaces what the key's later lifetime
/// published.
#[nervix_primitives::test]
async fn an_ending_branch_leaves_the_copy_of_a_later_lifetime_alone() {
    let correlator = Correlator::orders_and_payments();
    let executor = Executor::default();
    let (publication, mut earlier) = waiting_branch(&correlator, &executor).await;
    let mut later = correlator
        .branch(&publication, LIFETIME + 1, &executor)
        .await
        .assured("the key's next lifetime opens");
    later.wait(correlator.arrival(CorrelatorSide::Left, 20, &["o9"]));
    later.publish();
    let published = publication.published_revision();

    earlier.publisher.changed();
    earlier.publish();
    assert_eq!(publication.published_revision(), published);
    assert!(!publication.generations.is_live_dirty());
    earlier.publisher.hand_over(&earlier.state);
    earlier.publisher.end();
    assert_eq!(publication.published_revision(), published);
    let copy = copy_of(&publication, &executor).await;
    let reopened = correlator
        .publication(0, Some(copy), &executor)
        .assured("the later lifetime's copy opens");
    let restored = correlator
        .branch(&reopened, LIFETIME + 1, &executor)
        .await
        .assured("the later lifetime continues");
    assert_eq!(restored.state.waiting_records(), 1);
}

/// What a restored branch keeps is counted as what the running one kept: its rows, its keys and
/// the values its records observed. The copy it opened counts until the branch publishes again, and
/// everything is given back with the branch and its publication.
#[nervix_primitives::test]
async fn a_restored_branch_counts_its_memory_as_the_running_one_did() {
    let correlator = Correlator::orders_and_payments();
    let runtime = Runtime::new();
    let executor = runtime.executor();
    let held = || executor.held_memory().report().total_bytes;
    let (publication, mut running) = waiting_branch(&correlator, executor).await;
    let copy = copy_of(&publication, executor).await;
    let copied: u64 = copy.payload.len().arch_into();
    let saved = Waiting::of(&mut running);
    let keys = running.state.retained_key_bytes();
    let observed = running.state.retained_side_input_bytes();
    assert!(keys > 0 && observed > 0);

    let before = held();
    let reopened = correlator
        .counted_publication(Some(copy), &runtime)
        .assured("a stored copy opens");
    let opened = held();
    assert!(
        opened >= before + copied,
        "the stored bytes stay in memory until the branch publishes again"
    );
    let mut restored = correlator
        .branch(&reopened, LIFETIME, executor)
        .await
        .assured("a branch continues from its stored copy");
    assert_eq!(restored.state.retained_key_bytes(), keys);
    assert_eq!(restored.state.retained_side_input_bytes(), observed);
    assert!(
        held() > opened + keys + observed,
        "the decoded rows count beside their keys and the values they observed"
    );
    Waiting::of(&mut restored).assert_restored(&saved);
    drop((saved, running, publication));

    let with_copy = held();
    restored.publisher.changed();
    restored.publish();
    assert!(
        held() <= with_copy - copied,
        "a branch that published again gives back the copy it opened"
    );
    drop((restored, reopened));
    assert_eq!(held(), 0);
}

/// A stored copy that is damaged, incomplete or of another branch, revision or shape is refused
/// whole: the branch starts without a record of it, and nothing stays reserved for it.
#[nervix_primitives::test]
async fn a_copy_that_is_not_the_branchs_own_is_refused_whole() {
    let correlator = Correlator::orders_and_payments();
    let executor = Executor::default();
    let (publication, _running) = waiting_branch(&correlator, &executor).await;
    let copy = copy_of(&publication, &executor).await;
    let damaged = |damage: fn(&mut Vec<u8>)| {
        let mut copy = copy.clone();
        damage(&mut copy.payload);
        copy
    };
    let invalid = |issue| CorrelatorSnapshotError::Invalid { issue };

    for (case, copy, refused) in [
        (
            "another magic",
            damaged(|bytes| bytes[0] ^= 1),
            invalid(SavedIssue::Header),
        ),
        (
            "nothing behind the magic",
            damaged(|bytes| bytes.truncate(8)),
            invalid(SavedIssue::Header),
        ),
        (
            "half a header",
            damaged(|bytes| bytes.truncate(20)),
            invalid(SavedIssue::Header),
        ),
        (
            "a header longer than any",
            damaged(|bytes| bytes[8..12].fill(0xff)),
            invalid(SavedIssue::HeaderLimit),
        ),
        (
            "another revision",
            PersistedRuntimeStateEntry {
                lsm: copy.lsm + 1,
                ..copy.clone()
            },
            invalid(SavedIssue::Revision),
        ),
    ] {
        let report = correlator
            .publication(0, Some(copy), &executor)
            .expect_err(case);
        assert_eq!(refusal(&report), refused, "{case}");
    }
    let mut empty =
        ReplicatedCorrelatorState::empty_copy(4, &executor).assured("an empty copy encodes");
    empty.push(0);
    let report = correlator
        .publication(
            0,
            Some(PersistedRuntimeStateEntry {
                lineage: CheckpointLineage::new(0),
                lsm: 4,
                payload: empty,
            }),
            &executor,
        )
        .expect_err("an empty copy ends behind its header");
    assert_eq!(refusal(&report), invalid(SavedIssue::Trailing));

    let other_branch = Correlator::orders_and_payments_of("globex");
    for (case, correlator, copy, refused) in [
        (
            "a byte too many",
            &correlator,
            damaged(|bytes| bytes.push(0)),
            invalid(SavedIssue::Trailing),
        ),
        (
            "a byte too few",
            &correlator,
            damaged(|bytes| {
                bytes.pop();
            }),
            invalid(SavedIssue::Length),
        ),
        (
            "the records of another branch",
            &other_branch,
            copy.clone(),
            invalid(SavedIssue::BranchKey),
        ),
    ] {
        let reopened = correlator
            .publication(0, Some(copy), &executor)
            .assured("the header of the copy is intact");
        let Err(report) = correlator.branch(&reopened, LIFETIME, &executor).await else {
            panic!("a copy with {case} opens");
        };
        assert_eq!(refusal(&report), refused, "{case}");
    }
}

/// A record whose key or observed values do not have the declared shape fails the save rather than
/// losing a part of the record without a word.
#[nervix_primitives::test]
async fn a_record_of_another_shape_fails_the_save() {
    let correlator = Correlator::orders_and_payments();
    let executor = Executor::default();
    let publication = correlator
        .publication(0, None, &executor)
        .assured("a branch without a copy opens");
    let mut branch = correlator
        .branch(&publication, LIFETIME, &executor)
        .await
        .assured("a branch without a copy opens");
    let mut arrival = correlator.arrival(CorrelatorSide::Left, 10, &["o1"]);
    for ArrivingRecord { key, .. } in &mut arrival.records {
        *key = CorrelationKeyValue::new(vec![ReorderKeyPart::Utf8("o1".to_owned())]);
    }
    branch.wait(arrival);
    branch.publish();
    let data_before = executor.data_memory().total_bytes;
    let report = publication
        .snapshot_after(None, &executor)
        .await
        .expect_err("a key of one field does not have the key schema's two");
    assert_eq!(
        refusal(&report),
        CorrelatorSnapshotError::KeyArity {
            expected: 2,
            found: 1
        }
    );
    assert_copy_room_returned(&executor, data_before);

    let publication = correlator
        .publication(0, None, &executor)
        .assured("a branch without a copy opens");
    let mut branch = correlator
        .branch(&publication, LIFETIME, &executor)
        .await
        .assured("a branch without a copy opens");
    let mut arrival = correlator.arrival(CorrelatorSide::Left, 10, &["o1"]);
    arrival.observed.insert(
        "relay_state.unknown.percent".to_owned(),
        RuntimeValue::I64(1),
    );
    branch.wait(arrival);
    branch.publish();
    let data_before = executor.data_memory().total_bytes;
    let report = publication
        .snapshot_after(None, &executor)
        .await
        .expect_err("no declared relay has the observed value");
    assert_eq!(refusal(&report), CorrelatorSnapshotError::UndeclaredValue);
    assert_copy_room_returned(&executor, data_before);
}

/// A record that alone exceeds one section cannot be copied. The refusal says which part of the
/// record is too large, and the branch goes on without a copy.
#[nervix_primitives::test]
async fn a_record_beyond_one_section_is_refused_by_the_part_that_is_too_large() {
    let correlator = Correlator::orders_and_payments();
    let executor = bounded_executor(16_384, 2048);
    let storage = Storage::open(&executor);
    let long = "o".repeat(20_000);
    for part in [SavedPart::WaitingOrder, SavedPart::ObservedValues] {
        let publication = correlator
            .publication(0, None, &executor)
            .assured("a branch without a copy opens");
        let mut branch = correlator
            .branch(&publication, LIFETIME, &executor)
            .await
            .assured("a branch without a copy opens");
        let mut arrival = correlator.arrival(CorrelatorSide::Left, 10, &["o1"]);
        if part == SavedPart::WaitingOrder {
            for ArrivingRecord { key, .. } in &mut arrival.records {
                *key = Correlator::order_key(&long);
            }
        } else {
            arrival = arrival.observing(5, Some(&long));
        }
        branch.wait(arrival);
        branch.publish();
        let data_before = executor.data_memory().total_bytes;
        let report = publication
            .store_after(None, &storage.store, &executor, &storage.staging)
            .await
            .expect_err("one record takes more than a section");
        let CorrelatorSnapshotError::RowTooLarge {
            part: refused,
            bytes,
            limit,
        } = refusal(&report)
        else {
            panic!("the refusal names the part that is too large: {report:?}");
        };
        assert_eq!(refused, part);
        assert_eq!(limit, 16_384);
        assert!(bytes > 20_000, "{bytes}");
        assert_eq!(branch.state.waiting_records(), 1);
        assert!(
            storage
                .store
                .latest_snapshot(&correlator.placement(0))
                .assured("the store reads")
                .is_none()
        );
        assert_copy_room_returned(&executor, data_before);
    }
}
