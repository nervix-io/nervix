//! Transaction record index tests.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Assertions that every mutation keeps the due-work indexes in step with the records.
//! - **Depends on.** The production transaction records and replicated transaction transitions.
//! - **Must not know.** Sessions, leadership or maintenance cadence.

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{DomainName, Timestamp, UserName};

use crate::{ReplicatedTransaction, TransactionActivity, transaction_records::TransactionRecords};

const SECOND: i64 = 1_000_000_000;

fn owner() -> UserName {
    UserName::parse("app_user").assured("the fixture owner is an identifier-shaped literal")
}

fn activity(last_activity_seconds: i64, timeout: Duration) -> TransactionActivity {
    let last_activity = last_activity_seconds
        .checked_mul(SECOND)
        .assured("fixture instants fit nanoseconds");
    TransactionActivity::from_timeout(Timestamp::from_unix_nanos(last_activity), timeout)
}

fn instant(seconds: i64) -> Timestamp {
    Timestamp::from_unix_nanos(seconds.checked_mul(SECOND).assured("fixture instants fit"))
}

fn open(id: &str, last_activity_seconds: i64, timeout: Duration) -> ReplicatedTransaction {
    let domain =
        DomainName::parse("tenant").assured("the fixture domain is an identifier-shaped literal");
    ReplicatedTransaction::open(
        id.to_string(),
        domain,
        owner(),
        activity(last_activity_seconds, timeout),
    )
}

fn finish(records: &mut TransactionRecords, id: &str, finished_seconds: i64) {
    records
        .update(id, |transaction| {
            transaction
                .revert(
                    &owner(),
                    activity(finished_seconds, Duration::from_secs(60)),
                    1,
                )
                .assured("the fixture transaction is open and belongs to its owner");
        })
        .assured("the fixture transaction exists");
}

#[test]
fn open_transactions_become_due_at_their_inactivity_deadlines_in_order() {
    let mut records = TransactionRecords::default();
    records.insert("late".to_string(), open("late", 1, Duration::from_secs(60)));
    records.insert(
        "early".to_string(),
        open("early", 1, Duration::from_secs(10)),
    );

    assert!(records.inactive_at(instant(10)).is_empty());
    assert_eq!(
        records.next_inactivity_after(instant(10)),
        Some(instant(11))
    );
    assert_eq!(records.inactive_at(instant(11)), vec!["early".to_string()]);
    assert_eq!(
        records.next_inactivity_after(instant(11)),
        Some(instant(61))
    );
    assert_eq!(
        records.inactive_at(instant(61)),
        vec!["early".to_string(), "late".to_string()]
    );
    assert_eq!(records.next_inactivity_after(instant(61)), None);
}

#[test]
fn renewed_activity_moves_an_open_transaction_to_its_new_deadline() {
    let mut records = TransactionRecords::default();
    records.insert(
        "renewed".to_string(),
        open("renewed", 1, Duration::from_secs(10)),
    );
    records.insert(
        "renewed".to_string(),
        open("renewed", 5, Duration::from_secs(10)),
    );

    assert!(records.inactive_at(instant(11)).is_empty());
    assert_eq!(
        records.next_inactivity_after(instant(11)),
        Some(instant(15))
    );
    assert_eq!(records.len(), 1);
}

#[test]
fn a_finished_transaction_leaves_the_open_index_for_the_finished_one() {
    let mut records = TransactionRecords::default();
    records.insert("done".to_string(), open("done", 1, Duration::from_secs(10)));
    finish(&mut records, "done", 3);

    assert!(records.inactive_at(instant(100)).is_empty());
    assert_eq!(records.next_inactivity_after(instant(0)), None);
    assert_eq!(records.finished_through(instant(2)).count(), 0);
    assert_eq!(records.next_finished_after(instant(2)), Some(instant(3)));
    assert_eq!(
        records.finished_through(instant(3)).collect::<Vec<_>>(),
        ["done"]
    );
    assert_eq!(records.next_finished_after(instant(3)), None);
    assert!(records.committing().is_empty());
}

#[test]
fn a_removed_transaction_leaves_no_index_entry() {
    let mut records = TransactionRecords::default();
    records.insert("open".to_string(), open("open", 1, Duration::from_secs(10)));
    records.insert("done".to_string(), open("done", 1, Duration::from_secs(10)));
    finish(&mut records, "done", 2);
    records.remove("open");
    records.remove("done");
    records.remove("never-existed");

    assert_eq!(records.len(), 0);
    assert_eq!(records.next_inactivity_after(instant(0)), None);
    assert_eq!(records.next_finished_after(instant(0)), None);
    assert_eq!(records, TransactionRecords::default());
}

#[test]
fn an_update_of_an_unknown_transaction_changes_nothing() {
    let mut records = TransactionRecords::default();
    records.insert("open".to_string(), open("open", 1, Duration::from_secs(10)));
    let preceding = records.clone();

    assert!(records.update("unknown", |_| ()).is_none());
    assert_eq!(records, preceding);
    assert!(
        records
            .get("open")
            .verified("the fixture inserted this transaction")
            .owner
            == owner()
    );
}
