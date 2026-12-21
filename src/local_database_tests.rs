use std::{io, time::Duration};

use fjall::{Database, KeyspaceCreateOptions};
use meticulous::ResultExt as _;
use nervix_models::{
    LocalDatabase, LocalDatabaseFailure, LocalDatabaseFault, LocalDatabaseOperation,
    LocalDatabaseStore,
};
use nervix_primitives::sync::{StdArc, blocking::mpsc};
use nervix_recovery::NoReceiver as _;

use super::{LocalDatabaseResultExt as _, poison_listener, testing::RecordedFailures};

/// How long the storage engine's background worker may take to fail a flush.
const BACKGROUND_FAILURE_BOUND: Duration = Duration::from_secs(30);

#[test]
fn a_genuine_failure_is_reported_with_its_store_and_operation() {
    let recorded = RecordedFailures::new();
    let failures = recorded.handle(LocalDatabase::Node);

    let failed: fjall::Result<()> =
        Err(fjall::Error::Io(io::Error::from_raw_os_error(libc::ENOSPC)));
    assert!(
        failed
            .stop_on_failure(
                &failures,
                LocalDatabaseStore::RuntimeState,
                LocalDatabaseOperation::Write
            )
            .is_err()
    );
    let refused: fjall::Result<()> = Err(fjall::Error::Poisoned);
    assert!(
        refused
            .stop_on_failure(
                &failures,
                LocalDatabaseStore::Registry,
                LocalDatabaseOperation::Sync
            )
            .is_err()
    );

    assert_eq!(
        recorded.failures(),
        [
            LocalDatabaseFailure {
                database: LocalDatabase::Node,
                store: LocalDatabaseStore::RuntimeState,
                operation: LocalDatabaseOperation::Write,
                fault: LocalDatabaseFault::Io {
                    kind: io::ErrorKind::StorageFull,
                    code: Some(libc::ENOSPC),
                },
            },
            LocalDatabaseFailure {
                database: LocalDatabase::Node,
                store: LocalDatabaseStore::Registry,
                operation: LocalDatabaseOperation::Sync,
                fault: LocalDatabaseFault::Engine,
            },
        ]
    );
}

#[test]
fn a_deleted_keyspace_or_a_held_lock_stays_the_callers_outcome() {
    let recorded = RecordedFailures::new();
    let failures = recorded.handle(LocalDatabase::Node);

    for outcome in [fjall::Error::KeyspaceDeleted, fjall::Error::Locked] {
        let result: fjall::Result<()> = Err(outcome);
        assert!(
            result
                .stop_on_failure(
                    &failures,
                    LocalDatabaseStore::RuntimeState,
                    LocalDatabaseOperation::Write
                )
                .is_err()
        );
    }
    let read: fjall::Result<Option<u8>> = Ok(None);
    assert_eq!(
        read.stop_on_failure(
            &failures,
            LocalDatabaseStore::Registry,
            LocalDatabaseOperation::Read
        )
        .assured("an absent value is an ordinary read"),
        None
    );

    assert_eq!(recorded.failures(), []);
}

#[test]
fn an_injected_failure_fails_a_completed_operation_once() {
    let recorded = RecordedFailures::new();
    let failures = recorded.handle(LocalDatabase::Node);
    recorded.fail_next(
        LocalDatabase::Node,
        LocalDatabaseStore::RuntimeState,
        LocalDatabaseOperation::Sync,
    );

    let synced: fjall::Result<()> = Ok(());
    assert!(
        synced
            .stop_on_failure(
                &failures,
                LocalDatabaseStore::RuntimeState,
                LocalDatabaseOperation::Sync
            )
            .is_err()
    );
    let again: fjall::Result<()> = Ok(());
    assert!(
        again
            .stop_on_failure(
                &failures,
                LocalDatabaseStore::RuntimeState,
                LocalDatabaseOperation::Sync
            )
            .is_ok()
    );
    assert_eq!(recorded.failures().len(), 1);
}

/// A flush that fails in the storage engine's background work reaches the node while nothing
/// waits for the database: no caller writes, reads or syncs after the write the flush carries.
#[test]
fn a_background_failure_is_reported_without_another_request() {
    let directory = tempfile::tempdir().assured("the test can create a directory");
    let recorded = RecordedFailures::new();
    let (heard, listened) = mpsc::channel();
    let listener = poison_listener(recorded.handle(LocalDatabase::Node));
    let db = Database::builder(directory.path())
        .worker_threads(1)
        .with_poison_listener(StdArc::new(move |cause| {
            listener(cause);
            heard
                .send(())
                .means_peer_left("the test waiting for the database to be poisoned");
        }))
        .open()
        .assured("a new directory opens as a database");
    let keyspace = db
        .keyspace("idle", KeyspaceCreateOptions::default)
        .assured("the new database creates a keyspace");
    keyspace
        .insert("key", "value")
        .assured("the open keyspace accepts a write");
    std::fs::remove_dir_all(keyspace.path().join("tables"))
        .assured("the test removes the keyspace's tables folder");
    assert!(
        keyspace
            .rotate_memtable()
            .assured("the keyspace seals its memtable")
    );

    listened
        .recv_timeout(BACKGROUND_FAILURE_BOUND)
        .assured("the failed flush poisons the database");
    let [failure] = recorded.failures()[..] else {
        panic!(
            "one background failure is reported: {:?}",
            recorded.failures()
        );
    };
    assert_eq!(failure.database, LocalDatabase::Node);
    assert_eq!(failure.store, LocalDatabaseStore::Engine);
    assert_eq!(failure.operation, LocalDatabaseOperation::Background);
    assert!(
        matches!(failure.fault, LocalDatabaseFault::Io { .. }),
        "the flush fails for the missing folder: {failure}"
    );
}
