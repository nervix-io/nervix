//! The consensus store's genuine database failures, reported by the storage call that met them.
//!
//! Layer: test harness.
//! - **Owns.** Verifying which failures the consensus store reports, with their store and
//!   operation, and that typed outcomes stay its callers' own.
//! - **Depends on.** The production store, its boundary fault injection and a recording owner.
//! - **Must not know.** What the node does with a reported failure.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns local database failure verification")
)]

use std::{io, time::Duration};

use fjall::{Database, KeyspaceCreateOptions};
use nervix_execution::Executor;
use nervix_models::{
    LocalDatabase, LocalDatabaseFailure, LocalDatabaseFault, LocalDatabaseOperation,
    LocalDatabaseStore,
};
use nervix_primitives::sync::{Arc, StdArc};
use openraft::{
    entry::RaftEntry as _,
    storage::{
        IOFlushed, RaftLogReader as _, RaftLogStorage as _, RaftSnapshotBuilder as _,
        RaftStateMachine as _,
    },
    type_config::TypeConfigExt as _,
};
use tempfile::TempDir;

use super::{Harness, TestResult};
use crate::{
    EntryOf, StoredMembershipOf, TypeConfig, VoteOf,
    application_hold::ApplicationHold,
    durable_batch::StorageFailure,
    local_database::testing::RecordedFailures,
    snapshot::SnapshotManifest,
    storage::{FjallStore, StoreInner},
    storage_fault::{StorageBoundary, StorageFault},
};

/// How long the storage engine's background worker may take to fail a flush.
const BACKGROUND_FAILURE_BOUND: Duration = Duration::from_secs(60);

/// A store whose genuine failures a recording owner hears.
struct Reporting {
    directory: TempDir,
    store: FjallStore,
    fault: StorageFault,
    recorded: StdArc<RecordedFailures>,
}

impl Reporting {
    async fn open() -> Result<Self, Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let fault = StorageFault::default();
        let recorded = RecordedFailures::new();
        let store = Self::store(&directory, &fault, &recorded).await?;
        Ok(Self {
            directory,
            store,
            fault,
            recorded,
        })
    }

    async fn store(
        directory: &TempDir,
        fault: &StorageFault,
        recorded: &StdArc<RecordedFailures>,
    ) -> io::Result<FjallStore> {
        FjallStore::from_database_with_test_hooks(
            Database::builder(directory.path())
                .open()
                .map_err(io::Error::other)?,
            Executor::default(),
            fault.clone(),
            ApplicationHold::default(),
            crate::RaftOperationSettings::default(),
            crate::RaftRetentionSettings::default(),
            crate::LicensingEnvironment::default(),
            recorded.handle(),
        )
        .await
    }

    /// The store opened again over the same directory, reporting to the same owner.
    async fn reopen(
        self,
    ) -> Result<
        (TempDir, StdArc<RecordedFailures>, io::Result<FjallStore>),
        Box<dyn std::error::Error>,
    > {
        let Self {
            directory,
            store,
            fault,
            recorded,
        } = self;
        store.wait_for_idle().await?;
        drop(store);
        let reopened = Self::store(&directory, &fault, &recorded).await;
        Ok((directory, recorded, reopened))
    }

    async fn append_blank_entries(&mut self, last: u64) -> io::Result<()> {
        let (sent, flushed) = TypeConfig::oneshot();
        self.store
            .append(
                (1..=last).map(|index| EntryOf::<TypeConfig>::new_blank(Harness::log_id(index))),
                IOFlushed::signal(sent),
            )
            .await?;
        flushed.await.map_err(io::Error::other)?
    }
}

fn failure(
    store: LocalDatabaseStore,
    operation: LocalDatabaseOperation,
    fault: LocalDatabaseFault,
) -> LocalDatabaseFailure {
    LocalDatabaseFailure {
        database: LocalDatabase::Consensus,
        store,
        operation,
        fault,
    }
}

/// The fault the test owner's injected failure carries: the volume is full.
fn storage_full() -> LocalDatabaseFault {
    LocalDatabaseFault::Io {
        kind: io::ErrorKind::StorageFull,
        code: None,
    }
}

fn typed(error: &io::Error) -> Option<&StorageFailure> {
    error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<StorageFailure>())
}

/// A commit that fails at a boundary stands for the disk failing there: the store reports it once,
/// as the write or the sync of the store the commit writes, and then refuses every later write as
/// it always has, without reporting those refusals again.
#[nervix_primitives::test]
async fn a_failed_commit_is_reported_once_and_the_store_refuses_later_writes() -> TestResult {
    for (boundary, operation) in [
        (StorageBoundary::BeforeCommit, LocalDatabaseOperation::Write),
        (StorageBoundary::AfterSync, LocalDatabaseOperation::Sync),
    ] {
        let mut reporting = Reporting::open().await?;
        reporting.fault.fail_next("vote".to_owned(), boundary);
        assert!(
            reporting
                .store
                .save_vote(&VoteOf::new(3, Harness::node()))
                .await
                .is_err()
        );
        let refused = reporting
            .store
            .save_committed(Some(Harness::log_id(1)))
            .await
            .expect_err("the store refuses writes once a commit failed");
        assert!(
            matches!(typed(&refused), Some(StorageFailure::Stopped)),
            "{refused:?}"
        );
        assert_eq!(
            reporting.recorded.failures(),
            [failure(
                LocalDatabaseStore::ConsensusLog,
                operation,
                LocalDatabaseFault::Engine,
            )],
            "{boundary:?}"
        );
    }

    // An applied entry's commit writes the state machine.
    let mut reporting = Reporting::open().await?;
    reporting
        .fault
        .fail_next("apply".to_owned(), StorageBoundary::BeforeCommit);
    let blank = EntryOf::<TypeConfig>::new_blank(Harness::log_id(1));
    assert!(
        reporting
            .store
            .apply(futures_util::stream::iter(vec![Ok((blank, None))]))
            .await
            .is_err()
    );
    assert_eq!(
        reporting.recorded.failures(),
        [failure(
            LocalDatabaseStore::ConsensusStateMachine,
            LocalDatabaseOperation::Write,
            LocalDatabaseFault::Engine,
        )]
    );
    Ok(())
}

/// The engine's own failure of a commit, which the boundary faults stand in for above, is
/// reported as the write of the store the batch writes.
#[nervix_primitives::test]
async fn an_engine_commit_failure_is_reported_as_the_write_of_its_store() -> TestResult {
    let mut reporting = Reporting::open().await?;
    reporting.recorded.fail_next(
        LocalDatabaseStore::ConsensusLog,
        LocalDatabaseOperation::Write,
    );
    assert!(reporting.append_blank_entries(2).await.is_err());
    assert_eq!(
        reporting.recorded.failures(),
        [failure(
            LocalDatabaseStore::ConsensusLog,
            LocalDatabaseOperation::Write,
            storage_full(),
        )]
    );
    Ok(())
}

/// A read that fails is reported as the read or the iteration of the store it reads, and its
/// caller still gets its error: the failure is never read as an absent value.
#[nervix_primitives::test]
async fn a_failed_read_is_reported_with_its_store_and_the_caller_keeps_its_error() -> TestResult {
    let mut reporting = Reporting::open().await?;
    reporting.recorded.fail_next(
        LocalDatabaseStore::ConsensusLog,
        LocalDatabaseOperation::Read,
    );
    let vote = reporting.store.get_log_reader().await.read_vote().await;
    assert!(vote.is_err(), "{vote:?}");

    reporting.append_blank_entries(2).await?;
    reporting.recorded.fail_next(
        LocalDatabaseStore::ConsensusLog,
        LocalDatabaseOperation::Iterate,
    );
    let entries = reporting
        .store
        .get_log_reader()
        .await
        .try_get_log_entries(..)
        .await;
    assert!(entries.is_err(), "{entries:?}");

    let sealed = reporting.store.build_snapshot().await?;
    reporting.recorded.fail_next(
        LocalDatabaseStore::ConsensusSnapshot,
        LocalDatabaseOperation::Read,
    );
    let section = sealed.snapshot.section(0).await;
    assert!(section.is_err(), "{section:?}");
    drop(sealed);

    assert_eq!(
        reporting.recorded.failures(),
        [
            failure(
                LocalDatabaseStore::ConsensusLog,
                LocalDatabaseOperation::Read,
                storage_full(),
            ),
            failure(
                LocalDatabaseStore::ConsensusLog,
                LocalDatabaseOperation::Iterate,
                storage_full(),
            ),
            failure(
                LocalDatabaseStore::ConsensusSnapshot,
                LocalDatabaseOperation::Read,
                storage_full(),
            ),
        ]
    );

    // Recovery reads every record family of the state machine; a failed read fails the open.
    let recorded = reporting.recorded.clone();
    recorded.fail_next(
        LocalDatabaseStore::ConsensusStateMachine,
        LocalDatabaseOperation::Iterate,
    );
    let (_directory, recorded, reopened) = reporting.reopen().await?;
    assert!(reopened.is_err(), "a failed recovery read fails the open");
    assert_eq!(
        recorded.failures().last(),
        Some(&failure(
            LocalDatabaseStore::ConsensusStateMachine,
            LocalDatabaseOperation::Iterate,
            storage_full(),
        ))
    );
    Ok(())
}

/// A flush that fails in the engine's background work reaches the node while nothing waits for the
/// consensus database.
#[nervix_primitives::test]
async fn a_background_failure_is_reported_without_another_request() -> TestResult {
    let directory = tempfile::tempdir()?;
    let recorded = RecordedFailures::new();
    let database = crate::Consensus::open_database(
        directory.path().to_path_buf(),
        &Executor::default(),
        nervix_models::DatabaseSettings::<nervix_models::ConsensusDatabase>::default()
            .capabilities(None),
        recorded.handle(),
    )
    .await?;
    let idle = database.keyspace("idle", KeyspaceCreateOptions::default)?;
    idle.insert("key", "value")?;
    std::fs::remove_dir_all(idle.path().join("tables"))?;
    assert!(idle.rotate_memtable()?, "the keyspace seals its memtable");

    nervix_primitives::time::timeout(BACKGROUND_FAILURE_BOUND, recorded.heard()).await?;
    let failures = recorded.failures();
    let [reported] = failures.as_slice() else {
        panic!("one background failure is reported: {failures:?}");
    };
    assert_eq!(reported.store, LocalDatabaseStore::Engine);
    assert_eq!(reported.operation, LocalDatabaseOperation::Background);
    assert!(
        matches!(reported.fault, LocalDatabaseFault::Io { .. }),
        "the flush fails for the missing folder: {reported}"
    );
    Ok(())
}

/// Closing syncs the database first, so a failed sync is reported rather than lost in the close;
/// a store that already failed a write syncs nothing more.
#[nervix_primitives::test]
async fn closing_syncs_first_and_reports_a_failed_sync() -> TestResult {
    let reporting = Reporting::open().await?;
    reporting
        .recorded
        .fail_next(LocalDatabaseStore::Engine, LocalDatabaseOperation::Close);
    assert!(reporting.store.sync_before_close().await.is_err());
    assert_eq!(
        reporting.recorded.failures(),
        [failure(
            LocalDatabaseStore::Engine,
            LocalDatabaseOperation::Close,
            storage_full(),
        )]
    );

    let mut reporting = Reporting::open().await?;
    reporting
        .fault
        .fail_next("vote".to_owned(), StorageBoundary::BeforeCommit);
    assert!(
        reporting
            .store
            .save_vote(&VoteOf::new(3, Harness::node()))
            .await
            .is_err()
    );
    reporting
        .recorded
        .fail_next(LocalDatabaseStore::Engine, LocalDatabaseOperation::Close);
    reporting.store.sync_before_close().await?;
    assert_eq!(
        reporting.recorded.failures(),
        [failure(
            LocalDatabaseStore::ConsensusLog,
            LocalDatabaseOperation::Write,
            LocalDatabaseFault::Engine,
        )],
        "a store that already failed does not sync again"
    );
    Ok(())
}

/// An absent record, a write too large for its batch, a superseded snapshot and a stored record
/// no write produced keep their typed outcomes: none of them is a failure of the database.
#[nervix_primitives::test]
async fn typed_outcomes_are_never_reported() -> TestResult {
    let mut reporting = Reporting::open().await?;

    let vote = reporting.store.get_log_reader().await.read_vote().await?;
    assert!(vote.is_none(), "a fresh store holds no vote");

    let working_set = reporting
        .store
        .inner
        .admit(super::super::StorageCharge::Commands)
        .await?;
    let limit = crate::durable_batch::DurableBatch::byte_limit(&working_set.reservation)?;
    drop(working_set);
    let oversized = Harness::entry(1, Harness::admission(1, limit)?);
    let refused = reporting
        .store
        .apply(futures_util::stream::iter(vec![Ok((oversized, None))]))
        .await
        .expect_err("an entry larger than a whole write is refused");
    // The encoder stops at the batch's room, so the refusal is the typed encoding failure whose
    // cause is the batch's capacity.
    assert!(
        matches!(typed(&refused), Some(StorageFailure::Encode(_))),
        "{refused:?}"
    );

    // Two transfers hold older generations when a third is published, so the oldest is
    // cancelled to keep retention inside its quota.
    let snapshots = &reporting.store.inner.snapshots;
    let oldest = snapshots.claim_generation();
    let held = snapshots.claim_generation();
    snapshots.pin(oldest);
    snapshots.pin(held);
    snapshots.publish(SnapshotManifest {
        generation: snapshots.claim_generation(),
        last_applied_log_id: None,
        last_membership: Arc::new(StoredMembershipOf::default()),
        section_count: 0,
        total_bytes: 0,
    });
    let superseded = reporting
        .store
        .inner
        .read_section(oldest, 0)
        .await
        .expect_err("a cancelled generation cannot be read");
    assert!(
        matches!(typed(&superseded), Some(StorageFailure::SnapshotSuperseded)),
        "{superseded:?}"
    );

    reporting.append_blank_entries(2).await?;
    let logs = &reporting.store.inner.shared.logs;
    let second = logs
        .get(StoreInner::log_key(2))?
        .ok_or("the store appended a second entry")?;
    logs.remove(StoreInner::log_key(2))?;
    logs.insert(StoreInner::log_key(3), second)?;
    let damaged = reporting
        .store
        .get_log_reader()
        .await
        .try_get_log_entries(..)
        .await
        .expect_err("the entry of index 2 is stored under index 3");
    assert!(
        matches!(typed(&damaged), Some(StorageFailure::InvalidState)),
        "{damaged:?}"
    );

    assert_eq!(reporting.recorded.failures(), []);
    Ok(())
}
