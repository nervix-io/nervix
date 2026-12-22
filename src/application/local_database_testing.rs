//! Fault injection for the real-process local database scenarios.
//!
//! Layer: edges.
//! - **Owns.** The failure a scenario asks one local database operation of the node to report,
//!   armed through the process's environment, and the background failure it asks the node
//!   database's storage engine to meet.
//! - **Depends on.** The testing process's environment, its private trigger files, and the node
//!   database.
//! - **Must not know.** How the owners classify a failure, or how the node stops for it.
//!
//! `NERVIX_TEST_LOCAL_DATABASE_FAILURE` names `<database>:<store>:<operation>`, for example
//! `node:runtime_state:write`; the store may be `any`. The next such operation fails, once, at the
//! boundary of its owner, after the operation itself completed. With
//! `NERVIX_TEST_LOCAL_DATABASE_TRIGGER` set, the failure waits until the file it names appears.
//! When the file `NERVIX_TEST_LOCAL_DATABASE_BACKGROUND_TRIGGER` names appears, a flush of the node
//! database fails in the storage engine's background work, while no caller waits for anything.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "controls real test processes")
)]

use std::path::PathBuf;

use error_stack::{Report, ResultExt as _};
use fjall::{Database, KeyspaceCreateOptions};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{LocalDatabase, LocalDatabaseOperation, LocalDatabaseStore};
use nervix_primitives::{
    sync::{
        CancellationToken,
        atomic::{AtomicBool, Ordering},
    },
    task::{self, JoinHandle},
};
use thiserror::Error;

const FAILURE: &str = "NERVIX_TEST_LOCAL_DATABASE_FAILURE";
const TRIGGER: &str = "NERVIX_TEST_LOCAL_DATABASE_TRIGGER";
const BACKGROUND_TRIGGER: &str = "NERVIX_TEST_LOCAL_DATABASE_BACKGROUND_TRIGGER";
/// The keyspace whose flush the background failure breaks; no owner reads or writes it.
const BACKGROUND_KEYSPACE: &str = "test_background_failure";

/// The one failure a scenario asked this process's local databases to report.
pub(super) struct InjectedFailure {
    target: Option<Target>,
    trigger: Option<PathBuf>,
    fired: AtomicBool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Target {
    database: LocalDatabase,
    /// `None` matches every store of the database.
    store: Option<LocalDatabaseStore>,
    operation: LocalDatabaseOperation,
}

impl InjectedFailure {
    pub(super) fn from_environment() -> Self {
        let target = match std::env::var(FAILURE) {
            Ok(named) => Some(
                Target::parse(&named)
                    .assured("the scenario names a known local database operation"),
            ),
            Err(_) => None,
        };
        Self {
            target,
            trigger: std::env::var_os(TRIGGER).map(PathBuf::from),
            fired: AtomicBool::new(false),
        }
    }

    /// Whether this operation is the one to fail. Fires once: an armed trigger file is removed by
    /// the one caller that fires it.
    pub(super) fn take(
        &self,
        database: LocalDatabase,
        store: LocalDatabaseStore,
        operation: LocalDatabaseOperation,
    ) -> bool {
        let Some(target) = self.target else {
            return false;
        };
        if target.database != database
            || target.operation != operation
            || target.store.is_some_and(|wanted| wanted != store)
            || self.fired.load(Ordering::Acquire)
        {
            return false;
        }
        let armed = match &self.trigger {
            None => true,
            Some(trigger) => std::fs::remove_file(trigger).is_ok(),
        };
        armed && !self.fired.swap(true, Ordering::AcqRel)
    }
}

impl Target {
    fn parse(named: &str) -> Option<Self> {
        let mut parts = named.split(':');
        let database = match parts.next()? {
            "node" => LocalDatabase::Node,
            "consensus" => LocalDatabase::Consensus,
            _ => return None,
        };
        let store = match parts.next()? {
            "any" => None,
            "engine" => Some(LocalDatabaseStore::Engine),
            "runtime_state" => Some(LocalDatabaseStore::RuntimeState),
            "consensus_log" => Some(LocalDatabaseStore::ConsensusLog),
            "consensus_state_machine" => Some(LocalDatabaseStore::ConsensusStateMachine),
            "consensus_snapshot" => Some(LocalDatabaseStore::ConsensusSnapshot),
            _ => return None,
        };
        let operation = match parts.next()? {
            "open" => LocalDatabaseOperation::Open,
            "read" => LocalDatabaseOperation::Read,
            "iterate" => LocalDatabaseOperation::Iterate,
            "write" => LocalDatabaseOperation::Write,
            "sync" => LocalDatabaseOperation::Sync,
            "close" => LocalDatabaseOperation::Close,
            _ => return None,
        };
        parts.next().is_none().then_some(Self {
            database,
            store,
            operation,
        })
    }
}

#[derive(Debug, Error)]
#[error("the test could not break a flush of the node database")]
pub(super) struct BackgroundFailureSetup;

/// When the scenario armed a background failure, returns the task that breaks a flush of the node
/// database `db` once its trigger appears, or ends when the node shuts down first.
pub(super) fn spawn_background_failure_if_asked(
    shutdown: &CancellationToken,
    db: &Database,
) -> Option<JoinHandle<()>> {
    if std::env::var_os(BACKGROUND_TRIGGER).is_none() {
        return None;
    }
    let shutdown = shutdown.clone();
    let db = db.clone();
    Some(task::spawn(async move {
        nervix_primitives::select! {
            biased;
            () = shutdown.cancelled() => {},
            broken = fail_background_work(db) => {
                broken.assured("the test process breaks a flush of its node database");
            },
        }
    }))
}

/// Once the background trigger appears, makes the storage engine's next flush of a keyspace no
/// owner uses fail: its tables folder is gone when the flush writes the table. Waits forever
/// without the trigger.
async fn fail_background_work(db: Database) -> Result<(), Report<BackgroundFailureSetup>> {
    super::fatal_shutdown_testing::wait_for_trigger(BACKGROUND_TRIGGER).await;
    let keyspace = db
        .keyspace(BACKGROUND_KEYSPACE, KeyspaceCreateOptions::default)
        .change_context(BackgroundFailureSetup)?;
    keyspace
        .insert("flushed", "by a background worker")
        .change_context(BackgroundFailureSetup)?;
    std::fs::remove_dir_all(keyspace.path().join("tables"))
        .change_context(BackgroundFailureSetup)?;
    // The rotation hands the sealed memtable to a background worker, whose flush now fails.
    keyspace
        .rotate_memtable()
        .change_context(BackgroundFailureSetup)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;

    #[test]
    fn a_named_operation_parses_and_an_unknown_one_does_not() {
        assert_eq!(
            Target::parse("node:any:write"),
            Some(Target {
                database: LocalDatabase::Node,
                store: None,
                operation: LocalDatabaseOperation::Write,
            })
        );
        assert_eq!(
            Target::parse("consensus:consensus_log:sync"),
            Some(Target {
                database: LocalDatabase::Consensus,
                store: Some(LocalDatabaseStore::ConsensusLog),
                operation: LocalDatabaseOperation::Sync,
            })
        );
        assert_eq!(Target::parse("node:runtime_state"), None);
        assert_eq!(Target::parse("node:runtime_state:read:again"), None);
        assert_eq!(Target::parse("disk:runtime_state:read"), None);
    }

    #[test]
    fn an_untriggered_failure_fires_once_for_its_target() {
        let injected = InjectedFailure {
            target: Target::parse("node:runtime_state:read"),
            trigger: None,
            fired: AtomicBool::new(false),
        };
        assert!(!injected.take(
            LocalDatabase::Node,
            LocalDatabaseStore::RuntimeState,
            LocalDatabaseOperation::Write
        ));
        assert!(!injected.take(
            LocalDatabase::Consensus,
            LocalDatabaseStore::RuntimeState,
            LocalDatabaseOperation::Read
        ));
        assert!(injected.take(
            LocalDatabase::Node,
            LocalDatabaseStore::RuntimeState,
            LocalDatabaseOperation::Read
        ));
        assert!(!injected.take(
            LocalDatabase::Node,
            LocalDatabaseStore::RuntimeState,
            LocalDatabaseOperation::Read
        ));
    }

    #[test]
    fn a_triggered_failure_waits_for_its_file() {
        let directory = tempfile::tempdir().assured("the test can create a directory");
        let trigger = directory.path().join("fail");
        let injected = InjectedFailure {
            target: Target::parse("node:any:sync"),
            trigger: Some(trigger.clone()),
            fired: AtomicBool::new(false),
        };
        assert!(!injected.take(
            LocalDatabase::Node,
            LocalDatabaseStore::RuntimeState,
            LocalDatabaseOperation::Sync
        ));
        std::fs::write(&trigger, b"").assured("the test can create its trigger");
        assert!(injected.take(
            LocalDatabase::Node,
            LocalDatabaseStore::RuntimeState,
            LocalDatabaseOperation::Sync
        ));
        assert!(!trigger.exists(), "the fired failure consumes its trigger");
        assert!(!injected.take(
            LocalDatabase::Node,
            LocalDatabaseStore::RuntimeState,
            LocalDatabaseOperation::Sync
        ));
    }
}
