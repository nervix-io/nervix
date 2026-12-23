//! The genuine failures of the consensus database, classified where its owner calls the storage
//! engine.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Which storage engine errors are genuine failures of the consensus database, the
//!   classification the consensus store applies to its storage calls and commits, and the listener
//!   that reports the engine's background failures.
//! - **Depends on.** The storage engine's errors and poison notification, the durable batch's
//!   typed write failure, and the local database failure vocabulary.
//! - **Must not know.** What the database holds, how the replicated state machine decides, or
//!   what the node does about a failure.
//!
//! A genuine failure is reported by the storage call that met it, before its error reaches Raft or
//! any other caller, so no caller can turn it into a retry, a warning or an acknowledgement. Every
//! other error keeps its typed outcome: a refused budget, a record that cannot be encoded or
//! decoded, an absent record, a superseded snapshot.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "classifies storage engine errors at the consensus store"
    )
)]

use std::io;

use fjall::{PoisonCause, PoisonListener};
use nervix_models::{
    LocalDatabaseFailures, LocalDatabaseFault, LocalDatabaseOperation, LocalDatabaseStore,
};
use nervix_primitives::sync::StdArc;

use crate::durable_batch::StorageFailure;

/// Whether `error` is a genuine failure of the database rather than an outcome its caller keeps: a
/// keyspace deleted meanwhile, or a database another process holds open.
pub(crate) fn is_genuine(error: &fjall::Error) -> bool {
    !matches!(error, fjall::Error::KeyspaceDeleted | fjall::Error::Locked)
}

pub(crate) trait LocalDatabaseResultExt<T> {
    /// Reports a genuine failure of `operation` on `store` through `failures`, which stops the
    /// node; every other error stays the caller's.
    fn stop_on_failure(
        self,
        failures: &LocalDatabaseFailures,
        store: LocalDatabaseStore,
        operation: LocalDatabaseOperation,
    ) -> fjall::Result<T>;
}

impl<T> LocalDatabaseResultExt<T> for fjall::Result<T> {
    fn stop_on_failure(
        self,
        failures: &LocalDatabaseFailures,
        store: LocalDatabaseStore,
        operation: LocalDatabaseOperation,
    ) -> fjall::Result<T> {
        #[cfg(any(test, feature = "testing"))]
        let result = match self {
            // The operation completed before the test failed it, as a real failure can complete a
            // write it then reports as failed.
            Ok(_) if failures.injects(store, operation) => Err(injected()),
            result => result,
        };
        #[cfg(not(any(test, feature = "testing")))]
        let result = self;
        if let Err(error) = &result
            && is_genuine(error)
        {
            failures.stop(store, operation, LocalDatabaseFault::of(error));
        }
        result
    }
}

/// The failure a test reports in place of a completed operation: the volume is full.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn injected() -> fjall::Error {
    fjall::Error::Io(io::Error::from(io::ErrorKind::StorageFull))
}

/// Reports the genuine failure beneath `error`, from a durable batch's commit to `store`: the
/// engine's own write or the sync the commit carries. The engine does not say which of the two
/// failed, and either leaves the batch's records uncertain, so the failure is reported as the write
/// the batch may or may not have stored.
pub(crate) fn stop_on_commit_failure(
    error: &io::Error,
    failures: &LocalDatabaseFailures,
    store: LocalDatabaseStore,
) {
    let Some(StorageFailure::Write(failure)) = error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<StorageFailure>())
    else {
        return;
    };
    if is_genuine(failure) {
        failures.stop(
            store,
            LocalDatabaseOperation::Write,
            LocalDatabaseFault::of(failure),
        );
    }
}

/// The listener that reports the background failures of the consensus database. A failed write or
/// sync returns its error to the store call that made it, which reports it with its store and
/// operation.
pub(crate) fn poison_listener(failures: LocalDatabaseFailures) -> PoisonListener {
    StdArc::new(move |cause: &PoisonCause<'_>| {
        let fault = match cause {
            PoisonCause::Write(_) => return,
            PoisonCause::Worker(error) => LocalDatabaseFault::of(*error),
            PoisonCause::WorkerPanic => LocalDatabaseFault::WorkerPanic,
            _ => LocalDatabaseFault::Engine,
        };
        failures.record(
            LocalDatabaseStore::Engine,
            LocalDatabaseOperation::Background,
            fault,
        );
    })
}

/// An owner for tests that check what the consensus store reported.
#[cfg(test)]
pub(crate) mod testing {
    use nervix_models::{
        LocalDatabase, LocalDatabaseFailure, LocalDatabaseFailureOwner, LocalDatabaseFailures,
        LocalDatabaseOperation, LocalDatabaseStore,
    };
    use nervix_primitives::sync::{Notify, StdArc, blocking::Mutex};

    /// Keeps every failure it hears and never holds a caller, as a node without a process does.
    #[derive(Default)]
    pub(crate) struct RecordedFailures {
        failures: Mutex<Vec<LocalDatabaseFailure>>,
        injected: Mutex<Option<(LocalDatabaseStore, LocalDatabaseOperation)>>,
        heard: Notify,
    }

    impl RecordedFailures {
        pub(crate) fn new() -> StdArc<Self> {
            StdArc::new(Self::default())
        }

        /// The handle the consensus store reports through.
        pub(crate) fn handle(self: &StdArc<Self>) -> LocalDatabaseFailures {
            LocalDatabaseFailures::owned(LocalDatabase::Consensus, self.clone())
        }

        pub(crate) fn failures(&self) -> Vec<LocalDatabaseFailure> {
            self.failures.lock().clone()
        }

        /// Returns once a failure was recorded since the last return, including one recorded
        /// before the call.
        pub(crate) async fn heard(&self) {
            self.heard.notified().await;
        }

        /// Fails the next `operation` on `store` once, after it completed.
        pub(crate) fn fail_next(
            &self,
            store: LocalDatabaseStore,
            operation: LocalDatabaseOperation,
        ) {
            *self.injected.lock() = Some((store, operation));
        }
    }

    impl LocalDatabaseFailureOwner for RecordedFailures {
        fn record(&self, failure: LocalDatabaseFailure) {
            self.failures.lock().push(failure);
            self.heard.notify_one();
        }

        fn hold(&self) {}

        fn injects(
            &self,
            database: LocalDatabase,
            store: LocalDatabaseStore,
            operation: LocalDatabaseOperation,
        ) -> bool {
            let mut injected = self.injected.lock();
            if database == LocalDatabase::Consensus && *injected == Some((store, operation)) {
                *injected = None;
                return true;
            }
            false
        }
    }
}
