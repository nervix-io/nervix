//! The genuine failures of the node database, classified where its owners call the storage engine.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Which storage engine errors are genuine failures of the database, the
//!   classification every owner of the node database applies to its storage calls, and the
//!   listener that reports the engine's background failures.
//! - **Depends on.** The storage engine's errors and poison notification, and the local database
//!   failure vocabulary.
//! - **Must not know.** What the database holds, or what the node does about a failure.
//!
//! A genuine failure is reported where it happens, by the owner of the storage call, before the
//! error reaches any caller: no caller can turn it into a warning, a retry, a record error or an
//! acknowledgement. Every other error keeps its typed outcome.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "classifies storage engine errors at the node database's owners"
    )
)]

use fjall::{PoisonCause, PoisonListener};
use nervix_models::{
    LocalDatabaseFailures, LocalDatabaseFault, LocalDatabaseOperation, LocalDatabaseStore,
};
use nervix_primitives::sync::StdArc;

/// Whether `error` is a genuine failure of a local database rather than an outcome its caller
/// keeps: a keyspace another owner of the same database deleted meanwhile, or a database another
/// process holds open.
pub(crate) fn is_genuine(error: &fjall::Error) -> bool {
    !matches!(error, fjall::Error::KeyspaceDeleted | fjall::Error::Locked)
}

/// Where the owner of one store of a local database reports that store's genuine failures: the
/// database's failure handle, bound to the store every report through it names.
#[derive(Clone)]
pub(crate) struct StoreFailures {
    failures: LocalDatabaseFailures,
    store: LocalDatabaseStore,
}

impl StoreFailures {
    pub(crate) fn new(failures: LocalDatabaseFailures, store: LocalDatabaseStore) -> Self {
        Self { failures, store }
    }
}

pub(crate) trait LocalDatabaseResultExt<T> {
    /// Reports a genuine failure of `operation` on the store `failures` is bound to, which stops
    /// the node; every other error stays the caller's.
    fn stop_on_failure(
        self,
        failures: &StoreFailures,
        operation: LocalDatabaseOperation,
    ) -> fjall::Result<T>;
}

impl<T> LocalDatabaseResultExt<T> for fjall::Result<T> {
    fn stop_on_failure(
        self,
        failures: &StoreFailures,
        operation: LocalDatabaseOperation,
    ) -> fjall::Result<T> {
        let StoreFailures { failures, store } = failures;
        #[cfg(any(test, feature = "testing"))]
        let result = match self {
            // The operation completed before the test failed it, as a real failure can complete
            // a write it then reports as failed.
            Ok(_) if failures.injects(*store, operation) => Err(fjall::Error::Io(
                std::io::Error::from_raw_os_error(libc::ENOSPC),
            )),
            result => result,
        };
        #[cfg(not(any(test, feature = "testing")))]
        let result = self;
        if let Err(error) = &result
            && is_genuine(error)
        {
            failures.stop(*store, operation, LocalDatabaseFault::of(error));
        }
        result
    }
}

/// The listener that reports the background failures of the database `failures` belongs to. A
/// failed write or sync returns its error to the owner that called it, which reports it with its
/// store and operation.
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

/// An owner for tests that check what the owners of a database reported.
#[cfg(test)]
pub(crate) mod testing {
    use nervix_models::{
        LocalDatabase, LocalDatabaseFailure, LocalDatabaseFailureOwner, LocalDatabaseFailures,
        LocalDatabaseOperation, LocalDatabaseStore,
    };
    use nervix_primitives::sync::{StdArc, blocking::Mutex};

    /// Keeps every failure it hears and never holds a caller, as a node without a process does.
    #[derive(Default)]
    pub(crate) struct RecordedFailures {
        failures: Mutex<Vec<LocalDatabaseFailure>>,
        injected: Mutex<Option<(LocalDatabase, LocalDatabaseStore, LocalDatabaseOperation)>>,
    }

    impl RecordedFailures {
        pub(crate) fn new() -> StdArc<Self> {
            StdArc::new(Self::default())
        }

        /// The handle the owners of `database` report through.
        pub(crate) fn handle(
            self: &StdArc<Self>,
            database: LocalDatabase,
        ) -> LocalDatabaseFailures {
            LocalDatabaseFailures::owned(database, self.clone())
        }

        pub(crate) fn failures(&self) -> Vec<LocalDatabaseFailure> {
            self.failures.lock().clone()
        }

        /// Fails the next `operation` on `store` of `database` once, after it completed.
        pub(crate) fn fail_next(
            &self,
            database: LocalDatabase,
            store: LocalDatabaseStore,
            operation: LocalDatabaseOperation,
        ) {
            *self.injected.lock() = Some((database, store, operation));
        }
    }

    impl LocalDatabaseFailureOwner for RecordedFailures {
        fn record(&self, failure: LocalDatabaseFailure) {
            self.failures.lock().push(failure);
        }

        fn hold(&self) {}

        fn injects(
            &self,
            database: LocalDatabase,
            store: LocalDatabaseStore,
            operation: LocalDatabaseOperation,
        ) -> bool {
            let mut injected = self.injected.lock();
            if *injected == Some((database, store, operation)) {
                *injected = None;
                return true;
            }
            false
        }
    }
}

#[cfg(test)]
#[path = "local_database_tests.rs"]
mod tests;
