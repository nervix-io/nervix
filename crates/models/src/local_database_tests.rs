use std::{error::Error, fmt, io};

use nervix_primitives::sync::{
    StdArc,
    atomic::{AtomicUsize, Ordering},
};

use super::*;

/// An owner that expects to hear `expected` in order, and counts the callers it was asked to hold.
struct Expecting {
    expected: Vec<LocalDatabaseFailure>,
    heard: AtomicUsize,
    holds: AtomicUsize,
}

impl Expecting {
    fn new(expected: Vec<LocalDatabaseFailure>) -> Self {
        Self {
            expected,
            heard: AtomicUsize::new(0),
            holds: AtomicUsize::new(0),
        }
    }
}

impl LocalDatabaseFailureOwner for Expecting {
    fn record(&self, failure: LocalDatabaseFailure) {
        let index = self.heard.fetch_add(1, Ordering::Relaxed);
        assert_eq!(self.expected.get(index), Some(&failure));
    }

    fn hold(&self) {
        self.holds.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct Wrapper(Box<dyn Error + Send + Sync>);

impl fmt::Display for Wrapper {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the engine wraps its cause")
    }
}

impl Error for Wrapper {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.0.as_ref())
    }
}

#[test]
fn a_fault_is_the_innermost_operating_system_failure() {
    let full = io::Error::from_raw_os_error(28);
    assert_eq!(
        LocalDatabaseFault::of(&full),
        LocalDatabaseFault::Io {
            kind: io::ErrorKind::StorageFull,
            code: Some(28),
        }
    );

    // The storage engine wraps the operating system's error, and a carrier wraps the engine's.
    let failed_device = io::Error::from_raw_os_error(5);
    let kind = failed_device.kind();
    let wrapped = io::Error::other(Wrapper(Box::new(failed_device)));
    assert_eq!(
        LocalDatabaseFault::of(&wrapped),
        LocalDatabaseFault::Io {
            kind,
            code: Some(5),
        }
    );
}

#[test]
fn a_typed_kind_with_a_message_keeps_its_kind_and_an_engine_failure_has_none() {
    let described = io::Error::new(io::ErrorKind::StorageFull, "the volume is full");
    assert_eq!(
        LocalDatabaseFault::of(&described),
        LocalDatabaseFault::Io {
            kind: io::ErrorKind::StorageFull,
            code: None,
        }
    );

    let engine = Wrapper(Box::new(fmt::Error));
    assert_eq!(LocalDatabaseFault::of(&engine), LocalDatabaseFault::Engine);
    let opaque = io::Error::other("the engine reports no operating system cause");
    assert_eq!(LocalDatabaseFault::of(&opaque), LocalDatabaseFault::Engine);
}

#[test]
fn a_failure_names_its_database_store_operation_and_cause() {
    let failure = LocalDatabaseFailure {
        database: LocalDatabase::Node,
        store: LocalDatabaseStore::RuntimeState,
        operation: LocalDatabaseOperation::Write,
        fault: LocalDatabaseFault::Io {
            kind: io::ErrorKind::StorageFull,
            code: Some(28),
        },
    };
    assert_eq!(
        failure.to_string(),
        format!(
            "local node database failed to write runtime state: {} (os error 28)",
            io::ErrorKind::StorageFull
        )
    );

    let background = LocalDatabaseFailure {
        database: LocalDatabase::Consensus,
        store: LocalDatabaseStore::Engine,
        operation: LocalDatabaseOperation::Background,
        fault: LocalDatabaseFault::WorkerPanic,
    };
    assert_eq!(
        background.to_string(),
        "local consensus database failed in background work: a background worker panicked"
    );
}

#[test]
fn an_owner_hears_each_failure_and_holds_only_a_failed_operation() {
    let background = LocalDatabaseFailure {
        database: LocalDatabase::Consensus,
        store: LocalDatabaseStore::Engine,
        operation: LocalDatabaseOperation::Background,
        fault: LocalDatabaseFault::WorkerPanic,
    };
    let sync = LocalDatabaseFailure {
        database: LocalDatabase::Consensus,
        store: LocalDatabaseStore::ConsensusLog,
        operation: LocalDatabaseOperation::Sync,
        fault: LocalDatabaseFault::Engine,
    };
    let owner = StdArc::new(Expecting::new(vec![background, sync]));
    let failures = LocalDatabaseFailures::owned(LocalDatabase::Consensus, owner.clone());

    failures.record(background.store, background.operation, background.fault);
    assert_eq!(
        owner.holds.load(Ordering::Relaxed),
        0,
        "the engine's own threads never wait"
    );

    failures.stop(sync.store, sync.operation, sync.fault);
    assert_eq!(owner.heard.load(Ordering::Relaxed), 2);
    assert_eq!(owner.holds.load(Ordering::Relaxed), 1);
}

#[test]
fn an_unowned_database_keeps_its_failures_with_the_caller() {
    let failures = LocalDatabaseFailures::unowned(LocalDatabase::Node);
    failures.stop(
        LocalDatabaseStore::RuntimeState,
        LocalDatabaseOperation::Read,
        LocalDatabaseFault::Engine,
    );
    assert_eq!(failures.database(), LocalDatabase::Node);
}
