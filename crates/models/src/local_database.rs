//! The failure of a node's local database, as the database's owners report it to the node.
//!
//! Layer: vocabulary.
//! - **Owns.** Which local database failed, the part of it its owner was using, the operation that
//!   failed and its non-sensitive local cause, and the handle an owner reports the failure through.
//! - **Depends on.** The standard library.
//! - **Must not know.** The storage engine, which of its errors are genuine failures, filesystems,
//!   or how a node stops.
//!
//! A local database that cannot read, write or sync leaves the node's durable state uncertain: a
//! write that reported failure may have reached the disk, and a later write may not. The node
//! therefore stops at its first genuine local database failure and recovers from what its disk
//! really holds. The owner of the failed operation reports it through [`LocalDatabaseFailures`],
//! and the node's fatal policy, which installed the handle, decides what stopping means.
#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns local database failure vocabulary")
)]

use std::{error::Error, fmt, io};

use nervix_primitives::sync::StdArc;

/// One of a node's two local databases.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum::Display)]
#[strum(serialize_all = "snake_case")]
pub enum LocalDatabase {
    /// The node database: the registry's Models and the runtime state of graph nodes.
    Node,
    /// The consensus database: this node's Raft log, vote, state machine and snapshots.
    Consensus,
}

/// The part of a local database its owner was using when the database failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LocalDatabaseStore {
    /// The database as a whole: opening and recovering it, closing it, and the storage engine's
    /// own background work.
    Engine,
    /// The registry's stored Models.
    Registry,
    /// The runtime state graph nodes checkpoint, replicate, back up and restore.
    RuntimeState,
    /// The consensus log, with the vote and the log positions kept beside it.
    ConsensusLog,
    /// The applied consensus state machine.
    ConsensusStateMachine,
    /// The consensus snapshots.
    ConsensusSnapshot,
}

impl LocalDatabaseStore {
    fn phrase(self) -> &'static str {
        match self {
            Self::Engine => "the database",
            Self::Registry => "the registry",
            Self::RuntimeState => "runtime state",
            Self::ConsensusLog => "the consensus log",
            Self::ConsensusStateMachine => "the consensus state machine",
            Self::ConsensusSnapshot => "consensus snapshots",
        }
    }
}

impl fmt::Display for LocalDatabaseStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.phrase())
    }
}

/// The operation that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LocalDatabaseOperation {
    /// Opening the database, which also recovers it, or opening one of its keyspaces.
    Open,
    /// Reading one value or the size of one value.
    Read,
    /// Reading through an iterator or a snapshot's range.
    Iterate,
    /// Writing one value or committing a batch, including handing it to the operating system.
    Write,
    /// Making written values durable.
    Sync,
    /// Closing the database.
    Close,
    /// The storage engine's own background work: rotating, flushing and compacting tables, and
    /// maintaining its journals.
    Background,
}

impl LocalDatabaseOperation {
    fn verb(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Read => "read",
            Self::Iterate => "iterate over",
            Self::Write => "write",
            Self::Sync => "sync",
            Self::Close => "close",
            Self::Background => "run background work for",
        }
    }
}

impl fmt::Display for LocalDatabaseOperation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.verb())
    }
}

/// What the operating system or the storage engine reported, without a path or a stored byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LocalDatabaseFault {
    /// The operating system refused the operation.
    Io {
        kind: io::ErrorKind,
        /// The operating system's error number, when the failure carries one.
        code: Option<i32>,
    },
    /// The storage engine failed the operation without an operating-system cause, for example
    /// because it cannot read back what it stored.
    Engine,
    /// A background worker of the storage engine panicked.
    WorkerPanic,
}

impl LocalDatabaseFault {
    /// The cause beneath `error`: the innermost operating-system failure in its chain, or the
    /// storage engine's own failure when the chain holds none.
    pub fn of(error: &(dyn Error + 'static)) -> Self {
        let mut described = None;
        let mut next = Some(error);
        while let Some(current) = next {
            if let Some(failure) = current.downcast_ref::<io::Error>() {
                // An I/O error that wraps another error says more through that error, whose own
                // chain `source` would skip; one that wraps a message keeps its kind.
                match failure.get_ref() {
                    Some(inner) => {
                        if failure.kind() != io::ErrorKind::Other {
                            described = Some(failure.kind());
                        }
                        let inner: &(dyn Error + 'static) = inner;
                        next = Some(inner);
                        continue;
                    }
                    None => {
                        return Self::Io {
                            kind: failure.kind(),
                            code: failure.raw_os_error(),
                        };
                    }
                }
            }
            next = current.source();
        }
        match described {
            Some(kind) => Self::Io { kind, code: None },
            None => Self::Engine,
        }
    }
}

impl fmt::Display for LocalDatabaseFault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io {
                kind,
                code: Some(code),
            } => write!(formatter, "{kind} (os error {code})"),
            Self::Io { kind, code: None } => write!(formatter, "{kind}"),
            Self::Engine => formatter.write_str("the storage engine failed"),
            Self::WorkerPanic => formatter.write_str("a background worker panicked"),
        }
    }
}

/// A genuine failure of a local database: never an absent value, a conflict, a refused budget, a
/// cancellation or bad input, which keep their own typed outcomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LocalDatabaseFailure {
    pub database: LocalDatabase,
    pub store: LocalDatabaseStore,
    pub operation: LocalDatabaseOperation,
    pub fault: LocalDatabaseFault,
}

impl fmt::Display for LocalDatabaseFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.operation {
            LocalDatabaseOperation::Background => write!(
                formatter,
                "local {} database failed in background work: {}",
                self.database, self.fault
            ),
            operation => write!(
                formatter,
                "local {} database failed to {operation} {}: {}",
                self.database, self.store, self.fault
            ),
        }
    }
}

impl Error for LocalDatabaseFailure {}

/// What a node does with the failures of its local databases.
pub trait LocalDatabaseFailureOwner: Send + Sync {
    /// Records `failure` as the node's reason to stop at once. Returns promptly: the storage
    /// engine calls it on its own threads, possibly while it holds a lock.
    fn record(&self, failure: LocalDatabaseFailure);

    /// Keeps the thread that reported a failed operation from going on, when the node owns a
    /// process that exits for it, and returns at once otherwise.
    fn hold(&self);

    /// Whether a test asked `operation` on `store` of `database` to fail, once, at the boundary of
    /// its owner. Never in a node that runs no test.
    fn injects(
        &self,
        _database: LocalDatabase,
        _store: LocalDatabaseStore,
        _operation: LocalDatabaseOperation,
    ) -> bool {
        false
    }
}

/// How the owners of one local database report its failures to the node that serves from it.
#[derive(Clone)]
pub struct LocalDatabaseFailures {
    database: LocalDatabase,
    owner: Option<StdArc<dyn LocalDatabaseFailureOwner>>,
}

impl LocalDatabaseFailures {
    /// The failures of `database`, reported to `owner`.
    pub fn owned(database: LocalDatabase, owner: StdArc<dyn LocalDatabaseFailureOwner>) -> Self {
        Self {
            database,
            owner: Some(owner),
        }
    }

    /// The failures of a `database` no node serves from, such as one a tool opens to inspect: they
    /// stay the errors of the caller that met them.
    pub fn unowned(database: LocalDatabase) -> Self {
        Self {
            database,
            owner: None,
        }
    }

    pub fn database(&self) -> LocalDatabase {
        self.database
    }

    /// Records a failure the storage engine raised on one of its own threads. Returns promptly.
    pub fn record(
        &self,
        store: LocalDatabaseStore,
        operation: LocalDatabaseOperation,
        fault: LocalDatabaseFault,
    ) {
        if let Some(owner) = &self.owner {
            owner.record(self.failure(store, operation, fault));
        }
    }

    /// Reports the failed `operation` of an owner. When the node owns a process, which exits for
    /// the failure, the caller never gets past this call, so nothing can turn the failure into a
    /// warning, a retry or an acknowledgement. Otherwise the caller returns its error.
    pub fn stop(
        &self,
        store: LocalDatabaseStore,
        operation: LocalDatabaseOperation,
        fault: LocalDatabaseFault,
    ) {
        if let Some(owner) = &self.owner {
            owner.record(self.failure(store, operation, fault));
            owner.hold();
        }
    }

    /// Whether a test asked this `operation` on `store` to fail, once. An owner asks after the
    /// operation completed, so a write the test fails may have reached the disk, as a real one
    /// that reports failure may have.
    pub fn injects(&self, store: LocalDatabaseStore, operation: LocalDatabaseOperation) -> bool {
        self.owner
            .as_ref()
            .is_some_and(|owner| owner.injects(self.database, store, operation))
    }

    fn failure(
        &self,
        store: LocalDatabaseStore,
        operation: LocalDatabaseOperation,
        fault: LocalDatabaseFault,
    ) -> LocalDatabaseFailure {
        LocalDatabaseFailure {
            database: self.database,
            store,
            operation,
            fault,
        }
    }
}

impl fmt::Debug for LocalDatabaseFailures {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LocalDatabaseFailures")
            .field("database", &self.database)
            .field("owned", &self.owner.is_some())
            .finish()
    }
}

#[cfg(test)]
#[path = "local_database_tests.rs"]
mod tests;
