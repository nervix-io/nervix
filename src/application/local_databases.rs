//! What a node does when one of its local databases fails.
//!
//! Layer: control plane.
//! - **Owns.** The owner of a node's local database failures, which makes the first one the node's
//!   immediate fatal cause and keeps the caller that met it from going on while the process exits.
//! - **Depends on.** The shutdown coordinator's fatal decision and the process watchdog's hold.
//! - **Must not know.** The storage engine, which of its errors are genuine failures, or what the
//!   databases hold.
//!
//! A database that cannot read, write or sync leaves what the node holds on disk uncertain, so the
//! node saves, drains and hands off nothing more: it exits, and its next start recovers from what
//! the disk really holds. The owners of the databases classify the failures and report the genuine
//! ones here; see the shutdown chapter.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "turns local database failures into the node's fatal decision"
    )
)]

use nervix_models::{
    LocalDatabase, LocalDatabaseFailure, LocalDatabaseFailureOwner, LocalDatabaseFailures,
};
#[cfg(all(
    feature = "testing",
    not(any(feature = "shuttle", feature = "turmoil"))
))]
use nervix_models::{LocalDatabaseOperation, LocalDatabaseStore};
use nervix_primitives::sync::StdArc;

use super::shutdown::{FatalCause, ShutdownCoordinator};

/// The reporting handles of a node's two local databases, which share one owner.
#[derive(Clone, Debug)]
pub(in crate::application) struct LocalDatabaseHandles {
    pub(in crate::application) node: LocalDatabaseFailures,
    pub(in crate::application) consensus: LocalDatabaseFailures,
}

impl LocalDatabaseHandles {
    /// The handles whose failures stop the node `shutdown` coordinates.
    pub(in crate::application) fn of(shutdown: &ShutdownCoordinator) -> Self {
        let owner: StdArc<dyn LocalDatabaseFailureOwner> = StdArc::new(NodeLocalDatabases {
            shutdown: shutdown.clone(),
            #[cfg(all(
                feature = "testing",
                not(any(feature = "shuttle", feature = "turmoil"))
            ))]
            injected: super::local_database_testing::InjectedFailure::from_environment(),
        });
        Self {
            node: LocalDatabaseFailures::owned(LocalDatabase::Node, owner.clone()),
            consensus: LocalDatabaseFailures::owned(LocalDatabase::Consensus, owner),
        }
    }
}

struct NodeLocalDatabases {
    shutdown: ShutdownCoordinator,
    /// The failure a real-process scenario asked this node's databases to report.
    #[cfg(all(
        feature = "testing",
        not(any(feature = "shuttle", feature = "turmoil"))
    ))]
    injected: super::local_database_testing::InjectedFailure,
}

impl LocalDatabaseFailureOwner for NodeLocalDatabases {
    fn record(&self, failure: LocalDatabaseFailure) {
        if self
            .shutdown
            .require_immediate_fatal_exit(FatalCause::LocalDatabase(failure))
        {
            // The watchdog already has the cause, so a log sink that blocks delays only this
            // record, never the exit.
            tracing::error!(cause = %failure, "local database failed; stopping this node at once");
        }
    }

    fn hold(&self) {
        #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
        super::process_exit::fatal::hold_until_exit();
    }

    #[cfg(all(
        feature = "testing",
        not(any(feature = "shuttle", feature = "turmoil"))
    ))]
    fn injects(
        &self,
        database: LocalDatabase,
        store: LocalDatabaseStore,
        operation: LocalDatabaseOperation,
    ) -> bool {
        self.injected.take(database, store, operation)
    }
}
