//! Domain-owned transport offsets, as the ingestor that reads through them sees the host's state.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The position a domain keeps for one partition of a partitioned transport in place of
//!   the transport's own consumer-group commit, where a resumed ingestor resolves its next
//!   assignment from, the registration for the next change of that assignment, and the opaque
//!   handle through which it reads, replaces and commits those positions.
//! - **Depends on.** The vocabulary's connector kinds, timestamps and external partition
//!   assignments, the host announcement a registration is, `error-stack`, and shared ownership.
//! - **Must not know.** How the host stores, replicates, places or schedules offset state, how it
//!   announces a change of an assignment, or any driver.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use async_trait::async_trait;
use error_stack::Report;
use nervix_models::{ConnectorKind, ExternalPartitionAssignment, Timestamp};
use nervix_primitives::sync::Arc;
use thiserror::Error;

use crate::HostAnnouncement;

/// The next unread offset for one partition of a transport topic.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DomainOffsetPosition {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
}

/// Where a domain-offset ingestor resolves its next assignment from.
pub enum DomainOffsetStart {
    Resume {
        positions: Vec<DomainOffsetPosition>,
        missing_partition_timestamp: Option<Timestamp>,
    },
    At(Timestamp),
}

/// Host-owned state needed to initialize one domain-offset ingestor instance.
pub struct DomainOffsetInitialization {
    pub generation: u64,
    pub start: DomainOffsetStart,
    pub assignment: Option<ExternalPartitionAssignment>,
}

/// Why host-owned offset state could not serve the ingestor of `connector`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum DomainOffsetError {
    #[error("failed to read host-owned {connector} offset state")]
    Read { connector: ConnectorKind },
    #[error("failed to replace host-owned {connector} offsets")]
    Reset { connector: ConnectorKind },
    #[error("failed to commit a host-owned {connector} offset")]
    Commit { connector: ConnectorKind },
}

pub type DomainOffsetResult<T> = Result<T, Report<DomainOffsetError>>;

/// The host's implementation of domain-owned offsets for one ingestor.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained host service is invoked by each admitted driver operation"
    )
)]
pub trait DomainOffsetServices: Send + Sync + 'static {
    fn generation(&self) -> Option<u64>;

    /// Registers for the next change of the partitions the cluster committed for this ingestor's
    /// units on its node: their appearance, a change of them, or their withdrawal. The registration
    /// counts from the moment it is taken, so a caller takes it before it reads the assignment
    /// through [`Self::initialization`].
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a resume registers once for the next change of its assignment, before it \
                      reads the assignment"
        )
    )]
    fn assignment_change(&self) -> HostAnnouncement;

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a resumed driver resolves its initial assigned offsets before consuming \
                      records"
        )
    )]
    async fn initialization(
        &self,
        partitions: &[i32],
    ) -> DomainOffsetResult<DomainOffsetInitialization>;

    /// Accepts the explicit generation start through persistence and its replica boundary.
    /// An already accepted start retains its canonical positions. Subsequent initialization of
    /// that same generation returns `Resume` with those recorded positions.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an explicit start is selected and made durable before the driver polls \
                      records; normal acknowledgements call commit instead"
        )
    )]
    async fn reset(
        &self,
        generation: u64,
        positions: Vec<DomainOffsetPosition>,
    ) -> DomainOffsetResult<()>;

    async fn commit(&self, position: DomainOffsetPosition) -> DomainOffsetResult<()>;
}

struct DomainOffsetsInner {
    services: Box<dyn DomainOffsetServices>,
}

/// Opaque access to host-owned replicated offset state.
#[derive(Clone)]
pub struct DomainOffsets {
    inner: Arc<DomainOffsetsInner>,
}

impl DomainOffsets {
    pub fn new(services: impl DomainOffsetServices) -> Self {
        Self {
            inner: Arc::new(DomainOffsetsInner {
                services: Box::new(services),
            }),
        }
    }

    pub fn generation(&self) -> Option<u64> {
        self.inner.services.generation()
    }

    /// Registers for the next change of the partitions the cluster committed for this ingestor's
    /// units on its node. A caller takes the registration before it reads them through
    /// [`Self::initialization`], so a change between the read and its wait still completes it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a resume registers once for the next change of its assignment, before it \
                      reads the assignment"
        )
    )]
    pub fn assignment_change(&self) -> HostAnnouncement {
        self.inner.services.assignment_change()
    }

    /// Where each of `partitions` starts. A caller places its partitions with it once, before it
    /// polls, and keeps the positions it placed them at.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an ingestor places its partitions from its domain's offsets once, before it \
                      polls; its recurring reads keep the positions that placement chose"
        )
    )]
    pub async fn initialization(
        &self,
        partitions: &[i32],
    ) -> DomainOffsetResult<DomainOffsetInitialization> {
        self.inner.services.initialization(partitions).await
    }

    /// Replaces every recorded position with `positions` as the start point `generation`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an explicit start point is selected and made durable once, before polling; \
                      recurring record acknowledgements call commit instead"
        )
    )]
    pub async fn reset(
        &self,
        generation: u64,
        positions: Vec<DomainOffsetPosition>,
    ) -> DomainOffsetResult<()> {
        self.inner.services.reset(generation, positions).await
    }

    pub async fn commit(&self, position: DomainOffsetPosition) -> DomainOffsetResult<()> {
        self.inner.services.commit(position).await
    }
}
