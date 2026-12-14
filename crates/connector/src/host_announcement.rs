//! A connector's registration for one announcement of its host.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The registration a host service hands a connector for the next announcement of a
//!   fact the host keeps, which the connector takes before it reads that fact and hands back to the
//!   host when it waits for the fact to change.
//! - **Depends on.** Standard futures.
//! - **Must not know.** What a host announces, how it publishes an announcement, or which service
//!   registered it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{fmt, future::Future, pin::Pin};

/// A registration for the next announcement of a fact the host keeps, such as the partitions the
/// cluster committed for an ingestor.
///
/// A host service builds it at the moment it registers, so a connector that registers before it
/// reads the fact misses no announcement: one made between the registration and the read, or after
/// both, still completes it. Nothing but the announcement completes it; it carries no timer.
pub struct HostAnnouncement {
    arrival: Pin<Box<dyn Future<Output = ()> + Send>>,
}

impl HostAnnouncement {
    /// The registration that completes when `arrival` does. A host service builds `arrival` while
    /// it registers, from the announcement it already subscribed to.
    pub fn new(arrival: impl Future<Output = ()> + Send + 'static) -> Self {
        Self {
            arrival: Box::pin(arrival),
        }
    }

    /// Waits until the announcement arrives.
    pub async fn arrived(self) {
        self.arrival.await;
    }
}

impl fmt::Debug for HostAnnouncement {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HostAnnouncement")
            .finish_non_exhaustive()
    }
}
