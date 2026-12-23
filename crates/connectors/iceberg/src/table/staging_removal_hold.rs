//! The hold the server's test harness puts on an Iceberg emitter's removal of the staging files of
//! a commit its catalog applied.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Holding the first such removal one emitter makes until the harness releases it, and
//!   telling the harness that the emitter reached it.
//! - **Depends on.** Execution-sensitive watch channels.
//! - **Must not know.** Product configuration, Plexus, the catalog, the staging files themselves,
//!   or what the host does while the removal waits, such as a drop or a stop deadline.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "the test harness owns the deterministic hold of an applied commit's staging \
                  file removal"
    )
)]

use meticulous::ResultExt as _;
use nervix_primitives::sync::watch;

/// One harness hold on an Iceberg emitter's removal of the staging files of a commit its catalog
/// applied. Every clone is the same hold.
///
/// The first removal that reaches the hold waits until the harness releases it, or until the host
/// ends the commit at that wait, as a drop or a stop deadline does. Every later removal goes on at
/// once.
#[derive(Clone, Debug)]
pub struct IcebergStagingRemovalHold {
    /// Set once by the first removal that reaches the hold.
    reached: watch::Sender<bool>,
    /// Set by the harness to let the held removal go on.
    released: watch::Sender<bool>,
}

impl Default for IcebergStagingRemovalHold {
    fn default() -> Self {
        Self {
            reached: watch::channel(false).0,
            released: watch::channel(false).0,
        }
    }
}

impl IcebergStagingRemovalHold {
    /// Waits until a removal has reached the hold.
    pub async fn wait_until_reached(&self) {
        self.reached
            .subscribe()
            .wait_for(|reached| *reached)
            .await
            .assured("the hold owns its sender for the full wait");
    }

    /// Lets the held removal go on, and every removal that reaches the hold after it.
    pub fn release(&self) {
        self.released.send_replace(true);
    }

    /// Holds the removal that reaches the hold first until the harness releases it.
    async fn hold_first_arrival(&self) {
        let first = self.reached.send_if_modified(|reached| {
            if *reached {
                return false;
            }
            *reached = true;
            true
        });
        if !first {
            return;
        }
        self.released
            .subscribe()
            .wait_for(|released| *released)
            .await
            .assured("the hold owns its sender for the full wait");
    }
}

/// The slot an Iceberg emitter keeps for the harness's hold on the removal of the staging files of
/// a commit its catalog applied: empty unless the harness armed a hold for the emitter.
#[derive(Clone, Debug, Default)]
pub struct ConfiguredStagingRemovalHold {
    hold: Option<IcebergStagingRemovalHold>,
}

impl ConfiguredStagingRemovalHold {
    /// A slot whose emitter waits at `hold`.
    pub fn holding(hold: IcebergStagingRemovalHold) -> Self {
        Self { hold: Some(hold) }
    }

    /// Waits while the harness holds the removal that calls it.
    pub(super) async fn hold_if_armed(&self) {
        if let Some(hold) = &self.hold {
            hold.hold_first_arrival().await;
        }
    }
}
