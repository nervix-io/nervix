//! Scenario holds on an Iceberg emitter's removal of the staging files of a commit its catalog
//! applied.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The hold a scenario arms for one emitter, the slot handed to that emitter wherever a
//!   node opens it, the wait for the emitter to reach the hold and the release of every hold.
//! - **Depends on.** Vocabulary emitter identities, the Iceberg connector's hold and the shared
//!   injector facade.
//! - **Must not know.** Staging files, catalogs, commits, drops or placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "owns the scenario holds of Iceberg staging file removals"
    )
)]

use ahash::RandomState;
use meticulous::OptionExt as _;
use nervix_connector_iceberg::{ConfiguredStagingRemovalHold, IcebergStagingRemovalHold};
use nervix_models::EmitterName;
use nervix_primitives::collections::DashMap;

use super::FaultInjection;

/// The holds one scenario armed, by the emitter whose removal each one holds.
#[derive(Debug, Default)]
pub(super) struct IcebergStagingRemovalHolds {
    holds: DashMap<EmitterName, IcebergStagingRemovalHold, RandomState>,
}

impl FaultInjection {
    /// Holds the first removal of the staging files of a commit its catalog applied that Iceberg
    /// emitter `emitter` makes, on whichever node opens the emitter after this, until the scenario
    /// releases every hold or the host ends that commit at the hold, as a drop does.
    pub fn hold_iceberg_staging_removal(&self, emitter: EmitterName) {
        let replaced = self
            .inner
            .iceberg_staging_removals
            .holds
            .insert(emitter, IcebergStagingRemovalHold::default());
        assert!(
            replaced.is_none(),
            "a scenario arms one staging file removal hold for each emitter"
        );
    }

    /// Waits until Iceberg emitter `emitter` reaches the hold the scenario armed for it.
    pub async fn wait_until_iceberg_staging_removal_held(&self, emitter: &EmitterName) {
        let hold = self.armed_iceberg_staging_removal(emitter).verified(
            "the scenario armed a staging file removal hold for the emitter it waits for",
        );
        hold.wait_until_reached().await;
    }

    /// Releases every staging file removal hold the scenario armed, the removals they hold included.
    pub fn release_all_iceberg_staging_removals(&self) {
        for hold in &self.inner.iceberg_staging_removals.holds {
            hold.release();
        }
        self.inner.iceberg_staging_removals.holds.clear();
    }

    /// The hold slot the Iceberg emitter `emitter` opens with: the hold the scenario armed for it,
    /// or an empty slot.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "hands the hold its scenario armed to one emitter construction"
        )
    )]
    pub(crate) fn iceberg_staging_removal_hold(
        &self,
        emitter: &EmitterName,
    ) -> ConfiguredStagingRemovalHold {
        match self.armed_iceberg_staging_removal(emitter) {
            Some(hold) => ConfiguredStagingRemovalHold::holding(hold),
            None => ConfiguredStagingRemovalHold::default(),
        }
    }

    /// The hold the scenario armed for `emitter`, cloned so that no map guard outlives the call.
    fn armed_iceberg_staging_removal(
        &self,
        emitter: &EmitterName,
    ) -> Option<IcebergStagingRemovalHold> {
        let hold = self.inner.iceberg_staging_removals.holds.get(emitter)?;
        Some(hold.clone())
    }
}
