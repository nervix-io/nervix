//! Where the owner of each unit of a relay runs.
//!
//! Layer: data plane.
//!
//! - **Owns.** The table of each relay unit's owner as the committed schedule places it, with the
//!   committed revision that installed it.
//! - **Depends on.** Cluster node names and relay units.
//! - **Must not know.** Schedules, placement policy, channels or deliveries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "owns the table of a relay's unit owners that its routes follow"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "an owner table is built and replaced when a relay's routes are installed"
    )
)]

use super::*;

/// Where the owner of each unit of one relay runs, as the committed schedule places it. A unit the
/// table does not name is owned wherever the relay runs, as on a graph no schedule has placed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(in crate::runtime) struct RelayOwnerRoutes {
    by_unit: BTreeMap<Unit, ClusterNodeName>,
    /// The committed runtime revision that installed the table; absent for one no committed
    /// revision installed.
    installed_by: Option<u64>,
}

impl RelayOwnerRoutes {
    pub(in crate::runtime) fn new(by_unit: BTreeMap<Unit, ClusterNodeName>) -> Self {
        Self {
            by_unit,
            installed_by: None,
        }
    }

    /// The table as committed runtime `revision` installs it, when a committed one does.
    pub(in crate::runtime) fn at_revision(self, revision: Option<u64>) -> Self {
        Self {
            installed_by: revision,
            ..self
        }
    }

    /// The committed runtime revision that installs the table, when a committed one does.
    pub(in crate::runtime) fn installed_by(&self) -> Option<u64> {
        self.installed_by
    }

    pub(in crate::runtime) fn owner_of(&self, unit: Unit) -> Option<&ClusterNodeName> {
        self.by_unit.get(&unit)
    }

    pub(in crate::runtime) fn units(&self) -> impl Iterator<Item = Unit> + '_ {
        self.by_unit.keys().copied()
    }

    /// The owner table of a relay that is not divided into partitions, owned on `owner`.
    #[cfg(test)]
    pub(in crate::runtime) fn single(owner: ClusterNodeName) -> Self {
        Self::new(BTreeMap::from([(Unit::SINGLE, owner)]))
    }

    /// Whether a committed schedule places the relay's owners at all. Every unit of a relay is
    /// placed by the same schedule, so either every unit has an owner here or none has.
    pub(in crate::runtime) fn is_placed(&self) -> bool {
        !self.by_unit.is_empty()
    }
}
