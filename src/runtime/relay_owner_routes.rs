//! Where the owner of each unit of a relay runs.
//!
//! Layer: data plane.
//!
//! - **Owns.** The table of each relay unit's owner as the committed schedule places it, the
//!   committed revision that installed it, which units' owners differ between two such tables, and
//!   whether a table is behind the one another node followed.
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

/// The owner of one relay unit as a node's installed route names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct RelayUnitOwner {
    pub(in crate::runtime) node: ClusterNodeName,
    /// The committed runtime revision that installed the route, which a delivery that follows it
    /// names to `node`.
    pub(in crate::runtime) installed_by: Option<u64>,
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

    pub(in crate::runtime) fn owner_of(&self, unit: Unit) -> Option<&ClusterNodeName> {
        self.by_unit.get(&unit)
    }

    /// The owner of `unit` with the revision that installed the route to it.
    pub(in crate::runtime) fn route_to(&self, unit: Unit) -> Option<RelayUnitOwner> {
        let node = self.by_unit.get(&unit)?.clone();
        Some(RelayUnitOwner {
            node,
            installed_by: self.installed_by,
        })
    }

    /// Whether the route a delivery followed comes from a change this node has not installed yet:
    /// neither this table nor `applied`, the newest revision the node applied in full, reaches
    /// `followed`, the revision that installed that route at the delivery's sender.
    ///
    /// The table counts on its own because a node publishes a relay's routes before it has applied
    /// their revision in full, and `applied` counts because a revision that leaves the domain as it
    /// is installs no table.
    pub(in crate::runtime) fn is_behind(
        &self,
        followed: Option<u64>,
        applied: Option<u64>,
    ) -> bool {
        let Some(followed) = followed else {
            return false;
        };
        match self.installed_by.max(applied) {
            Some(reached) => reached < followed,
            None => true,
        }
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

    /// The units whose owner differs between this table and `other`.
    pub(super) fn changed_units(&self, other: &Self) -> Vec<Unit> {
        let mut units = self.by_unit.keys().copied().collect::<BTreeSet<_>>();
        units.extend(other.by_unit.keys().copied());
        units
            .into_iter()
            .filter(|unit| self.by_unit.get(unit) != other.by_unit.get(unit))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A table installed by revision `installed_by` on a node whose newest applied revision is
    /// `applied` is behind a route from revision `followed` only while neither reaches it. A route
    /// no committed revision installed is never ahead of a table.
    #[rstest::rstest]
    #[case::no_revision_installed_the_route(None, Some(1), Some(1), false)]
    #[case::nothing_installed_yet(Some(2), None, None, true)]
    #[case::both_older(Some(2), Some(1), Some(1), true)]
    #[case::the_table_is_there_before_the_node(Some(2), Some(2), Some(1), false)]
    #[case::the_node_is_there_without_a_new_table(Some(2), Some(1), Some(2), false)]
    #[case::the_node_is_there_and_never_had_a_table(Some(2), None, Some(2), false)]
    #[case::the_node_is_past_it(Some(2), Some(3), Some(3), false)]
    fn a_table_is_behind_a_route_neither_it_nor_its_node_reaches(
        #[case] followed: Option<u64>,
        #[case] installed_by: Option<u64>,
        #[case] applied: Option<u64>,
        #[case] behind: bool,
    ) {
        let table = RelayOwnerRoutes::default().at_revision(installed_by);

        assert_eq!(table.is_behind(followed, applied), behind);
    }
}
