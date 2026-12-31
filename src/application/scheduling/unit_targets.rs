//! Eligible target nodes for moving units during a drain or failover, and why an unmovable unit
//! or placement group has nowhere to go.
//!
//! Layer: control plane.
//!
//! - **Owns.** Narrowing schedulable cluster nodes by winning placement node rules and naming the
//!   blocking node rules when no replacement node is admitted.
//! - **Depends on.** The registry's active graph for node-rule evaluation and vocabulary node and
//!   placement identifiers.
//! - **Must not know.** Consensus writes, ownership handoffs, or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use nervix_models::{
    ClusterNodeName, CommittedNodeRecord, DomainName, NodeRef, NodeUnitRef, PlacementGroup,
    PlacementName,
};

/// The cluster nodes a unit may move to on a failover or a drain: every schedulable node, narrowed
/// for each runtime node a node rule constrains to the ones its winning requirements admit,
/// together with all nodes (including cordoned ones) whose records satisfy those requirements for
/// retaining existing replicas.
pub(in crate::application) struct UnitTargets {
    schedulable: BTreeSet<ClusterNodeName>,
    constrained: BTreeMap<NodeRef, BTreeSet<ClusterNodeName>>,
    admitted: BTreeMap<NodeRef, BTreeSet<ClusterNodeName>>,
    requirement_rules: BTreeMap<NodeRef, Vec<PlacementName>>,
}

impl UnitTargets {
    /// Targets for a schedule no node rule constrains.
    #[cfg(test)]
    pub(in crate::application) fn unconstrained(schedulable: BTreeSet<ClusterNodeName>) -> Self {
        Self {
            schedulable,
            constrained: BTreeMap::new(),
            admitted: BTreeMap::new(),
            requirement_rules: BTreeMap::new(),
        }
    }

    /// Targets narrowed by the node rules of `graph`, judged by the committed `records`.
    pub(in crate::application) fn of_graph(
        graph: &crate::registry::ActiveGraph,
        domain: &DomainName,
        records: &BTreeMap<ClusterNodeName, CommittedNodeRecord>,
        schedulable: BTreeSet<ClusterNodeName>,
    ) -> error_stack::Result<Self, crate::registry::RegistryError> {
        let admitted = graph.node_rule_admitted(domain, records)?;
        let mut constrained = BTreeMap::new();
        for (node, nodes) in &admitted {
            let mut eligible = BTreeSet::new();
            for candidate in nodes {
                if schedulable.contains(candidate) {
                    eligible.insert(candidate.clone());
                }
            }
            constrained.insert(node.clone(), eligible);
        }
        let requirement_rules = graph.node_rule_requirements();
        Ok(Self {
            schedulable,
            constrained,
            admitted,
            requirement_rules,
        })
    }

    #[cfg(test)]
    pub(super) fn with_constrained(
        schedulable: BTreeSet<ClusterNodeName>,
        constrained: BTreeMap<NodeRef, BTreeSet<ClusterNodeName>>,
        requirement_rules: BTreeMap<NodeRef, Vec<PlacementName>>,
    ) -> Self {
        let admitted = constrained.clone();
        Self {
            schedulable,
            constrained,
            admitted,
            requirement_rules,
        }
    }

    pub(in crate::application) fn schedulable(&self) -> &BTreeSet<ClusterNodeName> {
        &self.schedulable
    }

    /// Where a unit of `node` may move.
    pub(in crate::application) fn of_node(&self, node: &NodeRef) -> &BTreeSet<ClusterNodeName> {
        match self.constrained.get(node) {
            Some(admitted) => admitted,
            None => &self.schedulable,
        }
    }

    /// Where a hard colocation group may move: the nodes every member may move to.
    pub(in crate::application) fn of_members(
        &self,
        members: &[NodeUnitRef],
    ) -> BTreeSet<ClusterNodeName> {
        let mut targets = self.schedulable.clone();
        for member in members {
            let admitted = self.of_node(&member.node);
            targets.retain(|node| admitted.contains(node));
        }
        targets
    }

    /// Whether `candidate` satisfies every winning `REQUIRE` rule of `node`.
    pub(in crate::application) fn admits_replica(
        &self,
        node: &NodeRef,
        candidate: &ClusterNodeName,
    ) -> bool {
        match self.admitted.get(node) {
            Some(admitted) => admitted.contains(candidate),
            None => true,
        }
    }

    /// Whether `candidate` satisfies every winning `REQUIRE` rule of every member in `members`.
    pub(in crate::application) fn admits_group_replica(
        &self,
        members: &[NodeUnitRef],
        candidate: &ClusterNodeName,
    ) -> bool {
        members
            .iter()
            .all(|member| self.admits_replica(&member.node, candidate))
    }

    /// Whether `candidate` satisfies every winning `REQUIRE` rule applicable to `member`,
    /// including every sibling in its hard colocation group if it belongs to one.
    pub(in crate::application) fn admits_member_replica(
        &self,
        placement_groups: &[PlacementGroup],
        member: &NodeUnitRef,
        candidate: &ClusterNodeName,
    ) -> bool {
        for group in placement_groups {
            if group.members.contains(member) {
                return self.admits_group_replica(&group.members, candidate);
            }
        }
        self.admits_replica(&member.node, candidate)
    }

    /// Keeps `primary` and any replica that is either offline or admitted by `node`'s winning
    /// `REQUIRE` rules, dropping live replicas on forbidden servers.
    pub(super) fn retain_unit_replicas(
        &self,
        node: &NodeRef,
        primary: Option<&ClusterNodeName>,
        assigned_nodes: Vec<ClusterNodeName>,
        live_node_ids: &BTreeSet<ClusterNodeName>,
    ) -> Vec<ClusterNodeName> {
        assigned_nodes
            .into_iter()
            .filter(|node_id| {
                primary == Some(node_id)
                    || !live_node_ids.contains(node_id)
                    || self.admits_replica(node, node_id)
            })
            .collect()
    }

    /// Keeps `primary` and any replica that is either offline or admitted by every member's
    /// winning `REQUIRE` rules, dropping live replicas on forbidden servers.
    pub(super) fn retain_group_replicas(
        &self,
        members: &[NodeUnitRef],
        primary: Option<&ClusterNodeName>,
        assigned_nodes: Vec<ClusterNodeName>,
        live_node_ids: &BTreeSet<ClusterNodeName>,
    ) -> Vec<ClusterNodeName> {
        assigned_nodes
            .into_iter()
            .filter(|node_id| {
                primary == Some(node_id)
                    || !live_node_ids.contains(node_id)
                    || self.admits_group_replica(members, node_id)
            })
            .collect()
    }

    /// Why a single runtime node has no replacement node to move to.
    pub(super) fn unmovable_node_reason(&self, node: &NodeRef) -> String {
        let mut rules = BTreeSet::new();
        if let Some(names) = self.requirement_rules.get(node) {
            for name in names {
                rules.insert(name);
            }
        }
        format_unmovable_reason(&rules)
    }

    /// Why a hard colocation group has no replacement node to move to.
    pub(super) fn unmovable_members_reason(&self, members: &[NodeUnitRef]) -> String {
        let mut rules = BTreeSet::new();
        for member in members {
            if let Some(names) = self.requirement_rules.get(&member.node) {
                for name in names {
                    rules.insert(name);
                }
            }
        }
        format_unmovable_reason(&rules)
    }
}

fn format_unmovable_reason(rules: &BTreeSet<&PlacementName>) -> String {
    if rules.is_empty() {
        return "no live schedulable replacement node remains".to_string();
    }
    let mut iter = rules.iter();
    if rules.len() == 1
        && let Some(rule) = iter.next()
    {
        return format!("no other live schedulable node satisfies placement node rule '{rule}'");
    }
    let formatted = rules
        .iter()
        .map(|rule| format!("'{rule}'"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("no other live schedulable node satisfies placement node rules {formatted}")
}
