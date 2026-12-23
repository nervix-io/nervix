//! Which hostnames a revision hands from one domain to another on this node, and what a domain that
//! gives one up goes on running until the next owner answers.
//!
//! Layer: decisions.
//!
//! - **Owns.** Comparing the ingestors that answer each hostname on one node with the ones a
//!   committed revision gives the hostname to; which hostnames therefore keep their previous owners
//!   for now, and whom each waits for; the schedule a previous owner runs meanwhile; and which
//!   routes stay as they are when the node could not bring every domain to the revision.
//! - **Depends on.** Scheduled vocabulary, the plans of the revision's domains, how rows travel
//!   through a schedule and the classification of schedule changes.
//! - **Must not know.** How a hostname is published or switched, runtime tasks, listeners or
//!   certificates.
//!
//! A revision can release a hostname in one domain and claim it in another. A node that is behind
//! takes both changes at once, yet the claiming domain's ingestors start only after the whole
//! cluster prepared the revision. Until then the releasing domain goes on answering with the routes
//! it had, so the node never answers with routes of both, nor with none.
//!
//! Such a domain runs the revision meanwhile, and beside it only the ingestors that answer and the
//! definitions they read. It can go on only while the revision leaves everything behind those
//! ingestors in place: a node the revision drops is destroyed with the rows it holds, so a request
//! accepted into a graph that lost a part would be answered and then lost.
//!
//! A node takes a revision one domain after another, and a domain that fails keeps the ones after
//! it from the revision. What the revision changes in the domains that did take it is published all
//! the same, since a domain can go on failing for long. A hostname that passes to or from a domain
//! that is still behind waits for it, so neither of the two shows without the other.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use nervix_models::{
    ClusterNodeName, ClusterSchedule, DomainName, DomainNodeRef, DomainState, DomainStatus,
    EndpointName, ModelKind, NodePlacement, NodeRef, NodeSchedule, ScheduledDomain,
};
use nervix_primitives::sync::Arc;

use super::{
    ScheduleDelta,
    execution_revision::{
        ExecutionRevision, InstalledSchedule, PlannedClusterRevision, PlannedDomainChange,
    },
    references::ConfigurationReferences,
    swap_stop_order::RecordFlow,
};

/// What one node serves when it plans a revision.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ServedHostnames {
    /// The ingestors that answer each published hostname: a source of each is bound to one of its
    /// routes.
    pub(crate) ingestors: BTreeMap<String, BTreeSet<DomainNodeRef>>,
    /// The start version of each domain whose graph runs here. A domain the node keeps stopped has
    /// none.
    pub(crate) running: BTreeMap<DomainName, u64>,
}

/// A hostname whose previous owners go on answering on this node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeldHostname {
    /// The domains the hostname passes between. The routes they have stay until the node switches
    /// the hostname, while a domain that shares it and stays on it follows the revision.
    pub(crate) parties: BTreeSet<DomainName>,
    /// The ingestors that answered the hostname when the revision was planned. The routes that stay
    /// reach no other ingestor of a party.
    pub(crate) serving: BTreeSet<DomainNodeRef>,
    /// Every ingestor of the next owners on this hostname. The node switches the hostname once each
    /// of them answers.
    pub(crate) awaited: BTreeSet<DomainNodeRef>,
}

/// What a domain that gives a hostname up runs until the node switches it.
#[derive(Clone)]
pub(crate) struct HeldGiver {
    /// The revision's schedule of the domain, with what the domain still needs to answer.
    pub(crate) schedule: ScheduledDomain,
    /// The plans of `schedule`.
    pub(crate) revision: Arc<ExecutionRevision>,
    /// The ingestors of `schedule` that the revision drops.
    pub(crate) released_ingestors: BTreeSet<DomainNodeRef>,
    /// The endpoints of `schedule` that the revision drops.
    pub(crate) released_endpoints: BTreeSet<EndpointName>,
}

/// The hostnames of one revision that keep their previous owners on this node, and those owners.
#[derive(Clone, Default)]
pub(crate) struct HostnameTransfers {
    pub(crate) hostnames: BTreeMap<String, HeldHostname>,
    pub(crate) givers: BTreeMap<DomainName, HeldGiver>,
}

/// What stays as it is on a node that could not bring every domain to a revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnfinishedPass {
    /// The domains whose executions do not run the revision. All their routes stay.
    pub(crate) behind: BTreeSet<DomainName>,
    /// The hostnames that pass between domains of which at least one is behind, with those domains.
    /// The routes each of them has on the hostname stay.
    pub(crate) passing: BTreeMap<String, BTreeSet<DomainName>>,
}

/// What decides which routes a pass that failed leaves as they are.
pub(crate) struct UnfinishedPassQuestion<'a> {
    /// The plan of the pass.
    pub(crate) plan: &'a PlannedClusterRevision,
    /// The committed status of each domain of the revision.
    pub(crate) statuses: &'a BTreeMap<DomainName, DomainStatus>,
    /// The domains with a route on each hostname now.
    pub(crate) published: &'a BTreeMap<String, BTreeSet<DomainName>>,
    /// The domains whose executions do not run the revision.
    pub(crate) behind: BTreeSet<DomainName>,
}

/// What decides the hostname transfers of one revision on one node.
pub(in crate::registry) struct HostnameTransferQuestion<'a> {
    pub(in crate::registry) node: &'a ClusterNodeName,
    pub(in crate::registry) served: &'a ServedHostnames,
    /// The schedule each domain's execution runs on this node.
    pub(in crate::registry) installed: &'a InstalledSchedule,
    pub(in crate::registry) desired: &'a ClusterSchedule,
    /// The committed state of every domain of the revision.
    pub(in crate::registry) domains: &'a BTreeMap<DomainName, DomainState>,
    /// The plans of `desired`.
    pub(in crate::registry) revisions: &'a BTreeMap<DomainName, PlannedDomainChange>,
}

/// A hostname the revision takes from one ingestor that answers it here and gives to another that
/// does not.
struct Transfer<'a> {
    /// The ingestors that answer it now.
    serving: &'a BTreeSet<DomainNodeRef>,
    /// The ingestors that answer it now and do not in the revision.
    given: BTreeSet<&'a DomainNodeRef>,
    /// The domains with an ingestor that answers it in the revision and does not now.
    claimants: BTreeSet<DomainName>,
    /// Every ingestor of the claimants on it. A domain that takes a hostname over is rebuilt, so
    /// one of its ingestors that answers the hostname already starts again as well.
    awaited: BTreeSet<DomainNodeRef>,
}

/// A domain that gives up at least one hostname and that the revision leaves running.
struct Giver<'a> {
    node: &'a ClusterNodeName,
    domain: &'a DomainName,
    /// What the domain's execution runs on this node.
    installed: &'a ScheduledDomain,
    desired: &'a ScheduledDomain,
    /// The plans of `desired`.
    committed: &'a ExecutionRevision,
}

impl<'a> HostnameTransferQuestion<'a> {
    /// The hostnames that keep their previous owners when this node installs the revision.
    ///
    /// A hostname that only loses an owner or only gains one is no transfer. One whose previous
    /// owners cannot all go on follows the revision at once, whole.
    pub(in crate::registry) fn decide(&self) -> HostnameTransfers {
        let mut transfers = self.transfers();
        // An ingestor that cannot go on keeps back only the hostnames it answers itself, so each is
        // judged alone, and then its domain with all of those that can. Every round but the last
        // gives up at least one hostname.
        loop {
            let mut going_on = BTreeMap::<&DomainName, BTreeSet<&DomainNodeRef>>::new();
            let mut unable = BTreeSet::new();
            for transfer in transfers.values() {
                for ingestor in &transfer.given {
                    if self.goes_on(ingestor) {
                        going_on
                            .entry(&ingestor.domain)
                            .or_default()
                            .insert(ingestor);
                    } else {
                        unable.insert(*ingestor);
                    }
                }
            }
            let mut givers = BTreeMap::new();
            for (domain, ingestors) in going_on {
                let held = match self.giver(domain) {
                    Some(giver) => giver.hold(&ingestors),
                    None => None,
                };
                match held {
                    Some(held) => {
                        givers.insert(domain.clone(), held);
                    }
                    None => unable.extend(ingestors),
                }
            }
            if unable.is_empty() {
                return HostnameTransfers::between(transfers, givers);
            }
            transfers.retain(|_, transfer| transfer.given.is_disjoint(&unable));
        }
    }

    /// Whether the domain of `ingestor` keeps running with everything a request the ingestor accepts
    /// still needs.
    fn goes_on(&self, ingestor: &DomainNodeRef) -> bool {
        match self.giver(&ingestor.domain) {
            Some(giver) => giver.graph_behind(&ingestor.node).is_some(),
            None => false,
        }
    }

    /// `domain` as one that gives hostnames up, or none when the revision does not leave it running
    /// under the start its graph runs here since.
    fn giver(&self, domain: &DomainName) -> Option<Giver<'a>> {
        let (domain, change) = self.revisions.get_key_value(domain)?;
        let state = self.domains.get(domain)?;
        let started = self.served.running.get(domain)?;
        if state.status != DomainStatus::Running || state.start_version != *started {
            return None;
        }
        Some(Giver {
            node: self.node,
            domain,
            installed: self.installed.domain(domain)?,
            desired: self.desired.domain(domain)?,
            committed: &change.revision,
        })
    }

    /// Every hostname the revision takes from one ingestor that answers it here and gives to
    /// another that does not.
    fn transfers(&self) -> BTreeMap<&'a str, Transfer<'a>> {
        let owners = self.next_owners();
        let mut transfers = BTreeMap::new();
        for (hostname, serving) in &self.served.ingestors {
            let Some(next) = owners.get(hostname.as_str()) else {
                continue;
            };
            let mut given = BTreeSet::new();
            for ingestor in serving {
                if !next.contains(ingestor) {
                    given.insert(ingestor);
                }
            }
            let mut claimants = BTreeSet::new();
            for ingestor in next.difference(serving) {
                claimants.insert(ingestor.domain.clone());
            }
            if given.is_empty() || claimants.is_empty() {
                continue;
            }
            let mut awaited = BTreeSet::new();
            for ingestor in next {
                if claimants.contains(&ingestor.domain) {
                    awaited.insert(ingestor.clone());
                }
            }
            transfers.insert(
                hostname.as_str(),
                Transfer {
                    serving,
                    given,
                    claimants,
                    awaited,
                },
            );
        }
        transfers
    }

    /// The ingestors the revision gives each hostname to. An ingestor owns its hostnames whether or
    /// not the revision places its listener on this node: a revision planned while the node counted
    /// as lost places none here, and the next one does.
    fn next_owners(&self) -> BTreeMap<&'a str, BTreeSet<DomainNodeRef>> {
        let mut owners = BTreeMap::<&str, BTreeSet<DomainNodeRef>>::new();
        for (domain, change) in self.revisions {
            let Some(state) = self.domains.get(domain) else {
                continue;
            };
            if !publishes_routes(&state.status) {
                continue;
            }
            for plan in change.revision.entrypoints.ingestors() {
                let Some(endpoint) = plan.endpoint() else {
                    continue;
                };
                let Some(endpoint) = change.revision.activation.endpoints.get(endpoint) else {
                    continue;
                };
                let ingestor = DomainNodeRef::node_in(
                    domain.clone(),
                    ModelKind::Ingestor,
                    &plan.ingestor.name,
                );
                for hostname in &endpoint.hostnames {
                    owners
                        .entry(hostname.as_str())
                        .or_default()
                        .insert(ingestor.clone());
                }
            }
        }
        owners
    }
}

impl Giver<'_> {
    /// Every node a request that `ingestor` accepts needs once the domain runs the revision, or
    /// none when `ingestor` cannot go on: the revision keeps it but takes the hostname from it, or
    /// takes away a node its rows pass, or ends one that runs elsewhere.
    fn graph_behind(&self, ingestor: &NodeRef) -> Option<BTreeSet<NodeRef>> {
        if self.desired.schedule.nodes.contains_key(ingestor) {
            return None;
        }
        let declared = self.installed.schedule.nodes.get(ingestor)?;
        let mut behind = BTreeSet::new();
        for named in ConfigurationReferences::of(&declared.config).nodes() {
            if !named.kind.is_schedulable() {
                continue;
            }
            if !self.desired.schedule.nodes.contains_key(named) {
                return None;
            }
            behind.insert(named.clone());
        }

        let installed = RecordFlow::of(&self.installed.schedule);
        let desired = RecordFlow::of(&self.desired.schedule);
        let downstream = installed.downstream_of(ingestor);
        for reader in downstream.readers {
            for relay in installed.access(&reader).intake() {
                if downstream.relays.contains(relay) && !desired.reads(&reader, relay) {
                    return None;
                }
            }
            for read in &desired.access(&reader).state_reads {
                behind.insert(NodeRef::new(ModelKind::Relay, read.relay));
            }
            behind.insert(reader);
        }
        for relay in downstream.relays {
            behind.insert(NodeRef::new(ModelKind::Relay, relay));
        }

        let mut parametrizers = BTreeSet::new();
        for node in &behind {
            let Some(scheduled) = self.desired.schedule.nodes.get(node) else {
                continue;
            };
            if let Some(parametrization) = &scheduled.resolved_parametrization
                && let Some(parametrizer) = parametrization.parametrizer()
            {
                parametrizers.insert(NodeRef::new(ModelKind::Parametrizer, parametrizer));
            }
        }
        behind.extend(parametrizers);

        for node in &behind {
            self.placement(node)?;
        }
        Some(behind)
    }

    /// Where the units of `node` run while the domain goes on: where the revision places them, and
    /// on this node for a unit the revision places nowhere and this node ran. None when such a unit
    /// ran on another node, which the revision ends there.
    ///
    /// The revision places a unit nowhere while only a lost node may run it, and a node that was
    /// away counts as lost until the first revision planned after its return.
    fn placement(&self, node: &NodeRef) -> Option<NodePlacement> {
        let mut placement = self.desired.placement.of(node).clone();
        let installed = self.installed.placement.of(node);
        for (unit, scheduled) in &mut placement.units {
            if !scheduled.nodes().is_empty() {
                continue;
            }
            let Some(ran) = installed.unit(*unit) else {
                continue;
            };
            if ran.nodes().is_empty() {
                continue;
            }
            if !ran.is_primary_on(self.node) {
                return None;
            }
            scheduled.primary_node = Some(self.node.clone());
            scheduled.assigned_nodes = vec![self.node.clone()];
        }
        Some(placement)
    }

    /// What the domain runs to go on answering through `ingestors`, each of which can go on by
    /// itself. None when taking the revision beside them would end them: it rebuilds the domain or
    /// replaces one of them.
    fn hold(&self, ingestors: &BTreeSet<&DomainNodeRef>) -> Option<HeldGiver> {
        let mut schedule = self.desired.clone();
        for ingestor in ingestors {
            for node in self.graph_behind(&ingestor.node)? {
                let placement = self.placement(&node)?;
                schedule.placement.place(node, placement);
            }
        }

        let mut released_ingestors = BTreeSet::new();
        let mut released_endpoints = BTreeSet::new();
        for placed in self.installed.nodes() {
            let identity = placed.identity();
            if schedule.schedule.nodes.contains_key(&identity) {
                continue;
            }
            // A definition runs nothing by itself, so each one the ingestors may read stays.
            let dropped = DomainNodeRef::new(self.domain.clone(), identity.clone());
            if ingestors.contains(&dropped) {
                released_ingestors.insert(dropped);
            } else if identity.kind.is_schedulable() {
                continue;
            } else if identity.kind == ModelKind::Endpoint {
                released_endpoints.insert(EndpointName::from(&identity.identifier));
            }
            let NodeSchedule { node, placement } = placed.cloned();
            schedule.schedule.nodes.insert(identity.clone(), node);
            schedule.placement.place(identity, placement);
        }

        match ScheduleDelta::between(Some(self.installed), Some(&schedule)) {
            ScheduleDelta::Unchanged | ScheduleDelta::Dynamic(_) => {}
            ScheduleDelta::EntitySwap {
                entities,
                reassignments: _,
                dynamic_updates: _,
            } => {
                for ingestor in ingestors {
                    if entities.binary_search(&ingestor.node).is_ok() {
                        return None;
                    }
                }
            }
            ScheduleDelta::Rebuild => return None,
        }
        // A definition the revision changed can no longer fit what only the ingestors still read.
        let Ok(revision) = ExecutionRevision::held(&schedule, self.committed) else {
            return None;
        };
        Some(HeldGiver {
            schedule,
            revision,
            released_ingestors,
            released_endpoints,
        })
    }
}

impl UnfinishedPassQuestion<'_> {
    pub(crate) fn decide(self) -> UnfinishedPass {
        let declared = self.declared();
        let mut passing = BTreeMap::new();
        for (hostname, publishing) in self.published {
            // The plan already named the domains of a hostname it holds.
            if self.plan.transfers.hostnames.contains_key(hostname) {
                continue;
            }
            let Some(next) = declared.get(hostname.as_str()) else {
                continue;
            };
            let givers = publishing
                .difference(next)
                .cloned()
                .collect::<BTreeSet<_>>();
            let claimants = next
                .difference(publishing)
                .cloned()
                .collect::<BTreeSet<_>>();
            if givers.is_empty() || claimants.is_empty() {
                continue;
            }
            if givers.is_disjoint(&self.behind) && claimants.is_disjoint(&self.behind) {
                continue;
            }
            let mut parties = givers;
            parties.extend(claimants);
            passing.insert(hostname.clone(), parties);
        }
        UnfinishedPass {
            behind: self.behind,
            passing,
        }
    }

    /// The domains the revision gives a route on each hostname.
    fn declared(&self) -> BTreeMap<&str, BTreeSet<DomainName>> {
        let mut declared = BTreeMap::<&str, BTreeSet<DomainName>>::new();
        for (domain, change) in &self.plan.domains {
            let Some(status) = self.statuses.get(domain) else {
                continue;
            };
            if !publishes_routes(status) {
                continue;
            }
            let giver = self.plan.transfers.givers.get(domain);
            for (name, endpoint) in &change.revision.activation.endpoints {
                if giver.is_some_and(|giver| giver.released_endpoints.contains(name)) {
                    continue;
                }
                for hostname in &endpoint.hostnames {
                    declared
                        .entry(hostname.as_str())
                        .or_default()
                        .insert(domain.clone());
                }
            }
        }
        declared
    }
}

/// Whether requests resolve the routes of a domain with this committed status.
fn publishes_routes(status: &DomainStatus) -> bool {
    match status {
        DomainStatus::Running | DomainStatus::Paused => true,
        DomainStatus::Stopping | DomainStatus::Stopped => false,
    }
}

impl UnfinishedPass {
    /// Whether the routes `domain` has on `hostname` stay as they are.
    pub(crate) fn keeps(&self, hostname: &str, domain: &DomainName) -> bool {
        if self.behind.contains(domain) {
            return true;
        }
        match self.passing.get(hostname) {
            Some(parties) => parties.contains(domain),
            None => false,
        }
    }
}

impl HostnameTransfers {
    fn between(
        transfers: BTreeMap<&str, Transfer<'_>>,
        givers: BTreeMap<DomainName, HeldGiver>,
    ) -> Self {
        let mut hostnames = BTreeMap::new();
        for (hostname, transfer) in transfers {
            let mut parties = transfer.claimants;
            for ingestor in transfer.given {
                parties.insert(ingestor.domain.clone());
            }
            hostnames.insert(
                hostname.to_owned(),
                HeldHostname {
                    parties,
                    serving: transfer.serving.clone(),
                    awaited: transfer.awaited,
                },
            );
        }
        Self { hostnames, givers }
    }
}

#[cfg(test)]
#[path = "hostname_transfer_tests.rs"]
mod tests;
