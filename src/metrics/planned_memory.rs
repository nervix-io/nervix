//! The memory planned for the units a node runs, as one scrape of the node exposes it.
//!
//! Layer: infrastructure.
//! - **Owns.** The Prometheus series of a server's memory plans: what a statement requests for one
//!   running copy, the branches each unit is planned with, the figures that follow for the unit,
//!   and what they come to for each domain.
//! - **Depends on.** The vocabulary's memory plans and the placement of the planned units.
//! - **Must not know.** How a plan is calculated, how a server is chosen for a unit, or what the
//!   branches that live now hold.
//!
//! The families are built from the plans one scrape is given, and nothing of them is kept: a unit
//! that has left the server, or a coverage that no longer holds, is absent from the next scrape. A
//! graph node whose partitions are not known yet has no units, and so no series.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]

use std::collections::BTreeMap;

use nervix_approx_into::ApproxInto as _;
use nervix_models::{
    ClusterNodeName, DomainName, DomainPlacement, NodeMemoryPlan, ParametrizerName,
    PhysicalMemoryClass, PlanBasis, PlannedMemory, PlannedUnitRange, PlannedUnits, Unit,
};
use prometheus::{GaugeVec, Registry, proto::MetricFamily};
use strum::AsRefStr;

use super::{
    instance_label, partition_label,
    physical_memory::{Coverage, gauges},
};

/// What a planned figure is taken from, as the `basis` label names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
enum Basis {
    /// The `MEMORY REQUEST` the statement writes.
    Request,
    /// The most the declared limits let the unit hold.
    Maximum,
}

impl From<PlanBasis> for Basis {
    fn from(basis: PlanBasis) -> Self {
        match basis {
            PlanBasis::Request => Self::Request,
            PlanBasis::Maximum => Self::Maximum,
        }
    }
}

impl From<PlannedMemory> for Coverage {
    /// A figure is partial while something it counts has no declared limit.
    fn from(planned: PlannedMemory) -> Self {
        if planned.is_partial() {
            Self::Partial
        } else {
            Self::Complete
        }
    }
}

/// The memory plans of one domain's graph, and where its units run.
pub(crate) struct DomainMemoryPlans<'scrape> {
    pub(crate) domain: &'scrape DomainName,
    pub(crate) placement: &'scrape DomainPlacement,
    pub(crate) plans: &'scrape [NodeMemoryPlan],
}

/// What one scrape exposes of the memory planned for a server.
pub(crate) struct PlannedMemorySeries<'scrape> {
    pub(crate) node: &'scrape ClusterNodeName,
    pub(crate) domains: Vec<DomainMemoryPlans<'scrape>>,
}

impl PlannedMemorySeries<'_> {
    /// The families of this scrape, built as those of the server's physical memories are.
    pub(crate) fn families(&self) -> Vec<MetricFamily> {
        let scrape = Registry::new();
        let families = PlannedFamilies::of(&scrape);
        for domain in &self.domains {
            families.export(self.node, domain);
        }
        scrape.gather()
    }
}

/// A unit that runs on the scraped server.
struct UnitHere<'plan> {
    unit: Unit,
    /// The most branches it serves of each parametrizer the node works with.
    branches: &'plan BTreeMap<ParametrizerName, u64>,
}

impl<'plan> UnitHere<'plan> {
    /// The units of `plan` that `server` runs, in their order.
    fn of(
        plan: &'plan NodeMemoryPlan,
        placement: &DomainPlacement,
        server: &ClusterNodeName,
    ) -> Vec<Self> {
        let mut here = Vec::new();
        let PlannedUnits::Scheduled { runs } = plan.units() else {
            return here;
        };
        let units = &placement.of(plan.node()).units;
        // A plan has few runs however many units it is for, so each may look through all of them.
        for run in runs {
            if !run.servers.contains_key(server) {
                continue;
            }
            let branches = &run.branches;
            match run.range {
                // Every server may run the same single unit, whichever one the schedule names.
                PlannedUnitRange::Single => here.push(Self {
                    unit: Unit::SINGLE,
                    branches,
                }),
                PlannedUnitRange::Partitions { .. } | PlannedUnitRange::Instances { .. } => {
                    for (unit, scheduled) in units {
                        if run.range.contains(*unit) && scheduled.execution_node() == Some(server) {
                            here.push(Self {
                                unit: *unit,
                                branches,
                            });
                        }
                    }
                }
            }
        }
        here
    }
}

/// The families of one scrape.
struct PlannedFamilies {
    request: GaugeVec,
    branches: GaugeVec,
    planned: GaugeVec,
    maximum: GaugeVec,
    domain: GaugeVec,
}

impl PlannedFamilies {
    fn of(scrape: &Registry) -> Self {
        Self {
            request: gauges(
                scrape,
                "nervix_graph_node_memory_request_bytes",
                "Bytes the MEMORY REQUEST of a graph node that runs on this server writes for one \
                 running copy of it. A graph node without the clause has no sample.",
                &["domain", "kind", "node", "physical_node_id", "memory_class"],
            ),
            branches: gauges(
                scrape,
                "nervix_graph_node_planned_branches",
                "Branches of one parametrizer that the memory plan counts for one unit of a graph \
                 node on this server: the share of MAX BRANCHES the unit serves. The branches \
                 that live now are in nervix_branches.",
                &[
                    "domain",
                    "kind",
                    "node",
                    "partition",
                    "instance",
                    "physical_node_id",
                    "parametrizer",
                ],
            ),
            planned: gauges(
                scrape,
                "nervix_graph_node_planned_memory_bytes",
                "Bytes one unit of a graph node on this server is planned to hold: by its MEMORY \
                 REQUEST where the statement writes one, and else the most its declared limits \
                 allow. The coverage is partial while something it can hold has no limit.",
                &[
                    "domain",
                    "kind",
                    "node",
                    "partition",
                    "instance",
                    "physical_node_id",
                    "memory_class",
                    "basis",
                    "coverage",
                ],
            ),
            maximum: gauges(
                scrape,
                "nervix_graph_node_maximum_memory_bytes",
                "The most bytes one unit of a graph node on this server can hold by the limits \
                 its statement and its parametrizers declare, whether or not it writes a MEMORY \
                 REQUEST. The coverage is partial while something it can hold has no limit.",
                &[
                    "domain",
                    "kind",
                    "node",
                    "partition",
                    "instance",
                    "physical_node_id",
                    "memory_class",
                    "coverage",
                ],
            ),
            domain: gauges(
                scrape,
                "nervix_domain_memory_planned_bytes",
                "Bytes the units of a domain that run on this server are planned to hold in all. \
                 The coverage is partial while one of their figures is.",
                &["domain", "physical_node_id", "memory_class", "coverage"],
            ),
        }
    }

    /// Exports the units of `domain` that `server` runs. A domain without any has no sample.
    fn export(&self, server: &ClusterNodeName, domain: &DomainMemoryPlans<'_>) {
        let name = domain.domain.as_str();
        // A plan counts what a graph node holds in a server's RAM.
        let class = PhysicalMemoryClass::Host.as_str();
        let mut of_domain = None;
        for plan in domain.plans {
            let units = UnitHere::of(plan, domain.placement, server);
            if units.is_empty() {
                continue;
            }
            let kind = plan.node().kind.as_str();
            let node = plan.node().identifier.as_str();
            if let Some(request) = plan.request() {
                self.request
                    .with_label_values(&[name, kind, node, server.as_str(), class])
                    .set(request.bytes().get().approx_into());
            }
            for UnitHere { unit, branches } in units {
                let partition = partition_label(unit);
                let instance = instance_label(unit);
                for (parametrizer, count) in branches {
                    self.branches
                        .with_label_values(&[
                            name,
                            kind,
                            node,
                            &partition,
                            &instance,
                            server.as_str(),
                            parametrizer.as_str(),
                        ])
                        .set((*count).approx_into());
                }
                let planned = plan.unit_planned(branches);
                self.planned
                    .with_label_values(&[
                        name,
                        kind,
                        node,
                        &partition,
                        &instance,
                        server.as_str(),
                        class,
                        Basis::from(plan.basis()).as_ref(),
                        Coverage::from(planned).as_ref(),
                    ])
                    .set(planned.known_bytes().approx_into());
                let maximum = plan.unit_maximum(branches);
                self.maximum
                    .with_label_values(&[
                        name,
                        kind,
                        node,
                        &partition,
                        &instance,
                        server.as_str(),
                        class,
                        Coverage::from(maximum).as_ref(),
                    ])
                    .set(maximum.known_bytes().approx_into());
            }
            let of_node = plan.planned_on(server);
            of_domain = Some(match of_domain {
                Some(so_far) => of_node.plus(so_far),
                None => of_node,
            });
        }
        if let Some(planned) = of_domain {
            self.domain
                .with_label_values(&[
                    name,
                    server.as_str(),
                    class,
                    Coverage::from(planned).as_ref(),
                ])
                .set(planned.known_bytes().approx_into());
        }
    }
}

#[cfg(test)]
mod tests;
