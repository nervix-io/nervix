//! Every fact of a domain's memory report as one plain text.
//!
//! A host binding shows a report through the classes or functions of its host. Its test writes this
//! text again from what the host reads there, so one comparison covers the whole report in every
//! host language.

use std::{
    collections::BTreeMap,
    fmt::{self, Write as _},
};

use meticulous::ResultExt as _;
use nervix_models::{
    BufferMeasurement, BufferMemory, ClusterNodeName, CrowdedParametrizer, DomainMemory,
    GraphNodeHoldings, GraphNodeMemory, GraphNodeOnServer, HeldOnServer, LimitedResource,
    LimitedUse, LiveBranchCount, LiveBranches, MeasuredMemory, MemoryRoomBound, NodeMemoryPlan,
    PhysicalMemoryClass, PhysicalMemoryId, PlanBasis, PlannedMemory, ServerDomainMemory, Uncounted,
    UncountedPartitions,
};

/// The facts of a report, one for each line, in the order a host reads them. A line begins with what
/// it is about. An enumeration is written as the stable value every host reads, a flag as `true` or
/// `false`, and a value that is absent as `none`.
pub fn domain_memory_facts(memory: &DomainMemory) -> String {
    let DomainMemory {
        plans: _,
        crowded,
        branches,
        servers,
    } = memory;
    let mut facts = Facts::default();
    facts.totals("total", &memory.totals());
    for (server, on_server) in servers {
        facts.server(server, on_server);
    }
    for node in memory.graph_nodes() {
        facts.graph_node(&node);
    }
    for branches in branches {
        facts.branches(branches);
    }
    for crowded in crowded {
        let CrowdedParametrizer {
            parametrizer,
            partitions,
            max_branches,
        } = crowded;
        facts.add(format_args!(
            "crowded {parametrizer} {partitions} {max_branches}"
        ));
    }
    facts.lines
}

#[derive(Default)]
struct Facts {
    lines: String,
}

impl Facts {
    fn add(&mut self, fact: fmt::Arguments<'_>) {
        writeln!(self.lines, "{fact}").assured("writing to a String cannot fail");
    }

    fn totals(&mut self, about: &str, totals: &BTreeMap<PhysicalMemoryClass, MeasuredMemory>) {
        for (class, held) in totals {
            self.add(format_args!(
                "{about} {} {}",
                class_value(*class),
                measured(*held)
            ));
        }
    }

    fn server(&mut self, server: &ClusterNodeName, on_server: &ServerDomainMemory) {
        self.add(format_args!("server {server}"));
        match on_server {
            ServerDomainMemory::Reported { node, holdings } => {
                self.add(format_args!(
                    "reading {} {}",
                    node.held.total_bytes, node.data_limit_bytes
                ));
                let room = node.room();
                let (bound, group) = match &room.bound {
                    MemoryRoomBound::Data => (1, None),
                    MemoryRoomBound::AvailableRam => (2, None),
                    MemoryRoomBound::ControlGroup(group) => (3, Some(&group.path)),
                };
                self.add(format_args!(
                    "room {} {bound} {} {}",
                    room.bytes,
                    room.is_complete(),
                    or_none(group)
                ));
                for held in &holdings.memories {
                    self.add(format_args!(
                        "memory {} {}",
                        place(held.memory),
                        measured(held.measured)
                    ));
                }
            }
            // The graph nodes it keeps a replica of name it below as a server without holdings.
            ServerDomainMemory::Unavailable {
                reason,
                replicas: _,
            } => {
                self.add(format_args!("unavailable {reason}"));
            }
        }
    }

    fn graph_node(&mut self, memory: &GraphNodeMemory<'_>) {
        let GraphNodeMemory {
            node,
            plan,
            servers,
        } = memory;
        self.add(format_args!(
            "graph node {} {}",
            node.kind.keyword_phrase(),
            node.identifier
        ));
        match plan {
            Some(plan) => self.plan(plan),
            None => self.add(format_args!("no plan")),
        }
        self.totals("graph node total", &memory.totals());
        for (server, on_server) in servers {
            self.on_server(server, on_server);
        }
    }

    fn plan(&mut self, plan: &NodeMemoryPlan) {
        let basis = match plan.basis() {
            PlanBasis::Request => 1,
            PlanBasis::Maximum => 2,
        };
        self.add(format_args!(
            "plan {} {} {basis} {}",
            or_none(plan.request().map(|request| request.bytes())),
            planned(plan.planned()),
            planned(plan.maximum())
        ));
    }

    fn on_server(&mut self, server: &ClusterNodeName, on_server: &GraphNodeOnServer<'_>) {
        self.add(format_args!(
            "on {server} {}",
            or_none(on_server.planned.map(planned))
        ));
        match &on_server.held {
            HeldOnServer::Reported(rows) => {
                self.add(format_args!("holdings {}", rows.len()));
                for row in rows {
                    self.holdings(row);
                }
            }
            HeldOnServer::NotKnown => self.add(format_args!("holdings none")),
        }
    }

    fn holdings(&mut self, row: &GraphNodeHoldings) {
        let GraphNodeHoldings {
            node: _,
            memory,
            holdings,
        } = row;
        self.add(format_args!(
            "holds {} {} {} {}",
            place(*memory),
            measured(holdings.measured()),
            holdings.own_bytes,
            holdings.shared_bytes
        ));
        for limited in &holdings.limited {
            let LimitedUse {
                resource,
                limit_bytes,
                copies,
                used_bytes,
                fullest_bytes,
            } = limited;
            let resource = match resource {
                LimitedResource::WindowState => 1,
                LimitedResource::CarriedState => 2,
                LimitedResource::GuestMemory => 3,
                LimitedResource::GuestTables => 4,
            };
            self.add(format_args!(
                "limit {resource} {limit_bytes} {copies} {used_bytes} {fullest_bytes}"
            ));
        }
        for buffer in &holdings.buffers {
            self.buffer(buffer);
        }
    }

    fn buffer(&mut self, buffer: &BufferMemory) {
        let BufferMemory {
            connector,
            entity,
            buffer,
            measurement,
            bound,
            owners,
            limits,
        } = buffer;
        self.add(format_args!("buffer {connector} {entity} {buffer}"));
        match measurement {
            BufferMeasurement::Measured { bytes } => self.add(format_args!("buffer holds {bytes}")),
            BufferMeasurement::Unknown => self.add(format_args!("buffer bounded by {bound}")),
            _ => {}
        }
        self.add(format_args!("buffer accounting {}", measurement.state()));
        self.add(format_args!("buffer declaration {bound}"));
        let owner = owners.kind();
        let client = match owners.client() {
            Some(name) => name.as_str(),
            None => "none",
        };
        let count = match owners.count() {
            Some(count) => count.to_string(),
            None => "none".to_owned(),
        };
        self.add(format_args!("buffer owner {owner} {count} {client}"));
        for limit in limits {
            self.add(format_args!(
                "buffer limit {} {} {}",
                limit.amount, limit.unit, limit.scope
            ));
        }
    }

    fn branches(&mut self, branches: &LiveBranches) {
        let LiveBranches {
            parametrizer,
            max_branches,
            count,
        } = branches;
        match count {
            LiveBranchCount::Stopped => {
                self.add(format_args!("branches {parametrizer} {max_branches} none"));
            }
            LiveBranchCount::Running { counted, uncounted } => {
                self.add(format_args!(
                    "branches {parametrizer} {max_branches} {counted}"
                ));
                for partitions in uncounted {
                    self.uncounted(partitions);
                }
            }
        }
    }

    fn uncounted(&mut self, uncounted: &UncountedPartitions) {
        let UncountedPartitions {
            because,
            partitions,
        } = uncounted;
        match because {
            Uncounted::WithoutServer => {
                self.add(format_args!("uncounted 1 {partitions} none none"));
            }
            Uncounted::Unanswered { server, reason } => {
                self.add(format_args!("uncounted 2 {partitions} {server} {reason}"));
            }
            Uncounted::NotInstalled { server } => {
                self.add(format_args!("uncounted 3 {partitions} {server} none"));
            }
        }
    }
}

fn or_none(value: Option<impl fmt::Display>) -> String {
    match value {
        Some(value) => value.to_string(),
        None => "none".to_owned(),
    }
}

fn class_value(class: PhysicalMemoryClass) -> i32 {
    match class {
        PhysicalMemoryClass::Host => 1,
        PhysicalMemoryClass::Gpu => 2,
    }
}

/// A memory as its class, its GPU and the number of its GPU instance.
fn place(memory: PhysicalMemoryId) -> String {
    let class = class_value(memory.class());
    match memory {
        PhysicalMemoryId::HostRam => format!("{class} none none"),
        PhysicalMemoryId::Gpu(gpu) => format!("{class} {gpu} none"),
        PhysicalMemoryId::GpuInstance { gpu, instance } => format!("{class} {gpu} {instance}"),
    }
}

fn measured(held: MeasuredMemory) -> String {
    format!("{} {}", held.known_bytes(), held.is_partial())
}

fn planned(planned: PlannedMemory) -> String {
    format!("{} {}", planned.known_bytes(), planned.is_partial())
}
