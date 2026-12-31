//! The retained memory report of a domain through the exported C ABI.

use std::fmt::Write as _;

use nervix_arbitrary::{Arbitrary, Domain, domain_memory_facts};

use super::*;
use crate::{
    DomainMemory, LimitedResource, MemoryRoomBound, PhysicalMemoryClass, PlanBasis,
    UncountedReason, nx_domain_memory_branches, nx_domain_memory_branches_count,
    nx_domain_memory_crowded, nx_domain_memory_crowded_count, nx_domain_memory_free,
    nx_domain_memory_graph_node, nx_domain_memory_graph_node_count,
    nx_domain_memory_graph_node_plan, nx_domain_memory_graph_node_request,
    nx_domain_memory_graph_node_server, nx_domain_memory_graph_node_server_planned,
    nx_domain_memory_graph_node_total, nx_domain_memory_holdings, nx_domain_memory_holdings_buffer,
    nx_domain_memory_holdings_buffer_bounded_by, nx_domain_memory_holdings_buffer_details,
    nx_domain_memory_holdings_buffer_held, nx_domain_memory_holdings_buffer_limit,
    nx_domain_memory_holdings_gpu, nx_domain_memory_holdings_limit, nx_domain_memory_server,
    nx_domain_memory_server_control_group, nx_domain_memory_server_count,
    nx_domain_memory_server_memory, nx_domain_memory_server_memory_gpu,
    nx_domain_memory_server_reading, nx_domain_memory_server_unavailable, nx_domain_memory_total,
    nx_domain_memory_total_count, nx_domain_memory_uncounted, nx_domain_memory_uncounted_detail,
    nx_domain_memory_uncounted_server, nx_outcome_domain_memory,
};

fn described(memory: Option<nervix_models::DomainMemory>) -> *mut Outcome {
    let mut outcome = command_outcome(
        CommandDisposition::Completed {
            already_existed: false,
        },
        false,
    );
    outcome.domain_memory = memory.map(Box::new);
    Box::into_raw(Box::new(Outcome::new(outcome)))
}

/// The bytes an accessor lent, which live as long as the report they were read from.
struct Lent {
    data: *const u8,
    len: usize,
}

impl Lent {
    const NOTHING: Self = Self {
        data: ptr::null(),
        len: 0,
    };

    /// # Safety
    /// An accessor of a report that is still live wrote these bytes.
    unsafe fn text(&self) -> &str {
        // SAFETY: the caller passes one accessor's bytes, which its live report owns.
        let bytes = unsafe { slice::from_raw_parts(self.data, self.len) };
        str::from_utf8(bytes).assured("every text of a report is UTF-8")
    }
}

/// A measured or planned figure as the C ABI writes it.
#[derive(Default)]
struct Figure {
    bytes: u64,
    at_least: bool,
}

impl Figure {
    fn text(&self) -> String {
        format!("{} {}", self.bytes, self.at_least)
    }
}

/// A report as a C host holds it, read through the exported functions alone. Each method returns
/// what the functions wrote for one entry, or `None` when they said that there is none.
struct Report {
    memory: *mut DomainMemory,
}

impl Drop for Report {
    fn drop(&mut self) {
        // SAFETY: the report owns its handle, and nothing it lent outlives it.
        unsafe { nx_domain_memory_free(self.memory) };
    }
}

impl Report {
    /// Takes the report of `outcome` and frees the outcome, which the report outlives.
    fn of(outcome: *mut Outcome) -> Self {
        let mut memory = ptr::null_mut();
        // SAFETY: the outcome is live until it is freed here, and the output is writable.
        unsafe {
            succeeded(nx_outcome_domain_memory(outcome, &mut memory));
            nx_outcome_free(outcome);
        }
        Self { memory }
    }

    fn total(&self, index: usize) -> Option<String> {
        let mut class = PhysicalMemoryClass::Host;
        let mut held = Figure::default();
        // SAFETY: the report is live and every output writable.
        let listed = unsafe {
            nx_domain_memory_total(
                self.memory,
                index,
                &mut class,
                &mut held.bytes,
                &mut held.at_least,
            )
        };
        listed.then(|| format!("{} {}", header_value(class), held.text()))
    }

    /// The facts of one server.
    fn server(&self, index: usize) -> Option<String> {
        let mut name = Lent::NOTHING;
        let mut memories = 0;
        // SAFETY: the report is live, every output writable and every text read while it lives.
        let mut facts = unsafe {
            if !nx_domain_memory_server(
                self.memory,
                index,
                &mut name.data,
                &mut name.len,
                &mut memories,
            ) {
                return None;
            }
            format!("server {}\n", name.text())
        };
        match (self.unavailable(index), self.reading(index)) {
            (Some(reason), None) => {
                assert_eq!(memories, 0, "nothing is known of the server's memories");
                facts.push_str(&format!("unavailable {reason}\n"));
            }
            (None, Some(reading)) => facts.push_str(&reading),
            (unavailable, reading) => {
                panic!("a server either answers or does not: {unavailable:?}, {reading:?}")
            }
        }
        for memory in 0..memories {
            let held = self
                .server_memory(index, memory)
                .assured("the server's memories are counted");
            facts.push_str(&format!("memory {held}\n"));
        }
        assert_eq!(self.server_memory(index, memories), None);
        Some(facts)
    }

    fn unavailable(&self, index: usize) -> Option<String> {
        let mut reason = Lent::NOTHING;
        // SAFETY: the report is live, every output writable and the text read while it lives.
        unsafe {
            nx_domain_memory_server_unavailable(
                self.memory,
                index,
                &mut reason.data,
                &mut reason.len,
            )
            .then(|| reason.text().to_owned())
        }
    }

    fn reading(&self, index: usize) -> Option<String> {
        let mut held = 0;
        let mut data_limit = 0;
        let mut room = 0;
        let mut bound = MemoryRoomBound::Data;
        let mut complete = false;
        let mut group = Lent::NOTHING;
        // SAFETY: the report is live, every output writable and the text read while it lives.
        let group = unsafe {
            if !nx_domain_memory_server_reading(
                self.memory,
                index,
                &mut held,
                &mut data_limit,
                &mut room,
                &mut bound,
                &mut complete,
            ) {
                return None;
            }
            let named = nx_domain_memory_server_control_group(
                self.memory,
                index,
                &mut group.data,
                &mut group.len,
            );
            if named { group.text() } else { "none" }
        };
        Some(format!(
            "reading {held} {data_limit}\nroom {room} {} {complete} {group}\n",
            header_value(bound)
        ))
    }

    /// A memory as its class, its GPU and the number of its GPU instance, from the outputs of a
    /// function that tells the GPU.
    fn place(class: PhysicalMemoryClass, gpu: Option<(&str, Option<u32>)>) -> String {
        let class = header_value(class);
        match gpu {
            None => format!("{class} none none"),
            Some((gpu, None)) => format!("{class} {gpu} none"),
            Some((gpu, Some(instance))) => format!("{class} {gpu} {instance}"),
        }
    }

    fn server_memory(&self, server: usize, index: usize) -> Option<String> {
        let mut class = PhysicalMemoryClass::Host;
        let mut held = Figure::default();
        let mut gpu = Lent::NOTHING;
        let mut is_instance = false;
        let mut instance = 0;
        // SAFETY: the report is live, every output writable and the text read while it lives.
        unsafe {
            if !nx_domain_memory_server_memory(
                self.memory,
                server,
                index,
                &mut class,
                &mut held.bytes,
                &mut held.at_least,
            ) {
                return None;
            }
            let of_gpu = nx_domain_memory_server_memory_gpu(
                self.memory,
                server,
                index,
                &mut gpu.data,
                &mut gpu.len,
                &mut is_instance,
                &mut instance,
            )
            .then(|| (gpu.text(), is_instance.then_some(instance)));
            Some(format!("{} {}", Self::place(class, of_gpu), held.text()))
        }
    }

    /// The facts of one graph node over all of its servers.
    fn graph_node(&self, index: usize) -> Option<String> {
        let mut kind = Lent::NOTHING;
        let mut name = Lent::NOTHING;
        let mut totals = 0;
        let mut servers = 0;
        // SAFETY: the report is live, every output writable and every text read while it lives.
        let mut facts = unsafe {
            if !nx_domain_memory_graph_node(
                self.memory,
                index,
                &mut kind.data,
                &mut kind.len,
                &mut name.data,
                &mut name.len,
                &mut totals,
                &mut servers,
            ) {
                return None;
            }
            format!("graph node {} {}\n", kind.text(), name.text())
        };
        match self.plan(index) {
            Some(plan) => facts.push_str(&format!("plan {plan}\n")),
            None => facts.push_str("no plan\n"),
        }
        for total in 0..totals {
            let total = self
                .graph_node_total(index, total)
                .assured("the graph node's totals are counted");
            facts.push_str(&format!("graph node total {total}\n"));
        }
        assert_eq!(self.graph_node_total(index, totals), None);
        for server in 0..servers {
            let on_server = self
                .on_server(index, server)
                .assured("the graph node's servers are counted");
            facts.push_str(&on_server);
        }
        assert_eq!(self.on_server(index, servers), None);
        Some(facts)
    }

    fn plan(&self, index: usize) -> Option<String> {
        let mut request = 0;
        let mut planned = Figure::default();
        let mut basis = PlanBasis::Request;
        let mut maximum = Figure::default();
        // SAFETY: the report is live and every output writable.
        let requested = unsafe {
            if !nx_domain_memory_graph_node_plan(
                self.memory,
                index,
                &mut planned.bytes,
                &mut planned.at_least,
                &mut basis,
                &mut maximum.bytes,
                &mut maximum.at_least,
            ) {
                return None;
            }
            nx_domain_memory_graph_node_request(self.memory, index, &mut request)
        };
        let request = if requested {
            request.to_string()
        } else {
            "none".to_owned()
        };
        Some(format!(
            "{request} {} {} {}",
            planned.text(),
            header_value(basis),
            maximum.text()
        ))
    }

    fn graph_node_total(&self, graph_node: usize, index: usize) -> Option<String> {
        let mut class = PhysicalMemoryClass::Host;
        let mut held = Figure::default();
        // SAFETY: the report is live and every output writable.
        let listed = unsafe {
            nx_domain_memory_graph_node_total(
                self.memory,
                graph_node,
                index,
                &mut class,
                &mut held.bytes,
                &mut held.at_least,
            )
        };
        listed.then(|| format!("{} {}", header_value(class), held.text()))
    }

    /// The facts of a graph node on one of its servers.
    fn on_server(&self, graph_node: usize, index: usize) -> Option<String> {
        let mut name = Lent::NOTHING;
        let mut answered = false;
        let mut holdings = 0;
        let mut planned = Figure::default();
        // SAFETY: the report is live, every output writable and the text read while it lives.
        let mut facts = unsafe {
            if !nx_domain_memory_graph_node_server(
                self.memory,
                graph_node,
                index,
                &mut name.data,
                &mut name.len,
                &mut answered,
                &mut holdings,
            ) {
                return None;
            }
            let is_planned = nx_domain_memory_graph_node_server_planned(
                self.memory,
                graph_node,
                index,
                &mut planned.bytes,
                &mut planned.at_least,
            );
            let planned = if is_planned {
                planned.text()
            } else {
                "none".to_owned()
            };
            format!("on {} {planned}\n", name.text())
        };
        if answered {
            facts.push_str(&format!("holdings {holdings}\n"));
        } else {
            assert_eq!(holdings, 0, "nothing is known of what the server holds");
            facts.push_str("holdings none\n");
        }
        for row in 0..holdings {
            let row = self
                .holdings(graph_node, index, row)
                .assured("what the graph node holds on the server is counted");
            facts.push_str(&row);
        }
        assert_eq!(self.holdings(graph_node, index, holdings), None);
        Some(facts)
    }

    /// The facts of what a graph node holds in one memory of a server.
    fn holdings(&self, graph_node: usize, server: usize, index: usize) -> Option<String> {
        let mut class = PhysicalMemoryClass::Host;
        let mut own = 0;
        let mut shared = 0;
        let mut at_least = false;
        let mut limits = 0;
        let mut buffers = 0;
        let mut gpu = Lent::NOTHING;
        let mut is_instance = false;
        let mut instance = 0;
        // SAFETY: the report is live, every output writable and the text read while it lives.
        let place = unsafe {
            if !nx_domain_memory_holdings(
                self.memory,
                graph_node,
                server,
                index,
                &mut class,
                &mut own,
                &mut shared,
                &mut at_least,
                &mut limits,
                &mut buffers,
            ) {
                return None;
            }
            let of_gpu = nx_domain_memory_holdings_gpu(
                self.memory,
                graph_node,
                server,
                index,
                &mut gpu.data,
                &mut gpu.len,
                &mut is_instance,
                &mut instance,
            )
            .then(|| (gpu.text(), is_instance.then_some(instance)));
            Self::place(class, of_gpu)
        };
        let held = Figure {
            bytes: own + shared,
            at_least,
        };
        let mut facts = format!("holds {place} {} {own} {shared}\n", held.text());
        for limit in 0..limits {
            let limit = self
                .limit(graph_node, server, index, limit)
                .assured("the graph node's limits are counted");
            facts.push_str(&format!("limit {limit}\n"));
        }
        assert_eq!(self.limit(graph_node, server, index, limits), None);
        for buffer in 0..buffers {
            let buffer = self
                .buffer(graph_node, server, index, buffer)
                .assured("the buffers of the graph node's connector are counted");
            facts.push_str(&buffer);
        }
        assert_eq!(self.buffer(graph_node, server, index, buffers), None);
        Some(facts)
    }

    fn limit(
        &self,
        graph_node: usize,
        server: usize,
        holdings: usize,
        index: usize,
    ) -> Option<String> {
        let mut resource = LimitedResource::WindowState;
        let mut limit = 0;
        let mut copies = 0;
        let mut used = 0;
        let mut fullest = 0;
        // SAFETY: the report is live and every output writable.
        let listed = unsafe {
            nx_domain_memory_holdings_limit(
                self.memory,
                graph_node,
                server,
                holdings,
                index,
                &mut resource,
                &mut limit,
                &mut copies,
                &mut used,
                &mut fullest,
            )
        };
        listed.then(|| {
            format!(
                "{} {limit} {copies} {used} {fullest}",
                header_value(resource)
            )
        })
    }

    fn buffer(
        &self,
        graph_node: usize,
        server: usize,
        holdings: usize,
        index: usize,
    ) -> Option<String> {
        let mut connector = Lent::NOTHING;
        let mut entity = Lent::NOTHING;
        let mut name = Lent::NOTHING;
        let mut held = 0;
        let mut bounded_by = Lent::NOTHING;
        // SAFETY: the report is live, every output writable and every text read while it lives.
        unsafe {
            if !nx_domain_memory_holdings_buffer(
                self.memory,
                graph_node,
                server,
                holdings,
                index,
                &mut connector.data,
                &mut connector.len,
                &mut entity.data,
                &mut entity.len,
                &mut name.data,
                &mut name.len,
            ) {
                return None;
            }
            let measured = nx_domain_memory_holdings_buffer_held(
                self.memory,
                graph_node,
                server,
                holdings,
                index,
                &mut held,
            );
            let unmeasured = nx_domain_memory_holdings_buffer_bounded_by(
                self.memory,
                graph_node,
                server,
                holdings,
                index,
                &mut bounded_by.data,
                &mut bounded_by.len,
            );
            let mut facts = format!(
                "buffer {} {} {}\n",
                connector.text(),
                entity.text(),
                name.text()
            );
            if measured {
                writeln!(facts, "buffer holds {held}").expect("writing to a string succeeds");
            } else if unmeasured {
                writeln!(facts, "buffer bounded by {}", bounded_by.text())
                    .expect("writing to a string succeeds");
            }
            let mut accounting = Lent::NOTHING;
            let mut bound = Lent::NOTHING;
            let mut owner = Lent::NOTHING;
            let mut client = Lent::NOTHING;
            let mut count_known = false;
            let mut count = 0;
            let mut limits = 0;
            assert!(nx_domain_memory_holdings_buffer_details(
                self.memory,
                graph_node,
                server,
                holdings,
                index,
                &mut accounting.data,
                &mut accounting.len,
                &mut bound.data,
                &mut bound.len,
                &mut owner.data,
                &mut owner.len,
                &mut count_known,
                &mut count,
                &mut client.data,
                &mut client.len,
                &mut limits,
            ));
            let count = if count_known {
                count.to_string()
            } else {
                "none".to_owned()
            };
            let client = if client.len == 0 {
                "none"
            } else {
                client.text()
            };
            writeln!(facts, "buffer accounting {}", accounting.text())
                .expect("writing to a string succeeds");
            writeln!(facts, "buffer declaration {}", bound.text())
                .expect("writing to a string succeeds");
            writeln!(facts, "buffer owner {} {count} {client}", owner.text())
                .expect("writing to a string succeeds");
            for limit in 0..limits {
                let mut amount = 0;
                let mut unit = Lent::NOTHING;
                let mut scope = Lent::NOTHING;
                assert!(nx_domain_memory_holdings_buffer_limit(
                    self.memory,
                    graph_node,
                    server,
                    holdings,
                    index,
                    limit,
                    &mut amount,
                    &mut unit.data,
                    &mut unit.len,
                    &mut scope.data,
                    &mut scope.len,
                ));
                writeln!(
                    facts,
                    "buffer limit {amount} {} {}",
                    unit.text(),
                    scope.text()
                )
                .expect("writing to a string succeeds");
            }
            Some(facts)
        }
    }

    /// The facts of the live branches of one parametrizer.
    fn branches(&self, index: usize) -> Option<String> {
        let mut parametrizer = Lent::NOTHING;
        let mut max_branches = 0;
        let mut running = false;
        let mut counted = 0;
        let mut uncounted = 0;
        // SAFETY: the report is live, every output writable and the text read while it lives.
        let mut facts = unsafe {
            if !nx_domain_memory_branches(
                self.memory,
                index,
                &mut parametrizer.data,
                &mut parametrizer.len,
                &mut max_branches,
                &mut running,
                &mut counted,
                &mut uncounted,
            ) {
                return None;
            }
            format!("branches {} {max_branches} ", parametrizer.text())
        };
        if running {
            facts.push_str(&format!("{counted}\n"));
        } else {
            assert_eq!((counted, uncounted), (0, 0), "a stopped domain runs none");
            facts.push_str("none\n");
        }
        for partitions in 0..uncounted {
            let partitions = self
                .uncounted(index, partitions)
                .assured("the reasons for the uncounted partitions are counted");
            facts.push_str(&format!("uncounted {partitions}\n"));
        }
        assert_eq!(self.uncounted(index, uncounted), None);
        Some(facts)
    }

    fn uncounted(&self, branches: usize, index: usize) -> Option<String> {
        let mut reason = UncountedReason::WithoutServer;
        let mut partitions = 0;
        let mut server = Lent::NOTHING;
        let mut detail = Lent::NOTHING;
        // SAFETY: the report is live, every output writable and every text read while it lives.
        unsafe {
            if !nx_domain_memory_uncounted(
                self.memory,
                branches,
                index,
                &mut reason,
                &mut partitions,
            ) {
                return None;
            }
            let on_server = nx_domain_memory_uncounted_server(
                self.memory,
                branches,
                index,
                &mut server.data,
                &mut server.len,
            );
            let explained = nx_domain_memory_uncounted_detail(
                self.memory,
                branches,
                index,
                &mut detail.data,
                &mut detail.len,
            );
            Some(format!(
                "{} {partitions} {} {}",
                header_value(reason),
                if on_server { server.text() } else { "none" },
                if explained { detail.text() } else { "none" }
            ))
        }
    }

    fn crowded(&self, index: usize) -> Option<String> {
        let mut parametrizer = Lent::NOTHING;
        let mut partitions = 0;
        let mut max_branches = 0;
        // SAFETY: the report is live, every output writable and the text read while it lives.
        unsafe {
            nx_domain_memory_crowded(
                self.memory,
                index,
                &mut parametrizer.data,
                &mut parametrizer.len,
                &mut partitions,
                &mut max_branches,
            )
            .then(|| format!("{} {partitions} {max_branches}", parametrizer.text()))
        }
    }

    /// Every fact of the report, in the order [`domain_memory_facts`] writes them.
    fn facts(&self) -> String {
        // SAFETY: the report is live.
        let (totals, servers, graph_nodes, branches, crowded) = unsafe {
            (
                nx_domain_memory_total_count(self.memory),
                nx_domain_memory_server_count(self.memory),
                nx_domain_memory_graph_node_count(self.memory),
                nx_domain_memory_branches_count(self.memory),
                nx_domain_memory_crowded_count(self.memory),
            )
        };
        let mut facts = String::new();
        for index in 0..totals {
            let total = self.total(index).assured("the totals are counted");
            writeln!(facts, "total {total}").assured("writing to a String cannot fail");
        }
        for index in 0..servers {
            facts.push_str(&self.server(index).assured("the servers are counted"));
        }
        for index in 0..graph_nodes {
            facts.push_str(
                &self
                    .graph_node(index)
                    .assured("the graph nodes are counted"),
            );
        }
        for index in 0..branches {
            facts.push_str(
                &self
                    .branches(index)
                    .assured("the parametrizers are counted"),
            );
        }
        for index in 0..crowded {
            let crowded = self
                .crowded(index)
                .assured("the crowded parametrizers are counted");
            writeln!(facts, "crowded {crowded}").assured("writing to a String cannot fail");
        }
        assert_eq!(self.total(totals), None);
        assert_eq!(self.server(servers), None);
        assert_eq!(self.graph_node(graph_nodes), None);
        assert_eq!(self.branches(branches), None);
        assert_eq!(self.crowded(crowded), None);
        facts
    }
}

#[test]
fn every_domain_memory_enum_has_its_header_value() {
    for (class, value) in [
        (nervix_models::PhysicalMemoryClass::Host, 1),
        (nervix_models::PhysicalMemoryClass::Gpu, 2),
    ] {
        assert_eq!(header_value(PhysicalMemoryClass::from(class)), value);
    }
    for (resource, value) in [
        (nervix_models::LimitedResource::WindowState, 1),
        (nervix_models::LimitedResource::CarriedState, 2),
        (nervix_models::LimitedResource::GuestMemory, 3),
        (nervix_models::LimitedResource::GuestTables, 4),
    ] {
        assert_eq!(header_value(LimitedResource::from(resource)), value);
    }
    for (reason, value) in [
        (UncountedReason::WithoutServer, 1),
        (UncountedReason::Unanswered, 2),
        (UncountedReason::NotInstalled, 3),
    ] {
        assert_eq!(header_value(reason), value);
    }
}

#[test]
fn bolero_domain_memory_reaches_c_complete() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .for_each(|input: &[u8]| {
            let memory = Arbitrary::new(input, Domain::Vocabulary).domain_memory();
            let expected = domain_memory_facts(&memory);
            let report = Report::of(described(Some(memory)));
            assert_eq!(report.facts(), expected);
        });
}

/// A report with one entry in every list. Two servers run a window processor, one of which gave no
/// answer.
fn one_of_everything() -> nervix_models::DomainMemory {
    let input: Vec<u8> = (0..=u8::MAX).cycle().take(4096).collect();
    let mut arbitrary = Arbitrary::new(&input, Domain::Vocabulary);
    let node = nervix_models::NodeRef::new(
        nervix_models::ModelKind::WindowProcessor,
        name::<nervix_models::ModelName>("per_minute"),
    );
    let measured = nervix_models::MeasuredMemory::AtLeast(3);
    nervix_models::DomainMemory {
        plans: Vec::new(),
        crowded: vec![nervix_models::CrowdedParametrizer {
            parametrizer: name("by_tenant"),
            partitions: std::num::NonZeroU16::MIN,
            max_branches: NonZeroU64::MIN,
        }],
        branches: vec![nervix_models::LiveBranches {
            parametrizer: name("by_tenant"),
            max_branches: NonZeroU64::MIN,
            count: nervix_models::LiveBranchCount::Running {
                counted: 1,
                uncounted: vec![nervix_models::UncountedPartitions {
                    because: nervix_models::Uncounted::WithoutServer,
                    partitions: NonZeroU64::MIN,
                }],
            },
        }],
        servers: [
            (
                name("node-1"),
                nervix_models::ServerDomainMemory::Reported {
                    node: arbitrary.node_memory_reading(),
                    holdings: nervix_models::DomainHoldings {
                        memories: vec![nervix_models::PhysicalHoldings {
                            memory: nervix_models::PhysicalMemoryId::HostRam,
                            measured,
                        }],
                        nodes: vec![nervix_models::GraphNodeHoldings {
                            node,
                            memory: nervix_models::PhysicalMemoryId::HostRam,
                            holdings: nervix_models::NodeHoldings {
                                own_bytes: 1,
                                shared_bytes: 2,
                                limited: vec![nervix_models::LimitedUse {
                                    resource: nervix_models::LimitedResource::WindowState,
                                    limit_bytes: 4,
                                    copies: 1,
                                    used_bytes: 1,
                                    fullest_bytes: 1,
                                }],
                                buffers: vec![nervix_models::BufferMemory {
                                    connector: "PULSAR".to_string(),
                                    entity: "TOPIC".to_string(),
                                    buffer: "receive_queue".to_string(),
                                    measurement: nervix_models::BufferMeasurement::Measured {
                                        bytes: 1,
                                    },
                                    bound: "1000 messages".to_owned(),
                                    owners: nervix_models::BufferOwners::Independent {
                                        kind: nervix_models::BufferOwner::TopicPartitionConsumer,
                                        count: Some(2),
                                    },
                                    limits: vec![nervix_models::BufferLimit {
                                        amount: 1000,
                                        unit: nervix_models::BufferLimitUnit::Messages,
                                        scope: nervix_models::BufferLimitScope::PerOwner,
                                    }],
                                }],
                            },
                        }],
                    },
                },
            ),
            (
                name("node-2"),
                nervix_models::ServerDomainMemory::Unavailable {
                    reason: "the node is not live".to_string(),
                    replicas: Default::default(),
                },
            ),
        ]
        .into(),
    }
}

#[test]
fn every_out_parameter_of_a_domain_memory_is_optional() {
    let report = Report::of(described(Some(one_of_everything())));
    let memory = report.memory;
    // SAFETY: the report is live, and a null output is what the test passes.
    unsafe {
        assert!(nx_domain_memory_total(
            memory,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_server(
            memory,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_server_unavailable(
            memory,
            1,
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_server_reading(
            memory,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_server_memory(
            memory,
            0,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_graph_node(
            memory,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_graph_node_total(
            memory,
            0,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_graph_node_server(
            memory,
            0,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_holdings(
            memory,
            0,
            0,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_holdings_limit(
            memory,
            0,
            0,
            0,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_holdings_buffer(
            memory,
            0,
            0,
            0,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_holdings_buffer_held(
            memory,
            0,
            0,
            0,
            0,
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_branches(
            memory,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_uncounted(
            memory,
            0,
            0,
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(nx_domain_memory_crowded(
            memory,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
    }
}

#[test]
fn an_outcome_without_domain_memory_refuses_to_show_it() {
    let outcome = described(None);
    let mut memory: *mut DomainMemory = ptr::null_mut();
    // SAFETY: the outcome is live until it is freed, and a missing handle is a refusal under test.
    unsafe {
        for failure in [
            nx_outcome_domain_memory(outcome, &mut memory),
            nx_outcome_domain_memory(outcome, ptr::null_mut()),
            nx_outcome_domain_memory(ptr::null(), &mut memory),
        ] {
            assert_eq!(failure_kind(failure), FailureKind::InvalidArgument);
        }
        assert!(memory.is_null());
        nx_domain_memory_free(ptr::null_mut());
        nx_outcome_free(outcome);
    }
}
