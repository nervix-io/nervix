//! Tests of the measured graph memory one scrape exposes.

use std::collections::BTreeSet;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    BufferMeasurement, ClusterNodeIncarnation, GpuUuid, HeldMemoryHolder, HeldMemoryLine,
    LimitedResource, LimitedUse, Measured, ModelName, NodeMemoryReading, NodeRef, PhysicalHoldings,
    PhysicalMemoryId, Timestamp, Unit, UnitHoldings,
};
use nonzero_ext::nonzero;

use super::*;
use crate::metrics::{PhysicalMemorySeries, PlannedMemorySeries, RuntimeMetrics};

const MIB: u64 = 1_048_576;

const OF_DOMAIN: &str = "nervix_domain_memory_measured_bytes";
const OF_MEMORY: &str = "nervix_domain_physical_memory_measured_bytes";
const OF_UNIT: &str = "nervix_graph_node_measured_memory_bytes";
const INGESTOR_STATE: &str = "nervix_ingestor_buffer_measurement_state";
const INGESTOR_BYTES: &str = "nervix_ingestor_buffer_measured_bytes";

fn node(kind: ModelKind, name: &str) -> NodeRef {
    let name = ModelName::parse(name).assured("the test nodes are accepted literals");
    NodeRef::new(kind, name)
}

fn in_ram(node: NodeRef, unit: Unit, holdings: NodeHoldings) -> UnitHoldings {
    UnitHoldings {
        unit: NodeUnitRef { node, unit },
        memory: PhysicalMemoryId::HostRam,
        holdings,
    }
}

/// A relay with 24 MiB of batches that others may keep too.
fn incoming() -> UnitHoldings {
    in_ram(
        node(ModelKind::Relay, "incoming"),
        Unit::SINGLE,
        NodeHoldings {
            shared_bytes: 24 * MIB,
            ..NodeHoldings::NOTHING
        },
    )
}

/// The ingestor `events_in`, whose client library keeps one queue, with nothing else in memory.
fn events_in(queue: BufferMeasurement) -> UnitHoldings {
    let own_bytes = queue.bytes().unwrap_or_default();
    in_ram(
        node(ModelKind::Ingestor, "events_in"),
        Unit::SINGLE,
        NodeHoldings {
            own_bytes,
            buffers: vec![BufferMemory {
                connector: "PULSAR".to_owned(),
                entity: "TOPIC".to_owned(),
                buffer: "receive_queue".to_owned(),
                measurement: queue,
                bound: "driver default, a receiver queue of 1000 messages".to_owned(),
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
            ..NodeHoldings::NOTHING
        },
    )
}

/// A queue whose client library tells no one how many bytes it keeps.
fn unmeasured_queue() -> BufferMeasurement {
    BufferMeasurement::Unknown
}

/// What the domain holds in the RAM of its server.
fn holding(measured: MeasuredMemory, units: Vec<UnitHoldings>) -> DomainUnitHoldings {
    DomainUnitHoldings {
        memories: vec![PhysicalHoldings {
            memory: PhysicalMemoryId::HostRam,
            measured,
        }],
        units,
    }
}

fn orders() -> DomainName {
    DomainName::parse("orders").assured("the test domain is an accepted literal")
}

/// The complete text of one scrape of the server `n1`, on which the domain `orders` holds `domain`.
fn text(
    metrics: &RuntimeMetrics,
    held: HeldMemoryReport,
    states: &BTreeMap<DomainNodeRef, ResidentStateMemory>,
    domain: Option<DomainUnitHoldings>,
) -> String {
    let server = ClusterNodeName::parse("n1").assured("the test server is an accepted literal");
    let mut domains = BTreeMap::new();
    if let Some(domain) = domain {
        domains.insert(orders(), domain);
    }
    let reading = NodeMemoryReading {
        incarnation: ClusterNodeIncarnation::new(1),
        observed_at: Timestamp::from_unix_nanos(1),
        held,
        data_limit_bytes: nonzero!(1_073_741_824u64),
        available_ram_bytes: Measured::Value(1_073_741_824),
        control_groups: Measured::Value(Vec::new()),
    };
    let physical = PhysicalMemorySeries {
        node: &server,
        physical_memory: &[],
        reading: &reading,
    };
    let measured = MeasuredMemorySeries {
        node: &server,
        held: &reading.held,
        states,
        domains: &domains,
    };
    let planned = PlannedMemorySeries {
        node: &server,
        domains: Vec::new(),
    };
    metrics.prometheus_text_with_memory(&physical, &measured, &planned)
}

/// Every sample of `family` in one scrape of the server.
fn samples(
    metrics: &RuntimeMetrics,
    domain: Option<DomainUnitHoldings>,
    family: &str,
) -> Vec<String> {
    let nothing = HeldMemoryReport {
        total_bytes: 0,
        lines: Vec::new(),
    };
    let text = text(metrics, nothing, &BTreeMap::new(), domain);
    let labelled = format!("{family}{{");
    text.lines()
        .filter(|line| line.starts_with(&labelled))
        .map(ToOwned::to_owned)
        .collect()
}

/// A label with its value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Label<'a> {
    name: &'a str,
    value: &'a str,
}

/// The sample of `family` for the domain `orders` on the server `n1`, whose labels a scrape writes
/// in order of their names.
fn sample(family: &str, labels: &[(&str, &str)], figure: u64) -> String {
    let mut labels = labels
        .iter()
        .copied()
        .chain([("domain", "orders"), ("physical_node_id", "n1")])
        .map(|(name, value)| Label { name, value })
        .collect::<Vec<_>>();
    labels.sort_unstable();
    let labels = labels
        .iter()
        .map(|Label { name, value }| format!(r#"{name}="{value}""#))
        .collect::<Vec<_>>()
        .join(",");
    format!("{family}{{{labels}}} {figure}")
}

const PULSAR_QUEUE: [(&str, &str); 5] = [
    ("ingestor", "events_in"),
    ("connector", "PULSAR"),
    ("entity", "TOPIC"),
    ("buffer", "receive_queue"),
    ("memory_class", "host"),
];

/// The two samples the operators' alerts read, letter for letter.
#[test]
fn an_unmeasured_queue_is_named_and_the_subtotal_stays_partial() {
    let metrics = RuntimeMetrics::default();
    let held = holding(
        MeasuredMemory::AtLeast(24 * MIB),
        vec![events_in(unmeasured_queue()), incoming()],
    );
    let of = |family| samples(&metrics, Some(held.clone()), family);
    assert_eq!(
        of(OF_DOMAIN),
        [
            r#"nervix_domain_memory_measured_bytes{coverage="partial",domain="orders",memory_class="host",physical_node_id="n1"} 25165824"#
        ]
    );
    assert_eq!(
        of(INGESTOR_STATE),
        [
            r#"nervix_ingestor_buffer_measurement_state{buffer="receive_queue",connector="PULSAR",domain="orders",entity="TOPIC",ingestor="events_in",memory_class="host",physical_node_id="n1",state="unknown"} 1"#
        ]
    );
    assert_eq!(
        of(INGESTOR_BYTES),
        Vec::<String>::new(),
        "nobody knows its bytes, so no figure can be taken for them"
    );
    let of_unit = |coverage, kind, name, bytes| {
        let labels = [
            ("coverage", coverage),
            ("kind", kind),
            ("node", name),
            ("partition", "-"),
            ("instance", "-"),
            ("memory_class", "host"),
        ];
        sample(OF_UNIT, &labels, bytes)
    };
    assert_eq!(
        of(OF_UNIT),
        [
            of_unit("complete", "relay", "incoming", 25_165_824),
            of_unit("partial", "ingestor", "events_in", 0),
        ]
    );
}

/// A queue that is measured and empty shows zero, and each scrape shows only what it read.
#[test]
fn a_measured_queue_completes_the_subtotal_and_the_next_scrape_forgets_the_last_one() {
    struct Scrape {
        held: Option<DomainUnitHoldings>,
        subtotal: Vec<String>,
        queue: Vec<String>,
        in_queue: Vec<String>,
    }
    let measured = |bytes: u64| {
        holding(
            MeasuredMemory::Exactly(24 * MIB + bytes),
            vec![events_in(BufferMeasurement::Measured { bytes }), incoming()],
        )
    };
    let subtotal = |coverage, bytes| {
        let labels = [("coverage", coverage), ("memory_class", "host")];
        vec![sample(OF_DOMAIN, &labels, bytes)]
    };
    let queue = |state| {
        let labels = [&PULSAR_QUEUE[..], &[("state", state)]].concat();
        vec![sample(INGESTOR_STATE, &labels, 1)]
    };
    let in_queue = |bytes| vec![sample(INGESTOR_BYTES, &PULSAR_QUEUE, bytes)];
    let scrapes = [
        Scrape {
            held: Some(holding(
                MeasuredMemory::AtLeast(24 * MIB),
                vec![events_in(unmeasured_queue()), incoming()],
            )),
            subtotal: subtotal("partial", 25_165_824),
            queue: queue("unknown"),
            in_queue: Vec::new(),
        },
        Scrape {
            held: Some(measured(0)),
            subtotal: subtotal("complete", 25_165_824),
            queue: queue("measured"),
            in_queue: in_queue(0),
        },
        Scrape {
            held: Some(measured(2 * MIB)),
            subtotal: subtotal("complete", 27_262_976),
            queue: queue("measured"),
            in_queue: in_queue(2_097_152),
        },
        // The domain has left the server.
        Scrape {
            held: None,
            subtotal: Vec::new(),
            queue: Vec::new(),
            in_queue: Vec::new(),
        },
    ];
    let metrics = RuntimeMetrics::default();
    for (position, expected) in scrapes.into_iter().enumerate() {
        let of = |family| samples(&metrics, expected.held.clone(), family);
        assert_eq!(of(OF_DOMAIN), expected.subtotal, "scrape {position}");
        assert_eq!(of(INGESTOR_STATE), expected.queue, "scrape {position}");
        assert_eq!(of(INGESTOR_BYTES), expected.in_queue, "scrape {position}");
    }
}

/// Two partitions of one window with a state limit, and a batch that both of them keep.
#[test]
fn each_unit_shows_what_it_shares_and_its_fullest_copy_beside_the_limit() {
    let partition = |index, copies, fullest_bytes| {
        in_ram(
            node(ModelKind::WindowProcessor, "per_minute"),
            Unit::partition(index),
            NodeHoldings {
                own_bytes: 3 * MIB,
                shared_bytes: 8 * MIB,
                limited: vec![LimitedUse {
                    resource: LimitedResource::WindowState,
                    limit_bytes: 4 * MIB,
                    copies,
                    used_bytes: 3 * MIB,
                    fullest_bytes,
                }],
                buffers: Vec::new(),
            },
        )
    };
    let held = holding(
        MeasuredMemory::Exactly(14 * MIB),
        vec![partition(0, 2, 2 * MIB), partition(1, 1, 3 * MIB)],
    );
    let metrics = RuntimeMetrics::default();
    let of = |family| samples(&metrics, Some(held.clone()), family);
    let window = [
        ("kind", "window_processor"),
        ("node", "per_minute"),
        ("memory_class", "host"),
    ];
    let of_partition = |family, partition, more: &[(&str, &str)], bytes| {
        let unit = [("partition", partition), ("instance", "-")];
        sample(family, &[&window[..], &unit[..], more].concat(), bytes)
    };

    let complete = [("coverage", "complete")];
    assert_eq!(
        of(OF_UNIT),
        [
            of_partition(OF_UNIT, "0", &complete, 11 * MIB),
            of_partition(OF_UNIT, "1", &complete, 11 * MIB),
        ]
    );
    let family = "nervix_graph_node_shared_memory_bytes";
    assert_eq!(
        of(family),
        [
            of_partition(family, "0", &[], 8 * MIB),
            of_partition(family, "1", &[], 8 * MIB),
        ]
    );
    let state = [("resource", "state")];
    let family = "nervix_graph_node_memory_limit_used_bytes";
    assert_eq!(
        of(family),
        [
            of_partition(family, "0", &state, 2 * MIB),
            of_partition(family, "1", &state, 3 * MIB),
        ]
    );
    // The limit is for one running copy, so it is the same for every unit.
    let family = "nervix_graph_node_memory_limit_bytes";
    let limit = [&window[..], &state[..]].concat();
    assert_eq!(of(family), [sample(family, &limit, 4 * MIB)]);
}

/// Memory that a GPU uses of the server's RAM is part of the RAM's figure. Only a memory of its
/// own adds a series.
#[test]
fn devices_of_one_class_add_up_and_stay_apart() {
    let gpu = |number: u128| {
        GpuUuid::from_bytes(number.to_be_bytes()).assured("the test GPUs have identifiers")
    };
    let first = PhysicalMemoryId::Gpu(gpu(1));
    let second = PhysicalMemoryId::GpuInstance {
        gpu: gpu(2),
        instance: 3,
    };
    let fraud = |memory, own_bytes| UnitHoldings {
        unit: NodeUnitRef {
            node: node(ModelKind::Inferencer, "fraud"),
            unit: Unit::SINGLE,
        },
        memory,
        holdings: NodeHoldings {
            own_bytes,
            ..NodeHoldings::NOTHING
        },
    };
    let in_memory = |memory, bytes| PhysicalHoldings {
        memory,
        measured: MeasuredMemory::Exactly(bytes),
    };
    let held = DomainUnitHoldings {
        memories: vec![
            in_memory(PhysicalMemoryId::HostRam, 7),
            in_memory(first, 5 * MIB),
            in_memory(second, 2 * MIB),
        ],
        units: vec![
            fraud(PhysicalMemoryId::HostRam, 7),
            fraud(first, 5 * MIB),
            fraud(second, 2 * MIB),
        ],
    };
    let metrics = RuntimeMetrics::default();
    let of = |family| samples(&metrics, Some(held.clone()), family);

    let of_class = |class, bytes| {
        let labels = [("coverage", "complete"), ("memory_class", class)];
        sample(OF_DOMAIN, &labels, bytes)
    };
    assert_eq!(
        of(OF_DOMAIN),
        [of_class("gpu", 7 * MIB), of_class("host", 7)]
    );

    let of_memory = |class, memory: PhysicalMemoryId, bytes| {
        let memory = memory.to_string();
        let labels = [
            ("coverage", "complete"),
            ("memory_class", class),
            ("memory", memory.as_str()),
        ];
        sample(OF_MEMORY, &labels, bytes)
    };
    assert_eq!(
        of(OF_MEMORY),
        [
            of_memory("gpu", first, 5 * MIB),
            of_memory("gpu", second, 2 * MIB),
            of_memory("host", PhysicalMemoryId::HostRam, 7),
        ]
    );

    // Both devices are one class of memory for the unit that uses them.
    let of_unit = |class, bytes| {
        let labels = [
            ("coverage", "complete"),
            ("kind", "inferencer"),
            ("node", "fraud"),
            ("partition", "-"),
            ("instance", "-"),
            ("memory_class", class),
        ];
        sample(OF_UNIT, &labels, bytes)
    };
    assert_eq!(of(OF_UNIT), [of_unit("gpu", 7 * MIB), of_unit("host", 7)]);
}

/// The instances of one ingestor keep a buffer each, which are one figure of its connector.
#[test]
fn a_connectors_buffer_adds_up_over_its_instances() {
    let instance = |number, queue| {
        let mut ingestor = events_in(queue);
        ingestor.unit.unit = Unit::try_instance(number).assured("the test instances are few");
        ingestor
    };
    let held = |second| {
        holding(
            MeasuredMemory::AtLeast(3),
            vec![
                instance(0, BufferMeasurement::Measured { bytes: 3 }),
                instance(1, second),
            ],
        )
    };
    let metrics = RuntimeMetrics::default();
    let both = held(BufferMeasurement::Measured { bytes: 4 });
    assert_eq!(
        samples(&metrics, Some(both), INGESTOR_BYTES),
        [sample(INGESTOR_BYTES, &PULSAR_QUEUE, 7)]
    );
    // The figure of one instance must not pass for the whole buffer.
    let one = held(unmeasured_queue());
    assert_eq!(
        samples(&metrics, Some(one), INGESTOR_BYTES),
        Vec::<String>::new()
    );
}

#[test]
fn an_emitters_buffers_have_families_of_their_own() {
    let emitter = in_ram(
        node(ModelKind::Emitter, "notify"),
        Unit::SINGLE,
        NodeHoldings {
            own_bytes: 9,
            buffers: vec![BufferMemory {
                connector: "HTTP".to_owned(),
                entity: "REQUEST".to_owned(),
                buffer: "response_body".to_owned(),
                measurement: BufferMeasurement::Measured { bytes: 9 },
                bound: "set by MAX BODY SIZE".to_owned(),
                owners: nervix_models::BufferOwners::Independent {
                    kind: nervix_models::BufferOwner::Operation,
                    count: None,
                },
                limits: Vec::new(),
            }],
            ..NodeHoldings::NOTHING
        },
    );
    let held = holding(MeasuredMemory::Exactly(9), vec![emitter]);
    let metrics = RuntimeMetrics::default();
    let of = |family| samples(&metrics, Some(held.clone()), family);
    let response = [
        ("emitter", "notify"),
        ("connector", "HTTP"),
        ("entity", "REQUEST"),
        ("buffer", "response_body"),
        ("memory_class", "host"),
    ];
    let family = "nervix_emitter_buffer_measured_bytes";
    assert_eq!(of(family), [sample(family, &response, 9)]);
    let family = "nervix_emitter_buffer_measurement_state";
    let measured = [&response[..], &[("state", "measured")]].concat();
    assert_eq!(of(family), [sample(family, &measured, 1)]);
    assert_eq!(of(INGESTOR_BYTES), Vec::<String>::new());
    assert_eq!(of(INGESTOR_STATE), Vec::<String>::new());
}

/// What a server's graphs hold in all, by kind of holder and as state, beside each domain's own.
#[test]
fn a_scrape_shows_the_node_and_its_state_and_declares_every_family_once() {
    let state = DomainNodeRef::new(orders(), node(ModelKind::Deduplicator, "first_seen"));
    let states = BTreeMap::from([(
        state,
        ResidentStateMemory {
            private_bytes: 40,
            shared_input_bytes: 2,
        },
    )]);
    let held = HeldMemoryReport {
        total_bytes: 26 * MIB,
        lines: vec![HeldMemoryLine {
            holder: HeldMemoryHolder::Relays,
            bytes: 24 * MIB,
        }],
    };
    let domain = holding(MeasuredMemory::Exactly(24 * MIB), vec![incoming()]);
    let text = text(&RuntimeMetrics::default(), held, &states, Some(domain));
    for expected in [
        "nervix_held_memory_bytes 27262976",
        r#"nervix_held_memory_by_holder_bytes{holder="relays"} 25165824"#,
        r#"nervix_graph_node_private_state_bytes{domain="orders",kind="deduplicator",node="first_seen"} 40"#,
        r#"nervix_graph_node_shared_state_input_bytes{domain="orders",kind="deduplicator",node="first_seen"} 2"#,
    ] {
        assert!(
            text.lines().any(|line| line == expected),
            "{expected} is missing in {text}"
        );
    }
    let mut declared = BTreeSet::new();
    for line in text.lines().filter(|line| line.starts_with("# TYPE ")) {
        assert!(declared.insert(line), "{line} is declared twice");
    }
    assert!(declared.contains("# TYPE nervix_domain_memory_measured_bytes gauge"));
}
