//! The memories of the server a node runs on, as one scrape of the node exposes them.
//!
//! Layer: infrastructure.
//! - **Owns.** The Prometheus series of a server's physical memories: how much each has, the room
//!   for more in the server's RAM with the bound that sets it, and which bounds were read.
//! - **Depends on.** The vocabulary's physical memories and the memory reading the scrape took.
//! - **Must not know.** How a reading is taken, or what a placement does with the room.
//!
//! The families are built from one reading for one scrape, and nothing of them is kept: a bound, a
//! coverage or a run that an earlier reading was labelled with is absent from the next scrape.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]

use std::collections::BTreeSet;

use meticulous::ResultExt as _;
use nervix_approx_into::ApproxInto as _;
use nervix_models::{
    ClusterNodeName, MemoryFigure, MemoryRoomBound, NodeMemoryReading, PhysicalMemory,
    PhysicalMemoryClass, PhysicalMemoryId,
};
use prometheus::{GaugeVec, Opts, Registry, proto::MetricFamily};
use strum::AsRefStr;

#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "a second has a billion nanoseconds")
)]
const NANOS_PER_SECOND: f64 = 1e9;

/// The value of a series that states a fact in its labels.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "Prometheus writes a state that holds as one")
)]
pub(super) const HOLDS: f64 = 1.0;

/// What bounds the room in a physical memory, as the `bound` label names it. A control group's path
/// is no label: the inspection names the group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, AsRefStr)]
#[strum(serialize_all = "snake_case")]
enum Bound {
    Data,
    AvailableRam,
    ControlGroup,
    /// What the device itself has left.
    Device,
}

impl Bound {
    /// The bounds of the room in a server's RAM.
    const OF_HOST_RAM: [Self; 3] = [Self::Data, Self::AvailableRam, Self::ControlGroup];
}

impl From<&MemoryRoomBound> for Bound {
    fn from(bound: &MemoryRoomBound) -> Self {
        match bound {
            MemoryRoomBound::Data => Self::Data,
            MemoryRoomBound::AvailableRam => Self::AvailableRam,
            MemoryRoomBound::ControlGroup(_) => Self::ControlGroup,
        }
    }
}

impl From<&MemoryFigure> for Bound {
    /// The bound a figure belongs to.
    fn from(figure: &MemoryFigure) -> Self {
        match figure {
            MemoryFigure::AvailableRam => Self::AvailableRam,
            MemoryFigure::ControlGroups
            | MemoryFigure::ControlGroupLimit(_)
            | MemoryFigure::ControlGroupUsage(_)
            | MemoryFigure::ControlGroupFileCache(_) => Self::ControlGroup,
        }
    }
}

/// Whether something has a measured figure: every figure of a bound, or the bytes in a buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub(super) enum MeasurementState {
    Measured,
    Unknown,
}

/// Whether a figure takes everything into account that it is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub(super) enum Coverage {
    Complete,
    Partial,
}

/// What one scrape exposes of a server's memories.
pub(crate) struct PhysicalMemorySeries<'scrape> {
    pub(crate) node: &'scrape ClusterNodeName,
    /// The memories the node found in its server.
    pub(crate) physical_memory: &'scrape [PhysicalMemory],
    pub(crate) reading: &'scrape NodeMemoryReading,
}

impl PhysicalMemorySeries<'_> {
    /// The families of this scrape. A registry of the scrape's own gathers them, so their series
    /// have the order every other family's have, and a family without a series is left out.
    pub(crate) fn families(&self) -> Vec<MetricFamily> {
        let scrape = Registry::new();
        self.capacity(&scrape);
        self.room(&scrape);
        self.measurement_state(&scrape);
        self.file_cache(&scrape);
        self.reading_time(&scrape);
        scrape.gather()
    }

    fn capacity(&self, scrape: &Registry) {
        let capacity = gauges(
            scrape,
            "nervix_physical_memory_capacity_bytes",
            "Bytes one physical memory of this server has in all: its RAM, a GPU's own memory, or \
             the memory of one GPU instance of a divided GPU.",
            &["physical_node_id", "memory_class", "memory"],
        );
        for memory in self.physical_memory {
            if let Some(bytes) = memory.total_bytes {
                capacity
                    .with_label_values(&self.memory_labels(memory.id).values())
                    .set(bytes.get().approx_into());
            }
        }
    }

    /// The room in the server's RAM under the tightest known bound, and under each known one.
    fn room(&self, scrape: &Registry) {
        let host = self.memory_labels(PhysicalMemoryId::HostRam);
        let [node, class, memory] = host.values();
        let room = self.reading.room();
        let coverage = if room.is_complete() {
            Coverage::Complete
        } else {
            Coverage::Partial
        };
        let tightest = gauges(
            scrape,
            "nervix_physical_memory_room_bytes",
            "Bytes this node can still take of one physical memory, under the tightest bound that \
             is known. The coverage is partial while another bound could not be read.",
            &[
                "physical_node_id",
                "memory_class",
                "memory",
                "bound",
                "coverage",
            ],
        );
        tightest
            .with_label_values(&[
                node,
                class,
                memory,
                Bound::from(&room.bound).as_ref(),
                coverage.as_ref(),
            ])
            .set(room.bytes.approx_into());
        let bounds = gauges(
            scrape,
            "nervix_physical_memory_bound_room_bytes",
            "Bytes one bound leaves in one physical memory: what is left of this node's Data, the \
             RAM the operating system reports as available, or what the tightest control-group \
             limit leaves with file cache counted as room.",
            &["physical_node_id", "memory_class", "memory", "bound"],
        );
        for bound in Bound::OF_HOST_RAM {
            if let Some(bytes) = self.bound_room(bound) {
                bounds
                    .with_label_values(&[node, class, memory, bound.as_ref()])
                    .set(bytes.approx_into());
            }
        }
    }

    /// What `bound` leaves in the server's RAM. None while it is unknown, and for a control-group
    /// limit when none is set.
    fn bound_room(&self, bound: Bound) -> Option<u64> {
        match bound {
            Bound::Data => Some(self.reading.data_room_bytes()),
            Bound::AvailableRam => self.reading.available_ram_bytes.value().copied(),
            Bound::ControlGroup => self.reading.tightest_control_group()?.room_bytes(),
            Bound::Device => None,
        }
    }

    fn measurement_state(&self, scrape: &Registry) {
        let states = gauges(
            scrape,
            "nervix_physical_memory_measurement_state",
            "One for the state of each bound of a physical memory's room: measured, or unknown \
             while a figure it needs could not be read. A control-group bound that is measured \
             and leaves no figure sets no limit.",
            &[
                "physical_node_id",
                "memory_class",
                "memory",
                "bound",
                "state",
            ],
        );
        let host = self.memory_labels(PhysicalMemoryId::HostRam);
        let [node, class, memory] = host.values();
        let mut unknown = BTreeSet::new();
        for missing in self.reading.room().missing {
            unknown.insert(Bound::from(&missing.figure));
        }
        for bound in Bound::OF_HOST_RAM {
            let state = if unknown.contains(&bound) {
                MeasurementState::Unknown
            } else {
                MeasurementState::Measured
            };
            states
                .with_label_values(&[node, class, memory, bound.as_ref(), state.as_ref()])
                .set(HOLDS);
        }
        for memory in self.physical_memory {
            match memory.id.class() {
                PhysicalMemoryClass::Host => {}
                // Nothing on this node reads how much of a GPU's memory is left.
                PhysicalMemoryClass::Gpu => {
                    let labels = self.memory_labels(memory.id);
                    let [node, class, memory] = labels.values();
                    states
                        .with_label_values(&[
                            node,
                            class,
                            memory,
                            Bound::Device.as_ref(),
                            MeasurementState::Unknown.as_ref(),
                        ])
                        .set(HOLDS);
                }
            }
        }
    }

    fn file_cache(&self, scrape: &Registry) {
        let cache = gauges(
            scrape,
            "nervix_physical_memory_file_cache_bytes",
            "Bytes of file cache that the control group with the tightest limit counts as used, \
             and that its room counts as free.",
            &["physical_node_id", "memory_class", "memory"],
        );
        if let Some(group) = self.reading.tightest_control_group()
            && let Some(bytes) = group.file_cache_bytes.value()
        {
            let host = self.memory_labels(PhysicalMemoryId::HostRam);
            cache
                .with_label_values(&host.values())
                .set((*bytes).approx_into());
        }
    }

    fn reading_time(&self, scrape: &Registry) {
        let time = gauges(
            scrape,
            "nervix_physical_memory_reading_timestamp_seconds",
            "When this node began to read the figures of its physical memory in this scrape, in \
             Unix seconds, and the run of the node that read them.",
            &["physical_node_id", "incarnation"],
        );
        let nanos: f64 = self.reading.observed_at.unix_nanos().approx_into();
        time.with_label_values(&[
            self.node.as_str(),
            self.reading.incarnation.to_string().as_str(),
        ])
        .set(nanos / NANOS_PER_SECOND);
    }

    fn memory_labels(&self, id: PhysicalMemoryId) -> MemoryLabels<'_> {
        MemoryLabels {
            node: self.node.as_str(),
            class: id.class().as_str(),
            memory: id.to_string(),
        }
    }
}

/// The labels every series of one physical memory has.
struct MemoryLabels<'node> {
    node: &'node str,
    class: &'static str,
    memory: String,
}

impl MemoryLabels<'_> {
    fn values(&self) -> [&str; 3] {
        [self.node, self.class, &self.memory]
    }
}

/// A family of `scrape`.
pub(super) fn gauges(
    scrape: &Registry,
    name: &'static str,
    help: &'static str,
    labels: &[&str],
) -> GaugeVec {
    let gauges = GaugeVec::new(Opts::new(name, help), labels)
        .assured("fixed metric and label names are valid");
    scrape
        .register(Box::new(gauges.clone()))
        .assured("each family of a scrape is built once, under a name of its own");
    gauges
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, num::NonZeroU64};

    use nervix_models::{
        ClusterNodeIncarnation, ControlGroup, ControlGroupHierarchy, ControlGroupMemory, GpuUuid,
        HeldMemoryReport, Measured, Timestamp, UnmeasuredReason,
    };

    use super::*;
    use crate::metrics::{MeasuredMemorySeries, PlannedMemorySeries, RuntimeMetrics};

    const GIB: u64 = 1 << 30;

    fn bytes(gibibytes: u64) -> NonZeroU64 {
        NonZeroU64::new(gibibytes * GIB).expect("positive")
    }

    fn limited(path: &str, limit: u64, used: Measured<u64>, cache: u64) -> ControlGroupMemory {
        ControlGroupMemory {
            group: ControlGroup {
                hierarchy: ControlGroupHierarchy::Unified,
                path: path.to_string(),
            },
            limit_bytes: Measured::Value(limit),
            used_bytes: used,
            file_cache_bytes: Measured::Value(cache),
        }
    }

    /// A reading of a node that holds 1 GiB of its 8 GiB of Data, on a server with 40 GiB of
    /// available RAM.
    fn reading(control_groups: Measured<Vec<ControlGroupMemory>>) -> NodeMemoryReading {
        NodeMemoryReading {
            incarnation: ClusterNodeIncarnation::new(u64::MAX),
            observed_at: Timestamp::from_unix_nanos(1_798_394_938_500_000_000),
            held: HeldMemoryReport {
                total_bytes: GIB,
                lines: Vec::new(),
            },
            data_limit_bytes: bytes(8),
            available_ram_bytes: Measured::Value(40 * GIB),
            control_groups,
        }
    }

    /// The text of one scrape of a server that runs no part of a graph.
    fn text_of(metrics: &RuntimeMetrics, physical: &PhysicalMemorySeries<'_>) -> String {
        let measured = MeasuredMemorySeries {
            node: physical.node,
            held: &physical.reading.held,
            states: &BTreeMap::new(),
            domains: &BTreeMap::new(),
        };
        let planned = PlannedMemorySeries {
            node: physical.node,
            domains: Vec::new(),
        };
        metrics.prometheus_text_with_memory(physical, &measured, &planned)
    }

    /// Every series of a physical memory in one scrape's text, comments left out.
    fn scrape(
        metrics: &RuntimeMetrics,
        physical_memory: &[PhysicalMemory],
        reading: &NodeMemoryReading,
    ) -> Vec<String> {
        let node = ClusterNodeName::parse("node-1").expect("a valid node name");
        let physical = PhysicalMemorySeries {
            node: &node,
            physical_memory,
            reading,
        };
        text_of(metrics, &physical)
            .lines()
            .filter(|line| line.starts_with("nervix_physical_memory_"))
            .map(str::to_string)
            .collect()
    }

    fn host(total_bytes: Option<NonZeroU64>) -> PhysicalMemory {
        PhysicalMemory {
            id: PhysicalMemoryId::HostRam,
            total_bytes,
        }
    }

    #[test]
    fn a_scrape_gives_the_room_under_each_bound_and_names_the_tightest() {
        let mut uuid = [0; 16];
        uuid[15] = 1;
        let gpu = GpuUuid::from_bytes(uuid).expect("not the nil UUID");
        let memories = [
            host(Some(bytes(64))),
            PhysicalMemory {
                id: PhysicalMemoryId::Gpu(gpu),
                total_bytes: Some(bytes(24)),
            },
            PhysicalMemory {
                id: PhysicalMemoryId::GpuInstance { gpu, instance: 9 },
                total_bytes: None,
            },
        ];
        let reading = reading(Measured::Value(vec![
            limited("/server", 6 * GIB, Measured::Value(5 * GIB), GIB),
            limited("/", 32 * GIB, Measured::Value(GIB), 0),
        ]));
        assert_eq!(
            scrape(&RuntimeMetrics::default(), &memories, &reading),
            [
                "nervix_physical_memory_bound_room_bytes{bound=\"available_ram\",memory=\"host\",\
                 memory_class=\"host\",physical_node_id=\"node-1\"} 42949672960",
                "nervix_physical_memory_bound_room_bytes{bound=\"control_group\",memory=\"host\",\
                 memory_class=\"host\",physical_node_id=\"node-1\"} 2147483648",
                "nervix_physical_memory_bound_room_bytes{bound=\"data\",memory=\"host\",\
                 memory_class=\"host\",physical_node_id=\"node-1\"} 7516192768",
                "nervix_physical_memory_capacity_bytes{memory=\"\
                 GPU-00000000-0000-0000-0000-000000000001\",memory_class=\"gpu\",\
                 physical_node_id=\"node-1\"} 25769803776",
                "nervix_physical_memory_capacity_bytes{memory=\"host\",memory_class=\"host\",\
                 physical_node_id=\"node-1\"} 68719476736",
                "nervix_physical_memory_file_cache_bytes{memory=\"host\",memory_class=\"host\",\
                 physical_node_id=\"node-1\"} 1073741824",
                "nervix_physical_memory_measurement_state{bound=\"available_ram\",memory=\"host\",\
                 memory_class=\"host\",physical_node_id=\"node-1\",state=\"measured\"} 1",
                "nervix_physical_memory_measurement_state{bound=\"control_group\",memory=\"host\",\
                 memory_class=\"host\",physical_node_id=\"node-1\",state=\"measured\"} 1",
                "nervix_physical_memory_measurement_state{bound=\"data\",memory=\"host\",\
                 memory_class=\"host\",physical_node_id=\"node-1\",state=\"measured\"} 1",
                "nervix_physical_memory_measurement_state{bound=\"device\",memory=\"\
                 GPU-00000000-0000-0000-0000-000000000001\",memory_class=\"gpu\",\
                 physical_node_id=\"node-1\",state=\"unknown\"} 1",
                "nervix_physical_memory_measurement_state{bound=\"device\",memory=\"\
                 GPU-00000000-0000-0000-0000-000000000001/gi9\",memory_class=\"gpu\",\
                 physical_node_id=\"node-1\",state=\"unknown\"} 1",
                "nervix_physical_memory_reading_timestamp_seconds{incarnation=\"\
                 18446744073709551615\",physical_node_id=\"node-1\"} 1798394938.5",
                "nervix_physical_memory_room_bytes{bound=\"control_group\",coverage=\"complete\",\
                 memory=\"host\",memory_class=\"host\",physical_node_id=\"node-1\"} 2147483648",
            ]
        );
    }

    #[test]
    fn a_scrape_keeps_nothing_of_the_reading_before_it() {
        let metrics = RuntimeMetrics::default();
        let missing = Measured::Unmeasured(UnmeasuredReason::Unreadable);
        let mut partial = reading(Measured::Value(vec![limited(
            "/server",
            6 * GIB,
            missing,
            0,
        )]));
        partial.available_ram_bytes = missing;
        let room = |coverage: &str| {
            format!(
                "nervix_physical_memory_room_bytes{{bound=\"data\",coverage=\"{coverage}\",\
                 memory=\"host\",memory_class=\"host\",physical_node_id=\"node-1\"}} 7516192768"
            )
        };
        let states = |state: &str| {
            ["available_ram", "control_group"].map(|bound| {
                format!(
                    "nervix_physical_memory_measurement_state{{bound=\"{bound}\",memory=\"host\",\
                     memory_class=\"host\",physical_node_id=\"node-1\",state=\"{state}\"}} 1"
                )
            })
        };
        let in_family = |scraped: &[String], family: &str| {
            let prefix = format!("nervix_physical_memory_{family}{{");
            scraped
                .iter()
                .filter(|line| line.starts_with(&prefix))
                .cloned()
                .collect::<Vec<_>>()
        };

        let first = scrape(&metrics, &[host(None)], &partial);
        assert_eq!(in_family(&first, "room_bytes"), [room("partial")]);
        assert_eq!(
            in_family(&first, "measurement_state")[..2],
            states("unknown")
        );
        assert_eq!(
            in_family(&first, "bound_room_bytes").len(),
            1,
            "an unknown bound has no figure"
        );
        for absent in ["capacity_bytes", "file_cache_bytes"] {
            assert_eq!(in_family(&first, absent), Vec::<String>::new());
        }

        let complete = reading(Measured::Value(Vec::new()));
        let second = scrape(&metrics, &[host(Some(bytes(64)))], &complete);
        assert_eq!(in_family(&second, "room_bytes"), [room("complete")]);
        assert_eq!(
            in_family(&second, "measurement_state")[..2],
            states("measured")
        );
        assert_eq!(
            in_family(&second, "bound_room_bytes").len(),
            2,
            "a server without a control-group limit has no figure for one"
        );
        assert_eq!(in_family(&second, "capacity_bytes").len(), 1);
        assert!(
            !metrics
                .prometheus_text()
                .contains("nervix_physical_memory_"),
            "the node's registry holds none of these series"
        );
    }

    #[test]
    fn a_scrape_names_each_family_once_and_in_order() {
        let node = ClusterNodeName::parse("node-1").expect("a valid node name");
        let physical = PhysicalMemorySeries {
            node: &node,
            physical_memory: &[host(Some(bytes(64)))],
            reading: &reading(Measured::Value(Vec::new())),
        };
        let text = text_of(&RuntimeMetrics::default(), &physical);
        let mut families = Vec::new();
        for line in text.lines() {
            if let Some(family) = line.strip_prefix("# TYPE ") {
                families.push(family);
            }
        }
        assert!(
            families.is_sorted_by(|left, right| left < right),
            "{families:?}"
        );
        assert!(families.contains(&"nervix_physical_memory_room_bytes gauge"));
    }
}
