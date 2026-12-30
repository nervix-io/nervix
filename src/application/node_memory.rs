//! Every live node's memory, as `DESCRIBE CLUSTER` and `SHOW NODES` show it, what a domain holds of
//! it, as `DESCRIBE DOMAIN` shows it, and this node's own, as its metrics endpoint exposes it.
//!
//! Layer: control plane.
//! - **Owns.** Taking this node's reading of its memory, and of what its domains hold of it, when a
//!   command, another node or a scrape asks for it, asking the other live nodes for theirs, showing
//!   a reading for the run that took it and no other, and the lines a command prints for a node's
//!   memory.
//! - **Depends on.** The server's memory figures, this node's runtime and executor, the
//!   interconnect's typed requests and the vocabulary's memory reading and holdings.
//! - **Must not know.** How a node counts what its graphs hold, which file or call a figure comes
//!   from, or what a placement does with the room.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "asks the live nodes for a reading of their memory for a session command"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};

use meticulous::OptionExt as _;
use nervix_execution::MemoryClass;
use nervix_interconnect::{
    DescribeDomainMemoryRequest, DescribeDomainMemoryResponse, DescribeNodeMemoryRequest,
    DescribeNodeMemoryResponse, Transport,
};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeName, ControlGroupMemory, Detected, DomainHoldings, DomainName,
    DomainNodeRef, DomainUnitHoldings, GpuDevice, GpuInventory, GpuMemory, GpuPartition,
    GpuPartitions, GpuUuid, InspectedNodeMemory, Measured, MeasuredSum, NodeMemoryReading, NodeRef,
    PhysicalMemory, PhysicalMemoryId, ResidentStateMemory, ServerDomainMemory,
};
use nervix_primitives::sync::Arc;
use tracing::{debug, warn};

use super::domain_clock::current_timestamp;
use crate::{
    capacity::{HostMemory, HostMemorySource},
    runtime::{HeldMemorySample, Runtime, SampledDomains},
};

/// Why a server that owes an answer is not asked, or has none to show any more.
pub(in crate::application) const NOT_LIVE: &str = "the node is not live";

/// Why a run that is live now has no answer.
pub(in crate::application) const JOINED_LATER: &str =
    "the node joined after the live nodes were asked";

/// Why what a server answered is not shown.
pub(in crate::application) const DOES_NOT_ADD_UP: &str =
    "its figures are too large to add to those of the other servers";

/// Takes this node's readings of its memory, and asks the other nodes for theirs.
#[derive(Clone)]
pub(in crate::application) struct NodeMemoryReader {
    inner: Arc<NodeMemoryReaderInner>,
}

struct NodeMemoryReaderInner {
    /// The run every reading is taken by.
    run: ClusterNodeIdentity,
    /// The memories this run found in its server when it started.
    physical_memory: Vec<PhysicalMemory>,
    host_memory: HostMemorySource,
    runtime: Runtime,
}

/// One reading of this node's memory, with what its graphs hold of it part by part.
pub(in crate::application) struct NodeMemorySample {
    pub(in crate::application) reading: NodeMemoryReading,
    /// What each domain that was asked about holds, unit by unit. One that runs nothing on the node
    /// and holds nothing there is left out.
    pub(in crate::application) domains: BTreeMap<DomainName, DomainUnitHoldings>,
    /// What the units of each graph node keep as state, in every domain.
    pub(in crate::application) states: BTreeMap<DomainNodeRef, ResidentStateMemory>,
}

impl NodeMemoryReader {
    pub(in crate::application) fn new(
        run: ClusterNodeIdentity,
        physical_memory: Vec<PhysicalMemory>,
        host_memory: HostMemorySource,
        runtime: Runtime,
    ) -> Self {
        Self {
            inner: Arc::new(NodeMemoryReaderInner {
                run,
                physical_memory,
                host_memory,
                runtime,
            }),
        }
    }

    pub(in crate::application) fn node(&self) -> &ClusterNodeName {
        self.inner.run.node_id()
    }

    pub(in crate::application) fn physical_memory(&self) -> &[PhysicalMemory] {
        &self.inner.physical_memory
    }

    /// Reads this node's memory now. A figure that nothing gives is missing from the reading with
    /// its reason, so a node always has a reading of its own.
    pub(in crate::application) async fn read(&self) -> NodeMemoryReading {
        self.sample(SampledDomains::None).await.reading
    }

    /// Reads this node's memory now, and what each of the `sampled` domains holds of it. All of it
    /// comes from one reading of what the graphs hold, so its parts belong together.
    pub(in crate::application) async fn sample(
        &self,
        sampled: SampledDomains<'_>,
    ) -> NodeMemorySample {
        let observed_at = current_timestamp();
        let host = self.read_host_memory().await;
        let data_limit = self.inner.runtime.executor().data_limits().data;
        let HeldMemorySample {
            node: held,
            domains,
            states,
        } = self.inner.runtime.sample_held_memory(sampled);
        NodeMemorySample {
            reading: NodeMemoryReading {
                incarnation: self.inner.run.incarnation(),
                observed_at,
                held,
                data_limit_bytes: NonZeroU64::new(data_limit.as_u64())
                    .assured("startup refuses a Data setting of zero bytes"),
                available_ram_bytes: host.ram.available_bytes,
                control_groups: host.control_groups,
            },
            domains,
            states,
        }
    }

    /// The reading another node asked this one for.
    pub(in crate::application) async fn answer(&self) -> DescribeNodeMemoryResponse {
        let reading = self.read().await;
        self.hold_answer_if_told().await;
        DescribeNodeMemoryResponse { reading }
    }

    /// What another node asked this one that `domain` holds here.
    pub(in crate::application) async fn answer_about(
        &self,
        domain: &DomainName,
    ) -> DescribeDomainMemoryResponse {
        let answer = self.read_domain(domain).await;
        self.hold_answer_if_told().await;
        answer
    }

    async fn read_domain(&self, domain: &DomainName) -> DescribeDomainMemoryResponse {
        let sample = self.sample(SampledDomains::One(domain)).await;
        DescribeDomainMemoryResponse {
            reading: sample.reading,
            holdings: sample
                .domains
                .get(domain)
                .map(DomainUnitHoldings::by_graph_node),
        }
    }

    /// Keeps an answer back while a test holds it. No other build waits here.
    async fn hold_answer_if_told(&self) {
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .fault_injection()
            .pause_node_memory_answer_if_armed(self.node())
            .await;
    }

    /// The server's figures come out of files, so they are read on a blocking thread. A node whose
    /// blocking threads are all taken is still described: what it counts itself needs none.
    async fn read_host_memory(&self) -> HostMemory {
        let executor = self.inner.runtime.executor();
        let reader = self.clone();
        let outcome = executor
            .run_blocking_if_free(
                // Each file is at most a page of text, which its figures replace at once.
                executor.charge_nothing(MemoryClass::Management),
                move |_, _| reader.inner.host_memory.read(),
            )
            .await;
        match outcome {
            Ok(Some(host)) => host,
            Ok(None) => {
                debug!("every blocking thread was taken when this node was asked for its memory");
                HostMemory::not_taken()
            }
            Err(error) => {
                debug!(
                    error = %format_args!("{error:#}"),
                    "this node stopped before it read its server's memory"
                );
                HostMemory::not_taken()
            }
        }
    }

    /// Asks each of `nodes` for a reading, all at once: this node itself, and every other one
    /// through the typed request. A node whose request fails has the reason in place of a reading.
    /// The request has no timer: a node that is live answers, and one that leaves ends its request
    /// through the transport's liveness.
    pub(in crate::application) async fn ask(
        &self,
        nodes: impl IntoIterator<Item = ClusterNodeName>,
        interconnect: &Transport,
    ) -> NodeMemoryAnswers {
        let answers = futures_util::future::join_all(nodes.into_iter().map(|node| async move {
            if &node == self.node() {
                let reading = self.read().await;
                return (node, NodeMemoryAnswer::Reading(reading));
            }
            let answer = match interconnect.request(&node, DescribeNodeMemoryRequest).await {
                Ok(DescribeNodeMemoryResponse { reading }) => NodeMemoryAnswer::Reading(reading),
                // The reply's reporting boundary: the whole chain of contexts, on one line.
                Err(error) => NodeMemoryAnswer::Failed {
                    reason: format!("{error:#}"),
                },
            };
            (node, answer)
        }))
        .await;
        NodeMemoryAnswers {
            by_node: answers.into_iter().collect(),
        }
    }

    /// Asks each of `nodes` what `domain` holds there, all at once, as [`Self::ask`] asks for their
    /// memory.
    pub(in crate::application) async fn ask_about(
        &self,
        domain: &DomainName,
        nodes: impl IntoIterator<Item = ClusterNodeName>,
        interconnect: &Transport,
    ) -> DomainMemoryAnswers {
        let answers = futures_util::future::join_all(nodes.into_iter().map(|node| async move {
            if &node == self.node() {
                return (node, Ok(self.read_domain(domain).await));
            }
            let request = DescribeDomainMemoryRequest {
                domain: domain.clone(),
            };
            let answer = interconnect.request(&node, request).await;
            (node, answer)
        }))
        .await;
        let mut memory = BTreeMap::new();
        let mut holdings = BTreeMap::new();
        for (node, answer) in answers {
            let answer = match answer {
                Ok(DescribeDomainMemoryResponse {
                    reading,
                    holdings: of_domain,
                }) => {
                    if let Some(of_domain) = of_domain {
                        holdings.insert(node.clone(), of_domain);
                    }
                    NodeMemoryAnswer::Reading(reading)
                }
                // The reply's reporting boundary: the whole chain of contexts, on one line.
                Err(error) => NodeMemoryAnswer::Failed {
                    reason: format!("{error:#}"),
                },
            };
            memory.insert(node, answer);
        }
        DomainMemoryAnswers {
            memory: NodeMemoryAnswers { by_node: memory },
            holdings,
        }
    }
}

/// What the nodes answered. A request names a node and no run of it, so an answer shows nothing
/// until it is matched with the runs that are live after the last answer arrived.
pub(in crate::application) struct NodeMemoryAnswers {
    by_node: BTreeMap<ClusterNodeName, NodeMemoryAnswer>,
}

enum NodeMemoryAnswer {
    Reading(NodeMemoryReading),
    /// The request ended without a reading.
    Failed {
        reason: String,
    },
}

impl NodeMemoryAnswers {
    /// The memory of each run in `live`, the runs the answering node knows once every answer is
    /// in. A node that restarted while it was asked, or joined after the question went out, has the
    /// reason in place of a reading. A node that is no longer live has nothing.
    pub(in crate::application) fn of_live_runs(
        mut self,
        live: impl IntoIterator<Item = ClusterNodeIdentity>,
    ) -> BTreeMap<ClusterNodeName, InspectedNodeMemory> {
        let mut shown = BTreeMap::new();
        for run in live {
            let memory = match self.by_node.remove(run.node_id()) {
                Some(NodeMemoryAnswer::Reading(reading)) => {
                    InspectedNodeMemory::of_run(reading, run.incarnation())
                }
                Some(NodeMemoryAnswer::Failed { reason }) => {
                    InspectedNodeMemory::Unavailable { reason }
                }
                None => InspectedNodeMemory::Unavailable {
                    reason: JOINED_LATER.to_string(),
                },
            };
            shown.insert(run.node_id().clone(), memory);
        }
        shown
    }
}

/// What the nodes answered about one domain.
pub(in crate::application) struct DomainMemoryAnswers {
    memory: NodeMemoryAnswers,
    /// What the domain holds on each node that runs a unit of it or holds something for it.
    holdings: BTreeMap<ClusterNodeName, DomainHoldings>,
}

impl DomainMemoryAnswers {
    /// What the domain holds on each run in `live`, by the rules of
    /// [`NodeMemoryAnswers::of_live_runs`]. `expected` has every node that is to hold something for
    /// the domain, with the graph nodes it keeps a replica of. One of those is shown even when it
    /// has nothing of the domain, as where the units of a stopped domain are to run, and it is named
    /// when it is not live. Any other node with nothing of the domain is left out.
    pub(in crate::application) fn of_live_runs(
        mut self,
        live: impl IntoIterator<Item = ClusterNodeIdentity>,
        mut expected: BTreeMap<ClusterNodeName, BTreeSet<NodeRef>>,
    ) -> BTreeMap<ClusterNodeName, ServerDomainMemory> {
        let mut shown = BTreeMap::new();
        // A reader adds up what the servers hold, so what is shown has to add up.
        let mut sum = MeasuredSum::default();
        for (node, memory) in self.memory.of_live_runs(live) {
            // A node that keeps no replica and is expected all the same has an empty set.
            let replicas = expected.remove(&node);
            let reason = match memory {
                InspectedNodeMemory::Reported(reading) => {
                    let holdings = match self.holdings.remove(&node) {
                        Some(holdings) => holdings,
                        None if replicas.is_some() => DomainHoldings::nothing(),
                        None => continue,
                    };
                    if sum.admits(&holdings) {
                        let memory = ServerDomainMemory::Reported {
                            node: reading,
                            holdings,
                        };
                        shown.insert(node, memory);
                        continue;
                    }
                    warn!(
                        node = node.as_str(),
                        "what the nodes report of a domain's memory does not fit 64 bits, so this \
                         node's part is left out"
                    );
                    DOES_NOT_ADD_UP.to_string()
                }
                InspectedNodeMemory::Unavailable { reason } => reason,
            };
            let memory = ServerDomainMemory::Unavailable {
                reason,
                replicas: replicas.unwrap_or_default(),
            };
            shown.insert(node, memory);
        }
        for (node, replicas) in expected {
            let memory = ServerDomainMemory::Unavailable {
                reason: NOT_LIVE.to_string(),
                replicas,
            };
            shown.insert(node, memory);
        }
        shown
    }
}

/// What a command prints in a node's block for its memory.
pub(in crate::application) struct NodeMemoryDescription<'memory> {
    pub(in crate::application) memory: &'memory InspectedNodeMemory,
}

impl NodeMemoryDescription<'_> {
    /// What the node's graphs hold, then the room there is for more with the bound that sets it,
    /// and under it when the reading was taken, by which run, what each bound leaves and who
    /// reported it, and every figure that is missing.
    pub(in crate::application) fn lines(&self) -> Vec<String> {
        let reading = match self.memory {
            InspectedNodeMemory::Reported(reading) => reading,
            InspectedNodeMemory::Unavailable { reason } => {
                return vec![
                    format!("  held memory: not available: {reason}"),
                    format!("  memory room: not available: {reason}"),
                ];
            }
        };
        let room = reading.room();
        let coverage = if room.is_complete() {
            ""
        } else {
            " (incomplete)"
        };
        let mut lines = vec![
            format!("  held memory: {}", reading.held),
            format!(
                "  memory room: {} limited by {}{coverage}",
                room.bytes, room.bound
            ),
            format!(
                "    read: incarnation {} at {}",
                reading.incarnation,
                reading.observed_at.to_rfc3339()
            ),
            format!(
                "    data: room={} limit={} (counted by Nervix)",
                reading.data_room_bytes(),
                reading.data_limit_bytes
            ),
        ];
        if let Measured::Value(bytes) = reading.available_ram_bytes {
            lines.push(format!(
                "    available RAM: room={bytes} (reported by the operating system)"
            ));
        }
        if let Measured::Value(groups) = &reading.control_groups {
            if groups.is_empty() {
                lines.push(
                    "    control groups: no limit (reported by the operating system)".to_string(),
                );
            }
            for memory in groups {
                lines.push(Self::control_group_line(memory));
            }
        }
        for missing in &room.missing {
            lines.push(format!(
                "    not read: {}: {}",
                missing.figure, missing.reason
            ));
        }
        lines
    }

    fn control_group_line(memory: &ControlGroupMemory) -> String {
        format!(
            "    control group {}: room={} limit={} used={} file-cache={} (reported by {})",
            memory.group,
            Self::figure(memory.room_bytes()),
            Self::figure(memory.limit_bytes.value().copied()),
            Self::figure(memory.used_bytes.value().copied()),
            Self::figure(memory.file_cache_bytes.value().copied()),
            memory.group.hierarchy
        )
    }

    /// A byte count, or `unknown` for one the reading is missing.
    fn figure(bytes: Option<u64>) -> String {
        match bytes {
            Some(bytes) => bytes.to_string(),
            None => "unknown".to_string(),
        }
    }
}

/// What a command prints in a node's block for the memories its server has, as the node's
/// committed record describes them.
pub(in crate::application) struct PhysicalMemoryDescription<'record> {
    /// The RAM of the server, when its operating system reported how much.
    pub(in crate::application) host_memory: Option<NonZeroU64>,
    pub(in crate::application) gpus: &'record GpuInventory,
}

impl PhysicalMemoryDescription<'_> {
    /// The server's RAM, then each GPU with the memory its work uses. No line repeats a memory: a
    /// GPU without its own points to the RAM, and the partitions that share one GPU instance's
    /// memory are listed behind it.
    pub(in crate::application) fn lines(&self) -> Vec<String> {
        let mut lines = vec!["  physical memory:".to_string()];
        let host = PhysicalMemoryId::HostRam;
        match self.host_memory {
            Some(bytes) => lines.push(format!("    {host}: {bytes}")),
            None => lines.push(format!(
                "    {host}: size not reported by the operating system"
            )),
        }
        for device in self.gpus.devices() {
            lines.extend(Self::device_lines(device));
        }
        lines
    }

    fn device_lines(device: &GpuDevice) -> Vec<String> {
        let model = match &device.model {
            Detected::Value(model) => model.to_string(),
            Detected::Undetected(reason) => format!("model undetected: {reason}"),
        };
        let gpu = match device.uuid {
            Detected::Value(gpu) => gpu,
            Detected::Undetected(reason) => {
                let memory = match &device.memory {
                    GpuMemory::Dedicated { bytes } | GpuMemory::Partitioned { bytes, .. } => {
                        format!("{} of its own", Self::size(bytes))
                    }
                    GpuMemory::HostRam => format!("uses {}", PhysicalMemoryId::HostRam),
                };
                return vec![format!(
                    "    unidentified GPU ({model}): {memory}, identifier undetected: {reason}"
                )];
            }
        };
        match &device.memory {
            GpuMemory::Dedicated { bytes } => vec![format!(
                "    {gpu} ({model}): {}, room not measured",
                Self::size(bytes)
            )],
            GpuMemory::HostRam => {
                vec![format!(
                    "    {gpu} ({model}): uses {}",
                    PhysicalMemoryId::HostRam
                )]
            }
            GpuMemory::Partitioned { bytes, partitions } => {
                let mut lines = vec![format!(
                    "    {gpu} ({model}): {}, divided into partitions",
                    Self::size(bytes)
                )];
                match partitions {
                    Detected::Value(partitions) => {
                        lines.extend(Self::partition_lines(gpu, partitions));
                    }
                    Detected::Undetected(reason) => {
                        lines.push(format!("      partitions undetected: {reason}"));
                    }
                }
                lines
            }
        }
    }

    /// One line for each GPU instance of `gpu` with the partitions that use its memory, then one
    /// for each partition whose instance is unknown.
    fn partition_lines(gpu: GpuUuid, partitions: &GpuPartitions) -> Vec<String> {
        let mut lines = Vec::new();
        for memory in partitions.instance_memories(gpu) {
            let users = memory
                .partitions
                .iter()
                .map(|partition| Self::partition(partition));
            lines.push(format!(
                "      {}: {}, room not measured, used by {}",
                memory.id,
                Self::size(&memory.total_bytes),
                users.collect::<Vec<_>>().join(", ")
            ));
        }
        for partition in partitions.as_slice() {
            if let Detected::Undetected(reason) = partition.instance {
                lines.push(format!(
                    "      {}: {}, GPU instance undetected: {reason}",
                    Self::partition(partition),
                    Self::size(&partition.memory_bytes)
                ));
            }
        }
        lines
    }

    fn partition(partition: &GpuPartition) -> String {
        match &partition.uuid {
            Detected::Value(uuid) => uuid.to_string(),
            Detected::Undetected(reason) => format!("unidentified partition ({reason})"),
        }
    }

    fn size(bytes: &Detected<NonZeroU64>) -> String {
        match bytes {
            Detected::Value(bytes) => bytes.to_string(),
            Detected::Undetected(reason) => format!("size undetected ({reason})"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, fs, iter::Peekable, slice};

    use meticulous::ResultExt as _;
    use nervix_models::{
        ClusterNodeIncarnation, ControlGroup, ControlGroupHierarchy, GpuDevices, GpuPartitionUuid,
        HeldMemoryHolder, HeldMemoryLine, HeldMemoryReport, MeasuredMemory, MemoryFigure,
        ModelKind, ModelName, PropertyText, Timestamp, UndetectedReason, UnmeasuredReason,
    };

    use super::*;
    use crate::capacity::{ControlGroupFiles, HostRam, SuppliedHostMemory};

    const GIB: u64 = 1 << 30;

    fn bytes(gibibytes: u64) -> NonZeroU64 {
        NonZeroU64::new(gibibytes * GIB).expect("positive")
    }

    fn run(node: &str, incarnation: u64) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(
            ClusterNodeName::parse(node).expect("a valid node name"),
            ClusterNodeIncarnation::new(incarnation),
        )
    }

    /// A reading by run `incarnation` of a node that holds 1 KiB of state out of 8 GiB of Data, on
    /// a server with 40 GiB of available RAM and no container limit.
    fn reading(incarnation: u64) -> NodeMemoryReading {
        NodeMemoryReading {
            incarnation: ClusterNodeIncarnation::new(incarnation),
            observed_at: Timestamp::from_unix_nanos(1_798_394_938_000_000_000),
            held: HeldMemoryReport {
                total_bytes: 1_024,
                lines: vec![HeldMemoryLine {
                    holder: HeldMemoryHolder::State,
                    bytes: 1_024,
                }],
            },
            data_limit_bytes: bytes(8),
            available_ram_bytes: Measured::Value(40 * GIB),
            control_groups: Measured::Value(Vec::new()),
        }
    }

    fn printed(memory: &InspectedNodeMemory) -> Vec<String> {
        NodeMemoryDescription { memory }.lines()
    }

    /// The block a command prints for one node's memory, read back by a script that has nothing
    /// but the reply of `DESCRIBE CLUSTER` or `SHOW NODES`.
    struct PrintedMemory<'text> {
        lines: Peekable<slice::Iter<'text, String>>,
    }

    /// One printed control group, a figure that is printed as unknown being none.
    struct PrintedControlGroup {
        group: ControlGroup,
        room: Option<u64>,
        limit: Option<u64>,
        used: Option<u64>,
        file_cache: Option<u64>,
    }

    /// The printed figures that are missing, in their order.
    struct PrintedMissing {
        figures: VecDeque<(String, UnmeasuredReason)>,
    }

    impl<'text> PrintedMemory<'text> {
        fn new(lines: &'text [String]) -> Self {
            for line in lines {
                assert_eq!(line.lines().count(), 1, "{line:?} is one line of a reply");
            }
            Self {
                lines: lines.iter().peekable(),
            }
        }

        /// What follows `label` on the next line, when that line opens with it.
        fn next_if_labelled(&mut self, label: &str) -> Option<&'text str> {
            let rest = self.lines.peek()?.strip_prefix(label)?;
            self.lines.next();
            Some(rest)
        }

        fn next_labelled(&mut self, label: &str) -> &'text str {
            self.next_if_labelled(label)
                .assured("the block prints this line here")
        }

        fn read(mut self) -> InspectedNodeMemory {
            let held = self.next_labelled("  held memory: ");
            if let Some(reason) = held.strip_prefix("not available: ") {
                assert_eq!(self.next_labelled("  memory room: not available: "), reason);
                assert_eq!(self.lines.next(), None);
                return InspectedNodeMemory::Unavailable {
                    reason: reason.to_string(),
                };
            }
            let printed_room = self.next_labelled("  memory room: ");
            let (incarnation, observed_at) = self
                .next_labelled("    read: incarnation ")
                .split_once(" at ")
                .assured("the run, then the time");
            let (data_room, data_limit) = self
                .next_labelled("    data: room=")
                .strip_suffix(" (counted by Nervix)")
                .and_then(|data| data.split_once(" limit="))
                .assured("the room, the limit and their source");
            let available_ram = self
                .next_if_labelled("    available RAM: room=")
                .map(|room| {
                    room.strip_suffix(" (reported by the operating system)")
                        .assured("the figure's source follows it")
                        .parse::<u64>()
                        .assured("the figure is a byte count")
                });
            let no_limit = self
                .next_if_labelled("    control groups: no limit (reported by the operating system)")
                .is_some();
            let mut printed_groups = Vec::new();
            while let Some(line) = self.next_if_labelled("    control group ") {
                printed_groups.push(PrintedControlGroup::read(line));
            }
            let mut missing = PrintedMissing::read(&mut self);
            assert_eq!(self.lines.next(), None);

            let available_ram_bytes = missing.figure(available_ram, MemoryFigure::AvailableRam);
            let control_groups = if no_limit || !printed_groups.is_empty() {
                let mut groups = Vec::new();
                for printed in printed_groups {
                    groups.push(printed.with_missing(&mut missing));
                }
                Measured::Value(groups)
            } else {
                missing.figure(None, MemoryFigure::ControlGroups)
            };
            assert!(missing.figures.is_empty(), "every missing figure is one");
            let reading = NodeMemoryReading {
                incarnation: ClusterNodeIncarnation::new(
                    incarnation.parse().assured("the run is a number"),
                ),
                observed_at: observed_at.parse().assured("the time is an RFC 3339 one"),
                held: Self::held(held),
                data_limit_bytes: data_limit.parse().assured("the limit is a byte count"),
                available_ram_bytes,
                control_groups,
            };
            assert_eq!(data_room, reading.data_room_bytes().to_string());
            let room = reading.room();
            let incomplete = if room.missing.is_empty() {
                ""
            } else {
                " (incomplete)"
            };
            assert_eq!(
                printed_room,
                format!("{} limited by {}{incomplete}", room.bytes, room.bound)
            );
            InspectedNodeMemory::Reported(reading)
        }

        fn held(figures: &str) -> HeldMemoryReport {
            let mut fields = figures.split(' ');
            let total_bytes = fields
                .next()
                .and_then(|field| field.strip_prefix("total="))
                .assured("the total comes first")
                .parse()
                .assured("the total is a byte count");
            let mut lines = Vec::new();
            for field in fields {
                let (name, bytes) = field.split_once('=').assured("a line is holder=bytes");
                let holder = HeldMemoryHolder::ALL
                    .into_iter()
                    .find(|holder| holder.as_str() == name)
                    .assured("every line names a kind of holder");
                lines.push(HeldMemoryLine {
                    holder,
                    bytes: bytes.parse().assured("a line's figure is a byte count"),
                });
            }
            HeldMemoryReport { total_bytes, lines }
        }
    }

    impl PrintedControlGroup {
        /// Reads what follows `control group ` on a line.
        fn read(line: &str) -> Self {
            let (path, rest) = Self::unquoted(line);
            let (figures, hierarchy) = rest
                .strip_prefix(": ")
                .and_then(|rest| rest.strip_suffix(')'))
                .and_then(|rest| rest.split_once(" (reported by "))
                .assured("the figures, then their source");
            let hierarchy = [
                ControlGroupHierarchy::Unified,
                ControlGroupHierarchy::MemoryController,
            ]
            .into_iter()
            .find(|candidate| candidate.to_string() == hierarchy)
            .assured("the source is a version of control groups");
            let mut fields = figures.split(' ');
            let mut figure = |label: &str| {
                let text = fields
                    .next()
                    .and_then(|field| field.strip_prefix(label))
                    .assured("the figures come in one order");
                match text {
                    "unknown" => None,
                    bytes => Some(
                        bytes
                            .parse::<u64>()
                            .assured("a known figure is a byte count"),
                    ),
                }
            };
            Self {
                group: ControlGroup { hierarchy, path },
                room: figure("room="),
                limit: figure("limit="),
                used: figure("used="),
                file_cache: figure("file-cache="),
            }
        }

        /// The text in the quotes that open `text`, its escapes undone, and what follows them.
        fn unquoted(text: &str) -> (String, &str) {
            let mut rest = text.strip_prefix('"').assured("a path is quoted");
            let mut path = String::new();
            loop {
                let (character, after) = Self::next_character(rest);
                rest = after;
                match character {
                    '"' => return (path, rest),
                    '\\' => {
                        let (escape, after) = Self::next_character(rest);
                        rest = after;
                        match escape {
                            'n' => path.push('\n'),
                            'r' => path.push('\r'),
                            't' => path.push('\t'),
                            '0' => path.push('\0'),
                            'u' => {
                                let (code, after) = rest
                                    .strip_prefix('{')
                                    .and_then(|rest| rest.split_once('}'))
                                    .assured("a code point is in braces");
                                rest = after;
                                let code =
                                    u32::from_str_radix(code, 16).assured("a code point is hex");
                                path.push(char::from_u32(code).assured("it names a character"));
                            }
                            itself => path.push(itself),
                        }
                    }
                    plain => path.push(plain),
                }
            }
        }

        fn next_character(text: &str) -> (char, &str) {
            let mut characters = text.chars();
            let character = characters.next().assured("the quotes are closed");
            (character, characters.as_str())
        }

        fn with_missing(self, missing: &mut PrintedMissing) -> ControlGroupMemory {
            let group = &self.group;
            let memory = ControlGroupMemory {
                limit_bytes: missing
                    .figure(self.limit, MemoryFigure::ControlGroupLimit(group.clone())),
                used_bytes: missing
                    .figure(self.used, MemoryFigure::ControlGroupUsage(group.clone())),
                file_cache_bytes: missing.figure(
                    self.file_cache,
                    MemoryFigure::ControlGroupFileCache(group.clone()),
                ),
                group: group.clone(),
            };
            assert_eq!(self.room, memory.room_bytes());
            memory
        }
    }

    impl PrintedMissing {
        fn read(block: &mut PrintedMemory<'_>) -> Self {
            let mut figures = VecDeque::new();
            while let Some(line) = block.next_if_labelled("    not read: ") {
                // A path can hold any text, and a reason holds no colon.
                let (figure, reason) = line.rsplit_once(": ").assured("the figure, then why");
                let reason = [
                    UnmeasuredReason::NotReported,
                    UnmeasuredReason::Unreadable,
                    UnmeasuredReason::NotUnderstood,
                    UnmeasuredReason::NotTaken,
                ]
                .into_iter()
                .find(|candidate| candidate.to_string() == reason)
                .assured("every reason is one of the reading's");
                figures.push_back((figure.to_string(), reason));
            }
            Self { figures }
        }

        /// `printed` when the block has it, and otherwise the reason the next missing line gives,
        /// which has to name `figure`.
        fn figure<T>(&mut self, printed: Option<T>, figure: MemoryFigure) -> Measured<T> {
            if let Some(value) = printed {
                return Measured::Value(value);
            }
            let (name, reason) = self
                .figures
                .pop_front()
                .assured("a figure that is not printed is named as missing");
            assert_eq!(name, figure.to_string());
            Measured::Unmeasured(reason)
        }
    }

    #[test]
    fn bolero_described_node_memory_reads_back_whole() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary =
                    nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
                let memory = match arbitrary.inspected_node_memory() {
                    // A reason is one line of display text, as the answering node writes it.
                    InspectedNodeMemory::Unavailable { reason } => {
                        InspectedNodeMemory::Unavailable {
                            reason: reason.replace(['\n', '\r'], " "),
                        }
                    }
                    reported => reported,
                };
                assert_eq!(PrintedMemory::new(&printed(&memory)).read(), memory);
            });
    }

    #[test]
    fn a_reading_prints_its_tightest_bound_and_the_source_of_each_figure() {
        let group = |path: &str, limit, used, cache| ControlGroupMemory {
            group: ControlGroup {
                hierarchy: ControlGroupHierarchy::Unified,
                path: path.to_string(),
            },
            limit_bytes: Measured::Value(limit),
            used_bytes: used,
            file_cache_bytes: Measured::Value(cache),
        };
        let in_a_container = NodeMemoryReading {
            control_groups: Measured::Value(vec![
                group("/orders/server", 2 * GIB, Measured::Value(2 * GIB), GIB),
                group(
                    "/orders",
                    16 * GIB,
                    Measured::Unmeasured(UnmeasuredReason::Unreadable),
                    0,
                ),
            ]),
            ..reading(5)
        };
        assert_eq!(
            printed(&InspectedNodeMemory::Reported(in_a_container)),
            [
                "  held memory: total=1024 state=1024",
                "  memory room: 1073741824 limited by control group \"/orders/server\" \
                 (incomplete)",
                "    read: incarnation 5 at 2026-12-27T18:08:58Z",
                "    data: room=8589933568 limit=8589934592 (counted by Nervix)",
                "    available RAM: room=42949672960 (reported by the operating system)",
                "    control group \"/orders/server\": room=1073741824 limit=2147483648 \
                 used=2147483648 file-cache=1073741824 (reported by cgroup v2)",
                "    control group \"/orders\": room=unknown limit=17179869184 used=unknown \
                 file-cache=0 (reported by cgroup v2)",
                "    not read: usage of control group \"/orders\": the operating system refused \
                 the read",
            ]
        );
        assert_eq!(
            printed(&InspectedNodeMemory::Reported(reading(5)))[1..],
            [
                "  memory room: 8589933568 limited by data",
                "    read: incarnation 5 at 2026-12-27T18:08:58Z",
                "    data: room=8589933568 limit=8589934592 (counted by Nervix)",
                "    available RAM: room=42949672960 (reported by the operating system)",
                "    control groups: no limit (reported by the operating system)",
            ]
        );
    }

    #[test]
    fn a_reading_is_shown_for_the_run_that_took_it_and_for_no_other() {
        let failure = "the connection to the node ended";
        let answers = NodeMemoryAnswers {
            by_node: [
                ("node-1", NodeMemoryAnswer::Reading(reading(5))),
                ("node-2", NodeMemoryAnswer::Reading(reading(5))),
                ("node-3", NodeMemoryAnswer::Reading(reading(5))),
                (
                    "node-4",
                    NodeMemoryAnswer::Failed {
                        reason: failure.to_string(),
                    },
                ),
                ("node-5", NodeMemoryAnswer::Reading(reading(5))),
            ]
            .into_iter()
            .map(|(node, answer)| (run(node, 5).node_id().clone(), answer))
            .collect(),
        };
        let another_run = |current: u64| {
            format!(
                "incarnation 5 of the node took the reading, and the node that answered knows \
                 incarnation {current} as the current one"
            )
        };
        let unavailable = |reason: &str| InspectedNodeMemory::Unavailable {
            reason: reason.to_string(),
        };
        // node-2 restarted after it answered, node-3 answered from a run that is newer than the
        // one gossip knows, node-5 left, and node-6 joined.
        let shown = answers.of_live_runs([
            run("node-1", 5),
            run("node-2", 6),
            run("node-3", 4),
            run("node-4", 5),
            run("node-6", 1),
        ]);
        assert_eq!(
            shown.into_iter().collect::<Vec<_>>(),
            [
                ("node-1", InspectedNodeMemory::Reported(reading(5))),
                ("node-2", unavailable(&another_run(6))),
                ("node-3", unavailable(&another_run(4))),
                ("node-4", unavailable(failure)),
                (
                    "node-6",
                    unavailable("the node joined after the live nodes were asked")
                ),
            ]
            .map(|(node, memory)| (run(node, 5).node_id().clone(), memory))
        );
    }

    #[test]
    fn a_domain_is_shown_where_it_holds_something_or_is_planned() {
        let node = |name: &str| run(name, 5).node_id().clone();
        let mut held = DomainHoldings::nothing();
        held.memories[0].measured = MeasuredMemory::Exactly(8 << 20);
        let read = |names: [&str; 4]| {
            names
                .into_iter()
                .map(|name| (node(name), NodeMemoryAnswer::Reading(reading(5))))
                .collect::<BTreeMap<_, _>>()
        };
        let mut memory = read(["node-1", "node-2", "node-3", "node-4"]);
        memory.insert(
            node("node-5"),
            NodeMemoryAnswer::Failed {
                reason: "the connection to the node ended".to_string(),
            },
        );
        let answers = DomainMemoryAnswers {
            memory: NodeMemoryAnswers { by_node: memory },
            holdings: BTreeMap::from([
                (node("node-1"), held.clone()),
                (node("node-4"), held.clone()),
            ]),
        };
        let totals = NodeRef::new(
            ModelKind::Relay,
            ModelName::parse("totals").expect("a valid name"),
        );
        // node-2 is to run a part of the graph and holds nothing yet, node-3 has nothing to do with
        // it, node-4 restarted after it answered, node-5 never did, and node-6 left before anybody
        // was asked. node-1 and node-5 keep a replica.
        let shown = answers.of_live_runs(
            [
                run("node-1", 5),
                run("node-2", 5),
                run("node-3", 5),
                run("node-4", 6),
                run("node-5", 5),
            ],
            BTreeMap::from([
                (node("node-1"), BTreeSet::from([totals.clone()])),
                (node("node-2"), BTreeSet::new()),
                (node("node-5"), BTreeSet::from([totals.clone()])),
                (node("node-6"), BTreeSet::from([totals.clone()])),
            ]),
        );
        let reported = |holdings| ServerDomainMemory::Reported {
            node: reading(5),
            holdings,
        };
        let unavailable = |reason: &str, replicas| ServerDomainMemory::Unavailable {
            reason: reason.to_string(),
            replicas,
        };
        assert_eq!(
            shown,
            BTreeMap::from([
                (node("node-1"), reported(held)),
                (node("node-2"), reported(DomainHoldings::nothing())),
                (
                    node("node-4"),
                    unavailable(
                        "incarnation 5 of the node took the reading, and the node that answered \
                         knows incarnation 6 as the current one",
                        BTreeSet::new()
                    )
                ),
                (
                    node("node-5"),
                    unavailable(
                        "the connection to the node ended",
                        BTreeSet::from([totals.clone()])
                    )
                ),
                (
                    node("node-6"),
                    unavailable("the node is not live", BTreeSet::from([totals]))
                ),
            ])
        );
    }

    /// No server has as much memory, so one of them reported nonsense, and nobody can say which.
    #[test]
    fn what_does_not_add_up_with_the_other_servers_is_left_out() {
        let node = |name: &str| run(name, 5).node_id().clone();
        let holding = |bytes: u64| {
            let mut held = DomainHoldings::nothing();
            held.memories[0].measured = MeasuredMemory::Exactly(bytes);
            held
        };
        let names = ["node-1", "node-2", "node-3"];
        let answers = DomainMemoryAnswers {
            memory: NodeMemoryAnswers {
                by_node: names
                    .into_iter()
                    .map(|name| (node(name), NodeMemoryAnswer::Reading(reading(5))))
                    .collect(),
            },
            holdings: BTreeMap::from([
                (node("node-1"), holding(8 << 20)),
                (node("node-2"), holding(u64::MAX)),
                (node("node-3"), holding(24 << 20)),
            ]),
        };
        let shown = answers.of_live_runs(names.map(|name| run(name, 5)), BTreeMap::new());
        let reported = |bytes| ServerDomainMemory::Reported {
            node: reading(5),
            holdings: holding(bytes),
        };
        assert_eq!(
            shown,
            BTreeMap::from([
                (node("node-1"), reported(8 << 20)),
                (
                    node("node-2"),
                    ServerDomainMemory::Unavailable {
                        reason: "its figures are too large to add to those of the other servers"
                            .to_string(),
                        replicas: BTreeSet::new(),
                    }
                ),
                (node("node-3"), reported(24 << 20)),
            ])
        );
    }

    #[test]
    fn a_server_lists_its_ram_and_each_card_with_the_memory_its_work_uses() {
        let gpu = |last: u8| {
            let mut uuid = [0; 16];
            uuid[15] = last;
            GpuUuid::from_bytes(uuid).expect("not the nil UUID")
        };
        let partition = |last: u8, instance, gibibytes| {
            let mut uuid = [0; 16];
            uuid[15] = last;
            GpuPartition {
                uuid: Detected::Value(
                    GpuPartitionUuid::from_bytes(uuid).expect("not the nil UUID"),
                ),
                instance,
                memory_bytes: Detected::Value(bytes(gibibytes)),
            }
        };
        let device = |model: &str, uuid, memory| GpuDevice {
            model: Detected::Value(PropertyText::new(model).expect("short text")),
            uuid,
            memory,
        };
        let dedicated = |gibibytes| GpuMemory::Dedicated {
            bytes: Detected::Value(bytes(gibibytes)),
        };
        let refused = UndetectedReason::QueryFailed;
        let partitions = GpuPartitions::try_from(vec![
            partition(1, Detected::Value(1), 20),
            partition(2, Detected::Value(1), 20),
            partition(3, Detected::Undetected(refused), 5),
        ])
        .expect("a bounded list");
        let gpus = GpuInventory::Devices {
            devices: GpuDevices::try_from(vec![
                device("NVIDIA RTX 4090", Detected::Value(gpu(1)), dedicated(24)),
                device("NVIDIA RTX 4090", Detected::Value(gpu(2)), dedicated(24)),
                device("NVIDIA Tegra", Detected::Value(gpu(3)), GpuMemory::HostRam),
                device(
                    "NVIDIA A100",
                    Detected::Value(gpu(4)),
                    GpuMemory::Partitioned {
                        bytes: Detected::Value(bytes(40)),
                        partitions: Detected::Value(partitions),
                    },
                ),
                device(
                    "NVIDIA H100",
                    Detected::Value(gpu(5)),
                    GpuMemory::Partitioned {
                        bytes: Detected::Undetected(refused),
                        partitions: Detected::Undetected(refused),
                    },
                ),
                device("NVIDIA L4", Detected::Undetected(refused), dedicated(24)),
            ])
            .expect("a bounded, nonempty list"),
            driver: Detected::Undetected(refused),
        };
        let described = |host_memory, gpus: &GpuInventory| {
            PhysicalMemoryDescription { host_memory, gpus }.lines()
        };
        assert_eq!(
            described(Some(bytes(64)), &gpus),
            [
                "  physical memory:",
                "    host: 68719476736",
                "    GPU-00000000-0000-0000-0000-000000000001 (NVIDIA RTX 4090): 25769803776, \
                 room not measured",
                "    GPU-00000000-0000-0000-0000-000000000002 (NVIDIA RTX 4090): 25769803776, \
                 room not measured",
                "    GPU-00000000-0000-0000-0000-000000000003 (NVIDIA Tegra): uses host",
                "    GPU-00000000-0000-0000-0000-000000000004 (NVIDIA A100): 42949672960, divided \
                 into partitions",
                "      GPU-00000000-0000-0000-0000-000000000004/gi1: 21474836480, room not \
                 measured, used by MIG-00000000-0000-0000-0000-000000000001, \
                 MIG-00000000-0000-0000-0000-000000000002",
                "      MIG-00000000-0000-0000-0000-000000000003: 5368709120, GPU instance \
                 undetected: the library refused the query",
                "    GPU-00000000-0000-0000-0000-000000000005 (NVIDIA H100): size undetected (the \
                 library refused the query), divided into partitions",
                "      partitions undetected: the library refused the query",
                "    unidentified GPU (NVIDIA L4): 25769803776 of its own, identifier undetected: \
                 the library refused the query",
            ]
        );
        assert_eq!(
            described(None, &GpuInventory::NoDevice),
            [
                "  physical memory:",
                "    host: size not reported by the operating system",
            ]
        );
    }

    /// A reader for `runtime` on a server whose container files are the ones below `served`.
    fn reader(runtime: Runtime, served: &std::path::Path) -> NodeMemoryReader {
        NodeMemoryReader::new(
            run("node-1", 5),
            Vec::new(),
            HostMemorySource::Supplied(SuppliedHostMemory {
                ram: HostRam {
                    total_bytes: Some(bytes(64)),
                    available_bytes: Measured::Value(40 * GIB),
                },
                control_groups: ControlGroupFiles::below(served),
            }),
            runtime,
        )
    }

    #[nervix_primitives::test]
    async fn each_reading_is_taken_when_it_is_asked_for() {
        let served = tempfile::tempdir().expect("a directory for the kernel's files");
        let process = served.path().join("proc/self");
        let group = served.path().join("sys/fs/cgroup/server");
        for directory in [&process, &group] {
            fs::create_dir_all(directory).expect("the files' directory");
        }
        for (file, text) in [
            (process.join("cgroup"), "0::/server\n"),
            (
                process.join("mountinfo"),
                "37 28 0:32 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n",
            ),
            (group.join("memory.max"), "4096\n"),
            (group.join("memory.current"), "1024\n"),
            (
                group.join("memory.stat"),
                "inactive_file 256\nactive_file 256\n",
            ),
        ] {
            fs::write(file, text).expect("the file");
        }
        let reader = reader(Runtime::new(), served.path());
        let before = current_timestamp();
        let first = reader.read().await;
        let after = current_timestamp();
        assert_eq!(first.incarnation, ClusterNodeIncarnation::new(5));
        assert!(before <= first.observed_at && first.observed_at <= after);
        assert_eq!(first.available_ram_bytes, Measured::Value(40 * GIB));
        assert_eq!(first.held, reader.inner.runtime.held_memory_report());
        assert_eq!(
            first.data_limit_bytes.get(),
            reader.inner.runtime.executor().data_limits().data.as_u64()
        );
        assert_eq!(first.room().bytes, 4_096 - (1_024 - 512));

        fs::write(group.join("memory.current"), "2048\n").expect("the file");
        let second = reader.read().await;
        assert!(first.observed_at <= second.observed_at);
        assert_eq!(second.room().bytes, 4_096 - (2_048 - 512));
    }

    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    #[test]
    fn a_node_whose_blocking_threads_are_all_taken_still_gives_its_own_figures() {
        use nervix_execution::Executor;
        use nervix_primitives::{runtime::Builder, sync::oneshot, task};

        let runtime = Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .expect("the fixture runs its jobs one at a time");
        runtime.block_on(async {
            let served = tempfile::tempdir().expect("a directory without the kernel's files");
            let executor = Executor::default();
            let reader = reader(Runtime::with_executor(executor.clone()), served.path());
            let (release, released) = oneshot::channel::<()>();
            let mut held = Some(released);
            let mut jobs = Vec::new();
            for _ in 0..executor.blocking_capacity().threads().get() {
                task::consume_budget().await;
                let held = held.take();
                let executor = executor.clone();
                jobs.push(task::spawn(async move {
                    let charge = executor.charge_nothing(MemoryClass::Management);
                    let job = executor.run_blocking(charge, move |_, _| {
                        if let Some(held) = held {
                            held.blocking_recv()
                                .expect("the fixture releases the job that holds the thread");
                        }
                    });
                    job.await
                }));
            }
            let handed_over = u64::try_from(jobs.len()).expect("a pool's threads fit a count");
            while executor.ordinary_blocking().submitted < handed_over {
                task::yield_now().await;
            }
            let reading = reader.read().await;
            assert_eq!(
                reading.available_ram_bytes,
                Measured::Unmeasured(UnmeasuredReason::NotTaken)
            );
            assert_eq!(
                reading.control_groups,
                Measured::Unmeasured(UnmeasuredReason::NotTaken)
            );
            assert_eq!(reading.room().bytes, reading.data_room_bytes());

            release
                .send(())
                .expect("the first job still holds the thread");
            for job in jobs {
                job.await
                    .expect("the fixture's job is joined")
                    .expect("the job completes");
            }
            assert_eq!(
                reader.read().await.available_ram_bytes,
                Measured::Value(40 * GIB),
                "the next reading is taken as soon as a thread is free"
            );
        });
    }
}
