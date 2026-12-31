//! What an operator reads about the memory a domain's graph holds now.
//!
//! Layer: vocabulary.
//! - **Owns.** The words for what a graph node, a server and all servers together hold for a domain,
//!   for a limit beside its use, for a buffer and for what was not measured, so that every surface
//!   says the same.
//! - **Depends on.** The report on a domain's memory, its plan, node references and how sizes print.
//! - **Must not know.** Which command or form shows the words, or how it lays them out.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use meticulous::OptionExt as _;

use super::{
    BufferMeasurement, BufferMemory, DomainMemory, GraphNodeMemory, LimitedResource, LimitedUse,
    LiveBranchCount, LiveBranches, MeasuredMemory, NodeHoldings, ServerDomainMemory, Uncounted,
    UncountedPartitions,
};
use crate::{ByteSize, PhysicalMemoryClass, PhysicalMemoryId};

/// Something a report shows, in words.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DomainMemoryLine {
    /// What it is about and its figure.
    pub figure: String,
    /// What the figure is made of, and what it leaves out.
    pub details: Vec<String>,
}

/// What a figure of a report leaves out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Gaps {
    /// The connector buffers nobody measures, one for each server that keeps it.
    buffers: usize,
    /// The servers that gave no answer.
    servers: usize,
}

impl PhysicalMemoryClass {
    /// The class as a sentence about bytes names it.
    const fn in_words(self) -> &'static str {
        match self {
            Self::Host => "RAM",
            Self::Gpu => "GPU memory",
        }
    }
}

impl PhysicalMemoryId {
    /// The memory as a sentence about bytes names it.
    fn in_words(self) -> String {
        match self {
            Self::HostRam => PhysicalMemoryClass::Host.in_words().to_owned(),
            Self::Gpu(_) | Self::GpuInstance { .. } => self.to_string(),
        }
    }
}

impl LimitedResource {
    /// The limit as a reader finds it again in the statement that declares it.
    fn limit_text(self, bytes: u64) -> String {
        let bytes = ByteSize(bytes);
        match self {
            Self::WindowState => format!("MAX STATE SIZE {bytes}"),
            Self::CarriedState => format!("the {bytes} its STATE SCHEMA takes"),
            Self::GuestMemory => format!("MAX MEMORY {bytes}"),
            Self::GuestTables => format!("the {bytes} its MAX TABLE ELEMENTS allows"),
        }
    }
}

impl fmt::Display for LimitedResource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::WindowState => "window state",
            Self::CarriedState => "carried state",
            Self::GuestMemory => "guest memory",
            Self::GuestTables => "guest tables",
        })
    }
}

impl fmt::Display for LimitedUse {
    /// The use of the fullest copy beside the limit, which is for one copy.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            resource,
            limit_bytes,
            copies,
            used_bytes: _,
            fullest_bytes,
        } = self;
        let limit = resource.limit_text(*limit_bytes);
        let fullest = ByteSize(*fullest_bytes).rounded_up();
        match copies {
            0 => write!(
                formatter,
                "{resource}: no copy runs now, each may take {limit}"
            ),
            1 => write!(
                formatter,
                "{resource}: its one copy takes {fullest} of {limit}"
            ),
            copies => write!(
                formatter,
                "{resource}: the fullest of {copies} copies takes {fullest} of {limit}"
            ),
        }
    }
}

impl fmt::Display for BufferMemory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            connector,
            entity,
            buffer,
            measurement,
            bound,
            owners,
            limits,
        } = self;
        write!(formatter, "{connector} {entity} {buffer}: ")?;
        match measurement {
            BufferMeasurement::Measured { bytes } => ByteSize(*bytes).rounded_up().fmt(formatter),
            BufferMeasurement::Unknown => formatter.write_str("not measured"),
            BufferMeasurement::IncludedInNode => {
                formatter.write_str("included in the graph node's measured bytes")
            }
            BufferMeasurement::SharedListener => {
                formatter.write_str("part of the server's shared listener")
            }
            BufferMeasurement::NoData => formatter.write_str("holds no graph data in memory"),
        }?;
        let owner = owners.kind();
        if limits.is_empty() {
            write!(formatter, ", {bound}")?;
        }
        for limit in limits {
            write!(formatter, ", {}", limit.text(owner))?;
        }
        if let Some(client) = owners.client() {
            write!(formatter, ", shared client {client}")?;
        }
        match owners.count() {
            Some(1) => write!(formatter, ", 1 {}", owner.in_words()),
            Some(count) => write!(formatter, ", {count} {}s", owner.in_words()),
            None => write!(formatter, ", {} count unavailable", owner.in_words()),
        }
    }
}

/// What a graph node holds in each class of physical memory, the RAM of its servers first. `partial`
/// says that one of its servers is missing.
fn held_text(held: &BTreeMap<PhysicalMemoryClass, NodeHoldings>, partial: bool) -> String {
    let mut parts = Vec::new();
    for (class, holdings) in held {
        let mut measured = holdings.measured();
        if partial {
            measured = measured.with_a_gap();
        }
        let mut part = measured.to_string();
        if *class != PhysicalMemoryClass::Host {
            part.push_str(&format!(" of {}", class.in_words()));
        }
        if holdings.shared_bytes > 0 {
            if holdings.own_bytes == 0 {
                part.push_str(", all of it shared");
            } else {
                let shared = ByteSize(holdings.shared_bytes).rounded_up();
                part.push_str(&format!(", {shared} of it shared"));
            }
        }
        parts.push(part);
    }
    if parts.is_empty() {
        let nothing = if partial {
            MeasuredMemory::NOTHING.with_a_gap()
        } else {
            MeasuredMemory::NOTHING
        };
        return nothing.to_string();
    }
    parts.join(", and ")
}

impl GraphNodeMemory<'_> {
    /// The node with what it holds beside what is planned for it. Under it, each limit beside its
    /// use, each buffer of its connector and, for a node on several servers, each of those.
    pub fn text(&self) -> DomainMemoryLine {
        let held = self.held();
        let mut figure = format!("{}: ", self.node.in_words());
        match &held {
            Some(held) => {
                figure.push_str("holds ");
                figure.push_str(&held_text(held, self.has_unknown_server()));
            }
            None => figure.push_str("not known"),
        }
        if let Some(plan) = self.plan {
            figure.push_str(&format!("; planned {}", plan.planned()));
        }
        let mut details = Vec::new();
        for holdings in held.unwrap_or_default().values() {
            details.extend(holdings.limited.iter().map(ToString::to_string));
            details.extend(holdings.buffers.iter().map(ToString::to_string));
        }
        if self.servers.len() > 1 {
            for (server, on_server) in &self.servers {
                let mut line = format!("on {server}: ");
                match on_server.held.by_class() {
                    Some(held) => line.push_str(&held_text(&held, false)),
                    None => line.push_str("not known"),
                }
                if let Some(planned) = on_server.planned {
                    line.push_str(&format!("; planned {planned}"));
                }
                details.push(line);
            }
        }
        DomainMemoryLine { figure, details }
    }
}

impl ServerDomainMemory {
    /// What the server holds for every domain and the room it has left. Under it, what this domain
    /// holds in each of its memories.
    pub fn text(&self) -> DomainMemoryLine {
        match self {
            Self::Reported { node, holdings } => DomainMemoryLine {
                figure: format!(
                    "all domains hold {}, room {}",
                    ByteSize(node.held.total_bytes).rounded_up(),
                    node.room()
                ),
                details: holdings
                    .memories
                    .iter()
                    .map(|held| {
                        format!(
                            "this domain holds {} in {}",
                            held.measured,
                            held.memory.in_words()
                        )
                    })
                    .collect(),
            },
            // Each graph node it keeps a replica of names it in a line of its own.
            Self::Unavailable {
                reason,
                replicas: _,
            } => DomainMemoryLine {
                figure: format!("not known: {reason}"),
                details: Vec::new(),
            },
        }
    }
}

impl LiveBranches {
    /// How many branches live under the parametrizer and, under it, the partitions nobody counted.
    pub fn text(&self) -> DomainMemoryLine {
        let Self {
            parametrizer,
            max_branches,
            count,
        } = self;
        let (live, uncounted) = match count {
            LiveBranchCount::Stopped => ("none while the domain is stopped".to_owned(), &[][..]),
            LiveBranchCount::Running { counted, uncounted } => {
                let live = if uncounted.is_empty() {
                    counted.to_string()
                } else {
                    format!("at least {counted}")
                };
                (live, uncounted.as_slice())
            }
        };
        DomainMemoryLine {
            figure: format!("live branches of {parametrizer}: {live}, MAX BRANCHES {max_branches}"),
            details: uncounted.iter().map(ToString::to_string).collect(),
        }
    }
}

impl fmt::Display for UncountedPartitions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            because,
            partitions,
        } = self;
        let one = partitions.get() == 1;
        let noun = if one { "partition" } else { "partitions" };
        match because {
            Uncounted::WithoutServer => {
                write!(formatter, "{partitions} {noun} without a server")
            }
            Uncounted::Unanswered { server, reason } => {
                write!(
                    formatter,
                    "{partitions} {noun} on {server} not counted: {reason}"
                )
            }
            Uncounted::NotInstalled { server } => {
                let them = if one { "it" } else { "them" };
                write!(
                    formatter,
                    "{partitions} {noun} on {server} not counted: {server} has yet to install \
                     {them}"
                )
            }
        }
    }
}

impl Gaps {
    /// What is missing, or nothing when the figure is complete.
    fn text(self) -> Option<String> {
        let mut missing = Vec::new();
        match self.buffers {
            0 => {}
            1 => missing.push("1 buffer not measured".to_owned()),
            buffers => missing.push(format!("{buffers} buffers not measured")),
        }
        match self.servers {
            0 => {}
            1 => missing.push("1 server not known".to_owned()),
            servers => missing.push(format!("{servers} servers not known")),
        }
        if missing.is_empty() {
            return None;
        }
        Some(missing.join(", "))
    }
}

impl DomainMemory {
    fn gaps(&self) -> Gaps {
        let mut gaps = Gaps {
            buffers: 0,
            servers: 0,
        };
        for memory in self.servers.values() {
            match memory {
                ServerDomainMemory::Reported { node: _, holdings } => {
                    let mut shared = BTreeSet::new();
                    for row in &holdings.nodes {
                        for buffer in &row.holdings.buffers {
                            if buffer.is_unknown()
                                && buffer.owners.client().is_none_or(|client| {
                                    shared.insert((client, buffer.buffer.as_str()))
                                })
                            {
                                gaps.buffers = gaps
                                    .buffers
                                    .checked_add(1)
                                    .assured("a report lists fewer than 2^64 buffers");
                            }
                        }
                    }
                }
                ServerDomainMemory::Unavailable { .. } => {
                    gaps.servers = gaps
                        .servers
                        .checked_add(1)
                        .assured("a cluster has fewer than 2^64 servers");
                }
            }
        }
        gaps
    }

    /// What the servers hold for the domain between them, and what that leaves out.
    pub fn total_text(&self) -> String {
        let totals = self
            .totals()
            .into_iter()
            .map(|(class, measured)| format!("{measured} in {}", class.in_words()))
            .collect::<Vec<_>>()
            .join(" and ");
        match self.gaps().text() {
            Some(gaps) => format!("its servers together hold {totals}: {gaps}"),
            None => format!("its servers together hold {totals}"),
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
