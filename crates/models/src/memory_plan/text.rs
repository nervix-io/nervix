//! What an operator reads about a memory plan.
//!
//! Layer: vocabulary.
//! - **Owns.** The words for the plan of a graph node, for what a change comes to on a server and
//!   for a parametrizer with more partitions than branches, so that every surface says the same.
//! - **Depends on.** The memory plan, node references, the room of a server and how sizes print.
//! - **Must not know.** Which command or form shows the words, or how it lays them out.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{collections::BTreeMap, fmt, num::NonZeroU64};

use super::{
    AssessedNode, AssessedServer, CrowdedParametrizer, HeldPer, HoldingLimit, NodeMemoryPlan,
    PlannedHolding, PlannedHoldingKind, PlannedMemory, PlannedServerRoom, PlannedUnitRange,
    PlannedUnitRun, PlannedUnits, ServerShortfall, UnitsOnServer, UnlimitedHolding,
};
use crate::{ByteSize, ClusterNodeName, ParametrizerName};

/// The plan of one graph node in words.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NodeMemoryPlanText {
    /// The node, its figure and what that is taken from.
    pub figure: String,
    /// How the figure comes about: each thing the node holds with its limit, then its units with
    /// the branches each of them can serve and the partitions it reads.
    pub details: Vec<String>,
}

impl NodeMemoryPlan {
    /// This plan in words.
    pub fn text(&self) -> NodeMemoryPlanText {
        let mut details = Vec::new();
        if self.request().is_some() {
            details.push(format!("the most it can hold: {}", self.maximum()));
        }
        for holding in self.holdings() {
            details.push(self.holding_text(holding));
        }
        match self.units() {
            PlannedUnits::Scheduled { runs } => {
                for run in runs {
                    details.push(self.run_text(run));
                }
            }
            PlannedUnits::AwaitingPartitions { units: _, branches } => {
                details.push(Self::awaiting_text(branches));
            }
        }
        NodeMemoryPlanText {
            figure: self.figure_text(),
            details,
        }
    }

    fn figure_text(&self) -> String {
        let basis = match self.request() {
            Some(request) => format!("by {request}{}", self.copies_text()),
            None => "the most it can hold".to_string(),
        };
        format!(
            "{}: planned {}, {basis}",
            self.node().in_words(),
            self.planned()
        )
    }

    /// What the node's memory request is for, when it is for more than the node's one copy.
    fn copies_text(&self) -> String {
        let copies = self.copies();
        let parametrizers = copies
            .parametrizers
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(" and ");
        match (parametrizers.is_empty(), copies.outside_branches) {
            (false, true) => {
                format!(" for each branch of {parametrizers}, and once outside every branch")
            }
            (false, false) => format!(" for each branch of {parametrizers}"),
            (true, _) if self.runs_once() => String::new(),
            (true, _) => " for each unit".to_string(),
        }
    }

    /// Whether the node runs as one unit on one server.
    fn runs_once(&self) -> bool {
        match self.units() {
            PlannedUnits::Scheduled { runs } => match runs.as_slice() {
                [run] => run.range == PlannedUnitRange::Single && run.servers.len() <= 1,
                _ => false,
            },
            PlannedUnits::AwaitingPartitions {
                units: _,
                branches: _,
            } => false,
        }
    }

    fn holding_text(&self, holding: &PlannedHolding) -> String {
        let per = match &holding.per {
            HeldPer::Branch { parametrizer } => format!("for each branch of {parametrizer}"),
            HeldPer::Partition { parametrizer } => {
                format!("for each partition of {parametrizer}")
            }
            HeldPer::Unit if self.runs_once() => "once".to_string(),
            HeldPer::Unit => "for each unit".to_string(),
        };
        format!("{per}, {}: {}", holding.kind, holding.limit_text())
    }

    fn run_text(&self, run: &PlannedUnitRun) -> String {
        let each = if run.range.is_one_unit() { "" } else { " each" };
        let mut text = format!("{}: ", run.range);
        if let Some(served) = run.served_text() {
            text.push_str(&format!("{served}{each}, "));
        }
        text.push_str(&format!(
            "planned {}{each}, {}",
            self.unit_planned(run),
            run.servers_text()
        ));
        text
    }

    fn awaiting_text(branches: &BTreeMap<ParametrizerName, u64>) -> String {
        let mut text = "its partitions are not known yet".to_string();
        if !branches.is_empty() {
            text.push_str(&format!(": {} in all", branches_text(branches)));
        }
        text.push_str(", what each one is planned to hold is pending");
        text
    }
}

impl AssessedNode {
    /// The node's plan in words, with each server that has the room for it another one lacks.
    pub fn text(&self) -> NodeMemoryPlanText {
        let mut text = self.plan.text();
        for (short, other) in &self.elsewhere {
            text.details
                .push(format!("{other} has the room for it that {short} lacks"));
        }
        text
    }
}

impl fmt::Display for PlannedHoldingKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RouteOutput { relay, buffers } => {
                write!(formatter, "output to {relay}{}", buffers_text(*buffers))
            }
            Self::ErrorOutput { relay, buffers } => {
                write!(
                    formatter,
                    "error records for {relay}{}",
                    buffers_text(*buffers)
                )
            }
            Self::CollectedInput { relay } => write!(formatter, "input collected from {relay}"),
            Self::WaitingInput => formatter.write_str("input waiting for required state"),
            Self::Emission => formatter.write_str("records before they are sent"),
            Self::EmittedRows => formatter.write_str("rows kept for its error arms"),
            Self::RelayBatches { capacity } if *capacity == NonZeroU64::MIN => {
                formatter.write_str("1 batch for its consumers")
            }
            Self::RelayBatches { capacity } => {
                write!(formatter, "{capacity} batches for its consumers")
            }
            Self::MaterializedRow => formatter.write_str("newest row"),
            Self::RememberedKeys => formatter.write_str("remembered keys"),
            Self::OrderingKeys => formatter.write_str("ordering keys"),
            Self::WaitingRecords => formatter.write_str("records waiting for a match"),
            Self::WindowState => formatter.write_str("window state"),
            Self::CarriedState => formatter.write_str("carried state"),
            Self::GuestMemory => formatter.write_str("guest memory"),
            Self::GuestTables { elements } => {
                write!(formatter, "guest tables with {elements} elements")
            }
            Self::GuestSaves { saves } if *saves == NonZeroU64::MIN => {
                formatter.write_str("1 save of guest state")
            }
            Self::GuestSaves { saves } => write!(formatter, "{saves} saves of guest state"),
            Self::UndecidedInput => formatter.write_str("input the guest has not decided"),
            Self::PausedInput => formatter.write_str("input kept while paused"),
            Self::HashMapRows => formatter.write_str("rows"),
        }
    }
}

/// How many buffers an output fills, when they are more than one.
fn buffers_text(buffers: NonZeroU64) -> String {
    if buffers == NonZeroU64::MIN {
        return String::new();
    }
    format!(" in {buffers} buffers")
}

impl PlannedMemory {
    /// This figure without rounding, as a reader finds it again in a statement.
    fn exact_text(self) -> String {
        match self {
            Self::Exactly(bytes) => ByteSize(bytes).to_string(),
            Self::AtLeast(bytes) => format!("at least {}", ByteSize(bytes)),
        }
    }
}

impl PlannedHolding {
    /// The most a unit holds of it each time it holds it, and why no declared limit says so when
    /// none does.
    fn limit_text(&self) -> String {
        let maximum = self.maximum();
        let HoldingLimit::Unlimited {
            known_bytes: _,
            because,
        } = &self.limit
        else {
            return maximum.exact_text();
        };
        let known = if maximum.known_bytes() == 0 {
            "no size limit".to_string()
        } else {
            maximum.exact_text()
        };
        match because {
            UnlimitedHolding::FlushImmediate => {
                format!("{known}, because FLUSH IMMEDIATE passes on batches of any size")
            }
            UnlimitedHolding::CollectWithoutMaxBatchSize => {
                format!("{known}, because COLLECT FOR has no MAX BATCH SIZE")
            }
            UnlimitedHolding::WithoutMaxStateSize => {
                format!("{known}, because it has no MAX STATE SIZE")
            }
            UnlimitedHolding::WrittenWithoutLimit { writer } => {
                format!(
                    "{known}, because {} can write batches of any size",
                    writer.in_words()
                )
            }
            UnlimitedHolding::NoLimitToDeclare => known,
        }
    }
}

impl PlannedUnitRun {
    /// The branches one of these units serves and the partitions it reads, as far as the plan
    /// counts by them.
    fn served_text(&self) -> Option<String> {
        match (self.branches.is_empty(), self.partitions.is_empty()) {
            (false, false) => Some(format!(
                "{} and {}",
                branches_text(&self.branches),
                partitions_text(&self.partitions)
            )),
            (false, true) => Some(branches_text(&self.branches)),
            (true, false) => Some(partitions_text(&self.partitions)),
            (true, true) => None,
        }
    }

    /// Which servers run these units, with how many of them when it has several.
    fn servers_text(&self) -> String {
        let one_unit = self.range.is_one_unit();
        let servers = self
            .servers
            .iter()
            .map(|(server, UnitsOnServer { units, added: _ })| {
                if one_unit {
                    server.to_string()
                } else {
                    format!("{server} ({units})")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let unplaced = self.unplaced();
        if servers.is_empty() {
            return "without a server".to_string();
        }
        if unplaced > 0 {
            return format!("on {servers}, {unplaced} without a server");
        }
        format!("on {servers}")
    }
}

fn branches_text(branches: &BTreeMap<ParametrizerName, u64>) -> String {
    branches
        .iter()
        .map(|(parametrizer, count)| match count {
            1 => format!("1 branch of {parametrizer}"),
            _ => format!("{count} branches of {parametrizer}"),
        })
        .collect::<Vec<_>>()
        .join(" and ")
}

fn partitions_text(partitions: &BTreeMap<ParametrizerName, u64>) -> String {
    partitions
        .iter()
        .map(|(parametrizer, count)| match count {
            1 => format!("1 partition of {parametrizer}"),
            _ => format!("{count} partitions of {parametrizer}"),
        })
        .collect::<Vec<_>>()
        .join(" and ")
}

impl fmt::Display for CrowdedParametrizer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            parametrizer,
            partitions,
            max_branches,
        } = self;
        write!(
            formatter,
            "parametrizer {parametrizer} has {partitions} partitions but MAX BRANCHES \
             {max_branches}; each partition holds at least one branch, so it can hold {partitions}"
        )
    }
}

impl fmt::Display for PlannedServerRoom {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read(room) => room.fmt(formatter),
            Self::NotRead { reason } => write!(formatter, "not known: {reason}"),
        }
    }
}

impl fmt::Display for AssessedServer<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_server(
            formatter,
            self.server,
            self.planned,
            self.room,
            self.short_by(),
        )
    }
}

impl fmt::Display for ServerShortfall {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_server(
            formatter,
            &self.server,
            self.planned(),
            &self.room,
            self.short_by(),
        )
    }
}

/// What is planned for a server, the room it has, and what is missing when that is not enough.
fn write_server(
    formatter: &mut fmt::Formatter<'_>,
    server: &ClusterNodeName,
    planned: PlannedMemory,
    room: &impl fmt::Display,
    short_by: Option<PlannedMemory>,
) -> fmt::Result {
    write!(formatter, "server {server}: planned {planned}, room {room}")?;
    if let Some(short_by) = short_by {
        write!(formatter, ", short by {short_by}")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
