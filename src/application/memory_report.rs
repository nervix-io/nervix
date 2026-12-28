//! The lines a command prints for the memory a graph is planned to hold.
//!
//! Layer: control plane.
//! - **Owns.** The text of a memory plan, of what it comes to on each server, of the warnings it
//!   raises, and of the branches and the memory in use that are shown beside it.
//! - **Depends on.** The vocabulary's plans, assessments, warnings and memory readings, and the
//!   counts of live branches.
//! - **Must not know.** How a graph is planned, where a server's memory was read, who counted a
//!   branch, or which statement prints the lines.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "words the vocabulary's memory plans for the commands that show them"
    )
)]

use std::{collections::BTreeMap, num::NonZeroU64};

use nervix_models::{
    AssessedNode, AwaitingMemory, ByteSize, ClusterNodeName, CrowdedParametrizer, DomainName,
    HeldPer, HoldingLimit, InspectedNodeMemory, MemoryAssessment, MemoryRoom, MemoryWarnings,
    NodeMemoryPlan, NodeRef, NodeShortfall, ParametrizerName, PlanBasis, PlannedHolding,
    PlannedHoldingKind, PlannedMemory, PlannedServerRoom, PlannedUnitRange, PlannedUnitRun,
    PlannedUnits, ServerShortfall, UnitsOnServer, UnlimitedHolding,
};

use super::domain_memory::{LiveBranchCount, LiveBranches, Uncounted};
use crate::registry::PlacedMemory;

/// What an operator is warned about for the memory a change is planned to hold.
pub(in crate::application) struct MemoryWarningText<'warnings> {
    pub(in crate::application) warnings: &'warnings MemoryWarnings,
    /// The domain that changes, named when the command it answers changes several.
    pub(in crate::application) domain: Option<&'warnings DomainName>,
}

impl MemoryWarningText<'_> {
    /// One message for each warning: what it is about, then a line for each server and graph node
    /// it names.
    pub(in crate::application) fn messages(&self) -> Vec<String> {
        let MemoryWarnings {
            shortfalls,
            awaiting,
            crowded,
        } = self.warnings;
        let mut messages = Vec::new();
        if !shortfalls.is_empty() {
            let mut lines = vec![self.heading("the memory planned for this change does not fit")];
            for shortfall in shortfalls {
                lines.extend(Self::shortfall_lines(shortfall));
            }
            messages.push(lines.join("\n"));
        }
        if !awaiting.is_empty() {
            let mut lines = vec![self.heading(
                "an input has not reported its partitions yet, so what each partition is planned \
                 to hold is pending",
            )];
            for node in awaiting {
                lines.push(Self::awaiting_line(node));
            }
            messages.push(lines.join("\n"));
        }
        for parametrizer in crowded {
            messages.push(self.heading(&crowded_text(parametrizer)));
        }
        messages
    }

    fn heading(&self, about: &str) -> String {
        match self.domain {
            Some(domain) => format!("warning: domain '{domain}': {about}"),
            None => format!("warning: {about}"),
        }
    }

    /// The server and, under it, every node whose figure takes part in the shortfall. A node with
    /// no declared limit at all has no figure to show there.
    fn shortfall_lines(shortfall: &ServerShortfall) -> Vec<String> {
        let mut lines = vec![format!(
            "  {}",
            server_text(
                &shortfall.server,
                shortfall.planned(),
                &room_text(&shortfall.room),
                shortfall.short_by(),
            )
        )];
        for node in &shortfall.nodes {
            if node.planned.known_bytes() > 0 {
                lines.push(Self::short_node_line(node));
            }
        }
        lines
    }

    fn short_node_line(shortfall: &NodeShortfall) -> String {
        let NodeShortfall {
            node,
            units,
            planned,
            basis,
            elsewhere,
        } = shortfall;
        let several = *units > NonZeroU64::MIN;
        let mut line = format!("    {}", node_text(node));
        if several {
            line.push_str(&format!(", {units} units"));
        }
        let basis = match (basis, several) {
            (PlanBasis::Request, _) => "by its MEMORY REQUEST",
            (PlanBasis::Maximum, false) => "the most it can hold",
            (PlanBasis::Maximum, true) => "the most they can hold",
        };
        line.push_str(&format!(": {planned}, {basis}"));
        if let Some(server) = elsewhere {
            line.push_str(&format!("; {server} has room for it"));
        }
        line
    }

    fn awaiting_line(awaiting: &AwaitingMemory) -> String {
        let AwaitingMemory {
            node,
            planned,
            basis,
        } = awaiting;
        let basis = match basis {
            PlanBasis::Request => "by its MEMORY REQUEST",
            PlanBasis::Maximum => "the most it can hold",
        };
        format!("  {}: {planned} in all, {basis}", node_text(node))
    }
}

/// What a change is planned to add to the memory of its servers.
pub(in crate::application) struct MemoryAssessmentText<'assessment> {
    pub(in crate::application) assessment: &'assessment MemoryAssessment,
}

impl MemoryAssessmentText<'_> {
    /// The plan of every node the change adds or plans otherwise than before, then what that comes
    /// to on each server.
    pub(in crate::application) fn lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        for AssessedNode { plan, elsewhere: _ } in &self.assessment.nodes {
            lines.extend(NodeMemoryPlanText { plan }.lines());
        }
        for parametrizer in &self.assessment.crowded {
            lines.push(crowded_text(parametrizer));
        }
        for (server, room) in &self.assessment.servers {
            let planned = self.assessment.planned_for(server);
            let room_text = match room {
                PlannedServerRoom::Read(room) => room_text(room),
                PlannedServerRoom::NotRead { reason } => format!("not known: {reason}"),
            };
            lines.push(server_text(
                server,
                planned,
                &room_text,
                room.lacks(planned),
            ));
        }
        lines
    }
}

/// The memory a domain's graph is planned to hold, beside the branches that live in it and what its
/// servers hold now.
pub(in crate::application) struct DomainMemoryText<'memory> {
    pub(in crate::application) placed: &'memory PlacedMemory,
    /// In order of the parametrizers' names.
    pub(in crate::application) branches: &'memory [LiveBranches],
    /// Every server that runs a part of the graph.
    pub(in crate::application) servers: &'memory BTreeMap<ClusterNodeName, InspectedNodeMemory>,
}

impl DomainMemoryText<'_> {
    /// The plan of every graph node and what that comes to on each server. Then, apart from it, what
    /// was counted and measured for this answer.
    pub(in crate::application) fn lines(&self) -> Vec<String> {
        let mut lines = vec!["memory plan:".to_string()];
        for plan in &self.placed.plans {
            for line in (NodeMemoryPlanText { plan }).lines() {
                lines.push(format!("  {line}"));
            }
        }
        for parametrizer in &self.placed.crowded {
            lines.push(format!("  {}", crowded_text(parametrizer)));
        }
        for server in self.servers.keys() {
            let planned = self.placed.planned_on(server);
            lines.push(format!("  server {server}: planned {planned}"));
        }
        lines.push("memory now:".to_string());
        for branches in self.branches {
            lines.extend(Self::live_branch_lines(branches));
        }
        for (server, memory) in self.servers {
            lines.push(format!("  server {server}: {}", Self::now_text(memory)));
        }
        lines
    }

    /// How many branches live under a parametrizer and, under it, the partitions nobody counted.
    fn live_branch_lines(branches: &LiveBranches) -> Vec<String> {
        let LiveBranches {
            parametrizer,
            max_branches,
            count,
        } = branches;
        let mut uncounted_lines = Vec::new();
        let live = match count {
            LiveBranchCount::Stopped => "none while the domain is stopped".to_string(),
            LiveBranchCount::Running { counted, uncounted } => {
                for (because, partitions) in uncounted {
                    uncounted_lines.push(Self::uncounted_line(*partitions, because));
                }
                if uncounted.is_empty() {
                    counted.to_string()
                } else {
                    format!("at least {counted}")
                }
            }
        };
        let mut lines = vec![format!(
            "  live branches of {parametrizer}: {live}, MAX BRANCHES {max_branches}"
        )];
        lines.append(&mut uncounted_lines);
        lines
    }

    fn uncounted_line(partitions: NonZeroU64, because: &Uncounted) -> String {
        let one = partitions == NonZeroU64::MIN;
        let noun = if one { "partition" } else { "partitions" };
        match because {
            Uncounted::WithoutServer => format!("    {partitions} {noun} without a server"),
            Uncounted::Unanswered { server, reason } => {
                format!("    {partitions} {noun} on {server} not counted: {reason}")
            }
            Uncounted::NotInstalled { server } => {
                let them = if one { "it" } else { "them" };
                format!(
                    "    {partitions} {noun} on {server} not counted: {server} has yet to install \
                     {them}"
                )
            }
        }
    }

    /// What a server holds for every domain, and the room it has left.
    fn now_text(memory: &InspectedNodeMemory) -> String {
        match memory {
            InspectedNodeMemory::Reported(reading) => format!(
                "all domains hold {}, room {}",
                ByteSize(reading.held.total_bytes),
                room_text(&reading.room())
            ),
            InspectedNodeMemory::Unavailable { reason } => format!("not known: {reason}"),
        }
    }
}

/// The memory one graph node is planned to hold, and how that figure comes about.
pub(in crate::application) struct NodeMemoryPlanText<'plan> {
    pub(in crate::application) plan: &'plan NodeMemoryPlan,
}

impl NodeMemoryPlanText<'_> {
    /// The node's figure, then each thing it holds with its limit, then its units with the branches
    /// each of them can serve.
    pub(in crate::application) fn lines(&self) -> Vec<String> {
        let mut lines = vec![self.planned_line()];
        if self.plan.request().is_some() {
            lines.push(format!("  the most it can hold: {}", self.plan.maximum()));
        }
        for holding in self.plan.holdings() {
            lines.push(self.holding_line(holding));
        }
        match self.plan.units() {
            PlannedUnits::Scheduled { runs } => {
                for run in runs {
                    lines.push(self.run_line(run));
                }
            }
            PlannedUnits::AwaitingPartitions { units: _, branches } => {
                lines.push(Self::awaiting_line(branches));
            }
        }
        lines
    }

    fn planned_line(&self) -> String {
        let basis = match self.plan.request() {
            Some(request) => format!("by {request}{}", self.copies_text()),
            None => "the most it can hold".to_string(),
        };
        format!(
            "{}: planned {}, {basis}",
            node_text(self.plan.node()),
            self.plan.planned()
        )
    }

    /// What the node's memory request is for, when it is for more than the node's one copy.
    fn copies_text(&self) -> String {
        let copies = self.plan.copies();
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
        match self.plan.units() {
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

    fn holding_line(&self, holding: &PlannedHolding) -> String {
        let per = match &holding.per {
            HeldPer::Branch { parametrizer } => format!("for each branch of {parametrizer}"),
            HeldPer::Unit if self.runs_once() => "once".to_string(),
            HeldPer::Unit => "for each unit".to_string(),
        };
        format!(
            "  {per}, {}: {}",
            holding_kind_text(&holding.kind),
            limit_text(holding)
        )
    }

    fn run_line(&self, run: &PlannedUnitRun) -> String {
        let each = if run.range.is_one_unit() { "" } else { " each" };
        let mut line = format!("  {}: ", run.range);
        if !run.branches.is_empty() {
            line.push_str(&format!("{}{each}, ", branches_text(&run.branches)));
        }
        line.push_str(&format!(
            "planned {}{each}, {}",
            self.plan.unit_planned(&run.branches),
            servers_text(run)
        ));
        line
    }

    fn awaiting_line(branches: &BTreeMap<ParametrizerName, u64>) -> String {
        let mut line = "  its partitions are not known yet".to_string();
        if !branches.is_empty() {
            line.push_str(&format!(": {} in all", branches_text(branches)));
        }
        line.push_str(", what each one is planned to hold is pending");
        line
    }
}

/// A graph node as an operator names it: its kind in words, then its name.
fn node_text(node: &NodeRef) -> String {
    format!(
        "{} {}",
        node.kind.keyword_phrase().to_ascii_lowercase(),
        node.identifier
    )
}

fn holding_kind_text(kind: &PlannedHoldingKind) -> String {
    match kind {
        PlannedHoldingKind::RouteOutput { relay } => format!("output to {relay}"),
        PlannedHoldingKind::CollectedInput { relay } => format!("input collected from {relay}"),
        PlannedHoldingKind::Emission => "records before they are sent".to_string(),
        PlannedHoldingKind::RelayBatches { capacity } if *capacity == NonZeroU64::MIN => {
            "1 batch for its consumers".to_string()
        }
        PlannedHoldingKind::RelayBatches { capacity } => {
            format!("{capacity} batches for its consumers")
        }
        PlannedHoldingKind::MaterializedRow => "newest row".to_string(),
        PlannedHoldingKind::RememberedKeys => "remembered keys".to_string(),
        PlannedHoldingKind::HeldBackRows => "rows held back".to_string(),
        PlannedHoldingKind::WaitingRecords => "records waiting for a match".to_string(),
        PlannedHoldingKind::WindowState => "window state".to_string(),
        PlannedHoldingKind::CarriedState => "carried state".to_string(),
        PlannedHoldingKind::GuestMemory => "guest memory".to_string(),
        PlannedHoldingKind::GuestTables { elements } => {
            format!("guest tables with {elements} elements")
        }
        PlannedHoldingKind::PausedInput => "input kept while paused".to_string(),
        PlannedHoldingKind::HashMapRows => "rows".to_string(),
    }
}

/// The most a unit holds of `holding` each time it holds it, and why no declared limit says so
/// when none does.
fn limit_text(holding: &PlannedHolding) -> String {
    let maximum = holding.maximum();
    let HoldingLimit::Unlimited {
        known_bytes: _,
        because,
    } = &holding.limit
    else {
        return maximum.to_string();
    };
    let known = if maximum.known_bytes() == 0 {
        "no size limit".to_string()
    } else {
        maximum.to_string()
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
                node_text(writer)
            )
        }
        UnlimitedHolding::NoLimitToDeclare => known,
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

/// Which servers run the units of `run`, with how many of them when it has several.
fn servers_text(run: &PlannedUnitRun) -> String {
    let one_unit = run.range.is_one_unit();
    let servers = run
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
    let unplaced = run.unplaced();
    if servers.is_empty() {
        return "without a server".to_string();
    }
    if unplaced > 0 {
        return format!("on {servers}, {unplaced} without a server");
    }
    format!("on {servers}")
}

fn crowded_text(crowded: &CrowdedParametrizer) -> String {
    let CrowdedParametrizer {
        parametrizer,
        partitions,
        max_branches,
    } = crowded;
    format!(
        "parametrizer {parametrizer} has {partitions} partitions but MAX BRANCHES {max_branches}; \
         each partition holds at least one branch, so it can hold {partitions}"
    )
}

/// How much room a server has and what bounds it. Figures the server could not read may bound it
/// more tightly, so a room without them is incomplete.
fn room_text(room: &MemoryRoom) -> String {
    let coverage = if room.is_complete() {
        ""
    } else {
        " (incomplete)"
    };
    format!(
        "{} limited by {}{coverage}",
        ByteSize(room.bytes),
        room.bound
    )
}

fn server_text(
    server: &ClusterNodeName,
    planned: PlannedMemory,
    room: &str,
    short_by: Option<PlannedMemory>,
) -> String {
    let mut line = format!("server {server}: planned {planned}, room {room}");
    if let Some(short_by) = short_by {
        line.push_str(&format!(", short by {short_by}"));
    }
    line
}

#[cfg(test)]
mod tests;
