//! The lines a command prints for the memory a graph is planned to hold.
//!
//! Layer: control plane.
//! - **Owns.** The text of the warnings a plan raises and of the branches and the memory in use
//!   that are shown beside a plan, and how a command lays out all of them.
//! - **Depends on.** The vocabulary's plans, assessments, warnings and memory readings with their
//!   words, and the counts of live branches.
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
    AwaitingMemory, ByteSize, ClusterNodeName, DomainName, InspectedNodeMemory, MemoryAssessment,
    MemoryWarnings, NodeMemoryPlanText, NodeShortfall, PlanBasis, ServerShortfall,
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
            messages.push(self.heading(&parametrizer.to_string()));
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
        let mut lines = vec![format!("  {shortfall}")];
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
        let mut line = format!("    {}", node.in_words());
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
        let node = node.in_words();
        if planned.known_bytes() == 0 {
            return format!("  {node}: nothing limits what it can hold");
        }
        let basis = match basis {
            PlanBasis::Request => "by its MEMORY REQUEST",
            PlanBasis::Maximum => "the most it can hold",
        };
        format!("  {node}: {planned} in all, {basis}")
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
        for node in &self.assessment.nodes {
            lines.extend(plan_lines(node.text()));
        }
        for parametrizer in &self.assessment.crowded {
            lines.push(parametrizer.to_string());
        }
        for server in self.assessment.on_servers() {
            lines.push(server.to_string());
        }
        lines
    }
}

/// A node's figure and, indented under it, how that comes about.
fn plan_lines(plan: NodeMemoryPlanText) -> Vec<String> {
    let NodeMemoryPlanText { figure, details } = plan;
    let mut lines = vec![figure];
    for detail in details {
        lines.push(format!("  {detail}"));
    }
    lines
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
            for line in plan_lines(plan.text()) {
                lines.push(format!("  {line}"));
            }
        }
        for parametrizer in &self.placed.crowded {
            lines.push(format!("  {parametrizer}"));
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
                ByteSize(reading.held.total_bytes).rounded_up(),
                reading.room()
            ),
            InspectedNodeMemory::Unavailable { reason } => format!("not known: {reason}"),
        }
    }
}

#[cfg(test)]
mod tests;
