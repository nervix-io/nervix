//! The lines a command prints for the memory a graph is planned to hold and the memory it holds.
//!
//! Layer: control plane.
//! - **Owns.** The text of the warnings a plan raises, and how a command lays out a plan and what
//!   was counted and measured beside it.
//! - **Depends on.** The vocabulary's plans, assessments, warnings and domain memory reports with
//!   their words.
//! - **Must not know.** How a graph is planned, where a server's memory was read, who counted a
//!   branch, or which statement prints the lines.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "words the vocabulary's memory plans for the commands that show them"
    )
)]

use std::num::NonZeroU64;

use nervix_models::{
    AwaitingMemory, DomainMemory, DomainMemoryLine, DomainName, MemoryAssessment, MemoryWarnings,
    NodeMemoryPlanText, NodeShortfall, PlanBasis, ServerShortfall,
};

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
    figure_with_details(figure, details)
}

/// A figure and, indented under it, what it is made of.
fn figure_with_details(figure: String, details: Vec<String>) -> Vec<String> {
    let mut lines = vec![figure];
    for detail in details {
        lines.push(format!("  {detail}"));
    }
    lines
}

/// What a domain's graph is planned to hold and, apart from it, what was counted and measured of it.
pub(in crate::application) struct DomainMemoryText<'memory> {
    pub(in crate::application) memory: &'memory DomainMemory,
}

impl DomainMemoryText<'_> {
    /// The plan of every graph node and what that comes to on each server. Then what was counted
    /// and measured for this answer: the live branches, what each graph node holds beside its plan,
    /// what each server holds, and all of them together. No line for a domain without either.
    pub(in crate::application) fn lines(&self) -> Vec<String> {
        let DomainMemory {
            plans,
            crowded,
            branches,
            servers,
        } = self.memory;
        if plans.is_empty() && servers.is_empty() {
            return Vec::new();
        }
        let mut lines = Vec::new();
        if !plans.is_empty() {
            lines.push("memory plan:".to_string());
            for plan in plans {
                lines.extend(
                    plan_lines(plan.text())
                        .iter()
                        .map(|line| format!("  {line}")),
                );
            }
            for parametrizer in crowded {
                lines.push(format!("  {parametrizer}"));
            }
            for (server, planned) in self.memory.planned_on_servers() {
                lines.push(format!("  server {server}: planned {planned}"));
            }
        }
        lines.push("memory now:".to_string());
        for branches in branches {
            lines.extend(Self::line_and_details(branches.text()));
        }
        for node in self.memory.graph_nodes() {
            lines.extend(Self::line_and_details(node.text()));
        }
        for (server, memory) in servers {
            let DomainMemoryLine { figure, details } = memory.text();
            lines.extend(Self::line_and_details(DomainMemoryLine {
                figure: format!("server {server}: {figure}"),
                details,
            }));
        }
        lines.push(format!("  {}", self.memory.total_text()));
        lines
    }

    /// One line of the section, with its details indented under it.
    fn line_and_details(line: DomainMemoryLine) -> Vec<String> {
        let DomainMemoryLine { figure, details } = line;
        figure_with_details(figure, details)
            .into_iter()
            .map(|line| format!("  {line}"))
            .collect()
    }
}

#[cfg(test)]
mod tests;
