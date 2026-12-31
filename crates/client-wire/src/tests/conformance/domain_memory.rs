//! The corpus report's lines for the memory of a described domain.
//!
//! Layer: test harness.
//! - **Owns.** The spelling every implementation prints the report on a domain's memory in.
//! - **Depends on.** The decoded report and the corpus' spelling of text, crowded parametrizers and
//!   a server's memory reading.
//! - **Must not know.** The text a command's outcome renders the report as.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "spells the corpus' domain memory report")
)]

use nervix_models::{
    BufferMeasurement, DomainHoldings, DomainMemory, GraphNodeHoldings, LiveBranchCount,
    LiveBranches, NodeMemoryPlan, PhysicalMemoryId, ServerDomainMemory, Uncounted,
};

use super::{crowded_parametrizer, render_node_memory, schema_name, text};
use crate::wire;

/// Prints the plans, the crowded parametrizers, the branches and every server in the order the
/// frame lists them.
pub(super) fn render_domain_memory(memory: &DomainMemory, lines: &mut Vec<String>) {
    lines.push(format!(
        "DOMAIN_MEMORY plans={} crowded={} branches={} servers={}",
        memory.plans.len(),
        memory.crowded.len(),
        memory.branches.len(),
        memory.servers.len()
    ));
    for plan in &memory.plans {
        lines.push(memory_plan(plan));
    }
    for crowded in &memory.crowded {
        lines.push(crowded_parametrizer(crowded));
    }
    for branches in &memory.branches {
        render_live_branches(branches, lines);
    }
    for (server, on_server) in &memory.servers {
        match on_server {
            ServerDomainMemory::Reported { node, holdings } => {
                lines.push(format!("DOMAIN_ON_SERVER server={server}"));
                render_node_memory(node, lines);
                render_holdings(holdings, lines);
            }
            ServerDomainMemory::Unavailable { reason, replicas } => {
                let replicas = replicas
                    .iter()
                    .map(|node| format!("{:?}/{}", node.kind, node.identifier))
                    .collect::<Vec<_>>()
                    .join(",");
                lines.push(format!(
                    "DOMAIN_ON_SERVER server={server} unavailable={} replicas=[{replicas}]",
                    text(reason)
                ));
            }
        }
    }
}

/// What the graph node asks for, and in how many parts its plan comes.
fn memory_plan(plan: &NodeMemoryPlan) -> String {
    let request = match plan.request() {
        Some(request) => request.bytes().to_string(),
        None => "none".to_string(),
    };
    let copies = plan
        .copies()
        .parametrizers
        .iter()
        .map(|parametrizer| parametrizer.as_str())
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "MEMORY_PLAN entity={:?}/{} request={request} copies_for_branches_of=[{copies}] \
         outside_branches={} holdings={}",
        plan.node().kind,
        plan.node().identifier,
        plan.copies().outside_branches,
        plan.holdings().len()
    )
}

fn render_live_branches(branches: &LiveBranches, lines: &mut Vec<String>) {
    let head = format!(
        "LIVE_BRANCHES parametrizer={} max_branches={}",
        branches.parametrizer, branches.max_branches
    );
    let (counted, uncounted) = match &branches.count {
        LiveBranchCount::Stopped => {
            lines.push(format!("{head} stopped"));
            return;
        }
        LiveBranchCount::Running { counted, uncounted } => (counted, uncounted),
    };
    lines.push(format!("{head} counted={counted}"));
    for partitions in uncounted {
        let because = match &partitions.because {
            Uncounted::WithoutServer => "without_server".to_string(),
            Uncounted::Unanswered { server, reason } => {
                format!("unanswered server={server} reason={}", text(reason))
            }
            Uncounted::NotInstalled { server } => format!("not_installed server={server}"),
        };
        lines.push(format!(
            "UNCOUNTED_PARTITIONS partitions={} {because}",
            partitions.partitions
        ));
    }
}

fn render_holdings(holdings: &DomainHoldings, lines: &mut Vec<String>) {
    for held in &holdings.memories {
        lines.push(format!(
            "DOMAIN_HOLDS memory={} known={} at_least={}",
            physical_memory(held.memory),
            held.measured.known_bytes(),
            held.measured.is_partial()
        ));
    }
    for held in &holdings.nodes {
        render_graph_node(held, lines);
    }
}

fn render_graph_node(held: &GraphNodeHoldings, lines: &mut Vec<String>) {
    lines.push(format!(
        "GRAPH_NODE_HOLDS entity={:?}/{} memory={} own={} shared={}",
        held.node.kind,
        held.node.identifier,
        physical_memory(held.memory),
        held.holdings.own_bytes,
        held.holdings.shared_bytes
    ));
    for limited in &held.holdings.limited {
        lines.push(format!(
            "LIMITED_USE resource={} limit={} copies={} used={} fullest={}",
            schema_name(wire::LimitedResource::from(limited.resource).variant_name()),
            limited.limit_bytes,
            limited.copies,
            limited.used_bytes,
            limited.fullest_bytes
        ));
    }
    for buffer in &held.holdings.buffers {
        let measurement = match buffer.measurement {
            BufferMeasurement::Measured { bytes } => format!("Measured bytes={bytes}"),
            BufferMeasurement::Unknown => "Unknown".to_owned(),
            BufferMeasurement::IncludedInNode => "IncludedInNode".to_owned(),
            BufferMeasurement::SharedListener => "SharedListener".to_owned(),
            BufferMeasurement::NoData => "NoData".to_owned(),
        };
        let owner = schema_name(wire::BufferOwner::from(buffer.owners.kind()).variant_name());
        let count = match buffer.owners.count() {
            Some(count) => count.to_string(),
            None => "none".to_owned(),
        };
        let client = match buffer.owners.client() {
            Some(client) => text(client.as_str()),
            None => "none".to_owned(),
        };
        lines.push(format!(
            "CONNECTOR_BUFFER connector={} entity={} buffer={} accounting={measurement} bound={} \
             owner={owner} count={count} client={client}",
            text(&buffer.connector),
            text(&buffer.entity),
            text(&buffer.buffer),
            text(&buffer.bound),
        ));
        for limit in &buffer.limits {
            lines.push(format!(
                "BUFFER_LIMIT amount={} unit={} scope={}",
                limit.amount,
                schema_name(wire::BufferLimitUnit::from(limit.unit).variant_name()),
                schema_name(wire::BufferLimitScope::from(limit.scope).variant_name()),
            ));
        }
    }
}

fn physical_memory(memory: PhysicalMemoryId) -> String {
    match memory {
        PhysicalMemoryId::HostRam => "server_ram".to_string(),
        PhysicalMemoryId::Gpu(gpu) => format!("gpu:{gpu}"),
        PhysicalMemoryId::GpuInstance { gpu, instance } => {
            format!("gpu_instance:{gpu}:{instance}")
        }
    }
}
