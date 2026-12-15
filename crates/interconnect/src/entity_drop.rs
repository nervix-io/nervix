//! The typed node-to-node question that collects what each node discarded when it destroyed the
//! entities a change dropped.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The drop report question and answer the drain exchange carries, and their
//!   coordination identity. The collecting coordinator ends the question at its collection's
//!   operation ceiling.
//! - **Depends on.** Typed vocabulary identities and the relay message span.
//! - **Must not know.** How a node destroys an entity, what it counts, or how an answer presents
//!   the report.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::{
    CoordinationIdentity, DiscardedWork, DiscardedWorkKind, DomainName, ModelName,
};
use rkyv::{Archive, Deserialize, Serialize};

use crate::RelayMessageSpan;

/// The work discarded by one node. Relay messages carry their identity so the coordinator can
/// count the union of copies discarded by different nodes.
#[derive(Debug, Clone, Default, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct NodeDropReport {
    pub counts: Vec<DiscardedWork>,
    pub relay_messages: Vec<DroppedRelayMessages>,
}

impl NodeDropReport {
    pub fn is_well_formed(&self) -> bool {
        self.counts
            .iter()
            .all(|work| work.kind != DiscardedWorkKind::RelayMessages)
            && self.relay_messages.iter().all(|relay| {
                relay
                    .spans
                    .iter()
                    .all(|span| span.message_count().is_some())
            })
    }
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DroppedRelayMessages {
    pub relay: ModelName,
    pub spans: Vec<RelayMessageSpan>,
}

/// What a node discarded when it applied the runtime revision that dropped entities of a domain.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum DropReportAnswer {
    /// The node can no longer report everything the request covers, for example after restarting
    /// or replacing an already collected report with a newer drop.
    Unknown,
    /// Everything the node discarded, entity by entity and kind by kind; empty when it ran none of
    /// the dropped entities or they held nothing.
    Reported(NodeDropReport),
}

/// The report the coordinator of a change collects from a node once the change's runtime revision
/// is applied. The node holds the question until it applied the revision.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DropReportRequest {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    /// The first runtime revision that dropped the requested entities.
    pub revision: u64,
    /// Include installations up to this revision, if the coordinator has a terminal record.
    /// The installation may include the drop in a newer runtime revision.
    pub through_revision: Option<u64>,
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod wire_properties;
