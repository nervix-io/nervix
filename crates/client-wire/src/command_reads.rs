//! What a command that inspects something read, beside its text.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Which typed reads one command outcome carries, and their place in its table.
//! - **Depends on.** The codec of each read, which the read's own module owns.
//! - **Must not know.** How a node answers a read, or the text an answer renders it as.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the command read wire encoding")
)]

use bytes::Bytes;
use error_stack::Report;
use flatbuffers::WIPOffset;
use nervix_models::{
    ClusterStatus, DomainMemory, EntityLabelsInspection, NodeInspection, ResourceDescription,
    TransactionInspection, UserInspection,
};

use crate::{
    CommandOutcome, SessionLimits, StateInspection, cluster_status,
    codec::{Decoder, Encoder, WireDecodeError, WireEncodeError},
    domain_memory::{decode_domain_memory, encode_domain_memory},
    entity_labels::{decode_entity_labels, encode_entity_labels},
    node_inspection,
    resource::{decode_resource_description, encode_resource_description},
    transaction::{decode_inspection, encode_inspection},
    user_inspection::{decode_user_inspection, encode_user_inspection},
    wire,
};

/// The reads of one outcome, in its buffer.
pub(crate) struct EncodedCommandReads<'fbb> {
    pub(crate) inspection: Option<WIPOffset<wire::TransactionInspected<'fbb>>>,
    pub(crate) entity_labels: Option<WIPOffset<wire::EntityLabelsInspection<'fbb>>>,
    pub(crate) node_inspection: Option<WIPOffset<wire::NodeInspection<'fbb>>>,
    pub(crate) domain_memory: Option<WIPOffset<wire::DomainMemory<'fbb>>>,
    pub(crate) state: Option<WIPOffset<wire::StateInspection<'fbb>>>,
    pub(crate) resource: Option<WIPOffset<wire::ResourceDescription<'fbb>>>,
    pub(crate) cluster_status: Option<WIPOffset<wire::ClusterStatus<'fbb>>>,
    pub(crate) user_inspection: Option<WIPOffset<wire::UserInspection<'fbb>>>,
}

/// Encodes the reads `outcome` carries.
pub(crate) fn encode_command_reads<'fbb>(
    encoder: &mut Encoder<'fbb>,
    outcome: &CommandOutcome,
) -> Result<EncodedCommandReads<'fbb>, Report<WireEncodeError>> {
    let inspection = match &outcome.inspection {
        Some(inspection) => Some(encode_inspection(encoder, inspection)?),
        None => None,
    };
    let entity_labels = match &outcome.entity_labels {
        Some(labels) => Some(encode_entity_labels(labels, encoder)?),
        None => None,
    };
    let node_inspection = match &outcome.node_inspection {
        Some(inspection) => Some(node_inspection::encode(inspection, encoder)?),
        None => None,
    };
    let domain_memory = match &outcome.domain_memory {
        Some(memory) => Some(encode_domain_memory(encoder, memory)?),
        None => None,
    };
    let state = match &outcome.state {
        Some(state) => Some(state.encode(encoder)?),
        None => None,
    };
    let resource = match &outcome.resource {
        Some(description) => Some(encode_resource_description(encoder, description)?),
        None => None,
    };
    let cluster_status = match &outcome.cluster_status {
        Some(status) => Some(cluster_status::encode(status, encoder)?),
        None => None,
    };
    let user_inspection = match &outcome.user_inspection {
        Some(inspection) => Some(encode_user_inspection(inspection, encoder)?),
        None => None,
    };
    Ok(EncodedCommandReads {
        inspection,
        entity_labels,
        node_inspection,
        domain_memory,
        state,
        resource,
        cluster_status,
        user_inspection,
    })
}

/// The reads of one outcome, as its table carries them.
pub(crate) struct DecodedCommandReads {
    pub(crate) inspection: Option<Box<TransactionInspection>>,
    pub(crate) entity_labels: Option<Box<EntityLabelsInspection>>,
    pub(crate) node_inspection: Option<Box<NodeInspection>>,
    pub(crate) domain_memory: Option<Box<DomainMemory>>,
    pub(crate) state: Option<Box<StateInspection>>,
    pub(crate) resource: Option<Box<ResourceDescription>>,
    pub(crate) cluster_status: Option<Box<ClusterStatus>>,
    pub(crate) user_inspection: Option<Box<UserInspection>>,
}

/// Decodes the reads `outcome` carries. The rows of a state read keep borrowing `backing`.
pub(crate) fn decode_command_reads(
    decoder: Decoder<'_>,
    outcome: wire::CommandOutcome<'_>,
    backing: &Bytes,
    limits: &SessionLimits,
) -> Result<DecodedCommandReads, Report<WireDecodeError>> {
    let inspection = match outcome.inspection() {
        Some(inspected) => Some(Box::new(decode_inspection(decoder, inspected)?)),
        None => None,
    };
    let entity_labels = match outcome.entity_labels() {
        Some(labels) => Some(Box::new(decode_entity_labels(decoder, labels)?)),
        None => None,
    };
    let node_inspection = match outcome.node_inspection() {
        Some(inspection) => Some(Box::new(node_inspection::decode(decoder, inspection)?)),
        None => None,
    };
    let domain_memory = match outcome.domain_memory() {
        Some(memory) => Some(Box::new(decode_domain_memory(decoder, memory)?)),
        None => None,
    };
    let state = match outcome.state() {
        Some(state) => Some(Box::new(StateInspection::decode(
            decoder, state, backing, limits,
        )?)),
        None => None,
    };
    let resource = match outcome.resource() {
        Some(description) => Some(Box::new(decode_resource_description(decoder, description)?)),
        None => None,
    };
    let cluster_status = match outcome.cluster_status() {
        Some(status) => Some(Box::new(cluster_status::decode(decoder, status)?)),
        None => None,
    };
    let user_inspection = match outcome.user_inspection() {
        Some(inspection) => Some(Box::new(decode_user_inspection(decoder, inspection)?)),
        None => None,
    };
    Ok(DecodedCommandReads {
        inspection,
        entity_labels,
        node_inspection,
        domain_memory,
        state,
        resource,
        cluster_status,
        user_inspection,
    })
}
