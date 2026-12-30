//! Encodes what a cluster status says of the node that answered it and the cluster schedule.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The FlatBuffers boundary and the JSON projection of the graphs that node loaded
//!   and the scheduled stateful units that currently have fewer replicas than the cluster asks for.
//! - **Depends on.** The cluster status vocabulary and session codec bounds.
//! - **Must not know.** How a node loads its graphs, how the scheduler places units, or the text
//!   its status renders.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns cluster status wire encoding")
)]

use error_stack::Report;
use flatbuffers::WIPOffset;
use meticulous::ResultExt as _;
use nervix_models::{ClusterStatus, NodeGraphs, RefusedGraphs, UnderReplicatedUnit};

use crate::{
    codec::{Decoder, Encoder, WireDecodeError, WireEncodeError},
    common::{decode_node_ref, encode_node_ref},
    execution_unit::{decode_placement_unit, encode_placement_unit},
    wire,
};

/// The lossless JSON projection every client offers beside the typed result.
pub fn cluster_status_json(status: &ClusterStatus) -> String {
    serde_json::to_string(status).assured("cluster status fields serialize as JSON values")
}

pub(crate) fn encode<'fbb>(
    status: &ClusterStatus,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::ClusterStatus<'fbb>>, Report<WireEncodeError>> {
    let node = encoder.text("ClusterStatus.node", status.node.as_str())?;
    let graphs = encode_graphs(&status.graphs, encoder)?;
    let under_replicated_units = encoder.table_vector(
        "ClusterStatus.under_replicated_units",
        &status.under_replicated_units,
        encode_under_replicated_unit,
    )?;
    Ok(wire::ClusterStatus::create(
        encoder.fbb(),
        &wire::ClusterStatusArgs {
            node: Some(node),
            graphs: Some(graphs),
            under_replicated_units: Some(under_replicated_units),
        },
    ))
}

fn encode_under_replicated_unit<'fbb>(
    entry: &UnderReplicatedUnit,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::UnderReplicatedUnit<'fbb>>, Report<WireEncodeError>> {
    if entry.replicas >= entry.requested_replicas {
        return Err(Report::new(WireEncodeError::InvalidValue {
            field: "UnderReplicatedUnit.replicas",
            kind: "replica count strictly below requested_replicas",
        }));
    }
    let domain = encoder.text("UnderReplicatedUnit.domain", entry.domain.as_str())?;
    let node = encode_node_ref(encoder, &entry.node)?;
    let unit = encode_placement_unit(encoder, entry.unit);
    Ok(wire::UnderReplicatedUnit::create(
        encoder.fbb(),
        &wire::UnderReplicatedUnitArgs {
            domain: Some(domain),
            node: Some(node),
            unit_type: unit.discriminant,
            unit: Some(unit.value),
            replicas: entry.replicas,
            requested_replicas: entry.requested_replicas,
        },
    ))
}

fn encode_graphs<'fbb>(
    graphs: &NodeGraphs,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::NodeGraphs<'fbb>>, Report<WireEncodeError>> {
    let refused = match &graphs.refused {
        Some(refused) => Some(encode_refused(refused, encoder)?),
        None => None,
    };
    Ok(wire::NodeGraphs::create(
        encoder.fbb(),
        &wire::NodeGraphsArgs {
            loaded_revision: graphs.loaded_revision,
            refused,
        },
    ))
}

fn encode_refused<'fbb>(
    refused: &RefusedGraphs,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::RefusedGraphs<'fbb>>, Report<WireEncodeError>> {
    let domain = encoder.text("RefusedGraphs.domain", refused.domain.as_str())?;
    let reason = encoder.text("RefusedGraphs.reason", &refused.reason)?;
    Ok(wire::RefusedGraphs::create(
        encoder.fbb(),
        &wire::RefusedGraphsArgs {
            revision: Some(refused.revision),
            domain: Some(domain),
            reason: Some(reason),
        },
    ))
}

pub(crate) fn decode(
    decoder: Decoder<'_>,
    status: wire::ClusterStatus<'_>,
) -> Result<ClusterStatus, Report<WireDecodeError>> {
    let node = decoder.name("ClusterStatus.node", status.node())?;
    let graphs = status.graphs();
    let refused = match graphs.refused() {
        Some(refused) => Some(decode_refused(decoder, refused)?),
        None => None,
    };
    let under_replicated_units = decoder.table_vector(
        "ClusterStatus.under_replicated_units",
        status.under_replicated_units(),
        |entry| decode_under_replicated_unit(decoder, entry),
    )?;
    if under_replicated_units.windows(2).any(|pair| {
        (&pair[0].domain, &pair[0].node, pair[0].unit)
            >= (&pair[1].domain, &pair[1].node, pair[1].unit)
    }) {
        return Err(Report::new(WireDecodeError::NonCanonicalSet {
            field: "ClusterStatus.under_replicated_units",
        }));
    }
    Ok(ClusterStatus {
        node,
        graphs: NodeGraphs {
            loaded_revision: graphs.loaded_revision(),
            refused,
        },
        under_replicated_units,
    })
}

fn decode_under_replicated_unit(
    decoder: Decoder<'_>,
    entry: wire::UnderReplicatedUnit<'_>,
) -> Result<UnderReplicatedUnit, Report<WireDecodeError>> {
    let replicas = entry.replicas();
    let requested_replicas = entry.requested_replicas();
    if replicas >= requested_replicas {
        return Err(Report::new(WireDecodeError::InvalidValue {
            field: "UnderReplicatedUnit.replicas",
            kind: "replica count strictly below requested_replicas",
        }));
    }
    let domain = decoder.name("UnderReplicatedUnit.domain", entry.domain())?;
    let node = decode_node_ref(decoder, entry.node())?;
    let unit = decode_placement_unit(
        decoder,
        entry.unit_type(),
        entry.unit_as_partition_unit(),
        entry.unit_as_instance_unit(),
        "UnderReplicatedUnit.unit",
    )?;
    Ok(UnderReplicatedUnit {
        domain,
        node,
        unit,
        replicas,
        requested_replicas,
    })
}

fn decode_refused(
    decoder: Decoder<'_>,
    refused: wire::RefusedGraphs<'_>,
) -> Result<RefusedGraphs, Report<WireDecodeError>> {
    Ok(RefusedGraphs {
        revision: decoder.required("RefusedGraphs.revision", refused.revision())?,
        domain: decoder.name("RefusedGraphs.domain", refused.domain())?,
        reason: decoder.text("RefusedGraphs.reason", refused.reason())?,
    })
}

#[cfg(test)]
pub(crate) mod tests;
