//! Encodes what a cluster status says of the node that answered it.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The FlatBuffers boundary and the JSON projection of the graphs that node loaded.
//! - **Depends on.** The cluster status vocabulary and session codec bounds.
//! - **Must not know.** How a node loads its graphs, or the text its status renders.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns cluster status wire encoding")
)]

use error_stack::Report;
use flatbuffers::WIPOffset;
use meticulous::ResultExt as _;
use nervix_models::{ClusterStatus, NodeGraphs, RefusedGraphs};

use crate::{
    codec::{Decoder, Encoder, WireDecodeError, WireEncodeError},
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
    Ok(wire::ClusterStatus::create(
        encoder.fbb(),
        &wire::ClusterStatusArgs {
            node: Some(node),
            graphs: Some(graphs),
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
    Ok(ClusterStatus {
        node,
        graphs: NodeGraphs {
            loaded_revision: graphs.loaded_revision(),
            refused,
        },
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
