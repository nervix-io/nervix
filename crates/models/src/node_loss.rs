//! The recorded verdict that one run of a node is lost.
//!
//! Layer: vocabulary.
//! - **Owns.** The run a verdict is about, when the leader recorded it and the leader term that
//!   recorded it.
//! - **Depends on.** Node incarnations, timestamps and serialization primitives.
//! - **Must not know.** How a run is judged, consensus, transport or placement policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Serialize, Serializer};

use crate::{ClusterNodeIncarnation, Timestamp};

/// The cluster's verdict that a node's recorded run is lost: the leader's own probes of it failed
/// for the whole node-unavailability interval.
///
/// The verdict belongs to that run and no other. The leader withdraws it when the run answers
/// again, and it ends when a newer run of the node commits its record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct NodeLoss {
    /// The lost run, which the node's committed record names.
    pub incarnation: ClusterNodeIncarnation,
    /// When the leader recorded the verdict, as its clock read. It is text in a rendering, as
    /// [`Timestamp::to_rfc3339`] writes it.
    #[serde(serialize_with = "rfc3339")]
    pub since: Timestamp,
    /// The term of the leader that recorded the verdict.
    pub term: u64,
}

fn rfc3339<S>(timestamp: &Timestamp, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    serializer.serialize_str(&timestamp.to_rfc3339())
}
