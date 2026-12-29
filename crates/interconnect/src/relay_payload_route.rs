//! What a relay payload says about its records: whose branch they belong to, and what its receiver
//! does with them.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The wire form of a payload's branch and of its route, and how a slice of a payload
//!   keeps both.
//! - **Depends on.** Relay message positions, shared names and the node-to-node wire codec.
//! - **Must not know.** How the runtime finds a branch, a reader or a session subscription.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the branch and the route of relay payloads on the node-to-node wire"
    )
)]

use nervix_models::{
    AckMode, InheritedPartitionOrigin, NodeRef, RemoteBranchKey, RemoteRuntimeField,
};
use rkyv::{Archive, Deserialize, Serialize};

use crate::RelayMessagePosition;

/// The branch whose records a payload of a parametrized relay carries, and the lifetime of that
/// branch they belong to.
///
/// A key that is removed and created again names two branches one after the other. A payload that
/// is still on its way when that happens belongs to the earlier one, and only the lifetime tells
/// them apart. A sender whose node knows no branch of the key any more names none.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct RelayPayloadBranch {
    fields: Box<[RemoteRuntimeField]>,
    origin: Option<InheritedPartitionOrigin>,
    incarnation: Option<u64>,
}

impl RelayPayloadBranch {
    /// The branch `key` names in its lifetime `incarnation`, or `None` for the key of records that
    /// belong to no branch.
    pub fn new(key: RemoteBranchKey, incarnation: Option<u64>) -> Option<Self> {
        let (fields, origin) = key.into_parts()?;
        Some(Self {
            fields,
            origin,
            incarnation,
        })
    }

    pub fn incarnation(&self) -> Option<u64> {
        self.incarnation
    }

    pub fn into_key(self) -> RemoteBranchKey {
        RemoteBranchKey::parametrized(self.fields, self.origin)
    }
}

/// The coarse delivery kind of a [`RelayPayloadRoute`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayPayloadKind {
    Routed,
    SubscriptionFanout,
    Ingress,
}

/// What the receiver of a relay payload does with it.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum RelayPayloadRoute {
    /// The receiver owns the relay unit, as the sender's route names it, and takes the batch into
    /// the relay.
    ///
    /// Every node installs a route change on its own, so the receiver can still be on the route the
    /// change replaced. `installed_by` is the newest committed runtime revision known to install
    /// the sender's route: the one that made it, or a later one that keeps it. By it a receiver that
    /// does not own the unit tells which of the two is behind. It is absent for a route no committed
    /// revision installed.
    Ingress {
        #[rkyv(with = rkyv::with::AsBox)]
        installed_by: Option<u64>,
    },
    /// The receiver runs readers of the relay unit, which take a batch its owner admitted.
    Routed(Box<RoutedRelayBatch>),
    /// The receiver runs no reader of the relay unit, only session subscriptions to the relay.
    SubscriptionFanout(SessionHandOver),
}

impl RelayPayloadRoute {
    pub fn kind(&self) -> RelayPayloadKind {
        match self {
            Self::Ingress { .. } => RelayPayloadKind::Ingress,
            Self::Routed(_) => RelayPayloadKind::Routed,
            Self::SubscriptionFanout(_) => RelayPayloadKind::SubscriptionFanout,
        }
    }

    /// The route of the part that starts `rows` records into this payload. A part keeps the
    /// positions its records have in the whole batch. `None` when a position leaves its range.
    pub fn at_offset(&self, rows: u64) -> Option<Self> {
        match self {
            Self::Ingress { installed_by } => Some(Self::Ingress {
                installed_by: *installed_by,
            }),
            Self::Routed(routed) => Some(Self::Routed(Box::new(RoutedRelayBatch {
                first: routed.first.offset(rows)?,
                readers: routed.readers.clone(),
                sessions: routed.sessions,
            }))),
            Self::SubscriptionFanout(hand_over) => Some(Self::SubscriptionFanout(*hand_over)),
        }
    }
}

/// A batch on its way from its relay unit's owner to the readers another node runs.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct RoutedRelayBatch {
    /// The position of the first record in the relay that admitted the batch.
    pub first: RelayMessagePosition,
    /// The graph nodes this delivery is for, each named once. The batch may already have reached
    /// another reader on the same node, so a reader takes it only when it is named.
    pub readers: Vec<RoutedReader>,
    pub sessions: RoutedSessions,
}

/// A graph node that a routed batch is for.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct RoutedReader {
    pub node: NodeRef,
    /// Whether the batch's records wait for this reader. A receiver that no longer runs an attached
    /// reader cannot complete them, and one that no longer runs a detached reader can.
    pub mode: AckMode,
}

/// Whether the session subscriptions on the receiving node read a routed batch as well.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum RoutedSessions {
    /// They read it along with the named readers. No other delivery brings it to them.
    ReadAlong,
    /// The batch reached them already, or reaches them on another way.
    Served,
}

/// How a batch enters the session subscriptions of a node that runs no reader of its relay unit.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum SessionHandOver {
    /// The delivery is answered once every subscription has taken the batch, so a `BLOCKING` one
    /// that does not read holds back the senders of the batch's branch.
    Awaited,
    /// The branch has ended or is ending, and nothing waits for its sessions any more. The delivery
    /// is answered at once, and a subscription without room learns how many rows it did not get.
    Offered,
}

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{ModelKind, ModelName};

    use super::*;

    #[test]
    fn a_slice_keeps_its_readers_and_the_positions_of_the_whole_batch() {
        let reader = RoutedReader {
            node: NodeRef::new(
                ModelKind::Emitter,
                ModelName::parse("orders_out").assured("a literal node name"),
            ),
            mode: AckMode::Attached,
        };
        let routed = |index| {
            RelayPayloadRoute::Routed(Box::new(RoutedRelayBatch {
                first: RelayMessagePosition::new([7; 16], index),
                readers: vec![reader.clone()],
                sessions: RoutedSessions::ReadAlong,
            }))
        };
        assert_eq!(routed(3).at_offset(4), Some(routed(7)));
        assert_eq!(routed(u64::MAX).at_offset(1), None);
        for route in [
            RelayPayloadRoute::Ingress { installed_by: None },
            RelayPayloadRoute::Ingress {
                installed_by: Some(7),
            },
            RelayPayloadRoute::SubscriptionFanout(SessionHandOver::Awaited),
            RelayPayloadRoute::SubscriptionFanout(SessionHandOver::Offered),
        ] {
            assert_eq!(route.at_offset(4), Some(route));
        }
    }

    #[test]
    fn only_a_parametrized_key_names_a_branch() {
        assert_eq!(
            RelayPayloadBranch::new(RemoteBranchKey::Unparametrized, Some(1)),
            None
        );
        let key = RemoteBranchKey::parametrized(Box::new([]), None);
        for incarnation in [Some(9), None] {
            let branch = RelayPayloadBranch::new(key.clone(), incarnation)
                .assured("the key is parametrized");
            assert_eq!(branch.incarnation(), incarnation);
            assert_eq!(branch.into_key(), key);
        }
    }
}
