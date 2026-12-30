use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{ClusterNodeIdentity, Timestamp};

/// An acknowledgement or relay admission that one node process registered and waits to have
/// resolved by the node it sent the registration to.
///
/// Every process numbers its registrations from one, so the number alone repeats across the runs
/// of a node. The registration therefore also names the run that registered it, and every
/// resolution carries its registration back: a resolution addressed to an earlier run of a node
/// never resolves the entry a later run holds under the same number.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct RemoteAckRegistration {
    pub ack_id: u64,
    /// The run of the node that registered `ack_id`, which every resolution is sent back to.
    pub registrar: ClusterNodeIdentity,
}

impl RemoteAckRegistration {
    /// The resolution of this registration with `outcome`, addressed to the run that registered it.
    pub fn resolution(&self, outcome: RemoteAckOutcome) -> RemoteAckResolution {
        RemoteAckResolution {
            registration: self.clone(),
            outcome,
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RemoteAckResolution {
    /// The registration this resolves, which names the run it is addressed to.
    pub registration: RemoteAckRegistration,
    pub outcome: RemoteAckOutcome,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum RemoteAckOutcome {
    Alive,
    /// Nonterminal progress of one remote ACK root. Its sequence fences a delayed status update
    /// from changing the upstream root after a newer park or resume was observed.
    Progress {
        sequence: u64,
        parked: bool,
    },
    /// Periodic keepalive for every still-pending row of the delivery whose route
    /// `registration.ack_id` names. One frame per `REMOTE_ACK_ALIVE_INTERVAL` keeps the whole
    /// delivery alive instead of sending one frame per waiting row.
    DeliveryAlive,
    Ack,
    NoAck(String),
    /// The delivery's domain generation stopped or was removed on the receiver before this
    /// forwarded record resolved, so domain teardown cut it rather than an in-flight failure.
    Stopped,
}

impl RemoteAckOutcome {
    pub fn is_progress(&self) -> bool {
        matches!(
            self,
            Self::Alive | Self::Progress { .. } | Self::DeliveryAlive
        )
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RemoteRuntimeRecordMetadata {
    pub ingested_at_low_watermark: Timestamp,
    pub ingested_at_high_watermark: Timestamp,
}

#[derive(
    Debug, Clone, PartialEq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RemoteRuntimeField {
    pub name: String,
    pub value: RemoteRuntimeValue,
}

#[derive(
    Debug, Clone, PartialEq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum RemoteRuntimeValue {
    U8(u8),
    I8(i8),
    U16(u16),
    I16(i16),
    U32(u32),
    I32(i32),
    U64(u64),
    I64(i64),
    Bool(bool),
    String(String),
    Datetime(String),
    F32(f32),
    F64(f64),
    Array(Vec<RemoteRuntimeElementValue>),
    Vec(Vec<RemoteRuntimeElementValue>),
    /// A `DURATION`, as its signed count of nanoseconds. It follows every earlier variant, so a
    /// stored or peer archive of one of those keeps its meaning.
    Duration(i64),
    /// A `DECIMAL`, as its digits and unscaled bytes. It follows every earlier variant, so a stored
    /// or peer archive of one of those keeps its meaning, and it is boxed, so no value of an earlier
    /// variant grows.
    Decimal(Box<RemoteDecimal>),
}

/// A `DECIMAL` value as a peer or a stored archive carries it: its digits and the little-endian two's
/// complement bytes of its unscaled value, sign-extended to 32 bytes. Reading it back checks the
/// digits against their bounds and the value against its digits.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct RemoteDecimal {
    pub precision: u8,
    pub scale: u8,
    pub unscaled: [u8; 32],
}

impl RemoteDecimal {
    /// The carried form of `value`.
    pub fn of(value: crate::DecimalValue) -> Self {
        let digits = value.digits();
        Self {
            precision: digits.precision(),
            scale: digits.scale(),
            unscaled: value.unscaled().to_le_bytes(),
        }
    }

    /// The value this carried form holds, or why it holds none: digits outside their bounds, or
    /// an unscaled value that does not fit them.
    pub fn value(&self) -> Result<crate::DecimalValue, RemoteDecimalRefusal> {
        let digits = crate::DecimalDigits::new(u64::from(self.precision), u64::from(self.scale))
            .map_err(RemoteDecimalRefusal::Digits)?;
        crate::DecimalValue::new(crate::i256::from_le_bytes(self.unscaled), digits)
            .map_err(RemoteDecimalRefusal::Value)
    }
}

/// Why a carried `DECIMAL` holds no value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "reading a carried decimal is a pure check that refuses it without echoing it"
    )
)]
pub enum RemoteDecimalRefusal {
    #[error("its digits are out of bounds: {0}")]
    Digits(#[source] crate::DecimalDigitsRefusal),
    #[error("its value does not fit its digits: {0}")]
    Value(#[source] crate::DecimalValueRefusal),
}

#[derive(
    Debug, Clone, PartialEq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
#[rkyv(serialize_bounds(
    __S: rkyv::ser::Writer + rkyv::ser::Allocator,
    __S::Error: rkyv::rancor::Source,
))]
#[rkyv(deserialize_bounds(__D::Error: rkyv::rancor::Source))]
#[rkyv(bytecheck(bounds(__C: rkyv::validation::ArchiveContext)))]
pub enum RemoteRuntimeElementValue {
    U8(u8),
    I8(i8),
    U16(u16),
    I16(i16),
    U32(u32),
    I32(i32),
    U64(u64),
    I64(i64),
    Bool(bool),
    String(String),
    Datetime(String),
    F32(f32),
    F64(f64),
    Array(#[rkyv(omit_bounds)] Vec<RemoteRuntimeElementValue>),
    Vec(#[rkyv(omit_bounds)] Vec<RemoteRuntimeElementValue>),
    /// A `DURATION`, as its signed count of nanoseconds. It follows every earlier variant, so a
    /// stored or peer archive of one of those keeps its meaning.
    Duration(i64),
    /// A `DECIMAL`, as its digits and unscaled bytes. It follows every earlier variant, so a stored
    /// or peer archive of one of those keeps its meaning, and it is boxed, so no value of an earlier
    /// variant grows.
    Decimal(Box<RemoteDecimal>),
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A text and a list were the widest payloads of these enums before a `DECIMAL` joined them, in
    /// memory and archived, so an enum of the widest two has the size they had.
    #[test]
    fn a_decimal_makes_no_carried_value_larger() {
        let in_memory = size_of::<Result<String, Vec<RemoteRuntimeElementValue>>>();
        assert_eq!(size_of::<RemoteRuntimeValue>(), in_memory);
        assert_eq!(size_of::<RemoteRuntimeElementValue>(), in_memory);
        let archived = size_of::<rkyv::Archived<Result<i64, String>>>();
        assert_eq!(size_of::<ArchivedRemoteRuntimeValue>(), archived);
        assert_eq!(size_of::<ArchivedRemoteRuntimeElementValue>(), archived);
    }
}
