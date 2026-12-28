//! The memory a GPU's work uses, and the permanent identifiers that name a GPU and a partition.
//!
//! Layer: vocabulary.
//! - **Owns.** The identifiers NVIDIA's driver gives a GPU and a hardware partition of one, whose
//!   memory a GPU works in, and the bound on how many partitions one GPU lists.
//! - **Depends on.** Serialization primitives and the node record's detected values.
//! - **Must not know.** How a GPU is detected, which provider runs on it, or how much of its memory
//!   is free.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{
    fmt,
    num::{NonZeroU64, NonZeroU128},
};

use rkyv::{
    Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize,
    rancor::{Fallible, Source},
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use crate::{Detected, PropertyValueError};

/// The most hardware partitions one GPU lists.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "NVIDIA's Multi-Instance GPU divides one GPU into at most seven GPU instances of \
                  at most seven compute instances in all; twice that keeps a record's properties \
                  under 100 KB of the 1 MiB largest-command floor"
    )
)]
pub const MAX_GPU_PARTITIONS: usize = 14;

/// What the driver writes before the UUID of a GPU.
const GPU_UUID_PREFIX: &str = "GPU-";

/// What the driver writes before the UUID of a hardware partition.
const GPU_PARTITION_UUID_PREFIX: &str = "MIG-";

/// Why text is not the identifier of a GPU, or of a partition of one.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "identifier construction returns a pure syntax refusal"
    )
)]
pub enum GpuIdentifierError {
    #[error("'{text}' is not '{prefix}' followed by a UUID of five hexadecimal groups")]
    Malformed { text: String, prefix: &'static str },
    #[error("'{text}' holds the nil UUID, which identifies nothing")]
    Nil { text: String },
}

/// Reads `prefix` followed by a hyphenated UUID other than the nil one.
fn read_identifier(text: &str, prefix: &'static str) -> Result<NonZeroU128, GpuIdentifierError> {
    let malformed = || GpuIdentifierError::Malformed {
        text: text.to_string(),
        prefix,
    };
    let hyphenated = text.strip_prefix(prefix).ok_or_else(malformed)?;
    if hyphenated.len() != uuid::fmt::Hyphenated::LENGTH {
        return Err(malformed());
    }
    let uuid = Uuid::try_parse(hyphenated).map_err(|_| malformed())?;
    NonZeroU128::new(uuid.as_u128()).ok_or_else(|| GpuIdentifierError::Nil {
        text: text.to_string(),
    })
}

/// The identifier NVIDIA's driver gives one GPU, written `GPU-` and a UUID.
///
/// It belongs to the card. It stays the same across processes, containers and restarts, whatever
/// order the driver lists its devices in, and every interface of the driver names the card by the
/// same 16 bytes. A device index does none of that.
///
/// Decoding is construction: no form holds the nil UUID, which would make every card that reports
/// it one card.
#[derive(
    Clone,
    Copy,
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
#[serde(try_from = "String", into = "String")]
pub struct GpuUuid(NonZeroU128);

impl GpuUuid {
    /// Reads the form NVML writes, such as `GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77`.
    pub fn parse(text: &str) -> Result<Self, GpuIdentifierError> {
        read_identifier(text, GPU_UUID_PREFIX).map(Self)
    }

    /// The identifier whose UUID is `bytes`, as an interface that reports raw bytes gives it, or
    /// nothing for the nil UUID.
    pub fn from_bytes(bytes: [u8; 16]) -> Option<Self> {
        NonZeroU128::new(u128::from_be_bytes(bytes)).map(Self)
    }

    /// The UUID's 16 bytes, in the order its text spells them.
    pub const fn as_bytes(self) -> [u8; 16] {
        self.0.get().to_be_bytes()
    }
}

impl fmt::Display for GpuUuid {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{GPU_UUID_PREFIX}{}",
            Uuid::from_u128(self.0.get()).hyphenated()
        )
    }
}

impl fmt::Debug for GpuUuid {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "GpuUuid({self})")
    }
}

impl TryFrom<String> for GpuUuid {
    type Error = GpuIdentifierError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::parse(&text)
    }
}

impl From<GpuUuid> for String {
    fn from(uuid: GpuUuid) -> Self {
        uuid.to_string()
    }
}

/// The identifier NVIDIA's driver gives one hardware partition of a GPU, written `MIG-` and a UUID.
///
/// It names a compute instance: the unit a process runs on. Two of them can work in the memory of
/// one GPU instance, so this identifier alone does not name a capacity.
///
/// Decoding is construction, as for [`GpuUuid`].
#[derive(
    Clone,
    Copy,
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
#[serde(try_from = "String", into = "String")]
pub struct GpuPartitionUuid(NonZeroU128);

impl GpuPartitionUuid {
    /// Reads the form NVML writes, such as `MIG-1b2c3d4e-0a1b-5c6d-8e9f-112233445566`.
    pub fn parse(text: &str) -> Result<Self, GpuIdentifierError> {
        read_identifier(text, GPU_PARTITION_UUID_PREFIX).map(Self)
    }

    /// The identifier whose UUID is `bytes`, or nothing for the nil UUID.
    pub fn from_bytes(bytes: [u8; 16]) -> Option<Self> {
        NonZeroU128::new(u128::from_be_bytes(bytes)).map(Self)
    }

    /// The UUID's 16 bytes, in the order its text spells them.
    pub const fn as_bytes(self) -> [u8; 16] {
        self.0.get().to_be_bytes()
    }
}

impl fmt::Display for GpuPartitionUuid {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{GPU_PARTITION_UUID_PREFIX}{}",
            Uuid::from_u128(self.0.get()).hyphenated()
        )
    }
}

impl fmt::Debug for GpuPartitionUuid {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "GpuPartitionUuid({self})")
    }
}

impl TryFrom<String> for GpuPartitionUuid {
    type Error = GpuIdentifierError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::parse(&text)
    }
}

impl From<GpuPartitionUuid> for String {
    fn from(uuid: GpuPartitionUuid) -> Self {
        uuid.to_string()
    }
}

/// One hardware partition of a GPU, as the driver reports it.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct GpuPartition {
    /// The partition a process runs on.
    pub uuid: Detected<GpuPartitionUuid>,
    /// The GPU instance the partition belongs to, numbered within its GPU. The hardware gives each
    /// GPU instance memory of its own, which every partition of the instance shares.
    pub instance: Detected<u32>,
    /// The memory of that GPU instance.
    pub memory_bytes: Detected<NonZeroU64>,
}

/// The partitions of one GPU, in the driver's order: at most [`MAX_GPU_PARTITIONS`]. A GPU that is
/// set to be partitioned and holds no partition lists none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize)]
#[serde(try_from = "Vec<GpuPartition>", into = "Vec<GpuPartition>")]
pub struct GpuPartitions(Vec<GpuPartition>);

impl GpuPartitions {
    pub fn as_slice(&self) -> &[GpuPartition] {
        &self.0
    }
}

impl TryFrom<Vec<GpuPartition>> for GpuPartitions {
    type Error = PropertyValueError;

    fn try_from(partitions: Vec<GpuPartition>) -> Result<Self, Self::Error> {
        if partitions.len() > MAX_GPU_PARTITIONS {
            return Err(PropertyValueError::TooManyItems {
                actual: partitions.len(),
                max: MAX_GPU_PARTITIONS,
            });
        }
        Ok(Self(partitions))
    }
}

impl From<GpuPartitions> for Vec<GpuPartition> {
    fn from(value: GpuPartitions) -> Self {
        value.0
    }
}

impl<D> RkyvDeserialize<GpuPartitions, D> for ArchivedGpuPartitions
where
    D: Fallible + ?Sized,
    D::Error: Source,
{
    fn deserialize(&self, deserializer: &mut D) -> Result<GpuPartitions, D::Error> {
        let partitions: Vec<GpuPartition> = self.0.deserialize(deserializer)?;
        GpuPartitions::try_from(partitions).map_err(D::Error::new)
    }
}

/// Whose memory a GPU's work uses.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum GpuMemory {
    /// The GPU has memory of its own, all of it for whatever runs on the GPU.
    Dedicated { bytes: Detected<NonZeroU64> },
    /// The GPU has memory of its own, and its hardware is divided into partitions that each reach
    /// only their GPU instance's share. Nothing runs on the GPU as a whole.
    Partitioned {
        /// The memory of the whole GPU.
        bytes: Detected<NonZeroU64>,
        partitions: Detected<GpuPartitions>,
    },
    /// The GPU has no memory of its own: its work uses the server's RAM.
    HostRam,
}

impl GpuMemory {
    /// The memory of the whole GPU, when it has its own and the driver reported how much.
    pub fn total_bytes(&self) -> Option<NonZeroU64> {
        match self {
            Self::Dedicated { bytes } | Self::Partitioned { bytes, .. } => bytes.value().copied(),
            Self::HostRam => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::UndetectedReason;

    const CARD: &str = "GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77";
    const PARTITION: &str = "MIG-1b2c3d4e-0a1b-5c6d-8e9f-112233445566";

    #[test]
    fn the_text_and_the_bytes_of_one_card_name_the_same_card() {
        let text = GpuUuid::parse(CARD).expect("the form NVML writes");
        let bytes = [
            0x5d, 0x5b, 0xa0, 0xd6, 0xd3, 0x3d, 0x2b, 0x2c, 0x52, 0x4d, 0x9e, 0x3d, 0x8d, 0x2b,
            0x8a, 0x77,
        ];
        assert_eq!(GpuUuid::from_bytes(bytes), Some(text));
        assert_eq!(text.as_bytes(), bytes);
        assert_eq!(text.to_string(), CARD);
        assert_eq!(
            GpuUuid::parse(&CARD.replace("d33d", "D33D")),
            Ok(text),
            "the hexadecimal digits have no case"
        );
        let partition = GpuPartitionUuid::parse(PARTITION).expect("the form NVML writes");
        assert_eq!(partition.to_string(), PARTITION);
        assert_eq!(
            GpuPartitionUuid::from_bytes(partition.as_bytes()),
            Some(partition)
        );
    }

    #[test]
    fn text_that_names_no_card_is_refused() {
        for malformed in [
            "",
            "5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77",
            "gpu-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77",
            "GPU-5d5ba0d6d33d2b2c524d9e3d8d2b8a77",
            "GPU-{5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77}",
            "GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a7",
            "GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a7g",
            PARTITION,
        ] {
            assert_eq!(
                GpuUuid::parse(malformed),
                Err(GpuIdentifierError::Malformed {
                    text: malformed.to_string(),
                    prefix: "GPU-",
                })
            );
        }
        assert!(GpuPartitionUuid::parse(CARD).is_err());
        let nil = "GPU-00000000-0000-0000-0000-000000000000";
        assert_eq!(
            GpuUuid::parse(nil),
            Err(GpuIdentifierError::Nil {
                text: nil.to_string()
            })
        );
        assert_eq!(GpuUuid::from_bytes([0; 16]), None);
        assert_eq!(GpuPartitionUuid::from_bytes([0; 16]), None);
    }

    #[test]
    fn identifiers_read_back_their_json_text_and_refuse_other_text() {
        let card = GpuUuid::parse(CARD).expect("a card");
        let json = serde_json::to_string(&card).expect("an identifier serializes");
        assert_eq!(json, format!("\"{CARD}\""));
        assert_eq!(
            serde_json::from_str::<GpuUuid>(&json).expect("its own form reads back"),
            card
        );
        assert!(
            serde_json::from_str::<GpuUuid>("\"GPU-00000000-0000-0000-0000-000000000000\"")
                .is_err()
        );
        let partition = GpuPartitionUuid::parse(PARTITION).expect("a partition");
        let json = serde_json::to_string(&partition).expect("an identifier serializes");
        assert_eq!(
            serde_json::from_str::<GpuPartitionUuid>(&json).expect("its own form reads back"),
            partition
        );
    }

    #[test]
    fn a_partition_list_holds_up_to_its_bound_and_may_be_empty() {
        let partition = GpuPartition {
            uuid: Detected::Value(GpuPartitionUuid::parse(PARTITION).expect("a partition")),
            instance: Detected::Value(1),
            memory_bytes: Detected::Undetected(UndetectedReason::QueryFailed),
        };
        assert!(
            GpuPartitions::try_from(Vec::new())
                .expect("a GPU set to be partitioned may hold no partition")
                .as_slice()
                .is_empty()
        );
        assert!(GpuPartitions::try_from(vec![partition.clone(); MAX_GPU_PARTITIONS]).is_ok());
        assert_eq!(
            GpuPartitions::try_from(vec![partition; MAX_GPU_PARTITIONS + 1]),
            Err(PropertyValueError::TooManyItems {
                actual: MAX_GPU_PARTITIONS + 1,
                max: MAX_GPU_PARTITIONS,
            })
        );
    }

    #[test]
    fn only_a_gpu_with_memory_of_its_own_has_a_size() {
        let size = NonZeroU64::new(24 << 30).expect("positive");
        assert_eq!(
            GpuMemory::Dedicated {
                bytes: Detected::Value(size)
            }
            .total_bytes(),
            Some(size)
        );
        assert_eq!(
            GpuMemory::Partitioned {
                bytes: Detected::Value(size),
                partitions: Detected::Undetected(UndetectedReason::QueryFailed),
            }
            .total_bytes(),
            Some(size)
        );
        assert_eq!(
            GpuMemory::Dedicated {
                bytes: Detected::Undetected(UndetectedReason::QueryFailed)
            }
            .total_bytes(),
            None
        );
        assert_eq!(GpuMemory::HostRam.total_bytes(), None);
    }
}
