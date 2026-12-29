//! The rkyv shapes record sections are encoded in.
//!
//! These shapes are the archive contract written down, and nothing outside this crate names them.
//! They hold primitive values only — text, integers and digests — because a vocabulary type's
//! archived form does not validate what it decodes: a name read back through rkyv is not checked
//! against the name grammar. Every value is therefore validated once, when a record converts from
//! its wire shape, and a change to a vocabulary type can never change an archive's bytes.
//!
//! Changing any shape here changes the bytes of its record kind, so it also raises that kind's
//! format version.

use rkyv::{Archive, Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub(crate) struct PartitionTopologyWire {
    pub domain: String,
    pub sources: Vec<PartitionSourceWire>,
    pub parametrizers: Vec<InheritedLayoutWire>,
    pub suspended: Vec<String>,
    pub epochs: Vec<PartitionEpochWire>,
    pub holding: Vec<(String, Vec<UnitWire>)>,
    pub intake_units: Vec<(String, u16)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub(crate) struct PartitionSourceWire {
    pub name: String,
    pub configuration: [u8; 32],
    pub partitions: Option<ExternalPartitionSetWire>,
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub(crate) enum ExternalPartitionSetWire {
    Unpartitioned,
    Partitioned(u32),
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub(crate) struct InheritedLayoutWire {
    pub name: String,
    pub layout: InheritedGroupingWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub(crate) enum InheritedGroupingWire {
    Identity(u16),
    Grouped { source_count: u32, groups: u16 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub(crate) enum PartitionLayoutWire {
    Direct(u16),
    Inherited(u16),
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub(crate) struct PartitionEpochWire {
    pub name: String,
    pub number: u64,
    pub partitions: PartitionLayoutWire,
    pub previous: Option<PartitionLayoutWire>,
}

/// The archive's eight-byte, four-byte-aligned rank for an execution unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub(crate) struct UnitWire {
    upper: u32,
    lower: u32,
}

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the archive unit rank reserves zero and one rank for every u32 partition index"
    )
)]
const PARTITION_END: u64 = 1u64 << u32::BITS;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "archived instance ranks follow the complete single and u32 partition rank range"
    )
)]
const INSTANCE_START: u64 = PARTITION_END + 1;

impl From<nervix_models::Unit> for UnitWire {
    fn from(unit: nervix_models::Unit) -> Self {
        use meticulous::OptionExt as _;

        let rank = match unit.kind() {
            nervix_models::UnitKind::Single => 0,
            nervix_models::UnitKind::Partition(index) => u64::from(index)
                .checked_add(1)
                .assured("a 32-bit partition plus one fits in 64 bits"),
            nervix_models::UnitKind::Instance(index) => index
                .checked_add(INSTANCE_START)
                .assured("a validated unit index leaves room for the single and partition ranks"),
        };
        let [a, b, c, d, e, f, g, h] = rank.to_be_bytes();
        Self {
            upper: u32::from_be_bytes([a, b, c, d]),
            lower: u32::from_be_bytes([e, f, g, h]),
        }
    }
}

impl From<UnitWire> for nervix_models::Unit {
    fn from(unit: UnitWire) -> Self {
        use meticulous::{OptionExt as _, ResultExt as _};

        let rank = (u64::from(unit.upper) << u32::BITS) | u64::from(unit.lower);
        match rank {
            0 => Self::SINGLE,
            1..=PARTITION_END => Self::partition(
                u32::try_from(
                    rank.checked_sub(1)
                        .verified("a partition rank is at least one"),
                )
                .verified("the partition rank is at most 2^32"),
            ),
            _ => Self::try_instance(
                rank.checked_sub(INSTANCE_START)
                    .verified("instance ranks follow the complete single and partition range"),
            )
            .verified("an archive rank minus the instance origin fits the unit index range"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct ManifestWire {
    pub(crate) format_major: u16,
    pub(crate) producer_version: String,
    pub(crate) language_version: String,
    pub(crate) cluster_id: String,
    pub(crate) cluster_uid: [u8; 16],
    pub(crate) captured_at_unix_nanos: i64,
    pub(crate) scope: ScopeWire,
    pub(crate) resources: ResourcesWire,
    pub(crate) domains: Vec<DomainCaptureWire>,
    pub(crate) sections: Vec<SectionEntryWire>,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) enum ScopeWire {
    Cluster,
    Domain(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) enum ResourcesWire {
    Included,
    Omitted,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct DomainCaptureWire {
    pub(crate) entity_label_policy: nervix_models::EntityLabelPolicy,
    pub(crate) domain: String,
    pub(crate) revision: u64,
    pub(crate) raft_term: u64,
    pub(crate) raft_index: u64,
    pub(crate) cut: CutWire,
}

#[derive(Debug, Clone, Copy, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) enum CutWire {
    Quiesced {
        engaged_at_unix_nanos: i64,
        released_at_unix_nanos: i64,
        buffered_records: u64,
        buffered_bytes: u64,
        dropped_records: u64,
        rejected_records: u64,
    },
    Live,
    Stopped,
    ConfigurationOnly,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct SectionEntryWire {
    pub(crate) path: String,
    pub(crate) content: SectionContentWire,
    pub(crate) length: u64,
    pub(crate) digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) enum SectionContentWire {
    Record { kind: u16 },
    Plexus,
    ResourceArchive,
    WasmGuestBlob,
    MaterializedColumns,
    DeduplicatorKeys,
    WindowInputRows,
    WindowArgumentColumns,
    InferencerTensorValues,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct UsersWire {
    pub(crate) users: Vec<UserWire>,
    pub(crate) label_policy: nervix_models::EntityLabelPolicy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub(crate) enum UserAccessStatusWire {
    Enabled,
    Disabled,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct UserWire {
    pub(crate) name: String,
    pub(crate) password_credential: nervix_models::PasswordCredential,
    pub(crate) labels: nervix_models::EntityLabels,
    pub(crate) status: UserAccessStatusWire,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct DomainWire {
    pub(crate) domain: String,
    pub(crate) pace: PaceWire,
    pub(crate) status: StatusWire,
    pub(crate) start_version: u64,
    pub(crate) start_point: StartPointWire,
    pub(crate) clock: Option<ClockMappingWire>,
    pub(crate) logical_frontier_unix_nanos: Option<i64>,
    pub(crate) resources: Vec<DeclaredResourceWire>,
    pub(crate) labels: nervix_models::EntityLabels,
}

#[derive(Debug, Clone, Copy, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) enum PaceWire {
    Unpaced,
    Paced { period_nanos: u64, skew_nanos: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) enum StatusWire {
    Stopped,
    Running,
    Paused,
}

#[derive(Debug, Clone, Copy, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) enum StartPointWire {
    Resume,
    Now {
        time_rate: f64,
    },
    At {
        timestamp_unix_nanos: i64,
        time_rate: f64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct ClockMappingWire {
    pub(crate) wall_started_at_unix_nanos: i64,
    pub(crate) logical_start_unix_nanos: i64,
    pub(crate) time_rate: f64,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct DeclaredResourceWire {
    pub(crate) resource: String,
    pub(crate) next_version: u64,
    pub(crate) labels: nervix_models::EntityLabels,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct ResourceVersionWire {
    pub(crate) domain: String,
    pub(crate) resource: String,
    pub(crate) version: u64,
    pub(crate) state: VersionStateWire,
    pub(crate) published: Option<PublishedVersionWire>,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) enum VersionStateWire {
    Completed,
    Failed { reason: String },
    Unfinished,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct PublishedVersionWire {
    pub(crate) root_checksum: String,
    pub(crate) manifest_checksum: String,
    pub(crate) file_count: u64,
    pub(crate) total_bytes: u64,
    pub(crate) archive_bytes: u64,
    pub(crate) created_at_unix_nanos: i64,
    pub(crate) created_by_node: NodeNameWire,
}

/// A node name as an archive encodes it: text that decoding validates against the node name
/// grammar before it becomes a node identity.
#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct NodeNameWire(pub(crate) String);

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct WasmStateDescriptorWire {
    pub(crate) domain: String,
    pub(crate) entity: String,
    pub(crate) unit: UnitWire,
    pub(crate) schema: [u8; 32],
    pub(crate) branch_fingerprint: Option<[u8; 32]>,
    pub(crate) branch: nervix_models::BranchKeyFields<StateField>,
    pub(crate) generation: u64,
    pub(crate) revision: u64,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct KafkaOffsetsWire {
    pub(crate) domain: String,
    pub(crate) entity: String,
    pub(crate) unit: UnitWire,
    pub(crate) schema: [u8; 32],
    pub(crate) revision: u64,
    pub(crate) applied_start_generation: Option<u64>,
    pub(crate) offsets: Vec<KafkaPartitionWire>,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct KafkaPartitionWire {
    pub(crate) topic: String,
    pub(crate) partition: i32,
    pub(crate) next_offset: i64,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct BranchLifecycleWire {
    pub(crate) domain: String,
    pub(crate) owner_kind: String,
    pub(crate) entity: String,
    pub(crate) unit: UnitWire,
    pub(crate) schema: [u8; 32],
    pub(crate) revision: u64,
    pub(crate) branches: Vec<BranchLifecycleEntryWire>,
}

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub(crate) struct BranchLifecycleEntryWire {
    pub(crate) key: nervix_models::BranchKeyFields<StateField>,
    pub(crate) last_ingestion_unix_nanos: i64,
    pub(crate) incarnation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Archive, Serialize, Deserialize)]
pub struct StateField {
    pub name: String,
    pub value: StateValue,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Archive, Serialize, Deserialize)]
#[rkyv(serialize_bounds(
    __S: rkyv::ser::Writer + rkyv::ser::Allocator,
    __S::Error: rkyv::rancor::Source,
))]
#[rkyv(deserialize_bounds(__D::Error: rkyv::rancor::Source))]
#[rkyv(bytecheck(bounds(__C: rkyv::validation::ArchiveContext)))]
pub enum StateValue {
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
    /// A `DURATION`, as its signed count of nanoseconds.
    Duration(i64),
    /// A `DECIMAL`, as its digits and unscaled bytes. It is boxed, so no value of another variant
    /// grows.
    Decimal(Box<nervix_models::RemoteDecimal>),
    F32Bits(u32),
    F64Bits(u64),
    Array(#[rkyv(omit_bounds)] Vec<StateValue>),
    Vec(#[rkyv(omit_bounds)] Vec<StateValue>),
}

#[cfg(test)]
mod unit_tests {
    use meticulous::ResultExt as _;
    use nervix_models::Unit;

    use super::UnitWire;

    #[test]
    fn unit_record_preserves_its_eight_byte_layout_and_semantic_boundaries() {
        assert_eq!(std::mem::size_of::<UnitWire>(), 8);
        assert_eq!(std::mem::size_of::<rkyv::Archived<UnitWire>>(), 8);
        assert_eq!(std::mem::align_of::<rkyv::Archived<UnitWire>>(), 4);
        for unit in [
            Unit::SINGLE,
            Unit::partition(0),
            Unit::partition(u32::MAX),
            Unit::FIRST_INSTANCE,
            Unit::try_instance(u64::from(u32::MAX) + 1).assured("the selected ordinal fits"),
            Unit::try_instance(Unit::MAX_INSTANCE_INDEX).assured("the maximum ordinal fits"),
        ] {
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&UnitWire::from(unit))
                .assured("the current primitive unit record encodes");
            assert_eq!(bytes.len(), 8);
            let wire = rkyv::from_bytes::<UnitWire, rkyv::rancor::Error>(&bytes)
                .assured("the current primitive unit record decodes");
            assert_eq!(Unit::from(wire), unit);
        }
    }
}
