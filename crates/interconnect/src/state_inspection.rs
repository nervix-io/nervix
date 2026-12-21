//! The bounded owner-page operations for materialized relay and processor state inspection.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Typed page requests, captured page descriptors and the body identities their
//!   streams carry.
//! - **Depends on.** State identities, native snapshot containers and interconnect bulk admission.
//! - **Must not know.** Plexus, Row frames, rendering, graph mutation or snapshot installation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the boundary declared above")
)]

use std::{collections::BTreeSet, time::Duration};

use nervix_models::{
    BranchKeyFingerprint, ClusterNodeIdentity, DomainName, Expression, NodeRef,
    ProcessorStateSection, RelayName, SchemaField, SchemaFingerprint,
    StateInspectionBranchSelection, StateInspectionCounts, StateInspectionOrigin,
    StateInspectionRejection, Unit,
};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{InterconnectRequest, InterconnectStreamRequest, PoolClass, RequestSubquota};

/// Copy selection during a partition transition, checked against the complete owner census.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct MaterializedPartitionFilter {
    pub catalog: nervix_models::StateInspectionKeyCatalog,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "processor or generator bookkeeping independently tracks branches; use branch-owned parts or the partition table in https://app.clickup.com/t/86bd1z1bj"
        )
    )]
    pub excluded: BTreeSet<BranchKeyFingerprint>,
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct ReadMaterializedKeyCatalog {
    pub read: ReadMaterializedStatePage,
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct MaterializedKeyCatalogResponse {
    pub result: Result<nervix_models::StateInspectionKeyCatalog, StateInspectionRejection>,
}

impl InterconnectRequest for ReadMaterializedKeyCatalog {
    type Response = MaterializedKeyCatalogResponse;
    const NAME: &'static str = "read_materialized_key_catalog";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct ReadPartitionedMaterializedStatePage {
    pub read: ReadMaterializedStatePage,
    pub filter: MaterializedPartitionFilter,
}

impl InterconnectStreamRequest for ReadPartitionedMaterializedStatePage {
    const NAME: &'static str = "read_partitioned_materialized_state_page";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct ReadMaterializedStatePage {
    pub domain: DomainName,
    pub relay: RelayName,
    pub unit: Unit,
    pub control_revision: u64,
    pub schema: SchemaFingerprint,
    pub selection: StateInspectionBranchSelection,
    /// Optional structured `WHERE` predicate evaluated on the owning node over Arrow batches.
    pub where_clause: Option<Expression>,
    pub after: Option<(Option<BranchKeyFingerprint>, u64)>,
    pub max_rows: u64,
    pub max_bytes: u64,
    /// How long the caller still waits for this page: the remaining time of a read that has a
    /// deadline, which bounds the owner's page; absent when the caller waits for as long as the
    /// owner lives, as a `DESCRIBE` count does. The owner never bounds a page by a limit of its own.
    pub remaining: Option<Duration>,
    pub target: ClusterNodeIdentity,
}

impl InterconnectStreamRequest for ReadMaterializedStatePage {
    const NAME: &'static str = "read_materialized_state_page";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct MaterializedStatePageDescriptor {
    pub origin: StateInspectionOrigin,
    pub fence: u64,
    pub counts: StateInspectionCounts,
    pub offset: u64,
    pub last_branch: Option<BranchKeyFingerprint>,
    pub more: bool,
    /// For filtered reads, the zero-based examined-row index of each returned record in order so
    /// the coordinator can compute an exact resume offset if it stops before consuming the whole
    /// page. Empty for unfiltered reads, where examined indices are contiguous from `start`.
    pub examined_offsets: Vec<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct MaterializedStatePageTransfer {
    pub page: MaterializedStatePageDescriptor,
    pub body: Option<MaterializedStatePageBody>,
}

/// The native snapshot container a materialized page stream carries after its descriptor: its
/// identity, and the layout its reader admits memory for before it reads any of the container.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct MaterializedStatePageBody {
    pub identity: StatePageBody,
    /// How many records the container carries.
    pub records: u64,
    /// The exact lengths of each group's sections, in container order.
    pub groups: Vec<MaterializedStatePageGroup>,
}

/// The exact lengths of one group's two sections in a materialized page's container: its record
/// identities, then its Arrow columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct MaterializedStatePageGroup {
    pub identities: u64,
    pub columns: u64,
}

/// The identity of one native Arrow body a page stream carries after its descriptor: its exact
/// length and SHA-256 digest, verified before the body is decoded.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct StatePageBody {
    pub bytes: u64,
    pub digest: [u8; 32],
}

pub type MaterializedStatePageReply =
    Result<MaterializedStatePageTransfer, StateInspectionRejection>;

/// A read of one execution unit's stateful processor state from its owner process.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct ReadProcessorStatePage {
    pub domain: DomainName,
    /// The inspected stateful processor kind and name.
    pub processor: NodeRef,
    pub unit: Unit,
    pub control_revision: u64,
    pub schema: SchemaFingerprint,
    pub selection: StateInspectionBranchSelection,
    /// The single state table requested by `SHOW … STATE <table>`, or `None` for unfiltered
    /// whole-processor `DESCRIBE` count reads (`max_rows == 0`).
    pub table: Option<ProcessorStateSection>,
    /// Optional structured `WHERE` predicate evaluated on the owning node over Arrow batches.
    pub where_clause: Option<Expression>,
    /// During a partition transition, request the complete selected branch catalog and omit
    /// copies whose authoritative publication the coordinator selected in another unit.
    /// Absent for ordinary reads, which require no catalog or additional selection work.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "processor or generator bookkeeping independently tracks branches; use branch-owned parts or the partition table in https://app.clickup.com/t/86bd1z1bj"
        )
    )]
    pub partition_exclusions: Option<BTreeSet<BranchKeyFingerprint>>,
    pub after: Option<(Option<BranchKeyFingerprint>, u64)>,
    pub max_rows: u64,
    /// The hard byte bound for the encoded bodies.
    pub max_bytes: u32,
    /// The encoded bodies the reader's currently free bulk memory can hold with their decoding
    /// charge. This limits optional rows. The first row is still eligible for admission.
    pub preferred_body_bytes: u32,
    /// How long the caller still waits for this page: the remaining time of a read that has a
    /// deadline, which bounds the owner's page; absent when the caller waits for as long as the
    /// owner lives, as a `DESCRIBE` count does. The owner never bounds a page by a limit of its own.
    pub remaining: Option<Duration>,
    pub target: ClusterNodeIdentity,
}

impl InterconnectStreamRequest for ReadProcessorStatePage {
    const NAME: &'static str = "read_processor_state_page";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;
}

/// What one unit's processor page holds: the read origin, the complete counts, where the page
/// ends, the returned rows as runs in the unit's row order, and every section's fields and body.
#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub struct ProcessorStatePageDescriptor {
    pub origin: StateInspectionOrigin,
    /// The selected catalog before partition exclusions, present exactly when requested. Comparing
    /// it with the coordinator's census detects a claim racing the read.
    pub partition_catalog: nervix_models::StateInspectionKeyCatalog,
    pub counts: StateInspectionCounts,
    pub offset: u64,
    pub last_branch: Option<BranchKeyFingerprint>,
    pub more: bool,
    pub runs: Vec<ProcessorStateRunTransfer>,
    pub sections: Vec<ProcessorStateSectionTransfer>,
    /// For filtered reads, the zero-based examined-row index of each returned row in order so the
    /// coordinator can compute an exact resume offset if it stops before consuming the whole page.
    /// Empty for unfiltered reads, where examined indices are contiguous from `start`.
    pub examined_offsets: Vec<u64>,
}

/// Consecutive returned rows of one section and one branch, or of the unparametrized state.
#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub struct ProcessorStateRunTransfer {
    pub section: ProcessorStateSection,
    /// The branch key's typed fields; absent for unparametrized state.
    pub branch: nervix_models::RemoteBranchKey,
    pub rows: u64,
}

/// One section of a processor page: every row of it the unit holds, its complete fields, and the
/// identities of the Arrow bodies holding its returned rows, in row order, each within the owner's
/// snapshot section bound; empty when the page returns none.
#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub struct ProcessorStateSectionTransfer {
    pub section: ProcessorStateSection,
    pub rows: u64,
    pub fields: Vec<SchemaField>,
    pub bodies: Vec<StatePageBody>,
}

pub type ProcessorStatePageReply = Result<ProcessorStatePageDescriptor, StateInspectionRejection>;

#[cfg(all(
    test,
    not(any(feature = "shuttle", feature = "turmoil", feature = "loom"))
))]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_execution::Executor;
    use nervix_models::{ClusterNodeIncarnation, ModelKind, ModelName, StateInspectionStage};

    use super::*;
    use crate::RkyvMessage;

    fn key_catalog(
        arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
        keys: BTreeSet<BranchKeyFingerprint>,
    ) -> nervix_models::StateInspectionKeyCatalog {
        let mut catalog = nervix_models::StateInspectionKeyCatalog::requested();
        for key in keys {
            catalog.insert(key, arbitrary.remote_branch_key().inherited_origin());
        }
        catalog
    }

    /// A rejection a processor page reply can carry.
    fn rejection(choice: u8) -> StateInspectionRejection {
        match choice % 7 {
            0 => StateInspectionRejection::Deadline,
            1 => StateInspectionRejection::StaleContinuation,
            2 => StateInspectionRejection::OwnerUnavailable,
            3 => StateInspectionRejection::NotReady,
            4 => StateInspectionRejection::UnknownTable,
            5 => StateInspectionRejection::UnknownColumn,
            _ => StateInspectionRejection::InvalidCondition,
        }
    }

    /// Encodes `message` with the admitted production codec, decodes it, and asserts the decoded
    /// value is the original and encodes to the same bytes: branch-key floats compare by their bits
    /// through the bytes, so a signed zero cannot be normalized away.
    async fn assert_round_trip<M>(executor: &Executor, message: M)
    where
        M: RkyvMessage + Clone + PartialEq + std::fmt::Debug,
    {
        let class = PoolClass::Bulk;
        let (encoded, _charge) = message
            .clone()
            .encode_rkyv(executor.clone(), class, class.payload_limit(executor))
            .await
            .assured("a bounded message encodes");
        let (decoded, _charge) = M::decode_rkyv(executor.clone(), class, encoded.clone())
            .await
            .assured("the encoded message decodes");
        assert_eq!(decoded, message);
        let (again, _charge) = decoded
            .encode_rkyv(executor.clone(), class, class.payload_limit(executor))
            .await
            .assured("the decoded message encodes");
        assert_eq!(
            again, encoded,
            "every bit of the message survives the round trip"
        );
    }

    #[test]
    fn bolero_processor_inspection_page_messages_round_trip() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("ordinary fixture runtime");
        bolero::check!()
            .with_iterations(128)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary =
                    nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
                let branch =
                    BranchKeyFingerprint::new(std::array::from_fn(|_| arbitrary.entropy().byte()));
                let target = ClusterNodeIdentity::new(
                    arbitrary.name(),
                    ClusterNodeIncarnation::new(arbitrary.positive_u64().get()),
                );
                let kind = match arbitrary.entropy().byte() % 5 {
                    0 => ModelKind::Reorderer,
                    1 => ModelKind::Correlator,
                    2 => ModelKind::Deduplicator,
                    3 => ModelKind::WindowProcessor,
                    _ => ModelKind::Inferencer,
                };
                let after = if arbitrary.entropy().flag() {
                    let position = arbitrary.entropy().flag().then_some(branch);
                    Some((position, u64::from(arbitrary.entropy().byte())))
                } else {
                    None
                };
                let partition_exclusions = if let ModelKind::Deduplicator
                | ModelKind::WindowProcessor
                | ModelKind::Inferencer = kind
                    && arbitrary.entropy().flag()
                {
                    let mut excluded = BTreeSet::new();
                    for _ in 0..arbitrary.entropy().byte() % 4 {
                        excluded.insert(BranchKeyFingerprint::new(std::array::from_fn(|_| {
                            arbitrary.entropy().byte()
                        })));
                    }
                    Some(excluded)
                } else {
                    None
                };
                let selection = if partition_exclusions.is_some() {
                    StateInspectionBranchSelection::All
                } else {
                    match arbitrary.entropy().byte() % 3 {
                        0 => StateInspectionBranchSelection::All,
                        1 => StateInspectionBranchSelection::Unparametrized,
                        _ => StateInspectionBranchSelection::Branch(branch),
                    }
                };
                let table = if arbitrary.entropy().flag() {
                    Some(match kind {
                        ModelKind::Reorderer => ProcessorStateSection::Pending,
                        ModelKind::Correlator => {
                            if arbitrary.entropy().flag() {
                                ProcessorStateSection::Left
                            } else {
                                ProcessorStateSection::Right
                            }
                        }
                        ModelKind::Deduplicator => ProcessorStateSection::Keys,
                        ModelKind::WindowProcessor => match arbitrary.entropy().byte() % 3 {
                            0 => ProcessorStateSection::Rows,
                            1 => ProcessorStateSection::Header,
                            _ => ProcessorStateSection::Accumulators,
                        },
                        ModelKind::Inferencer => {
                            if arbitrary.entropy().flag() {
                                ProcessorStateSection::Header
                            } else {
                                ProcessorStateSection::Tensor(u32::from(
                                    arbitrary.entropy().byte() % 4,
                                ))
                            }
                        }
                        _ => unreachable!("the generated kind is a state-inspected processor"),
                    })
                } else {
                    None
                };
                let where_clause = arbitrary.entropy().flag().then(|| arbitrary.expression());
                let request = ReadProcessorStatePage {
                    partition_exclusions,
                    domain: arbitrary.name(),
                    processor: NodeRef::new(kind, arbitrary.name::<ModelName>()),
                    unit: Unit::partition(u32::from(arbitrary.entropy().byte())),
                    control_revision: arbitrary.positive_u64().get(),
                    schema: SchemaFingerprint::from_digest(std::array::from_fn(|_| {
                        arbitrary.entropy().byte()
                    })),
                    selection,
                    table,
                    where_clause,
                    after,
                    max_rows: u64::from(arbitrary.entropy().byte()),
                    max_bytes: u32::from_le_bytes(std::array::from_fn(|_| {
                        arbitrary.entropy().byte()
                    })),
                    preferred_body_bytes: u32::from_le_bytes(std::array::from_fn(|_| {
                        arbitrary.entropy().byte()
                    })),
                    remaining: match arbitrary.entropy().byte() % 2 {
                        0 => None,
                        _ => Some(Duration::from_nanos(arbitrary.entropy().any_u64())),
                    },
                    target: target.clone(),
                };
                let reply: ProcessorStatePageReply = if arbitrary.entropy().flag() {
                    Err(rejection(arbitrary.entropy().byte()))
                } else {
                    let sections = match kind {
                        ModelKind::Reorderer => vec![ProcessorStateSection::Pending],
                        ModelKind::Correlator => {
                            vec![ProcessorStateSection::Left, ProcessorStateSection::Right]
                        }
                        ModelKind::Deduplicator => vec![ProcessorStateSection::Keys],
                        ModelKind::WindowProcessor => vec![
                            ProcessorStateSection::Rows,
                            ProcessorStateSection::Header,
                            ProcessorStateSection::Accumulators,
                        ],
                        ModelKind::Inferencer => {
                            let mut sections = vec![ProcessorStateSection::Header];
                            for index in 0..=u32::from(arbitrary.entropy().byte() % 8) {
                                sections.push(ProcessorStateSection::Tensor(index));
                            }
                            sections
                        }
                        _ => unreachable!("the generated kind is a state-inspected processor"),
                    };
                    let mut runs = Vec::new();
                    for _ in 0..arbitrary.entropy().byte() % 4 {
                        let section =
                            sections[usize::from(arbitrary.entropy().byte()) % sections.len()];
                        runs.push(ProcessorStateRunTransfer {
                            section,
                            branch: arbitrary.remote_branch_key(),
                            rows: u64::from(arbitrary.entropy().byte()),
                        });
                    }
                    let mut transfers = Vec::new();
                    for section in sections {
                        let mut bodies = Vec::new();
                        for _ in 0..arbitrary.entropy().byte() % 4 {
                            bodies.push(StatePageBody {
                                bytes: arbitrary.positive_u64().get(),
                                digest: std::array::from_fn(|_| arbitrary.entropy().byte()),
                            });
                        }
                        transfers.push(ProcessorStateSectionTransfer {
                            section,
                            rows: arbitrary.positive_u64().get(),
                            fields: arbitrary.schema_fields(1),
                            bodies,
                        });
                    }
                    let last_branch = arbitrary.entropy().flag().then_some(branch);
                    let partition_catalog = match &request.partition_exclusions {
                        Some(excluded) => {
                            let mut catalog = excluded.clone();
                            for _ in 0..arbitrary.entropy().byte() % 4 {
                                catalog.insert(BranchKeyFingerprint::new(std::array::from_fn(
                                    |_| arbitrary.entropy().byte(),
                                )));
                            }
                            key_catalog(&mut arbitrary, catalog)
                        }
                        None => nervix_models::StateInspectionKeyCatalog::Unrequested,
                    };
                    let branches = match (&partition_catalog, &request.partition_exclusions) {
                        (catalog, Some(excluded)) if catalog.is_requested() => u64::try_from(
                            catalog
                                .fingerprints()
                                .filter(|key| !excluded.contains(*key))
                                .count(),
                        )
                        .assured("the fixture catalog is bounded"),
                        _ => arbitrary.positive_u64().get(),
                    };
                    Ok(ProcessorStatePageDescriptor {
                        partition_catalog,
                        origin: StateInspectionOrigin {
                            node: target,
                            fingerprint: std::array::from_fn(|_| arbitrary.entropy().byte()),
                            generation: arbitrary.positive_u64().get(),
                            revision: arbitrary.positive_u64().get(),
                            stage: StateInspectionStage::Live,
                        },
                        counts: StateInspectionCounts {
                            branches,
                            rows: arbitrary.positive_u64().get(),
                            bytes: arbitrary.positive_u64().get(),
                            resident_memory: arbitrary.resident_state_memory(),
                        },
                        offset: arbitrary.positive_u64().get(),
                        last_branch,
                        more: arbitrary.entropy().flag(),
                        runs,
                        sections: transfers,
                        examined_offsets: if request.where_clause.is_some() {
                            (0..u64::from(arbitrary.entropy().byte() % 4)).collect()
                        } else {
                            Vec::new()
                        },
                    })
                };
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_round_trip(&executor, request).await;
                    assert_round_trip(&executor, reply).await;
                });
            });
    }

    #[test]
    fn bolero_materialized_inspection_page_messages_round_trip() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("ordinary fixture runtime");
        bolero::check!()
            .with_iterations(128)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary =
                    nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
                let branch =
                    BranchKeyFingerprint::new(std::array::from_fn(|_| arbitrary.entropy().byte()));
                let target = ClusterNodeIdentity::new(
                    arbitrary.name(),
                    ClusterNodeIncarnation::new(arbitrary.positive_u64().get()),
                );
                let where_clause = arbitrary.entropy().flag().then(|| arbitrary.expression());
                let request = ReadMaterializedStatePage {
                    domain: arbitrary.name(),
                    relay: arbitrary.name(),
                    unit: Unit::partition(u32::from(arbitrary.entropy().byte())),
                    control_revision: arbitrary.positive_u64().get(),
                    schema: SchemaFingerprint::from_digest(std::array::from_fn(|_| {
                        arbitrary.entropy().byte()
                    })),
                    selection: match arbitrary.entropy().byte() % 3 {
                        0 => StateInspectionBranchSelection::All,
                        1 => StateInspectionBranchSelection::Unparametrized,
                        _ => StateInspectionBranchSelection::Branch(branch),
                    },
                    where_clause,
                    after: arbitrary
                        .entropy()
                        .flag()
                        .then(|| (Some(branch), u64::from(arbitrary.entropy().byte()))),
                    max_rows: u64::from(arbitrary.entropy().byte()) + 1,
                    max_bytes: arbitrary.positive_u64().get(),
                    remaining: match arbitrary.entropy().byte() % 2 {
                        0 => None,
                        _ => Some(Duration::from_nanos(arbitrary.entropy().any_u64())),
                    },
                    target: target.clone(),
                };
                let start = request.after.map_or(0, |(_, offset)| offset);
                let returned = u64::from(arbitrary.entropy().byte()).min(request.max_rows);
                let remaining = u64::from(arbitrary.entropy().byte());
                let rows = start + returned + remaining;
                let reply: MaterializedStatePageReply = if arbitrary.entropy().flag() {
                    Err(StateInspectionRejection::Deadline)
                } else {
                    Ok(MaterializedStatePageTransfer {
                        page: MaterializedStatePageDescriptor {
                            origin: StateInspectionOrigin {
                                node: target,
                                fingerprint: std::array::from_fn(|_| arbitrary.entropy().byte()),
                                generation: arbitrary.positive_u64().get(),
                                revision: arbitrary.positive_u64().get(),
                                stage: if arbitrary.entropy().flag() {
                                    StateInspectionStage::Live
                                } else {
                                    StateInspectionStage::Stored
                                },
                            },
                            fence: arbitrary.positive_u64().get(),
                            counts: StateInspectionCounts {
                                branches: rows,
                                rows,
                                bytes: arbitrary.positive_u64().get(),
                                resident_memory: arbitrary.resident_state_memory(),
                            },
                            offset: start + returned,
                            last_branch: Some(branch),
                            more: remaining != 0,
                            examined_offsets: if request.where_clause.is_some() {
                                (start..start + returned).collect()
                            } else {
                                Vec::new()
                            },
                        },
                        body: (returned != 0).then(|| {
                            let identity = StatePageBody {
                                bytes: request.max_bytes,
                                digest: std::array::from_fn(|_| arbitrary.entropy().byte()),
                            };
                            let mut groups = Vec::new();
                            for _ in 0..=arbitrary.entropy().byte() % 4 {
                                groups.push(MaterializedStatePageGroup {
                                    identities: arbitrary.positive_u64().get(),
                                    columns: arbitrary.positive_u64().get(),
                                });
                            }
                            MaterializedStatePageBody {
                                identity,
                                records: returned,
                                groups,
                            }
                        }),
                    })
                };
                let mut catalog_keys = BTreeSet::from([branch]);
                for _ in 0..arbitrary.entropy().byte() % 4 {
                    catalog_keys.insert(BranchKeyFingerprint::new(std::array::from_fn(|_| {
                        arbitrary.entropy().byte()
                    })));
                }
                let catalog = key_catalog(&mut arbitrary, catalog_keys);
                let catalog_reply = MaterializedKeyCatalogResponse {
                    result: if arbitrary.entropy().flag() {
                        Ok(catalog.clone())
                    } else {
                        Err(rejection(arbitrary.entropy().byte()))
                    },
                };
                let mut census_read = request.clone();
                census_read.max_rows = 0;
                let census = ReadMaterializedKeyCatalog { read: census_read };
                let partitioned = ReadPartitionedMaterializedStatePage {
                    read: request.clone(),
                    filter: MaterializedPartitionFilter {
                        excluded: catalog
                            .fingerprints()
                            .filter(|_| arbitrary.entropy().flag())
                            .copied()
                            .collect(),
                        catalog,
                    },
                };
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_round_trip(&executor, census).await;
                    assert_round_trip(&executor, catalog_reply).await;
                    assert_round_trip(&executor, partitioned).await;
                    let class = PoolClass::Bulk;
                    let (encoded, _charge) = request
                        .clone()
                        .encode_rkyv(executor.clone(), class, class.payload_limit(&executor))
                        .await
                        .assured("bounded request encodes");
                    let (decoded, _charge) =
                        ReadMaterializedStatePage::decode_rkyv(executor.clone(), class, encoded)
                            .await
                            .assured("request decodes");
                    assert_eq!(decoded, request);
                    let (encoded, _charge) = reply
                        .clone()
                        .encode_rkyv(executor.clone(), class, class.payload_limit(&executor))
                        .await
                        .assured("bounded descriptor encodes");
                    let (decoded, _charge) =
                        MaterializedStatePageReply::decode_rkyv(executor, class, encoded)
                            .await
                            .assured("descriptor decodes");
                    assert_eq!(decoded, reply);
                });
            });
    }

    #[test]
    fn bolero_malformed_inspection_page_messages_fail_typed() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("ordinary fixture runtime");
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let Some((selector, payload)) = bytes.split_first() else {
                    return;
                };
                let payload = payload.to_vec();
                runtime.block_on(async {
                    let executor = Executor::default();
                    let class = PoolClass::Bulk;
                    match selector % 4 {
                        0 => {
                            if let Ok((decoded, _)) = ReadMaterializedStatePage::decode_rkyv(
                                executor.clone(),
                                class,
                                payload,
                            )
                            .await
                            {
                                assert_round_trip(&executor, decoded).await;
                            }
                        }
                        1 => {
                            if let Ok((decoded, _)) = MaterializedStatePageReply::decode_rkyv(
                                executor.clone(),
                                class,
                                payload,
                            )
                            .await
                            {
                                assert_round_trip(&executor, decoded).await;
                            }
                        }
                        2 => {
                            if let Ok((decoded, _)) = ReadProcessorStatePage::decode_rkyv(
                                executor.clone(),
                                class,
                                payload,
                            )
                            .await
                            {
                                assert_round_trip(&executor, decoded).await;
                            }
                        }
                        _ => {
                            if let Ok((decoded, _)) = ProcessorStatePageReply::decode_rkyv(
                                executor.clone(),
                                class,
                                payload,
                            )
                            .await
                            {
                                assert_round_trip(&executor, decoded).await;
                            }
                        }
                    }
                });
            });
    }
}
