//! The owner operations that count the state one execution unit keeps.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Typed requests for the complete counts of a materialized relay's or a stateful
//!   processor's unit and for the keys such a relay unit holds while its partitions move, the
//!   committed state they were planned by, and their answers.
//! - **Depends on.** State identities and interconnect bulk admission.
//! - **Must not know.** Plexus, rendering, how a unit holds or measures its state, or graph
//!   mutation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_models::{
    BranchKeyFingerprint, ClusterNodeIdentity, DomainName, NodeRef, RelayName, SchemaFingerprint,
    StateInspectionCounts, StateInspectionKeyCatalog, StateInspectionRejection, StatePartitioning,
    Unit,
};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{InterconnectRequest, PoolClass, RequestSubquota};

/// The answer to a count: every branch and row the unit keeps and what they take, or why the owner
/// did not count them.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct StateCountsResponse {
    pub result: Result<StateInspectionCounts, StateInspectionRejection>,
}

/// What the committed state says of an entity whose units are counted. The owner of a unit answers
/// once it has applied that state or a later one, which keeps the same state of the entity and
/// divides it in the same way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct StateCountBasis {
    pub control_revision: u64,
    /// The identity of the state the entity keeps.
    pub schema: SchemaFingerprint,
    /// How the branches of that state are divided among the entity's units.
    pub partitioning: StatePartitioning,
}

/// Counts the state one execution unit of a stateful processor keeps, on the process that owns the
/// unit. The caller waits for the answer for as long as that process lives.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct CountProcessorState {
    pub domain: DomainName,
    /// The counted processor's kind and name.
    pub processor: NodeRef,
    pub unit: Unit,
    /// What the reader planned the count by.
    pub basis: StateCountBasis,
    pub target: ClusterNodeIdentity,
}

impl InterconnectRequest for CountProcessorState {
    type Response = StateCountsResponse;
    const NAME: &'static str = "count_processor_state";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;
}

/// Counts the records one execution unit of a materialized relay keeps, on the process that owns
/// the unit. The caller waits for the answer for as long as that process lives.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct CountMaterializedState {
    pub domain: DomainName,
    pub relay: RelayName,
    pub unit: Unit,
    /// What the reader planned the count by.
    pub basis: StateCountBasis,
    /// Which copies to count while the relay's partitions move; absent otherwise.
    pub filter: Option<MaterializedPartitionFilter>,
    pub target: ClusterNodeIdentity,
}

impl InterconnectRequest for CountMaterializedState {
    type Response = StateCountsResponse;
    const NAME: &'static str = "count_materialized_state";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;
}

/// The copies a relay unit counts during a partition transition, checked against every key the unit
/// named when the reader chose between the units.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct MaterializedPartitionFilter {
    /// The keys the unit named. A unit that holds other keys by now refuses the count.
    pub catalog: StateInspectionKeyCatalog,
    /// The keys whose copy another unit counts.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "processor or generator bookkeeping independently tracks branches; use branch-owned parts or the partition table in https://app.clickup.com/t/86bd1z1bj"
        )
    )]
    pub excluded: BTreeSet<BranchKeyFingerprint>,
}

/// Names every key of the records one execution unit of a materialized relay keeps, while the
/// relay's partitions move, so its reader counts one copy of each.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct ReadMaterializedKeyCatalog {
    pub domain: DomainName,
    pub relay: RelayName,
    pub unit: Unit,
    /// What the reader planned the count by.
    pub basis: StateCountBasis,
    /// The most memory the reader keeps for the catalogs of one count.
    pub max_bytes: u64,
    pub target: ClusterNodeIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct MaterializedKeyCatalogResponse {
    pub result: Result<StateInspectionKeyCatalog, StateInspectionRejection>,
}

impl InterconnectRequest for ReadMaterializedKeyCatalog {
    type Response = MaterializedKeyCatalogResponse;
    const NAME: &'static str = "read_materialized_key_catalog";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;
}

#[cfg(all(
    test,
    not(any(feature = "shuttle", feature = "turmoil", feature = "loom"))
))]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_arbitrary::{Arbitrary, Domain};
    use nervix_execution::Executor;
    use nervix_models::{ModelKind, ModelName};

    use super::*;
    use crate::RkyvMessage;

    fn runtime() -> nervix_primitives::runtime::Runtime {
        nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("ordinary fixture runtime")
    }

    /// Encodes `message` with the admitted production codec, decodes it, and asserts the decoded
    /// value is the original and encodes to the same bytes.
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
        assert_eq!(again, encoded);
    }

    /// Decodes arbitrary bytes as one message. What decodes is a value the codec keeps unchanged.
    async fn assert_typed<M>(executor: &Executor, payload: Vec<u8>)
    where
        M: RkyvMessage + Clone + PartialEq + std::fmt::Debug,
    {
        let decoded = M::decode_rkyv(executor.clone(), PoolClass::Bulk, payload).await;
        if let Ok((decoded, _charge)) = decoded {
            assert_round_trip(executor, decoded).await;
        }
    }

    fn rejection(arbitrary: &mut Arbitrary<'_>) -> StateInspectionRejection {
        arbitrary.entropy().pick([
            StateInspectionRejection::UnknownEntity,
            StateInspectionRejection::NotMaterialized,
            StateInspectionRejection::StaleContinuation,
            StateInspectionRejection::OwnerUnavailable,
            StateInspectionRejection::NotReady,
            StateInspectionRejection::ReplyTooLarge,
        ])
    }

    fn key_catalog(arbitrary: &mut Arbitrary<'_>) -> StateInspectionKeyCatalog {
        let mut catalog = StateInspectionKeyCatalog::default();
        for _ in 0..arbitrary.entropy().count(4) {
            let origin = arbitrary.remote_branch_key().inherited_origin();
            catalog.insert(arbitrary.branch_fingerprint(), origin);
        }
        catalog
    }

    fn count_basis(arbitrary: &mut Arbitrary<'_>) -> StateCountBasis {
        StateCountBasis {
            control_revision: arbitrary.entropy().any_u64(),
            schema: arbitrary.schema_fingerprint(),
            partitioning: arbitrary.state_partitioning(),
        }
    }

    fn processor_count(arbitrary: &mut Arbitrary<'_>) -> CountProcessorState {
        let kind = arbitrary.entropy().pick([
            ModelKind::Reorderer,
            ModelKind::Correlator,
            ModelKind::Deduplicator,
            ModelKind::WindowProcessor,
        ]);
        CountProcessorState {
            domain: arbitrary.name(),
            processor: NodeRef::new(kind, arbitrary.name::<ModelName>()),
            unit: arbitrary.unit(),
            basis: count_basis(arbitrary),
            target: arbitrary.node_identity(),
        }
    }

    fn materialized_count(arbitrary: &mut Arbitrary<'_>) -> CountMaterializedState {
        let filter = if arbitrary.entropy().flag() {
            let catalog = key_catalog(arbitrary);
            let mut excluded = BTreeSet::new();
            for key in catalog.fingerprints() {
                if arbitrary.entropy().flag() {
                    excluded.insert(*key);
                }
            }
            Some(MaterializedPartitionFilter { catalog, excluded })
        } else {
            None
        };
        CountMaterializedState {
            domain: arbitrary.name(),
            relay: arbitrary.name(),
            unit: arbitrary.unit(),
            basis: count_basis(arbitrary),
            filter,
            target: arbitrary.node_identity(),
        }
    }

    #[test]
    fn bolero_state_count_messages_round_trip() {
        let runtime = runtime();
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let processor = processor_count(&mut arbitrary);
                let materialized = materialized_count(&mut arbitrary);
                let counts = StateCountsResponse {
                    result: if arbitrary.entropy().flag() {
                        Ok(StateInspectionCounts {
                            branches: arbitrary.entropy().any_u64(),
                            rows: arbitrary.entropy().any_u64(),
                            bytes: arbitrary.entropy().any_u64(),
                            resident_memory: arbitrary.resident_state_memory(),
                        })
                    } else {
                        Err(rejection(&mut arbitrary))
                    },
                };
                let census = ReadMaterializedKeyCatalog {
                    domain: arbitrary.name(),
                    relay: arbitrary.name(),
                    unit: arbitrary.unit(),
                    basis: count_basis(&mut arbitrary),
                    max_bytes: arbitrary.entropy().any_u64(),
                    target: arbitrary.node_identity(),
                };
                let catalog = MaterializedKeyCatalogResponse {
                    result: if arbitrary.entropy().flag() {
                        Ok(key_catalog(&mut arbitrary))
                    } else {
                        Err(rejection(&mut arbitrary))
                    },
                };
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_round_trip(&executor, processor).await;
                    assert_round_trip(&executor, materialized).await;
                    assert_round_trip(&executor, counts).await;
                    assert_round_trip(&executor, census).await;
                    assert_round_trip(&executor, catalog).await;
                });
            });
    }

    #[test]
    fn bolero_malformed_state_count_messages_fail_typed() {
        let runtime = runtime();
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
                    match selector % 5 {
                        0 => assert_typed::<CountProcessorState>(&executor, payload).await,
                        1 => assert_typed::<CountMaterializedState>(&executor, payload).await,
                        2 => assert_typed::<StateCountsResponse>(&executor, payload).await,
                        3 => assert_typed::<ReadMaterializedKeyCatalog>(&executor, payload).await,
                        _ => {
                            assert_typed::<MaterializedKeyCatalogResponse>(&executor, payload)
                                .await;
                        }
                    }
                });
            });
    }
}
