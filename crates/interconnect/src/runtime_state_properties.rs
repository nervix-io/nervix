//! Complete runtime-state messages through the production bounded interconnect codec.
//!
//! Layer: test harness.
//! - **Owns.** Bounded request/reply generation, exact value checks and damaged-message checks.
//! - **Depends on.** Current message types, the codec, executor and vocabulary generators.
//! - **Must not know.** Runtime installation, checkpoint contents or connection scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests current runtime-state wire messages")
)]

use std::fmt::Debug;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, assert_remote_keys_eq};
use nervix_execution::Executor;
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, CoordinationIdentity, GateOperation, ModelName,
    MoveStep, NodeRef, RemoteRuntimeField, SchemaFingerprint, WasmStateGeneration,
};

use super::*;
use crate::{
    CaptureOwnershipHandoffStateRequest, ConfirmOwnershipHandoffStateRequest,
    DescribeIngestorRequest, DomainDrainStatusEnvelope, DomainRestEnvelope, DrainExchange,
    DrainProgress, DrainQuestion, DrainStatus, DrainUpdate, DrainWatch, DuplexCodec,
    EmitterPublishingDrainStateEnvelope, EmitterPublishingDrainStatusEnvelope, EntityDrainRequest,
    EntityDrainStatusEnvelope, EntityDrainStep, EntityGatePurpose, EntityGateReleaseRequest,
    EntityGateRequest, OwnershipHandoffFailure, OwnershipHandoffResponse,
    PartitionTransitionDrainRequest, PartitionTransitionDrainStatus, PausedDomainDrainRequest,
    PausedDrainStep, PrepareOwnershipHandoffStateRequest, PublicationRehearsalRequest,
    PublicationRehearsalStep, RecordDeliveryRequest, RehearsedParkedRecords, RehearsedShare,
    RemoteOperationSubject, TransportError, UnitPartitionHoldings,
    backup::{BackupCutDrainRequest, BackupCutDrainStep, BackupDrainStatus},
    domain_stop::{
        StopDrainRequest, StopDrainStatus, StopDrainStep, StopReportAnswer, StopReportRequest,
        StopWaitEntry, StopWaitKind,
    },
    entity_drop::{DropReportAnswer, DropReportRequest},
    request::RkyvMessage,
};

const CASE_BYTES: usize = 2048;
const MESSAGE_KINDS: usize = <Message as strum::EnumCount>::COUNT;
const _: () = assert!(MESSAGE_KINDS > 0);

#[derive(strum::EnumCount)]
enum Message {
    ListingRequest(BranchCheckpointListingRequest),
    ListingResponse(BranchCheckpointListingResponse),
    Fetch(FetchStateCheckpoint),
    KafkaSync(SyncKafkaOffsets),
    KafkaDescribe(DescribeKafkaOffsets),
    KafkaResponse(Result<KafkaOffsetRevision, RemoteOperationFailure>),
    SyncRequest(StateSyncRequest),
    SyncResponse(StateSyncResponse),
    Ack(StateReplicationAck),
    Available(StateCheckpointAvailable),
    Changed(BranchCheckpointsChanged),
    Readiness(StateReplicaReadiness),
    Prepare(PrepareOwnershipHandoffStateRequest),
    Capture(CaptureOwnershipHandoffStateRequest),
    CaptureResponse(OwnershipHandoffResponse<Vec<OwnershipHandoffCheckpoint>>),
    Confirm(ConfirmOwnershipHandoffStateRequest),
    ForcedPrepare(crate::PrepareForcedOwnershipRecoveryRequest),
    ForcedPrepared(OwnershipHandoffResponse<crate::ForcedOwnershipRecoveryPreparation>),
    ForcedDiscard(crate::DiscardForcedOwnershipRecoveryRequest),
    KafkaStart(crate::KafkaStartRequest),
    KafkaStartResponse(Result<crate::KafkaStartResponse, RemoteOperationFailure>),
    UnitsAwaited(MaterializedUnitsAwaitedRequest),
    UnitsChanged(MaterializedUnitsAwaitedResponse),
}

struct Messages<'a> {
    arbitrary: Arbitrary<'a>,
}

impl<'a> Messages<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            arbitrary: Arbitrary::new(bytes, Domain::Vocabulary),
        }
    }

    fn forced_preparation(
        &mut self,
        recovery_budget: nervix_models::ClusterParameterDuration,
    ) -> crate::PrepareForcedOwnershipRecoveryRequest {
        crate::PrepareForcedOwnershipRecoveryRequest {
            round: crate::ForcedOwnershipRecoveryRound {
                leader_term: self.number(),
                coordination: CoordinationIdentity::new(
                    self.arbitrary.cluster_node(),
                    self.number(),
                    self.number(),
                ),
            },
            recovery_budget,
            operation_id: self.arbitrary.string(),
            source: self.arbitrary.cluster_node(),
            destination: self.arbitrary.cluster_node(),
            destination_incarnation: ClusterNodeIncarnation::new(self.number()),
            domain: self.arbitrary.rule_name(),
            entity: NodeRef::new(
                self.arbitrary.model_kind(),
                self.arbitrary.rule_name::<ModelName>(),
            ),
            unit: self.unit(),
            base_schedule_fingerprint: self.digest(),
            target_schedule_fingerprint: self.digest(),
        }
    }

    fn number(&mut self) -> u64 {
        self.arbitrary.entropy().any_u64()
    }

    fn unit_branches(&mut self) -> MaterializedUnitBranches {
        if self.arbitrary.entropy().flag() {
            MaterializedUnitBranches::Held {
                instance: self.number(),
                branch_changes: self.number(),
            }
        } else {
            MaterializedUnitBranches::Absent
        }
    }

    fn digest(&mut self) -> [u8; 32] {
        std::array::from_fn(|_| self.arbitrary.entropy().byte())
    }

    /// One step of a recorded move, from any leadership and revision.
    fn move_step(&mut self) -> MoveStep {
        MoveStep {
            id: self.arbitrary.move_id(),
            leader: self.arbitrary.cluster_node(),
            term: self.number(),
            recorded_at: self.number(),
        }
    }

    fn state(&mut self) -> RuntimeState {
        let variant = self.arbitrary.entropy().byte() % 10;
        let schema = SchemaFingerprint::from_digest(self.digest());
        match variant {
            0 => RuntimeState::BranchAggregated,
            1 => RuntimeState::Correlator { schema },
            2 => RuntimeState::Deduplicator { schema },
            3 => RuntimeState::KafkaOffset,
            4 => RuntimeState::MaterializedRelay { schema },
            5 => {
                let generation = self.arbitrary.entropy().boundary_biased(1..=u64::MAX);
                RuntimeState::WasmProcessor {
                    schema,
                    generation: WasmStateGeneration::try_from(generation)
                        .assured("the generated generation is nonzero"),
                }
            }
            6 => RuntimeState::WindowProcessor { schema },
            7 => RuntimeState::Inferencer {
                schema,
                model: nervix_models::InferencerModelFingerprint::from_digest(self.digest()),
            },
            8 => RuntimeState::Reorderer { schema },
            _ => RuntimeState::BranchLru { schema },
        }
    }

    fn unit(&mut self) -> nervix_models::Unit {
        match self.arbitrary.entropy().byte() % 3 {
            0 => nervix_models::Unit::SINGLE,
            1 => nervix_models::Unit::partition(
                u32::try_from(
                    self.arbitrary
                        .entropy()
                        .boundary_biased(0..=u64::from(u32::MAX)),
                )
                .assured("partition indices fit u32"),
            ),
            _ => nervix_models::Unit::try_instance(
                self.arbitrary
                    .entropy()
                    .boundary_biased(0..=nervix_models::Unit::MAX_INSTANCE_INDEX),
            )
            .assured("the fixture index fits the execution-unit range"),
        }
    }

    fn ingestor_selection(&mut self) -> crate::IngestorUnitSelection {
        let count = self.arbitrary.positive_u64();
        let last_declared_index = count
            .get()
            .checked_sub(1)
            .assured("a positive instance count has a final index");
        // Counts retain their full width; selected indices also fit the packed unit.
        let maximum_index = last_declared_index.min(nervix_models::Unit::MAX_INSTANCE_INDEX);
        crate::IngestorUnitSelection {
            unit: nervix_models::Unit::try_instance(
                self.arbitrary.entropy().boundary_biased(0..=maximum_index),
            )
            .assured("the generated index fits both the count and packed unit range"),
            count,
        }
    }

    /// One handoff refusal of any kind a participant answers with.
    fn handoff_failure(&mut self) -> OwnershipHandoffFailure {
        match self.arbitrary.entropy().byte() % 3 {
            0 => OwnershipHandoffFailure::rejected(self.arbitrary.string()),
            1 => OwnershipHandoffFailure::DestinationTerminating {
                node: self.arbitrary.cluster_node(),
            },
            _ => OwnershipHandoffFailure::BudgetPassed,
        }
    }

    fn handoff_selection(&mut self) -> crate::OwnershipHandoffSelection {
        if self.arbitrary.entropy().flag() {
            crate::OwnershipHandoffSelection::Unit
        } else {
            crate::OwnershipHandoffSelection::IngestorUnits {
                selection: self.ingestor_selection(),
                checkpoints: self.checkpoints(),
            }
        }
    }

    fn handoff_input(&mut self) -> crate::OwnershipHandoffInput {
        if self.arbitrary.entropy().flag() {
            crate::OwnershipHandoffInput::Unit(self.checkpoints())
        } else {
            let mut sources = Vec::new();
            for _ in 0..self.arbitrary.entropy().count(3) {
                sources.push(crate::OwnershipHandoffSource {
                    node: self.arbitrary.cluster_node(),
                    incarnation: ClusterNodeIncarnation::new(self.number()),
                    unit: self.unit(),
                    checkpoints: self.checkpoints(),
                });
            }
            crate::OwnershipHandoffInput::IngestorUnits {
                selection: self.ingestor_selection(),
                schema_fingerprint: SchemaFingerprint::from_digest(self.digest()),
                kafka_offsets: self.arbitrary.entropy().flag(),
                recipient: self.arbitrary.cluster_node(),
                recipient_incarnation: ClusterNodeIncarnation::new(self.number()),
                sources,
            }
        }
    }

    fn entity(&mut self) -> nervix_models::NodeRef {
        nervix_models::NodeRef::new(
            self.arbitrary.model_kind(),
            self.arbitrary.rule_name::<ModelName>(),
        )
    }

    fn placement(&mut self) -> StatePlacementEnvelope {
        let unit = self.unit();
        StatePlacementEnvelope {
            domain: self.arbitrary.rule_name(),
            state: self.state(),
            kind: self.arbitrary.model_kind(),
            identifier: self.arbitrary.rule_name::<ModelName>(),
            unit,
            branch_key: self.arbitrary.remote_branch_key(),
        }
    }

    fn snapshot(&mut self) -> StateSnapshotEnvelope {
        StateSnapshotEnvelope {
            lineage: nervix_models::CheckpointLineage::new(self.number()),
            lsm: self.number(),
            length: self.number(),
            digest: self.digest(),
        }
    }

    fn cursor(&mut self) -> BranchCheckpointCursor {
        BranchCheckpointCursor {
            epoch: self.number(),
            sequence: self.number(),
        }
    }

    fn failure(&mut self) -> RemoteOperationFailure {
        let class = self.arbitrary.entropy().byte() % 4;
        let subject = match self.arbitrary.entropy().byte() % 4 {
            0 => RemoteOperationSubject::domain(&self.arbitrary.rule_name()),
            1 => {
                let domain = self.arbitrary.rule_name();
                let kind = self.arbitrary.model_kind();
                let name = self.arbitrary.rule_name::<ModelName>();
                RemoteOperationSubject::entity(&domain, kind, name)
            }
            2 => RemoteOperationSubject::state(&self.placement()),
            _ => RemoteOperationSubject::subscription_interest(
                &self.arbitrary.rule_name(),
                &self.arbitrary.rule_name(),
                &ClusterNodeIdentity::new(
                    self.arbitrary.cluster_node(),
                    ClusterNodeIncarnation::new(self.number()),
                ),
            ),
        };
        match class {
            0 => RemoteOperationFailure::rejected(subject),
            1 => RemoteOperationFailure::unavailable(subject),
            2 => RemoteOperationFailure::not_ready(subject),
            _ => RemoteOperationFailure::failed(subject, self.arbitrary.string()),
        }
    }

    fn listing(&mut self) -> BranchCheckpointListing {
        let variant = self.arbitrary.entropy().byte() % 3;
        if variant == 0 {
            return BranchCheckpointListing::Absent;
        }
        let cursor = self.cursor();
        let count = self.arbitrary.entropy().count(4);
        let mut removed = Vec::with_capacity(count);
        for _ in 0..count {
            removed.push(self.arbitrary.remote_branch_key());
        }
        let count = self.arbitrary.entropy().count(4);
        let mut revised = Vec::with_capacity(count);
        for _ in 0..count {
            revised.push(BranchCheckpointRevision {
                lineage: nervix_models::CheckpointLineage::new(self.number()),
                branch_key: self.arbitrary.remote_branch_key(),
                state: self.state(),
                lsm: self.number(),
                awaited: self.arbitrary.entropy().flag(),
            });
        }
        let page = BranchCheckpointPage {
            cursor,
            removed,
            revised,
            more: self.arbitrary.entropy().flag(),
        };
        if variant == 1 {
            BranchCheckpointListing::Restarted(page)
        } else {
            BranchCheckpointListing::Continued(page)
        }
    }

    fn checkpoints(&mut self) -> Vec<OwnershipHandoffCheckpoint> {
        let count = self.arbitrary.entropy().count(4);
        let mut checkpoints = Vec::with_capacity(count);
        for _ in 0..count {
            checkpoints.push(OwnershipHandoffCheckpoint {
                placement: self.placement(),
                snapshot: self.snapshot(),
            });
        }
        checkpoints
    }

    fn draw(&mut self, kind: usize) -> Message {
        match kind {
            0 => {
                let after = if self.arbitrary.entropy().flag() {
                    Some(self.cursor())
                } else {
                    None
                };
                Message::ListingRequest(BranchCheckpointListingRequest {
                    lifecycle: self.placement(),
                    after,
                })
            }
            1 => {
                let result = if self.arbitrary.entropy().flag() {
                    Ok(self.listing())
                } else {
                    Err(self.failure())
                };
                Message::ListingResponse(BranchCheckpointListingResponse { result })
            }
            2 => {
                let read = match self.arbitrary.entropy().byte() % 5 {
                    0 => StateCheckpointRead::Published,
                    1 => StateCheckpointRead::HandoffCapture,
                    2 => StateCheckpointRead::IngestorUnits(self.ingestor_selection()),
                    3 => StateCheckpointRead::KafkaStartOffer,
                    _ => StateCheckpointRead::KafkaStartSeed {
                        generation: self.number(),
                        selection: self.ingestor_selection(),
                    },
                };
                Message::Fetch(FetchStateCheckpoint {
                    lineage: nervix_models::CheckpointLineage::new(self.number()),
                    placement: self.placement(),
                    lsm: self.number(),
                    read,
                })
            }
            3 => {
                let after = if self.arbitrary.entropy().flag() {
                    Some(nervix_models::CheckpointRevision::new(
                        nervix_models::CheckpointLineage::new(self.number()),
                        self.number(),
                    ))
                } else {
                    None
                };
                Message::KafkaSync(SyncKafkaOffsets {
                    placement: self.placement(),
                    after,
                })
            }
            4 => Message::KafkaDescribe(DescribeKafkaOffsets {
                placement: self.placement(),
                after: nervix_models::CheckpointRevision::new(
                    nervix_models::CheckpointLineage::new(self.number()),
                    self.number(),
                ),
            }),
            5 => {
                let result = match self.arbitrary.entropy().byte() % 3 {
                    0 => Ok(KafkaOffsetRevision::Current),
                    1 => Ok(KafkaOffsetRevision::Advanced(
                        nervix_models::CheckpointRevision::new(
                            nervix_models::CheckpointLineage::new(self.number()),
                            self.number(),
                        ),
                    )),
                    _ => Err(self.failure()),
                };
                Message::KafkaResponse(result)
            }
            6 => {
                let after = if self.arbitrary.entropy().flag() {
                    Some(nervix_models::CheckpointRevision::new(
                        nervix_models::CheckpointLineage::new(self.number()),
                        self.number(),
                    ))
                } else {
                    None
                };
                Message::SyncRequest(StateSyncRequest {
                    placement: self.placement(),
                    after,
                })
            }
            7 => {
                let result = match self.arbitrary.entropy().byte() % 3 {
                    0 => Ok(None),
                    1 => Ok(Some(self.snapshot())),
                    _ => Err(self.failure()),
                };
                Message::SyncResponse(StateSyncResponse { result })
            }
            8 => Message::Ack(StateReplicationAck {
                lineage: nervix_models::CheckpointLineage::new(self.number()),
                placement: self.placement(),
                lsm: self.number(),
            }),
            9 => {
                let checkpoint = if self.arbitrary.entropy().flag() {
                    OfferedCheckpoint::Described(self.snapshot())
                } else {
                    OfferedCheckpoint::Revision(nervix_models::CheckpointRevision::new(
                        nervix_models::CheckpointLineage::new(self.number()),
                        self.number(),
                    ))
                };
                Message::Available(StateCheckpointAvailable {
                    placement: self.placement(),
                    checkpoint,
                })
            }
            16 => {
                let lifecycle_lsm = if self.arbitrary.entropy().flag() {
                    Some(self.number())
                } else {
                    None
                };
                Message::Changed(BranchCheckpointsChanged {
                    lifecycle_lineage: nervix_models::CheckpointLineage::new(self.number()),
                    lifecycle: self.placement(),
                    lifecycle_lsm,
                    catalog: self.cursor(),
                })
            }
            17 => {
                let readiness = if self.arbitrary.entropy().flag() {
                    ReplicaReadiness::Ready
                } else {
                    ReplicaReadiness::NotReady
                };
                Message::Readiness(StateReplicaReadiness {
                    placement: self.placement(),
                    readiness,
                    incarnation: ClusterNodeIncarnation::new(self.number()),
                    counter: self.number(),
                })
            }
            10 => {
                let step = self.move_step();
                Message::Prepare(PrepareOwnershipHandoffStateRequest {
                    step,
                    source: self.arbitrary.cluster_node(),
                    destination: self.arbitrary.cluster_node(),
                    source_incarnation: ClusterNodeIncarnation::new(self.number()),
                    destination_incarnation: ClusterNodeIncarnation::new(self.number()),
                    domain: self.arbitrary.rule_name(),
                    unit: self.unit(),
                    entity: NodeRef::new(
                        self.arbitrary.model_kind(),
                        self.arbitrary.rule_name::<ModelName>(),
                    ),
                    input: self.handoff_input(),
                })
            }
            11 => {
                let step = self.move_step();
                Message::Capture(CaptureOwnershipHandoffStateRequest {
                    step,
                    source: self.arbitrary.cluster_node(),
                    source_incarnation: ClusterNodeIncarnation::new(self.number()),
                    domain: self.arbitrary.rule_name(),
                    unit: self.unit(),
                    entity: NodeRef::new(
                        self.arbitrary.model_kind(),
                        self.arbitrary.rule_name::<ModelName>(),
                    ),
                    selection: self.handoff_selection(),
                })
            }
            12 => {
                let response = if self.arbitrary.entropy().flag() {
                    Ok(self.checkpoints())
                } else {
                    Err(self.handoff_failure())
                };
                Message::CaptureResponse(response)
            }
            13 => {
                let participant = if self.arbitrary.entropy().flag() {
                    let count = self.arbitrary.entropy().count(4);
                    let units = (0..count).map(|_| self.unit()).collect();
                    crate::OwnershipHandoffParticipant::Source {
                        node: self.arbitrary.cluster_node(),
                        incarnation: ClusterNodeIncarnation::new(self.number()),
                        units,
                    }
                } else {
                    crate::OwnershipHandoffParticipant::Destination
                };
                Message::Confirm(ConfirmOwnershipHandoffStateRequest {
                    step: self.move_step(),
                    source: self.arbitrary.cluster_node(),
                    destination: self.arbitrary.cluster_node(),
                    source_incarnation: ClusterNodeIncarnation::new(self.number()),
                    destination_incarnation: ClusterNodeIncarnation::new(self.number()),
                    domain: self.arbitrary.rule_name(),
                    entity: NodeRef::new(
                        self.arbitrary.model_kind(),
                        self.arbitrary.rule_name::<ModelName>(),
                    ),
                    unit: self.unit(),
                    participant,
                })
            }
            14 => {
                let action = match self.arbitrary.entropy().byte() % 3 {
                    0 => crate::KafkaStartAction::Read,
                    1 => crate::KafkaStartAction::Propose {
                        snapshot: self.snapshot(),
                    },
                    _ => crate::KafkaStartAction::Acknowledge {
                        start_generation: self.number(),
                    },
                };
                Message::KafkaStart(crate::KafkaStartRequest {
                    placement: self.placement(),
                    source: ClusterNodeIdentity::new(
                        self.arbitrary.cluster_node(),
                        ClusterNodeIncarnation::new(self.number()),
                    ),
                    generation: self.number(),
                    ownership_fingerprint: self.digest(),
                    action,
                })
            }
            15 => {
                let result = match self.arbitrary.entropy().byte() % 4 {
                    0 => Ok(crate::KafkaStartResponse::Unresolved),
                    1 => Ok(crate::KafkaStartResponse::Current {
                        generation: self.number(),
                    }),
                    2 => Ok(crate::KafkaStartResponse::Seed {
                        generation: self.number(),
                        snapshot: self.snapshot(),
                    }),
                    _ => Err(self.failure()),
                };
                Message::KafkaStartResponse(result)
            }
            18 => {
                let response = if self.arbitrary.entropy().flag() {
                    let state_recovery = self.arbitrary.entropy().pick([
                        nervix_models::OwnershipStateRecoveryOutcome::Complete,
                        nervix_models::OwnershipStateRecoveryOutcome::Unverified,
                        nervix_models::OwnershipStateRecoveryOutcome::Reset,
                    ]);
                    let count = self.arbitrary.entropy().count(4);
                    let resets = (0..count)
                        .map(|_| self.arbitrary.ownership_state_reset())
                        .collect();
                    Ok(crate::ForcedOwnershipRecoveryPreparation {
                        state_recovery,
                        resets,
                    })
                } else {
                    Err(self.handoff_failure())
                };
                Message::ForcedPrepared(response)
            }
            19 => {
                let count = self.arbitrary.entropy().count(4);
                let mut units = Vec::with_capacity(count);
                for _ in 0..count {
                    let known = if self.arbitrary.entropy().flag() {
                        Some(self.unit_branches())
                    } else {
                        None
                    };
                    units.push(AwaitedMaterializedUnit {
                        domain: self.arbitrary.rule_name(),
                        entity: self.entity(),
                        unit: self.unit(),
                        known,
                    });
                }
                Message::UnitsAwaited(MaterializedUnitsAwaitedRequest { units })
            }
            20 => {
                let count = self.arbitrary.entropy().count(4);
                let mut changed = Vec::with_capacity(count);
                for _ in 0..count {
                    changed.push(ChangedMaterializedUnit {
                        domain: self.arbitrary.rule_name(),
                        entity: self.entity(),
                        unit: self.unit(),
                        branches: self.unit_branches(),
                    });
                }
                Message::UnitsChanged(MaterializedUnitsAwaitedResponse { changed })
            }
            _ => {
                let nanos = self
                    .arbitrary
                    .entropy()
                    .boundary_biased(1..=u64::from(u32::MAX) * 1_000_000_000);
                let recovery_budget = nervix_models::ClusterParameterDuration::try_from(
                    std::time::Duration::from_nanos(nanos),
                )
                .assured("the generated positive budget fits the policy domain");
                let preparation = self.forced_preparation(recovery_budget);
                if self.arbitrary.entropy().flag() {
                    Message::ForcedPrepare(preparation)
                } else {
                    Message::ForcedDiscard(crate::DiscardForcedOwnershipRecoveryRequest {
                        preparation,
                    })
                }
            }
        }
    }
}

async fn round_trip<M: RkyvMessage + PartialEq + Clone + Debug>(
    executor: &Executor,
    class: PoolClass,
    expected: &M,
) -> M {
    let (encoded, _encoded_charge) = expected
        .clone()
        .encode_rkyv(executor.clone(), class, class.payload_limit(executor))
        .await
        .assured("bounded runtime-state messages fit their owning class");
    let (decoded, _decoded_charge) = M::decode_rkyv(executor.clone(), class, encoded)
        .await
        .assured("a current encoded message decodes");
    assert_eq!(
        &decoded, expected,
        "every field and response variant survives the production wire"
    );
    decoded
}

fn assert_listing_keys(
    actual: &BranchCheckpointListingResponse,
    expected: &BranchCheckpointListingResponse,
) {
    if let (
        Ok(BranchCheckpointListing::Restarted(a) | BranchCheckpointListing::Continued(a)),
        Ok(BranchCheckpointListing::Restarted(b) | BranchCheckpointListing::Continued(b)),
    ) = (&actual.result, &expected.result)
    {
        for (actual, expected) in a.removed.iter().zip(&b.removed) {
            assert_remote_keys_eq(actual, expected);
        }
        for (actual, expected) in a.revised.iter().zip(&b.revised) {
            assert_remote_keys_eq(&actual.branch_key, &expected.branch_key);
        }
    }
}

fn assert_checkpoint_keys(
    actual: &[OwnershipHandoffCheckpoint],
    expected: &[OwnershipHandoffCheckpoint],
) {
    for (actual, expected) in actual.iter().zip(expected) {
        assert_remote_keys_eq(&actual.placement.branch_key, &expected.placement.branch_key);
    }
}

fn assert_handoff_input_keys(
    actual: &crate::OwnershipHandoffInput,
    expected: &crate::OwnershipHandoffInput,
) {
    match (actual, expected) {
        (
            crate::OwnershipHandoffInput::Unit(actual),
            crate::OwnershipHandoffInput::Unit(expected),
        ) => assert_checkpoint_keys(actual, expected),
        (
            crate::OwnershipHandoffInput::IngestorUnits {
                sources: actual, ..
            },
            crate::OwnershipHandoffInput::IngestorUnits {
                sources: expected, ..
            },
        ) => {
            for (actual, expected) in actual.iter().zip(expected) {
                assert_checkpoint_keys(&actual.checkpoints, &expected.checkpoints);
            }
        }
        _ => panic!("the complete round-trip assertion preserves the input variant"),
    }
}

impl Message {
    async fn check(&self, executor: &Executor) {
        macro_rules! placement {
            ($message:expr, $class:expr, $field:ident) => {{
                let decoded = round_trip(executor, $class, $message).await;
                assert_remote_keys_eq(&decoded.$field.branch_key, &$message.$field.branch_key);
            }};
        }
        match self {
            Self::ListingRequest(m) => {
                placement!(m, BranchCheckpointListingRequest::CLASS, lifecycle)
            }
            Self::ListingResponse(m) => {
                let decoded = round_trip(executor, BranchCheckpointListingRequest::CLASS, m).await;
                assert_listing_keys(&decoded, m);
            }
            Self::Fetch(m) => placement!(m, FetchStateCheckpoint::CLASS, placement),
            Self::KafkaSync(m) => placement!(m, SyncKafkaOffsets::CLASS, placement),
            Self::KafkaDescribe(m) => placement!(m, DescribeKafkaOffsets::CLASS, placement),
            Self::KafkaStart(m) => placement!(m, crate::KafkaStartRequest::CLASS, placement),
            Self::KafkaStartResponse(m) => {
                drop(round_trip(executor, crate::KafkaStartRequest::CLASS, m).await);
            }
            Self::KafkaResponse(m) => {
                drop(round_trip(executor, DescribeKafkaOffsets::CLASS, m).await);
            }
            Self::SyncRequest(m) => placement!(m, StateSyncRequest::CLASS, placement),
            Self::SyncResponse(m) => {
                round_trip(executor, StateSyncRequest::CLASS, m).await;
            }
            Self::Ack(m) => placement!(m, PoolClass::Replication, placement),
            Self::Available(m) => placement!(m, PoolClass::Replication, placement),
            Self::Changed(m) => placement!(m, PoolClass::Replication, lifecycle),
            Self::Readiness(m) => placement!(m, PoolClass::Replication, placement),
            Self::Prepare(m) => {
                let decoded =
                    round_trip(executor, PrepareOwnershipHandoffStateRequest::CLASS, m).await;
                assert_handoff_input_keys(&decoded.input, &m.input);
                let first = match &m.input {
                    crate::OwnershipHandoffInput::Unit(checkpoints) => checkpoints.first(),
                    crate::OwnershipHandoffInput::IngestorUnits { sources, .. } => {
                        sources.iter().find_map(|source| source.checkpoints.first())
                    }
                };
                let reply: OwnershipHandoffResponse<()> = match first {
                    Some(_) => Ok(()),
                    None => Err(OwnershipHandoffFailure::rejected(m.step.to_string())),
                };
                drop(
                    round_trip(executor, PrepareOwnershipHandoffStateRequest::CLASS, &reply).await,
                );
            }
            Self::Capture(m) => {
                round_trip(executor, CaptureOwnershipHandoffStateRequest::CLASS, m).await;
            }
            Self::ForcedPrepare(m) => {
                round_trip(
                    executor,
                    crate::PrepareForcedOwnershipRecoveryRequest::CLASS,
                    m,
                )
                .await;
            }
            Self::ForcedPrepared(m) => {
                drop(
                    round_trip(
                        executor,
                        crate::PrepareForcedOwnershipRecoveryRequest::CLASS,
                        m,
                    )
                    .await,
                );
            }
            Self::ForcedDiscard(m) => {
                round_trip(
                    executor,
                    crate::DiscardForcedOwnershipRecoveryRequest::CLASS,
                    m,
                )
                .await;
            }
            Self::Confirm(m) => {
                round_trip(executor, ConfirmOwnershipHandoffStateRequest::CLASS, m).await;
            }
            Self::CaptureResponse(m) => {
                let decoded =
                    round_trip(executor, CaptureOwnershipHandoffStateRequest::CLASS, m).await;
                if let (Ok(actual), Ok(expected)) = (&decoded, m) {
                    assert_checkpoint_keys(actual, expected);
                }
            }
            // The units are named by domain, relay and unit, which carry no branch key, so the
            // round trip's complete equality is the whole oracle.
            Self::UnitsAwaited(m) => {
                round_trip(executor, MaterializedUnitsAwaitedRequest::CLASS, m).await;
            }
            Self::UnitsChanged(m) => {
                round_trip(executor, MaterializedUnitsAwaitedRequest::CLASS, m).await;
            }
        }
    }

    async fn check_damage(&self, executor: &Executor, bytes: &[u8]) {
        macro_rules! damaged {
            ($message:expr, $class:expr) => {
                check_damage(executor, $class, $message, bytes).await
            };
        }
        match self {
            Self::ListingRequest(m) => damaged!(m, BranchCheckpointListingRequest::CLASS),
            Self::ListingResponse(m) => damaged!(m, BranchCheckpointListingRequest::CLASS),
            Self::Fetch(m) => damaged!(m, FetchStateCheckpoint::CLASS),
            Self::KafkaSync(m) => damaged!(m, SyncKafkaOffsets::CLASS),
            Self::KafkaDescribe(m) => damaged!(m, DescribeKafkaOffsets::CLASS),
            Self::KafkaStart(m) => damaged!(m, crate::KafkaStartRequest::CLASS),
            Self::KafkaStartResponse(m) => damaged!(m, crate::KafkaStartRequest::CLASS),
            Self::KafkaResponse(m) => damaged!(m, DescribeKafkaOffsets::CLASS),
            Self::SyncRequest(m) => damaged!(m, StateSyncRequest::CLASS),
            Self::SyncResponse(m) => damaged!(m, StateSyncRequest::CLASS),
            Self::Ack(m) => damaged!(m, PoolClass::Replication),
            Self::Available(m) => damaged!(m, PoolClass::Replication),
            Self::Changed(m) => damaged!(m, PoolClass::Replication),
            Self::Readiness(m) => damaged!(m, PoolClass::Replication),
            Self::Prepare(m) => damaged!(m, PrepareOwnershipHandoffStateRequest::CLASS),
            Self::Capture(m) => damaged!(m, CaptureOwnershipHandoffStateRequest::CLASS),
            Self::ForcedPrepare(m) => {
                damaged!(m, crate::PrepareForcedOwnershipRecoveryRequest::CLASS)
            }
            Self::ForcedPrepared(m) => {
                damaged!(m, crate::PrepareForcedOwnershipRecoveryRequest::CLASS)
            }
            Self::ForcedDiscard(m) => {
                damaged!(m, crate::DiscardForcedOwnershipRecoveryRequest::CLASS)
            }
            Self::Confirm(m) => damaged!(m, ConfirmOwnershipHandoffStateRequest::CLASS),
            Self::CaptureResponse(m) => damaged!(m, CaptureOwnershipHandoffStateRequest::CLASS),
            Self::UnitsAwaited(m) => damaged!(m, MaterializedUnitsAwaitedRequest::CLASS),
            Self::UnitsChanged(m) => damaged!(m, MaterializedUnitsAwaitedRequest::CLASS),
        }
    }
}

async fn check_damage<M: RkyvMessage + Clone>(
    executor: &Executor,
    class: PoolClass,
    message: &M,
    damage: &[u8],
) {
    let (mut encoded, encoded_charge) = message
        .clone()
        .encode_rkyv(executor.clone(), class, class.payload_limit(executor))
        .await
        .assured("the bounded seed message encodes");
    let mut entropy = nervix_arbitrary::Entropy::new(damage);
    match entropy.byte() % 3 {
        0 => encoded.truncate(entropy.count(encoded.len())),
        1 => {
            if !encoded.is_empty() {
                let index = entropy.count(encoded.len() - 1);
                encoded[index] ^= entropy.byte() | 1;
            }
        }
        _ => encoded = damage.iter().take(256).copied().collect(),
    }
    match M::decode_rkyv(executor.clone(), class, encoded).await {
        Ok((decoded, charge)) => {
            drop(decoded);
            drop(charge);
        }
        Err(error) => assert!(
            matches!(error.current_context(), TransportError::Decode(_)),
            "damaged bytes have a typed decode outcome: {error:?}"
        ),
    }
    drop(encoded_charge);
    match M::decode_rkyv(executor.clone(), class, Vec::new()).await {
        Err(error) => assert!(matches!(error.current_context(), TransportError::Decode(_))),
        Ok(_) => panic!("an empty frame cannot hold a runtime-state message"),
    }
    match message
        .clone()
        .encode_rkyv(executor.clone(), class, 0)
        .await
    {
        Err(error) => assert!(
            matches!(error.current_context(), TransportError::Encode(_)),
            "a zero-byte bound refuses the message: {error:?}"
        ),
        Ok(_) => panic!("a runtime-state message cannot fit a zero-byte limit"),
    }
}

fn runtime() -> nervix_primitives::runtime::Runtime {
    nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("the ordinary property runtime builds")
}

fn assert_no_charge(executor: &Executor) {
    let snapshot = executor.snapshot();
    assert_eq!(snapshot.commands_memory.reserved_bytes, 0);
    assert_eq!(snapshot.commands_memory.reserved_bytes, 0);
}

#[test]
fn bolero_runtime_state_replication_messages_round_trip() {
    let runtime = runtime();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|bytes: &[u8]| {
            let mut messages = Messages::new(bytes);
            let kind = messages.arbitrary.entropy().count(MESSAGE_KINDS - 1);
            let message = messages.draw(kind);
            let executor = Executor::default();
            runtime.block_on(message.check(&executor));
            assert_no_charge(&executor);
        });
}

#[test]
fn bolero_damaged_runtime_state_replication_messages_fail_typed() {
    let runtime = runtime();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|bytes: &[u8]| {
            let mut messages = Messages::new(bytes);
            let kind = messages.arbitrary.entropy().count(MESSAGE_KINDS - 1);
            let message = messages.draw(kind);
            let executor = Executor::default();
            runtime.block_on(message.check_damage(&executor, bytes));
            assert_no_charge(&executor);
        });
}

/// Deliberate current-shape boundaries supplement generated cases: every state/model kind,
/// every field value kind, both branch presences, full-width descriptors and all refusal arms.
#[test]
fn runtime_state_wire_variant_boundaries() {
    use nervix_models::{RemoteRuntimeElementValue as Element, RemoteRuntimeValue as Value};
    use strum::IntoEnumIterator as _;

    let runtime = runtime();
    let executor = Executor::default();
    let schema = SchemaFingerprint::from_digest([u8::MAX; 32]);
    let states = [
        RuntimeState::BranchAggregated,
        RuntimeState::Correlator { schema },
        RuntimeState::Deduplicator { schema },
        RuntimeState::KafkaOffset,
        RuntimeState::MaterializedRelay { schema },
        RuntimeState::WasmProcessor {
            schema,
            generation: WasmStateGeneration::try_from(u64::MAX)
                .assured("the maximum generation is nonzero"),
        },
        RuntimeState::WindowProcessor { schema },
        RuntimeState::Inferencer {
            schema,
            model: nervix_models::InferencerModelFingerprint::from_digest([0xa5; 32]),
        },
        RuntimeState::BranchLru { schema },
        RuntimeState::Reorderer { schema },
    ];
    let values = [
        Value::U8(u8::MAX),
        Value::I8(i8::MIN),
        Value::U16(u16::MAX),
        Value::I16(i16::MIN),
        Value::U32(u32::MAX),
        Value::I32(i32::MIN),
        Value::U64(u64::MAX),
        Value::I64(i64::MIN),
        Value::Bool(true),
        Value::String("\0ordered-é-🦀".to_string()),
        Value::Datetime("2026-10-13T12:34:56.123456789-03:30".to_string()),
        Value::F32(-0.0),
        Value::F64(f64::from_bits(1)),
        Value::Array(vec![Element::Vec(vec![
            Element::F32(0.0),
            Element::F32(-0.0),
            Element::F64(-0.0),
        ])]),
        Value::Vec(Vec::new()),
    ];
    let fields: Vec<_> = values
        .into_iter()
        .enumerate()
        .map(|(index, value)| RemoteRuntimeField {
            name: format!("key_{index:02}"),
            value,
        })
        .collect();
    runtime.block_on(async {
        for state in states {
            nervix_primitives::task::consume_budget().await;
            for kind in ModelKind::iter() {
                nervix_primitives::task::consume_budget().await;
                for branch_key in [
                    nervix_models::RemoteBranchKey::Unparametrized,
                    nervix_models::RemoteBranchKey::Direct(fields.clone().into()),
                    nervix_models::RemoteBranchKey::parametrized(
                        fields.clone().into(),
                        Some(nervix_models::InheritedPartitionOrigin {
                            partition: nervix_models::ExternalPartition::new(7),
                            epoch: nervix_models::PartitionEpochNumber::FIRST,
                            unit: nervix_models::Unit::partition(3),
                        }),
                    ),
                ] {
                    nervix_primitives::task::consume_budget().await;
                    let placement = StatePlacementEnvelope {
                        domain: DomainName::parse("boundaries").assured("a fixed valid domain"),
                        state,
                        kind,
                        identifier: ModelName::parse("checkpoint")
                            .assured("a fixed valid model name"),
                        unit: nervix_models::Unit::SINGLE,
                        branch_key,
                    };
                    Message::SyncRequest(StateSyncRequest {
                        placement: placement.clone(),
                        after: Some(nervix_models::CheckpointRevision::new(
                            nervix_models::CheckpointLineage::new(0),
                            u64::MAX,
                        )),
                    })
                    .check(&executor)
                    .await;
                    for read in [
                        StateCheckpointRead::Published,
                        StateCheckpointRead::HandoffCapture,
                    ] {
                        nervix_primitives::task::consume_budget().await;
                        Message::Fetch(FetchStateCheckpoint {
                            lineage: nervix_models::CheckpointLineage::new(0),
                            placement: placement.clone(),
                            lsm: u64::MAX,
                            read,
                        })
                        .check(&executor)
                        .await;
                    }
                }
            }
        }
        for class in 0..4 {
            nervix_primitives::task::consume_budget().await;
            for subject in 0..4 {
                nervix_primitives::task::consume_budget().await;
                let input = [class, subject];
                let failure = Messages::new(&input).failure();
                Message::ListingResponse(BranchCheckpointListingResponse {
                    result: Err(failure.clone()),
                })
                .check(&executor)
                .await;
                Message::SyncResponse(StateSyncResponse {
                    result: Err(failure.clone()),
                })
                .check(&executor)
                .await;
                Message::KafkaResponse(Err(failure)).check(&executor).await;
            }
        }
        for length in [0, 1, u64::MAX] {
            nervix_primitives::task::consume_budget().await;
            Message::SyncResponse(StateSyncResponse {
                result: Ok(Some(StateSnapshotEnvelope {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    lsm: u64::MAX,
                    length,
                    digest: [u8::MAX; 32],
                })),
            })
            .check(&executor)
            .await;
        }
        for duration in [
            std::time::Duration::from_nanos(1),
            std::time::Duration::from_secs(5),
            std::time::Duration::new(7, 19),
            std::time::Duration::from_secs(u64::from(u32::MAX)),
        ] {
            let budget = nervix_models::ClusterParameterDuration::try_from(duration)
                .assured("the current preparation boundary budget fits the transport value");
            let mut messages = Messages::new(b"captured-recovery-boundaries");
            let preparation = messages.forced_preparation(budget);
            Message::ForcedPrepare(preparation.clone())
                .check(&executor)
                .await;
            Message::ForcedDiscard(crate::DiscardForcedOwnershipRecoveryRequest { preparation })
                .check(&executor)
                .await;
        }
        let page = BranchCheckpointPage {
            cursor: BranchCheckpointCursor {
                epoch: u64::MAX,
                sequence: u64::MAX,
            },
            removed: vec![
                nervix_models::RemoteBranchKey::Unparametrized,
                nervix_models::RemoteBranchKey::Direct(fields.clone().into()),
            ],
            revised: states
                .into_iter()
                .map(|state| BranchCheckpointRevision {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    branch_key: nervix_models::RemoteBranchKey::Direct(fields.clone().into()),
                    state,
                    lsm: u64::MAX,
                    awaited: true,
                })
                .collect(),
            more: true,
        };
        for listing in [
            BranchCheckpointListing::Absent,
            BranchCheckpointListing::Restarted(page.clone()),
            BranchCheckpointListing::Continued(page),
        ] {
            nervix_primitives::task::consume_budget().await;
            Message::ListingResponse(BranchCheckpointListingResponse {
                result: Ok(listing),
            })
            .check(&executor)
            .await;
        }
    });
    assert_no_charge(&executor);
}

#[test]
fn bolero_intake_unit_requests_preserve_their_selection() {
    let runtime = runtime();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(128)
        .for_each(|bytes: &[u8]| {
            let mut messages = Messages::new(bytes);
            let domain: nervix_models::DomainName = messages.arbitrary.rule_name();
            let plan = messages.arbitrary.transaction_entity_gate_plan();
            // A hold of units is kept for a recorded move, and a hold of entities for an operation
            // a coordinator names.
            let (purpose, operation) = match &plan.targets {
                nervix_models::EntityGateTargets::Entities(_) => (
                    EntityGatePurpose::ModelAlteration,
                    GateOperation::Coordination(CoordinationIdentity::new(
                        messages.arbitrary.cluster_node(),
                        messages.number(),
                        messages.number(),
                    )),
                ),
                nervix_models::EntityGateTargets::Units(_) => (
                    EntityGatePurpose::OwnershipHandoff,
                    GateOperation::Move(messages.move_step()),
                ),
            };
            let required_revision = messages
                .arbitrary
                .entropy()
                .flag()
                .then(|| messages.number());
            let gate = EntityGateRequest {
                operation: operation.clone(),
                domain: domain.clone(),
                relays: plan.relays,
                targets: plan.targets,
                purpose,
                deadline_millis: messages.number(),
                reason: messages.arbitrary.string(),
                required_revision,
            };
            // Each drain question has its own identity, whatever the hold it asks about is kept for.
            let coordination = CoordinationIdentity::new(
                messages.arbitrary.cluster_node(),
                messages.number(),
                messages.number(),
            );
            let drain_step = match messages.arbitrary.entropy().byte() % 3 {
                0 => EntityDrainStep::EmptyRelays,
                1 => EntityDrainStep::HandOn,
                _ => EntityDrainStep::Settle,
            };
            let entity = DrainWatch::Entity(EntityDrainRequest {
                coordination: coordination.clone(),
                operation: operation.clone(),
                domain: domain.clone(),
                step: drain_step,
            });
            let mut ending_processors = Vec::new();
            for _ in 0..messages.arbitrary.entropy().count(3) {
                let processor: ModelName = messages.arbitrary.rule_name();
                ending_processors.push(NodeRef::new(messages.arbitrary.model_kind(), processor));
            }
            let paused = DrainWatch::PausedDomain(PausedDomainDrainRequest {
                coordination: coordination.clone(),
                domain: domain.clone(),
                revision: messages.number(),
                step: if messages.arbitrary.entropy().flag() {
                    PausedDrainStep::Rest
                } else {
                    PausedDrainStep::Release
                },
                ending_processors,
            });
            let step = match messages.arbitrary.entropy().byte() % 3 {
                0 => BackupCutDrainStep::Quiet,
                1 => BackupCutDrainStep::Confirm,
                _ => BackupCutDrainStep::StillQuiet,
            };
            let cut = DrainWatch::BackupCut(BackupCutDrainRequest {
                coordination: coordination.clone(),
                domain: domain.clone(),
                step,
            });
            let drop_report = DrainWatch::DropReport(DropReportRequest {
                coordination: coordination.clone(),
                domain: domain.clone(),
                revision: messages.number(),
                through_revision: if messages.arbitrary.entropy().flag() {
                    Some(messages.number())
                } else {
                    None
                },
            });
            let stop_step = match messages.arbitrary.entropy().byte() % 3 {
                0 => StopDrainStep::Release,
                1 => StopDrainStep::Confirm,
                _ => StopDrainStep::Settle,
            };
            let stop_drain = DrainWatch::StopDrain(StopDrainRequest {
                coordination: coordination.clone(),
                domain: domain.clone(),
                began_at_revision: messages.number(),
                step: stop_step,
            });
            let stop_report = DrainWatch::StopReport(StopReportRequest {
                coordination: coordination.clone(),
                domain: domain.clone(),
                start_version: messages.number(),
            });
            let transition_units = (0..messages.arbitrary.entropy().byte() % 4)
                .map(|_| {
                    nervix_models::NodeUnitRef::new(
                        NodeRef::new(
                            messages.arbitrary.model_kind(),
                            messages.arbitrary.rule_name::<ModelName>(),
                        ),
                        nervix_models::Unit::partition(u32::from(
                            messages.arbitrary.entropy().byte(),
                        )),
                    )
                })
                .collect::<Vec<_>>();
            let transition = DrainWatch::PartitionTransition(PartitionTransitionDrainRequest {
                coordination: coordination.clone(),
                domain: domain.clone(),
                parametrizer: messages.arbitrary.rule_name(),
                epoch: nervix_models::PartitionEpochNumber::new(
                    std::num::NonZeroU64::new(messages.number().max(1))
                        .assured("the epoch is at least one"),
                ),
                units: transition_units.clone(),
            });
            let graph_nodes = (0..messages.arbitrary.entropy().byte() % 4)
                .map(|_| {
                    NodeRef::new(
                        messages.arbitrary.model_kind(),
                        messages.arbitrary.rule_name::<ModelName>(),
                    )
                })
                .collect::<Vec<_>>();
            let delivery = DrainWatch::RecordDelivery(RecordDeliveryRequest {
                coordination: coordination.clone(),
                domain: domain.clone(),
                graph_nodes: graph_nodes.clone(),
            });
            let parked = if messages.arbitrary.entropy().flag() {
                RehearsedParkedRecords::LeftParked
            } else {
                RehearsedParkedRecords::Awaited
            };
            let rehearsed_records = DrainWatch::PublicationRehearsal(PublicationRehearsalRequest {
                coordination: coordination.clone(),
                domain: domain.clone(),
                revision: messages.number(),
                step: PublicationRehearsalStep::FinishRecords {
                    graph_nodes,
                    parked,
                },
            });
            let shares =
                match std::num::NonZeroU32::new(u32::from(messages.arbitrary.entropy().byte())) {
                    Some(shares) => shares,
                    None => std::num::NonZeroU32::MAX,
                };
            let handed_over = (0..=messages.arbitrary.entropy().byte() % 3)
                .map(|_| {
                    nervix_models::NodeUnitRef::new(
                        NodeRef::new(
                            messages.arbitrary.model_kind(),
                            messages.arbitrary.rule_name::<ModelName>(),
                        ),
                        nervix_models::Unit::partition(u32::from(
                            messages.arbitrary.entropy().byte(),
                        )),
                    )
                })
                .collect::<Vec<_>>();
            let share = if messages.arbitrary.entropy().flag() {
                RehearsedShare::Whole
            } else {
                RehearsedShare::Empty
            };
            let first = handed_over
                .first()
                .verified("the range names at least one unit")
                .clone();
            let rehearsed_state = [
                PublicationRehearsalStep::CopyState {
                    unit: first.clone(),
                    share,
                },
                PublicationRehearsalStep::ReadState {
                    units: handed_over,
                    shares,
                    recipient: messages.arbitrary.cluster_node(),
                },
                PublicationRehearsalStep::MergeState {
                    unit: first.clone(),
                },
                PublicationRehearsalStep::RecordUnit { unit: first },
            ]
            .map(|step| {
                DrainWatch::PublicationRehearsal(PublicationRehearsalRequest {
                    coordination: coordination.clone(),
                    domain: domain.clone(),
                    revision: messages.number(),
                    step,
                })
            });
            let cancel = DrainQuestion::Cancel(coordination.clone());
            let publishing = EmitterPublishingDrainStatusEnvelope {
                emitter: messages.arbitrary.rule_name(),
                unit: nervix_models::Unit::SINGLE,
                state: EmitterPublishingDrainStateEnvelope::RetryingCommit,
                pending_messages: messages.number(),
                retry_backoff_millis: Some(messages.number()),
                retry_wait_millis: Some(messages.number()),
            };
            let pending = EntityDrainStatusEnvelope {
                buffered_relay_batches: messages.number(),
                node_work_items: messages.number(),
                outstanding_acks: messages.number(),
                emitter_publishing: vec![publishing],
            };
            let drained = EntityDrainStatusEnvelope {
                buffered_relay_batches: 0,
                node_work_items: 0,
                outstanding_acks: 0,
                emitter_publishing: Vec::new(),
            };
            let paused_status = DomainDrainStatusEnvelope {
                active_ingestors: messages.number(),
                active_generators: messages.number(),
                outstanding_acks: messages.number(),
                buffered_emitter_messages: messages.number(),
                emitter_publishing: pending.emitter_publishing.clone(),
                rest: if messages.arbitrary.entropy().flag() {
                    Some(DomainRestEnvelope {
                        unit_work: messages.number(),
                        waiting_record: messages.arbitrary.entropy().flag(),
                        new_rows: messages.number(),
                    })
                } else {
                    None
                },
            };
            let cut_status = BackupDrainStatus {
                admitting_ingestors: messages.number(),
                active_generators: messages.number(),
                admitted_acks: messages.number(),
                admitting_relays: messages.number(),
                buffered_relay_batches: messages.number(),
                node_work_items: messages.number(),
                buffered_emitter_messages: messages.number(),
                publishing_emitters: messages.number(),
                parked_required_waits: messages.number(),
                force_flush_obligations: messages.number(),
            };
            let publishing_emitter: nervix_models::ModelName = messages.arbitrary.rule_name();
            let stop_status = StopDrainStatus {
                entries: vec![
                    StopWaitEntry {
                        entity: None,
                        kind: StopWaitKind::ActiveGenerator,
                        items: messages.number(),
                    },
                    StopWaitEntry {
                        entity: Some(nervix_models::NodeRef::new(
                            nervix_models::ModelKind::Emitter,
                            publishing_emitter,
                        )),
                        kind: StopWaitKind::PublishOnTheWire,
                        items: messages.number(),
                    },
                ],
                flush_obligations: messages.number(),
                motion: messages.number(),
            };
            let transition_status = PartitionTransitionDrainStatus {
                units: transition_units
                    .iter()
                    .map(|unit| UnitPartitionHoldings {
                        entity: unit.node.clone(),
                        unit: unit.unit,
                        counts: nervix_models::UnitPartitionCounts {
                            held: messages.number(),
                            claiming: messages.number(),
                            waiting: messages.number(),
                            claimed: messages.number(),
                        },
                    })
                    .collect(),
            };
            let statuses = [
                DrainStatus::Entity(pending),
                DrainStatus::Entity(drained),
                DrainStatus::PausedDomain(paused_status),
                DrainStatus::BackupCut(cut_status),
                DrainStatus::DropReport(DropReportAnswer::Unknown),
                DrainStatus::StopDrain(stop_status),
                DrainStatus::StopReport(StopReportAnswer::Unknown),
                DrainStatus::PartitionTransition(transition_status),
                DrainStatus::PartitionTransition(PartitionTransitionDrainStatus::default()),
                DrainStatus::PublicationRehearsal,
            ];
            let failed = messages.failure();
            let release = EntityGateReleaseRequest {
                operation,
                domain: domain.clone(),
                settled_at: if messages.arbitrary.entropy().flag() {
                    Some(messages.number())
                } else {
                    None
                },
            };
            let describe = DescribeIngestorRequest {
                domain,
                name: messages.arbitrary.rule_name(),
                unit: if messages.arbitrary.entropy().flag() {
                    nervix_models::Unit::SINGLE
                } else {
                    nervix_models::Unit::try_instance(u64::from(
                        messages.arbitrary.entropy().byte(),
                    ))
                    .assured("the fixture index fits the execution-unit range")
                },
            };
            let executor = Executor::default();
            runtime.block_on(async {
                round_trip(&executor, EntityGateRequest::CLASS, &gate).await;
                let codec = DuplexCodec::of::<DrainExchange>(&executor);
                round_trip_drain_frame(&codec, DrainExchange).await;
                for watch in [
                    entity,
                    paused,
                    cut,
                    drop_report,
                    stop_drain,
                    stop_report,
                    transition,
                    delivery,
                    rehearsed_records,
                ]
                .into_iter()
                .chain(rehearsed_state)
                {
                    round_trip_drain_frame(&codec, DrainQuestion::Watch(watch)).await;
                }
                round_trip_drain_frame(&codec, cancel).await;
                for status in statuses {
                    for update in [
                        DrainUpdate::Pending(status.clone()),
                        DrainUpdate::Answered(Ok(status)),
                    ] {
                        round_trip_drain_frame(
                            &codec,
                            DrainProgress {
                                coordination: coordination.clone(),
                                update,
                            },
                        )
                        .await;
                    }
                }
                round_trip_drain_frame(
                    &codec,
                    DrainProgress {
                        coordination: coordination.clone(),
                        update: DrainUpdate::Answered(Err(failed)),
                    },
                )
                .await;
                round_trip(&executor, EntityGateReleaseRequest::CLASS, &release).await;
                round_trip(&executor, DescribeIngestorRequest::CLASS, &describe).await;
            });
            assert_no_charge(&executor);
        });
}

async fn round_trip_drain_frame<M: RkyvMessage + Clone + Debug + PartialEq>(
    codec: &DuplexCodec,
    value: M,
) {
    let encoded = codec
        .encode(value.clone())
        .await
        .expect("the drain frame encodes");
    let decoded = codec
        .decode::<M>(encoded.bytes)
        .await
        .expect("the drain frame decodes");
    assert_eq!(value, decoded.item);
}
