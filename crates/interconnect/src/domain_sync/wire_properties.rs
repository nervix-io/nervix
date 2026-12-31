//! A `SYNC`'s two questions between servers and their readings, as the drain exchange carries
//! them, through the bounded production wire codec.
//!
//! Layer: test harness.
//! - **Owns.** Bounded current unit sync questions of every level to a unit's only owner and to one
//!   of the servers that all run it, unit copy questions, readings of every wait, every settling
//!   answer and refusal, their full-value oracles, and the damage done to each encoded message.
//! - **Depends on.** The sync wire contracts, the drain exchange's frames, typed identities and
//!   the bounded executor.
//! - **Must not know.** How a server saves or copies a unit, or how the statement judges it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, num::NonZeroU32};

use meticulous::ResultExt as _;
use nervix_execution::Executor;
use nervix_models::{
    CheckpointLineage, ClusterNodeName, InferencerModelFingerprint, ModelKind, ModelName, NodeRef,
    OwnershipStateComponent, SchemaFingerprint, Unit, WasmStateGeneration,
};

use super::*;
use crate::{
    DrainExchange, DrainProgress, DrainQuestion, DrainStatus, DrainUpdate, DrainWatch,
    InterconnectDuplexRequest, PoolClass, RemoteOperationFailure, RemoteOperationSubject,
    backup::capture_properties::{assert_round_trip, malformed::Damage, property_runtime},
};

const CLASS: PoolClass = <DrainExchange as InterconnectDuplexRequest>::CLASS;

const ENTITY_KINDS: [ModelKind; 4] = [
    ModelKind::Parametrizer,
    ModelKind::Relay,
    ModelKind::Ingestor,
    ModelKind::WindowProcessor,
];

/// The states a wait can name: every state a replica copies.
const COPIED_STATES: [OwnershipStateComponent; 10] = [
    OwnershipStateComponent::BranchAggregated,
    OwnershipStateComponent::BranchLifecycle,
    OwnershipStateComponent::Deduplicator,
    OwnershipStateComponent::KafkaOffsets,
    OwnershipStateComponent::MaterializedRelay,
    OwnershipStateComponent::WasmProcessor,
    OwnershipStateComponent::WindowProcessor,
    OwnershipStateComponent::Inferencer,
    OwnershipStateComponent::ReordererRows,
    OwnershipStateComponent::CorrelatorRecords,
];

#[derive(Debug, bolero::TypeGenerator)]
struct SyncWireCase {
    node: u16,
    epoch: u64,
    fence: u64,
    entity: u8,
    unit: u32,
    lineage: u64,
    replicas: u32,
    /// Which states a mark or a wait names, one bit for each.
    states: u16,
    numbers: [u64; COPIED_STATES.len()],
    cursor: [u64; 2],
    schema: [u8; 32],
    model: [u8; 32],
}

impl SyncWireCase {
    fn coordination(&self) -> CoordinationIdentity {
        CoordinationIdentity::new(self.server(0), self.epoch.max(1), self.fence)
    }

    fn server(&self, index: u32) -> ClusterNodeName {
        ClusterNodeName::parse(&format!("node-{}-{index}", self.node))
            .assured("generated decimal suffixes make a valid node name")
    }

    fn domain(&self) -> DomainName {
        DomainName::parse(&format!("synced_{}", self.node))
            .assured("a generated decimal suffix makes a valid domain name")
    }

    /// The units a question can name: the only one of an entity without partitions, a partition
    /// and an instance.
    fn units(&self) -> [NodeUnitRef; 3] {
        let kind = ENTITY_KINDS[usize::from(self.entity) % ENTITY_KINDS.len()];
        let name = ModelName::parse(&format!("entity_{}", self.entity))
            .assured("a generated decimal suffix makes a valid model name");
        let node = NodeRef::new(kind, name);
        [
            NodeUnitRef::new(node.clone(), Unit::SINGLE),
            NodeUnitRef::new(node.clone(), Unit::partition(self.unit)),
            NodeUnitRef::new(
                node,
                Unit::try_instance(u64::from(self.unit))
                    .assured("a 32-bit instance index is within the instance range"),
            ),
        ]
    }

    fn levels(&self) -> [PartitionSyncLevel; 4] {
        [
            PartitionSyncLevel::Durable { replicas: 0 },
            PartitionSyncLevel::Durable {
                replicas: self.replicas,
            },
            PartitionSyncLevel::InMemory {
                replicas: NonZeroU32::MIN,
            },
            PartitionSyncLevel::InMemory {
                replicas: NonZeroU32::new(self.replicas).unwrap_or(NonZeroU32::MAX),
            },
        ]
    }

    /// The ways in which a server can own the unit it is asked about.
    fn ownerships(&self) -> [PartitionOwnership; 2] {
        [
            PartitionOwnership::OneServer {
                lineage: CheckpointLineage::new(self.lineage),
            },
            PartitionOwnership::EveryServer,
        ]
    }

    /// Those of `choices` this case selects.
    fn selected<Choice>(&self, choices: [Choice; COPIED_STATES.len()]) -> Vec<Choice> {
        choices
            .into_iter()
            .enumerate()
            .filter(|(bit, _)| self.states & (1 << bit) != 0)
            .map(|(_, selected)| selected)
            .collect()
    }

    /// The states a mark can name, each laid out as this case says.
    fn marked_states(&self) -> [RuntimeState; COPIED_STATES.len()] {
        let schema = SchemaFingerprint::from_digest(self.schema);
        [
            RuntimeState::BranchAggregated,
            RuntimeState::BranchLru { schema },
            RuntimeState::Deduplicator { schema },
            RuntimeState::KafkaOffset,
            RuntimeState::MaterializedRelay { schema },
            RuntimeState::WasmProcessor {
                schema,
                generation: WasmStateGeneration::FIRST,
            },
            RuntimeState::WindowProcessor { schema },
            RuntimeState::Inferencer {
                schema,
                model: InferencerModelFingerprint::from_digest(self.model),
            },
            RuntimeState::Reorderer { schema },
            RuntimeState::Correlator { schema },
        ]
    }

    fn waits(&self) -> [SyncWait; 6] {
        let states: BTreeSet<_> = self.selected(COPIED_STATES).into_iter().collect();
        [
            SyncWait::NoOwner,
            SyncWait::Owner,
            SyncWait::Save {
                states: states.clone(),
            },
            SyncWait::Capacity { states },
            SyncWait::Servers {
                assigned: self.replicas,
            },
            SyncWait::Replicas {
                nodes: (1..=2).map(|index| self.server(index)).collect(),
            },
        ]
    }

    /// The marks of a unit that keeps state per branch and of one that does not.
    fn marks(&self) -> [UnitCopyMarks; 2] {
        let lineage = CheckpointLineage::new(self.lineage);
        let states: Vec<_> = self
            .selected(self.marked_states())
            .into_iter()
            .zip(self.numbers)
            .map(|(state, number)| StateMark {
                state,
                revision: CheckpointRevision::new(lineage, number),
            })
            .collect();
        let [epoch, sequence] = self.cursor;
        [
            UnitCopyMarks {
                states: states.clone(),
                branches: None,
            },
            UnitCopyMarks {
                states,
                branches: Some(BranchCheckpointCursor { epoch, sequence }),
            },
        ]
    }

    /// Every question of this case.
    fn questions(&self) -> Vec<DrainQuestion> {
        let mut questions = Vec::new();
        for unit in self.units() {
            for ownership in self.ownerships() {
                for level in self.levels() {
                    questions.push(DrainQuestion::Watch(DrainWatch::UnitSync(
                        UnitSyncRequest {
                            coordination: self.coordination(),
                            domain: self.domain(),
                            unit: unit.clone(),
                            ownership,
                            level,
                        },
                    )));
                }
            }
            for marks in self.marks() {
                for durable in [false, true] {
                    questions.push(DrainQuestion::Watch(DrainWatch::UnitCopy(
                        UnitCopyRequest {
                            coordination: self.coordination(),
                            domain: self.domain(),
                            unit: unit.clone(),
                            durable,
                            marks: marks.clone(),
                        },
                    )));
                }
            }
        }
        questions
    }

    /// Every reading, settling answer and refusal of this case.
    fn updates(&self) -> Vec<DrainProgress> {
        let mut updates = Vec::new();
        for confirmed in [0, self.replicas, u32::MAX] {
            for waiting_for in self.waits() {
                updates.push(DrainUpdate::Pending(DrainStatus::UnitSync(
                    UnitSyncStatus::Waiting {
                        confirmed,
                        waiting_for,
                    },
                )));
            }
            updates.push(DrainUpdate::Pending(DrainStatus::UnitSync(
                UnitSyncStatus::Reached { confirmed },
            )));
        }
        updates.push(DrainUpdate::Answered(Ok(DrainStatus::UnitSync(
            UnitSyncStatus::SaveFailed,
        ))));
        for reading in [UnitCopyStatus::Behind, UnitCopyStatus::Held] {
            updates.push(DrainUpdate::Pending(DrainStatus::UnitCopy(reading)));
        }
        let subject = RemoteOperationSubject::domain(&self.domain());
        for refused in [
            RemoteOperationFailure::rejected(subject.clone()),
            RemoteOperationFailure::unavailable(subject.clone()),
            RemoteOperationFailure::not_ready(subject.clone()),
            RemoteOperationFailure::failed(
                subject,
                "this node's store failed a write and takes none after it".to_string(),
            ),
        ] {
            updates.push(DrainUpdate::Answered(Err(refused)));
        }
        updates
            .into_iter()
            .map(|update| DrainProgress {
                coordination: self.coordination(),
                update,
            })
            .collect()
    }
}

#[test]
fn bolero_unit_sync_messages_round_trip() {
    let runtime = property_runtime();
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .with_type::<SyncWireCase>()
        .for_each(|case| {
            runtime.block_on(async {
                let executor = Executor::default();
                for question in case.questions() {
                    nervix_primitives::task::consume_budget().await;
                    assert_round_trip(&executor, CLASS, question).await;
                }
                for update in case.updates() {
                    nervix_primitives::task::consume_budget().await;
                    assert_round_trip(&executor, CLASS, update).await;
                }
            });
        });
}

#[derive(Debug, bolero::TypeGenerator)]
struct DamagedSyncCase {
    sync: SyncWireCase,
    damage: Damage,
}

#[test]
fn bolero_unit_sync_messages_refuse_damage_or_round_trip() {
    let runtime = property_runtime();
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .with_type::<DamagedSyncCase>()
        .for_each(|case| {
            runtime.block_on(async {
                let DamagedSyncCase { sync, damage } = case;
                let executor = Executor::default();
                for question in sync.questions() {
                    nervix_primitives::task::consume_budget().await;
                    damage.check(&executor, CLASS, question).await;
                }
                for update in sync.updates() {
                    nervix_primitives::task::consume_budget().await;
                    damage.check(&executor, CLASS, update).await;
                }
            });
        });
}
