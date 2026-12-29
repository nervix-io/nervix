//! Every message of a state change between nodes, through the bounded production wire codec.
//!
//! Layer: test harness.
//! - **Owns.** Bounded current starts, questions, ends and steps of a run, and their full-value
//!   oracles.
//! - **Depends on.** The state change wire contract, the drain exchange's frames, the shared value
//!   generators, the shared damage to a message's bytes and the bounded executor.
//! - **Must not know.** How a node runs a change or what the statement answers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroU64;

use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_execution::Executor;
use nervix_models::{CheckpointLineage, ClusterNodeName, ModelKind};

use super::*;
use crate::{
    DrainExchange, DrainProgress, DrainQuestion, DrainStatus, DrainUpdate, DrainWatch,
    InterconnectDuplexRequest, PoolClass, RemoteOperationSubject,
    backup::capture_properties::{assert_round_trip, malformed::Damage, property_runtime},
};

/// The class whose codec carries the question for a run's end and its answer.
const EXCHANGE: PoolClass = <DrainExchange as InterconnectDuplexRequest>::CLASS;

/// How many visits one generated run is told of at most, and how many keys each of them names.
const GENERATED_VISITS: usize = 3;

fn coordination(arbitrary: &mut Arbitrary<'_>) -> CoordinationIdentity {
    let node = ClusterNodeName::parse(&format!("node-{}", arbitrary.entropy().byte()))
        .assured("a generated decimal suffix makes a valid node name");
    let process_epoch = arbitrary.entropy().any_u64().max(1);
    CoordinationIdentity::new(node, process_epoch, arbitrary.entropy().any_u64())
}

fn digest(arbitrary: &mut Arbitrary<'_>) -> [u8; 32] {
    let mut digest = [0; 32];
    for byte in &mut digest {
        *byte = arbitrary.entropy().byte();
    }
    digest
}

fn position(arbitrary: &mut Arbitrary<'_>) -> Option<BranchKeyPosition> {
    if arbitrary.entropy().flag() {
        Some(arbitrary.branch_key_position())
    } else {
        None
    }
}

fn change(arbitrary: &mut Arbitrary<'_>) -> StateTableChange {
    let target = arbitrary.state_table_target();
    let table = arbitrary.changed_state_table(target.model_kind());
    let condition = if arbitrary.entropy().flag() {
        Some(arbitrary.expression())
    } else {
        None
    };
    let partition_epoch = if arbitrary.entropy().flag() {
        let number = arbitrary.entropy().any_u64();
        NonZeroU64::new(number).map(PartitionEpochNumber::new)
    } else {
        None
    };
    StateTableChange {
        domain: arbitrary.name(),
        target,
        table,
        row_change: arbitrary.state_row_change(),
        condition,
        revision: arbitrary.entropy().any_u64(),
        definition: NodeDefinitionFingerprint::from_digest(digest(arbitrary)),
        partition_epoch,
    }
}

fn visit(arbitrary: &mut Arbitrary<'_>) -> HolderVisit {
    let holder = arbitrary.unit();
    let start = HolderStart {
        lineage: CheckpointLineage::new(arbitrary.entropy().any_u64()),
        sequence: arbitrary.entropy().any_u64(),
    };
    let mut keys = Vec::new();
    for _ in 0..arbitrary.entropy().count(GENERATED_VISITS) {
        let visit = if arbitrary.entropy().flag() {
            KeyVisit::Settled
        } else {
            KeyVisit::Left
        };
        keys.push(VisitedKey {
            position: arbitrary.branch_key_position(),
            fingerprint: BranchKeyFingerprint::new(digest(arbitrary)),
            visit,
        });
    }
    HolderVisit {
        holder,
        start,
        keys,
    }
}

fn confirmed_tables(arbitrary: &mut Arbitrary<'_>) -> Option<ConfirmedBranchTables> {
    if !arbitrary.entropy().flag() {
        return None;
    }
    let mut task = [0; 16];
    for byte in &mut task {
        *byte = arbitrary.entropy().byte();
    }
    let partitions = if arbitrary.entropy().flag() {
        ConfirmedPartitions::Own
    } else {
        ConfirmedPartitions::EachInChange
    };
    Some(ConfirmedBranchTables {
        task: UnitTaskId::new(task),
        partitions,
    })
}

fn scope(arbitrary: &mut Arbitrary<'_>) -> StateChangeScope {
    let after = position(arbitrary);
    if arbitrary.entropy().flag() {
        return StateChangeScope::Misplaced { after };
    }
    let through = position(arbitrary);
    let mut visits = Vec::new();
    for _ in 0..arbitrary.entropy().count(GENERATED_VISITS) {
        visits.push(visit(arbitrary));
    }
    StateChangeScope::Placed {
        after,
        through,
        visits,
        confirmed: confirmed_tables(arbitrary),
    }
}

/// Every way a run ends, with generated positions and every refusal.
fn endings(arbitrary: &mut Arbitrary<'_>) -> Vec<StateChangeRunEnding> {
    let subject = RemoteOperationSubject::entity(
        &arbitrary.name(),
        ModelKind::Deduplicator,
        arbitrary.name::<nervix_models::ModelName>(),
    );
    vec![
        StateChangeRunEnding::Finished,
        StateChangeRunEnding::Visited {
            visit: visit(arbitrary),
            through: position(arbitrary),
        },
        StateChangeRunEnding::Stopped,
        StateChangeRunEnding::Moved {
            revision: arbitrary.entropy().any_u64(),
            after: position(arbitrary),
        },
        StateChangeRunEnding::NodeTurnsOff {
            after: position(arbitrary),
        },
        StateChangeRunEnding::TargetChanged,
        StateChangeRunEnding::Refused(RemoteOperationFailure::rejected(subject.clone())),
        StateChangeRunEnding::Refused(RemoteOperationFailure::unavailable(subject.clone())),
        StateChangeRunEnding::Refused(RemoteOperationFailure::not_ready(subject.clone())),
        StateChangeRunEnding::Refused(RemoteOperationFailure::failed(
            subject,
            "the condition does not compile on this node",
        )),
    ]
}

/// Every message about one generated run.
struct RunMessages {
    start: StartStateChangeRequest,
    responses: Vec<StartStateChangeResponse>,
    steps: Vec<StateChangeRunStepRequest>,
    question: DrainQuestion,
    answers: Vec<DrainProgress>,
}

impl RunMessages {
    fn generated(arbitrary: &mut Arbitrary<'_>) -> Self {
        let run = coordination(arbitrary);
        let start = StartStateChangeRequest {
            run: run.clone(),
            unit: arbitrary.unit(),
            change: change(arbitrary),
            scope: scope(arbitrary),
        };
        let mut steps = Vec::new();
        for step in [StateChangeRunStep::Stop, StateChangeRunStep::Release] {
            steps.push(StateChangeRunStepRequest {
                run: run.clone(),
                step,
            });
        }
        let asked = coordination(arbitrary);
        let question = DrainQuestion::Watch(DrainWatch::StateChange(StateChangeRunRequest {
            coordination: asked.clone(),
            run,
            domain: start.change.domain.clone(),
        }));
        let answered = |answer| DrainProgress {
            coordination: asked.clone(),
            update: DrainUpdate::Answered(Ok(DrainStatus::StateChange(answer))),
        };
        let mut answers = vec![answered(StateChangeRunAnswer::Unknown)];
        for ending in endings(arbitrary) {
            answers.push(answered(StateChangeRunAnswer::Ended(StateChangeRunEnd {
                counts: arbitrary.state_change_counts(),
                failed: arbitrary.failed_branch_changes(),
                confirmed: confirmed_tables(arbitrary),
                ending,
            })));
        }
        Self {
            start,
            responses: vec![
                StartStateChangeResponse::Started,
                StartStateChangeResponse::Overtaken,
                StartStateChangeResponse::TurnsOff,
            ],
            steps,
            question,
            answers,
        }
    }
}

#[test]
fn bolero_state_change_messages_round_trip() {
    let runtime = property_runtime();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(2048)
        .for_each(|bytes: &[u8]| {
            runtime.block_on(async {
                let executor = Executor::default();
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let messages = RunMessages::generated(&mut arbitrary);
                assert_round_trip(&executor, StartStateChangeRequest::CLASS, messages.start).await;
                for response in messages.responses {
                    nervix_primitives::task::consume_budget().await;
                    assert_round_trip(&executor, StartStateChangeRequest::CLASS, response).await;
                }
                for step in messages.steps {
                    nervix_primitives::task::consume_budget().await;
                    assert_round_trip(&executor, StateChangeRunStepRequest::CLASS, step).await;
                }
                assert_round_trip(&executor, EXCHANGE, messages.question).await;
                for answer in messages.answers {
                    nervix_primitives::task::consume_budget().await;
                    assert_round_trip(&executor, EXCHANGE, answer).await;
                }
            });
        });
}

/// One generated run and the damage done to the bytes of each of its messages.
#[derive(Debug, bolero::TypeGenerator)]
struct DamagedRun {
    damage: Damage,
    generated: [u8; 512],
}

#[test]
fn bolero_state_change_messages_refuse_damage_or_round_trip() {
    let runtime = property_runtime();
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .with_type::<DamagedRun>()
        .for_each(|DamagedRun { damage, generated }| {
            runtime.block_on(async {
                let executor = Executor::default();
                let mut arbitrary = Arbitrary::new(generated, Domain::Vocabulary);
                let messages = RunMessages::generated(&mut arbitrary);
                damage
                    .check(&executor, StartStateChangeRequest::CLASS, messages.start)
                    .await;
                for response in messages.responses {
                    nervix_primitives::task::consume_budget().await;
                    damage
                        .check(&executor, StartStateChangeRequest::CLASS, response)
                        .await;
                }
                for step in messages.steps {
                    nervix_primitives::task::consume_budget().await;
                    damage
                        .check(&executor, StateChangeRunStepRequest::CLASS, step)
                        .await;
                }
                damage.check(&executor, EXCHANGE, messages.question).await;
                for answer in messages.answers {
                    nervix_primitives::task::consume_budget().await;
                    damage.check(&executor, EXCHANGE, answer).await;
                }
            });
        });
}

/// The largest end a run can report fits a frame of the drain exchange, which every drain question
/// between two nodes shares: a frame that does not fit would end the other questions too.
#[test]
fn the_largest_run_end_fits_one_exchange_frame() {
    let runtime = property_runtime();
    runtime.block_on(async {
        let executor = Executor::default();
        let mut failed = FailedBranchChanges::default();
        for index in 0..=FailedBranchChanges::MAX_SHOWN {
            let index = u8::try_from(index).assured("the report names at most a hundred branches");
            failed.add(nervix_models::FailedBranchChange {
                unit: Unit::partition(u32::MAX),
                branch: Some(BranchKeyFingerprint::new([index; 32])),
                failure: nervix_models::StateChangeFailure::ConditionFailed,
            });
        }
        assert_eq!(failed.not_shown(), 1);
        for position_bytes in [8_usize, 512_usize] {
            let mut keys = Vec::new();
            let mut used_bytes = 0usize;
            for index in 0..VISITED_KEYS_MAX {
                let mut fingerprint = [u8::MAX; 32];
                let index = u64::try_from(index).assured("a page of keys is counted in u64");
                fingerprint[..8].copy_from_slice(&index.to_be_bytes());
                let mut pos = vec![u8::MAX; position_bytes];
                pos[..8].copy_from_slice(&index.to_be_bytes());
                let next_bytes = used_bytes
                    .checked_add(VisitedKey::archived_bytes(pos.len()))
                    .assured("test budget fits usize");
                let frame_bytes = next_bytes
                    .checked_add(pos.len())
                    .assured("test budget fits usize");
                if !keys.is_empty() && frame_bytes > VISITED_BYTES_MAX {
                    break;
                }
                used_bytes = next_bytes;
                keys.push(VisitedKey {
                    position: BranchKeyPosition::new(pos),
                    fingerprint: BranchKeyFingerprint::new(fingerprint),
                    visit: KeyVisit::Settled,
                });
            }
            let through = keys.last().map(|key| key.position.clone());
            let progress = DrainProgress {
                coordination: CoordinationIdentity::new(
                    ClusterNodeName::parse(&"n".repeat(63)).assured("a long literal node name"),
                    u64::MAX,
                    u64::MAX,
                ),
                update: DrainUpdate::Answered(Ok(DrainStatus::StateChange(
                    StateChangeRunAnswer::Ended(StateChangeRunEnd {
                        counts: StateChangeCounts {
                            branches_examined: u64::MAX,
                            branches_changed: u64::MAX,
                            rows_changed: u64::MAX,
                            rows_in_flight: u64::MAX,
                        },
                        failed: failed.clone(),
                        confirmed: Some(ConfirmedBranchTables {
                            task: UnitTaskId::new([u8::MAX; 16]),
                            partitions: ConfirmedPartitions::EachInChange,
                        }),
                        ending: StateChangeRunEnding::Visited {
                            visit: HolderVisit {
                                holder: Unit::partition(u32::MAX),
                                start: HolderStart {
                                    lineage: CheckpointLineage::new(u64::MAX),
                                    sequence: u64::MAX,
                                },
                                keys,
                            },
                            through,
                        },
                    }),
                ))),
            };
            assert_round_trip(&executor, EXCHANGE, progress).await;
        }
    });
}
