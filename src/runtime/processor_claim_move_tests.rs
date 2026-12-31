//! Owner tests and Shuttle verification for key claims racing a planned move of a holding unit.
//!
//! Layer: test harness.
//! - **Owns.** Owner tests for a frozen holding unit releasing a key without firing its due timer
//!   or clobbering its captured checkpoint, for calling off that move and thawing, for a restored
//!   misplaced branch resting until its claimant confirms taken/absent (and waking without timers
//!   when an in-flight claim settles absent), and a Shuttle check over the production unit loop
//!   where a claim races drain, freeze, capture, and next-owner start.
//! - **Depends on.** The timed window fixture, production `run_processor_node_runtime`,
//!   `EntityGate`, `PartitionTransitionRequest::ClaimStatus`, `RestedTakeoverChecks`, and the
//!   server Shuttle runner.
//! - **Must not know.** Consensus or network framing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU16};

use nervix_branches::BranchSnapshotEntry;
use nervix_interconnect::{
    EntityDrainRequest, EntityDrainStep, EntityGatePurpose, PartitionClaimOutcome,
    PartitionForgetConfirmation, PartitionKeyOfferEnd, PartitionReleaseTime,
    RemoteOperationFailure, RemoteOperationSubject,
};
use nervix_models::{
    CheckpointLineage, DataPlaneSettingOverrides, DataPlaneSettings, DomainNodeRef,
    EntityGateTargets, NodeUnitRef, ParametrizerPartitionEpoch, ParametrizerPartitions,
    PartitionEpochNumber, ResolvedParametrization, ResolvedParametrizerPartitions, ScheduledDomain,
    SchemaFingerprint,
};
use nervix_primitives::sync::mpsc;

use super::{
    handover::{TWO_YEARS, WindowOutput, coordination, due_at, opened_at},
    *,
};
use crate::runtime::{
    ExecutionRevision,
    branch_lru_state::encode_branch_lru_snapshot,
    partition_claims::UnitPartitionTransition,
    partition_holdings::HolderReply,
    processor_branch_task::run_processor_node_runtime,
    processor_partition_moves::{HolderKeyRequest, HolderStep, OfferedKey},
    test_fixtures::{
        install_committed_test_domain_revision, place_test_units, scheduled_model,
        scheduled_unit_without_reads,
    },
};

/// The holding partition under four partitions (`beta`, `zeta`, `gamma`).
const HOLDER: Unit = Unit::partition(1);
/// The claimant partition under eight partitions (`beta`, `zeta`).
const CLAIMANT: Unit = Unit::partition(5);
const FORMER_PARTITIONS: NonZeroU16 = nonzero_ext::nonzero!(4u16);
const PARTITIONS: NonZeroU16 = nonzero_ext::nonzero!(8u16);
/// Ten years so periodic snapshots and expiry scans never fire under Shuttle.
const NEVER: Duration = Duration::from_secs(10 * 365 * 86_400);

fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).assured("the fixture key has one tenant field")
}

fn transition_for(unit: Unit, former: NonZeroU16, current: NonZeroU16) -> UnitPartitionTransition {
    UnitPartitionTransition {
        parametrizer: named::<ParametrizerName>("by_tenant"),
        epoch: PartitionEpochNumber::FIRST.next(),
        current: RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(current)),
        previous: RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(former)),
        holding: Default::default(),
        unit,
    }
}

fn shuttle_safe_runtime() -> Runtime {
    let mut settings = RuntimeSettings::resolve(Some(NEVER), None)
        .assured("a ten-year snapshot interval is positive");
    settings.data_plane = DataPlaneSettings::resolve(DataPlaneSettingOverrides {
        branch_expiration_scan: Some(NEVER),
        state_publication_interval: Some(NEVER),
        ..Default::default()
    })
    .assured("ten-year scan and publication intervals are positive");
    Runtime::with_environment(RuntimeEnvironment::transient(Executor::default()), settings)
        .verified("a transient runtime opens without disk I/O")
}

/// One live unit spawned over the production `run_processor_node_runtime` loop and registered in
/// the domain's `node_tasks` so in-process partition transition requests reach it directly.
struct RunningUnit {
    commands: mpsc::Sender<ProcessorNodeCommand>,
    course: watch::Sender<UnitCourse>,
    restore: watch::Receiver<UnitRestore>,
    shutdown: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl RunningUnit {
    async fn wait_restored(&mut self) {
        while *self.restore.borrow() != UnitRestore::Finished {
            nervix_primitives::task::consume_budget().await;
            self.restore
                .changed()
                .await
                .assured("the unit publishes its finished restore before ending");
        }
    }

    async fn checkpoint(&self) -> PersistedRuntimeStateEntry {
        ScheduledNodeTask::checkpoint_via(&self.commands, UnitCheckpointPurpose::BackupCut)
            .await
            .assured("the running unit answers its checkpoint")
    }

    async fn capture_handoff(&self) -> PersistedRuntimeStateEntry {
        ScheduledNodeTask::checkpoint_via(
            &self.commands,
            UnitCheckpointPurpose::OwnershipHandoff {
                coordination: nervix_models::GateOperation::Coordination(coordination()),
            },
        )
        .await
        .assured("the running unit answers its ownership handoff checkpoint")
    }

    async fn answer_claimant<T>(
        &self,
        key: &BranchKey,
        step: impl FnOnce(HolderReply<T>) -> HolderStep,
    ) -> Result<T, RemoteOperationFailure> {
        let (reply, answer) = HolderReply::channel();
        let request = HolderKeyRequest {
            epoch: PartitionEpochNumber::FIRST.next(),
            claimant: CLAIMANT,
            key: Some(key.clone()),
            step: step(reply),
        };
        self.commands
            .send(ProcessorNodeCommand::PartitionKey(request))
            .await
            .assured("the running unit accepts a holder step");
        answer
            .await
            .assured("the running unit answers its holder step")
    }

    fn put_on_course(&self, course: UnitCourse) {
        self.course.send_replace(course);
    }

    async fn stop(mut self) {
        self.shutdown.send_replace(true);
        if let Some(task) = self.task.take() {
            task.await.assured("the unit task stops cleanly");
        }
    }
}

/// Two repartitioned window units (`HOLDER` and `CLAIMANT`) running over the production unit loop
/// on one in-memory `Runtime` and writing to a shared `WindowOutput` relay.
struct MovingWindowUnits {
    runtime: Runtime,
    domain: DomainName,
    base_fixture: OpenWindowFixture,
    former_partitions: NonZeroU16,
    current_partitions: NonZeroU16,
    output: Option<WindowOutput>,
    holder_partition: TestBranchPartition,
    claimant_partition: TestBranchPartition,
}

impl MovingWindowUnits {
    fn open(initial_time: Timestamp) -> Self {
        Self::open_with(
            initial_time,
            FORMER_PARTITIONS,
            PARTITIONS,
            HOLDER,
            CLAIMANT,
        )
    }

    fn open_with(
        initial_time: Timestamp,
        former_partitions: NonZeroU16,
        current_partitions: NonZeroU16,
        holder: Unit,
        claimant: Unit,
    ) -> Self {
        let runtime = shuttle_safe_runtime();
        let domain = domain("claimed_move");
        install_unpaced_test_domain(&runtime, &domain);
        let mut base_fixture = OpenWindowFixture::timed(TWO_YEARS);
        base_fixture.template.parametrizer = Some(named("by_tenant"));
        base_fixture.template.branch_ttl = Some(NEVER);
        publish_state_identity(
            &runtime,
            &domain,
            ModelKind::WindowProcessor,
            base_fixture.processor.clone(),
        );
        runtime
            .domain_clock_lifecycle(&domain)
            .assured("the test installed the domain clock")
            .hold(initial_time);
        let output = base_fixture.build_output(&runtime, &domain);

        let parametrizer = named::<ParametrizerName>("by_tenant");
        let key_schema = nervix_models::CreateSchema {
            labels: Default::default(),
            name: named("tenant_key"),
            fields: vec![nervix_models::SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        };
        let node = named::<ClusterNodeName>("node-1");
        let declared = scheduled_model(nervix_models::Model::Parametrizer(
            nervix_models::CreateParametrizer {
                labels: Default::default(),
                name: parametrizer.clone(),
                schema: key_schema.name.clone(),
                ttl: "1h".to_string(),
                partitions: ParametrizerPartitions::Direct(current_partitions),
                max_branches: nonzero_ext::nonzero!(1024u64),
            },
        ))
        .with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
            parametrizer.clone(),
            key_schema.clone(),
            ResolvedParametrizerPartitions::Direct(current_partitions),
        )))
        .placed_on(Some(node.clone()), vec![node.clone()]);
        let epoch = ParametrizerPartitionEpoch::changed(
            None,
            ResolvedParametrizerPartitions::Direct(former_partitions),
            ResolvedParametrizerPartitions::Direct(current_partitions),
        );
        let scheduled = ScheduledDomain::new(
            domain.clone(),
            vec![
                scheduled_model(nervix_models::Model::Schema(key_schema)),
                declared,
            ],
            Vec::new(),
        )
        .with_partition_epochs(BTreeMap::from([(parametrizer.clone(), epoch)]));
        let mut revision = ExecutionRevision::from_scheduled(&scheduled)
            .assured("the repartitioned schedule is complete");
        let mut units: Vec<Unit> = (0..u32::from(current_partitions.get()))
            .map(Unit::partition)
            .collect();
        if !units.contains(&holder) {
            units.push(holder);
        }
        place_test_units(
            &mut revision,
            &base_fixture.template.owner.node,
            units.clone(),
            &node,
        );
        place_test_units(
            &mut revision,
            &NodeRef::new(ModelKind::Parametrizer, ModelName::from(&parametrizer)),
            units,
            &node,
        );
        install_committed_test_domain_revision(&runtime, &domain, revision, base_fixture.routing());
        for unit in [holder, claimant] {
            runtime.publish_unit_state_assignment(
                DomainNodeUnitRef::new(
                    DomainNodeRef::node_in(
                        domain.clone(),
                        ModelKind::WindowProcessor,
                        base_fixture.processor.clone(),
                    ),
                    unit,
                ),
                ScheduledStateAssignment {
                    identity: ScheduledStateIdentity {
                        schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                        inferencer_model: None,
                        wasm_state_generations: None,
                    },
                    checkpoint_owners: None,
                    checkpoint_lineage: CheckpointLineage::new(0),
                },
            );
        }
        let holder_partition = runtime.install_test_owned_branch_partition_in_transition(
            &domain,
            transition_for(holder, former_partitions, current_partitions),
            node.clone(),
        );
        let claimant_partition = runtime.install_test_owned_branch_partition_in_transition(
            &domain,
            transition_for(claimant, former_partitions, current_partitions),
            node,
        );
        Self {
            runtime,
            domain,
            base_fixture,
            former_partitions,
            current_partitions,
            output: Some(output),
            holder_partition,
            claimant_partition,
        }
    }

    fn fixture_for(&self, unit: Unit) -> OpenWindowFixture {
        let mut fixture = OpenWindowFixture::timed(TWO_YEARS);
        let transition = transition_for(unit, self.former_partitions, self.current_partitions);
        fixture.template.parametrizer = Some(named("by_tenant"));
        fixture.template.branch_ttl = Some(NEVER);
        fixture.template.relays = self.base_fixture.template.relays.clone();
        fixture.template.owner = NodeUnitRef::new(fixture.template.owner.node.clone(), unit);
        fixture.template.partition_transition = Some(transition);
        fixture
    }

    fn clock(&self) -> DomainClockLifecycle {
        self.runtime
            .domain_clock_lifecycle(&self.domain)
            .assured("the fixture installed its domain clock")
    }

    fn unit_ref(&self, unit: Unit) -> NodeUnitRef {
        NodeUnitRef::new(self.base_fixture.template.owner.node.clone(), unit)
    }

    async fn seed_unit_state(&self, unit: Unit, lsm: u64, branches: &[OpenBranch]) {
        let fixture = self.fixture_for(unit);
        let mut entries = Vec::with_capacity(branches.len());
        for branch in branches {
            let payload = fixture
                .open_window(self.runtime.executor(), 1, branch)
                .await;
            let entry = PersistedRuntimeStateEntry {
                lineage: CheckpointLineage::new(0),
                lsm: 1,
                payload,
            };
            self.runtime
                .resumed_window_processor_state(
                    fixture.window_placement(&self.runtime, &self.domain, &branch.key),
                    Some(entry),
                )
                .assured("the fixture installs the branch window snapshot");
            entries.push(BranchSnapshotEntry {
                key: branch.key.clone(),
                last_ingestion: opened_at(),
                incarnation: branch.incarnation,
                wasm: nervix_models::BranchWasmStates::none(),
                claimed_in: None,
            });
        }
        let lifecycle_payload =
            encode_branch_lru_snapshot(&entries, None).assured("the fixture lifecycle encodes");
        let lifecycle_placement =
            branch_lru_placement(&self.runtime, &self.domain, &fixture.template)
                .assured("the fixture lifecycle is placed");
        self.runtime
            .replicated_branch_lifecycle(&lifecycle_placement)
            .publish(PersistedRuntimeStateEntry {
                lineage: CheckpointLineage::new(0),
                lsm,
                payload: lifecycle_payload,
            });
    }

    fn start_unit(&self, unit: Unit, input: &RelayBroadcast<RelayRecordBatch>) -> RunningUnit {
        let fixture = self.fixture_for(unit);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (commands, command_rx) = mpsc::channel(4);
        let (reads, read_rx) =
            mpsc::channel(crate::runtime::processor_branch_task::PROCESSOR_UNIT_READ_CAPACITY);
        let (course, course_rx) = watch::channel(UnitCourse::RunsOn);
        let (tenure, tenure_rx) = watch::channel(UnitTenure::Stays);
        let (restore_tx, restore) = watch::channel(UnitRestore::Pending);
        let mut context = ProcessorRuntimeContext::new(self.runtime.clone(), self.domain.clone());
        context.course = course_rx;
        context.tenure = tenure_rx;
        let task = nervix_primitives::task::spawn(run_processor_node_runtime(
            context,
            fixture.template.clone(),
            vec![(
                fixture.input_relay.clone(),
                RelayRuntimeFanIn::new(input.new_receiver()),
            )],
            shutdown_rx,
            ProcessorNodeChannels {
                commands: command_rx,
                reads: read_rx,
                claim_reports: Some(commands.clone()),
                restore: restore_tx,
            },
            Vec::new(),
            NEVER,
        ));
        let owner = fixture.template.owner.clone();
        let placeholder = nervix_primitives::task::spawn(async {});
        let scheduled = ScheduledNodeTask {
            commands: commands.clone(),
            reads,
            restore: restore.clone(),
            change_turn: crate::runtime::state_change::ChangeTurn::of_new_task(),
            claim_turn: crate::runtime::partition_holdings::ClaimStepTurn::default(),
            course: course.clone(),
            tenure,
            task: placeholder,
        };
        self.runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the fixture installed the domain execution")
            .node_tasks
            .insert(owner, scheduled);
        RunningUnit {
            commands,
            course,
            restore,
            shutdown,
            task: Some(task),
        }
    }

    async fn freeze_unit(&self, unit: Unit) {
        let deadline = Instant::now()
            .checked_add(TWO_YEARS)
            .assured("the monotonic clock represents two years ahead");
        self.runtime
            .engage_entity_gate_operation(
                &nervix_models::GateOperation::Coordination(coordination()),
                &self.domain,
                &[],
                &EntityGateTargets::Units(vec![self.unit_ref(unit)]),
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline,
                    reason: "the test freezes the moving holding unit",
                },
            )
            .await
            .assured("the runtime holds the unit");
        let held = self
            .runtime
            .entity_drain(&EntityDrainRequest {
                coordination: coordination(),
                operation: nervix_models::GateOperation::Coordination(coordination()),
                domain: self.domain.clone(),
                step: EntityDrainStep::Settle,
            })
            .assured("the runtime keeps the unit hold");
        let settled = self
            .runtime
            .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
            .await
            .assured("the drain settles");
        assert!(settled.is_drained(), "the holding unit drains cleanly");
    }

    async fn lift_freeze(&self) {
        self.runtime
            .release_entity_gate_operation(
                &nervix_models::GateOperation::Coordination(coordination()),
                &self.domain,
            )
            .await
            .assured("the runtime releases the unit hold");
    }

    async fn window_snapshot_lsm(&self, unit: Unit, key: &BranchKey) -> u64 {
        let fixture = self.fixture_for(unit);
        self.runtime
            .replicated_window_processor_state(fixture.window_placement(
                &self.runtime,
                &self.domain,
                &Some(key.clone()),
            ))
            .assured("the window state is placed")
            .latest_snapshot(self.runtime.executor())
            .await
            .assured("the window snapshot encodes")
            .lsm
    }

    #[cfg(feature = "shuttle")]
    async fn window_snapshot_entry(
        &self,
        unit: Unit,
        key: &BranchKey,
    ) -> PersistedRuntimeStateEntry {
        let fixture = self.fixture_for(unit);
        self.runtime
            .replicated_window_processor_state(fixture.window_placement(
                &self.runtime,
                &self.domain,
                &Some(key.clone()),
            ))
            .assured("the window state is placed")
            .latest_snapshot(self.runtime.executor())
            .await
            .assured("the window snapshot encodes")
    }

    async fn take_results(&mut self) -> Vec<(Option<BranchKey>, RuntimeValue)> {
        self.output
            .take()
            .assured("the fixture takes results once")
            .close_by_branch()
            .await
    }
}

/// A release arriving while the holding unit is frozen suppresses the due timer on the frozen
/// holder and leaves the captured checkpoint revision intact so an unfetched move capture cannot
/// be overwritten.
#[nervix_primitives::test]
async fn a_frozen_holders_release_suppresses_a_due_timer_and_preserves_its_captured_checkpoint() {
    let mut cluster = MovingWindowUnits::open(opened_at());
    let beta = tenant("beta");
    let gamma = tenant("gamma");
    cluster
        .holder_partition
        .replace(1, [(beta.clone(), 3), (gamma.clone(), 4)]);
    cluster
        .seed_unit_state(
            HOLDER,
            5,
            &[
                OpenBranch {
                    key: Some(beta.clone()),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: Some(gamma.clone()),
                    incarnation: 4,
                    latency: 20,
                },
            ],
        )
        .await;
    let holder_input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let mut holder = cluster.start_unit(HOLDER, &holder_input);
    holder.wait_restored().await;

    cluster.freeze_unit(HOLDER).await;
    let _captured_lifecycle = holder.capture_handoff().await;
    let captured_lsm = cluster.window_snapshot_lsm(HOLDER, &beta).await;

    // Window falls due while HOLDER is frozen.
    cluster.clock().hold(due_at());
    let released = holder
        .answer_claimant(&beta, |reply| HolderStep::Release {
            time: PartitionReleaseTime::WorkFinished,
            reply,
        })
        .await;
    assert!(
        matches!(released, Ok(PartitionClaimOutcome::Released { .. })),
        "a frozen holder still answers a release: {released:?}"
    );
    let after_release_lsm = cluster.window_snapshot_lsm(HOLDER, &beta).await;
    assert_eq!(
        after_release_lsm, captured_lsm,
        "releasing a frozen branch must not overwrite the unfetched capture revision"
    );

    holder.put_on_course(UnitCourse::HandedOver);
    holder.stop().await;
    cluster.lift_freeze().await;
    let results = cluster.take_results().await;
    assert!(
        results.is_empty(),
        "neither the frozen release nor the handed-over unit may emit a due result: {results:?}"
    );
}

/// When a planned move is called off after a frozen release, the released key stays quiet on thaw,
/// unclaimed keys wake and send their due result once, and the claimant's forget succeeds once
/// thawed.
#[nervix_primitives::test]
async fn a_called_off_move_keeps_a_released_key_quiet_and_lets_unclaimed_keys_send() {
    let mut cluster = MovingWindowUnits::open(opened_at());
    let beta = tenant("beta");
    let gamma = tenant("gamma");
    cluster
        .holder_partition
        .replace(1, [(beta.clone(), 3), (gamma.clone(), 4)]);
    cluster
        .seed_unit_state(
            HOLDER,
            5,
            &[
                OpenBranch {
                    key: Some(beta.clone()),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: Some(gamma.clone()),
                    incarnation: 4,
                    latency: 20,
                },
            ],
        )
        .await;
    let holder_input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let mut holder = cluster.start_unit(HOLDER, &holder_input);
    holder.wait_restored().await;

    cluster.freeze_unit(HOLDER).await;
    let _captured_lifecycle = holder.capture_handoff().await;
    cluster.clock().hold(due_at());

    let released = holder
        .answer_claimant(&beta, |reply| HolderStep::Release {
            time: PartitionReleaseTime::WorkFinished,
            reply,
        })
        .await;
    assert!(
        matches!(released, Ok(PartitionClaimOutcome::Released { .. })),
        "a frozen holder answers release: {released:?}"
    );

    // Call off the move: HOLDER thaws and stays on RunsOn.
    cluster.lift_freeze().await;
    let forgotten = holder
        .answer_claimant(&beta, |reply| HolderStep::Forget {
            confirmation: PartitionForgetConfirmation::Replicated,
            reply,
        })
        .await;
    assert!(
        forgotten.is_ok(),
        "the thawed holder accepts the forget after the move is called off"
    );
    // A checkpoint runs after the thawed branches process their due timers.
    drop(holder.checkpoint().await);
    holder.stop().await;

    let results = cluster.take_results().await;
    assert_eq!(
        results,
        vec![(Some(gamma), RuntimeValue::I64(1))],
        "only the unclaimed branch sends its due result once on thaw; the released key stays quiet"
    );
}

/// When a move is called off before a release arrives, the thawed holder sends the key's due
/// result once before releasing it.
#[nervix_primitives::test]
async fn a_release_after_a_called_off_move_sends_the_due_result_once() {
    let mut cluster = MovingWindowUnits::open(opened_at());
    let beta = tenant("beta");
    let claimant_input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let mut claimant = cluster.start_unit(CLAIMANT, &claimant_input);
    claimant.wait_restored().await;
    cluster.holder_partition.replace(1, [(beta.clone(), 3)]);
    cluster
        .seed_unit_state(
            HOLDER,
            5,
            &[OpenBranch {
                key: Some(beta.clone()),
                incarnation: 3,
                latency: 10,
            }],
        )
        .await;
    let holder_input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let mut holder = cluster.start_unit(HOLDER, &holder_input);
    holder.wait_restored().await;

    cluster.freeze_unit(HOLDER).await;
    drop(holder.capture_handoff().await);
    cluster.clock().hold(due_at());
    // Call off the move before release arrives.
    cluster.lift_freeze().await;

    let released = holder
        .answer_claimant(&beta, |reply| HolderStep::Release {
            time: PartitionReleaseTime::WorkFinished,
            reply,
        })
        .await;
    assert!(
        matches!(released, Ok(PartitionClaimOutcome::Released { .. })),
        "the thawed holder releases the branch after sending what fell due: {released:?}"
    );
    holder.stop().await;
    claimant.stop().await;

    let results = cluster.take_results().await;
    assert_eq!(
        results,
        vec![(Some(beta), RuntimeValue::I64(1))],
        "the thawed holder sends the due result once"
    );
}

/// On the old partition's next owner, restored misplaced branches rest until the claimant answers:
/// a taken branch stays quiet even while forget is delayed, and an unclaimed moving branch wakes
/// immediately and sends its due result once without waiting for another record.
#[nervix_primitives::test]
async fn a_restored_misplaced_branch_rests_until_claimant_answers_and_stays_quiet_when_taken() {
    let mut cluster = MovingWindowUnits::open(due_at());
    let beta = tenant("beta");
    let zeta = tenant("zeta");
    let gamma = tenant("gamma");
    cluster
        .holder_partition
        .replace(1, [(zeta.clone(), 4), (gamma.clone(), 5)]);
    cluster.claimant_partition.replace(1, [(beta.clone(), 3)]);

    // CLAIMANT already owns beta (as if it claimed beta before HOLDER moved, with Forget held).
    cluster
        .seed_unit_state(
            CLAIMANT,
            2,
            &[OpenBranch {
                key: Some(beta.clone()),
                incarnation: 3,
                latency: 10,
            }],
        )
        .await;
    let claimant_input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let mut claimant = cluster.start_unit(CLAIMANT, &claimant_input);
    claimant.wait_restored().await;
    // Let CLAIMANT emit beta's one due result.
    drop(claimant.checkpoint().await);

    // HOLDER's next owner starts from the pre-claim captured lifecycle that still names beta, zeta,
    // and gamma, while clock is already past due_at().
    cluster
        .seed_unit_state(
            HOLDER,
            5,
            &[
                OpenBranch {
                    key: Some(beta.clone()),
                    incarnation: 3,
                    latency: 10,
                },
                OpenBranch {
                    key: Some(zeta.clone()),
                    incarnation: 4,
                    latency: 20,
                },
                OpenBranch {
                    key: Some(gamma.clone()),
                    incarnation: 5,
                    latency: 30,
                },
            ],
        )
        .await;
    let holder_input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let mut holder = cluster.start_unit(HOLDER, &holder_input);
    holder.wait_restored().await;

    // Wait until zeta wakes via ClaimStatus -> Absent and flushes its due window, while
    // Forget(beta) has not arrived.
    let holder_fixture = cluster.fixture_for(HOLDER);
    timeout(WAIT, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            drop(holder.checkpoint().await);
            let latencies = holder_fixture
                .published_latencies(&cluster.runtime, &cluster.domain, &Some(zeta.clone()), 4)
                .await;
            if latencies == Some(Vec::new()) {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .assured("zeta wakes via ClaimStatus -> Absent and emits its due window without a record");

    // Now Forget(beta) arrives late: beta stops cleanly without emitting.
    let forgotten = holder
        .answer_claimant(&beta, |reply| HolderStep::Forget {
            confirmation: PartitionForgetConfirmation::Replicated,
            reply,
        })
        .await;
    assert!(
        forgotten.is_ok(),
        "late forget removes the quiet resting branch"
    );
    holder.stop().await;
    claimant.stop().await;

    let mut results = cluster.take_results().await;
    results.sort_by_key(|(key, _)| key.as_ref().map(|k| k.as_str().to_string()));
    assert_eq!(
        results,
        vec![
            (Some(beta), RuntimeValue::I64(1)),
            (Some(gamma), RuntimeValue::I64(1)),
            (Some(zeta), RuntimeValue::I64(1)),
        ],
        "beta emits once from CLAIMANT, zeta wakes on HOLDER without a record, gamma emits once"
    );
}

/// When the claimant reports `Claiming` for a resting misplaced key (for example while pursuing an
/// offered claim that is then abandoned), the holding unit waits on the claimant's next holdings
/// publication (no timer) and wakes the unclaimed branch once the claimant settles as `Absent`.
#[nervix_primitives::test]
async fn a_restored_misplaced_branch_wakes_on_holdings_change_when_an_in_flight_claim_settles_absent()
 {
    let mut cluster = MovingWindowUnits::open(due_at());
    let zeta = tenant("zeta");
    cluster.holder_partition.replace(1, [(zeta.clone(), 4)]);

    // Intercept HOLDER's first Release command so CLAIMANT holds its offered claim in flight
    // (answering Claiming to ClaimStatus) until we explicitly refuse it and force abandonment.
    let (intercept_tx, mut intercept_rx) = mpsc::channel(4);
    let intercept_task = nervix_primitives::task::spawn(async {});
    let intercept_scheduled = scheduled_unit_without_reads(intercept_tx, intercept_task);
    cluster
        .runtime
        .inner
        .executions
        .get_mut(&cluster.domain)
        .assured("the fixture installed the domain execution")
        .node_tasks
        .insert(cluster.unit_ref(HOLDER), intercept_scheduled);

    let claimant_input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let mut claimant = cluster.start_unit(CLAIMANT, &claimant_input);
    claimant.wait_restored().await;
    let (offer_reply, offer_done) = oneshot::channel();
    claimant
        .commands
        .send(ProcessorNodeCommand::PartitionOffer(OfferedKey {
            epoch: PartitionEpochNumber::FIRST.next(),
            key: zeta.clone(),
            holder: HOLDER,
            end: offer_reply,
        }))
        .await
        .assured("CLAIMANT takes an offer");

    // Wait until CLAIMANT's offered claim sends Release(zeta) to our intercepted HOLDER.
    let held_release = timeout(WAIT, intercept_rx.recv())
        .await
        .assured("CLAIMANT sends Release for the offered claim")
        .assured("the intercepted channel stays open");

    // Start HOLDER's next owner (replacing node_tasks[HOLDER]) with zeta past due. CLAIMANT
    // still holds the offered claim in flight and answers Claiming, so zeta stays resting.
    cluster
        .seed_unit_state(
            HOLDER,
            5,
            &[OpenBranch {
                key: Some(zeta.clone()),
                incarnation: 4,
                latency: 20,
            }],
        )
        .await;
    let holder_input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let mut holder = cluster.start_unit(HOLDER, &holder_input);
    holder.wait_restored().await;
    let holder_fixture = cluster.fixture_for(HOLDER);
    drop(holder.checkpoint().await);
    let still_resting = holder_fixture
        .published_latencies(&cluster.runtime, &cluster.domain, &Some(zeta.clone()), 4)
        .await;
    assert_eq!(
        still_resting,
        Some(vec![20]),
        "zeta stays resting and does not flush while CLAIMANT reports Claiming"
    );

    // Refuse the intercepted Release so CLAIMANT abandons the offered claim and publishes new
    // holdings, waking HOLDER's event-driven takeover check without any timer.
    let ProcessorNodeCommand::PartitionKey(HolderKeyRequest {
        step: HolderStep::Release { reply, .. },
        ..
    }) = held_release
    else {
        panic!("expected Release command for the offered key");
    };
    reply.answer(Err(RemoteOperationFailure::failed(
        RemoteOperationSubject::entity(
            &cluster.domain,
            ModelKind::WindowProcessor,
            cluster.base_fixture.processor.clone(),
        ),
        "test abandons offered claim",
    )));
    let offer_end = timeout(WAIT, offer_done)
        .await
        .assured("the abandoned offered claim settles")
        .assured("CLAIMANT answers the offer");
    assert_eq!(
        offer_end,
        PartitionKeyOfferEnd::Keep,
        "CLAIMANT abandoned the offered claim and left zeta with HOLDER"
    );

    // Wait until zeta wakes on HOLDER and flushes its due window without any new record arriving.
    timeout(WAIT, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            drop(holder.checkpoint().await);
            let latencies = holder_fixture
                .published_latencies(&cluster.runtime, &cluster.domain, &Some(zeta.clone()), 4)
                .await;
            if latencies == Some(Vec::new()) {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .assured("HOLDER wakes zeta after CLAIMANT publishes updated holdings");

    drop(claimant.checkpoint().await);
    holder.stop().await;
    claimant.stop().await;

    let results = cluster.take_results().await;
    assert_eq!(
        results,
        vec![(Some(zeta), RuntimeValue::I64(1))],
        "zeta's due result leaves exactly once from HOLDER after the abandoned claim settles \
         absent"
    );
}

#[cfg(feature = "shuttle")]
mod shuttle_checks {
    use nervix_model_harness::shuttle::check_spinning_interleavings;

    use super::*;

    const MODEL_TASK_JOINS: &str =
        "Shuttle fails the execution when a model task panics, so no join observes one";

    /// Invariant: when a claim of `beta` on `CLAIMANT` races the drain, freeze, capture, departure,
    /// and next-owner start of `HOLDER` while `beta`'s window falls due, `beta`'s due window result
    /// leaves the output relay exactly once.
    async fn claim_racing_planned_move_sends_due_result_once() {
        let shuttle_holder = Unit::SINGLE;
        let shuttle_claimant = Unit::partition(1);
        let mut cluster = MovingWindowUnits::open_with(
            opened_at(),
            nonzero_ext::nonzero!(1u16),
            nonzero_ext::nonzero!(2u16),
            shuttle_holder,
            shuttle_claimant,
        );
        let beta = tenant("beta");
        let incarnation = cluster.holder_partition.place(&beta, opened_at()).await;
        cluster
            .seed_unit_state(
                shuttle_holder,
                5,
                &[OpenBranch {
                    key: Some(beta.clone()),
                    incarnation,
                    latency: 10,
                }],
            )
            .await;

        let holder_input = RelayBroadcast::with_capacity(nonzero_capacity(4));
        let claimant_input = RelayBroadcast::with_capacity(nonzero_capacity(4));
        let mut holder = cluster.start_unit(shuttle_holder, &holder_input);
        let mut claimant = cluster.start_unit(shuttle_claimant, &claimant_input);
        holder.wait_restored().await;
        claimant.wait_restored().await;

        let clock = cluster.clock();
        let time_task = nervix_primitives::task::spawn(async move {
            clock.hold(due_at());
        });

        let (acks, completion) = AckSet::root();
        // Stamp the arriving row 1s after `opened_at()`: if it joins the open window before it
        // closes at `due_at()`, the one due window counts 2; if the open window closed first, the
        // arriving row opens a new window due at `due_at() + 1s`, which is not yet due at
        // `due_at()`, so in every valid interleaving exactly one window result leaves.
        let arrived_at = opened_at()
            .checked_add(Duration::from_secs(1))
            .assured("one second after opened_at is a valid timestamp");
        let row = test_runtime_row([("latency".to_string(), RuntimeValue::I64(20))]).with_metadata(
            RuntimeRecordMetadata::from_ingested_at_watermarks(arrived_at, arrived_at),
        );
        let claim_batch = RelayRecordBatch::single(
            cluster.base_fixture.input_schema.clone(),
            Some(beta.clone()),
            row,
            acks,
        )
        .assured("the claim input batch builds");
        let claimant_partition = TestBranchPartition {
            service: Arc::clone(&cluster.claimant_partition.service),
        };
        let claimed_beta = beta.clone();
        let claim_task = nervix_primitives::task::spawn(async move {
            // In production, the upstream parametrizer places/claims `beta` (same incarnation)
            // in the new partition before forwarding the record to the window processor.
            let claimed_incarnation = claimant_partition.place(&claimed_beta, opened_at()).await;
            assert_eq!(
                claimed_incarnation, incarnation,
                "both partitions follow the same branch incarnation"
            );
            claimant_input
                .broadcast(claim_batch)
                .await
                .assured("the claim input queues");
            let outcome = completion.wait().await;
            assert_eq!(outcome, AckOutcome::Ack, "the claimed key's input succeeds");
            claimant_input
        });

        // Planned move of HOLDER: drain -> freeze -> capture -> depart -> start next owner -> thaw.
        cluster.freeze_unit(shuttle_holder).await;
        let captured_lifecycle = holder.capture_handoff().await;
        let captured_has_beta = decode_branch_lru_snapshot(&captured_lifecycle.payload)
            .assured("captured lifecycle decodes")
            .iter()
            .any(|entry| entry.key.as_ref() == Some(&beta));
        let captured_window = if captured_has_beta {
            Some(cluster.window_snapshot_entry(shuttle_holder, &beta).await)
        } else {
            None
        };
        holder.put_on_course(UnitCourse::HandedOver);
        holder.stop().await;

        // Install captured state for HOLDER's next owner (simulating next server fetching capture).
        let holder_fixture = cluster.fixture_for(shuttle_holder);
        if let Some(captured_window) = captured_window {
            cluster
                .runtime
                .resumed_window_processor_state(
                    holder_fixture.window_placement(
                        &cluster.runtime,
                        &cluster.domain,
                        &Some(beta.clone()),
                    ),
                    Some(captured_window),
                )
                .assured("next owner installs captured window");
        }
        let lifecycle_placement =
            branch_lru_placement(&cluster.runtime, &cluster.domain, &holder_fixture.template)
                .assured("next owner lifecycle is placed");
        cluster
            .runtime
            .replicated_branch_lifecycle(&lifecycle_placement)
            .publish(captured_lifecycle);
        cluster.lift_freeze().await;

        let next_holder_input = RelayBroadcast::with_capacity(nonzero_capacity(4));
        let mut next_holder = cluster.start_unit(shuttle_holder, &next_holder_input);
        next_holder.wait_restored().await;

        time_task.await.assured(MODEL_TASK_JOINS);
        let _keep_claimant_input = claim_task.await.assured(MODEL_TASK_JOINS);

        // Let both units finish any due timer turn and pending forget/takeover check.
        drop(claimant.checkpoint().await);
        drop(next_holder.checkpoint().await);
        next_holder.stop().await;
        claimant.stop().await;

        let results = cluster.take_results().await;
        assert_eq!(
            results.len(),
            1,
            "beta's due window result must leave exactly once across all claim/move \
             interleavings, got {results:?}"
        );
        assert_eq!(
            results[0].0,
            Some(beta),
            "the one emitted result belongs to beta"
        );
        assert!(
            results[0].1 == RuntimeValue::I64(1) || results[0].1 == RuntimeValue::I64(2),
            "the one result counts either the pre-claim row (1) or both rows (2), got {:?}",
            results[0].1
        );
    }

    #[test]
    fn shuttle_a_claim_racing_a_planned_move_sends_the_due_result_once() {
        check_spinning_interleavings(|| {
            shuttle::future::block_on(claim_racing_planned_move_sends_due_result_once())
        });
    }
}
