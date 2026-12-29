//! What a processor unit does with a moving key while a reset replaces its WASM guest state.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a unit that a reset reaches while keys move between units: what each key's
//!   guest starts from once the reset is ready, was aborted or stopped halfway; which state of a
//!   moving key goes on in the unit it moves to, though each unit counts the lifetimes of its guest
//!   state for itself; that every row that waited runs once, or is refused where nobody goes on with
//!   the reset; what the unit answers the claimants of its keys meanwhile; and what a unit leaves
//!   behind that ends first.
//! - **Depends on.** The claimant unit of the claim settlement tests, the production supervisor
//!   loop, a guest that counts its input, the runtime's entity gates, a loopback cluster in which
//!   the unit's node owns the unit's partition, and the stack a node gives its runtime workers.
//! - **Must not know.** How the control plane drives a reset on several nodes, or how a key's state
//!   travels between them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_branches::BranchLifetime;
use nervix_interconnect::{ReleasedBranch, ReleasedCheckpoint, ReleasedKey};
use nervix_models::{
    CheckpointLineage, CoordinationIdentity, EntityGateTargets, ResourceName, WasmProcessorLimits,
    WasmRejectedStatePolicy, WasmStateGeneration, WasmStateGenerations, WasmStateReset,
};

use super::*;
use crate::runtime::{
    RelayBoundaryFanout, RuntimeStateStore,
    installed_revision_fixtures::{replace_test_domain_revision, set_test_guest_generations},
    state_checkpoint_transfer::envelope_of,
    test_fixtures::{
        counting_guest::compiled_wasm_guest, node_worker_stack::on_a_node_worker_stack,
        scheduled_unit_without_reads,
    },
    wasm_guest_save::SealedGuestSave,
};

/// A sealed counting-guest save of `batches` made by a branch in `incarnation`.
fn sealed_count(incarnation: u64, batches: u64) -> Vec<u8> {
    SealedGuestSave::new(
        BranchLifetime::new(Some(incarnation)),
        batches.to_le_bytes().to_vec(),
    )
    .encode()
}

/// A guest that counts the batches its branch takes and saves the count. It decides no input, so
/// every row it counted stays unanswered until its branch ends.
const COUNTING_GUEST: &str = r#"
    (module
        (memory (export "memory") 1)
        (global $batches (mut i64) (i64.const 0))
        (func (export "nervix_buffer_ptr") (result i32) i32.const 1024)
        (func (export "nervix_alloc") (param i32) (result i32) i32.const 1024)
        (func (export "nervix_init") (param i32 i32) (result i32) i32.const 0)
        (func (export "nervix_current_domain_time_nanos") (result i64) i64.const 0)
        (func (export "nervix_process_batch") (param i32 i32) (result i32)
            (global.set $batches (i64.add (global.get $batches) (i64.const 1)))
            i32.const 0)
        (func (export "nervix_on_timeout") (param i64) (result i32) i32.const 0)
        (func (export "nervix_flush") (result i32) i32.const 0)
        (func (export "nervix_read_emit") (result i32) i32.const 0)
        (func (export "nervix_dump_state") (result i32)
            (i64.store (i32.const 1024) (global.get $batches))
            i32.const 8)
        (func (export "nervix_load_state") (param $at i32) (param i32) (result i32)
            (global.set $batches (i64.load (local.get $at)))
            i32.const 0)
        (func (export "nervix_reset_state") (result i32)
            (global.set $batches (i64.const 0))
            i32.const 0)
        (func (export "nervix_describe_state") (result i32) i32.const 0)
        (func (export "nervix_global_error_ptr") (result i32) i32.const 2048)
        (func (export "nervix_global_error_len") (result i32) i32.const 0)
        (func (export "nervix_clear_global_error") (result i32) i32.const 0)
    )
"#;

/// How many batches the unit's input relay keeps for it, which is how many a reset lets wait here.
const INPUT_CAPACITY: usize = 4;

/// The owner history in which both units form their state, unless a test names another one.
const HISTORY: CheckpointLineage = CheckpointLineage::new(3);

/// The counts of a holder that still has one key to give away.
const ONE_HELD: UnitPartitionCounts = UnitPartitionCounts {
    held: 1,
    claiming: 0,
    waiting: 0,
    claimed: 0,
};

/// A reset of guest state as the control plane drives it on the unit's node, whose gate it holds
/// from before the preparation until the reset ended.
struct DrivenReset {
    reset: WasmStateReset,
    gate: CoordinationIdentity,
}

/// The generations of guest state in which one schedule runs the two units that the moving keys
/// move between.
struct GuestGenerations {
    claimant: WasmStateGenerations,
    holder: WasmStateGenerations,
}

impl GuestGenerations {
    fn first() -> Self {
        Self {
            claimant: WasmStateGenerations::first(),
            holder: WasmStateGenerations::first(),
        }
    }

    /// The generations of a claimant that a larger count added after one reset of every branch,
    /// which its holder counted and it did not.
    fn of_a_claimant_added_after_a_reset() -> Self {
        let mut generations = Self::first();
        generations.holder.begin_every_branch();
        generations
    }

    fn of(&self, unit: Unit) -> &WasmStateGenerations {
        if unit == HOLDER {
            &self.holder
        } else {
            &self.claimant
        }
    }

    /// Begins the lifetimes of a reset of `scope`. A reset of every branch reaches both units, and
    /// a reset of one moving key only the claimant, where the current count places it.
    fn begin_reset(&mut self, scope: &WasmStateResetScope) {
        if matches!(scope, WasmStateResetScope::AllBranches) {
            self.holder.begin_reset(scope);
        }
        self.claimant.begin_reset(scope);
    }
}

/// A unit of a WASM processor whose guest counts its branch's batches.
struct CountingUnit {
    unit: RepartitionedUnit,
    /// The generations of guest state in the schedule this node applies.
    generations: GuestGenerations,
    partition: TestBranchPartition,
    /// The other partitions of the transition, kept alive so the unit sees every partition's list
    /// when a branch ends during a partition count change.
    _others: BTreeMap<Unit, TestBranchPartition>,
    input: ProcessorFeed,
    processor: RunningProcessor,
    /// How many resets the test began. Each closes a gate of its own.
    resets: u64,
}

impl CountingUnit {
    /// The claimant. Its partition's table names `beta`, which the unit takes over from its holder,
    /// as the lifetime 4, and `zeta` as the lifetime 2.
    async fn claimant() -> Self {
        Self::claimant_in(GuestGenerations::first()).await
    }

    /// The claimant under a schedule whose guest state is in `generations`.
    async fn claimant_in(generations: GuestGenerations) -> Self {
        let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
        let (unit, partition) = counting(unit, &[("beta", 4), ("zeta", 2)], &generations).await;
        let others = unit.decide_other_partitions();
        Self::run(unit, partition, others, generations).await
    }

    /// The holder, which came back with `beta`, a key the claimant takes over, as the lifetime 3
    /// and with `gamma`, which stays, as the lifetime 4. Their guests had counted 7 and 2 batches.
    async fn holder() -> Self {
        let unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
        let generations = GuestGenerations::first();
        let (unit, partition) = counting(unit, &[("gamma", 4)], &generations).await;
        let mut lifetimes = Vec::new();
        for (name, incarnation, batches) in [("beta", 3, 7), ("gamma", 4, 2)] {
            let key = tenant(name);
            unit.store_count(&key, incarnation, batches);
            lifetimes.push(BranchSnapshotEntry {
                key: Some(key),
                last_ingestion: Timestamp::from_unix_nanos(1_000),
                incarnation,
                wasm: nervix_models::BranchWasmStates::none(),
                claimed_in: None,
            });
        }
        let lifecycle = encode_branch_lru_snapshot(&lifetimes, None)
            .expect("a current branch lifecycle encodes");
        unit.store_state(&unit.lifecycle_placement(), 5, &lifecycle);
        Self::run(unit, partition, BTreeMap::new(), generations).await
    }

    async fn run(
        unit: RepartitionedUnit,
        partition: TestBranchPartition,
        _others: BTreeMap<Unit, TestBranchPartition>,
        generations: GuestGenerations,
    ) -> Self {
        let input = ProcessorFeed::divided(
            &unit.runtime,
            &unit.domain,
            &unit.fixture.input_relay,
            INPUT_CAPACITY,
            unit.transition.current,
        );
        input.run_on_node();
        let processor = unit.start(&input).await;
        Self {
            unit,
            generations,
            partition,
            _others,
            input,
            processor,
            resets: 0,
        }
    }

    /// Hands the unit one row of `key`.
    async fn send(&self, key: &BranchKey) -> AckCompletion {
        self.unit.send(&self.input, key, 20).await
    }

    /// Begins the branches of `keys`, which no holder names, with one row each.
    async fn begin(&self, keys: &[&BranchKey]) {
        let mut rows = Vec::with_capacity(keys.len());
        for key in keys {
            rows.push(self.send(key).await);
        }
        report_catalog(&self.processor, &[]).await;
        for key in keys {
            self.until_counted(key, 1, &mut rows).await;
        }
    }

    /// Hands the unit one row of `key`, and waits until the unit claims the key from its holder.
    async fn claim(&self, key: &BranchKey) -> AckCompletion {
        let waiting = self.send(key).await;
        report_catalog(&self.processor, &[key]).await;
        self.unit.until_counts(ONE_CLAIM).await;
        waiting
    }

    /// Reports that the claim of `key` brought its state, which counted `batches` where it came
    /// from, and waits until the unit took the report. As the claim does, this stores the state
    /// under the generation this node runs under.
    async fn claim_brings(&self, key: &BranchKey, batches: u64) {
        self.unit.store_count(key, 4, batches);
        report(&self.processor, installed_claim(key, 4)).await;
        self.until_it_took_its_input().await;
    }

    /// How many batches the guest of `key` had counted when it saved last, in the generation this
    /// node runs under, or `None` while no branch of the key runs in that generation.
    fn counted(&self, key: &BranchKey) -> Option<u64> {
        let own = self
            .partition
            .service
            .view
            .load()
            .entry(key)
            .and_then(|entry| entry.wasm.generation_of(&self.unit.fixture.processor));
        let states = &self.unit.runtime.inner.replicated_wasm_processor_states;
        let state = states
            .get(&self.unit.guest_placement_with(key, own))?
            .clone();
        let saved = state
            .newest_save()
            .expect("the key's branch has not left the unit")?;
        let batches = saved
            .guest()
            .try_into()
            .expect("the counting guest saves one 64-bit count");
        Some(u64::from_le_bytes(batches))
    }

    /// Waits until the guest of `key` counted `batches`. The guest answers none of the rows it
    /// counts, so an answer to one of `rows` means that the unit refused it.
    async fn until_counted(&self, key: &BranchKey, batches: u64, rows: &mut [AckCompletion]) {
        let counted = timeout(WAIT, async {
            while self.counted(key) != Some(batches) {
                if let Some(answer) = answer_among(rows) {
                    panic!(
                        "a row of the key was answered with {answer:?} while its guest had \
                         counted {:?}",
                        self.counted(key),
                    );
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(
            counted.is_ok(),
            "the key's guest counts {batches} batches, found {:?}",
            self.counted(key),
        );
    }

    /// Closes the unit for a reset of `scope`, as the control plane does before it asks any unit
    /// for its preparation.
    async fn close_for_reset(&mut self, scope: WasmStateResetScope) -> DrivenReset {
        let request =
            CommandExecutionReference::parse("reset-counter").expect("the reference is valid");
        let mut next = self.generations.of(self.unit.transition.unit).clone();
        let generation = next.begin_reset(&scope);
        self.close_for_existing_reset(WasmStateReset::publishing(
            request,
            scope,
            WasmStateResetReason::Operator,
            generation,
        ))
        .await
    }

    /// Closes the unit under a new gate for `reset`, a reset that was already constructed (and
    /// possibly published) earlier.
    async fn close_for_existing_reset(&mut self, reset: WasmStateReset) -> DrivenReset {
        self.resets = self
            .resets
            .checked_add(1)
            .assured("a test begins a few resets");
        let gate = CoordinationIdentity::new(named("node-1"), 1, self.resets);
        self.unit
            .runtime
            .engage_entity_gate_operation(
                &gate,
                &self.unit.domain,
                std::slice::from_ref(&self.unit.fixture.input_relay),
                &EntityGateTargets::Entities(vec![self.unit.fixture.template.owner.node.clone()]),
                EntityGatePurpose::WasmStateReset(*reset.scope()),
                EntityGateLease {
                    deadline: Instant::now() + WAIT,
                    reason: "a reset of the counting guest",
                },
            )
            .await
            .expect("the reset holds the processor's gate");
        DrivenReset { reset, gate }
    }

    /// Has the unit prepare `driven`, whose branch is `branch` when it covers only one.
    async fn prepare(&self, driven: &DrivenReset, branch: Option<BranchKey>) {
        self.ask_to_prepare(driven, branch, false).await;
    }

    /// Asks the unit once more to prepare `driven`, which was published and never became ready.
    async fn prepare_published(&self, driven: &DrivenReset) {
        self.ask_to_prepare(driven, None, true).await;
    }

    async fn ask_to_prepare(
        &self,
        driven: &DrivenReset,
        branch_key: Option<BranchKey>,
        published: bool,
    ) {
        self.processor
            .reset_command(|response| ProcessorNodeCommand::PrepareWasmStateReset {
                preparation: WasmStateResetPreparation {
                    request: driven.reset.request().clone(),
                    scope: *driven.reset.scope(),
                    branch_key,
                    published,
                },
                response,
            })
            .await
            .expect("the unit prepares the reset");
    }

    /// Has the unit prepare `driven`, and runs `meanwhile` once the preparation stopped a branch
    /// and before it builds that branch's fresh guest.
    #[cfg(feature = "testing")]
    async fn prepare_while(
        &self,
        driven: &DrivenReset,
        branch: Option<BranchKey>,
        meanwhile: impl Future<Output = ()>,
    ) {
        let processor = self
            .unit
            .fixture
            .template
            .owner
            .node
            .in_domain(&self.unit.domain);
        let faults = &self.unit.runtime.inner.fault_injection;
        faults.pause_wasm_state_reset_preparation(processor.clone());
        let held = async {
            timeout(
                WAIT,
                faults.wait_for_wasm_state_reset_preparation(&processor),
            )
            .await
            .expect("the preparation stops a branch the reset covers");
            meanwhile.await;
            faults.release_wasm_state_reset_preparation(&processor);
        };
        futures_util::future::join(self.prepare(driven, branch), held).await;
    }

    /// Has the unit's node apply the schedule that begins the lifetimes of `driven`, which has the
    /// unit commit the reset.
    async fn publish(&mut self, driven: &DrivenReset) {
        self.begin_applying(driven);
        self.finish_applying(driven).await;
    }

    /// The first step in which the unit's node applies the schedule of `driven`: it publishes the
    /// generations of the schedule.
    fn begin_applying(&mut self, driven: &DrivenReset) {
        self.generations.begin_reset(driven.reset.scope());
        publish_generations(&self.unit, &self.generations);
    }

    /// The steps after [`Self::begin_applying`]: the unit commits `driven`, and the node installs
    /// the schedule's revision.
    async fn finish_applying(&self, driven: &DrivenReset) {
        self.apply(driven.reset.clone()).await;
        install_generations(&self.unit, &self.generations);
    }

    /// Has the unit's node apply the schedule of a forced recovery of the holder, whose next owner
    /// goes on with the holder's state in the next lifetime of that one unit.
    fn recover_holder(&mut self) {
        self.generations.holder.begin_every_branch();
        install_generations(&self.unit, &self.generations);
    }

    /// Tells the unit that every unit committed `driven`, and opens the unit again.
    async fn complete(&self, driven: DrivenReset) {
        let mut ready = driven.reset.clone();
        ready.mark_ready();
        self.apply(ready).await;
        self.open(&driven).await;
    }

    /// Resets the guest state of every branch, from the gate's hold to its release.
    async fn reset_every_branch(&mut self) {
        let reset = self.close_for_reset(WasmStateResetScope::AllBranches).await;
        self.prepare(&reset, None).await;
        self.publish(&reset).await;
        self.complete(reset).await;
    }

    /// Has the unit abort `driven`, which nobody published, and opens the unit again.
    async fn abort(&self, driven: DrivenReset) {
        let request = driven.reset.request().clone();
        self.processor
            .reset_command(|response| ProcessorNodeCommand::AbortWasmStateReset {
                request,
                response,
            })
            .await
            .expect("the unit aborts the reset");
        self.open(&driven).await;
    }

    /// Releases the gate `driven` holds.
    async fn open(&self, driven: &DrivenReset) {
        self.unit
            .runtime
            .release_entity_gate_operation(&driven.gate, &self.unit.domain)
            .await
            .expect("the reset releases its gate");
    }

    async fn apply(&self, reset: WasmStateReset) {
        self.processor
            .reset_command(|response| ProcessorNodeCommand::ApplyWasmStateReset { reset, response })
            .await
            .expect("the unit applies the reset's phase");
    }

    /// Has the partition end each of its branches, as its owner does once a branch had no input for
    /// longer than it lives.
    async fn end_idle_branches(&self) {
        let mut owner = self.partition.service.owner.lock().await;
        let ended = owner
            .as_mut()
            .expect("the unit's node owns the partition")
            .expire(Timestamp::from_unix_nanos(i64::MAX))
            .expect("the partition has branches to end");
        assert!(
            self.partition.service.publish(&ended),
            "the owner's decision applies to the table it published"
        );
    }

    /// Waits until the unit took every row and every claim report that was queued before.
    async fn until_it_took_its_input(&self) {
        // A checkpoint takes every queued input before it answers, and the unit takes the commands
        // ahead of it first.
        self.processor
            .checkpoint()
            .await
            .expect("the unit checkpoints its branches");
    }

    /// The checkpoint the holder releases of `key`, whose guest counted `batches`, from a node that
    /// runs the holder in `generations`, with the branch's own generation `own` when it started
    /// one. The claimant's node serves it in place of the holder's.
    fn released_in(
        &self,
        generations: &WasmStateGenerations,
        own: Option<WasmStateGeneration>,
        key: &BranchKey,
        batches: u64,
    ) -> ReleasedCheckpoint {
        self.released_from(HISTORY, generations, own, key, batches)
    }

    /// [`Self::released_in`] of a holder that forms its state in `history`.
    fn released_from(
        &self,
        history: CheckpointLineage,
        generations: &WasmStateGenerations,
        own: Option<WasmStateGeneration>,
        key: &BranchKey,
        batches: u64,
    ) -> ReleasedCheckpoint {
        let unit = &self.unit;
        publish_unit_generations(unit, HOLDER, history, generations);
        let placement = unit.guest_placement_in(HOLDER, key, own);
        unit.store_state(&placement, 1, &sealed_count(4, batches));
        let stored = unit
            .state_store()
            .selected_copy(&placement)
            .expect("the released state reads")
            .expect("the released state was stored above");
        ReleasedCheckpoint {
            placement: placement.to_remote(),
            snapshot: envelope_of(stored.metadata),
        }
    }
}

impl RepartitionedUnit {
    /// Stores the sealed state of a guest of `key` in `incarnation` that counted `batches`.
    fn store_count(&self, key: &BranchKey, incarnation: u64, batches: u64) {
        self.store_state(
            &self.guest_placement(key),
            1,
            &sealed_count(incarnation, batches),
        );
    }

    /// Stores `state` as the checkpoint of `revision` at `placement`.
    fn store_state(&self, placement: &RuntimeStatePlacement, revision: u64, state: &[u8]) {
        self.state_store()
            .persist_latest_snapshot(placement, revision, state)
            .expect("the checkpoint is stored");
    }

    /// What the unit holds of the work that a schedule change waits for before it ends the unit.
    fn work_that_keeps_a_change_waiting(&self) -> usize {
        self.runtime
            .unit_quiesce_counters(&self.domain, self.fixture.template.owner.clone())
            .outstanding_work_for(EntityGatePurpose::OwnershipHandoff)
    }

    /// Whether the gate `driven` holds is closed for the unit.
    fn is_closed_for(&self, driven: &DrivenReset) -> bool {
        let unit = DomainNodeUnitRef::new(
            self.fixture.template.owner.node.in_domain(&self.domain),
            self.fixture.template.owner.unit,
        );
        self.runtime
            .wasm_state_reset_gate(&unit, *driven.reset.scope())
            .is_some()
    }

    fn state_store(&self) -> &RuntimeStateStore {
        self.runtime
            .inner
            .state_store
            .as_ref()
            .expect("the runtime has a state store")
    }

    /// Where the unit keeps the guest state of `key` in every branch's generation.
    fn guest_placement(&self, key: &BranchKey) -> RuntimeStatePlacement {
        self.guest_placement_with(key, None)
    }

    /// Where the unit keeps the guest state of `key`, with its own generation `own` when one is
    /// recorded in its partition entry.
    fn guest_placement_with(
        &self,
        key: &BranchKey,
        own: Option<WasmStateGeneration>,
    ) -> RuntimeStatePlacement {
        self.guest_placement_in(self.transition.unit, key, own)
    }

    /// Where `unit` of the processor keeps the guest state of `key`.
    fn guest_placement_in(
        &self,
        unit: Unit,
        key: &BranchKey,
        own: Option<WasmStateGeneration>,
    ) -> RuntimeStatePlacement {
        self.runtime
            .owner_wasm_state_placement_for_branch(
                &self.domain,
                self.fixture.processor.clone(),
                unit,
                Some(key.clone()),
                own,
            )
            .expect("the processor's unit has a published state identity")
    }
}

/// `unit` with the counting guest in place of its window, on a node whose schedule has the guest
/// state in `generations`, and the partition its branches follow. The node owns that partition,
/// which has `branches`, each in the lifetime it is given with.
async fn counting(
    mut unit: RepartitionedUnit,
    branches: &[(&str, u64)],
    generations: &GuestGenerations,
) -> (RepartitionedUnit, TestBranchPartition) {
    // A unit reports the activity of a row's branch to the owner of its partition before the branch
    // takes the row, and a node outside a cluster asks no owner.
    attach_loopback_cluster(&unit.runtime, &named::<ClusterNodeName>("node-1")).await;
    let guest = compiled_wasm_guest(&unit.executor, COUNTING_GUEST.to_string()).await;
    let fixture = &mut unit.fixture;
    fixture.template.owner = NodeUnitRef::new(
        NodeRef::new(
            ModelKind::WasmProcessor,
            RelayName::from(&fixture.processor),
        ),
        fixture.template.owner.unit,
    );
    let counter = RelayProcessorTemplate {
        kind: ModelKind::WasmProcessor,
        processor: fixture.processor.clone(),
        input_relays: vec![fixture.input_relay.clone()],
        input_collect_policies: HashMap::default(),
        from_where: HashMap::default(),
        compiled_from_where: HashMap::default(),
        filter_where: None,
        compiled_filter_where: HashMap::default(),
        materialized_state: Vec::new(),
        operation: RelayProcessorOperationTemplate::WasmProcessor {
            output_routes: RelayProcessorOutputsTemplate {
                routes: vec![RelayProcessorOutputTemplate {
                    output_relay: fixture.output_relay.clone(),
                    construction: nervix_models::RouteConstruction::default(),
                    flush_policy: Some(RuntimeFlushPolicy::Immediate {
                        minimum: nervix_models::DataPlaneSettings::default()
                            .immediate_flush_minimum(),
                    }),
                    compiled_program: None,
                }],
            },
            resource: named::<ResourceName>("counting_guest"),
            resource_version: 1,
            file: "counting_guest.wasm".to_string(),
            limits: WasmProcessorLimits {
                max_fuel: nonzero_ext::nonzero!(1_000_000u64),
                max_memory_bytes: nonzero_ext::nonzero!(1_048_576u64),
                max_table_elements: 0,
            },
            rejected_state_policy: WasmRejectedStatePolicy::Preserve,
            compiled: Some(guest),
        },
    };
    fixture.template.processors = [(fixture.processor.clone(), counter)].into_iter().collect();
    let partition = unit.decide_partition();
    let local = named::<ClusterNodeName>("node-1");
    unit.runtime.publish_unit_state_assignment(
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                unit.domain.clone(),
                ModelKind::Parametrizer,
                ModelName::from(&unit.transition.parametrizer),
            ),
            unit.transition.unit,
        ),
        ScheduledStateAssignment {
            identity: ScheduledStateIdentity {
                schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                inferencer_model: None,
                wasm_state_generations: None,
            },
            checkpoint_owners: Some(CheckpointOwners {
                primary: Some(local.clone()),
                executors: BTreeSet::from([local]),
                replicas: BTreeSet::new(),
            }),
            checkpoint_lineage: HISTORY,
        },
    );
    let restored = branches
        .iter()
        .map(|&(name, incarnation)| (tenant(name), incarnation));
    partition.restore(restored).await;
    unit.fixture
        .publish_relay_schemas(&unit.runtime, &unit.domain);
    unit.runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(
            unit.domain.clone(),
            ModelKind::Relay,
            unit.fixture.input_relay.clone(),
        ),
        RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(INPUT_CAPACITY)),
    );
    publish_generations(&unit, generations);
    install_generations(&unit, generations);
    (unit, partition)
}

/// Publishes the state identity of `unit`, whose guest state is in `generations`, on its node, as
/// the node does first when it applies a schedule.
fn publish_generations(unit: &RepartitionedUnit, generations: &GuestGenerations) {
    let own = unit.transition.unit;
    publish_unit_generations(unit, own, HISTORY, generations.of(own));
}

/// Installs the revision whose schedule has the guest state in `generations` on the node of `unit`,
/// and announces it, as the node does last when it applies the schedule.
fn install_generations(unit: &RepartitionedUnit, generations: &GuestGenerations) {
    let mut revision = unit.current_revision();
    set_test_guest_generations(
        &mut revision,
        &unit.fixture.template.owner.node,
        [CLAIMANT, HOLDER].map(|moving| (moving, generations.of(moving).clone())),
    );
    replace_test_domain_revision(&unit.runtime, &unit.domain, revision);
}

/// Publishes the state identity of `published`, a unit of the processor of `unit`, on this node,
/// which owns its state in `generations` and forms it in `history`.
fn publish_unit_generations(
    unit: &RepartitionedUnit,
    published: Unit,
    history: CheckpointLineage,
    generations: &WasmStateGenerations,
) {
    let local = named::<ClusterNodeName>("node-1");
    let processor = &unit.fixture.template.owner.node;
    unit.runtime.publish_unit_state_assignment(
        DomainNodeUnitRef::new(processor.in_domain(&unit.domain), published),
        ScheduledStateAssignment {
            identity: ScheduledStateIdentity {
                schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                inferencer_model: None,
                wasm_state_generations: Some(generations.clone()),
            },
            checkpoint_owners: Some(CheckpointOwners {
                primary: Some(local.clone()),
                executors: BTreeSet::from([local]),
                replicas: BTreeSet::new(),
            }),
            checkpoint_lineage: history,
        },
    );
}

/// The answer that one of `rows` got, if the unit answered any of them.
fn answer_among(rows: &mut [AckCompletion]) -> Option<AckOutcome> {
    for row in rows {
        if let Some(AckProgress::Complete(answer)) = row.wait_for_progress().now_or_never() {
            return Some(answer);
        }
    }
    None
}

/// Waits until the unit refused `row`, which its source then sends again.
async fn assert_refused(row: AckCompletion) {
    let outcome = ack_outcome(row).await;
    assert!(
        matches!(outcome, AckOutcome::NoAck(_)),
        "no guest took the row, found {outcome:?}"
    );
}

/// The holder on the claimant's node, whose answers the test gives.
struct PlayedHolder {
    commands: mpsc::Receiver<ProcessorNodeCommand>,
}

impl PlayedHolder {
    fn beside(claimant: &CountingUnit) -> Self {
        let (requests, commands) = mpsc::channel(1);
        let unit = &claimant.unit;
        unit.runtime
            .inner
            .executions
            .get_mut(&unit.domain)
            .expect("the claimant's node runs its domain")
            .node_tasks
            .insert(
                NodeUnitRef::new(unit.fixture.template.owner.node.clone(), HOLDER),
                scheduled_unit_without_reads(requests, nervix_primitives::task::spawn(async {})),
            );
        Self { commands }
    }

    /// Waits until a claim asks for the release of `key`.
    async fn asked_to_release(&mut self, key: &BranchKey) -> HolderReply<PartitionClaimOutcome> {
        let command = timeout(WAIT, self.commands.recv())
            .await
            .expect("the claim asks its key's holder")
            .expect("the claimant's node keeps the holder's commands");
        let ProcessorNodeCommand::PartitionKey(HolderKeyRequest {
            key: asked,
            step: HolderStep::Release { reply, .. },
            ..
        }) = command
        else {
            panic!("a claim begins with its key's release");
        };
        assert_eq!(asked.as_ref(), Some(key));
        reply
    }
}

/// What the holder answers once it released a key's branch, which had the lifetime 4 there and
/// leaves `checkpoints`.
fn released_with(checkpoints: Vec<ReleasedCheckpoint>) -> PartitionClaimOutcome {
    PartitionClaimOutcome::Released {
        key: ReleasedKey::Branch(ReleasedBranch {
            incarnation: 4,
            last_activity: Timestamp::from_unix_nanos(1_000),
            checkpoints,
        }),
        start: holder_start(1),
    }
}

/// A claim can bring a key's old state after its unit prepared a reset and before the reset is
/// published. The reset covers the key wherever it was, so the key's guest starts from nothing: the
/// row that waited for the claim is the first one it counts.
#[test]
fn a_claim_that_reports_between_a_resets_preparation_and_its_commit_starts_its_key_afresh() {
    on_a_node_worker_stack(async {
        let mut unit = CountingUnit::claimant().await;
        let beta = tenant("beta");
        let waiting = unit.claim(&beta).await;
        let reset = unit.close_for_reset(WasmStateResetScope::AllBranches).await;
        unit.prepare(&reset, None).await;

        unit.claim_brings(&beta, 7).await;
        unit.publish(&reset).await;
        unit.complete(reset).await;

        unit.until_counted(&beta, 1, &mut [waiting]).await;
        unit.processor.stop().await;
    });
}

/// A claim can install its key's branch just before a reset, which then stops that branch, and the
/// lifecycle that settles the claim can be stored while the reset is prepared. The row that waited
/// for the claim then waits for the reset, and the key's fresh guest counts it.
#[cfg(feature = "testing")]
#[test]
fn a_claim_that_settles_while_a_reset_is_prepared_leaves_its_row_to_the_fresh_guest() {
    on_a_node_worker_stack(async {
        let mut unit = CountingUnit::claimant().await;
        let beta = tenant("beta");
        let waiting = unit.claim(&beta).await;
        let held = unit
            .unit
            .install_while_its_save_waits(&unit.processor, &beta)
            .await;
        let reset = unit.close_for_reset(WasmStateResetScope::AllBranches).await;

        unit.prepare_while(&reset, None, async {
            held.release();
            timeout(WAIT, async {
                while unit.unit.stored() != named_branches(&[&beta]) {
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the claim's save stores the lifecycle that names its key");
        })
        .await;
        unit.publish(&reset).await;
        unit.complete(reset).await;

        unit.until_counted(&beta, 1, &mut [waiting]).await;
        unit.processor.stop().await;
    });
}

/// An aborted reset changes nothing. A branch the unit runs goes on from the count it had, with the
/// row that waited for the reset. So does a key whose claim reported meanwhile, from the count its
/// claim brought.
#[test]
fn an_aborted_reset_leaves_every_key_its_state_and_its_rows() {
    on_a_node_worker_stack(async {
        let mut unit = CountingUnit::claimant().await;
        let [beta, zeta] = ["beta", "zeta"].map(tenant);
        let _first = unit.send(&zeta).await;
        let claimed = unit.claim(&beta).await;
        unit.until_counted(&zeta, 1, &mut []).await;
        let reset = unit.close_for_reset(WasmStateResetScope::AllBranches).await;
        unit.prepare(&reset, None).await;
        let waiting = unit.send(&zeta).await;
        unit.claim_brings(&beta, 7).await;

        unit.abort(reset).await;

        unit.until_counted(&zeta, 2, &mut [waiting]).await;
        unit.until_counted(&beta, 8, &mut [claimed]).await;
        unit.processor.stop().await;
    });
}

/// A reset can stop after it was published and before it is ready. Only the same request goes on
/// with it, and nobody knows when that comes. So once the reset's gate opened, the unit refuses the
/// rows that wait for it, and those that arrive later, and their sources send them again. The keys
/// begin afresh once the request was repeated.
#[test]
fn a_unit_refuses_the_rows_of_a_reset_that_stopped_before_it_was_ready() {
    on_a_node_worker_stack(async {
        let mut unit = CountingUnit::claimant().await;
        let [beta, zeta] = ["beta", "zeta"].map(tenant);
        let _first = unit.send(&zeta).await;
        let claimed = unit.claim(&beta).await;
        unit.until_counted(&zeta, 1, &mut []).await;
        let stopped = unit.close_for_reset(WasmStateResetScope::AllBranches).await;
        unit.prepare(&stopped, None).await;
        unit.publish(&stopped).await;
        let mut rows = vec![claimed, unit.send(&zeta).await];
        unit.until_it_took_its_input().await;
        assert_eq!(
            answer_among(&mut rows),
            None,
            "the rows wait while the reset goes on"
        );

        unit.open(&stopped).await;

        rows.push(unit.send(&zeta).await);
        for row in rows {
            assert_refused(row).await;
        }

        let repeated = unit.close_for_existing_reset(stopped.reset).await;
        unit.prepare_published(&repeated).await;
        unit.apply(repeated.reset.clone()).await;
        let waiting = unit.send(&zeta).await;
        let claimed = unit.send(&beta).await;
        unit.complete(repeated).await;
        report(&unit.processor, installed_claim(&beta, 4)).await;

        unit.until_counted(&zeta, 1, &mut [waiting]).await;
        unit.until_counted(&beta, 1, &mut [claimed]).await;
        unit.processor.stop().await;
    });
}

/// A reset of one branch leaves the unit's other branches alone. Their rows run while the reset is
/// prepared, once it is prepared and once it is published. The rows of the branch itself wait all
/// the while, and its fresh guest counts every one of them.
#[cfg(feature = "testing")]
#[test]
fn a_sibling_branch_takes_its_rows_in_every_phase_of_a_reset() {
    on_a_node_worker_stack(async {
        let mut unit = CountingUnit::claimant().await;
        let [beta, zeta] = ["beta", "zeta"].map(tenant);
        unit.begin(&[&beta, &zeta]).await;
        let scope = WasmStateResetScope::Branch(beta.fingerprint());
        let reset = unit.close_for_reset(scope).await;
        let mut waiting = Vec::new();

        unit.prepare_while(&reset, Some(beta.clone()), async {
            let sibling = unit.send(&zeta).await;
            unit.until_counted(&zeta, 2, &mut [sibling]).await;
            // One row that waits holds back all further input until the preparation has ended.
            waiting.push(unit.send(&beta).await);
        })
        .await;
        waiting.push(unit.send(&beta).await);
        let sibling = unit.send(&zeta).await;
        unit.until_counted(&zeta, 3, &mut [sibling]).await;
        unit.publish(&reset).await;
        waiting.push(unit.send(&beta).await);
        let sibling = unit.send(&zeta).await;
        unit.until_counted(&zeta, 4, &mut [sibling]).await;
        assert_eq!(
            unit.counted(&beta),
            Some(0),
            "the branch's rows wait until the reset is ready"
        );
        unit.complete(reset).await;

        unit.until_counted(&beta, 3, &mut waiting).await;
        unit.processor.stop().await;
    });
}

/// The partition can end a branch while a reset replaces the branch's guest. The unit then still
/// names the branch, so nothing takes it for a key that nobody holds, and ends it once it committed
/// the reset.
#[test]
fn a_branch_its_partition_ends_during_a_reset_ends_once_the_unit_committed_it() {
    on_a_node_worker_stack(async {
        let mut unit = CountingUnit::claimant().await;
        let zeta = tenant("zeta");
        unit.begin(&[&zeta]).await;
        let reset = unit.close_for_reset(WasmStateResetScope::AllBranches).await;
        unit.prepare(&reset, None).await;

        unit.end_idle_branches().await;

        let lifecycle = unit
            .processor
            .checkpoint()
            .await
            .expect("the unit checkpoints its branches");
        assert_eq!(branch_lifetimes(&lifecycle), [(Some(zeta), 2)]);
        unit.publish(&reset).await;
        unit.processor.until_it_runs(&[]).await;
        unit.complete(reset).await;
        unit.processor.stop().await;
    });
}

/// A holder that prepared a reset keeps the moved keys it covers: it still names them, and refuses
/// their claimants, who ask again. Once it committed the reset, it gives a key away in the lifetime
/// the key had.
#[test]
fn a_holder_gives_no_moved_key_away_between_a_resets_preparation_and_its_commit() {
    on_a_node_worker_stack(async {
        let mut unit = CountingUnit::holder().await;
        let beta = tenant("beta");
        let release = |reply| HolderStep::Release {
            time: PartitionReleaseTime::WorkFinished,
            reply,
        };
        let reset = unit.close_for_reset(WasmStateResetScope::AllBranches).await;
        unit.prepare(&reset, None).await;

        let refused = unit
            .unit
            .answer_claimant(&unit.processor, &beta, release)
            .await;

        assert!(
            matches!(refused, Err(RemoteOperationFailure::NotReady { .. })),
            "the claimant has to ask again, found {refused:?}"
        );
        assert_eq!(unit.unit.counts(), Some(ONE_HELD));
        unit.publish(&reset).await;
        let released = unit
            .unit
            .answer_claimant(&unit.processor, &beta, release)
            .await;
        let Ok(PartitionClaimOutcome::Released {
            key: ReleasedKey::Branch(branch),
            ..
        }) = released
        else {
            panic!("a unit that committed its reset gives the key away, found {released:?}");
        };
        assert_eq!(branch.incarnation, 3);
        unit.complete(reset).await;
        unit.processor.stop().await;
    });
}

/// Each unit counts the lifetimes of its guest state for itself. A unit that a larger count added
/// starts with the first one, however often its siblings were reset, and a branch that was reset
/// alone counts one more lifetime in its own unit only. None of this makes the state of a moving
/// key old, so the key's guest counts on in the unit the key moves to.
#[test]
fn a_moving_key_keeps_its_state_whichever_lifetimes_its_two_units_are_in() {
    on_a_node_worker_stack(async {
        let beta = tenant("beta");
        let first = WasmStateGenerations::first();
        let mut reset_twice = first.clone();
        reset_twice.begin_every_branch();
        reset_twice.begin_every_branch();
        let mut reset_alone = first.clone();
        let alone = reset_alone.begin_branch();
        let later_in_the_holder =
            [(&reset_twice, None), (&reset_alone, Some(alone))].map(|(later, own)| {
                (
                    GuestGenerations {
                        claimant: first.clone(),
                        holder: later.clone(),
                    },
                    own,
                )
            });
        let later_in_the_claimant = [&reset_twice, &reset_alone].map(|later| {
            (
                GuestGenerations {
                    claimant: later.clone(),
                    holder: first.clone(),
                },
                None,
            )
        });

        for (generations, own) in later_in_the_holder.into_iter().chain(later_in_the_claimant) {
            let unit = CountingUnit::claimant_in(generations).await;
            let mut holder = PlayedHolder::beside(&unit);
            let waiting = unit.claim(&beta).await;
            let released = holder.asked_to_release(&beta).await;
            let kept = unit.released_in(&unit.generations.holder, own, &beta, 7);

            released.answer(Ok(released_with(vec![kept])));

            unit.until_counted(&beta, 8, &mut [waiting]).await;
            unit.processor.stop().await;
        }
    });
}

/// The holder can release a key before a reset, and the claimant can learn of it only once its own
/// node applied the reset, while the holder's node still serves the released state. That state is
/// older than the reset, although its generation in the holder has the number that the key's
/// lifetime in the claimant has now. The claimant leaves it behind and asks the holder again, which
/// has nothing of the new lifetime. So the row that waited is the first one the key's guest counts.
#[test]
fn a_key_released_before_a_reset_leaves_its_replaced_state_behind() {
    on_a_node_worker_stack(async {
        let generations = GuestGenerations::of_a_claimant_added_after_a_reset();
        let mut unit = CountingUnit::claimant_in(generations).await;
        let beta = tenant("beta");
        let mut holder = PlayedHolder::beside(&unit);
        let waiting = unit.claim(&beta).await;
        let released = holder.asked_to_release(&beta).await;
        let replaced = unit.released_in(&unit.generations.holder, None, &beta, 7);
        unit.reset_every_branch().await;

        released.answer(Ok(released_with(vec![replaced])));

        let released = holder.asked_to_release(&beta).await;
        released.answer(Ok(released_with(Vec::new())));
        unit.until_counted(&beta, 1, &mut [waiting]).await;
        unit.processor.stop().await;
    });
}

/// A forced recovery begins the next lifetime in the recovered unit alone, and the unit's next owner
/// goes on with its state there. A claimant that learns of the recovery between a key's release and
/// its fetch does not take the state for replaced for good. It asks the next owner, and the key's
/// guest counts on.
#[test]
fn a_key_released_before_its_holders_recovery_keeps_the_state_the_next_owner_has() {
    on_a_node_worker_stack(async {
        let mut unit = CountingUnit::claimant().await;
        let beta = tenant("beta");
        let mut holder = PlayedHolder::beside(&unit);
        let waiting = unit.claim(&beta).await;
        let released = holder.asked_to_release(&beta).await;
        let former = unit.released_in(&unit.generations.holder, None, &beta, 7);
        unit.recover_holder();

        released.answer(Ok(released_with(vec![former])));

        let released = holder.asked_to_release(&beta).await;
        let recovered = unit.released_in(&unit.generations.holder, None, &beta, 7);
        released.answer(Ok(released_with(vec![recovered])));
        unit.until_counted(&beta, 8, &mut [waiting]).await;
        unit.processor.stop().await;
    });
}

/// A node publishes the generations of a reset before it installs the reset's revision. A claim that
/// took a key over in between would let state from before the reset go on in the lifetime the reset
/// begins. So it waits for the revision, and the key's guest begins with the row that waited.
#[test]
fn a_claim_takes_no_state_over_while_its_node_applies_a_reset() {
    on_a_node_worker_stack(async {
        let mut unit = CountingUnit::claimant().await;
        let beta = tenant("beta");
        let mut holder = PlayedHolder::beside(&unit);
        let waiting = unit.claim(&beta).await;
        let released = holder.asked_to_release(&beta).await;
        let replaced = unit.released_in(&unit.generations.holder, None, &beta, 7);
        let reset = unit.close_for_reset(WasmStateResetScope::AllBranches).await;
        unit.prepare(&reset, None).await;
        unit.begin_applying(&reset);

        released.answer(Ok(released_with(vec![replaced])));

        // A claim that waited for nothing would take the state over within the pause.
        sleep(Duration::from_millis(50)).await;
        let taken_over = unit
            .unit
            .state_store()
            .selected_copy(&unit.unit.guest_placement(&beta))
            .expect("the claimant's state of the key reads");
        assert!(
            taken_over.is_none(),
            "the state from before the reset stays in the lifetime it had"
        );
        unit.finish_applying(&reset).await;
        let released = holder.asked_to_release(&beta).await;
        released.answer(Ok(released_with(Vec::new())));
        unit.complete(reset).await;
        unit.until_counted(&beta, 1, &mut [waiting]).await;
        unit.processor.stop().await;
    });
}

/// The holder's node can apply a reset before the claimant's node does. What the holder releases then
/// belongs to a lifetime the claimant's node does not know yet, so the claim waits until its node
/// applied the reset too, and asks the holder again. The key's guest goes on with what it counted
/// in the holder since the reset.
#[test]
fn a_claim_waits_for_a_reset_that_only_its_holders_node_applied() {
    on_a_node_worker_stack(async {
        let mut unit = CountingUnit::claimant().await;
        let beta = tenant("beta");
        let mut holder = PlayedHolder::beside(&unit);
        let every_branch = WasmStateResetScope::AllBranches;
        let mut applied = unit.generations.holder.clone();
        applied.begin_reset(&every_branch);
        // The claimant's node plays the holder's here, and a claim takes whatever is published on
        // its node for a step of its own node. So the holder's part is published before the claim.
        let since_the_reset = unit.released_in(&applied, None, &beta, 2);
        let waiting = unit.claim(&beta).await;
        let released = holder.asked_to_release(&beta).await;
        let reset = unit.close_for_reset(every_branch).await;
        unit.prepare(&reset, None).await;

        released.answer(Ok(released_with(vec![since_the_reset.clone()])));

        // A claim that waited for nothing would ask again within the pause.
        sleep(Duration::from_millis(50)).await;
        assert!(
            holder.commands.try_recv().is_err(),
            "the claim waits until its node applied the reset"
        );
        unit.publish(&reset).await;
        let released = holder.asked_to_release(&beta).await;
        released.answer(Ok(released_with(vec![since_the_reset])));
        unit.complete(reset).await;
        unit.until_counted(&beta, 3, &mut [waiting]).await;
        unit.processor.stop().await;
    });
}

/// A unit whose branch of `zeta` a prepared reset stopped, and the row of that branch which waits
/// for the reset.
async fn unit_with_a_prepared_reset() -> (CountingUnit, AckCompletion) {
    let mut unit = CountingUnit::claimant().await;
    let zeta = tenant("zeta");
    unit.begin(&[&zeta]).await;
    let reset = unit.close_for_reset(WasmStateResetScope::AllBranches).await;
    unit.prepare(&reset, None).await;
    let waiting = unit.send(&zeta).await;
    unit.until_it_took_its_input().await;
    (unit, waiting)
}

/// A schedule change that ends a unit first waits until the unit holds nothing, and the unit's node
/// goes on with a reset only after that change. So a unit that learns that it ends waits for no reset
/// any more: it refuses the rows that wait for one and those that still arrive, and their sources
/// send them again. The change then finds nothing left, though the reset's gate is still closed.
#[test]
fn a_unit_that_learns_that_it_ends_waits_for_no_reset() {
    on_a_node_worker_stack(async {
        let mut unit = CountingUnit::claimant().await;
        let [beta, zeta] = ["beta", "zeta"].map(tenant);
        let _first = unit.send(&zeta).await;
        let claimed = unit.claim(&beta).await;
        unit.until_counted(&zeta, 1, &mut []).await;
        let reset = unit.close_for_reset(WasmStateResetScope::AllBranches).await;
        unit.prepare(&reset, None).await;
        let mut rows = vec![claimed, unit.send(&zeta).await];
        unit.until_it_took_its_input().await;
        assert_eq!(
            answer_among(&mut rows),
            None,
            "the rows wait while the reset goes on"
        );

        UnitTenure::leave(&unit.processor.tenure);

        rows.push(unit.send(&zeta).await);
        for row in rows {
            assert_refused(row).await;
        }
        unit.until_it_took_its_input().await;
        assert_eq!(unit.unit.work_that_keeps_a_change_waiting(), 0);
        assert!(
            unit.unit.is_closed_for(&reset),
            "the unit did not wait until the reset's time ran out"
        );
        unit.processor.stop().await;
    });
}

/// A node can stop while one of its units has a reset prepared. The unit's last lifecycle still
/// names the branch the reset stopped, so the unit comes back with it. The row that waited is
/// refused, and its source sends it again.
#[test]
fn a_unit_that_stops_during_a_reset_still_names_the_branches_it_covers() {
    on_a_node_worker_stack(async {
        let (unit, waiting) = unit_with_a_prepared_reset().await;

        unit.processor.stop().await;

        assert_eq!(unit.unit.stored(), named_branches(&[&tenant("zeta")]));
        assert_refused(waiting).await;
    });
}

/// A unit that is handed over while it has a reset prepared hands over the branch the reset stopped
/// too, in the lifetime it had.
#[test]
fn a_unit_handed_over_during_a_reset_hands_over_the_branches_it_covers() {
    on_a_node_worker_stack(async {
        let (unit, waiting) = unit_with_a_prepared_reset().await;

        let mut lifetimes = Vec::new();
        for branch in unit.processor.handoff().await {
            lifetimes.push((branch.key, branch.incarnation));
        }

        assert_eq!(lifetimes, [(Some(tenant("zeta")), 2)]);
        assert_refused(waiting).await;
    });
}

/// A drop also tells its unit that it ends, but destroys what the unit holds. So a row that waits for
/// a reset is not refused: it is released as done, like every other row of the unit.
#[test]
fn a_unit_dropped_during_a_reset_releases_the_rows_that_wait_for_it() {
    on_a_node_worker_stack(async {
        let (unit, waiting) = unit_with_a_prepared_reset().await;

        unit.processor.discard().await;

        assert_eq!(ack_outcome(waiting).await, AckOutcome::Ack);
    });
}

impl DrivenClaims<'_> {
    /// The next report of a build or a claim that went on beside the unit's commands. The catalog
    /// reads and claims of the test's node fail, and it skips their reports.
    async fn build_report(&mut self) -> ClaimProgress {
        timeout(WAIT, async {
            loop {
                let Some(ProcessorNodeCommand::PartitionClaim(progress)) =
                    self.reports.recv().await
                else {
                    panic!("the unit's claim tasks report their progress");
                };
                if let ClaimProgress::Built { .. } | ClaimProgress::Claimed { result: Ok(_), .. } =
                    progress
                {
                    return progress;
                }
            }
        })
        .await
        .expect("the build ends or gives way")
    }
}

/// Whether `report` asks for the branch of `key` again, in the lifetime 4 its claim brought.
fn asks_again(report: &ClaimProgress, key: &BranchKey) -> bool {
    matches!(
        report,
        ClaimProgress::Claimed {
            key: claimed,
            result: Ok(ClaimedKey::Installed { incarnation: 4, .. }),
            offer: None,
            ..
        } if claimed == key
    )
}

/// The branch a claim brought can wait for memory before it is built, and a reset may have to wait
/// for that memory itself. So the build gives up its place in line as soon as the reset reaches its
/// key, and the unit builds the branch once the reset let go of the key.
#[nervix_primitives::test]
async fn a_claimed_branch_that_waits_for_memory_gives_way_to_a_reset() {
    let unit = RepartitionedUnit::on(small_bulk_executor(), SNAPSHOTS_LATER);
    let beta = tenant("beta");
    unit.store_crashed_unit(&beta).await;
    let mut claims = DrivenClaims::begin(&unit, unit.parts());
    assert!(!claims.runs(&beta));
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    let held = HeldBulkMemory::hold(&unit.executor);
    let Some(install) = claims.progress(installed_claim(&beta, 4)).install else {
        panic!("a claim that brought its key's state asks for the key's branch");
    };
    let mut attempt = install.begin(&claims.context, &claims.template);
    let AttemptProgress::Waiting = attempt.run_until_waiting().await else {
        panic!("the build reads the key's window, which needs room in the held class");
    };
    claims.moves.finish_install_later(install, attempt);
    assert!(held.has_waiter());

    claims
        .moves
        .follow_reset(Some(WasmStateResetScope::AllBranches));

    let report = claims.build_report().await;
    assert!(asks_again(&report, &beta));
    assert!(
        !held.has_waiter(),
        "the build no longer stands in line for the memory"
    );
    claims.moves.follow_reset(None);
    held.release();
    claims.install_reported(&beta, report).await;
}

/// The branch a claim brought can be ready just as a reset reaches its key. The unit drops it, with
/// the memory it holds, and builds it again once the reset let go of the key.
#[nervix_primitives::test]
async fn a_claimed_branch_built_as_a_reset_begins_is_built_again_after_it() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let beta = tenant("beta");
    let mut claims = DrivenClaims::begin(&unit, unit.parts());
    assert!(!claims.runs(&beta));
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    let Some(install) = claims.progress(installed_claim(&beta, 4)).install else {
        panic!("a claim that brought its key's state asks for the key's branch");
    };
    let attempt = install.begin(&claims.context, &claims.template);
    claims.moves.finish_install_later(install, attempt);
    let built = claims.build_report().await;
    assert!(matches!(built, ClaimProgress::Built { .. }));
    claims
        .moves
        .follow_reset(Some(WasmStateResetScope::AllBranches));

    let Some(aside) =
        claims
            .moves
            .set_aside(&claims.context, &claims.template, &claims.parts, built)
    else {
        panic!("a claim that input waits for goes on after the reset");
    };

    assert!(asks_again(&aside, &beta));
    claims.moves.follow_reset(None);
    claims.install_reported(&beta, aside).await;
}

/// A reset can replace a key's guest state on the node while the branch that the key's claim brought
/// is being built. That branch opened the replaced state, so the unit does not install it, and
/// builds the branch again.
#[nervix_primitives::test]
async fn a_claimed_branch_that_opened_replaced_state_is_built_again() {
    let unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
    let mut generations = GuestGenerations::first();
    let (unit, _partition) = counting(unit, &[("beta", 4)], &generations).await;
    let beta = tenant("beta");
    let mut claims = DrivenClaims::begin(&unit, unit.parts());
    assert!(!claims.runs(&beta));
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta]))));
    let Some(install) = claims.progress(installed_claim(&beta, 4)).install else {
        panic!("a claim that brought its key's state asks for the key's branch");
    };
    let built = install
        .begin(&claims.context, &claims.template)
        .outcome()
        .await;
    generations.begin_reset(&WasmStateResetScope::AllBranches);
    publish_generations(&unit, &generations);

    let outcome = claims.progress(ClaimProgress::Built {
        install,
        built: Box::new(built),
    });

    let Some(install) = outcome.install else {
        panic!("the unit asks for the branch once more");
    };
    assert!(!claims.parts.contains_key(&Some(beta.clone())));
    let built = install
        .begin(&claims.context, &claims.template)
        .outcome()
        .await;
    let outcome = claims.progress(ClaimProgress::Built {
        install,
        built: Box::new(built),
    });
    assert!(outcome.install.is_none());
    assert!(claims.parts.contains_key(&Some(beta)));
}

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_claimed_history_tests.rs"]
mod claimed_history;
