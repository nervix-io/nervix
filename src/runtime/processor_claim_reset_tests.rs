//! What a processor unit does with a moving key while a reset replaces its WASM guest state.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the claims that report to a unit, and of the input that reaches it, while a
//!   reset covers their key: what the key's guest starts from once the reset ended, and that every
//!   row that waited runs once.
//! - **Depends on.** The claimant unit of the claim settlement tests, the production supervisor
//!   loop, a guest that counts its input and the runtime's entity gates.
//! - **Must not know.** How the control plane drives a reset on several nodes, or how a key's state
//!   travels between them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{
    CoordinationIdentity, EntityGateTargets, ResourceName, WasmProcessorLimits,
    WasmRejectedStatePolicy, WasmStateGenerations, WasmStateReset,
};

use super::*;
use crate::runtime::test_fixtures::compiled_wasm_guest;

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

/// A reset of guest state as the control plane drives it on the unit's node, whose gate it holds
/// from before the preparation until the reset ended.
struct DrivenReset {
    reset: WasmStateReset,
    gate: CoordinationIdentity,
}

/// The claimant as the unit of a WASM processor whose guest counts its branch's batches. Its
/// partition's table names `beta`, which the unit takes over from its holder, as the lifetime 4.
struct CountingUnit {
    unit: RepartitionedUnit,
    /// The generations of guest state this node runs the processor under.
    generations: WasmStateGenerations,
    input: RelayBroadcast<RelayRecordBatch>,
    processor: RunningProcessor,
    _partition: TestBranchPartition,
}

impl CountingUnit {
    async fn start() -> Self {
        let mut unit = RepartitionedUnit::new(SNAPSHOTS_LATER);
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
        let partition = unit.follow_partition();
        partition.replace(1, [(tenant("beta"), 4)]);
        unit.fixture
            .publish_relay_schemas(&unit.runtime, &unit.domain);
        let generations = WasmStateGenerations::first();
        publish_generations(&unit, &generations);
        let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
        let processor = unit.start(&input).await;
        Self {
            unit,
            generations,
            input,
            processor,
            _partition: partition,
        }
    }

    /// Hands the unit one row of `key`, and waits until the unit claims the key from its holder.
    async fn claim(&self, key: &BranchKey) -> AckCompletion {
        let waiting = self.unit.send(&self.input, key, 20).await;
        report_catalog(&self.processor, &[key]).await;
        self.unit.until_counts(ONE_CLAIM).await;
        waiting
    }

    /// Reports that the claim of `key` brought its state, which counted `batches` where it came
    /// from. As the claim does, this stores the state under the generation this node runs under.
    async fn claim_brings(&self, key: &BranchKey, batches: u64) {
        self.unit
            .runtime
            .inner
            .state_store
            .clone()
            .expect("the runtime has a state store")
            .persist_latest_snapshot(&self.guest_placement(key), 1, &batches.to_le_bytes())
            .expect("the claimed checkpoint is stored");
        report(&self.processor, installed_claim(key, 4)).await;
    }

    fn guest_placement(&self, key: &BranchKey) -> RuntimeStatePlacement {
        self.unit
            .runtime
            .owner_state_placement_for_unit(
                &self.unit.domain,
                RuntimeStateKind::WasmProcessor,
                ModelKind::WasmProcessor,
                self.unit.fixture.processor.clone(),
                self.unit.transition.unit,
                Some(key.clone()),
            )
            .expect("the processor's unit has a published state identity")
    }

    /// How many batches the guest of `key` had counted when it saved last, in the generation this
    /// node runs under, or `None` while no branch of the key runs in that generation.
    fn counted(&self, key: &BranchKey) -> Option<u64> {
        let states = &self.unit.runtime.inner.replicated_wasm_processor_states;
        let state = states.get(&self.guest_placement(key))?.clone();
        let saved = state
            .newest_save()
            .expect("the key's branch has not left the unit")?;
        let batches = saved
            .bytes()
            .try_into()
            .expect("the counting guest saves one 64-bit count");
        Some(u64::from_le_bytes(batches))
    }

    /// Waits until the guest of `key` counted `batches`. The guest answers none of the rows it
    /// counts, so an answer to one of `rows` means that the unit refused it.
    async fn until_counted(&self, key: &BranchKey, batches: u64, rows: &mut [AckCompletion]) {
        let counted = timeout(WAIT, async {
            while self.counted(key) != Some(batches) {
                for row in rows.iter_mut() {
                    if let Some(AckProgress::Complete(answer)) =
                        row.wait_for_progress().now_or_never()
                    {
                        panic!(
                            "a row of the key was answered with {answer:?} while its guest had \
                             counted {:?}",
                            self.counted(key),
                        );
                    }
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
    async fn close_for_reset(&self, scope: WasmStateResetScope) -> DrivenReset {
        let gate = CoordinationIdentity::new(named("node-1"), 1, 1);
        self.unit
            .runtime
            .engage_entity_gate_operation(
                &gate,
                &self.unit.domain,
                &[],
                &EntityGateTargets::Entities(vec![self.unit.fixture.template.owner.node.clone()]),
                EntityGatePurpose::WasmStateReset(scope),
                EntityGateLease {
                    deadline: Instant::now() + WAIT,
                    reason: "a reset of the counting guest",
                },
            )
            .await
            .expect("the reset holds the processor's gate");
        let request =
            CommandExecutionReference::parse("reset-counter").expect("the reference is valid");
        DrivenReset {
            reset: WasmStateReset::publishing(request, scope, WasmStateResetReason::Operator),
            gate,
        }
    }

    /// Has the unit prepare `driven`, whose branch is `branch` when it covers only one.
    async fn prepare(&self, driven: &DrivenReset, branch: Option<BranchKey>) {
        self.processor
            .reset_command(|response| ProcessorNodeCommand::PrepareWasmStateReset {
                preparation: WasmStateResetPreparation {
                    request: driven.reset.request().clone(),
                    scope: *driven.reset.scope(),
                    branch_key: branch,
                    published: false,
                    reason: driven.reset.reason(),
                },
                response,
            })
            .await
            .expect("the unit prepares the reset");
    }

    /// Publishes the generation `driven` begins and has the unit commit it.
    async fn publish(&mut self, driven: &DrivenReset) {
        self.generations.begin_reset(driven.reset.scope());
        publish_generations(&self.unit, &self.generations);
        self.apply(driven.reset.clone()).await;
    }

    /// Tells the unit that every unit committed `driven`, and opens the unit again.
    async fn complete(&self, driven: DrivenReset) {
        let DrivenReset { mut reset, gate } = driven;
        reset.mark_ready();
        self.apply(reset).await;
        self.unit
            .runtime
            .release_entity_gate_operation(&gate, &self.unit.domain)
            .await
            .expect("the reset releases its gate");
    }

    async fn apply(&self, reset: WasmStateReset) {
        self.processor
            .reset_command(|response| ProcessorNodeCommand::ApplyWasmStateReset { reset, response })
            .await
            .expect("the unit applies the reset's phase");
    }
}

/// Publishes the state identity of the processor of `unit` on its node, whose guest state is in
/// `generations`, as the committed schedule does.
fn publish_generations(unit: &RepartitionedUnit, generations: &WasmStateGenerations) {
    let owner = &unit.fixture.template.owner;
    unit.runtime.publish_unit_state_assignment(
        DomainNodeUnitRef::new(owner.node.in_domain(&unit.domain), owner.unit),
        ScheduledStateAssignment {
            identity: ScheduledStateIdentity {
                schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                inferencer_model: None,
                wasm_state_generations: Some(generations.clone()),
            },
            checkpoint_owners: None,
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
        },
    );
}

/// A claim can bring a key's old state after its unit prepared a reset and before the reset is
/// published. The reset covers the key wherever it was, so the key's guest starts from nothing: the
/// row that waited for the claim is the first one it counts.
#[nervix_primitives::test]
async fn a_claim_that_reports_between_a_resets_preparation_and_its_commit_starts_its_key_afresh() {
    let mut unit = CountingUnit::start().await;
    let beta = tenant("beta");
    let waiting = unit.claim(&beta).await;
    let reset = unit.close_for_reset(WasmStateResetScope::AllBranches).await;
    unit.prepare(&reset, None).await;

    unit.claim_brings(&beta, 7).await;
    unit.publish(&reset).await;
    unit.complete(reset).await;

    unit.until_counted(&beta, 1, &mut [waiting]).await;
    unit.processor.stop().await;
}
