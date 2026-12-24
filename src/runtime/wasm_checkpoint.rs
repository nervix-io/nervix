//! The checkpoint that completes every WASM guest callback, and the acknowledgements it holds back.
//!
//! Layer: data plane.
//! - **Owns.** The success acknowledgements one guest callback decides, the checkpoint of the guest
//!   instance the callback leaves behind, reporting every input that waits for that checkpoint
//!   alive, releasing the held acknowledgements once it reached its boundary, and the
//!   parametrizer's transition when it does not.
//! - **Depends on.** Replicated WASM guest state, the runtime's checkpoint stages, the processor's
//!   error policies and reporting, and acknowledgement sets.
//! - **Must not know.** Plexus parsing, placement policy, connector clients, or how stable storage
//!   and replicas are reached.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_wasm::WasmGuestReportExt as _;

use super::*;

/// The success acknowledgements guest callbacks decided, held back until the checkpoint that covers
/// those callbacks reaches its boundary.
///
/// Each hold is one more share of an input's acknowledgement: the input resolves once every
/// delivery the callback made for it resolves and its hold is released. A negative decision
/// resolves the input at once, whatever holds it. Holds live in memory only, for one callback and
/// the checkpoint after it, until that checkpoint commits or fails or its branch task ends.
#[derive(Debug, Default)]
pub(super) struct WasmCheckpointHolds {
    held: Vec<AckSet>,
}

impl WasmCheckpointHolds {
    /// Hold back the success of the input `acks` acknowledges.
    pub(super) fn hold(&mut self, acks: &AckSet) {
        self.held.push(acks.attached());
    }

    /// The acknowledgements these holds keep open.
    pub(super) fn acks(&self) -> impl Iterator<Item = &AckSet> {
        self.held.iter()
    }

    /// Await the `checkpoint` that covers these holds while every input that waits for it is
    /// reported alive: the ones held here, and the `undecided` ones the guest still holds.
    ///
    /// The held inputs are reported as the checkpoint starts and every alive interval it stays
    /// pending. The undecided ones wait for the first full interval, so an ordinary, shorter
    /// checkpoint reports none of them: how long a guest takes to decide an input is not progress
    /// of that input, however many callbacks the guest completes meanwhile.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a checkpoint under way renews the acknowledgements that wait for it"
        )
    )]
    async fn keep_inputs_alive_during<F>(
        &self,
        undecided: &WasmAckMap,
        ack_timing: &SharedRemoteAckTiming,
        checkpoint: F,
    ) -> F::Output
    where
        F: std::future::Future,
    {
        self.ack_alive();
        let waiting = WasmInputsBehindCheckpoint {
            held: self,
            undecided,
        };
        ack_timing
            .keep_alive_while_pending(&waiting, checkpoint)
            .await
    }

    fn ack_alive(&self) {
        for held in &self.held {
            held.ack_alive();
        }
    }

    /// Release the holds, once the checkpoint that covers them reached its boundary.
    fn release(self) {
        for held in self.held {
            held.ack_success();
        }
    }
}

/// Every input that waits for one checkpoint: the ones its callback decided, whose success it holds
/// back, and the ones the guest still holds, because the branch runs no callback that could decide
/// them before the checkpoint ended.
///
/// A checkpoint in progress is progress of both: their ingestor must not time them out and send
/// them again while the checkpoint is still on its way to its boundary.
struct WasmInputsBehindCheckpoint<'a> {
    held: &'a WasmCheckpointHolds,
    undecided: &'a WasmAckMap,
}

impl AcknowledgementKeepalive for WasmInputsBehindCheckpoint<'_> {
    fn needs_keepalive(&self) -> bool {
        !self.held.held.is_empty() || !self.undecided.is_empty()
    }

    fn keep_alive(&self) {
        self.held.ack_alive();
        for context in self.undecided.values() {
            context.acks.ack_alive();
        }
    }
}

/// What a WASM guest callback reports its failures through.
#[derive(Clone, Copy)]
pub(super) struct WasmCallbackReporting<'a> {
    pub(super) runtime: &'a Runtime,
    pub(super) domain: &'a DomainName,
    pub(super) node_kind: ModelKind,
    pub(super) processor: &'a ModelName,
    /// The domain's routing, whose processor's own error arms handle a failed callback's inputs.
    pub(super) routing: Option<&'a DomainRoutingSnapshot>,
    /// The branch the callback ran in, which each failed input keeps.
    pub(super) key: &'a Option<BranchKey>,
    pub(super) execution_now: Timestamp,
}

impl WasmCallbackReporting<'_> {
    /// Offers the failure of a callback that reported lineage for none of the inputs the branch
    /// holds to the processor's own error arms, once for each of those inputs, with the input as
    /// the arms' `input`. What an arm grants each input is held back until the checkpoint that
    /// completes the callback.
    pub(super) async fn fail_held_inputs<C: error_stack::Context>(
        self,
        ack_map: &mut WasmAckMap,
        holds: &mut WasmCheckpointHolds,
        class: MessageErrorClass,
        error: &Report<C>,
    ) {
        let held = std::mem::take(ack_map);
        let reason = format!("{error:#}");
        for context in held.into_values() {
            nervix_primitives::task::consume_budget().await;
            holds.hold(&context.acks);
            let WasmAckContext {
                acks,
                metadata,
                input_batch,
                input_row,
            } = context;
            let record = RuntimeRow::new(input_batch, input_row, metadata).verified(
                "the held input's row was recorded from this very batch when the guest took it",
            );
            self.runtime
                .handle_structured_message_error(MessageErrorHandling {
                    routing: self.routing,
                    domain: self.domain,
                    node_kind: self.node_kind,
                    node: self.processor,
                    arms: Some(ErrorArmsSite::Node),
                    message: RelayMessage {
                        key: self.key.clone(),
                        record,
                        acks,
                    },
                    error: RaisedMessageError {
                        reference: nervix_primitives::time::uuid_v7(),
                        class,
                        message: reason.clone(),
                        operation: MessageErrorOperation::Wasm,
                        operation_index: None,
                        fields: SortedSet::new(),
                        occurred_at: self.execution_now,
                        external_code: None,
                        retry_after: None,
                    },
                    partial_output: None,
                    materialized_state: HashMap::default(),
                    ingest_metadata: None,
                    execution_now: self.execution_now,
                })
                .await;
        }
    }

    /// Report a guest callback that failed and offer its failure to the processor's own error
    /// arms for every input the branch holds.
    ///
    /// A callback that exhausted an execution limit leaves the guest's store unusable, so the
    /// instance is discarded and the next work recreates it from the committed checkpoint.
    pub(super) async fn fail_callback(
        self,
        failure: Report<nervix_wasm::WasmGuestError>,
        instance: &mut Option<Box<WasmLiveInstance>>,
        ack_map: &mut WasmAckMap,
        holds: &mut WasmCheckpointHolds,
    ) {
        let resource_limit_exceeded = failure.is_resource_limit_exceeded();
        let module = &instance
            .as_ref()
            .verified("a guest callback only runs on a branch that holds an instance")
            .module;
        let reported = module.guest_failure(failure, None);
        // A guest that exhausted MAX FUEL, MAX MEMORY or MAX TABLE ELEMENTS ran into a declared
        // limit; any other failed callback, a trap among them, is the guest breaking its contract.
        let class = if resource_limit_exceeded {
            MessageErrorClass::LIMIT
        } else {
            MessageErrorClass::INTERNAL
        };
        self.fail_held_inputs(ack_map, holds, class, &reported)
            .await;
        if resource_limit_exceeded {
            *instance = None;
        }
    }

    /// Complete a guest callback: checkpoint the guest instance it leaves behind, and release the
    /// acknowledgements the callback decided once that checkpoint reached its boundary. Until then
    /// the inputs the callback decided, and the ones the guest still holds, are reported alive.
    ///
    /// A callback that leaves no instance behind added nothing to guest state that the committed
    /// checkpoint lacks, so its decisions are released at once. A checkpoint that fails leaves the
    /// previous committed checkpoint in place and ends the instance, whose state nothing committed:
    /// every acknowledgement the callback decided, and every input the instance still buffers, is
    /// negatively acknowledged, and the next work for the branch recreates the guest from the
    /// committed checkpoint.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the bounded guest checkpoint executor owns its generic effects")
    )]
    pub(super) async fn complete_callback(
        self,
        ack_timing: &SharedRemoteAckTiming,
        replicated_state: &ReplicatedWasmProcessorState,
        instance: &mut Option<Box<WasmLiveInstance>>,
        ack_map: &mut WasmAckMap,
        holds: WasmCheckpointHolds,
        execution_now: Timestamp,
    ) {
        let Some(live) = instance.as_mut() else {
            holds.release();
            return;
        };
        let checkpoint = holds
            .keep_inputs_alive_during(
                ack_map,
                ack_timing,
                checkpoint_wasm_instance(self.runtime, replicated_state, live, execution_now),
            )
            .await;
        match checkpoint {
            Ok(()) => holds.release(),
            Err(failure) => {
                let buffered = std::mem::take(ack_map);
                let withheld = holds
                    .acks()
                    .chain(buffered.values().map(|context| &context.acks));
                self.runtime.handle_internal_processor_error_for_acks(
                    self.domain,
                    self.node_kind,
                    self.processor,
                    withheld,
                    &failure,
                );
                *instance = None;
            }
        }
    }
}

/// Checkpoint the state of `live` and wait until the checkpoint reached its boundary.
///
/// The checkpoint is refused before the guest is asked to save when this node no longer holds the
/// state's lifetime or ownership. Every failure leaves the committed checkpoint where it was and
/// records the failure in the branch's checkpoint progress.
pub(super) async fn checkpoint_wasm_instance(
    runtime: &Runtime,
    state: &ReplicatedWasmProcessorState,
    live: &mut WasmLiveInstance,
    execution_now: Timestamp,
) -> error_stack::Result<(), WasmInstanceError> {
    let _publication = runtime.backup_publication(&state.placement.domain);
    #[cfg(feature = "testing")]
    hold_checkpoint_at(runtime, state, crate::WasmCheckpointWindow::BeforeCapture).await;
    let boundary = match runtime.wasm_checkpoint_boundary(state) {
        Ok(boundary) => boundary,
        Err(error) => {
            state.record_failed();
            return Err(live.module.authority_failure(error));
        }
    };
    let saved = live
        .guest
        .save_state_with_spare_capacity(
            nervix_wasm::WasmExecutionContext::new(execution_now),
            super::wasm_guest_save::GuestSave::SEAL_CAPACITY,
        )
        .await;
    let bytes = match saved {
        Ok(bytes) => bytes,
        Err(error) => {
            state.record_failed();
            return Err(live.module.guest_failure(error, None));
        }
    };
    let captured = state.capture(bytes, live.module.lifetime, boundary);
    let revision = captured.revision();
    #[cfg(feature = "testing")]
    hold_checkpoint_at(runtime, state, crate::WasmCheckpointWindow::AfterCapture).await;
    let durable = match runtime.persist_wasm_checkpoint(state, captured).await {
        Ok(durable) => durable,
        Err(error) => {
            state.record_failed();
            return Err(live.module.persistence_failure(error, revision));
        }
    };
    #[cfg(feature = "testing")]
    hold_checkpoint_at(
        runtime,
        state,
        crate::WasmCheckpointWindow::AfterLocalDurability,
    )
    .await;
    let completed = match runtime.confirm_wasm_checkpoint(state, durable).await {
        Ok(completed) => completed,
        Err(error) => {
            state.record_failed();
            return Err(live.module.persistence_failure(error, revision));
        }
    };
    #[cfg(feature = "testing")]
    hold_checkpoint_at(
        runtime,
        state,
        crate::WasmCheckpointWindow::BeforeAcknowledgement,
    )
    .await;
    state.commit(completed);
    Ok(())
}

/// Hold this checkpoint at `window` while a scenario has armed it, so the scenario can end the node
/// with the checkpoint exactly that far.
#[cfg(feature = "testing")]
async fn hold_checkpoint_at(
    runtime: &Runtime,
    state: &ReplicatedWasmProcessorState,
    window: crate::WasmCheckpointWindow,
) {
    runtime
        .inner
        .fault_injection
        .pause_wasm_checkpoint_if_armed(
            &state.placement.domain,
            &state.placement.identifier,
            window,
        )
        .await;
}

/// Checkpoint the guest state an ownership handoff transfers, and wait until it reached its
/// boundary.
///
/// The instance is kept whatever happens. No callback runs between the branch's last committed
/// checkpoint and this one, so the instance holds exactly the committed state, and the handoff
/// that asked for the checkpoint decides what becomes of the branch.
pub(super) async fn checkpoint_wasm_guest_state(
    runtime: &Runtime,
    processor: &ModelName,
    replicated_state: &ReplicatedWasmProcessorState,
    live: &mut WasmLiveInstance,
    execution_now: Timestamp,
) -> OwnershipHandoffResult<()> {
    checkpoint_wasm_instance(runtime, replicated_state, live, execution_now)
        .await
        .change_context_lazy(|| OwnershipHandoffError::WasmCheckpoint {
            processor: processor.clone(),
        })
}

/// Every input token the validated output of one callback decides: carried into an output row, or
/// given a terminal decision.
pub(super) fn wasm_callback_decided_tokens(outputs: &[WasmMaterializedOutput]) -> HashSet<u64> {
    let mut decided = HashSet::default();
    for output in outputs {
        for row in &output.acks.rows {
            for token in &row.tokens {
                decided.insert(token.0);
            }
        }
        for decision in &output.acks.acked {
            for token in &decision.tokens {
                decided.insert(token.0);
            }
        }
        for decision in &output.acks.nacked {
            for token in &decision.tokens {
                decided.insert(token.0);
            }
        }
        for decision in &output.acks.message_errors {
            for token in &decision.tokens {
                decided.insert(token.0);
            }
        }
    }
    decided
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::collections::BTreeSet;

    use nervix_models::{ClusterNodeName, SchemaFingerprint, WasmProcessorLimits};
    use nervix_primitives::time::{sleep, timeout};
    use nonzero_ext::nonzero;

    use super::*;
    use crate::{
        runtime::test_fixtures::{
            attach_loopback_cluster, compiled_wasm_guest, domain, named, quiet_wasm_guest,
            test_schema, wasm_input_for_values,
        },
        runtime_ack::{AckOutcome, AckProgress},
    };

    /// How long the ingestor of an input lets the input stay silent before it sends it again.
    const ACK_TIMEOUT: Duration = Duration::from_secs(30);
    /// How long the replica of a slow checkpoint takes to store it.
    const REPLICA_STORES_AFTER: Duration = Duration::from_secs(90);

    /// A held input stays unresolved after every other share of it succeeded, and resolves only
    /// when the hold is released.
    #[nervix_primitives::test]
    async fn a_held_input_resolves_only_once_its_hold_is_released() {
        let (acks, completion) = AckSet::root();
        let mut holds = WasmCheckpointHolds::default();
        holds.hold(&acks);
        acks.ack_success();
        let completion = nervix_primitives::task::spawn(completion.wait());
        nervix_primitives::task::yield_now().await;
        assert!(
            !completion.is_finished(),
            "an input must not be acknowledged before the checkpoint that covers it completes"
        );

        holds.release();
        let outcome = timeout(Duration::from_secs(1), completion)
            .await
            .expect("releasing the hold resolves the input")
            .expect("the completion task must not panic");
        assert_eq!(outcome, AckOutcome::Ack);
    }

    /// A checkpoint still under way reports the inputs it holds alive to their ingestor, so the
    /// ingestor's `ACK TIMEOUT` does not send them again, and leaves them unresolved until it ends.
    #[nervix_primitives::test]
    async fn a_checkpoint_under_way_keeps_its_held_inputs_alive() {
        let (acks, mut completion) = AckSet::root();
        let mut holds = WasmCheckpointHolds::default();
        holds.hold(&acks);
        acks.ack_success();
        let (finish_checkpoint, checkpoint_finished) =
            nervix_primitives::sync::oneshot::channel::<()>();

        {
            let timing = SharedRemoteAckTiming::default();
            let no_input_undecided = WasmAckMap::default();
            let checkpoint =
                holds.keep_inputs_alive_during(&no_input_undecided, &timing, checkpoint_finished);
            let mut checkpoint = std::pin::pin!(checkpoint);
            let progress = nervix_primitives::select! {
                biased;
                _ = &mut checkpoint => panic!("the checkpoint has not finished"),
                progress = completion.wait_for_progress() => progress,
            };
            assert_eq!(progress, AckProgress::Alive);

            finish_checkpoint
                .send(())
                .assured("the checkpoint future is still awaited above");
            checkpoint
                .await
                .assured("the checkpoint finished through its sender above");
        }
        holds.release();
        let outcome = timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("releasing the hold resolves the input");
        assert_eq!(outcome, AckOutcome::Ack);
    }

    /// A checkpoint that ends within one alive interval, as one ordinarily does, reports no input
    /// its guest still holds. A guest that never decides an input therefore keeps it from its
    /// ingestor no longer than `ACK TIMEOUT`, however many callbacks it completes for other rows.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_short_checkpoint_does_not_report_an_input_its_guest_still_holds() {
        let (undecided, completion) = AckSet::root();
        let input_schema = test_schema(&[("value", ParseAsType::I32)]);
        let (_, mut held) = wasm_input_for_values(&input_schema, &[1]).await;
        held.get_mut(&1)
            .expect("the envelope issues one token per value, from 1")
            .acks = undecided;
        let timing = SharedRemoteAckTiming::default();
        let shorter_than_an_interval = timing.ack_alive_interval() / 2;
        let before = completion.remote_progress();

        for _ in 0..4 {
            WasmCheckpointHolds::default()
                .keep_inputs_alive_during(&held, &timing, sleep(shorter_than_an_interval))
                .await;
        }

        assert_eq!(
            completion.remote_progress(),
            before,
            "checkpoints shorter than an alive interval must not restart an undecided input's wait"
        );
    }

    /// A guest cannot decide an input while the checkpoint of its last callback is under way, so
    /// the branch reports that input alive too. A replica that stores the checkpoint later than the
    /// input's ingestor waits therefore costs time only: the ingestor does not send the input
    /// again, and the end of the checkpoint leaves the input to its guest.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_slow_checkpoint_keeps_the_inputs_its_guest_has_not_decided_alive() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let processor = named::<ModelName>("holding_guest");
        let owner = named::<ClusterNodeName>("node-1");
        let replica = named::<ClusterNodeName>("node-2");
        attach_loopback_cluster(&runtime, &owner).await;
        runtime.publish_state_assignment(
            DomainNodeRef::node_in(domain.clone(), ModelKind::WasmProcessor, processor.clone()),
            ScheduledStateAssignment {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    wasm_state_generations: Some(nervix_models::WasmStateGenerations::first()),
                },
                checkpoint_owners: Some(CheckpointOwners {
                    primary: Some(owner.clone()),
                    executors: BTreeSet::from([owner]),
                    replicas: BTreeSet::from([replica.clone()]),
                }),
            },
        );
        let placement = runtime
            .state_placement(
                &domain,
                RuntimeStateKind::WasmProcessor,
                ModelKind::WasmProcessor,
                processor.clone(),
                None,
            )
            .expect("the published assignment places the processor's state");
        let state = runtime
            .replicated_wasm_processor_state(placement)
            .expect("a runtime without a state store starts the state empty");

        let input_schema = test_schema(&[("value", ParseAsType::I32)]);
        let module = WasmBranchModule {
            processor: processor.clone(),
            branch: None,
            lifetime: nervix_branches::BranchLifetime::new(None),
            resource: ResourceId::new(domain.clone(), named("holding_guest"), 1),
            file: "guest.wasm".to_string(),
        };
        let init = module.branch_init(&named("events"), &input_schema, &[]);
        let live = compiled_wasm_guest(runtime.executor(), quiet_wasm_guest("i32.const 0"))
            .await
            .instantiate_branch(
                runtime.executor(),
                module,
                WasmProcessorLimits {
                    max_fuel: nonzero!(1_000_000u64),
                    max_memory_bytes: nonzero!(1_048_576u64),
                    max_table_elements: 0,
                },
                init,
                Timestamp::from_unix_nanos(0),
                None,
            )
            .await
            .expect("the fixture guest initializes");
        let mut instance = Some(Box::new(live));

        let (undecided, mut completion) = AckSet::root();
        let (_, mut held) = wasm_input_for_values(&input_schema, &[1]).await;
        held.get_mut(&1)
            .expect("the envelope issues one token per value, from 1")
            .acks = undecided;
        let reporting = WasmCallbackReporting {
            runtime: &runtime,
            domain: &domain,
            node_kind: ModelKind::WasmProcessor,
            processor: &processor,
            routing: None,
            key: &None,
            execution_now: Timestamp::from_unix_nanos(0),
        };
        {
            let timing = SharedRemoteAckTiming::default();
            let mut callback = std::pin::pin!(reporting.complete_callback(
                &timing,
                &state,
                &mut instance,
                &mut held,
                WasmCheckpointHolds::default(),
                Timestamp::from_unix_nanos(0),
            ));
            nervix_primitives::select! {
                biased;
                () = &mut callback => panic!("the checkpoint ended before its replica stored it"),
                waited = completion.wait_while_alive(ACK_TIMEOUT) => {
                    panic!("the ingestor stopped waiting for an input its guest holds: {waited:?}")
                }
                () = sleep(REPLICA_STORES_AFTER) => {}
            }
            let stored = state
                .inspection()
                .state
                .latest_revision
                .expect("the checkpoint waiting for its replica was captured");
            state.replication().record(&replica, stored.get());
            callback.await;
        }

        let input = held
            .remove(&1)
            .expect("the end of the checkpoint leaves the input to its guest");
        input.acks.no_ack("the guest refused the input");
        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck("the guest refused the input".to_string()),
            "only the guest answers an input it had not decided"
        );
    }

    /// Withholding a hold negatively acknowledges the input even after its deliveries succeeded.
    #[nervix_primitives::test]
    async fn a_withheld_input_is_negatively_acknowledged() {
        let (acks, completion) = AckSet::root();
        let mut holds = WasmCheckpointHolds::default();
        holds.hold(&acks);
        acks.ack_success();
        for held in holds.acks() {
            held.no_ack("the checkpoint did not reach its boundary");
        }

        let outcome = timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("a withheld input resolves at once");
        assert_eq!(
            outcome,
            AckOutcome::NoAck("the checkpoint did not reach its boundary".to_string())
        );
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "wasm_checkpoint_shuttle_tests.rs"]
mod shuttle_tests;
