//! Completing a WASM guest callback: its output, the save of the guest it leaves behind, and the
//! acknowledgements the save holds back.
//!
//! Layer: data plane.
//! - **Owns.** The success acknowledgements one guest callback decides, saving the guest instance
//!   the callback leaves behind, releasing those acknowledgements once the save is in memory, and
//!   discarding the instance of a callback that failed.
//! - **Depends on.** Replicated WASM guest state, the runtime's check that this node still holds
//!   it, what the processor's unit was told of its state, output dispatch, the processor's error
//!   policies and reporting, and acknowledgement sets.
//! - **Must not know.** Plexus parsing, placement policy, connector clients, or when a save is
//!   offered to replicas and written to storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_wasm::WasmGuestReportExt as _;

use super::{state_replication::StateReplicationError, *};

/// The success acknowledgements one guest callback decided, held back until the guest's state is
/// saved after it.
///
/// Each hold is one more share of an input's acknowledgement: the input resolves once every
/// delivery the callback made for it resolves and its hold is released. A negative decision
/// resolves the input at once, whatever holds it. Holds live in memory only, for one callback and
/// the save after it, until that save is made or fails or its branch task ends.
#[derive(Debug, Default)]
pub(super) struct WasmCallbackHolds {
    held: Vec<AckSet>,
}

impl WasmCallbackHolds {
    /// Hold back the success of the input `acks` acknowledges.
    pub(super) fn hold(&mut self, acks: &AckSet) {
        self.held.push(acks.attached());
    }

    /// The acknowledgements these holds keep open.
    fn acks(&self) -> impl Iterator<Item = &AckSet> {
        self.held.iter()
    }

    /// Release the holds, once the guest's state is saved.
    fn release(self) {
        for held in self.held {
            held.ack_success();
        }
    }
}

/// A guest that is saving its state is progress of the inputs it decided: their ingestor must not
/// time them out and send them again meanwhile.
impl AcknowledgementKeepalive for WasmCallbackHolds {
    fn keep_alive(&self) {
        for held in &self.held {
            held.ack_alive();
        }
    }
}

/// What a WASM guest callback reports its failures through.
#[derive(Clone, Copy)]
pub(super) struct WasmCallbackReporting<'a> {
    runtime: &'a Runtime,
    executor: &'a Executor,
    domain: &'a DomainName,
    node_kind: ModelKind,
    processor: &'a ModelName,
    /// The domain's routing, whose processor's own error arms handle a failed callback's inputs.
    routing: Option<&'a DomainRoutingSnapshot>,
    /// The branch the callback ran in, which each failed input keeps.
    key: &'a Option<BranchKey>,
    execution_now: Timestamp,
}

impl<'a> WasmCallbackReporting<'a> {
    pub(super) fn of(
        branch: &'a BranchRuntime,
        node_kind: ModelKind,
        processor: &'a ModelName,
        execution_now: Timestamp,
    ) -> Self {
        Self {
            runtime: &branch.runtime,
            executor: &branch.executor,
            domain: &branch.domain,
            node_kind,
            processor,
            routing: branch.routing_snapshot.as_deref(),
            key: &branch.key,
            execution_now,
        }
    }

    /// Offers the failure of a callback that decided none of the inputs the branch holds to the
    /// processor's own error arms, once for each of those inputs, with the input as the arms'
    /// `input`. No save follows a failed callback, so what an arm grants an input holds at once.
    pub(super) async fn fail_held_inputs<C: error_stack::Context>(
        self,
        ack_map: &mut WasmAckMap,
        class: MessageErrorClass,
        error: &Report<C>,
    ) {
        let held = std::mem::take(ack_map);
        let reason = format!("{error:#}");
        for context in held.into_values() {
            nervix_primitives::task::consume_budget().await;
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
                    executor: self.executor,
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

    /// Reports a failure after the callback decided its inputs, and negatively acknowledges every
    /// input it decided and every input its guest still buffered.
    fn refuse_inputs(
        self,
        holds: &WasmCallbackHolds,
        ack_map: &mut WasmAckMap,
        failure: &Report<WasmInstanceError>,
    ) {
        let buffered = std::mem::take(ack_map);
        let refused = holds
            .acks()
            .chain(buffered.values().map(|context| &context.acks));
        self.runtime.handle_internal_processor_error_for_acks(
            self.domain,
            self.node_kind,
            self.processor,
            refused,
            failure,
        );
    }
}

/// One guest callback that returned, with everything completing it takes.
pub(super) struct WasmCallbackCompletion<'a> {
    pub(super) branch: &'a mut BranchRuntime,
    pub(super) node_kind: ModelKind,
    pub(super) processor: &'a ModelName,
    pub(super) output_routes: &'a mut RelayProcessorOutputsNode,
    pub(super) input_schema: &'a Arc<CompiledSchema>,
    pub(super) output_schemas: &'a [(RelayName, Arc<CompiledSchema>)],
    pub(super) replicated_state: &'a ReplicatedWasmProcessorState,
    pub(super) callback: WasmCallbackOutput,
    /// Where the rows the guest builds without carrying any input start their roots.
    pub(super) result_roots: &'a NewRowRoots,
    /// What those rows come from: the input the callback took, or the guest's own clock.
    pub(super) origin: WorkOrigin,
    pub(super) execution_now: Timestamp,
}

impl WasmCallbackCompletion<'_> {
    /// Complete the callback that returned `returned`: dispatch the output it emitted, save the
    /// guest's state in memory, and then release the acknowledgements the callback decided. The
    /// copies on the disk and on the replicas follow on their own, so nothing here waits for one.
    ///
    /// The branch gets its instance back only once all of that succeeded. A callback that failed,
    /// emitted output the host refuses, or left a guest that cannot save leaves its instance
    /// discarded and its state unsaved, so the next work recreates the guest from the newest save
    /// and nothing an answered input did is undone. A failed callback decided no input, so each
    /// input the branch holds goes to the processor's own error arms. A guest that cannot save
    /// already decided its inputs, and all of them are negatively acknowledged.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the bounded guest save owns its generic effects")
    )]
    pub(super) async fn complete(
        self,
        returned: Result<Vec<nervix_wasm::WasmEnvelope>, Report<nervix_wasm::WasmGuestError>>,
        instance: &mut Option<Box<WasmLiveInstance>>,
        ack_map: &mut WasmAckMap,
    ) {
        let Self {
            branch,
            node_kind,
            processor,
            output_routes,
            input_schema,
            output_schemas,
            replicated_state,
            callback,
            result_roots,
            origin,
            execution_now,
        } = self;
        let mut live = instance
            .take()
            .verified("a guest callback only runs on a branch that holds an instance");
        let outputs = match returned {
            Ok(outputs) => outputs,
            Err(failure) => {
                // A guest that exhausted MAX FUEL, MAX MEMORY or MAX TABLE ELEMENTS ran into a
                // declared limit; any other failed callback, a trap among them, is the guest
                // breaking its contract.
                let class = if failure.is_resource_limit_exceeded() {
                    MessageErrorClass::LIMIT
                } else {
                    MessageErrorClass::INTERNAL
                };
                let failure = live.module.guest_failure(failure, None);
                // The guest's memory is free for other work while the arms dispatch.
                drop(live);
                WasmCallbackReporting::of(branch, node_kind, processor, execution_now)
                    .fail_held_inputs(ack_map, class, &failure)
                    .await;
                return;
            }
        };
        let key = branch.key.clone();
        let mut holds = WasmCallbackHolds::default();
        let dispatched = dispatch_wasm_output_envelopes(
            WasmOutputContext {
                branch: &mut *branch,
                node_kind,
                processor,
                output_routes,
                input_schema,
                output_schemas,
                key: &key,
                module: &live.module,
                callback,
                result_roots,
                origin,
                execution_now,
            },
            outputs,
            ack_map,
            &mut holds,
        )
        .await;
        let reporting = WasmCallbackReporting::of(branch, node_kind, processor, execution_now);
        match dispatched {
            WasmOutputDispatch::Dispatched => {}
            WasmOutputDispatch::Refused(failure) => {
                drop(live);
                // Output the guest is not allowed to produce is the guest breaking its contract.
                reporting
                    .fail_held_inputs(ack_map, MessageErrorClass::INTERNAL, &failure)
                    .await;
                return;
            }
            WasmOutputDispatch::CutShort(failure) => {
                reporting.refuse_inputs(&holds, ack_map, &failure);
                return;
            }
        }
        let saved = branch
            .remote_ack_timing
            .keep_alive_while(
                &holds,
                save_wasm_callback(branch, replicated_state, &mut live, execution_now),
            )
            .await;
        match saved {
            Ok(()) => {
                *instance = Some(live);
                holds.release();
            }
            Err(failure) => reporting.refuse_inputs(&holds, ack_map, &failure),
        }
    }
}

/// Save the guest a callback leaves behind in `live`, for which the callback's acknowledgements
/// wait.
///
/// The guest is not asked to save once a change on this node has told the unit that another node
/// went on from an earlier copy of its state. The state's assignment still names this node then,
/// and does so until the unit ends. A save would confirm the callback's rows into a state nobody
/// goes on from. What the guest made of them is on its way already, so a row that nobody sends
/// again still leaves its result.
pub(super) async fn save_wasm_callback(
    branch: &BranchRuntime,
    state: &ReplicatedWasmProcessorState,
    live: &mut WasmLiveInstance,
    execution_now: Timestamp,
) -> error_stack::Result<(), WasmInstanceError> {
    if branch.leaves_state_behind() {
        state.record_failed_save();
        let left_behind = Report::new(StateReplicationError::Superseded {
            placement: state.placement().clone(),
        });
        return Err(live.module.authority_failure(left_behind));
    }
    save_wasm_instance(&branch.runtime, state, live, execution_now).await
}

/// Make the state of `live` the branch's newest save.
///
/// The guest is not asked to save once this node no longer holds the lifetime or the ownership of
/// the state. A failure leaves the newest save where it was, and the branch's inspection shows it
/// until the next save.
///
/// The rows of the callback the save follows are on their way already. A quiesced backup's cut
/// taken between the two would archive those rows where they arrived beside the guest from before it
/// emitted them, and the restored guest would emit them again. So the save registers with the cut
/// before the guest is asked for it, and a cut waits for a guest that is saving.
///
/// A save that has not registered when a cut asks for its instant waits until the cut has ended.
/// The cut has read the windows by then, so a result one of them hands on since is still among its
/// archived rows, and a guest archived with it would count it again after a restore.
async fn save_wasm_instance(
    runtime: &Runtime,
    state: &ReplicatedWasmProcessorState,
    live: &mut WasmLiveInstance,
    execution_now: Timestamp,
) -> error_stack::Result<(), WasmInstanceError> {
    let _publication = runtime
        .backup_publication_after_cuts(&state.placement().domain)
        .await;
    if let Err(error) = runtime.check_wasm_state_authority(state) {
        state.record_failed_save();
        return Err(live.module.authority_failure(error));
    }
    let spare_capacity = super::wasm_guest_save::SealedGuestSave::seal_capacity_for(
        &live.guest.scheduled_timeouts(),
    );
    let returned = live
        .guest
        .save_state_with_spare_capacity(
            nervix_wasm::WasmExecutionContext::new(execution_now),
            spare_capacity,
        )
        .await;
    let bytes = match returned {
        Ok(bytes) => bytes,
        Err(error) => {
            state.record_failed_save();
            return Err(live.module.guest_failure(error, None));
        }
    };
    let timeouts = live.guest.scheduled_timeouts();
    state.save_with_timeouts(bytes, live.module.lifetime, &timeouts);
    live.guest.mark_timeouts_saved();
    Ok(())
}

/// Save the guest state an ownership handoff transfers.
///
/// The instance is kept whatever happens. Only a flush that emitted nothing ran since the branch's
/// newest save, so the instance decided no input the save lacks, and the handoff that asked for
/// this one decides what becomes of the branch.
pub(super) async fn save_wasm_guest_for_handoff(
    runtime: &Runtime,
    processor: &ModelName,
    replicated_state: &ReplicatedWasmProcessorState,
    live: &mut WasmLiveInstance,
    execution_now: Timestamp,
) -> OwnershipHandoffResult<()> {
    save_wasm_instance(runtime, replicated_state, live, execution_now)
        .await
        .change_context_lazy(|| OwnershipHandoffError::WasmSave {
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
    use nervix_primitives::time::timeout;

    use super::*;
    use crate::runtime_ack::{AckOutcome, AckProgress};

    /// A held input stays unresolved after every other share of it succeeded, and resolves only
    /// when the hold is released.
    #[nervix_primitives::test]
    async fn a_held_input_resolves_only_once_its_hold_is_released() {
        let (acks, completion) = AckSet::root();
        let mut holds = WasmCallbackHolds::default();
        holds.hold(&acks);
        acks.ack_success();
        let completion = nervix_primitives::task::spawn(completion.wait());
        nervix_primitives::task::yield_now().await;
        assert!(
            !completion.is_finished(),
            "an input must not be acknowledged before the guest's state is saved after it"
        );

        holds.release();
        let outcome = timeout(Duration::from_secs(1), completion)
            .await
            .expect("releasing the hold resolves the input")
            .expect("the completion task must not panic");
        assert_eq!(outcome, AckOutcome::Ack);
    }

    /// A guest that is still saving reports the inputs it decided alive to their ingestor, so the
    /// ingestor's `ACK TIMEOUT` does not send them again, and leaves them unresolved until it ends.
    #[nervix_primitives::test]
    async fn a_guest_that_is_saving_keeps_its_held_inputs_alive() {
        let (acks, mut completion) = AckSet::root();
        let mut holds = WasmCallbackHolds::default();
        holds.hold(&acks);
        acks.ack_success();
        let (finish_save, save_finished) = nervix_primitives::sync::oneshot::channel::<()>();

        {
            let timing = SharedRemoteAckTiming::default();
            let saving = timing.keep_alive_while(&holds, save_finished);
            let mut saving = std::pin::pin!(saving);
            let progress = nervix_primitives::select! {
                biased;
                _ = &mut saving => panic!("the save has not finished"),
                progress = completion.wait_for_progress() => progress,
            };
            assert_eq!(progress, AckProgress::Alive);

            finish_save
                .send(())
                .assured("the save's future is still awaited above");
            saving
                .await
                .assured("the save finished through its sender above");
        }
        holds.release();
        let outcome = timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("releasing the hold resolves the input");
        assert_eq!(outcome, AckOutcome::Ack);
    }

    /// Refusing a held input negatively acknowledges it even after its deliveries succeeded.
    #[nervix_primitives::test]
    async fn a_refused_held_input_is_negatively_acknowledged() {
        let (acks, completion) = AckSet::root();
        let mut holds = WasmCallbackHolds::default();
        holds.hold(&acks);
        acks.ack_success();
        for held in holds.acks() {
            held.no_ack("the guest could not save its state");
        }

        let outcome = timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("a refused input resolves at once");
        assert_eq!(
            outcome,
            AckOutcome::NoAck("the guest could not save its state".to_string())
        );
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "wasm_checkpoint_shuttle_tests.rs"]
mod shuttle_tests;
