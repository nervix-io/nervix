//! What a WASM guest asks for when it wants the state lifetime it runs in replaced.
//!
//! Layer: data plane.
//!
//! - **Owns.** The branch-local fence a requesting guest leaves behind, the request that branch
//!   hands over, and the requests this node holds until they are coordinated.
//! - **Depends on.** Branch keys, WASM state generations, and the runtime handle.
//! - **Must not know.** Consensus, entity gates, the interconnect, or how a reset is coordinated.
//!   Coordinating one is the control plane's, and a branch task only asks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_interconnect::WasmStateResetTarget;
use nervix_models::WasmStateGeneration;
use nervix_primitives::sync::{
    atomic::{AtomicBool, Ordering},
    blocking,
};

use super::*;

/// Whether a branch's guest may still run, or has asked for the state lifetime it ran in to be
/// replaced.
///
/// A guest that asked leaves nothing behind that a later callback could continue from: its
/// instance is dropped with its timers, and the state the callback would have checkpointed is
/// exactly what the reset discards. The fence is what keeps the branch from quietly instantiating
/// the guest again from the committed checkpoint of the lifetime being replaced, which is the one
/// state the guest asked never to see again. It ends with the branch task, which the coordinated
/// reset stops before it starts a fresh one.
#[derive(Debug)]
pub(super) enum WasmGuestStateResetFence {
    /// No reset was requested; the guest runs normally.
    Open,
    /// The guest asked for a new state lifetime, from the generation named here. Every input the
    /// branch accepts until the coordinated reset stops it is negatively acknowledged, so its
    /// source redelivers it into the fresh lifetime.
    Closed { generation: WasmStateGeneration },
}

impl WasmGuestStateResetFence {
    /// Why this branch refuses the work it accepts, or `None` while its guest still runs in the
    /// state lifetime it has.
    pub(super) fn refusal(&self, processor: &ModelName) -> Option<String> {
        let Self::Closed { generation } = self else {
            return None;
        };
        Some(format!(
            "wasm processor '{}' guest requested a new state lifetime, replacing generation \
             {generation}",
            processor.as_str()
        ))
    }
}

/// The branch whose guest asked for a new state lifetime.
///
/// One branch has at most one request waiting: a guest that asks again before the coordinator took
/// the last one leaves that one in place, and a fenced branch runs no callback that could ask.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GuestWasmStateResetBranch {
    domain: DomainName,
    processor: ModelName,
    branch: Option<BranchKeyFingerprint>,
    unit: Option<Unit>,
}

/// One branch's guest asking for the state lifetime it ran in to be replaced.
#[derive(Debug)]
pub(crate) struct GuestWasmStateResetRequest {
    branch: GuestWasmStateResetBranch,
    key: Option<BranchKey>,
    generation: WasmStateGeneration,
    /// Held until the coordinator takes the request, so its branch leaves no second one behind.
    waiting: Option<WaitingWasmRequest>,
}

/// Whether the request a branch left with the control plane still waits there. The branch holds it
/// beside its guest state, so the node keeps no list of the branches that asked.
#[derive(Debug, Default)]
pub(super) struct OutstandingWasmRequest(Arc<AtomicBool>);

/// A branch's request while it waits. The branch may ask again once this is dropped, whichever way
/// the request ends.
#[derive(Debug)]
pub(super) struct WaitingWasmRequest(Arc<AtomicBool>);

impl OutstandingWasmRequest {
    /// Begin a request, or nothing while the branch's last one still waits.
    pub(super) fn begin(&self) -> Option<WaitingWasmRequest> {
        if self.0.swap(true, Ordering::AcqRel) {
            return None;
        }
        Some(WaitingWasmRequest(self.0.clone()))
    }
}

impl Drop for WaitingWasmRequest {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl GuestWasmStateResetRequest {
    pub(super) fn new(
        domain: DomainName,
        processor: ModelName,
        key: Option<BranchKey>,
        generation: WasmStateGeneration,
        unit: Option<Unit>,
    ) -> Self {
        let branch = GuestWasmStateResetBranch {
            domain,
            processor,
            branch: key.as_ref().map(BranchKey::fingerprint),
            unit,
        };
        Self {
            branch,
            key,
            generation,
            waiting: None,
        }
    }

    pub(crate) fn domain(&self) -> &DomainName {
        &self.branch.domain
    }

    pub(crate) fn processor(&self) -> &ModelName {
        &self.branch.processor
    }

    pub(crate) fn branch_fingerprint(&self) -> Option<&BranchKeyFingerprint> {
        self.branch.branch.as_ref()
    }

    /// The key of the branch that asked, absent for unparametrized execution.
    pub(crate) fn key(&self) -> Option<&BranchKey> {
        self.key.as_ref()
    }

    pub(crate) fn unit(&self) -> Option<Unit> {
        self.branch.unit
    }

    /// The generation the guest asked from. A reset that already replaced it has answered this
    /// request, so a coordinator that observes a later generation has nothing left to do.
    pub(crate) fn generation(&self) -> WasmStateGeneration {
        self.generation
    }

    /// The exact scope this request selects: the one branch whose guest asked, and never another
    /// processor, domain, or branch.
    pub(crate) fn target(&self) -> WasmStateResetTarget {
        let key = BranchKey::to_remote_key(&self.key);
        if key.is_parametrized() {
            match self.branch.unit {
                Some(unit) => WasmStateResetTarget::BranchInUnit {
                    unit,
                    key: Box::new(key),
                },
                None => WasmStateResetTarget::Branch(key),
            }
        } else {
            WasmStateResetTarget::Unparametrized
        }
    }

    /// The stable reference this request is coordinated under.
    ///
    /// It is derived from the branch and the generation the guest asked from, so every request the
    /// guests of one state lifetime make resolves to the same coordinated reset and replaces that
    /// lifetime once, while the first request made from the lifetime that replaced it resolves to
    /// the next reset.
    /// Non-security BLAKE3: deduplicates a selected branch/generation reset; it grants no authority.
    pub(crate) fn reference(&self) -> CommandExecutionReference {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"nervix/wasm-guest-state-reset");
        hasher.update(self.branch.domain.as_str().as_bytes());
        hasher.update(&[0]);
        hasher.update(self.branch.processor.as_str().as_bytes());
        hasher.update(&[0]);
        match self.branch.branch.as_ref() {
            Some(fingerprint) => hasher.update(fingerprint.fingerprint()),
            None => hasher.update(&[0]),
        };
        if let Some(unit) = self.branch.unit {
            match unit.kind() {
                nervix_models::UnitKind::Single => {
                    hasher.update(&[0]);
                }
                nervix_models::UnitKind::Partition(partition) => {
                    hasher.update(&[1]);
                    hasher.update(&partition.to_be_bytes());
                }
                nervix_models::UnitKind::Instance(instance) => {
                    hasher.update(&[2]);
                    hasher.update(&instance.to_be_bytes());
                }
            }
        }
        hasher.update(&u64::from(self.generation).to_be_bytes());
        let digest = hasher.finalize().to_hex();
        CommandExecutionReference::parse(format!("wasm-guest-reset.{digest}"))
            .assured("a fixed prefix and a hex digest are a valid command execution reference")
    }
}

/// The branch whose guest asked, and what the branch needs to hand the request over.
pub(super) struct WasmGuestStateResetContext<'a> {
    pub(super) branch: &'a BranchRuntime,
    pub(super) processor: &'a ModelName,
    pub(super) replicated_state: &'a ReplicatedWasmProcessorState,
}

impl WasmGuestStateResetContext<'_> {
    /// Hand this branch's request for a new state lifetime to the node, and return the generation
    /// it asked from.
    fn hand_over(&self) -> WasmStateGeneration {
        let generation = self.replicated_state.generation();
        let request = GuestWasmStateResetRequest::new(
            self.branch.domain.clone(),
            self.processor.clone(),
            self.branch.key.clone(),
            generation,
            self.branch.runtime.wasm_lifetime_unit(
                &self.branch.domain,
                self.processor,
                self.branch.owner.unit,
            ),
        );
        self.branch
            .runtime
            .request_guest_wasm_state_reset(request, &self.replicated_state.guest_reset);
        generation
    }
}

/// Refuse the input a fenced branch accepted, and ask again for the state lifetime it is waiting
/// for.
///
/// Coordinating a reset can fail for reasons that leave this branch running and fenced, such as
/// another alteration holding the domain. The branch cannot run a callback that would ask again,
/// so the input it refuses is what re-states the request. A reset that already completed stopped
/// this task before the new lifetime started, so nothing a later task hands over belongs to a
/// generation that is gone.
pub(super) fn refuse_fenced_wasm_branch_input(
    context: WasmGuestStateResetContext<'_>,
    refusal: &str,
    batches: Vec<RelayRecordBatch>,
) {
    for batch in batches {
        for ack in batch.acks.iter() {
            ack.no_ack(refusal);
        }
    }
    context.hand_over();
}

/// Settle the callback whose guest asked for a new state lifetime, and hand the request over.
///
/// `outcome` is what that callback returned. The request is terminal for everything the callback
/// left uncommitted, so the output it emitted is dropped here rather than dispatched, and every
/// input the branch holds — the ones the callback decided and the ones the guest still buffers —
/// is negatively acknowledged for its source to redeliver into the new lifetime. A callback that
/// failed while asking is still asking, so its failure is reported and the request stands.
///
/// Nothing is checkpointed: the state this callback would save is the state the reset discards,
/// and the committed checkpoint it would replace is the one the guest asked never to be restored
/// from. The live instance is dropped with its pending timeouts, and the fence closes so the
/// branch cannot instantiate the guest again from that same committed checkpoint while it waits.
pub(super) fn request_wasm_guest_state_reset(
    context: WasmGuestStateResetContext<'_>,
    outcome: Result<Vec<nervix_wasm::WasmEnvelope>, Report<nervix_wasm::WasmGuestError>>,
    instance: &mut Option<Box<WasmLiveInstance>>,
    ack_map: &mut WasmAckMap,
    fence: &mut WasmGuestStateResetFence,
) {
    if let Err(failure) = outcome {
        let module = &instance
            .as_ref()
            .verified("a guest callback only runs on a branch that holds an instance")
            .module;
        let reported = module.guest_failure(failure, None);
        context
            .branch
            .runtime
            .events()
            .report_error(format!("{reported:#}"));
    }
    let generation = context.hand_over();
    *fence = WasmGuestStateResetFence::Closed { generation };
    *instance = None;
    let refusal = fence
        .refusal(context.processor)
        .verified("the fence closed immediately above");
    for discarded in std::mem::take(ack_map).values() {
        discarded.acks.no_ack(refusal.clone());
    }
}

/// The guest-requested state resets that wait until the control plane coordinates them.
///
/// They live in memory only. A node that stops before a request is coordinated loses it, and the
/// guest that recreated from the same committed checkpoint asks again from its next callback,
/// because asking is never proof that a new lifetime became durable.
///
/// Each branch holds whether its own request still waits, so the queue never holds more than one
/// request per branch that runs a guest here.
pub(in crate::runtime) struct PendingGuestWasmStateResets {
    requests: mpsc::UnboundedSender<GuestWasmStateResetRequest>,
    /// The end the coordinator takes once, as the node starts. Requests made before wait in it.
    unclaimed: blocking::Mutex<Option<mpsc::UnboundedReceiver<GuestWasmStateResetRequest>>>,
}

impl Default for PendingGuestWasmStateResets {
    fn default() -> Self {
        let (requests, receiver) = mpsc::unbounded_channel();
        Self {
            requests,
            unclaimed: blocking::Mutex::new(Some(receiver)),
        }
    }
}

/// The coordinator's end of the node's guest-requested state resets.
pub(crate) struct GuestWasmStateResets(mpsc::UnboundedReceiver<GuestWasmStateResetRequest>);

impl GuestWasmStateResets {
    /// The next request, or nothing once the node's runtime has gone. Its branch may ask again from
    /// here on: what it asks while this request is coordinated is coordinated after it.
    pub(crate) async fn next(&mut self) -> Option<GuestWasmStateResetRequest> {
        let mut request = self.0.recv().await?;
        request.waiting = None;
        Some(request)
    }
}

impl Runtime {
    /// Hand over a branch's request for a new guest-state lifetime, unless `outstanding` says its
    /// last one still waits.
    ///
    /// The branch fences itself before it asks, so the request it leaves here is the whole of what
    /// it still expects from this node.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a guest reset request ends that branch callback lifetime before handover",
            key = "guest branch and state generation",
            bound = "one waiting request per fenced guest branch, which the branch itself records"
        )
    )]
    pub(super) fn request_guest_wasm_state_reset(
        &self,
        mut request: GuestWasmStateResetRequest,
        outstanding: &OutstandingWasmRequest,
    ) {
        info!(
            domain = request.domain().as_str(),
            processor = request.processor().as_str(),
            scope = %BranchScope::from(&request.key),
            generation = %request.generation,
            "wasm guest requested a new branch state lifetime"
        );
        let Some(waiting) = outstanding.begin() else {
            return;
        };
        request.waiting = Some(waiting);
        self.inner
            .guest_wasm_state_resets
            .requests
            .send(request)
            .means_shutdown("guest state reset coordinator");
    }

    /// Take the node's end of the guest-requested state resets. The one coordinator calls it once,
    /// while the node starts.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the node's one coordinator attaches once as it starts"
        )
    )]
    pub(crate) fn attach_guest_wasm_state_reset_coordinator(&self) -> GuestWasmStateResets {
        let receiver = self.inner.guest_wasm_state_resets.unclaimed.lock().take();
        GuestWasmStateResets(
            receiver.assured("the node starts one coordinator of guest state resets"),
        )
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;
    use crate::captured_logs::CapturedLogs;

    fn tenant(tenant: &str) -> Option<BranchKey> {
        Some(
            BranchKey::from_fields([(
                FieldName::try_from("tenant").expect("the field name must be valid"),
                RuntimeValue::String(tenant.to_string()),
            )])
            .expect("a one-field branch key must build"),
        )
    }

    fn request(
        tenant_key: Option<BranchKey>,
        generation: WasmStateGeneration,
    ) -> GuestWasmStateResetRequest {
        GuestWasmStateResetRequest::new(
            DomainName::try_from("events").expect("the domain name must be valid"),
            ModelName::try_from("counting_guest").expect("the processor name must be valid"),
            tenant_key,
            generation,
            None,
        )
    }

    #[test]
    fn a_retained_inherited_guests_request_keeps_its_unit_without_fabricating_partition_provenance()
    {
        let make = |unit| {
            GuestWasmStateResetRequest::new(
                DomainName::try_from("events").assured("valid domain"),
                ModelName::try_from("guest").assured("valid processor"),
                tenant("alpha"),
                WasmStateGeneration::FIRST,
                Some(unit),
            )
        };
        let first = make(Unit::partition(3));
        let second = make(Unit::partition(1));
        assert_ne!(first.reference(), second.reference());
        let WasmStateResetTarget::BranchInUnit { unit, key } = first.target() else {
            panic!("the target names its actual unit");
        };
        assert_eq!(unit, Unit::partition(3));
        assert!(key.inherited_origin().is_none());
    }

    /// Every request a branch's guests make from one state lifetime coordinates as one reset.
    #[test]
    fn requests_from_one_branch_and_generation_share_one_reference() {
        let first = request(tenant("alpha"), WasmStateGeneration::FIRST);
        let second = request(tenant("alpha"), WasmStateGeneration::FIRST);

        assert_eq!(first.reference(), second.reference());
    }

    /// The first request made from the lifetime a reset produced coordinates as the next reset,
    /// rather than resolving to the one that already completed.
    #[test]
    fn a_request_from_the_next_generation_has_its_own_reference() {
        let replaced = request(tenant("alpha"), WasmStateGeneration::FIRST);
        let replacement = request(
            tenant("alpha"),
            WasmStateGeneration::try_from(2).expect("generation 2 is valid"),
        );

        assert_ne!(replaced.reference(), replacement.reference());
    }

    #[test]
    fn sibling_branches_of_one_processor_have_their_own_references() {
        let alpha = request(tenant("alpha"), WasmStateGeneration::FIRST);
        let beta = request(tenant("beta"), WasmStateGeneration::FIRST);
        let unparametrized = request(None, WasmStateGeneration::FIRST);

        assert_ne!(alpha.reference(), beta.reference());
        assert_ne!(alpha.reference(), unparametrized.reference());
    }

    /// A request selects the branch that asked and nothing else, so a guest can never name a
    /// sibling branch or the processor as a whole.
    #[test]
    fn a_request_targets_only_the_branch_whose_guest_asked() {
        let alpha = request(tenant("alpha"), WasmStateGeneration::FIRST);

        let WasmStateResetTarget::Branch(fields) = alpha.target() else {
            panic!("a parametrized request must select its own branch");
        };
        assert_eq!(
            BranchKey::from_remote_key(fields).expect("the selected key must decode"),
            tenant("alpha")
        );
        assert_eq!(
            request(None, WasmStateGeneration::FIRST).target(),
            WasmStateResetTarget::Unparametrized
        );
    }

    /// A guest that asks again before its request is taken leaves one behind, so the coordinator
    /// never runs the same reset twice. Once it is taken, what the branch asks is kept for after it.
    #[nervix_primitives::test]
    async fn a_branch_leaves_one_request_until_the_coordinator_takes_it() {
        let runtime = Runtime::new();
        let mut resets = runtime.attach_guest_wasm_state_reset_coordinator();
        let (alpha, beta) = (
            OutstandingWasmRequest::default(),
            OutstandingWasmRequest::default(),
        );
        let ask = |name: &str, outstanding: &OutstandingWasmRequest| {
            runtime.request_guest_wasm_state_reset(
                request(tenant(name), WasmStateGeneration::FIRST),
                outstanding,
            );
        };
        let reference = |name: &str| request(tenant(name), WasmStateGeneration::FIRST).reference();

        ask("alpha", &alpha);
        ask("alpha", &alpha);
        ask("beta", &beta);

        let first = resets.next().await.assured("alpha asked");
        assert_eq!(first.reference(), reference("alpha"));
        ask("alpha", &alpha);
        let second = resets.next().await.assured("beta asked");
        assert_eq!(
            second.reference(),
            reference("beta"),
            "alpha's repeated request left nothing behind"
        );
        let third = resets.next().await.assured("alpha asked again");
        assert_eq!(third.reference(), reference("alpha"));
        assert!(
            resets.0.try_recv().is_err(),
            "each branch left one request at a time"
        );
    }

    /// The record a guest's request leaves names the branch by the fingerprint of its key, the
    /// text `DESCRIBE` prints for it, because a branch schema may declare the key's fields
    /// `SENSITIVE`.
    #[test]
    fn a_requested_reset_logs_its_branch_by_fingerprint() {
        let runtime = Runtime::new();

        let logs = CapturedLogs::of(|| {
            for key in [tenant("acme-secret"), None] {
                runtime.request_guest_wasm_state_reset(
                    request(key, WasmStateGeneration::FIRST),
                    &OutstandingWasmRequest::default(),
                );
            }
        });

        let lines = logs.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 2, "{logs}");
        assert!(
            lines[0].contains(
                "scope=branch 3525112b62a3c2262596c624543a4333a324f9e7bc945c6031936604e166af12"
            ),
            "{logs}"
        );
        assert!(lines[1].contains("scope=unparametrized"), "{logs}");
        assert!(!logs.contains("acme-secret"), "{logs}");
    }
}
