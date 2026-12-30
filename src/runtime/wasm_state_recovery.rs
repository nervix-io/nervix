//! What this node does when a WASM guest refuses the snapshot it was handed.
//!
//! Layer: data plane.
//!
//! - **Owns.** The request an owner raises for a refused guest-state lifetime, once for as long as
//!   it waits for an answer.
//! - **Depends on.** The branch's guest-state placement and the channel the control plane drains.
//! - **Must not know.** Consensus, schedules, entity gates, or how a reset is coordinated. Whether
//!   a refused lifetime still has an attempt left is decided from committed state, not here.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

/// One refused guest-state lifetime, as its owner reports it to the control plane.
/// The configured queue counts distinct lifetimes, each retained until a decision; an overflowing
/// request reports the refusal as usual and leaves the raise to a later record.
///
/// The placement and the refused generation are read from one another at construction and are never
/// set apart, so a request cannot name a placement of one lifetime and a generation of another.
#[derive(Debug)]
pub(crate) struct WasmStateRecoveryRequest {
    placement: RuntimeStatePlacement,
    generation: WasmStateGeneration,
    /// The branch lifetime whose save was refused, absent for unparametrized execution.
    incarnation: Option<u64>,
    rejection: WasmSavedStateRejection,
    unit: Option<Unit>,
    /// Held until the control plane has answered. Without it, every record arriving for a refused
    /// branch would ask the leader the same question again, one cluster round trip per record, and
    /// get the same answer, because the budget is decided from committed state.
    _waiting: WaitingWasmRequest,
}

impl WasmStateRecoveryRequest {
    /// The branch-local guest state whose saved snapshot was refused.
    pub(crate) fn placement(&self) -> &RuntimeStatePlacement {
        &self.placement
    }

    /// The domain the refused branch executes in.
    pub(crate) fn domain(&self) -> &DomainName {
        &self.placement.domain
    }

    /// The WASM processor whose branch was refused.
    pub(crate) fn processor(&self) -> &ModelName {
        &self.placement.identifier
    }

    /// The guest-state lifetime the owner was refused.
    pub(crate) const fn generation(&self) -> WasmStateGeneration {
        self.generation
    }

    /// The unit whose placement holds the refused guest state.
    pub(crate) fn placement_unit(&self) -> Unit {
        self.placement.unit
    }

    /// The key of the refused branch, absent for unparametrized execution.
    pub(crate) fn key(&self) -> Option<&BranchKey> {
        self.placement.branch_key.as_ref()
    }

    /// The branch lifetime whose save was refused, absent for unparametrized execution.
    pub(crate) const fn incarnation(&self) -> Option<u64> {
        self.incarnation
    }

    /// The guest's verdict on the refused snapshot.
    pub(crate) const fn rejection(&self) -> WasmSavedStateRejection {
        self.rejection
    }

    /// The reset target this refused lifetime selects: the branch that was refused, or the
    /// processor's explicit unparametrized execution.
    pub(crate) fn target(&self) -> WasmStateResetTarget {
        let key = BranchKey::to_remote_key(&self.placement.branch_key);
        if key.is_parametrized() {
            match self.unit {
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
}

impl Runtime {
    /// A cold lifetime request keeps the installed unit when field hashing cannot address it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "one admitted guest reset or claimed refused guest generation",
            bound = "one installed-domain lookup; its synchronous guard ends before the request \
                     is sent",
            reason = "unit selection follows the refused-lifetime claim or the branch's \
                      guest-reset fence"
        )
    )]
    pub(super) fn wasm_lifetime_unit(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        unit: Unit,
    ) -> Option<Unit> {
        let execution = self.inner.executions.get(domain)?;
        let node = execution
            .revision
            .nodes
            .get(&NodeRef::new(ModelKind::WasmProcessor, processor.clone()))?;
        let inherited = node
            .resolved_parametrization
            .as_ref()
            .and_then(|parametrization| parametrization.partitions())
            .is_some_and(|partitions| partitions.is_inherited())
            || node
                .partition_transition
                .as_ref()
                .is_some_and(|transition| transition.previous.is_inherited());
        inherited.then_some(unit)
    }

    /// Start draining the refused guest-state lifetimes this node raises.
    ///
    /// Called once while the node starts. Until it is, a branch that is refused reports the refusal
    /// and raises nothing, which is also what a node with no reachable leader would achieve.
    pub(crate) fn attach_wasm_state_recovery_coordinator(
        &self,
    ) -> mpsc::Receiver<WasmStateRecoveryRequest> {
        let (sender, receiver) =
            mpsc::channel(self.inner.data_plane.wasm_recovery_capacity().arch_into());
        self.inner
            .wasm_state_recovery_requests
            .store(Some(StdArc::new(sender)));
        receiver
    }

    /// Raise the refused guest-state lifetime of one branch, unless it is already raised.
    pub(in crate::runtime) fn raise_wasm_state_recovery(
        &self,
        state: &ReplicatedWasmProcessorState,
        lifetime: nervix_branches::BranchLifetime,
        rejection: WasmSavedStateRejection,
    ) {
        let placement = state.placement();
        let RuntimeState::WasmProcessor { generation, .. } = placement.state else {
            return;
        };
        let Some(sender) = self.inner.wasm_state_recovery_requests.load_full() else {
            return;
        };
        let Some(waiting) = state.recovery.begin() else {
            return;
        };
        let request = WasmStateRecoveryRequest {
            placement: placement.clone(),
            generation,
            incarnation: lifetime.incarnation(),
            rejection,
            unit: self.wasm_lifetime_unit(&placement.domain, &placement.identifier, placement.unit),
            _waiting: waiting,
        };
        if sender.try_send(request).is_err() {
            // The control plane has either stopped draining, which happens as the node stops, or
            // is already deciding this many distinct lifetimes. The request that was not sent has
            // ended, so the branch's next record raises it again.
            return;
        }
        info!(
            domain = %placement.domain.as_str(),
            processor = %placement.identifier.as_str(),
            generation = %generation,
            %rejection,
            "raised a refused WASM guest-state lifetime for recovery"
        );
    }

    /// Report a recovery the control plane refused or could not complete.
    ///
    /// The report is the only witness that an opted-in processor is not going to recover on its
    /// own, so it reaches the observers a runtime error reaches rather than this node's log alone.
    pub(crate) fn report_wasm_state_recovery_failure(
        &self,
        placement: &RuntimeStatePlacement,
        failure: &str,
    ) {
        self.inner.events.report_error(format!(
            "wasm processor '{}' rejected-state recovery failed in domain '{}': {failure}",
            placement.identifier.as_str(),
            placement.domain.as_str()
        ));
    }
}
