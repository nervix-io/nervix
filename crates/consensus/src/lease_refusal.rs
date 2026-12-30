//! A test harness's refusal of a consensus write, made the way a leader whose lease
//! lapsed refuses a write.
//!
//! Layer: engines and infrastructure; arming is exposed only to test harnesses.
//! - **Owns.** One armed refusal of a command execution write, a licensing write or a domain stop's
//!   ending proposal, and whether a proposal met it.
//! - **Depends on.** The vocabulary's execution references and domain names, and asynchronous
//!   synchronization.
//! - **Must not know.** How the refusal is classified, answered or recovered.

use crate::ConsensusCommand;

#[cfg(not(any(test, feature = "testing")))]
#[derive(Clone, Default)]
pub(crate) struct LeaseRefusal(());

#[cfg(not(any(test, feature = "testing")))]
impl LeaseRefusal {
    pub(crate) async fn take(&self, _: &ConsensusCommand) -> bool {
        false
    }
}

#[cfg(any(test, feature = "testing"))]
pub(crate) use enabled::NamedWrite;
#[cfg(any(test, feature = "testing"))]
pub use enabled::{CommandWrite, LeaseRefusal, LicensingWrite};

#[cfg(any(test, feature = "testing"))]
mod enabled {
    use nervix_models::{
        CommandExecutionReference, DomainName, UnitWrite, WasmStateReset, WasmStateResetPhase,
    };
    use nervix_primitives::sync::{Arc, Mutex};

    use super::*;
    use crate::DomainChange;

    /// A write of a command execution a test harness names: the proposal a refusal is armed for, or
    /// the committed entry whose application is held back.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum CommandWrite {
        /// The proposal that admits the execution.
        Admission,
        /// The proposal that records the execution's outcome.
        Finalization,
        /// The proposal that acquires one domain's mutation lease before its cut.
        DomainMutationAcquisition,
        /// The proposal that releases one domain's mutation lease after its cut.
        DomainMutationRelease,
        /// The conditional proposal that releases an orphaned model-alteration pause.
        PauseRecovery,
        /// The proposal that begins the guest-state lifetime the execution's WASM reset creates.
        WasmResetPublication,
        /// The proposal that records the execution's WASM reset as ready.
        WasmResetReadiness,
    }

    /// A licensing write a test harness names: the proposal a refusal is armed for, or the committed
    /// entry whose application is held back.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum LicensingWrite {
        /// The proposal that records an observed licensing deadline.
        TimeAdvance,
        /// The proposal that starts or joins a stop because the licensing gate closed.
        StopRequest,
        /// The proposal that installs an activation.
        Activation,
        /// The proposal that applies a refreshed decision.
        RefreshedDecision,
        /// The proposal that installs the trust documents a service answer carries.
        Trust,
        /// The proposal that releases the activation.
        Release,
        /// The proposal that records the service's confirmation of a release.
        ReleaseConfirmation,
        /// The proposal that starts a cluster key rotation.
        RotationStart,
        /// The proposal that installs the rotated key with the decision the service answered.
        RotationCompletion,
        /// The proposal that abandons a key rotation the service refused.
        RotationAbandonment,
    }

    impl LicensingWrite {
        fn for_proposal(command: &ConsensusCommand) -> Option<Self> {
            match command {
                ConsensusCommand::AdvanceLicensingTime { .. } => Some(Self::TimeAdvance),
                ConsensusCommand::RequestDomainStop { request, .. }
                    if matches!(request.as_ref(), nervix_models::StopRequest::Licensing(_)) =>
                {
                    Some(Self::StopRequest)
                }
                ConsensusCommand::ActivateLicense { .. } => Some(Self::Activation),
                ConsensusCommand::ApplyLicenseDecision { .. } => Some(Self::RefreshedDecision),
                ConsensusCommand::InstallTrustDocuments { .. } => Some(Self::Trust),
                ConsensusCommand::ReleaseLicense { .. } => Some(Self::Release),
                ConsensusCommand::ConfirmRelease { .. } => Some(Self::ReleaseConfirmation),
                ConsensusCommand::BeginClusterKeyRotation { .. } => Some(Self::RotationStart),
                ConsensusCommand::CompleteClusterKeyRotation { .. } => {
                    Some(Self::RotationCompletion)
                }
                ConsensusCommand::AbandonClusterKeyRotation { .. } => {
                    Some(Self::RotationAbandonment)
                }
                _ => None,
            }
        }
    }

    /// A write a test harness names.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub(crate) enum NamedWrite {
        Command {
            reference: CommandExecutionReference,
            write: CommandWrite,
        },
        Licensing(LicensingWrite),
        /// The proposal that ends one domain's stop.
        DomainStopEnding {
            domain: DomainName,
        },
    }

    impl NamedWrite {
        pub(crate) fn for_proposal(command: &ConsensusCommand) -> Option<Self> {
            if let Some(write) = LicensingWrite::for_proposal(command) {
                return Some(Self::Licensing(write));
            }
            let (reference, write) = match command {
                ConsensusCommand::AdmitCommandExecution { execution, .. } => {
                    (&execution.reference, CommandWrite::Admission)
                }
                ConsensusCommand::FinishCommandExecution { reference, .. } => {
                    (reference, CommandWrite::Finalization)
                }
                ConsensusCommand::AcquireCommandDomainMutation { reference, .. } => {
                    (reference, CommandWrite::DomainMutationAcquisition)
                }
                ConsensusCommand::ReleaseCommandDomainMutation { reference, .. } => {
                    (reference, CommandWrite::DomainMutationRelease)
                }
                ConsensusCommand::RecoverOrphanedModelPause { mutation, .. } => {
                    let crate::DomainMutationOwner::Command(reference) = mutation.owner() else {
                        return None;
                    };
                    (reference, CommandWrite::PauseRecovery)
                }
                ConsensusCommand::ChangeDomainSchedule { change, .. } => {
                    let reset = placed_wasm_reset(change)?;
                    let write = match reset.phase() {
                        WasmStateResetPhase::Publishing => CommandWrite::WasmResetPublication,
                        WasmStateResetPhase::Ready => CommandWrite::WasmResetReadiness,
                    };
                    (reset.request(), write)
                }
                ConsensusCommand::EndDomainStop { domain_id, .. } => {
                    return Some(Self::DomainStopEnding {
                        domain: domain_id.clone(),
                    });
                }
                _ => return None,
            };
            Some(Self::Command {
                reference: reference.clone(),
                write,
            })
        }
    }

    /// The WASM reset recorded in the units `change` places. A unit keeps its latest reset, so a
    /// later change of the same unit names it too.
    fn placed_wasm_reset(change: &DomainChange) -> Option<&WasmStateReset> {
        change.writes.units.values().find_map(|write| match write {
            UnitWrite::Place(unit) => unit.wasm_state_reset.as_ref(),
            UnitWrite::Remove => None,
        })
    }

    /// The refusal a test harness armed for one proposal on this node.
    #[derive(Clone, Debug, Default)]
    pub struct LeaseRefusal {
        armed: Arc<Mutex<Option<ArmedRefusal>>>,
    }

    #[derive(Debug)]
    struct ArmedRefusal {
        target: NamedWrite,
        stage: RefusalStage,
    }

    #[derive(Debug, PartialEq, Eq)]
    enum RefusalStage {
        UnobservedLapse,
        Armed,
        Delivered,
    }

    impl LeaseRefusal {
        /// Arms the next proposal matching `target`, replacing any refusal armed before.
        pub(crate) async fn arm(&self, target: NamedWrite) {
            self.arm_from(target, RefusalStage::Armed).await;
        }

        /// Refuses one matching proposal before the one the scenario is observing.
        pub(crate) async fn arm_after_unobserved_lapse(&self, target: NamedWrite) {
            self.arm_from(target, RefusalStage::UnobservedLapse).await;
        }

        async fn arm_from(&self, target: NamedWrite, stage: RefusalStage) {
            let mut armed = self.armed.lock().await;
            *armed = Some(ArmedRefusal { target, stage });
        }

        /// Whether a proposal matching `target` met the refusal armed for it.
        pub(crate) async fn delivered(&self, target: &NamedWrite) -> bool {
            let armed = self.armed.lock().await;
            let Some(armed) = armed.as_ref() else {
                return false;
            };
            armed.target == *target && armed.stage == RefusalStage::Delivered
        }

        /// Refuses only the matching proposal. The optional first lapse leaves the observed
        /// refusal armed, and every proposal after that refusal goes ahead.
        pub(crate) async fn take(&self, command: &ConsensusCommand) -> bool {
            let Some(target) = NamedWrite::for_proposal(command) else {
                return false;
            };
            let mut armed = self.armed.lock().await;
            let Some(armed) = armed.as_mut() else {
                return false;
            };
            if armed.target != target {
                return false;
            }
            armed.stage = match armed.stage {
                RefusalStage::UnobservedLapse => RefusalStage::Armed,
                RefusalStage::Armed => RefusalStage::Delivered,
                RefusalStage::Delivered => return false,
            };
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use meticulous::ResultExt as _;
    use nervix_models::{
        CommandExecutionReference, DomainName, DomainWrites, ModelKind, ModelName, ModelsWrite,
        NodeRef, NodeUnitRef, ScheduledUnit, StopEnding, Timestamp, Unit, UnitWrite, UserName,
        WasmStateReset, WasmStateResetReason, WasmStateResetScope,
    };

    use super::{CommandWrite, LeaseRefusal, LicensingWrite, NamedWrite};
    use crate::{
        CommandExecutionDisposition, CommandExecutionResult, ConsensusCommand, DomainChange,
        StateMachineData,
    };

    fn reference(index: u64) -> CommandExecutionReference {
        CommandExecutionReference::parse(format!("018bcfe5-6800-7000-8000-{index:012x}"))
            .assured("the test reference is a UUIDv7")
    }

    fn owner() -> UserName {
        UserName::parse("operator").assured("the test user name follows the name rule")
    }

    fn finalization(reference: CommandExecutionReference) -> ConsensusCommand {
        ConsensusCommand::FinishCommandExecution {
            reference,
            owner: owner(),
            request_digest: [1; 32],
            at: Timestamp::from_unix_nanos(1),
            result: Box::new(CommandExecutionResult {
                disposition: CommandExecutionDisposition::Completed {
                    already_existed: false,
                },
                message: "finished".to_string(),
                diagnostics: Vec::new(),
                statements: Vec::new(),
                transaction: None,
                transaction_admission: None,
                backup: None,
                restore: None,
                drop_report: None,
                stop_report: None,
                memory_warnings: None,
            }),
        }
    }

    /// The change that leaves the one unit of a WASM processor with `reset` in its record.
    fn guest_state_change(reset: Option<WasmStateReset>) -> ConsensusCommand {
        let domain = DomainName::try_from("tenant").assured("the test domain is valid");
        let processor = ModelName::parse("counter").assured("the test processor name is valid");
        let unit = NodeUnitRef::new(
            NodeRef::new(ModelKind::WasmProcessor, processor),
            Unit::SINGLE,
        );
        let placed = ScheduledUnit {
            primary_node: None,
            assigned_nodes: Vec::new(),
            ownership_transition: None,
            wasm_state_generations: None,
            wasm_state_reset: reset,
            wasm_state_recovery: None,
        };
        let inputs = StateMachineData::default().domain_planning_inputs(&domain);
        ConsensusCommand::ChangeDomainSchedule {
            tenure: None,
            change: Box::new(DomainChange {
                reads: inputs.planning_reads(),
                writes: DomainWrites {
                    models: ModelsWrite::Keep,
                    units: BTreeMap::from([(unit, UnitWrite::Place(Box::new(placed)))]),
                    moves: BTreeMap::new(),
                },
            }),
            mutation: None,
        }
    }

    #[test]
    fn a_wasm_reset_is_named_by_its_request_and_by_the_phase_its_units_record() {
        let request = reference(1);
        let named = |write| {
            Some(NamedWrite::Command {
                reference: request.clone(),
                write,
            })
        };
        let mut reset = WasmStateReset::publishing(
            request.clone(),
            WasmStateResetScope::AllBranches,
            WasmStateResetReason::Transaction,
            nervix_models::WasmStateGeneration::FIRST,
        );
        assert_eq!(
            NamedWrite::for_proposal(&guest_state_change(Some(reset.clone()))),
            named(CommandWrite::WasmResetPublication)
        );
        reset.mark_ready();
        assert_eq!(
            NamedWrite::for_proposal(&guest_state_change(Some(reset))),
            named(CommandWrite::WasmResetReadiness)
        );
        assert_eq!(
            NamedWrite::for_proposal(&guest_state_change(None)),
            None,
            "a harness cannot name a change whose units record no reset"
        );
    }

    #[nervix_primitives::test]
    async fn an_armed_refusal_meets_only_its_own_proposal_and_only_once() {
        let refusal = LeaseRefusal::default();
        let armed = reference(1);
        assert!(
            !refusal.take(&finalization(armed.clone())).await,
            "a proposal goes ahead while nothing is armed"
        );

        let finalization_refusal = || NamedWrite::Command {
            reference: armed.clone(),
            write: CommandWrite::Finalization,
        };
        refusal.arm(finalization_refusal()).await;
        let release = ConsensusCommand::ReleaseCommandDomainMutation {
            reference: armed.clone(),
            owner: owner(),
            request_digest: [1; 32],
            domain: DomainName::try_from("tenant").assured("the test domain is valid"),
        };
        assert!(
            !refusal.take(&release).await,
            "another proposal of the armed execution goes ahead"
        );
        assert!(
            !refusal.take(&finalization(reference(2))).await,
            "the finalization of another execution goes ahead"
        );
        assert!(!refusal.delivered(&finalization_refusal()).await);

        assert!(refusal.take(&finalization(armed.clone())).await);
        assert!(
            !refusal.take(&finalization(armed.clone())).await,
            "the armed proposal meets the refusal once"
        );
        assert!(refusal.delivered(&finalization_refusal()).await);
        let admission = NamedWrite::Command {
            reference: armed,
            write: CommandWrite::Admission,
        };
        assert!(!refusal.delivered(&admission).await);
    }

    #[nervix_primitives::test]
    async fn a_domain_mutation_release_refusal_leaves_the_next_attempt_available() {
        let refusal = LeaseRefusal::default();
        let armed = reference(1);
        let release_refusal = || NamedWrite::Command {
            reference: armed.clone(),
            write: CommandWrite::DomainMutationRelease,
        };
        refusal.arm(release_refusal()).await;
        let release = ConsensusCommand::ReleaseCommandDomainMutation {
            reference: armed.clone(),
            owner: owner(),
            request_digest: [1; 32],
            domain: DomainName::try_from("tenant").assured("the test domain is valid"),
        };
        assert!(refusal.take(&release).await);
        assert!(refusal.delivered(&release_refusal()).await);
        assert!(!refusal.take(&release).await);
        assert!(!refusal.take(&finalization(armed)).await);
    }

    #[nervix_primitives::test]
    async fn the_licensing_witness_records_the_armed_refusal_after_the_incidental_lapse() {
        let refusal = LeaseRefusal::default();
        let target = || NamedWrite::Licensing(LicensingWrite::Trust);
        let write = ConsensusCommand::InstallTrustDocuments {
            documents: Vec::new(),
        };
        refusal.arm_after_unobserved_lapse(target()).await;
        assert!(refusal.take(&write).await);
        assert!(!refusal.delivered(&target()).await);
        assert!(refusal.take(&write).await);
        assert!(refusal.delivered(&target()).await);
        assert!(!refusal.take(&write).await);
    }

    #[nervix_primitives::test]
    async fn a_licensing_refusal_meets_only_the_licensing_write_it_is_armed_for_and_only_once() {
        let refusal = LeaseRefusal::default();
        let trust = || ConsensusCommand::InstallTrustDocuments {
            documents: Vec::new(),
        };
        let confirmation = || ConsensusCommand::ConfirmRelease {
            request_id: uuid::Uuid::from_u128(1),
            decision: None,
        };
        let abandonment = || ConsensusCommand::AbandonClusterKeyRotation {
            reference: reference(1),
            code: nervix_licensing_vocabulary::ProblemCode::ProofInvalid,
            request_id: uuid::Uuid::from_u128(1),
        };
        for (write, armed, others) in [
            (
                LicensingWrite::Trust,
                trust(),
                [confirmation(), abandonment()],
            ),
            (
                LicensingWrite::ReleaseConfirmation,
                confirmation(),
                [trust(), abandonment()],
            ),
            (
                LicensingWrite::RotationAbandonment,
                abandonment(),
                [trust(), confirmation()],
            ),
        ] {
            let target = || NamedWrite::Licensing(write);
            refusal.arm(target()).await;
            for other in &others {
                assert!(
                    !refusal.take(other).await,
                    "another licensing write goes ahead while {write:?} is armed"
                );
            }
            assert!(!refusal.delivered(&target()).await);
            assert!(refusal.take(&armed).await);
            assert!(refusal.delivered(&target()).await);
            assert!(
                !refusal.take(&armed).await,
                "the next {write:?} goes ahead, so its owner's next attempt can complete"
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_domain_stop_ending_refusal_meets_that_domains_next_ending_once() {
        let refusal = LeaseRefusal::default();
        let domain = |name: &str| DomainName::try_from(name).assured("the test domain is valid");
        let ending = |name: &str| ConsensusCommand::EndDomainStop {
            domain_id: domain(name),
            began_at_revision: 7,
            ending: StopEnding::Completed,
        };
        let ending_refusal = || NamedWrite::DomainStopEnding {
            domain: domain("tenant"),
        };
        refusal.arm(ending_refusal()).await;
        assert!(
            !refusal.take(&ending("other")).await,
            "another domain's ending goes ahead"
        );
        assert!(!refusal.delivered(&ending_refusal()).await);
        assert!(refusal.take(&ending("tenant")).await);
        assert!(refusal.delivered(&ending_refusal()).await);
        assert!(
            !refusal.take(&ending("tenant")).await,
            "the armed ending meets the refusal once, so the owner's next attempt goes ahead"
        );
    }
}
