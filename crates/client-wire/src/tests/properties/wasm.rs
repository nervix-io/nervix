//! Typed WASM state inspections exercise a branch's newest save with every combination of its
//! copies, every current reset and recovery state, and every guest-state description: described
//! sections of generated fields and every render stage.
//!
//! Layer: test harness.
//! - **Owns.** Bounded current envelope cases with WASM tables and their complete values.
//! - **Depends on.** Production wire codecs and vocabulary test generators.
//! - **Must not know.** Runtime checkpoint storage, service dispatch or live external systems.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroU64;

use meticulous::ResultExt as _;
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeIdentity, ClusterNodeIncarnation, DomainNodeRef, ModelKind,
    StateInspectionCounts, StateInspectionOrigin, StateInspectionStage, WasmBranchStateInspection,
    WasmCheckpointCounts, WasmCheckpointState, WasmGuestStateDescription, WasmGuestStateField,
    WasmGuestStateRender, WasmGuestStateRenderStage, WasmGuestStateSection, WasmRecoveryCounts,
    WasmRecoveryInspection, WasmReplicaProgress, WasmSavedStateRejection, WasmStateBinding,
    WasmStateGeneration, WasmStateProgress, WasmStateRecoveryOutcome, WasmStateReset,
    WasmStateResetInspection, WasmStateResetReadiness, WasmStateResetReason, WasmStateResetScope,
    WasmUnitStateInspection,
};

use super::WireValues;
use crate::{StateInspection, StateInspectionPage, StateInspectionResult, StateInspectionUnit};

impl WireValues<'_> {
    fn wasm_scope(&mut self) -> WasmStateResetScope {
        let fingerprint = BranchKeyFingerprint::new(self.digest());
        self.arbitrary.entropy().pick([
            WasmStateResetScope::Unparametrized,
            WasmStateResetScope::Branch(fingerprint),
            WasmStateResetScope::AllBranches,
        ])
    }

    fn wasm_generation(&mut self) -> WasmStateGeneration {
        WasmStateGeneration::try_from(self.arbitrary.positive_u64().get())
            .assured("a positive generation")
    }

    fn wasm_count(&mut self) -> usize {
        self.arbitrary.entropy().count(usize::MAX)
    }

    fn wasm_revision(&mut self) -> Option<NonZeroU64> {
        if self.arbitrary.entropy().flag() {
            Some(self.arbitrary.positive_u64())
        } else {
            None
        }
    }

    /// `count` replicas, each with a revision it reported or none.
    fn wasm_replicas(&mut self, count: usize) -> Vec<WasmReplicaProgress> {
        let mut replicas = Vec::with_capacity(count);
        for _ in 0..count {
            replicas.push(WasmReplicaProgress {
                node: self.arbitrary.name(),
                replicated_revision: self.wasm_revision(),
            });
        }
        replicas
    }

    fn wasm_checkpoint(&mut self, replicas: usize) -> WasmCheckpointState {
        WasmCheckpointState {
            generation: self.wasm_generation(),
            published_revision: self.wasm_revision(),
            persisted_revision: self.wasm_revision(),
            replicas: self.wasm_replicas(replicas),
            latest_save_failed: self.arbitrary.entropy().flag(),
        }
    }

    fn wasm_recovery(
        &mut self,
        outcome: WasmStateRecoveryOutcome,
        rejection: WasmSavedStateRejection,
    ) -> WasmRecoveryInspection {
        WasmRecoveryInspection {
            generation: self.wasm_generation(),
            rejection,
            request: self.reference(),
            outcome,
        }
    }

    /// A guest-state description: sections of generated fields with every field type the
    /// generator draws, or the failure of a render at `stage`.
    fn wasm_description(
        &mut self,
        stage: WasmGuestStateRenderStage,
        described: bool,
    ) -> WasmGuestStateDescription {
        let render = if described {
            let mut sections = Vec::new();
            for _ in 0..self.arbitrary.entropy().count(3) {
                let mut fields = Vec::new();
                for field in self.arbitrary.schema_fields(1) {
                    fields.push(WasmGuestStateField {
                        name: field.name,
                        ty: field.ty,
                        optional: field.optional,
                    });
                }
                sections.push(WasmGuestStateSection {
                    name: self.arbitrary.name(),
                    fields,
                    rows: self.wasm_count(),
                });
            }
            WasmGuestStateRender::Described { sections }
        } else {
            WasmGuestStateRender::Failed {
                stage,
                diagnostic: self.arbitrary.string(),
            }
        };
        WasmGuestStateDescription {
            generation: self.wasm_generation(),
            revision: if self.arbitrary.entropy().flag() {
                Some(self.arbitrary.positive_u64())
            } else {
                None
            },
            render,
        }
    }

    /// Branch entries in strictly increasing branch order that reach a checkpoint of a unit with
    /// zero to four replicas, every recovery outcome and rejection, every combination of the two
    /// facts, and every guest-state description beside a checkpoint: described sections and a
    /// failure at every render stage.
    fn wasm_entries(&mut self) -> Vec<WasmBranchStateInspection> {
        let recoveries = [
            (
                WasmStateRecoveryOutcome::Attempted,
                WasmSavedStateRejection::SnapshotEnvelope,
            ),
            (
                WasmStateRecoveryOutcome::Recovered,
                WasmSavedStateRejection::ApplicationState,
            ),
            (
                WasmStateRecoveryOutcome::Failed,
                WasmSavedStateRejection::ApplicationState,
            ),
        ];
        let render_stages = [
            WasmGuestStateRenderStage::ModuleCompilation,
            WasmGuestStateRenderStage::Instantiation,
            WasmGuestStateRenderStage::Initialization,
            WasmGuestStateRenderStage::SnapshotEnvelopeDecoding,
            WasmGuestStateRenderStage::ApplicationStateRestoration,
            WasmGuestStateRenderStage::StateRestore,
            WasmGuestStateRenderStage::StateDescription,
        ];
        let mut entries = Vec::new();
        if self.arbitrary.entropy().flag() {
            let checkpoint = self.wasm_checkpoint(1);
            let description = if self.arbitrary.entropy().flag() {
                Some(self.wasm_description(WasmGuestStateRenderStage::StateDescription, true))
            } else {
                None
            };
            entries.push(WasmBranchStateInspection {
                branch: None,
                checkpoint: Some(checkpoint),
                recovery: None,
                description,
            });
        }
        for replicas in 0..=4 {
            let mut fingerprint: [u8; 32] = self.digest();
            fingerprint[0] = u8::try_from(replicas).assured("four replicas count below 256");
            let checkpoint = self.wasm_checkpoint(replicas);
            let (outcome, rejection) = recoveries[replicas % recoveries.len()];
            let recovery = if self.arbitrary.entropy().flag() {
                Some(self.wasm_recovery(outcome, rejection))
            } else {
                None
            };
            let description = if self.arbitrary.entropy().flag() {
                let described = self.arbitrary.entropy().flag();
                Some(self.wasm_description(render_stages[replicas], described))
            } else {
                None
            };
            entries.push(WasmBranchStateInspection {
                branch: Some(BranchKeyFingerprint::new(fingerprint)),
                checkpoint: Some(checkpoint),
                recovery,
                description,
            });
        }
        // Every unit also carries a failure at every render stage and one described entry.
        for (index, stage) in render_stages.into_iter().enumerate() {
            let mut fingerprint: [u8; 32] = self.digest();
            fingerprint[0] = 0x40 | u8::try_from(index).assured("seven stages index below 64");
            let checkpoint = self.wasm_checkpoint(1);
            entries.push(WasmBranchStateInspection {
                branch: Some(BranchKeyFingerprint::new(fingerprint)),
                checkpoint: Some(checkpoint),
                recovery: None,
                description: Some(self.wasm_description(stage, false)),
            });
        }
        let mut fingerprint: [u8; 32] = self.digest();
        fingerprint[0] = 0x60;
        let checkpoint = self.wasm_checkpoint(1);
        entries.push(WasmBranchStateInspection {
            branch: Some(BranchKeyFingerprint::new(fingerprint)),
            checkpoint: Some(checkpoint),
            recovery: None,
            description: Some(
                self.wasm_description(WasmGuestStateRenderStage::StateDescription, true),
            ),
        });
        for (index, (outcome, rejection)) in recoveries.into_iter().enumerate() {
            let mut fingerprint: [u8; 32] = self.digest();
            fingerprint[0] = 0x80 | u8::try_from(index).assured("three outcomes index below 128");
            let recovery = self.wasm_recovery(outcome, rejection);
            entries.push(WasmBranchStateInspection {
                branch: Some(BranchKeyFingerprint::new(fingerprint)),
                checkpoint: None,
                recovery: Some(recovery),
                description: None,
            });
        }
        entries
    }

    fn wasm_unit_state(&mut self) -> WasmUnitStateInspection {
        let reset = if self.arbitrary.entropy().flag() {
            let request = self.reference();
            let scope = self.wasm_scope();
            let reason = self.arbitrary.entropy().pick([
                WasmStateResetReason::Operator,
                WasmStateResetReason::Transaction,
                WasmStateResetReason::Guest,
                WasmStateResetReason::RejectedSnapshot,
            ]);
            let generation = self.wasm_generation();
            let mut reset = WasmStateReset::publishing(request, scope, reason, generation);
            if self.arbitrary.entropy().flag() {
                reset.mark_ready();
            }
            Some(WasmStateResetInspection {
                reset,
                readiness: self.arbitrary.entropy().pick([
                    WasmStateResetReadiness::Resetting,
                    WasmStateResetReadiness::AwaitingUsableExecution,
                    WasmStateResetReadiness::Ready,
                ]),
            })
        } else {
            None
        };
        let branches = self.wasm_entries();
        let omitted = self.arbitrary.entropy().count(usize::MAX - branches.len());
        WasmUnitStateInspection {
            default_generation: self.wasm_generation(),
            reset,
            entries: branches.len() + omitted,
            checkpoints: WasmCheckpointCounts {
                total: self.wasm_count(),
                empty: self.wasm_count(),
                awaiting_storage: self.wasm_count(),
                awaiting_replicas: self.wasm_count(),
                failed: self.wasm_count(),
            },
            progress: WasmStateProgress {
                published_revision: self.wasm_revision(),
                persisted_revision: self.wasm_revision(),
                replicas: self.wasm_replicas(2),
            },
            recoveries: WasmRecoveryCounts {
                attempted: self.wasm_count(),
                recovered: self.wasm_count(),
                failed: self.wasm_count(),
            },
            branches,
        }
    }

    /// A WASM processor's state read over one or two units, with its pinned binding.
    pub(super) fn wasm_state(&mut self) -> StateInspection {
        let units = if self.arbitrary.entropy().flag() {
            vec![
                nervix_models::Unit::partition(0),
                nervix_models::Unit::partition(1),
            ]
        } else {
            vec![nervix_models::Unit::SINGLE]
        };
        let counts = StateInspectionCounts {
            branches: self.arbitrary.entropy().any_u64(),
            rows: 0,
            bytes: 0,
            resident_memory: None,
        };
        let mut inspected = Vec::with_capacity(units.len());
        for unit in units {
            let owner = self.arbitrary.name::<nervix_models::ClusterNodeName>();
            inspected.push(StateInspectionUnit {
                unit,
                owner: owner.clone(),
                replicas: vec![self.arbitrary.name()],
                origin: StateInspectionOrigin {
                    node: ClusterNodeIdentity::new(
                        owner,
                        ClusterNodeIncarnation::new(self.arbitrary.positive_u64().get()),
                    ),
                    fingerprint: self.digest(),
                    generation: self.arbitrary.positive_u64().get(),
                    revision: self.arbitrary.entropy().any_u64(),
                    stage: StateInspectionStage::Live,
                },
                counts,
                sections: Vec::new(),
                wasm: Some(self.wasm_unit_state()),
            });
        }
        StateInspection {
            entity: DomainNodeRef::node_in(
                self.arbitrary.name(),
                ModelKind::WasmProcessor,
                self.arbitrary.name::<nervix_models::WasmProcessorName>(),
            )
            .into(),
            result: StateInspectionResult::Page(StateInspectionPage {
                counts,
                unit_count: u64::try_from(inspected.len()).assured("two units fit u64"),
                units: inspected,
                continuation: if self.arbitrary.entropy().flag() {
                    Some(self.arbitrary.string())
                } else {
                    None
                },
                wasm_binding: Some(WasmStateBinding {
                    resource: self.arbitrary.name(),
                    version: self.arbitrary.positive_u64().get(),
                    file: self.arbitrary.string(),
                }),
            }),
        }
    }
}
