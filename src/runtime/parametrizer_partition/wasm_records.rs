//! What a parametrizer partition's owner records about each branch lifetime's WASM guest state,
//! as this node asks the owner to change it and reads it from its view of the partition.
//!
//! Layer: data plane.
//!
//! - **Owns.** The requests that begin a branch's own generation of a WASM processor's guest state
//!   and admit and settle its recovery attempt, and the reads of the generation and recovery a
//!   lifetime records.
//! - **Depends on.** The partition's owner requests and this node's view of its table.
//! - **Must not know.** How a guest saves, restores or resets its state, or how the owner stores
//!   its registry.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::BTreeMap;

use super::*;

impl Runtime {
    /// The parametrizer that divides the WASM processor `processor` of `domain`, as this node's
    /// execution revision resolves it. `None` for an unparametrized processor.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a reset, a recovery decision or an inspection resolves one processor's \
                      parametrizer once"
        )
    )]
    pub(crate) fn wasm_processor_parametrizer(
        &self,
        domain: &DomainName,
        processor: &ModelName,
    ) -> Option<ParametrizerName> {
        let execution = self.inner.executions.get(domain)?;
        let node = execution
            .revision
            .nodes
            .get(&NodeRef::new(ModelKind::WasmProcessor, processor.clone()))?;
        node.resolved_parametrization
            .as_ref()?
            .parametrizer()
            .cloned()
    }

    /// The recovery attempts the branches of `processor`'s units that execute on this node spent,
    /// by unit and in branch order, as this node's views of those units' partitions record them.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "a state inspection or an observation lists one processor's branch recovery \
                      attempts"
        )
    )]
    pub(crate) fn wasm_branch_recoveries_by_unit(
        &self,
        domain: &DomainName,
        processor: &ModelName,
    ) -> BTreeMap<Unit, Vec<nervix_models::WasmBranchRecovery>> {
        let mut recoveries = BTreeMap::new();
        let Some(parametrizer) = self.wasm_processor_parametrizer(domain, processor) else {
            return recoveries;
        };
        let units = {
            let Some(execution) = self.inner.executions.get(domain) else {
                return recoveries;
            };
            let Some(node) = execution
                .revision
                .nodes
                .get(&NodeRef::new(ModelKind::WasmProcessor, processor.clone()))
            else {
                return recoveries;
            };
            let dispatcher = self.inner.remote_dispatcher.load_full();
            let local = dispatcher
                .as_deref()
                .map(crate::runtime::RemoteDispatcher::local_node_id);
            node.units
                .keys()
                .copied()
                .filter(|unit| Self::scheduled_unit_executes_locally(node, *unit, local))
                .collect::<Vec<_>>()
        };
        for unit in units {
            let Some(service) = self.installed_branch_partition(domain, &parametrizer, unit) else {
                continue;
            };
            let view = service.view.load();
            let mut branches = Vec::new();
            for (key, entry) in view.decided() {
                let Some(attempt) = entry
                    .wasm
                    .of(processor)
                    .and_then(|state| state.recovery.attempt())
                else {
                    continue;
                };
                branches.push(nervix_models::WasmBranchRecovery {
                    branch: key.fingerprint(),
                    recovery: attempt.clone(),
                });
            }
            branches.sort_by_key(|recovery| recovery.branch);
            if !branches.is_empty() {
                recoveries.insert(unit, branches);
            }
        }
        recoveries
    }

    /// The recovery attempt spent by `key`'s branch of `processor` in `unit`, as this node's view
    /// of that unit's partition records it. `None` when the view records none.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "a WASM header table read looks up one branch's recorded recovery attempt"
        )
    )]
    pub(in crate::runtime) fn current_branch_wasm_recovery(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        unit: Unit,
        key: &BranchKey,
    ) -> Option<nervix_models::WasmRecoveryInspection> {
        let parametrizer = self.wasm_processor_parametrizer(domain, processor)?;
        let service = self.installed_branch_partition(domain, &parametrizer, unit)?;
        let view = service.view.load();
        let entry = view.entry(key)?;
        let wasm_state = entry.wasm.of(processor)?;
        let attempt = wasm_state.recovery.attempt()?;
        Some(nervix_models::WasmRecoveryInspection {
            generation: attempt.generation(),
            rejection: attempt.rejection(),
            request: attempt.request().clone(),
            outcome: attempt.outcome(),
        })
    }

    /// The generation `processor`'s guest state started of its own in the current lifetime of
    /// `key`'s branch, as this node's view of the branch's partition records it. `None` when the
    /// view holds no such record.
    pub(crate) fn current_branch_wasm_generation(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        key: &BranchKey,
    ) -> Option<WasmStateGeneration> {
        let parametrizer = self.wasm_processor_parametrizer(domain, processor)?;
        let subject = self
            .branch_partition_subject(domain, &parametrizer, key)
            .ok()?;
        let service = self.branch_partition_service(&subject).ok()?;
        let view = service.view.load();
        view.entry(key)?.wasm.generation_of(processor)
    }

    /// The generation `processor`'s guest state started of its own in `key`'s lifetime
    /// `incarnation` of `unit`, as this node's view of that partition records it. `None` when the
    /// view records none for that lifetime.
    pub(in crate::runtime) fn recorded_branch_wasm_generation(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        key: &BranchKey,
        incarnation: u64,
        processor: &ModelName,
    ) -> Option<WasmStateGeneration> {
        let service = self.installed_branch_partition(domain, parametrizer, unit)?;
        let view = service.view.load();
        let entry = view.entry(key)?;
        if entry.incarnation != incarnation {
            return None;
        }
        entry.wasm.generation_of(processor)
    }

    /// Ask the owner of the branch's partition to record that `lifetime` began `generation` of its
    /// processor's guest state, as a coordinated reset of that one branch commits. Answered once
    /// the owner saved and published the record.
    pub(in crate::runtime) async fn record_branch_wasm_generation(
        &self,
        lifetime: BranchWasmLifetime<'_>,
        generation: WasmStateGeneration,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let BranchWasmLifetime {
            domain,
            parametrizer,
            key,
            incarnation,
            processor,
        } = lifetime;
        let subject = self.branch_partition_subject(domain, parametrizer, key)?;
        let answer = self
            .send_branch_ownership_request(
                &subject,
                BranchOwnershipRequest::BeginWasmGeneration {
                    subject: subject.clone(),
                    key: BranchKey::to_remote_key(&Some(key.clone())),
                    incarnation,
                    processor,
                    generation,
                },
            )
            .await?;
        match answer {
            BranchOwnershipAnswer::WasmRecorded { .. } => Ok(()),
            _ => Err(Report::new(BranchOwnershipError::UnexpectedAnswer)),
        }
    }

    /// Ask the owner of the branch's partition what the refused `generation` of its processor's
    /// guest state in `lifetime` is entitled to. The owner records an admitted attempt in the
    /// branch's entry before it answers.
    pub(crate) async fn admit_branch_wasm_recovery(
        &self,
        lifetime: BranchWasmLifetime<'_>,
        generation: WasmStateGeneration,
        rejection: WasmSavedStateRejection,
    ) -> error_stack::Result<WasmStateRecoveryAdmission, BranchOwnershipError> {
        let BranchWasmLifetime {
            domain,
            parametrizer,
            key,
            incarnation,
            processor,
        } = lifetime;
        let subject = self.branch_partition_subject(domain, parametrizer, key)?;
        let answer = self
            .send_branch_ownership_request(
                &subject,
                BranchOwnershipRequest::AdmitWasmRecovery {
                    subject: subject.clone(),
                    key: BranchKey::to_remote_key(&Some(key.clone())),
                    incarnation,
                    processor,
                    generation,
                    rejection,
                },
            )
            .await?;
        match answer {
            BranchOwnershipAnswer::WasmRecovery(admission) => Ok(admission),
            _ => Err(Report::new(BranchOwnershipError::UnexpectedAnswer)),
        }
    }

    /// Record at the owner of the branch's partition what the admitted recovery attempt `request`
    /// of its processor's guest state in `lifetime` achieved. Returns whether it was the
    /// unresolved attempt the entry recorded.
    pub(crate) async fn settle_branch_wasm_recovery(
        &self,
        lifetime: BranchWasmLifetime<'_>,
        request: CommandExecutionReference,
        outcome: WasmStateRecoveryOutcome,
    ) -> error_stack::Result<bool, BranchOwnershipError> {
        let BranchWasmLifetime {
            domain,
            parametrizer,
            key,
            incarnation,
            processor,
        } = lifetime;
        let subject = self.branch_partition_subject(domain, parametrizer, key)?;
        let answer = self
            .send_branch_ownership_request(
                &subject,
                BranchOwnershipRequest::SettleWasmRecovery {
                    subject: subject.clone(),
                    key: BranchKey::to_remote_key(&Some(key.clone())),
                    incarnation,
                    processor,
                    request,
                    outcome,
                },
            )
            .await?;
        match answer {
            BranchOwnershipAnswer::WasmRecoverySettled { settled } => Ok(settled),
            _ => Err(Report::new(BranchOwnershipError::UnexpectedAnswer)),
        }
    }
}
