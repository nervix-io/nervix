//! Coordinated replacement of branch-local WASM guest-state lifetimes.
//!
//! Layer: data plane.
//!
//! - **Owns.** Fresh guest initialization, the prepared reset residue held by a processor
//!   supervisor, and the first save of each fresh guest in a newly published state generation.
//! - **Depends on.** Planned processor templates, branch runtimes, guest execution, and replicated
//!   WASM state.
//! - **Must not know.** Plexus text, consensus mutations, administrative protocols, or scheduling
//!   policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "coordinated guest reset establishes a new state generation"
    )
)]

use error_stack::{Report, ResultExt as _};

use super::{wasm_guest_save::SealedGuestSave, *};

#[derive(Debug, thiserror::Error)]
pub(crate) enum WasmStateResetRuntimeError {
    #[error("WASM processor '{}' reset does not own its entity gate", .processor.as_str())]
    GateNotHeld { processor: ModelName },
    #[error("WASM processor '{}' is not running on this node", .processor.as_str())]
    ProcessorUnavailable { processor: ModelName },
    #[error("WASM processor '{processor}' execution unit {unit:?} is not running on this node")]
    UnitUnavailable { processor: ModelName, unit: Unit },
    #[error(
        "WASM processor '{}' has not restored the branches its lifecycle checkpoint names yet",
        .processor.as_str()
    )]
    BranchesUnrestored { processor: ModelName },
    #[error("processor '{}' is not a WASM processor", .processor.as_str())]
    NotWasmProcessor { processor: ModelName },
    #[error(
        "WASM processor '{}' reset target does not match its parametrization",
        .processor.as_str()
    )]
    InvalidScope { processor: ModelName },
    #[error("WASM processor '{}' has no active execution for the selected branch", .processor.as_str())]
    BranchUnavailable { processor: ModelName },
    #[error("WASM processor '{}' cannot read its partition's branch decision", .processor.as_str())]
    BranchDecisionUnavailable { processor: ModelName },
    #[error("WASM processor '{}' reset branch key is invalid", .processor.as_str())]
    InvalidBranchKey { processor: ModelName },
    #[error(
        "WASM processor '{}' is already preparing another state reset",
        .processor.as_str()
    )]
    RequestConflict { processor: ModelName },
    #[error(
        "failed to stop a selected branch of WASM processor '{}' at the reset boundary",
        .processor.as_str()
    )]
    StopBranch { processor: ModelName },
    #[error(
        "failed to initialize fresh guest state for WASM processor '{}'",
        .processor.as_str()
    )]
    FreshInitialization { processor: ModelName },
    #[error(
        "failed to start a branch of WASM processor '{}' from its fresh guest state",
        .processor.as_str()
    )]
    FreshBranch { processor: ModelName },
    #[error(
        "failed to record a reset branch's guest-state generation of WASM processor '{}' at its \
         parametrizer partition",
        .processor.as_str()
    )]
    RecordBranchGeneration { processor: ModelName },
    #[error(
        "failed to end the guest state a reset replaced for WASM processor '{}'",
        .processor.as_str()
    )]
    RetireSupersededGeneration { processor: ModelName },
    #[error(
        "failed to restore WASM processor '{}' after its reset was aborted",
        .processor.as_str()
    )]
    RestoreAfterAbort { processor: ModelName },
    #[error("WASM processor '{}' reset command channel closed", .processor.as_str())]
    CommandUnavailable { processor: ModelName },
    #[error("WASM processor '{}' dropped its reset command response", .processor.as_str())]
    ResponseDropped { processor: ModelName },
}

#[derive(Debug, Clone)]
pub(crate) struct WasmStateResetPreparation {
    pub(super) request: CommandExecutionReference,
    pub(super) scope: WasmStateResetScope,
    pub(super) branch_key: Option<BranchKey>,
    pub(super) published: bool,
}

impl WasmStateResetPreparation {
    pub(crate) fn from_remote(
        processor: &ModelName,
        request: CommandExecutionReference,
        scope: WasmStateResetScope,
        branch_key: nervix_models::RemoteBranchKey,
        published: bool,
    ) -> error_stack::Result<Self, WasmStateResetRuntimeError> {
        let branch_key = BranchKey::from_remote_key(branch_key).change_context_lazy(|| {
            WasmStateResetRuntimeError::InvalidBranchKey {
                processor: processor.clone(),
            }
        })?;
        Ok(Self {
            request,
            scope,
            branch_key,
            published,
        })
    }
}

/// One branch a reset took out of its unit and has not started again.
pub(super) struct PreparedWasmStateResetBranch {
    pub(super) key: Option<BranchKey>,
    /// The incarnation the branch keeps. A reset gives a branch a fresh guest, not a new lifetime,
    /// and the partition that decided this one ends a branch that runs under any other. Absent when
    /// neither the unit nor a partition named one.
    pub(super) incarnation: Option<u64>,
    /// The lifetime every save of the branch's fresh guest names, the one the branch keeps.
    pub(super) lifetime: nervix_branches::BranchLifetime,
    /// The first state of the branch's fresh guest. Absent when no fresh guest came up, and once a
    /// commit made it the branch's newest save.
    pub(super) initial_state: Option<Vec<u8>>,
    /// What the branch the reset stopped handed over, from which an aborted reset restarts it.
    pub(super) previous: Option<ProcessorBranchHandoff>,
}

pub(super) struct PreparedWasmStateReset {
    pub(super) request: CommandExecutionReference,
    pub(super) scope: WasmStateResetScope,
    pub(super) published: bool,
    /// The branches whose fresh guests have not started, in the order the reset reached them. The
    /// commit takes each one out as it starts it, so a reset applied again starts none twice. Until
    /// then the unit keeps the key of each branch the reset stopped, as one that changes.
    pub(super) unstarted: VecDeque<PreparedWasmStateResetBranch>,
    /// Whether the unit committed the reset. A reset that found no branch here has nothing left to
    /// start either, and still replaces guest state until this node applied its publication.
    pub(super) committed: bool,
}

impl PreparedWasmStateReset {
    pub(super) fn matches(
        &self,
        request: &CommandExecutionReference,
        scope: WasmStateResetScope,
    ) -> bool {
        &self.request == request && self.scope == scope
    }

    /// The scope whose guest state the reset is still replacing in its unit, until the unit
    /// committed it.
    pub(super) fn uncommitted_scope(&self) -> Option<WasmStateResetScope> {
        if self.committed {
            return None;
        }
        Some(self.scope)
    }

    /// What the branches handed over that the reset stopped and has not started again, for a unit
    /// that is handed over itself.
    pub(super) fn into_handoffs(self) -> Vec<ProcessorBranchHandoff> {
        let mut handoffs = Vec::with_capacity(self.unstarted.len());
        for branch in self.unstarted {
            if let Some(previous) = branch.previous {
                handoffs.push(previous);
            }
        }
        handoffs
    }
}

impl BranchTemplate {
    /// Instantiate a selected branch without a saved state and capture the state its fresh guest
    /// reports, sealed as a save of the branch's `lifetime`, which a reset keeps. The returned
    /// save stays in memory until a new generation has been published; this method never writes
    /// it under the generation it is replacing.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "state-generation replacement constructs a fresh guest before the new \
                      generation is published"
        )
    )]
    pub(super) async fn prepare_fresh_wasm_state(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        key: Option<BranchKey>,
        lifetime: nervix_branches::BranchLifetime,
    ) -> error_stack::Result<Vec<u8>, WasmStateResetRuntimeError> {
        let processor = self.owner.node.identifier.clone();
        let fresh = || WasmStateResetRuntimeError::FreshInitialization {
            processor: processor.clone(),
        };
        let mut branch = self
            .instantiate(
                runtime,
                domain,
                key.clone(),
                1,
                BranchWasmGeneration::Recorded,
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await
            .change_context_lazy(fresh)?
            .into_inner();
        branch.refresh_domain_routing().change_context_lazy(fresh)?;
        let template = self.processors.get(&processor).ok_or_else(|| {
            Report::new(WasmStateResetRuntimeError::NotWasmProcessor {
                processor: processor.clone(),
            })
        })?;
        let RelayProcessorOperationTemplate::WasmProcessor {
            output_routes,
            resource,
            resource_version,
            file,
            limits,
            compiled,
            ..
        } = &template.operation
        else {
            return Err(Report::new(WasmStateResetRuntimeError::NotWasmProcessor {
                processor,
            }));
        };
        let input_relay = template.input_relays.first().ok_or_else(|| {
            Report::new(WasmStateResetRuntimeError::FreshInitialization {
                processor: processor.clone(),
            })
        })?;
        let input_schema = branch
            .relay_schema(input_relay)
            .change_context_lazy(fresh)?;
        let mut output_schemas = Vec::with_capacity(output_routes.routes.len());
        for output in &output_routes.routes {
            nervix_primitives::task::consume_budget().await;
            let schema = branch
                .relay_schema(&output.output_relay)
                .change_context_lazy(fresh)?;
            output_schemas.push((output.output_relay.clone(), schema));
        }
        let compiled = match compiled {
            Some(compiled) => compiled.clone(),
            None => runtime
                .compile_wasm_processor_module(
                    domain,
                    &processor,
                    resource,
                    *resource_version,
                    file,
                )
                .await
                .change_context_lazy(fresh)?,
        };
        if runtime
            .inner
            .fault_injection
            .wasm_state_reset_fresh_initialization_fails()
        {
            return Err(Report::new(fresh()));
        }
        let execution_now = branch
            .domain_clock
            .snapshot()
            .change_context_lazy(fresh)?
            .now();
        let module = WasmBranchModule {
            processor: processor.clone(),
            branch: key,
            lifetime,
            resource: ResourceId::new(domain.clone(), resource.clone(), *resource_version),
            file: file.clone(),
        };
        let init = module.branch_init(input_relay, &input_schema, &output_schemas);
        let mut live = compiled
            .instantiate_branch(
                runtime.executor(),
                module,
                *limits,
                init,
                execution_now,
                None,
            )
            .await
            .change_context_lazy(fresh)?;
        let guest = live
            .guest
            .save_state_with_spare_capacity(
                nervix_wasm::WasmExecutionContext::new(execution_now),
                SealedGuestSave::SEAL_CAPACITY,
            )
            .await
            .map_err(|error| live.module.guest_failure(error, None))
            .change_context_lazy(fresh)?;
        Ok(guest)
    }
}

impl Runtime {
    pub(crate) fn wasm_state_reset_branch_scope(
        processor: &ModelName,
        fields: nervix_models::RemoteBranchKey,
    ) -> error_stack::Result<WasmStateResetScope, WasmStateResetRuntimeError> {
        let branch = BranchKey::from_remote_key(fields).change_context_lazy(|| {
            WasmStateResetRuntimeError::InvalidBranchKey {
                processor: processor.clone(),
            }
        })?;
        let branch = branch.verified("a present remote key decodes to a present branch key");
        Ok(WasmStateResetScope::Branch(branch.fingerprint()))
    }

    pub(super) fn wasm_state_reset_commands(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        scope: WasmStateResetScope,
    ) -> error_stack::Result<
        Vec<error_stack::Result<mpsc::Sender<ProcessorNodeCommand>, WasmStateResetRuntimeError>>,
        WasmStateResetRuntimeError,
    > {
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let local = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        let unavailable = || {
            Report::new(WasmStateResetRuntimeError::ProcessorUnavailable {
                processor: processor.clone(),
            })
        };
        let execution = self.inner.executions.get(domain).ok_or_else(unavailable)?;
        let entity = NodeRef::new(ModelKind::WasmProcessor, processor.clone());
        let node = execution
            .revision
            .nodes
            .get(&entity)
            .ok_or_else(unavailable)?;
        Ok(node
            .units
            .keys()
            .filter(|unit| scope.selects_unit(**unit, node.resolved_parametrization.as_ref()))
            .filter(|unit| Self::scheduled_unit_executes_locally(node, **unit, local))
            .map(|unit| {
                match execution
                    .node_tasks
                    .get(&NodeUnitRef::new(entity.clone(), *unit))
                {
                    Some(task) => Ok(task.commands.clone()),
                    None => Err(Report::new(WasmStateResetRuntimeError::UnitUnavailable {
                        processor: processor.clone(),
                        unit: *unit,
                    })),
                }
            })
            .collect())
    }

    pub(crate) fn verify_wasm_state_reset_gate(
        &self,
        coordination: &CoordinationIdentity,
        domain: &DomainName,
        processor: &ModelName,
        scope: WasmStateResetScope,
    ) -> error_stack::Result<(), WasmStateResetRuntimeError> {
        let entity = NodeRef::new(ModelKind::WasmProcessor, processor.clone());
        let units = match self.inner.executions.get(domain) {
            Some(execution) => match execution.revision.nodes.get(&entity) {
                Some(node) => node
                    .units
                    .keys()
                    .copied()
                    .filter(|unit| {
                        scope.selects_unit(*unit, node.resolved_parametrization.as_ref())
                    })
                    .collect::<Vec<_>>(),
                None => Vec::new(),
            },
            None => Vec::new(),
        };
        if !units.is_empty()
            && units.into_iter().all(|unit| {
                self.entity_gate_operation_owns_unit(
                    coordination,
                    domain,
                    &NodeUnitRef::new(entity.clone(), unit),
                    EntityGatePurpose::WasmStateReset(scope),
                )
            })
        {
            return Ok(());
        }
        Err(Report::new(WasmStateResetRuntimeError::GateNotHeld {
            processor: processor.clone(),
        }))
    }

    pub(crate) async fn prepare_wasm_state_reset(
        &self,
        coordination: &CoordinationIdentity,
        domain: &DomainName,
        processor: &ModelName,
        preparation: WasmStateResetPreparation,
    ) -> error_stack::Result<(), WasmStateResetRuntimeError> {
        self.verify_wasm_state_reset_gate(coordination, domain, processor, preparation.scope)?;
        let commands = self.wasm_state_reset_commands(domain, processor, preparation.scope)?;
        if commands.is_empty() {
            return Err(Report::new(
                WasmStateResetRuntimeError::ProcessorUnavailable {
                    processor: processor.clone(),
                },
            ));
        }
        for commands in commands {
            nervix_primitives::task::consume_budget().await;
            let commands = commands?;
            let (response, receiver) = oneshot::channel();
            commands
                .send(ProcessorNodeCommand::PrepareWasmStateReset {
                    preparation: preparation.clone(),
                    response,
                })
                .await
                .map_err(|_| {
                    Report::new(WasmStateResetRuntimeError::CommandUnavailable {
                        processor: processor.clone(),
                    })
                })?;
            receiver.await.map_err(|_| {
                Report::new(WasmStateResetRuntimeError::ResponseDropped {
                    processor: processor.clone(),
                })
            })??;
        }
        Ok(())
    }

    pub(crate) async fn abort_wasm_state_reset(
        &self,
        coordination: &CoordinationIdentity,
        domain: &DomainName,
        processor: &ModelName,
        request: CommandExecutionReference,
        scope: WasmStateResetScope,
    ) -> error_stack::Result<(), WasmStateResetRuntimeError> {
        self.verify_wasm_state_reset_gate(coordination, domain, processor, scope)?;
        let commands = self.wasm_state_reset_commands(domain, processor, scope)?;
        let mut failure: Option<Report<WasmStateResetRuntimeError>> = None;
        for commands in commands {
            nervix_primitives::task::consume_budget().await;
            let result = async {
                let commands = commands?;
                let (response, receiver) = oneshot::channel();
                commands
                    .send(ProcessorNodeCommand::AbortWasmStateReset {
                        request: request.clone(),
                        response,
                    })
                    .await
                    .map_err(|_| {
                        Report::new(WasmStateResetRuntimeError::CommandUnavailable {
                            processor: processor.clone(),
                        })
                    })?;
                receiver.await.map_err(|_| {
                    Report::new(WasmStateResetRuntimeError::ResponseDropped {
                        processor: processor.clone(),
                    })
                })?
            }
            .await;
            if let Err(error) = result {
                match &mut failure {
                    Some(failure) => failure.extend_one(error),
                    None => failure = Some(error),
                }
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(())
    }

    /// Make the first state of `branch`'s fresh guest the branch's newest save in `generation`, the
    /// one the reset began for the branch, unless an earlier commit of the reset did. The save is
    /// sealed with the lifetime the branch keeps through the reset.
    ///
    /// The save counts at once, as the one after any callback does. A reset whose owner is lost
    /// before the first copy starts the new lifetime empty again, which is the same state.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one replacement state generation installs its first save"
        )
    )]
    pub(super) fn save_fresh_wasm_state(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        unit: Unit,
        branch: &mut PreparedWasmStateResetBranch,
        generation: WasmStateGeneration,
    ) -> error_stack::Result<(), WasmStateResetRuntimeError> {
        let Some(bytes) = branch.initial_state.take() else {
            return Ok(());
        };
        match self.fresh_wasm_state(domain, processor, unit, branch.key.clone(), generation) {
            Ok(state) => {
                let _publication = self.backup_publication(domain);
                state.save(bytes, branch.lifetime);
                Ok(())
            }
            Err(error) => {
                branch.initial_state = Some(bytes);
                Err(error)
            }
        }
    }

    /// The state of the branch `key` in `generation`, the one the reset began for it, in the history
    /// in which this node's own run forms its state. The node must still own the unit.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one replacement state generation installs its first save"
        )
    )]
    fn fresh_wasm_state(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        unit: Unit,
        key: Option<BranchKey>,
        generation: WasmStateGeneration,
    ) -> error_stack::Result<Arc<ReplicatedWasmProcessorState>, WasmStateResetRuntimeError> {
        let failed = || WasmStateResetRuntimeError::FreshBranch {
            processor: processor.clone(),
        };
        let placement = self
            .run_wasm_state_placement_for_branch(domain, processor, unit, key, Some(generation))
            .change_context_lazy(failed)?;
        let state = self
            .replicated_wasm_processor_state(placement)
            .change_context_lazy(failed)?;
        self.check_wasm_state_authority(&state)
            .change_context_lazy(failed)?;
        Ok(state)
    }
}
