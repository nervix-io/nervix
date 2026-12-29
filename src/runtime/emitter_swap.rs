//! Swapping the tasks of one emitter while a schedule's entity swap applies.
//!
//! Layer: data plane.
//! - **Owns.** Stopping the outgoing task of each emitter unit to swap, moving its relay consumer
//!   registrations to the incoming plan, and spawning the unit's replacement task where it runs.
//! - **Depends on.** The installed domain execution, the decided emitter plan and its served relay
//!   units, and the emitter task supervisor.
//! - **Must not know.** Placement decisions, connector drivers or the schedule's other entities.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "an entity swap of schedule publication replaces one emitter's unit tasks and \
                  consumer registrations once per published revision"
    )
)]

use error_stack::ResultExt as _;

use super::{
    emitter_supervision::EmitterInput,
    entity_swap::EntitySwapContext,
    entity_swap_restore::{EntitySwapJournal, EntitySwapStep, ReaderUnitStart},
    *,
};
use crate::emitter_execution_plan::EmitterInputPlan;

impl Runtime {
    /// Stops the task of each unit of the emitter `entity` to swap where it runs on this node,
    /// recording each stop in `journal`, so a swap that fails afterwards starts the task again. An
    /// emitter `revision` does not plan, or the installed execution lacks, fails the swap before
    /// anything of it stops.
    ///
    /// The swap has already held the emitter's input relays, so nothing new reaches it. Each task
    /// publishes what it already received, and what its error arms send goes into relays the swap
    /// does not hold yet. A task that cannot end keeps running, and its stop fails the swap. The
    /// registrations of a stopped unit stay, for its replacement to read on through.
    pub(super) async fn stop_swapped_emitter(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        revision: &ExecutionRevision,
        replace_all: bool,
        local_node_id: Option<&ClusterNodeName>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let unavailable = || {
            Report::new(ExecutionBuildError::ExecutionUnavailable {
                step: ExecutionStep::EmitterSwap,
            })
            .change_context(build())
        };
        let emitter = EmitterName::from(&entity.identifier);
        if revision.emitters.emitter(&emitter).is_none() {
            return Err(Report::new(ExecutionBuildError::MissingDesiredNode {
                node: entity.clone(),
            })
            .change_context(build()));
        }
        {
            let Some(execution) = self.inner.executions.get(domain) else {
                return Err(unavailable());
            };
            if execution.revision.emitters.emitter(&emitter).is_none() {
                return Err(Report::new(ExecutionBuildError::MissingInstalledNode {
                    node: entity.clone(),
                })
                .change_context(build()));
            }
        }
        for unit in self.running_units_to_swap(domain, entity, revision, replace_all, local_node_id)
        {
            nervix_primitives::task::consume_budget().await;
            let owner = NodeUnitRef::new(entity.clone(), unit);
            let task = {
                let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                    return Err(unavailable());
                };
                execution.emitter_tasks.remove(&owner)
            };
            let Some(task) = task else {
                continue;
            };
            let stopped = {
                // The unit has everything it will get, and ends once that went on. A batch its
                // error arms hold can wait for this node's next route, or behind one that does.
                let _waiting = self.wait_for_unit_end(&DomainNodeUnitRef::new(
                    owner.node.clone().in_domain(domain),
                    owner.unit,
                ));
                task.stop(self.domain_drain_timeout(), self.graceful_task_stop())
                    .await
            };
            if let Err(failure) = stopped {
                let drain = failure.drain_description();
                let (error, task) = failure.into_parts();
                if let Some(mut execution) = self.inner.executions.get_mut(domain) {
                    execution.emitter_tasks.insert(owner, task);
                }
                return Err(error
                    .change_context(ExecutionBuildError::StopEmitter { emitter, drain })
                    .change_context(build()));
            }
            journal.record_emitter_stopped(owner);
            #[cfg(feature = "testing")]
            self.hold_or_fail_entity_swap(domain, entity, local_node_id)
                .await?;
        }
        Ok(())
    }

    /// Starts the tasks of the emitter `revision` plans for each unit of `entity` to swap, where
    /// the unit runs on this node. A changed emitter (`replace_all`) replaces every unit; a
    /// reassignment only the units whose local placement changed, so the other instances keep
    /// their tasks and connectors. The swap stopped each previous task before its main hold.
    pub(super) async fn swap_emitter_entity(
        &self,
        context: EntitySwapContext<'_>,
        entity: &NodeRef,
        replace_all: bool,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let EntitySwapContext {
            domain,
            revision,
            installed: _,
            local_node_id,
        } = context;
        let build = || RuntimeError::build_domain_execution(domain);
        self.stop_swapped_emitter(
            domain,
            entity,
            revision,
            replace_all,
            local_node_id,
            journal,
        )
        .await?;
        let emitter_name = EmitterName::from(&entity.identifier);
        let Some(desired_emitter) = revision.emitters.emitter(&emitter_name).cloned() else {
            return Err(Report::new(ExecutionBuildError::MissingDesiredNode {
                node: entity.clone(),
            })
            .change_context(build()));
        };
        let desired_node = revision
            .nodes
            .get(entity)
            .assured("the emitter plan was decided from this same schedule");
        let emitter_swap_unavailable = || {
            Report::new(ExecutionBuildError::ExecutionUnavailable {
                step: ExecutionStep::EmitterSwap,
            })
            .change_context(build())
        };
        let units =
            self.processor_units_to_swap(domain, entity, revision, replace_all, local_node_id);
        for unit in units {
            nervix_primitives::task::consume_budget().await;
            let owner = NodeUnitRef::new(entity.clone(), unit);
            #[cfg(feature = "testing")]
            if !journal.stopped_reader(&owner) {
                self.hold_or_fail_entity_swap(domain, entity, local_node_id)
                    .await?;
            }

            let executes_locally =
                Self::scheduled_unit_executes_locally(desired_node, unit, local_node_id)
                    && !desired_emitter.is_idle(unit);
            /// What starting the swapped emitter unit's task needs from the domain execution, taken
            /// while it is borrowed so that everything after it runs without holding that borrow.
            struct EmitterReplacement<'plan> {
                shutdown: watch::Sender<bool>,
                codecs: HashMap<CodecName, Arc<CompiledCodec>>,
                endpoint_routes: HashMap<EndpointName, EndpointRoute>,
                deps: EmitterTaskDeps,
                relays: Vec<(&'plan EmitterInputPlan, RelayBoundaryFanout)>,
            }

            // Every input of the replacement has its relay, and its dependencies bind, before any
            // registration moves, so neither failure leaves a relay with a reader that does not
            // run.
            let replacement = if executes_locally {
                let Some(execution) = self.inner.executions.get(domain) else {
                    return Err(emitter_swap_unavailable());
                };
                let mut relays = Vec::with_capacity(desired_emitter.inputs.len());
                for input in &desired_emitter.inputs {
                    let Some(services) = execution.relay_services.get(&input.relay) else {
                        return Err(Report::new(ExecutionBuildError::MissingRelayBoundary {
                            relay: input.relay.clone(),
                        })
                        .change_context(build()));
                    };
                    relays.push((input, services.fanout.clone()));
                }
                let deps = self
                    .emitter_task_deps(
                        ExecutionBuildDeps::from_routing(
                            domain,
                            &execution,
                            self.inner.vm_settings,
                        ),
                        &desired_emitter,
                    )
                    .change_context_lazy(build)?;
                Some(EmitterReplacement {
                    shutdown: execution.shutdown.clone(),
                    codecs: execution.codecs.clone(),
                    endpoint_routes: execution.endpoint_routes.clone(),
                    deps,
                    relays,
                })
            } else {
                None
            };
            let after = context.inputs_after(&owner);
            self.withdraw_unit_inputs(domain, &context.inputs_before(&owner), &after);
            let Some(replacement) = replacement else {
                #[cfg(feature = "testing")]
                if journal.stopped_reader(&owner) {
                    self.inner
                        .fault_injection
                        .pause_emitter_swap_after_detach_if_armed(domain, &emitter_name)
                        .await;
                }
                continue;
            };
            journal.record_step(EntitySwapStep::EmitterStart(ReaderUnitStart {
                owner: owner.clone(),
                inputs: after,
            }));
            let mut inputs = Vec::new();
            for (input, fanout) in replacement.relays {
                inputs.extend(EmitterInput::of_relay(
                    entity,
                    &desired_emitter,
                    unit,
                    input,
                    &fanout,
                ));
            }
            let task = self
                .spawn_emitter_task(
                    EmitterTaskBuildDeps {
                        domain,
                        shutdown_tx: &replacement.shutdown,
                        codecs: &replacement.codecs,
                        endpoint_routes: &replacement.endpoint_routes,
                        deps: replacement.deps,
                    },
                    desired_emitter.as_ref().clone(),
                    unit,
                    inputs,
                )
                .change_context_lazy(build)?;
            let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                return Err(emitter_swap_unavailable());
            };
            execution.emitter_tasks.insert(owner, task);
        }
        Ok(())
    }
}
