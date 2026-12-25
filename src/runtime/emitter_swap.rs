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
    entity_swap_restore::{EmitterInputRegistration, EmitterUnitSwap, EntitySwapJournal},
    *,
};
use crate::emitter_execution_plan::EmitterInputUnits;

impl Runtime {
    /// Replaces the tasks of `entity`'s units in `domain` with tasks of the emitter `revision`
    /// plans. A changed emitter (`replace_all`) replaces every unit; a reassignment only the units
    /// whose local placement changed, so the other instances keep their tasks and connectors.
    pub(super) async fn swap_emitter_entity(
        &self,
        context: EntitySwapContext<'_, '_>,
        entity: &NodeRef,
        replace_all: bool,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let EntitySwapContext {
            domain,
            revision,
            registrations,
            local_node_id,
        } = context;
        let build = || RuntimeError::build_domain_execution(domain);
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
        let old_emitter = {
            let Some(execution) = self.inner.executions.get(domain) else {
                return Err(emitter_swap_unavailable());
            };
            let Some(old_emitter) = execution.revision.emitters.emitter(&emitter_name).cloned()
            else {
                return Err(Report::new(ExecutionBuildError::MissingInstalledNode {
                    node: entity.clone(),
                })
                .change_context(build()));
            };
            old_emitter
        };
        let units =
            self.processor_units_to_swap(domain, entity, revision, replace_all, local_node_id);
        for unit in units {
            nervix_primitives::task::consume_budget().await;
            let owner = NodeUnitRef::new(entity.clone(), unit);
            let step = journal.record(EmitterUnitSwap::new(owner.clone()));
            let old_task = {
                let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                    return Err(emitter_swap_unavailable());
                };
                execution.emitter_tasks.remove(&owner)
            };
            let had_old_task = old_task.is_some();
            if let Some(old_task) = old_task
                && let Err(failure) = old_task
                    .stop(self.domain_drain_timeout(), self.graceful_task_stop())
                    .await
            {
                let drain = failure.drain_description();
                let (error, old_task) = failure.into_parts();
                if let Some(mut execution) = self.inner.executions.get_mut(domain) {
                    execution.emitter_tasks.insert(owner, old_task);
                }
                return Err(error
                    .change_context(ExecutionBuildError::StopEmitter {
                        emitter: emitter_name,
                        drain,
                    })
                    .change_context(build()));
            }
            if had_old_task {
                journal.step(step).record_previous_stopped();
            }
            #[cfg(feature = "testing")]
            self.hold_or_fail_entity_swap(domain, entity, local_node_id)
                .await?;

            let executes_locally =
                Self::scheduled_unit_executes_locally(desired_node, unit, local_node_id)
                    && !desired_emitter.is_idle(unit);
            /// What spawning the swapped emitter unit's task needs from the domain
            /// execution, taken while it is borrowed so the spawn itself runs without
            /// holding that borrow.
            struct EmitterSpawnInputs {
                shutdown: watch::Sender<bool>,
                codecs: HashMap<CodecName, Arc<CompiledCodec>>,
                endpoint_routes: HashMap<EndpointName, EndpointRoute>,
                deps: EmitterTaskDeps,
                inputs: Vec<EmitterInput>,
            }

            let spawn = {
                let Some(execution) = self.inner.executions.get_mut(domain) else {
                    return Err(emitter_swap_unavailable());
                };
                // Every input of the replacement has its relay boundary, and its dependencies
                // bind, before any registration moves, so neither failure leaves a relay counting
                // a consumer that has no receiver.
                let replacement = if executes_locally {
                    let mut boundaries = Vec::with_capacity(desired_emitter.inputs.len());
                    for input in &desired_emitter.inputs {
                        let Some(services) = execution.relay_services.get(&input.relay) else {
                            return Err(Report::new(ExecutionBuildError::MissingRelayBoundary {
                                relay: input.relay.clone(),
                            })
                            .change_context(build()));
                        };
                        boundaries.push((input, services.clone()));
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
                    Some((boundaries, deps))
                } else {
                    None
                };
                if had_old_task {
                    for input in &old_emitter.inputs {
                        let Some(services) = execution.relay_services.get(&input.relay) else {
                            continue;
                        };
                        // A relay this swap repartitioned replaced the services the old consumers
                        // counted in.
                        if !registrations.counts(&input.relay, entity, None) {
                            continue;
                        }
                        match old_emitter.input_units(unit, input) {
                            EmitterInputUnits::WholeRelay => {
                                services.remove_local_runtime_consumer(old_emitter.mode);
                                journal
                                    .step(step)
                                    .record_withdrawn(EmitterInputRegistration::new(
                                        input.relay.clone(),
                                        None,
                                    ));
                            }
                            EmitterInputUnits::Units(relay_units) => {
                                for relay_unit in relay_units {
                                    services.remove_local_unit_runtime_consumer(
                                        old_emitter.mode,
                                        relay_unit,
                                    );
                                    journal.step(step).record_withdrawn(
                                        EmitterInputRegistration::new(
                                            input.relay.clone(),
                                            Some(relay_unit),
                                        ),
                                    );
                                }
                            }
                        }
                    }
                }
                match replacement {
                    None => None,
                    Some((boundaries, deps)) => {
                        let mut inputs = Vec::new();
                        for (input, services) in boundaries {
                            match desired_emitter.input_units(unit, input) {
                                EmitterInputUnits::WholeRelay => {
                                    let fan_in =
                                        services.add_local_runtime_consumer(desired_emitter.mode);
                                    journal.step(step).record_registered(
                                        desired_emitter.mode,
                                        services.clone(),
                                        None,
                                    );
                                    inputs.push(EmitterInput {
                                        relay: input.relay.clone(),
                                        relay_unit: None,
                                        fan_in,
                                    });
                                }
                                EmitterInputUnits::Units(relay_units) => {
                                    for relay_unit in relay_units {
                                        let fan_in = services.add_local_unit_runtime_consumer(
                                            desired_emitter.mode,
                                            relay_unit,
                                        );
                                        journal.step(step).record_registered(
                                            desired_emitter.mode,
                                            services.clone(),
                                            Some(relay_unit),
                                        );
                                        inputs.push(EmitterInput {
                                            relay: input.relay.clone(),
                                            relay_unit: Some(relay_unit),
                                            fan_in,
                                        });
                                    }
                                }
                            }
                        }
                        Some(EmitterSpawnInputs {
                            shutdown: execution.shutdown.clone(),
                            codecs: execution.codecs.clone(),
                            endpoint_routes: execution.endpoint_routes.clone(),
                            deps,
                            inputs,
                        })
                    }
                }
            };
            if let Some(spawn) = spawn {
                let task = self
                    .spawn_emitter_task(
                        EmitterTaskBuildDeps {
                            domain,
                            shutdown_tx: &spawn.shutdown,
                            codecs: &spawn.codecs,
                            endpoint_routes: &spawn.endpoint_routes,
                            deps: spawn.deps,
                        },
                        desired_emitter.as_ref().clone(),
                        unit,
                        spawn.inputs,
                    )
                    .change_context_lazy(build)?;
                let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                    return Err(emitter_swap_unavailable());
                };
                execution.emitter_tasks.insert(owner, task);
                journal.step(step).record_started(desired_emitter.mode);
            }
            #[cfg(feature = "testing")]
            if had_old_task && !executes_locally {
                self.inner
                    .fault_injection
                    .pause_emitter_swap_after_detach_if_armed(domain, &emitter_name)
                    .await;
            }
        }
        Ok(())
    }
}
