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
    entity_swap_restore::{EmitterUnitSwap, EntitySwapJournal},
    *,
};
use crate::emitter_execution_plan::EmitterInputPlan;

impl Runtime {
    /// Replaces the tasks of `entity`'s units in `domain` with tasks of the emitter `revision`
    /// plans. A changed emitter (`replace_all`) replaces every unit; a reassignment only the units
    /// whose local placement changed, so the other instances keep their tasks and connectors.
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
        {
            let Some(execution) = self.inner.executions.get(domain) else {
                return Err(emitter_swap_unavailable());
            };
            if execution.revision.emitters.emitter(&emitter_name).is_none() {
                return Err(Report::new(ExecutionBuildError::MissingInstalledNode {
                    node: entity.clone(),
                })
                .change_context(build()));
            }
        }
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
            /// What starting the swapped emitter unit's task needs from the domain execution, taken
            /// while it is borrowed so that everything after it runs without holding that borrow.
            struct EmitterReplacement<'plan> {
                shutdown: watch::Sender<bool>,
                codecs: HashMap<CodecName, Arc<CompiledCodec>>,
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
                    deps,
                    relays,
                })
            } else {
                None
            };
            let after = context.inputs_after(&owner);
            self.withdraw_unit_inputs(domain, &context.inputs_before(&owner), &after);
            if let Some(replacement) = replacement {
                journal.step(step).record_registered(after);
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
                journal.step(step).record_started();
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
