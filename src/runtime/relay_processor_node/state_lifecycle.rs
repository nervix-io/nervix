//! Live-state publication, checkpointing, state changes, and snapshot task setup for one
//! processor branch node.
//!
//! Layer: data plane.
//! - **Owns.** Publishing, checkpointing, and mutating a branch processor's retained state and
//!   spawning its background snapshot writer.
//! - **Depends on.** The owning `RelayProcessorNode`, branch runtime services, and state
//!   publishers.
//! - **Must not know.** Plexus parsing, semantic Models, or cluster scheduling policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "one pending processor request applies backpressure to its relay"
    )
)]
const PROCESSOR_REQUEST_CAPACITY: usize = 1;

impl RelayProcessorNode {
    /// Publish the live state this branch task owns for everything outside the task to read,
    /// while the branch keeps running.
    pub(in crate::runtime) fn snapshot_live_state(
        &mut self,
        branch: &mut BranchRuntime,
    ) -> error_stack::Result<(), ProcessorLiveStateError> {
        self.publish_live_state(branch, LiveStatePublication::Running)
    }

    /// Publish the live state this branch task owns as the last state before the branch stops,
    /// so a window's copy says it confirmed nothing after it, and a reorderer's or a correlator's
    /// that it holds nothing: what it still holds is cut as the branch ends. After an enforced stop
    /// both keep the copy they published last, whose rows continue once the domain starts.
    pub(in crate::runtime) fn publish_final_live_state(
        &mut self,
        branch: &mut BranchRuntime,
    ) -> error_stack::Result<(), ProcessorLiveStateError> {
        self.publish_live_state(branch, LiveStatePublication::Final)
    }

    fn publish_live_state(
        &mut self,
        branch: &mut BranchRuntime,
        publication: LiveStatePublication,
    ) -> error_stack::Result<(), ProcessorLiveStateError> {
        match &mut self.operation {
            RelayProcessorOperationNode::Deduplicator { keyspace, .. } => {
                keyspace.publish();
                Ok(())
            }
            RelayProcessorOperationNode::WindowProcessor {
                state,
                replicated_state,
                ..
            } => {
                let changed = replicated_state.generations.is_live_dirty();
                let publication = match publication {
                    LiveStatePublication::Final => WindowPublication::Final,
                    LiveStatePublication::Running => {
                        if !changed {
                            return Ok(());
                        }
                        let now = match branch.domain_clock.snapshot() {
                            Ok(snapshot) => snapshot.now(),
                            Err(error) => {
                                let error =
                                    error.change_context(WindowProcessorError::PublicationTime {
                                        processor: self.processor.clone(),
                                    });
                                return Err(report_window_publication_failure(
                                    branch,
                                    self.kind,
                                    &self.processor,
                                    error,
                                ));
                            }
                        };
                        WindowPublication::Running { now }
                    }
                };
                if !publication.is_due(state.last_copy, changed) {
                    return Ok(());
                }
                // The window confirmed its rows as it took them in, so a publication that fails
                // keeps every row: the failure is reported, the window stays changed, and the next
                // publication tries again.
                if let Err(error) = publish_window_processor_live_state(
                    &self.processor,
                    replicated_state,
                    state,
                    publication,
                ) {
                    replicated_state.generations.mark_live_dirty();
                    return Err(report_window_publication_failure(
                        branch,
                        self.kind,
                        &self.processor,
                        error,
                    ));
                }
                Ok(())
            }
            RelayProcessorOperationNode::Reorderer {
                output_routes,
                output_buffers,
                arrival_sequence,
                held_copy,
                ..
            } => {
                match publication {
                    LiveStatePublication::Final => {
                        let stop_enforced = nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a branch reads how its domain's stop ended as it publishes its last \
                             state",
                            branch.runtime.stop_was_enforced(&branch.domain)
                        );
                        if stop_enforced {
                            held_copy.leave();
                        } else {
                            held_copy.cut();
                        }
                    }
                    LiveStatePublication::Running => {
                        let taken_at = branch
                            .domain_clock
                            .snapshot()
                            .change_context_lazy(|| ProcessorLiveStateError {
                                branch: BranchScope::from(&branch.key),
                            })?
                            .now();
                        held_copy.publish(
                            *arrival_sequence,
                            &output_routes.routes,
                            output_buffers,
                            taken_at,
                        );
                    }
                }
                Ok(())
            }
            RelayProcessorOperationNode::Correlator {
                state, publisher, ..
            } => {
                match publication {
                    LiveStatePublication::Final => {
                        let stop_enforced = nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a branch reads how its domain's stop ended as it publishes its last \
                             state",
                            branch.runtime.stop_was_enforced(&branch.domain)
                        );
                        if stop_enforced {
                            publisher.leave();
                        } else {
                            publisher.end();
                        }
                    }
                    LiveStatePublication::Running => publisher.publish(state),
                }
                Ok(())
            }
            RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::Inferencer { .. }
            | RelayProcessorOperationNode::WasmProcessor { .. } => Ok(()),
        }
    }

    pub(in crate::runtime) async fn checkpoint_live_state(
        &mut self,
        branch: &mut BranchRuntime,
        execution_now: Timestamp,
        purpose: ProcessorCheckpointPurpose,
    ) -> OwnershipHandoffResult<()> {
        match &mut self.operation {
            RelayProcessorOperationNode::Inferencer { session, .. } => {
                if let Some(carried) = session.carried() {
                    carried.checkpoint();
                }
                Ok(())
            }
            RelayProcessorOperationNode::Deduplicator { keyspace, .. } => {
                keyspace.publish();
                Ok(())
            }
            RelayProcessorOperationNode::WindowProcessor {
                state,
                replicated_state,
                ..
            } => {
                // A handoff moves the branch next, so its copy is final. A backup cut's branch
                // keeps running after it; the quiesced cut itself marks the copy it archives.
                let publication = match purpose {
                    ProcessorCheckpointPurpose::OwnershipHandoff(_) => WindowPublication::Final,
                    ProcessorCheckpointPurpose::BackupCut => {
                        WindowPublication::Running { now: execution_now }
                    }
                };
                let changed = replicated_state.generations.is_live_dirty();
                if !publication.is_due(state.last_copy, changed) {
                    return Ok(());
                }
                publish_window_processor_live_state(
                    &self.processor,
                    replicated_state,
                    state,
                    publication,
                )
                .map_err(|error| OwnershipHandoffError::checkpoint(format!("{error:#}")))
            }
            RelayProcessorOperationNode::WasmProcessor {
                instance,
                replicated_state,
                ..
            } => {
                let Some(live) = instance.as_mut() else {
                    return Ok(());
                };
                match purpose {
                    // The guest saved its state after its last callback that decided an input.
                    ProcessorCheckpointPurpose::BackupCut => Ok(()),
                    ProcessorCheckpointPurpose::OwnershipHandoff(_) => {
                        save_wasm_guest_for_handoff(
                            &branch.runtime,
                            &self.processor,
                            replicated_state,
                            live,
                            execution_now,
                        )
                        .await
                    }
                }
            }
            RelayProcessorOperationNode::Reorderer {
                output_buffers,
                held_copy,
                ..
            } => {
                match purpose {
                    // An archive leaves out the rows a reorderer holds.
                    ProcessorCheckpointPurpose::BackupCut => {}
                    ProcessorCheckpointPurpose::OwnershipHandoff(_) => {
                        held_copy.hand_over(output_buffers);
                    }
                }
                Ok(())
            }
            RelayProcessorOperationNode::Correlator {
                state, publisher, ..
            } => {
                match purpose {
                    // An archive leaves out the records a correlator keeps waiting.
                    ProcessorCheckpointPurpose::BackupCut => {}
                    ProcessorCheckpointPurpose::OwnershipHandoff(_) => publisher.hand_over(state),
                }
                Ok(())
            }
            RelayProcessorOperationNode::Junction { .. } => Ok(()),
        }
    }

    /// Applies a statement's change to the state this node keeps for its branch, between two of the
    /// branch's batches. `now` is the branch's time.
    ///
    /// A statement is refused before it reaches a branch whose state accepts no change, so a node
    /// that keeps no such state lets go of the change, which tells the statement that it changed
    /// nothing.
    pub(in crate::runtime) async fn change_state(
        &mut self,
        branch: &mut BranchRuntime,
        now: Timestamp,
        change: BranchStateChange,
    ) {
        match &mut self.operation {
            RelayProcessorOperationNode::Deduplicator {
                keyspace, max_time, ..
            } => change.apply_to_keys(keyspace, now, *max_time).await,
            RelayProcessorOperationNode::Inferencer { session, .. } => {
                if let Some(carried) = session.carried_mut() {
                    change.apply_to_inferencer(carried);
                } else {
                    drop(change);
                }
            }
            RelayProcessorOperationNode::WasmProcessor {
                output_routes,
                resource,
                resource_version,
                file,
                limits,
                rejected_state_policy,
                compiled,
                instance,
                replicated_state,
                lifetime,
                ack_map,
                state_reset,
                ..
            } => {
                let BranchStateChange::ChangeWasmTable {
                    work,
                    request,
                    ticket,
                } = change
                else {
                    return;
                };
                let Some(begun) = ticket.begin() else {
                    return;
                };
                let outcome = crate::runtime::state_change::wasm::apply_wasm_state_change(
                    crate::runtime::state_change::wasm::WasmBranchChangeContext {
                        branch,
                        node_kind: self.kind,
                        processor: &self.processor,
                        input_relays: &self.input_relays,
                        output_routes,
                        resource,
                        resource_version: *resource_version,
                        file,
                        limits: *limits,
                        rejected_state_policy: *rejected_state_policy,
                        replicated_state,
                        lifetime: *lifetime,
                        state_reset,
                        now,
                    },
                    compiled,
                    instance,
                    ack_map,
                    request,
                )
                .await;
                begun.finish(outcome);
                drop(work);
            }
            RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::WindowProcessor { .. }
            | RelayProcessorOperationNode::Reorderer { .. }
            | RelayProcessorOperationNode::Correlator { .. } => drop(change),
        }
    }

    pub(in crate::runtime) fn spawn_snapshot_task(
        &self,
        runtime: &Runtime,
        shutdown_tx: &watch::Sender<bool>,
        saves: &UnitSaves,
    ) -> SpawnedSnapshotTask {
        let published = match &self.operation {
            RelayProcessorOperationNode::Deduplicator { keyspace, .. } => {
                PublishedBranchState::Deduplicator(keyspace.state().clone())
            }
            RelayProcessorOperationNode::WindowProcessor {
                replicated_state, ..
            } => PublishedBranchState::WindowProcessor(replicated_state.clone()),
            RelayProcessorOperationNode::Inferencer { session, .. } => {
                let Some(carried) = session.carried() else {
                    return SpawnedSnapshotTask {
                        task: None,
                        requests: None,
                    };
                };
                PublishedBranchState::Inferencer(carried.publication().clone())
            }
            RelayProcessorOperationNode::WasmProcessor {
                replicated_state, ..
            } => PublishedBranchState::WasmProcessor(replicated_state.clone()),
            RelayProcessorOperationNode::Reorderer { held_copy, .. } => {
                PublishedBranchState::Reorderer(held_copy.publication().clone())
            }
            RelayProcessorOperationNode::Correlator { publisher, .. } => {
                PublishedBranchState::Correlator(publisher.publication().clone())
            }
            RelayProcessorOperationNode::Junction { .. } => {
                return SpawnedSnapshotTask {
                    task: None,
                    requests: None,
                };
            }
        };
        let (request_tx, request_rx) = mpsc::channel(PROCESSOR_REQUEST_CAPACITY);
        let task = if let RelayProcessorOperationNode::Inferencer { session, .. } = &self.operation
            && let Some(carried) = session.carried()
        {
            runtime.spawn_published_branch_state_snapshot_task(
                shutdown_tx,
                published,
                request_tx,
                carried.metrics(),
                saves,
            )
        } else {
            runtime.spawn_published_branch_state_snapshot_task(
                shutdown_tx,
                published,
                request_tx,
                (),
                saves,
            )
        };
        let requests = task.is_some().then_some(request_rx);
        SpawnedSnapshotTask { task, requests }
    }
}

/// Whether a branch publishes its live state while it keeps running or as it stops.
#[derive(Debug, Clone, Copy)]
enum LiveStatePublication {
    Running,
    Final,
}

/// Report a window publication that failed as an internal error. It names no row, so no arm
/// handles it and it refuses none: the window keeps every row it confirmed and publishes again
/// next time.
fn report_window_publication_failure(
    branch: &BranchRuntime,
    kind: ModelKind,
    processor: &ModelName,
    error: Report<WindowProcessorError>,
) -> Report<ProcessorLiveStateError> {
    branch.runtime.handle_internal_processor_error_for_acks(
        &branch.domain,
        kind,
        processor,
        [],
        &error,
    );
    error.change_context(ProcessorLiveStateError {
        branch: BranchScope::from(&branch.key),
    })
}
