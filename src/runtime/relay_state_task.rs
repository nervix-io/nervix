//! The task that keeps one materialized relay unit's rows on the node that owns the unit.
//!
//! Layer: data plane.
//!
//! - **Owns.** The state task's lifetime and stop, applying the unit's batches to its replicated
//!   materialized state as the latest record by timestamp, deleting the row of a branch the
//!   parametrizer partition removes, once the node's lists of branches decide about that row, and,
//!   while the relay's parametrizer changes its partition count, the order in which the unit's
//!   claims, parked batches and holder steps apply.
//! - **Depends on.** The relay's fan-in, its replicated materialized state, the relay interaction,
//!   the parametrizer partition's published table, the unit's ownership freeze and its partition
//!   moves.
//! - **Must not know.** Plexus text, transaction planning, consensus, or how a materialized read
//!   reaches the rows.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "relay membership and channel installation establish retained branch and \
                  delivery handles"
    )
)]

use std::ops::ControlFlow;

use nervix_interconnect::{RemoteOperationFailure, RemoteOperationSubject};

use super::{
    branch_listing::ListConfirmations,
    materialized_partition_moves::{
        MaterializedPartitionMoves, MovingRelayUnit, NewestRow, ParkedRowBatch, RelayStateCommand,
        RowAdmission, RowClaimProgress, SettledRows,
    },
    materialized_state::RecordMove,
    parametrizer_partition::FollowedBranch,
    partition_claims::UnitPartitionTransition,
    partition_key_offers::OfferedKey,
    relay_boundary::until_branch_partition_change,
    relay_interaction::RELAY_INTERACTION_COMMAND_CAPACITY,
    state_change::{
        ChangeTurn,
        lookup::{RecordLookup, UnitRecords},
        records::RecordsChange,
    },
    *,
};

/// Why a materialized relay unit's state task did not stop cleanly.
#[derive(Debug, Error, PartialEq, Eq)]
pub(super) enum RelayStateTaskStopError {
    /// The task was cancelled before it ended. Its panic is never a stop's outcome: it ends the
    /// process.
    #[error("relay state task was cancelled before it ended")]
    Join,
    #[error(
        "relay state task was still finishing the work it holds when the limit of its stop \
         passed, and was ended"
    )]
    LimitPassed,
}

/// One materialized relay unit's runtime task: the relay and unit it serves, the replicated state
/// it maintains, the parametrizer whose partition decides its branches, and the fan-in it
/// consumes.
pub(super) struct RelayStateTaskSpec {
    pub(super) relay: RelayName,
    /// The unit whose keys this task materializes. Its fan-in registers with this partition alone,
    /// so it reads no batch of a sibling partition.
    pub(super) unit: Unit,
    pub(super) partitioning: RelayPartitioning,
    pub(super) state: MaterializedRelayStateOriginator,
    /// The parametrizer whose partition decides which of the unit's branches exist; `None` for an
    /// unparametrized relay, whose one row lives as long as the relay.
    pub(super) parametrizer: Option<ParametrizerName>,
    pub(super) receiver: RelayRuntimeFanIn,
    /// The partition transition the unit executes in, while its parametrizer is in one.
    pub(super) transition: Option<UnitPartitionTransition>,
    /// The relay's `CAPACITY`, which bounds the batches the unit parks while their keys' rows are
    /// claimed.
    pub(super) parked_capacity: usize,
}

pub(super) struct RelayStateTask {
    pub(super) unit: Unit,
    pub(super) shutdown: watch::Sender<bool>,
    pub(super) task: JoinHandle<()>,
    /// The claim steps other units of the relay ask of this one, and the changes statements ask of
    /// the records it keeps.
    pub(super) commands: mpsc::Sender<RelayStateCommand>,
    /// Where the statements that change the unit's records take turns.
    pub(super) change_turn: ChangeTurn,
}

impl RelayStateTask {
    /// Stops the state task as `wait` asks: a graceful stop waits for it to apply what its relay
    /// still delivers and end, and an enforced stop ends it at once. A task the limit of a graceful
    /// stop ended is a stop that did not end cleanly.
    pub(super) async fn stop(
        mut self,
        wait: TaskStopWait,
    ) -> error_stack::Result<(), RelayStateTaskStopError> {
        self.shutdown.send_replace(true);
        let unit = self.unit;
        let stopped = wait
            .wait(&mut self.task, |waited| {
                warn!(
                    unit = ?unit,
                    waited = %humantime::format_duration(waited),
                    "relay state task is still finishing the work it holds; waiting for it"
                );
            })
            .await;
        let joined = match stopped {
            TaskStopOutcome::Finished(joined) => joined,
            // The enforced stop ends it at once, as it asked, and reports what it cut.
            TaskStopOutcome::Enforced => {
                self.task.abort();
                self.task.join_after_shutdown("relay state").await;
                return Ok(());
            }
            TaskStopOutcome::LimitPassed => {
                self.task.abort();
                self.task.join_after_shutdown("relay state").await;
                return Err(Report::new(RelayStateTaskStopError::LimitPassed));
            }
        };
        joined.map_err(|cancelled| {
            Report::new(cancelled).change_context(RelayStateTaskStopError::Join)
        })
    }
}

/// What one materialized relay unit's state task owns between events.
struct RelayStateRun {
    runtime: Runtime,
    domain: DomainName,
    relay: RelayName,
    unit: Unit,
    partitioning: RelayPartitioning,
    state: MaterializedRelayStateOriginator,
    parametrizer: Option<ParametrizerName>,
    moves: Option<MaterializedPartitionMoves>,
    /// From when on the lists of branches on this node decide which rows the unit deletes.
    lists: ListConfirmations,
    /// The unit's ownership freeze and its work counts, which a claimed row's install is admitted
    /// with: a planned move captures the unit's rows while the unit is frozen, without asking this
    /// task.
    freeze: OwnershipHandoffFreezeWatch,
    counters: Arc<NodeQuiesceCounters>,
    /// The records a statement looks for, kept while one of them is still on its way here or its
    /// former holder still keeps a copy.
    sought: Option<RecordLookup>,
}

/// What becomes of a batch whose key's row the unit may not hold yet.
enum BatchBranch {
    /// It writes the row. The unit holds one already, or the partition's list names the branch.
    Listed,
    /// It writes the row, although nobody could say whether the partition has the branch.
    Unlisted,
    /// It writes nothing: the partition has removed the branch.
    Removed,
}

impl RelayStateRun {
    /// Goes on with the records a statement looks for. Only this task's own turns change what the
    /// lookup reads, so each turn looks again at those that had not settled.
    fn find_records(&mut self) {
        let Some(lookup) = self.sought.take() else {
            return;
        };
        self.sought = lookup.advance(&mut UnitRecords {
            runtime: &self.runtime,
            unit: self.unit,
            state: &self.state,
            moves: self.moves.as_mut(),
        });
    }

    /// Resolves when the unit's `moves` can go on with what they left waiting for this node, and
    /// never while nothing waits.
    async fn can_go_on(moves: &mut Option<MaterializedPartitionMoves>) {
        match moves {
            Some(moves) => moves.can_go_on().await,
            None => std::future::pending().await,
        }
    }

    /// Goes on with what the unit's moves left waiting for this node.
    async fn go_on_with_moves(&mut self) {
        if let Some(moves) = self.moves.as_mut() {
            moves.go_on(&self.runtime, self.state.read()).await;
        }
    }

    /// Deletes the row of every key whose branch the parametrizer partition no longer holds: the
    /// partition alone decides which branches exist, and a removed branch's value goes with it.
    /// Outside a partition transition the unit's own table on this node decides. While the
    /// partition count changes, a row may lie outside its key's partition, so a row is deleted only
    /// once no published view of the current or the previous count holds its branch. A table this
    /// node cannot read authorizes no deletion, nor does one that its owner has yet to confirm for
    /// the row: it can lack a branch that began while this node was out of reach.
    fn follow_partition(&mut self) -> ControlFlow<()> {
        // Settled before any list is read, and not asked again for a single row below.
        let decided = self.lists.decided();
        if !decided.cover(None) {
            return ControlFlow::Continue(());
        }
        let Some(parametrizer) = self.parametrizer.clone() else {
            return ControlFlow::Continue(());
        };
        let transition = self.moves.as_ref().map(|moves| moves.transition().clone());
        let own_view = match transition {
            Some(_) => None,
            None => {
                let Ok(view) = self.runtime.branch_partition_view_for_unit(
                    &self.domain,
                    &parametrizer,
                    self.unit,
                ) else {
                    return ControlFlow::Continue(());
                };
                Some(view)
            }
        };
        // A row that waits for no confirmation of its own needs no look at what is noted about it.
        let everything_decided = decided.cover_everything();
        let read = self.state.read().clone();
        let flow = read.with_held_keys(|held| {
            for key in held {
                let Some(concrete) = key.as_ref() else {
                    continue;
                };
                let listed = match (&own_view, &transition) {
                    (Some(view), _) => Some(view.entry(concrete).is_some()),
                    (None, Some(transition)) => self.runtime.branch_partition_views_hold_key(
                        &self.domain,
                        &parametrizer,
                        transition,
                        concrete,
                    ),
                    (None, None) => None,
                };
                match listed {
                    Some(true) => {
                        if !everything_decided {
                            self.state.note_listed(key);
                        }
                        continue;
                    }
                    Some(false)
                        if everything_decided
                            || decided.cover(self.state.awaited_listing(key)) => {}
                    Some(false) | None => continue,
                }
                if let Err(error) = self
                    .runtime
                    .delete_materialized_stream_key(&mut self.state, key)
                {
                    warn!(
                        domain = self.domain.as_str(),
                        relay = self.relay.as_str(),
                        error = %format_args!("{error:#}"),
                        "materialized relay assignment changed while deleting a removed branch's row"
                    );
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        });
        if let Some(moves) = self.moves.as_mut() {
            moves.retain_held(self.state.read());
        }
        flow
    }

    /// Handles one event of the unit's relay interaction, and breaks once the interaction has
    /// stopped. `work` counts the event as work of the unit until it is handled; a batch that waits
    /// for its key's claim keeps it.
    async fn handle(
        &mut self,
        event: RelayInteractionEvent<RelayStateCommand>,
        work: Option<NodeQuiesceWorkGuard>,
    ) -> ControlFlow<()> {
        match event {
            RelayInteractionEvent::Batch { relay, batch } => {
                debug_assert_eq!(relay, self.relay);
                self.receive(batch, work).await
            }
            RelayInteractionEvent::Wake => ControlFlow::Continue(()),
            RelayInteractionEvent::ForceFlush(completion) => {
                completion.complete();
                ControlFlow::Continue(())
            }
            RelayInteractionEvent::Command(command) => self.command(command).await,
            RelayInteractionEvent::Stopped(reason) => {
                debug!(
                    domain = self.domain.as_str(),
                    relay = self.relay.as_str(),
                    ?reason,
                    "materialized relay interaction stopped"
                );
                ControlFlow::Break(())
            }
        }
    }

    /// Takes one batch of the relay: applies it, unless its key's row may lie in another unit and
    /// it waits for that row's claim.
    async fn receive(
        &mut self,
        batch: RelayRecordBatch,
        work: Option<NodeQuiesceWorkGuard>,
    ) -> ControlFlow<()> {
        // The fan-in carries the batches of every unit this node owns and of the units whose
        // owners route to its consumers; another unit's keys are that unit's state, never this
        // one's.
        if self.partitioning.unit_of(&batch.key).ok() != Some(self.unit) {
            return ControlFlow::Continue(());
        }
        let parked = ParkedRowBatch { batch, work };
        let admitted = match self.moves.as_mut() {
            Some(moves) => {
                let held = self.state.read().holds_row(&parked.batch.key);
                moves.admit(&self.runtime, held, parked)
            }
            None => RowAdmission::Apply(parked),
        };
        match admitted {
            RowAdmission::Apply(parked) => self.apply(parked.batch).await,
            RowAdmission::Parked => ControlFlow::Continue(()),
        }
    }

    /// Prepares `key`'s row for a batch, and answers whether the batch writes it. An established
    /// row takes the origin the batch's key carries anew. For a key whose row this unit does not
    /// hold yet, the parametrizer partition decides: a batch of a branch the partition has removed
    /// writes no row, since its value went with the branch. A table nobody could read keeps the
    /// batch, so an unreachable owner never loses a value.
    async fn admit_key(&mut self, key: &Option<BranchKey>) -> ControlFlow<(), BatchBranch> {
        if self.take_origin(key)? {
            return ControlFlow::Continue(BatchBranch::Listed);
        }
        let (Some(parametrizer), Some(concrete)) = (self.parametrizer.as_ref(), key.as_ref())
        else {
            return ControlFlow::Continue(BatchBranch::Listed);
        };
        if self
            .runtime
            .branch_partition_view_for_unit(&self.domain, parametrizer, self.unit)
            .is_ok_and(|view| view.entry(concrete).is_some())
        {
            return ControlFlow::Continue(BatchBranch::Listed);
        }
        let followed = self
            .runtime
            .follow_branch(&self.domain, parametrizer, concrete)
            .await;
        ControlFlow::Continue(match followed {
            FollowedBranch::Held(_) => BatchBranch::Listed,
            FollowedBranch::Removed => BatchBranch::Removed,
            FollowedBranch::Unknown => {
                // The unit is about to keep the record of a branch that this node's tables may
                // lack. They are marked before the record is stored, and nobody here lists branches
                // by them until their owners answered. So whoever can find the record waits for its
                // branch.
                let transition = self.moves.as_ref().map(|moves| moves.transition());
                self.runtime.followed_partition_tables(
                    &self.domain,
                    parametrizer,
                    self.unit,
                    transition,
                );
                BatchBranch::Unlisted
            }
        })
    }

    /// Notes that no list on this node named the branch of `key` as the unit took its row. The
    /// lists decide about the row once their owners have confirmed them from now on.
    fn await_listing(&mut self, key: &Option<BranchKey>) {
        self.state.note_unlisted(key, self.lists.await_next());
    }

    /// Gives the row this unit holds for `key` the origin that `key` carries, and answers whether
    /// the unit holds one.
    fn take_origin(&mut self, key: &Option<BranchKey>) -> ControlFlow<(), bool> {
        let stored = self
            .state
            .read()
            .published_record(key)
            .map(|published| published.branch().clone());
        let Some(stored) = stored else {
            return ControlFlow::Continue(false);
        };
        if (key
            .as_ref()
            .is_some_and(|key| key.external_partition().is_some())
            || self.moves.is_some())
            && BranchKey::replaces_origin(&stored, key)
            && let Err(error) = self.state.rebind_key(key)
        {
            self.runtime.events().report_error(format!("{error:#}"));
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(true)
    }

    /// Applies one batch to the unit's rows, keeping each branch's latest record by timestamp.
    async fn apply(&mut self, batch: RelayRecordBatch) -> ControlFlow<()> {
        let branch_key = batch.key.clone();
        let unlisted = match self.admit_key(&branch_key).await? {
            BatchBranch::Listed => false,
            BatchBranch::Unlisted => true,
            BatchBranch::Removed => return ControlFlow::Continue(()),
        };
        let messages = match batch.try_into_messages() {
            Ok(messages) => messages,
            Err(error_and_batch) => {
                let error = error_and_batch.error;
                warn!(
                    domain = self.domain.as_str(),
                    relay = self.relay.as_str(),
                    scope = %BranchScope::from(&branch_key),
                    error = %format_args!("{error:#}"),
                    "failed to decode scheduled materialized relay batch"
                );
                return ControlFlow::Continue(());
            }
        };
        let records = messages.into_iter().map(|message| message.record);
        if let Err(error) = self
            .runtime
            .apply_materialized_stream_records(&mut self.state, &branch_key, records)
            .await
        {
            warn!(
                domain = self.domain.as_str(),
                relay = self.relay.as_str(),
                error = %format_args!("{error:#}"),
                "materialized relay assignment changed while applying a batch"
            );
            return ControlFlow::Break(());
        }
        if unlisted {
            self.await_listing(&branch_key);
        }
        ControlFlow::Continue(())
    }

    /// Handles a question or step in a row move, or a statement's change to the unit's records.
    async fn command(&mut self, command: RelayStateCommand) -> ControlFlow<()> {
        match command {
            RelayStateCommand::PartitionKey(request) => {
                match self.moves.as_mut() {
                    Some(moves) => {
                        moves
                            .answer_holder(&self.runtime, &mut self.state, request)
                            .await;
                    }
                    None => {
                        let subject = RemoteOperationSubject::entity(
                            &self.domain,
                            ModelKind::Relay,
                            ModelName::from(&self.relay),
                        );
                        request.reject(RemoteOperationFailure::not_ready(subject));
                    }
                }
                ControlFlow::Continue(())
            }
            RelayStateCommand::ForgetReplicated {
                epoch,
                revision,
                held,
                response,
            } => {
                let confirmed = match self.moves.as_mut() {
                    Some(moves) if moves.epoch() == epoch && self.runtime.is_still_held(&held) => {
                        moves.confirm_forgotten(revision);
                        true
                    }
                    Some(_) | None => false,
                };
                response
                    .send(confirmed)
                    .means_peer_left("the claimant stopped waiting for its holder's replicas");
                ControlFlow::Continue(())
            }
            RelayStateCommand::PartitionClaim(progress) => self.claim_progressed(progress).await,
            RelayStateCommand::PartitionDemand(demanded) => {
                if let Some(moves) = self.moves.as_mut() {
                    moves
                        .take_demand(&self.runtime, &self.state, demanded)
                        .await;
                }
                ControlFlow::Continue(())
            }
            RelayStateCommand::PartitionOfHeldRow(question) => {
                if let Some(moves) = self.moves.as_ref() {
                    moves.answer_held_row(&self.runtime, self.state.read(), question);
                }
                ControlFlow::Continue(())
            }
            RelayStateCommand::PartitionOffer(offered) => self.take_offer(offered).await,
            RelayStateCommand::TransitionRetired => self.retire().await,
            RelayStateCommand::ChangeRecords(change) => self.change_records(change).await,
        }
    }

    /// Applies one claim's progress. A claimed row is installed as work of the unit's own, so a move
    /// that captures the unit's rows either finds it among them or leaves it with its holder, which
    /// forgets it only once it was installed.
    async fn claim_progressed(&mut self, progress: RowClaimProgress) -> ControlFlow<()> {
        let Some(moves) = self.moves.as_mut() else {
            return ControlFlow::Continue(());
        };
        // This unit cannot tell any more where the record that a statement looks for is. The
        // statement sees its lookup dropped and waits for the unit's end.
        if progress.is_given_up() {
            self.sought = None;
        }
        // The offer's work guard was admitted before any freeze. The freeze waits for that
        // guard, so the offer must finish without waiting for the freeze to end.
        if moves.progress_for_offer(&progress) {
            let settled =
                match moves.settle_offer_progress(&self.runtime, &mut self.state, progress) {
                    Ok(settled) => settled,
                    Err(error) => {
                        warn!(
                            domain = self.domain.as_str(),
                            relay = self.relay.as_str(),
                            error = %format_args!("{error:#}"),
                            "materialized relay assignment changed while confirming an offered row"
                        );
                        return ControlFlow::Break(());
                    }
                };
            return self.settle(settled).await;
        }
        let install = if progress.installs_claimed_row() {
            let Some(work) = self.freeze.begin_own_work(&self.counters) else {
                moves.install_once_thawed(self.freeze.clone(), progress);
                return ControlFlow::Continue(());
            };
            Some(work)
        } else {
            None
        };
        let settled = moves.progress(&self.runtime, &self.state, progress);
        let flow = self.settle(settled).await;
        drop(install);
        flow
    }

    /// Does what a statement that changes the relay's records asks of this unit, between two of its
    /// batches.
    async fn change_records(&mut self, change: RecordsChange) -> ControlFlow<()> {
        match change {
            // The task's next turn goes on with it.
            RecordsChange::Find(lookup) => self.sought = Some(lookup),
            RecordsChange::Apply {
                work,
                records,
                ticket,
            } => {
                let Some(begun) = ticket.begin() else {
                    return ControlFlow::Continue(());
                };
                let ends = match self
                    .runtime
                    .change_materialized_records(&mut self.state, self.moves.as_ref(), records)
                    .await
                {
                    Ok(ends) => ends,
                    Err(error) => {
                        warn!(
                            domain = self.domain.as_str(),
                            relay = self.relay.as_str(),
                            error = %format_args!("{error:#}"),
                            "materialized relay assignment changed while a statement changed \
                             records"
                        );
                        return ControlFlow::Break(());
                    }
                };
                if let Some(moves) = self.moves.as_mut() {
                    moves.retain_held(self.state.read());
                }
                begun.finish(ends);
                drop(work);
            }
        }
        ControlFlow::Continue(())
    }

    /// Has the owners of the lists that decide about the unit's rows confirm them, if the unit holds
    /// the row of a branch.
    fn ask_owners(&self) -> ListConfirmation {
        match &self.parametrizer {
            Some(parametrizer) if self.state.read().holds_branches() => {
                let transition = self.moves.as_ref().map(|moves| moves.transition());
                ListConfirmation::ask(
                    &self.runtime,
                    &self.domain,
                    parametrizer,
                    self.unit,
                    transition,
                )
            }
            Some(_) | None => ListConfirmation::without_restored_branches(),
        }
    }

    /// Has the lists confirmed once more for the rows whose branch none of them named, once the
    /// owners have answered the unit's last question.
    fn confirm_lists_for_unlisted_rows(&mut self) {
        if self.lists.next_is_due() {
            let confirmation = self.ask_owners();
            self.lists.go_on_with(confirmation);
        }
    }

    /// Counts an offered row as work before reading the holds that prevent starting it.
    async fn take_offer(&mut self, offered: OfferedKey) -> ControlFlow<()> {
        let Some(moves) = self.moves.as_mut() else {
            return ControlFlow::Continue(());
        };
        let Some(work) = self.freeze.begin_own_work(&self.counters) else {
            return ControlFlow::Continue(());
        };
        let Ok(clock) = self.runtime.bind_passive_domain_clock(&self.domain) else {
            return ControlFlow::Continue(());
        };
        let unit = NodeUnitRef::new(NodeRef::new(ModelKind::Relay, &self.relay), self.unit);
        if clock.holds_intake()
            || clock.is_stopping()
            || self.runtime.gates_unit(&self.domain, &unit)
        {
            return ControlFlow::Continue(());
        }
        let Ok(Some(incarnation)) = self.runtime.transition_branch_incarnation(
            &self.domain,
            moves.transition(),
            &offered.key,
        ) else {
            return ControlFlow::Continue(());
        };
        if let Err(error) = moves
            .take_offer(&self.runtime, &mut self.state, offered, incarnation, work)
            .await
        {
            warn!(
                domain = self.domain.as_str(),
                relay = self.relay.as_str(),
                error = %format_args!("{error:#}"),
                "materialized relay assignment changed while confirming an offered row"
            );
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Ends the unit's part in its parametrizer's partition transition, which retired. The leader
    /// retires a transition once no unit holds or claims a row outside its partition, so a claim
    /// still in flight finds no row: the batches it parked apply here, in arrival order. A
    /// claimant still in the transition elsewhere is told this unit is not ready until it retires
    /// too.
    ///
    /// From here on the unit goes by the list of its own partition alone. It may have claimed a row
    /// whose branch the partition took over while this node was out of its owner's reach, and that
    /// list lacks the branch until the owner has confirmed it.
    ///
    /// The unit compares its rows with that list once more in any case. While another partition's
    /// owner had yet to answer, it deleted no row, and nothing announces again which branches ended
    /// meanwhile.
    async fn retire(&mut self) -> ControlFlow<()> {
        let Some(mut retired) = self.moves.take() else {
            return ControlFlow::Continue(());
        };
        for parked in retired.drain_parked() {
            nervix_primitives::task::consume_budget().await;
            let ParkedRowBatch { batch, work } = parked;
            self.apply(batch).await?;
            drop(work);
        }
        let confirmation = self.ask_owners().or_answered_at_once();
        self.lists.open_with(confirmation);
        ControlFlow::Continue(())
    }

    /// Whether a list on this node names the branch of `key` in a partition of the change that the
    /// unit takes part in.
    fn lists_name_moving(&self, key: &BranchKey) -> bool {
        let Some(moves) = &self.moves else {
            return false;
        };
        let transition = moves.transition();
        self.runtime.branch_partition_views_hold_key(
            &self.domain,
            &transition.parametrizer,
            transition,
            key,
        ) == Some(true)
    }

    /// Installs a claimed row before anything else of its key, then applies the batches its claim
    /// released, in arrival order. Older rows of the key that other units have go only after that.
    async fn settle(&mut self, settled: SettledRows) -> ControlFlow<()> {
        let SettledRows {
            claimed,
            forgotten,
            batches,
            newest,
        } = settled;
        if let Some(page) = forgotten {
            for key in page.keys() {
                nervix_primitives::task::consume_budget().await;
                self.state.note_forgotten(&key, page.holder);
            }
        }
        if let Some(claimed) = claimed {
            let branch = Some(claimed.key.clone());
            // The unit can hold a row of the key from before another unit took the key over.
            self.take_origin(&branch)?;
            if let Err(error) = self.state.install_claimed_row(&branch, claimed.row.clone()) {
                warn!(
                    domain = self.domain.as_str(),
                    relay = self.relay.as_str(),
                    error = %format_args!("{error:#}"),
                    "materialized relay assignment changed while installing a claimed row"
                );
                return ControlFlow::Break(());
            }
            // Noted before the holder can be asked to forget its copy, and also for a branch
            // whose record here is newer than the claimed one: its holder keeps a copy just the
            // same.
            self.state.note_move(
                &branch,
                RecordMove::Claimed {
                    origin: claimed.origin(),
                    forgotten: false,
                },
            );
            if !self.lists_name_moving(&claimed.key) {
                self.await_listing(&branch);
            }
            let revision = self.state.read().current_lsm();
            if let Some(moves) = self.moves.as_mut() {
                moves
                    .installed(&self.runtime, &self.state, claimed, revision)
                    .await;
            }
        }
        for parked in batches {
            nervix_primitives::task::consume_budget().await;
            self.apply(parked.batch).await?;
        }
        if let Some(newest) = newest {
            self.supersede(newest).await;
        }
        ControlFlow::Continue(())
    }

    /// Has the other units forget their older rows of the key in `newest`, whose newest row this
    /// unit holds.
    ///
    /// Where the unit has lost that row since, nothing tells the others so. Their rows go with the
    /// key's branch, and until then the next batch of the key finds them.
    async fn supersede(&mut self, newest: NewestRow) {
        let branch = Some(newest.key.clone());
        if !self.state.read().holds_row(&branch) {
            return;
        }
        let Some(last) = newest.copies.clone().into_forget_order(self.unit).pop() else {
            return;
        };
        self.state.note_move(&branch, RecordMove::Newest { last });
        let revision = self.state.read().current_lsm();
        if let Some(moves) = self.moves.as_mut() {
            moves
                .supersede(&self.runtime, &self.state, newest, revision)
                .await;
        }
    }

    /// Refuses every batch that still waits for its key's claim when the unit ends. No successor
    /// takes it over, and the key's row stays in its holder.
    fn end(&mut self) {
        let Some(moves) = self.moves.as_mut() else {
            return;
        };
        for parked in moves.drain_parked() {
            parked.refuse("the materialized relay unit stopped before its key's claim settled");
        }
    }
}

impl Drop for RelayStateRun {
    /// A unit refuses its parked batches however its task ends: at the end of its loop, or at once,
    /// wherever it is, as an enforced stop ends it.
    fn drop(&mut self) {
        self.end();
    }
}

/// What woke a materialized relay unit's state task.
enum StateTaskWake<T> {
    /// The unit's ownership freeze ended, or the unit went on with moves that waited for this node:
    /// the task looks again at what it waits for.
    LookAgain,
    /// The parametrizer partition may have ended a branch: it published a removal, a drain or a
    /// release, replaced its table here, or its owner confirmed the table this node knows.
    PartitionChanged,
    /// The unit's relay interaction delivered its next event.
    Interaction(T),
}

impl Runtime {
    pub(in crate::runtime) fn spawn_relay_state_task(
        &self,
        domain: &DomainName,
        spec: RelayStateTaskSpec,
    ) -> RelayStateTask {
        let RelayStateTaskSpec {
            relay,
            unit,
            partitioning,
            state,
            parametrizer,
            receiver,
            transition,
            parked_capacity,
        } = spec;
        let runtime = self.clone();
        let domain = domain.clone();
        // The task subscribes before it reads the table for any batch, so no removal published
        // after that read goes unseen.
        let mut partition_changes = parametrizer
            .as_ref()
            .and_then(|parametrizer| self.branch_partition_changes(&domain, parametrizer, unit));
        let followed_parametrizer = parametrizer.clone();
        // The unit compares the rows it starts with once with a table that is still its owner's,
        // since this node can have missed the end of a branch as well as a beginning. It asks
        // before its task runs, so whoever finds the unit here and lists its branches finds the
        // question too.
        let mut lists = ListConfirmations::of_empty_unit();
        lists.open_with(match &parametrizer {
            Some(parametrizer) if state.read().holds_branches() => {
                ListConfirmation::ask(self, &domain, parametrizer, unit, transition.as_ref())
            }
            Some(_) | None => ListConfirmation::without_restored_branches(),
        });
        // While its parametrizer's keys move between units, another unit's partition removes the
        // branch of a row this unit holds for it without waking this unit, so the unit looks again
        // on the branch expiry scan's cadence.
        let holdings_recheck_interval = self.inner.branch_expiration_scan_interval;
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (commands, command_rx) = mpsc::channel(RELAY_INTERACTION_COMMAND_CAPACITY);
        // While its parametrizer's keys move between units, the unit's claim tasks report through
        // its own command channel. It stops on shutdown, never on its commands closing.
        let claim_reports = if transition.is_some() {
            Some(commands.clone())
        } else {
            None
        };
        let quiesce_counters = self.unit_quiesce_counters(
            &domain,
            NodeUnitRef::new(NodeRef::new(ModelKind::Relay, &relay), unit),
        );
        let force_flush = self.force_flush_participant(&domain, quiesce_counters.clone());
        let change_turn = ChangeTurn::of_new_task();
        let running = change_turn.held_by_task();
        let task = nervix_primitives::task::spawn(async move {
            let _running = running;
            let interaction_input = RelayInteractionInput::immediate(relay.clone(), receiver);
            let mut interaction = RelayInteraction::with_commands(
                vec![interaction_input],
                shutdown_rx,
                Some(force_flush),
                Some(quiesce_counters.clone()),
                command_rx,
            )
            .verified(
                "the registry validated this input, and a non-empty input list builds an \
                 interaction",
            );
            let relay_model_name = ModelName::from(&relay);
            let ownership_entity =
                DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay_model_name.clone());
            let freeze_watch = OwnershipHandoffFreezeWatch::for_unit(
                &runtime,
                DomainNodeUnitRef::new(ownership_entity, unit),
            );
            let moves = match (transition, claim_reports) {
                (Some(transition), Some(reports)) => {
                    let moving = MovingRelayUnit {
                        domain: domain.clone(),
                        entity: NodeRef::new(ModelKind::Relay, relay_model_name),
                        schema: state.read().schema().clone(),
                        transition,
                        saves: runtime.relay_saves(state.read()),
                    };
                    Some(state.read().with_held_standings(|held| {
                        MaterializedPartitionMoves::begin(
                            &runtime,
                            moving,
                            held,
                            reports,
                            parked_capacity,
                        )
                    }))
                }
                _ => None,
            };
            let mut run = RelayStateRun {
                runtime: runtime.clone(),
                domain: domain.clone(),
                relay: relay.clone(),
                unit,
                partitioning,
                state,
                parametrizer,
                moves,
                lists,
                freeze: freeze_watch.clone(),
                counters: quiesce_counters,
                sought: None,
            };
            let mut next_holdings_recheck = Instant::now() + holdings_recheck_interval;
            'state_task: loop {
                nervix_primitives::task::consume_budget().await;
                run.find_records();
                run.confirm_lists_for_unlisted_rows();
                let freeze = freeze_watch.observe();
                let frozen = freeze.is_frozen();
                if let Some(moves) = run.moves.as_mut() {
                    moves.observe_freeze(frozen);
                }
                let rechecks_holdings = run.moves.is_some() && run.parametrizer.is_some();
                if !frozen && rechecks_holdings && Instant::now() >= next_holdings_recheck {
                    if run.follow_partition().is_break() {
                        break 'state_task;
                    }
                    if let Some(moves) = &run.moves {
                        moves.offer_after_scan();
                    }
                    next_holdings_recheck = Instant::now() + holdings_recheck_interval;
                    continue;
                }
                // A frozen unit rechecks nothing. Its freeze's change wakes it to look again.
                let sleep = (!frozen && rechecks_holdings).then(|| {
                    next_holdings_recheck
                        .checked_duration_since(Instant::now())
                        .unwrap_or(Duration::ZERO)
                });
                let mut wake = RuntimeWake::never();
                if let Some(sleep) = sleep {
                    match nervix_primitives::declare_timer!(
                        deadline,
                        "Wakes the unit for its branch expiry scan while its parametrizer's keys \
                         move between units",
                        RuntimeWake::after(sleep)
                    ) {
                        Ok(scheduled) => wake = scheduled,
                        Err(error) => {
                            warn!(
                                domain = domain.as_str(),
                                relay = relay.as_str(),
                                error = %format_args!("{error:#}"),
                                "materialized relay state task could not schedule its next scan"
                            );
                            break 'state_task;
                        }
                    }
                }
                // A unit whose parked batches fill their bound takes no more until a claim
                // releases some; its relay holds the rest back.
                let parked_full = match run.moves.as_ref() {
                    Some(moves) => moves.is_full(),
                    None => false,
                };
                // A frozen unit deletes nothing while its ownership hands off: a removal the partition
                // publishes meanwhile stays unseen until the freeze ends, and is followed then.
                let next = nervix_primitives::select! {
                    biased;
                    () = freeze.changed(), if frozen => StateTaskWake::LookAgain,
                    () = RelayStateRun::can_go_on(&mut run.moves) => {
                        run.go_on_with_moves().await;
                        StateTaskWake::LookAgain
                    }
                    () = until_branch_partition_change(
                        &runtime,
                        &domain,
                        followed_parametrizer.as_ref(),
                        unit,
                        &mut partition_changes,
                    ), if !frozen => StateTaskWake::PartitionChanged,
                    () = run.lists.progressed(), if !frozen && !run.lists.is_settled() => {
                        StateTaskWake::PartitionChanged
                    }
                    next = interaction.next_with_input(wake, !parked_full) => {
                        StateTaskWake::Interaction(next)
                    }
                };
                let next = match next {
                    StateTaskWake::LookAgain => continue 'state_task,
                    StateTaskWake::PartitionChanged => {
                        if run.follow_partition().is_break() {
                            break 'state_task;
                        }
                        continue 'state_task;
                    }
                    StateTaskWake::Interaction(next) => next,
                };
                let work = match next {
                    Ok(work) => work,
                    Err(failure) => {
                        let reason = format!("{:#}", failure.error);
                        warn!(
                            domain = domain.as_str(),
                            relay = relay.as_str(),
                            error = %reason,
                            "materialized relay interaction failed"
                        );
                        failure.acks.no_ack(format!(
                            "state task for relay '{}' failed: {reason}",
                            relay.as_str()
                        ));
                        continue;
                    }
                };
                let (event, work) = work.into_parts();
                if run.handle(event, work).await.is_break() {
                    break 'state_task;
                }
            }
            #[cfg(feature = "testing")]
            runtime
                .inner
                .fault_injection
                .delay_relay_state_end_if_armed(&domain, &relay)
                .await;
            // Dropping the run refuses what it parked, as an enforced stop's abort does too.
            drop(run);
        });
        RelayStateTask {
            unit,
            shutdown,
            task,
            commands,
            change_turn,
        }
    }
}

#[cfg(test)]
#[path = "relay_state_task_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "relay_state_task_stop_tests.rs"]
mod stop_tests;
