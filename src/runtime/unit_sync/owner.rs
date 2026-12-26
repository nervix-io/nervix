//! The owner's side of a sync: saving everything one unit holds, and for how long what was saved
//! stands for the unit.
//!
//! Layer: data plane.
//!
//! - **Owns.** Finding who saves each state of a unit this server runs, asking all of them at once,
//!   forcing what they saved to disk, and naming what a copy of the unit has to reach.
//! - **Depends on.** The states a unit declares it keeps, the writers of its placement and of its
//!   branches, its branch list, the planned moves that freeze it and the state store.
//! - **Must not know.** The replicas' answers, how the question reached this server, or the
//!   statement behind it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a sync has each of a unit's writers save once; no record path reaches it"
    )
)]

use std::collections::BTreeSet;

use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use meticulous::OptionExt as _;
use nervix_checkpoint_replication::SaveAnswer;
use nervix_interconnect::domain_sync::{StateMark, UnitCopyMarks};
use nervix_models::{
    ClusterNodeName, DomainName, IngestorName, ModelKind, NodeUnitRef, OwnershipStateComponent,
    PartitionOwnership, SyncWait,
};
use nervix_primitives::sync::{StdArc, mpsc, oneshot};
use thiserror::Error;
use tracing::debug;

use super::{AskedUnitSave, UnitSaves, UnitSignals};
use crate::runtime::{
    DomainNodeUnitRef, OwnershipHandoffFreezeWatch, Runtime, RuntimeStateKind, RuntimeStateStore,
    entity_gate::OwnershipHandoffFreeze, processor_branch_task::ProcessorNodeCommand,
    state_assignment::ScheduledStateAssignment,
};

/// Why a server could not save a unit it runs.
#[derive(Debug, Error)]
pub(crate) enum UnitSaveError {
    #[error("this server stores no runtime state, so it can save none")]
    NoStore,
    #[error(
        "failed to save the {} state of {} '{}' unit {:?}",
        .state.as_ref(), .unit.node.kind.as_str(), .unit.node.identifier, .unit.unit
    )]
    Save {
        unit: NodeUnitRef,
        state: OwnershipStateComponent,
    },
    #[error(
        "failed to read what this server stored of {} '{}' unit {:?}",
        .unit.node.kind.as_str(), .unit.node.identifier, .unit.unit
    )]
    Read { unit: NodeUnitRef },
    #[error(
        "failed to force what was saved of {} '{}' unit {:?} to disk",
        .unit.node.kind.as_str(), .unit.node.identifier, .unit.unit
    )]
    Flush { unit: NodeUnitRef },
}

/// The unit a sync has its owner save.
#[derive(Debug, Clone, Copy)]
pub(crate) struct UnitSave<'a> {
    /// The name under which the cluster knows this server.
    pub(crate) server: &'a ClusterNodeName,
    pub(crate) domain: &'a DomainName,
    pub(crate) unit: &'a NodeUnitRef,
    /// How the server owns the unit.
    pub(crate) ownership: PartitionOwnership,
    /// Whether what was saved is also forced to disk, so that a power failure leaves it.
    pub(crate) durable: bool,
}

/// What a unit's owner saved for a sync.
#[derive(Debug, Clone)]
pub(crate) struct SavedUnit {
    server: ClusterNodeName,
    domain: DomainName,
    unit: NodeUnitRef,
    standing: UnitStanding,
    marks: UnitCopyMarks,
}

impl SavedUnit {
    /// What a copy of the unit has to hold at least.
    pub(crate) fn marks(&self) -> &UnitCopyMarks {
        &self.marks
    }
}

/// What the state a unit holds belongs to. What was saved stands for the unit as long as this
/// stays the same, however often the unit's tasks are replaced or its replicas change, because
/// whatever the unit does afterwards starts from what was saved.
#[derive(Debug, Clone)]
struct UnitStanding {
    /// How this server owns the unit.
    ownership: PartitionOwnership,
    /// The identity the unit's state is stored under, such as the schema it is laid out by, as this
    /// server installed it.
    assignment: StdArc<ScheduledStateAssignment>,
    /// The states the unit keeps that have a saved form.
    states: BTreeSet<OwnershipStateComponent>,
    /// How many planned moves had begun to freeze the unit. Such a move has the unit's branches
    /// publish what its next owner takes over, which is not all they hold, and what they publish is
    /// what this server stores next. So what was saved before a move no longer says what is stored,
    /// also when the move is given up and the unit stays.
    moves_begun: u64,
}

impl UnitStanding {
    /// Whether what a unit held under this standing is what it goes on from under `current`, which
    /// was found for the same ownership.
    fn continues_as(&self, current: &Self) -> bool {
        self.states == current.states
            && self.moves_begun == current.moves_begun
            && self.assignment.identity == current.assignment.identity
    }
}

/// A unit this server runs, as the revision it installed says at one moment.
struct RunningUnit {
    standing: UnitStanding,
    /// The servers that keep a copy of what the unit saves.
    replicas: BTreeSet<ClusterNodeName>,
}

/// Everything whose change can start or end this server's run of a unit, or what was saved of it.
/// It is all registered before any of it is read, so no change is missed.
struct OwnerSignals<'moves> {
    installed: UnitSignals,
    /// Whether a planned move freezes the unit now.
    freeze: OwnershipHandoffFreeze<'moves>,
}

impl<'moves> OwnerSignals<'moves> {
    fn subscribe(
        runtime: &Runtime,
        domain: &DomainName,
        moves: &'moves OwnershipHandoffFreezeWatch,
    ) -> Self {
        Self {
            installed: UnitSignals::subscribe(runtime, domain),
            freeze: moves.observe(),
        }
    }

    /// Wait until any of it changed since it was registered.
    async fn changed(self) {
        let Self {
            mut installed,
            freeze,
        } = self;
        nervix_primitives::select! {
            biased;
            () = installed.changed() => {}
            () = freeze.changed() => {}
        }
    }
}

/// Whoever saves what a unit holds.
struct UnitWriters {
    /// The writers of each state the unit keeps once, which run for as long as the unit does.
    states: Vec<StateWriters>,
    /// Who saves the list of the unit's branches, when no writer of its own does.
    list: Option<ListKeeper>,
}

/// The writers of one state a unit keeps once. There is one, but for the branch list of an entry
/// point: each route saves the list it keeps, and a route with a parametrizer keeps none, because
/// its parametrizer's partition does.
struct StateWriters {
    state: OwnershipStateComponent,
    saves: Vec<UnitSaves>,
}

/// Who saves the list of a unit's branches without a writer that a sync could ask.
enum ListKeeper {
    /// The loop of a processor's unit, which saves the list and asks the writer of the state of every
    /// branch it runs.
    Processor(mpsc::Sender<ProcessorNodeCommand>),
    /// Nobody. The plan of an ingestor's unit suspends it, so it runs no route, and the list stays
    /// as its readers left it.
    SuspendedIngestor,
}

/// How one attempt to save a unit ended.
enum SaveEnding {
    Saved(SavedUnit),
    /// A writer was replaced before it answered. Its successor holds what it did not save.
    WriterReplaced,
    /// Some of what saves the unit does not run here yet, or no longer does. This server announces
    /// when that changes.
    NotRunning,
}

/// The states of a unit that are not saved yet.
struct UnsavedStates {
    states: BTreeSet<OwnershipStateComponent>,
    /// Those whose writers wait for a worker or for room in memory.
    without_capacity: BTreeSet<OwnershipStateComponent>,
}

impl UnsavedStates {
    /// Tell `waiting` what the save of the unit waits for, unless every state is saved.
    fn report(&self, waiting: &mut impl FnMut(SyncWait)) {
        if !self.without_capacity.is_empty() {
            waiting(SyncWait::Capacity {
                states: self.without_capacity.clone(),
            });
        } else if !self.states.is_empty() {
            waiting(SyncWait::Save {
                states: self.states.clone(),
            });
        }
    }

    fn saved(&mut self, state: OwnershipStateComponent) {
        self.states.remove(&state);
        self.without_capacity.remove(&state);
    }
}

/// The save of one state of a unit, asked of every writer that keeps a part of it.
struct StateSave {
    state: OwnershipStateComponent,
    asked: Vec<AskedUnitSave>,
    /// How many of them have answered, in their order.
    answered: usize,
    /// Whether the one that answers next was seen to wait for capacity.
    waits_for_capacity: bool,
}

/// What became of the save of one state.
enum StateSaveStep {
    /// The save began to wait for capacity, or no longer does, and goes on.
    CapacityChanged(StateSave),
    Ended {
        state: OwnershipStateComponent,
        answer: SaveAnswer,
    },
}

impl StateSave {
    fn new(state: OwnershipStateComponent, asked: Vec<AskedUnitSave>) -> Self {
        Self {
            state,
            asked,
            answered: 0,
            waits_for_capacity: false,
        }
    }

    /// Wait until the save has ended, or until it began or stopped to wait for capacity.
    async fn advance(mut self) -> StateSaveStep {
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(asked) = self.asked.get(self.answered) else {
                return StateSaveStep::Ended {
                    state: self.state,
                    answer: SaveAnswer::Saved,
                };
            };
            let answer = nervix_primitives::select! {
                biased;
                answer = asked.answer() => answer,
                () = asked.capacity_wait_other_than(self.waits_for_capacity) => {
                    self.waits_for_capacity = !self.waits_for_capacity;
                    return StateSaveStep::CapacityChanged(self);
                }
            };
            if answer != SaveAnswer::Saved {
                return StateSaveStep::Ended {
                    state: self.state,
                    answer,
                };
            }
            self.answered = self
                .answered
                .checked_add(1)
                .assured("it counts the entries of a list in memory");
        }
    }
}

impl Runtime {
    /// Save everything `asked.unit` holds, at once and beside its own schedule, and answer with what
    /// a copy of the unit has to reach.
    ///
    /// Everything that changed the unit before this call is in what it saves. It waits until this
    /// server owns the unit as the sync says and no planned move freezes it, starts over when the
    /// unit's tasks are replaced or a move freezes it meanwhile, and tells `waiting` what it waits
    /// for. Dropping the future withdraws the saves nobody else asked for.
    pub(crate) async fn save_unit(
        &self,
        asked: UnitSave<'_>,
        mut waiting: impl FnMut(SyncWait),
    ) -> error_stack::Result<SavedUnit, UnitSaveError> {
        let Some(store) = &self.inner.state_store else {
            return Err(Report::new(UnitSaveError::NoStore));
        };
        let UnitSave {
            server,
            domain,
            unit,
            ownership,
            ..
        } = asked;
        let moves = self.planned_moves_of(domain, unit);
        loop {
            nervix_primitives::task::consume_budget().await;
            let signals = OwnerSignals::subscribe(self, domain, &moves);
            let running = self.running_unit(server, domain, unit, ownership, &signals.freeze);
            let ending = match running {
                Some(running) => {
                    self.save_running_unit(store, asked, running.standing, &mut waiting)
                        .await?
                }
                None => SaveEnding::NotRunning,
            };
            match ending {
                SaveEnding::Saved(saved) => {
                    // A move that froze the unit meanwhile may have had this save store what the
                    // branches hand over instead of what they hold.
                    if moves.observe().begun() == saved.standing.moves_begun {
                        return Ok(saved);
                    }
                }
                SaveEnding::WriterReplaced => {}
                SaveEnding::NotRunning => {
                    waiting(SyncWait::Owner);
                    signals.changed().await;
                }
            }
        }
    }

    /// Wait until the servers that keep a copy of `saved` are others than `known`, and answer with
    /// them. It answers with nothing once what was saved no longer stands for the unit, because this
    /// server gave the unit up, the unit starts from something else, or a planned move began to hand
    /// it over, so it has to be saved again.
    pub(crate) async fn replicas_of_saved(
        &self,
        saved: &SavedUnit,
        known: Option<&BTreeSet<ClusterNodeName>>,
    ) -> Option<BTreeSet<ClusterNodeName>> {
        let SavedUnit {
            server,
            domain,
            unit,
            standing,
            marks,
        } = saved;
        let moves = self.planned_moves_of(domain, unit);
        loop {
            nervix_primitives::task::consume_budget().await;
            let signals = OwnerSignals::subscribe(self, domain, &moves);
            let ownership = standing.ownership;
            let running = self.running_unit(server, domain, unit, ownership, &signals.freeze)?;
            if !standing.continues_as(&running.standing) {
                return None;
            }
            // Replicas count the branches by the owner's catalog, and a unit that keeps another
            // catalog numbers them anew.
            if let Some(marked) = marks.branches
                && self.branch_catalog(domain, unit)?.epoch != marked.epoch
            {
                return None;
            }
            if known != Some(&running.replicas) {
                return Some(running.replicas);
            }
            signals.changed().await;
        }
    }

    /// The planned moves that freeze `unit` on this server while they hand it over.
    fn planned_moves_of(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
    ) -> OwnershipHandoffFreezeWatch {
        let unit = DomainNodeUnitRef::new(unit.node.in_domain(domain), unit.unit);
        OwnershipHandoffFreezeWatch::for_unit(self, unit)
    }

    /// The unit when this server, `server`, runs it and owns it as `ownership` says: both the state
    /// assignment it published and the execution it installed say so. During a change one of the two
    /// is ahead of the other, and the unit's tasks are those of neither. A unit that a planned move
    /// freezes, as `freeze` found it, runs nowhere until the move has ended: its branches hold what
    /// they hand over.
    fn running_unit(
        &self,
        server: &ClusterNodeName,
        domain: &DomainName,
        unit: &NodeUnitRef,
        ownership: PartitionOwnership,
        freeze: &OwnershipHandoffFreeze<'_>,
    ) -> Option<RunningUnit> {
        if freeze.is_frozen() {
            return None;
        }
        let assignment = self.installed_assignment(domain, unit)?;
        let on_every_server = match ownership {
            PartitionOwnership::OneServer { lineage } => {
                let scheduled = DomainNodeUnitRef::new(unit.node.in_domain(domain), unit.unit);
                if assignment.checkpoint_lineage != lineage
                    || !self.runs_in_history(&scheduled, lineage)
                {
                    return None;
                }
                false
            }
            PartitionOwnership::EveryServer => true,
        };
        let owners = assignment.checkpoint_owners.as_ref()?;
        if !owners.executors.contains(server) {
            return None;
        }
        let replicas = owners.replicas.clone();
        let execution = self.inner.executions.get(domain)?;
        if execution.passive_only {
            return None;
        }
        let node = execution.revision.nodes.get(&unit.node)?;
        if node.executes_on_every_cluster_node != on_every_server
            || !node.unit_executes_on(unit.unit, server)
        {
            return None;
        }
        let mut states = BTreeSet::new();
        for (state, _) in Self::replicated_states(node) {
            states.insert(state);
        }
        Some(RunningUnit {
            standing: UnitStanding {
                ownership,
                assignment,
                states,
                moves_begun: freeze.begun(),
            },
            replicas,
        })
    }

    /// Who saves each of `states`, which `asked.unit` keeps, or nothing when some of it does not run
    /// here yet or any more.
    fn unit_writers(
        &self,
        asked: UnitSave<'_>,
        states: &BTreeSet<OwnershipStateComponent>,
    ) -> Option<UnitWriters> {
        let UnitSave { domain, unit, .. } = asked;
        let mut writers = UnitWriters {
            states: Vec::with_capacity(states.len()),
            list: None,
        };
        // The partitions and the ingestors a server runs are registered beside its executions, and
        // no guard on one of the registries is held while another is read.
        let mut registered_list = false;
        {
            let execution = self.inner.executions.get(domain)?;
            for state in states {
                let kind = RuntimeStateKind::of_component(*state)
                    .assured("the unit's standing lists only states that have a saved form");
                if kind.is_branch_local() {
                    // The writers of the branches are asked through the unit's loop, which also
                    // saves the list that names them.
                    continue;
                }
                if kind != RuntimeStateKind::BranchLru {
                    let tasks = execution.placement_tasks.get(unit)?;
                    // A unit has one writer for each kind of state it keeps once, so there are a few.
                    let writer = tasks
                        .checkpoints
                        .iter()
                        .find(|writer| writer.state() == kind)?;
                    writers.states.push(StateWriters {
                        state: *state,
                        saves: vec![writer.saves().clone()],
                    });
                    continue;
                }
                if unit.node.kind.is_processor() {
                    let commands = execution.node_tasks.get(unit)?.commands.clone();
                    writers.list = Some(ListKeeper::Processor(commands));
                    continue;
                }
                if unit.node.kind == ModelKind::Reingestor {
                    let mut saves = Vec::new();
                    for route in execution
                        .parametrized_entrypoints
                        .get(&unit.node.identifier)?
                    {
                        if let Some(list) = &route.branch_runtime.list_saves {
                            saves.push(list.clone());
                        }
                    }
                    writers.states.push(StateWriters {
                        state: *state,
                        saves,
                    });
                    continue;
                }
                let plan = execution
                    .revision
                    .entrypoints
                    .ingestor(&IngestorName::from(&unit.node.identifier), unit.unit);
                if plan.is_some_and(|plan| plan.suspended) {
                    writers.list = Some(ListKeeper::SuspendedIngestor);
                } else {
                    registered_list = true;
                }
            }
        }
        if registered_list {
            writers.states.push(StateWriters {
                state: OwnershipStateComponent::BranchLifecycle,
                saves: self.registered_list_writers(domain, unit)?,
            });
        }
        Some(writers)
    }

    /// The writers of the branch list of a parametrizer's partition or of an ingestor's unit, or
    /// nothing while the partition or the unit does not run here. An ingestor's unit starts after its
    /// plan was installed and ends before its successor's is, so an absent one is on its way.
    fn registered_list_writers(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
    ) -> Option<Vec<UnitSaves>> {
        let key = DomainNodeUnitRef::new(unit.node.in_domain(domain), unit.unit);
        if unit.node.kind == ModelKind::Parametrizer {
            let partition = self.inner.parametrizer_partitions.get(&key)?;
            return Some(vec![partition.saves.clone()]);
        }
        let ingestor = self.inner.ingestors.get(&key)?;
        let mut saves = Vec::new();
        for route in &ingestor.parametrized {
            if let Some(list) = &route.branch_runtime.list_saves {
                saves.push(list.clone());
            }
        }
        Some(saves)
    }

    /// Ask everything that saves a unit this server runs, and wait until all of it has.
    async fn save_running_unit(
        &self,
        store: &RuntimeStateStore,
        asked: UnitSave<'_>,
        standing: UnitStanding,
        waiting: &mut impl FnMut(SyncWait),
    ) -> error_stack::Result<SaveEnding, UnitSaveError> {
        let UnitSave {
            server,
            domain,
            unit,
            durable,
            ..
        } = asked;
        let failed_to_save = |state| UnitSaveError::Save {
            unit: unit.clone(),
            state,
        };
        let Some(writers) = self.unit_writers(asked, &standing.states) else {
            return Ok(SaveEnding::NotRunning);
        };
        let mut unsaved = UnsavedStates {
            states: standing.states.clone(),
            without_capacity: BTreeSet::new(),
        };
        unsaved.report(waiting);
        let mut saves = FuturesUnordered::new();
        for StateWriters { state, saves: asks } in writers.states {
            let mut asked = Vec::with_capacity(asks.len());
            for writer in asks {
                let save = writer.ask();
                if save.writers() == 0 {
                    return Ok(SaveEnding::NotRunning);
                }
                asked.push(save);
            }
            saves.push(StateSave::new(state, asked).advance());
        }
        match writers.list {
            None => {}
            Some(ListKeeper::Processor(commands)) => {
                let (response, answer) = oneshot::channel();
                let command = ProcessorNodeCommand::SaveBranches { response };
                if commands.send(command).await.is_err() {
                    return Ok(SaveEnding::NotRunning);
                }
                let Ok(answer) = answer.await else {
                    return Ok(SaveEnding::NotRunning);
                };
                let answer = answer.change_context_lazy(|| {
                    failed_to_save(OwnershipStateComponent::BranchLifecycle)
                });
                let branches = match answer {
                    Ok(branches) => branches,
                    Err(error) => return self.failed_save(asked, &standing, error),
                };
                unsaved.saved(OwnershipStateComponent::BranchLifecycle);
                for state in &standing.states {
                    let kind = RuntimeStateKind::of_component(*state);
                    if kind.is_some_and(RuntimeStateKind::is_branch_local) {
                        saves.push(StateSave::new(*state, vec![branches]).advance());
                        // A unit keeps at most one state for each of its branches.
                        break;
                    }
                }
                unsaved.report(waiting);
            }
            Some(ListKeeper::SuspendedIngestor) => {
                let Some(list) = self.run_unit_state(domain, unit, RuntimeStateKind::BranchLru)
                else {
                    return Ok(SaveEnding::NotRunning);
                };
                let saved = self
                    .save_suspended_branch_list(list)
                    .change_context_lazy(|| {
                        failed_to_save(OwnershipStateComponent::BranchLifecycle)
                    });
                if let Err(error) = saved {
                    return self.failed_save(asked, &standing, error);
                }
                unsaved.saved(OwnershipStateComponent::BranchLifecycle);
                unsaved.report(waiting);
            }
        }
        while let Some(step) = saves.next().await {
            nervix_primitives::task::consume_budget().await;
            match step {
                StateSaveStep::CapacityChanged(save) => {
                    if save.waits_for_capacity {
                        unsaved.without_capacity.insert(save.state);
                    } else {
                        unsaved.without_capacity.remove(&save.state);
                    }
                    saves.push(save.advance());
                }
                StateSaveStep::Ended { state, answer } => match answer {
                    SaveAnswer::Saved => unsaved.saved(state),
                    SaveAnswer::Interrupted => return Ok(SaveEnding::WriterReplaced),
                    SaveAnswer::Failed => {
                        let error = Report::new(failed_to_save(state));
                        return self.failed_save(asked, &standing, error);
                    }
                },
            }
            unsaved.report(waiting);
        }
        let Some(marks) = self.unit_copy_marks(store, asked, &standing.states)? else {
            return Ok(SaveEnding::NotRunning);
        };
        if durable && !standing.states.is_empty() {
            waiting(SyncWait::Save {
                states: standing.states.clone(),
            });
            store
                .synchronize()
                .await
                .change_context_lazy(|| UnitSaveError::Flush { unit: unit.clone() })?;
        }
        Ok(SaveEnding::Saved(SavedUnit {
            server: server.clone(),
            domain: domain.clone(),
            unit: unit.clone(),
            standing,
            marks,
        }))
    }

    /// How an attempt ends in which something that saves `asked.unit` failed with `error`: a failure
    /// of this server's storage, unless the server gave the unit up meanwhile, the unit now starts
    /// from something else, or a planned move began to hand it over. Whoever saves then belongs to a
    /// unit that is no longer asked about.
    fn failed_save(
        &self,
        asked: UnitSave<'_>,
        standing: &UnitStanding,
        error: Report<UnitSaveError>,
    ) -> error_stack::Result<SaveEnding, UnitSaveError> {
        let UnitSave {
            server,
            domain,
            unit,
            ownership,
            ..
        } = asked;
        let moves = self.planned_moves_of(domain, unit);
        let current = self.running_unit(server, domain, unit, ownership, &moves.observe());
        if let Some(current) = current
            && standing.continues_as(&current.standing)
        {
            return Err(error);
        }
        debug!(
            error = %format_args!("{error:#}"),
            domain = domain.as_str(),
            node_kind = unit.node.kind.as_str(),
            node = unit.node.identifier.as_str(),
            unit = ?unit.unit,
            "a save for a sync failed while its unit was replaced; the sync asks again"
        );
        Ok(SaveEnding::NotRunning)
    }

    /// Where each of `states` stands now that everything that saves `asked.unit` has, or nothing
    /// when this server withdrew the unit's identity meanwhile.
    fn unit_copy_marks(
        &self,
        store: &RuntimeStateStore,
        asked: UnitSave<'_>,
        states: &BTreeSet<OwnershipStateComponent>,
    ) -> error_stack::Result<Option<UnitCopyMarks>, UnitSaveError> {
        let UnitSave { domain, unit, .. } = asked;
        let mut marks = UnitCopyMarks {
            states: Vec::with_capacity(states.len()),
            branches: None,
        };
        for state in states {
            let kind = RuntimeStateKind::of_component(*state)
                .assured("the unit's standing lists only states that have a saved form");
            if kind.is_branch_local() {
                marks.branches = self.branch_catalog(domain, unit);
                continue;
            }
            let Some(placement) = self.run_unit_state(domain, unit, kind) else {
                return Ok(None);
            };
            let revision = if kind == RuntimeStateKind::BranchLru {
                // An owner answers a replica with the newest list it tells its replicas of. That is
                // the one it saved for them, or a later one: a processor that offers a branch as it
                // begins publishes the list that names it before the next save stores it. A list the
                // unit saved for its own node since, because it forgot a key, waits for its next
                // regular save.
                match self.branch_lifecycle(&placement) {
                    Some(list) => list.offered().map(|offered| offered.revision()),
                    None => None,
                }
            } else {
                store
                    .latest_checkpoint_revision(&placement)
                    .change_context_lazy(|| UnitSaveError::Read { unit: unit.clone() })?
            };
            // A state nobody ever changed may have nothing saved, and then there is nothing to copy.
            if let Some(revision) = revision {
                marks.states.push(StateMark {
                    state: placement.state,
                    revision,
                });
            }
        }
        Ok(Some(marks))
    }

    /// How far the catalog reaches in which this server records every checkpoint of `unit`'s
    /// branches it publishes, or nothing while the unit has had no branch in this run.
    fn branch_catalog(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
    ) -> Option<nervix_interconnect::BranchCheckpointCursor> {
        let list = self.run_unit_state(domain, unit, RuntimeStateKind::BranchLru)?;
        Some(self.branch_lifecycle(&list)?.catalog().cursor())
    }
}

#[cfg(test)]
#[path = "owner_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "owner_shuttle_tests.rs"]
mod shuttle_tests;
