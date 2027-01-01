//! Changing the rows of a state table on the node that runs the unit they belong to.
//!
//! Layer: data plane.
//! - **Owns.** The handle of one running unit whose state a statement changes; working through the
//!   unit's branches one page at a time, the ones its partition has and the ones it still holds for
//!   other partitions; and admitting each page's changes as the unit's own work.
//! - **Depends on.** The unit's task, the branch tables the statement had confirmed for it, the
//!   unit's part in a partition transition with what it publishes about it, its freeze and work
//!   counts, whether its domain stops or pauses on this node, and the statement's compiled condition
//!   and `SET` list.
//! - **Must not know.** Plexus text, the schedule a statement was planned against, who asked for
//!   the change, or where its report goes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

pub(in crate::runtime) mod branch;
mod counters;
mod inferencer;
mod judge;
mod keys;
pub(in crate::runtime) mod lookup;
pub(in crate::runtime) mod moves;
mod page;
mod record_update;
pub(in crate::runtime) mod records;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
mod tables;
pub(in crate::runtime) mod wasm;

use std::future::Future;

use arrow_schema::FieldRef;
use nervix_execution::Executor;
use nervix_interconnect::state_change::{ConfirmedBranchTables, UnitTaskId};
use nervix_models::{
    BranchKeyPosition, DeduplicatorName, DomainName, DomainNodeRef, DomainNodeUnitRef, FieldName,
    InferencerName, ModelKind, NodeRef, NodeUnitRef, ParametrizerName, RelayName,
    ResolvedParametrization, SchemaField, Unit, WasmProcessorName,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, DropGuard, Mutex, MutexGuard, StdArc, mpsc, watch},
    time::uuid_v7,
};

pub(crate) use self::{
    counters::StateChangeCounters,
    judge::UnitCondition,
    moves::RangeVisits,
    page::{ChangedPage, KeyRange, NextPage, NextVisit, VisitedPage},
    record_update::RecordUpdate,
    tables::TablesConfirmation,
};
use self::{
    inferencer::InferencerStateChange,
    judge::{Judgement, RowsToJudge},
    keys::KeysChange,
    moves::VisitedKeys,
    page::{ChangePage, PageCut},
    records::RelayRecordsChange,
    wasm::WasmStateChange,
};
use super::{
    BranchKeyOrder, ProcessorUnitRead, RelayProcessorOperationTemplate, RelayUnitRef, Runtime,
    UnitRestore,
    entity_gate::{NodeQuiesceCounters, NodeQuiesceWorkGuard, OwnershipHandoffFreezeWatch},
    materialized_partition_moves::RelayStateCommand,
    partition_claims::UnitPartitionTransition,
    partition_holdings::UnitHoldings,
    state_table_read::StateTableSeek,
};
use crate::registry::InferencerStatePlan;

/// A unit's one place for a page of changes, for as long as the unit's task runs.
///
/// Statements that change the same unit take turns, in the order they came, so a branch has at most
/// one change to apply. The end of the task is announced here too, so a statement that waits for
/// the unit learns of it whatever it waits for. The task also has its name here, by which a
/// statement tells it from the unit's next one.
#[derive(Clone)]
pub(super) struct ChangeTurn(Arc<TurnOfTask>);

struct TurnOfTask {
    /// Told apart from every other task that runs the unit, on this node or another one.
    task: UnitTaskId,
    page: Mutex<()>,
    /// Cancelled once the task ended, by the guard it held while it ran.
    ended: CancellationToken,
}

impl ChangeTurn {
    /// The turn of a task that begins now.
    pub(super) fn of_new_task() -> Self {
        Self(Arc::new(TurnOfTask {
            task: UnitTaskId::new(uuid_v7().into_bytes()),
            page: Mutex::new(()),
            ended: CancellationToken::new(),
        }))
    }

    fn task(&self) -> UnitTaskId {
        self.0.task
    }

    /// What the unit's task holds for as long as it runs, however it ends.
    pub(super) fn held_by_task(&self) -> DropGuard {
        self.0.ended.clone().drop_guard()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the statements that change one unit take turns, page by page",
            key = "the running unit whose rows the statements change",
            bound = "one page at a time has the turn, for its own branches, and a page that is \
                     cut leaves the queue"
        )
    )]
    async fn take(&self) -> MutexGuard<'_, ()> {
        self.0.page.lock().await
    }

    fn task_has_ended(&self) -> bool {
        self.0.ended.is_cancelled()
    }

    /// Resolves once the unit's task ended.
    async fn task_ended(&self) {
        self.0.ended.cancelled().await;
    }
}

/// What a statement does to the rows of one unit's state table, compiled for the unit.
pub(crate) struct UnitStateChange {
    pub(crate) table: ChangedTable,
    pub(crate) rows: SelectedRows,
}

/// A state table a statement can change: the graph node that keeps it, what its rows are read by,
/// and what becomes of the selected ones.
pub(crate) enum ChangedTable {
    /// The keys a deduplicator remembers, whose key has these fields, in its order. The
    /// deduplicator forgets the selected ones.
    DeduplicatorKeys {
        deduplicator: DeduplicatorName,
        key: Vec<FieldRef>,
    },
    /// The record each branch of a materialized relay keeps, which has this many fields.
    RelayRecord {
        relay: RelayName,
        fields: usize,
        change: RecordChange,
    },
    /// The carried state record each branch of a stateful inferencer keeps.
    InferencerState {
        inferencer: InferencerName,
        change: RecordChange,
    },
    /// One guest-declared state table of a WASM processor.
    WasmTable {
        processor: WasmProcessorName,
        table: FieldName,
        columns: Vec<SchemaField>,
        change: RecordChange,
    },
}

/// What becomes of the records a statement selects.
#[derive(Clone)]
pub(crate) enum RecordChange {
    /// Their branches lose them.
    Drop,
    /// They are corrected in place, by one list every page of the unit computes.
    Update(Arc<RecordUpdate>),
}

impl ChangedTable {
    /// The graph node that keeps the table.
    pub(crate) fn node(&self) -> NodeRef {
        match self {
            Self::DeduplicatorKeys { deduplicator, .. } => {
                NodeRef::new(ModelKind::Deduplicator, deduplicator)
            }
            Self::RelayRecord { relay, .. } => NodeRef::new(ModelKind::Relay, relay),
            Self::InferencerState { inferencer, .. } => {
                NodeRef::new(ModelKind::Inferencer, inferencer)
            }
            Self::WasmTable { processor, .. } => {
                NodeRef::new(ModelKind::WasmProcessor, processor)
            }
        }
    }
}

/// The rows of a table a change selects.
pub(crate) enum SelectedRows {
    Every,
    Where {
        condition: UnitCondition,
        /// Where in the branch key order the condition can hold.
        seek: Box<StateTableSeek>,
    },
}

impl SelectedRows {
    fn condition(&self) -> Option<&UnitCondition> {
        match self {
            Self::Every => None,
            Self::Where { condition, .. } => Some(condition),
        }
    }

    fn seek(&self) -> Option<&StateTableSeek> {
        match self {
            Self::Every => None,
            Self::Where { seek, .. } => Some(seek.as_ref()),
        }
    }
}

/// One running unit of a graph node, whose state a statement changes.
///
/// The handle is of the unit's present task and never of a later one: a page that outlives the task
/// ends with [`NextPage::UnitEnded`] or [`NextVisit::UnitEnded`], and whoever asked decides whether
/// the unit's next task is still the statement's target.
pub(crate) struct StateChangeUnit {
    runtime: Runtime,
    unit: DomainNodeUnitRef,
    /// The parametrizer whose partition decides the unit's branches, or nothing for a graph node
    /// that runs unparametrized.
    parametrizer: Option<ParametrizerName>,
    /// The order of the parametrizer's branch keys, or nothing for an unparametrized graph node.
    order: Option<BranchKeyOrder>,
    /// The unit's part in a transition of that parametrizer between partition counts, which the
    /// state of a key may not have followed yet.
    transition: Option<UnitPartitionTransition>,
    owner: StateOwner,
    freeze: OwnershipHandoffFreezeWatch,
    counters: Arc<NodeQuiesceCounters>,
    turn: ChangeTurn,
}

/// The task that keeps the unit's part of a table, with what the table's rows are read by.
enum StateOwner {
    /// The supervisor of a deduplicator's unit, whose branch tasks keep the keys.
    Deduplicator {
        reads: mpsc::Sender<ProcessorUnitRead>,
        /// Whether the unit has restored its branches.
        restore: watch::Receiver<UnitRestore>,
        key: Vec<FieldRef>,
    },
    /// The state task of a materialized relay's unit.
    Relay {
        commands: mpsc::Sender<RelayStateCommand>,
        fields: usize,
        change: RecordChange,
    },
    /// The supervisor of a stateful inferencer's unit, whose branch tasks keep carried tensors.
    Inferencer {
        reads: mpsc::Sender<ProcessorUnitRead>,
        restore: watch::Receiver<UnitRestore>,
        plan: InferencerStatePlan,
        change: RecordChange,
    },
    /// The supervisor of a WASM processor's unit, whose branch tasks run live guest instances.
    WasmProcessor {
        reads: mpsc::Sender<ProcessorUnitRead>,
        restore: watch::Receiver<UnitRestore>,
        table: FieldName,
        columns: Arc<Vec<SchemaField>>,
        change: RecordChange,
    },
}

impl StateOwner {
    /// Resolves once the unit has restored its branches. That of a unit that ends before it did
    /// never does.
    async fn restored(&self) {
        let mut restore = match self {
            Self::Deduplicator { restore, .. }
            | Self::Inferencer { restore, .. }
            | Self::WasmProcessor { restore, .. } => restore.clone(),
            // The unit of a relay has its rows before its task runs.
            Self::Relay { .. } => return,
        };
        let restored = restore.wait_for(|restore| *restore == UnitRestore::Finished);
        if restored.await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

impl Runtime {
    /// The running task that keeps the part of `table` that belongs to `unit`, or nothing while this
    /// node runs none. `parametrizer` is the one the committed schedule resolves for the table's
    /// graph node.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a statement resolves the unit whose state it changes once for each task the \
                      unit runs under"
        )
    )]
    pub(crate) fn state_change_unit(
        &self,
        domain: &DomainName,
        table: &ChangedTable,
        unit: Unit,
        parametrizer: Option<&ParametrizerName>,
    ) -> Option<StateChangeUnit> {
        let node = table.node();
        let (owner, turn, transition, order) = {
            let execution = self.inner.executions.get(domain)?;
            let scheduled = execution.revision.nodes.get(&node);
            let transition = match scheduled {
                Some(node) => UnitPartitionTransition::of(node, unit),
                None => None,
            };
            let order = match scheduled.and_then(|node| node.resolved_parametrization.as_ref()) {
                Some(ResolvedParametrization::Parametrized { schema, .. }) => {
                    Some(BranchKeyOrder::of(&schema.fields))
                }
                Some(
                    ResolvedParametrization::Unparametrized
                    | ResolvedParametrization::AwaitingTopology { .. },
                )
                | None => None,
            };
            match table {
                ChangedTable::DeduplicatorKeys { key, .. } => {
                    let task = execution
                        .node_tasks
                        .get(&NodeUnitRef::new(node.clone(), unit))?;
                    let owner = StateOwner::Deduplicator {
                        reads: task.reads.clone(),
                        restore: task.restore.clone(),
                        key: key.clone(),
                    };
                    (owner, task.change_turn.clone(), transition, order)
                }
                ChangedTable::RelayRecord {
                    relay,
                    fields,
                    change,
                } => {
                    let task = execution
                        .relay_state_tasks
                        .get(&RelayUnitRef::new(relay.clone(), unit))?;
                    let owner = StateOwner::Relay {
                        commands: task.commands.clone(),
                        fields: *fields,
                        change: change.clone(),
                    };
                    (owner, task.change_turn.clone(), transition, order)
                }
                ChangedTable::InferencerState { change, .. } => {
                    let unit_ref = NodeUnitRef::new(node.clone(), unit);
                    let task = execution.node_tasks.get(&unit_ref)?;
                    let routing = self.domain_routing(domain)?.load_full();
                    let installed = routing.processor_plans.get(&unit_ref)?;
                    let template = installed.template.processors.get(&node.identifier)?;
                    let RelayProcessorOperationTemplate::Inferencer {
                        state: Some(plan), ..
                    } = &template.operation
                    else {
                        return None;
                    };
                    let owner = StateOwner::Inferencer {
                        reads: task.reads.clone(),
                        restore: task.restore.clone(),
                        plan: plan.clone(),
                        change: change.clone(),
                    };
                    (owner, task.change_turn.clone(), transition, order)
                }
                ChangedTable::WasmTable {
                    table,
                    columns,
                    change,
                    ..
                } => {
                    let unit_ref = NodeUnitRef::new(node.clone(), unit);
                    let task = execution.node_tasks.get(&unit_ref)?;
                    let owner = StateOwner::WasmProcessor {
                        reads: task.reads.clone(),
                        restore: task.restore.clone(),
                        table: table.clone(),
                        columns: Arc::new(columns.clone()),
                        change: change.clone(),
                    };
                    (owner, task.change_turn.clone(), transition, order)
                }
            }
        };
        if turn.task_has_ended() {
            return None;
        }
        let entity = DomainNodeRef::node_in(domain.clone(), node.kind, node.identifier.clone());
        let entity_unit = DomainNodeUnitRef::new(entity, unit);
        Some(StateChangeUnit {
            runtime: self.clone(),
            parametrizer: parametrizer.cloned(),
            order,
            transition,
            owner,
            freeze: OwnershipHandoffFreezeWatch::for_unit(self, entity_unit.clone()),
            counters: self.unit_quiesce_counters(domain, NodeUnitRef::new(node, unit)),
            turn,
            unit: entity_unit,
        })
    }

    /// Whether the partition transition `unit` took part in ended with the schedule this node has
    /// installed. A node that has the graph node no more says nothing about it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a statement that waits for a partition transition reads the installed \
                      schedule once for each one the node applies"
        )
    )]
    fn partition_transition_retired(
        &self,
        unit: &DomainNodeUnitRef,
        transition: &UnitPartitionTransition,
    ) -> bool {
        let Some(execution) = self.inner.executions.get(&unit.entity.domain) else {
            return false;
        };
        let Some(node) = execution.revision.nodes.get(&unit.entity.node) else {
            return false;
        };
        match UnitPartitionTransition::of(node, unit.unit) {
            Some(installed) => installed.epoch != transition.epoch,
            None => true,
        }
    }
}

impl StateChangeUnit {
    /// Changes `rows` in the next page of the unit's branches: the first ones of `range` that the
    /// current partition count places in the unit. `visits` says what the units that held keys of
    /// the range outside their partition did with them.
    ///
    /// `confirmed` is what [`Self::confirm_branch_tables`] came to for this statement last. While it
    /// does not let the page go by the tables on this node, the page visits no branch and ends with
    /// [`NextPage::Unconfirmed`]. A statement that has yet to ask the owners learns that at once: it
    /// can ask them while other statements have their turn.
    ///
    /// Once `stop` is cancelled the page begins no further branch, and ends when the branches it
    /// began are done.
    pub(crate) async fn change_placed_page(
        &self,
        rows: &SelectedRows,
        range: &KeyRange,
        visits: &Arc<RangeVisits>,
        confirmed: Option<&ConfirmedBranchTables>,
        stop: &CancellationToken,
    ) -> ChangedPage {
        if self.lacks_confirmation(confirmed) {
            return ChangedPage::unconfirmed();
        }
        let _turn = match self.take_turn(stop).await {
            Ok(turn) => turn,
            Err(cut) => {
                let unchosen = ChangePage::empty(range.after.clone());
                return unchosen.finish(self.unit.unit, visits, Some(cut));
            }
        };
        let mut page = match &self.parametrizer {
            Some(parametrizer) => {
                let Some(tables) = self.confirmed_tables(parametrizer, confirmed) else {
                    return ChangedPage::unconfirmed();
                };
                ChangePage::of_tables(&tables, range, rows.seek()).await
            }
            None => ChangePage::of_execution(),
        };
        let visited = VisitedKeys::Placed(visits.clone());
        let cut = self
            .change_branches(rows, visited, &mut page, stop)
            .await
            .err();
        page.finish(self.unit.unit, visits, cut)
    }

    /// Changes `rows` in the next page of the keys the unit holds outside their partition, the ones
    /// that follow `after` in key order, and says what became of each. `stop` ends the page as it
    /// ends [`Self::change_placed_page`].
    pub(crate) async fn change_misplaced_page(
        &self,
        rows: &SelectedRows,
        after: Option<&BranchKeyPosition>,
        stop: &CancellationToken,
    ) -> VisitedPage {
        let (Some(transition), Some(order)) = (&self.transition, &self.order) else {
            return VisitedPage::unvisited(NextVisit::Finished);
        };
        let _turn = match self.take_turn(stop).await {
            Ok(turn) => turn,
            Err(cut) => return VisitedPage::cut(cut),
        };
        let holdings = match self.until(self.holdings(transition), stop).await {
            Ok(Some(holdings)) => holdings,
            Ok(None) => return VisitedPage::unvisited(NextVisit::Finished),
            Err(cut) => return VisitedPage::cut(cut),
        };
        let mut page = ChangePage::of_holdings(&holdings, order, after, rows.seek()).await;
        let cut = self
            .change_branches(rows, VisitedKeys::Misplaced, &mut page, stop)
            .await
            .err();
        page.finish_visit(self.unit.unit, holdings.start, cut)
    }

    /// The unit's turn for one page, in the order the pages came. Until a page has it, the page
    /// holds nothing of the unit, so a scenario can hold a statement there while the unit moves.
    async fn take_turn(&self, stop: &CancellationToken) -> Result<MutexGuard<'_, ()>, PageCut> {
        let turn = async {
            self.runtime
                .inner
                .fault_injection
                .pause_state_change_if_armed(&self.unit)
                .await;
            self.turn.take().await
        };
        self.until(turn, stop).await
    }

    /// Has the unit's task change `rows` of the branches of `page`, which are the ones `visited`
    /// says of the unit's keys.
    async fn change_branches(
        &self,
        rows: &SelectedRows,
        visited: VisitedKeys,
        page: &mut ChangePage,
        stop: &CancellationToken,
    ) -> Result<(), PageCut> {
        let condition = rows.condition();
        match &self.owner {
            StateOwner::Deduplicator { reads, key, .. } => {
                KeysChange {
                    unit: self,
                    visited,
                    reads,
                    key,
                    condition,
                    stop,
                }
                .change(page)
                .await
            }
            StateOwner::Relay {
                commands,
                fields,
                change,
            } => {
                RelayRecordsChange {
                    unit: self,
                    visited,
                    commands,
                    fields: *fields,
                    condition,
                    change,
                    stop,
                }
                .change(page)
                .await
            }
            StateOwner::Inferencer {
                reads,
                plan,
                change,
                ..
            } => {
                InferencerStateChange {
                    unit: self,
                    visited,
                    reads,
                    plan,
                    condition,
                    change,
                    stop,
                }
                .change(page)
                .await
            }
            StateOwner::WasmProcessor {
                reads,
                table,
                columns,
                change,
                ..
            } => {
                WasmStateChange {
                    unit: self,
                    visited,
                    reads,
                    table,
                    columns,
                    condition,
                    change,
                    stop,
                }
                .change(page)
                .await
            }
        }
    }

    /// What the unit's task publishes about the keys it holds in `transition`, or nothing once the
    /// transition ended with every key in its partition.
    async fn holdings(&self, transition: &UnitPartitionTransition) -> Option<StdArc<UnitHoldings>> {
        nervix_primitives::select! {
            biased;
            holdings = self.runtime.unit_holdings_in(&self.unit, transition.epoch) => Some(holdings),
            () = self.transition_retired(transition) => None,
        }
    }

    /// Resolves once this node applied a schedule in which `transition` is over.
    async fn transition_retired(&self, transition: &UnitPartitionTransition) {
        let mut applied = self.runtime.inner.applied_runtime_revisions.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            // Marked seen before the read, so a revision applied after it wakes the wait.
            applied.mark_unchanged();
            if self
                .runtime
                .partition_transition_retired(&self.unit, transition)
            {
                return;
            }
            if applied.changed().await.is_err() {
                // The runtime owns the sender for as long as it lives, and `self` keeps it alive.
                return std::future::pending().await;
            }
        }
    }

    /// Counts one step of a page as the unit's own work, which a planned move, an alteration, a stop
    /// and a backup wait for.
    ///
    /// Whatever waits for the unit's work goes first: it waits for the step a page is at, and for
    /// none that follows, however many branches the statement still has to change. A stop and a
    /// backup ask every node several times and find the domain at rest only when nothing moved
    /// between their questions, so no step begins while the domain stops or pauses, whether or not
    /// a question waits just then. A change of the graph and a planned move drain the unit once and
    /// replace its task afterwards, so no step begins while one of them holds the unit: it would
    /// end half done with that task. A frozen unit's state is about to leave with it, so nothing
    /// begins until the freeze ends either, which can be a moment after the hold.
    async fn admit(&self, stop: &CancellationToken) -> Result<Arc<NodeQuiesceWorkGuard>, PageCut> {
        let domain = &self.unit.entity.domain;
        loop {
            nervix_primitives::task::consume_budget().await;
            self.until(self.runtime.until_domain_runs(domain), stop)
                .await?;
            self.until(self.runtime.until_no_operation_holds(&self.unit), stop)
                .await?;
            self.until(self.freeze.thawed(), stop).await?;
            self.until(self.counters.undrained(), stop).await?;
            // The step is counted before the freeze, the holds and the domain are read again. A
            // drain that reads the count after that waits for the step, and one that read it before
            // had registered its hold or published the freeze, or its node had applied the stop or
            // the pause, which is read here.
            let Some(work) = self.freeze.begin_own_work(&self.counters) else {
                continue;
            };
            if self.runtime.domain_comes_to_rest(domain)
                || self.runtime.is_held_by_an_operation(&self.unit)
            {
                drop(work);
                continue;
            }
            return Ok(Arc::new(work));
        }
    }

    /// The executor that works out what a page does to the unit's state. What it holds and the new
    /// values count for the unit. It admits the work as the node's own, because the work runs
    /// outside the unit's admitted work.
    fn executor(&self) -> Executor {
        self.runtime.executor_for_unit(&self.unit)
    }

    /// Evaluates `condition` over `rows`, outside the unit's admitted work: it may wait for memory
    /// or for processor time as long as the statement does.
    async fn judge<R: RowsToJudge>(
        &self,
        condition: &UnitCondition,
        rows: &R,
        stop: &CancellationToken,
    ) -> Result<Judgement, PageCut> {
        let executor = self.executor();
        let judged = condition.judge(&executor, rows);
        match self.until(judged, stop).await? {
            Ok(judged) => Ok(judged),
            Err(judge::ExecutorClosed) => Err(self.cut(stop).await),
        }
    }

    /// Waits for `event`, unless the page is cut first.
    async fn until<T>(
        &self,
        event: impl Future<Output = T>,
        stop: &CancellationToken,
    ) -> Result<T, PageCut> {
        nervix_primitives::select! {
            biased;
            cut = self.cut(stop) => Err(cut),
            outcome = event => Ok(outcome),
        }
    }

    /// Resolves once the statement is called off or the unit's task ended.
    async fn cut(&self, stop: &CancellationToken) -> PageCut {
        nervix_primitives::select! {
            biased;
            () = stop.cancelled() => PageCut::Stopped,
            () = self.turn.task_ended() => PageCut::UnitEnded,
        }
    }
}
