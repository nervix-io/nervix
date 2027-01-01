//! Putting a domain's previous execution back on this node when an entity swap fails.
//!
//! Layer: data plane.
//! - **Owns.** The journal of what an entity swap stopped, replaced or started on this node, kept
//!   as the swap goes, and the restore that reinstates the previous runtime from it, last change
//!   first.
//! - **Depends on.** The installed domain execution, the revision it ran before the swap, the
//!   routing it last published and the task supervisors of each entity kind.
//! - **Must not know.** Placement decisions, connector drivers or why the swap failed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a failed entity swap restores the runtime it replaced once per failed swap"
    )
)]

use std::marker::PhantomData;

use error_stack::ResultExt as _;

use super::{
    emitter_supervision::EmitterInput, partition_claims::UnitPartitionTransition,
    relay_readers::KeptReaders, *,
};

// The tests fail swaps through the swap fault injection, which only a test build carries.
#[cfg(all(test, feature = "testing"))]
#[path = "entity_swap_restore_tests.rs"]
mod tests;

/// Why one part of the execution a failed swap had replaced could not be put back.
#[derive(Debug, thiserror::Error)]
pub(super) enum EntitySwapRestoreError {
    #[error(
        "failed to restore {} '{}' after its swap failed",
        .node.kind.as_str(),
        .node.identifier.as_str()
    )]
    Entity { node: NodeRef },
    #[error("the revision before the swap has no plan for it")]
    MissingPreviousPlan,
    #[error("relay '{relay}' has no published boundary to register the restored input with")]
    MissingRelayBoundary { relay: RelayName },
    #[error("the domain execution is no longer installed")]
    ExecutionUnavailable,
    #[error("its replacement did not stop")]
    StopReplacement,
    #[error("its replacement did not hand its branches back")]
    ReplacementHandoff,
    #[error("its previous runtime did not start again")]
    StartPrevious,
    #[error("its previous placement could not be built again")]
    BuildPlacement,
    #[error("its previous parametrizer partition owners could not be restored")]
    ParametrizerPartitions,
    #[error("its previous placement holds no materialized state for a unit it ran")]
    MissingMaterializedState,
}

/// What an entity swap has taken apart on this node so far, in the order it did so.
///
/// A swap records each step before the operation that can fail after it, so the journal always
/// names everything a failed swap has to put back.
pub(super) struct EntitySwapJournal {
    /// The revision the domain ran before the swap. Without an installed execution a swap
    /// replaces nothing, so there is nothing to put back.
    previous: Option<Arc<ExecutionRevision>>,
    /// Every reader the domain's relays had on this node before the swap, held until the swap or
    /// its restore is over. What a stopped reader has not taken waits there for the task that
    /// follows it, and only a reader that nothing follows refuses what it left.
    _readers: KeptReaders,
    steps: Vec<EntitySwapStep>,
    /// The ingestor units the swap stopped before it held any relay. Its later steps do not stop
    /// them again, and a failed swap starts them through the steps that recorded their stops.
    stopped_before_holds: BTreeSet<DomainNodeUnitRef>,
    /// The step that stopped each processor unit, which keeps the branches its task handed over
    /// until a replacement takes them.
    stopped_processors: BTreeMap<NodeUnitRef, EntitySwapStepIndex<ProcessorUnitStop>>,
    /// The emitter units whose task the swap stopped.
    stopped_emitters: BTreeSet<NodeUnitRef>,
    /// The partitions that a committed revision moved to their next owner before the swap began. A
    /// failed swap leaves them there: the owner before it decides nothing any more, and the next one
    /// may have decided since.
    moved_partitions: BTreeSet<DomainNodeUnitRef>,
}

/// The position of a step of kind `S` in an [`EntitySwapJournal`], held by a swap that records
/// more of that step as it goes.
pub(super) struct EntitySwapStepIndex<S> {
    index: usize,
    kind: PhantomData<fn() -> S>,
}

impl<S> Clone for EntitySwapStepIndex<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for EntitySwapStepIndex<S> {}

/// A kind of step an entity swap records and completes as it goes.
pub(super) trait JournalStep: Sized {
    fn into_step(self) -> EntitySwapStep;

    fn of(step: &mut EntitySwapStep) -> Option<&mut Self>;
}

macro_rules! journal_step {
    ($step:ty, $variant:ident) => {
        impl JournalStep for $step {
            fn into_step(self) -> EntitySwapStep {
                EntitySwapStep::$variant(self)
            }

            fn of(step: &mut EntitySwapStep) -> Option<&mut Self> {
                match step {
                    EntitySwapStep::$variant(step) => Some(step),
                    _ => None,
                }
            }
        }
    };
}

journal_step!(IngestorSwap, Ingestor);
journal_step!(RelayRepartitionSwap, Repartition);
journal_step!(ReboundNodeSwap, Rebound);
journal_step!(PlacementSwap, RelayTransition);
journal_step!(ReingestorSwap, Reingestor);
journal_step!(GeneratorUnitSwap, Generator);
journal_step!(ProcessorUnitStop, ProcessorStop);

/// One step of an entity swap, with what putting it back needs.
pub(super) enum EntitySwapStep {
    /// The swap installed the desired revision's state identities.
    StateIdentities,
    /// The branch owners and views this node had before a speculative schedule swap.
    ParametrizerPartitions(
        Vec<(
            DomainNodeUnitRef,
            Arc<parametrizer_partition::ParametrizerPartitionService>,
        )>,
    ),
    /// The swap stopped or started units of one ingestor.
    Ingestor(IngestorSwap),
    /// The swap gave one relay the services of its new partition count.
    Repartition(RelayRepartitionSwap),
    /// The swap rebound the placement-derived runtime of one reassigned node.
    Rebound(ReboundNodeSwap),
    /// The swap replaced the materialized state runtime of one relay.
    RelayTransition(PlacementSwap),
    /// The swap stopped the task of one emitter unit.
    EmitterStop { owner: NodeUnitRef },
    /// The swap started the replacement of one emitter unit.
    EmitterStart(ReaderUnitStart),
    /// The swap replaced the tasks and entrypoints of one reingestor.
    Reingestor(ReingestorSwap),
    /// The swap replaced the task of one generator unit.
    Generator(GeneratorUnitSwap),
    /// The swap stopped the task of one processor unit.
    ProcessorStop(ProcessorUnitStop),
    /// The swap started the replacement of one processor unit.
    ProcessorStart(ReaderUnitStart),
    /// The swap changed one relay's capacity in place.
    RelayCapacity { relay: RelayName },
    /// The swap gave the running tasks of one emitter its new flush policy.
    EmitterFlush { emitter: EmitterName },
}

/// The units of one ingestor a swap stopped. The swap starts none: the revision's activation
/// starts the units it plans here, once every node has prepared it.
pub(super) struct IngestorSwap {
    ingestor: IngestorName,
    stopped: Vec<Unit>,
}

/// The task of one processor unit, which a swap stops and which hands its branches over.
pub(super) struct ProcessorUnitStop {
    owner: NodeUnitRef,
    /// The plan the task ran, as the domain last published it.
    plan: Option<StdArc<PublishedProcessorPlan>>,
    /// The branches the task handed over, until a replacement takes them.
    handoffs: Vec<ProcessorBranchHandoff>,
}

/// The replacement a swap starts for one processor or emitter unit.
pub(super) struct ReaderUnitStart {
    pub(super) owner: NodeUnitRef,
    /// What the replacement registers to read before its task starts.
    pub(super) inputs: UnitInputs,
}

/// One reingestor a swap replaced.
pub(super) struct ReingestorSwap {
    entity: NodeRef,
    previous_stopped: bool,
    /// What the replacement registered to read, before its tasks started.
    replacement: Option<UnitInputs>,
}

/// One generator unit a swap replaced.
pub(super) struct GeneratorUnitSwap {
    owner: NodeUnitRef,
    previous_stopped: bool,
    replacement_started: bool,
}

/// The placement-derived runtime of one node a swap rebuilt: its placement tasks and, for a
/// materialized relay, the state tasks of its units.
pub(super) struct PlacementSwap {
    entity: NodeRef,
    /// The units whose placement the swap rebuilt; `None` is every unit of the node.
    units: Option<BTreeSet<Unit>>,
    aborted: bool,
    /// The units whose state task the swap stopped.
    stopped_state_tasks: Vec<Unit>,
    installed: Vec<Unit>,
    started_state_tasks: Vec<StartedStateTask>,
    /// The swap went on to bind the domain offsets of a unit that keeps running here to the roles
    /// of its replacement placement.
    rebound_kept_offsets: bool,
}

/// A state task of a materialized relay unit a swap started, and what it registered to read.
struct StartedStateTask {
    unit: Unit,
    inputs: UnitInputs,
}

/// One reassigned node a swap rebound.
pub(super) struct ReboundNodeSwap {
    stopped_ingestor_units: Vec<Unit>,
    stopped_owner_units: Vec<Unit>,
    placement: PlacementSwap,
    started_owner_units: Vec<Unit>,
}

/// One relay a swap repartitioned.
pub(super) struct RelayRepartitionSwap {
    relay: RelayName,
    stopped_owner_units: Vec<Unit>,
    redefined: bool,
    started_owner_units: Vec<Unit>,
}

impl EntitySwapJournal {
    pub(super) fn new(previous: Option<Arc<ExecutionRevision>>, readers: KeptReaders) -> Self {
        Self {
            previous,
            _readers: readers,
            steps: Vec::new(),
            stopped_before_holds: BTreeSet::new(),
            stopped_processors: BTreeMap::new(),
            stopped_emitters: BTreeSet::new(),
            moved_partitions: BTreeSet::new(),
        }
    }

    /// Leaves `partitions` with the owners they have, whatever becomes of the swap.
    pub(super) fn leave_moved_partitions(&mut self, partitions: BTreeSet<DomainNodeUnitRef>) {
        self.moved_partitions = partitions;
    }

    /// Records that the swap stopped the ingestor unit `unit` before it held any relay.
    pub(super) fn record_stopped_before_holds(&mut self, unit: DomainNodeUnitRef) {
        self.stopped_before_holds.insert(unit);
    }

    /// Whether the swap stopped the ingestor unit `unit` before it held any relay.
    pub(super) fn stopped_before_holds(&self, unit: &DomainNodeUnitRef) -> bool {
        self.stopped_before_holds.contains(unit)
    }

    /// Records that the task of the processor unit `owner`, which ran `plan`, is stopping.
    pub(super) fn record_processor_stop(
        &mut self,
        owner: NodeUnitRef,
        plan: Option<StdArc<PublishedProcessorPlan>>,
    ) {
        let step = self.record(ProcessorUnitStop {
            owner: owner.clone(),
            plan,
            handoffs: Vec::new(),
        });
        self.stopped_processors.insert(owner, step);
    }

    /// Keeps the branches a task of the processor unit `owner` handed over. Those of a unit that ran
    /// no task before the swap end here, because nothing takes them.
    pub(super) fn keep_processor_handoffs(
        &mut self,
        owner: &NodeUnitRef,
        handoffs: Vec<ProcessorBranchHandoff>,
    ) {
        if let Some(stop) = self.stopped_processors.get(owner).copied() {
            self.step(stop).handoffs = handoffs;
        }
    }

    /// The branches the previous task of the processor unit `owner` handed over, for its
    /// replacement to take.
    pub(super) fn take_processor_handoffs(
        &mut self,
        owner: &NodeUnitRef,
    ) -> Vec<ProcessorBranchHandoff> {
        match self.stopped_processors.get(owner).copied() {
            Some(stop) => std::mem::take(&mut self.step(stop).handoffs),
            None => Vec::new(),
        }
    }

    /// Records that the task of the emitter unit `owner` ended.
    pub(super) fn record_emitter_stopped(&mut self, owner: NodeUnitRef) {
        self.record_step(EntitySwapStep::EmitterStop {
            owner: owner.clone(),
        });
        self.stopped_emitters.insert(owner);
    }

    /// Whether the swap stopped the task the processor or emitter unit `owner` ran on this node.
    pub(super) fn stopped_reader(&self, owner: &NodeUnitRef) -> bool {
        self.stopped_processors.contains_key(owner) || self.stopped_emitters.contains(owner)
    }

    /// Records `step` before the operations it describes, and returns where to complete it.
    pub(super) fn record<S: JournalStep>(&mut self, step: S) -> EntitySwapStepIndex<S> {
        let index = self.steps.len();
        self.steps.push(step.into_step());
        EntitySwapStepIndex {
            index,
            kind: PhantomData,
        }
    }

    /// Records a step that is complete as it stands.
    pub(super) fn record_step(&mut self, step: EntitySwapStep) {
        self.steps.push(step);
    }

    /// The step recorded at `index`.
    pub(super) fn step<S: JournalStep>(&mut self, index: EntitySwapStepIndex<S>) -> &mut S {
        let step = self.steps.get_mut(index.index).and_then(S::of);
        step.verified("a swap completes only the steps it recorded, at the index recording gave")
    }
}

impl IngestorSwap {
    pub(super) fn new(ingestor: IngestorName) -> Self {
        Self {
            ingestor,
            stopped: Vec::new(),
        }
    }

    pub(super) fn record_stopped(&mut self, unit: Unit) {
        self.stopped.push(unit);
    }
}

impl ReingestorSwap {
    pub(super) fn new(entity: NodeRef) -> Self {
        Self {
            entity,
            previous_stopped: false,
            replacement: None,
        }
    }

    pub(super) fn record_previous_stopped(&mut self) {
        self.previous_stopped = true;
    }

    /// The replacement is about to start, and reads `inputs`.
    pub(super) fn record_replacement(&mut self, inputs: UnitInputs) {
        self.replacement = Some(inputs);
    }
}

impl GeneratorUnitSwap {
    pub(super) fn new(owner: NodeUnitRef) -> Self {
        Self {
            owner,
            previous_stopped: false,
            replacement_started: false,
        }
    }

    pub(super) fn record_previous_stopped(&mut self) {
        self.previous_stopped = true;
    }

    pub(super) fn record_replacement_started(&mut self) {
        self.replacement_started = true;
    }
}

impl PlacementSwap {
    pub(super) fn new(entity: NodeRef, units: Option<BTreeSet<Unit>>) -> Self {
        Self {
            entity,
            units,
            aborted: false,
            stopped_state_tasks: Vec::new(),
            installed: Vec::new(),
            started_state_tasks: Vec::new(),
            rebound_kept_offsets: false,
        }
    }

    pub(super) fn record_aborted(&mut self) {
        self.aborted = true;
    }

    pub(super) fn record_state_task_stopped(&mut self, unit: Unit) {
        self.stopped_state_tasks.push(unit);
    }

    pub(super) fn record_installed(&mut self, unit: Unit) {
        self.installed.push(unit);
    }

    pub(super) fn record_state_task_started(&mut self, unit: Unit, inputs: UnitInputs) {
        self.started_state_tasks
            .push(StartedStateTask { unit, inputs });
    }

    pub(super) fn record_kept_offsets_rebound(&mut self) {
        self.rebound_kept_offsets = true;
    }

    /// Whether the swap took apart anything of the previous placement.
    fn replaced_previous(&self) -> bool {
        self.aborted || !self.stopped_state_tasks.is_empty() || self.rebound_kept_offsets
    }
}

impl ReboundNodeSwap {
    pub(super) fn new(entity: NodeRef, changed_units: BTreeSet<Unit>) -> Self {
        Self {
            stopped_ingestor_units: Vec::new(),
            stopped_owner_units: Vec::new(),
            placement: PlacementSwap::new(entity, Some(changed_units)),
            started_owner_units: Vec::new(),
        }
    }

    pub(super) fn record_ingestor_unit_stopped(&mut self, unit: Unit) {
        self.stopped_ingestor_units.push(unit);
    }

    pub(super) fn record_owner_stopped(&mut self, unit: Unit) {
        self.stopped_owner_units.push(unit);
    }

    pub(super) fn record_owner_started(&mut self, unit: Unit) {
        self.started_owner_units.push(unit);
    }

    pub(super) fn placement(&mut self) -> &mut PlacementSwap {
        &mut self.placement
    }
}

impl RelayRepartitionSwap {
    pub(super) fn new(relay: RelayName) -> Self {
        Self {
            relay,
            stopped_owner_units: Vec::new(),
            redefined: false,
            started_owner_units: Vec::new(),
        }
    }

    pub(super) fn record_owner_stopped(&mut self, unit: Unit) {
        self.stopped_owner_units.push(unit);
    }

    pub(super) fn record_redefined(&mut self) {
        self.redefined = true;
    }

    pub(super) fn record_owner_started(&mut self, unit: Unit) {
        self.started_owner_units.push(unit);
    }
}

/// What every restore step of one failed swap reads: the revision and routing the domain ran
/// before it, and where the restored tasks run.
struct SwapRestore<'a> {
    domain: &'a DomainName,
    previous: &'a ExecutionRevision,
    /// The partitions that stay with an owner `previous` does not name.
    moved_partitions: &'a BTreeSet<DomainNodeUnitRef>,
    /// The routing the domain last published, which a failed swap never replaced.
    published: StdArc<DomainRoutingSnapshot>,
    shutdown: watch::Sender<bool>,
    local_node_id: Option<ClusterNodeName>,
}

impl SwapRestore<'_> {
    /// What `owner` read on this node before the swap.
    fn inputs_before(&self, owner: &NodeUnitRef) -> UnitInputs {
        UnitInputs::of(self.previous, owner, self.local_node_id.as_ref())
    }
}

/// Whether a part of a failed swap's previous execution could not be put back.
#[derive(Default)]
struct RestoreFailures {
    any: bool,
}

impl Runtime {
    /// Puts back what a failed swap of `domain` recorded in `journal`, last step first, so the
    /// domain keeps running the execution it ran before the swap. Returns whether every part came
    /// back; each part that did not is reported where it failed.
    pub(super) async fn restore_entity_swap(
        &self,
        domain: &DomainName,
        mut journal: EntitySwapJournal,
    ) -> bool {
        let Some(previous) = journal.previous.clone() else {
            return true;
        };
        let (published, shutdown) = {
            let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                self.report_restore_failure(
                    domain,
                    Report::new(EntitySwapRestoreError::ExecutionUnavailable),
                );
                return false;
            };
            let published = execution.routing.published_snapshot();
            // A restored ingestor resolves relay services when it starts. Make the previous
            // published routing its binding view before replaying any restart step.
            execution.routing.discard_staged();
            (published, execution.shutdown.clone())
        };
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let moved_partitions = std::mem::take(&mut journal.moved_partitions);
        let restore = SwapRestore {
            domain,
            previous: &previous,
            moved_partitions: &moved_partitions,
            published,
            shutdown,
            local_node_id: dispatcher
                .as_deref()
                .map(RemoteDispatcher::local_node_id)
                .cloned(),
        };
        let mut failures = RestoreFailures::default();
        let mut materialized_restored = false;
        while let Some(step) = journal.steps.pop() {
            nervix_primitives::task::consume_budget().await;
            if let EntitySwapStep::Rebound(_) | EntitySwapStep::RelayTransition(_) = &step {
                materialized_restored = true;
            }
            Box::pin(self.restore_swap_step(&restore, step, &mut journal, &mut failures)).await;
        }
        if materialized_restored {
            self.bump_relay_state_epoch(domain);
            // The domain's routing is its previous published revision again: a read that waits for
            // a materialized row follows the installed revisions, and reads where the restored
            // routing places the row.
            self.announce_installed_revision(domain);
        }
        !failures.any
    }

    async fn restore_swap_step(
        &self,
        restore: &SwapRestore<'_>,
        step: EntitySwapStep,
        journal: &mut EntitySwapJournal,
        failures: &mut RestoreFailures,
    ) {
        match step {
            EntitySwapStep::StateIdentities => {
                self.install_state_identities_except(restore.previous, restore.moved_partitions);
            }
            EntitySwapStep::ParametrizerPartitions(previous) => {
                self.restore_parametrizer_partition_services(restore.domain, previous)
                    .await;
                if let Some(local_node_id) = restore.local_node_id.as_ref()
                    && let Err(error) = self
                        .install_parametrizer_partitions_except(
                            restore.domain,
                            restore.previous,
                            local_node_id,
                            restore.moved_partitions,
                        )
                        .await
                {
                    failures.any = true;
                    self.report_restore_failure(
                        restore.domain,
                        error.change_context(EntitySwapRestoreError::ParametrizerPartitions),
                    );
                }
            }
            EntitySwapStep::Ingestor(step) => {
                self.restore_ingestor_units(restore, &step.ingestor, &step.stopped, failures)
                    .await;
            }
            EntitySwapStep::Repartition(step) => {
                Box::pin(self.restore_repartition(restore, step, failures)).await;
            }
            EntitySwapStep::Rebound(step) => {
                Box::pin(self.restore_rebound_node(restore, step, failures)).await;
            }
            EntitySwapStep::RelayTransition(step) => {
                Box::pin(self.restore_placement(restore, step, failures)).await;
            }
            EntitySwapStep::EmitterStop { owner } => {
                self.restore_emitter_stop(restore, owner, failures);
            }
            EntitySwapStep::EmitterStart(step) => {
                Box::pin(self.restore_emitter_start(restore, step, journal, failures)).await;
            }
            EntitySwapStep::Reingestor(step) => {
                Box::pin(self.restore_reingestor(restore, step, failures)).await;
            }
            EntitySwapStep::Generator(step) => {
                self.restore_generator_unit(restore, step, failures).await;
            }
            EntitySwapStep::ProcessorStop(step) => {
                Box::pin(self.restore_processor_stop(restore, step, failures)).await;
            }
            EntitySwapStep::ProcessorStart(step) => {
                Box::pin(self.restore_processor_start(restore, step, journal, failures)).await;
            }
            EntitySwapStep::RelayCapacity { relay } => {
                if let Some(plan) = restore.previous.activation.relays.get(&relay) {
                    self.set_relay_capacity(restore.domain, &relay, plan.capacity);
                }
            }
            EntitySwapStep::EmitterFlush { emitter } => {
                Box::pin(self.restore_emitter_flush(restore, emitter, failures)).await;
            }
        }
    }

    fn report_restore_failure(&self, domain: &DomainName, error: Report<EntitySwapRestoreError>) {
        warn!(
            domain = domain.as_str(),
            error = %format_args!("{error:#}"),
            "a failed entity swap could not put back part of the previous execution"
        );
        self.events()
            .report_error(format!("domain '{domain}': {error:#}"));
    }

    fn restore_failed(
        &self,
        restore: &SwapRestore<'_>,
        node: &NodeRef,
        error: Report<EntitySwapRestoreError>,
        failures: &mut RestoreFailures,
    ) {
        failures.any = true;
        self.report_restore_failure(
            restore.domain,
            error.change_context(EntitySwapRestoreError::Entity { node: node.clone() }),
        );
    }

    /// Starts again the units of `ingestor` the swap stopped, with the plans of the revision before
    /// the swap. The swap started no replacement unit, so none runs to stop.
    async fn restore_ingestor_units(
        &self,
        restore: &SwapRestore<'_>,
        ingestor: &IngestorName,
        stopped: &[Unit],
        failures: &mut RestoreFailures,
    ) {
        let node = NodeRef::new(ModelKind::Ingestor, ModelName::from(ingestor));
        for unit in stopped {
            nervix_primitives::task::consume_budget().await;
            let Some(plan) = restore.previous.entrypoints.ingestor(ingestor, *unit) else {
                self.restore_failed(
                    restore,
                    &node,
                    Report::new(EntitySwapRestoreError::MissingPreviousPlan),
                    failures,
                );
                continue;
            };
            if let Err(error) = self.start_ingestor(plan).await {
                self.restore_failed(
                    restore,
                    &node,
                    error.change_context(EntitySwapRestoreError::StartPrevious),
                    failures,
                );
            }
        }
    }

    /// Hands a processor unit's replacement over, if it runs. The step that stopped the unit's
    /// previous task keeps the branches, and that step's restore starts the task again with them.
    async fn restore_processor_start(
        &self,
        restore: &SwapRestore<'_>,
        step: ReaderUnitStart,
        journal: &mut EntitySwapJournal,
        failures: &mut RestoreFailures,
    ) {
        let ReaderUnitStart { owner, inputs } = step;
        let task = self
            .inner
            .executions
            .get_mut(restore.domain)
            .and_then(|mut execution| execution.node_tasks.remove(&owner));
        if let Some(task) = task {
            match task.handoff().await {
                Ok(handoffs) => journal.keep_processor_handoffs(&owner, handoffs),
                Err(error) => self.restore_failed(
                    restore,
                    &owner.node,
                    error.change_context(EntitySwapRestoreError::ReplacementHandoff),
                    failures,
                ),
            }
        }
        self.withdraw_replacement_inputs(restore, &owner, &inputs, journal);
    }

    /// Starts a processor unit's previous task again with the branches it handed over. The task
    /// reads on through the registrations the unit had, and finds there what no task has taken.
    async fn restore_processor_stop(
        &self,
        restore: &SwapRestore<'_>,
        step: ProcessorUnitStop,
        failures: &mut RestoreFailures,
    ) {
        let ProcessorUnitStop {
            owner,
            plan,
            handoffs,
        } = step;
        if let Err(error) = self
            .start_previous_processor_unit(restore, &owner, plan, handoffs)
            .await
        {
            // A registration nothing reads through would hold its relay for good.
            self.withdraw_all_unit_inputs(restore.domain, &restore.inputs_before(&owner));
            self.restore_failed(restore, &owner.node, error, failures);
        }
    }

    /// Withdraws what only the replacement of the processor or emitter unit `owner` read, and every
    /// registration of a unit that ran no task here before the swap: none reads through one again.
    fn withdraw_replacement_inputs(
        &self,
        restore: &SwapRestore<'_>,
        owner: &NodeUnitRef,
        replacement: &UnitInputs,
        journal: &EntitySwapJournal,
    ) {
        let before = restore.inputs_before(owner);
        self.withdraw_unit_inputs(restore.domain, replacement, &before);
        if !journal.stopped_reader(owner) {
            self.withdraw_all_unit_inputs(restore.domain, &before);
        }
    }

    async fn start_previous_processor_unit(
        &self,
        restore: &SwapRestore<'_>,
        owner: &NodeUnitRef,
        plan: Option<StdArc<PublishedProcessorPlan>>,
        handoffs: Vec<ProcessorBranchHandoff>,
    ) -> error_stack::Result<(), EntitySwapRestoreError> {
        let Some(plan) = plan else {
            return Err(Report::new(EntitySwapRestoreError::MissingPreviousPlan));
        };
        let spec = &plan.source.spec;
        let held = restore
            .previous
            .nodes
            .get(&owner.node)
            .is_some_and(|node| node.is_holding_unit(owner.unit));
        let mut inputs = Vec::with_capacity(spec.input_relays.len());
        for relay in &spec.input_relays {
            let Some(services) = restore.published.relay_services.get(relay) else {
                return Err(Report::new(EntitySwapRestoreError::MissingRelayBoundary {
                    relay: relay.clone(),
                }));
            };
            // A unit that only holds keys the previous count placed in it reads nothing.
            if held {
                continue;
            }
            let readers =
                services
                    .fanout
                    .register_branch_readers(&owner.node, spec.mode, owner.unit);
            inputs.push((relay.clone(), readers));
        }
        // The task reads its retained state as soon as it starts. Its previous identity must
        // already be installed even if the journal still has other units to put back.
        self.install_state_identity_for_unit(restore.previous, &owner.node, owner.unit);
        let mut task = spawn_processor_node_runtime_with_handoffs(
            ProcessorRuntimeContext::on_course(
                self.clone(),
                restore.domain.clone(),
                self.starting_unit_course(restore.domain, owner.node.kind),
            ),
            &restore.shutdown,
            plan.template.as_ref().clone(),
            inputs,
            handoffs,
            self.inner.branch_expiration_scan_interval,
        );
        if let Some(mut execution) = self.inner.executions.get_mut(restore.domain) {
            execution.node_tasks.insert(owner.clone(), task);
            return Ok(());
        }
        task.abort_and_join().await;
        Err(Report::new(EntitySwapRestoreError::ExecutionUnavailable))
    }

    /// Stops an emitter unit's replacement, if it runs.
    async fn restore_emitter_start(
        &self,
        restore: &SwapRestore<'_>,
        step: ReaderUnitStart,
        journal: &EntitySwapJournal,
        failures: &mut RestoreFailures,
    ) {
        let ReaderUnitStart { owner, inputs } = step;
        if self
            .stop_emitter_replacement(restore, &owner, failures)
            .await
        {
            self.withdraw_replacement_inputs(restore, &owner, &inputs, journal);
        }
    }

    /// Starts an emitter unit's previous task again through the registrations it had. A replacement
    /// that did not stop still runs, and the previous task cannot come back beside it.
    fn restore_emitter_stop(
        &self,
        restore: &SwapRestore<'_>,
        owner: NodeUnitRef,
        failures: &mut RestoreFailures,
    ) {
        let replacement_runs = match self.inner.executions.get(restore.domain) {
            Some(execution) => execution.emitter_tasks.contains_key(&owner),
            None => false,
        };
        if replacement_runs {
            return;
        }
        if let Err(error) = self.start_previous_emitter_unit(restore, &owner) {
            // A registration nothing reads through would hold its relay for good.
            self.withdraw_all_unit_inputs(restore.domain, &restore.inputs_before(&owner));
            self.restore_failed(restore, &owner.node, error, failures);
        }
    }

    /// Stops the replacement task of an emitter unit, if it runs, and says whether none runs any
    /// more. A replacement that does not stop keeps running.
    async fn stop_emitter_replacement(
        &self,
        restore: &SwapRestore<'_>,
        owner: &NodeUnitRef,
        failures: &mut RestoreFailures,
    ) -> bool {
        let task = self
            .inner
            .executions
            .get_mut(restore.domain)
            .and_then(|mut execution| execution.emitter_tasks.remove(owner));
        let Some(task) = task else {
            return true;
        };
        let Err(failure) = task
            .stop(self.domain_drain_timeout(), self.graceful_task_stop())
            .await
        else {
            return true;
        };
        let (error, task) = failure.into_parts();
        if let Some(mut execution) = self.inner.executions.get_mut(restore.domain) {
            execution.emitter_tasks.insert(owner.clone(), task);
        }
        self.restore_failed(
            restore,
            &owner.node,
            error.change_context(EntitySwapRestoreError::StopReplacement),
            failures,
        );
        false
    }

    fn start_previous_emitter_unit(
        &self,
        restore: &SwapRestore<'_>,
        owner: &NodeUnitRef,
    ) -> error_stack::Result<(), EntitySwapRestoreError> {
        let name = EmitterName::from(&owner.node.identifier);
        let Some(plan) = restore.previous.emitters.emitter(&name).cloned() else {
            return Err(Report::new(EntitySwapRestoreError::MissingPreviousPlan));
        };
        let deps = self
            .emitter_task_deps(
                ExecutionBuildDeps::from_routing(
                    restore.domain,
                    &restore.published,
                    self.inner.vm_settings,
                ),
                &plan,
            )
            .change_context(EntitySwapRestoreError::StartPrevious)?;
        let mut inputs = Vec::new();
        for input in &plan.inputs {
            let Some(services) = restore.published.relay_services.get(&input.relay) else {
                return Err(Report::new(EntitySwapRestoreError::MissingRelayBoundary {
                    relay: input.relay.clone(),
                }));
            };
            inputs.extend(EmitterInput::of_relay(
                &owner.node,
                &plan,
                owner.unit,
                input,
                &services.fanout,
            ));
        }
        let endpoint_routes = match self.inner.executions.get(restore.domain) {
            Some(execution) => execution.endpoint_routes.clone(),
            None => Default::default(),
        };
        let task = self
            .spawn_emitter_task(
                EmitterTaskBuildDeps {
                    domain: restore.domain,
                    shutdown_tx: &restore.shutdown,
                    codecs: &restore.published.codecs,
                    endpoint_routes: &endpoint_routes,
                    deps,
                },
                plan.as_ref().clone(),
                owner.unit,
                inputs,
            )
            .change_context(EntitySwapRestoreError::StartPrevious)?;
        let Some(mut execution) = self.inner.executions.get_mut(restore.domain) else {
            return Err(Report::new(EntitySwapRestoreError::ExecutionUnavailable));
        };
        execution.emitter_tasks.insert(owner.clone(), task);
        Ok(())
    }

    /// Gives the running tasks of `emitter` the flush policy of the revision before the swap.
    async fn restore_emitter_flush(
        &self,
        restore: &SwapRestore<'_>,
        emitter: EmitterName,
        failures: &mut RestoreFailures,
    ) {
        let node = NodeRef::new(ModelKind::Emitter, ModelName::from(&emitter));
        let Some(plan) = restore.previous.emitters.emitter(&emitter) else {
            self.restore_failed(
                restore,
                &node,
                Report::new(EntitySwapRestoreError::MissingPreviousPlan),
                failures,
            );
            return;
        };
        let policy = plan.flush_policy.clone();
        let mut instance_policies = Vec::new();
        if let Some(execution) = self.inner.executions.get(restore.domain) {
            for (owner, task) in &execution.emitter_tasks {
                if owner.node == node {
                    instance_policies.push(task.flush_policy.clone());
                }
            }
        }
        for flush_policy in instance_policies {
            nervix_primitives::task::consume_budget().await;
            if let Err(error) =
                ScheduledEmitterTask::publish_flush_policy(&flush_policy, policy.clone())
            {
                self.restore_failed(
                    restore,
                    &node,
                    error.change_context(EntitySwapRestoreError::StartPrevious),
                    failures,
                );
            }
        }
    }

    /// Stops a reingestor's replacement, if it runs, and starts its previous tasks and entrypoints
    /// again through the registrations they had.
    async fn restore_reingestor(
        &self,
        restore: &SwapRestore<'_>,
        step: ReingestorSwap,
        failures: &mut RestoreFailures,
    ) {
        let ReingestorSwap {
            entity,
            previous_stopped,
            replacement,
        } = step;
        let before = restore.inputs_before(&NodeUnitRef::new(entity.clone(), Unit::SINGLE));
        if let Some(replacement) = &replacement {
            let (tasks, entrypoints) = match self.inner.executions.get_mut(restore.domain) {
                Some(mut execution) => (
                    execution
                        .reingestor_tasks
                        .remove(&entity)
                        .unwrap_or_default(),
                    execution
                        .parametrized_entrypoints
                        .remove(&entity.identifier)
                        .unwrap_or_default(),
                ),
                None => (Vec::new(), Vec::new()),
            };
            // The replacement started under the swap's hold on its input relays, so it reads only
            // what the task before it left, and stops once that is delivered.
            for task in tasks {
                nervix_primitives::task::consume_budget().await;
                task.stop().await;
            }
            for runtime in entrypoints {
                nervix_primitives::task::consume_budget().await;
                runtime.stop(RouteStop::Finish).await;
            }
            self.withdraw_unit_inputs(restore.domain, replacement, &before);
        }
        if !previous_stopped {
            // The stop and the start of one reingestor are two steps of the journal, and the stop is
            // put back last. Where it stopped nothing, nothing reads here again.
            if replacement.is_none() {
                self.withdraw_all_unit_inputs(restore.domain, &before);
            }
            return;
        }
        // The swap stopped the reingestor under the identity it gave the replacement, which is still
        // installed where the swap failed before its main hold.
        self.install_state_identities_of(restore.previous, &entity);
        if let Err(error) = self.start_previous_reingestor(restore, &entity) {
            // A registration nothing reads through would hold its relay for good.
            self.withdraw_all_unit_inputs(restore.domain, &before);
            self.restore_failed(restore, &entity, error, failures);
        }
    }

    fn start_previous_reingestor(
        &self,
        restore: &SwapRestore<'_>,
        entity: &NodeRef,
    ) -> error_stack::Result<(), EntitySwapRestoreError> {
        let reingestor = ReingestorName::from(&entity.identifier);
        let Some(plan) = restore
            .previous
            .entrypoints
            .reingestor(&reingestor)
            .cloned()
        else {
            return Err(Report::new(EntitySwapRestoreError::MissingPreviousPlan));
        };
        let mut inputs = Vec::with_capacity(plan.inputs.len());
        for input in &plan.inputs {
            let Some(services) = restore.published.relay_services.get(&input.relay) else {
                return Err(Report::new(EntitySwapRestoreError::MissingRelayBoundary {
                    relay: input.relay.clone(),
                }));
            };
            inputs.push(PlannedReingestorInput {
                plan: plan.clone(),
                input: input.clone(),
                receiver: services.fanout.register_reader(entity, plan.mode),
            });
        }
        let runtimes = self
            .start_reingestor_runtimes(
                ExecutionBuildDeps::from_routing(
                    restore.domain,
                    &restore.published,
                    self.inner.vm_settings,
                ),
                &restore.shutdown,
                RelayRuntimeHandles {
                    services: &restore.published.relay_services,
                },
                inputs,
            )
            .change_context(EntitySwapRestoreError::StartPrevious)?;
        let Some(mut execution) = self.inner.executions.get_mut(restore.domain) else {
            return Err(Report::new(EntitySwapRestoreError::ExecutionUnavailable));
        };
        execution
            .parametrized_entrypoints
            .extend(runtimes.parametrized_entrypoints);
        execution.reingestor_tasks.extend(runtimes.tasks);
        Ok(())
    }

    /// Ends a generator unit's replacement, if it runs, and starts the unit's previous task again.
    async fn restore_generator_unit(
        &self,
        restore: &SwapRestore<'_>,
        step: GeneratorUnitSwap,
        failures: &mut RestoreFailures,
    ) {
        let GeneratorUnitSwap {
            owner,
            previous_stopped,
            replacement_started,
        } = step;
        if replacement_started {
            let task = self
                .inner
                .executions
                .get_mut(restore.domain)
                .and_then(|mut execution| execution.generator_tasks.remove(&owner));
            if let Some(task) = task {
                task.stop().await;
            }
        }
        if !previous_stopped {
            return;
        }
        if let Err(error) = self.start_previous_generator_unit(restore, &owner) {
            self.restore_failed(restore, &owner.node, error, failures);
        }
    }

    fn start_previous_generator_unit(
        &self,
        restore: &SwapRestore<'_>,
        owner: &NodeUnitRef,
    ) -> error_stack::Result<(), EntitySwapRestoreError> {
        let name = GeneratorName::from(&owner.node.identifier);
        let Some(generator) = restore.previous.resources.generators.get(&name) else {
            return Err(Report::new(EntitySwapRestoreError::MissingPreviousPlan));
        };
        let spec = GeneratorTaskSpec::bind(
            restore.domain,
            generator,
            owner.unit,
            &restore.published.relay_services,
            &restore.published.udfs,
            self.inner.vm_settings,
        )
        .change_context(EntitySwapRestoreError::StartPrevious)?;
        let task = self
            .spawn_generator_task(restore.domain, &restore.shutdown, spec)
            .change_context(EntitySwapRestoreError::StartPrevious)?;
        let Some(mut execution) = self.inner.executions.get_mut(restore.domain) else {
            // The domain's execution is gone, so the task just started has nothing to run for.
            task.into_task().abort();
            return Err(Report::new(EntitySwapRestoreError::ExecutionUnavailable));
        };
        execution.generator_tasks.insert(owner.clone(), task);
        Ok(())
    }

    /// Puts back one rebound node: the relay units it owned, its placement and the ingestor units the
    /// rebinding stopped, in the reverse of the order the swap changed them.
    async fn restore_rebound_node(
        &self,
        restore: &SwapRestore<'_>,
        step: ReboundNodeSwap,
        failures: &mut RestoreFailures,
    ) {
        let ReboundNodeSwap {
            stopped_ingestor_units,
            stopped_owner_units,
            placement,
            started_owner_units,
        } = step;
        let entity = placement.entity.clone();
        if entity.kind == ModelKind::Relay {
            let relay = RelayName::from(&entity.identifier);
            self.release_taken_relay_units(restore, &relay, &started_owner_units);
            Box::pin(self.restore_placement(restore, placement, failures)).await;
            self.own_previous_relay_units(restore, &relay, &stopped_owner_units, failures);
            if let Some(services) = restore.published.relay_services.get(&relay) {
                RelayBoundaryServices::adopt_deferred_owner_deliveries(services);
            }
            return;
        }
        Box::pin(self.restore_placement(restore, placement, failures)).await;
        if entity.kind == ModelKind::Ingestor {
            self.restore_ingestor_units(
                restore,
                &IngestorName::from(&entity.identifier),
                &stopped_ingestor_units,
                failures,
            )
            .await;
        }
    }

    /// Puts one relay back on the services of its previous partition count.
    async fn restore_repartition(
        &self,
        restore: &SwapRestore<'_>,
        step: RelayRepartitionSwap,
        failures: &mut RestoreFailures,
    ) {
        let RelayRepartitionSwap {
            relay,
            stopped_owner_units,
            redefined,
            started_owner_units,
        } = step;
        self.release_taken_relay_units(restore, &relay, &started_owner_units);
        if redefined && let Some(plan) = restore.previous.activation.relays.get(&relay) {
            // The fan-out keeps its subscribers; it takes back the definition of the previous
            // count, which the published services still read by.
            Box::pin(self.relay_boundary_fanout_with_capacity(
                restore.domain,
                &relay,
                plan.capacity,
                RelaySubscriptionDefinition::new(plan.schema.clone(), plan.parametrization.clone()),
            ))
            .await;
        }
        self.own_previous_relay_units(restore, &relay, &stopped_owner_units, failures);
        if let Some(services) = restore.published.relay_services.get(&relay) {
            RelayBoundaryServices::adopt_deferred_owner_deliveries(services);
        }
    }

    /// Ends this node's ownership of the units of `relay` the swap took.
    fn release_taken_relay_units(
        &self,
        restore: &SwapRestore<'_>,
        relay: &RelayName,
        units: &[Unit],
    ) {
        let Some(mut execution) = self.inner.executions.get_mut(restore.domain) else {
            return;
        };
        for unit in units {
            execution
                .relay_unit_owners
                .remove(&RelayUnitRef::new(relay.clone(), *unit));
        }
    }

    /// Makes this node the owner again of the units of `relay` the swap released.
    fn own_previous_relay_units(
        &self,
        restore: &SwapRestore<'_>,
        relay: &RelayName,
        units: &[Unit],
        failures: &mut RestoreFailures,
    ) {
        if units.is_empty() {
            return;
        }
        let node = NodeRef::new(ModelKind::Relay, ModelName::from(relay));
        let Some(services) = restore.published.relay_services.get(relay) else {
            self.restore_failed(
                restore,
                &node,
                Report::new(EntitySwapRestoreError::MissingRelayBoundary {
                    relay: relay.clone(),
                }),
                failures,
            );
            return;
        };
        for unit in units {
            if !services.declares_unit(*unit) {
                continue;
            }
            let owner = match self.own_relay_unit(restore.domain, relay, *unit, services) {
                Ok(owner) => owner,
                Err(error) => {
                    self.restore_failed(
                        restore,
                        &node,
                        error.change_context(EntitySwapRestoreError::StartPrevious),
                        failures,
                    );
                    continue;
                }
            };
            if let Some(mut execution) = self.inner.executions.get_mut(restore.domain) {
                execution
                    .relay_unit_owners
                    .insert(RelayUnitRef::new(relay.clone(), *unit), owner);
            }
        }
    }

    /// Puts back the placement-derived runtime of one node: the swap's placement tasks and state
    /// tasks end, and the previous placement is built again, its state tasks taking the units the
    /// swap stopped.
    async fn restore_placement(
        &self,
        restore: &SwapRestore<'_>,
        step: PlacementSwap,
        failures: &mut RestoreFailures,
    ) {
        let relay = RelayName::from(&step.entity.identifier);
        for started in &step.started_state_tasks {
            nervix_primitives::task::consume_budget().await;
            let task = self
                .inner
                .executions
                .get_mut(restore.domain)
                .and_then(|mut execution| {
                    execution
                        .relay_state_tasks
                        .remove(&RelayUnitRef::new(relay.clone(), started.unit))
                });
            if let Some(task) = task
                && let Err(error) = task.stop(self.graceful_task_stop()).await
            {
                self.restore_failed(
                    restore,
                    &step.entity,
                    error.change_context(EntitySwapRestoreError::StopReplacement),
                    failures,
                );
            }
            let owner = NodeUnitRef::new(step.entity.clone(), started.unit);
            self.withdraw_unit_inputs(
                restore.domain,
                &started.inputs,
                &restore.inputs_before(&owner),
            );
        }
        for unit in &step.installed {
            nervix_primitives::task::consume_budget().await;
            let tasks = self
                .inner
                .executions
                .get_mut(restore.domain)
                .and_then(|mut execution| {
                    execution
                        .placement_tasks
                        .remove(&NodeUnitRef::new(step.entity.clone(), *unit))
                });
            if let Some(tasks) = tasks {
                tasks.abort().await;
            }
        }
        if !step.replaced_previous() {
            return;
        }
        if let Err(error) = self.rebuild_previous_placement(restore, &step) {
            // A registration nothing reads through would hold the relay for good.
            for unit in &step.stopped_state_tasks {
                let owner = NodeUnitRef::new(step.entity.clone(), *unit);
                self.withdraw_all_unit_inputs(restore.domain, &restore.inputs_before(&owner));
            }
            self.restore_failed(restore, &step.entity, error, failures);
        }
    }

    fn rebuild_previous_placement(
        &self,
        restore: &SwapRestore<'_>,
        step: &PlacementSwap,
    ) -> error_stack::Result<(), EntitySwapRestoreError> {
        let Some(local_node_id) = restore.local_node_id.as_ref() else {
            return Ok(());
        };
        let Some(previous_node) = restore.previous.nodes.get(&step.entity) else {
            return Err(Report::new(EntitySwapRestoreError::MissingPreviousPlan));
        };
        // Binding a unit's domain offsets to their previous roles hands a unit that kept running
        // here the originator of that binding, as the swap's own binding did.
        let mut placement = self
            .build_scheduled_node_placement(
                restore.domain,
                &restore.shutdown,
                previous_node,
                local_node_id,
                PlacedNodeState::of(previous_node, restore.previous),
                step.units.as_ref(),
            )
            .change_context(EntitySwapRestoreError::BuildPlacement)?;
        let relay = RelayName::from(&step.entity.identifier);
        let mut state_tasks = Vec::with_capacity(step.stopped_state_tasks.len());
        for unit in step.stopped_state_tasks.iter().copied() {
            let Some(state) = placement.materialized_states.remove(&unit) else {
                return Err(Report::new(
                    EntitySwapRestoreError::MissingMaterializedState,
                ));
            };
            let (Some(services), Some(plan)) = (
                restore.published.relay_services.get(&relay),
                restore.previous.activation.relays.get(&relay),
            ) else {
                return Err(Report::new(EntitySwapRestoreError::MissingRelayBoundary {
                    relay: relay.clone(),
                }));
            };
            let receiver = if previous_node.is_holding_unit(unit) {
                services.fanout.dormant_fan_in()
            } else {
                services
                    .fanout
                    .register_unit_reader(&step.entity, AckMode::Detached, unit)
            };
            let task = self.spawn_relay_state_task(
                restore.domain,
                RelayStateTaskSpec {
                    relay: relay.clone(),
                    unit,
                    partitioning: services.partitioning,
                    state,
                    parametrizer: plan.parametrization.parametrizer().cloned(),
                    receiver,
                    transition: UnitPartitionTransition::of(previous_node, unit),
                    parked_capacity: services.capacity().get(),
                },
            );
            state_tasks.push((RelayUnitRef::new(relay.clone(), unit), task));
        }
        let Some(mut execution) = self.inner.executions.get_mut(restore.domain) else {
            return Err(Report::new(EntitySwapRestoreError::ExecutionUnavailable));
        };
        execution.placement_tasks.extend(
            placement
                .tasks
                .into_iter()
                .map(|(unit, tasks)| (NodeUnitRef::new(step.entity.clone(), unit), tasks)),
        );
        execution.relay_state_tasks.extend(state_tasks);
        Ok(())
    }
}
