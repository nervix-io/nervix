//! The parts a processor unit keeps in its branches.
//!
//! Layer: data plane.
//!
//! - **Owns.** Reaching, installing and ending one processor unit's part of each branch, the single
//!   part of an unparametrized processor, and the unit's branch lifecycle.
//! - **Depends on.** The parametrizer partition's view on this node, whose entries hold the parts.
//! - **Must not know.** How a branch's task runs, or how the partition decides.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::{
    parametrizer_partition::{
        BeginPartBuild, BranchParts, BranchTableView, FollowedPartition, NodePart, PartBuildGuard,
    },
    processor_branch_activity::{BranchActivity, LatestInput, LifecycleRevision},
    processor_partition_moves::{ProcessorBranchPart, ProcessorBranchSlot},
    *,
};

/// Outcome of reserving the exclusive right to build this processor unit's part of one branch.
pub(super) enum BeginProcessorBuild {
    /// This caller exclusively owns building the part; call [`ProcessorParts::finish_building`]
    /// once built.
    Claimed(PartBuildGuard),
    /// Another task of this unit is already building the part; await the token for it to finish.
    InProgress(Arc<CancellationToken>),
    /// This unit already holds an installed part for the key.
    AlreadyHeld,
    /// No partition container can hold the key.
    Unavailable,
}

/// How one processor unit reaches its parts. It keeps no branch: a branch's part is found through
/// the partition's view, and unparametrized work has one part that belongs to no branch.
pub(super) struct ProcessorParts {
    node: NodeRef,
    held: HeldProcessorParts,
    /// The revision of the unit's branch lifecycle, which its replicas order snapshots by. It
    /// advances whenever a branch enters or leaves the unit or takes input, which each branch's own
    /// task counts.
    revision: LifecycleRevision,
    /// Changes only when branch lifetimes enter the unit: once for each part it installs in a
    /// lifetime it did not hold, and once for each pass beside its loop that created parts. A
    /// branch that leaves, accepts input or keeps its lifetime leaves it as it is, so an owner that
    /// kept an earlier value knows whether a branch appeared since.
    appearances: u64,
}

enum HeldProcessorParts {
    Unparametrized(BranchParts),
    Parametrized {
        partition: FollowedPartition,
        /// The view whose decisions this unit has followed.
        followed: StdArc<BranchTableView>,
    },
}

/// The branches one pass of the unit visits. It shares the view, so a pass may change the unit's
/// parts, or wait, between two branches.
pub(super) enum ProcessorBranchesRead {
    Unparametrized(BranchParts),
    Parametrized(Option<StdArc<BranchTableView>>),
}

/// What one pass reads of one branch the unit holds a part of.
pub(super) struct HeldBranch {
    pub(super) key: Option<BranchKey>,
    pub(super) incarnation: u64,
    pub(super) last_activity: Timestamp,
    pub(super) claimed_in: Option<nervix_models::PartitionEpochNumber>,
    pub(super) slot: Arc<ProcessorBranchSlot>,
}

/// The unit's part of one branch, as a batch that waits for the branch finds it.
pub(super) struct ProcessorPart {
    pub(super) incarnation: u64,
    pub(super) slot: Arc<ProcessorBranchSlot>,
    pub(super) activity: Arc<BranchActivity>,
    /// Whether an earlier lifetime of the key still holds this unit's part, whose batches run first.
    pub(super) follows_earlier: bool,
}

impl HeldProcessorParts {
    /// The parts of a unit that has followed no decision of `partition` yet.
    fn following(partition: FollowedPartition) -> Self {
        Self::Parametrized {
            partition,
            followed: StdArc::new(BranchTableView::unfollowed()),
        }
    }
}

impl ProcessorParts {
    pub(super) fn new(runtime: &Runtime, domain: &DomainName, template: &BranchTemplate) -> Self {
        let held = match template.parametrizer.as_ref() {
            Some(parametrizer) => HeldProcessorParts::following(FollowedPartition::new(
                runtime,
                domain,
                parametrizer,
                template.owner.unit,
            )),
            None => HeldProcessorParts::Unparametrized(BranchParts::new(0, None)),
        };
        Self {
            node: template.owner.node.clone(),
            held,
            revision: LifecycleRevision::begin(),
            appearances: 0,
        }
    }

    /// The container in which this unit holds its part of `key`'s branch, in whichever incarnation.
    fn holding(&self, key: &Option<BranchKey>) -> Option<BranchParts> {
        match (&self.held, key) {
            (HeldProcessorParts::Unparametrized(parts), None) => parts.holding(&self.node),
            (HeldProcessorParts::Parametrized { partition, .. }, Some(key)) => {
                partition.current()?.parts(key)?.holding(&self.node)
            }
            (HeldProcessorParts::Unparametrized(_), Some(_))
            | (HeldProcessorParts::Parametrized { .. }, None) => None,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the processor unit's synchronous visit of its own branch part")
    )]
    fn with_held<T>(
        &self,
        key: &Option<BranchKey>,
        visit: impl FnOnce(&BranchParts, &mut ProcessorBranchPart) -> T,
    ) -> Option<T> {
        let parts = self.holding(key)?;
        parts.with_part(&self.node, |part| {
            part.map(|part| visit(&parts, part.processor()))
        })
    }

    /// Wait until the partition decided something this unit has not followed.
    pub(super) async fn changed(&mut self) {
        match &mut self.held {
            HeldProcessorParts::Unparametrized(_) => std::future::pending().await,
            HeldProcessorParts::Parametrized { partition, .. } => partition.changed().await,
        }
    }

    /// The decisions the partition published since the unit last took them, or nothing when there
    /// is none. The unit counts them as followed from here on.
    pub(super) fn take_decisions(&mut self) -> Option<FollowedDecisions> {
        let HeldProcessorParts::Parametrized {
            partition,
            followed,
        } = &mut self.held
        else {
            return None;
        };
        let view = partition.view()?;
        if StdArc::ptr_eq(&view, followed) {
            return None;
        }
        let previous = std::mem::replace(followed, view.clone());
        Some(FollowedDecisions {
            previous,
            view,
            revision: self.revision.clone(),
        })
    }

    /// Let the next pass visit `key` again, whose last part here has ended.
    pub(super) fn follow_again(&mut self, key: &Option<BranchKey>) {
        if let (HeldProcessorParts::Parametrized { followed, .. }, Some(key)) =
            (&mut self.held, key)
        {
            *followed = StdArc::new(followed.without(key));
        }
    }

    /// Record that branches entered the unit beside its loop, the latest in the lifetime `latest`.
    /// Its replicas must see them under a later revision of its lifecycle than that lifetime, which
    /// a later handoff checks before it restores them.
    pub(super) fn branches_appeared(&mut self, latest: u64) {
        self.revision.advance_past(latest);
        self.count_appearance();
    }

    fn count_appearance(&mut self) {
        self.appearances = self
            .appearances
            .checked_add(1)
            .assured("a unit begins fewer than 2^64 branch lifetimes");
    }

    /// Changes whenever branch lifetimes entered the unit since an earlier value, and only then.
    pub(super) fn appearances(&self) -> u64 {
        self.appearances
    }

    /// The revision of the lifecycle the unit's branches form now. A lifecycle reads it before it
    /// reads the branches.
    pub(super) fn version(&self) -> u64 {
        self.revision.current()
    }

    /// Goes on from `revision`, that of the stored lifecycle the unit restored its branches from,
    /// before any of them takes input.
    pub(super) fn go_on_from(&mut self, revision: u64) {
        self.revision.go_on_from(revision);
    }

    /// Asks for a lifecycle stored from here on, although no branch changed, and answers the
    /// revision by which such a one is known.
    pub(super) fn advance_version(&mut self) -> u64 {
        self.revision.advance()
    }

    /// The slot of one branch, without refreshing its activity.
    pub(super) fn get(&self, key: &Option<BranchKey>) -> Option<Arc<ProcessorBranchSlot>> {
        self.with_held(key, |_, part| part.slot.clone())
    }

    /// The unit's part of `key`'s branch, in whichever lifetime it holds one.
    pub(super) fn part(&self, key: &Option<BranchKey>) -> Option<ProcessorPart> {
        let parts = self.holding(key)?;
        let incarnation = parts.incarnation();
        // Read before the visit below, which holds the container's lock.
        let follows_earlier = parts.earlier_holding(&self.node).is_some();
        parts.with_part(&self.node, |part| {
            let part = part?.processor();
            Some(ProcessorPart {
                incarnation,
                slot: part.slot.clone(),
                activity: part.activity.clone(),
                follows_earlier,
            })
        })
    }

    pub(super) fn contains_key(&self, key: &Option<BranchKey>) -> bool {
        self.holding(key).is_some()
    }

    pub(super) fn incarnation_of(&self, key: &Option<BranchKey>) -> Option<u64> {
        self.holding(key).map(|parts| parts.incarnation())
    }

    /// Whether the owner that decides about this unit's partition now began without the branch the
    /// unit holds for `key`, although the branch had begun by then.
    pub(super) fn owner_began_without(&self, key: &Option<BranchKey>) -> bool {
        let HeldProcessorParts::Parametrized { partition, .. } = &self.held else {
            return false;
        };
        let Some(view) = partition.current() else {
            return false;
        };
        let held = self.with_held(key, |parts, part| {
            (parts.incarnation(), part.activity.clone())
        });
        let Some((incarnation, activity)) = held else {
            return false;
        };
        view.began_without(incarnation, activity.latest().at)
    }

    /// The partition epoch in which this unit last took `key`'s branch over from another unit.
    pub(super) fn claimed_in_of(
        &self,
        key: &Option<BranchKey>,
    ) -> Option<nervix_models::PartitionEpochNumber> {
        self.with_held(key, |_, part| part.claimed_in).flatten()
    }

    /// The record of the latest input the branch took here, which the branch's own task keeps.
    #[cfg(test)]
    pub(super) fn activity(&self, key: &Option<BranchKey>) -> Option<Arc<BranchActivity>> {
        self.with_held(key, |_, part| part.activity.clone())
    }

    /// Counts the branch as active at `at`, although it took no input.
    pub(super) fn touch(&mut self, key: &Option<BranchKey>, at: Timestamp) {
        if let Some(activity) = self.with_held(key, |_, part| part.activity.clone()) {
            activity.touch(at);
        }
    }

    /// Keep the inherited origin the branch's latest batch carried with its key, unless the
    /// stored key already carries a newer partition epoch's origin.
    pub(super) fn follow_origin(&mut self, key: &Option<BranchKey>) {
        if let Some(activity) = self.with_held(key, |_, part| part.activity.clone()) {
            activity.follow_origin(key);
        }
    }

    /// Reserve the exclusive right to build this unit's part of `key` in `incarnation`, preventing
    /// a concurrent pass over the partition's decisions and a branch's first batch from opening
    /// the same retained state at once.
    pub(super) fn begin_building(
        &mut self,
        key: &Option<BranchKey>,
        incarnation: u64,
    ) -> BeginProcessorBuild {
        let parts = match (&mut self.held, key) {
            (HeldProcessorParts::Unparametrized(parts), None) => {
                if parts.incarnation() != incarnation {
                    *parts = BranchParts::new(incarnation, None);
                }
                parts.clone()
            }
            (HeldProcessorParts::Parametrized { partition, .. }, Some(key)) => {
                let Some(parts) = partition.hold(key, incarnation) else {
                    return BeginProcessorBuild::Unavailable;
                };
                parts
            }
            (HeldProcessorParts::Unparametrized(_), Some(_))
            | (HeldProcessorParts::Parametrized { .. }, None) => {
                return BeginProcessorBuild::Unavailable;
            }
        };
        match parts.begin_building(&self.node) {
            BeginPartBuild::Claimed(guard) => BeginProcessorBuild::Claimed(guard),
            BeginPartBuild::InProgress(done) => BeginProcessorBuild::InProgress(done),
            BeginPartBuild::AlreadyHeld => BeginProcessorBuild::AlreadyHeld,
        }
    }

    /// Install the branch built under `guard`, recording a lifecycle change that covers
    /// `incarnation`.
    pub(super) fn finish_building(
        &mut self,
        guard: PartBuildGuard,
        key: &Option<BranchKey>,
        incarnation: u64,
        last_activity: Timestamp,
        slot: ProcessorBranchSlot,
    ) -> Arc<ProcessorBranchSlot> {
        let slot = Arc::new(slot);
        let part = ProcessorBranchPart {
            slot: slot.clone(),
            activity: BranchActivity::begin(key.clone(), last_activity, &self.revision),
            claimed_in: None,
        };
        guard.finish(NodePart::Processor(part));
        self.count_appearance();
        self.revision.advance_past(incarnation);
        slot
    }

    /// Drop an empty undecided entry left behind when a build failed before installing a part.
    pub(super) fn release_unbuilt(&self, key: &Option<BranchKey>) {
        if let (HeldProcessorParts::Parametrized { partition, .. }, Some(key)) = (&self.held, key) {
            partition.release_removed(key);
        }
    }

    /// Put `slot` in place of the branch's slot. Its lifetime and activity are unchanged, so the
    /// unit's lifecycle revision is too.
    pub(super) fn replace_slot(&self, key: &Option<BranchKey>, slot: Arc<ProcessorBranchSlot>) {
        self.with_held(key, |_, part| part.slot = slot);
    }

    /// Whether this unit's partition view currently holds parts of at least one branch without an
    /// owner decision.
    pub(super) fn has_undecided(&self) -> bool {
        match &self.held {
            HeldProcessorParts::Unparametrized(_) => false,
            HeldProcessorParts::Parametrized { partition, .. } => {
                partition.current().is_some_and(|view| view.has_undecided())
            }
        }
    }

    /// The container that keeps the unit's part of `key`'s branch in the lifetime `incarnation`. A
    /// branch the partition's view does not name, because the owner's table has not reached this
    /// node or the key belongs to another partition by now, is held without a decision until the
    /// unit ends it.
    fn container(&mut self, key: &Option<BranchKey>, incarnation: u64) -> Option<BranchParts> {
        match (&mut self.held, key) {
            (HeldProcessorParts::Unparametrized(parts), None) => {
                // Unparametrized work runs once outside any branch; each new lifetime of its one
                // part takes a container of its own.
                if parts.incarnation() != incarnation {
                    *parts = BranchParts::new(incarnation, None);
                }
                Some(parts.clone())
            }
            (HeldProcessorParts::Parametrized { partition, .. }, Some(key)) => {
                partition.hold(key, incarnation)
            }
            (HeldProcessorParts::Unparametrized(_), Some(_))
            | (HeldProcessorParts::Parametrized { .. }, None) => None,
        }
    }

    /// Install the unit's part of `key`'s branch in the lifetime `incarnation`, in place of the one
    /// it holds in that lifetime.
    #[cfg(test)]
    pub(super) fn install(
        &mut self,
        key: &Option<BranchKey>,
        incarnation: u64,
        last_activity: Timestamp,
        slot: ProcessorBranchSlot,
    ) -> Option<Arc<ProcessorBranchSlot>> {
        self.install_claimed(key, incarnation, last_activity, None, slot)
    }

    /// Install the unit's part of `key`'s branch in `incarnation`, recording `claimed_in` when
    /// another unit handed the branch over in that partition epoch.
    pub(super) fn install_claimed(
        &mut self,
        key: &Option<BranchKey>,
        incarnation: u64,
        last_activity: Timestamp,
        claimed_in: Option<nervix_models::PartitionEpochNumber>,
        slot: ProcessorBranchSlot,
    ) -> Option<Arc<ProcessorBranchSlot>> {
        let enters = self.incarnation_of(key) != Some(incarnation);
        let parts = self.container(key, incarnation)?;
        let slot = Arc::new(slot);
        let part = ProcessorBranchPart {
            slot: slot.clone(),
            activity: BranchActivity::begin(key.clone(), last_activity, &self.revision),
            claimed_in,
        };
        drop(parts.install(&self.node, NodePart::Processor(part)));
        if enters {
            self.count_appearance();
        }
        Some(slot)
    }

    /// End the unit's part of the branch and answer its slot. A branch the partition removed
    /// leaves the view with its last part.
    pub(super) fn remove(&mut self, key: &Option<BranchKey>) -> Option<Arc<ProcessorBranchSlot>> {
        let parts = self.holding(key)?;
        let part = parts.take(&self.node);
        if let (HeldProcessorParts::Parametrized { partition, .. }, Some(key)) = (&self.held, key) {
            partition.release_removed(key);
        }
        self.revision.advance();
        match part {
            Some(NodePart::Processor(part)) => Some(part.slot),
            Some(NodePart::Generator(_) | NodePart::Relay(_)) | None => None,
        }
    }

    /// The branches the unit may hold a part of now, for one pass over them.
    pub(super) fn read(&self) -> ProcessorBranchesRead {
        match &self.held {
            HeldProcessorParts::Unparametrized(parts) => {
                ProcessorBranchesRead::Unparametrized(parts.clone())
            }
            HeldProcessorParts::Parametrized { partition, .. } => {
                ProcessorBranchesRead::Parametrized(partition.current())
            }
        }
    }

    pub(super) fn node(&self) -> &NodeRef {
        &self.node
    }

    /// The lifetime the next unparametrized branch takes: the revision its entry gives the unit's
    /// lifecycle, which nothing else advances while the one branch is away. A parametrized branch
    /// takes the lifetime its partition decided.
    pub(super) fn next_lifetime(&self) -> u64 {
        self.revision
            .current()
            .checked_add(1)
            .assured("a unit changes its branch lifecycle fewer than 2^64 times")
    }

    /// Install the part of a branch that entered the unit, which is a lifecycle change its
    /// replicas must see under a later revision than the branch's own lifetime.
    pub(super) fn install_changed(
        &mut self,
        key: &Option<BranchKey>,
        incarnation: u64,
        last_activity: Timestamp,
        slot: ProcessorBranchSlot,
    ) -> Option<Arc<ProcessorBranchSlot>> {
        self.install_changed_claimed(key, incarnation, last_activity, None, slot)
    }

    /// Install the part of a branch that entered or resumed in the unit with `claimed_in`, as a
    /// lifecycle change its replicas must see under a later revision than the branch's lifetime.
    pub(super) fn install_changed_claimed(
        &mut self,
        key: &Option<BranchKey>,
        incarnation: u64,
        last_activity: Timestamp,
        claimed_in: Option<nervix_models::PartitionEpochNumber>,
        slot: ProcessorBranchSlot,
    ) -> Option<Arc<ProcessorBranchSlot>> {
        let slot = self.install_claimed(key, incarnation, last_activity, claimed_in, slot)?;
        self.revision.advance_past(incarnation);
        Some(slot)
    }
}

impl ProcessorParts {
    /// What the unit's lifecycle records about `branch`'s WASM guest state: the generation its
    /// running or released branch of a WASM processor runs, which a replica holds the branch's
    /// copies against. A branch whose task is changing records none, and nothing is judged against
    /// it.
    fn lifecycle_wasm_record(&self, branch: &HeldBranch) -> nervix_models::BranchWasmStates {
        let mut record = nervix_models::BranchWasmStates::none();
        if let Some(generation) = branch.slot.wasm_generation() {
            record.begin_generation(self.node.identifier.clone(), generation);
        }
        record
    }

    /// Every branch this unit holds, ordered least recently active first and by key identity on a
    /// tie, so lifecycle entries and their claimed-copy indices match.
    fn sorted_held(&self) -> Vec<HeldBranch> {
        let read = self.read();
        let mut branches = read.held(&self.node).collect::<Vec<_>>();
        branches.sort_by(|left, right| {
            left.last_activity
                .cmp(&right.last_activity)
                .then_with(|| BranchKey::canonical_order(&left.key, &right.key))
        });
        branches
    }
}

impl BranchLifecycle for ProcessorParts {
    fn version(&self) -> u64 {
        self.revision.current()
    }

    fn snapshot_entries(&self) -> Vec<BranchSnapshotEntry<Option<BranchKey>>> {
        self.sorted_held()
            .into_iter()
            .map(|branch| BranchSnapshotEntry {
                wasm: self.lifecycle_wasm_record(&branch),
                key: branch.key,
                last_ingestion: branch.last_activity,
                incarnation: branch.incarnation,
                claimed_in: branch.claimed_in,
            })
            .collect()
    }

    fn stored_transition(&self, epoch: nervix_models::PartitionEpochNumber) -> StoredTransition {
        let branches = self.sorted_held();
        StoredTransition::with_claimed(
            epoch,
            branches.iter().map(|branch| branch.slot.claimed_copy()),
        )
    }
}

impl Drop for ProcessorParts {
    /// The unit's parts end with it, however its task ends, so that no branch keeps a part nothing
    /// supervises.
    fn drop(&mut self) {
        let read = self.read();
        for branch in read.held(&self.node.clone()) {
            drop(self.remove(&branch.key));
        }
    }
}

impl ProcessorBranchesRead {
    /// Every branch in which `node` holds a part.
    pub(super) fn held<'a>(&'a self, node: &'a NodeRef) -> impl Iterator<Item = HeldBranch> + 'a {
        let (single, view) = match self {
            Self::Unparametrized(parts) => (Some(parts.clone()), None),
            Self::Parametrized(view) => (None, view.as_ref()),
        };
        let branches = view
            .into_iter()
            .flat_map(|view| view.branches.held_parts().cloned());
        single.into_iter().chain(branches).filter_map(|parts| {
            let parts = parts.holding(node)?;
            let (slot, activity, claimed_in) = parts.with_part(node, |part| {
                let part = part?.processor();
                Some((part.slot.clone(), part.activity.clone(), part.claimed_in))
            })?;
            let LatestInput { key, at } = activity.latest();
            Some(HeldBranch {
                key,
                incarnation: parts.incarnation(),
                last_activity: at,
                claimed_in,
                slot,
            })
        })
    }
}

#[cfg(test)]
impl ProcessorParts {
    /// The parts of `owner` over `parametrizer`'s partition on this test node.
    pub(super) fn over_named_partition(
        runtime: &Runtime,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        owner: &NodeUnitRef,
    ) -> Self {
        Self {
            node: owner.node.clone(),
            held: HeldProcessorParts::following(FollowedPartition::new(
                runtime,
                domain,
                parametrizer,
                owner.unit,
            )),
            revision: LifecycleRevision::begin(),
            appearances: 0,
        }
    }

    /// The parts of `owner` over the test partition of this node, installing one without a table
    /// when the test has not installed one for the unit already.
    pub(super) fn over_test_partition(
        runtime: &Runtime,
        domain: &DomainName,
        owner: &NodeUnitRef,
    ) -> Self {
        let parametrizer = named::<ParametrizerName>("by_tenant");
        if runtime
            .branch_partition_changes(domain, &parametrizer, owner.unit)
            .is_none()
        {
            let node = named::<ClusterNodeName>("node-1");
            runtime.install_test_branch_partition_without_table(
                domain,
                &parametrizer,
                owner.unit,
                node,
            );
        }
        Self::over_named_partition(runtime, domain, &parametrizer, owner)
    }

    /// The slot of every branch the unit holds.
    pub(super) fn slots(&self) -> Vec<Arc<ProcessorBranchSlot>> {
        let read = self.read();
        read.held(&self.node).map(|branch| branch.slot).collect()
    }

    /// Install a branch as a restore does, under the lifetime and activity it had.
    pub(super) fn restored(
        &mut self,
        key: Option<BranchKey>,
        last_activity: Timestamp,
        incarnation: u64,
        slot: ProcessorBranchSlot,
    ) {
        self.install(&key, incarnation, last_activity, slot)
            .assured("the test partition holds every branch a test installs");
    }
}
