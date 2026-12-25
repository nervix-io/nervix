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
    parametrizer_partition::{BranchParts, BranchTableView, FollowedPartition, NodePart},
    processor_branch_activity::{BranchActivity, LatestInput, LifecycleRevision},
    processor_partition_moves::{ProcessorBranchPart, ProcessorBranchSlot},
    *,
};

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

/// What became of a branch that a waiting batch opened.
pub(super) enum BranchEntry {
    /// The branch entered the unit.
    Entered,
    /// The pass over the partition's decisions created it first.
    HeldAlready,
}

impl HeldProcessorParts {
    /// The parts of a unit that has followed no decision of `partition` yet.
    fn following(partition: FollowedPartition) -> Self {
        Self::Parametrized {
            partition,
            followed: StdArc::new(BranchTableView::default()),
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

    /// The record of the latest input the branch took here, which the branch's own task keeps.
    #[cfg(test)]
    pub(super) fn activity(&self, key: &Option<BranchKey>) -> Option<Arc<BranchActivity>> {
        self.with_held(key, |_, part| part.activity.clone())
    }

    /// Counts the branch as active at `at`, although it took no input.
    pub(super) fn touch(&mut self, key: &Option<BranchKey>, at: Timestamp) {
        self.with_held(key, |_, part| part.activity.touch(at));
    }

    /// Put `slot` in place of the branch's slot. Its lifetime and activity are unchanged, so the
    /// unit's lifecycle revision is too.
    pub(super) fn replace_slot(&self, key: &Option<BranchKey>, slot: Arc<ProcessorBranchSlot>) {
        self.with_held(key, |_, part| part.slot = slot);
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
    pub(super) fn install(
        &mut self,
        key: &Option<BranchKey>,
        incarnation: u64,
        last_activity: Timestamp,
        slot: ProcessorBranchSlot,
    ) -> Option<Arc<ProcessorBranchSlot>> {
        let enters = self.incarnation_of(key) != Some(incarnation);
        let parts = self.container(key, incarnation)?;
        let slot = Arc::new(slot);
        let part = ProcessorBranchPart {
            slot: slot.clone(),
            activity: BranchActivity::begin(key.clone(), last_activity, &self.revision),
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

    /// The lifetime a branch starts in when the unit starts it anew: the one its partition decided,
    /// or nothing when the partition no longer holds the branch.
    pub(super) fn decided_lifetime(&self, key: &Option<BranchKey>) -> Option<u64> {
        match (&self.held, key) {
            (HeldProcessorParts::Unparametrized(_), _) => Some(self.next_lifetime()),
            (HeldProcessorParts::Parametrized { partition, .. }, Some(key)) => {
                let view = partition.current()?;
                let entry = view.entry(key)?;
                Some(entry.incarnation)
            }
            (HeldProcessorParts::Parametrized { .. }, None) => None,
        }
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
        let slot = self.install(key, incarnation, last_activity, slot)?;
        self.revision.advance_past(incarnation);
        Some(slot)
    }

    /// Install the part of a branch that a waiting batch opened at `at`, unless the pass over the
    /// partition's decisions, which runs beside the opening, installed one first. `begin` starts the
    /// branch, and runs only when its part enters the unit.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "starts the one task of the branch that enters, under the \
                                   branch's bounded lock")
    )]
    pub(super) fn install_appeared(
        &mut self,
        key: &Option<BranchKey>,
        incarnation: u64,
        at: Timestamp,
        begin: impl FnOnce() -> ProcessorBranchSlot,
    ) -> Option<BranchEntry> {
        // The pass can also have created a later lifetime of the key, which then takes the key's input.
        if self.contains_key(key) {
            return Some(BranchEntry::HeldAlready);
        }
        let parts = self.container(key, incarnation)?;
        let activity = BranchActivity::begin(key.clone(), at, &self.revision);
        let mut entry = BranchEntry::HeldAlready;
        parts.with_part_or_install(
            &self.node,
            || {
                entry = BranchEntry::Entered;
                NodePart::Processor(ProcessorBranchPart {
                    slot: Arc::new(begin()),
                    activity,
                })
            },
            |_| (),
        );
        if let BranchEntry::Entered = entry {
            self.count_appearance();
            self.revision.advance_past(incarnation);
        }
        Some(entry)
    }
}

impl ProcessorParts {
    /// What the unit's lifecycle records about `branch`'s WASM guest state: the generation its
    /// running branch of a WASM processor runs, which a replica holds the branch's copies against.
    /// A branch whose task is changing or was released records none, and nothing is judged
    /// against it.
    fn lifecycle_wasm_record(&self, branch: &HeldBranch) -> nervix_models::BranchWasmStates {
        let mut record = nervix_models::BranchWasmStates::none();
        if let Some(generation) = branch.slot.live().and_then(|task| task.wasm_generation) {
            record.begin_generation(self.node.identifier.clone(), generation);
        }
        record
    }
}

impl BranchLifecycle for ProcessorParts {
    fn version(&self) -> u64 {
        self.revision.current()
    }

    fn snapshot_entries(&self) -> Vec<BranchSnapshotEntry<Option<BranchKey>>> {
        let read = self.read();
        let mut entries = read
            .held(&self.node)
            .map(|branch| BranchSnapshotEntry {
                wasm: self.lifecycle_wasm_record(&branch),
                key: branch.key,
                last_ingestion: branch.last_activity,
                incarnation: branch.incarnation,
            })
            .collect::<Vec<_>>();
        entries.sort_by(|left, right| {
            left.last_ingestion
                .cmp(&right.last_ingestion)
                .then_with(|| BranchKey::canonical_order(&left.key, &right.key))
        });
        entries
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
            .flat_map(|view| view.branches.values().map(|entry| entry.parts().clone()));
        single.into_iter().chain(branches).filter_map(|parts| {
            let parts = parts.holding(node)?;
            parts.with_part(node, |part| {
                let part = part?.processor();
                let LatestInput { key, at } = part.activity.latest();
                Some(HeldBranch {
                    key,
                    incarnation: parts.incarnation(),
                    last_activity: at,
                    slot: part.slot.clone(),
                })
            })
        })
    }
}

#[cfg(test)]
impl ProcessorParts {
    /// The parts of `owner` over a partition of this test node that no owner has published a table
    /// for, so a test installs each branch it needs itself.
    pub(super) fn over_test_partition(
        runtime: &Runtime,
        domain: &DomainName,
        owner: &NodeUnitRef,
    ) -> Self {
        runtime.install_test_branch_partition_without_table(
            domain,
            &named::<ParametrizerName>("by_tenant"),
            owner.unit,
            named::<ClusterNodeName>("node-1"),
        );
        Self::following_test_partition(runtime, domain, owner)
    }

    /// The parts of `owner` over the partition of `by_tenant` that a test installed on this node
    /// before.
    pub(super) fn following_test_partition(
        runtime: &Runtime,
        domain: &DomainName,
        owner: &NodeUnitRef,
    ) -> Self {
        let parametrizer = named::<ParametrizerName>("by_tenant");
        Self {
            node: owner.node.clone(),
            held: HeldProcessorParts::following(FollowedPartition::new(
                runtime,
                domain,
                &parametrizer,
                owner.unit,
            )),
            revision: LifecycleRevision::begin(),
            appearances: 0,
        }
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
