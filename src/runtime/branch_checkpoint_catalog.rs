//! The newest checkpoint revision of every branch state one node owns for one branch-keyed entity.
//!
//! Layer: data plane.
//! - **Owns.** Each owned branch state's newest replicable revision, the one it started from and
//!   whether the owner waits for its replicas to confirm it, the order in which those revisions
//!   changed and branch states went away, the cursor a replica resumes from, and the registrations
//!   that keep a replaced branch state from changing its successor's entry.
//! - **Depends on.** Typed branch keys, runtime-state identities, the copies that claims store,
//!   persistent maps and the primitive publication boundary.
//! - **Must not know.** What a checkpoint holds, how it is persisted, announced, fetched or
//!   installed, schedules, the interconnect, or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{
    num::NonZeroU64,
    ops::Bound::{Excluded, Unbounded},
};

use imbl::{GenericHashMap, GenericOrdMap, shared_ptr::DefaultSharedPtr};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{BranchCheckpointCursor, RuntimeState};
use nervix_models::CheckpointRevision;
use nervix_primitives::{
    publication::ArcSwap,
    sync::{Arc, Notify, StdArc, watch},
};

use super::{BranchKey, ClaimedCopy, branch_key::BranchKeyPageBudget};

/// The entries of one catalog, by branch. Unparametrized work is the absent key. A persistent map shares
/// its structure with the catalog it was derived from, so a change copies only the path to the
/// branch it changes.
type Entries =
    GenericHashMap<Option<BranchKey>, CatalogEntry, ahash::RandomState, DefaultSharedPtr>;

/// Branches by the sequence of the change that concerns them.
type ChangeOrder = GenericOrdMap<u64, Option<BranchKey>, DefaultSharedPtr>;

/// The newest checkpoint revision of every branch state this node owns for one branch-keyed
/// entity, so a replica learns which of those checkpoints it lags on with one read, however many
/// branches the entity has.
///
/// Each branch state registers when it is created, records every revision it publishes for its
/// replicas, and removes its entry when it goes away. A replica reads what changed after the cursor
/// the previous read returned, and a read that finds nothing changed costs no work per branch.
#[derive(Debug, Clone)]
pub(super) struct BranchCheckpointCatalog {
    shared: Arc<CatalogShared>,
}

/// What every handle of one catalog shares.
#[derive(Debug)]
struct CatalogShared {
    /// Replaced whole, so a reader keeps the catalog it loaded without holding anything, and a
    /// change never waits for a reader.
    published: ArcSwap<CatalogState>,
    /// Signals every change of the catalog, and what else the owner offers its replicas together with
    /// these changes, to the task that makes these offers. A signal that arrives while that task is
    /// busy is kept as its permit.
    changed: Notify,
    /// Advances each time a branch entry is removed from this catalog. Multi-subscriber waits for
    /// a missing branch subscribe here rather than sharing [`Self::changed`], which uses
    /// `notify_one` exclusively for the branch-offer task.
    removals: watch::Sender<u64>,
}

/// One branch state's entry in the catalog of the entity it belongs to.
///
/// The branch state holds it for as long as it lives. Dropping it removes the entry, unless a
/// newer branch state of the same branch registered meanwhile.
#[derive(Debug)]
pub(super) struct CatalogRegistration {
    catalog: BranchCheckpointCatalog,
    branch: Option<BranchKey>,
    registration: NonZeroU64,
}

/// What a replica learns of an entity's branch checkpoints from one catalog read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CheckpointListing {
    /// The replica's cursor was absent, belonged to another catalog, or was older than the oldest
    /// removal the catalog kept, so the replica forgets what it knew and learns the catalog from
    /// its beginning, starting with this page. A page of a restarted listing lists no removals:
    /// the replica already forgot every branch.
    Restarted(CheckpointPage),
    /// The next changes after the replica's cursor.
    Continued(CheckpointPage),
}

/// Changes of one catalog in the order they happened, at most one listing page of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CheckpointPage {
    /// Where the replica stands once it applied this page.
    pub(super) cursor: BranchCheckpointCursor,
    /// The branches whose state went away.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pub(super) removed: Vec<Option<BranchKey>>,
    /// The branch checkpoints that changed, each at its newest revision. A branch whose state went
    /// away and was registered again appears in both lists, and its checkpoint is the newer fact.
    pub(super) revised: Vec<CatalogedCheckpoint>,
    /// Whether further changes follow the cursor.
    pub(super) more: bool,
}

/// The newest checkpoint of one branch state, as its owner catalogs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CatalogedCheckpoint {
    pub(super) branch: Option<BranchKey>,
    /// The state the checkpoint belongs to, which names the lifetime of guest state for a WASM
    /// processor branch.
    pub(super) state: RuntimeState,
    pub(super) lineage: nervix_models::CheckpointLineage,
    pub(super) lsm: u64,
    /// Whether the owner waits until its replicas have told it that they hold the checkpoint. A
    /// replica tells it then even when it held the checkpoint already.
    pub(super) awaited: bool,
}

/// The copy one branch state started from on this node: a restored or claimed one, or the empty
/// state at revision zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StartingCopy {
    pub(super) state: RuntimeState,
    pub(super) revision: u64,
}

/// Everything one catalog holds at one moment.
#[derive(Debug, Clone)]
struct CatalogState {
    retained_removals: usize,
    /// Chosen when the catalog is created, so a cursor another catalog returned is never taken
    /// for one of this catalog's.
    epoch: u64,
    /// How many changes the catalog recorded; each change is numbered by the count it raised.
    sequence: u64,
    /// The newest removal the catalog discarded, or zero before it discarded one. A cursor older
    /// than it may miss a removal, so it is answered with the complete catalog.
    discarded_through: u64,
    /// How many registrations the catalog handed out.
    registrations: u64,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    entries: Entries,
    /// Every present branch by the sequence of its latest change.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    revisions: ChangeOrder,
    /// The removals the catalog kept, by the sequence of each. At most the configured removal history.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    removals: ChangeOrder,
}

#[derive(Debug, Clone)]
struct CatalogEntry {
    registration: NonZeroU64,
    state: RuntimeState,
    lineage: nervix_models::CheckpointLineage,
    /// The revision the branch state registered at.
    started_from: u64,
    /// Its newest revision.
    lsm: u64,
    changed_at: u64,
    awaited: bool,
}

/// What a change did to one entry of a catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryChange {
    /// The entry stays as it was.
    Unchanged,
    /// The entry changed in what only the owner needs, so no replica reads it again.
    Unlisted,
    /// The entry changed and is now the latest change of the catalog, which every replica reads.
    Listed,
}

impl BranchCheckpointCatalog {
    /// An empty catalog with a fresh epoch.
    pub(super) fn new(retained_removals: usize) -> Self {
        Self::with_limits(fastrand::u64(..), retained_removals)
    }

    /// An empty catalog whose cursors carry `epoch`.
    #[cfg(test)]
    pub(super) fn with_epoch(epoch: u64) -> Self {
        Self::with_limits(
            epoch,
            usize::try_from(nervix_models::DataPlaneSettings::default().retained_removals())
                .assured("the declared collection bound fits usize"),
        )
    }
    fn with_limits(epoch: u64, retained_removals: usize) -> Self {
        Self {
            shared: Arc::new(CatalogShared {
                published: ArcSwap::from_pointee(CatalogState {
                    retained_removals,
                    epoch,
                    sequence: 0,
                    discarded_through: 0,
                    registrations: 0,
                    entries: Entries::default(),
                    revisions: ChangeOrder::default(),
                    removals: ChangeOrder::default(),
                }),
                changed: Notify::new(),
                removals: watch::channel(0).0,
            }),
        }
    }

    /// Catalog the branch state of `branch` that `state` names, which starts at revision `lsm`.
    ///
    /// The returned registration is the branch state's entry: it records the revisions the state
    /// publishes and removes the entry when it is dropped. A state registered earlier for the same
    /// branch no longer changes the entry.
    #[must_use = "dropping the registration removes the branch state from the catalog"]
    #[cfg(test)]
    pub(super) fn register(
        &self,
        branch: Option<BranchKey>,
        state: RuntimeState,
        lsm: u64,
    ) -> CatalogRegistration {
        self.register_in_line(branch, state, nervix_models::CheckpointLineage::new(0), lsm)
    }

    pub(super) fn register_in_line(
        &self,
        branch: Option<BranchKey>,
        state: RuntimeState,
        lineage: nervix_models::CheckpointLineage,
        lsm: u64,
    ) -> CatalogRegistration {
        let previous = self.shared.published.rcu(|current| {
            let mut next = CatalogState::clone(current);
            let registration = next.next_registration();
            let changed_at = next.next_sequence();
            let entry = CatalogEntry {
                registration,
                state,
                lineage,
                started_from: lsm,
                lsm,
                changed_at,
                awaited: false,
            };
            if let Some(replaced) = next.entries.insert(branch.clone(), entry) {
                next.revisions.remove(&replaced.changed_at);
            }
            next.revisions.insert(changed_at, branch.clone());
            next
        });
        self.shared.changed.notify_one();
        let registrations = previous
            .registrations
            .checked_add(1)
            .assured("the catalog raised this count by one without overflowing just above");
        let registration = NonZeroU64::new(registrations)
            .assured("a count raised by one from zero or more is never zero");
        CatalogRegistration {
            catalog: self.clone(),
            branch,
            registration,
        }
    }

    /// Reannounce every retained branch under a newly committed owner history. Even an idle
    /// branch must be visible to a replica whose old copy has a greater local number.
    pub(super) fn advance_lineage(&self, lineage: nervix_models::CheckpointLineage) {
        let mut changed = false;
        self.shared.published.rcu(|current| {
            changed = false;
            let mut next = CatalogState::clone(current);
            for (branch, previous) in &current.entries {
                if previous.lineage == lineage {
                    continue;
                }
                let mut entry = previous.clone();
                entry.lineage = lineage;
                next.list(branch, entry);
                changed = true;
            }
            if changed {
                StdArc::new(next)
            } else {
                StdArc::clone(current)
            }
        });
        if changed {
            self.shared.changed.notify_one();
        }
    }

    /// The first changes after `cursor`, at most `page` of them, or the first `page` checkpoints
    /// of the catalog when the cursor cannot say what changed after it.
    #[cfg(test)]
    pub(super) fn changes_after(
        &self,
        cursor: Option<BranchCheckpointCursor>,
        page: NonZeroUsize,
    ) -> CheckpointListing {
        let current = self.shared.published.load_full();
        match current.incremental_from(cursor) {
            Some(after) => CheckpointListing::Continued(current.page_after(after, page.into())),
            None => CheckpointListing::Restarted(current.first_page(page.into())),
        }
    }

    /// Read a page bounded by the replication frame budget. The count bound derives from
    /// archived fixed entry size; key accounting additionally bounds variable payloads without
    /// constructing or serializing a second remote page.
    pub(super) fn changes_within(
        &self,
        cursor: Option<BranchCheckpointCursor>,
        bytes: u64,
    ) -> CheckpointListing {
        let current = self.shared.published.load_full();
        let page = BranchKeyPageBudget::new(
            bytes,
            std::mem::size_of::<nervix_interconnect::BranchCheckpointRevision>(),
        );
        match current.incremental_from(cursor) {
            Some(after) => CheckpointListing::Continued(current.page_after(after, page)),
            None => CheckpointListing::Restarted(current.first_page(page)),
        }
    }

    /// Change the entry `registration` holds, when it still holds one, through `change`.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the synchronous change to one catalog entry"
        )
    )]
    fn update_entry(
        &self,
        registration: &CatalogRegistration,
        change: impl FnMut(&mut CatalogState, CatalogEntry) -> EntryChange,
    ) -> EntryChange {
        self.change_entry(
            &registration.branch,
            Some(registration.registration),
            change,
        )
    }

    /// Change the entry of `branch` through `change`, when it has one, and `registration` holds it
    /// where the caller names one.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the synchronous change to one catalog entry"
        )
    )]
    fn change_entry(
        &self,
        branch: &Option<BranchKey>,
        registration: Option<NonZeroU64>,
        mut change: impl FnMut(&mut CatalogState, CatalogEntry) -> EntryChange,
    ) -> EntryChange {
        let mut changed = EntryChange::Unchanged;
        self.shared.published.rcu(|current| {
            changed = EntryChange::Unchanged;
            let Some(entry) = current.entries.get(branch) else {
                return StdArc::clone(current);
            };
            if let Some(registration) = registration
                && entry.registration != registration
            {
                return StdArc::clone(current);
            }
            let entry = entry.clone();
            let mut next = CatalogState::clone(current);
            changed = change(&mut next, entry);
            match changed {
                EntryChange::Unchanged => StdArc::clone(current),
                EntryChange::Unlisted | EntryChange::Listed => StdArc::new(next),
            }
        });
        if changed == EntryChange::Listed {
            self.shared.changed.notify_one();
        }
        changed
    }

    /// The copy that the state `branch` has here started from, or nothing while it has none. It
    /// stays the same however many revisions the state publishes, all of which are newer.
    pub(super) fn starting_copy(&self, branch: &Option<BranchKey>) -> Option<StartingCopy> {
        let current = self.shared.published.load();
        let entry = current.entries.get(branch)?;
        Some(StartingCopy {
            state: entry.state,
            revision: entry.started_from,
        })
    }

    /// Whether the state that `branch` has here started from `claimed` or from a later copy of the
    /// same state, so that every copy it publishes comes after `claimed`. A state that began anew
    /// since then counts its copies from zero again.
    pub(super) fn goes_on_from(&self, branch: &Option<BranchKey>, claimed: &ClaimedCopy) -> bool {
        let current = self.shared.published.load();
        let Some(entry) = current.entries.get(branch) else {
            return false;
        };
        let started_from = CheckpointRevision::new(entry.lineage, entry.started_from);
        entry.state == claimed.state && started_from >= claimed.revision
    }

    /// The newest checkpoint of the state `branch` has here, or nothing while it has none.
    #[cfg(test)]
    pub(super) fn newest(&self, branch: &Option<BranchKey>) -> Option<CatalogedCheckpoint> {
        let current = self.shared.published.load();
        let entry = current.entries.get(branch)?;
        Some(entry.checkpoint_of(branch))
    }

    /// Have the replicas tell this node that they hold the checkpoint of `branch`, one that holds
    /// it already included, until [`Self::end_wait`] ends that. A branch without a state here is
    /// left alone.
    ///
    /// The entry is listed again, so a replica that has read it already learns of the wait, and one
    /// whose task starts anew reads it with the entry.
    pub(super) fn begin_wait(&self, branch: &Option<BranchKey>) {
        self.change_entry(branch, None, |next, mut entry| {
            if entry.awaited {
                return EntryChange::Unchanged;
            }
            entry.awaited = true;
            next.list(branch, entry);
            EntryChange::Listed
        });
    }

    /// The owner has heard from every replica of `branch`, so one that starts anew no longer has
    /// to tell it what it holds.
    pub(super) fn end_wait(&self, branch: &Option<BranchKey>) {
        self.change_entry(branch, None, |next, mut entry| {
            if !entry.awaited {
                return EntryChange::Unchanged;
            }
            entry.awaited = false;
            next.entries.insert(branch.clone(), entry);
            EntryChange::Unlisted
        });
    }

    /// How far the catalog reached: a replica whose cursor equals it has read every change.
    pub(super) fn cursor(&self) -> BranchCheckpointCursor {
        let current = self.shared.published.load();
        BranchCheckpointCursor {
            epoch: current.epoch,
            sequence: current.sequence,
        }
    }

    /// Signals every change of the catalog, and what [`Self::signal_news`] reports. A waiter
    /// registers for the next signal before it reads the catalog, so a change in between is not
    /// missed.
    pub(super) fn changed(&self) -> &Notify {
        &self.shared.changed
    }

    /// Signals as a change of the catalog does, although the catalog has not changed: its owner has
    /// other news that goes to the replicas in the same offer.
    pub(super) fn signal_news(&self) {
        self.shared.changed.notify_one();
    }

    /// Subscribes to removals of branch entries from this catalog. Callers mark it seen before
    /// reading the catalog so a removal between the read and awaiting is not missed.
    pub(super) fn subscribe_removals(&self) -> watch::Receiver<u64> {
        self.shared.removals.subscribe()
    }
}

impl Default for BranchCheckpointCatalog {
    fn default() -> Self {
        Self::new(
            usize::try_from(nervix_models::DataPlaneSettings::default().retained_removals())
                .assured("the declared collection bound fits usize"),
        )
    }
}

impl CatalogRegistration {
    /// Record that the branch state published revision `lsm` for its replicas. A revision that is
    /// not newer than the one recorded last changes nothing.
    pub(super) fn record_in_line(&self, lineage: nervix_models::CheckpointLineage, lsm: u64) {
        self.catalog.update_entry(self, |next, mut entry| {
            if nervix_models::CheckpointRevision::new(entry.lineage, entry.lsm)
                >= nervix_models::CheckpointRevision::new(lineage, lsm)
            {
                return EntryChange::Unchanged;
            }
            entry.lsm = lsm;
            entry.lineage = lineage;
            next.list(&self.branch, entry);
            EntryChange::Listed
        });
    }

    #[cfg(test)]
    pub(super) fn record(&self, lsm: u64) {
        self.record_in_line(nervix_models::CheckpointLineage::new(0), lsm);
    }
}

impl Drop for CatalogRegistration {
    fn drop(&mut self) {
        let registration: &Self = self;
        let changed = registration
            .catalog
            .update_entry(registration, |next, entry| {
                next.entries.remove(&registration.branch);
                next.revisions.remove(&entry.changed_at);
                let removed_at = next.next_sequence();
                next.removals
                    .insert(removed_at, registration.branch.clone());
                next.discard_old_removals();
                EntryChange::Listed
            });
        if changed == EntryChange::Listed {
            registration.catalog.shared.removals.send_modify(|count| {
                *count = count
                    .checked_add(1)
                    .assured("a catalog records one removal per branch drop, far fewer than 2^64");
            });
        }
    }
}

impl CatalogState {
    fn next_sequence(&mut self) -> u64 {
        self.sequence = self
            .sequence
            .checked_add(1)
            .assured("a catalog records one change per branch publication, far fewer than 2^64");
        self.sequence
    }

    /// Replace the entry of `branch` with `entry`, which it was changed into, as the latest change.
    fn list(&mut self, branch: &Option<BranchKey>, mut entry: CatalogEntry) {
        self.revisions.remove(&entry.changed_at);
        entry.changed_at = self.next_sequence();
        self.revisions.insert(entry.changed_at, branch.clone());
        self.entries.insert(branch.clone(), entry);
    }

    fn next_registration(&mut self) -> NonZeroU64 {
        self.registrations = self
            .registrations
            .checked_add(1)
            .assured("a catalog registers one branch state per branch start, far fewer than 2^64");
        NonZeroU64::new(self.registrations)
            .assured("a count just raised from zero or more is never zero")
    }

    /// Keep at most the configured removal history removals, discarding the oldest.
    fn discard_old_removals(&mut self) {
        while self.removals.len() > self.retained_removals {
            let (oldest, remaining) = self.removals.without_min_with_key();
            let (removed_at, _) = oldest.verified("a map longer than its bound has a first entry");
            self.removals = remaining;
            self.discarded_through = removed_at;
        }
    }

    /// The sequence to list changes after, when `cursor` belongs to this catalog and nothing it
    /// has to learn was discarded.
    fn incremental_from(&self, cursor: Option<BranchCheckpointCursor>) -> Option<u64> {
        let cursor = cursor?;
        if cursor.epoch != self.epoch {
            return None;
        }
        if cursor.sequence < self.discarded_through || cursor.sequence > self.sequence {
            return None;
        }
        Some(cursor.sequence)
    }

    /// The first `page` changes after sequence `after`, removals and revisions in the order they
    /// happened.
    fn page_after(&self, after: u64, mut page: BranchKeyPageBudget) -> CheckpointPage {
        let mut removals = self.removals.range((Excluded(after), Unbounded)).peekable();
        let mut revisions = self
            .revisions
            .range((Excluded(after), Unbounded))
            .peekable();
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut removed = Vec::new();
        let mut revised = Vec::new();
        let mut listed = 0_usize;
        let mut last = after;
        while listed < page.entries().get() {
            let next_removal = removals.peek().map(|(sequence, _)| **sequence);
            let next_revision = revisions.peek().map(|(sequence, _)| **sequence);
            let removal_first = match (next_removal, next_revision) {
                (None, None) => break,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (Some(removal), Some(revision)) => removal < revision,
            };
            let branch = if removal_first {
                removals.peek().verified("a removal was selected").1
            } else {
                revisions.peek().verified("a revision was selected").1
            };
            if !page.include(branch.as_ref(), listed) {
                break;
            }
            if removal_first {
                let (sequence, branch) = removals
                    .next()
                    .verified("the peek above found this removal");
                removed.push(branch.clone());
                last = *sequence;
            } else {
                let (sequence, branch) = revisions
                    .next()
                    .verified("the peek above found this revision");
                revised.push(self.cataloged(branch));
                last = *sequence;
            }
            listed = listed
                .checked_add(1)
                .assured("a page lists fewer changes than its size, which is a usize");
        }
        let more = removals.peek().is_some() || revisions.peek().is_some();
        self.page(removed, revised, more, last)
    }

    /// The first `page` checkpoints of the catalog in the order they last changed.
    fn first_page(&self, mut page: BranchKeyPageBudget) -> CheckpointPage {
        let mut revisions = self.revisions.iter().peekable();
        let mut revised = Vec::new();
        let mut last = 0;
        while revised.len() < page.entries().get() {
            let Some((_, branch)) = revisions.peek() else {
                break;
            };
            if !page.include(branch.as_ref(), revised.len()) {
                break;
            }
            let (sequence, branch) = revisions.next().verified("the next revision was inspected");
            revised.push(self.cataloged(branch));
            last = *sequence;
        }
        let more = revisions.peek().is_some();
        self.page(Vec::new(), revised, more, last)
    }

    /// A page listing `removed` and `revised`, the changes up to sequence `last`, with the cursor
    /// that follows it. A page that leaves nothing after it moves the cursor to the latest change.
    fn page(
        &self,
        removed: Vec<Option<BranchKey>>,
        revised: Vec<CatalogedCheckpoint>,
        more: bool,
        last: u64,
    ) -> CheckpointPage {
        let sequence = if more { last } else { self.sequence };
        CheckpointPage {
            cursor: BranchCheckpointCursor {
                epoch: self.epoch,
                sequence,
            },
            removed,
            revised,
            more,
        }
    }

    fn cataloged(&self, branch: &Option<BranchKey>) -> CatalogedCheckpoint {
        let entry = self
            .entries
            .get(branch)
            .assured("every branch ordered by its latest change has an entry");
        entry.checkpoint_of(branch)
    }
}

impl CatalogEntry {
    /// The checkpoint this entry stands for, which is the entry of `branch`.
    fn checkpoint_of(&self, branch: &Option<BranchKey>) -> CatalogedCheckpoint {
        CatalogedCheckpoint {
            branch: branch.clone(),
            state: self.state,
            lineage: self.lineage,
            lsm: self.lsm,
            awaited: self.awaited,
        }
    }
}

#[cfg(test)]
#[path = "branch_checkpoint_catalog_tests.rs"]
mod tests;

#[cfg(test)]
use std::num::NonZeroUsize;
