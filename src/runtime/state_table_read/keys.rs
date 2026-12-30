//! The branches one page of a state table comes to.
//!
//! Layer: data plane.
//! - **Owns.** When this node can answer for a unit, which branches the unit answers for, their
//!   order, and where among them a page begins and ends.
//! - **Depends on.** The installed revision, the published branch tables of a parametrizer's
//!   partitions, its committed partition epoch, and what units publish about the keys they hold
//!   outside their partition.
//! - **Must not know.** What state a branch has, which rows a condition selects, or what other
//!   units answered.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the boundary declared above")
)]

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
#[cfg(test)]
mod tests;

use std::{collections::BTreeSet, ops::Bound};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Cancellation, Reservation};
use nervix_interconnect::{HandoffRelease, StateTableCopies};
use nervix_models::{
    BranchKeyPosition, DomainName, DomainNodeRef, DomainNodeUnitRef, NodeRef, ParametrizerName,
    PartitionEpochNumber, ResolvedParametrization, ScheduledUnit, StatePartitioning,
    StateTableBranchPosition, StateTableBranchRows, StateTableRowPosition, Unit,
};
use nervix_primitives::sync::{Arc, StdArc, watch};
use nervix_recovery::Discarded as _;

use super::{ReadResult, ReadUnit, StateTableRead};
use crate::{
    runtime::{
        BranchKey, RelayPartitioning, Runtime,
        branch_key_order::{BranchKeyOrder, BranchSortKey, KeyEdge, KeyRange},
        entity_drop::AppliedRuntimeRevisions,
        handoff_releases::ReleaseWatch,
        parametrizer_partition::{BranchOwnershipError, BranchTableView, BranchWalk, WalkedBranch},
        partition_holdings::UnitHoldings,
        processor_state_inspection::{ProcessorStatePageError, memory as page_memory},
    },
    runtime_schema::RuntimeValue,
};

/// The part of a table's keys that a read is about: those whose first fields have the values
/// `fixed`, in the order the key's schema declares them, and whose next field lies between `lower`
/// and `upper`.
#[derive(Clone)]
pub(crate) struct StateTableSeek {
    pub(crate) fixed: Vec<RuntimeValue>,
    pub(crate) lower: Bound<RuntimeValue>,
    pub(crate) upper: Bound<RuntimeValue>,
}

/// One branch a page comes to.
#[derive(Clone)]
pub(in crate::runtime) enum PageKey {
    /// All of unparametrized state.
    Unparametrized,
    Branch(WalkedBranch),
}

impl PageKey {
    pub(in crate::runtime) fn key(&self) -> Option<&BranchKey> {
        match self {
            Self::Unparametrized => None,
            Self::Branch(branch) => Some(&branch.key),
        }
    }

    /// The key a unit's state names the branch by.
    pub(in crate::runtime) fn state_key(&self) -> Option<BranchKey> {
        self.key().cloned()
    }

    pub(super) fn position(&self) -> Option<BranchKeyPosition> {
        match self {
            Self::Unparametrized => None,
            Self::Branch(branch) => Some(branch.sort_key.position()),
        }
    }

    /// How long the branch's position is, which is also about what the values of its key take.
    pub(super) fn position_bytes(&self) -> u64 {
        match self {
            Self::Unparametrized => 0,
            Self::Branch(branch) => branch.sort_key.position_bytes(),
        }
    }

    /// What naming the branch in a page descriptor takes beside the record of its run.
    pub(super) fn descriptor_bytes(&self) -> ReadResult<u64> {
        let footprint = BranchKey::remote_footprint(&self.state_key())
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        Ok(footprint.archived)
    }
}

/// One row of one branch by their positions.
pub(super) struct BranchRow {
    pub(super) branch: Option<BranchKeyPosition>,
    pub(super) row: StateTableRowPosition,
}

/// What a page comes to next.
pub(super) enum NextBranch {
    /// A branch whose copy in this unit the page reads.
    Listed(PageKey),
    /// A branch that another unit, or another page, answers for.
    Elsewhere(PageKey),
}

/// The branches of one unit that a page examines, in key order.
pub(in crate::runtime) struct UnitBranches {
    keys: UnitKeys,
    copies: ListedCopies,
}

enum UnitKeys {
    /// The one branch of unparametrized state, until the page has come to it.
    Unparametrized {
        pending: bool,
    },
    Tables(BranchWalk),
    Stored(StoredKeys),
}

/// The keys of the rows a unit has stored, for state whose domain runs no branch.
struct StoredKeys {
    keys: Arc<StoredBranches>,
    next: usize,
    range: KeyRange,
}

/// The branches of a stored copy of one unit's state in key order. A stopped domain publishes no
/// branch table, so its state is read in the order of the keys that were stored with it.
pub(in crate::runtime) struct StoredBranches {
    branches: Vec<StoredBranch>,
}

/// One stored branch, by the place its row has in the stored copy.
struct StoredBranch {
    branch: WalkedBranch,
    row: usize,
}

impl StoredBranches {
    /// Orders the branches of `rows`, the keys of a stored copy in its own order. Each row belongs
    /// to a branch whose key has the schema of `order`. The slots are charged to `memory` already
    /// ([`Self::slot_bytes`]). What each key sorts by is added to the charge as the order comes to
    /// it.
    pub(in crate::runtime) fn of<'a>(
        order: &BranchKeyOrder,
        rows: impl ExactSizeIterator<Item = Option<&'a BranchKey>>,
        memory: &mut Reservation,
        cancellation: &Cancellation,
    ) -> ReadResult<Self> {
        let mut branches = Vec::with_capacity(rows.len());
        for (row, key) in rows.enumerate() {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            let key = key.ok_or_else(|| Report::new(ProcessorStatePageError::Branch))?;
            let sort_key = order
                .sort_key(key)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Branch))?;
            page_memory::require(memory, sort_key.beside_slot().arch_into())?;
            branches.push(StoredBranch {
                branch: WalkedBranch {
                    sort_key,
                    key: key.clone(),
                },
                row,
            });
        }
        branches.sort_unstable_by(|left, right| left.branch.sort_key.cmp(&right.branch.sort_key));
        Ok(Self { branches })
    }

    /// A copy that names no branch: the one row of unparametrized state, or none at all.
    pub(in crate::runtime) fn unordered() -> Self {
        Self {
            branches: Vec::new(),
        }
    }

    /// What the slots of `rows` branches take.
    pub(in crate::runtime) fn slot_bytes(rows: usize) -> ReadResult<u64> {
        page_memory::slots::<StoredBranch>(rows)
    }

    /// The place of `key`'s row in the stored copy.
    pub(in crate::runtime) fn row(&self, key: &BranchSortKey) -> Option<usize> {
        let found = self
            .branches
            .binary_search_by(|stored| stored.branch.sort_key.cmp(key))
            .ok()?;
        Some(self.branches[found].row)
    }

    /// The first branch that follows `edge`.
    fn first_after(&self, edge: &KeyEdge) -> usize {
        self.branches
            .partition_point(|stored| edge.follows(&stored.branch.sort_key))
    }
}

/// Which copies of its keys a unit lists in a page.
enum ListedCopies {
    All,
    /// The keys the current partition count places in `unit`.
    PlacedIn {
        partitioning: RelayPartitioning,
        unit: Unit,
    },
    /// The keys the unit has held since before the epoch, and no input of it has claimed. One that
    /// it gave away stays among them until its node has stored that. The branch is gone by then, so
    /// a page finds no copy of it here.
    AwaitingClaim(StdArc<UnitHoldings>),
    /// The keys input of the epoch has claimed in the unit.
    Claimed(StdArc<UnitHoldings>),
}

impl ListedCopies {
    /// What the page does with `branch`, which its walk has come to.
    fn listed(&self, branch: WalkedBranch) -> NextBranch {
        let WalkedBranch { sort_key, key } = branch;
        let mut own = None;
        let listed = match self {
            Self::All => true,
            Self::PlacedIn { partitioning, unit } => partitioning
                .unit_of(&Some(key.clone()))
                .is_ok_and(|placed| placed == *unit),
            Self::AwaitingClaim(holdings) => {
                own = holdings.misplaced.get(&key.fingerprint());
                own.is_some()
            }
            Self::Claimed(holdings) => !holdings.misplaced.contains_key(&key.fingerprint()),
        };
        // An unclaimed copy can be older than the entry of the branch table. Its own key says where
        // and when the copy began, which a reader compares it by.
        let key = match own {
            Some(misplaced) => misplaced.key.clone(),
            None => key,
        };
        let key = PageKey::Branch(WalkedBranch { sort_key, key });
        if listed {
            NextBranch::Listed(key)
        } else {
            NextBranch::Elsewhere(key)
        }
    }
}

impl UnitBranches {
    pub(super) fn next(&mut self) -> Option<NextBranch> {
        let branch = match &mut self.keys {
            UnitKeys::Unparametrized { pending } => {
                if !std::mem::take(pending) {
                    return None;
                }
                return Some(NextBranch::Listed(PageKey::Unparametrized));
            }
            UnitKeys::Tables(walk) => walk.next()?,
            UnitKeys::Stored(stored) => stored.next()?,
        };
        Some(self.copies.listed(branch))
    }
}

impl Iterator for StoredKeys {
    type Item = WalkedBranch;

    fn next(&mut self) -> Option<WalkedBranch> {
        let stored = self.keys.branches.get(self.next)?;
        if !self.range.reaches(&stored.branch.sort_key) {
            return None;
        }
        self.next = self
            .next
            .checked_add(1)
            .assured("a stored copy has fewer rows than its address space has bytes");
        Some(stored.branch.clone())
    }
}

/// How the branches of one graph node are ordered and divided, as this node has applied it.
pub(in crate::runtime) struct TableBranches {
    divided: Option<DividedBranches>,
    /// Whether the node's domain is stopped here, so that nothing of its state is left but what
    /// this node stored.
    pub(super) stopped: bool,
}

/// What a page still waits for before its node can answer it.
enum AwaitedStep {
    /// The node has yet to install the unit as the committed state places it.
    Installation,
    /// The table of a partition the page walks has yet to come from its owner, or to be confirmed
    /// by it.
    BranchTable {
        parametrizer: ParametrizerName,
        unit: Unit,
    },
}

/// The announcements by which a node tells a waiting page that it may find something else now.
struct NodeAnnouncements {
    /// The node has put a partition in place, or taken one away.
    partitions: ReleaseWatch,
    /// The node has applied a committed state, or failed to.
    applications: watch::Receiver<AppliedRuntimeRevisions>,
    /// The domains of the node have changed.
    domains: watch::Receiver<u64>,
    /// The node has installed another revision of the page's domain. It announces nothing before
    /// it has the domain.
    revisions: Option<watch::Receiver<u64>>,
}

impl NodeAnnouncements {
    /// The announcements of `runtime` from now on, for a page of `domain`.
    fn of(runtime: &Runtime, domain: &DomainName) -> Self {
        let partitions = runtime
            .inner
            .handoff_releases
            .subscribe(HandoffRelease::ServicesChanged);
        let applications = runtime.inner.applied_runtime_revisions.subscribe();
        // The domain can arrive while this runs. It is either found here or announced.
        let domains = runtime.subscribe_domain_state();
        let revisions = runtime.installed_revisions(domain);
        Self {
            partitions,
            applications,
            domains,
            revisions,
        }
    }

    /// Resolves with the next of them. Whichever comes, the page looks again.
    async fn next(self) {
        let Self {
            mut partitions,
            mut applications,
            mut domains,
            mut revisions,
        } = self;
        let installed = async {
            match &mut revisions {
                Some(revisions) => revisions.changed().await.discarded(
                    "the announcements end with a domain this node no longer has, and the unit is \
                     looked up again either way",
                ),
                None => std::future::pending().await,
            }
        };
        nervix_primitives::select! {
            biased;
            _ = partitions.changed() => {}
            applied = applications.changed() => applied.assured(
                "the runtime that the page waits in holds the sender of its own applications",
            ),
            changed = domains.changed() => changed.assured(
                "the runtime that the page waits in holds the sender of its own domains",
            ),
            () = installed => {}
        }
    }
}

impl Runtime {
    /// Waits until this node runs the unit of `read` where and as `placed` says the committed state
    /// of runtime `revision` has it, and shows every branch table that a page of the unit walks.
    ///
    /// A node learns of a committed state before it has installed all of it. A unit that has just
    /// moved to it can still be missing here then, or stand here as this node last had it, and a
    /// node that has just started has nothing yet. And a partition it has just installed shows an
    /// empty table until it has got the one the partition's owner decides by. A page waits for
    /// both before it takes any memory, and its caller bounds the wait.
    ///
    /// The owner of a partition whose branches do not change sends its table only when it next
    /// looks at its followers, which can be long after a unit has moved here. So a page asks the
    /// owner for the table it waits for.
    ///
    /// The unit comes with the application of the revision. Once one has ended, a unit that is not
    /// there is not known to come: the application failed, or this node runs no graph. What else a
    /// page may miss does not arrive by waiting either. The page then says so.
    pub(crate) async fn follow_read_unit(
        &self,
        read: ReadUnit<'_>,
        placed: &ScheduledUnit,
        revision: u64,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            // Joined first: whatever this node installs from now on can be what the page waits for,
            // or put another partition in the place of the one whose table is awaited. A move does
            // the latter before the node installs the rest of the move's schedule.
            let announcements = NodeAnnouncements::of(self, read.domain);
            let Some(awaited) = self.awaited_step(read, placed, revision) else {
                return;
            };
            match awaited {
                AwaitedStep::Installation => announcements.next().await,
                AwaitedStep::BranchTable { parametrizer, unit } => {
                    let settled = self.until_branch_table_settles(read.domain, &parametrizer, unit);
                    nervix_primitives::select! {
                        biased;
                        () = announcements.next() => {}
                        settled = settled => settled.discarded(
                            "every table is looked at again, whether this one settled or its \
                             partition is gone",
                        ),
                    }
                }
            }
        }
    }

    /// What a page of `read` has to wait for next, or nothing when waiting brings it no further.
    fn awaited_step(
        &self,
        read: ReadUnit<'_>,
        placed: &ScheduledUnit,
        revision: u64,
    ) -> Option<AwaitedStep> {
        // Read before the unit is looked up, which then finds whatever an application that has
        // ended brought.
        let is_being_applied = self
            .inner
            .applied_runtime_revisions
            .borrow()
            .may_still_bring(read.domain, revision);
        let branches = match self.table_branches(read, placed) {
            Ok(branches) => branches,
            Err(refused) => {
                if is_being_applied && refused.current_context().awaits_installation() {
                    return Some(AwaitedStep::Installation);
                }
                return None;
            }
        };
        let divided = branches.divided?;
        for unit in divided.table_units(read) {
            let table = self.settled_branch_table(read.domain, &divided.parametrizer, unit);
            if let Err(refused) = table
                && let BranchOwnershipError::TablePending = refused.current_context()
            {
                return Some(AwaitedStep::BranchTable {
                    parametrizer: divided.parametrizer,
                    unit,
                });
            }
        }
        None
    }

    /// How the branches of the table's graph node are ordered and divided, when this node has
    /// installed the graph `read` was planned under, and the unit as `placed` has it.
    pub(super) fn table_branches(
        &self,
        read: ReadUnit<'_>,
        placed: &ScheduledUnit,
    ) -> ReadResult<TableBranches> {
        let execution = self
            .inner
            .executions
            .get(read.domain)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
        let revision = &execution.revision;
        let applied = revision
            .nodes
            .get(&read.table.entity())
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
        let is_placed = match applied.units.get(&read.unit) {
            Some(unit) => unit.is_placed_as(placed),
            None => false,
        };
        let partitioning = StatePartitioning::of(
            applied.resolved_parametrization.as_ref(),
            &revision.partition_epochs,
        );
        if !is_placed
            || applied.schema_fingerprint != read.schema
            || partitioning != read.partitioning
        {
            return Err(Report::new(ProcessorStatePageError::Unapplied));
        }
        let stopped = execution.passive_only;
        let whole = TableBranches {
            divided: None,
            stopped,
        };
        let Some(parametrization) = &applied.resolved_parametrization else {
            return Ok(whole);
        };
        if parametrization.is_unparametrized() {
            return Ok(whole);
        }
        let (
            ResolvedParametrization::Parametrized {
                parametrizer,
                schema,
                ..
            },
            StatePartitioning::Partitions { epoch, count },
        ) = (parametrization, partitioning)
        else {
            // The external system has not named its partitions, so nothing divides the keys yet.
            return Err(Report::new(ProcessorStatePageError::Unrestored));
        };
        let mut divided = DividedBranches {
            parametrizer: parametrizer.clone(),
            order: BranchKeyOrder::of(&schema.fields),
            epoch,
            current: RelayPartitioning::of_partitions(count),
            previous: None,
            holding: BTreeSet::new(),
        };
        if let Some(committed) = revision.partition_epochs.get(parametrizer)
            && let Some(transition) = &committed.transition
        {
            divided.previous = Some(RelayPartitioning::of_partitions(transition.previous));
        }
        if let Some(transition) = &applied.partition_transition {
            divided.holding = transition.holding.iter().copied().collect();
        }
        Ok(TableBranches {
            divided: Some(divided),
            stopped,
        })
    }
}

/// The branches of a parametrized graph node.
struct DividedBranches {
    parametrizer: ParametrizerName,
    order: BranchKeyOrder,
    epoch: PartitionEpochNumber,
    current: RelayPartitioning,
    /// The partitioning keys still move from.
    previous: Option<RelayPartitioning>,
    /// Units beyond the current count's that stay scheduled for keys from the previous count or an
    /// earlier layout.
    holding: BTreeSet<Unit>,
}

impl TableBranches {
    /// The order of the branches' keys, or nothing for unparametrized state.
    pub(in crate::runtime) fn order(&self) -> Option<&BranchKeyOrder> {
        Some(&self.divided.as_ref()?.order)
    }
}

/// Where a page begins and ends among the branches of its unit.
pub(in crate::runtime) struct PageBranches {
    pub(super) branches: UnitBranches,
    /// The row of its first branch the page continues after.
    pub(super) after: Option<BranchRow>,
}

/// The branches a page reads, before it is known what lists them.
struct PageScope {
    range: KeyRange,
    after: Option<BranchRow>,
}

impl DividedBranches {
    /// The part of the key order the page reads.
    fn scope(&self, read: &StateTableRead<'_>) -> ReadResult<PageScope> {
        let StateTableSeek {
            fixed,
            lower,
            upper,
        } = &read.seek;
        // The reader planned the seek by the key schema of the state it names. A node that does
        // not take the values has another schema installed.
        let mut range = self
            .order
            .range(fixed, lower.as_ref(), upper.as_ref())
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unapplied))?;
        if let Some(until) = &read.until {
            range = range.ending_at(KeyEdge::after(until));
        }
        let Some(StateTableBranchPosition { branch, rows }) = &read.after else {
            return Ok(PageScope { range, after: None });
        };
        let Some(branch) = branch else {
            return Err(Report::new(ProcessorStatePageError::Position));
        };
        Ok(match rows {
            StateTableBranchRows::All => PageScope {
                range: range.starting_at(KeyEdge::after(branch)),
                after: None,
            },
            StateTableBranchRows::Through(row) => PageScope {
                range: range.starting_at(KeyEdge::before(branch)),
                after: Some(BranchRow {
                    branch: Some(branch.clone()),
                    row: row.clone(),
                }),
            },
        })
    }
}

impl TableBranches {
    /// The one branch of unparametrized state after what an earlier page examined.
    fn unparametrized(read: &StateTableRead<'_>) -> ReadResult<PageBranches> {
        if read.until.is_some() || !matches!(read.copies, StateTableCopies::Held) {
            return Err(Report::new(ProcessorStatePageError::Position));
        }
        let mut pending = true;
        let mut after = None;
        if let Some(StateTableBranchPosition { branch, rows }) = &read.after {
            if branch.is_some() {
                return Err(Report::new(ProcessorStatePageError::Position));
            }
            match rows {
                StateTableBranchRows::All => pending = false,
                StateTableBranchRows::Through(row) => {
                    after = Some(BranchRow {
                        branch: None,
                        row: row.clone(),
                    });
                }
            }
        }
        Ok(PageBranches {
            branches: UnitBranches {
                keys: UnitKeys::Unparametrized { pending },
                copies: ListedCopies::All,
            },
            after,
        })
    }

    /// The branches of `stored`, a stored copy of the unit's state, that the page reads.
    pub(in crate::runtime) fn stored(
        &self,
        read: &StateTableRead<'_>,
        stored: &Arc<StoredBranches>,
    ) -> ReadResult<PageBranches> {
        let Some(divided) = &self.divided else {
            return Self::unparametrized(read);
        };
        let copies = match read.copies {
            StateTableCopies::Held => ListedCopies::All,
            StateTableCopies::PlacedIn(unit) => ListedCopies::PlacedIn {
                partitioning: divided.current,
                unit,
            },
            // Nothing claims a key of a domain that does not run.
            StateTableCopies::AwaitingClaim | StateTableCopies::Claimed => {
                return Err(Report::new(ProcessorStatePageError::Unapplied));
            }
        };
        let PageScope { range, after } = divided.scope(read)?;
        let next = stored.first_after(range.start());
        Ok(PageBranches {
            branches: UnitBranches {
                keys: UnitKeys::Stored(StoredKeys {
                    keys: stored.clone(),
                    next,
                    range,
                }),
                copies,
            },
            after,
        })
    }

    /// The branches the published tables of the page's unit list, for state that `node` keeps.
    ///
    /// While keys move, a branch's entry stands in the table of the unit that held the key, in the
    /// table of the one that claimed it, or in both, and the state of the branch can still lie in
    /// a unit its entry has left. The page therefore walks the tables of every unit the key can
    /// come from or go to. The new owner shows a branch before the old one forgets it, and a key
    /// moves at most once in an epoch, so a branch missing from a table that was read before the
    /// move and from one read after it stands in the second reading of the first.
    ///
    /// A node out of reach of the new owner hears only that the old one forgot the branch. Its table
    /// of the old unit notes that the branch left, and the page passes such a branch too. It adds
    /// rows only where a unit still has the branch's state.
    pub(in crate::runtime) fn published(
        &self,
        runtime: &Runtime,
        read: &StateTableRead<'_>,
        node: &NodeRef,
    ) -> ReadResult<PageBranches> {
        let Some(divided) = &self.divided else {
            return Self::unparametrized(read);
        };
        let PageScope { range, after } = divided.scope(read)?;
        let copies = divided.listed_copies(runtime, read, node)?;
        let units = divided.table_units(read.read_unit());
        let mut views = Vec::new();
        for &unit in &units {
            views.push(divided.view(runtime, read.domain, unit)?);
        }
        if divided.previous.is_some() {
            for unit in units {
                let view = divided.view(runtime, read.domain, unit)?;
                if !views.iter().any(|seen| StdArc::ptr_eq(seen, &view)) {
                    views.push(view);
                }
            }
        }
        Ok(PageBranches {
            branches: UnitBranches {
                keys: UnitKeys::Tables(BranchWalk::across_change(views, range)),
                copies,
            },
            after,
        })
    }
}

impl DividedBranches {
    fn listed_copies(
        &self,
        runtime: &Runtime,
        read: &StateTableRead<'_>,
        node: &NodeRef,
    ) -> ReadResult<ListedCopies> {
        let holdings = || {
            let unit = DomainNodeUnitRef::new(
                DomainNodeRef::new(read.domain.clone(), node.clone()),
                read.unit,
            );
            let holdings = runtime
                .unit_holdings(&unit)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Unrestored))?;
            if holdings.epoch != self.epoch {
                return Err(Report::new(ProcessorStatePageError::Unapplied));
            }
            Ok(holdings)
        };
        Ok(match read.copies {
            StateTableCopies::Held => ListedCopies::All,
            StateTableCopies::PlacedIn(unit) => ListedCopies::PlacedIn {
                partitioning: self.current,
                unit,
            },
            StateTableCopies::AwaitingClaim => ListedCopies::AwaitingClaim(holdings()?),
            StateTableCopies::Claimed => ListedCopies::Claimed(holdings()?),
        })
    }

    /// The units whose tables can list a branch the page reads.
    fn table_units(&self, read: ReadUnit<'_>) -> Vec<Unit> {
        let Some(previous) = self.previous else {
            return vec![read.unit];
        };
        let mut units = previous.units();
        if let StateTableCopies::PlacedIn(target) = read.copies {
            units.retain(|unit| previous.may_move(*unit, self.current, target));
        }
        if self.current.is_inherited() || !matches!(read.copies, StateTableCopies::PlacedIn(_)) {
            for &unit in &self.holding {
                if !units.contains(&unit) {
                    units.push(unit);
                }
            }
        }
        for unit in match read.copies {
            StateTableCopies::PlacedIn(target) => vec![target],
            _ => self.current.units(),
        } {
            if !units.contains(&unit) {
                units.push(unit);
            }
        }
        units
    }

    /// The table that lists the branches of partition `unit`. The page has waited until it was
    /// settled, but since then a move can have put another partition in place, or a unit can have
    /// got a branch that the table may lack.
    fn view(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        unit: Unit,
    ) -> ReadResult<StdArc<BranchTableView>> {
        let refused = match runtime.settled_branch_table(domain, &self.parametrizer, unit) {
            Ok(view) => return Ok(view),
            Err(refused) => refused,
        };
        let context = match refused.current_context() {
            BranchOwnershipError::TablePending => ProcessorStatePageError::Unlisted,
            _ => ProcessorStatePageError::Unrestored,
        };
        Err(refused.change_context(context))
    }
}
