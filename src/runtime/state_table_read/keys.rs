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

use std::ops::Bound;

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_execution::{Cancellation, Reservation};
use nervix_interconnect::StateTableCopies;
use nervix_models::{
    BranchKeyPosition, DomainName, DomainNodeRef, DomainNodeUnitRef, NodeRef, ParametrizerName,
    PartitionEpochNumber, ResolvedParametrization, ScheduledUnit, StateTableBranchPosition,
    StateTableBranchRows, StateTableRowPosition, Unit,
};
use nervix_primitives::sync::{Arc, StdArc, watch};
use nervix_recovery::Discarded as _;

use super::{ReadResult, ReadUnit, StateTableRead};
use crate::{
    runtime::{
        BranchKey, RelayPartitioning, Runtime,
        branch_key_order::{BranchKeyOrder, BranchSortKey, KeyEdge, KeyRange},
        parametrizer_partition::{BranchTableView, BranchWalk, WalkedBranch},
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

    /// What a name takes beside its key while a reader compares the pages of all units that may
    /// hold the branch.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "an upper bound on the slots a named branch has in the lists of its page and \
                      of the round the page is merged into"
        )
    )]
    const NAME_SLOTS: u64 = 256;

    /// What a reader that compares several copies of the branch keeps of this one's name.
    pub(super) fn name_bytes(&self) -> ReadResult<u64> {
        page_memory::add(self.position_bytes(), Self::NAME_SLOTS)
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
    /// ([`Self::slot_bytes`]). What a long key keeps beside its slot is added to the charge as the
    /// order comes to it.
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
            let sort_bytes = order
                .sort_bytes(key)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Branch))?;
            let beside_slot = sort_bytes.kept_beside_slot();
            if beside_slot > 0 {
                page_memory::require(memory, beside_slot.arch_into())?;
            }
            branches.push(StoredBranch {
                branch: WalkedBranch {
                    sort_key: sort_bytes.stored(),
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
    /// The keys the unit has held since before the epoch, and no input of it has claimed.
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
    /// A partition the page walks has yet to get the table its owner decides by.
    BranchTable(watch::Receiver<u64>),
}

impl Runtime {
    /// Waits until this node runs the unit of `read` where and as `placed` says the committed state
    /// has it, and shows every branch table that a page of the unit walks.
    ///
    /// A node has applied a committed state before it has installed all of it. A unit that has just
    /// moved to it can still be missing here then, or stand here as this node last had it. And a
    /// partition it has just installed shows an empty table until the partition's owner has sent
    /// the one it decides by. A page waits for both before it takes any memory, and its caller
    /// bounds the wait. What else a page may miss does not arrive by waiting, and the page then
    /// says so.
    pub(crate) async fn follow_read_unit(&self, read: ReadUnit<'_>, placed: &ScheduledUnit) {
        loop {
            nervix_primitives::task::consume_budget().await;
            // Joined first: whatever this node installs from now on can be what the page waits for,
            // or put another partition in the place of the one whose table is awaited.
            let Some(mut installed) = self.installed_revisions(read.domain) else {
                return;
            };
            let Some(awaited) = self.awaited_step(read, placed) else {
                return;
            };
            let installation = async {
                installed.changed().await.discarded(
                    "the announcements end with a domain this node no longer has, and the unit is \
                     looked up again either way",
                );
            };
            match awaited {
                AwaitedStep::Installation => installation.await,
                AwaitedStep::BranchTable(mut table) => nervix_primitives::select! {
                    announced = table.changed() => announced.discarded(
                        "the announcements end with a partition this node no longer has, and the \
                         tables are looked up again either way",
                    ),
                    () = installation => {}
                },
            }
        }
    }

    /// What a page of `read` has to wait for next, or nothing when waiting brings it no further.
    fn awaited_step(&self, read: ReadUnit<'_>, placed: &ScheduledUnit) -> Option<AwaitedStep> {
        let branches = match self.table_branches(read, placed) {
            Ok(branches) => branches,
            Err(refused) => {
                // An installation that failed is not known to come, and its failure is announced as
                // an installation is.
                let failed = self
                    .inner
                    .domain_instantiation_errors
                    .contains_key(read.domain);
                if failed || !refused.current_context().awaits_installation() {
                    return None;
                }
                return Some(AwaitedStep::Installation);
            }
        };
        let divided = branches.divided?;
        for unit in divided.table_units(read) {
            let table = self.awaited_partition_table(read.domain, &divided.parametrizer, unit);
            if let Some(table) = table {
                return Some(AwaitedStep::BranchTable(table));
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
        if !is_placed || applied.schema_fingerprint != read.schema {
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
        let (parametrizer, schema, partitions) = match parametrization {
            ResolvedParametrization::Unparametrized => return Ok(whole),
            // The external system has not named its partitions, so nothing divides the keys yet.
            ResolvedParametrization::AwaitingTopology { .. } => {
                return Err(Report::new(ProcessorStatePageError::Unrestored));
            }
            ResolvedParametrization::Parametrized {
                parametrizer,
                schema,
                partitions,
            } => (parametrizer, schema, partitions),
        };
        let mut divided = DividedBranches {
            parametrizer: parametrizer.clone(),
            order: BranchKeyOrder::of(&schema.fields),
            epoch: PartitionEpochNumber::FIRST,
            current: RelayPartitioning::of_partitions(*partitions),
            previous: None,
        };
        // The resolved node can lag the committed epoch while a domain stops or starts again. The
        // epoch carries the partition count that divides the keys.
        if let Some(committed) = revision.partition_epochs.get(parametrizer) {
            divided.epoch = committed.number;
            divided.current = RelayPartitioning::of_partitions(committed.partitions);
            if let Some(transition) = &committed.transition {
                divided.previous = Some(RelayPartitioning::of_partitions(transition.previous));
            }
        }
        if divided.epoch != read.epoch {
            return Err(Report::new(ProcessorStatePageError::Unapplied));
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
                    row: *row,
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
                        row: *row,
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
                keys: UnitKeys::Tables(BranchWalk::over(views, range)),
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

    fn view(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        unit: Unit,
    ) -> ReadResult<StdArc<BranchTableView>> {
        runtime
            .branch_partition_view_for_unit(domain, &self.parametrizer, unit)
            .change_context(ProcessorStatePageError::Unrestored)
    }
}
