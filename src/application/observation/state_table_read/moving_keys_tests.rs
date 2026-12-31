//! A read of a table whose keys move between its units, against a model of those units.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The claim that a read returns every row that lasts through it exactly once, in the
//!   order of its lanes, branches and rows, whatever happens between two of its pages: keys move to
//!   other units, input changes their branches, and the change of the partition count ends.
//! - **Depends on.** The production lanes, the rank of each copy and the merge of pages.
//! - **Must not know.** How a unit finds its rows, how a page travels, or how a token is sealed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU16, NonZeroUsize},
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, Entropy};
use nervix_client_wire::{SessionLimits, StateRowFrame, StateRowsEncoder};
use nervix_execution::Cancellation;
use nervix_interconnect::StateTableCopies;
use nervix_models::{
    BranchKeyPosition, ExternalPartition, InheritedPartitionOrigin, PartitionEpochNumber,
    PartitionSeed, ResolvedParametrizerPartitions, StateTableBranchPosition, StateTableBranchRows,
    StateTableLane, StateTablePosition, StateTableReach, StateTableRowPosition,
    StateTableRowPositions, Unit,
};

use super::{
    lanes::{CopyOrigin, Lane, LaneSource, TablePartitions, UnreadLanes},
    merge::{FramedBranch, FramedPage, MergedRound, ReplyRoom, merged},
};
use crate::application::observation::state_table_plan::PartitionLookup;

/// The keys of a model table's branches, in their order.
const KEYS: [&str; 5] = ["acme", "beta", "delta", "gamma", "zeta"];

/// One row of the table: the place of its branch among [`KEYS`], and its number in the branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct TableRow {
    branch: usize,
    sequence: u64,
}

impl TableRow {
    /// The row as a reply carries it.
    fn frame(self) -> StateRowFrame {
        let limits = SessionLimits::DEFAULT;
        let branch = u64::try_from(self.branch).assured("a table has five branches");
        let mut encoder = StateRowsEncoder::unparametrized(&limits);
        encoder
            .push_row(|cells| {
                cells.push_u64(branch)?;
                cells.push_u64(self.sequence)
            })
            .assured("a row of two numbers is within every limit");
        encoder
            .finish(&limits)
            .assured("a row of two numbers is within every limit")
    }
}

/// Where a branch is on the way to the unit the new partition count gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// In the unit that had it before the count changed.
    Waiting,
    /// In its new unit, while the former one has not forgotten it yet.
    Installed,
    /// In its new unit alone.
    Moved,
}

/// What one unit keeps of a branch.
#[derive(Debug, Clone)]
struct UnitCopy {
    unit: Unit,
    /// What the key says of where and when this copy began.
    origin: CopyOrigin,
    /// The numbers of the rows, in their order.
    rows: Vec<u64>,
}

/// One branch of the table.
#[derive(Debug, Clone)]
struct MovingBranch {
    key: BranchKeyPosition,
    former: UnitCopy,
    current: UnitCopy,
    stage: Stage,
    /// The number of the next row the branch admits.
    next: u64,
}

impl MovingBranch {
    /// Takes the next step on the way to the new unit, which takes the rows over as they are.
    fn move_on(&mut self) {
        if self.stage == Stage::Waiting {
            self.current.rows = self.former.rows.clone();
        }
        self.stage = match self.stage {
            Stage::Waiting if self.former.unit != self.current.unit => Stage::Installed,
            Stage::Waiting | Stage::Installed | Stage::Moved => Stage::Moved,
        };
    }

    /// The copy input changes.
    fn live(&mut self) -> &mut UnitCopy {
        match self.stage {
            Stage::Waiting => &mut self.former,
            Stage::Installed | Stage::Moved => &mut self.current,
        }
    }

    /// The copy `source` answers with, when the unit has one that belongs to its lane.
    fn copy(&self, source: LaneSource) -> Option<&UnitCopy> {
        let waits = self.stage != Stage::Moved && self.former.unit == source.unit;
        let taken = self.stage != Stage::Waiting && self.current.unit == source.unit;
        let former = waits.then_some(&self.former);
        let current = taken.then_some(&self.current);
        match source.copies {
            StateTableCopies::AwaitingClaim => former,
            StateTableCopies::Claimed => current,
            StateTableCopies::PlacedIn(target) if target != self.current.unit => None,
            StateTableCopies::PlacedIn(_) | StateTableCopies::Held => current.or(former),
        }
    }
}

/// What happens to a table between two pages.
#[derive(Debug, Clone, Copy)]
enum Event {
    /// A branch comes one step closer to its new unit.
    Moves,
    /// Input adds a row to a branch.
    Admits,
    /// A branch gives up its oldest row.
    Forgets,
}

/// A table and the units that keep it, while its partition count changes.
struct MovingTable {
    partitions: TablePartitions,
    units: BTreeSet<Unit>,
    /// The units the table has once the change has ended.
    units_to_be: BTreeSet<Unit>,
    branches: Vec<MovingBranch>,
    /// Every row there ever was, by the bytes a reply carries of it.
    admitted: BTreeMap<Vec<u8>, TableRow>,
    /// The rows that have been there ever since the read began.
    lasting: BTreeSet<TableRow>,
    /// The rows that were gone before the read began. The former unit of a branch can still have
    /// them.
    gone: BTreeSet<TableRow>,
}

/// How a parametrizer places the keys of a model table.
#[derive(Debug, Clone, Copy)]
struct Layouts {
    previous: ResolvedParametrizerPartitions,
    current: ResolvedParametrizerPartitions,
}

impl Layouts {
    fn drawn(entropy: &mut Entropy<'_>) -> Self {
        let previous = Self::layout(entropy);
        let mut current = Self::layout(entropy);
        if current == previous {
            let count = match current.count().checked_add(1) {
                Some(count) if count.get() <= 4 => count,
                _ => NonZeroU16::MIN,
            };
            current = match current {
                ResolvedParametrizerPartitions::Direct(_) => {
                    ResolvedParametrizerPartitions::Direct(count)
                }
                ResolvedParametrizerPartitions::Inherited(_) => {
                    ResolvedParametrizerPartitions::Inherited(count)
                }
            };
        }
        Self { previous, current }
    }

    fn layout(entropy: &mut Entropy<'_>) -> ResolvedParametrizerPartitions {
        let count = u16::try_from(entropy.between(1..=4)).assured("the model draws four at most");
        let count = NonZeroU16::new(count).assured("the model draws at least one partition");
        if entropy.flag() {
            ResolvedParametrizerPartitions::Inherited(count)
        } else {
            ResolvedParametrizerPartitions::Direct(count)
        }
    }

    /// The two units a drawn key has, and what each copy says of where it began. A parametrizer
    /// that places its keys itself keeps them where their one seed says, and an external system
    /// can place a key anew.
    fn copies(self, entropy: &mut Entropy<'_>) -> [UnitCopy; 2] {
        let seed = PartitionSeed::from_le_bytes(entropy.up_to(11).to_le_bytes());
        let mut copy = |layout: ResolvedParametrizerPartitions, epoch: PartitionEpochNumber| {
            // The remainders of these numbers pair every partition of up to four with every other.
            let partition = ExternalPartition::new(
                u32::try_from(entropy.up_to(11)).assured("the model draws a small partition"),
            );
            if !layout.is_inherited() {
                return UnitCopy {
                    unit: layout.unit_of(seed),
                    origin: CopyOrigin {
                        seed,
                        inherited: None,
                    },
                    rows: Vec::new(),
                };
            }
            let unit = layout.unit_of(partition.seed());
            let placed = InheritedPartitionOrigin {
                partition,
                epoch,
                unit,
            };
            UnitCopy {
                unit,
                origin: CopyOrigin {
                    seed,
                    inherited: Some(placed),
                },
                rows: Vec::new(),
            }
        };
        let former = PartitionEpochNumber::FIRST.next();
        [
            copy(self.previous, former),
            copy(self.current, former.next()),
        ]
    }
}

impl MovingTable {
    fn drawn(entropy: &mut Entropy<'_>) -> Self {
        let layouts = Layouts::drawn(entropy);
        let Layouts { previous, current } = layouts;
        let stopped = entropy.flag();
        let units_to_be: BTreeSet<Unit> = current.units().into_iter().collect();
        let mut table = Self {
            partitions: TablePartitions::Moving {
                epoch: PartitionEpochNumber::FIRST.next().next(),
                previous,
                current,
                running: !stopped,
            },
            units: previous
                .units()
                .into_iter()
                .chain(current.units())
                .collect(),
            units_to_be,
            branches: Vec::new(),
            admitted: BTreeMap::new(),
            lasting: BTreeSet::new(),
            gone: BTreeSet::new(),
        };
        for (index, key) in KEYS.iter().enumerate() {
            let [former, current] = layouts.copies(entropy);
            table.branches.push(MovingBranch {
                key: BranchKeyPosition::new(key.as_bytes().to_vec()),
                former,
                current,
                stage: Stage::Waiting,
                next: 0,
            });
            for _ in 0..entropy.count(3) {
                table.admit(index);
            }
            for _ in 0..entropy.count(2) {
                table.branches[index].move_on();
            }
            for _ in 0..entropy.count(2) {
                table.forget(index);
            }
        }
        for row in table.admitted.values() {
            let branch = &mut table.branches[row.branch];
            if branch.live().rows.contains(&row.sequence) {
                table.lasting.insert(*row);
            } else {
                table.gone.insert(*row);
            }
        }
        table
    }

    fn admit(&mut self, index: usize) {
        let branch = &mut self.branches[index];
        let row = TableRow {
            branch: index,
            sequence: branch.next,
        };
        branch.next = branch
            .next
            .checked_add(1)
            .assured("a read of a few pages admits a few rows");
        branch.live().rows.push(row.sequence);
        self.admitted.insert(row.frame().bytes().to_vec(), row);
    }

    fn forget(&mut self, index: usize) {
        let rows = &mut self.branches[index].live().rows;
        if rows.is_empty() {
            return;
        }
        let row = TableRow {
            branch: index,
            sequence: rows.remove(0),
        };
        self.lasting.remove(&row);
    }

    fn is_running(&self) -> bool {
        match self.partitions {
            TablePartitions::Settled(_) => true,
            TablePartitions::Moving { running, .. } => running,
        }
    }

    /// What a running domain does while no page is read.
    fn go_on(&mut self, entropy: &mut Entropy<'_>) {
        if !self.is_running() {
            return;
        }
        let branches = NonZeroUsize::new(self.branches.len()).assured("the table has branches");
        for _ in 0..entropy.count(2) {
            let index = entropy.index(branches);
            match entropy.pick([Event::Moves, Event::Admits, Event::Forgets]) {
                Event::Moves => self.branches[index].move_on(),
                Event::Admits => self.admit(index),
                Event::Forgets => self.forget(index),
            }
        }
    }

    /// The change of the partition count ends, since every branch has come to its new unit.
    fn end_change(&mut self) {
        for branch in &mut self.branches {
            while branch.stage != Stage::Moved {
                branch.move_on();
            }
        }
        self.partitions = TablePartitions::Settled(self.partitions.partitioning());
        self.units = self.units_to_be.clone();
    }

    /// What every unit of `lane` answers with, each from `after` on and one after the other.
    ///
    /// A reply asks a unit for nothing behind the branch an earlier page of the round ended in. The
    /// pages come together the same way when a unit answers with more than that.
    fn pages(
        &mut self,
        lane: &Lane,
        after: Option<&StateTableBranchPosition>,
        rows: usize,
        entropy: &mut Entropy<'_>,
    ) -> Vec<FramedPage> {
        let is_bounded = entropy.flag();
        let mut pages = Vec::new();
        let mut until = None;
        for &source in &lane.sources {
            self.go_on(entropy);
            let page = PageOfUnit {
                table: self,
                source,
                names_every_branch: lane.names_every_branch(),
                rows,
                branches: Vec::new(),
                positions: Vec::new(),
                reached: None,
            };
            let page = page.read(after, until.as_ref(), entropy);
            if is_bounded && let StateTableReach::Branch(position) = &page.reached {
                until = position.branch.clone();
            }
            pages.push(page);
        }
        pages
    }
}

/// What a unit answers with while it is put together.
struct PageOfUnit<'a> {
    table: &'a MovingTable,
    source: LaneSource,
    names_every_branch: bool,
    /// How many rows the page may hold.
    rows: usize,
    branches: Vec<FramedBranch>,
    positions: Vec<u64>,
    reached: Option<StateTableBranchPosition>,
}

impl PageOfUnit<'_> {
    /// Reads what the unit has after `after`, through the branch `until`. The page can end after
    /// each row and each branch, as one does whose time is up.
    fn read(
        mut self,
        after: Option<&StateTableBranchPosition>,
        until: Option<&BranchKeyPosition>,
        entropy: &mut Entropy<'_>,
    ) -> FramedPage {
        let table = self.table;
        for (index, branch) in table.branches.iter().enumerate() {
            if until.is_some_and(|until| branch.key > *until) {
                break;
            }
            let Some(rows) = unread_rows(branch, self.source, after) else {
                continue;
            };
            if !self.read_branch(index, rows, entropy) {
                let reached = self.reached.take();
                return self.ended(StateTableReach::Branch(
                    reached.assured("a page ends early only once it has come further"),
                ));
            }
        }
        self.ended(StateTableReach::End)
    }

    /// Reads `rows` of a branch, and answers whether the page goes on after them.
    fn read_branch(
        &mut self,
        index: usize,
        rows: UnreadRows<'_>,
        entropy: &mut Entropy<'_>,
    ) -> bool {
        let table = self.table;
        let key = Some(table.branches[index].key.clone());
        let mut framed = FramedBranch {
            key: key.clone(),
            rank: self.source.rank(table.partitions, rows.copy.origin),
            first_row: self.positions.len(),
            frames: Vec::new(),
        };
        let mut goes_on = !self.is_out_of_time(entropy);
        for &sequence in rows.copy.rows.iter().filter(|row| rows.are_unread(**row)) {
            if !goes_on || self.positions.len() == self.rows {
                goes_on = false;
                break;
            }
            let row = TableRow {
                branch: index,
                sequence,
            };
            framed.frames.push(row.frame());
            self.positions.push(sequence);
            self.reached = Some(StateTableBranchPosition {
                branch: key.clone(),
                rows: StateTableBranchRows::Through(StateTableRowPosition::Sequence(sequence)),
            });
            goes_on = !self.is_out_of_time(entropy);
        }
        if goes_on {
            self.reached = Some(StateTableBranchPosition {
                branch: key,
                rows: StateTableBranchRows::All,
            });
        }
        if !framed.frames.is_empty() || goes_on && self.names_every_branch {
            self.branches.push(framed);
        }
        goes_on
    }

    /// Whether the time of a page is up, which it never is before the page has come further than
    /// where it began.
    fn is_out_of_time(&self, entropy: &mut Entropy<'_>) -> bool {
        self.reached.is_some() && entropy.up_to(7) == 7
    }

    fn ended(self, reached: StateTableReach) -> FramedPage {
        FramedPage {
            branches: self.branches,
            positions: StateTableRowPositions::Sequences(self.positions),
            reached,
            branch_failures: Vec::new(),
        }
    }
}

/// The rows of one unit's copy that a read has not come to.
struct UnreadRows<'a> {
    copy: &'a UnitCopy,
    /// The last row the read has examined of the branch.
    examined: Option<u64>,
}

impl UnreadRows<'_> {
    fn are_unread(&self, sequence: u64) -> bool {
        self.examined.is_none_or(|examined| sequence > examined)
    }
}

/// What `source` has of `branch` for a read that goes on after `after`, or nothing when the read
/// is past the branch or the unit does not have it.
fn unread_rows<'a>(
    branch: &'a MovingBranch,
    source: LaneSource,
    after: Option<&StateTableBranchPosition>,
) -> Option<UnreadRows<'a>> {
    let mut examined = None;
    if let Some(StateTableBranchPosition { branch: key, rows }) = after {
        let key = key.as_ref().assured("every branch of the model has a key");
        if branch.key < *key {
            return None;
        }
        if branch.key == *key {
            let StateTableBranchRows::Through(row) = rows else {
                return None;
            };
            let StateTableRowPosition::Sequence(row) = row else {
                panic!("the rows of the model stand at their sequence");
            };
            examined = Some(*row);
        }
    }
    let copy = branch.copy(source)?;
    Some(UnreadRows { copy, examined })
}

/// A row a reply returned, and the lane it came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ReturnedRow {
    lane: StateTableLane,
    row: TableRow,
}

/// A read in replies of a few rows, each planned from where the one before it came to.
#[derive(Default)]
struct Read {
    position: Option<StateTablePosition>,
    returned: Vec<ReturnedRow>,
}

impl Read {
    /// Reads one reply, and answers whether it came to the end of the table.
    fn reply(&mut self, table: &mut MovingTable, entropy: &mut Entropy<'_>) -> bool {
        let UnreadLanes { lanes, mut after } = table
            .partitions
            .unread(&table.units, PartitionLookup::All, self.position.as_ref())
            .assured("a table keeps the lane a read has come to");
        let mut room = ReplyRoom {
            rows: entropy.count(3) + 1,
            bytes: 1 << 20,
        };
        for lane in lanes {
            loop {
                if room.rows == 0 {
                    return false;
                }
                let pages = table.pages(&lane, after.as_ref(), room.rows, entropy);
                let round = merged(pages, room, &Cancellation::cooperative())
                    .assured("the rank of a copy says which one the branch is");
                let MergedRound {
                    frames,
                    room: left,
                    reached,
                    branch_failures: _,
                } = round.assured("a reply that is not full has room for a row");
                for frame in frames {
                    let row = table.admitted.get(&frame.bytes()[..]).copied();
                    self.returned.push(ReturnedRow {
                        lane: lane.id,
                        row: row.assured("a reply holds rows the table had"),
                    });
                }
                room = left;
                self.move_on_to(StateTablePosition {
                    lane: lane.id,
                    reached: reached.clone(),
                });
                after = match reached {
                    StateTableReach::End => None,
                    StateTableReach::Branch(next) => Some(next),
                };
                if after.is_none() {
                    break;
                }
            }
        }
        true
    }

    /// Goes on from `next`. A read that did not come further with every round might never end.
    fn move_on_to(&mut self, next: StateTablePosition) {
        if let Some(last) = &self.position {
            let further = match (&last.reached, &next.reached) {
                _ if next.lane != last.lane => next.lane > last.lane,
                (StateTableReach::End, _) => false,
                (StateTableReach::Branch(_), StateTableReach::End) => true,
                (StateTableReach::Branch(last), StateTableReach::Branch(next)) => {
                    next.follows(last)
                }
            };
            assert!(further, "a round came from {last:?} to {next:?}");
        }
        self.position = Some(next);
    }
}

fn read_a_table_whose_keys_move(entropy: &mut Entropy<'_>) {
    let mut table = MovingTable::drawn(entropy);
    let mut read = Read::default();
    while !read.reply(&mut table, entropy) {
        if table.is_running() && entropy.flag() {
            table.end_change();
        }
    }
    let Read { returned, .. } = read;
    assert!(
        returned.is_sorted_by(|earlier, later| earlier < later),
        "rows come in the order of their lanes, keys and numbers: {returned:?}"
    );
    let mut rows = BTreeSet::new();
    for ReturnedRow { row, .. } in &returned {
        assert!(rows.insert(*row), "{row:?} came twice: {returned:?}");
    }
    let missing: Vec<_> = table.lasting.difference(&rows).collect();
    assert!(missing.is_empty(), "{missing:?} never came: {returned:?}");
    let old: Vec<_> = table.gone.intersection(&rows).collect();
    assert!(
        old.is_empty(),
        "{old:?} came after they were gone: {returned:?}"
    );
}

#[test]
fn bolero_a_row_comes_once_while_the_keys_of_its_table_move() {
    bolero::check!()
        .with_iterations(2048)
        .with_max_len(256)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            read_a_table_whose_keys_move(arbitrary.entropy());
        });
}
