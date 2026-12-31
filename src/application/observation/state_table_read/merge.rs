//! How the pages of the units that can hold a lane's branches become one stretch of the lane.
//!
//! Layer: control plane.
//! - **Owns.** Which copy of a branch a reply holds when several units answered with one, and how
//!   far a lane has been read once a round of pages is put together.
//! - **Depends on.** Pages whose rows are Row frames already, the rank of each copy, and the
//!   positions of an ordered read.
//! - **Must not know.** How a page was fetched, what its rows hold, or which lane comes next.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::{iter::Peekable, vec};

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_client_wire::StateRowFrame;
use nervix_execution::Cancellation;
use nervix_models::{
    BranchKeyPosition, StateTableBranchFailure, StateTableBranchPosition, StateTableBranchRows,
    StateTableReach, StateTableRowPositions,
};

use super::lanes::CopyRank;

/// The page of one unit, its rows written as Row frames.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FramedPage {
    /// The branches the page names, in key order.
    pub(super) branches: Vec<FramedBranch>,
    /// Where each of the page's rows stands in its branch.
    pub(super) positions: StateTableRowPositions,
    /// How far the lane is examined in the unit, as far as `branches` holds the rows.
    pub(super) reached: StateTableReach,
    /// Per-branch WASM guest scan failures observed on this page.
    pub(super) branch_failures: Vec<StateTableBranchFailure>,
}

/// One unit's copy of a branch, and the rows a page holds of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FramedBranch {
    /// The branch, or nothing for unparametrized state.
    pub(super) key: Option<BranchKeyPosition>,
    pub(super) rank: CopyRank,
    /// The number of the copy's first row among the rows of its page.
    pub(super) first_row: usize,
    pub(super) frames: Vec<StateRowFrame>,
}

/// What a reply may still take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReplyRoom {
    pub(super) rows: usize,
    pub(super) bytes: usize,
}

/// The rows of one round and how far the lane has been read with them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MergedRound {
    pub(super) frames: Vec<StateRowFrame>,
    /// Per-branch WASM guest scan failures observed during this round.
    pub(super) branch_failures: Vec<StateTableBranchFailure>,
    /// What the reply may take after these rows.
    pub(super) room: ReplyRoom,
    pub(super) reached: StateTableReach,
}

/// Why the pages of a lane do not come together.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum MergeError {
    /// Nothing says which of the copies the branch is: an external system placed the key in two
    /// partitions in one epoch, and neither copy is where it belongs now. Input that claims the key
    /// decides it, and so does the end of one of the copies.
    #[error("two units hold equally recent copies of one branch")]
    Undecided,
    #[error("putting the pages of a lane together was cancelled")]
    Cancelled,
}

impl ReplyRoom {
    /// The room left after a row of `bytes`, when the reply has room for it.
    fn after(self, bytes: usize) -> Option<Self> {
        Some(Self {
            rows: self.rows.checked_sub(1)?,
            bytes: self.bytes.checked_sub(bytes)?,
        })
    }
}

/// How far one page has come, and where its rows stand.
struct PageEnd {
    positions: StateTableRowPositions,
    /// Nothing for a page that came to the end of the lane.
    end: Option<StateTableBranchPosition>,
}

/// A copy of a branch, and the number of the page it came with.
struct PageCopy {
    page: usize,
    copy: FramedBranch,
}

/// Puts the pages the units of a lane answered with, each from one position on, together in key
/// order. Answers nothing when the reply has no room for the first row.
///
/// A round holds a branch only once every page has come past it, because another unit may hold a
/// newer copy. It ends where the page ends that came least far, and what the other pages hold
/// beyond that is read again. A branch whose newest copy has no row for the reply adds none, also
/// when an older copy has.
pub(super) fn merged(
    pages: Vec<FramedPage>,
    room: ReplyRoom,
    cancellation: &Cancellation,
) -> error_stack::Result<Option<MergedRound>, MergeError> {
    let mut ends = Vec::with_capacity(pages.len());
    let mut copies = Vec::new();
    let mut branch_failures = Vec::new();
    let mut bound: Option<StateTableBranchPosition> = None;
    for (page, framed) in pages.into_iter().enumerate() {
        let FramedPage {
            branches,
            positions,
            reached,
            branch_failures: page_failures,
        } = framed;
        for failure in page_failures {
            if !branch_failures.contains(&failure) {
                branch_failures.push(failure);
            }
        }
        let end = match reached {
            StateTableReach::End => None,
            StateTableReach::Branch(end) => Some(end),
        };
        if let Some(end) = &end {
            let least = match &bound {
                Some(bound) => bound.follows(end),
                None => true,
            };
            if least {
                bound = Some(end.clone());
            }
        }
        ends.push(PageEnd { positions, end });
        copies.extend(branches.into_iter().map(|copy| PageCopy { page, copy }));
    }
    // Every page is in key order already, so this only interleaves them.
    copies.sort_by(|left, right| left.copy.key.cmp(&right.copy.key));
    let mut copies = copies.into_iter().peekable();
    let mut round = Round {
        frames: Vec::new(),
        branch_failures,
        room,
        reached: None,
    };
    while let Some(copy) = copies.next() {
        cancellation.check().change_context(MergeError::Cancelled)?;
        if let Some(bound) = &bound
            && copy.copy.key > bound.branch
        {
            break;
        }
        let PageCopy { page, copy } = newest(copy, &mut copies)?;
        if !round.take(copy, &ends[page]) {
            return Ok(round.ended());
        }
    }
    let reached = match (bound, round.reached.take()) {
        (None, _) => StateTableReach::End,
        // The branch the round ends in says itself how many of its rows the reply has.
        (Some(bound), Some(last)) if last.branch == bound.branch => StateTableReach::Branch(last),
        (Some(bound), _) => StateTableReach::Branch(bound),
    };
    Ok(Some(MergedRound {
        frames: round.frames,
        branch_failures: round.branch_failures,
        room: round.room,
        reached,
    }))
}

/// A round while its branches come together.
struct Round {
    frames: Vec<StateRowFrame>,
    branch_failures: Vec<StateTableBranchFailure>,
    room: ReplyRoom,
    /// How far the reply has the lane, or nothing until it has come past a branch or a row.
    reached: Option<StateTableBranchPosition>,
}

impl Round {
    /// Takes the rows of `copy`, whose page came as far as `page` says, and answers whether the
    /// reply had room for all of them.
    fn take(&mut self, copy: FramedBranch, page: &PageEnd) -> bool {
        let FramedBranch {
            key,
            first_row,
            frames,
            ..
        } = copy;
        let branch_start = self.frames.len();
        let mut taken_in_branch = 0_usize;
        for frame in frames {
            let Some(room) = self.room.after(frame.bytes().len()) else {
                if let Some((keep, rows)) =
                    page.positions.resumable_prefix(first_row, taken_in_branch)
                {
                    let keep_end = branch_start
                        .checked_add(keep)
                        .assured("kept prefix stays within frames");
                    for dropped in self.frames.drain(keep_end..) {
                        self.room.rows = self
                            .room
                            .rows
                            .checked_add(1)
                            .assured("restoring dropped row count fits usize");
                        self.room.bytes = self
                            .room
                            .bytes
                            .checked_add(dropped.bytes().len())
                            .assured("restoring dropped row bytes fits usize");
                    }
                    self.reached = Some(StateTableBranchPosition { branch: key, rows });
                } else {
                    for dropped in self.frames.drain(branch_start..) {
                        self.room.rows = self
                            .room
                            .rows
                            .checked_add(1)
                            .assured("restoring dropped row count fits usize");
                        self.room.bytes = self
                            .room
                            .bytes
                            .checked_add(dropped.bytes().len())
                            .assured("restoring dropped row bytes fits usize");
                    }
                }
                return false;
            };
            self.room = room;
            self.frames.push(frame);
            taken_in_branch = taken_in_branch
                .checked_add(1)
                .assured("branch frame count fits usize");
        }
        let rows = match &page.end {
            Some(end) if end.branch == key => end.rows.clone(),
            _ => StateTableBranchRows::All,
        };
        self.reached = Some(StateTableBranchPosition { branch: key, rows });
        true
    }

    /// The round as far as the reply had room for it, or nothing when it has not come anywhere.
    fn ended(self) -> Option<MergedRound> {
        Some(MergedRound {
            frames: self.frames,
            branch_failures: self.branch_failures,
            room: self.room,
            reached: StateTableReach::Branch(self.reached?),
        })
    }
}

/// The copy that counts among `first` and those of its branch that follow it.
fn newest(
    first: PageCopy,
    copies: &mut Peekable<vec::IntoIter<PageCopy>>,
) -> error_stack::Result<PageCopy, MergeError> {
    let mut newest = first;
    let mut undecided = false;
    while let Some(other) = copies.next_if(|other| other.copy.key == newest.copy.key) {
        if other.copy.rank < newest.copy.rank {
            continue;
        }
        undecided = other.copy.rank == newest.copy.rank;
        newest = other;
    }
    if undecided {
        return Err(Report::new(MergeError::Undecided));
    }
    Ok(newest)
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_client_wire::{SessionLimits, StateRowsEncoder};
    use nervix_models::{PartitionEpochNumber, StateTableRowPosition, Unit};

    use super::*;

    const ROOM: ReplyRoom = ReplyRoom {
        rows: 100,
        bytes: 1 << 20,
    };

    /// A row that says only its number.
    fn row(number: u32) -> StateRowFrame {
        let limits = SessionLimits::DEFAULT;
        let mut encoder = StateRowsEncoder::unparametrized(&limits);
        encoder
            .push_row(|writer| writer.push_u32(number))
            .assured("a row of one number is within every limit");
        encoder
            .finish(&limits)
            .assured("a row of one number is within every limit")
    }

    fn key(name: &str) -> Option<BranchKeyPosition> {
        Some(BranchKeyPosition::new(name.as_bytes().to_vec()))
    }

    fn sequence(number: u64) -> StateTableBranchRows {
        StateTableBranchRows::Through(StateTableRowPosition::Sequence(number))
    }

    fn at(name: &str, rows: StateTableBranchRows) -> StateTableReach {
        StateTableReach::Branch(StateTableBranchPosition {
            branch: key(name),
            rows,
        })
    }

    /// The rank of a branch the unit held before the partition count changed.
    fn before(unit: u32) -> CopyRank {
        CopyRank::Waiting {
            epoch: Some(PartitionEpochNumber::FIRST),
            belongs: Some(Unit::partition(unit)),
        }
    }

    /// The rank of a branch that input has moved to the unit.
    fn moved(unit: u32) -> CopyRank {
        CopyRank::Claimed {
            unit: Unit::partition(unit),
        }
    }

    /// A page of branches with their ranks and the sequence numbers of their rows, which are also
    /// what the rows say.
    fn page(branches: &[(&str, CopyRank, &[u32])], reached: StateTableReach) -> FramedPage {
        let mut framed = Vec::new();
        let mut positions = Vec::new();
        for (name, rank, rows) in branches {
            framed.push(FramedBranch {
                key: key(name),
                rank: *rank,
                first_row: positions.len(),
                frames: rows.iter().map(|number| row(*number)).collect(),
            });
            positions.extend(rows.iter().map(|number| u64::from(*number)));
        }
        FramedPage {
            branches: framed,
            positions: StateTableRowPositions::Sequences(positions),
            reached,
            branch_failures: Vec::new(),
        }
    }

    fn put_together(pages: Vec<FramedPage>, room: ReplyRoom) -> Option<MergedRound> {
        merged(pages, room, &Cancellation::cooperative())
            .assured("the copies of these pages have different ranks")
    }

    fn rows(numbers: &[u32]) -> Vec<StateRowFrame> {
        numbers.iter().map(|number| row(*number)).collect()
    }

    #[test]
    fn the_pages_of_a_lane_come_together_in_key_order() {
        let round = put_together(
            vec![
                page(
                    &[("acme", before(0), &[1, 2]), ("cobalt", before(0), &[5])],
                    StateTableReach::End,
                ),
                page(&[("beta", moved(4), &[3, 4])], StateTableReach::End),
            ],
            ROOM,
        )
        .assured("the reply has room for every row");
        assert_eq!(round.frames, rows(&[1, 2, 3, 4, 5]));
        assert_eq!(round.reached, StateTableReach::End);
        assert_eq!(round.room.rows, 95);
    }

    #[test]
    fn a_round_ends_where_the_page_ends_that_came_least_far() {
        let round = put_together(
            vec![
                page(
                    &[("acme", before(0), &[1]), ("delta", before(0), &[9])],
                    StateTableReach::End,
                ),
                page(
                    &[("beta", moved(4), &[3])],
                    at("beta", StateTableBranchRows::All),
                ),
            ],
            ROOM,
        )
        .assured("the reply has room for every row");
        // The second unit may hold a newer copy of the branch, or one in front of it.
        assert_eq!(round.frames, rows(&[1, 3]));
        assert_eq!(round.reached, at("beta", StateTableBranchRows::All));
    }

    #[test]
    fn a_page_that_passed_branches_without_a_row_still_moves_the_read_on() {
        let round = put_together(
            vec![page(
                &[("acme", before(0), &[1])],
                at("omega", StateTableBranchRows::All),
            )],
            ROOM,
        )
        .assured("the reply has room for every row");
        assert_eq!(round.frames, rows(&[1]));
        assert_eq!(round.reached, at("omega", StateTableBranchRows::All));

        let round = put_together(vec![page(&[], at("omega", sequence(12)))], ROOM)
            .assured("the round holds no row");
        assert!(round.frames.is_empty());
        assert_eq!(round.reached, at("omega", sequence(12)));
        assert_eq!(round.room, ROOM);
    }

    #[test]
    fn the_newest_copy_of_a_branch_is_the_branch() {
        let round = put_together(
            vec![
                page(&[("acme", before(1), &[1, 2])], StateTableReach::End),
                page(&[("acme", moved(5), &[2, 3])], StateTableReach::End),
            ],
            ROOM,
        )
        .assured("the reply has room for every row");
        assert_eq!(round.frames, rows(&[2, 3]));

        // The condition selects no row of the newest copy, and an old one does not stand in.
        let round = put_together(
            vec![
                page(&[("acme", moved(5), &[])], StateTableReach::End),
                page(&[("acme", before(1), &[1, 2])], StateTableReach::End),
            ],
            ROOM,
        )
        .assured("the round holds no row");
        assert!(round.frames.is_empty());
        assert_eq!(round.reached, StateTableReach::End);
    }

    #[test]
    fn the_page_of_the_newest_copy_says_how_far_its_branch_is_read() {
        // The copy that does not count was read only in part, which says nothing of the other.
        let round = put_together(
            vec![
                page(&[("acme", before(1), &[1])], at("acme", sequence(1))),
                page(
                    &[("acme", moved(5), &[1, 2, 3]), ("beta", moved(5), &[4])],
                    StateTableReach::End,
                ),
            ],
            ROOM,
        )
        .assured("the reply has room for every row");
        assert_eq!(round.frames, rows(&[1, 2, 3]));
        assert_eq!(round.reached, at("acme", StateTableBranchRows::All));

        let round = put_together(
            vec![
                page(
                    &[("acme", before(1), &[1, 2, 3]), ("beta", before(1), &[4])],
                    StateTableReach::End,
                ),
                page(&[("acme", moved(5), &[1, 2])], at("acme", sequence(2))),
            ],
            ROOM,
        )
        .assured("the reply has room for every row");
        assert_eq!(round.frames, rows(&[1, 2]));
        assert_eq!(round.reached, at("acme", sequence(2)));
    }

    #[test]
    fn a_full_reply_says_which_row_it_ends_with() {
        let pages = || {
            vec![page(
                &[
                    ("acme", before(0), &[1, 2]),
                    ("beta", before(0), &[]),
                    ("cobalt", before(0), &[7, 8]),
                ],
                StateTableReach::End,
            )]
        };
        let with_rows = |rows| ReplyRoom { rows, ..ROOM };
        let round = put_together(pages(), with_rows(1)).assured("one row has room");
        assert_eq!(round.frames, rows(&[1]));
        assert_eq!(round.reached, at("acme", sequence(1)));
        assert_eq!(round.room.rows, 0);
        // The branch without a row is behind the reply as well.
        let round = put_together(pages(), with_rows(2)).assured("two rows have room");
        assert_eq!(round.frames, rows(&[1, 2]));
        assert_eq!(round.reached, at("beta", StateTableBranchRows::All));
        // The last row ends the table with the reply.
        let round = put_together(pages(), with_rows(4)).assured("every row has room");
        assert_eq!(round.reached, StateTableReach::End);

        let bytes = row(1).bytes().len();
        let room = ReplyRoom {
            rows: 100,
            bytes: 3 * bytes,
        };
        let round = put_together(pages(), room).assured("three rows have room");
        assert_eq!(round.frames, rows(&[1, 2, 7]));
        assert_eq!(round.reached, at("cobalt", sequence(7)));
        assert_eq!(round.room.bytes, 0);
    }

    #[test]
    fn a_reply_without_room_for_the_first_row_has_no_round() {
        let room = ReplyRoom {
            rows: 100,
            bytes: row(1).bytes().len() - 1,
        };
        let pages = vec![page(&[("acme", before(0), &[1])], StateTableReach::End)];
        assert_eq!(put_together(pages, room), None);
        // A branch in front of the row is behind the reply, so there is something to go on from.
        let pages = vec![page(
            &[("acme", before(0), &[]), ("beta", before(0), &[1])],
            StateTableReach::End,
        )];
        let round = put_together(pages, room).assured("the round comes past the first branch");
        assert!(round.frames.is_empty());
        assert_eq!(round.reached, at("acme", StateTableBranchRows::All));
    }

    #[test]
    fn unparametrized_state_is_one_branch() {
        let page = FramedPage {
            branches: vec![FramedBranch {
                key: None,
                rank: CopyRank::Claimed { unit: Unit::SINGLE },
                first_row: 0,
                frames: rows(&[1, 2]),
            }],
            positions: StateTableRowPositions::Sequences(vec![1, 2]),
            reached: StateTableReach::End,
            branch_failures: Vec::new(),
        };
        let round = put_together(vec![page], ReplyRoom { rows: 1, ..ROOM })
            .assured("the first row has room");
        assert_eq!(
            round.reached,
            StateTableReach::Branch(StateTableBranchPosition {
                branch: None,
                rows: sequence(1),
            })
        );
    }

    #[test]
    fn nothing_decides_between_equally_recent_copies() {
        let pages = |end| {
            vec![
                page(&[("beta", before(1), &[1])], StateTableReach::End),
                page(&[("beta", before(1), &[1])], end),
            ]
        };
        let undecided = merged(
            pages(StateTableReach::End),
            ROOM,
            &Cancellation::cooperative(),
        )
        .expect_err("the copies have one rank");
        assert_eq!(*undecided.current_context(), MergeError::Undecided);
        // A branch the round does not come to is decided when the read comes to it.
        let round = merged(
            pages(at("acme", StateTableBranchRows::All)),
            ROOM,
            &Cancellation::cooperative(),
        )
        .assured("the round ends in front of the branch");
        assert!(round.is_some());
        // A newer copy decides whatever the older ones are.
        let mut pages = pages(StateTableReach::End);
        pages.push(page(&[("beta", moved(3), &[2])], StateTableReach::End));
        let round = put_together(pages, ROOM).assured("the reply has room for every row");
        assert_eq!(round.frames, rows(&[2]));
    }
}
