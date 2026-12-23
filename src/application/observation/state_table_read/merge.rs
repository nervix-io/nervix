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

use nervix_client_wire::StateRowFrame;
use nervix_models::{
    BranchKeyPosition, StateTableBranchPosition, StateTableBranchRows, StateTableReach,
    StateTableRowPositions,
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
    /// What the reply may take after these rows.
    pub(super) room: ReplyRoom,
    /// Nothing when the round has not come further than where it began.
    pub(super) reached: Option<StateTableReach>,
}

/// Two units answered with equally recent copies of one branch, and nothing says which of them the
/// branch is. One of them is on its way out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("two units hold equally recent copies of one branch")]
pub(super) struct UndecidedCopies;

impl ReplyRoom {
    /// The room left after a row of `bytes`, when the reply has room for it.
    fn after(self, bytes: usize) -> Option<Self> {
        Some(Self {
            rows: self.rows.checked_sub(1)?,
            bytes: self.bytes.checked_sub(bytes)?,
        })
    }
}

/// A page during the merge.
struct MergedPage {
    branches: Peekable<vec::IntoIter<FramedBranch>>,
    positions: StateTableRowPositions,
    /// Where the page ends, unless it ends with the lane.
    end: Option<StateTableBranchPosition>,
}

/// The copy of a branch that counts, and the number of its page.
struct ChosenCopy {
    page: usize,
    copy: FramedBranch,
}

/// Puts the pages the units of a lane answered with, each from one position on, together in key
/// order.
///
/// A round holds a branch only once every page has come past it, because another unit may hold a
/// newer copy. It ends where the page ends that came least far, and what the other pages hold
/// beyond that is read again. A branch whose newest copy has no row for the reply adds none, also
/// when an older copy has.
pub(super) fn merged(
    pages: Vec<FramedPage>,
    room: ReplyRoom,
) -> Result<MergedRound, UndecidedCopies> {
    let mut merged = Vec::with_capacity(pages.len());
    let mut bound: Option<StateTableBranchPosition> = None;
    for page in pages {
        let FramedPage {
            branches,
            positions,
            reached,
        } = page;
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
        merged.push(MergedPage {
            branches: branches.into_iter().peekable(),
            positions,
            end,
        });
    }
    let mut round = MergedRound {
        frames: Vec::new(),
        room,
        reached: None,
    };
    while let Some(key) = next_key(&mut merged) {
        if let Some(bound) = &bound
            && key > bound.branch
        {
            break;
        }
        let ChosenCopy { page, copy } = chosen_copy(&mut merged, &key)?;
        let page = &merged[page];
        let mut taken = None;
        for (index, frame) in copy.frames.into_iter().enumerate() {
            let Some(room) = round.room.after(frame.bytes().len()) else {
                if let Some(rows) = taken {
                    round.reached = Some(StateTableReach::Branch(StateTableBranchPosition {
                        branch: key,
                        rows,
                    }));
                }
                return Ok(round);
            };
            round.room = room;
            round.frames.push(frame);
            taken = page.positions.through(copy.first_row + index);
        }
        let rows = match &page.end {
            Some(end) if end.branch == key => end.rows,
            _ => StateTableBranchRows::All,
        };
        round.reached = Some(StateTableReach::Branch(StateTableBranchPosition {
            branch: key,
            rows,
        }));
    }
    round.reached = Some(match (bound, round.reached.take()) {
        (None, _) => StateTableReach::End,
        // The branch the round ends in says itself how many of its rows the reply has.
        (Some(bound), Some(StateTableReach::Branch(last))) if last.branch == bound.branch => {
            StateTableReach::Branch(last)
        }
        (Some(bound), _) => StateTableReach::Branch(bound),
    });
    Ok(round)
}

/// The first branch any page still names.
fn next_key(pages: &mut [MergedPage]) -> Option<Option<BranchKeyPosition>> {
    let mut least: Option<&Option<BranchKeyPosition>> = None;
    for page in pages {
        let Some(branch) = page.branches.peek() else {
            continue;
        };
        if least.is_none_or(|least| branch.key < *least) {
            least = Some(&branch.key);
        }
    }
    least.cloned()
}

/// Takes the copies of `key` out of the pages and keeps the one that counts.
fn chosen_copy(
    pages: &mut [MergedPage],
    key: &Option<BranchKeyPosition>,
) -> Result<ChosenCopy, UndecidedCopies> {
    let mut chosen: Option<ChosenCopy> = None;
    let mut undecided = false;
    for (page, merged) in pages.iter_mut().enumerate() {
        let Some(copy) = merged.branches.next_if(|branch| branch.key == *key) else {
            continue;
        };
        if let Some(chosen) = &chosen {
            if copy.rank < chosen.copy.rank {
                continue;
            }
            undecided = copy.rank == chosen.copy.rank;
        }
        chosen = Some(ChosenCopy { page, copy });
    }
    match chosen {
        Some(chosen) if !undecided => Ok(chosen),
        _ => Err(UndecidedCopies),
    }
}
