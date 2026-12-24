//! How long one reply of a state table read looks for rows, and how long it waits for others.
//!
//! Layer: control plane.
//! - **Owns.** The time of a reply, the part of it each unit has when several are asked about one
//!   stretch of keys, and how long a page may wait before it has anything to answer with.
//! - **Depends on.** The time limit of a read, and the monotonic clock.
//! - **Must not know.** Which units are asked, what a page waits for, or what it finds.
//!
//! A reply brings the read further once every unit of a round has answered, and no earlier. The
//! first round therefore runs to its end, however long asking all of its units takes. Were it given
//! up when the time is over, the next reply would begin at the same place and be given up there
//! too, and the read would never go on. A reply that has brought the read further asks for nothing
//! more once its time is over.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::StreamRequestWait;
use nervix_primitives::time::Instant;

/// The time of one reply.
#[derive(Debug, Clone, Copy)]
pub(super) struct ReplyTime {
    /// How long the reply looks for rows, and the longest it waits for anything on the way to them.
    limit: Duration,
    /// The instant the reply stops looking for rows.
    deadline: Instant,
}

/// The time of one round, which asks every unit that can hold a stretch of a lane for a page of it,
/// one after another.
#[derive(Debug, Clone, Copy)]
pub(super) struct RoundTime {
    /// The instant the reply stops looking for rows.
    deadline: Instant,
    /// What each unit has at least, in a round the reply cannot do without.
    least: Option<LeastTime>,
}

/// What a unit of a first round has at least, however late its turn comes.
#[derive(Debug, Clone, Copy)]
struct LeastTime {
    /// To look for rows: an equal part of the time there was when the round began.
    looks_for: Duration,
    /// To wait for others.
    waits_for: Duration,
}

/// How long a unit may take for one page.
#[derive(Debug, Clone, Copy)]
pub(super) struct PageTime {
    /// The instant the unit stops examining rows and answers with what it has.
    pub(super) deadline: Instant,
    /// The instant a page that has examined nothing is given up, if it only waits until then. What
    /// it waits for is the committed state of its plan, this node to run its unit so, a branch
    /// table, memory, a permit or another task. The time it works itself moves the instant on.
    pub(super) begins_by: Instant,
}

impl ReplyTime {
    /// The time of a reply that begins now and looks for rows as long as `limit`.
    pub(super) fn beginning(limit: Duration) -> Self {
        Self {
            limit,
            deadline: after(Instant::now(), limit),
        }
    }

    pub(super) fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Whether the reply looks for no more rows.
    pub(super) fn is_over(&self) -> bool {
        Instant::now() >= self.deadline
    }

    /// The longest the reply waits for memory of its own once a unit has answered. A page that a
    /// unit looked for until the reply's time was over is worth that wait as much as any other.
    pub(super) fn waits_for_memory(&self) -> Duration {
        self.limit
    }

    /// The time of a round over `units` units that brings the read further for the first time.
    pub(super) fn first_round(&self, units: usize) -> RoundTime {
        let looks_for = self
            .deadline
            .saturating_duration_since(Instant::now())
            .checked_div(counted(units))
            .assured("every lane has a unit that can hold its branches");
        RoundTime {
            deadline: self.deadline,
            least: Some(LeastTime {
                looks_for,
                waits_for: self.limit,
            }),
        }
    }

    /// The time of a round the reply can do without, which ends with the reply's time.
    pub(super) fn later_round(&self) -> RoundTime {
        RoundTime {
            deadline: self.deadline,
            least: None,
        }
    }
}

impl RoundTime {
    /// The time of the next page, while `left` units have not answered, the one of this page
    /// included. Each has an equal part of the time that is left, so the first ones cannot use up
    /// the time of every reply, and what they leave goes to the others.
    pub(super) fn page(&self, left: usize) -> PageTime {
        let now = Instant::now();
        let part = self
            .deadline
            .saturating_duration_since(now)
            .checked_div(counted(left))
            .assured("a unit that is asked for a page has not answered");
        match self.least {
            Some(least) => PageTime {
                deadline: after(now, part.max(least.looks_for)),
                begins_by: after(now, least.waits_for),
            },
            None => PageTime {
                deadline: after(now, part),
                begins_by: self.deadline,
            },
        }
    }
}

impl PageTime {
    /// The time of a page another node asks for, whose request may wait here as `wait` says and
    /// has the page examine rows for `examines_for`. Both run from the request's arrival. Nothing
    /// when that is longer than this node's clock can tell.
    pub(super) fn of(wait: StreamRequestWait, examines_for: Duration) -> Option<Self> {
        Some(Self {
            deadline: wait.arrived_at().checked_add(examines_for)?,
            begins_by: wait.ends_at(),
        })
    }

    /// How long the owner of the unit on another node may examine rows, from now on.
    pub(super) fn examines_for(self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }
}

/// The instant `time`, which is a read's limit or a part of it, after `now`.
fn after(now: Instant, time: Duration) -> Instant {
    now.checked_add(time)
        .assured("a read's time limit is a setting that a clock can tell")
}

fn counted(units: usize) -> u32 {
    u32::try_from(units).assured("a table has fewer units than u32 counts")
}

#[cfg(test)]
mod tests {
    use nervix_primitives::time::advance;

    use super::*;

    const LIMIT: Duration = Duration::from_secs(10);

    /// How long the unit of `page` may look for rows, and how long it may wait for others.
    fn as_of_now(page: PageTime) -> (Duration, Duration) {
        let waits_for = page.begins_by.saturating_duration_since(Instant::now());
        (page.examines_for(), waits_for)
    }

    /// Asking a unit costs time of its own, and so does what it waits for. With many units that
    /// alone can take longer than the read's time limit. Each of them still has its equal part of
    /// the time to look for rows and all of the time to wait, or no reply would ever get past them.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_first_round_leaves_every_unit_its_part_however_many_there_are() {
        const UNITS: u32 = 1_000;
        let units = usize::try_from(UNITS).assured("a thousand fits usize");
        let reply = ReplyTime::beginning(LIMIT);
        let round = reply.first_round(units);
        for left in (1..=units).rev() {
            let (looks_for, waits_for) = as_of_now(round.page(left));
            assert_eq!(looks_for, LIMIT / UNITS, "{left} units are left");
            assert_eq!(waits_for, LIMIT, "{left} units are left");
            // Every unit takes all of its part, and as much again to be asked.
            advance(2 * looks_for).await;
        }
        assert!(reply.is_over());
    }

    /// The parts are equal as long as every unit takes its own. A unit that answers sooner leaves
    /// its time to those asked after it.
    #[nervix_primitives::test(start_paused = true)]
    async fn what_a_unit_leaves_of_its_time_goes_to_the_others() {
        for first in [true, false] {
            let reply = ReplyTime::beginning(LIMIT);
            let round = if first {
                reply.first_round(4)
            } else {
                reply.later_round()
            };
            let mut left = LIMIT;
            assert_eq!(as_of_now(round.page(4)).0, left / 4);
            // The first unit answers at once, and the second takes all it has.
            let second = as_of_now(round.page(3)).0;
            assert_eq!(second, left / 3);
            advance(second).await;
            left = left
                .checked_sub(second)
                .assured("a part is no longer than the whole");
            assert_eq!(as_of_now(round.page(2)).0, left / 2);
            assert_eq!(as_of_now(round.page(1)).0, left);
        }
    }

    /// A reply that has brought the read further loses nothing when it ends, so its later rounds
    /// neither look nor wait past its time.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_later_round_ends_with_the_time_of_its_reply() {
        let reply = ReplyTime::beginning(LIMIT);
        let round = reply.later_round();
        advance(LIMIT / 2).await;
        assert!(!reply.is_over());
        assert_eq!(as_of_now(round.page(5)), (LIMIT / 10, LIMIT / 2));

        advance(LIMIT).await;
        assert!(reply.is_over());
        assert_eq!(
            as_of_now(round.page(5)),
            (Duration::ZERO, Duration::ZERO),
            "no time is left to look or to wait"
        );
    }

    /// A table read alone from its one unit has the reply's own time and no more, however long
    /// planning took.
    #[nervix_primitives::test(start_paused = true)]
    async fn the_one_unit_of_a_round_looks_for_rows_until_the_reply_ends() {
        let reply = ReplyTime::beginning(LIMIT);
        advance(LIMIT / 4).await;
        let round = reply.first_round(1);
        let page = round.page(1);
        assert_eq!(page.deadline, reply.deadline());
        assert_eq!(as_of_now(page).1, LIMIT, "its waits are its own");
    }

    /// The time an owner takes to read a request is part of the time its reader gave the page.
    #[nervix_primitives::test(start_paused = true)]
    async fn the_time_of_a_page_for_another_node_runs_from_its_request() {
        let wait = StreamRequestWait::beginning(LIMIT).assured("a clock can tell ten seconds");
        advance(LIMIT / 5).await;
        let page = PageTime::of(wait, LIMIT / 2).assured("a clock can tell five seconds");
        assert_eq!(as_of_now(page), (LIMIT / 10 * 3, LIMIT / 5 * 4));

        assert!(
            PageTime::of(wait, Duration::MAX).is_none(),
            "no clock tells the end of all time"
        );
    }
}
