//! Proofs that the two choices about a quiet branch never overlook a message in motion.
//!
//! Layer: test harness.
//!
//! - **Owns.** What can become of a branch's messages on three nodes from one moment to a later one,
//!   and the claims about what the owner concludes from answers given at different moments.
//! - **Depends on.** The production choices.
//! - **Must not know.** How the runtime counts, asks or publishes.
//!
//! A moment is what every node would answer if all of them answered at once. The nodes answer one
//! after another, so the owner never sees a whole moment, only one node of each.

use std::time::Duration;

use nervix_models::Timestamp;

use super::{
    DrainingBranch, NodeRounds, NodeWork, QuietBranch, decide_draining_branch, decide_quiet_branch,
};

const NODES: usize = 3;

type Moment = [NodeWork; NODES];

fn any_moment() -> Moment {
    std::array::from_fn(|_| {
        let finished: Option<i8> = kani::any();
        NodeWork {
            draining: kani::any(),
            accepted: kani::any(),
            generated: kani::any(),
            taken: kani::any(),
            finished_at: finished.map(|at| Timestamp::from_unix_nanos(i64::from(at))),
        }
    })
}

/// Any moment that can follow `earlier`, whatever number of messages the nodes started, passed to
/// each other and finished in between.
fn any_moment_after(earlier: &Moment) -> Moment {
    let later = any_moment();
    let mut taken = false;
    let mut taken_unheard = false;
    for (before, now) in earlier.iter().zip(&later) {
        kani::assume(now.taken >= before.taken);
        let took = now.taken > before.taken;
        // What a node has in motion it had before, unless it took something.
        kani::assume(took || now.is_idle() || !before.is_idle());
        // A node never forgets that the branch is draining.
        kani::assume(now.draining || !before.draining);
        taken |= took;
        taken_unheard |= took && !before.draining;
    }
    // A node takes what a message in motion somewhere gives rise to. With none in motion, the first
    // one starts on a node that has not heard that the branch is draining.
    kani::assume(!taken || in_motion(earlier) || taken_unheard);
    later
}

/// Any moment that can follow `earlier`, both since the owner read its clock at `began`.
fn any_moment_of_the_round_after(earlier: &Moment, began: Timestamp) -> Moment {
    let later = any_moment_after(earlier);
    for (before, now) in earlier.iter().zip(&later) {
        kani::assume(now.finished_at >= before.finished_at);
        // A node that has nothing accepted any more finished the last of it since.
        kani::assume(now.accepted || !before.accepted || now.finished_at >= Some(began));
    }
    later
}

fn in_motion(moment: &Moment) -> bool {
    moment.iter().any(|node| !node.is_idle())
}

/// What the nodes answer when all of them are asked at once, each at one of `moments`.
fn answers(moments: [&Moment; NODES]) -> [NodeWork; NODES] {
    std::array::from_fn(|node| {
        let answered: usize = kani::any();
        kani::assume(answered < NODES);
        moments[answered][node]
    })
}

/// A branch counts as drained only when nothing of it is in motion and nothing can start.
#[kani::proof]
fn a_drained_branch_has_nothing_in_motion_and_starts_nothing() {
    let first = any_moment();
    let second = any_moment_after(&first);
    let third = any_moment_after(&second);
    let before = answers([&first, &second, &third]);
    let fourth = any_moment_after(&third);
    let fifth = any_moment_after(&fourth);
    let sixth = any_moment_after(&fifth);
    let now = answers([&fourth, &fifth, &sixth]);
    let decision = decide_draining_branch(std::array::from_fn::<_, NODES, _>(|node| NodeRounds {
        before: Some(before[node]),
        now: now[node],
    }));
    kani::cover!(decision == DrainingBranch::Drained);
    kani::cover!(decision == DrainingBranch::Moving);
    kani::cover!(decision == DrainingBranch::Finishing);
    kani::cover!(decision == DrainingBranch::Unheard);
    if decision == DrainingBranch::Drained {
        assert!(!in_motion(&sixth));
        assert!(!in_motion(&any_moment_after(&sixth)));
    }
}

/// A branch counts as expired only when no accepted message was in motion as the round began.
#[kani::proof]
fn an_expired_branch_had_no_accepted_message_when_the_round_began() {
    let now = Timestamp::from_unix_nanos(0);
    let began = any_moment();
    let first = any_moment_of_the_round_after(&began, now);
    let second = any_moment_of_the_round_after(&first, now);
    let third = any_moment_of_the_round_after(&second, now);
    let answers = answers([&first, &second, &third]);
    let nanos: u32 = kani::any();
    kani::assume(nanos < 1_000_000_000);
    let ttl = Duration::new(kani::any(), nanos);
    kani::assume(!ttl.is_zero());
    let decision = decide_quiet_branch(now, ttl, answers);
    kani::cover!(decision == QuietBranch::Expired);
    kani::cover!(decision == QuietBranch::IdleSince(now));
    kani::cover!(matches!(decision, QuietBranch::IdleSince(at) if at < now));
    if began.iter().any(|node| node.accepted) {
        assert!(decision != QuietBranch::Expired);
    }
}
