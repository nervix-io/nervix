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

/// Whatever a node can have in motion, without the time at which it finished the last message.
fn any_work() -> NodeWork {
    // The owner only compares the counts of one node, and a proof looks at fewer moments than this
    // type has values.
    let taken: u8 = kani::any();
    NodeWork {
        draining: kani::any(),
        accepted: kani::any(),
        generated: kani::any(),
        taken: u64::from(taken),
        finished_at: None,
    }
}

/// Whatever a node that had `before` can have in motion later, whatever number of messages it
/// started, took from another node, passed on and finished in between.
fn any_work_after(before: NodeWork) -> NodeWork {
    let now = any_work();
    kani::assume(now.taken >= before.taken);
    // What a node has in motion it had before, unless it took something.
    kani::assume(now.taken > before.taken || now.is_idle() || !before.is_idle());
    // A node never forgets that the branch is draining.
    kani::assume(now.draining || !before.draining);
    now
}

/// Any moment that can follow `earlier`.
fn any_moment_after(earlier: Moment) -> Moment {
    let later = [
        any_work_after(earlier[0]),
        any_work_after(earlier[1]),
        any_work_after(earlier[2]),
    ];
    let took = |node: usize| later[node].taken > earlier[node].taken;
    let started = |node: usize| took(node) && !earlier[node].draining;
    // A node takes what a message in motion somewhere gives rise to. With none in motion, the first
    // one starts on a node that has not heard that the branch is draining.
    kani::assume(
        in_motion(earlier)
            || !(took(0) || took(1) || took(2))
            || started(0)
            || started(1)
            || started(2),
    );
    later
}

fn in_motion([first, second, third]: Moment) -> bool {
    !(first.is_idle() && second.is_idle() && third.is_idle())
}

/// What a node answers that is asked while these three moments pass.
fn any_answer(first: NodeWork, second: NodeWork, third: NodeWork) -> NodeWork {
    if kani::any() {
        first
    } else if kani::any() {
        second
    } else {
        third
    }
}

/// A branch counts as drained only when nothing of it is in motion and nothing can start any more.
#[kani::proof]
fn a_drained_branch_has_nothing_in_motion_and_starts_nothing() {
    // Each node answered the first round at a time of its own.
    let before = [any_work(), any_work(), any_work()];
    let between = [
        any_work_after(before[0]),
        any_work_after(before[1]),
        any_work_after(before[2]),
    ];
    let first = any_moment_after(between);
    let second = any_moment_after(first);
    let third = any_moment_after(second);
    let now = [
        any_answer(first[0], second[0], third[0]),
        any_answer(first[1], second[1], third[1]),
        any_answer(first[2], second[2], third[2]),
    ];
    let decision = decide_draining_branch((0..NODES).map(|node| NodeRounds {
        before: Some(before[node]),
        now: now[node],
    }));
    kani::cover!(decision == DrainingBranch::Drained);
    kani::cover!(decision == DrainingBranch::Moving);
    kani::cover!(decision == DrainingBranch::Finishing);
    kani::cover!(decision == DrainingBranch::Unheard);
    if decision == DrainingBranch::Drained {
        assert!(!in_motion(third));
        assert!(third[0].draining && third[1].draining && third[2].draining);
    }
}

/// Whatever a node can answer at any time after the owner read its clock at `began`. `held` says
/// whether the node had something accepted in motion then. The node finished the last of what it had
/// accepted at `finished`, as `began` was read, or never had any.
fn any_answer_since(began: Timestamp, held: bool, finished: Timestamp) -> NodeWork {
    let finished_at = if kani::any() {
        Some(finished)
    } else if kani::any() {
        Some(began)
    } else {
        None
    };
    let answer = NodeWork {
        finished_at,
        ..any_work()
    };
    // A node that has nothing accepted any more finished the last of it since.
    kani::assume(answer.accepted || !held || answer.finished_at >= Some(began));
    answer
}

/// A branch counts as expired only when no accepted message was in motion as the round began.
///
/// Whatever passes between the nodes meanwhile, the node that held such a message as the round
/// began answers for it: it has the message still, or finished it since.
#[kani::proof]
fn an_expired_branch_had_no_accepted_message_when_the_round_began() {
    let now = Timestamp::from_unix_nanos(1 << 15);
    // Any time from 32,768 nanoseconds before `now` to 32,767 after it.
    let finished: u16 = kani::any();
    let finished = Timestamp::from_unix_nanos(i64::from(finished));
    let held: [bool; NODES] = kani::any();
    let answers = [
        any_answer_since(now, held[0], finished),
        any_answer_since(now, held[1], finished),
        any_answer_since(now, held[2], finished),
    ];
    let nanos: u32 = kani::any();
    kani::assume(nanos < 1_000_000_000);
    let ttl = Duration::new(kani::any(), nanos);
    kani::assume(!ttl.is_zero());
    let decision = decide_quiet_branch(now, ttl, (0..NODES).map(|node| answers[node]));
    kani::cover!(decision == QuietBranch::Expired);
    kani::cover!(decision == QuietBranch::IdleSince(now));
    kani::cover!(matches!(decision, QuietBranch::IdleSince(at) if at < now));
    if held[0] || held[1] || held[2] {
        assert!(decision != QuietBranch::Expired);
    }
}
