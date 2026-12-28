use std::time::Duration;

use nervix_models::Timestamp;

use super::{
    DrainingBranch, NodeRounds, NodeWork, QuietBranch, decide_draining_branch, decide_quiet_branch,
};

const TTL: Duration = Duration::from_secs(10);

/// A node that heard that the branch is draining and has nothing of it in motion.
const DRAINING: NodeWork = NodeWork {
    draining: true,
    ..NodeWork::UNKNOWN
};

fn second(second: i64) -> Timestamp {
    Timestamp::from_unix_nanos(second * 1_000_000_000)
}

/// A node on which the branch lives and which finished its last accepted message at `finished_at`.
fn idle(finished_at: Option<i64>) -> NodeWork {
    NodeWork {
        finished_at: finished_at.map(second),
        ..NodeWork::UNKNOWN
    }
}

fn rounds(before: NodeWork, now: NodeWork) -> NodeRounds {
    NodeRounds {
        before: Some(before),
        now,
    }
}

#[test]
fn a_branch_with_an_accepted_message_in_motion_anywhere_is_idle_from_now_on() {
    let busy = NodeWork {
        accepted: true,
        ..idle(None)
    };
    assert_eq!(
        decide_quiet_branch(second(100), TTL, [idle(Some(3)), busy, idle(Some(99))]),
        QuietBranch::IdleSince(second(100))
    );
}

#[test]
fn the_ttl_counts_from_the_last_finished_message_of_any_node() {
    let nodes = [idle(Some(3)), idle(Some(91)), idle(None), idle(Some(20))];
    assert_eq!(
        decide_quiet_branch(second(100), TTL, nodes),
        QuietBranch::IdleSince(second(91))
    );
    assert_eq!(
        decide_quiet_branch(second(101), TTL, nodes),
        QuietBranch::Expired,
        "the TTL has passed at the very moment it ends"
    );
}

#[test]
fn a_message_finished_after_the_scan_began_starts_the_ttl_again() {
    assert_eq!(
        decide_quiet_branch(second(100), TTL, [idle(Some(3)), idle(Some(101))]),
        QuietBranch::IdleSince(second(101))
    );
}

#[test]
fn a_branch_that_never_had_a_message_or_only_its_own_output_expires() {
    let generated = NodeWork {
        generated: true,
        taken: 4,
        ..idle(None)
    };
    assert_eq!(
        decide_quiet_branch(second(100), TTL, [idle(None)]),
        QuietBranch::Expired
    );
    assert_eq!(
        decide_quiet_branch(second(100), TTL, [idle(Some(80)), generated]),
        QuietBranch::Expired
    );
}

#[test]
fn a_draining_branch_is_drained_after_two_idle_rounds_that_nothing_passed_between() {
    let heard = NodeWork {
        taken: 7,
        ..DRAINING
    };
    // The first round may have been the one that found the branch idle, before any node heard that
    // it drains.
    let unaware = NodeWork {
        draining: false,
        ..heard
    };
    assert_eq!(
        decide_draining_branch([rounds(unaware, heard), rounds(DRAINING, DRAINING)]),
        DrainingBranch::Drained
    );
}

#[test]
fn a_message_that_passed_between_the_rounds_makes_the_owner_ask_again() {
    let earlier = NodeWork {
        taken: 7,
        ..DRAINING
    };
    let later = NodeWork {
        taken: 8,
        ..DRAINING
    };
    assert_eq!(
        decide_draining_branch([rounds(DRAINING, DRAINING), rounds(earlier, later)]),
        DrainingBranch::Moving
    );
    // One idle round alone proves nothing.
    assert_eq!(
        decide_draining_branch([NodeRounds {
            before: None,
            now: DRAINING,
        }]),
        DrainingBranch::Moving
    );
    // Neither does an idle round after one that found something in motion.
    let busy = NodeWork {
        generated: true,
        taken: 8,
        ..DRAINING
    };
    assert_eq!(
        decide_draining_branch([rounds(busy, later)]),
        DrainingBranch::Moving
    );
}

#[test]
fn a_draining_branch_stays_while_a_node_finishes_something_of_it() {
    for busy in [
        NodeWork {
            generated: true,
            ..DRAINING
        },
        NodeWork {
            accepted: true,
            ..DRAINING
        },
    ] {
        assert_eq!(
            decide_draining_branch([rounds(DRAINING, DRAINING), rounds(busy, busy)]),
            DrainingBranch::Finishing
        );
    }
}

#[test]
fn a_draining_branch_stays_while_a_node_has_not_heard_that_it_drains() {
    for unaware in [NodeWork::UNKNOWN, idle(Some(3))] {
        assert_eq!(
            decide_draining_branch([rounds(DRAINING, DRAINING), rounds(unaware, unaware)]),
            DrainingBranch::Unheard
        );
    }
}
