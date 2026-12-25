//! What the refusal of a page means to a read whose plan is of an earlier committed state.
//!
//! Layer: decisions.
//! - **Owns.** Which refusals a later committed state can explain, and telling a read that has to be
//!   planned again from one that is refused.
//! - **Depends on.** The typed refusals of a page and the revisions of committed states.
//! - **Must not know.** What a later state changed, how a page is asked for, or how a read is
//!   planned.
//!
//! A unit can move to another node, and the units of an earlier partition count leave, while a read
//! that was planned before that is still on its way through the table. The unit then refuses the
//! page, and so does the node that no longer keeps it. Such a read is planned again and goes on.
//! With no later state to explain the refusal, asking again would only repeat it, so it stands.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use nervix_interconnect::StateTablePageRefusal;
use nervix_models::StateInspectionRejection;

/// What `reason`, for which a page is refused, means to a read planned by the committed state at
/// `planned`, as a node that has applied the state at `applied` sees it.
pub(super) fn judged_refusal(
    reason: StateInspectionRejection,
    planned: u64,
    applied: u64,
) -> StateTablePageRefusal {
    if applied > planned && may_follow_a_later_state(reason) {
        return StateTablePageRefusal::Superseded { revision: applied };
    }
    StateTablePageRefusal::Rejected(reason)
}

/// Whether a table that is no longer what or where a plan has it can be refused for `reason`.
fn may_follow_a_later_state(reason: StateInspectionRejection) -> bool {
    match reason {
        StateInspectionRejection::UnknownEntity
        | StateInspectionRejection::NotMaterialized
        | StateInspectionRejection::UnknownTable
        | StateInspectionRejection::OwnerUnavailable
        | StateInspectionRejection::NotReady => true,
        // The statement itself is at fault, or the reply has no room or no time left.
        StateInspectionRejection::UnknownColumn
        | StateInspectionRejection::InvalidCondition
        | StateInspectionRejection::InvalidSelection
        | StateInspectionRejection::InvalidLimit
        | StateInspectionRejection::StaleContinuation
        | StateInspectionRejection::Deadline
        | StateInspectionRejection::ReplyTooLarge => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLANNED: u64 = 7;

    /// The unit left the node that was asked, or the table changed, in a state the plan is older
    /// than. The refusal names that state, so the read can wait for it.
    #[test]
    fn a_unit_that_a_later_state_changed_has_the_read_planned_again() {
        for reason in [
            StateInspectionRejection::UnknownEntity,
            StateInspectionRejection::NotMaterialized,
            StateInspectionRejection::UnknownTable,
            StateInspectionRejection::OwnerUnavailable,
            StateInspectionRejection::NotReady,
        ] {
            assert_eq!(
                judged_refusal(reason, PLANNED, 9),
                StateTablePageRefusal::Superseded { revision: 9 },
                "{reason:?}"
            );
        }
    }

    /// Nothing changed since the read was planned, or the node that refuses has not heard of it.
    /// Another plan would be the same one, so the client learns at once why its read is refused.
    #[test]
    fn a_refusal_stands_as_long_as_no_later_state_is_known() {
        for reason in [
            StateInspectionRejection::OwnerUnavailable,
            StateInspectionRejection::NotReady,
        ] {
            for applied in [0, 6, PLANNED] {
                assert_eq!(
                    judged_refusal(reason, PLANNED, applied),
                    StateTablePageRefusal::Rejected(reason),
                    "{reason:?} at {applied}"
                );
            }
        }
    }

    /// No plan mends a statement that is wrong, or a row that takes more than a reply holds.
    #[test]
    fn a_refusal_the_schedule_has_no_part_in_stands() {
        for reason in [
            StateInspectionRejection::UnknownColumn,
            StateInspectionRejection::InvalidCondition,
            StateInspectionRejection::InvalidSelection,
            StateInspectionRejection::InvalidLimit,
            StateInspectionRejection::StaleContinuation,
            StateInspectionRejection::Deadline,
            StateInspectionRejection::ReplyTooLarge,
        ] {
            assert_eq!(
                judged_refusal(reason, PLANNED, 9),
                StateTablePageRefusal::Rejected(reason),
                "{reason:?}"
            );
        }
    }
}
