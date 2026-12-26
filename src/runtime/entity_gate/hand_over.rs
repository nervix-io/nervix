//! The hand-over of a processor unit's branches to the planned move that froze the unit.
//!
//! Layer: data plane.
//! - **Owns.** Keeping a unit frozen from the moment its branches begin to hand over until the last
//!   of them has, and whether the move they hand over to still wants it.
//! - **Depends on.** The unit's freeze, which its loop and its branches read, and the identity of the
//!   move.
//! - **Must not know.** What a branch hands over, in which order the branches do, or why a move
//!   ends.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "only keeps the retained freeze of one unit published"
    ),
    nervix::context(
        lifecycle,
        reason = "a planned move has a unit's branches hand over once per capture"
    )
)]

use super::*;

/// One hand-over of a unit's branches to the move that froze the unit. It ends with the last of its
/// handles.
///
/// The unit stays frozen until then, also when the move is over before that. The branches hand over
/// one after another, and a reorderer's branch publishes a copy without rows as it does. If the unit
/// went on meanwhile, a save could count rows as kept whose copy the hand-over empties afterwards.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct HandOver {
    running: Arc<RunningHandOver>,
}

#[derive(Debug)]
struct RunningHandOver {
    /// The freeze of the unit, which the unit's loop and its branches read as well.
    freeze: Arc<OwnershipHandoffFreezeState>,
    coordination: CoordinationIdentity,
}

impl OwnershipHandoffFreezeWatch {
    /// Begins a hand-over of the unit's branches to the move `coordination`, unless that move does
    /// not freeze the unit any more. The branches then have nobody to hand over to.
    #[must_use]
    pub(in crate::runtime) fn begin_hand_over(
        &self,
        coordination: &CoordinationIdentity,
    ) -> Option<HandOver> {
        let preceding = self.state.published.rcu(|current| {
            if !current.moves.contains_key(coordination) {
                return current.clone();
            }
            let mut freezes = (**current).clone();
            freezes.handing_over = freezes
                .handing_over
                .checked_add(1)
                .assured("each running hand-over keeps a handle in memory");
            StdArc::new(freezes)
        });
        if !preceding.moves.contains_key(coordination) {
            return None;
        }
        Some(HandOver {
            running: Arc::new(RunningHandOver {
                freeze: self.state.clone(),
                coordination: coordination.clone(),
            }),
        })
    }
}

impl HandOver {
    /// Whether the move still freezes the unit. Once it is over, nobody takes what the branches hand
    /// over.
    pub(in crate::runtime) fn is_wanted(&self) -> bool {
        self.running.freeze.contains(&self.running.coordination)
    }
}

impl OwnershipHandoffFreezeState {
    fn end_hand_over(&self) {
        let preceding = self.published.rcu(|current| {
            let mut freezes = (**current).clone();
            freezes.handing_over = freezes
                .handing_over
                .checked_sub(1)
                .assured("a hand-over that ends was counted as it began");
            StdArc::new(freezes)
        });
        // The unit goes on once neither a move nor a hand-over is left. Whichever of the two ends
        // last wakes everyone who waits for that.
        if preceding.moves.is_empty() && preceding.handing_over == 1 {
            self.changed.notify_waiters();
        }
    }
}

impl Drop for RunningHandOver {
    fn drop(&mut self) {
        self.freeze.end_hand_over();
    }
}
