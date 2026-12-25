//! The ends of entity holds this node carries out in the background.
//!
//! Layer: control plane.
//!
//! - **Owns.** The tasks that end a hold nobody waits for any more: a coordinator's releases its
//!   participants have not confirmed, and the end of a settled hold this node keeps until it runs
//!   what is committed of its move. How long they go on while the node stops, and the wait for them.
//! - **Depends on.** Task tracking, and the signal that ends drain support.
//! - **Must not know.** What a hold closes, the operation it is for, or how a release travels.
//!
//! A hold keeps records waiting on every node that takes part in it, so ending it is no work a
//! stopping node may leave to its successor. The node saves only once its work in motion rests, and
//! that work can wait for the very hold. The tasks therefore go on while the node saves and moves
//! its work, and end with drain support, after which nothing on this node waits for a hold.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use nervix_primitives::{sync::CancellationToken, task::TaskTracker};

/// The background ends of the holds this node coordinates or takes part in.
#[derive(Default)]
pub(in crate::application) struct HoldEndings {
    tasks: TaskTracker,
}

impl HoldEndings {
    /// Carries `ending` out in the background, until it is done or `drain_support` ends.
    pub(in crate::application) fn spawn(
        &self,
        drain_support: &CancellationToken,
        ending: impl Future<Output = ()> + Send + 'static,
    ) {
        let drain_support = drain_support.clone();
        self.tasks
            .spawn(drain_support.run_until_cancelled_owned(ending));
    }

    /// Waits for every ending still under way. Drain support has ended, so each ends at its next
    /// await.
    pub(in crate::application) async fn finish(&self) {
        self.tasks.close();
        self.tasks.wait().await;
    }
}
