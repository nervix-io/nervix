//! Publication of a node's completed public-service initialization.
//!
//! Layer: control plane.
//! - **Owns.** The one-way publication that policy-dependent public work may begin.
//! - **Depends on.** The primitive watch publication.
//! - **Must not know.** Graphs, cluster parameter values, or transports.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns node initialization publication")
)]

use nervix_primitives::sync::watch;

pub(in crate::application) struct NodeInitialization {
    /// Turns `true` once, when the node completes its initialization.
    completed: watch::Sender<bool>,
}

impl Default for NodeInitialization {
    fn default() -> Self {
        Self {
            completed: watch::channel(false).0,
        }
    }
}

impl NodeInitialization {
    pub(in crate::application) fn complete(&self) {
        let first = self
            .completed
            .send_if_modified(|completed| !std::mem::replace(completed, true));
        assert!(first, "a node completes its initialization exactly once");
    }

    pub(in crate::application) fn is_ready(&self) -> bool {
        *self.completed.borrow()
    }

    /// Subscribes to the initialization. Subscribe before reading [`Self::is_ready`], so a
    /// completion between the read and the wait wakes it.
    pub(in crate::application) fn subscribe(&self) -> watch::Receiver<bool> {
        self.completed.subscribe()
    }
}
