//! The wait of a unit's work for the revision of its state that has to be stored first.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which revision of one unit's state its waiting work was told is stored, the newest
//!   revision any of that work waits for, and each of those waits.
//! - **Depends on.** Nothing but the notification its waits subscribe to.
//! - **Must not know.** What the state holds, who stores it and when, or what the work does once its
//!   revision is stored.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_primitives::sync::watch;

/// The stored revisions of one unit's state, for the work that waits until one of them holds what
/// the work changed.
///
/// The unit's loop owns this, tells it of every revision that is stored, and drops it when the work
/// that waits is over, which ends the waits that are left.
pub(super) struct StoredRevisions {
    /// The newest stored revision the waits were told of.
    stored: watch::Sender<u64>,
    /// The newest revision a wait was begun for, until a stored one covers it.
    awaited: Option<u64>,
}

impl StoredRevisions {
    /// The revisions of a unit whose work waits for none yet.
    pub(super) fn new() -> Self {
        let (stored, _) = watch::channel(0);
        Self {
            stored,
            awaited: None,
        }
    }

    /// Begins a wait until `revision` or a newer one is stored.
    pub(super) fn wait_for(&mut self, revision: u64) -> StoredRevision {
        let newest = match self.awaited {
            Some(awaited) => awaited.max(revision),
            None => revision,
        };
        self.awaited = Some(newest);
        StoredRevision {
            stored: self.stored.subscribe(),
            revision,
        }
    }

    /// Whether some wait has yet to be told that its revision is stored.
    pub(super) fn is_awaited(&self) -> bool {
        self.awaited.is_some()
    }

    /// Whether every wait ends once `revision` is stored.
    pub(super) fn are_covered_by(&self, revision: u64) -> bool {
        match self.awaited {
            Some(awaited) => awaited <= revision,
            None => true,
        }
    }

    /// Notes that `revision` is stored, which ends every wait it covers.
    pub(super) fn observe(&mut self, revision: u64) {
        // A unit asks on every pass of its loop, and almost always nothing waits.
        if self.awaited.is_none() {
            return;
        }
        self.stored.send_if_modified(|stored| {
            if revision <= *stored {
                return false;
            }
            *stored = revision;
            true
        });
        if self.are_covered_by(revision) {
            self.awaited = None;
        }
    }
}

/// The wait of one piece of work for a stored revision that holds what it changed.
pub(super) struct StoredRevision {
    stored: watch::Receiver<u64>,
    revision: u64,
}

impl StoredRevision {
    /// The revision whose storage this wait proves.
    pub(super) fn revision(&self) -> u64 {
        self.revision
    }

    /// Waits until the revision, or a newer one, is stored. Returns whether one is: the unit can end
    /// the work that waits first.
    pub(super) async fn reached(self) -> bool {
        let Self {
            mut stored,
            revision,
        } = self;
        stored.wait_for(|stored| *stored >= revision).await.is_ok()
    }
}
