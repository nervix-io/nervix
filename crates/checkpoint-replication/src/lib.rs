//! The replication of one runtime-state placement's checkpoints, as one node takes part in it: as
//! the placement's owner, what each replica reported holding, the offer of the newest checkpoint to
//! the replicas that do not hold it yet, and the revision of a checkpoint that it takes over from
//! another unit; as a replica, the owner's announcements of newer checkpoints. Beside it, the saves
//! a node asks of the writers of its checkpoints.
//!
//! Layer: data plane.
//!
//! - **Owns.** Each replica's highest reported revision, which never falls; the revision the owner
//!   offers and one announcer per replica offering it; waiting for replicas to hold a revision without
//!   missing a report, also from beside the replicated state; the revision under which a unit keeps
//!   state taken over from another; waking a replica's synchronization when its owner announces;
//!   and asking the writers of a node's checkpoints to save at once, with how many of them have not
//!   answered.
//! - **Depends on.** Cluster node names and the primitive synchronization boundary.
//! - **Must not know.** Runtime-state placements, what a checkpoint holds, how it is announced,
//!   fetched, installed or persisted, schedules, the interconnect, or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

mod progress;
mod replication;
mod save_requests;
mod takeover;

pub use progress::ReplicaProgress;
pub use replication::{
    Announcer, AnnouncerEnd, AnnouncerStep, CheckpointReplication, ReadinessSwitch,
    ReplicaConfirmations,
};
pub use save_requests::{AskedSave, SaveAnswer, SaveDue, SaveRequests, SaveShare};
pub use takeover::taken_over_revision;
