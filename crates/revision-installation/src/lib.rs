//! Which committed revision one node's runtime installed, which one a pass may install next, and
//! which revision's prepared hostnames the node may switch to.
//!
//! Layer: decisions.
//!
//! - **Owns.** The order of the revisions a node installs: the newest one a pass finished, whether
//!   that pass left hostnames waiting for their next owners, and when those hostnames may no longer
//!   be switched.
//! - **Depends on.** Nothing.
//! - **Must not know.** What a revision holds, how a pass installs it, which hostnames wait and for
//!   whom, or the lock its caller keeps it under.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

mod installation;

pub use installation::{RevisionInstallation, RevisionPass};
