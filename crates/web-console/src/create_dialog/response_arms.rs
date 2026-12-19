//! The `ON RESPONSE` arms of the HTTP request ingestor and emitter forms: the draft they edit and
//! the controls that edit it.
//!
//! Layer: edges.
//!
//! - **Owns.** The arms as one form part, shared by both forms: its draft and its editor.
//! - **Depends on.** The vocabulary's response arm Models, the create dialog's signals and Leptos.
//! - **Must not know.** How the HTTP connector sends a request or classifies its answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

mod draft;
mod editor;

pub(super) use draft::{ResponseArmsDraft, ResponseArmsDraftError};
pub(super) use editor::{ResponseArmsEditor, ResponseArmsOwner};
