//! The memory request a create form writes for the graph node it creates.
//!
//! Layer: edges.
//!
//! - **Owns.** The size as the operator has typed it so far, kept with its form, its one-way
//!   conversion into the vocabulary's memory request, and the field that shows it.
//! - **Depends on.** The vocabulary's sizes and memory request, and the create dialog's signals.
//! - **Must not know.** What the server plans with a request, or which server it chooses.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use error_stack::Report;
use leptos::prelude::*;
use nervix_models::{MemoryRequest, ModelKind, PayloadSizeLimit};
use thiserror::Error;

use super::{CreateDraftError, CreateKind, CreateSignals, draft_error, event_target_value};

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(super) enum MemoryRequestDraftError {
    #[error(
        "Enter MEMORY REQUEST as a whole byte size above zero, such as 2MiB, or leave it empty"
    )]
    Size,
}

/// The size of a memory request as the operator has typed it so far. An empty field asks for
/// nothing, and the statement writes no request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct MemoryRequestDraft {
    size: String,
}

impl MemoryRequestDraft {
    fn build(&self) -> error_stack::Result<Option<MemoryRequest>, MemoryRequestDraftError> {
        let size = self.size.trim();
        if size.is_empty() {
            return Ok(None);
        }
        let size = size
            .parse::<PayloadSizeLimit>()
            .map_err(|cause| Report::new(cause).change_context(MemoryRequestDraftError::Size))?;
        Ok(Some(MemoryRequest::new(size.bytes())))
    }
}

impl CreateSignals {
    /// The size the open form shows.
    fn memory_request_size(self) -> String {
        let Some(kind) = self.open.get() else {
            return String::new();
        };
        self.memory_requests.with(|drafts| match drafts.get(&kind) {
            Some(draft) => draft.size.clone(),
            None => String::new(),
        })
    }

    /// Changes the size of the open form, which edits its draft.
    fn edit_memory_request(self, size: String) {
        let Some(kind) = self.open.get_untracked() else {
            return;
        };
        self.memory_requests
            .update(|drafts| drafts.entry(kind).or_default().size = size);
        self.edit();
    }

    /// The memory request the form of `kind` writes. A form without the field writes none.
    pub(super) fn memory_request_of(
        self,
        kind: CreateKind,
    ) -> error_stack::Result<Option<MemoryRequest>, CreateDraftError> {
        self.memory_requests
            .with_untracked(|drafts| match drafts.get(&kind) {
                Some(draft) => draft.build().map_err(draft_error),
                None => Ok(None),
            })
    }
}

/// The optional `MEMORY REQUEST` of a form that creates a graph node, named after the one running
/// copy it describes.
#[component]
pub(super) fn MemoryRequestField(signals: CreateSignals) -> impl IntoView {
    let label = move || match signals.open.get() {
        Some(CreateKind::Model(ModelKind::Emitter)) => {
            "MEMORY REQUEST for one instance, a byte size such as 2MiB (optional)"
        }
        Some(_) | None => "MEMORY REQUEST for one branch, a byte size such as 2MiB (optional)",
    };
    view! {
        <Show when=move || signals.open.get().is_some_and(CreateKind::takes_memory_request) fallback=|| ()>
            <label class="create-field">
                <span>{label}</span>
                <input
                    class="create-memory-request"
                    type="text"
                    autocomplete="off"
                    spellcheck="false"
                    prop:value=move || signals.memory_request_size()
                    disabled=move || signals.progress.get().is_pending()
                    on:input=move |event| signals.edit_memory_request(event_target_value(&event))
                />
            </label>
        </Show>
    }
    .into_any()
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
pub(super) mod tests {
    use std::num::NonZeroU64;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_arbitrary::{Arbitrary, Domain, ModelVariant};
    use nervix_models::{
        ByteSize, DomainName, EntityLabels, MemoryRequest, Model, RequestedResourceVersion,
    };

    use super::{MemoryRequestDraft, MemoryRequestDraftError};
    use crate::create_dialog::{CreateDispatch, CreateKind, CreateSubmission, CreationClauses};

    fn draft(size: &str) -> MemoryRequestDraft {
        MemoryRequestDraft {
            size: size.to_string(),
        }
    }

    /// The clauses a form writes once the dialog's shared fields are filled in for `model`.
    pub(in crate::create_dialog) fn clauses_filled_for(
        model: &Model<RequestedResourceVersion>,
    ) -> CreationClauses {
        let size = match model.memory_request() {
            Some(request) => ByteSize(request.bytes().get()).to_string(),
            None => String::new(),
        };
        CreationClauses {
            labels: model.labels().clone(),
            memory_request: draft(&size)
                .build()
                .assured("a request's bytes are a size its statement can write"),
        }
    }

    #[test]
    fn an_empty_field_asks_for_nothing_and_a_size_is_the_request() {
        for empty in ["", "  "] {
            assert_eq!(
                draft(empty)
                    .build()
                    .assured("an empty field is a complete draft"),
                None
            );
        }
        for (size, bytes) in [
            ("2MiB", 2_u64 << 20),
            (" 256KiB ", 256 << 10),
            ("1B", 1),
            ("3GiB", 3 << 30),
        ] {
            let request = draft(size)
                .build()
                .assured("the size is a whole number of its unit")
                .assured("a written size is a request");
            assert_eq!(request.bytes().get(), bytes, "{size}");
        }
    }

    #[test]
    fn a_size_that_no_statement_can_write_is_refused() {
        for size in [
            "0MiB",
            "1.5MiB",
            "2",
            "MiB",
            "-1MiB",
            "2 MiB",
            "2apples",
            "17000000TiB",
        ] {
            let refusal = draft(size)
                .build()
                .err()
                .assured("no statement writes this size");
            assert_eq!(
                refusal.current_context(),
                &MemoryRequestDraftError::Size,
                "{size}"
            );
        }
    }

    /// The dialog writes the request in one place for every form, whatever the kind.
    #[test]
    fn every_kind_that_shows_the_field_writes_its_request() {
        let request = MemoryRequest::new(
            NonZeroU64::new(2 << 20).assured("two mebibytes are more than nothing"),
        );
        let scope = DomainName::parse("orders").assured("the test's domain name is valid");
        let mut written = 0_u32;
        for variant in ModelVariant::ALL {
            let mut model = Arbitrary::new(&[37; 2048], Domain::Plexus).model_of(variant);
            let kind = CreateKind::Model(model.kind());
            if let Some(place) = model.memory_request_mut() {
                *place = None;
            }
            assert_eq!(
                model.memory_request_mut().is_some(),
                kind.takes_memory_request(),
                "{kind:?}"
            );
            if !kind.takes_memory_request() {
                continue;
            }
            let submission = CreateSubmission::domain_requested_model(
                kind,
                model,
                false,
                scope.clone(),
                CreationClauses {
                    labels: EntityLabels::default(),
                    memory_request: Some(request),
                },
            )
            .assured("a complete Model is a complete submission");
            let CreateDispatch::Command(command) = &submission.dispatch else {
                panic!("a Model is created by a command: {submission:?}");
            };
            for text in [&command.query, &submission.presentation] {
                assert_eq!(
                    text.matches("MEMORY REQUEST 2MiB").count(),
                    1,
                    "{kind:?}: {text}"
                );
            }
            written += 1;
        }
        assert!(written > 0, "some Models take a memory request");
    }
}
