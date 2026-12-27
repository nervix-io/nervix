//! Interactive gRPC-backed completion for `nervix-cli` with password redaction.
//!
//! Layer: edges.
//!
//! - **Owns.** Paginating completion requests against the client session, redacting user password
//!   positions before completion reaches the server, mapping edits back into the operator's line,
//!   and wiring Reedline's [`Completer`] trait.
//! - **Depends on.** `nervix-client-core`, the shared Plexus user-password completion redactor,
//!   and the local-path completion helper in the parent module.
//! - **Must not know.** Server internals or statement execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "interactive terminal completion boundary")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "CLI completion requests belong to the interactive terminal edge"
    )
)]

use std::{collections::BTreeSet, ops::Range};

use error_stack::{Report as StackReport, ResultExt as _};
use nervix_client_core::{
    AutocompleteOutcome, AutocompleteSuggestion, Client, SuggestionKind as ClientSuggestionKind,
};
use nervix_primitives::{
    runtime::Handle,
    sync::{Arc, blocking::Mutex},
    task::block_in_place,
};
use reedline::{Completer, CompletionResult, Suggestion};

use super::{ClientError, complete_local_paths};

#[derive(Clone)]
pub(super) struct GrpcCompleter {
    pub(super) runtime: Handle,
    pub(super) client: Client,
    pub(super) buffer_prefix: Arc<Mutex<String>>,
}

pub(super) async fn collect_suggestions(
    client: &Client,
    input: String,
    cursor: usize,
) -> Result<AutocompleteOutcome, StackReport<ClientError>> {
    let mut continuation = None;
    let mut seen = BTreeSet::new();
    let mut suggestions = Vec::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        let page = client
            .suggest(input.clone(), cursor, 100, continuation.take())
            .await
            .change_context(ClientError::Request)?;
        if page.status != nervix_client_core::SuggestionStatus::Ready {
            return Ok(page);
        }
        suggestions.extend(page.suggestions);
        let Some(next) = page.continuation else {
            return Ok(AutocompleteOutcome {
                status: nervix_client_core::SuggestionStatus::Ready,
                suggestions,
                continuation: None,
            });
        };
        if !seen.insert(next.clone()) {
            return Err(StackReport::new(ClientError::RepeatedSuggestionPage));
        }
        continuation = Some(next);
    }
}

impl Completer for GrpcCompleter {
    fn complete(&mut self, line: &str, pos: usize) -> CompletionResult {
        let prefix = self.buffer_prefix.lock().clone();
        let pos = line.floor_char_boundary(pos.min(line.len()));
        let Some(cursor) = prefix.len().checked_add(pos) else {
            return CompletionResult::fresh(Vec::<Suggestion>::new());
        };
        let combined = format!("{prefix}{line}");
        let Some(prepared) =
            nervix_plexus::user::redact_user_passwords_for_completion(&combined, cursor)
        else {
            return CompletionResult::fresh(Vec::<Suggestion>::new());
        };
        let client = self.client.clone();
        let runtime = self.runtime.clone();

        let outcome = block_in_place(|| {
            runtime.block_on(collect_suggestions(
                &client,
                prepared.input().to_string(),
                prepared.cursor(),
            ))
        });
        let Ok(outcome) = outcome else {
            return CompletionResult::fresh(Vec::<Suggestion>::new());
        };
        if outcome.status != nervix_client_core::SuggestionStatus::Ready {
            return CompletionResult::fresh(Vec::<Suggestion>::new());
        }
        let suggestions = map_completion_suggestions_back(&prepared, outcome.suggestions);

        if suggestions
            .iter()
            .any(|suggestion| suggestion.kind == ClientSuggestionKind::LocalDirectoryLookup)
        {
            let lookup_hint = suggestions
                .iter()
                .find(|suggestion| suggestion.kind == ClientSuggestionKind::LocalDirectoryLookup);
            if let Some(local) = complete_local_paths(line, pos, prefix.len(), lookup_hint) {
                return CompletionResult::fresh(local);
            }
        }

        CompletionResult::fresh(Self::text_suggestions(line, prefix.len(), suggestions))
    }
}

pub(super) fn map_completion_suggestions_back(
    prepared: &nervix_plexus::user::CompletionRedaction,
    suggestions: Vec<AutocompleteSuggestion>,
) -> Vec<AutocompleteSuggestion> {
    let mut mapped = Vec::with_capacity(suggestions.len());
    for mut suggestion in suggestions {
        let Ok(start) = usize::try_from(suggestion.edit.start) else {
            continue;
        };
        let Ok(end) = usize::try_from(suggestion.edit.end) else {
            continue;
        };
        let Some(original) = prepared.map_edit_back(start..end) else {
            continue;
        };
        let Ok(orig_start) = u32::try_from(original.start) else {
            continue;
        };
        let Ok(orig_end) = u32::try_from(original.end) else {
            continue;
        };
        suggestion.edit.start = orig_start;
        suggestion.edit.end = orig_end;
        mapped.push(suggestion);
    }
    mapped
}

impl GrpcCompleter {
    pub(super) fn text_suggestions(
        line: &str,
        buffer_prefix_len: usize,
        suggestions: Vec<AutocompleteSuggestion>,
    ) -> Vec<Suggestion> {
        suggestions
            .into_iter()
            .filter(|suggestion| suggestion.kind == ClientSuggestionKind::Text)
            .filter_map(|suggestion| {
                let start = usize::try_from(suggestion.edit.start).ok()?;
                let end = usize::try_from(suggestion.edit.end).ok()?;
                let start = start.checked_sub(buffer_prefix_len)?;
                let end = end.checked_sub(buffer_prefix_len)?;
                if start > end || line.get(start..end).is_none() {
                    return None;
                }
                Some(Suggestion {
                    value: suggestion.edit.replacement,
                    display_override: None,
                    description: Some(suggestion.value),
                    style: None,
                    extra: None,
                    span: reedline::Span::new(start, end),
                    append_whitespace: end == line.len(),
                    match_indices: None,
                })
            })
            .collect()
    }

    pub(super) fn local_path_range(
        line: &str,
        pos: usize,
        buffer_prefix_len: usize,
        hint: &AutocompleteSuggestion,
    ) -> Option<Range<usize>> {
        let start = usize::try_from(hint.edit.start)
            .ok()?
            .checked_sub(buffer_prefix_len)?;
        let end = usize::try_from(hint.edit.end)
            .ok()?
            .checked_sub(buffer_prefix_len)?;
        line.get(start..end)?;
        if end < pos || line.get(start..pos)? != hint.value {
            return None;
        }
        Some(start..end)
    }
}
