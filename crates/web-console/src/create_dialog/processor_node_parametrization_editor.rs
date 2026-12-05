//! The visual form for a processor's node-wide parametrization.
//!
//! Layer: edges.
//!
//! - **Owns.** Browser choice between `UNPARAMETRIZED` and a named parametrizer wherever
//!   a processor family declares a node-wide parametrization.
//! - **Depends on.** Processor drafts, the typed parametrizer choice control and Leptos signals.
//! - **Must not know.** Branch scheduling, branch-key construction or registry validation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use leptos::prelude::*;

use super::{
    ChoiceControl, CreateSignals, RequestSender,
    choice_group::ChoiceGroup,
    processor_draft::{NodeParametrizationDraft, ProcessorFamily},
};

#[component]
pub(super) fn ProcessorNodeParametrization(
    family: ProcessorFamily,
    signals: CreateSignals,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let Some(label) = family.node_parametrization_label() else {
        return ().into_any();
    };
    let draft = signals.processor(family);
    let pending = move || signals.progress.get().is_pending();
    view! {
        <fieldset class="create-field create-processor-parametrization">
            <legend>{label}</legend>
            <button type="button" data-parametrization="unparametrized"
                class:active=move || draft.get().parametrization == NodeParametrizationDraft::Unparametrized
                disabled=pending
                on:click=move |_| { draft.update(|state| state.choose_unparametrized()); signals.edit(); }>"UNPARAMETRIZED"</button>
            <button type="button" data-parametrization="parametrized"
                class:active=move || matches!(draft.get().parametrization, NodeParametrizationDraft::Parametrized(_))
                disabled=pending
                on:click=move |_| { draft.update(|state| state.choose_parametrized()); signals.edit(); }>"PARAMETRIZED BY"</button>
        </fieldset>
        <Show when=move || matches!(draft.get().parametrization, NodeParametrizationDraft::Parametrized(_)) fallback=|| ()>
            <ChoiceGroup class_name="create-processor-parametrizer" label="Parametrizer"
                control=ChoiceControl::ProcessorParametrizer signals=signals request_tx=request_tx
                session_generation=session_generation show_detail=true />
        </Show>
    }
    .into_any()
}
