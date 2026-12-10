//! Structured relay controls for the create popup.
//!
//! Layer: edges.
//!
//! - **Owns.** The relay form's name, schema and parametrizer reference controls, its explicit
//!   parametrization choice, capacity, and materialized-state options.
//! - **Depends on.** Browser draft signals, the model-owned materialized-state variants, and the
//!   shared choice UI.
//! - **Must not know.** Registry internals, statement parsing, or how a command is dispatched.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use leptos::prelude::*;
use nervix_models::MaterializedRelayState;
use strum::IntoEnumIterator as _;

use super::{
    ChoiceControl, ChoiceGroup, CreateSignals, RequestSender, event_target_value,
    relay_draft::RelayDraft,
};

#[component]
pub(super) fn RelayEditor(
    signals: CreateSignals,
    name_input: NodeRef<leptos::html::Input>,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <label class="create-field">
            <span>"Relay name"</span>
            <input node_ref=name_input class="create-name" type="text" autocomplete="off"
                prop:value=move || signals.relay.get().name
                disabled=pending
                on:input=move |event| {
                    let name = event_target_value(&event);
                    signals.relay.update(|draft| draft.name = name);
                    signals.edit();
                } />
        </label>
        <ChoiceGroup class_name="create-schema-ref" label="Schema"
            control=ChoiceControl::RelaySchema signals=signals request_tx=request_tx
            session_generation=session_generation />
        <Show when=move || signals.relay.get().schema.is_some() fallback=|| ()>
            <p class="create-selected-schema">{move || match signals.relay.get().schema {
                Some(schema) => format!("Selected schema: {}", schema.name()),
                None => String::new(),
            }}</p>
        </Show>
        <Show when=move || signals.relay.get().schema.is_some_and(|schema| !schema.is_current()) fallback=|| ()>
            <p class="create-reference-invalid" role="alert">"The selected schema's domain changed. Select a schema again."</p>
        </Show>
        <fieldset class="create-choice-group create-parametrization-options">
            <legend>"Parametrization"</legend>
            <div class="create-choice-buttons">
                <button type="button" data-value="UNPARAMETRIZED"
                    class:active=move || signals.relay.get().parametrization.is_unparametrized()
                    disabled=pending
                    on:click=move |_| {
                        signals.relay.update(RelayDraft::choose_unparametrized);
                        signals.edit();
                    }>"UNPARAMETRIZED"</button>
                <button type="button" data-value="PARAMETRIZED BY"
                    class:active=move || signals.relay.get().parametrization.is_parametrized()
                    disabled=pending
                    on:click=move |_| {
                        signals.relay.update(RelayDraft::choose_parametrized);
                        signals.edit();
                    }>"PARAMETRIZED BY"</button>
            </div>
        </fieldset>
        <Show when=move || signals.relay.get().parametrization.is_parametrized() fallback=|| ()>
            <ChoiceGroup class_name="create-parametrizer-ref" label="Parametrizer"
                control=ChoiceControl::RelayParametrizer signals=signals request_tx=request_tx
                session_generation=session_generation />
        </Show>
        <Show when=move || signals.relay.get().parametrization.selected_parametrizer().is_some() fallback=|| ()>
            <p class="create-selected-parametrizer">{move || {
                let draft = signals.relay.get();
                match draft.parametrization.selected_parametrizer() {
                    Some(parametrizer) => format!("Selected parametrizer: {}", parametrizer.name()),
                    None => String::new(),
                }
            }}</p>
        </Show>
        <Show when=move || signals.relay.get().parametrization.selected_parametrizer().is_some_and(|parametrizer| !parametrizer.is_current()) fallback=|| ()>
            <p class="create-reference-invalid" role="alert">"The selected parametrizer's domain changed. Select a parametrizer again."</p>
        </Show>
        <label class="create-field">
            <span>"Capacity · batches the relay owner buffers"</span>
            <input class="create-capacity" type="number" min="1"
                prop:value=move || signals.relay.get().capacity
                disabled=pending
                on:input=move |event| {
                    let capacity = event_target_value(&event);
                    signals.relay.update(|draft| draft.capacity = capacity);
                    signals.edit();
                } />
        </label>
        <fieldset class="create-choice-group create-materialized-options">
            <legend>"Materialized state"</legend>
            <div class="create-choice-buttons">
                <button type="button" data-value="NONE"
                    class:active=move || signals.relay.get().materialized_state.is_none()
                    disabled=pending
                    on:click=move |_| {
                        signals.relay.update(|draft| draft.materialized_state = None);
                        signals.edit();
                    }>"NONE"</button>
                <For each=move || { MaterializedRelayState::iter().collect::<Vec<_>>() }
                    key=|state| state.as_ref().to_string()
                    children=move |state| {
                        let label = state.as_ref().to_string();
                        let active = state.clone();
                        view! {
                            <button type="button" data-value=label.clone()
                                class:active=move || signals.relay.get().materialized_state.as_ref() == Some(&active)
                                disabled=pending
                                on:click=move |_| {
                                    let chosen = state.clone();
                                    signals.relay.update(|draft| draft.materialized_state = Some(chosen));
                                    signals.edit();
                                }>{label.clone()}</button>
                        }
                    } />
            </div>
        </fieldset>
    }
    .into_any()
}
