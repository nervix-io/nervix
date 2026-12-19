//! The `ON RESPONSE` arms shared by the HTTP request ingestor and emitter forms.
//!
//! Layer: edges.
//!
//! - **Owns.** Browser controls for the arms being edited: each arm's statuses and outcome, adding
//!   and removing arms, and the outcome of the final `ANY` arm.
//! - **Depends on.** Response arm drafts, the vocabulary's outcomes and Leptos signals.
//! - **Must not know.** How the HTTP connector sends a request or classifies its answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use leptos::prelude::*;
use nervix_models::{HTTP_RESPONSE_ARM_CLAUSE, HttpResponseOutcome};

use super::draft::ResponseArmsDraft;
use crate::create_dialog::{CreateSignals, event_target_value};

/// The form whose `ON RESPONSE` arms are edited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::create_dialog) enum ResponseArmsOwner {
    Ingestor,
    Emitter,
}

impl ResponseArmsOwner {
    fn read<T>(self, signals: CreateSignals, read: impl FnOnce(&ResponseArmsDraft) -> T) -> T {
        match self {
            Self::Ingestor => signals.ingestor.with(|draft| read(&draft.source.responses)),
            Self::Emitter => signals
                .emitter
                .with(|draft| read(&draft.destination.responses)),
        }
    }

    fn edit(self, signals: CreateSignals, edit: impl FnOnce(&mut ResponseArmsDraft)) {
        match self {
            Self::Ingestor => signals
                .ingestor
                .update(|draft| edit(&mut draft.source.responses)),
            Self::Emitter => signals
                .emitter
                .update(|draft| edit(&mut draft.destination.responses)),
        }
        signals.edit();
    }

    /// The classes of the fieldset, a stable selector per form.
    fn class_name(self) -> &'static str {
        match self {
            Self::Ingestor => "create-field create-ingestor-response-arms",
            Self::Emitter => "create-field create-emitter-response-arms",
        }
    }
}

/// One row per arm that names statuses, in the order they are tried, then the fixed `ANY` row.
#[component]
pub(in crate::create_dialog) fn ResponseArmsEditor(
    signals: CreateSignals,
    owner: ResponseArmsOwner,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <fieldset class=owner.class_name() data-option=HTTP_RESPONSE_ARM_CLAUSE>
            <legend>"ON RESPONSE · what each answer means; the first arm whose statuses match decides"</legend>
            <For each=move || { (0..owner.read(signals, |arms| arms.arms.len())).collect::<Vec<_>>() }
                key=|index| *index
                children=move |index| view! {
                    <div class="create-field-row create-response-arm">
                        <label class="create-field"><span>"Statuses"</span>
                            <input class="create-response-arm-statuses" type="text" autocomplete="off"
                                placeholder="409, 5xx" disabled=pending
                                prop:value=move || owner.read(signals, |arms| arms.statuses_of(index))
                                on:input=move |event| {
                                    let value = event_target_value(&event);
                                    owner.edit(signals, |arms| arms.set_statuses(index, value));
                                } />
                        </label>
                        <span class="create-response-arm-outcome">
                            <For each=|| HttpResponseOutcome::ALL key=|outcome| outcome.keywords()
                                children=move |outcome| view! {
                                    <button type="button" data-outcome=outcome.keywords()
                                        class:active=move || owner.read(signals, |arms| arms.outcome_of(index)) == Some(outcome)
                                        disabled=pending
                                        on:click=move |_| owner.edit(signals, |arms| arms.choose_outcome(index, outcome))>
                                        {outcome.keywords()}
                                    </button>
                                } />
                        </span>
                        <button type="button" class="create-response-arm-remove" disabled=pending
                            on:click=move |_| owner.edit(signals, |arms| arms.remove(index))>"Remove"</button>
                    </div>
                } />
            <button type="button" class="create-response-arms-add" disabled=pending
                on:click=move |_| owner.edit(signals, ResponseArmsDraft::add)>"Add response arm"</button>
            <div class="create-field-row create-response-any">
                <span>"ANY"</span>
                <span class="create-response-arm-outcome">
                    <For each=|| HttpResponseOutcome::ALL key=|outcome| outcome.keywords()
                        children=move |outcome| view! {
                            <button type="button" data-outcome=outcome.keywords()
                                class:active=move || owner.read(signals, |arms| arms.any) == outcome
                                disabled=pending
                                on:click=move |_| owner.edit(signals, |arms| arms.any = outcome)>
                                {outcome.keywords()}
                            </button>
                        } />
                </span>
            </div>
        </fieldset>
    }
}
