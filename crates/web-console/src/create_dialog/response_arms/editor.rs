//! The `ON RESPONSE` arms shared by the HTTP request ingestor and emitter forms.
//!
//! Layer: edges.
//!
//! - **Owns.** Browser controls for the arms being edited: how the arms that test an answer's body
//!   read it, each arm's statuses, JAQ programs and outcome, adding and removing arms, and the
//!   outcome of the final `ANY` arm.
//! - **Depends on.** Response arm drafts, the vocabulary's outcomes and formats, and Leptos signals.
//! - **Must not know.** How the HTTP connector sends a request or classifies its answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use leptos::prelude::*;
use nervix_models::{
    HTTP_BODY_CODE_CLAUSE, HTTP_BODY_CONDITION_CLAUSE, HTTP_MAX_RESPONSE_SIZE_CLAUSE,
    HTTP_RESPONSE_ARM_CLAUSE, HTTP_RESPONSE_FORMAT_CLAUSE, HttpResponseFormat, HttpResponseOutcome,
    HttpResponseReader,
};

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

    /// The statement the form writes, which decides whether its arms bound the body they read.
    fn reader(self) -> HttpResponseReader {
        match self {
            Self::Ingestor => HttpResponseReader::PollingIngestor,
            Self::Emitter => HttpResponseReader::Emitter,
        }
    }

    /// The classes of the fieldset, a stable selector per form.
    fn class_name(self) -> &'static str {
        match self {
            Self::Ingestor => "create-field create-ingestor-response-arms",
            Self::Emitter => "create-field create-emitter-response-arms",
        }
    }
}

/// How a body is read, where the arms test one; then one row per arm that names statuses, in the
/// order they are tried, and the fixed `ANY` row.
#[component]
pub(in crate::create_dialog) fn ResponseArmsEditor(
    signals: CreateSignals,
    owner: ResponseArmsOwner,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    let reads_bodies = move || owner.read(signals, |arms| arms.reads_bodies);
    view! {
        <fieldset class=owner.class_name() data-option=HTTP_RESPONSE_ARM_CLAUSE>
            <legend>"ON RESPONSE · what each answer means; the first arm that matches decides"</legend>
            <Show when=reads_bodies fallback=|| ()>
                <JudgedBodyEditor signals=signals owner=owner />
            </Show>
            <For each=move || { (0..owner.read(signals, |arms| arms.arms.len())).collect::<Vec<_>>() }
                key=|index| *index
                children=move |index| view! {
                    <div class="create-field-row create-response-arm">
                        <label class="create-field"><span>"Statuses"</span>
                            <input class="create-response-arm-statuses" type="text" autocomplete="off"
                                placeholder="409, 5xx" disabled=pending
                                prop:value=move || owner.read(signals, |arms| arms.text_of(index, |arm| &arm.statuses))
                                on:input=move |event| {
                                    let value = event_target_value(&event);
                                    owner.edit(signals, |arms| arms.edit(index, |arm| arm.statuses = value));
                                } />
                        </label>
                        <Show when=reads_bodies fallback=|| ()>
                            <label class="create-field"><span>{HTTP_BODY_CONDITION_CLAUSE}</span>
                                <input class="create-response-arm-matcher" type="text" autocomplete="off"
                                    placeholder=".ok == false" disabled=pending
                                    prop:value=move || owner.read(signals, |arms| arms.text_of(index, |arm| &arm.matcher))
                                    on:input=move |event| {
                                        let value = event_target_value(&event);
                                        owner.edit(signals, |arms| arms.edit(index, |arm| arm.matcher = value));
                                    } />
                            </label>
                        </Show>
                        <span class="create-response-arm-outcome">
                            <For each=|| HttpResponseOutcome::ALL key=|outcome| outcome.keywords()
                                children=move |outcome| view! {
                                    <button type="button" data-outcome=outcome.keywords()
                                        class:active=move || owner.read(signals, |arms| arms.outcome_of(index)) == Some(outcome)
                                        disabled=pending
                                        on:click=move |_| owner.edit(signals, |arms| arms.edit(index, |arm| arm.outcome = Some(outcome)))>
                                        {outcome.keywords()}
                                    </button>
                                } />
                        </span>
                        <Show when=reads_bodies fallback=|| ()>
                            <label class="create-field"><span>{HTTP_BODY_CODE_CLAUSE}</span>
                                <input class="create-response-arm-code" type="text" autocomplete="off"
                                    placeholder=".error" disabled=pending
                                    prop:value=move || owner.read(signals, |arms| arms.text_of(index, |arm| &arm.code))
                                    on:input=move |event| {
                                        let value = event_target_value(&event);
                                        owner.edit(signals, |arms| arms.edit(index, |arm| arm.code = value));
                                    } />
                            </label>
                        </Show>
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

/// `RESPONSE FORMAT`, and the `MAX RESPONSE SIZE` an emitter writes beside it.
#[component]
fn JudgedBodyEditor(signals: CreateSignals, owner: ResponseArmsOwner) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <section class="create-field-row create-response-body">
            <span class="create-response-body-format" data-option=HTTP_RESPONSE_FORMAT_CLAUSE>
                <span>{HTTP_RESPONSE_FORMAT_CLAUSE}</span>
                <For each=|| HttpResponseFormat::ALL key=|format| format.keyword()
                    children=move |offered| view! {
                        <button type="button" data-format=offered.keyword()
                            class:active=move || owner.read(signals, |arms| arms.body.format) == offered
                            disabled=pending
                            on:click=move |_| owner.edit(signals, |arms| arms.body.format = offered)>
                            {offered.keyword()}
                        </button>
                    } />
            </span>
            <Show when=move || owner.reader() == HttpResponseReader::Emitter fallback=|| ()>
                <label class="create-field" data-option=HTTP_MAX_RESPONSE_SIZE_CLAUSE>
                    <span>{HTTP_MAX_RESPONSE_SIZE_CLAUSE}</span>
                    <input class="create-response-body-size" type="text" autocomplete="off"
                        placeholder="64KiB" disabled=pending
                        prop:value=move || owner.read(signals, |arms| arms.body.max_size.clone())
                        on:input=move |event| {
                            let value = event_target_value(&event);
                            owner.edit(signals, |arms| arms.body.max_size = value);
                        } />
                </label>
            </Show>
        </section>
    }
}
