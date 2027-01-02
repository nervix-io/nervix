//! Structured controls for every current codec wire format.
//!
//! Layer: edges.
//!
//! - **Owns.** Codec format, schema, direction, jaq, Protobuf, and field encoding controls.
//! - **Depends on.** Browser drafts and the shared typed choice presentation.
//! - **Must not know.** Codec compilation, runtime encode/decode, or registry internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use leptos::prelude::*;
use nervix_models::{CodecEncoding, DurationRounding};
use strum::IntoEnumIterator as _;

use super::{
    ChoiceControl, ChoiceGroup, CreateSignals, RequestSender,
    codec_draft::{CodecFormatDraft, CodecFormatKind, EncodingRuleDraft},
    event_target_checked, event_target_textarea_value, event_target_value,
    resource_binding_editor::{ResourceBindingEditor, ResourceBindingForm},
};

#[derive(Clone, Copy)]
enum ProgramDirection {
    Ingestion,
    Emitting,
    EmittingBatch,
}

fn program_text(signals: CreateSignals, direction: ProgramDirection) -> String {
    let draft = signals.codec.get();
    let Some(transformations) = draft.transformations() else {
        return String::new();
    };
    let program = match direction {
        ProgramDirection::Ingestion => &transformations.ingestion,
        ProgramDirection::Emitting => &transformations.emitting,
        ProgramDirection::EmittingBatch => &transformations.emitting_batch,
    };
    match program {
        Some(program) => program.clone(),
        None => String::new(),
    }
}

#[component]
pub(super) fn CodecEditor(
    signals: CreateSignals,
    name_input: NodeRef<leptos::html::Input>,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <label class="create-field">
            <span>"Codec name"</span>
            <input node_ref=name_input class="create-name" type="text" autocomplete="off"
                prop:value=move || signals.codec.get().name disabled=pending
                on:input=move |event| {
                    let value = event_target_value(&event);
                    signals.codec.update(|draft| draft.name = value);
                    signals.edit();
                } />
        </label>
        <CodecFormatEditor signals=signals request_tx=request_tx session_generation=session_generation />
        <CodecProtobufEditor signals=signals request_tx=request_tx session_generation=session_generation />
        <CodecTransformationEditor signals=signals />
        <CodecEncodingEditor signals=signals />
    }
    .into_any()
}

/// The codec's family and format, and the schemas it binds.
#[component]
fn CodecFormatEditor(
    signals: CreateSignals,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <fieldset class="create-choice-group create-codec-format">
            <legend>"Codec family and format"</legend>
            <div class="create-choice-buttons">
                <For each=move || CodecFormatKind::ALL.to_vec()
                    key=|kind| kind.key()
                    children=move |kind| view! {
                        <button type="button" data-format=kind.key()
                            class:active=move || signals.codec.get().format.as_ref().is_some_and(|format| format.kind() == kind)
                            disabled=pending
                            on:click=move |_| {
                                signals.codec.update(|draft| draft.set_format(kind));
                                signals.edit();
                            }>{kind.label()}</button>
                    } />
            </div>
        </fieldset>
        <ChoiceGroup class_name="create-codec-schema" label="Internal schema"
            control=ChoiceControl::CodecSchema signals=signals request_tx=request_tx
            session_generation=session_generation />
        <Show when=move || matches!(signals.codec.get().format, Some(CodecFormatDraft::Wire { .. })) fallback=|| ()>
            <ChoiceGroup class_name="create-codec-wire-schema" label="Wire schema"
                control=ChoiceControl::CodecWireSchema signals=signals request_tx=request_tx
                session_generation=session_generation />
        </Show>
    }
    .into_any()
}

/// The codec's Protobuf descriptor binding and message types.
#[component]
fn CodecProtobufEditor(
    signals: CreateSignals,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <Show when=move || matches!(signals.codec.get().format, Some(CodecFormatDraft::Protobuf { .. })) fallback=|| ()>
            <ResourceBindingEditor signals=signals kind=ResourceBindingForm::Codec
                request_tx=request_tx session_generation=session_generation />
            <label class="create-field"><span>"Protobuf message type"</span>
                <input class="create-codec-message" type="text"
                    prop:value=move || match signals.codec.get().format {
                        Some(CodecFormatDraft::Protobuf { message, .. }) => message,
                        _ => String::new(),
                    }
                    disabled=pending
                    on:input=move |event| {
                        let value = event_target_value(&event);
                        signals.codec.update(|draft| {
                            if let Some(CodecFormatDraft::Protobuf { message, .. }) = &mut draft.format { *message = value; }
                        });
                        signals.edit();
                    } />
            </label>
            <label class="create-field"><span>"Batch message type · optional"</span>
                <input class="create-codec-batch-message" type="text"
                    prop:value=move || match signals.codec.get().format {
                        Some(CodecFormatDraft::Protobuf { batch_message, .. }) => batch_message,
                        _ => String::new(),
                    }
                    disabled=pending
                    on:input=move |event| {
                        let value = event_target_value(&event);
                        signals.codec.update(|draft| {
                            if let Some(CodecFormatDraft::Protobuf { batch_message, .. }) = &mut draft.format { *batch_message = value; }
                        });
                        signals.edit();
                    } />
            </label>
        </Show>
    }
    .into_any()
}

/// The codec's jaq transformations for each direction.
#[component]
fn CodecTransformationEditor(signals: CreateSignals) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <Show when=move || signals.codec.get().transformations().is_some() fallback=|| ()>
            <fieldset class="create-choice-group create-codec-directions">
                <legend>"Jaq transformations and direction"</legend>
                <label class="create-check"><input class="create-codec-ingestion-enabled" type="checkbox"
                    prop:checked=move || signals.codec.get().transformations().is_some_and(|value| value.ingestion.is_some())
                    disabled=pending
                    on:change=move |event| {
                        let checked = event_target_checked(&event);
                        signals.codec.update(|draft| {
                            if let Some(value) = draft.transformations_mut() {
                                value.ingestion = if checked { Some(String::new()) } else { None };
                            }
                        });
                        signals.edit();
                    } /><span>"On ingestion · decode"</span></label>
                <Show when=move || signals.codec.get().transformations().is_some_and(|value| value.ingestion.is_some()) fallback=|| ()>
                    <label class="create-field"><span>"Ingestion jaq program"</span>
                        <textarea class="create-codec-ingestion-program" spellcheck="false"
                            prop:value=move || program_text(signals, ProgramDirection::Ingestion)
                            disabled=pending
                            on:input=move |event| {
                                let value = event_target_textarea_value(&event);
                                signals.codec.update(|draft| {
                                    if let Some(transforms) = draft.transformations_mut() { transforms.ingestion = Some(value); }
                                });
                                signals.edit();
                            }></textarea>
                    </label>
                </Show>
                <label class="create-check"><input class="create-codec-emitting-enabled" type="checkbox"
                    prop:checked=move || signals.codec.get().transformations().is_some_and(|value| value.emitting.is_some())
                    disabled=pending
                    on:change=move |event| {
                        let checked = event_target_checked(&event);
                        signals.codec.update(|draft| {
                            if let Some(value) = draft.transformations_mut() {
                                value.emitting = if checked { Some(String::new()) } else { None };
                                if !checked { value.emitting_batch = None; }
                            }
                        });
                        signals.edit();
                    } /><span>"On emitting · encode"</span></label>
                <Show when=move || signals.codec.get().transformations().is_some_and(|value| value.emitting.is_some()) fallback=|| ()>
                    <label class="create-field"><span>"Emitting jaq program"</span>
                        <textarea class="create-codec-emitting-program" spellcheck="false"
                            prop:value=move || program_text(signals, ProgramDirection::Emitting)
                            disabled=pending
                            on:input=move |event| {
                                let value = event_target_textarea_value(&event);
                                signals.codec.update(|draft| {
                                    if let Some(transforms) = draft.transformations_mut() { transforms.emitting = Some(value); }
                                });
                                signals.edit();
                            }></textarea>
                    </label>
                    <label class="create-check"><input class="create-codec-batch-enabled" type="checkbox"
                        prop:checked=move || signals.codec.get().transformations().is_some_and(|value| value.emitting_batch.is_some())
                        disabled=pending
                        on:change=move |event| {
                            let checked = event_target_checked(&event);
                            signals.codec.update(|draft| {
                                if let Some(value) = draft.transformations_mut() {
                                    value.emitting_batch = if checked { Some(String::new()) } else { None };
                                }
                            });
                            signals.edit();
                        } /><span>"On emitting batch · replace the format container"</span></label>
                    <Show when=move || signals.codec.get().transformations().is_some_and(|value| value.emitting_batch.is_some()) fallback=|| ()>
                        <label class="create-field"><span>"Batch jaq program"</span>
                            <textarea class="create-codec-batch-program" spellcheck="false"
                                prop:value=move || program_text(signals, ProgramDirection::EmittingBatch)
                                disabled=pending
                                on:input=move |event| {
                                    let value = event_target_textarea_value(&event);
                                    signals.codec.update(|draft| {
                                        if let Some(transforms) = draft.transformations_mut() { transforms.emitting_batch = Some(value); }
                                    });
                                    signals.edit();
                                }></textarea>
                        </label>
                    </Show>
                </Show>
            </fieldset>
        </Show>
    }
    .into_any()
}

/// The rounding words a coarse duration unit takes, the exact rule without one first.
const ROUNDING_CHOICES: [Option<DurationRounding>; 4] = [
    None,
    Some(DurationRounding::Round),
    Some(DurationRounding::Ceil),
    Some(DurationRounding::Floor),
];

/// The value a rounding choice's control carries: its keyword, or `none` for the exact rule.
fn rounding_value(rounding: Option<DurationRounding>) -> String {
    match rounding {
        Some(rounding) => rounding.as_ref().to_string(),
        None => "none".to_string(),
    }
}

/// The label of a rounding choice: its keyword, or what the rule does without one.
fn rounding_label(rounding: Option<DurationRounding>) -> String {
    match rounding {
        Some(rounding) => rounding.as_ref().to_string(),
        None => "EXACT".to_string(),
    }
}

/// The codec's ordered field encoding rules.
#[component]
fn CodecEncodingEditor(signals: CreateSignals) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <Show when=move || signals.codec.get().format.as_ref().is_some_and(|format| format.kind() != CodecFormatKind::Syslog) fallback=|| ()>
            <div class="create-codec-encoding">
                <p>"Field encoding rules"</p>
                <For each=move || { (0..signals.codec.get().encoding_rules.len()).collect::<Vec<_>>() }
                    key=|index| *index
                    children=move |index| view! {
                        <div class="create-codec-encoding-entry create-field-row">
                            <label class="create-field"><span>"Field"</span>
                                <input class="create-codec-encoding-field" type="text"
                                    prop:value=move || match signals.codec.get().encoding_rules.get(index) {
                                        Some(rule) => rule.field.clone(),
                                        None => String::new(),
                                    }
                                    disabled=pending
                                    on:input=move |event| {
                                        let value = event_target_value(&event);
                                        signals.codec.update(|draft| {
                                            if let Some(rule) = draft.encoding_rules.get_mut(index) { rule.field = value; }
                                        });
                                        signals.edit();
                                    } />
                            </label>
                            <div class="create-codec-encoding-format create-mode-options" aria-label="Encoding">
                                <For each=|| { CodecEncoding::iter().collect::<Vec<_>>() }
                                    key=|encoding| encoding.as_ref().to_string()
                                    children=move |encoding| view! {
                                        <button type="button" data-value=encoding.as_ref().to_string()
                                            class:active=move || signals.codec.get().encoding_rules.get(index).is_some_and(|rule| rule.encoding.as_ref() == encoding.as_ref())
                                            disabled=pending
                                            on:click=move |_| {
                                                signals.codec.update(|draft| {
                                                    if let Some(rule) = draft.encoding_rules.get_mut(index) { rule.select_encoding(encoding); }
                                                });
                                                signals.edit();
                                            }>{encoding.as_ref().to_string()}</button>
                                    } />
                            </div>
                            <Show when=move || signals.codec.get().encoding_rules.get(index).is_some_and(|rule| rule.encoding.takes_rounding()) fallback=|| ()>
                                <div class="create-codec-encoding-rounding create-mode-options" aria-label="Rounding">
                                    <For each=|| { ROUNDING_CHOICES.to_vec() }
                                        key=|rounding| rounding_value(*rounding)
                                        children=move |rounding| view! {
                                            <button type="button" data-value=rounding_value(rounding)
                                                class:active=move || signals.codec.get().encoding_rules.get(index).is_some_and(|rule| rule.encoding.rounding() == rounding)
                                                disabled=pending
                                                on:click=move |_| {
                                                    signals.codec.update(|draft| {
                                                        if let Some(rule) = draft.encoding_rules.get_mut(index) { rule.select_rounding(rounding); }
                                                    });
                                                    signals.edit();
                                                }>{rounding_label(rounding)}</button>
                                        } />
                                </div>
                            </Show>
                            <Show when=move || signals.codec.get().encoding_rules.get(index).is_some_and(|rule| rule.encoding.takes_fixed_point_scale()) fallback=|| ()>
                                <label class="create-field"><span>"Scale (0-76)"</span>
                                    <input class="create-codec-encoding-scale" type="number" min="0" max="76" step="1"
                                        prop:value=move || match signals.codec.get().encoding_rules.get(index) {
                                            Some(rule) => rule.fixed_point_scale.clone(),
                                            None => String::new(),
                                        }
                                        disabled=pending
                                        on:input=move |event| {
                                            let value = event_target_value(&event);
                                            signals.codec.update(|draft| {
                                                if let Some(rule) = draft.encoding_rules.get_mut(index) {
                                                    rule.set_fixed_point_scale(value);
                                                }
                                            });
                                            signals.edit();
                                        } />
                                </label>
                            </Show>
                            <button type="button" class="create-codec-encoding-remove" disabled=pending
                                on:click=move |_| {
                                    signals.codec.update(|draft| {
                                        if index < draft.encoding_rules.len() { draft.encoding_rules.remove(index); }
                                    });
                                    signals.edit();
                                }>"Remove"</button>
                        </div>
                    } />
                <button type="button" class="create-codec-encoding-add" disabled=pending
                    on:click=move |_| {
                        signals.codec.update(|draft| draft.encoding_rules.push(EncodingRuleDraft::default()));
                        signals.edit();
                    }>"Add encoding rule"</button>
            </div>
        </Show>
    }
    .into_any()
}
