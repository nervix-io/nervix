//! Structured field and branch controls for the create popup.
//!
//! Layer: edges.
//!
//! - **Owns.** Ordered field controls, nested type layers, wire type and mode selection, the
//!   AVRO array layers around an item type, the branch's typed schema reference control, and the
//!   parametrizer's choice of partition declaration with the count it writes.
//! - **Depends on.** Browser draft signals, model-owned type variants and partition declaration
//!   kinds, and the shared choice UI.
//! - **Must not know.** Registry internals, statement parsing, or how a command is dispatched.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use leptos::prelude::*;
use nervix_models::{
    AvroType, CborType, JsonType, ParametrizerPartitionsKind, ScalarKind, WireSchemaStrictness,
};
use strum::IntoEnumIterator as _;

use super::{
    ChoiceControl, ChoiceGroup, CreateSignals, RequestSender, event_target_checked,
    event_target_value,
    schema_draft::{
        CollectionLayer, DecimalDigitsDraft, SchemaFieldDraft, WireFieldDraft, WireFieldType,
        WireFormat,
    },
};

#[component]
pub(super) fn SchemaEditor(
    signals: CreateSignals,
    name_input: NodeRef<leptos::html::Input>,
) -> impl IntoView {
    view! {
        <label class="create-field">
            <span>"Schema name"</span>
            <input node_ref=name_input class="create-name" type="text" autocomplete="off"
                prop:value=move || signals.structured.get().schema.name
                disabled=move || signals.progress.get().is_pending()
                on:input=move |event| {
                    let name = event_target_value(&event);
                    signals.structured.update(|drafts| drafts.schema.name = name);
                    signals.edit();
                } />
        </label>
        <div class="create-fields" aria-label="Schema fields">
            <For
                each=move || { (0..signals.structured.get().schema.fields.len()).collect::<Vec<_>>() }
                key=|index| *index
                children=move |index| view! { <SchemaFieldEditor signals=signals index=index /> }
            />
            <button class="create-add-field" type="button"
                disabled=move || signals.progress.get().is_pending()
                on:click=move |_| {
                    signals.structured.update(|drafts| drafts.schema.fields.push(SchemaFieldDraft::default()));
                    signals.edit();
                }>"Add field"</button>
        </div>
    }
    .into_any()
}

#[component]
fn SchemaFieldEditor(signals: CreateSignals, index: usize) -> impl IntoView {
    view! {
        <div class="create-field-entry">
            <div class="create-field-entry-head">
                <strong>{format!("Field {}", index + 1)}</strong>
                <div class="create-field-actions">
                    <button type="button" aria-label=format!("Move field {} up", index + 1)
                        disabled=move || signals.progress.get().is_pending() || index == 0
                        on:click=move |_| {
                            if index > 0 {
                                signals.structured.update(|drafts| drafts.schema.move_field_up(index));
                                signals.edit();
                            }
                        }>"↑"</button>
                    <button type="button" aria-label=format!("Move field {} down", index + 1)
                        disabled=move || signals.progress.get().is_pending()
                        on:click=move |_| {
                            if index.checked_add(1).is_some() {
                                signals.structured.update(|drafts| drafts.schema.move_field_down(index));
                                signals.edit();
                            }
                        }>"↓"</button>
                    <button type="button" aria-label=format!("Remove field {}", index + 1)
                        disabled=move || signals.progress.get().is_pending()
                        on:click=move |_| {
                            signals.structured.update(|drafts| drafts.schema.remove_field(index));
                            signals.edit();
                        }>"Remove"</button>
                </div>
            </div>
            <label class="create-field">
                <span>"Field name"</span>
                <input class="create-field-name" type="text" autocomplete="off"
                    prop:value=move || {
                        let drafts = signals.structured.get();
                        match drafts.schema.fields.get(index) {
                            Some(field) => field.name.clone(),
                            None => String::new(),
                        }
                    }
                    disabled=move || signals.progress.get().is_pending()
                    on:input=move |event| {
                        let name = event_target_value(&event);
                        signals.structured.update(|drafts| drafts.schema.set_field_name(index, name));
                        signals.edit();
                    } />
            </label>
            <fieldset class="create-field-type">
                <legend>"Scalar type"</legend>
                <div class="create-type-options">
                    <For
                        each=move || { ScalarKind::ALL.to_vec() }
                        key=|kind| kind.to_string()
                        children=move |kind| {
                            let label = kind.to_string();
                            view! {
                                <button type="button" data-type=label.clone()
                                    class:active=move || {
                                        let drafts = signals.structured.get();
                                        drafts.schema.fields.get(index).is_some_and(|field| field.ty.scalar == Some(kind))
                                    }
                                    disabled=move || signals.progress.get().is_pending()
                                    on:click=move |_| {
                                        signals.structured.update(|drafts| drafts.schema.set_field_scalar(index, kind));
                                        signals.edit();
                                    }>{label.clone()}</button>
                            }
                        }
                    />
                </div>
                <Show when=move || {
                    let drafts = signals.structured.get();
                    drafts.schema.fields.get(index).is_some_and(|field| field.ty.scalar == Some(ScalarKind::Decimal))
                } fallback=|| ()>
                    <DecimalDigitsEditor signals=signals index=index wire_format=None />
                </Show>
            </fieldset>
            <div class="create-type-layers">
                <span>"Collection layers · inner to outer"</span>
                <For
                    each=move || {
                        let drafts = signals.structured.get();
                        match drafts.schema.fields.get(index) {
                            Some(field) => (0..field.ty.layers.len()).collect::<Vec<_>>(),
                            None => Vec::new(),
                        }
                    }
                    key=|layer| *layer
                    children=move |layer| view! {
                        <div class="create-type-layer">
                            <span>{move || {
                                let drafts = signals.structured.get();
                                match drafts.schema.fields.get(index).and_then(|field| field.ty.layers.get(layer)) {
                                    Some(CollectionLayer::Vector) => "Vector".to_string(),
                                    Some(CollectionLayer::Array { .. }) => "Fixed array".to_string(),
                                    None => String::new(),
                                }
                            }}</span>
                            <Show when=move || {
                                let drafts = signals.structured.get();
                                matches!(drafts.schema.fields.get(index).and_then(|field| field.ty.layers.get(layer)), Some(CollectionLayer::Array { .. }))
                            } fallback=|| ()>
                                <label class="create-field">
                                    <span>"Length"</span>
                                    <input class="create-array-length" type="number" min="1" max="2147483647"
                                        prop:value=move || {
                                            let drafts = signals.structured.get();
                                            match drafts.schema.fields.get(index).and_then(|field| field.ty.layers.get(layer)) {
                                                Some(CollectionLayer::Array { length }) => length.clone(),
                                                Some(CollectionLayer::Vector) | None => String::new(),
                                            }
                                        }
                                        disabled=move || signals.progress.get().is_pending()
                                        on:input=move |event| {
                                            let value = event_target_value(&event);
                                            signals.structured.update(|drafts| drafts.schema.set_array_length(index, layer, value));
                                            signals.edit();
                                        } />
                                </label>
                            </Show>
                            <button type="button" aria-label=format!("Remove collection layer {}", layer + 1)
                                disabled=move || signals.progress.get().is_pending()
                                on:click=move |_| {
                                    signals.structured.update(|drafts| drafts.schema.remove_field_layer(index, layer));
                                    signals.edit();
                                }>"Remove"</button>
                        </div>
                    }
                />
                <div class="create-type-layer-add">
                    <button class="create-add-vector" type="button" disabled=move || signals.progress.get().is_pending()
                        on:click=move |_| {
                            signals.structured.update(|drafts| drafts.schema.push_field_layer(index, CollectionLayer::Vector));
                            signals.edit();
                        }>"Wrap in vector"</button>
                    <button class="create-add-array" type="button" disabled=move || signals.progress.get().is_pending()
                        on:click=move |_| {
                            signals.structured.update(|drafts| drafts.schema.push_field_layer(index, CollectionLayer::Array { length: String::new() }));
                            signals.edit();
                        }>"Wrap in fixed array"</button>
                </div>
            </div>
            <label class="create-check">
                <input class="create-field-optional" type="checkbox"
                    prop:checked=move || signals.structured.get().schema.fields.get(index).is_some_and(|field| field.optional)
                    disabled=move || signals.progress.get().is_pending()
                    on:change=move |event| {
                        let checked = event_target_checked(&event);
                        signals.structured.update(|drafts| drafts.schema.set_field_optional(index, checked));
                        signals.edit();
                    } />
                <span>"Optional"</span>
            </label>
            <label class="create-check">
                <input class="create-field-sensitive" type="checkbox"
                    prop:checked=move || signals.structured.get().schema.fields.get(index).is_some_and(|field| field.sensitive)
                    disabled=move || signals.progress.get().is_pending()
                    on:change=move |event| {
                        let checked = event_target_checked(&event);
                        signals.structured.update(|drafts| drafts.schema.set_field_sensitive(index, checked));
                        signals.edit();
                    } />
                <span>"Sensitive"</span>
            </label>
        </div>
    }
    .into_any()
}

#[component]
fn DecimalDigitsEditor(
    signals: CreateSignals,
    index: usize,
    wire_format: Option<WireFormat>,
) -> impl IntoView {
    let digits = Signal::derive(move || {
        signals.structured.with(|drafts| {
            drafts
                .decimal_digits(index, wire_format)
                .cloned()
                .unwrap_or_default()
        })
    });
    view! {
        <DecimalDigitsFields digits=digits
            pending=Signal::derive(move || signals.progress.get().is_pending())
            set_precision=Callback::new(move |value| {
                signals.structured.update(|drafts| {
                    if let Some(digits) = drafts.decimal_digits_mut(index, wire_format) {
                        digits.precision = value;
                    }
                });
                signals.edit();
            })
            set_scale=Callback::new(move |value| {
                signals.structured.update(|drafts| {
                    if let Some(digits) = drafts.decimal_digits_mut(index, wire_format) {
                        digits.scale = value;
                    }
                });
                signals.edit();
            }) />
    }
}

#[component]
pub(super) fn DecimalDigitsFields(
    digits: Signal<DecimalDigitsDraft>,
    pending: Signal<bool>,
    set_precision: Callback<String>,
    set_scale: Callback<String>,
) -> impl IntoView {
    view! {
        <div class="create-field-row create-decimal-digits">
            <label class="create-field">
                <span>"Precision"</span>
                <input class="create-decimal-precision" type="number" min="1" max="76"
                    prop:value=move || digits.get().precision
                    disabled=move || pending.get()
                    on:input=move |event| set_precision.run(event_target_value(&event)) />
            </label>
            <label class="create-field">
                <span>"Scale"</span>
                <input class="create-decimal-scale" type="number" min="0" max="76"
                    prop:value=move || digits.get().scale
                    disabled=move || pending.get()
                    on:input=move |event| set_scale.run(event_target_value(&event)) />
            </label>
        </div>
    }
}

#[component]
pub(super) fn WireSchemaEditor(
    signals: CreateSignals,
    name_input: NodeRef<leptos::html::Input>,
    format: WireFormat,
) -> impl IntoView {
    view! {
        <label class="create-field">
            <span>{format!("Wire {} schema name", format.label())}</span>
            <input node_ref=name_input class="create-name" type="text" autocomplete="off"
                prop:value=move || signals.structured.get().wire(format).name.clone()
                disabled=move || signals.progress.get().is_pending()
                on:input=move |event| {
                    let name = event_target_value(&event);
                    signals.structured.update(|drafts| drafts.wire_mut(format).name = name);
                    signals.edit();
                } />
        </label>
        <fieldset class="create-mode-options">
            <legend>"Unknown fields"</legend>
            <div class="create-choice-buttons">
                <For each=move || { WireSchemaStrictness::iter().collect::<Vec<_>>() } key=|mode| mode.as_ref().to_string()
                    children=move |mode| {
                        let label = mode.as_ref().to_string();
                        view! {
                            <button type="button" data-value=label.clone()
                                class:active=move || signals.structured.get().wire(format).mode == Some(mode)
                                disabled=move || signals.progress.get().is_pending()
                                on:click=move |_| {
                                    signals.structured.update(|drafts| drafts.wire_mut(format).mode = Some(mode));
                                    signals.edit();
                                }>{label.clone()}</button>
                        }
                    } />
            </div>
        </fieldset>
        <div class="create-fields" aria-label=format!("Wire {} fields", format.label())>
            <For
                each=move || { (0..signals.structured.get().wire(format).fields.len()).collect::<Vec<_>>() }
                key=|index| *index
                children=move |index| view! { <WireFieldEditor signals=signals format=format index=index /> }
            />
            <button class="create-add-field" type="button" disabled=move || signals.progress.get().is_pending()
                on:click=move |_| {
                    signals.structured.update(|drafts| drafts.wire_mut(format).fields.push(WireFieldDraft::default()));
                    signals.edit();
                }>"Add field"</button>
        </div>
    }
    .into_any()
}

/// The type choices of a wire field: every JSON and CBOR type, their bare `array` included, or
/// the AVRO item types an array is built around.
fn wire_types(format: WireFormat) -> Vec<WireFieldType> {
    match format {
        WireFormat::Json => JsonType::iter().map(WireFieldType::Json).collect(),
        WireFormat::Cbor => CborType::iter().map(WireFieldType::Cbor).collect(),
        WireFormat::Avro => AvroType::scalar_variants()
            .iter()
            .cloned()
            .map(WireFieldType::Avro)
            .chain([WireFieldType::AvroDecimal {
                digits: DecimalDigitsDraft::default(),
                arrays: 0,
            }])
            .collect(),
    }
}

fn wire_type_label(ty: &WireFieldType) -> String {
    match ty {
        WireFieldType::Json(ty) => ty.to_string(),
        WireFieldType::Cbor(ty) => ty.to_string(),
        WireFieldType::Avro(ty) => ty.to_string(),
        WireFieldType::AvroDecimal { .. } => "decimal".to_string(),
    }
}

#[component]
fn WireFieldEditor(signals: CreateSignals, format: WireFormat, index: usize) -> impl IntoView {
    view! {
        <div class="create-field-entry">
            <div class="create-field-entry-head">
                <strong>{format!("Field {}", index + 1)}</strong>
                <div class="create-field-actions">
                    <button type="button" aria-label=format!("Move field {} up", index + 1)
                        disabled=move || signals.progress.get().is_pending() || index == 0
                        on:click=move |_| {
                            if index > 0 {
                                signals.structured.update(|drafts| drafts.wire_mut(format).move_field_up(index));
                                signals.edit();
                            }
                        }>"↑"</button>
                    <button type="button" aria-label=format!("Move field {} down", index + 1)
                        disabled=move || signals.progress.get().is_pending()
                        on:click=move |_| {
                            if index.checked_add(1).is_some() {
                                signals.structured.update(|drafts| drafts.wire_mut(format).move_field_down(index));
                                signals.edit();
                            }
                        }>"↓"</button>
                    <button type="button" aria-label=format!("Remove field {}", index + 1)
                        disabled=move || signals.progress.get().is_pending()
                        on:click=move |_| {
                            signals.structured.update(|drafts| drafts.wire_mut(format).remove_field(index));
                            signals.edit();
                        }>"Remove"</button>
                </div>
            </div>
            <label class="create-field">
                <span>"Field name"</span>
                <input class="create-field-name" type="text" autocomplete="off"
                    prop:value=move || {
                        let drafts = signals.structured.get();
                        match drafts.wire(format).fields.get(index) {
                            Some(field) => field.name.clone(),
                            None => String::new(),
                        }
                    }
                    disabled=move || signals.progress.get().is_pending()
                    on:input=move |event| {
                        let name = event_target_value(&event);
                        signals.structured.update(|drafts| drafts.wire_mut(format).set_field_name(index, name));
                        signals.edit();
                    } />
            </label>
            <fieldset class="create-field-type">
                <legend>"Wire type"</legend>
                <div class="create-type-options">
                    <For each=move || { wire_types(format) } key=wire_type_label
                        children=move |ty| {
                            let label = wire_type_label(&ty);
                            let choice = ty.clone();
                            view! {
                                <button type="button" data-type=label.clone()
                                    class:active=move || signals.structured.get().wire(format).field_is_built_from(index, &choice)
                                    disabled=move || signals.progress.get().is_pending()
                                    on:click=move |_| {
                                        signals.structured.update(|drafts| drafts.wire_mut(format).set_field_type(index, ty.clone()));
                                        signals.edit();
                                    }>{label.clone()}</button>
                            }
                        } />
                </div>
            </fieldset>
            <Show when=move || signals.structured.with(|drafts| drafts.decimal_digits(index, Some(format)).is_some()) fallback=|| ()>
                <DecimalDigitsEditor signals=signals index=index wire_format=Some(format) />
            </Show>
            <Show when=move || format == WireFormat::Avro fallback=|| ()>
                <div class="create-wire-array-layers">
                    <span>"Array layers · inner to outer"</span>
                    <For
                        each=move || { (0..signals.structured.get().wire(format).field_array_layers(index)).collect::<Vec<_>>() }
                        key=|layer| *layer
                        children=move |layer| view! {
                            <div class="create-wire-array-layer">
                                <span>"Array"</span>
                                <button type="button" aria-label=format!("Remove array layer {}", layer + 1)
                                    disabled=move || signals.progress.get().is_pending()
                                    on:click=move |_| {
                                        signals.structured.update(|drafts| drafts.wire_mut(format).remove_field_array_layer(index));
                                        signals.edit();
                                    }>"Remove"</button>
                            </div>
                        }
                    />
                    <button class="create-add-wire-array" type="button"
                        disabled=move || signals.progress.get().is_pending() || !signals.structured.get().wire(format).field_wraps_in_array(index)
                        on:click=move |_| {
                            signals.structured.update(|drafts| drafts.wire_mut(format).push_field_array_layer(index));
                            signals.edit();
                        }>"Wrap in array"</button>
                </div>
            </Show>
            <label class="create-check">
                <input class="create-field-optional" type="checkbox"
                    prop:checked=move || signals.structured.get().wire(format).fields.get(index).is_some_and(|field| field.optional)
                    disabled=move || signals.progress.get().is_pending()
                    on:change=move |event| {
                        let checked = event_target_checked(&event);
                        signals.structured.update(|drafts| drafts.wire_mut(format).set_field_optional(index, checked));
                        signals.edit();
                    } />
                <span>"Optional"</span>
            </label>
        </div>
    }
    .into_any()
}

#[component]
pub(super) fn ParametrizerEditor(
    signals: CreateSignals,
    name_input: NodeRef<leptos::html::Input>,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    view! {
        <label class="create-field">
            <span>"Parametrizer name"</span>
            <input node_ref=name_input class="create-name" type="text" autocomplete="off"
                prop:value=move || signals.structured.get().parametrizer.name
                disabled=move || signals.progress.get().is_pending()
                on:input=move |event| {
                    let name = event_target_value(&event);
                    signals.structured.update(|drafts| drafts.parametrizer.name = name);
                    signals.edit();
                } />
        </label>
        <ChoiceGroup class_name="create-schema-ref" label="Key schema"
            control=ChoiceControl::BranchSchema signals=signals request_tx=request_tx
            session_generation=session_generation />
        <Show when=move || signals.structured.get().parametrizer.schema.is_some() fallback=|| ()>
            <p class="create-selected-schema">{move || {
                let parametrizer = signals.structured.get().parametrizer;
                match parametrizer.schema {
                    Some(schema) => format!("Selected schema: {}", schema.name()),
                    None => String::new(),
                }
            }}</p>
        </Show>
        <Show when=move || {
            let parametrizer = signals.structured.get().parametrizer;
            parametrizer.schema.is_some_and(|schema| !schema.is_current())
        } fallback=|| ()>
            <p class="create-reference-invalid" role="alert">"The selected schema's domain changed. Select a schema again."</p>
        </Show>
        <label class="create-field">
            <span>"TTL"</span>
            <input class="create-ttl" type="text" autocomplete="off"
                prop:value=move || signals.structured.get().parametrizer.ttl
                disabled=move || signals.progress.get().is_pending()
                on:input=move |event| {
                    let ttl = event_target_value(&event);
                    signals.structured.update(|drafts| drafts.parametrizer.ttl = ttl);
                    signals.edit();
                } />
        </label>
        <fieldset class="create-choice-group create-partitions-options">
            <legend>"Partitions"</legend>
            <div class="create-choice-buttons">
                // The kinds, and how each is written, come from the declaration's vocabulary.
                <For each=move || { ParametrizerPartitionsKind::iter().collect::<Vec<_>>() }
                    key=|kind| kind.choice()
                    children=move |kind| view! {
                        <button type="button" data-value=kind.choice()
                            class:active=move || signals.structured.get().parametrizer.partitions_kind == kind
                            disabled=move || signals.progress.get().is_pending()
                            on:click=move |_| {
                                signals.structured.update(|drafts| drafts.parametrizer.partitions_kind = kind);
                                signals.edit();
                            }>{kind.choice().replace("<count>", "COUNT")}</button>
                    } />
            </div>
        </fieldset>
        <Show when=move || signals.structured.get().parametrizer.partitions_kind.writes_count() fallback=|| ()>
            <label class="create-field">
                <span>"Partition count"</span>
                <input class="create-partitions" type="number" min="1" max="65535"
                    prop:value=move || signals.structured.get().parametrizer.partitions
                    disabled=move || signals.progress.get().is_pending()
                    on:input=move |event| {
                        let partitions = event_target_value(&event);
                        signals.structured.update(|drafts| drafts.parametrizer.partitions = partitions);
                        signals.edit();
                    } />
            </label>
        </Show>
        <label class="create-field">
            <span>"Maximum branches"</span>
            <input class="create-max-branches" type="text" inputmode="numeric" autocomplete="off"
                aria-required="true"
                prop:value=move || signals.structured.get().parametrizer.max_branches
                disabled=move || signals.progress.get().is_pending()
                on:input=move |event| {
                    let max_branches = event_target_value(&event);
                    signals.structured.update(|drafts| drafts.parametrizer.max_branches = max_branches);
                    signals.edit();
                } />
        </label>
    }
    .into_any()
}
