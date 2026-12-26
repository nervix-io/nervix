//! The working memory, model tensors and carried state of a visual inferencer.
//!
//! Layer: edges.
//!
//! - **Owns.** Browser editing of an inferencer's `WORKING MEMORY` choice, its ordered `INPUTS`
//!   mappings with the expression or the state field that fills each, its carried state's schema
//!   and listed fields with each field's `INITIALIZE` value, `SAVE` output and tensor, its ordered
//!   `OUTPUT SCHEMA` tensors, every tensor's dense shape axis by axis, the live input, state
//!   schema and state field pickers, and the execution mode its shapes imply.
//! - **Depends on.** The inferencer draft, typed choice controls and Leptos signals.
//! - **Must not know.** ONNX inspection, the fields or types a schema declares, tensor conversion
//!   or model execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use leptos::prelude::*;
use nervix_models::{InferencerExecutionMode, InferencerWorkingMemory};

use super::{
    ChoiceControl, CreateSignals, RequestSender,
    choice_group::ChoiceGroup,
    event_target_textarea_value, event_target_value,
    processor_draft::ProcessorFamily,
    processor_editor::indices,
    processor_inferencer_draft::{
        DimensionKind, EditedShape, InferencerDraft, InputSourceKind, StateDraft,
        StateFieldContext, StateInitialDraft, TensorList, TensorListEdit,
        working_memory_consequence,
    },
};

/// Applies `edit` to the open inferencer draft as one edit of the form.
fn edit_inferencer(signals: CreateSignals, edit: impl FnOnce(&mut InferencerDraft)) {
    signals
        .processor(ProcessorFamily::Inferencer)
        .update(|draft| {
            if let Some(inferencer) = draft.inferencer_mut() {
                edit(inferencer);
            }
        });
    signals.edit();
}

/// Applies `edit` to the open inferencer's carried state, while it carries one, as one edit of
/// the form.
fn edit_state(signals: CreateSignals, edit: impl FnOnce(&mut StateDraft)) {
    edit_inferencer(signals, |inferencer| {
        if let Some(state) = &mut inferencer.state {
            edit(state);
        }
    });
}

/// What `read` reads from the open inferencer draft, tracked by the view that reads it.
fn read_inferencer<T: Default>(
    signals: CreateSignals,
    read: impl FnOnce(&InferencerDraft) -> T,
) -> T {
    signals
        .processor(ProcessorFamily::Inferencer)
        .with(|draft| match draft.inferencer() {
            Some(inferencer) => read(inferencer),
            None => T::default(),
        })
}

/// The static presentation of one tensor list's controls.
struct TensorListText {
    section: &'static str,
    heading: &'static str,
    explanation: &'static str,
    list: &'static str,
    entry: &'static str,
    add: &'static str,
    add_label: &'static str,
    up: &'static str,
    down: &'static str,
    remove: &'static str,
}

fn tensor_list_text(list: TensorList) -> TensorListText {
    match list {
        TensorList::Inputs => TensorListText {
            section: "create-inferencer-inputs",
            heading: "INPUTS",
            explanation: "Each model input is filled by an expression over the live input record, \
                          the one place an inferencer reads it, or receives one field of the \
                          state schema whole.",
            list: "create-inferencer-input-list",
            entry: "Input tensor",
            add: "create-inferencer-add-input",
            add_label: "Add input tensor",
            up: "create-inferencer-input-up",
            down: "create-inferencer-input-down",
            remove: "create-inferencer-remove-input",
        },
        TensorList::Outputs => TensorListText {
            section: "create-inferencer-outputs",
            heading: "OUTPUT SCHEMA",
            explanation: "Each model output becomes a generated field of the same name, which the \
                          routes read.",
            list: "create-inferencer-output-list",
            entry: "Output tensor",
            add: "create-inferencer-add-output",
            add_label: "Add output tensor",
            up: "create-inferencer-output-up",
            down: "create-inferencer-output-down",
            remove: "create-inferencer-remove-output",
        },
    }
}

/// The classes of the shape editor of `edited`.
fn shape_class(edited: EditedShape) -> &'static str {
    match edited {
        EditedShape::Input => "create-tensor-shape create-inferencer-input-shape",
        EditedShape::StateField => "create-tensor-shape create-inferencer-state-shape",
        EditedShape::Output => "create-tensor-shape create-inferencer-output-shape",
    }
}

/// The ordered tensors of one list: which one is edited, and adding, moving and removing them.
/// The language requires at least one tensor in each list, so the last one stays.
#[component]
fn TensorListControls(list: TensorList, signals: CreateSignals) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    let text = tensor_list_text(list);
    let count = move || read_inferencer(signals, |inferencer| inferencer.tensor_count(list));
    let active = move || read_inferencer(signals, |inferencer| inferencer.active_tensor(list));
    view! {
        <div class=text.list>
            <For each=move || indices(count()) key=|index| *index
                children=move |index| view! {
                    <button type="button" data-tensor-index=index.to_string()
                        class:active=move || active() == index
                        disabled=pending
                        on:click=move |_| edit_inferencer(signals, |inferencer| inferencer.edit_tensors(list, TensorListEdit::Select(index)))>
                        {format!("{} {}", text.entry, index + 1)}
                    </button>
                } />
            <button type="button" class=text.add disabled=pending
                on:click=move |_| edit_inferencer(signals, |inferencer| inferencer.edit_tensors(list, TensorListEdit::Add))>{text.add_label}</button>
        </div>
        <Show when=move || { count() > 0 } fallback=|| ()>
            <div class="create-inferencer-tensor-actions">
                <button type="button" class=text.up
                    disabled=move || { pending() || active() == 0 }
                    on:click=move |_| edit_inferencer(signals, |inferencer| inferencer.edit_tensors(list, TensorListEdit::MoveActiveUp))>"Move up"</button>
                <button type="button" class=text.down
                    disabled=move || { pending() || active() + 1 >= count() }
                    on:click=move |_| edit_inferencer(signals, |inferencer| inferencer.edit_tensors(list, TensorListEdit::MoveActiveDown))>"Move down"</button>
                <button type="button" class=text.remove
                    disabled=move || { pending() || count() <= 1 }
                    on:click=move |_| edit_inferencer(signals, |inferencer| inferencer.edit_tensors(list, TensorListEdit::RemoveActive))>"Remove tensor"</button>
            </div>
        </Show>
    }
    .into_any()
}

/// The dense shape `edited` names, axis by axis.
#[component]
fn TensorShapeEditor(edited: EditedShape, signals: CreateSignals) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    let kind = move |axis: usize| {
        read_inferencer(signals, |inferencer| {
            match inferencer.edited_shape(edited) {
                Some(shape) => shape.dimension_kind(axis),
                None => None,
            }
        })
    };
    let choose = move |axis: usize, chosen: DimensionKind| {
        edit_inferencer(signals, |inferencer| {
            if let Some(shape) = inferencer.edited_shape_mut(edited) {
                shape.set_kind(axis, chosen);
            }
        });
    };
    let section = view! {
        <fieldset class=shape_class(edited)>
            <legend>"Dense tensor shape"</legend>
            <p class="create-tensor-type">{move || read_inferencer(signals, |inferencer| match inferencer.edited_shape(edited) {
                Some(shape) => format!(
                    "{} TENSOR<{}>: an inferencer tensor is dense, of {} elements. Each axis has a fixed size, is DYNAMIC, or is the BATCH axis of a batched model.",
                    shape.representation.as_ref(),
                    shape.element_type.as_ref(),
                    shape.element_type.as_ref(),
                ),
                None => String::new(),
            })}</p>
            <div class="create-tensor-dimensions">
                <For each=move || indices(read_inferencer(signals, |inferencer| inferencer.edited_axis_count(edited))) key=|axis| *axis
                    children=move |axis| view! {
                        <div class="create-tensor-dimension" data-dimension=axis.to_string()>
                            <span>{format!("Axis {}", axis + 1)}</span>
                            <button type="button" data-dimension-kind="size"
                                class:active=move || kind(axis) == Some(DimensionKind::Size)
                                disabled=pending
                                on:click=move |_| choose(axis, DimensionKind::Size)>"Size"</button>
                            <button type="button" data-dimension-kind="dynamic"
                                class:active=move || kind(axis) == Some(DimensionKind::Dynamic)
                                disabled=pending
                                on:click=move |_| choose(axis, DimensionKind::Dynamic)>"DYNAMIC"</button>
                            <button type="button" data-dimension-kind="batch"
                                class:active=move || kind(axis) == Some(DimensionKind::Batch)
                                disabled=pending
                                on:click=move |_| choose(axis, DimensionKind::Batch)>"BATCH"</button>
                            <Show when=move || kind(axis) == Some(DimensionKind::Size) fallback=|| ()>
                                <input class="create-tensor-dimension-size" type="text" inputmode="numeric" autocomplete="off"
                                    aria-label=format!("Axis {} size", axis + 1)
                                    prop:value=move || read_inferencer(signals, |inferencer| match inferencer.edited_shape(edited) {
                                        Some(shape) => shape.size_text(axis),
                                        None => String::new(),
                                    })
                                    disabled=pending
                                    on:input=move |event| {
                                        let value = event_target_value(&event);
                                        edit_inferencer(signals, |inferencer| {
                                            if let Some(shape) = inferencer.edited_shape_mut(edited) { shape.set_size(axis, value); }
                                        });
                                    } />
                            </Show>
                            <button type="button" class="create-tensor-remove-dimension" disabled=pending
                                on:click=move |_| edit_inferencer(signals, |inferencer| {
                                    if let Some(shape) = inferencer.edited_shape_mut(edited) { shape.remove_dimension(axis); }
                                })>"Remove axis"</button>
                        </div>
                    } />
            </div>
            <button type="button" class="create-tensor-add-dimension" disabled=pending
                on:click=move |_| edit_inferencer(signals, |inferencer| {
                    if let Some(shape) = inferencer.edited_shape_mut(edited) { shape.add_dimension(); }
                })>"Add axis"</button>
        </fieldset>
    };
    section.into_any()
}

/// A text field of the tensor or state field being edited.
#[component]
fn TensorTextField(
    class_name: &'static str,
    label: &'static str,
    read: fn(&InferencerDraft) -> String,
    write: fn(&mut InferencerDraft, String),
    signals: CreateSignals,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <label class="create-field"><span>{label}</span>
            <input class=class_name type="text" autocomplete="off" spellcheck="false"
                prop:value=move || read_inferencer(signals, read)
                disabled=pending
                on:input=move |event| {
                    let value = event_target_value(&event);
                    edit_inferencer(signals, |inferencer| write(inferencer, value));
                } />
        </label>
    }
    .into_any()
}

fn input_tensor(inferencer: &InferencerDraft) -> String {
    match inferencer.inputs.active() {
        Some(mapping) => mapping.tensor.clone(),
        None => String::new(),
    }
}

fn set_input_tensor(inferencer: &mut InferencerDraft, value: String) {
    if let Some(mapping) = inferencer.inputs.active_mut() {
        mapping.tensor = value;
    }
}

fn input_expression(inferencer: &InferencerDraft) -> String {
    match inferencer.inputs.active() {
        Some(mapping) => mapping.expression().unwrap_or_default().to_string(),
        None => String::new(),
    }
}

/// What the `INPUTS` mapping being edited receives from the state field it reads.
fn input_state_tensor_text(inferencer: &InferencerDraft) -> String {
    match inferencer.active_input_state_tensor() {
        Some(tensor) => format!(
            "The model receives the field whole as {}, the tensor the carried state declares for \
             it.",
            tensor.to_canonical_plexus()
        ),
        None => "The model receives the field whole, as the tensor the carried state below \
                 declares for it."
            .to_string(),
    }
}

fn state_save(inferencer: &InferencerDraft) -> String {
    match inferencer.active_state_field() {
        Some(listed) => listed.save.clone(),
        None => String::new(),
    }
}

fn set_state_save(inferencer: &mut InferencerDraft, value: String) {
    if let Some(listed) = inferencer.active_state_field_mut() {
        listed.save = value;
    }
}

/// The type the state field being edited must have in its schema, as its tensor implies it.
fn state_type_text(inferencer: &InferencerDraft) -> String {
    let carried = match inferencer.active_state_field() {
        Some(listed) => listed.carried_type(),
        None => None,
    };
    match carried {
        Some(carried) => format!(
            "This tensor carries a field of type {carried}; the state schema must declare the \
             field exactly so."
        ),
        None => "Size every axis to see the field type this tensor carries.".to_string(),
    }
}

fn output_tensor(inferencer: &InferencerDraft) -> String {
    match inferencer.outputs.active() {
        Some(declaration) => declaration.tensor.clone(),
        None => String::new(),
    }
}

fn set_output_tensor(inferencer: &mut InferencerDraft, value: String) {
    if let Some(declaration) = inferencer.outputs.active_mut() {
        declaration.tensor = value;
    }
}

#[component]
fn InputTensors(
    signals: CreateSignals,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    let text = tensor_list_text(TensorList::Inputs);
    let source = move || read_inferencer(signals, InferencerDraft::active_source);
    let section = view! {
        <fieldset class=text.section>
            <legend>{text.heading}</legend>
            <p>{text.explanation}</p>
            <TensorListControls list=TensorList::Inputs signals=signals />
            <Show when=move || source().is_some() fallback=|| ()>
                <TensorTextField class_name="create-inferencer-input-name" label="Model input name"
                    read=input_tensor write=set_input_tensor signals=signals />
                <fieldset class="create-field create-inferencer-input-source">
                    <legend>"Filled by"</legend>
                    <button type="button" data-source="expression"
                        class:active=move || source() == Some(InputSourceKind::Expression)
                        disabled=pending
                        on:click=move |_| edit_inferencer(signals, |inferencer| inferencer.read_active_input_from(InputSourceKind::Expression))>"An expression over the live input"</button>
                    <button type="button" data-source="state"
                        class:active=move || source() == Some(InputSourceKind::State)
                        disabled=pending
                        on:click=move |_| edit_inferencer(signals, |inferencer| inferencer.read_active_input_from(InputSourceKind::State))>"A state field, whole"</button>
                </fieldset>
                <Show when=move || source() == Some(InputSourceKind::Expression) fallback=|| ()>
                    <TensorShapeEditor edited=EditedShape::Input signals=signals />
                    <label class="create-field"><span>"Expression over the live input"</span>
                        <textarea class="create-inferencer-input-expression"
                            prop:value=move || read_inferencer(signals, input_expression)
                            disabled=pending
                            on:input=move |event| {
                                let value = event_target_textarea_value(&event);
                                edit_inferencer(signals, |inferencer| {
                                    if let Some(mapping) = inferencer.inputs.active_mut() { mapping.set_expression(value); }
                                });
                            } />
                    </label>
                    <ChoiceGroup class_name="create-inferencer-input-fields" label="Insert a live input field"
                        control=ChoiceControl::InferencerInputField signals=signals request_tx=request_tx
                        session_generation=session_generation show_detail=true />
                </Show>
                <Show when=move || source() == Some(InputSourceKind::State) fallback=|| ()>
                    <ChoiceGroup class_name="create-inferencer-input-state-field" label="State field the model receives whole"
                        control=ChoiceControl::InferencerInputStateField signals=signals request_tx=request_tx
                        session_generation=session_generation show_detail=true />
                    <p class="create-inferencer-input-state-tensor">{move || read_inferencer(signals, input_state_tensor_text)}</p>
                </Show>
            </Show>
        </fieldset>
    };
    section.into_any()
}

/// The fields the carried state lists, in the order `INITIALIZE` and `SAVE` write them: which one
/// is edited, and moving and removing them.
#[component]
fn StateFieldList(signals: CreateSignals) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    let count = move || {
        read_inferencer(signals, |inferencer| match &inferencer.state {
            Some(state) => state.fields.len(),
            None => 0,
        })
    };
    let active = move || {
        read_inferencer(signals, |inferencer| match &inferencer.state {
            Some(state) => state.active,
            None => 0,
        })
    };
    let name = move |index: usize| {
        read_inferencer(signals, |inferencer| {
            let listed = match &inferencer.state {
                Some(state) => state.fields.get_index(index),
                None => None,
            };
            match listed {
                Some((field, _)) => field.to_string(),
                None => String::new(),
            }
        })
    };
    // A field listed from a schema or domain the draft has since left says it must be chosen
    // again.
    let label = move |index: usize| {
        read_inferencer(signals, |inferencer| {
            let listed = match &inferencer.state {
                Some(state) => state.fields.get_index(index),
                None => None,
            };
            match listed {
                Some((field, listed)) if listed.context == StateFieldContext::Changed => {
                    format!("{field} (choose it again)")
                }
                Some((field, _)) => field.to_string(),
                None => String::new(),
            }
        })
    };
    view! {
        <div class="create-inferencer-state-field-list">
            <For each=move || indices(count()) key=|index| *index
                children=move |index| view! {
                    <button type="button" data-state-field=move || name(index)
                        class:active=move || active() == index
                        disabled=pending
                        on:click=move |_| edit_state(signals, |state| state.select_listed(index))>
                        {move || label(index)}
                    </button>
                } />
        </div>
        <Show when=move || { count() > 0 } fallback=|| ()>
            <div class="create-inferencer-tensor-actions">
                <button type="button" class="create-inferencer-state-field-up"
                    disabled=move || { pending() || active() == 0 }
                    on:click=move |_| edit_state(signals, |state| state.move_active(true))>"Move up"</button>
                <button type="button" class="create-inferencer-state-field-down"
                    disabled=move || { pending() || active() + 1 >= count() }
                    on:click=move |_| edit_state(signals, |state| state.move_active(false))>"Move down"</button>
                <button type="button" class="create-inferencer-remove-state-field" disabled=pending
                    on:click=move |_| edit_state(signals, StateDraft::remove_active)>"Remove field"</button>
            </div>
        </Show>
    }
    .into_any()
}

/// The `INITIALIZE` value, `SAVE` output and tensor of the state field being edited.
#[component]
fn StateFieldEditor(signals: CreateSignals) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    let listed = move || {
        read_inferencer(signals, |inferencer| {
            inferencer.active_state_field().is_some()
        })
    };
    let initial = move || {
        read_inferencer(signals, |inferencer| {
            match inferencer.active_state_field() {
                Some(listed) => listed.initial.clone(),
                None => StateInitialDraft::Unselected,
            }
        })
    };
    let choose = move |chosen: StateInitialDraft| {
        edit_inferencer(signals, |inferencer| {
            if let Some(listed) = inferencer.active_state_field_mut() {
                listed.initial = chosen;
            }
        });
    };
    view! {
        <Show when=listed fallback=|| ()>
            <fieldset class="create-field create-inferencer-state-initialize">
                <legend>"INITIALIZE"</legend>
                <button type="button" data-initialize="zeros"
                    class:active=move || initial() == StateInitialDraft::Zeros
                    disabled=pending
                    on:click=move |_| choose(StateInitialDraft::Zeros)>"ZEROS"</button>
                <button type="button" data-initialize="constant"
                    class:active=move || matches!(initial(), StateInitialDraft::Constant(_))
                    disabled=pending
                    on:click=move |_| edit_inferencer(signals, |inferencer| {
                        // A constant already being written keeps its text.
                        if let Some(listed) = inferencer.active_state_field_mut()
                            && !matches!(listed.initial, StateInitialDraft::Constant(_)) {
                            listed.initial = StateInitialDraft::Constant(String::new());
                        }
                    })>"Constant"</button>
            </fieldset>
            <Show when=move || matches!(initial(), StateInitialDraft::Constant(_)) fallback=|| ()>
                <label class="create-field"><span>"Constant of exactly the field's type, such as [CAST::<F32>(0), CAST::<F32>(1)]"</span>
                    <textarea class="create-inferencer-state-constant"
                        prop:value=move || match initial() {
                            StateInitialDraft::Constant(text) => text,
                            StateInitialDraft::Unselected | StateInitialDraft::Zeros => String::new(),
                        }
                        disabled=pending
                        on:input=move |event| choose(StateInitialDraft::Constant(event_target_textarea_value(&event))) />
                </label>
            </Show>
            <TensorTextField class_name="create-inferencer-state-save" label="SAVE: the model output port that holds the field's next value"
                read=state_save write=set_state_save signals=signals />
            <TensorShapeEditor edited=EditedShape::StateField signals=signals />
            <p class="create-inferencer-state-type">{move || read_inferencer(signals, state_type_text)}</p>
        </Show>
    }
    .into_any()
}

/// The state a stateful model carries: the internal schema `STATE SCHEMA` names and the fields of
/// it the state lists.
#[component]
fn CarriedState(
    signals: CreateSignals,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    let carried = move || read_inferencer(signals, |inferencer| inferencer.state.is_some());
    let section = view! {
        <fieldset class="create-inferencer-state">
            <legend>"STATE SCHEMA"</legend>
            <p>"A stateful model carries the fields of an internal schema from one row of a branch to the next. INITIALIZE gives a fresh branch each field's first value, an INPUTS tensor reads a field whole as state.<field>, and SAVE names the model output that holds its next value. A field is carried as the dense tensor its type implies, F32 with no axis and ARRAY<F32, 2> with one axis of 2, which its INPUTS binding and its SAVE output both declare. State tensors have fixed axes, and a stateful inferencer declares no BATCH axis in any tensor."</p>
            <Show when=move || !carried() fallback=|| ()>
                <button type="button" class="create-inferencer-add-state" disabled=pending
                    on:click=move |_| edit_inferencer(signals, InferencerDraft::carry_state)>"Carry state"</button>
            </Show>
            <Show when=carried fallback=|| ()>
                <button type="button" class="create-inferencer-remove-state" disabled=pending
                    on:click=move |_| edit_inferencer(signals, InferencerDraft::remove_state)>"Carry no state"</button>
                <ChoiceGroup class_name="create-inferencer-state-schema" label="State schema"
                    control=ChoiceControl::InferencerStateSchema signals=signals request_tx=request_tx
                    session_generation=session_generation show_detail=true />
                <ChoiceGroup class_name="create-inferencer-state-fields" label="List a field of the state schema"
                    control=ChoiceControl::InferencerStateField signals=signals request_tx=request_tx
                    session_generation=session_generation show_detail=true />
                <StateFieldList signals=signals />
                <StateFieldEditor signals=signals />
            </Show>
        </fieldset>
    };
    section.into_any()
}

#[component]
fn OutputTensors(signals: CreateSignals) -> impl IntoView {
    let text = tensor_list_text(TensorList::Outputs);
    let section = view! {
        <fieldset class=text.section>
            <legend>{text.heading}</legend>
            <p>{text.explanation}</p>
            <TensorListControls list=TensorList::Outputs signals=signals />
            <Show when=move || { read_inferencer(signals, |inferencer| inferencer.tensor_count(TensorList::Outputs)) > 0 } fallback=|| ()>
                <TensorTextField class_name="create-inferencer-output-name" label="Model output name"
                    read=output_tensor write=set_output_tensor signals=signals />
                <TensorShapeEditor edited=EditedShape::Output signals=signals />
            </Show>
        </fieldset>
    };
    section.into_any()
}

/// The execution mode the tensor shapes imply, as the inferencer Model's rule derives it.
fn execution_mode_text(inferencer: &InferencerDraft) -> String {
    match inferencer.execution_mode() {
        None => "Execution mode: size every axis of every tensor to see it".to_string(),
        Some(Ok(InferencerExecutionMode::PerMessage)) => "Execution mode: per message, invoking \
                                                          the model once for each admitted message"
            .to_string(),
        Some(Ok(InferencerExecutionMode::Batched)) => {
            "Execution mode: batched, each tensor's BATCH axis carrying the messages of one batch"
                .to_string()
        }
        Some(Err(refusal)) => format!("Execution mode refused: {refusal:#}"),
    }
}

/// The `WORKING MEMORY` choice every inferencer states right after its `FILE`, with what the chosen
/// policy keeps between runs. Nothing is chosen until the author chooses: the language gives the
/// clause no default.
#[component]
pub(super) fn ProcessorWorkingMemoryEditor(signals: CreateSignals) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    let chosen = move || read_inferencer(signals, |inferencer| inferencer.working_memory);
    let section = view! {
        <section class="create-inferencer-memory">
            <h3>"Working memory"</h3>
            <fieldset class="create-field create-inferencer-working-memory">
                <legend>"WORKING MEMORY"</legend>
                <button type="button" data-memory="released"
                    class:active=move || chosen() == Some(InferencerWorkingMemory::Released)
                    disabled=pending
                    on:click=move |_| edit_inferencer(signals, |inferencer| inferencer.working_memory = Some(InferencerWorkingMemory::Released))>"RELEASED"</button>
                <button type="button" data-memory="retained"
                    class:active=move || chosen() == Some(InferencerWorkingMemory::Retained)
                    disabled=pending
                    on:click=move |_| edit_inferencer(signals, |inferencer| inferencer.working_memory = Some(InferencerWorkingMemory::Retained))>"RETAINED"</button>
            </fieldset>
            <p class="create-inferencer-working-memory-consequence">{move || working_memory_consequence(chosen())}</p>
        </section>
    };
    // Erased at the section boundary, as the tensor section is below.
    section.into_any()
}

#[component]
pub(super) fn ProcessorTensorEditor(
    signals: CreateSignals,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let section = view! {
        <section class="create-inferencer-tensors">
            <h3>"Model tensors and carried state"</h3>
            <p class="create-inferencer-execution-mode" role="status">{move || read_inferencer(signals, execution_mode_text)}</p>
            <InputTensors signals=signals request_tx=request_tx session_generation=session_generation />
            <CarriedState signals=signals request_tx=request_tx session_generation=session_generation />
            <OutputTensors signals=signals />
        </section>
    };
    // Erased at the section boundary: the processor editor composing this section then holds and
    // names a boxed view, so neither its rendering frames nor the debug names of every form that
    // embeds it repeat this section's complete nested view.
    section.into_any()
}
