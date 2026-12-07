//! Ordered error arms shared by ingestors, processors, their routes and emitters.
//!
//! Layer: edges.
//!
//! - **Owns.** Browser controls for the list being edited, the order of its arms, the class, `WHERE`, actions and
//!   `RETHROW` of the arm being edited, and the relay and assignments of its `SEND TO`.
//! - **Depends on.** Error arm drafts, typed choices and Leptos signals.
//! - **Must not know.** Error execution, relay delivery or registry state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use leptos::prelude::*;
use nervix_models::{ErrorArmPosition, ErrorClassSelector};

use super::{
    ChoiceControl, CreateSignals, RequestSender,
    choice_group::ChoiceGroup,
    emitter_rows::move_item,
    error_arms_draft::{
        ErrorActionDraft, ErrorArmDraft, ErrorArmsDraft, ErrorArmsList, ErrorRecordDraft,
    },
    event_target_checked, event_target_textarea_value, event_target_value,
    ingestor_route_draft::AssignmentDraft,
    processor_draft::ProcessorFamily,
    processor_editor::indices,
};

/// The form whose error arms are edited. An ingestor and a processor write theirs on the node
/// itself or on the route being edited, as the form chooses, and an emitter writes one list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ErrorArmsOwner {
    Ingestor,
    Processor(ProcessorFamily),
    Emitter,
}

impl ErrorArmsOwner {
    /// Reads the arms the form edits, which are none when it has no route to write them on.
    fn read<T>(self, signals: CreateSignals, read: impl FnOnce(&ErrorArmsDraft) -> T) -> T {
        match self {
            Self::Ingestor => signals
                .ingestor
                .with(|draft| match draft.edited_error_arms() {
                    Some(arms) => read(arms),
                    None => read(&ErrorArmsDraft::default()),
                }),
            Self::Processor(family) => {
                signals
                    .processor(family)
                    .with(|draft| match draft.edited_error_arms() {
                        Some(arms) => read(arms),
                        None => read(&ErrorArmsDraft::default()),
                    })
            }
            Self::Emitter => signals.emitter.with(|draft| read(&draft.error_arms)),
        }
    }

    fn edit(self, signals: CreateSignals, edit: impl FnOnce(&mut ErrorArmsDraft)) {
        match self {
            Self::Ingestor => signals.ingestor.update(|draft| {
                if let Some(arms) = draft.edited_error_arms_mut() {
                    edit(arms);
                }
            }),
            Self::Processor(family) => signals.processor(family).update(|draft| {
                if let Some(arms) = draft.edited_error_arms_mut() {
                    edit(arms);
                }
            }),
            Self::Emitter => signals.emitter.update(|draft| edit(&mut draft.error_arms)),
        }
        signals.edit();
    }

    /// The list of a node with routes the form edits, or none for an emitter's one list or a
    /// generator, which writes arms on its routes only.
    fn list(self, signals: CreateSignals) -> Option<ErrorArmsList> {
        match self {
            Self::Ingestor => Some(signals.ingestor.with(|draft| draft.arms_list)),
            Self::Processor(family) if family.has_node_error_arms() => {
                Some(signals.processor(family).with(|draft| draft.arms_list))
            }
            Self::Processor(_) | Self::Emitter => None,
        }
    }

    /// Chooses which list of a node with routes the form edits.
    fn choose_list(self, signals: CreateSignals, list: ErrorArmsList) {
        match self {
            Self::Ingestor => signals.ingestor.update(|draft| draft.arms_list = list),
            Self::Processor(family) => {
                signals
                    .processor(family)
                    .update(|draft| draft.arms_list = list);
            }
            Self::Emitter => {}
        }
        signals.edit();
    }

    /// Edits the arm being edited, if there is one.
    fn edit_arm(self, signals: CreateSignals, edit: impl FnOnce(&mut ErrorArmDraft)) {
        self.edit(signals, |arms| {
            if let Some(arm) = arms.active_arm_mut() {
                edit(arm);
            }
        });
    }

    /// Reads what the arm being edited holds, or the default of a form without one.
    fn read_arm<T: Default>(
        self,
        signals: CreateSignals,
        read: impl FnOnce(&ErrorArmDraft) -> T,
    ) -> T {
        self.read(signals, |arms| match arms.active_arm() {
            Some(arm) => read(arm),
            None => T::default(),
        })
    }

    fn assignments(self, signals: CreateSignals) -> Vec<AssignmentDraft> {
        self.read(signals, |arms| match arms.active_record() {
            Some(record) => record.assignments.clone(),
            None => Vec::new(),
        })
    }

    fn edit_assignments(
        self,
        signals: CreateSignals,
        edit: impl FnOnce(&mut Vec<AssignmentDraft>),
    ) {
        self.edit(signals, |arms| {
            if let Some(record) = arms.active_record_mut() {
                edit(&mut record.assignments);
            }
        });
    }

    fn relay_control(self) -> ChoiceControl {
        match self {
            Self::Ingestor => ChoiceControl::IngestErrorRelay,
            Self::Processor(_) => ChoiceControl::ProcessorErrorRelay,
            Self::Emitter => ChoiceControl::EmitterErrorRelay,
        }
    }

    fn field_control(self) -> ChoiceControl {
        match self {
            Self::Ingestor => ChoiceControl::IngestErrorField,
            Self::Processor(_) => ChoiceControl::ProcessorErrorField,
            Self::Emitter => ChoiceControl::EmitterErrorField,
        }
    }
}

/// The class whose keyword a form control holds.
fn selector(keyword: &str) -> Option<ErrorClassSelector> {
    ErrorClassSelector::ALL
        .into_iter()
        .find(|selector| selector.keyword() == keyword)
}

/// The arms an error is offered to, in order, and the arm being edited.
#[component]
pub(super) fn ErrorArmsEditor(
    owner: ErrorArmsOwner,
    signals: CreateSignals,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    let section = view! {
        <section class="create-error-arms">
            <h3>"Error arms"</h3>
            <Show when=move || owner.list(signals).is_some() fallback=|| ()>
                <div class="create-error-arms-list" role="group">
                    <button type="button" data-arms-list="node"
                        class:active=move || owner.list(signals) == Some(ErrorArmsList::Node)
                        disabled=pending
                        on:click=move |_| owner.choose_list(signals, ErrorArmsList::Node)>"Before the routes"</button>
                    <button type="button" data-arms-list="route"
                        class:active=move || owner.list(signals) == Some(ErrorArmsList::Route)
                        disabled=pending
                        on:click=move |_| owner.choose_list(signals, ErrorArmsList::Route)>"This route"</button>
                </div>
                <p class="create-error-arms-scope">{move || match owner.list(signals) {
                    Some(ErrorArmsList::Node) => "These arms handle what fails before the routes. They never receive an error of a route.",
                    Some(ErrorArmsList::Route) | None => "These arms handle what fails inside this route. They never receive an error from before the routes.",
                }}</p>
            </Show>
            <p class="create-error-arms-note">"The first arm whose class and WHERE fit a failed row handles it. A row no arm handles is reported and refused."</p>
            <div class="create-error-arm-list">
                <For each=move || indices(owner.read(signals, |arms| arms.arms.len())) key=|index| *index
                    children=move |index| view! {
                        <button type="button" data-arm=index.to_string()
                            class:active=move || owner.read(signals, |arms| arms.active_arm == index)
                            disabled=pending
                            on:click=move |_| owner.edit(signals, |arms| arms.active_arm = index)>
                            {format!("Arm {}", ErrorArmPosition::of_index(index))}
                        </button>
                    } />
                <button type="button" class="create-error-arm-add" disabled=pending
                    on:click=move |_| owner.edit(signals, ErrorArmsDraft::add_arm)>"Add arm"</button>
            </div>
            <Show when=move || owner.read(signals, |arms| arms.active_arm().is_some()) fallback=|| ()>
                <ErrorArmEditor owner=owner signals=signals request_tx=request_tx session_generation=session_generation />
            </Show>
        </section>
    };
    // Erased at the section boundary, so the forms that embed it name a boxed view.
    section.into_any()
}

/// The arm being edited: its place, class, condition, actions and whether it rethrows.
#[component]
fn ErrorArmEditor(
    owner: ErrorArmsOwner,
    signals: CreateSignals,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    let first = move || owner.read(signals, |arms| arms.active_arm == 0);
    let last = move || {
        owner.read(signals, |arms| {
            arms.active_arm
                .checked_add(1)
                .is_none_or(|next| next >= arms.arms.len())
        })
    };
    view! {
        <div class="create-error-arm">
            <div class="create-row-actions">
                <button type="button" class="create-error-arm-up" disabled=move || pending() || first()
                    on:click=move |_| owner.edit(signals, |arms| arms.move_arm(true))>"Move arm up"</button>
                <button type="button" class="create-error-arm-down" disabled=move || pending() || last()
                    on:click=move |_| owner.edit(signals, |arms| arms.move_arm(false))>"Move arm down"</button>
                <button type="button" class="create-error-arm-remove" disabled=pending
                    on:click=move |_| owner.edit(signals, ErrorArmsDraft::remove_arm)>"Remove arm"</button>
            </div>
            <label class="create-field"><span>"Error class"</span>
                <select class="create-error-arm-class"
                    prop:value=move || owner.read_arm(signals, |arm| match arm.class {
                        Some(class) => class.keyword(),
                        None => "",
                    })
                    disabled=pending
                    on:change=move |event| {
                        let keyword = event_target_value(&event);
                        owner.edit_arm(signals, |arm| arm.class = selector(&keyword));
                    }>
                    <option value="">"Select a class"</option>
                    <For each=move || ErrorClassSelector::ALL key=|selector| selector.keyword()
                        children=move |selector| view! { <option value=selector.keyword()>{selector.keyword()}</option> } />
                </select>
            </label>
            <label class="create-field"><span>"Arm WHERE expression (optional)"</span>
                <textarea class="create-error-arm-where"
                    prop:value=move || owner.read_arm(signals, |arm| arm.where_clause.clone())
                    disabled=pending
                    on:input=move |event| {
                        let value = event_target_textarea_value(&event);
                        owner.edit_arm(signals, |arm| arm.where_clause = value);
                    } />
            </label>
            <ErrorArmActionsEditor owner=owner signals=signals request_tx=request_tx session_generation=session_generation />
            <label class="create-check">
                <input type="checkbox" class="create-error-arm-rethrow"
                    prop:checked=move || owner.read_arm(signals, |arm| arm.rethrow)
                    disabled=pending
                    on:change=move |event| {
                        let rethrow = event_target_checked(&event);
                        owner.edit_arm(signals, |arm| arm.rethrow = rethrow);
                    } />
                "RETHROW"
            </label>
        </div>
    }
    .into_any()
}

/// The actions of the arm being edited, in order, and the record of the `SEND TO` being edited.
#[component]
fn ErrorArmActionsEditor(
    owner: ErrorArmsOwner,
    signals: CreateSignals,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    let add = move |action: ErrorActionDraft| {
        owner.edit_arm(signals, |arm| arm.add_action(action));
    };
    let first = move || owner.read_arm(signals, |arm| arm.active_action == 0);
    let last = move || {
        owner.read_arm(signals, |arm| {
            arm.active_action
                .checked_add(1)
                .is_none_or(|next| next >= arm.actions.len())
        })
    };
    view! {
        <div class="create-error-action-list">
            <For each=move || indices(owner.read_arm(signals, |arm| arm.actions.len())) key=|index| *index
                children=move |index| view! {
                    <button type="button" data-action=index.to_string()
                        class:active=move || owner.read_arm(signals, |arm| arm.active_action == index)
                        disabled=pending
                        on:click=move |_| owner.edit_arm(signals, |arm| arm.active_action = index)>
                        {move || owner.read_arm(signals, |arm| match arm.actions.get(index) {
                            Some(action) => action.label(),
                            None => String::new(),
                        })}
                    </button>
                } />
            <button type="button" class="create-error-action-add-send" disabled=pending
                on:click=move |_| add(ErrorActionDraft::SendTo(ErrorRecordDraft::default()))>"Add SEND TO"</button>
            <button type="button" class="create-error-action-add-log" disabled=pending
                on:click=move |_| add(ErrorActionDraft::Log)>"Add LOG"</button>
            <button type="button" class="create-error-action-add-drop" disabled=pending
                on:click=move |_| add(ErrorActionDraft::Drop)>"Add DROP"</button>
        </div>
        <Show when=move || owner.read_arm(signals, |arm| arm.active_action().is_some()) fallback=|| ()>
            <div class="create-row-actions">
                <button type="button" class="create-error-action-up" disabled=move || pending() || first()
                    on:click=move |_| owner.edit_arm(signals, |arm| arm.move_action(true))>"Move action up"</button>
                <button type="button" class="create-error-action-down" disabled=move || pending() || last()
                    on:click=move |_| owner.edit_arm(signals, |arm| arm.move_action(false))>"Move action down"</button>
                <button type="button" class="create-error-action-remove" disabled=pending
                    on:click=move |_| owner.edit_arm(signals, ErrorArmDraft::remove_action)>"Remove action"</button>
            </div>
        </Show>
        <Show when=move || owner.read(signals, |arms| arms.active_record().is_some()) fallback=|| ()>
            <div class="create-error-record">
                <ChoiceGroup class_name="create-error-relay" label="Error relay"
                    control=owner.relay_control() signals=signals request_tx=request_tx
                    session_generation=session_generation show_detail=true />
                <ChoiceGroup class_name="create-error-fields" label="Add error assignment"
                    control=owner.field_control() signals=signals request_tx=request_tx
                    session_generation=session_generation show_detail=true />
                <ErrorAssignmentRows owner=owner signals=signals />
            </div>
        </Show>
    }
    .into_any()
}

/// The ordered `SET` rows of the `SEND TO` being edited.
#[component]
fn ErrorAssignmentRows(owner: ErrorArmsOwner, signals: CreateSignals) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <For each=move || indices(owner.assignments(signals).len()) key=|index| *index
            children=move |index| view! {
                <div class="create-error-assignment-row" data-row=index.to_string()>
                    <span class="create-error-assignment-field">{move || {
                        match owner.assignments(signals).get(index).and_then(|row| row.field.as_ref()) {
                            Some(field) => field.name().to_string(),
                            None => "Choose field".to_string(),
                        }
                    }}</span>
                    <input type="text" class="create-error-assignment-expression" autocomplete="off" aria-label="Assignment expression"
                        prop:value=move || match owner.assignments(signals).get(index) {
                            Some(row) => row.expression.clone(),
                            None => String::new(),
                        }
                        disabled=pending
                        on:input=move |event| {
                            let value = event_target_value(&event);
                            owner.edit_assignments(signals, |rows| {
                                if let Some(row) = rows.get_mut(index) { row.expression = value; }
                            });
                        } />
                    <button type="button" class="create-error-assignment-up"
                        disabled=move || pending() || index == 0
                        on:click=move |_| owner.edit_assignments(signals, |rows| move_item(rows, index, true))>"Move up"</button>
                    <button type="button" class="create-error-assignment-down"
                        disabled=move || pending() || index.checked_add(1).is_none_or(|next| next >= owner.assignments(signals).len())
                        on:click=move |_| owner.edit_assignments(signals, |rows| move_item(rows, index, false))>"Move down"</button>
                    <button type="button" class="create-error-assignment-remove" disabled=pending
                        on:click=move |_| owner.edit_assignments(signals, |rows| {
                            if index < rows.len() { rows.remove(index); }
                        })>"Remove assignment"</button>
                </div>
            } />
    }
    .into_any()
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::{DomainName, FieldName, ModelKind};

    use super::*;
    use crate::create_dialog::CreateKind;

    fn field(name: &str) -> FieldName {
        FieldName::parse(name).assured("test field name is valid")
    }

    #[test]
    fn every_class_is_chosen_by_its_keyword() {
        for class in ErrorClassSelector::ALL {
            assert_eq!(selector(class.keyword()), Some(class));
        }
        assert_eq!(selector(""), None);
    }

    /// Every form edits the arms of its own draft: the ingestor and the processor on the route
    /// being edited, and the emitter on its one list.
    #[test]
    fn every_form_edits_its_own_arms() {
        Owner::new().with(|| {
            for (kind, owner, relay, fields) in [
                (
                    ModelKind::Ingestor,
                    ErrorArmsOwner::Ingestor,
                    ChoiceControl::IngestErrorRelay,
                    ChoiceControl::IngestErrorField,
                ),
                (
                    ModelKind::Reingestor,
                    ErrorArmsOwner::Processor(ProcessorFamily::Reingestor),
                    ChoiceControl::ProcessorErrorRelay,
                    ChoiceControl::ProcessorErrorField,
                ),
                (
                    ModelKind::Emitter,
                    ErrorArmsOwner::Emitter,
                    ChoiceControl::EmitterErrorRelay,
                    ChoiceControl::EmitterErrorField,
                ),
            ] {
                let signals = CreateSignals::new();
                signals.open(
                    CreateKind::Model(kind),
                    Some(DomainName::parse("orders").assured("test domain is valid")),
                    "global-create-button",
                );
                assert_eq!(owner.relay_control(), relay);
                assert_eq!(owner.field_control(), fields);
                assert!(owner.read(signals, |arms| arms.arms.is_empty()));
                assert!(!owner.read_arm(signals, |arm| arm.rethrow));

                owner.edit(signals, ErrorArmsDraft::add_arm);
                owner.edit_arm(signals, |arm| {
                    arm.class = Some(ErrorClassSelector::Any);
                    arm.add_action(ErrorActionDraft::SendTo(ErrorRecordDraft::default()));
                });
                owner.edit(signals, |arms| arms.add_assignment(field("reason")));
                owner.edit_assignments(signals, |rows| {
                    rows[0].expression = "error.message".into();
                });
                let rows = owner.assignments(signals);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].expression, "error.message");
                assert_eq!(
                    owner.read_arm(signals, |arm| match arm.active_action() {
                        Some(action) => action.label(),
                        None => String::new(),
                    }),
                    "SEND TO"
                );
            }
        });
    }
}
