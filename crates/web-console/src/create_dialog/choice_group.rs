//! Shared typed choices in the visual create dialog.
//!
//! Layer: edges.
//!
//! - **Owns.** Typed choice rendering, selection display, and applying selections to drafts.
//! - **Depends on.** Create dialog signals and the client choice contract.
//! - **Must not know.** Server choice resolution, browser transport, or registry internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use leptos::prelude::*;
use nervix_client_wire::ChoiceValue;
use nervix_models::ModelKind;

use super::{
    ChoiceControl, ChoiceControlSignals, ChoiceLoad, CodecFormatDraft, CreateSignals,
    RequestSender, event_target_value, ingestor_route_draft::AssignmentDraft,
    placement_draft::CorridorSide, processor_draft::StatePolicyDraft, request_choices,
};

/// One typed choice control: its search, its choices, and the buttons that page and refresh them.
///
/// The whole group is disabled while the form's attempt is pending, as the form's fields are. A
/// selection edits the draft and a search asks again by advancing the draft revision, so either
/// would drop the attempt before its own outcome arrives.
#[component]
pub(super) fn ChoiceGroup(
    class_name: &'static str,
    label: &'static str,
    control: ChoiceControl,
    signals: CreateSignals,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
    /// Shows each choice's detail beside its label, as a typed field shows its type.
    #[prop(optional)]
    show_detail: bool,
) -> impl IntoView {
    let ChoiceControlSignals { search, load } = signals.choice_signals(control);
    view! {
        <fieldset
            class=format!("create-choice-group {class_name}")
            disabled=move || signals.progress.get().is_pending()
        >
            <legend>{label}</legend>
            <label class="create-choice-search-label">
                <span class="sr-only">{format!("Search {label}")}</span>
                <input
                    class="create-choice-search"
                    type="search"
                    placeholder=format!("Search {}", label.to_ascii_lowercase())
                    prop:value=move || search.get()
                    on:input=move |event| {
                        search.set(event_target_value(&event));
                        signals.edit();
                    }
                />
            </label>
            <Show when=move || matches!(load.get(), ChoiceLoad::Loading | ChoiceLoad::Waiting) fallback=|| ()>
                <p class="create-choice-state">{move || if load.get() == ChoiceLoad::Waiting { "Waiting for connection" } else { "Loading choices" }}</p>
            </Show>
            <Show when=move || load.get() == ChoiceLoad::Empty fallback=|| ()>
                <p class="create-choice-state">"No choices"</p>
            </Show>
            <Show when=move || matches!(load.get(), ChoiceLoad::MissingPrerequisite(_)) fallback=|| ()>
                <p class="create-choice-state create-choice-missing">{move || match load.get() {
                    ChoiceLoad::MissingPrerequisite(reason) => reason,
                    _ => "",
                }}</p>
            </Show>
            <Show when=move || load.get() == ChoiceLoad::StaleContext fallback=|| ()>
                <div class="create-choice-recovery">
                    <p class="create-choice-state create-choice-stale">"The form context changed. Refresh choices."</p>
                    <button class="create-choice-retry" type="button" on:click=move |_| request_choices(signals, control, request_tx, session_generation.get_untracked(), false)>"Retry"</button>
                </div>
            </Show>
            <Show when=move || matches!(load.get(), ChoiceLoad::Failed(_)) fallback=|| ()>
                <p class="create-choice-state choice-failed" role="alert">{move || match load.get() {
                    ChoiceLoad::Failed(reason) => reason,
                    _ => String::new(),
                }}</p>
            </Show>
            <div class="create-choice-buttons">
                <For
                    each=move || match load.get() {
                        ChoiceLoad::Ready { choices, .. } => choices,
                        ChoiceLoad::Waiting
                        | ChoiceLoad::Loading
                        | ChoiceLoad::Empty
                        | ChoiceLoad::MissingPrerequisite(_)
                        | ChoiceLoad::StaleContext
                        | ChoiceLoad::Failed(_) => Vec::new(),
                    }
                    key=|choice| choice.presentation.label.clone()
                    children=move |choice| {
                        let label = choice.presentation.label.clone();
                        let detail = choice.presentation.detail.clone().unwrap_or_default();
                        let shown_detail = if show_detail { Some(detail.clone()) } else { None };
                        let selected_value = choice.value.clone();
                        let selected_for_class = selected_value.clone();
                        view! {
                            <button
                                type="button"
                                data-value=label.clone()
                                class:active=move || selected_choice(signals, control, &selected_for_class)
                                title=detail
                                on:click=move |_| {
                                    select_choice(signals, control, selected_value.clone());
                                    signals.edit();
                                }
                            >
                                <span>{label.clone()}</span>
                                {shown_detail.map(|detail| view! { <em>{detail}</em> })}
                            </button>
                        }
                    }
                />
            </div>
            <Show when=move || matches!(load.get(), ChoiceLoad::Ready { page_cursor: Some(_), .. }) fallback=|| ()>
                <button class="create-choice-more" type="button" on:click=move |_| request_choices(
                    signals,
                    control,
                    request_tx,
                    session_generation.get_untracked(),
                    true,
                )>"Load more"</button>
            </Show>
        </fieldset>
    }
    .into_any()
}

/// Whether `value` is the selection `control` currently holds. A value of another kind than the
/// control asks for selects nothing.
pub(super) fn selected_choice(
    signals: CreateSignals,
    control: ChoiceControl,
    value: &ChoiceValue,
) -> bool {
    if control.form() == super::CreateKind::Model(ModelKind::Emitter) {
        return signals.emitter_selected(control, value);
    }
    match (control, value) {
        (ChoiceControl::DomainPace, ChoiceValue::DomainPace(value)) => {
            signals.domain.get().pace == *value
        }
        (ChoiceControl::PlacementPolicy, ChoiceValue::PlacementPolicy(value)) => {
            signals.placement.get().policy == *value
        }
        (ChoiceControl::PlacementFromMember, ChoiceValue::Model(node)) => signals
            .placement
            .get()
            .selects_member(CorridorSide::From, node),
        (ChoiceControl::PlacementToMember, ChoiceValue::Model(node)) => signals
            .placement
            .get()
            .selects_member(CorridorSide::To, node),
        (ChoiceControl::PlacementForMember, ChoiceValue::Model(node)) => signals
            .placement
            .get()
            .selects_member(CorridorSide::For, node),
        (ChoiceControl::BranchSchema, ChoiceValue::Model(node)) => {
            signals.structured.get().parametrizer.selects_schema(node)
        }
        (ChoiceControl::RelaySchema, ChoiceValue::Model(node)) => {
            signals.relay.get().selects_schema(node)
        }
        (ChoiceControl::RelayParametrizer, ChoiceValue::Model(node)) => {
            signals.relay.get().selects_branch(node)
        }
        (ChoiceControl::SubscriptionRelay, ChoiceValue::Model(node)) => {
            signals.subscription.get().selects_relay(node)
        }
        (ChoiceControl::CodecSchema, ChoiceValue::Model(node)) => signals
            .codec
            .get()
            .schema
            .as_ref()
            .is_some_and(|selected| selected.selects(ModelKind::Schema, node)),
        (ChoiceControl::CodecWireSchema, ChoiceValue::Model(node)) => {
            match signals.codec.get().format {
                Some(CodecFormatDraft::Wire {
                    kind,
                    schema: Some(schema),
                }) => kind
                    .wire_schema_kind()
                    .is_some_and(|kind| schema.selects(kind, node)),
                _ => false,
            }
        }
        (ChoiceControl::CodecResource, ChoiceValue::Resource(resource)) => signals
            .codec
            .get()
            .binding()
            .and_then(|binding| binding.resource.as_ref())
            .is_some_and(|selected| selected.is_current() && selected.name() == resource),
        (ChoiceControl::CodecVersion, ChoiceValue::ResourceVersion(version)) => signals
            .codec
            .get()
            .binding()
            .and_then(|binding| binding.version.as_ref())
            .is_some_and(|selected| selected.is_current() && selected.name() == version),
        (ChoiceControl::SignalingResource, ChoiceValue::Resource(resource)) => signals
            .signaling
            .get()
            .binding()
            .and_then(|binding| binding.resource.as_ref())
            .is_some_and(|selected| selected.is_current() && selected.name() == resource),
        (ChoiceControl::SignalingVersion, ChoiceValue::ResourceVersion(version)) => signals
            .signaling
            .get()
            .binding()
            .and_then(|binding| binding.version.as_ref())
            .is_some_and(|selected| selected.is_current() && selected.name() == version),
        (ChoiceControl::ClientResource, ChoiceValue::Resource(resource)) => signals
            .client
            .get()
            .mount
            .resource
            .as_ref()
            .is_some_and(|selected| selected.is_current() && selected.name() == resource),
        (ChoiceControl::ClientVersion, ChoiceValue::ResourceVersion(version)) => signals
            .client
            .get()
            .mount
            .version
            .as_ref()
            .is_some_and(|selected| selected.is_current() && selected.name() == version),
        (ChoiceControl::ClientSignaling, ChoiceValue::Model(node)) => {
            signals.client.get().selects_signaling(node)
        }
        (ChoiceControl::VhostResource, ChoiceValue::Resource(resource)) => signals
            .vhost
            .get()
            .tls
            .resource
            .as_ref()
            .is_some_and(|selected| selected.is_current() && selected.name() == resource),
        (ChoiceControl::VhostVersion, ChoiceValue::ResourceVersion(version)) => signals
            .vhost
            .get()
            .tls
            .version
            .as_ref()
            .is_some_and(|selected| selected.is_current() && selected.name() == version),
        (ChoiceControl::EndpointVhost, ChoiceValue::Model(node)) => {
            signals.endpoint.get().selects_vhost(node)
        }
        (ChoiceControl::EndpointSignaling, ChoiceValue::Model(node)) => {
            signals.endpoint.get().selects_signaling(node)
        }
        (ChoiceControl::HashResource, ChoiceValue::Resource(resource)) => signals
            .hash_map
            .get()
            .pin
            .resource
            .as_ref()
            .is_some_and(|selected| selected.is_current() && selected.name() == resource),
        (ChoiceControl::HashVersion, ChoiceValue::ResourceVersion(version)) => signals
            .hash_map
            .get()
            .pin
            .version
            .as_ref()
            .is_some_and(|selected| selected.is_current() && selected.name() == version),
        (ChoiceControl::HashCodec, ChoiceValue::Model(node)) => {
            signals.hash_map.get().selects_codec(node)
        }
        (ChoiceControl::HashKey, ChoiceValue::Field(field)) => signals
            .hash_map
            .get()
            .key_field
            .as_ref()
            .is_some_and(|selected| selected.is_current() && selected.name() == field),
        (ChoiceControl::IngestSourceRef, ChoiceValue::Model(node)) => {
            signals.ingestor.get().source.selects_reference(node)
        }
        (ChoiceControl::IngestCodec, ChoiceValue::Model(node)) => signals
            .ingestor
            .get()
            .codec
            .as_ref()
            .is_some_and(|selected| selected.selects(ModelKind::Codec, node)),
        (ChoiceControl::IngestRouteParametrizer, ChoiceValue::Model(node)) => {
            signals.ingestor.get().active_route().is_some_and(|route| {
                node.kind == ModelKind::Parametrizer
                    && route
                        .parametrization
                        .current_parametrizer()
                        .is_some_and(|branch| branch.as_str() == node.identifier.as_str())
            })
        }
        (ChoiceControl::IngestRouteRelay, ChoiceValue::Model(node)) => {
            signals.ingestor.get().active_route().is_some_and(|route| {
                route
                    .relay
                    .as_ref()
                    .is_some_and(|selected| selected.selects(ModelKind::Relay, node))
            })
        }
        (ChoiceControl::IngestErrorRelay, ChoiceValue::Model(node)) => signals
            .ingestor
            .get()
            .edited_error_arms()
            .is_some_and(|arms| {
                arms.current_relay().is_some_and(|relay| {
                    node.kind == ModelKind::Relay && relay.as_str() == node.identifier.as_str()
                })
            }),
        (ChoiceControl::ProcessorKeySchema, ChoiceValue::Model(node)) => {
            signals.active_processor().is_some_and(|signal| {
                signal.get().keyed().is_some_and(|keyed| {
                    keyed
                        .schema
                        .as_ref()
                        .is_some_and(|schema| schema.selects(ModelKind::Schema, node))
                })
            })
        }
        (ChoiceControl::ProcessorInputRelay, ChoiceValue::Model(node)) => {
            signals.active_processor().is_some_and(|signal| {
                signal.get().from.active().is_some_and(|input| {
                    input
                        .relay
                        .as_ref()
                        .is_some_and(|selected| selected.selects(ModelKind::Relay, node))
                })
            })
        }
        (ChoiceControl::ProcessorParametrizer, ChoiceValue::Model(node)) => {
            signals.active_processor().is_some_and(|signal| {
                signal
                    .get()
                    .parametrization
                    .current_parametrizer()
                    .is_some_and(|branch| {
                        node.kind == ModelKind::Parametrizer
                            && branch.as_str() == node.identifier.as_str()
                    })
            })
        }
        (ChoiceControl::ProcessorStateRelay, ChoiceValue::Model(node)) => {
            signals.active_processor().is_some_and(|signal| {
                signal.get().active_state().is_some_and(|state| {
                    state
                        .relay
                        .as_ref()
                        .is_some_and(|selected| selected.selects(ModelKind::Relay, node))
                })
            })
        }
        (ChoiceControl::ProcessorRouteParametrizer, ChoiceValue::Model(node)) => {
            signals.active_processor().is_some_and(|signal| {
                signal.get().active_route().is_some_and(|route| {
                    route
                        .parametrization
                        .current_parametrizer()
                        .is_some_and(|branch| {
                            node.kind == ModelKind::Parametrizer
                                && branch.as_str() == node.identifier.as_str()
                        })
                })
            })
        }
        (ChoiceControl::ProcessorRouteRelay, ChoiceValue::Model(node)) => {
            signals.active_processor().is_some_and(|signal| {
                signal.get().active_route().is_some_and(|route| {
                    route
                        .relay
                        .as_ref()
                        .is_some_and(|selected| selected.selects(ModelKind::Relay, node))
                })
            })
        }
        (
            ChoiceControl::ProcessorRightInputRelay
            | ChoiceControl::ProcessorLeftTimeoutRelay
            | ChoiceControl::ProcessorRightTimeoutRelay,
            value,
        ) => signals.processor_scope_selected(control, value),
        (
            ChoiceControl::GeneratorRelay
            | ChoiceControl::ProcessorResource
            | ChoiceControl::ProcessorResourceVersion
            | ChoiceControl::InferencerStateSchema
            | ChoiceControl::InferencerStateField
            | ChoiceControl::InferencerInputStateField,
            value,
        ) => signals.generated_family_selected(control, value),
        (ChoiceControl::ProcessorErrorRelay, ChoiceValue::Model(node)) => {
            signals.active_processor().is_some_and(|signal| {
                signal.get().edited_error_arms().is_some_and(|arms| {
                    arms.current_relay().is_some_and(|relay| {
                        node.kind == ModelKind::Relay && relay.as_str() == node.identifier.as_str()
                    })
                })
            })
        }
        // A field reference is inserted into the filter rather than held as a selection.
        _ => false,
    }
}

/// Applies `value` to the draft `control` edits. A value of another kind than the control asks
/// for changes nothing.
pub(super) fn select_choice(signals: CreateSignals, control: ChoiceControl, value: ChoiceValue) {
    if control.form() == super::CreateKind::Model(ModelKind::Emitter) {
        signals.select_emitter_choice(control, value);
        return;
    }

    match (control, value) {
        (ChoiceControl::DomainPace, ChoiceValue::DomainPace(value)) => {
            signals.domain.update(|draft| draft.pace = value);
        }
        (ChoiceControl::PlacementPolicy, ChoiceValue::PlacementPolicy(value)) => {
            signals.placement.update(|draft| draft.policy = value);
        }
        (ChoiceControl::PlacementFromMember, ChoiceValue::Model(node)) => {
            signals
                .placement
                .update(|draft| draft.add_member(CorridorSide::From, &node));
        }
        (ChoiceControl::PlacementToMember, ChoiceValue::Model(node)) => {
            signals
                .placement
                .update(|draft| draft.add_member(CorridorSide::To, &node));
        }
        (ChoiceControl::PlacementForMember, ChoiceValue::Model(node)) => {
            signals
                .placement
                .update(|draft| draft.add_member(CorridorSide::For, &node));
        }
        (ChoiceControl::BranchSchema, ChoiceValue::Model(node)) => {
            signals
                .structured
                .update(|drafts| drafts.parametrizer.select_schema(&node));
        }
        (ChoiceControl::RelaySchema, ChoiceValue::Model(node)) => {
            signals.relay.update(|draft| draft.select_schema(&node));
        }
        (ChoiceControl::RelayParametrizer, ChoiceValue::Model(node)) => {
            signals
                .relay
                .update(|draft| draft.select_parametrizer(&node));
        }
        (ChoiceControl::SubscriptionRelay, ChoiceValue::Model(node)) => {
            signals
                .subscription
                .update(|draft| draft.select_relay(&node));
        }
        (ChoiceControl::SubscriptionField, ChoiceValue::Field(field)) => {
            signals
                .subscription
                .update(|draft| draft.insert_field_reference(field));
        }
        (ChoiceControl::CodecSchema, ChoiceValue::Model(node)) => {
            signals.codec.update(|draft| draft.select_schema(&node));
        }
        (ChoiceControl::CodecWireSchema, ChoiceValue::Model(node)) => {
            signals
                .codec
                .update(|draft| draft.select_wire_schema(&node));
        }
        (ChoiceControl::CodecResource, ChoiceValue::Resource(resource)) => {
            signals.codec.update(|draft| {
                if let Some(binding) = draft.binding_mut() {
                    binding.select_resource(resource);
                }
            });
        }
        (ChoiceControl::CodecVersion, ChoiceValue::ResourceVersion(version)) => {
            signals.codec.update(|draft| {
                if let Some(binding) = draft.binding_mut() {
                    binding.select_version(version);
                }
            });
        }
        (ChoiceControl::SignalingResource, ChoiceValue::Resource(resource)) => {
            signals.signaling.update(|draft| {
                if let Some(binding) = draft.binding_mut() {
                    binding.select_resource(resource);
                }
            });
        }
        (ChoiceControl::SignalingVersion, ChoiceValue::ResourceVersion(version)) => {
            signals.signaling.update(|draft| {
                if let Some(binding) = draft.binding_mut() {
                    binding.select_version(version);
                }
            });
        }
        (ChoiceControl::ClientResource, ChoiceValue::Resource(resource)) => {
            signals
                .client
                .update(|draft| draft.mount.select_resource(resource));
        }
        (ChoiceControl::ClientVersion, ChoiceValue::ResourceVersion(version)) => {
            signals
                .client
                .update(|draft| draft.mount.select_version(version));
        }
        (ChoiceControl::ClientSignaling, ChoiceValue::Model(node)) => {
            signals.client.update(|draft| draft.select_signaling(&node));
        }
        (ChoiceControl::VhostResource, ChoiceValue::Resource(resource)) => {
            signals
                .vhost
                .update(|draft| draft.tls.select_resource(resource));
        }
        (ChoiceControl::VhostVersion, ChoiceValue::ResourceVersion(version)) => {
            signals
                .vhost
                .update(|draft| draft.tls.select_version(version));
        }
        (ChoiceControl::EndpointVhost, ChoiceValue::Model(node)) => {
            signals.endpoint.update(|draft| draft.select_vhost(&node));
        }
        (ChoiceControl::EndpointSignaling, ChoiceValue::Model(node)) => {
            signals
                .endpoint
                .update(|draft| draft.select_signaling(&node));
        }
        (ChoiceControl::HashResource, ChoiceValue::Resource(resource)) => {
            signals
                .hash_map
                .update(|draft| draft.pin.select_resource(resource));
        }
        (ChoiceControl::HashVersion, ChoiceValue::ResourceVersion(version)) => {
            signals
                .hash_map
                .update(|draft| draft.pin.select_version(version));
        }
        (ChoiceControl::HashCodec, ChoiceValue::Model(node)) => {
            signals.hash_map.update(|draft| draft.select_codec(&node));
        }
        (ChoiceControl::HashKey, ChoiceValue::Field(field)) => {
            signals.hash_map.update(|draft| draft.select_key(field));
        }
        (ChoiceControl::IngestSourceRef, ChoiceValue::Model(node)) => {
            signals
                .ingestor
                .update(|draft| draft.source.select_reference(&node));
        }
        (ChoiceControl::IngestCodec, ChoiceValue::Model(node)) => {
            signals.ingestor.update(|draft| draft.select_codec(&node));
        }
        (ChoiceControl::IngestTimestampField, ChoiceValue::Field(field)) => {
            signals
                .ingestor
                .update(|draft| draft.timestamp.select_field(field));
        }
        (ChoiceControl::IngestInputField, ChoiceValue::Field(field)) => {
            signals.ingestor.update(|draft| {
                if let Some(route) = draft.active_route_mut() {
                    route.inherit.add_field(field);
                }
            });
        }
        (ChoiceControl::IngestRouteParametrizer, ChoiceValue::Model(node)) => {
            signals
                .ingestor
                .update(|draft| draft.select_parametrizer(&node));
        }
        (ChoiceControl::IngestRouteRelay, ChoiceValue::Model(node)) => {
            signals.ingestor.update(|draft| {
                if let Some(route) = draft.active_route_mut() {
                    route.select_relay(&node);
                }
            });
        }
        (ChoiceControl::IngestOutputField, ChoiceValue::Field(field)) => {
            signals.ingestor.update(|draft| {
                if let Some(route) = draft.active_route_mut() {
                    route.add_assignment(field);
                }
            });
        }
        (ChoiceControl::IngestBranchField, ChoiceValue::Field(field)) => {
            signals.ingestor.update(|draft| {
                if let Some(route) = draft.active_route_mut() {
                    route.parametrization.add_assignment(field);
                }
            });
        }
        (ChoiceControl::IngestErrorRelay, ChoiceValue::Model(node)) => {
            signals.ingestor.update(|draft| {
                if let Some(arms) = draft.edited_error_arms_mut() {
                    arms.select_relay(&node);
                }
            });
        }
        (ChoiceControl::IngestErrorField, ChoiceValue::Field(field)) => {
            signals.ingestor.update(|draft| {
                if let Some(arms) = draft.edited_error_arms_mut() {
                    arms.add_assignment(field);
                }
            });
        }
        (ChoiceControl::ProcessorKeySchema, ChoiceValue::Model(node)) => {
            if let Some(signal) = signals.active_processor() {
                signal.update(|draft| {
                    if let Some(keyed) = draft.keyed_mut() {
                        keyed.select_schema(&node);
                    }
                });
            }
        }
        (ChoiceControl::ProcessorInputRelay, ChoiceValue::Model(node)) => {
            if let Some(signal) = signals.active_processor() {
                signal.update(|draft| draft.select_input(&node));
            }
        }
        (ChoiceControl::ProcessorParametrizer, ChoiceValue::Model(node)) => {
            if let Some(signal) = signals.active_processor() {
                signal.update(|draft| draft.select_parametrizer(&node));
            }
        }
        (ChoiceControl::ProcessorStateRelay, ChoiceValue::Model(node)) => {
            if let Some(signal) = signals.active_processor() {
                signal.update(|draft| {
                    if let Some(state) = draft.active_state_mut() {
                        state.select_relay(&node);
                    }
                });
            }
        }
        (ChoiceControl::ProcessorStateField, ChoiceValue::Field(field)) => {
            if let Some(signal) = signals.active_processor() {
                signal.update(|draft| {
                    if let Some(state) = draft.active_state_mut()
                        && let StatePolicyDraft::Default(assignments) = &mut state.policy
                    {
                        assignments.push(AssignmentDraft::selected(field));
                    }
                });
            }
        }
        (ChoiceControl::ProcessorRouteParametrizer, ChoiceValue::Model(node)) => {
            if let Some(signal) = signals.active_processor() {
                signal.update(|draft| {
                    if let Some(route) = draft.active_route_mut() {
                        let previous = route.parametrization.current_parametrizer().cloned();
                        route.parametrization.select_parametrizer(&node);
                        if route.parametrization.current_parametrizer() != previous.as_ref()
                            && let Some(relay) = &mut route.relay
                        {
                            relay.invalidate();
                        }
                    }
                });
            }
        }
        (ChoiceControl::ProcessorRouteRelay, ChoiceValue::Model(node)) => {
            if let Some(signal) = signals.active_processor() {
                signal.update(|draft| {
                    if let Some(route) = draft.active_route_mut() {
                        route.select_relay(&node);
                    }
                });
            }
        }
        (ChoiceControl::ProcessorInputField, ChoiceValue::Field(field)) => {
            if let Some(signal) = signals.active_processor() {
                signal.update(|draft| {
                    if let Some(route) = draft.active_route_mut() {
                        route.inherit.add_field(field);
                    }
                });
            }
        }
        (ChoiceControl::ProcessorOutputField, ChoiceValue::Field(field)) => {
            if let Some(signal) = signals.active_processor() {
                signal.update(|draft| {
                    if let Some(route) = draft.active_route_mut() {
                        route.add_assignment(field);
                    }
                });
            }
        }
        (ChoiceControl::ProcessorBranchField, ChoiceValue::Field(field)) => {
            if let Some(signal) = signals.active_processor() {
                signal.update(|draft| {
                    if let Some(route) = draft.active_route_mut() {
                        route.parametrization.add_assignment(field);
                    }
                });
            }
        }
        (ChoiceControl::ProcessorErrorRelay, ChoiceValue::Model(node)) => {
            if let Some(signal) = signals.active_processor() {
                signal.update(|draft| {
                    if let Some(arms) = draft.edited_error_arms_mut() {
                        arms.select_relay(&node);
                    }
                });
            }
        }
        (
            ChoiceControl::ProcessorRightInputRelay
            | ChoiceControl::ProcessorLeftTimeoutRelay
            | ChoiceControl::ProcessorRightTimeoutRelay
            | ChoiceControl::ProcessorAggregateField
            | ChoiceControl::ProcessorCorrelateLeftField
            | ChoiceControl::ProcessorCorrelateRightField
            | ChoiceControl::ProcessorRouteLeftField
            | ChoiceControl::ProcessorRouteRightField,
            value,
        ) => signals.select_processor_scope_choice(control, value),
        (
            ChoiceControl::GeneratorRelay
            | ChoiceControl::GeneratorStateField
            | ChoiceControl::ProcessorResource
            | ChoiceControl::ProcessorResourceVersion
            | ChoiceControl::InferencerInputField
            | ChoiceControl::InferencerStateSchema
            | ChoiceControl::InferencerStateField
            | ChoiceControl::InferencerInputStateField
            | ChoiceControl::ProcessorBranchKeyField
            | ChoiceControl::WasmGuestField,
            value,
        ) => signals.select_generated_family_choice(control, value),
        (ChoiceControl::ProcessorErrorField, ChoiceValue::Field(field)) => {
            if let Some(signal) = signals.active_processor() {
                signal.update(|draft| {
                    if let Some(arms) = draft.edited_error_arms_mut() {
                        arms.add_assignment(field);
                    }
                });
            }
        }
        _ => {}
    }
}
