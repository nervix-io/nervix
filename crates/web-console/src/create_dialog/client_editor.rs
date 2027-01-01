//! Structured client transport, pool, mount, signaling, and CONFIG controls.
//!
//! Layer: edges.
//!
//! - **Owns.** Browser controls for every offered client transport and its conditional fields.
//! - **Depends on.** Client browser drafts and the shared typed choice component.
//! - **Must not know.** Connector drivers, external credentials, or runtime startup.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use leptos::prelude::*;
use nervix_models::ClientConfigBlock;

use super::{
    ChoiceControl, ChoiceGroup, CreateSignals, RequestSender,
    client_draft::{ClientConfigDraft, ClientTransport},
    event_target_checked, event_target_value,
};

#[component]
pub(super) fn ClientEditor(
    signals: CreateSignals,
    name_input: NodeRef<leptos::html::Input>,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <label class="create-field">
            <span>"Client name"</span>
            <input node_ref=name_input class="create-name" type="text" autocomplete="off"
                prop:value=move || signals.client.get().name disabled=pending
                on:input=move |event| {
                    signals.client.update(|draft| draft.name = event_target_value(&event));
                    signals.edit();
                } />
        </label>
        <ClientTransportEditor signals=signals />
        <ClientMountEditor signals=signals request_tx=request_tx session_generation=session_generation />
        <ClientSignalingEditor signals=signals request_tx=request_tx session_generation=session_generation />
        <ClientConfigEditor signals=signals />
    }
    .into_any()
}

/// The client's connector and the bounds of its connection pool.
#[component]
fn ClientTransportEditor(signals: CreateSignals) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <fieldset class="create-choice-group create-client-type">
            <legend>"Connector"</legend>
            <div class="create-choice-buttons">
                <For each={move || ClientTransport::all().collect::<Vec<_>>()}
                    key=|transport| transport.key()
                    children=move |transport| view! {
                        <button type="button" data-client-type=transport.key()
                            class:active=move || signals.client.get().transport == Some(transport)
                            disabled=pending
                            on:click=move |_| {
                                signals.client.update(|draft| draft.set_transport(transport));
                                signals.edit();
                            }>{transport.label()}</button>
                    } />
            </div>
        </fieldset>
        <Show when=move || signals.client.get().transport.is_some_and(ClientTransport::pooled) fallback=|| ()>
            <div class="create-field-row create-client-pool">
                <label class="create-field"><span>"Pool minimum · required"</span>
                    <input class="create-client-pool-min" type="number" min="0" step="1"
                        prop:value=move || signals.client.get().minimum disabled=pending
                        on:input=move |event| {
                            signals.client.update(|draft| draft.minimum = event_target_value(&event));
                            signals.edit();
                        } />
                </label>
                <label class="create-field"><span>"Pool maximum · required"</span>
                    <input class="create-client-pool-max" type="number" min="1" step="1"
                        prop:value=move || signals.client.get().maximum disabled=pending
                        on:input=move |event| {
                            signals.client.update(|draft| draft.maximum = event_target_value(&event));
                            signals.edit();
                        } />
                </label>
            </div>
        </Show>
        <Show when=move || signals.client.get().transport.is_some_and(ClientTransport::supports_request_limit) fallback=|| ()>
            <label class="create-field"><span>{move || if signals.client.get().transport.is_some_and(ClientTransport::requires_request_limit) {
                "Maximum requests per node · required"
            } else {
                "Maximum requests per node · optional"
            }}</span>
                <input class="create-client-max-requests" type="number" min="1" step="1"
                    prop:value=move || signals.client.get().max_requests disabled=pending
                    on:input=move |event| {
                        signals.client.update(|draft| draft.max_requests = event_target_value(&event));
                        signals.edit();
                    } />
            </label>
        </Show>
    }
    .into_any()
}

/// The resource version the client mounts.
#[component]
fn ClientMountEditor(
    signals: CreateSignals,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <label class="create-check"><input class="create-client-mount-enabled" type="checkbox"
            prop:checked=move || signals.client.get().mount_enabled
            disabled=move || pending() || signals.client.get().transport.is_some_and(ClientTransport::requires_mount)
            on:change=move |event| {
                signals.client.update(|draft| draft.mount_enabled = event_target_checked(&event));
                signals.edit();
            } /><span>"Mount an existing resource version"</span></label>
        <Show when=move || signals.client.get().mount_enabled fallback=|| ()>
            <ChoiceGroup class_name="create-client-resource" label="Mount resource"
                control=ChoiceControl::ClientResource signals=signals request_tx=request_tx
                session_generation=session_generation />
            <ChoiceGroup class_name="create-client-version" label="Completed mount version"
                control=ChoiceControl::ClientVersion signals=signals request_tx=request_tx
                session_generation=session_generation />
        </Show>
    }
    .into_any()
}

/// The signaling protocol a WebSockets client runs on connect.
#[component]
fn ClientSignalingEditor(
    signals: CreateSignals,
    request_tx: RwSignal<Option<RequestSender>>,
    session_generation: RwSignal<u64>,
) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <Show when=move || signals.client.get().transport.is_some_and(ClientTransport::websockets) fallback=|| ()>
            <ChoiceGroup class_name="create-client-signaling" label="Signaling protocol · optional"
                control=ChoiceControl::ClientSignaling signals=signals request_tx=request_tx
                session_generation=session_generation />
            <Show when=move || signals.client.get().signaling_protocol.is_some() fallback=|| ()>
                <button type="button" class="create-client-signaling-clear" disabled=pending
                    on:click=move |_| {
                        signals.client.update(|draft| draft.signaling_protocol = None);
                        signals.edit();
                    }>"No signaling protocol"</button>
            </Show>
        </Show>
    }
    .into_any()
}

/// The client's shared and use-specific settings.
#[component]
fn ClientConfigEditor(signals: CreateSignals) -> impl IntoView {
    let pending = move || signals.progress.get().is_pending();
    view! {
        <div class="create-client-config">
            {ClientConfigBlock::ALL.into_iter().map(|block| view! {
                <datalist id=client_config_keys_list(block)>
                    {move || {
                        let draft = signals.client.get();
                        let keys = match draft.config_schema() {
                            Some(schema) => schema.keys(),
                            None => &[],
                        };
                        keys.iter().filter(|key| key.block == block)
                            .map(|key| view! { <option value=key.name /> }).collect_view()
                    }}
                </datalist>
            }).collect_view()}
            <For each=move || { (0..signals.client.get().config.len()).collect::<Vec<_>>() }
                key=|index| *index
                children=move |index| view! {
                    <div class="create-client-config-entry create-field-row">
                        <label class="create-field"><span>"Block"</span>
                            <select class="create-client-config-block" disabled=pending
                                on:change=move |event| {
                                    let value = event_target_value(&event);
                                    let block = ClientConfigBlock::ALL.into_iter()
                                        .find(|block| block.keyword() == value);
                                    signals.client.update(|draft| {
                                        if let Some(entry) = draft.config.get_mut(index) && let Some(block) = block {
                                            entry.block = block;
                                        }
                                    });
                                    signals.edit();
                                }>
                                {move || {
                                    let draft = signals.client.get();
                                    let active = draft.config_block(index);
                                    ClientConfigBlock::ALL.into_iter()
                                        .filter(|block| draft.config_schema().is_some_and(|schema| schema.supports_block(*block))
                                            || *block == ClientConfigBlock::Global)
                                        .map(|block| {
                                            let selected = block == active;
                                            view! { <option value=block.keyword() selected=selected>{block.keyword()}</option> }
                                        })
                                        .collect_view()
                                }}
                            </select>
                        </label>
                        <label class="create-field"><span>"Key"</span>
                            <input class="create-client-config-key" type="text" autocomplete="off"
                                list=move || {
                                    let block = signals.client.get().config_block(index);
                                    client_config_keys_list(block)
                                }
                                prop:value=move || match signals.client.get().config.get(index) {
                                    Some(entry) => entry.key.clone(), None => String::new(),
                                }
                                disabled=pending
                                on:input=move |event| {
                                    let value = event_target_value(&event);
                                    signals.client.update(|draft| {
                                        let declared = draft.config_schema().and_then(|schema| schema.key(&value));
                                        if let Some(entry) = draft.config.get_mut(index) {
                                            if let Some(declared) = declared {
                                                entry.block = declared.block;
                                            }
                                            entry.key = value;
                                        }
                                    });
                                    signals.edit();
                                } />
                        </label>
                        <label class="create-field"><span>"Value"</span>
                            <input class="create-client-config-value"
                                type=move || {
                                    let draft = signals.client.get();
                                    let secret = draft.config.get(index)
                                        .is_some_and(|entry| entry.is_secret(draft.config_schema()));
                                    if secret { "password" } else { "text" }
                                }
                                autocomplete="off"
                                prop:value=move || match signals.client.get().config.get(index) {
                                    Some(entry) => entry.value.clone(), None => String::new(),
                                }
                                disabled=pending
                                on:input=move |event| {
                                    let value = event_target_value(&event);
                                    signals.client.update(|draft| {
                                        if let Some(entry) = draft.config.get_mut(index) { entry.value = value; }
                                    });
                                    signals.edit();
                                } />
                        </label>
                        <label class="create-check"><input class="create-client-config-secret" type="checkbox"
                            prop:checked=move || signals.client.get().config.get(index)
                                .is_some_and(|entry| entry.secret)
                            disabled=pending
                            on:change=move |event| {
                                let secret = event_target_checked(&event);
                                signals.client.update(|draft| {
                                    if let Some(entry) = draft.config.get_mut(index) { entry.secret = secret; }
                                });
                                signals.edit();
                            } /><span>"Secret"</span></label>
                        <button type="button" class="create-client-config-remove" disabled=pending
                            on:click=move |_| {
                                signals.client.update(|draft| {
                                    if index < draft.config.len() { draft.config.remove(index); }
                                });
                                signals.edit();
                            }>"Remove"</button>
                    </div>
                } />
            <button type="button" class="create-client-config-add" disabled=pending
                on:click=move |_| {
                    signals.client.update(|draft| draft.config.push(ClientConfigDraft::default()));
                    signals.edit();
                }>"Add configuration"</button>
        </div>
    }
    .into_any()
}

fn client_config_keys_list(block: ClientConfigBlock) -> String {
    if block == ClientConfigBlock::Global {
        "client-config-keys".to_string()
    } else {
        format!("client-config-keys-{block}")
    }
}
