//! Cluster-level Users panel UI backed exclusively by Plexus commands and typed results.
//!
//! Layer: edges.
//! - **Owns.** The browser presentation of the Users directory, signed-in identity, keyset
//!   paging, selected account details (labels and redacted creation template), lifecycle action
//!   confirmations, and explicit execution-reference outcome recovery.
//! - **Depends on.** `UsersSignals`, `UsersActionDraft`, `CreateSignals`, and the console's
//!   durable command hand-off.
//! - **Must not know.** WebSocket transport internals, password hashing, or consensus storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns browser presentation for cluster user management")
)]

pub(crate) mod draft;
pub(crate) mod state;
#[cfg(test)]
mod tests;

use leptos::{ev, prelude::*};
use nervix_models::{
    AdministrativeLabelTarget, DomainName, EntityLabelTarget, TransactionStatus, UserAccessStatus,
    UserDirectoryEntry, UserName,
};

pub(crate) use self::state::UsersCommandPurpose;
use self::{
    draft::{PAGE_SIZE_OPTIONS, UsersActionDraft, UsersActionKind, UsersPageSize},
    state::{DirectoryLoad, UserDetailLoad, UsersActionProgress, UsersSignals},
};
use crate::{
    ConsoleConnectionState, LabelOpening, TermLineHistory,
    create_dialog::{CreateKind, CreateSignals, LabelTarget},
    event_target_input,
    request_handoff::RequestSender,
};

/// Cluster-level Users panel rendered inline above the REPL so the command editor stays available.
#[component]
pub(crate) fn UsersPanel(
    users: UsersSignals,
    create: CreateSignals,
    active_domain: RwSignal<Option<DomainName>>,
    websocket_state: RwSignal<ConsoleConnectionState>,
    transaction_status: RwSignal<Option<TransactionStatus>>,
    request_tx: RwSignal<Option<RequestSender>>,
    terminal_lines: RwSignal<TermLineHistory>,
    open_labels: Callback<LabelOpening>,
) -> impl IntoView {
    let tx_active = Signal::derive(move || {
        transaction_status.with(|status| {
            status
                .as_ref()
                .is_some_and(|current| current.lifecycle().is_active())
        })
    });
    let on_keydown = move |event: ev::KeyboardEvent| {
        if event.key() != "Escape" {
            return;
        }
        if users.action_draft.with_untracked(Option::is_some) {
            event.prevent_default();
            users.cancel_action();
        } else if users.recover_open.get_untracked() {
            event.prevent_default();
            users.clear_recover_form();
        } else {
            event.prevent_default();
            users.close_panel();
        }
    };

    view! {
        <section
            class="users-panel"
            aria-label="Cluster users"
            on:keydown=on_keydown
        >
            <UsersPanelToolbar
                users=users
                create=create
                websocket_state=websocket_state
                tx_active=tx_active
                request_tx=request_tx
            />
            <Show when=move || tx_active.get() fallback=|| ()>
                <div class="users-tx-notice" role="status">
                    "A domain transaction is attached. Reading users, labels, and creation \
                     templates stays available without advancing the transaction; creating or \
                     modifying cluster users requires committing or reverting the transaction \
                     first."
                </div>
            </Show>
            <Show when=move || users.recover_open.get() fallback=|| ()>
                <UsersRecoverPanel
                    users=users
                    tx_active=tx_active
                    request_tx=request_tx
                    terminal_lines=terminal_lines
                    transaction_status=transaction_status
                />
            </Show>
            <div class="users-panel-body">
                <UsersDirectoryPane
                    users=users
                    request_tx=request_tx
                />
                <UsersDetailPane
                    users=users
                    active_domain=active_domain
                    tx_active=tx_active
                    request_tx=request_tx
                    terminal_lines=terminal_lines
                    transaction_status=transaction_status
                    open_labels=open_labels
                />
            </div>
        </section>
    }
}

#[component]
fn UsersPanelToolbar(
    users: UsersSignals,
    create: CreateSignals,
    websocket_state: RwSignal<ConsoleConnectionState>,
    tx_active: Signal<bool>,
    request_tx: RwSignal<Option<RequestSender>>,
) -> impl IntoView {
    view! {
        <header class="users-panel-header">
            <div class="users-panel-title-group">
                <strong class="users-panel-title">"CLUSTER USERS"</strong>
                <span class="users-current-user">
                    {move || match users.current_user.get() {
                        Some(name) => format!("Signed in as {}", name.as_str()),
                        None => match users.current_user_error.get() {
                            Some(error) => format!("Signed-in user unavailable: {error}"),
                            None => "Loading signed-in user…".to_string(),
                        },
                    }}
                </span>
            </div>
            <div class="users-panel-controls">
                <button
                    id="users-create-button"
                    class="users-create-button"
                    type="button"
                    disabled=move || {
                        websocket_state.get() != ConsoleConnectionState::Connected
                            || tx_active.get()
                    }
                    on:click=move |_| {
                        create.open(CreateKind::User, None, "users-create-button");
                    }
                >
                    "Create user"
                </button>
                <button
                    class="users-refresh-button"
                    type="button"
                    on:click=move |_| users.refresh_all(request_tx)
                >
                    "Refresh"
                </button>
                <button
                    class="users-recover-toggle"
                    type="button"
                    aria-expanded=move || users.recover_open.get().to_string()
                    on:click=move |_| users.toggle_recover_form()
                >
                    "Recover outcome"
                </button>
                <button
                    class="users-panel-close"
                    type="button"
                    aria-label="Close users panel"
                    on:click=move |_| users.close_panel()
                >
                    "Close"
                </button>
            </div>
        </header>
    }
}

#[component]
fn UsersRecoverPanel(
    users: UsersSignals,
    tx_active: Signal<bool>,
    request_tx: RwSignal<Option<RequestSender>>,
    terminal_lines: RwSignal<TermLineHistory>,
    transaction_status: RwSignal<Option<TransactionStatus>>,
) -> impl IntoView {
    let pending =
        Signal::derive(move || users.recover_progress.with(UsersActionProgress::is_pending));
    let needs_password = Memo::new(move |_| {
        users
            .recover_draft
            .with(|draft| draft.kind == UsersActionKind::ChangePassword)
    });
    let on_submit = move |event: ev::SubmitEvent| {
        event.prevent_default();
        users.submit_recovery(request_tx, terminal_lines, transaction_status);
    };

    view! {
        <form class="users-recover-panel" on:submit=on_submit>
            <div class="users-recover-heading">
                <strong>"Recover an uncertain user change"</strong>
                <span class="users-recover-hint">
                    "Submit the exact command under its original execution reference to read its \
                     recorded outcome without running a second change."
                </span>
            </div>
            <div class="users-recover-fields">
                <label class="users-field">
                    <span>"Execution reference"</span>
                    <input
                        class="users-recover-reference"
                        type="text"
                        autocomplete="off"
                        placeholder="018f..."
                        disabled=move || pending.get()
                        prop:value=move || {
                            users.recover_draft.with(|draft| draft.execution_reference.clone())
                        }
                        on:input=move |event| {
                            let value = event_target_input(&event).value();
                            users.recover_draft.update(|draft| draft.execution_reference = value);
                            users.recover_validation.set(None);
                        }
                    />
                </label>
                <label class="users-field">
                    <span>"Action"</span>
                    <select
                        class="users-recover-kind"
                        disabled=move || pending.get()
                        prop:value=move || users.recover_draft.with(|draft| draft.kind.value_key())
                        on:change=move |event| {
                            let value = event_target_select_value(&event);
                            if let Some(kind) = UsersActionKind::from_value_key(&value) {
                                users.recover_draft.update(|draft| {
                                    draft.kind = kind;
                                    if kind != UsersActionKind::ChangePassword {
                                        draft.clear_secret();
                                    }
                                });
                            }
                            users.recover_validation.set(None);
                        }
                    >
                        <option value="password">"Change password"</option>
                        <option value="disable">"Disable login"</option>
                        <option value="enable">"Enable login"</option>
                        <option value="delete">"Delete permanently"</option>
                    </select>
                </label>
                <label class="users-field">
                    <span>"Target user"</span>
                    <input
                        class="users-recover-target"
                        type="text"
                        autocomplete="off"
                        disabled=move || pending.get()
                        prop:value=move || users.recover_draft.with(|draft| draft.target.clone())
                        on:input=move |event| {
                            let value = event_target_input(&event).value();
                            users.recover_draft.update(|draft| draft.target = value);
                            users.recover_validation.set(None);
                        }
                    />
                </label>
                <Show when=move || needs_password.get() fallback=|| ()>
                    <label class="users-field">
                        <span>"Original new password"</span>
                        <input
                            class="users-recover-password"
                            type="password"
                            autocomplete="new-password"
                            disabled=move || pending.get()
                            prop:value=move || {
                                users.recover_draft.with(|draft| draft.password.clone())
                            }
                            on:input=move |event| {
                                let value = event_target_input(&event).value();
                                users.recover_draft.update(|draft| draft.password = value);
                                users.recover_validation.set(None);
                            }
                        />
                    </label>
                </Show>
            </div>
            <Show when=move || users.recover_validation.get().is_some() fallback=|| ()>
                <p class="users-validation" role="alert">
                    {move || users.recover_validation.get().unwrap_or_default()}
                </p>
            </Show>
            <UsersProgressBanner
                progress=users.recover_progress
                feedback_class="users-recover-feedback"
            />
            <div class="users-recover-actions">
                <button
                    class="users-recover-submit"
                    type="submit"
                    disabled=move || pending.get() || tx_active.get()
                >
                    "Check / recover outcome"
                </button>
                <button
                    class="users-recover-cancel"
                    type="button"
                    disabled=move || pending.get()
                    on:click=move |_| users.clear_recover_form()
                >
                    "Dismiss"
                </button>
            </div>
        </form>
    }
}

#[component]
fn UsersDirectoryPane(
    users: UsersSignals,
    request_tx: RwSignal<Option<RequestSender>>,
) -> impl IntoView {
    let entries = Signal::derive(move || match users.directory.get() {
        DirectoryLoad::Ready(page) => page.users().to_vec(),
        DirectoryLoad::Idle | DirectoryLoad::Loading | DirectoryLoad::Refused(_) => Vec::new(),
    });
    let revision_text = Signal::derive(move || match users.directory.get() {
        DirectoryLoad::Ready(page) => format!("Revision {}", page.revision()),
        DirectoryLoad::Loading => "Loading…".to_string(),
        DirectoryLoad::Idle | DirectoryLoad::Refused(_) => String::new(),
    });

    view! {
        <div class="users-directory-pane">
            <div class="users-directory-toolbar">
                <span class="users-directory-heading">"ACCOUNTS"</span>
                <span class="users-directory-revision">{move || revision_text.get()}</span>
                <label class="users-page-size-wrap">
                    <span>"Page size"</span>
                    <select
                        class="users-page-size"
                        aria-label="Users per page"
                        prop:value=move || users.page_size.get().get().to_string()
                        on:change=move |event| {
                            let value = event_target_select_value(&event);
                            if let Ok(size) = UsersPageSize::parse(&value) {
                                users.set_page_size(size, request_tx);
                            }
                        }
                    >
                        {PAGE_SIZE_OPTIONS
                            .iter()
                            .map(|size| {
                                let value = size.to_string();
                                let label = value.clone();
                                view! { <option value=value>{label}</option> }
                            })
                            .collect::<Vec<_>>()}
                    </select>
                </label>
            </div>
            <Show
                when=move || matches!(users.directory.get(), DirectoryLoad::Refused(_))
                fallback=|| ()
            >
                <p class="users-directory-error" role="alert">
                    {move || match users.directory.get() {
                        DirectoryLoad::Refused(reason) => reason,
                        _ => String::new(),
                    }}
                </p>
            </Show>
            <div class="users-directory-list" role="listbox" aria-label="Cluster user accounts">
                <Show
                    when=move || !entries.get().is_empty()
                    fallback=move || view! {
                        <div class="users-directory-empty">
                            {move || match users.directory.get() {
                                DirectoryLoad::Loading => "Loading cluster users…",
                                DirectoryLoad::Ready(_) => "No users on this page.",
                                DirectoryLoad::Idle => "Open to load cluster users.",
                                DirectoryLoad::Refused(_) => "Directory unavailable.",
                            }}
                        </div>
                    }
                >
                    <For
                        each=move || entries.get()
                        key=|entry| (entry.name.as_str().to_string(), entry.status)
                        children=move |entry: UserDirectoryEntry| {
                            let click_name = entry.name.clone();
                            let selected_name = entry.name.clone();
                            let self_name = entry.name.clone();
                            let status_attr = entry.status.as_str();
                            let status_label = status_badge_text(entry.status);
                            let name_attr = entry.name.as_str().to_string();
                            let display_name = name_attr.clone();
                            view! {
                                <button
                                    type="button"
                                    class="users-row"
                                    class:active=move || users.selected_user.get().as_ref() == Some(&selected_name)
                                    data-user=name_attr
                                    data-status=status_attr
                                    on:click=move |_| users.select_user(click_name.clone(), request_tx)
                                >
                                    <span class="users-row-name">{display_name}</span>
                                    <span class="users-row-badges">
                                        <Show
                                            when=move || users.current_user.get().as_ref() == Some(&self_name)
                                            fallback=|| ()
                                        >
                                            <span class="users-badge users-badge-self">"You"</span>
                                        </Show>
                                        <span class=status_badge_class(entry.status)>
                                            {status_label}
                                        </span>
                                    </span>
                                </button>
                            }
                        }
                    />
                </Show>
            </div>
            <div class="users-paging-bar">
                <button
                    class="users-page-first"
                    type="button"
                    disabled=move || !users.page_stack.with(|stack| stack.can_prev())
                    on:click=move |_| users.first_page(request_tx)
                >
                    "First"
                </button>
                <button
                    class="users-page-prev"
                    type="button"
                    disabled=move || !users.page_stack.with(|stack| stack.can_prev())
                    on:click=move |_| users.prev_page(request_tx)
                >
                    "Previous"
                </button>
                <span class="users-page-indicator">
                    {move || format!("Page {}", users.page_stack.with(|stack| stack.page_number()))}
                </span>
                <button
                    class="users-page-next"
                    type="button"
                    disabled=move || !users.page_stack.with(|stack| stack.can_next())
                    on:click=move |_| users.next_page(request_tx)
                >
                    "Next"
                </button>
            </div>
        </div>
    }
}

#[component]
fn UsersDetailPane(
    users: UsersSignals,
    active_domain: RwSignal<Option<DomainName>>,
    tx_active: Signal<bool>,
    request_tx: RwSignal<Option<RequestSender>>,
    terminal_lines: RwSignal<TermLineHistory>,
    transaction_status: RwSignal<Option<TransactionStatus>>,
    open_labels: Callback<LabelOpening>,
) -> impl IntoView {
    let selected_status = Signal::derive(move || {
        let selected = users.selected_user.get()?;
        match users.detail.get() {
            UserDetailLoad::Ready {
                name,
                description: Some(description),
                ..
            } if name == selected => Some(description.status()),
            UserDetailLoad::Ready {
                name,
                create_declaration: Some(declaration),
                ..
            } if name == selected => Some(declaration.status()),
            _ => match users.directory.get() {
                // Bounded by one keyset page of at most session_collection_entries users.
                DirectoryLoad::Ready(page) => page
                    .users()
                    .iter()
                    .find(|entry| entry.name == selected)
                    .map(|entry| entry.status),
                _ => None,
            },
        }
    });
    let is_self_selected = Signal::derive(move || {
        users.selected_user.get().is_some() && users.selected_user.get() == users.current_user.get()
    });
    let action_pending =
        Signal::derive(move || users.action_progress.with(UsersActionProgress::is_pending));

    view! {
        <div class="users-detail-pane">
            <UsersProgressBanner
                progress=users.action_progress
                feedback_class="users-action-feedback"
            />
            <UsersActionDrawer
                users=users
                tx_active=tx_active
                request_tx=request_tx
                terminal_lines=terminal_lines
                transaction_status=transaction_status
            />
            {move || match users.detail.get() {
                UserDetailLoad::Empty => view! {
                    <div class="users-detail-empty">
                        "Select a user account to inspect its labels, redacted creation template, \
                         and lifecycle actions."
                    </div>
                }
                .into_any(),
                UserDetailLoad::Loading(name) => view! {
                    <div class="users-detail-loading">
                        {format!("Loading details for '{}'…", name.as_str())}
                    </div>
                }
                .into_any(),
                UserDetailLoad::Missing { name, message } => view! {
                    <div class="users-detail-missing" role="status">
                        <strong class="users-detail-name">{name.as_str().to_string()}</strong>
                        <p>{message}</p>
                        <p class="users-detail-missing-hint">
                            "The user directory has been refreshed."
                        </p>
                    </div>
                }
                .into_any(),
                UserDetailLoad::Ready {
                    name,
                    description,
                    create_declaration,
                    refusal,
                } => {
                    let status = selected_status.get().unwrap_or(UserAccessStatus::Enabled);
                    let revision = match (&description, &create_declaration) {
                        (Some(item), _) => Some(item.revision()),
                        (None, Some(item)) => Some(item.revision()),
                        (None, None) => None,
                    };
                    let label_entries = match &description {
                        Some(item) => item
                            .labels()
                            .iter()
                            .map(|(key, value)| (key.as_str().to_string(), value.to_owned()))
                            .collect::<Vec<_>>(),
                        None => Vec::new(),
                    };
                    let template_text = create_declaration
                        .as_ref()
                        .map(|item| item.declaration().to_string());
                    view! {
                        <UsersDetailContent
                            users=users
                            name=name
                            status=status
                            revision=revision
                            refusal=refusal
                            label_entries=label_entries
                            template_text=template_text
                            active_domain=active_domain
                            tx_active=tx_active
                            is_self_selected=is_self_selected
                            action_pending=action_pending
                            open_labels=open_labels
                        />
                    }
                    .into_any()
                }
            }}
        </div>
    }
}

#[component]
fn UsersDetailContent(
    users: UsersSignals,
    name: UserName,
    status: UserAccessStatus,
    revision: Option<u64>,
    refusal: Option<String>,
    label_entries: Vec<(String, String)>,
    template_text: Option<String>,
    active_domain: RwSignal<Option<DomainName>>,
    tx_active: Signal<bool>,
    is_self_selected: Signal<bool>,
    action_pending: Signal<bool>,
    open_labels: Callback<LabelOpening>,
) -> impl IntoView {
    let edit_labels_user = name.clone();
    let pw_user = name.clone();
    let access_user = name.clone();
    let delete_user = name.clone();

    view! {
        <div class="users-detail">
            <div class="users-detail-header">
                <strong class="users-detail-name">{name.as_str().to_string()}</strong>
                <span class=format!("users-detail-status {}", status_badge_class(status))>
                    {status_badge_text(status)}
                </span>
                <Show when=move || is_self_selected.get() fallback=|| ()>
                    <span class="users-badge users-badge-self">"You (signed in)"</span>
                </Show>
                {revision.map(|rev| view! {
                    <span class="users-detail-revision">{format!("Rev {rev}")}</span>
                })}
            </div>
            {refusal.map(|reason| view! {
                <p class="users-detail-error" role="alert">{reason}</p>
            })}
            <div class="users-detail-actions">
                <button
                    id="users-edit-labels-button"
                    class="users-edit-labels-button"
                    type="button"
                    disabled=move || tx_active.get()
                    on:click=move |_| {
                        let target = LabelTarget::new(
                            None,
                            EntityLabelTarget::Administrative(
                                AdministrativeLabelTarget::User(edit_labels_user.clone()),
                            ),
                        )
                        .ok();
                        open_labels.run(LabelOpening {
                            scope: active_domain.get_untracked(),
                            target,
                            return_focus: "users-edit-labels-button".to_string(),
                        });
                    }
                >
                    "Edit labels"
                </button>
                <button
                    class="users-action-password"
                    type="button"
                    disabled=move || tx_active.get() || action_pending.get()
                    on:click=move |_| {
                        users.begin_action(pw_user.clone(), UsersActionKind::ChangePassword);
                    }
                >
                    "Change password"
                </button>
                {match status {
                    UserAccessStatus::Enabled => view! {
                        <button
                            class="users-action-disable"
                            type="button"
                            disabled=move || {
                                tx_active.get() || action_pending.get() || is_self_selected.get()
                            }
                            on:click=move |_| {
                                users.begin_action(access_user.clone(), UsersActionKind::Disable);
                            }
                        >
                            "Disable login"
                        </button>
                    }
                    .into_any(),
                    UserAccessStatus::Disabled => view! {
                        <button
                            class="users-action-enable"
                            type="button"
                            disabled=move || tx_active.get() || action_pending.get()
                            on:click=move |_| {
                                users.begin_action(access_user.clone(), UsersActionKind::Enable);
                            }
                        >
                            "Enable login"
                        </button>
                    }
                    .into_any(),
                }}
                <button
                    class="users-action-delete"
                    type="button"
                    disabled=move || {
                        tx_active.get() || action_pending.get() || is_self_selected.get()
                    }
                    on:click=move |_| {
                        users.begin_action(delete_user.clone(), UsersActionKind::Delete);
                    }
                >
                    "Delete permanently"
                </button>
            </div>
            <Show when=move || is_self_selected.get() fallback=|| ()>
                <p class="users-self-protection-note">
                    "You cannot disable or delete your own active login. Sign in as another \
                     enabled user to suspend or remove this account; the server enforces this \
                     rule too."
                </p>
            </Show>
            <div class="users-detail-section">
                <span class="users-section-label">"LABELS"</span>
                <div class="users-detail-labels">
                    {if label_entries.is_empty() {
                        view! { <span class="users-empty-muted">"No labels"</span> }.into_any()
                    } else {
                        view! {
                            <ul class="users-labels-list">
                                {label_entries
                                    .into_iter()
                                    .map(|(key, value)| {
                                        view! {
                                            <li class="users-label-item">
                                                <span class="users-label-key">{key}</span>
                                                <span class="users-label-sep">"="</span>
                                                <span class="users-label-value">{value}</span>
                                            </li>
                                        }
                                    })
                                    .collect::<Vec<_>>()}
                            </ul>
                        }
                        .into_any()
                    }}
                </div>
            </div>
            <div class="users-detail-section">
                <span class="users-section-label">"CREATION TEMPLATE (REDACTED)"</span>
                <pre class="users-create-template">
                    {template_text.unwrap_or_else(|| "Loading creation template…".to_string())}
                </pre>
            </div>
        </div>
    }
}

#[component]
fn UsersActionDrawer(
    users: UsersSignals,
    tx_active: Signal<bool>,
    request_tx: RwSignal<Option<RequestSender>>,
    terminal_lines: RwSignal<TermLineHistory>,
    transaction_status: RwSignal<Option<TransactionStatus>>,
) -> impl IntoView {
    let pending =
        Signal::derive(move || users.action_progress.with(UsersActionProgress::is_pending));
    // Memoize only (target, kind) so typing into the password field never remounts the form.
    let active_header = Memo::new(move |_| {
        users.action_draft.with(|slot| {
            slot.as_ref()
                .map(|draft| (draft.target.clone(), draft.kind))
        })
    });
    let on_submit = move |event: ev::SubmitEvent| {
        event.prevent_default();
        users.submit_active_action(request_tx, terminal_lines, transaction_status);
    };

    view! {
        {move || {
            let Some((target, kind)) = active_header.get() else {
                return ().into_any();
            };
            let current = users.current_user.get();
            let draft = UsersActionDraft::new(target, kind);
            let impact = draft.impact(current.as_ref());
            let preview = draft.masked_preview().unwrap_or_default();
            let is_password = kind == UsersActionKind::ChangePassword;
            let is_destructive =
                matches!(kind, UsersActionKind::Disable | UsersActionKind::Delete);
            let confirm_class = if is_destructive {
                "users-action-confirm danger"
            } else {
                "users-action-confirm"
            };
            view! {
                <form class="users-action-panel" on:submit=on_submit>
                    <div class="users-action-heading">
                        <strong>{impact.heading}</strong>
                        <span class="users-action-target">
                            {format!("Target account: {}", impact.target.as_str())}
                        </span>
                    </div>
                    <div class="users-action-impact">
                        <p>{impact.session_impact}</p>
                        {impact.permanence_note.map(|note| view! { <p>{note}</p> })}
                    </div>
                    {if is_password {
                        Some(view! {
                            <label class="users-field">
                                <span>"New password"</span>
                                <input
                                    class="users-password-input"
                                    type="password"
                                    autocomplete="new-password"
                                    disabled=move || pending.get() || tx_active.get()
                                    prop:value=move || {
                                        users.action_draft.with(|slot| match slot {
                                            Some(draft) => draft.password.clone(),
                                            None => String::new(),
                                        })
                                    }
                                    on:input=move |event| {
                                        let value = event_target_input(&event).value();
                                        users.action_draft.update(|slot| {
                                            if let Some(draft) = slot.as_mut() {
                                                draft.password = value;
                                            }
                                        });
                                        users.action_validation.set(None);
                                    }
                                />
                            </label>
                        })
                    } else {
                        None
                    }}
                    <pre class="users-action-preview">{preview}</pre>
                    <Show when=move || users.action_validation.get().is_some() fallback=|| ()>
                        <p class="users-validation" role="alert">
                            {move || users.action_validation.get().unwrap_or_default()}
                        </p>
                    </Show>
                    <div class="users-action-buttons">
                        <button
                            class=confirm_class
                            type="submit"
                            disabled=move || pending.get() || tx_active.get()
                        >
                            {kind.confirm_label()}
                        </button>
                        <button
                            class="users-action-cancel"
                            type="button"
                            disabled=move || pending.get()
                            on:click=move |_| users.cancel_action()
                        >
                            "Cancel"
                        </button>
                    </div>
                </form>
            }
            .into_any()
        }}
    }
}

#[component]
fn UsersProgressBanner(
    progress: RwSignal<UsersActionProgress>,
    feedback_class: &'static str,
) -> impl IntoView {
    view! {
        {move || match progress.get() {
            UsersActionProgress::Idle => ().into_any(),
            UsersActionProgress::Submitting { reference } => view! {
                <div class=format!("{feedback_class} users-feedback-pending") role="status">
                    <span>"Submitting command…"</span>
                    <span class="users-action-reference-wrap">
                        "Execution reference: "
                        <code class="users-action-reference">{reference.as_str().to_string()}</code>
                    </span>
                </div>
            }
            .into_any(),
            UsersActionProgress::QueuedReconnect { reference } => view! {
                <div class=format!("{feedback_class} users-feedback-pending") role="status">
                    <span>"Queued until reconnect (will recover under original reference)…"</span>
                    <span class="users-action-reference-wrap">
                        "Execution reference: "
                        <code class="users-action-reference">{reference.as_str().to_string()}</code>
                    </span>
                </div>
            }
            .into_any(),
            UsersActionProgress::Uncertain { reference, detail } => view! {
                <div class=format!("{feedback_class} users-feedback-uncertain") role="status">
                    <span>{format!("Outcome uncertain ({detail}). Retrying under original reference…")}</span>
                    <span class="users-action-reference-wrap">
                        "Execution reference: "
                        <code class="users-action-reference">{reference.as_str().to_string()}</code>
                    </span>
                </div>
            }
            .into_any(),
            UsersActionProgress::Completed {
                reference,
                message,
                unchanged,
            } => {
                let prefix = if unchanged { "Unchanged: " } else { "" };
                view! {
                    <div class=format!("{feedback_class} users-feedback-ok") role="status">
                        <span>{format!("{prefix}{message}")}</span>
                        <span class="users-action-reference-wrap">
                            "Reference: "
                            <code class="users-action-reference">{reference.as_str().to_string()}</code>
                        </span>
                    </div>
                }
                .into_any()
            }
            UsersActionProgress::Failed { reference, message } => view! {
                <div class=format!("{feedback_class} users-feedback-error") role="alert">
                    <span>{message}</span>
                    <span class="users-action-reference-wrap">
                        "Reference: "
                        <code class="users-action-reference">{reference.as_str().to_string()}</code>
                    </span>
                </div>
            }
            .into_any(),
        }}
    }
}

fn status_badge_text(status: UserAccessStatus) -> &'static str {
    match status {
        UserAccessStatus::Enabled => "Enabled",
        UserAccessStatus::Disabled => "Disabled",
    }
}

fn status_badge_class(status: UserAccessStatus) -> &'static str {
    match status {
        UserAccessStatus::Enabled => "users-badge users-badge-enabled",
        UserAccessStatus::Disabled => "users-badge users-badge-disabled",
    }
}

fn event_target_select_value(event: &ev::Event) -> String {
    use web_sys::wasm_bindgen::JsCast as _;

    let Some(target) = event.target() else {
        return String::new();
    };
    match target.dyn_into::<web_sys::HtmlSelectElement>() {
        Ok(select) => select.value(),
        Err(_) => String::new(),
    }
}
