//! Public password checks through HTTP, WebSocket and the browser console.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Credential attempts through real listeners and a browser login.
//! - **Depends on.** Public HTTP/WebSocket clients and the scenario cluster.
//! - **Must not know.** Password derivation or stored credential representations.

use anyhow::Context as _;
use nervix_client_core::ClientError;
use nervix_client_wire::{
    ServerEvent, ServerMessage, SessionEndReason, SessionOpened,
    websocket::{ClientWebSocketCodec, WebSocketData},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{Message, client::IntoClientRequest as _},
};

use super::*;

const BASIC_CHALLENGE: &str = "Basic realm=\"Nervix\"";
const AUTHENTICATION_FAILURE: &str = "authentication failed";
const UNREAD_WINDOW_BYTES: u32 = 16 * 1024;

#[given(
    expr = "user {string} keeps a native session with a full reply queue on the leader with \
            password {string}"
)]
async fn keep_native_session_backpressured(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
) -> anyhow::Result<()> {
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let authorization = crate::common::cluster::basic_authorization_as(&user, &password);
    let mut blocked = world
        .fault_injection
        .observe_session_backpressure_on(crate::common::cluster::node_name(&leader));
    let peer = nervix_primitives::time::timeout(
        Duration::from_secs(30),
        crate::common::unread_session::UnreadSession::open_with_window(
            &uri,
            &authorization,
            UNREAD_WINDOW_BYTES,
        ),
    )
    .await
    .context("the unread native session did not open")??;
    let waiting = nervix_primitives::time::timeout(
        Duration::from_secs(30),
        blocked.wait_for(Option::is_some),
    )
    .await
    .context("the unread native session never filled the server's reply queue")??;
    assert!(waiting.is_some());
    world.credential_backpressure = Some(peer);
    Ok(())
}

#[then("the native session with a full reply queue ends because authentication was revoked")]
async fn backpressured_credential_ends(world: &mut ScenarioWorld) -> anyhow::Result<()> {
    let peer = world
        .credential_backpressure
        .take()
        .context("the scenario held a backpressured session")?;
    let ending =
        nervix_primitives::time::timeout(Duration::from_secs(30), peer.ending_after_drain())
            .await
            .context("the backpressured session did not end when it could read again")??;
    assert_eq!(ending, SessionEndReason::AuthenticationRevoked);
    Ok(())
}

pub(crate) struct HeldCredentialConsole {
    socket: WebSocketStream<MaybeTlsStream<nervix_primitives::net::TcpStream>>,
    codec: ClientWebSocketCodec,
}

#[given(expr = "user {string} keeps a console session open on the leader with password {string}")]
async fn keep_console_session(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
) -> anyhow::Result<()> {
    let leader = current_leader_node(world).await;
    let mut address = console_url(world, &leader, &user, &password)?;
    address.set_path("/console/ws");
    address
        .set_scheme("ws")
        .map_err(|()| anyhow::anyhow!("the console URL cannot select WebSocket"))?;
    let (mut socket, _) = tokio_tungstenite::connect_async(address.as_str()).await?;
    let opening = nervix_primitives::time::timeout(Duration::from_secs(30), socket.next())
        .await?
        .context("the console closed before its opening")??;
    let Message::Binary(opening) = opening else {
        anyhow::bail!("the console did not start with its binary opening");
    };
    let limits = SessionOpened::verify(opening.into())
        .map_err(|error| anyhow::anyhow!("{error:#}"))?
        .limits;
    let console = HeldCredentialConsole {
        socket,
        codec: ClientWebSocketCodec::new(limits),
    };
    world.credential_consoles.insert(user, console);
    Ok(())
}

#[then(expr = "the held console for user {string} ends because authentication was revoked")]
async fn held_console_ends(world: &mut ScenarioWorld, user: String) -> anyhow::Result<()> {
    let HeldCredentialConsole { mut socket, codec } = world
        .credential_consoles
        .remove(&user)
        .with_context(|| format!("no held console session for {user}"))?;
    nervix_primitives::time::timeout(Duration::from_secs(30), async {
        while let Some(message) = socket.next().await {
            nervix_primitives::task::consume_budget().await;
            let Message::Binary(payload) = message? else {
                continue;
            };
            let frame = codec
                .decode(WebSocketData::Binary(payload.into()))
                .map_err(|error| anyhow::anyhow!("{error:#}"))?;
            let message =
                ServerMessage::decode(&frame).map_err(|error| anyhow::anyhow!("{error:#}"))?;
            if let ServerMessage::Event(ServerEvent::SessionEnding(ending)) = message {
                assert_eq!(ending.reason, SessionEndReason::AuthenticationRevoked);
                return Ok(());
            }
        }
        anyhow::bail!("the console ended before it reported revoked authentication");
    })
    .await
    .context("the console stayed open after the credential change")?
}

#[given(expr = "user {string} keeps native sessions open on every node with password {string}")]
async fn keep_native_sessions(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
) -> anyhow::Result<()> {
    let authorization = crate::common::cluster::basic_authorization_as(&user, &password);
    let mut sessions = BTreeMap::new();
    for node in world.cluster().node_ids() {
        let uri = world.cluster().grpc_uri(&node)?;
        let session = crate::common::raw_session::open_session_as(&uri, "", &authorization)
            .await?
            .map_err(|status| anyhow::anyhow!("{user} could not sign in on {node}: {status}"))?;
        sessions.insert(node, session);
    }
    world.credential_sessions.insert(user, sessions);
    Ok(())
}

#[when(
    expr = "the held leader session for user {string} runs this command under reference {string}"
)]
async fn run_credential_command(
    world: &mut ScenarioWorld,
    user: String,
    alias: String,
    #[step] step: &Step,
) -> anyhow::Result<()> {
    let outcome = held_credential_command(world, &user, alias, docstring(step)).await?;
    assert!(
        outcome.succeeded(),
        "the credential command failed: {}",
        outcome.message
    );
    Ok(())
}

#[when(
    expr = "the held leader session for user {string} runs this command under reference {string} \
            and receives {string}"
)]
async fn refused_credential_command(
    world: &mut ScenarioWorld,
    user: String,
    alias: String,
    refusal: String,
    #[step] step: &Step,
) -> anyhow::Result<()> {
    use nervix_client_wire::{
        CommandDisposition, ExecutionReferenceConflict, PasswordProfileRefusal,
    };

    let outcome = held_credential_command(world, &user, alias, docstring(step)).await?;
    match refusal.as_str() {
        "password too short" => assert_eq!(
            outcome.disposition,
            CommandDisposition::PasswordProfileRefused(PasswordProfileRefusal::TooShort)
        ),
        "password too long" => assert_eq!(
            outcome.disposition,
            CommandDisposition::PasswordProfileRefused(PasswordProfileRefusal::TooLong)
        ),
        "user not found" => assert!(
            matches!(outcome.disposition, CommandDisposition::UserNotFound(name) if name.as_str() == "missing_user")
        ),
        "changed command" => assert_eq!(
            outcome.disposition,
            CommandDisposition::ExecutionReferenceConflict(ExecutionReferenceConflict::Content)
        ),
        "self target" => assert!(
            matches!(
                outcome.disposition,
                CommandDisposition::UserAccessSelfTarget(_)
            ),
            "expected UserAccessSelfTarget, got {:?}",
            outcome.disposition
        ),
        "last enabled" => assert_eq!(outcome.disposition, CommandDisposition::LastEnabledUser),
        "unchanged" => {
            assert_eq!(outcome.disposition, CommandDisposition::Unchanged);
            assert!(outcome.succeeded(), "Unchanged must count as succeeded");
        }
        _ => anyhow::bail!("unexpected credential refusal in scenario: {refusal}"),
    }
    Ok(())
}

#[when(
    expr = "the held leader session for user {string} loses the reply to this command under \
            reference {string}"
)]
async fn lose_credential_reply(
    world: &mut ScenarioWorld,
    user: String,
    alias: String,
    #[step] step: &Step,
) -> anyhow::Result<()> {
    let leader = current_leader_node(world).await;
    let node = crate::common::cluster::node_name(&leader);
    let reference = world
        .placeholders
        .entry(alias)
        .or_insert_with(fresh_execution_reference)
        .clone();
    let mut session = world
        .credential_sessions
        .get_mut(&user)
        .and_then(|sessions| sessions.remove(&leader))
        .with_context(|| format!("no held session for {user} on {leader}"))?;
    world
        .fault_injection
        .pause_command_response_delivery_on(node.clone());
    let sent = session
        .send_command_request_with_reference(docstring(step), &reference)
        .await;
    if let Err(error) = sent {
        world
            .fault_injection
            .release_command_response_delivery_pause(&node);
        return Err(error.into());
    }
    let paused = nervix_primitives::time::timeout(
        Duration::from_secs(30),
        world
            .fault_injection
            .wait_for_command_response_delivery_pause(&node),
    )
    .await;
    drop(session);
    world
        .fault_injection
        .release_command_response_delivery_pause(&node);
    paused.context("execution must finish before the reply is lost")
}

#[when(
    expr = "the held leader session for user {string} recovers this command under reference \
            {string}"
)]
async fn recover_credential_reply(
    world: &mut ScenarioWorld,
    user: String,
    alias: String,
    #[step] step: &Step,
) -> anyhow::Result<()> {
    let outcome = held_credential_command(world, &user, alias, docstring(step)).await?;
    assert!(outcome.succeeded(), "recovery failed: {}", outcome.message);
    assert_eq!(outcome.origin, nervix_client_wire::OutcomeOrigin::Recovered);
    Ok(())
}

async fn held_credential_command(
    world: &mut ScenarioWorld,
    user: &str,
    alias: String,
    query: &str,
) -> anyhow::Result<nervix_client_wire::CommandOutcome> {
    let leader = current_leader_node(world).await;
    let reference = world
        .placeholders
        .entry(alias)
        .or_insert_with(fresh_execution_reference)
        .clone();
    let session = world
        .credential_sessions
        .get_mut(user)
        .and_then(|sessions| sessions.get_mut(&leader))
        .with_context(|| format!("no held session for {user} on {leader}"))?;
    Ok(session
        .run_command_result_with_reference(query, &reference)
        .await?)
}

#[then(expr = "the held sessions for user {string} end with a session-ending notice")]
async fn held_native_sessions_end(world: &mut ScenarioWorld, user: String) -> anyhow::Result<()> {
    let sessions = world
        .credential_sessions
        .remove(&user)
        .with_context(|| format!("no held sessions for {user}"))?;
    for (node, mut session) in sessions {
        session
            .wait_until_ended(Duration::from_secs(30))
            .await
            .with_context(|| format!("the held session for {user} remained open on {node}"))?;
        assert_eq!(
            session.ending(),
            Some(&nervix_client_wire::SessionEndReason::AuthenticationRevoked),
            "expected a credential revocation on {node}"
        );
    }
    Ok(())
}

#[then(expr = "the held sessions for user {string} remain usable")]
async fn held_native_sessions_are_usable(
    world: &mut ScenarioWorld,
    user: String,
) -> anyhow::Result<()> {
    let sessions = world
        .credential_sessions
        .get_mut(&user)
        .with_context(|| format!("no held sessions for {user}"))?;
    for (node, session) in sessions {
        session
            .run_command("SHOW CLUSTER STATUS;")
            .await
            .with_context(|| format!("the held session for {user} failed on {node}"))?;
    }
    Ok(())
}

#[when(
    expr = "user {string} restores {string} as a replacement with password {string} and recovers \
            the result after signing in again"
)]
async fn recover_self_restore(
    world: &mut ScenarioWorld,
    user: String,
    file: String,
    password: String,
) -> anyhow::Result<()> {
    use nervix_models::{
        CommandExecutionReference, ExistingUserPolicy, Restore, RestoreLifecycle, RestoreMode,
        RestoreScope, RestoreState,
    };

    let archive = crate::backup::archive_path(world, &file);
    let restore = Restore {
        scope: RestoreScope::Cluster {
            existing_users: ExistingUserPolicy::Replace,
        },
        source: archive
            .to_str()
            .context("the archive path is Unicode")?
            .to_owned(),
        mode: RestoreMode::Apply,
        state: RestoreState::All,
        lifecycle: RestoreLifecycle::Stopped,
    };
    let reference = CommandExecutionReference::parse(fresh_execution_reference())
        .map_err(|error| anyhow::anyhow!("{error:#}"))?;
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options = client_connect_options(&uri)?.with_basic_auth(&user, &password);
    let original = Client::connect_with_options(&uri, None, options.clone())
        .await
        .map_err(|error| anyhow::anyhow!("the original sign-in failed: {error:#}"))?;
    let Err(uncertain) = original
        .restore_with_reference(&restore, &reference, |_| {})
        .await
    else {
        anyhow::bail!("the restore should end its own sign-in before delivering its outcome");
    };
    assert!(
        matches!(uncertain.current_context(), ClientError::UncertainCommand { reference: original } if original == &reference),
        "the ended restore must keep its execution reference: {uncertain:#}"
    );
    assert!(uncertain.frames().any(|frame| matches!(
        frame.downcast_ref::<ClientError>(),
        Some(ClientError::AuthenticationRevoked)
    )));

    let fresh = Client::connect_with_options(&uri, None, options)
        .await
        .map_err(|error| anyhow::anyhow!("the fresh sign-in failed: {error:#}"))?;
    let recovered = fresh
        .restore_with_reference(&restore, &reference, |_| {})
        .await
        .map_err(|error| {
            anyhow::anyhow!("the fresh sign-in could not recover the restore: {error:#}")
        })?;
    assert_eq!(
        recovered.origin,
        Some(nervix_client_wire::OutcomeOrigin::Recovered)
    );
    assert_eq!(recovered.execution_reference, Some(reference));
    assert!(
        recovered.succeeded(),
        "the retained restore failed: {}",
        recovered.message
    );
    Ok(())
}

fn console_url(
    world: &ScenarioWorld,
    node: &str,
    user: &str,
    password: &str,
) -> anyhow::Result<url::Url> {
    let address = world.cluster().web_console_url(node)?;
    let mut address = url::Url::parse(&address)?;
    address.set_query(None);
    let token = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{password}"));
    address.query_pairs_mut().append_pair("auth", &token);
    Ok(address)
}

#[then(expr = "user {string} with password {string} is {word} by the HTTP and WebSocket listeners")]
async fn listeners_judge_credentials(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
    judgment: String,
) -> anyhow::Result<()> {
    let accepted = match judgment.as_str() {
        "accepted" => true,
        "refused" => false,
        _ => panic!("expected accepted or refused"),
    };
    let client = reqwest::Client::new();
    for node in world.cluster().node_ids() {
        judge_listener_credentials(world, &client, &node, &user, &password, accepted).await?;
    }
    Ok(())
}

async fn judge_listener_credentials(
    world: &ScenarioWorld,
    client: &reqwest::Client,
    node: &str,
    user: &str,
    password: &str,
    accepted: bool,
) -> anyhow::Result<()> {
    let mut address = console_url(world, node, user, password)?;
    address.set_path("/console/auth");
    let response = client
        .get(address.clone())
        .basic_auth(user, Some(password))
        .send()
        .await?;
    let expected = if accepted {
        reqwest::StatusCode::NO_CONTENT
    } else {
        reqwest::StatusCode::UNAUTHORIZED
    };
    assert_eq!(response.status(), expected, "HTTP on {node}");
    if !accepted {
        assert_eq!(response.text().await?, AUTHENTICATION_FAILURE);
    }
    address.set_path("/console/ws");
    address
        .set_scheme("ws")
        .map_err(|()| anyhow::anyhow!("the console URL cannot select WebSocket"))?;
    let request = address.as_str().into_client_request()?;
    match tokio_tungstenite::connect_async(request).await {
        Ok((mut socket, _)) => {
            assert!(accepted, "wrong credentials must not upgrade");
            socket.close(None).await?;
        }
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
            assert!(!accepted, "valid credentials must upgrade");
            assert_eq!(response.status(), http::StatusCode::UNAUTHORIZED);
            assert_eq!(
                response.headers().get(http::header::WWW_AUTHENTICATE),
                Some(&http::HeaderValue::from_static(BASIC_CHALLENGE))
            );
        }
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

async fn expect_native_sign_in_refusal(
    world: &ScenarioWorld,
    node: &str,
    user: &str,
    password: &str,
) -> anyhow::Result<()> {
    let uri = world.cluster().grpc_uri(node)?;
    let options = client_connect_options(&uri)?.with_basic_auth(user, password);
    let Err(error) =
        Client::connect_with_options(&uri, client_domain(&world.domain), options).await
    else {
        anyhow::bail!("sign-in must be refused on {node}");
    };
    let ClientError::StartSession(status) = error.current_context() else {
        anyhow::bail!("expected a session sign-in refusal on {node}, received {error:#}");
    };
    assert_eq!(
        status.code(),
        tonic::Code::Unauthenticated,
        "native on {node}"
    );
    assert_eq!(status.message(), AUTHENTICATION_FAILURE);
    Ok(())
}

#[then(
    expr = "user {string} and missing user {string} are refused alike with password {string} on \
            every node"
)]
async fn every_node_refuses_accounts_alike(
    world: &mut ScenarioWorld,
    known: String,
    missing: String,
    password: String,
) -> anyhow::Result<()> {
    let client = reqwest::Client::new();
    for node in world.cluster().node_ids() {
        for user in [&known, &missing] {
            expect_native_sign_in_refusal(world, &node, user, &password).await?;
            judge_listener_credentials(world, &client, &node, user, &password, false).await?;
        }
    }
    Ok(())
}

#[when(expr = "the web console is opened as user {string} with password {string}")]
async fn console_authenticates_user(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
) -> anyhow::Result<()> {
    close_browser(world).await;
    let leader = current_leader_node(world).await;
    let address = console_url(world, &leader, &user, &password)?;
    open_web_console_page(world, address.as_str())
        .await
        .map_err(anyhow::Error::msg)?;
    Ok(())
}

/// Checks that `haystack` never contains `secret_marker`, reporting only `location` on failure so
/// synthetic secret markers never appear in failure output.
fn assert_no_secret_leak(haystack: &str, secret_marker: &str, location: &str) {
    assert!(
        !haystack.contains(secret_marker),
        "secret marker leaked in {location}"
    );
}

#[then(expr = "the CLI REPL history file contains {string}")]
fn cli_repl_history_contains(world: &mut ScenarioWorld, expected: String) -> anyhow::Result<()> {
    let expected = expand_placeholders(world, &expected);
    let terminal = world
        .cli_terminal
        .as_ref()
        .verified("a preceding step started the CLI REPL");
    let path = terminal.working_directory().join(".nervix_client_history");
    let contents = std::fs::read_to_string(&path).map_err(|error| {
        anyhow::anyhow!("cannot read CLI history file {}: {error}", path.display())
    })?;
    assert!(
        contents.contains(&expected),
        "CLI history file did not contain expected non-secret entry {expected:?}"
    );
    Ok(())
}

#[then(expr = "the CLI REPL history file keeps secret marker {string} private")]
fn cli_repl_history_keeps_secret_private(
    world: &mut ScenarioWorld,
    secret_marker: String,
) -> anyhow::Result<()> {
    let terminal = world
        .cli_terminal
        .as_ref()
        .verified("a preceding step started the CLI REPL");
    let path = terminal.working_directory().join(".nervix_client_history");
    if path.exists() {
        let contents = std::fs::read_to_string(&path).map_err(|error| {
            anyhow::anyhow!("cannot read CLI history file {}: {error}", path.display())
        })?;
        assert_no_secret_leak(
            &contents,
            &secret_marker,
            "CLI history file .nervix_client_history",
        );
    }
    Ok(())
}

#[when(expr = "the CLI runs password-checked command {string} on node {string}")]
async fn cli_runs_password_checked_command(
    world: &mut ScenarioWorld,
    command: String,
    node: String,
) -> anyhow::Result<()> {
    let command = expand_placeholders(world, &command);
    let node = expand_placeholders(world, &node);
    let grpc_uri = world.cluster().grpc_uri(&node)?;
    let mut process = tokio::process::Command::new(scenario_cli_binary());
    process
        .args([
            "--server",
            &grpc_uri,
            "--domain",
            &world.domain,
            "--username",
            TEST_AUTH_USERNAME,
            "--password",
            TEST_AUTH_PASSWORD,
            "--command",
            &command,
        ])
        .stdin(Stdio::null())
        .kill_on_drop(true);
    let output = nervix_primitives::time::timeout(Duration::from_secs(60), process.output())
        .await
        .map_err(|_| anyhow::anyhow!("nervix-cli --command timed out"))??;
    world.last_cli_output = Some(output);
    Ok(())
}

#[when(expr = "the CLI suggests password-checked input {string} on node {string}")]
async fn cli_suggests_password_checked_input(
    world: &mut ScenarioWorld,
    input: String,
    node: String,
) -> anyhow::Result<()> {
    let input = expand_placeholders(world, &input);
    let node = expand_placeholders(world, &node);
    let grpc_uri = world.cluster().grpc_uri(&node)?;
    let mut process = tokio::process::Command::new(scenario_cli_binary());
    process
        .args([
            "--server",
            &grpc_uri,
            "--domain",
            &world.domain,
            "--username",
            TEST_AUTH_USERNAME,
            "--password",
            TEST_AUTH_PASSWORD,
            "--suggest",
            &input,
        ])
        .stdin(Stdio::null())
        .kill_on_drop(true);
    let output = nervix_primitives::time::timeout(Duration::from_secs(60), process.output())
        .await
        .map_err(|_| anyhow::anyhow!("nervix-cli --suggest timed out"))??;
    world.last_cli_output = Some(output);
    Ok(())
}

#[then(expr = "the last CLI output reports {string} and keeps secret marker {string} private")]
fn last_cli_output_reports_and_keeps_secret_private(
    world: &mut ScenarioWorld,
    expected: String,
    secret_marker: String,
) {
    let output = world
        .last_cli_output
        .as_ref()
        .verified("a preceding step ran nervix-cli");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_no_secret_leak(&stdout, &secret_marker, "CLI stdout");
    assert_no_secret_leak(&stderr, &secret_marker, "CLI stderr");
    assert!(
        stdout.contains(&expected) || stderr.contains(&expected),
        "CLI output did not report expected diagnostic {expected:?}"
    );
}

#[then(expr = "the last CLI output keeps secret marker {string} private")]
fn last_cli_output_keeps_secret_private(world: &mut ScenarioWorld, secret_marker: String) {
    let output = world
        .last_cli_output
        .as_ref()
        .verified("a preceding step ran nervix-cli");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_no_secret_leak(&stdout, &secret_marker, "CLI stdout");
    assert_no_secret_leak(&stderr, &secret_marker, "CLI stderr");
}

#[when(expr = "the web console REPL submits {string}")]
async fn web_console_repl_submits(
    world: &mut ScenarioWorld,
    command: String,
) -> anyhow::Result<()> {
    let command = expand_placeholders(world, &command);
    let page = world
        .browser_page
        .as_ref()
        .verified("a preceding step opened the web console");
    let input = page.locator(".prompt-row input");
    input.fill(&command, None).await?;
    input.press("Enter", None).await?;
    Ok(())
}

#[then(
    expr = "the web console keeps secret marker {string} private across terminal, recall, and \
            storage"
)]
async fn web_console_keeps_secret_private(
    world: &mut ScenarioWorld,
    secret_marker: String,
) -> anyhow::Result<()> {
    let page = world
        .browser_page
        .as_ref()
        .verified("a preceding step opened the web console");
    let terminal_text = page.locator(".terminal").inner_text().await?;
    assert_no_secret_leak(&terminal_text, &secret_marker, "web console terminal");

    let input = page.locator(".prompt-row input");
    let current_input: String = input.evaluate::<String>("el => el.value", ()).await?;
    assert_no_secret_leak(&current_input, &secret_marker, "web console REPL input");

    // Walk ArrowUp through REPL history and ensure no recalled entry reveals the secret marker.
    for step_index in 0..6 {
        input.press("ArrowUp", None).await?;
        let recalled: String = input.evaluate::<String>("el => el.value", ()).await?;
        assert_no_secret_leak(
            &recalled,
            &secret_marker,
            &format!("web console REPL ArrowUp recall step {step_index}"),
        );
    }

    let session_dump: String = page
        .evaluate::<String>(
            "() => JSON.stringify(Object.entries(window.sessionStorage))",
            (),
        )
        .await?;
    assert_no_secret_leak(&session_dump, &secret_marker, "web console sessionStorage");

    let local_dump: String = page
        .evaluate::<String>(
            "() => JSON.stringify(Object.entries(window.localStorage))",
            (),
        )
        .await?;
    assert_no_secret_leak(&local_dump, &secret_marker, "web console localStorage");
    Ok(())
}

#[then(
    expr = "retrying CREATE USER {string} with password {string} joins its execution while \
            password {string} conflicts"
)]
async fn retrying_create_user_joins_and_different_password_conflicts(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
    different_password: String,
) -> anyhow::Result<()> {
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options =
        client_connect_options(&uri)?.with_basic_auth(TEST_AUTH_USERNAME, TEST_AUTH_PASSWORD);
    let client = Client::connect_with_options(&uri, client_domain(&world.domain), options)
        .await
        .map_err(|error| anyhow::anyhow!("cannot connect to leader: {error:#}"))?;

    let original_query = format!("CREATE USER {user} WITH PASSWORD '{password}';");
    let handle = client.prepare_execution(original_query.clone()).await;
    let reference = handle.reference().clone();

    let first = client
        .execute_prepared(&handle)
        .await
        .map_err(|error| anyhow::anyhow!("first CREATE USER failed: {error:#}"))?;
    assert!(
        first.succeeded(),
        "first CREATE USER must succeed, got {:?}",
        first.disposition
    );

    let repeat_handle = client
        .prepare_execution(original_query)
        .await
        .with_reference(reference.clone());
    let repeat = client
        .execute_prepared(&repeat_handle)
        .await
        .map_err(|error| anyhow::anyhow!("repeated CREATE USER failed: {error:#}"))?;
    assert!(
        repeat.succeeded(),
        "repeating the same CREATE USER on the same execution reference must join it, got {:?}",
        repeat.disposition
    );

    let conflict_handle = client
        .prepare_execution(format!(
            "CREATE USER {user} WITH PASSWORD '{different_password}';"
        ))
        .await
        .with_reference(reference);
    let conflict = client
        .execute_prepared(&conflict_handle)
        .await
        .map_err(|error| anyhow::anyhow!("conflicting retry call failed: {error:#}"))?;
    assert!(
        matches!(
            conflict.disposition,
            nervix_client_core::CommandDisposition::ExecutionReferenceConflict(_)
        ),
        "a different password on the same execution reference must conflict, got {:?}",
        conflict.disposition
    );
    Ok(())
}

#[when(expr = "users {string} and {string} concurrently try to disable each other on the leader")]
async fn concurrent_mutual_disable_on_leader(
    world: &mut ScenarioWorld,
    first: String,
    second: String,
) -> anyhow::Result<()> {
    let leader = current_leader_node(world).await;
    let first_session = world
        .credential_sessions
        .get_mut(&first)
        .and_then(|sessions| sessions.remove(&leader))
        .with_context(|| format!("no held leader session for {first}"))?;
    let second_session = world
        .credential_sessions
        .get_mut(&second)
        .and_then(|sessions| sessions.remove(&leader))
        .with_context(|| format!("no held leader session for {second}"))?;
    let first_ref = fresh_execution_reference();
    let second_ref = fresh_execution_reference();
    let first_query = format!("ALTER USER {second} DISABLE;");
    let second_query = format!("ALTER USER {first} DISABLE;");

    let run_one = |mut session: crate::common::raw_session::TestSession,
                   query: String,
                   reference: String| async move {
        let _ = nervix_primitives::time::timeout(
            Duration::from_secs(30),
            session.run_command_result_with_reference(&query, &reference),
        )
        .await;
    };
    let ((), ()) = tokio::join!(
        run_one(first_session, first_query, first_ref),
        run_one(second_session, second_query, second_ref),
    );
    Ok(())
}

#[then(
    expr = "at least one of {string} with password {string} or {string} with password {string} \
            remains enabled and can administer the cluster"
)]
async fn at_least_one_admin_remains_enabled(
    world: &mut ScenarioWorld,
    first: String,
    first_password: String,
    second: String,
    second_password: String,
) -> anyhow::Result<()> {
    let first_node = world
        .cluster()
        .node_ids()
        .into_iter()
        .next()
        .context("cluster has no nodes")?;
    let uri = world.cluster().grpc_uri(&first_node)?;
    let mut survivors = Vec::new();
    for (user, password) in [(&first, &first_password), (&second, &second_password)] {
        let options = client_connect_options(&uri)?.with_basic_auth(user, password);
        if let Ok(client) = Client::connect_with_options(&uri, None, options).await {
            let outcome = client
                .execute("SHOW USERS;")
                .await
                .map_err(|error| anyhow::anyhow!("SHOW USERS failed for {user}: {error:#}"))?;
            assert!(
                outcome.succeeded(),
                "surviving admin {user} must administer cluster without a selected domain: {}",
                outcome.message
            );
            survivors.push(user.clone());
        }
    }
    assert!(
        !survivors.is_empty(),
        "at least one of {first} or {second} must remain enabled after concurrent mutual disable"
    );
    Ok(())
}

#[when(
    expr = "user {string} with password {string} restores {string} with policy {string} and mode \
            {string} and receives {string}"
)]
async fn user_restores_with_expected_disposition(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
    file: String,
    policy: String,
    mode: String,
    expected: String,
) -> anyhow::Result<()> {
    use nervix_client_core::CommandDisposition;
    use nervix_models::{
        ExistingUserPolicy, Restore, RestoreLifecycle, RestoreMode, RestoreScope, RestoreState,
    };

    let existing_users = match policy.as_str() {
        "fail" => ExistingUserPolicy::Fail,
        "skip" => ExistingUserPolicy::Skip,
        "replace" => ExistingUserPolicy::Replace,
        other => anyhow::bail!("unknown restore user policy: {other}"),
    };
    let restore_mode = match mode.as_str() {
        "dry-run" => RestoreMode::DryRun,
        "apply" => RestoreMode::Apply,
        other => anyhow::bail!("unknown restore mode: {other}"),
    };
    let archive = crate::backup::archive_path(world, &file);
    let restore = Restore {
        scope: RestoreScope::Cluster { existing_users },
        source: archive
            .to_str()
            .context("the archive path is Unicode")?
            .to_owned(),
        mode: restore_mode,
        state: RestoreState::All,
        lifecycle: RestoreLifecycle::Stopped,
    };
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options = client_connect_options(&uri)?.with_basic_auth(&user, &password);
    let client = Client::connect_with_options(&uri, None, options)
        .await
        .map_err(|error| anyhow::anyhow!("{user} sign-in failed: {error:#}"))?;
    let outcome = client
        .restore(&restore, |_| {})
        .await
        .map_err(|error| anyhow::anyhow!("restore call failed: {error:#}"))?;
    match expected.as_str() {
        "completed" => assert!(
            outcome.succeeded(),
            "expected restore to succeed, got {:?}: {}",
            outcome.disposition,
            outcome.message
        ),
        "failed" => assert_eq!(
            outcome.disposition,
            CommandDisposition::Failed,
            "expected Failed, got {:?}: {}",
            outcome.disposition,
            outcome.message
        ),
        "self target" => assert!(
            matches!(outcome.disposition, CommandDisposition::UserAccessSelfTarget(ref name) if name.as_str() == user),
            "expected UserAccessSelfTarget({user}), got {:?}: {}",
            outcome.disposition,
            outcome.message
        ),
        "last enabled" => assert_eq!(
            outcome.disposition,
            CommandDisposition::LastEnabledUser,
            "expected LastEnabledUser, got {:?}: {}",
            outcome.disposition,
            outcome.message
        ),
        other => anyhow::bail!("unknown expected restore disposition: {other}"),
    }
    Ok(())
}

#[when(
    expr = "user {string} with password {string} opens a held transaction on domain {string} and \
            records its id as {string}"
)]
async fn user_opens_held_transaction(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
    domain: String,
    alias: String,
) -> anyhow::Result<()> {
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options = client_connect_options(&uri)?.with_basic_auth(&user, &password);
    let domain_name = nervix_models::DomainName::parse(&domain)
        .map_err(|error| anyhow::anyhow!("invalid domain {domain}: {error:#}"))?;
    let client = Client::connect_with_options(&uri, Some(domain_name), options)
        .await
        .map_err(|error| anyhow::anyhow!("{user} sign-in failed: {error:#}"))?;
    let outcome = client
        .execute("BEGIN;")
        .await
        .map_err(|error| anyhow::anyhow!("BEGIN failed: {error:#}"))?;
    assert!(outcome.succeeded(), "BEGIN failed: {}", outcome.message);
    let tx_id = outcome
        .transaction
        .as_ref()
        .context("BEGIN did not return a transaction status")?
        .transaction_id()
        .to_string();
    world
        .transaction_clients
        .insert(format!("user_access_tx_{alias}"), client);
    world.placeholders.insert(alias, tx_id);
    Ok(())
}

#[then(
    expr = "user {string} with password {string} can attach and revert transaction {string} on \
            domain {string}"
)]
async fn user_attaches_and_reverts_transaction(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
    tx_placeholder: String,
    domain: String,
) -> anyhow::Result<()> {
    let tx_id = expand_placeholders(world, &tx_placeholder);
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options = client_connect_options(&uri)?.with_basic_auth(&user, &password);
    let domain_name = nervix_models::DomainName::parse(&domain)
        .map_err(|error| anyhow::anyhow!("invalid domain {domain}: {error:#}"))?;
    let client = Client::connect_with_options(&uri, Some(domain_name), options)
        .await
        .map_err(|error| anyhow::anyhow!("{user} sign-in failed: {error:#}"))?;
    let attach = client
        .attach_transaction(&tx_id)
        .await
        .map_err(|error| anyhow::anyhow!("ATTACH TRANSACTION failed: {error:#}"))?;
    assert!(
        attach.succeeded(),
        "ATTACH TRANSACTION failed for {tx_id}: {} ({:?})",
        attach.message,
        attach.disposition
    );
    let revert = client
        .execute("REVERT;")
        .await
        .map_err(|error| anyhow::anyhow!("REVERT failed: {error:#}"))?;
    assert!(revert.succeeded(), "REVERT failed: {}", revert.message);
    Ok(())
}

#[then(
    expr = "the user directory, description, and create declaration report user {string} as \
            {string}"
)]
async fn user_inspections_report_status(
    world: &mut ScenarioWorld,
    target: String,
    expected_status: String,
) -> anyhow::Result<()> {
    let expected = match expected_status.as_str() {
        "enabled" => nervix_models::UserAccessStatus::Enabled,
        "disabled" => nervix_models::UserAccessStatus::Disabled,
        other => anyhow::bail!("unknown expected status: {other}"),
    };
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options =
        client_connect_options(&uri)?.with_basic_auth(TEST_AUTH_USERNAME, TEST_AUTH_PASSWORD);
    let client = Client::connect_with_options(&uri, None, options)
        .await
        .map_err(|error| anyhow::anyhow!("leader sign-in failed: {error:#}"))?;

    let dir = client
        .execute("SHOW USERS;")
        .await
        .map_err(|error| anyhow::anyhow!("SHOW USERS failed: {error:#}"))?;
    let Some(nervix_models::UserInspection::Directory(page)) = dir.user_inspection.as_deref()
    else {
        anyhow::bail!("SHOW USERS returned no directory inspection");
    };
    let entry = page
        .users()
        .iter()
        .find(|entry| entry.name.as_str() == target)
        .with_context(|| format!("SHOW USERS did not list {target}"))?;
    assert_eq!(entry.status, expected, "SHOW USERS status for {target}");

    let desc = client
        .execute(&format!("DESCRIBE USER {target};"))
        .await
        .map_err(|error| anyhow::anyhow!("DESCRIBE USER failed: {error:#}"))?;
    let Some(nervix_models::UserInspection::Description(description)) =
        desc.user_inspection.as_deref()
    else {
        anyhow::bail!("DESCRIBE USER returned no description");
    };
    assert_eq!(
        description.status(),
        expected,
        "DESCRIBE USER status for {target}"
    );

    let show_create = client
        .execute(&format!("SHOW CREATE USER {target};"))
        .await
        .map_err(|error| anyhow::anyhow!("SHOW CREATE USER failed: {error:#}"))?;
    let Some(nervix_models::UserInspection::CreateDeclaration(created)) =
        show_create.user_inspection.as_deref()
    else {
        anyhow::bail!("SHOW CREATE USER returned no declaration");
    };
    assert_eq!(
        created.status(),
        expected,
        "SHOW CREATE USER status for {target}"
    );
    Ok(())
}

#[when(expr = "the cluster is restarted with status user {string} and password {string}")]
async fn cluster_is_restarted_with_status_user(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
) -> anyhow::Result<()> {
    world.forget_session_observations();
    let cluster = world.cluster_mut();
    cluster.set_status_authorization(&user, &password);
    cluster
        .restart()
        .await
        .context("failed to restart cluster with alternate status user")?;
    Ok(())
}

#[then(expr = "user {string} with password {string} sees user {string} absent from the directory")]
async fn user_sees_target_absent_from_directory(
    world: &mut ScenarioWorld,
    actor: String,
    password: String,
    target: String,
) -> anyhow::Result<()> {
    world
        .cluster_mut()
        .set_status_authorization(&actor, &password);
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options = client_connect_options(&uri)?.with_basic_auth(&actor, &password);
    let client = Client::connect_with_options(&uri, None, options)
        .await
        .map_err(|error| anyhow::anyhow!("{actor} sign-in failed: {error:#}"))?;
    let dir = client
        .execute("SHOW USERS;")
        .await
        .map_err(|error| anyhow::anyhow!("SHOW USERS failed: {error:#}"))?;
    let Some(nervix_models::UserInspection::Directory(page)) = dir.user_inspection.as_deref()
    else {
        anyhow::bail!("SHOW USERS returned no directory inspection");
    };
    assert!(
        page.users()
            .iter()
            .all(|entry| entry.name.as_str() != target),
        "expected {target} to be absent from SHOW USERS, got {:?}",
        page.users()
    );
    let desc = client
        .execute(&format!("DESCRIBE USER {target};"))
        .await
        .map_err(|error| anyhow::anyhow!("DESCRIBE USER failed: {error:#}"))?;
    assert!(
        matches!(
            desc.user_inspection.as_deref(),
            Some(nervix_models::UserInspection::Refused(refused))
                if refused.reason == nervix_models::UserInspectionRefusal::UserNotFound
        ),
        "expected DESCRIBE USER {target} to return UserNotFound, got {:?} ({:?}): {}",
        desc.disposition,
        desc.user_inspection,
        desc.message
    );
    Ok(())
}

#[when(expr = "users {string} and {string} concurrently try to delete each other on the leader")]
async fn concurrent_mutual_delete_on_leader(
    world: &mut ScenarioWorld,
    first: String,
    second: String,
) -> anyhow::Result<()> {
    let leader = current_leader_node(world).await;
    let first_session = world
        .credential_sessions
        .get_mut(&first)
        .and_then(|sessions| sessions.remove(&leader))
        .with_context(|| format!("no held leader session for {first}"))?;
    let second_session = world
        .credential_sessions
        .get_mut(&second)
        .and_then(|sessions| sessions.remove(&leader))
        .with_context(|| format!("no held leader session for {second}"))?;
    let first_ref = fresh_execution_reference();
    let second_ref = fresh_execution_reference();
    let first_query = format!("DELETE USER {second};");
    let second_query = format!("DELETE USER {first};");

    let run_one = |mut session: crate::common::raw_session::TestSession,
                   query: String,
                   reference: String| async move {
        let _ = nervix_primitives::time::timeout(
            Duration::from_secs(30),
            session.run_command_result_with_reference(&query, &reference),
        )
        .await;
    };
    let ((), ()) = tokio::join!(
        run_one(first_session, first_query, first_ref),
        run_one(second_session, second_query, second_ref),
    );
    Ok(())
}

#[when(
    expr = "user {string} with password {string} runs a tracked command and records its reference \
            as {string}"
)]
async fn user_runs_tracked_command(
    world: &mut ScenarioWorld,
    step: &cucumber::gherkin::Step,
    user: String,
    password: String,
    alias: String,
) -> anyhow::Result<()> {
    let query = step
        .docstring
        .as_deref()
        .context("tracked command requires a docstring")?
        .trim()
        .to_string();
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options = client_connect_options(&uri)?.with_basic_auth(&user, &password);
    let client = Client::connect_with_options(&uri, None, options)
        .await
        .map_err(|error| anyhow::anyhow!("{user} sign-in failed: {error:#}"))?;
    let handle = client.prepare_execution(query).await;
    let reference = handle.reference().to_string();
    let outcome = client
        .execute_prepared(&handle)
        .await
        .map_err(|error| anyhow::anyhow!("tracked command failed: {error:#}"))?;
    assert!(
        outcome.succeeded(),
        "tracked command must succeed, got {:?}: {}",
        outcome.disposition,
        outcome.message
    );
    world.placeholders.insert(alias, reference);
    Ok(())
}

#[when(
    expr = "user {string} with password {string} backs up {string} and records its reference as \
            {string}"
)]
async fn user_backs_up_and_records_reference(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
    target: String,
    alias: String,
) -> anyhow::Result<()> {
    let query = format!("BACKUP {target} TO 'retained-backup.nvxb';");
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let authorization = crate::common::cluster::basic_authorization_as(&user, &password);
    let mut session = crate::common::raw_session::open_session_as(&uri, "", &authorization)
        .await?
        .map_err(|status| anyhow::anyhow!("{user} sign-in failed: {status}"))?;
    let reference = fresh_execution_reference();
    let outcome = session
        .run_command_result_with_reference(&query, &reference)
        .await
        .map_err(|error| anyhow::anyhow!("backup command failed: {error:#}"))?;
    assert!(
        outcome.succeeded(),
        "backup command must succeed, got {:?}: {}",
        outcome.disposition,
        outcome.message
    );
    let summary = outcome
        .backup
        .as_deref()
        .context("backup outcome did not carry a BackupArchiveSummary")?;
    world
        .placeholders
        .insert(format!("{alias}_summary"), serde_json::to_string(summary)?);
    world.placeholders.insert(alias, reference);
    Ok(())
}

#[when(
    expr = "user {string} with password {string} uploads resource {string} in domain {string} \
            with identity {string} and receives version {int}"
)]
#[then(
    expr = "user {string} with password {string} uploads resource {string} in domain {string} \
            with identity {string} and receives version {int}"
)]
async fn user_uploads_resource_with_identity(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
    resource: String,
    domain: String,
    identity: String,
    expected_version: u64,
) -> anyhow::Result<()> {
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options = client_connect_options(&uri)?.with_basic_auth(&user, &password);
    let domain_name = nervix_models::DomainName::parse(&domain)
        .map_err(|error| anyhow::anyhow!("invalid domain {domain}: {error:#}"))?;
    let client = Client::connect_with_options(&uri, Some(domain_name.clone()), options)
        .await
        .map_err(|error| anyhow::anyhow!("{user} sign-in failed: {error:#}"))?;
    let ensure_catalog = client
        .execute(&format!("CREATE IF NOT EXISTS RESOURCE {resource};"))
        .await
        .map_err(|error| anyhow::anyhow!("CREATE RESOURCE failed: {error:#}"))?;
    assert!(
        ensure_catalog.succeeded(),
        "CREATE RESOURCE failed: {:?}: {}",
        ensure_catalog.disposition,
        ensure_catalog.message
    );
    let upload_identity = nervix_models::ResourceUploadIdentity::parse(&identity)
        .map_err(|error| anyhow::anyhow!("invalid upload identity {identity}: {error:#}"))?;
    let staged = tempfile::tempdir()?;
    std::fs::write(
        staged.path().join("data.txt"),
        format!("payload-{expected_version}"),
    )?;
    let uploaded = client
        .upload_resource_from_directory_with_identity(
            &resource,
            staged.path(),
            domain_name,
            upload_identity,
            |_| {},
        )
        .await
        .map_err(|error| anyhow::anyhow!("upload failed: {error:#}"))?;
    assert!(
        uploaded.succeeded(),
        "upload must succeed, got {:?}: {}",
        uploaded.disposition,
        uploaded.message
    );
    let expected_fragment = format!("version {expected_version}");
    assert!(
        uploaded.message.contains(&expected_fragment),
        "expected upload message to contain {expected_fragment:?} for {user}/{identity}, got {:?}",
        uploaded.message
    );
    Ok(())
}

#[then(
    expr = "user {string} with password {string} cannot attach transaction {string} on domain \
            {string}"
)]
async fn user_cannot_attach_transaction(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
    tx_placeholder: String,
    domain: String,
) -> anyhow::Result<()> {
    let tx_id = expand_placeholders(world, &tx_placeholder);
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options = client_connect_options(&uri)?.with_basic_auth(&user, &password);
    let domain_name = nervix_models::DomainName::parse(&domain)
        .map_err(|error| anyhow::anyhow!("invalid domain {domain}: {error:#}"))?;
    let client = Client::connect_with_options(&uri, Some(domain_name), options)
        .await
        .map_err(|error| anyhow::anyhow!("{user} sign-in failed: {error:#}"))?;
    let attach = client
        .attach_transaction(&tx_id)
        .await
        .map_err(|error| anyhow::anyhow!("ATTACH TRANSACTION call failed: {error:#}"))?;
    assert!(
        !attach.succeeded(),
        "replacement user {user} must not attach former owner's transaction {tx_id}, got {:?}: {}",
        attach.disposition,
        attach.message
    );
    Ok(())
}

#[then(
    expr = "user {string} with password {string} gets an owner conflict retrying reference \
            {string}"
)]
async fn user_gets_owner_conflict_retrying_reference(
    world: &mut ScenarioWorld,
    step: &cucumber::gherkin::Step,
    user: String,
    password: String,
    ref_placeholder: String,
) -> anyhow::Result<()> {
    let reference = nervix_models::CommandExecutionReference::parse(&expand_placeholders(
        world,
        &ref_placeholder,
    ))
    .map_err(|error| anyhow::anyhow!("invalid reference: {error:#}"))?;
    let query = step
        .docstring
        .as_deref()
        .context("retry command requires a docstring")?
        .trim()
        .to_string();
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options = client_connect_options(&uri)?.with_basic_auth(&user, &password);
    let client = Client::connect_with_options(&uri, None, options)
        .await
        .map_err(|error| anyhow::anyhow!("{user} sign-in failed: {error:#}"))?;
    let handle = client
        .prepare_execution(query)
        .await
        .with_reference(reference);
    let outcome = client
        .execute_prepared(&handle)
        .await
        .map_err(|error| anyhow::anyhow!("retry call failed: {error:#}"))?;
    assert!(
        matches!(
            outcome.disposition,
            nervix_client_core::CommandDisposition::ExecutionReferenceConflict(_)
        ),
        "replacement user {user} must get ExecutionReferenceConflict, got {:?}: {}",
        outcome.disposition,
        outcome.message
    );
    Ok(())
}

#[then(expr = "user {string} with password {string} cannot download backup {string}")]
async fn user_cannot_download_backup(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
    ref_placeholder: String,
) -> anyhow::Result<()> {
    let raw_key = ref_placeholder
        .trim_start_matches("{{")
        .trim_end_matches("}}");
    let summary_json = world
        .placeholders
        .get(&format!("{raw_key}_summary"))
        .with_context(|| format!("missing backup summary for {raw_key}"))?;
    let summary: nervix_models::BackupArchiveSummary = serde_json::from_str(summary_json)?;
    let reference = nervix_models::CommandExecutionReference::parse(&expand_placeholders(
        world,
        &ref_placeholder,
    ))
    .map_err(|error| anyhow::anyhow!("invalid backup reference: {error:#}"))?;
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options = client_connect_options(&uri)?.with_basic_auth(&user, &password);
    let client = Client::connect_with_options(&uri, None, options)
        .await
        .map_err(|error| anyhow::anyhow!("{user} sign-in failed: {error:#}"))?;
    let target = tempfile::NamedTempFile::new()?;
    let download = client
        .download_backup(&reference, &summary, target.path())
        .await;
    let error = download.expect_err(&format!(
        "replacement user {user} must not download former owner's backup {reference}"
    ));
    let message = format!("{error:#}");
    assert!(
        message.contains("NotOwner"),
        "expected NotOwner refusal when replacement user downloads former owner's retained \
         backup, got: {message}"
    );
    Ok(())
}

#[then(
    expr = "a fresh cluster backup as user {string} with password {string} lists exactly users \
            {string}"
)]
async fn fresh_cluster_backup_lists_exact_users(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
    expected_csv: String,
) -> anyhow::Result<()> {
    world
        .cluster_mut()
        .set_status_authorization(&user, &password);
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options = client_connect_options(&uri)?.with_basic_auth(&user, &password);
    let client = Client::connect_with_options(&uri, None, options)
        .await
        .map_err(|error| anyhow::anyhow!("{user} sign-in failed: {error:#}"))?;
    let archive_dir = tempfile::tempdir()?;
    let archive_path = archive_dir.path().join("fresh-cluster.nvxb");
    let query = format!("BACKUP CLUSTER TO '{}';", archive_path.display());
    let outcome = client
        .execute(&query)
        .await
        .map_err(|error| anyhow::anyhow!("BACKUP CLUSTER failed: {error:#}"))?;
    assert!(
        outcome.succeeded(),
        "BACKUP CLUSTER failed: {:?}: {}",
        outcome.disposition,
        outcome.message
    );
    let file = std::fs::File::open(&archive_path)?;
    let described = nervix_backup::describe_archive(file)
        .map_err(|error| anyhow::anyhow!("describe fresh cluster backup failed: {error:#}"))?;
    let users_record = described
        .users
        .context("fresh cluster backup contained no users section")?;
    let mut actual: Vec<String> = users_record
        .users
        .iter()
        .map(|entry| entry.name.as_str().to_owned())
        .collect();
    actual.sort();
    let mut expected: Vec<String> = expected_csv
        .split(',')
        .map(|part| part.trim().to_owned())
        .filter(|part| !part.is_empty())
        .collect();
    expected.sort();
    assert_eq!(
        actual, expected,
        "fresh cluster backup users must match live directory"
    );
    Ok(())
}

#[then(expr = "user {string} has no labels in its directory description")]
async fn user_has_no_labels(world: &mut ScenarioWorld, target: String) -> anyhow::Result<()> {
    let leader = current_leader_node(world).await;
    let uri = world.cluster().grpc_uri(&leader)?;
    let options =
        client_connect_options(&uri)?.with_basic_auth(TEST_AUTH_USERNAME, TEST_AUTH_PASSWORD);
    let client = Client::connect_with_options(&uri, None, options)
        .await
        .map_err(|error| anyhow::anyhow!("leader sign-in failed: {error:#}"))?;
    let desc = client
        .execute(&format!("DESCRIBE USER {target};"))
        .await
        .map_err(|error| anyhow::anyhow!("DESCRIBE USER failed: {error:#}"))?;
    let Some(nervix_models::UserInspection::Description(description)) =
        desc.user_inspection.as_deref()
    else {
        anyhow::bail!("DESCRIBE USER returned no description");
    };
    assert!(
        description.labels().is_empty(),
        "expected replacement user {target} to start with empty labels, got {:?}",
        description.labels()
    );
    Ok(())
}
