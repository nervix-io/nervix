//! Public password checks through HTTP, WebSocket and the browser console.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Credential attempts through real listeners and a browser login.
//! - **Depends on.** Public HTTP/WebSocket clients and the scenario cluster.
//! - **Must not know.** Password derivation or stored credential representations.

use nervix_client_core::ClientError;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

use super::*;

const BASIC_CHALLENGE: &str = "Basic realm=\"Nervix\"";
const AUTHENTICATION_FAILURE: &str = "authentication failed";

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
