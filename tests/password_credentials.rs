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
