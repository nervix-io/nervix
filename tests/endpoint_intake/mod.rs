//! Public endpoint connection lifetimes and acknowledgements.
//!
//! Layer: test harness.
//! - **Owns.** One scenario's named HTTP requests and WebSocket connection, including source
//!   replacement and signaling replies.
//! - **Depends on.** The cluster's public HTTP listener and Plexus scenario steps.
//! - **Must not know.** Runtime route tables or source binding internals.

mod bounds;
mod rebuilds;
pub(crate) mod requests;
mod route_sets;

use std::time::Duration;

use cucumber::{then, when};
use futures_util::{SinkExt, StreamExt};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{
        Message,
        protocol::frame::{
            Frame,
            coding::{Data, OpCode},
        },
    },
};

use crate::{ScenarioWorld, docstring, expand_placeholders};

pub(crate) type EndpointWebsocket = WebSocketStream<MaybeTlsStream<TcpStream>>;
const DEFAULT_PEER: &str = "default";

#[when(expr = "an endpoint websocket is opened on node {string} host {string} path {string}")]
async fn open(world: &mut ScenarioWorld, node: String, host: String, path: String) {
    open_peer(world, DEFAULT_PEER.to_string(), node, host, path).await;
}

#[when(expr = "endpoint websocket {string} is opened on node {string} host {string} path {string}")]
async fn open_peer(
    world: &mut ScenarioWorld,
    name: String,
    node: String,
    host: String,
    path: String,
) {
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let socket = world
        .cluster()
        .open_endpoint_websocket(&node, &host, &path)
        .await
        .assured("the running endpoint accepts the scenario connection");
    world.endpoint_websockets.insert(name, socket);
}

#[when("a payload is sent on the endpoint websocket")]
async fn send(world: &mut ScenarioWorld, #[step] step: &cucumber::gherkin::Step) {
    send_to(world, DEFAULT_PEER.to_string(), step).await;
}

#[when(expr = "a payload is sent on endpoint websocket {string}")]
async fn send_to(world: &mut ScenarioWorld, name: String, #[step] step: &cucumber::gherkin::Step) {
    let payload = expand_placeholders(world, docstring(step));
    world
        .endpoint_websockets
        .get_mut(&name)
        .assured("the scenario opened its endpoint websocket")
        .send(Message::Text(payload))
        .await
        .assured("the endpoint connection remains open until intake");
}

#[when(
    expr = "endpoint websocket {string} sends the {word} text fragment with {int} padding bytes"
)]
async fn send_text_fragment(
    world: &mut ScenarioWorld,
    name: String,
    fragment: String,
    padding: usize,
    #[step] step: &cucumber::gherkin::Step,
) {
    let (opcode, is_final) = match fragment.as_str() {
        "first" => (Data::Text, false),
        "final" => (Data::Continue, true),
        _ => panic!("the fragment must be first or final, received {fragment:?}"),
    };
    let mut payload = expand_placeholders(world, docstring(step)).into_bytes();
    if is_final {
        payload.extend(std::iter::repeat_n(b' ', padding));
    } else {
        let mut leading = vec![b' '; padding];
        leading.append(&mut payload);
        payload = leading;
    }
    world
        .endpoint_websockets
        .get_mut(&name)
        .assured("the scenario opened its endpoint websocket")
        .send(Message::Frame(Frame::message(
            payload,
            OpCode::Data(opcode),
            is_final,
        )))
        .await
        .assured("the WebSocket transport accepts the fragment");
}

#[then("the endpoint websocket closes with retry code 1013")]
async fn closes(world: &mut ScenarioWorld) {
    peer_closes(world, DEFAULT_PEER.to_string()).await;
}

#[then(expr = "endpoint websocket {string} closes with retry code 1013")]
async fn peer_closes(world: &mut ScenarioWorld, name: String) {
    let websocket = world
        .endpoint_websockets
        .get_mut(&name)
        .assured("the scenario opened its endpoint websocket");
    let message = timeout(Duration::from_secs(60), websocket.next())
        .await
        .assured("a stopped binding must close the retained endpoint connection")
        .assured("the peer sends a close frame")
        .assured("the peer sends a valid websocket frame");
    let Message::Close(Some(frame)) = message else {
        panic!("expected an endpoint retry close frame, received {message:?}");
    };
    assert_eq!(u16::from(frame.code), 1013);
}

/// Proves the endpoint holds what it was sent rather than refusing it: the connection stays open
/// and the endpoint sends nothing, not even a close, for the whole window.
#[then(expr = "the endpoint websocket stays open and silent for {string}")]
async fn stays_open_and_silent(world: &mut ScenarioWorld, window: String) {
    peer_stays_open_and_silent(world, DEFAULT_PEER.to_string(), window).await;
}

#[then(expr = "endpoint websocket {string} stays open and silent for {string}")]
async fn peer_stays_open_and_silent(world: &mut ScenarioWorld, name: String, window: String) {
    let window = nervix_models::parse_duration_text(&window).assured("the step names a duration");
    let websocket = world
        .endpoint_websockets
        .get_mut(&name)
        .assured("the scenario opened its endpoint websocket");
    if let Ok(message) = timeout(window, websocket.next()).await {
        panic!(
            "the endpoint must keep its connection open and send nothing for {window:?}, received \
             {message:?}"
        );
    }
}

/// Proves the endpoint took every frame the connection sent before: it reads one frame after
/// another, so it answers the ping only once it is done with them.
#[then(expr = "endpoint websocket {string} answers a ping within {string}")]
async fn answers_a_ping(world: &mut ScenarioWorld, name: String, window: String) {
    let window = nervix_models::parse_duration_text(&window).assured("the step names a duration");
    let websocket = world
        .endpoint_websockets
        .get_mut(&name)
        .assured("the scenario opened its endpoint websocket");
    let ping = b"taken".to_vec();
    // An endpoint that closed the connection already can fail the send. What it sent before, such as
    // the code it closed with, still arrives.
    let sent = websocket.send(Message::Ping(ping.clone())).await;
    let message = timeout(window, websocket.next())
        .await
        .unwrap_or_else(|_| panic!("the endpoint did not answer the ping within {window:?}"));
    assert!(
        matches!(&message, Some(Ok(Message::Pong(payload))) if *payload == ping),
        "expected the endpoint to answer the ping, received {message:?} (sending it: {sent:?})"
    );
}

#[then(expr = "the endpoint websocket acknowledges with {string} cause {string}")]
async fn acknowledges(world: &mut ScenarioWorld, outcome: String, cause: String) {
    peer_acknowledges(world, DEFAULT_PEER.to_string(), outcome, cause).await;
}

#[then(expr = "endpoint websocket {string} acknowledges with {string} cause {string}")]
async fn peer_acknowledges(
    world: &mut ScenarioWorld,
    name: String,
    outcome: String,
    cause: String,
) {
    assert_eq!(
        receive_json(world, &name).await,
        serde_json::json!({ "outcome": outcome, "cause": cause })
    );
}

#[then("the endpoint websocket receives a JSON frame")]
async fn receives_json(world: &mut ScenarioWorld, #[step] step: &cucumber::gherkin::Step) {
    peer_receives_json(world, DEFAULT_PEER.to_string(), step).await;
}

#[then(expr = "endpoint websocket {string} receives a JSON frame")]
async fn peer_receives_json(
    world: &mut ScenarioWorld,
    name: String,
    #[step] step: &cucumber::gherkin::Step,
) {
    let expected = expand_placeholders(world, docstring(step));
    let expected: serde_json::Value =
        serde_json::from_str(&expected).expect("the expected signaling frame is valid JSON");
    assert_eq!(receive_json(world, &name).await, expected);
}

#[when(expr = "endpoint websocket {string} disconnects")]
async fn disconnect(world: &mut ScenarioWorld, name: String) {
    let peer = world
        .endpoint_websockets
        .remove(&name)
        .assured("the scenario opened its endpoint websocket");
    drop(peer);
}

async fn receive_json(world: &mut ScenarioWorld, name: &str) -> serde_json::Value {
    let websocket = world
        .endpoint_websockets
        .get_mut(name)
        .assured("the scenario opened its endpoint websocket");
    let message = timeout(Duration::from_secs(60), websocket.next())
        .await
        .unwrap_or_else(|error| panic!("the endpoint did not send its signaling frame: {error}"))
        .assured("the endpoint keeps its connection open while signaling")
        .unwrap_or_else(|error| panic!("invalid endpoint signaling frame: {error}"));
    let Message::Text(payload) = message else {
        panic!("a JSON signaling protocol must send a text frame: {message:?}");
    };
    serde_json::from_str(&payload)
        .unwrap_or_else(|error| panic!("invalid JSON endpoint signaling frame: {error}"))
}
