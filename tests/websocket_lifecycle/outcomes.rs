//! A peer that ends an outbound WebSocket connection until the scenario lets the client in.
//!
//! Layer: test harness.
//! - **Owns.** A peer that answers every opening upgrade with one HTTP status, closes every
//!   connection with one status or answers the first message of every connection with one text, and
//!   how far apart the client finds it again.
//! - **Depends on.** The scenario-local peer and public Plexus statements.
//! - **Must not know.** The connector's classification of those answers or the host's retry state.

use nervix_models::parse_duration_text;
use tokio_tungstenite::tungstenite::{
    http::StatusCode,
    protocol::{CloseFrame, frame::coding::CloseCode},
};

use super::{peer::ScriptedEnding, *};

async fn start_ending_peer(world: &mut ScenarioWorld, ending: ScriptedEnding) {
    initialize_scenario_identity(world);
    let port = draw_scenario_port(world, "WebSocket ending peer");
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))
        .await
        .assured("the scenario's reserved WebSocket port is available");
    world.placeholders.insert(
        "websocket_peer".to_string(),
        format!("ws://127.0.0.1:{port}"),
    );
    world.placeholders.insert(
        "websocket_peer_address".to_string(),
        format!("127.0.0.1:{port}"),
    );
    world.websocket_peer = Some(WebsocketPeer::ending(listener, ending));
}

#[given(expr = "a WebSocket ending peer refuses every upgrade with HTTP status {int}")]
async fn peer_refuses_upgrades(world: &mut ScenarioWorld, status: u16) {
    let status =
        StatusCode::from_u16(status).assured("the scenario names an HTTP status a server can send");
    start_ending_peer(world, ScriptedEnding::RefuseUpgrade(status)).await;
}

#[given(
    expr = "a WebSocket ending peer closes every connection with code {int} and reason {string}"
)]
async fn peer_closes_connections(world: &mut ScenarioWorld, code: u16, reason: String) {
    let close = CloseFrame {
        code: CloseCode::from(code),
        reason: reason.into(),
    };
    start_ending_peer(world, ScriptedEnding::Close(close)).await;
}

#[given(
    expr = "a WebSocket ending peer answers the first message of every connection with {string}"
)]
async fn peer_rejects_signaling(world: &mut ScenarioWorld, answer: String) {
    start_ending_peer(world, ScriptedEnding::Reject(answer)).await;
}

#[when("the WebSocket ending peer lets the client in")]
fn peer_lets_client_in(world: &mut ScenarioWorld) {
    world
        .websocket_peer
        .as_mut()
        .assured("the scenario started its ending peer")
        .send_payload();
}

/// Reads the ends the peer reports, counted from the first, and requires each to come at least
/// `gap` after the one before it. Load delays an end, never makes one earlier.
#[then(expr = "the WebSocket ending peer ends {int} connections at least {string} apart")]
async fn peer_ends_connections_apart(world: &mut ScenarioWorld, ends: usize, gap: String) {
    let gap = parse_duration_text(&gap).assured("the scenario gives its gap as a duration");
    let peer = world
        .websocket_peer
        .as_mut()
        .assured("the scenario started its ending peer");
    let mut previous = None;
    let mut seen = 0_usize;
    while seen < ends {
        nervix_primitives::task::consume_budget().await;
        let at = match peer.next().await {
            PeerEvent::RefusedUpgrade(at)
            | PeerEvent::SentClose(at)
            | PeerEvent::RejectedSignaling(at) => at,
            PeerEvent::Connected(_) => continue,
            _ => panic!("the ending peer reports only its openings and its endings"),
        };
        if let Some(previous) = previous {
            let elapsed = at.duration_since(previous);
            assert!(
                elapsed >= gap,
                "the peer's end {} came {elapsed:?} after the one before it, below {gap:?}",
                seen + 1
            );
        }
        previous = Some(at);
        seen += 1;
    }
}
