//! A peer that answers the signaling of every outbound WebSocket connection.
//!
//! Layer: test harness.
//! - **Owns.** Starting the peer that reads each connection's subscription before it answers and
//!   sends its payload.
//! - **Depends on.** The scenario-local peer and public Plexus statements.
//! - **Must not know.** The connector's handshake, its compiled protocol or the host's retry state.

use super::*;

#[given("a WebSocket signaling peer answers the subscription of every connection")]
async fn signaling_peer(world: &mut ScenarioWorld) {
    initialize_scenario_identity(world);
    let port = draw_scenario_port(world, "WebSocket signaling peer");
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))
        .await
        .assured("the scenario's reserved WebSocket port is available");
    world.placeholders.insert(
        "websocket_peer".to_string(),
        format!("ws://127.0.0.1:{port}"),
    );
    world.websocket_peer = Some(WebsocketPeer::signaling(listener));
}
