//! Public observations of what sessions are told about leadership, through the native session and
//! the console's WebSocket session.
//!
//! Outside the layer order: a scenario harness.
//! Owns: named watcher sessions opened on chosen nodes, the task that reads each of them and
//! stamps what it is told with the instant it arrived, a leadership transfer timed from its start,
//! and the time from the triggering event to what a step waited for.
//! Depends on: the scenario cluster's addresses and leadership transfer, the raw native session,
//! the public console session path and codec, and the fixture credentials.
//! Must not know: how a node observes leadership or when it announces it.

use std::{collections::BTreeMap, time::Duration};

use bytes::Bytes;
use cucumber::{then, when};
use futures_util::{StreamExt as _, stream::BoxStream};
use meticulous::ResultExt as _;
use nervix_client_wire::{
    LeaderRedirect, Leadership, NodeEndpoints, ServerEvent, ServerMessage, SessionEndReason,
    SessionLimits,
    websocket::{CONSOLE_SESSION_PATH, ClientWebSocketCodec, WebSocketData},
};
use nervix_models::parse_duration_text;
use nervix_primitives::{
    sync::watch,
    task::AbortOnDropHandle,
    time::{Instant, timeout},
};
use tokio_tungstenite::tungstenite::{self, Message, client::IntoClientRequest as _};

use crate::{
    ScenarioWorld, append_cucumber_log_line,
    common::{
        cluster::{TEST_AUTH_PASSWORD, test_basic_auth_token_for_password},
        raw_session::{TestSession, open_raw_session},
    },
    expand_placeholders,
};

/// How long a watcher may take to open, on a loaded host.
const OPEN_BOUND: Duration = Duration::from_secs(60);

/// How long one read of a native watcher waits before the reader looks again.
const READ_SLICE: Duration = Duration::from_secs(1);

/// The sessions a scenario watches leadership through, under the names it gave them.
#[derive(Default)]
pub(crate) struct LeadershipWatchers {
    watchers: BTreeMap<String, Watcher>,
    /// When the scenario's last leadership transfer began.
    transfer_started: Option<Instant>,
}

impl LeadershipWatchers {
    fn watcher(&self, name: &str) -> &Watcher {
        self.watchers
            .get(name)
            .unwrap_or_else(|| panic!("the scenario opened no watcher named '{name}'"))
    }

    /// The event a watcher's newest observation is timed from: the transfer when one began after
    /// the watcher opened, and the opening otherwise.
    fn anchor(&self, watcher: &Watcher) -> Instant {
        match self.transfer_started {
            Some(started) if started > watcher.opened_at => started,
            _ => watcher.opened_at,
        }
    }
}

/// What one watcher was told, each with the instant it arrived, as its reader publishes it.
#[derive(Debug, Clone, Default)]
struct Heard {
    leadership: Vec<(Instant, Leadership)>,
    /// Why the node ended the session.
    ending: Option<(Instant, SessionEndReason)>,
    /// Why nothing more can arrive.
    closed: Option<String>,
}

/// A session whose every frame a task of its own reads as it arrives.
struct Watcher {
    node: String,
    opened_at: Instant,
    heard: watch::Receiver<Heard>,
    _reader: AbortOnDropHandle<()>,
}

impl Watcher {
    /// Waits until what the watcher was told satisfies `done`, or until `deadline`, and returns
    /// what it was told by then.
    async fn heard_once(&self, deadline: Instant, done: impl Fn(&Heard) -> bool) -> Heard {
        let mut heard = self.heard.clone();
        let remaining = deadline.saturating_duration_since(Instant::now());
        // A wait that reaches its deadline, or ends because the reader stopped, leaves the verdict
        // to the caller, which reads what the watcher was told by then.
        let waited = timeout(remaining, heard.wait_for(|told| done(told))).await;
        drop(waited);
        self.heard.borrow().clone()
    }
}

/// Reads a native session until it ends, publishing what it is told as it arrives.
async fn read_native(mut session: TestSession, heard: watch::Sender<Heard>) {
    loop {
        nervix_primitives::task::consume_budget().await;
        let seen = session.leadership_log().len();
        let read = session
            .read_leadership_beyond(seen, Instant::now() + READ_SLICE)
            .await;
        let log = session.leadership_log();
        heard.send_modify(|told| {
            for observation in &log[told.leadership.len()..] {
                told.leadership
                    .push((observation.read_at, observation.leadership.clone()));
            }
        });
        if let Err(error) = read {
            heard.send_modify(|told| told.closed = Some(error.to_string()));
            return;
        }
    }
}

/// Reads a console session as its page would, every frame through the public codec, until the
/// connection closes, publishing what it is told as it arrives.
async fn read_console(
    mut messages: BoxStream<'static, Result<Message, tungstenite::Error>>,
    heard: watch::Sender<Heard>,
) {
    let codec = ClientWebSocketCodec::new(SessionLimits::DEFAULT);
    loop {
        nervix_primitives::task::consume_budget().await;
        let next = messages.next().await;
        let arrived = Instant::now();
        let payload = match next {
            None => {
                heard.send_modify(|told| told.closed = Some("the connection closed".to_string()));
                return;
            }
            Some(Err(error)) => {
                heard.send_modify(|told| told.closed = Some(error.to_string()));
                return;
            }
            Some(Ok(Message::Binary(payload))) => Bytes::from(payload),
            Some(Ok(Message::Close(_))) => {
                heard.send_modify(|told| told.closed = Some("the node closed".to_string()));
                return;
            }
            Some(Ok(
                Message::Text(_) | Message::Ping(_) | Message::Pong(_) | Message::Frame(_),
            )) => {
                continue;
            }
        };
        let frame = codec
            .decode(WebSocketData::Binary(payload))
            .unwrap_or_else(|error| panic!("the console session sent an invalid frame: {error:#}"));
        let message = ServerMessage::decode(&frame).unwrap_or_else(|error| {
            panic!("the console session sent an unreadable frame: {error:#}")
        });
        match message {
            ServerMessage::Event(ServerEvent::Leadership(observed)) => {
                heard.send_modify(|told| told.leadership.push((arrived, observed.leadership)));
            }
            ServerMessage::Event(ServerEvent::SessionEnding(ending)) => {
                heard.send_modify(|told| told.ending = Some((arrived, ending.reason)));
            }
            _ => {}
        }
    }
}

/// Whether `endpoints` name `node` with both of the endpoints a scenario node advertises.
fn complete_endpoints_of(endpoints: &NodeEndpoints, node: &str) -> bool {
    endpoints.node.to_string() == node
        && endpoints.grpc_uri.is_some()
        && endpoints.web_console_uri.is_some()
}

fn names_remote_leader(leadership: &Leadership, leader: &str) -> bool {
    match leadership {
        Leadership::Remote(endpoints) => complete_endpoints_of(endpoints, leader),
        Leadership::ServingNode(_) | Leadership::Unknown => false,
    }
}

fn names_serving_node(leadership: &Leadership, node: &str) -> bool {
    match leadership {
        Leadership::ServingNode(serving) => serving.to_string() == node,
        Leadership::Remote(_) | Leadership::Unknown => false,
    }
}

fn redirects_to(reason: &SessionEndReason, leader: &str) -> bool {
    match reason {
        SessionEndReason::LeaderRedirect(LeaderRedirect {
            leader: Some(endpoints),
        }) => complete_endpoints_of(endpoints, leader),
        _ => false,
    }
}

fn step_bound(world: &ScenarioWorld, within: &str) -> Duration {
    let within = expand_placeholders(world, within);
    parse_duration_text(&within).expect("the step bound is a valid duration")
}

#[when(expr = "session {string} is opened on node {string} to watch leadership")]
async fn open_watching_session(world: &mut ScenarioWorld, name: String, node: String) {
    let node = expand_placeholders(world, &node);
    let server = world
        .cluster()
        .grpc_uri(&node)
        .unwrap_or_else(|error| panic!("node '{node}' has no gRPC address: {error}"));
    let opened_at = Instant::now();
    let session = timeout(OPEN_BOUND, open_raw_session(&server, &world.domain))
        .await
        .unwrap_or_else(|_| panic!("a session on node '{node}' did not open within {OPEN_BOUND:?}"))
        .unwrap_or_else(|error| panic!("a session on node '{node}' did not open: {error}"));
    let (heard, receiver) = watch::channel(Heard::default());
    let reader =
        AbortOnDropHandle::new(nervix_primitives::task::spawn(read_native(session, heard)));
    world.session_leadership.watchers.insert(
        name,
        Watcher {
            node,
            opened_at,
            heard: receiver,
            _reader: reader,
        },
    );
}

#[when(expr = "console session {string} is opened on node {string} to watch leadership")]
async fn open_watching_console(world: &mut ScenarioWorld, name: String, node: String) {
    let node = expand_placeholders(world, &node);
    let console = world
        .cluster()
        .web_console_url(&node)
        .unwrap_or_else(|error| panic!("node '{node}' serves no console: {error}"));
    let mut address = url::Url::parse(&console).expect("the harness builds a valid console URL");
    assert_eq!(
        address.scheme(),
        "http",
        "the scenario's consoles serve plain HTTP, so their sessions use plain WebSocket"
    );
    address.set_query(None);
    address.set_path(CONSOLE_SESSION_PATH);
    address
        .set_scheme("ws")
        .assured("an http console URL can take the ws scheme");
    let token = test_basic_auth_token_for_password(TEST_AUTH_PASSWORD);
    address.query_pairs_mut().append_pair("auth", &token);
    let request = address
        .as_str()
        .into_client_request()
        .expect("the console session address is a valid request");
    let opened_at = Instant::now();
    let Ok(connected) = timeout(OPEN_BOUND, tokio_tungstenite::connect_async(request)).await else {
        panic!("a console session on node '{node}' did not open within {OPEN_BOUND:?}");
    };
    let (socket, _) = match connected {
        Ok(opened) => opened,
        Err(error) => panic!("a console session on node '{node}' did not open: {error}"),
    };
    let (heard, receiver) = watch::channel(Heard::default());
    let reader = AbortOnDropHandle::new(nervix_primitives::task::spawn(read_console(
        socket.boxed(),
        heard,
    )));
    world.session_leadership.watchers.insert(
        name,
        Watcher {
            node,
            opened_at,
            heard: receiver,
            _reader: reader,
        },
    );
}

/// The same move as `leadership is transferred from node … to node …`, timed from its start so
/// that what the watchers are told is measured from the event that caused it.
#[when(
    expr = "leadership is transferred from node {string} to node {string} while the watchers \
            listen"
)]
async fn transfer_while_watching(world: &mut ScenarioWorld, from: String, to: String) {
    let from = expand_placeholders(world, &from);
    let to = expand_placeholders(world, &to);
    world.session_leadership.transfer_started = Some(Instant::now());
    world
        .cluster()
        .move_leadership(&from, &to)
        .await
        .unwrap_or_else(|error| panic!("leadership did not move from '{from}' to '{to}': {error}"));
}

/// Waits until the newest leadership `name` was told satisfies `told`, within `within` of the
/// event the watcher's observations are timed from, and records how long after that event it
/// arrived.
async fn is_told(
    world: &ScenarioWorld,
    within: &str,
    name: &str,
    expected: &str,
    told: impl Fn(&Leadership, &str) -> bool,
) {
    let bound = step_bound(world, within);
    let watchers = &world.session_leadership;
    let watcher = watchers.watcher(name);
    let anchor = watchers.anchor(watcher);
    let heard = watcher
        .heard_once(anchor + bound, |heard| {
            heard
                .leadership
                .last()
                .is_some_and(|(_, leadership)| told(leadership, expected))
        })
        .await;
    let Some((arrived, newest)) = heard.leadership.last() else {
        panic!(
            "watcher '{name}' on node '{}' was told nothing within {bound:?}; {heard:?}",
            watcher.node
        );
    };
    assert!(
        told(newest, expected),
        "watcher '{name}' on node '{}' was not told {expected} within {bound:?}; it was told \
         {heard:?}",
        watcher.node
    );
    let elapsed = arrived.saturating_duration_since(anchor);
    append_cucumber_log_line(&format!(
        "watcher '{name}' on node '{}' was told {expected} {elapsed:?} after its triggering event",
        watcher.node
    ));
}

#[then(
    expr = "within {string} session {string} is told that node {string} leads, with its endpoints"
)]
async fn session_is_told_remote_leader(
    world: &mut ScenarioWorld,
    within: String,
    name: String,
    leader: String,
) {
    let leader = expand_placeholders(world, &leader);
    is_told(world, &within, &name, &leader, names_remote_leader).await;
}

#[then(expr = "within {string} session {string} is told that its own node leads")]
async fn session_is_told_own_node_leads(world: &mut ScenarioWorld, within: String, name: String) {
    let node = world.session_leadership.watcher(&name).node.clone();
    is_told(world, &within, &name, &node, names_serving_node).await;
}

#[then(expr = "within {string} console session {string} is told that its own node leads")]
async fn console_is_told_own_node_leads(world: &mut ScenarioWorld, within: String, name: String) {
    let node = world.session_leadership.watcher(&name).node.clone();
    is_told(world, &within, &name, &node, names_serving_node).await;
}

#[then(expr = "session {string} is told nothing more about leadership for {string}")]
async fn session_is_told_nothing_more(world: &mut ScenarioWorld, name: String, quiet: String) {
    let quiet = step_bound(world, &quiet);
    let watcher = world.session_leadership.watcher(&name);
    let seen = watcher.heard.borrow().leadership.len();
    let heard = watcher
        .heard_once(Instant::now() + quiet, |heard| {
            heard.leadership.len() > seen
        })
        .await;
    assert_eq!(
        heard.leadership.len(),
        seen,
        "watcher '{name}' on node '{}' was told about leadership again without a change: {heard:?}",
        watcher.node
    );
}

/// The console's first ending is a redirect naming `leader`. Before it the console was told that its
/// own node leads, and after that at most that no leader was known: an election in between ends the
/// session with one redirect, straight to the node that won.
#[then(expr = "within {string} console session {string} is redirected straight to node {string}")]
async fn console_is_redirected(
    world: &mut ScenarioWorld,
    within: String,
    name: String,
    leader: String,
) {
    let leader = expand_placeholders(world, &leader);
    let bound = step_bound(world, &within);
    let watchers = &world.session_leadership;
    let watcher = watchers.watcher(&name);
    let anchor = watchers.anchor(watcher);
    let heard = watcher
        .heard_once(anchor + bound, |heard| {
            heard.ending.is_some() || heard.closed.is_some()
        })
        .await;
    let Some((ended_at, reason)) = &heard.ending else {
        panic!(
            "console session '{name}' on node '{}' was not ended within {bound:?}; {heard:?}",
            watcher.node
        );
    };
    assert!(
        redirects_to(reason, &leader),
        "console session '{name}' on node '{}' was not redirected to node '{leader}'; {heard:?}",
        watcher.node
    );
    let Some(((_, first), later)) = heard.leadership.split_first() else {
        panic!(
            "console session '{name}' on node '{}' was told nothing about leadership before its \
             redirect; {heard:?}",
            watcher.node
        );
    };
    assert!(
        names_serving_node(first, &watcher.node),
        "console session '{name}' on node '{}' was not told first that its own node leads; \
         {heard:?}",
        watcher.node
    );
    assert!(
        later
            .iter()
            .all(|(_, told)| matches!(told, Leadership::Unknown)),
        "console session '{name}' on node '{}' was told something other than that no leader was \
         known between its node's lead and its redirect; {heard:?}",
        watcher.node
    );
    let elapsed = ended_at.saturating_duration_since(anchor);
    append_cucumber_log_line(&format!(
        "console session '{name}' on node '{}' was redirected to {leader} {elapsed:?} after its \
         triggering event",
        watcher.node
    ));
}
