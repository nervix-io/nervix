//! Steps that observe the WebSocket connections a web console page makes, and that make the page
//! lose its session connection, an archive download's or a restore's.
//!
//! Layer: test harness.
//! - **Owns.** Starting a console page with its connection recorder and bounded session frame gate,
//!   reading the page's record, releasing the gate, closing the session, download or restore
//!   connection the page holds, saving its first serving leader, and checking the record against
//!   the scenario's consoles and reported leaders.
//! - **Depends on.** The scenario's browser page and cluster, and the console connection record
//!   and its checks.
//! - **Must not know.** How the console drives its session, or how a node serves it.

use std::time::Duration;

use cucumber::{then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    Leadership, LeadershipObserved, SessionLimits,
    websocket::{
        CONSOLE_BACKUP_DOWNLOAD_PATH, CONSOLE_RESTORE_PATH, CONSOLE_SESSION_PATH,
        ServerWebSocketCodec,
    },
};
use nervix_models::DomainName;
use nervix_primitives::time::{Instant, sleep};
use playwright_rs::{WaitForOptions, WaitForState};

use super::{
    ScenarioWorld, append_cucumber_log_line, assert_graph_probe, current_leader_node,
    expand_placeholders, open_recorded_web_console_page,
};
use crate::common::{
    console_connections::{ConsoleAddress, ConsoleConnectionRecord, ReportedLeaders},
    stallable_tcp_proxy::StallableTcpProxy,
};

/// What a console page runs before any script of its own.
const RECORDER: &str = include_str!("recorder.js");

/// The page's initial session delivery and optional bounded frame observations.
#[derive(Clone, Copy)]
pub(super) enum InitialSession {
    Deliver,
    Hold,
    Leaderless,
    CountTimers,
    ObserveRequests,
    UnreadableReplies,
}

/// A bounded gate installed after the recorder and before the console's own scripts.
const HOLD_INITIAL_SESSION: &str = include_str!("hold_initial_session.js");

/// Reads the page's record.
const READ_RECORD: &str = "() => window.__nervixConsoleConnections.record()";

/// Closes the newest connection the page holds at the path it is given.
const LOSE_CONNECTION: &str = "(path) => window.__nervixConsoleConnections.lose(path)";

/// Starts `page` with the connection recorder, so its record holds every connection the console
/// makes, from its first.
pub(super) async fn record_console_connections(
    page: &playwright_rs::Page,
    initial_session: InitialSession,
) -> playwright_rs::Result<()> {
    let initial_hold = match initial_session {
        InitialSession::Deliver
        | InitialSession::Leaderless
        | InitialSession::CountTimers
        | InitialSession::ObserveRequests
        | InitialSession::UnreadableReplies => "false",
        InitialSession::Hold => "true",
    };
    let path = serde_json::to_string(CONSOLE_SESSION_PATH)
        .assured("the public session path serializes as JavaScript text");
    let gate = HOLD_INITIAL_SESSION
        .replace("__NERVIX_CONSOLE_SESSION_PATH__", &path)
        .replace("__NERVIX_HOLD_INITIAL_SESSION__", initial_hold);
    let request_gate =
        include_str!("hold_session_requests.js").replace("__NERVIX_CONSOLE_SESSION_PATH__", &path);
    let script = format!("{RECORDER}\n{gate}\n{request_gate}");
    let script = match initial_session {
        InitialSession::Deliver | InitialSession::Hold => script,
        InitialSession::Leaderless => {
            let limits = SessionLimits::DEFAULT;
            let observed = LeadershipObserved {
                leadership: Leadership::Unknown,
            }
            .encode(&limits)
            .assured("an observation without a leader fits the default session limits");
            let bytes = Vec::from(ServerWebSocketCodec::new(limits).encode(observed));
            let frame = serde_json::to_string(&bytes).assured("frame bytes serialize");
            let fixture = include_str!("leaderless_opening.js")
                .replace("__NERVIX_CONSOLE_SESSION_PATH__", &path)
                .replace("__NERVIX_LEADERLESS_OBSERVATION__", &frame);
            format!("{script}\n{fixture}")
        }
        InitialSession::CountTimers => {
            let counter = super::web_console_event_waits::timer_counter_script();
            format!("{script}\n{counter}")
        }
        InitialSession::UnreadableReplies => {
            let fixture = super::web_console_unreadable::fixture_script();
            format!("{script}\n{fixture}")
        }
        InitialSession::ObserveRequests => {
            let observer = super::web_console_request_window::observer_script();
            format!("{script}\n{observer}")
        }
    };
    page.add_init_script(&script).await
}

#[when(
    "the web console is opened on the leader node with a session told three times that no leader \
     is known"
)]
async fn open_console_with_leaderless_opening(world: &mut ScenarioWorld) {
    open_console_on_leader(world, InitialSession::Leaderless).await;
}

/// Opens a new page on the leader's console, whose first session is delivered as `initial_session`
/// says.
pub(super) async fn open_console_on_leader(
    world: &mut ScenarioWorld,
    initial_session: InitialSession,
) {
    super::close_browser(world).await;
    let leader = current_leader_node(world).await;
    let url = world
        .cluster()
        .web_console_url(&leader)
        .assured("the started leader serves its console");
    open_recorded_web_console_page(world, &url, initial_session)
        .await
        .assured("the browser opens the console with the scenario's session fixture");
}

#[when(expr = "the web console is opened on node {string} through resettable endpoint {string}")]
async fn open_console_through_resettable_endpoint(
    world: &mut ScenarioWorld,
    node: String,
    endpoint: String,
) {
    super::close_browser(world).await;
    world.last_command_error = None;
    world.last_command_output = None;
    world.last_server_error = None;
    let node = expand_placeholders(world, &node);
    let original = world
        .cluster()
        .web_console_url(&node)
        .assured("the started node serves its console");
    let mut url = url::Url::parse(&original).assured("the node's console is a URL");
    let host = url.host_str().assured("the console has a host").to_string();
    let port = url
        .port_or_known_default()
        .assured("the console has a port");
    assert!(
        !world.stallable_tcp_proxies.contains_key(&endpoint),
        "the endpoint is configured once"
    );
    let proxy = StallableTcpProxy::start(host, port)
        .await
        .assured("the existing TCP proxy can front the console");
    url.set_ip_host(proxy.local_addr().ip())
        .assured("the console URL accepts loopback");
    url.set_port(Some(proxy.local_port()))
        .assured("the console URL accepts a local port");
    world.stallable_tcp_proxies.insert(endpoint, proxy);
    open_recorded_web_console_page(world, url.as_str(), InitialSession::Deliver)
        .await
        .assured("the browser reaches the actual console through the resettable connection");
}

#[when("the next web console session frames are held")]
async fn hold_next_console_session(world: &mut ScenarioWorld) {
    browser_page(world)
        .evaluate::<(), ()>(
            "() => window.__nervixInitialSession.holdNext()",
            None::<&()>,
        )
        .await
        .assured("the browser arms one bounded replacement-session frame gate");
}

#[when("the next web console session requests are held")]
async fn hold_next_console_session_requests(world: &mut ScenarioWorld) {
    browser_page(world)
        .evaluate::<(), ()>(
            "() => window.__nervixSessionRequests.holdNext()",
            None::<&()>,
        )
        .await
        .assured("the browser arms one bounded outgoing session request gate");
}

#[then("the replacement web console session requests are held")]
async fn replacement_session_requests_are_held(world: &mut ScenarioWorld) {
    assert_graph_probe(
        browser_page(world),
        "() => window.__nervixSessionRequests.pending() > 0 ? 'OK' : 'no replacement session \
         request reached the gate'",
        "the replacement session requests to reach the browser gate",
    )
    .await;
}

#[when("the held replacement web console session requests are released")]
async fn release_console_session_requests(world: &mut ScenarioWorld) {
    let released = browser_page(world)
        .evaluate::<(), usize>(
            "() => window.__nervixSessionRequests.release()",
            None::<&()>,
        )
        .await
        .assured("the bounded request gate releases every request in send order");
    assert!(released > 0, "the gate held an actual public request");
    append_cucumber_log_line(&format!(
        "console session request gate: released {released} requests for domain={}",
        world.domain
    ));
}

#[then("the replacement web console session frames are held")]
async fn replacement_session_is_held(world: &mut ScenarioWorld) {
    assert_graph_probe(
        browser_page(world),
        "() => window.__nervixInitialSession.pending() > 0 ? 'OK' : 'no replacement session frame \
         reached the gate'",
        "the replacement session frames to reach the browser gate",
    )
    .await;
}

#[when("the web console is opened on the leader node with its initial session frames held")]
async fn when_web_console_opens_with_held_initial_session(world: &mut ScenarioWorld) {
    super::close_browser(world).await;
    let leader = current_leader_node(world).await;
    let url = world
        .cluster()
        .web_console_url(&leader)
        .assured("the started leader serves its console");
    open_recorded_web_console_page(world, &url, InitialSession::Hold)
        .await
        .assured("the console starts with its initial session gate");
    assert_graph_probe(
        browser_page(world),
        "() => window.__nervixInitialSession.pending() > 0 ? 'OK' : 'no session frame has reached \
         the gate'",
        "the initial session frames to reach the browser gate",
    )
    .await;
}

#[when("the held initial web console session frames are released")]
#[when("the held replacement web console session frames are released")]
async fn when_web_console_session_is_released(world: &mut ScenarioWorld) {
    let released = browser_page(world)
        .evaluate::<(), usize>("() => window.__nervixInitialSession.release()", None::<&()>)
        .await
        .assured("the bounded session gate releases every frame in receive order");
    assert!(released > 0, "the gate must hold an actual session frame");
    append_cucumber_log_line(&format!(
        "console session frame gate: released {released} frames for domain={}",
        world.domain
    ));
}

#[then("the web console prompt is ready for input")]
async fn prompt_is_ready_for_input(world: &mut ScenarioWorld) {
    browser_page(world)
        .locator(".prompt-row input:enabled")
        .wait_for(Some(
            WaitForOptions::builder()
                .state(WaitForState::Visible)
                .timeout(10_000.0)
                .build(),
        ))
        .await
        .assured("the visible input becomes enabled within its existing action bound");
}

pub(super) fn browser_page(world: &ScenarioWorld) -> &playwright_rs::Page {
    world
        .browser_page
        .as_ref()
        .assured("the scenario opened the console before observing its connections")
}

async fn read_record(page: &playwright_rs::Page) -> ConsoleConnectionRecord {
    page.evaluate::<(), ConsoleConnectionRecord>(READ_RECORD, None::<&()>)
        .await
        .assured("every console page starts with the connection recorder")
}

#[then(
    expr = "the web console reports each acknowledged clock attachment for domain {string} \
            exactly once per session after at least {int} sessions"
)]
async fn clock_attachments_are_reported_by_session(
    world: &mut ScenarioWorld,
    domain: String,
    minimum_sessions: usize,
) {
    let domain = expand_placeholders(world, &domain);
    let domain = DomainName::parse(&domain).assured("a valid scenario domain");
    let page = browser_page(world);
    let deadline = Instant::now() + super::WEB_CONSOLE_ASSERTION_TIMEOUT;
    let expected = format!("domain clock [{domain}] attached");
    loop {
        nervix_primitives::task::consume_budget().await;
        let record = read_record(page).await;
        let acknowledged = record
            .clock_attachment_count(&domain)
            .unwrap_or_else(|error| panic!("{error:#}; connections: {record}"));
        let text = page
            .locator(".terminal")
            .all_inner_texts()
            .await
            .assured("the terminal is readable")
            .join("\n");
        let reported = text.matches(&expected).count();
        if acknowledged >= minimum_sessions && reported == acknowledged {
            append_cucumber_log_line(&format!(
                "console clock acknowledgements: domain={domain} sessions={acknowledged} \
                 terminal={reported}; connections:{record}"
            ));
            return;
        }
        assert!(
            Instant::now() < deadline,
            "clock '{domain}' has {acknowledged} distinct session acknowledgements and {reported} \
             terminal notifications; connections:{record}; terminal:{text}"
        );
        sleep(Duration::from_millis(50)).await;
    }
}

pub(super) async fn record_browser_state(world: &ScenarioWorld) {
    let Some(page) = world.browser_page.as_ref() else {
        return;
    };
    let state = nervix_primitives::time::timeout(
        super::WEB_CONSOLE_ASSERTION_TIMEOUT,
        page.evaluate::<(), serde_json::Value>(
            "() => { const prompt = document.querySelector('.prompt-row'); return {connections: \
             window.__nervixConsoleConnections.record(), held_frames: \
             window.__nervixInitialSession.pending(), prompt: {text: prompt?.textContent, \
             visible: !!prompt?.getClientRects().length, disabled: \
             prompt?.querySelector('input')?.disabled}, terminal: \
             document.querySelector('.terminal')?.textContent}; }",
            None::<&()>,
        ),
    )
    .await;
    match state {
        Ok(Ok(state)) => append_cucumber_log_line(&format!(
            "console restoration observation: domain={} state={state}",
            world.domain
        )),
        Ok(Err(error)) => append_cucumber_log_line(&format!(
            "console restoration observation failed: domain={} error={error}",
            world.domain
        )),
        Err(error) => append_cucumber_log_line(&format!(
            "console restoration observation timed out: domain={} error={error}",
            world.domain
        )),
    }
}

#[then(expr = "the first leader connected by the web console is saved as placeholder {string}")]
async fn then_initial_console_leader_is_saved(world: &mut ScenarioWorld, placeholder: String) {
    let record = read_record(browser_page(world)).await;
    let node = match record.first_serving_node() {
        Ok(Some(node)) => node,
        Ok(None) => {
            panic!("the console has not received a serving-leader report; its connections:{record}")
        }
        Err(error) => panic!("{error:#}; the web console's connections:{record}"),
    };
    let node = node.to_string();
    assert!(
        world.cluster().node_ids().binary_search(&node).is_ok(),
        "the console's first serving leader '{node}' must belong to this scenario's cluster",
    );
    append_cucumber_log_line(&format!("the console first connected to leader '{node}'"));
    world.placeholders.insert(placeholder, node);
}

/// The leaders the nodes reported on the page's connections.
fn reported_leaders(record: &ConsoleConnectionRecord) -> ReportedLeaders {
    match record.reported_leaders() {
        Ok(leaders) => leaders,
        Err(error) => panic!("{error:#}; the web console's connections:{record}"),
    }
}

/// The console `node_id` serves, as the connections the page opens to it name it.
fn console_of(world: &ScenarioWorld, node_id: &str) -> ConsoleAddress {
    let node_id = expand_placeholders(world, node_id);
    let url = match world.cluster().web_console_url(&node_id) {
        Ok(url) => url,
        Err(error) => {
            panic!("node '{node_id}' serves no console of the scenario's cluster: {error}")
        }
    };
    ConsoleAddress::try_from(url).assured("the harness builds every node's console URL")
}

#[when("the web console loses its session connection")]
async fn when_web_console_loses_its_session_connection(world: &mut ScenarioWorld) {
    lose_connection(world, "session", CONSOLE_SESSION_PATH).await;
}

#[when("the web console loses its archive download connection")]
async fn when_web_console_loses_its_archive_download_connection(world: &mut ScenarioWorld) {
    lose_connection(world, "archive download", CONSOLE_BACKUP_DOWNLOAD_PATH).await;
}

#[when("the web console loses its restore connection")]
async fn when_web_console_loses_its_restore_connection(world: &mut ScenarioWorld) {
    lose_connection(world, "restore", CONSOLE_RESTORE_PATH).await;
}

/// How long the page may take to open the connection a step makes it lose.
const HELD_CONNECTION_WAIT: Duration = Duration::from_secs(10);

/// Closes the newest `purpose` connection the page holds at `path`, as a connection lost under the
/// console closes. The action that makes the console open it may have just ended, so the step waits
/// for the page to hold one.
async fn lose_connection(world: &ScenarioWorld, purpose: &str, path: &str) {
    let page = browser_page(world);
    let deadline = Instant::now() + HELD_CONNECTION_WAIT;
    loop {
        nervix_primitives::task::consume_budget().await;
        let lost = page
            .evaluate::<&str, bool>(LOSE_CONNECTION, Some(&path))
            .await
            .assured("every console page starts with the connection recorder");
        if lost {
            return;
        }
        if Instant::now() >= deadline {
            let record = read_record(page).await;
            panic!(
                "the web console held no {purpose} connection to lose within \
                 {HELD_CONNECTION_WAIT:?}; its connections:{record}"
            );
        }
        sleep(Duration::from_millis(20)).await;
    }
}

#[then(expr = "the web console has opened {int} session connection(s)")]
async fn then_web_console_opened_session_connections(world: &mut ScenarioWorld, expected: usize) {
    let record = read_record(browser_page(world)).await;
    let opened = record.session_connection_count();
    assert_eq!(
        opened, expected,
        "the web console opened {opened} session connections; its connections:{record}"
    );
}

#[then("the web console's session reconnected where it lost its connection")]
async fn then_web_console_session_reconnected_where_it_was_lost(world: &mut ScenarioWorld) {
    let record = read_record(browser_page(world)).await;
    if let Err(violation) = record.session_reconnected_where_it_was_lost() {
        panic!("{violation}; the web console's connections:{record}");
    }
}

#[then("the web console never held two session connections at once")]
async fn then_web_console_held_one_session_connection_at_a_time(world: &mut ScenarioWorld) {
    let record = read_record(browser_page(world)).await;
    if let Err(violation) = record.one_session_connection_at_a_time() {
        panic!("{violation}; the web console's connections:{record}");
    }
}

#[then(
    expr = "the web console's session reached node {string} until it was redirected to node \
            {string}, and then only nodes reported to it as the leader"
)]
async fn then_web_console_session_followed_reported_leaders(
    world: &mut ScenarioWorld,
    origin: String,
    leader: String,
) {
    let origin = console_of(world, &origin);
    let leader = console_of(world, &leader);
    let record = read_record(browser_page(world)).await;
    let leaders = reported_leaders(&record);
    if let Err(violation) = record.session_followed_reported_leaders(&leaders, &origin, &leader) {
        panic!(
            "{violation}; the web console's connections:{record}\nthe leaders reported to \
             it:{leaders}"
        );
    }
}

#[then(
    "the web console's backup downloads and restores reached only nodes reported to it as the \
     leader"
)]
async fn then_web_console_backup_streams_reached_reported_leaders(world: &mut ScenarioWorld) {
    let record = read_record(browser_page(world)).await;
    let leaders = reported_leaders(&record);
    if let Err(violation) = record.backup_streams_reached_reported_leaders(&leaders) {
        panic!(
            "{violation}; the web console's connections:{record}\nthe leaders reported to \
             it:{leaders}"
        );
    }
}
