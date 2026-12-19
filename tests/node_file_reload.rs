//! A node's reload of the files it was started with, asked for by SIGHUP and observed through real
//! server processes.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Renewing and breaking a server process's certificate files, reading the certificate
//!   each of its listeners presents, the session a scenario holds across a reload, and counting the
//!   outcomes the process logs.
//! - **Depends on.** The scenario world, the server process fixture, the storage key documents and
//!   the presented-certificate probe.
//! - **Must not know.** How a node reads, checks or applies its files.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "observes node file reloads through real server processes"
    )
)]

use std::{collections::BTreeMap, net::SocketAddr, time::Duration};

use cucumber::{given, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::parse_duration_text;
use nervix_primitives::time::{Instant, sleep};
use nervix_server::application::{ReloadParticipant, ReloadVerdict};
use rustls_pki_types::CertificateDer;

use crate::{
    ScenarioWorld,
    common::{
        cluster::TestSession,
        presented_certificate::presented_leaf,
        server_process::{ServerProcess, ServerProcessOption},
        server_process_cluster::ServerProcessCluster,
    },
};

/// How long a step waits for a listener to present a certificate a reload applied, on a loaded
/// host. A reload reads a handful of small files and swaps what it checked.
const PRESENTATION_DEADLINE: Duration = Duration::from_secs(30);

/// How often a wait reads what a listener presents again.
const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// The leaf certificates one listener presented before a scenario renewed its files, and the one
/// the renewal wrote.
struct Renewal {
    previous: CertificateDer<'static>,
    renewed: CertificateDer<'static>,
}

/// What the node file reload scenarios keep between steps.
#[derive(Default)]
pub(crate) struct ReloadScenario {
    interconnect: Option<Renewal>,
    client_session: Option<Renewal>,
    web_console: Option<Renewal>,
    /// A session opened before a reload, held across it.
    held_session: Option<TestSession>,
    /// How the last reload each in-process node was asked for ended, by node.
    verdicts: BTreeMap<String, ReloadVerdict>,
    /// The interconnect renewals of real-process cluster members, by member.
    member_renewals: BTreeMap<String, Renewal>,
}

/// One of a server process's TLS listeners.
#[derive(Clone, Copy, Debug)]
enum Listener {
    Interconnect,
    ClientSession,
    WebConsole,
}

impl Listener {
    fn parse(name: &str) -> Self {
        match name {
            "interconnect" => Self::Interconnect,
            "client session" => Self::ClientSession,
            "web console" => Self::WebConsole,
            other => panic!("unknown listener '{other}'"),
        }
    }

    fn address(self, process: &ServerProcess) -> SocketAddr {
        match self {
            Self::Interconnect => process.interconnect_address(),
            Self::ClientSession => process.client_session_address(),
            Self::WebConsole => process
                .web_console_https_address()
                .unwrap_or_else(|error| panic!("{error}")),
        }
    }

    fn renewal(self, scenario: &ReloadScenario) -> &Renewal {
        let renewal = match self {
            Self::Interconnect => &scenario.interconnect,
            Self::ClientSession => &scenario.client_session,
            Self::WebConsole => &scenario.web_console,
        };
        renewal
            .as_ref()
            .unwrap_or_else(|| panic!("the scenario renewed no {self:?} certificate first"))
    }
}

fn process_cluster(world: &ScenarioWorld) -> &ServerProcessCluster {
    world
        .server_process_cluster
        .as_ref()
        .verified("a preceding step started a real-process cluster")
}

fn process(world: &ScenarioWorld) -> &ServerProcess {
    world
        .server_process
        .as_ref()
        .verified("the preceding step started a nervix-server process")
}

/// The leaf `listener` of the scenario's process presents now.
async fn presented(world: &ScenarioWorld, listener: Listener) -> CertificateDer<'static> {
    let address = listener.address(process(world));
    presented_leaf(address)
        .await
        .unwrap_or_else(|error| panic!("the {listener:?} listener presented nothing: {error}"))
}

#[given("a nervix-server process is started with a renewable client session certificate")]
async fn given_process_with_renewable_session_certificate(world: &mut ScenarioWorld) {
    crate::start_ready_server_process(world, &[ServerProcessOption::RenewableGrpcTls]).await;
}

#[given("a nervix-server process is started with a renewable web console certificate")]
async fn given_process_with_renewable_console_certificate(world: &mut ScenarioWorld) {
    let port = crate::common::port_pool::next_ports(1)
        .unwrap_or_else(|error| panic!("no port for the web console HTTPS listener: {error}"))
        .into_iter()
        .next()
        .verified("the port pool returned the one port asked for");
    crate::start_ready_server_process(
        world,
        &[ServerProcessOption::RenewableWebConsoleTls { port }],
    )
    .await;
}

#[given(expr = "a nervix-server process is started with storage keys from document {string}")]
async fn given_process_with_storage_keys(world: &mut ScenarioWorld, name: String) {
    let path = crate::storage_keys::document_path(world, &name);
    let option = ServerProcessOption::Written {
        option: "--storage-keys-file".to_owned(),
        value: path.display().to_string(),
    };
    crate::start_ready_server_process(world, &[option]).await;
}

#[given("a client session is opened on the server process")]
async fn given_client_session_is_opened(world: &mut ScenarioWorld) {
    let session = process(world)
        .open_session("")
        .await
        .unwrap_or_else(|error| panic!("the server process refused a session: {error}"));
    world.node_file_reload.held_session = Some(session);
}

#[when(
    regex = r"^the server process's (interconnect|client session|web console) certificate is renewed by its authority$"
)]
async fn when_certificate_is_renewed(world: &mut ScenarioWorld, listener: String) {
    let listener = Listener::parse(&listener);
    let previous = presented(world, listener).await;
    let process = process(world);
    let authority = process
        .interconnect_authority()
        .unwrap_or_else(|error| panic!("{error}"));
    let renewed = match listener {
        Listener::Interconnect => process.renew_interconnect_certificate(authority),
        Listener::ClientSession => process.renew_client_session_certificate(authority),
        Listener::WebConsole => process.renew_web_console_certificate(authority),
    }
    .unwrap_or_else(|error| panic!("the {listener:?} certificate could not be renewed: {error}"));
    assert_ne!(previous, renewed, "a renewal issues a new certificate");
    let renewal = Some(Renewal { previous, renewed });
    match listener {
        Listener::Interconnect => world.node_file_reload.interconnect = renewal,
        Listener::ClientSession => world.node_file_reload.client_session = renewal,
        Listener::WebConsole => world.node_file_reload.web_console = renewal,
    }
}

#[when(
    regex = r#"^the server process's (interconnect|client session) private key is overwritten with "([^"]*)"$"#
)]
fn when_private_key_is_overwritten(world: &mut ScenarioWorld, listener: String, contents: String) {
    let process = process(world);
    match Listener::parse(&listener) {
        Listener::Interconnect => process.overwrite_interconnect_private_key(contents.as_bytes()),
        Listener::ClientSession => {
            process.overwrite_client_session_private_key(contents.as_bytes())
        }
        Listener::WebConsole => panic!("no step overwrites the web console private key"),
    }
    .unwrap_or_else(|error| panic!("the private key could not be overwritten: {error}"));
}

#[then(
    regex = r"^the server process eventually presents its renewed (interconnect|client session|web console) certificate$"
)]
async fn then_process_presents_renewed_certificate(world: &mut ScenarioWorld, listener: String) {
    let listener = Listener::parse(&listener);
    let renewed = listener.renewal(&world.node_file_reload).renewed.clone();
    let deadline = Instant::now() + PRESENTATION_DEADLINE;
    loop {
        if presented(world, listener).await == renewed {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the {listener:?} listener still did not present its renewed certificate after \
             {PRESENTATION_DEADLINE:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[then(
    regex = r"^the server process still presents its previous (interconnect|client session|web console) certificate$"
)]
async fn then_process_presents_previous_certificate(world: &mut ScenarioWorld, listener: String) {
    let listener = Listener::parse(&listener);
    let previous = listener.renewal(&world.node_file_reload).previous.clone();
    assert!(
        presented(world, listener).await == previous,
        "the {listener:?} listener presents a certificate other than the one it had"
    );
}

/// A node reloads nothing on its own, so a renewal stays unread for as long as nothing asks the
/// node to reload, however long that is.
#[then(
    regex = r#"^the server process presents its previous (interconnect|client session|web console) certificate for "([^"]+)"$"#
)]
async fn then_process_keeps_presenting_previous_certificate(
    world: &mut ScenarioWorld,
    listener: String,
    period: String,
) {
    let listener = Listener::parse(&listener);
    let previous = listener.renewal(&world.node_file_reload).previous.clone();
    let period = parse_duration_text(&period).assured("the scenario writes a duration literal");
    let until = Instant::now() + period;
    while Instant::now() < until {
        assert!(
            presented(world, listener).await == previous,
            "the {listener:?} listener presented its renewed certificate though no reload was \
             asked for"
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[then(expr = "the client session opened before the reload runs {string}")]
async fn then_held_session_runs(world: &mut ScenarioWorld, command: String) {
    let session = world
        .node_file_reload
        .held_session
        .as_mut()
        .verified("the scenario opened a client session first");
    session
        .run_command(&command)
        .await
        .unwrap_or_else(|error| panic!("the session opened before the reload failed: {error}"));
}

#[then(expr = "the server process log eventually contains {string} {int} times")]
async fn then_log_eventually_contains_times(
    world: &mut ScenarioWorld,
    fragment: String,
    times: usize,
) {
    let deadline = Instant::now() + PRESENTATION_DEADLINE;
    loop {
        let log = process(world)
            .log()
            .unwrap_or_else(|error| panic!("the server process log is unreadable: {error}"));
        let found = log.matches(&fragment).count();
        if found == times {
            return;
        }
        assert!(
            found < times,
            "the server process log contains {fragment:?} {found} times, more than {times}"
        );
        assert!(
            Instant::now() < deadline,
            "the server process log contains {fragment:?} {found} times, not {times}, after \
             {PRESENTATION_DEADLINE:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[when("every node is asked to reload its files")]
async fn when_every_node_is_asked_to_reload(world: &mut ScenarioWorld) {
    world.node_file_reload.verdicts = world
        .cluster()
        .reload_files_of_every_node()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[when(expr = "node {string} is asked to reload its files")]
async fn when_node_is_asked_to_reload(world: &mut ScenarioWorld, node_id: String) {
    let node_id = crate::expand_placeholders(world, &node_id);
    let verdict = world
        .cluster()
        .reload_files(&node_id)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    world.node_file_reload.verdicts.insert(node_id, verdict);
}

/// What one in-process node's reload did, as a scenario names it.
fn described(verdict: &ReloadVerdict) -> &'static str {
    match verdict {
        ReloadVerdict::Applied { changed } if changed.is_empty() => "unchanged",
        ReloadVerdict::Applied { .. } => "applied",
        ReloadVerdict::Refused => "refused",
    }
}

#[then(expr = "every node's file reload was {word}")]
fn then_every_node_reload_was(world: &mut ScenarioWorld, expected: String) {
    assert!(
        !world.node_file_reload.verdicts.is_empty(),
        "the scenario asked no node to reload its files"
    );
    for (node_id, verdict) in &world.node_file_reload.verdicts {
        assert_eq!(
            described(verdict),
            expected,
            "node '{node_id}' ended its reload with {verdict:?}"
        );
    }
}

#[then(expr = "node {string}'s file reload changed its {string}")]
fn then_node_reload_changed(world: &mut ScenarioWorld, node_id: String, participant: String) {
    let node_id = crate::expand_placeholders(world, &node_id);
    let verdict = world
        .node_file_reload
        .verdicts
        .get(&node_id)
        .unwrap_or_else(|| panic!("node '{node_id}' was not asked to reload its files"));
    let ReloadVerdict::Applied { changed } = verdict else {
        panic!("node '{node_id}' refused its reload");
    };
    let named: Vec<String> = changed.iter().map(ReloadParticipant::to_string).collect();
    assert!(
        named.contains(&participant),
        "node '{node_id}' changed {named:?}, not {participant:?}"
    );
}

/// The leaf certificate real-process cluster member `node_id`'s interconnect listener presents now.
async fn member_presented(world: &ScenarioWorld, node_id: &str) -> CertificateDer<'static> {
    let address = process_cluster(world)
        .member_interconnect_address(node_id)
        .unwrap_or_else(|error| panic!("{error}"));
    presented_leaf(address).await.unwrap_or_else(|error| {
        panic!("server process node '{node_id}' presented no interconnect certificate: {error}")
    })
}

#[when(
    expr = "the interconnect certificate of server process node {string} is renewed by its \
            authority"
)]
async fn when_member_certificate_is_renewed(world: &mut ScenarioWorld, node_id: String) {
    let node_id = crate::expand_placeholders(world, &node_id);
    let previous = member_presented(world, &node_id).await;
    let renewed = process_cluster(world)
        .renew_member_interconnect_certificate(&node_id)
        .unwrap_or_else(|error| panic!("server process node '{node_id}' kept its files: {error}"));
    assert_ne!(previous, renewed, "a renewal issues a new certificate");
    world
        .node_file_reload
        .member_renewals
        .insert(node_id, Renewal { previous, renewed });
}

#[then(
    expr = "server process node {string} eventually presents its renewed interconnect certificate"
)]
async fn then_member_presents_renewed_certificate(world: &mut ScenarioWorld, node_id: String) {
    let node_id = crate::expand_placeholders(world, &node_id);
    let renewed = world
        .node_file_reload
        .member_renewals
        .get(&node_id)
        .unwrap_or_else(|| panic!("the scenario renewed no certificate of '{node_id}' first"))
        .renewed
        .clone();
    let deadline = Instant::now() + PRESENTATION_DEADLINE;
    loop {
        if member_presented(world, &node_id).await == renewed {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "server process node '{node_id}' still did not present its renewed certificate after \
             {PRESENTATION_DEADLINE:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// The log member `node_id` wrote since its current launch.
fn member_log(world: &ScenarioWorld, node_id: &str) -> String {
    process_cluster(world)
        .current_log(node_id)
        .unwrap_or_else(|error| panic!("the log of server process node '{node_id}': {error}"))
}

#[then(expr = "the log of server process node {string} eventually contains {string} {int} times")]
async fn then_member_log_eventually_contains_times(
    world: &mut ScenarioWorld,
    node_id: String,
    fragment: String,
    times: usize,
) {
    let node_id = crate::expand_placeholders(world, &node_id);
    let deadline = Instant::now() + PRESENTATION_DEADLINE;
    loop {
        let found = member_log(world, &node_id).matches(&fragment).count();
        if found == times {
            return;
        }
        assert!(
            found < times,
            "the log of '{node_id}' contains {fragment:?} {found} times, more than {times}"
        );
        assert!(
            Instant::now() < deadline,
            "the log of '{node_id}' contains {fragment:?} {found} times, not {times}, after \
             {PRESENTATION_DEADLINE:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[then(expr = "the log of server process node {string} does not contain {string}")]
fn then_member_log_lacks(world: &mut ScenarioWorld, node_id: String, fragment: String) {
    let node_id = crate::expand_placeholders(world, &node_id);
    assert!(
        !member_log(world, &node_id).contains(&fragment),
        "the log of '{node_id}' contains {fragment:?}"
    );
}

#[when(expr = "the hosts file gives node {string} the address it listens on now")]
fn when_hosts_file_gives_node_its_address(world: &mut ScenarioWorld, node_id: String) {
    let node_id = crate::expand_placeholders(world, &node_id);
    world
        .cluster()
        .name_node_in_hosts_file(&node_id)
        .unwrap_or_else(|error| panic!("the hosts file could not name '{node_id}': {error}"));
}

/// When the server logged the last line of `log` that contains `fragment`, by the RFC 3339 timestamp
/// each line of its log begins with.
fn logged_at(log: &str, fragment: &str) -> Option<chrono::DateTime<chrono::FixedOffset>> {
    let mut last = None;
    for line in log.lines() {
        if line.contains(fragment) {
            last = Some(line);
        }
    }
    let stamp = last?.split_whitespace().next()?;
    chrono::DateTime::parse_from_rfc3339(stamp).ok()
}

/// Measures, from the server's own log, how long a reload took from the SIGHUP that asked for it
/// to the applied outcome, reports it, and requires it within a bound generous for a loaded host.
#[then(expr = "the server process applied its reload within {string} of the last SIGHUP")]
fn then_reload_applied_within(world: &mut ScenarioWorld, bound: String) {
    let bound = parse_duration_text(&bound).assured("the scenario writes a duration literal");
    let log = process(world)
        .log()
        .unwrap_or_else(|error| panic!("the server process log is unreadable: {error}"));
    let signalled = logged_at(&log, "file reload signal received")
        .unwrap_or_else(|| panic!("the server process logged no reload signal with a timestamp"));
    let applied = logged_at(&log, "node file reload applied")
        .unwrap_or_else(|| panic!("the server process logged no applied reload with a timestamp"));
    let took = (applied - signalled)
        .to_std()
        .unwrap_or_else(|_| panic!("the reload was applied before its signal was logged"));
    eprintln!("node file reload: SIGHUP to applied reload took {took:?}");
    assert!(
        took <= bound,
        "the reload took {took:?} from its SIGHUP to being applied, more than {bound:?}"
    );
}
