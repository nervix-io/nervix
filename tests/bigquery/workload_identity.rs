//! Outside the layer order: public Cucumber steps for a BigQuery client that signs in as the
//! machine it runs on.
//!
//! - **Owns.** One scenario's stand-ins for Google's services, the DNS and trust files its server
//!   processes find them by, the decoys beside them, and the steps that change what Google allows
//!   and read what reached it.
//! - **Depends on.** The Google front of the BigQuery fixture, the real-process cluster and the
//!   scenario world.
//! - **Must not know.** How the connector signs in, renews a token or retries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "owns the public scenario steps of the Google workload sign-in"
    )
)]

use std::{
    io,
    path::{Path, PathBuf},
};

use nervix_primitives::time::sleep_until;
use nervix_test_environment::{
    TeardownFailures,
    bigquery::{
        PROJECT,
        google_front::{
            AppendEnd, Fault, GoogleFront, IssuedToken, Record, Service, TableAccess, TokenKind,
        },
    },
};

use super::*;
use crate::common::{
    peer_addressing::{ClusterDns, PeerAddressing},
    runner_observation::observe_off_the_runner,
};

/// How long a step waits for what a write in progress sends to Google.
const OBSERVATION_BUDGET: Duration = Duration::from_secs(30);
const OBSERVATION_INTERVAL: Duration = Duration::from_millis(50);

/// The machines of Google Cloud, by the names of the server processes that run on them. A cluster
/// of real processes has one member or three.
const MACHINES: [&str; 3] = ["node-1", "node-2", "node-3"];

/// Google's services as the scenario's server processes reach them: by name alone, under the
/// certificate authority of the machine.
pub(crate) struct GoogleCloud {
    front: GoogleFront,
    dns: ClusterDns,
    root: TempDir,
}

impl GoogleCloud {
    async fn start(world: &ScenarioWorld) -> io::Result<Self> {
        let front = world
            .dependencies
            .start_google_front(&world.test_id, &MACHINES)
            .await?;
        let root = tempfile::Builder::new()
            .prefix("nervix-google-cloud-")
            .tempdir()?;
        let dns = ClusterDns::start(PeerAddressing::DnsNames, root.path(), &[])
            .await?
            .assured("DNS addressing constructs a fixture");
        // A machine of Google Cloud finds its own metadata server through its hosts file, and every
        // other service through DNS.
        for service in Service::ALL {
            if service != Service::Metadata {
                dns.publish_service(service.host(), vec![front.address()]);
            }
        }
        for (machine, address) in front.metadata_addresses() {
            let hosts = format!(
                "127.0.0.1 localhost\n::1 localhost\n{address} {}\n",
                Service::Metadata.host()
            );
            std::fs::write(hosts_file(root.path(), machine), hosts)?;
        }
        std::fs::write(root.path().join("host-trust.pem"), front.ca_pem())?;
        std::fs::create_dir(root.path().join("host-trust"))?;
        // A login a developer left on the machine. Whoever reads it asks for a name that no
        // stand-in answers.
        std::fs::write(
            root.path().join("application_default_credentials.json"),
            serde_json::json!({
                "type": "authorized_user",
                "client_id": "developer.apps.googleusercontent.com",
                "client_secret": "decoy",
                "refresh_token": "decoy",
            })
            .to_string(),
        )?;
        Ok(Self { front, dns, root })
    }

    /// What each server process starts with for the machine it runs on: the resolver, which finds
    /// that machine's own metadata server.
    fn machines(&self, node_count: usize) -> BTreeMap<String, Vec<ServerProcessOption>> {
        let mut machines = BTreeMap::new();
        for machine in MACHINES.iter().take(node_count) {
            let mut resolver = self.dns.configuration();
            resolver.hosts_file = hosts_file(self.root.path(), machine);
            machines.insert(
                (*machine).to_owned(),
                vec![ServerProcessOption::Dns(resolver)],
            );
        }
        machines
    }

    /// What every server process starts with: the trust store that vouches for the stand-ins, and
    /// every variable that would lead a Google client anywhere else.
    fn process_options(&self) -> Vec<ServerProcessOption> {
        let root = self.root.path();
        let decoy = self.front.decoy();
        let proxy = format!("http://{decoy}");
        let login = root.join("application_default_credentials.json");
        let environment = [
            (
                "SSL_CERT_FILE",
                root.join("host-trust.pem").display().to_string(),
            ),
            (
                "SSL_CERT_DIR",
                root.join("host-trust").display().to_string(),
            ),
            ("GCE_METADATA_HOST", decoy.to_string()),
            ("GCE_METADATA_ROOT", decoy.to_string()),
            ("GCE_METADATA_IP", decoy.to_string()),
            (
                "GOOGLE_APPLICATION_CREDENTIALS",
                login.display().to_string(),
            ),
            ("CLOUDSDK_CONFIG", root.display().to_string()),
            (
                "GOOGLE_SERVICE_ACCOUNT",
                "developer@decoy.iam.gserviceaccount.com".to_owned(),
            ),
            (
                "GOOGLE_SCOPE",
                "https://www.googleapis.com/auth/drive".to_owned(),
            ),
            ("HTTP_PROXY", proxy.clone()),
            ("http_proxy", proxy.clone()),
            ("HTTPS_PROXY", proxy.clone()),
            ("https_proxy", proxy.clone()),
            ("ALL_PROXY", proxy.clone()),
            ("all_proxy", proxy),
        ];
        let mut options = Vec::new();
        for (variable, value) in environment {
            options.push(ServerProcessOption::Environment {
                variable: variable.to_owned(),
                value,
            });
        }
        options
    }

    /// Ends the stand-ins once no server process can still ask them.
    pub(crate) async fn shutdown(self) -> Result<(), TeardownFailures> {
        let Self { mut front, .. } = self;
        observe_off_the_runner(async move { front.shutdown().await }).await
    }
}

/// The hosts file of `machine`, among the files of the scenario's Google Cloud in `root`.
fn hosts_file(root: &Path, machine: &str) -> PathBuf {
    root.join(format!("{machine}-hosts"))
}

impl ScenarioWorld {
    fn google_cloud(&self) -> &GoogleCloud {
        self.google_cloud
            .as_ref()
            .verified("a preceding step replaced Google Cloud by local stand-ins")
    }

    fn google(&self) -> &GoogleFront {
        &self.google_cloud().front
    }

    /// Starts the scenario's server processes, each on a machine of Google Cloud of its own.
    async fn start_on_google_cloud(&mut self, node_count: usize, options: &[ServerProcessOption]) {
        let machines = self.google_cloud().machines(node_count);
        self.start_process_cluster_on(node_count, options, machines)
            .await;
    }
}

fn token_kind(name: &str) -> TokenKind {
    match name {
        "machine" => TokenKind::Machine,
        "account" => TokenKind::Account,
        other => panic!("Google has no '{other}' tokens; they are 'machine' and 'account' tokens"),
    }
}

fn google_service(name: &str) -> Service {
    name.parse().unwrap_or_else(|_| {
        panic!("'{name}' is no service of Google's that a stand-in answers for")
    })
}

fn step_duration(text: &str) -> Duration {
    parse_duration_text(text).expect("the step names a valid duration")
}

#[given("Google Cloud is replaced by local stand-ins")]
async fn given_google_cloud_is_replaced(world: &mut ScenarioWorld) {
    initialize_scenario_identity(world);
    assert!(
        world.google_cloud.is_none(),
        "a scenario replaces Google Cloud once"
    );
    let cloud = GoogleCloud::start(world)
        .await
        .unwrap_or_else(|error| panic!("Google's local stand-ins did not start: {error}"));
    world
        .placeholders
        .insert("bigquery_project".to_owned(), PROJECT.to_owned());
    world.google_cloud = Some(cloud);
}

#[given(expr = "a {int} node nervix-server process cluster is started on Google Cloud")]
async fn given_process_cluster_is_started_on_google_cloud(
    world: &mut ScenarioWorld,
    node_count: usize,
) {
    let options = world.google_cloud().process_options();
    world.start_on_google_cloud(node_count, &options).await;
}

/// The trace filter is the operator's `RUST_LOG`, which the fixture otherwise removes from the
/// environment of every server process.
#[given(
    expr = "a {int} node nervix-server process cluster is started on Google Cloud with trace \
            filter {string}"
)]
async fn given_process_cluster_is_started_on_google_cloud_with_trace_filter(
    world: &mut ScenarioWorld,
    node_count: usize,
    filter: String,
) {
    let mut options = world.google_cloud().process_options();
    options.push(ServerProcessOption::Environment {
        variable: "RUST_LOG".to_owned(),
        value: filter,
    });
    world.start_on_google_cloud(node_count, &options).await;
}

#[given(expr = "Google issues machine tokens for {string} and account tokens for {string}")]
#[when(expr = "Google issues machine tokens for {string} and account tokens for {string}")]
fn google_issues_tokens_for(world: &mut ScenarioWorld, machine: String, account: String) {
    world
        .google()
        .issue_for(step_duration(&machine), step_duration(&account));
}

#[given(expr = "Google lets every machine act as service account {string}")]
#[when(expr = "Google lets every machine act as service account {string}")]
fn google_lets_every_machine_act_as(world: &mut ScenarioWorld, account: String) {
    let account = expand_placeholders(world, &account);
    world.google().let_every_machine_act_as(&account);
}

#[when(
    expr = "Google lets the machine of server process node {string} act as service account \
            {string}"
)]
fn google_lets_machine_act_as(world: &mut ScenarioWorld, node: String, account: String) {
    let node = expand_placeholders(world, &node);
    let account = expand_placeholders(world, &account);
    world.google().let_machine_act_as(&node, &account);
}

#[given(expr = "BigQuery lets service account {string} write")]
#[when(expr = "BigQuery lets service account {string} write")]
fn bigquery_lets_account_write(world: &mut ScenarioWorld, account: String) {
    let account = expand_placeholders(world, &account);
    world
        .google()
        .grant(&account, TableAccess::DescribeAndAppend);
}

/// The account keeps the permission to read what the table looks like.
#[when(expr = "BigQuery stops letting service account {string} write")]
fn bigquery_stops_letting_account_write(world: &mut ScenarioWorld, account: String) {
    let account = expand_placeholders(world, &account);
    world.google().grant(&account, TableAccess::Describe);
}

#[when(expr = "BigQuery stops letting service account {string} use the table at all")]
fn bigquery_stops_letting_account_use_the_table(world: &mut ScenarioWorld, account: String) {
    let account = expand_placeholders(world, &account);
    world.google().withdraw(&account);
}

#[when(expr = "Google revokes every {word} token")]
fn google_revokes_every_token(world: &mut ScenarioWorld, kind: String) {
    world.google().revoke(token_kind(&kind));
}

#[given(expr = "Google's {string} answers every request with {string}")]
#[when(expr = "Google's {string} answers every request with {string}")]
fn google_service_answers_with(world: &mut ScenarioWorld, service: String, answer: String) {
    let fault = google_answer(&answer);
    world.google().fail(google_service(&service), fault);
}

/// The fault behind the words a scenario uses for an answer of Google's.
fn google_answer(answer: &str) -> Fault {
    match answer {
        "a handshake that never ends" => Fault::HandshakeHeld,
        "a certificate nobody vouches for" => Fault::Untrusted,
        "a connection that ends with a text" => Fault::EndsConnection,
        "nothing" => Fault::Held,
        "a redirect to another address" => Fault::SentElsewhere,
        "unavailable" => Fault::Unavailable,
        "too many requests, wait 2s" => Fault::Throttled {
            retry_after: Duration::from_secs(2),
        },
        "half an answer" => Fault::Truncated,
        "an expired token" => Fault::Expired,
        "an answer without its mark" => Fault::Unmarked,
        "a token for other scopes" => Fault::NarrowScopes,
        "no account on this machine" => Fault::NoMachineAccount,
        "no such account" => Fault::NoSuchAccount,
        other => panic!("no stand-in knows how to answer with '{other}'"),
    }
}

#[when(expr = "Google's {string} works again")]
fn google_service_works_again(world: &mut ScenarioWorld, service: String) {
    world.google().repair(google_service(&service));
}

/// Posts one reading after another, `reading-1` first, each while the client has no token and one
/// of Google's services answers as the table says. Each reading has to wait until the service works
/// again, while the description of the emitter says what holds it up, and has to go out then.
#[when(
    expr = "readings posted to server process node {string} with host {string} path {string} each \
            meet one of these answers while emitter {string} signs in"
)]
async fn when_readings_each_meet_an_answer(
    world: &mut ScenarioWorld,
    node: String,
    host: String,
    path: String,
    emitter: String,
    step: &Step,
) {
    let node = expand_placeholders(world, &node);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let emitter = expand_placeholders(world, &emitter);
    let table = step
        .table
        .as_ref()
        .expect("the step lists the answers and what each is reported as");
    let [header, answers @ ..] = table.rows.as_slice() else {
        panic!("the table names its columns");
    };
    assert_eq!(
        header.as_slice(),
        ["service", "answer", "outcome", "reason"]
    );
    for (index, row) in answers.iter().enumerate() {
        nervix_primitives::task::consume_budget().await;
        let [service, answer, outcome, reason] = row.as_slice() else {
            panic!("a row names a service, its answer, the outcome and its reason: {row:?}");
        };
        let number = index
            .checked_add(1)
            .assured("a table has far fewer than 2^64 rows");
        let service = google_service(service);
        let reason = expand_placeholders(world, reason);
        world.google().revoke(TokenKind::Account);
        world.google().fail(service, google_answer(answer));
        let appended = world.google().record().appended_rows();
        let reading = serde_json::json!({
            "device_id": format!("reading-{number}"),
            "temperature": number,
        });
        world
            .server_process_cluster
            .as_ref()
            .verified("the preceding step started a real-process cluster")
            .publish_http(&node, &host, &path, &reading.to_string())
            .await
            .unwrap_or_else(|error| panic!("{node} did not admit reading {number}: {error}"));
        until_emitter_reports(world, &emitter, &format!("{outcome}: "), &reason).await;
        assert_eq!(
            world.google().record().appended_rows(),
            appended,
            "reading {number} went out although {service} answered with {answer}"
        );
        world.google().repair(service);
        let expected = appended
            .checked_add(1)
            .assured("a scenario appends far fewer than 2^64 rows");
        until_google_saw(world, &format!("reading {number}"), |record| {
            record.appended_rows() >= expected
        })
        .await;
    }
}

/// Waits until the description of `emitter` has a line that starts with `outcome` and holds
/// `reason`.
async fn until_emitter_reports(world: &ScenarioWorld, emitter: &str, outcome: &str, reason: &str) {
    let cluster = world
        .server_process_cluster
        .as_ref()
        .verified("the preceding step started a real-process cluster");
    let deadline = Instant::now() + OBSERVATION_BUDGET;
    loop {
        nervix_primitives::task::consume_budget().await;
        let described = cluster
            .run_commands(&world.domain, &format!("DESCRIBE EMITTER {emitter};"))
            .await
            .unwrap_or_else(|error| panic!("emitter {emitter} cannot be described: {error}"));
        let reported = described
            .lines()
            .any(|line| line.trim_start().starts_with(outcome) && line.contains(reason));
        if reported {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "emitter {emitter} never reported '{outcome}… {reason}':\n{described}"
        );
        nervix_primitives::time::sleep(OBSERVATION_INTERVAL).await;
    }
}

/// Waits until the newest account token has less than `left` to live. Nothing is written
/// meanwhile, so nothing may be renewed either: a token is renewed for a write, never on a timer.
#[when(expr = "less than {string} of the newest account token is left")]
async fn when_newest_account_token_has_less_than_left(world: &mut ScenarioWorld, left: String) {
    let left = step_duration(&left);
    let before = world.google().record();
    let newest = before
        .tokens_of(TokenKind::Account)
        .last()
        .expect("a preceding write signed in");
    let due = newest
        .expires
        .checked_sub(left)
        .expect("the newest account token lives longer than the step asks for");
    sleep_until(due).await;
    let after = world.google().record();
    assert_eq!(
        after.tokens.len(),
        before.tokens.len(),
        "Google issued a token although nothing was written"
    );
}

/// Polls what reached Google until `holds` says it is enough.
async fn until_google_saw(
    world: &ScenarioWorld,
    expected: &str,
    holds: impl Fn(&Record) -> bool,
) -> Record {
    let deadline = Instant::now() + OBSERVATION_BUDGET;
    loop {
        nervix_primitives::task::consume_budget().await;
        let record = world.google().record();
        if holds(&record) {
            return record;
        }
        assert!(
            Instant::now() < deadline,
            "Google never saw {expected}; it saw {record:#?}"
        );
        nervix_primitives::time::sleep(OBSERVATION_INTERVAL).await;
    }
}

#[then(expr = "Google has issued at least {int} account tokens and {int} machine tokens")]
async fn then_google_has_issued_tokens(world: &mut ScenarioWorld, account: usize, machine: usize) {
    until_google_saw(
        world,
        &format!("{account} account tokens and {machine} machine tokens"),
        |record| {
            record.tokens_of(TokenKind::Account).count() >= account
                && record.tokens_of(TokenKind::Machine).count() >= machine
        },
    )
    .await;
}

#[then(expr = "Google is asked to act as service account {string}")]
async fn then_google_is_asked_to_act_as(world: &mut ScenarioWorld, account: String) {
    let account = expand_placeholders(world, &account);
    until_google_saw(world, &format!("a request to act as {account}"), |record| {
        record
            .account_requests
            .iter()
            .any(|request| request.account == account)
    })
    .await;
}

#[then(expr = "every BigQuery append carried an account token with at least {string} left")]
fn then_every_append_carried_a_fresh_token(world: &mut ScenarioWorld, left: String) {
    let left = step_duration(&left);
    let record = world.google().record();
    assert!(!record.appends.is_empty(), "no append reached BigQuery");
    for append in &record.appends {
        assert!(
            append.remaining >= left,
            "an append carried a token with only {:?} left: {append:#?}",
            append.remaining
        );
        assert_eq!(
            append.end,
            AppendEnd::Answered,
            "a renewal or a stop cut an append off before its answer: {append:#?}"
        );
    }
}

/// Writers that share a client on one server share its tokens, so a server that runs several of
/// them still asks once whenever they need a new one.
#[then(expr = "no server asked for two account tokens within {string}")]
fn then_no_server_asked_for_two_tokens_within(world: &mut ScenarioWorld, apart: String) {
    let apart = step_duration(&apart);
    let record = world.google().record();
    let mut newest = BTreeMap::new();
    for token in record.tokens_of(TokenKind::Account) {
        let previous = newest.insert(token.machine.clone(), token.issued);
        let Some(previous) = previous else {
            continue;
        };
        let elapsed = token.issued.duration_since(previous);
        assert!(
            elapsed >= apart,
            "{} asked for two account tokens within {elapsed:?}",
            token.machine
        );
    }
}

/// The token of the newest append, which names the server that sent it and the account it acted as.
fn newest_append_token(record: &Record) -> &IssuedToken {
    let append = record.appends.last().expect("an append reached BigQuery");
    record
        .token(&append.token)
        .assured("the stand-in admits only tokens it issued")
}

#[then(expr = "the newest BigQuery append acted as service account {string}")]
fn then_newest_append_acted_as(world: &mut ScenarioWorld, account: String) {
    let account = expand_placeholders(world, &account);
    let record = world.google().record();
    let token = newest_append_token(&record);
    assert_eq!(
        token.acts_as.as_deref(),
        Some(account.as_str()),
        "{record:#?}"
    );
}

#[then(
    expr = "the newest BigQuery append came from server process node {string} as service account \
            {string}"
)]
fn then_newest_append_came_from(world: &mut ScenarioWorld, node: String, account: String) {
    let node = expand_placeholders(world, &node);
    let record = world.google().record();
    assert_eq!(newest_append_token(&record).machine, node, "{record:#?}");
    then_newest_append_acted_as(world, account);
}

/// Every request named the one account, asked for exactly these scopes, and left the rest of what
/// the API offers alone: no other account on the way, and the lifetime Google gives by itself.
#[then(expr = "Google was asked to act only as service account {string} with exactly these scopes")]
fn then_google_was_asked_only_for(world: &mut ScenarioWorld, account: String, step: &Step) {
    let account = expand_placeholders(world, &account);
    let mut expected: Vec<&str> = docstring(step)
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    expected.sort_unstable();
    let record = world.google().record();
    assert!(
        !record.account_requests.is_empty(),
        "Google was never asked to act as an account"
    );
    for request in &record.account_requests {
        let mut scopes: Vec<&str> = request.scopes.iter().map(String::as_str).collect();
        scopes.sort_unstable();
        assert_eq!(request.account, account, "{request:#?}");
        assert_eq!(scopes, expected, "{request:#?}");
        assert!(request.delegates.is_empty(), "{request:#?}");
        assert_eq!(request.lifetime, None, "{request:#?}");
    }
}

#[then("BigQuery has received no request")]
fn then_bigquery_has_received_no_request(world: &mut ScenarioWorld) {
    let record = world.google().record();
    assert_eq!(record.lookups, 0, "{record:#?}");
    then_bigquery_has_received_no_append(world);
}

#[then("BigQuery has received no append")]
fn then_bigquery_has_received_no_append(world: &mut ScenarioWorld) {
    let record = world.google().record();
    assert!(record.appends.is_empty(), "{record:#?}");
    assert_eq!(record.refused_appends, 0, "{record:#?}");
}

/// Every name the processes asked for belongs to a stand-in, every connection went to one, and
/// each service was shown only the tokens it may see.
#[then("only Google's local stand-ins were contacted, each with its own tokens alone")]
fn then_only_stand_ins_were_contacted(world: &mut ScenarioWorld) {
    let cloud = world.google_cloud();
    let record = cloud.front.record();
    assert!(
        record.violations.is_empty(),
        "what reached Google is not what a writer sends: {:#?}",
        record.violations
    );
    for name in cloud.dns.questioned_names() {
        let name = name.trim_end_matches('.');
        assert!(
            Service::ALL.iter().any(|service| service.host() == name),
            "a server process asked for '{name}', which no stand-in of Google's answers for"
        );
    }
}

/// A log without a line of a library proves nothing about what that library would write.
#[then(expr = "the log of server process node {string} holds lines of each of {string}")]
fn then_member_log_holds_lines_of(world: &mut ScenarioWorld, node_id: String, libraries: String) {
    let log = world
        .server_process_cluster
        .as_ref()
        .verified("a preceding step started a real-process cluster")
        .log(&node_id)
        .unwrap_or_else(|error| panic!("the log of {node_id} cannot be read: {error}"));
    for library in libraries.split(", ") {
        assert!(
            log.contains(&format!(" {library}::")),
            "the log of {node_id} holds no line of {library}"
        );
    }
}

/// Reads every place an operator looks at: the processes' logs, their metrics and the output of
/// the commands in the docstring.
#[then(
    "no token and no answer text of Google's is in a log, a metric or the output of these Plexus \
     commands"
)]
async fn then_nothing_of_googles_leaked(world: &mut ScenarioWorld, step: &Step) {
    let commands = expand_placeholders(world, docstring(step));
    let cluster = world
        .server_process_cluster
        .as_ref()
        .verified("the preceding step started a real-process cluster");
    let mut read = Vec::new();
    for node_id in cluster.node_ids() {
        nervix_primitives::task::consume_budget().await;
        let log = cluster
            .log(&node_id)
            .unwrap_or_else(|error| panic!("the log of {node_id} cannot be read: {error}"));
        read.push((format!("the log of {node_id}"), log));
        let metrics = cluster
            .metrics(&node_id)
            .await
            .unwrap_or_else(|error| panic!("the metrics of {node_id} cannot be read: {error}"));
        read.push((format!("the metrics of {node_id}"), metrics));
    }
    for statement in plexus_statements(&commands) {
        nervix_primitives::task::consume_budget().await;
        let output = cluster
            .run_commands(&world.domain, &statement)
            .await
            .unwrap_or_else(|error| panic!("real-process cluster rejected {statement:?}: {error}"));
        read.push((format!("the output of {statement}"), output));
    }
    for (place, text) in read {
        assert!(!text.is_empty(), "{place} is empty, so it proves nothing");
        let leaks = GoogleFront::leaks_in(&text);
        assert!(leaks.is_empty(), "{place} holds {leaks:?}");
    }
}
