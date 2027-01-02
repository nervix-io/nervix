//! Steps that fault real-process cluster members and observe the cluster through the members that
//! keep running or after the whole cluster restarts.
//!
//! Layer: test harness.
//! - **Owns.** Starting real-process clusters with a registry-view build hold, a seeded state
//!   snapshot interval, the settings and tags a scenario names for single nodes or the options it
//!   writes, naming members by role, killing and restarting one or all members from their
//!   databases, posting HTTP payloads, connecting clients, and reading public descriptions and
//!   cluster status through the leader.
//! - **Depends on.** The real-process cluster fixture, the scenario's placeholders, its named
//!   clients and its Plexus statement splitting.
//! - **Must not know.** How the server reacts to a fault; scenarios observe that through the
//!   public surfaces these steps reach.

use cucumber::{given, then, when};
use nix::sys::signal::Signal;

use super::*;

/// How long a step waits between reading the cluster's public observations.
const OBSERVATION_POLL_INTERVAL: Duration = Duration::from_millis(100);

impl ScenarioWorld {
    fn process_cluster(&self) -> &ServerProcessCluster {
        self.server_process_cluster
            .as_ref()
            .verified("a preceding step started a real-process cluster")
    }

    fn process_cluster_mut(&mut self) -> &mut ServerProcessCluster {
        self.server_process_cluster
            .as_mut()
            .verified("a preceding step started a real-process cluster")
    }

    /// Starts the scenario's one real-process cluster. Beside `options`, which every member takes,
    /// each member takes the settings and tags the scenario named for it.
    async fn start_process_cluster(&mut self, node_count: usize, options: &[ServerProcessOption]) {
        self.start_process_cluster_on(node_count, options, BTreeMap::new())
            .await;
    }

    /// As [`Self::start_process_cluster`], with every member on a machine of its own: `machines`
    /// holds what the machine of each member, by the member's name, makes that member start with.
    pub(super) async fn start_process_cluster_on(
        &mut self,
        node_count: usize,
        options: &[ServerProcessOption],
        machines: BTreeMap<String, Vec<ServerProcessOption>>,
    ) {
        assert!(
            self.server_process_cluster.is_none(),
            "a scenario starts at most one real-process cluster"
        );
        initialize_scenario_identity(self);
        let mut member_options = self.named_member_options();
        for (node_id, machine) in machines {
            member_options.entry(node_id).or_default().extend(machine);
        }
        let start = ProcessClusterStart {
            options: options.to_vec(),
            member_options,
            bootstrap_held: self.server_process_held_ports.take(),
        };
        let started = ServerProcessCluster::start_members_with(node_count, start).await;
        self.server_process_cluster =
            Some(started.unwrap_or_else(|error| {
                panic!("failed to start the real-process cluster: {error}")
            }));
    }

    /// The settings and tags the scenario named for single nodes, as options of each node's
    /// command line. The last value named for a setting is the one the node starts with, as in an
    /// in-process cluster.
    fn named_member_options(&self) -> BTreeMap<String, Vec<ServerProcessOption>> {
        let mut named = BTreeMap::<&str, BTreeMap<&str, &str>>::new();
        for (node_id, settings) in &self.cluster_config.node_setting_overrides {
            let options = named.entry(node_id).or_default();
            for setting in settings {
                options.insert(&setting.name, &setting.value);
            }
        }
        for (node_id, tags) in &self.cluster_config.node_tags {
            let options = named.entry(node_id).or_default();
            options.insert(NODE_TAGS_OPTION, tags);
        }
        let mut member_options = BTreeMap::new();
        for (node_id, options) in named {
            let mut written = Vec::new();
            for (name, value) in options {
                written.push(ServerProcessOption::Written {
                    option: format!("--{name}"),
                    value: value.to_string(),
                });
            }
            member_options.insert(node_id.to_string(), written);
        }
        member_options
    }
}

/// The signals a scenario delivers to one member, by the name its steps use.
fn member_signal(name: &str) -> Signal {
    match name {
        "SIGKILL" => Signal::SIGKILL,
        "SIGSTOP" => Signal::SIGSTOP,
        "SIGCONT" => Signal::SIGCONT,
        "SIGTERM" => Signal::SIGTERM,
        "SIGHUP" => Signal::SIGHUP,
        other => panic!("no step delivers signal '{other}' to a server process node"),
    }
}

/// The value a placeholder a step names holds.
fn saved_placeholder<'world>(world: &'world ScenarioWorld, placeholder: &str) -> &'world str {
    world
        .placeholders
        .get(placeholder)
        .unwrap_or_else(|| panic!("placeholder '{placeholder}' must be saved before it is used"))
}

/// Saves under `placeholder` the first member, in node order, that no excluded placeholder names.
fn save_other_member(world: &mut ScenarioWorld, excluded: &[&str], placeholder: String) {
    let mut excluded_members = BTreeSet::new();
    for excluded_placeholder in excluded {
        excluded_members.insert(saved_placeholder(world, excluded_placeholder).to_string());
    }
    let node_ids = world.process_cluster().node_ids();
    let mut chosen = None;
    for node_id in node_ids {
        if !excluded_members.contains(&node_id) {
            chosen = Some(node_id);
            break;
        }
    }
    let node_id =
        chosen.unwrap_or_else(|| panic!("no server process node exists other than {excluded:?}"));
    world.placeholders.insert(placeholder, node_id);
}

#[given(
    expr = "another socket holds the {string} port the bootstrap member of the next nervix-server \
            process cluster draws"
)]
fn given_another_socket_holds_next_bootstrap_member_port(
    world: &mut ScenarioWorld,
    listener: String,
) {
    assert!(
        world.server_process_held_ports.is_none(),
        "a scenario holds the ports of one server process start at a time"
    );
    world.server_process_held_ports = Some(startup_ports(&listener));
}

#[given("a 3 node nervix-server process cluster is started")]
#[when("a 3 node nervix-server process cluster is started")]
async fn given_plain_server_process_cluster_is_started(world: &mut ScenarioWorld) {
    world.start_process_cluster(3, &[]).await;
}

/// Starts three real processes, each with every option of the step's table.
#[given("a 3 node nervix-server process cluster is started with these command-line options")]
async fn given_server_process_cluster_with_written_options_is_started(
    world: &mut ScenarioWorld,
    #[step] step: &Step,
) {
    world
        .start_process_cluster(3, &written_server_options(step))
        .await;
}

/// Starts three real processes, each of which holds the first registry view build of a start
/// that a scenario asks to hold, between two domains of the revision it builds.
#[given("a 3 node nervix-server process cluster is started with registry view build holds")]
async fn given_server_process_cluster_with_registry_view_build_holds_is_started(
    world: &mut ScenarioWorld,
) {
    world
        .start_process_cluster(3, &[ServerProcessOption::RegistryViewBuildHold])
        .await;
}

/// Starts a cluster of one or three real processes whose first bootstrap seeds the state snapshot
/// interval, so an outline runs the same steps on either size.
#[given(
    expr = "a {int} node nervix-server process cluster is started with state snapshot interval \
            {string}"
)]
async fn given_sized_server_process_cluster_is_started(
    world: &mut ScenarioWorld,
    node_count: usize,
    interval: String,
) {
    let interval =
        parse_duration_text(&interval).expect("the state snapshot interval is a valid duration");
    start_sized_process_cluster(
        world,
        node_count,
        &[ServerProcessOption::StateSnapshotInterval(interval)],
    )
    .await;
}

/// The same for processes that also look for branches whose `TTL` has passed at the given cadence,
/// again after every restart.
#[given(
    expr = "a {int} node nervix-server process cluster is started with state snapshot interval \
            {string} and branch expiration scan interval {string}"
)]
async fn given_sized_server_process_cluster_with_expiration_scan_is_started(
    world: &mut ScenarioWorld,
    node_count: usize,
    snapshot_interval: String,
    scan_interval: String,
) {
    let snapshot_interval = parse_duration_text(&snapshot_interval)
        .expect("the state snapshot interval is a valid duration");
    start_sized_process_cluster(
        world,
        node_count,
        &[
            ServerProcessOption::StateSnapshotInterval(snapshot_interval),
            ServerProcessOption::Written {
                option: "--runtime-branch-expiration-scan".to_string(),
                value: scan_interval,
            },
        ],
    )
    .await;
}

async fn start_sized_process_cluster(
    world: &mut ScenarioWorld,
    node_count: usize,
    options: &[ServerProcessOption],
) {
    world.start_process_cluster(node_count, options).await;
}

#[when(
    expr = "http payload is posted to server process node {string} with host {string} path \
            {string}"
)]
async fn when_http_payload_is_posted_to_server_process_node(
    world: &mut ScenarioWorld,
    node_id: String,
    host: String,
    path: String,
    #[step] step: &Step,
) {
    let node_id = expand_placeholders(world, &node_id);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let payload = expand_placeholders(world, docstring(step));
    world
        .process_cluster()
        .publish_http(&node_id, &host, &path, &payload)
        .await
        .unwrap_or_else(|error| {
            panic!("server process node '{node_id}' did not admit the http payload: {error}")
        });
}

/// Posts the payload until the member admits it, as a member that has just restarted does once its
/// endpoints serve again.
#[when(
    expr = "server process node {string} eventually accepts http payload with host {string} path \
            {string}"
)]
async fn when_server_process_node_eventually_accepts_http_payload(
    world: &mut ScenarioWorld,
    node_id: String,
    host: String,
    path: String,
    #[step] step: &Step,
) {
    let node_id = expand_placeholders(world, &node_id);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let payload = expand_placeholders(world, docstring(step));
    world
        .process_cluster_mut()
        .publish_http_eventually(&node_id, &host, &path, &payload)
        .await
        .unwrap_or_else(|error| {
            panic!("server process node '{node_id}' never admitted the http payload: {error}")
        });
}

/// Posts to an endpoint that answers once the graph has completed the payload, until it says so,
/// as it does once the member has installed the endpoint. An attempt that is refused may still have
/// reached the graph, so a scenario that counts records sends a payload its graph knows again.
#[when(
    expr = "server process node {string} eventually acknowledges http payload with host {string} \
            path {string}"
)]
async fn when_server_process_node_eventually_acknowledges_http_payload(
    world: &mut ScenarioWorld,
    node_id: String,
    host: String,
    path: String,
    #[step] step: &Step,
) {
    let node_id = expand_placeholders(world, &node_id);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let payload = expand_placeholders(world, docstring(step));
    let cluster = world.process_cluster_mut();
    let intake = cluster
        .acknowledging_intake(&node_id, &host, &path)
        .unwrap_or_else(|error| panic!("the payload has no node to go to: {error}"));
    cluster
        .post_until_taken(&node_id, &intake, &payload)
        .await
        .unwrap_or_else(|error| {
            panic!("server process node '{node_id}' did not acknowledge the payload: {error}")
        });
}

/// Posts once to an endpoint that answers once the graph has completed the payload. Any other
/// answer fails the step, so the payload has changed all it changes, and has done so once.
#[when(
    expr = "server process node {string} acknowledges one http payload with host {string} path \
            {string}"
)]
async fn when_server_process_node_acknowledges_one_http_payload(
    world: &mut ScenarioWorld,
    node_id: String,
    host: String,
    path: String,
    #[step] step: &Step,
) {
    let node_id = expand_placeholders(world, &node_id);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let payload = expand_placeholders(world, docstring(step));
    world
        .process_cluster()
        .acknowledging_intake(&node_id, &host, &path)
        .unwrap_or_else(|error| panic!("the payload has no node to go to: {error}"))
        .post_once(&payload)
        .await
        .unwrap_or_else(|error| {
            panic!("server process node '{node_id}' did not acknowledge the payload: {error}")
        });
}

#[when(expr = "another socket holds the {string} port of server process node {string}")]
async fn when_another_socket_holds_server_process_node_port(
    world: &mut ScenarioWorld,
    listener: String,
    node_id: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    world
        .process_cluster_mut()
        .hold_member_ports(&node_id, startup_ports(&listener))
        .await
        .unwrap_or_else(|error| panic!("another socket cannot hold {node_id}'s ports: {error}"));
}

#[then(
    expr = "server process node {string} was relaunched once because another socket held its \
            {string} port"
)]
fn then_server_process_node_was_relaunched_off_held_port(
    world: &mut ScenarioWorld,
    node_id: String,
    listener: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    world
        .process_cluster_mut()
        .verify_member_relaunched_off_held_ports(&node_id, startup_ports(&listener))
        .unwrap_or_else(|error| panic!("{error}"));
}

#[given(expr = "the server process cluster leader is saved as placeholder {string}")]
async fn given_server_process_cluster_leader_is_saved(
    world: &mut ScenarioWorld,
    placeholder: String,
) {
    let leader = world
        .process_cluster()
        .leader_id()
        .await
        .unwrap_or_else(|error| panic!("the real-process cluster has no leader: {error}"));
    world.placeholders.insert(placeholder, leader);
}

#[given(
    expr = "a server process cluster node other than placeholder {string} is saved as placeholder \
            {string}"
)]
async fn given_other_server_process_node_is_saved(
    world: &mut ScenarioWorld,
    excluded: String,
    placeholder: String,
) {
    save_other_member(world, &[excluded.as_str()], placeholder);
}

#[given(
    expr = "a server process cluster node other than placeholders {string} and {string} is saved \
            as placeholder {string}"
)]
async fn given_third_server_process_node_is_saved(
    world: &mut ScenarioWorld,
    first_excluded: String,
    second_excluded: String,
    placeholder: String,
) {
    save_other_member(
        world,
        &[first_excluded.as_str(), second_excluded.as_str()],
        placeholder,
    );
}

#[when("these Plexus commands are executed on the server process cluster")]
async fn when_plexus_commands_are_executed_on_server_process_cluster(
    world: &mut ScenarioWorld,
    #[step] step: &Step,
) {
    let commands = expand_placeholders(world, docstring(step));
    for statement in plexus_statements(&commands) {
        nervix_primitives::task::consume_budget().await;
        let output = world
            .process_cluster()
            .run_commands(&world.domain, &statement)
            .await
            .unwrap_or_else(|error| panic!("real-process cluster rejected {statement:?}: {error}"));
        world.last_command_output = Some(output);
    }
}

/// Runs commands the cluster refuses, and requires the refusal to say `expected`.
#[when(expr = "these Plexus commands fail on the server process cluster with {string}")]
async fn when_plexus_commands_fail_on_server_process_cluster(
    world: &mut ScenarioWorld,
    expected: String,
    #[step] step: &Step,
) {
    let expected = expand_placeholders(world, &expected);
    let commands = expand_placeholders(world, docstring(step));
    let refused = world
        .process_cluster()
        .run_commands(&world.domain, &commands)
        .await
        .expect_err("the real-process cluster should refuse these commands");
    assert!(
        refused.to_string().contains(&expected),
        "the refusal should contain {expected:?}: {refused}"
    );
}

/// Connects a named Rust client to one member, whose session serves every producer the client
/// opens.
#[given(expr = "client {string} is connected to server process node {string}")]
#[when(expr = "client {string} is connected to server process node {string}")]
async fn given_client_is_connected_to_server_process_node(
    world: &mut ScenarioWorld,
    name: String,
    node_id: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    let grpc_uri = world
        .process_cluster()
        .grpc_uri(&node_id)
        .unwrap_or_else(|error| panic!("server process node '{node_id}': {error}"));
    connect_named_client(world, name, grpc_uri, Vec::new(), false).await;
}

#[when(expr = "server process node {string} receives {word}")]
async fn when_server_process_node_receives_signal(
    world: &mut ScenarioWorld,
    node_id: String,
    signal: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    let signal = member_signal(&signal);
    world
        .process_cluster_mut()
        .signal(&node_id, signal)
        .unwrap_or_else(|error| {
            panic!("server process node '{node_id}' took no {signal}: {error}")
        });
}

#[then(expr = "server process node {string} is terminated by SIGKILL")]
async fn then_server_process_node_is_terminated_by_sigkill(
    world: &mut ScenarioWorld,
    node_id: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    let status = world
        .process_cluster_mut()
        .wait_for_exit(&node_id)
        .await
        .unwrap_or_else(|error| panic!("server process node '{node_id}' did not exit: {error}"));
    assert_eq!(
        status.signal(),
        Some(nix::libc::SIGKILL),
        "server process node '{node_id}' exited with {status} rather than by SIGKILL"
    );
}

#[when(expr = "server process node {string} restarts from its existing database")]
async fn when_server_process_node_restarts(world: &mut ScenarioWorld, node_id: String) {
    let node_id = expand_placeholders(world, &node_id);
    world
        .process_cluster_mut()
        .restart(&node_id)
        .await
        .unwrap_or_else(|error| panic!("server process node '{node_id}' did not rejoin: {error}"));
}

#[when("all server process cluster nodes are killed by SIGKILL")]
async fn when_all_server_process_cluster_nodes_are_killed(world: &mut ScenarioWorld) {
    world
        .process_cluster_mut()
        .kill_all()
        .await
        .unwrap_or_else(|error| {
            panic!("the server process cluster did not die by SIGKILL: {error}")
        });
}

#[when("all server process cluster nodes restart from their existing databases")]
async fn when_all_server_process_cluster_nodes_restart(world: &mut ScenarioWorld) {
    world
        .process_cluster_mut()
        .restart_all()
        .await
        .unwrap_or_else(|error| panic!("the server process cluster did not restart: {error}"));
}

/// What a server process logs when its registry view build reaches the hold a scenario armed.
const REGISTRY_VIEW_BUILD_HOLD_RECORD: &str =
    "the test holds the registry view build of this node between two domains";

/// Starts an exited member again from its own database with its first registry view build held
/// after the first domain it builds, and waits until the process logs that the build reached the
/// hold. The member is neither ready nor converged then, so a step that ends it there ends it in
/// the middle of the build.
#[when(
    expr = "server process node {string} restarts from its existing database and holds its \
            registry view build between two domains"
)]
async fn when_server_process_node_restarts_holding_its_registry_view_build(
    world: &mut ScenarioWorld,
    node_id: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    let cluster = world.process_cluster_mut();
    cluster
        .hold_next_registry_view_build(&node_id)
        .unwrap_or_else(|error| {
            panic!(
                "server process node '{node_id}' cannot hold its next registry view build: {error}"
            )
        });
    cluster
        .restart_without_waiting(&node_id)
        .await
        .unwrap_or_else(|error| panic!("server process node '{node_id}' did not restart: {error}"));
    cluster
        .wait_for_log(&node_id, REGISTRY_VIEW_BUILD_HOLD_RECORD)
        .await
        .unwrap_or_else(|error| {
            panic!("server process node '{node_id}' did not hold its registry view build: {error}")
        });
}

/// Runs `DESCRIBE INGESTOR` through the running leader until its output holds every line of the
/// docstring. The leader reads a client ingestor's producer counts from the node that executes it.
#[then(expr = "within {string} the server process cluster describes ingestor {string} with")]
async fn then_server_process_cluster_describes_ingestor_with(
    world: &mut ScenarioWorld,
    within: String,
    ingestor: String,
    #[step] step: &Step,
) {
    let within = parse_duration_text(&within).expect("the step names a valid duration");
    let expected = expand_placeholders(world, docstring(step));
    let ingestor = expand_placeholders(world, &ingestor);
    let command = format!("DESCRIBE INGESTOR {ingestor};");
    let deadline = Instant::now() + within;
    loop {
        nervix_primitives::task::consume_budget().await;
        let described = world
            .process_cluster()
            .run_commands(&world.domain, &command)
            .await;
        let output = match described {
            Ok(output) => output,
            Err(error) => format!("DESCRIBE failed: {error}"),
        };
        let mut missing = Vec::new();
        for line in expected.lines().map(str::trim) {
            if !line.is_empty() && !output.contains(line) {
                missing.push(line.to_string());
            }
        }
        if missing.is_empty() {
            world.last_command_output = Some(output);
            return;
        }
        assert!(
            Instant::now() < deadline,
            "DESCRIBE INGESTOR {ingestor} never reported {missing:?}; last output:\n{output}"
        );
        nervix_primitives::time::sleep(OBSERVATION_POLL_INTERVAL).await;
    }
}

/// Runs an entity's description through the running leader until the expected observations arrive.
#[then(expr = "within {string} the server process cluster describes the {word} {string} with")]
async fn then_server_process_cluster_describes_with(
    world: &mut ScenarioWorld,
    within: String,
    kind: String,
    name: String,
    #[step] step: &Step,
) {
    let name = expand_placeholders(world, &name);
    let kind = kind.to_ascii_uppercase();
    wait_for_process_cluster_observation(world, &within, &format!("DESCRIBE {kind} {name};"), step)
        .await;
}

#[then(expr = "within {string} the server process cluster reports status with")]
async fn then_server_process_cluster_reports_status_with(
    world: &mut ScenarioWorld,
    within: String,
    #[step] step: &Step,
) {
    wait_for_process_cluster_observation(world, &within, "SHOW CLUSTER STATUS;", step).await;
}

#[then(expr = "within {string} the server process cluster describes the cluster with")]
async fn then_server_process_cluster_describes_the_cluster_with(
    world: &mut ScenarioWorld,
    within: String,
    #[step] step: &Step,
) {
    wait_for_process_cluster_observation(world, &within, "DESCRIBE CLUSTER;", step).await;
}

async fn wait_for_process_cluster_observation(
    world: &mut ScenarioWorld,
    within: &str,
    command: &str,
    step: &Step,
) {
    let within = parse_duration_text(within).expect("the step names a valid duration");
    let expected = expand_placeholders(world, docstring(step));
    let deadline = Instant::now() + within;
    loop {
        nervix_primitives::task::consume_budget().await;
        let described = world
            .process_cluster()
            .run_commands(&world.domain, command)
            .await;
        let output = match described {
            Ok(output) => output,
            Err(error) => format!("{command} failed: {error}"),
        };
        let mut missing = Vec::new();
        for expected_line in expected
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
        {
            if !output.lines().any(|line| {
                expected_line
                    .split(" | ")
                    .all(|fragment| line.contains(fragment))
            }) {
                missing.push(expected_line);
            }
        }
        if missing.is_empty() {
            world.last_command_output = Some(output);
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{command} never reported {missing:?}; last output:\n{output}"
        );
        nervix_primitives::time::sleep(OBSERVATION_POLL_INTERVAL).await;
    }
}
