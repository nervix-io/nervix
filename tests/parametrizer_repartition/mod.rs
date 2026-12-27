//! Public parametrizer repartition checks.
//!
//! Outside the layer order: a scenario harness.
//!
//! - **Owns.** Waiting on `DESCRIBE PARAMETRIZER` until it reports a parametrizer's partition
//!   epoch, the transition from its previous partition count and the keys that transition still
//!   moves, while a running domain changes the parametrizer's partition count; keeping keys in use
//!   with records during such a wait; and holding back the units that take moved keys over, until
//!   the scenario lets them go on.
//! - **Depends on.** The public command path of the in-process cluster and of the real-process
//!   cluster, the HTTP and Kafka publishing of the in-process cluster, and the scenario's fault
//!   injector.
//! - **Must not know.** How the runtime moves a key between partitions or decides that an epoch
//!   retires.

use super::*;

/// How often a wait on `DESCRIBE PARAMETRIZER` asks again.
const DESCRIBE_PARAMETRIZER_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// How often a wait that keeps keys in use sends each key's next record. A scenario declares a
/// `TTL` several times as long, so no key expires while the wait lasts.
const KEYS_IN_USE_RECORD_INTERVAL: Duration = Duration::from_secs(1);

/// Whether `output` holds `expected` as one of its lines, compared without surrounding spaces.
fn output_has_line(output: &str, expected: &str) -> bool {
    for line in output.lines() {
        if line.trim() == expected {
            return true;
        }
    }
    false
}

/// `line` without the `owner=<node>` word a unit's move line names its owner with, which the
/// random three-node scheduler chooses.
fn without_owner(line: &str) -> String {
    let mut words = Vec::new();
    for word in line.split_whitespace() {
        if !word.starts_with("owner=") {
            words.push(word);
        }
    }
    words.join(" ")
}

/// Whether `output` holds `expected` as one of its lines once each line's owner is left out.
fn output_has_line_whatever_its_owner(output: &str, expected: &str) -> bool {
    for line in output.lines() {
        if without_owner(line) == without_owner(expected) {
            return true;
        }
    }
    false
}

/// Whether `output` holds a line that starts with `prefix`, compared without leading spaces.
fn output_has_line_starting_with(output: &str, prefix: &str) -> bool {
    for line in output.lines() {
        if line.trim_start().starts_with(prefix) {
            return true;
        }
    }
    false
}

/// What one `DESCRIBE PARAMETRIZER` wait accepts: every expected line, or a settled epoch.
enum DescribeParametrizerExpectation {
    /// The output holds each of these lines.
    Lines(Vec<String>),
    /// The output holds each of these lines, whatever owner a unit's move line names.
    LinesWhateverTheirOwners(Vec<String>),
    /// The output names the parametrizer's partition epoch and no transition from a previous count.
    NoTransition,
}

impl DescribeParametrizerExpectation {
    fn accepts(&self, output: &str) -> bool {
        match self {
            Self::Lines(lines) => {
                for line in lines {
                    if !output_has_line(output, line) {
                        return false;
                    }
                }
                true
            }
            Self::LinesWhateverTheirOwners(lines) => {
                for line in lines {
                    if !output_has_line_whatever_its_owner(output, line) {
                        return false;
                    }
                }
                true
            }
            Self::NoTransition => {
                output_has_line_starting_with(output, "partition epoch:")
                    && !output_has_line_starting_with(output, "previous partitions:")
            }
        }
    }
}

/// The cluster member a `DESCRIBE PARAMETRIZER` wait asks.
enum DescribeParametrizerReader {
    /// This node of the in-process cluster.
    Node(String),
    /// Whichever member leads the real-process cluster when the wait asks.
    ServerProcessLeader,
}

impl DescribeParametrizerReader {
    async fn run(&self, world: &ScenarioWorld, command: &str) -> Result<String, String> {
        match self {
            Self::Node(node_id) => run_plexus_commands_on_node(world, node_id, command).await,
            Self::ServerProcessLeader => {
                let cluster = world
                    .server_process_cluster
                    .as_ref()
                    .verified("a preceding step started a real-process cluster");
                cluster
                    .run_commands(&world.domain, command)
                    .await
                    .map_err(|error| error.to_string())
            }
        }
    }
}

impl std::fmt::Display for DescribeParametrizerReader {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Node(node_id) => write!(formatter, "node '{node_id}'"),
            Self::ServerProcessLeader => formatter.write_str("the server process cluster"),
        }
    }
}

/// The records a wait on `DESCRIBE PARAMETRIZER` keeps sending, so that their keys stay in use for
/// as long as the wait lasts.
enum KeysInUse {
    /// Each payload is posted to one HTTP endpoint of one node.
    Http {
        node_id: String,
        host: String,
        path: String,
        payloads: Vec<String>,
    },
    /// One payload is published to one partition of a Kafka topic.
    Kafka {
        topic: String,
        partition: i32,
        payload: String,
    },
}

impl KeysInUse {
    /// Sends every record once.
    async fn send(&self, world: &ScenarioWorld) {
        match self {
            Self::Http {
                node_id,
                host,
                path,
                payloads,
            } => {
                for payload in payloads {
                    world
                        .cluster()
                        .publish_http(node_id, host, path, payload)
                        .await
                        .assured("a running domain accepts a record that keeps its key in use");
                }
            }
            Self::Kafka {
                topic,
                partition,
                payload,
            } => world
                .cluster()
                .publish_kafka_partition(topic, *partition, payload)
                .await
                .assured("the broker confirms a record that keeps its key in use"),
        }
    }
}

/// Asks `reader` to describe `parametrizer` until its output meets `expectation`, failing with the
/// last output once `duration` passes.
async fn wait_for_describe_parametrizer(
    world: &mut ScenarioWorld,
    duration: &str,
    parametrizer: &str,
    reader: DescribeParametrizerReader,
    expectation: DescribeParametrizerExpectation,
) {
    wait_for_describe_parametrizer_beside(world, duration, parametrizer, reader, expectation, None)
        .await;
}

/// Asks `reader` to describe `parametrizer` until its output meets `expectation`, and sends the
/// records of `keys_in_use` again and again meanwhile. Fails with the last output once `duration`
/// passes.
async fn wait_for_describe_parametrizer_beside(
    world: &mut ScenarioWorld,
    duration: &str,
    parametrizer: &str,
    reader: DescribeParametrizerReader,
    expectation: DescribeParametrizerExpectation,
    keys_in_use: Option<KeysInUse>,
) {
    let duration = parse_duration_text(duration).expect("step duration must be a valid duration");
    let parametrizer = expand_placeholders(world, parametrizer);
    let command = format!("DESCRIBE PARAMETRIZER {parametrizer};");
    let deadline = PhaseDeadline::after(duration);
    let mut next_records_at = Instant::now();
    loop {
        nervix_primitives::task::consume_budget().await;
        if let Some(keys_in_use) = &keys_in_use
            && Instant::now() >= next_records_at
        {
            keys_in_use.send(world).await;
            next_records_at = Instant::now() + KEYS_IN_USE_RECORD_INTERVAL;
        }
        assert!(
            !deadline.has_passed(),
            "timed out waiting for DESCRIBE PARAMETRIZER {parametrizer} on {reader}. last output: \
             {:?}, last error: {:?}",
            world.last_command_output,
            world.last_command_error
        );
        match reader.run(world, &command).await {
            Ok(output) => {
                let accepted = expectation.accepts(&output);
                world.last_command_output = Some(output);
                if accepted {
                    return;
                }
            }
            Err(error) => world.last_command_error = Some(error),
        }
        deadline.pause(DESCRIBE_PARAMETRIZER_POLL_INTERVAL).await;
    }
}

/// The lines a step's docstring lists, such as the `DESCRIBE PARAMETRIZER` lines it expects or the
/// payloads it sends.
fn listed_lines(world: &ScenarioWorld, step: &Step) -> Vec<String> {
    let mut lines = Vec::new();
    for line in docstring(step).lines() {
        let line = line.trim();
        if !line.is_empty() {
            lines.push(expand_placeholders(world, line));
        }
    }
    assert!(
        !lines.is_empty(),
        "step docstring must list at least one line"
    );
    lines
}

/// The node of the in-process cluster a step names.
fn named_node(world: &ScenarioWorld, node_id: &str) -> DescribeParametrizerReader {
    DescribeParametrizerReader::Node(expand_placeholders(world, node_id))
}

#[then(expr = "within {string} DESCRIBE PARAMETRIZER {string} on node {string} contains")]
async fn then_within_duration_describe_parametrizer_contains(
    world: &mut ScenarioWorld,
    duration: String,
    parametrizer: String,
    node_id: String,
    #[step] step: &Step,
) {
    let lines = listed_lines(world, step);
    let reader = named_node(world, &node_id);
    wait_for_describe_parametrizer(
        world,
        &duration,
        &parametrizer,
        reader,
        DescribeParametrizerExpectation::Lines(lines),
    )
    .await;
}

/// The moves of a parametrizer's units, one line for each unit, compared without the owner a line
/// names, since a three-node cluster places units at random.
#[then(
    expr = "within {string} DESCRIBE PARAMETRIZER {string} on node {string} reports these moves, \
            whatever their owners"
)]
async fn then_within_duration_describe_parametrizer_reports_moves(
    world: &mut ScenarioWorld,
    duration: String,
    parametrizer: String,
    node_id: String,
    #[step] step: &Step,
) {
    let lines = listed_lines(world, step);
    let reader = named_node(world, &node_id);
    wait_for_describe_parametrizer(
        world,
        &duration,
        &parametrizer,
        reader,
        DescribeParametrizerExpectation::LinesWhateverTheirOwners(lines),
    )
    .await;
}

/// The moves of a parametrizer's units for as long as the step watches them, one line for each unit,
/// compared without the owner a line names. Every answer has to hold every line, so a unit that
/// goes on while the scenario holds back what it waits for fails the step.
#[then(
    expr = "for {string} DESCRIBE PARAMETRIZER {string} on node {string} keeps reporting these \
            moves, whatever their owners"
)]
async fn then_for_duration_describe_parametrizer_keeps_reporting_moves(
    world: &mut ScenarioWorld,
    duration: String,
    parametrizer: String,
    node_id: String,
    #[step] step: &Step,
) {
    let duration = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let lines = listed_lines(world, step);
    let expectation = DescribeParametrizerExpectation::LinesWhateverTheirOwners(lines);
    let parametrizer = expand_placeholders(world, &parametrizer);
    let command = format!("DESCRIBE PARAMETRIZER {parametrizer};");
    let reader = named_node(world, &node_id);
    let observation = PhaseDeadline::after(duration);
    while !observation.has_passed() {
        nervix_primitives::task::consume_budget().await;
        let output = reader.run(world, &command).await.unwrap_or_else(|error| {
            panic!(
                "DESCRIBE PARAMETRIZER {parametrizer} on {reader} must answer while its moves are \
                 watched: {error}"
            )
        });
        assert!(
            expectation.accepts(&output),
            "the moves of parametrizer {parametrizer} changed within {duration:?}: {output}"
        );
        world.last_command_output = Some(output);
        observation.pause(DESCRIBE_PARAMETRIZER_POLL_INTERVAL).await;
    }
}

#[then(
    expr = "within {string} DESCRIBE PARAMETRIZER {string} on node {string} reports no partition \
            transition"
)]
async fn then_within_duration_describe_parametrizer_reports_no_transition(
    world: &mut ScenarioWorld,
    duration: String,
    parametrizer: String,
    node_id: String,
) {
    let reader = named_node(world, &node_id);
    wait_for_describe_parametrizer(
        world,
        &duration,
        &parametrizer,
        reader,
        DescribeParametrizerExpectation::NoTransition,
    )
    .await;
}

/// A partition count change ends although keys stay in use: for as long as the step waits, the node
/// that describes the parametrizer keeps receiving each payload the docstring lists, one a line.
#[then(
    expr = "within {string} DESCRIBE PARAMETRIZER {string} on node {string} reports no partition \
            transition while the node keeps receiving these http payloads with host {string} path \
            {string}"
)]
async fn then_describe_parametrizer_reports_no_transition_while_posting(
    world: &mut ScenarioWorld,
    duration: String,
    parametrizer: String,
    node_id: String,
    host: String,
    path: String,
    #[step] step: &Step,
) {
    let reader = named_node(world, &node_id);
    let keys_in_use = KeysInUse::Http {
        node_id: expand_placeholders(world, &node_id),
        host: expand_placeholders(world, &host),
        path: expand_placeholders(world, &path),
        payloads: listed_lines(world, step),
    };
    wait_for_describe_parametrizer_beside(
        world,
        &duration,
        &parametrizer,
        reader,
        DescribeParametrizerExpectation::NoTransition,
        Some(keys_in_use),
    )
    .await;
}

/// The same for a key whose records one partition of a Kafka topic carries.
#[then(
    expr = "within {string} DESCRIBE PARAMETRIZER {string} on node {string} reports no partition \
            transition while this Kafka message keeps being published to topic {string} partition \
            {int}"
)]
async fn then_describe_parametrizer_reports_no_transition_while_publishing(
    world: &mut ScenarioWorld,
    duration: String,
    parametrizer: String,
    reader: String,
    topic: String,
    partition: i32,
    #[step] step: &Step,
) {
    let reader = named_node(world, &reader);
    let keys_in_use = KeysInUse::Kafka {
        topic: expand_placeholders(world, &topic),
        partition,
        payload: expand_placeholders(world, docstring(step)),
    };
    wait_for_describe_parametrizer_beside(
        world,
        &duration,
        &parametrizer,
        reader,
        DescribeParametrizerExpectation::NoTransition,
        Some(keys_in_use),
    )
    .await;
}

/// The node that runs one partition of a parametrizer, as the parametrizer's last description names
/// it. The cluster status lists no parametrizer.
#[then(
    expr = "the owner of partition {int} of parametrizer {string} in the last command output is \
            saved as placeholder {string}"
)]
async fn then_parametrizer_partition_owner_is_saved(
    world: &mut ScenarioWorld,
    partition: u64,
    parametrizer: String,
    placeholder: String,
) {
    let parametrizer = expand_placeholders(world, &parametrizer);
    let output = world
        .last_command_output
        .as_deref()
        .assured("a preceding step described the parametrizer");
    let prefix = format!("parametrizer {parametrizer} partition {partition}: owner=");
    let mut owner = None;
    for line in output.lines() {
        if let Some(rest) = line.trim().strip_prefix(&prefix) {
            owner = rest.split_whitespace().next();
        }
    }
    let Some(owner) = owner else {
        panic!("the description names who owns partition {partition} of {parametrizer}: {output}");
    };
    let owner = owner.to_string();
    world.placeholders.insert(placeholder, owner);
}

/// Lines of the description the leader of a real-process cluster gives, each with the owner it names.
#[then(
    expr = "within {string} DESCRIBE PARAMETRIZER {string} on the server process cluster contains"
)]
async fn then_server_process_cluster_describe_parametrizer_contains(
    world: &mut ScenarioWorld,
    duration: String,
    parametrizer: String,
    #[step] step: &Step,
) {
    let lines = listed_lines(world, step);
    wait_for_describe_parametrizer(
        world,
        &duration,
        &parametrizer,
        DescribeParametrizerReader::ServerProcessLeader,
        DescribeParametrizerExpectation::Lines(lines),
    )
    .await;
}

/// The moves of a parametrizer's units as the leader of a real-process cluster reports them.
#[then(
    expr = "within {string} DESCRIBE PARAMETRIZER {string} on the server process cluster reports \
            these moves, whatever their owners"
)]
async fn then_server_process_cluster_reports_parametrizer_moves(
    world: &mut ScenarioWorld,
    duration: String,
    parametrizer: String,
    #[step] step: &Step,
) {
    let lines = listed_lines(world, step);
    wait_for_describe_parametrizer(
        world,
        &duration,
        &parametrizer,
        DescribeParametrizerReader::ServerProcessLeader,
        DescribeParametrizerExpectation::LinesWhateverTheirOwners(lines),
    )
    .await;
}

#[then(
    expr = "within {string} DESCRIBE PARAMETRIZER {string} on the server process cluster reports \
            no partition transition"
)]
async fn then_server_process_cluster_reports_no_partition_transition(
    world: &mut ScenarioWorld,
    duration: String,
    parametrizer: String,
) {
    wait_for_describe_parametrizer(
        world,
        &duration,
        &parametrizer,
        DescribeParametrizerReader::ServerProcessLeader,
        DescribeParametrizerExpectation::NoTransition,
    )
    .await;
}

/// How long a unit may take to come to a takeover once keys moved to it. Units look for their moved
/// keys in every maintenance pass and when a record asks for one.
const TAKEOVER_BUDGET: Duration = Duration::from_secs(60);

/// The parametrizer or relay of the scenario's domain whose units take moved keys over.
fn claiming_entity(world: &ScenarioWorld, kind: &str, name: &str) -> nervix_models::DomainNodeRef {
    let kind = match kind {
        "parametrizer" => nervix_models::ModelKind::Parametrizer,
        "relay" => nervix_models::ModelKind::Relay,
        other => panic!("a parametrizer and a relay take moved keys over, not a '{other}'"),
    };
    let domain = world
        .domain
        .parse::<nervix_models::DomainName>()
        .assured("the scenario creates a valid domain");
    let name = expand_placeholders(world, name)
        .parse::<nervix_models::ModelName>()
        .assured("the scenario names a valid entity");
    nervix_models::DomainNodeRef::node_in(domain, kind, name)
}

/// No unit of the entity asks another unit for a key that moved to it, until the scenario lets the
/// takeovers go on.
#[given(expr = "the takeovers of moved keys by {word} {string} are held back")]
fn given_takeovers_are_held_back(world: &mut ScenarioWorld, kind: String, name: String) {
    let entity = claiming_entity(world, &kind, &name);
    world.fault_injection.hold_partition_takeovers(entity);
}

#[then(expr = "a takeover of moved keys by {word} {string} is held back")]
async fn then_a_takeover_is_held_back(world: &mut ScenarioWorld, kind: String, name: String) {
    let entity = claiming_entity(world, &kind, &name);
    let held = world
        .fault_injection
        .wait_for_held_partition_takeover(&entity);
    nervix_primitives::time::timeout(TAKEOVER_BUDGET, held)
        .await
        .unwrap_or_else(|_| panic!("no unit of {entity:?} came to a takeover of a moved key"));
}

#[when(expr = "the takeovers of moved keys by {word} {string} go on")]
fn when_takeovers_go_on(world: &mut ScenarioWorld, kind: String, name: String) {
    let entity = claiming_entity(world, &kind, &name);
    world.fault_injection.release_partition_takeovers(&entity);
}

/// How a step names the kind of a processor whose units take moved keys over with their state.
#[derive(Debug, Clone, Copy, cucumber::Parameter, strum::EnumString)]
#[param(name = "moving_processor", regex = "window processor|WASM processor")]
enum MovingProcessorKind {
    #[strum(serialize = "window processor")]
    Window,
    #[strum(serialize = "WASM processor")]
    Wasm,
}

impl MovingProcessorKind {
    /// The processor of the scenario's domain named `name`.
    fn processor(self, world: &ScenarioWorld, name: &str) -> nervix_models::DomainNodeRef {
        match self {
            Self::Window => window_processor_ref(world, name),
            Self::Wasm => wasm_processor_ref(world, name),
        }
    }
}

/// The processor's next claim of a moved key stops once the key's holder released it and before
/// the claiming unit installs its state, wherever that unit runs.
#[when(expr = "the next partition install of {moving_processor} {string} is held")]
fn when_partition_install_is_held(
    world: &mut ScenarioWorld,
    kind: MovingProcessorKind,
    name: String,
) {
    let processor = kind.processor(world, &name);
    world
        .fault_injection
        .pause_processor_partition_install(processor);
}

#[then(
    expr = "within {string} the partition install of {moving_processor} {string} reaches its hold"
)]
async fn then_partition_install_reaches_its_hold(
    world: &mut ScenarioWorld,
    duration: String,
    kind: MovingProcessorKind,
    name: String,
) {
    let duration = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let processor = kind.processor(world, &name);
    nervix_primitives::time::timeout(
        duration,
        world
            .fault_injection
            .wait_for_processor_partition_install(&processor),
    )
    .await
    .unwrap_or_else(|_| {
        panic!("the partition install of {processor:?} did not reach its hold within {duration:?}")
    });
}

#[when(expr = "the held partition install of {moving_processor} {string} is released")]
fn when_held_partition_install_is_released(
    world: &mut ScenarioWorld,
    kind: MovingProcessorKind,
    name: String,
) {
    let processor = kind.processor(world, &name);
    world
        .fault_injection
        .release_processor_partition_install(&processor);
}

/// The partitions `SHOW CLUSTER STATUS` schedules for one processor or relay: while a
/// parametrizer's keys move, an entity that keeps state per key keeps the units of the previous
/// count as holding units.
#[then(expr = "the last cluster status schedules {int} partitions of {word} {string}")]
async fn then_last_cluster_status_schedules_partitions(
    world: &mut ScenarioWorld,
    expected: u64,
    kind: String,
    name: String,
) {
    let name = expand_placeholders(world, &name);
    let status = world
        .last_command_output
        .as_deref()
        .assured("SHOW CLUSTER STATUS ran before its partition assertion");
    let placements = crate::ingestor_instances::UnitPlacements::from_status(
        status,
        &world.domain,
        &kind,
        &name,
        "partition:",
    );
    let expected_partitions = (0..expected).collect::<BTreeSet<_>>();
    assert_eq!(
        placements.indexes(),
        expected_partitions,
        "{kind} '{name}' must be scheduled as partitions {expected_partitions:?}: {status}"
    );
}
