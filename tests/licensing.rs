//! Public observations of the cluster's licensing policy.
//!
//! Layer: test harness.
//! - **Owns.** Assertions over the public licensing description and plan fixtures.
//! - **Depends on.** Scenario sessions, cluster fixtures and public observations.
//! - **Must not know.** Policy evaluation, stored records or admission implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the public licensing scenarios")
)]

use std::time::Duration;

use cucumber::{gherkin::Step, given, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::Client;
use nervix_consensus::LicensingWrite;
use nervix_primitives::time::{Instant, sleep, timeout};

use super::{
    ScenarioWorld, common::status_request::STATUS_WAIT_BUDGET, docstring, expand_placeholders,
};
mod capabilities;
mod notifications;

/// The environment variable holding the production smoke-test account's license key, which only the
/// `licensing-smoke` CI job and an operator running `just test-licensing-production-smoke` set.
const PRODUCTION_SMOKE_KEY: &str = "NERVIX_LICENSING_SMOKE_KEY";

/// Activates the production smoke-test account's license. The key never enters the scenario text,
/// the scenario's state or a message: a failure reports the server's answer or the client's error.
#[when("the leader node activates the production smoke-test license as ephemeral")]
async fn activate_production_smoke_license(world: &mut ScenarioWorld) {
    let Ok(key) = std::env::var(PRODUCTION_SMOKE_KEY) else {
        panic!("{PRODUCTION_SMOKE_KEY} must hold the production smoke-test account's license key");
    };
    assert!(
        !key.is_empty() && !key.contains('\''),
        "{PRODUCTION_SMOKE_KEY} must hold one license key without quotes"
    );
    let leader = super::current_leader_node(world).await;
    let uri = world
        .cluster()
        .grpc_uri(&leader)
        .assured("the scenario started its leader node");
    let client = Client::connect_with_options(
        &uri,
        None,
        super::client_connect_options(&uri).assured("the fixture provides native TLS"),
    )
    .await
    .assured("the public native client connects without selecting a domain");
    let statement = format!("ACTIVATE LICENSE EPHEMERAL WITH KEY '{key}';");
    let outcome = match client.execute(statement).await {
        Ok(outcome) => outcome,
        Err(error) => panic!("the production smoke-test activation could not be sent: {error:#}"),
    };
    assert!(
        outcome.succeeded(),
        "the production smoke-test activation failed: {}",
        outcome.message
    );
    world.last_command_output = Some(outcome.message);
}

/// The licensing proposal a scenario names.
fn licensing_write(name: &str) -> LicensingWrite {
    match name {
        "licensing time" => LicensingWrite::TimeAdvance,
        "licensing stop" => LicensingWrite::StopRequest,
        "license activation" => LicensingWrite::Activation,
        "refreshed license decision" => LicensingWrite::RefreshedDecision,
        "trust installation" => LicensingWrite::Trust,
        "license release" => LicensingWrite::Release,
        "release confirmation" => LicensingWrite::ReleaseConfirmation,
        "key rotation start" => LicensingWrite::RotationStart,
        "key rotation completion" => LicensingWrite::RotationCompletion,
        "key rotation abandonment" => LicensingWrite::RotationAbandonment,
        _ => panic!("undeclared licensing proposal {name}"),
    }
}

#[given(
    expr = "node {string} refuses its next {string} proposal because it cannot confirm its lease"
)]
async fn arm_licensing_lease_refusal(world: &mut ScenarioWorld, node: String, proposal: String) {
    let node = expand_placeholders(world, &node);
    let node = super::common::cluster::node_name(&node);
    world
        .fault_injection
        .refuse_next_licensing_write_as_lapsed_lease(&node, licensing_write(&proposal))
        .await;
}

#[given(expr = "the next background command observes node {string} refuse its {string} proposal")]
fn observe_next_licensing_lease_refusal(world: &mut ScenarioWorld, node: String, proposal: String) {
    let node = expand_placeholders(world, &node);
    world.command_probes.observe_next_licensing_refusal(
        super::common::cluster::node_name(&node),
        licensing_write(&proposal),
    );
}

#[given(expr = "on three nodes, node {string} has a lease lapse before its armed {string} refusal")]
async fn precede_licensing_refusal_with_a_lapse(
    world: &mut ScenarioWorld,
    node: String,
    proposal: String,
) {
    if world.cluster().node_ids().len() != 3 {
        return;
    }
    let node = expand_placeholders(world, &node);
    let node = super::common::cluster::node_name(&node);
    world
        .fault_injection
        .refuse_licensing_write_after_unobserved_lapse(&node, licensing_write(&proposal))
        .await;
}

#[then(expr = "node {string} refused its {string} proposal because it could not confirm its lease")]
async fn observe_licensing_lease_refusal(
    world: &mut ScenarioWorld,
    node: String,
    proposal: String,
) {
    let node = expand_placeholders(world, &node);
    let node = super::common::cluster::node_name(&node);
    let write = licensing_write(&proposal);
    timeout(STATUS_WAIT_BUDGET, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let refused = world
                .fault_injection
                .licensing_write_refused_as_lapsed_lease(&node, write)
                .await;
            if refused {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("node '{node}' did not attempt the {proposal} at the armed proposal boundary")
    });
}

#[then(
    expr = "on three nodes, node {string} refused its {string} proposal because it could not \
            confirm its lease"
)]
async fn observe_three_node_licensing_lease_refusal(
    world: &mut ScenarioWorld,
    node: String,
    proposal: String,
) {
    if world.cluster().node_ids().len() == 3 {
        observe_licensing_lease_refusal(world, node, proposal).await;
    }
}

#[given(expr = "on three nodes, node {string} stops receiving fresh majority confirmation")]
async fn delay_licensing_leader_confirmation(world: &mut ScenarioWorld, node: String) {
    if world.cluster().node_ids().len() != 3 {
        return;
    }
    let node = expand_placeholders(world, &node);
    let (leader, term) = world
        .cluster()
        .current_leadership(&node)
        .await
        .assured("the scenario can observe the leader before disrupting replies");
    assert_eq!(node, leader);
    world
        .placeholders
        .insert("licensing_leader_term".to_owned(), term.to_string());
    let timings =
        nervix_consensus::RaftTimings::resolve(Some(world.cluster_config.raft_heartbeat_interval))
            .assured("the fixture's heartbeat interval is supported");
    let lease = timings.election_timeout_max();
    for follower in world.cluster().node_ids() {
        if follower != node {
            world
                .fault_injection
                .set_consensus_heartbeat_response_delay(
                    &super::common::cluster::node_name(&follower),
                    lease * 4,
                );
        }
    }
    // Requests reach the followers before their replies wait, so they keep hearing this term.
    sleep(lease + timings.heartbeat_interval()).await;
}

#[given(expr = "on three nodes, node {string} refuses the next {string} proposal")]
async fn arm_three_node_licensing_lease_refusal(
    world: &mut ScenarioWorld,
    node: String,
    proposal: String,
) {
    if world.cluster().node_ids().len() == 3 {
        arm_licensing_lease_refusal(world, node, proposal).await;
    }
}

#[when(expr = "on three nodes, majority replies to node {string} resume in the same term")]
async fn restore_licensing_leader_confirmation(world: &mut ScenarioWorld, node: String) {
    if world.cluster().node_ids().len() != 3 {
        return;
    }
    let node = expand_placeholders(world, &node);
    let (leader, term) = world
        .cluster()
        .current_leadership(&node)
        .await
        .assured("the scenario can observe the leader while replies are delayed");
    assert_eq!(node, leader);
    assert_eq!(
        world.placeholders["licensing_leader_term"],
        term.to_string()
    );
    for follower in world.cluster().node_ids() {
        if follower != node {
            world
                .fault_injection
                .set_consensus_heartbeat_response_delay(
                    &super::common::cluster::node_name(&follower),
                    Duration::ZERO,
                );
        }
    }
}

/// The node keeps replicating while it holds the entry back, so leadership can move to it before it
/// applied what its predecessor committed.
#[given(expr = "node {string} holds back its application of the next committed {string}")]
fn hold_back_licensing_application(world: &mut ScenarioWorld, node: String, write: String) {
    let node = expand_placeholders(world, &node);
    let node = super::common::cluster::node_name(&node);
    world
        .fault_injection
        .hold_next_licensing_application(&node, licensing_write(&write));
}

#[then(expr = "node {string} holds back its application of the committed {string}")]
async fn observe_held_licensing_application(
    world: &mut ScenarioWorld,
    node: String,
    write: String,
) {
    let node = expand_placeholders(world, &node);
    let node = super::common::cluster::node_name(&node);
    let held = licensing_write(&write);
    timeout(STATUS_WAIT_BUDGET, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if world
                .fault_injection
                .holds_licensing_application(&node, held)
            {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("node '{node}' was handed no committed {write} to apply"));
}

/// The answer of the background request, which sent one command and kept what it was answered, as
/// an operator's client reads it before it decides what to do next.
async fn refused_background_request(
    world: &mut ScenarioWorld,
) -> nervix_client_wire::CommandOutcome {
    let request = world
        .background_command_result
        .take()
        .verified("the preceding step started a background command request");
    timeout(STATUS_WAIT_BUDGET, request)
        .await
        .assured("the refused command is answered within the request budget")
        .assured("the background command task is owned by this scenario")
        .unwrap_or_else(|error| panic!("background command request transport failed: {error}"))
}

#[then("the background command request is refused because the leader could not confirm its lease")]
async fn background_request_refused_for_unconfirmed_lease(world: &mut ScenarioWorld) {
    let outcome = refused_background_request(world).await;
    let nervix_client_wire::CommandDisposition::NotLeader(redirect) = &outcome.disposition else {
        panic!("a leader that could not confirm its lease fails no command: {outcome:?}");
    };
    assert_eq!(
        redirect.leader, None,
        "a leader that could not confirm its lease names no other leader: {outcome:?}"
    );
    assert!(
        outcome.diagnostics.iter().any(|diagnostic| {
            diagnostic
                .message
                .starts_with("the leader could not confirm its lease in term ")
        }),
        "the answer must say that the leader could not confirm its lease: {outcome:?}"
    );
}

/// The node answers while its successor may still be unknown to it, so the redirect names the
/// leader or none.
#[then("the background command request is refused because leadership moved")]
async fn background_request_refused_for_moved_leadership(world: &mut ScenarioWorld) {
    let outcome = refused_background_request(world).await;
    assert!(
        matches!(
            outcome.disposition,
            nervix_client_wire::CommandDisposition::NotLeader(_)
        ),
        "a node that no longer leads fails no command: {outcome:?}"
    );
    assert!(
        !outcome
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.message.contains("could not confirm its lease")),
        "a leadership move is not an unconfirmed lease: {outcome:?}"
    );
}

#[then(expr = "the last command request failed with {string}")]
fn last_command_request_failed_with(world: &mut ScenarioWorld, expected: String) {
    assert_eq!(
        world.last_command_disposition,
        Some(nervix_client_wire::CommandDisposition::Failed),
        "the command must have a definitive failure"
    );
    let error = world
        .last_command_error
        .as_deref()
        .verified("a failed command request retains its message");
    assert!(
        error.contains(&expected),
        "expected a failure containing {expected:?}, got: {error}"
    );
}

#[then(expr = "node {string} eventually describes this license without a selected domain")]
async fn observe_license(world: &mut ScenarioWorld, node: String, #[step] step: &Step) {
    observe_license_within(world, node, docstring(step), STATUS_WAIT_BUDGET).await;
}

#[then(expr = "within {string} node {string} describes this license without a selected domain")]
async fn observe_license_with_budget(
    world: &mut ScenarioWorld,
    budget: String,
    node: String,
    #[step] step: &Step,
) {
    let budget =
        super::parse_duration_text(&budget).assured("the licensing observation has a valid bound");
    let started = Instant::now();
    observe_license_within(world, node, docstring(step), budget).await;
    eprintln!(
        "The licensing deadline was visible after {:?}.",
        started.elapsed()
    );
}

async fn observe_license_within(
    world: &mut ScenarioWorld,
    node: String,
    expected: &str,
    budget: Duration,
) {
    let node = expand_placeholders(world, &node);
    let expected = expand_placeholders(world, expected);
    let uri = world
        .cluster()
        .grpc_uri(&node)
        .assured("the scenario started this node");
    let mut last = None;
    let observed = timeout(budget, async {
        let client = Client::connect_with_options(
            &uri,
            None,
            super::client_connect_options(&uri).assured("the fixture provides native TLS"),
        )
        .await
        .assured("the public native client connects without selecting a domain");
        loop {
            nervix_primitives::task::consume_budget().await;
            let outcome = client
                .execute("DESCRIBE LICENSE;")
                .await
                .assured("the licensing request completes");
            let matches = outcome.succeeded()
                && expected
                    .lines()
                    .filter(|line| !line.trim().is_empty())
                    .all(|line| outcome.message.lines().any(|actual| actual == line));
            last = Some(outcome);
            if matches {
                break;
            }
            nervix_primitives::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    let outcome = last
        .unwrap_or_else(|| panic!("no description of node '{node}' completed within {budget:?}"));
    assert!(
        observed.is_ok(),
        "license description did not contain {expected:?}: {}",
        outcome.message
    );
    world.last_command_output = Some(outcome.message.clone());
    world.last_client_outcome = Some(outcome);
}

#[then("the last license inspection has typed cluster scope")]
fn typed_scope(world: &mut ScenarioWorld) {
    use nervix_client_wire::{StateInspectionEntity, StateInspectionResult};
    let outcome = world
        .last_client_outcome
        .as_ref()
        .verified("a native description completed");
    let state = outcome
        .state
        .as_ref()
        .verified("the server supplied its typed observation");
    assert_eq!(state.entity, StateInspectionEntity::ClusterLicense);
    assert_eq!(
        state
            .display_text()
            .assured("the typed observation renders"),
        outcome.message
    );
    let host = nervix_client_host::Inspection::new(state.as_ref().clone());
    assert_eq!(host.domain(), None);
    assert_eq!(host.entity_kind(), "LICENSE");
    assert_eq!(host.entity_name(), None);
    let StateInspectionResult::Page(page) = &state.result else {
        panic!("the completed licensing observation is a page");
    };
    assert_eq!(page.unit_count, 1);
    // One summary row and one per catalog capability (licensing.dummy, storage.encryption, its
    // four external key providers, audit.log and audit.log.streaming), no transition.
    assert_eq!(page.counts.rows, 9);
    assert_eq!(page.counts.branches, 0);
    let section_names: Vec<&str> = page.units[0]
        .sections
        .iter()
        .map(|section| section.name.as_str())
        .collect();
    assert_eq!(section_names, ["summary", "capabilities", "transitions"]);
    assert_eq!(page.units[0].unit, nervix_models::Unit::SINGLE);
    assert_eq!(page.units[0].origin.node.node_id(), &page.units[0].owner);
    for section in &page.units[0].sections {
        assert!(section.schema.parametrization.is_none());
        for frame in &section.frames {
            frame
                .conform(&section.schema)
                .assured("every typed frame conforms");
        }
    }
}

/// Each line names a section of the last license inspection, one of its columns and that column's
/// Row type, `string`, `u64`, `bool` or `datetime`, ending in `?` when its cells may be null, and
/// may end with the value the section's first row holds in it, a null cell reading `none`.
#[then("the last license inspection reports these typed facts")]
fn typed_license_facts(world: &mut ScenarioWorld, #[step] step: &Step) {
    use nervix_client_wire::{CellView, StateInspectionResult};
    let expected = expand_placeholders(world, docstring(step));
    let outcome = world
        .last_client_outcome
        .as_ref()
        .verified("a native description completed");
    let state = outcome
        .state
        .as_ref()
        .verified("the server supplied its typed observation");
    let StateInspectionResult::Page(page) = &state.result else {
        panic!("the completed licensing observation is a page");
    };
    let unit = page
        .units
        .first()
        .verified("a licensing page holds its one unit");
    for line in expected.lines() {
        let words: Vec<&str> = line.split_whitespace().collect();
        let [section_name, column, declared, value @ ..] = words.as_slice() else {
            if words.is_empty() {
                continue;
            }
            panic!("a typed fact names its section, its column and its type: {line:?}");
        };
        let Some(section) = unit
            .sections
            .iter()
            .find(|section| section.name == *section_name)
        else {
            panic!("the license inspection has no `{section_name}` section");
        };
        let Some((index, field)) = section
            .schema
            .fields
            .iter()
            .enumerate()
            .find(|(_, field)| field.name.as_str() == *column)
        else {
            panic!(
                "the `{section_name}` section has no `{column}` column: {:?}",
                section.schema.fields
            );
        };
        let (type_name, optional) = match declared.strip_suffix('?') {
            Some(type_name) => (type_name, true),
            None => (*declared, false),
        };
        let ty = match type_name {
            "string" => nervix_models::ParseAsType::String,
            "u64" => nervix_models::ParseAsType::U64,
            "bool" => nervix_models::ParseAsType::Bool,
            "datetime" => nervix_models::ParseAsType::Datetime,
            other => panic!("unknown typed fact type {other:?} in {line:?}"),
        };
        assert_eq!(
            (&field.ty, field.optional),
            (&ty, optional),
            "the type of `{section_name}.{column}`"
        );
        if value.is_empty() {
            continue;
        }
        let Some(row) = section
            .frames
            .first()
            .and_then(|frame| frame.batch().rows().next())
        else {
            panic!("the `{section_name}` section has no row to read `{column}` from");
        };
        let rendered = match row.get(index) {
            Some(CellView::String(text)) => text.to_owned(),
            Some(CellView::U64(count)) => count.to_string(),
            Some(CellView::Bool(flag)) => flag.to_string(),
            Some(CellView::Datetime(at)) => at.to_string(),
            Some(CellView::Null) => "none".to_owned(),
            other => panic!("`{section_name}.{column}` holds an unexpected cell {other:?}"),
        };
        assert_eq!(
            rendered,
            value.join(" "),
            "the value of `{section_name}.{column}`"
        );
    }
}

#[then("the license description contains these lines")]
fn description_contains(world: &mut ScenarioWorld, #[step] step: &Step) {
    let expected = expand_placeholders(world, docstring(step));
    let output = world
        .last_command_output
        .as_deref()
        .verified("the preceding public description produced output");
    for line in expected.lines().filter(|line| !line.trim().is_empty()) {
        assert!(
            output.lines().any(|actual| actual == line),
            "missing licensing line {line:?} in {output}"
        );
    }
}

/// Check the complete free-mode metric contract from one successful public scrape.
/// A missing sample differs from a zero, including the optional committed decision and deadlines.
#[then(expr = "node {string} licensing metrics match the free policy")]
async fn free_metrics(world: &mut ScenarioWorld, node: String) {
    let node = expand_placeholders(world, &node);
    let url = world
        .cluster()
        .observability_metrics_url(&node)
        .assured("the scenario started this metrics listener");
    let client = reqwest::Client::new();
    let mut last = String::new();
    let outcome = timeout(STATUS_WAIT_BUDGET, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let response = client
                .get(&url)
                .send()
                .await
                .assured("the public metrics listener answers")
                .error_for_status()
                .assured("the public metrics scrape succeeds");
            last = response.text().await.assured("the scrape is valid text");
            if free_metric_contract(&last) {
                break;
            }
            nervix_primitives::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        outcome.is_ok(),
        "free licensing metric contract missing from {last}"
    );
}

fn free_metric_contract(body: &str) -> bool {
    let sample = |name: &str| {
        body.lines().find_map(|line| {
            line.strip_prefix(name)
                .and_then(|suffix| suffix.strip_prefix(' '))
                .and_then(|value| value.parse::<f64>().ok())
        })
    };
    for state in [
        "free",
        "licensed_fresh",
        "licensed_due",
        "licensed_overdue",
        "lapsed",
        "stopped",
        "releasing",
        "degraded",
    ] {
        if sample(&format!("nervix_licensing_state{{state=\"{state}\"}}"))
            != Some(if state == "free" { 1.0 } else { 0.0 })
        {
            return false;
        }
    }
    for operation in [
        "activation.create",
        "activation.refresh",
        "activation.release",
        "activation.rotate_key",
        "events.subscribe",
    ] {
        for outcome in [
            "committed",
            "rejected_by_cluster",
            "refused_by_service",
            "unreachable",
            "timeout",
        ] {
            if sample(&format!(
                "nervix_licensing_requests_total{{operation=\"{operation}\",outcome=\"{outcome}\"\
                 }}"
            )) != Some(0.0)
            {
                return false;
            }
        }
    }
    sample("nervix_licensing_stream_connected") == Some(0.0)
        && sample("nervix_licensing_transitions_active") == Some(0.0)
        && sample("nervix_licensing_licensing_time_seconds")
            .is_some_and(|value| value.is_finite() && value > 0.0)
        && !body.lines().any(|line| {
            line.starts_with("nervix_licensing_decision_revision ")
                || line.starts_with("nervix_licensing_deadline_timestamp_seconds{")
        })
}

#[given("an HTTPS licensing test service is available")]
async fn start_licensing_service(world: &mut ScenarioWorld) {
    let service = nervix_licensing_test_service::Service::start(chrono::Utc::now())
        .await
        .assured("real signed HTTPS fixture starts");
    world.cluster_config.licensing_test_support =
        nervix_server::ConfiguredLicensingTestSupport::new(
            service.address().clone(),
            service.trust_bundle().await,
            service
                .ca_file()
                .to_str()
                .verified("fixture path is UTF-8")
                .to_owned(),
        );
    world.licensing_service = Some(service);
}

#[then("the licensing service has received no requests")]
async fn no_licensing_requests(world: &mut ScenarioWorld) {
    assert_eq!(
        world
            .licensing_service
            .as_ref()
            .verified("fixture started")
            .request_count()
            .await,
        0
    );
}

async fn leader_license_client(world: &ScenarioWorld) -> Client {
    let node = world
        .cluster()
        .wait_for_leader_among_running()
        .await
        .assured("cluster has a writable leader");
    let uri = world
        .cluster()
        .grpc_uri(&node)
        .assured("leader has a native endpoint");
    Client::connect_with_options(
        &uri,
        None,
        super::client_connect_options(&uri).assured("native TLS options"),
    )
    .await
    .assured("native licensing session connects")
}

async fn current_license(world: &ScenarioWorld) -> std::collections::BTreeMap<String, String> {
    let client = leader_license_client(world).await;
    let outcome = client
        .execute("DESCRIBE LICENSE;")
        .await
        .assured("public license inspection completes");
    assert!(outcome.succeeded(), "{}", outcome.message);
    inspected_license_fields(
        &outcome.message,
        outcome
            .state
            .as_ref()
            .verified("inspection includes typed rows"),
    )
}

fn inspected_license_fields(
    message: &str,
    state: &nervix_client_wire::StateInspection,
) -> std::collections::BTreeMap<String, String> {
    let mut fields = license_fields(message);
    let nervix_client_wire::StateInspectionResult::Page(page) = &state.result else {
        panic!("license inspection returned a page");
    };
    for unit in &page.units {
        for section in &unit.sections {
            for frame in &section.frames {
                for row in frame.batch().rows() {
                    for (index, field) in section.schema.fields.iter().enumerate() {
                        let value = match row.get(index) {
                            Some(nervix_client_wire::CellView::Datetime(value)) => {
                                Some(value.into_datetime().to_rfc3339())
                            }
                            Some(nervix_client_wire::CellView::U64(value)) => {
                                Some(value.to_string())
                            }
                            Some(nervix_client_wire::CellView::String(value)) => {
                                Some(value.to_owned())
                            }
                            Some(nervix_client_wire::CellView::Bool(value)) => {
                                Some(value.to_string())
                            }
                            Some(nervix_client_wire::CellView::Null) => Some("none".to_owned()),
                            _ => None,
                        };
                        if let Some(value) = value {
                            fields.insert(field.name.as_str().replace('_', " "), value);
                        }
                    }
                }
            }
        }
    }
    fields
}

fn license_fields(message: &str) -> std::collections::BTreeMap<String, String> {
    message
        .lines()
        .filter_map(|line| line.split_once(": "))
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect()
}

#[then(expr = "every node has the license decision saved as placeholder {string}")]
async fn every_node_license_matches(world: &mut ScenarioWorld, name: String) {
    for node in world.cluster().node_ids() {
        node_license_matches(world, node, name.clone()).await;
    }
}

#[then(expr = "node {string} reports the licensing service refusal {string}")]
async fn observe_service_refusal(world: &mut ScenarioWorld, node: String, code: String) {
    let uri = world
        .cluster()
        .grpc_uri(&node)
        .assured("observer endpoint exists");
    let client = Client::connect_with_options(
        &uri,
        None,
        super::client_connect_options(&uri).assured("native TLS options"),
    )
    .await
    .assured("observer session connects");
    timeout(STATUS_WAIT_BUDGET, async {
        loop {
            let outcome = client
                .execute("DESCRIBE LICENSE;")
                .await
                .assured("public inspection completes");
            assert!(outcome.succeeded(), "{}", outcome.message);
            let fields = inspected_license_fields(
                &outcome.message,
                outcome.state.as_ref().verified("typed inspection"),
            );
            if fields.get("connectivity").map(String::as_str) == Some("refusing")
                && fields.get("connectivity refusal") == Some(&code)
                && fields.contains_key("connectivity since")
            {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .assured("typed refusal reaches the leader or its follower publication");
}

/// The inspection helper normalizes its typed UTC datetime cells, independently of display text.
fn public_license_timestamp(value: &str) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(value)
        .assured("the typed public timestamp was normalized as RFC3339")
        .with_timezone(&chrono::Utc)
}

#[when("a persistent license is activated through the running quorum")]
async fn activate_running_quorum(world: &mut ScenarioWorld) {
    let client = leader_license_client(world).await;
    let outcome = client
        .execute("ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';")
        .await
        .assured("activation reaches the running quorum");
    assert!(outcome.succeeded(), "{}", outcome.message);
}

#[then(expr = "the committed license decision is saved as placeholder {string}")]
async fn save_decision(world: &mut ScenarioWorld, name: String) {
    let license = timeout(STATUS_WAIT_BUDGET, async {
        loop {
            let license = current_license(world).await;
            if license.get("verification").map(String::as_str) == Some("verified") {
                break license;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .assured("committed verified activation reaches public inspection");
    world.placeholders.insert(
        name,
        serde_json::to_string(&license).assured("observation serializes"),
    );
}

fn saved_license(world: &ScenarioWorld, name: &str) -> std::collections::BTreeMap<String, String> {
    serde_json::from_str(
        world
            .placeholders
            .get(name)
            .verified("license observation was saved"),
    )
    .assured("saved observation parses")
}

#[when("a persistent license is activated with a stable reference")]
async fn stable_activation(world: &mut ScenarioWorld) {
    let client = leader_license_client(world).await;
    let execution = client
        .prepare_execution("ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';")
        .await;
    let outcome = client
        .execute_prepared(&execution)
        .await
        .assured("prepared activation completes");
    assert!(outcome.succeeded(), "{}", outcome.message);
    world.placeholders.insert(
        "license_activation_reference".to_owned(),
        execution.reference().to_string(),
    );
    let count = world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .requests()
        .await
        .len();
    world.placeholders.insert(
        "license_activation_request_count".to_owned(),
        count.to_string(),
    );
}

#[when("the license activation with the same reference is repeated")]
async fn repeat_stable_activation(world: &mut ScenarioWorld) {
    let reference = nervix_models::CommandExecutionReference::parse(
        world
            .placeholders
            .get("license_activation_reference")
            .verified("activation reference was retained")
            .clone(),
    )
    .assured("retained public reference parses");
    let client = leader_license_client(world).await;
    let execution = client
        .prepare_execution("ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';")
        .await
        .with_reference(reference);
    let outcome = client
        .execute_prepared(&execution)
        .await
        .assured("repeated activation completes");
    assert!(outcome.succeeded(), "{}", outcome.message);
    world.placeholders.insert(
        "license_activation_recovered".to_owned(),
        (outcome.origin == Some(nervix_client_core::OutcomeOrigin::Recovered)).to_string(),
    );
}

#[then("the repeated activation recovers its outcome without a service request")]
async fn repeated_activation_is_recovered(world: &mut ScenarioWorld) {
    assert_eq!(
        world
            .placeholders
            .get("license_activation_recovered")
            .map(String::as_str),
        Some("true")
    );
    let before = world
        .placeholders
        .get("license_activation_request_count")
        .verified("first activation request count was retained")
        .parse::<usize>()
        .assured("count is an integer");
    assert_eq!(
        world
            .licensing_service
            .as_ref()
            .verified("fixture started")
            .requests()
            .await
            .len(),
        before
    );
}

#[then(expr = "the committed license decision matches placeholder {string}")]
async fn unchanged_decision(world: &mut ScenarioWorld, name: String) {
    let saved = saved_license(world, &name);
    let current = current_license(world).await;
    let ledger = service_ledger(world).await;
    assert_same_decision(&current, &saved, &ledger);
}

/// The licensing service's request-level record, so a changed decision names what moved it: each
/// verified request with its operation, the requests that consumed a scripted fault, each initial
/// sync the stream sent with the requests recorded before it, and the decision hints sent.
async fn service_ledger(world: &ScenarioWorld) -> String {
    let Some(service) = world.licensing_service.as_ref() else {
        return "no licensing test service".to_owned();
    };
    let requests = service.requests().await;
    let requests = requests
        .iter()
        .map(|request| {
            format!(
                "{} {}",
                request.operation().as_str(),
                request.common().request_id
            )
        })
        .collect::<Vec<_>>();
    /// What the service recorded beside its requests.
    struct Recorded {
        faults: Vec<nervix_licensing_test_service::FaultObservation>,
        syncs: Vec<nervix_licensing_test_service::SyncObservation>,
        hints: u64,
    }
    let Recorded {
        faults,
        syncs,
        hints,
    } = service
        .configure(|model| Recorded {
            faults: model.fault_observations(),
            syncs: model.notification_syncs(),
            hints: model.notification_hints_sent(),
        })
        .await;
    format!(
        "service requests={requests:?}; fault consumers={faults:?}; stream syncs={syncs:?}; \
         decision hints sent={hints}"
    )
}

#[then(
    expr = "the committed license decision matches placeholder {string} with a revoked signing key"
)]
async fn unchanged_decision_with_revoked_key(world: &mut ScenarioWorld, name: String) {
    let mut saved = saved_license(world, &name);
    assert_eq!(
        saved.get("signing key revoked").map(String::as_str),
        Some("false"),
        "the saved decision was verified before revocation"
    );
    saved.insert("signing key revoked".into(), "true".into());
    let current = current_license(world).await;
    let ledger = service_ledger(world).await;
    assert_same_decision(&current, &saved, &ledger);
}

/// The typed facts of the decision a cluster holds and of its verification.
const DECISION_FACTS: [&str; 6] = [
    "decision revision",
    "conditions revision",
    "issued at",
    "received at",
    "verification",
    "signing key revoked",
];

/// The typed facts of the activation binding a cluster holds.
const ACTIVATION_FACTS: [&str; 4] = [
    "activation id",
    "activation kind",
    "activation created at",
    "ephemeral expires at",
];

fn assert_same_activation(
    current: &std::collections::BTreeMap<String, String>,
    saved: &std::collections::BTreeMap<String, String>,
) {
    for field in ACTIVATION_FACTS {
        assert_eq!(current.get(field), saved.get(field), "{field} changed");
    }
}

fn assert_same_decision(
    current: &std::collections::BTreeMap<String, String>,
    saved: &std::collections::BTreeMap<String, String>,
    ledger: &str,
) {
    for field in DECISION_FACTS.into_iter().chain(ACTIVATION_FACTS) {
        assert_eq!(
            current.get(field),
            saved.get(field),
            "{field} changed after rejection; {ledger}"
        );
    }
}

/// The activation id a saved or current public description names.
fn described_activation(observation: &std::collections::BTreeMap<String, String>) -> uuid::Uuid {
    let activation = observation
        .get("activation id")
        .verified("an activated description names its activation");
    uuid::Uuid::parse_str(activation).assured("the public activation id is a UUID")
}

fn described_revision(observation: &std::collections::BTreeMap<String, String>) -> u64 {
    observation
        .get("decision revision")
        .verified("an activated description names its decision revision")
        .parse::<u64>()
        .assured("typed revision renders as u64")
}

#[then("the committed license decision is the licensing service's current decision")]
async fn service_current_decision(world: &mut ScenarioWorld) {
    let current = current_license(world).await;
    let activation = described_activation(&current);
    let service = world.licensing_service.as_ref().verified("fixture started");
    let (held, faults) = service
        .configure(|model| (model.held_decision(activation), model.fault_observations()))
        .await;
    let held = held.verified("the service holds the activation the cluster describes");
    let ledger = service_ledger(world).await;
    assert_eq!(
        current.get("verification").map(String::as_str),
        Some("verified"),
        "{ledger}"
    );
    assert_eq!(
        described_revision(&current),
        held.decision_revision,
        "the committed decision is not the service's current one; {ledger}"
    );
    assert_eq!(
        current.get("conditions revision"),
        Some(&held.conditions.conditions_revision.to_string()),
        "{ledger}"
    );
    assert!(
        faults
            .iter()
            .all(|fault| fault.request_id != held.in_reply_to),
        "the service's current decision answers a request that consumed a scripted fault; {ledger}"
    );
}

#[then(
    expr = "the licensing stream's first sync reported a newer decision than placeholder {string}"
)]
async fn first_sync_reported_newer_decision(world: &mut ScenarioWorld, name: String) {
    let saved = saved_license(world, &name);
    let service = world.licensing_service.as_ref().verified("fixture started");
    let requests = service.requests().await;
    let (faults, syncs) = service
        .configure(|model| (model.fault_observations(), model.notification_syncs()))
        .await;
    let ledger = service_ledger(world).await;
    let Some(sync) = syncs.first() else {
        panic!("the licensing stream sent no sync; {ledger}");
    };
    assert!(
        sync.state.decision_revision > described_revision(&saved),
        "the first sync reported no newer decision; {ledger}"
    );
    let Some(fault) = faults.first() else {
        panic!("no request consumed the scripted fault; {ledger}");
    };
    let Some(refused) = requests
        .iter()
        .position(|request| request.common().request_id == fault.request_id)
    else {
        panic!("the fault consumer is not a recorded request; {ledger}");
    };
    assert!(
        sync.recorded_requests > refused,
        "the first sync was built before the refused request reached the service; {ledger}"
    );
}

#[then(expr = "the committed license decision is newer than placeholder {string}")]
async fn newer_decision(world: &mut ScenarioWorld, name: String) {
    let saved = saved_license(world, &name);
    let saved_revision = described_revision(&saved);
    let current = timeout(STATUS_WAIT_BUDGET, async {
        loop {
            let current = current_license(world).await;
            if current.get("decision revision").is_some_and(|value| {
                value.parse::<u64>().assured("typed revision") > saved_revision
            }) {
                break current;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .assured("newer committed decision reaches public inspection");
    assert_same_activation(&current, &saved);
    assert_eq!(
        current.get("verification").map(String::as_str),
        Some("verified")
    );
}

#[given("the next licensing response has its signature corrupted in transit")]
async fn corrupt_response_signature(world: &mut ScenarioWorld) {
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| {
            model.script(nervix_licensing_test_service::Fault::CorruptResponseSignature)
        })
        .await;
}

fn response_tampering(name: &str) -> nervix_licensing_test_service::Tamper {
    use nervix_licensing_test_service::Tamper;
    match name {
        "signature" => Tamper::Signature,
        "unauthorized_key" => Tamper::UnauthorizedKey,
        "revoked_key" => Tamper::RevokedKey,
        "cluster" => Tamper::Cluster,
        "key" => Tamper::Key,
        "generation" => Tamper::Generation,
        "activation" => Tamper::Activation,
        "revision" => Tamper::Revision,
        "timing" => Tamper::Timing,
        "service" => Tamper::Service,
        "request" => Tamper::Request,
        "earlier_revision" => Tamper::PriorDecision,
        _ => panic!("undeclared signed tampering fixture {name}"),
    }
}

#[given(expr = "the next licensing response has {string} tampering")]
async fn tamper_response(world: &mut ScenarioWorld, name: String) {
    let tamper = response_tampering(&name);
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| model.script(nervix_licensing_test_service::Fault::Tamper(tamper)))
        .await;
}

#[when("an explicit license refresh is refused by decision verification")]
async fn refused_refresh(world: &mut ScenarioWorld) {
    verify_refresh_refusal(world, None).await;
}

#[when(
    expr = "an explicit license refresh with {string} tampering is refused by decision \
            verification"
)]
async fn refused_tampered_refresh(world: &mut ScenarioWorld, name: String) {
    verify_refresh_refusal(world, Some(response_tampering(&name))).await;
}

async fn verify_refresh_refusal(
    world: &mut ScenarioWorld,
    tampering: Option<nervix_licensing_test_service::Tamper>,
) {
    let client = leader_license_client(world).await;
    let peer = world.licensing_service.as_ref().verified("fixture started");
    if let Some(tamper) = tampering {
        peer.configure(|model| model.tamper_committed_refreshes(Some(tamper)))
            .await;
    }
    let outcome = client.execute("REFRESH LICENSE;").await;
    if tampering.is_some() {
        peer.configure(|model| model.tamper_committed_refreshes(None))
            .await;
    }
    let outcome = outcome.assured("refresh has a terminal public outcome");
    let requests = peer.requests().await;
    let faults = peer.configure(|model| model.fault_observations()).await;
    assert_eq!(
        outcome.disposition,
        nervix_client_wire::CommandDisposition::Failed,
        "expected a decision verification refusal: {}; requests={requests:?}; fault \
         consumers={faults:?}",
        outcome.message,
    );
    assert!(
        outcome
            .message
            .contains("licensing response was rejected by the cluster"),
        "{}",
        outcome.message
    );
    world.last_command_output = Some(outcome.message.clone());
    world.last_client_outcome = Some(outcome);
}

#[then(expr = "the licensing request outcome {string} was reported")]
async fn request_outcome(world: &mut ScenarioWorld, outcome: String) {
    let node = world
        .cluster()
        .wait_for_leader_among_running()
        .await
        .assured("writable leader");
    let url = world
        .cluster()
        .observability_metrics_url(&node)
        .assured("metrics endpoint");
    let text = reqwest::get(url)
        .await
        .assured("public metrics scrape")
        .text()
        .await
        .assured("metrics body");
    assert!(
        text.lines()
            .filter(|line| line.starts_with("nervix_licensing_requests_total{")
                && line.contains(&format!("outcome=\"{outcome}\"")))
            .any(|line| line
                .rsplit_once(' ')
                .is_some_and(|(_, value)| value.parse::<f64>().is_ok_and(|value| value >= 1.0))),
        "outcome {outcome} absent in {text}"
    );
}

#[given("an HTTPS licensing test service has bounded offline allowance")]
async fn bounded_service(world: &mut ScenarioWorld) {
    use nervix_licensing_protocol::conditions::{
        ConditionDuration, ConditionValue, OFFLINE_ALLOWANCE,
    };
    start_licensing_service(world).await;
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| {
            let mut plan = model.conditions();
            plan.operating.durations.insert(
                OFFLINE_ALLOWANCE.to_owned(),
                ConditionValue::Known(ConditionDuration::Bounded { seconds: 2_400 }),
            );
            model.plan(plan);
        })
        .await;
}

#[given("an HTTPS licensing test service allows one ephemeral activation")]
async fn one_ephemeral_slot(world: &mut ScenarioWorld) {
    use nervix_licensing_protocol::conditions::{ConditionValue, EPHEMERAL_ACTIVATIONS};
    start_licensing_service(world).await;
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| {
            let mut plan = model.conditions();
            plan.operating.quotas.insert(
                EPHEMERAL_ACTIVATIONS.to_owned(),
                ConditionValue::Known(nervix_licensing_protocol::conditions::Quota::Bounded {
                    value: 1,
                }),
            );
            model.plan(plan);
        })
        .await;
}

/// The server renders an instant through the public timestamp type; the saved observation holds
/// its normalized RFC 3339 form, so the placeholder carries the server's rendering of that instant.
#[then(
    expr = "the ephemeral expiry of license placeholder {string} is saved as placeholder {string}"
)]
fn save_ephemeral_expiry(world: &mut ScenarioWorld, license: String, name: String) {
    let saved = saved_license(world, &license);
    let expiry = public_license_timestamp(
        saved
            .get("ephemeral expires at")
            .verified("the saved activation is ephemeral"),
    );
    let rendered = nervix_models::Timestamp::try_from(expiry)
        .assured("a committed expiry fits the public timestamp coordinate")
        .to_string();
    world.placeholders.insert(name, rendered);
}

#[when("a licensing notice session is opened on the leader node")]
async fn open_notice_session(world: &mut ScenarioWorld) {
    world.licensing_notice_client = Some(leader_license_client(world).await);
}

#[when(expr = "both licensing clocks pass the {string} deadline")]
async fn both_clocks_pass_deadline(world: &mut ScenarioWorld, name: String) {
    let field = match name.as_str() {
        "ephemeral" => "ephemeral expires at",
        "refresh_after" => "refresh after",
        "grants_until" => "grants until",
        _ => panic!("undeclared licensing deadline"),
    };
    let license = current_license(world).await;
    let after = public_license_timestamp(license.get(field).verified("signed deadline is present"))
        .checked_add_signed(chrono::TimeDelta::seconds(1))
        .verified("fixture deadline fits UTC");
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| model.set_time(after))
        .await;
    world.licensing_clock_offset = after
        .signed_duration_since(chrono::Utc::now())
        .to_std()
        .unwrap_or(Duration::ZERO);
    world
        .fault_injection
        .set_licensing_clock_offset(world.licensing_clock_offset);
}

#[then(expr = "the licensing service marks placeholder {string} expired and frees its slot")]
async fn service_expired_activation(world: &mut ScenarioWorld, name: String) {
    let saved = saved_license(world, &name);
    let activation = described_activation(&saved);
    let (expired, occupied) = world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| {
            (
                model.activation_expired(activation),
                model.occupied_activations(nervix_models::ActivationKind::Ephemeral),
            )
        })
        .await;
    assert_eq!(
        expired,
        Some(true),
        "the service still treats the activation as live"
    );
    assert_eq!(occupied, 0, "the expired activation still occupies a slot");
}

#[when("the licensing service becomes unreachable")]
async fn offline(world: &mut ScenarioWorld) {
    world.licensing_notice_client = Some(leader_license_client(world).await);
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .set_online(false);
}

#[when("the licensing service becomes reachable")]
fn online(world: &mut ScenarioWorld) {
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .set_online(true);
}

#[when(expr = "the cluster licensing clock passes the {string} deadline")]
async fn pass_deadline(world: &mut ScenarioWorld, name: String) {
    let license = current_license(world).await;
    let field = match name.as_str() {
        "overdue" => "overdue at",
        "valid_until" => "valid until",
        "refresh_after" => "refresh after",
        "ephemeral" => "ephemeral expires at",
        "grants_until" => "grants until",
        "term" => "term ends at",
        "transition" => "effective until",
        _ => panic!("undeclared licensing deadline"),
    };
    let deadline =
        public_license_timestamp(license.get(field).verified("signed deadline is present"));
    set_licensing_clock_after(world, deadline);
}

/// Moves the cluster's licensing clock `seconds` further ahead of physical time than it is now.
#[when(expr = "the cluster licensing clock moves {int} seconds ahead")]
fn advance_licensing_clock(world: &mut ScenarioWorld, seconds: u64) {
    world.licensing_clock_offset = world
        .licensing_clock_offset
        .checked_add(Duration::from_secs(seconds))
        .verified("a scenario moves the licensing clock by a bounded amount");
    world
        .fault_injection
        .set_licensing_clock_offset(world.licensing_clock_offset);
}

#[when(expr = "the cluster licensing clock passes the expiry of saved license {string}")]
fn pass_saved_deadline(world: &mut ScenarioWorld, name: String) {
    let license = saved_license(world, &name);
    let deadline = public_license_timestamp(
        license
            .get("ephemeral expires at")
            .verified("the scenario saved an ephemeral activation with its expiry"),
    );
    set_licensing_clock_after(world, deadline);
}

fn set_licensing_clock_after(world: &mut ScenarioWorld, deadline: chrono::DateTime<chrono::Utc>) {
    let after = deadline
        .checked_add_signed(chrono::TimeDelta::seconds(1))
        .verified("fixture deadline fits UTC");
    world.licensing_clock_offset = after
        .signed_duration_since(chrono::Utc::now())
        .to_std()
        .unwrap_or(Duration::ZERO);
    world
        .fault_injection
        .set_licensing_clock_offset(world.licensing_clock_offset);
}

#[when("both licensing clocks pass the refresh deadline")]
async fn automatic_refresh_deadline(world: &mut ScenarioWorld) {
    let license = current_license(world).await;
    let deadline = public_license_timestamp(
        license
            .get("refresh after")
            .verified("signed refresh deadline is present"),
    )
    .checked_add_signed(chrono::TimeDelta::seconds(1))
    .verified("fixture deadline fits UTC");
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| model.set_time(deadline))
        .await;
    world.licensing_clock_offset = deadline
        .signed_duration_since(chrono::Utc::now())
        .to_std()
        .unwrap_or(Duration::ZERO);
    world
        .fault_injection
        .set_licensing_clock_offset(world.licensing_clock_offset);
}

#[when("the licensing service clock catches up with the cluster")]
async fn service_clock_catches_up(world: &mut ScenarioWorld) {
    let now = chrono::Utc::now()
        .checked_add_signed(
            chrono::TimeDelta::from_std(world.licensing_clock_offset)
                .assured("bounded fixture offset"),
        )
        .verified("test time fits UTC");
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| model.set_time(now))
        .await;
}

#[then(expr = "the signed license deadlines match placeholder {string}")]
async fn unchanged_deadlines(world: &mut ScenarioWorld, name: String) {
    let saved = saved_license(world, &name);
    let current = current_license(world).await;
    for field in [
        "refresh after",
        "overdue at",
        "valid until",
        "decision revision",
    ] {
        assert_eq!(
            current.get(field),
            saved.get(field),
            "failed requests moved {field}"
        );
    }
}

#[then(expr = "a licensing {word} notice saying {string} is observed")]
async fn licensing_notice(world: &mut ScenarioWorld, level: String, text: String) {
    let level = match level.as_str() {
        "Info" => nervix_client_wire::NoticeLevel::Info,
        "Warning" => nervix_client_wire::NoticeLevel::Warning,
        "Error" => nervix_client_wire::NoticeLevel::Error,
        _ => panic!("undeclared notice level {level}"),
    };
    let client = world
        .licensing_notice_client
        .as_ref()
        .verified("notice session opened before the licensing transition");
    timeout(STATUS_WAIT_BUDGET, async {
        loop {
            let event = client
                .next_server_event()
                .await
                .assured("public notice stream remains open");
            if event.level == level
                && event.kind == nervix_client_wire::NoticeKind::Licensing
                && event.message.contains(&text)
            {
                break;
            }
        }
    })
    .await
    .assured("typed licensing notice arrives");
}

#[given(expr = "the licensing service refuses with {string}")]
#[when(expr = "the licensing service refuses with {string}")]
async fn refuse_service(world: &mut ScenarioWorld, name: String) {
    use nervix_licensing_protocol::problems::ProblemKind;
    let refusal = match name.as_str() {
        "license_key_invalid" => ProblemKind::LicenseKeyInvalid,
        "license_key_revoked" => ProblemKind::LicenseKeyRevoked,
        "kind_not_allowed" => ProblemKind::KindNotAllowed,
        "license_not_active" => ProblemKind::LicenseNotActive,
        "quota_exhausted" => ProblemKind::QuotaExhausted,
        _ => panic!("undeclared refusal {name}"),
    };
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| model.refuse(Some(refusal)))
        .await;
}

#[given("the first activation response is lost after processing")]
#[given("the next licensing operation response is lost after processing")]
async fn lose_activation_response(world: &mut ScenarioWorld) {
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| model.script(nervix_licensing_test_service::Fault::LoseResponse))
        .await;
}

#[given("the next licensing rotation is refused")]
async fn refuse_rotation(world: &mut ScenarioWorld) {
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| {
            model.script(nervix_licensing_test_service::Fault::Refuse(
                nervix_licensing_protocol::problems::ProblemKind::ProofInvalid,
            ));
        })
        .await;
}

#[then(
    expr = "the rotation preserves identity and every signed deadline from placeholder {string}"
)]
async fn preserved_rotation(world: &mut ScenarioWorld, name: String) {
    let saved = saved_license(world, &name);
    let current = current_license(world).await;
    let preserved = ["cluster uid", "refresh after", "overdue at", "valid until"];
    for field in preserved.into_iter().chain(ACTIVATION_FACTS) {
        assert_eq!(
            current.get(field),
            saved.get(field),
            "rotation moved {field}"
        );
    }
    assert_ne!(
        current.get("cluster key"),
        saved.get("cluster key"),
        "rotation must replace its public key"
    );
    let generation = |values: &std::collections::BTreeMap<String, String>| {
        values
            .get("cluster key generation")
            .verified("typed generation")
            .parse::<u64>()
            .assured("generation is u64")
    };
    assert_eq!(generation(&current), generation(&saved) + 1);
}

#[then("the licensing service replayed one rotation request identity")]
async fn rotation_replay(world: &mut ScenarioWorld) {
    let requests = world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .requests()
        .await;
    let rotations = requests
        .iter()
        .filter(|request| {
            matches!(
                request,
                nervix_licensing_protocol::requests::Request::RotateKey { .. }
            )
        })
        .collect::<Vec<_>>();
    assert!(rotations.len() >= 2);
    for request in &rotations {
        assert_eq!(request, &rotations[0]);
    }
}

/// The distinct request identities the service received for one operation.
async fn request_identities(
    world: &ScenarioWorld,
    operation: nervix_licensing_protocol::requests::Operation,
) -> std::collections::BTreeSet<uuid::Uuid> {
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .requests()
        .await
        .into_iter()
        .filter(|request| request.operation() == operation)
        .map(|request| request.common().request_id)
        .collect()
}

#[then(expr = "the licensing service received one {word} request identity")]
async fn one_request_identity(world: &mut ScenarioWorld, operation: String) {
    use nervix_licensing_protocol::requests::Operation;

    let operation = match operation.as_str() {
        "release" => Operation::Release,
        "rotation" => Operation::RotateKey,
        _ => panic!("undeclared licensing operation {operation}"),
    };
    let identities = request_identities(world, operation).await;
    let ledger = service_ledger(world).await;
    assert_eq!(identities.len(), 1, "{ledger}");
}

#[then(
    expr = "at least two different license refresh requests since placeholder {string} asked from \
            placeholder {string}"
)]
async fn refresh_asked_again(world: &mut ScenarioWorld, counted: String, decision: String) {
    use nervix_licensing_protocol::requests::{RefreshState, Request};

    let applied_revision = described_revision(&saved_license(world, &decision));
    let requests = refreshes_since(world, &counted).await;
    let ledger = service_ledger(world).await;
    let mut identities = std::collections::BTreeSet::new();
    for request in &requests {
        let Request::Refresh {
            common,
            state: RefreshState::Committed(applied),
            ..
        } = request
        else {
            panic!("expected a refresh of the committed activation; {ledger}");
        };
        assert_eq!(
            applied.applied_decision_revision, applied_revision,
            "{ledger}"
        );
        identities.insert(common.request_id);
    }
    assert!(
        identities.len() >= 2,
        "the interrupted refresh and its repeat are requests of their own; {ledger}"
    );
}

/// Later steps tell by this count what the service was asked since.
#[then(expr = "the licensing requests so far are counted as placeholder {string}")]
async fn count_licensing_requests(world: &mut ScenarioWorld, name: String) {
    let received = world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .requests()
        .await
        .len();
    world.placeholders.insert(name, received.to_string());
}

/// The refreshes the service received after the requests counted as `counted`, oldest first.
async fn refreshes_since(
    world: &ScenarioWorld,
    counted: &str,
) -> Vec<nervix_licensing_protocol::requests::Request> {
    use nervix_licensing_protocol::requests::Request;

    let counted = world
        .placeholders
        .get(counted)
        .verified("the licensing requests were counted")
        .parse::<usize>()
        .assured("a request count renders as usize");
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .requests()
        .await
        .into_iter()
        .skip(counted)
        .filter(|request| matches!(request, Request::Refresh { .. }))
        .collect()
}

/// The decision revision a refresh names is the one its leader read before it asked the service.
#[then(
    expr = "every license refresh since placeholder {string} was asked from placeholder {string} \
            or a newer decision"
)]
async fn refreshes_asked_from(world: &mut ScenarioWorld, counted: String, decision: String) {
    use nervix_licensing_protocol::requests::{RefreshState, Request};

    let oldest = described_revision(&saved_license(world, &decision));
    let refreshes = refreshes_since(world, &counted).await;
    let ledger = service_ledger(world).await;
    assert!(
        !refreshes.is_empty(),
        "the service received no refresh since; {ledger}"
    );
    for refresh in refreshes {
        let Request::Refresh {
            state: RefreshState::Committed(applied),
            ..
        } = refresh
        else {
            panic!("a refresh was asked without a committed decision; {ledger}");
        };
        assert!(
            applied.applied_decision_revision >= oldest,
            "a refresh was asked from decision {}, which decision {oldest} had replaced; {ledger}",
            applied.applied_decision_revision
        );
    }
}

#[then(expr = "the licensing service received no refresh since placeholder {string}")]
async fn no_refresh_since(world: &mut ScenarioWorld, counted: String) {
    let refreshes = refreshes_since(world, &counted).await;
    let ledger = service_ledger(world).await;
    assert!(refreshes.is_empty(), "{ledger}");
}

#[when("the licensing service revokes its working key")]
async fn revoke_working_key(world: &mut ScenarioWorld) {
    let refreshes = world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .requests()
        .await
        .into_iter()
        .filter_map(|request| match request {
            nervix_licensing_protocol::requests::Request::Refresh { common, .. } => {
                Some(common.request_id)
            }
            _ => None,
        })
        .collect::<std::collections::BTreeSet<_>>();
    world.placeholders.insert(
        "refreshes_before_revocation".to_owned(),
        refreshes.len().to_string(),
    );
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| model.revoke_working_key().assured("real signed revocation"))
        .await;
}

#[then("the revocation triggers a background refresh before its ordinary deadline")]
async fn revocation_triggers_refresh(world: &mut ScenarioWorld) {
    let before = world
        .placeholders
        .get("refreshes_before_revocation")
        .verified("pre-revocation requests were saved")
        .parse::<usize>()
        .assured("saved count");
    timeout(STATUS_WAIT_BUDGET, async {
        loop {
            let requests = world
                .licensing_service
                .as_ref()
                .verified("fixture started")
                .requests()
                .await;
            let refreshes = requests
                .into_iter()
                .filter_map(|request| match request {
                    nervix_licensing_protocol::requests::Request::Refresh { common, .. } => {
                        Some(common.request_id)
                    }
                    _ => None,
                })
                .collect::<std::collections::BTreeSet<_>>();
            if refreshes.len() >= before + 2 {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .assured("revocation adds a background refresh beside the explicit request");
    let current = current_license(world).await;
    assert!(
        public_license_timestamp(current.get("licensing time").verified("committed time"))
            < public_license_timestamp(
                current
                    .get("refresh after")
                    .verified("ordinary refresh deadline")
            )
    );
}

#[when("the licensing service installs a replacement working key")]
async fn replace_working_key(world: &mut ScenarioWorld) {
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| {
            model
                .replace_working_key()
                .assured("real signed authorization")
        })
        .await;
}

#[when(expr = "the licensing service advances its root epoch with succession {string}")]
async fn succeed_roots(world: &mut ScenarioWorld, supplied: String) {
    let supplied = match supplied.as_str() {
        "provided" => true,
        "missing" => false,
        _ => panic!("declared succession choice"),
    };
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| {
            model
                .succeed_roots(supplied)
                .assured("real root and working key change")
        })
        .await;
}

#[when("the licensing administrator transfers the activation")]
async fn transfer_activation(world: &mut ScenarioWorld) {
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| model.transfer_activations())
        .await;
}

#[given("the licensing service allows one persistent activation")]
async fn one_persistent_slot(world: &mut ScenarioWorld) {
    use nervix_licensing_protocol::conditions::*;
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| {
            let mut plan = model.conditions();
            plan.operating.quotas.insert(
                PERSISTENT_ACTIVATIONS.to_owned(),
                ConditionValue::Known(Quota::Bounded { value: 1 }),
            );
            model.plan(plan);
        })
        .await;
}

#[when("the transferred installation is rebuilt and activates anew")]
async fn rebuilt_activation(world: &mut ScenarioWorld) {
    let mut config = world.cluster_config.clone();
    config.node_name_prefix = "rebuilt".to_owned();
    let mut rebuilt = super::common::cluster::Cluster::start_with_config(
        world.cluster().node_ids().len(),
        nervix_server::FaultInjection::default(),
        config,
        world.scenario_identity(),
    )
    .await
    .assured("clean independent cluster starts");
    let result = async {
        let leader = rebuilt.wait_for_leader_among_running().await?;
        let uri = rebuilt.grpc_uri(&leader)?;
        let client = Client::connect_with_options(&uri, None, super::client_connect_options(&uri)?)
            .await
            .map_err(std::io::Error::other)?;
        client
            .execute("ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';")
            .await
            .map_err(std::io::Error::other)
    }
    .await;
    rebuilt
        .shutdown()
        .await
        .assured("rebuilt fixture is joined before asserting");
    let outcome = result.assured("new activation completes");
    assert!(outcome.succeeded(), "{}", outcome.message);
}

#[then("the licensing service holds one active activation after transfer")]
async fn one_active_after_transfer(world: &mut ScenarioWorld) {
    let (all, active) = world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| (model.activation_count(), model.active_activation_count()))
        .await;
    assert_eq!(all, 2);
    assert_eq!(active, 1);
}

#[given(expr = "the licensing service enables the capability {string}")]
#[when(expr = "the licensing service enables the capability {string}")]
async fn enable_capability(world: &mut ScenarioWorld, name: String) {
    use nervix_licensing_protocol::conditions::{Capability, ConditionValue};

    world
        .licensing_service
        .as_ref()
        .verified("the fixture started its HTTPS licensing service")
        .configure(|model| {
            let mut plan = model.conditions();
            plan.usage
                .capabilities
                .insert(name, ConditionValue::Known(Capability::Enabled));
            model.plan(plan);
        })
        .await;
}

#[given(expr = "the licensing service does not know the capability {string}")]
async fn service_without_capability(world: &mut ScenarioWorld, name: String) {
    world
        .licensing_service
        .as_ref()
        .verified("the fixture started its HTTPS licensing service")
        .configure(|model| model.sign_without_capability(name))
        .await;
}

#[given(
    expr = "the licensing service enables the capability {string}, which the cluster does not know"
)]
async fn service_with_unknown_capability(world: &mut ScenarioWorld, name: String) {
    use nervix_licensing_protocol::conditions::Capability;

    world
        .licensing_service
        .as_ref()
        .verified("the fixture started its HTTPS licensing service")
        .configure(|model| model.sign_unknown_capability(name, Capability::Enabled))
        .await;
}

#[given("the licensing service has already processed the activation when it answers")]
async fn adoption_response(world: &mut ScenarioWorld) {
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| model.script(nervix_licensing_test_service::Fault::Adopt))
        .await;
}

#[then("the licensing service holds one activation and one creation request identity")]
async fn one_activation(world: &mut ScenarioWorld) {
    let service = world.licensing_service.as_ref().verified("fixture started");
    assert_eq!(service.configure(|model| model.activation_count()).await, 1);
    let ids: std::collections::BTreeSet<_> = service
        .requests()
        .await
        .into_iter()
        .filter_map(|request| match request {
            nervix_licensing_protocol::requests::Request::Create { common, .. } => {
                Some(common.request_id)
            }
            _ => None,
        })
        .collect();
    assert_eq!(ids.len(), 1);
}

#[then("the licensing service received an adoption refresh without committed revisions")]
async fn adopted(world: &mut ScenarioWorld) {
    assert!(
        world
            .licensing_service
            .as_ref()
            .verified("fixture started")
            .requests()
            .await
            .iter()
            .any(|request| matches!(
                request,
                nervix_licensing_protocol::requests::Request::Refresh {
                    state: nervix_licensing_protocol::requests::RefreshState::Adoption,
                    ..
                }
            ))
    );
}

#[then(expr = "node {string} has the license decision saved as placeholder {string}")]
async fn node_license_matches(world: &mut ScenarioWorld, node: String, name: String) {
    let node = expand_placeholders(world, &node);
    let expected = saved_license(world, &name);
    let uri = world.cluster().grpc_uri(&node).assured("node endpoint");
    let client = Client::connect_with_options(
        &uri,
        None,
        super::client_connect_options(&uri).assured("TLS options"),
    )
    .await
    .assured("public session connects");
    timeout(STATUS_WAIT_BUDGET, async {
        loop {
            let outcome = client
                .execute("DESCRIBE LICENSE;")
                .await
                .assured("inspection completes");
            let current = inspected_license_fields(
                &outcome.message,
                outcome.state.as_ref().verified("typed inspection"),
            );
            let identity = ["cluster uid", "cluster key", "cluster key generation"];
            let mut fields = identity
                .into_iter()
                .chain(DECISION_FACTS)
                .chain(ACTIVATION_FACTS);
            if fields.all(|field| current.get(field) == expected.get(field)) {
                break;
            }
            nervix_primitives::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .assured("node retains and verifies the same signed decision");
}

#[when("the cluster restarts with a damaged stored license decision")]
async fn damage_stored_license(world: &mut ScenarioWorld) {
    world
        .cluster_mut()
        .restart_inspecting_stopped_databases(|databases| {
            for database in databases {
                nervix_consensus::ConsensusTestProbe::rewrite_stopped_licensing_record(
                    &database.path.join("consensus"),
                    |record| {
                        let nervix_consensus::LicensingMode::Activated(activation) =
                            &mut record.mode
                        else {
                            panic!("fixture activated before damage");
                        };
                        activation.decision.bytes.push('!');
                    },
                )
                .assured("current stored record is edited while stopped");
            }
        })
        .await
        .assured("semantic signed damage does not prevent node startup");
}

#[when("two three-node clusters race for the last persistent activation slot")]
async fn last_activation_slot(world: &mut ScenarioWorld) {
    use nervix_licensing_protocol::conditions::{ConditionValue, PERSISTENT_ACTIVATIONS, Quota};

    use super::common::cluster::Cluster;
    world
        .licensing_service
        .as_ref()
        .verified("fixture started")
        .configure(|model| {
            let mut plan = model.conditions();
            plan.operating.quotas.insert(
                PERSISTENT_ACTIVATIONS.to_owned(),
                ConditionValue::Known(Quota::Bounded { value: 1 }),
            );
            model.plan(plan);
        })
        .await;
    let mut config = world.cluster_config.clone();
    config.node_name_prefix = "peer".to_owned();
    let mut peer = Cluster::start_with_config(
        3,
        nervix_server::FaultInjection::default(),
        config,
        world.scenario_identity(),
    )
    .await
    .assured("second independent quorum starts");
    let result = async {
        let first = leader_license_client(world).await;
        let leader = peer.wait_for_leader_among_running().await?;
        let uri = peer.grpc_uri(&leader)?;
        let second = Client::connect_with_options(&uri, None, super::client_connect_options(&uri)?)
            .await
            .map_err(std::io::Error::other)?;
        let command = "ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';";
        let (one, two) = futures_util::join!(first.execute(command), second.execute(command));
        Ok::<_, std::io::Error>((
            one.map_err(std::io::Error::other)?,
            two.map_err(std::io::Error::other)?,
        ))
    }
    .await;
    let shutdown = peer.shutdown().await;
    shutdown.assured("second quorum ends before asserting the race");
    let (one, two) = result.assured("both public activation requests complete");
    assert_ne!(
        one.succeeded(),
        two.succeeded(),
        "exactly one activation must commit: {}, {}",
        one.message,
        two.message
    );
    let refused = if one.succeeded() { &two } else { &one };
    assert!(
        refused.message.contains("quota_exhausted"),
        "{}",
        refused.message
    );
    assert_eq!(
        world
            .licensing_service
            .as_ref()
            .verified("fixture started")
            .configure(|model| model.activation_count())
            .await,
        1
    );
}

#[when("the cluster restarts with an edited signed ephemeral expiry")]
async fn edit_signed_expiry(world: &mut ScenarioWorld) {
    use base64::Engine as _;
    world
        .cluster_mut()
        .restart_inspecting_stopped_databases(|databases| {
            for database in databases {
                nervix_consensus::ConsensusTestProbe::rewrite_stopped_licensing_record(
                    &database.path.join("consensus"),
                    |record| {
                        let nervix_consensus::LicensingMode::Activated(activation) =
                            &mut record.mode
                        else {
                            panic!("fixture activated before editing");
                        };
                        let fields: Vec<_> = activation.decision.bytes.split('.').collect();
                        assert_eq!(fields.len(), 3);
                        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
                            .decode(fields[1])
                            .assured("current JWS payload is base64url");
                        let mut payload: serde_json::Value =
                            serde_json::from_slice(&bytes).assured("current signed decision JSON");
                        payload["activation"]["ephemeral_expires_at"] =
                            serde_json::json!("2200-01-01T00:00:00Z");
                        payload["timing"]["ephemeral_expires_at"] =
                            serde_json::json!("2200-01-01T00:00:00Z");
                        let edited = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
                            serde_json::to_vec(&payload).assured("edited current payload encodes"),
                        );
                        activation.decision.bytes = format!("{}.{edited}.{}", fields[0], fields[2]);
                    },
                )
                .assured("signed payload edited without its signature or independent binding");
            }
        })
        .await
        .assured("semantically edited bytes load with a derived refusal");
}

#[then(expr = "the independent activation binding matches placeholder {string}")]
async fn binding_matches(world: &mut ScenarioWorld, name: String) {
    let expected = saved_license(world, &name);
    let current = current_license(world).await;
    assert_same_activation(&current, &expected);
}

#[then(expr = "the independent activation expiry from placeholder {string} has been reached")]
async fn binding_expiry_reached(world: &mut ScenarioWorld, name: String) {
    let saved = saved_license(world, &name);
    let expiry = public_license_timestamp(
        saved
            .get("ephemeral expires at")
            .verified("independent expiry was recorded"),
    );
    timeout(STATUS_WAIT_BUDGET, async {
        loop {
            let current = current_license(world).await;
            let time = public_license_timestamp(
                current
                    .get("licensing time")
                    .verified("committed licensing time exists"),
            );
            if time >= expiry {
                assert_same_activation(&current, &saved);
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .assured(
        "the independent timer commits the original expiry despite unverifiable decision bytes",
    );
}

#[then(expr = "node {string} eventually has cluster key generation {int}")]
async fn key_generation(world: &mut ScenarioWorld, node: String, generation: u64) {
    let uri = world
        .cluster()
        .grpc_uri(&expand_placeholders(world, &node))
        .assured("node endpoint");
    let client = Client::connect_with_options(
        &uri,
        None,
        super::client_connect_options(&uri).assured("TLS options"),
    )
    .await
    .assured("native session connects");
    timeout(STATUS_WAIT_BUDGET, async {
        loop {
            let outcome = client
                .execute("DESCRIBE LICENSE;")
                .await
                .assured("public inspection completes");
            let fields = inspected_license_fields(
                &outcome.message,
                outcome.state.as_ref().verified("typed inspection"),
            );
            if fields.get("cluster key generation") == Some(&generation.to_string()) {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .assured("the typed generation reaches this node");
}
