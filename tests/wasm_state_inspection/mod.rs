//! Public WASM guest-state inspections read through Plexus and the envelope's JSON projection.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Polling the WASM state statement and reading branch entries, reset facts,
//!   guest-state descriptions, unit owners and continuations from its JSON rendering, and arming
//!   the owner page reply overflows a scenario reads through.
//! - **Depends on.** The scenario world, leader command execution, placeholder expansion and the
//!   server's fault controls.
//! - **Must not know.** Checkpoint storage, the owner page operation or the envelope's encoding.

use std::{collections::BTreeSet, time::Duration};

use cucumber::{gherkin::Step, given, then};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::wire::{StateInspectionResult, WasmStateRecord};
use nervix_models::{DomainName, DomainNodeRef, ModelKind, ModelName, parse_duration_text};
use nervix_primitives::{
    sync::mpsc,
    time::{Instant, sleep},
};
use nervix_server::WasmStatePageFault;
use serde_json::Value;

mod revisions;

use crate::{
    ScenarioWorld, assert_json_values, current_leader_node, docstring, expand_placeholders,
    run_plexus_commands_on_node,
};

fn last_document(world: &ScenarioWorld) -> Value {
    let output = world
        .last_command_output
        .as_deref()
        .assured("a command output exists before it is read");
    serde_json::from_str(output).unwrap_or_else(|error| {
        panic!("the last command output is not one JSON document: {error}\n{output}")
    })
}

fn inspection_view(world: &ScenarioWorld) -> Value {
    let output = world
        .last_command_output
        .as_deref()
        .assured("a command output exists before it is read");
    let mut view = serde_json::json!({ "units": [] });
    let mut complete = false;
    for line in output.lines() {
        let record: Value = serde_json::from_str(line)
            .unwrap_or_else(|error| panic!("bad WASM state JSON Lines record: {error}: {line}"));
        match record["type"].as_str() {
            Some("read") => {
                view["entity"] = record["entity"].clone();
                view["unit_count"] = record["unit_count"].clone();
                view["wasm_binding"] = record["wasm_binding"].clone();
            }
            Some("unit") => view["units"]
                .as_array_mut()
                .assured("the view has its units array")
                .push(record["unit"].clone()),
            Some("branch") => {
                let unit = view["units"]
                    .as_array_mut()
                    .and_then(|units| units.last_mut())
                    .assured("a branch follows the unit it belongs to");
                assert_eq!(unit["unit"], record["unit"]);
                unit["wasm"]["branches"]
                    .as_array_mut()
                    .assured("a WASM unit has a branch entry array")
                    .push(record["entry"].clone());
            }
            Some("complete") => {
                view["counts"] = record["counts"].clone();
                view["continuation"] = record["continuation"].clone();
                view["outcome"] = Value::String("page".into());
                complete = true;
            }
            _ => panic!("unknown WASM inspection record: {record}"),
        }
    }
    assert!(
        complete,
        "a complete read reports its counts and continuation"
    );
    view
}

#[then("the last WASM state read contains these facts")]
fn last_read_has_facts(world: &mut ScenarioWorld, #[step] step: &Step) {
    assert_json_values(
        &expand_placeholders(world, docstring(step)),
        &inspection_view(world),
    );
}

#[then(expr = "the last WASM state read value at {string} is saved as placeholder {string}")]
fn save_read_value(world: &mut ScenarioWorld, pointer: String, placeholder: String) {
    let view = inspection_view(world);
    let value = view
        .pointer(&pointer)
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("the read has no text at {pointer}: {view}"));
    world.placeholders.insert(placeholder, value.to_owned());
}

#[then(expr = "the typed WASM state read refuses with {string}")]
fn wasm_read_refuses(world: &mut ScenarioWorld, expected: String) {
    let outcome = world
        .last_client_outcome
        .as_ref()
        .assured("the client completed a read");
    assert!(!outcome.succeeded(), "a refused read fails the command");
    let state = outcome
        .state
        .as_ref()
        .assured("the refusal carries typed state");
    let StateInspectionResult::Rejected(refusal) = &state.result else {
        panic!("a refused read carries a typed reason: {state:?}");
    };
    assert_eq!(refusal.reason.as_ref(), expected);
    let records: Vec<Value> = outcome
        .message
        .lines()
        .map(|line| {
            serde_json::from_str(line)
                .assured("each complete record is an independent JSON document")
        })
        .collect();
    let (terminal, prefix) = records
        .split_last()
        .assured("the refusal is the last record");
    assert_eq!(terminal["rejection"], expected);
    assert!(prefix.iter().all(|record| record["type"] != "complete"));
}

#[then(expr = "the CLI reports {int} complete WASM branch records as JSON lines")]
fn cli_reports_json_lines(world: &mut ScenarioWorld, expected: usize) {
    let output = world
        .last_cli_output
        .as_ref()
        .assured("the CLI ran the inspection");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = std::str::from_utf8(&output.stdout).assured("the CLI writes UTF-8 JSON lines");
    let mut branches = BTreeSet::new();
    let mut last_type = String::new();
    for line in stdout.lines() {
        let record: Value = serde_json::from_str(line).unwrap_or_else(|error| {
            panic!("each record is a complete JSON document: {error}\n{line}")
        });
        last_type = record["type"]
            .as_str()
            .assured("every record names its type")
            .to_owned();
        if record["type"] == "branch" {
            let entry = &record["entry"];
            let fingerprint = entry["branch"]
                .as_str()
                .assured("a selected branch carries its fingerprint");
            assert!(branches.insert(fingerprint.to_owned()));
            assert_eq!(entry["description"]["outcome"], "described");
            assert_eq!(entry["description"]["revision"], 2);
        }
    }
    assert_eq!(branches.len(), expected);
    assert_eq!(last_type, "complete");
}

#[then(expr = "the last WASM state read reports {int} completed guest sections")]
fn last_read_has_guest_sections(world: &mut ScenarioWorld, expected: usize) {
    let output = world
        .last_command_output
        .as_deref()
        .assured("a command output exists before it is read");
    assert_eq!(
        output.matches("guest section branch=").count(),
        expected,
        "{output}"
    );
}

#[given(expr = "WASM PROCESSOR {string} holds its state read after the first branch record")]
fn hold_state_read(world: &mut ScenarioWorld, processor: String) {
    overflow_owner_page_replies(world, &processor, WasmStatePageFault::HoldAfterFirstEntry);
}

#[then(expr = "client {string} receives and resumes a cut WASM state read of {string}")]
async fn observe_read_cutoff(world: &mut ScenarioWorld, client: String, processor: String) {
    let client = world
        .transaction_clients
        .get(&client)
        .assured("the reader is connected");
    let (send, mut received) = mpsc::channel(2);
    let read = client.execute_with_wasm_state_records(
        format!("SHOW WASM PROCESSOR {processor} STATE FORMAT JSONL;"),
        move |record| {
            if matches!(&record, WasmStateRecord::Branch { .. }) {
                send.try_send(record)
                    .expect("at most two entries exist in this read");
            }
        },
    );
    let mut read = std::pin::pin!(read);
    let first = nervix_primitives::select! {
        biased;
        outcome = &mut read => panic!("the read ended before it delivered a branch: {outcome:?}"),
        first = received.recv() => first.assured("the stream wrote its first branch"),
    };
    let WasmStateRecord::Branch {
        entry,
        continuation,
        ..
    } = first
    else {
        panic!("the receiver only receives branch records");
    };
    let outcome = read
        .await
        .assured("the server ends the read with a typed result");
    assert!(!outcome.succeeded());
    assert!(matches!(
        outcome.state.as_deref().map(|state| &state.result),
        Some(nervix_client_core::wire::StateInspectionResult::Rejected(
            refusal
        )) if refusal.reason == nervix_models::StateInspectionRejection::Deadline
    ));
    assert!(
        received.try_recv().is_err(),
        "the held branch was not written"
    );
    let resumed = client
        .execute(format!(
            "SHOW WASM PROCESSOR {processor} STATE LIMIT 2 AFTER '{continuation}' FORMAT JSONL;"
        ))
        .await
        .assured("an emitted branch carries a usable continuation");
    assert!(resumed.succeeded(), "{}", resumed.message);
    let Some(resumed_state) = resumed.state else {
        panic!("the resumed command returns its typed page");
    };
    let nervix_client_core::wire::StateInspectionResult::Page(page) = resumed_state.result else {
        panic!("the resumed command reads the remaining branch");
    };
    let branches = &page.units[0].wasm.as_ref().assured("WASM unit").branches;
    assert_eq!(branches.len(), 1);
    assert_ne!(branches[0].branch, entry.branch);
    assert!(page.continuation.is_none());
}

/// Every unit's branch entries in page order, as their JSON objects.
fn branch_entries(document: &Value) -> Vec<Value> {
    let units = document["units"]
        .as_array()
        .unwrap_or_else(|| panic!("a WASM state page lists its units: {document}"));
    let mut entries = Vec::new();
    for unit in units {
        let branches = unit["wasm"]["branches"]
            .as_array()
            .unwrap_or_else(|| panic!("every WASM unit lists its branch entries: {unit}"));
        entries.extend(branches.iter().cloned());
    }
    entries
}

/// The identity of each entry: its branch fingerprint, or `unparametrized`.
fn branch_identities(document: &Value) -> BTreeSet<String> {
    let mut identities = BTreeSet::new();
    for entry in branch_entries(document) {
        let identity = match &entry["branch"] {
            Value::String(fingerprint) => fingerprint.clone(),
            Value::Null => "unparametrized".to_string(),
            other => panic!("a branch entry names a fingerprint or null: {other}"),
        };
        assert!(
            identities.insert(identity.clone()),
            "a page lists each branch once: {identity}"
        );
    }
    identities
}

#[then(expr = "within {string} SHOW WASM PROCESSOR {string} STATE on the leader node contains")]
async fn within_show_wasm_processor_state_contains(
    world: &mut ScenarioWorld,
    duration: String,
    processor: String,
    #[step] step: &Step,
) {
    let duration = parse_duration_text(&duration).assured("the step duration is valid");
    let processor = expand_placeholders(world, &processor);
    let expected = expand_placeholders(world, docstring(step));
    let deadline = Instant::now() + duration;
    loop {
        nervix_primitives::task::consume_budget().await;
        let leader = current_leader_node(world).await;
        let observed = match run_plexus_commands_on_node(
            world,
            &leader,
            &format!("SHOW WASM PROCESSOR {processor} STATE;"),
        )
        .await
        {
            Ok(output) => {
                world.last_command_output = Some(output.clone());
                if output.contains(expected.trim()) {
                    return;
                }
                output
            }
            // An owner that is failing over refuses the read until its successor serves the
            // unit, so a refusal is another sample that has not converged yet.
            Err(error) => format!("refused: {error}"),
        };
        assert!(
            Instant::now() < deadline,
            "timed out waiting for SHOW WASM PROCESSOR {processor} STATE to contain {}. last \
             observation: {observed}",
            expected.trim()
        );
        sleep(Duration::from_millis(100)).await;
    }
}

/// Makes the owner page replies of the scenario's WASM processor `processor` that `overflow` names
/// too large for their request class on every node, as replies whose entries pad beyond the payload
/// limit inside one reply would be. A later step replaces an earlier one's choice.
fn overflow_owner_page_replies(
    world: &ScenarioWorld,
    processor: &str,
    overflow: WasmStatePageFault,
) {
    let domain = DomainName::try_from(world.domain.as_str())
        .assured("the scenario domain is an identifier-shaped name");
    let processor = ModelName::try_from(expand_placeholders(world, processor).as_str())
        .assured("the scenario processor is an identifier-shaped name");
    world.fault_injection.set_wasm_state_page_fault(
        DomainNodeRef::node_in(domain, ModelKind::WasmProcessor, processor),
        overflow,
    );
}

#[given(
    expr = "every owner page reply of WASM PROCESSOR {string} holding more than one entry \
            overflows"
)]
fn replies_beyond_one_entry_overflow(world: &mut ScenarioWorld, processor: String) {
    overflow_owner_page_replies(world, &processor, WasmStatePageFault::BeyondOneEntry);
}

#[given(
    expr = "every owner page reply of WASM PROCESSOR {string} holding a described entry overflows"
)]
fn replies_with_a_described_entry_overflow(world: &mut ScenarioWorld, processor: String) {
    overflow_owner_page_replies(world, &processor, WasmStatePageFault::DescribedEntry);
}

#[given(expr = "every owner page reply of WASM PROCESSOR {string} overflows")]
fn every_reply_overflows(world: &mut ScenarioWorld, processor: String) {
    overflow_owner_page_replies(world, &processor, WasmStatePageFault::EveryReply);
}

#[then(expr = "the last command output JSON value at {string} is saved as placeholder {string}")]
fn json_value_is_saved(world: &mut ScenarioWorld, pointer: String, placeholder: String) {
    let document = last_document(world);
    let value = match document.pointer(&pointer) {
        Some(Value::String(value)) => value.clone(),
        _ => panic!("the JSON document has no string at {pointer}: {document}"),
    };
    world.placeholders.insert(placeholder, value);
}

#[then(expr = "the last WASM state inspection JSON lists {int} branch entries")]
fn lists_branch_entries(world: &mut ScenarioWorld, expected: usize) {
    let document = inspection_view(world);
    assert_eq!(
        branch_entries(&document).len(),
        expected,
        "branch entries returned by the page: {document}"
    );
    assert_eq!(branch_identities(&document).len(), expected);
}

#[then(
    expr = "the last WASM state inspection JSON branch fingerprints are saved as placeholder \
            {string}"
)]
fn branch_fingerprints_are_saved(world: &mut ScenarioWorld, placeholder: String) {
    let document = inspection_view(world);
    let identities = branch_identities(&document);
    let saved = serde_json::to_string(&identities).assured("branch identities are JSON strings");
    world.placeholders.insert(placeholder, saved);
}

#[then(
    expr = "the last WASM state inspection JSON branch fingerprints are disjoint from placeholder \
            {string}"
)]
fn branch_fingerprints_are_disjoint(world: &mut ScenarioWorld, placeholder: String) {
    let saved = world
        .placeholders
        .get(&placeholder)
        .unwrap_or_else(|| panic!("placeholder '{placeholder}' was saved"));
    let saved: BTreeSet<String> =
        serde_json::from_str(saved).assured("saved branch identities are one JSON array");
    let document = inspection_view(world);
    let current = branch_identities(&document);
    assert!(
        saved.is_disjoint(&current),
        "a resumed page lists only branches after the earlier page: earlier {saved:?}, now \
         {current:?}"
    );
}

#[then("the last WASM state inspection JSON reset scope names its only branch entry")]
fn reset_scope_names_the_entry(world: &mut ScenarioWorld) {
    let document = inspection_view(world);
    let entries = branch_entries(&document);
    let [entry] = entries.as_slice() else {
        panic!("one selected branch entry: {document}");
    };
    let units = document["units"]
        .as_array()
        .assured("the page lists its units");
    let scopes = units
        .iter()
        .filter_map(|unit| unit["wasm"]["reset"]["scope"]["branch"].as_str())
        .collect::<Vec<_>>();
    assert!(
        scopes.contains(&entry["branch"].as_str().assured("a parametrized entry")),
        "the reset scope names the selected branch: {document}"
    );
}

#[then(
    expr = "the last WASM state inspection JSON owner of unit {int} is saved as placeholder \
            {string}"
)]
fn unit_owner_is_saved(world: &mut ScenarioWorld, unit: usize, placeholder: String) {
    let document = inspection_view(world);
    let owner = match document.pointer(&format!("/units/{unit}/owner")) {
        Some(Value::String(owner)) => owner.clone(),
        _ => panic!("the WASM state page names the owner of unit {unit}: {document}"),
    };
    world.placeholders.insert(placeholder, owner);
}

#[then(expr = "a cluster node other than placeholder {string} is saved as placeholder {string}")]
fn another_node_is_saved(world: &mut ScenarioWorld, excluded: String, placeholder: String) {
    let excluded = world
        .placeholders
        .get(&excluded)
        .unwrap_or_else(|| panic!("placeholder '{excluded}' was saved"))
        .clone();
    let node_ids = world.cluster().node_ids();
    let Some(other) = node_ids.iter().find(|node| **node != excluded) else {
        panic!("the cluster has a node other than {excluded}: {node_ids:?}");
    };
    world.placeholders.insert(placeholder, other.clone());
}

/// Every returned branch entry that has a checkpoint and a guest-state description restored
/// exactly the lifetime and published revision its checkpoint reports.
#[then(
    "the last WASM state inspection JSON descriptions restored their checkpoints' published \
     revisions"
)]
fn descriptions_restored_published_revisions(world: &mut ScenarioWorld) {
    let document = inspection_view(world);
    let entries = branch_entries(&document);
    assert!(
        !entries.is_empty(),
        "the page lists branch entries: {document}"
    );
    for entry in entries {
        let checkpoint = &entry["checkpoint"];
        let description = &entry["description"];
        assert!(
            checkpoint.is_object() && description.is_object(),
            "every entry has a checkpoint and a guest-state description: {entry}"
        );
        assert_eq!(
            description["generation"], checkpoint["generation"],
            "the render restored the checkpoint's lifetime: {entry}"
        );
        assert_eq!(
            description["revision"], checkpoint["published_revision"],
            "the render restored the published revision: {entry}"
        );
    }
}

#[then("the last WASM state inspection JSON reset names a request reference")]
fn reset_names_a_request(world: &mut ScenarioWorld) {
    let document = inspection_view(world);
    let units = document["units"]
        .as_array()
        .assured("the page lists its units");
    let requests = units
        .iter()
        .filter_map(|unit| unit["wasm"]["reset"]["request"].as_str())
        .collect::<Vec<_>>();
    assert!(
        !requests.is_empty() && requests.iter().all(|request| !request.is_empty()),
        "a reset names the request that published it: {document}"
    );
}
