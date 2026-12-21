//! The lines `DESCRIBE INFERENCER` reports for each execution unit.
//!
//! Layer: test harness.
//! - **Owns.** A unit's lines as the description renders them: the partition label every
//!   `DESCRIBE` writes, the owner's counts and progress, the typed refusal that takes their place
//!   when the owner cannot answer, and the projection of an owner's failure to that refusal.
//! - **Depends on.** The inference description renderer, the inspection vocabulary and the remote
//!   operation failure.
//! - **Must not know.** Sessions, the interconnect transport or the runtime that publishes state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use meticulous::ResultExt as _;
use nervix_models::{InferencerReplicaProgress, ModelName};

use super::*;

fn node(raw: &str) -> ClusterNodeName {
    ClusterNodeName::parse(raw).assured("a literal node name")
}

fn summary() -> InferencerStateSummary {
    InferencerStateSummary {
        branches: 2,
        state_bytes: 16,
        sessions: 2,
        session_bytes: 4096,
        model_bytes: 8192,
        run_bytes: 512,
        published_revision: Some(7),
        persisted_revision: Some(6),
        replicas: vec![InferencerReplicaProgress {
            node: node("node-2"),
            replicated_revision: Some(5),
        }],
    }
}

/// A single execution has no label to write, so its lines read as they always have, unindented.
#[test]
fn a_single_unit_reports_its_owner_counts_and_progress_without_a_label() {
    let unit = InferencerUnitDescription {
        unit: Unit::SINGLE,
        owner: Some(node("node-1")),
        replicas: vec![node("node-2")],
        state: Ok(summary()),
    };
    assert_eq!(
        unit.lines(),
        [
            "owner: node-1",
            "replicas: node-2",
            "branches: 2",
            "state bytes: 16",
            "private state bytes: 16",
            "sessions: 2",
            "session bytes: 4096",
            "model bytes: 8192",
            "run bytes: 512",
            "published revision: 7",
            "persisted revision: 6",
            "replica node-2 replicated revision: 5",
        ]
    );
}

/// A partition writes its label before every line, as the other stateful processors' `DESCRIBE`
/// does, never the unit's internal debug form.
#[test]
fn a_partition_prefixes_every_line_with_its_partition() {
    let unit = InferencerUnitDescription {
        unit: Unit::partition(3),
        owner: Some(node("node-1")),
        replicas: vec![node("node-2")],
        state: Ok(summary()),
    };
    assert_eq!(
        unit.lines(),
        [
            "partition 3 owner: node-1",
            "partition 3 replicas: node-2",
            "partition 3 branches: 2",
            "partition 3 state bytes: 16",
            "partition 3 private state bytes: 16",
            "partition 3 sessions: 2",
            "partition 3 session bytes: 4096",
            "partition 3 model bytes: 8192",
            "partition 3 run bytes: 512",
            "partition 3 published revision: 7",
            "partition 3 persisted revision: 6",
            "partition 3 replica node-2 replicated revision: 5",
        ]
    );
}

/// A unit whose owner cannot answer keeps its placement lines and reports the typed refusal in
/// place of each count and of each scheduled replica's progress.
#[test]
fn a_unit_whose_owner_cannot_answer_reports_the_refusal_in_place_of_each_count() {
    let unit = InferencerUnitDescription {
        unit: Unit::partition(1),
        owner: Some(node("node-3")),
        replicas: vec![node("node-1")],
        state: Err(StateInspectionRejection::OwnerUnavailable),
    };
    assert_eq!(
        unit.lines(),
        [
            "partition 1 owner: node-3",
            "partition 1 replicas: node-1",
            "partition 1 branches: unavailable (owner_unavailable)",
            "partition 1 state bytes: unavailable (owner_unavailable)",
            "partition 1 private state bytes: unavailable (owner_unavailable)",
            "partition 1 sessions: unavailable (owner_unavailable)",
            "partition 1 session bytes: unavailable (owner_unavailable)",
            "partition 1 model bytes: unavailable (owner_unavailable)",
            "partition 1 run bytes: unavailable (owner_unavailable)",
            "partition 1 published revision: unavailable (owner_unavailable)",
            "partition 1 persisted revision: unavailable (owner_unavailable)",
            "partition 1 replica node-1 replicated revision: unavailable (owner_unavailable)",
        ]
    );
}

/// A unit that has no execution node has nobody to answer for it: its owner reads `-`, as every
/// `DESCRIBE` placement line writes a missing owner, and the typed refusal takes the place of each
/// count, as the other stateful processors report such a unit.
#[test]
fn a_unit_without_an_owner_writes_a_dash_and_reports_its_counts_as_unavailable() {
    let unit = InferencerUnitDescription {
        unit: Unit::SINGLE,
        owner: None,
        replicas: vec![node("node-2")],
        state: Err(StateInspectionRejection::OwnerUnavailable),
    };
    assert_eq!(
        unit.lines(),
        [
            "owner: -",
            "replicas: node-2",
            "branches: unavailable (owner_unavailable)",
            "state bytes: unavailable (owner_unavailable)",
            "private state bytes: unavailable (owner_unavailable)",
            "sessions: unavailable (owner_unavailable)",
            "session bytes: unavailable (owner_unavailable)",
            "model bytes: unavailable (owner_unavailable)",
            "run bytes: unavailable (owner_unavailable)",
            "published revision: unavailable (owner_unavailable)",
            "persisted revision: unavailable (owner_unavailable)",
            "replica node-2 replicated revision: unavailable (owner_unavailable)",
        ]
    );
}

/// A unit that has no replicas writes `-` in place of their list, as every `DESCRIBE` placement
/// line does, and a partition keeps its label in front of it.
#[test]
fn a_unit_without_replicas_writes_a_dash_in_place_of_their_list() {
    let state = InferencerStateSummary {
        replicas: Vec::new(),
        ..summary()
    };
    let single = InferencerUnitDescription {
        unit: Unit::SINGLE,
        owner: Some(node("node-1")),
        replicas: Vec::new(),
        state: Ok(state.clone()),
    };
    assert_eq!(
        single.lines(),
        [
            "owner: node-1",
            "replicas: -",
            "branches: 2",
            "state bytes: 16",
            "private state bytes: 16",
            "sessions: 2",
            "session bytes: 4096",
            "model bytes: 8192",
            "run bytes: 512",
            "published revision: 7",
            "persisted revision: 6",
        ]
    );
    let partition = InferencerUnitDescription {
        unit: Unit::partition(0),
        owner: Some(node("node-1")),
        replicas: Vec::new(),
        state: Ok(state),
    };
    assert_eq!(
        partition.lines(),
        [
            "partition 0 owner: node-1",
            "partition 0 replicas: -",
            "partition 0 branches: 2",
            "partition 0 state bytes: 16",
            "partition 0 private state bytes: 16",
            "partition 0 sessions: 2",
            "partition 0 session bytes: 4096",
            "partition 0 model bytes: 8192",
            "partition 0 run bytes: 512",
            "partition 0 published revision: 7",
            "partition 0 persisted revision: 6",
        ]
    );
}

/// A partition that has neither an execution node nor replicas writes a dash for both, and the
/// refusal keeps its place in the counts.
#[test]
fn a_partition_without_an_owner_or_replicas_writes_a_dash_for_both() {
    let unit = InferencerUnitDescription {
        unit: Unit::partition(2),
        owner: None,
        replicas: Vec::new(),
        state: Err(StateInspectionRejection::OwnerUnavailable),
    };
    assert_eq!(
        unit.lines(),
        [
            "partition 2 owner: -",
            "partition 2 replicas: -",
            "partition 2 branches: unavailable (owner_unavailable)",
            "partition 2 state bytes: unavailable (owner_unavailable)",
            "partition 2 private state bytes: unavailable (owner_unavailable)",
            "partition 2 sessions: unavailable (owner_unavailable)",
            "partition 2 session bytes: unavailable (owner_unavailable)",
            "partition 2 model bytes: unavailable (owner_unavailable)",
            "partition 2 run bytes: unavailable (owner_unavailable)",
            "partition 2 published revision: unavailable (owner_unavailable)",
            "partition 2 persisted revision: unavailable (owner_unavailable)",
        ]
    );
}

/// An owner that is not ready yet says so. An owner that does not serve the unit, holds no such
/// entity or could not read its summary leaves the owner unavailable.
#[test]
fn an_owner_failure_becomes_the_typed_refusal_its_kind_means() {
    let domain = DomainName::parse("tenant").assured("a literal domain name");
    let name = ModelName::parse("scoring").assured("a literal model name");
    let subject = RemoteOperationSubject::entity(&domain, ModelKind::Inferencer, name);
    assert_eq!(
        owner_failure_refusal(RemoteOperationFailure::not_ready(subject.clone())),
        StateInspectionRejection::NotReady
    );
    let unavailable = [
        RemoteOperationFailure::rejected(subject.clone()),
        RemoteOperationFailure::unavailable(subject.clone()),
        RemoteOperationFailure::failed(subject, "the summary could not be read"),
    ];
    for failure in unavailable {
        assert_eq!(
            owner_failure_refusal(failure),
            StateInspectionRejection::OwnerUnavailable
        );
    }
}
