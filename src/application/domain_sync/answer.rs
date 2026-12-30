//! How a `SYNC`'s answer reads, and how one that still runs is described.
//!
//! Layer: control plane.
//! - **Owns.** The text that says how a sync ended, what became of each partition, what no save
//!   covers, and what a running sync waits for. An ended sync's text is read from the report the
//!   statement returns beside it.
//! - **Depends on.** The sync report and the list of running syncs.
//! - **Must not know.** How a partition is saved or copied, or the session protocol's encoding.
//!
//! A domain can have thousands of partitions, and most of them end alike. So the partitions of one
//! graph node that ended the same way on the same server share a line.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use nervix_models::{
    ClusterNodeName, NodeRef, OwnershipStateComponent, PartitionSync, PartitionSyncOutcome,
    SyncCancellation, SyncEnding, SyncLevel, SyncReport, SyncTarget, Unit, UnitKind,
};

use super::registry::{EntityWait, RunningSync};

/// What a sync waits for once no partition of it waits any more.
pub(in crate::application) const LEADERSHIP_WAIT: &str =
    "a majority of the cluster to confirm its leader";

/// Partitions of one graph node that ended in the same way on the same server.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SameEnd<'a> {
    entity: &'a NodeRef,
    owner: Option<&'a ClusterNodeName>,
    sync: &'a PartitionSync,
}

fn entity_text(entity: &NodeRef) -> String {
    format!("{} '{}'", entity.kind.as_str(), entity.identifier.as_str())
}

fn owner_text(owner: Option<&ClusterNodeName>) -> String {
    match owner {
        Some(owner) => format!(" on '{owner}'"),
        None => " without a server".to_string(),
    }
}

/// The units of one graph node after its name, or nothing for a node that has only one.
fn units_text(units: &BTreeSet<Unit>) -> String {
    let mut partitions = Vec::new();
    let mut instances = Vec::new();
    for unit in units {
        match unit.kind() {
            UnitKind::Single => {}
            UnitKind::Partition(index) => partitions.push(index.to_string()),
            UnitKind::Instance(index) => instances.push(index.to_string()),
        }
    }
    let mut text = String::new();
    for (name, indexes) in [("partition", partitions), ("instance", instances)] {
        match indexes.as_slice() {
            [] => {}
            [index] => text.push_str(&format!(" {name} {index}")),
            indexes => text.push_str(&format!(" {name}s {}", indexes.join(", "))),
        }
    }
    text
}

fn partitions_text(count: usize) -> String {
    match count {
        1 => "1 partition".to_string(),
        count => format!("{count} partitions"),
    }
}

fn copies_text(sync: &PartitionSync) -> String {
    let replicas = match sync.confirmed {
        1 => "1 replica".to_string(),
        confirmed => format!("{confirmed} replicas"),
    };
    format!("confirmed by {replicas} (asked for {})", sync.asked)
}

/// How a partition that was asked to reach `level` ended.
fn end_text(level: SyncLevel, sync: &PartitionSync) -> String {
    match &sync.outcome {
        PartitionSyncOutcome::Reached => match level {
            SyncLevel::Durable(SyncTarget::Owner) => "saved".to_string(),
            SyncLevel::Durable(SyncTarget::Replicas(_)) if sync.asked == 0 => {
                "saved; it runs on every server, so no other server copies it".to_string()
            }
            SyncLevel::InMemory(_) if sync.asked == 0 => {
                "it runs on every server, so no other server copies it".to_string()
            }
            SyncLevel::Durable(SyncTarget::Replicas(_)) | SyncLevel::InMemory(_) => {
                copies_text(sync)
            }
        },
        PartitionSyncOutcome::Cancelled { waiting_for } if sync.asked == 0 => {
            format!("waited for {waiting_for}")
        }
        PartitionSyncOutcome::Cancelled { waiting_for } => {
            format!("waited for {waiting_for}; {}", copies_text(sync))
        }
        PartitionSyncOutcome::Failed { reason } => format!("failed, because {reason}"),
    }
}

/// What became of the partitions, one line for those of one graph node that ended alike.
fn partition_lines(report: &SyncReport) -> Vec<String> {
    let mut alike: BTreeMap<SameEnd<'_>, BTreeSet<Unit>> = BTreeMap::new();
    for (partition, sync) in &report.partitions {
        let end = SameEnd {
            entity: &partition.unit.node,
            owner: partition.owner.as_ref(),
            sync,
        };
        alike.entry(end).or_default().insert(partition.unit.unit);
    }
    let mut lines = Vec::with_capacity(alike.len());
    for (end, units) in &alike {
        lines.push(format!(
            "  {}{}{}: {}",
            entity_text(end.entity),
            units_text(units),
            owner_text(end.owner),
            end_text(report.level, end.sync),
        ));
    }
    lines
}

/// The states no save covers, graph node by graph node, if there are any.
fn unsaved_line(unsaved: &BTreeMap<NodeRef, BTreeSet<OwnershipStateComponent>>) -> Option<String> {
    if unsaved.is_empty() {
        return None;
    }
    let mut entities = Vec::with_capacity(unsaved.len());
    for (entity, states) in unsaved {
        let states: Vec<&str> = states.iter().map(AsRef::as_ref).collect();
        entities.push(format!("{} ({})", entity_text(entity), states.join(", ")));
    }
    Some(format!(
        "not saved, because it has no saved form: {}",
        entities.join(", ")
    ))
}

/// The whole answer of a sync that ended as `report` tells. Clients that show no more than a
/// command's message show everything the report holds this way.
pub(super) fn ended_text(report: &SyncReport) -> String {
    let domain = report.domain.as_str();
    let level = report.level;
    let progress = || {
        format!(
            "{} of {} had reached it, and what was saved stays saved",
            report.counts().reached,
            partitions_text(report.partitions.len())
        )
    };
    let first = match report.ending {
        SyncEnding::Reached if report.partitions.is_empty() => {
            format!("synced domain '{domain}' {level}: it keeps no state that is saved")
        }
        SyncEnding::Reached => format!(
            "synced domain '{domain}' {level}: {} reached it",
            partitions_text(report.partitions.len())
        ),
        SyncEnding::Cancelled(SyncCancellation::Requested) => format!(
            "the SYNC {level} of domain '{domain}' was cancelled; {}",
            progress()
        ),
        SyncEnding::Cancelled(cause) => format!(
            "the SYNC {level} of domain '{domain}' was cancelled, because {cause}; {}",
            progress()
        ),
        SyncEnding::Failed => {
            format!(
                "the SYNC {level} of domain '{domain}' failed; {}",
                progress()
            )
        }
    };
    let mut lines = vec![first];
    lines.extend(partition_lines(report));
    lines.extend(unsaved_line(&report.unsaved));
    lines.join("\n")
}

/// What a running sync waits for, graph node by graph node.
pub(super) fn waits_text(waits: &BTreeMap<EntityWait, u64>) -> String {
    let mut texts = Vec::with_capacity(waits.len());
    for (wait, partitions) in waits {
        let count = match partitions {
            1 => String::new(),
            partitions => format!(" ({partitions} partitions)"),
        };
        texts.push(format!(
            "{}{count}{}: {}",
            entity_text(&wait.entity),
            owner_text(wait.owner.as_ref()),
            wait.waiting_for
        ));
    }
    if texts.is_empty() {
        return LEADERSHIP_WAIT.to_string();
    }
    texts.join("; ")
}

/// A running sync as a description lists it: its id, what it asks for and since when it runs.
pub(super) fn request_text(sync: &RunningSync) -> String {
    let clause = match sync.limit() {
        Some(limit) => format!(" {limit}"),
        None => String::new(),
    };
    format!(
        "'{}' {}{clause} since {}",
        sync.id,
        sync.level,
        sync.since.as_datetime().to_rfc3339()
    )
}

/// The answer of the `CANCEL` that called `sync` off while it waited for `waits`.
pub(super) fn called_off_text(sync: &RunningSync, waits: &BTreeMap<EntityWait, u64>) -> String {
    format!(
        "cancelled SYNC '{}': the sync of domain '{}' is called off, and what was saved stays \
         saved; it was waiting for {}",
        sync.id,
        sync.domain.as_str(),
        waits_text(waits)
    )
}

/// Why an `ENFORCE` of `sync` is refused.
pub(super) fn enforcement_refusal(sync: &RunningSync) -> String {
    format!(
        "operation '{id}' is a SYNC, which cannot be enforced: a copy that is missing cannot be \
         forced; CANCEL '{id}' calls it off",
        id = sync.id
    )
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU32, time::Duration};

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        CommandExecutionReference, DomainName, ModelKind, ModelName, NodeUnitRef, SyncFailure,
        SyncReplicas, SyncWait, SyncedPartition, Timestamp,
    };

    use super::*;

    fn entity(kind: ModelKind, name: &str) -> NodeRef {
        let name = ModelName::parse(name).assured("the test entity names are valid literals");
        NodeRef::new(kind, name)
    }

    fn server(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).assured("the test server names are valid literals")
    }

    fn domain() -> DomainName {
        DomainName::parse("payments").assured("the test domain is a valid literal")
    }

    fn one_replica() -> SyncLevel {
        let one = NonZeroU32::new(1).assured("one is above zero");
        SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::Count(one)))
    }

    fn partition(entity: NodeRef, unit: Unit, owner: Option<&str>) -> SyncedPartition {
        SyncedPartition {
            unit: NodeUnitRef::new(entity, unit),
            owner: owner.map(server),
        }
    }

    fn sync(confirmed: u32, outcome: PartitionSyncOutcome) -> PartitionSync {
        PartitionSync {
            confirmed,
            asked: 1,
            outcome,
        }
    }

    #[test]
    fn partitions_that_ended_alike_on_one_server_share_a_line() {
        let ledger = || entity(ModelKind::Deduplicator, "ledger");
        let payments = || entity(ModelKind::Relay, "payments");
        let reached = |confirmed| sync(confirmed, PartitionSyncOutcome::Reached);
        let report = SyncReport {
            domain: domain(),
            level: one_replica(),
            ending: SyncEnding::Reached,
            partitions: BTreeMap::from([
                (
                    partition(ledger(), Unit::SINGLE, Some("node-1")),
                    reached(1),
                ),
                (
                    partition(payments(), Unit::partition(0), Some("node-2")),
                    reached(2),
                ),
                (
                    partition(payments(), Unit::partition(1), Some("node-1")),
                    reached(2),
                ),
                (
                    partition(payments(), Unit::partition(3), Some("node-2")),
                    reached(2),
                ),
            ]),
            unsaved: BTreeMap::from([(
                entity(ModelKind::Emitter, "receipts"),
                BTreeSet::from([OwnershipStateComponent::EmitterUncommittedRecords]),
            )]),
        };
        assert_eq!(
            ended_text(&report),
            "synced domain 'payments' DURABLE TO 1 REPLICAS: 4 partitions reached it\n  \
             deduplicator 'ledger' on 'node-1': confirmed by 1 replica (asked for 1)\n  relay \
             'payments' partition 1 on 'node-1': confirmed by 2 replicas (asked for 1)\n  relay \
             'payments' partitions 0, 3 on 'node-2': confirmed by 2 replicas (asked for 1)\nnot \
             saved, because it has no saved form: emitter 'receipts' (emitter_uncommitted_records)"
        );
    }

    #[test]
    fn a_state_that_no_server_copies_is_told_apart_from_one_that_was_copied() {
        let on_every_server = PartitionSync {
            confirmed: 0,
            asked: 0,
            outcome: PartitionSyncOutcome::Reached,
        };
        assert_eq!(
            end_text(SyncLevel::Durable(SyncTarget::Owner), &on_every_server),
            "saved"
        );
        assert_eq!(
            end_text(one_replica(), &on_every_server),
            "saved; it runs on every server, so no other server copies it"
        );
        assert_eq!(
            end_text(SyncLevel::InMemory(SyncReplicas::All), &on_every_server),
            "it runs on every server, so no other server copies it"
        );
    }

    #[test]
    fn a_cancelled_sync_says_why_and_what_each_partition_waited_for() {
        let orders = || entity(ModelKind::Ingestor, "orders");
        let ledger = || entity(ModelKind::Deduplicator, "ledger");
        let missing = SyncWait::Replicas {
            nodes: BTreeSet::from([server("node-3")]),
        };
        let mut report = SyncReport {
            domain: domain(),
            level: one_replica(),
            ending: SyncEnding::Cancelled(SyncCancellation::Limit {
                after: Duration::from_secs(30),
            }),
            partitions: BTreeMap::from([
                (
                    partition(ledger(), Unit::SINGLE, Some("node-1")),
                    sync(1, PartitionSyncOutcome::Reached),
                ),
                (
                    partition(orders(), Unit::SINGLE, None),
                    sync(
                        0,
                        PartitionSyncOutcome::Cancelled {
                            waiting_for: SyncWait::NoOwner,
                        },
                    ),
                ),
                (
                    partition(
                        entity(ModelKind::Relay, "payments"),
                        Unit::SINGLE,
                        Some("node-2"),
                    ),
                    sync(
                        0,
                        PartitionSyncOutcome::Cancelled {
                            waiting_for: missing,
                        },
                    ),
                ),
            ]),
            unsaved: BTreeMap::new(),
        };
        let text = ended_text(&report);
        assert!(
            text.starts_with(
                "the SYNC DURABLE TO 1 REPLICAS of domain 'payments' was cancelled, because its \
                 CANCEL AFTER 30s passed; 1 of 3 partitions had reached it, and what was saved \
                 stays saved\n"
            ),
            "{text}"
        );
        for line in [
            "  ingestor 'orders' without a server: waited for a server to run it; confirmed by 0 \
             replicas (asked for 1)",
            "  relay 'payments' on 'node-2': waited for replicas on node-3; confirmed by 0 \
             replicas (asked for 1)",
        ] {
            assert!(text.lines().any(|found| found == line), "{line}: {text}");
        }
        report.ending = SyncEnding::Cancelled(SyncCancellation::Requested);
        let text = ended_text(&report);
        assert!(
            text.starts_with(
                "the SYNC DURABLE TO 1 REPLICAS of domain 'payments' was cancelled; 1 of 3"
            ),
            "{text}"
        );
    }

    #[test]
    fn a_failed_sync_names_the_lost_owner() {
        let report = SyncReport {
            domain: domain(),
            level: SyncLevel::Durable(SyncTarget::Owner),
            ending: SyncEnding::Failed,
            partitions: BTreeMap::from([(
                partition(
                    entity(ModelKind::Deduplicator, "ledger"),
                    Unit::partition(7),
                    Some("node-1"),
                ),
                sync(
                    0,
                    PartitionSyncOutcome::Failed {
                        reason: SyncFailure::OwnerLost,
                    },
                ),
            )]),
            unsaved: BTreeMap::new(),
        };
        assert_eq!(
            ended_text(&report),
            "the SYNC DURABLE TO OWNER of domain 'payments' failed; 0 of 1 partition had reached \
             it, and what was saved stays saved\n  deduplicator 'ledger' partition 7 on 'node-1': \
             failed, because its owner was lost"
        );
    }

    #[test]
    fn a_domain_without_saved_state_is_synced_at_once() {
        let report = SyncReport {
            domain: domain(),
            level: SyncLevel::Durable(SyncTarget::Owner),
            ending: SyncEnding::Reached,
            partitions: BTreeMap::new(),
            unsaved: BTreeMap::new(),
        };
        assert_eq!(
            ended_text(&report),
            "synced domain 'payments' DURABLE TO OWNER: it keeps no state that is saved"
        );
    }

    #[test]
    fn a_running_sync_is_described_with_its_id_its_clause_and_what_it_waits_for() {
        let id = CommandExecutionReference::parse("my-sync")
            .assured("the test reference is a valid literal");
        let sync = RunningSync::new(
            id,
            domain(),
            one_replica(),
            Timestamp::from_unix_nanos(0),
            Some(Duration::from_secs(30)),
        );
        assert_eq!(
            request_text(&sync),
            "'my-sync' DURABLE TO 1 REPLICAS CANCEL AFTER 30s since 1970-01-01T00:00:00+00:00"
        );
        let wait = EntityWait {
            entity: entity(ModelKind::Relay, "payments"),
            owner: Some(server("node-1")),
            waiting_for: SyncWait::Servers { assigned: 0 },
        };
        let waits = BTreeMap::from([(wait, 2)]);
        assert_eq!(
            called_off_text(&sync, &waits),
            "cancelled SYNC 'my-sync': the sync of domain 'payments' is called off, and what was \
             saved stays saved; it was waiting for relay 'payments' (2 partitions) on 'node-1': \
             more servers to keep copies (0 assigned)"
        );
        assert_eq!(waits_text(&BTreeMap::new()), LEADERSHIP_WAIT);
        assert!(enforcement_refusal(&sync).contains("CANCEL 'my-sync'"));
    }
}
