//! Whole-value properties of the drop, stop and sync reports, and the fixtures and refusals of the
//! first two.
//!
//! Layer: test harness.
//! - **Owns.** Round trips comparing every bit of the three reports, and the current decoder
//!   refusals of a drop's and a stop's. The sync report keeps its own beside its codec.
//! - **Depends on.** Production codecs, current tables and bounded report generation.
//! - **Must not know.** How a node collects a report, or the text an answer renders it as.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "verifies the command report boundary")
)]

use flatbuffers::FlatBufferBuilder;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::{ModelKind, ModelName, SyncEnding, SyncLevel, SyncTarget};

use super::{sync_report::tests::sync_example, *};
use crate::{
    CommandDisposition, Reply, ReplyBody, SessionLimits,
    tests::{
        fixtures::{name, reference, request, round_trip_reply},
        samples::command_outcome,
    },
};

/// A drop of two entities, one that held work of every kind and one that held none, that one node
/// did not report.
pub(crate) fn drop_example() -> DropReport {
    let mut held = BTreeMap::new();
    for (index, &kind) in (0_u64..).zip(ALL_DISCARDED_WORK_KINDS) {
        let items = u64::MAX
            .checked_sub(index)
            .assured("a short list's index is at most u64::MAX");
        held.insert(kind, items);
    }
    let mut entities = BTreeMap::new();
    entities.insert(
        NodeRef::new(ModelKind::Reorderer, name::<ModelName>("held")),
        held,
    );
    entities.insert(
        NodeRef::new(ModelKind::Deduplicator, name::<ModelName>("dedup_txns")),
        BTreeMap::new(),
    );
    DropReport {
        entities,
        unreported: BTreeSet::from([name("node-2"), name("node-3")]),
    }
}

/// A stop that ended as `ending`, whose teardown cut work of every kind on one node, cut nothing on
/// another, and was not reported by a third.
pub(crate) fn stop_example(ending: StopEnding) -> StopReport {
    let entity = NodeRef::new(
        ModelKind::WindowProcessor,
        name::<ModelName>("collection_window"),
    );
    let mut cuts = StopCuts::default();
    for &kind in ALL_STOP_CUT_KINDS {
        cuts.add(entity.clone(), kind, u64::MAX);
    }
    let mut nodes = BTreeMap::new();
    nodes.insert(name("node-1"), NodeStopReport::Reported { cuts });
    nodes.insert(
        name("node-2"),
        NodeStopReport::Reported {
            cuts: StopCuts::default(),
        },
    );
    nodes.insert(name("node-3"), NodeStopReport::Unreported);
    StopReport {
        domain: name("tenant"),
        ending,
        teardown: DomainStopReport { nodes },
    }
}

/// Sends the reports beside each other in one command outcome, whatever the command was, and
/// expects the same outcome back.
pub(crate) fn round_trip(
    drop_report: Option<DropReport>,
    stop_report: Option<StopReport>,
    sync_report: Option<SyncReport>,
) {
    let mut outcome = command_outcome(CommandDisposition::Completed {
        already_existed: false,
    });
    outcome.drop_report = drop_report.map(Box::new);
    outcome.stop_report = stop_report.map(Box::new);
    outcome.sync_report = sync_report.map(Box::new);
    let reply = Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome)),
    };
    assert_eq!(round_trip_reply(&reply), reply);
}

#[test]
fn a_drop_report_keeps_every_kind_count_and_unreported_node() {
    round_trip(Some(drop_example()), None, None);
    round_trip(
        Some(DropReport {
            entities: BTreeMap::new(),
            unreported: BTreeSet::new(),
        }),
        None,
        None,
    );
}

#[test]
fn a_stop_report_keeps_its_ending_its_enforcing_request_and_every_cut() {
    let operator = StopRequestId::Operator(reference("0192d4e4-7b36-7c3e-9f00-5b2d8c3a1e44"));
    for ending in [
        StopEnding::Completed,
        StopEnding::Enforced { by: operator },
        StopEnding::Enforced {
            by: StopRequestId::Licensing,
        },
    ] {
        round_trip(None, Some(stop_example(ending)), None);
    }
    let mut no_nodes = stop_example(StopEnding::Completed);
    no_nodes.teardown.nodes.clear();
    round_trip(None, Some(no_nodes), None);
}

#[test]
fn the_reports_travel_beside_each_other_and_the_message() {
    round_trip(
        Some(drop_example()),
        Some(stop_example(StopEnding::Completed)),
        Some(sync_example(
            SyncLevel::Durable(SyncTarget::Owner),
            SyncEnding::Reached,
        )),
    );
}

/// One kind's discarded work, exactly as its table carries it.
#[derive(Debug, Clone, Copy)]
struct RawWork {
    kind: wire::DiscardedWorkKind,
    items: u64,
}

/// One dropped entity, exactly as its table carries it.
#[derive(Debug, Clone, Copy)]
struct RawDropped<'a> {
    kind: wire::ModelKind,
    name: &'a str,
    discarded: &'a [RawWork],
}

/// A drop report that lists `entities` and `unreported` exactly as given, which the typed report
/// cannot hold unless both are sets in canonical order.
fn raw_drop(entities: &[RawDropped<'_>], unreported: &[&str]) -> Vec<u8> {
    let mut builder = FlatBufferBuilder::new();
    let mut tables = Vec::new();
    for dropped in entities {
        let name = builder.create_string(dropped.name);
        let entity = wire::NodeRef::create(
            &mut builder,
            &wire::NodeRefArgs {
                kind: Some(dropped.kind),
                name: Some(name),
            },
        );
        let mut works = Vec::new();
        for work in dropped.discarded {
            works.push(wire::DiscardedWork::create(
                &mut builder,
                &wire::DiscardedWorkArgs {
                    kind: Some(work.kind),
                    items: work.items,
                },
            ));
        }
        let discarded = builder.create_vector(&works);
        tables.push(wire::DroppedEntity::create(
            &mut builder,
            &wire::DroppedEntityArgs {
                entity: Some(entity),
                discarded: Some(discarded),
            },
        ));
    }
    let entities = builder.create_vector(&tables);
    let names = unreported
        .iter()
        .map(|name| builder.create_string(name))
        .collect::<Vec<_>>();
    let unreported = builder.create_vector(&names);
    let root = wire::DropReport::create(
        &mut builder,
        &wire::DropReportArgs {
            entities: Some(entities),
            unreported: Some(unreported),
        },
    );
    builder.finish(root, None);
    builder.finished_data().to_vec()
}

fn decode_raw_drop(bytes: &[u8]) -> Result<DropReport, Report<WireDecodeError>> {
    let table = flatbuffers::root::<wire::DropReport<'_>>(bytes)
        .assured("the hand-built table is structurally valid");
    decode_drop_report(Decoder::new(&SessionLimits::DEFAULT), table)
}

#[test]
fn a_drop_report_with_an_invalid_entry_is_refused() {
    let held = RawWork {
        kind: wire::DiscardedWorkKind::HeldRows,
        items: 1,
    };
    let undelivered = RawWork {
        kind: wire::DiscardedWorkKind::UndeliveredRecords,
        items: 1,
    };
    let undeclared = RawWork {
        kind: wire::DiscardedWorkKind(255),
        items: 1,
    };
    let dedup = RawDropped {
        kind: wire::ModelKind::Deduplicator,
        name: "dedup",
        discarded: &[],
    };
    let reorderer = |discarded| RawDropped {
        kind: wire::ModelKind::Reorderer,
        name: "held",
        discarded,
    };
    let in_order = [undelivered, held];
    let sorted = raw_drop(&[dedup, reorderer(&in_order)], &["node-1", "node-2"]);
    assert!(decode_raw_drop(&sorted).is_ok());

    let one = [held];
    let kinds_out_of_order = [held, undelivered];
    let repeated_kind = [held, held];
    let undeclared_kind = [undeclared];
    for (entities, unreported) in [
        // A repeated entity, and entities out of order.
        (vec![reorderer(&one), reorderer(&one)], vec!["node-1"]),
        (vec![reorderer(&one), dedup], vec![]),
        // Kinds out of order, a repeated kind, and one the schema does not declare.
        (vec![reorderer(&kinds_out_of_order)], vec![]),
        (vec![reorderer(&repeated_kind)], vec![]),
        (vec![reorderer(&undeclared_kind)], vec![]),
        // A repeated node, nodes out of order, and a name no node can have.
        (vec![], vec!["node-1", "node-1"]),
        (vec![], vec!["node-2", "node-1"]),
        (vec![], vec!["node 1"]),
    ] {
        let bytes = raw_drop(&entities, &unreported);
        assert!(
            decode_raw_drop(&bytes).is_err(),
            "an invalid drop report was accepted: {entities:?} {unreported:?}"
        );
    }
}

/// One cut of one entity's work, exactly as its table carries it.
#[derive(Debug, Clone, Copy)]
struct RawCut<'a> {
    entity: &'a str,
    kind: wire::StopCutKind,
    items: u64,
}

/// One node's teardown, exactly as its table carries it.
#[derive(Debug, Clone, Copy)]
struct RawNode<'a> {
    node: &'a str,
    /// Each of its cuts, of the emitter it names, or `None` for a node that did not report.
    cuts: Option<&'a [RawCut<'a>]>,
}

/// A stop report of `domain` that ended as `ending` with `nodes`, exactly as given. The request
/// that enforces it has no execution reference a command can have.
fn raw_stop(domain: &str, ending: wire::StopEnding, nodes: &[RawNode<'_>]) -> Vec<u8> {
    let mut builder = FlatBufferBuilder::new();
    let domain = builder.create_string(domain);
    let ending_value = match ending {
        wire::StopEnding::StopCompleted => {
            wire::StopCompleted::create(&mut builder, &wire::StopCompletedArgs {}).as_union_value()
        }
        _ => {
            let execution_reference = builder.create_string("not an execution reference");
            let by = wire::OperatorStopRequest::create(
                &mut builder,
                &wire::OperatorStopRequestArgs {
                    execution_reference: Some(execution_reference),
                },
            );
            wire::StopEnforced::create(
                &mut builder,
                &wire::StopEnforcedArgs {
                    by_type: wire::StopRequest::OperatorStopRequest,
                    by: Some(by.as_union_value()),
                },
            )
            .as_union_value()
        }
    };
    let mut tables = Vec::new();
    for teardown in nodes {
        let name = builder.create_string(teardown.node);
        let (cuts_type, cuts) = match teardown.cuts {
            Some(cuts) => {
                let mut entries = Vec::new();
                for cut in cuts {
                    let entity_name = builder.create_string(cut.entity);
                    let entity = wire::NodeRef::create(
                        &mut builder,
                        &wire::NodeRefArgs {
                            kind: Some(wire::ModelKind::Emitter),
                            name: Some(entity_name),
                        },
                    );
                    entries.push(wire::StopCut::create(
                        &mut builder,
                        &wire::StopCutArgs {
                            entity: Some(entity),
                            kind: Some(cut.kind),
                            items: cut.items,
                        },
                    ));
                }
                let cuts = builder.create_vector(&entries);
                let reported = wire::ReportedStopCuts::create(
                    &mut builder,
                    &wire::ReportedStopCutsArgs { cuts: Some(cuts) },
                );
                (
                    wire::NodeStopCuts::ReportedStopCuts,
                    reported.as_union_value(),
                )
            }
            None => {
                let unreported = wire::UnreportedStopCuts::create(
                    &mut builder,
                    &wire::UnreportedStopCutsArgs {},
                );
                (
                    wire::NodeStopCuts::UnreportedStopCuts,
                    unreported.as_union_value(),
                )
            }
        };
        tables.push(wire::NodeStopReport::create(
            &mut builder,
            &wire::NodeStopReportArgs {
                node: Some(name),
                cuts_type,
                cuts: Some(cuts),
            },
        ));
    }
    let nodes = builder.create_vector(&tables);
    let root = wire::StopReport::create(
        &mut builder,
        &wire::StopReportArgs {
            domain: Some(domain),
            ending_type: ending,
            ending: Some(ending_value),
            nodes: Some(nodes),
        },
    );
    builder.finish(root, None);
    builder.finished_data().to_vec()
}

fn decode_raw_stop(bytes: &[u8]) -> Result<StopReport, Report<WireDecodeError>> {
    let table = flatbuffers::root::<wire::StopReport<'_>>(bytes)
        .assured("the hand-built table is structurally valid");
    decode_stop_report(Decoder::new(&SessionLimits::DEFAULT), table)
}

#[test]
fn a_stop_report_with_an_invalid_entry_is_refused() {
    let completed = wire::StopEnding::StopCompleted;
    let cut = |entity, kind, items| RawCut {
        entity,
        kind,
        items,
    };
    let published = |kind, items| cut("published", kind, items);
    let cuts = [
        published(wire::StopCutKind::PublishOnTheWire, 1),
        published(wire::StopCutKind::RelayBatches, 2),
    ];
    let undeclared_cuts = [published(wire::StopCutKind(255), 1)];
    let reported = |node| RawNode {
        node,
        cuts: Some(&cuts),
    };
    let unreported = |node| RawNode { node, cuts: None };
    let valid = raw_stop(
        "tenant",
        completed,
        &[reported("node-1"), unreported("node-2")],
    );
    assert!(decode_raw_stop(&valid).is_ok());
    for (domain, ending, nodes) in [
        // A domain name no domain can have.
        ("not a domain", completed, vec![]),
        // Nodes out of order, and a repeated node.
        (
            "tenant",
            completed,
            vec![unreported("node-2"), reported("node-1")],
        ),
        (
            "tenant",
            completed,
            vec![unreported("node-1"), reported("node-1")],
        ),
        // An enforcing request that is not an execution reference.
        ("tenant", wire::StopEnding::StopEnforced, vec![]),
        // A cut kind the schema does not declare.
        (
            "tenant",
            completed,
            vec![RawNode {
                node: "node-1",
                cuts: Some(&undeclared_cuts),
            }],
        ),
        // Cuts out of order, a repeated entity and kind, and a cut of nothing.
        (
            "tenant",
            completed,
            vec![RawNode {
                node: "node-1",
                cuts: Some(&[
                    published(wire::StopCutKind::RelayBatches, 1),
                    published(wire::StopCutKind::PublishOnTheWire, 1),
                ]),
            }],
        ),
        (
            "tenant",
            completed,
            vec![RawNode {
                node: "node-1",
                cuts: Some(&[
                    cut("published_b", wire::StopCutKind::PublishOnTheWire, 1),
                    published(wire::StopCutKind::PublishOnTheWire, 1),
                ]),
            }],
        ),
        (
            "tenant",
            completed,
            vec![RawNode {
                node: "node-1",
                cuts: Some(&[
                    published(wire::StopCutKind::PublishOnTheWire, 1),
                    published(wire::StopCutKind::PublishOnTheWire, 2),
                ]),
            }],
        ),
        (
            "tenant",
            completed,
            vec![RawNode {
                node: "node-1",
                cuts: Some(&[published(wire::StopCutKind::PublishOnTheWire, 0)]),
            }],
        ),
    ] {
        let bytes = raw_stop(domain, ending, &nodes);
        assert!(
            decode_raw_stop(&bytes).is_err(),
            "an invalid stop report was accepted: {domain} {ending:?} {nodes:?}"
        );
    }
}

/// A stop report whose ending, enforcing request and one node's cuts carry the given union members.
fn raw_stop_members(
    ending_type: wire::StopEnding,
    by_type: wire::StopRequest,
    cuts_type: wire::NodeStopCuts,
) -> Vec<u8> {
    let mut builder = FlatBufferBuilder::new();
    let domain = builder.create_string("tenant");
    let by = wire::LicensingStopRequest::create(&mut builder, &wire::LicensingStopRequestArgs {});
    let ending = wire::StopEnforced::create(
        &mut builder,
        &wire::StopEnforcedArgs {
            by_type,
            by: Some(by.as_union_value()),
        },
    );
    let name = builder.create_string("node-1");
    let cuts = wire::UnreportedStopCuts::create(&mut builder, &wire::UnreportedStopCutsArgs {});
    let node = wire::NodeStopReport::create(
        &mut builder,
        &wire::NodeStopReportArgs {
            node: Some(name),
            cuts_type,
            cuts: Some(cuts.as_union_value()),
        },
    );
    let nodes = builder.create_vector(&[node]);
    let root = wire::StopReport::create(
        &mut builder,
        &wire::StopReportArgs {
            domain: Some(domain),
            ending_type,
            ending: Some(ending.as_union_value()),
            nodes: Some(nodes),
        },
    );
    builder.finish(root, None);
    builder.finished_data().to_vec()
}

#[test]
fn a_stop_report_with_an_undeclared_union_member_is_refused() {
    let enforced = wire::StopEnding::StopEnforced;
    let licensing = wire::StopRequest::LicensingStopRequest;
    let unreported = wire::NodeStopCuts::UnreportedStopCuts;
    let declared = decode_raw_stop(&raw_stop_members(enforced, licensing, unreported))
        .assured("every member of the report is declared");
    assert_eq!(
        declared.ending,
        StopEnding::Enforced {
            by: StopRequestId::Licensing
        }
    );
    for (ending_type, by_type, cuts_type) in [
        (wire::StopEnding(255), licensing, unreported),
        (enforced, wire::StopRequest(255), unreported),
        (enforced, licensing, wire::NodeStopCuts(255)),
    ] {
        let bytes = raw_stop_members(ending_type, by_type, cuts_type);
        assert!(
            decode_raw_stop(&bytes).is_err(),
            "an undeclared member was accepted: {ending_type:?} {by_type:?} {cuts_type:?}"
        );
    }
}

#[test]
fn bolero_command_reports_keep_every_entity_kind_count_node_and_request() {
    bolero::check!()
        .with_type::<[u8; 1024]>()
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(&input[1..], Domain::Vocabulary);
            let drop_report = if input[0] & 1 == 0 {
                None
            } else {
                Some(arbitrary.drop_report())
            };
            let stop_report = if input[0] & 2 == 0 {
                None
            } else {
                Some(arbitrary.stop_report())
            };
            let sync_report = if input[0] & 4 == 0 {
                None
            } else {
                Some(arbitrary.sync_report())
            };
            round_trip(drop_report, stop_report, sync_report);
        });
}
