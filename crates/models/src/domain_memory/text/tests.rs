//! Tests of the words an operator reads about the memory a graph holds now.

use nonzero_ext::nonzero;

use super::{
    super::tests::{
        MIB, buffer, node, plan, relay, replica_unavailable, report, reported, row, server, shared,
        unavailable, unknown,
    },
    *,
};
use crate::{ModelKind, NodeRef, ParametrizerName};

/// The lines of the one graph node of a report, details indented under it.
fn node_lines(memory: &DomainMemory) -> Vec<String> {
    let nodes = memory.graph_nodes();
    let [of_node] = nodes.as_slice() else {
        panic!("the test report has one graph node");
    };
    let DomainMemoryLine { figure, details } = of_node.text();
    let mut lines = vec![figure];
    for detail in details {
        lines.push(format!("  {detail}"));
    }
    lines
}

/// A report on `node`, which one server runs and which holds `holdings` there.
fn on_one_server(node: &NodeRef, holdings: NodeHoldings) -> DomainMemory {
    let measured = holdings.measured();
    report(
        vec![plan(node.clone(), &["a"])],
        vec![("a", reported(measured, vec![row(node, holdings)]))],
    )
}

#[test]
fn a_node_shows_what_it_holds_beside_what_is_planned() {
    let orders = relay("orders");
    let empty = on_one_server(&orders, NodeHoldings::NOTHING);
    assert_eq!(node_lines(&empty), ["relay orders: holds 0B; planned 1MiB"]);
    assert_eq!(
        node_lines(&on_one_server(&orders, shared(24 * MIB))),
        ["relay orders: holds 24MiB, all of it shared; planned 1MiB"]
    );
    let mut mixed = shared(64 << 10);
    mixed.own_bytes = 2 << 10;
    assert_eq!(
        node_lines(&on_one_server(&orders, mixed)),
        ["relay orders: holds 66KiB, 64KiB of it shared; planned 1MiB"]
    );
}

#[test]
fn a_limit_stands_beside_what_the_fullest_copy_takes_of_it() {
    let latest = node(ModelKind::WindowProcessor, "latest");
    let with = |copies, fullest_bytes| {
        let mut holdings = shared(3 * MIB);
        holdings.limited.push(LimitedUse {
            resource: LimitedResource::WindowState,
            limit_bytes: MIB,
            copies,
            used_bytes: fullest_bytes * copies,
            fullest_bytes,
        });
        node_lines(&on_one_server(&latest, holdings))
    };
    assert_eq!(
        with(2, 512 << 10),
        [
            "window processor latest: holds 3MiB, all of it shared; planned 1MiB",
            "  window state: the fullest of 2 copies takes 512KiB of MAX STATE SIZE 1MiB",
        ]
    );
    assert_eq!(
        with(1, 0)[1],
        "  window state: its one copy takes 0B of MAX STATE SIZE 1MiB"
    );
    assert_eq!(
        with(0, 0)[1],
        "  window state: no copy runs now, each may take MAX STATE SIZE 1MiB"
    );
}

#[test]
fn a_buffer_nobody_measures_is_named_and_an_empty_one_shows_zero() {
    let intake = node(ModelKind::Ingestor, "events_in");
    let mut queue = buffer("receive_queue", unknown());
    queue.owners = crate::BufferOwners::Independent {
        kind: crate::BufferOwner::TopicPartitionConsumer,
        count: Some(2),
    };
    queue.limits.push(crate::BufferLimit {
        amount: 1000,
        unit: crate::BufferLimitUnit::Messages,
        scope: crate::BufferLimitScope::PerOwner,
    });
    let holdings = NodeHoldings {
        own_bytes: 12 << 10,
        buffers: vec![queue],
        ..NodeHoldings::NOTHING
    };
    let memory = on_one_server(&intake, holdings);
    assert_eq!(
        node_lines(&memory),
        [
            "ingestor events_in: holds at least 12KiB; planned 1MiB",
            "  PULSAR TOPIC receive_queue: not measured, 1000 messages per topic-partition \
             consumer, 2 topic-partition consumers",
        ]
    );
    assert_eq!(
        memory.total_text(),
        "its servers together hold at least 12KiB in RAM: 1 buffer not measured"
    );
    let mut empty = buffer("completed_frames", BufferMeasurement::Measured { bytes: 0 });
    empty.connector = "SYSLOG".to_owned();
    empty.entity = "LISTENER".to_owned();
    empty.bound = "set by the intake queue capacity".to_owned();
    empty.owners = crate::BufferOwners::Independent {
        kind: crate::BufferOwner::Instance,
        count: Some(1),
    };
    assert_eq!(
        empty.to_string(),
        "SYSLOG LISTENER completed_frames: 0B, set by the intake queue capacity, 1 connector \
         instance"
    );
}

#[test]
fn a_node_on_several_servers_shows_each_of_them() {
    let orders = relay("orders");
    let on_a = reported(
        MeasuredMemory::Exactly(24 * MIB),
        vec![row(&orders, shared(24 * MIB))],
    );
    let memory = report(
        vec![plan(orders, &["a", "b"])],
        vec![("a", on_a), ("b", unavailable())],
    );
    assert_eq!(
        node_lines(&memory),
        [
            "relay orders: holds at least 24MiB, all of it shared; planned 2MiB",
            "  on a: 24MiB, all of it shared; planned 1MiB",
            "  on b: not known; planned 1MiB",
        ]
    );
    assert_eq!(
        memory.servers[&server("a")].text(),
        DomainMemoryLine {
            figure: "all domains hold 26MiB, room 998MiB limited by data".to_owned(),
            details: vec!["this domain holds 24MiB in RAM".to_owned()],
        }
    );
    assert_eq!(
        memory.servers[&server("b")].text(),
        DomainMemoryLine {
            figure: "not known: the node is not live".to_owned(),
            details: Vec::new(),
        }
    );
    assert_eq!(
        memory.total_text(),
        "its servers together hold at least 24MiB in RAM: 1 server not known"
    );
}

#[test]
fn a_node_whose_only_server_gave_no_answer_is_not_known() {
    let memory = report(
        vec![plan(relay("orders"), &["b"])],
        vec![("b", unavailable())],
    );
    assert_eq!(
        node_lines(&memory),
        ["relay orders: not known; planned 1MiB"]
    );
    assert_eq!(
        memory.total_text(),
        "its servers together hold at least 0B in RAM: 1 server not known"
    );
}

#[test]
fn a_node_that_no_server_runs_reads_as_empty() {
    let memory = report(
        vec![plan(relay("orders"), &[])],
        vec![("a", reported(MeasuredMemory::NOTHING, Vec::new()))],
    );
    assert_eq!(
        node_lines(&memory),
        ["relay orders: holds 0B; planned 1MiB"],
        "every server answered"
    );
}

#[test]
fn a_replica_nobody_answers_for_has_a_line_without_a_plan() {
    let orders = relay("orders");
    let on_a = reported(
        MeasuredMemory::Exactly(24 * MIB),
        vec![row(&orders, shared(24 * MIB))],
    );
    let memory = report(
        vec![plan(orders.clone(), &["a"])],
        vec![("a", on_a), ("b", replica_unavailable(&[orders]))],
    );
    assert_eq!(
        node_lines(&memory),
        [
            "relay orders: holds at least 24MiB, all of it shared; planned 1MiB",
            "  on a: 24MiB, all of it shared; planned 1MiB",
            "  on b: not known",
        ]
    );
}

#[test]
fn a_complete_total_says_nothing_is_missing() {
    let memory = on_one_server(&relay("orders"), shared(32 * MIB));
    assert_eq!(
        memory.total_text(),
        "its servers together hold 32MiB in RAM"
    );
}

#[test]
fn the_partitions_nobody_counted_stand_under_the_branches() {
    let live = |count| {
        LiveBranches {
            parametrizer: ParametrizerName::parse("by_tenant").expect("the test name is valid"),
            max_branches: nonzero!(2_000u64),
            count,
        }
        .text()
    };
    assert_eq!(
        live(LiveBranchCount::Stopped).figure,
        "live branches of by_tenant: none while the domain is stopped, MAX BRANCHES 2000"
    );
    let counted = live(LiveBranchCount::Running {
        counted: 12,
        uncounted: Vec::new(),
    });
    assert_eq!(
        counted.figure,
        "live branches of by_tenant: 12, MAX BRANCHES 2000"
    );
    assert!(counted.details.is_empty());
    let missing = live(LiveBranchCount::Running {
        counted: 12,
        uncounted: vec![
            UncountedPartitions {
                because: Uncounted::WithoutServer,
                partitions: nonzero!(1u64),
            },
            UncountedPartitions {
                because: Uncounted::Unanswered {
                    server: server("node-2"),
                    reason: "the node is not live".to_owned(),
                },
                partitions: nonzero!(3u64),
            },
            UncountedPartitions {
                because: Uncounted::NotInstalled {
                    server: server("node-3"),
                },
                partitions: nonzero!(1u64),
            },
        ],
    });
    assert_eq!(
        missing,
        DomainMemoryLine {
            figure: "live branches of by_tenant: at least 12, MAX BRANCHES 2000".to_owned(),
            details: vec![
                "1 partition without a server".to_owned(),
                "3 partitions on node-2 not counted: the node is not live".to_owned(),
                "1 partition on node-3 not counted: node-3 has yet to install it".to_owned(),
            ],
        }
    );
}
