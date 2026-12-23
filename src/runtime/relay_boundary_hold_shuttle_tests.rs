//! A coordinated hold engaging on the cluster node of a relay's writer and on the relay's owner
//! while the writer's batches are on their way, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that a hold engages on both cluster nodes, whichever of them it reaches
//!   first, while the writer's batches wait for the relay's place and for its gates.
//! - **Depends on.** The production relay boundary and dispatch gates, the order in which a gate
//!   engages its cluster nodes, and the Shuttle runner.
//! - **Must not know.** Plexus, transactions, the interconnect or connector internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_model_harness::shuttle::check_random;
use nervix_models::ClusterNodeName;

use super::{tests::fixtures::RelayUnderTest, *};
use crate::{registry::EntityGateEngagementOrder, runtime_ack::AckOutcome};

const JOINS: &str = "Shuttle fails an execution when a model task panics";

/// The batches the writer sends while the hold engages.
const BATCHES: i64 = 3;

/// The cluster nodes that a hold of the relay closes its gates on.
#[derive(Clone, Copy)]
enum Side {
    Writer,
    Owner,
}

/// When the relay's one reader, on the owner's cluster node, takes what the relay holds.
#[derive(Clone, Copy)]
enum Reading {
    Throughout,
    OnceHeld,
}

/// A hold engages on the cluster node of a relay's writer and on the relay's owner while the
/// writer's batches are on their way to that owner. The writer's node starts no delivery behind its
/// closed gate, and a delivery on its way keeps no permit of that gate. The owner takes each batch
/// in through the relay's entrance, and the next one leaves the writer once the owner has it. The
/// relay holds one batch.
///
/// Both fences complete whatever the interleaving. That includes a hold that reaches the owner
/// first, since two cluster nodes that own each other's relays leave no order that suits both, and
/// a reader that takes nothing before both fences did: a batch that waits for the place holds up
/// neither. Once the hold is released, every batch reaches the reader exactly once, in the order it
/// was sent, and is acknowledged.
#[test]
fn shuttle_a_hold_engages_while_a_writer_on_another_cluster_node_sends_into_a_relay_it_closes() {
    for (writer, owner) in [("node-3", "node-1"), ("node-1", "node-2")] {
        let writer = named(writer);
        let owner = named(owner);
        assert_eq!(
            engagement_order(&writer, &owner),
            [writer, owner],
            "a gate engages the writer's cluster node before the owner's"
        );
    }
    check_random(
        || {
            shuttle::future::block_on(async {
                for order in [[Side::Writer, Side::Owner], [Side::Owner, Side::Writer]] {
                    for reading in [Reading::Throughout, Reading::OnceHeld] {
                        nervix_primitives::task::consume_budget().await;
                        hold_while_batches_are_on_their_way(order, reading).await;
                    }
                }
            });
        },
        1_000,
    );
}

/// The order in which a hold that closes `shared` engages `writer`, which hands batches of it to
/// `owner`, and `owner`.
fn engagement_order(writer: &ClusterNodeName, owner: &ClusterNodeName) -> Vec<ClusterNodeName> {
    let relay = named::<RelayName>("shared");
    EntityGateEngagementOrder::handing([(&relay, writer, owner)]).arrange(
        &BTreeSet::from([writer.clone(), owner.clone()]),
        std::slice::from_ref(&relay),
    )
}

/// The hold engages on the two cluster nodes in `order`, while the writer sends its batches.
async fn hold_while_batches_are_on_their_way(order: [Side; 2], reading: Reading) {
    // The relay as each of the two cluster nodes has it. One declared without CAPACITY has the
    // default relay buffer of one batch.
    let of_node = || {
        Arc::new(RelayUnderTest::with_places(
            nervix_models::default_relay_buffer(),
        ))
    };
    let writing = of_node();
    let owning = of_node();
    let mut reader = owning.reader("reader", AckMode::Attached);

    let mut completions = Vec::new();
    let mut batches = Vec::new();
    for value in 0..BATCHES {
        let (source, completion) = AckSet::root();
        completions.push(completion);
        batches.push(valued_batch(None, value, source));
    }
    let writer = nervix_primitives::task::spawn({
        let writing = writing.clone();
        let owning = owning.clone();
        async move {
            let unit = writing
                .services
                .unit(Unit::SINGLE)
                .assured("an unparametrized relay has one unit");
            for batch in batches {
                unit.wait_for_open_gates(None).await;
                owning
                    .send(&batch)
                    .await
                    .assured("the owner takes in every batch the writer sends");
                // The writer's own share, as its route resolves it after the dispatch.
                batch.ack_success();
            }
        }
    });
    let may_read = CancellationToken::new();
    if let Reading::Throughout = reading {
        may_read.cancel();
    }
    let reads = nervix_primitives::task::spawn({
        let may_read = may_read.clone();
        async move {
            may_read.cancelled().await;
            let mut taken = Vec::new();
            for _ in 0..BATCHES {
                let batch = reader
                    .recv()
                    .await
                    .assured("each batch reaches the relay's reader");
                taken.push(value_of(&batch));
                batch.ack_success();
            }
            (taken, reader)
        }
    });

    // The hold engages on one cluster node after the other, as its coordinator asks them. Each
    // closes the relay's gate to senders and waits until none of them keeps a permit of it.
    let mut held = Vec::new();
    for side in order {
        let relay = match side {
            Side::Writer => &writing,
            Side::Owner => &owning,
        };
        held.push(relay.held(RelayHold::Entries).await);
    }
    may_read.cancel();
    drop(held);

    writer.await.assured(JOINS);
    let (taken, mut reader) = reads.await.assured(JOINS);
    assert_eq!(taken, (0..BATCHES).collect::<Vec<_>>());
    assert!(
        matches!(reader.try_recv(), RelayTryRecv::Empty),
        "every batch reaches the relay's reader exactly once"
    );
    for completion in completions {
        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }
}
