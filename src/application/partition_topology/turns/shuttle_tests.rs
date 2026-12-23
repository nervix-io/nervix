//! Publications that begin and end their turns, explored beside each other.
//!
//! Layer: test harness.
//! - **Owns.** That publications which hand over a common graph node are never made at once, and that
//!   each of them comes to its turn.
//! - **Depends on.** The production turns and Shuttle's scheduler.
//! - **Must not know.** What a publication does during its turn.
//!
//! A turn whose end wakes nobody leaves a publication waiting for ever, which Shuttle reports as a
//! deadlock.

use std::collections::BTreeMap;

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{consume_budget, spawn, yield_now},
};

use super::{tests::ingestors, *};

const JOINED: &str = "a modeled task's panic fails the Shuttle execution before its joiner resumes";

fn explore(check: impl Fn() + Send + Sync + Clone + 'static) {
    check_random(check.clone(), 1_000);
    check_pct(check, 1_000, 3);
}

/// How many publications hand over each graph node at this moment.
type HandedOver = Arc<BTreeMap<DomainNodeRef, AtomicUsize>>;

/// A watcher that makes one publication of `nodes` as soon as its turn comes.
async fn publish(turns: PublicationTurns, nodes: BTreeSet<DomainNodeRef>, handed_over: HandedOver) {
    loop {
        consume_budget().await;
        let Some(turn) = turns.begin(&nodes) else {
            turns.until_free(&nodes).await;
            continue;
        };
        for node in &nodes {
            assert_eq!(
                handed_over[node].fetch_add(1, Ordering::SeqCst),
                0,
                "two publications hand over the same graph node at once"
            );
        }
        yield_now().await;
        for node in &nodes {
            handed_over[node].fetch_sub(1, Ordering::SeqCst);
        }
        drop(turn);
        return;
    }
}

/// Three watchers share graph nodes in a chain: the first and the last share none, and each shares
/// one with the watcher between them. No two that share one publish at once, and all three publish.
#[test]
fn shuttle_publications_of_a_common_graph_node_take_turns_and_each_gets_one() {
    explore(|| {
        shuttle::future::block_on(async {
            let publications: [&[&str]; 3] =
                [&["orders"], &["orders", "refunds"], &["refunds", "returns"]];
            let turns = PublicationTurns::new();
            let mut handed_over = BTreeMap::new();
            for node in ingestors(&["orders", "refunds", "returns"]) {
                handed_over.insert(node, AtomicUsize::new(0));
            }
            let handed_over = Arc::new(handed_over);
            let mut watchers = Vec::new();
            for names in publications {
                let publishing = publish(turns.clone(), ingestors(names), handed_over.clone());
                watchers.push(spawn(publishing));
            }
            for watcher in watchers {
                watcher.await.assured(JOINED);
            }
            assert!(
                turns
                    .begin(&ingestors(&["orders", "refunds", "returns"]))
                    .is_some(),
                "every turn ended"
            );
        });
    });
}
