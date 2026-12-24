//! Tests of which publications wait for each other, and until when.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of what a common graph node keeps apart, and of how a turn ends.
//! - **Depends on.** The turns under test and graph node names.
//! - **Must not know.** What a publication does during its turn.

use nervix_models::{DomainName, ModelKind, ModelName};
use nervix_primitives::task::{spawn, yield_now};

use super::*;

/// The ingestors `names` of one domain.
pub(super) fn ingestors(names: &[&str]) -> BTreeSet<DomainNodeRef> {
    let domain = DomainName::parse("grows").expect("the test domain is valid");
    let mut nodes = BTreeSet::new();
    for name in names {
        let name = ModelName::parse(name).expect("the test names are valid");
        nodes.insert(DomainNodeRef::node_in(
            domain.clone(),
            ModelKind::Ingestor,
            name,
        ));
    }
    nodes
}

#[nervix_primitives::test]
async fn publications_that_hand_over_a_common_graph_node_take_turns() {
    let turns = PublicationTurns::new();
    let first = turns
        .begin(&ingestors(&["orders", "refunds"]))
        .expect("no publication is under way");
    let waiting = ingestors(&["refunds", "returns"]);
    assert!(turns.begin(&waiting).is_none());

    let freed = {
        let (turns, waiting) = (turns.clone(), waiting.clone());
        spawn(async move { turns.until_free(&waiting).await })
    };
    yield_now().await;
    assert!(!freed.is_finished(), "the first publication is under way");
    drop(first);
    freed.await.expect("the end of the turn wakes the wait");

    assert!(
        turns.begin(&waiting).is_some(),
        "nothing else hands these graph nodes over"
    );
}

#[nervix_primitives::test]
async fn publications_without_a_common_graph_node_are_made_beside_each_other() {
    let turns = PublicationTurns::new();
    let _orders = turns
        .begin(&ingestors(&["orders"]))
        .expect("no publication is under way");

    let refunds = turns
        .begin(&ingestors(&["refunds"]))
        .expect("another graph node is free");
    assert!(
        turns.begin(&BTreeSet::new()).is_some(),
        "a publication that hands nothing over waits for none"
    );

    turns.until_free(&ingestors(&["returns"])).await;
    drop(refunds);
    assert!(
        turns.begin(&ingestors(&["orders"])).is_none(),
        "the end of one turn leaves the others"
    );
}
