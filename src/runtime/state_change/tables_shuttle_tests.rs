//! Statements that change the state of all branches of a unit while it takes one of them over,
//! explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that such a statement covers every branch its unit had begun to take
//!   over before the statement chose the branches of its page, whatever the unit's node heard of
//!   the branch and of its move, and that it covers a branch that moves at any time where the count
//!   tells which partition gets it.
//! - **Depends on.** The question of a statement to the owners of its unit's branch tables, the
//!   page made from these tables, the model of a node that follows the partitions a branch moves
//!   between and the model harness's Shuttle runner.
//! - **Must not know.** How the unit asks for a branch, what the branch keeps or what the page does
//!   to it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{DomainNodeUnitRef, ModelKind, ModelName, NodeRef, NodeUnitRef};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    task::{consume_budget, spawn},
};

use super::{
    super::{
        ChangeTurn, OwnershipHandoffFreezeWatch, RecordChange, StateOwner,
        page::{ChangePage, KeyRange},
    },
    *,
};
use crate::runtime::{
    parametrizer_partition::{Beginning, FollowingNode, News, moving_key, tenant_order},
    test_fixtures::{domain, let_the_raced_work_go_on, named},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// The unit of the partition that gets the branch, as a statement reaches it. Nothing here asks the
/// unit's task for anything, so none runs.
fn unit_of(node: &FollowingNode) -> StateChangeUnit {
    let domain = domain("default");
    let transition = node.change_of_next();
    let relay = NodeRef::new(ModelKind::Relay, named::<ModelName>("profiles"));
    let unit = DomainNodeUnitRef::new(relay.clone().in_domain(&domain), transition.unit);
    let counters = node
        .runtime
        .unit_quiesce_counters(&domain, NodeUnitRef::new(relay, transition.unit));
    StateChangeUnit {
        runtime: node.runtime.clone(),
        unit: unit.clone(),
        parametrizer: Some(transition.parametrizer.clone()),
        order: Some(tenant_order()),
        transition: Some(transition),
        owner: StateOwner::Relay {
            commands: mpsc::channel(1).0,
            fields: 1,
            change: RecordChange::Drop,
        },
        freeze: OwnershipHandoffFreezeWatch::for_unit(&node.runtime, unit),
        counters,
        turn: ChangeTurn::of_new_task(),
    }
}

/// Goes over `unit` as the run of a statement without a condition does, up to its page. The page
/// has the branch that moves if the unit had begun to take it over, as `takes_over` says, before
/// the statement judged the tables: from then on the unit alone may have the branch. Where the
/// count tells the key's partition, the page has the branch in any case.
async fn go_over(unit: &StateChangeUnit, takes_over: &AtomicBool) {
    let transition = unit.transition.as_ref();
    let transition = transition.assured("the unit takes part in a change of the count");
    let everything = KeyRange {
        after: None,
        through: None,
    };
    let stop = CancellationToken::new();
    let mut confirmed = None;
    loop {
        consume_budget().await;
        let taken_over = takes_over.load(Ordering::SeqCst);
        if let Some(tables) = unit.confirmed_tables(&transition.parametrizer, confirmed.as_ref()) {
            let page = ChangePage::of_tables(&tables, &everything, None).await;
            let covered = page
                .open()
                .any(|branch| *page.key(branch) == Some(moving_key()));
            let expected = taken_over || !transition.needs_key_lookup();
            assert!(
                covered || !expected,
                "the statement passed over the branch and would report that it is done"
            );
            return;
        }
        match unit.confirm_branch_tables(&stop).await {
            TablesConfirmation::Confirmed(tables) => confirmed = Some(tables),
            ended => panic!("nobody ends the statement or the unit, but {ended:?}"),
        }
    }
}

/// Two statements go over a unit while it takes over a branch that moves to its partition. Its node
/// gets of each decision of the partitions' owners what the schedule picks. Both statements come to
/// their page, because the owners answer.
fn statements_beside_a_takeover(beginning: Beginning) {
    shuttle::future::block_on(async move {
        let node = Arc::new(FollowingNode::start(beginning).await);
        let unit = Arc::new(unit_of(&node));
        let takes_over = Arc::new(AtomicBool::new(false));
        let moving = spawn(FollowingNode::move_branch_into_unit(
            node.clone(),
            News::any,
            takes_over.clone(),
        ));
        let statements = [(); 2].map(|()| {
            let unit = unit.clone();
            let takes_over = takes_over.clone();
            spawn(async move {
                let_the_raced_work_go_on().await;
                go_over(&unit, &takes_over).await;
            })
        });
        for statement in statements {
            statement.await.assured(MODEL_TASK_JOINS);
        }
        moving.await.assured(MODEL_TASK_JOINS);
        node.stop();
    });
}

/// The node can be out of reach of either owner for any part of the move, and of the branch's
/// beginning too. Whenever a statement goes by the tables here, it covers the branch that its unit
/// has begun to take over.
#[test]
fn shuttle_a_statement_never_passes_over_a_branch_its_unit_takes_over() {
    for beginning in Beginning::ALL {
        let model = move || statements_beside_a_takeover(beginning);
        check_random(model, 1_000);
        check_pct(model, 1_000, 3);
    }
}
