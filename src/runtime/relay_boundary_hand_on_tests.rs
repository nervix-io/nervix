//! Relay boundary tests for an owner's hand-on of its batches to remote consumers.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that an owner's hand-on takes each batch's delivery channels in the
//!   order its buffer holds the batches and leaves the delivery to its caller, so a batch of
//!   another branch goes on while one waits for its consumer, and a later batch of the same branch
//!   waits for the channel the earlier one holds.
//! - **Depends on.** The runtime relay boundary and its test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::{AckMode, ClusterNodeName, ParseAsType, RelayName};
use nervix_primitives::time::timeout;

use super::{
    hand_on::{PartHandOn, RowsToHandOn, ToldOwner},
    *,
};
use crate::{
    runtime::test_fixtures::{staying_unit, string_branch_key},
    runtime_ack::AckSet,
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// A batch of `branch` with one row and no record acknowledgements.
fn branch_batch(branch: &str) -> RelayRecordBatch {
    RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::I64)]),
        string_branch_key("tenant", branch),
        test_runtime_row([("value".into(), RuntimeValue::I64(1))]),
        AckSet::empty(),
    )
    .assured("the fixture batch carries one valid I64 row")
}

/// An owner hands a batch on and leaves its delivery to a consumer on another node to the caller,
/// so the batch of another branch is handed on while the first waits for that consumer. A later
/// batch of the first batch's branch waits for the channel the first holds, and takes it once the
/// first's delivery ended, so each branch reaches the node in the order the buffer held it.
#[nervix_primitives::test(start_paused = true)]
async fn a_hand_on_leaves_its_delivery_to_the_caller_and_keeps_each_branch_in_order() {
    let runtime = Runtime::default();
    attach_loopback_cluster(&runtime, &named("node-1")).await;
    let dispatcher = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("the loopback cluster installs its dispatcher");
    // The consumer's node never answers, so a delivery to it waits for as long as the test holds it.
    dispatcher
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
    let relay = named::<RelayName>("orders");
    let services = RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
        0,
        0,
        vec![RemoteRuntimeConsumer {
            node_id: named::<ClusterNodeName>("node-2"),
            relay: relay.clone(),
            mode: Some(AckMode::Detached),
            unit_modes: BTreeMap::new(),
        }],
        Some(dispatcher),
        RelayPartitioning::Whole,
        nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
    );
    let domain = domain("default");
    let faults = ConfiguredFaultInjection::default();
    let (_owner_orders, orders) = watch::channel(RelayOwnerOrder::Serve);
    let tenure = staying_unit();
    let executor = nervix_execution::Executor::default();
    let told = ToldOwner {
        orders: &orders,
        tenure: &tenure,
        executor: &executor,
        session_executor: &executor,
    };

    let first_of_a = RowsToHandOn::Batch(branch_batch("a"));
    let PartHandOn::Remote(first) = services
        .hand_owner_batch_on(&domain, &relay, Unit::SINGLE, first_of_a, &faults, told)
        .await
        .part
    else {
        panic!("a batch with a consumer on another node leaves its delivery to the caller");
    };

    let first_of_b = RowsToHandOn::Batch(branch_batch("b"));
    let other_branch = timeout(
        Duration::from_secs(1),
        services.hand_owner_batch_on(&domain, &relay, Unit::SINGLE, first_of_b, &faults, told),
    )
    .await
    .expect("a batch of another branch is handed on while the first waits for its consumer");
    assert!(matches!(other_branch.part, PartHandOn::Remote(_)));

    let second_of_a = RowsToHandOn::Batch(branch_batch("a"));
    let same_branch =
        services.hand_owner_batch_on(&domain, &relay, Unit::SINGLE, second_of_a, &faults, told);
    tokio::pin!(same_branch);
    assert!(
        timeout(Duration::from_secs(1), &mut same_branch)
            .await
            .is_err(),
        "a later batch of the same branch waits for the channel the first holds"
    );

    drop(first);
    let same_branch = timeout(Duration::from_secs(1), same_branch)
        .await
        .expect("the next batch of the branch takes the channel once the first's delivery ended");
    assert!(matches!(same_branch.part, PartHandOn::Remote(_)));
}
