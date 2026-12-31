//! A parametrized entry point's branch as its partition ends the branch's lifetime, explored under
//! Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that the entry point refuses no batch of a branch whose lifetime the
//!   partition ends while a dispatch delivers it, and hands the relay the key's batches once each,
//!   in order, whichever order the table's change, the dispatches and the relay's reader take.
//! - **Depends on.** The production entry point supervisor and the dispatches it starts, the relay
//!   owner, the branch table test partition, and the model harness's Shuttle runner.
//! - **Must not know.** How a publication crosses nodes, or what the rows carry.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_interconnect::BranchDecisionKind;
use nervix_model_harness::shuttle::check_spinning_interleavings;
use nervix_models::{
    AckMode, ModelKind, ModelName, NodeRef, NodeUnitRef, ParametrizerName, ParseAsType, RelayName,
    Unit,
};

use super::*;
use crate::{
    runtime_ack::{AckCompletion, AckOutcome, AckRootTracker, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the execution when a model task panics, so no join observes one";

/// Rows of acme the route takes before the partition's change. They outnumber what the relay's
/// buffers hold, and nobody reads the relay yet, so a dispatch waits for room with a row in hand and
/// the last of them wait behind it, or are still on their way to the supervisor.
const ROWS_BEFORE_THE_CHANGE: u32 = 6;
/// Every row of acme: those above and one the route takes once acme's new lifetime is in the table.
const ROWS: u32 = ROWS_BEFORE_THE_CHANGE + 1;

/// Hands `route` one row of `key` carrying `user_id`, and returns its acknowledgement completion.
async fn send_keyed_row(
    route: &mpsc::Sender<Box<BranchHandOver>>,
    key: &Option<BranchKey>,
    user_id: u32,
) -> AckCompletion {
    let (acks, completion) = AckSet::root();
    let batch = RelayRecordBatch::single(
        test_schema(&[("user_id", ParseAsType::U32)]),
        key.clone(),
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(user_id))]),
        acks.attached(),
    )
    .assured("a one-field row matches its one-field schema");
    route
        .send(Box::new(BranchHandOver::counted_apart(batch)))
        .await
        .assured("the route takes input while it runs");
    acks.ack_success();
    completion
}

/// The partition ends acme's first lifetime and creates acme anew in one publication while the
/// route's delivery of acme waits for room with a row in hand and rows behind it. The relay's reader
/// starts only then, so the supervisor's reaction to the change races the dispatch's completion,
/// the queued rows' turns and a row of acme's new lifetime. The route ends acme's first branch only
/// once no dispatch holds it, so every row reaches the relay once, in order, and no acknowledgement
/// fails. An acknowledging source would send a refused row's whole batch again.
///
/// A refused delivery and a queued batch the route refuses both fail their acknowledgements, and
/// with them the assertions below.
#[test]
fn shuttle_a_lifetime_its_partition_ends_while_a_dispatch_delivers_it_refuses_no_batch() {
    check_spinning_interleavings(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain("default");
            install_unpaced_test_domain(&runtime, &domain);
            let relay = named::<RelayName>("notifications");
            let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(1));
            let mut fan_in = RelayRuntimeFanIn::new(
                fanout.runtime_consumer_receiver_for_mode(AckMode::Attached),
            );
            let services = nervix_primitives::sync::Arc::new(RelayBoundaryServices::new(
                fanout,
                1,
                0,
                Vec::new(),
                None,
                RelayPartitioning::Whole,
                nervix_primitives::sync::Arc::new(AckRootTracker::default()),
            ));
            let owner_task = runtime
                .spawn_relay_owner_task(&domain, &relay, Unit::SINGLE, services.clone(), None)
                .assured("a whole relay schedules its single unit");
            let parametrizer = named::<ParametrizerName>("test_branch");
            let acme = string_branch_key("tenant", "acme");
            let acme_key = acme.clone().assured("one string field forms a key");
            let partition = runtime.install_test_branch_partition(
                &domain,
                &parametrizer,
                Unit::SINGLE,
                named("node-1"),
                [(acme_key.clone(), 1)],
            );
            install_test_domain_execution(
                &runtime,
                &domain,
                tenant_parametrizer_schedule(),
                DomainRoutingSnapshot::default(),
            );
            let template = BranchTemplate {
                revision: ProcessorPlanRevision::new(),
                owner: NodeUnitRef::new(
                    NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source")),
                    Unit::SINGLE,
                ),
                root_relay: relay.clone(),
                parametrizer: Some(parametrizer),
                branch_ttl: None,
                branch_max_branches: None,
                relays: [(relay, RelayProcessorRelayTemplate { services })]
                    .into_iter()
                    .collect(),
                processors: Default::default(),
                wasm_state_reset: None,
                partition_transition: None,
            };
            let route = BranchExecutionRuntime::new(
                runtime,
                domain,
                named("source"),
                template,
                Duration::from_secs(30),
            );
            let sender = route.sender();

            let mut completions = Vec::new();
            for user_id in 1..=ROWS_BEFORE_THE_CHANGE {
                completions.push(send_keyed_row(&sender, &acme, user_id).await);
            }
            partition.publish(
                2,
                [
                    (acme_key.clone(), 1, BranchDecisionKind::Remove),
                    (acme_key, 3, BranchDecisionKind::Create),
                ],
            );
            let rows = usize::try_from(ROWS).assured("seven rows fit in usize");
            let reader = nervix_primitives::task::spawn(async move {
                let mut delivered = Vec::with_capacity(rows);
                while delivered.len() < rows {
                    let batch = fan_in
                        .recv()
                        .await
                        .assured("the relay stays open while the check reads it");
                    for index in 0..batch.record_batch().num_rows() {
                        let row = batch.runtime_row(index).assured("one Arrow row");
                        delivered.push(
                            row_value(&row, "user_id").assured("every row carries its user id"),
                        );
                    }
                    batch.ack_success();
                }
                delivered
            });
            // The last row comes once acme's new lifetime is in the table, so the route never asks
            // an owner to place acme, which no node here would answer.
            completions.push(send_keyed_row(&sender, &acme, ROWS).await);

            for (user_id, completion) in (1..=ROWS).zip(completions) {
                assert_eq!(
                    completion.wait().await,
                    AckOutcome::Ack,
                    "row {user_id} of a branch that still delivers is not refused"
                );
            }
            let delivered = reader.await.assured(MODEL_TASK_JOINS);
            let expected = (1..=ROWS).map(RuntimeValue::U32).collect::<Vec<_>>();
            assert_eq!(
                delivered, expected,
                "every row reaches the relay once, in order"
            );
            route.stop(RouteStop::Finish).await;
            owner_task
                .stop(TaskStopWait::Finish {
                    report_after: Duration::from_secs(1),
                })
                .await
                .assured("the relay owner stops");
        });
    });
}

/// Replacing a partition's owner service while the former owner publishes a removal for `acme`
/// always wakes the entry-point route and ends `acme`'s retained branch in every interleaving.
#[test]
fn shuttle_a_route_drops_a_branch_when_owner_replacement_races_former_removal() {
    check_spinning_interleavings(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let domain = domain("default");
            install_unpaced_test_domain(&runtime, &domain);
            let relay = named::<RelayName>("notifications");
            let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(1));
            let mut fan_in = RelayRuntimeFanIn::new(
                fanout.runtime_consumer_receiver_for_mode(AckMode::Attached),
            );
            let services = nervix_primitives::sync::Arc::new(RelayBoundaryServices::new(
                fanout,
                1,
                0,
                Vec::new(),
                None,
                RelayPartitioning::Whole,
                nervix_primitives::sync::Arc::new(AckRootTracker::default()),
            ));
            let owner_task = runtime
                .spawn_relay_owner_task(&domain, &relay, Unit::SINGLE, services.clone(), None)
                .assured("a whole relay schedules its single unit");
            let parametrizer = named::<ParametrizerName>("test_branch");
            let acme = string_branch_key("tenant", "acme");
            let acme_key = acme.clone().assured("one string field forms a key");
            let former = runtime.install_test_branch_partition(
                &domain,
                &parametrizer,
                Unit::SINGLE,
                named("node-1"),
                [(acme_key.clone(), 1)],
            );
            install_test_domain_execution(
                &runtime,
                &domain,
                tenant_parametrizer_schedule(),
                DomainRoutingSnapshot::default(),
            );
            crate::runtime::test_fixtures::publish_unit_state_identity(
                &runtime,
                DomainNodeUnitRef::new(
                    DomainNodeRef::node_in(
                        domain.clone(),
                        ModelKind::Ingestor,
                        named::<ModelName>("source"),
                    ),
                    Unit::SINGLE,
                ),
            );
            let template = BranchTemplate {
                revision: ProcessorPlanRevision::new(),
                owner: NodeUnitRef::new(
                    NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source")),
                    Unit::SINGLE,
                ),
                root_relay: relay.clone(),
                parametrizer: Some(parametrizer.clone()),
                branch_ttl: None,
                branch_max_branches: None,
                relays: [(relay, RelayProcessorRelayTemplate { services })]
                    .into_iter()
                    .collect(),
                processors: Default::default(),
                wasm_state_reset: None,
                partition_transition: None,
            };
            let route = BranchExecutionRuntime::new(
                runtime.clone(),
                domain.clone(),
                named("source"),
                template,
                Duration::from_secs(30),
            );
            let sender = route.sender();

            let completion = send_keyed_row(&sender, &acme, 1).await;
            let delivered = fan_in.recv().await.assured("the relay delivers acme's row");
            delivered.ack_success();
            assert_eq!(completion.wait().await, AckOutcome::Ack);
            // Synchronize once before the race so acme's initial dispatch has completed and the
            // route holds acme idle.
            let initial = route
                .checkpoint()
                .await
                .assured("the route answers its initial checkpoint");
            assert_eq!(
                crate::runtime::branch_lru_state::decode_branch_lru_snapshot(&initial.payload)
                    .assured("valid checkpoint payload")
                    .len(),
                1
            );

            let former_remove = nervix_primitives::task::spawn({
                let acme_key = acme_key.clone();
                async move {
                    // When `replace_owner` installs the successor first, `former`'s view is
                    // already given up and ignores stale publications, as in production.
                    let _ = former.try_publish(2, [(acme_key, 1, BranchDecisionKind::Remove)]);
                }
            });
            let replace_owner = nervix_primitives::task::spawn({
                let runtime = runtime.clone();
                let domain = domain.clone();
                let parametrizer = parametrizer.clone();
                async move {
                    let next = runtime.install_test_branch_partition_without_table(
                        &domain,
                        &parametrizer,
                        Unit::SINGLE,
                        named("node-2"),
                    );
                    next.replace(1, []);
                }
            });
            former_remove.await.assured(MODEL_TASK_JOINS);
            replace_owner.await.assured(MODEL_TASK_JOINS);

            // Wait for the route to wake up autonomously from the parametrizer-wide change feed
            // and release acme (without sending a checkpoint first, which could otherwise race
            // ahead of the wakeup or mask a lost notification).
            while !runtime
                .inner
                .metrics
                .describe_global_target(&domain, "INGESTOR", named::<ModelName>("source"))
                .iter()
                .any(|line| line.contains("retained_branches=0"))
            {
                nervix_primitives::task::yield_now().await;
            }
            let after = route
                .checkpoint()
                .await
                .assured("the route answers its post-race checkpoint");
            assert_eq!(
                crate::runtime::branch_lru_state::decode_branch_lru_snapshot(&after.payload)
                    .assured("valid post-race checkpoint payload")
                    .len(),
                0,
                "the route must end acme in every interleaving of owner replacement and removal"
            );

            route.stop(RouteStop::Finish).await;
            owner_task
                .stop(TaskStopWait::Finish {
                    report_after: Duration::from_secs(1),
                })
                .await
                .assured("the relay owner stops");
        });
    });
}
