//! What a running emitter does with its input while its domain stops or its node saves what it
//! holds, and what it answers the teardown that ends it.
//!
//! Layer: test harness.
//! - **Owns.** What a retrying emitter takes from its relay once a stop or a save begins, once a
//!   stop is called off and while its domain goes on elsewhere, and that a teardown reports each
//!   record its emitter still held, and none its destination took.
//! - **Depends on.** The fixture that runs the task of one planned emitter, the node's part in a
//!   stop's drain, its teardown and its save, and a client consumer, whose attaching is a
//!   destination that comes back.
//! - **Must not know.** How a stop's owner reaches the nodes it asks, or how a connector encodes or
//!   sends a record.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use nervix_interconnect::domain_stop::{StopReportAnswer, StopWaitKind};
use nervix_models::{
    CommandExecutionReference, DomainState, DomainStatus, DomainStop, DomainStopCause,
    DomainStopEnding, NodeRef, StopCutKind, StopCuts, StopEnding, StopRequestId,
};
use nervix_primitives::time::timeout;

use super::{
    drop_tests::{DeliveredRow, EmitterSetup, OBSERVATION, Order, PLAIN, RunningEmitter},
    *,
};
use crate::{
    runtime::{
        DomainsElsewhere, LocalSaveReport, MaterializedRelayStateOriginator, RelayOwnerAdmission,
        RelayOwnerBatchCompletion,
        client_emitter::{ClientEmitterAnswer, ClientEmitterConsumer, ClientEmitterDelivery},
        domain_stop::StopTeardown,
        test_fixtures::{
            FilledCpuPlace, named, node_worker_stack::on_a_node_worker_stack,
            offloaded_vm_settings, unpaced_domain_state,
        },
    },
    runtime_ack::AckOutcome,
    runtime_schema::RuntimeRecordMetadata,
};

/// An emitter whose destination is down for the whole test: the node has no resolver, so its first
/// attempt fails, and the retry that attempt begins comes due long after the test.
const UNAVAILABLE: &str = "CREATE HTTP REQUEST EMITTER published FROM orders TO api METHOD 'POST' \
                           PATH '/orders' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY MODE ACK RETRY \
                           POLICY BACKOFF 10m MAX 10m WITHOUT BODY FLUSH IMMEDIATE;";

/// An emitter whose destination is a client consumer, retried without a pause. Its size boundary
/// starts a publish with each batch it takes.
const CONSUMED: &str = "CREATE CLIENT CONSUMER EMITTER published FROM orders TO SCHEMA order MODE \
                        ACK SEQUENTIAL ACK TIMEOUT 10m RETRY POLICY BACKOFF 1ms MAX 1ms INHERIT \
                        ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH EACH 10m MAX BATCH SIZE 1B;";

/// The same emitter, which holds each batch until the relay `settings` has state.
const CONSUMED_WITH_STATE: &str =
    "CREATE CLIENT CONSUMER EMITTER published FROM orders USING MATERIALIZED STATE settings \
     REQUIRED WAIT TO SCHEMA order MODE ACK SEQUENTIAL ACK TIMEOUT 10m RETRY POLICY BACKOFF 1ms \
     MAX 1ms INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH EACH 10m MAX BATCH SIZE 1B;";

/// Batches of one record each that wait behind the one being retried.
const WAITING: usize = 3;

/// The emitter of the fixture, as a schedule names it.
fn published() -> NodeRef {
    NodeRef::new(ModelKind::Emitter, named::<ModelName>("published"))
}

/// What a teardown cuts when the emitter answers `held` and nothing else is left.
fn cuts_of_the_emitter(held: &[(StopCutKind, usize)]) -> StopCuts {
    let mut cuts = StopCuts::default();
    for (kind, items) in held {
        cuts.add(published(), *kind, (*items).arch_into());
    }
    cuts
}

/// What a teardown cuts when the emitter holds `records` records and nothing else is left.
fn undelivered(records: usize) -> StopCuts {
    cuts_of_the_emitter(&[(StopCutKind::EmitterUndelivered, records)])
}

/// The `STOP` each of these teardowns serves.
fn operator_stop() -> StopRequestId {
    StopRequestId::Operator(
        CommandExecutionReference::parse("operator-stop").assured("the fixed reference is valid"),
    )
}

/// The committed record of a stop that ended as `ending`, which every node tears its part down for.
fn stopped(domain: &DomainName, ending: StopEnding) -> DomainState {
    let mut state = unpaced_domain_state(domain.as_str());
    state.status = DomainStatus::Stopped;
    state.stop = Some(DomainStop::Ended(DomainStopEnding {
        cause: DomainStopCause::Operator,
        ending,
        resolved: vec![operator_stop()],
        report: None,
    }));
    state
}

/// Begins the teardown of the stopped domain on its node, as a node does when it applies the
/// revision that carries the stop's ending: it records what it cuts while the domain's tasks still
/// run, and installs the stopped domain.
async fn begin_teardown(runtime: &Runtime, stopped: &DomainState, domain: &DomainName) {
    let domains = BTreeMap::from([(domain.clone(), stopped.clone())]);
    runtime.capture_stop_teardowns(&domains).await;
    runtime.sync_domains(&domains);
}

/// Ends the execution of the stopped domain, whose emitters finish by `finish_by`, and answers what
/// the node reports then.
async fn end_teardown(
    runtime: &Runtime,
    domain: &DomainName,
    finish_by: nervix_primitives::time::Instant,
) -> StopReportAnswer {
    let (_, mut execution) = runtime
        .inner
        .executions
        .remove(domain)
        .assured("the fixture installed the domain's execution");
    execution.routing.deactivate();
    Box::pin(runtime.stop_domain_execution(domain, execution, finish_by)).await;
    let start_version = runtime
        .inner
        .domains
        .get(domain)
        .assured("the fixture installed the stopped domain")
        .start_version;
    runtime
        .stop_report_once_torn_down(domain, start_version)
        .await
}

/// Checks that no holder of `records` answered them as done although every other consumer of their
/// relay did, so the source that waits for them sends them again.
async fn assert_sent_again(records: Vec<DeliveredRow>) {
    for (record, delivered) in records.into_iter().enumerate() {
        let DeliveredRow {
            completion,
            other_consumer,
        } = delivered;
        other_consumer.ack_success();
        let heard = timeout(OBSERVATION, completion.wait())
            .await
            .assured("the ended emitter leaves no record waiting for its answer");
        assert!(
            matches!(heard, AckOutcome::NoAck(_)),
            "record {record}: a cut record is not acknowledged"
        );
    }
}

/// Checks that the emitter answered each of `records` as done.
async fn assert_done(records: Vec<DeliveredRow>) {
    for (record, delivered) in records.into_iter().enumerate() {
        let DeliveredRow {
            completion,
            other_consumer,
        } = delivered;
        other_consumer.ack_success();
        assert_eq!(
            timeout(OBSERVATION, completion.wait())
                .await
                .assured("a delivered record is answered at once"),
            AckOutcome::Ack,
            "record {record}: a delivered record is acknowledged"
        );
    }
}

/// Gives every task that can go on far more turns than the emitter needs to take its input, so what
/// is left afterwards is what the emitter refuses.
async fn let_every_task_go_on() {
    for _ in 0..256 {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::task::yield_now().await;
    }
}

/// What the node of `runtime` holds of `domain`, by kind, as a stop's drain and a node's save read
/// it.
fn held_by(runtime: &Runtime, domain: &DomainName) -> BTreeMap<StopWaitKind, u64> {
    let mut held = BTreeMap::new();
    for entry in runtime.observe_stopping_domain(domain).entries {
        let counted = held.insert(entry.kind, entry.items);
        assert_eq!(counted, None, "the fixture runs one relay and one emitter");
    }
    held
}

impl RunningEmitter {
    fn holds(&self) -> BTreeMap<StopWaitKind, u64> {
        held_by(&self.runtime, &self.domain)
    }

    /// Commits `status` for the domain, as the revision that carries it does.
    fn commit(&self, status: DomainStatus) {
        let mut state = unpaced_domain_state(self.domain.as_str());
        state.status = status;
        self.runtime
            .sync_domains(&BTreeMap::from([(self.domain.clone(), state)]));
    }

    /// The relay admits every one of `batches`, and its owner hands them on one after another, each
    /// once the emitter has room for it.
    fn relay(&self, batches: Vec<RelayRecordBatch>) -> nervix_primitives::task::JoinHandle<()> {
        let fanout = self.orders.clone();
        for _ in &batches {
            RelayOwnerAdmission::new(fanout.transit().clone()).accept();
        }
        nervix_primitives::task::spawn(async move {
            for batch in batches {
                nervix_primitives::task::consume_budget().await;
                let completion = RelayOwnerBatchCompletion::new(fanout.transit().clone());
                fanout
                    .consumers()
                    .runtime_consumer_broadcast_for_mode(AckMode::Attached)
                    .broadcast(batch)
                    .await
                    .assured("the emitter reads the relay for as long as the relay hands on");
                drop(completion);
            }
        })
    }

    /// Has the relay hand on `batches` batches of one record each and returns the records.
    fn relay_records(&self, batches: usize) -> Vec<DeliveredRow> {
        self.relay_orders(&vec![PLAIN; batches])
    }

    /// Has the relay hand on one batch per entry in `orders` and returns their records.
    fn relay_orders(&self, orders: &[Order]) -> Vec<DeliveredRow> {
        let mut waiting = Vec::with_capacity(orders.len());
        let mut records = Vec::with_capacity(orders.len());
        for order in orders {
            let (batch, rows) = self.batch_of(&[*order]);
            waiting.push(batch);
            records.extend(rows);
        }
        self.relay(waiting);
        records
    }

    async fn wait_until_it_reports(&self, what: &str, expected: &[(StopWaitKind, usize)]) {
        let mut holds = BTreeMap::new();
        for (kind, items) in expected {
            holds.insert(*kind, (*items).arch_into());
        }
        self.wait_until(what, |emitter| emitter.holds() == holds)
            .await;
    }

    /// Attaches a consumer that has room for everything the emitter can offer.
    async fn attach_consumer(&self) -> ClientEmitterConsumer {
        let (_, consumer) = self
            .runtime
            .open_client_consumer(
                &self.domain,
                &named("published"),
                &self.schema.declared_fields(),
                16,
                std::num::NonZeroU64::new(1 << 20).assured("a literal credit"),
                false,
            )
            .await
            .assured("the running emitter takes a consumer of its own schema");
        consumer
    }

    /// Waits until `consumer` is offered a record.
    async fn wait_until_offered(
        &self,
        consumer: &mut ClientEmitterConsumer,
    ) -> ClientEmitterDelivery {
        timeout(OBSERVATION, consumer.attempts.next())
            .await
            .assured("the retry offers what the emitter holds to the consumer that attached")
            .assured("the emitter's endpoint outlives its running task")
    }

    /// The owner of what the relay `settings` materializes, which no schedule places elsewhere.
    fn settings(&self) -> MaterializedRelayStateOriginator {
        let relay = named::<RelayName>("settings");
        let placement = self
            .runtime
            .owner_state_placement_for_unit(
                &self.domain,
                RuntimeStateKind::MaterializedRelay,
                ModelKind::Relay,
                &relay,
                Unit::SINGLE,
                None,
            )
            .assured("the fixture published the identity of the relay's state");
        let schema = self
            .runtime
            .domain_routing(&self.domain)
            .assured("the fixture installed its domain's routing")
            .load()
            .relay_schemas
            .get(&relay)
            .assured("the fixture declares the relay")
            .arrow_schema();
        self.runtime
            .replicated_materialized_stream_state(placement, schema, None, Vec::new(), None)
            .originator
            .take()
            .assured("a relay without an assigned owner originates its state here")
    }

    /// Builds the row that satisfies the `settings` materialized state dependency.
    fn setting_row(&self) -> RuntimeRow {
        let schema = self
            .runtime
            .domain_routing(&self.domain)
            .assured("the fixture installed its domain's routing")
            .load()
            .relay_schemas
            .get(&named::<RelayName>("settings"))
            .assured("the fixture declares the relay")
            .clone();
        schema
            .batch_from_test_rows([[(
                "label".to_string(),
                RuntimeValue::String("ready".to_string()),
            )]])
            .assured("the row matches the relay's schema")
            .runtime_row(
                0,
                RuntimeRecordMetadata::from_ingested_at_watermarks(
                    Timestamp::from_unix_nanos(1),
                    Timestamp::from_unix_nanos(1),
                ),
            )
            .assured("the batch has its one row")
    }

    /// Publishes the state every batch of [`CONSUMED_WITH_STATE`] waits for.
    async fn publish_setting(&self, settings: &mut MaterializedRelayStateOriginator) {
        let row = self.setting_row();
        self.runtime
            .apply_materialized_stream_records(settings, &None, [row])
            .await
            .assured("the fixture owns the state it writes");
    }

    /// Hands the task to the domain's installed execution, which a teardown or a save ends with
    /// everything else the execution runs.
    fn into_installed(self) -> Runtime {
        let Self {
            runtime,
            domain,
            task,
            shutdown,
            ..
        } = self;
        {
            let mut execution = runtime
                .inner
                .executions
                .get_mut(&domain)
                .assured("the fixture installed the domain's execution");
            execution.shutdown = shutdown;
            execution
                .emitter_tasks
                .insert(NodeUnitRef::new(published(), Unit::SINGLE), task);
        }
        runtime
    }
}

/// While its domain runs, a retry that holds records has the emitter refuse its input, which holds
/// its relay back. A stop's drain waits for everything the relay holds, so from the moment the
/// domain begins to stop the emitter takes that input too, and it rests with what the retry holds.
/// A stop that is called off leaves the domain running, and the emitter refuses its input again.
#[test]
fn a_retrying_emitter_takes_its_input_only_while_its_domain_stops() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(UNAVAILABLE).start().await;
        let mut records = emitter.relay_records(1);
        emitter
            .wait_until_it_reports(
                "the first attempt begins a retry",
                &[(StopWaitKind::EmitterRetry, 1)],
            )
            .await;
        records.extend(emitter.relay_records(WAITING));
        let_every_task_go_on().await;
        assert_eq!(
            emitter.holds(),
            BTreeMap::from([
                (StopWaitKind::RelayBatches, WAITING.arch_into()),
                (StopWaitKind::EmitterRetry, 1),
            ]),
            "a running domain's relay is held back by the retry"
        );

        emitter.commit(DomainStatus::Stopping);

        emitter
            .wait_until_it_reports(
                "the stopping domain's emitter takes what its relay holds",
                &[(StopWaitKind::EmitterRetry, 1 + WAITING)],
            )
            .await;

        emitter.commit(DomainStatus::Running);
        let_every_task_go_on().await;
        records.extend(emitter.relay_records(1));
        let_every_task_go_on().await;

        assert_eq!(
            emitter.holds(),
            BTreeMap::from([
                (StopWaitKind::RelayBatches, 1),
                (StopWaitKind::EmitterRetry, (1 + WAITING).arch_into()),
            ]),
            "a stop that was called off leaves the retry holding the relay back again"
        );
        for (record, delivered) in records.into_iter().enumerate() {
            let DeliveredRow {
                completion,
                other_consumer,
            } = delivered;
            other_consumer.ack_success();
            let mut heard = std::pin::pin!(completion.wait());
            assert!(
                futures_util::poll!(heard.as_mut()).is_pending(),
                "record {record}: nothing answers a record that waits for its destination"
            );
        }
    });
}

/// Saves everything the node of `runtime` holds while the domains in `elsewhere` go on, on a node
/// whose installations nothing holds back.
async fn save(runtime: &Runtime, elsewhere: DomainsElsewhere) -> LocalSaveReport {
    let ended = runtime
        .begin_local_save(elsewhere)
        .run(|| std::future::ready(Some(())))
        .await;
    ended.report
}

/// The save of a node ends by itself while a destination is down and its relay holds batches
/// behind the one being retried. The emitter takes them all, and the save lists every record as
/// cut there. None of them is acknowledged, so a source that waits for it sends it again.
#[test]
fn a_save_cuts_every_record_that_waits_behind_a_retry() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(UNAVAILABLE).start().await;
        let mut records = emitter.relay_records(1);
        emitter
            .wait_until_it_reports(
                "the first attempt begins a retry",
                &[(StopWaitKind::EmitterRetry, 1)],
            )
            .await;
        records.extend(emitter.relay_records(WAITING));
        let domain = emitter.domain.clone();
        let runtime = emitter.into_installed();

        let report = timeout(OBSERVATION, save(&runtime, DomainsElsewhere::NONE))
            .await
            .assured("a save waits for no destination that is down");

        assert_eq!(
            report.cuts,
            BTreeMap::from([(domain, undelivered(1 + WAITING))])
        );
        assert_sent_again(records).await;
    });
}

/// A node that saves while its domain goes on elsewhere leaves to the other nodes what they hold
/// for its emitter: a record it took in now would only be cut with the node, while the next owner
/// of the emitter still delivers one that waits. So the retrying emitter refuses its input as it
/// does while its domain runs, and the save waits for what its relay holds. Once no other node runs
/// the domain, none is left to take those records over, and the save ends with them.
#[test]
fn a_save_leaves_the_input_of_a_retry_to_the_nodes_that_go_on_with_its_domain() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(UNAVAILABLE).start().await;
        let mut records = emitter.relay_records(1);
        emitter
            .wait_until_it_reports(
                "the first attempt begins a retry",
                &[(StopWaitKind::EmitterRetry, 1)],
            )
            .await;
        records.extend(emitter.relay_records(WAITING));
        let domain = emitter.domain.clone();
        let runtime = emitter.into_installed();
        let elsewhere = DomainsElsewhere::Only(BTreeSet::from([domain.clone()]));
        let mut save = std::pin::pin!(save(&runtime, elsewhere));

        for _ in 0..16 {
            assert!(
                futures_util::poll!(save.as_mut()).is_pending(),
                "the save waits for what the relay holds"
            );
            let_every_task_go_on().await;
        }
        assert_eq!(
            held_by(&runtime, &domain),
            BTreeMap::from([
                (StopWaitKind::RelayBatches, WAITING.arch_into()),
                (StopWaitKind::EmitterRetry, 1),
            ]),
            "the emitter takes nothing over from the nodes that go on with its domain"
        );

        runtime.mark_node_saving(DomainsElsewhere::NONE);
        let report = timeout(OBSERVATION, save)
            .await
            .assured("a save waits for no destination that is down once its domain ends with it");

        assert_eq!(
            report.cuts,
            BTreeMap::from([(domain, undelivered(1 + WAITING))])
        );
    });
}

/// Decodes the `amount` values of one client emitter delivery in row order.
fn delivered_amounts(delivery: &ClientEmitterDelivery) -> Vec<i64> {
    let reader = arrow_ipc::reader::StreamReader::try_new(
        std::io::Cursor::new(delivery.payload.body.as_ref()),
        None,
    )
    .assured("client consumer deliveries carry valid Arrow IPC streams");
    let mut amounts = Vec::new();
    for batch in reader {
        let batch = batch.assured("each IPC batch decodes");
        let column = batch
            .column_by_name("amount")
            .assured("order rows carry an amount column")
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .assured("amount is an I64 column");
        for index in 0..column.len() {
            amounts.push(column.value(index));
        }
    }
    amounts
}

/// While a retry holds one record during a stop, a later batch whose required state was removed
/// parks on `REQUIRED WAIT` without holding up the retry: the stop drains the relay into the
/// emitter, and a destination that comes back still receives the retried record.
#[test]
fn a_retry_goes_on_while_the_next_batch_would_wait_for_required_state() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED_WITH_STATE).start().await;
        let mut settings = emitter.settings();
        emitter.publish_setting(&mut settings).await;
        emitter.commit(DomainStatus::Stopping);
        let retried = emitter.relay_records(1);
        emitter
            .wait_until_it_reports(
                "no consumer takes the record, so a retry holds it",
                &[(StopWaitKind::EmitterRetry, 1)],
            )
            .await;
        emitter
            .runtime
            .delete_materialized_stream_key(&mut settings, &None)
            .assured("the fixture owns the state it removes");
        let waiting = emitter.relay_records(1);
        emitter
            .wait_until_it_reports(
                "the later batch parks on required state without holding up the retry",
                &[
                    (StopWaitKind::EmitterRetry, 1),
                    (StopWaitKind::RequiredWait, 1),
                ],
            )
            .await;

        let mut consumer = emitter.attach_consumer().await;
        let offered = emitter.wait_until_offered(&mut consumer).await;
        consumer
            .answer(offered.reference, ClientEmitterAnswer::Ack)
            .await
            .assured("the emitter waits for the answer");

        assert_done(retried).await;
        emitter
            .wait_until_it_reports(
                "the second batch stays parked on required state",
                &[(StopWaitKind::RequiredWait, 1)],
            )
            .await;
        drop(waiting);
    });
}

/// While its domain runs, an emitter waiting on `REQUIRED WAIT` holds its relay back so later
/// records stay in arrival order behind the waiting batch. Once a stop begins on every node, it
/// takes queued input into its ordered `REQUIRED WAIT` queue so the stop can rest. Calling the
/// stop off restores backpressure, and when state arrives every record is delivered in original
/// arrival order.
#[test]
fn a_required_wait_emitter_takes_queued_input_only_while_its_domain_stops() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED_WITH_STATE).start().await;
        let mut settings = emitter.settings();
        let mut records = emitter.relay_orders(&[Order::with_amount(1)]);
        emitter
            .wait_until_it_reports(
                "the first batch waits for required state",
                &[(StopWaitKind::RequiredWait, 1)],
            )
            .await;
        records.extend(emitter.relay_orders(&[
            Order::with_amount(2),
            Order::with_amount(3),
            Order::with_amount(4),
        ]));
        let_every_task_go_on().await;
        assert_eq!(
            emitter.holds(),
            BTreeMap::from([
                (StopWaitKind::RelayBatches, WAITING.arch_into()),
                (StopWaitKind::RequiredWait, 1),
            ]),
            "a running domain's relay is held back behind a REQUIRED WAIT"
        );

        emitter.commit(DomainStatus::Stopping);
        emitter
            .wait_until_it_reports(
                "the stopping domain's emitter takes what its relay holds into REQUIRED WAIT",
                &[(StopWaitKind::RequiredWait, 1 + WAITING)],
            )
            .await;

        emitter.commit(DomainStatus::Running);
        let_every_task_go_on().await;
        records.extend(emitter.relay_orders(&[Order::with_amount(5)]));
        let_every_task_go_on().await;
        assert_eq!(
            emitter.holds(),
            BTreeMap::from([
                (StopWaitKind::RelayBatches, 1),
                (StopWaitKind::RequiredWait, (1 + WAITING).arch_into()),
            ]),
            "a cancelled stop leaves REQUIRED WAIT holding the relay back again"
        );

        let mut consumer = emitter.attach_consumer().await;
        emitter.publish_setting(&mut settings).await;
        let mut received = Vec::new();
        while received.len() < 5 {
            let offered = emitter.wait_until_offered(&mut consumer).await;
            received.extend(delivered_amounts(&offered));
            consumer
                .answer(offered.reference, ClientEmitterAnswer::Ack)
                .await
                .assured("the emitter waits for the answer");
        }
        assert_eq!(
            received,
            vec![1, 2, 3, 4, 5],
            "cancelling a stop loses, repeats and reorders nothing"
        );
        assert_done(records).await;
    });
}

/// The save of a node ends by itself while an emitter waits for required state and its relay holds
/// batches behind the waiting one. The emitter takes them all, and the save lists every batch as
/// cut under `RequiredWaitMessages`. None is acknowledged, so its source sends it again.
#[test]
fn a_save_cuts_every_record_behind_an_emitter_required_wait() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED_WITH_STATE).start().await;
        let mut records = emitter.relay_records(1);
        emitter
            .wait_until_it_reports(
                "the first batch waits for required state",
                &[(StopWaitKind::RequiredWait, 1)],
            )
            .await;
        records.extend(emitter.relay_records(WAITING));
        let domain = emitter.domain.clone();
        let runtime = emitter.into_installed();

        let report = timeout(OBSERVATION, save(&runtime, DomainsElsewhere::NONE))
            .await
            .assured("a save waits for no missing required state");

        assert_eq!(
            report.cuts,
            BTreeMap::from([(
                domain,
                cuts_of_the_emitter(&[(StopCutKind::RequiredWaitMessages, 1 + WAITING)])
            )])
        );
        assert_sent_again(records).await;
    });
}

/// While a domain goes on elsewhere, a saving node's emitter waiting on `REQUIRED WAIT` leaves
/// queued input in its relay for the next owner. Once no other node goes on running the domain, it
/// takes that input and the save ends with every waiting batch listed as cut.
#[test]
fn a_save_leaves_the_input_of_a_required_wait_to_the_nodes_that_go_on_with_its_domain() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED_WITH_STATE).start().await;
        let mut records = emitter.relay_records(1);
        emitter
            .wait_until_it_reports(
                "the first batch waits for required state",
                &[(StopWaitKind::RequiredWait, 1)],
            )
            .await;
        records.extend(emitter.relay_records(WAITING));
        let domain = emitter.domain.clone();
        let runtime = emitter.into_installed();
        let elsewhere = DomainsElsewhere::Only(BTreeSet::from([domain.clone()]));
        let mut saving = std::pin::pin!(save(&runtime, elsewhere));

        for _ in 0..16 {
            assert!(
                futures_util::poll!(saving.as_mut()).is_pending(),
                "the save waits for what the relay holds while the domain goes on elsewhere"
            );
            let_every_task_go_on().await;
        }
        assert_eq!(
            held_by(&runtime, &domain),
            BTreeMap::from([
                (StopWaitKind::RelayBatches, WAITING.arch_into()),
                (StopWaitKind::RequiredWait, 1),
            ]),
            "the emitter takes nothing over from the nodes that go on with its domain"
        );

        runtime.mark_node_saving(DomainsElsewhere::NONE);
        let report = timeout(OBSERVATION, saving)
            .await
            .assured("a save ends once no other node goes on running the domain");

        assert_eq!(
            report.cuts,
            BTreeMap::from([(
                domain,
                cuts_of_the_emitter(&[(StopCutKind::RequiredWaitMessages, 1 + WAITING)])
            )])
        );
        assert_sent_again(records).await;
    });
}

/// An emitter with `REQUIRED WAIT` whose state is present and whose destination is down now drains
/// queued batches behind its retry once the domain stops, with no `REQUIRED WAIT` exception.
#[test]
fn a_retrying_emitter_with_required_wait_takes_ready_input_while_stopping() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED_WITH_STATE).start().await;
        let mut settings = emitter.settings();
        emitter.publish_setting(&mut settings).await;
        let mut records = emitter.relay_records(1);
        emitter
            .wait_until("the open emitter offers the record", |emitter| {
                emitter
                    .holds()
                    .contains_key(&StopWaitKind::PublishOnTheWire)
            })
            .await;
        records.extend(emitter.relay_records(WAITING));
        emitter.commit(DomainStatus::Stopping);

        emitter
            .wait_until_it_reports(
                "the stopping domain's retrying REQUIRED WAIT emitter takes queued ready batches",
                &[(StopWaitKind::EmitterRetry, 1 + WAITING)],
            )
            .await;

        let domain = emitter.domain.clone();
        let completed = stopped(&domain, StopEnding::Completed);
        begin_teardown(&emitter.runtime, &completed, &domain).await;
        let runtime = emitter.into_installed();
        let finish_by = runtime.emitter_finish_deadline();
        let report = timeout(OBSERVATION, end_teardown(&runtime, &domain, finish_by))
            .await
            .assured("the teardown ends with every retried record listed as cut");

        assert_eq!(report, StopReportAnswer::Reported(undelivered(1 + WAITING)));
        assert_sent_again(records).await;
    });
}

/// When required state arrives while a stop drains, every waiting record is released in arrival
/// order, delivered to its consumer, acknowledged, and never listed as cut.
#[test]
fn a_required_wait_emitter_releases_waiting_records_when_state_arrives_during_stop() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED_WITH_STATE).start().await;
        let mut settings = emitter.settings();
        let mut records = emitter.relay_orders(&[Order::with_amount(10)]);
        emitter
            .wait_until_it_reports(
                "the first batch waits for required state",
                &[(StopWaitKind::RequiredWait, 1)],
            )
            .await;
        records.extend(emitter.relay_orders(&[
            Order::with_amount(20),
            Order::with_amount(30),
            Order::with_amount(40),
        ]));
        emitter.commit(DomainStatus::Stopping);
        emitter
            .wait_until_it_reports(
                "all waiting batches rest in REQUIRED WAIT",
                &[(StopWaitKind::RequiredWait, 1 + WAITING)],
            )
            .await;

        let mut consumer = emitter.attach_consumer().await;
        emitter.publish_setting(&mut settings).await;
        let mut received = Vec::new();
        while received.len() < 1 + WAITING {
            let offered = emitter.wait_until_offered(&mut consumer).await;
            received.extend(delivered_amounts(&offered));
            consumer
                .answer(offered.reference, ClientEmitterAnswer::Ack)
                .await
                .assured("the emitter waits for the answer");
        }
        assert_eq!(received, vec![10, 20, 30, 40]);

        let domain = emitter.domain.clone();
        let completed = stopped(&domain, StopEnding::Completed);
        begin_teardown(&emitter.runtime, &completed, &domain).await;
        let runtime = emitter.into_installed();
        let finish_by = runtime.emitter_finish_deadline();
        let report = timeout(OBSERVATION, end_teardown(&runtime, &domain, finish_by))
            .await
            .assured("nothing remains to cut once every waiting record was delivered");

        assert_eq!(report, StopReportAnswer::Reported(StopCuts::default()));
        assert_done(records).await;
    });
}

/// Begins the teardown of the stopped domain after an attempt is already on the wire: records what
/// the stop cuts and installs the stopped domain without waiting for the in-flight attempt first.
fn begin_teardown_with_attempt_on_the_wire(
    runtime: &Runtime,
    stopped: &DomainState,
    domain: &DomainName,
) {
    let teardown = StopTeardown::of(stopped).assured("the fixed state carries a stop's ending");
    runtime.begin_stop_ledger(domain, teardown);
    runtime.record_stop_cuts(domain, teardown);
    runtime.sync_domains(&BTreeMap::from([(domain.clone(), stopped.clone())]));
}

/// An attempt that is already on the wire when teardown begins runs to its outcome, so a record it
/// delivers is acknowledged and the stop reports nothing cut.
#[test]
fn a_teardown_lets_the_attempt_on_the_wire_end_and_reports_no_record_it_delivered() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED).start().await;
        emitter.commit(DomainStatus::Stopping);
        let records = emitter.relay_records(1);
        emitter
            .wait_until_it_reports(
                "no consumer takes the record, so a retry holds it",
                &[(StopWaitKind::EmitterRetry, 1)],
            )
            .await;
        // The destination comes back while the stop is still releasing and puts the retry attempt
        // on the wire before the teardown begins.
        let mut consumer = emitter.attach_consumer().await;
        let offered = emitter.wait_until_offered(&mut consumer).await;
        let domain = emitter.domain.clone();
        let completed = stopped(&domain, StopEnding::Completed);
        begin_teardown_with_attempt_on_the_wire(&emitter.runtime, &completed, &domain);
        let runtime = emitter.into_installed();

        let finish_by = runtime.emitter_finish_deadline();
        let mut ending = std::pin::pin!(end_teardown(&runtime, &domain, finish_by));
        for _ in 0..16 {
            assert!(
                futures_util::poll!(ending.as_mut()).is_pending(),
                "the teardown waits for the outcome of the attempt"
            );
            let_every_task_go_on().await;
        }
        consumer
            .answer(offered.reference, ClientEmitterAnswer::Ack)
            .await
            .assured("the emitter waits for the answer");

        assert_eq!(
            timeout(OBSERVATION, ending)
                .await
                .assured("the teardown ends with the attempt"),
            StopReportAnswer::Reported(StopCuts::default())
        );
        assert_done(records).await;
    });
}

/// The destination that took an attempt already on the wire refuses the record. An error arm would
/// send it on into a graph whose cuts are listed already, so the emitter keeps it: the stop lists
/// it, and its source sends it again.
#[test]
fn a_teardown_reports_the_record_its_last_attempt_was_refused() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED).start().await;
        emitter.commit(DomainStatus::Stopping);
        let records = emitter.relay_records(1);
        emitter
            .wait_until_it_reports(
                "no consumer takes the record, so a retry holds it",
                &[(StopWaitKind::EmitterRetry, 1)],
            )
            .await;
        let mut consumer = emitter.attach_consumer().await;
        let offered = emitter.wait_until_offered(&mut consumer).await;
        let domain = emitter.domain.clone();
        let completed = stopped(&domain, StopEnding::Completed);
        begin_teardown_with_attempt_on_the_wire(&emitter.runtime, &completed, &domain);
        let runtime = emitter.into_installed();

        let finish_by = runtime.emitter_finish_deadline();
        let mut ending = std::pin::pin!(end_teardown(&runtime, &domain, finish_by));
        assert!(futures_util::poll!(ending.as_mut()).is_pending());
        consumer
            .answer(
                offered.reference,
                ClientEmitterAnswer::Reject("not an order".to_owned()),
            )
            .await
            .assured("the emitter waits for the answer");

        assert_eq!(
            timeout(OBSERVATION, ending)
                .await
                .assured("the teardown ends with the attempt"),
            StopReportAnswer::Reported(undelivered(1))
        );
        assert_sent_again(records).await;
    });
}

/// The destination that took an attempt already on the wire leaves without answering. The emitter
/// begins no further attempt, and answers that it still holds the record, which its source sends
/// again.
#[test]
fn a_teardown_reports_the_record_its_last_attempt_did_not_deliver() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED).start().await;
        emitter.commit(DomainStatus::Stopping);
        let mut records = emitter.relay_records(1);
        emitter
            .wait_until_it_reports(
                "no consumer takes the record, so a retry holds it",
                &[(StopWaitKind::EmitterRetry, 1)],
            )
            .await;
        records.extend(emitter.relay_records(WAITING));
        emitter
            .wait_until_it_reports(
                "the emitter takes what its relay holds",
                &[(StopWaitKind::EmitterRetry, 1 + WAITING)],
            )
            .await;
        let mut consumer = emitter.attach_consumer().await;
        emitter.wait_until_offered(&mut consumer).await;
        let domain = emitter.domain.clone();
        let completed = stopped(&domain, StopEnding::Completed);
        begin_teardown_with_attempt_on_the_wire(&emitter.runtime, &completed, &domain);
        let runtime = emitter.into_installed();

        let finish_by = runtime.emitter_finish_deadline();
        let mut ending = std::pin::pin!(end_teardown(&runtime, &domain, finish_by));
        assert!(futures_util::poll!(ending.as_mut()).is_pending());
        drop(consumer);

        assert_eq!(
            timeout(OBSERVATION, ending)
                .await
                .assured("the stopped domain keeps no record waiting for a consumer"),
            StopReportAnswer::Reported(undelivered(1 + WAITING))
        );
        assert_sent_again(records).await;
    });
}

/// Once a stop enters confirmation, a retrying emitter starts no new attempt even when its
/// destination comes back before teardown finishes; the teardown lists the record as cut and the
/// source is told to send it again after START.
#[test]
fn a_confirming_stop_rests_a_retrying_emitter_so_a_recovering_destination_starts_no_attempt() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED).start().await;
        emitter.commit(DomainStatus::Stopping);
        let records = emitter.relay_records(1);
        emitter
            .wait_until_it_reports(
                "no consumer takes the record, so a retry holds it",
                &[(StopWaitKind::EmitterRetry, 1)],
            )
            .await;
        let domain = emitter.domain.clone();
        let confirming = emitter.runtime.confirm_stopping_domain(&domain, 1);
        assert!(!confirming.moving());
        let settled = emitter
            .runtime
            .settle_stopping_domain(&domain, |_| {})
            .await;
        assert!(!settled.moving());

        // The destination recovers while the stop ends, but the rested emitter starts no retry.
        let mut consumer = emitter.attach_consumer().await;
        assert!(
            timeout(
                std::time::Duration::from_millis(50),
                consumer.attempts.next(),
            )
            .await
            .is_err(),
            "a rested retrying emitter must not begin a new attempt once confirmation started"
        );

        let completed = stopped(&domain, StopEnding::Completed);
        begin_teardown(&emitter.runtime, &completed, &domain).await;
        let runtime = emitter.into_installed();
        let finish_by = runtime.emitter_finish_deadline();
        assert_eq!(
            timeout(OBSERVATION, end_teardown(&runtime, &domain, finish_by))
                .await
                .assured("the teardown finishes without starting a retry"),
            StopReportAnswer::Reported(undelivered(1))
        );
        assert_sent_again(records).await;
    });
}

/// A retrying emitter that rested for confirmation resumes retrying as soon as the stop is called
/// off.
#[test]
fn a_retrying_emitter_resumes_when_a_stop_is_called_off() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED).start().await;
        emitter.commit(DomainStatus::Stopping);
        let records = emitter.relay_records(1);
        emitter
            .wait_until_it_reports(
                "no consumer takes the record, so a retry holds it",
                &[(StopWaitKind::EmitterRetry, 1)],
            )
            .await;
        let domain = emitter.domain.clone();
        let confirming = emitter.runtime.confirm_stopping_domain(&domain, 1);
        assert!(!confirming.moving());
        let settled = emitter
            .runtime
            .settle_stopping_domain(&domain, |_| {})
            .await;
        assert!(!settled.moving());

        let mut consumer = emitter.attach_consumer().await;
        assert!(
            timeout(
                std::time::Duration::from_millis(50),
                consumer.attempts.next(),
            )
            .await
            .is_err(),
            "the rested emitter starts no retry while confirmation holds"
        );

        // Calling off the stop wakes the emitter immediately so it delivers to the consumer.
        emitter.commit(DomainStatus::Running);
        let offered = emitter.wait_until_offered(&mut consumer).await;
        consumer
            .answer(offered.reference, ClientEmitterAnswer::Ack)
            .await
            .assured("the emitter waits for the answer");
        assert_done(records).await;
    });
}

/// A destination that never answers holds the teardown no longer than its deadline. The report then
/// names the attempt beside the record, because the destination may have taken it.
#[test]
fn a_teardown_names_the_attempt_its_deadline_ended() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED).start().await;
        let records = emitter.relay_records(1);
        emitter
            .wait_until("the open emitter offers the record", |emitter| {
                emitter
                    .holds()
                    .contains_key(&StopWaitKind::PublishOnTheWire)
            })
            .await;
        let mut consumer = emitter.attach_consumer().await;
        emitter.wait_until_offered(&mut consumer).await;
        emitter.commit(DomainStatus::Stopping);
        let domain = emitter.domain.clone();
        // The node's own wait for its publishes on the wire has no deadline but the destination's,
        // so the check begins the teardown after it.
        let completed = stopped(&domain, StopEnding::Completed);
        let teardown =
            StopTeardown::of(&completed).assured("the fixed state carries a stop's ending");
        emitter.runtime.begin_stop_ledger(&domain, teardown);
        emitter.runtime.record_stop_cuts(&domain, teardown);
        emitter
            .runtime
            .sync_domains(&BTreeMap::from([(domain.clone(), completed)]));
        let runtime = emitter.into_installed();

        let finish_by = nervix_primitives::time::Instant::now()
            .checked_add(std::time::Duration::from_millis(50))
            .assured("the monotonic clock reaches the next fifty milliseconds");
        let report = timeout(OBSERVATION, end_teardown(&runtime, &domain, finish_by))
            .await
            .assured("the deadline ends the attempt");

        assert_eq!(
            report,
            StopReportAnswer::Reported(cuts_of_the_emitter(&[
                (StopCutKind::EmitterUndelivered, 1),
                (StopCutKind::PublishOnTheWire, 1),
            ]))
        );
        assert_sent_again(records).await;
    });
}

/// An enforced stop waits for nothing. It reports what its node's view listed as the teardown began,
/// and ends the attempt on the wire at once.
#[test]
fn an_enforced_stop_ends_the_attempt_on_the_wire_at_once() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED).start().await;
        let records = emitter.relay_records(1);
        emitter
            .wait_until("the open emitter offers the record", |emitter| {
                emitter
                    .holds()
                    .contains_key(&StopWaitKind::PublishOnTheWire)
            })
            .await;
        let mut consumer = emitter.attach_consumer().await;
        emitter.wait_until_offered(&mut consumer).await;
        emitter.commit(DomainStatus::Stopping);
        let domain = emitter.domain.clone();
        let enforced = stopped(
            &domain,
            StopEnding::Enforced {
                by: operator_stop(),
            },
        );
        begin_teardown(&emitter.runtime, &enforced, &domain).await;
        let runtime = emitter.into_installed();

        let finish_by = runtime.emitter_finish_deadline();
        let report = timeout(OBSERVATION, end_teardown(&runtime, &domain, finish_by))
            .await
            .assured("an enforced stop waits for no destination");

        assert_eq!(
            report,
            StopReportAnswer::Reported(cuts_of_the_emitter(&[
                (StopCutKind::NodeWorkInMotion, 1),
                (StopCutKind::EmitterRecordsInMotion, 1),
                (StopCutKind::PublishOnTheWire, 1),
            ]))
        );
        assert_sent_again(records).await;
        drop(consumer);
    });
}

/// A batch the emitter retains because it waits for required state is reported under
/// `RequiredWaitMessages` when the teardown cuts it.
#[test]
fn a_teardown_reports_the_batch_its_emitter_retains_for_required_state() {
    on_a_node_worker_stack(async {
        let emitter = EmitterSetup::new(CONSUMED_WITH_STATE).start().await;
        let records = emitter.relay_records(1);
        emitter
            .wait_until_it_reports(
                "the batch waits for the state",
                &[(StopWaitKind::RequiredWait, 1)],
            )
            .await;
        emitter.commit(DomainStatus::Stopping);
        let domain = emitter.domain.clone();
        let completed = stopped(&domain, StopEnding::Completed);
        begin_teardown(&emitter.runtime, &completed, &domain).await;
        let runtime = emitter.into_installed();

        let finish_by = runtime.emitter_finish_deadline();
        let report = timeout(OBSERVATION, end_teardown(&runtime, &domain, finish_by))
            .await
            .assured("the teardown waits for no state");

        assert_eq!(
            report,
            StopReportAnswer::Reported(cuts_of_the_emitter(&[(
                StopCutKind::RequiredWaitMessages,
                1
            )]))
        );
        drop(records);
    });
}

/// The records an emitter gave up leave its buffer for its error arms. While an arm waits, they are
/// a batch in hand, and the teardown reports them there and not among the undelivered records too.
#[test]
fn a_teardown_reports_the_records_an_error_arm_still_has_in_hand() {
    on_a_node_worker_stack(async {
        let mut setup = EmitterSetup::new(
            "CREATE HTTP REQUEST EMITTER published FROM orders TO api METHOD 'POST' PATH \
             '/orders' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY MODE ACK RETRY POLICY BACKOFF 10m \
             MAX 10m GIVE UP AFTER 0s WITHOUT BODY FLUSH IMMEDIATE ON UNAVAILABLE ERROR WHERE \
             input.amount > 0 LOG;",
        );
        setup.arms_vm = offloaded_vm_settings();
        let executor = setup.executor.clone();
        let emitter = setup.start().await;
        let filled =
            FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
        let records = emitter.deliver(&[PLAIN, PLAIN, PLAIN]).await;
        emitter.wait_until_a_program_waits().await;
        emitter.commit(DomainStatus::Stopping);
        let domain = emitter.domain.clone();
        let completed = stopped(&domain, StopEnding::Completed);
        begin_teardown(&emitter.runtime, &completed, &domain).await;
        let runtime = emitter.into_installed();

        let finish_by = runtime.emitter_finish_deadline();
        let report = timeout(OBSERVATION, end_teardown(&runtime, &domain, finish_by))
            .await
            .assured("the teardown waits for no error arm");

        assert_eq!(
            report,
            StopReportAnswer::Reported(cuts_of_the_emitter(&[(StopCutKind::NodeBatches, 1)]))
        );
        drop(records);
        filled.release().await;
    });
}

#[cfg(feature = "shuttle")]
mod shuttle_checks {
    use nervix_model_harness::shuttle::check_random_and_pct;
    use shuttle::rand::{Rng as _, thread_rng};

    use super::*;
    use crate::runtime::test_fixtures::let_the_raced_work_go_on;

    /// Records that race the stop, each in a batch of its own. The relay hands one batch at a time
    /// to the emitter, so the last of them waits in the relay, and the one before it in the
    /// emitter's queue, while the emitter offers the first.
    const RECORDS: usize = 3;

    /// A client emitter nobody reads, so what it offers returns to it once its domain stops, and a
    /// retry begins. A modeled timer as far away as its backoff and its deadlines never fires, so
    /// the retry never ends by itself.
    const NEVER_RETRIED: &str = "CREATE CLIENT CONSUMER EMITTER published FROM orders TO SCHEMA \
                                 order MODE ACK SEQUENTIAL ACK TIMEOUT 1000d RETRY POLICY BACKOFF \
                                 1000d MAX 1000d INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB \
                                 FLUSH EACH 1000d MAX BATCH SIZE 1B;";

    /// The same emitter, whose retry is due whenever its task looks at it. So the retry ends in the
    /// first attempt after a consumer attached.
    const ALWAYS_RETRIED: &str = "CREATE CLIENT CONSUMER EMITTER published FROM orders TO SCHEMA \
                                  order MODE ACK SEQUENTIAL ACK TIMEOUT 1000d RETRY POLICY \
                                  BACKOFF 1ns MAX 1ns INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE \
                                  1MiB FLUSH EACH 1000d MAX BATCH SIZE 1B;";

    /// The same emitter, which holds each batch until the relay `settings` has state, with modeled
    /// timers far enough out that no retry or cadence timer fires on its own.
    const WITH_REQUIRED_STATE: &str = "CREATE CLIENT CONSUMER EMITTER published FROM orders USING \
                                       MATERIALIZED STATE settings REQUIRED WAIT TO SCHEMA order \
                                       MODE ACK SEQUENTIAL ACK TIMEOUT 1000d RETRY POLICY BACKOFF \
                                       1000d MAX 1000d INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE \
                                       1MiB FLUSH EACH 1000d MAX BATCH SIZE 1B;";

    /// The most turns a consumer lets pass before it attaches, so that it meets every part of a
    /// stop: the drain, the end of the drain and the teardown. The emitter retries meanwhile, and a
    /// consumer that let more pass would leave a schedule too few of its steps to end the stop.
    const MOST_TURNS_BEFORE_IT_ATTACHES: usize = 256;

    /// The most turns before required state arrives in the `REQUIRED WAIT` drain race, small
    /// enough that schedules land before, during, at the confirming read, and after the drain.
    const MOST_TURNS_BEFORE_STATE_ARRIVES: usize = 96;

    const CHECK_TASK_JOINS: &str =
        "a check task that panics fails the execution before its join returns";

    impl RunningEmitter {
        /// `RECORDS` batches of one record each. No source waits for an answer, so no beat keeps
        /// one alive, which a modeled timer would turn into a loop without an end.
        fn unanswered_batches(&self) -> Vec<RelayRecordBatch> {
            let mut batches = Vec::with_capacity(RECORDS);
            for _ in 0..RECORDS {
                let (batch, _) = self.batch_of(&[PLAIN]);
                batches.push(batch.detached());
            }
            batches
        }

        /// Waits until the emitter's client endpoint takes consumers, which it does from the
        /// moment its connector opened.
        async fn wait_until_it_takes_consumers(&self) {
            let mut starts = self.runtime.inner.client_endpoint_starts.subscribe();
            while !self
                .runtime
                .executes_client_emitter(&self.domain, &named("published"))
            {
                nervix_primitives::task::consume_budget().await;
                starts
                    .changed()
                    .await
                    .assured("the runtime holds the sender of its own endpoint starts");
            }
        }

        /// A consumer that attaches at any point from now on, acknowledges every delivery it is
        /// offered, and counts the records once the emitter's endpoint ended.
        fn attach_a_consumer_later(&self) -> nervix_primitives::task::JoinHandle<usize> {
            let runtime = self.runtime.clone();
            let domain = self.domain.clone();
            let fields = self.schema.declared_fields();
            nervix_primitives::task::spawn(async move {
                let turns = thread_rng().gen_range(0..MOST_TURNS_BEFORE_IT_ATTACHES);
                for _ in 0..turns {
                    nervix_primitives::task::consume_budget().await;
                    nervix_primitives::task::yield_now().await;
                }
                let attached = runtime
                    .open_client_consumer(
                        &domain,
                        &named("published"),
                        &fields,
                        16,
                        std::num::NonZeroU64::new(1 << 20).assured("a literal credit"),
                        false,
                    )
                    .await;
                let Ok((_, mut consumer)) = attached else {
                    // The teardown ended the endpoint first.
                    return 0;
                };
                let mut delivered = 0;
                while let Some(delivery) = consumer.attempts.next().await {
                    nervix_primitives::task::consume_budget().await;
                    consumer
                        .answer(delivery.reference, ClientEmitterAnswer::Ack)
                        .await
                        .assured("the endpoint waits for the answer to what it offered");
                    delivered += delivery.payload.members;
                }
                delivered
            })
        }
    }

    /// Drains the stop of the emitter's domain on its only node, as the stop's owner drains it
    /// across a cluster: in rounds of its three questions, until one rests.
    ///
    /// A node that holds records for a retry handles a flush in every round, and counts itself at
    /// work meanwhile, so a confirming question that arrives at that instant has the owner ask
    /// again. Between the two questions the owner of a real stop hears from every node, and the
    /// node goes on. The turns between them from the second round on stand for that. Without them,
    /// or with a fixed number of them, a schedule of strict priorities can have every round confirm
    /// at that same instant for ever.
    async fn drain_until_rest(runtime: &Runtime, domain: &DomainName) {
        let mut asked_before = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            let (announced, mut views) = watch::channel(None);
            {
                let releasing = runtime.release_stopping_domain(domain, |view| {
                    announced.send_replace(Some(!view.moving()));
                });
                let quiet = async {
                    views
                        .wait_for(|quiet| *quiet == Some(true))
                        .await
                        .assured("the question keeps its announcing sender");
                };
                nervix_primitives::select! {
                    never = releasing => match never {},
                    () = quiet => {}
                }
            }
            if asked_before {
                let_the_raced_work_go_on().await;
            }
            asked_before = true;
            let confirming = runtime.confirm_stopping_domain(domain, 1);
            if !confirming.moving() {
                let settled = runtime.settle_stopping_domain(domain, |_| {}).await;
                if settled.rests_since(&confirming) {
                    return;
                }
            }
        }
    }

    /// A stop begins while the emitter offers a record nobody takes and its relay holds more. The
    /// stop makes the offered record return, so the retry begins somewhere in the stop's drain,
    /// before or after any of its questions registered or read.
    ///
    /// Whatever the order, the drain ends, and it ends with nothing in motion: everything the relay
    /// held has reached the emitter, which holds it for its retry. Without the emitter taking its
    /// input while the domain stops, the drain would wait for the relay for ever, which the model
    /// reports as a deadlock.
    #[test]
    fn shuttle_a_stop_rests_with_everything_behind_a_retry_that_began_in_its_drain() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let emitter = EmitterSetup::new(NEVER_RETRIED).start().await;
                let relaying = emitter.relay(emitter.unanswered_batches());
                emitter.commit(DomainStatus::Stopping);

                drain_until_rest(&emitter.runtime, &emitter.domain).await;

                // The emitter still reads its relay, and counts itself at work while it looks for a
                // batch that is not there. So this tells where each record is, not that instant.
                let mut records = emitter.holds();
                records.remove(&StopWaitKind::NodeWork);
                assert_eq!(
                    records,
                    BTreeMap::from([(StopWaitKind::EmitterRetry, RECORDS.arch_into())]),
                    "the stop ended while a record was still in motion"
                );
                relaying.await.assured(CHECK_TASK_JOINS);
            });
        });
    }

    /// A consumer attaches at any point of a stop, so the retry ends in an attempt that delivers
    /// what the emitter holds: while the stop drains, after its drain rested, or as its teardown
    /// records what it cuts.
    ///
    /// Whatever the order, each record is either delivered or cut, and never both: the teardown lets
    /// the emitter's last attempt run to its outcome, and the emitter says what it holds only then.
    #[test]
    fn shuttle_a_stop_cuts_exactly_the_records_a_returning_destination_did_not_take() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let emitter = EmitterSetup::new(ALWAYS_RETRIED).start().await;
                emitter.wait_until_it_takes_consumers().await;
                let relaying = emitter.relay(emitter.unanswered_batches());
                emitter.commit(DomainStatus::Stopping);
                let consuming = emitter.attach_a_consumer_later();
                let domain = emitter.domain.clone();

                drain_until_rest(&emitter.runtime, &domain).await;
                relaying.await.assured(CHECK_TASK_JOINS);
                let runtime = emitter.into_installed();
                let completed = stopped(&domain, StopEnding::Completed);
                begin_teardown(&runtime, &completed, &domain).await;
                // The node applies the rest of the committed revision before it ends the domain's
                // tasks, and the emitter goes on delivering meanwhile.
                let_the_raced_work_go_on().await;
                let finish_by = runtime.emitter_finish_deadline();
                let report = end_teardown(&runtime, &domain, finish_by).await;

                let delivered = consuming.await.assured(CHECK_TASK_JOINS);
                assert_eq!(
                    report,
                    StopReportAnswer::Reported(undelivered(RECORDS - delivered)),
                    "{delivered} of {RECORDS} records were delivered, and the stop cut the rest"
                );
            });
        });
    }

    /// Drains the stop as [`drain_until_rest`] does and returns the settling view together with
    /// whether `state_published` was already true before the confirming read that rested.
    async fn drain_until_rest_observing_state(
        runtime: &Runtime,
        domain: &DomainName,
        state_published: &AtomicBool,
    ) -> (nervix_interconnect::domain_stop::StopDrainStatus, bool) {
        let mut asked_before = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            let (announced, mut views) = watch::channel(None);
            {
                let releasing = runtime.release_stopping_domain(domain, |view| {
                    announced.send_replace(Some(!view.moving()));
                });
                let quiet = async {
                    views
                        .wait_for(|quiet| *quiet == Some(true))
                        .await
                        .assured("the question keeps its announcing sender");
                };
                nervix_primitives::select! {
                    never = releasing => match never {},
                    () = quiet => {}
                }
            }
            if asked_before {
                let_the_raced_work_go_on().await;
            }
            asked_before = true;
            let published_before_confirm = state_published.load(Ordering::Acquire);
            let confirming = runtime.confirm_stopping_domain(domain, 1);
            if !confirming.moving() {
                let settled = runtime.settle_stopping_domain(domain, |_| {}).await;
                if settled.rests_since(&confirming) {
                    return (settled, published_before_confirm);
                }
            }
        }
    }

    /// The same race against the save of a node that is stopping, which drains, records what it
    /// cuts and ends every task in one go.
    #[test]
    fn shuttle_a_save_cuts_exactly_the_records_a_returning_destination_did_not_take() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let emitter = EmitterSetup::new(ALWAYS_RETRIED).start().await;
                emitter.wait_until_it_takes_consumers().await;
                let relaying = emitter.relay(emitter.unanswered_batches());
                let consuming = emitter.attach_a_consumer_later();
                let domain = emitter.domain.clone();
                let runtime = emitter.into_installed();

                let report = save(&runtime, DomainsElsewhere::NONE).await;

                relaying.await.assured(CHECK_TASK_JOINS);
                let delivered = consuming.await.assured(CHECK_TASK_JOINS);
                let mut cuts = BTreeMap::new();
                if delivered < RECORDS {
                    cuts.insert(domain, undelivered(RECORDS - delivered));
                }
                assert_eq!(
                    report.cuts, cuts,
                    "{delivered} of {RECORDS} records were delivered, and the save cut the rest"
                );
            });
        });
    }

    /// A stop drains an emitter with `REQUIRED WAIT` whose relay holds batches behind the waiting
    /// one, while the required state arrives at any point of the drain or the teardown after it.
    ///
    /// Whatever the order, the stop always ends and never rests with a batch still in motion:
    /// once the state arrived before the confirming read, the drain rests only after every record
    /// has been delivered and acknowledged; otherwise it rests with all records parked or all
    /// delivered. At teardown, every record is either delivered or listed as cut, never both.
    #[test]
    fn shuttle_a_stop_rests_with_nothing_in_motion_when_required_state_arrives_during_its_drain() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let emitter = EmitterSetup::new(WITH_REQUIRED_STATE).start().await;
                let mut settings = emitter.settings();
                let setting_row = emitter.setting_row();
                emitter.wait_until_it_takes_consumers().await;
                let mut consumer = emitter.attach_consumer().await;
                let delivered = Arc::new(AtomicUsize::new(0));
                let consumer_delivered = delivered.clone();
                let consuming = nervix_primitives::task::spawn(async move {
                    while let Some(delivery) = consumer.attempts.next().await {
                        nervix_primitives::task::consume_budget().await;
                        if thread_rng().gen_bool(0.5) {
                            nervix_primitives::task::yield_now().await;
                        }
                        consumer_delivered.fetch_add(delivery.payload.members, Ordering::AcqRel);
                        consumer
                            .answer(delivery.reference, ClientEmitterAnswer::Ack)
                            .await
                            .assured("the endpoint waits for the answer to what it offered");
                    }
                });
                let relaying = emitter.relay(emitter.unanswered_batches());
                emitter.commit(DomainStatus::Stopping);

                let state_published = Arc::new(AtomicBool::new(false));
                let publishing_done = state_published.clone();
                let runtime_for_state = emitter.runtime.clone();
                let publishing = nervix_primitives::task::spawn(async move {
                    let turns = thread_rng().gen_range(0..MOST_TURNS_BEFORE_STATE_ARRIVES);
                    for _ in 0..turns {
                        nervix_primitives::task::consume_budget().await;
                        nervix_primitives::task::yield_now().await;
                    }
                    runtime_for_state
                        .apply_materialized_stream_records(&mut settings, &None, [setting_row])
                        .await
                        .assured("the fixture owns the state it writes");
                    publishing_done.store(true, Ordering::Release);
                });

                let domain = emitter.domain.clone();
                let (settled, published_before_confirm) =
                    drain_until_rest_observing_state(&emitter.runtime, &domain, &state_published)
                        .await;
                assert!(
                    !settled.moving(),
                    "the stop never rests with work still in motion: {settled:?}"
                );
                let parked_at_rest: u64 = settled
                    .entries
                    .iter()
                    .filter(|entry| entry.kind == StopWaitKind::RequiredWait)
                    .map(|entry| entry.items)
                    .sum();
                if published_before_confirm {
                    assert_eq!(
                        parked_at_rest, 0,
                        "once state arrived before the confirming read, the stop rests only after \
                         releasing every parked batch"
                    );
                    assert_eq!(
                        delivered.load(Ordering::Acquire),
                        RECORDS,
                        "every released batch is delivered before the stop rests"
                    );
                } else {
                    let expected_records: u64 = RECORDS.arch_into();
                    assert!(
                        parked_at_rest == 0 || parked_at_rest == expected_records,
                        "the stop rests either with every record parked or with every record \
                         delivered, never half-drained: parked={parked_at_rest}"
                    );
                }

                relaying.await.assured(CHECK_TASK_JOINS);
                let runtime = emitter.into_installed();
                let completed = stopped(&domain, StopEnding::Completed);
                begin_teardown(&runtime, &completed, &domain).await;
                let_the_raced_work_go_on().await;
                let finish_by = runtime.emitter_finish_deadline();
                let report = end_teardown(&runtime, &domain, finish_by).await;

                publishing.await.assured(CHECK_TASK_JOINS);
                consuming.await.assured(CHECK_TASK_JOINS);

                let StopReportAnswer::Reported(cuts) = report else {
                    panic!("a torn-down domain reports what it cut");
                };
                let mut cut_total = 0_usize;
                for cut in cuts.list() {
                    assert_ne!(
                        cut.kind,
                        StopCutKind::PublishOnTheWire,
                        "an answering consumer leaves no publish cut on the wire"
                    );
                    cut_total += usize::try_from(cut.items).assured("test counts fit in usize");
                }
                let total_delivered = delivered.load(Ordering::Acquire);
                assert_eq!(
                    total_delivered + cut_total,
                    RECORDS,
                    "{total_delivered} of {RECORDS} records were delivered, and the stop cut \
                     {cut_total} ({cuts:?})"
                );
                if published_before_confirm {
                    assert!(
                        cuts.is_empty(),
                        "nothing is listed as cut when every record finished before the stop \
                         rested"
                    );
                }
            });
        });
    }
}
