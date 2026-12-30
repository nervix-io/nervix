//! Which arm handles an error, what its actions do and how the row resolves.
//!
//! Layer: test harness.
//! - **Owns.** The outcome, acknowledgement, event and sent records of an error offered to the
//!   arms of a route, planned from the Plexus that writes them.
//! - **Depends on.** The Plexus parser, the registry's arm planning, bound arms and relay services.
//! - **Must not know.** How a node raises an error or which protocol delivers a record.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use ahash::HashMap;
use futures_util::FutureExt as _;
use nervix_execution::{DataExtra, DataKind};
use nervix_models::{Model, ScheduledNodes, Timestamp};
use nervix_primitives::time::timeout;

use super::*;
use crate::{
    runtime::{
        events::RuntimeErrorEvent,
        test_fixtures::{
            install_unpaced_test_domain, scheduled_model, test_relay_boundary_services,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

const OBSERVATION: Duration = Duration::from_secs(5);

/// The relays the arms of the fixture may send to.
const ERROR_RELAYS: [&str; 2] = ["failed", "audit"];

/// One route of a junction with the arms a test writes, over relays that accept what they send.
struct Route {
    runtime: Runtime,
    domain: DomainName,
    node: ModelName,
    routing: DomainRoutingSnapshot,
    events: RuntimeEvents,
    relays: BTreeMap<&'static str, RelaySubscriptionReceiver<RelayRecordBatch>>,
    owners: Vec<RelayOwnerTask>,
}

type RuntimeEvents = nervix_primitives::sync::broadcast::Receiver<RuntimeEvent>;

/// A failed row, and what its source learns of it.
struct Failed {
    outcome: MessageErrorOutcome,
    reference: uuid::Uuid,
    completion: AckCompletion,
}

fn parsed(source: &str) -> Model {
    let statement = nervix_plexus::server_statement::parse_server_statement(source)
        .assured("the fixture writes valid Plexus");
    let nervix_models::Statement::Create(create) = statement else {
        panic!("the fixture only creates models");
    };
    create
        .body
        .try_map_resource_versions(|resource, _| Err(resource.clone()))
        .assured("the fixture binds no resource")
}

impl Route {
    fn with_arms(arms: &str) -> Self {
        Self::with_arms_on(arms, Runtime::default(), nervix_vm::VmSettings::default())
    }

    /// The route on `runtime`, its arms' programs compiled with `vm_settings`.
    fn with_arms_on(arms: &str, runtime: Runtime, vm_settings: nervix_vm::VmSettings) -> Self {
        Self::with_lists_on("", arms, runtime, vm_settings)
    }

    /// The route of a junction that writes `node_arms` of its own and `route_arms` on its route.
    fn with_lists(node_arms: &str, route_arms: &str) -> Self {
        Self::with_lists_on(
            node_arms,
            route_arms,
            Runtime::default(),
            nervix_vm::VmSettings::default(),
        )
    }

    fn with_lists_on(
        node_arms: &str,
        arms: &str,
        runtime: Runtime,
        vm_settings: nervix_vm::VmSettings,
    ) -> Self {
        let domain = domain("orders");
        let node = named::<ModelName>("calculate");
        let models = [
            parsed("CREATE SCHEMA order (amount I64, divisor I64);"),
            parsed("CREATE SCHEMA failure (reason STRING, amount I64);"),
            parsed("CREATE RELAY orders SCHEMA order UNPARAMETRIZED;"),
            parsed("CREATE RELAY totals SCHEMA order UNPARAMETRIZED;"),
            parsed("CREATE RELAY failed SCHEMA failure UNPARAMETRIZED;"),
            parsed("CREATE RELAY audit SCHEMA failure UNPARAMETRIZED;"),
            parsed(&format!(
                "CREATE JUNCTION calculate FROM orders UNPARAMETRIZED {node_arms} TO totals \
                 INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1B {arms};"
            )),
        ];
        let mut nodes = ScheduledNodes::default();
        for model in models {
            let scheduled = scheduled_model(model);
            nodes.insert(scheduled.identity(), scheduled.node);
        }
        let activation = DomainActivationPlan::from_scheduled_nodes(&domain, &nodes)
            .assured("the fixture's surfaces resolve");
        let specs = ErrorArmsSpecs::from_scheduled_nodes(&domain, &nodes, &activation)
            .assured("the fixture's arms are planned");

        install_unpaced_test_domain(&runtime, &domain);
        let mut relays = BTreeMap::new();
        let mut services = HashMap::default();
        let mut owners = Vec::new();
        for relay in ERROR_RELAYS {
            let boundary = test_relay_boundary_services();
            relays.insert(relay, boundary.subscription_receiver());
            owners.push(
                runtime
                    .spawn_relay_owner_task(
                        &domain,
                        &named(relay),
                        Unit::SINGLE,
                        boundary.clone(),
                        None,
                    )
                    .assured("a whole relay schedules its single unit"),
            );
            services.insert(named::<RelayName>(relay), boundary);
        }
        let arms = BoundErrorArms::bind(
            specs,
            MessageErrorRouteBindingContext {
                immediate_minimum: nervix_models::DataPlaneSettings::default()
                    .immediate_flush_minimum(),
                vm_settings,
                counters: &MessageErrorCounters::default(),
                relay_services: &services,
                materialized_stream_specs: &HashMap::default(),
                lookups: &HashMap::default(),
                udfs: &UdfExecutor::default(),
            },
        )
        .assured("the fixture's arms compile");
        arms.activate(&runtime, &domain);
        let events = runtime.subscribe_events();
        Self {
            runtime,
            domain,
            node,
            routing: DomainRoutingSnapshot {
                error_arms: Arc::new(arms),
                ..Default::default()
            },
            events,
            relays,
            owners,
        }
    }

    /// Offers an error of `class` on one row to the arms of the route.
    async fn fail(&self, class: MessageErrorClass, amount: i64) -> Failed {
        self.fail_at(Some(ErrorArmsSite::Route(0)), class, amount)
            .await
    }

    async fn fail_at(
        &self,
        arms: Option<ErrorArmsSite>,
        class: MessageErrorClass,
        amount: i64,
    ) -> Failed {
        self.fail_on(self.runtime.executor(), arms, class, amount)
            .await
    }

    /// Offers an error of `class` on one row of a unit that runs through `executor`.
    async fn fail_on(
        &self,
        executor: &Executor,
        arms: Option<ErrorArmsSite>,
        class: MessageErrorClass,
        amount: i64,
    ) -> Failed {
        let (acks, completion) = AckSet::root();
        let at = Timestamp::from_unix_nanos(1);
        let error = raised_message_error(
            at,
            class,
            "the order cannot be computed".to_owned(),
            MessageErrorOperation::Set,
            None,
            [],
        );
        let reference = error.reference;
        let outcome = self
            .runtime
            .handle_structured_message_error(MessageErrorHandling {
                executor,
                routing: Some(&self.routing),
                domain: &self.domain,
                node_kind: ModelKind::Junction,
                node: &self.node,
                arms,
                message: RelayMessage {
                    key: None,
                    record: test_runtime_row([
                        ("amount".to_owned(), RuntimeValue::I64(amount)),
                        ("divisor".to_owned(), RuntimeValue::I64(0)),
                    ]),
                    acks,
                },
                error,
                partial_output: None,
                materialized_state: HashMap::default(),
                ingest_metadata: None,
                execution_now: at,
            })
            .await;
        Failed {
            outcome,
            reference,
            completion,
        }
    }

    /// Offers an error of `class` on one row to the arms of the route for a node a drop can
    /// destroy, and requests that drop once an arm waits for a data-path permit of `executor`,
    /// whose permits the test holds.
    async fn fail_until_dropped_while_waiting(
        &self,
        executor: &Executor,
        class: MessageErrorClass,
        amount: i64,
    ) -> Failed {
        let (acks, completion) = AckSet::root();
        let at = Timestamp::from_unix_nanos(1);
        let error = raised_message_error(
            at,
            class,
            "the order cannot be computed".to_owned(),
            MessageErrorOperation::Set,
            None,
            [],
        );
        let reference = error.reference;
        let dropped = CancellationToken::new();
        let mut handling =
            std::pin::pin!(self.runtime.handle_structured_message_error_until_dropped(
                MessageErrorHandling {
                    executor,
                    routing: Some(&self.routing),
                    domain: &self.domain,
                    node_kind: ModelKind::Junction,
                    node: &self.node,
                    arms: Some(ErrorArmsSite::Route(0)),
                    message: RelayMessage {
                        key: None,
                        record: test_runtime_row([
                            ("amount".to_owned(), RuntimeValue::I64(amount)),
                            ("divisor".to_owned(), RuntimeValue::I64(0)),
                        ]),
                        acks,
                    },
                    error,
                    partial_output: None,
                    materialized_state: HashMap::default(),
                    ingest_metadata: None,
                    execution_now: at,
                },
                &dropped,
            ));
        let waited = timeout(OBSERVATION, async {
            loop {
                if futures_util::poll!(handling.as_mut()).is_ready() {
                    return false;
                }
                // The filler's queued job and the arm's.
                if executor.snapshot().data_path.waiting >= 2 {
                    return true;
                }
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .assured("the arm reaches its wait for a data-path permit within the observation window");
        assert!(
            waited,
            "the arm waits for the data-path permit the filler holds"
        );
        dropped.cancel();
        let outcome = timeout(OBSERVATION, handling)
            .await
            .assured("the drop ends the arm's wait while the class stays full");
        Failed {
            outcome,
            reference,
            completion,
        }
    }

    /// Whether `relay` holds no record a send accepted.
    fn holds_no_record(&mut self, relay: &str) -> bool {
        let receiver = self
            .relays
            .get_mut(relay)
            .assured("the test names a relay of the fixture");
        receiver.recv().now_or_never().is_none()
    }

    /// The event of an error of `class` that was reported as `message`.
    fn event(&self, class: MessageErrorClass, message: String) -> RuntimeErrorEvent {
        RuntimeErrorEvent {
            message,
            error: Some(ReportedError {
                class,
                node: NodeRef::new(ModelKind::Junction, self.node.clone()),
            }),
        }
    }

    /// What `LOG` reports of an error of `class`, and what an error no arm handled leaves.
    fn logged(&self, class: MessageErrorClass) -> RuntimeErrorEvent {
        self.event(
            class,
            "junction 'calculate' message error in domain 'orders': the order cannot be computed"
                .to_owned(),
        )
    }

    /// Every event reported so far, in the order they were reported.
    fn reported(&mut self) -> Vec<RuntimeErrorEvent> {
        let mut reported = Vec::new();
        while let Some(Ok(RuntimeEvent::Error(event))) = self.events.recv().now_or_never() {
            reported.push(event);
        }
        reported
    }

    /// The `reason` of the next record `relay` accepted.
    async fn sent(&mut self, relay: &str) -> String {
        let receiver = self
            .relays
            .get_mut(relay)
            .assured("the test names a relay of the fixture");
        let batch = timeout(OBSERVATION, receiver.recv())
            .await
            .assured("the arm's record reaches its relay within the observation window")
            .assured("the fixture keeps its relays");
        let row = batch
            .runtime_row(0)
            .assured("an error record batch holds its record");
        let Ok(Some(RuntimeValue::String(reason))) = row.value("reason") else {
            panic!("every record of the fixture holds its reason");
        };
        reason
    }

    async fn stop(self) {
        self.runtime
            .stop_message_error_routes_for_domain(&self.domain)
            .await;
        for owner in self.owners {
            owner
                .stop(crate::runtime::TaskStopWait::Finish {
                    report_after: Duration::from_secs(1),
                })
                .await
                .assured("the relay owner ends with the fixture");
        }
    }
}

impl Failed {
    async fn resolved(self) -> AckOutcome {
        timeout(OBSERVATION, self.completion.wait())
            .await
            .assured("the row resolves within the observation window")
    }

    async fn resolves_as_acknowledged(self) {
        assert_eq!(self.outcome, MessageErrorOutcome::Handled);
        assert_eq!(self.resolved().await, AckOutcome::Ack);
    }

    async fn resolves_as_dropped_and_done(self) {
        assert_eq!(self.outcome, MessageErrorOutcome::Dropped);
        assert_eq!(self.resolved().await, AckOutcome::Ack);
    }

    async fn resolves_as_refused_with_its_error(self) {
        assert_eq!(self.outcome, MessageErrorOutcome::Refused);
        assert_eq!(
            self.resolved().await,
            AckOutcome::NoAck("the order cannot be computed".to_owned())
        );
    }
}

#[nervix_primitives::test]
async fn the_first_arm_whose_class_covers_the_error_and_whose_condition_holds_handles_it() {
    let mut route = Route::with_arms(
        "ON EVALUATION ERROR WHERE input.amount > 10 RETHROW ON EVALUATION ERROR LOG ON REJECTED \
         ERROR DROP ON ANY ERROR WHERE error.external_code = '23505' DROP ON FAILED ERROR RETHROW",
    );

    // The condition holds, so the row is rethrown and nothing reports it.
    route
        .fail(MessageErrorClass::EVALUATION, 11)
        .await
        .resolves_as_refused_with_its_error()
        .await;
    assert_eq!(route.reported(), []);

    // It does not hold, so the arm below logs the same class.
    route
        .fail(MessageErrorClass::EVALUATION, 10)
        .await
        .resolves_as_acknowledged()
        .await;
    assert_eq!(
        route.reported(),
        [route.logged(MessageErrorClass::EVALUATION)]
    );

    // A class of the group reaches the group's arm, and a class refining one is in its group too.
    for class in [
        MessageErrorClass::VALIDATION,
        MessageErrorClass::LIMIT,
        MessageErrorClass::DESTINATION_LIMIT,
        MessageErrorClass::REFUSED,
    ] {
        route.fail(class, 10).await.resolves_as_acknowledged().await;
    }
    assert_eq!(route.reported(), []);

    // No outside system gave a code, so that condition is null, which does not hold.
    route
        .fail(MessageErrorClass::UNAVAILABLE, 10)
        .await
        .resolves_as_refused_with_its_error()
        .await;
    assert_eq!(route.reported(), []);
    route.stop().await;
}

#[nervix_primitives::test]
async fn an_error_no_arm_handles_is_reported_and_refuses_its_row() {
    let mut route = Route::with_arms("ON UNAVAILABLE ERROR DROP");
    route
        .fail(MessageErrorClass::EVALUATION, 1)
        .await
        .resolves_as_refused_with_its_error()
        .await;
    assert_eq!(
        route.reported(),
        [route.logged(MessageErrorClass::EVALUATION)]
    );
    // A failure no list of arms handles is offered to no arm, whatever the node's routes write.
    route
        .fail_at(None, MessageErrorClass::UNAVAILABLE, 1)
        .await
        .resolves_as_refused_with_its_error()
        .await;
    assert_eq!(
        route.reported(),
        [route.logged(MessageErrorClass::UNAVAILABLE)]
    );
    route.stop().await;

    let mut unwritten = Route::with_arms("");
    unwritten
        .fail(MessageErrorClass::UNAVAILABLE, 1)
        .await
        .resolves_as_refused_with_its_error()
        .await;
    assert_eq!(
        unwritten.reported(),
        [unwritten.logged(MessageErrorClass::UNAVAILABLE)]
    );
    unwritten.stop().await;
}

#[nervix_primitives::test]
async fn the_node_and_its_route_handle_only_their_own_errors() {
    let mut route = Route::with_lists(
        "ON EVALUATION ERROR SEND TO failed SET reason = 'node', amount = input.amount",
        "ON EVALUATION ERROR RETHROW",
    );
    // An error of the route its arm rethrows never reaches the node's own arms.
    route
        .fail(MessageErrorClass::EVALUATION, 1)
        .await
        .resolves_as_refused_with_its_error()
        .await;
    assert!(route.reported().is_empty());
    // A failure before the routes reaches the node's own arms alone.
    let handled = route
        .fail_at(Some(ErrorArmsSite::Node), MessageErrorClass::EVALUATION, 2)
        .await;
    assert_eq!(route.sent("failed").await, "node");
    handled.resolves_as_acknowledged().await;
    route.stop().await;
}

#[nervix_primitives::test]
async fn an_arm_runs_every_action_and_resolves_its_row_once_every_record_is_accepted() {
    let mut route = Route::with_arms(
        "ON EVALUATION ERROR LOG SEND TO failed SET reason = error.message, amount = input.amount \
         DROP SEND TO audit SET reason = error.class, amount = 1 LOG ON ANY ERROR SEND TO failed \
         SET reason = error.node, amount = 2 LOG RETHROW",
    );

    let handled = route.fail(MessageErrorClass::EVALUATION, 4).await;
    assert_eq!(route.sent("failed").await, "the order cannot be computed");
    assert_eq!(route.sent("audit").await, "evaluation");
    handled.resolves_as_acknowledged().await;
    assert_eq!(
        route.reported(),
        [
            route.logged(MessageErrorClass::EVALUATION),
            route.logged(MessageErrorClass::EVALUATION),
        ]
    );

    // The record is accepted and the row is refused all the same.
    let rethrown = route.fail(MessageErrorClass::INTERNAL, 4).await;
    assert_eq!(route.sent("failed").await, "calculate");
    rethrown.resolves_as_refused_with_its_error().await;
    assert_eq!(
        route.reported(),
        [route.logged(MessageErrorClass::INTERNAL)]
    );
    route.stop().await;
}

#[nervix_primitives::test]
async fn an_arm_whose_record_cannot_be_constructed_is_reported_and_refuses_its_row() {
    let mut route = Route::with_arms(
        "ON EVALUATION ERROR SEND TO failed SET reason = error.class, amount = 1 SEND TO audit \
         SET reason = 'ratio', amount = input.amount / input.divisor LOG ON ANY ERROR DROP",
    );

    let failed = route.fail(MessageErrorClass::EVALUATION, 4).await;
    assert_eq!(failed.outcome, MessageErrorOutcome::ArmFailed);
    let reference = failed.reference;
    // What the arm sent before it failed is sent.
    assert_eq!(route.sent("failed").await, "evaluation");
    let attempt = format!(
        "junction 'calculate' error arm 1 failed to send to relay 'audit' for message error \
         {reference}"
    );
    let AckOutcome::NoAck(reason) = failed.resolved().await else {
        panic!("a row whose arm failed is not acknowledged");
    };
    assert!(
        reason.starts_with(&format!(
            "{attempt}: failed to construct message-error record {reference} for set: error arm \
             program recorded "
        )),
        "{reason}"
    );
    let reported = route.reported();
    let [event] = reported.as_slice() else {
        panic!("the failure of the arm is reported once, and its LOG never ran: {reported:?}");
    };
    assert!(
        event.message.starts_with(&format!(
            "{attempt} in domain 'orders': failed to construct "
        )),
        "{}",
        event.message
    );
    assert_eq!(
        event.error,
        Some(ReportedError {
            class: MessageErrorClass::EVALUATION,
            node: NodeRef::new(ModelKind::Junction, route.node.clone()),
        })
    );
    route.stop().await;
}

#[nervix_primitives::test]
async fn an_arm_whose_condition_cannot_be_evaluated_is_reported_and_no_later_arm_runs() {
    let mut route = Route::with_arms(
        "ON EVALUATION ERROR WHERE input.amount / input.divisor > 1 DROP ON ANY ERROR DROP",
    );

    let failed = route.fail(MessageErrorClass::EVALUATION, 4).await;
    assert_eq!(failed.outcome, MessageErrorOutcome::ArmFailed);
    let reference = failed.reference;
    let attempt = format!(
        "junction 'calculate' error arm 1 failed to evaluate its WHERE for message error \
         {reference}"
    );
    let AckOutcome::NoAck(reason) = failed.resolved().await else {
        panic!("a row whose arm failed is not acknowledged");
    };
    assert!(reason.starts_with(&attempt), "{reason}");
    let reported = route.reported();
    let [event] = reported.as_slice() else {
        panic!("the failure of the arm is reported once: {reported:?}");
    };
    assert!(
        event
            .message
            .starts_with(&format!("{attempt} in domain 'orders': ")),
        "{}",
        event.message
    );
    route.stop().await;
}

#[nervix_primitives::test]
async fn runtime_report_chain_arm_failure_event_and_negative_acknowledgement() {
    let mut route =
        Route::with_arms("ON ANY ERROR SEND TO failed SET reason = 'a', amount = input.amount");
    let (acks, completion) = AckSet::root();
    let at = Timestamp::from_unix_nanos(1);
    let error = raised_message_error(
        at,
        MessageErrorClass::EVALUATION,
        "sensitive original payload".into(),
        MessageErrorOperation::Set,
        None,
        [],
    );
    let reference = error.reference;
    // The row's amount is not what its relay declares, so the arm's program cannot read it.
    let outcome = route
        .runtime
        .handle_structured_message_error(MessageErrorHandling {
            executor: route.runtime.executor(),
            routing: Some(&route.routing),
            domain: &route.domain,
            node_kind: ModelKind::Junction,
            node: &route.node,
            arms: Some(ErrorArmsSite::Route(0)),
            message: RelayMessage {
                key: None,
                record: test_runtime_row([(
                    "amount".into(),
                    RuntimeValue::String("sensitive input".into()),
                )]),
                acks,
            },
            error,
            partial_output: None,
            materialized_state: HashMap::default(),
            ingest_metadata: None,
            execution_now: at,
        })
        .await;
    assert_eq!(outcome, MessageErrorOutcome::ArmFailed);

    let cause = format!(
        "failed to construct message-error record {reference} for set: failed to project the \
         error arm VM input: VM input field 'input.amount' expected Arrow type Int64, found Utf8"
    );
    assert_eq!(
        route.reported(),
        [route.event(
            MessageErrorClass::EVALUATION,
            format!(
                "junction 'calculate' error arm 1 failed to send to relay 'failed' for message \
                 error {reference} in domain 'orders': {cause}"
            )
        )]
    );
    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck(format!(
            "junction 'calculate' error arm 1 failed to send to relay 'failed' for message error \
             {reference}: {cause}"
        ))
    );
    route.stop().await;
}

/// A drop of the node handling a failed row ends an arm's condition where it waits for a data
/// worker: the row is released as done, the arm sends nothing and nothing is reported.
#[nervix_primitives::test]
async fn a_drop_ends_an_arms_condition_waiting_for_a_data_worker_and_releases_its_row() {
    let executor = crate::runtime::test_fixtures::single_worker_executor();
    let runtime = Runtime::with_environment(
        RuntimeEnvironment::transient(executor.clone()),
        RuntimeSettings::default(),
    )
    .assured("the test executor is valid");
    let mut route = Route::with_arms_on(
        "ON EVALUATION ERROR WHERE input.amount > 0 SEND TO failed SET reason = error.message, \
         amount = input.amount",
        runtime,
        crate::runtime::test_fixtures::offloaded_vm_settings(),
    );
    let filled = crate::runtime::test_fixtures::FilledCpuPlace::fill(
        &executor,
        nervix_execution::CpuSemaphore::DataPath,
    )
    .await;
    route
        .fail_until_dropped_while_waiting(&executor, MessageErrorClass::EVALUATION, 4)
        .await
        .resolves_as_dropped_and_done()
        .await;
    filled.release().await;
    assert!(
        route.holds_no_record("failed"),
        "the dropped arm sends nothing"
    );
    assert_eq!(route.reported(), []);
    assert_eq!(executor.snapshot().data_path.waiting, 0);
    route.stop().await;
}

/// A drop of the node handling a failed row ends an arm's SEND TO where it waits: every share the
/// arm split the row into, those of its later sends and of its rethrow included, is released as
/// done, so the row resolves as done, and no record is sent.
#[nervix_primitives::test]
async fn a_drop_ends_an_arms_send_and_releases_every_share_it_split_its_row_into() {
    let executor = crate::runtime::test_fixtures::single_worker_executor();
    let runtime = Runtime::with_environment(
        RuntimeEnvironment::transient(executor.clone()),
        RuntimeSettings::default(),
    )
    .assured("the test executor is valid");
    let mut route = Route::with_arms_on(
        "ON EVALUATION ERROR SEND TO failed SET reason = error.message, amount = input.amount \
         SEND TO audit SET reason = error.class, amount = 1 RETHROW",
        runtime,
        crate::runtime::test_fixtures::offloaded_vm_settings(),
    );
    let filled = crate::runtime::test_fixtures::FilledCpuPlace::fill(
        &executor,
        nervix_execution::CpuSemaphore::DataPath,
    )
    .await;
    route
        .fail_until_dropped_while_waiting(&executor, MessageErrorClass::EVALUATION, 4)
        .await
        .resolves_as_dropped_and_done()
        .await;
    filled.release().await;
    assert!(
        route.holds_no_record("failed"),
        "the dropped send sends nothing"
    );
    assert!(
        route.holds_no_record("audit"),
        "a later send of the dropped arm sends nothing"
    );
    assert_eq!(route.reported(), []);
    assert_eq!(executor.snapshot().data_path.waiting, 0);
    route.stop().await;
}

/// An arm waits for room as the node's own work does, also while a quiesce holds the unit whose row
/// failed: it takes nothing of the room the quiesce adds for that unit's own work.
#[nervix_primitives::test]
async fn an_arm_takes_no_room_of_the_quiesce_that_holds_its_unit() {
    let executor = crate::runtime::test_fixtures::single_worker_executor();
    let runtime = Runtime::with_environment(
        RuntimeEnvironment::transient(executor.clone()),
        RuntimeSettings::default(),
    )
    .assured("the test executor is valid");
    let mut route = Route::with_arms_on(
        "ON EVALUATION ERROR WHERE input.amount > 0 SEND TO failed SET reason = error.message, \
         amount = input.amount",
        runtime,
        crate::runtime::test_fixtures::offloaded_vm_settings(),
    );
    let calculate = NodeRef::new(ModelKind::Junction, route.node.clone());
    let quiesce = route
        .runtime
        .node_quiesce_counters(&route.domain, calculate);
    let unit = route.runtime.unit_executor(&quiesce);
    let limits = executor.data_limits();
    let _data = executor
        .try_reserve(DataKind::Source, limits.data.as_u64())
        .assured("an idle node has all of Data");
    let accepted = executor
        .try_reserve(DataKind::Completion, limits.completion_extra.as_u64())
        .assured("nothing else asks for the extra of accepted work");
    let _held = quiesce.engage_quiesce();

    let failed = {
        let site = Some(ErrorArmsSite::Route(0));
        let mut handling =
            std::pin::pin!(route.fail_on(&unit, site, MessageErrorClass::EVALUATION, 4));
        let waited = timeout(OBSERVATION, async {
            loop {
                if futures_util::poll!(handling.as_mut()).is_ready() {
                    return false;
                }
                if executor.data_memory().waiting_of(DataKind::Completion) > 0 {
                    return true;
                }
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .assured("the arm reaches its wait for room within the observation window");
        assert!(waited, "the arm's condition waits while the node is full");
        drop(accepted);
        timeout(OBSERVATION, handling)
            .await
            .assured("the arm goes on once the node has room")
    };
    failed.resolves_as_acknowledged().await;
    assert_eq!(route.sent("failed").await, "the order cannot be computed");
    let memory = executor.data_memory();
    assert_eq!(memory.extra_grants_of(DataExtra::Quiesce), 0);
    route.stop().await;
}
