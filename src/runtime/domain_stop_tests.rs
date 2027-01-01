//! The order of a domain's stop at its runtime owner.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that applying a stopping domain holds its intake while its execution
//!   and every task run on, and that only the committed ending signals the domain's tasks, once
//!   the teardown recorded what it cuts.
//! - **Depends on.** The production schedule application and the runtime's test fixtures.
//! - **Must not know.** The stop's owner, consensus or the interconnect.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::BTreeMap,
    task::{Context, Wake, Waker},
};

use nervix_interconnect::domain_stop::StopReportAnswer;
use nervix_models::{
    AckMode, ClusterNodeName, ClusterSchedule, CommandExecutionReference, CreateJunction,
    CreateRelay, CreateSchema, DomainStatus, DomainStop, DomainStopCause, DomainStopEnding,
    DomainStopping, NodeParametrization, OperatorStopRequest, ParseAsType, ProcessorInputs,
    ProcessorOutputs, RelayName, RelayParametrization, ScheduledDomain, SchemaField, SchemaName,
    StopEnding, StopRequestId, Timestamp,
};
use nervix_primitives::sync::blocking;
use nonzero_ext::nonzero;

use super::*;
use crate::runtime_drain_count::DrainCount;

const DOMAIN: &str = "stopping";

fn state(status: DomainStatus, stop: Option<DomainStop>) -> DomainState {
    let mut state = unpaced_domain_state(DOMAIN);
    state.status = status;
    state.start_version = 1;
    state.stop = stop;
    state
}

fn relay(name: &str, schema: &SchemaName) -> nervix_models::NodeSchedule {
    scheduled_model(nervix_models::Model::Relay(CreateRelay {
        labels: Default::default(),
        memory_request: None,
        name: named::<RelayName>(name),
        schema: schema.clone(),
        buffer: nonzero!(2usize),
        parametrization: RelayParametrization::unparametrized(),
        materialized_state: None,
    }))
}

/// A relay of events and a junction forwarding them to another, whose branch task the stop's
/// teardown ends.
fn schedule() -> ClusterSchedule {
    let schema = named::<SchemaName>("event");
    let mut routes = ProcessorOutputs::single(named("forwarded"));
    routes.routes[0].construction.inherit = Some(nervix_models::Inheritance::All);
    let routes = routes.with_flush_policy(nervix_models::FlushPolicy::Each {
        interval: "1h".to_string(),
        max_batch_size: "1MiB".to_string(),
    });
    ClusterSchedule::from_iter([ScheduledDomain::new(
        domain(DOMAIN),
        vec![
            scheduled_model(nervix_models::Model::Schema(CreateSchema {
                labels: Default::default(),
                name: schema.clone(),
                fields: vec![SchemaField {
                    name: named("value"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            relay("events", &schema),
            relay("forwarded", &schema),
            scheduled_model(nervix_models::Model::Junction(CreateJunction {
                labels: Default::default(),
                memory_request: None,
                name: named("forward"),
                from: ProcessorInputs::single(named("events")),
                output_routes: routes,
                parametrized_by: NodeParametrization::unparametrized(),
                mode: AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
                error_arms: nervix_models::ErrorArms::NONE,
            })),
        ],
        Vec::new(),
    )])
}

/// Applies the committed revision, then lets the domain's tasks run until each waits, as a node's
/// running tasks do between two revisions.
async fn apply(runtime: &Runtime, revision: u64, state: DomainState) {
    runtime
        .apply_cluster_state(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            revision,
            &BTreeMap::from([(domain(DOMAIN), state)]),
            &BTreeMap::new(),
            &schedule(),
        )
        .await
        .expect("the committed revision applies");
    for _ in 0..64 {
        nervix_primitives::task::yield_now().await;
    }
}

#[nervix_primitives::test]
async fn a_stopping_domain_runs_its_tasks_until_its_stop_ends() {
    let runtime = Runtime::default();
    let domain = domain(DOMAIN);
    apply(&runtime, 1, state(DomainStatus::Running, None)).await;
    let mut tasks = runtime
        .inner
        .executions
        .get(&domain)
        .expect("the running domain has an execution")
        .shutdown
        .subscribe();

    let reference = CommandExecutionReference::parse("operator-stop").expect("valid reference");
    let stopping = DomainStopping {
        began_at_revision: 2,
        operators: BTreeMap::from([(
            reference.clone(),
            OperatorStopRequest {
                requested_at: Timestamp::from_unix_nanos(1),
                limit: None,
            },
        )]),
        licensing: None,
    };
    apply(
        &runtime,
        2,
        state(DomainStatus::Stopping, Some(DomainStop::Stopping(stopping))),
    )
    .await;
    assert!(
        !*tasks.borrow_and_update(),
        "a stopping domain's tasks run on until its stop ends"
    );
    {
        let execution = runtime
            .inner
            .executions
            .get(&domain)
            .expect("a stopping domain keeps its execution");
        assert!(!execution.passive_only);
        assert!(
            execution.domain_clock.holds_intake(),
            "a stopping domain holds its intake"
        );
    }
    assert_eq!(
        runtime.stop_report(&domain, 1),
        None,
        "a node whose execution still runs has nothing to report yet"
    );

    let ending = DomainStopEnding {
        cause: DomainStopCause::Operator,
        ending: StopEnding::Completed,
        resolved: vec![StopRequestId::Operator(reference)],
        report: None,
    };
    let mut events = runtime.events().subscribe();
    apply(
        &runtime,
        3,
        state(DomainStatus::Stopped, Some(DomainStop::Ended(ending))),
    )
    .await;
    assert!(
        *tasks.borrow_and_update(),
        "the committed ending signals the domain's tasks"
    );
    // A drained branch holds no accepted output, so its end without a running clock loses
    // nothing and reports no error.
    let mut received = std::pin::pin!(events.recv());
    assert!(
        futures_util::poll!(received.as_mut()).is_pending(),
        "a graceful stop's teardown raised a runtime event"
    );
    assert!(
        runtime
            .inner
            .executions
            .get(&domain)
            .expect("a stopped domain keeps its passive execution")
            .passive_only
    );
    assert_eq!(
        runtime.stop_report(&domain, 1),
        Some(StopReportAnswer::Reported(
            nervix_models::StopCuts::default()
        )),
        "the teardown recorded what it cut, here nothing"
    );
}

#[nervix_primitives::test]
async fn a_node_reports_what_its_stop_cut_only_once_its_teardown_ended() {
    let runtime = Runtime::default();
    let domain = domain(DOMAIN);
    apply(&runtime, 1, state(DomainStatus::Running, None)).await;
    let teardown = StopTeardown {
        start_version: 1,
        enforced: false,
    };

    // The node's answer waits for its teardown to end, woken by each change of its ledger.
    let mut answer = std::pin::pin!(runtime.stop_report_once_torn_down(&domain, 1));
    assert!(futures_util::poll!(answer.as_mut()).is_pending());

    runtime.begin_stop_ledger(&domain, teardown);
    assert_eq!(runtime.stop_report(&domain, 1), None);
    assert!(futures_util::poll!(answer.as_mut()).is_pending());
    runtime.record_stop_cuts(&domain, teardown);
    assert_eq!(
        runtime.stop_report(&domain, 1),
        None,
        "the cuts are recorded, but the teardown still ends the tasks and writes the final \
         snapshot"
    );
    assert!(futures_util::poll!(answer.as_mut()).is_pending());
    // The domain's emitters answer what they still held only as the teardown ends them.
    let mut held_by_emitters = nervix_models::StopCuts::default();
    held_by_emitters.add(
        NodeRef::new(
            nervix_models::ModelKind::Emitter,
            named::<nervix_models::EmitterName>("published"),
        ),
        nervix_models::StopCutKind::EmitterUndelivered,
        3,
    );
    runtime.complete_stop_ledger(&domain, teardown, &held_by_emitters);
    assert_eq!(
        runtime.stop_report(&domain, 1),
        Some(StopReportAnswer::Reported(held_by_emitters.clone()))
    );
    assert_eq!(
        futures_util::poll!(answer.as_mut()),
        std::task::Poll::Ready(StopReportAnswer::Reported(held_by_emitters)),
        "the teardown's end answers the held report at once"
    );
}

/// An emitter's answer joins what the node recorded as the teardown began, and an emitter that runs
/// as several units has one count of each kind.
#[nervix_primitives::test]
async fn a_completed_stop_reports_what_it_recorded_and_what_its_emitters_answered() {
    use nervix_models::{EmitterName, JunctionName, ModelKind, StopCut, StopCutKind, StopCuts};

    use super::super::{NodeQuiesceWorkGuard, emitter_task::cut_report::EmitterCut};

    let runtime = Runtime::default();
    let domain = domain(DOMAIN);
    apply(&runtime, 1, state(DomainStatus::Running, None)).await;
    let teardown = StopTeardown {
        start_version: 1,
        enforced: false,
    };
    let junction = NodeRef::new(ModelKind::Junction, named::<JunctionName>("forwarding"));
    let counters = runtime.node_quiesce_counters(&domain, junction.clone());
    let step = NodeQuiesceWorkGuard::begin(counters);
    runtime.begin_stop_ledger(&domain, teardown);
    runtime.record_stop_cuts(&domain, teardown);
    // The step ends after the node recorded it, which changes nothing of what it recorded.
    drop(step);

    let emitter = NodeRef::new(ModelKind::Emitter, named::<EmitterName>("published"));
    let mut held_by_emitters = StopCuts::default();
    for unit in [
        EmitterCut {
            undelivered: 3,
            required_wait: 2,
            in_hand: 0,
            on_the_wire: false,
        },
        EmitterCut {
            undelivered: 4,
            required_wait: 1,
            in_hand: 1,
            on_the_wire: true,
        },
    ] {
        unit.list(&emitter, &mut held_by_emitters);
    }
    runtime.complete_stop_ledger(&domain, teardown, &held_by_emitters);

    let Some(StopReportAnswer::Reported(reported)) = runtime.stop_report(&domain, 1) else {
        panic!("the ended teardown reports what it cut");
    };
    let expected = [
        (&emitter, StopCutKind::NodeBatches, 1),
        (&emitter, StopCutKind::RequiredWaitMessages, 3),
        (&emitter, StopCutKind::EmitterUndelivered, 7),
        (&emitter, StopCutKind::PublishOnTheWire, 1),
        (&junction, StopCutKind::NodeBatches, 1),
    ]
    .map(|(entity, kind, items)| StopCut {
        entity: entity.clone(),
        kind,
        items,
    });
    assert_eq!(
        reported,
        StopCuts::from(expected.to_vec()),
        "the report names each entity's work once"
    );
}

#[nervix_primitives::test]
async fn a_node_takes_no_drain_step_before_it_applied_the_stop() {
    let runtime = Runtime::default();
    let domain = domain(DOMAIN);
    apply(&runtime, 1, state(DomainStatus::Running, None)).await;
    let emitter = nervix_models::NodeRef::new(
        nervix_models::ModelKind::Emitter,
        named::<nervix_models::EmitterName>("forwarded"),
    );
    let counters = runtime.node_quiesce_counters(&domain, emitter);
    let mut flush = runtime.force_flush_participant(&domain, counters);

    // The stop's owner can ask before this node applied the stop. The node answers with its view
    // and releases nothing: an emitter that still sees the domain running would take the flush for
    // an ordinary drain's and wait out an unavailable destination.
    let early = runtime.confirm_stopping_domain(&domain, 2);
    let early_generation = flush
        .pending_completion()
        .assured("the domain's flush coordinator stays open while the domain runs");
    assert!(
        early_generation.is_none(),
        "a node that has not applied the stop starts no force-flush generation"
    );
    // Its view is all it reports, so a node with no intake and nothing in motion does not hold the
    // drain open while its installation of the stop still waits.
    assert!(
        !early.moving(),
        "a node with no intake and no work is at rest before it applied the stop"
    );

    let stopping = DomainStopping {
        began_at_revision: 2,
        operators: BTreeMap::from([(
            CommandExecutionReference::parse("operator-stop").expect("valid reference"),
            OperatorStopRequest {
                requested_at: Timestamp::from_unix_nanos(1),
                limit: None,
            },
        )]),
        licensing: None,
    };
    apply(
        &runtime,
        2,
        state(DomainStatus::Stopping, Some(DomainStop::Stopping(stopping))),
    )
    .await;
    // Whatever applying the stop asked of the participant is done before the owner's round.
    let applying = flush
        .pending_completion()
        .assured("the domain's flush coordinator stays open while the domain stops");
    if let Some(completion) = applying {
        completion.complete();
    }

    let applied = runtime.confirm_stopping_domain(&domain, 2);
    let confirming = flush
        .pending_completion()
        .assured("the domain's flush coordinator stays open while the domain stops");
    assert!(
        confirming.is_some(),
        "once it applied the stop, the node starts the confirming generation its owner asks for"
    );
    assert!(!applied.moving(), "the node still holds nothing in motion");
    assert_eq!(
        applied.flush_obligations, 0,
        "the node reads its view before it starts the generation, so a participant at work on it \
         is not taken for work that moved"
    );
    let lifecycle = runtime
        .domain_clock_lifecycle(&domain)
        .assured("the stopping domain owns its clock lifecycle");
    assert!(
        lifecycle.emitters_rest(),
        "confirming a stopping domain rests its retrying emitters"
    );
}

#[nervix_primitives::test]
async fn a_node_holding_a_retrying_emitter_does_not_report_at_rest_before_applying_the_stop() {
    let runtime = Runtime::default();
    let domain = domain(DOMAIN);
    apply(&runtime, 1, state(DomainStatus::Running, None)).await;
    let emitter_name = named::<nervix_models::EmitterName>("forwarded");
    let key = DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            domain.clone(),
            nervix_models::ModelKind::Emitter,
            emitter_name.clone(),
        ),
        Unit::SINGLE,
    );
    runtime.inner.emitter_buffers.insert(
        key.clone(),
        Arc::new(crate::runtime::emitter_buffer::EmitterHeldMessages::counting(1, 1)),
    );
    runtime.emitter_status(&key);
    runtime.record_emitter_retry_with_backoff(
        &domain,
        &emitter_name,
        "destination unavailable",
        Duration::from_secs(1),
        crate::runtime::emitter_supervision::EmitterRetryKind::Infrastructure,
    );

    let early = runtime.confirm_stopping_domain(&domain, 2);
    assert!(
        early.moving(),
        "a node holding a retrying emitter must not report at rest before applying the stop"
    );
    let lifecycle = runtime
        .domain_clock_lifecycle(&domain)
        .assured("the running domain owns its clock lifecycle");
    assert!(
        !lifecycle.emitters_rest(),
        "an unapplied node has not rested its emitters yet"
    );

    let stopping = DomainStopping {
        began_at_revision: 2,
        operators: BTreeMap::from([(
            CommandExecutionReference::parse("operator-stop").expect("valid reference"),
            OperatorStopRequest {
                requested_at: Timestamp::from_unix_nanos(1),
                limit: None,
            },
        )]),
        licensing: None,
    };
    apply(
        &runtime,
        2,
        state(DomainStatus::Stopping, Some(DomainStop::Stopping(stopping))),
    )
    .await;

    let applied = runtime.confirm_stopping_domain(&domain, 2);
    assert!(
        !applied.moving(),
        "once the stop is applied, the retrying emitter is held work and confirmation rests it"
    );
    assert!(
        lifecycle.emitters_rest(),
        "confirmation rests the retrying emitter once the stop is applied"
    );
}

#[test]
fn a_teardown_cuts_each_kind_of_work_by_how_its_stop_ended() {
    use nervix_interconnect::domain_stop::{StopWaitEntry, StopWaitKind};
    use nervix_models::{ModelKind, ModelName, NodeRef, StopCut, StopCutKind};

    /// One kind of entry a teardown's view can hold, and what the teardown cuts of it when its
    /// stop completed and when its stop was enforced.
    struct Case {
        kind: StopWaitKind,
        entity: ModelKind,
        completed: Option<StopCutKind>,
        enforced: Option<StopCutKind>,
    }
    fn case(
        kind: StopWaitKind,
        entity: ModelKind,
        completed: Option<StopCutKind>,
        enforced: Option<StopCutKind>,
    ) -> Case {
        Case {
            kind,
            entity,
            completed,
            enforced,
        }
    }
    let cases = [
        // Intake still admitting and generators still producing hold no work of their own.
        case(
            StopWaitKind::AdmittingIngestor,
            ModelKind::Ingestor,
            None,
            None,
        ),
        case(
            StopWaitKind::ActiveGenerator,
            ModelKind::Generator,
            None,
            None,
        ),
        // Work in motion is cut as the held work it has become when it moved after a completed
        // stop's drain rested, and as the state of motion it was in when the stop was forced.
        case(
            StopWaitKind::RelayBatches,
            ModelKind::Relay,
            Some(StopCutKind::RelayBatches),
            Some(StopCutKind::RelayBatchesInMotion),
        ),
        case(
            StopWaitKind::NodeWork,
            ModelKind::Junction,
            Some(StopCutKind::NodeBatches),
            Some(StopCutKind::NodeWorkInMotion),
        ),
        // A relay admitting a batch is in motion as the teardown reads it, so it is cut under its
        // own name either way.
        case(
            StopWaitKind::AdmittingRelay,
            ModelKind::Relay,
            Some(StopCutKind::RelayAdmitting),
            Some(StopCutKind::RelayAdmitting),
        ),
        // The emitters of a completed stop go on until its teardown ends them, and then answer for
        // themselves, so the view it reads before that counts none of their work. An enforced stop
        // ends them wherever they are, and the view is all it knows.
        case(
            StopWaitKind::NodeWork,
            ModelKind::Emitter,
            None,
            Some(StopCutKind::NodeWorkInMotion),
        ),
        case(
            StopWaitKind::EmitterBuffer,
            ModelKind::Emitter,
            None,
            Some(StopCutKind::EmitterRecordsInMotion),
        ),
        case(
            StopWaitKind::PublishOnTheWire,
            ModelKind::Emitter,
            None,
            Some(StopCutKind::PublishOnTheWire),
        ),
        case(
            StopWaitKind::EmitterRetry,
            ModelKind::Emitter,
            None,
            Some(StopCutKind::EmitterUndelivered),
        ),
        // Held work keeps its own kind either way.
        case(
            StopWaitKind::RequiredWait,
            ModelKind::Junction,
            Some(StopCutKind::RequiredWaitMessages),
            Some(StopCutKind::RequiredWaitMessages),
        ),
        case(
            StopWaitKind::RelayBatchesHeld,
            ModelKind::Relay,
            Some(StopCutKind::RelayBatches),
            Some(StopCutKind::RelayBatches),
        ),
        case(
            StopWaitKind::NodeWorkHeld,
            ModelKind::Junction,
            Some(StopCutKind::NodeBatches),
            Some(StopCutKind::NodeBatches),
        ),
        case(
            StopWaitKind::ProcessorHeld,
            ModelKind::Reorderer,
            Some(StopCutKind::ReordererRows),
            Some(StopCutKind::ReordererRows),
        ),
        case(
            StopWaitKind::ProcessorHeld,
            ModelKind::Correlator,
            Some(StopCutKind::CorrelatorRecords),
            Some(StopCutKind::CorrelatorRecords),
        ),
        case(
            StopWaitKind::ProcessorHeld,
            ModelKind::Junction,
            Some(StopCutKind::NodeBatches),
            Some(StopCutKind::NodeBatches),
        ),
    ];
    let completed = StopTeardown {
        start_version: 1,
        enforced: false,
    };
    let enforced = StopTeardown {
        start_version: 1,
        enforced: true,
    };
    let entity = named::<ModelName>("held");

    for case in &cases {
        let entry = StopWaitEntry {
            entity: Some(NodeRef::new(case.entity, entity.clone())),
            kind: case.kind,
            items: 3,
        };
        for (teardown, expected) in [(completed, case.completed), (enforced, case.enforced)] {
            let expected = expected.map(|kind| StopCut {
                entity: NodeRef::new(case.entity, entity.clone()),
                kind,
                items: 3,
            });
            assert_eq!(
                teardown.cut_of(&entry),
                expected,
                "{:?} of a {:?} when the stop was enforced: {}",
                case.kind,
                case.entity,
                teardown.enforced
            );
        }
    }

    // A count of the whole domain names no entity, and no teardown cuts it. An acknowledgement on
    // its way is such a count, and the record it answers for was delivered.
    for kind in [
        StopWaitKind::NodeWork,
        StopWaitKind::AcknowledgementOnTheWay,
    ] {
        let domain_wide = StopWaitEntry {
            entity: None,
            kind,
            items: 1,
        };
        assert_eq!(completed.cut_of(&domain_wide), None);
        assert_eq!(enforced.cut_of(&domain_wide), None);
    }
}

/// The unit of `emitter` a node counts its publishing under.
fn emitter_unit(emitter: &NodeRef, unit: Unit) -> DomainNodeUnitRef {
    DomainNodeUnitRef::new(DomainNodeRef::new(domain(DOMAIN), emitter.clone()), unit)
}

#[nervix_primitives::test]
async fn one_record_on_the_wire_is_named_by_each_state_it_is_in() {
    use nervix_models::{EmitterName, StopCut, StopCutKind};

    use super::super::{NodeQuiesceWorkGuard, emitter_supervision::EmitterConfirmationWaitGuard};

    let runtime = Runtime::default();
    let emitter = NodeRef::new(
        nervix_models::ModelKind::Emitter,
        named::<EmitterName>("published"),
    );
    let key = emitter_unit(&emitter, Unit::SINGLE);
    // One record published at once: the step that publishes it is in hand, the record is still in
    // the emitter's buffer, and its publish is on the wire.
    let counters = runtime.node_quiesce_counters(&domain(DOMAIN), emitter.clone());
    let _step = NodeQuiesceWorkGuard::begin(counters);
    runtime
        .inner
        .emitter_buffers
        .insert(key.clone(), Arc::new(EmitterHeldMessages::counting(1, 1)));
    let _publish = EmitterConfirmationWaitGuard::begin(&runtime.emitter_confirmation_counter(&key));

    let enforced = StopTeardown {
        start_version: 1,
        enforced: true,
    };
    let cuts = runtime.teardown_cuts(&domain(DOMAIN), enforced);
    let expected = [
        (StopCutKind::NodeWorkInMotion, 1),
        (StopCutKind::EmitterRecordsInMotion, 1),
        (StopCutKind::PublishOnTheWire, 1),
    ]
    .map(|(kind, items)| StopCut {
        entity: emitter.clone(),
        kind,
        items,
    });
    assert_eq!(cuts.list(), expected);
}

#[nervix_primitives::test]
async fn an_entity_has_one_count_of_each_kind_across_its_units() {
    use nervix_models::{EmitterName, StopCut, StopCutKind};

    use super::super::emitter_supervision::EmitterRetryKind;

    let runtime = Runtime::default();
    let name = named::<EmitterName>("published");
    let emitter = NodeRef::new(nervix_models::ModelKind::Emitter, name.clone());
    // One unit holds three records for a retry, the other four to publish.
    runtime.record_emitter_retry_with_backoff(
        &domain(DOMAIN),
        &name,
        "unreachable",
        std::time::Duration::from_secs(60),
        EmitterRetryKind::Infrastructure,
    );
    for (unit, records) in [(Unit::SINGLE, 3), (Unit::FIRST_INSTANCE, 4)] {
        runtime.inner.emitter_buffers.insert(
            emitter_unit(&emitter, unit),
            Arc::new(EmitterHeldMessages::counting(records, records)),
        );
    }
    let cut = |kind, items| StopCut {
        entity: emitter.clone(),
        kind,
        items,
    };
    let enforced = StopTeardown {
        start_version: 1,
        enforced: true,
    };

    // An enforced stop names the records still to publish apart from the ones a retry holds.
    let cuts = runtime.teardown_cuts(&domain(DOMAIN), enforced);
    assert_eq!(
        cuts.list(),
        [
            cut(StopCutKind::EmitterRecordsInMotion, 4),
            cut(StopCutKind::EmitterUndelivered, 3),
        ]
    );
}

/// A record its connector confirmed is no record the emitter holds, whatever else of its batch is
/// left, so an enforced stop does not count it as cut.
#[nervix_primitives::test]
async fn an_enforced_stop_counts_only_the_records_an_emitter_has_not_delivered() {
    use nervix_models::{EmitterName, StopCut, StopCutKind};

    use super::super::emitter_supervision::EmitterRetryKind;

    let runtime = Runtime::default();
    let name = named::<EmitterName>("published");
    let emitter = NodeRef::new(nervix_models::ModelKind::Emitter, name.clone());
    runtime.inner.emitter_buffers.insert(
        emitter_unit(&emitter, Unit::SINGLE),
        Arc::new(EmitterHeldMessages::counting(3, 2)),
    );
    let cut = |kind| StopCut {
        entity: emitter.clone(),
        kind,
        items: 2,
    };
    let enforced = StopTeardown {
        start_version: 1,
        enforced: true,
    };

    let moving = runtime.teardown_cuts(&domain(DOMAIN), enforced);
    assert_eq!(moving.list(), [cut(StopCutKind::EmitterRecordsInMotion)]);

    runtime.record_emitter_retry_with_backoff(
        &domain(DOMAIN),
        &name,
        "unreachable",
        std::time::Duration::from_secs(60),
        EmitterRetryKind::Infrastructure,
    );
    let held = runtime.teardown_cuts(&domain(DOMAIN), enforced);
    assert_eq!(held.list(), [cut(StopCutKind::EmitterUndelivered)]);
}

/// A record is finished once its source knows it is. While an acknowledgement is on its way to the
/// source, the domain holds its stop's drain open though nothing holds the record any more, and a
/// view taken before the acknowledgement set out differs from every later one.
#[nervix_primitives::test]
async fn an_acknowledgement_on_its_way_holds_the_drain_open_until_its_source_confirms_it() {
    use nervix_interconnect::domain_stop::{StopWaitEntry, StopWaitKind};

    let runtime = Runtime::default();
    let domain = domain(DOMAIN);
    let source = named::<IngestorName>("source");
    let (root, mut completion) = runtime
        .ingestor_ack_root_trackers(&domain, &source, Unit::SINGLE)
        .confirmed_root();

    // The record is still on its way through the graph. Whatever holds it shows it, so the root
    // adds nothing: a record a retry holds must not hold the stop.
    let unresolved = runtime.observe_stopping_domain(&domain);
    assert!(!unresolved.moving());
    assert!(unresolved.entries.is_empty());

    root.ack_success();
    let on_its_way = [StopWaitEntry {
        entity: None,
        kind: StopWaitKind::AcknowledgementOnTheWay,
        items: 1,
    }];
    let set_out = runtime.observe_stopping_domain(&domain);
    assert!(set_out.moving(), "the source has not confirmed the record");
    assert_eq!(set_out.entries, on_its_way);
    assert_ne!(
        set_out.motion, unresolved.motion,
        "an acknowledgement that sets out moves"
    );

    // The source learned the outcome and tells its transport, which has yet to answer.
    assert_eq!(
        completion.wait_for_progress().await,
        AckProgress::Complete(AckOutcome::Ack)
    );
    assert_eq!(
        runtime.observe_stopping_domain(&domain).entries,
        on_its_way,
        "the source knows the outcome, and its transport does not"
    );
    for enforced in [false, true] {
        let cuts = runtime.teardown_cuts(
            &domain,
            StopTeardown {
                start_version: 1,
                enforced,
            },
        );
        assert!(
            cuts.is_empty(),
            "the record was delivered, so nothing is cut"
        );
    }

    drop(completion);
    let confirmed = runtime.observe_stopping_domain(&domain);
    assert!(!confirmed.moving());
    assert!(confirmed.entries.is_empty());
    assert_eq!(
        confirmed.motion, set_out.motion,
        "the end of a confirmation is no motion of its own"
    );
}

/// A question about a stopping domain that looks in the very moment a count it waits on falls. No
/// question of a stop can look earlier.
struct LooksAsACountFalls {
    runtime: Runtime,
    domain: DomainName,
    views: blocking::Mutex<Vec<StopDrainStatus>>,
}

impl Wake for LooksAsACountFalls {
    fn wake(self: StdArc<Self>) {
        let view = self.runtime.observe_stopping_domain(&self.domain);
        self.views.lock().push(view);
    }
}

impl LooksAsACountFalls {
    /// What such a question of `domain`'s stop finds as `count` falls for the one row that
    /// `letting_go` makes its relay let go of.
    async fn finds(
        runtime: &Runtime,
        domain: &DomainName,
        count: &DrainCount,
        letting_go: impl Future<Output = ()>,
    ) -> Vec<StopWaitEntry> {
        let looking = StdArc::new(Self {
            runtime: runtime.clone(),
            domain: domain.clone(),
            views: blocking::Mutex::new(Vec::new()),
        });
        let waker = Waker::from(looking.clone());
        let held = count.observe();
        let mut let_go = std::pin::pin!(held.signal().notified());
        let registered = let_go.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(
            registered.is_pending(),
            "the relay has let go of no row yet"
        );

        letting_go.await;
        let mut views = std::mem::take(&mut *looking.views.lock());
        assert_eq!(views.len(), 1, "one look follows the one row that left");
        views.remove(0).entries
    }
}

/// The one acknowledgement of a row that a stop finds on its way to the row's source.
fn one_acknowledgement_on_its_way() -> [StopWaitEntry; 1] {
    [StopWaitEntry {
        entity: None,
        kind: StopWaitKind::AcknowledgementOnTheWay,
        items: 1,
    }]
}

/// The delivery of a row that another node forwarded holds a share of the row's acknowledgement, and
/// answers it before the relay lets go of the row. So a stop that finds the row gone from the relay
/// finds the answer on its way. Here a drop destroyed the reader the row was routed to, so nobody
/// but the delivery answers for it.
#[nervix_primitives::test]
async fn a_delivery_answers_for_its_row_before_the_relay_lets_go_of_it() {
    let runtime = Runtime::default();
    let domain = domain(DOMAIN);
    let relay = named::<RelayName>("received");
    let services = receiving_relay(&runtime, &domain, &relay);
    let dropped = test_reader("dropped");
    drop(services.fanout.register_reader(&dropped, AckMode::Attached));
    services.fanout.withdraw_dropped_reader(&dropped);
    let row = forwarded_row(&runtime, &domain, &relay, &dropped).await;

    let taking_in = async {
        runtime
            .receive_from_test(row)
            .await
            .expect("a row routed to a reader a drop destroyed counts as done");
    };
    let transit = services.fanout.transit().drain_count();
    assert_eq!(
        LooksAsACountFalls::finds(&runtime, &domain, transit, taking_in).await,
        one_acknowledgement_on_its_way(),
        "the relay let go of the row before the delivery answered for it"
    );
}

/// A row that its reader never takes is answered before the relay lets go of it, whether the reader
/// ended or a drop destroyed it. So a stop that finds the row gone from the relay finds the answer
/// on its way.
#[nervix_primitives::test]
async fn an_unread_row_is_answered_before_the_relay_lets_go_of_it() {
    for dropped in [false, true] {
        let runtime = Runtime::default();
        let domain = domain(DOMAIN);
        let relay = named::<RelayName>("received");
        let services = receiving_relay(&runtime, &domain, &relay);
        let node = test_reader("leaving");
        let reader = services.fanout.register_reader(&node, AckMode::Attached);
        let (acks, completion) = runtime
            .ingestor_ack_root_trackers(&domain, &named("source"), Unit::SINGLE)
            .confirmed_root();
        let row = valued_batch(None, 1, acks);
        runtime
            .ingest_stream_boundary_message(&domain, &relay, &services, &row)
            .await
            .expect("the relay has a free place");
        row.ack_success();

        let leaving = async {
            if dropped {
                services.fanout.withdraw_dropped_reader(&node);
            } else {
                drop(reader);
            }
        };
        assert_eq!(
            LooksAsACountFalls::finds(&runtime, &domain, services.shared().unread(), leaving).await,
            one_acknowledgement_on_its_way(),
            "the relay let go of the unread row before anybody answered for it"
        );
        drop(completion);
    }
}

/// An emitter whose batch has no undelivered record left still has to finish it. Until then it
/// holds the stop's drain open, and no ending counts a record of it.
#[nervix_primitives::test]
async fn an_emitter_holds_the_drain_open_until_it_finished_a_batch_of_delivered_records() {
    use nervix_interconnect::domain_stop::{StopWaitEntry, StopWaitKind};
    use nervix_models::EmitterName;

    use super::super::emitter_supervision::EmitterRetryKind;

    let runtime = Runtime::default();
    let name = named::<EmitterName>("published");
    let emitter = NodeRef::new(nervix_models::ModelKind::Emitter, name.clone());
    let counts = |held| {
        runtime.inner.emitter_buffers.insert(
            emitter_unit(&emitter, Unit::SINGLE),
            Arc::new(EmitterHeldMessages::counting(held, 0)),
        );
    };
    let teardown = |enforced| StopTeardown {
        start_version: 1,
        enforced,
    };

    counts(3);
    let view = runtime.observe_stopping_domain(&domain(DOMAIN));
    assert!(view.moving(), "the batch is not finished");
    assert_eq!(
        view.entries,
        [StopWaitEntry {
            entity: Some(emitter.clone()),
            kind: StopWaitKind::EmitterBuffer,
            items: 0,
        }]
    );
    for enforced in [false, true] {
        assert!(
            runtime
                .teardown_cuts(&domain(DOMAIN), teardown(enforced))
                .is_empty()
        );
    }

    // What a retry holds is no motion, so a retry with nothing undelivered is nothing to report.
    runtime.record_emitter_retry_with_backoff(
        &domain(DOMAIN),
        &name,
        "unreachable",
        std::time::Duration::from_secs(60),
        EmitterRetryKind::Infrastructure,
    );
    let view = runtime.observe_stopping_domain(&domain(DOMAIN));
    assert!(!view.moving());
    assert!(view.entries.is_empty());

    let runtime = Runtime::default();
    runtime.inner.emitter_buffers.insert(
        emitter_unit(&emitter, Unit::SINGLE),
        Arc::new(EmitterHeldMessages::default()),
    );
    assert!(
        !runtime.observe_stopping_domain(&domain(DOMAIN)).moving(),
        "an emitter that holds nothing is at rest"
    );
}

/// A stop's release step only requests force flushes while the node holds work in motion. Records
/// held by a retrying emitter are held work that a stopping domain's flush does not move, so an
/// already-quiet node holding only retrying emitter records starts no spurious force flush.
#[nervix_primitives::test]
async fn a_stop_release_question_requests_no_force_flush_for_retrying_emitter_records() {
    use nervix_interconnect::domain_stop::StopWaitKind;
    use nervix_models::EmitterName;
    use nervix_primitives::sync::watch;

    use super::super::emitter_supervision::EmitterRetryKind;

    let runtime = Runtime::default();
    let domain = domain(DOMAIN);
    let stopping = DomainStopping {
        began_at_revision: 1,
        operators: BTreeMap::from([(
            CommandExecutionReference::parse("operator-stop").expect("valid reference"),
            OperatorStopRequest {
                requested_at: Timestamp::from_unix_nanos(1),
                limit: None,
            },
        )]),
        licensing: None,
    };
    apply(
        &runtime,
        1,
        state(DomainStatus::Stopping, Some(DomainStop::Stopping(stopping))),
    )
    .await;

    let emitter_name = named::<EmitterName>("published");
    let emitter_node = NodeRef::new(nervix_models::ModelKind::Emitter, emitter_name.clone());
    let counters = runtime.node_quiesce_counters(&domain, emitter_node.clone());
    let mut flush = runtime.force_flush_participant(&domain, counters);
    if let Some(applying) = flush
        .pending_completion()
        .assured("the domain's flush coordinator stays open while the domain stops")
    {
        applying.complete();
    }

    let key = emitter_unit(&emitter_node, Unit::SINGLE);
    runtime
        .inner
        .emitter_buffers
        .insert(key.clone(), Arc::new(EmitterHeldMessages::counting(3, 3)));
    runtime.emitter_status(&key);
    runtime.record_emitter_retry_with_backoff(
        &domain,
        &emitter_name,
        "destination unavailable",
        Duration::from_secs(60),
        EmitterRetryKind::Infrastructure,
    );

    assert!(
        !runtime.domain_motion(&domain).holds_work(),
        "stopping-domain motion excludes records held by a retrying emitter"
    );

    let (announced, mut views) = watch::channel(None);
    let releasing = runtime.release_stopping_domain(&domain, |view| {
        announced.send_replace(Some(view));
    });
    let quiet = async {
        views
            .wait_for(|view| match view {
                Some(view) => {
                    !view.moving()
                        && view
                            .entries
                            .iter()
                            .any(|entry| entry.kind == StopWaitKind::EmitterRetry)
                }
                None => false,
            })
            .await
            .assured("the release question keeps its announcing sender");
    };
    nervix_primitives::select! {
        never = releasing => match never {},
        () = quiet => {}
    }

    assert!(
        flush
            .pending_completion()
            .assured("the domain's flush coordinator stays open while the domain stops")
            .is_none(),
        "a release question must not request a force flush when only retrying emitter records \
         remain"
    );

    // By contrast, buffered records without an active retry are in motion and do earn a flush.
    runtime.emitter_status(&key).clear();
    assert!(
        runtime.domain_motion(&domain).holds_work(),
        "non-retrying emitter buffers remain work in motion"
    );
    let (moving_tx, mut moving_rx) = watch::channel(None);
    let releasing_moving = runtime.release_stopping_domain(&domain, |view| {
        moving_tx.send_replace(Some(view));
    });
    let seen_moving = async {
        moving_rx
            .wait_for(|view| match view {
                Some(view) => view.moving(),
                None => false,
            })
            .await
            .assured("the release question keeps its announcing sender");
    };
    nervix_primitives::select! {
        never = releasing_moving => match never {},
        () = seen_moving => {}
    }
    let requested = flush
        .pending_completion()
        .assured("the domain's flush coordinator stays open while the domain stops");
    assert!(
        requested.is_some(),
        "a release question still requests a force flush while an emitter holds work in motion"
    );
    if let Some(completion) = requested {
        completion.complete();
    }

    // Confirming while work is still in motion must not start an orphaned confirming generation
    // that no settling step will wait on.
    let moving_confirm = runtime.confirm_stopping_domain(&domain, 1);
    assert!(moving_confirm.moving());
    assert!(
        flush
            .pending_completion()
            .assured("the domain's flush coordinator stays open while the domain stops")
            .is_none(),
        "confirming a moving node must not start an unsettled force-flush generation"
    );
}
