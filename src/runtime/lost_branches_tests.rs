//! What a unit of each kind of processor says about the branches its partition lost.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that a unit counts and reports a lost branch once, with what its kind kept of
//!   it, on a node that stayed up as well as on one that took the unit over, and that it says
//!   nothing about a branch the partition ended itself or that it kept nothing of.
//! - **Depends on.** The production supervisor of a processor unit over a partition table the test
//!   controls, the materialized template of each kind, and stand-ins for its running branches.
//! - **Must not know.** What a branch does with its input, or how it keeps its state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, time::Duration};

use futures_util::FutureExt as _;
use nervix_interconnect::BranchDecisionKind;
use nervix_models::{
    AckMode, CorrelationTimeoutAction, CorrelationTimeoutPolicy, CorrelatorMatchPolicy,
    InferencerExecutionMode, InferencerStateInitial, InferencerTensorDeclaration,
    InferencerTensorDimension, InferencerTensorElementType, InferencerTensorRepresentation,
    InferencerTensorSchema, InferencerWorkingMemory, ParseAsType, WasmProcessorLimits,
    WasmRejectedStatePolicy, WindowBound, WindowStateLimit,
};
use nervix_primitives::{
    sync::{CancellationToken, mpsc, oneshot, watch},
    time::timeout,
};
use nonzero_ext::nonzero;
use tracing::instrument::WithSubscriber as _;

use super::{branch_work::BranchWork, *};
use crate::{
    captured_logs::CapturedLogs,
    registry::{InferencerMessageInputPlan, InferencerStatePlan, InferencerStatePortPlan},
    runtime::{
        parametrizer_partition::recovered_table_start,
        planning::{
            ProcessorTemplateSettings, ProcessorUnitBinding,
            materialize_processor_instance_template,
        },
        processor_branch_task::{ProcessorNodeChannels, ProcessorUnitStart, run_processor_unit},
        test_fixtures::{
            OptionalTestField, construction, domain, expression, install_unpaced_test_domain,
            lost_branches_of, named, nonzero_capacity, publish_state_identity,
            schedule_parametrizer, string_branch_key, test_correlation_key_plan,
            test_inherited_key_plan, test_relay_boundary_services, test_schema,
        },
    },
};

/// How long a test waits for something that happens at once, so a regression that leaves it waiting
/// fails the test instead of hanging it.
const WAIT: Duration = Duration::from_secs(30);

/// How often the unit compares its branches with its partition's list without being told to.
const SCAN: Duration = Duration::from_millis(20);

/// What every report of lost branches says.
const REPORT: &str = "came back from an older copy";

/// The time every test branch last took input.
fn last_input() -> Timestamp {
    Timestamp::from_unix_nanos(1_000)
}

/// The time the partition's next owner took over.
fn takeover() -> Timestamp {
    Timestamp::from_unix_nanos(2_000)
}

fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).expect("a tenant forms a branch key")
}

/// One kind of processor.
struct Kind {
    kind: ModelKind,
    inputs: Vec<RelayName>,
    operation: ParametrizedProcessorOperationSpec,
    /// What a lost branch takes with it, as its report says it. Nothing for a kind that keeps
    /// nothing of a branch.
    lost: Option<&'static str>,
}

/// The one route of a test processor.
fn route(text: &str, flush_policy: Option<FlushPolicy>) -> ParametrizedProcessorOutputsSpec {
    ParametrizedProcessorOutputsSpec {
        routes: vec![ParametrizedProcessorOutputSpec {
            relay: named("results"),
            construction: construction(text),
            flush_policy,
        }],
    }
}

/// A dense tensor of two `F32` elements.
fn pair() -> InferencerTensorSchema {
    InferencerTensorSchema {
        representation: InferencerTensorRepresentation::Dense,
        element_type: InferencerTensorElementType::F32,
        dimensions: vec![InferencerTensorDimension::Fixed(nonzero!(2u32))],
    }
}

impl Kind {
    fn over_events(
        kind: ModelKind,
        operation: ParametrizedProcessorOperationSpec,
        lost: Option<&'static str>,
    ) -> Self {
        Self {
            kind,
            inputs: vec![named("events")],
            operation,
            lost,
        }
    }

    fn window() -> Self {
        Self::over_events(
            ModelKind::WindowProcessor,
            ParametrizedProcessorOperationSpec::WindowProcessor {
                output_routes: route("SET total = SUM(input.value)", None),
                width: WindowBound::of_messages(2),
                step: WindowBound::of_messages(2),
                state_limit: WindowStateLimit::Unbounded,
            },
            Some("the rows in their open windows"),
        )
    }

    fn deduplicator() -> Self {
        Self::over_events(
            ModelKind::Deduplicator,
            ParametrizedProcessorOperationSpec::Deduplicator {
                output_routes: route("INHERIT ALL", Some(FlushPolicy::Immediate)),
                deduplicate_on: test_inherited_key_plan("id", ParseAsType::I64),
                max_time: "1m".to_string(),
            },
            Some("the keys they remembered, so a row they had seen can pass once more"),
        )
    }

    fn reorderer() -> Self {
        Self::over_events(
            ModelKind::Reorderer,
            ParametrizedProcessorOperationSpec::Reorderer {
                output_routes: route("INHERIT ALL", Some(FlushPolicy::Immediate)),
                order_by: test_inherited_key_plan("value", ParseAsType::I64),
                max_time: "1m".to_string(),
            },
            Some("the rows they held, unless their source sends them again"),
        )
    }

    fn correlator() -> Self {
        let id = OptionalTestField {
            name: "id",
            ty: ParseAsType::I64,
            optional: false,
        };
        Self {
            kind: ModelKind::Correlator,
            inputs: vec![named("orders"), named("payments")],
            operation: ParametrizedProcessorOperationSpec::Correlator {
                output_routes: route("SET total = left.value", Some(FlushPolicy::Immediate)),
                left_relays: vec![named("orders")],
                right_relays: vec![named("payments")],
                correlate_by: test_correlation_key_plan("INHERIT id", "INHERIT id", &[id]),
                match_policy: CorrelatorMatchPolicy::Earliest,
                max_time: "1m".to_string(),
                timeout_policy: CorrelationTimeoutPolicy {
                    left: CorrelationTimeoutAction::Drop,
                    right: CorrelationTimeoutAction::Drop,
                },
            },
            lost: Some("the records they kept waiting, unless their source sends them again"),
        }
    }

    fn inferencer(state: Option<InferencerStatePlan>, lost: Option<&'static str>) -> Self {
        Self::over_events(
            ModelKind::Inferencer,
            ParametrizedProcessorOperationSpec::Inferencer {
                output_routes: route("SET score = score", Some(FlushPolicy::Immediate)),
                resource: named("score_model"),
                resource_version: 1,
                file: "models/score.onnx".to_string(),
                working_memory: InferencerWorkingMemory::Released,
                inputs: vec![InferencerMessageInputPlan {
                    tensor: "features".to_string(),
                    schema: pair(),
                    expression: expression("input.vector"),
                }],
                state,
                output_schema: vec![InferencerTensorDeclaration {
                    tensor: "score".to_string(),
                    schema: pair(),
                }],
                mode: InferencerExecutionMode::PerMessage,
            },
            lost,
        )
    }

    fn inferencer_with_state() -> Self {
        let state = InferencerStatePlan {
            bindings: vec![InferencerStatePortPlan {
                field: named("memory"),
                sensitive: false,
                input: "memory_in".to_string(),
                output: "memory_out".to_string(),
                schema: pair(),
                elements: 2,
                initial: InferencerStateInitial::Zeros,
            }],
            bytes_per_branch: 8,
        };
        Self::inferencer(
            Some(state),
            Some("the state their model carried from message to message"),
        )
    }

    fn inferencer_without_state() -> Self {
        Self::inferencer(None, None)
    }

    fn wasm() -> Self {
        Self::over_events(
            ModelKind::WasmProcessor,
            ParametrizedProcessorOperationSpec::WasmProcessor {
                output_routes: route("SET total = value", None),
                resource: named("event_transform"),
                resource_version: 1,
                file: "processors/transform.wasm".to_string(),
                limits: WasmProcessorLimits {
                    max_fuel: nonzero!(1_000_000u64),
                    max_memory_bytes: nonzero!(1_048_576u64),
                    max_table_elements: 4_096,
                },
                rejected_state_policy: WasmRejectedStatePolicy::Preserve,
            },
            Some("the state their guest kept"),
        )
    }

    fn junction() -> Self {
        Self::over_events(
            ModelKind::Junction,
            ParametrizedProcessorOperationSpec::Junction {
                output_routes: route("INHERIT ALL", Some(FlushPolicy::Immediate)),
            },
            None,
        )
    }

    /// Every kind, the ones that keep something of a branch first.
    fn all() -> [Self; 8] {
        [
            Self::window(),
            Self::deduplicator(),
            Self::reorderer(),
            Self::correlator(),
            Self::inferencer_with_state(),
            Self::wasm(),
            Self::inferencer_without_state(),
            Self::junction(),
        ]
    }

    /// The template of a unit of this kind, whose branches the parametrizer `by_tenant` decides.
    fn template(&self) -> BranchTemplate {
        let vector = ParseAsType::Array {
            element: Box::new(ParseAsType::F32),
            len: nonzero!(2u32),
        };
        let events = test_schema(&[
            ("id", ParseAsType::I64),
            ("value", ParseAsType::I64),
            ("vector", vector),
        ]);
        let results = named::<RelayName>("results");
        let mut schemas = HashMap::default();
        for input in &self.inputs {
            schemas.insert(input.clone(), events.clone());
        }
        schemas.insert(results.clone(), test_schema(&[("total", ParseAsType::I64)]));
        let mut services = HashMap::default();
        services.insert(results, test_relay_boundary_services());
        let node = ParametrizedProcessorNodeSpec {
            spec: ParametrizedProcessorSpec {
                kind: self.kind,
                processor: named("processed"),
                input_relays: self.inputs.clone(),
                input_collect_policies: HashMap::default(),
                mode: AckMode::Attached,
                from_where: HashMap::default(),
                filter_where: None,
                materialized_state: Vec::new(),
                operation: self.operation.clone(),
            },
            branch_policy: None,
            binding: Default::default(),
        };
        let mut template = materialize_processor_instance_template(
            &node,
            ProcessorUnitBinding {
                unit: Unit::SINGLE,
                revision: &ProcessorUnitRevision::Stateless,
                branch_share: None,
            },
            &schemas,
            &services,
            None,
            ProcessorTemplateSettings {
                vm: nervix_vm::VmSettings::default(),
                immediate_flush_minimum: Duration::ZERO,
            },
        )
        .expect("the test processor materializes");
        template.parametrizer = Some(named("by_tenant"));
        template
    }
}

/// A running branch that only waits until it is told to stop.
struct StandIn {
    branch: ProcessorBranchTask,
    told_to_stop: oneshot::Receiver<()>,
}

impl StandIn {
    /// A stand-in for the branch that `work` counts.
    fn of(work: Option<BranchWork>) -> Self {
        let (input, input_rx) = mpsc::channel(1);
        let (commands, mut command_rx) = mpsc::channel(1);
        let (stopping, told_to_stop) = oneshot::channel();
        let task = nervix_primitives::task::spawn(async move {
            let _input = input_rx;
            let Some(command) = command_rx.recv().await else {
                return;
            };
            let ProcessorBranchCommand::Stop(_) = command else {
                panic!("a test branch is only ever told to stop");
            };
            stopping
                .send(())
                .means_peer_left("test observer of a branch's stop");
        });
        let branch = ProcessorBranchTask {
            input,
            commands,
            delivery_lifetime: CancellationToken::new(),
            task: nervix_primitives::sync::blocking::Mutex::new(Some(AbortOnDropHandle::new(task))),
            work,
            continued_copy: None,
            wasm_generation: None,
            claimed: None,
            rest_tx: None,
            claim_rest: None,
            claimed_copy: None,
        };
        Self {
            branch,
            told_to_stop,
        }
    }
}

/// Waits until the unit tells the branch behind `told_to_stop` to stop.
async fn until_ended(told_to_stop: oneshot::Receiver<()>) {
    timeout(WAIT, told_to_stop)
        .await
        .expect("a unit ends a branch that its partition's list does not name")
        .expect("a branch says that it was told to stop");
}

/// What became of the unit's node when the partition's owner was lost.
#[derive(Clone, Copy)]
enum UnitsNode {
    /// It stayed up, and the unit ran on with every branch the lost owner had named.
    StayedUp,
    /// It took the unit over, with the branches whose state it had copies of.
    TookOver,
}

/// What a unit said about the branches it lost.
struct Said {
    counted: Option<u64>,
    reports: Vec<String>,
}

impl Said {
    /// Asserts that the unit counted and reported one lost branch with what `kind` kept of it, or
    /// that it said nothing if `kind` keeps nothing of a branch.
    fn assert_one_lost_branch_of(&self, kind: &Kind) {
        let name = kind.kind.as_str();
        let Self { counted, reports } = self;
        let Some(lost) = kind.lost else {
            assert_eq!(*counted, None, "this {name} keeps nothing of a branch");
            assert!(
                reports.is_empty(),
                "this {name} keeps nothing of a branch, found {reports:?}"
            );
            return;
        };
        assert_eq!(*counted, Some(1), "the {name} lost one branch");
        let [report] = reports.as_slice() else {
            panic!("the {name} reports its lost branch once, found {reports:?}");
        };
        for said in [
            format!("kind=\"{name}\" processor=\"processed\""),
            format!("branches=1 lost=\"{lost}\""),
        ] {
            assert!(
                report.contains(&said),
                "the {name} reports {said}, found {report}"
            );
        }
    }
}

/// Runs a unit of `kind` while its partition gets a new owner, and returns what the unit said about
/// its lost branches by the time it stopped.
///
/// The new owner goes on from a copy of the list that names the branches of `acme` and `carol`. It
/// has ended the one of `carol` when its list reaches the unit's node. The branch of `beta` began
/// after the copy was made, so nobody but that node knows of it any more. A node that stayed up has
/// also seen the lost owner end the branch of `delta`.
async fn lose_the_branch_of_beta(kind: &Kind, units_node: UnitsNode) -> Said {
    let template = kind.template();
    let node = template.owner.node.clone();
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    schedule_parametrizer(&runtime, &domain);
    publish_state_identity(
        &runtime,
        &domain,
        node.kind,
        ModelName::from(&node.identifier),
    );
    let by_tenant = named::<ParametrizerName>("by_tenant");
    let follow = |owner: &str| {
        let owner = named(owner);
        runtime.install_test_branch_partition_without_table(
            &domain,
            &by_tenant,
            Unit::SINGLE,
            owner,
        )
    };

    let mut partition = follow("node-2");
    let mut branches = vec![("acme", 1), ("carol", 2), ("beta", 3)];
    if let UnitsNode::StayedUp = units_node {
        branches.push(("delta", 4));
        let mut named_branches = Vec::new();
        for (name, incarnation) in &branches {
            named_branches.push((tenant(name), *incarnation));
        }
        partition.replace(4, named_branches);
    }
    let mut parts = ProcessorParts::new(&runtime, &domain, &template);
    let mut told_to_stop = BTreeMap::new();
    for (name, incarnation) in branches {
        let key = tenant(name);
        let work = runtime.branch_work_of_part(&domain, &by_tenant, &key, incarnation);
        let stand_in = StandIn::of(work);
        let slot = ProcessorBranchSlot::Live(Box::new(stand_in.branch));
        parts.restored(Some(key), last_input(), incarnation, slot);
        told_to_stop.insert(name, stand_in.told_to_stop);
    }

    let input = RelayBroadcast::with_capacity(nonzero_capacity(1));
    let mut inputs = Vec::new();
    for relay in &kind.inputs {
        inputs.push((relay.clone(), RelayRuntimeFanIn::new(input.new_receiver())));
    }
    let (shutdown, shutdown_rx) = watch::channel(false);
    let (_commands, commands) = mpsc::channel(1);
    let (_reads, reads) = mpsc::channel(1);
    let (_course, course) = watch::channel(UnitCourse::RunsOn);
    let (_tenure, tenure) = watch::channel(UnitTenure::Stays);
    let (restore, _restored) = watch::channel(UnitRestore::Pending);
    let mut context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
    context.course = course;
    context.tenure = tenure;
    let logs = CapturedLogs::default();
    let unit = nervix_primitives::task::spawn(
        run_processor_unit(
            context,
            ProcessorUnitStart { template, parts },
            inputs,
            shutdown_rx,
            ProcessorNodeChannels {
                commands,
                reads,
                claim_reports: None,
                restore,
            },
            Vec::new(),
            SCAN,
        )
        .with_subscriber(logs.subscriber()),
    );

    if let Some(delta) = told_to_stop.remove("delta") {
        partition.publish(5, [(tenant("delta"), 4, BranchDecisionKind::Remove)]);
        until_ended(delta).await;
        partition = follow("node-3");
    }
    let start = recovered_table_start(2, takeover());
    partition.replace_recovered(start, 2, [(tenant("acme"), 1)]);
    for name in ["carol", "beta"] {
        let branch = told_to_stop
            .remove(name)
            .expect("the unit holds the branch of every tenant");
        until_ended(branch).await;
    }
    let acme = told_to_stop
        .remove("acme")
        .expect("the unit holds the branch of every tenant");
    assert!(
        acme.now_or_never().is_none(),
        "a branch that the new owner's list names goes on"
    );

    shutdown.send_replace(true);
    timeout(WAIT, unit)
        .await
        .expect("a unit that is told to stop ends")
        .expect("the unit runs to its end");
    let mut reports = Vec::new();
    for line in logs.contents().lines() {
        if line.contains(REPORT) {
            reports.push(line.to_string());
        }
    }
    Said {
        counted: lost_branches_of(&runtime, &node),
        reports,
    }
}

/// A node that stays up holds every branch of its unit in memory, and learns from the next owner's
/// list alone that some of them are gone.
#[nervix_primitives::test]
async fn a_unit_that_ran_on_reports_what_it_kept_of_a_lost_branch() {
    for kind in Kind::all() {
        let said = lose_the_branch_of_beta(&kind, UnitsNode::StayedUp).await;
        said.assert_one_lost_branch_of(&kind);
    }
}

/// A node that takes a unit over goes on from the copies it has of each branch's state. One of them
/// can be of a branch that the older copy of the list does not name.
#[nervix_primitives::test]
async fn a_unit_that_was_taken_over_reports_what_it_kept_of_a_lost_branch() {
    for kind in Kind::all() {
        let said = lose_the_branch_of_beta(&kind, UnitsNode::TookOver).await;
        said.assert_one_lost_branch_of(&kind);
    }
}
