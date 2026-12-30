//! The memory a change is planned to hold, as an impact report lists it.
//!
//! Layer: edges.
//!
//! - **Owns.** Which of a report's assessments the chosen scope shows, and how its servers and
//!   graph nodes are listed.
//! - **Depends on.** The report vocabulary, with the words it has for a memory plan, and the
//!   inspector's scope.
//! - **Must not know.** How a graph is planned, or where a server's room was read.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use leptos::prelude::*;
use nervix_models::{
    MemoryAssessment, NodeMemoryPlanText, TransactionImpactReport, TransactionOperationRange,
};

use super::ScopeSelection;

/// What one server is planned to hold beside its room.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ListedServer {
    name: String,
    line: String,
    /// Whether the server lacks the room for it.
    short: bool,
}

/// The plan of one graph node.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ListedNode {
    kind: &'static str,
    name: String,
    text: NodeMemoryPlanText,
}

/// The memory plan of one scope of a report.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ListedPlan {
    heading: String,
    servers: Vec<ListedServer>,
    /// The parametrizers with more partitions than branches, in words.
    crowded: Vec<String>,
    nodes: Vec<ListedNode>,
}

impl ListedPlan {
    /// The plan `scope` shows of `report`, when it plans memory for anything. A step is planned
    /// together with the steps before it, which the heading says.
    fn of(report: &TransactionImpactReport, scope: ScopeSelection) -> Option<Self> {
        let (heading, assessment) = match scope {
            ScopeSelection::Transaction => ("Memory plan".to_string(), report.memory()?),
            ScopeSelection::Step(step) => Self::up_to(report, step)?,
            ScopeSelection::Operation(number) => {
                let operation = report.operations().get(number.index())?;
                Self::up_to(report, operation.execution_step)?
            }
        };
        if assessment.plans_nothing() {
            return None;
        }
        let mut servers = Vec::new();
        for assessed in assessment.on_servers() {
            servers.push(ListedServer {
                name: assessed.server.to_string(),
                line: assessed.to_string(),
                short: assessed.short_by().is_some(),
            });
        }
        let mut nodes = Vec::new();
        for assessed in &assessment.nodes {
            let node = assessed.plan.node();
            nodes.push(ListedNode {
                kind: node.kind.keyword_phrase(),
                name: node.identifier.to_string(),
                text: assessed.text(),
            });
        }
        Some(Self {
            heading,
            servers,
            crowded: assessment.crowded.iter().map(ToString::to_string).collect(),
            nodes,
        })
    }

    /// The assessment of `step` and its heading.
    fn up_to(
        report: &TransactionImpactReport,
        step: TransactionOperationRange,
    ) -> Option<(String, &MemoryAssessment)> {
        let assessment = report
            .execution_steps()
            .iter()
            .find(|current| current.operations() == step)?
            .memory()?;
        let heading = format!(
            "Memory plan up to execution step {}–{}",
            step.first(),
            step.last()
        );
        Some((heading, assessment))
    }
}

/// Lists the memory plan of the chosen scope: every server with what is planned for it, then every
/// graph node, which opens to show how its figure comes about. A scope that plans no memory shows
/// nothing.
#[component]
pub(super) fn MemoryPlanView(
    report: Signal<Option<TransactionImpactReport>>,
    scope: RwSignal<ScopeSelection>,
) -> impl IntoView {
    let plan = Memo::new(move |_| {
        report.with(|report| {
            let report = report.as_ref()?;
            ListedPlan::of(report, scope.get())
        })
    });
    let heading = move || match plan.get() {
        Some(plan) => plan.heading,
        None => String::new(),
    };
    let servers = move || match plan.get() {
        Some(plan) => plan.servers,
        None => Vec::new(),
    };
    let crowded = move || match plan.get() {
        Some(plan) => plan.crowded,
        None => Vec::new(),
    };
    let nodes = move || match plan.get() {
        Some(plan) => plan.nodes,
        None => Vec::new(),
    };
    view! {
        <Show when=move || plan.with(Option::is_some) fallback=|| ()>
            <details class="inspector-memory" open=true>
                <summary>{heading}</summary>
                <For each=servers key=|server| server.clone() children=|server| view! {
                    <p class="inspector-memory-server" class:short=server.short data-server=server.name>
                        {server.line}
                    </p>
                } />
                <For each=crowded key=|line| line.clone() children=|line| view! {
                    <p class="inspector-memory-crowded">{line}</p>
                } />
                <For each=nodes key=|node| node.clone() children=|node| {
                    let details = node
                        .text
                        .details
                        .into_iter()
                        .map(|detail| view! { <li>{detail}</li> })
                        .collect_view();
                    view! {
                        <details class="inspector-memory-node" data-kind=node.kind data-name=node.name>
                            <summary>{node.text.figure}</summary>
                            <ul>{details}</ul>
                        </details>
                    }
                } />
            </details>
        </Show>
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        ActualExecutionStepImpact, AssessedNode, ClusterNodeName, CrowdedParametrizer, DomainName,
        ExecutionStepImpactReport, HeldPer, HoldingLimit, ImpactEffects, ImpactPlanningBasis,
        ImpactReportCompleteness, MemoryRoom, MemoryRoomBound, ModelKind, ModelName,
        NodeMemoryPlan, NodeMemoryPlanParts, NodeRef, OperationImpactReport, ParametrizerName,
        PauseRequirement, PlannedExecutionStepImpact, PlannedHolding, PlannedHoldingKind,
        PlannedServerRoom, PlannedUnitRange, PlannedUnitRun, PlannedUnits, RelayName,
        RunningCopies, TransactionOperation, TransactionOperationNumber, TransactionPosition,
        UnitsOnServer,
    };

    use super::*;

    const MIB: u64 = 1 << 20;

    fn server() -> ClusterNodeName {
        ClusterNodeName::parse("node-1").assured("the test server's name is valid")
    }

    fn junction(name: &str) -> NodeRef {
        let name = ModelName::parse(name).assured("the test junctions' names are valid");
        NodeRef::new(ModelKind::Junction, name)
    }

    /// A junction that sends batches of up to `mebibytes` from the one server.
    fn sends(name: &str, mebibytes: u64) -> AssessedNode {
        let one = std::num::NonZeroU64::MIN;
        let bytes = mebibytes
            .checked_mul(MIB)
            .assured("the test batches are a few mebibytes");
        let plan = NodeMemoryPlan::new(NodeMemoryPlanParts {
            node: junction(name),
            request: None,
            copies: RunningCopies {
                parametrizers: BTreeSet::new(),
                outside_branches: true,
            },
            holdings: vec![PlannedHolding {
                kind: PlannedHoldingKind::RouteOutput {
                    relay: RelayName::parse("sent").assured("the test relay's name is valid"),
                    buffers: one,
                },
                per: HeldPer::Unit,
                limit: HoldingLimit::Bytes(bytes),
            }],
            units: PlannedUnits::Scheduled {
                runs: vec![PlannedUnitRun {
                    range: PlannedUnitRange::Single,
                    branches: BTreeMap::new(),
                    partitions: BTreeMap::new(),
                    servers: BTreeMap::from([(
                        server(),
                        UnitsOnServer {
                            units: one,
                            added: 1,
                        },
                    )]),
                }],
            },
        })
        .assured("the test plan has one unit on one server");
        AssessedNode {
            plan,
            elsewhere: BTreeMap::new(),
        }
    }

    /// What `nodes` come to on a server with room for 4 MiB.
    fn assessed(nodes: Vec<AssessedNode>) -> MemoryAssessment {
        let room = MemoryRoom {
            bytes: 4 * MIB,
            bound: MemoryRoomBound::Data,
            missing: Vec::new(),
        };
        MemoryAssessment {
            nodes,
            servers: BTreeMap::from([(server(), PlannedServerRoom::Read(room))]),
            crowded: Vec::new(),
        }
    }

    fn number(index: usize) -> TransactionOperationNumber {
        TransactionOperationNumber::from_index(index)
            .assured("the test transactions have a few operations")
    }

    fn step(index: usize) -> TransactionOperationRange {
        TransactionOperationRange::new(number(index), number(index))
            .assured("a range of one operation is valid")
    }

    /// A transaction with one step for each of these assessments.
    fn report(assessments: Vec<Option<MemoryAssessment>>) -> TransactionImpactReport {
        let domain = DomainName::parse("shop").assured("the test domain's name is valid");
        let mut operations = Vec::new();
        let mut steps = Vec::new();
        for (index, assessment) in assessments.into_iter().enumerate() {
            operations.push(OperationImpactReport {
                number: number(index),
                operation: TransactionOperation::CreateConfiguration {
                    domain: domain.clone(),
                    node: junction(&format!("junction_{index}")),
                },
                execution_step: step(index),
                completeness: ImpactReportCompleteness::Complete,
                reasons: Vec::new(),
                contribution: ImpactEffects::default(),
            });
            let execution = ExecutionStepImpactReport::new(
                step(index),
                PlannedExecutionStepImpact {
                    completeness: ImpactReportCompleteness::Complete,
                    pause: PauseRequirement::NoPause,
                    effects: ImpactEffects::default(),
                },
                ActualExecutionStepImpact::unattempted(),
            );
            steps.push(execution.with_memory(assessment));
        }
        TransactionImpactReport::new(
            domain,
            TransactionPosition::new(operations.len()),
            ImpactPlanningBasis::new([7; 32]),
            ImpactReportCompleteness::Complete,
            operations,
            steps,
        )
        .assured("each test operation belongs to the step of its own number")
    }

    #[test]
    fn a_transaction_lists_its_servers_and_how_each_figure_comes_about() {
        let mut assessment = assessed(vec![sends("enrich", 3), sends("score", 2)]);
        assessment.crowded.push(CrowdedParametrizer {
            parametrizer: ParametrizerName::parse("by_tenant")
                .assured("the test parametrizer's name is valid"),
            partitions: std::num::NonZeroU16::new(5).assured("five partitions are some"),
            max_branches: std::num::NonZeroU64::new(3).assured("three branches are some"),
        });
        let plan = ListedPlan::of(&report(vec![Some(assessment)]), ScopeSelection::Transaction)
            .assured("the change plans memory for two junctions");

        assert_eq!(plan.heading, "Memory plan");
        assert_eq!(
            plan.servers,
            [ListedServer {
                name: "node-1".to_string(),
                line: "server node-1: planned 5MiB, room 4MiB limited by data, short by 1MiB"
                    .to_string(),
                short: true,
            }]
        );
        assert_eq!(
            plan.crowded,
            [
                "parametrizer by_tenant has 5 partitions but MAX BRANCHES 3; each partition holds \
                 at least one branch, so it can hold 5"
            ]
        );
        let [enrich, score] = plan.nodes.as_slice() else {
            panic!("the change plans two junctions: {plan:?}");
        };
        assert_eq!(enrich.kind, "JUNCTION");
        assert_eq!(enrich.name, "enrich");
        assert_eq!(
            enrich.text.figure,
            "junction enrich: planned 3MiB, the most it can hold"
        );
        assert_eq!(
            enrich.text.details,
            [
                "once, output to sent: 3MiB",
                "its one unit: planned 3MiB, on node-1",
            ]
        );
        assert_eq!(score.name, "score");
    }

    #[test]
    fn a_step_shows_its_own_plan_and_an_operation_that_of_its_step() {
        let report = report(vec![
            Some(assessed(vec![sends("enrich", 3)])),
            Some(assessed(vec![sends("enrich", 3), sends("score", 2)])),
            None,
        ]);
        let first = ListedPlan::of(&report, ScopeSelection::Step(step(0)))
            .assured("the first step plans a junction");
        assert_eq!(first.heading, "Memory plan up to execution step 1–1");
        assert_eq!(first.nodes.len(), 1);
        assert!(!first.servers[0].short, "3 MiB fit into 4 MiB");

        let second = ListedPlan::of(&report, ScopeSelection::Operation(number(1)))
            .assured("the second operation's step plans another junction");
        assert_eq!(second.heading, "Memory plan up to execution step 2–2");
        assert_eq!(second.nodes.len(), 2);
        assert!(second.servers[0].short, "5 MiB do not fit into 4 MiB");

        assert_eq!(
            ListedPlan::of(&report, ScopeSelection::Step(step(2))),
            None,
            "a step that plans no memory lists nothing"
        );
        assert_eq!(
            ListedPlan::of(&report, ScopeSelection::Transaction)
                .assured("the transaction keeps the plan of its last step that has one")
                .nodes,
            second.nodes
        );
    }

    #[test]
    fn a_change_that_plans_no_memory_lists_nothing() {
        for scope in [
            ScopeSelection::Transaction,
            ScopeSelection::Step(step(0)),
            ScopeSelection::Step(step(4)),
            ScopeSelection::Operation(number(0)),
            ScopeSelection::Operation(number(4)),
        ] {
            assert_eq!(
                ListedPlan::of(&report(vec![Some(assessed(Vec::new()))]), scope),
                None
            );
            assert_eq!(ListedPlan::of(&report(vec![None]), scope), None);
        }
    }

    #[test]
    fn the_view_follows_the_scope_and_marks_a_server_that_is_short() {
        crate::initialize_test_executor();
        Owner::new().with(|| {
            let shown = report(vec![
                Some(assessed(vec![sends("enrich", 3)])),
                Some(assessed(vec![sends("enrich", 3), sends("score", 2)])),
            ]);
            let render = |scope: ScopeSelection| {
                let shown = shown.clone();
                let props = MemoryPlanViewProps::builder()
                    .report(Signal::derive(move || Some(shown.clone())))
                    .scope(RwSignal::new(scope))
                    .build();
                let view = MemoryPlanView(props);
                any_spawner::Executor::poll_local();
                view.to_html()
            };

            let whole = render(ScopeSelection::Transaction);
            assert!(whole.contains("Memory plan"), "{whole}");
            assert!(whole.contains("inspector-memory-server short"), "{whole}");
            assert!(whole.contains("short by 1MiB"), "{whole}");
            assert!(whole.contains("data-name=\"score\""), "{whole}");

            let first = render(ScopeSelection::Step(step(0)));
            assert!(first.contains("up to execution step 1–1"), "{first}");
            assert!(!first.contains("inspector-memory-server short"), "{first}");
            assert!(first.contains("data-name=\"enrich\""), "{first}");
            assert!(!first.contains("data-name=\"score\""), "{first}");
        });
    }
}
