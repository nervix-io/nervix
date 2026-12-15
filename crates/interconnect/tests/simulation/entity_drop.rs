//! A drop's report question over the production drain exchange while one of three nodes is
//! partitioned from the coordinator across the drop: the late node holds the question until it
//! applies the drop, the partition ends the exchange, and the coordinator asks the same question
//! again over the repaired link and collects what the node discarded once it applied the drop.
//!
//! Layer: test harness outside the product layer order.
//! - **Owns.** One coordinator and two nodes exchanging the production drain exchange's drop report
//!   question and answer, a partition on the late node's link, and the reports the coordinator
//!   collects.
//! - **Depends on.** The authenticated transport fixture, the production drain exchange's frames
//!   and the coordination identity of the drop's coordinator.
//! - **Must not know.** Raft, the server's coordinator and its exchange bookkeeping, or how a node
//!   destroys an entity.

use futures_util::stream;
use nervix_interconnect::{
    ChargedItem, DrainExchange, DrainProgress, DrainQuestion, DrainStatus, DrainUpdate, DrainWatch,
    DuplexReceiver, DuplexResponses, RelayMessagePosition, StreamHandlerError,
    entity_drop::{DropReportAnswer, DropReportRequest, DroppedRelayMessages, NodeDropReport},
};
use nervix_models::{CoordinationIdentity, DiscardedWork, DiscardedWorkKind};

use super::*;

const COORDINATOR: &str = "coordinator";
const PROMPT: &str = "prompt";
const LATE: &str = "late";
/// How long one host waits for another to reach a stage. A repaired partition can take most of
/// the liveness recovery budget before the transport carries exchanges again, so a stage wait
/// spans it.
const STAGE_DEADLINE: Duration = Duration::from_secs(75);
/// How long the observer waits for every host to finish, within the fault configuration's 85
/// simulated seconds.
const RUN_DEADLINE: Duration = Duration::from_secs(80);
/// The runtime revision that published the drop.
const DROP_REVISION: u64 = 9;
/// How long the coordinator watches a held question for an answer the late node must not give
/// before it applied the drop.
const HELD_WINDOW: Duration = Duration::from_millis(500);

/// What the coordinator lets the late node do next.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum CoordinatorRequest {
    Nothing,
    /// The coordinator saw the repaired link hold the question unanswered; the late node applies
    /// the drop.
    ApplyDrop,
}

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("fixture node names are valid")
}

fn domain() -> DomainName {
    DomainName::parse("dropping").assured("the fixture domain name is valid")
}

fn live() -> BTreeSet<ClusterNodeName> {
    BTreeSet::from([node(COORDINATOR), node(PROMPT), node(LATE)])
}

fn discarded(kind: ModelKind, name: &str, work: DiscardedWorkKind, items: u64) -> DiscardedWork {
    DiscardedWork {
        entity_kind: kind,
        entity: ModelName::parse(name).assured("fixture entity names are valid"),
        kind: work,
        items,
    }
}

fn prompt_report() -> NodeDropReport {
    NodeDropReport {
        counts: vec![discarded(
            ModelKind::Reorderer,
            "ordered",
            DiscardedWorkKind::HeldRows,
            2,
        )],
        ..NodeDropReport::default()
    }
}

fn late_report() -> NodeDropReport {
    NodeDropReport {
        counts: vec![discarded(
            ModelKind::Emitter,
            "published",
            DiscardedWorkKind::UndeliveredRecords,
            5,
        )],
        relay_messages: vec![DroppedRelayMessages {
            relay: ModelName::parse("outgoing").assured("the relay name is valid"),
            spans: vec![
                RelayMessagePosition::new([1; 16], 12)
                    .span(3)
                    .assured("the test range fits"),
            ],
        }],
    }
}

/// Answers liveness probes, so a peer can tell when a repaired link carries requests again.
fn answer_liveness(transport: &Transport) {
    transport
        .register_handler::<LivenessRequest, _, _>(|context, _| async move {
            LivenessResponse {
                peer: context.peer_node_id().clone(),
            }
        })
        .assured("the fixture registers its liveness handler once");
}

/// Waits until `signal` has come at least as far as `expected`.
async fn wait_until<T>(signal: &mut watch::Receiver<T>, expected: T)
where
    T: Copy + PartialOrd,
{
    nervix_primitives::time::timeout(STAGE_DEADLINE, async {
        while *signal.borrow_and_update() < expected {
            nervix_primitives::task::consume_budget().await;
            signal.changed().await.assured("fixture hosts remain alive");
        }
    })
    .await
    .assured("the peer reaches the expected stage within the simulated deadline");
}

fn question(coordination: &CoordinationIdentity) -> DrainQuestion {
    DrainQuestion::Watch(DrainWatch::DropReport(DropReportRequest {
        coordination: coordination.clone(),
        domain: domain(),
        revision: DROP_REVISION,
        through_revision: Some(DROP_REVISION),
    }))
}

/// The answer a node gives the drop report question.
fn reported(coordination: &CoordinationIdentity, report: NodeDropReport) -> DrainProgress {
    DrainProgress {
        coordination: coordination.clone(),
        update: DrainUpdate::Answered(Ok(DrainStatus::DropReport(DropReportAnswer::Reported(
            report,
        )))),
    }
}

/// Serves the drain exchange of a node that answers each drop report question once `applied`
/// says it applied the drop, with `report`.
fn serve_drop_reports(
    transport: &Transport,
    applied: watch::Receiver<bool>,
    report: fn() -> NodeDropReport,
) {
    transport
        .register_duplex_handler::<DrainExchange, _, _>(move |context, _, items| {
            assert_eq!(context.peer_node_id(), &node(COORDINATOR));
            let applied = applied.clone();
            async move {
                Ok(DuplexResponses::new(stream::unfold(
                    (items, applied),
                    move |(mut items, mut applied)| async move {
                        let request = match items.next().await {
                            Ok(Some(ChargedItem {
                                item: DrainQuestion::Watch(DrainWatch::DropReport(request)),
                                charge: _,
                            })) => request,
                            Ok(Some(_)) => {
                                return Some((
                                    Err(error_stack::Report::new(StreamHandlerError::new(
                                        "the fixture answers only drop report questions",
                                    ))),
                                    (items, applied),
                                ));
                            }
                            Ok(None) | Err(_) => return None,
                        };
                        assert_eq!(request.coordination.coordinator(), &node(COORDINATOR));
                        assert_eq!(request.domain, domain());
                        assert_eq!(request.revision, DROP_REVISION);
                        assert_eq!(request.through_revision, Some(DROP_REVISION));
                        // The node holds the question until it applied the drop.
                        wait_until(&mut applied, true).await;
                        let answer = reported(&request.coordination, report());
                        Some((Ok(answer), (items, applied)))
                    },
                )))
            }
        })
        .assured("the fixture registers its drain exchange handler once");
}

/// The next frame of an exchange, within a stage's deadline.
async fn next_answer(
    answers: &mut DuplexReceiver<DrainExchange>,
) -> Result<Option<DrainProgress>, error_stack::Report<RequestError>> {
    nervix_primitives::time::timeout(STAGE_DEADLINE, answers.next())
        .await
        .assured("the exchange ends or answers within the simulated stage deadline")
}

#[test]
fn a_held_drop_report_question_is_answered_over_the_repaired_link_once_its_node_applied_the_drop() {
    Scenario {
        name: "a held drop report question is answered over the repaired link once its node \
               applied the drop",
        fault_plan: "partition the late node from the coordinator while it holds a drop report \
                     question and repair; the prompt node answers at once, the partition ends the \
                     late node's exchange, and the same question asked again over the repaired \
                     link is answered only once the late node applied the drop",
        seeds: &[171, 173],
    }
    .check(fault_config, drop_with_a_partitioned_node);
}

fn drop_with_a_partitioned_node(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let coordinator_credentials = authority.issue(COORDINATOR);
    let prompt_credentials = authority.issue(PROMPT);
    let late_credentials = authority.issue(LATE);
    let (coordinator_ready, coordinator_ready_rx) = watch::channel(false);
    let (prompt_ready, prompt_ready_rx) = watch::channel(false);
    let (late_ready, late_ready_rx) = watch::channel(false);
    let (request, request_rx) = watch::channel(CoordinatorRequest::Nothing);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let coordinator_finished = finished.clone();
        let coordinator_trace = trace.clone();
        simulation.host(COORDINATOR, move || {
            let credentials = coordinator_credentials.clone();
            let ready = coordinator_ready.clone();
            let mut prompt_ready = prompt_ready_rx.clone();
            let mut late_ready = late_ready_rx.clone();
            let request = request.clone();
            let done = done.clone();
            let finished = coordinator_finished.clone();
            let trace = coordinator_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let transport = bind(COORDINATOR, credentials, seed).await;
                    answer_liveness(&transport);
                    transport.replace_live_nodes(&live());
                    ready.send_replace(true);
                    wait_for(&mut prompt_ready).await;
                    wait_for(&mut late_ready).await;
                    register_peer(&transport, PROMPT).await;
                    register_peer(&transport, LATE).await;
                    let prompt = node(PROMPT);
                    let late = node(LATE);
                    wait_for_connection(&transport, &prompt).await;
                    wait_for_connection(&transport, &late).await;
                    let coordination = transport
                        .next_coordination_identity()
                        .assured("the fixture coordinator allocates its identity");

                    // The prompt node applied the drop and answers at once.
                    let (mut questions, mut answers) = transport
                        .open_duplex_stream(&prompt, DrainExchange)
                        .await
                        .assured("the prompt node accepts the drain exchange");
                    questions
                        .send(question(&coordination))
                        .await
                        .assured("the prompt node takes the question");
                    let answer = next_answer(&mut answers)
                        .await
                        .assured("the prompt node's exchange carries its answer");
                    assert_eq!(answer, Some(reported(&coordination, prompt_report())));
                    trace.record(COORDINATOR, "the prompt node answers at once");

                    // The late node holds the question; the partition ends the exchange.
                    let (mut questions, mut answers) = transport
                        .open_duplex_stream(&late, DrainExchange)
                        .await
                        .assured("the late node accepts the drain exchange");
                    questions
                        .send(question(&coordination))
                        .await
                        .assured("the late node takes the question");
                    turmoil::partition(COORDINATOR, LATE);
                    let partitioned = next_answer(&mut answers).await;
                    assert!(
                        partitioned.is_err(),
                        "a partition ends the exchange of a held question: {partitioned:?}"
                    );
                    trace.record(
                        COORDINATOR,
                        "the partition ends the held question's exchange",
                    );
                    turmoil::repair(COORDINATOR, LATE);
                    wait_for_connection(&transport, &late).await;
                    wait_for_liveness_recovery(&transport, &late).await;

                    // The same question asked again over the repaired link is held until the late
                    // node applied the drop, and answered then.
                    let (mut questions, mut answers) = transport
                        .open_duplex_stream(&late, DrainExchange)
                        .await
                        .assured("the repaired late node accepts the drain exchange");
                    questions
                        .send(question(&coordination))
                        .await
                        .assured("the repaired late node takes the question");
                    let early = nervix_primitives::time::timeout(HELD_WINDOW, answers.next()).await;
                    assert!(
                        early.is_err(),
                        "the late node answered before it applied the drop: {early:?}"
                    );
                    request.send_replace(CoordinatorRequest::ApplyDrop);
                    let answer = next_answer(&mut answers)
                        .await
                        .assured("the repaired exchange carries the late node's answer");
                    assert_eq!(
                        answer,
                        Some(reported(&coordination, late_report())),
                        "the late node reports what it discarded once it applied the drop"
                    );
                    trace.record(COORDINATOR, "every node's report is collected after repair");
                    drop(questions);
                    done.send_replace(true);
                    transport.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| *count += 1);
                result
            }
        });

        let prompt_finished = finished.clone();
        let prompt_done_rx = done_rx.clone();
        let prompt_coordinator_ready = coordinator_ready_rx.clone();
        simulation.host(PROMPT, move || {
            let credentials = prompt_credentials.clone();
            let ready = prompt_ready.clone();
            let mut coordinator_ready = prompt_coordinator_ready.clone();
            let mut done = prompt_done_rx.clone();
            let finished = prompt_finished.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let transport = bind(PROMPT, credentials, seed + 1).await;
                    answer_liveness(&transport);
                    let (_applied, applied_rx) = watch::channel(true);
                    serve_drop_reports(&transport, applied_rx, prompt_report);
                    transport.replace_live_nodes(&live());
                    ready.send_replace(true);
                    wait_for(&mut coordinator_ready).await;
                    wait_until(&mut done, true).await;
                    transport.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| *count += 1);
                result
            }
        });

        let late_finished = finished.clone();
        let late_done_rx = done_rx.clone();
        let late_coordinator_ready = coordinator_ready_rx.clone();
        let late_trace = trace.clone();
        simulation.host(LATE, move || {
            let credentials = late_credentials.clone();
            let ready = late_ready.clone();
            let mut coordinator_ready = late_coordinator_ready.clone();
            let mut done = late_done_rx.clone();
            let mut request = request_rx.clone();
            let finished = late_finished.clone();
            let trace = late_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let transport = bind(LATE, credentials, seed + 2).await;
                    answer_liveness(&transport);
                    let (applied, applied_rx) = watch::channel(false);
                    serve_drop_reports(&transport, applied_rx, late_report);
                    transport.replace_live_nodes(&live());
                    ready.send_replace(true);
                    wait_for(&mut coordinator_ready).await;

                    wait_until(&mut request, CoordinatorRequest::ApplyDrop).await;
                    applied.send_replace(true);
                    trace.record(LATE, "drop applied");
                    wait_until(&mut done, true).await;
                    transport.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| *count += 1);
                result
            }
        });

        simulation.client("observer", async move {
            let mut finished = finished_rx;
            nervix_primitives::time::timeout(RUN_DEADLINE, async {
                while *finished.borrow() < 3 {
                    nervix_primitives::task::consume_budget().await;
                    finished
                        .changed()
                        .await
                        .assured("the fixture hosts remain alive");
                }
            })
            .await
            .assured("every host finishes within the fault configuration's simulated budget");
            Ok(())
        });
    })
}
