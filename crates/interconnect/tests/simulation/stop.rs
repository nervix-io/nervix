//! A domain stop's drain and report questions over the production drain exchange while one of three
//! nodes answers late, its view held and its report cut off by a partition, and while the owner of a
//! stop that waits without a time limit is lost and the next owner goes on with it.
//!
//! Layer: test harness outside the product layer order.
//! - **Owns.** One stop owner and two nodes exchanging the production drain exchange's stop drain
//!   and stop report questions, a held view and a partition on the late node's link, and the views
//!   and reports the owner collects.
//! - **Depends on.** The authenticated transport fixture, the production drain exchange's frames
//!   and the coordination identity of the stop's owner.
//! - **Must not know.** Raft, the server's stop owner and its exchange bookkeeping, or how a node
//!   classifies its work.

use std::collections::BTreeMap;

use futures_util::stream;
use nervix_interconnect::{
    ChargedItem, DrainExchange, DrainProgress, DrainQuestion, DrainStatus, DrainUpdate, DrainWatch,
    DuplexItems, DuplexReceiver, DuplexResponses, DuplexSender, StreamHandlerError,
    domain_stop::{
        StopDrainRequest, StopDrainStatus, StopDrainStep, StopReportAnswer, StopReportRequest,
        StopWaitEntry, StopWaitKind,
    },
};
use nervix_models::{CoordinationIdentity, NodeRef, StopCutKind, StopCuts};

use super::*;

const OWNER: &str = "owner";
const PROMPT: &str = "prompt";
const LATE: &str = "late";
/// How long one host waits for another to reach a stage. A repaired partition can take most of
/// the liveness recovery budget before the transport carries exchanges again, so a stage wait
/// spans it.
const STAGE_DEADLINE: Duration = Duration::from_secs(75);
/// How long the observer waits for every host to finish, within the fault configuration's 85
/// simulated seconds.
const RUN_DEADLINE: Duration = Duration::from_secs(80);
/// The relay admissions each node counted for the domain, which a confirming round compares.
const PROMPT_MOTION: u64 = 17;
const LATE_MOTION: u64 = 23;
/// The committed runtime revision at which the fixture stop began.
const BEGAN_AT_REVISION: u64 = 9;
/// The start version the stop ended the domain at, which its report question names.
const START_VERSION: u64 = 3;
/// How long the owner watches a held question for a reading or an answer the node must not give
/// yet.
const HELD_WINDOW: Duration = Duration::from_secs(5);

/// What the owner asks the late node to do next.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum OwnerRequest {
    Nothing,
    /// The held view has kept the release step waiting on the live link; the late node publishes
    /// its view.
    ReleaseViews,
    /// The owner saw the repaired link hold the report question unanswered; the late node's
    /// teardown ends.
    EndTeardown,
}

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("fixture node names are valid")
}

fn domain() -> DomainName {
    DomainName::parse("stopping").assured("the fixture domain name is valid")
}

fn live() -> BTreeSet<ClusterNodeName> {
    BTreeSet::from([node(OWNER), node(PROMPT), node(LATE)])
}

fn entity(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(
        kind,
        ModelName::parse(name).assured("fixture entity names are valid"),
    )
}

/// A node's view at rest: no work in motion, a held row it will cut, every obligation complete.
fn at_rest(motion: u64) -> StopDrainStatus {
    StopDrainStatus {
        entries: vec![StopWaitEntry {
            entity: Some(entity(ModelKind::Reorderer, "ordered")),
            kind: StopWaitKind::ProcessorHeld,
            items: 2,
        }],
        flush_obligations: 0,
        motion,
    }
}

/// The prompt node's first view: a route buffer still releasing its batch.
fn releasing() -> StopDrainStatus {
    StopDrainStatus {
        entries: vec![StopWaitEntry {
            entity: Some(entity(ModelKind::Junction, "routed")),
            kind: StopWaitKind::NodeWork,
            items: 1,
        }],
        flush_obligations: 1,
        motion: PROMPT_MOTION,
    }
}

/// A publish on the wire the stop waits for.
fn publishing() -> StopDrainStatus {
    StopDrainStatus {
        entries: vec![StopWaitEntry {
            entity: Some(entity(ModelKind::Emitter, "published")),
            kind: StopWaitKind::PublishOnTheWire,
            items: 1,
        }],
        flush_obligations: 0,
        motion: LATE_MOTION,
    }
}

fn cuts(kind: ModelKind, name: &str, cut: StopCutKind, items: u64) -> StopCuts {
    let mut cuts = StopCuts::default();
    cuts.add(entity(kind, name), cut, items);
    cuts
}

fn prompt_cuts() -> StopCuts {
    cuts(
        ModelKind::Reorderer,
        "ordered",
        StopCutKind::ReordererRows,
        2,
    )
}

fn late_cuts() -> StopCuts {
    cuts(
        ModelKind::Emitter,
        "published",
        StopCutKind::EmitterUndelivered,
        5,
    )
}

/// Answers liveness probes, so a peer can tell when a repaired link carries exchanges again.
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

/// What one fixture node answers a stop's questions with: its view, unpublished while the node
/// holds it, and what its teardown cut, absent while the teardown runs.
#[derive(Clone)]
struct StopNode {
    views: watch::Receiver<Option<StopDrainStatus>>,
    report: watch::Receiver<Option<StopCuts>>,
}

/// One exchange a fixture node serves: the owner that asks, the questions still to read, and the
/// release step it holds, with the view it last announced for it.
struct Serving {
    owner: ClusterNodeName,
    items: DuplexItems<DrainQuestion>,
    node: StopNode,
    standing: Option<CoordinationIdentity>,
    announced: Option<StopDrainStatus>,
}

type Frame = Result<DrainProgress, error_stack::Report<StreamHandlerError>>;

fn refused(reason: &'static str) -> Frame {
    Err(error_stack::Report::new(StreamHandlerError::new(reason)))
}

impl Serving {
    /// The next frame the node sends: each new view of the release step it holds, until the owner
    /// withdraws it, or the answer of the next question it reads. `None` once the owner ends the
    /// exchange.
    async fn next_frame(mut self) -> Option<(Frame, Self)> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(coordination) = self.standing.clone() {
                let view = self.node.views.borrow_and_update().clone();
                if view.is_some() && view != self.announced {
                    self.announced = view.clone();
                    let update = DrainUpdate::Pending(DrainStatus::StopDrain(
                        view.assured("the view was checked present above"),
                    ));
                    return Some((
                        Ok(DrainProgress {
                            coordination,
                            update,
                        }),
                        self,
                    ));
                }
                nervix_primitives::select! {
                    changed = self.node.views.changed() => {
                        changed.assured("the fixture node keeps its view publication");
                    }
                    item = self.items.next() => match item {
                        Ok(Some(ChargedItem {
                            item: DrainQuestion::Cancel(withdrawn),
                            charge: _,
                        })) if withdrawn == coordination => {
                            self.standing = None;
                            self.announced = None;
                        }
                        Ok(Some(_)) => {
                            return Some((
                                refused("the fixture holds one stop question at a time"),
                                self,
                            ));
                        }
                        Ok(None) | Err(_) => return None,
                    },
                }
                continue;
            }
            let watch = match self.items.next().await {
                Ok(Some(ChargedItem {
                    item: DrainQuestion::Watch(watch),
                    charge: _,
                })) => watch,
                Ok(Some(ChargedItem {
                    item: DrainQuestion::Cancel(_),
                    charge: _,
                })) => continue,
                Ok(None) | Err(_) => return None,
            };
            assert_eq!(
                watch.coordination().coordinator(),
                &self.owner,
                "an owner asks under identities of its own"
            );
            let frame = match watch {
                DrainWatch::StopDrain(request) => {
                    assert_eq!(request.domain, domain());
                    assert_eq!(request.began_at_revision, BEGAN_AT_REVISION);
                    match request.step {
                        StopDrainStep::Release => {
                            self.standing = Some(request.coordination);
                            continue;
                        }
                        // The fixture's view already reflects the confirming generation, so both
                        // settling steps answer with it.
                        StopDrainStep::Confirm | StopDrainStep::Settle => {
                            let view = self.current_view().await;
                            DrainProgress {
                                coordination: request.coordination,
                                update: DrainUpdate::Answered(Ok(DrainStatus::StopDrain(view))),
                            }
                        }
                    }
                }
                DrainWatch::StopReport(request) => {
                    assert_eq!(request.domain, domain());
                    assert_eq!(request.start_version, START_VERSION);
                    // The node holds the question until its teardown ended.
                    let cuts = self.torn_down().await;
                    DrainProgress {
                        coordination: request.coordination,
                        update: DrainUpdate::Answered(Ok(DrainStatus::StopReport(
                            StopReportAnswer::Reported(cuts),
                        ))),
                    }
                }
                DrainWatch::Entity(_)
                | DrainWatch::PausedDomain(_)
                | DrainWatch::BackupCut(_)
                | DrainWatch::DropReport(_)
                | DrainWatch::PartitionTransition(_)
                | DrainWatch::RecordDelivery(_)
                | DrainWatch::StateChange(_)
                | DrainWatch::PublicationRehearsal(_)
                | DrainWatch::UnitSync(_)
                | DrainWatch::UnitCopy(_) => {
                    return Some((refused("the fixture answers only a stop's questions"), self));
                }
            };
            return Some((Ok(frame), self));
        }
    }

    async fn current_view(&mut self) -> StopDrainStatus {
        let view = self
            .node
            .views
            .wait_for(Option::is_some)
            .await
            .assured("the fixture node keeps its view publication");
        (*view).clone().assured("the wait above found a view")
    }

    async fn torn_down(&mut self) -> StopCuts {
        let report = self
            .node
            .report
            .wait_for(Option::is_some)
            .await
            .assured("the fixture node keeps its report publication");
        (*report).clone().assured("the wait above found a report")
    }
}

/// Serves the drain exchange of a node that answers a stop's questions as `node` decides.
fn serve_stop(transport: &Transport, node: StopNode) {
    transport
        .register_duplex_handler::<DrainExchange, _, _>(move |context, _, items| {
            let serving = Serving {
                owner: context.peer_node_id().clone(),
                items,
                node: node.clone(),
                standing: None,
                announced: None,
            };
            async move {
                Ok(DuplexResponses::new(stream::unfold(
                    serving,
                    Serving::next_frame,
                )))
            }
        })
        .assured("the fixture registers its drain exchange handler once");
}

/// A node's fixture publications, which the test drives, and the node they serve.
fn stop_node(
    view: Option<StopDrainStatus>,
    report: Option<StopCuts>,
) -> (
    watch::Sender<Option<StopDrainStatus>>,
    watch::Sender<Option<StopCuts>>,
    StopNode,
) {
    let (views, views_rx) = watch::channel(view);
    let (reports, report_rx) = watch::channel(report);
    (
        views,
        reports,
        StopNode {
            views: views_rx,
            report: report_rx,
        },
    )
}

/// The owner's end of one peer's drain exchange.
struct Exchange {
    questions: DuplexSender<DrainExchange>,
    answers: DuplexReceiver<DrainExchange>,
}

impl Exchange {
    async fn open(transport: &Transport, peer: &ClusterNodeName) -> Self {
        let (questions, answers) = transport
            .open_duplex_stream(peer, DrainExchange)
            .await
            .assured("the reachable node accepts the drain exchange");
        Self { questions, answers }
    }

    async fn ask(&mut self, watch: DrainWatch) {
        self.questions
            .send(DrainQuestion::Watch(watch))
            .await
            .assured("the reachable node takes the question");
    }

    async fn withdraw(&mut self, coordination: &CoordinationIdentity) {
        self.questions
            .send(DrainQuestion::Cancel(coordination.clone()))
            .await
            .assured("the reachable node takes the withdrawal");
    }

    /// The next frame of the exchange, within a stage's deadline.
    async fn next(&mut self) -> Result<Option<DrainProgress>, error_stack::Report<RequestError>> {
        nervix_primitives::time::timeout(STAGE_DEADLINE, self.answers.next())
            .await
            .assured("the exchange ends or answers within the simulated stage deadline")
    }

    /// The next frame of the exchange, which must arrive.
    async fn frame(&mut self) -> DrainProgress {
        self.next()
            .await
            .assured("the exchange carries the node's frame")
            .assured("the node answers before it ends the exchange")
    }
}

fn step(coordination: &CoordinationIdentity, step: StopDrainStep) -> DrainWatch {
    DrainWatch::StopDrain(StopDrainRequest {
        coordination: coordination.clone(),
        domain: domain(),
        began_at_revision: BEGAN_AT_REVISION,
        step,
    })
}

fn report(coordination: &CoordinationIdentity) -> DrainWatch {
    DrainWatch::StopReport(StopReportRequest {
        coordination: coordination.clone(),
        domain: domain(),
        start_version: START_VERSION,
    })
}

fn announced(coordination: &CoordinationIdentity, view: StopDrainStatus) -> DrainProgress {
    DrainProgress {
        coordination: coordination.clone(),
        update: DrainUpdate::Pending(DrainStatus::StopDrain(view)),
    }
}

fn answered(coordination: &CoordinationIdentity, view: StopDrainStatus) -> DrainProgress {
    DrainProgress {
        coordination: coordination.clone(),
        update: DrainUpdate::Answered(Ok(DrainStatus::StopDrain(view))),
    }
}

fn reported(coordination: &CoordinationIdentity, cuts: StopCuts) -> DrainProgress {
    DrainProgress {
        coordination: coordination.clone(),
        update: DrainUpdate::Answered(Ok(DrainStatus::StopReport(StopReportAnswer::Reported(
            cuts,
        )))),
    }
}

fn identity(transport: &Transport) -> CoordinationIdentity {
    transport
        .next_coordination_identity()
        .assured("the fixture owner allocates an identity for each question")
}

#[test]
fn a_stop_waits_for_a_node_that_answers_late_and_collects_its_report_after_repair() {
    Scenario {
        name: "a stop waits for a node that answers late and collects its report after repair",
        fault_plan: "hold the late node's view while its release step stands on the live link and \
                     the prompt node announces, publish it, which the standing step announces, \
                     for the confirming and settling steps, then partition the late node from the \
                     owner while it holds a report question and repair; the same question asked \
                     again over the repaired link is answered once the late node's teardown ends",
        seeds: &[151, 153],
    }
    .check(fault_config, stop_with_a_late_node);
}

fn stop_with_a_late_node(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let owner_credentials = authority.issue(OWNER);
    let prompt_credentials = authority.issue(PROMPT);
    let late_credentials = authority.issue(LATE);
    let (owner_ready, owner_ready_rx) = watch::channel(false);
    let (prompt_ready, prompt_ready_rx) = watch::channel(false);
    let (late_ready, late_ready_rx) = watch::channel(false);
    let (request, request_rx) = watch::channel(OwnerRequest::Nothing);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let owner_finished = finished.clone();
        let owner_trace = trace.clone();
        simulation.host(OWNER, move || {
            let credentials = owner_credentials.clone();
            let ready = owner_ready.clone();
            let mut prompt_ready = prompt_ready_rx.clone();
            let mut late_ready = late_ready_rx.clone();
            let request = request.clone();
            let done = done.clone();
            let finished = owner_finished.clone();
            let trace = owner_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let transport = bind(OWNER, credentials, seed).await;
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
                    let mut prompt_exchange = Exchange::open(&transport, &prompt).await;
                    let mut late_exchange = Exchange::open(&transport, &late).await;

                    // The release step stands on both nodes: the prompt node announces the batch
                    // it still releases, and the late node holds its view, so the step cannot
                    // find the domain at rest.
                    let prompt_release = identity(&transport);
                    let late_release = identity(&transport);
                    prompt_exchange
                        .ask(step(&prompt_release, StopDrainStep::Release))
                        .await;
                    late_exchange
                        .ask(step(&late_release, StopDrainStep::Release))
                        .await;
                    assert_eq!(
                        prompt_exchange.frame().await,
                        announced(&prompt_release, releasing())
                    );
                    // A late node on a live link costs the step latency, never its view.
                    let early =
                        nervix_primitives::time::timeout(HELD_WINDOW, late_exchange.next()).await;
                    assert!(
                        early.is_err(),
                        "the held view ended the standing step: {early:?}"
                    );
                    trace.record(
                        OWNER,
                        "a held view keeps the release step waiting on the live link",
                    );
                    request.send_replace(OwnerRequest::ReleaseViews);
                    assert_eq!(
                        late_exchange.frame().await,
                        announced(&late_release, at_rest(LATE_MOTION)),
                        "the late node's view arrives intact once it publishes it"
                    );
                    // The step stands until every node's newest view is quiet.
                    assert_eq!(
                        prompt_exchange.frame().await,
                        announced(&prompt_release, at_rest(PROMPT_MOTION)),
                        "the standing step announces the prompt node's view as its work rests"
                    );
                    prompt_exchange.withdraw(&prompt_release).await;
                    late_exchange.withdraw(&late_release).await;

                    // The confirming and settling steps: every node answers at rest, and nothing
                    // moved between them.
                    let mut confirming = BTreeMap::new();
                    let mut settled = BTreeMap::new();
                    for (peer, exchange, motion) in [
                        (&prompt, &mut prompt_exchange, PROMPT_MOTION),
                        (&late, &mut late_exchange, LATE_MOTION),
                    ] {
                        let confirm = identity(&transport);
                        exchange.ask(step(&confirm, StopDrainStep::Confirm)).await;
                        assert_eq!(exchange.frame().await, answered(&confirm, at_rest(motion)));
                        confirming.insert(peer.clone(), motion);
                        let settle = identity(&transport);
                        exchange.ask(step(&settle, StopDrainStep::Settle)).await;
                        let frame = exchange.frame().await;
                        assert_eq!(frame, answered(&settle, at_rest(motion)));
                        settled.insert(peer.clone(), motion);
                    }
                    assert_eq!(settled, confirming);
                    trace.record(
                        OWNER,
                        "the confirming and settling steps find every node at rest",
                    );

                    // The stop ended. The prompt node's teardown ended and it reports at once; the
                    // late node holds its report question, and a partition ends the exchange.
                    let prompt_report = identity(&transport);
                    prompt_exchange.ask(report(&prompt_report)).await;
                    assert_eq!(
                        prompt_exchange.frame().await,
                        reported(&prompt_report, prompt_cuts())
                    );
                    let late_report = identity(&transport);
                    late_exchange.ask(report(&late_report)).await;
                    turmoil::partition(OWNER, LATE);
                    let partitioned = late_exchange.next().await;
                    assert!(
                        partitioned.is_err(),
                        "a partition ends the exchange of a held report question: {partitioned:?}"
                    );
                    trace.record(
                        OWNER,
                        "the partition ends the held report question's exchange",
                    );
                    drop(late_exchange);
                    turmoil::repair(OWNER, LATE);
                    wait_for_connection(&transport, &late).await;
                    wait_for_liveness_recovery(&transport, &late).await;

                    // The same question asked again over the repaired link is held until the late
                    // node's teardown ended, and answered then.
                    let mut late_exchange = Exchange::open(&transport, &late).await;
                    late_exchange.ask(report(&late_report)).await;
                    let early =
                        nervix_primitives::time::timeout(HELD_WINDOW, late_exchange.next()).await;
                    assert!(
                        early.is_err(),
                        "the late node reported before its teardown ended: {early:?}"
                    );
                    request.send_replace(OwnerRequest::EndTeardown);
                    assert_eq!(
                        late_exchange.frame().await,
                        reported(&late_report, late_cuts()),
                        "the late node reports what its teardown cut once it ended"
                    );
                    trace.record(OWNER, "every node's report is collected after the repair");
                    drop(prompt_exchange);
                    drop(late_exchange);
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
        let prompt_owner_ready = owner_ready_rx.clone();
        let prompt_request_rx = request_rx.clone();
        simulation.host(PROMPT, move || {
            let credentials = prompt_credentials.clone();
            let ready = prompt_ready.clone();
            let mut owner_ready = prompt_owner_ready.clone();
            let mut done = prompt_done_rx.clone();
            let mut request = prompt_request_rx.clone();
            let finished = prompt_finished.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let transport = bind(PROMPT, credentials, seed + 1).await;
                    answer_liveness(&transport);
                    let (views, _reports, stop) = stop_node(Some(releasing()), Some(prompt_cuts()));
                    serve_stop(&transport, stop);
                    transport.replace_live_nodes(&live());
                    ready.send_replace(true);
                    wait_for(&mut owner_ready).await;
                    // The prompt node's batch reaches its destination while the late node holds
                    // its view, so every later step finds it at rest.
                    wait_until(&mut request, OwnerRequest::ReleaseViews).await;
                    views.send_replace(Some(at_rest(PROMPT_MOTION)));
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
        let late_owner_ready = owner_ready_rx.clone();
        let late_trace = trace.clone();
        simulation.host(LATE, move || {
            let credentials = late_credentials.clone();
            let ready = late_ready.clone();
            let mut owner_ready = late_owner_ready.clone();
            let mut done = late_done_rx.clone();
            let mut request = request_rx.clone();
            let finished = late_finished.clone();
            let trace = late_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let transport = bind(LATE, credentials, seed + 2).await;
                    answer_liveness(&transport);
                    // The view stays unpublished, so the standing step announces nothing, until the
                    // owner's request to publish it.
                    let (views, reports, stop) = stop_node(None, None);
                    serve_stop(&transport, stop);
                    transport.replace_live_nodes(&live());
                    ready.send_replace(true);
                    wait_for(&mut owner_ready).await;

                    wait_until(&mut request, OwnerRequest::ReleaseViews).await;
                    views.send_replace(Some(at_rest(LATE_MOTION)));
                    trace.record(LATE, "view published");

                    wait_until(&mut request, OwnerRequest::EndTeardown).await;
                    reports.send_replace(Some(late_cuts()));
                    trace.record(LATE, "teardown ended");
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

/// How far the owners of a stop whose first owner is lost have come.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum OwnerChange {
    Draining,
    /// The first owner holds the release step of a node with work in motion, and is cut off from
    /// both other nodes.
    Lost,
    /// The next owner's operator enforced the stop, so the node that holds its work tears it down.
    Enforced,
}

#[test]
fn a_waiting_stop_whose_owner_is_lost_goes_on_with_the_next_owner() {
    Scenario {
        name: "a waiting stop whose owner is lost goes on with the next owner",
        fault_plan: "the first owner's release step finds work in motion and the owner is \
                     partitioned from both other nodes before it can end the stop; the next owner \
                     asks under identities of its own, finds the same work, ends the stop by \
                     force and collects its report once the node's teardown ended",
        seeds: &[155, 157],
    }
    .check(fault_config, stop_with_a_lost_owner);
}

fn stop_with_a_lost_owner(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let owner_credentials = authority.issue(OWNER);
    let next_credentials = authority.issue(PROMPT);
    let holder_credentials = authority.issue(LATE);
    let (owner_ready, owner_ready_rx) = watch::channel(false);
    let (next_ready, next_ready_rx) = watch::channel(false);
    let (holder_ready, holder_ready_rx) = watch::channel(false);
    let (change, change_rx) = watch::channel(OwnerChange::Draining);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let owner_finished = finished.clone();
        let owner_trace = trace.clone();
        let owner_change = change.clone();
        let owner_done_rx = done_rx.clone();
        let owner_holder_ready = holder_ready_rx.clone();
        let owner_next_ready = next_ready_rx.clone();
        simulation.host(OWNER, move || {
            let credentials = owner_credentials.clone();
            let ready = owner_ready.clone();
            let mut next_ready = owner_next_ready.clone();
            let mut holder_ready = owner_holder_ready.clone();
            let change = owner_change.clone();
            let mut done = owner_done_rx.clone();
            let finished = owner_finished.clone();
            let trace = owner_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let transport = bind(OWNER, credentials, seed).await;
                    answer_liveness(&transport);
                    transport.replace_live_nodes(&live());
                    ready.send_replace(true);
                    wait_for(&mut next_ready).await;
                    wait_for(&mut holder_ready).await;
                    register_peer(&transport, LATE).await;
                    let holder = node(LATE);
                    wait_for_connection(&transport, &holder).await;
                    let mut exchange = Exchange::open(&transport, &holder).await;
                    let release = identity(&transport);
                    exchange.ask(step(&release, StopDrainStep::Release)).await;
                    assert_eq!(
                        exchange.frame().await,
                        announced(&release, publishing()),
                        "the stop waits for work in motion"
                    );
                    turmoil::partition(OWNER, LATE);
                    turmoil::partition(OWNER, PROMPT);
                    change.send_replace(OwnerChange::Lost);
                    let lost = exchange.next().await;
                    assert!(
                        lost.is_err(),
                        "a lost owner's standing step ends with its exchange: {lost:?}"
                    );
                    trace.record(
                        OWNER,
                        "the first owner's standing step ends with its exchange",
                    );
                    drop(exchange);
                    wait_until(&mut done, true).await;
                    transport.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| *count += 1);
                result
            }
        });

        let next_finished = finished.clone();
        let next_trace = trace.clone();
        let next_change = change.clone();
        let next_change_rx = change_rx.clone();
        let next_owner_ready = owner_ready_rx.clone();
        let next_holder_ready = holder_ready_rx.clone();
        simulation.host(PROMPT, move || {
            let credentials = next_credentials.clone();
            let ready = next_ready.clone();
            let mut owner_ready = next_owner_ready.clone();
            let mut holder_ready = next_holder_ready.clone();
            let change = next_change.clone();
            let mut changed = next_change_rx.clone();
            let done = done.clone();
            let finished = next_finished.clone();
            let trace = next_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let transport = bind(PROMPT, credentials, seed + 1).await;
                    answer_liveness(&transport);
                    transport.replace_live_nodes(&live());
                    ready.send_replace(true);
                    wait_for(&mut owner_ready).await;
                    wait_for(&mut holder_ready).await;
                    register_peer(&transport, LATE).await;
                    let holder = node(LATE);
                    wait_for_connection(&transport, &holder).await;
                    wait_until(&mut changed, OwnerChange::Lost).await;
                    let mut exchange = Exchange::open(&transport, &holder).await;
                    let release = identity(&transport);
                    exchange.ask(step(&release, StopDrainStep::Release)).await;
                    assert_eq!(
                        exchange.frame().await,
                        announced(&release, publishing()),
                        "the next owner finds what the stop still waits for"
                    );
                    trace.record(PROMPT, "the next owner goes on with the waiting stop");
                    exchange.withdraw(&release).await;
                    let collected = identity(&transport);
                    exchange.ask(report(&collected)).await;
                    let early =
                        nervix_primitives::time::timeout(HELD_WINDOW, exchange.next()).await;
                    assert!(
                        early.is_err(),
                        "the node reported before its teardown ended: {early:?}"
                    );
                    change.send_replace(OwnerChange::Enforced);
                    assert_eq!(exchange.frame().await, reported(&collected, late_cuts()));
                    trace.record(PROMPT, "the enforced stop's report is collected");
                    drop(exchange);
                    done.send_replace(true);
                    transport.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| *count += 1);
                result
            }
        });

        let holder_finished = finished.clone();
        let holder_trace = trace.clone();
        simulation.host(LATE, move || {
            let credentials = holder_credentials.clone();
            let ready = holder_ready.clone();
            let mut owner_ready = owner_ready_rx.clone();
            let mut changed = change_rx.clone();
            let mut done = done_rx.clone();
            let finished = holder_finished.clone();
            let trace = holder_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let transport = bind(LATE, credentials, seed + 2).await;
                    answer_liveness(&transport);
                    let (_views, reports, stop) = stop_node(Some(publishing()), None);
                    serve_stop(&transport, stop);
                    transport.replace_live_nodes(&live());
                    ready.send_replace(true);
                    wait_for(&mut owner_ready).await;
                    wait_until(&mut changed, OwnerChange::Enforced).await;
                    reports.send_replace(Some(late_cuts()));
                    trace.record(LATE, "teardown ended");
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
