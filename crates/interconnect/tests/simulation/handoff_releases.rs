//! A node's wait for another node to release the hold of a planned move, across a link that breaks
//! under it and across a restart of the node it waits for.
//!
//! Layer: test harness.
//! - **Owns.** The `handoff_releases` exchange: held while the asked node's count is the one the
//!   asker holds, sent again when the link returns, and answered with the count as it is then.
//! - **Depends on.** The production transport, its request retries and member links, the
//!   production request and answer shapes, and the bounded simulation fixture.
//! - **Must not know.** What a hold keeps from working, how a node releases one, or what the asker
//!   does with an answer.

use nervix_interconnect::{
    HandoffRelease, HandoffReleaseCount, HandoffReleasesAnswer, HandoffReleasesRequest,
};
use nervix_primitives::sync::atomic::{AtomicUsize, Ordering};

use super::*;

fn release_config(seed: u64) -> SimulationConfig {
    let mut config = config(seed);
    config.bounds.simulated_duration = Duration::from_secs(90);
    config.bounds.max_steps =
        NonZeroUsize::new(200_000).assured("the scenario's step limit is nonzero");
    config
}

/// The count of the asked node's run number `run`, once it has released `released` holds.
fn count_of(run: u64, released: u64) -> HandoffReleaseCount {
    HandoffReleaseCount {
        run: ClusterNodeIncarnation::new(run),
        released,
    }
}

/// Answers each question once `count` differs from the count the asker holds. `questions` counts
/// every arrival.
fn serve_releases(
    server: &Transport,
    questions: watch::Sender<usize>,
    count: watch::Receiver<HandoffReleaseCount>,
) {
    server
        .register_handler::<HandoffReleasesRequest, _, _>(move |_context, request| {
            questions.send_modify(|arrived| {
                *arrived = arrived
                    .checked_add(1)
                    .assured("the fixture asks few questions");
            });
            let mut count = count.clone();
            async move {
                let differing = count
                    .wait_for(|count| Some(*count) != request.held)
                    .await
                    .map(|count| *count);
                match differing {
                    Ok(count) => HandoffReleasesAnswer::Counted(count),
                    Err(_) => std::future::pending().await,
                }
            }
        })
        .assured("the fixture registers its handler once");
}

/// Asks `server` for its count of released holds as a waiting node does, naming the count it holds.
async fn ask(
    client: &Transport,
    server: &ClusterNodeName,
    held: Option<HandoffReleaseCount>,
) -> HandoffReleaseCount {
    let request = HandoffReleasesRequest {
        node: server.clone(),
        release: HandoffRelease::HoldEnded,
        held,
    };
    let answer = client
        .retry::<HandoffReleasesRequest>(server)
        .until_answered(|| client.request(server, request.clone()))
        .await
        .assured("the server stays a member, so its answer arrives");
    match answer {
        HandoffReleasesAnswer::Counted(count) => count,
        HandoffReleasesAnswer::CannotFollow => panic!("a node counts what it does itself"),
    }
}

async fn wait_for_link(client: &Transport, peer: &ClusterNodeName, usable: bool) {
    let mut link = client.link(peer);
    nervix_primitives::time::timeout(Duration::from_secs(60), async {
        while link.current().is_usable(PoolClass::Management) != usable {
            nervix_primitives::task::consume_budget().await;
            assert!(link.changed().await, "the client's transport stays up");
        }
    })
    .await
    .assured("the link changes within the simulated deadline");
}

async fn wait_until_done(signal: &mut watch::Receiver<bool>) {
    nervix_primitives::time::timeout(Duration::from_secs(80), signal.wait_for(|done| *done))
        .await
        .assured("the other host signals within the simulated deadline")
        .assured("the other host's signal stays published");
}

fn both_hosts() -> BTreeSet<ClusterNodeName> {
    ["client", "server"]
        .into_iter()
        .map(|name| ClusterNodeName::parse(name).assured("fixture names are valid"))
        .collect()
}

/// Waits until both hosts have finished.
async fn observe(mut finished: watch::Receiver<usize>) -> turmoil::Result {
    nervix_primitives::time::timeout(
        Duration::from_secs(85),
        finished.wait_for(|finished| *finished == 2),
    )
    .await
    .assured("the scenario's hosts finish within their simulated budget")
    .assured("the fixture hosts remain alive");
    Ok(())
}

fn host_finished(finished: &watch::Sender<usize>) {
    finished.send_modify(|count| {
        *count = count.checked_add(1).assured("the fixture has two hosts");
    });
}

#[test]
fn a_release_behind_a_broken_link_is_answered_once_the_link_returns() {
    Scenario {
        name: "release of a hold behind a broken link",
        fault_plan: "hold the question for a release, partition client and server until liveness \
                     closes the connection, release a hold on the server behind the partition, \
                     then repair",
        seeds: &[671, 673],
    }
    .check(release_config, released_behind_a_broken_link);
}

fn released_behind_a_broken_link(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (questions, questions_rx) = watch::channel(0_usize);
    let (count, count_rx) = watch::channel(count_of(1, 0));
    let (ready, ready_rx) = watch::channel(false);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_finished = finished.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let questions = questions.clone();
            let count = count_rx.clone();
            let ready = ready.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let server = bind("server", credentials, seed).await;
                    serve_releases(&server, questions, count);
                    server.replace_live_nodes(&both_hosts());
                    ready.send_replace(true);
                    wait_until_done(&mut done).await;
                    server.shutdown(teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                host_finished(&finished);
                result
            }
        });
        let client_finished = finished.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let questions = questions_rx.clone();
            let count = count.clone();
            let mut ready = ready_rx.clone();
            let done = done.clone();
            let finished = client_finished.clone();
            let trace = trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let client = bind(
                        "client",
                        credentials,
                        seed.checked_add(1).assured("fixture seeds fit"),
                    )
                    .await;
                    let server = ClusterNodeName::parse("server").assured("fixture name is valid");
                    client.replace_live_nodes(&both_hosts());
                    wait_for(&mut ready).await;
                    register_peer(&client, "server").await;
                    wait_for_link(&client, &server, true).await;
                    let held = ask(&client, &server, None).await;
                    assert_eq!(held, count_of(1, 0), "a first question is answered at once");
                    trace.record("client", "the first question was answered");
                    let asking = nervix_primitives::task::spawn({
                        let client = client.clone();
                        let server = server.clone();
                        async move { ask(&client, &server, Some(held)).await }
                    });
                    wait_for_count(&mut questions.clone(), 2).await;
                    nervix_primitives::time::sleep(Duration::from_secs(5)).await;
                    assert!(
                        !asking.is_finished(),
                        "the server released nothing, so nothing answers"
                    );
                    trace.record("client", "the second question is held");
                    turmoil::partition("client", "server");
                    trace.record("client", "partitioned under the held question");
                    wait_for_link(&client, &server, false).await;
                    count.send_replace(count_of(1, 1));
                    trace.record("client", "a hold was released behind the partition");
                    nervix_primitives::time::sleep(Duration::from_secs(5)).await;
                    assert!(
                        !asking.is_finished(),
                        "no answer crosses the partition, and none is made up"
                    );
                    turmoil::repair("client", "server");
                    trace.record("client", "link repaired");
                    let answer = nervix_primitives::time::timeout(HOST_DEADLINE, asking)
                        .await
                        .assured("the question sent again finds the release that was missed")
                        .assured("the asking task does not panic");
                    assert_eq!(
                        answer,
                        count_of(1, 1),
                        "the answer counts the hold released behind the partition"
                    );
                    assert_eq!(
                        *questions.borrow(),
                        3,
                        "the held question went once more, over the returned link"
                    );
                    trace.record("client", "the missed release was answered");
                    done.send_replace(true);
                    client.shutdown(teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                host_finished(&finished);
                result
            }
        });
        simulation.client("observer", observe(finished_rx));
    })
}

#[test]
fn a_restarted_node_answers_at_once_though_it_released_as_many_holds() {
    Scenario {
        name: "restart of the node whose release is awaited",
        fault_plan: "hold the question for a release, crash the server under it, and start it \
                     again as a run that has released as many holds as the run before it",
        seeds: &[681, 683],
    }
    .check(release_config, restarted_under_a_held_question);
}

fn restarted_under_a_held_question(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (questions, questions_rx) = watch::channel(0_usize);
    let (ready, ready_rx) = watch::channel(false);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    let (crash, mut crash_rx) = watch::channel(false);
    let runs = StdArc::new(AtomicUsize::new(0));
    let started_runs = runs.clone();
    run.simulate_with_control(
        move |simulation| {
            let server_finished = finished.clone();
            simulation.host("server", move || {
                let earlier_runs = started_runs.fetch_add(1, Ordering::SeqCst);
                let earlier_runs =
                    u64::try_from(earlier_runs).assured("the fixture's two runs fit in u64");
                let credentials = server_credentials.clone();
                let questions = questions.clone();
                let ready = ready.clone();
                let mut done = done_rx.clone();
                let finished = server_finished.clone();
                async move {
                    let result = HostSupervisor::run(async move {
                        let server = bind(
                            "server",
                            credentials,
                            seed.checked_add(earlier_runs).assured("fixture seeds fit"),
                        )
                        .await;
                        let run = earlier_runs
                            .checked_add(1)
                            .assured("the fixture starts the server twice");
                        let (_count, count) = watch::channel(count_of(run, 0));
                        serve_releases(&server, questions, count);
                        server.replace_live_nodes(&both_hosts());
                        ready.send_replace(true);
                        wait_until_done(&mut done).await;
                        server.shutdown(teardown_ceiling()).await;
                        Ok::<(), io::Error>(())
                    })
                    .await;
                    host_finished(&finished);
                    result
                }
            });
            let client_finished = finished.clone();
            simulation.host("client", move || {
                let credentials = client_credentials.clone();
                let questions = questions_rx.clone();
                let crash = crash.clone();
                let mut ready = ready_rx.clone();
                let done = done.clone();
                let finished = client_finished.clone();
                let trace = trace.clone();
                async move {
                    let result = HostSupervisor::run(async move {
                        let client = bind(
                            "client",
                            credentials,
                            seed.checked_add(2).assured("fixture seeds fit"),
                        )
                        .await;
                        let server =
                            ClusterNodeName::parse("server").assured("fixture name is valid");
                        client.replace_live_nodes(&both_hosts());
                        wait_for(&mut ready).await;
                        register_peer(&client, "server").await;
                        wait_for_link(&client, &server, true).await;
                        let held = ask(&client, &server, None).await;
                        assert_eq!(held, count_of(1, 0), "a first question is answered at once");
                        trace.record("client", "the first question was answered");
                        let asking = nervix_primitives::task::spawn({
                            let client = client.clone();
                            let server = server.clone();
                            async move { ask(&client, &server, Some(held)).await }
                        });
                        wait_for_count(&mut questions.clone(), 2).await;
                        nervix_primitives::time::sleep(Duration::from_secs(5)).await;
                        assert!(
                            !asking.is_finished(),
                            "the server released nothing, so nothing answers"
                        );
                        trace.record("client", "the second question is held");
                        crash.send_replace(true);
                        let answer =
                            nervix_primitives::time::timeout(Duration::from_secs(60), asking)
                                .await
                                .assured("the restarted server answers the question sent again")
                                .assured("the asking task does not panic");
                        assert_eq!(
                            answer,
                            count_of(2, 0),
                            "the next run answers at once, although its number is the held one"
                        );
                        assert_eq!(
                            *questions.borrow(),
                            3,
                            "the held question went once more, to the next run"
                        );
                        trace.record("client", "the next run of the server answered");
                        done.send_replace(true);
                        client.shutdown(teardown_ceiling()).await;
                        Ok::<(), io::Error>(())
                    })
                    .await;
                    host_finished(&finished);
                    result
                }
            });
            simulation.client("observer", observe(finished_rx));
        },
        move |simulation| {
            if let Ok(true) = crash_rx.has_changed() {
                crash_rx.mark_unchanged();
                simulation.crash("server");
                simulation.bounce("server");
            }
        },
    )?;
    assert_eq!(
        runs.load(Ordering::SeqCst),
        2,
        "the server ran twice, before and after its crash"
    );
    Ok(())
}
