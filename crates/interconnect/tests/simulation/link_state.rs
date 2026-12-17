//! A request or a record acknowledgement that failed on the way, sent again when the link to its
//! member returns, across real connection loss, a member leaving and a peer restarting, and the
//! dials towards a peer that refuses them.
//!
//! Layer: test harness.
//! - **Owns.** The link-return resend of requests and envelopes, what ends it, and the spacing of
//!   a pool slot's dials.
//! - **Depends on.** The production transport, its link and retry, and the bounded simulation
//!   fixture.
//! - **Must not know.** Server clocks, graph installation or gossip.

use std::collections::BTreeMap;

use nervix_interconnect::{RetryEnd, Undelivered};
use nervix_models::RemoteAckOutcome;
use nervix_primitives::{task::JoinHandle, time::Instant};

use super::*;

/// A request the server holds unanswered on its first arrival and answers on every later one, so
/// a test can break the link under the first.
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
struct HeldRequest;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct HeldResponse {
    /// Which arrival of the request the server answered, from one.
    arrival: usize,
}

impl InterconnectRequest for HeldRequest {
    type Response = HeldResponse;

    const NAME: &'static str = "simulation_held";
    const CLASS: PoolClass = PoolClass::Management;
}

/// Registers the held request's handler: the first arrival waits for `release`, every later one
/// is answered at once. `arrivals` counts every arrival.
fn serve_held(server: &Transport, arrivals: watch::Sender<usize>, release: watch::Receiver<bool>) {
    server
        .register_handler::<HeldRequest, _, _>(move |_context, _request| {
            let mut arrival = 0;
            arrivals.send_modify(|count| {
                *count = count
                    .checked_add(1)
                    .assured("the fixture sends few requests");
                arrival = *count;
            });
            let mut release = release.clone();
            async move {
                if arrival == 1 {
                    while !*release.borrow_and_update() {
                        nervix_primitives::task::consume_budget().await;
                        if release.changed().await.is_err() {
                            break;
                        }
                    }
                }
                HeldResponse { arrival }
            }
        })
        .assured("the fixture registers its handler once");
}

/// Waits until the other host signals, for as long as a link scenario may run: its waits outlast
/// the shared fixture deadline.
async fn wait_until_done(signal: &mut watch::Receiver<bool>) {
    nervix_primitives::time::timeout(Duration::from_secs(80), signal.wait_for(|done| *done))
        .await
        .assured("the other host signals within the simulated deadline")
        .assured("the other host's signal stays published");
}

fn link_config(seed: u64) -> SimulationConfig {
    let mut config = config(seed);
    config.bounds.simulated_duration = Duration::from_secs(90);
    config.bounds.max_steps =
        NonZeroUsize::new(200_000).assured("the link scenario step limit is nonzero");
    config
}

/// Waits until the client's link to `peer` can carry a management request, or no longer can.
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

#[test]
fn a_request_whose_link_breaks_is_sent_again_when_the_link_returns() {
    Scenario {
        name: "request sent again when its link returns",
        fault_plan: "hold the first arrival of a retried request, partition client and server \
                     until liveness closes the connection, repair, and answer the request sent \
                     again over the new connection",
        seeds: &[211, 212],
    }
    .check(link_config, resend_on_link_return);
}

fn resend_on_link_return(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (arrivals, arrivals_rx) = watch::channel(0_usize);
    let (release, release_rx) = watch::channel(false);
    let (ready, ready_rx) = watch::channel(false);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_finished = finished.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let arrivals = arrivals.clone();
            let release = release_rx.clone();
            let ready = ready.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let server = bind("server", credentials, seed).await;
                    serve_held(&server, arrivals, release);
                    server.replace_live_nodes(&BTreeSet::from([
                        server.node_id().clone(),
                        ClusterNodeName::parse("client").assured("fixture names are valid"),
                    ]));
                    ready.send_replace(true);
                    wait_until_done(&mut done).await;
                    server.shutdown(teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        let client_finished = finished.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let arrivals = arrivals_rx.clone();
            let release = release.clone();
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
                    client.replace_live_nodes(&BTreeSet::from([
                        client.node_id().clone(),
                        server.clone(),
                    ]));
                    wait_for(&mut ready).await;
                    register_peer(&client, "server").await;
                    wait_for_link(&client, &server, true).await;
                    let request = nervix_primitives::task::spawn({
                        let client = client.clone();
                        let server = server.clone();
                        async move {
                            let answer = client
                                .retry::<HeldRequest>(&server)
                                .until_answered(|| client.request(&server, HeldRequest))
                                .await;
                            (answer, Instant::now())
                        }
                    });
                    let mut reached = arrivals.clone();
                    nervix_primitives::time::timeout(
                        HOST_DEADLINE,
                        reached.wait_for(|count| *count == 1),
                    )
                    .await
                    .assured("the first arrival reaches the server")
                    .assured("the server's arrivals stay published");
                    turmoil::partition("client", "server");
                    trace.record("client", "partitioned under the held request");
                    wait_for_link(&client, &server, false).await;
                    let lost = Instant::now();
                    nervix_primitives::time::sleep(Duration::from_secs(10)).await;
                    assert_eq!(
                        *arrivals.borrow(),
                        1,
                        "a request whose link is down is not sent again"
                    );
                    assert!(lost.elapsed() >= Duration::from_secs(10));
                    turmoil::repair("client", "server");
                    trace.record("client", "link repaired");
                    wait_for_link(&client, &server, true).await;
                    let returned = Instant::now();
                    let (answer, answered) =
                        nervix_primitives::time::timeout(HOST_DEADLINE, request)
                            .await
                            .assured("the request sent again is answered")
                            .assured("the retrying task does not panic");
                    let answer = answer.assured("the request sent again is answered");
                    assert_eq!(answer, HeldResponse { arrival: 2 });
                    let resent_after = answered.saturating_duration_since(returned);
                    assert!(
                        resent_after < client.liveness().ping_interval(),
                        "the request went {resent_after:?} after its link returned"
                    );
                    trace.record(
                        "client",
                        "request sent again on the link's return was answered",
                    );
                    release.send_replace(true);
                    done.send_replace(true);
                    client.shutdown(teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            nervix_primitives::time::timeout(Duration::from_secs(85), async {
                while *finished.borrow() < 2 {
                    nervix_primitives::task::consume_budget().await;
                    finished
                        .changed()
                        .await
                        .assured("the fixture hosts remain alive");
                }
            })
            .await
            .assured("the link scenario hosts finish within their simulated budget");
            Ok(())
        });
    })
}

#[test]
fn a_member_leaving_ends_a_request_waiting_for_its_link() {
    Scenario {
        name: "member leaving ends a request waiting for its link",
        fault_plan: "hold the first arrival of a retried request, partition client and server \
                     until liveness closes the connection, then drop the server from the client's \
                     membership",
        seeds: &[221],
    }
    .check(link_config, member_leaves_while_waiting);
}

fn member_leaves_while_waiting(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (arrivals, arrivals_rx) = watch::channel(0_usize);
    let (release, release_rx) = watch::channel(false);
    let (ready, ready_rx) = watch::channel(false);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_finished = finished.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let arrivals = arrivals.clone();
            let release = release_rx.clone();
            let ready = ready.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let server = bind("server", credentials, seed).await;
                    serve_held(&server, arrivals, release);
                    server.replace_live_nodes(&BTreeSet::from([
                        server.node_id().clone(),
                        ClusterNodeName::parse("client").assured("fixture names are valid"),
                    ]));
                    ready.send_replace(true);
                    wait_until_done(&mut done).await;
                    server.shutdown(teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        let client_finished = finished.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let arrivals = arrivals_rx.clone();
            let release = release.clone();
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
                    client.replace_live_nodes(&BTreeSet::from([
                        client.node_id().clone(),
                        server.clone(),
                    ]));
                    wait_for(&mut ready).await;
                    register_peer(&client, "server").await;
                    wait_for_link(&client, &server, true).await;
                    let request = nervix_primitives::task::spawn({
                        let client = client.clone();
                        let server = server.clone();
                        async move {
                            client
                                .retry::<HeldRequest>(&server)
                                .until_answered(|| client.request(&server, HeldRequest))
                                .await
                        }
                    });
                    let mut reached = arrivals.clone();
                    nervix_primitives::time::timeout(
                        HOST_DEADLINE,
                        reached.wait_for(|count| *count == 1),
                    )
                    .await
                    .assured("the first arrival reaches the server")
                    .assured("the server's arrivals stay published");
                    turmoil::partition("client", "server");
                    wait_for_link(&client, &server, false).await;
                    client.replace_live_nodes(&BTreeSet::from([client.node_id().clone()]));
                    trace.record("client", "the server left the client's membership");
                    let error = match nervix_primitives::time::timeout(HOST_DEADLINE, request)
                        .await
                        .assured("the member leaving ends the request")
                        .assured("the retrying task does not panic")
                    {
                        Err(error) => error,
                        Ok(_) => panic!("a request whose member left was answered"),
                    };
                    assert_eq!(
                        RetryEnd::of(&error),
                        Some(RetryEnd::MemberLeft),
                        "{error:?}"
                    );
                    assert_eq!(*arrivals.borrow(), 1, "the request was not sent again");
                    turmoil::repair("client", "server");
                    release.send_replace(true);
                    done.send_replace(true);
                    client.shutdown(teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            nervix_primitives::time::timeout(Duration::from_secs(85), async {
                while *finished.borrow() < 2 {
                    nervix_primitives::task::consume_budget().await;
                    finished
                        .changed()
                        .await
                        .assured("the fixture hosts remain alive");
                }
            })
            .await
            .assured("the link scenario hosts finish within their simulated budget");
            Ok(())
        });
    })
}

#[test]
fn a_peer_restarted_as_a_new_run_ends_a_request_addressed_to_its_earlier_run() {
    Scenario {
        name: "new run ends a request addressed to the earlier run",
        fault_plan: "hold the first arrival of a request addressed to the server's first run, \
                     restart the server transport at the same address as a new run, and end the \
                     request without reaching the new run",
        seeds: &[231],
    }
    .check(link_config, new_run_ends_waiting_request);
}

fn new_run_ends_waiting_request(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (arrivals, arrivals_rx) = watch::channel(0_usize);
    let (epochs, epochs_rx) = watch::channel(Vec::<u64>::new());
    let (restart, restart_rx) = watch::channel(false);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_finished = finished.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let arrivals = arrivals.clone();
            let epochs = epochs.clone();
            let mut restart = restart_rx.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    // The first run holds every arrival; the restart cuts what it holds.
                    let (_never, never) = watch::channel(false);
                    for incarnation in 0..2_u64 {
                        let server = bind(
                            "server",
                            credentials.clone(),
                            seed.checked_add(incarnation).assured("fixture seeds fit"),
                        )
                        .await;
                        serve_held(&server, arrivals.clone(), never.clone());
                        let epoch = server
                            .next_coordination_identity()
                            .assured("the fixture process can allocate an identity")
                            .process_epoch();
                        server.replace_live_nodes(&BTreeSet::from([
                            server.node_id().clone(),
                            ClusterNodeName::parse("client").assured("fixture names are valid"),
                        ]));
                        epochs.send_modify(|epochs| epochs.push(epoch));
                        if incarnation == 0 {
                            wait_until_done(&mut restart).await;
                            server
                                .shutdown(Some(
                                    nervix_interconnect::ExchangeDeadline::OperationCeiling(
                                        Instant::now() + Duration::from_millis(100),
                                    ),
                                ))
                                .await;
                        } else {
                            wait_until_done(&mut done).await;
                            server.shutdown(teardown_ceiling()).await;
                        }
                    }
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        let client_finished = finished.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let arrivals = arrivals_rx.clone();
            let mut epochs = epochs_rx.clone();
            let restart = restart.clone();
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
                    let server = ClusterNodeName::parse("server").assured("fixture name is valid");
                    client.replace_live_nodes(&BTreeSet::from([
                        client.node_id().clone(),
                        server.clone(),
                    ]));
                    nervix_primitives::time::timeout(
                        HOST_DEADLINE,
                        epochs.wait_for(|epochs| epochs.len() == 1),
                    )
                    .await
                    .assured("the first run listens within the fixture deadline")
                    .assured("the server's epochs stay published");
                    let first_run = epochs.borrow()[0];
                    register_peer(&client, "server").await;
                    wait_for_link(&client, &server, true).await;
                    let request = nervix_primitives::task::spawn({
                        let client = client.clone();
                        let server = server.clone();
                        async move {
                            client
                                .retry::<HeldRequest>(&server)
                                .to_run(first_run)
                                .until_answered(|| {
                                    client.request_to_process(&server, first_run, HeldRequest)
                                })
                                .await
                        }
                    });
                    let mut reached = arrivals.clone();
                    nervix_primitives::time::timeout(
                        HOST_DEADLINE,
                        reached.wait_for(|count| *count == 1),
                    )
                    .await
                    .assured("the first arrival reaches the first run")
                    .assured("the server's arrivals stay published");
                    restart.send_replace(true);
                    trace.record("client", "the server restarts as a new run");
                    let error = match nervix_primitives::time::timeout(HOST_DEADLINE, request)
                        .await
                        .assured("the new run ends the request")
                        .assured("the retrying task does not panic")
                    {
                        Err(error) => error,
                        Ok(_) => panic!("a request addressed to an ended run was answered"),
                    };
                    assert_eq!(RetryEnd::of(&error), Some(RetryEnd::RunEnded), "{error:?}");
                    assert_eq!(
                        *arrivals.borrow(),
                        1,
                        "the new run never received the request"
                    );
                    done.send_replace(true);
                    client.shutdown(teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            nervix_primitives::time::timeout(Duration::from_secs(85), async {
                while *finished.borrow() < 2 {
                    nervix_primitives::task::consume_budget().await;
                    finished
                        .changed()
                        .await
                        .assured("the fixture hosts remain alive");
                }
            })
            .await
            .assured("the link scenario hosts finish within their simulated budget");
            Ok(())
        });
    })
}

/// How many dials of the client's management slot have failed so far.
fn management_dial_failure_count(client: &Transport) -> u64 {
    let counters = client.snapshot().counters;
    let mut total = 0_u64;
    for failures in counters.connection_failures[PoolClass::Management.index()] {
        total = total
            .checked_add(failures)
            .assured("the fixture dials a bounded number of times");
    }
    total
}

/// The simulated instants, until `until`, at which the client's management slot failed a dial
/// after this call began, read every millisecond from its failure counters.
async fn management_dial_failures(client: &Transport, until: Instant) -> Vec<Instant> {
    let mut failures = Vec::new();
    let mut counted = management_dial_failure_count(client);
    while Instant::now() < until {
        nervix_primitives::task::consume_budget().await;
        let total = management_dial_failure_count(client);
        while counted < total {
            failures.push(Instant::now());
            counted = counted
                .checked_add(1)
                .assured("the fixture dials a bounded number of times");
        }
        nervix_primitives::time::sleep(Duration::from_millis(1)).await;
    }
    failures
}

#[test]
fn a_refused_peer_is_dialled_on_the_back_off_and_at_the_least_spacing_when_reported_live_again() {
    Scenario {
        name: "dials towards a refusing peer",
        fault_plan: "register a peer whose host listens on no interconnect port, count the \
                     client's management dials for thirty seconds, then report the peer live \
                     again and count the next dial",
        seeds: &[241],
    }
    .check(link_config, dials_towards_a_refusing_peer);
}

fn dials_towards_a_refusing_peer(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let client_credentials = authority.issue("client");
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_finished = finished.clone();
        simulation.host("server", move || {
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            async move {
                // The host listens on nothing, so every dial is refused, for as long as the
                // client counts its dials.
                nervix_primitives::time::timeout(
                    Duration::from_secs(80),
                    done.wait_for(|done| *done),
                )
                .await
                .assured("the client finishes counting within the simulated deadline")
                .assured("the client's signal stays published");
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                Ok(())
            }
        });
        let client_finished = finished.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let done = done.clone();
            let finished = client_finished.clone();
            let trace = trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let client = bind("client", credentials, seed).await;
                    let server = ClusterNodeName::parse("server").assured("fixture name is valid");
                    let endpoint = NodeEndpoint::new("server", PORT);
                    client.replace_live_nodes(&BTreeSet::from([
                        client.node_id().clone(),
                        server.clone(),
                    ]));
                    let started = Instant::now();
                    register_peer(&client, "server").await;
                    let failures =
                        management_dial_failures(&client, started + Duration::from_secs(30)).await;
                    // A refused dial ends at once, so each pause separates two dials: 200ms at
                    // first, doubling to five seconds.
                    let mut expected = Duration::from_millis(200);
                    for pair in failures.windows(2) {
                        let spacing = pair[1].saturating_duration_since(pair[0]);
                        assert!(
                            spacing >= expected,
                            "two dials {spacing:?} apart, below the {expected:?} pause"
                        );
                        expected = expected
                            .checked_mul(2)
                            .assured("the expected pause fits")
                            .min(Duration::from_secs(5));
                    }
                    assert!(
                        failures.len() <= 11,
                        "{} dials in thirty seconds towards a refusing peer",
                        failures.len()
                    );
                    trace.record("client", format!("{} refused dials in 30s", failures.len()));

                    // The peer is kept through its silence and leaves the live set, then
                    // membership reports it live again: its slot dials at the least spacing
                    // instead of waiting out its five-second pause.
                    client.keep_outbound_targets(&BTreeMap::from([(server.clone(), endpoint)]));
                    client.replace_live_nodes(&BTreeSet::from([client.node_id().clone()]));
                    let last = *failures.last().assured("a refusing peer was dialled");
                    let reported = Instant::now();
                    client.replace_live_nodes(&BTreeSet::from([
                        client.node_id().clone(),
                        server.clone(),
                    ]));
                    let next =
                        management_dial_failures(&client, reported + Duration::from_secs(1)).await;
                    let redial = *next
                        .first()
                        .assured("a member reported live again is dialled");
                    assert!(
                        redial.saturating_duration_since(last) >= Duration::from_millis(200),
                        "a redial came sooner than the least spacing"
                    );
                    assert!(
                        redial.saturating_duration_since(reported) < Duration::from_millis(250),
                        "a member reported live again waited out its pause"
                    );
                    trace.record(
                        "client",
                        "a member reported live again was dialled at the least spacing",
                    );

                    // A kept member heard from again, and a member that stops being kept, end the
                    // slot's pause the same way.
                    for signal in ["heard from", "no longer kept"] {
                        nervix_primitives::time::sleep(Duration::from_secs(1)).await;
                        let signalled = Instant::now();
                        match signal {
                            "heard from" => {
                                client.register_outbound_target(
                                    server.clone(),
                                    NodeEndpoint::new("server", PORT),
                                );
                            }
                            _ => client.keep_outbound_targets(&BTreeMap::new()),
                        }
                        let next =
                            management_dial_failures(&client, signalled + Duration::from_secs(1))
                                .await;
                        let redial = *next.first().assured("a signalled member is dialled again");
                        assert!(
                            redial.saturating_duration_since(signalled)
                                < Duration::from_millis(250),
                            "a member {signal} waited out its pause"
                        );
                    }
                    trace.record(
                        "client",
                        "a kept member heard from and one no longer kept were dialled at once",
                    );
                    done.send_replace(true);
                    client.shutdown(teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            nervix_primitives::time::timeout(Duration::from_secs(85), async {
                while *finished.borrow() < 2 {
                    nervix_primitives::task::consume_budget().await;
                    finished
                        .changed()
                        .await
                        .assured("the fixture hosts remain alive");
                }
            })
            .await
            .assured("the dial scenario hosts finish within their simulated budget");
            Ok(())
        });
    })
}

/// How many dials of the client's management slot have been made so far, failed or established.
fn management_dial_count(client: &Transport) -> u64 {
    let established =
        client.snapshot().counters.connections_established[PoolClass::Management.index()];
    management_dial_failure_count(client)
        .checked_add(established)
        .assured("the fixture dials a bounded number of times")
}

#[test]
fn a_flapping_peer_is_dialled_no_sooner_than_the_least_spacing() {
    Scenario {
        name: "dials towards a flapping peer",
        fault_plan: "run the server transport for one second and stop it for one second, five \
                     times, and record every dial of the client's management slot",
        seeds: &[251],
    }
    .check(link_config, dials_towards_a_flapping_peer);
}

fn dials_towards_a_flapping_peer(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (stopped, stopped_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_finished = finished.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let stopped = stopped.clone();
            let finished = server_finished.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    for incarnation in 0..5_u64 {
                        let server = bind(
                            "server",
                            credentials.clone(),
                            seed.checked_add(incarnation).assured("fixture seeds fit"),
                        )
                        .await;
                        server.replace_live_nodes(&BTreeSet::from([
                            server.node_id().clone(),
                            ClusterNodeName::parse("client").assured("fixture names are valid"),
                        ]));
                        nervix_primitives::time::sleep(Duration::from_secs(1)).await;
                        server
                            .shutdown(Some(
                                nervix_interconnect::ExchangeDeadline::OperationCeiling(
                                    Instant::now() + Duration::from_millis(100),
                                ),
                            ))
                            .await;
                        nervix_primitives::time::sleep(Duration::from_secs(1)).await;
                    }
                    stopped.send_replace(true);
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        let client_finished = finished.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let stopped = stopped_rx.clone();
            let finished = client_finished.clone();
            let trace = trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let client = bind(
                        "client",
                        credentials,
                        seed.checked_add(9).assured("fixture seeds fit"),
                    )
                    .await;
                    let server = ClusterNodeName::parse("server").assured("fixture name is valid");
                    client.replace_live_nodes(&BTreeSet::from([
                        client.node_id().clone(),
                        server.clone(),
                    ]));
                    register_peer(&client, "server").await;
                    let mut dials = Vec::new();
                    let mut counted = management_dial_count(&client);
                    let watched = async {
                        while !*stopped.borrow() {
                            nervix_primitives::task::consume_budget().await;
                            let total = management_dial_count(&client);
                            while counted < total {
                                dials.push(Instant::now());
                                counted = counted
                                    .checked_add(1)
                                    .assured("the fixture dials a bounded number of times");
                            }
                            nervix_primitives::time::sleep(Duration::from_millis(1)).await;
                        }
                    };
                    nervix_primitives::time::timeout(Duration::from_secs(60), watched)
                        .await
                        .assured("the flapping server stops within the simulated deadline");
                    let least_spacing = Duration::from_millis(200);
                    for pair in dials.windows(2) {
                        let spacing = pair[1].saturating_duration_since(pair[0]);
                        assert!(
                            spacing >= least_spacing,
                            "two dials of one slot {spacing:?} apart, below the least spacing"
                        );
                    }
                    let established = client.snapshot().counters.connections_established
                        [PoolClass::Management.index()];
                    assert!(established >= 1, "the client reached the flapping server");
                    trace.record(
                        "client",
                        format!(
                            "{} dials, {established} established, towards a flapping peer",
                            dials.len()
                        ),
                    );
                    client.shutdown(teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            nervix_primitives::time::timeout(Duration::from_secs(85), async {
                while *finished.borrow() < 2 {
                    nervix_primitives::task::consume_budget().await;
                    finished
                        .changed()
                        .await
                        .assured("the fixture hosts remain alive");
                }
            })
            .await
            .assured("the flapping scenario hosts finish within their simulated budget");
            Ok(())
        });
    })
}

/// The record acknowledgement of `ack_id` that the client owes the run of the server that
/// registered it.
fn owed_acknowledgement(server: &ClusterNodeName, ack_id: u64) -> Envelope {
    let registration = RemoteAckRegistration {
        ack_id,
        registrar: ClusterNodeIdentity::new(server.clone(), ClusterNodeIncarnation::new(1)),
    };
    Envelope::Ack(registration.resolution(RemoteAckOutcome::Ack))
}

/// What the client's sends of one envelope came to, and when.
type Returned = (Result<(), Undelivered>, Instant);

/// Returns `envelope` to `server` until it is delivered, as a node returns a record
/// acknowledgement, and reports what the sends came to and when.
fn return_until_delivered(
    client: &Transport,
    server: &ClusterNodeName,
    envelope: Envelope,
) -> JoinHandle<Returned> {
    let client = client.clone();
    let server = server.clone();
    nervix_primitives::task::spawn(async move {
        let delivered = client
            .retry_envelope(&server, &envelope)
            .until_delivered(|| client.send(&server, envelope.clone()))
            .await;
        (delivered, Instant::now())
    })
}

/// One acknowledgement a run of the server took from its incoming queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Taken {
    run: u64,
    ack_id: u64,
}

/// Publishes every acknowledgement `incoming` hands the server's run `run`, until its transport
/// closes the queue.
async fn take_acknowledgements(
    mut incoming: mpsc::Receiver<ReceivedEnvelope>,
    run: u64,
    taken: watch::Sender<Vec<Taken>>,
) {
    while let Some(received) = incoming.recv().await {
        nervix_primitives::task::consume_budget().await;
        if let Envelope::Ack(ack) = received.envelope {
            taken.send_modify(|taken| {
                taken.push(Taken {
                    run,
                    ack_id: ack.registration.ack_id,
                });
            });
        }
    }
}

/// The server host of the acknowledgement scenarios: one run that keeps the client live, takes
/// every acknowledgement it receives, and stops once the client is done.
fn serve_acknowledgements(
    simulation: &mut turmoil::Sim<'_>,
    seed: u64,
    credentials: Credentials,
    taken: watch::Sender<Vec<Taken>>,
    ready: watch::Sender<bool>,
    done: watch::Receiver<bool>,
    finished: watch::Sender<usize>,
) {
    simulation.host("server", move || {
        let credentials = credentials.clone();
        let taken = taken.clone();
        let ready = ready.clone();
        let mut done = done.clone();
        let finished = finished.clone();
        async move {
            let result = HostSupervisor::run(async move {
                let (server, incoming) = bind_with_incoming("server", credentials, seed).await;
                drop(nervix_primitives::task::spawn(take_acknowledgements(
                    incoming, 0, taken,
                )));
                server.replace_live_nodes(&BTreeSet::from([
                    server.node_id().clone(),
                    ClusterNodeName::parse("client").assured("fixture names are valid"),
                ]));
                ready.send_replace(true);
                wait_until_done(&mut done).await;
                server.shutdown(teardown_ceiling()).await;
                Ok::<(), io::Error>(())
            })
            .await;
            finished.send_modify(|count| {
                *count = count.checked_add(1).assured("the fixture has two hosts");
            });
            result
        }
    });
}

/// The observer that ends an acknowledgement scenario once both of its hosts finished.
fn observe_both_hosts(simulation: &mut turmoil::Sim<'_>, mut finished: watch::Receiver<usize>) {
    simulation.client("observer", async move {
        nervix_primitives::time::timeout(Duration::from_secs(85), async {
            while *finished.borrow() < 2 {
                nervix_primitives::task::consume_budget().await;
                finished
                    .changed()
                    .await
                    .assured("the fixture hosts remain alive");
            }
        })
        .await
        .assured("the link scenario hosts finish within their simulated budget");
        Ok(())
    });
}

/// Binds the client host's transport once the server listens, keeps the server live, and waits
/// until its link to the server can carry an acknowledgement.
async fn connected_client(credentials: Credentials, seed: u64) -> (Transport, ClusterNodeName) {
    let client = bind(
        "client",
        credentials,
        seed.checked_add(1).assured("fixture seeds fit"),
    )
    .await;
    let server = ClusterNodeName::parse("server").assured("fixture name is valid");
    client.replace_live_nodes(&BTreeSet::from([client.node_id().clone(), server.clone()]));
    register_peer(&client, "server").await;
    wait_for_link(&client, &server, true).await;
    (client, server)
}

/// Partitions the client from the server, so the acknowledgement the client returns next is lost
/// on its way, and waits until liveness closes the connection that carried it.
async fn lose_link_under_the_next_acknowledgement(
    client: &Transport,
    server: &ClusterNodeName,
    envelope: Envelope,
) -> JoinHandle<Returned> {
    // The connection stays registered until liveness closes it, so the acknowledgement leases a
    // stream on it and its send fails on the way.
    turmoil::partition("client", "server");
    let returned = return_until_delivered(client, server, envelope);
    wait_for_link(client, server, false).await;
    returned
}

#[test]
fn an_acknowledgement_whose_link_breaks_is_sent_again_when_the_link_returns() {
    Scenario {
        name: "acknowledgement sent again when its link returns",
        fault_plan: "partition client and server under a record acknowledgement the client \
                     returns, until liveness closes the connection, repair, and deliver the \
                     acknowledgement sent again over the new connection",
        seeds: &[251, 252],
    }
    .check(link_config, acknowledgement_resent_on_link_return);
}

fn acknowledgement_resent_on_link_return(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (taken, taken_rx) = watch::channel(Vec::<Taken>::new());
    let (ready, ready_rx) = watch::channel(false);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        serve_acknowledgements(
            simulation,
            seed,
            server_credentials,
            taken,
            ready,
            done_rx,
            finished.clone(),
        );
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let mut taken = taken_rx.clone();
            let mut ready = ready_rx.clone();
            let done = done.clone();
            let finished = finished.clone();
            let trace = trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    wait_for(&mut ready).await;
                    let (client, server) = connected_client(credentials, seed).await;
                    let returned = lose_link_under_the_next_acknowledgement(
                        &client,
                        &server,
                        owed_acknowledgement(&server, 7),
                    )
                    .await;
                    trace.record("client", "the link broke under the acknowledgement");
                    nervix_primitives::time::sleep(Duration::from_secs(10)).await;
                    assert!(
                        !returned.is_finished(),
                        "an acknowledgement whose link is down is not delivered"
                    );
                    assert!(
                        taken.borrow().is_empty(),
                        "the server took an acknowledgement its link never carried"
                    );
                    turmoil::repair("client", "server");
                    wait_for_link(&client, &server, true).await;
                    let link_returned = Instant::now();
                    let (delivered, ended) =
                        nervix_primitives::time::timeout(HOST_DEADLINE, returned)
                            .await
                            .assured("the acknowledgement sent again is delivered")
                            .assured("the returning task does not panic");
                    delivered.assured("the acknowledgement sent again is delivered");
                    let resent_after = ended.saturating_duration_since(link_returned);
                    assert!(
                        resent_after < client.liveness().ping_interval(),
                        "the acknowledgement went {resent_after:?} after its link returned"
                    );
                    nervix_primitives::time::timeout(
                        HOST_DEADLINE,
                        taken.wait_for(|taken| !taken.is_empty()),
                    )
                    .await
                    .assured("the server takes the acknowledgement it answered")
                    .assured("the server's acknowledgements stay published");
                    assert_eq!(*taken.borrow(), vec![Taken { run: 0, ack_id: 7 }]);
                    trace.record(
                        "client",
                        "the acknowledgement went again when its link returned",
                    );
                    done.send_replace(true);
                    client.shutdown(teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        observe_both_hosts(simulation, finished_rx);
    })
}

#[test]
fn a_member_leaving_ends_an_acknowledgement_waiting_for_its_link() {
    Scenario {
        name: "member leaving ends an acknowledgement waiting for its link",
        fault_plan: "partition client and server under a record acknowledgement the client \
                     returns, until liveness closes the connection, then drop the server from the \
                     client's membership",
        seeds: &[261],
    }
    .check(link_config, member_leaves_while_an_acknowledgement_waits);
}

fn member_leaves_while_an_acknowledgement_waits(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (taken, taken_rx) = watch::channel(Vec::<Taken>::new());
    let (ready, ready_rx) = watch::channel(false);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        serve_acknowledgements(
            simulation,
            seed,
            server_credentials,
            taken,
            ready,
            done_rx,
            finished.clone(),
        );
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let taken = taken_rx.clone();
            let mut ready = ready_rx.clone();
            let done = done.clone();
            let finished = finished.clone();
            let trace = trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    wait_for(&mut ready).await;
                    let (client, server) = connected_client(credentials, seed).await;
                    let returned = lose_link_under_the_next_acknowledgement(
                        &client,
                        &server,
                        owed_acknowledgement(&server, 7),
                    )
                    .await;
                    client.replace_live_nodes(&BTreeSet::from([client.node_id().clone()]));
                    trace.record("client", "the server left the client's membership");
                    let (delivered, _ended) =
                        nervix_primitives::time::timeout(HOST_DEADLINE, returned)
                            .await
                            .assured("the member leaving ends the acknowledgement's sends")
                            .assured("the returning task does not panic");
                    let ended = delivered
                        .err()
                        .assured("an acknowledgement whose member left is not delivered");
                    assert_eq!(ended.end, RetryEnd::MemberLeft, "{ended:?}");
                    assert!(
                        taken.borrow().is_empty(),
                        "the acknowledgement was not sent again"
                    );
                    turmoil::repair("client", "server");
                    done.send_replace(true);
                    client.shutdown(teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        observe_both_hosts(simulation, finished_rx);
    })
}

#[test]
fn an_acknowledgement_owed_to_a_restarted_peer_reaches_its_new_run() {
    Scenario {
        name: "acknowledgement owed to a restarted peer reaches its new run",
        fault_plan: "partition client and server under a record acknowledgement the client \
                     returns, until liveness closes the connection, restart the server transport \
                     at the same address as a new run, repair, and deliver the acknowledgement to \
                     the new run",
        seeds: &[271],
    }
    .check(link_config, acknowledgement_reaches_a_restarted_peer);
}

fn acknowledgement_reaches_a_restarted_peer(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (taken, taken_rx) = watch::channel(Vec::<Taken>::new());
    let (runs, runs_rx) = watch::channel(0_u64);
    let (restart, restart_rx) = watch::channel(false);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_finished = finished.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let taken = taken.clone();
            let runs = runs.clone();
            let mut restart = restart_rx.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    for run in 0..2_u64 {
                        let (server, incoming) = bind_with_incoming(
                            "server",
                            credentials.clone(),
                            seed.checked_add(run).assured("fixture seeds fit"),
                        )
                        .await;
                        drop(nervix_primitives::task::spawn(take_acknowledgements(
                            incoming,
                            run,
                            taken.clone(),
                        )));
                        server.replace_live_nodes(&BTreeSet::from([
                            server.node_id().clone(),
                            ClusterNodeName::parse("client").assured("fixture names are valid"),
                        ]));
                        runs.send_replace(run.checked_add(1).assured("the server runs twice"));
                        if run == 0 {
                            wait_until_done(&mut restart).await;
                        } else {
                            wait_until_done(&mut done).await;
                        }
                        server.shutdown(teardown_ceiling()).await;
                    }
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let mut taken = taken_rx.clone();
            let mut runs = runs_rx.clone();
            let restart = restart.clone();
            let done = done.clone();
            let finished = finished.clone();
            let trace = trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    nervix_primitives::time::timeout(
                        HOST_DEADLINE,
                        runs.wait_for(|runs| *runs == 1),
                    )
                    .await
                    .assured("the first run listens within the fixture deadline")
                    .assured("the server's runs stay published");
                    let (client, server) = connected_client(credentials, seed).await;
                    let returned = lose_link_under_the_next_acknowledgement(
                        &client,
                        &server,
                        owed_acknowledgement(&server, 7),
                    )
                    .await;
                    restart.send_replace(true);
                    nervix_primitives::time::timeout(
                        HOST_DEADLINE,
                        runs.wait_for(|runs| *runs == 2),
                    )
                    .await
                    .assured("the new run listens within the fixture deadline")
                    .assured("the server's runs stay published");
                    trace.record("client", "the server restarted as a new run");
                    turmoil::repair("client", "server");
                    let (delivered, _ended) =
                        nervix_primitives::time::timeout(Duration::from_secs(60), returned)
                            .await
                            .assured("the acknowledgement reaches the new run")
                            .assured("the returning task does not panic");
                    delivered.assured("the new run takes the acknowledgement");
                    nervix_primitives::time::timeout(
                        HOST_DEADLINE,
                        taken.wait_for(|taken| !taken.is_empty()),
                    )
                    .await
                    .assured("the new run takes the acknowledgement it answered")
                    .assured("the server's acknowledgements stay published");
                    assert_eq!(*taken.borrow(), vec![Taken { run: 1, ack_id: 7 }]);
                    done.send_replace(true);
                    client.shutdown(teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        observe_both_hosts(simulation, finished_rx);
    })
}
