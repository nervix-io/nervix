//! Replacement of one peer connection while its admitted exchange still awaits an answer.
//!
//! Layer: test harness.
//! - **Owns.** The ordering of admission, target replacement and release of the carried exchange.
//! - **Depends on.** The production transport and its simulated hosts.
//! - **Must not know.** Runtime graphs, gossip, or Raft.

use super::*;

#[derive(Debug, Archive, Serialize, Deserialize)]
struct HeldProbe;

impl InterconnectRequest for HeldProbe {
    type Response = LivenessResponse;

    const NAME: &'static str = "simulation_held_probe";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Discovery;
}

#[test]
fn a_replacement_carries_new_exchanges_while_its_predecessor_drains() {
    Scenario {
        name: "connection replacement while its predecessor drains",
        fault_plan: "hold a management answer, replace the published target with a fresh pool at \
                     the same endpoint, and require another management answer before releasing \
                     the first",
        seeds: &[141, 143],
    }
    .check(config, replace_while_draining);
}

fn replace_while_draining(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let options = TransportOptions::default();
    let replacement_budget = options
        .connection_setup_timeout
        .checked_add(options.reconnect_backoff)
        .assured("the fixture's connection setup and initial retry fit a duration");
    let server_trace = run.trace();
    let client_trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (ready, mut ready_rx) = watch::channel(false);
    let (admitted, mut admitted_rx) = watch::channel(false);
    let (release, release_rx) = watch::channel(false);
    let (done, done_rx) = watch::channel(false);
    let (server_stopped, mut server_stopped_rx) = watch::channel(false);
    run.simulate(move |simulation| {
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let ready = ready.clone();
            let admitted = admitted.clone();
            let release = release_rx.clone();
            let mut done = done_rx.clone();
            let stopped = server_stopped.clone();
            let trace = server_trace.clone();
            async move {
                HostSupervisor::run(async move {
                    let server = bind("server", credentials, seed).await;
                    server
                        .register_handler::<HeldProbe, _, _>(move |context, _| {
                            let admitted = admitted.clone();
                            let mut release = release.clone();
                            async move {
                                admitted.send_replace(true);
                                wait_for(&mut release).await;
                                LivenessResponse {
                                    peer: context.peer_node_id().clone(),
                                }
                            }
                        })
                        .assured("the fixture registers the held request once");
                    server
                        .register_handler::<LivenessRequest, _, _>(|context, _| async move {
                            LivenessResponse {
                                peer: context.peer_node_id().clone(),
                            }
                        })
                        .assured("the fixture registers the liveness probe once");
                    ready.send_replace(true);
                    done.wait_for(|finished| *finished)
                        .await
                        .assured("the dialing fixture signals when it has finished");
                    server.shutdown(teardown_ceiling()).await;
                    assert_eq!(
                        server
                            .snapshot()
                            .connections
                            .iter()
                            .flatten()
                            .sum::<usize>(),
                        0
                    );
                    trace.record("server", "transport released both connections");
                    stopped.send_replace(true);
                    Ok::<(), io::Error>(())
                })
                .await
            }
        });
        simulation.client("client", async move {
            HostSupervisor::run(async move {
                let client = bind("client", client_credentials, seed).await;
                let peer = ClusterNodeName::parse("server").assured("fixture name is valid");
                let live = BTreeSet::from([client.node_id().clone(), peer.clone()]);
                client.replace_live_nodes(&live);
                wait_for(&mut ready_rx).await;
                register_peer(&client, "server").await;

                let carrying = client.clone();
                let held_peer = peer.clone();
                let held = nervix_primitives::task::spawn(async move {
                    carrying.request(&held_peer, HeldProbe).await
                });
                wait_for(&mut admitted_rx).await;
                client_trace.record(
                    "client",
                    "the originating connection carries a held exchange",
                );

                client.replace_outbound_targets(&Default::default());
                client.restore_outbound_target(peer.clone(), NodeEndpoint::new("server", PORT));
                let answer = nervix_primitives::time::timeout(
                    replacement_budget,
                    client.request(&peer, LivenessRequest),
                )
                .await;
                let predecessor_was_draining = !held.is_finished();
                if matches!(&answer, Ok(Ok(_))) {
                    client_trace.record(
                        "client",
                        "new management exchange finished on the replacement",
                    );
                }

                release.send_replace(true);
                let preceding_answer = held.await;
                let local_node = client.node_id().clone();
                client.shutdown(teardown_ceiling()).await;
                assert_eq!(
                    client
                        .snapshot()
                        .connections
                        .iter()
                        .flatten()
                        .sum::<usize>(),
                    0
                );
                done.send_replace(true);
                wait_for(&mut server_stopped_rx).await;
                let answer = match answer {
                    Ok(Ok(answer)) => answer,
                    Ok(Err(error)) => return Err(io::Error::other(error)),
                    Err(_) => {
                        return Err(io::Error::other(
                            "the replacement never answered while its predecessor held the \
                             discovery exchange",
                        ));
                    }
                };
                assert_eq!(answer.peer, local_node);
                assert!(
                    predecessor_was_draining,
                    "the predecessor held its exchange"
                );
                let preceding_answer = preceding_answer
                    .assured("the held request task is joined")
                    .assured("the predecessor delivered its original answer");
                assert_eq!(preceding_answer.peer, local_node);
                Ok::<(), io::Error>(())
            })
            .await
        });
    })
}
