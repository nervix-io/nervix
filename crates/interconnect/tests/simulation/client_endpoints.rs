//! A serving node's wait for the client endpoints another node executes, held by that node until
//! one starts, across a partition that breaks the link under it.
//!
//! Layer: test harness.
//! - **Owns.** The `client_endpoints_awaited` exchange: held with no deadline of its own, sent
//!   again when the link returns, and answered with exactly the awaited endpoints that execute.
//! - **Depends on.** The production transport, its request retries and member links, the
//!   production request and answer shapes, and the bounded simulation fixture.
//! - **Must not know.** Sessions, refusals or how a node runs an endpoint.

use nervix_interconnect::{
    ClientEndpoint, ClientEndpointEntity, ClientEndpointsAwaitedRequest,
    ClientEndpointsAwaitedResponse,
};
use nervix_models::{DomainName, EmitterName, IngestorName};

use super::*;

fn link_config(seed: u64) -> SimulationConfig {
    let mut config = config(seed);
    config.bounds.simulated_duration = Duration::from_secs(90);
    config.bounds.max_steps =
        NonZeroUsize::new(200_000).assured("the scenario's step limit is nonzero");
    config
}

fn awaited() -> Vec<ClientEndpoint> {
    let domain = DomainName::parse("orders").assured("fixture names are valid");
    vec![
        ClientEndpoint {
            domain: domain.clone(),
            entity: ClientEndpointEntity::Ingestor(
                IngestorName::parse("intake").assured("fixture names are valid"),
            ),
        },
        ClientEndpoint {
            domain,
            entity: ClientEndpointEntity::Emitter(
                EmitterName::parse("outlet").assured("fixture names are valid"),
            ),
        },
    ]
}

/// Answers the awaited request once `executing` names one of its endpoints, with those it names.
/// `arrivals` counts every arrival.
fn serve_awaited(
    server: &Transport,
    arrivals: watch::Sender<usize>,
    executing: watch::Receiver<Vec<ClientEndpoint>>,
) {
    server
        .register_handler::<ClientEndpointsAwaitedRequest, _, _>(move |_context, request| {
            arrivals.send_modify(|count| {
                *count = count
                    .checked_add(1)
                    .assured("the fixture sends few requests");
            });
            let mut executing = executing.clone();
            async move {
                loop {
                    nervix_primitives::task::consume_budget().await;
                    let answered = executing
                        .borrow_and_update()
                        .iter()
                        .filter(|endpoint| request.endpoints.contains(endpoint))
                        .cloned()
                        .collect::<Vec<_>>();
                    if !answered.is_empty() {
                        return ClientEndpointsAwaitedResponse {
                            executing: answered,
                        };
                    }
                    if executing.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                }
            }
        })
        .assured("the fixture registers its handler once");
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

#[test]
fn an_awaited_client_endpoint_is_answered_once_it_executes_across_a_broken_link() {
    Scenario {
        name: "awaited client endpoint answered across a broken link",
        fault_plan: "hold the awaited request while no endpoint executes, partition client and \
                     server until liveness closes the connection, repair, then start one of the \
                     awaited endpoints on the server",
        seeds: &[661, 663],
    }
    .check(link_config, awaited_across_a_broken_link);
}

fn awaited_across_a_broken_link(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (arrivals, arrivals_rx) = watch::channel(0_usize);
    let (executing, executing_rx) = watch::channel(Vec::<ClientEndpoint>::new());
    let (ready, ready_rx) = watch::channel(false);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_finished = finished.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let arrivals = arrivals.clone();
            let executing = executing_rx.clone();
            let ready = ready.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let server = bind("server", credentials, seed).await;
                    serve_awaited(&server, arrivals, executing);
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
            let executing = executing.clone();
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
                    let request = ClientEndpointsAwaitedRequest {
                        endpoints: awaited(),
                    };
                    let asking = nervix_primitives::task::spawn({
                        let client = client.clone();
                        let server = server.clone();
                        async move {
                            client
                                .retry::<ClientEndpointsAwaitedRequest>(&server)
                                .until_answered(|| client.request(&server, request.clone()))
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
                    // The server holds the request for as long as nothing it awaits executes.
                    nervix_primitives::time::sleep(Duration::from_secs(5)).await;
                    assert!(
                        !asking.is_finished(),
                        "nothing executes, so nothing answers"
                    );
                    trace.record("client", "the awaited request is held");
                    turmoil::partition("client", "server");
                    trace.record("client", "partitioned under the held request");
                    wait_for_link(&client, &server, false).await;
                    turmoil::repair("client", "server");
                    trace.record("client", "link repaired");
                    wait_for_link(&client, &server, true).await;
                    nervix_primitives::time::timeout(
                        HOST_DEADLINE,
                        reached.wait_for(|count| *count == 2),
                    )
                    .await
                    .assured("the request is sent again once the link returns")
                    .assured("the server's arrivals stay published");
                    assert!(
                        !asking.is_finished(),
                        "the request sent again is held as the first was"
                    );
                    let emitter = awaited().pop().assured("the fixture awaits two endpoints");
                    executing.send_replace(vec![emitter.clone()]);
                    trace.record("client", "one awaited endpoint started on the server");
                    let answer = nervix_primitives::time::timeout(HOST_DEADLINE, asking)
                        .await
                        .assured("an endpoint that starts answers the held request")
                        .assured("the asking task does not panic")
                        .assured("the request sent again is answered");
                    assert_eq!(
                        answer,
                        ClientEndpointsAwaitedResponse {
                            executing: vec![emitter],
                        },
                        "the answer names exactly the awaited endpoints that execute"
                    );
                    assert_eq!(*arrivals.borrow(), 2, "the request went twice, no more");
                    trace.record("client", "the awaited endpoint was answered");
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
            .assured("the scenario's hosts finish within their simulated budget");
            Ok(())
        });
    })
}
