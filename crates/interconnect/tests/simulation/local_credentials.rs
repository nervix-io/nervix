//! A transport offered credentials its peers would refuse keeps the ones it works with.
//!
//! Layer: test harness.
//! - **Owns.** A refused and an accepted credential replacement on a live transport, and the peer
//!   handshakes after each.
//! - **Depends on.** The production transport, its credential validation and simulated hosts.
//! - **Must not know.** Runtime graphs, gossip, or Raft.

use error_stack::Report;
use nervix_interconnect::TlsConfigError;

use super::*;

#[test]
fn a_refused_replacement_leaves_peers_authenticating_the_working_credentials() {
    Scenario {
        name: "refused credential replacement before a fresh peer handshake",
        fault_plan: "offer the server a replacement whose anchors issued none of its \
                     certificates, dial it from a peer that trusts its working anchors, then \
                     replace its credentials validly and dial it again",
        seeds: &[171, 173],
    }
    .check(config, refuse_then_authenticate);
}

/// The category of a refused replacement, without the certificates it names.
fn refusal(error: &Report<TransportError>) -> String {
    match error.downcast_ref::<TlsConfigError>() {
        Some(TlsConfigError::LocalCertificatePath { role, failure }) => {
            format!("the {role} path failed: {failure:?}")
        }
        Some(other) => format!("refused: {other}"),
        None => format!("failed outside validation: {}", error.current_context()),
    }
}

fn refuse_then_authenticate(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let server_trace = run.trace();
    let client_trace = run.trace();
    let authority = Authority::new();
    let unrelated = Authority::new();
    let server_credentials = authority.issue("server");
    let unrelated_anchors = Credentials {
        ca: unrelated.certificate.pem(),
        ..server_credentials.clone()
    };
    let reissued = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (ready, mut ready_rx) = watch::channel(false);
    let (answered, answered_rx) = watch::channel(false);
    let (replaced, mut replaced_rx) = watch::channel(false);
    let (done, done_rx) = watch::channel(false);
    run.simulate(move |simulation| {
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let unrelated_anchors = unrelated_anchors.clone();
            let reissued = reissued.clone();
            let ready = ready.clone();
            let mut answered = answered_rx.clone();
            let replaced = replaced.clone();
            let mut done = done_rx.clone();
            let trace = server_trace.clone();
            async move {
                HostSupervisor::run(async move {
                    let server = bind("server", credentials, seed).await;
                    server
                        .register_handler::<LivenessRequest, _, _>(|context, _| async move {
                            LivenessResponse {
                                peer: context.peer_node_id().clone(),
                            }
                        })
                        .assured("the fixture registers the liveness probe once");
                    let trust_root = server.local_prerequisites().trust_root;
                    let error = server
                        .replace_tls(unrelated_anchors.bundle())
                        .await
                        .expect_err("a replacement its anchors did not issue must be refused");
                    trace.record(
                        "server",
                        format!("refused a replacement: {}", refusal(&error)),
                    );
                    assert_eq!(server.local_prerequisites().trust_root, trust_root);
                    ready.send_replace(true);

                    wait_for(&mut answered).await;
                    server
                        .replace_tls(reissued.bundle())
                        .await
                        .assured("credentials its own authority reissued replace the old ones");
                    trace.record("server", "adopted the reissued credentials");
                    replaced.send_replace(true);

                    done.wait_for(|finished| *finished)
                        .await
                        .assured("the dialing fixture signals when it has finished");
                    server.shutdown(teardown_ceiling()).await;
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

                client
                    .request(&peer, LivenessRequest)
                    .await
                    .assured("the server authenticates with the credentials it kept");
                client_trace.record(
                    "client",
                    "the server answered over a handshake made after the refusal",
                );
                answered.send_replace(true);

                wait_for(&mut replaced_rx).await;
                client
                    .request(&peer, LivenessRequest)
                    .await
                    .assured("the server authenticates with its reissued credentials");
                client_trace.record("client", "the server answered after its valid replacement");
                done.send_replace(true);
                client.shutdown(teardown_ceiling()).await;
                Ok::<(), io::Error>(())
            })
            .await
        });
    })
}
