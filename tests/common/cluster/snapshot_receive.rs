//! Test harness for snapshot receive admission through authenticated public interconnect APIs.
//! Owns: the probe transport, complete checkpoint oracle and scenario-owned memory hold.
//! Depends on: cluster credentials, typed snapshot operations, execution faults and public metrics.
//! Must not know: runtime maps, native checkpoint layouts or state installation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{
    FetchStateCheckpoint, StateCheckpointRead, StatePlacementEnvelope, StateSnapshotEnvelope,
    StateSyncRequest,
};
use nervix_primitives::{sync::oneshot, task::JoinHandle};
use nervix_recovery::Discarded as _;

use super::*;
use crate::common::{
    phase_deadline::PhaseDeadline, port_pool::next_port,
    snapshot_receive_memory::try_hold_snapshot_receive_memory,
};

struct SnapshotProbe {
    transport: Transport,
    end: oneshot::Sender<()>,
    cleanup: JoinHandle<()>,
}

struct SnapshotProbePort(u16);

impl Drop for SnapshotProbePort {
    fn drop(&mut self) {
        release_test_ports(&[self.0]);
    }
}

impl Cluster {
    async fn snapshot_probe(&self, node: &str) -> io::Result<SnapshotProbe> {
        let target = self
            .nodes
            .get(node)
            .ok_or_else(|| io::Error::other("unknown snapshot owner"))?;
        let directory = tempfile::tempdir_in(self.roots.storage.path())?;
        let probe = node_name("snapshot-probe");
        let (certificate, key) =
            self.interconnect_ca
                .issue_node(TEST_CLUSTER_ID, probe.as_ref(), directory.path())?;
        let tls = TlsConfigBundle::from_pem_files(
            &self.interconnect_ca.path,
            certificate,
            key,
            TransportClock::system(),
        )
        .map_err(io::Error::other)?;
        let dns = DnsResolver::load(
            DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .map_err(|error| io::Error::other(format!("{error:#}")))?;
        let port = SnapshotProbePort(next_port()?);
        let (transport, _incoming) = Transport::bind(
            std::net::SocketAddr::from(([127, 0, 0, 1], port.0)),
            TransportIdentity {
                cluster_id: TEST_CLUSTER_ID.to_owned(),
                node_id: probe,
                advertised_host: "localhost".to_owned(),
                join_terms: target.config.node_settings(node)?.join_terms(),
            },
            tls,
            TransportOptions::default(),
            Executor::default(),
            PeerResolver::new(dns),
        )
        .await
        .map_err(io::Error::other)?;
        let (end, ended) = oneshot::channel();
        let closing = transport.clone();
        let cleanup = nervix_primitives::task::spawn(async move {
            ended
                .await
                .discarded("ending the probe's owner releases its transport");
            // The probe's streams end with the scenario that holds them, so a ceiling only guards
            // the harness against a connection that never ends.
            closing
                .shutdown(Some(
                    nervix_interconnect::ExchangeDeadline::OperationCeiling(
                        nervix_primitives::time::Instant::now()
                            + std::time::Duration::from_secs(10),
                    ),
                ))
                .await;
            drop(directory);
            drop(port);
        });
        let probe = SnapshotProbe {
            transport,
            end,
            cleanup,
        };
        probe.transport.register_outbound_target(
            node_name(node),
            PeerTarget::new(target.spec.interconnect_listen_addr(), "localhost").endpoint(),
        );
        Ok(probe)
    }

    pub(crate) async fn verify_snapshot_receive_admission(
        &self,
        node: &str,
        placements: Vec<StatePlacementEnvelope>,
    ) -> io::Result<()> {
        let probe = self.snapshot_probe(node).await?;
        let result = self
            .verify_snapshot_placements(&probe, node, placements)
            .await;
        probe.shutdown().await;
        result
    }

    async fn verify_snapshot_placements(
        &self,
        probe: &SnapshotProbe,
        node: &str,
        placements: Vec<StatePlacementEnvelope>,
    ) -> io::Result<()> {
        for placement in placements {
            nervix_primitives::task::consume_budget().await;
            let described = probe
                .transport
                .request(
                    &node_name(node),
                    StateSyncRequest {
                        placement: placement.clone(),
                        after_lsm: None,
                    },
                )
                .await
                .map_err(io::Error::other)?;
            let snapshot = described
                .result
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("the populated branch has no checkpoint"))?;
            let request = FetchStateCheckpoint {
                placement,
                lsm: snapshot.lsm,
                read: StateCheckpointRead::Published,
            };
            let baseline = probe.fetch(node, request.clone(), &snapshot).await?;
            let executor = self.fault_injection.executor_on(&node_name(node));
            let hold = PhaseDeadline::after(std::time::Duration::from_secs(60))
                .poll_until(
                    std::time::Duration::from_millis(10),
                    |_| async { try_hold_snapshot_receive_memory(&executor, 0) },
                    |_| true,
                )
                .await
                .assured("the snapshot probe admits its bounded bulk hold");
            // A receive charges exactly what its body and decoding take, which a small checkpoint
            // keeps to a few hundred bytes, so the probe holds the whole class: every charge the
            // receive takes waits for room, and a full class holds it back without refusing it.
            let mut held = Box::pin(probe.fetch(node, request, &snapshot));
            if let Ok(ended) =
                nervix_primitives::time::timeout(std::time::Duration::from_secs(2), held.as_mut())
                    .await
            {
                panic!(
                    "the receive waits while the bulk class is full, but it ended: {:?}",
                    ended.map(|bytes| bytes.len())
                );
            }
            drop(hold);
            let recovered =
                nervix_primitives::time::timeout(std::time::Duration::from_secs(60), held)
                    .await
                    .map_err(|_| {
                        io::Error::other("the held receive did not end once the class freed room")
                    })??;
            assert_eq!(
                recovered, baseline,
                "the exact complete checkpoint transfers once the class frees room"
            );
        }
        Ok(())
    }
}

impl SnapshotProbe {
    async fn installed_checkpoint(
        &self,
        node: &str,
        placement: StatePlacementEnvelope,
        revision: u64,
    ) -> io::Result<(StateSnapshotEnvelope, Vec<u8>)> {
        let snapshot = self
            .transport
            .request(
                &node_name(node),
                StateSyncRequest {
                    placement: placement.clone(),
                    after_lsm: None,
                },
            )
            .await
            .map_err(io::Error::other)?
            .result
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("the restored typed placement has no checkpoint"))?;
        if snapshot.lsm != revision {
            return Err(io::Error::other(
                "the restored checkpoint revision differs from the archive",
            ));
        }
        let bytes = self
            .fetch(
                node,
                FetchStateCheckpoint {
                    placement,
                    lsm: revision,
                    read: StateCheckpointRead::Published,
                },
                &snapshot,
            )
            .await?;
        Ok((snapshot, bytes))
    }

    async fn shutdown(self) {
        drop(self.end);
        self.cleanup
            .await
            .assured("the probe cleanup task completes bounded transport shutdown");
    }

    async fn fetch(
        &self,
        node: &str,
        request: FetchStateCheckpoint,
        snapshot: &StateSnapshotEnvelope,
    ) -> io::Result<Vec<u8>> {
        assert!(
            snapshot.length <= 4 * 1024 * 1024,
            "the fixture checkpoint is bounded"
        );
        let mut stream = self
            .transport
            .request_stream(&node_name(node), request)
            .await
            .map_err(io::Error::other)?;
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next_chunk().await.map_err(io::Error::other)? {
            nervix_primitives::task::consume_budget().await;
            bytes.extend_from_slice(&chunk);
        }
        assert_eq!(
            u64::try_from(bytes.len()).assured("the fixture length fits"),
            snapshot.length
        );
        assert_eq!(*blake3::hash(&bytes).as_bytes(), snapshot.digest);
        Ok(bytes)
    }
}

impl Cluster {
    /// A stopped restore has no live branch catalog. Its archived placements directly name the
    /// installed frames; the restore's completed publication makes every one immediately readable.
    pub(crate) async fn verify_installed_inferencer_checkpoints(
        &self,
        owner: &str,
        replicas: &[&str],
        placements: Vec<(StatePlacementEnvelope, u64)>,
    ) -> io::Result<()> {
        let probe = self.snapshot_probe(owner).await?;
        let result = async {
            for replica in replicas {
                let target = self
                    .nodes
                    .get(*replica)
                    .ok_or_else(|| io::Error::other("unknown replica"))?;
                probe.transport.register_outbound_target(
                    node_name(replica),
                    PeerTarget::new(target.spec.interconnect_listen_addr(), "localhost").endpoint(),
                );
            }
            for (placement, revision) in placements {
                nervix_primitives::task::consume_budget().await;
                let expected = probe
                    .installed_checkpoint(owner, placement.clone(), revision)
                    .await?;
                if expected.1.is_empty() {
                    return Err(io::Error::other(
                        "an installed inference frame cannot be empty",
                    ));
                }
                for replica in replicas {
                    let found = probe
                        .installed_checkpoint(replica, placement.clone(), revision)
                        .await?;
                    if found != expected {
                        return Err(io::Error::other(
                            "the installed replica frame differs from the complete owner frame",
                        ));
                    }
                }
            }
            Ok(())
        }
        .await;
        probe.shutdown().await;
        result
    }

    /// A public checkpoint listing supplies exact model identities; fetching the replica's bytes
    /// proves it holds the listed generations before the scenario ends their owner.
    pub(crate) async fn wait_for_branch_replica_checkpoints(
        &self,
        owner: &str,
        replica: &str,
        lifecycle: StatePlacementEnvelope,
        kind: nervix_interconnect::RuntimeStateKind,
    ) -> io::Result<()> {
        let probe = self.snapshot_probe(owner).await?;
        let target = self
            .nodes
            .get(replica)
            .ok_or_else(|| io::Error::other("unknown replica"))?;
        probe.transport.register_outbound_target(
            node_name(replica),
            PeerTarget::new(target.spec.interconnect_listen_addr(), "localhost").endpoint(),
        );
        let result = nervix_primitives::time::timeout(Duration::from_secs(90), async {
            // The owner lists a branch once the branch published its state, which follows the
            // rows the scenario posted by up to the publication interval.
            let revisions = loop {
                nervix_primitives::task::consume_budget().await;
                let page = probe
                    .transport
                    .request(
                        &node_name(owner),
                        nervix_interconnect::BranchCheckpointListingRequest {
                            lifecycle: lifecycle.clone(),
                            after: None,
                        },
                    )
                    .await
                    .map_err(io::Error::other)?
                    .result
                    .map_err(io::Error::other)?;
                let page = match page {
                    nervix_interconnect::BranchCheckpointListing::Restarted(page)
                    | nervix_interconnect::BranchCheckpointListing::Continued(page) => page,
                    nervix_interconnect::BranchCheckpointListing::Absent => {
                        return Err(io::Error::other(
                            "the populated owner has no branch catalog",
                        ));
                    }
                };
                if page.more {
                    return Err(io::Error::other(
                        "the fixture must list both retained branches in one page",
                    ));
                }
                let revisions = page
                    .revised
                    .into_iter()
                    .filter(|entry| entry.state.kind() == kind)
                    .collect::<Vec<_>>();
                if revisions.len() == 2 {
                    break revisions;
                }
                nervix_primitives::time::sleep(Duration::from_millis(25)).await;
            };
            for revision in revisions {
                let placement = StatePlacementEnvelope {
                    state: revision.state,
                    branch_key: revision.branch_key,
                    ..lifecycle.clone()
                };
                let source = probe
                    .transport
                    .request(
                        &node_name(owner),
                        StateSyncRequest {
                            placement: placement.clone(),
                            after_lsm: None,
                        },
                    )
                    .await
                    .map_err(io::Error::other)?
                    .result
                    .map_err(io::Error::other)?
                    .ok_or_else(|| {
                        io::Error::other("the owner has no populated branch checkpoint")
                    })?;
                if source.lsm < revision.lsm {
                    return Err(io::Error::other(
                        "the owner checkpoint is behind its catalog",
                    ));
                }
                let expected = probe
                    .fetch(
                        owner,
                        FetchStateCheckpoint {
                            placement: placement.clone(),
                            lsm: source.lsm,
                            read: StateCheckpointRead::Published,
                        },
                        &source,
                    )
                    .await?;
                loop {
                    nervix_primitives::task::consume_budget().await;
                    let response = probe
                        .transport
                        .request(
                            &node_name(replica),
                            StateSyncRequest {
                                placement: placement.clone(),
                                after_lsm: None,
                            },
                        )
                        .await
                        .map_err(io::Error::other)?;
                    if let Some(snapshot) = response.result.map_err(io::Error::other)?
                        && snapshot.lsm >= source.lsm
                    {
                        let request = FetchStateCheckpoint {
                            placement: placement.clone(),
                            lsm: snapshot.lsm,
                            read: StateCheckpointRead::Published,
                        };
                        let payload = probe.fetch(replica, request, &snapshot).await?;
                        if snapshot != source || payload != expected {
                            return Err(io::Error::other(
                                "the replica checkpoint differs from the owner's complete current \
                                 frame",
                            ));
                        }
                        if payload.is_empty() {
                            return Err(io::Error::other(
                                "a branch checkpoint cannot be empty bytes",
                            ));
                        }
                        break;
                    }
                    nervix_primitives::time::sleep(Duration::from_millis(25)).await;
                }
            }
            Ok(())
        })
        .await
        .map_err(|_| {
            io::Error::other(
                "replica did not hold both current branch generations within 90 seconds",
            )
        });
        probe.shutdown().await;
        result?
    }
}
