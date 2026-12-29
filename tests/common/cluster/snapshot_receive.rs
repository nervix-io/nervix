//! Test harness for snapshot receive admission through authenticated public interconnect APIs.
//! Owns: the probe transport, complete checkpoint oracle, the count of the copies replicas take and
//! the scenario-owned memory hold.
//! Depends on: cluster credentials, typed snapshot operations, execution faults and public metrics.
//! Must not know: runtime maps, native checkpoint layouts or state installation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{
    BranchCheckpointListing, BranchCheckpointListingRequest, BranchCheckpointRevision,
    FetchStateCheckpoint, InterconnectRequest, RequestError, RuntimeStateKind, StateCheckpointRead,
    StatePlacementEnvelope, StateSnapshotEnvelope, StateSyncRequest, TransportError,
};
use nervix_models::CheckpointRevision;
use nervix_primitives::{sync::oneshot, task::JoinHandle};
use nervix_recovery::Discarded as _;

use super::*;
use crate::common::{
    phase_deadline::PhaseDeadline, port_pool::next_port,
    snapshot_receive_memory::try_hold_snapshot_receive_memory,
};

mod new_replica;

/// The list of branches a parametrizer partition, or a processor's own unit, kept at a backup's
/// cut, as the archive names it.
#[derive(Debug)]
pub(crate) struct ArchivedBranchList {
    /// Where the partition or the unit keeps the list.
    pub(crate) placement: StatePlacementEnvelope,
    /// The revision of the list the cut holds.
    pub(crate) revision: u64,
}

/// The branch checkpoints a scenario expects a processor's owner to keep.
pub(crate) struct ExpectedBranchCheckpoints {
    /// Where the processor's unit keeps the list of its branches.
    pub(crate) lifecycle: StatePlacementEnvelope,
    /// The state the processor keeps for a branch.
    pub(crate) kind: RuntimeStateKind,
    /// How many of the unit's branches have published that state.
    pub(crate) branches: usize,
}

/// The checkpoint of one branch, as its owner stored it.
struct StoredBranchCheckpoint {
    placement: StatePlacementEnvelope,
    snapshot: StateSnapshotEnvelope,
}

/// How long a probe waits for one thing a running node does, so a node that never does it fails the
/// scenario with what it did not do.
const PROBE_WAIT: Duration = Duration::from_secs(90);

/// How often a probe looks at the copies it follows: far more often than a replica takes one.
const FOLLOW_INTERVAL: Duration = Duration::from_millis(50);

/// The copy one replica stores of one branch, while a probe follows it.
struct FollowedCopy<'a> {
    replica: &'a str,
    branch: StatePlacementEnvelope,
    /// The revision the replica stored when it was asked last.
    held: Option<CheckpointRevision>,
    /// The copies the replica took since it was asked first, each newer than the one before.
    taken: usize,
}

impl fmt::Display for FollowedCopy<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} took {} newer copies of {:?} and holds {:?}",
            self.replica, self.taken, self.branch.branch_key, self.held
        )
    }
}

struct SnapshotProbe {
    transport: Transport,
    executor: Executor,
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
        let executor = Executor::default();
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
            executor.clone(),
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
            executor,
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
                .ask(
                    node,
                    StateSyncRequest {
                        placement: placement.clone(),
                        after: None,
                    },
                )
                .await?;
            let snapshot = described
                .result
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("the populated branch has no checkpoint"))?;
            let request = FetchStateCheckpoint {
                lineage: snapshot.lineage,
                placement,
                lsm: snapshot.lsm,
                read: StateCheckpointRead::Published,
            };
            let baseline = probe.fetch(node, request.clone(), &snapshot).await?;
            let executor = &probe.executor;
            let data = executor
                .reserve(
                    nervix_execution::DataKind::Source,
                    executor.data_limits().data.as_u64(),
                )
                .await
                .assured("the probe fills Data");
            let hold = PhaseDeadline::after(std::time::Duration::from_secs(60))
                .poll_until(
                    std::time::Duration::from_millis(10),
                    |_| async { try_hold_snapshot_receive_memory(executor, 0) },
                    |_| true,
                )
                .await
                .assured("the probe can hold the Transfer Extra too");
            let mut held = Box::pin(probe.fetch(node, request, &snapshot));
            if let Ok(ended) =
                nervix_primitives::time::timeout(std::time::Duration::from_secs(2), held.as_mut())
                    .await
            {
                panic!(
                    "the receive ended while Data and the Transfer Extra were full: {:?}",
                    ended.map(|bytes| bytes.len())
                );
            }
            drop(hold);
            let recovered =
                nervix_primitives::time::timeout(std::time::Duration::from_secs(60), held)
                    .await
                    .map_err(|_| {
                        io::Error::other(
                            "the receive did not end once the Transfer Extra freed room",
                        )
                    })??;
            assert_eq!(
                recovered, baseline,
                "the complete checkpoint transfers through the Transfer Extra while Data stays \
                 full"
            );
            assert_eq!(executor.data_memory().total_bytes, data.bytes());
            drop(data);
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
            .ask(
                node,
                StateSyncRequest {
                    placement: placement.clone(),
                    after: None,
                },
            )
            .await?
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
                    lineage: snapshot.lineage,
                    placement,
                    lsm: revision,
                    read: StateCheckpointRead::Published,
                },
                &snapshot,
            )
            .await?;
        Ok((snapshot, bytes))
    }

    /// The checkpoints `owner` lists of its branches, once it lists as many as `expected` names.
    ///
    /// The owner lists a branch once the branch published its state, which follows the rows the
    /// scenario posted by up to the publication interval.
    async fn listed_branch_checkpoints(
        &self,
        owner: &str,
        expected: &ExpectedBranchCheckpoints,
    ) -> io::Result<Vec<BranchCheckpointRevision>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let page = self
                .ask(
                    owner,
                    BranchCheckpointListingRequest {
                        lifecycle: expected.lifecycle.clone(),
                        after: None,
                    },
                )
                .await?
                .result
                .map_err(io::Error::other)?;
            let page = match page {
                BranchCheckpointListing::Restarted(page)
                | BranchCheckpointListing::Continued(page) => page,
                BranchCheckpointListing::Absent => {
                    return Err(io::Error::other(
                        "the populated owner has no branch catalog",
                    ));
                }
            };
            if page.more {
                return Err(io::Error::other(
                    "the fixture must list its retained branches in one page",
                ));
            }
            let revisions = page
                .revised
                .into_iter()
                // The owner lists a branch from its start, at revision zero until it publishes.
                .filter(|entry| entry.state.kind() == expected.kind && entry.lsm > 0)
                .collect::<Vec<_>>();
            if revisions.len() == expected.branches {
                return Ok(revisions);
            }
            nervix_primitives::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// The checkpoint `owner` stored of the branch it listed at `revision`.
    async fn stored_branch_checkpoint(
        &self,
        owner: &str,
        lifecycle: &StatePlacementEnvelope,
        revision: BranchCheckpointRevision,
    ) -> io::Result<StoredBranchCheckpoint> {
        let listed = nervix_models::CheckpointRevision::new(revision.lineage, revision.lsm);
        let placement = StatePlacementEnvelope {
            state: revision.state,
            branch_key: revision.branch_key,
            ..lifecycle.clone()
        };
        let snapshot = self
            .ask(
                owner,
                StateSyncRequest {
                    placement: placement.clone(),
                    after: None,
                },
            )
            .await?
            .result
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("the owner has no populated branch checkpoint"))?;
        if snapshot.revision() < listed {
            return Err(io::Error::other(
                "the owner checkpoint is behind its catalog",
            ));
        }
        Ok(StoredBranchCheckpoint {
            placement,
            snapshot,
        })
    }

    /// What `node` answers to `request`. A request whose connection ends under it is sent again, as
    /// the nodes send theirs: a busy host drops connections that both of their ends still need.
    async fn ask<M>(&self, node: &str, request: M) -> io::Result<M::Response>
    where
        M: InterconnectRequest + Clone,
    {
        let node = node_name(node);
        nervix_primitives::time::timeout(
            PROBE_WAIT,
            self.transport
                .retry::<M>(&node)
                .until_answered(|| self.transport.request(&node, request.clone())),
        )
        .await
        .map_err(|_| {
            io::Error::other(format!(
                "node {node} did not answer '{}' within {PROBE_WAIT:?}",
                M::NAME
            ))
        })?
        .map_err(io::Error::other)
    }

    /// Ask the replica of `copy` which copy of the branch it stores now, and count it when it is
    /// newer than the one it stored before.
    async fn look_at(&self, copy: &mut FollowedCopy<'_>) -> io::Result<()> {
        let answer = self
            .ask(
                copy.replica,
                StateSyncRequest {
                    placement: copy.branch.clone(),
                    after: None,
                },
            )
            .await?;
        // A node that does not replicate the branch refuses the question, and one that does may
        // not have stored a copy yet.
        let Ok(Some(stored)) = answer.result else {
            return Ok(());
        };
        let revision = stored.revision();
        if let Some(held) = copy.held
            && revision > held
        {
            copy.taken = copy
                .taken
                .checked_add(1)
                .assured("a scenario ends long before it counts this many copies");
        }
        copy.held = Some(revision);
        Ok(())
    }

    /// One transfer of the checkpoint `request` names, from its opening to its last chunk.
    async fn transfer(
        &self,
        node: &ClusterNodeName,
        request: FetchStateCheckpoint,
    ) -> Result<Vec<u8>, Report<RequestError>> {
        let mut stream = self.transport.request_stream(node, request).await?;
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next_chunk().await? {
            nervix_primitives::task::consume_budget().await;
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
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
        let node = node_name(node);
        let bytes = nervix_primitives::time::timeout(PROBE_WAIT, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                match self.transfer(&node, request.clone()).await {
                    Ok(bytes) => return Ok(bytes),
                    Err(error)
                        if error
                            .downcast_ref::<TransportError>()
                            .is_some_and(TransportError::is_transient) =>
                    {
                        nervix_primitives::time::sleep(Duration::from_millis(25)).await;
                    }
                    Err(error) => return Err(io::Error::other(error)),
                }
            }
        })
        .await
        .map_err(|_| {
            io::Error::other(format!(
                "node {node} did not transfer a checkpoint within {PROBE_WAIT:?}"
            ))
        })??;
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

    /// Wait until `list` would survive the loss of `owner`: until another node holds it, or a later
    /// revision of it. That node is a replica of the partition, or the partition's own owner when
    /// `owner` runs only the processor.
    ///
    /// A node promoted in place of `owner` keeps only the branches the newest surviving list names,
    /// whatever copies of their state it holds, and the list reaches a replica apart from them.
    pub(crate) async fn wait_for_surviving_branch_list(
        &self,
        owner: &str,
        list: &ArchivedBranchList,
    ) -> io::Result<()> {
        let probe = self.probe_beside(owner).await?;
        let result = nervix_primitives::time::timeout(PROBE_WAIT, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let held = self
                    .surviving_branch_list_revision(&probe, owner, list)
                    .await?;
                if held.is_some_and(|revision| revision >= list.revision) {
                    return Ok(());
                }
                nervix_primitives::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| {
            io::Error::other(format!(
                "no node other than {owner} held revision {} of the partition's list of branches \
                 within {PROBE_WAIT:?}",
                list.revision
            ))
        });
        probe.shutdown().await;
        result?
    }

    /// The newest revision of `list` that a node other than `owner` holds now, if one holds any.
    pub(crate) async fn held_branch_list_revision(
        &self,
        owner: &str,
        list: &ArchivedBranchList,
    ) -> io::Result<Option<u64>> {
        let probe = self.probe_beside(owner).await?;
        let held = self
            .surviving_branch_list_revision(&probe, owner, list)
            .await;
        probe.shutdown().await;
        held
    }

    /// A probe that reaches every node, those beside `owner` included.
    async fn probe_beside(&self, owner: &str) -> io::Result<SnapshotProbe> {
        let probe = self.snapshot_probe(owner).await?;
        for (node, target) in &self.nodes {
            if node == owner {
                continue;
            }
            probe.transport.register_outbound_target(
                node_name(node),
                PeerTarget::new(target.spec.interconnect_listen_addr(), "localhost").endpoint(),
            );
        }
        Ok(probe)
    }

    async fn surviving_branch_list_revision(
        &self,
        probe: &SnapshotProbe,
        owner: &str,
        list: &ArchivedBranchList,
    ) -> io::Result<Option<u64>> {
        let mut newest = None;
        for node in self.nodes.keys() {
            nervix_primitives::task::consume_budget().await;
            if node == owner {
                continue;
            }
            let answer = probe
                .ask(
                    node,
                    StateSyncRequest {
                        placement: list.placement.clone(),
                        after: None,
                    },
                )
                .await?;
            // A node that neither owns nor replicates the partition refuses the request.
            if let Ok(Some(held)) = answer.result {
                newest = newest.max(Some(held.lsm));
            }
        }
        Ok(newest)
    }

    /// A public checkpoint listing supplies exact model identities; fetching the replica's bytes
    /// proves it holds the listed generations before the scenario ends their owner.
    pub(crate) async fn wait_for_branch_replica_checkpoints(
        &self,
        owner: &str,
        replica: &str,
        expected: ExpectedBranchCheckpoints,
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
        let result = nervix_primitives::time::timeout(PROBE_WAIT, async {
            for revision in probe.listed_branch_checkpoints(owner, &expected).await? {
                let StoredBranchCheckpoint {
                    placement,
                    snapshot: source,
                } = probe
                    .stored_branch_checkpoint(owner, &expected.lifecycle, revision)
                    .await?;
                let expected = probe
                    .fetch(
                        owner,
                        FetchStateCheckpoint {
                            lineage: source.lineage,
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
                        .ask(
                            replica,
                            StateSyncRequest {
                                placement: placement.clone(),
                                after: None,
                            },
                        )
                        .await?;
                    if let Some(snapshot) = response.result.map_err(io::Error::other)?
                        && snapshot.revision() >= source.revision()
                    {
                        let request = FetchStateCheckpoint {
                            lineage: snapshot.lineage,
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
            io::Error::other(format!(
                "replica did not hold every current branch generation within {PROBE_WAIT:?}"
            ))
        });
        probe.shutdown().await;
        result?
    }

    /// Wait until `owner` stored the checkpoints `expected` describes on its own disk. An owner
    /// stores a branch's newest generation before it answers a request for it.
    pub(crate) async fn wait_for_stored_branch_checkpoints(
        &self,
        owner: &str,
        expected: ExpectedBranchCheckpoints,
    ) -> io::Result<()> {
        let probe = self.snapshot_probe(owner).await?;
        let result = nervix_primitives::time::timeout(PROBE_WAIT, async {
            for revision in probe.listed_branch_checkpoints(owner, &expected).await? {
                nervix_primitives::task::consume_budget().await;
                probe
                    .stored_branch_checkpoint(owner, &expected.lifecycle, revision)
                    .await?;
            }
            Ok(())
        })
        .await
        .map_err(|_| {
            io::Error::other(format!(
                "the owner did not store every current branch generation within {PROBE_WAIT:?}"
            ))
        });
        probe.shutdown().await;
        result?
    }

    /// Follow the copies each of `replicas` stores of the branches `expected` describes, while the
    /// branches go on on `owner`, until every replica took `copies` newer ones of each branch, one
    /// after another.
    pub(crate) async fn wait_for_newer_replica_copies(
        &self,
        owner: &str,
        replicas: &[String],
        expected: ExpectedBranchCheckpoints,
        copies: usize,
        within: Duration,
    ) -> io::Result<()> {
        let probe = self.probe_beside(owner).await?;
        let mut followed = Vec::new();
        let result = nervix_primitives::time::timeout(within, async {
            let branches = probe.listed_branch_checkpoints(owner, &expected).await?;
            for replica in replicas {
                for branch in &branches {
                    followed.push(FollowedCopy {
                        replica,
                        branch: StatePlacementEnvelope {
                            state: branch.state,
                            branch_key: branch.branch_key.clone(),
                            ..expected.lifecycle.clone()
                        },
                        held: None,
                        taken: 0,
                    });
                }
            }
            loop {
                nervix_primitives::task::consume_budget().await;
                for copy in &mut followed {
                    nervix_primitives::task::consume_budget().await;
                    probe.look_at(copy).await?;
                }
                if followed.iter().all(|copy| copy.taken >= copies) {
                    return Ok(());
                }
                nervix_primitives::time::sleep(FOLLOW_INTERVAL).await;
            }
        })
        .await;
        probe.shutdown().await;
        match result {
            Ok(result) => result,
            Err(_) => {
                let found = followed
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("; ");
                Err(io::Error::other(format!(
                    "not every replica took {copies} newer copies of each branch within \
                     {within:?}: {found}"
                )))
            }
        }
    }
}
