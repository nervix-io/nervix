//! Publication of this node's immutable record after membership admission: its resolved capacity
//! claim, the properties it detected at startup and the tags it was provisioned with.
//!
//! Layer: control plane.
//! - **Owns.** Retrying this run's announcement until Raft confirms its immutable record, and
//!   handing the committed capacity claims to the transport.
//! - **Depends on.** The consensus proposer, local run identity and resolved vocabulary values.
//! - **Must not know.** Detection, scheduling scores or relay acknowledgement ownership.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns local node record announcement")
)]

use nervix_consensus::{ConsensusConflict, ConsensusError, Observer, Proposer};
use nervix_interconnect::Transport;
use nervix_models::{
    NodeCapabilities, NodeCapabilityRecord, NodeOperationalCapabilities, NodeProperties,
    NodeRecord, NodeTags,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, StdArc, watch},
    task::{self, JoinHandle},
};
use nervix_recovery::Discarded as _;

use crate::{ConfiguredFaultInjection, cluster::ClusterHandle};

/// What this run states about itself beside who it is: resolved once at startup and announced
/// unchanged for as long as the run lasts.
#[derive(Debug, Clone)]
pub(super) struct LocalNodeFacts {
    capabilities: NodeCapabilities,
    operational: StdArc<NodeOperationalCapabilities>,
    properties: NodeProperties,
    tags: NodeTags,
}

impl LocalNodeFacts {
    pub(super) fn new(
        capabilities: NodeCapabilities,
        operational: NodeOperationalCapabilities,
        properties: NodeProperties,
        tags: NodeTags,
    ) -> Self {
        Self {
            capabilities,
            operational: StdArc::new(operational),
            properties,
            tags,
        }
    }
}

async fn announce(
    consensus: &Proposer,
    cluster: &ClusterHandle,
    interconnect: &Transport,
    record: NodeRecord,
    fault_injection: &ConfiguredFaultInjection,
) {
    let mut topology = consensus.subscribe_topology();
    let mut availability = cluster.subscribe_state_changes().await;
    let mut parameters = consensus.subscribe_schedule();
    fault_injection
        .wait_for_node_record_announcement_release(record.identity().node_id())
        .await;
    loop {
        task::consume_budget().await;
        drop(parameters.borrow_and_update());
        let connections = interconnect.connection_changes();
        tokio::pin!(connections);
        if !consensus
            .membership_nodes()
            .await
            .contains_key(record.identity().node_id())
        {
            if !topology.changed().await {
                return;
            }
            continue;
        }
        let result = nervix_primitives::select! {
            changed = topology.changed() => {
                if !changed {
                    return;
                }
                continue;
            }
            outcome = consensus.announce_node_record(record.clone()) => outcome,
        };
        let Err(error) = result else {
            // A successful reply ends sends while the local placement watch awaits application.
            return;
        };
        tracing::debug!(error = %format_args!("{error:#}"), "waiting to announce the node record");
        let waiting_for_peer = matches!(
            error.current_context(),
            ConsensusError::NodeRecordAnnouncementPending
        );
        let waiting_for_parameters = matches!(
            error.current_context(),
            ConsensusError::Conflict(ConsensusConflict::InvalidClusterParameter { .. })
        );
        // A membership refusal needs a new topology. An old run or an invalid authenticated
        // sender cannot become this node's new run. Shutdown or a committed record ends the wait.
        nervix_primitives::select! {
            changed = topology.changed() => {
                if !changed {
                    return;
                }
            }
            () = availability.wait_for_change_or_next_unavailability(), if waiting_for_peer => {}
            () = &mut connections, if waiting_for_peer => {}
            changed = parameters.changed(), if waiting_for_parameters => {
                if changed.is_err() {
                    return;
                }
            }
        }
    }
}

async fn publish_peer_claims(consensus: &Observer, interconnect: &Transport) {
    follow_claim_publications(consensus.subscribe_placement_inputs(), || {
        interconnect.publish_peer_capabilities(&consensus.node_capability_claims());
    })
    .await;
}

/// A burst during publication leaves one unseen version. The next pass reads the latest facts.
async fn follow_claim_publications(mut placement: watch::Receiver<u64>, mut publish: impl FnMut()) {
    loop {
        task::consume_budget().await;
        drop(placement.borrow_and_update());
        publish();
        if placement.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "models publication across commits")
)]
mod shuttle_tests {
    use nervix_model_harness::shuttle::check_dfs;
    use nervix_primitives::sync::mpsc;

    use super::*;

    #[test]
    fn shuttle_a_burst_of_record_commits_needs_only_one_more_publication() {
        check_dfs(
            || {
                shuttle::future::block_on(async {
                    let (committed, placement) = watch::channel(0);
                    let (passes, mut observed) = mpsc::channel(4);
                    let publisher = task::spawn(async move {
                        let mut committed = Some(committed);
                        let mut count = 0_u32;
                        follow_claim_publications(placement, || {
                            count = count.checked_add(1).expect("only two passes are wanted");
                            passes
                                .try_send(count)
                                .expect("the test retains the observer");
                            if count == 1 {
                                let publisher = committed.as_ref().expect("the watch is live");
                                for index in 1..=3 {
                                    publisher.send_replace(index);
                                }
                            } else {
                                drop(committed.take());
                            }
                        })
                        .await;
                    });
                    assert_eq!(observed.recv().await, Some(1));
                    assert_eq!(observed.recv().await, Some(2));
                    publisher
                        .await
                        .expect("the closed watch ends the publisher");
                    assert_eq!(observed.recv().await, None);
                });
            },
            Some(1_000),
        );
    }
}

/// Record publication progresses independently of a leader's domain reconciliation work.
/// Peer claims can still reach the transport while this node's own record is waiting to commit.
pub(super) fn spawn(
    consensus: Proposer,
    cluster: Arc<ClusterHandle>,
    interconnect: Transport,
    facts: LocalNodeFacts,
    fault_injection: ConfiguredFaultInjection,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    task::spawn(async move {
        let publish = publish_peer_claims(&consensus, &interconnect);
        let announce = async {
            let identity = cluster.local_node_identity().await;
            let record = NodeRecord {
                claim: NodeCapabilityRecord {
                    identity: identity.clone(),
                    capabilities: facts.capabilities,
                    operational: facts.operational,
                },
                properties: facts.properties,
                tags: facts.tags,
            };
            let recorded = consensus.wait_for_node_record(&identity);
            tokio::pin!(recorded);
            nervix_primitives::select! {
                _ = &mut recorded => {}
                () = announce(&consensus, &cluster, &interconnect, record, &fault_injection) => {
                    recorded.await;
                }
            }
        };
        shutdown
            .run_until_cancelled(futures_util::future::join(publish, announce))
            .await
            .discarded("shutdown also ends both publication and announcement");
    })
}
