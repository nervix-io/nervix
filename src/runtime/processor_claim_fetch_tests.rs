//! What a claim does when the connection under its fetch of a key's state is lost while both nodes
//! live on.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that such a claim fetches the state again once the nodes are connected, and
//!   that it ends without the state once its unit's moves ended.
//! - **Depends on.** The production claim over an authenticated loopback transport, a holder that
//!   answers from a script, the claimant's state store and the runtime's test fixtures.
//! - **Must not know.** How a holder releases a key, or how a unit settles an installed claim.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, time::Duration};

use futures_util::FutureExt as _;
use nervix_interconnect::{
    FetchStateCheckpoint, PartitionTransitionAnswer, PartitionTransitionResponse,
    ProcessorClaimRequest, StreamHandlerError, StreamingResponse,
};
use nervix_models::{
    CheckpointLineage, ClusterNodeName, ParametrizerPartitionEpoch, ResolvedParametrizerPartitions,
};
use nervix_primitives::time::timeout;
use nonzero_ext::nonzero;

use super::*;
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::{
        DomainRoutingSnapshot,
        checkpoint_server_fixtures::{CheckpointServer, PATIENCE},
        state_store::PersistedRuntimeStateEntry,
        test_fixtures::{
            attach_loopback_cluster_over, connect_transports, domain, holder_start,
            install_test_domain_revision, install_unpaced_test_domain, named, place_test_units,
            publish_unit_state_identity, string_branch_key, test_execution_revision,
            test_unit_transition,
        },
    },
};

/// The unit that holds the key's state, on `node-2`.
const HOLDER: Unit = Unit::partition(1);

/// The unit that claims the key, on `node-1`.
const CLAIMANT: Unit = Unit::partition(5);

/// A unit that claims a key whose state a holder on another node released.
struct ClaimFromAnotherNode {
    runtime: Runtime,
    authority: TestCertificateAuthority,
    transport: nervix_interconnect::Transport,
    subject: PartitionClaimSubject,
    /// What the claimant executes in: its parametrizer went from four partitions to eight.
    transition: UnitPartitionTransition,
    key: BranchKey,
    /// The holder's placement of the key's state.
    holder_placement: RuntimeStatePlacement,
    /// The claimant's own placement of the key's state.
    placement: RuntimeStatePlacement,
    holder: CheckpointServer,
    _directory: tempfile::TempDir,
}

impl ClaimFromAnotherNode {
    async fn start() -> Self {
        let directory = tempfile::tempdir().expect("the claimant's state directory opens");
        let db = fjall::Database::builder(directory.path())
            .open()
            .expect("the claimant's state database opens");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .expect("the claimant's runtime opens its state store");
        let authority = TestCertificateAuthority::generate();
        let claimant = named::<ClusterNodeName>("node-1");
        let transport = authority.interconnect("test", &claimant).await;
        attach_loopback_cluster_over(&runtime, &claimant, transport.clone()).await;
        let holder = CheckpointServer::start(&authority, &transport, "node-2").await;

        let domain = domain("claims");
        install_unpaced_test_domain(&runtime, &domain);
        let entity = NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("distinct"));
        let mut revision = test_execution_revision(&domain, Vec::new());
        place_test_units(&mut revision, &entity, [HOLDER], holder.transport.node_id());
        install_test_domain_revision(
            &runtime,
            &domain,
            revision,
            DomainRoutingSnapshot::default(),
        );

        let key = string_branch_key("tenant", "acme").expect("one field forms a branch key");
        let placement_in = |unit: Unit| {
            publish_unit_state_identity(
                &runtime,
                DomainNodeUnitRef::new(entity.clone().in_domain(&domain), unit),
            );
            runtime
                .run_state_placement_for_unit(
                    &domain,
                    RuntimeStateKind::Deduplicator,
                    entity.kind,
                    entity.identifier.clone(),
                    unit,
                    Some(key.clone()),
                )
                .expect("the published identity places the key's state")
        };
        let holder_placement = placement_in(HOLDER);
        let released = ReleasedBranch {
            incarnation: 1,
            last_activity: Timestamp::from_unix_nanos(1_000),
            checkpoints: vec![ReleasedCheckpoint {
                placement: holder_placement.to_remote(),
                snapshot: CheckpointServer::description(),
            }],
        };
        let placement = placement_in(CLAIMANT);
        holder
            .transport
            .register_handler::<ProcessorClaimRequest, _, _>(move |_context, _request| {
                let outcome = PartitionClaimOutcome::Released {
                    key: ReleasedKey::Branch(released.clone()),
                    start: holder_start(1),
                };
                async move {
                    PartitionTransitionResponse {
                        result: Ok(PartitionTransitionAnswer::Claim(outcome)),
                    }
                }
            })
            .expect("the holder answers claims once");
        let grown = ParametrizerPartitionEpoch::changed(
            None,
            ResolvedParametrizerPartitions::Direct(nonzero!(4u16)),
            ResolvedParametrizerPartitions::Direct(nonzero!(8u16)),
        );
        Self {
            runtime,
            authority,
            transport,
            subject: PartitionClaimSubject {
                domain,
                entity,
                epoch: grown.number,
                holder: HOLDER,
                claimant: CLAIMANT,
            },
            transition: test_unit_transition(&grown, CLAIMANT),
            key,
            holder_placement,
            placement,
            holder,
            _directory: directory,
        }
    }

    /// Installs a new schedule revision placing the holding unit on `owner`.
    fn move_holder_to(&self, owner: &ClusterNodeName) {
        let mut revision = test_execution_revision(&self.subject.domain, Vec::new());
        place_test_units(&mut revision, &self.subject.entity, [HOLDER], owner);
        install_test_domain_revision(
            &self.runtime,
            &self.subject.domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
    }

    /// Starts a second holder node `name` that serves `CheckpointServer::checkpoint()` once asked,
    /// without removing `self.holder` from `self.transport`'s live set.
    async fn start_next_holder(&self, name: &str) -> CheckpointServer {
        let next = CheckpointServer::start(&self.authority, &self.transport, name).await;
        next.finish_streams();
        let released = ReleasedBranch {
            incarnation: 1,
            last_activity: Timestamp::from_unix_nanos(1_000),
            checkpoints: vec![ReleasedCheckpoint {
                placement: self.holder_placement.to_remote(),
                snapshot: CheckpointServer::description(),
            }],
        };
        next.transport
            .register_handler::<ProcessorClaimRequest, _, _>(move |_context, _request| {
                let outcome = PartitionClaimOutcome::Released {
                    key: ReleasedKey::Branch(released.clone()),
                    start: holder_start(2),
                };
                async move {
                    PartitionTransitionResponse {
                        result: Ok(PartitionTransitionAnswer::Claim(outcome)),
                    }
                }
            })
            .expect("the next holder answers claims once");
        let all = BTreeSet::from([
            self.transport.node_id().clone(),
            self.holder.transport.node_id().clone(),
            next.transport.node_id().clone(),
        ]);
        self.transport.replace_live_nodes(&all);
        next.transport.replace_live_nodes(&all);
        next
    }

    /// Claims the key as its unit does, for input that waits or because its holder `offered` it,
    /// until `ended`, the end of the unit's moves. Says whether the claim installed the key's state.
    async fn claim(
        &self,
        offered: bool,
        ended: &CancellationToken,
    ) -> Option<error_stack::Result<bool, PartitionClaimError>> {
        let time = if offered {
            PartitionReleaseTime::AtRest
        } else {
            PartitionReleaseTime::WorkFinished
        };
        let PartitionClaimSubject { domain, entity, .. } = &self.subject;
        let claimed = claim_step(&self.runtime, domain, entity, ended, offered, || {
            self.runtime.claim_processor_key(ProcessorKeyClaim {
                subject: &self.subject,
                transition: &self.transition,
                state: RuntimeStateKind::Deduplicator,
                key: &self.key,
                time,
                own: OwnCopy::Absent,
                ended,
            })
        })
        .await?;
        let installed = match claimed {
            Ok(ClaimedKey::Installed { checkpoint, .. }) => {
                if ended.is_cancelled() {
                    return None;
                }
                if let Some(received) = checkpoint {
                    self.runtime
                        .install_claimed_checkpoint(*received)
                        .await
                        .change_context_lazy(|| PartitionClaimError::Install {
                            branch: BranchScope::from(&Some(self.key.clone())),
                        })
                        .expect("installing a claimed checkpoint on a healthy test store succeeds");
                }
                Ok(true)
            }
            Ok(ClaimedKey::Absent) => Ok(false),
            Err(error) => Err(error),
        };
        Some(installed)
    }

    /// The state the claimant's node stores for the key.
    fn stored(&self) -> Option<Vec<u8>> {
        let stored = self
            .runtime
            .stored_runtime_state_snapshot(&self.placement)
            .expect("the claimant's state store reads");
        stored.map(|stored| stored.payload)
    }
}

/// A connection can break while a holder sends a key's state, and both nodes live on. The claim
/// fetches the state again from its beginning once they are connected, and installs it. The claim of
/// a key its holder offered does too, although it takes each of its steps only once.
#[nervix_primitives::test]
async fn a_claim_whose_fetch_lost_its_connection_fetches_the_state_again() {
    for offered in [false, true] {
        let claim = ClaimFromAnotherNode::start().await;
        let ended = CancellationToken::new();
        let mut claimed = Box::pin(claim.claim(offered, &ended));
        claim.holder.until_opened(claimed.as_mut()).await;

        claim.holder.disconnect().await;
        assert!(
            claimed.as_mut().now_or_never().is_none(),
            "the claim waits for a connection to its holder, offered: {offered}"
        );
        claim.holder.finish_streams();
        claim.holder.connect();

        let claimed = timeout(PATIENCE, claimed)
            .await
            .expect("the claim goes on once the nodes are connected");
        assert!(
            matches!(claimed, Some(Ok(true))),
            "the claim installs the key's state, offered: {offered}, found {claimed:?}"
        );
        assert_eq!(claim.holder.opened_streams(), 2, "offered: {offered}");
        assert_eq!(
            claim.stored(),
            Some(CheckpointServer::checkpoint()),
            "offered: {offered}"
        );
    }
}

/// Nobody waits for a key any more once its unit's moves ended, and by then this node may keep a
/// newer copy of the key's state for the unit's next owner. So a claim whose fetch waits for a
/// connection ends with the moves, and nothing is reported.
#[nervix_primitives::test]
async fn a_claim_whose_fetch_lost_its_connection_ends_with_its_units_moves() {
    let claim = ClaimFromAnotherNode::start().await;
    let ended = CancellationToken::new();
    let mut claimed = Box::pin(claim.claim(false, &ended));
    claim.holder.until_opened(claimed.as_mut()).await;

    claim.holder.disconnect().await;
    assert!(
        claimed.as_mut().now_or_never().is_none(),
        "the claim waits for a connection to its holder"
    );
    ended.cancel();

    let claimed = timeout(PATIENCE, claimed)
        .await
        .expect("the end of the unit's moves ends the wait for a connection");
    assert!(
        claimed.is_none(),
        "nobody waits for the claim, found {claimed:?}"
    );
    assert_eq!(claim.holder.opened_streams(), 1);
    assert_eq!(claim.stored(), None);
}

/// Starts a real holder `Runtime` on `node-3` (without publishing `HOLDER` on it, or with a
/// published assignment whose store no longer holds the requested revision/history), attaches it
/// to `claim`'s interconnect, moves `HOLDER` onto it, and lets it answer `FetchStateCheckpoint`
/// through the production `Runtime::stream_state_checkpoint`.
struct HolderMovedBeforeFetch {
    claim: ClaimFromAnotherNode,
    _holder_runtime: Runtime,
    _holder_transport: nervix_interconnect::Transport,
    next: CheckpointServer,
    fetch_opened: nervix_primitives::sync::watch::Receiver<u64>,
    _holder_dir: tempfile::TempDir,
}

impl HolderMovedBeforeFetch {
    async fn start(publish_holder_assignment: bool, stored_newer_history: bool) -> Self {
        let claim = ClaimFromAnotherNode::start().await;

        let holder_dir = tempfile::tempdir().expect("the holder's state directory opens");
        let holder_db = fjall::Database::builder(holder_dir.path())
            .open()
            .expect("the holder's state database opens");
        let holder_runtime = Runtime::with_persistence(Some(holder_db), Duration::from_secs(3_600))
            .expect("the holder's runtime opens its state store");

        let old_holder_id = named::<ClusterNodeName>("node-3");
        let holder_transport = claim.authority.interconnect("test", &old_holder_id).await;
        let holder_cluster_transport = claim.authority.interconnect("test", &old_holder_id).await;
        attach_loopback_cluster_over(&holder_runtime, &old_holder_id, holder_cluster_transport)
            .await;

        let next = claim.start_next_holder("node-4").await;
        let all = BTreeSet::from([
            claim.transport.node_id().clone(),
            claim.holder.transport.node_id().clone(),
            old_holder_id.clone(),
            next.transport.node_id().clone(),
        ]);
        claim.transport.replace_live_nodes(&all);
        holder_transport.replace_live_nodes(&all);
        next.transport.replace_live_nodes(&all);
        connect_transports(&claim.transport, &holder_transport);

        let PartitionClaimSubject { domain, entity, .. } = &claim.subject;
        if publish_holder_assignment {
            install_unpaced_test_domain(&holder_runtime, domain);
            let mut revision = test_execution_revision(domain, Vec::new());
            place_test_units(&mut revision, entity, [HOLDER], &old_holder_id);
            install_test_domain_revision(
                &holder_runtime,
                domain,
                revision,
                DomainRoutingSnapshot::default(),
            );
            publish_unit_state_identity(
                &holder_runtime,
                DomainNodeUnitRef::new(entity.clone().in_domain(domain), HOLDER),
            );
            if stored_newer_history {
                let newer = PersistedRuntimeStateEntry {
                    lineage: CheckpointLineage::new(1),
                    lsm: 7,
                    payload: b"newer history on moved holder".to_vec(),
                };
                holder_runtime
                    .inner
                    .state_store
                    .as_ref()
                    .expect("holder has state store")
                    .persist_captured_snapshot(&claim.holder_placement, &newer)
                    .expect("holder stores newer history");
            }
        }

        let released = ReleasedBranch {
            incarnation: 1,
            last_activity: Timestamp::from_unix_nanos(1_000),
            checkpoints: vec![ReleasedCheckpoint {
                placement: claim.holder_placement.to_remote(),
                snapshot: CheckpointServer::description(),
            }],
        };
        holder_transport
            .register_handler::<ProcessorClaimRequest, _, _>(move |_context, _request| {
                let outcome = PartitionClaimOutcome::Released {
                    key: ReleasedKey::Branch(released.clone()),
                    start: holder_start(1),
                };
                async move {
                    PartitionTransitionResponse {
                        result: Ok(PartitionTransitionAnswer::Claim(outcome)),
                    }
                }
            })
            .expect("the old holder answers release");

        let (fetch_opening, fetch_opened) = nervix_primitives::sync::watch::channel(0_u64);
        let holder_for_stream = holder_runtime.clone();
        let peer_for_stream = claim.transport.node_id().clone();
        holder_transport
            .register_stream_handler::<FetchStateCheckpoint, _, _>(move |_context, request| {
                let holder = holder_for_stream.clone();
                let peer = peer_for_stream.clone();
                fetch_opening.send_modify(|count| *count += 1);
                async move { holder.stream_state_checkpoint(&peer, request).await }
            })
            .expect("the old holder serves FetchStateCheckpoint");

        claim.move_holder_to(&old_holder_id);

        Self {
            claim,
            _holder_runtime: holder_runtime,
            _holder_transport: holder_transport,
            next,
            fetch_opened,
            _holder_dir: holder_dir,
        }
    }

    fn move_holder_to_next(&self) {
        self.claim.move_holder_to(self.next.transport.node_id());
    }

    async fn claim(
        &self,
        ended: &CancellationToken,
    ) -> Option<error_stack::Result<bool, PartitionClaimError>> {
        self.claim.claim(false, ended).await
    }

    fn stored(&self) -> Option<Vec<u8>> {
        self.claim.stored()
    }
}

/// The holder's unit leaves its server right between answering the release and opening the
/// checkpoint fetch. The old server refuses with a typed precondition change, so once the new
/// schedule places the holder on another server the claim starts again there and installs the
/// state.
#[nervix_primitives::test]
async fn a_claim_whose_holder_moves_before_the_fetch_opens_asks_the_new_owner() {
    let fixture = HolderMovedBeforeFetch::start(false, false).await;
    let ended = CancellationToken::new();
    let mut claimed = Box::pin(fixture.claim(&ended));
    let mut opened = fixture.fetch_opened.clone();
    timeout(PATIENCE, async {
        nervix_primitives::select! {
            done = claimed.as_mut() => {
                panic!("a moved holder must not end the claim for good, found {done:?}");
            }
            seen = opened.wait_for(|count| *count > 0) => {
                seen.expect("watch stays open while test runs");
            }
        }
    })
    .await
    .expect("the claimant opens the fetch at the old holder");

    fixture.move_holder_to_next();

    let claimed = timeout(PATIENCE, claimed)
        .await
        .expect("the claim asks the new holder once the schedule moves it");
    assert!(
        matches!(claimed, Some(Ok(true))),
        "the claim installs the key's state from the new owner, found {claimed:?}"
    );
    assert_eq!(fixture.next.opened_streams(), 1);
    assert_eq!(fixture.stored(), Some(CheckpointServer::checkpoint()));
}

/// The old server still carries the placement (for example as a replica after a move), but no
/// longer holds the released revision or history. It refuses with a typed precondition change so
/// the claim restarts at the unit's current owner.
#[nervix_primitives::test]
async fn a_claim_whose_released_revision_is_gone_at_the_holder_asks_the_new_owner() {
    for stored_newer_history in [false, true] {
        let fixture = HolderMovedBeforeFetch::start(true, stored_newer_history).await;
        let ended = CancellationToken::new();
        let mut claimed = Box::pin(fixture.claim(&ended));
        let mut opened = fixture.fetch_opened.clone();
        timeout(PATIENCE, async {
            nervix_primitives::select! {
                done = claimed.as_mut() => {
                    panic!(
                        "a missing or superseded revision must not end the claim for good \
                         (stored_newer_history={stored_newer_history}), found {done:?}"
                    );
                }
                seen = opened.wait_for(|count| *count > 0) => {
                    seen.expect("watch stays open while test runs");
                }
            }
        })
        .await
        .expect("the claimant opens the fetch at the old holder");

        fixture.move_holder_to_next();

        let claimed = timeout(PATIENCE, claimed)
            .await
            .expect("the claim asks the new holder once the schedule moves it");
        assert!(
            matches!(claimed, Some(Ok(true))),
            "the claim installs the key's state (stored_newer_history={stored_newer_history}), \
             found {claimed:?}"
        );
        assert_eq!(fixture.next.opened_streams(), 1);
        assert_eq!(fixture.stored(), Some(CheckpointServer::checkpoint()));
    }
}

/// The connection to the old holder breaks while the fetch runs, so the claim waits for a
/// connection to it. While that node stays unreachable, a new schedule moves the holding unit to
/// another server. The claim stops waiting on the old server as soon as the schedule installs and
/// fetches the state from the new owner.
#[nervix_primitives::test]
async fn a_claim_whose_holder_moves_while_the_fetch_waits_for_a_connection_asks_the_new_owner() {
    let claim = ClaimFromAnotherNode::start().await;
    let ended = CancellationToken::new();
    let mut claimed = Box::pin(claim.claim(false, &ended));
    claim.holder.until_opened(claimed.as_mut()).await;

    claim.holder.disconnect().await;
    assert!(
        claimed.as_mut().now_or_never().is_none(),
        "the claim waits for a connection to the old holder"
    );

    let next = claim.start_next_holder("node-3").await;
    claim.move_holder_to(next.transport.node_id());

    let claimed = timeout(PATIENCE, claimed)
        .await
        .expect("the claim stops waiting for the old holder once the schedule moves it");
    assert!(
        matches!(claimed, Some(Ok(true))),
        "the claim installs the key's state from the new holder, found {claimed:?}"
    );
    assert_eq!(next.opened_streams(), 1);
    assert_eq!(claim.stored(), Some(CheckpointServer::checkpoint()));
}

/// A real fetch failure that every later attempt would meet the same way still ends the claim for
/// good instead of retrying forever.
#[nervix_primitives::test]
async fn a_claim_whose_fetch_fails_for_good_still_ends() {
    let claim = ClaimFromAnotherNode::start().await;
    let broken = claim
        .authority
        .interconnect("test", &named::<ClusterNodeName>("node-3"))
        .await;
    connect_transports(&claim.transport, &broken);
    let all = BTreeSet::from([
        claim.transport.node_id().clone(),
        claim.holder.transport.node_id().clone(),
        broken.node_id().clone(),
    ]);
    claim.transport.replace_live_nodes(&all);
    broken.replace_live_nodes(&all);
    let released = ReleasedBranch {
        incarnation: 1,
        last_activity: Timestamp::from_unix_nanos(1_000),
        checkpoints: vec![ReleasedCheckpoint {
            placement: claim.holder_placement.to_remote(),
            snapshot: CheckpointServer::description(),
        }],
    };
    broken
        .register_handler::<ProcessorClaimRequest, _, _>(move |_context, _request| {
            let outcome = PartitionClaimOutcome::Released {
                key: ReleasedKey::Branch(released.clone()),
                start: holder_start(2),
            };
            async move {
                PartitionTransitionResponse {
                    result: Ok(PartitionTransitionAnswer::Claim(outcome)),
                }
            }
        })
        .expect("broken holder answers release");
    broken
        .register_stream_handler::<FetchStateCheckpoint, _, _>(|_context, _request| async {
            Err::<StreamingResponse, _>(Report::new(StreamHandlerError::new(
                "unrecoverable storage decode failure",
            )))
        })
        .expect("broken holder fails streams");
    claim.move_holder_to(broken.node_id());

    let ended = CancellationToken::new();
    let claimed = timeout(PATIENCE, claim.claim(false, &ended))
        .await
        .expect("an unavoidable fetch failure ends the claim");
    assert!(
        matches!(claimed, Some(Err(_))),
        "an unavoidable fetch failure must fail the claim, found {claimed:?}"
    );
    assert_eq!(claim.stored(), None);
}

/// A claim whose fetch finishes after its own unit has left this server (for example after a
/// forced takeover left this server as a replica holding a newer copy for the next owner) must
/// install nothing and leave the newer copy untouched.
#[nervix_primitives::test]
async fn a_claim_whose_own_unit_left_while_its_fetch_was_in_flight_installs_nothing() {
    let claim = ClaimFromAnotherNode::start().await;
    let ended = CancellationToken::new();
    let mut claimed = Box::pin(claim.claim(false, &ended));
    claim.holder.until_opened(claimed.as_mut()).await;

    // The claimant's own unit leaves this server, which now holds a newer copy from the unit's
    // next owner.
    ended.cancel();
    let newer_copy = b"newer replica copy from next owner".to_vec();
    claim
        .runtime
        .inner
        .state_store
        .as_ref()
        .expect("claimant has state store")
        .persist_captured_snapshot(
            &claim.placement,
            &PersistedRuntimeStateEntry {
                lineage: CheckpointLineage::new(1),
                lsm: 9,
                payload: newer_copy.clone(),
            },
        )
        .expect("stores newer replica copy");

    // Now the slow fetch from the old holder finishes.
    claim.holder.finish_streams();

    let claimed = timeout(PATIENCE, claimed)
        .await
        .expect("the ended claim returns promptly");
    assert!(
        claimed.is_none(),
        "a claim whose unit left reports nothing, found {claimed:?}"
    );
    assert_eq!(
        claim.stored(),
        Some(newer_copy),
        "a stale claim must not overwrite a newer copy stored after its unit left"
    );
}

/// Even when a claim's fetch completes right before its unit leaves (so `claim_processor_key`
/// already returned `ClaimedKey::Installed` carrying the fetched copy), dropping the result
/// without handing it to the unit supervisor leaves a newer replica copy untouched.
#[nervix_primitives::test]
async fn a_fetched_claim_dropped_before_supervisor_install_leaves_newer_copy_untouched() {
    let claim = ClaimFromAnotherNode::start().await;
    let newer_copy = b"newer replica copy from next owner".to_vec();
    claim
        .runtime
        .inner
        .state_store
        .as_ref()
        .expect("claimant has state store")
        .persist_captured_snapshot(
            &claim.placement,
            &PersistedRuntimeStateEntry {
                lineage: CheckpointLineage::new(1),
                lsm: 9,
                payload: newer_copy.clone(),
            },
        )
        .expect("stores newer replica copy");

    claim.holder.finish_streams();
    let ended = CancellationToken::new();
    let fetched = timeout(
        PATIENCE,
        claim.runtime.claim_processor_key(ProcessorKeyClaim {
            subject: &claim.subject,
            transition: &claim.transition,
            state: RuntimeStateKind::Deduplicator,
            key: &claim.key,
            time: PartitionReleaseTime::WorkFinished,
            own: OwnCopy::Absent,
            ended: &ended,
        }),
    )
    .await
    .expect("the fetch finishes")
    .expect("the fetch succeeds");
    assert!(matches!(fetched, ClaimedKey::Installed { .. }));

    // The unit supervisor exited or discarded the claim without installing it.
    drop(fetched);
    assert_eq!(
        claim.stored(),
        Some(newer_copy),
        "a fetched claim must not mutate the store before the owning supervisor installs it"
    );
}
