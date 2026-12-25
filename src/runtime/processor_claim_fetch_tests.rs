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

use std::time::Duration;

use futures_util::FutureExt as _;
use nervix_interconnect::{
    PartitionTransitionAnswer, PartitionTransitionResponse, ProcessorClaimRequest,
};
use nervix_models::{ClusterNodeName, ParametrizerName, ResolvedParametrizerPartitions};
use nervix_primitives::time::timeout;
use nonzero_ext::nonzero;

use super::*;
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::{
        DomainRoutingSnapshot, RelayPartitioning,
        checkpoint_server_fixtures::{CheckpointServer, PATIENCE},
        test_fixtures::{
            attach_loopback_cluster_over, domain, holder_start, install_test_domain_revision,
            install_unpaced_test_domain, named, place_test_units, publish_unit_state_identity,
            string_branch_key, test_execution_revision,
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
    subject: PartitionClaimSubject,
    /// What the claimant executes in: its parametrizer went from four partitions to eight.
    transition: UnitPartitionTransition,
    key: BranchKey,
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
        let released = ReleasedBranch {
            incarnation: 1,
            last_activity: Timestamp::from_unix_nanos(1_000),
            checkpoints: vec![ReleasedCheckpoint {
                placement: placement_in(HOLDER).to_remote(),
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
        let epoch = PartitionEpochNumber::FIRST.next();
        let divided_by = |partitions| {
            RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(partitions))
        };
        Self {
            runtime,
            subject: PartitionClaimSubject {
                domain,
                entity,
                epoch,
                holder: HOLDER,
                claimant: CLAIMANT,
            },
            transition: UnitPartitionTransition {
                parametrizer: named::<ParametrizerName>("by_tenant"),
                epoch,
                current: divided_by(nonzero!(8u16)),
                previous: divided_by(nonzero!(4u16)),
                unit: CLAIMANT,
            },
            key,
            placement,
            holder,
            _directory: directory,
        }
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
            self.runtime.claim_processor_key(
                &self.subject,
                &self.transition,
                RuntimeStateKind::Deduplicator,
                &self.key,
                time,
                ended,
            )
        })
        .await?;
        Some(claimed.map(|claimed| match claimed {
            ClaimedKey::Installed { .. } => true,
            ClaimedKey::Absent => false,
        }))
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
