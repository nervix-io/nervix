//! What a node keeps for the coordinators of backups: its shares of their cuts, and the staging
//! room it promised them.
//!
//! Layer: control plane.
//! - **Owns.** Which shares and which promised room belong to a coordination, until when they are
//!   kept at most, and that a coordination keeps nothing once its coordinator released it.
//! - **Depends on.** The coordination identity a request names, captured shares and staging claims.
//! - **Must not know.** Whether a coordinator still lives, how a share is captured, or what an
//!   archive holds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeMap;

use ahash::RandomState;
use error_stack::Report;
use nervix_backup::SectionPath;
use nervix_models::{CoordinationIdentity, DomainName};
use nervix_primitives::{collections::DashMap, sync::Arc, time::Instant};
use thiserror::Error;

use super::{
    captured_sections::{CapturedShare, PlacedSection},
    interconnect::{CapturedSectionInventory, ReleasedCapture},
};
use crate::runtime::StagingClaim;

/// A coordinator released its coordination before this node finished what it had asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("the coordinator already released everything this node keeps for it")]
pub(super) struct CoordinationReleased;

/// What this node keeps for one coordination.
struct KeptCapture {
    contents: KeptContents,
    /// When nobody can ask for the contents any more, whatever became of their coordinator.
    expires_at: Instant,
}

enum KeptContents {
    /// The coordinator may still ask for the shares, and capture into the room.
    Running {
        shares: BTreeMap<DomainName, CapturedShare>,
        room: Option<Arc<StagingClaim>>,
    },
    /// The coordinator needs nothing more. A request it gave up on can still be running here, and
    /// what comes of it is given back at once.
    Released,
}

impl KeptContents {
    fn running() -> Self {
        Self::Running {
            shares: BTreeMap::new(),
            room: None,
        }
    }
}

/// Everything this node keeps for backups, whether another node coordinates them or it does itself.
#[derive(Default)]
pub(in crate::application) struct CoordinatedCaptures {
    kept: DashMap<CoordinationIdentity, KeptCapture, RandomState>,
}

impl CoordinatedCaptures {
    /// Keeps `share` for `coordination`, in place of an earlier one of the same domain.
    pub(super) fn keep(
        &self,
        coordination: CoordinationIdentity,
        domain: DomainName,
        share: CapturedShare,
        expires_at: Instant,
    ) -> Result<(), Report<CoordinationReleased>> {
        let mut kept = self
            .kept
            .entry(coordination)
            .or_insert_with(|| KeptCapture {
                contents: KeptContents::running(),
                expires_at,
            });
        let KeptContents::Running { shares, .. } = &mut kept.contents else {
            return Err(Report::new(CoordinationReleased));
        };
        shares.insert(domain, share);
        kept.expires_at = kept.expires_at.max(expires_at);
        Ok(())
    }

    /// Keeps the room `coordination` was promised, in place of an earlier promise.
    pub(super) fn promise(
        &self,
        coordination: CoordinationIdentity,
        claim: StagingClaim,
        expires_at: Instant,
    ) -> Result<(), Report<CoordinationReleased>> {
        let mut kept = self
            .kept
            .entry(coordination)
            .or_insert_with(|| KeptCapture {
                contents: KeptContents::running(),
                expires_at,
            });
        let KeptContents::Running { room, .. } = &mut kept.contents else {
            return Err(Report::new(CoordinationReleased));
        };
        *room = Some(Arc::new(claim));
        kept.expires_at = kept.expires_at.max(expires_at);
        Ok(())
    }

    /// The room `coordination` was promised here, if any.
    pub(super) fn promised(
        &self,
        coordination: &CoordinationIdentity,
    ) -> Option<Arc<StagingClaim>> {
        let kept = self.kept.get(coordination)?;
        match &kept.contents {
            KeptContents::Running { room, .. } => room.clone(),
            KeptContents::Released => None,
        }
    }

    /// The sections `coordination` captured of `domain`, in the order of their paths. Absent when
    /// the node keeps no share of it.
    pub(super) fn inventory(
        &self,
        coordination: &CoordinationIdentity,
        domain: &DomainName,
    ) -> Option<Vec<CapturedSectionInventory>> {
        let kept = self.kept.get(coordination)?;
        match &kept.contents {
            KeptContents::Running { shares, .. } => Some(shares.get(domain)?.inventory()),
            KeptContents::Released => None,
        }
    }

    /// Where one section `coordination` captured of `domain` lies.
    pub(super) fn section(
        &self,
        coordination: &CoordinationIdentity,
        domain: &DomainName,
        path: &SectionPath,
    ) -> Option<PlacedSection> {
        let kept = self.kept.get(coordination)?;
        match &kept.contents {
            KeptContents::Running { shares, .. } => shares.get(domain)?.section(path),
            KeptContents::Released => None,
        }
    }

    /// Gives back what `coordination` needs no longer. A coordination that needs nothing more is
    /// remembered until `remembered_until`, by when no request it gave up on still runs.
    pub(super) fn release(
        &self,
        coordination: CoordinationIdentity,
        released: &ReleasedCapture,
        remembered_until: Instant,
    ) {
        match released {
            ReleasedCapture::Domain(domain) => {
                let Some(mut kept) = self.kept.get_mut(&coordination) else {
                    return;
                };
                if let KeptContents::Running { shares, .. } = &mut kept.contents {
                    shares.remove(domain);
                }
            }
            ReleasedCapture::Everything => {
                self.kept.insert(
                    coordination,
                    KeptCapture {
                        contents: KeptContents::Released,
                        expires_at: remembered_until,
                    },
                );
            }
        }
    }

    /// Gives back everything of the coordinations `keeps` refuses, asked with the instant each
    /// expires at.
    pub(super) fn retain(&self, mut keeps: impl FnMut(&CoordinationIdentity, Instant) -> bool) {
        self.kept
            .retain(|coordination, kept| keeps(coordination, kept.expires_at));
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "loom"))))]
mod tests {
    use std::time::Duration;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_backup::RecordKind;
    use nervix_models::ClusterNodeName;

    use super::*;
    use crate::{
        application::backup::captured_sections::SectionCapture,
        runtime::{Runtime, StagingNeed},
    };

    /// A node whose staging area holds three files of up to one MiB, and one coordination of it.
    struct KeepingNode {
        runtime: Runtime,
        captures: CoordinatedCaptures,
        coordination: CoordinationIdentity,
        domain: DomainName,
        later: Instant,
    }

    impl KeepingNode {
        fn new() -> Self {
            Self {
                runtime: Runtime::with_staging_area(3, None),
                captures: CoordinatedCaptures::default(),
                coordination: CoordinationIdentity::new(
                    ClusterNodeName::parse("coordinator").assured("the node name is valid"),
                    7,
                    1,
                ),
                domain: DomainName::parse("kept").assured("the domain name is valid"),
                later: Instant::now() + Duration::from_secs(3600),
            }
        }

        fn path(&self) -> SectionPath {
            SectionPath::domain_record(&self.domain)
        }

        /// A share of one small section, which takes one MiB of the staging area.
        async fn share(&self) -> CapturedShare {
            let staging = self.runtime.snapshot_staging();
            let mut capture = SectionCapture::into_volume(&self.domain, staging.volume());
            capture
                .record(
                    self.runtime.executor(),
                    self.path(),
                    RecordKind::KafkaOffsets,
                    vec![1, 2, 3],
                )
                .await
                .assured("a three-byte section fits the area");
            capture
                .finish(staging.area_bytes())
                .await
                .assured("the share completes")
        }

        /// Room of the area no file holds and no claim was promised, in MiB.
        fn free_mebibytes(&self) -> u64 {
            let staging = self.runtime.snapshot_staging();
            let mut free = 0;
            for mebibytes in 1..=3_u64 {
                let claimed = staging
                    .claim_now(StagingNeed::of_file(mebibytes << 20))
                    .assured("the area is three MiB");
                if claimed.is_some() {
                    free = mebibytes;
                }
            }
            free
        }
    }

    #[nervix_primitives::test]
    async fn a_coordination_keeps_its_shares_and_its_room_until_it_releases_them() {
        let node = KeepingNode::new();
        let promised = node
            .runtime
            .snapshot_staging()
            .claim_now(StagingNeed::of_file(1))
            .assured("one MiB is less than the area")
            .assured("the area is empty");
        node.captures
            .promise(node.coordination.clone(), promised, node.later)
            .assured("the coordination still runs");
        let share = node.share().await;
        node.captures
            .keep(
                node.coordination.clone(),
                node.domain.clone(),
                share,
                node.later,
            )
            .assured("the coordination still runs");

        assert_eq!(node.free_mebibytes(), 1);
        let inventory = node
            .captures
            .inventory(&node.coordination, &node.domain)
            .assured("the node keeps the share");
        assert_eq!(inventory.len(), 1);
        assert_eq!(inventory[0].length, 3);
        assert_eq!(inventory[0].path, node.path().as_str());
        let placed = node
            .captures
            .section(&node.coordination, &node.domain, &node.path())
            .assured("the share has the section");
        assert_eq!(placed.part.length, 3);
        drop(placed);

        node.captures.release(
            node.coordination.clone(),
            &ReleasedCapture::Domain(node.domain.clone()),
            node.later,
        );
        assert!(
            node.captures
                .inventory(&node.coordination, &node.domain)
                .is_none(),
            "a released domain keeps no share"
        );
        assert_eq!(node.free_mebibytes(), 2);
        assert!(
            node.captures.promised(&node.coordination).is_some(),
            "the room stays for the domains that follow"
        );

        node.captures.release(
            node.coordination.clone(),
            &ReleasedCapture::Everything,
            node.later,
        );
        assert!(node.captures.promised(&node.coordination).is_none());
        assert_eq!(node.free_mebibytes(), 3);
    }

    /// The coordinator can give up on a request while this node still works on it. What comes of it
    /// after the release has no one to take it, so its room is given back at once.
    #[nervix_primitives::test]
    async fn what_a_node_finishes_after_the_release_is_given_back_at_once() {
        let node = KeepingNode::new();
        let share = node.share().await;
        let promised = node
            .runtime
            .snapshot_staging()
            .claim_now(StagingNeed::of_file(1))
            .assured("one MiB is less than the area")
            .assured("the area has two MiB left");
        node.captures.release(
            node.coordination.clone(),
            &ReleasedCapture::Everything,
            node.later,
        );

        let late_share = node
            .captures
            .keep(
                node.coordination.clone(),
                node.domain.clone(),
                share,
                node.later,
            )
            .err()
            .assured("a released coordination keeps no share");
        assert_eq!(*late_share.current_context(), CoordinationReleased);
        let late_room = node
            .captures
            .promise(node.coordination.clone(), promised, node.later)
            .err()
            .assured("a released coordination keeps no room");
        assert_eq!(*late_room.current_context(), CoordinationReleased);

        assert_eq!(node.free_mebibytes(), 3);
        assert!(
            node.captures
                .inventory(&node.coordination, &node.domain)
                .is_none()
        );
    }

    /// The node forgets a coordination once nothing can ask for it, released or not.
    #[nervix_primitives::test]
    async fn a_sweep_gives_back_what_it_refuses_to_keep() {
        let node = KeepingNode::new();
        let share = node.share().await;
        node.captures
            .keep(
                node.coordination.clone(),
                node.domain.clone(),
                share,
                node.later,
            )
            .assured("the coordination still runs");
        node.captures.retain(|coordination, expires_at| {
            assert_eq!(coordination, &node.coordination);
            assert_eq!(expires_at, node.later);
            true
        });
        assert_eq!(node.free_mebibytes(), 2);

        node.captures.retain(|_, _| false);
        assert_eq!(node.free_mebibytes(), 3);

        node.captures.release(
            node.coordination.clone(),
            &ReleasedCapture::Everything,
            node.later,
        );
        node.captures.retain(|_, _| false);
        let share = node.share().await;
        node.captures
            .keep(
                node.coordination.clone(),
                node.domain.clone(),
                share,
                node.later,
            )
            .assured("a forgotten coordination starts anew");
    }
}
