//! The staging room a backup needs on every node, and the promises of it.
//!
//! Layer: control plane.
//! - **Owns.** What a backup's files take on each node, as a pass that staged nothing counted them;
//!   what the attempt after one that fell short claims there; and the wait for those claims, one
//!   node after another in the order of their names.
//! - **Depends on.** What the nodes counted of their captures, each node's staging area behind its
//!   reservation request, and the coordinator's elected tenure.
//! - **Must not know.** How a cut holds a domain still, what a section holds, or how a node divides
//!   its staging area.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeMap;

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_interconnect::backup::CaptureRoom;
use nervix_models::{ClusterNodeName, Timestamp};
use nervix_primitives::time::{Instant, timeout_at};
use tracing::info;

use super::{
    BackupError, CapturePass,
    interconnect::{ReserveCaptureRoom, StagingRoomRefusal},
};
use crate::{
    application::{domain_clock::time_until, session_service::SessionServiceImpl},
    runtime::StagingNeed,
};

/// What one node holds for a backup while it holds the most, and what its staging area holds in all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct NodeNeed {
    needed: StagingNeed,
    area: StagingNeed,
}

/// The files a backup writes, as a pass that staged nothing counted them.
#[derive(Debug, Default)]
pub(super) struct CountedFiles {
    /// What each other node holds. It captures one domain at a time, and drops that share once the
    /// coordinator received it.
    owners: BTreeMap<ClusterNodeName, NodeNeed>,
    /// The shares the coordinator captures itself and keeps for as long as the archive exists.
    kept: StagingNeed,
    /// The bytes the coordinator receives from other nodes into the archive's own file, before the
    /// archive's frame is written behind them.
    received_bytes: u64,
    /// The largest stored checkpoint the coordinator copies beside them. It copies one at a time.
    largest_copy: Option<u64>,
}

impl CountedFiles {
    /// Counts a share the coordinator captures itself.
    pub(super) fn own_share(&mut self, share: CaptureRoom) {
        self.kept = self.kept.and(sections_of(share));
        self.largest_copy = self.largest_copy.max(share.largest_copy_bytes);
    }

    /// Counts a share `owner` captures and the coordinator receives into the archive's own file.
    pub(super) fn received_share(&mut self, owner: &ClusterNodeName, share: CaptureRoom) {
        self.received_bytes = self
            .received_bytes
            .checked_add(share.sections_bytes)
            .assured("the layout counted every received section within the address space");
        let needed = sections_of(share).and(copy_of(share.largest_copy_bytes));
        let owner = self.owners.entry(owner.clone()).or_insert(NodeNeed {
            needed,
            area: StagingNeed::of_file(share.area_bytes),
        });
        owner.needed = owner.needed.max(needed);
    }

    /// What every node needs, once the archive's frame turned out to take `frame_bytes` on
    /// `coordinator`, whose whole staging area holds `area_bytes`.
    pub(super) fn framed(
        self,
        coordinator: ClusterNodeName,
        frame_bytes: u64,
        area_bytes: u64,
    ) -> BackupNeeds {
        let mut nodes = self.owners;
        let archive_file_bytes = self
            .received_bytes
            .checked_add(frame_bytes)
            .assured("the layout counted every received section and the frame within u64");
        nodes.insert(
            coordinator,
            NodeNeed {
                needed: self
                    .kept
                    .and(copy_of(self.largest_copy))
                    .and(StagingNeed::of_file(archive_file_bytes)),
                area: StagingNeed::of_file(area_bytes),
            },
        );
        BackupNeeds { nodes }
    }
}

/// The room of the file that holds a share. A share without a section has none.
fn sections_of(share: CaptureRoom) -> StagingNeed {
    if share.sections_bytes == 0 {
        return StagingNeed::default();
    }
    StagingNeed::of_file(share.sections_bytes)
}

/// The room of the copy of a stored checkpoint, where a share reads one.
fn copy_of(bytes: Option<u64>) -> StagingNeed {
    match bytes {
        Some(bytes) => StagingNeed::of_file(bytes),
        None => StagingNeed::default(),
    }
}

/// What a backup needs on every node it captures from, and on its coordinator.
#[derive(Debug)]
pub(super) struct BackupNeeds {
    nodes: BTreeMap<ClusterNodeName, NodeNeed>,
}

/// The room every node is asked to promise before the next attempt of a backup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RoomClaims {
    nodes: BTreeMap<ClusterNodeName, StagingNeed>,
}

impl BackupNeeds {
    /// What to claim after an attempt under `earlier` claims in which the node `short` had no room.
    ///
    /// A domain that runs on can hold more by the time it is captured than when it was counted. So
    /// no claim shrinks from one attempt to the next, and the node that fell short is asked for at
    /// least twice as much: a backup starts over a few times at most, and ends once a whole
    /// staging area was not enough.
    pub(super) fn claims_after(
        &self,
        earlier: Option<&RoomClaims>,
        short: &ClusterNodeName,
    ) -> Result<RoomClaims, Report<BackupError>> {
        let mut nodes = BTreeMap::new();
        for (node, need) in &self.nodes {
            let earlier = match earlier {
                Some(claims) => claims.nodes.get(node).copied().unwrap_or_default(),
                None => StagingNeed::default(),
            };
            let mut claimed = need.needed.max(earlier);
            if node == short {
                claimed = claimed.max(more_than(earlier, need.area));
            }
            if claimed > need.area {
                return Err(Report::new(BackupError::LargerThanStagingArea {
                    node: node.clone(),
                    needed: claimed.mebibytes(),
                    area: need.area.mebibytes(),
                }));
            }
            if claimed > StagingNeed::default() {
                nodes.insert(node.clone(), claimed);
            }
        }
        Ok(RoomClaims { nodes })
    }
}

/// The least to claim where `claimed` was not enough: twice as much, up to the whole `area`, and
/// more than the area once all of it was claimed.
fn more_than(claimed: StagingNeed, area: StagingNeed) -> StagingNeed {
    let one_more = claimed.and(StagingNeed::of_file(0));
    claimed.and(claimed).min(area).max(one_more)
}

impl SessionServiceImpl {
    /// Waits until every node promised `pass` the room `claims` names there. The backup holds
    /// nothing else meanwhile, and the domains it backs up keep running.
    ///
    /// Every backup asks the nodes in the order of their names. A backup that waits for a node was
    /// promised room only on nodes before it, so two backups never wait for each other. The wait
    /// ends without the room when the backup's retry validity ends, from when on nobody could
    /// download its archive, and when this node leads the cluster no longer.
    pub(super) async fn claim_backup_room(
        &self,
        claims: &RoomClaims,
        valid_until: Timestamp,
        pass: &mut CapturePass,
    ) -> Result<(), Report<BackupError>> {
        let local = self.inner.consensus.local_node_id();
        let tenure = match self.inner.consensus.current_leader_tenure() {
            Some(tenure) if tenure.leader_id() == local => tenure,
            _ => return Err(Report::new(BackupError::TenureLostBeforeCapture)),
        };
        let mut topology = self.inner.consensus.subscribe_topology();
        let deadline = Instant::now() + time_until(valid_until);
        for (node, needed) in &claims.nodes {
            nervix_primitives::task::consume_budget().await;
            info!(
                coordination = %pass.coordination,
                node = %node,
                mebibytes = needed.mebibytes(),
                "a backup waits until the node's staging area has room for what it captures"
            );
            pass.reached.insert(node.clone());
            let request = ReserveCaptureRoom {
                coordination: pass.coordination.clone(),
                room_bytes: needed.bytes(),
            };
            let promise = async {
                if node == local {
                    return Ok(self.handle_capture_room_request(node, request).await);
                }
                self.inner.interconnect.request(node, request).await
            };
            let waited = nervix_primitives::declare_timer!(
                deadline,
                "A backup's wait for staging room ends with the retry validity of its command",
                timeout_at(deadline, async {
                    nervix_primitives::select! {
                        biased;
                        _ = topology.changed_tenure(Some(&tenure)) => {
                            Err(Report::new(BackupError::TenureLostBeforeCapture))
                        }
                        promised = promise => Ok(promised),
                    }
                })
            )
            .await;
            let Ok(answered) = waited else {
                return Err(Report::new(BackupError::StagingRoomWaitExpired {
                    node: node.clone(),
                }));
            };
            let promised = answered?
                .change_context_lazy(|| BackupError::StagingRoomRefused { node: node.clone() })?;
            promised.map_err(|refusal| refused_room(node, refusal))?;
        }
        Ok(())
    }
}

/// Why `node` promised a backup no room, as the backup reports it.
fn refused_room(node: &ClusterNodeName, refusal: StagingRoomRefusal) -> Report<BackupError> {
    let context = match refusal {
        StagingRoomRefusal::LargerThanArea {
            asked_bytes,
            area_bytes,
        } => BackupError::LargerThanStagingArea {
            node: node.clone(),
            needed: StagingNeed::of_file(asked_bytes).mebibytes(),
            area: StagingNeed::of_file(area_bytes).mebibytes(),
        },
        StagingRoomRefusal::NotLeader | StagingRoomRefusal::Released => {
            BackupError::StagingRoomRefused { node: node.clone() }
        }
    };
    Report::new(refusal).change_context(context)
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;

    const MIB: u64 = 1024 * 1024;

    fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).assured("the test node name is valid")
    }

    /// A share of `sections` MiB, read from stored checkpoints of up to `copy` MiB, on a node whose
    /// staging area holds 100 MiB.
    fn share(sections: u64, copy: Option<u64>) -> CaptureRoom {
        CaptureRoom {
            sections_bytes: sections * MIB,
            largest_copy_bytes: copy.map(|copy| copy * MIB),
            area_bytes: 100 * MIB,
        }
    }

    fn mebibytes(claims: &RoomClaims) -> Vec<(&str, u64)> {
        let mut claimed = Vec::new();
        for (node, needed) in &claims.nodes {
            claimed.push((node.as_str(), needed.mebibytes()));
        }
        claimed
    }

    /// Two domains: the coordinator `b` captures 3 and 4 MiB itself and receives 5 and 6 MiB from
    /// `a`, which holds one of its shares at a time. `c` captures nothing.
    fn needs(frame_bytes: u64) -> BackupNeeds {
        let mut files = CountedFiles::default();
        files.own_share(share(3, Some(2)));
        files.received_share(&node("a"), share(5, Some(9)));
        files.received_share(&node("c"), share(0, None));
        files.own_share(share(4, Some(1)));
        files.received_share(&node("a"), share(6, None));
        files.received_share(&node("c"), share(0, None));
        files.framed(node("b"), frame_bytes, 100 * MIB)
    }

    /// An owner needs room for its largest share and what it copies beside it. The coordinator
    /// needs room for every share, for the largest copy it reads and for the archive's frame. A node
    /// that captures nothing is asked for nothing.
    #[test]
    fn every_node_is_asked_for_what_it_holds_at_once() {
        let claims = needs(1)
            .claims_after(None, &node("a"))
            .assured("the backup fits every staging area");

        assert_eq!(
            mebibytes(&claims),
            [("a", 5 + 9), ("b", 3 + 4 + 5 + 6 + 2 + 1)]
        );
    }

    /// The node that fell short is asked for twice what it was promised before. No other claim
    /// shrinks, although the domain holds less by now.
    #[test]
    fn a_node_that_fell_short_is_asked_for_twice_as_much() {
        let first = needs(1)
            .claims_after(None, &node("a"))
            .assured("the backup fits every staging area");
        let mut files = CountedFiles::default();
        files.own_share(share(1, None));
        files.received_share(&node("a"), share(1, None));
        let shrunk = files.framed(node("b"), 1, 100 * MIB);

        let second = shrunk
            .claims_after(Some(&first), &node("a"))
            .assured("the backup fits every staging area");

        assert_eq!(mebibytes(&second), [("a", 28), ("b", 21)]);
    }

    /// A node that fell short of a share the count did not see is asked for room all the same, so
    /// the backup never repeats the attempt it just made.
    #[test]
    fn a_node_that_was_counted_empty_and_fell_short_is_asked_for_room() {
        let first = needs(1)
            .claims_after(None, &node("c"))
            .assured("the backup fits every staging area");
        assert_eq!(mebibytes(&first), [("a", 14), ("b", 21), ("c", 1)]);

        let second = needs(1)
            .claims_after(Some(&first), &node("c"))
            .assured("the backup fits every staging area");
        assert_eq!(mebibytes(&second), [("a", 14), ("b", 21), ("c", 2)]);
    }

    /// Repeated shortfalls reach the whole staging area, and end there.
    #[test]
    fn a_backup_ends_once_a_whole_staging_area_was_not_enough() {
        let mut claims = needs(1)
            .claims_after(None, &node("a"))
            .assured("the backup fits every staging area");
        let mut asked = Vec::new();
        let refusal = loop {
            match needs(1).claims_after(Some(&claims), &node("a")) {
                Ok(next) => {
                    asked.push(mebibytes(&next)[0].1);
                    claims = next;
                }
                Err(refusal) => break refusal,
            }
        };

        assert_eq!(asked, [28, 56, 100]);
        assert!(matches!(
            refusal.current_context(),
            BackupError::LargerThanStagingArea {
                needed: 101,
                area: 100,
                ..
            }
        ));
    }

    /// A backup whose files never fit one staging area is refused before it waits for any room.
    #[test]
    fn a_backup_larger_than_a_staging_area_is_refused() {
        let refusal = needs(81 * MIB)
            .claims_after(None, &node("a"))
            .err()
            .map(|refusal| format!("{refusal}"));

        assert_eq!(
            refusal.as_deref(),
            Some(
                "the backup needs at least 101 MiB of staging space on node 'b', whose whole \
                 staging area holds 100 MiB"
            )
        );
    }

    /// Small shares received from several nodes share one file with the archive's frame on the
    /// coordinator, so their rounding does not add a block per peer.
    #[test]
    fn received_shares_and_the_frame_share_one_file_on_the_coordinator() {
        let mut files = CountedFiles::default();
        files.own_share(CaptureRoom {
            sections_bytes: 200,
            largest_copy_bytes: None,
            area_bytes: 8 * MIB,
        });
        files.received_share(
            &node("node-2"),
            CaptureRoom {
                sections_bytes: 6 * MIB + 64 * 1024,
                largest_copy_bytes: None,
                area_bytes: 8 * MIB,
            },
        );
        files.received_share(
            &node("node-3"),
            CaptureRoom {
                sections_bytes: 200,
                largest_copy_bytes: None,
                area_bytes: 8 * MIB,
            },
        );
        let claims = files
            .framed(node("node-1"), 4 * 1024, 8 * MIB)
            .claims_after(None, &node("node-1"))
            .assured("the backup fits every 8 MiB staging area");

        assert_eq!(
            mebibytes(&claims),
            [("node-1", 8), ("node-2", 7), ("node-3", 1)]
        );
    }
}
