//! One inspection's fence against keys moving between units while partition claims are in flight.
//!
//! Layer: control plane.
//! - **Owns.** The stamp of the moves each unit of a moving entity took part in, as a read finds
//!   them before it reads any unit's state, and the check of every page against them.
//! - **Depends on.** Process-targeted owner pages, each reporting its unit's stamp.
//! - **Must not know.** Which keys a unit holds, checkpoint transfer, branch tasks or how a key
//!   moves.
//!
//! Each unit decides on its own which keys it answers for: those it holds and has not released to
//! the unit that claims them, and it refuses a page that may include a key it released until its
//! claimant tells it to forget the key. A read of several units still has to see each moving key
//! in exactly one of them, so it first asks every unit for its stamp, then reads the units' pages.
//! A page loads its unit's stamp before it reads the unit's state and again after, refuses itself
//! when the two differ, and reports the stamp it read under. A holder stamps a release in the same
//! publication that stops it answering for the key, a claimant stamps a key's arrival before the
//! key's state becomes visible to a read, and a holder stamps a key's removal once it forgot the
//! key, which the claimant asks for only after the key is visible there. A key answered by both
//! units therefore means the claimant stamped its arrival after the holder's page and before its
//! own page, and a key answered by neither means the holder stamped its removal after the
//! claimant's page and before its own. Either stamp falls after the read's first stamps, so that
//! page reports a stamp other than its first one, and the read is refused as not ready rather
//! than answering the key twice or not at all.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns inspection copy selection")
)]

use std::collections::BTreeMap;

use nervix_execution::Executor;
use nervix_models::{ClusterNodeIncarnation, ClusterNodeName};

use super::*;

/// The stamp of the moves each unit of a moving entity took part in, as a read found them before
/// it read any unit's state. A unit whose owner runs no moves, as a stopped domain's units do,
/// publishes no holdings and reports no stamp: it takes part in no move, and an owner that starts
/// or ends changes the owner identity or the schedule revision the read is bound to, which refuses
/// the read on its own.
#[derive(Debug, Default)]
pub(in crate::application::observation) struct PartitionMoves {
    stamps: BTreeMap<Unit, Option<u64>>,
}

impl PartitionMoves {
    /// Records the stamp `unit` reported before the read reads any unit's state.
    pub(in crate::application::observation) fn record(&mut self, unit: Unit, stamp: Option<u64>) {
        self.stamps.insert(unit, stamp);
    }

    /// Checks the stamp a page of `unit` reported against the one the read found first: a unit
    /// that took part in a move since, that began or stopped publishing holdings, or whose stamp the
    /// read never found, refuses the read.
    pub(in crate::application::observation) fn validate(
        &self,
        unit: Unit,
        stamp: Option<u64>,
    ) -> Result<(), StateInspectionRejection> {
        match self.stamps.get(&unit) {
            Some(first) if *first == stamp => Ok(()),
            _ => Err(StateInspectionRejection::NotReady),
        }
    }
}

impl SessionServiceImpl {
    /// The stamps of every unit of a processor whose partitions are moving, or nothing when they
    /// are not. The count-only pages this node serves itself take their charges through `pages`.
    pub(super) async fn capture_partition_moves(
        &self,
        pages: &Executor,
        plan: &ProcessorInspectionPlan,
        incarnations: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    ) -> Result<Option<PartitionMoves>, StateInspectionRejection> {
        if plan.layout.moving_partitions.is_none() {
            return Ok(None);
        }
        let mut moves = PartitionMoves::default();
        for unit in plan.layout.scheduled.placement.units.keys() {
            nervix_primitives::task::consume_budget().await;
            let owner = inspection_owner(
                &plan.layout.scheduled,
                *unit,
                self.inner.consensus.local_node_id(),
            )?;
            let incarnation = incarnations
                .get(&owner)
                .copied()
                .ok_or(StateInspectionRejection::OwnerUnavailable)?;
            let page = self
                .processor_unit_page(
                    pages,
                    ReadProcessorStatePage {
                        domain: plan.domain.clone(),
                        processor: plan.processor.clone(),
                        unit: *unit,
                        control_revision: plan.control_revision,
                        schema: plan.layout.scheduled.node.schema_fingerprint,
                        selection: plan.selection,
                        table: None,
                        where_clause: None,
                        after: None,
                        max_rows: 0,
                        max_bytes: 0,
                        preferred_body_bytes: 0,
                        remaining: None,
                        target: ClusterNodeIdentity::new(owner, incarnation),
                    },
                    plan,
                )
                .await?;
            moves.record(*unit, page.descriptor.partition_moves);
        }
        Ok(Some(moves))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_whose_unit_kept_its_stamp_passes_and_one_whose_unit_moved_a_key_refuses() {
        let holder = Unit::partition(1);
        let claimant = Unit::partition(5);
        let stopped = Unit::partition(7);
        let mut moves = PartitionMoves::default();
        moves.record(holder, Some(3));
        moves.record(claimant, Some(0));
        moves.record(stopped, None);
        moves
            .validate(holder, Some(3))
            .assured("a unit that took part in no move since keeps its stamp");
        moves
            .validate(claimant, Some(0))
            .assured("a unit that took part in no move since keeps its stamp");
        moves
            .validate(stopped, None)
            .assured("a unit whose owner runs no moves takes part in none");
        assert_eq!(
            moves.validate(claimant, Some(1)),
            Err(StateInspectionRejection::NotReady),
            "a key the claimant received after its first stamp refuses the read"
        );
        assert_eq!(
            moves.validate(holder, Some(4)),
            Err(StateInspectionRejection::NotReady),
            "a key the holder released after its first stamp refuses the read"
        );
        assert_eq!(
            moves.validate(holder, None),
            Err(StateInspectionRejection::NotReady),
            "a page whose unit no longer publishes holdings refuses the read"
        );
        assert_eq!(
            moves.validate(stopped, Some(0)),
            Err(StateInspectionRejection::NotReady),
            "a unit that began publishing holdings since refuses the read"
        );
        assert_eq!(
            moves.validate(Unit::partition(9), None),
            Err(StateInspectionRejection::NotReady),
            "a unit the read found no stamp of refuses the read"
        );
    }
}
