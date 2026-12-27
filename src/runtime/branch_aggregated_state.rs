//! Layer: data plane.
//! Owns: one metric placement's dirty revision, exact checkpoint bytes and replication progress.
//! May depend on: metric snapshots, checkpoint replication and typed runtime state placements.
//! Must not know: transport, graph scheduling or control-plane orchestration.

use error_stack::ResultExt as _;
use nervix_checkpoint_replication::CheckpointReplication;
use nervix_models::{ClusterNodeName, Unit};
use nervix_primitives::{
    publication::ArcSwapOption,
    sync::{
        Notify, StdArc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use super::{
    PersistedRuntimeStateEntry, RuntimePersistenceError, RuntimeStatePlacement,
    StateReplicationRoles, lsm_sequence::LsmSequence,
};
use crate::metrics::{RuntimeMetrics, RuntimeMetricsSnapshot};

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
pub(super) struct BranchAggregatedRuntimeStateSnapshot {
    pub(super) metrics: RuntimeMetricsSnapshot,
}

#[derive(Debug)]
struct BranchAggregatedCheckpoint {
    captured: Option<PersistedRuntimeStateEntry>,
    units: std::collections::BTreeSet<Unit>,
}

#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one branch state placement",
        bound = "one installed role set, one encoded metric checkpoint and synchronous replacement",
        reason = "assignment roles and one exact metric checkpoint belong to the retained state"
    )
)]
pub(super) struct ReplicatedBranchAggregatedState {
    pub(super) placement: RuntimeStatePlacement,
    roles: nervix_primitives::sync::blocking::RwLock<StateReplicationRoles>,
    pub(super) current_lsm: LsmSequence,
    current_lineage: AtomicU64,
    pub(super) last_persisted_lsm: AtomicU64,
    last_persisted_lineage: AtomicU64,
    /// A revision selects its bytes once. Elapsed metric fields cannot change its descriptor,
    /// stream or persisted payload when another request captures that same revision.
    snapshot: nervix_primitives::sync::blocking::Mutex<BranchAggregatedCheckpoint>,
    /// What each replica reported holding and the offer of the newest snapshot to them while this
    /// node aggregates the metrics, and the owner's announcements while it replicates them.
    replication: CheckpointReplication,
    /// Whether the totals changed since the owner last offered them to its replicas. Every task
    /// recording metrics may set it; the checkpoint writer clears it as it offers.
    changed_since_offer: AtomicBool,
    /// Wakes the checkpoint writer when the totals change after it offered them. One that arrives
    /// while the writer is busy is kept as its permit.
    changed: Notify,
    /// The newest checkpoint the owner offered described whole, kept for the replica task until
    /// it takes it. Replaced whole, so an offer and the task's take never wait for each other.
    offered: ArcSwapOption<nervix_interconnect::StateSnapshotEnvelope>,
}

impl ReplicatedBranchAggregatedState {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "branch aggregate snapshot work executes outside per-record metric \
                      accumulation"
        )
    )]
    pub(super) fn new(
        placement: RuntimeStatePlacement,
        primary_node: Option<ClusterNodeName>,
        metrics: &RuntimeMetrics,
        initial: Option<PersistedRuntimeStateEntry>,
    ) -> error_stack::Result<Self, RuntimePersistenceError> {
        let mut current_lsm = 0;
        let mut current_lineage = nervix_models::CheckpointLineage::new(0);
        let mut last_persisted_lsm = 0;
        let mut units = std::collections::BTreeSet::from([placement.unit]);
        if let Some(initial) = initial.as_ref() {
            current_lsm = initial.lsm;
            current_lineage = initial.lineage;
            last_persisted_lsm = initial.lsm;
            let snapshot = decode_branch_aggregated_snapshot(&initial.payload)?;
            units.extend(snapshot.metrics.units());
            metrics.apply_global_unit_snapshot(
                &placement.domain,
                placement.kind,
                &placement.identifier,
                placement.unit,
                snapshot.metrics,
            );
        }
        Ok(Self {
            placement,
            roles: nervix_primitives::sync::blocking::RwLock::new(StateReplicationRoles::owned_by(
                primary_node,
            )),
            current_lsm: LsmSequence::restored(current_lsm),
            current_lineage: AtomicU64::new(current_lineage.raft_index()),
            last_persisted_lsm: AtomicU64::new(last_persisted_lsm),
            last_persisted_lineage: AtomicU64::new(current_lineage.raft_index()),
            snapshot: nervix_primitives::sync::blocking::Mutex::new(BranchAggregatedCheckpoint {
                captured: initial,
                units,
            }),
            replication: CheckpointReplication::new(),
            changed_since_offer: AtomicBool::new(false),
            changed: Notify::new(),
            offered: ArcSwapOption::empty(),
        })
    }

    pub(super) fn primary_node(&self) -> Option<ClusterNodeName> {
        self.roles.read().primary_node.clone()
    }

    pub(super) fn metric_units(&self) -> std::collections::BTreeSet<Unit> {
        self.snapshot.lock().units.clone()
    }

    pub(super) fn rebind_roles(&self, roles: StateReplicationRoles) {
        *self.roles.write() = roles;
    }

    pub(super) fn replication(&self) -> &CheckpointReplication {
        &self.replication
    }

    /// The snapshot a flush persists now, or `None` when its revision is no newer than the last one
    /// persisted.
    ///
    /// The decision compares revisions, and a snapshot reads its revision before the metrics, so
    /// an update a flush's snapshot missed has a newer revision than the one it persisted and the
    /// next flush persists it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "branch aggregate snapshot work executes outside per-record metric \
                      accumulation"
        )
    )]
    pub(super) fn snapshot_to_persist(
        &self,
        metrics: &RuntimeMetrics,
    ) -> error_stack::Result<Option<PersistedRuntimeStateEntry>, RuntimePersistenceError> {
        let persisted = nervix_models::CheckpointRevision::new(
            nervix_models::CheckpointLineage::new(
                self.last_persisted_lineage.load(Ordering::SeqCst),
            ),
            self.last_persisted_lsm.load(Ordering::SeqCst),
        );
        if nervix_models::CheckpointRevision::new(
            self.placement.checkpoint_lineage.current(),
            self.current_lsm.current(),
        ) <= persisted
        {
            return Ok(None);
        }
        let snapshot = self.latest_snapshot(metrics)?;
        if snapshot.revision() <= persisted {
            return Ok(None);
        }
        Ok(Some(snapshot))
    }

    /// Records that the snapshot at revision `lsm` is persisted.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "branch aggregate snapshot work executes outside per-record metric \
                      accumulation"
        )
    )]
    pub(super) fn persisted(&self, revision: nervix_models::CheckpointRevision) {
        self.last_persisted_lineage
            .store(revision.lineage.raft_index(), Ordering::SeqCst);
        self.last_persisted_lsm
            .store(revision.lsm, Ordering::SeqCst);
    }

    pub(super) fn current_revision(&self) -> nervix_models::CheckpointRevision {
        nervix_models::CheckpointRevision::new(
            nervix_models::CheckpointLineage::new(self.current_lineage.load(Ordering::SeqCst)),
            self.current_lsm.current(),
        )
    }

    /// The installed local owner keeps recording under this committed owner run, even before
    /// its first measurement. Inspection must not replace a bound recorder with a stored
    /// checkpoint that belongs to an earlier run.
    pub(super) fn begin_owner_run(&self) {
        self.current_lineage.fetch_max(
            self.placement.checkpoint_lineage.current().raft_index(),
            Ordering::SeqCst,
        );
    }

    pub(super) fn mark_metrics_updated(&self) -> u64 {
        // A live owner's recorder belongs to the committed owner run, even when the placement
        // was restored from an earlier run. Inspection compares the stored checkpoint against
        // this revision; leaving the old lineage here would make it replace the live recorders
        // after every flush, so later measurements would disappear from DESCRIBE.
        self.begin_owner_run();
        let lsm = self.current_lsm.advance();
        // A change while the totals are marked changed already costs one load. Of the tasks that
        // find them unmarked, the one whose swap marks them wakes the writer.
        if !self.changed_since_offer.load(Ordering::Relaxed)
            && !self.changed_since_offer.swap(true, Ordering::AcqRel)
        {
            self.changed.notify_one();
        }
        lsm
    }

    /// Wakes the checkpoint writer when the totals change after it offered them. A waiter
    /// registers for the next signal before it reads the mark, so a change in between is not
    /// missed.
    pub(super) fn changed(&self) -> &Notify {
        &self.changed
    }

    /// Whether the totals changed since the owner last offered them.
    pub(super) fn changed_since_offer(&self) -> bool {
        self.changed_since_offer.load(Ordering::Acquire)
    }

    /// Record that the owner offers the totals as they stand now: a change after this marks them
    /// changed again.
    pub(super) fn offering(&self) {
        self.changed_since_offer.store(false, Ordering::Release);
    }

    /// Keep `offered`, the newest checkpoint the owner described whole, for the replica task.
    pub(super) fn hold_offered_checkpoint(
        &self,
        offered: nervix_interconnect::StateSnapshotEnvelope,
    ) {
        let offered = StdArc::new(offered);
        self.offered.rcu(|held| match held {
            Some(earlier)
                if nervix_models::CheckpointRevision::new(earlier.lineage, earlier.lsm)
                    >= nervix_models::CheckpointRevision::new(offered.lineage, offered.lsm) =>
            {
                Some(StdArc::clone(earlier))
            }
            Some(_) | None => Some(StdArc::clone(&offered)),
        });
    }

    /// Discard a described checkpoint from an earlier revision when a revision-only offer of a
    /// newer revision arrives, so the replica task asks the owner for the newer revision instead
    /// of fetching the superseded copy.
    pub(super) fn discard_older_offered_checkpoint(
        &self,
        revision: nervix_models::CheckpointRevision,
    ) {
        self.offered.rcu(|held| match held {
            Some(earlier)
                if nervix_models::CheckpointRevision::new(earlier.lineage, earlier.lsm)
                    < revision =>
            {
                None
            }
            Some(current) => Some(StdArc::clone(current)),
            None => None,
        });
    }

    /// Take the checkpoint the owner described whole that the replica task has not taken yet.
    pub(super) fn take_offered_checkpoint(
        &self,
    ) -> Option<nervix_interconnect::StateSnapshotEnvelope> {
        let taken = self
            .offered
            .rcu(|_| Option::<StdArc<nervix_interconnect::StateSnapshotEnvelope>>::None)?;
        Some(StdArc::unwrap_or_clone(taken))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "branch aggregate snapshot work executes outside per-record metric \
                      accumulation"
        )
    )]
    pub(super) fn latest_snapshot(
        &self,
        metrics: &RuntimeMetrics,
    ) -> error_stack::Result<PersistedRuntimeStateEntry, RuntimePersistenceError> {
        // Capture and installation serialize at this placement's cold snapshot boundary. No
        // metric recording takes this guard, and it never crosses an await.
        let mut captured = self.snapshot.lock();
        // The revision is read first, so an update whose metrics this snapshot misses has a newer
        // revision than the one the snapshot is stamped with.
        let lsm = self.current_lsm.current();
        if let Some(snapshot) = captured.captured.as_ref()
            && snapshot.revision()
                == nervix_models::CheckpointRevision::new(
                    self.placement.checkpoint_lineage.current(),
                    lsm,
                )
        {
            return Ok(snapshot.clone());
        }
        let snapshot = BranchAggregatedRuntimeStateSnapshot {
            metrics: metrics.snapshot_global_units(
                &self.placement.domain,
                self.placement.kind,
                &self.placement.identifier,
                &captured.units,
            ),
        };
        let snapshot = PersistedRuntimeStateEntry {
            lineage: self.placement.checkpoint_lineage.current(),
            lsm,
            payload: encode_branch_aggregated_snapshot(&snapshot)?,
        };
        captured.captured = Some(snapshot.clone());
        Ok(snapshot)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "branch aggregate snapshot work executes outside per-record metric \
                      accumulation"
        )
    )]
    pub(super) fn apply_snapshot(
        &self,
        metrics: &RuntimeMetrics,
        revision: nervix_models::CheckpointRevision,
        payload: &[u8],
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let mut captured = self.snapshot.lock();
        if revision < self.current_revision() {
            return Ok(());
        }
        let snapshot = decode_branch_aggregated_snapshot(payload)?;
        captured.units = snapshot.metrics.units();
        captured.units.insert(self.placement.unit);
        metrics.apply_global_unit_snapshot(
            &self.placement.domain,
            self.placement.kind,
            &self.placement.identifier,
            self.placement.unit,
            snapshot.metrics,
        );
        self.current_lineage
            .store(revision.lineage.raft_index(), Ordering::SeqCst);
        self.current_lsm.adopt(revision.lsm);
        captured.captured = Some(PersistedRuntimeStateEntry {
            lineage: revision.lineage,
            lsm: revision.lsm,
            payload: payload.to_vec(),
        });
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "branch aggregate snapshot work executes outside per-record metric \
                      accumulation"
        )
    )]
    pub(super) fn restore_persisted_snapshot(
        &self,
        metrics: &RuntimeMetrics,
        snapshot: PersistedRuntimeStateEntry,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let mut captured = self.snapshot.lock();
        let supersedes_current = snapshot.revision() > self.current_revision();
        if !supersedes_current
            && metrics.has_global_unit_measurements(
                &self.placement.domain,
                self.placement.kind,
                &self.placement.identifier,
                self.placement.unit,
            )
        {
            return Ok(());
        }
        let decoded = decode_branch_aggregated_snapshot(&snapshot.payload)?;
        let units = decoded.metrics.units();
        if !supersedes_current {
            // An inspection may run between binding a recorder and its first measurement.
            // Recover missing series without replacing recorders in the current lifetime.
            captured.units.extend(units);
            metrics.restore_missing_global_series(decoded.metrics);
            return Ok(());
        }
        captured.units = units;
        captured.units.insert(self.placement.unit);
        metrics.apply_global_unit_snapshot(
            &self.placement.domain,
            self.placement.kind,
            &self.placement.identifier,
            self.placement.unit,
            decoded.metrics,
        );
        self.current_lsm.adopt(snapshot.lsm);
        self.current_lineage
            .store(snapshot.lineage.raft_index(), Ordering::SeqCst);
        self.last_persisted_lsm
            .store(snapshot.lsm, Ordering::SeqCst);
        self.last_persisted_lineage
            .store(snapshot.lineage.raft_index(), Ordering::SeqCst);
        captured.captured = Some(snapshot);
        Ok(())
    }
}

pub(super) fn encode_branch_aggregated_snapshot(
    snapshot: &BranchAggregatedRuntimeStateSnapshot,
) -> error_stack::Result<Vec<u8>, RuntimePersistenceError> {
    rkyv::to_bytes::<rkyv::rancor::Error>(snapshot)
        .map(|bytes| bytes.to_vec())
        .change_context(RuntimePersistenceError::EncodeState)
}

pub(super) fn decode_branch_aggregated_snapshot(
    payload: &[u8],
) -> error_stack::Result<BranchAggregatedRuntimeStateSnapshot, RuntimePersistenceError> {
    rkyv::from_bytes::<BranchAggregatedRuntimeStateSnapshot, rkyv::rancor::Error>(payload)
        .change_context(RuntimePersistenceError::DecodeState)
}

/// A generated metrics snapshot stores through `stored`, the checkpoint envelope a node keeps it
/// in, and restores a snapshot that encodes to exactly the stored bytes. The snapshot holds plain
/// numbers, text and lists, so equal encodings are equal values, floats compared by their bits.
#[cfg(test)]
pub(in crate::runtime) fn assert_generated_metrics_survive(
    arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
    stored: impl FnOnce(Vec<u8>) -> Vec<u8>,
) {
    use meticulous::ResultExt as _;

    let snapshot = BranchAggregatedRuntimeStateSnapshot {
        metrics: RuntimeMetricsSnapshot::generated(arbitrary),
    };
    let payload = encode_branch_aggregated_snapshot(&snapshot)
        .assured("a bounded generated metrics snapshot encodes");
    let restored = decode_branch_aggregated_snapshot(&stored(payload.clone()))
        .assured("a stored metrics snapshot decodes from its own encoding");
    let restored =
        encode_branch_aggregated_snapshot(&restored).assured("a decoded metrics snapshot encodes");
    assert_eq!(restored, payload);
}

/// Arbitrary bytes read as a stored metrics snapshot either fail with the typed decode failure or
/// restore a snapshot that stores back unchanged.
#[cfg(test)]
pub(in crate::runtime) fn assert_metrics_payload_decodes_typed(payload: &[u8]) {
    use meticulous::ResultExt as _;

    match decode_branch_aggregated_snapshot(payload) {
        Ok(snapshot) => {
            let encoded = encode_branch_aggregated_snapshot(&snapshot)
                .assured("a decoded metrics snapshot encodes");
            let again = decode_branch_aggregated_snapshot(&encoded)
                .assured("a re-encoded metrics snapshot decodes");
            let again = encode_branch_aggregated_snapshot(&again)
                .assured("a decoded metrics snapshot encodes");
            assert_eq!(again, encoded);
        }
        Err(error) => assert!(
            matches!(
                error.current_context(),
                RuntimePersistenceError::DecodeState
            ),
            "{error:?}"
        ),
    }
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::{ModelKind, ModelName, Unit};

    use super::*;
    use crate::{
        metrics::NodeBatchMetricsSpec,
        runtime::{
            RuntimeState,
            test_fixtures::{domain, named},
        },
    };

    #[test]
    fn a_handed_off_instance_recovers_its_totals_and_keeps_a_local_sibling() {
        let domain = domain("instances");
        let source: ModelName = named("source");
        let relay = named("events");
        let first_node = ClusterNodeName::parse("node-1").expect("valid node");
        let next_node = ClusterNodeName::parse("node-2").expect("valid node");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::BranchAggregated,
            kind: ModelKind::Ingestor,
            identifier: source.clone(),
            unit: Unit::try_instance(1).assured("the fixture index fits the execution-unit range"),
            branch_key: None,
        };
        let record = |metrics: &RuntimeMetrics, unit, node: &ClusterNodeName, count| {
            metrics
                .resolve_node_batch_metrics(NodeBatchMetricsSpec {
                    unit,
                    domain: &domain,
                    kind: ModelKind::Ingestor,
                    node: &source,
                    relay: &relay,
                    physical_node_id: Some(node),
                    direction: "sent",
                    branch: None,
                })
                .observe(count, 64, None);
        };
        let previous_metrics = RuntimeMetrics::default();
        let previous = ReplicatedBranchAggregatedState::new(
            placement.clone(),
            Some(first_node.clone()),
            &previous_metrics,
            None,
        )
        .expect("the first owner installs its instance state");
        record(
            &previous_metrics,
            Unit::try_instance(1).assured("the fixture index fits the execution-unit range"),
            &first_node,
            2,
        );
        previous.mark_metrics_updated();
        let checkpoint = previous
            .latest_snapshot(&previous_metrics)
            .expect("the ending owner captures its final totals");

        let metrics = RuntimeMetrics::default();
        record(&metrics, Unit::FIRST_INSTANCE, &next_node, 7);
        record(
            &metrics,
            Unit::try_instance(1).assured("the fixture index fits the execution-unit range"),
            &next_node,
            100,
        );
        let successor = ReplicatedBranchAggregatedState::new(
            placement.clone(),
            Some(next_node.clone()),
            &metrics,
            Some(checkpoint),
        )
        .expect("the successor installs exactly the transferred instance");
        let total = |metrics: &RuntimeMetrics, unit: Unit| {
            let nervix_models::UnitKind::Instance(index) = unit.kind() else {
                unreachable!("the test names only instance units")
            };
            metrics
                .describe_global_target(&domain, "INGESTOR", &source)
                .iter()
                .map(|line| line.trim_start())
                .filter(|line| {
                    line.starts_with("messages_total sent ")
                        && line.contains(&format!(" instance={index} "))
                })
                .map(|line| {
                    line.split("total=")
                        .nth(1)
                        .expect("a counter renders its total")
                        .split_whitespace()
                        .next()
                        .expect("a total has a value")
                        .parse::<u64>()
                        .expect("the total is an integer")
                })
                .sum::<u64>()
        };
        assert_eq!(total(&metrics, Unit::FIRST_INSTANCE), 7);
        assert_eq!(
            total(
                &metrics,
                Unit::try_instance(1).assured("the fixture index fits the execution-unit range")
            ),
            2
        );
        record(
            &metrics,
            Unit::try_instance(1).assured("the fixture index fits the execution-unit range"),
            &next_node,
            3,
        );
        successor.mark_metrics_updated();
        let checkpoint = successor
            .latest_snapshot(&metrics)
            .expect("the new revision includes both physical contributions");
        let lines = metrics.describe_global_target(&domain, "INGESTOR", &source);
        for (node, value) in [("node-1", 2), ("node-2", 3)] {
            assert!(lines.iter().map(|line| line.trim_start()).any(|line| {
                line.starts_with("messages_total sent ")
                    && line.contains(" instance=1 ")
                    && line.contains(&format!("physical_node={node} total={value} "))
            }));
        }
        let restored_metrics = RuntimeMetrics::default();
        record(&restored_metrics, Unit::FIRST_INSTANCE, &next_node, 9);
        ReplicatedBranchAggregatedState::new(
            placement,
            Some(next_node),
            &restored_metrics,
            Some(checkpoint),
        )
        .expect("a restart restores the unit-qualified checkpoint");
        assert_eq!(total(&restored_metrics, Unit::FIRST_INSTANCE), 9);
        assert_eq!(
            total(
                &restored_metrics,
                Unit::try_instance(1).assured("the fixture index fits the execution-unit range")
            ),
            5
        );
    }

    #[test]
    fn a_metrics_revision_keeps_its_exact_bytes_until_the_next_dirty_mark() {
        let metrics = RuntimeMetrics::default();
        let node = ClusterNodeName::parse("node-1").expect("valid node");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain("default"),
            state: RuntimeState::BranchAggregated,
            kind: ModelKind::Ingestor,
            identifier: named("source"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        let state = ReplicatedBranchAggregatedState::new(
            placement.clone(),
            Some(node.clone()),
            &metrics,
            None,
        )
        .expect("the metric placement initializes");
        let relay = named("events");
        let batch = metrics.resolve_node_batch_metrics(NodeBatchMetricsSpec {
            unit: Unit::SINGLE,
            domain: &placement.domain,
            kind: placement.kind,
            node: &placement.identifier,
            relay: &relay,
            physical_node_id: Some(&node),
            direction: "sent",
            branch: None,
        });
        batch.observe(2, 64, None);
        state.mark_metrics_updated();
        let described = state
            .latest_snapshot(&metrics)
            .expect("capture the descriptor bytes");
        // A batch records its metrics before publishing the dirty mark. A request reaching
        // that interval must still stream the bytes already chosen for the current revision.
        batch.observe(3, 96, None);
        let streamed = state
            .latest_snapshot(&metrics)
            .expect("capture the stream bytes");
        assert_eq!(streamed.lsm, described.lsm);
        assert_eq!(streamed.payload, described.payload);
        state.mark_metrics_updated();
        let next = state
            .latest_snapshot(&metrics)
            .expect("capture the next metric revision");
        assert!(next.lsm > described.lsm);
        assert_ne!(next.payload, described.payload);
        let restored_metrics = RuntimeMetrics::default();
        let restored = ReplicatedBranchAggregatedState::new(
            placement,
            Some(node.clone()),
            &restored_metrics,
            Some(next.clone()),
        )
        .expect("restore the chosen checkpoint");
        let captured = restored
            .latest_snapshot(&restored_metrics)
            .expect("capture restored bytes");
        assert_eq!(captured.lsm, next.lsm);
        assert_eq!(captured.payload, next.payload);
        assert!(
            restored_metrics
                .describe_global_target(
                    &restored.placement.domain,
                    "INGESTOR",
                    &restored.placement.identifier,
                )
                .iter()
                .any(|line| line.contains("messages_total sent relay=events")
                    && line.contains("total=5"))
        );
        let applied_lsm = next.lsm + 1;
        restored
            .apply_snapshot(
                &restored_metrics,
                nervix_models::CheckpointRevision::new(
                    restored.placement.checkpoint_lineage.current(),
                    applied_lsm,
                ),
                &described.payload,
            )
            .expect("a replica installs the selected bytes");
        let applied = restored
            .latest_snapshot(&restored_metrics)
            .expect("capture replica bytes");
        assert_eq!(applied.lsm, applied_lsm);
        assert_eq!(applied.payload, described.payload);
        let persisted = PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: applied_lsm + 1,
            payload: next.payload,
        };
        restored
            .restore_persisted_snapshot(&restored_metrics, persisted.clone())
            .expect("recovery installs the selected persisted bytes");
        let recovered = restored
            .latest_snapshot(&restored_metrics)
            .expect("capture recovered bytes");
        assert_eq!(recovered.lsm, persisted.lsm);
        assert_eq!(recovered.payload, persisted.payload);
    }

    #[test]
    fn inspecting_a_current_owner_checkpoint_keeps_its_live_metric_recorder() {
        let metrics = RuntimeMetrics::default();
        let owner = ClusterNodeName::parse("node-1").expect("valid node");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(42).into(),
            domain: domain("default"),
            state: RuntimeState::BranchAggregated,
            kind: ModelKind::Emitter,
            identifier: named("assembled"),
            unit: Unit::SINGLE,
            branch_key: None,
        };
        let state = ReplicatedBranchAggregatedState::new(
            placement.clone(),
            Some(owner.clone()),
            &metrics,
            None,
        )
        .expect("the current owner starts its metric checkpoint");
        let input = metrics.resolve_node_input_metrics(
            &placement.domain,
            placement.kind,
            &placement.identifier,
            &named("source_a_events"),
            Some(&owner),
            None,
        );
        input.observe_delivery(&crate::metrics::DeliveryObservation {
            messages: 1,
            bytes: 20,
            delivered_at: nervix_connector::physical_time::actual_utc_now(),
            ingested_at: &[],
        });
        state.mark_metrics_updated();
        let saved = state
            .latest_snapshot(&metrics)
            .expect("the owner can capture its current checkpoint");
        assert_eq!(saved.lineage, placement.checkpoint_lineage.current());

        // DESCRIBE reads the saved checkpoint after the first input while the same emitter
        // keeps its metric handle for later inputs.
        state
            .restore_persisted_snapshot(&metrics, saved)
            .expect("inspection accepts the current checkpoint");
        input.observe_delivery(&crate::metrics::DeliveryObservation {
            messages: 1,
            bytes: 20,
            delivered_at: nervix_connector::physical_time::actual_utc_now(),
            ingested_at: &[],
        });
        state.mark_metrics_updated();
        let described = metrics.describe_global_units(
            &placement.domain,
            "EMITTER",
            &placement.identifier,
            &std::collections::BTreeSet::from([Unit::SINGLE]),
        );
        assert!(
            described.iter().any(|line| {
                line.contains("messages_total received relay=source_a_events")
                    && line.contains("total=2")
            }),
            "the live input recorder must remain visible after inspection: {described:?}"
        );
    }

    #[test]
    fn inspection_before_the_first_measurement_keeps_the_owner_recorder() {
        let metrics = RuntimeMetrics::default();
        let owner = ClusterNodeName::parse("node-1").expect("valid node");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(42).into(),
            domain: domain("default"),
            state: RuntimeState::BranchAggregated,
            kind: ModelKind::Emitter,
            identifier: named("assembled"),
            unit: Unit::SINGLE,
            branch_key: None,
        };
        let state = ReplicatedBranchAggregatedState::new(
            placement.clone(),
            Some(owner.clone()),
            &metrics,
            None,
        )
        .expect("the owner starts its metric checkpoint");
        let input = metrics.resolve_node_input_metrics(
            &placement.domain,
            placement.kind,
            &placement.identifier,
            &named("source_a_events"),
            Some(&owner),
            None,
        );
        let saved = state
            .latest_snapshot(&metrics)
            .expect("inspection can capture the empty current checkpoint");
        state.begin_owner_run();
        state
            .restore_persisted_snapshot(&metrics, saved)
            .expect("inspection reads the current checkpoint");
        input.observe_delivery(&crate::metrics::DeliveryObservation {
            messages: 1,
            bytes: 20,
            delivered_at: nervix_connector::physical_time::actual_utc_now(),
            ingested_at: &[],
        });
        state.mark_metrics_updated();
        let described = metrics.describe_global_units(
            &placement.domain,
            "EMITTER",
            &placement.identifier,
            &std::collections::BTreeSet::from([Unit::SINGLE]),
        );
        assert!(
            described.iter().any(|line| {
                line.contains("messages_total received relay=source_a_events")
                    && line.contains("total=1")
            }),
            "inspection must keep the bound recorder for the first measurement: {described:?}"
        );
    }
}
