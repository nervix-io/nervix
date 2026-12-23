//! The guest-state checkpoints of one WASM processor branch, on the node that executes the branch.
//!
//! Layer: data plane.
//! - **Owns.** The committed and published checkpoints of one branch, the revisions they are
//!   stamped with, the typed stages a checkpoint passes through, the boundary each checkpoint has
//!   to reach, the progress of the latest checkpoint, the replication through which each replica
//!   reports its durable progress, and the catalog entry through which the replicas learn of each
//!   checkpoint on this node's stable storage.
//! - **Depends on.** Runtime-state placements, the revision sequence, cluster node names,
//!   checkpoint replication and the branch checkpoint catalog.
//! - **Must not know.** How a checkpoint reaches stable storage or a replica, guest execution, or
//!   which acknowledgements a completed checkpoint releases.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{collections::BTreeSet, num::NonZeroU64};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_branches::{BranchLifetime, StateOpening};
use nervix_checkpoint_replication::CheckpointReplication;
use nervix_interconnect::RuntimeState;
use nervix_models::{
    ClusterNodeName, WasmCheckpointInspection, WasmCheckpointStage, WasmCheckpointState,
    WasmStateGeneration,
};
use nervix_primitives::{
    publication::{ArcSwap, ArcSwapOption},
    sync::StdArc,
};

use super::{
    PersistedRuntimeStateEntry, RuntimeStatePlacement, SharedStateAssignment,
    branch_checkpoint_catalog::{BranchCheckpointCatalog, CatalogRegistration},
    lsm_sequence::LsmSequence,
    wasm_guest_save::{GuestSave, GuestSaveError, OpenedGuestSave},
    wasm_guest_state_reset::OutstandingWasmRequest,
};

/// One branch's guest-state checkpoints.
///
/// A checkpoint is captured, written to this node's stable storage, and confirmed by the replicas
/// its boundary names, in that order and one at a time per branch. Only a checkpoint that reached
/// its boundary becomes the committed checkpoint a new guest instance restores. A checkpoint that
/// fails leaves the committed checkpoint where it was.
#[derive(Debug)]
pub(super) struct ReplicatedWasmProcessorState {
    pub(super) placement: RuntimeStatePlacement,
    pub(super) assignment: SharedStateAssignment,
    /// Whether this branch's request for a new guest-state lifetime still waits to be taken.
    pub(super) guest_reset: OutstandingWasmRequest,
    /// Whether the refusal of this branch's saved state was raised and not answered yet.
    pub(super) recovery: OutstandingWasmRequest,
    /// The last checkpoint that reached its boundary. Replaced as one pointer, so nothing that
    /// reads it waits for the branch task or makes it copy the guest buffer.
    committed: ArcSwap<WasmGuestState>,
    /// The newest checkpoint on this node's stable storage, which is what replicas synchronize. It
    /// runs ahead of the committed checkpoint while a checkpoint waits for its replicas, and stays
    /// ahead when that wait fails.
    published: ArcSwap<WasmGuestState>,
    /// Allocates the revision each capture is stamped with. A revision is never reused, including
    /// the revision of a checkpoint that failed, because a replica or this node's storage may still
    /// hold it.
    current_lsm: LsmSequence,
    /// The latest checkpoint's non-sensitive revision and boundary, published as one read-only
    /// observation. Absence means this lifetime has not captured a checkpoint on this owner.
    latest: ArcSwapOption<ObservedWasmCheckpoint>,
    /// The highest revision each replica reported holding on its stable storage, the offer of the
    /// newest checkpoint to the replicas that lack it, and the wake-up of a checkpoint waiting for
    /// its replicas when one of them reports.
    replication: CheckpointReplication,
    /// The entry of the entity's branch checkpoint catalog that every checkpoint reaching this
    /// node's stable storage is recorded in, absent for a state that only checks a checkpoint.
    catalog: Option<CatalogRegistration>,
}

/// One save of a WASM processor branch's guest state and its revision: the stored record of the
/// bytes the guest returned and the lifetime of the branch that saved them, kept exactly as it is
/// written, replicated and transferred. A branch that has saved nothing holds no record.
#[derive(Debug)]
pub(super) struct WasmGuestState {
    revision: u64,
    stored: Vec<u8>,
}

/// Saved guest state a new guest instance restores, and the revision it was saved at.
pub(super) struct RestorableGuestState<'a> {
    pub(super) revision: u64,
    pub(super) bytes: &'a [u8],
}

/// Where the latest checkpoint of one branch stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WasmCheckpointProgress {
    /// The latest checkpoint reached its boundary, so the committed checkpoint is current.
    Committed,
    /// The guest saved its state, and the state is being written to this node's stable storage.
    Captured,
    /// The state is on this node's stable storage and waits for the replicas its boundary names.
    LocallyDurable,
    /// The latest checkpoint did not reach its boundary, so the previous committed checkpoint
    /// stays current.
    Failed,
}

#[derive(Debug, Clone)]
enum ObservedWasmCheckpoint {
    /// The boundary or guest save failed before a new checkpoint had a revision.
    FailedBeforeCapture,
    Captured {
        revision: NonZeroU64,
        boundary: WasmCheckpointBoundary,
        progress: WasmCheckpointProgress,
    },
}

impl ObservedWasmCheckpoint {
    fn captured(&self) -> Option<(NonZeroU64, &WasmCheckpointBoundary)> {
        match self {
            Self::FailedBeforeCapture => None,
            Self::Captured {
                revision, boundary, ..
            } => Some((*revision, boundary)),
        }
    }
}

/// The boundary a checkpoint has to reach before the success acknowledgements it covers are
/// released.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum WasmCheckpointBoundary {
    /// The schedule assigns the processor no replicas, so this node's stable storage completes the
    /// checkpoint.
    LocalStorage,
    /// The checkpoint also has to be on the stable storage of every one of these replicas.
    Replicas(WasmCheckpointReplicas),
}

/// The replicas one checkpoint waits for. There is always at least one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WasmCheckpointReplicas(BTreeSet<ClusterNodeName>);

/// A checkpoint promised to a number of replicas that the schedule no longer assigns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WasmCheckpointReplicasShrunk {
    pub(super) required: usize,
    pub(super) assigned: usize,
}

impl WasmCheckpointBoundary {
    /// The boundary of a checkpoint taken while the schedule assigns `replicas` to the processor.
    pub(super) fn assigned(replicas: BTreeSet<ClusterNodeName>) -> Self {
        if replicas.is_empty() {
            return Self::LocalStorage;
        }
        Self::Replicas(WasmCheckpointReplicas(replicas))
    }
}

impl WasmCheckpointReplicas {
    pub(super) fn nodes(&self) -> &BTreeSet<ClusterNodeName> {
        &self.0
    }

    /// The replicas this checkpoint waits for once the schedule assigns `assigned`.
    ///
    /// The replicas follow the schedule, so a replaced replica is replaced in the wait as well. The
    /// number of replicas never falls: a checkpoint promised to some number of replicas is refused
    /// rather than completed with fewer.
    pub(super) fn followed(
        self,
        assigned: WasmCheckpointBoundary,
    ) -> Result<Self, WasmCheckpointReplicasShrunk> {
        let assigned = match assigned {
            WasmCheckpointBoundary::LocalStorage => {
                return Err(WasmCheckpointReplicasShrunk {
                    required: self.0.len(),
                    assigned: 0,
                });
            }
            WasmCheckpointBoundary::Replicas(assigned) => assigned,
        };
        if assigned.0.len() < self.0.len() {
            return Err(WasmCheckpointReplicasShrunk {
                required: self.0.len(),
                assigned: assigned.0.len(),
            });
        }
        Ok(assigned)
    }
}

/// Guest state the guest has just saved, stamped with its revision, before any of it is on stable
/// storage.
#[derive(Debug)]
pub(super) struct CapturedWasmCheckpoint {
    saved: StdArc<WasmGuestState>,
    boundary: WasmCheckpointBoundary,
}

/// A captured checkpoint that is on this node's stable storage.
#[derive(Debug)]
pub(super) struct LocallyDurableWasmCheckpoint {
    saved: StdArc<WasmGuestState>,
    boundary: WasmCheckpointBoundary,
}

/// A checkpoint that reached its boundary: on this node's stable storage, and on the stable storage
/// of every replica its boundary names. Committing one is what lets the acknowledgements it covers
/// be released.
#[derive(Debug)]
pub(super) struct CompletedWasmCheckpoint {
    saved: StdArc<WasmGuestState>,
}

impl CapturedWasmCheckpoint {
    pub(super) fn revision(&self) -> u64 {
        self.saved.revision
    }

    /// The saved buffer, shared rather than copied, for the storage job that writes it.
    pub(super) fn saved(&self) -> StdArc<WasmGuestState> {
        self.saved.clone()
    }
}

impl LocallyDurableWasmCheckpoint {
    pub(super) fn revision(&self) -> u64 {
        self.saved.revision
    }

    pub(super) fn boundary(&self) -> &WasmCheckpointBoundary {
        &self.boundary
    }

    /// This checkpoint, once the caller has established that it reached its boundary: on this
    /// node's stable storage when its boundary is local storage, and confirmed by every replica
    /// otherwise.
    pub(super) fn completed(self) -> CompletedWasmCheckpoint {
        CompletedWasmCheckpoint { saved: self.saved }
    }
}

impl<'a> RestorableGuestState<'a> {
    /// The guest state a transferred snapshot carries, whichever lifetime saved it, for a proof
    /// that it restores at all: `None` when the guest had saved nothing.
    pub(super) fn of_snapshot(
        snapshot: &'a PersistedRuntimeStateEntry,
    ) -> error_stack::Result<Option<Self>, GuestSaveError> {
        if snapshot.payload.is_empty() {
            return Ok(None);
        }
        let opened = GuestSave::open(&snapshot.payload)?;
        Ok(Self::opened(snapshot.lsm, opened, StateOpening::Continue))
    }

    /// The guest state of the save `opened` at `revision`, when `opening` continues from it and
    /// the guest saved anything.
    fn opened(revision: u64, opened: OpenedGuestSave<'a>, opening: StateOpening) -> Option<Self> {
        match opening {
            StateOpening::Continue if !opened.guest.is_empty() => Some(Self {
                revision,
                bytes: opened.guest,
            }),
            StateOpening::Continue | StateOpening::Leave | StateOpening::Withdraw => None,
        }
    }
}

impl WasmGuestState {
    /// The save stored at `revision` as `stored`, read back from this node's storage or a
    /// transfer. Stored bytes that are not a save are refused here, so every later read of them
    /// opens.
    pub(super) fn stored_at(
        revision: u64,
        stored: Vec<u8>,
    ) -> error_stack::Result<Self, GuestSaveError> {
        if !stored.is_empty() {
            GuestSave::open(&stored)?;
        }
        Ok(Self { revision, stored })
    }

    pub(super) fn revision(&self) -> u64 {
        self.revision
    }

    /// The save exactly as it is written to storage, replicated and transferred.
    pub(super) fn stored(&self) -> &[u8] {
        &self.stored
    }

    /// The save read in place, or `None` while the branch has saved nothing.
    fn opened(&self) -> Option<OpenedGuestSave<'_>> {
        if self.stored.is_empty() {
            return None;
        }
        Some(GuestSave::open(&self.stored).verified(
            "a guest state opens its save as it is built, and a sealed save always opens",
        ))
    }

    /// The lifetime of the branch that made this save. A branch that has saved nothing names
    /// none.
    pub(super) fn lifetime(&self) -> BranchLifetime {
        match self.opened() {
            Some(opened) => opened.lifetime,
            None => BranchLifetime::new(None),
        }
    }

    /// The state a new guest instance of a branch of `lifetime` restores from, as `opening`
    /// decides for it: `None` while the guest has saved nothing, or when the save is not the
    /// branch's own.
    pub(super) fn restorable(&self, opening: StateOpening) -> Option<RestorableGuestState<'_>> {
        RestorableGuestState::opened(self.revision, self.opened()?, opening)
    }

    /// The guest's saved bytes, whichever lifetime saved them, for a reader that describes the
    /// state rather than restores it into a branch.
    pub(super) fn saved_guest_bytes(&self) -> Option<RestorableGuestState<'_>> {
        RestorableGuestState::opened(self.revision, self.opened()?, StateOpening::Continue)
    }
}

#[cfg(test)]
impl WasmGuestState {
    /// The guest state `guest` saved at `revision` by a branch of `lifetime`, which an owner test
    /// restores without a checkpoint lifecycle around it.
    pub(super) fn saved_at(revision: u64, lifetime: BranchLifetime, guest: Vec<u8>) -> Self {
        Self {
            revision,
            stored: GuestSave::new(lifetime, guest).encode(),
        }
    }
}

impl ReplicatedWasmProcessorState {
    /// The checkpoints of a branch whose committed checkpoint is `initial`: what this node's
    /// storage holds for the branch or an ownership transfer handed over, or nothing for a branch
    /// that has never saved state.
    pub(super) fn new(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
        assignment: SharedStateAssignment,
    ) -> error_stack::Result<Self, GuestSaveError> {
        let committed = match initial {
            Some(initial) => WasmGuestState::stored_at(initial.lsm, initial.payload)?,
            None => WasmGuestState {
                revision: 0,
                stored: Vec::new(),
            },
        };
        let committed = StdArc::new(committed);
        Ok(Self {
            placement,
            assignment,
            current_lsm: LsmSequence::restored(committed.revision),
            published: ArcSwap::from(committed.clone()),
            guest_reset: OutstandingWasmRequest::default(),
            recovery: OutstandingWasmRequest::default(),
            committed: ArcSwap::from(committed),
            latest: ArcSwapOption::empty(),
            replication: CheckpointReplication::new(),
            catalog: None,
        })
    }

    /// These checkpoints as those of a branch this node owns, with every checkpoint that reaches
    /// this node's stable storage recorded in `catalog`, so the entity's replicas learn of it.
    pub(super) fn cataloged(mut self, catalog: &BranchCheckpointCatalog) -> Self {
        let revision = self.published.load().revision;
        self.catalog = Some(catalog.register_in_line(
            self.placement.branch_key.clone(),
            self.placement.state,
            self.placement.checkpoint_lineage.current(),
            revision,
        ));
        self
    }

    /// The lifetime of the branch that made the newest save on this node's stable storage.
    pub(super) fn newest_save_lifetime(&self) -> BranchLifetime {
        self.published.load().lifetime()
    }

    /// The committed checkpoint, which a new guest instance restores from.
    pub(super) fn restore_guest_state(&self) -> StdArc<WasmGuestState> {
        self.committed.load_full()
    }

    /// The guest-state lifetime these checkpoints belong to.
    pub(super) fn generation(&self) -> WasmStateGeneration {
        let named = match self.placement.state {
            RuntimeState::WasmProcessor { generation, .. } => Some(generation),
            _ => None,
        };
        named.assured("a WASM processor's state is only ever placed as WASM processor state")
    }

    /// The revision of the committed checkpoint.
    #[cfg(test)]
    pub(super) fn committed_revision(&self) -> u64 {
        self.committed.load().revision
    }

    /// Where the latest checkpoint of this branch stands.
    #[cfg(test)]
    pub(super) fn progress(&self) -> WasmCheckpointProgress {
        match self.latest.load().as_deref() {
            Some(ObservedWasmCheckpoint::Captured { progress, .. }) => *progress,
            Some(ObservedWasmCheckpoint::FailedBeforeCapture) => WasmCheckpointProgress::Failed,
            None => WasmCheckpointProgress::Committed,
        }
    }

    fn record_progress(&self, progress: WasmCheckpointProgress) {
        let observed = self
            .latest
            .load_full()
            .assured("checkpoint progress changes only after capture published its observation");
        let (revision, boundary) = observed
            .captured()
            .assured("local durability and commit follow a captured checkpoint");
        self.latest
            .store(Some(StdArc::new(ObservedWasmCheckpoint::Captured {
                revision,
                boundary: boundary.clone(),
                progress,
            })));
    }

    /// A read-only observation of the latest checkpoint and its completed predecessor. Replica
    /// reports are read as progress facts; this does not synchronize or advance a checkpoint.
    pub(super) fn inspection(&self) -> WasmCheckpointInspection {
        let committed = self.committed.load_full();
        let committed_revision = NonZeroU64::new(committed.revision);
        let latest = self.latest.load_full();
        let (latest_revision, stage, required_replicas, confirmed_replicas) = match latest
            .as_deref()
        {
            None => (
                committed_revision,
                match committed_revision {
                    Some(_) => WasmCheckpointStage::LocallyDurable,
                    None => WasmCheckpointStage::Empty,
                },
                None,
                None,
            ),
            Some(ObservedWasmCheckpoint::FailedBeforeCapture) => {
                (None, WasmCheckpointStage::Failed, None, None)
            }
            Some(ObservedWasmCheckpoint::Captured {
                revision,
                boundary,
                progress,
            }) => {
                let (required_replicas, confirmed_replicas) = match boundary {
                    WasmCheckpointBoundary::LocalStorage => (Some(0), Some(0)),
                    WasmCheckpointBoundary::Replicas(replicas) => {
                        let required = u32::try_from(replicas.nodes().len())
                            .assured("a cluster cannot contain more than u32::MAX nodes");
                        let awaiting = self.replicas_awaiting(replicas, revision.get());
                        let confirmed = required
                            .checked_sub(u32::try_from(awaiting.len()).assured(
                                "the awaiting set is a subset of the u32-bounded required replicas",
                            ))
                            .assured("the awaiting set cannot exceed the required replicas");
                        (Some(required), Some(confirmed))
                    }
                };
                let stage = match progress {
                    WasmCheckpointProgress::Committed => WasmCheckpointStage::ReplicaConfirmed,
                    WasmCheckpointProgress::Captured => WasmCheckpointStage::Captured,
                    WasmCheckpointProgress::LocallyDurable => WasmCheckpointStage::LocallyDurable,
                    WasmCheckpointProgress::Failed => WasmCheckpointStage::Failed,
                };
                (
                    Some(*revision),
                    stage,
                    required_replicas,
                    confirmed_replicas,
                )
            }
        };
        WasmCheckpointInspection {
            branch: self
                .placement
                .branch_key
                .as_ref()
                .map(|key| key.fingerprint()),
            state: WasmCheckpointState {
                generation: self.generation(),
                committed_revision,
                latest_revision,
                stage,
                required_replicas,
                confirmed_replicas,
            },
        }
    }

    /// Stamp `guest`, what the guest of a branch of `lifetime` returned from a save, with the next
    /// revision. The save is sealed where the guest's bytes lie, in the spare capacity
    /// [`GuestSave::SEAL_CAPACITY`] names, and keeping the capture is one pointer, not a copy of the
    /// guest buffer.
    pub(super) fn capture(
        &self,
        guest: Vec<u8>,
        lifetime: BranchLifetime,
        boundary: WasmCheckpointBoundary,
    ) -> CapturedWasmCheckpoint {
        let stored = GuestSave::seal(guest, lifetime)
            .assured("sealing writes one fixed root into a growable buffer, which cannot fail");
        self.capture_sealed(stored, boundary)
    }

    /// Stamp `stored`, a save [`GuestSave::seal`] sealed on this node, with the next revision.
    pub(super) fn capture_sealed(
        &self,
        stored: Vec<u8>,
        boundary: WasmCheckpointBoundary,
    ) -> CapturedWasmCheckpoint {
        let saved = StdArc::new(WasmGuestState {
            revision: self.current_lsm.advance(),
            stored,
        });
        let revision = NonZeroU64::new(saved.revision)
            .assured("a captured checkpoint advances the revision beyond zero");
        self.latest
            .store(Some(StdArc::new(ObservedWasmCheckpoint::Captured {
                revision,
                boundary: boundary.clone(),
                progress: WasmCheckpointProgress::Captured,
            })));
        CapturedWasmCheckpoint { saved, boundary }
    }

    /// Record that `captured` is on this node's stable storage, which is what lets replicas fetch
    /// it.
    pub(super) fn record_locally_durable(
        &self,
        captured: CapturedWasmCheckpoint,
    ) -> LocallyDurableWasmCheckpoint {
        let CapturedWasmCheckpoint { saved, boundary } = captured;
        let revision = saved.revision;
        self.published.store(saved.clone());
        if let Some(catalog) = &self.catalog {
            catalog.record_in_line(self.placement.checkpoint_lineage.current(), revision);
        }
        self.record_progress(WasmCheckpointProgress::LocallyDurable);
        LocallyDurableWasmCheckpoint { saved, boundary }
    }

    /// Make `completed` the committed checkpoint, which a new guest instance restores from.
    pub(super) fn commit(&self, completed: CompletedWasmCheckpoint) {
        self.committed.store(completed.saved);
        self.record_progress(WasmCheckpointProgress::Committed);
    }

    /// Record that the latest checkpoint did not reach its boundary. The committed checkpoint
    /// stays where it was.
    pub(super) fn record_failed(&self) {
        let latest = self.latest.load_full();
        let failed = match latest.as_deref() {
            Some(ObservedWasmCheckpoint::Captured {
                revision,
                boundary,
                progress: WasmCheckpointProgress::Captured | WasmCheckpointProgress::LocallyDurable,
            }) => ObservedWasmCheckpoint::Captured {
                revision: *revision,
                boundary: boundary.clone(),
                progress: WasmCheckpointProgress::Failed,
            },
            _ => ObservedWasmCheckpoint::FailedBeforeCapture,
        };
        self.latest.store(Some(StdArc::new(failed)));
    }

    /// The committed checkpoint, as an ownership handoff transfers it.
    /// The newest guest save this branch committed, shared rather than copied.
    pub(super) fn latest_save(&self) -> StdArc<WasmGuestState> {
        self.committed.load_full()
    }

    /// The committed guest save when its revision is `lsm`, shared rather than copied.
    pub(super) fn committed_save_at(&self, lsm: u64) -> Option<StdArc<WasmGuestState>> {
        let committed = self.committed.load_full();
        (committed.revision == lsm).then_some(committed)
    }

    /// The newest guest save when its revision is after `after_lsm`, shared rather than copied, as
    /// a replica synchronizes it. It is on this node's stable storage, since a save is published
    /// only once it is written.
    pub(super) fn published_save_after(
        &self,
        after_lsm: Option<u64>,
    ) -> Option<StdArc<WasmGuestState>> {
        let published = self.published.load_full();
        if let Some(after_lsm) = after_lsm
            && published.revision <= after_lsm
        {
            return None;
        }
        Some(published)
    }

    /// This branch's replication: what each replica reported holding, and the offer of its newest
    /// checkpoint to the replicas that lack it.
    pub(super) fn replication(&self) -> &CheckpointReplication {
        &self.replication
    }

    /// The replicas of `replicas` that have not reported holding revision `lsm`.
    pub(super) fn replicas_awaiting(
        &self,
        replicas: &WasmCheckpointReplicas,
        lsm: u64,
    ) -> BTreeSet<ClusterNodeName> {
        self.replication
            .with_progress(|progress| progress.awaiting(replicas.nodes(), lsm))
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{
        DomainName, FieldName, ModelKind, ModelName, SchemaFingerprint, WasmStateGeneration,
    };
    use nervix_primitives::sync::Arc;

    use super::*;
    use crate::{
        runtime::{BranchKey, RuntimeState},
        runtime_schema::RuntimeValue,
    };

    fn placement() -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: DomainName::parse("test").expect("valid domain"),
            state: RuntimeState::WasmProcessor {
                schema: SchemaFingerprint::from_digest([7; 32]),
                generation: WasmStateGeneration::FIRST,
            },
            kind: ModelKind::WasmProcessor,
            identifier: ModelName::parse("filter").expect("valid identifier"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: BranchKey::from_fields([(
                FieldName::parse("tenant").expect("valid identifier"),
                RuntimeValue::String("acme".to_string()),
            )])
            .expect("test branch key must be non-empty")
            .into(),
        }
    }

    fn lifetime() -> BranchLifetime {
        BranchLifetime::new(Some(1))
    }

    fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).expect("valid name")
    }

    fn replicas(names: &[&str]) -> WasmCheckpointBoundary {
        WasmCheckpointBoundary::assigned(names.iter().map(|name| node(name)).collect())
    }

    fn replica_set(names: &[&str]) -> WasmCheckpointReplicas {
        let WasmCheckpointBoundary::Replicas(replicas) = replicas(names) else {
            panic!("a non-empty assignment names replicas");
        };
        replicas
    }

    #[test]
    fn a_checkpoint_waits_for_every_replica_it_names() {
        let state =
            ReplicatedWasmProcessorState::new(placement(), None, Arc::new(ArcSwapOption::empty()))
                .expect("a branch without a save opens");
        let replicas = replica_set(&["node-2", "node-3"]);
        let captured = state.capture(
            vec![1, 2, 3],
            lifetime(),
            WasmCheckpointBoundary::Replicas(replicas.clone()),
        );
        let lsm = captured.revision();

        assert_eq!(
            state.replicas_awaiting(&replicas, lsm),
            BTreeSet::from([node("node-2"), node("node-3")])
        );
        state.replication().record(&node("node-2"), lsm);
        assert_eq!(
            state.replicas_awaiting(&replicas, lsm),
            BTreeSet::from([node("node-3")])
        );
        state.replication().record(&node("node-3"), lsm);
        assert!(state.replicas_awaiting(&replicas, lsm).is_empty());

        let older = lsm
            .checked_sub(1)
            .expect("the first capture is revision one");
        state.replication().record(&node("node-3"), older);
        assert!(
            state.replicas_awaiting(&replicas, lsm).is_empty(),
            "an older report must not lower the progress a replica already reported"
        );
    }

    #[test]
    fn a_checkpoint_restores_the_guest_bytes_its_own_lifetime_saved() {
        let initial = PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 7,
            payload: GuestSave::new(lifetime(), vec![9, 8, 7]).encode(),
        };
        let state = ReplicatedWasmProcessorState::new(
            placement(),
            Some(initial),
            Arc::new(ArcSwapOption::empty()),
        )
        .expect("a stored save opens");

        let saved = state.restore_guest_state();
        assert_eq!(saved.lifetime(), lifetime());
        let restorable = saved
            .restorable(lifetime().opening(saved.lifetime()))
            .expect("a persisted payload must be restorable");
        assert_eq!(restorable.bytes, [9_u8, 8, 7].as_slice());
        assert_eq!(restorable.revision, 7);
    }

    /// A save of an ended lifetime of the key, which a node kept after its branch was removed, or
    /// of a later one, is not restored into a branch of another lifetime.
    #[test]
    fn a_save_of_another_lifetime_is_not_restored() {
        let initial = PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 7,
            payload: GuestSave::new(BranchLifetime::new(Some(2)), vec![9, 8, 7]).encode(),
        };
        let state = ReplicatedWasmProcessorState::new(
            placement(),
            Some(initial),
            Arc::new(ArcSwapOption::empty()),
        )
        .expect("a stored save opens");
        let saved = state.restore_guest_state();
        for branch in [Some(1), Some(3), None] {
            let branch = BranchLifetime::new(branch);
            assert!(
                saved.restorable(branch.opening(saved.lifetime())).is_none(),
                "a branch of {branch:?} restored a save of another lifetime"
            );
        }
    }

    #[test]
    fn stored_bytes_that_are_not_a_save_are_refused_as_the_branch_opens() {
        let initial = PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 7,
            payload: vec![9, 8, 7],
        };
        assert!(
            ReplicatedWasmProcessorState::new(
                placement(),
                Some(initial),
                Arc::new(ArcSwapOption::empty()),
            )
            .is_err()
        );
    }

    /// Guest state is saved after every callback. Keeping it for persistence, replication and the
    /// next guest instance must not copy the whole guest buffer each time.
    #[test]
    fn a_capture_keeps_the_saved_buffer_without_copying_it() {
        let state =
            ReplicatedWasmProcessorState::new(placement(), None, Arc::new(ArcSwapOption::empty()))
                .expect("a branch without a save opens");
        let mut guest_state = Vec::with_capacity(4_096 + GuestSave::SEAL_CAPACITY);
        guest_state.resize(4_096, 7_u8);
        let saved_buffer = guest_state.as_ptr();
        let captured = state.capture(
            guest_state,
            lifetime(),
            WasmCheckpointBoundary::LocalStorage,
        );
        assert_eq!(
            captured.saved().stored().as_ptr(),
            saved_buffer,
            "capturing guest state copied the whole guest buffer"
        );

        let durable = state.record_locally_durable(captured);
        state.commit(durable.completed());
        assert_eq!(
            state.restore_guest_state().stored().as_ptr(),
            saved_buffer,
            "committing guest state copied the whole guest buffer"
        );
    }

    /// Only a checkpoint that reached its boundary is what a new guest instance restores. A capture
    /// on its way, and one that failed, leave the committed checkpoint in place, and a failed
    /// revision is never stamped on a later capture.
    #[test]
    fn only_a_completed_checkpoint_becomes_the_committed_checkpoint() {
        let state =
            ReplicatedWasmProcessorState::new(placement(), None, Arc::new(ArcSwapOption::empty()))
                .expect("a branch without a save opens");
        assert_eq!(state.inspection().state.stage, WasmCheckpointStage::Empty);
        let first = state.capture(vec![1], lifetime(), WasmCheckpointBoundary::LocalStorage);
        assert_eq!(state.progress(), WasmCheckpointProgress::Captured);
        let captured = state.inspection().state;
        assert_eq!(captured.stage, WasmCheckpointStage::Captured);
        assert_eq!(captured.committed_revision, None);
        assert_eq!(captured.required_replicas, Some(0));
        assert_eq!(captured.confirmed_replicas, Some(0));
        let first = state.record_locally_durable(first);
        assert_eq!(state.progress(), WasmCheckpointProgress::LocallyDurable);
        assert_eq!(
            state.inspection().state.stage,
            WasmCheckpointStage::LocallyDurable
        );
        state.commit(first.completed());
        assert_eq!(state.progress(), WasmCheckpointProgress::Committed);
        assert_eq!(
            state.inspection().state.stage,
            WasmCheckpointStage::ReplicaConfirmed
        );
        assert_eq!(state.committed_revision(), 1);

        let failed = state.capture(vec![2], lifetime(), replicas(&["node-2"]));
        let failed = state.record_locally_durable(failed);
        let awaiting = state.inspection().state;
        assert_eq!(awaiting.stage, WasmCheckpointStage::LocallyDurable);
        assert_eq!(awaiting.required_replicas, Some(1));
        assert_eq!(awaiting.confirmed_replicas, Some(0));
        assert_eq!(failed.revision(), 2);
        state.record_failed();
        assert_eq!(state.progress(), WasmCheckpointProgress::Failed);
        let failed_inspection = state.inspection().state;
        assert_eq!(failed_inspection.stage, WasmCheckpointStage::Failed);
        assert_eq!(failed_inspection.committed_revision, NonZeroU64::new(1));
        assert_eq!(state.committed_revision(), 1);
        assert_eq!(
            state
                .restore_guest_state()
                .restorable(StateOpening::Continue)
                .map(|restorable| restorable.bytes),
            Some([1_u8].as_slice())
        );
        assert_eq!(
            state
                .published_save_after(Some(1))
                .map(|save| save.revision()),
            Some(2),
            "a replica keeps being offered the newest checkpoint on this node's storage"
        );
        assert_eq!(state.latest_save().revision(), 1);

        let retried = state.capture(vec![3], lifetime(), WasmCheckpointBoundary::LocalStorage);
        assert_eq!(retried.revision(), 3);
    }

    #[test]
    fn failure_before_capture_keeps_the_committed_revision_without_claiming_a_new_one() {
        let state =
            ReplicatedWasmProcessorState::new(placement(), None, Arc::new(ArcSwapOption::empty()))
                .expect("a branch without a save opens");
        state.record_failed();
        let failed = state.inspection().state;
        assert_eq!(failed.stage, WasmCheckpointStage::Failed);
        assert_eq!(failed.committed_revision, None);
        assert_eq!(failed.latest_revision, None);
        assert_eq!(failed.required_replicas, None);

        let captured = state.capture(vec![1], lifetime(), WasmCheckpointBoundary::LocalStorage);
        let durable = state.record_locally_durable(captured);
        state.commit(durable.completed());
        state.record_failed();
        let failed = state.inspection().state;
        assert_eq!(failed.stage, WasmCheckpointStage::Failed);
        assert_eq!(failed.committed_revision, NonZeroU64::new(1));
        assert_eq!(failed.latest_revision, None);

        state.capture(vec![2], lifetime(), WasmCheckpointBoundary::LocalStorage);
        state.record_failed();
        let failed_capture = state.inspection().state;
        assert_eq!(failed_capture.stage, WasmCheckpointStage::Failed);
        assert_eq!(failed_capture.committed_revision, NonZeroU64::new(1));
        assert_eq!(failed_capture.latest_revision, NonZeroU64::new(2));
    }

    #[test]
    fn inspection_counts_only_replica_reports_for_the_current_revision() {
        let state =
            ReplicatedWasmProcessorState::new(placement(), None, Arc::new(ArcSwapOption::empty()))
                .expect("a branch without a save opens");
        let captured = state.capture(vec![1], lifetime(), replicas(&["node-2", "node-3"]));
        let durable = state.record_locally_durable(captured);
        state.replication().record(&node("node-2"), 1);
        let inspection = state.inspection().state;
        assert_eq!(inspection.required_replicas, Some(2));
        assert_eq!(inspection.confirmed_replicas, Some(1));
        state.replication().record(&node("node-3"), 1);
        assert_eq!(state.inspection().state.confirmed_replicas, Some(2));
        state.commit(durable.completed());
        assert_eq!(
            state.inspection().state.stage,
            WasmCheckpointStage::ReplicaConfirmed
        );

        let next = state.capture(vec![2], lifetime(), replicas(&["node-2", "node-3"]));
        assert_eq!(state.inspection().state.confirmed_replicas, Some(0));
        state.record_locally_durable(next);
        assert_eq!(
            state.inspection().state.committed_revision,
            NonZeroU64::new(1)
        );
    }

    #[test]
    fn a_checkpoint_follows_replaced_replicas_but_never_completes_with_fewer() {
        let promised = replica_set(&["node-2"]);

        let replaced = promised
            .clone()
            .followed(replicas(&["node-3"]))
            .expect("a replaced replica is followed");
        assert_eq!(replaced, replica_set(&["node-3"]));

        assert_eq!(
            promised
                .clone()
                .followed(WasmCheckpointBoundary::LocalStorage),
            Err(WasmCheckpointReplicasShrunk {
                required: 1,
                assigned: 0,
            })
        );
        assert_eq!(
            replica_set(&["node-2", "node-3"]).followed(replicas(&["node-3"])),
            Err(WasmCheckpointReplicasShrunk {
                required: 2,
                assigned: 1,
            })
        );
        assert_eq!(
            promised.followed(replicas(&["node-2", "node-3"])),
            Ok(replica_set(&["node-2", "node-3"]))
        );
    }
}
