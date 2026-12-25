//! Saving the rows of a materialized relay, and offering the saved generation to other nodes.
//!
//! Layer: data plane.
//!
//! - **Owns.** The one generation of a relay that this node saved or described last, where its bytes
//!   are, and that neither a save nor a description waits for staging room.
//! - **Depends on.** Captured generations and their layout, the assignment they were captured
//!   under, the node's staging area, and the state store that keeps a save.
//! - **Must not know.** When a relay is saved, which node asks for its rows, or how their bytes
//!   reach it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a checkpoint writer, a planned move or another node's request builds one \
                  generation of a relay at a time, and no record waits for it"
    )
)]

use error_stack::{Report, ResultExt as _};
use nervix_execution::Executor;
use nervix_models::{CheckpointLineage, CheckpointRevision};
use nervix_primitives::sync::Arc;
use nervix_staging_room::KeptRoom;

use super::MaterializedRelayStateRead;
use crate::runtime::{
    CopySelection, RuntimePersistenceError, RuntimeStateStore,
    materialized_snapshot::{
        ContainerParts, LaidOutGeneration, MaterializedGeneration, MaterializedSnapshotError,
        SealedMaterializedSnapshot, SealedSnapshotDescriptor,
    },
    snapshot_staging::{
        LaidOutCheckpoint, SnapshotStaging, StagedArtifact, StagedDestination,
        StagedSnapshotWriter, StagingReservation,
    },
};

/// The generation of one unit that was saved or described last, for the next node that needs it.
#[derive(Debug)]
pub(super) struct OfferedGeneration {
    descriptor: SealedSnapshotDescriptor,
    contents: OfferedContents,
}

/// Where the bytes of an offered generation are.
#[derive(Debug)]
enum OfferedContents {
    /// In their file, which the staging area takes back as soon as someone needs its room.
    File(KeptRoom<Arc<StagedArtifact>>),
    /// Still in the captured rows, which encode to the same bytes every time. The staging area had
    /// no room for a file when another node asked for them.
    Rows(LaidOutGeneration),
}

impl OfferedGeneration {
    fn revision(&self) -> CheckpointRevision {
        CheckpointRevision::new(self.descriptor.lineage, self.descriptor.revision)
    }
}

/// What the offered generation answers without another build, while it is the current one.
enum OfferAnswer {
    /// The requester already holds this revision.
    Current,
    /// The requester needs this generation.
    Newer {
        descriptor: SealedSnapshotDescriptor,
        /// Its file, where it has one.
        file: Option<Arc<StagedArtifact>>,
    },
}

/// What a save of a relay's rows is written from.
enum PreparedSave {
    /// The store already holds this revision.
    Current,
    /// The file the generation was sealed into.
    File(SealedMaterializedSnapshot),
    /// The captured rows. The staging area had no room for a file.
    Rows(LaidOutGeneration),
}

/// Captured rows as one save of them is written, for as long as the assignment they were captured
/// under holds.
pub(super) struct OwnedRows<'s> {
    pub(super) relay: &'s MaterializedRelayStateRead,
    pub(super) rows: &'s LaidOutGeneration,
}

/// The bytes of one described generation, for the node that takes them.
#[derive(Debug)]
pub(in crate::runtime) struct OfferedBytes {
    pub(in crate::runtime) length: u64,
    pub(in crate::runtime) source: OfferedSource,
}

/// Where a node that takes an offered generation is given its bytes from.
#[derive(Debug)]
pub(in crate::runtime) enum OfferedSource {
    /// Their file.
    File(Arc<StagedArtifact>),
    /// The captured rows, encoded again while they are taken.
    Rows(Box<ContainerParts>),
}

impl MaterializedRelayStateRead {
    /// Saves a generation of this state that is newer than `after_revision` as the checkpoint of its
    /// placement in `store`, and answers its revision once it is on stable storage. Answers nothing
    /// when `after_revision` is already the current one. The placement keeps the checkpoint it
    /// selects where `when` says so.
    ///
    /// A save never waits for staging room, because a stop, a planned move and every other change
    /// of this node wait for the save. Without room for a file, the rows are encoded straight into
    /// the store, and they are kept for no other node.
    pub(in crate::runtime) async fn save_after(
        &self,
        store: &Arc<RuntimeStateStore>,
        executor: &Executor,
        staging: &SnapshotStaging,
        after_revision: Option<CheckpointRevision>,
        when: CopySelection,
    ) -> Result<Option<CheckpointRevision>, Report<RuntimePersistenceError>> {
        let placement = &self.state.placement;
        let lineage = placement.checkpoint_lineage.current();
        let prepared = self
            .prepare_save(executor, staging, after_revision, lineage)
            .await
            .change_context(RuntimePersistenceError::EncodeState)?;
        match prepared {
            PreparedSave::Current => Ok(None),
            PreparedSave::File(sealed) => {
                let revision = CheckpointRevision::new(lineage, sealed.descriptor.revision);
                store
                    .publish_checkpoint_artifact(placement, revision, sealed.artifact, when)
                    .await?;
                Ok(Some(revision))
            }
            PreparedSave::Rows(rows) => {
                let revision = CheckpointRevision::new(lineage, rows.generation().revision());
                let owned = OwnedRows {
                    relay: self,
                    rows: &rows,
                };
                RuntimeStateStore::save_in_chunks(
                    store, placement, revision, &owned, when, executor,
                )
                .await?;
                Ok(Some(revision))
            }
        }
    }

    /// Captures a generation newer than `after_revision` for a save, and seals it into a file while
    /// the staging area has room for one.
    ///
    /// One build runs per placement: a save arriving while another build is in flight waits for it
    /// and takes its file when it covers the same revision. A store that is already current causes
    /// no scan of the entries and no encoding at all.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    async fn prepare_save(
        &self,
        executor: &Executor,
        staging: &SnapshotStaging,
        after_revision: Option<CheckpointRevision>,
        lineage: CheckpointLineage,
    ) -> Result<PreparedSave, Report<MaterializedSnapshotError>> {
        if let Some(prepared) = self.saved_after(after_revision, lineage) {
            return Ok(prepared);
        }
        let _build = self.state.build.lock().await;
        // A build that finished while this save waited may already answer it.
        if let Some(prepared) = self.saved_after(after_revision, lineage) {
            return Ok(prepared);
        }
        let Some(rows) = self.lay_out_after(executor, after_revision, lineage)? else {
            return Ok(PreparedSave::Current);
        };
        let Some(room) = staging.spare(rows.bound()) else {
            self.end_offer_of_rows();
            return Ok(PreparedSave::Rows(rows));
        };
        let sealed = self.seal_captured(&rows, room, lineage, executor).await?;
        Ok(PreparedSave::File(sealed))
    }

    /// Captures the current generation and lays it out, or answers nothing when `after_revision` is
    /// already the current one.
    fn lay_out_after(
        &self,
        executor: &Executor,
        after_revision: Option<CheckpointRevision>,
        lineage: CheckpointLineage,
    ) -> Result<Option<LaidOutGeneration>, Report<MaterializedSnapshotError>> {
        let generation = self.capture();
        let current = CheckpointRevision::new(lineage, generation.revision());
        if after_revision.is_some_and(|after| current <= after) {
            return Ok(None);
        }
        LaidOutGeneration::of(generation, executor).map(Some)
    }

    /// The file a save of a generation newer than `after_revision` goes through, for a test that
    /// reads it.
    #[cfg(test)]
    pub(in crate::runtime) async fn seal_after(
        &self,
        executor: &Executor,
        staging: &SnapshotStaging,
        after_revision: Option<CheckpointRevision>,
    ) -> Result<Option<SealedMaterializedSnapshot>, Report<MaterializedSnapshotError>> {
        let lineage = self.state.placement.checkpoint_lineage.current();
        let prepared = self
            .prepare_save(executor, staging, after_revision, lineage)
            .await?;
        match prepared {
            PreparedSave::Current => Ok(None),
            PreparedSave::File(sealed) => Ok(Some(sealed)),
            PreparedSave::Rows(_) => Err(Report::new(MaterializedSnapshotError::Execution)
                .attach("the test's staging area has no room for the file")),
        }
    }

    /// Seals `rows` into a file in `room`, and offers it to the next node that needs it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    async fn seal_captured(
        &self,
        rows: &LaidOutGeneration,
        room: StagingReservation,
        lineage: CheckpointLineage,
        executor: &Executor,
    ) -> Result<SealedMaterializedSnapshot, Report<MaterializedSnapshotError>> {
        let mut sealed = rows.seal_into(room, executor).await?;
        sealed.descriptor.lineage = lineage;
        self.still_owned(rows.generation())?;
        let copy = sealed.artifact.clone();
        self.offer(OfferedGeneration {
            descriptor: sealed.descriptor,
            contents: OfferedContents::File(sealed.artifact.keep(copy)),
        });
        Ok(sealed)
    }

    /// Encoding runs outside the barrier, so the assignment that authorized a capture may have been
    /// superseded while it ran. Serving that generation would present state this node no longer
    /// owns as current.
    fn still_owned(
        &self,
        generation: &MaterializedGeneration,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        let fence = self.state.assignment.current_binding().fence();
        if fence != generation.fence() {
            return Err(Report::new(MaterializedSnapshotError::OwnershipChanged {
                captured: generation.fence(),
                current: fence,
            }));
        }
        Ok(())
    }

    /// Offers `generation` in place of the one offered before.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    fn offer(&self, generation: OfferedGeneration) {
        let previous = self.state.offered.lock().replace(generation);
        // The file of the previous one may end here, which no reader of the offer waits for.
        drop(previous);
    }

    /// Lets go of the rows offered without a file, once this state has a newer generation. They keep
    /// every row alive that was replaced since. A node that still comes for them describes the state
    /// anew, as it does once a newer file replaced the one it was described.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    fn end_offer_of_rows(&self) {
        let current = self.state.current_lsm.current();
        let ended = self.state.offered.lock().take_if(|offered| {
            matches!(offered.contents, OfferedContents::Rows(_))
                && offered.descriptor.revision != current
        });
        // The replaced rows are freed here, which no reader of the offer waits for.
        drop(ended);
    }

    /// Describes a generation of this state that is newer than `after_revision` to another node, or
    /// reports that it already holds the current one.
    ///
    /// The other node waits for this answer, so nothing here waits for staging room: two nodes that
    /// read each other's state could otherwise wait for each other for ever. A generation whose
    /// file finds no room is encoded once without being kept, for its length and digest, and its
    /// rows stay at hand for whoever comes for its bytes.
    pub(in crate::runtime) async fn describe_after(
        &self,
        executor: &Executor,
        staging: &SnapshotStaging,
        after_revision: Option<CheckpointRevision>,
    ) -> Result<Option<SealedSnapshotDescriptor>, Report<MaterializedSnapshotError>> {
        self.describe_in_line(
            executor,
            staging,
            after_revision,
            self.state.placement.checkpoint_lineage.current(),
        )
        .await
    }

    /// Describes what a replica installed here as [`Self::describe_after`] describes what this node
    /// owns.
    pub(in crate::runtime) async fn describe_after_installed(
        &self,
        executor: &Executor,
        staging: &SnapshotStaging,
        after_revision: Option<CheckpointRevision>,
    ) -> Result<Option<SealedSnapshotDescriptor>, Report<MaterializedSnapshotError>> {
        self.describe_in_line(
            executor,
            staging,
            after_revision,
            self.current_revision().lineage,
        )
        .await
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    async fn describe_in_line(
        &self,
        executor: &Executor,
        staging: &SnapshotStaging,
        after_revision: Option<CheckpointRevision>,
        lineage: CheckpointLineage,
    ) -> Result<Option<SealedSnapshotDescriptor>, Report<MaterializedSnapshotError>> {
        match self.offer_after(after_revision, lineage) {
            Some(OfferAnswer::Current) => return Ok(None),
            Some(OfferAnswer::Newer { descriptor, .. }) => return Ok(Some(descriptor)),
            None => {}
        }
        let _build = self.state.build.lock().await;
        // A build that finished while this requester waited may already answer it.
        match self.offer_after(after_revision, lineage) {
            Some(OfferAnswer::Current) => return Ok(None),
            Some(OfferAnswer::Newer { descriptor, .. }) => return Ok(Some(descriptor)),
            None => {}
        }
        let Some(rows) = self.lay_out_after(executor, after_revision, lineage)? else {
            return Ok(None);
        };
        if let Some(room) = staging.spare(rows.bound()) {
            let sealed = self.seal_captured(&rows, room, lineage, executor).await?;
            return Ok(Some(sealed.descriptor));
        }
        let mut descriptor = rows.measure(executor).await?;
        descriptor.lineage = lineage;
        self.still_owned(rows.generation())?;
        self.offer(OfferedGeneration {
            descriptor,
            contents: OfferedContents::Rows(rows),
        });
        Ok(Some(descriptor))
    }

    /// The bytes of the generation this unit described at `revision`, or nothing once it has moved
    /// on from that generation.
    ///
    /// A transfer names the revision it was described, so an owner that has moved on refuses
    /// instead of substituting a different generation under that description. Having given the
    /// generation's file up is no such move: the state is encoded once more, and stands in for the
    /// file when it makes exactly the bytes that were described.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    pub(in crate::runtime) async fn offered_at(
        &self,
        revision: CheckpointRevision,
        executor: &Executor,
    ) -> Result<Option<OfferedBytes>, Report<MaterializedSnapshotError>> {
        let described = match &*self.state.offered.lock() {
            Some(offered) if offered.revision() == revision => offered.descriptor,
            _ => return Ok(None),
        };
        if let Some(bytes) = self.offered_bytes(&described) {
            return Ok(Some(bytes));
        }
        let _build = self.state.build.lock().await;
        // Another transfer may have encoded the generation again while this one waited.
        if let Some(bytes) = self.offered_bytes(&described) {
            return Ok(Some(bytes));
        }
        let generation = self.capture();
        let unmoved = generation.revision() == described.revision
            && generation.fence() == described.fence
            && generation.branch_generation() == described.branch_generation;
        if !unmoved {
            return Ok(None);
        }
        let rows = LaidOutGeneration::of(generation, executor)?;
        let mut measured = rows.measure(executor).await?;
        measured.lineage = described.lineage;
        if measured != described {
            // A record that replaced its predecessor while the described rows were read stands in
            // one of the two captures only, and its revision follows.
            return Ok(None);
        }
        self.offer(OfferedGeneration {
            descriptor: described,
            contents: OfferedContents::Rows(rows),
        });
        Ok(self.offered_bytes(&described))
    }

    /// The bytes of `described`, while it is offered and its file, where it had one, still exists.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    fn offered_bytes(&self, described: &SealedSnapshotDescriptor) -> Option<OfferedBytes> {
        let offered = self.state.offered.lock();
        let offered = offered.as_ref()?;
        if offered.descriptor != *described {
            return None;
        }
        let source = match &offered.contents {
            OfferedContents::File(kept) => OfferedSource::File(kept.get()?),
            OfferedContents::Rows(rows) => OfferedSource::Rows(Box::new(rows.parts())),
        };
        Some(OfferedBytes {
            length: offered.descriptor.length,
            source,
        })
    }

    /// The file this unit still keeps of the generation it saved at `revision`.
    #[cfg(test)]
    pub(in crate::runtime) fn sealed_at(
        &self,
        revision: CheckpointRevision,
    ) -> Option<SealedMaterializedSnapshot> {
        let offered = self.state.offered.lock();
        let offered = offered.as_ref()?;
        if offered.revision() != revision {
            return None;
        }
        let OfferedContents::File(kept) = &offered.contents else {
            return None;
        };
        Some(SealedMaterializedSnapshot {
            descriptor: offered.descriptor,
            artifact: kept.get()?,
        })
    }

    /// What the file sealed last answers a save for `after_revision`, when it answers at all.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    fn saved_after(
        &self,
        after_revision: Option<CheckpointRevision>,
        lineage: CheckpointLineage,
    ) -> Option<PreparedSave> {
        match self.offer_after(after_revision, lineage)? {
            OfferAnswer::Current => Some(PreparedSave::Current),
            OfferAnswer::Newer { descriptor, file } => {
                Some(PreparedSave::File(SealedMaterializedSnapshot {
                    descriptor,
                    artifact: file?,
                }))
            }
        }
    }

    /// What the offered generation answers for `after_revision`, when it answers at all.
    ///
    /// It answers only while it is still the current revision. A retained generation older than
    /// the live state would report stale contents as current, so it is built again instead, and so
    /// is one whose file the staging area took back.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    fn offer_after(
        &self,
        after_revision: Option<CheckpointRevision>,
        lineage: CheckpointLineage,
    ) -> Option<OfferAnswer> {
        let revision = self.state.current_lsm.current();
        let fence = self.state.assignment.current_binding().fence();
        let offered = self.state.offered.lock();
        let offered = offered.as_ref()?;
        let descriptor = offered.descriptor;
        if descriptor.lineage != lineage
            || descriptor.revision != revision
            || descriptor.fence != fence
        {
            return None;
        }
        if after_revision.is_some_and(|after| offered.revision() <= after) {
            return Some(OfferAnswer::Current);
        }
        let file = match &offered.contents {
            OfferedContents::File(kept) => Some(kept.get()?),
            OfferedContents::Rows(_) => None,
        };
        Some(OfferAnswer::Newer { descriptor, file })
    }
}

impl LaidOutCheckpoint for OwnedRows<'_> {
    type Error = MaterializedSnapshotError;

    fn bound(&self) -> u64 {
        self.rows.bound()
    }

    /// The rows are written in order.
    fn late_bytes(&self) -> u64 {
        0
    }

    /// The rows are encoded from the captured generation itself.
    fn working_bytes(&self) -> u64 {
        0
    }

    async fn write_into<D: StagedDestination>(
        &self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        self.rows.parts().write_into(output, executor).await?;
        self.relay.still_owned(self.rows.generation())
    }
}
