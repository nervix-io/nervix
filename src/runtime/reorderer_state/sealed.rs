//! A copy of held rows too large to encode in memory, sealed in order into one staged file.
//!
//! Layer: data plane.
//! - **Owns.** How much room such a copy takes before any of it is encoded, the order its parts are
//!   written in, and the sections ahead of them, which count them and are therefore written last.
//! - **Depends on.** The portions a generation's rows are laid out in, the frame of a copy, the
//!   sealed containers nested in it, and the staged file they land in.
//! - **Must not know.** When a branch is saved, what waits for the file's room, or who reads the
//!   copy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "seals published held rows into one staged file")
)]

use super::{portions::PortionSide, *};
use crate::runtime::{
    materialized_snapshot::{ContainerPlan, SealedContainer},
    snapshot_staging::{StagedSnapshotWriter, StagingReservation},
};

/// One portion of a copy, and how each of its sides is sealed.
struct PlannedPortion {
    portion: Arc<HeldPortion>,
    rows: ContainerPlan,
    order: ContainerPlan,
}

/// A copy laid out before any of it is encoded.
pub(super) struct PlannedCopy<'g> {
    generation: &'g ReordererGeneration,
    revision: u64,
    portions: Vec<PlannedPortion>,
    /// How many rows the portions hold together.
    rows: u64,
    /// What the frame, the header and the route table take. What the header counts does not change
    /// how long it is.
    leading: u64,
    /// The most bytes the whole copy takes.
    bound: u64,
}

impl<'g> PlannedCopy<'g> {
    /// Lays out the copy of `generation` at `revision`, whose rows are divided into `portions`.
    /// Nothing is encoded but the sections ahead of the rows.
    ///
    /// Each side of a portion is charged to the state-read class only while its groups are bounded,
    /// so nothing is held once the copy is planned.
    pub(super) async fn of(
        generation: &'g ReordererGeneration,
        revision: u64,
        portions: Vec<HeldPortion>,
        executor: &Executor,
    ) -> SnapshotResult<Self> {
        let unaddressable = || ReordererSnapshotIssue::Length.report();
        let sections = FramedSections::of(generation, revision, 0, 0, 0, executor)?;
        let leading: u64 = sections.leading().len().arch_into();
        let mut planned = Vec::with_capacity(portions.len());
        let mut rows = 0_u64;
        let mut parts = vec![
            leading,
            SealedContainer::header_bytes(),
            SealedContainer::header_bytes(),
        ];
        for portion in portions {
            nervix_primitives::task::consume_budget().await;
            rows = rows
                .checked_add(portion.row_count())
                .ok_or_else(unaddressable)?;
            let portion = Arc::new(portion);
            let layout = PortionLayout {
                portion: &portion,
                generation,
                revision,
                executor,
            };
            let portion_rows = layout.planned(PortionSide::Rows).await?;
            let portion_order = layout.planned(PortionSide::Order).await?;
            parts.push(portion_rows.groups_bound());
            parts.push(portion_order.groups_bound());
            planned.push(PlannedPortion {
                portion,
                rows: portion_rows,
                order: portion_order,
            });
        }
        let mut bound = 0_u64;
        for part in parts {
            bound = bound.checked_add(part).ok_or_else(unaddressable)?;
        }
        Ok(Self {
            generation,
            revision,
            portions: planned,
            rows,
            leading,
            bound,
        })
    }

    /// The most bytes the copy takes, which is the room its file needs.
    pub(super) fn bound(&self) -> u64 {
        self.bound
    }

    /// Seals the copy into one file in `room`, which covers its bound: the same copy
    /// [`ReordererCopy::resident`] encodes in memory.
    ///
    /// The file takes every row before it takes any of their order. Each side of a portion is laid
    /// out for the time its groups are sealed, and each sealed group's bulk charge ends once the
    /// group is written, so no step holds the whole copy. The file needs no more room than it was
    /// given, so the copy ends by itself.
    pub(super) async fn seal_into(
        self,
        room: StagingReservation,
        executor: &Executor,
    ) -> SnapshotResult<StagedArtifact> {
        let mut file = room
            .open()
            .await
            .change_context(ReordererSnapshotError::Execution)?;
        let slot = file
            .leave_slot(self.leading)
            .change_context(ReordererSnapshotError::Execution)?;
        let rows_bytes = self
            .seal_side(PortionSide::Rows, &mut file, executor)
            .await?;
        let order_bytes = self
            .seal_side(PortionSide::Order, &mut file, executor)
            .await?;
        let sections = FramedSections::of(
            self.generation,
            self.revision,
            self.rows,
            rows_bytes,
            order_bytes,
            executor,
        )?;
        let leading = executor
            .charge_owned(MemoryClass::Bulk, sections.leading().to_vec())
            .await
            .change_context(ReordererSnapshotError::Admission)?;
        file.fill_slot(slot, leading)
            .await
            .change_context(ReordererSnapshotError::Execution)?;
        file.finish_written(executor)
            .await
            .change_context(ReordererSnapshotError::Execution)
    }

    /// Seals one side of every portion as the next container of `file`, and answers how many bytes
    /// the container takes.
    async fn seal_side(
        &self,
        side: PortionSide,
        file: &mut StagedSnapshotWriter,
        executor: &Executor,
    ) -> SnapshotResult<u64> {
        let encode = ReordererSnapshotError::Encode {
            section: side.section(),
        };
        let mut container =
            SealedContainer::start(file, self.revision, 0, self.generation.incarnation)
                .change_context(encode)?;
        for planned in &self.portions {
            nervix_primitives::task::consume_budget().await;
            let laid_out = HeldPortion::lay_out_side(
                &planned.portion,
                side,
                self.generation,
                self.revision,
                executor,
            )
            .await?;
            let plan = match side {
                PortionSide::Rows => planned.rows.clone(),
                PortionSide::Order => planned.order.clone(),
            };
            container
                .append_planned(file, executor, &laid_out.generation, plan)
                .await
                .change_context(encode)?;
        }
        container
            .finish(file, executor)
            .await
            .change_context(encode)
    }
}

/// One portion of a copy while its sides are planned.
struct PortionLayout<'p> {
    portion: &'p Arc<HeldPortion>,
    generation: &'p ReordererGeneration,
    revision: u64,
    executor: &'p Executor,
}

impl PortionLayout<'_> {
    /// How the groups of one side are sealed, and the most bytes they take.
    async fn planned(&self, side: PortionSide) -> SnapshotResult<ContainerPlan> {
        let laid_out = HeldPortion::lay_out_side(
            self.portion,
            side,
            self.generation,
            self.revision,
            self.executor,
        )
        .await?;
        laid_out
            .generation
            .plan(self.executor)
            .change_context(ReordererSnapshotError::Encode {
                section: side.section(),
            })
    }
}
