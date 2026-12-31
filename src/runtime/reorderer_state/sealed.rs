//! A copy of held rows too large to encode in memory, written part by part.
//!
//! Layer: data plane.
//! - **Owns.** How much such a copy takes before any of it is encoded, the order its parts are
//!   written in, and the sections ahead of them, which count them and are therefore written last.
//! - **Depends on.** The portions a generation's rows are laid out in, the frame of a copy, the
//!   sealed containers nested in it, and the staged writer they land in.
//! - **Must not know.** When a branch is saved, whether the parts become a file or go straight into
//!   the store, or who reads the copy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "writes a large copy of published held rows part by part"
    )
)]

use super::{portions::PortionSide, *};
use crate::runtime::{
    materialized_snapshot::{ContainerPlan, SealedContainer},
    snapshot_staging::{LaidOutCheckpoint, StagedDestination, StagedSnapshotWriter},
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
    /// What the parts take that are written after the rows and orders they count: the leading
    /// sections and the header of each container.
    late: u64,
    /// The most a side of one portion holds while its groups are sealed.
    working: u64,
    /// The most bytes the whole copy takes.
    bound: u64,
}

impl<'g> PlannedCopy<'g> {
    /// Lays out the copy of `generation` at `revision`, whose rows are divided into `portions`.
    /// Nothing is encoded but the sections ahead of the rows.
    ///
    /// Each side of a portion is charged to Quiesce while its groups are bounded,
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
        let mut late = leading;
        for _container in [PortionSide::Rows, PortionSide::Order] {
            late = late
                .checked_add(SealedContainer::header_bytes())
                .ok_or_else(unaddressable)?;
        }
        let mut planned = Vec::with_capacity(portions.len());
        let mut rows = 0_u64;
        let mut working = leading;
        let mut bound = late;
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
            for side in [&portion_rows, &portion_order] {
                let side_bytes = side
                    .held_bytes
                    .checked_add(side.container.working_bytes())
                    .ok_or_else(unaddressable)?;
                working = working.max(side_bytes);
                bound = bound
                    .checked_add(side.container.groups_bound())
                    .ok_or_else(unaddressable)?;
            }
            planned.push(PlannedPortion {
                portion,
                rows: portion_rows.container,
                order: portion_order.container,
            });
        }
        Ok(Self {
            generation,
            revision,
            portions: planned,
            rows,
            leading,
            late,
            working,
            bound,
        })
    }

    /// Seals one side of every portion as the next container of `output`, and answers how many
    /// bytes the container takes.
    async fn seal_side<D: StagedDestination>(
        &self,
        side: PortionSide,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> SnapshotResult<u64> {
        let encode = ReordererSnapshotError::Encode {
            section: side.section(),
        };
        let mut container =
            SealedContainer::start(output, self.revision, self.generation.incarnation)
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
                .append_planned(output, executor, &laid_out.generation, plan)
                .await
                .change_context(encode)?;
        }
        container
            .finish(output, executor)
            .await
            .change_context(encode)
    }
}

impl LaidOutCheckpoint for PlannedCopy<'_> {
    type Error = ReordererSnapshotError;

    fn bound(&self) -> u64 {
        self.bound
    }

    fn late_bytes(&self) -> u64 {
        self.late
    }

    /// One side of one portion is laid out at a time.
    fn working_bytes(&self, _executor: &Executor) -> Option<u64> {
        Some(self.working)
    }

    /// Writes the same copy [`ReordererCopy::resident`] encodes in memory.
    ///
    /// The output takes every row before it takes any of their order. Each side of a portion is
    /// laid out for the time its groups are sealed, and each sealed group's charge ends once
    /// the group is written, so no step holds the whole copy.
    async fn write_into<D: StagedDestination>(
        &self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> SnapshotResult<()> {
        let slot = output
            .leave_slot(self.leading)
            .change_context(ReordererSnapshotError::Execution)?;
        let rows_bytes = self.seal_side(PortionSide::Rows, output, executor).await?;
        let order_bytes = self.seal_side(PortionSide::Order, output, executor).await?;
        let sections = FramedSections::of(
            self.generation,
            self.revision,
            self.rows,
            rows_bytes,
            order_bytes,
            executor,
        )?;
        let leading = executor
            .charge_owned(
                executor.working_data_kind(nervix_execution::DataKind::Quiesce),
                sections.leading().to_vec(),
            )
            .await
            .change_context(ReordererSnapshotError::Admission)?;
        output
            .fill_slot(slot, leading)
            .await
            .change_context(ReordererSnapshotError::Execution)
    }
}

/// One portion of a copy while its sides are planned.
struct PortionLayout<'p> {
    portion: &'p Arc<HeldPortion>,
    generation: &'p ReordererGeneration,
    revision: u64,
    executor: &'p Executor,
}

/// How the groups of one side of a portion are sealed.
struct PlannedSide {
    container: ContainerPlan,
    /// Room for the source data of one side while it encodes.
    held_bytes: u64,
}

impl PortionLayout<'_> {
    async fn planned(&self, side: PortionSide) -> SnapshotResult<PlannedSide> {
        let laid_out = HeldPortion::lay_out_side(
            self.portion,
            side,
            self.generation,
            self.revision,
            self.executor,
        )
        .await?;
        let container = laid_out.generation.plan(self.executor).change_context(
            ReordererSnapshotError::Encode {
                section: side.section(),
            },
        )?;
        Ok(PlannedSide {
            container,
            held_bytes: laid_out.held_bytes(),
        })
    }
}
