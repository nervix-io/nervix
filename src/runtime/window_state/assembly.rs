//! A window checkpoint assembled in order into one staged output.
//!
//! Layer: data plane.
//! - **Owns.** The order a checkpoint's parts are written in, the header that counts them and is
//!   therefore written last, and how much room the checkpoint of a live window takes.
//! - **Depends on.** The window codec's header and typed sections, the sealed containers nested in
//!   it, and the staged writer they land in.
//! - **Must not know.** Archive records, what a restore converts, or when a branch saves.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the assembly of native window checkpoints")
)]

use arch_into::ArchInto as _;
use meticulous::ResultExt as _;

use super::*;
use crate::runtime::{
    materialized_snapshot::{ContainerPlan, SealedContainer},
    snapshot_staging::{LaidOutCheckpoint, StagedDestination, StagedSlot, StagedSnapshotWriter},
};

/// What a window checkpoint records beyond the rows its window retains.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct WindowCheckpointHead<'w> {
    pub(in crate::runtime) revision: u64,
    pub(in crate::runtime) incarnation: Option<u64>,
    /// Where the window resumes numbering its rows.
    pub(in crate::runtime) next_sequence: u64,
    pub(in crate::runtime) accumulators: &'w [WindowAccumulatorSnapshot],
    pub(in crate::runtime) copy: WindowCopy,
}

/// The parts of a window checkpoint that are written after what follows them: `header`, the bytes of
/// its framed header, and the header of each nested container.
fn late_parts(header: u64) -> [u64; 3] {
    [
        header,
        SealedContainer::header_bytes(),
        SealedContainer::header_bytes(),
    ]
}

/// The most bytes any window checkpoint writes after what follows them. A header beyond the node's
/// header limit is refused, so no checkpoint takes more.
pub(in crate::runtime) fn most_late_bytes(executor: &Executor) -> u64 {
    let frame: u64 = WINDOW_SNAPSHOT_FRAME_BYTES.arch_into();
    let header = frame
        .checked_add(executor.limits().snapshot_header_bytes.as_u64())
        .assured("a fixed frame and a header within the node's limit fit a u64");
    total_bytes(late_parts(header)).assured("three headers, each bounded, fit a u64")
}

/// The most bytes the headers and the typed sections of a checkpoint with `accumulators` take, which
/// is everything but its rows.
pub(in crate::runtime) fn most_bytes_beside_rows(
    accumulators: &[WindowAccumulatorSnapshot],
    executor: &Executor,
) -> Result<u64, Report<WindowSnapshotError>> {
    let typed = WindowTypedSections::of(accumulators, executor)?;
    total_bytes([most_late_bytes(executor), typed.bound()?])
}

impl WindowCheckpointHead<'_> {
    /// The number the nested containers carry. As in the resident encoding, only the outer typed
    /// incarnation selects behavior; an empty window without a lifetime still numbers them.
    fn branch_generation(&self) -> u64 {
        self.incarnation.unwrap_or_default()
    }

    /// The header of the checkpoint while it holds no row yet.
    fn header(
        &self,
        typed: &WindowTypedSections<'_>,
    ) -> Result<WindowSnapshotHeader, Report<WindowSnapshotError>> {
        Ok(WindowSnapshotHeader {
            revision: self.revision,
            first_sequence: None,
            next_sequence: self.next_sequence,
            incarnation: self.incarnation,
            rows: 0,
            input_bytes: 0,
            argument_bytes: 0,
            typed_sections: typed.count()?,
            accumulators: typed.descriptors.clone(),
            copy: self.copy,
        })
    }
}

/// What a checkpoint under assembly keeps through all of its parts.
struct CheckpointFrame<'w, D> {
    output: &'w mut StagedSnapshotWriter<D>,
    /// The header with what is counted so far. Only its counts change, and they do not change how
    /// long it is, so it always fits the slot left for it.
    header: WindowSnapshotHeader,
    slot: StagedSlot,
    header_bytes: u64,
    typed: WindowTypedSections<'w>,
    branch_generation: u64,
}

impl<D: StagedDestination> CheckpointFrame<'_, D> {
    /// Starts the next nested container behind what is written so far.
    fn container(&mut self) -> Result<SealedContainer, Report<WindowSnapshotError>> {
        SealedContainer::start(self.output, self.header.revision, self.branch_generation)
            .change_context(WindowSnapshotError::Execution)
    }

    /// `records` of `schema` as one nested generation of this checkpoint.
    fn generation(
        &self,
        schema: StdArc<ArrowSchema>,
        records: Vec<MaterializedGenerationRecord>,
    ) -> MaterializedGeneration {
        MaterializedGeneration::new(
            self.header.revision,
            self.branch_generation,
            schema,
            records,
        )
    }
}

/// A window checkpoint under assembly, while it takes the retained input rows, oldest first.
///
/// The output opens with the window header, which counts what follows it: the input rows, their
/// argument columns and the typed delayed-removal sections, in this order. It is the container
/// [`encode_window_processor_snapshot`] writes. The output releases each part's charge after
/// writing it, so a large window is never collected into one allocation.
pub(in crate::runtime) struct WindowCheckpointRows<'w, D> {
    frame: CheckpointFrame<'w, D>,
    input: SealedContainer,
}

/// A window checkpoint whose input rows are complete, while it takes their argument columns in the
/// same order.
pub(in crate::runtime) struct WindowCheckpointArguments<'w, D> {
    frame: CheckpointFrame<'w, D>,
    arguments: SealedContainer,
}

impl<'w, D: StagedDestination> WindowCheckpointRows<'w, D> {
    /// Starts the checkpoint `head` describes behind what `output` holds so far.
    pub(in crate::runtime) fn start(
        head: WindowCheckpointHead<'w>,
        output: &'w mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> Result<Self, Report<WindowSnapshotError>> {
        let typed = WindowTypedSections::of(head.accumulators, executor)?;
        let header = head.header(&typed)?;
        let header_bytes: u64 = header.framed(executor)?.len().arch_into();
        let slot = output
            .leave_slot(header_bytes)
            .change_context(WindowSnapshotError::Execution)?;
        let mut frame = CheckpointFrame {
            output,
            header,
            slot,
            header_bytes,
            typed,
            branch_generation: head.branch_generation(),
        };
        let input = frame.container()?;
        Ok(Self { frame, input })
    }

    /// `records` of `schema` as input rows of this checkpoint.
    pub(in crate::runtime) fn generation(
        &self,
        schema: StdArc<ArrowSchema>,
        records: Vec<MaterializedGenerationRecord>,
    ) -> MaterializedGeneration {
        self.frame.generation(schema, records)
    }

    /// Writes the rows of `input`, laid out as `plan` says, as the next retained rows, the first of
    /// them admitted at `first_sequence`.
    async fn append_planned(
        &mut self,
        executor: &Executor,
        first_sequence: u64,
        input: &MaterializedGeneration,
        plan: ContainerPlan,
    ) -> Result<(), Report<WindowSnapshotError>> {
        self.input
            .append_planned(self.frame.output, executor, input, plan)
            .await
            .change_context(WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Input,
            })?;
        self.count_rows(first_sequence, input.records().len())
    }

    /// Writes the rows of `input`, the next retained rows from `first_sequence`, whose Arrow columns
    /// `columns` already holds as one section. The section is kept as it is whenever the rows'
    /// identities fit one identity record.
    pub(in crate::runtime) async fn append_encoded(
        &mut self,
        executor: &Executor,
        first_sequence: u64,
        input: &MaterializedGeneration,
        columns: ChargedBytes,
    ) -> Result<(), Report<WindowSnapshotError>> {
        if input.records().is_empty() {
            return Ok(());
        }
        self.input
            .append_encoded(self.frame.output, executor, input, columns)
            .await
            .change_context(WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Input,
            })?;
        self.count_rows(first_sequence, input.records().len())
    }

    /// Counts `rows` more retained rows, the first of them admitted at `first_sequence`.
    fn count_rows(
        &mut self,
        first_sequence: u64,
        rows: usize,
    ) -> Result<(), Report<WindowSnapshotError>> {
        let header = &mut self.frame.header;
        if header.first_sequence.is_none() {
            header.first_sequence = Some(first_sequence);
        }
        header.rows = header
            .rows
            .checked_add(rows.arch_into())
            .ok_or_else(unaddressable)?;
        Ok(())
    }

    /// Closes the input rows. Their argument columns follow, in the same order.
    pub(in crate::runtime) async fn arguments(
        self,
        executor: &Executor,
    ) -> Result<WindowCheckpointArguments<'w, D>, Report<WindowSnapshotError>> {
        let Self { mut frame, input } = self;
        frame.header.input_bytes = input.finish(frame.output, executor).await.change_context(
            WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Input,
            },
        )?;
        let arguments = frame.container()?;
        Ok(WindowCheckpointArguments { frame, arguments })
    }
}

impl<D: StagedDestination> WindowCheckpointArguments<'_, D> {
    /// `records` of `schema` as argument columns of this checkpoint.
    pub(in crate::runtime) fn generation(
        &self,
        schema: StdArc<ArrowSchema>,
        records: Vec<MaterializedGenerationRecord>,
    ) -> MaterializedGeneration {
        self.frame.generation(schema, records)
    }

    /// Writes the argument columns of the rows of `arguments`, laid out as `plan` says.
    async fn append_planned(
        &mut self,
        executor: &Executor,
        arguments: &MaterializedGeneration,
        plan: ContainerPlan,
    ) -> Result<(), Report<WindowSnapshotError>> {
        self.arguments
            .append_planned(self.frame.output, executor, arguments, plan)
            .await
            .change_context(WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Arguments,
            })
    }

    /// Writes the argument columns `arguments` holds, whose Arrow columns `columns` already holds as
    /// one section.
    pub(in crate::runtime) async fn append_encoded(
        &mut self,
        executor: &Executor,
        arguments: &MaterializedGeneration,
        columns: ChargedBytes,
    ) -> Result<(), Report<WindowSnapshotError>> {
        self.arguments
            .append_encoded(self.frame.output, executor, arguments, columns)
            .await
            .change_context(WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Arguments,
            })
    }

    /// Writes what is left of the checkpoint: the typed sections behind the argument columns, and
    /// the header ahead of everything.
    pub(in crate::runtime) async fn finish(
        self,
        executor: &Executor,
    ) -> Result<(), Report<WindowSnapshotError>> {
        let Self {
            mut frame,
            arguments,
        } = self;
        frame.header.argument_bytes = arguments
            .finish(frame.output, executor)
            .await
            .change_context(WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Arguments,
            })?;
        let kind = executor.working_data_kind(nervix_execution::DataKind::Quiesce);
        // One typed section admits its source copy, encoder and framed output together.
        for section in &frame.typed.sections {
            nervix_primitives::task::consume_budget().await;
            let charge = executor
                .reserve(kind, section.working_bytes()?)
                .await
                .change_context(WindowSnapshotError::Admission)?;
            let encoded = section.encode(frame.typed.limit)?;
            let section_length =
                u32::try_from(encoded.len()).change_context(WindowSnapshotError::Encode {
                    section: WindowSnapshotSection::DelayedRemovals,
                })?;
            let capacity = TYPED_SECTION_PREFIX_BYTES
                .checked_add(encoded.len())
                .assured("a section within its bounded limit fits beside its length prefix");
            let mut prefixed = Vec::with_capacity(capacity);
            prefixed.extend_from_slice(&section_length.to_le_bytes());
            prefixed.extend_from_slice(&encoded);
            drop(encoded);
            let mut prefixed = ChargedBytes::from_owned(prefixed, charge);
            prefixed.keep_charge_for(0);
            frame
                .output
                .write_chunk(prefixed)
                .await
                .change_context(WindowSnapshotError::Execution)?;
        }
        let working = frame
            .header_bytes
            .checked_mul(3)
            .ok_or_else(unaddressable)?;
        let charge = executor
            .reserve(kind, working)
            .await
            .change_context(WindowSnapshotError::Admission)?;
        let framed = frame.header.framed(executor)?;
        let mut framed = ChargedBytes::from_owned(framed, charge);
        framed.keep_charge_for(0);
        frame
            .output
            .fill_slot(frame.slot, framed)
            .await
            .change_context(WindowSnapshotError::Execution)
    }
}

/// The checkpoint of a live window, laid out before any of it is encoded.
pub(super) struct LiveWindowCheckpoint<'w> {
    head: WindowCheckpointHead<'w>,
    first_sequence: Option<u64>,
    generations: WindowGenerations,
    input: ContainerPlan,
    arguments: ContainerPlan,
    /// What the parts written after what follows them take: the header, and the header of each
    /// nested container.
    late_bytes: u64,
    working: u64,
    /// The most bytes the whole checkpoint takes.
    bound: u64,
}

impl<'w> LiveWindowCheckpoint<'w> {
    /// Lays out the checkpoint of `snapshot` at `revision`. Nothing is encoded but its header, whose
    /// length its counts do not change.
    pub(super) fn of(
        snapshot: &'w WindowProcessorStateSnapshot,
        revision: u64,
        executor: &Executor,
    ) -> Result<Self, Report<WindowSnapshotError>> {
        let head = WindowCheckpointHead {
            revision,
            incarnation: snapshot.incarnation,
            next_sequence: snapshot.next_sequence,
            accumulators: &snapshot.accumulators,
            copy: snapshot.copy,
        };
        let generations =
            WindowGenerations::of(&snapshot.entries, revision, head.branch_generation());
        let input =
            generations
                .input
                .plan(executor)
                .change_context(WindowSnapshotError::Encode {
                    section: WindowSnapshotSection::Input,
                })?;
        let arguments =
            generations
                .arguments
                .plan(executor)
                .change_context(WindowSnapshotError::Encode {
                    section: WindowSnapshotSection::Arguments,
                })?;
        let typed = WindowTypedSections::of(head.accumulators, executor)?;
        let header: u64 = head.header(&typed)?.framed(executor)?.len().arch_into();
        let bound = total_bytes([header, input.bound(), arguments.bound(), typed.bound()?])?;
        let late_bytes = total_bytes(late_parts(header))?;
        // A typed section briefly holds its source copy, serializer output and framed bytes.
        let mut working = header.checked_mul(3).ok_or_else(unaddressable)?;
        for section in &typed.sections {
            let peak = section.working_bytes()?;
            working = working.max(peak);
        }
        working = working
            .max(input.working_bytes())
            .max(arguments.working_bytes());
        Ok(Self {
            head,
            first_sequence: snapshot.entries.first().map(|entry| entry.sequence),
            generations,
            input,
            arguments,
            late_bytes,
            working,
            bound,
        })
    }
}

/// The same container [`encode_window_processor_snapshot`] writes in memory, for a window too large
/// to hold whole.
impl LaidOutCheckpoint for LiveWindowCheckpoint<'_> {
    type Error = WindowSnapshotError;

    fn bound(&self) -> u64 {
        self.bound
    }

    fn late_bytes(&self) -> u64 {
        self.late_bytes
    }

    fn working_bytes(&self, _executor: &Executor) -> Option<u64> {
        Some(self.working)
    }

    async fn write_into<D: StagedDestination>(
        &self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> Result<(), Report<WindowSnapshotError>> {
        let mut rows = WindowCheckpointRows::start(self.head, output, executor)?;
        // A window without rows has no schema either, so both of its containers stay empty.
        let Some(first_sequence) = self.first_sequence else {
            return rows.arguments(executor).await?.finish(executor).await;
        };
        rows.append_planned(
            executor,
            first_sequence,
            &self.generations.input,
            self.input.clone(),
        )
        .await?;
        let mut arguments = rows.arguments(executor).await?;
        arguments
            .append_planned(
                executor,
                &self.generations.arguments,
                self.arguments.clone(),
            )
            .await?;
        arguments.finish(executor).await
    }
}
