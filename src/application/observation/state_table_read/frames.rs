//! A unit's page written as the Row frames of a reply.
//!
//! Layer: control plane.
//! - **Owns.** Writing a page's rows as Row frames for as long as a byte bound allows, and checking
//!   that the page goes on in key order from where it was asked to.
//! - **Depends on.** The page a unit answered with, the order of its branch keys, the rank of its
//!   copies, and the wire's Row encoding.
//! - **Must not know.** How the page was fetched, which other units hold its branches, or how much
//!   of the reply is taken.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::cmp::Ordering;

use arrow_array::RecordBatch;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_client_wire::{
    RowParametrization, RowSchema, SessionLimits, StateRowFrame, StateRowsEncoder,
};
use nervix_execution::Cancellation;
use nervix_models::{
    BranchKeyPosition, StateTableBranchPosition, StateTableBranchRows, StateTableReach,
    StateTableRowPositions,
};

use super::{
    lanes::{CopyOrigin, CopyRank, LaneSource, TablePartitions},
    merge::{FramedBranch, FramedPage},
    plan::TableQuery,
};
use crate::{
    application::observation::state_table_plan::partition_number_of_unit,
    client_row::{ArrowRowBatch, write_runtime_value},
    runtime::{
        BranchKey, BranchKeyOrder,
        state_table_read::{StateTablePage, StateTableRun},
    },
};

/// How the rows of a table are written: the branch key in front, then the columns a unit keeps.
pub(super) struct FrameLayout {
    /// The columns of a unit's page, in their order.
    columns: RowSchema,
    key: Option<KeyLayout>,
    partitions: TablePartitions,
    limits: SessionLimits,
}

/// How the branch key of a row is written, and the order the keys stand in.
struct KeyLayout {
    parametrization: RowParametrization,
    order: BranchKeyOrder,
}

/// Where a page was asked to go on, and how far.
pub(super) struct PageBounds {
    pub(super) after: Option<StateTableBranchPosition>,
    pub(super) until: Option<BranchKeyPosition>,
    /// The most bytes its Row frames take together.
    pub(super) bytes: usize,
}

/// A page whose rows are Row frames, and how many bytes they take.
pub(super) struct WrittenPage {
    pub(super) page: FramedPage,
    pub(super) bytes: usize,
}

/// Why a page of a unit cannot be a part of a reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum PageWriteError {
    #[error("the page's first row takes more bytes than its reply has left")]
    TooLarge,
    #[error("a row takes more bytes than one Row frame can")]
    Row,
    #[error("the page does not go on in key order from where it was asked to")]
    Order,
    #[error("a branch key of the page does not follow the table's key schema")]
    Key,
    #[error("the page's rows do not follow the table's columns")]
    Columns,
    #[error("writing the page was cancelled")]
    Cancelled,
}

type WriteResult<T> = error_stack::Result<T, PageWriteError>;

impl FrameLayout {
    pub(super) fn of(query: &TableQuery, limits: SessionLimits) -> Self {
        let key = query
            .parametrization
            .as_ref()
            .map(|parametrization| KeyLayout {
                order: BranchKeyOrder::of(parametrization.fields()),
                parametrization: parametrization.clone(),
            });
        Self {
            columns: RowSchema {
                fields: query.columns.fields(),
                parametrization: None,
            },
            key,
            partitions: query.partitions,
            limits,
        }
    }

    /// Writes the rows of `page`, which `source` answered within `bounds`, until the next one does
    /// not fit any more.
    ///
    /// A page is written up to the last row that fits, and has come that far. One whose first row
    /// does not fit has come no further than where it was asked to go on.
    pub(super) fn written(
        &self,
        page: StateTablePage,
        source: LaneSource,
        bounds: &PageBounds,
        cancellation: &Cancellation,
    ) -> WriteResult<WrittenPage> {
        let StateTablePage {
            runs,
            positions,
            reached,
            batches,
            branch_failures,
            // The rows are held until each of them is a frame.
            memory: _memory,
        } = page;
        let partition = partition_number_of_unit(source.unit);
        let mut rows = PageRows::new(&self.columns, &batches)?;
        let mut branches: Vec<FramedBranch> = Vec::with_capacity(runs.len());
        let mut row = 0_usize;
        let mut left = bounds.bytes;
        for StateTableRun {
            branch,
            rows: count,
        } in runs
        {
            let key = self.position(branch.as_ref())?;
            if !follows_branch(branches.last(), &key, count, row, &positions, bounds) {
                return Err(Report::new(PageWriteError::Order));
            }
            let mut written = FramedBranch {
                rank: self.rank(source, branch.as_ref()),
                key,
                first_row: row,
                frames: Vec::with_capacity(count),
            };
            for _ in 0..count {
                cancellation
                    .check()
                    .change_context(PageWriteError::Cancelled)?;
                let (columns, index) = rows
                    .next()
                    .ok_or_else(|| Report::new(PageWriteError::Columns))?;
                let frame = self.frame(branch.as_ref(), partition, columns, index)?;
                let Some(remaining) = left.checked_sub(frame.bytes().len()) else {
                    let Some(end) = written_up_to(&branches, &mut written, &positions, &mut left)
                    else {
                        return Err(Report::new(PageWriteError::TooLarge));
                    };
                    if !written.frames.is_empty() {
                        branches.push(written);
                    }
                    return Ok(WrittenPage {
                        page: FramedPage {
                            branches,
                            positions,
                            reached: StateTableReach::Branch(end),
                            branch_failures,
                        },
                        bytes: spent(bounds.bytes, left),
                    });
                };
                left = remaining;
                written.frames.push(frame);
                row = row
                    .checked_add(1)
                    .assured("a page's rows are counted by addressable batches");
            }
            branches.push(written);
        }
        if rows.next().is_some() {
            return Err(Report::new(PageWriteError::Columns));
        }
        if let StateTableReach::Branch(end) = &reached
            && !comes_past(end, &branches, &positions)
        {
            return Err(Report::new(PageWriteError::Order));
        }
        Ok(WrittenPage {
            page: FramedPage {
                branches,
                positions,
                reached,
                branch_failures,
            },
            bytes: spent(bounds.bytes, left),
        })
    }

    /// Where `branch` stands among the table's keys. A key has a place exactly when it follows the
    /// key schema of a parametrized table.
    fn position(&self, branch: Option<&BranchKey>) -> WriteResult<Option<BranchKeyPosition>> {
        match (&self.key, branch) {
            (None, None) => Ok(None),
            (Some(key), Some(branch)) => match key.order.position(branch) {
                Some(position) => Ok(Some(position)),
                None => Err(Report::new(PageWriteError::Key)),
            },
            (None, Some(_)) | (Some(_), None) => Err(Report::new(PageWriteError::Key)),
        }
    }

    /// How much the copy of `branch` counts that `source` answered with.
    fn rank(&self, source: LaneSource, branch: Option<&BranchKey>) -> CopyRank {
        // Unparametrized state has one copy, which nothing is compared with.
        let Some(branch) = branch else {
            return CopyRank::Claimed { unit: source.unit };
        };
        let origin = CopyOrigin {
            seed: branch.partition_seed(),
            inherited: branch.inherited_origin(),
        };
        source.rank(self.partitions, origin)
    }

    /// One row as a Row frame of its own.
    fn frame(
        &self,
        branch: Option<&BranchKey>,
        partition: u32,
        columns: &ArrowRowBatch<'_>,
        index: usize,
    ) -> WriteResult<StateRowFrame> {
        let mut encoder = StateRowsEncoder::unparametrized(&self.limits);
        encoder
            .push_row(|writer| {
                if let (Some(key), Some(branch)) = (&self.key, branch) {
                    writer.push_u32(partition)?;
                    for field in key.parametrization.fields() {
                        if field.sensitive {
                            writer.push_redacted()?;
                        } else {
                            let value = branch
                                .field_value(field.name.as_str())
                                .verified("a key with a place in the order has every field");
                            write_runtime_value(value, writer)?;
                        }
                    }
                }
                columns.write_row(index, writer)
            })
            .change_context(PageWriteError::Row)?;
        encoder
            .finish(&self.limits)
            .change_context(PageWriteError::Row)
    }
}

/// What of `bytes` is taken when `left` are left.
fn spent(bytes: usize, left: usize) -> usize {
    bytes
        .checked_sub(left)
        .verified("a page takes its frames out of the bytes it began with")
}

/// Whether a page within `bounds` can go on after its branch `last` with the branch `key`
/// carrying `count` rows starting at `first_row`.
fn follows_branch(
    last: Option<&FramedBranch>,
    key: &Option<BranchKeyPosition>,
    count: usize,
    first_row: usize,
    positions: &StateTableRowPositions,
    bounds: &PageBounds,
) -> bool {
    if let Some(last) = last {
        if *key <= last.key {
            return false;
        }
    } else if let Some(after) = &bounds.after {
        let goes_on = match key.cmp(&after.branch) {
            Ordering::Less => false,
            Ordering::Equal => match count {
                0 => StateTableBranchRows::All.exceed(&after.rows),
                _ => positions.row_follows(first_row, &after.rows),
            },
            Ordering::Greater => true,
        };
        if !goes_on {
            return false;
        }
    }
    match (&bounds.until, key) {
        (Some(until), Some(key)) => key <= until,
        (Some(_), None) => false,
        (None, _) => true,
    }
}

/// Whether a page that ends at `end` has come past everything it holds. A read that went on from an
/// earlier place would return those rows again.
fn comes_past(
    end: &StateTableBranchPosition,
    branches: &[FramedBranch],
    positions: &StateTableRowPositions,
) -> bool {
    let Some((last, _before)) = branches.split_last() else {
        return true;
    };
    if end.branch < last.key {
        return false;
    }
    if end.branch > last.key {
        return true;
    }
    let Some(last_offset) = last.frames.len().checked_sub(1) else {
        return true;
    };
    let last_row = last
        .first_row
        .checked_add(last_offset)
        .assured("a page's rows are counted by addressable batches");
    positions.reached_past_row(last_row, &end.rows)
}

/// How far a page has come that ends within or before the branch `current`, rolling back any
/// incomplete guest scan batch and returning its bytes to `left`.
fn written_up_to(
    before: &[FramedBranch],
    current: &mut FramedBranch,
    positions: &StateTableRowPositions,
    left: &mut usize,
) -> Option<StateTableBranchPosition> {
    if let Some((keep, rows)) = positions.resumable_prefix(current.first_row, current.frames.len())
    {
        for dropped in current.frames.drain(keep..) {
            *left = left
                .checked_add(dropped.bytes().len())
                .assured("restored dropped frame bytes fit usize");
        }
        return Some(StateTableBranchPosition {
            branch: current.key.clone(),
            rows,
        });
    }
    for dropped in current.frames.drain(..) {
        *left = left
            .checked_add(dropped.bytes().len())
            .assured("restored dropped frame bytes fit usize");
    }
    let last = before.last()?;
    Some(StateTableBranchPosition {
        branch: last.key.clone(),
        rows: StateTableBranchRows::All,
    })
}

/// The rows of a page in Row presentation, in the batches they arrived in.
struct PageRows<'a> {
    batches: Vec<PageBatch<'a>>,
    /// The batch that holds the next row, and the row's number in it.
    batch: usize,
    row: usize,
}

struct PageBatch<'a> {
    columns: ArrowRowBatch<'a>,
    rows: usize,
}

impl<'a> PageRows<'a> {
    fn new(schema: &'a RowSchema, batches: &'a [RecordBatch]) -> WriteResult<Self> {
        let mut presented = Vec::with_capacity(batches.len());
        for batch in batches {
            presented.push(PageBatch {
                columns: ArrowRowBatch::new(schema, batch)
                    .change_context(PageWriteError::Columns)?,
                rows: batch.num_rows(),
            });
        }
        Ok(Self {
            batches: presented,
            batch: 0,
            row: 0,
        })
    }

    /// The next row, as the columns of its batch and its number there.
    fn next(&mut self) -> Option<(&ArrowRowBatch<'a>, usize)> {
        while self.row >= self.batches.get(self.batch)?.rows {
            self.batch = self
                .batch
                .checked_add(1)
                .assured("a page has fewer batches than its address space has bytes");
            self.row = 0;
        }
        let row = self.row;
        self.row = self
            .row
            .checked_add(1)
            .assured("a page's rows are counted by addressable batches");
        let batch = self.batches.get(self.batch)?;
        Some((&batch.columns, row))
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array};
    use arrow_schema::Schema;
    use meticulous::ResultExt as _;
    use nervix_client_wire::{CellWriter, WireEncodeError};
    use nervix_interconnect::StateTableCopies;
    use nervix_models::{
        ExternalPartition, FieldName, InheritedPartitionOrigin, ParametrizerName, ParseAsType,
        PartitionEpochNumber, ResolvedParametrizerPartitions, SchemaField, StatePartitioning,
        StateTableRowPosition, Unit,
    };
    use nervix_primitives::sync::StdArc;
    use nonzero_ext::nonzero;

    use super::*;
    use crate::runtime_schema::RuntimeValue;

    /// The unit the pages of these tests come from.
    const SOURCE: LaneSource = LaneSource {
        unit: Unit::partition(3),
        copies: StateTableCopies::Held,
    };

    const UNBOUNDED: PageBounds = PageBounds {
        after: None,
        until: None,
        bytes: usize::MAX,
    };

    fn name(text: &str) -> FieldName {
        FieldName::parse(text).assured("the test's field names are valid")
    }

    fn field(text: &str, ty: ParseAsType) -> SchemaField {
        SchemaField {
            name: name(text),
            ty,
            optional: false,
            sensitive: false,
        }
    }

    /// The key of the test's parametrizer: a tenant, and a customer no reader may see.
    fn key_fields() -> Vec<SchemaField> {
        let customer = SchemaField {
            sensitive: true,
            ..field("customer", ParseAsType::String)
        };
        vec![field("tenant", ParseAsType::String), customer]
    }

    fn columns() -> Vec<SchemaField> {
        vec![field("latency", ParseAsType::I64)]
    }

    /// The layout of a table with one column and no branches.
    fn unparametrized() -> FrameLayout {
        FrameLayout {
            columns: RowSchema {
                fields: columns(),
                parametrization: None,
            },
            key: None,
            partitions: TablePartitions::Settled(StatePartitioning::Undivided),
            limits: SessionLimits::DEFAULT,
        }
    }

    /// The layout of such a table that is divided by [`key_fields`].
    fn parametrized() -> FrameLayout {
        let parametrizer =
            ParametrizerName::parse("by_customer").assured("the test's parametrizer name is valid");
        FrameLayout {
            key: Some(KeyLayout {
                order: BranchKeyOrder::of(&key_fields()),
                parametrization: RowParametrization::new(parametrizer, key_fields())
                    .assured("the test's key has two fields"),
            }),
            ..unparametrized()
        }
    }

    fn key_values(tenant: &str) -> [(FieldName, RuntimeValue); 2] {
        [
            (name("tenant"), RuntimeValue::String(tenant.to_owned())),
            (
                name("customer"),
                RuntimeValue::String("customer-of-the-secret-service".to_owned()),
            ),
        ]
    }

    fn key(tenant: &str) -> BranchKey {
        BranchKey::from_fields(key_values(tenant)).assured("two texts form a branch key")
    }

    /// Where the branch of `tenant` stands among the table's keys.
    fn place(tenant: &str) -> Option<BranchKeyPosition> {
        BranchKeyOrder::of(&key_fields()).position(&key(tenant))
    }

    /// A page of `branches`, each with rows of these numbers, which are their sequence numbers too.
    fn page_of(branches: Vec<(Option<BranchKey>, &[i64])>) -> StateTablePage {
        let mut runs = Vec::new();
        let mut numbers = Vec::new();
        for (branch, rows) in branches {
            runs.push(StateTableRun {
                branch,
                rows: rows.len(),
            });
            numbers.extend_from_slice(rows);
        }
        let sequences = numbers.iter().map(|number| number.cast_unsigned());
        StateTablePage {
            runs,
            positions: StateTableRowPositions::Sequences(sequences.collect()),
            reached: StateTableReach::End,
            batches: vec![batch(&columns(), numbers)],
            branch_failures: Vec::new(),
            memory: None,
        }
    }

    fn batch(columns: &[SchemaField], numbers: Vec<i64>) -> RecordBatch {
        let schema: StdArc<Schema> = StdArc::new(SchemaField::arrow_schema(columns));
        let numbers: ArrayRef = StdArc::new(Int64Array::from(numbers));
        RecordBatch::try_new(schema, vec![numbers]).assured("the column has the declared type")
    }

    /// A page of the branches of these tenants.
    fn page(tenants: &[(&str, &[i64])]) -> StateTablePage {
        let branches = tenants.iter().map(|(name, rows)| (Some(key(name)), *rows));
        page_of(branches.collect())
    }

    fn write(
        table: &FrameLayout,
        page: StateTablePage,
        reached: StateTableReach,
        bounds: &PageBounds,
    ) -> WriteResult<WrittenPage> {
        let page = StateTablePage { reached, ..page };
        table.written(page, SOURCE, bounds, &Cancellation::cooperative())
    }

    /// The Row frame of one row whose cells `write` writes.
    fn row(
        write: impl FnOnce(&mut CellWriter<'_, 'static>) -> Result<(), Report<WireEncodeError>>,
    ) -> StateRowFrame {
        let limits = SessionLimits::DEFAULT;
        let mut encoder = StateRowsEncoder::unparametrized(&limits);
        encoder
            .push_row(write)
            .assured("a row of a few cells is within every limit");
        encoder
            .finish(&limits)
            .assured("a row of a few cells is within every limit")
    }

    /// The rows `numbers` of the branch of `tenant` in partition 3, as a client gets them.
    fn frames(tenant: &str, numbers: &[i64]) -> Vec<StateRowFrame> {
        let mut frames = Vec::new();
        for number in numbers {
            frames.push(row(|cells| {
                cells.push_u32(3)?;
                cells.push_string(tenant)?;
                cells.push_redacted()?;
                cells.push_i64(*number)
            }));
        }
        frames
    }

    /// The branch of `tenant` as a written page holds it.
    fn branch(tenant: &str, first_row: usize, numbers: &[i64]) -> FramedBranch {
        FramedBranch {
            key: place(tenant),
            rank: CopyRank::Waiting {
                epoch: None,
                belongs: Some(SOURCE.unit),
            },
            first_row,
            frames: frames(tenant, numbers),
        }
    }

    fn bytes(branches: &[FramedBranch]) -> usize {
        let frames = branches.iter().flat_map(|branch| &branch.frames);
        frames.map(|frame| frame.bytes().len()).sum()
    }

    fn all_of(tenant: &str) -> StateTableBranchPosition {
        StateTableBranchPosition {
            branch: place(tenant),
            rows: StateTableBranchRows::All,
        }
    }

    fn through(tenant: &str, sequence: u64) -> StateTableBranchPosition {
        StateTableBranchPosition {
            branch: place(tenant),
            rows: StateTableBranchRows::Through(StateTableRowPosition::Sequence(sequence)),
        }
    }

    /// Asserts that `table` refuses `page` as `expected`.
    fn assert_refused(table: &FrameLayout, page: StateTablePage, expected: PageWriteError) {
        let refusal = write(table, page, StateTableReach::End, &UNBOUNDED)
            .err()
            .assured("the page does not follow its table");
        assert_eq!(*refusal.current_context(), expected, "{refusal:?}");
    }

    #[test]
    fn a_row_begins_with_its_partition_and_its_key() {
        let rows: [(&str, &[i64]); 3] = [("acme", &[4, 9]), ("beta", &[]), ("cobalt", &[1])];
        let written = write(
            &parametrized(),
            page(&rows),
            StateTableReach::End,
            &UNBOUNDED,
        )
        .assured("the page follows its table");
        let branches = vec![
            branch("acme", 0, &[4, 9]),
            branch("beta", 2, &[]),
            branch("cobalt", 2, &[1]),
        ];
        assert_eq!(written.bytes, bytes(&branches));
        assert_eq!(
            written.page,
            FramedPage {
                branches,
                positions: StateTableRowPositions::Sequences(vec![4, 9, 1]),
                reached: StateTableReach::End,
                branch_failures: Vec::new(),
            }
        );
    }

    #[test]
    fn a_row_without_a_branch_is_its_columns_alone() {
        let page = page_of(vec![(None, &[4, 9])]);
        let written = write(&unparametrized(), page, StateTableReach::End, &UNBOUNDED)
            .assured("the page follows its table");
        let row = |number| row(|cells| cells.push_i64(number));
        assert_eq!(
            written.page.branches,
            vec![FramedBranch {
                key: None,
                rank: CopyRank::Claimed { unit: SOURCE.unit },
                first_row: 0,
                frames: vec![row(4), row(9)],
            }]
        );
    }

    #[test]
    fn a_page_is_written_up_to_the_last_row_that_fits() {
        let rows: [(&str, &[i64]); 3] = [("acme", &[4, 9]), ("beta", &[]), ("cobalt", &[1, 2])];
        let within = |bytes| {
            let bounds = PageBounds { bytes, ..UNBOUNDED };
            write(&parametrized(), page(&rows), StateTableReach::End, &bounds)
        };
        let endings = [
            (vec![branch("acme", 0, &[4])], through("acme", 4)),
            // The branch without a row lies in front of the row that does not fit.
            (
                vec![branch("acme", 0, &[4, 9]), branch("beta", 2, &[])],
                all_of("beta"),
            ),
            (
                vec![
                    branch("acme", 0, &[4, 9]),
                    branch("beta", 2, &[]),
                    branch("cobalt", 2, &[1]),
                ],
                through("cobalt", 1),
            ),
        ];
        for (branches, end) in endings {
            let taken = bytes(&branches);
            // The page ends in the same place when a part of the next row would still fit.
            for spare in [0, 1] {
                let written = within(taken + spare).assured("the first row fits");
                assert_eq!(written.bytes, taken);
                assert_eq!(written.page.branches, branches);
                assert_eq!(written.page.reached, StateTableReach::Branch(end.clone()));
            }
        }

        let too_little = bytes(&[branch("acme", 0, &[4])]) - 1;
        let refusal = within(too_little)
            .err()
            .assured("no row fits, and the page has come past nothing");
        assert_eq!(*refusal.current_context(), PageWriteError::TooLarge);
    }

    #[test]
    fn a_branch_without_a_row_is_behind_a_page_that_no_row_fits() {
        let bounds = PageBounds {
            bytes: 0,
            ..UNBOUNDED
        };
        let page = page(&[("acme", &[]), ("beta", &[1])]);
        let written = write(&parametrized(), page, StateTableReach::End, &bounds)
            .assured("the page has come past its first branch");
        assert_eq!(written.bytes, 0);
        assert_eq!(written.page.branches, vec![branch("acme", 0, &[])]);
        assert_eq!(
            written.page.reached,
            StateTableReach::Branch(all_of("acme"))
        );
    }

    #[test]
    fn a_row_beyond_one_frame_is_refused() {
        let table = FrameLayout {
            limits: SessionLimits::OPENING,
            ..parametrized()
        };
        let short = page(&[("acme", &[1])]);
        write(&table, short, StateTableReach::End, &UNBOUNDED).assured("a short row is one frame");
        let long = "a".repeat(SessionLimits::OPENING.transfer_bytes());
        let long = page(&[(long.as_str(), &[1])]);
        assert_refused(&table, long, PageWriteError::Row);
    }

    /// A page a unit answered with, and what it was asked for.
    struct Answer {
        /// What there is to say about the page.
        case: &'static str,
        page: StateTablePage,
        bounds: PageBounds,
        reached: StateTableReach,
    }

    impl Answer {
        /// A page of one row for each of `tenants`, which is the whole table.
        fn whole(case: &'static str, tenants: &[&str]) -> Self {
            let branches = tenants.iter().map(|tenant| (Some(key(tenant)), &[1][..]));
            Self {
                case,
                page: page_of(branches.collect()),
                bounds: UNBOUNDED,
                reached: StateTableReach::End,
            }
        }

        /// The page of a read that goes on after `position`.
        fn after(self, position: StateTableBranchPosition) -> Self {
            let bounds = PageBounds {
                after: Some(position),
                ..self.bounds
            };
            Self { bounds, ..self }
        }

        /// The page of a read that goes no further than the branch of `tenant`.
        fn until(self, tenant: &str) -> Self {
            let bounds = PageBounds {
                until: place(tenant),
                ..self.bounds
            };
            Self { bounds, ..self }
        }

        /// The page of a table that goes on behind `position`.
        fn reaching(self, position: StateTableBranchPosition) -> Self {
            Self {
                reached: StateTableReach::Branch(position),
                ..self
            }
        }

        fn written(self) -> WriteResult<WrittenPage> {
            write(&parametrized(), self.page, self.reached, &self.bounds)
        }
    }

    #[test]
    fn a_page_goes_on_in_key_order_from_where_it_was_asked_to() {
        let both = ["acme", "beta"];
        let in_order = [
            Answer::whole("after a part of its first branch", &both).after(through("acme", 0)),
            Answer::whole("after a branch in front of it", &both).after(all_of("aardvark")),
            Answer::whole("up to its last branch", &both).until("beta"),
            Answer::whole("as far as its last row", &both).reaching(through("beta", 1)),
            Answer::whole("further than its last row", &both).reaching(all_of("cobalt")),
        ];
        for answer in in_order {
            let case = answer.case;
            let reached = answer.reached.clone();
            let written = answer.written().assured(case);
            assert_eq!(written.page.branches.len(), both.len(), "a page {case}");
            assert_eq!(written.page.reached, reached, "a page {case}");
        }

        let disorder = [
            Answer::whole("whose keys turn back", &["beta", "acme"]),
            Answer::whole("with one branch twice", &["acme", "acme"]),
            Answer::whole("with a branch the read has all of", &both).after(all_of("acme")),
            Answer::whole("from before its position", &both).after(through("beta", 0)),
            Answer::whole("with a row the read has", &both).after(through("acme", 1)),
            Answer::whole("beyond the last branch it may read", &both).until("acme"),
            Answer::whole("less far than its last branch", &both).reaching(all_of("acme")),
            Answer::whole("less far than its last row", &both).reaching(through("beta", 0)),
            Answer::whole("as far as a row of another kind", &both).reaching(
                StateTableBranchPosition {
                    branch: place("beta"),
                    rows: StateTableBranchRows::Through(StateTableRowPosition::HeldRecord(1)),
                },
            ),
        ];
        for answer in disorder {
            let case = answer.case;
            let refusal = answer.written().err().assured(case);
            assert_eq!(
                *refusal.current_context(),
                PageWriteError::Order,
                "a page {case}"
            );
        }
    }

    #[test]
    fn a_page_that_does_not_follow_its_table_is_refused() {
        let numbered = BranchKey::from_fields([(name("tenant"), RuntimeValue::I64(4))])
            .assured("one number forms a branch key");
        let keys = [
            (parametrized(), Some(numbered)),
            (parametrized(), None),
            (unparametrized(), Some(key("acme"))),
        ];
        for (table, branch) in keys {
            assert_refused(&table, page_of(vec![(branch, &[1])]), PageWriteError::Key);
        }

        let mut fewer = page(&[("acme", &[1, 2])]);
        fewer.batches = vec![batch(&columns(), vec![1])];
        let mut more = page(&[("acme", &[1, 2])]);
        more.batches.push(batch(&columns(), vec![3]));
        let mut other = page(&[("acme", &[1])]);
        other.batches = vec![batch(&[field("throughput", ParseAsType::I64)], vec![1])];
        for page in [fewer, more, other] {
            assert_refused(&parametrized(), page, PageWriteError::Columns);
        }
    }

    #[test]
    fn the_rows_of_a_page_may_arrive_in_several_batches() {
        let mut split = page(&[("acme", &[4, 9]), ("beta", &[1])]);
        split.batches = vec![
            batch(&columns(), vec![4]),
            batch(&columns(), Vec::new()),
            batch(&columns(), vec![9, 1]),
        ];
        let written = write(&parametrized(), split, StateTableReach::End, &UNBOUNDED)
            .assured("the page follows its table");
        assert_eq!(
            written.page.branches,
            vec![branch("acme", 0, &[4, 9]), branch("beta", 2, &[1])]
        );
    }

    #[test]
    fn a_copy_counts_by_where_its_key_says_it_began() {
        let four = ResolvedParametrizerPartitions::Inherited(nonzero!(4_u16));
        let first = PartitionEpochNumber::FIRST;
        let second = first.next();
        let moving_to = |current| FrameLayout {
            partitions: TablePartitions::Moving {
                epoch: second,
                previous: four,
                current,
                running: true,
            },
            ..parametrized()
        };
        let from = |tenant, partition, epoch| {
            let origin = InheritedPartitionOrigin {
                partition: ExternalPartition::new(partition),
                epoch,
                unit: SOURCE.unit,
            };
            let key = BranchKey::from_inherited_fields(key_values(tenant), origin);
            Some(key.assured("two texts form a branch key"))
        };
        let rows: &[i64] = &[];
        let ranks = |table: &FrameLayout| {
            let page = page_of(vec![
                (from("acme", 11, first), rows),
                (from("beta", 7, first), rows),
                (from("cobalt", 11, second), rows),
            ]);
            let written = write(table, page, StateTableReach::End, &UNBOUNDED)
                .assured("the page follows its table");
            let ranks = written.page.branches.iter().map(|branch| branch.rank);
            ranks.collect::<Vec<_>>()
        };
        let waiting = |epoch, belongs| CopyRank::Waiting { epoch, belongs };
        // Eight partitions leave the external partition 11 in unit 3 and move 7 to unit 7.
        let eight = ResolvedParametrizerPartitions::Inherited(nonzero!(8_u16));
        assert_eq!(
            ranks(&moving_to(eight)),
            vec![
                waiting(Some(first), Some(SOURCE.unit)),
                waiting(Some(first), None),
                waiting(Some(second), Some(SOURCE.unit)),
            ]
        );
        // A parametrizer that takes the keys over places them by their own values.
        let direct = ResolvedParametrizerPartitions::Direct(nonzero!(8_u16));
        let mut placed = Vec::new();
        for tenant in ["acme", "beta", "cobalt"] {
            let seed = from(tenant, 11, first)
                .assured("a key was just formed")
                .partition_seed();
            placed.push(waiting(
                None,
                (direct.unit_of(seed) == SOURCE.unit).then_some(SOURCE.unit),
            ));
        }
        assert_eq!(ranks(&moving_to(direct)), placed);
    }
}
