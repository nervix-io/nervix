//! Typed subscription rows at the public client boundary.
//!
//! Layer: edges.
//!
//! - **Owns.** Binding one subscription generation to its row metadata and encoding selected
//!   Arrow rows into bounded FlatBuffers frames.
//! - **Depends on.** The runtime Arrow carrier, branch keys, the client wire codec, and vocabulary
//!   schema types.
//! - **Must not know.** Session transport, subscription lifecycle, relay scheduling, persistence,
//!   acknowledgements, or internal relay and interconnect serialization.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroUsize};

use arrow_array::RecordBatch;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_client_wire::{
    CellWriter, EncodedFrame, RowParametrization, RowSchema, ServerFrame, SessionLimits,
    SubscriptionHandle, SubscriptionOpened, SubscriptionRowsEncoder, SubscriptionType,
    WireEncodeError,
};
use nervix_models::{
    CreateSchema, DomainName, FieldName, ParametrizerName, RelayName, SchemaField, SchemaRef,
};

pub use crate::client_row::SubscriptionRowEncodingError;
use crate::{
    client_row::{ArrowRowBatch, write_runtime_value},
    runtime::{BranchKey, BranchKeyShapeError},
    runtime_schema::{RuntimeValue, RuntimeValueTypeError},
};

/// The declared branch schema needed to describe branch keys to a client.
pub struct SubscriptionBranchSchema<'a> {
    pub name: &'a ParametrizerName,
    pub schema: SchemaRef<'a>,
    pub fields: &'a [FieldName],
}

/// Builds the metadata that makes later row frames independently decodable.
pub fn subscription_row_schema(
    payload: &CreateSchema,
    parametrization: Option<SubscriptionBranchSchema<'_>>,
) -> Result<RowSchema, Report<SubscriptionRowEncodingError>> {
    let parametrization = match parametrization {
        Some(parametrization) => Some(subscription_row_parametrization(parametrization)?),
        None => None,
    };
    Ok(RowSchema {
        fields: payload.fields.clone(),
        parametrization,
    })
}

fn subscription_row_parametrization(
    branch_schema: SubscriptionBranchSchema<'_>,
) -> Result<RowParametrization, Report<SubscriptionRowEncodingError>> {
    let mut schema_fields = BTreeMap::new();
    for field in branch_schema.schema.fields {
        if schema_fields.insert(field.name.clone(), field).is_some() {
            return Err(Report::new(
                SubscriptionRowEncodingError::DuplicateBranchSchemaField {
                    field: field.name.clone(),
                },
            ));
        }
    }

    let mut selected = BTreeMap::new();
    let mut fields = Vec::with_capacity(branch_schema.fields.len());
    for name in branch_schema.fields {
        if selected.insert(name.clone(), ()).is_some() {
            return Err(Report::new(
                SubscriptionRowEncodingError::DuplicateBranchField {
                    field: name.clone(),
                },
            ));
        }
        let Some(field) = schema_fields.get(name) else {
            return Err(Report::new(
                SubscriptionRowEncodingError::MissingBranchSchemaField {
                    parametrizer: branch_schema.name.clone(),
                    field: name.clone(),
                },
            ));
        };
        fields.push((*field).clone());
    }
    match RowParametrization::new(branch_schema.name.clone(), fields) {
        Ok(parametrization) => Ok(parametrization),
        Err(error) => Err(
            error.change_context(SubscriptionRowEncodingError::EmptyBranchFields {
                parametrizer: branch_schema.name.clone(),
            }),
        ),
    }
}

/// Which rows of one Arrow batch survived per-record filtering and sampling.
#[derive(Debug, Clone, Copy)]
pub enum SubscriptionRowSelection<'a> {
    All,
    Rows(&'a [usize]),
}

impl SubscriptionRowSelection<'_> {
    fn len(self, batch_rows: usize) -> usize {
        match self {
            Self::All => batch_rows,
            Self::Rows(rows) => rows.len(),
        }
    }

    fn row(self, position: usize) -> usize {
        match self {
            Self::All => position,
            Self::Rows(rows) => rows[position],
        }
    }

    fn validate(self, batch_rows: usize) -> Result<(), Report<SubscriptionRowEncodingError>> {
        let Self::Rows(rows) = self else {
            return Ok(());
        };
        for row in rows {
            if *row >= batch_rows {
                return Err(Report::new(
                    SubscriptionRowEncodingError::SelectedRowOutOfBounds {
                        row: *row,
                        batch_rows,
                    },
                ));
            }
        }
        for pair in rows.windows(2) {
            if pair[0] >= pair[1] {
                return Err(Report::new(
                    SubscriptionRowEncodingError::SelectedRowsNotIncreasing {
                        previous: pair[0],
                        next: pair[1],
                    },
                ));
            }
        }
        Ok(())
    }
}

/// A subscription generation whose opening metadata has not yet been produced.
///
/// Consuming this value with [`Self::open`] produces the one successful-opening metadata value
/// for the generation and the encoder for its later rows. A restored subscription or a new
/// generation constructs a new opening, so metadata can repeat once for that generation without
/// appearing in each data frame.
pub struct SubscriptionRowOpening {
    subscription: SubscriptionHandle,
    schema: RowSchema,
    limits: SessionLimits,
    rows_per_frame: NonZeroUsize,
}

impl SubscriptionRowOpening {
    pub fn new(
        subscription: SubscriptionHandle,
        schema: RowSchema,
        limits: SessionLimits,
        rows_per_frame: NonZeroUsize,
    ) -> Result<Self, Report<SubscriptionRowEncodingError>> {
        if rows_per_frame.get() > limits.collection_entries() {
            return Err(Report::new(
                SubscriptionRowEncodingError::RowsPerFrameAboveCollectionLimit {
                    rows_per_frame: rows_per_frame.get(),
                    collection_entries: limits.collection_entries(),
                },
            ));
        }
        Ok(Self {
            subscription,
            schema,
            limits,
            rows_per_frame,
        })
    }

    /// Produces the metadata a successful creation queues before any frames from the returned
    /// encoder.
    pub fn open(
        self,
        domain: DomainName,
        relay: RelayName,
    ) -> (SubscriptionOpened, SubscriptionRowEncoder) {
        let metadata = SubscriptionOpened {
            subscription: self.subscription.clone(),
            domain,
            relay,
            subscription_type: SubscriptionType::Row,
            schema: self.schema.clone(),
        };
        let encoder = SubscriptionRowEncoder {
            subscription: self.subscription,
            schema: self.schema,
            limits: self.limits,
            rows_per_frame: self.rows_per_frame,
        };
        (metadata, encoder)
    }
}

/// One encoded frame of subscription rows, with the number of rows it carries.
#[derive(Debug)]
pub struct SubscriptionRowFrame {
    pub frame: EncodedFrame<ServerFrame>,
    pub rows: NonZeroUsize,
}

/// Encodes selected runtime rows for one opened subscription generation.
pub struct SubscriptionRowEncoder {
    subscription: SubscriptionHandle,
    schema: RowSchema,
    limits: SessionLimits,
    rows_per_frame: NonZeroUsize,
}

impl SubscriptionRowEncoder {
    /// Encodes the selected rows directly from `batch`'s Arrow columns.
    ///
    /// `branch_keys` has one entry per Arrow row. Rows with different concrete keys are separated
    /// into different wire batches, while adjacent selected rows with one key share frames up to
    /// the explicit row limit and the session frame-byte limit.
    pub fn encode(
        &self,
        batch: &RecordBatch,
        branch_keys: &[Option<BranchKey>],
        selection: SubscriptionRowSelection<'_>,
    ) -> Result<Vec<SubscriptionRowFrame>, Report<SubscriptionRowEncodingError>> {
        let columns = ArrowRowBatch::new(&self.schema, batch)?;
        if branch_keys.len() != batch.num_rows() {
            return Err(Report::new(
                SubscriptionRowEncodingError::BranchKeyRowCount {
                    batch_rows: batch.num_rows(),
                    branch_keys: branch_keys.len(),
                },
            ));
        }
        selection.validate(batch.num_rows())?;

        let selected_rows = selection.len(batch.num_rows());
        let mut frames = Vec::new();
        let mut position = 0;
        while position < selected_rows {
            let first_row = selection.row(position);
            let key = &branch_keys[first_row];
            let mut end = position
                .checked_add(1)
                .assured("position is below the selected row count");
            while end < selected_rows {
                let row = selection.row(end);
                if branch_keys[row] != *key {
                    break;
                }
                end = end
                    .checked_add(1)
                    .assured("end remains at most the selected row count");
            }
            let branch = ValidatedBranchKey::new(
                self.schema.parametrization.as_ref(),
                key.as_ref(),
                first_row,
            )?;
            self.encode_one_branch(&columns, &branch, selection, position, end, &mut frames)?;
            position = end;
        }
        Ok(frames)
    }

    fn encode_one_branch(
        &self,
        columns: &ArrowRowBatch<'_>,
        branch: &ValidatedBranchKey<'_>,
        selection: SubscriptionRowSelection<'_>,
        start: usize,
        end: usize,
        frames: &mut Vec<SubscriptionRowFrame>,
    ) -> Result<(), Report<SubscriptionRowEncodingError>> {
        let first_row = selection.row(start);
        let mut current = self.start_frame(branch, first_row)?;
        for position in start..end {
            let row = selection.row(position);
            if current.rows() == self.rows_per_frame.get() {
                let next = self.start_frame(branch, row)?;
                let full = std::mem::replace(&mut current, next);
                frames.push(self.finish_frame(full)?);
            }

            let result = current.push_row(|cells| columns.write_row(row, cells));
            if let Err(error) = result {
                let frame_full = matches!(
                    error.current_context(),
                    WireEncodeError::FrameTooLarge { .. }
                );
                if frame_full && current.rows() > 0 {
                    let next = self.start_frame(branch, row)?;
                    let full = std::mem::replace(&mut current, next);
                    frames.push(self.finish_frame(full)?);
                    if let Err(error) = current.push_row(|cells| columns.write_row(row, cells)) {
                        return Err(self.row_error(error, row));
                    }
                } else {
                    return Err(self.row_error(error, row));
                }
            }
        }
        if current.rows() > 0 {
            frames.push(self.finish_frame(current)?);
        }
        Ok(())
    }

    fn start_frame(
        &self,
        branch: &ValidatedBranchKey<'_>,
        row: usize,
    ) -> Result<SubscriptionRowsEncoder, Report<SubscriptionRowEncodingError>> {
        match branch {
            ValidatedBranchKey::Unparametrized => {
                SubscriptionRowsEncoder::unparametrized(self.subscription.clone(), &self.limits)
                    .change_context(SubscriptionRowEncodingError::StartFrame { row })
            }
            ValidatedBranchKey::Parametrized(cells) => SubscriptionRowsEncoder::parametrized(
                self.subscription.clone(),
                &self.limits,
                |writer| cells.write(writer),
            )
            .change_context(SubscriptionRowEncodingError::StartFrame { row }),
        }
    }

    fn finish_frame(
        &self,
        frame: SubscriptionRowsEncoder,
    ) -> Result<SubscriptionRowFrame, Report<SubscriptionRowEncodingError>> {
        let rows = NonZeroUsize::new(frame.rows())
            .verified("a frame is finished only after at least one of its rows was accepted");
        let frame = frame
            .finish()
            .change_context(SubscriptionRowEncodingError::FinishFrame)?;
        Ok(SubscriptionRowFrame { frame, rows })
    }

    fn row_error(
        &self,
        error: Report<WireEncodeError>,
        row: usize,
    ) -> Report<SubscriptionRowEncodingError> {
        if let WireEncodeError::FrameTooLarge { .. } = error.current_context() {
            return error.change_context(SubscriptionRowEncodingError::RowExceedsFrame {
                row,
                frame_bytes: self.limits.frame_bytes(),
            });
        }
        error.change_context(SubscriptionRowEncodingError::EncodeRow { row })
    }
}

enum ValidatedBranchKey<'a> {
    Unparametrized,
    Parametrized(BranchCells<'a>),
}

impl<'a> ValidatedBranchKey<'a> {
    fn new(
        schema: Option<&'a RowParametrization>,
        key: Option<&'a BranchKey>,
        row: usize,
    ) -> Result<Self, Report<SubscriptionRowEncodingError>> {
        let (schema, key) = match (schema, key) {
            (None, None) => return Ok(Self::Unparametrized),
            (None, Some(_)) => {
                return Err(Report::new(
                    SubscriptionRowEncodingError::UnexpectedBranchKey { row },
                ));
            }
            (Some(_), None) => {
                return Err(Report::new(
                    SubscriptionRowEncodingError::MissingBranchKey { row },
                ));
            }
            (Some(schema), Some(key)) => (schema, key),
        };
        if let Err(error) = key.conform_to(schema.fields()) {
            let context = match error.current_context() {
                BranchKeyShapeError::MissingField { field } => {
                    SubscriptionRowEncodingError::MissingBranchField {
                        row,
                        field: field.clone(),
                    }
                }
                BranchKeyShapeError::UndeclaredField { .. } => {
                    SubscriptionRowEncodingError::BranchFieldCount {
                        row,
                        expected: schema.fields().len(),
                        actual: key.field_count(),
                    }
                }
                BranchKeyShapeError::FieldValue {
                    field,
                    mismatch: RuntimeValueTypeError::Type { expected, actual },
                } => SubscriptionRowEncodingError::BranchFieldType {
                    row,
                    field: field.clone(),
                    expected: expected.clone(),
                    actual: *actual,
                },
                BranchKeyShapeError::FieldValue {
                    field,
                    mismatch: RuntimeValueTypeError::ArrayLength { expected, actual },
                } => SubscriptionRowEncodingError::BranchArrayLength {
                    row,
                    field: field.clone(),
                    expected: *expected,
                    actual: *actual,
                },
                BranchKeyShapeError::FieldValue {
                    field,
                    mismatch: RuntimeValueTypeError::DecimalDigits { expected, actual },
                } => SubscriptionRowEncodingError::BranchFieldDecimalDigits {
                    row,
                    field: field.clone(),
                    expected: *expected,
                    actual: *actual,
                },
            };
            return Err(error.change_context(context));
        }
        let mut cells = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let value = key
                .field_value(field.name.as_str())
                .verified("the key was checked above to hold every field of its branch schema");
            cells.push(BranchCell { field, value });
        }
        Ok(Self::Parametrized(BranchCells { cells }))
    }
}

struct BranchCells<'a> {
    cells: Vec<BranchCell<'a>>,
}

impl BranchCells<'_> {
    fn write(&self, writer: &mut CellWriter<'_, 'static>) -> Result<(), Report<WireEncodeError>> {
        for cell in &self.cells {
            if cell.field.sensitive {
                writer.push_redacted()?;
            } else {
                write_runtime_value(cell.value, writer)?;
            }
        }
        Ok(())
    }
}

struct BranchCell<'a> {
    field: &'a SchemaField,
    value: &'a RuntimeValue,
}

/// A reproducible typed Row encoding workload for measuring its CPU, allocations and wire bytes.
#[cfg(feature = "benchmarks")]
pub mod benchmark {
    use arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
    use meticulous::ResultExt as _;
    use nervix_client_wire::{EncodedFrame, RowParametrization, ServerFrame};
    use nervix_models::{ParseAsType, SubscriptionName};
    use nervix_primitives::sync::StdArc;

    use super::*;
    use crate::runtime_schema::RuntimeRecordBatch;

    /// The session host's row count cap for one frame at its default settings.
    fn host_rows_per_frame() -> usize {
        let rows = nervix_models::SessionCapabilities::default().subscription_rows_per_frame();
        usize::try_from(rows.get())
            .assured("the session class validates the subscription row count as a native count")
    }

    /// Fixed Arrow input for the typed Row encoding measurement.
    pub struct SubscriptionRowBenchmark {
        batch: RuntimeRecordBatch,
        keys: Vec<Option<BranchKey>>,
        encoder: SubscriptionRowEncoder,
    }

    impl SubscriptionRowBenchmark {
        /// Builds the task 01 subscription workload with alternating branches.
        pub fn new(rows: NonZeroUsize, detail_bytes: NonZeroUsize) -> Self {
            Self::build(rows, detail_bytes, true, false)
        }

        /// Builds a large batch of one branch so the frame's row limit is exercised.
        pub fn batched(rows: NonZeroUsize, detail_bytes: NonZeroUsize) -> Self {
            Self::build(rows, detail_bytes, false, false)
        }

        /// Builds a wide batch with strings, binary, nulls and redacted values.
        pub fn wide(rows: NonZeroUsize, detail_bytes: NonZeroUsize) -> Self {
            Self::build(rows, detail_bytes, false, true)
        }

        fn build(
            rows: NonZeroUsize,
            detail_bytes: NonZeroUsize,
            alternate_branches: bool,
            wide: bool,
        ) -> Self {
            let detail = "x".repeat(detail_bytes.get());
            let tenants = StringArray::from_iter_values((0..rows.get()).map(|index| {
                if !alternate_branches || index.is_multiple_of(2) {
                    "acme"
                } else {
                    "beta"
                }
            }));
            let sequence = (0..rows.get())
                .map(|index| i64::try_from(index).assured("the in-memory row index fits i64"))
                .collect::<Int64Array>();
            let details =
                StringArray::from_iter_values(std::iter::repeat_n(detail.as_str(), rows.get()));
            let mut arrow_fields = vec![
                ArrowField::new("tenant", ArrowDataType::Utf8, false),
                ArrowField::new("sequence", ArrowDataType::Int64, false),
                ArrowField::new("detail", ArrowDataType::Utf8, false),
            ];
            let mut columns: Vec<ArrayRef> = vec![
                StdArc::new(tenants),
                StdArc::new(sequence),
                StdArc::new(details),
            ];
            let mut payload_fields = vec![
                SchemaField {
                    name: named("tenant"),
                    ty: ParseAsType::String,
                    optional: false,
                    sensitive: false,
                },
                SchemaField {
                    name: named("sequence"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                },
                SchemaField {
                    name: named("detail"),
                    ty: ParseAsType::String,
                    optional: false,
                    sensitive: false,
                },
            ];
            if wide {
                for group in 0..4 {
                    let text_name = format!("text_{group}");
                    arrow_fields.push(ArrowField::new(
                        text_name.clone(),
                        ArrowDataType::Utf8,
                        false,
                    ));
                    columns.push(StdArc::new(StringArray::from_iter_values(
                        std::iter::repeat_n(detail.as_str(), rows.get()),
                    )));
                    payload_fields.push(SchemaField {
                        name: named(&text_name),
                        ty: ParseAsType::String,
                        optional: false,
                        sensitive: false,
                    });

                    let bytes_name = format!("bytes_{group}");
                    arrow_fields.push(ArrowField::new(
                        bytes_name.clone(),
                        ArrowDataType::Binary,
                        false,
                    ));
                    columns.push(StdArc::new(BinaryArray::from_iter_values(
                        std::iter::repeat_n(detail.as_bytes(), rows.get()),
                    )));
                    payload_fields.push(SchemaField {
                        name: named(&bytes_name),
                        ty: ParseAsType::Bytes,
                        optional: false,
                        sensitive: false,
                    });

                    let nullable_name = format!("nullable_{group}");
                    arrow_fields.push(ArrowField::new(
                        nullable_name.clone(),
                        ArrowDataType::Utf8,
                        true,
                    ));
                    columns.push(StdArc::new(StringArray::from_iter((0..rows.get()).map(
                        |index| {
                            if index.is_multiple_of(2) {
                                Some(detail.as_str())
                            } else {
                                None
                            }
                        },
                    ))));
                    payload_fields.push(SchemaField {
                        name: named(&nullable_name),
                        ty: ParseAsType::String,
                        optional: true,
                        sensitive: false,
                    });

                    let sensitive_name = format!("sensitive_{group}");
                    arrow_fields.push(ArrowField::new(
                        sensitive_name.clone(),
                        ArrowDataType::Utf8,
                        false,
                    ));
                    columns.push(StdArc::new(StringArray::from_iter_values(
                        std::iter::repeat_n(detail.as_str(), rows.get()),
                    )));
                    payload_fields.push(SchemaField {
                        name: named(&sensitive_name),
                        ty: ParseAsType::String,
                        optional: false,
                        sensitive: true,
                    });
                }
            }
            let arrow_schema = StdArc::new(ArrowSchema::new(arrow_fields));
            let record_batch = RecordBatch::try_new(StdArc::clone(&arrow_schema), columns)
                .assured("the benchmark columns follow the fixed Arrow schema");
            let batch = RuntimeRecordBatch::from_record_batch(arrow_schema, record_batch)
                .assured("the benchmark wrapper receives its exact Arrow schema");

            let tenant: FieldName = named("tenant");
            let parametrization = RowParametrization::new(
                named("by_tenant"),
                vec![SchemaField {
                    name: tenant.clone(),
                    ty: ParseAsType::String,
                    optional: false,
                    sensitive: false,
                }],
            )
            .assured("the benchmark parametrization has one field");
            let schema = RowSchema {
                fields: payload_fields,
                parametrization: Some(parametrization),
            };
            let acme = BranchKey::from_fields([(
                tenant.clone(),
                RuntimeValue::String("acme".to_string()),
            )])
            .assured("the benchmark branch key is nonempty");
            let beta = BranchKey::from_fields([(tenant, RuntimeValue::String("beta".to_string()))])
                .assured("the benchmark branch key is nonempty");
            let keys = (0..rows.get())
                .map(|index| {
                    if !alternate_branches || index.is_multiple_of(2) {
                        Some(acme.clone())
                    } else {
                        Some(beta.clone())
                    }
                })
                .collect();
            let opening = SubscriptionRowOpening::new(
                SubscriptionHandle {
                    name: named::<SubscriptionName>("baseline"),
                    generation: std::num::NonZeroU64::new(1)
                        .assured("the benchmark generation is nonzero"),
                },
                schema,
                SessionLimits::DEFAULT,
                NonZeroUsize::new(rows.get().min(host_rows_per_frame()))
                    .assured("every benchmark batch has at least one row"),
            )
            .assured("the benchmark row count fits the default collection limit");
            let (_, encoder) = opening.open(named("baseline"), named("events"));
            Self {
                batch,
                keys,
                encoder,
            }
        }

        /// Encodes the whole Arrow batch through the typed Row path.
        pub fn encode_typed_rows(&self) -> Vec<EncodedFrame<ServerFrame>> {
            self.encoder
                .encode(
                    self.batch.batch(),
                    &self.keys,
                    SubscriptionRowSelection::All,
                )
                .assured("the fixed benchmark rows encode")
                .into_iter()
                .map(|frame| frame.frame)
                .collect()
        }

        /// Encodes strictly increasing selected row indices from the same Arrow batch.
        pub fn encode_selected_rows(&self, selected: &[usize]) -> Vec<EncodedFrame<ServerFrame>> {
            self.encoder
                .encode(
                    self.batch.batch(),
                    &self.keys,
                    SubscriptionRowSelection::Rows(selected),
                )
                .assured("the fixed selected benchmark rows encode")
                .into_iter()
                .map(|frame| frame.frame)
                .collect()
        }

        /// The schema the benchmark's Row frames must conform to.
        pub fn schema(&self) -> &RowSchema {
            &self.encoder.schema
        }

        /// The host's configured row cap used by this benchmark fixture.
        pub fn rows_per_frame(&self) -> usize {
            self.encoder.rows_per_frame.get()
        }
    }

    fn named<N>(raw: &str) -> N
    where
        N: TryFrom<String>,
        N::Error: std::fmt::Debug,
    {
        N::try_from(raw.to_string()).assured("the fixed benchmark identifier is valid")
    }

    #[cfg(test)]
    mod tests {
        use nervix_client_wire::{CellView, ServerEvent, ServerMessage, VerifiedFrame};

        use super::*;

        #[test]
        fn wide_and_selected_workloads_keep_exact_row_semantics() {
            let rows = NonZeroUsize::new(100).assured("the benchmark row count is nonzero");
            let detail_bytes =
                NonZeroUsize::new(16).assured("the benchmark detail width is nonzero");
            let benchmark = SubscriptionRowBenchmark::wide(rows, detail_bytes);
            let selected = (0..rows.get()).step_by(3).collect::<Vec<_>>();
            let frames = benchmark.encode_selected_rows(&selected);
            let mut received = 0;
            for frame in frames {
                let verified = VerifiedFrame::verify(frame.into_bytes(), &SessionLimits::DEFAULT)
                    .assured("the benchmark encodes valid frames");
                let ServerMessage::Event(ServerEvent::SubscriptionRows(rows)) =
                    ServerMessage::decode(&verified).assured("the benchmark frame decodes")
                else {
                    panic!("the benchmark encodes subscription rows");
                };
                let batch = rows.batch();
                batch
                    .conform(benchmark.schema())
                    .assured("the benchmark rows follow their schema");
                let first = batch.row(0).assured("the benchmark frame has a row");
                assert!(matches!(first.get(4), Some(CellView::Bytes(value)) if value.len() == 16));
                assert!(matches!(first.get(5), Some(CellView::String(value)) if value.len() == 16));
                assert!(matches!(first.get(6), Some(CellView::Redacted)));
                if let Some(second) = batch.row(1) {
                    assert!(matches!(second.get(5), Some(CellView::Null)));
                }
                received += batch.len();
            }
            assert_eq!(received, selected.len());

            let batched = SubscriptionRowBenchmark::batched(rows, detail_bytes);
            assert_eq!(batched.encode_typed_rows().len(), 1);
            let larger = SubscriptionRowBenchmark::batched(
                NonZeroUsize::new(1_000).assured("the benchmark row count is nonzero"),
                detail_bytes,
            );
            assert_eq!(larger.rows_per_frame(), 256);
            assert_eq!(larger.encode_typed_rows().len(), 4);
        }

        #[test]
        fn reports_typed_row_allocation_evidence() {
            let rows = NonZeroUsize::new(100).assured("the evidence row count is nonzero");
            let detail_bytes =
                NonZeroUsize::new(1_024).assured("the evidence detail width is nonzero");
            let benchmark = SubscriptionRowBenchmark::new(rows, detail_bytes);

            let (typed_allocations, typed) =
                alloc_count::alloc_count!({ benchmark.encode_typed_rows() });
            let typed_calls = typed_allocations
                .alloc_calls
                .checked_add(typed_allocations.realloc_calls)
                .assured("allocation statistics fit usize");
            let typed_requested_bytes = typed_allocations
                .bytes_allocated
                .checked_add(typed_allocations.bytes_reallocated)
                .assured("allocation byte statistics fit usize");
            let typed_bytes = typed.iter().fold(0_usize, |total, frame| {
                total
                    .checked_add(frame.bytes().len())
                    .assured("the evidence output is bounded by in-memory frame vectors")
            });

            eprintln!(
                "subscription_row_allocations typed_calls={typed_calls} \
                 typed_requested_bytes={typed_requested_bytes} typed_wire_bytes={typed_bytes}",
            );
            assert!(typed_calls > 0);
            assert!(typed_requested_bytes > 0);
            assert!(typed_bytes > 0);
        }
    }
}

#[cfg(test)]
mod properties;

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU32, NonZeroUsize};

    use arrow_array::{Array, ArrayRef, BinaryArray, FixedSizeListArray, Int64Array, RecordBatch};
    use arrow_buffer::NullBuffer;
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_client_wire::{
        CellView, ServerEvent, ServerMessage, SessionLimitSettings, SessionLimits,
        SubscriptionHandle, SubscriptionType,
    };
    use nervix_models::{
        CreateSchema, DomainName, FieldName, ParametrizerName, ParseAsType, RelayName, SchemaField,
        Timestamp,
    };
    use nervix_primitives::sync::StdArc;

    use super::{
        SubscriptionBranchSchema, SubscriptionRowEncoder, SubscriptionRowEncodingError,
        SubscriptionRowFrame, SubscriptionRowOpening, SubscriptionRowSelection,
        subscription_row_schema,
    };
    use crate::{
        runtime::BranchKey,
        runtime_schema::{RuntimeRecordBatch, RuntimeValue, RuntimeValueKind, compile_schema},
    };

    fn named<N>(raw: &str) -> N
    where
        N: TryFrom<String>,
        N::Error: std::fmt::Debug,
    {
        N::try_from(raw.to_string()).assured("the test identifier is valid")
    }

    fn field(name: &str, ty: ParseAsType, optional: bool, sensitive: bool) -> SchemaField {
        SchemaField {
            name: named(name),
            ty,
            optional,
            sensitive,
        }
    }

    fn payload_schema() -> CreateSchema {
        CreateSchema {
            labels: Default::default(),
            name: named("events"),
            fields: vec![
                field("sequence", ParseAsType::I64, false, false),
                field("detail", ParseAsType::String, true, false),
                field("secret", ParseAsType::String, false, true),
                field(
                    "bytes",
                    ParseAsType::Vec {
                        element: Box::new(ParseAsType::U8),
                    },
                    false,
                    false,
                ),
                field("at", ParseAsType::Datetime, false, false),
                field("ratio", ParseAsType::F32, false, false),
            ],
        }
    }

    fn branch_schema() -> CreateSchema {
        CreateSchema {
            labels: Default::default(),
            name: named("tenant_key"),
            fields: vec![
                field("tenant", ParseAsType::String, false, false),
                field("shard", ParseAsType::U16, false, false),
                field("credential", ParseAsType::String, false, true),
            ],
        }
    }

    fn handle(generation: u64) -> SubscriptionHandle {
        SubscriptionHandle {
            name: named("live"),
            generation: std::num::NonZeroU64::new(generation)
                .assured("the test generation is nonzero"),
        }
    }

    fn opening(
        schema: nervix_client_wire::RowSchema,
        rows_per_frame: usize,
    ) -> SubscriptionRowOpening {
        SubscriptionRowOpening::new(
            handle(7),
            schema,
            SessionLimits::DEFAULT,
            NonZeroUsize::new(rows_per_frame).assured("the test row limit is nonzero"),
        )
        .assured("the test row limit fits the session collection limit")
    }

    fn open(
        schema: nervix_client_wire::RowSchema,
        rows_per_frame: usize,
    ) -> (
        nervix_client_wire::SubscriptionOpened,
        SubscriptionRowEncoder,
    ) {
        opening(schema, rows_per_frame).open(named("tenant"), named("events"))
    }

    fn rows_from_frame(frame: SubscriptionRowFrame) -> nervix_client_wire::SubscriptionRows {
        rows_from_frame_under(frame, &SessionLimits::DEFAULT)
    }

    /// Decodes an encoded frame, checking that it carries as many rows as the encoder reported.
    fn rows_from_frame_under(
        frame: SubscriptionRowFrame,
        limits: &SessionLimits,
    ) -> nervix_client_wire::SubscriptionRows {
        let SubscriptionRowFrame {
            frame,
            rows: reported_rows,
        } = frame;
        let frame = frame
            .verify(limits)
            .assured("the encoder emits a verified frame");
        let ServerMessage::Event(ServerEvent::SubscriptionRows(rows)) =
            ServerMessage::decode(&frame).assured("the encoded frame decodes")
        else {
            panic!("the encoder emitted a non-row event");
        };
        assert_eq!(rows.batch().len(), reported_rows.get());
        rows
    }

    fn size(value: usize) -> NonZeroUsize {
        NonZeroUsize::new(value).assured("the test limit is nonzero")
    }

    #[test]
    fn fixed_arrays_encode_null_containers_with_masked_children() {
        let scalar: ArrayRef = StdArc::new(Int64Array::from(vec![
            Some(0),
            Some(1),
            Some(2),
            Some(3),
            None,
            None,
            Some(4),
            Some(5),
        ]));
        let validity = NullBuffer::from(vec![true, true, false, true]);
        let inner = FixedSizeListArray::try_new(
            StdArc::new(ArrowField::new("item", ArrowDataType::Int64, false)),
            2,
            scalar,
            Some(validity.clone()),
        )
        .assured("the null inner list masks its physical null children");
        let outer = FixedSizeListArray::try_new(
            StdArc::new(ArrowField::new("item", inner.data_type().clone(), false)),
            1,
            StdArc::new(inner),
            Some(validity),
        )
        .assured("the null outer list masks its null inner list")
        .slice(1, 3);
        let batch = RecordBatch::try_new(
            StdArc::new(ArrowSchema::new(vec![ArrowField::new(
                "items",
                outer.data_type().clone(),
                true,
            )])),
            vec![StdArc::new(outer)],
        )
        .assured("the sliced nested column matches its schema");
        let payload = CreateSchema {
            labels: Default::default(),
            name: named("events"),
            fields: vec![field(
                "items",
                ParseAsType::Array {
                    element: Box::new(ParseAsType::Array {
                        element: Box::new(ParseAsType::I64),
                        len: NonZeroU32::new(2).assured("the inner width is two"),
                    }),
                    len: NonZeroU32::new(1).assured("the outer width is one"),
                },
                true,
                false,
            )],
        };
        let schema = subscription_row_schema(&payload, None)
            .assured("the payload is an unparametrized optional matrix");
        let (_, encoder) = open(schema, 8);
        let frames = encoder
            .encode(&batch, &[None, None, None], SubscriptionRowSelection::All)
            .assured("physical nulls hidden by null containers do not become list elements");
        let decoded = frames.into_iter().map(rows_from_frame).collect::<Vec<_>>();
        assert_eq!(decoded.len(), 1);
        let batch = decoded[0].batch();
        let rows = batch.rows().collect::<Vec<_>>();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1].get(0), Some(CellView::Null));
        for (row, expected) in [(&rows[0], [2, 3]), (&rows[2], [4, 5])] {
            let CellView::List(outer) = row.get(0).assured("the row has its matrix cell") else {
                panic!("the present matrix remains a list");
            };
            assert_eq!(outer.len(), 1);
            let CellView::List(inner) = outer.get(0).assured("the matrix has one inner row") else {
                panic!("the inner row remains a list");
            };
            assert_eq!(
                inner.iter().collect::<Vec<_>>(),
                expected.map(CellView::I64),
            );
        }
    }

    #[test]
    fn list_encoding_requires_a_required_element_schema() {
        let values: ArrayRef = StdArc::new(Int64Array::from(vec![1, 2]));
        let array = FixedSizeListArray::try_new(
            StdArc::new(ArrowField::new("item", ArrowDataType::Int64, true)),
            2,
            values,
            None,
        )
        .assured("Arrow can represent a nullable child schema");
        let batch = RecordBatch::try_new(
            StdArc::new(ArrowSchema::new(vec![ArrowField::new(
                "items",
                array.data_type().clone(),
                false,
            )])),
            vec![StdArc::new(array)],
        )
        .assured("the column matches its Arrow schema");
        let payload = CreateSchema {
            labels: Default::default(),
            name: named("events"),
            fields: vec![field(
                "items",
                ParseAsType::Array {
                    element: Box::new(ParseAsType::I64),
                    len: NonZeroU32::new(2).assured("the array width is two"),
                },
                false,
                false,
            )],
        };
        let schema = subscription_row_schema(&payload, None)
            .assured("the payload requires its list elements");
        let (_, encoder) = open(schema, 8);
        let error = encoder
            .encode(&batch, &[None], SubscriptionRowSelection::All)
            .expect_err("a nullable child schema cannot enter required list encoding");
        assert!(matches!(
            error.current_context(),
            SubscriptionRowEncodingError::NullableListElements { .. }
        ));
    }

    fn runtime_batch(schema: &CreateSchema) -> RuntimeRecordBatch {
        compile_schema(schema)
            .batch_from_test_rows([
                vec![
                    ("sequence".to_string(), RuntimeValue::I64(i64::MIN)),
                    (
                        "secret".to_string(),
                        RuntimeValue::String("first secret".to_string()),
                    ),
                    (
                        "bytes".to_string(),
                        RuntimeValue::Vec(vec![RuntimeValue::U8(0), RuntimeValue::U8(u8::MAX)]),
                    ),
                    (
                        "at".to_string(),
                        RuntimeValue::Datetime(
                            Timestamp::from_unix_nanos(i64::MIN)
                                .into_datetime()
                                .fixed_offset(),
                        ),
                    ),
                    ("ratio".to_string(), RuntimeValue::F32((-0.0_f32).into())),
                ],
                vec![
                    ("sequence".to_string(), RuntimeValue::I64(i64::MAX)),
                    (
                        "detail".to_string(),
                        RuntimeValue::String("present".to_string()),
                    ),
                    (
                        "secret".to_string(),
                        RuntimeValue::String("second secret".to_string()),
                    ),
                    (
                        "bytes".to_string(),
                        RuntimeValue::Vec(vec![RuntimeValue::U8(1), RuntimeValue::U8(2)]),
                    ),
                    (
                        "at".to_string(),
                        RuntimeValue::Datetime(
                            Timestamp::from_unix_nanos(i64::MAX)
                                .into_datetime()
                                .fixed_offset(),
                        ),
                    ),
                    (
                        "ratio".to_string(),
                        RuntimeValue::F32(f32::from_bits(0x7fc0_0001).into()),
                    ),
                ],
            ])
            .assured("the test rows follow their schema")
    }

    fn branch_key(tenant: &str) -> BranchKey {
        BranchKey::from_fields([
            (named("tenant"), RuntimeValue::String(tenant.to_string())),
            (named("shard"), RuntimeValue::U16(17)),
            (
                named("credential"),
                RuntimeValue::String("withheld".to_string()),
            ),
        ])
        .assured("the test branch key is nonempty")
    }

    /// A concrete key that is not a key of the announced branch fails the batch with the error
    /// naming the row and the field, before any frame is written.
    #[test]
    fn a_branch_key_of_another_shape_fails_naming_its_row_and_field() {
        let payload = payload_schema();
        let mut branch = branch_schema();
        branch.fields.push(field(
            "zone",
            ParseAsType::Array {
                element: Box::new(ParseAsType::I32),
                len: NonZeroU32::new(2).assured("the test array length is nonzero"),
            },
            false,
            false,
        ));
        let parametrizer_name: ParametrizerName = named("by_tenant");
        let branch_fields: Vec<FieldName> = ["tenant", "shard", "credential", "zone"]
            .into_iter()
            .map(named)
            .collect();
        let schema = subscription_row_schema(
            &payload,
            Some(SubscriptionBranchSchema {
                name: &parametrizer_name,
                schema: branch.definition(),
                fields: &branch_fields,
            }),
        )
        .assured("the branch fields exist");
        let (_, encoder) = open(schema, 8);
        let batch = runtime_batch(&payload);
        let refused = |fields: Vec<(&str, RuntimeValue)>| {
            let fields = fields
                .into_iter()
                .map(|(name, value)| (named::<FieldName>(name), value));
            let key = BranchKey::from_fields(fields).assured("the test branch key is nonempty");
            let keys = vec![Some(key); batch.batch().num_rows()];
            match encoder.encode(batch.batch(), &keys, SubscriptionRowSelection::All) {
                Ok(frames) => panic!("{} frames encoded a key of another shape", frames.len()),
                Err(error) => error.current_context().clone(),
            }
        };
        let tenant = || ("tenant", RuntimeValue::String("acme".to_string()));
        let shard = || ("shard", RuntimeValue::U16(17));
        let credential = || ("credential", RuntimeValue::String("withheld".to_string()));
        let zone = |elements: usize| {
            (
                "zone",
                RuntimeValue::Array(vec![RuntimeValue::I32(1); elements]),
            )
        };

        assert_eq!(
            refused(vec![tenant(), shard(), credential()]),
            SubscriptionRowEncodingError::MissingBranchField {
                row: 0,
                field: named("zone"),
            }
        );
        assert_eq!(
            refused(vec![
                tenant(),
                shard(),
                credential(),
                zone(2),
                ("region", RuntimeValue::U8(1)),
            ]),
            SubscriptionRowEncodingError::BranchFieldCount {
                row: 0,
                expected: 4,
                actual: 5,
            }
        );
        assert_eq!(
            refused(vec![
                tenant(),
                ("shard", RuntimeValue::U32(17)),
                credential(),
                zone(2),
            ]),
            SubscriptionRowEncodingError::BranchFieldType {
                row: 0,
                field: named("shard"),
                expected: ParseAsType::U16,
                actual: RuntimeValueKind::U32,
            }
        );
        assert_eq!(
            refused(vec![tenant(), shard(), credential(), zone(3)]),
            SubscriptionRowEncodingError::BranchArrayLength {
                row: 0,
                field: named("zone"),
                expected: 2,
                actual: 3,
            }
        );
    }

    #[test]
    fn opening_metadata_precedes_exact_arrow_rows_for_one_generation() {
        let payload = payload_schema();
        let branch = branch_schema();
        let parametrizer_name: ParametrizerName = named("by_tenant");
        let branch_fields: Vec<FieldName> = ["tenant", "shard", "credential"]
            .into_iter()
            .map(named)
            .collect();
        let schema = subscription_row_schema(
            &payload,
            Some(SubscriptionBranchSchema {
                name: &parametrizer_name,
                schema: branch.definition(),
                fields: &branch_fields,
            }),
        )
        .assured("the branch fields exist");
        let (opened, encoder) = open(schema.clone(), 8);

        assert_eq!(opened.subscription, handle(7));
        assert_eq!(opened.domain, named::<DomainName>("tenant"));
        assert_eq!(opened.relay, named::<RelayName>("events"));
        assert_eq!(opened.subscription_type, SubscriptionType::Row);
        assert_eq!(opened.schema, schema);

        let batch = runtime_batch(&payload);
        let key = branch_key("acme");
        let keys = vec![Some(key); batch.batch().num_rows()];
        let frames = encoder
            .encode(batch.batch(), &keys, SubscriptionRowSelection::All)
            .assured("the Arrow rows encode");
        assert_eq!(frames.len(), 1);

        let rows = rows_from_frame(frames.into_iter().next().assured("one frame was encoded"));
        assert_eq!(rows.subscription(), &handle(7));
        rows.batch()
            .conform(&opened.schema)
            .assured("encoded rows follow the announced metadata");
        let key = rows
            .batch()
            .branch_key()
            .assured("the batch is parametrized")
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(
            key,
            [
                CellView::String("acme"),
                CellView::U16(17),
                CellView::Redacted,
            ]
        );

        let first = rows
            .batch()
            .row(0)
            .assured("the first row exists")
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(first[0], CellView::I64(i64::MIN));
        assert_eq!(first[1], CellView::Null);
        assert_eq!(first[2], CellView::Redacted);
        let CellView::List(bytes) = first[3] else {
            panic!("the byte vector is a typed list");
        };
        assert_eq!(
            bytes.iter().collect::<Vec<_>>(),
            [CellView::U8(0), CellView::U8(u8::MAX)]
        );
        assert_eq!(
            first[4],
            CellView::Datetime(Timestamp::from_unix_nanos(i64::MIN))
        );
        let CellView::F32(negative_zero) = first[5] else {
            panic!("the ratio remains F32");
        };
        assert!(negative_zero.is_sign_negative());

        let second = rows
            .batch()
            .row(1)
            .assured("the second row exists")
            .iter()
            .collect::<Vec<_>>();
        let CellView::F32(nan) = second[5] else {
            panic!("the ratio remains F32");
        };
        assert_eq!(nan.to_bits(), 0x7fc0_0001);

        let encoded = rows.frame().bytes();
        assert!(
            !encoded
                .windows("sequence".len())
                .any(|window| window == b"sequence"),
            "row frames must not repeat field names"
        );
    }

    #[test]
    fn every_arrow_value_kind_keeps_its_exact_wire_type() {
        let fixed_length = NonZeroU32::new(2).assured("the fixed-list length is nonzero");
        let schema = CreateSchema {
            labels: Default::default(),
            name: named("all_types"),
            fields: vec![
                field("u8_value", ParseAsType::U8, false, false),
                field("i8_value", ParseAsType::I8, false, false),
                field("u16_value", ParseAsType::U16, false, false),
                field("i16_value", ParseAsType::I16, false, false),
                field("u32_value", ParseAsType::U32, false, false),
                field("i32_value", ParseAsType::I32, false, false),
                field("u64_value", ParseAsType::U64, false, false),
                field("i64_value", ParseAsType::I64, false, false),
                field("f32_value", ParseAsType::F32, false, false),
                field("f64_value", ParseAsType::F64, false, false),
                field("bool_value", ParseAsType::Bool, false, false),
                field("string_value", ParseAsType::String, false, false),
                field("datetime_value", ParseAsType::Datetime, false, false),
                field(
                    "array_value",
                    ParseAsType::Array {
                        element: Box::new(ParseAsType::I16),
                        len: fixed_length,
                    },
                    false,
                    false,
                ),
                field(
                    "vec_value",
                    ParseAsType::Vec {
                        element: Box::new(ParseAsType::U32),
                    },
                    false,
                    false,
                ),
            ],
        };
        let f32_bits = 0x7fc0_0021;
        let f64_bits = 0x7ff8_0000_0000_0042;
        let batch = compile_schema(&schema)
            .batch_from_test_rows([vec![
                ("u8_value".to_string(), RuntimeValue::U8(u8::MAX)),
                ("i8_value".to_string(), RuntimeValue::I8(i8::MIN)),
                ("u16_value".to_string(), RuntimeValue::U16(u16::MAX)),
                ("i16_value".to_string(), RuntimeValue::I16(i16::MIN)),
                ("u32_value".to_string(), RuntimeValue::U32(u32::MAX)),
                ("i32_value".to_string(), RuntimeValue::I32(i32::MIN)),
                ("u64_value".to_string(), RuntimeValue::U64(u64::MAX)),
                ("i64_value".to_string(), RuntimeValue::I64(i64::MIN)),
                (
                    "f32_value".to_string(),
                    RuntimeValue::F32(f32::from_bits(f32_bits).into()),
                ),
                (
                    "f64_value".to_string(),
                    RuntimeValue::F64(f64::from_bits(f64_bits).into()),
                ),
                ("bool_value".to_string(), RuntimeValue::Bool(true)),
                (
                    "string_value".to_string(),
                    RuntimeValue::String("typed".to_string()),
                ),
                (
                    "datetime_value".to_string(),
                    RuntimeValue::Datetime(
                        Timestamp::from_unix_nanos(i64::MAX)
                            .into_datetime()
                            .fixed_offset(),
                    ),
                ),
                (
                    "array_value".to_string(),
                    RuntimeValue::Array(vec![
                        RuntimeValue::I16(i16::MIN),
                        RuntimeValue::I16(i16::MAX),
                    ]),
                ),
                (
                    "vec_value".to_string(),
                    RuntimeValue::Vec(vec![RuntimeValue::U32(0), RuntimeValue::U32(u32::MAX)]),
                ),
            ]])
            .assured("the test row follows the all-types schema");
        let wire_schema = subscription_row_schema(&schema, None)
            .assured("an unparametrized schema needs no branch metadata");
        let (_, encoder) = open(wire_schema, 8);
        let frames = encoder
            .encode(batch.batch(), &[None], SubscriptionRowSelection::All)
            .assured("every supported Arrow value encodes");
        let rows = rows_from_frame(
            frames
                .into_iter()
                .next()
                .assured("one row produces one frame"),
        );
        let row = rows.batch().row(0).assured("the frame has one row");
        let values = row.iter().collect::<Vec<_>>();

        assert_eq!(values[0], CellView::U8(u8::MAX));
        assert_eq!(values[1], CellView::I8(i8::MIN));
        assert_eq!(values[2], CellView::U16(u16::MAX));
        assert_eq!(values[3], CellView::I16(i16::MIN));
        assert_eq!(values[4], CellView::U32(u32::MAX));
        assert_eq!(values[5], CellView::I32(i32::MIN));
        assert_eq!(values[6], CellView::U64(u64::MAX));
        assert_eq!(values[7], CellView::I64(i64::MIN));
        assert_eq!(values[8], CellView::F32(f32::from_bits(f32_bits)));
        assert_eq!(values[9], CellView::F64(f64::from_bits(f64_bits)));
        assert_eq!(values[10], CellView::Bool(true));
        assert_eq!(values[11], CellView::String("typed"));
        assert_eq!(
            values[12],
            CellView::Datetime(Timestamp::from_unix_nanos(i64::MAX))
        );
        let CellView::List(array) = values[13] else {
            panic!("the fixed array remains a typed list");
        };
        assert_eq!(
            array.iter().collect::<Vec<_>>(),
            [CellView::I16(i16::MIN), CellView::I16(i16::MAX)]
        );
        let CellView::List(vector) = values[14] else {
            panic!("the vector remains a typed list");
        };
        assert_eq!(
            vector.iter().collect::<Vec<_>>(),
            [CellView::U32(0), CellView::U32(u32::MAX)]
        );
    }

    #[test]
    fn selected_rows_batch_to_the_explicit_row_limit() {
        let schema = CreateSchema {
            labels: Default::default(),
            name: named("events"),
            fields: vec![field("sequence", ParseAsType::I64, false, false)],
        };
        let batch = compile_schema(&schema)
            .batch_from_test_rows(
                (0_i64..6).map(|sequence| [("sequence".to_string(), RuntimeValue::I64(sequence))]),
            )
            .assured("the test rows follow their schema");
        let wire_schema = subscription_row_schema(&schema, None)
            .assured("an unparametrized schema needs no branch metadata");
        let (_, encoder) = open(wire_schema, 2);
        let keys = vec![None; batch.batch().num_rows()];
        let selected = [0, 2, 3, 5];
        let frames = encoder
            .encode(
                batch.batch(),
                &keys,
                SubscriptionRowSelection::Rows(&selected),
            )
            .assured("the selected rows encode");

        assert_eq!(frames.len(), 2);
        let decoded = frames.into_iter().map(rows_from_frame).collect::<Vec<_>>();
        assert_eq!(decoded[0].batch().len(), 2);
        assert_eq!(decoded[1].batch().len(), 2);
        let mut values = Vec::new();
        for rows in &decoded {
            let batch = rows.batch();
            for row in batch.rows() {
                let CellView::I64(value) = row.get(0).assured("the row has one cell") else {
                    panic!("the sequence remains I64");
                };
                values.push(value);
            }
        }
        assert_eq!(values, [0, 2, 3, 5]);
    }

    #[test]
    fn encoded_rows_split_before_the_session_byte_limit() {
        let schema = CreateSchema {
            labels: Default::default(),
            name: named("events"),
            fields: vec![field("detail", ParseAsType::String, false, false)],
        };
        let batch = compile_schema(&schema)
            .batch_from_test_rows((0..20).map(|index| {
                [(
                    "detail".to_string(),
                    RuntimeValue::String(format!("{index:02}-{}", "v".repeat(97))),
                )]
            }))
            .assured("the test rows follow their schema");
        let limits = SessionLimits::try_from(SessionLimitSettings {
            frame_bytes: size(1024),
            transfer_bytes: size(1024),
            nesting_depth: size(64),
            collection_entries: size(100),
            string_bytes: size(1024),
        })
        .assured("the test limits are valid");
        let wire_schema = subscription_row_schema(&schema, None)
            .assured("an unparametrized schema needs no branch metadata");
        let (_, encoder) = SubscriptionRowOpening::new(handle(7), wire_schema, limits, size(100))
            .assured("the row limit fits the collection limit")
            .open(named("tenant"), named("events"));
        let keys = vec![None; batch.batch().num_rows()];
        let frames = encoder
            .encode(batch.batch(), &keys, SubscriptionRowSelection::All)
            .assured("the encoder splits rows before overflowing a frame");

        assert!(frames.len() > 1);
        assert!(frames.iter().all(|frame| frame.frame.bytes().len() <= 1024));
        let decoded_rows = frames
            .into_iter()
            .map(|frame| rows_from_frame_under(frame, &limits).batch().len())
            .sum::<usize>();
        assert_eq!(decoded_rows, 20);
    }

    #[test]
    fn interleaved_branches_keep_their_typed_identity_and_order() {
        let payload = CreateSchema {
            labels: Default::default(),
            name: named("events"),
            fields: vec![field("sequence", ParseAsType::I64, false, false)],
        };
        let branch = CreateSchema {
            labels: Default::default(),
            name: named("tenant_key"),
            fields: vec![field("tenant", ParseAsType::String, false, false)],
        };
        let parametrizer_name: ParametrizerName = named("by_tenant");
        let branch_fields = vec![named("tenant")];
        let wire_schema = subscription_row_schema(
            &payload,
            Some(SubscriptionBranchSchema {
                name: &parametrizer_name,
                schema: branch.definition(),
                fields: &branch_fields,
            }),
        )
        .assured("the branch field exists");
        let (_, encoder) = open(wire_schema, 8);
        let batch = compile_schema(&payload)
            .batch_from_test_rows(
                (0_i64..4).map(|sequence| [("sequence".to_string(), RuntimeValue::I64(sequence))]),
            )
            .assured("the test rows follow their schema");
        let acme =
            BranchKey::from_fields([(named("tenant"), RuntimeValue::String("acme".to_string()))])
                .assured("the branch key is nonempty");
        let beta =
            BranchKey::from_fields([(named("tenant"), RuntimeValue::String("beta".to_string()))])
                .assured("the branch key is nonempty");
        let keys = vec![
            Some(acme.clone()),
            Some(beta.clone()),
            Some(acme),
            Some(beta),
        ];

        let frames = encoder
            .encode(batch.batch(), &keys, SubscriptionRowSelection::All)
            .assured("interleaved branch rows encode");
        assert_eq!(frames.len(), 4);
        let mut identity_and_rows = Vec::new();
        for frame in frames {
            let rows = rows_from_frame(frame);
            let batch = rows.batch();
            let CellView::String(key) = batch
                .branch_key()
                .assured("every batch has a branch key")
                .get(0)
                .assured("the key has one cell")
            else {
                panic!("the branch key remains a string");
            };
            let CellView::I64(value) = batch
                .row(0)
                .assured("every batch has one row")
                .get(0)
                .assured("the row has one cell")
            else {
                panic!("the sequence remains I64");
            };
            identity_and_rows.push((key.to_string(), value));
        }
        assert_eq!(
            identity_and_rows,
            [
                ("acme".to_string(), 0),
                ("beta".to_string(), 1),
                ("acme".to_string(), 2),
                ("beta".to_string(), 3),
            ]
        );
    }

    #[test]
    fn binary_columns_encode_directly_and_sensitive_values_are_redacted() {
        let arrow_schema = StdArc::new(ArrowSchema::new(vec![
            ArrowField::new("payload", ArrowDataType::Binary, false),
            ArrowField::new("secret", ArrowDataType::Binary, false),
        ]));
        let payload: ArrayRef = StdArc::new(BinaryArray::from(vec![&[0, 255][..], &[][..]]));
        let secret: ArrayRef = StdArc::new(BinaryArray::from(vec![&[1][..], &[2][..]]));
        let record_batch = RecordBatch::try_new(arrow_schema.clone(), vec![payload, secret])
            .assured("the Arrow column follows its Arrow schema");
        let runtime_batch = RuntimeRecordBatch::from_record_batch(arrow_schema, record_batch)
            .assured("the wrapper accepts an exactly matching Arrow schema");
        let row_schema = nervix_client_wire::RowSchema {
            fields: vec![
                field("payload", ParseAsType::Bytes, false, false),
                field("secret", ParseAsType::Bytes, false, true),
            ],
            parametrization: None,
        };
        let (_, encoder) = open(row_schema.clone(), 8);
        let frames = encoder
            .encode(
                runtime_batch.batch(),
                &[None, None],
                SubscriptionRowSelection::All,
            )
            .assured("binary Arrow columns encode directly");
        let rows = rows_from_frame(
            frames
                .into_iter()
                .next()
                .assured("one frame holds two rows"),
        );
        rows.batch()
            .conform(&row_schema)
            .assured("bytes cells match their schema");
        let first = rows.batch().row(0).assured("the first row exists");
        assert_eq!(first.get(0), Some(CellView::Bytes(&[0, 255])));
        assert_eq!(first.get(1), Some(CellView::Redacted));
        let second = rows.batch().row(1).assured("the second row exists");
        assert_eq!(second.get(0), Some(CellView::Bytes(&[])));
        assert_eq!(second.get(1), Some(CellView::Redacted));
    }
}
