//! Exact Parquet file measurement for the Iceberg emitter's declared BATCH byte limit.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Counting the bytes a projected Arrow batch writes with the same Parquet properties
//!   as the table data-file writer, including the footer.
//! - **Depends on.** Arrow batches and the Parquet writer.
//! - **Must not know.** Catalog commits, staging lifetimes, acknowledgements or graph state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::io::{self, Write};

use arrow_array::RecordBatch;
use parquet::{arrow::ArrowWriter, errors::Result, file::properties::WriterProperties};

/// A sink for the real Parquet encoding that retains only its byte count. The encoding itself may
/// buffer a row group, but measuring does not keep a second copy of its finished file in memory.
#[derive(Default)]
struct CountedBytes(u64);

impl Write for CountedBytes {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = u64::try_from(bytes.len())
            .map_err(|_| io::Error::other("Parquet write length exceeds u64"))?;
        self.0 = self
            .0
            .checked_add(written)
            .ok_or_else(|| io::Error::other("Parquet file length exceeds u64"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The complete bytes the table's default Parquet writer would write for one data file. The
/// batch has already been projected onto the current table schema, including its field IDs.
pub(super) fn measured_file_size(batch: &RecordBatch) -> Result<u64> {
    let mut writer = ArrowWriter::try_new(
        CountedBytes::default(),
        batch.schema(),
        Some(WriterProperties::builder().build()),
    )?;
    writer.write(batch)?;
    Ok(writer.into_inner()?.0)
}

#[cfg(test)]
mod tests {
    //! Layer: test harness.
    //! - **Owns.** The registered property that a staging file gives back every row staged in it,
    //!   and that the measurement is the exact size of the Parquet file those rows encode.
    //! - **Depends on.** The measurement beside it, the staging owner, Arrow, the Parquet writer,
    //!   Bolero, `tempfile` and the primitives boundary's shared pointer.
    //! - **Must not know.** Catalogs, commits, acknowledgements or the host.

    use arrow_array::{Decimal128Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use bytes::Bytes;
    use nervix_primitives::sync::StdArc;
    use parquet::{
        arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
        file::properties::WriterProperties,
    };

    use super::{super::staging, measured_file_size};

    /// A staging file preserves every mapped row staged in it, and the Parquet measurement is the
    /// exact size of the file that will be emitted after loading those rows back.
    #[test]
    fn bolero_staged_iceberg_file_encoding_round_trips_and_measures_exactly() {
        let rows = bolero::generator::produce_with::<Vec<Vec<u8>>>().len(1_usize..=8);
        bolero::check!()
            .with_iterations(256)
            .with_max_len(512)
            .with_generator(rows)
            .for_each(|values| {
                let schema = StdArc::new(Schema::new(vec![
                    Field::new("user_id", DataType::Int64, false),
                    Field::new("action", DataType::Utf8, false),
                    Field::new("amount", DataType::Decimal128(38, 2), true),
                ]));
                let ids = (0..values.len())
                    .map(|id| i64::try_from(id).expect("at most eight generated rows"))
                    .collect::<Vec<_>>();
                let actions = values
                    .iter()
                    .map(|value| String::from_utf8_lossy(value).into_owned())
                    .collect::<Vec<_>>();
                let mut amounts = Vec::with_capacity(values.len());
                for value in values {
                    if value.is_empty() {
                        amounts.push(None);
                        continue;
                    }
                    let mut bytes = [0; 16];
                    let prefix = value.get(..bytes.len()).unwrap_or(value);
                    bytes[..prefix.len()].copy_from_slice(prefix);
                    amounts.push(Some(i128::from_le_bytes(bytes) % 10_i128.pow(38)));
                }
                let decimals = Decimal128Array::from(amounts.clone())
                    .with_precision_and_scale(38, 2)
                    .expect("every generated value fits the Iceberg decimal");
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        StdArc::new(Int64Array::from(ids)),
                        StdArc::new(StringArray::from(actions)),
                        StdArc::new(decimals),
                    ],
                )
                .expect("generated rows match their staged schema");

                let directory = tempfile::tempdir().expect("the staging directory is created");
                let path = directory.path().join("staging-1.arrow");
                let schema_end =
                    staging::create(&path, &schema).expect("the staging file is created");
                let appended = staging::append(
                    &path,
                    schema_end,
                    &schema,
                    std::slice::from_ref(&batch),
                    || Ok(()),
                )
                .expect("generated rows are appended to the staging file");
                let loaded =
                    staging::read_span(&path, schema_end, appended.ranges[0].clone(), 1, &schema)
                        .expect("the staged batch reads back");
                assert_eq!(loaded, vec![batch.clone()]);

                let measured = measured_file_size(&loaded[0])
                    .expect("the decoded staged rows encode as Parquet");
                let mut writer = ArrowWriter::try_new(
                    Vec::new(),
                    loaded[0].schema(),
                    Some(WriterProperties::builder().build()),
                )
                .expect("the projected schema can write a Parquet file");
                writer.write(&loaded[0]).expect("the rows write to Parquet");
                let file = writer.into_inner().expect("the footer closes");
                assert_eq!(
                    measured,
                    u64::try_from(file.len()).expect("the test file fits u64")
                );
                let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(file))
                    .expect("the written Parquet file opens");
                let minimum = amounts.iter().flatten().copied().min();
                let maximum = amounts.iter().flatten().copied().max();
                if let (Some(minimum), Some(maximum)) = (minimum, maximum) {
                    let bounds = reader
                        .metadata()
                        .row_group(0)
                        .column(2)
                        .statistics()
                        .expect("the Parquet writer emits statistics for the decimal column");
                    assert_eq!(
                        bounds.min_bytes_opt(),
                        Some(minimum.to_be_bytes().as_slice())
                    );
                    assert_eq!(
                        bounds.max_bytes_opt(),
                        Some(maximum.to_be_bytes().as_slice())
                    );
                }
                let readback = reader
                    .build()
                    .expect("the Parquet reader accepts the schema")
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .expect("the Parquet reader decodes every value");
                assert_eq!(readback, vec![batch]);
            });
    }
}
