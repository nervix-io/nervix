//! Typed Arrow sections for selected keys, window rows and branch metadata.
//!
//! Layer: data plane.
//! - **Owns.** Typed Arrow sections for selected keys, window rows and branch metadata.
//! - **Depends on.** Published processor snapshots, typed execution plans and bulk admission.
//! - **Must not know.** Models, Plexus, sessions or presentation formats.

use super::*;

impl PublishedPage {
    pub(super) fn sections(
        &self,
        plan: &ReadPlan,
        table: Option<ProcessorStateSection>,
        cancellation: &Cancellation,
    ) -> ReadResult<Vec<ProcessorStateSectionColumns>> {
        cancellation
            .check()
            .change_context(ProcessorStatePageError::Admission)?;
        match plan {
            ReadPlan::Keys { fields, .. } => {
                let mut payload = Vec::with_capacity(fields.len());
                if !self.keys.is_empty() {
                    for (column, field) in fields.iter().enumerate() {
                        cancellation
                            .check()
                            .change_context(ProcessorStatePageError::Admission)?;
                        if self
                            .keys
                            .iter()
                            .any(|row| row.key.parts().len() != fields.len())
                        {
                            return Err(Report::new(ProcessorStatePageError::Columns));
                        }
                        payload.push(
                            named_key_column(
                                field.data_type(),
                                self.keys.iter().map(|row| &row.key.parts()[column]),
                                self.keys.len(),
                            )
                            .change_context(ProcessorStatePageError::Columns)?,
                        );
                    }
                }
                Ok(vec![ProcessorStateSectionColumns {
                    section: ProcessorStateSection::Keys,
                    rows: self.counts.rows,
                    payload,
                    appended: vec![timestamp_column(self.keys.iter().map(|row| row.seen_at))],
                    key_fields: fields.clone(),
                }])
            }
            ReadPlan::Window { arguments, .. } => match table {
                Some(ProcessorStateSection::Rows) => Ok(vec![self.window_rows_section(arguments)?]),
                Some(ProcessorStateSection::Header) => {
                    Ok(vec![header_columns(&self.headers, self.counts.rows)])
                }
                Some(ProcessorStateSection::Accumulators) => {
                    Ok(vec![structure_columns(&self.structures, self.counts.rows)?])
                }
                None => Ok(vec![
                    self.window_rows_section(arguments)?,
                    header_columns(
                        &self.headers,
                        u64::try_from(self.headers.len())
                            .assured("a bounded header count fits u64"),
                    ),
                    structure_columns(
                        &self.structures,
                        u64::try_from(self.structures.len())
                            .assured("bounded structure counts fit u64"),
                    )?,
                ]),
                Some(_) => Err(Report::new(ProcessorStatePageError::Columns)),
            },
        }
    }

    fn window_rows_section(
        &self,
        arguments: &StdArc<ArrowSchema>,
    ) -> ReadResult<ProcessorStateSectionColumns> {
        let payload = payload_columns(self.windows.iter().map(|row| &row.entry.record))?;
        let mut appended: Vec<arrow_array::ArrayRef> = vec![
            StdArc::new(arrow_array::UInt64Array::from_iter_values(
                self.windows.iter().map(|row| row.entry.sequence),
            )),
            timestamp_column(self.windows.iter().map(|row| row.entry.timestamp)),
        ];
        appended.extend(payload_columns(
            self.windows.iter().map(|row| &row.entry.arguments),
        )?);
        Ok(ProcessorStateSectionColumns {
            section: ProcessorStateSection::Rows,
            rows: self.counts.rows,
            payload,
            appended,
            key_fields: arguments.fields().to_vec(),
        })
    }
}

fn header_columns(rows: &[HeaderRow], total: u64) -> ProcessorStateSectionColumns {
    use arrow_array::UInt64Array;
    let payload: Vec<arrow_array::ArrayRef> = if rows.is_empty() {
        Vec::new()
    } else {
        vec![
            StdArc::new(UInt64Array::from_iter_values(
                rows.iter().map(|row| row.revision),
            )),
            StdArc::new(UInt64Array::from_iter_values(
                rows.iter().map(|row| row.rows),
            )),
            StdArc::new(UInt64Array::from_iter(rows.iter().map(|row| row.first))),
            StdArc::new(UInt64Array::from_iter_values(
                rows.iter().map(|row| row.next),
            )),
            StdArc::new(UInt64Array::from_iter(
                rows.iter().map(|row| row.incarnation),
            )),
            StdArc::new(
                TimestampNanosecondArray::from_iter(
                    rows.iter().map(|row| row.due.map(Timestamp::unix_nanos)),
                )
                .with_timezone("+00:00"),
            ),
            StdArc::new(UInt64Array::from_iter_values(
                rows.iter().map(|row| row.bytes),
            )),
        ]
    };
    ProcessorStateSectionColumns {
        section: ProcessorStateSection::Header,
        rows: total,
        payload,
        appended: Vec::new(),
        key_fields: Vec::new(),
    }
}

fn structure_columns(
    rows: &[StructureRow],
    total: u64,
) -> ReadResult<ProcessorStateSectionColumns> {
    let payload: Vec<arrow_array::ArrayRef> = if rows.is_empty() {
        Vec::new()
    } else {
        let mut bytes = 0_usize;
        for row in rows {
            bytes = bytes
                .checked_add(row.kind.as_ref().len())
                .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        }
        let mut kinds = StringBuilder::with_capacity(rows.len(), bytes);
        for row in rows {
            kinds.append_value(row.kind.as_ref());
        }
        vec![
            StdArc::new(UInt32Array::from_iter_values(
                rows.iter().map(|row| row.index),
            )),
            StdArc::new(kinds.finish()),
            StdArc::new(arrow_array::UInt64Array::from_iter_values(
                rows.iter().map(|row| row.count),
            )),
        ]
    };
    Ok(ProcessorStateSectionColumns {
        section: ProcessorStateSection::Accumulators,
        rows: total,
        payload,
        appended: Vec::new(),
        key_fields: Vec::new(),
    })
}
