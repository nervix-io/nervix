//! Retained inspection ownership through the exported C ABI.

use nervix_client_core::wire::{
    CellView, StateInspection, StateInspectionCounts, StateInspectionOrigin, StateInspectionPage,
    StateInspectionRefusal, StateInspectionRejection, StateInspectionResult,
    StateInspectionSection, StateInspectionStage, StateInspectionUnit, StateRowsEncoder,
    StateTableBranchFailure, StateTableBranchFailureReason, StateTableColumn,
    StateTableColumnScope, StateTablePage,
};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeIdentity, ClusterNodeIncarnation, DomainNodeRef, FieldName,
    ModelKind, Unit,
};

use super::*;
use crate::{
    NxInspectionBranchFailureReason, NxInspectionColumnScope, nx_inspection_continuation,
    nx_inspection_counts, nx_inspection_free, nx_inspection_json, nx_inspection_rejection_detail,
    nx_inspection_row_frame, nx_inspection_schema, nx_inspection_state_memory, nx_inspection_table,
    nx_inspection_table_branch_failure, nx_inspection_table_branch_failure_count,
    nx_inspection_table_column, nx_inspection_table_row_frame, nx_inspection_table_schema,
    nx_outcome_inspection,
};

fn inspected() -> CommandOutcome {
    let limits = SessionLimits::DEFAULT;
    let mut encoder = StateRowsEncoder::unparametrized(&limits);
    encoder
        .push_row(|cells| cells.push_u64(u64::MAX))
        .assured("one exact cell fits");
    let frame = encoder.finish(&limits).assured("accepted row finishes");
    let counts = StateInspectionCounts {
        branches: 1,
        rows: 1,
        bytes: 8,
        resident_memory: Some(nervix_models::ResidentStateMemory {
            private_bytes: 96,
            shared_input_bytes: 8 * 1024 * 1024,
        }),
    };
    let mut outcome = command_outcome(
        CommandDisposition::Completed {
            already_existed: false,
        },
        false,
    );
    outcome.state = Some(Box::new(StateInspection {
        entity: DomainNodeRef::node_in(
            name("tenant"),
            ModelKind::Relay,
            name::<nervix_models::RelayName>("events"),
        )
        .into(),
        result: StateInspectionResult::Page(StateInspectionPage {
            counts,
            unit_count: 1,
            continuation: None,
            units: vec![StateInspectionUnit {
                unit: Unit::SINGLE,
                owner: name("node"),
                replicas: vec![],
                origin: StateInspectionOrigin {
                    node: ClusterNodeIdentity::new(name("node"), ClusterNodeIncarnation::new(4)),
                    fingerprint: [7; 32],
                    generation: 9,
                    revision: 13,
                    stage: StateInspectionStage::Live,
                },
                counts,
                sections: vec![StateInspectionSection {
                    name: "records".to_string(),
                    schema: RowSchema {
                        fields: vec![field("value", ParseAsType::U64)],
                        parametrization: None,
                    },
                    frames: vec![frame],
                    omitted_rows: 0,
                    watermarks: None,
                }],
            }],
        }),
    }));
    outcome
}

#[test]
fn inspection_keeps_exact_rows_after_the_original_outcome_is_freed() {
    let outcome = Box::into_raw(Box::new(Outcome::new(inspected())));
    let mut inspection = ptr::null_mut();
    // SAFETY: handles are live, outputs writable and each returned handle is freed once below.
    unsafe {
        succeeded(nx_outcome_inspection(outcome, &mut inspection));
        nx_outcome_free(outcome);
        let (mut branches, mut rows, mut bytes) = (0, 0, 0);
        assert!(nx_inspection_counts(
            inspection,
            &mut branches,
            &mut rows,
            &mut bytes
        ));
        assert_eq!((branches, rows, bytes), (1, 1, 8));
        let (mut private, mut shared) = (0, 0);
        assert!(nx_inspection_state_memory(
            inspection,
            &mut private,
            &mut shared
        ));
        assert_eq!((private, shared), (96, 8 * 1024 * 1024));
        let (mut data, mut len) = (ptr::null(), 0);
        nx_inspection_json(inspection, &mut data, &mut len);
        assert!(
            std::str::from_utf8(slice::from_raw_parts(data, len))
                .assured("JSON UTF8")
                .contains("18446744073709551615")
        );
        let mut schema = ptr::null_mut();
        succeeded(nx_inspection_schema(inspection, 0, 0, &mut schema));
        succeeded(nx_inspection_row_frame(
            inspection, 0, 0, 0, &mut data, &mut len,
        ));
        let borrowed = slice::from_raw_parts(data, len);
        let retained = nervix_client_core::wire::StateRowFrame::from_bytes(
            bytes::Bytes::copy_from_slice(borrowed),
            &SessionLimits::DEFAULT,
        )
        .assured("borrowed NXRB frame verifies");
        assert_eq!(
            retained.batch().rows().next().assured("one row").get(0),
            Some(CellView::U64(u64::MAX))
        );
        assert_eq!(
            failure_kind(nx_inspection_row_frame(
                inspection, 0, 0, 1, &mut data, &mut len
            )),
            FailureKind::InvalidArgument
        );
        nx_inspection_free(inspection);
        let mut count = 0;
        succeeded(nx_schema_field_count(schema, ROWS, &mut count));
        assert_eq!(count, 1);
        nx_schema_free(schema);
    }
}

#[test]
fn inspection_refusal_retains_its_reason_without_fabricated_counts_or_sections() {
    let mut outcome = inspected();
    outcome.state.as_mut().assured("typed inspection").result =
        StateInspectionResult::Rejected(StateInspectionRefusal::with_detail(
            StateInspectionRejection::UnknownTable,
            "unknown table 'missing'; offered tables: record",
        ));
    let outcome = Box::into_raw(Box::new(Outcome::new(outcome)));
    let mut inspection = ptr::null_mut();
    // SAFETY: handles are live and each owned output is released once.
    unsafe {
        succeeded(nx_outcome_inspection(outcome, &mut inspection));
        nx_outcome_free(outcome);
        let (mut detail_data, mut detail_len) = (ptr::null(), 0);
        assert!(nx_inspection_rejection_detail(
            inspection,
            &mut detail_data,
            &mut detail_len
        ));
        assert_eq!(
            std::str::from_utf8(slice::from_raw_parts(detail_data, detail_len))
                .assured("detail UTF8"),
            "unknown table 'missing'; offered tables: record"
        );
        assert!(!nx_inspection_continuation(
            inspection,
            &mut detail_data,
            &mut detail_len
        ));
        assert!(!nx_inspection_table(
            inspection,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
        assert!(!nx_inspection_counts(
            inspection,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut()
        ));
        let mut schema = ptr::null_mut();
        assert_eq!(
            failure_kind(nx_inspection_schema(inspection, 0, 0, &mut schema)),
            FailureKind::InvalidArgument
        );
        assert_eq!(
            failure_kind(nx_inspection_table_schema(inspection, &mut schema)),
            FailureKind::InvalidArgument
        );
        nx_inspection_free(inspection);
    }
}

#[test]
fn inspection_state_table_exposes_columns_schema_continuation_and_row_frames() {
    let limits = SessionLimits::DEFAULT;
    let mut encoder = StateRowsEncoder::unparametrized(&limits);
    encoder
        .push_row(|cells| {
            cells.push_u32(2)?;
            cells.push_string("acme")?;
            cells.push_u64(42)
        })
        .assured("flat table row fits");
    let frame = encoder.finish(&limits).assured("flat table frame verifies");
    let mut outcome = command_outcome(
        CommandDisposition::Completed {
            already_existed: false,
        },
        false,
    );
    outcome.state = Some(Box::new(StateInspection {
        entity: DomainNodeRef::node_in(
            name("tenant"),
            ModelKind::Relay,
            name::<nervix_models::RelayName>("events"),
        )
        .into(),
        result: StateInspectionResult::Table(StateTablePage {
            table: name::<FieldName>("record"),
            columns: vec![
                StateTableColumn::partition(),
                StateTableColumn {
                    scope: StateTableColumnScope::Branch,
                    field: field("customer", ParseAsType::String),
                },
                StateTableColumn {
                    scope: StateTableColumnScope::State,
                    field: field("value", ParseAsType::U64),
                },
            ],
            frames: vec![frame],
            rows: 1,
            continuation: Some("cursor-1".to_string()),
            branch_failures: vec![StateTableBranchFailure::new(
                Some(BranchKeyFingerprint::new([0x22; 32])),
                StateTableBranchFailureReason::Trap,
                "guest trapped",
            )],
        }),
    }));
    let outcome = Box::into_raw(Box::new(Outcome::new(outcome)));
    let mut inspection = ptr::null_mut();
    // SAFETY: handles are live, outputs writable and each owned handle is freed once.
    unsafe {
        succeeded(nx_outcome_inspection(outcome, &mut inspection));
        nx_outcome_free(outcome);
        let (mut table_data, mut table_len) = (ptr::null(), 0);
        let (mut rows, mut col_count, mut frame_count) = (0, 0, 0);
        assert!(nx_inspection_table(
            inspection,
            &mut table_data,
            &mut table_len,
            &mut rows,
            &mut col_count,
            &mut frame_count
        ));
        assert_eq!(
            std::str::from_utf8(slice::from_raw_parts(table_data, table_len)).assured("table UTF8"),
            "record"
        );
        assert_eq!((rows, col_count, frame_count), (1, 3, 1));
        let (mut cont_data, mut cont_len) = (ptr::null(), 0);
        assert!(nx_inspection_continuation(
            inspection,
            &mut cont_data,
            &mut cont_len
        ));
        assert_eq!(
            std::str::from_utf8(slice::from_raw_parts(cont_data, cont_len)).assured("cont UTF8"),
            "cursor-1"
        );
        let mut scope = NxInspectionColumnScope::State;
        let (mut col_data, mut col_len) = (ptr::null(), 0);
        succeeded(nx_inspection_table_column(
            inspection,
            1,
            &mut scope,
            &mut col_data,
            &mut col_len,
        ));
        assert_eq!(scope, NxInspectionColumnScope::Branch);
        assert_eq!(
            std::str::from_utf8(slice::from_raw_parts(col_data, col_len)).assured("col UTF8"),
            "customer"
        );
        assert_eq!(
            failure_kind(nx_inspection_table_column(
                inspection,
                3,
                &mut scope,
                &mut col_data,
                &mut col_len
            )),
            FailureKind::InvalidArgument
        );
        let mut schema = ptr::null_mut();
        succeeded(nx_inspection_table_schema(inspection, &mut schema));
        let (mut frame_data, mut frame_len) = (ptr::null(), 0);
        succeeded(nx_inspection_table_row_frame(
            inspection,
            0,
            &mut frame_data,
            &mut frame_len,
        ));
        let borrowed = slice::from_raw_parts(frame_data, frame_len);
        let retained = nervix_client_core::wire::StateRowFrame::from_bytes(
            bytes::Bytes::copy_from_slice(borrowed),
            &SessionLimits::DEFAULT,
        )
        .assured("flat table NXRB frame verifies");
        assert_eq!(
            retained.batch().rows().next().assured("one row").get(2),
            Some(CellView::U64(42))
        );
        assert_eq!(
            failure_kind(nx_inspection_table_row_frame(
                inspection,
                1,
                &mut frame_data,
                &mut frame_len
            )),
            FailureKind::InvalidArgument
        );
        assert_eq!(nx_inspection_table_branch_failure_count(inspection), 1);
        let (mut fp_data, mut fp_len) = (ptr::null(), 0);
        let mut reason = NxInspectionBranchFailureReason::Deadline;
        let (mut det_data, mut det_len) = (ptr::null(), 0);
        succeeded(nx_inspection_table_branch_failure(
            inspection,
            0,
            &mut fp_data,
            &mut fp_len,
            &mut reason,
            &mut det_data,
            &mut det_len,
        ));
        assert_eq!(slice::from_raw_parts(fp_data, fp_len), &[0x22; 32]);
        assert_eq!(reason, NxInspectionBranchFailureReason::Trap);
        assert_eq!(
            std::str::from_utf8(slice::from_raw_parts(det_data, det_len)).assured("detail UTF8"),
            "guest trapped"
        );
        assert_eq!(
            failure_kind(nx_inspection_table_branch_failure(
                inspection,
                1,
                &mut fp_data,
                &mut fp_len,
                &mut reason,
                &mut det_data,
                &mut det_len
            )),
            FailureKind::InvalidArgument
        );
        nx_inspection_free(inspection);
        let mut count = 0;
        succeeded(nx_schema_field_count(schema, ROWS, &mut count));
        assert_eq!(count, 3);
        nx_schema_free(schema);
    }
}
