//! The typed refusal a reorderer or correlator inspection reports when a unit's owner could not
//! read its page.
//!
//! Layer: test harness.
//! - **Owns.** The coordinator's projection of every owner page failure to its documented typed
//!   refusal and that refusal's public spelling, as `SHOW ... STATE` reports it and `DESCRIBE`
//!   prints it in place of a count.
//! - **Depends on.** The data plane's owner page failures and the inspection vocabulary.
//! - **Must not know.** Branch tasks, sessions, the interconnect or Row frames.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use super::*;

#[test]
fn bolero_named_key_inspection_preserves_declared_fields_and_timestamp() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(256)
        .for_each(|input| {
            let mut arbitrary =
                nervix_arbitrary::Arbitrary::new(input, nervix_arbitrary::Domain::Vocabulary);
            let mut fields = arbitrary.schema_fields(1);
            let collisions = arbitrary.entropy().count(fields.len());
            for (index, field) in fields.iter_mut().enumerate() {
                let name = if index >= collisions {
                    format!("event_field_{index}")
                } else if index == 0 {
                    "seen_at".to_string()
                } else {
                    format!("seen_at_{index}")
                };
                field.name = nervix_models::FieldName::parse(&name).expect("generated field name");
            }
            let expected_timestamp = if collisions == 0 {
                "seen_at".to_string()
            } else {
                format!("seen_at_{collisions}")
            };
            let layout = SectionLayout {
                section: ProcessorStateSection::Keys,
                payload: fields.clone(),
                sensitive_keys: Vec::new(),
                complete_fields: Vec::new(),
                key: Vec::new(),
            };
            let mut types = fields
                .iter()
                .map(|field| (field.ty.clone(), field.optional))
                .collect::<Vec<_>>();
            let cancellation = nervix_execution::Cancellation::cooperative();
            let actual =
                section_fields(&layout, &types, &cancellation).expect("the exact key matches");
            fields.push(SchemaField {
                name: nervix_models::FieldName::parse(&expected_timestamp).expect("timestamp name"),
                ty: ParseAsType::Datetime,
                optional: false,
                sensitive: false,
            });
            assert_eq!(actual, fields);

            types[0].1 = !types[0].1;
            assert_eq!(
                section_fields(&layout, &types, &cancellation),
                Err(StateInspectionRejection::NotReady)
            );
        });
}

/// A processor whose unit task has not restored its branches yet refuses the read as `not_ready`,
/// never as an empty state, while an owner that no longer runs the unit, or a branch task that
/// could not answer, refuses it as `owner_unavailable`. A window its owner could never hold is
/// `reply_too_large`.
#[test]
fn an_owner_still_restoring_its_branches_refuses_the_read_as_not_ready() {
    let restoring = StateInspectionRejection::from(&ProcessorStatePageError::Unrestored);
    assert_eq!(restoring, StateInspectionRejection::NotReady);
    assert_eq!(
        restoring.as_ref(),
        "not_ready",
        "DESCRIBE prints the refusal's public spelling in place of each count"
    );

    for (error, refusal) in [
        (
            ProcessorStatePageError::Unavailable,
            StateInspectionRejection::OwnerUnavailable,
        ),
        (
            ProcessorStatePageError::Branch,
            StateInspectionRejection::OwnerUnavailable,
        ),
        (
            ProcessorStatePageError::Position,
            StateInspectionRejection::StaleContinuation,
        ),
        (
            ProcessorStatePageError::Admission,
            StateInspectionRejection::NotReady,
        ),
        (
            ProcessorStatePageError::Columns,
            StateInspectionRejection::NotReady,
        ),
        (
            ProcessorStatePageError::TooLarge,
            StateInspectionRejection::ReplyTooLarge,
        ),
    ] {
        assert_eq!(
            StateInspectionRejection::from(&error),
            refusal,
            "an owner page failure {error:?} reaches the inspection as its documented refusal"
        );
    }
}
