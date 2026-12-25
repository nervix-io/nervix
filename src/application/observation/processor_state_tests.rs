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

use nervix_models::StateTableColumnScope;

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
                key: Vec::new(),
                sensitive_keys: Vec::new(),
                complete_fields: Vec::new(),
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

/// Names the fields of one schema distinctly, each either a name of `pool` no earlier field took or
/// a name of its own, so the schema stays valid while its names may coincide with another schema's
/// and with the columns an owner appends.
fn name_from_pool(
    fields: &mut [SchemaField],
    pool: &[&'static str],
    arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
) {
    let options = std::num::NonZeroUsize::new(pool.len()).expect("the pool holds names");
    let mut taken = std::collections::BTreeSet::new();
    for (index, field) in fields.iter_mut().enumerate() {
        let candidate = pool[arbitrary.entropy().index(options)];
        let name = if arbitrary.entropy().flag() && taken.insert(candidate) {
            candidate.to_string()
        } else {
            format!("field_{index}")
        };
        field.name = nervix_models::FieldName::parse(&name).expect("generated field name");
    }
}

/// The first of `base`, `base_1`, `base_2` and on that no name of `taken` holds.
fn first_free_name(taken: &[String], base: &str) -> String {
    let mut suffix = 0_usize;
    loop {
        let candidate = if suffix == 0 {
            base.to_string()
        } else {
            format!("{base}_{suffix}")
        };
        if !taken.contains(&candidate) {
            return candidate;
        }
        suffix += 1;
    }
}

/// A reorderer's pending table keeps each held row, its route and timing columns and its ordering
/// key apart however their names coincide: its `state` columns are the row's fields, exactly, then
/// the route and the two timing columns under the first names no field of the row holds; its
/// `ordering_key` columns follow, every field of the key schema under its exact declared name,
/// nested type, optionality and sensitivity, in schema order. Every column displays under a name of
/// its own, and an owner's key of another shape than the declared one is refused.
#[test]
fn bolero_ordering_key_inspection_keeps_the_row_its_key_and_timing_apart() {
    const NAMES: [&str; 6] = [
        "sequence",
        "priority",
        "output",
        "received_at",
        "release_at",
        "output_1",
    ];
    bolero::check!()
        .with_iterations(128)
        .with_max_len(512)
        .for_each(|input| {
            let mut arbitrary =
                nervix_arbitrary::Arbitrary::new(input, nervix_arbitrary::Domain::Vocabulary);
            let mut payload = arbitrary.schema_fields(1);
            let mut key = arbitrary.schema_fields(1);
            name_from_pool(&mut payload, &NAMES, &mut arbitrary);
            name_from_pool(&mut key, &NAMES, &mut arbitrary);
            let cancellation = nervix_execution::Cancellation::cooperative();
            let mut layout = SectionLayout {
                section: ProcessorStateSection::Pending,
                payload: payload.clone(),
                complete_fields: Vec::new(),
                key: key.clone(),
                sensitive_keys: Vec::new(),
            };
            layout.complete_fields = section_fields(&layout, &[], &cancellation)
                .expect("a pending section names its state columns");

            let mut taken = Vec::with_capacity(payload.len() + 3);
            for field in &payload {
                taken.push(field.name.as_str().to_string());
            }
            let mut state = payload.clone();
            for (base, ty) in [
                ("output", ParseAsType::U32),
                ("received_at", ParseAsType::Datetime),
                ("release_at", ParseAsType::Datetime),
            ] {
                let name = first_free_name(&taken, base);
                taken.push(name.clone());
                state.push(SchemaField {
                    name: nervix_models::FieldName::parse(&name).expect("appended column name"),
                    ty,
                    optional: false,
                    sensitive: false,
                });
            }
            assert_eq!(layout.complete_fields, state);

            let columns =
                state_table_columns(false, &[], &layout.complete_fields, layout.table_key());
            assert_eq!(columns.len(), state.len() + key.len());
            let (state_columns, key_columns) = columns.split_at(state.len());
            for (column, field) in state_columns.iter().zip(&state) {
                assert_eq!(column.scope, StateTableColumnScope::State);
                assert_eq!(&column.field, field);
            }
            for (column, field) in key_columns.iter().zip(&key) {
                assert_eq!(column.scope, StateTableColumnScope::OrderingKey);
                assert_eq!(&column.field, field);
            }
            let mut display_names = std::collections::BTreeSet::new();
            for column in &columns {
                assert!(
                    display_names.insert(column.display_name()),
                    "{} displays under another column's name",
                    column.display_name()
                );
            }

            let mut key_types = Vec::with_capacity(key.len());
            for field in &key {
                key_types.push((field.ty.clone(), field.optional));
            }
            let mut page = state.clone();
            page.extend(key.iter().cloned());
            assert_eq!(layout.keyed_fields(&key_types), Ok(page));
            let mut flipped = key_types.clone();
            flipped[0].1 = !flipped[0].1;
            assert_eq!(
                layout.keyed_fields(&flipped),
                Err(StateInspectionRejection::NotReady)
            );
            let mut shorter = key_types.clone();
            shorter.pop();
            assert_eq!(
                layout.keyed_fields(&shorter),
                Err(StateInspectionRejection::NotReady)
            );
        });
}

/// A correlator's `left` and `right` tables keep each waiting record, its timing columns and the
/// key it waits under apart however their names coincide: the `state` columns are the record's
/// fields, then `received_at` and `timeout_at` under the first names the record leaves free, and
/// the `correlation_key` columns follow under the key schema's exact names, in schema order.
#[test]
fn correlator_sides_keep_the_record_its_key_and_timing_apart() {
    let field = |name: &str, ty: ParseAsType, optional: bool| SchemaField {
        name: nervix_models::FieldName::parse(name).expect("valid field name"),
        ty,
        optional,
        sensitive: false,
    };
    let payload = vec![
        field("order_id", ParseAsType::String, false),
        field("received_at", ParseAsType::I64, false),
    ];
    let key = vec![
        field("order_id", ParseAsType::String, false),
        field("received_at", ParseAsType::I64, true),
    ];
    let cancellation = nervix_execution::Cancellation::cooperative();
    for section in [ProcessorStateSection::Left, ProcessorStateSection::Right] {
        let mut layout = SectionLayout {
            section,
            payload: payload.clone(),
            complete_fields: Vec::new(),
            key: key.clone(),
            sensitive_keys: Vec::new(),
        };
        layout.complete_fields = section_fields(&layout, &[], &cancellation)
            .expect("a correlator side names its state columns");
        let mut state = payload.clone();
        state.push(field("received_at_1", ParseAsType::Datetime, false));
        state.push(field("timeout_at", ParseAsType::Datetime, false));
        assert_eq!(layout.complete_fields, state);

        let columns = state_table_columns(false, &[], &layout.complete_fields, layout.table_key());
        let display: Vec<String> = columns.iter().map(|column| column.display_name()).collect();
        assert_eq!(
            display,
            [
                "state.order_id",
                "state.received_at",
                "state.received_at_1",
                "state.timeout_at",
                "correlation_key.order_id",
                "correlation_key.received_at",
            ]
        );
        for column in &columns[state.len()..] {
            assert_eq!(column.scope, StateTableColumnScope::CorrelationKey);
        }

        let key_types: Vec<(ParseAsType, bool)> = key
            .iter()
            .map(|field| (field.ty.clone(), field.optional))
            .collect();
        let mut page = state.clone();
        page.extend(key.iter().cloned());
        assert_eq!(layout.keyed_fields(&key_types), Ok(page));
        assert_eq!(
            layout.keyed_fields(&key_types[..1]),
            Err(StateInspectionRejection::NotReady)
        );
    }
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
