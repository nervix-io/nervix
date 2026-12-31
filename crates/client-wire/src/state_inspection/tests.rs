//! Current inspection envelope round trips, exact cells and retained backing storage.

#[path = "published_tests.rs"]
pub(crate) mod published;

use std::num::NonZeroU64;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeIdentity, ClusterNodeIncarnation, DomainNodeRef, ModelKind,
    ParseAsType, SchemaField, Timestamp, Unit, WasmCheckpointCounts, WasmRecoveryCounts,
    WasmReplicaProgress, WasmStateGeneration, WasmStateProgress,
};

use super::*;
use crate::{
    CommandDisposition, Reply, ReplyBody, ReplyDelivery, RowParametrization, ServerFrame,
    ServerMessage, SessionLimits, StateRowsEncoder, VerifiedFrame,
    tests::{
        fixtures::{name, request, round_trip_reply},
        samples::command_outcome,
    },
};

fn field(raw: &str, ty: ParseAsType, sensitive: bool) -> SchemaField {
    SchemaField {
        name: name(raw),
        ty,
        sensitive,
        optional: false,
    }
}

pub(crate) fn inspection(value: u64) -> StateInspection {
    let limits = SessionLimits::DEFAULT;
    let schema = RowSchema {
        fields: vec![
            field("sequence", ParseAsType::U64, false),
            field("secret", ParseAsType::String, true),
            field("sample", ParseAsType::F32, false),
            field("low", ParseAsType::Datetime, false),
            field("high", ParseAsType::Datetime, false),
        ],
        parametrization: Some(
            RowParametrization::new(
                name("by_tenant"),
                vec![field("tenant", ParseAsType::String, true)],
            )
            .assured("the parametrization has one field"),
        ),
    };
    let mut rows = StateRowsEncoder::parametrized(&limits, |writer| writer.push_redacted())
        .assured("a redacted key fits");
    rows.push_row(|writer| {
        writer.push_u64(value)?;
        writer.push_redacted()?;
        writer.push_f32(-0.0)?;
        writer.push_datetime(Timestamp::from_unix_nanos(i64::MIN))?;
        writer.push_datetime(Timestamp::from_unix_nanos(i64::MAX))
    })
    .assured("the typed fixture fits");
    let frame = rows
        .finish(&limits)
        .assured("accepted cells finish within their bound");
    let counts = StateInspectionCounts {
        branches: 2,
        rows: 2,
        bytes: 80,
        resident_memory: None,
    };
    StateInspection {
        entity: DomainNodeRef::node_in(
            name("sales"),
            ModelKind::Relay,
            name::<nervix_models::RelayName>("events"),
        )
        .into(),
        result: StateInspectionResult::Page(StateInspectionPage {
            counts,
            unit_count: 1,
            units: vec![StateInspectionUnit {
                unit: Unit::partition(3),
                owner: name("node_a"),
                replicas: vec![name("node_b")],
                origin: StateInspectionOrigin {
                    node: ClusterNodeIdentity::new(name("node_a"), ClusterNodeIncarnation::new(17)),
                    fingerprint: [37; 32],
                    generation: 4,
                    revision: 19,
                    stage: StateInspectionStage::Live,
                },
                counts,
                sections: vec![StateInspectionSection {
                    name: "records".to_string(),
                    schema,
                    frames: vec![frame],
                    omitted_rows: 1,
                    watermarks: Some(StateWatermarkColumns { low: 3, high: 4 }),
                }],
            }],
            continuation: Some("one-opaque-position".to_string()),
        }),
    }
}

fn generation(value: u64) -> WasmStateGeneration {
    WasmStateGeneration::try_from(value).assured("the fixture generation is positive")
}

fn replica(node: &str, revision: u64) -> WasmReplicaProgress {
    WasmReplicaProgress {
        node: name(node),
        replicated_revision: NonZeroU64::new(revision),
    }
}

/// A WASM processor's flat state table with a redacted sensitive column and two branch failures:
/// one named by branch fingerprint with a diagnostic detail, and one unparametrized without detail.
pub(crate) fn wasm_state_table_inspection() -> StateInspection {
    let limits = SessionLimits::DEFAULT;
    let columns = vec![
        StateTableColumn::partition(),
        StateTableColumn {
            scope: StateTableColumnScope::Branch,
            field: SchemaField {
                name: name("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            },
        },
        StateTableColumn {
            scope: StateTableColumnScope::State,
            field: SchemaField {
                name: name("entry_id"),
                ty: ParseAsType::U64,
                optional: false,
                sensitive: false,
            },
        },
        StateTableColumn {
            scope: StateTableColumnScope::State,
            field: SchemaField {
                name: name("secret_tag"),
                ty: ParseAsType::String,
                optional: true,
                sensitive: true,
            },
        },
    ];
    let mut encoder = StateRowsEncoder::unparametrized(&limits);
    encoder
        .push_row(|writer| {
            writer.push_u32(1)?;
            writer.push_string("alpha")?;
            writer.push_u64(7)?;
            writer.push_redacted()
        })
        .assured("flat wasm state table row encodes");
    let frame = encoder
        .finish(&limits)
        .assured("flat wasm state table frame finishes");
    StateInspection {
        entity: StateInspectionEntity::DomainNode(DomainNodeRef::node_in(
            name("sales"),
            ModelKind::WasmProcessor,
            name::<nervix_models::WasmProcessorName>("counting_guest"),
        )),
        result: StateInspectionResult::Table(StateTablePage {
            table: name("entries"),
            columns,
            frames: vec![frame],
            rows: 1,
            continuation: Some("next-wasm-token".to_string()),
            branch_failures: vec![
                StateTableBranchFailure::new(
                    Some(BranchKeyFingerprint::new([2; 32])),
                    StateTableBranchFailureReason::Trap,
                    "guest trapped during scan",
                ),
                StateTableBranchFailure {
                    branch_fingerprint: None,
                    reason: StateTableBranchFailureReason::LimitExceeded,
                    detail: None,
                },
            ],
        }),
    }
}

fn outcome(state: StateInspection) -> crate::CommandOutcome {
    let mut outcome = command_outcome(CommandDisposition::Completed {
        already_existed: false,
    });
    outcome.message = state.to_json();
    outcome.state = Some(Box::new(state));
    outcome
}

#[test]
fn exact_typed_rows_origins_and_continuation_round_trip_beside_their_json() {
    let original = outcome(inspection(u64::MAX));
    let decoded = round_trip_reply(&Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(original.clone())),
    });
    assert_eq!(decoded.body, ReplyBody::Command(Box::new(original)));
    let ReplyBody::Command(command) = decoded.body else {
        panic!("the reply is a command");
    };
    let state = command.state.assured("the command inspected state");
    let json: serde_json::Value =
        serde_json::from_str(&command.message).assured("one JSON document");
    assert_eq!(json["counts"]["rows"], 2);
    assert_eq!(
        json["units"][0]["sections"][0]["frames"][0]["rows"][0][0]["value"],
        u64::MAX
    );
    assert_eq!(
        json["units"][0]["sections"][0]["frames"][0]["rows"][0][2]["bits"],
        (-0.0_f32).to_bits()
    );
    let text = state.display_text().assured("rows conform");
    assert!(text.contains("owner: node_a"));
    assert!(text.contains("node_a#17"));
    assert!(text.contains("key={\"tenant\":\"<masked>\"}"));
    assert!(text.contains("\"secret\":\"<masked>\""));
}

/// A cluster-license page whose one section is `section`, holding `rows` rows.
fn license_page(section: StateInspectionSection, rows: usize) -> StateInspection {
    let counts = StateInspectionCounts {
        branches: 0,
        rows: u64::try_from(rows).assured("a fixture row count fits u64"),
        bytes: 1,
        resident_memory: None,
    };
    StateInspection {
        entity: StateInspectionEntity::ClusterLicense,
        result: StateInspectionResult::Page(StateInspectionPage {
            counts,
            unit_count: 1,
            units: vec![StateInspectionUnit {
                unit: Unit::SINGLE,
                owner: name("node_a"),
                replicas: Vec::new(),
                origin: StateInspectionOrigin {
                    node: ClusterNodeIdentity::new(name("node_a"), ClusterNodeIncarnation::new(3)),
                    fingerprint: [7; 32],
                    generation: 2,
                    revision: 2,
                    stage: StateInspectionStage::Stored,
                },
                counts,
                sections: vec![section],
            }],
            continuation: None,
        }),
    }
}

/// A cluster-license page whose one section is `capabilities`, with each row's state and deadline.
fn license_capabilities(rows: &[(&str, &str, Option<Timestamp>)]) -> StateInspection {
    let limits = SessionLimits::DEFAULT;
    let schema = RowSchema {
        fields: vec![
            field("condition", ParseAsType::String, false),
            field("state", ParseAsType::String, false),
            SchemaField {
                optional: true,
                ..field("permitted_until", ParseAsType::Datetime, false)
            },
        ],
        parametrization: None,
    };
    let mut encoder = StateRowsEncoder::unparametrized(&limits);
    for (condition, state, deadline) in rows {
        encoder
            .push_row(|writer| {
                writer.push_string(condition)?;
                writer.push_string(state)?;
                match deadline {
                    Some(deadline) => writer.push_datetime(*deadline),
                    None => writer.push_null(),
                }
            })
            .assured("the fixed capability row fits");
    }
    let frame = encoder
        .finish(&limits)
        .assured("accepted cells finish within their bound");
    license_page(
        StateInspectionSection {
            name: "capabilities".to_string(),
            schema,
            frames: vec![frame],
            omitted_rows: 0,
            watermarks: None,
        },
        rows.len(),
    )
}

/// A license summary renders each typed cell on its own line under the column's spoken name: a
/// boolean as `true` or `false`, and a null cell, a fact that has no value, as `none`.
#[test]
fn a_license_summary_renders_one_line_per_typed_cell() {
    let limits = SessionLimits::DEFAULT;
    let at = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
    let optional = |raw: &str, ty: ParseAsType| SchemaField {
        optional: true,
        ..field(raw, ty, false)
    };
    let schema = RowSchema {
        fields: vec![
            field("mode", ParseAsType::String, false),
            field("cluster_key", ParseAsType::String, false),
            field("cluster_key_generation", ParseAsType::U64, false),
            field("signing_key_revoked", ParseAsType::Bool, false),
            field("refresh_after", ParseAsType::Datetime, false),
            optional("valid_until", ParseAsType::Datetime),
            optional("last_success_at", ParseAsType::Datetime),
        ],
        parametrization: None,
    };
    let mut encoder = StateRowsEncoder::unparametrized(&limits);
    encoder
        .push_row(|writer| {
            writer.push_string("activated")?;
            writer.push_string("kid-1")?;
            writer.push_u64(2)?;
            writer.push_bool(false)?;
            writer.push_datetime(at)?;
            writer.push_null()?;
            writer.push_datetime(at)
        })
        .assured("the fixed summary row fits");
    let frame = encoder
        .finish(&limits)
        .assured("accepted cells finish within their bound");
    let text = license_page(
        StateInspectionSection {
            name: "summary".to_string(),
            schema,
            frames: vec![frame],
            omitted_rows: 0,
            watermarks: None,
        },
        1,
    )
    .display_text()
    .assured("a conforming summary row renders");
    assert_eq!(
        text,
        format!(
            "mode: activated\ncluster key: kid-1 (generation 2)\nsigning key revoked: \
             false\nrefresh after: {at}\nvalid until: none\nlast success at: {at}\n"
        )
    );
}

/// A projection written within a byte limit is exactly the unbounded projection when it fits, and
/// stops at the limit, naming it, when it needs one byte more, for text and JSON alike and for
/// every kind of page.
#[test]
fn a_projection_within_a_limit_is_whole_when_it_fits_and_stops_at_the_limit_otherwise() {
    let pages = [
        inspection(u64::MAX),
        wasm_state_table_inspection(),
        license_capabilities(&[("licensing.dummy", "enabled", None)]),
    ];
    for state in pages {
        let text = state.display_text().assured("the page's rows conform");
        let short = text.len().checked_sub(1).assured("every page renders text");
        assert_eq!(
            state
                .display_text_within(text.len())
                .assured("the page's rows conform"),
            BoundedRendering::Within(text.clone())
        );
        assert_eq!(
            state
                .display_text_within(short)
                .assured("the page's rows conform"),
            BoundedRendering::Exceeds { limit: short }
        );
        let json = state.to_json();
        let short = json.len().checked_sub(1).assured("every page renders JSON");
        assert_eq!(
            state.to_json_within(json.len()),
            BoundedRendering::Within(json.clone())
        );
        assert_eq!(
            state.to_json_within(short),
            BoundedRendering::Exceeds { limit: short }
        );
    }
}

#[test]
fn license_capabilities_render_one_line_each_and_refuse_a_contradictory_row() {
    let deadline = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
    let text = license_capabilities(&[
        ("licensing.dummy", "enabled", None),
        ("other.capability", "disabled", None),
        ("future.capability", "permitted", Some(deadline)),
    ])
    .display_text()
    .assured("conforming capability rows render");
    assert_eq!(
        text,
        format!(
            "capability licensing.dummy: enabled\ncapability other.capability: \
             disabled\ncapability future.capability: permitted until {deadline}\n"
        )
    );
    for contradictory in [
        ("licensing.dummy", "enabled", Some(deadline)),
        ("licensing.dummy", "permitted", None),
        ("licensing.dummy", "unknown", None),
    ] {
        assert!(
            license_capabilities(&[contradictory])
                .display_text()
                .is_err(),
            "{contradictory:?} is not a capability state the server writes"
        );
    }
}

#[test]
fn embedded_frames_share_the_verified_reply_and_survive_its_release() {
    let limits = SessionLimits::DEFAULT;
    let reply = Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome(inspection(9)))),
    };
    let ReplyDelivery::Frame(encoded) = reply.encode(&limits).assured("the fixture fits one frame")
    else {
        panic!("one frame");
    };
    let outer = encoded.into_bytes();
    let frame = VerifiedFrame::<ServerFrame>::verify(outer.clone(), &limits)
        .assured("the encoder writes a verified frame");
    let ServerMessage::Reply(reply) = ServerMessage::decode(&frame).assured("the reply decodes")
    else {
        panic!("reply");
    };
    let ReplyBody::Command(command) = reply.body else {
        panic!("command");
    };
    let state = command.state.assured("state envelope");
    let StateInspectionResult::Page(page) = state.result else {
        panic!("page");
    };
    let rows = page.units[0].sections[0].frames[0].clone();
    let original = outer
        .windows(rows.bytes().len())
        .find(|window| *window == rows.bytes().as_ref())
        .assured("embedded frame bytes occur in their parent");
    assert_eq!(original.as_ptr(), rows.bytes().as_ptr());
    drop(frame);
    drop(outer);
    drop(page);
    assert_eq!(rows.batch().len(), 1);
}

#[test]
fn every_current_stage_and_refusal_has_a_lossless_wire_variant() {
    for &reason in codec::ALL_STATE_INSPECTION_REJECTIONS {
        let mut state = inspection(1);
        state.result = StateInspectionResult::Rejected(StateInspectionRefusal::new(reason));
        let original = outcome(state);
        assert_eq!(
            round_trip_reply(&Reply {
                request_id: request(1),
                body: ReplyBody::Command(Box::new(original.clone()))
            })
            .body,
            ReplyBody::Command(Box::new(original))
        );
    }
    assert_eq!(codec::ALL_STATE_TABLE_COLUMN_SCOPES.len(), 5);
    for &stage in codec::ALL_STATE_INSPECTION_STAGES {
        let mut state = inspection(1);
        let StateInspectionResult::Page(page) = &mut state.result else {
            panic!("page");
        };
        page.units[0].origin.stage = stage;
        let original = outcome(state);
        assert_eq!(
            round_trip_reply(&Reply {
                request_id: request(1),
                body: ReplyBody::Command(Box::new(original.clone()))
            })
            .body,
            ReplyBody::Command(Box::new(original))
        );
    }
}

#[test]
fn bolero_state_inspection_envelope_round_trips() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(512)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary =
                nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
            let mut state = inspection(arbitrary.positive_u64().get());
            state.entity = match arbitrary.entropy().byte() % 3 {
                0 => StateInspectionEntity::ClusterOperations,
                1 => StateInspectionEntity::ClusterLicense,
                _ => StateInspectionEntity::DomainNode(DomainNodeRef::node_in(
                    arbitrary.name(),
                    ModelKind::Relay,
                    arbitrary.name::<nervix_models::RelayName>(),
                )),
            };
            match arbitrary.entropy().byte() % 6 {
                0 => {
                    let reason = codec::ALL_STATE_INSPECTION_REJECTIONS[arbitrary.entropy().index(
                        std::num::NonZeroUsize::new(codec::ALL_STATE_INSPECTION_REJECTIONS.len())
                            .assured("the rejection catalog is nonempty"),
                    )];
                    let detail = arbitrary
                        .entropy()
                        .flag()
                        .then(|| arbitrary.non_empty_string());
                    state.result =
                        StateInspectionResult::Rejected(StateInspectionRefusal { reason, detail });
                }
                1 => {
                    state = state_table_inspection(
                        arbitrary.entropy().flag(),
                        arbitrary.positive_u64().get(),
                        arbitrary
                            .entropy()
                            .flag()
                            .then(|| arbitrary.non_empty_string()),
                    );
                }
                2 => {
                    state = ordering_key_inspection();
                    if let StateInspectionResult::Table(table) = &mut state.result {
                        table.continuation = arbitrary
                            .entropy()
                            .flag()
                            .then(|| arbitrary.non_empty_string());
                    }
                }
                3 => {
                    state = correlation_key_inspection();
                    if let StateInspectionResult::Table(table) = &mut state.result {
                        table.continuation = arbitrary
                            .entropy()
                            .flag()
                            .then(|| arbitrary.non_empty_string());
                    }
                }
                4 => {
                    state = wasm_state_table_inspection();
                    if let StateInspectionResult::Table(table) = &mut state.result {
                        let reason = codec::ALL_STATE_TABLE_BRANCH_FAILURE_REASONS[arbitrary
                            .entropy()
                            .index(
                                std::num::NonZeroUsize::new(
                                    codec::ALL_STATE_TABLE_BRANCH_FAILURE_REASONS.len(),
                                )
                                .assured("the branch failure reason catalog is nonempty"),
                            )];
                        let branch_fingerprint = arbitrary.entropy().flag().then(|| {
                            BranchKeyFingerprint::new(std::array::from_fn(|_| {
                                arbitrary.entropy().byte()
                            }))
                        });
                        let detail = arbitrary
                            .entropy()
                            .flag()
                            .then(|| arbitrary.non_empty_string());
                        table.branch_failures = vec![StateTableBranchFailure {
                            branch_fingerprint,
                            reason,
                            detail,
                        }];
                    }
                }
                _ => {
                    let StateInspectionResult::Page(page) = &mut state.result else {
                        panic!("the fixture is a page");
                    };
                    page.continuation = arbitrary
                        .entropy()
                        .flag()
                        .then(|| arbitrary.non_empty_string());
                    page.counts.resident_memory = arbitrary.resident_state_memory();
                    let unit = &mut page.units[0];
                    unit.counts.resident_memory = page.counts.resident_memory;
                    unit.owner = arbitrary.name();
                    unit.origin.node = ClusterNodeIdentity::new(
                        unit.owner.clone(),
                        ClusterNodeIncarnation::new(arbitrary.positive_u64().get()),
                    );
                    unit.origin.fingerprint = std::array::from_fn(|_| arbitrary.entropy().byte());
                    unit.origin.generation = arbitrary.positive_u64().get();
                    unit.origin.revision = arbitrary.positive_u64().get();
                    unit.origin.stage =
                        codec::ALL_STATE_INSPECTION_STAGES[arbitrary.entropy().index(
                            std::num::NonZeroUsize::new(codec::ALL_STATE_INSPECTION_STAGES.len())
                                .assured("the stage catalog is nonempty"),
                        )];
                }
            }
            let original = outcome(state);
            let decoded = round_trip_reply(&Reply {
                request_id: request(1),
                body: ReplyBody::Command(Box::new(original.clone())),
            });
            assert_eq!(decoded.body, ReplyBody::Command(Box::new(original)));
        });
}

#[test]
fn an_embedded_row_root_is_verified_independently_of_its_outer_byte_vector() {
    let limits = SessionLimits::DEFAULT;
    let state = inspection(9);
    let StateInspectionResult::Page(page) = &state.result else {
        panic!("page")
    };
    let nested = page.units[0].sections[0].frames[0].bytes();
    let reply = Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome(state.clone()))),
    };
    let ReplyDelivery::Frame(encoded) = reply.encode(&limits).assured("one bounded reply") else {
        panic!("frame")
    };
    let mut bytes = encoded.into_bytes().to_vec();
    let offset = bytes
        .windows(nested.len())
        .position(|window| window == nested.as_ref())
        .assured("the frame is embedded intact");
    bytes[offset..offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    let outer = VerifiedFrame::<ServerFrame>::verify(bytes.into(), &limits)
        .assured("the outer byte vector remains structurally valid");
    assert!(
        ServerMessage::decode(&outer).is_err(),
        "a malformed embedded root never becomes a row view"
    );
}

#[test]
fn watermark_positions_must_name_distinct_required_public_datetime_columns() {
    for columns in [
        StateWatermarkColumns { low: 3, high: 3 },
        StateWatermarkColumns { low: 0, high: 4 },
        StateWatermarkColumns { low: 3, high: 99 },
    ] {
        let mut state = inspection(7);
        let StateInspectionResult::Page(page) = &mut state.result else {
            panic!("page")
        };
        page.units[0].sections[0].watermarks = Some(columns);
        let reply = Reply {
            request_id: request(1),
            body: ReplyBody::Command(Box::new(outcome(state))),
        };
        assert!(reply.encode(&SessionLimits::DEFAULT).is_err());
    }
}

#[test]
fn wasm_state_table_branch_failures_round_trip_and_render() {
    let state = wasm_state_table_inspection();
    let original = outcome(state.clone());
    let decoded = round_trip_reply(&Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(original.clone())),
    });
    assert_eq!(decoded.body, ReplyBody::Command(Box::new(original)));

    let text = state.display_text().assured("WASM table renders text");
    assert!(text.contains("table: entries\n"), "{text}");
    assert!(text.contains("\"state.secret_tag\":\"<masked>\""), "{text}");
    assert!(
        text.contains(&format!(
            "branch failure: branch={} reason=trap: guest trapped during scan\n",
            "02".repeat(32)
        )),
        "{text}"
    );
    assert!(
        text.contains("branch failure: branch=unparametrized reason=limit_exceeded\n"),
        "{text}"
    );

    let json: serde_json::Value =
        serde_json::from_str(&state.to_json()).assured("WASM table renders JSON");
    assert_eq!(json["outcome"], "table");
    assert_eq!(
        json["branch_failures"][0]["branch_fingerprint"],
        "02".repeat(32)
    );
    assert_eq!(json["branch_failures"][0]["reason"], "trap");
    assert_eq!(
        json["branch_failures"][0]["detail"],
        "guest trapped during scan"
    );
    assert!(
        json["branch_failures"][1]
            .get("branch_fingerprint")
            .is_none()
    );
    assert_eq!(json["branch_failures"][1]["reason"], "limit_exceeded");
    assert!(json["branch_failures"][1].get("detail").is_none());

    for &reason in codec::ALL_STATE_TABLE_BRANCH_FAILURE_REASONS {
        let mut with_reason = wasm_state_table_inspection();
        let StateInspectionResult::Table(table) = &mut with_reason.result else {
            panic!("table");
        };
        table.branch_failures = vec![StateTableBranchFailure::new(
            Some(BranchKeyFingerprint::new([7; 32])),
            reason,
            "diagnostic",
        )];
        let original = outcome(with_reason);
        assert_eq!(
            round_trip_reply(&Reply {
                request_id: request(1),
                body: ReplyBody::Command(Box::new(original.clone())),
            })
            .body,
            ReplyBody::Command(Box::new(original))
        );
    }

    let mut empty_detail = wasm_state_table_inspection();
    let StateInspectionResult::Table(table) = &mut empty_detail.result else {
        panic!("table");
    };
    table.branch_failures[0].detail = Some(String::new());
    let reply = Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome(empty_detail))),
    };
    assert!(reply.encode(&SessionLimits::DEFAULT).is_err());
}

#[test]
fn a_branch_that_saved_nothing_renders_every_revision_as_absent() {
    let state = WasmUnitStateInspection {
        default_generation: generation(1),
        reset: None,
        entries: 1,
        checkpoints: WasmCheckpointCounts {
            total: 1,
            empty: 1,
            awaiting_storage: 0,
            awaiting_replicas: 0,
            failed: 0,
        },
        progress: WasmStateProgress {
            published_revision: None,
            persisted_revision: None,
            replicas: vec![replica("node_b", 0)],
        },
        recoveries: WasmRecoveryCounts {
            attempted: 0,
            recovered: 0,
            failed: 0,
        },
        branches: Vec::new(),
    };
    assert_eq!(
        wasm_unit_summary_lines(&state),
        vec![
            "state default generation: 1",
            "state structures: 1",
            "checkpoints awaiting local storage: 0",
            "checkpoints awaiting replicas: 0",
            "failed checkpoints: 0",
            "published revision: unavailable",
            "persisted revision: unavailable",
            "replica node_b replicated revision: unavailable",
        ]
    );
}

pub(crate) fn state_table_inspection(
    parametrized: bool,
    value: u64,
    continuation: Option<String>,
) -> StateInspection {
    let limits = SessionLimits::DEFAULT;
    let mut columns = Vec::new();
    if parametrized {
        columns.push(StateTableColumn::partition());
        columns.push(StateTableColumn {
            scope: StateTableColumnScope::Branch,
            field: SchemaField {
                name: name("id"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            },
        });
        columns.push(StateTableColumn {
            scope: StateTableColumnScope::Branch,
            field: SchemaField {
                name: name("secret"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: true,
            },
        });
    }
    columns.push(StateTableColumn {
        scope: StateTableColumnScope::State,
        field: SchemaField {
            name: name("id"),
            ty: ParseAsType::U64,
            optional: false,
            sensitive: false,
        },
    });
    columns.push(StateTableColumn {
        scope: StateTableColumnScope::State,
        field: SchemaField {
            name: name("seen_at"),
            ty: ParseAsType::Datetime,
            optional: false,
            sensitive: false,
        },
    });

    let mut encoder = StateRowsEncoder::unparametrized(&limits);
    encoder
        .push_row(|writer| {
            if parametrized {
                writer.push_u32(2)?;
                writer.push_string("acct-1")?;
                writer.push_redacted()?;
            }
            writer.push_u64(value)?;
            writer.push_datetime(Timestamp::from_unix_nanos(1_700_000_000_000_000_000))
        })
        .assured("flat state table row encodes");
    let frame = encoder
        .finish(&limits)
        .assured("flat state table frame finishes");
    StateInspection {
        entity: StateInspectionEntity::DomainNode(DomainNodeRef::node_in(
            name("billing"),
            ModelKind::Deduplicator,
            name::<nervix_models::DeduplicatorName>("seen"),
        )),
        result: StateInspectionResult::Table(StateTablePage {
            table: name("keys"),
            columns,
            frames: vec![frame],
            rows: 1,
            continuation,
            branch_failures: Vec::new(),
        }),
    }
}

#[test]
fn state_table_page_round_trips_and_renders_scoped_columns() {
    let state = state_table_inspection(true, 42, Some("next-token".to_string()));
    let original = outcome(state.clone());
    let decoded = round_trip_reply(&Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(original.clone())),
    });
    assert_eq!(decoded.body, ReplyBody::Command(Box::new(original)));

    let text = state
        .display_text()
        .assured("flat state table renders text");
    assert!(text.contains("table: keys\n"));
    assert!(text.contains("rows: 1\n"));
    assert!(text.contains("\"partition\":2"));
    assert!(text.contains("\"branch.id\":\"acct-1\""));
    assert!(text.contains("\"branch.secret\":\"<masked>\""));
    assert!(text.contains("\"state.id\":42"));
    assert!(text.contains("continuation: next-token\n"));

    let json: serde_json::Value =
        serde_json::from_str(&state.to_json()).assured("flat state table renders valid JSON");
    assert_eq!(json["outcome"], "table");
    assert_eq!(json["table"], "keys");
    assert_eq!(json["rows"], 1);
    assert_eq!(json["columns"][0]["scope"], "partition");
    assert_eq!(json["columns"][0]["display_name"], "partition");
    assert_eq!(json["columns"][1]["scope"], "branch");
    assert_eq!(json["columns"][1]["name"], "id");
    assert_eq!(json["columns"][1]["display_name"], "branch.id");
    assert_eq!(json["columns"][3]["scope"], "state");
    assert_eq!(json["columns"][3]["name"], "id");
    assert_eq!(json["columns"][3]["display_name"], "state.id");
}

/// A read whose time is up before it finds a row answers with none and a token to go on from. A
/// client gets the token, and both projections show it.
#[test]
fn a_state_table_without_rows_keeps_its_continuation() {
    let mut state = state_table_inspection(true, 42, Some("next-token".to_string()));
    let StateInspectionResult::Table(table) = &mut state.result else {
        panic!("the fixture is a table");
    };
    table.frames.clear();
    table.rows = 0;
    let original = outcome(state.clone());
    let decoded = round_trip_reply(&Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(original.clone())),
    });
    assert_eq!(decoded.body, ReplyBody::Command(Box::new(original)));

    let text = state
        .display_text()
        .assured("a table without rows renders text");
    assert!(
        text.ends_with("table: keys\nrows: 0\ncontinuation: next-token\n"),
        "{text}"
    );
    let json: serde_json::Value =
        serde_json::from_str(&state.to_json()).assured("a table without rows renders valid JSON");
    assert_eq!(json["outcome"], "table");
    assert_eq!(json["rows"], 0);
    assert_eq!(json["frames"], serde_json::json!([]));
    assert_eq!(json["continuation"], "next-token");
}

/// A reorderer's `pending` table: the held row's own `sequence`, then the `sequence` field of
/// the key it is ordered by, which shares the row field's name in a scope of its own.
pub(crate) fn ordering_key_inspection() -> StateInspection {
    let limits = SessionLimits::DEFAULT;
    let column = |scope, field: &str, ty| StateTableColumn {
        scope,
        field: SchemaField {
            name: name(field),
            ty,
            optional: false,
            sensitive: false,
        },
    };
    let columns = vec![
        column(StateTableColumnScope::State, "sequence", ParseAsType::I64),
        column(StateTableColumnScope::State, "output", ParseAsType::U32),
        column(
            StateTableColumnScope::OrderingKey,
            "sequence",
            ParseAsType::I64,
        ),
    ];
    let mut encoder = StateRowsEncoder::unparametrized(&limits);
    encoder
        .push_row(|writer| {
            writer.push_i64(7)?;
            writer.push_u32(0)?;
            writer.push_i64(-7)
        })
        .assured("a held row encodes");
    let frame = encoder
        .finish(&limits)
        .assured("the held rows' frame finishes");
    StateInspection {
        entity: StateInspectionEntity::DomainNode(DomainNodeRef::node_in(
            name("events"),
            ModelKind::Reorderer,
            name::<nervix_models::ReordererName>("held"),
        )),
        result: StateInspectionResult::Table(StateTablePage {
            table: name("pending"),
            columns,
            frames: vec![frame],
            rows: 1,
            continuation: None,
            branch_failures: Vec::new(),
        }),
    }
}

/// The ordering key's columns keep their declared names beside a `state` column of the same name:
/// they round trip in their scope, text writes them as `ordering_key.<field>`, and a key column
/// that comes before a `state` column, or repeats a key field, makes no valid table.
#[test]
fn ordering_key_columns_keep_their_names_apart_from_state_columns() {
    let state = ordering_key_inspection();
    let original = outcome(state.clone());
    let decoded = round_trip_reply(&Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(original.clone())),
    });
    assert_eq!(decoded.body, ReplyBody::Command(Box::new(original)));
    let text = state.display_text().assured("the table renders text");
    assert!(text.contains("\"state.sequence\":7"), "{text}");
    assert!(text.contains("\"ordering_key.sequence\":-7"), "{text}");
    let json: serde_json::Value =
        serde_json::from_str(&state.to_json()).assured("the table renders valid JSON");
    assert_eq!(json["columns"][2]["scope"], "ordering_key");
    assert_eq!(json["columns"][2]["name"], "sequence");
    assert_eq!(json["columns"][2]["display_name"], "ordering_key.sequence");

    let StateInspectionResult::Table(table) = &state.result else {
        panic!("the fixture is a table");
    };
    assert!(table.valid_structure());
    let mut key_first = table.clone();
    key_first.columns.rotate_right(1);
    assert!(
        !key_first.valid_structure(),
        "a key column before the state columns"
    );
    let mut repeated = table.clone();
    repeated.columns.push(repeated.columns[2].clone());
    assert!(!repeated.valid_structure(), "a repeated key field");
}

/// A correlator's `left` table: the waiting record's own `id`, then the `id` field of the key it
/// waits under, which shares the record field's name in a scope of its own.
pub(crate) fn correlation_key_inspection() -> StateInspection {
    let limits = SessionLimits::DEFAULT;
    let column = |scope, field: &str, ty| StateTableColumn {
        scope,
        field: SchemaField {
            name: name(field),
            ty,
            optional: false,
            sensitive: false,
        },
    };
    let columns = vec![
        column(StateTableColumnScope::State, "id", ParseAsType::I64),
        column(
            StateTableColumnScope::CorrelationKey,
            "id",
            ParseAsType::I64,
        ),
    ];
    let mut encoder = StateRowsEncoder::unparametrized(&limits);
    encoder
        .push_row(|writer| {
            writer.push_i64(9)?;
            writer.push_i64(90)
        })
        .assured("a waiting record encodes");
    let frame = encoder
        .finish(&limits)
        .assured("the waiting records' frame finishes");
    StateInspection {
        entity: StateInspectionEntity::DomainNode(DomainNodeRef::node_in(
            name("events"),
            ModelKind::Correlator,
            name::<nervix_models::CorrelatorName>("pair"),
        )),
        result: StateInspectionResult::Table(StateTablePage {
            table: name("left"),
            columns,
            frames: vec![frame],
            rows: 1,
            continuation: None,
            branch_failures: Vec::new(),
        }),
    }
}

/// The correlation key's columns keep their declared names beside a `state` column of the same
/// name: they round trip in their scope, text writes them as `correlation_key.<field>`, and a table
/// whose key columns mix the correlation and ordering scopes is not valid.
#[test]
fn correlation_key_columns_keep_their_names_apart_from_state_columns() {
    let state = correlation_key_inspection();
    let original = outcome(state.clone());
    let decoded = round_trip_reply(&Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(original.clone())),
    });
    assert_eq!(decoded.body, ReplyBody::Command(Box::new(original)));
    let text = state.display_text().assured("the table renders text");
    assert!(text.contains("\"state.id\":9"), "{text}");
    assert!(text.contains("\"correlation_key.id\":90"), "{text}");
    let json: serde_json::Value =
        serde_json::from_str(&state.to_json()).assured("the table renders valid JSON");
    assert_eq!(json["columns"][1]["scope"], "correlation_key");
    assert_eq!(json["columns"][1]["name"], "id");
    assert_eq!(json["columns"][1]["display_name"], "correlation_key.id");

    let StateInspectionResult::Table(table) = &state.result else {
        panic!("the fixture is a table");
    };
    assert!(table.valid_structure());
    let mut mixed = table.clone();
    let mut ordering = mixed.columns[1].clone();
    ordering.scope = StateTableColumnScope::OrderingKey;
    ordering.field.name = name("sequence");
    mixed.columns.push(ordering);
    assert!(!mixed.valid_structure(), "key columns of two scopes");
}

#[test]
fn state_inspection_refusal_with_detail_round_trips_and_renders() {
    let refusal = StateInspection {
        entity: StateInspectionEntity::DomainNode(DomainNodeRef::node_in(
            name("billing"),
            ModelKind::Deduplicator,
            name::<nervix_models::DeduplicatorName>("seen"),
        )),
        result: StateInspectionResult::Rejected(StateInspectionRefusal::with_detail(
            StateInspectionRejection::UnknownTable,
            "unknown table 'bogus'; available tables: keys",
        )),
    };
    let original = outcome(refusal.clone());
    let decoded = round_trip_reply(&Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(original.clone())),
    });
    assert_eq!(decoded.body, ReplyBody::Command(Box::new(original)));
    let text = refusal.display_text().assured("refusal renders text");
    assert!(text.contains(
        "inspection refused: unknown_table: unknown table 'bogus'; available tables: keys\n"
    ));
    let json: serde_json::Value =
        serde_json::from_str(&refusal.to_json()).assured("refusal renders JSON");
    assert_eq!(json["outcome"], "rejected");
    assert_eq!(json["rejection"], "unknown_table");
    assert_eq!(
        json["detail"],
        "unknown table 'bogus'; available tables: keys"
    );
}

#[test]
fn bolero_malformed_state_table_frames_fail_typed() {
    let valid_reply = Reply {
        request_id: request(1),
        body: ReplyBody::Command(Box::new(outcome(state_table_inspection(
            true,
            7,
            Some("c".to_string()),
        )))),
    };
    let ReplyDelivery::Frame(encoded) = valid_reply
        .encode(&SessionLimits::DEFAULT)
        .assured("valid state table frame encodes")
    else {
        panic!("expected single frame");
    };
    let seed = encoded.into_bytes();

    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let limits = SessionLimits::DEFAULT;
            let raw = if bytes.is_empty() {
                bytes::Bytes::new()
            } else if bytes[0] & 1 == 0 {
                // Mutate a valid state-table frame at arbitrary offsets.
                let mut mutated = seed.to_vec();
                let len = mutated.len();
                for chunk in bytes[1..].chunks(2) {
                    if chunk.len() == 2 && len > 0 {
                        let offset = usize::from(chunk[0]) % len;
                        mutated[offset] ^= chunk[1].max(1);
                    }
                }
                bytes::Bytes::from(mutated)
            } else {
                bytes::Bytes::copy_from_slice(bytes)
            };
            if let Ok(verified) = VerifiedFrame::<ServerFrame>::verify(raw, &limits) {
                let _ = ServerMessage::decode(&verified);
            }
        });
}
