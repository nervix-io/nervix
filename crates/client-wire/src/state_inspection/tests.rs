//! Current inspection envelope round trips, exact cells and retained backing storage.

#[path = "published_tests.rs"]
pub(crate) mod published;

use std::num::NonZeroU64;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeIdentity, ClusterNodeIncarnation, CommandExecutionReference,
    DomainNodeRef, MAX_NAME_LEN, ModelKind, ParseAsType, SchemaField, Timestamp, Unit,
    WasmBranchStateInspection, WasmCheckpointCounts, WasmCheckpointState,
    WasmGuestStateDescription, WasmGuestStateField, WasmGuestStateRender,
    WasmGuestStateRenderStage, WasmGuestStateSection, WasmRecoveryCounts, WasmRecoveryInspection,
    WasmReplicaProgress, WasmSavedStateRejection, WasmStateGeneration, WasmStateInspectionFormat,
    WasmStateProgress, WasmStateRecoveryOutcome, WasmStateReset, WasmStateResetInspection,
    WasmStateResetReadiness, WasmStateResetReason, WasmStateResetScope,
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
                wasm: None,
            }],
            continuation: Some("one-opaque-position".to_string()),
            wasm_binding: None,
        }),
    }
}

fn reference(text: &str) -> CommandExecutionReference {
    CommandExecutionReference::parse(text).assured("the fixture reference follows the rule")
}

fn generation(value: u64) -> WasmStateGeneration {
    WasmStateGeneration::try_from(value).assured("the fixture generation is positive")
}

/// The diagnostic of the fixture's failed render.
pub(crate) const WASM_RENDER_DIAGNOSTIC: &str =
    "wasm processor 'counting_guest' state description failed (branch \
     0202020202020202020202020202020202020202020202020202020202020202, resource \
     'wasm_reset_guest' version 1 file 'processors/filter_even.wasm', export \
     'nervix_describe_state', saved state revision 3): wasm guest state description failed: wasm \
     guest reported global error: guest cannot describe its state";

/// The described section of the fixture's first branch: a required counter and an optional list.
pub(crate) fn wasm_guest_section() -> WasmGuestStateSection {
    WasmGuestStateSection {
        name: name("counters"),
        fields: vec![
            WasmGuestStateField {
                name: name("count"),
                ty: ParseAsType::U32,
                optional: false,
            },
            WasmGuestStateField {
                name: name("window"),
                ty: ParseAsType::Vec {
                    element: Box::new(ParseAsType::Datetime),
                },
                optional: true,
            },
        ],
        rows: 1,
    }
}

fn replica(node: &str, revision: u64) -> WasmReplicaProgress {
    WasmReplicaProgress {
        node: name(node),
        replicated_revision: NonZeroU64::new(revision),
    }
}

/// A WASM processor's state read: one partition unit with two replicas whose latest reset of one
/// branch is ready. One branch's newest save is on its owner's disk and on one replica, and its
/// guest describes one section. The other branch's is on its way to the disk and to both replicas,
/// one of which holds nothing yet; its guest could not save after its last callback, its render
/// failed and it recorded a recovery.
pub(crate) fn wasm_inspection() -> StateInspection {
    let mut reset = WasmStateReset::publishing(
        reference("0192d4e4-7b36-7c3e-9f00-5b2d8c3a1e44"),
        WasmStateResetScope::Branch(BranchKeyFingerprint::new([1; 32])),
        WasmStateResetReason::Transaction,
        generation(2),
    );
    reset.mark_ready();
    let counts = StateInspectionCounts {
        branches: 3,
        rows: 0,
        bytes: 0,
        resident_memory: None,
    };
    StateInspection {
        entity: DomainNodeRef::node_in(
            name("sales"),
            ModelKind::WasmProcessor,
            name::<nervix_models::WasmProcessorName>("counting_guest"),
        )
        .into(),
        result: StateInspectionResult::Page(StateInspectionPage {
            counts,
            unit_count: 1,
            units: vec![StateInspectionUnit {
                unit: Unit::partition(1),
                owner: name("node_a"),
                replicas: vec![name("node_b"), name("node_c")],
                origin: StateInspectionOrigin {
                    node: ClusterNodeIdentity::new(name("node_a"), ClusterNodeIncarnation::new(17)),
                    fingerprint: [41; 32],
                    generation: 2,
                    revision: 4,
                    stage: StateInspectionStage::Live,
                },
                counts,
                sections: Vec::new(),
                wasm: Some(WasmUnitStateInspection {
                    default_generation: generation(1),
                    reset: Some(WasmStateResetInspection {
                        reset,
                        readiness: WasmStateResetReadiness::Ready,
                    }),
                    entries: 3,
                    checkpoints: WasmCheckpointCounts {
                        total: 2,
                        empty: 0,
                        awaiting_storage: 1,
                        awaiting_replicas: 2,
                        failed: 1,
                    },
                    progress: WasmStateProgress {
                        published_revision: NonZeroU64::new(4),
                        persisted_revision: NonZeroU64::new(4),
                        replicas: vec![replica("node_b", 4), replica("node_c", 3)],
                    },
                    recoveries: WasmRecoveryCounts {
                        recovered: 1,
                        ..WasmRecoveryCounts::default()
                    },
                    branches: vec![
                        WasmBranchStateInspection {
                            branch: Some(BranchKeyFingerprint::new([1; 32])),
                            checkpoint: Some(WasmCheckpointState {
                                generation: generation(2),
                                published_revision: NonZeroU64::new(4),
                                persisted_revision: NonZeroU64::new(4),
                                replicas: vec![replica("node_b", 4), replica("node_c", 3)],
                                latest_save_failed: false,
                            }),
                            recovery: None,
                            description: Some(WasmGuestStateDescription {
                                generation: generation(2),
                                revision: NonZeroU64::new(4),
                                render: WasmGuestStateRender::Described {
                                    sections: vec![wasm_guest_section()],
                                },
                            }),
                        },
                        WasmBranchStateInspection {
                            branch: Some(BranchKeyFingerprint::new([2; 32])),
                            checkpoint: Some(WasmCheckpointState {
                                generation: generation(1),
                                published_revision: NonZeroU64::new(3),
                                persisted_revision: NonZeroU64::new(2),
                                replicas: vec![replica("node_b", 2), replica("node_c", 0)],
                                latest_save_failed: true,
                            }),
                            recovery: Some(WasmRecoveryInspection {
                                generation: generation(1),
                                rejection: WasmSavedStateRejection::ApplicationState,
                                request: reference("recovery-0001"),
                                outcome: WasmStateRecoveryOutcome::Recovered,
                            }),
                            description: Some(WasmGuestStateDescription {
                                generation: generation(1),
                                revision: NonZeroU64::new(3),
                                render: WasmGuestStateRender::Failed {
                                    stage: WasmGuestStateRenderStage::StateDescription,
                                    diagnostic: WASM_RENDER_DIAGNOSTIC.to_string(),
                                },
                            }),
                        },
                    ],
                }),
            }],
            continuation: Some("next-wasm-position".to_string()),
            wasm_binding: Some(WasmStateBinding {
                resource: name("wasm_reset_guest"),
                version: 1,
                file: "processors/filter_even.wasm".to_string(),
            }),
        }),
    }
}

/// The current wire records of a typed WASM read, for reply round trips and peer validation tests.
pub(crate) fn wasm_records(
    state: StateInspection,
    format: WasmStateInspectionFormat,
    statement: u64,
    cursor: &str,
) -> Vec<WasmStateRecord> {
    let StateInspectionEntity::DomainNode(entity) = state.entity else {
        panic!("WASM entity")
    };
    let StateInspectionResult::Page(page) = state.result else {
        panic!("WASM page")
    };
    let mut records = vec![WasmStateRecord::Started {
        entity,
        binding: page.wasm_binding.assured("WASM binding"),
        unit_count: page.unit_count,
        statement,
        format,
    }];
    for mut unit in page.units {
        let unit_id = unit.unit;
        let state = unit.wasm.as_mut().assured("WASM unit");
        let entries = std::mem::take(&mut state.branches);
        records.push(WasmStateRecord::Unit(Box::new(unit)));
        records.extend(entries.into_iter().map(|entry| WasmStateRecord::Branch {
            unit: unit_id,
            entry: Box::new(entry),
            continuation: cursor.to_owned(),
        }));
    }
    records.push(WasmStateRecord::Completed {
        counts: page.counts,
        continuation: page.continuation,
    });
    records
}

fn round_trip_wasm_state(state: StateInspection) -> crate::CommandOutcome {
    let mut buffered = BufferedWasmStateRead::default();
    let limits = SessionLimits::DEFAULT;
    for record in wasm_records(
        state,
        WasmStateInspectionFormat::Jsonl,
        0,
        "each-entry-position",
    ) {
        let body = ReplyBody::WasmStateRecord(Box::new(record));
        let decoded = round_trip_reply(&Reply {
            request_id: request(1),
            body: body.clone(),
        });
        assert_eq!(decoded.body, body);
        let ReplyBody::WasmStateRecord(record) = decoded.body else {
            panic!("a state record")
        };
        buffered
            .push(*record, &limits)
            .assured("the complete read is ordered and bounded");
    }
    let mut outcome = command_outcome(CommandDisposition::Completed {
        already_existed: false,
    });
    outcome.statements.clear();
    buffered
        .finish(&mut outcome)
        .assured("the terminal result completes the read");
    outcome
}

#[test]
fn a_wasm_read_announces_its_requested_presentation() {
    for &format in super::stream::ALL_WASM_INSPECTION_FORMATS {
        let records = wasm_records(wasm_inspection(), format, 7, "position");
        let body = ReplyBody::WasmStateRecord(Box::new(records[0].clone()));
        let reply = Reply {
            request_id: request(1),
            body,
        };
        assert_eq!(round_trip_reply(&reply), reply);
    }
}

#[test]
fn a_stream_checks_branch_order_and_counts_without_buffering_the_page() {
    let records = wasm_records(
        wasm_inspection(),
        WasmStateInspectionFormat::Jsonl,
        0,
        "resume",
    );
    let [started, unit, first, second, completed] = records.as_slice() else {
        panic!("the sample has one unit and two returned branches");
    };
    let limits = SessionLimits::DEFAULT;
    let mut read = WasmStateReadSequence::default();
    assert!(read.accept(first, &limits).is_err());
    for record in [started, unit, second] {
        read.accept(record, &limits)
            .assured("an ordered read prefix");
    }
    assert!(read.accept(first, &limits).is_err());
    let wrong_counts = WasmStateRecord::Completed {
        counts: StateInspectionCounts::default(),
        continuation: None,
    };
    assert!(read.accept(&wrong_counts, &limits).is_err());
    read.accept(completed, &limits)
        .assured("a completed page keeps complete counts even when a branch was omitted");
    assert!(read.accept(completed, &limits).is_err());
}

#[test]
fn a_cut_wasm_read_keeps_its_completed_records_and_typed_refusal() {
    let state = wasm_inspection();
    let mut read = BufferedWasmStateRead::default();
    let records = wasm_records(state.clone(), WasmStateInspectionFormat::Jsonl, 0, "resume");
    for record in records.into_iter().take(3) {
        read.push(record, &SessionLimits::DEFAULT)
            .assured("the read delivered its first branch");
    }
    let refusal = StateInspection {
        entity: state.entity,
        result: StateInspectionResult::Rejected(StateInspectionRejection::Deadline.into()),
    };
    let mut terminal = command_outcome(CommandDisposition::Failed);
    terminal.statements.clear();
    terminal.message = serde_json::to_string(&refusal).assured("a refusal is one JSON line");
    terminal.state = Some(Box::new(refusal.clone()));
    read.finish(&mut terminal)
        .assured("the terminal refusal completes the command");
    assert_eq!(terminal.state.as_deref(), Some(&refusal));
    let records: Vec<serde_json::Value> = terminal
        .message
        .lines()
        .map(|line| serde_json::from_str(line).assured("each complete record parses independently"))
        .collect();
    assert_eq!(records.len(), 4);
    assert_eq!(records[0]["type"], "read");
    assert_eq!(records[1]["type"], "unit");
    assert_eq!(records[2]["type"], "branch");
    assert_eq!(records[2]["continuation"], "resume");
    assert_eq!(records[3]["rejection"], "deadline");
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
                wasm: None,
            }],
            continuation: None,
            wasm_binding: None,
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
        wasm_inspection(),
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
            match arbitrary.entropy().byte() % 5 {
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
fn a_wasm_state_stream_round_trips_every_typed_fact_beside_its_json_lines_and_text() {
    let original = wasm_inspection();
    let decoded = round_trip_wasm_state(original.clone());
    let lines: Vec<serde_json::Value> = decoded
        .message
        .lines()
        .map(|line| serde_json::from_str(line).assured("every complete line is one JSON document"))
        .collect();
    assert_eq!(
        lines
            .iter()
            .map(|value| value["type"].as_str().assured("a record type"))
            .collect::<Vec<_>>(),
        ["read", "unit", "branch", "branch", "complete"]
    );
    assert_eq!(lines[2]["continuation"], "each-entry-position");
    assert_eq!(lines[4]["continuation"], "next-wasm-position");
    let state = decoded.state.assured("the command inspected state");
    assert_eq!(*state, original);
    let json: serde_json::Value = serde_json::from_str(&state.to_json())
        .assured("a typed read can be projected as one document");
    assert_eq!(json["wasm_binding"]["resource"], "wasm_reset_guest");
    assert_eq!(json["wasm_binding"]["version"], 1);
    let wasm = &json["units"][0]["wasm"];
    assert_eq!(wasm["default_generation"], 1);
    assert_eq!(wasm["entries"], 3);
    assert_eq!(wasm["reset"]["scope"]["kind"], "branch");
    assert_eq!(wasm["reset"]["scope"]["branch"], "01".repeat(32));
    assert_eq!(wasm["reset"]["phase"], "ready");
    assert_eq!(wasm["reset"]["reason"], "transaction");
    assert_eq!(wasm["reset"]["readiness"], "ready");
    assert_eq!(
        wasm["checkpoints"],
        serde_json::json!({
            "total": 2,
            "empty": 0,
            "awaiting_storage": 1,
            "awaiting_replicas": 2,
            "failed": 1,
        })
    );
    assert_eq!(wasm["published_revision"], 4);
    assert_eq!(wasm["persisted_revision"], 4);
    assert_eq!(
        wasm["replicas"],
        serde_json::json!([
            { "node": "node_b", "replicated_revision": 4 },
            { "node": "node_c", "replicated_revision": 3 },
        ])
    );
    assert_eq!(wasm["recoveries"]["recovered"], 1);
    assert_eq!(wasm["branches"][0]["recovery"], serde_json::Value::Null);
    assert_eq!(
        wasm["branches"][1]["checkpoint"],
        serde_json::json!({
            "generation": 1,
            "published_revision": 3,
            "persisted_revision": 2,
            "replicas": [
                { "node": "node_b", "replicated_revision": 2 },
                { "node": "node_c", "replicated_revision": null },
            ],
            "latest_save_failed": true,
        })
    );
    assert_eq!(
        wasm["branches"][1]["recovery"]["rejection"],
        "application_state"
    );
    assert_eq!(wasm["branches"][1]["recovery"]["outcome"], "recovered");
    let described = &wasm["branches"][0]["description"];
    assert_eq!(described["generation"], 2);
    assert_eq!(described["revision"], 4);
    assert_eq!(described["outcome"], "described");
    assert_eq!(described["failure"], serde_json::Value::Null);
    let section = &described["sections"][0];
    assert_eq!(section["name"], "counters");
    assert_eq!(section["rows"], 1);
    assert_eq!(section["fields"][0]["name"], "count");
    assert_eq!(section["fields"][0]["type"], "U32");
    assert_eq!(section["fields"][0]["optional"], false);
    assert_eq!(section["fields"][0]["sensitive"], true);
    assert_eq!(section["fields"][1]["type"], "VEC<DATETIME>");
    assert_eq!(section["fields"][1]["optional"], true);
    assert_eq!(section["fields"][1]["sensitive"], true);
    let failed = &wasm["branches"][1]["description"];
    assert_eq!(failed["generation"], 1);
    assert_eq!(failed["revision"], 3);
    assert_eq!(failed["outcome"], "failed");
    assert_eq!(failed["sections"], serde_json::Value::Null);
    assert_eq!(failed["failure"]["stage"], "state_description");
    assert_eq!(failed["failure"]["diagnostic"], WASM_RENDER_DIAGNOSTIC);
    let text = state.display_text().assured("WASM facts render");
    let described_line = format!(
        "guest state branch={} generation=2 revision=4: values withheld, guest state is always \
         sensitive",
        "01".repeat(32)
    );
    let section_line = format!(
        "guest section branch={} name=counters rows=1 fields=count U32, window VEC<DATETIME> \
         OPTIONAL",
        "01".repeat(32)
    );
    let failed_line = format!(
        "guest state branch={} generation=1 revision=3: render failed at STATE_DESCRIPTION: \
         {WASM_RENDER_DIAGNOSTIC}",
        "02".repeat(32)
    );
    for line in [
        "binding: resource=wasm_reset_guest version=1 file=processors/filter_even.wasm",
        "state default generation: 1\nstate reset: READY, branch, generation 2\nstate reset \
         reason: TRANSACTION\nstate reset readiness: READY",
        "rejected state recoveries: attempted=0 recovered=1 failed=0\nstate structures: 2",
        "checkpoints awaiting local storage: 1\ncheckpoints awaiting replicas: 2\nfailed \
         checkpoints: 1",
        "published revision: 4\npersisted revision: 4\nreplica node_b replicated revision: \
         4\nreplica node_c replicated revision: 3",
        "generation=2 published_revision=4 persisted_revision=4 \
         replicated_revisions=node_b:4,node_c:3 latest_save_failed=false",
        "generation=1 published_revision=3 persisted_revision=2 \
         replicated_revisions=node_b:2,node_c:none latest_save_failed=true",
        "generation=1, application state rejected, recovered",
        &described_line,
        &section_line,
        &failed_line,
        "continuation: next-wasm-position",
    ] {
        assert!(text.contains(line), "{line} in {text}");
    }
}

#[test]
fn every_render_stage_has_a_lossless_wire_variant_and_a_section_keeps_every_field() {
    let mut cases = Vec::new();
    for &stage in wasm::ALL_WASM_GUEST_STATE_RENDER_STAGES {
        let mut state = wasm_inspection();
        let StateInspectionResult::Page(page) = &mut state.result else {
            panic!("page");
        };
        let unit = page.units[0].wasm.as_mut().assured("WASM facts");
        unit.branches[0].description = Some(WasmGuestStateDescription {
            generation: generation(2),
            revision: None,
            render: WasmGuestStateRender::Failed {
                stage,
                diagnostic: "render failed".to_string(),
            },
        });
        cases.push(state);
    }
    let mut every_type = wasm_inspection();
    let StateInspectionResult::Page(page) = &mut every_type.result else {
        panic!("page");
    };
    let unit = page.units[0].wasm.as_mut().assured("WASM facts");
    let mut fields = Vec::new();
    // A guest declares no DECIMAL, so its description names every scalar type without parameters.
    for (index, kind) in nervix_models::ScalarKind::ALL.into_iter().enumerate() {
        let Some(ty) = kind.parameterless() else {
            continue;
        };
        fields.push(WasmGuestStateField {
            name: name(&format!("scalar_{index}")),
            ty,
            optional: index % 2 == 0,
        });
    }
    fields.push(WasmGuestStateField {
        name: name("nested"),
        ty: ParseAsType::Array {
            element: Box::new(ParseAsType::Vec {
                element: Box::new(ParseAsType::Bytes),
            }),
            len: std::num::NonZeroU32::new(3).assured("a literal array length"),
        },
        optional: false,
    });
    unit.branches[0].description = Some(WasmGuestStateDescription {
        generation: generation(2),
        revision: NonZeroU64::new(4),
        render: WasmGuestStateRender::Described {
            sections: vec![
                WasmGuestStateSection {
                    name: name("every_type"),
                    fields,
                    rows: usize::from(u16::MAX),
                },
                wasm_guest_section(),
            ],
        },
    });
    cases.push(every_type);
    let mut no_state = wasm_inspection();
    let StateInspectionResult::Page(page) = &mut no_state.result else {
        panic!("page");
    };
    let unit = page.units[0].wasm.as_mut().assured("WASM facts");
    unit.branches[0].description = Some(WasmGuestStateDescription {
        generation: generation(2),
        revision: NonZeroU64::new(4),
        render: WasmGuestStateRender::Described {
            sections: Vec::new(),
        },
    });
    cases.push(no_state);
    for state in cases {
        assert_eq!(
            round_trip_wasm_state(state.clone()).state.as_deref(),
            Some(&state)
        );
    }
}

#[test]
fn a_description_beside_no_checkpoint_is_refused() {
    let mut orphaned = wasm_inspection();
    let StateInspectionResult::Page(page) = &mut orphaned.result else {
        panic!("page");
    };
    let unit = page.units[0].wasm.as_mut().assured("WASM facts");
    unit.branches[1].checkpoint = None;
    assert!(encoded_wasm_branch_entry_bytes(&unit.branches[1], &SessionLimits::DEFAULT).is_err());
}

#[test]
fn an_entry_measures_its_description_on_top_of_its_own_facts() {
    let limits = SessionLimits::DEFAULT;
    let state = wasm_inspection();
    let StateInspectionResult::Page(page) = &state.result else {
        panic!("page");
    };
    let unit = page.units[0].wasm.as_ref().assured("WASM facts");
    let described = unit.branches[0].clone();
    let mut bare = described.clone();
    bare.description = None;
    let described_bytes =
        encoded_wasm_branch_entry_bytes(&described, &limits).assured("a bounded entry encodes");
    let bare_bytes =
        encoded_wasm_branch_entry_bytes(&bare, &limits).assured("a bounded entry encodes");
    assert!(bare_bytes <= max_encoded_wasm_branch_entry_bytes(2));
    assert!(described_bytes > bare_bytes);
}

#[test]
fn every_wasm_save_reset_and_recovery_variant_has_a_lossless_wire_variant() {
    let mut cases = Vec::new();
    for latest_save_failed in [false, true] {
        for &readiness in wasm::ALL_WASM_RESET_READINESS {
            let mut state = wasm_inspection();
            let StateInspectionResult::Page(page) = &mut state.result else {
                panic!("page");
            };
            let unit = page.units[0].wasm.as_mut().assured("WASM facts");
            unit.branches[0]
                .checkpoint
                .as_mut()
                .assured("a checkpoint")
                .latest_save_failed = latest_save_failed;
            unit.reset.as_mut().assured("a reset").readiness = readiness;
            cases.push(state);
        }
    }
    for &reason in wasm::ALL_WASM_RESET_REASONS {
        for scope in [
            WasmStateResetScope::Unparametrized,
            WasmStateResetScope::Branch(BranchKeyFingerprint::new([9; 32])),
            WasmStateResetScope::AllBranches,
        ] {
            for &phase in wasm::ALL_WASM_RESET_PHASES {
                let mut state = wasm_inspection();
                let StateInspectionResult::Page(page) = &mut state.result else {
                    panic!("page");
                };
                let unit = page.units[0].wasm.as_mut().assured("WASM facts");
                let mut reset = WasmStateReset::publishing(
                    reference("reset-0002"),
                    scope,
                    reason,
                    generation(2),
                );
                if phase == nervix_models::WasmStateResetPhase::Ready {
                    reset.mark_ready();
                }
                unit.reset.as_mut().assured("a reset").reset = reset;
                cases.push(state);
            }
        }
    }
    for &outcome_kind in wasm::ALL_WASM_RECOVERY_OUTCOMES {
        for &rejection in wasm::ALL_WASM_SAVED_STATE_REJECTIONS {
            let mut state = wasm_inspection();
            let StateInspectionResult::Page(page) = &mut state.result else {
                panic!("page");
            };
            let unit = page.units[0].wasm.as_mut().assured("WASM facts");
            let recovery = unit.branches[1].recovery.as_mut().assured("a recovery");
            recovery.outcome = outcome_kind;
            recovery.rejection = rejection;
            cases.push(state);
        }
    }
    let mut unparametrized = wasm_inspection();
    let StateInspectionResult::Page(page) = &mut unparametrized.result else {
        panic!("page");
    };
    let unit = page.units[0].wasm.as_mut().assured("WASM facts");
    unit.reset = None;
    unit.branches.truncate(1);
    unit.branches[0].branch = None;
    unit.progress = WasmStateProgress {
        published_revision: None,
        persisted_revision: None,
        replicas: Vec::new(),
    };
    unit.branches[0].checkpoint = Some(WasmCheckpointState {
        generation: generation(u64::MAX),
        published_revision: None,
        persisted_revision: None,
        replicas: Vec::new(),
        latest_save_failed: false,
    });
    cases.push(unparametrized);
    for state in cases {
        assert_eq!(
            round_trip_wasm_state(state.clone()).state.as_deref(),
            Some(&state)
        );
    }
}

#[test]
fn wasm_branch_entries_are_strictly_ordered_bounded_and_carry_state() {
    let mut reordered = wasm_inspection();
    let StateInspectionResult::Page(page) = &mut reordered.result else {
        panic!("page");
    };
    page.units[0]
        .wasm
        .as_mut()
        .assured("WASM facts")
        .branches
        .reverse();
    let mut overcounted = wasm_inspection();
    let StateInspectionResult::Page(page) = &mut overcounted.result else {
        panic!("page");
    };
    page.units[0].wasm.as_mut().assured("WASM facts").entries = 1;
    for state in [reordered, overcounted] {
        let mut read = BufferedWasmStateRead::default();
        let records = wasm_records(state, WasmStateInspectionFormat::Text, 0, "position");
        assert!(
            records
                .into_iter()
                .try_for_each(|record| read.push(record, &SessionLimits::DEFAULT))
                .is_err()
        );
    }
}

#[test]
fn every_largest_wasm_branch_entry_fits_its_encoded_bound() {
    let limits = SessionLimits::DEFAULT;
    let longest = reference(&"r".repeat(128));
    let count = 64_usize;
    for index in 0..count {
        let assigned = index % 9;
        let mut replicas = Vec::with_capacity(assigned);
        for replica in 0..assigned {
            replicas.push(WasmReplicaProgress {
                node: name(&format!("{}{replica}", "n".repeat(MAX_NAME_LEN - 1))),
                replicated_revision: Some(NonZeroU64::MAX),
            });
        }
        let mut fingerprint = [0xff; 32];
        fingerprint[..8].copy_from_slice(
            &u64::try_from(index)
                .assured("an index fits u64")
                .to_be_bytes(),
        );
        let entry = WasmBranchStateInspection {
            branch: Some(BranchKeyFingerprint::new(fingerprint)),
            checkpoint: Some(WasmCheckpointState {
                generation: generation(u64::MAX),
                published_revision: Some(NonZeroU64::MAX),
                persisted_revision: Some(NonZeroU64::MAX),
                replicas,
                latest_save_failed: true,
            }),
            recovery: Some(WasmRecoveryInspection {
                generation: generation(u64::MAX),
                rejection: WasmSavedStateRejection::SnapshotEnvelope,
                request: longest.clone(),
                outcome: WasmStateRecoveryOutcome::Attempted,
            }),
            description: None,
        };
        let bytes = encoded_wasm_branch_entry_bytes(&entry, &limits).assured("a bounded entry");
        let bound = max_encoded_wasm_branch_entry_bytes(assigned);
        assert!(
            bytes <= bound,
            "a largest entry with {assigned} replicas took {bytes} of {bound} bytes"
        );
    }
}

/// Hand-built unit and branch tables to test what a peer can send that the encoder never writes.
struct CraftedUnit {
    default_generation: u64,
    reset: Option<CraftedReset>,
    entries: u64,
    progress: CraftedProgress,
    branches: Vec<CraftedEntry>,
}

/// The revisions of a unit or of a branch's newest save, with one replica.
struct CraftedProgress {
    published_revision: u64,
    persisted_revision: u64,
    replica: &'static str,
    replicated_revision: u64,
}

impl CraftedProgress {
    fn valid() -> Self {
        Self {
            published_revision: 3,
            persisted_revision: 2,
            replica: "node_b",
            replicated_revision: 1,
        }
    }

    fn replicas<'fbb>(
        &self,
        fbb: &mut flatbuffers::FlatBufferBuilder<'fbb>,
    ) -> flatbuffers::WIPOffset<
        flatbuffers::Vector<
            'fbb,
            flatbuffers::ForwardsUOffset<crate::wire::WasmReplicaFacts<'fbb>>,
        >,
    > {
        let node = fbb.create_string(self.replica);
        let replica = crate::wire::WasmReplicaFacts::create(
            fbb,
            &crate::wire::WasmReplicaFactsArgs {
                node: Some(node),
                replicated_revision: Some(self.replicated_revision),
            },
        );
        fbb.create_vector(&[replica])
    }
}

struct CraftedReset {
    generation: u64,
    scope: crate::wire::WasmStateScope,
}

struct CraftedEntry {
    branch: u8,
    checkpoint: Option<CraftedCheckpoint>,
    recovery_generation: Option<u64>,
    /// A guest-state description of one `counters` section whose one `count` field is sensitive
    /// as given, or none.
    guest_field_sensitive: Option<bool>,
}

struct CraftedCheckpoint {
    generation: u64,
    progress: CraftedProgress,
}

impl CraftedUnit {
    /// Two ordered branch entries with a checkpoint and a recovery, and a ready unparametrized reset.
    fn valid() -> Self {
        Self {
            default_generation: 1,
            reset: Some(CraftedReset {
                generation: 2,
                scope: crate::wire::WasmStateScope::WasmUnparametrizedScope,
            }),
            entries: 2,
            progress: CraftedProgress::valid(),
            branches: vec![
                CraftedEntry {
                    branch: 1,
                    checkpoint: Some(CraftedCheckpoint {
                        generation: 2,
                        progress: CraftedProgress::valid(),
                    }),
                    recovery_generation: None,
                    guest_field_sensitive: Some(true),
                },
                CraftedEntry {
                    branch: 2,
                    checkpoint: None,
                    recovery_generation: Some(1),
                    guest_field_sensitive: None,
                },
            ],
        }
    }

    fn decode(
        &self,
    ) -> Result<WasmUnitStateInspection, error_stack::Report<crate::WireDecodeError>> {
        use crate::wire;
        let mut fbb = flatbuffers::FlatBufferBuilder::new();
        let reset = match &self.reset {
            Some(crafted) => {
                let request = fbb.create_string("reset-0003");
                let scope = wire::WasmUnparametrizedScope::create(
                    &mut fbb,
                    &wire::WasmUnparametrizedScopeArgs {},
                );
                Some(wire::WasmResetFacts::create(
                    &mut fbb,
                    &wire::WasmResetFactsArgs {
                        request: Some(request),
                        scope_type: crafted.scope,
                        scope: Some(scope.as_union_value()),
                        phase: Some(wire::WasmResetPhase::Ready),
                        reason: Some(wire::WasmResetReason::Operator),
                        generation: crafted.generation,
                        readiness: Some(wire::WasmResetReadiness::Ready),
                    },
                ))
            }
            None => None,
        };
        let mut branches = Vec::new();
        for crafted in &self.branches {
            let mut fbb = flatbuffers::FlatBufferBuilder::new();
            let bytes = fbb.create_vector(&[crafted.branch; 32]);
            let branch =
                wire::Fingerprint::create(&mut fbb, &wire::FingerprintArgs { bytes: Some(bytes) });
            let checkpoint = match &crafted.checkpoint {
                Some(checkpoint) => {
                    let progress = &checkpoint.progress;
                    let replicas = progress.replicas(&mut fbb);
                    Some(wire::WasmCheckpointFacts::create(
                        &mut fbb,
                        &wire::WasmCheckpointFactsArgs {
                            generation: checkpoint.generation,
                            published_revision: Some(progress.published_revision),
                            persisted_revision: Some(progress.persisted_revision),
                            replicas: Some(replicas),
                            latest_save_failed: false,
                        },
                    ))
                }
                None => None,
            };
            let recovery = match crafted.recovery_generation {
                Some(generation) => {
                    let request = fbb.create_string("recovery-0003");
                    Some(wire::WasmRecoveryFacts::create(
                        &mut fbb,
                        &wire::WasmRecoveryFactsArgs {
                            generation,
                            rejection: Some(wire::WasmSavedStateRejection::ApplicationState),
                            request: Some(request),
                            outcome: Some(wire::WasmRecoveryOutcome::Recovered),
                        },
                    ))
                }
                None => None,
            };
            let description = match crafted.guest_field_sensitive {
                Some(sensitive) => {
                    let scalar = wire::ScalarFieldType::create(
                        &mut fbb,
                        &wire::ScalarFieldTypeArgs {
                            scalar: Some(wire::ScalarType::U32),
                        },
                    );
                    let field_type = wire::FieldType::create(
                        &mut fbb,
                        &wire::FieldTypeArgs {
                            shape_type: wire::FieldTypeShape::ScalarFieldType,
                            shape: Some(scalar.as_union_value()),
                        },
                    );
                    let field_name = fbb.create_string("count");
                    let field = wire::RowField::create(
                        &mut fbb,
                        &wire::RowFieldArgs {
                            name: Some(field_name),
                            field_type: Some(field_type),
                            nullable: false,
                            sensitive,
                        },
                    );
                    let fields = fbb.create_vector(&[field]);
                    let section_name = fbb.create_string("counters");
                    let section = wire::WasmGuestStateSection::create(
                        &mut fbb,
                        &wire::WasmGuestStateSectionArgs {
                            name: Some(section_name),
                            fields: Some(fields),
                            rows: 1,
                        },
                    );
                    let sections = fbb.create_vector(&[section]);
                    let described = wire::WasmGuestStateSections::create(
                        &mut fbb,
                        &wire::WasmGuestStateSectionsArgs {
                            sections: Some(sections),
                        },
                    );
                    Some(wire::WasmGuestStateDescription::create(
                        &mut fbb,
                        &wire::WasmGuestStateDescriptionArgs {
                            generation: 2,
                            revision: Some(3),
                            render_type: wire::WasmGuestStateRender::WasmGuestStateSections,
                            render: Some(described.as_union_value()),
                        },
                    ))
                }
                None => None,
            };
            let entry = wire::WasmBranchStateFacts::create(
                &mut fbb,
                &wire::WasmBranchStateFactsArgs {
                    branch: Some(branch),
                    checkpoint,
                    recovery,
                    description,
                },
            );
            fbb.finish_minimal(entry);
            let table = flatbuffers::root::<wire::WasmBranchStateFacts>(fbb.finished_data())
                .assured("the branch table verifies");
            branches.push(wasm::decode_entry(
                crate::codec::Decoder::new(&SessionLimits::DEFAULT),
                table,
            )?);
        }
        let checkpoints = wire::WasmCheckpointCounts::create(
            &mut fbb,
            &wire::WasmCheckpointCountsArgs {
                total: 1,
                empty: 0,
                awaiting_storage: 1,
                awaiting_replicas: 1,
                failed: 0,
            },
        );
        let replicas = self.progress.replicas(&mut fbb);
        let progress = wire::WasmProgressFacts::create(
            &mut fbb,
            &wire::WasmProgressFactsArgs {
                published_revision: Some(self.progress.published_revision),
                persisted_revision: Some(self.progress.persisted_revision),
                replicas: Some(replicas),
            },
        );
        let recoveries = wire::WasmRecoveryCounts::create(
            &mut fbb,
            &wire::WasmRecoveryCountsArgs {
                attempted: 0,
                recovered: 1,
                failed: 0,
            },
        );
        let unit = wire::WasmUnitStateFacts::create(
            &mut fbb,
            &wire::WasmUnitStateFactsArgs {
                default_generation: self.default_generation,
                reset,
                entries: self.entries,
                checkpoints: Some(checkpoints),
                progress: Some(progress),
                recoveries: Some(recoveries),
            },
        );
        fbb.finish_minimal(unit);
        let table = flatbuffers::root::<wire::WasmUnitStateFacts>(fbb.finished_data())
            .assured("every table above is complete, so the buffer verifies");
        let mut state =
            wasm::decode_unit(crate::codec::Decoder::new(&SessionLimits::DEFAULT), table)?;
        state.branches = branches;
        Ok(state)
    }

    fn refusal(&self) -> crate::WireDecodeError {
        match self.decode() {
            Ok(decoded) => panic!("a malformed unit decoded: {decoded:?}"),
            Err(error) => error.current_context().clone(),
        }
    }
}

#[test]
fn a_peer_wasm_unit_table_is_refused_for_what_the_encoder_never_writes() {
    let decoded = CraftedUnit::valid()
        .decode()
        .assured("the well-formed hand-built unit decodes");
    assert_eq!(decoded.entries, 2);
    assert_eq!(decoded.branches.len(), 2);
    assert!(decoded.reset.is_some());
    let description = decoded.branches[0]
        .description
        .as_ref()
        .assured("the first entry carries a description");
    assert_eq!(description.sections()[0].fields[0].ty, ParseAsType::U32);

    // Guest state is always sensitive, so a guest section field a peer marks otherwise is refused.
    let mut public_guest_field = CraftedUnit::valid();
    public_guest_field.branches[0].guest_field_sensitive = Some(false);
    assert_eq!(
        public_guest_field.refusal(),
        crate::WireDecodeError::InvalidValue {
            field: "WasmGuestStateSection.fields",
            kind: "sensitive guest section field",
        }
    );

    let generation = |field| crate::WireDecodeError::InvalidValue {
        field,
        kind: "nonzero WASM state generation",
    };
    let zero_default = CraftedUnit {
        default_generation: 0,
        ..CraftedUnit::valid()
    };
    assert_eq!(
        zero_default.refusal(),
        generation("WasmUnitStateFacts.default_generation")
    );
    let mut zero_reset = CraftedUnit::valid();
    if let Some(reset) = &mut zero_reset.reset {
        reset.generation = 0;
    }
    assert_eq!(
        zero_reset.refusal(),
        generation("WasmResetFacts.generation")
    );
    let mut undeclared_scope = CraftedUnit::valid();
    if let Some(reset) = &mut undeclared_scope.reset {
        reset.scope = crate::wire::WasmStateScope(9);
    }
    assert_eq!(
        undeclared_scope.refusal(),
        crate::WireDecodeError::UnknownUnionVariant {
            field: "WasmResetFacts.scope",
            discriminant: 9,
        }
    );
    let mut zero_checkpoint = CraftedUnit::valid();
    zero_checkpoint.branches[0].checkpoint = Some(CraftedCheckpoint {
        generation: 0,
        progress: CraftedProgress::valid(),
    });
    assert_eq!(
        zero_checkpoint.refusal(),
        generation("WasmCheckpointFacts.generation")
    );
    // A revision a copy holds is never zero, whichever copy it names: an absent one is absent.
    let zero_published = CraftedProgress {
        published_revision: 0,
        ..CraftedProgress::valid()
    };
    let zero_persisted = CraftedProgress {
        persisted_revision: 0,
        ..CraftedProgress::valid()
    };
    let zero_replicated = CraftedProgress {
        replicated_revision: 0,
        ..CraftedProgress::valid()
    };
    for (progress, of_checkpoint, of_unit) in [
        (
            zero_published,
            "WasmCheckpointFacts.published_revision",
            "WasmProgressFacts.published_revision",
        ),
        (
            zero_persisted,
            "WasmCheckpointFacts.persisted_revision",
            "WasmProgressFacts.persisted_revision",
        ),
        (
            zero_replicated,
            "WasmReplicaFacts.replicated_revision",
            "WasmReplicaFacts.replicated_revision",
        ),
    ] {
        let unit = CraftedUnit {
            progress: CraftedProgress { ..progress },
            ..CraftedUnit::valid()
        };
        assert_eq!(
            unit.refusal(),
            crate::WireDecodeError::ZeroValue { field: of_unit }
        );
        let mut branch = CraftedUnit::valid();
        branch.branches[0].checkpoint = Some(CraftedCheckpoint {
            generation: 2,
            progress,
        });
        assert_eq!(
            branch.refusal(),
            crate::WireDecodeError::ZeroValue {
                field: of_checkpoint
            }
        );
    }
    let unnamed_replica = CraftedUnit {
        progress: CraftedProgress {
            replica: "",
            ..CraftedProgress::valid()
        },
        ..CraftedUnit::valid()
    };
    let refusal = unnamed_replica.refusal();
    assert!(
        matches!(
            refusal,
            crate::WireDecodeError::InvalidValue {
                field: "WasmReplicaFacts.node",
                ..
            }
        ),
        "{refusal:?}"
    );
    let mut zero_recovery = CraftedUnit::valid();
    zero_recovery.branches[1].recovery_generation = Some(0);
    assert_eq!(
        zero_recovery.refusal(),
        generation("WasmRecoveryFacts.generation")
    );

    let mut stateless = CraftedUnit::valid();
    stateless.branches[1].recovery_generation = None;
    let mut orphaned_description = CraftedUnit::valid();
    orphaned_description.branches[1].guest_field_sensitive = Some(true);
    for (case, unit) in [
        ("stateless", stateless),
        ("orphaned description", orphaned_description),
    ] {
        let refusal = unit.refusal();
        assert!(
            matches!(
                refusal,
                crate::WireDecodeError::InvalidValue {
                    field: "WasmBranchStateFacts",
                    ..
                }
            ),
            "{case}: {refusal:?}"
        );
    }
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
        branches: vec![
            WasmBranchStateInspection {
                branch: None,
                checkpoint: Some(WasmCheckpointState {
                    generation: generation(1),
                    published_revision: None,
                    persisted_revision: None,
                    replicas: Vec::new(),
                    latest_save_failed: false,
                }),
                recovery: None,
                description: None,
            },
            WasmBranchStateInspection {
                branch: Some(BranchKeyFingerprint::new([1; 32])),
                checkpoint: Some(WasmCheckpointState {
                    generation: generation(1),
                    published_revision: None,
                    persisted_revision: None,
                    replicas: vec![replica("node_b", 0)],
                    latest_save_failed: true,
                }),
                recovery: None,
                description: None,
            },
        ],
    };
    assert_eq!(
        super::wasm::entry_lines(&state),
        vec![
            "checkpoint branch=unparametrized generation=1 published_revision=none \
             persisted_revision=none replicated_revisions=- latest_save_failed=false"
                .to_string(),
            format!(
                "checkpoint branch={} generation=1 published_revision=none \
                 persisted_revision=none replicated_revisions=node_b:none latest_save_failed=true",
                "01".repeat(32)
            ),
        ]
    );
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
