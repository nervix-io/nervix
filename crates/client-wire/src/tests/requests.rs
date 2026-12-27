//! Client requests: every variant round trips at the edges of its values, and malformed, unknown
//! or oversized requests are refused with a typed error.

use flatbuffers::{FlatBufferBuilder, WIPOffset};
use meticulous::{OptionExt as _, ResultExt as _};

use super::{
    fixtures::{
        checked, decode_error, finish_raw, limits, name, raw_client, reference, request,
        round_trip_client, settings, size,
    },
    samples::client_messages,
};
use crate::{
    ChoiceLookupRequest, ChoiceSelection, ChoiceTarget, ChoiceValue, ClientMessage, ClientRequest,
    CommandRequest, SessionLimitSettings, SuggestRequest, WireDecodeError, WireEncodeError,
    WireValueError, wire,
};

#[test]
fn every_client_request_round_trips() {
    for message in client_messages() {
        assert_eq!(round_trip_client(&message), message);
    }
}

#[test]
fn every_request_variant_is_sampled() {
    let mut sampled = client_messages()
        .iter()
        .map(|message| match message.request {
            ClientRequest::Command(_) => 0,
            ClientRequest::Suggest(_) => 1,
            ClientRequest::Choice(_) => 2,
            ClientRequest::ListDomains => 3,
            ClientRequest::SelectDomain(_) => 4,
            ClientRequest::AttachTransaction(_) => 5,
            ClientRequest::InspectTransaction(_) => 6,
            ClientRequest::Subscribe(_) => 7,
            ClientRequest::Unsubscribe(_) => 8,
            ClientRequest::Cancel(_) => 9,
            ClientRequest::AttachDomainClock(_) => 10,
            ClientRequest::DetachDomainClock(_) => 11,
            ClientRequest::OpenIngestor(_) => 12,
            ClientRequest::SubmitBatch(_) => 13,
            ClientRequest::CloseIngestor(_) => 14,
            ClientRequest::OpenEmitter(_) => 15,
            ClientRequest::ReadEmitterBatch(_) => 16,
            ClientRequest::SettleEmitterBatch(_) => 17,
            ClientRequest::CloseEmitter(_) => 18,
            ClientRequest::ProducerCredit(_) => 19,
        })
        .collect::<Vec<_>>();
    sampled.sort_unstable();
    sampled.dedup();
    assert_eq!(sampled, (0..20).collect::<Vec<_>>());
    assert_eq!(
        wire::ClientRequest::ENUM_VALUES.len(),
        21,
        "the schema declares NONE and one member per request variant"
    );
}

#[test]
fn a_field_reference_round_trips_as_a_choice_dependency() {
    let message = ClientMessage {
        request_id: request(1),
        request: ClientRequest::Choice(ChoiceLookupRequest::new(
            ChoiceTarget::RelayField,
            vec![
                ChoiceSelection {
                    value: ChoiceValue::Domain(name("tenant")),
                },
                ChoiceSelection {
                    value: ChoiceValue::Field(name("amount")),
                },
            ],
            String::new(),
        )),
        progress: None,
    };
    assert_eq!(round_trip_client(&message), message);
}

#[test]
fn a_codec_field_choice_round_trips_with_its_domain_and_codec() {
    let message = ClientMessage {
        request_id: request(2),
        request: ClientRequest::Choice(ChoiceLookupRequest::new(
            ChoiceTarget::CodecField,
            vec![
                ChoiceSelection {
                    value: ChoiceValue::Domain(name("tenant")),
                },
                ChoiceSelection {
                    value: ChoiceValue::Model(nervix_models::NodeRef::new(
                        nervix_models::ModelKind::Codec,
                        name::<nervix_models::ModelName>("entry_codec"),
                    )),
                },
            ],
            "id".to_string(),
        )),
        progress: None,
    };
    assert_eq!(round_trip_client(&message), message);
}

#[test]
fn processor_relay_choices_round_trip_with_the_first_input_reference() {
    for target in [
        ChoiceTarget::ProcessorCompatibleInputRelay,
        ChoiceTarget::ProcessorInputParametrizationRelay,
        ChoiceTarget::ProcessorMaterializedRelay,
    ] {
        let message = ClientMessage {
            request_id: request(3),
            request: ClientRequest::Choice(ChoiceLookupRequest::new(
                target,
                vec![
                    ChoiceSelection {
                        value: ChoiceValue::Domain(name("tenant")),
                    },
                    ChoiceSelection {
                        value: ChoiceValue::Model(nervix_models::NodeRef::new(
                            nervix_models::ModelKind::Relay,
                            name::<nervix_models::ModelName>("incoming"),
                        )),
                    },
                ],
                "orders".to_string(),
            )),
            progress: None,
        };
        assert_eq!(round_trip_client(&message), message);
    }
}

#[test]
fn generator_materialized_relay_choices_round_trip_with_and_without_a_branch() {
    let domain = ChoiceSelection {
        value: ChoiceValue::Domain(name("tenant")),
    };
    let parametrizer = ChoiceSelection {
        value: ChoiceValue::Model(nervix_models::NodeRef::new(
            nervix_models::ModelKind::Parametrizer,
            name::<nervix_models::ModelName>("by_tenant"),
        )),
    };
    for dependencies in [vec![domain.clone()], vec![domain, parametrizer]] {
        let message = ClientMessage {
            request_id: request(4),
            request: ClientRequest::Choice(ChoiceLookupRequest::new(
                ChoiceTarget::GeneratorMaterializedRelay,
                dependencies,
                "notifications".to_string(),
            )),
            progress: None,
        };
        assert_eq!(round_trip_client(&message), message);
    }
}

#[test]
fn placement_member_choices_round_trip_with_their_domain() {
    let message = ClientMessage {
        request_id: request(5),
        request: ClientRequest::Choice(ChoiceLookupRequest::new(
            ChoiceTarget::PlacementMember,
            vec![ChoiceSelection {
                value: ChoiceValue::Domain(name("tenant")),
            }],
            "scor".to_string(),
        )),
        progress: None,
    };
    assert_eq!(round_trip_client(&message), message);
}

#[test]
fn bolero_processor_choice_request_round_trip() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(32)
        .for_each(|bytes: &[u8]| {
            let byte = |index| bytes.get(index).copied().unwrap_or(0);
            let target = [
                ChoiceTarget::ProcessorCompatibleInputRelay,
                ChoiceTarget::ProcessorInputParametrizationRelay,
                ChoiceTarget::ProcessorMaterializedRelay,
            ][usize::from(byte(0)) % 3];
            let domain = format!("d_{:02x}", byte(1));
            let relay = format!("r_{:02x}", byte(2));
            let search = format!("{:02x}{:02x}", byte(3), byte(4));
            let page_size = u16::from(byte(5) % 100) + 1;
            let page_cursor = (byte(6) & 1 != 0).then(|| format!("p_{:02x}", byte(7)));
            let choice = ChoiceLookupRequest::new(
                target,
                vec![
                    ChoiceSelection {
                        value: ChoiceValue::Domain(name(&domain)),
                    },
                    ChoiceSelection {
                        value: ChoiceValue::Model(nervix_models::NodeRef::new(
                            nervix_models::ModelKind::Relay,
                            name::<nervix_models::ModelName>(&relay),
                        )),
                    },
                ],
                search,
            )
            .with_page(page_size, page_cursor)
            .assured("generated page is valid");
            let message = ClientMessage {
                request_id: request(u64::from(byte(8)) + 1),
                request: ClientRequest::Choice(choice),
                progress: None,
            };
            assert_eq!(round_trip_client(&message), message);
        });
}

#[test]
fn request_identity_spans_its_full_range() {
    for id in [1, u64::MAX] {
        let message = ClientMessage {
            request_id: request(id),
            request: ClientRequest::ListDomains,
            progress: None,
        };
        assert_eq!(round_trip_client(&message), message);
    }
}

fn raw_message<'fbb>(
    builder: &mut FlatBufferBuilder<'fbb>,
    request_id: u64,
    request_type: wire::ClientRequest,
    request_value: WIPOffset<flatbuffers::UnionWIPOffset>,
) -> WIPOffset<wire::ClientMessage<'fbb>> {
    wire::ClientMessage::create(
        builder,
        &wire::ClientMessageArgs {
            request_id,
            request_type,
            request: Some(request_value),
            progress_interval_ms: None,
        },
    )
}

fn list_domains_frame(request_id: u64, request_type: wire::ClientRequest) -> bytes::Bytes {
    let mut builder = FlatBufferBuilder::new();
    // Writes a NONE discriminant explicitly, which a defaulted slot would otherwise omit.
    builder.force_defaults(true);
    let list = wire::ListDomainsRequest::create(&mut builder, &wire::ListDomainsRequestArgs {});
    let root = raw_message(
        &mut builder,
        request_id,
        request_type,
        list.as_union_value(),
    );
    finish_raw(builder, root, "NXCM")
}

#[test]
fn a_zero_request_identity_is_refused() {
    let frame = raw_client(list_domains_frame(
        0,
        wire::ClientRequest::ListDomainsRequest,
    ));
    assert_eq!(frame.request_id(), None);
    assert_eq!(
        decode_error(ClientMessage::decode(&frame)),
        WireDecodeError::ZeroValue {
            field: "ClientMessage.request_id",
        }
    );
}

#[test]
fn an_undeclared_request_variant_is_refused_with_its_request_identity() {
    for discriminant in [
        wire::ClientRequest::NONE,
        wire::ClientRequest(21),
        wire::ClientRequest(255),
    ] {
        let frame = raw_client(list_domains_frame(42, discriminant));
        assert_eq!(frame.request_id(), Some(request(42)));
        assert_eq!(
            decode_error(ClientMessage::decode(&frame)),
            WireDecodeError::UnknownUnionVariant {
                field: "ClientMessage.request",
                discriminant: discriminant.0,
            }
        );
    }
}

fn command_frame(query: &str, domain: Option<&str>, execution_reference: &str) -> bytes::Bytes {
    let mut builder = FlatBufferBuilder::new();
    let query = builder.create_string(query);
    let domain = domain.map(|domain| builder.create_string(domain));
    let execution_reference = builder.create_string(execution_reference);
    let command = wire::CommandRequest::create(
        &mut builder,
        &wire::CommandRequestArgs {
            query: Some(query),
            domain,
            execution_reference: Some(execution_reference),
            expected_transaction_position: None,
            expected_preview: None,
        },
    );
    let root = raw_message(
        &mut builder,
        1,
        wire::ClientRequest::CommandRequest,
        command.as_union_value(),
    );
    finish_raw(builder, root, "NXCM")
}

#[test]
fn invalid_names_and_references_are_refused() {
    let frame = raw_client(command_frame(
        "SHOW DOMAINS;",
        Some("not a domain"),
        "valid",
    ));
    assert_eq!(
        decode_error(ClientMessage::decode(&frame)),
        WireDecodeError::InvalidValue {
            field: "CommandRequest.domain",
            kind: "name",
        }
    );
    let frame = raw_client(command_frame(
        "SHOW DOMAINS;",
        Some("tenant.child"),
        "valid",
    ));
    assert_eq!(
        decode_error(ClientMessage::decode(&frame)),
        WireDecodeError::InvalidValue {
            field: "CommandRequest.domain",
            kind: "name",
        }
    );
    for invalid in ["", "has space", &"r".repeat(129)] {
        let frame = raw_client(command_frame("SHOW DOMAINS;", None, invalid));
        assert_eq!(
            decode_error(ClientMessage::decode(&frame)),
            WireDecodeError::InvalidValue {
                field: "CommandRequest.execution_reference",
                kind: "execution reference",
            }
        );
    }
}

#[test]
fn an_absent_transaction_position_differs_from_position_zero() {
    let mut message = ClientMessage {
        request_id: request(1),
        request: ClientRequest::Command(CommandRequest {
            query: "CREATE SCHEMA s ( id U8 );".to_string(),
            domain: None,
            execution_reference: reference("position"),
            expected_transaction_position: None,
            expected_preview: None,
        }),
        progress: None,
    };
    assert_eq!(round_trip_client(&message), message);
    if let ClientRequest::Command(command) = &mut message.request {
        command.expected_transaction_position = Some(nervix_models::TransactionPosition::new(0));
    }
    assert_eq!(round_trip_client(&message), message);
}

fn suggest_frame(input: &str, cursor: u32) -> bytes::Bytes {
    let mut builder = FlatBufferBuilder::new();
    let input = builder.create_string(input);
    let suggest = wire::SuggestRequest::create(
        &mut builder,
        &wire::SuggestRequestArgs {
            input: Some(input),
            cursor,
            domain: None,
            page_size: 64,
            continuation: None,
        },
    );
    let root = raw_message(
        &mut builder,
        1,
        wire::ClientRequest::SuggestRequest,
        suggest.as_union_value(),
    );
    finish_raw(builder, root, "NXCM")
}

#[test]
fn a_suggestion_cursor_must_fall_on_a_character_boundary() {
    let input = "SELECT ü";
    let error = SuggestRequest::new(input.to_string(), 8, None).expect_err("byte 8 is inside 'ü'");
    assert_eq!(
        error.current_context(),
        &WireValueError::CursorOffCharBoundary {
            cursor: 8,
            length: 9,
        }
    );
    assert!(SuggestRequest::new(input.to_string(), 9, None).is_ok());
    assert!(SuggestRequest::new(input.to_string(), 10, None).is_err());

    for cursor in [0, 7, 9] {
        let frame = raw_client(suggest_frame(input, cursor));
        let decoded = ClientMessage::decode(&frame);
        if cursor == 9 {
            let decoded = decoded.assured("the end of the input is a character boundary");
            let ClientRequest::Suggest(suggest) = decoded.request else {
                panic!("a suggest frame decodes as a suggest request");
            };
            assert_eq!(suggest.cursor(), 9);
            assert_eq!(suggest.input(), input);
            assert_eq!(suggest.domain(), None);
        } else {
            assert!(decoded.is_ok(), "cursor {cursor} starts a character");
        }
    }
    for cursor in [8, 10, u32::MAX] {
        let frame = raw_client(suggest_frame(input, cursor));
        assert_eq!(
            decode_error(ClientMessage::decode(&frame)),
            WireDecodeError::InvalidValue {
                field: "SuggestRequest.cursor",
                kind: "character boundary of the input",
            }
        );
    }
}

#[test]
fn suggestion_pages_round_trip_with_a_bounded_size_and_continuation() {
    let request_value = SuggestRequest::new("DROP RELAY ".to_string(), 11, None)
        .assured("the cursor ends at a character boundary")
        .with_page(3, Some("42:3:digest".to_string()))
        .assured("three is a valid page size");
    let message = ClientMessage {
        request_id: request(1),
        request: ClientRequest::Suggest(request_value),
        progress: None,
    };
    assert_eq!(round_trip_client(&message), message);
    let invalid = SuggestRequest::new(String::new(), 0, None)
        .assured("an empty source has a valid cursor")
        .with_page(101, None)
        .expect_err("page sizes above the bound fail");
    assert_eq!(
        invalid.current_context(),
        &WireValueError::InvalidCompletionPageSize { size: 101 }
    );
}

fn subscribe_frame(subscription_type: Option<wire::SubscriptionType>) -> bytes::Bytes {
    let mut builder = FlatBufferBuilder::new();
    let domain = builder.create_string("tenant");
    let statement = builder.create_string("CREATE SUBSCRIPTION live FROM orders;");
    let subscribe = wire::SubscribeRequest::create(
        &mut builder,
        &wire::SubscribeRequestArgs {
            domain: Some(domain),
            statement: Some(statement),
            subscription_type,
            expected_schema: None,
        },
    );
    let root = raw_message(
        &mut builder,
        1,
        wire::ClientRequest::SubscribeRequest,
        subscribe.as_union_value(),
    );
    finish_raw(builder, root, "NXCM")
}

#[test]
fn a_subscription_type_must_be_selected_and_supported() {
    let frame = raw_client(subscribe_frame(Some(wire::SubscriptionType::Row)));
    assert!(ClientMessage::decode(&frame).is_ok());

    let frame = raw_client(subscribe_frame(None));
    assert_eq!(
        decode_error(ClientMessage::decode(&frame)),
        WireDecodeError::MissingField {
            field: "SubscribeRequest.subscription_type",
        }
    );
    for unsupported in [1, 2, 255] {
        let frame = raw_client(subscribe_frame(Some(wire::SubscriptionType(unsupported))));
        assert_eq!(
            decode_error(ClientMessage::decode(&frame)),
            WireDecodeError::UnknownEnumValue {
                field: "SubscribeRequest.subscription_type",
                value: unsupported,
            }
        );
    }
}

fn inspect_frame(target: wire::InspectionTarget, operation: Option<u64>) -> bytes::Bytes {
    let mut builder = FlatBufferBuilder::new();
    let attached =
        wire::AttachedTransaction::create(&mut builder, &wire::AttachedTransactionArgs {});
    let inspect = wire::InspectTransactionRequest::create(
        &mut builder,
        &wire::InspectTransactionRequestArgs {
            target_type: target,
            target: Some(attached.as_union_value()),
            operation,
        },
    );
    let root = raw_message(
        &mut builder,
        1,
        wire::ClientRequest::InspectTransactionRequest,
        inspect.as_union_value(),
    );
    finish_raw(builder, root, "NXCM")
}

#[test]
fn inspection_requests_refuse_operation_zero_and_unknown_targets() {
    let frame = raw_client(inspect_frame(
        wire::InspectionTarget::AttachedTransaction,
        Some(0),
    ));
    assert_eq!(
        decode_error(ClientMessage::decode(&frame)),
        WireDecodeError::ZeroValue {
            field: "InspectTransactionRequest.operation",
        }
    );
    let frame = raw_client(inspect_frame(wire::InspectionTarget(9), None));
    assert_eq!(
        decode_error(ClientMessage::decode(&frame)),
        WireDecodeError::UnknownUnionVariant {
            field: "InspectTransactionRequest.target",
            discriminant: 9,
        }
    );
}

fn cancel_frame(target: u64) -> bytes::Bytes {
    let mut builder = FlatBufferBuilder::new();
    let cancel = wire::CancelRequest::create(
        &mut builder,
        &wire::CancelRequestArgs {
            target_request_id: target,
        },
    );
    let root = raw_message(
        &mut builder,
        1,
        wire::ClientRequest::CancelRequest,
        cancel.as_union_value(),
    );
    finish_raw(builder, root, "NXCM")
}

#[test]
fn a_cancel_request_must_name_a_request() {
    let frame = raw_client(cancel_frame(0));
    assert_eq!(
        decode_error(ClientMessage::decode(&frame)),
        WireDecodeError::ZeroValue {
            field: "CancelRequest.target_request_id",
        }
    );
}

#[test]
fn string_limits_are_inclusive_on_both_sides() {
    let limited = checked(SessionLimitSettings {
        string_bytes: size(32),
        ..settings()
    });
    let message = |query: String| ClientMessage {
        request_id: request(1),
        request: ClientRequest::Command(CommandRequest {
            query,
            domain: None,
            execution_reference: reference("limits"),
            expected_transaction_position: None,
            expected_preview: None,
        }),
        progress: None,
    };
    let exact = message("q".repeat(32))
        .encode(&limited)
        .assured("a 32-byte query fits a 32-byte string limit");
    let exact = exact
        .verify(&limited)
        .assured("an encoded frame verifies under its own limits");
    assert!(ClientMessage::decode(&exact).is_ok());

    let error = message("q".repeat(33))
        .encode(&limited)
        .expect_err("a 33-byte query exceeds a 32-byte string limit");
    assert_eq!(
        error.current_context(),
        &WireEncodeError::StringTooLong {
            field: "CommandRequest.query",
            actual: 33,
            limit: 32,
        }
    );

    let long = message("q".repeat(33))
        .encode(&limits())
        .assured("a 33-byte query fits the default limits");
    let long = long
        .verify(&limited)
        .assured("string limits are applied when decoding, not verifying");
    assert_eq!(
        decode_error(ClientMessage::decode(&long)),
        WireDecodeError::StringTooLong {
            field: "CommandRequest.query",
            actual: 33,
            limit: 32,
        }
    );
}

#[test]
fn names_are_limited_by_their_own_grammar() {
    let message = ClientMessage {
        request_id: request(1),
        request: ClientRequest::SelectDomain(crate::SelectDomainRequest {
            domain: name(&"d".repeat(128)),
        }),
        progress: None,
    };
    assert_eq!(round_trip_client(&message), message);
}

#[test]
fn emitter_choices_preserve_each_target_dependency_order_and_cursor_identity() {
    use std::collections::BTreeSet;

    use crate::choice::ALL_CHOICE_TARGETS;
    let mut identities = BTreeSet::new();
    for target in ALL_CHOICE_TARGETS {
        assert!(
            identities.insert(target.cursor_tag()),
            "each target has its own cursor identity"
        );
        let choice = ChoiceLookupRequest::new(
            *target,
            vec![
                ChoiceSelection {
                    value: ChoiceValue::Domain(name("tenant")),
                },
                ChoiceSelection {
                    value: ChoiceValue::Model(nervix_models::NodeRef::new(
                        nervix_models::ModelKind::Relay,
                        name::<nervix_models::ModelName>("first"),
                    )),
                },
                ChoiceSelection {
                    value: ChoiceValue::Model(nervix_models::NodeRef::new(
                        nervix_models::ModelKind::Relay,
                        name::<nervix_models::ModelName>("second"),
                    )),
                },
            ],
            "field".to_string(),
        );
        let message = ClientMessage {
            request_id: request(7),
            request: ClientRequest::Choice(choice),
            progress: None,
        };
        assert_eq!(round_trip_client(&message), message);
    }
    for kind in nervix_models::EmitterEntityKind::all() {
        let target = ChoiceTarget::for_emitter_reference(kind);
        if nervix_models::EmitterEntityCapabilities::of(kind).reference
            == nervix_models::EmitterReferenceKind::Schema
        {
            assert_eq!(target.emitter_reference_entity(), None);
            assert_eq!(target, ChoiceTarget::Schema);
        } else {
            assert_eq!(target.emitter_reference_entity(), Some(kind));
        }
    }
}

#[test]
fn a_progress_interval_round_trips_at_its_edges() {
    for milliseconds in [100, 101, 30_000, u64::MAX] {
        let interval = crate::ProgressInterval::new(std::time::Duration::from_millis(milliseconds))
            .assured("the interval is at least the shortest one the protocol allows");
        let message = ClientMessage {
            request_id: request(milliseconds),
            request: ClientRequest::ListDomains,
            progress: Some(interval),
        };
        assert_eq!(round_trip_client(&message), message);
    }
}

#[test]
fn a_progress_interval_shorter_than_the_protocol_allows_is_refused() {
    for milliseconds in [0, 1, 99] {
        let mut builder = FlatBufferBuilder::new();
        let list = wire::ListDomainsRequest::create(&mut builder, &wire::ListDomainsRequestArgs {});
        let root = wire::ClientMessage::create(
            &mut builder,
            &wire::ClientMessageArgs {
                request_id: 7,
                request_type: wire::ClientRequest::ListDomainsRequest,
                request: Some(list.as_union_value()),
                progress_interval_ms: Some(milliseconds),
            },
        );
        let frame = raw_client(finish_raw(builder, root, "NXCM"));
        assert_eq!(
            decode_error(ClientMessage::decode(&frame)),
            WireDecodeError::InvalidValue {
                field: "ClientMessage.progress_interval_ms",
                kind: "progress interval of at least 100 milliseconds",
            },
            "{milliseconds} ms is below the protocol's shortest interval"
        );
    }
}

#[test]
fn a_client_derives_four_reports_per_wait_and_never_less_than_the_shortest_interval() {
    use std::time::Duration;
    assert_eq!(
        crate::ProgressInterval::within(Duration::from_secs(120)).get(),
        Duration::from_secs(30)
    );
    assert_eq!(
        crate::ProgressInterval::within(Duration::from_secs(2)).get(),
        Duration::from_millis(500)
    );
    for wait in [
        Duration::ZERO,
        Duration::from_millis(1),
        Duration::from_millis(399),
    ] {
        assert_eq!(
            crate::ProgressInterval::within(wait).get(),
            crate::ProgressInterval::SHORTEST
        );
    }
    assert_eq!(
        crate::ProgressInterval::within(Duration::MAX).get(),
        Duration::from_millis(u64::MAX)
    );
}

#[test]
fn a_progress_report_decodes_as_progress_and_never_as_a_reply() {
    let named = crate::WaitingOperation {
        id: Some(
            nervix_models::CommandExecutionReference::parse("stop-1")
                .assured("the literal is a valid reference"),
        ),
        kind: nervix_models::WaitingOperationKind::Stop,
        since: nervix_models::Timestamp::from_unix_nanos(7),
    };
    let unnamed = crate::WaitingOperation {
        id: None,
        ..named.clone()
    };
    for waiting in [None, Some(named), Some(unnamed)] {
        let progress = crate::RequestProgress {
            request_id: request(42),
            waiting,
        };
        let frame = progress
            .encode(&limits())
            .assured("a progress report fits every session frame");
        let crate::ServerMessage::Progress(decoded) = super::fixtures::decode_server(frame) else {
            panic!("a progress report must decode as progress");
        };
        assert_eq!(decoded, progress);
    }
}
