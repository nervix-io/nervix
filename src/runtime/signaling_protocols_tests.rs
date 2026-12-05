//! Planned signaling protocols through their conversion and compilation.
//!
//! Layer: test harness.
//!
//! - **Owns.** The round trip of a planned protocol through its connector plan, which compiled
//!   protocol a plan finds installed, and the failures a domain build reports.
//! - **Depends on.** Generated declarations, the runtime's signaling protocols and the WebSockets
//!   connector's signaling plan.
//! - **Must not know.** Connections, handshakes, endpoint routes or an ingestor's composition.

use std::convert::Infallible;

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::{CreateSignalingProtocol, RequestedResourceVersion};
use prost_reflect::{
    DescriptorPool,
    prost_types::{DescriptorProto, FileDescriptorProto, FileDescriptorSet},
};

use super::*;
use crate::resource::ResourceStore;

/// The message types every generated protobuf protocol names.
const SEND_MESSAGE: &str = "nervix.test.Subscribe";
const WAIT_MESSAGE: &str = "nervix.test.Ready";

/// The bytes one conversion case reads its declaration from.
const CONVERSION_BYTES: usize = 512;

/// The message types a generated protobuf protocol names, as its resource would describe them.
fn fixture_descriptors() -> SignalingProtobufDescriptors {
    let mut messages = Vec::new();
    for name in ["Subscribe", "Ready"] {
        messages.push(DescriptorProto {
            name: Some(name.to_string()),
            ..DescriptorProto::default()
        });
    }
    let file = FileDescriptorProto {
        name: Some("signaling.proto".to_string()),
        package: Some("nervix.test".to_string()),
        syntax: Some("proto3".to_string()),
        message_type: messages,
        ..FileDescriptorProto::default()
    };
    let pool = DescriptorPool::from_file_descriptor_set(FileDescriptorSet { file: vec![file] })
        .assured("two empty messages form a valid descriptor set");
    SignalingProtobufDescriptors {
        send: pool
            .get_message_by_name(SEND_MESSAGE)
            .assured("the fixture file declares the sent message"),
        wait: pool
            .get_message_by_name(WAIT_MESSAGE)
            .assured("the fixture file declares the awaited message"),
    }
}

/// A generated declaration with its resource version pinned, whose protobuf format names the
/// fixture's message types.
fn generated_declaration(arbitrary: &mut Arbitrary<'_>) -> CreateSignalingProtocol {
    let requested = Model::SignalingProtocol(arbitrary.create_signaling_protocol());
    let pinned: Result<Model, Infallible> =
        requested.try_map_resource_versions(|_, version| match version {
            RequestedResourceVersion::Number(number) => Ok(number),
            RequestedResourceVersion::Latest => Ok(arbitrary.entropy().any_u64()),
        });
    let Ok(Model::SignalingProtocol(mut declared)) = pinned else {
        unreachable!("pinning a signaling protocol's version keeps it a signaling protocol");
    };
    if let SignalingWireFormat::Protobuf(config) = &mut declared.format {
        config.send_message = SEND_MESSAGE.to_string();
        config.wait_message = WAIT_MESSAGE.to_string();
    }
    declared
}

/// The wire `planned` binds to. A generated protobuf protocol pins no resource version a node holds,
/// so its format takes the fixture's message types.
fn bound_wire(planned: &PlannedSignalingProtocol) -> SignalingWire {
    match planned.wire_source() {
        SignalingWireSource::Format(format) => SignalingWire::Native(format),
        SignalingWireSource::Descriptors(_) => SignalingWire::Protobuf(fixture_descriptors()),
    }
}

/// The planned protocol `plan` was converted from, read back from the connector plan alone. Binding
/// a protobuf format consumes the resource version it pins, so that version and its configuration
/// come from `planned`, and the message types from the connector plan.
fn planned_from(
    plan: SignalingPlan,
    planned: &PlannedSignalingProtocol,
) -> PlannedSignalingProtocol {
    let format = match plan.wire {
        SignalingWire::Native(JaqNativeFormat::Json) => SignalingWireFormat::Json,
        SignalingWire::Native(JaqNativeFormat::Yaml) => SignalingWireFormat::Yaml,
        SignalingWire::Native(JaqNativeFormat::Toml) => SignalingWireFormat::Toml,
        SignalingWire::Native(JaqNativeFormat::Xml) => SignalingWireFormat::Xml,
        SignalingWire::Native(JaqNativeFormat::Cbor) => SignalingWireFormat::Cbor,
        SignalingWire::Native(JaqNativeFormat::Raw) => SignalingWireFormat::Raw,
        SignalingWire::Protobuf(descriptors) => {
            let SignalingWireFormat::Protobuf(pinned) = &planned.format else {
                panic!("only a protobuf protocol is bound to message types");
            };
            SignalingWireFormat::Protobuf(SignalingProtobufConfig {
                send_message: descriptors.send.full_name().to_string(),
                wait_message: descriptors.wait.full_name().to_string(),
                ..pinned.clone()
            })
        }
    };
    let mut steps = Vec::new();
    for step in plan.steps {
        let step = match step {
            SignalingPlanStep::Send(programs) => SignalingStep::Send(programs),
            SignalingPlanStep::Wait(SignalingPlanWait {
                matchers,
                capture,
                fail_matchers,
                accept_data,
            }) => SignalingStep::Wait(SignalingWaitStep {
                matchers,
                capture,
                fail_matchers,
                accept_data,
            }),
        };
        steps.push(step);
    }
    PlannedSignalingProtocol {
        name: plan.protocol,
        format,
        accept_data: plan.accept_data,
        steps,
        fail_matchers: plan.fail_matchers,
        timeout: plan.timeout,
    }
}

/// Planning a declaration keeps its name, its format with every binding the format pins, when data
/// becomes payload, every step, program, capture and guard in written order, and the exact duration
/// its `TIMEOUT` names. The connector's plan carries all of it, whatever format it is bound to.
#[test]
fn bolero_signaling_plans_preserve_every_planned_handshake() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CONVERSION_BYTES)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let declared = generated_declaration(&mut arbitrary);
            let planned = PlannedSignalingProtocol::decide(&declared)
                .assured("a generated TIMEOUT is a duration");

            let timeout = nervix_models::parse_duration_text(&declared.on_connect.timeout)
                .assured("a generated TIMEOUT is a duration");
            assert_eq!(
                planned,
                PlannedSignalingProtocol {
                    name: declared.name,
                    format: declared.format,
                    accept_data: declared.on_connect.accept_data,
                    steps: declared.on_connect.steps,
                    fail_matchers: declared.on_connect.fail_matchers,
                    timeout,
                }
            );

            let plan = planned.connector_plan(bound_wire(&planned));
            assert_eq!(planned_from(plan, &planned), planned);
        });
}

/// A handshake over `format` that sends what `programs` produce and waits for nothing.
fn planned(format: SignalingWireFormat, programs: &[&str]) -> PlannedSignalingProtocol {
    let mut steps = Vec::new();
    for program in programs {
        steps.push(SignalingStep::Send(vec![program.to_string()]));
    }
    PlannedSignalingProtocol {
        name: named("handshake"),
        format,
        accept_data: false,
        steps,
        fail_matchers: Vec::new(),
        timeout: Duration::from_secs(5),
    }
}

#[nervix_primitives::test]
async fn only_the_plan_a_protocol_was_compiled_from_finds_it_installed() {
    let domain: DomainName = named("tenant");
    let runtime = Runtime::new();
    let installed = Arc::new(planned(SignalingWireFormat::Json, &["{id: 1}"]));
    let compiled = runtime
        .compile_signaling_protocol(&domain, &installed)
        .await
        .assured("the planned handshake compiles");
    let mut protocols = DomainSignalingProtocols::default();
    protocols.install(installed.clone(), compiled.clone());

    let equal = planned(SignalingWireFormat::Json, &["{id: 1}"]);
    let found = protocols
        .compiled_from(&equal)
        .assured("an equal plan is the plan the protocol was compiled from");
    assert!(Arc::ptr_eq(found, &compiled));

    let other_name = PlannedSignalingProtocol {
        name: named("later"),
        ..equal.clone()
    };
    let other_format = planned(SignalingWireFormat::Cbor, &["{id: 1}"]);
    let other_program = planned(SignalingWireFormat::Json, &["{id: 2}"]);
    let other_time_limit = PlannedSignalingProtocol {
        timeout: Duration::from_secs(6),
        ..equal.clone()
    };
    let other_acceptance = PlannedSignalingProtocol {
        accept_data: true,
        ..equal.clone()
    };
    let other_guard = PlannedSignalingProtocol {
        fail_matchers: vec![".error".to_string()],
        ..equal
    };
    for other in [
        other_name,
        other_format,
        other_program,
        other_time_limit,
        other_acceptance,
        other_guard,
    ] {
        assert!(
            protocols.compiled_from(&other).is_none(),
            "{other:?} is another plan than {installed:?}"
        );
    }
}

/// The protobuf format of version 1 of `handshake_proto`, whose directions speak `send` and `wait`.
fn protobuf(send: &str, wait: &str) -> SignalingWireFormat {
    SignalingWireFormat::Protobuf(SignalingProtobufConfig {
        resource: named("handshake_proto"),
        resource_version: 1,
        config: Vec::new(),
        send_message: send.to_string(),
        wait_message: wait.to_string(),
    })
}

/// A node that holds version 1 of `handshake_proto` of `domain`, which describes both messages a
/// generated protobuf protocol names.
fn describing_node(store_root: &std::path::Path, domain: &DomainName) -> Runtime {
    let store =
        ResourceStore::open(store_root, Executor::default()).assured("the resource store opens");
    let content = store.content_root(&ResourceId::new(
        domain.clone(),
        named("handshake_proto"),
        1,
    ));
    std::fs::create_dir_all(&content).assured("the version's content directory is created");
    let source = [
        "syntax = \"proto3\";",
        "package nervix.test;",
        "message Subscribe { uint32 id = 1; }",
        "message Ready { uint32 id = 1; }",
    ]
    .join("\n");
    std::fs::write(content.join("signaling.proto"), source)
        .assured("the version's protobuf source is written");
    let runtime = Runtime::new();
    runtime.attach_resource_store(StdArc::new(store));
    runtime
}

#[nervix_primitives::test]
async fn a_protobuf_protocol_binds_the_messages_its_version_describes() {
    let domain: DomainName = named("tenant");
    let store_root = tempfile::tempdir().assured("the resource store has a directory");
    let runtime = describing_node(store_root.path(), &domain);
    let protocol = planned(protobuf(SEND_MESSAGE, WAIT_MESSAGE), &["{id: 1}"]);

    runtime
        .prove_signaling_protocol(&domain, &protocol)
        .await
        .assured("the version describes both messages");
    let wire = runtime
        .bind_signaling_wire(&domain, &protocol)
        .await
        .assured("the version describes both messages");

    let SignalingWire::Protobuf(descriptors) = &wire else {
        panic!("a protobuf protocol is bound to message types");
    };
    assert_eq!(descriptors.send.full_name(), SEND_MESSAGE);
    assert_eq!(descriptors.wait.full_name(), WAIT_MESSAGE);
    protocol
        .compile(wire)
        .assured("the planned handshake compiles over its message types");
}

#[nervix_primitives::test]
async fn a_protobuf_protocol_is_not_proven_by_a_version_that_lacks_one_of_its_messages() {
    let domain: DomainName = named("tenant");
    let store_root = tempfile::tempdir().assured("the resource store has a directory");
    let runtime = describing_node(store_root.path(), &domain);

    for format in [
        protobuf("nervix.test.Missing", WAIT_MESSAGE),
        protobuf(SEND_MESSAGE, "nervix.test.Missing"),
    ] {
        nervix_primitives::task::consume_budget().await;
        let error = runtime
            .prove_signaling_protocol(&domain, &planned(format, &[]))
            .await
            .expect_err("the version describes only one of the messages");
        assert_eq!(
            format!("{error:#}"),
            "failed to load the protobuf descriptors of signaling protocol 'handshake': protobuf \
             message 'nervix.test.Missing' was not found"
        );
    }
}

#[nervix_primitives::test]
async fn protobuf_descriptor_failures_name_their_protocol_beneath_the_domain_build() {
    let domain: DomainName = named("tenant");
    let undescribed = planned(protobuf("handshake.Send", "handshake.Wait"), &[]);

    let error = Runtime::new()
        .compile_signaling_protocol(&domain, &undescribed)
        .await
        .expect_err("a protocol whose descriptors do not load cannot be installed");

    assert_eq!(
        format!("{error:#}"),
        "failed to build domain execution for 'tenant': failed to load the protobuf descriptors \
         of signaling protocol 'handshake': protobuf descriptors for resource 'handshake_proto' \
         in domain 'tenant' require a resource store"
    );
}

#[nervix_primitives::test]
async fn a_program_that_does_not_compile_keeps_the_connector_report_beneath_the_domain_build() {
    let domain: DomainName = named("tenant");
    let protocol = planned(SignalingWireFormat::Json, &[".["]);

    let error = Runtime::new()
        .compile_signaling_protocol(&domain, &protocol)
        .await
        .expect_err("a signaling program must compile before installation");

    let RuntimeError::BuildDomainExecution {
        domain: error_domain,
    } = error.current_context()
    else {
        panic!("the compiler failure must fail the domain build: {error:?}");
    };
    assert_eq!(error_domain, &domain);
    assert!(error.contains::<nervix_jaq::JaqProgramError>());
    assert!(matches!(
        error.downcast_ref::<SignalingProtocolCompileError>(),
        Some(SignalingProtocolCompileError::InvalidJaqProgram {
            clause: "SEND JAQ",
            index: 1,
            ..
        })
    ));
}
