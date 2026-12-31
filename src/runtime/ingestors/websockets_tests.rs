//! The signaling protocol a started WebSocket connection hands its connector.
//!
//! Layer: test harness.
//! - **Owns.** Which compiled protocol a composed unit's connector takes from its handle, and what a
//!   start reports whose protocol does not compile.
//! - **Depends on.** The production composition path, the composing-node fixture, the entrypoint
//!   plans of a declared connection and the domain's signaling protocols.
//! - **Must not know.** Connections, handshakes or a cluster.

use nervix_models::{
    CreateClientWebsockets, CreateSignalingProtocol, IngestQuiesceMode, ProcessorOutputs,
    SignalingProtobufConfig, SignalingProtocolOnConnect, SignalingStep, SignalingWireFormat,
    WebsocketsConnectionIngestor as ConnectionModel, WebsocketsIngestMode, WebsocketsIngestor,
};
use serde_json::json;

use super::*;
use crate::runtime::ingestors::composition_fixture::ComposingNode;

/// The one field of the relay the fixture's ingestor feeds.
const FIELDS: &[(&str, ParseAsType)] = &[("value", ParseAsType::I64)];

/// A declaration of the protocol `handshake` that only sends `programs`.
fn declared(format: SignalingWireFormat, programs: &[&str]) -> CreateSignalingProtocol {
    let mut steps = Vec::new();
    for program in programs {
        steps.push(SignalingStep::Send(vec![program.to_string()]));
    }
    CreateSignalingProtocol {
        labels: Default::default(),
        name: named("handshake"),
        format,
        on_connect: SignalingProtocolOnConnect {
            accept_data: false,
            steps,
            fail_matchers: Vec::new(),
            timeout: "5s".to_string(),
        },
    }
}

/// The start plan of an ingestor of `node`'s domain whose client names the protocol `handshake`,
/// which the domain declares as `declared`.
fn planned_connection(
    node: &ComposingNode,
    declared: CreateSignalingProtocol,
) -> WebsocketsConnectionIngestorStartPlan {
    let domain = EntrypointTestDomain {
        relays: &["events"],
        fields: FIELDS,
        branch_fields: &[],
    };
    let plans = domain.plan(
        &node.domain,
        vec![
            Model::SignalingProtocol(declared),
            Model::ClientWebsockets(CreateClientWebsockets {
                labels: Default::default(),
                name: named("upstream"),
                mount: None,
                signaling_protocol: Some(named("handshake")),
                config: vec![ClientConfigEntry {
                    key: "endpoint".to_string(),
                    value: "ws://127.0.0.1:9".to_string(),
                }]
                .into(),
            }),
            Model::Ingestor(CreateIngestor {
                labels: Default::default(),
                memory_request: None,
                name: named("source"),
                output_routes: with_inherit_all(ProcessorOutputs::single(named("events")))
                    .with_flush_policy(FlushPolicy::Immediate)
                    .with_parametrization(RouteParametrization::Unparametrized),
                input: nervix_models::IngestorInput::Transport(
                    nervix_models::TransportIngestorInput {
                        source: IngestorEntity::Websockets(WebsocketsIngestor::Connection(
                            ConnectionModel {
                                client: named("upstream"),
                                headers: Vec::new(),
                                mode: WebsocketsIngestMode::NoAck,
                                rate_limits: nervix_models::RateLimits::NONE,
                                quiesce: IngestQuiesceMode::Drop,
                            },
                        )),
                        codec: named("payload_codec"),
                    },
                ),
                timestamp_source: None,
                error_arms: nervix_models::ErrorArms::NONE,
                filter_where: None,
            }),
        ],
    );
    let start = plans
        .ingestor(&named("source"), Unit::SINGLE)
        .assured("the fixture schedules the ingestor");
    let IngestorInputPlan::Transport(transport) = &start.input else {
        panic!("a WebSocket connection reads a transport");
    };
    let IngestorConnectorPlan::Websockets(WebsocketsIngestorStartPlan::Connection(plan)) =
        &transport.source
    else {
        panic!("a WebSocket connection plans its own entity");
    };
    plan.clone()
}

/// Installs what the plan of `connection` compiles to in the execution of `node`'s domain, as
/// building it does.
async fn install(
    node: &ComposingNode,
    connection: &WebsocketsConnectionIngestorStartPlan,
) -> WebsocketsSignalingProtocol {
    let planned = connection
        .signaling_protocol
        .clone()
        .assured("the fixture's client names a protocol");
    let compiled = node
        .runtime
        .compile_signaling_protocol(&node.domain, &planned)
        .await
        .assured("the declared handshake compiles");
    let routing = node
        .runtime
        .domain_routing(&node.domain)
        .assured("the fixture publishes its domain's routing");
    let mut snapshot = DomainRoutingSnapshot::clone(&routing.load());
    snapshot
        .signaling_protocols
        .install(planned, compiled.clone());
    routing.store(StdArc::new(snapshot));
    compiled
}

/// The protocol the connector of the unit that `connection` starts takes from its handle.
async fn taken(
    node: &ComposingNode,
    connection: WebsocketsConnectionIngestorStartPlan,
) -> Option<WebsocketsSignalingProtocol> {
    node.compose(connection)
        .await
        .connector_host
        .handle()
        .signaling_protocol::<WebsocketsSignalingProtocol>()
        .assured("the composer prepares the value this connector reads")
}

/// Whether `protocol` writes its messages as binary frames, as CBOR does and JSON does not.
fn writes_binary(protocol: &WebsocketsSignalingProtocol) -> bool {
    protocol
        .encode_acknowledgement(json!({ "outcome": "completed" }))
        .assured("every native format writes an object")
        .is_binary()
}

#[nervix_primitives::test]
async fn a_connection_shares_the_protocol_its_domain_compiled_from_the_plan_it_starts_with() {
    let node = ComposingNode::resolving().await;
    let connection = planned_connection(&node, declared(SignalingWireFormat::Json, &["{id: 1}"]));
    let installed = install(&node, &connection).await;

    let protocol = taken(&node, connection)
        .await
        .assured("the client names a protocol");

    assert!(Arc::ptr_eq(&protocol, &installed));
}

#[nervix_primitives::test]
async fn a_connection_opens_with_a_protocol_declared_since_its_domain_was_built() {
    let node = ComposingNode::resolving().await;
    let connection = planned_connection(&node, declared(SignalingWireFormat::Cbor, &["{id: 1}"]));

    let protocol = taken(&node, connection)
        .await
        .assured("the client names a protocol");

    assert!(writes_binary(&protocol));
}

#[nervix_primitives::test]
async fn a_connection_opens_with_the_declaration_that_replaced_the_one_its_domain_compiled() {
    let node = ComposingNode::resolving().await;
    let replaced = planned_connection(&node, declared(SignalingWireFormat::Json, &["{id: 1}"]));
    let installed = install(&node, &replaced).await;
    let connection = planned_connection(&node, declared(SignalingWireFormat::Cbor, &["{id: 1}"]));

    let protocol = taken(&node, connection)
        .await
        .assured("the client names a protocol");

    assert!(!writes_binary(&installed));
    assert!(writes_binary(&protocol));
}

#[nervix_primitives::test]
async fn a_connection_whose_client_names_no_protocol_takes_none() {
    let node = ComposingNode::resolving().await;
    let mut connection =
        planned_connection(&node, declared(SignalingWireFormat::Json, &["{id: 1}"]));
    install(&node, &connection).await;
    connection.signaling_protocol = None;

    assert!(taken(&node, connection).await.is_none());
}

#[nervix_primitives::test]
async fn a_protocol_that_cannot_be_compiled_stays_beneath_the_start_it_fails() {
    let node = ComposingNode::resolving().await;
    let undescribed = SignalingWireFormat::Protobuf(SignalingProtobufConfig {
        resource: named("handshake_proto"),
        resource_version: 1,
        config: Vec::new(),
        send_message: "handshake.Send".to_string(),
        wait_message: "handshake.Wait".to_string(),
    });
    for (declared, cause) in [
        (
            declared(undescribed, &["{id: 1}"]),
            "failed to load the protobuf descriptors of signaling protocol 'handshake': protobuf \
             descriptors for resource 'handshake_proto' in domain 'composing' require a resource \
             store",
        ),
        (
            declared(SignalingWireFormat::Json, &["{id: 1}", ".["]),
            "signaling protocol 'handshake' SEND JAQ program #2 is invalid",
        ),
    ] {
        nervix_primitives::task::consume_budget().await;
        let connection = planned_connection(&node, declared);
        let report = node
            .runtime
            .compose_ingestor(connection, node.ingestor())
            .await
            .err()
            .assured("a connection cannot open without the protocol its client names");

        assert!(
            matches!(
                report.current_context(),
                IngestorStartError::Initialize { .. }
            ),
            "{report:?}"
        );
        let rendered = format!("{report:#}");
        let expected =
            format!("failed to initialize ingestor 'source' in domain 'composing': {cause}");
        assert!(rendered.starts_with(&expected), "{rendered}");
    }
}
