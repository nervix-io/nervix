//! How an OTEL emitter reports a failure: the connector named as the vocabulary spells it, the
//! typed cause beneath the connector's context, and the description the host shows for it.

use otel_prost::bytes::Bytes;

use super::{tests::config, *};

/// What the host shows for `failure`: the first printable attachment, the description an
/// emitter gives its own failure.
pub(super) fn description<C>(failure: &Report<C>) -> Option<String> {
    failure.frames().find_map(|frame| match frame.kind() {
        error_stack::FrameKind::Attachment(error_stack::AttachmentKind::Printable(attachment)) => {
            Some(attachment.to_string())
        }
        error_stack::FrameKind::Context(_) | error_stack::FrameKind::Attachment(_) => None,
    })
}

async fn system_resolver() -> nervix_dns::DnsResolver {
    nervix_dns::DnsResolver::load(
        nervix_dns::DnsConfiguration::system(),
        nervix_dns::DnsSettings::default(),
    )
    .await
    .assured("the host resolver configuration loads in tests")
}

/// A request that never reached a receiver keeps the request error beneath its failure, and
/// the description the host shows names its cause but not the endpoint's URL, which can carry
/// credentials.
#[nervix_primitives::test]
async fn an_http_export_without_an_answer_keeps_the_request_error_without_its_url() {
    let transport = OtlpEncoder::transport_from_config(
        &config(&[
            ("endpoint", "http://127.0.0.1:0"),
            ("protocol", "http/protobuf"),
            ("timeout_ms", "1000"),
        ]),
        &system_resolver().await,
        &Default::default(),
    )
    .unwrap_or_else(|error| {
        panic!("an unavailable endpoint must initialize for publish-time retry: {error:?}")
    });
    let outcome = transport
        .export(OtelExportService::Logs, Bytes::new(), None)
        .await;
    let OtelTransportOutcome::Failed(error) = outcome else {
        panic!("an unavailable endpoint must fail as infrastructure");
    };
    assert_eq!(
        error.current_context(),
        &EmitterWriteError::Publish {
            connector: ConnectorKind::Otel.keyword()
        },
        "an unreachable receiver is a failure the host retries"
    );
    assert!(
        matches!(
            error.downcast_ref::<transport::OtelExportError>(),
            Some(transport::OtelExportError::HttpRequest)
        ),
        "{error:?}"
    );
    assert!(error.contains::<reqwest::Error>(), "{error:?}");
    let description = description(&error).assured("an export failure describes itself");
    assert!(
        description.starts_with("OTEL HTTP export request failed: error sending request"),
        "{description}"
    );
    assert!(
        !description.contains("127.0.0.1"),
        "the description names no URL: {description}"
    );
}

/// The emitter's own checks of its settings, behind the client schema's, keep each refusal typed
/// under the connector's name and describe it with the wording the emitter always gave it.
#[test]
fn each_settings_refusal_stays_typed_and_keeps_its_wording() {
    let refusals = [
        (
            OtelClientConfigError::EndpointScheme {
                scheme: "ftp".to_string(),
            },
            "OTEL endpoint must use http or https, found 'ftp'",
        ),
        (
            OtelClientConfigError::EndpointHost,
            "OTEL endpoint must include a host",
        ),
        (
            OtelClientConfigError::Protocol {
                protocol: "thrift".to_string(),
            },
            "invalid OTEL protocol 'thrift'; expected 'grpc' or 'http/protobuf'",
        ),
        (
            OtelClientConfigError::Compression {
                compression: "zstd".to_string(),
            },
            "invalid OTEL compression 'zstd'; expected 'gzip'",
        ),
        (
            OtelClientConfigError::TlsWithoutHttps,
            "OTEL TLS files require an https endpoint",
        ),
    ];
    for (refused, described) in refusals {
        let refusal = refused.refusal();
        assert_eq!(
            refusal.current_context(),
            &EmitterOpenError::InvalidConfiguration {
                connector: ConnectorKind::Otel.keyword()
            }
        );
        assert!(refusal.contains::<OtelClientConfigError>(), "{refusal:?}");
        assert_eq!(description(&refusal).as_deref(), Some(described));
    }

    // The contract's refusal of a client certificate without its key, which the client schema
    // already makes before the emitter opens, keeps its type and wording beneath the emitter's.
    let incomplete =
        OtlpEncoder::invalid_configuration(Report::new(ClientConfigError::IncompleteTlsIdentity));
    assert!(
        matches!(
            incomplete.downcast_ref::<ClientConfigError>(),
            Some(ClientConfigError::IncompleteTlsIdentity)
        ),
        "{incomplete:?}"
    );
    assert_eq!(
        description(&incomplete).as_deref(),
        Some("TLS client authentication requires both 'tls_cert_file' and 'tls_key_file'")
    );

    // An address the URL parser refuses keeps the parser's error beneath the refusal.
    let unparsed = url::Url::parse("collector.nervix.test")
        .change_context(OtelClientConfigError::Endpoint)
        .map_err(OtlpEncoder::invalid_configuration)
        .expect_err("a host without a scheme is no absolute URL");
    assert!(unparsed.contains::<url::ParseError>(), "{unparsed:?}");
    assert_eq!(
        description(&unparsed).as_deref(),
        Some("invalid OTEL endpoint: relative URL without a base")
    );
}

/// A trust root the node cannot read keeps the contract's read failure beneath the emitter's,
/// described by the file it names and the reason the node could not read it.
#[nervix_primitives::test]
async fn a_trust_root_that_cannot_be_read_keeps_the_contract_read_failure() {
    let missing = "/nervix/missing/ca.pem";
    let refused = OtlpEncoder::transport_from_config(
        &config(&[
            ("endpoint", "https://collector.nervix.test:4317"),
            ("protocol", "grpc"),
            ("timeout_ms", "1000"),
            ("tls_ca_file", missing),
        ]),
        &system_resolver().await,
        &Default::default(),
    );
    let Err(error) = refused else {
        panic!("an unreadable trust root cannot configure the client");
    };
    assert_eq!(
        error.current_context(),
        &EmitterOpenError::InvalidConfiguration {
            connector: ConnectorKind::Otel.keyword()
        }
    );
    assert!(
        matches!(
            error.downcast_ref::<nervix_connector::ClientConfigError>(),
            Some(nervix_connector::ClientConfigError::ReadTlsFile { path, .. })
                if path.as_os_str() == missing
        ),
        "{error:?}"
    );
    assert_eq!(
        description(&error),
        Some(format!(
            "failed to read OTEL TLS CA certificate '{missing}': No such file or directory (os \
             error 2)"
        ))
    );
}
