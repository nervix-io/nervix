//! Application argument and startup tests.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Assertions about parsed arguments and the application they configure.
//! - **Depends on.** The application module under test and the session test fixtures.
//! - **Must not know.** Production ownership beyond the parent module under test.

use std::{path::PathBuf, time::Duration};

use session_service::{current_word_prefix, word_start};
use test_fixtures::{test_addr, test_args, try_test_args};

use super::*;
use crate::memory_pressure::MemoryPressureConfigError;

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        write!(&mut out, "{byte:02x}").assured("writing a byte into a String cannot fail");
    }
    out
}

#[test]
fn args_parse_observability_listen_addr() {
    let args = test_args(&["--observability-listen-addr", "127.0.0.1:19090"]);
    let app = Application::try_from(args).expect("args should parse");
    assert_eq!(app.identity.observability_listen_addr, test_addr(19090));
}

#[test]
fn args_default_to_the_application_shutdown_timeouts() {
    let args = test_args(&[]);

    assert_eq!(
        args.settings.shutdown.shutdown_timeout.0,
        shutdown::DEFAULT_SHUTDOWN_TIMEOUT
    );
    assert_eq!(
        args.settings.shutdown.task_grace_period.0,
        Duration::from_secs(2)
    );
}

#[test]
fn args_parse_shutdown_timeout() {
    let args = test_args(&["--shutdown-timeout", "2m"]);

    assert_eq!(
        args.settings.shutdown.shutdown_timeout.0,
        Duration::from_secs(120)
    );
}

#[test]
fn args_parse_task_grace_period() {
    let args = test_args(&["--shutdown-task-grace-period", "4s"]);

    assert_eq!(
        args.settings.shutdown.task_grace_period.0,
        Duration::from_secs(4)
    );
}

#[test]
fn runtime_retry_keeps_its_cadence_when_raft_heartbeat_changes() {
    let args = test_args(&["--raft-heartbeat-interval", "2500ms"]);
    let app = Application::try_from(args).expect("args should parse");
    assert_eq!(
        app.settings
            .operational
            .control_plane
            .runtime_state_retry_interval(),
        Duration::from_millis(500)
    );

    let args = test_args(&[
        "--raft-heartbeat-interval",
        "2500ms",
        "--control-plane-runtime-state-retry-interval",
        "100ms",
    ]);
    let app = Application::try_from(args).expect("args should parse");
    assert_eq!(
        app.settings
            .operational
            .control_plane
            .runtime_state_retry_interval(),
        Duration::from_millis(100)
    );
}

#[test]
fn args_parse_temp_dir() {
    let args = test_args(&["--node-temp-directory", "/tmp/nervix-temp"]);
    let app = Application::try_from(args).expect("args should parse");
    assert_eq!(app.identity.temp_dir, PathBuf::from("/tmp/nervix-temp"));
}

#[test]
fn args_parse_resource_store_limits() {
    let args = test_args(&[
        "--resource-max-archive-bytes",
        "8MiB",
        "--resource-max-extracted-bytes",
        "32MiB",
        "--resource-max-file-count",
        "2048",
    ]);
    let app = Application::try_from(args).expect("args should parse");

    let limits = app.settings.resources.limits();
    assert_eq!(limits.max_archive_bytes, 8 * 1024 * 1024);
    assert_eq!(limits.max_extracted_bytes, 32 * 1024 * 1024);
    assert_eq!(limits.max_file_count, 2048);
}

#[test]
fn args_parse_web_console_listen_addr() {
    let args = test_args(&[
        "--web-console-listen-addr",
        "127.0.0.1:17420",
        "--web-console-https-listen-addr",
        "127.0.0.1:17443",
        "--web-console-tls-cert",
        "tls/dev/node.pem",
        "--web-console-tls-key",
        "tls/dev/node-key.pem",
    ]);
    let app = Application::try_from(args).expect("args should parse");
    assert_eq!(app.identity.web_console_listen_addr, test_addr(17420));
    assert_eq!(
        app.identity.web_console_https_listen_addr,
        Some(test_addr(17443))
    );
    assert_eq!(
        app.identity.web_console_tls_cert,
        Some(PathBuf::from("tls/dev/node.pem"))
    );
    assert_eq!(
        app.identity.web_console_tls_key,
        Some(PathBuf::from("tls/dev/node-key.pem"))
    );
}

#[test]
fn args_parse_operator_grpc_tls_files() -> Result<(), Report<AppError>> {
    let args = test_args(&[
        "--client-session-grpc-server-transport-mode",
        "https",
        "--client-session-grpc-server-https-listen-addr",
        "127.0.0.1:17443",
        "--client-session-grpc-server-https-advertise-addr",
        "session.example.com:17443",
        "--client-session-grpc-server-tls-cert",
        "/operator/session.pem",
        "--client-session-grpc-server-tls-key",
        "/operator/session-key.pem",
    ]);
    let app = Application::try_from(args)?;
    assert_eq!(
        app.identity.grpc_transport,
        GrpcTransport::Https {
            listen_addr: test_addr(17443),
            advertise_addr: "session.example.com:17443"
                .parse()
                .assured("the fixed DNS name and port satisfy the endpoint grammar"),
            certificate: PathBuf::from("/operator/session.pem"),
            private_key: PathBuf::from("/operator/session-key.pem"),
        }
    );
    Ok(())
}

#[test]
fn https_session_keeps_the_plaintext_address_as_the_peer_fallback() -> Result<(), Report<AppError>>
{
    let args = test_args(&[
        "--client-session-grpc-server-http-listen-addr",
        "127.0.0.1:19000",
        "--client-session-grpc-server-http-advertise-addr",
        "peer.example.com:19000",
        "--client-session-grpc-server-transport-mode",
        "https",
        "--client-session-grpc-server-https-listen-addr",
        "127.0.0.1:19090",
        "--client-session-grpc-server-https-advertise-addr",
        "client.example.com:19090",
        "--client-session-grpc-server-tls-cert",
        "session.pem",
        "--client-session-grpc-server-tls-key",
        "session-key.pem",
    ]);
    let app = Application::try_from(args)?;

    assert_eq!(app.identity.addr, test_addr(19000));
    assert_eq!(app.identity.interconnect_listen_addr, test_addr(19001));
    assert_eq!(
        app.identity.interconnect_advertise_addr,
        "peer.example.com:19001"
            .parse::<nervix_models::NodeEndpoint>()
            .assured("the peer endpoint is valid"),
    );
    assert_eq!(
        app.identity.grpc_transport,
        GrpcTransport::Https {
            listen_addr: test_addr(19090),
            advertise_addr: "client.example.com:19090"
                .parse()
                .assured("the client endpoint is valid"),
            certificate: PathBuf::from("session.pem"),
            private_key: PathBuf::from("session-key.pem"),
        }
    );
    Ok(())
}

#[test]
fn args_grpc_tls_requires_certificate() {
    let args = test_args(&[
        "--client-session-grpc-server-transport-mode",
        "https",
        "--client-session-grpc-server-https-listen-addr",
        "127.0.0.1:17443",
        "--client-session-grpc-server-https-advertise-addr",
        "session.example.com:17443",
        "--client-session-grpc-server-tls-key",
        "/operator/session-key.pem",
    ]);
    let Err(error) = Application::try_from(args) else {
        panic!("HTTPS provisioning requires a certificate");
    };
    assert!(matches!(
        error.current_context(),
        AppError::MissingGrpcTlsCertificate
    ));
}

#[test]
fn args_grpc_tls_requires_private_key() {
    let args = test_args(&[
        "--client-session-grpc-server-transport-mode",
        "https",
        "--client-session-grpc-server-https-listen-addr",
        "127.0.0.1:17443",
        "--client-session-grpc-server-https-advertise-addr",
        "session.example.com:17443",
        "--client-session-grpc-server-tls-cert",
        "/operator/session.pem",
    ]);
    let Err(error) = Application::try_from(args) else {
        panic!("HTTPS provisioning requires a private key");
    };
    assert!(matches!(
        error.current_context(),
        AppError::MissingGrpcTlsPrivateKey
    ));
}

#[test]
fn args_grpc_tls_refuses_material_in_http_mode() {
    for option in [
        "--client-session-grpc-server-tls-cert",
        "--client-session-grpc-server-tls-key",
    ] {
        let args = test_args(&[option, "/operator/session.pem"]);
        let Err(error) = Application::try_from(args) else {
            panic!("HTTP mode must refuse {option}");
        };
        assert!(matches!(
            error.current_context(),
            AppError::GrpcTlsRequiresHttps
        ));
    }
}

#[test]
fn args_grpc_tls_plaintext_default() -> Result<(), Report<AppError>> {
    let app = Application::try_from(test_args(&[]))?;
    assert_eq!(app.identity.grpc_transport, GrpcTransport::Http);
    Ok(())
}

#[test]
fn provisioning_refusals_name_the_options_they_refuse() {
    let args = test_args(&[
        "--client-session-grpc-server-tls-cert",
        "/operator/session.pem",
    ]);
    let Err(error) = Application::try_from(args) else {
        panic!("session TLS files require the HTTPS transport mode");
    };
    assert!(matches!(
        error.current_context(),
        AppError::GrpcTlsRequiresHttps
    ));
    assert_eq!(
        error.current_context().to_string(),
        "--client-session-grpc-server-tls-cert and --client-session-grpc-server-tls-key require \
         --client-session-grpc-server-transport-mode https"
    );

    let args = test_args(&["--web-console-advertise-addr", "not an endpoint"]);
    let Err(error) = Application::try_from(args) else {
        panic!("a web console advertise address must parse");
    };
    assert!(matches!(
        error.current_context(),
        AppError::ParseWebConsoleAdvertiseAddress
    ));
    assert_eq!(
        error.current_context().to_string(),
        "failed to parse the web console advertise address --web-console-advertise-addr"
    );
}

#[test]
fn args_grpc_tls_requires_https_addresses() {
    let args = test_args(&[
        "--client-session-grpc-server-transport-mode",
        "https",
        "--client-session-grpc-server-tls-cert",
        "/operator/session.pem",
        "--client-session-grpc-server-tls-key",
        "/operator/session-key.pem",
    ]);
    let Err(error) = Application::try_from(args) else {
        panic!("HTTPS provisioning requires a listen address");
    };
    assert!(matches!(
        error.current_context(),
        AppError::MissingGrpcHttpsListenAddress
    ));

    let args = test_args(&[
        "--client-session-grpc-server-transport-mode",
        "https",
        "--client-session-grpc-server-https-listen-addr",
        "127.0.0.1:17443",
        "--client-session-grpc-server-tls-cert",
        "/operator/session.pem",
        "--client-session-grpc-server-tls-key",
        "/operator/session-key.pem",
    ]);
    let Err(error) = Application::try_from(args) else {
        panic!("HTTPS provisioning requires an advertised address");
    };
    assert!(matches!(
        error.current_context(),
        AppError::MissingGrpcHttpsAdvertiseAddress
    ));
}

#[test]
fn parse_and_text_encoding_helpers_roundtrip() {
    assert_eq!(current_word_prefix("CREATE SCHE", 11), "sche");
    assert_eq!(word_start("CREATE SCHE", 11), 7);
    assert_eq!(
        parse_human_duration("1500ms").expect("valid duration"),
        Duration::from_millis(1500)
    );
    assert_eq!(
        parse_human_bytes("1.5MiB").expect("valid bytes"),
        ubyte::ByteUnit::Mebibyte(1) + ubyte::ByteUnit::Kibibyte(512)
    );
    assert_eq!(
        parse_trace_sample_ratio("0.25").expect("valid ratio"),
        nervix_models::SampleRatio::new(0.25)
    );
    assert!(parse_trace_sample_ratio("1.25").is_err());

    let bytes = vec![0xde, 0xad, 0xbe, 0xef];
    let hex = encode_hex(&bytes);
    assert_eq!(hex, "deadbeef");

    assert!(parse_human_duration("oops").is_err());
    assert!(parse_human_bytes("oops").is_err());
}

/// Every option the node reads as a duration.
const DURATION_OPTIONS: [&str; 11] = [
    "--node-unavailability-timeout",
    "--gossip-interval",
    "--clock-skew-tolerance",
    "--raft-heartbeat-interval",
    "--transaction-idle-timeout",
    "--transaction-tombstone-retention",
    "--command-retry-validity",
    "--runtime-state-snapshot-interval",
    "--memory-pressure-check-interval",
    "--memory-pressure-resume-jitter",
    "--shutdown-timeout",
];

#[test]
fn server_args_refuse_duration_text_longer_than_a_duration() {
    // Spans that add up to the last second a duration holds, with fractions of exactly one more
    // second, used to make the duration library panic while the command line was read.
    for value in [
        "18446744073709551615.5s500000000ns",
        "18446744073709551615s 1000000000ns",
    ] {
        for option in DURATION_OPTIONS {
            let error = try_test_args(&[option, value])
                .expect_err("the value is longer than a duration can be");
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::ValueValidation,
                "{option} {value}"
            );
            let rendered = error.to_string();
            assert!(
                rendered.contains(&format!("invalid value '{value}' for '{option}")),
                "{rendered}"
            );
            assert!(
                rendered.contains("invalid duration: it is longer than a duration can be"),
                "{rendered}"
            );
        }
    }
}

#[test]
fn server_args_report_why_duration_text_is_malformed() {
    for option in DURATION_OPTIONS {
        let error = try_test_args(&[option, "oops"]).expect_err("the value is not a duration");
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
        let rendered = error.to_string();
        assert!(
            rendered.contains("invalid duration: expected number at 0"),
            "{rendered}"
        );
    }
}

#[test]
fn a_refused_command_line_value_names_its_reason_once() {
    let duration = parse_human_duration("oops").expect_err("the value is not a duration");
    let ratio = parse_trace_sample_ratio("often").expect_err("the value is not a number");
    let float_cause = "often"
        .parse::<f64>()
        .expect_err("the value is not a number");

    assert_eq!(
        format!("{duration:#}"),
        "invalid duration: expected number at 0"
    );
    assert_eq!(
        format!("{ratio:#}"),
        format!("invalid trace sample ratio: {float_cause}")
    );

    let refused = try_test_args(&["--node-trace-export-sample-ratio", "often"])
        .expect_err("the value is not a number");
    assert_eq!(refused.kind(), clap::error::ErrorKind::ValueValidation);
    let rendered = refused.to_string();
    assert_eq!(
        rendered
            .matches(&format!("invalid trace sample ratio: {float_cause}"))
            .count(),
        1,
        "{rendered}"
    );
}

#[test]
fn server_args_parse_memory_pressure_options() {
    let args = test_args(&[
        "--memory-high-watermark",
        "2MiB",
        "--memory-low-watermark",
        "1MiB",
        "--memory-pressure-check-interval",
        "250ms",
        "--memory-pressure-resume-jitter",
        "500ms",
    ]);
    let app = Application::try_from(args).expect("args should parse");
    let memory_pressure = app
        .settings
        .memory_pressure
        .config()
        .expect("memory pressure configured");

    assert_eq!(memory_pressure.high_watermark, ubyte::ByteUnit::Mebibyte(2));
    assert_eq!(memory_pressure.low_watermark, ubyte::ByteUnit::Mebibyte(1));
    assert_eq!(memory_pressure.check_interval, Duration::from_millis(250));
    assert_eq!(memory_pressure.resume_jitter, Duration::from_millis(500));
}

#[test]
fn server_args_reject_incomplete_memory_pressure_watermarks() {
    let args = test_args(&["--memory-high-watermark", "2MiB"]);

    let error = Application::try_from(args).expect_err("low watermark is required");
    assert!(format!("{error:?}").contains("memory high watermark requires"));
}

#[test]
fn server_args_reject_a_low_watermark_at_or_above_the_high_one() {
    let args = test_args(&[
        "--memory-high-watermark",
        "1MiB",
        "--memory-low-watermark",
        "2MiB",
    ]);

    let error = Application::try_from(args).expect_err("the low watermark must be lower");
    assert!(matches!(
        error.current_context(),
        AppError::InvalidMemoryPressureConfig
    ));
    assert_eq!(
        error.downcast_ref::<MemoryPressureConfigError>(),
        Some(&MemoryPressureConfigError::LowWatermarkNotBelowHigh {
            low: ubyte::ByteUnit::Mebibyte(2),
            high: ubyte::ByteUnit::Mebibyte(1),
        })
    );
}

#[test]
fn server_args_parse_opentelemetry_options() {
    let args = test_args(&[
        "--node-trace-export-otlp-endpoint",
        "http://collector:4317",
        "--node-trace-export-service-name",
        "nervix-test",
        "--node-trace-export-sample-ratio",
        "0.5",
    ]);
    let app = Application::try_from(args).expect("args should parse");

    assert_eq!(
        app.identity.trace_collector,
        Some(
            TraceCollector::new("http://collector:4317", "nervix-test".to_owned())
                .expect("a collector URI")
        )
    );
    assert_eq!(
        app.settings.operational.traces.sample_ratio(),
        nervix_models::SampleRatio::new(0.5)
    );
}

#[test]
fn server_args_do_not_require_opentelemetry_options() {
    let app = Application::try_from(test_args(&[])).expect("args should parse");

    assert_eq!(app.identity.trace_collector, None);
    assert_eq!(
        app.settings.operational.traces,
        nervix_models::TraceExportCapabilities::default()
    );
}

#[test]
#[cfg(not(feature = "shuttle"))]
fn a_collector_endpoint_alone_provisions_trace_export() {
    let app = Application::try_from(test_args(&[
        "--node-trace-export-otlp-endpoint",
        "http://collector:4317",
    ]))
    .expect("args should parse");

    let export = app
        .trace_export()
        .expect("an endpoint provisions the node's trace export");
    assert_eq!(
        export.collector,
        &TraceCollector::new("http://collector:4317", "nervix".to_owned())
            .expect("a collector URI")
    );
    assert_eq!(
        export.capabilities,
        &nervix_models::TraceExportCapabilities::default()
    );
}

#[test]
fn server_args_refuse_an_empty_trace_collector_endpoint() {
    let refused = Application::try_from(test_args(&["--node-trace-export-otlp-endpoint", ""]))
        .expect_err("an empty endpoint names no collector");

    assert!(matches!(
        refused.current_context(),
        AppError::ParseTraceCollectorEndpoint
    ));
}

#[test]
fn server_args_reject_invalid_opentelemetry_sample_ratio() {
    let result = try_test_args(&["--node-trace-export-sample-ratio", "2.0"]);

    assert!(result.is_err());
}
