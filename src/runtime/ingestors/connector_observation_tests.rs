//! The runtime ingestor host's acknowledgement and lifecycle observations.
//!
//! Layer: test harness.
//! - **Owns.** Checks that the production host records every observation into its unit's retained
//!   children, reports a failed and a timed-out tree as distinct events, projects its transient
//!   status only while it lives, and names in that status the TLS file its client cannot use.
//! - **Depends on.** The production runtime ingestor host, the data-path domain fixture and the
//!   contract's typed failure of a TLS file.
//! - **Must not know.** Broker drivers, the ingestor loops or the metric registry's internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::{
    data_path_tests::{UnfoldingDomain, WAITING_INTAKE},
    *,
};

#[derive(Debug, thiserror::Error)]
#[error("the broker is gone")]
struct ConnectorReadFailed;

/// The rendered `source:` lines of the fixture's ingestor unit.
fn source_lines(fixture: &UnfoldingDomain) -> Vec<String> {
    let unit = DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            fixture.domain.clone(),
            ModelKind::Ingestor,
            fixture.ingestor.clone(),
        ),
        Unit::SINGLE,
    );
    fixture
        .runtime
        .inner
        .metrics
        .describe_ingestor_interactions(&unit)
}

/// Whether `lines` hold the line of `family` whose selector ends with `selector_end` and whose
/// rendered value is `value`.
fn shows(lines: &[String], family: &str, selector_end: &str, value: &str) -> bool {
    let prefix = format!("{family}{{");
    let suffix = format!("{selector_end}}} {value}");
    lines
        .iter()
        .any(|line| line.starts_with(&prefix) && line.ends_with(&suffix))
}

/// The next error the runtime reports, within a bound a single in-process report never needs.
async fn next_error(events: &mut broadcast::Receiver<RuntimeEvent>) -> String {
    let event = nervix_primitives::time::timeout(Duration::from_secs(10), events.recv())
        .await
        .expect("the host reports its event at once")
        .expect("the bus keeps every event of this check");
    let RuntimeEvent::Error(event) = event;
    event.message
}

/// An ingestor whose client names a TLS file the node cannot use shows that file with the reason it
/// cannot be read, which alone names no file, or with its damage.
#[test]
fn an_ingestor_names_the_tls_file_its_client_cannot_use_and_why() {
    let directory = tempfile::tempdir().assured("a temporary directory can be created");
    let shown = |unusable: Report<nervix_connector::ClientConfigError>| {
        let failure = unusable.change_context(IngestorError::Resume { connector: "fake" });
        ingestor_failure_reason(&failure)
    };
    let missing = directory.path().join("missing.pem");
    let unread = nervix_connector::read_tls_file(&missing, "TLS CA certificate")
        .expect_err("nothing was written to the fixture's path");
    assert_eq!(
        shown(unread),
        format!(
            "failed to read TLS CA certificate '{}': No such file or directory (os error 2)",
            missing.display()
        )
    );
    let key = directory.path().join("client.key");
    let on_one_line = "-----BEGIN PRIVATE KEY-----MadeUp-----END PRIVATE KEY-----";
    std::fs::write(&key, on_one_line).assured("the fixture is writable");
    let damaged = nervix_connector::TlsFile::read(key.clone(), "TLS private key")
        .assured("the fixture was just written")
        .required_private_key()
        .expect_err("a key on one line is a section without an end");
    let named = format!(
        "TLS private key '{}' has a PEM section without an end",
        key.display()
    );
    assert_eq!(shown(damaged), named);
}

#[nervix_primitives::test]
async fn the_runtime_host_counts_every_observation_and_names_a_timed_out_tree_a_timeout() {
    let mut fixture = UnfoldingDomain::start().await;
    let mut events = fixture.runtime.events().subscribe();
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;

    host.record_acknowledgement(&IngestorAcknowledgementOutcome::Acknowledged);
    host.record_acknowledgement(&IngestorAcknowledgementOutcome::Failed {
        reason: "the emitter refused the record".to_string(),
    });
    host.record_acknowledgement(&IngestorAcknowledgementOutcome::TimedOut {
        silence: Duration::from_secs(2),
    });
    host.record_acknowledgement(&IngestorAcknowledgementOutcome::Shutdown);
    host.record_transport_settlement(
        IngestorSettlementOperation::Reject,
        IngestorSettlementOutcome::Succeeded,
        Duration::from_millis(5),
    );
    host.record_resume(IngestorResumeOutcome::Failed);
    host.record_suspend(IngestorSuspendCause::Rejection);
    host.record_unconfirmed_stop(2);

    assert_eq!(
        next_error(&mut events).await,
        "ingestor ACK chain failed for ingestor 'event_source' in domain 'default': the emitter \
         refused the record"
    );
    assert_eq!(
        next_error(&mut events).await,
        "ingestor ACK chain for ingestor 'event_source' in domain 'default' timed out: no \
         acknowledgement progress within ACK TIMEOUT 2s"
    );
    let lines = source_lines(&fixture);
    for outcome in ["acknowledged", "failed", "timed_out", "shutdown"] {
        assert!(
            shows(
                &lines,
                "nervix_ingestor_ack_outcomes_total",
                &format!(",outcome=\"{outcome}\""),
                "total=1"
            ),
            "{outcome} is counted once: {lines:#?}"
        );
    }
    assert!(shows(
        &lines,
        "nervix_ingestor_transport_acknowledgements_total",
        ",operation=\"reject\",outcome=\"succeeded\"",
        "total=1"
    ));
    assert!(shows(
        &lines,
        "nervix_ingestor_transport_acknowledgement_duration_seconds",
        ",operation=\"reject\"",
        "count=1 sum_seconds=0.005"
    ));
    assert!(shows(
        &lines,
        "nervix_ingestor_resumes_total",
        ",outcome=\"failed\"",
        "total=1"
    ));
    assert!(shows(
        &lines,
        "nervix_ingestor_suspends_total",
        ",cause=\"rejection\"",
        "total=1"
    ));
    assert!(shows(
        &lines,
        "nervix_ingestor_unconfirmed_stop_positions_total",
        "",
        "total=2"
    ));

    host.record_transport_failure(
        &Report::new(ConnectorReadFailed).change_context(IngestorError::Read { connector: "test" }),
        Duration::from_millis(100),
    );
    assert!(shows(
        &source_lines(&fixture),
        "nervix_ingestor_transient_failure",
        "",
        "value=1"
    ));
    host.clear_transient_error();
    assert!(shows(
        &source_lines(&fixture),
        "nervix_ingestor_transient_failure",
        "",
        "value=0"
    ));
    host.record_transport_failure(
        &Report::new(ConnectorReadFailed).change_context(IngestorError::Read { connector: "test" }),
        Duration::from_millis(100),
    );
    drop(host);
    assert!(
        shows(
            &source_lines(&fixture),
            "nervix_ingestor_transient_failure",
            "",
            "value=0"
        ),
        "an ended host no longer projects the failure its unit still publishes"
    );

    fixture.finish().await;
}
