//! Outside the layer order: authenticated HTTPS readiness verification for the local Snowflake
//! SQL API fixture.
//!
//! - **Owns.** Polling `POST /api/v2/statements` with `SELECT 1` over verified HTTPS until the
//!   fixture returns HTTP 200, `sqlState == "00000"`, and `data == [["1"]]`, within one bounded
//!   startup budget.
//! - **Depends on.** [`super::client::SnowflakeClient`] and `nervix_primitives::time`.
//! - **Must not know.** Container startup, Nervix connector plans or live Snowflake accounts.

use std::{io, time::Duration};

use thiserror::Error;

use super::client::{ExecutionOptions, SnowflakeClient, StatementOutcome, StatementRequest};

const PER_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const PROBE_INTERVAL: Duration = Duration::from_millis(200);

#[derive(Debug, Error)]
enum ReadinessProbeFailure {
    #[error("last probe error: {reason}")]
    Client { reason: String },
    #[error("SELECT 1 returned unexpected sqlState {sql_state:?}")]
    UnexpectedSqlState { sql_state: Option<String> },
    #[error("SELECT 1 returned {rows} row(s) with unexpected result shape")]
    UnexpectedRowShape { rows: usize },
    #[error("SELECT 1 returned HTTP 202 instead of 200")]
    StillRunning,
    #[error("SELECT 1 returned HTTP {status}")]
    HttpStatus { status: reqwest::StatusCode },
}

enum ProbeOutcome {
    Ready,
    Pending(ReadinessProbeFailure),
}

/// Authenticated HTTPS `SELECT 1` readiness check for a local Snowflake SQL API endpoint.
pub struct SnowflakeReadiness {
    origin: String,
    ca_pem: Vec<u8>,
    bearer_token: String,
}

impl SnowflakeReadiness {
    /// Create a readiness probe for `origin` using `ca_pem` and `bearer_token`.
    #[must_use]
    pub fn new(
        origin: impl Into<String>,
        ca_pem: Vec<u8>,
        bearer_token: impl Into<String>,
    ) -> Self {
        Self {
            origin: origin.into(),
            ca_pem,
            bearer_token: bearer_token.into(),
        }
    }

    /// Wait until `SELECT 1` returns HTTP 200 with `sqlState == "00000"` and cell `[["1"]]`,
    /// failing visibly with non-secret diagnostics if `budget` expires or TLS/origin setup fails.
    pub async fn wait(self, budget: Duration) -> io::Result<()> {
        let client = SnowflakeClient::with_timeout(
            &self.origin,
            &self.ca_pem,
            &self.bearer_token,
            PER_PROBE_TIMEOUT,
        )
        .map_err(|error| {
            io::Error::other(format!("Snowflake readiness client failed: {error:#}"))
        })?;

        let mut last_failure: Option<ReadinessProbeFailure> = None;
        let probe = async {
            loop {
                nervix_primitives::task::consume_budget().await;
                match probe_once(&client).await {
                    ProbeOutcome::Ready => return,
                    ProbeOutcome::Pending(reason) => last_failure = Some(reason),
                }
                nervix_primitives::time::sleep(PROBE_INTERVAL).await;
            }
        };

        if nervix_primitives::time::timeout(budget, probe)
            .await
            .is_ok()
        {
            return Ok(());
        }
        let detail = match last_failure {
            Some(failure) => failure.to_string(),
            None => "no probe completed".to_string(),
        };
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!(
                "Snowflake HTTPS readiness check SELECT 1 at {} did not succeed within \
                 {budget:?}; {detail}",
                self.origin
            ),
        ))
    }
}

async fn probe_once(client: &SnowflakeClient) -> ProbeOutcome {
    let request = StatementRequest::new("SELECT 1");
    let outcome = match client.execute(&request, &ExecutionOptions::default()).await {
        Ok(outcome) => outcome,
        Err(error) => {
            return ProbeOutcome::Pending(ReadinessProbeFailure::Client {
                reason: error.current_context().to_string(),
            });
        }
    };
    match outcome {
        StatementOutcome::Completed(completed) => {
            if completed.sql_state.as_deref() != Some("00000") {
                return ProbeOutcome::Pending(ReadinessProbeFailure::UnexpectedSqlState {
                    sql_state: completed.sql_state,
                });
            }
            let expected = vec![vec![Some("1".to_string())]];
            if completed.data != expected {
                return ProbeOutcome::Pending(ReadinessProbeFailure::UnexpectedRowShape {
                    rows: completed.data.len(),
                });
            }
            ProbeOutcome::Ready
        }
        StatementOutcome::Running(_) => ProbeOutcome::Pending(ReadinessProbeFailure::StillRunning),
        StatementOutcome::Rejected(failure) => {
            ProbeOutcome::Pending(ReadinessProbeFailure::HttpStatus {
                status: failure.status,
            })
        }
    }
}
