//! HTTP traffic that goes on beside a scenario's other steps.
//!
//! Outside the layer order: a harness module. It may name any layer, and no product code may name
//! it.
//!
//! - **Owns.** Posting numbered payloads to one HTTP endpoint, one after another at a bounded rate,
//!   and counting the ones the endpoint admitted.
//! - **Depends on.** The address of a node's HTTP listener and the harness's HTTP request.
//! - **Must not know.** Which node serves the endpoint, or what its graph makes of a payload.

use std::{io, time::Duration};

use meticulous::OptionExt as _;
use nervix_primitives::{
    sync::{CancellationToken, watch},
    task::AbortOnDropHandle,
    time::{sleep, timeout},
};

use super::cluster::publish_http_uri_with_headers;

const OBSERVATION_TIMEOUT: Duration = Duration::from_secs(60);
const HTTP_LOAD_INTERVAL: Duration = Duration::from_millis(10);

#[derive(Clone, Debug, Default)]
struct HttpLoadObservation {
    admitted: u64,
    failure: Option<String>,
}

/// HTTP traffic that remains active until its process exits or the scenario drops it.
pub(crate) struct HttpLoad {
    cancellation: CancellationToken,
    observation: watch::Receiver<HttpLoadObservation>,
    _task: AbortOnDropHandle<()>,
}

impl std::fmt::Debug for HttpLoad {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HttpLoad")
            .field("observation", &*self.observation.borrow())
            .finish_non_exhaustive()
    }
}

impl HttpLoad {
    /// Starts a bounded-rate HTTP load that replaces `{{load_id}}` in each payload template.
    pub(crate) fn start(
        uri: String,
        host: &str,
        first_id: u64,
        payload_templates: Vec<String>,
    ) -> io::Result<Self> {
        if payload_templates.is_empty() {
            return Err(io::Error::other(
                "server process HTTP load requires at least one payload template",
            ));
        }
        if payload_templates
            .iter()
            .any(|payload| !payload.contains("{{load_id}}"))
        {
            return Err(io::Error::other(
                "every server process HTTP load payload must contain {{load_id}}",
            ));
        }

        let cancellation = CancellationToken::new();
        let task_cancellation = cancellation.clone();
        let (observation_tx, observation) = watch::channel(HttpLoadObservation::default());
        let host = host.to_string();
        let task = nervix_primitives::task::spawn(async move {
            run_http_load(
                task_cancellation,
                observation_tx,
                uri,
                host,
                first_id,
                payload_templates,
            )
            .await;
        });
        Ok(Self {
            cancellation,
            observation,
            _task: AbortOnDropHandle::new(task),
        })
    }

    pub(crate) async fn wait_for_admissions(&mut self, expected: u64) -> io::Result<()> {
        let observed = timeout(OBSERVATION_TIMEOUT, self.poll_for_admissions(expected)).await;
        match observed {
            Ok(result) => result,
            Err(_) => Err(io::Error::other(format!(
                "server process admitted {} of {expected} HTTP load payloads within {}",
                self.observation.borrow().admitted,
                humantime::format_duration(OBSERVATION_TIMEOUT),
            ))),
        }
    }

    async fn poll_for_admissions(&mut self, expected: u64) -> io::Result<()> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let current = self.observation.borrow().clone();
            if current.admitted >= expected {
                return Ok(());
            }
            if let Some(failure) = current.failure {
                return Err(io::Error::other(format!(
                    "server process HTTP load stopped after {} admissions: {failure}",
                    current.admitted
                )));
            }
            self.observation.changed().await.map_err(|_| {
                io::Error::other("server process HTTP load ended without a terminal observation")
            })?;
        }
    }
}

impl Drop for HttpLoad {
    fn drop(&mut self) {
        self.cancellation.cancel();
    }
}

async fn run_http_load(
    cancellation: CancellationToken,
    observation: watch::Sender<HttpLoadObservation>,
    uri: String,
    host: String,
    first_id: u64,
    payload_templates: Vec<String>,
) {
    let mut admitted = 0_u64;
    let mut load_id = first_id;
    let mut template_index = 0_usize;
    loop {
        nervix_primitives::task::consume_budget().await;
        let payload_template = payload_templates
            .get(template_index)
            .assured("the template index is kept below the non-empty template list length");
        let payload = payload_template.replace("{{load_id}}", &load_id.to_string());
        let published = nervix_primitives::select! {
            () = cancellation.cancelled() => return,
            result = publish_http_uri_with_headers(
                uri.clone(),
                &host,
                payload.as_bytes(),
                "application/json",
                &[],
            ) => result,
        };
        if let Err(error) = published {
            observation.send_replace(HttpLoadObservation {
                admitted,
                failure: Some(error.to_string()),
            });
            return;
        }

        let Some(next_admitted) = admitted.checked_add(1) else {
            observation.send_replace(HttpLoadObservation {
                admitted,
                failure: Some("HTTP load admission count overflowed u64".to_string()),
            });
            return;
        };
        admitted = next_admitted;
        observation.send_replace(HttpLoadObservation {
            admitted,
            failure: None,
        });

        let Some(next_load_id) = load_id.checked_add(1) else {
            observation.send_replace(HttpLoadObservation {
                admitted,
                failure: Some("HTTP load identity overflowed u64".to_string()),
            });
            return;
        };
        load_id = next_load_id;
        let Some(next_template_index) = template_index.checked_add(1) else {
            observation.send_replace(HttpLoadObservation {
                admitted,
                failure: Some("HTTP load template index overflowed usize".to_string()),
            });
            return;
        };
        template_index = if next_template_index == payload_templates.len() {
            0
        } else {
            next_template_index
        };

        nervix_primitives::select! {
            () = cancellation.cancelled() => return,
            () = sleep(HTTP_LOAD_INTERVAL) => {}
        }
    }
}
