//! HTTP traffic that goes on beside a scenario's other steps.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** Posting numbered payloads to one HTTP endpoint, one after another at a bounded rate,
//!   counting the ones the endpoint admitted, and ending between two payloads.
//! - **Depends on.** The address of a node's HTTP listener and the harness's HTTP request.
//! - **Must not know.** Whether the node is a process of its own or runs inside this one, or what
//!   its graph makes of a payload.

use std::{io, time::Duration};

use meticulous::OptionExt as _;
use nervix_primitives::{
    sync::{CancellationToken, watch},
    task::AbortOnDropHandle,
    time::{sleep, timeout},
};

use super::cluster::publish_http_uri_with_headers;

/// How long the load waits after one payload's answer before it posts the next payload.
const PAUSE: Duration = Duration::from_millis(10);

/// How long a scenario waits for the load to reach what it asks for.
const OBSERVATION_TIMEOUT: Duration = Duration::from_secs(60);

/// What a payload template writes in the place of the payload's own number.
const NUMBER: &str = "{{load_id}}";

/// Where the load is.
#[derive(Clone, Debug)]
enum Standing {
    /// It posts one payload after another.
    Posting,
    /// It ended between two payloads because the scenario asked it to.
    Ended,
    /// Its endpoint did not admit a payload, which ended it.
    Refused { error: String },
}

#[derive(Clone, Debug)]
struct Observation {
    admitted: u64,
    standing: Standing,
}

/// HTTP traffic that goes on until the scenario ends it, or its endpoint admits no more.
///
/// Every payload carries a number of its own, so whoever counts what the graph holds afterwards
/// can tell a payload that was lost from one that came twice.
pub(crate) struct HttpLoad {
    ending: CancellationToken,
    observation: watch::Receiver<Observation>,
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
    /// Posts the templates to `uri` over and over in the order given, each payload with the next
    /// number from `first_id` on.
    pub(crate) fn start(
        uri: String,
        host: &str,
        first_id: u64,
        payload_templates: Vec<String>,
    ) -> io::Result<Self> {
        if payload_templates.is_empty() {
            return Err(io::Error::other(
                "an HTTP load requires at least one payload template",
            ));
        }
        for template in &payload_templates {
            if !template.contains(NUMBER) {
                return Err(io::Error::other(format!(
                    "every HTTP load payload must contain {NUMBER}: {template}"
                )));
            }
        }
        let ending = CancellationToken::new();
        let (publish, observation) = watch::channel(Observation {
            admitted: 0,
            standing: Standing::Posting,
        });
        let traffic = Traffic {
            ending: ending.clone(),
            observation: publish,
            uri,
            host: host.to_string(),
            payload_templates,
        };
        Ok(Self {
            ending,
            observation,
            _task: AbortOnDropHandle::new(nervix_primitives::task::spawn(traffic.run(first_id))),
        })
    }

    /// Waits until the endpoint admitted `expected` payloads in all.
    pub(crate) async fn wait_for_admissions(&mut self, expected: u64) -> io::Result<()> {
        let reached = timeout(OBSERVATION_TIMEOUT, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let current = self.observation.borrow_and_update().clone();
                if current.admitted >= expected {
                    return Ok(());
                }
                match current.standing {
                    Standing::Posting => {}
                    Standing::Ended => {
                        return Err(io::Error::other(format!(
                            "the HTTP load ended after {} of {expected} admissions",
                            current.admitted
                        )));
                    }
                    Standing::Refused { error } => {
                        return Err(io::Error::other(format!(
                            "the HTTP load stopped after {} of {expected} admissions: {error}",
                            current.admitted
                        )));
                    }
                }
                self.next_observation().await?;
            }
        })
        .await;
        match reached {
            Ok(result) => result,
            Err(_) => Err(io::Error::other(format!(
                "the endpoint admitted {} of {expected} HTTP load payloads within {}",
                self.observation.borrow().admitted,
                humantime::format_duration(OBSERVATION_TIMEOUT),
            ))),
        }
    }

    /// Waits until the endpoint admitted `more` payloads beyond the ones it admitted so far.
    pub(crate) async fn wait_for_more_admissions(&mut self, more: u64) -> io::Result<()> {
        let admitted = self.observation.borrow().admitted;
        let expected = admitted
            .checked_add(more)
            .assured("one scenario posts far fewer than u64::MAX payloads");
        self.wait_for_admissions(expected).await
    }

    /// Ends the load once the payload it is posting was answered, and returns how many payloads
    /// the endpoint admitted. A load that a refusal ended before is an error.
    pub(crate) async fn end(mut self) -> io::Result<u64> {
        self.ending.cancel();
        let ended = timeout(OBSERVATION_TIMEOUT, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let current = self.observation.borrow_and_update().clone();
                match current.standing {
                    Standing::Posting => {}
                    Standing::Ended => return Ok(current.admitted),
                    Standing::Refused { error } => {
                        return Err(io::Error::other(format!(
                            "the HTTP load stopped after {} admissions: {error}",
                            current.admitted
                        )));
                    }
                }
                self.next_observation().await?;
            }
        })
        .await;
        match ended {
            Ok(result) => result,
            Err(_) => Err(io::Error::other(format!(
                "the payload the HTTP load was posting was not answered within {}",
                humantime::format_duration(OBSERVATION_TIMEOUT),
            ))),
        }
    }

    async fn next_observation(&mut self) -> io::Result<()> {
        self.observation
            .changed()
            .await
            .map_err(|_| io::Error::other("the HTTP load ended without saying how"))
    }
}

/// What the load's task posts, and where it says how far it came.
struct Traffic {
    ending: CancellationToken,
    observation: watch::Sender<Observation>,
    uri: String,
    host: String,
    payload_templates: Vec<String>,
}

impl Traffic {
    async fn run(self, first_id: u64) {
        let mut admitted = 0_u64;
        let mut number = first_id;
        for template in self.payload_templates.iter().cycle() {
            nervix_primitives::task::consume_budget().await;
            if self.ending.is_cancelled() {
                self.say(admitted, Standing::Ended);
                return;
            }
            let payload = template.replace(NUMBER, &number.to_string());
            let published = publish_http_uri_with_headers(
                self.uri.clone(),
                &self.host,
                payload.as_bytes(),
                "application/json",
                &[],
            )
            .await;
            if let Err(error) = published {
                let error = error.to_string();
                self.say(admitted, Standing::Refused { error });
                return;
            }
            admitted = admitted
                .checked_add(1)
                .assured("one scenario posts far fewer than u64::MAX payloads");
            number = number
                .checked_add(1)
                .assured("a scenario numbers its payloads far below u64::MAX");
            self.say(admitted, Standing::Posting);
            nervix_primitives::select! {
                () = self.ending.cancelled() => {}
                () = sleep(PAUSE) => {}
            }
        }
    }

    fn say(&self, admitted: u64, standing: Standing) {
        self.observation
            .send_replace(Observation { admitted, standing });
    }
}
