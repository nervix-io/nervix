//! One HTTP endpoint a scenario posts payloads to.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** What the endpoint has to answer for a payload to count as taken: that it admitted
//!   the payload, or that the graph completed it.
//! - **Depends on.** The harness's HTTP requests.
//! - **Must not know.** Which node serves the endpoint, or what its graph makes of a payload.

use std::io;

use super::cluster::{AcknowledgedHttpPublisher, publish_http_uri_with_headers};

/// An HTTP endpoint, by when it answers a payload it takes.
pub(crate) enum HttpIntake {
    /// It answers as soon as it admitted the payload, whatever the graph still makes of it.
    Admitting { uri: String, host: String },
    /// It answers once the graph has completed the payload.
    Acknowledging(AcknowledgedHttpPublisher),
}

impl HttpIntake {
    /// Posts `payload` once and returns when the endpoint took it. Any other answer is an error.
    pub(crate) async fn post_once(&self, payload: &str) -> io::Result<()> {
        match self {
            Self::Admitting { uri, host } => {
                publish_http_uri_with_headers(
                    uri.clone(),
                    host,
                    payload.as_bytes(),
                    "application/json",
                    &[],
                )
                .await
            }
            Self::Acknowledging(publisher) => publisher.publish_once(payload).await,
        }
    }
}
