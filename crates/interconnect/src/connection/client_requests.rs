//! HTTP/2 client request execution on an admitted connection.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Request framing, bounded response reads, deadlines and reset observations.
//! - **Depends on.** Admitted client connections, charged buffers and transport options.
//! - **Must not know.** Graph routing, scheduling decisions or connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::task::Poll;

use futures_util::FutureExt as _;
use http::Response;

use super::{
    stream::{STREAM_WAIT_HEADER, WAIT_OVER_STATUS, named_wait_nanos},
    *,
};
use crate::ExchangeDeadline;

/// Send `body`, when the request has one, and take the head of the peer's answer.
///
/// A peer can answer, or end the stream, before it took the whole request (RFC 9113, section 8.1),
/// and a lost connection takes no more of it. The send fails then. What ended the stream is the
/// outcome, not that the rest of the request went nowhere.
async fn answer_head(
    stream: &mut h2::SendStream<Bytes>,
    body: Option<ChargedBytes>,
    mut answer: h2::client::ResponseFuture,
) -> Result<Response<RecvStream>, Report<TransportError>> {
    let sent = match body {
        Some(body) if !body.is_empty() => send_body(stream, body).await,
        Some(_) | None => Ok(()),
    };
    let answered = match sent {
        Ok(()) => answer.await,
        Err(unsent) => match futures_util::poll!(&mut answer) {
            Poll::Ready(answered) => answered,
            Poll::Pending => return Err(unsent),
        },
    };
    answered.map_err(|error| Report::new(TransportError::from(error)))
}

impl ClientConnection {
    /// The handle a new stream opens through. A peer that takes no new stream on this connection
    /// refuses it here, before anything is sent, and the refusal tells the connection's slot to
    /// dial the next connection beside this one.
    pub(super) async fn stream_opener(
        &self,
    ) -> Result<client::SendRequest<Bytes>, Report<TransportError>> {
        match self.sender.clone().ready().await {
            Ok(sender) => Ok(sender),
            Err(error) => {
                self.refused.cancel();
                Err(Report::new(TransportError::from(error)))
            }
        }
    }

    /// Whether a new stream may open on this connection. HTTP/2 tells that the peer takes no more
    /// of them only to whoever is about to open one, so this asks as an opening does, and a refusal
    /// likewise makes the slot dial the next connection.
    pub(super) fn takes_new_streams(&self) -> bool {
        if self.retiring.is_cancelled() || self.closed.is_cancelled() {
            return false;
        }
        // A connection that would make an opening wait takes it once another stream ended.
        !matches!(self.stream_opener().now_or_never(), Some(Err(_)))
    }

    /// Open a response stream and take its head. When the caller names `waits_until`, the peer
    /// learns how long the request may still wait for others there, and a peer that has nothing to
    /// answer with by then ends the opening as past that deadline.
    pub(super) async fn request_stream_raw(
        &self,
        state: &TransportState,
        request: RawRequest<'_>,
        waits_until: Option<ExchangeDeadline>,
    ) -> Result<(RecvStream, u64), Report<TransportError>> {
        if self.closed.is_cancelled() {
            return Err(Report::new(TransportError::Closed(
                self.key.endpoint.clone(),
            )));
        }
        let RawRequest {
            path,
            body,
            response_class,
            response_limit,
            deadline,
            headers,
        } = request;
        let operation = async {
            let sender = self.stream_opener().await?;
            let mut request_url = url::Url::parse("https://localhost/")
                .assured("the fixed HTTPS request base is a valid URL");
            request_url
                .set_host(Some(&self.request_host))
                .map_err(|error| {
                    Report::new(error).change_context(TransportError::InvalidServerName(
                        self.request_host.clone(),
                    ))
                })?;
            request_url.set_path(path);
            // Every body declares its length, which its receiver charges before reading it.
            let length = match &body {
                Some(body) => body.len(),
                None => 0,
            };
            let mut builder = Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(request_url.as_str())
                .header(http::header::CONTENT_LENGTH, length);
            for (name, value) in headers {
                builder = builder.header(*name, *value);
            }
            if let Some(waits_until) = waits_until {
                builder = builder.header(STREAM_WAIT_HEADER, named_wait_nanos(waits_until)?);
            }
            let request = builder.body(()).map_err(|error| {
                TransportError::with_cause(Report::new(error), TransportError::Http)
            })?;
            let end_stream = body.as_ref().is_none_or(ChargedBytes::is_empty);
            let (answer, mut send_stream) = {
                let mut sender = sender;
                sender
                    .send_request(request, end_stream)
                    .map_err(TransportError::from)?
            };
            let response = answer_head(&mut send_stream, body, answer).await?;
            let status = response.status();
            if let Some(waits_until) = waits_until
                && status == WAIT_OVER_STATUS
            {
                return Err(Report::new(TransportError::DeadlinePassed {
                    peer: self.key.node_id.clone(),
                    deadline: waits_until.kind(),
                }));
            }
            if !status.is_success() {
                return Err(read_error_response(
                    &state.executor,
                    response_class,
                    response_limit,
                    response,
                    waits_until,
                )
                .await);
            }
            let content_length = response
                .headers()
                .get(http::header::CONTENT_LENGTH)
                .ok_or_else(|| {
                    TransportError::Decode(
                        "streamed response omitted its content length".to_string(),
                    )
                })?
                .to_str()
                .map_err(|error| {
                    TransportError::with_cause(Report::new(error), TransportError::Decode)
                })?
                .parse::<u64>()
                .map_err(|error| {
                    TransportError::with_cause(Report::new(error), TransportError::Decode)
                })?;
            Ok((response.into_body(), content_length))
        };
        match crate::settings::within(deadline, operation).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(error)) => {
                state.observations.stream_reset(
                    self.key.class,
                    StreamResetReason::of(error.current_context()),
                );
                Err(error)
            }
            Err(deadline) => {
                state
                    .observations
                    .stream_reset(self.key.class, StreamResetReason::Deadline);
                Err(Report::new(TransportError::DeadlinePassed {
                    peer: self.key.node_id.clone(),
                    deadline,
                }))
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the transport performs this operation for each admitted frame or stream \
                      request"
        )
    )]
    pub(super) async fn request_raw(
        &self,
        state: &TransportState,
        request: RawRequest<'_>,
    ) -> Result<ReceivedBody, Report<TransportError>> {
        if self.closed.is_cancelled() {
            return Err(Report::new(TransportError::Closed(
                self.key.endpoint.clone(),
            )));
        }
        let RawRequest {
            path,
            body,
            response_class,
            response_limit,
            deadline,
            headers,
        } = request;
        let operation = async {
            let sender = self.stream_opener().await?;
            let mut request_url = url::Url::parse("https://localhost/")
                .assured("the fixed HTTPS request base is a valid URL");
            request_url
                .set_host(Some(&self.request_host))
                .map_err(|error| {
                    Report::new(error).change_context(TransportError::InvalidServerName(
                        self.request_host.clone(),
                    ))
                })?;
            request_url.set_path(path);
            // Every body declares its length, which its receiver charges before reading it.
            let length = match &body {
                Some(body) => body.len(),
                None => 0,
            };
            let mut builder = Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(request_url.as_str())
                .header(http::header::CONTENT_LENGTH, length);
            for (name, value) in headers {
                builder = builder.header(*name, *value);
            }
            let request = builder.body(()).map_err(|error| {
                TransportError::with_cause(Report::new(error), TransportError::Http)
            })?;
            let end_stream = body.as_ref().is_none_or(ChargedBytes::is_empty);
            let (response, mut stream) = {
                let mut sender = sender;
                sender
                    .send_request(request, end_stream)
                    .map_err(TransportError::from)?
            };
            let response = answer_head(&mut stream, body, response).await?;
            let status = response.status();
            let declared = declared_length(response.headers(), response_limit)?;
            if !status.is_success() {
                use super::control::CAPACITY_NOTICE_HEADER;

                let capacity_notice = status == StatusCode::TOO_MANY_REQUESTS
                    && headers
                        .iter()
                        .any(|(header, value)| *header == CAPACITY_NOTICE_HEADER && *value == "1")
                    && declared == 0
                    && response
                        .headers()
                        .get(CAPACITY_NOTICE_HEADER)
                        .is_some_and(|value| value == "1");
                let message = read_body(
                    &state.executor,
                    response_class.memory_class(),
                    declared,
                    response.into_body(),
                )
                .await?;
                if capacity_notice {
                    return Err(Report::new(crate::request::RemoteCapacityReady)
                        .change_context(TransportError::PoolExhausted));
                }
                return Err(Report::new(TransportError::RemoteRejected {
                    status: status.as_u16(),
                    message: String::from_utf8_lossy(message.as_ref()).into_owned(),
                }));
            }
            // The answer and its decoding are charged together before any of it is read, so its
            // decoding never waits for room behind the answer the caller holds.
            read_body_to_decode(
                &state.executor,
                response_class.memory_class(),
                declared,
                response.into_body(),
            )
            .await
        };
        match crate::settings::within(deadline, operation).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(error)) => {
                state.observations.stream_reset(
                    self.key.class,
                    StreamResetReason::of(error.current_context()),
                );
                Err(error)
            }
            Err(deadline) => {
                state
                    .observations
                    .stream_reset(self.key.class, StreamResetReason::Deadline);
                Err(Report::new(TransportError::DeadlinePassed {
                    peer: self.key.node_id.clone(),
                    deadline,
                }))
            }
        }
    }
}
