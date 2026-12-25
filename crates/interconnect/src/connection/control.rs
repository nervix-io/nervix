//! Typed control requests over an admitted HTTP/2 connection lease.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Leasing a control request's stream, checking an optional authenticated process
//!   fence on it, and encoding one control round trip on that lease.
//! - **Depends on.** The parent connection's leases, bounded wire codecs and request admission.
//! - **Must not know.** Domain clocks, graph readiness or the caller's retry policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::future::poll_fn;

use bytes::Bytes;
use error_stack::Report;
use h2::{RecvStream, server};
use http::{Method, Request, Response, StatusCode, Version, header};
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::Semaphore;

use super::{CONTROL_PATH, RawRequest, StreamLease, TransportState};
use crate::{ControlEnvelope, PoolClass, RequestSubquota, TransportError, wire};

pub(super) const CAPACITY_NOTICE_HEADER: &str = "x-nervix-capacity-notice";

pub(super) fn wants_capacity_notice(request: &Request<RecvStream>) -> bool {
    request.method() == Method::POST
        && request.uri().path() == CONTROL_PATH
        && request
            .headers()
            .get(CAPACITY_NOTICE_HEADER)
            .is_some_and(|value| value == "1")
}

/// The refusal headers say the request was never admitted. A clean end of the same response
/// says a slot became free. The HTTP/2 stream limit bounds these waiters and a reset or connection
/// close ends the obligation. The caller keeps its ordinary request deadline, if it supplied one.
pub(super) async fn notify_capacity(
    slots: &Semaphore,
    request: Request<RecvStream>,
    mut respond: server::SendResponse<Bytes>,
) -> Result<(), Report<TransportError>> {
    let response = Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .version(Version::HTTP_2)
        .header(CAPACITY_NOTICE_HEADER, "1")
        .header(header::CONTENT_LENGTH, "0")
        .body(())
        .map_err(|error| TransportError::with_cause(Report::new(error), TransportError::Http))?;
    let mut notice = respond
        .send_response(response, false)
        .map_err(TransportError::from)?;
    let room = async {
        // Return the flow control credit for the refused request without decoding it or taking a
        // request slot. The sender can finish writing it and read the notice even with a full pool.
        let mut body = request.into_body();
        while let Some(chunk) = body.data().await {
            nervix_primitives::task::consume_budget().await;
            let chunk = chunk.map_err(TransportError::from)?;
            body.flow_control()
                .release_capacity(chunk.len())
                .map_err(TransportError::from)?;
        }
        slots
            .acquire()
            .await
            .map_err(|_| Report::new(TransportError::ShuttingDown))
    };
    nervix_primitives::select! {
        reset = poll_fn(|cx| notice.poll_reset(cx)) => {
            reset.map_err(TransportError::from)?;
            Ok(())
        }
        permit = room => {
            drop(permit?);
            notice.send_data(Bytes::new(), true).map_err(TransportError::from)?;
            Ok(())
        }
    }
}

/// The caller chooses whether this operation names a node or an exact authenticated process.
/// The ordinary node operation retains no additional future state.
pub(crate) trait PeerProcessFence: Copy + Send + Sync {
    /// Whether the fence names one exact process.
    const NAMES_PROCESS: bool;

    fn expected_epoch(self) -> Option<u64>;
}

impl PeerProcessFence for () {
    const NAMES_PROCESS: bool = false;

    fn expected_epoch(self) -> Option<u64> {
        None
    }
}

impl PeerProcessFence for u64 {
    const NAMES_PROCESS: bool = true;

    fn expected_epoch(self) -> Option<u64> {
        Some(self)
    }
}

impl TransportState {
    /// Leases a stream of `class` and `subquota` toward `node_id`, waiting while liveness keeps the
    /// peer and its connection and until `deadline` when the caller names one, and refuses a
    /// replacement process when `fence` names the one the request is meant for.
    ///
    /// A request of a reserved kind leases its stream before it encodes its payload and keeps it
    /// until its answer is decoded. The payload's copy goes uncharged while the envelope's encoding
    /// waits for room, and so does the answer's payload while its typed decoding waits. No place of
    /// the incoming queue bounds those copies for a reserved kind, so the streams the peer's
    /// connection has bound them. A request holding such a place leases its stream only to
    /// exchange.
    pub(crate) async fn lease_control<F: PeerProcessFence>(
        &self,
        node_id: &ClusterNodeName,
        class: PoolClass,
        subquota: RequestSubquota,
        deadline: Option<crate::ExchangeDeadline>,
        fence: F,
    ) -> Result<StreamLease, Report<TransportError>> {
        let lease = self.lease(node_id, class, subquota, deadline).await?;
        if let Some(expected) = fence.expected_epoch() {
            let actual = lease.connection.peer_epoch;
            if expected != actual {
                return Err(Report::new(TransportError::PeerProcessChanged {
                    peer: node_id.clone(),
                    expected,
                    actual,
                }));
            }
        }
        Ok(lease)
    }

    /// Sends `control` on `lease` and reads its answer, for as long as the lease's connection
    /// lives and until `deadline` when the caller names one.
    pub(crate) async fn exchange_control(
        &self,
        lease: &StreamLease,
        control: ControlEnvelope,
        deadline: Option<crate::ExchangeDeadline>,
        capacity_notice: bool,
    ) -> Result<wire::Decoded<ControlEnvelope>, Report<TransportError>> {
        let class = control.pool_class();
        let bytes = wire::encode_rkyv(
            &self.executor,
            class.memory_class(),
            class.control_body_limit(&self.executor),
            control,
        )
        .await?;
        let response = lease
            .request_raw(
                self,
                RawRequest {
                    path: CONTROL_PATH,
                    body: Some(bytes),
                    response_class: class,
                    response_limit: class.control_body_limit(&self.executor),
                    deadline,
                    headers: if capacity_notice {
                        &[(CAPACITY_NOTICE_HEADER, "1")]
                    } else {
                        &[]
                    },
                },
            )
            .await?;
        // The response carries work the peer already did, so a full class holds it back rather
        // than discarding it. It was read with the room its decoding takes, so the decoding waits
        // for nothing behind it.
        wire::decode_rkyv_within::<ControlEnvelope>(
            &self.executor,
            response.bytes,
            response.decoding,
        )
        .await
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "loom"))))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "drives a capacity notice over HTTP/2")
)]
mod tests {
    use futures_util::FutureExt as _;
    use nervix_primitives::{
        sync::{StdArc, oneshot},
        task::spawn,
    };

    use super::*;

    #[nervix_primitives::test]
    async fn a_capacity_refusal_ends_only_after_the_receiving_slot_is_released()
    -> Result<(), Box<dyn std::error::Error>> {
        let (client_io, server_io) = tokio::io::duplex(1024);
        let slots = StdArc::new(Semaphore::new(1));
        let occupied = slots.acquire().await?;
        let receiving_slots = slots.clone();
        let (delivered, receipt) = oneshot::channel();
        let server = spawn(async move {
            let mut connection = server::handshake(server_io).await?;
            let (request, response) = connection.accept().await.expect("one test request")?;
            assert!(wants_capacity_notice(&request));
            let notice = notify_capacity(&receiving_slots, request, response);
            tokio::pin!(notice);
            nervix_primitives::select! {
                result = &mut notice => result?,
                closed = poll_fn(|cx| connection.poll_closed(cx)) => {
                    closed?;
                    panic!("the client keeps the notification stream open");
                }
            }
            // Drive the connection through the response's end, independent of HTTP/2 shutdown.
            nervix_primitives::select! {
                biased;
                observed = receipt => observed?,
                closed = poll_fn(|cx| connection.poll_closed(cx)) => {
                    closed?;
                    panic!("the client has yet to observe the end of the response");
                }
            }
            Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
        });
        let (client, connection) = h2::client::handshake(client_io).await?;
        let driver = spawn(connection);
        let mut client = client.ready().await?;
        let (response, _) = client.send_request(
            Request::post(format!("https://localhost{CONTROL_PATH}"))
                .header(CAPACITY_NOTICE_HEADER, "1")
                .body(())?,
            true,
        )?;
        let response = response.await?;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()[CAPACITY_NOTICE_HEADER], "1");
        let mut released = response.into_body();
        assert!(released.data().now_or_never().is_none());
        drop(occupied);
        while let Some(chunk) = released.data().await {
            nervix_primitives::task::consume_budget().await;
            assert!(chunk?.is_empty());
        }
        delivered
            .send(())
            .expect("the server is still driving HTTP/2");
        server
            .await?
            .expect("the server delivered the capacity notice");
        driver.abort();
        let _ = driver.await;
        Ok(())
    }
}
