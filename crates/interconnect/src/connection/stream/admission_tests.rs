//! A backup section opening keeps its original HTTP/2 stream while receiver admission is full.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "drives a queued backup opening over HTTP/2")
)]

use std::time::Duration;

use nervix_execution::MemoryClass;
use nervix_models::DomainName;
use nervix_primitives::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        oneshot,
    },
    task::{AbortOnDropHandle, spawn},
    time::timeout,
};

use super::*;
use crate::{
    InterconnectStreamRequest, PeerReceiveSettings, RkyvMessage, TransportOptions,
    backup::FetchCapturedSection,
    request::{RequestEnvelope, StreamHandlerError},
    tests::{ConnectedTransports, bound_transports_with_options},
};

#[nervix_primitives::test]
async fn a_backup_section_opening_keeps_its_stream_until_the_receiver_has_room()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let ConnectedTransports {
        transport_a,
        transport_b,
        ..
    } = bound_transports_with_options(TransportOptions::default()).await;
    let executor = Executor::default();
    let fetch = FetchCapturedSection {
        coordination: transport_a.next_coordination_identity()?,
        domain: DomainName::parse("default")?,
        path: "domains/default/state/section".to_owned(),
    };
    let node_id = fetch.coordination.coordinator().clone();
    let process_epoch = fetch.coordination.process_epoch();
    let peer = InboundPeer {
        addr: transport_a.local_addr(),
        relay_owner: transport_b
            .inner
            .bind_relay_owner(&node_id, process_epoch, 1)?,
        node_id,
        advertised_host: "localhost".to_owned(),
        process_epoch,
        class: PoolClass::Bulk,
    };
    let calls = StdArc::new(AtomicUsize::new(0));
    transport_b.register_stream_handler::<FetchCapturedSection, _, _>({
        let expected = fetch.clone();
        let calls = calls.clone();
        let executor = executor.clone();
        move |_, received| {
            assert_eq!(received, expected);
            calls.fetch_add(1, Ordering::Relaxed);
            let executor = executor.clone();
            async move {
                let chunk = executor
                    .charge_owned(MemoryClass::Bulk, b"section".to_vec())
                    .await
                    .map_err(StreamHandlerError::with_cause)?;
                Ok(StreamingResponse::new(
                    7,
                    futures_util::stream::iter([Ok(chunk)]),
                ))
            }
        }
    })?;
    let (payload, charge) = fetch
        .encode_rkyv(
            executor.clone(),
            PoolClass::Bulk,
            PoolClass::Bulk.payload_limit(&executor),
        )
        .await?;
    drop(charge);
    let body = wire::encode_stream_request(
        &executor,
        StreamRequestEnvelope {
            receive: PeerReceiveSettings::default().bounds(),
            request: RequestEnvelope {
                class: PoolClass::Bulk,
                request: FetchCapturedSection::NAME.to_owned(),
                payload,
            },
        },
    )
    .await?;

    let slots = StdArc::new(Semaphore::new(1));
    let occupied = slots.acquire().await?;
    let (waiting, pending) = oneshot::channel();
    let (client_io, server_io) = tokio::io::duplex(1024);
    let state = transport_b.inner.clone();
    let slots = slots.clone();
    let server = AbortOnDropHandle::new(spawn(async move {
        let mut connection = server::handshake(server_io).await?;
        let (request, response) = connection
            .accept()
            .await
            .assured("the client sends an opening")?;
        let opening = state.handle_waiting_byte_stream(peer, request, response, slots);
        tokio::pin!(opening);
        assert!(futures_util::poll!(opening.as_mut()).is_pending());
        waiting
            .send(())
            .assured("the client is waiting for the saturated receiver");
        nervix_primitives::select! {
            outcome = &mut opening => outcome?,
            closed = poll_fn(|cx| connection.poll_closed(cx)) => closed?,
        }
        poll_fn(|cx| connection.poll_closed(cx)).await?;
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    }));
    let (client, connection) = h2::client::handshake(client_io).await?;
    let driver = AbortOnDropHandle::new(spawn(connection));
    let mut client = client.ready().await?;
    let (mut reply, mut upload) = client.send_request(
        Request::post(format!("https://localhost{WAITING_STREAM_PATH}"))
            .header(http::header::CONTENT_LENGTH, body.len())
            .body(())?,
        false,
    )?;
    upload.send_data(Bytes::copy_from_slice(body.as_ref()), true)?;
    timeout(Duration::from_secs(5), pending).await??;
    assert!(timeout(Duration::from_secs(1), &mut reply).await.is_err());
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    drop(occupied);
    let response = timeout(Duration::from_secs(5), reply).await??;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    timeout(Duration::from_secs(5), async {
        let mut received = Vec::new();
        while let Some(chunk) = body.data().await {
            nervix_primitives::task::consume_budget().await;
            received.extend_from_slice(&chunk?);
        }
        assert_eq!(received, b"section");
        Ok::<(), h2::Error>(())
    })
    .await??;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    drop(server);
    drop(driver);
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
    Ok(())
}
