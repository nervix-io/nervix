//! Receive memory through the production socket, budget wait and message ownership.

use meticulous::OptionExt as _;

use super::*;

fn socket<S>(stream: S, executor: Executor) -> EndpointWebsocket<S> {
    EndpointWebsocket::new(
        stream,
        WebSocketConfig {
            max_frame_size: Some(32),
            max_message_size: Some(32),
            write_buffer_size: 128,
            max_write_buffer_size: 128 + 125 + 14,
            ..WebSocketConfig::default()
        },
        96,
        executor,
        OwedAnswers::for_test(),
    )
}

#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test(start_paused = true)]
async fn websocket_fragment_memory_wait_keeps_its_deadline_and_returns_excess_room() {
    use std::time::Duration;

    use futures_util::SinkExt as _;
    use nervix_primitives::time::advance;
    use tokio_tungstenite::{
        WebSocketStream,
        tungstenite::protocol::frame::{
            Frame,
            coding::{Data, OpCode},
        },
    };

    let executor = Executor::default();
    let data = executor.data_limits().data.as_u64();
    let filling = executor
        .try_reserve(DataKind::Source, data)
        .assured("the idle executor can grant all Data");
    let (server, client) = tokio::io::duplex(512);
    let mut server = socket(server, executor.clone());
    let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
    let deadline = PausableDeadline::start(Duration::from_secs(1));
    client
        .send(Message::Frame(Frame::message(
            b"caf".to_vec(),
            OpCode::Data(Data::Text),
            false,
        )))
        .await
        .assured("the client writes the first fragment");
    client
        .send(Message::Ping(vec![7]))
        .await
        .assured("a ping can follow the fragment");

    let mut expired = std::pin::pin!(deadline.expired());
    let ping = {
        let mut receiving = std::pin::pin!(server.receive(Some(&deadline)));
        assert!(futures_util::poll!(receiving.as_mut()).is_pending());
        assert_eq!(executor.data_memory().waiting_of(DataKind::Source), 1);
        assert_eq!(executor.data_memory().total_bytes, data);
        advance(Duration::from_secs(2)).await;
        assert!(futures_util::poll!(expired.as_mut()).is_pending());
        drop(filling);
        receiving
            .await
            .assured("the socket goes on")
            .assured("the ping arrives")
    };
    assert_eq!(ping.message, Message::Ping(vec![7]));
    assert_eq!(
        executor.data_memory().total_bytes,
        96,
        "the partial message holds room to finish"
    );

    client
        .send(Message::Frame(Frame::message(
            "é".as_bytes().to_vec(),
            OpCode::Data(Data::Continue),
            true,
        )))
        .await
        .assured("the client can finish the fragmented message");
    let message = server
        .receive(Some(&deadline))
        .await
        .assured("the socket goes on")
        .assured("the message arrives");
    let Message::Text(text) = &message.message else {
        panic!("expected the complete text message")
    };
    assert_eq!(text, "café");
    let capacity: u64 = text.capacity().arch_into();
    assert_eq!(executor.data_memory().total_bytes, capacity);
    drop(message);
    assert_eq!(executor.data_memory().total_bytes, 0);
    advance(Duration::from_secs(1)).await;
    let _elapsed = expired.await;
}

#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_websocket_reply_uses_its_full_write_queue_allowance() {
    use futures_util::StreamExt as _;
    use tokio_tungstenite::WebSocketStream;

    let (server, client) = tokio::io::duplex(512);
    let mut server = socket(server, Executor::default());
    let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
    let reply = Message::Text("x".repeat(40));
    server
        .write(reply.clone())
        .await
        .assured("a reply larger than the receive limit fits in the write queue");
    let message = client
        .next()
        .await
        .assured("the reply arrives")
        .assured("the reply is a valid message");
    assert_eq!(message, reply);
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_a_websocket_wait_with_a_close_shutdown_or_quiesce_returns_its_charge_once() {
    use nervix_model_harness::shuttle::check_random_and_pct;
    use nervix_primitives::sync::{CancellationToken, oneshot};

    // A final masked text message containing one byte. The fixture tells the model when the
    // whole header has arrived and then allows the receive, close and release to race.
    struct Peer {
        remaining: &'static [u8],
        header: Option<oneshot::Sender<()>>,
    }
    impl AsyncRead for Peer {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let (part, remaining) = self
                .remaining
                .split_at(buffer.remaining().min(self.remaining.len()));
            buffer.put_slice(part);
            self.remaining = remaining;
            if remaining.len() == 1
                && let Some(header) = self.header.take()
            {
                header
                    .send(())
                    .assured("the test is listening for the header");
            }
            Poll::Ready(Ok(()))
        }
    }
    impl AsyncWrite for Peer {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(bytes.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let executor = Executor::default();
            let filling = executor
                .try_reserve(DataKind::Source, executor.data_limits().data.as_u64())
                .assured("the idle executor can grant all Data");
            let scope = executor.quiesce_scope();
            let (header, arrived) = oneshot::channel();
            let mut socket = socket(
                Peer {
                    remaining: &[0x81, 0x81, 1, 2, 3, 4, b'x' ^ 1],
                    header: Some(header),
                },
                executor.within_quiesce_scope(&scope),
            );
            let closed = CancellationToken::new();
            let shutdown = CancellationToken::new();
            let reader = nervix_primitives::task::spawn({
                let closed = closed.clone();
                let shutdown = shutdown.clone();
                async move {
                    nervix_primitives::select! {
                        () = closed.cancelled() => {},
                        () = shutdown.cancelled() => {},
                        received = socket.receive(None) => {
                            let received = received.assured("the peer sent one message").assured("the message is valid");
                            assert_eq!(received.message, Message::Text("x".into()));
                            drop(received);
                            assert!(socket.receive(None).await.is_some_and(|result| result.is_err()), "EOF does not deliver another message");
                        }
                    }
                }
            });
            arrived
                .await
                .assured("the header arrived before the payload");
            let close = nervix_primitives::task::spawn(async move { closed.cancel() });
            let stop = nervix_primitives::task::spawn(async move { shutdown.cancel() });
            let release = nervix_primitives::task::spawn(async move {
                let _quiesced = scope.engage();
                drop(filling);
            });
            reader.await.assured("the socket owner ends");
            close.await.assured("the peer closed");
            stop.await.assured("the listener stopped");
            release
                .await
                .assured("the quiesce and filling charge were released");
            assert_eq!(executor.data_memory().total_bytes, 0);
            assert_eq!(executor.data_memory().waiting_of(DataKind::Source), 0);
        })
    });
}
