//! Receive admission for WebSocket endpoints, using Tungstenite to read the protocol.
//!
//! Layer: edges.
//! - **Owns.** The async transport adapter and the lifetime of each receive allocation's charge.
//! - **Depends on.** The listener's connection state, Tungstenite and the executor's Data limit.
//! - **Must not know.** Endpoint routing, ingestors or what a message contains.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns WebSocket endpoint input")
)]

use std::{
    future::poll_fn,
    io::{self, Read, Write},
    pin::Pin,
    task::{Context, Poll},
};

use arch_into::ArchInto as _;
use meticulous::ResultExt as _;
use nervix_connector_websockets::{WebsocketSessionMessage, WebsocketSessionTransport};
use nervix_execution::{AdmissionError, DataKind, Executor, HeldLine, Reservation};
use nervix_models::HeldMemoryHolder;
use nervix_primitives::{sync::Arc, time::PausableDeadline};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_tungstenite::tungstenite::{
    Error as WebsocketError, Message,
    protocol::{
        ReceiveAllocation, ReceiveAllocations, ReceiveBudget, Role, WebSocketConfig,
        WebSocketContext,
    },
};

use super::listener_io::OwedAnswers;

pub(super) struct EndpointWebsocket<S> {
    stream: S,
    protocol: WebSocketContext,
    credit: ReceiveCredit,
    answers: OwedAnswers,
}

impl<S> EndpointWebsocket<S> {
    pub(super) fn new(
        stream: S,
        config: WebSocketConfig,
        maximum_receive_bytes: u64,
        executor: Executor,
        answers: OwedAnswers,
    ) -> Self {
        let ingest = executor.held_memory().line(HeldMemoryHolder::Ingest);
        Self {
            stream,
            protocol: WebSocketContext::new(Role::Server, Some(config)),
            credit: ReceiveCredit {
                executor,
                ingest,
                maximum_receive_bytes,
                assembly: None,
                waiting: None,
                granted: None,
            },
            answers,
        }
    }
}

enum Receive {
    Admission(u64),
    Message(tokio_tungstenite::tungstenite::Result<WebsocketSessionMessage>),
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send> WebsocketSessionTransport for EndpointWebsocket<S> {
    async fn receive(
        &mut self,
        deadline: Option<&PausableDeadline>,
    ) -> Option<Result<WebsocketSessionMessage, WebsocketError>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let read = poll_fn(|cx| {
                let mut io = SocketPoll {
                    stream: &mut self.stream,
                    cx,
                };
                match self.protocol.read_with_budget(&mut io, &mut self.credit) {
                    Err(WebsocketError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {
                        match self.credit.waiting.take() {
                            Some(bytes) => Poll::Ready(Receive::Admission(bytes)),
                            None => Poll::Pending,
                        }
                    }
                    Err(error) => Poll::Ready(Receive::Message(Err(error))),
                    Ok(read) => {
                        let (message, allocation) = read.into_parts();
                        let allocation = self.credit.finish(&message, allocation);
                        let received = WebsocketSessionMessage {
                            message,
                            allocation,
                        };
                        Poll::Ready(Receive::Message(Ok(received)))
                    }
                }
            })
            .await;
            match read {
                Receive::Admission(bytes) => {
                    let _owed = self.answers.owe();
                    let _pause = deadline.map(PausableDeadline::pause);
                    match self.credit.executor.reserve(DataKind::Source, bytes).await {
                        Ok(grant) => self.credit.granted = Some(grant),
                        Err(report) => {
                            return Some(Err(io::Error::other(report.into_error()).into()));
                        }
                    }
                }
                Receive::Message(Err(
                    WebsocketError::ConnectionClosed | WebsocketError::AlreadyClosed,
                )) => {
                    return None;
                }
                Receive::Message(message) => return Some(message),
            }
        }
    }

    async fn write(&mut self, message: Message) -> Result<(), WebsocketError> {
        let mut message = Some(message);
        poll_fn(|cx| {
            let mut io = SocketPoll {
                stream: &mut self.stream,
                cx,
            };
            if let Some(message) = message.take() {
                match self.protocol.write(&mut io, message) {
                    Ok(()) => {}
                    // Tungstenite has already queued the message. Resume its flush.
                    Err(WebsocketError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {
                        return Poll::Pending;
                    }
                    Err(WebsocketError::ConnectionClosed) => return Poll::Ready(Ok(())),
                    Err(error) => return Poll::Ready(Err(error)),
                }
            }
            match self.protocol.flush(&mut io) {
                Ok(()) | Err(WebsocketError::ConnectionClosed) => Poll::Ready(Ok(())),
                Err(WebsocketError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {
                    Poll::Pending
                }
                Err(error) => Poll::Ready(Err(error)),
            }
        })
        .await
    }
}

struct ReceiveCredit {
    executor: Executor,
    ingest: HeldLine,
    maximum_receive_bytes: u64,
    assembly: Option<Arc<Reservation>>,
    waiting: Option<u64>,
    granted: Option<Reservation>,
}

impl ReceiveBudget for ReceiveCredit {
    fn reserve(&mut self, frame: usize, assembly: usize) -> io::Result<ReceiveAllocations> {
        if let Some(credit) = &self.assembly {
            return Ok(ReceiveAllocations {
                frame: (frame > 0).then(|| ReceiveAllocation::new(credit.clone())),
                message: (assembly > 0).then(|| ReceiveAllocation::new(credit.clone())),
            });
        }
        let bytes = if assembly > 0 {
            self.maximum_receive_bytes
        } else {
            frame.arch_into()
        };
        if bytes == 0 {
            return Ok(ReceiveAllocations::default());
        }
        let credit = match self.granted.take() {
            Some(credit) => credit,
            None => match self.executor.try_reserve(DataKind::Source, bytes) {
                Ok(credit) => credit,
                Err(error)
                    if matches!(
                        error.current_context(),
                        AdmissionError::BudgetExhausted { .. }
                    ) =>
                {
                    self.waiting = Some(bytes);
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                Err(error) => return Err(io::Error::other(error.into_error())),
            },
        };
        let credit = credit.held_as(&self.ingest);
        if assembly == 0 {
            return Ok(ReceiveAllocations {
                frame: Some(ReceiveAllocation::new(credit)),
                message: None,
            });
        }

        // A fragmented receive holds room to finish as soon as it starts. Two partial messages
        // cannot each hold half of Data while waiting for the room the other one holds.
        let credit = Arc::new(credit);
        self.assembly = Some(credit.clone());
        Ok(ReceiveAllocations {
            frame: Some(ReceiveAllocation::new(credit.clone())),
            message: Some(ReceiveAllocation::new(credit)),
        })
    }
}

impl ReceiveCredit {
    fn finish(
        &mut self,
        message: &Message,
        allocation: Option<ReceiveAllocation>,
    ) -> Option<ReceiveAllocation> {
        let used = match message {
            Message::Text(text) => text.capacity(),
            Message::Binary(bytes) => bytes.capacity(),
            _ => return allocation,
        };
        let Some(assembly) = self.assembly.take() else {
            return allocation;
        };
        drop(allocation);
        // Once the message arrives Tungstenite has freed the scratch and the earlier assembly.
        // Return their share before handing this message to the graph.
        Some(match Arc::try_unwrap(assembly) {
            Ok(reservation) => {
                let (message, released) = reservation.split(used.arch_into()).assured(
                    "the fragmented receive reserves at least its final buffer's capacity",
                );
                drop(released);
                ReceiveAllocation::new(message)
            }
            Err(assembly) => ReceiveAllocation::new(assembly),
        })
    }
}

/// Let the synchronous frame codec use one poll of the async connection. WouldBlock preserves
/// protocol state and leaves the underlying I/O's waker registered.
struct SocketPoll<'a, 'cx, S> {
    stream: &'a mut S,
    cx: &'a mut Context<'cx>,
}

impl<S: AsyncRead + Unpin> Read for SocketPoll<'_, '_, S> {
    fn read(&mut self, destination: &mut [u8]) -> io::Result<usize> {
        let mut buffer = ReadBuf::new(destination);
        match Pin::new(&mut self.stream).poll_read(self.cx, &mut buffer) {
            Poll::Ready(result) => result.map(|()| buffer.filled().len()),
            Poll::Pending => Err(io::ErrorKind::WouldBlock.into()),
        }
    }
}

impl<S: AsyncWrite + Unpin> Write for SocketPoll<'_, '_, S> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        polled(Pin::new(&mut self.stream).poll_write(self.cx, bytes))
    }

    fn flush(&mut self) -> io::Result<()> {
        polled(Pin::new(&mut self.stream).poll_flush(self.cx))
    }
}

fn polled<T>(value: Poll<io::Result<T>>) -> io::Result<T> {
    match value {
        Poll::Ready(result) => result,
        Poll::Pending => Err(io::ErrorKind::WouldBlock.into()),
    }
}

#[cfg(all(test, not(any(feature = "loom", feature = "deloxide"))))]
mod tests;
