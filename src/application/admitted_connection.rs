//! A client connection a public listener accepted, which ends when the stopping node cuts it.
//!
//! Layer: edges.
//!
//! - **Owns.** Handing the connections a public listener accepts to the server that serves them,
//!   and failing every read and write on them once the node cuts the connections it accepted, so
//!   the protocol served on a connection ends together with the requests it carries.
//! - **Depends on.** The public listener's accepts, Tokio's I/O traits, the cancellation token that
//!   cuts accepted connections, and tonic's connection information.
//! - **Must not know.** The protocol carried on a connection or what its requests do.
//!
//! Closing admission does not end a connection: the server serving the listener stops accepting
//! and asks each connection to take no new call, and a session still writes the ending that tells
//! its client why it ends. A gRPC server's graceful shutdown then waits until every connection it
//! accepted has closed, and a request that waits for its client, such as a resource upload waiting
//! for its next chunk or a session whose client reads nothing, would hold that wait open for as
//! long as the client chooses. Cutting the connection itself, once shutdown's grace period has
//! passed, releases the wait without asking the client.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{
    cell::Cell,
    io,
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{Stream, stream};
use nervix_primitives::{
    net::TcpStream,
    sync::{CancellationToken, WaitForCancellationFutureOwned},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tonic::transport::server::Connected;

use super::public_listener::PublicListener;

/// A public listener whose accepted connections end when the node cuts them.
pub(in crate::application) struct AdmittingListener {
    listener: PublicListener,
    cut: CancellationToken,
}

impl AdmittingListener {
    pub(in crate::application) fn new(listener: PublicListener, cut: CancellationToken) -> Self {
        Self { listener, cut }
    }

    /// Every connection the listener accepts, in the form a gRPC server serves. The public
    /// listener reports an accept that failed and accepts again, so the server is never handed a
    /// failure.
    pub(in crate::application) fn into_connections(
        self,
    ) -> impl Stream<Item = io::Result<AdmittedConnection<super::listener_io::ListenerIo<TcpStream>>>>
    {
        stream::unfold(self, Self::accept_next)
    }

    async fn accept_next(
        mut self,
    ) -> Option<(
        io::Result<AdmittedConnection<super::listener_io::ListenerIo<TcpStream>>>,
        Self,
    )> {
        let timeout = self.listener.settings().tls_timeout();
        let (stream, _) = self.listener.accept().await;
        let mut connection = AdmittedConnection::new(stream, &self.cut);
        connection.setup = Some(Box::pin(nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::sleep(timeout)
        )));
        Some((Ok(connection), self))
    }
}

/// An accepted connection whose reads and writes fail once the node cuts it.
pub(in crate::application) struct AdmittedConnection<IO> {
    io: IO,
    cut: Cut,
    setup: Option<Pin<Box<nervix_primitives::time::Sleep>>>,
    connected: Cell<bool>,
}

/// Whether the node has cut the connections its listener accepted.
enum Cut {
    Pending(Pin<Box<WaitForCancellationFutureOwned>>),
    Done,
}

impl Cut {
    /// Reports whether the node has cut the connection. Until it has, `context` is woken when it
    /// does.
    fn poll_done(&mut self, context: &mut Context<'_>) -> bool {
        let Self::Pending(cutting) = self else {
            return true;
        };
        if cutting.as_mut().poll(context).is_pending() {
            return false;
        }
        *self = Self::Done;
        true
    }
}

impl<IO> AdmittedConnection<IO> {
    fn setup_expired(&mut self, cx: &mut Context<'_>) -> bool {
        if self.connected.get() {
            self.setup = None;
            return false;
        }
        self.setup
            .as_mut()
            .is_some_and(|timer| timer.as_mut().poll(cx).is_ready())
    }

    fn new(io: IO, cut: &CancellationToken) -> Self {
        Self {
            io,
            setup: None,
            connected: Cell::new(false),
            cut: Cut::Pending(Box::pin(cut.clone().cancelled_owned())),
        }
    }
}

fn connection_cut() -> io::Error {
    io::Error::new(
        io::ErrorKind::ConnectionAborted,
        "the stopping node cut the connection",
    )
}

fn setup_timed_out() -> io::Error {
    super::listener_capacity::ConnectionExpiry::TlsHandshake.into_io_error()
}

impl<IO> AsyncRead for AdmittedConnection<IO>
where
    IO: AsyncRead + Unpin,
{
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let connection = self.get_mut();
        if connection.setup_expired(context) {
            return Poll::Ready(Err(setup_timed_out()));
        }
        if connection.cut.poll_done(context) {
            return Poll::Ready(Err(connection_cut()));
        }
        Pin::new(&mut connection.io).poll_read(context, buf)
    }
}

impl<IO> AsyncWrite for AdmittedConnection<IO>
where
    IO: AsyncWrite + Unpin,
{
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let connection = self.get_mut();
        if connection.setup_expired(context) {
            return Poll::Ready(Err(setup_timed_out()));
        }
        if connection.cut.poll_done(context) {
            return Poll::Ready(Err(connection_cut()));
        }
        Pin::new(&mut connection.io).poll_write(context, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let connection = self.get_mut();
        if connection.setup_expired(context) {
            return Poll::Ready(Err(setup_timed_out()));
        }
        if connection.cut.poll_done(context) {
            return Poll::Ready(Err(connection_cut()));
        }
        Pin::new(&mut connection.io).poll_write_vectored(context, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let connection = self.get_mut();
        if connection.setup_expired(context) {
            return Poll::Ready(Err(setup_timed_out()));
        }
        if connection.cut.poll_done(context) {
            return Poll::Ready(Err(connection_cut()));
        }
        Pin::new(&mut connection.io).poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let connection = self.get_mut();
        if connection.setup_expired(context) {
            return Poll::Ready(Err(setup_timed_out()));
        }
        if connection.cut.poll_done(context) {
            return Poll::Ready(Err(connection_cut()));
        }
        Pin::new(&mut connection.io).poll_shutdown(context)
    }
}

impl<IO> Connected for AdmittedConnection<IO>
where
    IO: Connected,
{
    type ConnectInfo = IO::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        // Tonic obtains connection information only after its TLS accept completes. The plain
        // path calls this before serving HTTP/2. Preserve its native TCP/TLS info unchanged.
        self.connected.set(true);
        self.io.connect_info()
    }
}

#[cfg(test)]
mod tests {
    use std::{pin::pin, task::Waker};

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;

    #[nervix_primitives::test]
    async fn an_admitted_connection_carries_data_until_it_is_cut() {
        let cut = CancellationToken::new();
        let (mut client, server) = tokio::io::duplex(64);
        let mut connection = AdmittedConnection::new(server, &cut);

        client
            .write_all(b"ping")
            .await
            .expect("the client half accepts the write");
        let mut received = [0; 4];
        connection
            .read_exact(&mut received)
            .await
            .expect("an admitted connection reads until it is cut");
        connection
            .write_all(b"pong")
            .await
            .expect("an admitted connection writes until it is cut");

        assert_eq!(&received, b"ping");
    }

    #[nervix_primitives::test]
    async fn cutting_the_connection_ends_a_read_that_waits_for_the_client() {
        let cut = CancellationToken::new();
        let (_client, server) = tokio::io::duplex(64);
        let mut connection = AdmittedConnection::new(server, &cut);
        let mut received = [0; 4];
        let mut read = pin!(connection.read(&mut received));
        let mut context = Context::from_waker(Waker::noop());
        assert!(
            read.as_mut().poll(&mut context).is_pending(),
            "a read waits while the client sends nothing"
        );

        cut.cancel();

        let error = read
            .await
            .expect_err("cutting the connection must end the waiting read");
        assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);
    }

    #[nervix_primitives::test]
    async fn cutting_the_connection_fails_every_later_write() {
        let cut = CancellationToken::new();
        let (_client, server) = tokio::io::duplex(64);
        let mut connection = AdmittedConnection::new(server, &cut);

        cut.cancel();

        let error = connection
            .write_all(b"late")
            .await
            .expect_err("a connection must not write after it was cut");
        assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);
    }

    #[nervix_primitives::test]
    async fn cutting_the_connection_fails_its_vectored_writes_flush_and_shutdown() {
        let cut = CancellationToken::new();
        let (_client, server) = tokio::io::duplex(64);
        let mut connection = AdmittedConnection::new(server, &cut);

        cut.cancel();

        let vectored = connection
            .write_vectored(&[io::IoSlice::new(b"late")])
            .await
            .expect_err("a cut connection must not take a vectored write");
        assert_eq!(vectored.kind(), io::ErrorKind::ConnectionAborted);
        let flushed = connection
            .flush()
            .await
            .expect_err("a cut connection must not flush");
        assert_eq!(flushed.kind(), io::ErrorKind::ConnectionAborted);
        let shut = connection
            .shutdown()
            .await
            .expect_err("a cut connection must not shut down its write half");
        assert_eq!(shut.kind(), io::ErrorKind::ConnectionAborted);
    }
}
