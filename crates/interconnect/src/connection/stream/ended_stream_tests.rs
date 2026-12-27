//! Which ends of a stream are the loss of its connection.
//!
//! Layer: test harness.
//! - **Owns.** The checks that a peer that is gone and a peer that closes its connection both end a
//!   stream as a lost connection, and that a peer that ends the stream alone does not.
//! - **Depends on.** The transport's error, HTTP/2 and permitted in-memory I/O.
//! - **Must not know.** What a stream carries, or what a caller does after a failure.

use bytes::Bytes;
use h2::{client, server};
use http::Request;
use nervix_primitives::task::spawn;

use super::*;

/// How the peer ends a stream it does not answer.
#[derive(Clone, Copy, Debug)]
enum Ending {
    /// Its side of the connection is gone.
    Gone,
    /// It closes the connection before it takes the stream.
    Closing,
    /// It ends the stream, and its connection goes on.
    Reset(Reason),
}

/// Ends the one stream the test opens as `ending` says.
async fn ending_peer(io: tokio::io::DuplexStream, ending: Ending) {
    let mut connection = server::Builder::new()
        .handshake::<_, Bytes>(io)
        .await
        .expect("the peer handshakes");
    if let Ending::Closing = ending {
        connection.abrupt_shutdown(Reason::NO_ERROR);
        // The requester ends the connection once it has seen how its stream ended.
        while connection.accept().await.is_some() {
            nervix_primitives::task::consume_budget().await;
        }
        return;
    }
    let (request, mut respond) = connection
        .accept()
        .await
        .expect("the test opens one stream")
        .expect("the stream opens");
    let Ending::Reset(reason) = ending else {
        return;
    };
    respond.send_reset(reason);
    drop(request);
    drop(respond);
    while connection.accept().await.is_some() {
        nervix_primitives::task::consume_budget().await;
    }
}

/// What the requester of a stream learns when its peer ends it as `ending` says.
async fn failure_of(ending: Ending) -> TransportError {
    let (requester_io, peer_io) = tokio::io::duplex(1024);
    drop(spawn(ending_peer(peer_io, ending)));
    let (requester, connection) = client::handshake(requester_io)
        .await
        .expect("the requester handshakes");
    drop(spawn(connection));
    let mut requester = match requester.ready().await {
        Ok(requester) => requester,
        Err(error) => return TransportError::from(error),
    };
    let request = Request::builder()
        .uri("https://localhost/stream")
        .body(())
        .expect("the request is valid");
    let answer = match requester.send_request(request, true) {
        Ok((answer, _stream)) => answer,
        Err(error) => return TransportError::from(error),
    };
    let error = answer
        .await
        .expect_err("the peer ends the stream unanswered");
    TransportError::from(error)
}

#[nervix_primitives::test]
async fn a_peer_that_is_gone_or_closes_its_connection_ends_a_stream_as_a_lost_connection() {
    for ending in [Ending::Gone, Ending::Closing] {
        let failure = failure_of(ending).await;
        assert!(failure.is_connection_loss(), "{ending:?}: {failure:?}");
    }
}

#[nervix_primitives::test]
async fn a_peer_that_ends_a_stream_alone_loses_no_connection() {
    for reason in [
        Reason::CANCEL,
        Reason::INTERNAL_ERROR,
        Reason::REFUSED_STREAM,
    ] {
        let failure = failure_of(Ending::Reset(reason)).await;
        assert!(!failure.is_connection_loss(), "{reason}: {failure:?}");
    }
}
