//! What a Syslog collector's emitter reports for the records of a write, and for its finish.
//!
//! Layer: test harness.
//! - **Owns.** A server for each transport, and the outcome of the writes and the finish of a
//!   collector opened and resumed against it as its host drives one.
//! - **Depends on.** The emitter contract, loopback sockets and a generated server identity.
//! - **Must not know.** Graph, registry or host internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test boundary declared above")
)]

use std::time::Duration;

use meticulous::ResultExt as _;
use nervix_models::{MessageErrorOperation, RejectedErrorClass, Timestamp};
use nervix_primitives::net::TcpListener;
use tokio::io::AsyncReadExt as _;

use super::{
    failure_tests::refusing_datagrams,
    tests::{SelfSignedServer, entries, opened},
    *,
};

/// A collector opened and connected for `config`, as its host does before its first write.
async fn connected(config: Vec<ClientConfigEntry>) -> SyslogCollectorEmitter {
    let mut collector = opened(config).await.assured("the client is valid");
    collector
        .resume()
        .await
        .assured("a loopback server takes the connection");
    collector
}

/// Records numbered from zero, one for each of `payloads`.
fn records(payloads: &[&[u8]]) -> Vec<EmitterRecord> {
    let mut records = Vec::with_capacity(payloads.len());
    for (id, payload) in payloads.iter().enumerate() {
        records.push(EmitterRecord::new(
            EmitterRecordId::new(id),
            None,
            payload.to_vec(),
            Vec::new(),
            Timestamp::from_unix_nanos(0),
        ));
    }
    records
}

fn ids(numbers: &[usize]) -> Vec<EmitterRecordId> {
    numbers.iter().copied().map(EmitterRecordId::new).collect()
}

async fn tcp_server() -> (TcpListener, String) {
    let server = TcpListener::bind("127.0.0.1:0")
        .await
        .assured("a loopback TCP port is available");
    let address = server.local_addr().assured("the server is bound");
    (server, address.to_string())
}

/// Everything the server's next connection carries until the collector closes it.
async fn received(server: &TcpListener) -> Vec<u8> {
    let (mut connection, _) = server.accept().await.assured("the collector connected");
    let mut received = Vec::new();
    connection
        .read_to_end(&mut received)
        .await
        .assured("the server reads what the collector wrote");
    received
}

/// Each record of a write is delivered once the socket took its frame, in the order of the write,
/// and the server reads every frame as the client's framing writes it. The finish that follows
/// holds nothing.
#[nervix_primitives::test]
async fn a_written_stream_delivers_its_records_and_holds_nothing_at_its_finish() {
    for (framing, expected) in [
        ("octet-counting", b"6 first\n6 second".as_slice()),
        ("non-transparent", b"first\nsecond\n".as_slice()),
    ] {
        let payloads: [&[u8]; 2] = match framing {
            "octet-counting" => [b"first\n", b"second"],
            _ => [b"first", b"second"],
        };
        let (server, address) = tcp_server().await;
        let mut collector = connected(entries(&[
            ("protocol", "tcp"),
            ("addr", &address),
            ("framing", framing),
        ]))
        .await;

        let outcome = collector.publish(records(&payloads)).await.into_parts();

        assert_eq!(outcome.delivered, ids(&[0, 1]), "{framing}");
        assert!(outcome.rejected.is_empty(), "{framing}");
        assert!(outcome.lost_in_flight.is_empty(), "{framing}");
        assert!(outcome.infrastructure_error.is_none(), "{framing}");
        assert!(!collector.needs_resume(), "{framing}");
        let finish = collector
            .finish(Instant::now())
            .await
            .assured("a collector has nothing to flush, so its finish cannot fail");
        assert_eq!(finish, EmitterFinish::NothingHeld, "{framing}");
        drop(collector);
        assert_eq!(received(&server).await, expected, "{framing}");
    }
}

/// A TLS collector verifies its server against the authority its client names and writes the
/// octet-counted frames RFC 5425 requires.
#[nervix_primitives::test]
async fn a_tls_connection_delivers_its_records_octet_counted() {
    let identity = SelfSignedServer::generate();
    let acceptor = identity.acceptor.clone();
    let (server, address) = tcp_server().await;
    let serving = nervix_primitives::task::spawn(async move {
        let (connection, _) = server.accept().await.assured("the collector connected");
        let mut connection = acceptor
            .accept(connection)
            .await
            .assured("the collector trusts the server's certificate");
        let mut received = vec![0_u8; b"5 first6 second".len()];
        connection
            .read_exact(&mut received)
            .await
            .assured("the server reads both frames");
        received
    });
    let mut collector = connected(entries(&[
        ("protocol", "tls"),
        ("addr", &address),
        ("tls_ca_file", &identity.certificate.to_string_lossy()),
    ]))
    .await;

    let outcome = collector
        .publish(records(&[b"first", b"second"]))
        .await
        .into_parts();

    assert_eq!(outcome.delivered, ids(&[0, 1]));
    assert!(outcome.rejected.is_empty());
    assert!(outcome.infrastructure_error.is_none());
    assert_eq!(
        serving.await.assured("the server does not panic"),
        b"5 first6 second"
    );
}

/// A record its transport cannot carry is rejected alone: the records around it are delivered, and
/// the connection carries on.
#[nervix_primitives::test]
async fn a_record_the_framing_cannot_hold_is_rejected_beside_delivered_ones() {
    let (server, address) = tcp_server().await;
    let mut collector = connected(entries(&[
        ("protocol", "tcp"),
        ("addr", &address),
        ("framing", "non-transparent"),
    ]))
    .await;

    let outcome = collector
        .publish(records(&[b"first", b"two\nlines", b"last"]))
        .await
        .into_parts();

    assert_eq!(outcome.delivered, ids(&[0, 2]));
    assert!(outcome.infrastructure_error.is_none());
    assert!(outcome.lost_in_flight.is_empty());
    let [rejected] = outcome.rejected.as_slice() else {
        panic!("one record holds an LF, got {:?}", outcome.rejected);
    };
    assert_eq!(rejected.id, EmitterRecordId::new(1));
    assert_eq!(rejected.error.class, RejectedErrorClass::Validation);
    assert_eq!(rejected.error.operation, MessageErrorOperation::Publish);
    assert!(!collector.needs_resume());
    drop(collector);
    assert_eq!(received(&server).await, b"first\nlast\n");
}

/// Every datagram is one record's payload as it is. One above the datagram limit is over the
/// destination's limit, and its neighbours are sent.
#[nervix_primitives::test]
async fn datagrams_deliver_their_records_and_an_oversized_one_is_rejected_alone() {
    let server = UdpSocket::bind("127.0.0.1:0")
        .await
        .assured("a loopback UDP port is available");
    let address = server.local_addr().assured("the server is bound");
    let mut collector = connected(entries(&[
        ("protocol", "udp"),
        ("addr", &address.to_string()),
    ]))
    .await;
    let oversized = usize::try_from(SYSLOG_FRAME_LIMITS.datagram_payload())
        .assured("a datagram payload fits a 64-bit usize")
        .checked_add(1)
        .assured("a datagram payload is far below usize::MAX");

    let outcome = collector
        .publish(records(&[b"first", &vec![b'x'; oversized], b"last"]))
        .await
        .into_parts();

    assert_eq!(outcome.delivered, ids(&[0, 2]));
    assert!(outcome.infrastructure_error.is_none());
    let [rejected] = outcome.rejected.as_slice() else {
        panic!("one record is oversized, got {:?}", outcome.rejected);
    };
    assert_eq!(rejected.id, EmitterRecordId::new(1));
    assert_eq!(rejected.error.class, RejectedErrorClass::DestinationLimit);
    for expected in [b"first".as_slice(), b"last".as_slice()] {
        let mut datagram = [0_u8; 16];
        let size =
            nervix_primitives::time::timeout(Duration::from_secs(10), server.recv(&mut datagram))
                .await
                .assured("a loopback datagram arrives")
                .assured("the server reads the datagram");
        assert_eq!(&datagram[..size], expected);
    }
}

/// Nothing answers a datagram, so a failed one says nothing of those before it: the whole write
/// stays for retry, the datagram already sent included, and none of it is lost in flight.
#[nervix_primitives::test]
async fn a_failed_datagram_leaves_its_whole_write_for_retry() {
    let (_held, address) = refusing_datagrams().await;
    let mut collector = connected(entries(&[
        ("protocol", "udp"),
        ("addr", &address.to_string()),
    ]))
    .await;

    // The host answers the first datagram to the closed port with an ICMP error, which the socket
    // hands to the next send.
    let outcome = collector
        .publish(records(&[b"first", b"second"]))
        .await
        .into_parts();

    assert!(outcome.delivered.is_empty());
    assert!(outcome.rejected.is_empty());
    assert!(outcome.lost_in_flight.is_empty());
    let failure = outcome
        .infrastructure_error
        .assured("the second datagram met the closed port");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Publish {
            connector: SyslogCollectorEmitter::connector_name()
        }
    );
    assert!(
        collector.needs_resume(),
        "the failed socket is replaced before the next write"
    );
}

/// A collector that never connected, or whose connection broke, holds no record either.
#[nervix_primitives::test]
async fn a_collector_without_a_connection_holds_nothing_at_its_finish() {
    let mut collector = opened(entries(&[("protocol", "tcp"), ("addr", "127.0.0.1:1")]))
        .await
        .assured("the client is valid");

    let finish = collector
        .finish(Instant::now())
        .await
        .assured("a collector has nothing to flush, so its finish cannot fail");

    assert_eq!(finish, EmitterFinish::NothingHeld);
    assert!(collector.needs_resume());
}
