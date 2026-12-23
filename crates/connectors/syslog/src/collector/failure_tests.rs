//! What a Syslog collector's emitter reports when it cannot open its connection or write a frame.
//!
//! Layer: test harness.
//! - **Owns.** Servers that refuse a connection, fail its TLS or break it, the typed cause each
//!   failure keeps, and the message its host shows for it.
//! - **Depends on.** The emitter contract, the crate's DNS fixture, loopback sockets and a generated
//!   server identity.
//! - **Must not know.** Graph, registry or host internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test boundary declared above")
)]

use std::io::ErrorKind;

use error_stack::{AttachmentKind, Context, FrameKind};
use meticulous::ResultExt as _;
use nervix_connector::EmitterLifecycleError;
use nervix_dns::{DnsLookupError, DnsLookupFailure};
use nervix_models::Timestamp;
use nervix_primitives::net::{TcpListener, TcpSocket};
use nervix_test_environment::dns_authority::DnsAnswer;
use rustls_pki_types::InvalidDnsNameError;

use super::{
    tests::{BreakingWriter, DnsFixture, SelfSignedServer, entries, opened, udp_connector},
    *,
};

/// What the emitter's host shows for `failure`: the message attached last.
fn shown<C: Context>(failure: &Report<C>) -> String {
    for frame in failure.frames() {
        if let FrameKind::Attachment(AttachmentKind::Printable(message)) = frame.kind() {
            return message.to_string();
        }
    }
    panic!("the emitter attached no message: {failure:?}");
}

/// A collector for `config` on a node whose resolver is the one of `fixture`.
async fn opened_through(
    fixture: &DnsFixture,
    config: Vec<ClientConfigEntry>,
) -> SyslogCollectorEmitter {
    let host = nervix_connector_fake::FakeEmitterHost::default()
        .with_dns(fixture.resolver.clone())
        .host();
    <SyslogCollectorEmitter as nervix_connector::EmitterConnector>::open(
        SyslogCollectorEmitterConfig { config },
        host,
    )
    .await
    .assured("the client is valid")
}

/// Why `collector` could not connect, as its host reads it from a failed resume.
async fn refused_connection(
    collector: &mut SyslogCollectorEmitter,
) -> Report<EmitterLifecycleError> {
    let failure = collector
        .resume()
        .await
        .err()
        .assured("the server takes no connection");
    assert_eq!(
        failure.downcast_ref::<EmitterOpenError>(),
        Some(&EmitterOpenError::Initialize {
            connector: SyslogCollectorEmitter::connector_name()
        }),
        "a server that cannot be reached is tried again"
    );
    failure
}

/// The failure of the connection a collector for `config` opens to a literal address.
async fn refused_start(config: Vec<ClientConfigEntry>) -> Report<EmitterLifecycleError> {
    let mut collector = opened(config).await.assured("the client is valid");
    refused_connection(&mut collector).await
}

/// The attempt that decided a failed start.
fn decisive<C: Context>(failure: &Report<C>) -> &AddressAttemptFailure {
    for frame in failure.frames() {
        if let FrameKind::Context(_) = frame.kind()
            && let Some(attempt) = frame.downcast_ref::<AddressAttemptFailure>()
        {
            return attempt;
        }
    }
    panic!("no address attempt is a cause of the failure: {failure:?}");
}

/// `address` with every connection to it refused: the returned socket holds the port without
/// listening, so nothing else can take it for as long as the socket lives.
fn refusing_connections(address: &str) -> (TcpSocket, SocketAddr) {
    let socket = TcpSocket::new_v4().assured("the test host has TCP sockets");
    socket
        .bind(address.parse().assured("a literal socket address"))
        .assured("every 127.0.0.0/8 address is local");
    let address = socket.local_addr().assured("the socket is bound");
    (socket, address)
}

/// A loopback address that answers a datagram with an ICMP error: the returned socket holds the
/// port and takes datagrams from one other peer alone.
pub(super) async fn refusing_datagrams() -> (UdpSocket, SocketAddr) {
    let socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .assured("a loopback UDP port is available");
    let address = socket.local_addr().assured("the socket is bound");
    socket
        .connect("127.0.0.1:1")
        .await
        .assured("a datagram socket connects without asking its peer");
    (socket, address)
}

#[nervix_primitives::test]
async fn a_refused_connection_keeps_its_address_and_the_socket_error() {
    let (_held, address) = refusing_connections("127.0.0.1:0");

    let failure = refused_start(entries(&[
        ("protocol", "tcp"),
        ("addr", &address.to_string()),
    ]))
    .await;

    let AddressAttemptFailure::Failed {
        address: tried,
        failure: refusal,
    } = decisive(&failure)
    else {
        panic!("a closed port refuses at once: {failure:?}");
    };
    assert_eq!(*tried, address);
    assert_eq!(refusal.kind(), ErrorKind::ConnectionRefused);
    assert_eq!(shown(&failure), format!("{address}: {refusal}"));
}

/// Linux refuses to connect a socket that may not broadcast to the broadcast address, so setting up
/// this datagram socket fails.
#[nervix_primitives::test]
async fn a_datagram_socket_that_cannot_be_set_up_keeps_its_address_and_the_socket_error() {
    let failure = refused_start(entries(&[
        ("protocol", "udp"),
        ("addr", "255.255.255.255:514"),
    ]))
    .await;

    let AddressAttemptFailure::Failed {
        address,
        failure: refusal,
    } = decisive(&failure)
    else {
        panic!("the socket refuses at once: {failure:?}");
    };
    assert_eq!(refusal.kind(), ErrorKind::PermissionDenied);
    assert_eq!(shown(&failure), format!("{address}: {refusal}"));
}

/// A certificate no trusted authority issued fails the handshake inside an I/O error, which keeps
/// the error of rustls.
#[nervix_primitives::test]
async fn a_failed_tls_handshake_keeps_the_error_of_rustls() {
    let SelfSignedServer { acceptor, .. } = SelfSignedServer::generate();
    let server = TcpListener::bind("127.0.0.1:0")
        .await
        .assured("a loopback TCP port is available");
    let address = server.local_addr().assured("the server is bound");
    let serving = nervix_primitives::task::spawn(async move {
        let (connection, _) = server.accept().await.assured("the collector connected");
        acceptor.accept(connection).await.is_err()
    });

    let failure = refused_start(entries(&[
        ("protocol", "tls"),
        ("addr", &address.to_string()),
    ]))
    .await;

    let AddressAttemptFailure::Failed {
        address: tried,
        failure: refusal,
    } = decisive(&failure)
    else {
        panic!("an untrusted certificate is refused at once: {failure:?}");
    };
    assert_eq!(*tried, address);
    let rustls = refusal
        .get_ref()
        .assured("a failed handshake is an I/O error around another one")
        .downcast_ref::<rustls::Error>();
    assert!(
        matches!(rustls, Some(rustls::Error::InvalidCertificate(_))),
        "{refusal:?}"
    );
    assert_eq!(shown(&failure), format!("{address}: {refusal}"));
    assert!(
        serving.await.assured("the server does not panic"),
        "the collector ends the handshake"
    );
}

/// Every address of a host keeps why it took no connection. The last one tried decides, and the
/// ones before it stay attached in the order they were tried.
#[nervix_primitives::test]
async fn each_address_of_a_host_keeps_its_own_failure() {
    let fixture = DnsFixture::start("").await;
    fixture.authority.set(
        "syslog.nervix.test",
        DnsAnswer::Addresses {
            addresses: vec![
                "127.0.7.1".parse().assured("literal IPv4 address"),
                "127.0.7.2".parse().assured("literal IPv4 address"),
            ],
            ttl: Duration::from_secs(1),
        },
    );
    let (_first, first) = refusing_connections("127.0.7.1:0");
    let port = first.port();
    let (_second, _) = refusing_connections(&format!("127.0.7.2:{port}"));
    let mut collector = opened_through(
        &fixture,
        entries(&[
            ("protocol", "tcp"),
            ("addr", &format!("syslog.nervix.test:{port}")),
        ]),
    )
    .await;

    let failure = refused_connection(&mut collector).await;

    let mut tried = Vec::new();
    for frame in failure.frames() {
        if let Some(AddressAttemptFailure::Failed { address, failure }) = frame.downcast_ref() {
            assert_eq!(failure.kind(), ErrorKind::ConnectionRefused);
            tried.push(address.to_string());
        }
    }
    tried.sort();
    assert_eq!(
        tried,
        [format!("127.0.7.1:{port}"), format!("127.0.7.2:{port}")],
        "{failure:?}"
    );
    let AddressAttemptFailure::Failed { address, .. } = decisive(&failure) else {
        panic!("a closed port refuses at once: {failure:?}");
    };
    assert_eq!(address.to_string(), format!("127.0.7.2:{port}"));
    assert!(shown(&failure).starts_with(&format!("127.0.7.2:{port}: ")));
}

/// An address that takes no connection costs its share of `connect_timeout_ms` and no more. The next
/// one is still tried and decides, and the silent one stays attached with the share it spent.
#[nervix_primitives::test(start_paused = true)]
async fn a_silent_address_costs_its_share_and_the_next_one_decides() {
    let socket = TcpSocket::new_v4().assured("the test host has TCP sockets");
    socket
        .bind("127.0.7.1:0".parse().assured("literal IPv4 address"))
        .assured("every 127.0.0.0/8 address is local");
    let silent = socket.local_addr().assured("the socket is bound");
    // One connection fills the accept queue, so the kernel drops every later handshake.
    let _listener = socket.listen(0).assured("a bound socket can listen");
    let _queued = TcpStream::connect(silent)
        .await
        .assured("an empty accept queue takes one connection");
    let port = silent.port();
    let (_held, refusing) = refusing_connections(&format!("127.0.7.2:{port}"));
    let fixture =
        DnsFixture::start("127.0.7.1 syslog.nervix.test\n127.0.7.2 syslog.nervix.test\n").await;
    let mut collector = opened_through(
        &fixture,
        entries(&[
            ("protocol", "tcp"),
            ("addr", &format!("syslog.nervix.test:{port}")),
            ("connect_timeout_ms", "6000"),
        ]),
    )
    .await;

    let failure = refused_connection(&mut collector).await;

    let AddressAttemptFailure::Failed { address, .. } = decisive(&failure) else {
        panic!("a closed port refuses at once: {failure:?}");
    };
    assert_eq!(*address, refusing);
    let mut spent = Vec::new();
    for frame in failure.frames() {
        if let Some(attempt @ AddressAttemptFailure::Silent { .. }) = frame.downcast_ref() {
            spent.push(attempt.to_string());
        }
    }
    assert_eq!(
        spent,
        [format!("{silent}: no connection within 3s")],
        "{failure:?}"
    );
}

/// A name that does not resolve keeps the resolver's typed failure, and the host shows it as it is.
#[nervix_primitives::test]
async fn a_name_that_does_not_resolve_keeps_the_resolvers_failure() {
    let fixture = DnsFixture::start("").await;
    fixture.authority.set(
        "missing.nervix.test",
        DnsAnswer::NameNotFound {
            negative_ttl: Duration::from_secs(1),
        },
    );
    let mut collector = opened_through(
        &fixture,
        entries(&[("protocol", "tcp"), ("addr", "missing.nervix.test:6514")]),
    )
    .await;

    let failure = refused_connection(&mut collector).await;

    assert_eq!(
        failure.downcast_ref::<DnsLookupError>(),
        Some(&DnsLookupError::new(
            "missing.nervix.test",
            DnsLookupFailure::NameNotFound
        ))
    );
    assert_eq!(
        shown(&failure),
        "resolving 'missing.nervix.test' failed: the name does not exist"
    );
}

/// The host a TLS collector sends to is checked as a certificate's name before anything is dialled.
/// The failure keeps the refusal and names the host once.
#[nervix_primitives::test]
async fn a_host_no_certificate_can_name_fails_the_open() {
    let failure = opened(entries(&[
        ("protocol", "tls"),
        ("addr", "syslog-.nervix.test:6514"),
    ]))
    .await
    .err()
    .assured("a label that ends in a hyphen is no DNS name");

    assert_eq!(
        failure.current_context(),
        &EmitterOpenError::InvalidConfiguration {
            connector: SyslogCollectorEmitter::connector_name()
        }
    );
    assert!(
        matches!(
            failure.downcast_ref::<SyslogConfigError>(),
            Some(SyslogConfigError::ServerName { name }) if name == "syslog-.nervix.test"
        ),
        "{failure:?}"
    );
    let refusal = failure
        .downcast_ref::<InvalidDnsNameError>()
        .assured("the refused name stays beneath");
    assert_eq!(
        shown(&failure),
        format!(
            "invalid SYSLOG client config key 'addr' TLS server name 'syslog-.nervix.test': \
             {refusal}"
        )
    );
}

/// A write that breaks keeps the step it broke in above the socket's own error, whether the socket
/// took none of the frame, a part of it or all of it.
#[nervix_primitives::test]
async fn a_broken_stream_keeps_its_step_and_the_socket_error() {
    for (accepted, flushes, step, message) in [
        (
            0,
            true,
            SyslogWriteError::Write,
            "failed to write the frame",
        ),
        (
            3,
            true,
            SyslogWriteError::Write,
            "failed to write the frame",
        ),
        (
            64,
            false,
            SyslogWriteError::Flush,
            "failed to flush the frame",
        ),
    ] {
        let collector = udp_connector().await;
        let FrameWriteFailure { error: failure, .. } = collector
            .write_stream(
                &mut BreakingWriter { accepted, flushes },
                StreamFrame::new(SyslogFraming::OctetCounting, b"hello"),
            )
            .await
            .err()
            .assured("a stream that breaks fails the frame");

        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish {
                connector: SyslogCollectorEmitter::connector_name()
            }
        );
        assert_eq!(failure.downcast_ref::<SyslogWriteError>(), Some(&step));
        let reset = failure
            .downcast_ref::<std::io::Error>()
            .assured("the socket's error stays beneath the step");
        assert_eq!(reset.kind(), ErrorKind::ConnectionReset);
        assert_eq!(shown(&failure), format!("{message}: {reset}"));
    }
}

/// The error a closed port answers a datagram with is what the next write reports.
#[nervix_primitives::test]
async fn a_refused_datagram_keeps_the_socket_error() {
    let (_held, address) = refusing_datagrams().await;
    let mut collector = opened(entries(&[
        ("protocol", "udp"),
        ("addr", &address.to_string()),
    ]))
    .await
    .assured("the client is valid");
    collector
        .resume()
        .await
        .assured("a datagram socket connects without asking its server");
    let mut records = Vec::new();
    for id in 0..2 {
        records.push(EmitterRecord::new(
            EmitterRecordId::new(id),
            None,
            b"<13>1 - - - - - - closed".to_vec(),
            Vec::new(),
            Timestamp::from_unix_nanos(0),
        ));
    }

    let failure = collector
        .publish(records)
        .await
        .into_parts()
        .infrastructure_error
        .assured("the second datagram meets the answer to the first");

    assert_eq!(
        failure.downcast_ref::<SyslogWriteError>(),
        Some(&SyslogWriteError::Send)
    );
    let refusal = failure
        .downcast_ref::<std::io::Error>()
        .assured("the socket's error stays beneath the step");
    assert_eq!(refusal.kind(), ErrorKind::ConnectionRefused);
    assert_eq!(
        shown(&failure),
        format!("failed to send the datagram: {refusal}")
    );
}

/// A datagram the socket took in part fails its write with both sizes.
#[nervix_primitives::test]
async fn a_datagram_the_socket_cut_short_is_reported_with_both_sizes() {
    let collector = udp_connector().await;

    let FrameWriteFailure {
        error: failure,
        transfer,
    } = collector
        .write_datagram(b"hello", async { Ok(3) })
        .await
        .err()
        .assured("three bytes are not the whole datagram");

    assert_eq!(transfer, FrameTransfer::Separate);
    assert_eq!(
        failure.downcast_ref::<SyslogWriteError>(),
        Some(&SyslogWriteError::ShortDatagram {
            accepted: 3,
            size: 5
        })
    );
    assert_eq!(shown(&failure), "the UDP socket accepted 3 of 5 bytes");
}
