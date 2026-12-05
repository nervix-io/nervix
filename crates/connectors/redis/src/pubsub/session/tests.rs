//! Checks of the setup of a command connection against a scripted Redis peer.
//!
//! Outside the layer order: a test harness.
//!
//! - **Owns.** The peer's replies, what it received, and the driver's own setup to compare it with.
//! - **Depends on.** The production setup, the Redis driver and Tokio's in-memory stream.
//! - **Must not know.** Sockets, the pool, or a real Redis server.

use meticulous::ResultExt as _;
use nervix_primitives::task::spawn;
use redis::{AsyncConnectionConfig, ServerErrorKind, aio::MultiplexedConnection};
use tokio::io::{AsyncReadExt as _, DuplexStream, duplex};

use super::*;

/// What a scripted peer writes, one piece after each thing it reads.
type Replies = &'static [&'static [u8]];

/// One address, what its peer answers the driver's own setup and what it answers this one.
struct SetupCase {
    url: &'static str,
    driver_replies: Replies,
    replies: Replies,
}

/// One address, what its peer answers the setup, and the prefix of the reply the setup keeps.
struct RefusalCase {
    url: &'static str,
    replies: Replies,
    code: &'static str,
}

/// What a peer receives while it answers a client with `replies`, until the client closes.
async fn peer(mut stream: DuplexStream, replies: Replies) -> Vec<u8> {
    let mut received = Vec::new();
    let mut buffer = [0_u8; 4096];
    let mut replies = replies.iter();
    loop {
        nervix_primitives::task::consume_budget().await;
        let Ok(read) = stream.read(&mut buffer).await else {
            return received;
        };
        if read == 0 {
            return received;
        }
        received.extend_from_slice(&buffer[..read]);
        if let Some(reply) = replies.next() {
            stream
                .write_all(reply)
                .await
                .assured("the client still reads its replies");
        }
    }
}

fn settings(url: &str) -> RedisConnectionInfo {
    use redis::IntoConnectionInfo as _;
    url.into_connection_info()
        .assured("the fixture's address is valid")
        .redis_settings()
        .clone()
}

struct SetUp {
    outcome: Result<(), Report<RedisCommandPoolError>>,
    received: Vec<u8>,
}

async fn set_up(url: &str, replies: Replies) -> SetUp {
    let (mut client, server) = duplex(65_536);
    let peer = spawn(peer(server, replies));
    let settings = settings(url);
    let outcome = CommandSetup::new(&mut client, &settings).run().await;
    drop(client);
    let received = peer.await.assured("the peer does not panic");
    SetUp { outcome, received }
}

/// What the driver itself sends to set up a connection with `url`.
async fn driver_setup(url: &str, replies: Replies) -> Vec<u8> {
    let (client, server) = duplex(65_536);
    let peer = spawn(peer(server, replies));
    let connection = MultiplexedConnection::new_with_config(
        &settings(url),
        client,
        AsyncConnectionConfig::new(),
    )
    .await
    .assured("the peer accepts the setup");
    drop(connection);
    peer.await.assured("the peer does not panic")
}

fn server_error(outcome: Result<(), Report<RedisCommandPoolError>>) -> RedisError {
    let error = outcome.expect_err("the peer refused the setup");
    error
        .downcast_ref::<RedisError>()
        .expect("the reply stays beneath the failure")
        .clone()
}

const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

#[nervix_primitives::test]
async fn the_setup_sends_what_the_driver_sends_and_a_ping_after_it_in_one_write() {
    let cases = [
        SetupCase {
            url: "redis://host/",
            driver_replies: &[b"+OK\r\n+OK\r\n"],
            replies: &[b"+OK\r\n+OK\r\n+PONG\r\n"],
        },
        SetupCase {
            url: "redis://:secret@host/",
            driver_replies: &[b"+OK\r\n+OK\r\n+OK\r\n"],
            replies: &[b"+OK\r\n+OK\r\n+OK\r\n+PONG\r\n"],
        },
        SetupCase {
            url: "redis://alice:secret@host/3",
            driver_replies: &[b"+OK\r\n+OK\r\n+OK\r\n+OK\r\n"],
            replies: &[b"+OK\r\n+OK\r\n+OK\r\n+OK\r\n+PONG\r\n"],
        },
        SetupCase {
            url: "redis://alice:secret@host/3?protocol=resp3",
            driver_replies: &[b"%0\r\n+OK\r\n+OK\r\n+OK\r\n"],
            replies: &[b"%0\r\n+OK\r\n+OK\r\n+OK\r\n+PONG\r\n"],
        },
        SetupCase {
            url: "redis://host/?protocol=resp3",
            driver_replies: &[b"%0\r\n+OK\r\n+OK\r\n"],
            replies: &[b"%0\r\n+OK\r\n+OK\r\n+PONG\r\n"],
        },
    ];
    for SetupCase {
        url,
        driver_replies,
        replies,
    } in cases
    {
        let mut expected = driver_setup(url, driver_replies).await;
        expected.extend_from_slice(PING);
        let set_up = set_up(url, replies).await;
        assert!(set_up.outcome.is_ok(), "{url}: {:?}", set_up.outcome);
        assert_eq!(
            String::from_utf8_lossy(&set_up.received),
            String::from_utf8_lossy(&expected),
            "{url}"
        );
    }
}

#[nervix_primitives::test]
async fn a_user_is_left_out_for_a_server_that_takes_a_password_alone() {
    let set_up = set_up(
        "redis://alice:secret@host/",
        &[
            b"-ERR wrong number of arguments for 'auth' command\r\n\
              -NOAUTH Authentication required.\r\n-NOAUTH Authentication required.\r\n\
              -NOAUTH Authentication required.\r\n",
            b"+OK\r\n-ERR unknown command\r\n-ERR unknown command\r\n+PONG\r\n",
        ],
    )
    .await;
    assert!(set_up.outcome.is_ok(), "{:?}", set_up.outcome);
    let received = String::from_utf8_lossy(&set_up.received);
    assert!(
        received.contains("$4\r\nAUTH\r\n$6\r\nsecret\r\n"),
        "{received}"
    );
}

#[nervix_primitives::test]
async fn each_refused_step_keeps_the_reply_redis_gave() {
    let cases = [
        RefusalCase {
            url: "redis://:secret@host/",
            replies: &[b"-WRONGPASS invalid\r\n-NOAUTH a\r\n-NOAUTH a\r\n-NOAUTH a\r\n"],
            code: "WRONGPASS",
        },
        RefusalCase {
            url: "redis://alice:secret@host/?protocol=resp3",
            replies: &[b"-WRONGPASS invalid\r\n-NOAUTH a\r\n-NOAUTH a\r\n-NOAUTH a\r\n"],
            code: "WRONGPASS",
        },
        RefusalCase {
            url: "redis://host/1",
            replies: &[b"-NOPERM no select\r\n+OK\r\n+OK\r\n+PONG\r\n"],
            code: "NOPERM",
        },
        RefusalCase {
            url: "redis://host/",
            replies: &[b"-NOAUTH a\r\n-NOAUTH a\r\n-NOAUTH Authentication required.\r\n"],
            code: "NOAUTH",
        },
        RefusalCase {
            url: "redis://host/",
            replies: &[b"-NOPERM no client\r\n-NOPERM no client\r\n-NOPERM no ping\r\n"],
            code: "NOPERM",
        },
    ];
    for RefusalCase { url, replies, code } in cases {
        let error = server_error(set_up(url, replies).await.outcome);
        assert_eq!(error.code(), Some(code), "{url}: {error}");
    }
}

#[nervix_primitives::test]
async fn the_answer_to_naming_the_library_refuses_nothing() {
    let set_up = set_up(
        "redis://host/",
        &[b"-NOPERM no client\r\n-ERR unknown command\r\n+PONG\r\n"],
    )
    .await;
    assert!(set_up.outcome.is_ok(), "{:?}", set_up.outcome);
}

#[nervix_primitives::test]
async fn a_ping_not_answered_with_pong_fails_the_setup() {
    let cases: [(Replies, ErrorKind); 2] = [
        (
            &[b"+OK\r\n+OK\r\n+LATER\r\n"],
            ErrorKind::UnexpectedReturnType,
        ),
        (
            &[b"+OK\r\n+OK\r\n-LOADING busy\r\n"],
            ErrorKind::Server(ServerErrorKind::BusyLoading),
        ),
    ];
    for (replies, kind) in cases {
        let set_up = set_up("redis://host/", replies).await;
        assert_eq!(server_error(set_up.outcome).kind(), kind);
    }
}
