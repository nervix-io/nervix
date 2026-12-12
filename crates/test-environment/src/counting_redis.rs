//! A loopback stand-in for Redis that answers command connections and counts them.
//!
//! Outside the layer order: a test harness.
//!
//! - **Owns.** One loopback listener, how many connections it accepted and how many of them are
//!   still open, the answers it gives the commands a pooled command connection sends, and whether
//!   it holds the answers to publishes until a check releases them.
//! - **Depends on.** Redis's asynchronous RESP parser, and the primitives boundary's sockets, watch
//!   channel, tasks and timers.
//! - **Must not know.** The command pool, the host, subscriptions, or a real Redis server.

use std::{
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use combine::{
    parser::combinator::AnySendSyncPartialState,
    stream::{Decoder, PointerOffset},
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::{AbortOnDropHandle, consume_budget, spawn},
    time::timeout,
};
use redis::Value;
use tokio::io::AsyncWriteExt as _;

/// How many connections the stand-in accepted, and how many of those are still open.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ConnectionCounts {
    pub accepted: usize,
    pub open: usize,
}

/// What the stand-in answers the commands whose answers a check chooses.
#[derive(Clone, Copy, Debug)]
struct Answers {
    ping: &'static [u8],
    publish: &'static [u8],
    publish_sequence: &'static [&'static [u8]],
    publish_delay: Duration,
}

/// Whether the stand-in answers publishes as they come or holds them until a check releases them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Publishes {
    Answered,
    Held,
}

/// A `PING` refused for a missing login.
pub const NO_LOGIN: &[u8] = b"-NOAUTH Authentication required.\r\n";

/// What Redis answers a `PING`.
const PONG: &[u8] = b"+PONG\r\n";

/// What Redis answers a `PUBLISH` no subscriber received.
const NO_RECEIVERS: &[u8] = b":0\r\n";

/// A loopback Redis stand-in that answers `CLIENT`, `PING` and `PUBLISH` and counts the connections
/// clients open to it.
pub struct CountingRedis {
    address: SocketAddr,
    counts: watch::Receiver<ConnectionCounts>,
    published: watch::Receiver<usize>,
    /// Whether publishes are answered; a stand-in that holds them starts with `false`.
    released: watch::Sender<bool>,
    _listener: AbortOnDropHandle<()>,
}

impl CountingRedis {
    pub async fn start() -> Self {
        Self::start_with_publish_response(NO_RECEIVERS).await
    }

    pub async fn start_with_publish_response(response: &'static [u8]) -> Self {
        Self::start_with(
            Answers {
                ping: PONG,
                publish: response,
                publish_sequence: &[],
                publish_delay: Duration::ZERO,
            },
            Publishes::Answered,
        )
        .await
    }

    /// Answer each connection's first publishes in order, then accept any further publishes.
    pub async fn start_with_publish_sequence(responses: &'static [&'static [u8]]) -> Self {
        Self::start_with(
            Answers {
                ping: PONG,
                publish: NO_RECEIVERS,
                publish_sequence: responses,
                publish_delay: Duration::ZERO,
            },
            Publishes::Answered,
        )
        .await
    }

    pub async fn start_with_ping_response(response: &'static [u8]) -> Self {
        Self::start_with(
            Answers {
                ping: response,
                publish: NO_RECEIVERS,
                publish_sequence: &[],
                publish_delay: Duration::ZERO,
            },
            Publishes::Answered,
        )
        .await
    }

    /// Holds the answer to every publish until [`Self::release_publishes`], while setup and health
    /// checks answer at once: the publisher keeps its connection, and anything else waiting for the
    /// connection keeps waiting, for as long as the check needs.
    pub async fn start_holding_publishes() -> Self {
        Self::start_with(
            Answers {
                ping: PONG,
                publish: b":1\r\n",
                publish_sequence: &[],
                publish_delay: Duration::ZERO,
            },
            Publishes::Held,
        )
        .await
    }

    /// Answers every publish held so far, and every later one at once.
    pub fn release_publishes(&self) {
        self.released.send_replace(true);
    }

    /// Gives every publish the same delay while setup and health checks answer immediately.
    pub async fn start_with_publish_delay(delay: Duration) -> Self {
        Self::start_with(
            Answers {
                ping: PONG,
                publish: b":1\r\n",
                publish_sequence: &[],
                publish_delay: delay,
            },
            Publishes::Answered,
        )
        .await
    }

    async fn start_with(answers: Answers, publishes: Publishes) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("a loopback port is available to tests");
        let address = listener
            .local_addr()
            .assured("a bound listener has an address");
        let (counter, counts) = watch::channel(ConnectionCounts::default());
        let (publish_counter, published) = watch::channel(0_usize);
        let (released, holding) = watch::channel(publishes == Publishes::Answered);
        let accepting = spawn(async move {
            loop {
                consume_budget().await;
                let Ok((connection, _)) = listener.accept().await else {
                    return;
                };
                counter.send_modify(|counts| {
                    counts.accepted = counts
                        .accepted
                        .checked_add(1)
                        .assured("a test opens far fewer connections than usize counts");
                    counts.open = counts
                        .open
                        .checked_add(1)
                        .assured("no more connections are open than were accepted");
                });
                let closed = counter.clone();
                let publish_counter = publish_counter.clone();
                let holding = holding.clone();
                spawn(async move {
                    Self::answer(connection, answers, publish_counter, holding).await;
                    closed.send_modify(|counts| {
                        counts.open = counts
                            .open
                            .checked_sub(1)
                            .assured("a connection closes only after it was counted open");
                    });
                });
            }
        });
        Self {
            address,
            counts,
            published,
            released,
            _listener: AbortOnDropHandle::new(accepting),
        }
    }

    /// The address a Redis client connects to.
    pub fn url(&self) -> String {
        format!("redis://{}", self.address)
    }

    pub fn counts(&self) -> ConnectionCounts {
        *self.counts.borrow()
    }

    /// Wait up to `within` until the counts satisfy `reached`, and return them. `expected` says
    /// what the check waits for when the counts never get there.
    pub async fn reach(
        &self,
        within: Duration,
        expected: &str,
        reached: impl FnMut(&ConnectionCounts) -> bool,
    ) -> ConnectionCounts {
        let mut counts = self.counts.clone();
        let observed = timeout(within, counts.wait_for(reached)).await;
        let Ok(observed) = observed else {
            panic!(
                "the stand-in's connections did not reach {expected} within {within:?}: {:?}",
                self.counts()
            );
        };
        *observed.assured("the stand-in holds its counter for as long as it listens")
    }

    /// Waits until the requested number of publishes have received replies.
    pub async fn wait_for_publishes(&self, count: usize, within: Duration) -> usize {
        let mut published = self.published.clone();
        let observed = timeout(within, published.wait_for(|observed| *observed >= count)).await;
        match observed {
            Ok(result) => *result.assured("the server keeps its publish counter while listening"),
            Err(_) => *self.published.borrow(),
        }
    }

    /// Answer every command `connection` sends until the client closes it.
    async fn answer(
        connection: TcpStream,
        mut answers: Answers,
        publish_counter: watch::Sender<usize>,
        mut holding: watch::Receiver<bool>,
    ) {
        let (mut input, mut output) = tokio::io::split(connection);
        let mut decoder: Decoder<AnySendSyncPartialState, PointerOffset<[u8]>> = Decoder::new();
        loop {
            consume_budget().await;
            let Ok(request) = redis::parse_redis_value_async(&mut decoder, &mut input).await else {
                return;
            };
            let (answer, publish) = Self::answer_to(&request, &mut answers);
            // A held publish is answered once the check releases it; a stand-in dropped meanwhile
            // ends the connection unanswered.
            if publish && holding.wait_for(|released| *released).await.is_err() {
                return;
            }
            if publish && !answers.publish_delay.is_zero() {
                nervix_primitives::time::sleep(answers.publish_delay).await;
            }
            if output.write_all(answer).await.is_err() {
                return;
            }
            if publish {
                publish_counter.send_modify(|count| {
                    *count = count
                        .checked_add(1)
                        .assured("a test publishes far fewer records than usize counts");
                });
            }
        }
    }

    /// The answer to one command, by its name: the setup's `CLIENT SETINFO`, the checkout's
    /// `PING` and a publisher's `PUBLISH`.
    fn answer_to(request: &Value, answers: &mut Answers) -> (&'static [u8], bool) {
        let Value::Array(arguments) = request else {
            return (b"-ERR the request is not a command\r\n", false);
        };
        let Some(Value::BulkString(name)) = arguments.first() else {
            return (b"-ERR the command has no name\r\n", false);
        };
        if name.eq_ignore_ascii_case(b"PING") {
            (answers.ping, false)
        } else if name.eq_ignore_ascii_case(b"PUBLISH") {
            if let Some((reply, remaining)) = answers.publish_sequence.split_first() {
                answers.publish_sequence = remaining;
                (reply, true)
            } else {
                (answers.publish, true)
            }
        } else if name.eq_ignore_ascii_case(b"CLIENT") {
            (b"+OK\r\n", false)
        } else {
            (b"-ERR unknown command\r\n", false)
        }
    }
}
