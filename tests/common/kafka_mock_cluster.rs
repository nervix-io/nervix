//! librdkafka's in-process mock cluster of one broker, which can go down and come back up where it
//! was.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** One single-broker mock cluster, the librdkafka client whose instance hosts it for as
//!   long as it lives, the broker's address and what keeps other sockets off it, and an outage of the
//!   broker with the check that the broker can listen again after it.
//! - **Depends on.** rust-rdkafka through the Kafka connector's testing re-export, the port pool, and
//!   the port keeper and the holder listing of the node-bound addresses.
//! - **Must not know.** Topics, records, the broker's clients, Nervix, or scenario state.
//!
//! # Why the broker's port needs keeping
//!
//! librdkafka draws the broker's port from the operating system. A broker that goes down closes its
//! listener and binds another socket to the port, which listens once the broker comes back up. When
//! that socket cannot listen, librdkafka ends the process, and every running scenario with it.
//!
//! Until then the socket is bound and does not listen. Linux picks its port for no other socket, but
//! lets a server that sets `SO_REUSEADDR` and names the port listen on it. Docker is one: it
//! publishes a container's port on such a listener on every address, in ascending order through the
//! range the broker's port comes from. A container that another scenario starts during an outage can
//! take the broker's port that way.
//!
//! So the pool holds the port from the cluster's start to its end, which keeps the nodes and fixtures
//! of this process off it, and a keeper listens beside the broker, which keeps every listener on the
//! wildcard address off it. A server of another process may still bind the broker's own address
//! during an outage. The broker therefore stays down, and only the step that wants it back fails,
//! when its address cannot be bound right before librdkafka is to listen there.

use std::{io, net::SocketAddr, time::Duration};

use nervix_connector_kafka::testing_rdkafka::{
    config::ClientConfig,
    mocking::MockCluster,
    producer::{DefaultProducerContext, Producer, ThreadedProducer},
};
use nervix_primitives::time::{Instant, sleep_until};
use thiserror::Error;

use super::{
    node_bound_address::{KEEPER_HOST, PortHolders, PortKeeper, bind_reusable},
    port_pool::PortClaim,
};

/// The librdkafka setting that makes a client host a mock cluster of that many brokers.
const MOCK_BROKER_COUNT: &str = "test.mock.num.brokers";

/// The id of the mock cluster's one broker: librdkafka numbers a mock cluster's brokers from one.
pub(crate) const BROKER_ID: i32 = 1;

/// The most mock clusters one start draws. librdkafka gets each port from the operating system,
/// which picks at random among some seven thousand, so a start that finds only ports the pool holds
/// in this many draws has met a pool that is all but exhausted. A policy input.
const DRAW_LIMIT: usize = 8;

/// Why a mock cluster has no broker at an address of its own.
#[derive(Debug, Error)]
enum KafkaMockClusterError {
    #[error("the port pool already held the port of every mock Kafka broker drawn: {ports:?}")]
    PortsHeld { ports: Vec<u16> },
    #[error(
        "the mock Kafka broker cannot listen at {address} again, which another socket took while \
         the broker was down; {holders}, where {} is the broker's own keeper",
        KEEPER_HOST
    )]
    AddressTaken {
        address: SocketAddr,
        holders: PortHolders,
        #[source]
        refusal: io::Error,
    },
}

/// A mock cluster of one broker as librdkafka starts it, on a port librdkafka drew.
pub(crate) struct DrawnCluster {
    /// The client whose librdkafka instance hosts the mock cluster, which lives as long as it.
    host: ThreadedProducer<DefaultProducerContext>,
    /// Where a client reaches the broker.
    address: SocketAddr,
}

impl DrawnCluster {
    pub(crate) fn draw() -> io::Result<Self> {
        let host: ThreadedProducer<DefaultProducerContext> = ClientConfig::new()
            .set(MOCK_BROKER_COUNT, "1")
            .create()
            .map_err(io::Error::other)?;
        let address = Self::control_of(&host)?
            .bootstrap_servers()
            .parse()
            .map_err(io::Error::other)?;
        Ok(Self { host, address })
    }

    fn control_of(
        host: &ThreadedProducer<DefaultProducerContext>,
    ) -> io::Result<MockCluster<'_, DefaultProducerContext>> {
        host.client().mock_cluster().ok_or_else(|| {
            io::Error::other(format!(
                "a client created with {MOCK_BROKER_COUNT} hosts no mock cluster"
            ))
        })
    }

    pub(crate) fn port(&self) -> u16 {
        self.address.port()
    }
}

/// A mock cluster of one broker, and what keeps its port. The fields are dropped in their order: the
/// broker leaves the port first, and the pool takes it back last.
pub(crate) struct KafkaMockCluster {
    drawn: DrawnCluster,
    /// When the broker went down, while it is down.
    down_since: Option<Instant>,
    _keeper: PortKeeper,
    _claim: PortClaim,
}

impl KafkaMockCluster {
    /// Starts a mock cluster of one broker.
    pub(crate) fn start() -> io::Result<Self> {
        Self::start_from(DrawnCluster::draw)
    }

    /// Keeps the first mock cluster of `draw` whose port the pool does not hold yet. The pool gave a
    /// port it holds to another scenario, which may still have to bind it.
    pub(crate) fn start_from(
        mut draw: impl FnMut() -> io::Result<DrawnCluster>,
    ) -> io::Result<Self> {
        let mut held = Vec::new();
        while held.len() < DRAW_LIMIT {
            let drawn = draw()?;
            let port = drawn.port();
            let Some(claim) = PortClaim::of(port) else {
                held.push(port);
                continue;
            };
            let keeper = PortKeeper::on(port)?;
            return Ok(Self {
                drawn,
                down_since: None,
                _keeper: keeper,
                _claim: claim,
            });
        }
        Err(io::Error::other(KafkaMockClusterError::PortsHeld {
            ports: held,
        }))
    }

    /// The handle librdkafka controls the mock cluster through.
    pub(crate) fn control(&self) -> io::Result<MockCluster<'_, DefaultProducerContext>> {
        DrawnCluster::control_of(&self.drawn.host)
    }

    /// Where a client reaches the broker.
    pub(crate) fn address(&self) -> SocketAddr {
        self.drawn.address
    }

    /// Takes the broker down: it closes every connection and accepts none until it comes back up.
    pub(crate) fn go_down(&mut self) -> io::Result<()> {
        self.control()?
            .broker_down(BROKER_ID)
            .map_err(io::Error::other)?;
        self.down_since = Some(Instant::now());
        Ok(())
    }

    /// Brings the broker back up once it has been down for `outage`, measured from when it went
    /// down, so the outage lasts that long however late the scenario asks. A broker whose address
    /// another socket took stays down, and may be asked again.
    pub(crate) async fn come_up_after(&mut self, outage: Duration) -> io::Result<()> {
        let down_since = self.down_since.ok_or_else(|| {
            io::Error::other("the mock Kafka broker comes up only once it is down")
        })?;
        let back_at = down_since
            .checked_add(outage)
            .ok_or_else(|| io::Error::other("the outage outlasts the monotonic clock"))?;
        sleep_until(back_at).await;
        self.bind_as_the_broker()?;
        self.control()?
            .broker_up(BROKER_ID)
            .map_err(io::Error::other)?;
        self.down_since = None;
        Ok(())
    }

    /// Binds the address of the broker that is down once, as librdkafka binds it, and closes it
    /// again. Linux refuses that bind where it would refuse the broker's own socket to listen.
    fn bind_as_the_broker(&self) -> io::Result<()> {
        let address = self.address();
        match bind_reusable(address) {
            Ok(free) => {
                drop(free);
                Ok(())
            }
            Err(refusal) if refusal.kind() == io::ErrorKind::AddrInUse => {
                Err(io::Error::other(KafkaMockClusterError::AddressTaken {
                    address,
                    holders: PortHolders::list(address.port()),
                    refusal,
                }))
            }
            Err(refusal) => Err(refusal),
        }
    }
}
