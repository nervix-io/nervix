//! librdkafka's in-process mock cluster of one broker, which can go down and come back up where it
//! was.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** One single-broker mock cluster, the librdkafka client whose instance hosts it for as
//!   long as it lives, the broker's address, and an outage of the broker.
//! - **Depends on.** rust-rdkafka through the Kafka connector's testing re-export.
//! - **Must not know.** Topics, records, the broker's clients, Nervix, or scenario state.

use std::{io, net::SocketAddr, time::Duration};

use nervix_connector_kafka::testing_rdkafka::{
    config::ClientConfig,
    mocking::MockCluster,
    producer::{DefaultProducerContext, Producer, ThreadedProducer},
};
use nervix_primitives::time::{Instant, sleep_until};

/// The librdkafka setting that makes a client host a mock cluster of that many brokers.
const MOCK_BROKER_COUNT: &str = "test.mock.num.brokers";

/// The id of the mock cluster's one broker: librdkafka numbers a mock cluster's brokers from one.
pub(crate) const BROKER_ID: i32 = 1;

pub(crate) struct KafkaMockCluster {
    /// The client whose librdkafka instance hosts the mock cluster, which lives as long as it.
    host: ThreadedProducer<DefaultProducerContext>,
    /// Where a client reaches the broker.
    address: SocketAddr,
    /// When the broker went down, while it is down.
    down_since: Option<Instant>,
}

impl KafkaMockCluster {
    /// Starts a mock cluster of one broker.
    pub(crate) fn start() -> io::Result<Self> {
        let host: ThreadedProducer<DefaultProducerContext> = ClientConfig::new()
            .set(MOCK_BROKER_COUNT, "1")
            .create()
            .map_err(io::Error::other)?;
        let address = Self::control_of(&host)?
            .bootstrap_servers()
            .parse()
            .map_err(io::Error::other)?;
        Ok(Self {
            host,
            address,
            down_since: None,
        })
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

    /// The handle librdkafka controls the mock cluster through.
    pub(crate) fn control(&self) -> io::Result<MockCluster<'_, DefaultProducerContext>> {
        Self::control_of(&self.host)
    }

    /// Where a client reaches the broker.
    pub(crate) fn address(&self) -> SocketAddr {
        self.address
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
    /// down, so the outage lasts that long however late the scenario asks.
    pub(crate) async fn come_up_after(&mut self, outage: Duration) -> io::Result<()> {
        let down_since = self.down_since.ok_or_else(|| {
            io::Error::other("the mock Kafka broker comes up only once it is down")
        })?;
        let back_at = down_since
            .checked_add(outage)
            .ok_or_else(|| io::Error::other("the outage outlasts the monotonic clock"))?;
        sleep_until(back_at).await;
        self.control()?
            .broker_up(BROKER_ID)
            .map_err(io::Error::other)?;
        self.down_since = None;
        Ok(())
    }
}
