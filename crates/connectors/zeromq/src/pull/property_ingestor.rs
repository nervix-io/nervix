//! The bound PULL ingestor that a Bolero property sends its cases to.
//!
//! Layer: test harness.
//! - **Owns.** One production PULL ingestor bound on a loopback port with a client's
//!   `max_message_size`, its host, and the single-threaded runtime every case runs on.
//! - **Depends on.** The production PULL ingestor and the fake ingestor host.
//! - **Must not know.** What a property sends, or the driver's decoder.

use std::{
    cell::RefCell,
    net::{Ipv4Addr, SocketAddr},
};

use meticulous::ResultExt as _;
use nervix_connector_fake::FakeIngestorHost;
use nervix_primitives::{net::TcpListener, runtime::Runtime};

use super::*;

/// What each frame counts towards `max_message_size` beyond its bytes, as the ZeroMQ manual states
/// it.
pub(super) const FRAME_OVERHEAD: u64 = 32;

/// One bound PULL ingestor that every case of a property sends to from a peer of its own.
pub(super) struct PropertyIngestor {
    runtime: Runtime,
    ingestor: RefCell<ZeroMqPullIngestor>,
    host: IngestorHost,
    at: SocketAddr,
}

impl PropertyIngestor {
    /// Binds a PULL ingestor whose client admits messages of `max_message_size` on a free loopback
    /// port.
    pub(super) fn bound(max_message_size: u64) -> Self {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("property runtime opens");
        let host = FakeIngestorHost::default().host();
        let (ingestor, at) = runtime.block_on(async {
            let holder = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
                .await
                .assured("loopback has a free port");
            let at = holder
                .local_addr()
                .assured("a bound listener has an address");
            drop(holder);
            let plan = ZeroMqPullIngestorPlan::new(
                vec![
                    ClientConfigEntry {
                        key: "addr".to_string(),
                        value: format!("tcp://{at}"),
                    },
                    ClientConfigEntry {
                        key: "bind".to_string(),
                        value: "true".to_string(),
                    },
                    // Longer than any case takes: no peer of a property waits to greet.
                    ClientConfigEntry {
                        key: "handshake_timeout_ms".to_string(),
                        value: "60000".to_string(),
                    },
                    ClientConfigEntry {
                        key: "max_connections".to_string(),
                        value: "64".to_string(),
                    },
                    ClientConfigEntry {
                        key: "max_message_size".to_string(),
                        value: max_message_size.to_string(),
                    },
                ],
                // The node's default; no accept of a property fails for the socket's own reason.
                std::time::Duration::from_millis(100),
            );
            let mut ingestor = ZeroMqPullIngestor::open(plan, &host, 0)
                .await
                .assured("the plan is valid");
            ingestor
                .resume(&host)
                .await
                .assured("the free loopback port binds");
            (ingestor, at)
        });
        Self {
            runtime,
            ingestor: RefCell::new(ingestor),
            host,
            at,
        }
    }

    /// Runs one case to its end: `case` gets the ingestor, its host and the address its peers
    /// connect to.
    pub(super) fn run<C>(&self, case: C)
    where
        C: AsyncFnOnce(&mut ZeroMqPullIngestor, &IngestorHost, SocketAddr),
    {
        let mut ingestor = self.ingestor.borrow_mut();
        self.runtime
            .block_on(case(&mut ingestor, &self.host, self.at));
    }
}
