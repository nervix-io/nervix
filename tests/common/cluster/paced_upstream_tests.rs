//! Rate regressions for the paced direction of an interconnect connection.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Real loopback peers on both sides of one paced direction, and a busy runtime.
//! - **Depends on.** The paced direction, primitive sockets, tasks and timers.
//! - **Must not know.** TLS, HTTP/2, Raft or scenario state.

use std::{io, net::Ipv4Addr, time::Duration};

use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::CancellationToken,
    task::{JoinHandle, yield_now},
    time::{Instant, sleep, timeout},
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::paced_upstream::PacedUpstream;

const BYTES_PER_SECOND: u64 = 262_144;

/// What the rate carries in one second.
const ONE_SECOND_OF_BYTES: usize = 262_144;

/// A sender and a receiver on the two ends of one paced direction.
struct PacedPeers {
    sender: TcpStream,
    receiver: TcpStream,
    forwarding: JoinHandle<io::Result<()>>,
}

impl PacedPeers {
    async fn connect() -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let target = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let sender = TcpStream::connect(listener.local_addr()?).await?;
        let (incoming, _) = listener.accept().await?;
        let outgoing = TcpStream::connect(target.local_addr()?).await?;
        let (receiver, _) = target.accept().await?;
        let (incoming, _) = incoming.into_split();
        let (_, outgoing) = outgoing.into_split();
        let upstream = PacedUpstream::new(
            incoming,
            outgoing,
            BYTES_PER_SECOND,
            CancellationToken::new(),
        );
        Ok(Self {
            sender,
            receiver,
            forwarding: nervix_primitives::task::spawn(upstream.forward(|_| {})),
        })
    }
}

/// Keeps the runtime's only worker busy, so that every timer and socket is noticed up to `stretch`
/// late, as on a worker that has other scenarios' tasks to run.
fn keep_the_worker_busy(stretch: Duration) -> JoinHandle<()> {
    nervix_primitives::task::spawn(async move {
        loop {
            nervix_primitives::task::consume_budget().await;
            let until = Instant::now() + stretch;
            while Instant::now() < until {
                std::hint::spin_loop();
            }
            yield_now().await;
        }
    })
}

#[nervix_primitives::test]
async fn a_busy_runtime_does_not_slow_the_paced_rate() -> error_stack::Result<(), io::Error> {
    timeout(Duration::from_secs(60), async {
        let PacedPeers {
            mut sender,
            mut receiver,
            forwarding,
        } = PacedPeers::connect().await?;
        // Ten chunks fall due in each stretch. Charging every wake to the chunk that follows it
        // would take these bytes about ten seconds.
        let busy = keep_the_worker_busy(Duration::from_millis(40));

        let started = Instant::now();
        let sending = nervix_primitives::task::spawn(async move {
            sender.write_all(&vec![7_u8; ONE_SECOND_OF_BYTES]).await?;
            sender.shutdown().await
        });
        let mut received = Vec::new();
        receiver.read_to_end(&mut received).await?;
        let elapsed = started.elapsed();
        busy.abort();

        sending.await.map_err(io::Error::other)??;
        forwarding.await.map_err(io::Error::other)??;
        assert_eq!(received.len(), ONE_SECOND_OF_BYTES);
        assert!(
            (Duration::from_secs(1)..Duration::from_secs(3)).contains(&elapsed),
            "one second of bytes must take about one second, not {elapsed:?}"
        );
        Ok::<(), io::Error>(())
    })
    .await
    .map_err(io::Error::other)??;
    Ok(())
}

#[nervix_primitives::test]
async fn an_idle_sender_gets_no_burst_for_the_time_it_sent_nothing()
-> error_stack::Result<(), io::Error> {
    timeout(Duration::from_secs(60), async {
        let PacedPeers {
            mut sender,
            mut receiver,
            forwarding,
        } = PacedPeers::connect().await?;
        sender.write_all(b"first").await?;
        let mut first = [0_u8; 5];
        receiver.read_exact(&mut first).await?;
        assert_eq!(&first, b"first");

        sleep(Duration::from_millis(500)).await;
        let quarter = ONE_SECOND_OF_BYTES / 4;
        let started = Instant::now();
        sender.write_all(&vec![7_u8; quarter]).await?;
        sender.shutdown().await?;
        let mut received = Vec::new();
        receiver.read_to_end(&mut received).await?;
        let elapsed = started.elapsed();

        forwarding.await.map_err(io::Error::other)??;
        assert_eq!(received.len(), quarter);
        // The first chunk after the pause goes promptly, and the rate holds for the other 63.
        assert!(
            elapsed >= Duration::from_millis(240),
            "a quarter of a second of bytes went in {elapsed:?} after an idle half second"
        );
        Ok::<(), io::Error>(())
    })
    .await
    .map_err(io::Error::other)??;
    Ok(())
}
