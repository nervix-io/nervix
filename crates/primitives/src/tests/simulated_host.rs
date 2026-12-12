//! The Turmoil build's sockets, name lookup, clock and admitted CPU jobs belong to the simulated host
//! whose task uses them.
//!
//! The run's simulated duration is shorter than the wait the client makes plus any time the
//! operating system's clock could lend it, so the run completes only because every timer follows
//! the simulated clock; no assertion compares real time.

use std::{
    io::{self, ErrorKind},
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use crate::{
    net::{TcpListener, TcpStream, lookup_host},
    task::{spawn_blocking, spawn_cpu},
    thread,
    time::{Instant, sleep, system_time, uuid_v7},
};

const PORT: u16 = 7443;
/// The client waits this long on its own clock.
const WAIT: Duration = Duration::from_secs(30);

#[test]
fn sockets_names_timers_and_cpu_jobs_belong_to_the_simulated_host() {
    let mut simulation = turmoil::Builder::new()
        .epoch(std::time::UNIX_EPOCH)
        .simulation_duration(Duration::from_secs(40))
        .build();
    simulation.host("server", || async {
        let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, PORT)).await?;
        let (mut accepted, peer) = listener.accept().await?;
        assert_eq!(peer.ip(), turmoil::lookup("client"));
        let mut received = [0_u8; 4];
        accepted.read_exact(&mut received).await?;
        accepted.write_all(&received).await?;
        Ok(())
    });
    simulation.client("client", async {
        let resolved: Vec<SocketAddr> = lookup_host(("server", PORT)).await?.collect();
        assert_eq!(resolved, [SocketAddr::new(turmoil::lookup("server"), PORT)]);
        let unknown = lookup_host(("unregistered", PORT)).await;
        assert!(unknown.is_err_and(|error: io::Error| error.kind() == ErrorKind::NotFound));

        let mut stream = TcpStream::connect(("server", PORT)).await?;
        assert_eq!(stream.local_addr()?.ip(), turmoil::lookup("client"));
        stream.write_all(b"ping").await?;
        let mut echoed = [0_u8; 4];
        stream.read_exact(&mut echoed).await?;
        assert_eq!(&echoed, b"ping");

        let started = Instant::now();
        let wall_started = system_time();
        sleep(WAIT).await;
        assert!(started.elapsed() >= WAIT);
        assert_eq!(
            system_time().duration_since(wall_started)?,
            started.elapsed()
        );
        assert_eq!(
            system_time().duration_since(std::time::UNIX_EPOCH)?,
            turmoil::sim_elapsed().assured("the client is running in the simulation")
        );
        let first_id = uuid_v7();
        let next_id = uuid_v7();
        let timestamp = first_id
            .get_timestamp()
            .assured("version seven UUIDs carry a timestamp");
        let (seconds, nanoseconds) = timestamp.to_unix();
        let elapsed = system_time().duration_since(std::time::UNIX_EPOCH)?;
        assert_eq!(
            Duration::new(seconds, nanoseconds).as_millis(),
            elapsed.as_millis()
        );
        assert!(first_id < next_id, "IDs issued in one tick remain ordered");

        let scheduler = thread::current().id();
        let (result, observed) = crate::sync::oneshot::channel();
        let mut result = Some(result);
        spawn_cpu(move || {
            if let Some(result) = result.take() {
                result
                    .send(thread::current().id())
                    .assured("the test awaits the worker");
            }
            false
        })
        .await
        .assured("the simulated worker exits after its callback");
        assert_eq!(
            observed.await.assured("the worker reports its thread"),
            scheduler
        );
        let blocking_thread = spawn_blocking(|| thread::current().id())
            .await
            .assured("the simulated blocking job returns its thread");
        assert_eq!(blocking_thread, scheduler);
        Ok(())
    });
    simulation
        .run()
        .assured("both simulated hosts complete within the simulated duration");
}
