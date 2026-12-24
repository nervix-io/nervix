//! Regressions for the address of a mock cluster's broker: it is on a port the pool gave to no other
//! scenario, no server takes it while an outage has the broker listen on nothing, and where one took
//! it all the same, only the scenario that asks the broker back up fails.
//!
//! Layer: test harness.
//! - **Owns.** The sockets that stand in for the servers and the clients at the broker's address.
//! - **Depends on.** The mock cluster, the port pool, and the boundary's TCP sockets.
//! - **Must not know.** Kafka's protocol, nodes, or scenario state.

use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use meticulous::ResultExt as _;
use nervix_primitives::net::{TcpListener, TcpStream};

use crate::{
    kafka_mock_cluster::{DrawnCluster, KafkaMockCluster},
    port_pool::{PortClaim, PortPoolError, release_test_ports, reserve},
};

/// Whether the broker accepts connections, which it does unless it is down.
async fn accepts_connections(address: SocketAddr) -> bool {
    match TcpStream::connect(address).await {
        Ok(_) => true,
        Err(refusal) if refusal.kind() == io::ErrorKind::ConnectionRefused => false,
        Err(error) => panic!("connecting to {address} ended in another way: {error}"),
    }
}

/// Whether the pool still holds `port`: a draw that only ever finds it is refused while it does.
fn is_reserved(port: u16) -> bool {
    match reserve(1, || Ok(port)) {
        Ok(reserved) => {
            release_test_ports(&reserved);
            false
        }
        Err(PortPoolError::Exhausted { .. }) => true,
        Err(error) => panic!("a draw that only finds port {port} ends in another way: {error}"),
    }
}

/// Docker publishes a container's port on a listener on every address that sets `SO_REUSEADDR`. It
/// once took the port of a broker that was down that way, and librdkafka ended the process with
/// every scenario in it when the broker was to listen again.
#[nervix_primitives::test]
async fn a_broker_that_is_down_keeps_its_port_from_a_server_on_every_address() {
    let mut cluster = KafkaMockCluster::start().assured("librdkafka hosts a mock cluster");
    let address = cluster.address();
    assert!(accepts_connections(address).await);
    cluster
        .go_down()
        .assured("librdkafka takes its broker down");
    assert!(!accepts_connections(address).await);

    let published =
        TcpListener::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, address.port()))).await;
    let Err(refusal) = published else {
        panic!("a server on every address took {address} from a broker that is down");
    };
    assert_eq!(refusal.kind(), io::ErrorKind::AddrInUse);

    cluster
        .come_up_after(Duration::ZERO)
        .await
        .assured("nothing else listens at the broker's address");
    assert!(accepts_connections(address).await);
}

/// A server that names the broker's own address gets past what keeps the others off, such as a node
/// of a suite in another process.
#[nervix_primitives::test]
async fn a_broker_whose_address_another_server_took_stays_down_and_names_that_server() {
    let mut cluster = KafkaMockCluster::start().assured("librdkafka hosts a mock cluster");
    let address = cluster.address();
    cluster
        .go_down()
        .assured("librdkafka takes its broker down");
    let taker = TcpListener::bind(address)
        .await
        .assured("a broker that is down listens on nothing");

    let Err(refusal) = cluster.come_up_after(Duration::ZERO).await else {
        panic!("the broker came up at {address} beside another server");
    };
    let report = refusal.to_string();
    assert!(report.contains(&format!("at {address}")), "{report}");
    if cfg!(target_os = "linux") {
        assert!(
            report.contains(&format!("tcp {address} LISTEN")),
            "the report names the server: {report}"
        );
    }

    drop(taker);
    cluster
        .come_up_after(Duration::ZERO)
        .await
        .assured("the broker comes up once its address is free");
    assert!(accepts_connections(address).await);
}

#[nervix_primitives::test]
async fn the_pool_holds_a_brokers_port_until_its_cluster_is_gone() {
    let mut cluster = KafkaMockCluster::start().assured("librdkafka hosts a mock cluster");
    let port = cluster.address().port();

    assert!(is_reserved(port), "no node draws port {port} of the broker");
    cluster
        .go_down()
        .assured("librdkafka takes its broker down");
    assert!(
        is_reserved(port),
        "no node draws port {port} of a broker that is down"
    );
    drop(cluster);
    assert!(
        !is_reserved(port),
        "the pool takes port {port} back once the cluster is gone"
    );
}

#[nervix_primitives::test]
async fn a_start_passes_over_a_broker_whose_port_the_pool_gave_away() {
    let mut given = Vec::new();
    let started = KafkaMockCluster::start_from(|| {
        let drawn = DrawnCluster::draw()?;
        if given.is_empty() {
            given.push((drawn.port(), PortClaim::of(drawn.port())));
        }
        Ok(drawn)
    });
    let cluster = started.assured("the pool holds the port of the first broker alone");

    let [(port, _)] = given.as_slice() else {
        panic!("one port was given away, not {}", given.len());
    };
    assert_ne!(cluster.address().port(), *port);
    assert!(accepts_connections(cluster.address()).await);
}

#[nervix_primitives::test]
async fn a_start_whose_every_broker_has_a_port_the_pool_gave_away_fails_and_names_them() {
    let mut ports = Vec::new();
    let mut claims = Vec::new();
    let started = KafkaMockCluster::start_from(|| {
        let drawn = DrawnCluster::draw()?;
        ports.push(drawn.port());
        claims.push(PortClaim::of(drawn.port()));
        Ok(drawn)
    });

    let Err(error) = started else {
        panic!("a mock cluster started on a port of {ports:?}, which the pool gave away");
    };
    assert!(error.to_string().contains(&format!("{ports:?}")), "{error}");
}
