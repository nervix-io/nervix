//! Reaching a peer whose advertised name does not lead to it.
//!
//! Layer: test harness.
//!
//! - **Owns.** The dials to a peer whose address is announced while its name does not exist, leads
//!   to an address the peer has left or to another server, or is asked of a name server that stays
//!   silent, those to an announced address where the peer does not serve yet or another server does,
//!   that a name is dialled alone when it leads to the peer or the peer is not live, and which
//!   addresses a failed attempt names.
//! - **Depends on.** Bound production transports, their certificates, and a node resolver loaded
//!   with the answers each test needs.
//! - **Must not know.** Gossip and how membership is judged: a test announces the peer and says
//!   whether it is live itself.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    net::{TcpListener, UdpSocket},
    time::timeout,
};
use strum::IntoEnumIterator as _;

use super::{
    super::{DialAttempt, OutboundDial},
    AnnouncedBackoff,
};
use crate::{
    IncomingEnvelopes, PeerResolver, PeerTarget, PoolClass, Transport, TransportIdentity,
    TransportOptions,
    observation::ConnectionFailureReason,
    tests::{
        TestCertificateAuthority,
        resolver::{resolver_over, test_join_terms},
    },
};

const CLUSTER: &str = "test-cluster";
/// The name the dialled peer advertises. Its certificate names it.
const PEER_HOST: &str = "node-b.test";
/// The name the dialling node advertises. Nobody dials it.
const DIALLER_HOST: &str = "node-a.test";
/// Where the peer listens, on a port the kernel chooses. The two addresses below are reached at the
/// same port, and only these tests listen there.
const PEER_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));
/// Where the peer's name leads when it does not lead to the peer.
const OTHER_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 3));
/// An address the peer announced before it moved.
const EARLIER_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 4));
/// Far longer than a dial on a loaded host takes, so only a peer nobody dials runs into it.
const REACH_CEILING: Duration = Duration::from_secs(60);

/// A node of the test cluster, and what the application would receive from it.
struct Node {
    name: ClusterNodeName,
    transport: Transport,
    _incoming: IncomingEnvelopes,
}

impl Node {
    async fn bind(
        authority: &TestCertificateAuthority,
        name: &str,
        host: &str,
        listen_addr: SocketAddr,
        options: TransportOptions,
        resolver: PeerResolver,
    ) -> Self {
        let name = ClusterNodeName::parse(name).assured("the test's node names are valid");
        let identity = TransportIdentity {
            cluster_id: CLUSTER.to_string(),
            node_id: name.clone(),
            advertised_host: host.to_string(),
            join_terms: test_join_terms(),
        };
        let (transport, incoming) = Transport::bind(
            listen_addr,
            identity,
            authority.issue_for_host(CLUSTER, &name, host),
            options,
            Executor::default(),
            resolver,
        )
        .await
        .assured("the port is free at the test's own loopback address");
        Self {
            name,
            transport,
            _incoming: incoming,
        }
    }

    async fn shutdown(self) {
        self.transport
            .shutdown(crate::test_teardown_ceiling())
            .await;
    }
}

/// A node that dials a peer, whose name it resolves as the test says.
struct Fixture {
    authority: TestCertificateAuthority,
    dialler: Node,
    peer: Node,
}

impl Fixture {
    async fn new(options: TransportOptions, resolver: PeerResolver) -> Self {
        let authority = TestCertificateAuthority::new();
        let any_port = SocketAddr::new(PEER_IP, 0);
        let peer = Node::bind(
            &authority,
            "node-b",
            PEER_HOST,
            any_port,
            options.clone(),
            resolver.clone(),
        )
        .await;
        let dialler = Node::bind(
            &authority,
            "node-a",
            DIALLER_HOST,
            any_port,
            options,
            resolver,
        )
        .await;
        let fixture = Self {
            authority,
            dialler,
            peer,
        };
        fixture.peer_is_live();
        fixture
    }

    /// Membership holds both nodes live.
    fn peer_is_live(&self) {
        let live = BTreeSet::from([self.dialler.name.clone(), self.peer.name.clone()]);
        self.dialler.transport.replace_live_nodes(&live);
        self.peer.transport.replace_live_nodes(&live);
    }

    /// The dialler's membership does not hold the peer live, which stays a member of the cluster.
    fn peer_is_gone(&self) {
        let transport = &self.dialler.transport;
        let endpoint = self.peer_at(PEER_IP).endpoint();
        transport.keep_outbound_targets(&BTreeMap::from([(self.peer.name.clone(), endpoint)]));
        transport.replace_live_nodes(&BTreeSet::from([self.dialler.name.clone()]));
    }

    /// The peer at `ip`, under the name it advertises.
    fn peer_at(&self, ip: IpAddr) -> PeerTarget {
        let port = self.peer.transport.local_addr().port();
        PeerTarget::new(SocketAddr::new(ip, port), PEER_HOST)
    }

    /// The dialler hears from the peer, which says that it is reached at `ip`.
    fn announce(&self, ip: IpAddr) {
        let target = self.peer_at(ip);
        let transport = &self.dialler.transport;
        transport.register_outbound_target(self.peer.name.clone(), target.endpoint());
        transport.note_announced_address(&self.peer.name, &target);
    }

    /// Waits until the dialler holds every connection a peer is given beforehand, and returns which
    /// addresses they reached.
    async fn reached(&self) -> BTreeSet<IpAddr> {
        let transport = &self.dialler.transport;
        let connected = async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let changed = transport.connection_changes();
                if transport.is_connected_to(&self.peer.name) {
                    return;
                }
                changed.await;
            }
        };
        timeout(REACH_CEILING, connected)
            .await
            .assured("the dialler reaches the peer it was told about");
        let mut reached = BTreeSet::new();
        for connection in &transport.inner.connections {
            reached.insert(connection.value().peer_addr.ip());
        }
        reached
    }

    /// Why the dialler's dials failed so far, and how many did for each reason.
    fn failed_dials(&self) -> BTreeMap<String, u64> {
        let counters = self.dialler.transport.snapshot().counters;
        let mut failed = BTreeMap::<String, u64>::new();
        for class in counters.connection_failures {
            for reason in ConnectionFailureReason::iter() {
                let count = class[reason.index()];
                if count > 0 {
                    *failed.entry(reason.as_ref().to_string()).or_default() += count;
                }
            }
        }
        failed
    }

    async fn shutdown(self) {
        self.dialler.shutdown().await;
        self.peer.shutdown().await;
    }
}

/// A name server that stays silent until somebody answers for it, and where to ask it.
struct NameServer {
    socket: UdpSocket,
    address: SocketAddr,
}

impl NameServer {
    async fn silent() -> Self {
        let socket = UdpSocket::bind(SocketAddr::new(OTHER_IP, 0))
            .await
            .assured("the kernel has a free port");
        let address = socket.local_addr().assured("a bound socket has an address");
        Self { socket, address }
    }

    /// Says of every name that it does not exist.
    async fn deny_every_name(self) {
        let mut query = [0; 512];
        loop {
            nervix_primitives::task::consume_budget().await;
            let (length, asker) = self
                .socket
                .recv_from(&mut query)
                .await
                .assured("a loopback socket receives");
            self.socket
                .send_to(&no_such_name(&query[..length]), asker)
                .await
                .assured("a loopback socket sends");
        }
    }
}

/// The answer to `query` that its name does not exist: the query's header and question, without the
/// records that may follow them.
fn no_such_name(query: &[u8]) -> Vec<u8> {
    let (header, question) = query.split_at(12);
    let name = question
        .iter()
        .position(|byte| *byte == 0)
        .assured("the root label ends the name of a question");
    let mut answer = header.to_vec();
    // A response to a recursive query, with the code for a name that does not exist and no records.
    answer[2..4].copy_from_slice(&[0x81, 0x83]);
    answer[6..].fill(0);
    // The question's type and class follow its name.
    answer.extend_from_slice(&question[..name + 5]);
    answer
}

/// Ends every connection `listener` is given at once, until each slot has dialled it several times.
async fn end_several_dials(listener: &TcpListener) {
    let ended = async {
        for _ in 0..20 {
            nervix_primitives::task::consume_budget().await;
            let dialled = listener.accept().await;
            drop(dialled.assured("a bound listener accepts"));
        }
    };
    timeout(REACH_CEILING, ended)
        .await
        .assured("the slots go on dialling the listener");
}

/// A resolver that sends the peer's name to `ips`, in this order.
async fn peer_name_leads_to<const IPS: usize>(ips: [IpAddr; IPS]) -> PeerResolver {
    let mut hosts = String::new();
    for ip in ips {
        hosts.push_str(&format!("{ip} {PEER_HOST}\n"));
    }
    let never_asked = SocketAddr::new(OTHER_IP, 53);
    resolver_over(&hosts, never_asked).await
}

#[nervix_primitives::test]
async fn a_peer_whose_name_does_not_exist_is_reached_at_the_address_it_announced() {
    let name_server = NameServer::silent().await;
    let resolver = resolver_over("", name_server.address).await;
    nervix_primitives::task::spawn(name_server.deny_every_name());
    let fixture = Fixture::new(TransportOptions::default(), resolver).await;

    fixture.announce(PEER_IP);
    assert_eq!(fixture.reached().await, BTreeSet::from([PEER_IP]));
    assert_eq!(
        fixture.failed_dials().into_keys().collect::<Vec<_>>(),
        ["resolution"],
        "the dials by name still fail, and still say why"
    );
    fixture.shutdown().await;
}

#[nervix_primitives::test]
async fn a_silent_name_server_keeps_nobody_from_a_peer_that_announced_its_address() {
    let options = TransportOptions {
        connection_setup_timeout: Duration::from_secs(1),
        ..TransportOptions::default()
    };
    let name_server = NameServer::silent().await;
    let resolver = resolver_over("", name_server.address).await;
    let fixture = Fixture::new(options, resolver).await;

    fixture.announce(PEER_IP);
    assert_eq!(fixture.reached().await, BTreeSet::from([PEER_IP]));
    drop(name_server);
    fixture.shutdown().await;
}

#[nervix_primitives::test]
async fn a_peer_is_reached_although_its_name_still_leads_to_the_address_it_left() {
    let resolver = peer_name_leads_to([OTHER_IP]).await;
    let fixture = Fixture::new(TransportOptions::default(), resolver).await;

    fixture.announce(PEER_IP);
    assert_eq!(fixture.reached().await, BTreeSet::from([PEER_IP]));
    fixture.shutdown().await;
}

/// A dial by name ends at the first address where a server answers, whoever that is. So the peer's
/// own address, which the name gives too, is reached only because it was announced.
#[nervix_primitives::test]
async fn a_peer_is_reached_although_its_name_leads_to_another_server_first() {
    let resolver = peer_name_leads_to([OTHER_IP, PEER_IP]).await;
    let fixture = Fixture::new(TransportOptions::default(), resolver.clone()).await;
    let other = Node::bind(
        &fixture.authority,
        "node-c",
        "node-c.test",
        fixture.peer_at(OTHER_IP).addr,
        TransportOptions::default(),
        resolver,
    )
    .await;

    fixture.announce(PEER_IP);
    assert_eq!(
        fixture.reached().await,
        BTreeSet::from([PEER_IP]),
        "the other server is never taken for the peer"
    );
    other.shutdown().await;
    fixture.shutdown().await;
}

/// The address of a peer can be announced before the peer sets connections up there.
#[nervix_primitives::test]
async fn an_announced_address_is_dialled_until_the_peer_is_reached_there() {
    let resolver = peer_name_leads_to([OTHER_IP]).await;
    let fixture = Fixture::new(TransportOptions::default(), resolver.clone()).await;
    let announced = fixture.peer_at(EARLIER_IP).addr;
    let early = TcpListener::bind(announced)
        .await
        .assured("the port is free at the test's own loopback address");

    fixture.announce(EARLIER_IP);
    end_several_dials(&early).await;
    assert!(
        !fixture
            .dialler
            .transport
            .is_connected_to(&fixture.peer.name)
    );

    drop(early);
    let serving = Node::bind(
        &fixture.authority,
        "node-b",
        PEER_HOST,
        announced,
        TransportOptions::default(),
        resolver,
    )
    .await;
    assert_eq!(fixture.reached().await, BTreeSet::from([EARLIER_IP]));
    serving.shutdown().await;
    fixture.shutdown().await;
}

/// The address a peer announced last can belong to another server by now.
#[nervix_primitives::test]
async fn another_server_at_the_announced_address_is_never_taken_for_the_peer() {
    let resolver = peer_name_leads_to([EARLIER_IP]).await;
    let fixture = Fixture::new(TransportOptions::default(), resolver.clone()).await;
    let announced = fixture.peer_at(OTHER_IP).addr;
    let other = Node::bind(
        &fixture.authority,
        "node-c",
        "node-c.test",
        announced,
        TransportOptions::default(),
        resolver,
    )
    .await;
    let state = &fixture.dialler.transport.inner;
    let target = state.install_outbound_target(
        fixture.peer.name.clone(),
        fixture.peer_at(PEER_IP).endpoint(),
        OutboundDial::Advertised,
    );
    let slot = &target.slots(PoolClass::Management)[0];

    let mut attempt = DialAttempt::announced(announced);
    let Err(refusal) = state.connect(&slot.key, &mut attempt, &slot.cancel).await else {
        panic!("another server was taken for the peer");
    };
    let refusal = refusal.to_string();
    assert!(
        refusal.contains("certificate not valid for name"),
        "the certificate at the address names another server: {refusal}"
    );
    assert_eq!(attempt.into_dialled(), BTreeSet::from([announced]));
    other.shutdown().await;
    fixture.shutdown().await;
}

#[nervix_primitives::test]
async fn a_failed_attempt_names_every_address_it_tried() {
    let resolver = peer_name_leads_to([OTHER_IP, EARLIER_IP]).await;
    let fixture = Fixture::new(TransportOptions::default(), resolver).await;
    let state = &fixture.dialler.transport.inner;
    let target = state.install_outbound_target(
        fixture.peer.name.clone(),
        fixture.peer_at(PEER_IP).endpoint(),
        OutboundDial::Advertised,
    );
    let slot = &target.slots(PoolClass::Management)[0];

    let mut by_name = DialAttempt::registered();
    let refused = state.connect(&slot.key, &mut by_name, &slot.cancel).await;
    assert!(refused.is_err(), "nobody listens where the name leads");
    assert_eq!(
        by_name.into_dialled(),
        BTreeSet::from([
            fixture.peer_at(OTHER_IP).addr,
            fixture.peer_at(EARLIER_IP).addr
        ])
    );
    fixture.shutdown().await;
}

#[nervix_primitives::test]
async fn a_peer_its_name_leads_to_is_dialled_by_name_alone() {
    let resolver = peer_name_leads_to([PEER_IP]).await;
    let fixture = Fixture::new(TransportOptions::default(), resolver).await;

    fixture.announce(OTHER_IP);
    assert_eq!(fixture.reached().await, BTreeSet::from([PEER_IP]));
    assert_eq!(
        fixture.failed_dials(),
        BTreeMap::new(),
        "nobody listens at the announced address, so a dial to it would have failed"
    );
    fixture.shutdown().await;
}

#[nervix_primitives::test]
async fn a_member_that_is_not_live_is_dialled_by_name_alone() {
    let resolver = peer_name_leads_to([OTHER_IP]).await;
    let fixture = Fixture::new(TransportOptions::default(), resolver).await;
    let named = TcpListener::bind(fixture.peer_at(OTHER_IP).addr)
        .await
        .assured("the port is free at the test's own loopback address");

    fixture.peer_is_gone();
    fixture.announce(PEER_IP);
    // A slot that had dialled the announced address would have reached the peer there and dialled the
    // name no more.
    end_several_dials(&named).await;
    let transport = &fixture.dialler.transport;
    assert!(!transport.is_connected_to(&fixture.peer.name));

    fixture.peer_is_live();
    assert_eq!(fixture.reached().await, BTreeSet::from([PEER_IP]));
    fixture.shutdown().await;
}

#[nervix_primitives::test]
async fn a_moved_peer_is_reached_without_waiting_for_the_dial_to_its_earlier_address() {
    let options = TransportOptions {
        connection_setup_timeout: REACH_CEILING * 10,
        ..TransportOptions::default()
    };
    let resolver = peer_name_leads_to([OTHER_IP]).await;
    let fixture = Fixture::new(options, resolver).await;
    // Takes connections and never says anything, so a dial to it lasts as long as it may.
    let earlier = TcpListener::bind(fixture.peer_at(EARLIER_IP).addr)
        .await
        .assured("the port is free at the test's own loopback address");

    fixture.announce(EARLIER_IP);
    let dialled = timeout(REACH_CEILING, earlier.accept())
        .await
        .assured("the announced address is dialled")
        .assured("a bound listener accepts");
    fixture.announce(PEER_IP);
    assert_eq!(fixture.reached().await, BTreeSet::from([PEER_IP]));
    drop(dialled);
    fixture.shutdown().await;
}

#[test]
fn failures_at_one_address_lengthen_no_pause_at_another() {
    let options = TransportOptions {
        reconnect_jitter_permille: 0,
        ..TransportOptions::default()
    };
    let first = options.reconnect_backoff;
    let address = |ip| SocketAddr::new(ip, 47_395);
    let mut backoff = AnnouncedBackoff::new(&options);
    let mut pause_at = |ip| backoff.towards(address(ip)).next_pause(&options);
    assert_eq!(pause_at(EARLIER_IP), first);
    assert_eq!(pause_at(EARLIER_IP), first * 2);
    assert_eq!(pause_at(PEER_IP), first);
    assert_eq!(pause_at(PEER_IP), first * 2);
}

#[nervix_primitives::test]
async fn a_peer_reached_at_its_announced_address_is_reached_there_again_with_new_credentials() {
    let resolver = peer_name_leads_to([OTHER_IP]).await;
    let fixture = Fixture::new(TransportOptions::default(), resolver).await;
    let transport = &fixture.dialler.transport;
    fixture.announce(PEER_IP);
    assert_eq!(fixture.reached().await, BTreeSet::from([PEER_IP]));

    let credentials =
        fixture
            .authority
            .issue_for_host(CLUSTER, &fixture.dialler.name, DIALLER_HOST);
    transport
        .replace_tls(credentials)
        .await
        .assured("credentials of the same identity are accepted");
    assert!(
        !transport.is_connected_to(&fixture.peer.name),
        "new credentials set every connection up again"
    );
    assert_eq!(fixture.reached().await, BTreeSet::from([PEER_IP]));
    fixture.shutdown().await;
}
