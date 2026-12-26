//! The whole-node check of a node that returns after a hostname passed from one domain to another:
//! a client that asks it for every path over and over finds the routes of the domain that gave the
//! hostname up, then those of the domain that took it over, and nothing else.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The two domains that hand the hostname over, the client that asks the returning node,
//!   the order in which its answers may follow each other, and the faults the return runs through.
//! - **Depends on.** The whole-node fixture's hosts, faults, progress holds and client sessions.
//! - **Must not know.** How a node prepares, holds or switches a hostname.

use std::{io, time::Duration};

use http_body_util::{BodyExt as _, Full};
use hyper::{
    Request, StatusCode,
    body::Bytes,
    client::conn::http1::{self, SendRequest},
    header::HOST,
};
use hyper_util::rt::TokioIo;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::ModelKind;
use nervix_primitives::{
    net::TcpStream,
    sync::{CancellationToken, watch},
    task::{AbortOnDropHandle, consume_budget, spawn},
    time::{sleep, timeout},
};

use super::{
    Client, ClusterNodeName, ConfiguredFaultInjection, DnsResolver, DnsSettings, DomainName, Fault,
    FaultRequest, NODES, POLL, READY, SemanticTrace, command, commit, host_name, mpsc, ready,
    request, wait_for_node_recorded_lost,
};

/// The port on which every simulated node takes endpoint requests.
const ENDPOINT_PORT: u16 = 7443;
const HOSTNAME: &str = "shop.example.com";
/// How long the client waits before it asks for every path again: one tick of the simulated
/// network, so no answer that neither domain gives stays unseen for longer than one round.
const ROUND: Duration = Duration::from_millis(10);
/// How long the returning node waits behind the reports held from its peer, and the client asks it.
const HELD: Duration = Duration::from_secs(3);
/// How long the client goes on asking once the next owner answered.
const SETTLED: Duration = Duration::from_secs(5);

/// What the return of the node runs through.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum HandoverFault {
    /// Every node finishes its part of the revision before the other follower's progress reaches
    /// anyone, so the reports arrive in another order than they were made.
    LateProgress,
    /// Leadership moves to the other follower while the returning node waits for its progress. A
    /// leader passes its own progress on with its view of the cluster, so the wait ends there,
    /// although that follower's reports and replies are still held.
    LeaderChange,
}

/// Which of the two domains an answer comes from. The paths tell them apart: `/shared` changes from
/// a WebSocket endpoint to an HTTP endpoint, and each domain has one path the other lacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Owner {
    Orders,
    Billing,
}

impl Owner {
    /// The owner whose routes answer a plain POST to `path` with `status`. Every other status, a
    /// refusal of a route without a running intake first of all, belongs to neither.
    fn of(path: &str, status: StatusCode) -> Option<Self> {
        match (path, status) {
            ("/shared", StatusCode::UPGRADE_REQUIRED)
            | ("/given", StatusCode::ACCEPTED)
            | ("/claimed", StatusCode::NOT_FOUND) => Some(Self::Orders),
            ("/shared" | "/claimed", StatusCode::ACCEPTED) | ("/given", StatusCode::NOT_FOUND) => {
                Some(Self::Billing)
            }
            _ => None,
        }
    }
}

/// The definitions both domains share, with every unit on `node`.
fn definitions(node: &str) -> String {
    format!(
        "CREATE SCHEMA request ( tag I64 );
         CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
         CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
         CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
         CREATE PLACEMENT one_node DOMAIN WIDE REQUIRE NODES WHERE node.name = '{node}';
         CREATE VHOST edge {HOSTNAME};"
    )
}

/// An endpoint of `kind` on `path` and the ingestor that reads it.
fn endpoint(kind: &str, path: &str) -> String {
    format!(
        "CREATE {kind} ENDPOINT {path} ON edge PATH '/{path}';
         CREATE {kind} ENDPOINT INGESTOR {path}_intake FROM {path} MODE NO ACK
             ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
             TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;"
    )
}

/// Waits until the committed schedule of `domain`, read on `node`, runs none of its ingestors on
/// `away`, as the cluster has it once it moved the domain off a node it counts as lost.
async fn wait_for_ingestors_off(
    controls: &ConfiguredFaultInjection,
    node: &ClusterNodeName,
    domain: &str,
    away: &ClusterNodeName,
) -> io::Result<()> {
    let observer = controls.consensus_observer(node);
    let domain: DomainName = domain
        .parse()
        .assured("the handover domain names are valid");
    timeout(READY, async {
        loop {
            consume_budget().await;
            let inputs = observer.domain_planning_inputs(&domain).await;
            if let Some(scheduled) = inputs.scheduled() {
                let mut runs_away = false;
                for placed in scheduled.nodes() {
                    if placed.identity().kind == ModelKind::Ingestor
                        && placed.execution_nodes().contains(away)
                    {
                        runs_away = true;
                    }
                }
                if !runs_away {
                    return;
                }
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{domain} kept an ingestor on {away}")))
}

/// Runs `statements` in `domain` through `session`, as one transaction.
async fn change(session: &Client, domain: &str, statements: &str) -> io::Result<()> {
    session
        .set_domain(Some(
            domain
                .parse()
                .assured("the handover domain names are valid"),
        ))
        .await;
    command(session, "BEGIN;").await?;
    command(session, statements).await?;
    commit(session)
        .await
        .map_err(|error| io::Error::other(format!("the change of '{domain}': {error}")))
}

/// Which owner's answers the client found so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Progress {
    owner: Owner,
    /// How many answers in a row came from `owner`.
    answers: u64,
}

/// A client that asks one node for every path of the hostname in turn, round after round over one
/// connection, and fails on the first answer that no single switch explains.
struct Asking {
    progress: watch::Receiver<Progress>,
    ending: CancellationToken,
    task: AbortOnDropHandle<io::Result<()>>,
}

impl Asking {
    /// Starts asking `node`, which answers as `orders` still.
    async fn start(node: &str) -> io::Result<Self> {
        let mut client = EndpointClient::connect(node).await?;
        let (published, progress) = watch::channel(Progress {
            owner: Owner::Orders,
            answers: 0,
        });
        let ending = CancellationToken::new();
        let ended = ending.clone();
        let task = AbortOnDropHandle::new(spawn(async move {
            let mut found = *published.borrow();
            loop {
                for path in ["/shared", "/given", "/claimed"] {
                    consume_budget().await;
                    let status = client.status_of(path).await?;
                    let Some(owner) = Owner::of(path, status) else {
                        return Err(io::Error::other(format!(
                            "{path} answered {status}, as neither domain would, after {} answers \
                             of {:?}",
                            found.answers, found.owner
                        )));
                    };
                    if owner == found.owner {
                        found.answers = found
                            .answers
                            .checked_add(1)
                            .assured("one plan asks far fewer times than u64 counts");
                    } else if owner == Owner::Billing {
                        found = Progress { owner, answers: 1 };
                    } else {
                        return Err(io::Error::other(format!(
                            "{path} answered {status} for orders again, after {} answers of \
                             billing",
                            found.answers
                        )));
                    }
                    published.send_replace(found);
                }
                nervix_primitives::select! {
                    () = ended.cancelled() => return Ok(()),
                    () = sleep(ROUND) => {},
                }
            }
        }));
        Ok(Self {
            progress,
            ending,
            task,
        })
    }

    /// Goes on asking for `duration`, and requires `owner` to answer throughout.
    async fn finds_only(&mut self, owner: Owner, duration: Duration) -> io::Result<()> {
        let before = *self.progress.borrow_and_update();
        if before.owner != owner {
            return Err(io::Error::other(format!(
                "{:?} answers already, instead of {owner:?}",
                before.owner
            )));
        }
        if let Ok(ended) = timeout(duration, &mut self.task).await {
            ended.map_err(io::Error::other)??;
        }
        let after = *self.progress.borrow_and_update();
        if after.owner != owner || after.answers <= before.answers {
            return Err(io::Error::other(format!(
                "{owner:?} answered {} times, and then the client found {after:?}",
                before.answers
            )));
        }
        Ok(())
    }

    /// Goes on asking until `owner` answers.
    async fn finds(&mut self, owner: Owner) -> io::Result<()> {
        timeout(READY, async {
            loop {
                consume_budget().await;
                if self.progress.borrow_and_update().owner == owner {
                    return Ok(());
                }
                nervix_primitives::select! {
                    ended = &mut self.task => return ended.map_err(io::Error::other)?,
                    changed = self.progress.changed() => changed.map_err(io::Error::other)?,
                }
            }
        })
        .await
        .map_err(|_| io::Error::other(format!("{owner:?} never took the hostname over")))?
    }

    /// Stops asking, and waits until every request the client sent was answered.
    async fn finish(self) -> io::Result<()> {
        self.ending.cancel();
        timeout(READY, self.task)
            .await
            .map_err(|_| io::Error::other("the client's last requests were never answered"))?
            .map_err(io::Error::other)?
    }
}

/// One HTTP connection to the endpoint listener of a node.
struct EndpointClient {
    requests: SendRequest<Full<Bytes>>,
    /// Carries the requests and their answers until the client is dropped or the node closes the
    /// connection, which the next request reports.
    _connection: AbortOnDropHandle<hyper::Result<()>>,
}

impl EndpointClient {
    async fn connect(node: &str) -> io::Result<Self> {
        let resolver = DnsResolver::simulated(DnsSettings::default());
        let addresses = resolver
            .resolve(node, ENDPOINT_PORT, READY)
            .await
            .map_err(|report| io::Error::other(report.into_error()))?;
        let address = addresses
            .into_iter()
            .next()
            .assured("the registered simulated node has one address");
        let stream = TcpStream::connect(address).await?;
        let (requests, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(io::Error::other)?;
        Ok(Self {
            requests,
            _connection: AbortOnDropHandle::new(spawn(connection)),
        })
    }

    /// The status of one plain POST to `path`.
    async fn status_of(&mut self, path: &str) -> io::Result<StatusCode> {
        self.requests.ready().await.map_err(io::Error::other)?;
        let request = Request::post(path)
            .header(HOST, HOSTNAME)
            .body(Full::new(Bytes::from_static(br#"{"tag":1}"#)))
            .map_err(io::Error::other)?;
        let response = self
            .requests
            .send_request(request)
            .await
            .map_err(io::Error::other)?;
        let status = response.status();
        // The connection takes its next request once this answer was read to its end.
        response
            .into_body()
            .collect()
            .await
            .map_err(io::Error::other)?;
        Ok(status)
    }
}

pub(super) async fn hostname_handover_plan(
    trace: SemanticTrace,
    faults: mpsc::Sender<FaultRequest>,
    controls: ConfiguredFaultInjection,
    leader: ClusterNodeName,
    fault: HandoverFault,
) -> io::Result<()> {
    let leader_host = host_name(&leader)?;
    let mut followers = NODES.into_iter().filter(|name| *name != leader_host);
    let returning_host = followers.next().assured("three nodes leave two followers");
    let other_host = followers.next().assured("three nodes leave two followers");
    let other: ClusterNodeName = other_host.parse().assured("the follower is named");
    // The changes go through the follower that stays connected, so none of them depends on the node
    // that is cut off, and the same session serves on after leadership moved to that follower.
    let session = &ready(other_host).await?;
    for domain in ["handover_orders", "handover_billing"] {
        command(session, &format!("CREATE UNPACED DOMAIN {domain};")).await?;
    }
    // The relay of orders is on the node that is cut off, so it takes what that node accepts even
    // then. The relay of billing is on a node that stays, since a start waits for every unit to have
    // a live node.
    let mut orders = definitions(returning_host);
    orders.push_str(&endpoint("WEBSOCKETS", "shared"));
    orders.push_str(&endpoint("HTTP", "given"));
    change(session, "handover_orders", &orders).await?;
    command(session, "START;").await?;

    let mut asking = Asking::start(returning_host).await?;
    asking.finds_only(Owner::Orders, HELD).await?;
    request(&faults, Fault::Partition(returning_host)).await?;
    wait_for_node_recorded_lost(session, returning_host).await?;
    // The cluster then moves the ingestors of orders off the lost node. A transaction planned
    // before that would commit against other inputs than it was planned from, and be refused.
    let returning: ClusterNodeName = returning_host.parse().assured("the follower is named");
    wait_for_ingestors_off(&controls, &other, "handover_orders", &returning).await?;
    trace.record(
        "observer",
        format!("{returning_host} is cut off and recorded lost"),
    );
    change(
        session,
        "handover_orders",
        "DROP INGESTOR shared_intake; DROP INGESTOR given_intake; DROP ENDPOINT shared; DROP \
         ENDPOINT given; DROP VHOST edge;",
    )
    .await?;
    // A hostname belongs to one domain, so billing declares it only once the release has finished,
    // which it does without the node that is cut off.
    let mut billing = definitions(other_host);
    billing.push_str(&endpoint("HTTP", "shared"));
    billing.push_str(&endpoint("HTTP", "claimed"));
    change(session, "handover_billing", &billing).await?;
    command(session, "START;").await?;
    asking.finds_only(Owner::Orders, HELD).await?;
    trace.record(
        "observer",
        format!("orders released {HOSTNAME} and billing took it, unknown to {returning_host}"),
    );

    // Nobody learns how far the other follower is, so the returning node learns of both changes and
    // prepares them, and then waits for the whole cluster to have done so.
    controls.pause_application_progress_reports_from(other.clone());
    controls.pause_application_revision_responses_from(other.clone());
    request(&faults, Fault::Repair(returning_host)).await?;
    super::hold_progress(&controls, &other).await?;
    asking.finds_only(Owner::Orders, HELD).await?;
    trace.record(
        "observer",
        format!("{returning_host} returned and waits, and orders answers it still"),
    );
    if fault == HandoverFault::LeaderChange {
        controls.request_leadership_transfer(leader.clone(), other.clone());
        let leading = controls.consensus_observer(&other);
        timeout(READY, async {
            loop {
                consume_budget().await;
                if let Some(tenure) = leading.current_leader_tenure()
                    && tenure.leader_id() == &other
                {
                    return;
                }
                sleep(POLL).await;
            }
        })
        .await
        .map_err(|_| io::Error::other("leadership never moved to the other follower"))?;
        trace.record(
            "observer",
            format!("leadership moved to {other}, whose reports are still held"),
        );
        asking.finds(Owner::Billing).await?;
    }
    controls.release_application_progress_reports_from(&other);
    controls.release_application_revision_responses_from(&other);
    asking.finds(Owner::Billing).await?;
    asking.finds_only(Owner::Billing, SETTLED).await?;
    asking.finish().await?;
    trace.record(
        "observer",
        format!("{returning_host} handed {HOSTNAME} over to billing at once and for good"),
    );
    // An accepted record can still be on its way to the relay on the other node. Its delivery would
    // ask for the time on a host that no longer runs if the simulation ended under it, which fails
    // the run. A stop waits for every record that its domain took in.
    command(session, "STOP;").await?;
    Ok(())
}
