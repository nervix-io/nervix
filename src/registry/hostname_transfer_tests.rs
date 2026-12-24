use std::collections::{BTreeMap, BTreeSet};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClusterNodeName, ClusterSchedule, DomainConfig, DomainName, DomainNodeRef, DomainPace,
    DomainStartPoint, DomainState, DomainStatus, EndpointName, EntityLabels, IngestorName,
    ModelKind, ModelName, NodeRef, ParametrizerPartitionEpoch, PartitionEpochNumber,
    ResolvedParametrizerPartitions, ScheduledDomain,
};
use nonzero_ext::nonzero;

use super::{
    HeldHostname, HostnameTransferQuestion, HostnameTransfers, ServedHostnames, UnfinishedPass,
    UnfinishedPassQuestion,
};
use crate::registry::{
    ScheduleDelta,
    execution_revision::{
        CommittedRevision, ExecutionDelta, ExecutionRevision, InstalledSchedule,
        PlannedClusterRevision, PlannedDomainChange,
    },
    test_fixtures::{example_graph_models, named, unplaced_domain},
};

const SHOP: &str = "shop.example.com";
const DEPOT: &str = "depot.example.com";

/// The start version of every domain below, unless the revision starts it again.
const STARTED: u64 = 3;

/// What every domain below declares beside its own shape.
const BASE: &str = "
    CREATE SCHEMA rec ( k STRING, v I64 );
    CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
    CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
    CREATE RELAY received SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY packed SCHEMA rec UNPARAMETRIZED;
";

fn local() -> ClusterNodeName {
    named("node-1")
}

fn elsewhere() -> ClusterNodeName {
    named("node-2")
}

/// `name` with the shared declarations and `shape`, every unit of it on this node.
fn domain(name: &str, shape: &str) -> ScheduledDomain {
    let source = format!("CREATE UNPACED DOMAIN {name};{BASE}{shape}");
    let (domain, models) = example_graph_models(name, &source);
    let mut scheduled = unplaced_domain(domain, models);
    for (_, placement) in scheduled.placement.nodes_mut() {
        placement.place_every_unit(Some(local()), vec![local()]);
    }
    scheduled
}

/// The VHOST `vhost` on `hostnames`, with the endpoint `<vhost>_<path>` for each of `paths` and its
/// ingestor `<vhost>_<path>_in`, which delivers into `relay`.
fn edge(vhost: &str, hostnames: &[&str], paths: &[&str], relay: &str) -> String {
    let mut shape = format!("CREATE VHOST {vhost} {};", hostnames.join(", "));
    for path in paths {
        let endpoint = format!("{vhost}_{path}");
        shape.push_str(&format!(
            "CREATE HTTP ENDPOINT {endpoint} ON {vhost} PATH '/{path}';"
        ));
        shape.push_str(&ingestor(&format!("{endpoint}_in"), &endpoint, relay));
    }
    shape
}

/// The VHOST `vhost` on `hostname`, with the endpoint `<vhost>_idle` that no ingestor reads.
fn unread_edge(vhost: &str, hostname: &str) -> String {
    format!(
        "CREATE VHOST {vhost} {hostname}; CREATE HTTP ENDPOINT {vhost}_idle ON {vhost} PATH \
         '/idle';"
    )
}

fn ingestor(name: &str, endpoint: &str, relay: &str) -> String {
    format!(
        "CREATE HTTP ENDPOINT INGESTOR {name} FROM {endpoint} MODE NO ACK ON QUIESCE BUFFER MAX \
         SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec TO {relay} INHERIT ALL UNPARAMETRIZED \
         FLUSH IMMEDIATE;"
    )
}

/// The junction `name`, which carries the rows of `from` into `into`.
fn junction(name: &str, from: &str, into: &str) -> String {
    format!(
        "CREATE JUNCTION {name} FROM {from} UNPARAMETRIZED TO {into} INHERIT ALL FLUSH IMMEDIATE;"
    )
}

fn node(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(kind, named::<ModelName>(name))
}

fn domains(names: &[&str]) -> BTreeSet<DomainName> {
    names.iter().map(|name| named(name)).collect()
}

fn ingestors(domain: &str, names: &[&str]) -> BTreeSet<DomainNodeRef> {
    let mut ingestors = BTreeSet::new();
    for name in names {
        ingestors.insert(DomainNodeRef::node_in(
            named(domain),
            ModelKind::Ingestor,
            named::<IngestorName>(name),
        ));
    }
    ingestors
}

fn endpoints(names: &[&str]) -> BTreeSet<EndpointName> {
    names.iter().map(|name| named(name)).collect()
}

fn state(domain: &DomainName, status: DomainStatus, start_version: u64) -> DomainState {
    DomainState {
        id: domain.clone(),
        config: DomainConfig {
            pace: DomainPace::Unpaced,
        },
        labels: EntityLabels::default(),
        status,
        start_version,
        last_start: DomainStartPoint::Resume,
        clock: None,
        stop: None,
    }
}

/// A node that runs some domains and takes a revision of them.
#[derive(Clone, Default)]
struct Node {
    installed: BTreeMap<DomainName, ScheduledDomain>,
    desired: BTreeMap<DomainName, ScheduledDomain>,
    /// The state the revision commits for each domain.
    states: BTreeMap<DomainName, DomainState>,
    /// The domains whose graph runs on the node, with the start it runs since.
    running: BTreeMap<DomainName, u64>,
}

impl Node {
    /// A domain that runs `installed` here, which the revision keeps running as `desired`.
    fn runs(mut self, installed: ScheduledDomain, desired: ScheduledDomain) -> Self {
        let name = installed.domain().clone();
        self.running.insert(name.clone(), STARTED);
        self.states
            .insert(name.clone(), state(&name, DomainStatus::Running, STARTED));
        self.installed.insert(name.clone(), installed);
        self.desired.insert(name, desired);
        self
    }

    /// A domain that is stopped here, which the revision starts.
    fn starts(mut self, schedule: ScheduledDomain) -> Self {
        let name = schedule.domain().clone();
        self.states
            .insert(name.clone(), state(&name, DomainStatus::Running, STARTED));
        self.installed.insert(name.clone(), schedule.clone());
        self.desired.insert(name, schedule);
        self
    }

    /// The state the revision commits for `domain` instead.
    fn commits(mut self, domain: &str, status: DomainStatus, start_version: u64) -> Self {
        let domain = named::<DomainName>(domain);
        let committed = state(&domain, status, start_version);
        self.states.insert(domain, committed);
        self
    }

    /// What the node serves: every ingestor of a running domain answers each hostname its endpoint
    /// is reached under.
    fn served(&self) -> ServedHostnames {
        let mut served = ServedHostnames {
            ingestors: BTreeMap::new(),
            running: self.running.clone(),
        };
        for domain in self.running.keys() {
            let Some(installed) = self.installed.get(domain) else {
                continue;
            };
            let revision = ExecutionRevision::from_scheduled(installed)
                .assured("the installed schedules have complete plans");
            for plan in revision.entrypoints.ingestors() {
                let endpoint = plan
                    .endpoint()
                    .assured("every ingestor of these domains reads an endpoint");
                for hostname in &revision.activation.endpoints[endpoint].hostnames {
                    served
                        .ingestors
                        .entry(hostname.clone())
                        .or_default()
                        .insert(DomainNodeRef::node_in(
                            domain.clone(),
                            ModelKind::Ingestor,
                            &plan.ingestor.name,
                        ));
                }
            }
        }
        served
    }

    fn desired(&self) -> ClusterSchedule {
        self.desired.values().cloned().collect()
    }

    fn decide(&self) -> HostnameTransfers {
        self.decide_serving(&self.served())
    }

    /// What the node records once it runs every installed schedule.
    fn recorded(&self) -> InstalledSchedule {
        let schedule = self
            .installed
            .values()
            .cloned()
            .collect::<ClusterSchedule>();
        let planned = PlannedClusterRevision::of(&schedule)
            .assured("the schedules of these domains have complete plans");
        let mut installed = InstalledSchedule::default();
        installed.record_attempt(&planned, &schedule, &running(&planned));
        installed
    }

    /// The plan of the revision on the node, with the hostnames it holds.
    fn plan(&self) -> PlannedClusterRevision {
        self.recorded()
            .plan(
                &local(),
                CommittedRevision {
                    runtime_revision: None,
                    schedule: &self.desired(),
                    domains: &self.states,
                },
                &self.served(),
            )
            .assured("the revisions of these domains have complete plans")
    }

    /// What stays as it is when a pass of `plan` leaves the domains `behind` on what they ran.
    fn unfinished(&self, plan: &PlannedClusterRevision, behind: &[&str]) -> UnfinishedPass {
        let mut statuses = BTreeMap::new();
        for (domain, state) in &self.states {
            statuses.insert(domain.clone(), state.status.clone());
        }
        let mut published = BTreeMap::<String, BTreeSet<DomainName>>::new();
        for domain in self.running.keys() {
            let revision = ExecutionRevision::from_scheduled(&self.installed[domain])
                .assured("the installed schedules have complete plans");
            for endpoint in revision.activation.endpoints.values() {
                for hostname in &endpoint.hostnames {
                    published
                        .entry(hostname.clone())
                        .or_default()
                        .insert(domain.clone());
                }
            }
        }
        UnfinishedPassQuestion {
            plan,
            statuses: &statuses,
            published: &published,
            behind: domains(behind),
        }
        .decide()
    }

    fn decide_serving(&self, served: &ServedHostnames) -> HostnameTransfers {
        let desired = self.desired();
        let planned = PlannedClusterRevision::of(&desired)
            .assured("the revisions of these domains have complete plans");
        HostnameTransferQuestion {
            node: &local(),
            served,
            installed: &self.recorded(),
            desired: &desired,
            domains: &self.states,
            revisions: &planned.domains,
        }
        .decide()
    }
}

/// `orders` gives shop.example.com up while `orders_shape` stays, and `billing` starts with it.
fn handover(installed: &str, desired: &str) -> Node {
    let served = edge("edge", &[SHOP], &["given"], "received");
    Node::default()
        .runs(
            domain("orders", &format!("{installed}{served}")),
            domain("orders", desired),
        )
        .starts(domain(
            "billing",
            &edge("edge", &[SHOP], &["claimed"], "received"),
        ))
}

fn held_hostnames(transfers: &HostnameTransfers) -> Vec<&str> {
    transfers.hostnames.keys().map(String::as_str).collect()
}

#[test]
fn the_previous_owner_keeps_a_hostname_that_another_domain_takes_over_in_the_same_revision() {
    for (giver, taker) in [("orders", "billing"), ("catalog", "parcels")] {
        let previous = domain(
            giver,
            &edge("edge", &[SHOP], &["shared", "given"], "received"),
        );
        let node = Node::default()
            .runs(previous.clone(), domain(giver, ""))
            .starts(domain(
                taker,
                &edge("edge", &[SHOP], &["shared", "claimed"], "received"),
            ));

        let transfers = node.decide();

        assert_eq!(
            transfers.hostnames,
            BTreeMap::from([(
                SHOP.to_owned(),
                HeldHostname {
                    parties: domains(&[giver, taker]),
                    serving: ingestors(giver, &["edge_shared_in", "edge_given_in"]),
                    awaited: ingestors(taker, &["edge_shared_in", "edge_claimed_in"]),
                }
            )])
        );
        assert_eq!(
            transfers.givers.keys().cloned().collect::<BTreeSet<_>>(),
            domains(&[giver])
        );
        let held = &transfers.givers[&named::<DomainName>(giver)];
        assert_eq!(
            held.revision.released_ingestors,
            ingestors(giver, &["edge_shared_in", "edge_given_in"])
        );
        assert_eq!(
            held.released_endpoints,
            endpoints(&["edge_shared", "edge_given"])
        );
        assert_eq!(
            held.schedule, previous,
            "the revision dropped only what the hostname needs, so nothing of {giver} ends yet"
        );
    }
}

#[test]
fn a_hostname_that_only_loses_an_owner_or_only_gains_one_follows_the_revision() {
    let served = edge("edge", &[SHOP], &["given"], "received");
    let released = Node::default().runs(domain("orders", &served), domain("orders", ""));
    let claimed = Node::default().starts(domain("billing", &served));
    // Both owners keep the hostname, so nothing passes between them.
    let shared = Node::default()
        .runs(domain("orders", &served), domain("orders", &served))
        .runs(domain("billing", &served), domain("billing", &served));

    for node in [released, claimed, shared] {
        let transfers = node.decide();
        assert!(transfers.hostnames.is_empty());
        assert!(transfers.givers.is_empty());
    }
}

#[test]
fn a_domain_that_the_revision_does_not_leave_running_gives_its_hostnames_up_at_once() {
    let node = handover("", "");
    assert_eq!(held_hostnames(&node.decide()), [SHOP]);

    for (status, start_version) in [
        (DomainStatus::Paused, STARTED),
        (DomainStatus::Stopping, STARTED),
        (DomainStatus::Stopped, STARTED),
        // The domain was stopped and started again, so the graph that runs here is another run's.
        (DomainStatus::Running, STARTED + 1),
    ] {
        let transfers = node
            .clone()
            .commits("orders", status.clone(), start_version)
            .decide();
        assert!(
            transfers.hostnames.is_empty() && transfers.givers.is_empty(),
            "{status:?} since start {start_version}"
        );
    }

    let mut dropped = node.clone();
    dropped.desired.remove(&named::<DomainName>("orders"));
    assert!(
        dropped.decide().hostnames.is_empty(),
        "a domain that lost its last Model has no schedule to go on with"
    );
}

#[test]
fn a_domain_that_claims_a_hostname_without_running_takes_nothing_over() {
    let node = handover("", "");
    for status in [DomainStatus::Stopping, DomainStatus::Stopped] {
        let transfers = node.clone().commits("billing", status, STARTED).decide();
        assert!(transfers.hostnames.is_empty());
    }
    // A paused domain runs again, and answers from then on.
    let paused = node.commits("billing", DomainStatus::Paused, STARTED);
    assert_eq!(held_hostnames(&paused.decide()), [SHOP]);
}

#[test]
fn a_claiming_ingestor_the_revision_places_on_no_node_yet_is_waited_for() {
    let mut node = handover("", "");
    let claimant = node
        .desired
        .get_mut(&named::<DomainName>("billing"))
        .assured("the revision holds the claiming domain");
    claimant
        .placement
        .of_mut(&node_of_ingestor("edge_claimed_in"))
        .assured("the ingestor has one unit")
        .place_every_unit(None, Vec::new());

    let transfers = node.decide();

    assert_eq!(
        transfers.hostnames[SHOP].awaited,
        ingestors("billing", &["edge_claimed_in"])
    );
}

fn node_of_ingestor(name: &str) -> NodeRef {
    node(ModelKind::Ingestor, name)
}

#[test]
fn a_unit_behind_the_ingestor_that_the_revision_places_nowhere_goes_on_here() {
    let shape = junction("pack", "received", "packed");
    let mut node = handover(&shape, &shape);
    let orders = named::<DomainName>("orders");
    let desired = node
        .desired
        .get_mut(&orders)
        .assured("the revision holds the domain");
    for (_, placement) in desired.placement.nodes_mut() {
        placement.place_every_unit(None, Vec::new());
    }

    let transfers = node.decide();

    let held = &transfers.givers[&orders];
    for behind in [
        self::node(ModelKind::Relay, "received"),
        self::node(ModelKind::Junction, "pack"),
        self::node(ModelKind::Relay, "packed"),
    ] {
        let unit = held.schedule.placement.of(&behind).single_unit().clone();
        assert_eq!(unit.primary_node, Some(local()), "{behind:?}");
        assert_eq!(unit.assigned_nodes, vec![local()], "{behind:?}");
    }
    assert_eq!(
        held.schedule, node.installed[&orders],
        "everything the domain ran is behind its ingestor, so it goes on as it is"
    );
}

#[test]
fn a_relay_whose_state_a_node_behind_the_ingestor_reads_goes_on_here() {
    let shape = "
        CREATE RELAY known SCHEMA rec UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE JUNCTION pack FROM received UNPARAMETRIZED
            USING MATERIALIZED STATE known REQUIRED SKIP
            TO packed INHERIT ALL FLUSH IMMEDIATE;
    ";
    let mut node = handover(shape, shape);
    let orders = named::<DomainName>("orders");
    let known = self::node(ModelKind::Relay, "known");
    node.desired
        .get_mut(&orders)
        .assured("the revision holds the domain")
        .placement
        .of_mut(&known)
        .assured("the relay has one unit")
        .place_every_unit(None, Vec::new());

    let transfers = node.decide();

    let held = &transfers.givers[&orders];
    let unit = held.schedule.placement.of(&known).single_unit().clone();
    assert_eq!(unit.primary_node, Some(local()));
    assert_eq!(unit.assigned_nodes, vec![local()]);
}

#[test]
fn a_unit_that_nothing_behind_the_ingestor_needs_follows_the_revision() {
    let shape = "CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;";
    let mut node = handover(shape, shape);
    let orders = named::<DomainName>("orders");
    let aside = self::node(ModelKind::Relay, "aside");
    let desired = node
        .desired
        .get_mut(&orders)
        .assured("the revision holds the domain");
    desired
        .placement
        .of_mut(&aside)
        .assured("the relay has one unit")
        .place_every_unit(None, Vec::new());

    let transfers = node.decide();

    let held = &transfers.givers[&orders];
    assert!(
        held.schedule
            .placement
            .of(&aside)
            .single_unit()
            .nodes()
            .is_empty()
    );
}

#[test]
fn a_unit_the_revision_moves_runs_where_the_revision_places_it() {
    let mut node = handover("", "");
    let orders = named::<DomainName>("orders");
    let received = self::node(ModelKind::Relay, "received");
    node.desired
        .get_mut(&orders)
        .assured("the revision holds the domain")
        .placement
        .of_mut(&received)
        .assured("the relay has one unit")
        .place_every_unit(Some(elsewhere()), vec![elsewhere()]);

    let transfers = node.decide();

    let held = &transfers.givers[&orders];
    assert_eq!(
        held.schedule
            .placement
            .of(&received)
            .single_unit()
            .primary_node,
        Some(elsewhere())
    );
}

#[test]
fn a_unit_behind_the_ingestor_that_ends_on_another_node_ends_the_hold() {
    let mut node = handover("", "");
    let orders = named::<DomainName>("orders");
    let received = self::node(ModelKind::Relay, "received");
    node.installed
        .get_mut(&orders)
        .assured("the node runs the domain")
        .placement
        .of_mut(&received)
        .assured("the relay has one unit")
        .place_every_unit(Some(elsewhere()), vec![elsewhere()]);
    node.desired
        .get_mut(&orders)
        .assured("the revision holds the domain")
        .placement
        .of_mut(&received)
        .assured("the relay has one unit")
        .place_every_unit(None, Vec::new());

    assert!(node.decide().hostnames.is_empty());
}

#[test]
fn a_giver_that_loses_part_of_the_graph_behind_its_ingestor_gives_the_hostname_up_at_once() {
    let pack = junction("pack", "received", "packed");
    let ship = "CREATE RELAY shipped SCHEMA rec UNPARAMETRIZED;";
    let onward = format!("{ship}{}", junction("ship", "packed", "shipped"));

    // The node that reads what the ingestor writes is dropped, or one further on.
    assert!(handover(&pack, "").decide().hostnames.is_empty());
    assert!(
        handover(&format!("{pack}{onward}"), &pack)
            .decide()
            .hostnames
            .is_empty()
    );
    // The node stays but reads another relay, so rows on their way to it would go nowhere.
    let rewired = junction("pack", "aside", "packed");
    let aside = "CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;";
    assert!(
        handover(&format!("{aside}{pack}"), &format!("{aside}{rewired}"))
            .decide()
            .hostnames
            .is_empty()
    );
}

#[test]
fn a_giver_that_loses_the_relay_its_ingestor_writes_gives_the_hostname_up_at_once() {
    let intake = "CREATE RELAY intake SCHEMA rec UNPARAMETRIZED;";
    let served = edge("edge", &[SHOP], &["given"], "intake");
    let node = Node::default()
        .runs(
            domain("orders", &format!("{intake}{served}")),
            domain("orders", ""),
        )
        .starts(domain(
            "billing",
            &edge("edge", &[SHOP], &["claimed"], "received"),
        ));

    assert!(node.decide().hostnames.is_empty());
}

#[test]
fn what_the_revision_drops_elsewhere_in_the_domain_does_not_end_the_hold() {
    let aside = format!(
        "CREATE RELAY aside SCHEMA rec UNPARAMETRIZED; CREATE RELAY sorted SCHEMA rec \
         UNPARAMETRIZED;{}",
        junction("sort", "aside", "sorted")
    );

    let transfers = handover(&aside, "").decide();

    assert_eq!(held_hostnames(&transfers), [SHOP]);
    let held = &transfers.givers[&named::<DomainName>("orders")];
    for dropped in [
        node(ModelKind::Relay, "aside"),
        node(ModelKind::Relay, "sorted"),
        node(ModelKind::Junction, "sort"),
    ] {
        assert!(
            !held.schedule.schedule.nodes.contains_key(&dropped),
            "{dropped:?} is not behind the ingestor, so the revision drops it now"
        );
    }
    assert!(
        held.schedule
            .schedule
            .nodes
            .contains_key(&node_of_ingestor("edge_given_in"))
    );
}

#[test]
fn a_giver_whose_other_changes_rebuild_it_gives_the_hostname_up_at_once() {
    // A domain that gains a node of its graph is rebuilt, which would end its ingestors.
    let gained = junction("pack", "received", "packed");
    assert!(handover("", &gained).decide().hostnames.is_empty());

    // So is one whose VHOST stays under other hostnames.
    let node = Node::default()
        .runs(
            domain(
                "orders",
                &edge("edge", &[SHOP, "alias.example.com"], &["given"], "received"),
            ),
            domain(
                "orders",
                &edge("edge", &["alias.example.com"], &["given"], "received"),
            ),
        )
        .starts(domain(
            "billing",
            &edge("edge", &[SHOP], &["claimed"], "received"),
        ));
    assert!(node.decide().hostnames.is_empty());
}

#[test]
fn domains_that_swap_hostnames_or_pass_them_along_hold_only_what_no_rebuild_ends() {
    let shop = edge("edge", &[SHOP], &["in"], "received");
    let depot = edge("yard", &[DEPOT], &["in"], "received");
    let swapped = Node::default()
        .runs(domain("orders", &shop), domain("orders", &depot))
        .runs(domain("billing", &depot), domain("billing", &shop));
    assert!(
        swapped.decide().hostnames.is_empty(),
        "each domain gains an ingestor, which rebuilds it"
    );

    // Billing takes shop from orders and gives depot to catalog. It is rebuilt for shop, so depot
    // passes at once, while orders only gives and can go on.
    let chained = Node::default()
        .runs(domain("orders", &shop), domain("orders", ""))
        .runs(domain("billing", &depot), domain("billing", &shop))
        .starts(domain("catalog", &depot));
    let transfers = chained.decide();
    assert_eq!(held_hostnames(&transfers), [SHOP]);
    assert_eq!(
        transfers.givers.keys().cloned().collect::<BTreeSet<_>>(),
        domains(&["orders"])
    );
}

#[test]
fn a_giver_holds_each_hostname_it_can_and_gives_up_the_others() {
    let shop = edge("edge", &[SHOP], &["given"], "received");
    let depot = edge("yard", &[DEPOT], &["given"], "stored");
    let stored = "CREATE RELAY stored SCHEMA rec UNPARAMETRIZED;";
    let pack = junction("pack", "stored", "packed");
    let node = Node::default()
        .runs(
            domain("orders", &format!("{stored}{pack}{shop}{depot}")),
            // The junction that takes what depot delivers is gone.
            domain("orders", stored),
        )
        .starts(domain(
            "billing",
            &edge("edge", &[SHOP, DEPOT], &["claimed"], "received"),
        ));

    let transfers = node.decide();

    assert_eq!(held_hostnames(&transfers), [SHOP]);
    let held = &transfers.givers[&named::<DomainName>("orders")];
    assert_eq!(
        held.revision.released_ingestors,
        ingestors("orders", &["edge_given_in"]),
        "the ingestor of the hostname that cannot be held ends with the revision"
    );
}

#[test]
fn an_alias_that_nobody_claims_goes_with_the_revision() {
    let alias = "shop-alias.example.com";
    let node = Node::default()
        .runs(
            domain(
                "orders",
                &edge("edge", &[SHOP, alias], &["given"], "received"),
            ),
            domain("orders", ""),
        )
        .starts(domain(
            "billing",
            &edge("edge", &[SHOP], &["claimed"], "received"),
        ));

    assert_eq!(held_hostnames(&node.decide()), [SHOP]);
}

#[test]
fn a_domain_that_stays_on_a_shared_hostname_is_no_party_to_its_transfer() {
    let other = edge("edge", &[SHOP], &["other"], "received");
    let node = handover("", "").runs(domain("catalog", &other), domain("catalog", &other));

    let transfers = node.decide();

    let held = &transfers.hostnames[SHOP];
    assert_eq!(held.parties, domains(&["orders", "billing"]));
    let mut serving = ingestors("orders", &["edge_given_in"]);
    serving.extend(ingestors("catalog", &["edge_other_in"]));
    assert_eq!(held.serving, serving);
    assert_eq!(held.awaited, ingestors("billing", &["edge_claimed_in"]));
}

#[test]
fn a_claimant_that_already_answers_the_hostname_is_waited_for_with_all_its_ingestors() {
    let claimed = edge("edge", &[SHOP], &["claimed"], "received");
    let more = edge("edge", &[SHOP], &["claimed", "given"], "received");
    let node = Node::default()
        .runs(
            domain("orders", &edge("edge", &[SHOP], &["given"], "received")),
            domain("orders", ""),
        )
        .runs(domain("billing", &claimed), domain("billing", &more));

    let transfers = node.decide();

    let held = &transfers.hostnames[SHOP];
    assert_eq!(held.parties, domains(&["orders", "billing"]));
    assert_eq!(
        held.awaited,
        ingestors("billing", &["edge_claimed_in", "edge_given_in"]),
        "the claimant is rebuilt for the ingestor it gains, so both start again"
    );
}

#[test]
fn an_ingestor_that_stays_but_leaves_the_hostname_gives_it_up_at_once() {
    let endpoints = "CREATE VHOST edge shop.example.com; CREATE VHOST yard depot.example.com; \
                     CREATE HTTP ENDPOINT at_shop ON edge PATH '/in'; CREATE HTTP ENDPOINT \
                     at_depot ON yard PATH '/in';";
    let node = Node::default()
        .runs(
            domain(
                "orders",
                &format!("{endpoints}{}", ingestor("intake", "at_shop", "received")),
            ),
            domain(
                "orders",
                &format!("{endpoints}{}", ingestor("intake", "at_depot", "received")),
            ),
        )
        .starts(domain(
            "billing",
            &edge("edge", &[SHOP], &["claimed"], "received"),
        ));

    assert!(
        node.decide().hostnames.is_empty(),
        "the revision needs the ingestor on another hostname"
    );
}

#[test]
fn a_repartition_of_the_relay_the_ingestor_writes_gives_the_hostname_up_at_once() {
    let keyed = "CREATE SCHEMA rec_key ( k STRING ); CREATE PARAMETRIZER by_k SCHEMA rec_key TTL \
                 5m PARTITIONS 2 MAX BRANCHES 16 EVICT LRU; CREATE RELAY keyed SCHEMA rec \
                 PARAMETRIZED BY by_k;";
    let intake = "CREATE VHOST edge shop.example.com; CREATE HTTP ENDPOINT at_shop ON edge PATH \
                  '/in'; CREATE HTTP ENDPOINT INGESTOR intake FROM at_shop MODE NO ACK ON QUIESCE \
                  BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec TO keyed INHERIT \
                  ALL PARAMETRIZED BY by_k SET k = message.k FLUSH IMMEDIATE;";
    let in_epoch = |schedule: ScheduledDomain, number: PartitionEpochNumber, count| {
        schedule.with_partition_epochs(BTreeMap::from([(
            named("by_k"),
            ParametrizerPartitionEpoch {
                number,
                partitions: ResolvedParametrizerPartitions::Direct(count),
                transition: None,
            },
        )]))
    };
    let first = PartitionEpochNumber::FIRST;
    let claimant = || domain("billing", &edge("edge", &[SHOP], &["claimed"], "received"));
    let installed = in_epoch(
        domain("orders", &format!("{keyed}{intake}")),
        first,
        nonzero!(2u16),
    );

    let unchanged = in_epoch(domain("orders", keyed), first, nonzero!(2u16));
    let kept = Node::default()
        .runs(installed.clone(), unchanged)
        .starts(claimant());
    assert_eq!(held_hostnames(&kept.decide()), [SHOP]);

    let recounted = in_epoch(domain("orders", keyed), first.next(), nonzero!(4u16));
    let repartitioned = Node::default()
        .runs(installed, recounted)
        .starts(claimant());
    assert!(repartitioned.decide().hostnames.is_empty());
}

#[test]
fn a_second_plan_of_the_revision_leaves_the_giver_as_the_first_one_left_it() {
    let shape = junction("pack", "received", "packed");
    let mut node = handover(&shape, &shape);
    let orders = named::<DomainName>("orders");
    // Nothing may run the units of the domain yet, as in a revision planned while this node counted
    // as lost.
    for (_, placement) in node
        .desired
        .get_mut(&orders)
        .assured("the revision holds the domain")
        .placement
        .nodes_mut()
    {
        placement.place_every_unit(None, Vec::new());
    }
    let served = node.served();
    let first = node.decide_serving(&served);

    node.installed
        .insert(orders.clone(), first.givers[&orders].schedule.clone());
    let second = node.decide_serving(&served);

    assert_eq!(second.hostnames, first.hostnames);
    let (first, second) = (&first.givers[&orders], &second.givers[&orders]);
    assert_eq!(second.schedule, first.schedule);
    assert_eq!(
        second.revision.source_digest, first.revision.source_digest,
        "the execution that runs the held schedule takes no change"
    );
    assert_eq!(
        second.revision.released_ingestors,
        first.revision.released_ingestors
    );
    assert_eq!(second.released_endpoints, first.released_endpoints);
}

#[test]
fn a_switched_hostname_leaves_its_previous_owner_only_the_rest_of_the_revision() {
    let mut node = handover("", "");
    let orders = named::<DomainName>("orders");
    let first = node.decide();
    let held = first.givers[&orders].schedule.clone();
    node.installed.insert(orders.clone(), held.clone());
    // The node switched the hostname, so only the claimant answers it.
    let served = ServedHostnames {
        ingestors: BTreeMap::from([(SHOP.to_owned(), ingestors("billing", &["edge_claimed_in"]))]),
        running: BTreeMap::from([
            (orders.clone(), STARTED),
            (named::<DomainName>("billing"), STARTED),
        ]),
    };

    let transfers = node.decide_serving(&served);

    assert!(transfers.hostnames.is_empty() && transfers.givers.is_empty());
    assert_eq!(
        ScheduleDelta::between(Some(&held), node.desired.get(&orders)),
        ScheduleDelta::Dynamic(Vec::new()),
        "ending the released ingestors is all that is left"
    );
}

/// What the runtime runs once it applied all of `planned`.
fn running(planned: &PlannedClusterRevision) -> BTreeMap<DomainName, [u8; 32]> {
    let mut running = BTreeMap::new();
    for (domain, change) in &planned.domains {
        running.insert(domain.clone(), change.revision.source_digest);
    }
    running
}

fn change_of<'plan>(
    planned: &'plan PlannedClusterRevision,
    domain: &str,
) -> &'plan PlannedDomainChange {
    planned
        .domains
        .get(&named::<DomainName>(domain))
        .assured("every plan of these tests holds both domains")
}

/// The passes of one revision, planned from what the previous pass left running: the first leaves
/// the giver on what the hostname needs, a repeated one changes nothing, and the one after the
/// switch takes the giver to the committed revision.
#[test]
fn a_revision_that_holds_a_hostname_completes_after_the_switch() {
    let node = handover("", "");
    let desired = node.desired();
    let committed = |schedule| CommittedRevision {
        runtime_revision: Some(7),
        schedule,
        domains: &node.states,
    };
    let mut installed = node.recorded();

    let prepared = installed
        .plan(&local(), committed(&desired), &node.served())
        .assured("the schedules have complete plans");
    assert_eq!(held_hostnames(&prepared.transfers), [SHOP]);
    let giver = change_of(&prepared, "orders");
    assert!(
        matches!(&giver.delta, ExecutionDelta::Dynamic(updates) if updates.is_empty()),
        "the giver takes the revision in place and keeps its ingestor"
    );
    assert_eq!(
        giver.revision.runtime_revision,
        Some(7),
        "the giver's relays have the owners of the committed revision, so its plan names it"
    );
    installed.record_attempt(&prepared, &desired, &running(&prepared));

    let repeated = installed
        .plan(&local(), committed(&desired), &node.served())
        .assured("the schedules have complete plans");
    assert_eq!(repeated.transfers.hostnames, prepared.transfers.hostnames);
    for domain in ["orders", "billing"] {
        assert!(
            matches!(
                change_of(&repeated, domain).delta,
                ExecutionDelta::Unchanged
            ),
            "{domain} already runs what the revision gives it for now"
        );
    }

    // The hostname switched to the claimant, which runs now.
    let mut switched = node.clone();
    switched
        .running
        .insert(named::<DomainName>("billing"), STARTED);
    let served = ServedHostnames {
        ingestors: BTreeMap::from([(SHOP.to_owned(), ingestors("billing", &["edge_claimed_in"]))]),
        running: switched.running,
    };
    let completing = installed
        .plan(&local(), committed(&desired), &served)
        .assured("the schedules have complete plans");
    assert!(completing.transfers.hostnames.is_empty());
    let giver = change_of(&completing, "orders");
    assert!(
        matches!(&giver.delta, ExecutionDelta::Dynamic(updates) if updates.is_empty()),
        "only the drop of the ingestor is left"
    );
    let committed_revision = ExecutionRevision::from_scheduled(
        node.desired
            .get(&named::<DomainName>("orders"))
            .assured("the revision holds the giver"),
    )
    .assured("the committed schedule has a complete plan");
    assert_eq!(
        giver.revision.source_digest,
        committed_revision.source_digest
    );
    installed.record_attempt(&completing, &desired, &running(&completing));

    let settled = installed
        .plan(&local(), committed(&desired), &served)
        .assured("the schedules have complete plans");
    assert!(matches!(
        change_of(&settled, "orders").delta,
        ExecutionDelta::Unchanged
    ));
}

/// A giver that gets its hostname back before it passed on runs the same schedule all along, while
/// the committed Models its units are owned under change twice.
#[test]
fn a_giver_that_gets_its_hostname_back_takes_the_revision_in_place() {
    let node = handover("", "");
    let committed = |schedule| CommittedRevision {
        runtime_revision: None,
        schedule,
        domains: &node.states,
    };
    let mut installed = node.recorded();
    let released = node.desired();
    let holding = installed
        .plan(&local(), committed(&released), &node.served())
        .assured("the schedules have complete plans");
    assert_eq!(held_hostnames(&holding.transfers), [SHOP]);
    installed.record_attempt(&holding, &released, &running(&holding));

    let returned = ClusterSchedule::from_iter([
        node.installed[&named::<DomainName>("orders")].clone(),
        domain("billing", ""),
    ]);
    let returning = installed
        .plan(&local(), committed(&returned), &node.served())
        .assured("the schedules have complete plans");

    assert!(returning.transfers.hostnames.is_empty());
    let giver = change_of(&returning, "orders");
    assert_eq!(
        giver.predecessor_digest,
        Some(change_of(&holding, "orders").revision.source_digest)
    );
    assert!(
        matches!(&giver.delta, ExecutionDelta::Dynamic(updates) if updates.is_empty()),
        "every node of the domain runs on, under the ownership the newest revision commits"
    );
}

#[test]
fn a_held_giver_keeps_the_ownership_fingerprints_of_the_committed_revision() {
    let shape = junction("pack", "received", "packed");
    let node = handover(&shape, &shape);
    let orders = named::<DomainName>("orders");
    let committed = ExecutionRevision::from_scheduled(&node.desired[&orders])
        .assured("the committed schedule has complete plans");

    let transfers = node.decide();

    let held = &transfers.givers[&orders].revision;
    for (node, placement) in node.desired[&orders].placement.nodes() {
        for unit in placement.units.keys() {
            let unit = nervix_models::NodeUnitRef::new(node.clone(), *unit);
            assert_eq!(held.ownership_base(&unit), committed.ownership_base(&unit));
            assert_eq!(
                held.ownership_target(&unit),
                committed.ownership_target(&unit)
            );
        }
    }
}

/// `orders` gives shop.example.com up, which none of its ingestors answers, and `billing` starts
/// with it. The plan therefore holds nothing.
fn unread_handover() -> Node {
    Node::default()
        .runs(
            domain("orders", &unread_edge("edge", SHOP)),
            domain("orders", ""),
        )
        .starts(domain(
            "billing",
            &edge("edge", &[SHOP], &["claimed"], "received"),
        ))
}

#[test]
fn a_hostname_that_passes_to_or_from_a_domain_that_is_behind_waits_for_it() {
    let node = unread_handover().runs(domain("catalog", ""), domain("catalog", ""));
    let plan = node.plan();
    assert!(plan.transfers.hostnames.is_empty());
    let [orders, billing, catalog] = ["orders", "billing", "catalog"].map(named::<DomainName>);

    for behind in [&["orders"][..], &["billing"], &["billing", "orders"]] {
        let unfinished = node.unfinished(&plan, behind);
        assert_eq!(
            unfinished,
            UnfinishedPass {
                behind: domains(behind),
                passing: BTreeMap::from([(SHOP.to_owned(), domains(&["orders", "billing"]))]),
            }
        );
        assert!(unfinished.keeps(SHOP, &orders) && unfinished.keeps(SHOP, &billing));
        assert!(!unfinished.keeps(SHOP, &catalog));
    }

    let unfinished = node.unfinished(&plan, &["catalog"]);
    assert!(
        unfinished.passing.is_empty(),
        "both domains of the hostname run the revision"
    );
    assert!(!unfinished.keeps(SHOP, &orders) && !unfinished.keeps(SHOP, &billing));
    assert!(
        unfinished.keeps(SHOP, &catalog) && unfinished.keeps(DEPOT, &catalog),
        "a domain that is behind keeps all its routes"
    );
}

#[test]
fn a_hostname_that_passes_between_no_domains_waits_for_none() {
    let unread = unread_edge("edge", SHOP);
    let released = Node::default().runs(domain("orders", &unread), domain("orders", ""));
    let claimed = Node::default().starts(domain("billing", &unread));
    let joined = Node::default()
        .runs(domain("orders", &unread), domain("orders", &unread))
        .starts(domain("billing", &unread));
    for node in [released, claimed, joined] {
        let plan = node.plan();
        for behind in [&["orders"][..], &["billing"], &["catalog"]] {
            assert_eq!(
                node.unfinished(&plan, behind),
                UnfinishedPass {
                    behind: domains(behind),
                    passing: BTreeMap::new(),
                }
            );
        }
    }
}

#[test]
fn a_domain_that_stops_gives_its_hostnames_up_and_one_that_does_not_run_takes_none() {
    let unread = unread_edge("edge", SHOP);
    let stopping = Node::default()
        .runs(domain("orders", &unread), domain("orders", &unread))
        .starts(domain("billing", &unread))
        .commits("orders", DomainStatus::Stopping, STARTED);
    let unfinished = stopping.unfinished(&stopping.plan(), &["billing"]);
    assert_eq!(
        unfinished.passing,
        BTreeMap::from([(SHOP.to_owned(), domains(&["orders", "billing"]))])
    );

    for status in [DomainStatus::Stopping, DomainStatus::Stopped] {
        let node = unread_handover().commits("billing", status, STARTED);
        let unfinished = node.unfinished(&node.plan(), &["billing"]);
        assert!(unfinished.passing.is_empty());
    }
}

#[test]
fn a_hostname_the_plan_holds_already_names_its_domains() {
    let answered = edge("edge", &[SHOP], &["given"], "received");
    let unread = unread_edge("yard", DEPOT);
    let node = Node::default()
        .runs(
            domain("orders", &format!("{answered}{unread}")),
            domain("orders", ""),
        )
        .starts(domain(
            "billing",
            &edge("edge", &[SHOP], &["claimed"], "received"),
        ))
        .starts(domain(
            "parcels",
            &edge("yard", &[DEPOT], &["claimed"], "received"),
        ));
    let plan = node.plan();
    assert_eq!(held_hostnames(&plan.transfers), [SHOP]);

    let unfinished = node.unfinished(&plan, &["billing", "parcels"]);

    assert_eq!(
        unfinished.passing,
        BTreeMap::from([(DEPOT.to_owned(), domains(&["orders", "parcels"]))]),
        "an endpoint that the previous owner of a held hostname only goes on reading is dropped"
    );
}
