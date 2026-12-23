//! A hostname that passes from one domain to another, at the runtime.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of what one node answers for a hostname and whose ingestors take its requests
//!   while the node installs a revision that gives the hostname to another domain, switches it and
//!   completes the revision, with the failures and newer revisions that come in between.
//! - **Depends on.** The production schedule application and hostname switch, running endpoint
//!   ingestors and the runtime's test fixtures.
//! - **Must not know.** The order in which production takes these steps across the cluster, request
//!   transport or certificates.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector::{IngestMetadataRow, NoIngestHeaders};
use nervix_execution::CpuSemaphore;
use nervix_models::{
    ClusterSchedule, CommandExecutionReference, CreateEndpoint, CreateSignalingProtocol,
    DomainStatus, DomainStop, DomainStopping, EndpointKind, OperatorStopRequest, ParseAsType,
    ScheduledDomain, SignalingProtocolOnConnect, SignalingStep, SignalingWireFormat, Timestamp,
};

use super::*;
use crate::runtime::hostname_fixtures::{
    DEPOT, Node, PATHS, Reader, SHOP, claimed, claimed_answers, given, given_answers,
    given_unavailable, graph, hostnames, running_domains, shared,
};

/// The steps the control plane takes on one node: it installs revisions, switches the hostnames they
/// hold and starts their ingestors.
impl Node {
    /// Takes one pass of `revision`, which commits `graphs` with the states in `states` and every
    /// other domain running.
    async fn try_install(
        &self,
        revision: u64,
        graphs: &[ScheduledDomain],
        states: &[DomainState],
    ) -> error_stack::Result<(), RuntimeError> {
        let mut domains = running_domains(graphs);
        for state in states {
            domains.insert(state.id.clone(), state.clone());
        }
        self.runtime
            .apply_cluster_state(
                &self.name,
                revision,
                &domains,
                &BTreeMap::new(),
                &ClusterSchedule::from_iter(graphs.iter().cloned()),
            )
            .await
    }

    async fn install(&self, revision: u64, graphs: &[ScheduledDomain]) {
        self.try_install(revision, graphs, &[])
            .await
            .expect("the node installs the revision");
    }

    /// Makes every pass on this node fail that sends the rows of [`forwarding`]'s domain `name`
    /// elsewhere, until [`Self::let_pass`].
    #[cfg(feature = "testing")]
    fn fail_passes_over(&self, name: &str) {
        let faults = &self.runtime.inner.fault_injection;
        faults.fail_entity_swaps_while_replacing_on(&self.name, &domain(name), forward());
    }

    #[cfg(feature = "testing")]
    fn let_pass(&self, name: &str) {
        let faults = &self.runtime.inner.fault_injection;
        faults.clear_entity_swap_failures_on(&self.name, &domain(name));
    }

    /// Takes one pass of `revision` as [`Self::try_install`] does, which fails where
    /// [`Self::fail_passes_over`] lets it fail.
    #[cfg(feature = "testing")]
    async fn fail_install(
        &self,
        revision: u64,
        graphs: &[ScheduledDomain],
        states: &[DomainState],
    ) {
        let failure = self
            .try_install(revision, graphs, states)
            .await
            .expect_err("the armed failure ends the pass");
        assert!(
            format!("{failure:#}").contains("injected entity-level schedule apply failure"),
            "the pass fails on the armed failure alone: {failure:#}"
        );
    }

    /// The newest revision this node applied to `name` in full.
    fn applied_in_full(&self, name: &str) -> Option<u64> {
        let applied = self.runtime.inner.applied_runtime_revisions.borrow();
        applied.latest_of(&domain(name))
    }

    /// Switches the hostnames that the installed `revision` holds, where their next owners can run.
    async fn switch(&self, revision: u64) -> HostnameSwitch {
        self.runtime
            .switch_held_hostnames(revision)
            .await
            .expect("the next owners start")
    }

    async fn start_ingestors(&self) {
        self.runtime
            .start_running_domain_ingestors()
            .await
            .expect("the ingestors of the running domains start");
    }

    fn route(&self, hostname: &str, path: &str) -> ResolvedEndpointRoute {
        self.runtime
            .resolve_endpoint(hostname, path)
            .into_route()
            .expect("the node routes the path")
    }

    /// Whether the route of one request takes an event numbered `seq`.
    async fn accepts(&self, route: &ResolvedEndpointRoute, seq: i64) -> bool {
        route
            .dispatch(
                &self.runtime,
                format!(r#"{{"seq":{seq}}}"#).as_bytes(),
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(0),
                ),
                &CancellationToken::new(),
            )
            .await
            .is_accepted()
    }

    /// Drives `request` until it waits for a CPU permit behind the one the test holds.
    async fn until_it_waits_for_a_permit(
        &self,
        mut request: std::pin::Pin<&mut impl Future<Output = bool>>,
    ) {
        nervix_primitives::time::timeout(Duration::from_secs(10), async {
            loop {
                assert!(futures_util::poll!(request.as_mut()).is_pending());
                // The fixture's own job waits too.
                let waiting = self
                    .executor
                    .snapshot()
                    .semaphore(CpuSemaphore::DataPath)
                    .waiting;
                if waiting > 1 {
                    break;
                }
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the request borrows the intake and waits for its permit");
    }

    /// Holds the relay of `domain_name` for an operation, as every node does before the operation
    /// commits, and returns once this node holds it.
    async fn engage_gates(
        &self,
        domain_name: &str,
        purpose: EntityGatePurpose,
    ) -> CoordinationIdentity {
        let coordination = CoordinationIdentity::new(self.name.clone(), 1, 1);
        self.runtime
            .engage_entity_gate_operation(
                &coordination,
                &domain(domain_name),
                &[named("events")],
                &EntityGateTargets::Entities(Vec::new()),
                purpose,
                EntityGateLease {
                    deadline: Instant::now() + Duration::from_secs(30),
                    reason: "an operation changes the domain",
                },
            )
            .await
            .expect("the relay holds its producers");
        coordination
    }

    async fn release_gates(&self, domain_name: &str, coordination: &CoordinationIdentity) {
        self.runtime
            .release_entity_gate_operation(coordination, &domain(domain_name))
            .await
            .expect("the operation releases its hold");
    }

    /// Whether the relay of `domain_name` takes nothing from its producers.
    fn holds_producers(&self, domain_name: &str) -> bool {
        let relay = DomainNodeRef::node_in(
            domain(domain_name),
            ModelKind::Relay,
            named::<RelayName>("events"),
        );
        self.runtime
            .inner
            .relay_boundary_fanouts
            .get(&relay)
            .expect("the domain runs its relay")
            .dispatch_gate()
            .is_closed()
    }

    /// The events that `domain_name` takes from now on.
    async fn events_of(&self, domain_name: &str) -> RelaySubscriptionReceiver<RelayRecordBatch> {
        self.runtime
            .subscribe_stream(
                &domain(domain_name),
                &named("events"),
                &unparametrized_subscription_definition(&[("seq", ParseAsType::I64)]),
            )
            .await
            .expect("the domain's relay takes a subscriber")
    }

    /// The ingestors whose branches the node saved, as `<domain>/<ingestor>`.
    fn ingestors_with_saved_branches(&self) -> BTreeSet<String> {
        let mut saved = BTreeSet::new();
        for lifecycle in self.runtime.inner.replicated_branch_lifecycles.iter() {
            let placement = lifecycle.key();
            if placement.kind == ModelKind::Ingestor {
                saved.insert(format!(
                    "{}/{}",
                    placement.domain.as_str(),
                    placement.identifier.as_str()
                ));
            }
        }
        saved
    }

    /// The ingestors that run on the node, as `<domain>/<ingestor>`.
    fn running_ingestors(&self) -> BTreeSet<String> {
        let mut running = BTreeSet::new();
        for ingestor in self.runtime.inner.ingestors.iter() {
            let entity = &ingestor.key().entity;
            running.insert(format!(
                "{}/{}",
                entity.domain.as_str(),
                entity.node.identifier.as_str()
            ));
        }
        running
    }
}

fn switched(names: &[&str]) -> HostnameSwitch {
    HostnameSwitch::Switched(hostnames(names))
}

/// `graph` with `nodes` beside its own.
fn extended(mut graph: ScheduledDomain, nodes: Vec<NodeSchedule>) -> ScheduledDomain {
    for NodeSchedule { node, placement } in nodes {
        let identity = node.identity();
        graph.schedule.nodes.insert(identity.clone(), node);
        graph.placement.place(identity, placement);
    }
    graph
}

/// The junction of a [`forwarding`] domain.
#[cfg(feature = "testing")]
fn forward() -> NodeRef {
    NodeRef::new(ModelKind::Junction, named::<ModelName>("forward"))
}

/// The domain `name`, whose junction sends what it reads into the relay `target`.
#[cfg(feature = "testing")]
fn forwarding(name: &str, target: &str) -> ScheduledDomain {
    let mut nodes = test_event_relays(&["events", "kept", "other"]);
    nodes.push(test_junction("forward", "events", target));
    ScheduledDomain::new(domain(name), nodes, Vec::new())
}

/// The numbers of the next `count` events of `received`, which may arrive in any batches.
async fn next_events(
    received: &mut RelaySubscriptionReceiver<RelayRecordBatch>,
    count: usize,
) -> BTreeSet<i64> {
    let mut events = BTreeSet::new();
    while events.len() < count {
        let rows = nervix_primitives::time::timeout(Duration::from_secs(10), received.recv())
            .await
            .expect("the accepted events reach the relay within ten seconds")
            .expect("the subscription remains open");
        for row in 0..rows.record_batch().num_rows() {
            match rows
                .batch
                .value(row, "seq")
                .expect("the relay's rows carry their number")
            {
                Some(RuntimeValue::I64(seq)) => {
                    assert!(events.insert(seq), "event {seq} arrived twice");
                }
                other => panic!("the relay's rows carry an I64 number, not {other:?}"),
            }
        }
    }
    events
}

/// One revision takes a hostname from one domain and gives it to another. Until the next owner's
/// ingestors run, every path answers as the previous owner declared it, whatever the node installed
/// already. Then every path changes at once, and only after that the previous owner's ingestors go.
/// The names of the two domains sort in either order, which is the order a pass takes them in.
#[nervix_primitives::test]
async fn a_hostname_passes_whole_to_the_domain_that_takes_it_over() {
    for (giver, taker) in [("orders", "billing"), ("catalog", "parcels")] {
        let node = Node::start().await;
        node.install(1, &[graph(giver, &given(SHOP)), graph(taker, &[])])
            .await;
        assert_eq!(node.switch(1).await, HostnameSwitch::Settled);
        node.start_ingestors().await;
        assert_eq!(node.answers(SHOP), given_answers(giver));
        let mut given_events = node.events_of(giver).await;
        let mut taken_events = node.events_of(taker).await;
        let retained = node.route(SHOP, "/given");

        let revision = [
            graph(giver, &[]),
            graph(taker, &claimed(SHOP, Reader::Here)),
        ];
        // A pass of a revision this node already prepared leaves it as it is.
        for _ in 0..2 {
            node.install(2, &revision).await;
            assert_eq!(node.answers(SHOP), given_answers(giver));
            assert_eq!(node.runtime.held_hostnames(), hostnames(&[SHOP]));
        }
        assert!(node.accepts(&node.route(SHOP, "/shared"), 1).await);

        assert_eq!(node.switch(2).await, switched(&[SHOP]));
        assert_eq!(node.answers(SHOP), claimed_answers(taker));
        assert_eq!(node.runtime.held_hostnames(), BTreeSet::new());
        assert!(node.accepts(&node.route(SHOP, "/shared"), 2).await);

        node.install(2, &revision).await;
        node.start_ingestors().await;
        assert_eq!(node.answers(SHOP), claimed_answers(taker));
        assert!(
            !node.accepts(&retained, 3).await,
            "a route the previous owner answered takes nothing once its ingestors are gone"
        );
        assert_eq!(
            node.running_ingestors(),
            BTreeSet::from([
                format!("{taker}/shop_shared_intake"),
                format!("{taker}/shop_claimed_intake"),
            ])
        );
        assert_eq!(next_events(&mut given_events, 1).await, BTreeSet::from([1]));
        assert_eq!(next_events(&mut taken_events, 1).await, BTreeSet::from([2]));
        assert_eq!(node.switch(2).await, HostnameSwitch::Settled);
        node.runtime.shutdown().await;
    }
}

/// An ingestor saves its branches when it ends, for the one that starts after it. Nothing starts an
/// ingestor again that a revision dropped, so those that answer for a hostname until their end save
/// none. Here a statement ends them, and the end of the node ends their successor, which does save.
#[nervix_primitives::test]
async fn a_dropped_ingestor_that_still_answers_saves_no_branches() {
    let node = Node::start().await;
    node.install(1, &[graph("orders", &given(SHOP)), graph("billing", &[])])
        .await;
    node.start_ingestors().await;
    let revision = [
        graph("orders", &[]),
        graph("billing", &claimed(SHOP, Reader::Here)),
    ];
    node.install(2, &revision).await;

    // An accepted request opens a branch, so there is one to save.
    assert!(node.accepts(&node.route(SHOP, "/given"), 1).await);
    assert!(node.accepts(&node.route(SHOP, "/shared"), 2).await);
    let coordination = node
        .engage_gates("orders", EntityGatePurpose::ModelAlteration)
        .await;
    assert_eq!(node.running_ingestors(), BTreeSet::new());
    assert_eq!(node.ingestors_with_saved_branches(), BTreeSet::new());
    node.release_gates("orders", &coordination).await;

    assert_eq!(node.switch(2).await, switched(&[SHOP]));
    assert!(node.accepts(&node.route(SHOP, "/claimed"), 3).await);
    node.runtime.shutdown().await;
    assert_eq!(
        node.ingestors_with_saved_branches(),
        BTreeSet::from(["billing/shop_claimed_intake".to_string()])
    );
}

/// The next owner also declares an ingestor for a hostname nobody had. The hostname that passes does
/// not wait for it: the switch starts only the ingestors that answer the passing hostname, and the
/// other one starts with everything else the revision runs.
#[nervix_primitives::test]
async fn a_switch_starts_only_the_ingestors_that_its_hostname_waits_for() {
    let node = Node::start().await;
    node.install(1, &[graph("orders", &given(SHOP)), graph("billing", &[])])
        .await;
    node.start_ingestors().await;

    let mut sites = claimed(SHOP, Reader::Here).to_vec();
    sites.extend(shared(DEPOT, "yard"));
    let revision = [graph("orders", &[]), graph("billing", &sites)];
    node.install(2, &revision).await;
    assert_eq!(node.switch(2).await, switched(&[SHOP]));
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    let unavailable = vec![
        "/shared unavailable",
        "/given missing",
        "/claimed missing",
        "/idle missing",
    ];
    assert_eq!(node.answers(DEPOT), unavailable);
    assert!(!node.running_ingestors().contains("billing/yard"));

    node.install(2, &revision).await;
    assert_eq!(node.answers(DEPOT), unavailable);
    node.start_ingestors().await;
    assert!(node.accepts(&node.route(DEPOT, "/shared"), 1).await);
    assert_eq!(
        node.running_ingestors(),
        BTreeSet::from([
            "billing/shop_claimed_intake".to_string(),
            "billing/shop_shared_intake".to_string(),
            "billing/yard".to_string(),
        ])
    );
    node.runtime.shutdown().await;
}

/// The next owner already runs, and takes the hostname over with an ingestor that answered another
/// one. The ingestor leaves the hostname it had in the pass, and the hostname it is pointed at
/// passes once it runs again.
#[nervix_primitives::test]
async fn a_running_ingestor_takes_over_the_hostname_it_is_pointed_at() {
    let node = Node::start().await;
    node.install(
        1,
        &[
            graph("orders", &given(SHOP)),
            graph("billing", &shared(DEPOT, "intake")),
        ],
    )
    .await;
    node.start_ingestors().await;
    let mut taken_events = node.events_of("billing").await;
    let retained = node.route(DEPOT, "/shared");
    assert!(node.accepts(&retained, 1).await);

    let revision = [
        graph("orders", &[]),
        graph("billing", &shared(SHOP, "intake")),
    ];
    node.install(2, &revision).await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert_eq!(
        node.answers(DEPOT),
        PATHS.map(|path| format!("{path} missing")).to_vec(),
        "nobody takes the other hostname over"
    );
    assert!(
        !node.accepts(&retained, 2).await,
        "the ingestor no longer answers the hostname it had"
    );

    assert_eq!(node.switch(2).await, switched(&[SHOP]));
    let taken_over = vec![
        "/shared billing",
        "/given missing",
        "/claimed missing",
        "/idle missing",
    ];
    assert_eq!(node.answers(SHOP), taken_over);
    assert!(node.accepts(&node.route(SHOP, "/shared"), 3).await);
    node.install(2, &revision).await;
    node.start_ingestors().await;
    assert_eq!(node.answers(SHOP), taken_over);
    assert_eq!(
        node.running_ingestors(),
        BTreeSet::from(["billing/intake".to_string()])
    );
    assert_eq!(
        next_events(&mut taken_events, 2).await,
        BTreeSet::from([1, 3])
    );
    node.runtime.shutdown().await;
}

/// A revision planned while this node was away places the next owner's ingestors on other nodes
/// only. The previous owner answers through that whole revision, its activation included, and the
/// hostname passes with the revision that places them here.
#[nervix_primitives::test]
async fn a_hostname_stays_until_a_revision_places_its_next_owner_here() {
    let node = Node::start().await;
    node.install(1, &[graph("orders", &given(SHOP)), graph("billing", &[])])
        .await;
    node.start_ingestors().await;

    node.install(
        2,
        &[
            graph("orders", &[]),
            graph("billing", &claimed(SHOP, Reader::Elsewhere)),
        ],
    )
    .await;
    assert_eq!(node.switch(2).await, HostnameSwitch::Waiting);
    node.start_ingestors().await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert!(node.accepts(&node.route(SHOP, "/given"), 1).await);
    assert_eq!(
        node.runtime.latest_applied_runtime_revision(),
        Some(2),
        "nobody waits for this node to apply the revision"
    );
    assert_eq!(
        node.applied_in_full("orders"),
        Some(1),
        "orders still runs what the revision drops"
    );
    assert_eq!(node.applied_in_full("billing"), Some(2));

    let revision = [
        graph("orders", &[]),
        graph("billing", &claimed(SHOP, Reader::Here)),
    ];
    node.install(3, &revision).await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert_eq!(node.switch(3).await, switched(&[SHOP]));
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    node.install(3, &revision).await;
    node.start_ingestors().await;
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    assert_eq!(node.applied_in_full("orders"), Some(3));
    node.runtime.shutdown().await;
}

/// Two hostnames of one domain pass to two others, one of which this node cannot run yet. Each
/// switches by itself, and the previous owner loses only the ingestors of the one that switched.
#[nervix_primitives::test]
async fn each_hostname_passes_once_its_own_next_owner_runs() {
    let both = [given(SHOP), given(DEPOT)].concat();
    let node = Node::start().await;
    node.install(
        1,
        &[
            graph("orders", &both),
            graph("billing", &[]),
            graph("parcels", &[]),
        ],
    )
    .await;
    node.start_ingestors().await;

    let revision = [
        graph("orders", &[]),
        graph("billing", &claimed(SHOP, Reader::Here)),
        graph("parcels", &claimed(DEPOT, Reader::Elsewhere)),
    ];
    node.install(2, &revision).await;
    assert_eq!(node.runtime.held_hostnames(), hostnames(&[DEPOT, SHOP]));
    assert_eq!(node.switch(2).await, switched(&[SHOP]));
    node.install(2, &revision).await;
    node.start_ingestors().await;
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    assert_eq!(node.answers(DEPOT), given_answers("orders"));
    assert_eq!(node.runtime.held_hostnames(), hostnames(&[DEPOT]));
    assert_eq!(
        node.running_ingestors(),
        BTreeSet::from([
            "billing/shop_claimed_intake".to_string(),
            "billing/shop_shared_intake".to_string(),
            "orders/depot_given_intake".to_string(),
            "orders/depot_shared_intake".to_string(),
        ])
    );

    let revision = [
        graph("orders", &[]),
        graph("billing", &claimed(SHOP, Reader::Here)),
        graph("parcels", &claimed(DEPOT, Reader::Here)),
    ];
    node.install(3, &revision).await;
    assert_eq!(node.switch(3).await, switched(&[DEPOT]));
    node.install(3, &revision).await;
    node.start_ingestors().await;
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    assert_eq!(node.answers(DEPOT), claimed_answers("parcels"));
    node.runtime.shutdown().await;
}

/// A request that the previous owner admitted waits for a CPU permit while the hostname passes on.
/// The pass that takes the previous owner's ingestor away waits for it, and it ends as accepted in
/// the previous owner's relay.
#[nervix_primitives::test]
async fn a_request_admitted_before_the_switch_finishes_in_the_previous_owner() {
    let node = Node::start().await;
    node.install(1, &[graph("orders", &given(SHOP)), graph("billing", &[])])
        .await;
    node.start_ingestors().await;
    let mut events = node.events_of("orders").await;
    let revision = [
        graph("orders", &[]),
        graph("billing", &claimed(SHOP, Reader::Here)),
    ];
    node.install(2, &revision).await;

    let route = node.route(SHOP, "/given");
    let permit = FilledCpuPlace::fill(&node.executor, CpuSemaphore::DataPath).await;
    let mut request = std::pin::pin!(node.accepts(&route, 7));
    node.until_it_waits_for_a_permit(request.as_mut()).await;

    assert_eq!(node.switch(2).await, switched(&[SHOP]));
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    let mut completion = std::pin::pin!(node.install(2, &revision));
    nervix_primitives::time::timeout(Duration::from_secs(10), async {
        while route.bindings()[0].intake().is_some() {
            assert!(
                futures_util::poll!(completion.as_mut()).is_pending(),
                "the pass waits for the request its ingestor admitted"
            );
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the pass closes the previous owner's intake");
    assert!(futures_util::poll!(completion.as_mut()).is_pending());
    assert!(futures_util::poll!(request.as_mut()).is_pending());

    permit.release().await;
    let (accepted, ()) = futures_util::join!(request, completion);
    assert!(accepted);
    assert_eq!(next_events(&mut events, 1).await, BTreeSet::from([7]));
    node.runtime.shutdown().await;
}

/// A next owner that cannot start leaves the hostname whole with the previous one, although another
/// ingestor of it already runs, and the next attempt completes what this one began.
#[nervix_primitives::test]
async fn a_next_owner_that_does_not_start_leaves_the_hostname_with_the_previous_one() {
    let node = Node::start().await;
    node.install(1, &[graph("orders", &given(SHOP)), graph("billing", &[])])
        .await;
    node.start_ingestors().await;
    node.install(
        2,
        &[
            graph("orders", &[]),
            graph("billing", &claimed(SHOP, Reader::Here)),
        ],
    )
    .await;
    // Nothing a committed revision holds makes an endpoint ingestor's start fail, so the test takes
    // the endpoint away from under it.
    let endpoint = {
        let mut execution = node
            .runtime
            .inner
            .executions
            .get_mut(&domain("billing"))
            .expect("billing runs");
        execution
            .endpoint_routes
            .remove(&named::<EndpointName>("shop_shared"))
            .expect("billing declares the endpoint")
    };
    let failure = node
        .runtime
        .switch_held_hostnames(2)
        .await
        .expect_err("an ingestor without its endpoint cannot start");
    assert!(
        format!("{failure:#}").contains("endpoint 'shop_shared' is not instantiated"),
        "{failure:#}"
    );
    assert!(
        node.running_ingestors()
            .contains("billing/shop_claimed_intake"),
        "the other ingestor of billing runs already"
    );
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert!(node.accepts(&node.route(SHOP, "/given"), 1).await);

    node.runtime
        .inner
        .executions
        .get_mut(&domain("billing"))
        .expect("billing runs")
        .endpoint_routes
        .insert(named("shop_shared"), endpoint);
    assert_eq!(node.switch(2).await, switched(&[SHOP]));
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    node.runtime.shutdown().await;
}

/// A newer revision arrives before the hostname passed on, and gives it back to the domain that has
/// it. That domain's ingestors never stop, so a route retained since the beginning goes on.
#[nervix_primitives::test]
async fn a_hostname_given_back_before_it_passed_on_never_leaves_its_owner() {
    let node = Node::start().await;
    let before = [graph("orders", &given(SHOP)), graph("billing", &[])];
    node.install(1, &before).await;
    node.start_ingestors().await;
    let retained = node.route(SHOP, "/given");

    node.install(
        2,
        &[
            graph("orders", &[]),
            graph("billing", &claimed(SHOP, Reader::Here)),
        ],
    )
    .await;
    node.install(3, &before).await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert_eq!(node.runtime.held_hostnames(), BTreeSet::new());
    assert_eq!(node.switch(3).await, HostnameSwitch::Settled);
    node.start_ingestors().await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert!(node.accepts(&retained, 1).await);
    node.runtime.shutdown().await;
}

/// A newer revision arrives before the hostname passed on, and gives it to a third domain. The one
/// that was to have it never answers, and the older revision's activation comes too late to do
/// anything.
#[nervix_primitives::test]
async fn a_newer_revision_passes_a_held_hostname_to_the_domain_it_names() {
    let node = Node::start().await;
    node.install(
        1,
        &[
            graph("orders", &given(SHOP)),
            graph("billing", &[]),
            graph("parcels", &[]),
        ],
    )
    .await;
    node.start_ingestors().await;
    node.install(
        2,
        &[
            graph("orders", &[]),
            graph("billing", &claimed(SHOP, Reader::Here)),
            graph("parcels", &[]),
        ],
    )
    .await;
    let revision = [
        graph("orders", &[]),
        graph("billing", &[]),
        graph("parcels", &claimed(SHOP, Reader::Here)),
    ];
    node.install(3, &revision).await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert_eq!(
        node.switch(2).await,
        HostnameSwitch::Settled,
        "the activation of an older revision has nothing to do"
    );
    assert_eq!(node.answers(SHOP), given_answers("orders"));

    assert_eq!(node.switch(3).await, switched(&[SHOP]));
    assert_eq!(node.answers(SHOP), claimed_answers("parcels"));
    node.install(3, &revision).await;
    node.start_ingestors().await;
    assert_eq!(node.answers(SHOP), claimed_answers("parcels"));
    node.runtime.shutdown().await;
}

/// An endpoint declared in a running domain can open with a signaling protocol that nothing else
/// names. No node of the graph changes, so no rebuild compiles the protocol, and the pass compiles
/// it instead. A protocol that does not compile on this node leaves its own endpoint out, and
/// nothing else.
#[nervix_primitives::test]
async fn an_endpoint_declared_in_a_running_domain_opens_with_the_protocol_it_names() {
    /// The signaling protocol `name`, which sends what `program` evaluates to, and the endpoint at
    /// `path` that opens with it.
    fn opening_with(name: &str, program: &str, path: &str) -> Vec<NodeSchedule> {
        vec![
            scheduled_model(Model::SignalingProtocol(CreateSignalingProtocol {
                labels: Default::default(),
                name: named(name),
                format: SignalingWireFormat::Json,
                on_connect: SignalingProtocolOnConnect {
                    accept_data: false,
                    steps: vec![SignalingStep::Send(vec![program.to_string()])],
                    fail_matchers: Vec::new(),
                    timeout: "5s".to_string(),
                },
            })),
            scheduled_model(Model::Endpoint(CreateEndpoint {
                labels: Default::default(),
                name: named(&format!("shop_{name}")),
                on_vhost: named("shop"),
                path: path.to_string(),
                kind: EndpointKind::Websockets {
                    signaling_protocol: Some(named(name)),
                },
            })),
        ]
    }

    let node = Node::start().await;
    let orders = graph("orders", &given(SHOP));
    node.install(1, std::slice::from_ref(&orders)).await;
    node.start_ingestors().await;

    let greeting = extended(
        orders,
        opening_with("greeting", r#"{"op":"hello"}"#, "/stream"),
    );
    let revision = extended(greeting.clone(), opening_with("unread", ".[", "/broken"));
    node.install(2, &[revision]).await;
    let compiled = node
        .route(SHOP, "/stream")
        .signaling_protocol()
        .expect("the endpoint opens with the protocol it names")
        .clone();
    assert!(matches!(
        node.runtime.resolve_endpoint(SHOP, "/broken"),
        EndpointResolution::Unrouted
    ));
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert!(node.accepts(&node.route(SHOP, "/given"), 1).await);

    node.install(3, &[greeting]).await;
    let route = node.route(SHOP, "/stream");
    let kept = route
        .signaling_protocol()
        .expect("the endpoint still opens with its protocol");
    assert!(
        Arc::ptr_eq(&compiled, kept),
        "a later pass keeps what an earlier one compiled from the same declaration"
    );
    node.runtime.shutdown().await;
}

/// The state of `name` while an operator stops it.
fn stopping(name: &str) -> DomainState {
    let mut state = unpaced_domain_state(name);
    state.status = DomainStatus::Stopping;
    state.stop = Some(DomainStop::Stopping(DomainStopping {
        began_at_revision: 2,
        operators: BTreeMap::from([(
            CommandExecutionReference::parse("operator-stop").expect("the reference is valid"),
            OperatorStopRequest {
                requested_at: Timestamp::from_unix_nanos(1),
                limit: None,
            },
        )]),
        licensing: None,
    }));
    state
}

/// A stop takes a domain's routes away while its ingestors still run. Calling the stop off brings
/// back what the domain declares then, and nothing it dropped since.
#[nervix_primitives::test]
async fn a_stop_that_is_called_off_brings_back_only_what_the_domain_still_declares() {
    let node = Node::start().await;
    let before = [graph("orders", &given(SHOP)), graph("billing", &[])];
    node.install(1, &before).await;
    node.start_ingestors().await;
    let withdrawn = PATHS.map(|path| format!("{path} missing")).to_vec();
    node.try_install(2, &before, &[stopping("orders")])
        .await
        .expect("the node installs the stop");
    assert_eq!(node.answers(SHOP), withdrawn);

    node.install(3, &before).await;
    node.start_ingestors().await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert!(node.accepts(&node.route(SHOP, "/given"), 1).await);

    node.try_install(4, &before, &[stopping("orders")])
        .await
        .expect("the node installs the second stop");
    assert_eq!(node.answers(SHOP), withdrawn);
    // The revision that calls the stop off also gives the hostname to billing.
    let revision = [
        graph("orders", &[]),
        graph("billing", &claimed(SHOP, Reader::Here)),
    ];
    node.install(5, &revision).await;
    assert_eq!(
        node.answers(SHOP),
        vec![
            "/shared unavailable",
            "/given missing",
            "/claimed unavailable",
            "/idle missing",
        ],
        "a hostname nobody answered passes at once, and waits for its next owner"
    );
    assert_eq!(node.runtime.held_hostnames(), BTreeSet::new());
    node.start_ingestors().await;
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    node.runtime.shutdown().await;
}

/// A stop takes its domain's routes away although another domain keeps failing, so the node cannot
/// finish that revision.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_stop_withdraws_its_domains_routes_while_another_domain_keeps_failing() {
    // A pass takes the domains by name, so it fails before it reaches orders, or after.
    for failing in ["attic", "stock"] {
        let node = Node::start().await;
        let orders = graph("orders", &given(SHOP));
        node.install(1, &[orders.clone(), forwarding(failing, "kept")])
            .await;
        node.start_ingestors().await;

        node.fail_passes_over(failing);
        let revision = [orders, forwarding(failing, "other")];
        node.fail_install(2, &revision, &[stopping("orders")]).await;
        assert_eq!(
            node.answers(SHOP),
            PATHS.map(|path| format!("{path} missing")).to_vec()
        );
        node.runtime.shutdown().await;
    }
}

/// Calling a stop off brings the domain's routes back although another domain keeps failing. Its
/// ingestors take requests again in the pass that reaches the domain, and refuse them until then.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_stop_that_is_called_off_answers_again_while_another_domain_keeps_failing() {
    // A pass takes the domains by name.
    for (failing, reaches_orders) in [("attic", false), ("stock", true)] {
        let node = Node::start().await;
        let orders = graph("orders", &given(SHOP));
        let before = [orders.clone(), forwarding(failing, "kept")];
        node.install(1, &before).await;
        node.start_ingestors().await;
        node.try_install(2, &before, &[stopping("orders")])
            .await
            .expect("the node installs the stop");

        node.fail_passes_over(failing);
        let revision = [orders, forwarding(failing, "other")];
        node.fail_install(3, &revision, &[]).await;
        assert_eq!(node.answers(SHOP), given_answers("orders"));
        assert_eq!(
            node.accepts(&node.route(SHOP, "/given"), 1).await,
            reaches_orders
        );

        node.let_pass(failing);
        node.install(3, &revision).await;
        assert_eq!(node.answers(SHOP), given_answers("orders"));
        assert!(node.accepts(&node.route(SHOP, "/given"), 2).await);
        node.runtime.shutdown().await;
    }
}

/// A pass that fails on a later domain has already changed the domain that gives a hostname up and
/// the one that takes it over. The hostname stays whole with the previous owner, and the pass that
/// succeeds prepares its switch.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_failed_pass_leaves_the_hostname_whole_with_its_previous_owner() {
    let node = Node::start().await;
    node.install(
        1,
        &[
            graph("orders", &given(SHOP)),
            graph("billing", &[]),
            forwarding("stock", "kept"),
        ],
    )
    .await;
    node.start_ingestors().await;

    // The pass takes the domains by name, so it reaches stock last.
    node.fail_passes_over("stock");
    let revision = [
        graph("orders", &[]),
        graph("billing", &claimed(SHOP, Reader::Here)),
        forwarding("stock", "other"),
    ];
    node.fail_install(2, &revision, &[]).await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert_eq!(node.runtime.held_hostnames(), hostnames(&[SHOP]));
    assert_eq!(
        node.switch(2).await,
        HostnameSwitch::Unfinished,
        "a revision that was not installed switches nothing"
    );
    assert!(node.accepts(&node.route(SHOP, "/given"), 1).await);

    node.let_pass("stock");
    node.install(2, &revision).await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert_eq!(node.switch(2).await, switched(&[SHOP]));
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    node.install(2, &revision).await;
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    node.runtime.shutdown().await;
}

/// The previous owner cannot go on, since the revision drops the relay its ingestors write into as
/// well. A pass that fails between the two domains leaves the hostname whole with the routes it had,
/// whichever of the two it reached: they answer where the previous owner still runs, and are
/// unavailable, never missing, where only the next owner is behind.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_hostname_keeps_its_whole_set_until_both_its_domains_run_the_revision() {
    // A pass takes the domains by name.
    for (giver, taker, giver_goes_on) in
        [("orders", "billing", true), ("catalog", "parcels", false)]
    {
        let node = Node::start().await;
        node.install(
            1,
            &[
                graph(giver, &given(SHOP)),
                graph(taker, &[]),
                forwarding("middle", "kept"),
            ],
        )
        .await;
        node.start_ingestors().await;

        node.fail_passes_over("middle");
        let emptied = ScheduledDomain::new(domain(giver), test_event_relays(&[]), Vec::new());
        let revision = [
            emptied,
            graph(taker, &claimed(SHOP, Reader::Here)),
            forwarding("middle", "other"),
        ];
        node.fail_install(2, &revision, &[]).await;
        if giver_goes_on {
            assert_eq!(node.answers(SHOP), given_answers(giver));
            assert!(node.accepts(&node.route(SHOP, "/given"), 1).await);
        } else {
            assert_eq!(node.answers(SHOP), given_unavailable());
        }
        assert_eq!(
            node.runtime.held_hostnames(),
            hostnames(&[SHOP]),
            "the certificate stays with the routes"
        );

        node.let_pass("middle");
        node.install(2, &revision).await;
        assert_eq!(node.runtime.held_hostnames(), BTreeSet::new());
        node.start_ingestors().await;
        assert_eq!(node.answers(SHOP), claimed_answers(taker));
        assert!(node.accepts(&node.route(SHOP, "/claimed"), 2).await);
        node.runtime.shutdown().await;
    }
}

/// The pass that takes away what a previous owner kept running can fail, once the hostname has
/// passed on. The revision then still has something to install, whoever asks, until a pass
/// succeeds.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_failed_pass_after_the_switch_leaves_the_revision_unfinished() {
    /// `graph` with a junction that reads its relay `events`, which `place` runs.
    fn with_forwarding(graph: ScheduledDomain, place: Option<&ClusterNodeName>) -> ScheduledDomain {
        let mut nodes = test_event_relays(&["forwarded"]);
        nodes.push(
            test_junction("forward", "events", "forwarded")
                .placed_on(place.cloned(), place.cloned().into_iter().collect()),
        );
        extended(graph, nodes)
    }

    let node = Node::start().await;
    node.install(
        1,
        &[
            with_forwarding(graph("orders", &given(SHOP)), Some(&node.name)),
            graph("billing", &[]),
        ],
    )
    .await;
    node.start_ingestors().await;

    // The revision places the junction on no node, so this one stops it once nothing needs it here.
    let revision = [
        with_forwarding(graph("orders", &[]), None),
        graph("billing", &claimed(SHOP, Reader::Here)),
    ];
    node.install(2, &revision).await;
    assert_eq!(node.switch(2).await, switched(&[SHOP]));

    node.fail_passes_over("orders");
    node.fail_install(2, &revision, &[]).await;
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    assert!(node.accepts(&node.route(SHOP, "/claimed"), 1).await);
    assert_eq!(node.switch(2).await, HostnameSwitch::Unfinished);
    assert_eq!(node.applied_in_full("orders"), Some(1));

    node.let_pass("orders");
    node.install(2, &revision).await;
    assert_eq!(node.switch(2).await, HostnameSwitch::Settled);
    assert_eq!(node.applied_in_full("orders"), Some(2));
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    node.runtime.shutdown().await;
}

/// A statement that rewires the previous owner, while the hostname still waits for its next one,
/// first ends the ingestors that answer it. What they admitted reaches the relay before the relay
/// closes for the statement. They do not start again, and the hostname goes to its next owner with
/// the revision that places it here.
#[nervix_primitives::test]
async fn a_statement_that_rewires_the_previous_owner_first_ends_what_still_answers() {
    for purpose in [
        EntityGatePurpose::ModelAlteration,
        EntityGatePurpose::PartitionChange,
    ] {
        let node = Node::start().await;
        node.install(1, &[graph("orders", &given(SHOP)), graph("billing", &[])])
            .await;
        node.start_ingestors().await;
        let mut events = node.events_of("orders").await;
        node.install(
            2,
            &[
                graph("orders", &[]),
                graph("billing", &claimed(SHOP, Reader::Elsewhere)),
            ],
        )
        .await;
        assert_eq!(node.switch(2).await, HostnameSwitch::Waiting);
        assert_eq!(node.answers(SHOP), given_answers("orders"));

        let route = node.route(SHOP, "/given");
        let permit = FilledCpuPlace::fill(&node.executor, CpuSemaphore::DataPath).await;
        let mut request = std::pin::pin!(node.accepts(&route, 7));
        node.until_it_waits_for_a_permit(request.as_mut()).await;
        let mut engagement = std::pin::pin!(node.engage_gates("orders", purpose));
        nervix_primitives::time::timeout(Duration::from_secs(10), async {
            while route.bindings()[0].intake().is_some() {
                assert!(futures_util::poll!(engagement.as_mut()).is_pending());
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the statement closes the previous owner's intake");
        assert!(futures_util::poll!(engagement.as_mut()).is_pending());
        assert!(futures_util::poll!(request.as_mut()).is_pending());
        assert!(
            !node.holds_producers("orders"),
            "the relay still takes the request that its ingestor admitted"
        );

        permit.release().await;
        let (accepted, coordination) = futures_util::join!(request, engagement);
        assert!(accepted);
        assert!(node.holds_producers("orders"));
        assert_eq!(next_events(&mut events, 1).await, BTreeSet::from([7]));

        node.start_ingestors().await;
        assert_eq!(node.running_ingestors(), BTreeSet::new());
        assert_eq!(node.answers(SHOP), given_unavailable());

        node.release_gates("orders", &coordination).await;
        let revision = [
            graph("orders", &[]),
            graph("billing", &claimed(SHOP, Reader::Here)),
        ];
        node.install(3, &revision).await;
        assert_eq!(
            node.runtime.held_hostnames(),
            BTreeSet::new(),
            "nobody is left that the hostname could stay with"
        );
        assert_eq!(node.switch(3).await, HostnameSwitch::Settled);
        node.start_ingestors().await;
        assert_eq!(node.answers(SHOP), claimed_answers("billing"));
        node.runtime.shutdown().await;
    }
}

/// An operator can take the change back after a statement already ended the previous owner's
/// ingestors. The domain declares them again, so they start anew.
#[nervix_primitives::test]
async fn a_previous_owner_that_gets_its_hostname_back_after_a_statement_answers_again() {
    let node = Node::start().await;
    let before = [graph("orders", &given(SHOP)), graph("billing", &[])];
    node.install(1, &before).await;
    node.start_ingestors().await;
    let running = node.running_ingestors();
    node.install(
        2,
        &[
            graph("orders", &[]),
            graph("billing", &claimed(SHOP, Reader::Elsewhere)),
        ],
    )
    .await;
    let coordination = node
        .engage_gates("orders", EntityGatePurpose::ModelAlteration)
        .await;
    node.release_gates("orders", &coordination).await;
    assert_eq!(node.answers(SHOP), given_unavailable());

    node.install(3, &before).await;
    node.start_ingestors().await;
    assert_eq!(node.running_ingestors(), running);
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert!(node.accepts(&node.route(SHOP, "/given"), 1).await);
    node.runtime.shutdown().await;
}

/// A planned move of the previous owner's units rewires nothing, so the hostname stays with it
/// through the move.
#[nervix_primitives::test]
async fn a_planned_move_leaves_a_hostname_with_its_previous_owner() {
    let node = Node::start().await;
    node.install(1, &[graph("orders", &given(SHOP)), graph("billing", &[])])
        .await;
    node.start_ingestors().await;
    node.install(
        2,
        &[
            graph("orders", &[]),
            graph("billing", &claimed(SHOP, Reader::Elsewhere)),
        ],
    )
    .await;

    let coordination = node
        .engage_gates("orders", EntityGatePurpose::OwnershipHandoff)
        .await;
    assert!(node.holds_producers("orders"));
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    node.release_gates("orders", &coordination).await;
    assert!(node.accepts(&node.route(SHOP, "/given"), 1).await);
    node.runtime.shutdown().await;
}

/// A later revision changes the previous owner too, and its pass fails before it reaches the domain.
/// A statement still ends what the domain answers with.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_statement_ends_what_still_answers_in_a_domain_that_is_behind() {
    let node = Node::start().await;
    node.install(
        1,
        &[
            forwarding("attic", "kept"),
            graph("orders", &given(SHOP)),
            graph("billing", &[]),
        ],
    )
    .await;
    node.start_ingestors().await;
    let next_owner = graph("billing", &claimed(SHOP, Reader::Elsewhere));
    node.install(
        2,
        &[
            forwarding("attic", "kept"),
            graph("orders", &[]),
            next_owner.clone(),
        ],
    )
    .await;

    // The pass takes the domains by name, so it ends at attic.
    node.fail_passes_over("attic");
    let revision = [
        forwarding("attic", "other"),
        graph("orders", &shared(DEPOT, "yard")),
        next_owner,
    ];
    node.fail_install(3, &revision, &[]).await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert!(node.accepts(&node.route(SHOP, "/given"), 1).await);

    let coordination = node
        .engage_gates("orders", EntityGatePurpose::ModelAlteration)
        .await;
    node.start_ingestors().await;
    assert_eq!(node.running_ingestors(), BTreeSet::new());
    assert_eq!(node.answers(SHOP), given_unavailable());

    node.release_gates("orders", &coordination).await;
    node.let_pass("attic");
    node.install(3, &revision).await;
    node.start_ingestors().await;
    assert_eq!(
        node.running_ingestors(),
        BTreeSet::from(["orders/yard".to_string()])
    );
    assert_eq!(
        node.answers(SHOP),
        vec![
            "/shared unavailable",
            "/given missing",
            "/claimed unavailable",
            "/idle missing",
        ],
        "the hostname went to its next owner, which runs elsewhere"
    );
    node.runtime.shutdown().await;
}

/// The cluster plans every move of a unit against the revision it committed. A domain that goes on
/// answering a hostname it gave up takes part in those moves on this node too, and so does one that
/// got the hostname back.
#[nervix_primitives::test]
async fn a_previous_owners_units_are_owned_as_the_revision_commits_them() {
    let events = NodeUnitRef::new(
        NodeRef::new(ModelKind::Relay, named::<ModelName>("events")),
        Unit::SINGLE,
    );
    let committed = |graph: &ScheduledDomain| {
        ExecutionRevision::from_scheduled(graph)
            .expect("the fixture schedules a complete revision")
            .ownership_base(&events)
    };
    let node = Node::start().await;
    let installed = || {
        let execution = node.runtime.inner.executions.get(&domain("orders"));
        execution
            .expect("orders runs")
            .revision
            .ownership_base(&events)
    };
    let before = [graph("orders", &given(SHOP)), graph("billing", &[])];
    let after = [
        graph("orders", &[]),
        graph("billing", &claimed(SHOP, Reader::Here)),
    ];
    assert_ne!(committed(&before[0]), committed(&after[0]));

    node.install(1, &before).await;
    node.start_ingestors().await;
    assert_eq!(installed(), committed(&before[0]));
    node.install(2, &after).await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert_eq!(installed(), committed(&after[0]));
    node.install(3, &before).await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert_eq!(installed(), committed(&before[0]));
    node.runtime.shutdown().await;
}
