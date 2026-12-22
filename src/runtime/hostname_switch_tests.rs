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
    ClusterSchedule, CommandExecutionReference, DomainStatus, DomainStop, DomainStopping,
    OperatorStopRequest, ParseAsType, ScheduledDomain, Timestamp,
};

use super::*;
use crate::runtime::hostname_fixtures::{
    DEPOT, Node, PATHS, Reader, SHOP, claimed, claimed_answers, given, given_answers, graph,
    hostnames, running_domains,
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

    /// Switches the hostnames that the installed `revision` holds, where their next owners can run.
    async fn switch(&self, revision: u64) -> BTreeSet<String> {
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
        assert_eq!(node.switch(1).await, BTreeSet::new());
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

        assert_eq!(node.switch(2).await, hostnames(&[SHOP]));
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
        assert_eq!(node.switch(2).await, BTreeSet::new());
        node.runtime.shutdown().await;
    }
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
    assert_eq!(node.switch(2).await, BTreeSet::new());
    node.start_ingestors().await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert!(node.accepts(&node.route(SHOP, "/given"), 1).await);
    assert_eq!(
        node.runtime.latest_applied_runtime_revision(),
        Some(2),
        "nobody waits for this node to apply the revision"
    );
    {
        let applied = node.runtime.inner.applied_runtime_revisions.borrow();
        assert_eq!(
            applied.latest_of(&domain("orders")),
            Some(1),
            "orders still runs what the revision drops"
        );
        assert_eq!(applied.latest_of(&domain("billing")), Some(2));
    }

    let revision = [
        graph("orders", &[]),
        graph("billing", &claimed(SHOP, Reader::Here)),
    ];
    node.install(3, &revision).await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert_eq!(node.switch(3).await, hostnames(&[SHOP]));
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    node.install(3, &revision).await;
    node.start_ingestors().await;
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    assert_eq!(
        node.runtime
            .inner
            .applied_runtime_revisions
            .borrow()
            .latest_of(&domain("orders")),
        Some(3)
    );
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
    assert_eq!(node.switch(2).await, hostnames(&[SHOP]));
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
    assert_eq!(node.switch(3).await, hostnames(&[DEPOT]));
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
    nervix_primitives::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(futures_util::poll!(request.as_mut()).is_pending());
            // The fixture's own job waits too.
            let waiting = node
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

    assert_eq!(node.switch(2).await, hostnames(&[SHOP]));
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
    node.runtime
        .switch_held_hostnames(2)
        .await
        .expect_err("an ingestor without its endpoint cannot start");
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
    assert_eq!(node.switch(2).await, hostnames(&[SHOP]));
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
    assert_eq!(node.switch(3).await, BTreeSet::new());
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
        BTreeSet::new(),
        "the activation of an older revision switches nothing"
    );
    assert_eq!(node.answers(SHOP), given_answers("orders"));

    assert_eq!(node.switch(3).await, hostnames(&[SHOP]));
    assert_eq!(node.answers(SHOP), claimed_answers("parcels"));
    node.install(3, &revision).await;
    node.start_ingestors().await;
    assert_eq!(node.answers(SHOP), claimed_answers("parcels"));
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

/// A pass that fails on a later domain has already changed the giver and its successor. Its routes
/// stay as they were, whole, and the pass that succeeds prepares the switch.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_failed_pass_leaves_the_hostname_whole_with_its_previous_owner() {
    /// A domain whose junction sends what it reads into `target`.
    fn forwarding(target: &str) -> ScheduledDomain {
        let mut nodes = test_event_relays(&["events", "kept", "other"]);
        nodes.push(test_junction("forward", "events", target));
        ScheduledDomain::new(domain("stock"), nodes, Vec::new())
    }

    let node = Node::start().await;
    node.install(
        1,
        &[
            graph("orders", &given(SHOP)),
            graph("billing", &[]),
            forwarding("kept"),
        ],
    )
    .await;
    node.start_ingestors().await;

    // The pass takes the domains by name, so it reaches stock last.
    let faults = &node.runtime.inner.fault_injection;
    faults.fail_entity_swaps_while_replacing_on(
        &node.name,
        &domain("stock"),
        NodeRef::new(ModelKind::Junction, named::<ModelName>("forward")),
    );
    let revision = [
        graph("orders", &[]),
        graph("billing", &claimed(SHOP, Reader::Here)),
        forwarding("other"),
    ];
    let failure = node
        .try_install(2, &revision, &[])
        .await
        .expect_err("the swap in stock fails the pass");
    assert!(
        format!("{failure:#}").contains("injected entity-level schedule apply failure"),
        "the pass fails on the injected failure alone: {failure:#}"
    );
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert_eq!(
        node.switch(2).await,
        BTreeSet::new(),
        "a revision that was not installed switches nothing"
    );
    assert!(node.accepts(&node.route(SHOP, "/given"), 1).await);

    faults.clear_entity_swap_failures_on(&node.name, &domain("stock"));
    node.install(2, &revision).await;
    assert_eq!(node.answers(SHOP), given_answers("orders"));
    assert_eq!(node.switch(2).await, hostnames(&[SHOP]));
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    node.install(2, &revision).await;
    assert_eq!(node.answers(SHOP), claimed_answers("billing"));
    node.runtime.shutdown().await;
}
