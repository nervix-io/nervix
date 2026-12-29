//! Relay subscription publication and retained-branch visibility tests.
//!
//! Layer: test harness.
//! - **Owns.** Subscriber teardown, attachment and branch inspection regressions.
//! - **Depends on.** The production relay boundary and its shared native fixtures.
//! - **Must not know.** External transport drivers or client presentation behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::runtime::parametrizer_partition::FollowedBranch;

/// The two ways a node hands a batch on to its readers.
#[derive(Debug, Clone, Copy)]
enum HandedOnBy {
    /// The relay's owner runs on this node.
    Owner,
    /// The owner runs on another node, which routed the batch here.
    RoutedDelivery,
}

impl HandedOnBy {
    const EACH: [Self; 2] = [Self::Owner, Self::RoutedDelivery];

    async fn hand_on(self, relay: &RelayUnderTest, batch: &RelayRecordBatch) -> bool {
        match self {
            Self::Owner => relay.send(batch).await.is_ok(),
            Self::RoutedDelivery => relay
                .route_with_sessions(
                    batch,
                    &[routed_to("consumer", AckMode::Attached)],
                    nervix_interconnect::RoutedSessions::ReadAlong,
                )
                .await
                .is_ok(),
        }
    }
}

/// Whoever looks for the reason why a stream is stuck watches its relay, so a session gets the
/// batch that a runtime consumer has not taken yet while the consumer still holds its place.
#[nervix_primitives::test]
async fn a_session_gets_the_batch_that_a_runtime_consumer_has_no_room_for() {
    for handed_on_by in HandedOnBy::EACH {
        let relay = RelayUnderTest::with_places(nonzero!(2usize));
        let mut session = relay.services.subscription_receiver();
        let mut consumer = relay.reader("consumer", AckMode::Attached);
        assert!(
            handed_on_by.hand_on(&relay, &quiesce_test_batch()).await,
            "{handed_on_by:?}: both readers have room for a first batch"
        );
        session
            .recv()
            .await
            .expect("the session reads the first batch");

        assert!(
            handed_on_by.hand_on(&relay, &quiesce_test_batch()).await,
            "{handed_on_by:?}: a second place lets another batch enter while the first waits"
        );
        assert!(
            matches!(session.try_recv(), RelayTryRecv::Batch(_)),
            "{handed_on_by:?}: the session gets the second batch while the consumer still holds \
             the first"
        );

        let third = quiesce_test_batch();
        let mut waiting = std::pin::pin!(handed_on_by.hand_on(&relay, &third));
        assert!(
            futures_util::poll!(&mut waiting).is_pending(),
            "{handed_on_by:?}: the consumer still occupies every place in the part"
        );

        consumer
            .recv()
            .await
            .expect("the consumer takes the first batch");
        assert!(
            timeout(Duration::from_secs(1), waiting)
                .await
                .expect("the consumer freed a place"),
            "{handed_on_by:?}: the third batch enters once a place opens"
        );
        consumer
            .recv()
            .await
            .expect("the consumer reads the second batch");
        consumer
            .recv()
            .await
            .expect("the consumer reads the third batch");
    }
}

/// A session that reads nothing holds back the next batch for its branch through the relay part's
/// shared places, while the branch stops counting the batch as soon as its runtime consumers finish
/// with it.
#[nervix_primitives::test]
async fn a_session_that_reads_nothing_holds_back_the_next_batch_but_no_branch() {
    for handed_on_by in HandedOnBy::EACH {
        let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
        let mut session = relay.services.subscription_receiver();
        let mut consumer = relay.reader("consumer", AckMode::Attached);

        let acme = counted_branch("acme");
        let (mut acks, completion) = AckSet::root();
        acks.hold(
            acme.start(WorkOrigin::Accepted)
                .expect("a living branch takes input"),
        );
        let first = RelayRecordBatch::single(
            test_schema(&[("value", ParseAsType::I64)]),
            None,
            test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
            acks.clone(),
        )
        .expect("one row of the relay's schema forms a batch");
        assert!(
            handed_on_by.hand_on(&relay, &first).await,
            "{handed_on_by:?}: both readers have room for a first batch"
        );
        acks.ack_success();
        drop(acks);
        drop(first);

        let taken = timeout(Duration::from_secs(1), consumer.recv())
            .await
            .expect("the consumer does not wait for the session")
            .expect("the consumer takes the first batch");
        assert!(
            acme.read().accepted,
            "{handed_on_by:?}: the consumer has the batch in motion in its branch"
        );
        taken.ack_success();
        drop(taken);
        assert!(
            !acme.read().accepted,
            "{handed_on_by:?}: the branch does not wait for the session"
        );
        assert_eq!(
            timeout(Duration::from_secs(1), completion.wait())
                .await
                .expect("the runtime consumer settled the batch"),
            AckOutcome::Ack
        );

        let second = quiesce_test_batch();
        let mut handing_on = std::pin::pin!(handed_on_by.hand_on(&relay, &second));
        assert!(
            futures_util::poll!(&mut handing_on).is_pending(),
            "{handed_on_by:?}: the unread session still holds the part's only place"
        );

        session
            .recv()
            .await
            .expect("the session reads the first batch");
        assert!(
            timeout(Duration::from_secs(1), handing_on)
                .await
                .expect("the session freed the part's place"),
            "{handed_on_by:?}: the second batch enters once the session reads"
        );
        consumer
            .recv()
            .await
            .expect("the consumer reads the second batch");
        session
            .recv()
            .await
            .expect("the session reads the second batch");
    }
}

/// A schedule declaring `notifications` over one `user_id` field, or no relay at all.
fn notification_schedule(domain: &DomainName, relay: Option<bool>) -> ScheduledDomain {
    let schema = named::<SchemaName>("notification");
    let mut nodes = Vec::new();
    if let Some(sensitive) = relay {
        nodes.push(scheduled_model(nervix_models::Model::Schema(
            CreateSchema {
                labels: Default::default(),
                name: schema.clone(),
                fields: vec![nervix_models::SchemaField {
                    name: named("user_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive,
                }],
            },
        )));
        nodes.push(scheduled_model(nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named("notifications"),
            schema,
            buffer: nonzero!(2usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        })));
    }
    ScheduledDomain::new(domain.clone(), nodes, Vec::new())
}

fn notification_definition(sensitive: bool) -> RelaySubscriptionDefinition {
    let schema = compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("notification"),
        fields: vec![nervix_models::SchemaField {
            name: named("user_id"),
            ty: ParseAsType::I64,
            optional: false,
            sensitive,
        }],
    });
    RelaySubscriptionDefinition::new(Arc::new(schema), ResolvedParametrization::unparametrized())
}

#[nervix_primitives::test]
async fn relay_rebuilds_end_subscribers_only_when_the_relay_rows_change() {
    let runtime = Runtime::default();
    let domain = domain("default");
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        unpaced_domain_state(domain.as_str()),
    )]));
    let node = ClusterNodeName::parse("node-1").expect("valid name");
    let relay = named::<RelayName>("notifications");
    let rebuild = |schedule: ScheduledDomain| {
        let runtime = runtime.clone();
        let domain = domain.clone();
        let node = node.clone();
        async move {
            runtime
                .rebuild_domain_from_schedule(&node, &domain, Some(schedule), true)
                .await
                .expect("the notification schedule builds");
        }
    };

    rebuild(notification_schedule(&domain, Some(false))).await;
    let mut public = runtime
        .subscribe_stream(&domain, &relay, &notification_definition(false))
        .await
        .expect("a subscriber describing the declared rows attaches");

    rebuild(notification_schedule(&domain, Some(false))).await;
    assert!(
        matches!(public.try_recv(), RelayTryRecv::Empty),
        "a rebuild that keeps the relay's rows keeps its subscribers"
    );

    rebuild(notification_schedule(&domain, Some(true))).await;
    assert!(
        timeout(Duration::from_secs(5), public.recv())
            .await
            .expect("a closed subscriber is woken")
            .is_none(),
        "a field that became sensitive ends every subscriber that announced it as public"
    );
    let refused = runtime
        .subscribe_stream(&domain, &relay, &notification_definition(false))
        .await
        .expect_err("the relay no longer has the public definition");
    assert!(matches!(
        refused.current_context(),
        RuntimeError::RelayRedefined { .. }
    ));
    let mut sensitive = runtime
        .subscribe_stream(&domain, &relay, &notification_definition(true))
        .await
        .expect("a subscriber describing the current rows attaches");

    rebuild(notification_schedule(&domain, None)).await;
    assert!(
        timeout(Duration::from_secs(5), sensitive.recv())
            .await
            .expect("a withdrawn subscriber is woken")
            .is_none(),
        "removing the relay ends its subscribers"
    );
    let refused = runtime
        .subscribe_stream(&domain, &relay, &notification_definition(true))
        .await
        .expect_err("the relay is gone");
    assert!(matches!(
        refused.current_context(),
        RuntimeError::RelayNotInstantiated { .. }
    ));
}

#[nervix_primitives::test]
async fn a_subscriber_cannot_attach_to_a_relay_this_node_does_not_declare() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("notifications");
    let not_instantiated = "relay 'notifications' in domain 'default' is not instantiated";

    let unrouted = runtime
        .subscribe_stream(&domain, &relay, &notification_definition(false))
        .await
        .expect_err("a domain without an execution routes no relay");
    assert_eq!(format!("{unrouted:#}"), not_instantiated);

    let mut routing = DomainRoutingSnapshot::default();
    routing
        .relay_services
        .insert(relay.clone(), test_relay_boundary_services());
    install_test_domain_execution(&runtime, &domain, Vec::new(), routing);
    let undeclared = runtime
        .subscribe_stream(&domain, &relay, &notification_definition(false))
        .await
        .expect_err("a relay boundary that declares no definition admits no subscriber");
    assert_eq!(format!("{undeclared:#}"), not_instantiated);
}

/// The parametrization the relays of the following tests declare: tenant branches of the
/// parametrizer `test_branch`.
fn tenant_parametrization() -> ResolvedParametrization {
    test_named_parametrization("test_branch", &[("tenant", ParseAsType::String)])
}

#[nervix_primitives::test]
async fn the_console_lists_the_branches_the_partition_table_holds_for_the_relay() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named::<RelayName>("orders");
    let beta = string_branch_key("tenant", "beta");
    let acme = string_branch_key("tenant", "acme");
    runtime.install_test_branch_partition(
        &domain,
        &named("test_branch"),
        Unit::SINGLE,
        named("node-1"),
        [
            (acme.clone().expect("a concrete key"), 1),
            (beta.clone().expect("a concrete key"), 2),
        ],
    );
    install_test_domain_execution(
        &runtime,
        &domain,
        Vec::new(),
        DomainRoutingSnapshot {
            relay_services: HashMap::from_iter([(relay.clone(), test_relay_boundary_services())]),
            relay_parametrizations: HashMap::from_iter([(relay.clone(), tenant_parametrization())]),
            ..DomainRoutingSnapshot::default()
        },
    );

    let listed = runtime
        .dataflow_relay_branch_statistics(&domain, &relay)
        .into_iter()
        .map(|statistics| statistics.branch)
        .collect::<Vec<_>>();

    let mut expected = [&acme, &beta]
        .into_iter()
        .map(|key| {
            key.as_ref()
                .expect("the test keys are concrete")
                .fingerprint()
                .to_string()
        })
        .collect::<Vec<_>>();
    expected.sort();
    assert_eq!(
        listed, expected,
        "branches are listed by the fingerprints of their keys, in fingerprint order"
    );
    assert!(
        runtime
            .dataflow_relay_branch_statistics(&domain, &named("absent"))
            .is_empty()
    );
}

#[nervix_primitives::test]
async fn an_unscheduled_materialized_record_is_visible_only_while_its_partition_holds_the_branch() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("notifications");
    let untracked = named::<RelayName>("untracked");
    publish_state_identity(&runtime, &domain, ModelKind::Relay, &relay);
    publish_state_identity(&runtime, &domain, ModelKind::Relay, &untracked);
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    let partition = runtime.install_test_branch_partition(
        &domain,
        &named("test_branch"),
        Unit::SINGLE,
        named("node-1"),
        [(acme.clone().expect("a concrete key"), 1)],
    );
    install_test_domain_execution(
        &runtime,
        &domain,
        tenant_parametrizer_schedule(),
        DomainRoutingSnapshot::default(),
    );
    let routing = DomainRoutingSnapshot {
        relay_services: [(relay.clone(), test_relay_boundary_services())]
            .into_iter()
            .collect(),
        relay_parametrizations: [(relay.clone(), tenant_parametrization())]
            .into_iter()
            .collect(),
        ..DomainRoutingSnapshot::default()
    };
    let placement_of = |relay: &RelayName| {
        runtime
            .state_placement(
                &domain,
                RuntimeStateKind::MaterializedRelay,
                ModelKind::Relay,
                relay,
                None,
            )
            .expect("the relay's state identity is published")
    };

    let placement = placement_of(&relay);
    assert!(runtime.materialized_stream_key_is_visible(Some(&routing), &placement, &acme));
    assert!(!runtime.materialized_stream_key_is_visible(Some(&routing), &placement, &beta));
    assert!(
        runtime.materialized_stream_key_is_visible(
            Some(&routing),
            &placement_of(&untracked),
            &beta
        ),
        "a relay this node does not route restricts nothing"
    );
    partition.publish(
        2,
        [(
            acme.clone().expect("a concrete key"),
            1,
            nervix_interconnect::BranchDecisionKind::Remove,
        )],
    );
    assert!(!runtime.materialized_stream_key_is_visible(Some(&routing), &placement, &acme));
}

#[nervix_primitives::test]
async fn a_payload_for_a_relay_this_node_has_not_instantiated_names_its_domain_and_relay() {
    let runtime = Runtime::default();
    let relay = named::<RelayName>("incoming");
    let installed = domain("installed");
    install_unpaced_test_domain(&runtime, &installed);
    let batch_ipc = test_schema(&[("value", ParseAsType::I64)])
        .batch_from_test_rows([[("value".to_string(), RuntimeValue::I64(1))]])
        .expect("batch should build")
        .encode_arrow_ipc(runtime.executor())
        .await
        .expect("batch ipc should serialize");
    let payload = |route, target: &DomainName| RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [1; 16],
            sequence: 0,
        },
        route,
        domain: target.clone(),
        relay: relay.clone(),
        unit: Unit::SINGLE,
        branch: None,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: batch_ipc.clone(),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: None,
    };

    let absent = domain("absent");
    let stream = match runtime
        .receive_from_test(payload(
            RelayPayloadRoute::Ingress { installed_by: None },
            &absent,
        ))
        .await
    {
        Ok(()) => panic!("a stream payload needs its domain on this node"),
        Err(error) => error,
    };
    assert_eq!(
        stream.to_string(),
        "relay 'incoming' in domain 'absent' is not instantiated"
    );
    for target in [&absent, &installed] {
        let fanout = match runtime
            .receive_from_test(payload(
                RelayPayloadRoute::SubscriptionFanout(SessionHandOver::Awaited),
                target,
            ))
            .await
        {
            Ok(()) => panic!("a subscription payload needs its relay instantiated"),
            Err(error) => error,
        };
        assert_eq!(
            fanout.to_string(),
            format!(
                "relay 'incoming' in domain '{}' is not instantiated",
                target.as_str()
            )
        );
    }

    let passive = DomainRoutingSnapshot {
        passive_only: true,
        ..DomainRoutingSnapshot::default()
    };
    let without_schema = DomainRoutingSnapshot {
        relay_services: HashMap::from_iter([(relay.clone(), test_relay_boundary_services())]),
        ..DomainRoutingSnapshot::default()
    };
    for routing in [passive, DomainRoutingSnapshot::default(), without_schema] {
        let target = match runtime.remote_stream_target(&routing, &installed, &relay) {
            Ok(_) => panic!("a relay this node does not run is not a remote stream target"),
            Err(error) => error,
        };
        assert_eq!(
            target.to_string(),
            "relay 'incoming' in domain 'installed' is not instantiated"
        );
    }
}

/// A follower reads a branch its table holds at once. A branch its table lacks counts as removed
/// only once the partition's owner confirms it: with no owner reachable from this runtime the
/// answer is unknown, so it never authorizes dropping a value. DESCRIBE reports a relay's branch as
/// existing exactly while the table holds it, and an unparametrized relay's one instance always.
#[nervix_primitives::test]
async fn a_follower_asks_the_owner_before_a_branch_its_table_lacks_counts_as_removed() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let parametrizer = named::<ParametrizerName>("test_branch");
    let orders = named::<RelayName>("orders");
    let events = named::<RelayName>("events");
    let acme = string_branch_key("tenant", "acme").expect("a concrete key");
    let beta = string_branch_key("tenant", "beta").expect("a concrete key");
    let partition = runtime.install_test_branch_partition(
        &domain,
        &parametrizer,
        Unit::SINGLE,
        named("node-1"),
        [(acme.clone(), 1)],
    );
    install_test_domain_execution(
        &runtime,
        &domain,
        tenant_parametrizer_schedule(),
        DomainRoutingSnapshot {
            relay_services: HashMap::from_iter([
                (orders.clone(), test_relay_boundary_services()),
                (events.clone(), test_relay_boundary_services()),
            ]),
            relay_parametrizations: HashMap::from_iter([(
                orders.clone(),
                tenant_parametrization(),
            )]),
            ..DomainRoutingSnapshot::default()
        },
    );

    assert_eq!(
        runtime.follow_branch(&domain, &parametrizer, &acme).await,
        FollowedBranch::Held(1)
    );
    assert_eq!(
        runtime.follow_branch(&domain, &parametrizer, &beta).await,
        FollowedBranch::Unknown,
        "a table without the key asks its owner, and no owner answers this runtime"
    );
    let exists = |relay: &RelayName, key: Option<BranchKey>| {
        runtime
            .describe_local_stream_exists(&domain, relay, &key)
            .expect("the relay is instantiated")
    };
    assert!(exists(&orders, Some(acme.clone())));
    assert!(!exists(&orders, Some(beta)));
    assert!(
        exists(&events, None),
        "an unparametrized relay's one instance exists as long as the relay"
    );
    assert!(!exists(&events, Some(acme.clone())));
    partition.publish(2, [(acme.clone(), 1, BranchDecisionKind::Remove)]);
    assert!(
        !exists(&orders, Some(acme)),
        "a branch the table removed no longer exists in the relay"
    );
}
