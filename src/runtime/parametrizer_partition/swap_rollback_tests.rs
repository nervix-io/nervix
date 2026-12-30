//! What a failed schedule swap leaves of parametrizer partitions while keys move between them.
//!
//! Layer: test harness.
//! - **Owns.** The red-first owner proofs that a failed partition-count swap on a claimant's node
//!   never loses a key whose takeover raced the swap, and that a failed second topic growth never
//!   leaves the first transition's published holdings withdrawn.
//! - **Depends on.** The production schedule swap, rollback, partition owner, holdings registry
//!   and loopback interconnect transport.
//! - **Must not know.** Cluster consensus or how the leader schedules retries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
    time::Duration,
};

use nervix_execution::Executor;
use nervix_interconnect::{
    BranchClaimRequest, BranchExchangeRefusal, BranchPlaceMode, BranchPublicationResponse,
    BranchTablePageRequest, PartitionClaimSubject, PartitionTransitionAnswer,
    PartitionTransitionRequest, PartitionTransitionResponse, Transport,
};
use nervix_models::{
    ClusterSchedule, CreateParametrizer, CreateRelay, CreateSchema, DataPlaneSettingOverrides,
    DataPlaneSettings, ExternalPartition, InheritedPartitionOrigin, MaterializedRelayState, Model,
    NodeSchedule, NodeUnitRef, ParametrizerPartitionEpoch, ParametrizerPartitions, ParseAsType,
    PartitionTransition, RelayName, RelayParametrization, ResolvedParametrization,
    ResolvedParametrizerPartitions, ScheduledDomain, SchemaField,
};
use nonzero_ext::nonzero;

use super::{
    tests::{at, tenant},
    *,
};
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    registry::{EntitySwapExecution, StateLeftBehind, SwapStopOrder},
    runtime::{
        RuntimeEnvironment, RuntimeSettings,
        test_fixtures::{
            attach_loopback_cluster_over, connect_transports, domain, named, scheduled_model,
            unpaced_domain_state,
        },
    },
    runtime_schema::RuntimeValue,
};

fn quiet_settings() -> RuntimeSettings {
    let mut settings = RuntimeSettings::resolve(Some(Duration::from_secs(3_600)), None)
        .expect("runtime settings resolve");
    settings.data_plane = DataPlaneSettings::resolve(DataPlaneSettingOverrides {
        branch_expiration_scan: Some(Duration::from_secs(3_600)),
        ..Default::default()
    })
    .expect("positive scan interval resolves");
    settings
}

fn tenant_key_schema() -> CreateSchema {
    CreateSchema {
        labels: Default::default(),
        name: named("tenant_key"),
        fields: vec![SchemaField {
            name: named("tenant"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        }],
    }
}

fn build_runtime() -> (Runtime, tempfile::TempDir) {
    let directory = tempfile::tempdir().expect("state tempdir opens");
    let database = fjall::Database::builder(directory.path())
        .open()
        .expect("state database opens");
    let environment = RuntimeEnvironment {
        db: Some(database),
        ..RuntimeEnvironment::transient(Executor::default())
    };
    let runtime = Runtime::with_environment(environment, quiet_settings())
        .expect("runtime opens with state store");
    (runtime, directory)
}

async fn wire_node(
    node: &ClusterNodeName,
    runtime: &Runtime,
    transport: &Transport,
    members: &BTreeSet<ClusterNodeName>,
) {
    attach_loopback_cluster_over(runtime, node, transport.clone()).await;
    transport.replace_live_nodes(members);
    let page_rt = runtime.clone();
    transport
        .register_handler::<BranchTablePageRequest, _, _>(move |_context, request| {
            let page_rt = page_rt.clone();
            async move {
                let result = page_rt.answer_branch_table_page(&request);
                BranchOwnershipResponse {
                    result: result.map_err(BranchExchangeRefusal::Operation),
                }
            }
        })
        .expect("branch table page handler registers once");
    let owner_rt = runtime.clone();
    transport
        .register_handler::<BranchOwnershipRequest, _, _>(move |context, request| {
            let owner_rt = owner_rt.clone();
            let peer = context.peer_node_id().clone();
            async move {
                let result = owner_rt.answer_branch_ownership(&peer, request).await;
                BranchOwnershipResponse {
                    result: result.map_err(BranchExchangeRefusal::Operation),
                }
            }
        })
        .expect("branch ownership handler registers once");
    let pub_rt = runtime.clone();
    transport
        .register_handler::<BranchPublicationRequest, _, _>(move |context, request| {
            let pub_rt = pub_rt.clone();
            let peer = context.peer_node_id().clone();
            async move {
                let result = pub_rt.answer_branch_publication(&peer, request).await;
                BranchPublicationResponse {
                    result: result.map_err(BranchExchangeRefusal::Operation),
                }
            }
        })
        .expect("branch publication handler registers once");
    let transition_rt = runtime.clone();
    transport
        .register_handler::<BranchClaimRequest, _, _>(
            move |_context, BranchClaimRequest(request)| {
                let transition_rt = transition_rt.clone();
                async move {
                    let result = transition_rt.answer_partition_transition(request).await;
                    PartitionTransitionResponse { result }
                }
            },
        )
        .expect("branch claim handler registers once");
    runtime.sync_domains(&BTreeMap::from([(
        domain("default"),
        unpaced_domain_state("default"),
    )]));
}

fn place_split_units(mut node: NodeSchedule, unit_count: u16) -> NodeSchedule {
    let units: Vec<Unit> = (0..unit_count)
        .map(|idx| Unit::partition(u32::from(idx)))
        .collect();
    node = node.with_units(&units);
    for idx in 0..unit_count {
        let unit = Unit::partition(u32::from(idx));
        let owner: ClusterNodeName = if idx < 4 {
            named("node-1")
        } else {
            named("node-2")
        };
        node.placement
            .place_unit(unit, Some(owner.clone()), vec![owner]);
    }
    node
}

fn direct_split_schedule(
    partitions: NonZeroU16,
    epoch: Option<ParametrizerPartitionEpoch>,
) -> ScheduledDomain {
    let key = tenant_key_schema();
    let resolved = ResolvedParametrization::parametrized(
        named("by_tenant"),
        key.clone(),
        ResolvedParametrizerPartitions::Direct(partitions),
    );
    let unit_count = epoch
        .as_ref()
        .and_then(|e| e.transition.as_ref())
        .map_or(partitions.get(), |t| {
            partitions.get().max(t.previous.count().get())
        });
    let parametrizer = place_split_units(
        scheduled_model(Model::Parametrizer(CreateParametrizer {
            labels: Default::default(),
            name: named("by_tenant"),
            schema: named("tenant_key"),
            ttl: "5m".to_string(),
            partitions: ParametrizerPartitions::Direct(partitions),
            max_branches: nonzero!(1024u64),
        }))
        .with_resolved_parametrization(Some(resolved)),
        unit_count,
    );

    let nodes = vec![scheduled_model(Model::Schema(key)), parametrizer];
    let schedule = ScheduledDomain::new(domain("default"), nodes, Vec::new());
    match epoch {
        Some(epoch) => {
            schedule.with_partition_epochs(BTreeMap::from([(named("by_tenant"), epoch)]))
        }
        None => schedule,
    }
}

fn inherited_schedule(
    partitions: NonZeroU16,
    epoch: Option<ParametrizerPartitionEpoch>,
) -> ScheduledDomain {
    let key = tenant_key_schema();
    let resolved = ResolvedParametrization::parametrized(
        named("by_tenant"),
        key.clone(),
        ResolvedParametrizerPartitions::Inherited(partitions),
    );
    let unit_count = epoch
        .as_ref()
        .and_then(|e| e.transition.as_ref())
        .map_or(partitions.get(), |t| {
            partitions.get().max(t.previous.count().get())
        });
    let units: Vec<Unit> = (0..unit_count)
        .map(|idx| Unit::partition(u32::from(idx)))
        .collect();
    let mut parametrizer = scheduled_model(Model::Parametrizer(CreateParametrizer {
        labels: Default::default(),
        name: named("by_tenant"),
        schema: named("tenant_key"),
        ttl: "5m".to_string(),
        partitions: ParametrizerPartitions::Inherited,
        max_branches: nonzero!(1024u64),
    }))
    .with_resolved_parametrization(Some(resolved))
    .with_units(&units);
    for unit in units {
        parametrizer
            .placement
            .place_unit(unit, Some(named("node-1")), vec![named("node-1")]);
    }
    let schedule = ScheduledDomain::new(
        domain("default"),
        vec![scheduled_model(Model::Schema(key)), parametrizer],
        Vec::new(),
    );
    match epoch {
        Some(epoch) => {
            schedule.with_partition_epochs(BTreeMap::from([(named("by_tenant"), epoch)]))
        }
        None => schedule,
    }
}

fn failing_swap_execution() -> EntitySwapExecution {
    EntitySwapExecution {
        entities: vec![NodeRef::new(
            ModelKind::Junction,
            named::<ModelName>("unplanned"),
        )],
        reassignments: Vec::new(),
        dynamic_updates: Vec::new(),
        state_purges: BTreeMap::new(),
        gate_relays: Vec::new(),
        forced_recovery_relays: Vec::new(),
        stop_order: SwapStopOrder::default(),
        state_left_behind: StateLeftBehind::default(),
    }
}

/// Shrinking from 8 to 4 partitions moves `beta` from partition 5 on `node-2` to partition 1 on
/// `node-1`. While `node-1`'s swap has installed epoch-2 partitions but has not yet committed,
/// a claim pass (or a remote place) must not take `beta` over and make `node-2` forget it before
/// a later swap step can still fail and roll `node-1` back.
#[nervix_primitives::test]
async fn a_failed_count_change_keeps_a_key_moved_from_another_node() {
    let authority = TestCertificateAuthority::generate();
    let node_1 = named::<ClusterNodeName>("node-1");
    let node_2 = named::<ClusterNodeName>("node-2");
    let members = BTreeSet::from([node_1.clone(), node_2.clone()]);

    let transport_1 = authority.interconnect("test", &node_1).await;
    let transport_2 = authority.interconnect("test", &node_2).await;
    let (rt_1, _dir_1) = build_runtime();
    let (rt_2, _dir_2) = build_runtime();
    wire_node(&node_1, &rt_1, &transport_1, &members).await;
    wire_node(&node_2, &rt_2, &transport_2, &members).await;
    connect_transports(&transport_1, &transport_2);

    let epoch_1 = direct_split_schedule(nonzero!(8u16), None);
    rt_1.apply_cluster_schedule(&node_1, &ClusterSchedule::from_iter([epoch_1.clone()]))
        .await
        .expect("node-1 installs 8 partitions");
    rt_2.apply_cluster_schedule(&node_2, &ClusterSchedule::from_iter([epoch_1]))
        .await
        .expect("node-2 installs 8 partitions");

    let beta = tenant("beta");
    let part_8 =
        RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(nonzero!(8u16)));
    let part_4 =
        RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(nonzero!(4u16)));
    assert_eq!(
        part_8.unit_of(&Some(beta.clone())).unwrap(),
        Unit::partition(5)
    );
    assert_eq!(
        part_4.unit_of(&Some(beta.clone())).unwrap(),
        Unit::partition(1)
    );

    let beta_subject_e1 = BranchPartitionSubject {
        domain: domain("default"),
        parametrizer: named("by_tenant"),
        unit: Unit::partition(5),
        epoch: PartitionEpochNumber::FIRST,
    };
    let placed_beta = rt_2
        .answer_branch_ownership(
            &node_2,
            BranchOwnershipRequest::Place {
                subject: beta_subject_e1,
                key: BranchKey::to_remote_key(&Some(beta.clone())),
                source: node_2.clone(),
                request: 1,
                mode: BranchPlaceMode::EvictBusy,
                accepted_at: at(1),
            },
        )
        .await
        .expect("node-2 places beta in partition 5");
    let BranchOwnershipAnswer::Placed {
        incarnation: original_incarnation,
        ..
    } = placed_beta
    else {
        panic!("expected Placed answer for beta");
    };

    let epoch_2_meta = ParametrizerPartitionEpoch {
        number: PartitionEpochNumber::FIRST.next(),
        partitions: ResolvedParametrizerPartitions::Direct(nonzero!(4u16)),
        transition: Some(PartitionTransition {
            previous: ResolvedParametrizerPartitions::Direct(nonzero!(8u16)),
        }),
    };
    let epoch_2 = direct_split_schedule(nonzero!(4u16), Some(epoch_2_meta));
    let epoch_2_rev =
        ExecutionRevision::from_scheduled(&epoch_2).expect("epoch 2 builds a revision");

    // node-2 applies epoch 2 cleanly first, so partition 5 publishes beta as misplaced -> unit 1.
    rt_2.apply_cluster_schedule(&node_2, &ClusterSchedule::from_iter([epoch_2.clone()]))
        .await
        .expect("node-2 installs epoch 2");

    // node-1 snapshots its epoch-1 services and installs epoch-2 partitions for a swap, before a
    // later step of the swap fails.
    let snapshot = rt_1.snapshot_parametrizer_partition_services(&domain("default"));
    rt_1.install_parametrizer_partitions_for_swap(&domain("default"), &epoch_2_rev, Some(&node_1))
        .await
        .expect("node-1 installs epoch-2 partitions for swap");

    // Simulate a maintenance claim pass and a Place request racing the uncommitted swap on node-1.
    // Even after followers are brought up to date, a swap-pending owner must neither claim beta
    // nor accept new placements before the local swap commits.
    let unit_1_e2_subject = BranchPartitionSubject {
        domain: domain("default"),
        parametrizer: named("by_tenant"),
        unit: Unit::partition(1),
        epoch: PartitionEpochNumber::FIRST.next(),
    };
    let unit_1_e2 = rt_1
        .branch_partition_service(&unit_1_e2_subject)
        .expect("epoch 2 partition 1 is installed during swap");
    let clock = rt_1
        .domain_clock_lifecycle(&domain("default"))
        .expect("domain clock exists");
    rt_1.tell_returned_followers(&unit_1_e2).await;
    rt_1.claim_moved_keys(&unit_1_e2, &clock).await;
    let rt2_p5_ref = DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            domain("default"),
            ModelKind::Parametrizer,
            ModelName::from(&named::<ParametrizerName>("by_tenant")),
        ),
        Unit::partition(5),
    );
    assert!(
        rt_2.unit_holdings(&rt2_p5_ref)
            .expect("node-2 partition 5 publishes epoch-2 holdings")
            .misplaced
            .contains_key(&beta.fingerprint()),
        "node-2 must still hold beta while node-1's swap is uncommitted"
    );
    let place_during_swap = rt_1
        .answer_branch_ownership(
            &node_2,
            BranchOwnershipRequest::Place {
                subject: unit_1_e2_subject.clone(),
                key: BranchKey::to_remote_key(&Some(beta.clone())),
                source: node_2.clone(),
                request: 2,
                mode: BranchPlaceMode::EvictBusy,
                accepted_at: at(2),
            },
        )
        .await;
    assert!(
        place_during_swap.is_err(),
        "a swap-pending partition owner must refuse placements until the local swap commits"
    );

    // A later step of node-1's swap fails and rolls back its partition services.
    rt_1.restore_parametrizer_partition_services(&domain("default"), snapshot)
        .await;

    // node-1 retries the schedule cleanly.
    rt_1.apply_cluster_schedule(&node_1, &ClusterSchedule::from_iter([epoch_2]))
        .await
        .expect("retry succeeds on node-1");

    let committed_unit_1 = rt_1
        .branch_partition_service(&unit_1_e2_subject)
        .expect("epoch 2 partition 1 is installed after retry");
    rt_1.tell_returned_followers(&committed_unit_1).await;
    rt_1.claim_moved_keys(&committed_unit_1, &clock).await;

    let entry = committed_unit_1.view.load().entry(&beta);
    assert_eq!(
        entry.map(|e| e.incarnation),
        Some(original_incarnation),
        "beta must survive a failed swap on the claimant node with its original incarnation"
    );
    assert!(
        !rt_2
            .unit_holdings(&rt2_p5_ref)
            .expect("node-2 partition 5 still publishes epoch-2 holdings")
            .misplaced
            .contains_key(&beta.fingerprint()),
        "node-2 forgets beta once the committed claimant takes it over"
    );
}

/// When an inherited parametrizer grows a second time before the first transition finishes and the
/// second swap fails on a node, the node's restored partitions must keep their first-transition
/// holdings published so lookups for new keys do not answer `not_ready`.
#[nervix_primitives::test]
async fn a_failed_second_growth_keeps_the_first_transitions_published_holdings() {
    let authority = TestCertificateAuthority::generate();
    let node_1 = named::<ClusterNodeName>("node-1");
    let members = BTreeSet::from([node_1.clone()]);
    let transport_1 = authority.interconnect("test", &node_1).await;
    let (rt_1, _dir_1) = build_runtime();
    wire_node(&node_1, &rt_1, &transport_1, &members).await;

    let epoch_1 = inherited_schedule(nonzero!(2u16), None);
    rt_1.apply_cluster_schedule(&node_1, &ClusterSchedule::from_iter([epoch_1]))
        .await
        .expect("installs epoch 1 with 2 inherited partitions");

    let origin_e1 = InheritedPartitionOrigin {
        epoch: PartitionEpochNumber::FIRST,
        partition: ExternalPartition::new(0),
        unit: Unit::partition(0),
    };
    let key = BranchKey::from_inherited_fields(
        [(named("tenant"), RuntimeValue::String("mu".into()))],
        origin_e1,
    )
    .expect("inherited branch key builds");
    let unit_0_e1 = BranchPartitionSubject {
        domain: domain("default"),
        parametrizer: named("by_tenant"),
        unit: Unit::partition(0),
        epoch: PartitionEpochNumber::FIRST,
    };
    rt_1.answer_branch_ownership(
        &node_1,
        BranchOwnershipRequest::Place {
            subject: unit_0_e1,
            key: BranchKey::to_remote_key(&Some(key.clone())),
            source: node_1.clone(),
            request: 1,
            mode: BranchPlaceMode::EvictBusy,
            accepted_at: at(1),
        },
    )
    .await
    .expect("places mu in inherited partition 0");

    // First growth: 2 -> 4 inherited partitions (epoch 2).
    let epoch_2_num = PartitionEpochNumber::FIRST.next();
    let epoch_2 = inherited_schedule(
        nonzero!(4u16),
        Some(ParametrizerPartitionEpoch {
            number: epoch_2_num,
            partitions: ResolvedParametrizerPartitions::Inherited(nonzero!(4u16)),
            transition: Some(PartitionTransition {
                previous: ResolvedParametrizerPartitions::Inherited(nonzero!(2u16)),
            }),
        }),
    );
    rt_1.apply_cluster_schedule(&node_1, &ClusterSchedule::from_iter([epoch_2]))
        .await
        .expect("installs first growth (epoch 2)");

    let unit_0_ref = DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            domain("default"),
            ModelKind::Parametrizer,
            ModelName::from(&named::<ParametrizerName>("by_tenant")),
        ),
        Unit::partition(0),
    );
    let before = rt_1
        .unit_holdings(&unit_0_ref)
        .expect("epoch 2 publishes unit 0 holdings");
    assert_eq!(before.epoch, epoch_2_num);
    assert!(before.misplaced.contains_key(&key.fingerprint()));

    // Second growth: 4 -> 8 inherited partitions (epoch 3), failing on an unplanned junction.
    let epoch_3_num = epoch_2_num.next();
    let epoch_3 = inherited_schedule(
        nonzero!(8u16),
        Some(ParametrizerPartitionEpoch {
            number: epoch_3_num,
            partitions: ResolvedParametrizerPartitions::Inherited(nonzero!(8u16)),
            transition: Some(PartitionTransition {
                previous: ResolvedParametrizerPartitions::Inherited(nonzero!(4u16)),
            }),
        }),
    );
    let epoch_3_rev =
        ExecutionRevision::from_scheduled(&epoch_3).expect("epoch 3 builds a revision");
    let err = rt_1
        .swap_scheduled_nodes(&domain("default"), epoch_3_rev, &failing_swap_execution())
        .await
        .expect_err("second growth fails at unplanned junction");
    assert!(
        format!("{err:#}").contains("unplanned"),
        "unexpected error: {err:#}"
    );

    // After rollback, epoch 2's published holdings must still be present and answer lookups.
    let after = rt_1
        .unit_holdings(&unit_0_ref)
        .expect("epoch 2 holdings must remain published after failed second growth");
    assert_eq!(after.epoch, epoch_2_num);
    assert!(after.misplaced.contains_key(&key.fingerprint()));

    let locate = rt_1
        .answer_partition_transition(PartitionTransitionRequest::Locate {
            subject: PartitionClaimSubject {
                domain: domain("default"),
                entity: NodeRef::new(
                    ModelKind::Parametrizer,
                    ModelName::from(&named::<ParametrizerName>("by_tenant")),
                ),
                epoch: epoch_2_num,
                holder: Unit::partition(0),
                claimant: Unit::partition(2),
            },
            fingerprint: key.fingerprint(),
        })
        .await
        .expect("epoch 2 lookup must not return not_ready after failed second growth");
    assert!(
        matches!(locate, PartitionTransitionAnswer::Located(Some(_))),
        "expected Located(Some(_)) answer, got {locate:?}"
    );
}

/// Even when an immediate partition installation overwrote `PartitionHoldingsRegistry` with a newer
/// epoch before rolling back, `restore_parametrizer_partition_services` re-registers the surviving
/// epoch's published holdings with a newer revision so lookups recover immediately.
#[nervix_primitives::test]
async fn restore_parametrizer_partition_services_restores_overwritten_holdings() {
    let authority = TestCertificateAuthority::generate();
    let node_1 = named::<ClusterNodeName>("node-1");
    let members = BTreeSet::from([node_1.clone()]);
    let transport_1 = authority.interconnect("test", &node_1).await;
    let (rt_1, _dir_1) = build_runtime();
    wire_node(&node_1, &rt_1, &transport_1, &members).await;

    let epoch_1 = inherited_schedule(nonzero!(2u16), None);
    rt_1.apply_cluster_schedule(&node_1, &ClusterSchedule::from_iter([epoch_1]))
        .await
        .expect("installs epoch 1");

    let origin_e1 = InheritedPartitionOrigin {
        epoch: PartitionEpochNumber::FIRST,
        partition: ExternalPartition::new(0),
        unit: Unit::partition(0),
    };
    let key = BranchKey::from_inherited_fields(
        [(named("tenant"), RuntimeValue::String("mu".into()))],
        origin_e1,
    )
    .expect("inherited branch key builds");
    rt_1.answer_branch_ownership(
        &node_1,
        BranchOwnershipRequest::Place {
            subject: BranchPartitionSubject {
                domain: domain("default"),
                parametrizer: named("by_tenant"),
                unit: Unit::partition(0),
                epoch: PartitionEpochNumber::FIRST,
            },
            key: BranchKey::to_remote_key(&Some(key.clone())),
            source: node_1.clone(),
            request: 1,
            mode: BranchPlaceMode::EvictBusy,
            accepted_at: at(1),
        },
    )
    .await
    .expect("places mu in inherited partition 0");

    let epoch_2_num = PartitionEpochNumber::FIRST.next();
    let epoch_2 = inherited_schedule(
        nonzero!(4u16),
        Some(ParametrizerPartitionEpoch {
            number: epoch_2_num,
            partitions: ResolvedParametrizerPartitions::Inherited(nonzero!(4u16)),
            transition: Some(PartitionTransition {
                previous: ResolvedParametrizerPartitions::Inherited(nonzero!(2u16)),
            }),
        }),
    );
    rt_1.apply_cluster_schedule(&node_1, &ClusterSchedule::from_iter([epoch_2]))
        .await
        .expect("installs epoch 2");

    let unit_0_ref = DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            domain("default"),
            ModelKind::Parametrizer,
            ModelName::from(&named::<ParametrizerName>("by_tenant")),
        ),
        Unit::partition(0),
    );
    let before = rt_1
        .unit_holdings(&unit_0_ref)
        .expect("epoch 2 publishes unit 0 holdings");

    let snapshot = rt_1.snapshot_parametrizer_partition_services(&domain("default"));
    let epoch_3_num = epoch_2_num.next();
    let epoch_3 = inherited_schedule(
        nonzero!(8u16),
        Some(ParametrizerPartitionEpoch {
            number: epoch_3_num,
            partitions: ResolvedParametrizerPartitions::Inherited(nonzero!(8u16)),
            transition: Some(PartitionTransition {
                previous: ResolvedParametrizerPartitions::Inherited(nonzero!(4u16)),
            }),
        }),
    );
    let epoch_3_rev =
        ExecutionRevision::from_scheduled(&epoch_3).expect("epoch 3 builds a revision");
    rt_1.publish_state_identities(&epoch_3_rev);
    rt_1.install_parametrizer_partitions(&domain("default"), &epoch_3_rev, &node_1)
        .await
        .expect("immediate install overwrites published holdings with epoch 3");
    assert_eq!(
        rt_1.unit_holdings(&unit_0_ref)
            .expect("epoch 3 overwrote holdings")
            .epoch,
        epoch_3_num
    );

    rt_1.restore_parametrizer_partition_services(&domain("default"), snapshot)
        .await;

    let restored = rt_1
        .unit_holdings(&unit_0_ref)
        .expect("restore re-registers epoch 2 holdings");
    assert_eq!(restored.epoch, epoch_2_num);
    assert!(restored.revision > before.revision);
    assert!(restored.misplaced.contains_key(&key.fingerprint()));
}

/// When a swap replaces a parametrized materialized relay and fails on a later entity, the
/// replacement materialized relay state task is deferred until commit so it never publishes
/// uncommitted-epoch holdings or starts catalog claims, and rollback restores the previous
/// epoch's holdings cleanly.
#[nervix_primitives::test]
async fn a_failed_swap_defers_materialized_relay_state_tasks_until_commit() {
    let authority = TestCertificateAuthority::generate();
    let node_1 = named::<ClusterNodeName>("node-1");
    let members = BTreeSet::from([node_1.clone()]);
    let transport_1 = authority.interconnect("test", &node_1).await;
    let (rt_1, _dir_1) = build_runtime();
    wire_node(&node_1, &rt_1, &transport_1, &members).await;

    let schedule_with_relay =
        |partitions: NonZeroU16, epoch: Option<ParametrizerPartitionEpoch>| {
            let key = tenant_key_schema();
            let resolved = ResolvedParametrization::parametrized(
                named("by_tenant"),
                key.clone(),
                ResolvedParametrizerPartitions::Inherited(partitions),
            );
            let unit_count = epoch
                .as_ref()
                .and_then(|e| e.transition.as_ref())
                .map_or(partitions.get(), |t| {
                    partitions.get().max(t.previous.count().get())
                });
            let units: Vec<Unit> = (0..unit_count)
                .map(|idx| Unit::partition(u32::from(idx)))
                .collect();
            let mut parametrizer = scheduled_model(Model::Parametrizer(CreateParametrizer {
                labels: Default::default(),
                name: named("by_tenant"),
                schema: named("tenant_key"),
                ttl: "5m".to_string(),
                partitions: ParametrizerPartitions::Inherited,
                max_branches: nonzero!(1024u64),
            }))
            .with_resolved_parametrization(Some(resolved.clone()))
            .with_units(&units);
            let mut relay = NodeSchedule::new(
                Model::Relay(CreateRelay {
                    labels: Default::default(),
                    name: named("ledger"),
                    schema: named("tenant_key"),
                    buffer: nonzero!(4usize),
                    memory_request: None,
                    parametrization: RelayParametrization::parametrized_by(named("by_tenant")),
                    materialized_state: Some(MaterializedRelayState::LastByTimestamp),
                }),
                nervix_models::SchemaFingerprint::from_digest([1; 32]),
            )
            .with_resolved_parametrization(Some(resolved))
            .with_units(&units);
            for unit in units {
                parametrizer
                    .placement
                    .place_unit(unit, Some(node_1.clone()), vec![node_1.clone()]);
                relay
                    .placement
                    .place_unit(unit, Some(node_1.clone()), vec![node_1.clone()]);
            }
            let schedule = ScheduledDomain::new(
                domain("default"),
                vec![scheduled_model(Model::Schema(key)), parametrizer, relay],
                Vec::new(),
            );
            match epoch {
                Some(epoch) => {
                    schedule.with_partition_epochs(BTreeMap::from([(named("by_tenant"), epoch)]))
                }
                None => schedule,
            }
        };

    let epoch_1 = schedule_with_relay(nonzero!(2u16), None);
    rt_1.apply_cluster_schedule(&node_1, &ClusterSchedule::from_iter([epoch_1]))
        .await
        .expect("installs epoch 1 with materialized relay");

    let epoch_2_num = PartitionEpochNumber::FIRST.next();
    let epoch_2 = schedule_with_relay(
        nonzero!(4u16),
        Some(ParametrizerPartitionEpoch {
            number: epoch_2_num,
            partitions: ResolvedParametrizerPartitions::Inherited(nonzero!(4u16)),
            transition: Some(PartitionTransition {
                previous: ResolvedParametrizerPartitions::Inherited(nonzero!(2u16)),
            }),
        }),
    );
    rt_1.apply_cluster_schedule(&node_1, &ClusterSchedule::from_iter([epoch_2]))
        .await
        .expect("installs epoch 2 with materialized relay");

    let wait_for_epoch =
        |runtime: &Runtime, unit: &DomainNodeUnitRef, expected: PartitionEpochNumber| {
            let runtime = runtime.clone();
            let unit = unit.clone();
            async move {
                let mut changes = runtime.inner.partition_holdings.subscribe();
                nervix_primitives::time::timeout(Duration::from_secs(2), async {
                    loop {
                        nervix_primitives::task::consume_budget().await;
                        changes.mark_unchanged();
                        if let Some(holdings) = runtime.unit_holdings(&unit)
                            && holdings.epoch == expected
                        {
                            return holdings;
                        }
                        changes
                            .changed()
                            .await
                            .expect("holdings registry stays alive");
                    }
                })
                .await
                .expect("materialized relay unit publishes expected epoch holdings")
            }
        };

    let relay_unit_0 = DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            domain("default"),
            ModelKind::Relay,
            ModelName::from(&named::<RelayName>("ledger")),
        ),
        Unit::partition(0),
    );
    let before = wait_for_epoch(&rt_1, &relay_unit_0, epoch_2_num).await;
    assert_eq!(before.epoch, epoch_2_num);

    let epoch_3_num = epoch_2_num.next();
    let epoch_3 = schedule_with_relay(
        nonzero!(8u16),
        Some(ParametrizerPartitionEpoch {
            number: epoch_3_num,
            partitions: ResolvedParametrizerPartitions::Inherited(nonzero!(8u16)),
            transition: Some(PartitionTransition {
                previous: ResolvedParametrizerPartitions::Inherited(nonzero!(4u16)),
            }),
        }),
    );
    let epoch_3_rev =
        ExecutionRevision::from_scheduled(&epoch_3).expect("epoch 3 builds a revision");
    let mut failing = failing_swap_execution();
    failing.reassignments = vec![NodeUnitRef::new(
        NodeRef::new(
            ModelKind::Relay,
            ModelName::from(&named::<RelayName>("ledger")),
        ),
        Unit::partition(0),
    )];
    let (watch_stop_tx, mut watch_stop_rx) = nervix_primitives::sync::oneshot::channel::<()>();
    let watch_rt = rt_1.clone();
    let watch_unit = relay_unit_0.clone();
    let saw_epoch_3 = nervix_primitives::task::spawn(async move {
        let mut changes = watch_rt.inner.partition_holdings.subscribe();
        let mut observed_uncommitted = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            changes.mark_unchanged();
            if watch_rt
                .unit_holdings(&watch_unit)
                .is_some_and(|holdings| holdings.epoch == epoch_3_num)
            {
                observed_uncommitted = true;
            }
            nervix_primitives::select! {
                _ = &mut watch_stop_rx => return observed_uncommitted,
                changed = changes.changed() => {
                    if changed.is_err() {
                        return observed_uncommitted;
                    }
                }
            }
        }
    });
    let err = rt_1
        .swap_scheduled_nodes(&domain("default"), epoch_3_rev, &failing)
        .await
        .expect_err("second growth fails at unplanned junction");
    assert!(
        format!("{err:#}").contains("unplanned"),
        "unexpected error: {err:#}"
    );
    let _ = watch_stop_tx.send(());
    assert!(
        !saw_epoch_3.await.expect("watcher task finishes"),
        "deferred materialized relay state task must never publish uncommitted epoch-3 holdings"
    );

    let after = wait_for_epoch(&rt_1, &relay_unit_0, epoch_2_num).await;
    assert_eq!(after.epoch, epoch_2_num);
}

/// While a late-switching claimant still runs the previous direct partition count, an activity
/// report sent to the holder's superseded former-epoch owner mirrors into the holder's draining
/// new-epoch partition to refresh activity without confirming the misplaced key or withdrawing it
/// from the claim catalog.
#[nervix_primitives::test]
async fn a_mirrored_former_epoch_report_keeps_a_direct_misplaced_key_claimable() {
    let authority = TestCertificateAuthority::generate();
    let node_1 = named::<ClusterNodeName>("node-1");
    let node_2 = named::<ClusterNodeName>("node-2");
    let members = BTreeSet::from([node_1.clone(), node_2.clone()]);

    let transport_1 = authority.interconnect("test", &node_1).await;
    let transport_2 = authority.interconnect("test", &node_2).await;
    let (rt_1, _dir_1) = build_runtime();
    let (rt_2, _dir_2) = build_runtime();
    wire_node(&node_1, &rt_1, &transport_1, &members).await;
    wire_node(&node_2, &rt_2, &transport_2, &members).await;
    connect_transports(&transport_1, &transport_2);

    let epoch_1 = direct_split_schedule(nonzero!(8u16), None);
    rt_1.apply_cluster_schedule(&node_1, &ClusterSchedule::from_iter([epoch_1.clone()]))
        .await
        .expect("node-1 installs 8 partitions");
    rt_2.apply_cluster_schedule(&node_2, &ClusterSchedule::from_iter([epoch_1]))
        .await
        .expect("node-2 installs 8 partitions");

    let beta = tenant("beta");
    let beta_subject_e1 = BranchPartitionSubject {
        domain: domain("default"),
        parametrizer: named("by_tenant"),
        unit: Unit::partition(5),
        epoch: PartitionEpochNumber::FIRST,
    };
    let placed_beta = rt_2
        .answer_branch_ownership(
            &node_2,
            BranchOwnershipRequest::Place {
                subject: beta_subject_e1.clone(),
                key: BranchKey::to_remote_key(&Some(beta.clone())),
                source: node_2.clone(),
                request: 1,
                mode: BranchPlaceMode::EvictBusy,
                accepted_at: at(1),
            },
        )
        .await
        .expect("node-2 places beta in partition 5");
    let BranchOwnershipAnswer::Placed { incarnation, .. } = placed_beta else {
        panic!("expected Placed answer for beta");
    };

    let epoch_2_num = PartitionEpochNumber::FIRST.next();
    let epoch_2 = direct_split_schedule(
        nonzero!(4u16),
        Some(ParametrizerPartitionEpoch {
            number: epoch_2_num,
            partitions: ResolvedParametrizerPartitions::Direct(nonzero!(4u16)),
            transition: Some(PartitionTransition {
                previous: ResolvedParametrizerPartitions::Direct(nonzero!(8u16)),
            }),
        }),
    );
    rt_2.apply_cluster_schedule(&node_2, &ClusterSchedule::from_iter([epoch_2]))
        .await
        .expect("node-2 installs epoch 2");

    // Late-switching node-1 (still on epoch 1) reports activity for beta against node-2's
    // superseded epoch-1 owner. That mirrors into node-2's draining epoch-2 partition 5.
    let reported = rt_2
        .answer_branch_ownership(
            &node_1,
            BranchOwnershipRequest::Report {
                subject: beta_subject_e1,
                key: BranchKey::to_remote_key(&Some(beta.clone())),
                incarnation,
                accepted_at: at(5),
            },
        )
        .await
        .expect("superseded epoch-1 owner mirrors activity to draining epoch-2 successor");
    assert_eq!(reported, BranchOwnershipAnswer::Reported);

    let rt2_p5_e2 = rt_2
        .branch_partition_service(&BranchPartitionSubject {
            domain: domain("default"),
            parametrizer: named("by_tenant"),
            unit: Unit::partition(5),
            epoch: epoch_2_num,
        })
        .expect("epoch-2 draining partition 5 is installed on node-2");
    let refreshed_at = rt2_p5_e2
        .owner
        .lock()
        .await
        .as_ref()
        .expect("epoch-2 owner exists")
        .registry
        .snapshot_entries()
        .into_iter()
        .find(|entry| entry.key == beta)
        .expect("epoch-2 owner holds beta")
        .last_ingestion;
    assert_eq!(
        refreshed_at,
        at(5),
        "mirrored report refreshes activity on the draining epoch-2 owner"
    );

    let rt2_p5_ref = DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            domain("default"),
            ModelKind::Parametrizer,
            ModelName::from(&named::<ParametrizerName>("by_tenant")),
        ),
        Unit::partition(5),
    );
    let holdings = rt_2
        .unit_holdings(&rt2_p5_ref)
        .expect("node-2 partition 5 publishes epoch-2 holdings");
    assert!(
        holdings.misplaced.contains_key(&beta.fingerprint()),
        "a mirrored former-epoch report must not confirm a direct-partitioned misplaced key"
    );
}
