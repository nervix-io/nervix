//! Which branches a forced recovery leaves to the units they were moving from.
//!
//! Layer: test harness.
//!
//! - **Owns.** What a server that takes over a lost deduplicator's unit prepares for each branch the
//!   unit's list names while the parametrizer's partition count changes, and what it reports as
//!   reset: for a branch that keeps its place, one that was moving in, one whose copies cannot be
//!   used, one of which only copies from before the lost server's claim are left, and one in no
//!   change at all. Also that the list it prepares keeps the change the lost server stored it in,
//!   and the copies its claims took the remaining branches over with.
//! - **Depends on.** The production recovery of a unit, the state store, a connection to another
//!   replica and the runtime's test fixtures.
//! - **Must not know.** Schedule planning, how a claim finds a branch's former unit, or connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroU16;

use fjall::Database;
use nervix_interconnect::{
    ForcedOwnershipRecoveryPreparation, ForcedOwnershipRecoveryRound,
    PrepareForcedOwnershipRecoveryRequest, StateSnapshotEnvelope, StateSyncRequest,
    StateSyncResponse, Transport,
};
use nervix_models::{
    AckMode, CheckpointRevision, CreateDeduplicator, ErrorArms, FlushPolicy, NodeParametrization,
    ParametrizerPartitionEpoch, PartitionEpochNumber, ProcessorInputs, ProcessorOutputs,
    ResolvedParametrizerPartitions, SchemaFingerprint, Timestamp, Unit,
};
use nonzero_ext::nonzero;
use tempfile::{TempDir, tempdir};

use super::*;
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    runtime::{
        BranchSnapshotEntry,
        test_fixtures::{
            attach_loopback_cluster_over, connect_transports, domain, inherited_tenant_key,
            install_test_domain_revision, install_unpaced_test_domain, named, string_branch_key,
            test_key_declaration, test_repartitioning_revision, test_tenant_relay,
            with_inherit_all,
        },
    },
};

/// The server that is lost with the unit.
const LOST: &str = "node-1";
/// The server that takes the unit over.
const TAKING_OVER: &str = "node-2";
/// The unit's other replica.
const OTHER_REPLICA: &str = "node-3";
/// The unit that is taken over.
const UNIT: Unit = Unit::partition(1);
/// The revision of the unit's list that its replicas hold.
const LISTED: u64 = 7;
/// The revision of a branch's state that a replica holds.
const COPIED: u64 = 3;
/// The revision under which a claim files a branch's state on a server that already has another one
/// under [`COPIED`].
const CLAIMED: u64 = COPIED + 1;
const FOUR: ResolvedParametrizerPartitions = ResolvedParametrizerPartitions::Direct(nonzero!(4u16));
const EIGHT: ResolvedParametrizerPartitions =
    ResolvedParametrizerPartitions::Direct(nonzero!(8u16));

fn inherited(count: NonZeroU16) -> ResolvedParametrizerPartitions {
    ResolvedParametrizerPartitions::Inherited(count)
}

/// The tenants whose branch lies in [`UNIT`] with 4 partitions and lay in `former` with 8.
fn tenants_merged_from(former: Unit) -> impl Iterator<Item = BranchKey> {
    let tenants = (0..10_000_u32).map(|index| {
        string_branch_key("tenant", &format!("tenant-{index}"))
            .expect("one field forms a branch key")
    });
    tenants.filter(move |key| {
        let seed = key.partition_seed();
        EIGHT.unit_of(seed) == former && FOUR.unit_of(seed) == UNIT
    })
}

/// What a server prepared for the unit it takes over.
#[derive(Debug, PartialEq, Eq)]
struct Prepared {
    /// The revision of the unit's list.
    list: u64,
    /// The tenants the list names, in its order.
    listed: Vec<String>,
    /// The revision of each tenant's state. An empty one that the tenant begins anew with has 0.
    copies: BTreeMap<String, u64>,
    /// The revision under which the lost server's claim filed the state of each tenant it claimed.
    claimed: BTreeMap<String, u64>,
}

impl Prepared {
    fn of<'a>(list: u64, copies: impl IntoIterator<Item = (&'a BranchKey, u64)>) -> Self {
        let mut prepared = Self {
            list,
            listed: Vec::new(),
            copies: BTreeMap::new(),
            claimed: BTreeMap::new(),
        };
        for (tenant, revision) in copies {
            prepared.listed.push(tenant.as_str().to_owned());
            prepared.copies.insert(tenant.as_str().to_owned(), revision);
        }
        prepared
    }

    /// The same, where the list says that the lost server claimed `tenant` with the state it filed
    /// under `revision`.
    fn claimed(mut self, tenant: &BranchKey, revision: u64) -> Self {
        self.claimed.insert(tenant.as_str().to_owned(), revision);
        self
    }
}

/// A server that takes [`UNIT`] of a deduplicator over from [`LOST`], with what its store kept as the
/// unit's replica.
struct TakeOver {
    runtime: Runtime,
    transport: Transport,
    authority: TestCertificateAuthority,
    request: PrepareForcedOwnershipRecoveryRequest,
    /// The change of the partition count that the lost server stored the unit's list in: the one the
    /// schedule is in, unless a test says that it has ended since.
    change: Option<PartitionEpochNumber>,
    _directory: TempDir,
}

impl TakeOver {
    /// The server in the schedule of `epoch`, whose replica [`OTHER_REPLICA`] is no member yet.
    async fn during(epoch: &ParametrizerPartitionEpoch) -> Self {
        let directory = tempdir().expect("the server's state directory opens");
        let database = Database::builder(directory.path())
            .open()
            .expect("the server's state database opens");
        let runtime = Runtime::with_persistence(Some(database), Duration::from_secs(3_600))
            .expect("the server's runtime opens its state store");
        let authority = TestCertificateAuthority::generate();
        let taking_over = named::<ClusterNodeName>(TAKING_OVER);
        let transport = authority.interconnect("test", &taking_over).await;
        let destination_incarnation =
            attach_loopback_cluster_over(&runtime, &taking_over, transport.clone()).await;
        transport.replace_live_nodes(&BTreeSet::from([taking_over.clone()]));

        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let deduplicator = NodeRef::new(
            ModelKind::Deduplicator,
            named::<ModelName>("deduplicate_events"),
        );
        let mut revision = test_repartitioning_revision(
            &domain,
            epoch,
            [
                test_tenant_relay("events", None),
                test_tenant_relay("unique_events", None),
                nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("deduplicate_events"),
                    from: ProcessorInputs::single(named("events")),
                    output_routes: with_inherit_all(ProcessorOutputs::single(named(
                        "unique_events",
                    )))
                    .with_flush_policy(FlushPolicy::Immediate),
                    parametrized_by: NodeParametrization::parametrized_by(named("by_tenant")),
                    deduplicate_on: test_key_declaration("event", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: ErrorArms::NONE,
                }),
            ],
        );
        Arc::get_mut(&mut revision)
            .expect("nobody else has the new revision yet")
            .nodes
            .get_mut(&deduplicator)
            .expect("the revision schedules the deduplicator")
            .units
            .get_mut(&UNIT)
            .expect("the change keeps the unit")
            .assigned_nodes = [LOST, TAKING_OVER, OTHER_REPLICA].map(named).to_vec();
        let unit = NodeUnitRef::new(deduplicator.clone(), UNIT);
        let request = PrepareForcedOwnershipRecoveryRequest {
            round: ForcedOwnershipRecoveryRound {
                leader_term: 1,
                coordination: CoordinationIdentity::new(taking_over.clone(), 1, 1),
            },
            recovery_budget: nervix_models::ClusterParameterDuration::try_from(
                nervix_models::ClusterParameterValues::default().forced_recovery_budget(),
            )
            .expect("the declared recovery default fits the transport value"),
            operation_id: "take-over".to_owned(),
            source: named(LOST),
            destination: taking_over,
            destination_incarnation,
            domain: domain.clone(),
            unit: UNIT,
            entity: deduplicator,
            base_schedule_fingerprint: revision.forced_recovery_base(&unit),
            target_schedule_fingerprint: revision.ownership_target(&unit),
        };
        runtime.install_state_identities(&revision);
        install_test_domain_revision(
            &runtime,
            &domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
        let server = Self {
            runtime,
            transport,
            authority,
            request,
            change: epoch.transition.as_ref().map(|_| epoch.number),
            _directory: directory,
        };
        // Its metrics are complete, so whatever a test finds reset belongs to its branches.
        let metrics = server.placement(RuntimeStateKind::BranchAggregated, None);
        let complete = server
            .runtime
            .empty_ownership_handoff_snapshot(&metrics)
            .expect("the unit's empty metrics encode");
        server.store(&metrics, complete.lsm, &complete.payload);
        server
    }

    fn placement(
        &self,
        state: RuntimeStateKind,
        branch: Option<&BranchKey>,
    ) -> RuntimeStatePlacement {
        self.runtime
            .owner_state_placement_for_unit(
                &self.request.domain,
                state,
                self.request.entity.kind,
                self.request.entity.identifier.clone(),
                UNIT,
                branch.cloned(),
            )
            .expect("the installed revision published the unit's identity")
    }

    fn store(&self, placement: &RuntimeStatePlacement, lsm: u64, payload: &[u8]) {
        self.runtime
            .inner
            .state_store
            .as_ref()
            .expect("the server has a state store")
            .persist_latest_snapshot(placement, lsm, payload)
            .expect("the server stores what it was sent as a replica");
    }

    /// The server stored the unit's list, which names `tenants`. The lost server found no state of
    /// them when it claimed them, or did not claim them at all.
    fn has_list_of(&self, tenants: &[&BranchKey]) {
        let mut listed = Vec::new();
        for tenant in tenants {
            listed.push((*tenant, None));
        }
        self.has_list_with_claims(&listed);
    }

    /// The server stored the unit's list, which names each of `tenants` with the copy that the lost
    /// server claimed it with, if it did.
    fn has_list_with_claims(&self, tenants: &[(&BranchKey, Option<ClaimedCopy>)]) {
        let mut branches = Vec::new();
        for (tenant, claimed_copy) in tenants {
            branches.push(StoredBranch {
                lifetime: BranchSnapshotEntry {
                    key: Some((*tenant).clone()),
                    last_ingestion: Timestamp::from_unix_nanos(1),
                    incarnation: 1,
                    wasm: nervix_models::BranchWasmStates::none(),
                    claimed_in: None,
                },
                claimed_copy: claimed_copy.map(Arc::new),
                given: None,
            });
        }
        let list = StoredLifecycle {
            branches,
            transition: self.change,
        };
        let list = list.encode().expect("a current list of branches encodes");
        let placement = self.placement(RuntimeStateKind::BranchLru, None);
        self.store(&placement, LISTED, &list);
    }

    /// The copy of the state of `tenant` that a claim filed under `revision`.
    fn filed_under(&self, tenant: &BranchKey, revision: u64) -> ClaimedCopy {
        let placement = self.placement(RuntimeStateKind::Deduplicator, Some(tenant));
        ClaimedCopy {
            state: placement.state,
            revision: CheckpointRevision::new(placement.checkpoint_lineage.current(), revision),
        }
    }

    /// The server stored the state of `tenant` under [`COPIED`].
    async fn has_copy_of(&self, tenant: &BranchKey) {
        let placement = self.placement(RuntimeStateKind::Deduplicator, Some(tenant));
        let state = self
            .runtime
            .empty_forced_branch_state_snapshot(&placement)
            .await
            .expect("a deduplicator that has seen nothing yet encodes");
        self.store(&placement, COPIED, &state.payload);
    }

    /// The unit's other replica is a member, and has another state of each branch under the revision
    /// that this server has.
    async fn joined_by_replica_with_other_copies(&self) -> Transport {
        let replica = self
            .authority
            .interconnect("test", &named(OTHER_REPLICA))
            .await;
        replica
            .register_handler::<StateSyncRequest, _, _>(|_context, request| async move {
                let copy = match request.placement.state.kind() {
                    RuntimeStateKind::Deduplicator => Some(StateSnapshotEnvelope {
                        lineage: nervix_models::CheckpointLineage::new(0),
                        lsm: COPIED,
                        length: 1,
                        digest: [9; 32],
                    }),
                    _ => None,
                };
                StateSyncResponse { result: Ok(copy) }
            })
            .expect("the replica registers its handler once");
        connect_transports(&self.transport, &replica);
        self.transport
            .replace_live_nodes(&BTreeSet::from([TAKING_OVER, OTHER_REPLICA].map(named)));
        replica
    }

    /// Prepares the unit, as the leader asks for it after the owner was lost.
    async fn prepare(&self) -> ForcedOwnershipRecoveryPreparation {
        self.runtime
            .prepare_forced_ownership_recovery(
                self.request.clone(),
                Instant::now() + Duration::from_secs(30),
            )
            .await
            .expect("the server prepares the unit it takes over")
    }

    /// What the server prepared for the unit's branches.
    async fn prepared(&self) -> Prepared {
        let unit =
            DomainNodeUnitRef::new(self.request.entity.in_domain(&self.request.domain), UNIT);
        let recovery = self
            .runtime
            .inner
            .prepared_forced_runtime_state_recoveries
            .get(&unit)
            .expect("the server keeps what it prepared")
            .clone();
        let mut prepared = Prepared::of(0, []);
        for (placement, copy) in &recovery.checkpoints {
            match (placement.state.kind(), &placement.branch_key) {
                (RuntimeStateKind::BranchLru, _) => {
                    let (list, _charge) = self
                        .runtime
                        .read_prepared_copy(placement, copy)
                        .await
                        .expect("the server reads the list it prepared");
                    assert_eq!(
                        list.lsm,
                        copy.lsm(),
                        "the list keeps the revision it is held as"
                    );
                    prepared.list = list.lsm;
                    let list =
                        StoredLifecycle::decode(&list.payload).expect("the prepared list decodes");
                    assert_eq!(
                        list.transition, self.change,
                        "the change the list was stored in tells which moving branches the unit \
                         has claimed"
                    );
                    for branch in list.branches {
                        let tenant = branch.lifetime.key;
                        let tenant = tenant.expect("the list names tenants alone");
                        if let Some(claimed) = branch.claimed_copy {
                            prepared = prepared.claimed(&tenant, claimed.revision.lsm);
                        }
                        prepared.listed.push(tenant.as_str().to_owned());
                    }
                }
                (RuntimeStateKind::Deduplicator, Some(tenant)) => {
                    let earlier = prepared
                        .copies
                        .insert(tenant.as_str().to_owned(), copy.lsm());
                    assert_eq!(earlier, None, "a branch has one copy: {tenant:?}");
                }
                (RuntimeStateKind::BranchAggregated, None) => {}
                other => panic!("a deduplicator has no such state: {other:?}"),
            }
        }
        prepared
    }

    async fn shut_down(self) {
        self.transport.shutdown(test_teardown_ceiling()).await;
    }
}

fn reset(
    component: OwnershipStateComponent,
    cause: OwnershipStateResetCause,
) -> OwnershipStateReset {
    OwnershipStateReset { component, cause }
}

/// An empty copy in the place of a branch that was moving in would pass for its state. The new owner
/// would go on without what the branch had, and have the unit that still holds it throw it away.
#[nervix_primitives::test]
async fn a_branch_that_was_moving_in_is_left_to_its_former_unit_when_nobody_has_a_copy() {
    let mut moving_in = tenants_merged_from(Unit::partition(5));
    let copied = moving_in.next().expect("a tenant moves in");
    let missing = moving_in.next().expect("another tenant moves in");
    let server = TakeOver::during(&ParametrizerPartitionEpoch::changed(None, EIGHT, FOUR)).await;
    server.has_list_of(&[&missing, &copied]);
    server.has_copy_of(&copied).await;

    let outcome = server.prepare().await;

    assert_eq!(
        server.prepared().await,
        Prepared::of(LISTED + 1, [(&copied, COPIED)]),
        "the next revision of the list names the tenant that has a copy, and nothing stands for \
         the other one"
    );
    assert_eq!(
        (outcome.state_recovery, outcome.resets),
        (OwnershipStateRecoveryOutcome::Unverified, Vec::new()),
        "the tenant's state is where it was"
    );
    server.shut_down().await;
}

#[nervix_primitives::test]
async fn a_branch_that_keeps_its_unit_begins_anew_when_nobody_has_a_copy() {
    let staying = tenants_merged_from(UNIT)
        .next()
        .expect("a tenant keeps its unit");
    let missing = tenants_merged_from(Unit::partition(5))
        .next()
        .expect("a tenant moves in");
    let server = TakeOver::during(&ParametrizerPartitionEpoch::changed(None, EIGHT, FOUR)).await;
    server.has_list_of(&[&staying, &missing]);

    let outcome = server.prepare().await;

    assert_eq!(
        server.prepared().await,
        Prepared::of(LISTED + 1, [(&staying, 0)]),
        "no other unit can have the state of a tenant that stays"
    );
    assert_eq!(
        (outcome.state_recovery, outcome.resets),
        (
            OwnershipStateRecoveryOutcome::Reset,
            vec![reset(
                OwnershipStateComponent::Deduplicator,
                OwnershipStateResetCause::MissingCheckpoint
            )]
        )
    );
    server.shut_down().await;
}

/// Without a branch to leave out, the list stays the one its other replicas have too.
#[nervix_primitives::test]
async fn a_list_whose_branches_all_have_a_copy_is_taken_over_as_it_is() {
    let staying = tenants_merged_from(UNIT)
        .next()
        .expect("a tenant keeps its unit");
    let moving_in = tenants_merged_from(Unit::partition(5))
        .next()
        .expect("a tenant moves in");
    let server = TakeOver::during(&ParametrizerPartitionEpoch::changed(None, EIGHT, FOUR)).await;
    server.has_list_of(&[&moving_in, &staying]);
    server.has_copy_of(&moving_in).await;
    server.has_copy_of(&staying).await;

    let outcome = server.prepare().await;

    assert_eq!(
        server.prepared().await,
        Prepared::of(LISTED, [(&moving_in, COPIED), (&staying, COPIED)])
    );
    assert_eq!(
        outcome.state_recovery,
        OwnershipStateRecoveryOutcome::Unverified
    );
    server.shut_down().await;
}

/// Where the external partition decides about a key's unit, the unit cannot tell a branch that was
/// moving in from another one. So it looks for each such branch in the other units first.
#[nervix_primitives::test]
async fn a_unit_of_inherited_partitions_looks_for_each_branch_without_a_copy() {
    let epoch = ParametrizerPartitionEpoch::changed(
        None,
        inherited(nonzero!(4u16)),
        inherited(nonzero!(8u16)),
    );
    let copied = inherited_tenant_key("acme", 1, epoch.number);
    let missing = inherited_tenant_key("beta", 1, epoch.number);
    let server = TakeOver::during(&epoch).await;
    server.has_list_of(&[&copied, &missing]);
    server.has_copy_of(&copied).await;

    let outcome = server.prepare().await;

    assert_eq!(
        server.prepared().await,
        Prepared::of(LISTED + 1, [(&copied, COPIED)])
    );
    assert_eq!(
        outcome.state_recovery,
        OwnershipStateRecoveryOutcome::Unverified
    );
    server.shut_down().await;
}

#[nervix_primitives::test]
async fn a_branch_without_a_copy_begins_anew_while_no_partition_count_changes() {
    let tenant = tenants_merged_from(Unit::partition(5))
        .next()
        .expect("a tenant lies in the unit");
    let server = TakeOver::during(&ParametrizerPartitionEpoch::settled_change(None, FOUR)).await;
    server.has_list_of(&[&tenant]);

    let outcome = server.prepare().await;

    assert_eq!(
        server.prepared().await,
        Prepared::of(LISTED, [(&tenant, 0)])
    );
    assert_eq!(
        outcome.resets,
        [reset(
            OwnershipStateComponent::Deduplicator,
            OwnershipStateResetCause::MissingCheckpoint
        )]
    );
    server.shut_down().await;
}

/// Once every replica has a branch, its former unit may have thrown its own copy away. A loss of
/// what the replicas had is then a loss for good.
#[nervix_primitives::test]
async fn a_branch_that_was_moving_in_is_reported_when_its_copies_cannot_be_used() {
    let moving_in = tenants_merged_from(Unit::partition(5))
        .next()
        .expect("a tenant moves in");
    let server = TakeOver::during(&ParametrizerPartitionEpoch::changed(None, EIGHT, FOUR)).await;
    server.has_list_of(&[&moving_in]);
    server.has_copy_of(&moving_in).await;
    let replica = server.joined_by_replica_with_other_copies().await;

    let outcome = server.prepare().await;

    assert_eq!(server.prepared().await, Prepared::of(LISTED + 1, []));
    assert_eq!(
        outcome.resets,
        [reset(
            OwnershipStateComponent::Deduplicator,
            OwnershipStateResetCause::ConflictingCheckpoint
        )]
    );
    server.shut_down().await;
    replica.shutdown(test_teardown_ceiling()).await;
}

/// A count that grows and shrinks again brings a tenant back to a unit whose servers still have the
/// state the tenant once left there. A server stores the new list before the state that came back
/// with the tenant, so a loss in between leaves it with that list and the outdated state. The other
/// unit still has the good one, since nobody asked it to forget the tenant yet.
#[nervix_primitives::test]
async fn a_state_the_branch_once_left_here_does_not_pass_for_the_one_it_came_back_with() {
    let merged = ParametrizerPartitionEpoch::changed(None, EIGHT, FOUR);
    let grown = ParametrizerPartitionEpoch::changed(
        None,
        inherited(nonzero!(4u16)),
        inherited(nonzero!(8u16)),
    );
    let mut moving_in = tenants_merged_from(Unit::partition(5));
    let mut next = || moving_in.next().expect("a tenant moves in");
    let declared = [next(), next()];
    let external = ["acme", "beta"].map(|name| inherited_tenant_key(name, 1, grown.number));
    for (epoch, [copied, outdated]) in [(merged, declared), (grown, external)] {
        let server = TakeOver::during(&epoch).await;
        server.has_list_with_claims(&[
            (&outdated, Some(server.filed_under(&outdated, CLAIMED))),
            (&copied, Some(server.filed_under(&copied, COPIED))),
        ]);
        server.has_copy_of(&outdated).await;
        server.has_copy_of(&copied).await;

        let outcome = server.prepare().await;

        assert_eq!(
            server.prepared().await,
            Prepared::of(LISTED + 1, [(&copied, COPIED)]).claimed(&copied, COPIED),
            "the tenant whose claimed state is missing is left to the unit that has it: {epoch:?}"
        );
        assert_eq!(
            (outcome.state_recovery, outcome.resets),
            (OwnershipStateRecoveryOutcome::Unverified, Vec::new()),
            "the tenant's state is where it was: {epoch:?}"
        );
        server.shut_down().await;
    }
}

/// Two servers can have been away at different times, so what a tenant once left on them can differ
/// under one number. None of it is the tenant's state any more.
#[nervix_primitives::test]
async fn outdated_states_that_differ_are_no_loss_of_a_branch_that_came_back() {
    let tenant = tenants_merged_from(Unit::partition(5))
        .next()
        .expect("a tenant moves in");
    let server = TakeOver::during(&ParametrizerPartitionEpoch::changed(None, EIGHT, FOUR)).await;
    server.has_list_with_claims(&[(&tenant, Some(server.filed_under(&tenant, CLAIMED)))]);
    server.has_copy_of(&tenant).await;
    let replica = server.joined_by_replica_with_other_copies().await;

    let outcome = server.prepare().await;

    assert_eq!(server.prepared().await, Prepared::of(LISTED + 1, []));
    assert_eq!(
        (outcome.state_recovery, outcome.resets),
        (OwnershipStateRecoveryOutcome::Unverified, Vec::new())
    );
    server.shut_down().await;
    replica.shutdown(test_teardown_ceiling()).await;
}

/// The change can only have ended once no other unit had the tenant's state any more. The outdated
/// one is then the best that is left.
#[nervix_primitives::test]
async fn an_outdated_state_is_taken_over_once_no_other_unit_can_have_a_better_one() {
    let tenant = tenants_merged_from(Unit::partition(5))
        .next()
        .expect("a tenant lies in the unit");
    let settled = ParametrizerPartitionEpoch::settled_change(None, FOUR);
    let mut server = TakeOver::during(&settled).await;
    server.change = Some(settled.number);
    server.has_list_with_claims(&[(&tenant, Some(server.filed_under(&tenant, CLAIMED)))]);
    server.has_copy_of(&tenant).await;

    let outcome = server.prepare().await;

    assert_eq!(
        server.prepared().await,
        Prepared::of(LISTED, [(&tenant, COPIED)]).claimed(&tenant, CLAIMED)
    );
    assert_eq!(outcome.resets, Vec::new());
    server.shut_down().await;
}

/// A schema that is altered, or a model that is replaced, begins another state, which counts its
/// copies from the start.
#[nervix_primitives::test]
async fn a_state_that_began_after_the_claim_is_taken_over_whatever_its_number() {
    let tenant = tenants_merged_from(Unit::partition(5))
        .next()
        .expect("a tenant moves in");
    let server = TakeOver::during(&ParametrizerPartitionEpoch::changed(None, EIGHT, FOUR)).await;
    let present = server.filed_under(&tenant, CLAIMED);
    let claimed = ClaimedCopy {
        state: RuntimeState::Deduplicator {
            schema: SchemaFingerprint::from_digest([2; 32]),
        },
        ..present
    };
    assert_ne!(
        claimed.state, present.state,
        "the schema was altered since the claim"
    );
    server.has_list_with_claims(&[(&tenant, Some(claimed))]);
    server.has_copy_of(&tenant).await;

    let outcome = server.prepare().await;

    assert_eq!(
        server.prepared().await,
        Prepared::of(LISTED, [(&tenant, COPIED)]).claimed(&tenant, CLAIMED)
    );
    assert_eq!(outcome.resets, Vec::new());
    server.shut_down().await;
}
