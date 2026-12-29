//! What the follower of a parametrizer partition holds once its owner told it something.
//!
//! Layer: test harness.
//! - **Owns.** The table a follower ends with after news that was cut short, after news it was out
//!   of reach for, once it is back, and under an owner that restarted from an older checkpoint.
//! - **Depends on.** Two nodes that apply one schedule over authenticated loopback transports, with
//!   the production partition services and request handlers on both.
//! - **Must not know.** How an entry point holds its record, or how a processor follows a branch.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, time::Duration};

use meticulous::ResultExt as _;
use nervix_execution::Executor;
use nervix_interconnect::{BranchPublicationResponse, Transport};
use nervix_models::{
    ClusterSchedule, CreateParametrizer, CreateRelay, CreateSchema, DataPlaneSettingOverrides,
    DataPlaneSettings, Model, NodeEndpoint, NodeSchedule, ParametrizerPartitions, ParseAsType,
    RelayParametrization, ResolvedParametrization, ResolvedParametrizerPartitions, ScheduledDomain,
    SchemaField, SchemaFingerprint,
};
use nervix_primitives::{
    sync::{
        Notify,
        atomic::{AtomicBool, Ordering},
    },
    time::timeout,
};
use nonzero_ext::nonzero;

use super::{
    linked_branches::LinkedBranches,
    tests::{at, ordered, tenant},
    *,
};
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::{
        RuntimeEnvironment, RuntimeSettings,
        test_fixtures::{
            attach_loopback_cluster_over, domain, named, test_event_relays, unpaced_domain_state,
        },
    },
};

/// How often an owner looks at its partition by itself.
const MAINTENANCE_INTERVAL: Duration = Duration::from_millis(20);

/// So long that an owner never looks at its partition by itself while a test runs.
pub(super) const NO_MAINTENANCE_TICK: Duration = Duration::from_secs(3600);

/// How long a test waits for something before it reports that it never happens. Far longer than any
/// of it takes on a loaded host.
pub(super) const HANG_GUARD: Duration = Duration::from_secs(30);

/// Every tenant these tests place.
const TENANTS: [&str; 5] = ["acme", "beta", "delta", "echo", "gamma"];

/// The node that owns the partition.
fn owning() -> ClusterNodeName {
    named("node-1")
}

/// The node that follows it, because it runs the relay of its branches.
fn following() -> ClusterNodeName {
    named("node-2")
}

pub(super) fn by_tenant() -> ParametrizerName {
    named("by_tenant")
}

/// The one partition of `by_tenant`.
fn partition() -> BranchPartitionSubject {
    BranchPartitionSubject {
        domain: domain("default"),
        parametrizer: by_tenant(),
        unit: Unit::SINGLE,
        epoch: PartitionEpochNumber::FIRST,
    }
}

/// The key of the partition's branches.
fn tenant_key() -> CreateSchema {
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

fn parametrized_by_tenant() -> Option<ResolvedParametrization> {
    Some(ResolvedParametrization::parametrized(
        by_tenant(),
        tenant_key(),
        ResolvedParametrizerPartitions::ONE,
    ))
}

fn fingerprint() -> SchemaFingerprint {
    SchemaFingerprint::from_digest([1; 32])
}

/// A relay of the partition's branches, on the following node.
pub(in crate::runtime) fn followed_relay() -> NodeSchedule {
    NodeSchedule::new(
        Model::Relay(CreateRelay {
            labels: Default::default(),
            name: named("tenant_events"),
            schema: named("event"),
            buffer: nonzero!(2usize),
            parametrization: RelayParametrization::parametrized_by(by_tenant()),
            materialized_state: None,
        }),
        fingerprint(),
    )
    .with_resolved_parametrization(parametrized_by_tenant())
    .placed_on(Some(following()), vec![following()])
}

/// `default` with `by_tenant` on the owning node, which keeps two branches in one partition, and
/// with a relay of its branches on the following node.
fn scheduled() -> ScheduledDomain {
    let key = tenant_key();
    let parametrizer = NodeSchedule::new(
        Model::Parametrizer(CreateParametrizer {
            labels: Default::default(),
            name: by_tenant(),
            schema: key.name.clone(),
            ttl: "1h".to_owned(),
            partitions: ParametrizerPartitions::Direct(nonzero!(1u16)),
            max_branches: nonzero!(2u64),
        }),
        fingerprint(),
    )
    .with_resolved_parametrization(parametrized_by_tenant())
    .placed_on(Some(owning()), vec![owning()]);
    let mut nodes = test_event_relays(&[]);
    nodes.push(NodeSchedule::new(Model::Schema(key), fingerprint()));
    nodes.push(parametrizer);
    nodes.push(followed_relay());
    ScheduledDomain::new(domain("default"), nodes, Vec::new())
}

/// The incarnation of each tenant's branch in `branches`.
fn incarnations(branches: &LinkedBranches) -> BTreeMap<&'static str, u64> {
    let mut held = BTreeMap::new();
    for (key, entry) in branches.iter() {
        let name = TENANTS
            .into_iter()
            .find(|name| tenant(name) == *key)
            .expect("a table holds only tenants these tests place");
        held.insert(name, entry.incarnation);
    }
    held
}

/// The runtime of a node whose owners look at their partitions every `maintenance_interval`, and never
/// for expired branches.
pub(super) fn runtime_looking_every(maintenance_interval: Duration) -> Runtime {
    let mut settings = RuntimeSettings::resolve(Some(maintenance_interval), None)
        .assured("any positive interval is a valid snapshot interval");
    settings.data_plane = DataPlaneSettings::resolve(DataPlaneSettingOverrides {
        branch_expiration_scan: Some(NO_MAINTENANCE_TICK),
        ..Default::default()
    })
    .assured("any positive interval is a valid scan interval");
    Runtime::with_environment(RuntimeEnvironment::transient(Executor::default()), settings)
        .assured("a runtime without a state store opens nothing that can fail")
}

/// One node of the test cluster.
pub(in crate::runtime) struct TestNode {
    pub(in crate::runtime) runtime: Runtime,
    pub(in crate::runtime) transport: Transport,
}

impl TestNode {
    /// The node `name` with the test schedule applied as the control plane applies it. Its
    /// partition service does nothing by itself, so that a test decides what a follower hears. An
    /// owner whose maintenance the test starts looks at its partition every `maintenance_interval`,
    /// and never for expired branches.
    async fn start(
        name: &ClusterNodeName,
        authority: &TestCertificateAuthority,
        maintenance_interval: Duration,
    ) -> Self {
        let transport = authority.interconnect("test", name).await;
        let runtime = runtime_looking_every(maintenance_interval);
        attach_loopback_cluster_over(&runtime, name, transport.clone()).await;
        runtime.sync_domains(&BTreeMap::from([(
            domain("default"),
            unpaced_domain_state("default"),
        )]));
        runtime
            .apply_cluster_schedule(name, &ClusterSchedule::from_iter([scheduled()]))
            .await
            .assured("the test schedule applies");
        let node = Self { runtime, transport };
        drop(node.service().maintenance.lock().take());
        node
    }

    /// The service this node installed for the partition.
    pub(super) fn service(&self) -> Arc<ParametrizerPartitionService> {
        self.runtime
            .inner
            .parametrizer_partitions
            .get(&partition_key(&partition()))
            .expect("this node installed the partition's service")
            .value()
            .clone()
    }
}

/// What the following node does with the owner's news.
#[derive(Default)]
struct News {
    /// News is heard, and its request gets no further.
    withheld: AtomicBool,
    heard: Notify,
}

impl News {
    /// Lets one request of the owner through to the follower, or keeps it for good.
    async fn arrive(&self) {
        if self.withheld.load(Ordering::SeqCst) {
            self.heard.notify_one();
            std::future::pending::<()>().await;
        }
    }
}

/// The registry an owner starts from again.
struct Checkpoint {
    entries: Vec<BranchSnapshotEntry<BranchKey>>,
    version: u64,
}

/// A partition's owner and its one follower, each on a node of its own.
pub(in crate::runtime) struct OwnerAndFollower {
    pub(in crate::runtime) owner: TestNode,
    pub(in crate::runtime) follower: TestNode,
    news: Arc<News>,
}

impl OwnerAndFollower {
    pub(in crate::runtime) async fn start() -> Self {
        Self::start_looking_every(MAINTENANCE_INTERVAL).await
    }

    /// An owner that looks at its partition by itself every `maintenance_interval`, once a test
    /// starts its maintenance.
    pub(super) async fn start_looking_every(maintenance_interval: Duration) -> Self {
        let authority = TestCertificateAuthority::generate();
        let owner = TestNode::start(&owning(), &authority, maintenance_interval).await;
        let follower = TestNode::start(&following(), &authority, maintenance_interval).await;
        let news = Arc::new(News::default());
        follower
            .transport
            .register_handler::<BranchPublicationRequest, _, _>({
                let runtime = follower.runtime.clone();
                let news = news.clone();
                move |context, request| {
                    let runtime = runtime.clone();
                    let news = news.clone();
                    let peer = context.peer_node_id().clone();
                    async move {
                        news.arrive().await;
                        let answer = runtime.answer_branch_publication(&peer, request).await;
                        BranchPublicationResponse {
                            result: answer.map_err(BranchExchangeRefusal::Operation),
                        }
                    }
                }
            })
            .assured("the fixture registers each handler once");
        owner
            .transport
            .register_handler::<BranchTablePageRequest, _, _>({
                let runtime = owner.runtime.clone();
                move |_context, request| {
                    let runtime = runtime.clone();
                    async move {
                        let answer = runtime.answer_branch_table_page(&request);
                        BranchOwnershipResponse {
                            result: answer.map_err(BranchExchangeRefusal::Operation),
                        }
                    }
                }
            })
            .assured("the fixture registers each handler once");
        owner
            .transport
            .register_handler::<BranchOwnershipRequest, _, _>({
                let runtime = owner.runtime.clone();
                move |context, request| {
                    let runtime = runtime.clone();
                    let peer = context.peer_node_id().clone();
                    async move {
                        let answer = runtime.answer_branch_ownership(&peer, request).await;
                        BranchOwnershipResponse {
                            result: answer.map_err(BranchExchangeRefusal::Operation),
                        }
                    }
                }
            })
            .assured("the fixture registers each handler once");
        follower
            .transport
            .register_outbound_target(owning(), NodeEndpoint::from(owner.transport.local_addr()));
        let nodes = Self {
            owner,
            follower,
            news,
        };
        nodes.follower_comes_back();
        nodes
    }

    /// Runs `change` on the partition's owner.
    async fn with_owner<T>(&self, change: impl FnOnce(&mut ParametrizerPartition) -> T) -> T {
        let service = self.owner.service();
        let mut guard = service.owner.lock().await;
        change(guard.as_mut().expect("the owning node owns the partition"))
    }

    /// The follower stops counting as alive on the owner's node, which closes the connections
    /// between the two.
    pub(super) fn follower_goes_out_of_reach(&self) {
        self.owner
            .transport
            .replace_live_nodes(&BTreeSet::from([owning()]));
    }

    /// The follower counts as alive on the owner's node, which reaches it at its address.
    ///
    /// The follower's node can still hold the connection that the owner closed as the follower went
    /// out of reach. What it asks there fails, and is asked again over the next one.
    pub(super) fn follower_comes_back(&self) {
        self.owner
            .transport
            .replace_live_nodes(&BTreeSet::from([owning(), following()]));
        self.owner.transport.register_outbound_target(
            following(),
            NodeEndpoint::from(self.follower.transport.local_addr()),
        );
    }

    /// The follower's node begins to follow the partition anew, as one does that a unit has just
    /// moved to. It knows none of the partition's branches then, and nobody tells the owner.
    pub(in crate::runtime) fn follower_begins_anew(&self) {
        let runtime = &self.follower.runtime;
        let subject = partition();
        runtime.install_partition_service(
            &ParametrizerPartitionService::new(
                subject.clone(),
                None,
                owning(),
                RelayPartitioning::Whole,
                tenant_order(),
                self.follower.service().generation,
                OwnershipHandoffFreezeState::of_unit(runtime, partition_key(&subject)),
                None,
                runtime.parametrizer_branch_changes(&subject.domain, &subject.parametrizer),
            ),
            None,
        );
        assert!(self.followed().is_empty());
    }

    /// Asks the owner for the branch of a first record of tenant `name`, as an entry point of its
    /// node does.
    pub(in crate::runtime) async fn place(&self, name: &str, accepted_at: i64) {
        self.owner
            .runtime
            .place_entrypoint_branch(
                &domain("default"),
                &by_tenant(),
                &tenant(name),
                at(accepted_at),
                1,
            )
            .await
            .expect("the partition places a key of its own");
    }

    /// Asks for the branch of tenant `name`, and ends that request once the follower's node heard
    /// the news and before the follower took it, as when the node that asked stops.
    async fn place_cut_short(&self, name: &str, accepted_at: i64) {
        self.news.withheld.store(true, Ordering::SeqCst);
        timeout(HANG_GUARD, async {
            nervix_primitives::select! {
                () = self.place(name, accepted_at) => {
                    panic!("a place waits for the follower to take its news");
                }
                () = self.news.heard.notified() => {}
            }
        })
        .await
        .expect("the owner tells its follower of a new branch");
        self.news.withheld.store(false, Ordering::SeqCst);
    }

    /// Lets the owner look at its partition by itself again.
    async fn start_maintenance(&self) {
        self.owner
            .runtime
            .start_parametrizer_partition_maintenance(&self.owner.service());
    }

    async fn checkpoint(&self) -> Checkpoint {
        self.with_owner(|owner| Checkpoint {
            entries: owner.registry.snapshot_entries(),
            version: owner.registry.version(),
        })
        .await
    }

    /// Ends the owner without a last save and starts it again from `checkpoint`, as its node does
    /// when it runs again after a crash.
    async fn restart_owner_from(&self, checkpoint: Checkpoint) {
        let (limit, ttl) = self.with_owner(|owner| (owner.limit, owner.ttl)).await;
        let mut owner = ParametrizerPartition::new(
            partition(),
            limit,
            ttl,
            vec![following()],
            tenant_order(),
            nervix_models::CheckpointLineage::new(1).into(),
        );
        for BranchSnapshotEntry {
            key,
            last_ingestion,
            incarnation,
            wasm,
            claimed_in,
        } in checkpoint.entries
        {
            owner.restore_entry(ordered(&key), last_ingestion, incarnation, wasm, claimed_in);
        }
        owner.registry.set_version(checkpoint.version);
        owner.table.version = checkpoint.version;
        let runtime = &self.owner.runtime;
        let subject = partition();
        runtime.install_partition_service(
            &ParametrizerPartitionService::new(
                subject.clone(),
                Some(owner),
                owning(),
                RelayPartitioning::Whole,
                tenant_order(),
                self.owner.service().generation,
                OwnershipHandoffFreezeState::of_unit(runtime, partition_key(&subject)),
                None,
                runtime.parametrizer_branch_changes(&subject.domain, &subject.parametrizer),
            ),
            None,
        );
    }

    /// The branches the owner decided on.
    async fn decided(&self) -> BTreeMap<&'static str, u64> {
        self.with_owner(|owner| incarnations(&owner.table.branches))
            .await
    }

    /// The branches the follower knows of.
    pub(super) fn followed(&self) -> BTreeMap<&'static str, u64> {
        incarnations(&self.follower.service().view.load().branches)
    }

    pub(in crate::runtime) async fn assert_follower_knows_what_was_decided(&self) {
        assert_eq!(
            self.followed(),
            self.decided().await,
            "the follower knows exactly the branches the owner decided on"
        );
    }

    /// Waits until the follower knows what the owner decided, without another request of an entry
    /// point.
    async fn follower_learns_what_was_decided(&self) {
        let mut changes = self.follower.service().changes();
        let learned = timeout(HANG_GUARD, async {
            while self.followed() != self.decided().await {
                nervix_primitives::task::consume_budget().await;
                changes
                    .changed()
                    .await
                    .assured("this test holds the follower's service");
            }
        })
        .await;
        self.assert_follower_knows_what_was_decided().await;
        assert!(learned.is_ok(), "the follower learned it in time");
    }
}

/// A place ends with the request that asked for it. When it ends while the owner tells a follower,
/// nobody knows whether the follower took the news. The owner's next news repairs that.
#[nervix_primitives::test]
async fn a_follower_catches_up_with_news_that_was_cut_short() {
    let nodes = OwnerAndFollower::start().await;
    nodes.place("acme", 1).await;
    nodes.place("beta", 2).await;
    nodes.assert_follower_knows_what_was_decided().await;

    // The partition keeps two branches, so `gamma` takes the place of `acme`.
    nodes.place_cut_short("gamma", 3).await;
    assert!(
        nodes.followed().contains_key("acme"),
        "the follower did not take the news"
    );

    nodes.place("delta", 4).await;
    nodes.assert_follower_knows_what_was_decided().await;
}

/// No further news may follow the news that was cut short. The owner's own look at its partition
/// repairs the follower then.
#[nervix_primitives::test]
async fn a_follower_catches_up_when_nothing_follows_the_news_that_was_cut_short() {
    let nodes = OwnerAndFollower::start().await;
    nodes.place("acme", 1).await;
    nodes.place("beta", 2).await;
    nodes.place_cut_short("gamma", 3).await;

    nodes.start_maintenance().await;
    nodes.follower_learns_what_was_decided().await;
}

/// An owner does not wait for a follower that is out of reach. The follower gets the whole table
/// with the next news once it is back, since that news alone leaves out what it missed.
#[nervix_primitives::test]
async fn a_follower_catches_up_with_news_it_was_out_of_reach_for() {
    let nodes = OwnerAndFollower::start().await;
    nodes.place("acme", 1).await;
    nodes.follower_goes_out_of_reach();
    nodes.place("beta", 2).await;
    nodes.follower_comes_back();

    nodes.place("gamma", 3).await;
    nodes.assert_follower_knows_what_was_decided().await;
}

/// A follower that is back learns what it missed even when nothing new happens. The owner's own
/// look at its partition sees to it when nobody noticed the follower's return.
#[nervix_primitives::test]
async fn a_follower_that_is_back_catches_up_when_nothing_follows() {
    let nodes = OwnerAndFollower::start().await;
    nodes.place("acme", 1).await;
    nodes.follower_goes_out_of_reach();
    nodes.place("beta", 2).await;
    nodes.follower_comes_back();

    nodes.start_maintenance().await;
    nodes.follower_learns_what_was_decided().await;
}

/// The return of a follower is enough for it to learn what it missed: a branch that began, and one
/// that ended. Nobody asks the owner for a branch then, and the owner looks at its partition by
/// itself only long after.
#[nervix_primitives::test]
async fn the_return_of_a_follower_brings_it_what_it_missed() {
    let nodes = OwnerAndFollower::start_looking_every(NO_MAINTENANCE_TICK).await;
    nodes.start_maintenance().await;
    nodes.place("acme", 1).await;
    nodes.place("beta", 2).await;
    nodes.follower_goes_out_of_reach();
    // The partition keeps two branches, so `gamma` takes the place of `acme`.
    nodes.place("gamma", 3).await;
    assert!(
        nodes.followed().contains_key("acme"),
        "a follower out of reach hears nothing"
    );

    nodes.follower_comes_back();
    nodes.follower_learns_what_was_decided().await;
}

/// An owner that crashed goes on from its last checkpoint, whose version can be lower than the one
/// a follower has already seen. The follower takes that owner's table and its later news all the
/// same, though it was out of reach when the owner first told the others.
#[nervix_primitives::test]
async fn a_follower_takes_the_table_of_an_owner_that_restarted_behind_it() {
    let nodes = OwnerAndFollower::start().await;
    nodes.place("acme", 1).await;
    let checkpoint = nodes.checkpoint().await;
    for (name, accepted_at) in [("beta", 2), ("gamma", 3), ("acme", 4), ("beta", 5)] {
        nodes.place(name, accepted_at).await;
    }
    let seen = nodes.follower.service().view.load().version;

    nodes.restart_owner_from(checkpoint).await;
    nodes.follower_goes_out_of_reach();
    nodes.place("delta", 6).await;
    nodes.follower_comes_back();
    nodes.place("echo", 7).await;

    let decided = nodes.with_owner(|owner| owner.table.version).await;
    assert!(
        decided < seen,
        "the owner is still behind the version {seen} its follower saw, at {decided}"
    );
    nodes.assert_follower_knows_what_was_decided().await;
}
