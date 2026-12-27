//! When a materialized relay unit has the holder of a row it claimed forget the row, while other
//! units claim rows from it.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a unit that both partition counts of a change schedule, so it takes rows
//!   over while it gives others away: a claimed row stays with its holder until the unit's replicas
//!   were offered it, even when a save made for a forget has stored it already, and until each of
//!   them confirmed that it has the row; a row that a restarted unit claims again is safe at once
//!   where the unit has no replicas, after what the unit restored was offered where a save may have
//!   kept that from them; a holder that waits for the unit to take a row over has the replicas
//!   offered the row at once, unless the unit gave another one away that they have yet to hear of;
//!   and a copy of the unit's node keeps it from taking rows over, but not from confirming what
//!   others had it forget.
//! - **Depends on.** The relay state task, its partition moves, the relay's checkpoint writer and
//!   the runtime test fixtures.
//! - **Must not know.** How the leader plans or retires a transition, or how an offer travels to a
//!   replica.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_execution::Executor;
use nervix_interconnect::{
    PartitionCatalogKey, PartitionKeyDemandRequest, PartitionTransitionAnswer,
    PartitionTransitionRequest,
};
use nervix_models::{CheckpointLineage, CheckpointRevision, ClusterNodeName};
use nervix_vm::SchemaSensitivity;

use super::*;
use crate::runtime::{
    CheckpointOwners, CheckpointWriter, DomainRoutingSnapshot, MaterializedGeneration,
    MaterializedGenerationRecord, RuntimeMaterializedRelaySpec, ScheduledStateAssignment,
    ScheduledStateIdentity, StateSyncAck,
    test_fixtures::{
        RelayOffers, attach_loopback_cluster, install_test_domain_revision, place_test_units,
        test_execution_revision,
    },
    test_parametrization,
};

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "relay_several_copies_tests.rs"]
mod several_copies;

/// How long the tests watch a row that nobody may ask its holder to forget yet.
const NOTHING_ASKED: Duration = Duration::from_millis(500);

/// The owner history in which the units' rows were stored before they started here, and the later
/// one they run in now, as units do whose server restarted or that moved to another one.
const STORED_IN: CheckpointLineage = CheckpointLineage::new(4);
const RUNNING_IN: CheckpointLineage = CheckpointLineage::new(5);

/// The revision of the rows every unit starts over.
const RESTORED: u64 = 3;

/// The node that runs the units, and the one that keeps a copy of a unit's rows where a test's
/// schedule says so.
const LOCAL: &str = "node-1";
const REPLICA: &str = "node-2";

/// The unit that keeps `alef`, gives `delta` to [`NEWCOMER`] and takes `zeta` over from [`HOLDER`].
const BOTH: Unit = Unit::partition(1);
const HOLDER: Unit = Unit::partition(2);
/// A unit only the new count schedules, so nobody claims rows from it.
const NEWCOMER: Unit = Unit::partition(4);
/// The remaining unit that the former count scheduled, whose list of rows every claimant reads too.
const BYSTANDER: Unit = Unit::partition(0);

/// A materialized relay whose parametrizer goes from three partitions to five, on one node that
/// runs its units and makes their regular saves once in an hour.
struct ChangingRelay {
    runtime: Runtime,
    domain: DomainName,
    relay: RelayName,
    schema: Arc<CompiledSchema>,
    epoch: ParametrizerPartitionEpoch,
    _directory: tempfile::TempDir,
}

/// One unit of the relay as its node runs it.
struct ChangingUnit {
    read: MaterializedRelayStateRead,
    offers: RelayOffers,
    writer: CheckpointWriter,
    commands: mpsc::Sender<RelayStateCommand>,
    input: RelayBroadcast<RelayRecordBatch>,
}

impl ChangingRelay {
    /// The relay of a parametrizer whose partition count says where each key belongs.
    async fn new() -> Self {
        Self::in_epoch(ParametrizerPartitionEpoch::changed(
            None,
            direct(3),
            direct(5),
        ))
        .await
    }

    async fn in_epoch(epoch: ParametrizerPartitionEpoch) -> Self {
        let directory = tempfile::tempdir().assured("the test host provides a temporary directory");
        let database = fjall::Database::builder(directory.path())
            .open()
            .assured("a new directory opens as a database");
        let runtime = Runtime::with_persistence(Some(database), Duration::from_secs(3_600))
            .assured("the runtime opens its state store");
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let node = named::<ClusterNodeName>(LOCAL);
        attach_loopback_cluster(&runtime, &node).await;
        let relay = named::<RelayName>("profiles");
        let schema = test_schema(&[("value", ParseAsType::I64)]);
        // Every claim step finds the unit it asks on this node.
        let mut revision = test_execution_revision(&domain, Vec::new());
        place_test_units(
            &mut revision,
            &NodeRef::new(ModelKind::Relay, &relay),
            [BYSTANDER, BOTH, HOLDER, NEWCOMER],
            &node,
        );
        Arc::get_mut(&mut revision)
            .assured("the revision was built here and is not shared yet")
            .partition_epochs
            .insert(named("by_tenant"), epoch.clone());
        let declared = RuntimeMaterializedRelaySpec::new(
            schema.arrow_schema(),
            SchemaSensitivity::default(),
            test_parametrization(&[("tenant", ParseAsType::String)]),
        );
        install_test_domain_revision(
            &runtime,
            &domain,
            revision,
            DomainRoutingSnapshot {
                materialized_stream_specs: [(relay.clone(), declared)].into_iter().collect(),
                ..DomainRoutingSnapshot::default()
            },
        );
        Self {
            runtime,
            domain,
            relay,
            schema,
            epoch,
            _directory: directory,
        }
    }

    /// The part `unit` takes in the change.
    fn transition(&self, unit: Unit) -> UnitPartitionTransition {
        let change = self
            .epoch
            .transition
            .as_ref()
            .assured("the fixture's epoch begins with a change that moves keys");
        UnitPartitionTransition {
            parametrizer: named("by_tenant"),
            epoch: self.epoch.number,
            current: RelayPartitioning::of_partitions(self.epoch.partitions),
            previous: RelayPartitioning::of_partitions(change.previous),
            holding: Default::default(),
            unit,
        }
    }

    fn placement(&self, unit: Unit, history: CheckpointLineage) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: history.into(),
            domain: self.domain.clone(),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::from(&self.relay),
            unit,
            branch_key: None,
        }
    }

    /// Stores `rows` as what `unit` held before it started here.
    async fn store_rows(&self, unit: Unit, rows: Vec<(BranchKey, RuntimeRow)>) {
        let mut records = Vec::with_capacity(rows.len());
        for (key, row) in rows {
            records.push(MaterializedGenerationRecord {
                _identity: None,
                branch: Some(key),
                row,
                standing: Default::default(),
            });
        }
        let container =
            MaterializedGeneration::new(RESTORED, 1, 1, self.schema.arrow_schema(), records)
                .encode_resident_container(&Executor::default())
                .await
                .assured("a handful of rows encodes");
        self.runtime
            .inner
            .state_store
            .as_ref()
            .assured("the fixture's runtime has a state store")
            .persist_latest_snapshot(&self.placement(unit, STORED_IN), RESTORED, &container)
            .assured("the unit's rows are stored");
    }

    /// Starts `unit` over the stored rows of `tenants`. No other node keeps a copy of its rows.
    async fn start(&self, unit: Unit, tenants: &[&str]) -> ChangingUnit {
        self.start_over(unit, Self::rows_of(tenants), &[]).await
    }

    /// Starts `unit` over the stored rows of `tenants`, in a schedule that has [`REPLICA`] keep a
    /// copy of its rows.
    async fn start_replicated(&self, unit: Unit, tenants: &[&str]) -> ChangingUnit {
        self.start_over(unit, Self::rows_of(tenants), &[REPLICA])
            .await
    }

    /// One row of each of `tenants`.
    fn rows_of(tenants: &[&str]) -> Vec<(BranchKey, RuntimeRow)> {
        let mut rows = Vec::with_capacity(tenants.len());
        for name in tenants {
            let key = string_branch_key("tenant", name).assured("a tenant's key has a field");
            rows.push((key, relay_row(41, 1)));
        }
        rows
    }

    /// Starts `unit` over the stored `rows`, of which the schedule has `replicas` keep a copy.
    async fn start_over(
        &self,
        unit: Unit,
        rows: Vec<(BranchKey, RuntimeRow)>,
        replicas: &[&str],
    ) -> ChangingUnit {
        if !rows.is_empty() {
            self.store_rows(unit, rows).await;
        }
        let placement = self.placement(unit, RUNNING_IN);
        let node = named::<ClusterNodeName>(LOCAL);
        self.runtime.publish_unit_state_assignment(
            placement.unit_ref(),
            ScheduledStateAssignment {
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    wasm_state_generations: None,
                },
                checkpoint_owners: Some(CheckpointOwners {
                    primary: Some(node.clone()),
                    executors: BTreeSet::from([node]),
                    replicas: replicas.iter().map(|replica| named(replica)).collect(),
                }),
                checkpoint_lineage: RUNNING_IN,
            },
        );
        self.runtime
            .prepare_materialized_stream_restore(&placement, &self.schema.arrow_schema())
            .await
            .assured("the unit's stored rows open");
        let assignment = self.runtime.replicated_materialized_stream_state(
            placement,
            self.schema.arrow_schema(),
            None,
            Vec::new(),
            None,
        );
        let state = assignment
            .originator
            .assured("a unit without an owner is this process's own");
        let read = state.read().clone();
        let offers = RelayOffers::of(&read);
        let writer = self
            .runtime
            .spawn_materialized_stream_snapshot_task(assignment.persistence)
            .assured("a node with a state store writes the unit's checkpoints");
        let input = RelayBroadcast::with_capacity(nonzero_capacity(2));
        let transition = self.transition(unit);
        let task = self.runtime.spawn_relay_state_task(
            &self.domain,
            RelayStateTaskSpec {
                relay: self.relay.clone(),
                unit,
                partitioning: transition.current,
                state,
                // No partition of the parametrizer runs here, so the unit follows none.
                parametrizer: None,
                receiver: RelayRuntimeFanIn::new(input.new_receiver()),
                transition: Some(transition),
                parked_capacity: 2,
            },
        );
        let commands = task.commands.clone();
        self.runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the fixture installed the domain's execution above")
            .relay_state_tasks
            .insert(RelayUnitRef::new(self.relay.clone(), unit), task);
        ChangingUnit {
            read,
            offers,
            writer,
            commands,
            input,
        }
    }

    /// Takes the word of [`REPLICA`] that it has revision `lsm` of the rows of `unit`.
    fn replica_has(&self, unit: Unit, lsm: u64) {
        let confirmed = StateSyncAck {
            placement: self.placement(unit, RUNNING_IN),
            revision: CheckpointRevision::new(RUNNING_IN, lsm),
        };
        self.runtime
            .handle_state_replication_ack(&named(REPLICA), confirmed);
    }

    /// Pauses the domain and has this node begin the copy a backup asks it for.
    fn begin_copy(&self) {
        install_test_domain_status(&self.runtime, &self.domain, DomainStatus::Paused);
        self.runtime
            .hold_domain_for_capture(&self.domain)
            .assured("this node has the domain");
    }

    /// Ends the pause, as the backup does once every node ended its copy.
    fn resume(&self) {
        install_test_domain_status(&self.runtime, &self.domain, DomainStatus::Running);
    }

    /// The claim in which `claimant` takes rows of `holder` over.
    fn claim(&self, holder: Unit, claimant: Unit) -> PartitionClaimSubject {
        PartitionClaimSubject {
            domain: self.domain.clone(),
            entity: NodeRef::new(ModelKind::Relay, &self.relay),
            epoch: self.epoch.number,
            holder,
            claimant,
        }
    }

    /// Has `holder` demand that `claimant` takes over the row of `tenant`, as it does while batches
    /// of the tenant wait there for that.
    fn demand(&self, holder: Unit, claimant: Unit, tenant: &str) {
        let demanded = PartitionKeyDemandRequest {
            subject: self.claim(holder, claimant),
            key: BranchKey::to_remote_key(&string_branch_key("tenant", tenant)),
        };
        self.runtime
            .answer_partition_key_demand(demanded)
            .assured("the claimant's unit takes part in the change on this node");
    }

    /// Has `holder` forget the row of `tenant`, which `claimant` took over.
    async fn forget(&self, holder: Unit, claimant: Unit, tenant: &str) {
        let key = string_branch_key("tenant", tenant).assured("a tenant's key has a field");
        let request = PartitionTransitionRequest::Forget {
            subject: self.claim(holder, claimant),
            keys: vec![PartitionCatalogKey::from(&key)],
        };
        assert_eq!(
            self.runtime.answer_partition_transition(request).await,
            Ok(PartitionTransitionAnswer::Forgotten)
        );
    }
}

impl ChangingUnit {
    fn holds(&self, tenant: &str) -> bool {
        self.read
            .record(&string_branch_key("tenant", tenant))
            .is_some()
    }

    /// Waits until the unit holds the row of `tenant`.
    async fn until_held(&self, tenant: &str) {
        until_rows(&self.read, || self.holds(tenant)).await;
    }

    /// Waits until the unit deleted the row of `tenant`, which it does as soon as it is asked to
    /// forget it.
    async fn until_forgotten(&self, tenant: &str) {
        until_rows(&self.read, || !self.holds(tenant)).await;
    }

    /// Checks that nobody asks the unit to forget the row of `tenant`, because of `reason`.
    async fn still_holds(&self, tenant: &str, reason: &str) {
        let forgotten = timeout(NOTHING_ASKED, self.until_forgotten(tenant)).await;
        assert!(forgotten.is_err(), "{reason}");
    }
}

/// The save that lets the unit confirm that it forgot `delta` stores `zeta` as well. The unit's
/// replicas hear of neither before the next regular save, so until then the copies `zeta`'s holder
/// and the holder's replicas keep are the only ones beside this node's.
#[nervix_primitives::test]
async fn a_claimed_row_stays_with_its_holder_until_the_replicas_were_offered_it() {
    let relay = ChangingRelay::new().await;
    let _bystander = relay.start(BYSTANDER, &[]).await;
    let holder = relay.start(HOLDER, &["zeta"]).await;
    let mut both = relay.start(BOTH, &["alef", "delta"]).await;
    both.until_held("zeta").await;

    relay.forget(BOTH, NEWCOMER, "delta").await;
    holder
        .still_holds("zeta", "the claimant's replicas have not heard of the row")
        .await;
    assert_eq!(both.offers.newest(), None);

    both.writer.write_last();
    holder.until_forgotten("zeta").await;
    assert_eq!(both.offers.newest(), Some(both.read.current_lsm()));
}

/// An offer waits for no replica, and the one of this unit is long in taking what it was offered.
/// The holder keeps the row until the replica confirmed a revision that has it. Were the unit's node
/// lost for good before that, nobody but the holder would have the row.
#[nervix_primitives::test]
async fn a_claimed_row_stays_with_its_holder_until_the_replica_confirmed_it() {
    let relay = ChangingRelay::new().await;
    let _bystander = relay.start(BYSTANDER, &[]).await;
    let holder = relay.start(HOLDER, &["zeta"]).await;
    let mut both = relay.start_replicated(BOTH, &["alef"]).await;
    both.until_held("zeta").await;
    let claimed = both.read.current_lsm();

    both.writer.write_last();
    holder
        .still_holds(
            "zeta",
            "the replica was offered the row and has yet to take it",
        )
        .await;
    assert_eq!(both.offers.newest(), Some(claimed));

    relay.replica_has(BOTH, RESTORED);
    holder
        .still_holds("zeta", "what the replica has is from before the claim")
        .await;

    relay.replica_has(BOTH, claimed);
    holder.until_forgotten("zeta").await;
}

/// The rows a unit starts over can have a claimed row already. Its replica may have been as far
/// behind as the row's holder when the unit ended, so the holder keeps the row until the replica
/// confirmed the rows the unit started over.
#[nervix_primitives::test]
async fn a_row_claimed_again_stays_with_its_holder_until_the_replica_confirmed_it() {
    let relay = ChangingRelay::new().await;
    let _bystander = relay.start(BYSTANDER, &[]).await;
    let holder = relay.start(HOLDER, &["zeta"]).await;
    let mut both = relay.start_replicated(BOTH, &["alef", "zeta"]).await;

    holder
        .still_holds(
            "zeta",
            "the replica was offered the row and has yet to take it",
        )
        .await;
    assert_eq!(both.offers.newest(), Some(RESTORED));

    relay.replica_has(BOTH, RESTORED);
    holder.until_forgotten("zeta").await;
}

/// Batches of `zeta` can wait at its holder until the row has left that one. The replicas of the
/// unit that has the row by then are offered it at once, long before the next regular save, and the
/// holder is asked to forget it.
#[nervix_primitives::test]
async fn a_claimed_row_is_offered_and_forgotten_at_once_when_its_holder_waits_for_that() {
    let relay = ChangingRelay::new().await;
    let _bystander = relay.start(BYSTANDER, &[]).await;
    let holder = relay.start(HOLDER, &["zeta"]).await;
    let mut both = relay.start(BOTH, &["alef"]).await;
    both.until_held("zeta").await;

    relay.demand(HOLDER, BOTH, "zeta");
    holder.until_forgotten("zeta").await;
    assert_eq!(both.offers.newest(), Some(both.read.current_lsm()));
}

/// The same demand changes nothing while the unit's replicas have yet to hear that it gave `delta`
/// away. The unit that took `delta` over may be the only one that has the row beside these replicas,
/// so they are offered `zeta` with the next regular save.
#[nervix_primitives::test]
async fn a_demanded_row_is_not_offered_ahead_of_time_with_one_that_was_given_away() {
    let relay = ChangingRelay::new().await;
    let _bystander = relay.start(BYSTANDER, &[]).await;
    let holder = relay.start(HOLDER, &["zeta"]).await;
    let mut both = relay.start(BOTH, &["alef", "delta"]).await;
    both.until_held("zeta").await;
    relay.forget(BOTH, NEWCOMER, "delta").await;

    relay.demand(HOLDER, BOTH, "zeta");
    let forgotten = timeout(NOTHING_ASKED, holder.until_forgotten("zeta")).await;
    assert!(
        forgotten.is_err(),
        "the holder was asked to forget a row the claimant's replicas have not heard of"
    );
    assert_eq!(both.offers.newest(), None);

    both.writer.write_last();
    holder.until_forgotten("zeta").await;
    assert_eq!(both.offers.newest(), Some(both.read.current_lsm()));
}

/// A unit that starts again claims every row again that its holder still lists. This one had stored
/// `zeta` before, so the claim changes nothing and the row is safe here at once, long before the
/// next regular save. The save that stored it may have been made for a forget, which the restart
/// kept from the replicas, so they are offered the restored rows first.
#[nervix_primitives::test]
async fn a_row_claimed_again_is_offered_and_forgotten_long_before_the_next_regular_save() {
    let relay = ChangingRelay::new().await;
    let _bystander = relay.start(BYSTANDER, &[]).await;
    let holder = relay.start(HOLDER, &["zeta"]).await;
    let mut both = relay.start(BOTH, &["alef", "zeta"]).await;

    holder.until_forgotten("zeta").await;
    assert_eq!(both.offers.newest(), Some(RESTORED));
    assert!(both.holds("zeta"));
}

/// While a backup copies the unit's node, the unit takes no row over that no record waits for, so
/// the copies find the rows where they were. What others ask of it goes on: it still confirms that
/// it forgot a row as soon as its node has stored that.
#[nervix_primitives::test]
async fn a_unit_confirms_what_it_forgot_while_a_copy_of_its_node_holds_its_own_claims_back() {
    let relay = ChangingRelay::new().await;
    let _bystander = relay.start(BYSTANDER, &[]).await;
    let _holder = relay.start(HOLDER, &["zeta"]).await;
    relay.begin_copy();
    let both = relay.start(BOTH, &["alef", "delta"]).await;
    // The unit reads which rows belong to it now, and leaves them where they are.
    MovingRows::settle().await;

    timeout(
        Duration::from_secs(30),
        relay.forget(BOTH, NEWCOMER, "delta"),
    )
    .await
    .assured("the unit confirms the forget during the copy");
    assert!(
        !both.holds("zeta"),
        "the unit took over a row during the copy"
    );

    relay.resume();
    both.until_held("zeta").await;
}

/// Nobody claims rows from a unit the former count did not schedule, so nothing makes it save ahead
/// of its regular saves, and its replicas were offered all it ever stored. Once it started again it
/// no longer knows whether they have it. So it offers them what it restored as well, and a replica
/// that has the row already says so.
#[nervix_primitives::test]
async fn a_unit_that_only_takes_rows_over_learns_again_that_its_replica_has_them() {
    let relay = ChangingRelay::new().await;
    let _bystander = relay.start(BYSTANDER, &[]).await;
    let _other = relay.start(HOLDER, &[]).await;
    let holder = relay.start(BOTH, &["alef", "delta"]).await;
    let mut newcomer = relay.start_replicated(NEWCOMER, &["delta"]).await;

    holder
        .still_holds("delta", "the replica has yet to say that it has the row")
        .await;
    assert_eq!(newcomer.offers.newest(), Some(RESTORED));

    relay.replica_has(NEWCOMER, RESTORED);
    holder.until_forgotten("delta").await;
}
