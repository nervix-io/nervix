//! What a processor unit does with a branch another partition took over, when a record of the key
//! arrives here all the same.
//!
//! An external topic that got more partitions can still hold older records of a key whose newer
//! ones go to another partition. Such a record begins the key anew in its former partition, while
//! the state of the branch that moved may still be there.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the former partition's unit from the moment its partition names the key
//!   anew until the claimant has the branch that moved and the older record has run.
//! - **Depends on.** The repartitioned unit of the claim settlement tests and the tables of the
//!   parametrizer's partitions.
//! - **Must not know.** How a partition takes a key over, or how state travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::ReleasedKey;

use super::*;
use crate::runtime::{
    parametrizer_partition::TestBranchPartition,
    test_fixtures::{attach_loopback_cluster, inherited_tenant_key, test_repartitioning_revision},
};

/// The lifetime of the branch the claimant's partition took over.
const MOVED: u64 = 4;

impl RepartitionedUnit {
    /// Names this node the owner of the unit's checkpoints, as a schedule does for the node that
    /// runs the unit. A release then describes what the branch it gives away remembered.
    fn own_checkpoints(&self) {
        let node = named::<ClusterNodeName>("node-1");
        let owner = &self.fixture.template.owner;
        self.runtime.publish_unit_state_assignment(
            DomainNodeUnitRef::new(owner.node.clone().in_domain(&self.domain), owner.unit),
            ScheduledStateAssignment {
                identity: ScheduledStateIdentity {
                    schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                    inferencer_model: None,
                    wasm_state_generations: None,
                },
                checkpoint_owners: Some(CheckpointOwners {
                    primary: Some(node.clone()),
                    executors: BTreeSet::from([node]),
                    replicas: BTreeSet::new(),
                }),
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            },
        );
    }
}

/// The former partition's unit of a parametrizer that follows a topic which grew from four
/// partitions to eight. It still runs the branch of `beta`, whose window holds one row of latency
/// 10. The claimant's partition took that branch over, and its unit has yet to ask for the state.
struct FormerUnit {
    unit: RepartitionedUnit,
    /// The former partition, which this node owns.
    former: TestBranchPartition,
    /// `beta` as an older record in the former external partition names it.
    beta: BranchKey,
    input: RelayBroadcast<RelayRecordBatch>,
    processor: RunningProcessor,
}

impl FormerUnit {
    async fn start() -> Self {
        let mut unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
        unit.inherit_partitions();
        unit.divide_relays_by(unit.transition.current);
        attach_loopback_cluster(&unit.runtime, &named("node-1")).await;

        let inherited = ResolvedParametrizerPartitions::Inherited;
        let epoch = ParametrizerPartitionEpoch::changed(
            None,
            inherited(FORMER_PARTITIONS),
            inherited(PARTITIONS),
        );
        let mut revision = test_repartitioning_revision(&unit.domain, &epoch, []);
        let units = || (0..u32::from(PARTITIONS.get())).map(Unit::partition);
        place_test_units(
            &mut revision,
            &unit.fixture.template.owner.node,
            units(),
            &named("node-1"),
        );
        install_test_domain_revision(
            &unit.runtime,
            &unit.domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
        let parametrizer = unit.transition.parametrizer.clone();
        unit.fixture.template.parametrizer = Some(parametrizer.clone());

        let epoch = unit.transition.epoch;
        let moved = inherited_tenant_key("beta", 5, epoch);
        for other in units().filter(|other| *other != HOLDER) {
            let partition = unit.runtime.install_test_branch_partition_of_epoch(
                &unit.domain,
                &parametrizer,
                other,
                epoch,
                named("node-1"),
            );
            let named_here = (other == CLAIMANT).then(|| (moved.clone(), MOVED));
            partition.replace(1, named_here);
        }
        let former = unit.runtime.install_test_owned_branch_partition_of_epoch(
            &unit.domain,
            &parametrizer,
            HOLDER,
            epoch,
            named("node-1"),
        );
        former.replace(0, []);

        unit.own_checkpoints();
        let held = OpenBranch {
            key: Some(inherited_tenant_key("beta", 1, PartitionEpochNumber::FIRST)),
            incarnation: MOVED,
            latency: 10,
        };
        unit.fixture
            .store_checkpoints(&unit.runtime, &unit.domain, 5, &[held])
            .await;
        let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
        let processor = unit.start(&input).await;
        let beta = inherited_tenant_key("beta", 1, epoch);
        processor
            .until_it_runs(&[(Some(beta.clone()), MOVED)])
            .await;
        Self {
            unit,
            former,
            beta,
            input,
            processor,
        }
    }

    /// Places an older record of `beta` in the former partition, which gave the key away and
    /// therefore begins it anew. Returns the lifetime it begins.
    async fn place_older_record(&self) -> u64 {
        let renewed = self
            .former
            .place(&self.beta, Timestamp::from_unix_nanos(2_000))
            .await;
        assert_ne!(renewed, MOVED, "the older record begins another branch");
        renewed
    }

    /// Lets the branch of another key of the former partition end, and waits until the unit has
    /// compared its branches with the table. A unit does that whenever a key left its partition.
    async fn another_key_leaves(&self) {
        let another = inherited_tenant_key("gamma", 1, self.unit.transition.epoch);
        let lifetime = self
            .former
            .place(&another, Timestamp::from_unix_nanos(3_000))
            .await;
        let left = lifetime
            .checked_add(1)
            .expect("the partition decided a few branches only");
        self.former
            .publish(left, [(another, lifetime, BranchDecisionKind::Remove)]);
        // The unit looks at a changed table before it takes a command.
        self.processor
            .checkpoint()
            .await
            .expect("the processor checkpoints its branches");
    }

    /// Hands the unit the placed record, as a row of `latency`, and tells it what the lookup of its
    /// key finds: this unit alone has a branch of it.
    async fn hand_older_record(&self, latency: i64) -> AckCompletion {
        let done = self.unit.send(&self.input, &self.beta, latency).await;
        // A checkpoint takes every queued input before it answers.
        self.processor
            .checkpoint()
            .await
            .expect("the processor checkpoints its branches");
        report(
            &self.processor,
            ClaimProgress::Located {
                key: self.beta.clone(),
                result: Ok(Some(HOLDER)),
                offer: None,
            },
        )
        .await;
        done
    }

    /// Takes the moved branch from the unit, as the claimant does. The unit must still have it.
    async fn claim_moved_branch(&self) {
        let released = self
            .unit
            .answer_claimant(&self.processor, &self.beta, |reply| HolderStep::Release {
                time: PartitionReleaseTime::WorkFinished,
                reply,
            })
            .await;
        let Ok(PartitionClaimOutcome::Released {
            key: ReleasedKey::Branch(moved),
            ..
        }) = &released
        else {
            panic!("the claimant gets the branch its partition took over, found {released:?}");
        };
        assert_eq!(moved.incarnation, MOVED);
        assert!(
            !moved.checkpoints.is_empty(),
            "the claimant gets what the branch remembered"
        );
        let forgotten = self
            .unit
            .answer_claimant(&self.processor, &self.beta, HolderStep::Forget)
            .await;
        assert!(
            forgotten.is_ok(),
            "the unit forgets the branch it gave away"
        );
    }

    /// Waits until the window the older record began, in the lifetime `renewed`, holds `latencies`.
    async fn until_renewed_window_holds(&self, renewed: u64, latencies: &[i64]) {
        let expected = Some(latencies.to_vec());
        let branch = Some(self.beta.clone());
        timeout(WAIT, async {
            loop {
                let published = self
                    .unit
                    .fixture
                    .published_latencies(&self.unit.runtime, &self.unit.domain, &branch, renewed)
                    .await;
                if published == expected {
                    return;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the older record runs in the branch it began");
    }
}

/// The former partition names the key anew before the older record has reached the unit. The branch
/// that moved stays until its claimant has it, although the unit compares its branches with its
/// partition's table meanwhile.
#[nervix_primitives::test]
async fn a_moved_branch_waits_for_its_claimant_once_its_former_partition_names_the_key_anew() {
    let former = FormerUnit::start().await;
    former.place_older_record().await;
    former.another_key_leaves().await;
    former.claim_moved_branch().await;
    former.processor.stop().await;
}

/// The older record reaches the unit before the claimant asks for the branch that moved. It waits
/// until the claimant has that branch, and then runs in the one it began.
#[nervix_primitives::test]
async fn an_older_record_runs_in_its_own_branch_once_the_claimant_has_the_moved_one() {
    let former = FormerUnit::start().await;
    let renewed = former.place_older_record().await;
    let done = former.hand_older_record(20).await;
    former.claim_moved_branch().await;
    former.until_renewed_window_holds(renewed, &[20]).await;
    drop(done);
    former.processor.stop().await;
}
