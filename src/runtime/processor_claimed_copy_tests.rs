//! What the lists of a processor unit say about the copies its claims took branches over with.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that the list which names a claimed key says which copy of its state the claim
//!   stored, that the unit's later lists go on saying so through a stop, a handover, a release and a
//!   step that changes the branch, that they stop once the branch's state began anew, and that a
//!   unit which restored such branches offers its renewed list at once.
//! - **Depends on.** The partitioned window unit, the running holder of the replica confirmation
//!   tests, and the state store.
//! - **Must not know.** What a recovery does with such a copy, or how a holder releases a key.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use nervix_interconnect::PartitionReleaseTime;

use super::*;
use crate::runtime::{
    branch_lru_state::{ClaimedCopy, ListedBranch as _},
    processor_partition_moves::ReleasedProcessorBranch,
    test_fixtures::inherited_tenant_key,
};

/// The number of the state that the unit's node kept of a key which once left the unit.
const LEFT_BEHIND: u64 = 50;

/// The copy that each branch was claimed with, as `lifecycle` says.
fn claimed_copies(lifecycle: &PersistedRuntimeStateEntry) -> BTreeMap<String, ClaimedCopy> {
    let lifecycle =
        StoredLifecycle::decode(&lifecycle.payload).expect("the unit's list of branches decodes");
    let mut claimed = BTreeMap::new();
    for branch in lifecycle.branches {
        let key = branch.lifetime.key;
        let key = key.expect("the fixture's branches have keys");
        if let Some(copy) = branch.claimed_copy {
            claimed.insert(key.as_str().to_string(), *copy);
        }
    }
    claimed
}

impl RepartitionedUnit {
    /// The list that the unit's node stored last.
    fn stored_list(&self) -> PersistedRuntimeStateEntry {
        self.runtime
            .stored_runtime_state_snapshot(&self.lifecycle_placement())
            .expect("the state store reads the unit's list")
            .expect("the unit's node stored a list")
    }

    /// What a list says of `key` alone, whose window a claim filed under the number `lsm`.
    fn claimed_with(&self, key: &BranchKey, lsm: u64) -> BTreeMap<String, ClaimedCopy> {
        let copy = ClaimedCopy {
            state: self.window_of(key).state,
            revision: CheckpointRevision::new(HISTORY, lsm),
        };
        BTreeMap::from([(key.as_str().to_string(), copy)])
    }

    /// Runs the unit over `input` until it claimed `key`, which had left the unit before, from
    /// another unit. A window the key once left here is on the unit's node, and the one it comes
    /// back with has a row of latency 10. A row of latency 20 has run since.
    async fn claim_back(
        &self,
        input: &RelayBroadcast<RelayRecordBatch>,
        key: &BranchKey,
    ) -> RunningProcessor {
        let left_behind = OpenBranch {
            key: Some(key.clone()),
            incarnation: 2,
            latency: 5,
        };
        self.fixture
            .store_window(&self.runtime, &self.domain, LEFT_BEHIND, &left_behind)
            .await;
        let holder = RunningHolder::beside(self, key, HISTORY).await;
        let claimant = self
            .fixture
            .start_in_transition(&self.runtime, &self.domain, input);
        let row = self.send(input, key, 20).await;
        if self.transition.needs_key_lookup() {
            // A checkpoint takes every queued input before it answers.
            claimant
                .checkpoint()
                .await
                .expect("the claimant checkpoints its branches");
            let copies = LocatedKey::only_in(HOLDER);
            let located = ClaimProgress::Located {
                key: key.clone(),
                result: Ok(Some(copies)),
                offer: None,
            };
            report(&claimant, located).await;
        } else {
            report_catalog(&claimant, &[key]).await;
        }
        assert_eq!(ack_outcome(row).await, AckOutcome::Ack);
        self.until_window_holds(key, &[10, 20]).await;
        holder.processor.until_it_runs(&[]).await;
        holder.processor.stop().await;
        claimant
    }
}

/// A server that takes the unit over tells the state a key came back with from the one the key once
/// left there by what the unit's list says. So the list that names the key says it from the start,
/// and it goes on saying it whatever ends the unit's task in between.
#[nervix_primitives::test]
async fn a_units_lists_say_which_copy_a_branch_was_claimed_with_while_it_stays_in_the_unit() {
    let unit = RepartitionedUnit::replicated(&[]).await;
    let beta = tenant("beta");
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let claimed = unit.claimed_with(&beta, LEFT_BEHIND + 1);

    let claimant = unit.claim_back(&input, &beta).await;
    assert_eq!(
        claimed_copies(&unit.stored_list()),
        claimed,
        "the list that lets the key's holder forget it names the claimed copy"
    );
    claimant.stop().await;
    assert_eq!(claimed_copies(&unit.stored_list()), claimed);

    let restarted = unit.start(&input).await;
    let running = restarted.restored_lifecycle().await;
    assert_eq!(
        claimed_copies(&running),
        claimed,
        "the unit goes on from the list it stored"
    );
    let handed_over = restarted.handoff().await;
    let successor = unit.fixture.spawn(
        &unit.runtime,
        &unit.domain,
        &input,
        handed_over,
        true,
        Duration::from_secs(60),
    );
    let row = unit.send(&input, &beta, 30).await;
    assert_eq!(ack_outcome(row).await, AckOutcome::Ack);
    unit.until_window_holds(&beta, &[10, 20, 30]).await;
    let before = unit.stored_list().lsm;
    successor.stop().await;
    let last = unit.stored_list();
    assert!(
        last.lsm > before,
        "the branch's last row gave the unit's list a revision of its own"
    );
    assert_eq!(
        claimed_copies(&last),
        claimed,
        "the branch was handed over with the copy it was claimed with"
    );
}

/// The external partition of a key can change again, so that another unit asks for the key. Its
/// state waits here until that unit has it, and the key goes on here once the other unit's claim
/// came to nothing. A server that takes this unit over has to tell the two states apart all along.
#[nervix_primitives::test]
async fn a_released_branch_keeps_the_copy_it_was_claimed_with() {
    let mut unit = RepartitionedUnit::replicated(&[]).await;
    unit.inherit_partitions();
    let beta = inherited_tenant_key("beta", 5, PartitionEpochNumber::FIRST);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let claimed = unit.claimed_with(&beta, LEFT_BEHIND + 1);
    let claimant = unit.claim_back(&input, &beta).await;

    let released = unit
        .answer_claimant(&claimant, &beta, |reply| HolderStep::Release {
            time: PartitionReleaseTime::WorkFinished,
            reply,
        })
        .await;
    assert!(
        matches!(released, Ok(PartitionClaimOutcome::Released { .. })),
        "{released:?}"
    );
    let released = claimant.checkpoint().await;
    let released = released.expect("the unit checkpoints its branches");
    assert_eq!(
        claimed_copies(&released),
        claimed,
        "the key's state is still here"
    );

    let row = unit.send(&input, &beta, 30).await;
    // A checkpoint takes every queued input before it answers.
    claimant
        .checkpoint()
        .await
        .expect("the unit checkpoints its branches");
    let here = ClaimProgress::Located {
        key: beta.clone(),
        result: Ok(Some(LocatedKey::only_in(CLAIMANT))),
        offer: None,
    };
    report(&claimant, here).await;
    assert_eq!(ack_outcome(row).await, AckOutcome::Ack);
    unit.until_window_holds(&beta, &[10, 20, 30]).await;
    claimant.stop().await;
    assert_eq!(
        claimed_copies(&unit.stored_list()),
        claimed,
        "the branch went on from the state that was released"
    );
}

/// The unit stores its list whatever its steps do meanwhile, such as the release of a key.
#[test]
fn a_branch_keeps_the_copy_it_was_claimed_with_while_a_step_changes_it() {
    let claimed = ClaimedCopy {
        state: nervix_interconnect::RuntimeState::WindowProcessor {
            schema: nervix_models::SchemaFingerprint::from_digest([7; 32]),
        },
        revision: CheckpointRevision::new(HISTORY, CLAIMED_REVISION),
    };
    let slot = ProcessorBranchSlot::Released(ReleasedProcessorBranch {
        last_activity: Timestamp::from_unix_nanos(1_000),
        incarnation: 4,
        checkpoints: Vec::new(),
        claimed_copy: Some(Arc::new(claimed)),
        start: holder_start(1),
    });

    let changing = slot.changing();
    assert!(changing.is_changing());
    assert_eq!(changing.claimed_copy(), Some(&claimed));
}

/// An alteration of what a processor keeps for a branch deletes that state on every node. The
/// branch goes on in the unit, and the copies of its new state count from the start. The copy of an
/// earlier claim then says nothing about them: a server that takes the unit over would take each of
/// them for one from before the claim.
#[nervix_primitives::test]
async fn a_units_lists_name_no_claimed_copy_once_the_branchs_state_began_anew() {
    let unit = RepartitionedUnit::replicated(&[]).await;
    let beta = tenant("beta");
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let claimant = unit.claim_back(&input, &beta).await;
    let handed_over = claimant.handoff().await;
    assert_eq!(
        claimed_copies(&unit.stored_list()),
        unit.claimed_with(&beta, LEFT_BEHIND + 1)
    );

    unit.runtime
        .inner
        .state_store
        .as_ref()
        .expect("the unit's node has a state store")
        .purge_entity(
            &unit.domain,
            RuntimeStateKind::WindowProcessor,
            ModelKind::WindowProcessor,
            unit.fixture.processor.clone(),
        )
        .expect("the store deletes the unit's windows");
    unit.runtime
        .release_departed_branch_state(&unit.window_of(&beta));
    let successor = unit.fixture.spawn(
        &unit.runtime,
        &unit.domain,
        &input,
        handed_over,
        true,
        Duration::from_secs(60),
    );
    let row = unit.send(&input, &beta, 30).await;
    assert_eq!(ack_outcome(row).await, AckOutcome::Ack);
    unit.until_window_holds(&beta, &[30]).await;
    successor.stop().await;

    assert_eq!(unit.stored(), named_branches(&[&beta]));
    assert_eq!(claimed_copies(&unit.stored_list()), BTreeMap::new());
}

/// The replicas of a restored unit go by the list they have. The one the unit restored can name a
/// copy that its branch no longer goes on from, so the replicas hear of the renewed list at once and
/// not only with the unit's next regular one.
#[nervix_primitives::test]
async fn a_unit_restored_during_a_change_offers_its_renewed_list_at_once() {
    let mut unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let beta = tenant("beta");
    let partition = unit.follow_partition();
    partition.replace(1, [(beta.clone(), 4)]);
    unit.store_crashed_unit(&beta).await;
    let restored = unit.stored_list().lsm;
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let claimant = unit.start(&input).await;

    timeout(WAIT, async {
        loop {
            let lifecycle = unit.runtime.branch_lifecycle(&unit.lifecycle_placement());
            let lifecycle = lifecycle.expect("the unit's node holds its list");
            if let Some(offered) = lifecycle.offered()
                && offered.lsm() > restored
            {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the unit offers its renewed list long before its regular one falls due");
    assert_eq!(unit.stored(), named_branches(&[&beta]));
    claimant.stop().await;
}
