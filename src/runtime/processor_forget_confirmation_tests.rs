//! When a processor unit confirms that it forgot a key another unit took over.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a holding unit's forgets: the stored list that has to leave a key out before
//!   its forget is confirmed, the save its forgets share, what the unit publishes and goes on with
//!   until then, and what a forget comes to when that save fails, the unit ends first or a planned
//!   move has frozen it.
//! - **Depends on.** The partitioned window unit and the driven moves of the claim settlement tests,
//!   the node's answer to a claimant's requests, the production partition moves and supervisor
//!   loop, the freeze of a planned move, and the runtime's executor fixtures.
//! - **Must not know.** How a claimant finds, installs or settles a key, or how its requests travel
//!   between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{
    PartitionCatalogKey, PartitionClaimOutcome, PartitionClaimSubject, PartitionReleaseTime,
    PartitionTransitionAnswer, PartitionTransitionRequest, RemoteOperationFailure,
};

use super::*;
use crate::runtime::{
    branch_lifecycle_state::{BranchLifecycleCheckpoint, LifecycleReach},
    partition_claims::LocatedKey,
    partition_holdings::HolderReply,
    processor_partition_moves::{
        HolderKeyRequest, HolderStep, HolderStepStart, begin_holder_step, finish_forget,
    },
    processor_unit_steps::{StepDone, UnitSteps},
    stored_revision::StoredRevision,
    test_fixtures::inherited_tenant_key,
};

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_moved_key_offer_tests.rs"]
mod moved_key_offers;

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_settled_removal_tests.rs"]
mod settled_removals;

/// How a holder's node answers a claimant's request.
type HolderAnswer = Result<PartitionTransitionAnswer, RemoteOperationFailure>;

/// The counts of a holder that publishes `held` keys the new count places in the claimant.
fn holding(held: u64) -> Option<UnitPartitionCounts> {
    Some(UnitPartitionCounts {
        held,
        claiming: 0,
        waiting: 0,
        claimed: 0,
    })
}

impl RepartitionedUnit {
    /// The same unit under a parametrizer that inherits its partitions. No count tells where such a
    /// key lies, so the unit publishes every key it restored until input or a claim settles it.
    fn inheriting(mut self) -> Self {
        let inherited = |count| {
            RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(count))
        };
        self.transition.current = inherited(PARTITIONS);
        self.transition.previous = inherited(FORMER_PARTITIONS);
        self.fixture.divide_relays_by(self.transition.current);
        self.fixture.template.partition_transition = Some(self.transition.clone());
        self
    }

    /// The subject of what the claimant asks this unit.
    fn subject(&self) -> PartitionClaimSubject {
        PartitionClaimSubject {
            domain: self.domain.clone(),
            entity: self.fixture.template.owner.node.clone(),
            epoch: self.transition.epoch,
            holder: HOLDER,
            claimant: CLAIMANT,
        }
    }

    /// Whether the claimant finds `key` in this unit when it asks the unit's node.
    async fn is_found_to_hold(&self, key: &BranchKey) -> bool {
        let request = PartitionTransitionRequest::Locate {
            subject: self.subject(),
            fingerprint: key.fingerprint(),
        };
        let answer = self.runtime.answer_partition_transition(request).await;
        let Ok(PartitionTransitionAnswer::Located(location)) = answer else {
            panic!("the unit's node tells where a key lies, found {answer:?}");
        };
        location.is_some()
    }
}

impl DrivenClaims<'_> {
    /// Takes a claimant's forget of `key` as the unit's loop does when the unit holds the key, and
    /// returns the wait the unit answers with.
    async fn forget(&mut self, key: &BranchKey) -> StoredRevision {
        self.forget_with_confirmation(
            key,
            nervix_interconnect::PartitionForgetConfirmation::Replicated,
        )
        .await
    }

    async fn forget_with_confirmation(
        &mut self,
        key: &BranchKey,
        confirmation: nervix_interconnect::PartitionForgetConfirmation,
    ) -> StoredRevision {
        let clock = self
            .unit
            .runtime
            .bind_domain_clock(&self.unit.domain)
            .expect("the fixture installs a running clock");
        let mut steps = UnitSteps::new();
        let (reply, mut answer) = HolderReply::channel();
        let started = begin_holder_step(
            &self.context,
            &self.template,
            &mut self.instances,
            &mut steps,
            Some(&mut self.moves),
            &clock,
            HolderKeyRequest {
                epoch: self.unit.transition.epoch,
                claimant: CLAIMANT,
                key: Some(key.clone()),
                step: HolderStep::Forget {
                    confirmation,
                    reply,
                },
            },
        );
        if let HolderStepStart::Started = started {
            // The key's branch runs here, so the unit stops it first.
            let Some(StepDone::Forgotten(forgotten)) = timeout(WAIT, steps.next_done())
                .await
                .expect("the forgotten key's branch stops")
            else {
                panic!("the forget is the only step that runs");
            };
            finish_forget(
                &self.context,
                &self.template,
                &mut self.instances,
                Some(&mut self.moves),
                forgotten,
            );
        }
        assert!(!self.instances.contains_key(&Some(key.clone())));
        let Ok(answer) = answer.try_recv() else {
            panic!("the unit answers once it dropped the key");
        };
        let Ok(stored) = answer else {
            panic!("a unit in the claimant's epoch takes the forget");
        };
        stored
    }
}

/// The holder's unit on a node that saves its list every `snapshot_interval` and answers claimants
/// for the units it runs.
fn holding_unit(snapshot_interval: Duration) -> RepartitionedUnit {
    let unit = RepartitionedUnit::holder(snapshot_interval);
    install_test_domain_revision(
        &unit.runtime,
        &unit.domain,
        test_execution_revision(&unit.domain, Vec::new()),
        DomainRoutingSnapshot::default(),
    );
    unit
}

/// The holder as its node runs it.
struct Holder {
    unit: RepartitionedUnit,
    input: RelayBroadcast<RelayRecordBatch>,
    processor: RunningProcessor,
}

impl Holder {
    /// Starts the holder from a stored list of revision 5. It names `beta` and `zeta`, which the
    /// new count places in the claimant, as the lifetimes 3 and 2, and `gamma`, which stays, as the
    /// lifetime 4.
    async fn start(snapshot_interval: Duration) -> Self {
        Self::start_on(holding_unit(snapshot_interval)).await
    }

    /// Starts `unit` from the stored list that [`Self::start`] describes.
    async fn start_on(unit: RepartitionedUnit) -> Self {
        let mut branches = Vec::new();
        for (name, incarnation, latency) in [("beta", 3, 10), ("zeta", 2, 15), ("gamma", 4, 20)] {
            branches.push(OpenBranch {
                key: Some(tenant(name)),
                incarnation,
                latency,
            });
        }
        unit.fixture
            .store_checkpoints(&unit.runtime, &unit.domain, 5, &branches)
            .await;
        Self::run(unit).await
    }

    /// Runs `unit` from what its node holds of it.
    async fn run(unit: RepartitionedUnit) -> Self {
        let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
        let processor = unit.start(&input).await;
        unit.run_beside(HOLDER, processor.commands.clone());
        Self {
            unit,
            input,
            processor,
        }
    }

    /// Ends the holder where it stands, as a crash of its node does. What its node stored is left.
    async fn crash(self) -> RepartitionedUnit {
        self.processor.task.abort();
        let ended = timeout(WAIT, self.processor.task)
            .await
            .expect("the aborted task ends");
        assert!(ended.is_err(), "the unit had no time to end itself");
        self.unit
    }

    /// Hands the holder's node a claimant's `request`, which it answers by itself.
    fn ask(&self, request: PartitionTransitionRequest) -> JoinHandle<HolderAnswer> {
        let runtime = self.unit.runtime.clone();
        nervix_primitives::task::spawn(
            async move { runtime.answer_partition_transition(request).await },
        )
    }

    /// Asks the holder to release `key`, and returns its answer.
    async fn release(&self, key: &BranchKey) -> HolderAnswer {
        let request = PartitionTransitionRequest::Release {
            subject: self.unit.subject(),
            key: BranchKey::to_remote_key(&Some(key.clone())),
            time: PartitionReleaseTime::WorkFinished,
        };
        answer_of(self.ask(request)).await
    }

    /// Asks the holder to forget `keys` in one request.
    fn forget(&self, keys: &[&BranchKey]) -> JoinHandle<HolderAnswer> {
        self.forget_with_confirmation(
            keys,
            nervix_interconnect::PartitionForgetConfirmation::Replicated,
        )
    }

    /// Asks for a local save while older input waits, or a replica-confirmed settlement.
    fn forget_with_confirmation(
        &self,
        keys: &[&BranchKey],
        confirmation: nervix_interconnect::PartitionForgetConfirmation,
    ) -> JoinHandle<HolderAnswer> {
        let mut named = Vec::with_capacity(keys.len());
        for key in keys {
            named.push(PartitionCatalogKey::from(*key));
        }
        self.ask(PartitionTransitionRequest::Forget {
            subject: self.unit.subject(),
            keys: named,
            confirmation,
        })
    }

    /// Keep the save waiting even when forgetting the branch releases its resident Data. Charge
    /// Completion first so those bytes return there, leaving Quiesce full until the test releases it.
    fn hold_save_room(&self) -> (nervix_execution::Reservation, HeldQuiesceMemory) {
        use nervix_execution::DataKind;

        let executor = &self.unit.executor;
        let data = executor.data_memory().available_bytes(DataKind::Source);
        let completion = executor
            .try_reserve(DataKind::Completion, data + 1024 * 1024)
            .expect("the holder can fill Data and one MiB of Completion Extra");
        (completion, HeldQuiesceMemory::hold(executor))
    }

    /// Waits until a save of the holder's list waits for room beside `memory`.
    async fn until_a_save_waits(&self, memory: &HeldQuiesceMemory) {
        timeout(WAIT, async {
            while !memory.has_waiter() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a forget has the holder save its list at once");
    }

    /// The keys whose branches the holder names to a read.
    async fn runs(&self) -> Option<BTreeSet<String>> {
        let branches = self
            .processor
            .inspected_branches()
            .await
            .expect("the holder names its branches");
        let mut named = BTreeSet::new();
        for branch in branches.into_iter().flatten() {
            named.insert(branch.as_str().to_string());
        }
        Some(named)
    }
}

/// How a holder's node answered `request`.
async fn answer_of(request: JoinHandle<HolderAnswer>) -> HolderAnswer {
    timeout(WAIT, request)
        .await
        .expect("the holder's node answers the request")
        .expect("the request's task completes")
}

/// The keys forgotten before a save starts share it. One forgotten while it runs waits for the
/// next, which starts once the first has ended. A key stays published as held until the replicas
/// confirm a saved lifecycle that leaves it out.
#[nervix_primitives::test]
async fn forgets_share_the_save_that_starts_after_them_and_a_later_one_waits_for_the_next() {
    let unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    let [beta, zeta, upsilon, gamma] = ["beta", "zeta", "upsilon", "gamma"].map(tenant);
    let restored = [(&beta, 1), (&zeta, 2), (&upsilon, 3), (&gamma, 4)];
    let mut holder = DrivenClaims::begin(&unit, unit.restored_branches(&restored).await);
    assert_eq!(unit.counts(), holding(3));

    let first = holder.forget(&beta).await;
    let second = holder.forget(&zeta).await;
    holder.store_owed();
    let later = holder.forget(&upsilon).await;
    holder.store_owed();
    assert_eq!(
        unit.counts(),
        holding(3),
        "a key a crash would bring back stays published as held"
    );

    holder.saved().await;
    assert_eq!(unit.stored(), named_branches(&[&upsilon, &gamma]));
    assert_eq!(unit.counts(), holding(3));
    for forgotten in [first, second] {
        assert_eq!(forgotten.reached().now_or_never(), Some(true));
    }
    let mut later = std::pin::pin!(later.reached());
    assert_eq!(
        later.as_mut().now_or_never(),
        None,
        "the save that was running still named the key"
    );

    holder.store_owed();
    holder.saved().await;
    assert_eq!(unit.stored(), named_branches(&[&gamma]));
    assert_eq!(unit.counts(), holding(3));
    holder.moves.confirm_forgotten(holder.instances.version());
    assert_eq!(unit.counts(), holding(0));
    assert_eq!(later.now_or_never(), Some(true));
    holder.store_owed();
    assert!(!holder.save.runs(), "no forget waits for another save");
}

/// A save that failed is not repeated, at once or by a timer: its forgets wait, and their keys stay
/// published as held, until the unit's own snapshot stores the list, in that snapshot's own time.
#[nervix_primitives::test]
async fn a_forget_whose_save_failed_waits_for_the_units_own_snapshot() {
    let unit = RepartitionedUnit::holder(SNAPSHOTS_LATER);
    let [beta, gamma] = ["beta", "gamma"].map(tenant);
    let restored = unit.restored_branches(&[(&beta, 1), (&gamma, 4)]).await;
    let mut holder = DrivenClaims::begin(&unit, restored);
    let mut forgotten = std::pin::pin!(holder.forget(&beta).await.reached());
    holder.store_owed();
    assert!(holder.save.runs());
    // The save ends before it has begun to write, and the unit learns that it failed.
    holder.save = ClaimedLifecycleSave::default();
    let snapshot_due = holder.moves.lifecycle_saved(
        &unit.runtime,
        &unit.domain,
        Some(LifecycleSaveEnd::Failed(Report::new(
            BranchLruSnapshotError::Persist { lsm: 1 },
        ))),
        &holder.instances,
    );
    assert!(!snapshot_due, "the unit's snapshot comes in its own time");
    holder.store_owed();
    assert!(!holder.save.runs(), "the failed save is not repeated");
    assert_eq!(forgotten.as_mut().now_or_never(), None);
    assert_eq!(unit.counts(), holding(1));

    let mut persisted = 0;
    persist_branch_lru_snapshot(
        &unit.runtime,
        &unit.domain,
        &holder.template,
        &holder.instances,
        &mut persisted,
    )
    .expect("the unit's own snapshot stores the list");
    holder.observe_stored(persisted);
    assert_eq!(unit.stored(), named_branches(&[&gamma]));
    assert_eq!(unit.counts(), holding(1));
    holder.moves.confirm_forgotten(persisted);
    assert_eq!(unit.counts(), holding(0));
    assert_eq!(forgotten.now_or_never(), Some(true));
}

/// A forget drops its key at once, but a crash brings the key back until the node has stored a list
/// without it. So the holder saves its list at once and confirms the forget only then. Until then
/// it publishes the key as held, and goes on with its input, its reads and its other requests.
#[nervix_primitives::test]
async fn a_holder_confirms_a_forget_once_its_stored_list_leaves_the_key_out() {
    let holder = Holder::start(SNAPSHOTS_LATER).await;
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    assert!(matches!(
        holder.release(&beta).await,
        Ok(PartitionTransitionAnswer::Claim(
            PartitionClaimOutcome::Released { .. }
        ))
    ));
    let (completion, memory) = holder.hold_save_room();
    let forgotten = holder.forget(&[&beta]);
    holder.until_a_save_waits(&memory).await;

    let input = holder.unit.send(&holder.input, &gamma, 30).await;
    assert_eq!(
        ack_outcome(input).await,
        AckOutcome::Ack,
        "the holder takes input while its save waits"
    );
    assert_eq!(holder.runs().await, named_branches(&[&zeta, &gamma]));
    assert_eq!(
        holder.release(&tenant("lambda")).await,
        Ok(PartitionTransitionAnswer::Claim(
            PartitionClaimOutcome::NotHeld
        )),
        "the holder answers another claimant's request while its save waits"
    );
    assert!(
        !forgotten.is_finished(),
        "no forget is confirmed while a crash would bring its key back"
    );
    assert_eq!(
        holder.unit.stored(),
        named_branches(&[&beta, &zeta, &gamma])
    );
    assert_eq!(holder.unit.counts(), holding(2));

    drop((completion, memory));
    assert_eq!(
        answer_of(forgotten).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(holder.unit.stored(), named_branches(&[&zeta, &gamma]));
    assert_eq!(holder.unit.counts(), holding(1));
    holder.processor.stop().await;
}

/// While the holder saves its list for one forgotten key, a record can show that another key goes on
/// here, as the holder's partition decided before the record reached the holder. That key is the
/// holder's own from then on, so no other unit may find it here any more: one that did would take
/// over the branch that runs the record. The forgotten key is still found, since a crash would bring
/// it back.
#[nervix_primitives::test]
async fn a_key_confirmed_while_a_forget_waits_for_its_save_is_found_here_no_longer() {
    let unit = RepartitionedUnit::holder(SNAPSHOTS_LATER).inheriting();
    let epoch = unit.transition.epoch;
    let own_partition = unit.runtime.install_test_branch_partition_of_epoch(
        &unit.domain,
        &unit.transition.parametrizer,
        HOLDER,
        epoch,
        named("node-1"),
    );
    let kept_now = inherited_tenant_key("kept", 1, epoch);
    own_partition.replace(1, [(kept_now.clone(), 4)]);
    let [given_away, kept] = ["given_away", "kept"]
        .map(|name| inherited_tenant_key(name, 1, PartitionEpochNumber::FIRST));
    let restored = unit
        .restored_branches(&[(&given_away, 3), (&kept, 4)])
        .await;
    let mut holder = DrivenClaims::begin(&unit, restored);
    let stored = holder.forget(&given_away).await;
    holder.store_owed();
    assert!(
        unit.is_found_to_hold(&kept).await,
        "no record has shown yet that the key goes on here"
    );

    assert!(
        holder.admit(&kept_now, 20).is_none(),
        "the record waits until the holder knows where its key lies"
    );
    let located = holder.progress(ClaimProgress::Located {
        key: kept_now,
        result: Ok(Some(LocatedKey::only_in(HOLDER))),
        offer: None,
    });
    assert_eq!(
        located.released.len(),
        1,
        "the record runs in the branch the holder has"
    );
    assert!(
        !unit.is_found_to_hold(&kept).await,
        "another unit would take over the branch that runs here"
    );
    assert!(
        unit.is_found_to_hold(&given_away).await,
        "a crash would bring the forgotten key back"
    );
    assert_eq!(unit.counts(), holding(1));

    holder.saved().await;
    assert_eq!(stored.reached().now_or_never(), Some(true));
    assert!(
        !unit.is_found_to_hold(&given_away).await,
        "the holder's local save leaves no copy for a new claim"
    );
    assert_eq!(unit.counts(), holding(1));
    holder.moves.confirm_forgotten(holder.instances.version());
    assert!(!unit.is_found_to_hold(&given_away).await);
    assert_eq!(unit.counts(), holding(0));
    assert_eq!(unit.stored(), named_branches(&[&kept]));
}

/// One request can name several keys. It is confirmed once a stored list leaves out all of them.
#[nervix_primitives::test]
async fn a_request_that_names_several_keys_is_confirmed_once_a_stored_list_lacks_them_all() {
    let holder = Holder::start(SNAPSHOTS_LATER).await;
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    assert_eq!(
        answer_of(holder.forget(&[&beta, &zeta])).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(holder.unit.stored(), named_branches(&[&gamma]));
    assert_eq!(holder.unit.counts(), holding(0));
    assert_eq!(holder.runs().await, named_branches(&[&gamma]));
    holder.processor.stop().await;
}

/// Any save of the unit's list confirms the forgets it covers. The unit's periodic snapshot takes no
/// memory from the bulk class, so it confirms a forget whose own save finds no room there.
#[nervix_primitives::test]
async fn a_holders_own_snapshot_confirms_a_forget_whose_save_finds_no_memory() {
    let holder = Holder::start(Duration::from_millis(200)).await;
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    assert!(holder.release(&beta).await.is_ok());
    let memory = HeldQuiesceMemory::hold(&holder.unit.executor);
    assert_eq!(
        answer_of(holder.forget(&[&beta])).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(holder.unit.stored(), named_branches(&[&zeta, &gamma]));
    memory.release();
    holder.processor.stop().await;
}

/// A crash before the confirmation changes nothing. The claimant learns that its holder is not
/// ready, the restarted holder has the key's branch again, and it confirms the forget it is asked
/// for once more.
#[nervix_primitives::test]
async fn a_holder_that_crashes_before_its_save_brings_the_key_back_and_is_asked_again() {
    let holder = Holder::start(SNAPSHOTS_LATER).await;
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    assert!(holder.release(&beta).await.is_ok());
    let (completion, memory) = holder.hold_save_room();
    let forgotten = holder.forget(&[&beta]);
    holder.until_a_save_waits(&memory).await;

    let unit = holder.crash().await;
    assert!(matches!(
        answer_of(forgotten).await,
        Err(RemoteOperationFailure::NotReady { .. })
    ));
    drop((completion, memory));
    assert_eq!(unit.stored(), named_branches(&[&beta, &zeta, &gamma]));

    let restarted = Holder::run(unit).await;
    assert_eq!(
        restarted.runs().await,
        named_branches(&[&beta, &zeta, &gamma])
    );
    assert_eq!(restarted.unit.counts(), holding(2));
    assert_eq!(
        answer_of(restarted.forget(&[&beta])).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(restarted.unit.stored(), named_branches(&[&zeta, &gamma]));
    assert_eq!(restarted.unit.counts(), holding(1));
    restarted.processor.stop().await;
}

/// A unit that starts again in the process it ran in goes on from the list its node holds in
/// memory, and the stored one can be older and still name a key that list lacks: a save for the
/// unit's forgets puts its list into the node's memory first, and an enforced stop can end it before
/// it has written. So the holder confirms a forget of a key it does not have only once a list stored
/// since leaves the key out.
#[nervix_primitives::test]
async fn a_forget_of_a_key_the_holder_lacks_waits_for_a_stored_list_that_lacks_it_too() {
    let unit = holding_unit(SNAPSHOTS_LATER);
    let [beta, gamma] = ["beta", "gamma"].map(tenant);
    unit.store_crashed_holder().await;
    let held_in_memory = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 6,
        payload: encode_branch_lru_snapshot(
            &[BranchSnapshotEntry {
                key: Some(gamma.clone()),
                last_ingestion: Timestamp::from_unix_nanos(1_000),
                incarnation: 4,
                wasm: nervix_models::BranchWasmStates::none(),
                claimed_in: None,
            }],
            None,
        )
        .expect("the list encodes"),
    };
    // Such a save tells the replicas nothing. A list they had been told of would be stored as the
    // unit starts.
    let placement = unit.lifecycle_placement();
    unit.runtime
        .replicated_branch_lifecycle(&placement)
        .install_own(
            &StdArc::new(BranchLifecycleCheckpoint::new(held_in_memory)),
            &placement.checkpoint_lineage,
            LifecycleReach::Node,
        );
    let holder = Holder::run(unit).await;
    assert_eq!(holder.runs().await, named_branches(&[&gamma]));

    let memory = HeldQuiesceMemory::hold(&holder.unit.executor);
    let forgotten = holder.forget(&[&beta]);
    holder.until_a_save_waits(&memory).await;
    assert!(
        !forgotten.is_finished(),
        "a crash would bring the key back from the stored list"
    );
    assert_eq!(holder.unit.stored(), named_branches(&[&beta, &gamma]));

    memory.release();
    assert_eq!(
        answer_of(forgotten).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(holder.unit.stored(), named_branches(&[&gamma]));
    holder.processor.stop().await;
}

/// A planned move captures the list of the unit it has frozen, and the unit's next owner starts
/// from it. A key forgotten after that would come back there, and its claimant, told that it is
/// gone, would not ask for it again. So a frozen holder drops nothing and is not ready, and it
/// takes the forget once the move is given up.
#[nervix_primitives::test]
async fn a_holder_frozen_by_a_planned_move_forgets_no_key_until_the_move_is_given_up() {
    let holder = Holder::start(SNAPSHOTS_LATER).await;
    let [beta, zeta, gamma] = ["beta", "zeta", "gamma"].map(tenant);
    assert!(holder.release(&beta).await.is_ok());
    let planned_move = holder
        .unit
        .begin_planned_move()
        .expect("an idle unit has no work its move waits for");
    let stored = holder.unit.stored_revision();

    // A key the holder released, one whose branch runs there, and one it lacks.
    for key in [&beta, &zeta, &tenant("lambda")] {
        assert!(matches!(
            answer_of(holder.forget(&[key])).await,
            Err(RemoteOperationFailure::NotReady { .. })
        ));
    }
    assert_eq!(
        holder.runs().await,
        named_branches(&[&zeta, &gamma]),
        "the branch of a refused key goes on"
    );
    assert_eq!(holder.unit.stored_revision(), stored);
    assert_eq!(holder.unit.counts(), holding(2));

    // What the holder holds has not changed, and a refused claimant waits for what it publishes.
    let mut published = holder.unit.runtime.inner.partition_holdings.subscribe();
    planned_move.give_up();
    timeout(WAIT, published.changed())
        .await
        .expect("the holder publishes once it takes the refused forgets again")
        .expect("the node keeps its registry of holdings while it runs units");
    assert_eq!(holder.unit.counts(), holding(2));
    assert_eq!(
        answer_of(holder.forget(&[&beta, &zeta])).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(holder.unit.stored(), named_branches(&[&gamma]));
    assert_eq!(holder.unit.counts(), holding(0));
    holder.processor.stop().await;
}
