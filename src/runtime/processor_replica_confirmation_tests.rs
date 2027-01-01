//! When a processor unit has a holder forget a key it took over, while the unit's state has
//! replicas.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of what each replica of the claiming unit has to confirm before the former
//!   holder of a key is asked to forget it, of how that wait follows the unit's schedule, of the
//!   forgets a restored unit still owes, and of the owner history a claimed key's state goes on in.
//! - **Depends on.** The partitioned window unit and the driven moves of the claim settlement tests,
//!   the state assignments a node publishes, and the confirmations it takes from replicas.
//! - **Must not know.** How a replica hears of a copy, fetches or stores it, or how a holder forgets
//!   a key.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::RemoteOperationSubject;
use nervix_models::{CheckpointLineage, CheckpointRevision};

use super::*;
use crate::runtime::stored_revision::{StoredRevision, StoredRevisions};

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_several_copies_tests.rs"]
mod several_copies;

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_offered_key_confirmation_tests.rs"]
mod offered_keys;

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_claimed_copy_tests.rs"]
mod claimed_copies;

/// The node the unit of a test runs on.
pub(super) const LOCAL: &str = "node-1";

/// The owner history the units of these tests run in, unless a test names another one.
pub(super) const HISTORY: CheckpointLineage = CheckpointLineage::new(0);

/// The revision of the state each claim brings.
const CLAIMED_REVISION: u64 = 3;

impl RepartitionedUnit {
    /// The claimant on a node of a cluster whose schedule keeps a copy of the unit's state on each
    /// of `replicas`.
    async fn replicated(replicas: &[&str]) -> Self {
        let unit = Self::new(SNAPSHOTS_LATER);
        attach_loopback_cluster(&unit.runtime, &named(LOCAL)).await;
        unit.assign(LOCAL, replicas, HISTORY);
        unit
    }

    /// Gives the unit to `owner` since `history`, with a copy of its state on each of `replicas`, as
    /// a node does that installs the schedule which says so.
    pub(super) fn assign(&self, owner: &str, replicas: &[&str], history: CheckpointLineage) {
        self.runtime.publish_unit_state_assignment(
            self.lifecycle_placement().unit_ref(),
            unit_state_assignment(Some(owned_by(owner, replicas)), history),
        );
    }

    /// The placement of the window of `key` in this unit.
    fn window_of(&self, key: &BranchKey) -> RuntimeStatePlacement {
        self.fixture
            .window_placement(&self.runtime, &self.domain, &Some(key.clone()))
    }

    /// Stores the window a claim of `key` brings: one row of latency 10, in the lifetime 4.
    async fn store_claimed_window(&self, key: &BranchKey) {
        let branch = OpenBranch {
            key: Some(key.clone()),
            incarnation: 4,
            latency: 10,
        };
        self.fixture
            .store_window(&self.runtime, &self.domain, CLAIMED_REVISION, &branch)
            .await;
    }

    /// Takes the word of `replica` that it stored revision `lsm` of the state `placement` places.
    pub(super) fn replica_stored(&self, replica: &str, placement: RuntimeStatePlacement, lsm: u64) {
        let confirmed = StateSyncAck {
            placement,
            revision: CheckpointRevision::new(HISTORY, lsm),
        };
        self.runtime
            .handle_state_replication_ack(&named(replica), confirmed);
    }

    /// Takes the word of `replica` that it stored the list this unit's node stored last.
    fn replica_stored_list(&self, replica: &str) {
        let stored = self
            .stored_revision()
            .expect("the unit's node stored a list");
        self.replica_stored(replica, self.lifecycle_placement(), stored);
    }

    /// Takes the word of `replica` that it stored the state the claim of `key` brought.
    fn replica_stored_claimed_window(&self, replica: &str, key: &BranchKey) {
        self.replica_stored(replica, self.window_of(key), CLAIMED_REVISION);
    }

    /// What a holder of the unit's keys names in the answer that refuses a step.
    fn refused_operation(&self) -> RemoteOperationSubject {
        RemoteOperationSubject::entity(
            &self.domain,
            ModelKind::WindowProcessor,
            self.fixture.processor.clone(),
        )
    }

    /// The latencies of the rows the stored window of `key` has in its lifetime 4, which the unit
    /// goes on from once its server started again.
    async fn stored_window(&self, key: &BranchKey) -> Option<Vec<i64>> {
        let stored = self
            .runtime
            .stored_runtime_state_snapshot(&self.window_of(key))
            .expect("the state store reads the window")?;
        self.fixture
            .latencies_of(&stored.payload, self.runtime.executor(), 4)
            .await
    }
}

/// A unit that runs on `owner`, with a copy of its state on each of `replicas`.
fn owned_by(owner: &str, replicas: &[&str]) -> CheckpointOwners {
    let owner = named::<ClusterNodeName>(owner);
    CheckpointOwners {
        primary: Some(owner.clone()),
        executors: BTreeSet::from([owner]),
        replicas: replicas.iter().map(|replica| named(replica)).collect(),
    }
}

/// A unit that holds keys the claimant takes over, on the claimant's node. It only takes what it is
/// asked. What a release brought its test reports itself.
struct AskedHolder {
    commands: mpsc::Receiver<HolderKeyRequest>,
    _forwarder: nervix_primitives::task::JoinHandle<()>,
}

impl AskedHolder {
    /// The holder of the keys `claimant` claims. A node that installs another revision of its domain
    /// lets go of the units it ran, so a test that has it do so asks for the holder afterwards.
    fn beside(claimant: &RepartitionedUnit) -> Self {
        Self::at(claimant, HOLDER)
    }

    /// The same for the unit `holder`.
    fn at(claimant: &RepartitionedUnit, holder: Unit) -> Self {
        let (sender, mut incoming) = mpsc::channel(8);
        let (observed, commands) = mpsc::channel(8);
        claimant.run_beside(holder, sender);
        let forwarder = nervix_primitives::task::spawn(async move {
            while let Some(command) = incoming.recv().await {
                nervix_primitives::task::consume_budget().await;
                match command {
                    ProcessorNodeCommand::PartitionKey(request) => {
                        if observed.send(request).await.is_err() {
                            break;
                        }
                    }
                    ProcessorNodeCommand::PartitionForgetReplicated { response, .. } => {
                        if response.send(true).is_err() {
                            break;
                        }
                    }
                    _ => panic!("a holder is asked for claim steps alone"),
                }
            }
        });
        Self {
            commands,
            _forwarder: forwarder,
        }
    }

    /// The next step the holder is asked for, and the key it is for.
    async fn next_step(&mut self) -> (BranchKey, HolderStep) {
        let asked = self
            .commands
            .recv()
            .await
            .expect("the holder runs as long as the test");
        let HolderKeyRequest { key, step, .. } = asked;
        (key.expect("the fixture's branches have keys"), step)
    }

    /// The next key the holder is asked to forget, and where it answers. A release that comes first
    /// stays without an answer.
    async fn next_forget(&mut self) -> (BranchKey, HolderReply<StoredRevision>) {
        loop {
            if let (key, HolderStep::Forget { reply, .. }) = self.next_step().await {
                return (key, reply);
            }
        }
    }

    /// Waits until the holder is asked to forget `expected`, before any other key, and confirms it.
    async fn forgets(&mut self, expected: &BranchKey) {
        self.is_asked_to_forget(expected).await.confirm();
    }

    /// Waits until the holder is asked to forget `expected`, before any other key.
    async fn is_asked_to_forget(&mut self, expected: &BranchKey) -> AskedForget {
        let (key, reply) = timeout(WAIT, self.next_forget())
            .await
            .expect("the key's holder is asked to forget it");
        assert_eq!(&key, expected);
        AskedForget { reply }
    }

    /// Checks that the holder is asked to forget no key, because of `reason`. A claimant that waits
    /// for nothing asks within the pause.
    async fn still_holds(&mut self, reason: &str) {
        let asked = timeout(Duration::from_millis(100), self.next_forget()).await;
        assert!(asked.is_err(), "{reason}");
    }
}

/// A forget a holder was asked for and has not answered yet.
struct AskedForget {
    reply: HolderReply<StoredRevision>,
}

impl AskedForget {
    /// Answers that the holder dropped the key and has yet to store that. The returned store
    /// confirms it with revision 1.
    fn accept(self) -> StoredRevisions {
        let mut stored = StoredRevisions::new();
        self.reply.answer(Ok(stored.wait_for(1)));
        stored
    }

    /// Confirms that the holder stored that the key is gone.
    fn confirm(self) {
        self.accept().observe(1);
    }

    /// Answers that the holder did not forget the key, because of `failure`.
    fn refuse(self, failure: RemoteOperationFailure) {
        self.reply.answer(Err(failure));
    }
}

impl<'unit> DrivenClaims<'unit> {
    /// The moves of `unit`, which has no branch yet, once it read that its holder names `keys`.
    fn of_named(unit: &'unit RepartitionedUnit, keys: &[&BranchKey]) -> Self {
        let mut claims = Self::begin(unit, unit.parts());
        claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(keys))));
        claims
    }

    /// Claims `keys`, each of which one row asks for, up to the list that names them, which the
    /// unit's node has stored. Each key's row runs then, whatever the unit's replicas have.
    async fn take_over(&mut self, keys: &[&BranchKey]) {
        for key in keys {
            self.unit.store_claimed_window(key).await;
            assert!(!self.runs(key));
            self.install(key, 4).await;
        }
        self.record(keys).await;
    }

    /// Stores the list that names `keys`, whose claims installed their branches, and checks that
    /// each key's input runs.
    async fn record(&mut self, keys: &[&BranchKey]) {
        self.store_owed();
        self.saved().await;
        let mut settled = BTreeSet::new();
        for _ in keys {
            // The waits of several claims for one stored list end in any order.
            let recorded = self.next_settlement().await;
            let ClaimProgress::Recorded { key, .. } = &recorded else {
                panic!("a claim settles before its holder is asked to forget its key");
            };
            let settled_key = key.clone();
            settled.insert(settled_key.as_str().to_string());
            let outcome = self.progress(recorded);
            assert!(
                outcome.install.is_none() && outcome.refused.is_none() && self.runs(&settled_key),
                "a key's input waits for no replica"
            );
        }
        assert_eq!(Some(settled), named_branches(keys));
    }

    /// Ends the branch of `key`, as its expiry does, and stores the unit's next regular list, which
    /// no longer names it.
    async fn end_branch_of(&mut self, key: &BranchKey) {
        let branch = Some(key.clone());
        let slot = self
            .parts
            .remove(&branch)
            .expect("the unit runs the key's branch");
        let task = slot.live().expect("the key's branch runs");
        let unit = self.unit;
        unit.fixture
            .end_branch(
                &unit.runtime,
                &unit.domain,
                &branch,
                task,
                ProcessorBranchStopMode::Evict,
            )
            .await;
        unit.runtime
            .release_departed_branch_state(&unit.window_of(key));
        let mut persisted = 0;
        persist_branch_lru_snapshot(
            &unit.runtime,
            &unit.domain,
            &self.template,
            &self.parts,
            &mut persisted,
        )
        .expect("the unit's regular snapshot stores its list");
    }

    /// Restarts `key`'s branch at `incarnation` with a newly stored state at `revision`, as a
    /// state replacement step (such as a WASM reset) does while its partition keeps `incarnation`.
    async fn restart_branch_of(&mut self, key: &BranchKey, incarnation: u64, revision: u64) {
        let branch = Some(key.clone());
        let unit = self.unit;
        unit.fixture
            .store_window(
                &unit.runtime,
                &unit.domain,
                revision,
                &OpenBranch {
                    key: branch.clone(),
                    incarnation,
                    latency: 10,
                },
            )
            .await;
        let prepared = crate::runtime::processor_branch_task::PreparedProcessorBranch::prepare(
            self.context.clone(),
            &self.template,
            branch.clone(),
            crate::runtime::ProcessorBranchLifetime::Restored { claimed_copy: None },
            incarnation,
            crate::runtime::BranchWasmGeneration::Recorded,
            &crate::runtime::RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .expect("the replacement branch prepares");
        let task = prepared.start(std::collections::VecDeque::new(), None);
        self.parts.install_claimed(
            &branch,
            incarnation,
            Timestamp::from_unix_nanos(1_000),
            key.inherited_origin().map(|origin| origin.epoch),
            ProcessorBranchSlot::Live(Box::new(task)),
        );
        self.parts.advance_version();
        let mut persisted = 0;
        persist_branch_lru_snapshot(
            &unit.runtime,
            &unit.domain,
            &self.template,
            &self.parts,
            &mut persisted,
        )
        .expect("the unit stores the replacement lifecycle");
    }
}

/// While only the claimant's node has a claimed key, the loss of that node would leave the key with
/// nobody, had its holder forgotten it. So the holder keeps the key until the claimant's replica
/// stored both the list that names the key and the state the claim brought. The key's input runs
/// meanwhile.
#[nervix_primitives::test]
async fn a_claimed_key_stays_with_its_holder_until_the_replica_stored_its_list_and_its_state() {
    let unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let mut holder = AskedHolder::beside(&unit);
    let beta = tenant("beta");
    let mut claims = DrivenClaims::of_named(&unit, &[&beta]);
    claims.take_over(&[&beta]).await;
    holder
        .still_holds("no node but the claimant's has the key yet")
        .await;

    unit.replica_stored_list("node-2");
    holder
        .still_holds("the replica knows of the key and has nothing of its state")
        .await;

    unit.replica_stored_claimed_window("node-2", &beta);
    holder.forgets(&beta).await;
    assert!(matches!(
        claims.next_settlement().await,
        ClaimProgress::Forgotten {
            page,
            result: Ok(())
        } if page == ForgetPage::of(&beta, HOLDER)
    ));
}

/// A replica that takes over goes on with exactly the keys its list names. So a claimed key's state
/// alone does not count, and neither does a list from before the claim.
#[nervix_primitives::test]
async fn a_list_from_before_the_claim_does_not_count_for_a_claimed_key() {
    let unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let mut holder = AskedHolder::beside(&unit);
    let [beta, zeta] = ["beta", "zeta"].map(tenant);
    let mut claims = DrivenClaims::of_named(&unit, &[&beta, &zeta]);
    claims.take_over(&[&beta]).await;
    let before = unit
        .stored_revision()
        .expect("the first claim stored a list");
    claims.take_over(&[&zeta]).await;

    unit.replica_stored_claimed_window("node-2", &zeta);
    unit.replica_stored("node-2", unit.lifecycle_placement(), before);
    holder
        .still_holds("the replica's list does not name the second key")
        .await;

    unit.replica_stored_list("node-2");
    holder.forgets(&zeta).await;
}

/// A replica can have a copy of a key from an earlier time the unit had it. Only one at least as new
/// as the state the claim brought stands in for that state.
#[nervix_primitives::test]
async fn an_older_copy_on_the_replica_does_not_count_for_a_claimed_key() {
    let unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let mut holder = AskedHolder::beside(&unit);
    let beta = tenant("beta");
    let mut claims = DrivenClaims::of_named(&unit, &[&beta]);
    claims.take_over(&[&beta]).await;
    unit.replica_stored_list("node-2");

    unit.replica_stored("node-2", unit.window_of(&beta), CLAIMED_REVISION - 1);
    holder
        .still_holds("the replica's copy lacks what the claim brought")
        .await;

    unit.replica_stored("node-2", unit.window_of(&beta), CLAIMED_REVISION + 1);
    holder.forgets(&beta).await;
}

/// Any node can be the next one that is lost, so every replica has to have the key.
#[nervix_primitives::test]
async fn a_claimed_key_stays_with_its_holder_until_every_replica_has_it() {
    let unit = RepartitionedUnit::replicated(&["node-2", "node-3"]).await;
    let mut holder = AskedHolder::beside(&unit);
    let beta = tenant("beta");
    let mut claims = DrivenClaims::of_named(&unit, &[&beta]);
    claims.take_over(&[&beta]).await;

    unit.replica_stored_list("node-2");
    unit.replica_stored_claimed_window("node-2", &beta);
    unit.replica_stored_list("node-3");
    holder
        .still_holds("the second replica has nothing of the key's state")
        .await;

    unit.replica_stored_claimed_window("node-3", &beta);
    holder.forgets(&beta).await;
}

/// The wait follows the schedule. A replica that takes the place of a lost one has to confirm the
/// key itself, and what the lost one confirmed counts no more.
#[nervix_primitives::test]
async fn a_replica_in_the_place_of_a_lost_one_has_to_confirm_a_claimed_key_itself() {
    let unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let mut holder = AskedHolder::beside(&unit);
    let beta = tenant("beta");
    let mut claims = DrivenClaims::of_named(&unit, &[&beta]);
    claims.take_over(&[&beta]).await;
    unit.replica_stored_list("node-2");

    unit.assign(LOCAL, &["node-3"], HISTORY);
    unit.replica_stored_claimed_window("node-2", &beta);
    holder
        .still_holds("the replica the schedule names now has nothing of the key")
        .await;

    unit.replica_stored_list("node-3");
    unit.replica_stored_claimed_window("node-3", &beta);
    holder.forgets(&beta).await;
}

/// A holder can refuse a forget, while it moves to another node for example, and the claimant's
/// replica can be replaced by the time it is asked again. What the former replica confirmed does not
/// count for that second time: the new one has to have the key first.
#[nervix_primitives::test]
async fn a_refused_forget_is_asked_for_again_only_once_a_new_replica_has_the_key() {
    let unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let mut holder = AskedHolder::beside(&unit);
    let beta = tenant("beta");
    let mut claims = DrivenClaims::of_named(&unit, &[&beta]);
    claims.take_over(&[&beta]).await;
    unit.replica_stored_list("node-2");
    unit.replica_stored_claimed_window("node-2", &beta);
    let asked = holder.is_asked_to_forget(&beta).await;

    unit.assign(LOCAL, &["node-3"], HISTORY);
    asked.refuse(RemoteOperationFailure::not_ready(unit.refused_operation()));
    holder
        .still_holds("the replica the schedule names now has nothing of the key")
        .await;

    unit.replica_stored_list("node-3");
    unit.replica_stored_claimed_window("node-3", &beta);
    holder.forgets(&beta).await;
}

/// A schedule that leaves the unit no replica leaves nobody to wait for.
#[nervix_primitives::test]
async fn a_claimed_key_is_forgotten_once_the_schedule_takes_the_units_last_replica_away() {
    let unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let mut holder = AskedHolder::beside(&unit);
    let beta = tenant("beta");
    let mut claims = DrivenClaims::of_named(&unit, &[&beta]);
    claims.take_over(&[&beta]).await;
    holder
        .still_holds("the unit's replica has nothing of the key")
        .await;

    unit.assign(LOCAL, &[], HISTORY);
    holder.forgets(&beta).await;
}

/// A unit without replicas has no other node to wait for: its key's holder is asked as soon as the
/// unit's own node stored the list that names the key.
#[nervix_primitives::test]
async fn a_unit_without_replicas_has_a_claimed_key_forgotten_once_its_own_node_stored_the_list() {
    let unit = RepartitionedUnit::replicated(&[]).await;
    let mut holder = AskedHolder::beside(&unit);
    let beta = tenant("beta");
    let mut claims = DrivenClaims::of_named(&unit, &[&beta]);
    claims.take_over(&[&beta]).await;
    holder.forgets(&beta).await;
}

/// A node that still runs a unit the cluster gave to another one must not have a key forgotten: the
/// unit's new owner may know nothing of the key and has to find it in its holder.
#[nervix_primitives::test]
async fn a_node_that_lost_the_claiming_unit_has_none_of_its_claimed_keys_forgotten() {
    let unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let mut holder = AskedHolder::beside(&unit);
    let beta = tenant("beta");
    let mut claims = DrivenClaims::of_named(&unit, &[&beta]);
    claims.take_over(&[&beta]).await;
    unit.replica_stored_list("node-2");

    // The former replica owns the unit now, and nobody replicates it. What it confirmed to this
    // node before that arrives late.
    unit.assign("node-2", &[], CheckpointLineage::new(1));
    unit.replica_stored_claimed_window("node-2", &beta);
    holder
        .still_holds("the unit's new owner may still need the key's holder")
        .await;
}

/// One key whose state is long in coming holds back no other key of the unit.
#[nervix_primitives::test]
async fn each_claimed_key_is_forgotten_once_the_replica_has_that_key() {
    let unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let mut holder = AskedHolder::beside(&unit);
    let [beta, zeta] = ["beta", "zeta"].map(tenant);
    let mut claims = DrivenClaims::of_named(&unit, &[&beta, &zeta]);
    claims.take_over(&[&beta, &zeta]).await;
    unit.replica_stored_list("node-2");
    holder
        .still_holds("the replica has nothing of either key's state")
        .await;

    unit.replica_stored_claimed_window("node-2", &zeta);
    holder.forgets(&zeta).await;
    holder
        .still_holds("the replica has nothing of the other key's state")
        .await;

    unit.replica_stored_claimed_window("node-2", &beta);
    holder.forgets(&beta).await;
}

/// The branch a claim brought can end here before a replica has its state, as when it expires. No
/// replica ever confirms that state then, and nobody asks for the holder's copy: the holder ends it
/// by itself, once no partition names the branch any more. The unit's other keys wait for none of
/// it.
#[nervix_primitives::test]
async fn a_claimed_key_whose_branch_ended_here_is_left_to_its_holder() {
    let unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let mut holder = AskedHolder::beside(&unit);
    let [beta, zeta] = ["beta", "zeta"].map(tenant);
    let mut claims = DrivenClaims::of_named(&unit, &[&beta, &zeta]);
    claims.take_over(&[&beta, &zeta]).await;

    claims.end_branch_of(&beta).await;
    unit.replica_stored_list("node-2");
    unit.replica_stored_claimed_window("node-2", &zeta);
    holder.forgets(&zeta).await;
    holder
        .still_holds("the replica has no state of the key whose branch ended")
        .await;
}

/// A unit that ended after it stored a claimed key's list and before the key's holder was asked
/// settles that once it restored its branches. Its replica may have been as far behind as the key
/// itself then, so the unit waits for it here too, and for each key by itself.
#[nervix_primitives::test]
async fn a_restored_unit_has_each_key_forgotten_once_the_replica_has_that_key() {
    let mut unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let [beta, zeta] = ["beta", "zeta"].map(tenant);
    let partition = unit.follow_partition();
    partition.replace(1, [(beta.clone(), 4), (zeta.clone(), 4)]);
    let mut holder = AskedHolder::beside(&unit);
    for key in [&beta, &zeta] {
        unit.store_claimed_window(key).await;
    }
    let restored = unit.restored_branches(&[(&beta, 4), (&zeta, 4)]).await;
    let mut claims = DrivenClaims::begin(&unit, restored);
    claims.progress(ClaimProgress::CatalogRead(Ok(catalog_of(&[&beta, &zeta]))));
    claims.store_owed();
    claims.saved().await;
    holder
        .still_holds("the replica confirmed neither key since the unit's restart")
        .await;

    unit.replica_stored_list("node-2");
    unit.replica_stored_claimed_window("node-2", &zeta);
    holder.forgets(&zeta).await;
    holder
        .still_holds("the replica has nothing of the other key's state")
        .await;

    unit.replica_stored_claimed_window("node-2", &beta);
    holder.forgets(&beta).await;
}

/// The units of one processor run in owner histories of their own, and the holder's can be the later
/// one, as when the count shrinks and the holder's unit is the younger. The state it gives away goes
/// on in the claimant's history. Kept in the holder's, it would count as newer than whatever the
/// claimant saves of the key later, and a restart would bring back the moment of the claim.
#[nervix_primitives::test]
async fn a_key_claimed_from_a_later_history_keeps_the_rows_it_took_after_its_claim() {
    let unit = RepartitionedUnit::replicated(&[]).await;
    unit.assign(LOCAL, &[], CheckpointLineage::new(3));
    let beta = tenant("beta");
    let holder = RunningHolder::beside(&unit, &beta, CheckpointLineage::new(7)).await;
    let input = unit.feed();
    let claimant = unit
        .fixture
        .start_in_transition(&unit.runtime, &unit.domain, &input);
    let row = unit.send(&input, &beta, 20).await;
    report_catalog(&claimant, &[&beta]).await;
    assert_eq!(ack_outcome(row).await, AckOutcome::Ack);
    unit.until_window_holds(&beta, &[10, 20]).await;
    claimant.stop().await;
    holder.processor.stop().await;

    assert_eq!(
        unit.stored_window(&beta).await,
        Some(vec![10, 20]),
        "a restart of the claimant goes on with the row the key took after its claim"
    );
}

/// A unit's node and its replicas keep the state of a key that left the unit. The key can end
/// elsewhere, begin anew and come back, as when the count grows, shrinks and grows again, and its
/// state then has a smaller number than what the unit kept. A replica tells the newer of two states
/// by their numbers, so what comes back is filed after what was kept, and a replica that reports
/// what it kept hasn't confirmed what came back.
#[nervix_primitives::test]
async fn a_replica_with_the_state_a_key_left_has_not_confirmed_the_state_it_comes_back_with() {
    let unit = RepartitionedUnit::replicated(&["node-2"]).await;
    let beta = tenant("beta");
    let kept = OpenBranch {
        key: Some(beta.clone()),
        incarnation: 2,
        latency: 5,
    };
    unit.fixture
        .store_window(&unit.runtime, &unit.domain, 50, &kept)
        .await;
    let holder = RunningHolder::beside(&unit, &beta, CheckpointLineage::new(7)).await;
    let input = unit.feed();
    let claimant = unit
        .fixture
        .start_in_transition(&unit.runtime, &unit.domain, &input);
    let row = unit.send(&input, &beta, 20).await;
    report_catalog(&claimant, &[&beta]).await;
    assert_eq!(ack_outcome(row).await, AckOutcome::Ack);
    unit.until_window_holds(&beta, &[10, 20]).await;

    unit.replica_stored_list("node-2");
    unit.replica_stored("node-2", unit.window_of(&beta), 50);
    holder
        .still_has(&beta, "the replica has what the key once left here alone")
        .await;
    unit.replica_stored("node-2", unit.window_of(&beta), 51);
    holder.processor.until_it_runs(&[]).await;
    claimant.stop().await;
    holder.processor.stop().await;

    assert_eq!(unit.stored_window(&beta).await, Some(vec![10, 20]));
}

/// A `Stored` forget lets older input on the holder proceed before the claimant's replicas hold the
/// moved branch, leaving the key published as `held` on the holder until the claimant sends the
/// follow-up `Replicated` forget. If the branch ends at the claimant while the claimant's replica is
/// still behind, the claimant must still settle the holder once no partition's table names the
/// branch, so the holder's replicas confirm the removal and the published `held` count drops to 0.
#[nervix_primitives::test]
async fn a_stored_forget_whose_branch_ends_at_the_claimant_still_settles_the_holder() {
    let mut unit = RepartitionedUnit::replicated(&["node-2"]).await;
    unit.inherit_partitions();
    let own_partition = unit.decide_partition();
    let _others = unit.decide_other_partitions();
    let beta_former =
        crate::runtime::test_fixtures::inherited_tenant_key("beta", 1, PartitionEpochNumber::FIRST);
    let beta_moved =
        crate::runtime::test_fixtures::inherited_tenant_key("beta", 5, unit.transition.epoch);
    own_partition.replace(1, [(beta_moved.clone(), 4)]);

    let holder = RunningHolder::beside_with_replicas(
        &unit,
        &beta_former,
        CheckpointLineage::new(7),
        &["node-3"],
    )
    .await;
    assert_eq!(holder.held_count(), 1);
    let initial_offer = holder.until_removal_offered_after(None).await;

    let mut claims = DrivenClaims::begin(&unit, unit.parts());
    unit.store_claimed_window(&beta_moved).await;
    assert!(!claims.runs(&beta_moved));
    // An older record on the holder demands the key while the claim is in flight, which makes the
    // claimant settle with a local-only (`Stored`) forget first and spawn `confirm_after_local_forget`.
    claims.moves.take_demand(
        &claims.context,
        &claims.template,
        &claims.parts,
        crate::runtime::partition_key_handover::DemandedKey {
            epoch: unit.transition.epoch,
            key: beta_moved.clone(),
            holder: HOLDER,
        },
    );
    claims.progress(ClaimProgress::Located {
        key: beta_moved.clone(),
        result: Ok(Some(LocatedKey::only_in(HOLDER))),
        offer: None,
    });
    claims.install(&beta_moved, 4).await;
    claims.record(&[&beta_moved]).await;

    // The holder drops `beta` locally for the `Stored` forget, keeps `held = 1`, and does not offer
    // the removal to its replica while `beta` is still alive at the claimant without a replica copy.
    holder.processor.until_it_runs(&[]).await;
    assert_eq!(holder.held_count(), 1);
    sleep(Duration::from_millis(100)).await;
    assert_eq!(
        holder.offered_lsm(),
        Some(initial_offer),
        "a holder must not offer a Stored removal early while the claimant's copy could be the \
         only other one"
    );

    // The branch expires at the claimant while the claimant's replica (`node-2`) is still behind.
    own_partition.replace(2, []);
    claims.end_branch_of(&beta_moved).await;

    // Once no partition's table names the branch, the claimant settles the holder, the holder offers
    // the removal to its replica (`node-3`), and once `node-3` confirms it, `held` drops to 0.
    let offered = holder
        .until_removal_offered_after(Some(initial_offer))
        .await;
    holder.replica_stored_lifecycle("node-3", offered);
    holder.until_held_count(0).await;

    holder.processor.stop().await;
}

/// If a moved branch leaves the claimant's catalog temporarily during a state replacement (such as
/// a WASM reset) while the partition table still names that branch incarnation, the follow-up
/// forget after `Stored` must keep waiting for the replacement state rather than letting the holder
/// offer its removal early.
#[nervix_primitives::test]
async fn a_stored_forget_still_waits_for_replacement_state_when_the_partition_keeps_the_branch() {
    let mut unit = RepartitionedUnit::replicated(&["node-2"]).await;
    unit.inherit_partitions();
    let own_partition = unit.decide_partition();
    let _others = unit.decide_other_partitions();
    let beta_former =
        crate::runtime::test_fixtures::inherited_tenant_key("beta", 1, PartitionEpochNumber::FIRST);
    let beta_moved =
        crate::runtime::test_fixtures::inherited_tenant_key("beta", 5, unit.transition.epoch);
    own_partition.replace(1, [(beta_moved.clone(), 4)]);

    let holder = RunningHolder::beside_with_replicas(
        &unit,
        &beta_former,
        CheckpointLineage::new(7),
        &["node-3"],
    )
    .await;
    assert_eq!(holder.held_count(), 1);
    let initial_offer = holder.until_removal_offered_after(None).await;

    let mut claims = DrivenClaims::begin(&unit, unit.parts());
    unit.store_claimed_window(&beta_moved).await;
    assert!(!claims.runs(&beta_moved));
    claims.moves.take_demand(
        &claims.context,
        &claims.template,
        &claims.parts,
        crate::runtime::partition_key_handover::DemandedKey {
            epoch: unit.transition.epoch,
            key: beta_moved.clone(),
            holder: HOLDER,
        },
    );
    claims.progress(ClaimProgress::Located {
        key: beta_moved.clone(),
        result: Ok(Some(LocatedKey::only_in(HOLDER))),
        offer: None,
    });
    claims.install(&beta_moved, 4).await;
    claims.record(&[&beta_moved]).await;

    holder.processor.until_it_runs(&[]).await;
    assert_eq!(holder.held_count(), 1);

    // Drop the branch from the claimant's catalog WITHOUT removing `(beta_moved, 4)` from the
    // partition table, matching the gap during a WASM state reset.
    claims.end_branch_of(&beta_moved).await;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(
        holder.offered_lsm(),
        Some(initial_offer),
        "a state replacement while the partition still names the branch must not settle early"
    );
    assert_eq!(holder.held_count(), 1);

    // Once the replacement branch starts, the wait still waits for the claimant's replica to
    // confirm both the replacement lifecycle and the replacement state revision.
    claims
        .restart_branch_of(&beta_moved, 4, CLAIMED_REVISION + 1)
        .await;
    unit.replica_stored_list("node-2");
    sleep(Duration::from_millis(100)).await;
    assert_eq!(
        holder.offered_lsm(),
        Some(initial_offer),
        "the replacement branch state itself must be confirmed by the claimant's replica"
    );

    unit.replica_stored("node-2", unit.window_of(&beta_moved), CLAIMED_REVISION + 1);
    let offered = holder
        .until_removal_offered_after(Some(initial_offer))
        .await;
    holder.replica_stored_lifecycle("node-3", offered);
    holder.until_held_count(0).await;

    holder.processor.stop().await;
}

/// If the claimant stops or moves after sending `Stored` and the moved branch then ends everywhere,
/// no claimant sends a follow-up `Replicated` forget. The holder's own partition-table pass must
/// still promote the ended pending removal, offer it to its replica, and drop `held` to 0 once its
/// replica confirms it.
#[nervix_primitives::test]
async fn a_holder_settles_an_ended_stored_forget_itself_after_its_claimant_stops() {
    let mut unit = RepartitionedUnit::replicated(&["node-2"]).await;
    unit.inherit_partitions();
    let own_partition = unit.decide_partition();
    let _others = unit.decide_other_partitions();
    let beta_former =
        crate::runtime::test_fixtures::inherited_tenant_key("beta", 1, PartitionEpochNumber::FIRST);
    let beta_moved =
        crate::runtime::test_fixtures::inherited_tenant_key("beta", 5, unit.transition.epoch);
    own_partition.replace(1, [(beta_moved.clone(), 4)]);

    let holder = RunningHolder::beside_with_replicas(
        &unit,
        &beta_former,
        CheckpointLineage::new(7),
        &["node-3"],
    )
    .await;
    assert_eq!(holder.held_count(), 1);
    let initial_offer = holder.until_removal_offered_after(None).await;

    let mut claims = DrivenClaims::begin(&unit, unit.parts());
    unit.store_claimed_window(&beta_moved).await;
    assert!(!claims.runs(&beta_moved));
    claims.moves.take_demand(
        &claims.context,
        &claims.template,
        &claims.parts,
        crate::runtime::partition_key_handover::DemandedKey {
            epoch: unit.transition.epoch,
            key: beta_moved.clone(),
            holder: HOLDER,
        },
    );
    claims.progress(ClaimProgress::Located {
        key: beta_moved.clone(),
        result: Ok(Some(LocatedKey::only_in(HOLDER))),
        offer: None,
    });
    claims.install(&beta_moved, 4).await;
    claims.record(&[&beta_moved]).await;

    holder.processor.until_it_runs(&[]).await;
    assert_eq!(holder.held_count(), 1);

    // The claimant ends before sending a follow-up forget.
    drop(claims);
    sleep(Duration::from_millis(50)).await;
    assert_eq!(holder.offered_lsm(), Some(initial_offer));

    // Once no partition's table names the branch, the holder promotes and confirms the removal.
    own_partition.replace(2, []);
    let offered = holder
        .until_removal_offered_after(Some(initial_offer))
        .await;
    holder.replica_stored_lifecycle("node-3", offered);
    holder.until_held_count(0).await;

    holder.processor.stop().await;
}

/// A holder's regular snapshot already offers every local removal (including withheld `Stored`
/// forgets) to its replicas. Once the holder's replicas have confirmed that offered snapshot, the
/// withheld key no longer blocks early offers for other settled removals.
#[nervix_primitives::test]
async fn a_holders_confirmed_regular_snapshot_unblocks_other_settled_removals() {
    let mut unit = RepartitionedUnit::replicated(&["node-2"]).await;
    unit.inherit_partitions();
    let own_partition = unit.decide_partition();
    let _others = unit.decide_other_partitions();
    let beta_former =
        crate::runtime::test_fixtures::inherited_tenant_key("beta", 1, PartitionEpochNumber::FIRST);
    let beta_moved =
        crate::runtime::test_fixtures::inherited_tenant_key("beta", 5, unit.transition.epoch);
    let gamma_former = crate::runtime::test_fixtures::inherited_tenant_key(
        "gamma",
        1,
        PartitionEpochNumber::FIRST,
    );
    let gamma_moved =
        crate::runtime::test_fixtures::inherited_tenant_key("gamma", 5, unit.transition.epoch);
    own_partition.replace(1, [(beta_moved.clone(), 4), (gamma_moved.clone(), 5)]);

    let holder = RunningHolder::beside_with_branches(
        &unit,
        &[(beta_former.clone(), 4), (gamma_former.clone(), 5)],
        CheckpointLineage::new(7),
        &["node-3"],
    )
    .await;
    assert_eq!(holder.held_count(), 2);
    let initial_offer = holder.until_removal_offered_after(None).await;

    let mut claims = DrivenClaims::begin(&unit, unit.parts());
    unit.store_claimed_window(&beta_moved).await;
    assert!(!claims.runs(&beta_moved));
    claims.moves.take_demand(
        &claims.context,
        &claims.template,
        &claims.parts,
        crate::runtime::partition_key_handover::DemandedKey {
            epoch: unit.transition.epoch,
            key: beta_moved.clone(),
            holder: HOLDER,
        },
    );
    claims.progress(ClaimProgress::Located {
        key: beta_moved.clone(),
        result: Ok(Some(LocatedKey::only_in(HOLDER))),
        offer: None,
    });
    claims.install(&beta_moved, 4).await;
    claims.record(&[&beta_moved]).await;

    // `beta` was dropped locally on a `Stored` forget; `gamma` still runs on the holder.
    holder
        .processor
        .until_it_runs(&[(Some(gamma_former.clone()), 5)])
        .await;
    assert_eq!(holder.held_count(), 2);
    assert_eq!(holder.offered_lsm(), Some(initial_offer));

    // Simulate the holder's regular snapshot offering the current lifecycle (which already omits
    // `beta`) and `node-3` confirming it while `beta` is still live and unreplicated at claimant.
    let snapshot_lsm = holder.offer_regular_snapshot();
    holder.replica_stored_lifecycle("node-3", snapshot_lsm);
    assert_eq!(
        holder.held_count(),
        2,
        "a regular snapshot alone does not clear the held count before a Replicated forget"
    );

    // A settled `Replicated` forget for `gamma` now offers promptly (> snapshot_lsm) instead of
    // being blocked by `beta`.
    let subject = nervix_interconnect::PartitionClaimSubject {
        domain: unit.domain.clone(),
        entity: holder.entity.clone(),
        epoch: unit.transition.epoch,
        holder: HOLDER,
        claimant: unit.transition.unit,
    };
    let page = crate::runtime::partition_claims::ForgetPage::of(&gamma_former, HOLDER);
    let ended = CancellationToken::new();
    let runtime = unit.runtime.clone();
    let gamma_forget = nervix_primitives::task::spawn(async move {
        runtime
            .forget_held_keys(
                &subject,
                &page,
                &crate::runtime::state_replication::HeldBy::Nobody,
                crate::runtime::partition_claims::ForgetAwaitedBy::Transition,
                &ended,
            )
            .await
    });

    let offered = timeout(Duration::from_secs(2), async {
        loop {
            if let Some(lsm) = holder.offered_lsm()
                && lsm > snapshot_lsm
            {
                return lsm;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect(
        "gamma's settled removal offers promptly once beta's removal was replicated by a regular \
         snapshot",
    );
    holder.replica_stored_lifecycle("node-3", offered);
    assert!(matches!(
        gamma_forget.await.expect("gamma forget task joins"),
        Some(Ok(
            crate::runtime::partition_claims::ForgetOutcome::Forgotten
        ))
    ));
    holder.until_held_count(0).await;

    holder.processor.stop().await;
}

/// The holder of one key as a unit that runs on its claimant's node.
struct RunningHolder {
    runtime: Runtime,
    domain: DomainName,
    parametrizer: ParametrizerName,
    epoch: PartitionEpochNumber,
    entity: NodeRef,
    history: CheckpointLineage,
    processor: RunningProcessor,
    /// Keeps the holder's input open, which no row arrives on.
    _input: ProcessorFeed,
}

impl RunningHolder {
    /// Runs the holder beside `claimant`, on a node of a cluster, in the owner history `history`. It
    /// goes on from a stored list that names `key` as the lifetime 4, and from the key's window with
    /// one row of latency 10.
    async fn beside(
        claimant: &RepartitionedUnit,
        key: &BranchKey,
        history: CheckpointLineage,
    ) -> Self {
        Self::beside_with_replicas(claimant, key, history, &[]).await
    }

    async fn beside_with_replicas(
        claimant: &RepartitionedUnit,
        key: &BranchKey,
        history: CheckpointLineage,
        replicas: &[&str],
    ) -> Self {
        Self::beside_with_branches(claimant, &[(key.clone(), 4)], history, replicas).await
    }

    async fn beside_with_branches(
        claimant: &RepartitionedUnit,
        branches: &[(BranchKey, u64)],
        history: CheckpointLineage,
        replicas: &[&str],
    ) -> Self {
        let transition = UnitPartitionTransition {
            unit: HOLDER,
            ..claimant.transition.clone()
        };
        let mut fixture = OpenWindowFixture::new();
        fixture.template.parametrizer = claimant.fixture.template.parametrizer.clone();
        fixture.enter(&transition);
        fixture.divide_relays_by(transition.current);
        let entity = fixture.template.owner.node.clone();
        claimant.runtime.publish_unit_state_assignment(
            DomainNodeUnitRef::new(entity.in_domain(&claimant.domain), HOLDER),
            unit_state_assignment(Some(owned_by(LOCAL, replicas)), history),
        );
        let stored_branches: Vec<_> = branches
            .iter()
            .map(|(key, incarnation)| OpenBranch {
                key: Some(key.clone()),
                incarnation: *incarnation,
                latency: 10,
            })
            .collect();
        fixture
            .store_checkpoints(&claimant.runtime, &claimant.domain, 5, &stored_branches)
            .await;
        let input = fixture.feed(&claimant.runtime, &claimant.domain);
        let processor = fixture.start_in_transition_scanning(
            &claimant.runtime,
            &claimant.domain,
            &input,
            Duration::from_millis(20),
        );
        claimant.run_beside(HOLDER, processor.commands.clone());
        let expected: Vec<_> = branches
            .iter()
            .map(|(key, incarnation)| (Some(key.clone()), *incarnation))
            .collect();
        processor.until_it_runs(&expected).await;
        Self {
            runtime: claimant.runtime.clone(),
            domain: claimant.domain.clone(),
            parametrizer: claimant.transition.parametrizer.clone(),
            epoch: claimant.transition.epoch,
            entity,
            history,
            processor,
            _input: input,
        }
    }

    fn offer_regular_snapshot(&self) -> u64 {
        let placement = self.lifecycle_placement();
        let stored = self
            .runtime
            .stored_runtime_state_snapshot(&placement)
            .expect("the state store reads the holder lifecycle")
            .expect("the holder has stored a lifecycle");
        let lsm = stored.lsm;
        self.runtime
            .replicated_branch_lifecycle(&placement)
            .publish(stored);
        lsm
    }

    fn lifecycle_placement(&self) -> RuntimeStatePlacement {
        self.runtime
            .run_state_placement_for_unit(
                &self.domain,
                RuntimeStateKind::BranchLru,
                self.entity.kind,
                self.entity.identifier.clone(),
                HOLDER,
                None,
            )
            .expect("the holder keeps a published lifecycle placement")
    }

    fn offered_lsm(&self) -> Option<u64> {
        let placement = self.lifecycle_placement();
        self.runtime
            .replicated_branch_lifecycle(&placement)
            .offered()
            .map(|checkpoint| checkpoint.lsm())
    }

    async fn until_removal_offered_after(&self, before: Option<u64>) -> u64 {
        timeout(Duration::from_secs(2), async {
            loop {
                if let Some(lsm) = self.offered_lsm()
                    && before.is_none_or(|prev| lsm > prev)
                {
                    return lsm;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the holder offers the removal to its replica once the branch has ended")
    }

    fn held_count(&self) -> u64 {
        self.runtime
            .partition_transition_holdings(&self.domain, &self.parametrizer, self.epoch)
            .into_iter()
            .find(|holding| holding.entity == self.entity && holding.unit == HOLDER)
            .map_or(0, |holding| holding.counts.held)
    }

    async fn until_held_count(&self, expected: u64) {
        timeout(Duration::from_secs(2), async {
            while self.held_count() != expected {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "holder published held count stayed {}, expected {expected}",
                self.held_count()
            )
        });
    }

    fn replica_stored_lifecycle(&self, replica: &str, lsm: u64) {
        let confirmed = StateSyncAck {
            placement: self.lifecycle_placement(),
            revision: CheckpointRevision::new(self.history, lsm),
        };
        self.runtime
            .handle_state_replication_ack(&named(replica), confirmed);
    }

    /// Checks that the holder still has `key`, because of `reason`. A claimant that waits for
    /// nothing has it forgotten within the pause.
    async fn still_has(&self, key: &BranchKey, reason: &str) {
        sleep(Duration::from_millis(100)).await;
        assert_eq!(
            branch_lifetimes(&self.processor.restored_lifecycle().await),
            [(Some(key.clone()), 4)],
            "{reason}"
        );
    }
}
