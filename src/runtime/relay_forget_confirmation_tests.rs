//! When a materialized relay unit confirms that it forgot rows another unit took over.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a holding unit's forgets on a node that stores its rows: the save that has
//!   to leave a row out before its forget is confirmed, which forgets share it, what the unit
//!   publishes and goes on with until then, and what a forget comes to when the unit ends first, a
//!   planned move has frozen it or an older record brought the row back.
//! - **Depends on.** The holding relay units of the state task tests, the node's answer to a
//!   claimant's requests, the relay's state task and checkpoint writer, the state store, the
//!   freeze of a planned move and the node's test hooks.
//! - **Must not know.** How a claimant finds or installs a row, or how its requests travel between
//!   nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_execution::Executor;
use nervix_interconnect::{
    PartitionCatalogKey, PartitionForgetConfirmation, PartitionReleaseTime,
    PartitionTransitionAnswer, PartitionTransitionRequest,
};

use super::*;
use crate::runtime::{
    materialized_snapshot::RestoredMaterializedSnapshot, test_fixtures::FreezingMove,
};

/// How long a test waits for something that is due at once.
const AT_ONCE: Duration = Duration::from_secs(30);

/// The key of one tenant's row.
fn tenant(name: &str) -> Option<BranchKey> {
    string_branch_key("tenant", name)
}

/// The names of the rows of `tenants`, as [`StoredHolder::stored_rows`] gives them.
fn rows_of(tenants: &[&str]) -> BTreeSet<String> {
    let mut rows = BTreeSet::new();
    for name in tenants {
        let key = tenant(name).assured("a tenant's key has a field");
        rows.insert(key.as_str().to_string());
    }
    rows
}

/// What a claimant's request to forget rows came to, once it is answered.
async fn answer_of(
    request: JoinHandle<Result<PartitionTransitionAnswer, RemoteOperationFailure>>,
) -> Result<PartitionTransitionAnswer, RemoteOperationFailure> {
    timeout(AT_ONCE, request)
        .await
        .assured("the request is answered")
        .assured("the request task completes")
}

/// A node with a state store in a directory of its own. It stores the state of its units every hour,
/// and as soon as a unit asks for it.
struct StoringNode {
    runtime: Runtime,
    directory: tempfile::TempDir,
}

impl StoringNode {
    /// The node, which admits its work through `executor`.
    fn new(executor: Executor) -> Self {
        let directory = tempfile::tempdir().assured("the test host provides a temporary directory");
        let database = fjall::Database::builder(directory.path())
            .open()
            .assured("a new directory opens as a database");
        let environment = RuntimeEnvironment {
            db: Some(database),
            ..RuntimeEnvironment::transient(executor)
        };
        let settings = RuntimeSettings::resolve(Some(Duration::from_secs(3_600)), None)
            .assured("the runtime settings declare no validation");
        let runtime = Runtime::with_environment(environment, settings)
            .assured("the runtime opens its state store");
        Self { runtime, directory }
    }
}

/// Unit 1 of the relay on a node with a state store, which has stored the rows the unit starts with.
struct StoredHolder {
    runtime: Runtime,
    domain: DomainName,
    input: RelayBroadcast<RelayRecordBatch>,
    read: MaterializedRelayStateRead,
    subject: PartitionClaimSubject,
    schema: Arc<CompiledSchema>,
    _writer: CheckpointWriter,
    _directory: tempfile::TempDir,
}

impl StoredHolder {
    /// Starts the unit on a node that admits its work through `executor`. It holds beta and zeta,
    /// which belong in unit 5 now, and gamma, which stays.
    async fn start(executor: Executor) -> Self {
        let node = StoringNode::new(executor);
        let mut prepared = prepare_holder(&node.runtime, Some(7)).await;
        node.runtime
            .apply_materialized_stream_records(
                &mut prepared.unit.spec.state,
                &tenant("zeta"),
                [relay_row(42, 1)],
            )
            .await
            .assured("the holder retains the other row that will move");
        Self::run(node, prepared).await
    }

    /// Runs `prepared` on `node` once the node has stored the rows it holds.
    async fn run(node: StoringNode, prepared: PreparedHolder) -> Self {
        let StoringNode { runtime, directory } = node;
        let PreparedHolder {
            domain,
            unit:
                PreparedUnit {
                    spec,
                    input,
                    read,
                    persistence,
                    schema,
                },
            subject,
        } = prepared;
        let relay = RuntimeMaterializedRelaySpec::new(
            schema.arrow_schema(),
            VmSchemaSensitivity::default(),
            test_parametrization(&[("tenant", ParseAsType::String)]),
        );
        runtime.publish_unit_state_assignment(
            read.placement().unit_ref(),
            crate::runtime::ScheduledStateAssignment {
                identity: crate::runtime::ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    wasm_state_generations: None,
                },
                checkpoint_owners: None,
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            },
        );
        install_test_domain_revision(
            &runtime,
            &domain,
            test_execution_revision(&domain, Vec::new()),
            DomainRoutingSnapshot {
                materialized_stream_specs: [(spec.relay.clone(), relay)].into_iter().collect(),
                ..DomainRoutingSnapshot::default()
            },
        );

        let mut saves = read.save_progress();
        let writer = runtime
            .spawn_materialized_stream_snapshot_task(persistence)
            .assured("a node with a state store writes the relay's checkpoints");
        // The writer's task has not run yet, and still saves what the unit asks for now.
        spec.state.request_save(read.current_lsm());
        timeout(AT_ONCE, async {
            while read.persisted_lsm() != Some(read.current_lsm()) {
                nervix_primitives::task::consume_budget().await;
                saves
                    .changed()
                    .await
                    .assured("the unit's state announces its saves while it is read here");
            }
        })
        .await
        .assured("the node saves the unit's rows as soon as the unit asks for it");

        let unit = RelayUnitRef::new(spec.relay.clone(), spec.unit);
        let task = runtime.spawn_relay_state_task(&domain, spec);
        runtime
            .inner
            .executions
            .get_mut(&domain)
            .assured("the fixture installed the domain's execution above")
            .relay_state_tasks
            .insert(unit, task);
        Self {
            runtime,
            domain,
            input,
            read,
            subject,
            schema,
            _writer: writer,
            _directory: directory,
        }
    }

    /// The relay, as the node's test hooks name it.
    fn relay(&self) -> DomainNodeRef {
        self.subject.entity.in_domain(&self.domain)
    }

    /// The commands of the unit's state task.
    fn commands(&self) -> mpsc::Sender<RelayStateCommand> {
        let unit = RelayUnitRef::new(
            RelayName::from(&self.subject.entity.identifier),
            self.subject.holder,
        );
        self.runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the fixture installed the domain's execution")
            .relay_state_tasks
            .get(&unit)
            .assured("the fixture's execution runs the holder")
            .commands
            .clone()
    }

    /// Sends the holder's node a claimant's request to forget the rows of `tenants`.
    fn forget(
        &self,
        tenants: &[&str],
    ) -> JoinHandle<Result<PartitionTransitionAnswer, RemoteOperationFailure>> {
        let mut keys = Vec::with_capacity(tenants.len());
        for name in tenants {
            let key = tenant(name).assured("a tenant's key has a field");
            keys.push(PartitionCatalogKey::from(&key));
        }
        self.forget_keys(keys)
    }

    /// Sends the holder's node a claimant's request to forget the rows of `keys`.
    fn forget_keys(
        &self,
        keys: Vec<PartitionCatalogKey>,
    ) -> JoinHandle<Result<PartitionTransitionAnswer, RemoteOperationFailure>> {
        self.forget_keys_with_confirmation(keys, PartitionForgetConfirmation::Replicated)
    }

    /// Asks for a local save while older input waits, or for a replica-confirmed settlement.
    fn forget_keys_with_confirmation(
        &self,
        keys: Vec<PartitionCatalogKey>,
        confirmation: PartitionForgetConfirmation,
    ) -> JoinHandle<Result<PartitionTransitionAnswer, RemoteOperationFailure>> {
        let request = PartitionTransitionRequest::Forget {
            subject: self.subject.clone(),
            keys,
            confirmation,
        };
        let runtime = self.runtime.clone();
        spawn(async move { runtime.answer_partition_transition(request).await })
    }

    /// Waits until the holder's rows are as `done` asks.
    async fn until(&self, done: impl Fn(&MaterializedRelayStateRead) -> bool) {
        until_rows(&self.read, || done(&self.read)).await;
    }

    /// Whether the claimant finds the row of `key` in this unit when it asks the unit's node.
    async fn is_found_to_hold(&self, key: &BranchKey) -> bool {
        let request = PartitionTransitionRequest::Locate {
            subject: self.subject.clone(),
            fingerprint: key.fingerprint(),
        };
        let answer = self.runtime.answer_partition_transition(request).await;
        let Ok(PartitionTransitionAnswer::Located(location)) = answer else {
            panic!("the unit's node tells where a key lies, found {answer:?}");
        };
        location.is_some()
    }

    /// How many keys the holder publishes as held outside their partition.
    fn held(&self) -> u64 {
        let holdings = self.runtime.partition_transition_holdings(
            &self.domain,
            &named("by_tenant"),
            self.subject.epoch,
        );
        let mut held = 0_u64;
        for unit in &holdings {
            held = held
                .checked_add(unit.counts.held)
                .assured("a test unit holds a handful of keys");
        }
        held
    }

    /// What the node's store holds of the unit, which the unit restores after a crash.
    async fn stored(&self) -> RestoredMaterializedSnapshot {
        self.runtime
            .open_stored_materialized_snapshot(
                &self.runtime.inner.executor,
                None,
                self.read.placement(),
            )
            .await
            .assured("the unit's stored checkpoint opens")
            .assured("the fixture stored the unit's rows before it started the unit")
    }

    /// The value of the one row the node's store holds of the unit.
    async fn stored_value(&self) -> Option<RuntimeValue> {
        let stored = self.stored().await;
        let [record] = stored.records.as_slice() else {
            panic!("the unit holds one row");
        };
        record.row.value("value").assured("the row has its schema")
    }

    /// The names of the rows the node's store holds of the unit.
    async fn stored_rows(&self) -> BTreeSet<String> {
        let mut rows = BTreeSet::new();
        for record in &self.stored().await.records {
            let key = record
                .branch
                .as_ref()
                .assured("the relay is parametrized by tenant");
            rows.insert(key.as_str().to_string());
        }
        rows
    }
}

/// An older record may resume after a local save, before the claimant's replicas have the row.
/// That save must not promptly offer the removal to the former holder's replicas. Once the
/// claimant's replicas hold the row, a settlement request offers it.
#[nervix_primitives::test]
async fn an_older_record_offers_a_relay_removal_after_its_claim_settles() {
    let holder = StoredHolder::start(single_worker_executor()).await;
    let before = holder.read.offered_lsm();
    let key = tenant("beta").assured("beta has a branch key");
    let request = holder.forget_keys_with_confirmation(
        vec![PartitionCatalogKey::from(&key)],
        PartitionForgetConfirmation::Stored,
    );

    assert_eq!(
        answer_of(request).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert!(!holder.read.holds_row(&Some(key.clone())));
    assert_eq!(holder.read.offered_lsm(), before);

    let mut saves = holder.read.save_progress();
    let settlement = holder.forget_keys_with_confirmation(
        vec![PartitionCatalogKey::from(&key)],
        PartitionForgetConfirmation::Replicated,
    );
    assert_eq!(
        answer_of(settlement).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    timeout(AT_ONCE, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if holder.read.offered_lsm() > before {
                break;
            }
            saves
                .changed()
                .await
                .assured("the holder's state announces each offered revision");
        }
    })
    .await
    .assured("settlement offers a safe removal before the periodic snapshot");
}

/// One relay snapshot holds every row. Settling another key cannot promptly offer the removal of
/// an older record's key whose new partition may still lack a recoverable replica.
#[nervix_primitives::test]
async fn settling_another_key_does_not_promptly_offer_an_older_records_relay_removal() {
    let holder = StoredHolder::start(single_worker_executor()).await;
    let before = holder.read.offered_lsm();
    let beta = tenant("beta").assured("beta has a branch key");
    let zeta = tenant("zeta").assured("zeta has a branch key");

    let older = holder.forget_keys_with_confirmation(
        vec![PartitionCatalogKey::from(&beta)],
        PartitionForgetConfirmation::Stored,
    );
    assert_eq!(
        answer_of(older).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    let settled = holder.forget_keys_with_confirmation(
        vec![PartitionCatalogKey::from(&zeta)],
        PartitionForgetConfirmation::Replicated,
    );
    assert_eq!(
        answer_of(settled).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(holder.stored_rows().await, rows_of(&["gamma"]));
    assert_eq!(
        holder.read.offered_lsm(),
        before,
        "the holder must not offer a snapshot that also removes the older record's row"
    );
}

/// A forget deletes a row at once, but a crash brings the row back until the node has stored the
/// unit's state without it. So the holder has its node save at once and confirms no forget before
/// that save is done, which every forget that came before it started shares. Until then the holder
/// publishes the rows as held, and goes on with its input and its other requests.
#[nervix_primitives::test]
async fn a_materialized_holder_confirms_its_forgets_once_a_save_they_share_left_the_rows_out() {
    let holder = StoredHolder::start(single_worker_executor()).await;
    let relay = holder.relay();
    let hooks = &holder.runtime.inner.fault_injection;
    hooks.pause_materialized_checkpoint(relay.clone());

    let beta = holder.forget(&["beta"]);
    timeout(AT_ONCE, hooks.wait_for_materialized_checkpoint(&relay))
        .await
        .assured("a forget has the holder's node save at once");
    // A claimant whose request broke off asks again.
    let beta_again = holder.forget(&["beta"]);
    let zeta = holder.forget(&["zeta"]);
    holder
        .until(|rows| !rows.holds_row(&tenant("beta")) && !rows.holds_row(&tenant("zeta")))
        .await;

    // The first row of a tenant that belongs in this unit before the change and after it.
    let first_row = RelayRecordBatch::single(
        holder.schema.clone(),
        tenant("gimel"),
        relay_row(73, 2),
        AckSet::empty(),
    )
    .assured("the new tenant's row builds");
    holder
        .input
        .broadcast(first_row)
        .await
        .assured("the holder takes input while its save waits");
    holder.until(|rows| rows.holds_row(&tenant("gimel"))).await;
    let absent = PartitionTransitionRequest::Release {
        subject: holder.subject.clone(),
        key: BranchKey::to_remote_key(&tenant("lambda")),
        time: PartitionReleaseTime::WorkFinished,
    };
    let answer = timeout(AT_ONCE, holder.runtime.answer_partition_transition(absent))
        .await
        .assured("the holder answers another request while its save waits");
    assert_eq!(
        answer,
        Ok(PartitionTransitionAnswer::Claim(
            PartitionClaimOutcome::NotHeld
        ))
    );

    for request in [&beta, &beta_again, &zeta] {
        assert!(
            !request.is_finished(),
            "no forget is confirmed while a crash would bring its row back"
        );
    }
    assert_eq!(
        holder.stored_rows().await,
        rows_of(&["beta", "gamma", "zeta"])
    );
    assert_eq!(
        holder.held(),
        2,
        "a row a crash would bring back stays published as held"
    );

    hooks.release_materialized_checkpoint(&relay);
    for request in [beta, beta_again, zeta] {
        assert_eq!(
            answer_of(request).await,
            Ok(PartitionTransitionAnswer::Forgotten)
        );
    }
    assert_eq!(holder.stored_rows().await, rows_of(&["gamma", "gimel"]));
    assert_eq!(
        holder.held(),
        0,
        "the holder gave away every row that moved"
    );
}

/// A save that took its revision before a forget deleted a row still stores that row, so the forget
/// waits for the save after it.
#[nervix_primitives::test]
async fn a_forget_that_comes_during_a_save_waits_for_the_one_after_it() {
    let executor = single_worker_executor();
    let waits = CapacityWaits::new();
    let holder = StoredHolder::start(executor.reporting_waits_to(&waits)).await;
    let relay = holder.relay();
    let hooks = &holder.runtime.inner.fault_injection;
    let free = executor
        .data_memory()
        .available_bytes(nervix_execution::DataKind::Quiesce);
    let memory = executor
        .try_reserve(nervix_execution::DataKind::Quiesce, free)
        .assured("the idle bulk class admits all its free room");

    let beta = holder.forget(&["beta"]);
    timeout(AT_ONCE, waits.began())
        .await
        .assured("the save that beta asked for takes its revision and waits for room");
    let zeta = holder.forget(&["zeta"]);
    holder.until(|rows| !rows.holds_row(&tenant("zeta"))).await;
    hooks.pause_materialized_checkpoint(relay.clone());
    drop(memory);

    assert_eq!(
        answer_of(beta).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    timeout(AT_ONCE, hooks.wait_for_materialized_checkpoint(&relay))
        .await
        .assured("the node saves again for the later forget");
    assert!(
        !zeta.is_finished(),
        "the save that was under way took no note of the later forget"
    );
    assert_eq!(holder.stored_rows().await, rows_of(&["gamma", "zeta"]));

    hooks.release_materialized_checkpoint(&relay);
    assert_eq!(
        answer_of(zeta).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(holder.stored_rows().await, rows_of(&["gamma"]));
    assert_eq!(holder.held(), 0);
}

/// While the node saves the holder's rows without one the holder forgot, a record can show that
/// another row goes on here. No other unit may find that row here any more. The forgotten one is
/// still found, since a crash would bring it back.
#[nervix_primitives::test]
async fn a_row_confirmed_while_a_forget_waits_for_its_save_is_found_here_no_longer() {
    let node = StoringNode::new(single_worker_executor());
    let [given_away, kept] = ["given_away", "kept"].map(inherited_tenant);
    let held = [
        ("given_away", FormerBranch::TakenOver),
        ("kept", FormerBranch::Kept),
    ];
    let prepared = prepare_inherited_holder(&node.runtime, &held).await;
    let holder = StoredHolder::run(node, prepared).await;
    let relay = holder.relay();
    let hooks = &holder.runtime.inner.fault_injection;
    let commands = holder.commands();
    hooks.pause_materialized_checkpoint(relay.clone());
    let forget = holder.forget_keys(vec![PartitionCatalogKey::from(&given_away)]);
    timeout(AT_ONCE, hooks.wait_for_materialized_checkpoint(&relay))
        .await
        .assured("a forget has the holder's node save at once");
    assert!(
        holder.is_found_to_hold(&kept).await,
        "no record has shown yet that the row goes on here"
    );

    bring_back(
        &kept,
        &holder.schema,
        &holder.input,
        &commands,
        &holder.read,
    )
    .await;
    assert!(
        !holder.is_found_to_hold(&kept).await,
        "another unit would take over the row that is written here"
    );
    assert!(
        holder.is_found_to_hold(&given_away).await,
        "a crash would bring the forgotten row back"
    );
    assert_eq!(holder.held(), 1);

    hooks.release_materialized_checkpoint(&relay);
    assert_eq!(
        answer_of(forget).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert!(
        !holder.is_found_to_hold(&given_away).await,
        "the node has stored that the row is gone"
    );
    assert_eq!(holder.held(), 0);
}

/// A forget of a row the stored state already lacks is confirmed without another save.
#[nervix_primitives::test]
async fn a_forget_of_a_row_the_stored_state_lacks_needs_no_save() {
    let holder = StoredHolder::start(single_worker_executor()).await;
    // Any save from here on waits for good.
    holder
        .runtime
        .inner
        .fault_injection
        .pause_materialized_checkpoint(holder.relay());

    assert_eq!(
        answer_of(holder.forget(&["lambda"])).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(holder.held(), 2, "the rows that move are still held");
}

/// A unit that ends before its node stored a forget leaves it unconfirmed, and the claimant asks
/// again.
#[nervix_primitives::test]
async fn a_forget_whose_holder_ends_before_the_save_is_not_confirmed() {
    let holder = StoredHolder::start(single_worker_executor()).await;
    let relay = holder.relay();
    let hooks = &holder.runtime.inner.fault_injection;
    hooks.pause_materialized_checkpoint(relay.clone());
    let beta = holder.forget(&["beta"]);
    timeout(AT_ONCE, hooks.wait_for_materialized_checkpoint(&relay))
        .await
        .assured("a forget has the holder's node save at once");

    let unit = RelayUnitRef::new(
        RelayName::from(&holder.subject.entity.identifier),
        holder.subject.holder,
    );
    let ending = holder
        .runtime
        .inner
        .executions
        .get_mut(&holder.domain)
        .assured("the fixture installed the domain's execution")
        .relay_state_tasks
        .remove(&unit)
        .assured("the fixture's execution runs the holder");
    ending
        .stop(TaskStopWait::Finish {
            report_after: AT_ONCE,
        })
        .await
        .assured("the state task stops");

    assert!(matches!(
        answer_of(beta).await,
        Err(RemoteOperationFailure::NotReady { .. })
    ));
    hooks.release_materialized_checkpoint(&relay);
}

/// A planned move captures the rows of the unit it has frozen, and the unit's next owner starts
/// from them. A row deleted after that would come back there, and its claimant, told that it is
/// gone, would not ask for it again. So a frozen holder deletes nothing and is not ready, and it
/// takes the forget once the move is given up.
#[nervix_primitives::test]
async fn a_holder_frozen_by_a_planned_move_forgets_no_row_until_the_move_is_given_up() {
    let holder = StoredHolder::start(single_worker_executor()).await;
    let unit = DomainNodeUnitRef::new(holder.relay(), holder.subject.holder);
    let planned_move = FreezingMove::begin(&holder.runtime, &unit)
        .assured("an idle unit has no work its move waits for");
    let captured = holder.read.current_revision();

    // One row the holder has, and one it lacks.
    for name in ["beta", "lambda"] {
        assert!(matches!(
            answer_of(holder.forget(&[name])).await,
            Err(RemoteOperationFailure::NotReady { .. })
        ));
    }
    assert_eq!(
        holder.read.current_revision(),
        captured,
        "the captured rows are still the unit's newest"
    );
    assert_eq!(holder.held(), 2);

    // What the holder holds has not changed, and a refused claimant waits for what it publishes.
    let mut published = holder.runtime.inner.partition_holdings.subscribe();
    planned_move.give_up();
    timeout(AT_ONCE, published.changed())
        .await
        .assured("the holder publishes once it takes the refused forgets again")
        .assured("the node keeps its registry of holdings while it runs units");
    assert_eq!(holder.held(), 2);
    assert_eq!(
        answer_of(holder.forget(&["beta"])).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(holder.stored_rows().await, rows_of(&["gamma", "zeta"]));
    assert_eq!(holder.held(), 1);
}

/// A forget can come so late that the claimant's branch has ended by then, and an older record has
/// brought the row back to its holder, which then keeps it. The node has stored only the row that was
/// taken over, though, and a crash would bring that one back. So this forget is confirmed like any
/// other, once the node has stored the rows the holder has now.
#[nervix_primitives::test]
async fn a_forget_that_leaves_a_row_brought_back_is_confirmed_once_that_row_is_stored() {
    let node = StoringNode::new(single_worker_executor());
    let renewed = inherited_tenant("renewed");
    let prepared = prepare_inherited_holder(
        &node.runtime,
        &[("renewed", FormerBranch::EndedAndBegunAnew)],
    )
    .await;
    let holder = StoredHolder::run(node, prepared).await;
    let relay = holder.relay();
    let hooks = &holder.runtime.inner.fault_injection;
    let commands = holder.commands();
    bring_back(
        &renewed,
        &holder.schema,
        &holder.input,
        &commands,
        &holder.read,
    )
    .await;
    hooks.pause_materialized_checkpoint(relay.clone());

    let forget = holder.forget_keys(vec![PartitionCatalogKey::from(&renewed)]);
    timeout(AT_ONCE, hooks.wait_for_materialized_checkpoint(&relay))
        .await
        .assured("a forget has the holder's node save at once");
    assert!(
        !forget.is_finished(),
        "no forget is confirmed while a crash would bring back the row that was taken over"
    );
    assert_eq!(holder.stored_value().await, Some(RuntimeValue::I64(1)));

    hooks.release_materialized_checkpoint(&relay);
    assert_eq!(
        answer_of(forget).await,
        Ok(PartitionTransitionAnswer::Forgotten)
    );
    assert_eq!(
        value_of(&holder.read, &renewed),
        Some(RuntimeValue::I64(2)),
        "the holder keeps the row the older record brought back"
    );
    assert_eq!(holder.stored_value().await, Some(RuntimeValue::I64(2)));
}
