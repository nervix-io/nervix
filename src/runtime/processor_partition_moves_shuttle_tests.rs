//! A unit's installed claims, and another unit's forgets, racing the saves of the lifecycle they
//! wait for, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The crash invariants of a claim, one for each of its units. The claimant's: whenever
//!   the claims bring their keys' state and whenever the saves of the unit's lifecycle start and
//!   end, a claimed key's input leaves its relay, and its holder is asked to forget it, only once a
//!   stored lifecycle names the key. Every claim settles, and the key's branch runs all of its
//!   input. The same holds for a key its holder offers: the holder is told to forget it only once a
//!   stored lifecycle names it. The holder's: whenever it is asked to forget keys and whenever its
//!   lifecycle is stored, a forget is confirmed, and its key leaves the published holdings, only
//!   once the stored lifecycle no longer names the key. Every forget is confirmed.
//! - **Depends on.** The production partition moves, claim accounting, published holdings and
//!   lifecycle save, the production relay the claimant reads, the node's answer to a claimant's
//!   requests, and the server Shuttle runner.
//! - **Must not know.** How a holder stops a key's running branch or describes its state, or how
//!   the state store writes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
};

use meticulous::ResultExt as _;
use nervix_interconnect::{
    PartitionCatalogKey, PartitionKeyOfferEnd, PartitionTransitionAnswer,
    PartitionTransitionRequest,
};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    BranchKeyFingerprint, NodeUnitRef, ParametrizerName, ResolvedParametrizerPartitions,
    SchemaFingerprint,
};
use nervix_primitives::{
    sync::{Notify, blocking::Mutex, mpsc},
    task::JoinHandle,
};

use super::*;
use crate::{
    runtime::{
        DomainRoutingSnapshot, NodeQuiesceWorkGuard, RelayPartitioning, ScheduledStateAssignment,
        ScheduledStateIdentity,
        processor_branch_task::shutdown_all_processor_branches,
        test_fixtures::{
            domain, holder_start, install_test_domain_revision, install_unpaced_test_domain,
            junction_branch_template, named, place_test_units, processor_feed::ProcessorFeed,
            scheduled_unit_without_reads, string_branch_key, test_execution_revision, valued_batch,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
};

/// The unit the claims move keys to.
const CLAIMANT: Unit = Unit::partition(5);

/// The unit four partitions placed both model keys in.
const HOLDER: Unit = Unit::partition(1);

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).assured("the model key has one field")
}

/// A junction unit of a parametrizer that grows from four partitions to eight, on a node that knows
/// the unit's state.
struct MovingUnit {
    context: ProcessorRuntimeContext,
    template: Arc<BranchTemplate>,
    transition: UnitPartitionTransition,
}

impl MovingUnit {
    fn new(unit: Unit) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let partitions = |count: u16| {
            RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
                NonZeroU16::new(count).assured("the model counts are positive"),
            ))
        };
        let transition = UnitPartitionTransition {
            parametrizer: named::<ParametrizerName>("by_tenant"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: partitions(8),
            previous: partitions(4),
            unit,
        };
        let mut template = junction_branch_template("route_orders", "orders");
        template.owner = NodeUnitRef::new(template.owner.node.clone(), unit);
        template.partition_transition = Some(transition.clone());
        // Every unit of the junction runs on this node, so each claim task finds the owner of the
        // unit it asks; with no interconnect in the model, its request then fails at once.
        let mut revision = test_execution_revision(&domain, Vec::new());
        place_test_units(
            &mut revision,
            &template.owner.node,
            (0..8).map(Unit::partition),
            &named("node-1"),
        );
        install_test_domain_revision(
            &runtime,
            &domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
        let moving = Self {
            context: ProcessorRuntimeContext::new(runtime, domain),
            template: Arc::new(template),
            transition,
        };
        moving.context.runtime_handle.publish_unit_state_assignment(
            moving.scheduled(),
            ScheduledStateAssignment {
                identity: ScheduledStateIdentity {
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    inferencer_model: None,
                    wasm_state_generations: None,
                },
                checkpoint_owners: None,
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            },
        );
        moving
    }

    /// The unit, as its node's schedule names it.
    fn scheduled(&self) -> DomainNodeUnitRef {
        let owner = &self.template.owner;
        DomainNodeUnitRef::new(owner.node.in_domain(&self.context.domain), owner.unit)
    }

    /// The unit's parts while it holds no branch, in the partition that decides about its keys.
    fn no_branches(&self) -> ProcessorParts {
        ProcessorParts::over_test_partition(
            &self.context.runtime_handle,
            &self.context.domain,
            &self.template.owner,
        )
    }

    /// Begins the unit's moves with the branches of `parts`, whose tasks report over `commands`.
    fn begin_moves(
        &self,
        parts: &ProcessorParts,
        commands: mpsc::Sender<ProcessorNodeCommand>,
    ) -> ProcessorPartitionMoves {
        ProcessorPartitionMoves::begin(
            &self.context.runtime_handle,
            &self.context.domain,
            &self.template,
            self.transition.clone(),
            parts,
            commands,
            4,
        )
    }
}

/// The claimant unit as its loop runs it, and what its node's store would hold after a crash.
struct ClaimantUnit {
    context: ProcessorRuntimeContext,
    template: Arc<BranchTemplate>,
    parts: ProcessorParts,
    moves: ProcessorPartitionMoves,
    save: ClaimedLifecycleSave,
    /// The keys the lifecycle names that the running save stores.
    saving: BTreeSet<BranchKeyFingerprint>,
    /// The keys the stored lifecycle names, which a unit that crashed now would restore.
    stored: BTreeSet<BranchKeyFingerprint>,
    /// The relay the unit reads, and the unit's end of it.
    orders: ProcessorFeed,
    relays: UnitRelays,
    /// What the source of each row of a key learns.
    sent: BTreeMap<BranchKeyFingerprint, Vec<AckCompletion>>,
}

impl ClaimantUnit {
    /// The unit the current count places both keys in, whose claim tasks report over `commands`.
    fn new(commands: mpsc::Sender<ProcessorNodeCommand>) -> Self {
        let moving = MovingUnit::new(CLAIMANT);
        let parts = moving.no_branches();
        let moves = moving.begin_moves(&parts, commands);
        let MovingUnit {
            context,
            template,
            transition,
        } = moving;
        let orders = ProcessorFeed::divided(
            &context.runtime_handle,
            &context.domain,
            &template.root_relay,
            4,
            transition.current,
        );
        let relays = UnitRelays::asking_nobody(
            vec![orders.input(&template.owner)],
            context
                .runtime_handle
                .unit_quiesce_counters(&context.domain, template.owner.clone()),
        );
        Self {
            context,
            template,
            parts,
            moves,
            save: ClaimedLifecycleSave::default(),
            saving: BTreeSet::new(),
            stored: BTreeSet::new(),
            orders,
            relays,
            sent: BTreeMap::new(),
        }
    }

    /// Puts a row of `key` into the relay the unit reads, and has the unit look at it.
    async fn send(&mut self, key: &BranchKey) {
        let (acks, answer) = AckSet::root();
        self.orders
            .publish(valued_batch(Some(key.clone()), 1, acks))
            .await;
        self.sent.entry(key.fingerprint()).or_default().push(answer);
        self.look_at(key);
    }

    /// Hands the unit an offer of a key, as its loop does while nothing else changes its branches.
    fn take_offer(&mut self, offered: OfferedKey) {
        let counters = self
            .context
            .runtime_handle
            .unit_quiesce_counters(&self.context.domain, self.template.owner.clone());
        self.moves.take_offer(
            &self.context,
            &self.template,
            &self.parts,
            offered,
            NodeQuiesceWorkGuard::begin(counters),
        );
    }

    /// Looks at the input of `key`, as the unit's loop does when a batch comes and after each report
    /// of a claim, and lets the key's branch read once the input may run.
    fn look_at(&mut self, key: &BranchKey) {
        let branch = Some(key.clone());
        let admission = self.moves.admit(
            &self.context.runtime_handle,
            &self.context.domain,
            &self.template,
            &self.parts,
            &branch,
        );
        match admission {
            KeyAdmission::Here => {
                assert!(
                    self.stored.contains(&key.fingerprint()),
                    "a claimed key's input ran while no stored lifecycle named the key"
                );
                self.relays.let_read(&self.parts, &branch);
            }
            KeyAdmission::Awaited => {}
            KeyAdmission::Later => panic!("the model claims no more keys than its unit may"),
        }
    }

    /// Every row of a key that no stored lifecycle names is still in the relay.
    fn assert_unnamed_input_waits(&self) {
        let mut waiting = 0;
        for (key, rows) in &self.sent {
            if !self.stored.contains(key) {
                waiting += rows.len();
            }
        }
        assert!(
            self.orders.unread() >= waiting,
            "a claimed key's input left its relay while no stored lifecycle named the key"
        );
    }

    /// Starts the save the installed claims wait for, as each pass of the unit's loop does.
    fn store_owed(&mut self) {
        if self.save.runs() {
            return;
        }
        self.moves
            .store_owed_lifecycle(&mut self.save, &self.context, &self.template, &self.parts);
        if self.save.runs() {
            let read = self.parts.read();
            for held in read.held(self.parts.node()) {
                let key = held.key.assured("every model branch has a key");
                self.saving.insert(key.fingerprint());
            }
        }
    }

    fn saved(&mut self, saved: Option<LifecycleSaveEnd>) {
        assert!(matches!(saved, Some(LifecycleSaveEnd::Stored { .. })));
        self.stored = std::mem::take(&mut self.saving);
        self.moves
            .lifecycle_saved(&self.context.domain, saved, &self.parts);
    }

    async fn progress(&mut self, progress: ClaimProgress) {
        if let Some(key) = self.install(progress).await {
            // The key's next row finds its branch running, and waits all the same.
            self.send(&key).await;
        }
    }

    /// Takes `progress`, and returns the key whose branch it installed.
    async fn install(&mut self, progress: ClaimProgress) -> Option<BranchKey> {
        let install = self.moves.progress(
            &self.context,
            &self.template,
            &mut self.parts,
            &ListConfirmation::without_restored_branches(),
            progress,
        )?;
        let key = install.key.clone();
        let built = install.begin(&self.context, &self.template).outcome().await;
        self.moves.finish_install(
            &self.context,
            &self.template,
            &mut self.parts,
            install,
            built,
        );
        Some(key)
    }

    /// Waits until the branch of `key` answered the `rows` rows the model sent of it, all as run.
    async fn assert_ran(&mut self, key: &BranchKey, rows: usize) {
        let answers = self
            .sent
            .remove(&key.fingerprint())
            .assured("the model sent rows of the key");
        assert_eq!(answers.len(), rows);
        for answer in answers {
            assert_eq!(
                answer.wait().await,
                AckOutcome::Ack,
                "a claimed key's branch did not run its input"
            );
        }
    }

    /// Ends the unit's running save and then its branches, while Shuttle can still schedule the
    /// tasks that share their locks.
    async fn end(mut self) {
        if self.save.runs() {
            let saved = self.save.until_ended().await;
            self.saved(saved);
        }
        shutdown_all_processor_branches(
            &self.context.runtime_handle,
            &self.context.domain,
            &self.template.owner.node.identifier,
            self.template.parametrizer.as_ref(),
            &mut self.parts,
        )
        .await;
    }
}

/// Two keys' claims bring their state at any moment relative to each other and to the saves of the
/// unit's lifecycle, so a claim can install before a save starts, while it runs or after it ended.
fn claims_racing_the_saves_of_their_lifecycle() {
    shuttle::future::block_on(async {
        let (commands, mut reports) = mpsc::channel(1);
        let mut unit = ClaimantUnit::new(commands.clone());
        let keys = [tenant("beta"), tenant("zeta")];
        for key in &keys {
            unit.send(key).await;
        }
        unit.progress(ClaimProgress::CatalogRead(Ok(ReadCatalog::naming(
            keys.iter().map(|key| CatalogedKey {
                key: key.clone(),
                holder: HOLDER,
            }),
        ))))
        .await;
        for (key, incarnation) in keys.iter().cloned().zip(1..) {
            let commands = commands.clone();
            nervix_primitives::task::spawn(async move {
                nervix_primitives::task::yield_now().await;
                commands
                    .send(ProcessorNodeCommand::PartitionClaim(
                        ClaimProgress::Claimed {
                            key,
                            result: Ok(ClaimedKey::Installed {
                                origin: ClaimOrigin {
                                    holder: HOLDER,
                                    start: holder_start(1),
                                },
                                incarnation,
                                last_activity: Timestamp::from_unix_nanos(1_000),
                            }),
                            offer: None,
                        },
                    ))
                    .await
                    .assured("the unit receives until both holders were asked to forget");
            });
        }

        let mut asked_to_forget = BTreeSet::new();
        // A claim that never settles leaves the unit waiting, which Shuttle reports as a deadlock.
        while asked_to_forget.len() < keys.len() {
            for key in &keys {
                unit.look_at(key);
            }
            unit.assert_unnamed_input_waits();
            unit.store_owed();
            // The unit's loop takes a save's end before its commands as well.
            let report = nervix_primitives::select! {
                biased;
                saved = unit.save.until_ended(), if unit.save.runs() => {
                    unit.saved(saved);
                    continue;
                }
                report = reports.recv() => report,
            };
            let Some(ProcessorNodeCommand::PartitionClaim(progress)) = report else {
                panic!("the unit's claim tasks report their progress");
            };
            match progress {
                // No unit of the previous count runs in the model, so the requests the unit's own
                // tasks send fail at once. The model answers its claims itself.
                ClaimProgress::CatalogRead(Err(_))
                | ClaimProgress::Claimed { result: Err(_), .. } => {}
                // The request a holder would have taken.
                ClaimProgress::Forgotten { page, .. } => {
                    let key = keys
                        .iter()
                        .find(|key| page == ForgetPage::of(key, HOLDER))
                        .assured("a claim that settles asks its holder to forget that key alone");
                    assert!(
                        unit.stored.contains(&key.fingerprint()),
                        "a holder was asked to forget a key that no stored lifecycle named"
                    );
                    asked_to_forget.insert(key.fingerprint());
                }
                progress => unit.progress(progress).await,
            }
        }
        for key in &keys {
            unit.assert_ran(key, 2).await;
        }
        unit.end().await;
    });
}

/// A holder offers a key twice, as one round of offers and the next do, while a record of the key
/// arrives at any moment and the unit's lifecycle is saved at any moment. The unit's loop is the
/// only place that installs a claim, starts a save or takes its end.
fn an_offered_key_racing_its_record_and_the_save_of_its_lifecycle() {
    shuttle::future::block_on(async {
        let (commands, mut reports) = mpsc::channel(4);
        let mut unit = ClaimantUnit::new(commands.clone());
        let key = tenant("beta");
        let transition = unit
            .template
            .partition_transition
            .clone()
            .assured("the model unit is in a transition");
        let partition = unit
            .context
            .runtime_handle
            .install_test_branch_partition_of_epoch(
                &unit.context.domain,
                &transition.parametrizer,
                CLAIMANT,
                transition.epoch,
                named("node-1"),
            );
        partition.replace(1, [(key.clone(), 1)]);

        let (told, mut ended) = mpsc::channel(1);
        let offers = commands.clone();
        let offered = key.clone();
        nervix_primitives::task::spawn(async move {
            // Each answer other than a forget has the holder offer the key again.
            loop {
                let (end, answer) = nervix_primitives::sync::oneshot::channel();
                offers
                    .send(ProcessorNodeCommand::PartitionOffer(OfferedKey {
                        epoch: transition.epoch,
                        key: offered.clone(),
                        holder: HOLDER,
                        end,
                    }))
                    .await
                    .assured("the unit receives until its holder was told to forget the key");
                let answer = answer
                    .await
                    .assured("the unit answers every offer it takes");
                if answer == PartitionKeyOfferEnd::Forget {
                    break;
                }
            }
            told.send(()).await.assured("the unit waits for the forget");
        });
        let (record, mut records) = mpsc::channel(1);
        nervix_primitives::task::spawn(async move {
            nervix_primitives::task::yield_now().await;
            record.send(()).await.assured("the unit takes the record");
        });

        let mut arrived = false;
        let mut told_to_forget = false;
        while !told_to_forget || !arrived {
            if arrived {
                unit.look_at(&key);
            }
            unit.assert_unnamed_input_waits();
            unit.store_owed();
            let report = nervix_primitives::select! {
                biased;
                saved = unit.save.until_ended(), if unit.save.runs() => {
                    unit.saved(saved);
                    continue;
                }
                Some(()) = ended.recv(), if !told_to_forget => {
                    assert!(
                        unit.stored.contains(&key.fingerprint()),
                        "a holder was told to forget a key that no stored lifecycle named"
                    );
                    told_to_forget = true;
                    continue;
                }
                Some(()) = records.recv(), if !arrived => {
                    arrived = true;
                    unit.send(&key).await;
                    continue;
                }
                report = reports.recv() => report,
            };
            match report {
                Some(ProcessorNodeCommand::PartitionOffer(offered)) => unit.take_offer(offered),
                // The model answers the claim the unit's task sent to a holder it does not run.
                Some(ProcessorNodeCommand::PartitionClaim(ClaimProgress::Claimed {
                    key,
                    result: Err(_),
                    offer,
                })) => {
                    unit.install(ClaimProgress::Claimed {
                        key,
                        result: Ok(ClaimedKey::Installed {
                            origin: ClaimOrigin {
                                holder: HOLDER,
                                start: holder_start(1),
                            },
                            incarnation: 1,
                            last_activity: Timestamp::from_unix_nanos(1_000),
                        }),
                        offer,
                    })
                    .await;
                }
                // The stored lifecycle named the key before its holder was asked, and an offer
                // that comes later is told the same.
                Some(ProcessorNodeCommand::PartitionClaim(ClaimProgress::Forgotten { .. })) => {
                    assert!(unit.stored.contains(&key.fingerprint()));
                }
                // The record finds the catalog unread, or a failed read of it.
                Some(ProcessorNodeCommand::PartitionClaim(ClaimProgress::CatalogRead(_))) => {
                    unit.progress(ClaimProgress::CatalogRead(Ok(ReadCatalog::naming([
                        CatalogedKey {
                            key: key.clone(),
                            holder: HOLDER,
                        },
                    ]))))
                    .await;
                }
                Some(ProcessorNodeCommand::PartitionClaim(progress)) => {
                    unit.progress(progress).await;
                }
                _ => panic!("the model sends the unit only offers and reports"),
            }
        }
        // The holder forgot the key, so nothing keeps its record from its branch any more.
        unit.look_at(&key);
        unit.assert_ran(&key, 1).await;
        unit.end().await;
    });
}

#[test]
fn shuttle_an_offered_keys_holder_forgets_it_only_after_a_stored_lifecycle_names_it() {
    check_interleavings(an_offered_key_racing_its_record_and_the_save_of_its_lifecycle);
}

#[test]
fn shuttle_a_claimed_keys_input_and_forget_follow_a_stored_lifecycle_that_names_it() {
    check_interleavings(claims_racing_the_saves_of_their_lifecycle);
}

/// A lifecycle of the holding unit, as its node's store holds it.
struct StoredLifecycle {
    revision: u64,
    keys: BTreeSet<BranchKeyFingerprint>,
}

/// The holding unit as its loop runs it, and what its node's store would hold after a crash.
struct HoldingUnit {
    moving: MovingUnit,
    parts: ProcessorParts,
    steps: UnitSteps,
    clock: DomainClock,
    moves: ProcessorPartitionMoves,
    save: ClaimedLifecycleSave,
    /// The lifecycle the running save stores.
    saving: Option<StoredLifecycle>,
    /// The revision of the lifecycle the unit restored or its own snapshot stored last, which each
    /// pass of its loop tells its moves.
    snapshotted: u64,
    /// The stored lifecycle, which a unit that crashed now would restore.
    stored: Arc<Mutex<StoredLifecycle>>,
}

impl HoldingUnit {
    /// The unit the previous count placed both keys in. It has released them, its stored lifecycle
    /// still names them, and its node hands it what claimants ask over `commands`.
    fn new(commands: mpsc::Sender<ProcessorNodeCommand>) -> Self {
        let moving = MovingUnit::new(HOLDER);
        let runtime = &moving.context.runtime_handle;
        let domain = &moving.context.domain;
        runtime
            .inner
            .executions
            .get_mut(domain)
            .assured("the model installed the domain's execution with the unit")
            .node_tasks
            .insert(
                moving.template.owner.clone(),
                scheduled_unit_without_reads(
                    commands.clone(),
                    nervix_primitives::task::spawn(async {}),
                ),
            );
        let clock = runtime
            .bind_domain_clock(domain)
            .assured("the model's domain runs");
        let last_activity = Timestamp::from_unix_nanos(1_000);
        let mut parts = moving.no_branches();
        for (name, incarnation) in [("beta", 1), ("zeta", 2)] {
            parts.restored(
                Some(tenant(name)),
                last_activity,
                incarnation,
                ProcessorBranchSlot::Released(ReleasedProcessorBranch {
                    last_activity,
                    incarnation,
                    checkpoints: Vec::new(),
                    start: holder_start(1),
                }),
            );
        }
        parts.go_on_from(2);
        let moves = moving.begin_moves(&parts, commands);
        let restored = lifecycle_of(&parts);
        let snapshotted = restored.revision;
        let stored = Arc::new(Mutex::new(restored));
        Self {
            moving,
            parts,
            steps: UnitSteps::new(),
            clock,
            moves,
            save: ClaimedLifecycleSave::default(),
            saving: None,
            snapshotted,
            stored,
        }
    }

    /// The claim whose keys the unit holds.
    fn claim(&self) -> PartitionClaimSubject {
        PartitionClaimSubject {
            domain: self.moving.context.domain.clone(),
            entity: self.moving.template.owner.node.clone(),
            epoch: self.moving.transition.epoch,
            holder: HOLDER,
            claimant: CLAIMANT,
        }
    }

    /// The claimant's request to forget `keys`, which the unit's node answers by itself. No crash
    /// may bring one of them back once it is confirmed.
    fn forget(&self, keys: &[&BranchKey]) -> JoinHandle<()> {
        let mut named = Vec::with_capacity(keys.len());
        for key in keys {
            named.push(PartitionCatalogKey::from(*key));
        }
        let request = PartitionTransitionRequest::Forget {
            subject: self.claim(),
            keys: named.clone(),
        };
        let runtime = self.moving.context.runtime_handle.clone();
        let stored = Arc::clone(&self.stored);
        nervix_primitives::task::spawn(async move {
            let answer = runtime.answer_partition_transition(request).await;
            assert_eq!(answer, Ok(PartitionTransitionAnswer::Forgotten));
            let stored = stored.lock();
            for key in named {
                assert!(
                    !stored.keys.contains(&key.fingerprint),
                    "a forget was confirmed while the stored lifecycle still named its key"
                );
            }
        })
    }

    /// The keys the unit still publishes as held, as a claimant that reads its catalog finds them.
    async fn published(&self) -> BTreeSet<BranchKeyFingerprint> {
        let request = PartitionTransitionRequest::CatalogShard {
            subject: self.claim(),
            after: None,
        };
        let runtime = &self.moving.context.runtime_handle;
        let answer = runtime.answer_partition_transition(request).await;
        let Ok(PartitionTransitionAnswer::CatalogShard(shard)) = answer else {
            panic!("a unit whose moves run has a catalog: {answer:?}");
        };
        shard.keys.iter().map(|key| key.fingerprint).collect()
    }

    /// Replaces the stored lifecycle with a newer one. Until now a crash brought back the keys the
    /// earlier one names, so the unit still has to publish them as held.
    async fn store(&self, lifecycle: StoredLifecycle) {
        let published = self.published().await;
        let mut stored = self.stored.lock();
        assert!(
            stored.keys.is_subset(&published),
            "a key that a crash would bring back left the published holdings"
        );
        if lifecycle.revision > stored.revision {
            *stored = lifecycle;
        }
    }

    /// What each pass of the unit's loop does before it waits.
    fn pass(&mut self) {
        self.moves.retain_held(&self.parts);
        self.moves
            .observe_stored_lifecycle(self.snapshotted, &self.parts);
        if self.save.runs() {
            return;
        }
        self.moves.store_owed_lifecycle(
            &mut self.save,
            &self.moving.context,
            &self.moving.template,
            &self.parts,
        );
        if self.save.runs() {
            self.saving = Some(lifecycle_of(&self.parts));
        }
    }

    /// Takes the end of the running save.
    async fn saved(&mut self, saved: Option<LifecycleSaveEnd>) {
        assert!(matches!(saved, Some(LifecycleSaveEnd::Stored { .. })));
        let lifecycle = self
            .saving
            .take()
            .assured("the pass that started the save noted its lifecycle");
        self.store(lifecycle).await;
        self.moves
            .lifecycle_saved(&self.moving.context.domain, saved, &self.parts);
    }

    /// Stores the unit's lifecycle as its own snapshot does.
    async fn snapshot(&mut self) {
        let lifecycle = lifecycle_of(&self.parts);
        self.snapshotted = lifecycle.revision;
        self.store(lifecycle).await;
    }

    /// Takes what the unit's node was asked for.
    fn command(&mut self, command: Option<ProcessorNodeCommand>) {
        let Some(ProcessorNodeCommand::PartitionKey(request)) = command else {
            panic!("the model's claimant only asks the unit to forget keys");
        };
        let started = begin_holder_step(
            &self.moving.context,
            &self.moving.template,
            &mut self.parts,
            &mut self.steps,
            Some(&mut self.moves),
            &self.clock,
            request,
        );
        assert!(
            matches!(started, HolderStepStart::Answered),
            "a released key has no branch to stop"
        );
    }
}

/// The lifecycle the branches of `parts` form now.
fn lifecycle_of(parts: &ProcessorParts) -> StoredLifecycle {
    let revision = parts.version();
    let mut keys = BTreeSet::new();
    let read = parts.read();
    for held in read.held(parts.node()) {
        let key = held.key.assured("every model branch has a key");
        keys.insert(key.fingerprint());
    }
    StoredLifecycle { revision, keys }
}

/// The holder is asked to forget both keys, and one of them twice, at any moment relative to the
/// saves it makes for them and to its own snapshot. So a forget can come before a save starts,
/// while it runs or after it ended, and find its key gone already.
fn forgets_racing_the_saves_of_their_lifecycle() {
    shuttle::future::block_on(async {
        let (commands, mut asked) = mpsc::channel(1);
        let mut holder = HoldingUnit::new(commands);
        let [beta, zeta] = ["beta", "zeta"].map(tenant);
        let requests = [holder.forget(&[&beta]), holder.forget(&[&beta, &zeta])];
        let mut confirmed = std::pin::pin!(async {
            for request in requests {
                request.await.assured(MODEL_TASK_JOINS);
            }
        });
        let snapshot_due = Arc::new(Notify::new());
        nervix_primitives::task::spawn({
            let snapshot_due = Arc::clone(&snapshot_due);
            async move { snapshot_due.notify_one() }
        });

        // A forget that is never confirmed leaves the unit waiting, which Shuttle reports as a
        // deadlock.
        loop {
            nervix_primitives::task::consume_budget().await;
            holder.pass();
            nervix_primitives::select! {
                biased;
                saved = holder.save.until_ended(), if holder.save.runs() => holder.saved(saved).await,
                () = snapshot_due.notified() => holder.snapshot().await,
                () = &mut confirmed => break,
                command = asked.recv() => holder.command(command),
            }
        }
        assert!(
            holder.published().await.is_empty(),
            "a unit whose forgets are all confirmed still publishes a key as held"
        );
    });
}

#[test]
fn shuttle_a_forget_is_confirmed_only_once_the_stored_lifecycle_no_longer_names_its_key() {
    check_interleavings(forgets_racing_the_saves_of_their_lifecycle);
}
