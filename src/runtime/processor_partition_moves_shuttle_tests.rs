//! A unit's installed claims, and another unit's forgets, racing the saves of the lifecycle they
//! wait for, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The crash invariants of a claim, one for each of its units. The claimant's: whenever
//!   the claims bring their keys' state and whenever the saves of the unit's lifecycle start and
//!   end, a claimed key's input runs, and its holder is asked to forget it, only once a stored
//!   lifecycle names the key. Every claim settles, and its input runs once and in arrival order. The
//!   same holds for a key its holder offers: the holder is told to forget it only once a stored
//!   lifecycle names it. The holder's: whenever it is asked to forget keys and whenever its
//!   lifecycle is stored, a forget is confirmed, and its key leaves the published holdings, only
//!   once the stored lifecycle no longer names the key. Every forget is confirmed. Both units go on
//!   with a key whose guest state a WASM state reset replaced meanwhile: the claimant's build of
//!   its branch gives way and is asked for again, and the holder's refusal to release it ends with a
//!   publication its claimant hears of.
//! - **Depends on.** The production partition moves, claim accounting, published holdings and
//!   lifecycle save, the node's answers to a claimant's requests and to a wait for a unit's
//!   holdings, and the server Shuttle runner.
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
    AwaitedUnitHoldings, PartitionCatalogKey, PartitionHoldingsAwaitedRequest,
    PartitionKeyOfferEnd, PartitionTransitionAnswer, PartitionTransitionRequest,
};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    BranchKeyFingerprint, NodeUnitRef, ParametrizerName, ParseAsType, RelayName,
    ResolvedParametrizerPartitions, SchemaFingerprint,
};
use nervix_primitives::{
    sync::{Notify, blocking::Mutex, mpsc},
    task::JoinHandle,
};

use super::*;
use crate::{
    runtime::{
        DomainRoutingSnapshot, NodeQuiesceWorkGuard, RelayPartitioning, RelayRecordBatch,
        ScheduledStateAssignment, ScheduledStateIdentity,
        processor_branch_task::shutdown_all_processor_branches,
        test_fixtures::{
            domain, holder_start, install_test_domain_revision, install_unpaced_test_domain,
            junction_branch_template, named, place_test_units, scheduled_unit_without_reads,
            string_branch_key, test_execution_revision, test_schema,
        },
    },
    runtime_ack::AckSet,
    runtime_schema::{RuntimeValue, test_runtime_row},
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
            holding: Default::default(),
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

    /// Begins the unit's moves with the branches `instances`, whose tasks report over `commands`.
    fn begin_moves(
        &self,
        instances: &mut ProcessorBranches,
        commands: mpsc::Sender<ProcessorNodeCommand>,
    ) -> ProcessorPartitionMoves {
        ProcessorPartitionMoves::begin(
            &self.context.runtime_handle,
            &self.context.domain,
            &self.template,
            self.transition.clone(),
            instances,
            commands,
            4,
        )
    }
}

/// The claimant unit as its loop runs it, and what its node's store would hold after a crash.
struct ClaimantUnit {
    context: ProcessorRuntimeContext,
    template: Arc<BranchTemplate>,
    instances: ProcessorBranches,
    moves: ProcessorPartitionMoves,
    save: ClaimedLifecycleSave,
    /// The keys the lifecycle names that the running save stores.
    saving: BTreeSet<BranchKeyFingerprint>,
    /// The keys the stored lifecycle names, which a unit that crashed now would restore.
    stored: BTreeSet<BranchKeyFingerprint>,
    /// The values of the rows each key ran, in order.
    ran: BTreeMap<BranchKeyFingerprint, Vec<i64>>,
}

impl ClaimantUnit {
    /// The unit the current count places both keys in, whose claim tasks report over `commands`.
    fn new(commands: mpsc::Sender<ProcessorNodeCommand>) -> Self {
        let moving = MovingUnit::new(CLAIMANT);
        let mut instances = ProcessorBranches::new();
        let moves = moving.begin_moves(&mut instances, commands);
        let MovingUnit {
            context, template, ..
        } = moving;
        Self {
            context,
            template,
            instances,
            moves,
            save: ClaimedLifecycleSave::default(),
            saving: BTreeSet::new(),
            stored: BTreeSet::new(),
            ran: BTreeMap::new(),
        }
    }

    /// Hands the unit a row of `key` that holds `value`, which has to wait for the key's claim.
    fn park(&mut self, key: &BranchKey, value: i64) {
        assert!(
            !self.admits(key, value),
            "an input ran before a stored lifecycle named its key"
        );
    }

    /// Hands the unit the only row of `key`, and returns whether it runs now rather than waits.
    fn admits_at_once(&mut self, key: &BranchKey) -> bool {
        self.admits(key, 1)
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
            &self.instances,
            offered,
            NodeQuiesceWorkGuard::begin(counters),
        );
    }

    fn admits(&mut self, key: &BranchKey, value: i64) -> bool {
        let runtime = &self.context.runtime_handle;
        let batch = RelayRecordBatch::single(
            test_schema(&[("value", ParseAsType::I64)]),
            Some(key.clone()),
            test_runtime_row([("value".to_string(), RuntimeValue::I64(value))]),
            AckSet::empty(),
        )
        .assured("one model row forms a relay batch");
        let counters =
            runtime.unit_quiesce_counters(&self.context.domain, self.template.owner.clone());
        let input = ProcessorBranchInput {
            relay: named::<RelayName>("orders"),
            batch,
            work: NodeQuiesceWorkGuard::begin(counters),
        };
        let admitted = self.moves.admit(
            runtime,
            &self.context.domain,
            &self.template,
            &self.instances,
            input,
        );
        admitted.is_some()
    }

    /// Starts the save the installed claims wait for, as each pass of the unit's loop does.
    fn store_owed(&mut self) {
        if self.save.runs() {
            return;
        }
        self.moves.store_owed_lifecycle(
            &mut self.save,
            &self.context,
            &self.template,
            &self.instances,
        );
        if self.save.runs() {
            for (key, _) in self.instances.branches() {
                let key = key.as_ref().assured("every model branch has a key");
                self.saving.insert(key.fingerprint());
            }
        }
    }

    fn saved(&mut self, saved: Option<LifecycleSaveEnd>) {
        assert!(matches!(saved, Some(LifecycleSaveEnd::Stored { .. })));
        self.stored = std::mem::take(&mut self.saving);
        self.moves.lifecycle_saved(
            &self.context.runtime_handle,
            &self.context.domain,
            saved,
            &self.instances,
        );
    }

    async fn progress(&mut self, progress: ClaimProgress) {
        if let Some(key) = self.install(progress).await {
            // The key's next row finds its branch running, and waits all the same.
            self.park(&key, 2);
        }
    }

    /// Takes `progress`, runs the input it released, and returns the install it asks for.
    fn take(&mut self, progress: ClaimProgress) -> Option<ClaimedBranchInstall> {
        let outcome = self.moves.progress(
            &self.context,
            &self.template,
            &mut self.instances,
            &ListConfirmation::without_restored_branches(),
            progress,
        );
        for input in outcome.released {
            let key = input.batch.key.clone().assured("every model row has a key");
            assert!(
                self.stored.contains(&key.fingerprint()),
                "a claimed key's input ran while no stored lifecycle named the key"
            );
            let value = input
                .batch
                .batch
                .value(0, "value")
                .assured("every model row has a value");
            let Some(RuntimeValue::I64(value)) = value else {
                panic!("a model value is an I64, found {value:?}");
            };
            self.ran.entry(key.fingerprint()).or_default().push(value);
        }
        outcome.install
    }

    /// Takes `progress`, and returns the key whose branch it installed.
    async fn install(&mut self, progress: ClaimProgress) -> Option<BranchKey> {
        let install = self.take(progress)?;
        let key = install.key.clone();
        let built = install.begin(&self.context, &self.template).outcome().await;
        let released = self.moves.finish_install(
            &self.context,
            &self.template,
            &mut self.instances,
            install,
            built,
        );
        assert!(released.is_empty());
        Some(key)
    }

    /// Takes `progress` and has a branch it asks for built on a task of its own, as a build goes on
    /// that waits for memory.
    fn install_later(&mut self, progress: ClaimProgress) {
        let Some(install) = self.take(progress) else {
            return;
        };
        let attempt = install.begin(&self.context, &self.template);
        self.moves.finish_install_later(install, attempt);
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
            unit.park(key, 1);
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
                            copies: LocatedKey::only_in(HOLDER),
                            result: Ok(ClaimedKey::Installed {
                                origin: ClaimOrigin {
                                    holder: HOLDER,
                                    start: holder_start(1),
                                },
                                incarnation,
                                last_activity: Timestamp::from_unix_nanos(1_000),
                                claimed_copy: None,
                                checkpoint: None,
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
            assert_eq!(
                unit.ran.get(&key.fingerprint()),
                Some(&vec![1, 2]),
                "a claimed key's input did not run once and in arrival order"
            );
        }

        if unit.save.runs() {
            let saved = unit.save.until_ended().await;
            unit.saved(saved);
        }
        // Join the branches while Shuttle can still schedule the tasks that share their locks.
        shutdown_all_processor_branches(
            &unit.context.runtime_handle,
            &unit.context.domain,
            &unit.template.owner.node.identifier,
            unit.template.parametrizer.as_ref(),
            &mut unit.instances,
        )
        .await;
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
        let mut runs_at_once = false;
        while !told_to_forget || !arrived || !(runs_at_once || !unit.ran.is_empty()) {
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
                    runs_at_once = unit.admits_at_once(&key);
                    assert!(
                        !runs_at_once || unit.stored.contains(&key.fingerprint()),
                        "a moved key's record ran before a stored lifecycle named the key"
                    );
                    continue;
                }
                report = reports.recv() => report,
            };
            match report {
                Some(ProcessorNodeCommand::PartitionOffer(offered)) => unit.take_offer(offered),
                // The model answers the claim the unit's task sent to a holder it does not run.
                Some(ProcessorNodeCommand::PartitionClaim(ClaimProgress::Claimed {
                    key,
                    copies,
                    result: Err(_),
                    offer,
                })) => {
                    unit.install(ClaimProgress::Claimed {
                        key,
                        copies,
                        result: Ok(ClaimedKey::Installed {
                            origin: ClaimOrigin {
                                holder: HOLDER,
                                start: holder_start(1),
                            },
                            incarnation: 1,
                            last_activity: Timestamp::from_unix_nanos(1_000),
                            claimed_copy: None,
                            checkpoint: None,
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
    });
}

/// A WASM state reset begins and ends at any moment while a claimed key's branch is built on a task
/// of its own. What the build reports while the reset replaces the key's guest state is set aside
/// until the reset let go, so the branch is built again then. The claim must not get lost on the
/// way, whether the build ends before the reset begins, gives way to it, or starts after it.
fn a_claimed_branchs_build_racing_a_reset() {
    shuttle::future::block_on(async {
        let (commands, mut reports) = mpsc::channel(1);
        let mut unit = ClaimantUnit::new(commands.clone());
        let key = tenant("beta");
        unit.park(&key, 1);
        unit.install_later(ClaimProgress::CatalogRead(Ok(ReadCatalog::naming([
            CatalogedKey {
                key: key.clone(),
                holder: HOLDER,
            },
        ]))));
        let claimed = key.clone();
        nervix_primitives::task::spawn(async move {
            commands
                .send(ProcessorNodeCommand::PartitionClaim(
                    ClaimProgress::Claimed {
                        key: claimed,
                        copies: LocatedKey::only_in(HOLDER),
                        result: Ok(ClaimedKey::Installed {
                            origin: ClaimOrigin {
                                holder: HOLDER,
                                start: holder_start(1),
                            },
                            incarnation: 1,
                            last_activity: Timestamp::from_unix_nanos(1_000),
                            claimed_copy: None,
                            checkpoint: None,
                        }),
                        offer: None,
                    },
                ))
                .await
                .assured("the unit receives until the claimed key's input ran");
        });
        let (phases, mut reset) = mpsc::channel(1);
        nervix_primitives::task::spawn(async move {
            for replaced in [Some(WasmStateResetScope::AllBranches), None] {
                phases
                    .send(replaced)
                    .await
                    .assured("the unit follows the reset to its end");
            }
        });

        let mut replaced = None;
        let mut reset_runs = true;
        let mut set_aside = VecDeque::new();
        // A claim that got lost leaves the unit waiting, which Shuttle reports as a deadlock.
        while reset_runs || unit.ran.is_empty() {
            unit.store_owed();
            if replaced.is_none()
                && let Some(progress) = set_aside.pop_front()
            {
                unit.install_later(progress);
                continue;
            }
            let report = nervix_primitives::select! {
                biased;
                saved = unit.save.until_ended(), if unit.save.runs() => {
                    unit.saved(saved);
                    continue;
                }
                Some(phase) = reset.recv() => {
                    unit.moves.follow_reset(phase);
                    replaced = phase;
                    reset_runs = phase.is_some();
                    continue;
                }
                report = reports.recv() => report,
            };
            let Some(ProcessorNodeCommand::PartitionClaim(progress)) = report else {
                panic!("the unit's claim tasks report their progress");
            };
            match progress {
                // No unit of the previous count runs in the model, so the requests the unit's own
                // tasks send fail at once. The model answers its claim itself.
                ClaimProgress::CatalogRead(Err(_))
                | ClaimProgress::Claimed { result: Err(_), .. }
                | ClaimProgress::Forgotten { .. } => {}
                progress if replaced.is_some() => {
                    set_aside.extend(unit.moves.set_aside(
                        &unit.context,
                        &unit.template,
                        &unit.instances,
                        progress,
                    ));
                }
                progress => unit.install_later(progress),
            }
        }
        assert_eq!(
            unit.ran.get(&key.fingerprint()),
            Some(&vec![1]),
            "the claimed key's input did not run once"
        );
    });
}

#[test]
fn shuttle_a_claimed_branchs_build_gives_way_to_a_reset_and_is_asked_for_again() {
    check_interleavings(a_claimed_branchs_build_racing_a_reset);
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
    instances: ProcessorBranches,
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
        let mut instances = ProcessorBranches::new();
        for (name, incarnation) in [("beta", 1), ("zeta", 2)] {
            instances.insert_restored(
                Some(tenant(name)),
                Timestamp::from_unix_nanos(1_000),
                incarnation,
                Self::released_slot(incarnation),
            );
        }
        instances.set_version(2);
        let moves = moving.begin_moves(&mut instances, commands);
        let restored = lifecycle_of(&instances);
        let snapshotted = restored.revision;
        let stored = Arc::new(Mutex::new(restored));
        Self {
            moving,
            instances,
            steps: UnitSteps::new(),
            clock,
            moves,
            save: ClaimedLifecycleSave::default(),
            saving: None,
            snapshotted,
            stored,
        }
    }

    /// The slot of a key the unit released as the lifetime `incarnation`.
    fn released_slot(incarnation: u64) -> ProcessorBranchSlot {
        ProcessorBranchSlot::Released(ReleasedProcessorBranch {
            last_activity: Timestamp::from_unix_nanos(1_000),
            incarnation,
            checkpoints: Vec::new(),
            claimed_copy: None,
            start: holder_start(1),
        })
    }

    /// Begins a WASM state reset that replaces the guest state of `key` in this unit.
    fn begin_reset(&mut self, key: &BranchKey) {
        self.instances.replace_state(
            &Some(key.clone()),
            ProcessorBranchSlot::Changing { claimed_copy: None },
        );
        self.moves
            .follow_reset(Some(WasmStateResetScope::AllBranches));
    }

    /// Ends the reset of `key`. The model leaves out how the unit stops the fresh branch then: it
    /// gives the key's slot back as that release would.
    fn end_reset(&mut self, key: &BranchKey) {
        self.instances
            .replace_state(&Some(key.clone()), Self::released_slot(1));
        self.moves.follow_reset(None);
    }

    /// The claimant's request to release `key`, asked until the unit answers it. As a claim step
    /// does whose holder lies on another node, the claimant learns what the unit publishes, asks,
    /// and asks again only once the unit published something else.
    fn release(&self, key: &BranchKey) -> JoinHandle<PartitionClaimOutcome> {
        let runtime = self.moving.context.runtime_handle.clone();
        let subject = self.claim();
        let key = BranchKey::to_remote_key(&Some(key.clone()));
        nervix_primitives::task::spawn(async move {
            let mut known = None;
            loop {
                nervix_primitives::task::consume_budget().await;
                let awaited = runtime
                    .partition_holdings_changed(PartitionHoldingsAwaitedRequest {
                        units: vec![AwaitedUnitHoldings {
                            domain: subject.domain.clone(),
                            entity: subject.entity.clone(),
                            unit: subject.holder,
                            known,
                        }],
                    })
                    .await;
                let [changed] = awaited.changed.as_slice() else {
                    panic!("the claimant awaits one unit of a node that serves: {awaited:?}");
                };
                known = Some(changed.holdings);
                let answer = runtime
                    .answer_partition_transition(PartitionTransitionRequest::Release {
                        subject: subject.clone(),
                        key: key.clone(),
                        time: PartitionReleaseTime::WorkFinished,
                    })
                    .await;
                match answer {
                    Ok(PartitionTransitionAnswer::Claim(outcome)) => return outcome,
                    Err(RemoteOperationFailure::NotReady { .. }) => {}
                    other => panic!("a holder releases a key or is not ready for it: {other:?}"),
                }
            }
        })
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
        self.moves.retain_held(&self.instances);
        self.moves.observe_stored_lifecycle(
            &self.moving.context.runtime_handle,
            &self.moving.context.domain,
            self.snapshotted,
            &self.instances,
        );
        if self.save.runs() {
            return;
        }
        self.moves.store_owed_lifecycle(
            &mut self.save,
            &self.moving.context,
            &self.moving.template,
            &self.instances,
        );
        if self.save.runs() {
            self.saving = Some(lifecycle_of(&self.instances));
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
        self.moves.lifecycle_saved(
            &self.moving.context.runtime_handle,
            &self.moving.context.domain,
            saved,
            &self.instances,
        );
    }

    /// Stores the unit's lifecycle as its own snapshot does.
    async fn snapshot(&mut self) {
        let lifecycle = lifecycle_of(&self.instances);
        self.snapshotted = lifecycle.revision;
        self.store(lifecycle).await;
    }

    /// Takes what the unit's node was asked for.
    fn command(&mut self, command: Option<ProcessorNodeCommand>) {
        let Some(ProcessorNodeCommand::PartitionKey(request)) = command else {
            panic!("the model's claimants only ask the unit to release or to forget keys");
        };
        let started = begin_holder_step(
            &self.moving.context,
            &self.moving.template,
            &mut self.instances,
            &mut self.steps,
            Some(&mut self.moves),
            &self.clock,
            request,
        );
        assert!(
            matches!(started, HolderStepStart::Answered),
            "neither a released key nor one a reset replaces has a branch to stop"
        );
    }
}

/// The lifecycle `instances` form now.
fn lifecycle_of(instances: &ProcessorBranches) -> StoredLifecycle {
    let mut keys = BTreeSet::new();
    for (key, _) in instances.branches() {
        let key = key.as_ref().assured("every model branch has a key");
        keys.insert(key.fingerprint());
    }
    StoredLifecycle {
        revision: instances.version(),
        keys,
    }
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

/// An in-flight fetch racing a schedule revision that moves the holder to another server, and a
/// cancellation of the claimant's own moves, must always terminate without deadlock: either the
/// move wakes `until_holder_owner_changes` or the cancellation ends the wait.
fn fetch_wait_racing_holder_move_and_unit_end() {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let entity = NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("distinct"));
        let old_owner = named::<nervix_models::ClusterNodeName>("node-1");
        let new_owner = named::<nervix_models::ClusterNodeName>("node-2");
        let mut initial = test_execution_revision(&domain, Vec::new());
        place_test_units(&mut initial, &entity, [HOLDER], &old_owner);
        install_test_domain_revision(&runtime, &domain, initial, DomainRoutingSnapshot::default());

        let ended = CancellationToken::new();
        let mover = nervix_primitives::task::spawn({
            let runtime = runtime.clone();
            let domain = domain.clone();
            let entity = entity.clone();
            let new_owner = new_owner.clone();
            async move {
                let mut next = test_execution_revision(&domain, Vec::new());
                place_test_units(&mut next, &entity, [HOLDER], &new_owner);
                install_test_domain_revision(
                    &runtime,
                    &domain,
                    next,
                    DomainRoutingSnapshot::default(),
                );
            }
        });
        let stopper = nervix_primitives::task::spawn({
            let ended = ended.clone();
            async move {
                ended.cancel();
            }
        });

        let mut revisions = runtime.installed_revisions(&domain);
        let observed = runtime
            .partition_unit_owner(&domain, &entity, HOLDER)
            .assured("the holder stays owned across both revisions");
        if observed == old_owner {
            nervix_primitives::select! {
                biased;
                () = ended.cancelled() => {}
                () = runtime.until_holder_owner_changes(
                    &domain,
                    &entity,
                    HOLDER,
                    &observed,
                    &mut revisions,
                ) => {
                    assert_eq!(
                        runtime
                            .partition_unit_owner(&domain, &entity, HOLDER)
                            .assured("the new revision owns the holder"),
                        new_owner,
                        "until_holder_owner_changes only returns once the holder moved"
                    );
                }
            }
        } else {
            assert_eq!(observed, new_owner);
        }

        mover.await.assured(MODEL_TASK_JOINS);
        stopper.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_fetch_stops_when_its_holder_moves_or_its_unit_ends() {
    check_interleavings(fetch_wait_racing_holder_move_and_unit_end);
}

/// The holder is asked to release a key while a WASM state reset replaces the key's guest state
/// there, at any moment relative to the reset's end. A claimant that the unit refused has to hear
/// of that end, whether it comes before the claimant learns what the unit publishes, before it
/// asks, while its request waits, or after the refusal.
fn a_release_racing_the_end_of_a_reset() {
    shuttle::future::block_on(async {
        let (commands, mut asked) = mpsc::channel(1);
        let mut holder = HoldingUnit::new(commands);
        let key = tenant("beta");
        holder.begin_reset(&key);
        let release = holder.release(&key);
        let mut released = std::pin::pin!(async { release.await.assured(MODEL_TASK_JOINS) });
        let reset_due = Arc::new(Notify::new());
        nervix_primitives::task::spawn({
            let reset_due = Arc::clone(&reset_due);
            async move { reset_due.notify_one() }
        });

        // A claimant that never hears of the reset's end leaves the unit waiting, which Shuttle
        // reports as a deadlock.
        let outcome = loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                () = reset_due.notified() => holder.end_reset(&key),
                outcome = &mut released => break outcome,
                command = asked.recv() => holder.command(command),
            }
        };
        assert!(
            matches!(outcome, PartitionClaimOutcome::Released { .. }),
            "the unit released the key once the reset let go, found {outcome:?}"
        );
    });
}

#[test]
fn shuttle_a_release_refused_during_a_reset_is_answered_once_the_reset_let_go() {
    check_interleavings(a_release_racing_the_end_of_a_reset);
}
