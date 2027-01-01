//! A unit's installed claims, and another unit's forgets, racing the saves of the lifecycle they
//! wait for, and input that waits in a key's former unit until both are done, explored under
//! Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The crash invariants of a claim, one for each of its units. The claimant's: whenever
//!   the claims bring their keys' state and whenever the saves of the unit's lifecycle start and
//!   end, a claimed key's input leaves its relay, and its holder is asked to forget it, only once a
//!   stored lifecycle names the key. Every claim settles, and the key's branch runs all of its
//!   input. The same holds for a key its holder offers: the holder is told to forget it only once a
//!   stored lifecycle names it. The holder's: whenever it is asked to forget keys and whenever its
//!   lifecycle is stored, a forget is confirmed, and its key leaves the published holdings, only
//!   once the stored lifecycle no longer names the key. Every forget is confirmed. Both units go on
//!   with a key whose guest state a WASM state reset replaced meanwhile: the claimant's build of
//!   its branch gives way and is asked for again, and the holder's refusal to release it ends with a
//!   publication its claimant hears of. And the invariant of a branch that a topic's new partition
//!   took over while older input of its key still reaches the former unit: at every moment one of
//!   the two stored lifecycles names the branch, and the older input runs only once the new unit's
//!   does, or once the new partition ended the branch. It always runs, unless the cluster takes the
//!   former unit from its node. Then the input always goes back to its source, and the branch stays
//!   in the unit.
//! - **Depends on.** The production partition moves, claim accounting, published holdings and
//!   lifecycle save, the production relay the units read, the wait for a key's hand-over, the
//!   node's answers to what one unit asks of another and to a wait for a unit's holdings, the
//!   branch tables, the names of the units a swap ends because they were taken away, and the server
//!   Shuttle runner.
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
use nervix_branches::EpochLifetimes;
use nervix_interconnect::{
    AwaitedUnitHoldings, BranchDecisionKind, PartitionCatalogKey, PartitionHoldingsAwaitedRequest,
    PartitionKeyOfferEnd, PartitionTransitionAnswer, PartitionTransitionRequest,
};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    BranchKeyFingerprint, NodeUnitRef, ParametrizerName, ParametrizerPartitionEpoch,
    ResolvedParametrizerPartitions, SchemaFingerprint,
};
use nervix_primitives::{
    sync::{Notify, blocking::Mutex, mpsc},
    task::JoinHandle,
};

use super::*;
use crate::{
    runtime::{
        DomainRoutingSnapshot, ExecutionRevision, NodeQuiesceWorkGuard, RelayPartitioning,
        ScheduledStateAssignment, ScheduledStateIdentity,
        claimed_lifecycle::{ClaimedLifecycleSave, LifecycleSaveEnd},
        parametrizer_partition::TestBranchPartition,
        processor_branch_task::{UnitRelays, shutdown_all_processor_branches},
        state_replication::HeldBy,
        test_fixtures::{
            domain, holder_start, inherited_tenant_key, install_test_domain_revision,
            install_unpaced_test_domain, junction_branch_template, named, place_test_units,
            processor_feed::ProcessorFeed, scheduled_unit_without_reads, string_branch_key,
            test_execution_revision, test_repartitioning_revision, valued_batch,
        },
        units_taken_away::TAKEN_AWAY_REFUSAL,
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
    /// The unit of a parametrizer that declares its partitions itself. Every unit of the junction
    /// runs on this node, so each claim task finds the owner of the unit it asks; with no
    /// interconnect in the model, its request then fails at once.
    fn new(unit: Unit) -> Self {
        let domain = domain("default");
        let revision = test_execution_revision(&domain, Vec::new());
        let node = Self::node(domain, revision, (0..8).map(Unit::partition));
        Self::on(&node, ResolvedParametrizerPartitions::Direct, unit)
    }

    /// The units [`HOLDER`] and [`CLAIMANT`] of a parametrizer that follows a topic, on one node.
    /// The junction has no other unit, so each one's requests reach the other.
    fn of_a_topic() -> [Self; 2] {
        let domain = domain("default");
        let followed = |count| {
            ResolvedParametrizerPartitions::Inherited(
                NonZeroU16::new(count).assured("the model counts are positive"),
            )
        };
        let epoch = ParametrizerPartitionEpoch::changed(None, followed(4), followed(8));
        let revision = test_repartitioning_revision(&domain, &epoch, []);
        let node = Self::node(domain, revision, [HOLDER, CLAIMANT]);
        [HOLDER, CLAIMANT]
            .map(|unit| Self::on(&node, ResolvedParametrizerPartitions::Inherited, unit))
    }

    /// A node on which `revision` runs, with `units` of the junction.
    fn node(
        domain: DomainName,
        mut revision: Arc<ExecutionRevision>,
        units: impl IntoIterator<Item = Unit>,
    ) -> ProcessorRuntimeContext {
        let runtime = Runtime::default();
        install_unpaced_test_domain(&runtime, &domain);
        let junction = junction_branch_template("route_orders", "orders")
            .owner
            .node;
        place_test_units(&mut revision, &junction, units, &named("node-1"));
        install_test_domain_revision(
            &runtime,
            &domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
        ProcessorRuntimeContext::new(runtime, domain)
    }

    /// `unit` on `node`, whose parametrizer has a count of the kind `counted`.
    fn on(
        node: &ProcessorRuntimeContext,
        counted: fn(NonZeroU16) -> ResolvedParametrizerPartitions,
        unit: Unit,
    ) -> Self {
        let partitions = |count: u16| {
            RelayPartitioning::of_partitions(counted(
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
        let moving = Self {
            context: node.clone(),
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

    /// The unit's parts, over a partition of this node that no owner has published a table for.
    fn parts(&self) -> ProcessorParts {
        let runtime = &self.context.runtime_handle;
        let domain = &self.context.domain;
        if runtime
            .branch_partition_changes(domain, &self.transition.parametrizer, self.transition.unit)
            .is_some()
        {
            return ProcessorParts::over_named_partition(
                runtime,
                domain,
                &self.transition.parametrizer,
                &self.template.owner,
            );
        }
        ProcessorParts::over_test_partition(runtime, domain, &self.template.owner)
    }

    /// The unit, as its node's schedule names it.
    fn scheduled(&self) -> DomainNodeUnitRef {
        let owner = &self.template.owner;
        DomainNodeUnitRef::new(owner.node.in_domain(&self.context.domain), owner.unit)
    }

    /// Has the unit's node hand it what others ask of it over `commands`.
    fn takes_requests_over(&self, commands: mpsc::Sender<ProcessorNodeCommand>) {
        let unread = nervix_primitives::task::spawn(async {});
        self.context
            .runtime_handle
            .inner
            .executions
            .get_mut(&self.context.domain)
            .assured("the model installed the domain's execution with the unit")
            .node_tasks
            .insert(
                self.template.owner.clone(),
                scheduled_unit_without_reads(commands, unread),
            );
    }

    /// Begins the unit's moves with the branches of `parts`, whose tasks report over `commands`.
    fn begin_moves(
        &self,
        parts: &mut ProcessorParts,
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
        Self::of(MovingUnit::new(CLAIMANT), commands)
    }

    /// `moving` without a branch, whose claim tasks report over `commands`.
    fn of(moving: MovingUnit, commands: mpsc::Sender<ProcessorNodeCommand>) -> Self {
        let mut parts = moving.parts();
        let moves = moving.begin_moves(&mut parts, commands);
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

    /// Puts a row of `key` into the relay the unit reads, has the unit look at it, and returns
    /// whether the row runs now.
    async fn send(&mut self, key: &BranchKey) -> bool {
        let (acks, answer) = AckSet::root();
        self.orders
            .publish(valued_batch(Some(key.clone()), 1, acks))
            .await;
        self.sent.entry(key.fingerprint()).or_default().push(answer);
        self.look_at(key)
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
    fn look_at(&mut self, key: &BranchKey) -> bool {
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
                true
            }
            KeyAdmission::Awaited => false,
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
        self.moves.lifecycle_saved(
            &self.context.runtime_handle,
            &self.context.domain,
            saved,
            &self.parts,
        );
    }

    async fn progress(&mut self, progress: ClaimProgress) {
        if let Some(key) = self.install(progress).await {
            // The key's next row finds its branch running, and waits all the same.
            assert!(
                !self.send(&key).await,
                "an input ran before a stored lifecycle named its key"
            );
        }
    }

    /// Takes `progress`, and returns the install it asks for.
    fn take(&mut self, progress: ClaimProgress) -> Option<ClaimedBranchInstall> {
        let outcome = self.moves.progress(
            &self.context,
            &self.template,
            &mut self.parts,
            &ListConfirmation::without_restored_branches(),
            progress,
        );
        assert!(
            outcome.refused.is_none(),
            "the claimant model abandons no claim"
        );
        outcome.install
    }

    /// Takes `progress`, and returns the key whose branch it installed.
    async fn install(&mut self, progress: ClaimProgress) -> Option<BranchKey> {
        let install = self.take(progress)?;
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

    /// Takes `progress` and has a branch it asks for built on a task of its own, as a build goes on
    /// that waits for memory.
    fn install_later(&mut self, progress: ClaimProgress) {
        let Some(install) = self.take(progress) else {
            return;
        };
        let attempt = install.begin(&self.context, &self.template);
        self.moves.finish_install_later(install, attempt);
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

    /// Ends the save that runs, and then the unit's branches.
    async fn stop(mut self) {
        if self.save.runs() {
            let saved = self.save.until_ended().await;
            self.saved(saved);
        }
        join_branches(&self.context, &self.template, &mut self.parts).await;
    }
}

/// Joins the branches of a unit while Shuttle can still schedule the tasks that share their locks.
async fn join_branches(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    parts: &mut ProcessorParts,
) {
    shutdown_all_processor_branches(
        &context.runtime_handle,
        &context.domain,
        &template.owner.node.identifier,
        template.parametrizer.as_ref(),
        parts,
    )
    .await;
}

/// Two keys' claims bring their state at any moment relative to each other and to the saves of the
/// unit's lifecycle, so a claim can install before a save starts, while it runs or after it ended.
fn claims_racing_the_saves_of_their_lifecycle() {
    shuttle::future::block_on(async {
        let (commands, mut reports) = mpsc::channel(1);
        let mut unit = ClaimantUnit::new(commands.clone());
        let keys = [tenant("beta"), tenant("zeta")];
        for key in &keys {
            assert!(!unit.send(key).await);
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
            unit.look_at(key);
            unit.assert_ran(key, 2).await;
        }
        unit.stop().await;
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
        let mut ran = false;
        while !told_to_forget || !arrived || !ran {
            if arrived && !ran {
                ran = unit.look_at(&key);
            }
            unit.assert_unnamed_input_waits();
            unit.store_owed();
            if told_to_forget && arrived && ran {
                break;
            }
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
        // The holder forgot the key and its claimed record was admitted, so it runs to completion.
        unit.assert_ran(&key, 1).await;
        unit.stop().await;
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
        assert!(!unit.send(&key).await);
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
        let scope = WasmStateResetScope::Branch(key.fingerprint());
        nervix_primitives::task::spawn(async move {
            for replaced in [Some(scope), None] {
                phases
                    .send(replaced)
                    .await
                    .assured("the unit follows the reset to its end");
            }
        });

        let mut replaced = None;
        let mut reset_runs = true;
        let mut ran = false;
        let mut set_aside = VecDeque::new();
        // A claim that got lost leaves the unit waiting, which Shuttle reports as a deadlock.
        while reset_runs || !ran {
            if !ran {
                ran = unit.look_at(&key);
            }
            unit.assert_unnamed_input_waits();
            unit.store_owed();
            if replaced.is_none()
                && let Some(progress) = set_aside.pop_front()
            {
                unit.install_later(progress);
                continue;
            }
            if !reset_runs && ran {
                break;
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
                        &unit.parts,
                        progress,
                    ));
                }
                progress => unit.install_later(progress),
            }
        }
        unit.assert_ran(&key, 1).await;
        unit.stop().await;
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
    /// The relay the unit reads, and the unit's end of it.
    orders: ProcessorFeed,
    relays: UnitRelays,
}

impl HoldingUnit {
    /// The unit the previous count placed both keys in, whose node hands it what claimants ask over
    /// `commands`.
    fn new(commands: mpsc::Sender<ProcessorNodeCommand>) -> Self {
        let keys = ["beta", "zeta"].map(tenant);
        Self::of(MovingUnit::new(HOLDER), keys, commands)
    }

    /// `moving` with a branch of each of `keys`, numbered in their order. It has released them, its
    /// stored lifecycle still names them, and its node hands it what others ask over `commands`.
    fn of(
        moving: MovingUnit,
        keys: impl IntoIterator<Item = BranchKey>,
        commands: mpsc::Sender<ProcessorNodeCommand>,
    ) -> Self {
        moving.takes_requests_over(commands.clone());
        let clock = moving
            .context
            .runtime_handle
            .bind_domain_clock(&moving.context.domain)
            .assured("the model's domain runs");
        let mut parts = moving.parts();
        let mut version = 0;
        for (key, incarnation) in keys.into_iter().zip(1..) {
            parts.restored(
                Some(key),
                Timestamp::from_unix_nanos(1_000),
                incarnation,
                Self::released_slot(incarnation),
            );
            version = incarnation;
        }
        parts.go_on_from(version);
        let moves = moving.begin_moves(&mut parts, commands);
        let restored = lifecycle_of(&parts);
        let snapshotted = restored.revision;
        let stored = Arc::new(Mutex::new(restored));
        let orders = ProcessorFeed::divided(
            &moving.context.runtime_handle,
            &moving.context.domain,
            &moving.template.root_relay,
            4,
            moving.transition.current,
        );
        let relays = UnitRelays::asking_nobody(
            vec![orders.input(&moving.template.owner)],
            moving
                .context
                .runtime_handle
                .unit_quiesce_counters(&moving.context.domain, moving.template.owner.clone()),
        );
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
            orders,
            relays,
        }
    }

    /// The slot of a key the unit released as the lifetime `incarnation`.
    fn released_slot(incarnation: u64) -> ProcessorBranchSlot {
        ProcessorBranchSlot::Released(ReleasedProcessorBranch {
            last_activity: Timestamp::from_unix_nanos(1_000),
            incarnation,
            wasm_generation: None,
            checkpoints: Vec::new(),
            claimed_copy: None,
            start: holder_start(1),
        })
    }

    /// Begins a WASM state reset that replaces the guest state of `key` in this unit.
    fn begin_reset(&mut self, key: &BranchKey) {
        self.parts.replace_slot(
            &Some(key.clone()),
            Arc::new(ProcessorBranchSlot::Changing { claimed_copy: None }),
        );
        self.moves
            .follow_reset(Some(WasmStateResetScope::Branch(key.fingerprint())));
    }

    /// Ends the reset of `key`. The model leaves out how the unit stops the fresh branch then: it
    /// gives the key's slot back as that release would.
    fn end_reset(&mut self, key: &BranchKey) {
        self.parts
            .replace_slot(&Some(key.clone()), Arc::new(Self::released_slot(1)));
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
            confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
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

    /// The keys the unit still publishes as held, as a claimant finds them. It reads the unit's
    /// catalog, or, where a topic decides which partition a key is in, looks each key up. The keys
    /// looked up here are those the stored lifecycle names.
    async fn published(&self) -> BTreeSet<BranchKeyFingerprint> {
        let runtime = &self.moving.context.runtime_handle;
        if self.moving.transition.needs_key_lookup() {
            let stored = self.stored.lock().keys.clone();
            let mut published = BTreeSet::new();
            for fingerprint in stored {
                let request = PartitionTransitionRequest::Locate {
                    subject: self.claim(),
                    fingerprint,
                };
                let answer = runtime.answer_partition_transition(request).await;
                let Ok(PartitionTransitionAnswer::Located(located)) = answer else {
                    panic!("a unit whose moves run answers a lookup: {answer:?}");
                };
                if located.is_some() {
                    published.insert(fingerprint);
                }
            }
            return published;
        }
        let request = PartitionTransitionRequest::CatalogShard {
            subject: self.claim(),
            after: None,
        };
        let answer = runtime.answer_partition_transition(request).await;
        let Ok(PartitionTransitionAnswer::CatalogShard(shard)) = answer else {
            panic!("a unit whose moves run has a catalog: {answer:?}");
        };
        shard
            .keys
            .iter()
            .map(|entry| entry.key.fingerprint)
            .collect()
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

    /// Asks the unit's moves whether a record of `key` runs now rather than waits.
    fn looks_ready(&mut self, key: &BranchKey) -> bool {
        let MovingUnit {
            context, template, ..
        } = &self.moving;
        matches!(
            self.moves.admit(
                &context.runtime_handle,
                &context.domain,
                template,
                &self.parts,
                &Some(key.clone()),
            ),
            KeyAdmission::Here
        )
    }

    /// Puts a record of `key` into the relay, answered through `acks`, and returns whether it runs
    /// now rather than waits.
    async fn send_older(&mut self, key: &BranchKey, acks: AckSet) -> bool {
        self.orders
            .publish(valued_batch(Some(key.clone()), 1, acks))
            .await;
        self.looks_ready(key)
    }

    /// Takes `progress`, refusing waiting batches in the relays if it abandoned a wait, and returns
    /// whether it refused any key.
    async fn progress(&mut self, progress: ClaimProgress) -> bool {
        let MovingUnit {
            context, template, ..
        } = &self.moving;
        let outcome = self.moves.progress(
            context,
            template,
            &mut self.parts,
            &ListConfirmation::without_restored_branches(),
            progress,
        );
        let refused = if let Some(refusal) = outcome.refused {
            self.relays.refuse_waiting_for(
                |key| self.moves.refuses_waiting(&self.parts, &refusal, key),
                refusal.reason,
            );
            true
        } else {
            false
        };
        if let Some(install) = outcome.install {
            let built = install.begin(context, template).outcome().await;
            self.moves
                .finish_install(context, template, &mut self.parts, install, built);
        }
        refused
    }

    /// What each pass of the unit's loop does before it waits.
    fn pass(&mut self) {
        self.moves.retain_held(&self.parts);
        self.moves.observe_offered_lifecycle(
            &self.moving.context.runtime_handle,
            &self.moving.context.domain,
            self.snapshotted,
            &self.parts,
        );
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
        self.moves.lifecycle_saved(
            &self.moving.context.runtime_handle,
            &self.moving.context.domain,
            saved,
            &self.parts,
        );
    }

    /// Stores the unit's lifecycle as its own snapshot does.
    async fn snapshot(&mut self) {
        let lifecycle = lifecycle_of(&self.parts);
        self.snapshotted = lifecycle.revision;
        self.store(lifecycle).await;
    }

    /// Takes what the unit's node was asked for.
    fn command(&mut self, command: Option<ProcessorNodeCommand>) {
        match command {
            Some(ProcessorNodeCommand::PartitionKey(request)) => {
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
                    "neither a released key nor one a reset replaces has a branch to stop"
                );
            }
            Some(ProcessorNodeCommand::PartitionForgetReplicated {
                epoch,
                revision,
                held,
                response,
            }) => {
                assert_eq!(epoch, self.moving.transition.epoch);
                assert_eq!(held, HeldBy::Nobody, "the model has no assigned replicas");
                self.moves.confirm_forgotten(revision);
                response
                    .send(true)
                    .assured("the claimant still waits for its holder's forget");
            }
            _ => panic!("the model's claimants only ask the unit to release or to forget keys"),
        }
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

/// The lifetime of the branch that moves in the checks below.
const MOVED: u64 = 1;

/// Whether nobody needs the copy of the branch any more that the key's former unit has.
type CopySpared = Arc<Mutex<bool>>;

/// A key's two units after the topic that their parametrizer follows has grown. The claimant's
/// partition took the key's branch over for a newer record. The holder's partition then began the
/// key anew for an older one, while the holder still has the branch that moved.
struct DividedKey {
    holder: HoldingUnit,
    /// What the holder is asked for, and what its own tasks report.
    asked: mpsc::Receiver<ProcessorNodeCommand>,
    claimant: ClaimantUnit,
    /// What the claimant is asked for, and what its own tasks report.
    reports: mpsc::Receiver<ProcessorNodeCommand>,
    /// The table of the claimant's partition.
    claimants: TestBranchPartition,
    /// The key as a record names it that comes from the external partition the holder follows.
    older: BranchKey,
    /// The key as a record names it that comes from the external partition the claimant follows.
    newer: BranchKey,
}

impl DividedKey {
    fn new() -> Self {
        let [holding, claiming] = MovingUnit::of_a_topic();
        let epoch = holding.transition.epoch;
        let [older, newer] = [1, 5].map(|partition| inherited_tenant_key("beta", partition, epoch));
        let install = |partition: Unit, branch: Option<(BranchKey, u64)>| {
            let table = holding
                .context
                .runtime_handle
                .install_test_branch_partition_of_epoch(
                    &holding.context.domain,
                    &holding.transition.parametrizer,
                    partition,
                    epoch,
                    named("node-1"),
                );
            table.replace(1, branch);
            table
        };
        for partition in (0..8).map(Unit::partition) {
            if partition != HOLDER && partition != CLAIMANT {
                install(partition, None);
            }
        }
        let begun_anew = EpochLifetimes::of(epoch).first();
        install(HOLDER, Some((older.clone(), begun_anew)));
        let claimants = install(CLAIMANT, Some((newer.clone(), MOVED)));

        let (commands, reports) = mpsc::channel(4);
        claiming.takes_requests_over(commands.clone());
        let claimant = ClaimantUnit::of(claiming, commands);
        let (commands, asked) = mpsc::channel(4);
        let moved = inherited_tenant_key("beta", 1, PartitionEpochNumber::FIRST);
        let holder = HoldingUnit::of(holding, [moved], commands);
        Self {
            holder,
            asked,
            claimant,
            reports,
            claimants,
            older,
            newer,
        }
    }
}

/// Has one record arrive at any moment.
fn arriving_record() -> mpsc::Receiver<()> {
    let (record, records) = mpsc::channel(1);
    nervix_primitives::task::spawn(async move {
        nervix_primitives::task::yield_now().await;
        record.send(()).await.assured("the unit takes the record");
    });
    records
}

impl ClaimantUnit {
    /// Runs the unit's loop until a record of `newer`, which arrives at any moment, has run and
    /// `ended` is cancelled. The unit claims the key for that record or because its holder demands
    /// it, whichever comes first. Its holder's copy is `spared` once the unit's node has stored the
    /// key.
    async fn until_newer_record_runs(
        mut self,
        mut reports: mpsc::Receiver<ProcessorNodeCommand>,
        newer: BranchKey,
        spared: CopySpared,
        ended: CancellationToken,
    ) {
        let mut records = arriving_record();
        let mut arrived = false;
        let mut runs = false;
        // The loop's own note of the cancellation. A guard that asked the token again would find it
        // cancelled since the loop's condition was read, and leave the unit waiting for nothing.
        let mut ending = false;
        while !runs || !ending {
            nervix_primitives::task::consume_budget().await;
            if arrived && !runs {
                runs = self.look_at(&newer);
            }
            self.assert_unnamed_input_waits();
            self.store_owed();
            if runs && ending {
                break;
            }
            nervix_primitives::select! {
                biased;
                saved = self.save.until_ended(), if self.save.runs() => {
                    self.saved(saved);
                    if self.stored.contains(&newer.fingerprint()) {
                        *spared.lock() = true;
                    }
                }
                Some(()) = records.recv(), if !arrived => {
                    arrived = true;
                    runs = self.send(&newer).await;
                }
                command = reports.recv() => match command {
                    Some(ProcessorNodeCommand::PartitionDemand(demanded)) => {
                        self.moves.take_demand(
                            &self.context,
                            &self.template,
                            &self.parts,
                            demanded,
                        );
                    }
                    Some(ProcessorNodeCommand::PartitionClaim(progress)) => {
                        self.install(progress).await;
                    }
                    _ => panic!("the model sends the unit only demands and reports"),
                },
                () = ended.cancelled(), if !ending => ending = true,
            }
        }
        self.assert_ran(&newer, 1).await;
        self.stop().await;
    }
}

impl HoldingUnit {
    /// Runs the unit's loop until a record of `older`, which arrives at any moment, runs. The
    /// unit's node keeps the branch that moved, and the record waits, until that copy is `spared`.
    async fn until_older_record_runs(
        &mut self,
        mut asked: mpsc::Receiver<ProcessorNodeCommand>,
        older: &BranchKey,
        spared: &CopySpared,
    ) {
        let mut records = arriving_record();
        let mut arrived = false;
        let mut runs = false;
        // A wait that misses what ends it leaves the unit waiting, which Shuttle reports as a
        // deadlock.
        while !runs {
            nervix_primitives::task::consume_budget().await;
            let kept = self.stored.lock().keys.contains(&older.fingerprint());
            assert!(
                kept || *spared.lock(),
                "a crash of both units would lose what the branch that moved remembered"
            );
            self.pass();
            if arrived {
                runs = self.looks_ready(older);
                if runs {
                    break;
                }
            }
            nervix_primitives::select! {
                biased;
                saved = self.save.until_ended(), if self.save.runs() => self.saved(saved).await,
                Some(()) = records.recv(), if !arrived => {
                    arrived = true;
                    runs = self.looks_ready(older);
                }
                command = asked.recv() => match command {
                    Some(ProcessorNodeCommand::PartitionClaim(progress)) => {
                        assert!(
                            !self.progress(progress).await,
                            "no handover is refused when the unit stays on its node"
                        );
                        if arrived {
                            runs = self.looks_ready(older);
                        }
                    }
                    command => self.command(command),
                },
            }
        }
        assert!(
            *spared.lock(),
            "an older record ran while the branch that moved was still needed from its former unit"
        );
    }

    /// Runs the unit's loop until a record of `older`, which arrives at any moment, is answered. The
    /// record never runs. Returns what its source learns.
    async fn until_older_record_goes_back(
        &mut self,
        mut asked: mpsc::Receiver<ProcessorNodeCommand>,
        older: &BranchKey,
    ) -> AckOutcome {
        const RAN: &str = "an older record ran although its unit still had the branch that moved";
        let mut records = arriving_record();
        let (acks, answer) = AckSet::root();
        let mut arriving = Some(acks);
        let mut answer = std::pin::pin!(answer.wait());
        // A wait that misses what ends it leaves the unit waiting, which Shuttle reports as a
        // deadlock.
        loop {
            nervix_primitives::task::consume_budget().await;
            self.pass();
            nervix_primitives::select! {
                biased;
                saved = self.save.until_ended(), if self.save.runs() => self.saved(saved).await,
                Some(()) = records.recv(), if arriving.is_some() => {
                    if let Some(acks) = arriving.take() {
                        assert!(!self.send_older(older, acks).await, "{RAN}");
                    }
                }
                outcome = &mut answer => return outcome,
                command = asked.recv() => match command {
                    Some(ProcessorNodeCommand::PartitionClaim(progress)) => {
                        let refused = self.progress(progress).await;
                        if !refused && arriving.is_none() {
                            assert!(!self.looks_ready(older), "{RAN}");
                        }
                    }
                    command => self.command(command),
                },
            }
        }
    }
}

/// An older record of the key reaches the former unit at any moment, and a newer one the new unit.
/// Both units look the key up, claim it, demand it and store their lifecycles in every order.
fn an_older_record_racing_the_hand_over_of_its_keys_branch() {
    shuttle::future::block_on(async {
        let DividedKey {
            mut holder,
            asked,
            claimant,
            reports,
            claimants: _,
            older,
            newer,
        } = DividedKey::new();
        let spared = Arc::new(Mutex::new(false));
        let ended = CancellationToken::new();
        let claimed = nervix_primitives::task::spawn(claimant.until_newer_record_runs(
            reports,
            newer,
            Arc::clone(&spared),
            ended.clone(),
        ));
        holder.until_older_record_runs(asked, &older, &spared).await;
        assert!(
            !holder.parts.contains_key(&Some(older)),
            "an older record ran while its unit still had the branch that moved"
        );
        ended.cancel();
        claimed.await.assured(MODEL_TASK_JOINS);
    });
}

/// The new partition ends the key's branch at any moment, before its unit has taken it over. The
/// unit is asked to do so and does nothing, so only the partition's decision ends the wait.
fn an_older_record_racing_the_end_of_the_branch_that_moved() {
    shuttle::future::block_on(async {
        let DividedKey {
            mut holder,
            asked,
            claimant: _idle,
            reports: _unread,
            claimants,
            older,
            newer,
        } = DividedKey::new();
        let spared = Arc::new(Mutex::new(false));
        nervix_primitives::task::spawn({
            let spared = Arc::clone(&spared);
            async move {
                nervix_primitives::task::yield_now().await;
                *spared.lock() = true;
                claimants.publish(2, [(newer, MOVED, BranchDecisionKind::Remove)]);
            }
        });
        holder.until_older_record_runs(asked, &older, &spared).await;
        // The former unit has begun the branch again from the copy that nobody else needs.
        let MovingUnit {
            context, template, ..
        } = &holder.moving;
        join_branches(context, template, &mut holder.parts).await;
    });
}

/// The cluster takes the former unit from its node at any moment. The swap that ends the unit there
/// waits until the unit holds nothing any more. The new unit asks the former one's next owner to
/// forget the key, so in this model it asks nobody. Only the name the swap gives the unit ends the
/// record's wait.
fn an_older_record_racing_the_swap_that_ends_its_unit() {
    shuttle::future::block_on(async {
        let DividedKey {
            mut holder,
            asked,
            claimant: _idle,
            reports: _unread,
            claimants: _,
            older,
            newer: _,
        } = DividedKey::new();
        let runtime = holder.moving.context.runtime_handle.clone();
        let unit = holder.moving.scheduled();
        let emptied = CancellationToken::new();
        let swap = nervix_primitives::task::spawn({
            let emptied = emptied.clone();
            async move {
                nervix_primitives::task::yield_now().await;
                let units = BTreeSet::from([unit]);
                let _named = runtime.inner.units_taken_away.name(units);
                emptied.cancelled().await;
            }
        });
        let answer = holder.until_older_record_goes_back(asked, &older).await;
        assert_eq!(answer, AckOutcome::NoAck(TAKEN_AWAY_REFUSAL.to_string()));
        assert!(
            holder.parts.contains_key(&Some(older)),
            "the unit gave up the branch that moved with the record"
        );
        emptied.cancel();
        swap.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_an_older_record_waits_until_its_keys_branch_is_stored_where_it_went() {
    check_interleavings(an_older_record_racing_the_hand_over_of_its_keys_branch);
}

#[test]
fn shuttle_an_older_record_goes_on_once_the_branch_it_waits_for_ended() {
    check_interleavings(an_older_record_racing_the_end_of_the_branch_that_moved);
}

#[test]
fn shuttle_an_older_record_goes_back_once_its_unit_was_taken_from_the_node() {
    check_interleavings(an_older_record_racing_the_swap_that_ends_its_unit);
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
