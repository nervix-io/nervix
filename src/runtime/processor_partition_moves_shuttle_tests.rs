//! A unit's installed claims racing the saves of the lifecycle they wait for, explored under
//! Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The crash invariant of a claim: whenever the claims bring their keys' state and
//!   whenever the saves of the unit's lifecycle start and end, a claimed key's input runs, and its
//!   holder is asked to forget it, only once a stored lifecycle names the key. Every claim settles,
//!   and its input runs once and in arrival order. The same holds for a key its holder offers: the
//!   holder is told to forget it only once a stored lifecycle names it.
//! - **Depends on.** The production partition moves, claim accounting and lifecycle save, and the
//!   server Shuttle runner.
//! - **Must not know.** How a holder releases or forgets a key, or how the state store writes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
};

use meticulous::ResultExt as _;
use nervix_interconnect::PartitionKeyOfferEnd;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    BranchKeyFingerprint, NodeUnitRef, ParametrizerName, ParseAsType, RelayName,
    ResolvedParametrizerPartitions, SchemaFingerprint,
};
use nervix_primitives::sync::mpsc;

use super::*;
use crate::{
    runtime::{
        DomainRoutingSnapshot, NodeQuiesceWorkGuard, RelayPartitioning, RelayRecordBatch,
        ScheduledStateAssignment, ScheduledStateIdentity,
        test_fixtures::{
            domain, holder_start, install_test_domain_revision, install_unpaced_test_domain,
            junction_branch_template, named, place_test_units, string_branch_key,
            test_execution_revision, test_schema,
        },
    },
    runtime_ack::AckSet,
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// The unit the claims move keys to.
const CLAIMANT: Unit = Unit::partition(5);

/// The unit four partitions placed both model keys in.
const HOLDER: Unit = Unit::partition(1);

fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).assured("the model key has one field")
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
    /// A junction unit of a parametrizer that grows from four partitions to eight, whose claim
    /// tasks report over `commands`.
    fn new(commands: mpsc::Sender<ProcessorNodeCommand>) -> Self {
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
            unit: CLAIMANT,
        };
        let mut template = junction_branch_template("route_orders", "orders");
        template.owner = NodeUnitRef::new(template.owner.node.clone(), CLAIMANT);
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
        runtime.publish_unit_state_assignment(
            DomainNodeUnitRef::new(
                DomainNodeRef::node_in(
                    domain.clone(),
                    template.owner.node.kind,
                    template.owner.node.identifier.clone(),
                ),
                CLAIMANT,
            ),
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
        let instances = ProcessorBranches::new();
        let moves = ProcessorPartitionMoves::begin(
            &runtime, &domain, &template, transition, &instances, commands, 4,
        );
        Self {
            context: ProcessorRuntimeContext::new(runtime, domain),
            template: Arc::new(template),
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
        self.moves
            .lifecycle_saved(&self.context.domain, saved, &self.instances);
    }

    async fn progress(&mut self, progress: ClaimProgress) {
        if let Some(key) = self.install(progress).await {
            // The key's next row finds its branch running, and waits all the same.
            self.park(&key, 2);
        }
    }

    /// Takes `progress`, and returns the key whose branch it installed.
    async fn install(&mut self, progress: ClaimProgress) -> Option<BranchKey> {
        let outcome =
            self.moves
                .progress(&self.context, &self.template, &mut self.instances, progress);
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
        match outcome.install {
            None => None,
            Some(install) => {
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
        }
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
                ClaimProgress::Forgotten { key, .. } => {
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
