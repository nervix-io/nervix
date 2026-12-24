//! A unit's installed claims racing the saves of the lifecycle they wait for, explored under
//! Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The crash invariant of a claim: whenever the claims bring their keys' state and
//!   whenever the saves of the unit's lifecycle start and end, a claimed key's input leaves its
//!   relay, and its holder is asked to forget it, only once a stored lifecycle names the key. Every
//!   claim settles, and the key's branch runs all of its input.
//! - **Depends on.** The production partition moves, claim accounting and lifecycle save, the
//!   production relay the unit reads, and the server Shuttle runner.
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
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    BranchKeyFingerprint, NodeUnitRef, ParametrizerName, ResolvedParametrizerPartitions,
    SchemaFingerprint,
};
use nervix_primitives::sync::mpsc;

use super::*;
use crate::{
    runtime::{
        DomainRoutingSnapshot, RelayPartitioning, ScheduledStateAssignment, ScheduledStateIdentity,
        test_fixtures::{
            domain, holder_start, install_test_domain_revision, install_unpaced_test_domain,
            junction_branch_template, named, place_test_units, processor_feed::ProcessorFeed,
            string_branch_key, test_execution_revision, valued_batch,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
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
        let parts = ProcessorParts::over_test_partition(&runtime, &domain, &template.owner);
        let orders = ProcessorFeed::divided(
            &runtime,
            &domain,
            &template.root_relay,
            4,
            transition.current,
        );
        let relays = UnitRelays::asking_nobody(
            vec![orders.input(&template.owner)],
            runtime.unit_quiesce_counters(&domain, template.owner.clone()),
        );
        let moves = ProcessorPartitionMoves::begin(
            &runtime, &domain, &template, transition, &parts, commands, 4,
        );
        Self {
            context: ProcessorRuntimeContext::new(runtime, domain),
            template: Arc::new(template),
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
        self.moves.lifecycle_saved(&self.context.domain, saved);
    }

    async fn progress(&mut self, progress: ClaimProgress) {
        let install = self
            .moves
            .progress(&self.context, &self.template, &mut self.parts, progress);
        if let Some(install) = install {
            let key = install.key.clone();
            let built = install.begin(&self.context, &self.template).outcome().await;
            self.moves.finish_install(
                &self.context,
                &self.template,
                &mut self.parts,
                install,
                built,
            );
            // The key's next row finds its branch running, and waits all the same.
            self.send(&key).await;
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
            let rows = unit
                .sent
                .remove(&key.fingerprint())
                .assured("the model sent rows of each key");
            assert_eq!(rows.len(), 2, "each claim installed its key's branch");
            for answer in rows {
                assert_eq!(
                    answer.wait().await,
                    AckOutcome::Ack,
                    "a claimed key's branch did not run its input"
                );
            }
        }
    });
}

#[test]
fn shuttle_a_claimed_keys_input_and_forget_follow_a_stored_lifecycle_that_names_it() {
    check_interleavings(claims_racing_the_saves_of_their_lifecycle);
}
