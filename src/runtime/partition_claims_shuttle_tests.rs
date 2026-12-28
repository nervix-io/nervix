//! A claimant unit's parked input under concurrent arrivals and claim settlement, and the waits of
//! its claim steps, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariant of a claim: whatever order a unit's inputs, its catalog read
//!   and its claims' results reach it, each key's input runs exactly once and in arrival order, a
//!   claimed key's moved state is installed before any of the key's input runs, and a key no unit
//!   holds begins with its first input. That a claim step hears of what ends its failure, a
//!   revision or this node's own part of a WASM state reset, whenever that comes, and ends once
//!   nothing can end the failure any more. And that guest state from before a reset never goes on in
//!   the lifetime the reset begins.
//! - **Depends on.** The production claimant, claim step, check of a released lifetime, state
//!   assignment publication and installed revision, and the server Shuttle runner.
//! - **Must not know.** How a holder releases state or how state travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::PartitionClaimSubject;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    BranchKeyFingerprint, CheckpointLineage, ClusterNodeName, DomainName, DomainNodeUnitRef,
    FieldName, ModelKind, ModelName, NodeRef, PartitionEpochNumber, SchemaFingerprint, Unit,
    WasmStateGeneration, WasmStateGenerations,
};
use nervix_primitives::sync::{Arc, CancellationToken, mpsc};

use super::{
    CatalogResolution, ClaimAdmission, ClaimStart, PartitionClaimError, PartitionClaimant,
};
use crate::{
    runtime::{
        BranchKey, DomainRoutingSnapshot, ExecutionRevision, Runtime, RuntimeState,
        RuntimeStateKind, ScheduledStateAssignment, ScheduledStateIdentity,
        install_unpaced_test_domain,
        installed_revision_fixtures::{replace_test_domain_revision, set_test_guest_generations},
        test_fixtures::{install_test_domain_revision, place_test_units, test_execution_revision},
    },
    runtime_schema::RuntimeValue,
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// How many inputs each source sends for its key.
const INPUTS_PER_KEY: u64 = 2;

/// How many inputs the two sources send together.
const INPUTS: usize = 4;

fn tenant(name: &str) -> BranchKey {
    BranchKey::from_fields([(
        FieldName::parse("tenant").assured("the model field name is valid"),
        RuntimeValue::String(name.to_string()),
    )])
    .assured("one field forms a branch key")
}

/// What reaches the claimant unit: an input from a source, or a report from one of its claim tasks.
#[derive(Debug)]
enum Event {
    Input { key: BranchKey, sequence: u64 },
    CatalogRead(BTreeMap<BranchKeyFingerprint, Unit>),
    Claimed(BranchKey),
}

/// What the unit did for one key, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Applied {
    /// The key's moved state was installed.
    Installed,
    /// One of the key's inputs ran.
    Input(u64),
}

/// The claimant unit: the production claimant, the keys the unit holds, what it applied, and how
/// many reports of its claim tasks it still waits for.
struct ClaimantUnit {
    claimant: PartitionClaimant<u64>,
    held: BTreeSet<BranchKeyFingerprint>,
    applied: BTreeMap<BranchKeyFingerprint, Vec<Applied>>,
    reports_pending: usize,
    events: mpsc::Sender<Event>,
}

impl ClaimantUnit {
    fn apply(&mut self, key: &BranchKey, applied: Applied) {
        self.applied
            .entry(key.fingerprint())
            .or_default()
            .push(applied);
    }

    /// Starts a claim task that reports `event` at some point of the exploration.
    fn report(&mut self, event: Event) {
        self.reports_pending = self
            .reports_pending
            .checked_add(1)
            .assured("the model starts a handful of claim tasks");
        let events = self.events.clone();
        nervix_primitives::task::spawn(async move {
            nervix_primitives::task::yield_now().await;
            events
                .send(event)
                .await
                .assured("the unit receives until every report arrived");
        });
    }

    fn report_arrived(&mut self) {
        self.reports_pending = self
            .reports_pending
            .checked_sub(1)
            .assured("every report the unit receives was started by it");
    }

    /// One input: a key the unit holds runs at once; any other waits for its key to be resolved.
    fn input(
        &mut self,
        key: BranchKey,
        sequence: u64,
        holders: &BTreeMap<BranchKeyFingerprint, Unit>,
    ) {
        if self.held.contains(&key.fingerprint()) {
            self.apply(&key, Applied::Input(sequence));
            return;
        }
        match self.claimant.admit(key.clone(), sequence) {
            ClaimAdmission::Begin(sequence) => {
                self.held.insert(key.fingerprint());
                self.apply(&key, Applied::Input(sequence));
            }
            ClaimAdmission::Parked {
                start: ClaimStart::Nothing,
            } => {}
            ClaimAdmission::Parked {
                start: ClaimStart::CatalogRead,
            } => self.report(Event::CatalogRead(holders.clone())),
            ClaimAdmission::Parked {
                start: ClaimStart::Claim { .. },
            } => self.report(Event::Claimed(key)),
            ClaimAdmission::Parked {
                start: ClaimStart::Locate,
            } => panic!("the model's direct claimant resolves keys through its catalog"),
        }
    }

    fn catalog_read(&mut self, holders: BTreeMap<BranchKeyFingerprint, Unit>) {
        let holders = holders
            .into_iter()
            .map(|(fingerprint, holder)| (fingerprint, holder.into()))
            .collect();
        for resolution in self.claimant.catalog_read(holders) {
            match resolution {
                CatalogResolution::Begin { key, inputs } => {
                    self.held.insert(key.fingerprint());
                    for sequence in inputs {
                        self.apply(&key, Applied::Input(sequence));
                    }
                }
                CatalogResolution::Claim { key, .. } => self.report(Event::Claimed(key)),
            }
        }
    }

    fn claimed(&mut self, key: BranchKey) {
        self.apply(&key, Applied::Installed);
        self.held.insert(key.fingerprint());
        for sequence in self.claimant.claim_settled(&key) {
            self.apply(&key, Applied::Input(sequence));
        }
    }

    fn inputs_applied(&self) -> usize {
        let mut inputs = 0_usize;
        for applied in self.applied.values() {
            for step in applied {
                if let Applied::Input(_) = step {
                    inputs = inputs
                        .checked_add(1)
                        .assured("the model applies a few inputs");
                }
            }
        }
        inputs
    }
}

/// Two sources send two inputs each for their key while the unit reads its catalog and claims: `beta`
/// lies in unit 1 under the previous count, and no unit holds `eta`.
fn arrivals_racing_the_catalog_read_and_the_claim() {
    shuttle::future::block_on(async {
        let beta = tenant("beta");
        let eta = tenant("eta");
        let holders = BTreeMap::from([(beta.fingerprint(), Unit::partition(1))]);
        let (events, mut received) = mpsc::channel(1);
        let mut sources = Vec::new();
        for key in [beta.clone(), eta.clone()] {
            let events = events.clone();
            sources.push(nervix_primitives::task::spawn(async move {
                for sequence in 1..=INPUTS_PER_KEY {
                    events
                        .send(Event::Input {
                            key: key.clone(),
                            sequence,
                        })
                        .await
                        .assured("the unit receives until every input ran");
                }
            }));
        }
        let mut unit = ClaimantUnit {
            claimant: PartitionClaimant::new(8),
            held: BTreeSet::new(),
            applied: BTreeMap::new(),
            reports_pending: 0,
            events,
        };
        // A lost input or report leaves the unit waiting, which Shuttle reports as a deadlock.
        while unit.inputs_applied() < INPUTS || unit.reports_pending > 0 {
            let event = received
                .recv()
                .await
                .assured("the unit keeps a sender, so the channel stays open");
            match event {
                Event::Input { key, sequence } => unit.input(key, sequence, &holders),
                Event::CatalogRead(holders) => {
                    unit.report_arrived();
                    unit.catalog_read(holders);
                }
                Event::Claimed(key) => {
                    unit.report_arrived();
                    unit.claimed(key);
                }
            }
        }
        for source in sources {
            source.await.assured(MODEL_TASK_JOINS);
        }
        let Some(claimed) = unit.applied.get(&beta.fingerprint()) else {
            panic!("the claimed key's input never ran");
        };
        assert_eq!(
            claimed,
            &vec![Applied::Installed, Applied::Input(1), Applied::Input(2)],
            "the claimed key's state was not installed before its input, or its input ran out of \
             order"
        );
        let Some(begun) = unit.applied.get(&eta.fingerprint()) else {
            panic!("the input of the key no unit holds never ran");
        };
        assert_eq!(
            begun,
            &vec![Applied::Input(1), Applied::Input(2)],
            "the key no unit holds did not begin with its input in arrival order"
        );
    });
}

#[test]
fn shuttle_a_claimed_key_runs_its_input_once_in_arrival_order_after_its_state_installs() {
    check_interleavings(arrivals_racing_the_catalog_read_and_the_claim);
}

/// A claim step that fails because the topology changed under it waits for the domain's next
/// installed revision, with no timer. Whether the revision is installed before the step reads,
/// while it reads or after it failed, the step is taken again and succeeds.
fn a_failed_step_and_the_revision_that_ends_its_failure() {
    use error_stack::Report;
    use nervix_primitives::sync::atomic::{AtomicBool, Ordering};

    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let domain = DomainName::parse("claims").assured("the model domain name is valid");
        install_unpaced_test_domain(&runtime, &domain);
        let entity = NodeRef::new(
            ModelKind::Deduplicator,
            ModelName::parse("distinct").assured("the model entity name is valid"),
        );
        let installed = Arc::new(AtomicBool::new(false));
        let announcer = nervix_primitives::task::spawn({
            let runtime = runtime.clone();
            let domain = domain.clone();
            let installed = installed.clone();
            async move {
                installed.store(true, Ordering::SeqCst);
                runtime.announce_installed_revision(&domain);
            }
        });
        let ended = CancellationToken::new();
        let taken = runtime
            .until_partition_step(&domain, &entity, &ended, || {
                let installed = installed.clone();
                let entity = entity.clone();
                async move {
                    if installed.load(Ordering::SeqCst) {
                        Ok(())
                    } else {
                        Err(Report::new(PartitionClaimError::TopologyChanged { entity }))
                    }
                }
            })
            .await;
        assert!(
            matches!(taken, Some(Ok(()))),
            "the revision that ends the step's failure takes it again"
        );
        announcer.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_claim_step_waits_for_the_revision_that_ends_its_failure() {
    check_interleavings(a_failed_step_and_the_revision_that_ends_its_failure);
}

/// Every node stops, and the owner of the unit that a claim step asks has already left. The leader's
/// last plan finds no node for that unit, and this node learns that no other one takes units over.
/// Whichever of the two comes first, and wherever the step is by then, the step ends and leaves the
/// key with its holder. A step that slept through either would wait for ever, which fails the check.
fn a_step_whose_unit_loses_its_owner_while_every_node_stops() {
    use error_stack::Report;
    use nervix_interconnect::RetryEnd;

    use crate::runtime::{
        DomainsElsewhere,
        test_fixtures::{domain, leave_test_units_unowned, named},
    };

    const HOLDER: Unit = Unit::partition(1);

    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let domain = domain("claims");
        install_unpaced_test_domain(&runtime, &domain);
        let entity = NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("distinct"));
        let mut owned = test_execution_revision(&domain, Vec::new());
        place_test_units(&mut owned, &entity, [HOLDER], &named("node-2"));
        let mut unowned = test_execution_revision(&domain, Vec::new());
        leave_test_units_unowned(&mut unowned, &entity, [HOLDER]);
        let install = {
            let runtime = runtime.clone();
            let domain = domain.clone();
            move |revision| {
                install_test_domain_revision(
                    &runtime,
                    &domain,
                    revision,
                    DomainRoutingSnapshot::default(),
                );
            }
        };
        install(owned);

        let last_plan = nervix_primitives::task::spawn(async move { install(unowned) });
        let stop = nervix_primitives::task::spawn({
            let runtime = runtime.clone();
            async move { runtime.mark_node_saving(DomainsElsewhere::NONE) }
        });
        let ended = CancellationToken::new();
        let taken = runtime
            .until_partition_step(&domain, &entity, &ended, || {
                let asked = runtime.partition_unit_owner(&domain, &entity, HOLDER);
                let entity = entity.clone();
                async move {
                    asked?;
                    // The interconnect gives a request up whose node left the membership.
                    let request = PartitionClaimError::Request {
                        entity,
                        unit: HOLDER,
                    };
                    Err::<(), _>(Report::new(request).attach_printable(RetryEnd::MemberLeft))
                }
            })
            .await;
        let Some(Err(error)) = taken else {
            panic!("no node answers the step, and its unit goes on");
        };
        assert!(
            error.current_context().is_a_lost_owner(),
            "the step ended for another reason: {error:#}"
        );
        last_plan.await.assured(MODEL_TASK_JOINS);
        stop.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_claim_step_ends_once_no_node_can_own_the_unit_it_needs() {
    check_interleavings(a_step_whose_unit_loses_its_owner_while_every_node_stops);
}

/// The unit that holds the key of the guest models, and has been reset once.
const HOLDER: Unit = Unit::partition(1);

/// The unit that claims the key. A larger partition count added it after the holder's first reset.
const CLAIMANT: Unit = Unit::partition(5);

/// The generations of guest state in which one schedule runs the two units. Each unit counts its
/// own.
#[derive(Clone)]
struct GuestGenerations {
    holder: WasmStateGenerations,
    claimant: WasmStateGenerations,
}

impl GuestGenerations {
    fn before_the_reset() -> Self {
        let mut generations = Self {
            holder: WasmStateGenerations::first(),
            claimant: WasmStateGenerations::first(),
        };
        generations.holder.begin_every_branch();
        generations
    }

    /// The generations once a reset of every branch was applied.
    fn after_the_reset(&self) -> Self {
        let mut generations = self.clone();
        generations.holder.begin_every_branch();
        generations.claimant.begin_every_branch();
        generations
    }
}

/// The claimant's node, which runs a WASM processor with a key that moves from [`HOLDER`] to
/// [`CLAIMANT`].
#[derive(Clone)]
struct ClaimantsNode {
    runtime: Runtime,
    subject: PartitionClaimSubject,
    key: BranchKey,
}

impl ClaimantsNode {
    /// The node once it applied a schedule that runs the guests in `generations`.
    fn start(generations: &GuestGenerations) -> Self {
        let node = Self {
            runtime: Runtime::default(),
            subject: PartitionClaimSubject {
                domain: DomainName::parse("claims").assured("the model domain name is valid"),
                entity: NodeRef::new(
                    ModelKind::WasmProcessor,
                    ModelName::parse("scorer").assured("the model entity name is valid"),
                ),
                epoch: PartitionEpochNumber::FIRST.next(),
                holder: HOLDER,
                claimant: CLAIMANT,
            },
            key: tenant("beta"),
        };
        let domain = &node.subject.domain;
        install_unpaced_test_domain(&node.runtime, domain);
        node.publish(&generations.claimant);
        install_test_domain_revision(
            &node.runtime,
            domain,
            node.revision(generations),
            DomainRoutingSnapshot::default(),
        );
        node
    }

    /// Applies the schedule that runs the guests in `generations`, in the order a node does it: the
    /// state identity of the claimant first, and the revision last.
    fn apply(&self, generations: &GuestGenerations) {
        self.publish(&generations.claimant);
        replace_test_domain_revision(
            &self.runtime,
            &self.subject.domain,
            self.revision(generations),
        );
    }

    fn publish(&self, claimant: &WasmStateGenerations) {
        let subject = &self.subject;
        self.runtime.publish_unit_state_assignment(
            DomainNodeUnitRef::new(subject.entity.in_domain(&subject.domain), CLAIMANT),
            ScheduledStateAssignment {
                identity: ScheduledStateIdentity {
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    inferencer_model: None,
                    wasm_state_generations: Some(claimant.clone()),
                },
                checkpoint_owners: None,
                checkpoint_lineage: CheckpointLineage::new(0),
            },
        );
    }

    fn revision(&self, generations: &GuestGenerations) -> Arc<ExecutionRevision> {
        let subject = &self.subject;
        let owner = ClusterNodeName::parse("node-1").assured("the model node name is valid");
        let mut revision = test_execution_revision(&subject.domain, Vec::new());
        place_test_units(&mut revision, &subject.entity, [HOLDER, CLAIMANT], &owner);
        set_test_guest_generations(
            &mut revision,
            &subject.entity,
            [
                (HOLDER, generations.holder.clone()),
                (CLAIMANT, generations.claimant.clone()),
            ],
        );
        revision
    }

    /// The generation in which the key's state goes on here, if the claim takes over the state that
    /// the holder released in the lifetime `released`. As the claim does, this reads where the
    /// claimant keeps the key before it checks what was released.
    fn takes_over(
        &self,
        released: WasmStateGeneration,
    ) -> error_stack::Result<WasmStateGeneration, PartitionClaimError> {
        let subject = &self.subject;
        let kept = self
            .runtime
            .owner_state_placement_for_unit(
                &subject.domain,
                RuntimeStateKind::WasmProcessor,
                subject.entity.kind,
                subject.entity.identifier.clone(),
                subject.claimant,
                Some(self.key.clone()),
            )
            .assured("the model published the claimant's state identity first");
        let RuntimeState::WasmProcessor { generation, .. } = kept.state else {
            panic!("a WASM processor keeps guest state for its keys");
        };
        self.runtime
            .check_released_lifetime(subject, &self.key, released, generation)?;
        Ok(generation)
    }
}

/// A WASM state reset can reach a key's holder before the claimant's own node applied it. The claim
/// step then finds state of a lifetime that its node does not know yet, and waits for the node.
/// Whether the node publishes the claimant's new lifetime and installs the reset's revision before
/// the step reads them, between its reads or after it failed, the step is taken again, and the
/// key's state goes on in the lifetime the reset began in the claimant.
fn a_step_that_found_newer_guest_state_and_its_own_nodes_reset() {
    shuttle::future::block_on(async {
        let before = GuestGenerations::before_the_reset();
        let after = before.after_the_reset();
        let node = ClaimantsNode::start(&before);
        let key = node.key.fingerprint();
        let released = after.holder.of_branch(Some(&key));
        let begun = after.claimant.of_branch(Some(&key));
        let applying = nervix_primitives::task::spawn({
            let node = node.clone();
            async move { node.apply(&after) }
        });

        let ended = CancellationToken::new();
        let taken = node
            .runtime
            .until_partition_step(&node.subject.domain, &node.subject.entity, &ended, || {
                std::future::ready(node.takes_over(released))
            })
            .await;
        assert!(
            matches!(taken, Some(Ok(kept)) if kept == begun),
            "the reset of the step's own node takes the step again, found {taken:?}"
        );
        applying.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_claim_step_waits_for_its_own_node_to_apply_a_reset() {
    check_interleavings(a_step_that_found_newer_guest_state_and_its_own_nodes_reset);
}

/// A holder whose node has yet to apply a WASM state reset still releases the state from before it.
/// The claimant's node can apply the reset at any moment around the claim's check of that state. The
/// state may go on in the lifetime the claimant had before the reset, which the reset then ends. It
/// never goes on in the lifetime the reset begins.
fn a_check_of_state_from_before_a_reset_and_the_claimants_node() {
    shuttle::future::block_on(async {
        let before = GuestGenerations::before_the_reset();
        let after = before.after_the_reset();
        let node = ClaimantsNode::start(&before);
        let key = node.key.fingerprint();
        let released = before.holder.of_branch(Some(&key));
        let ending = before.claimant.of_branch(Some(&key));
        let applying = nervix_primitives::task::spawn({
            let node = node.clone();
            async move { node.apply(&after) }
        });

        match node.takes_over(released) {
            Ok(kept) => assert_eq!(
                kept, ending,
                "state from before the reset went on in the lifetime the reset began"
            ),
            Err(refused) => assert!(
                matches!(
                    refused.current_context(),
                    PartitionClaimError::UnappliedLifetime { unit: HOLDER, .. }
                        | PartitionClaimError::ReplacedLifetime { unit: HOLDER, .. }
                ),
                "only the reset keeps the state from going on, found {refused:?}"
            ),
        }
        applying.await.assured(MODEL_TASK_JOINS);
        let Err(refused) = node.takes_over(released) else {
            panic!("state from before the reset went on after the node had applied the reset");
        };
        assert!(
            matches!(
                refused.current_context(),
                PartitionClaimError::ReplacedLifetime { unit: HOLDER, .. }
            ),
            "the holder is asked for the key once more, found {refused:?}"
        );
    });
}

#[test]
fn shuttle_state_from_before_a_reset_never_goes_on_in_the_lifetime_the_reset_begins() {
    check_interleavings(a_check_of_state_from_before_a_reset_and_the_claimants_node);
}
