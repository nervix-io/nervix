//! The registry of each unit's published partition holdings, and the turn claimants take to ask a
//! processor unit for a step, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The succession invariant of one unit's holdings: an owner that ends withdraws only its
//!   own registration, so a successor owner of the same unit that registers while it ends keeps its
//!   publication, and an observer reads one owner's complete holdings at a time. The leader's held
//!   question about a node's units: it ends once every asked unit settles, whatever the order of the
//!   units' publications, and a withdrawn question leaves nothing registered. The fence a state
//!   read takes from those holdings: a read racing one key's claim answers the key once or is
//!   refused. The turn's bound: however many claimants ask a unit for a step, at most two steps the
//!   unit has yet to take go before another command that waits, and every claimant is answered.
//! - **Depends on.** The production holdings registry, its moves fence, the production way to a
//!   holding processor unit and the server Shuttle runner.
//! - **Must not know.** How a unit parks input, moves state or answers a claimant.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{PartitionClaimOutcome, PartitionClaimSubject, PartitionReleaseTime};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    CheckpointLineage, DomainName, DomainNodeRef, DomainNodeUnitRef, ModelKind, ModelName,
    NodeUnitRef, ParametrizerName, PartitionEpochNumber, Unit,
};
use nervix_primitives::sync::{
    CancellationToken, StdArc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc,
};
use nervix_recovery::NoReceiver as _;

use super::{
    ClaimStepTurn, HolderStart, HolderStep, KeyPartitionTarget, MisplacedHold, MisplacedKey,
    MisplacedKeys, PartitionHoldingsRegistry, ProcessorHolder, ProcessorNodeCommand, UnitHoldings,
    UnitMovesFence,
};
use crate::{
    runtime::{BranchKey, relay_interaction::RELAY_INTERACTION_COMMAND_CAPACITY},
    runtime_schema::RuntimeValue,
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

fn unit() -> DomainNodeUnitRef {
    unit_of(1)
}

fn unit_of(partition: u32) -> DomainNodeUnitRef {
    DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            DomainName::parse("payments").assured("the model domain name is valid"),
            ModelKind::Deduplicator,
            ModelName::parse("distinct_events").assured("the model entity name is valid"),
        ),
        Unit::partition(partition),
    )
}

/// The units the leader's question names, as its committed schedule runs them on this node.
fn asked(partitions: &[u32]) -> Vec<NodeUnitRef> {
    partitions
        .iter()
        .map(|partition| {
            let unit = unit_of(*partition);
            NodeUnitRef::new(unit.entity.node, unit.unit)
        })
        .collect()
}

fn parametrizer() -> ParametrizerName {
    ParametrizerName::parse("by_tenant").assured("the model parametrizer name is valid")
}

fn epoch() -> PartitionEpochNumber {
    PartitionEpochNumber::FIRST.next()
}

/// Holdings with `claiming` claims in flight and nothing else outside the partition.
fn claiming(claiming: u64) -> UnitHoldings {
    UnitHoldings {
        claiming,
        ..holdings(0)
    }
}

fn holdings(claimed: u64) -> UnitHoldings {
    UnitHoldings {
        parametrizer: parametrizer(),
        epoch: epoch(),
        start: HolderStart {
            lineage: CheckpointLineage::new(1),
            sequence: 0,
        },
        misplaced: MisplacedKeys::new(),
        claimed,
        claiming: 0,
        waiting: 0,
        released: 0,
        moves: 0,
        revision: 0,
    }
}

/// A unit's owner ends, withdrawing its holdings, while the unit's next owner registers its own and
/// republishes them, and an observer reads the unit. Whatever the order, the next owner's latest
/// holdings stay published, and the observer reads nothing or one owner's whole value.
fn a_successor_registering_while_its_predecessor_withdraws() {
    shuttle::future::block_on(async {
        let registry = StdArc::new(PartitionHoldingsRegistry::default());
        let predecessor = registry.register(unit(), holdings(1));
        let ending = nervix_primitives::task::spawn({
            let registry = registry.clone();
            async move {
                registry.withdraw(&unit(), &predecessor);
            }
        });
        let succeeding = nervix_primitives::task::spawn({
            let registry = registry.clone();
            async move {
                let successor = registry.register(unit(), holdings(2));
                successor.store(StdArc::new(holdings(3)));
            }
        });
        let observing = nervix_primitives::task::spawn({
            let registry = registry.clone();
            async move {
                let observed = registry.get(&unit())?;
                Some(observed.claimed)
            }
        });
        ending.await.assured(MODEL_TASK_JOINS);
        succeeding.await.assured(MODEL_TASK_JOINS);
        let observed = observing.await.assured(MODEL_TASK_JOINS);
        let current = registry
            .get(&unit())
            .assured("the successor's registration outlives its predecessor's withdrawal");
        assert_eq!(
            current.claimed, 3,
            "the unit publishes a value other than its current owner's latest"
        );
        if let Some(claimed) = observed {
            assert!(
                (1..=3).contains(&claimed),
                "the observer read holdings no owner published"
            );
        }
    });
}

#[test]
fn shuttle_a_successor_unit_owner_keeps_its_holdings_when_its_predecessor_withdraws() {
    check_interleavings(a_successor_registering_while_its_predecessor_withdraws);
}

/// The leader asks about two units while one still claims a key and the other registers only after
/// the question first read the registry. Whatever the order, the question ends, and only once both
/// units settled: a publication between its read and its wait still wakes it.
fn a_question_ending_once_every_asked_unit_settles() {
    shuttle::future::block_on(async {
        let registry = StdArc::new(PartitionHoldingsRegistry::default());
        let first = registry.register(unit_of(1), claiming(1));
        let question = nervix_primitives::task::spawn({
            let registry = registry.clone();
            async move {
                registry
                    .settled(
                        &unit_of(1).entity.domain,
                        &parametrizer(),
                        epoch(),
                        &asked(&[1, 2]),
                    )
                    .await
            }
        });
        let publishing = nervix_primitives::task::spawn({
            let registry = registry.clone();
            async move {
                registry.publish(&first, claiming(0));
                let second = registry.register(unit_of(2), claiming(0));
                (first, second)
            }
        });
        let answer = question.await.assured(MODEL_TASK_JOINS);
        let _published = publishing.await.assured(MODEL_TASK_JOINS);
        assert!(
            answer.settles(&asked(&[1, 2])),
            "the question answered before every asked unit settled: {answer:?}"
        );
    });
}

#[test]
fn shuttle_a_held_transition_question_ends_once_every_asked_unit_settles() {
    check_interleavings(a_question_ending_once_every_asked_unit_settles);
}

/// The leader withdraws its question while the asked unit still claims a key. The question ends
/// without an answer and leaves no registration in the registry it waited on.
fn a_withdrawn_question_leaving_nothing_registered() {
    shuttle::future::block_on(async {
        let registry = StdArc::new(PartitionHoldingsRegistry::default());
        let _claiming = registry.register(unit_of(1), claiming(1));
        let withdrawn = CancellationToken::new();
        let question = nervix_primitives::task::spawn({
            let registry = registry.clone();
            let withdrawn = withdrawn.clone();
            async move {
                withdrawn
                    .run_until_cancelled(registry.settled(
                        &unit_of(1).entity.domain,
                        &parametrizer(),
                        epoch(),
                        &asked(&[1]),
                    ))
                    .await
                    .is_some()
            }
        });
        withdrawn.cancel();
        let answered = question.await.assured(MODEL_TASK_JOINS);
        assert!(
            !answered,
            "a question answered while its unit still claimed a key"
        );
        assert_eq!(
            registry.waiting_questions(),
            0,
            "a withdrawn question stayed registered"
        );
    });
}

#[test]
fn shuttle_a_withdrawn_transition_question_leaves_nothing_registered() {
    check_interleavings(a_withdrawn_question_leaving_nothing_registered);
}

/// The key a claim moves from its holding unit, `1`, to the unit the current count places it in,
/// `5`.
fn moving_key() -> BranchKey {
    BranchKey::from_fields([(
        nervix_models::FieldName::parse("tenant").assured("the fixture field name is valid"),
        RuntimeValue::String("acme".to_string()),
    )])
    .assured("one typed fixture field forms a concrete key")
}

/// The holding unit's holdings after `moves` moves, with the moving key given away as far as `hold`
/// says.
fn holder_holdings(hold: MisplacedHold, moves: u64) -> UnitHoldings {
    let held = moving_key();
    let mut misplaced = MisplacedKeys::new();
    misplaced.insert(
        held.fingerprint(),
        MisplacedKey {
            key: held,
            target: KeyPartitionTarget::Known(Unit::partition(5)),
            hold,
        },
    );
    UnitHoldings {
        misplaced,
        released: u64::from(hold.is_released()),
        moves,
        ..holdings(0)
    }
}

/// The claimant's holdings after `moves` moves.
fn claimant_holdings(moves: u64) -> UnitHoldings {
    UnitHoldings {
        moves,
        ..holdings(0)
    }
}

/// What one unit's page of a read of every branch came to.
enum PageAnswer {
    /// The page answered for the key or not, under the stamp it loaded.
    Answered { key: bool, moves: u64 },
    /// The page refused the read.
    Refused,
}

/// One unit's page of a read of every branch: it loads the unit's fence, captures whether the unit
/// answers for the key, which `visible` says, and loads the fence again, as a page does.
fn page(
    registry: &PartitionHoldingsRegistry,
    unit: &DomainNodeUnitRef,
    visible: &AtomicBool,
) -> PageAnswer {
    let Some(holdings) = registry.get(unit) else {
        return PageAnswer::Refused;
    };
    let before = UnitMovesFence { holdings };
    if !before.admits(&nervix_models::StateInspectionBranchSelection::All) {
        return PageAnswer::Refused;
    }
    let key = visible.load(Ordering::SeqCst);
    let Some(after) = registry.get(unit) else {
        return PageAnswer::Refused;
    };
    if after.moves != before.moves() {
        return PageAnswer::Refused;
    }
    PageAnswer::Answered {
        key,
        moves: before.moves(),
    }
}

/// One key's claim races a read of every branch that reads the claimant first when
/// `claimant_first`, and the holder first otherwise. The claim runs in the order the units take
/// its steps: the holder publishes its release, the claimant stamps the key's arrival, makes its
/// state visible and stamps its install, and the holder forgets the key and publishes that, though
/// its node has not stored it yet. The read takes both units' stamps, then each unit's page, and
/// checks each page's stamp against the first. Whatever the interleaving, the read answers the key
/// from exactly one unit or is refused.
fn a_read_racing_a_claim(claimant_first: bool) {
    shuttle::future::block_on(async {
        let registry = StdArc::new(PartitionHoldingsRegistry::default());
        let holder = unit_of(1);
        let claimant = unit_of(5);
        let held = registry.register(holder.clone(), holder_holdings(MisplacedHold::Kept, 0));
        let claiming = registry.register(claimant.clone(), claimant_holdings(0));
        let holder_answers = StdArc::new(AtomicBool::new(true));
        let claimant_answers = StdArc::new(AtomicBool::new(false));
        let claim = nervix_primitives::task::spawn({
            let registry = registry.clone();
            let holder_answers = holder_answers.clone();
            let claimant_answers = claimant_answers.clone();
            async move {
                registry.publish(&held, holder_holdings(MisplacedHold::Released, 1));
                registry.publish(&claiming, claimant_holdings(1));
                claimant_answers.store(true, Ordering::SeqCst);
                registry.publish(&claiming, claimant_holdings(2));
                holder_answers.store(false, Ordering::SeqCst);
                let forgotten = MisplacedHold::Forgotten { since: 1 };
                registry.publish(&held, holder_holdings(forgotten, 2));
            }
        });
        let read = nervix_primitives::task::spawn({
            let registry = registry.clone();
            async move {
                let first_holder = registry.get(&holder).map(|found| found.moves);
                let first_claimant = registry.get(&claimant).map(|found| found.moves);
                let pages = if claimant_first {
                    let claimant_page = page(&registry, &claimant, &claimant_answers);
                    let holder_page = page(&registry, &holder, &holder_answers);
                    [holder_page, claimant_page]
                } else {
                    let holder_page = page(&registry, &holder, &holder_answers);
                    let claimant_page = page(&registry, &claimant, &claimant_answers);
                    [holder_page, claimant_page]
                };
                let mut answered = 0_u32;
                for (answer, first) in pages.iter().zip([first_holder, first_claimant]) {
                    match answer {
                        PageAnswer::Answered { key, moves } if Some(*moves) == first => {
                            answered += u32::from(*key);
                        }
                        _ => return None,
                    }
                }
                Some(answered)
            }
        });
        claim.await.assured(MODEL_TASK_JOINS);
        if let Some(answered) = read.await.assured(MODEL_TASK_JOINS) {
            assert_eq!(
                answered, 1,
                "a read that was not refused answered the moving key from {answered} units"
            );
        }
    });
}

/// Claimants ask one processor unit for a step while another command comes. Whatever the order, at
/// most two steps the unit has yet to take go before the command once it waits for its place, and
/// the unit answers every claimant.
fn a_command_waiting_behind_two_claimants_at_most() {
    const CLAIMANTS: usize = 5;
    /// The step the unit took before the command had its place in line and counts only after it,
    /// the one its channel holds, and the one of the claimant whose turn it is.
    const STEPS_COUNTED_BEFORE_COMMAND: usize = 3;
    shuttle::future::block_on(async {
        let (commands, mut unit) = mpsc::channel(RELAY_INTERACTION_COMMAND_CAPACITY);
        let claim_turn = ClaimStepTurn::default();
        let steps_taken = StdArc::new(AtomicUsize::new(0));

        let mut claimants = Vec::with_capacity(CLAIMANTS);
        for _ in 0..CLAIMANTS {
            let holder = ProcessorHolder {
                commands: commands.clone(),
                claim_turn: claim_turn.clone(),
            };
            claimants.push(nervix_primitives::task::spawn(async move {
                let unit = unit_of(1);
                let subject = PartitionClaimSubject {
                    domain: unit.entity.domain,
                    entity: unit.entity.node,
                    epoch: epoch(),
                    holder: unit.unit,
                    claimant: Unit::partition(2),
                };
                holder
                    .ask(&subject, None, |reply| HolderStep::Release {
                        time: PartitionReleaseTime::WorkFinished,
                        reply,
                    })
                    .await
            }));
        }
        // Reports how many steps the unit had taken by the time the command had its place in line.
        let retiring = nervix_primitives::task::spawn({
            let steps_taken = steps_taken.clone();
            async move {
                let mut sending =
                    Box::pin(commands.send(ProcessorNodeCommand::PartitionTransitionRetired));
                let sent = futures_util::poll!(sending.as_mut());
                let steps_before_place = steps_taken.load(Ordering::SeqCst);
                if sent.is_pending() {
                    sending.await.means_shutdown("the unit of the model");
                }
                steps_before_place
            }
        });

        let mut steps_before_command = None;
        while let Some(command) = unit.recv().await {
            nervix_primitives::task::consume_budget().await;
            match command {
                ProcessorNodeCommand::PartitionKey(request) => {
                    let HolderStep::Release { reply, .. } = request.step else {
                        panic!("the claimants only ask for a release");
                    };
                    steps_taken.fetch_add(1, Ordering::SeqCst);
                    reply.answer(Ok(PartitionClaimOutcome::NotHeld));
                }
                ProcessorNodeCommand::PartitionTransitionRetired => {
                    steps_before_command = Some(steps_taken.load(Ordering::SeqCst));
                }
                _ => panic!("the model sends the unit no other command"),
            }
        }
        let steps_before_place = retiring.await.assured(MODEL_TASK_JOINS);
        for claimant in claimants {
            let outcome = claimant
                .await
                .assured(MODEL_TASK_JOINS)
                .expect("the unit answers every claimant");
            assert_eq!(outcome, PartitionClaimOutcome::NotHeld);
        }
        let steps_before_command =
            steps_before_command.assured("the loop above took the command before it ended");
        // The unit can take steps between the command's place in line and the count read after it,
        // so the difference saturates: such a count only understates how many steps went before.
        let steps_counted = steps_before_command.saturating_sub(steps_before_place);
        assert!(
            steps_counted <= STEPS_COUNTED_BEFORE_COMMAND,
            "{steps_counted} claimants' steps went before a command that waited"
        );
    });
}

#[test]
fn shuttle_a_read_of_the_claimant_then_the_holder_answers_a_moving_key_once_or_is_refused() {
    check_interleavings(|| a_read_racing_a_claim(true));
}

#[test]
fn shuttle_a_read_of_the_holder_then_the_claimant_answers_a_moving_key_once_or_is_refused() {
    check_interleavings(|| a_read_racing_a_claim(false));
}

#[test]
fn shuttle_a_units_command_waits_behind_two_claimants_at_most() {
    check_interleavings(a_command_waiting_behind_two_claimants_at_most);
}
