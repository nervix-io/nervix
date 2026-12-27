//! What waits in a processor unit while a WASM state reset covers it.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of the order, the bound and the end of the input and the claim reports
//!   that wait for a reset, and of the keys a reset covers at each of its steps.
//! - **Depends on.** The production backlog, the runtime's entity gates and its test fixtures.
//! - **Must not know.** How a reset replaces a guest, or how the unit's loop dispatches input.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use futures_util::FutureExt as _;
use nervix_interconnect::EntityGatePurpose;
use nervix_models::{
    CommandExecutionReference, CoordinationIdentity, EntityGateTargets, ModelKind, NodeRef,
    ParseAsType, RelayName, WasmStateReset, WasmStateResetReason,
};

use super::*;
use crate::{
    runtime::{
        entity_gate::EntityGateLease, partition_claims::ReadCatalog,
        processor_unit_steps::StepReach,
    },
    runtime_ack::{AckCompletion, AckOutcome, AckProgress, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

#[path = "reset_backlog_properties.rs"]
mod properties;

const EVERY_KEY: WasmStateResetScope = WasmStateResetScope::AllBranches;

fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).expect("the fixture key has one field")
}

fn only(key: &BranchKey) -> WasmStateResetScope {
    WasmStateResetScope::Branch(key.fingerprint())
}

/// The cover while the unit's preparation of a reset of `scope` runs.
fn preparing(scope: WasmStateResetScope) -> ResetCover {
    ResetCover {
        preparing: Some(scope),
        ..ResetCover::default()
    }
}

/// The cover once the unit prepared a reset of `scope`, before it commits it.
fn prepared(scope: WasmStateResetScope) -> ResetCover {
    ResetCover {
        prepared: Some(scope),
        fenced: Some(scope),
        ..ResetCover::default()
    }
}

/// The cover once the unit committed a reset of `scope`, before the reset is ready.
fn committed(scope: WasmStateResetScope) -> ResetCover {
    ResetCover {
        fenced: Some(scope),
        ..ResetCover::default()
    }
}

/// The unit of a WASM processor that reads one relay, and what waits in it for a reset.
struct CoveredUnit {
    runtime: Runtime,
    domain: DomainName,
    unit: DomainNodeUnitRef,
    backlog: ResetBacklog,
}

impl CoveredUnit {
    /// The unit, whose relay keeps `capacity` batches for it.
    fn reading(capacity: usize) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        runtime.inner.relay_boundary_fanouts.insert(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, Self::relay()),
            RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(capacity)),
        );
        let processor = NodeRef::new(
            ModelKind::WasmProcessor,
            named::<ModelName>("counting_guest"),
        );
        Self {
            unit: DomainNodeUnitRef::new(processor.in_domain(&domain), Unit::SINGLE),
            runtime,
            domain,
            backlog: ResetBacklog::default(),
        }
    }

    fn relay() -> RelayName {
        named("orders")
    }

    /// One row of `key` that holds `value`, as the unit takes it, and how it is answered.
    fn answered_row(&self, key: &BranchKey, value: i64) -> (ProcessorBranchInput, AckCompletion) {
        let (acks, answer) = AckSet::root();
        let batch = RelayRecordBatch::single(
            test_schema(&[("value", ParseAsType::I64)]),
            Some(key.clone()),
            test_runtime_row([("value".to_string(), RuntimeValue::I64(value))]),
            acks,
        )
        .expect("one test row forms a relay batch");
        let counters = self
            .runtime
            .node_quiesce_counters(&self.domain, self.unit.entity.node.clone());
        let input = ProcessorBranchInput {
            relay: Self::relay(),
            batch,
            work: NodeQuiesceWorkGuard::begin(counters),
        };
        (input, answer)
    }

    fn row(&self, key: &BranchKey, value: i64) -> ProcessorBranchInput {
        let (input, _answer) = self.answered_row(key, value);
        input
    }

    /// Hands the unit a row of `key` that holds `value` during `cover`, and returns whether it runs.
    fn takes(&mut self, cover: ResetCover, key: &BranchKey, value: i64) -> bool {
        let row = self.row(key, value);
        self.backlog.pass(cover, row).is_some()
    }

    /// The values of the rows that are due, in the order the unit takes them.
    fn due(&mut self) -> Vec<i64> {
        let mut due = Vec::new();
        while let Some(input) = self.backlog.next_input() {
            due.push(value_of(&input));
        }
        due
    }

    /// Closes the unit's relay for a reset of `scope`.
    async fn close_for(&self, scope: WasmStateResetScope) -> nervix_models::GateOperation {
        let gate = nervix_models::GateOperation::Coordination(CoordinationIdentity::new(
            named("node-1"),
            1,
            1,
        ));
        self.runtime
            .engage_entity_gate_operation(
                &gate,
                &self.domain,
                &[Self::relay()],
                &EntityGateTargets::Entities(vec![self.unit.entity.node.clone()]),
                EntityGatePurpose::WasmStateReset(scope),
                EntityGateLease {
                    deadline: Instant::now() + Duration::from_secs(30),
                    reason: "a reset of the counting guest",
                },
            )
            .await
            .expect("the reset holds the processor's gate");
        gate
    }

    /// Looks for the gate of a reset of `scope`, as the unit's loop does.
    fn look_for_gate(&mut self, scope: WasmStateResetScope) -> VecDeque<ProcessorBranchInput> {
        match self.runtime.wasm_state_reset_gate(&self.unit, scope) {
            Some(gate) => {
                self.backlog.found_gate(gate);
                VecDeque::new()
            }
            None => self.backlog.stop_waiting(),
        }
    }
}

fn value_of(input: &ProcessorBranchInput) -> i64 {
    let value = input
        .batch
        .batch
        .value(0, "value")
        .expect("the test row has a value");
    let Some(RuntimeValue::I64(value)) = value else {
        panic!("the test row holds an I64, found {value:?}");
    };
    value
}

fn values(inputs: VecDeque<ProcessorBranchInput>) -> Vec<i64> {
    inputs.iter().map(value_of).collect()
}

fn recorded(key: &BranchKey) -> ClaimProgress {
    ClaimProgress::Recorded {
        key: key.clone(),
        since: 1,
        copies: crate::runtime::partition_claims::LocatedKey::only_in(Unit::partition(1)),
    }
}

/// Input of a covered key waits from the start of the preparation until the reset is ready. It then
/// runs in the order the unit took it, ahead of the input that leaves the relay after it.
#[nervix_primitives::test]
async fn input_that_waited_for_a_reset_runs_in_order_ahead_of_later_input() {
    let mut unit = CoveredUnit::reading(4);
    let alpha = tenant("alpha");
    let steps = [
        preparing(EVERY_KEY),
        prepared(EVERY_KEY),
        committed(EVERY_KEY),
    ];
    for (cover, value) in steps.into_iter().zip(1..) {
        unit.backlog.follow(cover);
        assert!(
            !unit.takes(cover, &alpha, value),
            "input of a covered key waits during {cover:?}"
        );
        assert!(!unit.backlog.input_is_due());
    }

    unit.backlog.follow(ResetCover::default());

    let later = unit.row(&alpha, 4);
    assert!(
        unit.backlog.line_up(later).is_none(),
        "later input runs after what waited"
    );
    assert!(
        unit.backlog.pauses_input(),
        "the relays keep their input until everything that waited ran"
    );
    assert_eq!(unit.due(), [1, 2, 3, 4]);
    assert!(!unit.backlog.pauses_input());
    let next = unit.row(&alpha, 5);
    assert!(
        unit.backlog.line_up(next).is_some(),
        "input runs as it comes once nothing is left of what waited"
    );
}

/// The unit takes what waited one row at a time, so the next reset can begin before it took all of
/// it. The rows the next reset keeps are older than the rest, and stay ahead of it.
#[nervix_primitives::test]
async fn a_reset_that_covers_part_of_the_due_input_keeps_its_order() {
    let mut unit = CoveredUnit::reading(4);
    let alpha = tenant("alpha");
    let cover = committed(EVERY_KEY);
    unit.backlog.follow(cover);
    for value in 1..=4 {
        assert!(!unit.takes(cover, &alpha, value));
    }
    unit.backlog.follow(ResetCover::default());
    let first = unit
        .backlog
        .next_input()
        .expect("the oldest row is due first");
    assert_eq!(value_of(&first), 1);

    let next_reset = preparing(EVERY_KEY);
    unit.backlog.follow(next_reset);
    for _ in 0..2 {
        let due = unit
            .backlog
            .next_input()
            .expect("the unit goes on taking what is due");
        assert!(
            unit.backlog.pass(next_reset, due).is_none(),
            "the next reset covers the row"
        );
    }
    unit.backlog.follow(ResetCover::default());

    assert_eq!(unit.due(), [2, 3, 4]);
}

/// A claim releases the rows that reached the unit before the reset did. They wait ahead of the
/// key's rows that reached the unit since, and the rows of keys the reset leaves alone run on.
#[nervix_primitives::test]
async fn released_input_waits_ahead_of_input_that_arrived_during_the_reset() {
    let mut unit = CoveredUnit::reading(4);
    let [alpha, beta] = ["alpha", "beta"].map(tenant);
    let cover = committed(only(&alpha));
    unit.backlog.follow(cover);
    assert!(!unit.takes(cover, &alpha, 30));

    let released = VecDeque::from([
        unit.row(&alpha, 10),
        unit.row(&beta, 1),
        unit.row(&alpha, 20),
        unit.row(&beta, 2),
    ]);
    let passed = unit.backlog.pass_released(cover, released);

    assert_eq!(values(passed), [1, 2], "beta's rows run in their order");
    unit.backlog.follow(ResetCover::default());
    assert_eq!(unit.due(), [10, 20, 30]);
    let released = VecDeque::from([unit.row(&alpha, 40), unit.row(&beta, 3)]);
    let passed = unit.backlog.pass_released(ResetCover::default(), released);
    assert_eq!(values(passed), [40, 3], "no reset covers a key any more");
}

/// A reset of one key leaves the unit's other keys running at each of its steps.
#[nervix_primitives::test]
async fn a_reset_of_one_key_lets_its_siblings_run() {
    let mut unit = CoveredUnit::reading(4);
    let [alpha, beta] = ["alpha", "beta"].map(tenant);
    for cover in [preparing, prepared, committed].map(|cover| cover(only(&alpha))) {
        unit.backlog.follow(cover);
        assert!(
            !unit.takes(cover, &alpha, 1),
            "alpha waits during {cover:?}"
        );
        assert!(unit.takes(cover, &beta, 2), "beta runs during {cover:?}");
    }
}

/// As much input waits in the unit as the closed relay had room for, and the siblings of a covered
/// key run until then. Before the unit knows the gate, one waiting row already holds the relay back.
#[nervix_primitives::test]
async fn the_unit_keeps_as_much_waiting_input_as_its_closed_relays_kept() {
    let mut unit = CoveredUnit::reading(3);
    let alpha = tenant("alpha");
    let cover = prepared(EVERY_KEY);
    let gate = unit.close_for(EVERY_KEY).await;
    unit.backlog.follow(cover);
    assert!(unit.backlog.watches_gate(cover));
    assert!(!unit.takes(cover, &alpha, 1));
    assert!(unit.backlog.pauses_input(), "the gate's bound is not known");

    let refused = unit.look_for_gate(EVERY_KEY);

    assert!(refused.is_empty(), "the reset goes on, so its input waits");
    assert!(!unit.backlog.pauses_input());
    assert!(!unit.takes(cover, &alpha, 2));
    assert!(!unit.backlog.pauses_input());
    assert!(!unit.takes(cover, &alpha, 3));
    assert!(
        unit.backlog.pauses_input(),
        "as much waits as the relay keeps for the unit"
    );
    assert!(
        unit.backlog.until_gate_opens().now_or_never().is_none(),
        "the unit looks again only once the gate opened"
    );

    unit.runtime
        .release_entity_gate_operation(&gate, &unit.domain)
        .await
        .expect("the reset releases its gate");
    unit.backlog.until_gate_opens().await;
}

/// Once its gate opened before the reset was ready, nobody goes on with the reset. Its input is
/// refused instead of filling the relays, which the same request has to close again, and the
/// sibling keys run. The same request asked for again keeps the input waiting once more.
#[nervix_primitives::test]
async fn input_is_refused_only_while_nobody_goes_on_with_the_reset() {
    let mut unit = CoveredUnit::reading(4);
    let [alpha, beta] = ["alpha", "beta"].map(tenant);
    let scope = only(&alpha);
    let cover = committed(scope);
    unit.backlog.follow(cover);
    assert!(!unit.takes(cover, &alpha, 1));

    let stranded = unit.look_for_gate(scope);

    assert_eq!(values(stranded), [1], "the unit hands back what waited");
    assert!(
        !unit.backlog.watches_gate(cover),
        "a gate that opened is not looked for again before the reset is asked for again"
    );
    let (row, mut answer) = unit.answered_row(&alpha, 2);
    assert!(unit.backlog.pass(cover, row).is_none());
    let Some(AckProgress::Complete(AckOutcome::NoAck(reason))) =
        answer.wait_for_progress().now_or_never()
    else {
        panic!("a row nobody goes on with is refused at once");
    };
    assert_eq!(reason, RESET_STOPPED);
    assert!(unit.takes(cover, &beta, 3));
    assert!(!unit.backlog.pauses_input());

    unit.backlog.reset_arrived();

    let gate = unit.close_for(scope).await;
    assert!(unit.backlog.watches_gate(cover));
    assert!(unit.look_for_gate(scope).is_empty());
    assert!(!unit.takes(cover, &alpha, 4));
    unit.runtime
        .release_entity_gate_operation(&gate, &unit.domain)
        .await
        .expect("the reset releases its gate");
    unit.backlog.follow(ResetCover::default());
    assert_eq!(unit.due(), [4]);
}

/// Claim reports wait only while the unit replaces its guests: once the unit committed the reset it
/// takes claimed keys in again, under the new generation, though their input still waits.
#[nervix_primitives::test]
async fn claim_reports_go_on_once_the_unit_committed_the_reset() {
    let mut unit = CoveredUnit::reading(4);
    let [alpha, beta] = ["alpha", "beta"].map(tenant);
    assert!(!ResetCover::default().holds_claim(&recorded(&alpha)));
    for cover in [preparing(only(&alpha)), prepared(only(&alpha))] {
        assert!(cover.holds_claim(&recorded(&alpha)));
        assert!(!cover.holds_claim(&recorded(&beta)));
        assert!(
            !cover.holds_claim(&ClaimProgress::CatalogRead(Ok(ReadCatalog::default()))),
            "a catalog brings no key in"
        );
    }
    assert!(!committed(only(&alpha)).holds_claim(&recorded(&alpha)));

    assert!(unit.backlog.follow(preparing(EVERY_KEY)));
    unit.backlog.keep_claim(recorded(&alpha));
    assert!(!unit.backlog.follow(prepared(EVERY_KEY)));
    unit.backlog.keep_claim(recorded(&beta));
    assert!(!unit.backlog.claim_is_due());

    assert!(unit.backlog.follow(committed(EVERY_KEY)));

    for expected in [&alpha, &beta] {
        let claim = unit.backlog.next_claim().expect("both reports are due");
        assert_eq!(claim.key(), Some(expected));
    }
    assert!(!unit.backlog.claim_is_due());
}

/// What the unit's loop reads of a reset: the step that prepares it, the preparation until its
/// commit, and the fence until the reset is ready.
#[nervix_primitives::test]
async fn the_cover_follows_the_reset_from_its_preparation_until_it_is_ready() {
    let request = CommandExecutionReference::parse("reset-alpha").expect("the reference is valid");
    let publishing =
        WasmStateReset::publishing(request.clone(), EVERY_KEY, WasmStateResetReason::Operator);
    let mut steps = UnitSteps::new();
    assert_eq!(
        ResetCover::of(&steps, None, None),
        ResetCover::default(),
        "no reset covers the unit"
    );
    steps.start_unit_step(StepReach::Reset(EVERY_KEY), std::future::pending());
    assert_eq!(ResetCover::of(&steps, None, None), preparing(EVERY_KEY));
    let steps = UnitSteps::new();
    let mut preparation = PreparedWasmStateReset {
        request,
        scope: EVERY_KEY,
        published: false,
        unstarted: VecDeque::new(),
        committed: false,
    };
    assert_eq!(
        ResetCover::of(&steps, Some(&preparation), Some(&publishing)),
        prepared(EVERY_KEY)
    );
    preparation.committed = true;
    assert_eq!(
        ResetCover::of(&steps, Some(&preparation), Some(&publishing)),
        committed(EVERY_KEY)
    );
    assert_eq!(
        ResetCover::of(&steps, None, Some(&publishing)),
        committed(EVERY_KEY),
        "a unit that started during the publication has only the fence"
    );
}
