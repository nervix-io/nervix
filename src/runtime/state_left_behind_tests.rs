//! Rows that would end in state a swap leaves behind, at the parts that would confirm them.
//!
//! Layer: test harness.
//! - **Owns.** Tests that a window, or the relay in front of a `DETACHED` one, sends such a row
//!   back to its source from the start of the swap on, and takes rows again once a swap has failed.
//! - **Depends on.** The production swap, the registry's rule for the units that confirm such rows,
//!   the swap fault injection and the runtime's test fixtures.
//! - **Must not know.** Control-plane orchestration, or what a window computes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::{AckMode, OwnershipStateRecoveryOutcome, OwnershipTransition, ScheduledDomain};
use nervix_primitives::time::timeout;

use super::*;
use crate::{
    runtime::test_fixtures::running_domain::{node_running, relay_services, swap_running_domain},
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for what has to happen. Only a hang takes this long.
const PATIENCE: Duration = Duration::from_secs(120);

/// What another node takes over in a forced recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TakenOver {
    TheWindow,
    TheWindowAndItsRelay,
}

impl TakenOver {
    fn names(self) -> &'static [&'static str] {
        match self {
            Self::TheWindow => &["counts"],
            Self::TheWindowAndItsRelay => &["counts", "incoming"],
        }
    }
}

fn cluster_node(name: &str) -> ClusterNodeName {
    named(name)
}

/// The window `counts`, which reads the relay `incoming` on the same node and keeps its rows until
/// it has far more of them than any test sends. The units named in `taken_over` run on node-2,
/// which went on from an earlier copy of their state, and every other one runs on node-1.
fn schedule(domain: &DomainName, mode: AckMode, taken_over: &[&str]) -> ScheduledDomain {
    let mode = match mode {
        AckMode::Attached => "ATTACHED",
        AckMode::Detached => "DETACHED",
    };
    let window = format!(
        "CREATE WINDOW PROCESSOR counts FROM incoming {mode} WIDTH 100 MESSAGES STEP 100 MESSAGES \
         MAX STATE SIZE 1MiB UNPARAMETRIZED TO totals SET seq = COUNT(input.seq)"
    );
    // The schema comes before the relays, and no node owns it.
    let mut nodes = test_event_relays(&["incoming", "totals"]);
    let mut placed = nodes.split_off(1);
    placed.extend(scheduled_statements(&[&window]));
    let (first_owner, next_owner) = (cluster_node("node-1"), cluster_node("node-2"));
    for node in placed {
        if !taken_over.contains(&node.identity().identifier.as_str()) {
            nodes.push(node.placed_on(Some(first_owner.clone()), vec![first_owner.clone()]));
            continue;
        }
        let mut node = node.placed_on(Some(next_owner.clone()), vec![next_owner.clone()]);
        for unit in node.placement.units.values_mut() {
            unit.ownership_transition = Some(OwnershipTransition {
                id: "taken-from-a-live-node".into(),
                source: first_owner.clone(),
                destination: next_owner.clone(),
                state_recovery: OwnershipStateRecoveryOutcome::Unverified,
                resets: Vec::new(),
            });
        }
        nodes.push(node);
    }
    ScheduledDomain::new(domain.clone(), nodes, Vec::new())
}

/// The window and its relay running on node-1.
struct RunningWindow {
    runtime: Runtime,
    domain: DomainName,
    mode: AckMode,
}

impl RunningWindow {
    async fn start(mode: AckMode) -> Self {
        let domain = domain("default");
        let runtime = node_running("node-1", &domain, schedule(&domain, mode, &[])).await;
        Self {
            runtime,
            domain,
            mode,
        }
    }

    /// Hands the row `seq` to the owner of `incoming`, and answers with what its source waits for.
    async fn send(&self, seq: i64) -> AckCompletion {
        let schema = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the test domain keeps its execution installed")
            .relay_schemas
            .get(&named::<RelayName>("incoming"))
            .assured("the fixture declares the relay")
            .clone();
        let (source, answer) = AckSet::root();
        let batch = RelayRecordBatch::single(
            schema,
            None,
            test_runtime_row([("seq".to_string(), RuntimeValue::I64(seq))]),
            source.clone(),
        )
        .assured("the row matches the schema of the relay");
        let taken = relay_services(&self.runtime, &self.domain, "incoming")
            .enqueue_owner_batch(&batch, Unit::SINGLE)
            .await;
        assert!(
            taken.is_ok(),
            "the owner of a running relay takes every row"
        );
        source.ack_success();
        answer
    }

    /// Whether the row `seq` is confirmed, and not sent back to its source.
    async fn confirms(&self, seq: i64) -> bool {
        is_confirmed(self.send(seq).await).await
    }

    /// Applies the change with which the cluster has taken `taken_over` from this node.
    async fn give_up(&self, taken_over: TakenOver) -> error_stack::Result<(), RuntimeError> {
        let installed = schedule(&self.domain, self.mode, &[]);
        let desired = schedule(&self.domain, self.mode, taken_over.names());
        let swapped = swap_running_domain(&self.runtime, &self.domain, &installed, &desired);
        timeout(PATIENCE, swapped)
            .await
            .expect("a swap never waits for what it holds back itself")
    }
}

async fn is_confirmed(answer: AckCompletion) -> bool {
    let answer = timeout(PATIENCE, answer.wait())
        .await
        .expect("each row is answered as it enters the window or leaves the relay");
    match answer {
        AckOutcome::Ack => true,
        AckOutcome::NoAck(reason) => {
            assert!(
                reason.contains("another node has gone on from an earlier copy"),
                "nothing else refuses the row: {reason}"
            );
            false
        }
    }
}

#[rstest::rstest]
#[nervix_primitives::test]
async fn rows_are_sent_back_while_the_state_they_end_in_is_left_behind(
    #[values(AckMode::Attached, AckMode::Detached)] mode: AckMode,
) {
    let window = RunningWindow::start(mode).await;
    let counts = NodeUnitRef::new(
        NodeRef::new(ModelKind::WindowProcessor, named::<ModelName>("counts")),
        Unit::SINGLE,
    );
    let state = StateLeftBehind::between(
        &schedule(&window.domain, mode, &[]),
        &schedule(&window.domain, mode, TakenOver::TheWindow.names()),
        &[counts],
    );
    assert!(window.confirms(1).await);
    let told = window
        .runtime
        .tell_of_state_left_behind(&window.domain, &state);
    assert!(!window.confirms(2).await);
    drop(told);
    assert!(window.confirms(3).await);
}

/// Node-2 took over while node-1 could not be reached. As node-1 hears of it, a row is still in the
/// relay in front of the window. It goes on to the window, whose count nobody continues, so its
/// source has to send it again.
#[rstest::rstest]
#[nervix_primitives::test]
async fn a_row_on_its_way_into_state_left_behind_goes_back_to_its_source(
    #[values(AckMode::Attached, AckMode::Detached)] mode: AckMode,
) {
    let window = RunningWindow::start(mode).await;
    assert!(window.confirms(1).await);
    let on_its_way = window.send(2).await;
    assert_eq!(
        relay_services(&window.runtime, &window.domain, "incoming")
            .fanout
            .owner_buffer_len(Unit::SINGLE),
        Some((1, 2)),
        "the row is still in the relay as the swap begins"
    );
    window
        .give_up(TakenOver::TheWindowAndItsRelay)
        .await
        .expect("nothing fails the swap");
    assert!(!is_confirmed(on_its_way).await);
}

/// The domain runs on here until the next try, and confirms rows meanwhile as it did before.
#[rstest::rstest]
#[nervix_primitives::test]
async fn a_swap_that_fails_has_the_parts_here_take_rows_again(
    #[values(AckMode::Attached, AckMode::Detached)] mode: AckMode,
    #[values(TakenOver::TheWindow, TakenOver::TheWindowAndItsRelay)] taken_over: TakenOver,
) {
    let window = RunningWindow::start(mode).await;
    let faults = &window.runtime.inner.fault_injection;
    let local_node = cluster_node("node-1");
    faults.fail_entity_swaps_while_replacing_on(
        &local_node,
        &window.domain,
        NodeRef::new(ModelKind::WindowProcessor, named::<ModelName>("counts")),
    );
    let error = window
        .give_up(taken_over)
        .await
        .expect_err("the armed window fails the swap");
    assert!(
        format!("{error:#}").ends_with("injected entity-level schedule apply failure"),
        "nothing else fails the swap: {error:#}"
    );
    faults.clear_entity_swap_failures_on(&local_node, &window.domain);
    assert!(window.confirms(1).await);
}
