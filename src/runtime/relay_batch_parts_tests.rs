//! When the rows after the parts of a batch may go, by the answers those parts still wait for.
//!
//! Layer: test harness.
//! - **Owns.** Parts whose records a registry keeps, the order and the moments their rows are
//!   answered in, and how long the rows after them wait.
//! - **Depends on.** The production wait, the registry that keeps the records, and a paused clock.
//! - **Must not know.** Relays, gates, what a row carries, or how a part reaches its receivers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::{FutureExt as _, future::join};
use nervix_execution::{Executor, MemoryClass};
use nervix_primitives::time::{Instant, sleep};

use super::*;
use crate::runtime_ack::{AckCompletion, AckOutcome, AckSet};

/// What one delivery may take here.
const BOUND: Duration = Duration::from_secs(300);

/// How many rows each delivery of these tests carries.
const ROWS: usize = 4;

/// The node that sent the parts and keeps the records of their rows.
struct SendingNode {
    registry: Arc<RemoteDispatchRegistry>,
    executor: Executor,
}

/// The rows of one delivery whose receiver has not answered them yet.
struct UnansweredRows {
    registry: Arc<RemoteDispatchRegistry>,
    ids: Vec<u64>,
    /// The sources of the rows, which wait for their outcome.
    _sources: Vec<AckCompletion>,
}

impl SendingNode {
    fn new() -> Self {
        Self {
            registry: Arc::new(RemoteDispatchRegistry::new(8)),
            executor: Executor::default(),
        }
    }

    /// Sends [`ROWS`] rows of `part` to `receiver`.
    fn deliver(&self, part: &mut SentPart, receiver: &str) -> UnansweredRows {
        let receiver =
            ClusterNodeName::parse(receiver).expect("the fixture's receivers are node names");
        let (shares, sources): (Vec<_>, Vec<_>) = (0..ROWS).map(|_| AckSet::root()).unzip();
        let ids: Vec<_> = self
            .registry
            .register_acks(&self.executor, receiver.clone(), shares)
            .expect("the fixture's registry has room for the delivery")
            .into_iter()
            .flatten()
            .collect();
        let records = self
            .registry
            .records_return(ids[0])
            .expect("the delivery's records are out");
        part.add(&self.registry, &receiver, records);
        UnansweredRows {
            registry: self.registry.clone(),
            ids,
            _sources: sources,
        }
    }

    /// Sends a part to `node-2` alone, and adds it to `out`.
    fn send(&self, out: &mut PartsOut) -> UnansweredRows {
        let mut part = SentPart::default();
        let rows = self.deliver(&mut part, "node-2");
        out.add(part);
        rows
    }

    fn assert_holds_no_records(&self) {
        assert_eq!(self.executor.memory(MemoryClass::Relay).reserved_bytes, 0);
    }
}

impl UnansweredRows {
    /// The receiver answers one more of the rows.
    fn answer_one(&mut self) {
        let id = self.ids.pop().expect("a row is still to be answered");
        assert!(self.registry.resolve_ack(id, AckOutcome::Ack));
    }

    /// The receiver answers every row it has not answered yet.
    fn answer_the_rest(&mut self) {
        while !self.ids.is_empty() {
            self.answer_one();
        }
    }
}

/// Whether the rows after `out` may go now.
fn may_go_at_once(out: &mut PartsOut) -> bool {
    match out.until_next_may_go(BOUND).now_or_never() {
        Some(ended) => {
            ended.expect("no bound passes at once");
            true
        }
        None => false,
    }
}

/// The part after the first one goes at once, however few rows of the first are answered. The one
/// after that goes with the last answer to either of them, and so does every later one.
#[nervix_primitives::test(start_paused = true)]
async fn two_parts_are_out_at_once_and_the_next_goes_with_the_last_answer_to_either() {
    let node = SendingNode::new();
    let mut out = PartsOut::default();
    assert!(may_go_at_once(&mut out));
    let mut first = node.send(&mut out);
    assert!(may_go_at_once(&mut out));
    let mut second = node.send(&mut out);

    for _ in 1..ROWS {
        assert!(!may_go_at_once(&mut out));
        second.answer_one();
    }
    assert!(!may_go_at_once(&mut out));
    second.answer_one();
    assert!(may_go_at_once(&mut out));

    let mut third = node.send(&mut out);
    assert!(!may_go_at_once(&mut out));
    first.answer_the_rest();
    assert!(may_go_at_once(&mut out));

    let mut fourth = node.send(&mut out);
    assert!(!may_go_at_once(&mut out));
    third.answer_the_rest();
    fourth.answer_the_rest();
    assert!(may_go_at_once(&mut out));
    node.assert_holds_no_records();
}

/// A part that went to several receivers, or to one of them in several deliveries, is out until the
/// last row of each delivery was answered, in whatever order those end.
#[nervix_primitives::test(start_paused = true)]
async fn a_part_is_out_until_every_delivery_of_it_was_answered() {
    let node = SendingNode::new();
    let mut out = PartsOut::default();
    let mut part = SentPart::default();
    let mut deliveries = Vec::new();
    for receiver in ["node-2", "node-2", "node-3"] {
        deliveries.push(node.deliver(&mut part, receiver));
    }
    out.add(part);
    let mut last = node.send(&mut out);

    for answered in [1, 2, 0] {
        assert!(!may_go_at_once(&mut out));
        deliveries[answered].answer_the_rest();
    }
    assert!(may_go_at_once(&mut out));
    last.answer_the_rest();
    node.assert_holds_no_records();
}

/// A part whose rows nobody waits for, or of which nothing reached a receiver, keeps nothing back.
#[nervix_primitives::test(start_paused = true)]
async fn a_part_without_records_keeps_no_row_back() {
    let node = SendingNode::new();
    let mut out = PartsOut::default();
    let mut waiting = node.send(&mut out);
    for _ in 0..3 {
        out.add(SentPart::default());
        assert!(may_go_at_once(&mut out));
    }
    waiting.answer_the_rest();
    node.assert_holds_no_records();
}

/// The rows after the parts wait for many times what one delivery may take as long as a row of the
/// parts is answered within each of those times, whichever part and receiver that row belongs to.
#[nervix_primitives::test(start_paused = true)]
async fn rows_wait_for_as_long_as_rows_before_them_are_answered() {
    let node = SendingNode::new();
    let mut out = PartsOut::default();
    let mut first = node.send(&mut out);
    let mut part = SentPart::default();
    let mut second = node.deliver(&mut part, "node-2");
    let mut third = node.deliver(&mut part, "node-3");
    out.add(part);

    let started = Instant::now();
    let answering = async {
        for _ in 1..ROWS {
            nervix_primitives::task::consume_budget().await;
            for rows in [&mut first, &mut second, &mut third] {
                nervix_primitives::task::consume_budget().await;
                sleep(BOUND * 9 / 10).await;
                rows.answer_one();
            }
        }
        first.answer_one();
    };
    let ((), waited) = join(answering, out.until_next_may_go(BOUND)).await;
    waited.expect("a row was answered within every bound");
    assert!(started.elapsed() > 8 * BOUND);

    second.answer_the_rest();
    third.answer_the_rest();
    node.assert_holds_no_records();
}

/// Once what one delivery may take passed without an answer to any row of the parts, the rows after
/// them wait no longer. The failure names a receiver that left rows unanswered, and the bound.
#[nervix_primitives::test(start_paused = true)]
async fn rows_wait_no_longer_once_a_whole_bound_passed_without_an_answer() {
    let node = SendingNode::new();
    let mut out = PartsOut::default();
    let mut first = node.send(&mut out);
    let mut second = node.send(&mut out);

    let started = Instant::now();
    let last_answer = 5 * BOUND / 2;
    let answering = async {
        sleep(BOUND / 2).await;
        first.answer_one();
        sleep(BOUND).await;
        second.answer_one();
        sleep(BOUND).await;
        first.answer_one();
        assert_eq!(started.elapsed(), last_answer);
    };
    let ((), waited) = join(answering, out.until_next_may_go(BOUND)).await;
    let silent = started.elapsed() - last_answer;
    assert!(
        silent > BOUND && silent <= 2 * BOUND,
        "the wait ended {silent:?} after the last answer"
    );
    let unanswered = waited.expect_err("no row was answered any more");
    assert_eq!(
        *unanswered.current_context(),
        RemoteDispatchError::PartsUnanswered {
            target: ClusterNodeName::parse("node-2").expect("the receiver is a node name"),
            timeout: BOUND,
        }
    );

    first.answer_the_rest();
    second.answer_the_rest();
    node.assert_holds_no_records();
}
