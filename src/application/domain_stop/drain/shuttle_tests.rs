//! A stop's rounds over two nodes while the domain's last record and its acknowledgement cross
//! between them, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that a stop's drain rests only once the source of a record the domain
//!   delivered confirmed it, wherever the rounds fall against the record's way to the node that
//!   delivers it, the retry that delivers it late and the acknowledgement's way back.
//! - **Depends on.** The rest rule, the node's side of the drain's steps, the runtime's stopping
//!   view with the roots and work it reads, the interconnect's queue of received envelopes, and
//!   the model harness's Shuttle runner.
//! - **Must not know.** How the drain exchange carries the questions, the stop's record, or what a
//!   source tells its transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use meticulous::ResultExt as _;
use nervix_interconnect::{
    Envelope, IncomingEnvelopes, IncomingQueue,
    domain_stop::{StopDrainStatus, StopDrainStep},
};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, DomainName, ModelKind, ModelName,
    NodeRef, RemoteAckOutcome, RemoteAckRegistration,
};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        watch,
    },
    task,
};
use shuttle::rand::{Rng as _, thread_rng};

use super::{super::interconnect::take_drain_step, rested};
use crate::{
    runtime::{RowHolder, Runtime, ShuttleStoppingEmitter, picked},
    runtime_ack::{AckCompletion, AckOutcome, AckProgress, AckSet},
};

const RANDOM_ITERATIONS: usize = 1_000;
const PCT_ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

const CHECK_TASK_JOINS: &str =
    "a check task that panics fails the execution before its join returns";

/// The envelopes a node's queue holds before its application takes them.
const PLACES: usize = 2;

/// The turns a slow party lets everyone else take first: more than a stop needs for a round.
const LINGERING_TURNS: usize = 64;

/// Where the domain's last record is as the stop begins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LastRecord {
    /// In hand on the node of its source, about to cross to the node that delivers it. The stop
    /// waits for it.
    Crossing,
    /// On the node that delivers it, held for a retry, which may deliver it at any turn. The stop
    /// does not wait for it.
    Retried,
}

impl LastRecord {
    const ALL: [Self; 2] = [Self::Crossing, Self::Retried];
}

/// Who takes long while the stop asks its rounds.
///
/// A stop that overlooks an acknowledgement rests only when a whole round passes while the
/// acknowledgement stays where it is. A schedule that gives every task its turns hardly ever leaves
/// one of them standing for that long, so each schedule picks the one that stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Slow {
    /// Nobody, so the schedule alone decides.
    Nobody,
    /// The watch of the forwarded row, before it sends the outcome.
    Sender,
    /// The application of the source's node, before it takes the outcome from the queue.
    Queue,
    /// The application of the source's node, before it applies the outcome it took.
    Application,
    /// The source, before its transport confirms the record.
    Source,
    /// The settling question, on its way to the node that delivers.
    SettlingQuestion,
}

impl Slow {
    const ALL: [Self; 6] = [
        Self::Nobody,
        Self::Sender,
        Self::Queue,
        Self::Application,
        Self::Source,
        Self::SettlingQuestion,
    ];

    /// The turns everyone else takes before `party` goes on.
    fn turns_before(self, party: Self) -> usize {
        if self == party { LINGERING_TURNS } else { 0 }
    }
}

/// Lets everyone else take `turns` turns.
async fn linger(turns: usize) {
    for _ in 0..turns {
        task::consume_budget().await;
        task::yield_now().await;
    }
}

/// One node that runs a part of the stopping domain: its runtime, and the queue in which what its
/// peers sent waits for its application.
#[derive(Clone)]
struct StoppingNode {
    name: ClusterNodeName,
    runtime: Runtime,
    received: IncomingQueue,
    /// The turns the settling question takes to reach this node.
    settling_turns: usize,
}

impl StoppingNode {
    fn start(name: &str, settling_turns: usize) -> (Self, IncomingEnvelopes) {
        let (received, envelopes) = IncomingQueue::detached(PLACES);
        let node = Self {
            name: ClusterNodeName::parse(name).assured("the check's node names are valid"),
            runtime: Runtime::default(),
            received,
            settling_turns,
        };
        (node, envelopes)
    }

    /// Takes `step` as the node does once the leader's question reached it.
    async fn take(
        &self,
        domain: &DomainName,
        step: StopDrainStep,
        progress: impl FnMut(StopDrainStatus),
    ) -> StopDrainStatus {
        if step == StopDrainStep::Settle {
            linger(self.settling_turns).await;
        }
        let applied = self.received.wait_until_applied();
        take_drain_step(&self.runtime, applied, domain, 1, step, progress).await
    }
}

fn holder(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(
        kind,
        ModelName::parse(name).assured("the check's graph node names are valid"),
    )
}

/// Waits until the root behind `completion` resolved, which this domain only does by success.
async fn outcome(completion: &mut AckCompletion) {
    loop {
        task::consume_budget().await;
        if let AckProgress::Complete(outcome) = completion.wait_for_progress().await {
            assert_eq!(outcome, AckOutcome::Ack);
            return;
        }
    }
}

/// The ingestor that read the record: it learns the outcome, has its transport confirm it, and only
/// then lets go of the root.
async fn confirm_position(mut read: AckCompletion, confirmed: Arc<AtomicBool>, slow: Slow) {
    outcome(&mut read).await;
    linger(slow.turns_before(Slow::Source)).await;
    task::yield_now().await;
    confirmed.store(true, Ordering::SeqCst);
    drop(read);
}

/// The watch of a row that `source` forwarded: it sends the row's outcome back, and lets go of the
/// row's root once `source` has it.
async fn report_outcome(
    mut forwarded: AckCompletion,
    from: ClusterNodeName,
    source: StoppingNode,
    slow: Slow,
) {
    outcome(&mut forwarded).await;
    linger(slow.turns_before(Slow::Sender)).await;
    let registration = RemoteAckRegistration {
        ack_id: 1,
        registrar: ClusterNodeIdentity::new(source.name.clone(), ClusterNodeIncarnation::new(1)),
    };
    source
        .received
        .receive(
            from,
            Envelope::Ack(registration.resolution(RemoteAckOutcome::Ack)),
        )
        .await
        .assured("the source's application holds its queue until the check ends");
    drop(forwarded);
}

/// The application of the node that forwarded the record: it applies each acknowledgement after it
/// took it from the queue.
async fn apply_outcomes(mut envelopes: IncomingEnvelopes, forwarded: AckSet, slow: Slow) {
    loop {
        task::consume_budget().await;
        linger(slow.turns_before(Slow::Queue)).await;
        if envelopes.recv().await.is_none() {
            return;
        }
        linger(slow.turns_before(Slow::Application)).await;
        task::yield_now().await;
        forwarded.ack_success();
    }
}

/// The application of the node that delivers the record. Its peers send it nothing, so all it
/// reaches are the marks that the settling questions leave in its queue.
async fn apply_nothing(mut envelopes: IncomingEnvelopes) {
    assert!(
        envelopes.recv().await.is_none(),
        "no peer sends the delivering node an envelope"
    );
}

/// The retry of a record that `delivering` holds. Like `EmitterTaskLoop::run`, this single task
/// handles confirming force-flush generations and checks the domain clock's `emitters_rest()` mark
/// before starting a retry attempt: once confirmation rests emitters, it starts no further attempt
/// and leaves the record held for teardown to cut.
async fn retry(
    publishing: RowHolder,
    held: AckSet,
    mut stopping_emitter: ShuttleStoppingEmitter,
    delivered: Arc<AtomicBool>,
) {
    let turns = thread_rng().gen_range(0..LINGERING_TURNS);
    let mut retry_due = std::pin::pin!(linger(turns));
    let mut tried = false;
    loop {
        task::consume_budget().await;
        nervix_primitives::select! {
            () = &mut retry_due, if !tried => {
                tried = true;
                if !stopping_emitter.emitters_rest() {
                    let row = publishing.take_up(held.clone());
                    task::yield_now().await;
                    delivered.store(true, Ordering::SeqCst);
                    row.finish();
                }
            }
            alive = stopping_emitter.handle_next_flush() => {
                if !alive {
                    return;
                }
            }
        }
    }
}

/// Ends `running` in its order and waits until each of its tasks is gone. The check ends the
/// execution, and a task that it caught in the middle of an update would keep that update's lock
/// from the others as they are dropped.
async fn end(running: Vec<task::JoinHandle<()>>) {
    for party in &running {
        party.abort();
    }
    for party in running {
        match party.await {
            Ok(()) | Err(task::Cancelled) => {}
        }
    }
}

/// Holds the standing question on every node until the newest view of each is quiet, and leaves the
/// questions it withdrew among `running`.
async fn release(
    nodes: &[StoppingNode],
    domain: &DomainName,
    running: &mut Vec<task::JoinHandle<()>>,
) {
    let (announced, mut views) = watch::channel(BTreeMap::new());
    let announced = Arc::new(announced);
    let mut questions = Vec::with_capacity(nodes.len());
    for node in nodes {
        let node = node.clone();
        let domain = domain.clone();
        let announced = announced.clone();
        questions.push(task::spawn(async move {
            node.take(&domain, StopDrainStep::Release, |view| {
                announced.send_modify(|views| {
                    views.insert(node.name.clone(), view);
                });
            })
            .await;
        }));
    }
    loop {
        task::consume_budget().await;
        let quiet = {
            let views = views.borrow_and_update();
            views.len() == nodes.len() && views.values().all(|view| !view.moving())
        };
        if quiet {
            break;
        }
        views
            .changed()
            .await
            .assured("this step holds an announcing sender until it ends");
    }
    drop(announced);
    for question in questions {
        question.abort();
        running.push(question);
    }
}

/// Asks every node `step` at once and collects their views, or nothing when one still moves.
async fn answered(
    nodes: &[StoppingNode],
    domain: &DomainName,
    step: StopDrainStep,
) -> Option<BTreeMap<ClusterNodeName, StopDrainStatus>> {
    let mut asked = Vec::with_capacity(nodes.len());
    for node in nodes {
        let node = node.clone();
        let domain = domain.clone();
        asked.push(task::spawn(async move {
            let view = node.take(&domain, step, |_| {}).await;
            (node.name, view)
        }));
    }
    let mut views = BTreeMap::new();
    for question in asked {
        let (name, view) = question.await.assured(CHECK_TASK_JOINS);
        views.insert(name, view);
    }
    let quiet = views.values().all(|view| !view.moving());
    quiet.then_some(views)
}

/// Asks the rounds the leader asks until one rests, and leaves the questions it withdrew among
/// `running`.
async fn drain_until_rest(
    nodes: &[StoppingNode],
    domain: &DomainName,
    running: &mut Vec<task::JoinHandle<()>>,
) {
    loop {
        task::consume_budget().await;
        release(nodes, domain, running).await;
        let Some(confirming) = answered(nodes, domain, StopDrainStep::Confirm).await else {
            continue;
        };
        let Some(settled) = answered(nodes, domain, StopDrainStep::Settle).await else {
            continue;
        };
        if rested(&confirming, &settled) {
            return;
        }
    }
}

/// An ingestor on one node took a record in, and an emitter on another delivers it. The record
/// crosses to the emitter's node, or already waits there for a retry, and its acknowledgement
/// crosses back while the leader asks its rounds of both nodes. A round may meet the record on
/// either node, the acknowledgement on its way, in the queue of the source's node or half applied
/// there, and the source while it confirms. In every order the drain rests only after the source
/// confirmed the record, unless a retry still holds it: a stop that ended before would leave the
/// source to read a delivered record again.
fn a_stop_rests_only_once_the_source_of_a_delivered_record_confirmed_it() {
    shuttle::future::block_on(async {
        let slow = picked(&Slow::ALL);
        let last_record = picked(&LastRecord::ALL);
        let domain = DomainName::parse("stopping").assured("the check's domain name is valid");
        let (source, envelopes) = StoppingNode::start("node-a", 0);
        let (delivering, unsent) =
            StoppingNode::start("node-b", slow.turns_before(Slow::SettlingQuestion));
        let confirmed = Arc::new(AtomicBool::new(false));
        let retried = Arc::new(AtomicBool::new(false));

        let forwarding = RowHolder::install(
            &source.runtime,
            &domain,
            holder(ModelKind::Junction, "forward"),
        );
        let publishing = RowHolder::install(
            &delivering.runtime,
            &domain,
            holder(ModelKind::Emitter, "publish"),
        );

        let (row, read) = forwarding.take_row();
        // Whoever waits for an outcome comes before the party that holds the record, whose end drops
        // a record that a retry still held.
        let mut running = vec![
            task::spawn(confirm_position(read, confirmed.clone(), slow)),
            task::spawn(apply_outcomes(envelopes, row.acknowledgement(), slow)),
            task::spawn(apply_nothing(unsent)),
        ];
        let from = delivering.name.clone();
        let crossing = match last_record {
            LastRecord::Crossing => {
                let source = source.clone();
                Some(task::spawn(async move {
                    // The other node counts the row before this one lets go of it.
                    let (taken, forwarded) = publishing.take_row();
                    let reporting = task::spawn(report_outcome(forwarded, from, source, slow));
                    let delivered = task::spawn(async move { taken.finish() });
                    task::yield_now().await;
                    row.let_go();
                    delivered.await.assured(CHECK_TASK_JOINS);
                    reporting.await.assured(CHECK_TASK_JOINS);
                }))
            }
            LastRecord::Retried => {
                let (taken, forwarded) = publishing.take_row();
                let held = taken.acknowledgement();
                row.let_go();
                taken.let_go();
                running.push(task::spawn(report_outcome(
                    forwarded,
                    from,
                    source.clone(),
                    slow,
                )));
                let stopping_emitter = ShuttleStoppingEmitter::install(
                    &delivering.runtime,
                    &domain,
                    holder(ModelKind::Emitter, "publish"),
                );
                running.push(task::spawn(retry(
                    publishing,
                    held,
                    stopping_emitter,
                    retried.clone(),
                )));
                None
            }
        };

        drain_until_rest(&[source, delivering], &domain, &mut running).await;
        let confirmed = confirmed.load(Ordering::SeqCst);
        let delivered = match last_record {
            LastRecord::Crossing => true,
            LastRecord::Retried => retried.load(Ordering::SeqCst),
        };
        assert!(
            confirmed || !delivered,
            "a stop rested while the source of a record it delivered had yet to confirm it"
        );
        if let Some(crossing) = crossing {
            // The stop rested, so nothing keeps the record from the end of its way.
            crossing.await.assured(CHECK_TASK_JOINS);
        }
        end(running).await;
    });
}

#[test]
fn shuttle_a_stop_rests_only_once_the_source_of_a_delivered_record_confirmed_it() {
    check_random(
        a_stop_rests_only_once_the_source_of_a_delivered_record_confirmed_it,
        RANDOM_ITERATIONS,
    );
    check_pct(
        a_stop_rests_only_once_the_source_of_a_delivered_record_confirmed_it,
        PCT_ITERATIONS,
        PCT_DEPTH,
    );
}
