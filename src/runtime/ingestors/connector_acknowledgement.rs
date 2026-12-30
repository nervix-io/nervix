//! The acknowledgement a broker ingestor's host returns for one acknowledged batch, and the work it
//! keeps outstanding until the ingestor has confirmed the batch on its transport.
//!
//! Layer: data plane.
//!
//! - **Owns.** The confirmed roots of one ingestor batch's payloads and the shares each payload's
//!   runs of messages take of its root, including the at-once resolved root of a payload the host
//!   consumed, waiting on them together, deciding the batch's outcome,
//!   and holding the batch's work outstanding for drains and ownership handoffs from the moment its
//!   last root resolves until the ingestor loop drops the acknowledgement.
//! - **Depends on.** The ACK tree's confirmed roots, the ingestor contract's batch acknowledgement
//!   and the stop the ingestor host watches.
//! - **Must not know.** A broker driver, connector configuration, the ingestor loop's retry policy,
//!   or how the batch's messages were dispatched.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::IngestorBatchAcknowledgementServices;

use super::*;

/// The confirmed roots of one acknowledged batch's payloads, which the batch's acknowledgement
/// waits on.
///
/// A dispatched payload's root resolves once the graph has acknowledged every message the payload
/// produced. A payload the host consumes without dispatching it, one its codec or its `RATE LIMIT`
/// refused, resolves its root once the ingestor's own error arms are done with it and what they
/// sent was accepted. It still takes a confirmed root, because the payload's position is settled
/// on the transport together with the batch's: a drain or an ownership handoff has to wait for
/// that settlement before another owner may read the payload's position again, exactly as it
/// waits for a dispatched payload's.
pub(super) struct BatchRoots<'t> {
    trackers: &'t IngestorAckRootTrackers,
    completions: Vec<AckCompletion>,
}

impl<'t> BatchRoots<'t> {
    /// The roots of a batch of `payloads` payloads, counted against `trackers`.
    pub(super) fn new(trackers: &'t IngestorAckRootTrackers, payloads: usize) -> Self {
        Self {
            trackers,
            completions: Vec::with_capacity(payloads),
        }
    }

    /// The root of a payload the host dispatches into the graph, which resolves it.
    pub(super) fn dispatched(&mut self) -> AckSet {
        let (root, completion) = self.trackers.confirmed_root();
        self.completions.push(completion);
        root
    }

    /// Resolves the root of a payload that ended without a message to wait for.
    pub(super) fn consumed(&mut self) {
        let (root, completion) = self.trackers.confirmed_root();
        root.ack_success();
        self.completions.push(completion);
    }

    /// The acknowledgement of the batch, which waits on every root these hold.
    pub(super) fn acknowledgement(
        self,
        shutdown: watch::Receiver<bool>,
        confirmation_delay: Option<Duration>,
    ) -> RuntimeBatchAcknowledgement {
        RuntimeBatchAcknowledgement::new(self.completions, shutdown, confirmation_delay)
    }
}

/// One root of a batch whose wait ended: how the wait ended and the completion that observed it.
struct SettledRoot {
    outcome: AckWaitOutcome,
    /// Keeps a root that resolved counted for drains and ownership handoffs until it drops.
    completion: AckCompletion,
}

/// The acknowledgement of one acknowledged ingestor batch, over the confirmed roots of the messages
/// the host dispatched.
///
/// A confirmed root keeps counting against its domain and ingestor after it resolves, for as long
/// as the completion that observed the resolution lives. This acknowledgement drops the completion
/// of every root that resolves while others are still unresolved, and keeps the completion of the
/// root that resolves last. Until then the unresolved roots hold the batch outstanding themselves,
/// unless they wait on what a drain does not wait for, such as `REQUIRED WAIT` state. From then on
/// the kept completion holds it, so a drain or an ownership handoff that waits for the batch keeps
/// waiting until the ingestor loop drops this acknowledgement, which it does once the ingestor's
/// transport has confirmed or rejected the batch's positions.
pub(super) struct RuntimeBatchAcknowledgement {
    /// The completions of the batch's roots, until the first wait starts waiting on them.
    unsettled: Vec<AckCompletion>,
    settling: FuturesUnordered<BoxFuture<'static, SettledRoot>>,
    shutdown: watch::Receiver<bool>,
    /// The completion of the root that settled last, held only so that it holds the batch
    /// outstanding until this acknowledgement drops.
    _confirming: Option<AckCompletion>,
    /// How long a scenario makes the host wait, once every root acknowledged, before it lets the
    /// ingestor confirm the batch, as a slow transport would.
    confirmation_delay: Option<Duration>,
}

impl RuntimeBatchAcknowledgement {
    /// The acknowledgement of a batch whose dispatched messages resolve `roots`. A batch with no
    /// roots, whose every message a quiesce buffer or drop policy took over, acknowledges at once.
    pub(super) fn new(
        roots: Vec<AckCompletion>,
        shutdown: watch::Receiver<bool>,
        confirmation_delay: Option<Duration>,
    ) -> Self {
        Self {
            unsettled: roots,
            settling: FuturesUnordered::new(),
            shutdown,
            _confirming: None,
            confirmation_delay,
        }
    }

    /// Adds the roots of `run`, a later run of the same batch, which the host took in once its
    /// `RATE LIMIT` allowance had room for it, so that this acknowledgement waits on every run.
    /// Neither acknowledgement has been waited on: the host joins the runs before it hands the
    /// batch's acknowledgement to its ingestor.
    pub(super) fn join(&mut self, run: Self) {
        let Self { unsettled, .. } = run;
        self.unsettled.extend(unsettled);
    }

    /// Waits until `completion` reports its root's terminal outcome. Progress the root reports
    /// restarts the wait, so `timeout` bounds how long the root may stay silent.
    async fn settle(mut completion: AckCompletion, timeout: Duration) -> SettledRoot {
        let outcome = completion.wait_while_alive(timeout).await;
        SettledRoot {
            outcome,
            completion,
        }
    }
}

#[async_trait]
impl IngestorBatchAcknowledgementServices for RuntimeBatchAcknowledgement {
    async fn wait(&mut self, timeout: Duration) -> IngestorAcknowledgementOutcome {
        for completion in self.unsettled.drain(..) {
            self.settling
                .push(Box::pin(Self::settle(completion, timeout)));
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.settling.is_empty() {
                break;
            }
            // A root that already settled is taken before a stop, so a batch whose roots resolved
            // is never abandoned to a stop that arrived at the same moment.
            let next: Option<SettledRoot> = nervix_primitives::select! {
                biased;
                next = self.settling.next() => next,
                _ = self.shutdown.changed() => return IngestorAcknowledgementOutcome::Shutdown,
            };
            let settled = next.verified("the loop ends once no root is left to settle");
            match settled.outcome {
                AckWaitOutcome::Resolved(AckOutcome::Ack) => {
                    if self.settling.is_empty() {
                        self._confirming = Some(settled.completion);
                    }
                }
                AckWaitOutcome::Resolved(AckOutcome::NoAck(reason)) => {
                    // The ingestor rejects the batch, and the drain waits for that as well.
                    self._confirming = Some(settled.completion);
                    return IngestorAcknowledgementOutcome::Failed { reason };
                }
                AckWaitOutcome::Resolved(AckOutcome::Stopped) => {
                    // A committed domain stop ended downstream work before this node applied the
                    // stop; leave the batch unconfirmed so the ingestor closes cleanly.
                    return IngestorAcknowledgementOutcome::Shutdown;
                }
                AckWaitOutcome::TimedOut { silence } => {
                    // The silent root stays unresolved. The ingestor rejects the batch, and the
                    // drain waits for that as well.
                    self._confirming = Some(settled.completion);
                    return IngestorAcknowledgementOutcome::TimedOut { silence };
                }
            }
        }
        if let Some(delay) = self.confirmation_delay {
            nervix_primitives::declare_timer!(
                pacing,
                "Holds the final confirmation for the delay supplied by the test",
                sleep(delay)
            )
            .await;
        }
        IngestorAcknowledgementOutcome::Acknowledged
    }
}

/// The acknowledgement of an acknowledged batch's payloads while their runs of messages are
/// accepted.
pub(super) struct AcknowledgedPayloads<'t> {
    roots: BatchRoots<'t>,
    /// The root of each payload some of whose messages were accepted, by its place in the batch.
    payloads: Vec<Option<PayloadRoot>>,
    /// The roots of payloads that ended, whose own share resolves once the group that holds the
    /// payload's last run was dispatched.
    after_flush: Vec<AckSet>,
}

impl<'t> AcknowledgedPayloads<'t> {
    pub(super) fn new(trackers: &'t IngestorAckRootTrackers, payloads: usize) -> Self {
        let mut roots = Vec::with_capacity(payloads);
        roots.resize_with(payloads, || None);
        Self {
            roots: BatchRoots::new(trackers, payloads),
            payloads: roots,
            after_flush: Vec::new(),
        }
    }

    /// The ACK set the next run of the payload at `payload` takes, opening the payload's root with
    /// its first run.
    pub(super) fn run(&mut self, payload: usize, without_route_senders: bool) -> AckSet {
        let roots = &mut self.roots;
        let root = self
            .payloads
            .get_mut(payload)
            .verified("a batch decodes only its own payloads")
            .get_or_insert_with(|| PayloadRoot::new(roots.dispatched()));
        root.next_run(without_route_senders)
    }

    /// The ACK set of what the ingestor's own arms send of the payload at `payload`, which its codec
    /// refused: a share of the payload's root, opening the root when no message of the payload was
    /// accepted, so the root resolves only once what the arms send was accepted.
    pub(super) fn refusal(&mut self, payload: usize) -> AckSet {
        self.run(payload, false)
    }

    /// The payload at `payload` was read to its end or failed. One without any message accepted
    /// resolves its root at once.
    pub(super) fn ended(&mut self, payload: usize) {
        let root = self
            .payloads
            .get_mut(payload)
            .verified("a batch decodes only its own payloads")
            .take();
        match root {
            Some(root) => self.after_flush.push(root.into_root()),
            None => self.roots.consumed(),
        }
    }

    /// The group that holds every run accepted so far was dispatched, so the payloads that ended
    /// resolve their own share.
    pub(super) fn flushed(&mut self) {
        for root in self.after_flush.drain(..) {
            root.ack_success();
        }
    }

    pub(super) fn into_roots(self) -> BatchRoots<'t> {
        self.roots
    }
}
