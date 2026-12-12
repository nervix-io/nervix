//! The confirmation window a brokered emitter publishes through in `MODE ACK`.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The bounded queue of records handed to a broker, the deadline for each answer,
//!   and collection of answers already given when a failure ends a wait. It settles independent
//!   answers into the publish outcome and supplies grouped answers to the connector that must
//!   interpret them together.
//! - **Depends on.** The emitter contract's outcome, record identity and failure types, the
//!   boundary's monotonic clock and deadline-bounded wait, and the futures through which a
//!   connector's driver answers.
//! - **Must not know.** Any broker driver or how a connector classifies its driver's answers, the
//!   host's retry, buffer or backoff, or the ingestor acknowledgements a record carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    collections::VecDeque,
    future::Future,
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_models::{ExternalErrorCode, Timestamp};
use nervix_primitives::{
    task::unconstrained,
    time::{Instant, timeout_at},
};
use nervix_recovery::Discarded as _;
use thiserror::Error;

use crate::emitter::{
    AckConfirmation, EmitterRecordId, EmitterWriteError, EmitterWriteResult, PerRecordOutcome,
    RejectedEmitterMember,
};

/// Why a failed answer is dropped while a failure settles the window: the record's outcome is
/// unknown, so it stays unresolved for the host's retry, and the publish already reports the
/// failure that ends it.
const UNKNOWN_OUTCOME: &str = "the record stays unresolved for the host's retry, and the publish \
                               reports the failure that ended it";

/// What a broker decided about one record it was handed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BrokerVerdict {
    /// The broker confirmed the record.
    Confirmed,
    /// The broker refused the record for good, so sending it again cannot succeed. `message` is
    /// what the record's message error reports, and `external_code` the code the broker gave the
    /// refusal in its own spelling, or `None` where its answer carries no code.
    Rejected {
        message: String,
        external_code: Option<ExternalErrorCode>,
    },
    /// The broker refused the record for good as larger than it takes, such as Kafka's
    /// `MSG_SIZE_TOO_LARGE`. `message` and `external_code` are as for [`Self::Rejected`].
    OverDestinationLimit {
        message: String,
        external_code: Option<ExternalErrorCode>,
    },
}

impl BrokerVerdict {
    /// Records this verdict on the record `record`, which occurred at `occurred_at`, in `outcome`.
    pub fn settle(
        self,
        record: EmitterRecordId,
        occurred_at: Timestamp,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) {
        match self {
            Self::Confirmed => outcome.deliver(record),
            Self::Rejected {
                message,
                external_code,
            } => outcome.reject(RejectedEmitterMember::external(
                record,
                occurred_at,
                message,
                external_code,
            )),
            Self::OverDestinationLimit {
                message,
                external_code,
            } => outcome.reject(RejectedEmitterMember::over_destination_limit(
                record,
                occurred_at,
                message,
                external_code,
            )),
        }
    }
}

/// What the answer for one record resolves to: the broker's verdict on it, or the failure that
/// left its outcome unknown, because the connection, the client or the broker failed rather than
/// the record.
pub type BrokerAnswer = Result<BrokerVerdict, Report<EmitterWriteError>>;

/// Why a confirmed publish stopped waiting for its broker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ConfirmationWindowError {
    /// The caller tried to track another record before reading the full group.
    #[error("the confirmation window already holds its maximum of {maximum} records")]
    AtCapacity { maximum: NonZeroUsize },
    /// The oldest record's answer did not arrive within `ACK TIMEOUT` of its hand-over. The broker
    /// may still have taken the record, so its outcome is unknown.
    #[error(
        "the broker did not answer within ACK TIMEOUT {}",
        humantime::format_duration(*.timeout)
    )]
    AnswerTimedOut { timeout: Duration },
    /// `ACK TIMEOUT` after a record's hand-over is past the monotonic clock's range, so there is no
    /// deadline to wait for the record's answer until.
    #[error(
        "ACK TIMEOUT {} after a record's hand-over is past the monotonic clock's range",
        humantime::format_duration(*.timeout)
    )]
    DeadlineOutOfRange { timeout: Duration },
}

/// The records a confirmed publish handed its broker and awaits answers for.
///
/// A brokered emitter in `MODE ACK` hands its records to the driver one after another and receives,
/// for each, a future that resolves to the broker's [`BrokerAnswer`] for it. The window takes each
/// record with that future, oldest first. A record's deadline is `ACK TIMEOUT` after its own
/// hand-over. While the window holds `MAX` records it waits for the oldest answer, until the
/// oldest's deadline and no longer, before the emitter hands over another record, so at most `MAX`
/// records await their answers at once. `ACK SEQUENTIAL` is a window of one. A driver whose queue
/// fills below `MAX` can request the oldest answer through [`ConfirmationWindow::settle_next`].
///
/// A publish ends in one of three ways. Each consumes the window, which holds the publish's
/// outcome, so the outcome cannot be reported without them:
///
/// - [`ConfirmationWindow::finish`], once every record was handed over, waits for each answer
///   still awaited, oldest first and each until its own deadline.
/// - [`ConfirmationWindow::fail`] ends the publish with a failure: the driver could not take a
///   record for a reason that is not the record's own, the oldest answer failed or missed its
///   deadline, or a deadline is past the clock's range.
/// - [`ConfirmationWindow::fail_once_given_up`] ends the publish with such a failure after the
///   driver gave up every record it still holds, once the window has waited for the answers the
///   driver gives for them. A driver that keeps trying to deliver a record after the window stopped
///   waiting for it, and so could deliver its own copy beside the one the host's retry sends, ends
///   a failed publish this way. It settles the answers still awaited through
///   [`ConfirmationWindow::settle_awaited`], which returns a failure to it instead of ending the
///   publish as `finish` does.
///
/// `fail` ends the publish at once and `fail_once_given_up` once its wait ends, but neither
/// discards an answer the broker already gave. Every given answer still in the window is settled
/// first, the oldest's included, however many there are: a confirmed record is delivered and a
/// refused one rejected, so the host's retry never sends either again. A record whose answer has
/// not arrived, or whose answer itself failed, stays unresolved: its outcome is unknown, and the
/// host's retry sends it again, which is the at-least-once delivery `MODE ACK` promises.
///
/// Drivers that can carry one record's reply in a different record's answer use
/// [`ConfirmationWindow::grouped`] and interpret the collected replies together.
#[must_use = "read a confirmation window's replies before reporting the outcome"]
pub struct ConfirmationWindow<A, R = EmitterConfirmation, S = EmitterConfirmationSettlement> {
    settings: AckConfirmation,
    /// The records awaiting their answers, oldest first.
    in_flight: VecDeque<InFlightRecord<A, R>>,
    settlement: S,
}

/// One record the broker was handed, and the future its answer arrives through.
struct InFlightRecord<A, R> {
    record: R,
    /// `ACK TIMEOUT` after the record's hand-over.
    deadline: Instant,
    answer: A,
}

impl<A, R> InFlightRecord<A, R>
where
    A: Future + Unpin,
{
    /// The answer the broker already gave for this record, read without waiting for one.
    ///
    /// The read is made outside the runtime's cooperative budget. A driver answers through runtime
    /// channels, and once a task has spent its budget such a channel reads as empty though its
    /// answer has arrived: a failure that settles more answers than one budget allows would leave
    /// the rest unresolved, and the host's retry would resend records the broker confirmed. The
    /// read waits for nothing, and a failure reads each record in the window once, so it makes at
    /// most `MAX` reads.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "polls the future through which the connector's broker driver answers for \
                      this record; its implementation is the driver's"
        )
    )]
    fn into_given(mut self) -> ConfirmationReply<R, Option<A::Output>> {
        let mut context = Context::from_waker(Waker::noop());
        let mut read = unconstrained(&mut self.answer);
        let answer = match Pin::new(&mut read).poll(&mut context) {
            Poll::Ready(answer) => Some(answer),
            Poll::Pending => None,
        };
        ConfirmationReply {
            record: self.record,
            answer,
        }
    }
}

/// A record awaiting an independent broker verdict.
pub struct EmitterConfirmation {
    record: EmitterRecordId,
    occurred_at: Timestamp,
}

/// The outcome that independent broker verdicts settle.
pub struct EmitterConfirmationSettlement {
    connector: &'static str,
    outcome: PerRecordOutcome<EmitterRecordId>,
}

/// One broker reply with its original record.
pub struct ConfirmationReply<R, A> {
    pub record: R,
    pub answer: A,
}

/// The replies from a group in publication order, including records left without a reply.
pub struct ConfirmationGroup<R, A, E> {
    pub replies: Vec<ConfirmationReply<R, Option<A>>>,
    pub end: ConfirmationGroupEnd<E>,
}

/// The reason the window finished collecting a group's replies.
pub enum ConfirmationGroupEnd<E> {
    Answered,
    TimedOut(Report<ConfirmationWindowError>),
    AnswerFailed(E),
}

impl EmitterConfirmation {
    /// Records the broker's verdict on this record in `outcome`.
    fn settle(self, verdict: BrokerVerdict, outcome: &mut PerRecordOutcome<EmitterRecordId>) {
        verdict.settle(self.record, self.occurred_at, outcome);
    }
}

impl<A> ConfirmationWindow<A>
where
    A: Future<Output = BrokerAnswer> + Unpin,
{
    /// An empty window for a publish of `records` records through `emitter`, which awaits answers for
    /// at most `settings.max_in_flight` of them at once and for each until `settings.timeout` after
    /// its hand-over.
    pub fn new(connector: &'static str, settings: AckConfirmation, records: usize) -> Self {
        let in_flight = settings.max_in_flight.get().min(records);
        Self {
            settings,
            in_flight: VecDeque::with_capacity(in_flight),
            settlement: EmitterConfirmationSettlement {
                connector,
                outcome: PerRecordOutcome::with_capacity(records),
            },
        }
    }

    /// Records a record the driver refused for good as it was handed over, so it never awaited an
    /// answer.
    pub fn reject(&mut self, rejected: RejectedEmitterMember<EmitterRecordId>) {
        self.settlement.outcome.reject(rejected);
    }

    /// Takes `record`, which the broker was just handed, with the future its answer arrives
    /// through.
    ///
    /// The record's deadline is `ACK TIMEOUT` from now. When the window then holds `MAX` records,
    /// this waits for the oldest answer until the oldest's deadline and settles it.
    ///
    /// An error ends the publish, which the caller ends with [`ConfirmationWindow::fail`] and that
    /// error: the oldest answer failed, so the oldest record left the window unresolved; the oldest
    /// answer did not arrive by its deadline; or the new record's deadline is past the clock's
    /// range, so the new record was never taken and stays unresolved.
    pub async fn admit(
        &mut self,
        record: EmitterRecordId,
        occurred_at: Timestamp,
        answer: A,
    ) -> EmitterWriteResult<()> {
        let confirmation = EmitterConfirmation {
            record,
            occurred_at,
        };
        if let Err(error) = self.track_record(confirmation, answer) {
            return Err(self.stopped(error));
        }
        if self.in_flight.len() < self.settings.max_in_flight.get() {
            return Ok(());
        }
        self.settle_oldest().await
    }

    /// Waits for and settles the oldest answer when the driver's queue fills below `MAX`.
    ///
    /// Returns the settled record's identity, or `None` when no answer is awaited. The wait keeps
    /// the record's original confirmation deadline. An error ends the publish through
    /// [`ConfirmationWindow::fail`], just as an admission or finish error does.
    pub async fn settle_next(&mut self) -> EmitterWriteResult<Option<EmitterRecordId>> {
        let Some(oldest) = self.in_flight.front() else {
            return Ok(None);
        };
        let record = oldest.record.record;
        self.settle_oldest().await?;
        Ok(Some(record))
    }

    /// Ends a publish that handed every record over: waits for each answer still awaited, oldest
    /// first and each until its own deadline.
    ///
    /// When an answer fails or misses its deadline, the publish ends with that failure as
    /// [`ConfirmationWindow::fail`] ends it.
    pub async fn finish(mut self) -> PerRecordOutcome<EmitterRecordId> {
        if let Err(failure) = self.settle_awaited().await {
            return self.fail(failure);
        }
        self.settlement.outcome
    }

    /// Waits for each answer still awaited, oldest first and each until its own deadline, and
    /// settles it.
    ///
    /// When an answer fails or misses its deadline this returns that failure without ending the
    /// publish, and the caller ends it with the failure: through [`ConfirmationWindow::fail`], or
    /// through [`ConfirmationWindow::fail_once_given_up`] once its driver gave up the records still
    /// in the window. Otherwise the window awaits no answer any more, and
    /// [`ConfirmationWindow::finish`] reports the publish's outcome at once.
    pub async fn settle_awaited(&mut self) -> EmitterWriteResult<()> {
        while !self.in_flight.is_empty() {
            nervix_primitives::task::consume_budget().await;
            self.settle_oldest().await?;
        }
        Ok(())
    }

    /// Ends the publish with `failure`, settling every answer the broker already gave.
    ///
    /// Each record still in the window whose answer has arrived is settled, the oldest's included:
    /// a confirmed record is delivered and a refused one rejected, so the host's retry never sends
    /// either again. A record without an answer, or whose answer failed, stays unresolved for the
    /// retry.
    pub fn fail(mut self, failure: Report<EmitterWriteError>) -> PerRecordOutcome<EmitterRecordId> {
        let outcome = &mut self.settlement.outcome;
        for given in self.in_flight.drain(..).map(InFlightRecord::into_given) {
            let Some(answer) = given.answer else {
                continue;
            };
            match answer {
                Ok(verdict) => given.record.settle(verdict, outcome),
                failed @ Err(_) => failed.discarded(UNKNOWN_OUTCOME),
            }
        }
        outcome.fail(failure);
        self.settlement.outcome
    }

    /// Ends the publish with `failure` once the driver gave up every record still in the window,
    /// settling the answers the driver gives for them.
    ///
    /// A driver that gives a record up can no longer deliver it, and answers for it at once: with
    /// the broker's verdict, where the broker answered before the record was given up, and
    /// otherwise with the failure of giving it up. The window waits for those answers, oldest first,
    /// until `ACK TIMEOUT` after this call, and then ends the publish as
    /// [`ConfirmationWindow::fail`] does with every answer given by then. A record the broker
    /// confirmed before its driver gave it up is delivered and a refused one rejected, so the host's
    /// retry never sends either again, and every other record stays unresolved for that retry,
    /// which no copy the driver held can race. An answer that does not arrive within that bound
    /// leaves its record unresolved, as any missing answer does.
    pub async fn fail_once_given_up(
        mut self,
        failure: Report<EmitterWriteError>,
    ) -> PerRecordOutcome<EmitterRecordId> {
        let Some(deadline) = Instant::now().checked_add(self.settings.timeout) else {
            // No deadline exists to wait until, so the window settles what is given now.
            return self.fail(failure);
        };
        while !self.in_flight.is_empty() {
            nervix_primitives::task::consume_budget().await;
            let Some(given_up) = self.wait_for_oldest_by(deadline).await else {
                // The answers are overdue: `fail` reads those given by now without waiting.
                break;
            };
            match given_up.answer {
                Ok(verdict) => given_up
                    .record
                    .settle(verdict, &mut self.settlement.outcome),
                failed @ Err(_) => failed.discarded(UNKNOWN_OUTCOME),
            }
        }
        self.fail(failure)
    }

    /// Waits for the oldest answer until the oldest's deadline, and settles it.
    ///
    /// A failed answer takes the oldest record out of the window unresolved and is returned as the
    /// failure that ends the publish. A missed deadline leaves the oldest record in the window, so
    /// the failure that ends the publish still settles an answer that arrives after the deadline
    /// and before the window is settled.
    async fn settle_oldest(&mut self) -> EmitterWriteResult<()> {
        let oldest = match self.read_oldest().await {
            Ok(oldest) => oldest,
            Err(error) => return Err(self.stopped(error)),
        };
        let verdict = oldest.answer?;
        oldest.record.settle(verdict, &mut self.settlement.outcome);
        Ok(())
    }

    /// The failure that ends a publish whose window stopped waiting for the broker.
    ///
    /// The window describes this failure of its own in a printable attachment, which an emitter
    /// shows as its transient error, as a connector describes the failures it reports itself.
    fn stopped(&self, error: Report<ConfirmationWindowError>) -> Report<EmitterWriteError> {
        let message = error.current_context().to_string();
        error
            .change_context(EmitterWriteError::Publish {
                connector: self.settlement.connector,
            })
            .attach_printable(message)
    }
}

impl<A, R, S> ConfirmationWindow<A, R, S>
where
    A: Future + Unpin,
{
    fn track_record(
        &mut self,
        record: R,
        answer: A,
    ) -> error_stack::Result<(), ConfirmationWindowError> {
        let timeout = self.settings.timeout;
        let Some(deadline) = Instant::now().checked_add(timeout) else {
            return Err(Report::new(ConfirmationWindowError::DeadlineOutOfRange {
                timeout,
            }));
        };
        self.in_flight.push_back(InFlightRecord {
            record,
            deadline,
            answer,
        });
        Ok(())
    }

    async fn read_oldest(
        &mut self,
    ) -> error_stack::Result<ConfirmationReply<R, A::Output>, ConfirmationWindowError> {
        let oldest = self
            .in_flight
            .front()
            .verified("each caller checks the window is nonempty before waiting for the oldest");
        let deadline = oldest.deadline;
        let Some(reply) = self.wait_for_oldest_by(deadline).await else {
            return Err(Report::new(ConfirmationWindowError::AnswerTimedOut {
                timeout: self.settings.timeout,
            }));
        };
        Ok(reply)
    }

    async fn wait_for_oldest_by(
        &mut self,
        deadline: Instant,
    ) -> Option<ConfirmationReply<R, A::Output>> {
        let oldest = self
            .in_flight
            .front_mut()
            .verified("each caller checks the window is nonempty before waiting for the oldest");
        let Ok(answer) = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout_at(deadline, &mut oldest.answer)
        )
        .await
        else {
            return None;
        };
        let oldest = self
            .in_flight
            .pop_front()
            .verified("the same window held the oldest record throughout the wait");
        Some(ConfirmationReply {
            record: oldest.record,
            answer,
        })
    }
}

impl<A, R, V, E> ConfirmationWindow<A, R, ()>
where
    A: Future<Output = Result<V, E>> + Unpin,
{
    /// Opens a window for a connector whose driver can carry one record's reply in another
    /// record's answer. The connector interprets the collected replies as a group.
    pub fn grouped(settings: AckConfirmation) -> Self {
        Self {
            settings,
            in_flight: VecDeque::new(),
            settlement: (),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.in_flight.is_empty()
    }

    pub fn is_full(&self) -> bool {
        self.in_flight.len() == self.settings.max_in_flight.get()
    }

    /// Tracks a record just handed to the driver, starting its individual confirmation deadline.
    /// A connector reads a full group before handing over another record.
    pub fn track(
        &mut self,
        record: R,
        answer: A,
    ) -> error_stack::Result<(), ConfirmationWindowError> {
        if self.is_full() {
            return Err(Report::new(ConfirmationWindowError::AtCapacity {
                maximum: self.settings.max_in_flight,
            }));
        }
        self.track_record(record, answer)
    }

    /// Reads the group oldest first until it completes, a driver answer fails, or a deadline
    /// expires. On interruption it includes every reply already available, including from
    /// younger records. Missing and failed answers remain available as records without a reply.
    pub async fn read_group(&mut self) -> ConfirmationGroup<R, V, E> {
        let mut replies = Vec::with_capacity(self.in_flight.len());
        let mut end = ConfirmationGroupEnd::Answered;
        while !self.is_empty() {
            nervix_primitives::task::consume_budget().await;
            match self.read_oldest().await {
                Ok(ConfirmationReply {
                    record,
                    answer: Ok(answer),
                }) => {
                    replies.push(ConfirmationReply {
                        record,
                        answer: Some(answer),
                    });
                }
                Ok(ConfirmationReply {
                    record,
                    answer: Err(error),
                }) => {
                    replies.push(ConfirmationReply {
                        record,
                        answer: None,
                    });
                    end = ConfirmationGroupEnd::AnswerFailed(error);
                    break;
                }
                Err(error) => {
                    end = ConfirmationGroupEnd::TimedOut(error);
                    break;
                }
            }
        }
        self.collect_given(&mut replies);
        ConfirmationGroup { replies, end }
    }

    /// Collects replies already given when handing a record to the driver failed.
    pub fn take_given_group(&mut self) -> Vec<ConfirmationReply<R, Option<V>>> {
        let mut replies = Vec::with_capacity(self.in_flight.len());
        self.collect_given(&mut replies);
        replies
    }

    fn collect_given(&mut self, replies: &mut Vec<ConfirmationReply<R, Option<V>>>) {
        for given in self.in_flight.drain(..).map(InFlightRecord::into_given) {
            let answer = match given.answer {
                Some(Ok(answer)) => Some(answer),
                Some(failed @ Err(_)) => {
                    failed.discarded(UNKNOWN_OUTCOME);
                    None
                }
                None => None,
            };
            replies.push(ConfirmationReply {
                record: given.record,
                answer,
            });
        }
    }
}

#[cfg(test)]
#[path = "confirmation_window_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "confirmation_window_shuttle_tests.rs"]
mod shuttle_tests;
