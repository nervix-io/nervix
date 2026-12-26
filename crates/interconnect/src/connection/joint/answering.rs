//! The answering end of a joint stream: every operation reaches its handler as it arrives, and
//! every answer leaves once its handler has it.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading the calls of one joint stream, the handlers at work on them, stopping the
//!   ones whose callers left or whose stream the peer reset, and writing the answers in the order
//!   the handlers end.
//! - **Depends on.** The parent module's frame directions, the bounded wire codecs and execution
//!   admission.
//! - **Must not know.** HTTP/2, what a request asks for or how its handler answers it.
//!
//! Reading, handling and writing go on beside each other, so neither a handler that takes long nor
//! an answer the peer has yet to take holds the next call back. This end has no limit of its own
//! for the handlers at work, because a request that waited for a place here could be the one an
//! earlier answer waits for.
//!
//! An answer is encoded into its frame only when it is written, and it waits for that without a
//! charge. A stream therefore holds the room of one answer in its memory class, however many it
//! owes. Were each to hold its own, the answers two nodes owe each other could fill the class on
//! both, and neither node would have the room to read what frees the other's.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, VecDeque, btree_map::Entry},
    pin::Pin,
};

use error_stack::Report;
use futures_util::{StreamExt as _, future::OptionFuture, stream::FuturesUnordered};
use nervix_execution::{ChargedBytes, Executor, Reservation};
use nervix_primitives::sync::{CancellationToken, StdArc};

use super::{FrameSink, FrameSource};
use crate::{
    ControlEnvelope, PoolClass, RelayAdmissionStatus, TransportError,
    connection::RelayAdmissionRecord,
    request::{HandledResponse, RemoteRequestFailure, RequestEnvelope},
    wire::{self, JointAnswer, JointAsk, JointRequestNumber, RelayAdmissionRequest},
};

/// A terminal relay admission verdict retired only after its answer frame is written.
pub(super) struct RelayRetirement {
    pub(super) record: StdArc<RelayAdmissionRecord>,
    pub(super) status: RelayAdmissionStatus,
}

/// The encoded payload and optional post-write retirement of one handled relay admission call.
pub(super) struct RelayAdmissionHandled {
    pub(super) payload: Vec<u8>,
    pub(super) retirement: Option<RelayRetirement>,
}

/// Dispatches each decoded [`JointAsk`] variant to the transport's owning handlers.
pub(super) trait JointResponder {
    fn handle_request(
        &self,
        request: RequestEnvelope,
    ) -> Pin<Box<dyn Future<Output = HandledResponse> + Send + '_>>;

    fn deliver_control(
        &self,
        control: ControlEnvelope,
        charge: Reservation,
    ) -> Pin<Box<dyn Future<Output = Result<(), RemoteRequestFailure>> + Send + '_>>;

    fn handle_relay_admission(
        &self,
        cancel: bool,
        request: RelayAdmissionRequest,
    ) -> Pin<
        Box<dyn Future<Output = Result<RelayAdmissionHandled, RemoteRequestFailure>> + Send + '_>,
    >;

    fn finish_relay_retirement(&self, retirement: RelayRetirement);
}

/// Answers the calls of one joint stream with `responder` until the asking end ends or resets it.
pub(super) async fn answer_joint_requests<R>(
    executor: &Executor,
    class: PoolClass,
    requests: impl FrameSource,
    answers: impl FrameSink,
    responder: &R,
) -> Result<(), Report<TransportError>>
where
    R: JointResponder,
{
    let reader = RequestReader {
        executor,
        class,
        requests,
    };
    let reading = reader.read();
    tokio::pin!(reading);
    let writing = OptionFuture::from(None);
    tokio::pin!(writing);
    // The writer rests here while no answer is being written.
    let mut resting = Some(AnswerWriter {
        executor,
        class,
        answers,
    });
    let mut handling: FuturesUnordered<Pin<Box<dyn Future<Output = HandledWork> + Send + '_>>> =
        FuturesUnordered::new();
    let mut withdrawals: BTreeMap<JointRequestNumber, CancellationToken> = BTreeMap::new();
    let mut unwritten: VecDeque<(JointAnswer, Option<RelayRetirement>)> = VecDeque::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        if let Some(writer) = resting.take() {
            match unwritten.pop_front() {
                Some((answer, retirement)) => {
                    writing.set(Some(writer.write(answer, retirement)).into());
                }
                None => resting = Some(writer),
            }
        }
        let is_writing = resting.is_none();
        let mut finished_write = None;
        let mut ended = false;
        {
            let peer_reset =
                OptionFuture::from(resting.as_mut().map(|writer| writer.answers.reset()));
            nervix_primitives::select! {
                biased;
                Some(reset) = peer_reset => {
                    reset?;
                    return Ok(());
                }
                Some((writer, written, retirement)) = &mut writing, if is_writing => {
                    writing.set(None.into());
                    finished_write = Some((writer, written, retirement));
                }
                Some(handled) = handling.next(), if !handling.is_empty() => {
                    let HandledWork { number, result, retirement } = handled;
                    withdrawals.remove(&number);
                    if let Some(result) = result {
                        unwritten.push_back((JointAnswer { number, result }, retirement));
                    }
                }
                (reader, ask) = &mut reading => {
                    match ask? {
                        None => {
                            ended = true;
                        }
                        Some((ask, frame_charge)) => {
                            match ask {
                                JointAsk::Request { number, request } => {
                                    // The handler owns the request from here, and its own work takes
                                    // charges of this class, so the request's charge is given back
                                    // before it runs.
                                    drop(frame_charge);
                                    let withdrawal = register_withdrawal(&mut withdrawals, number)?;
                                    let handled = responder.handle_request(request);
                                    handling.push(Box::pin(HandledWork::await_request(
                                        number, handled, withdrawal,
                                    )));
                                }
                                JointAsk::Control { number, control } => {
                                    let withdrawal = register_withdrawal(&mut withdrawals, number)?;
                                    let delivered = responder.deliver_control(control, frame_charge);
                                    handling.push(Box::pin(HandledWork::await_control(
                                        number, delivered, withdrawal,
                                    )));
                                }
                                JointAsk::RelayAdmission {
                                    number,
                                    cancel,
                                    request,
                                } => {
                                    drop(frame_charge);
                                    let withdrawal = register_withdrawal(&mut withdrawals, number)?;
                                    let handled = responder.handle_relay_admission(cancel, request);
                                    handling.push(Box::pin(HandledWork::await_relay_admission(
                                        number, handled, withdrawal,
                                    )));
                                }
                                // The answer to a request that is no longer here crossed its
                                // withdrawal.
                                JointAsk::Withdrawn { number } => {
                                    drop(frame_charge);
                                    if let Some(withdrawal) = withdrawals.get(&number) {
                                        withdrawal.cancel();
                                    }
                                }
                            }
                            reading.set(reader.read());
                        }
                    }
                }
            }
        }
        if let Some((writer, written, retirement)) = finished_write {
            resting = Some(writer);
            written?;
            if let Some(retirement) = retirement {
                responder.finish_relay_retirement(retirement);
            }
        }
        if ended {
            break;
        }
    }
    match resting {
        Some(mut writer) => writer.answers.end(),
        // The asking end waits for no answer, the one being written included.
        None => Ok(()),
    }
}

fn register_withdrawal(
    withdrawals: &mut BTreeMap<JointRequestNumber, CancellationToken>,
    number: JointRequestNumber,
) -> Result<CancellationToken, Report<TransportError>> {
    let Entry::Vacant(unanswered) = withdrawals.entry(number) else {
        return Err(Report::new(TransportError::Decode(
            "the peer numbered two unanswered requests of a joint stream the same".to_string(),
        )));
    };
    Ok(unanswered.insert(CancellationToken::new()).clone())
}

/// Reads one frame at a time from the requests' direction. Each read takes the reader and gives it
/// back, so a read is never dropped halfway.
struct RequestReader<'a, Requests> {
    executor: &'a Executor,
    class: PoolClass,
    requests: Requests,
}

impl<Requests: FrameSource> RequestReader<'_, Requests> {
    /// The next decoded frame and its charge, or `None` once the asking end ended its direction.
    async fn read(
        mut self,
    ) -> (
        Self,
        Result<Option<(JointAsk, Reservation)>, Report<TransportError>>,
    ) {
        let ask = self.next().await;
        (self, ask)
    }

    async fn next(&mut self) -> Result<Option<(JointAsk, Reservation)>, Report<TransportError>> {
        let Some(frame) = self.requests.next().await? else {
            return Ok(None);
        };
        let decoded =
            wire::decode_rkyv_payload::<JointAsk>(self.executor, self.class.memory_class(), frame)
                .await?;
        Ok(Some(decoded.into_parts()))
    }
}

/// The end of one operation's handling.
struct HandledWork {
    number: JointRequestNumber,
    /// What the handler answered, or `None` when the caller withdrew first.
    result: Option<Result<Vec<u8>, RemoteRequestFailure>>,
    retirement: Option<RelayRetirement>,
}

impl HandledWork {
    async fn await_request(
        number: JointRequestNumber,
        handled: impl Future<Output = HandledResponse>,
        withdrawal: CancellationToken,
    ) -> Self {
        let result = nervix_primitives::select! {
            biased;
            _ = withdrawal.cancelled() => None,
            handled = handled => {
                let (result, payload_charge) = handled.into_parts();
                drop(payload_charge);
                Some(result)
            }
        };
        Self {
            number,
            result,
            retirement: None,
        }
    }

    async fn await_control(
        number: JointRequestNumber,
        delivered: impl Future<Output = Result<(), RemoteRequestFailure>>,
        withdrawal: CancellationToken,
    ) -> Self {
        let result = nervix_primitives::select! {
            biased;
            _ = withdrawal.cancelled() => None,
            delivered = delivered => Some(delivered.map(|()| Vec::new())),
        };
        Self {
            number,
            result,
            retirement: None,
        }
    }

    async fn await_relay_admission(
        number: JointRequestNumber,
        handled: impl Future<Output = Result<RelayAdmissionHandled, RemoteRequestFailure>>,
        withdrawal: CancellationToken,
    ) -> Self {
        let outcome = nervix_primitives::select! {
            biased;
            _ = withdrawal.cancelled() => None,
            handled = handled => Some(handled),
        };
        match outcome {
            None => Self {
                number,
                result: None,
                retirement: None,
            },
            Some(Ok(RelayAdmissionHandled {
                payload,
                retirement,
            })) => Self {
                number,
                result: Some(Ok(payload)),
                retirement,
            },
            Some(Err(failure)) => Self {
                number,
                result: Some(Err(failure)),
                retirement: None,
            },
        }
    }
}

/// Writes one answer at a time in the answers' direction. Each write takes the writer and gives it
/// back, so the next one starts only after it.
struct AnswerWriter<'a, Answers> {
    executor: &'a Executor,
    class: PoolClass,
    answers: Answers,
}

impl<Answers: FrameSink> AnswerWriter<'_, Answers> {
    async fn write(
        mut self,
        answer: JointAnswer,
        retirement: Option<RelayRetirement>,
    ) -> (
        Self,
        Result<(), Report<TransportError>>,
        Option<RelayRetirement>,
    ) {
        let written = match self.encode(answer).await {
            Ok(frame) => self.answers.send(frame).await,
            Err(error) => Err(error),
        };
        (self, written, retirement)
    }

    /// Encodes `answer` into its frame. One too large for it fails its own request only: the caller
    /// is told that the answer could not be encoded, and the stream goes on.
    async fn encode(&self, answer: JointAnswer) -> Result<ChargedBytes, Report<TransportError>> {
        let number = answer.number;
        match self.encode_frame(answer).await {
            Ok(frame) => Ok(frame),
            Err(error) => {
                let failure = RemoteRequestFailure::ResponseEncode(error.to_string());
                self.encode_frame(JointAnswer {
                    number,
                    result: Err(failure),
                })
                .await
            }
        }
    }

    async fn encode_frame(
        &self,
        answer: JointAnswer,
    ) -> Result<ChargedBytes, Report<TransportError>> {
        wire::encode_rkyv(
            self.executor,
            self.class.memory_class(),
            self.class.control_body_limit(self.executor),
            answer,
        )
        .await
    }
}
