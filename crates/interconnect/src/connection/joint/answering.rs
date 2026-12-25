//! The answering end of a joint stream: every request reaches its handler as it arrives, and every
//! answer leaves once its handler has it.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading the requests of one joint stream, the handlers at work on them, stopping the
//!   ones whose callers left, and writing the answers in the order the handlers end.
//! - **Depends on.** The parent module's frame directions, the bounded wire codecs and execution
//!   admission.
//! - **Must not know.** HTTP/2, what a request asks for or how its handler answers it.
//!
//! Reading, handling and writing go on beside each other, so neither a handler that takes long nor
//! an answer the peer has yet to take holds the next request back. This end has no limit of its own
//! for the handlers at work, because a request that waited for a place here could be the one an
//! earlier answer waits for. The request's kind says how many the asking node leaves unanswered.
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

use std::collections::{BTreeMap, VecDeque, btree_map::Entry};

use error_stack::Report;
use futures_util::{StreamExt as _, future::OptionFuture, stream::FuturesUnordered};
use nervix_execution::{ChargedBytes, Executor};
use nervix_primitives::sync::CancellationToken;

use super::{FrameSink, FrameSource};
use crate::{
    PoolClass, TransportError,
    request::{HandledResponse, RemoteRequestFailure, RequestEnvelope},
    wire::{self, JointAnswer, JointAsk, JointRequestNumber},
};

/// Answers the requests of one joint stream with `handle` until the asking end ends the stream, which
/// it does once nobody there waits for an answer.
pub(super) async fn answer_joint_requests<Handle, Handled>(
    executor: &Executor,
    class: PoolClass,
    requests: impl FrameSource,
    answers: impl FrameSink,
    handle: Handle,
) -> Result<(), Report<TransportError>>
where
    Handle: Fn(RequestEnvelope) -> Handled,
    Handled: Future<Output = HandledResponse>,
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
    let mut handling = FuturesUnordered::new();
    let mut withdrawals: BTreeMap<JointRequestNumber, CancellationToken> = BTreeMap::new();
    let mut unwritten: VecDeque<JointAnswer> = VecDeque::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        if let Some(writer) = resting.take() {
            match unwritten.pop_front() {
                Some(answer) => writing.set(Some(writer.write(answer)).into()),
                None => resting = Some(writer),
            }
        }
        nervix_primitives::select! {
            biased;
            Some((writer, written)) = &mut writing, if resting.is_none() => {
                writing.set(None.into());
                resting = Some(writer);
                written?;
            }
            Some(handled) = handling.next(), if !handling.is_empty() => {
                let HandledRequest { number, result } = handled;
                withdrawals.remove(&number);
                if let Some(result) = result {
                    unwritten.push_back(JointAnswer { number, result });
                }
            }
            (reader, ask) = &mut reading => {
                let Some(ask) = ask? else {
                    break;
                };
                match ask {
                    JointAsk::Request { number, request } => {
                        let Entry::Vacant(unanswered) = withdrawals.entry(number) else {
                            return Err(Report::new(TransportError::Decode(
                                "the peer numbered two unanswered requests of a joint stream the \
                                 same"
                                    .to_string(),
                            )));
                        };
                        let withdrawal = unanswered.insert(CancellationToken::new()).clone();
                        let handled = handle(request);
                        handling.push(HandledRequest::await_end(number, handled, withdrawal));
                    }
                    // The answer to a request that is no longer here crossed its withdrawal.
                    JointAsk::Withdrawn { number } => {
                        if let Some(withdrawal) = withdrawals.get(&number) {
                            withdrawal.cancel();
                        }
                    }
                }
                reading.set(reader.read());
            }
        }
    }
    match resting {
        Some(mut writer) => writer.answers.end(),
        // The asking end waits for no answer, the one being written included.
        None => Ok(()),
    }
}

/// Reads one frame at a time from the requests' direction. Each read takes the reader and gives it
/// back, so a read is never dropped halfway.
struct RequestReader<'a, Requests> {
    executor: &'a Executor,
    class: PoolClass,
    requests: Requests,
}

impl<Requests: FrameSource> RequestReader<'_, Requests> {
    /// The next frame, or `None` once the asking end ended its direction.
    async fn read(mut self) -> (Self, Result<Option<JointAsk>, Report<TransportError>>) {
        let ask = self.next().await;
        (self, ask)
    }

    async fn next(&mut self) -> Result<Option<JointAsk>, Report<TransportError>> {
        let Some(frame) = self.requests.next().await? else {
            return Ok(None);
        };
        let decoded =
            wire::decode_rkyv_payload::<JointAsk>(self.executor, self.class.memory_class(), frame)
                .await?;
        // The handler owns the request from here, and its own work takes charges of this class, so
        // the request's charge is given back before it runs: no handler waits for room behind the
        // request it serves.
        let (ask, frame_charge) = decoded.into_parts();
        drop(frame_charge);
        Ok(Some(ask))
    }
}

/// The end of one request's handling.
struct HandledRequest {
    number: JointRequestNumber,
    /// What the handler answered, or `None` when the caller withdrew the request first.
    result: Option<Result<Vec<u8>, RemoteRequestFailure>>,
}

impl HandledRequest {
    /// Waits until the request's handler has `handled` it, unless `withdrawal` says first that
    /// nobody waits for the answer.
    async fn await_end(
        number: JointRequestNumber,
        handled: impl Future<Output = HandledResponse>,
        withdrawal: CancellationToken,
    ) -> Self {
        let result = nervix_primitives::select! {
            biased;
            _ = withdrawal.cancelled() => None,
            handled = handled => {
                let (response, payload_charge) = handled.into_parts();
                drop(payload_charge);
                Some(response.result)
            }
        };
        Self { number, result }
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
    async fn write(mut self, answer: JointAnswer) -> (Self, Result<(), Report<TransportError>>) {
        let written = match self.encode(answer).await {
            Ok(frame) => self.answers.send(frame).await,
            Err(error) => Err(error),
        };
        (self, written)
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
