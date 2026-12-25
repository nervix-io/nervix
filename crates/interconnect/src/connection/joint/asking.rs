//! The asking end of a joint stream: one task sends its callers' requests and hands each caller the
//! answer to its own.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Opening the stream for its first caller, the numbers of the requests it sends, telling
//!   the peer which callers stopped waiting, handing every answer to its caller, and when the stream
//!   takes no more requests and ends.
//! - **Depends on.** The parent module's entrance and carrier, the bounded wire codecs and execution
//!   admission.
//! - **Must not know.** HTTP/2, why a caller asks or stops waiting, or when it asks again.
//!
//! The task never waits for one caller's answer before it sends another caller's request. It writes
//! one frame at a time and reads one answer at a time, so a stream holds the memory of one request
//! and one answer however many it carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, VecDeque},
    marker::PhantomData,
};

use error_stack::Report;
use futures_util::future::OptionFuture;
use nervix_execution::{ChargedBytes, Executor};
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::{Arc, CancellationToken, Notify, StdArc, mpsc, oneshot};
use nervix_recovery::{Discarded as _, NoReceiver as _};

use super::{
    EntrancePlace, FrameSink, FrameSource, JointCall, JointCarrier, JointConnection, JointResult,
    JointStream, JointStreamFailure, JointStreamKey, JointStreams, OpenedJointStream,
};
use crate::{
    InterconnectRequest, RequestError, TransportError, UnansweredRequests,
    request::{RequestEnvelope, RkyvMessage as _},
    wire::{self, JointAnswer, JointAsk, JointRequestNumber},
};

/// The task of one joint stream on the node that asks.
pub(super) struct AskingTask<M: InterconnectRequest> {
    /// Held while callers find the stream. It goes before the queue closes, so a caller whose
    /// request the queue no longer takes does not find this stream again.
    entrance: Option<EntrancePlace>,
    calls: mpsc::Receiver<JointCall<M>>,
    departures: Arc<Notify>,
    unanswered: UnansweredRequests,
    peer: ClusterNodeName,
    executor: Executor,
    stopping: CancellationToken,
}

impl<M: InterconnectRequest> AskingTask<M> {
    pub(super) fn new(
        streams: JointStreams,
        key: JointStreamKey,
        calls: mpsc::Receiver<JointCall<M>>,
        departures: Arc<Notify>,
        unanswered: UnansweredRequests,
    ) -> Self {
        Self {
            calls,
            departures,
            unanswered,
            peer: key.peer.clone(),
            executor: streams.shared.executor.clone(),
            stopping: streams.shared.stopping.clone(),
            entrance: Some(EntrancePlace { streams, key }),
        }
    }

    /// Opens the stream for `first` and serves every caller that finds it, until no caller can find
    /// it any more and each has its answer.
    pub(super) async fn run<C: JointCarrier>(mut self, carrier: C, first: JointCall<M>) {
        let stopping = self.stopping.clone();
        nervix_primitives::select! {
            biased;
            // The transport ends every caller's wait as it stops, so nobody waits for what this
            // drops.
            _ = stopping.cancelled() => {}
            () = self.serve(carrier, first) => {}
        }
    }

    async fn serve<C: JointCarrier>(&mut self, carrier: C, first: JointCall<M>) {
        let mut asked = AskedRequests::new(first, self.unanswered);
        let stream = match self.open(carrier, &mut asked).await {
            Ok(Some(stream)) => stream,
            Ok(None) => return,
            Err(failure) => {
                self.fail(asked, failure).await;
                return;
            }
        };
        let JointStream {
            requests,
            answers,
            connection,
        } = stream;
        let conversed = self
            .converse(requests, answers, &connection, &mut asked)
            .await;
        if let Err(failure) = conversed {
            connection.stream_broke(failure.current_context());
            self.fail(asked, failure).await;
        }
    }

    /// Opens the stream while a caller waits for it, or `None` once nobody does.
    async fn open<C: JointCarrier>(
        &mut self,
        carrier: C,
        asked: &mut AskedRequests<M>,
    ) -> Result<Option<OpenedJointStream<C>>, Report<TransportError>> {
        let opening = carrier.open();
        tokio::pin!(opening);
        loop {
            nervix_primitives::task::consume_budget().await;
            if asked.nobody_waits() {
                let Some(call) = self.next_call().await else {
                    return Ok(None);
                };
                asked.take(call);
                continue;
            }
            nervix_primitives::select! {
                biased;
                opened = &mut opening => return Ok(Some(opened?)),
                () = self.departures.notified() => asked.withdraw_departed(),
            }
        }
    }

    /// Carries requests and answers until nobody waits for one and no caller finds the stream.
    async fn converse(
        &mut self,
        requests: impl FrameSink,
        answers: impl FrameSource,
        connection: &impl JointConnection,
        asked: &mut AskedRequests<M>,
    ) -> Result<(), Report<TransportError>> {
        let reader = AnswerReader::<M, _> {
            executor: self.executor.clone(),
            peer: self.peer.clone(),
            answers,
            request: PhantomData,
        };
        let reading = reader.read();
        tokio::pin!(reading);
        let writing = OptionFuture::from(None);
        tokio::pin!(writing);
        // The writer rests here while no frame is being written.
        let mut resting = Some(RequestWriter {
            executor: self.executor.clone(),
            requests,
        });
        let mut calls_may_come = true;
        loop {
            nervix_primitives::task::consume_budget().await;
            if asked.nobody_waits() {
                let Some(call) = self.next_call().await else {
                    break;
                };
                asked.take(call);
                continue;
            }
            if let Some(writer) = resting.take() {
                match asked.next_ask() {
                    Some(ask) => {
                        // A connection that is being replaced still carries this request, and the
                        // ones after it travel on the next connection.
                        if !connection.takes_new_streams() {
                            self.leave_entrance();
                        }
                        writing.set(Some(writer.write(ask)).into());
                    }
                    None => resting = Some(writer),
                }
            }
            nervix_primitives::select! {
                biased;
                Some((writer, written)) = &mut writing, if resting.is_none() => {
                    writing.set(None.into());
                    resting = Some(writer);
                    if let Some(refused) = written? {
                        asked.refuse(refused);
                    }
                }
                (reader, answer) = &mut reading => {
                    let Some(answer) = answer? else {
                        return Err(Report::new(TransportError::Decode(
                            "the peer ended a joint stream that still owed answers".to_string(),
                        )));
                    };
                    asked.answer(answer)?;
                    reading.set(reader.read());
                }
                () = self.departures.notified() => asked.withdraw_departed(),
                call = self.calls.recv(), if calls_may_come && asked.takes_a_call() => match call {
                    Some(call) => asked.take(call),
                    None => calls_may_come = false,
                },
            }
        }
        if asked.withdrew {
            // The peer may still work on a request nobody waits for. Dropping the stream resets it,
            // which ends that work at once.
            return Ok(());
        }
        let Some(mut writer) = resting else {
            return Ok(());
        };
        let closing = async {
            writer.requests.end()?;
            let (_reader, end) = reading.await;
            end.map(|_no_answer| ())
        };
        closing
            .await
            .discarded("every caller has its answer, so a stream that breaks now costs nobody");
        Ok(())
    }

    /// The next request handed over. When there is none, callers stop finding the stream, and `None`
    /// says that no request can reach it any more.
    async fn next_call(&mut self) -> Option<JointCall<M>> {
        if let Ok(call) = self.calls.try_recv() {
            return Some(call);
        }
        self.leave_entrance();
        self.calls.recv().await
    }

    /// Lets no further caller find the stream. A request handed over before still reaches it.
    fn leave_entrance(&mut self) {
        self.entrance = None;
        self.calls.close();
    }

    /// Tells every caller the stream still has that it ended.
    async fn fail(&mut self, asked: AskedRequests<M>, failure: Report<TransportError>) {
        self.leave_entrance();
        let failure = JointStreamFailure(StdArc::new(failure));
        if let Some(call) = asked.next_call {
            self.tell(call.answer, &failure);
        }
        for answer in asked.waiting.into_values() {
            self.tell(answer, &failure);
        }
        while let Some(call) = self.calls.recv().await {
            nervix_primitives::task::consume_budget().await;
            self.tell(call.answer, &failure);
        }
    }

    fn tell(&self, answer: oneshot::Sender<JointResult<M>>, failure: &JointStreamFailure) {
        let ended = Report::new(failure.clone()).change_context(TransportError::JointStreamEnded);
        answer
            .send(Err(RequestError::control_with_cause(
                ended,
                &self.peer,
                M::NAME,
            )))
            .means_peer_left("caller of a joint stream");
    }
}

/// The callers of one joint stream that wait for an answer, and what the peer has yet to be told of
/// their requests.
struct AskedRequests<M: InterconnectRequest> {
    unanswered: UnansweredRequests,
    /// The caller whose request is sent next.
    next_call: Option<JointCall<M>>,
    next_number: JointRequestNumber,
    /// The callers whose requests were sent, by the number that names their answer.
    waiting: BTreeMap<JointRequestNumber, oneshot::Sender<JointResult<M>>>,
    /// The requests whose callers left, until the peer is told.
    withdrawn: VecDeque<JointRequestNumber>,
    /// Whether any caller left after its request was sent.
    withdrew: bool,
}

/// What the asking end tells the peer next.
enum NextAsk<M> {
    Request {
        number: JointRequestNumber,
        message: M,
    },
    Withdrawn {
        number: JointRequestNumber,
    },
}

impl<M: InterconnectRequest> NextAsk<M> {
    fn number(&self) -> JointRequestNumber {
        match self {
            Self::Request { number, .. } | Self::Withdrawn { number } => *number,
        }
    }

    async fn encode(self, executor: &Executor) -> Result<ChargedBytes, Report<TransportError>> {
        let ask = match self {
            Self::Withdrawn { number } => JointAsk::Withdrawn { number },
            Self::Request { number, message } => {
                let payload_limit = M::CLASS.payload_limit(executor);
                let (payload, payload_charge) = message
                    .encode_rkyv(executor.clone(), M::CLASS, payload_limit)
                    .await?;
                // The frame's encoding copies the payload, whose charge is given back first, so the
                // encoding never waits for room while holding it. The stream encodes one request at
                // a time, which bounds the copy.
                drop(payload_charge);
                JointAsk::Request {
                    number,
                    request: RequestEnvelope {
                        class: M::CLASS,
                        request: M::NAME.to_string(),
                        payload,
                    },
                }
            }
        };
        wire::encode_rkyv(
            executor,
            M::CLASS.memory_class(),
            M::CLASS.control_body_limit(executor),
            ask,
        )
        .await
    }
}

/// A request that could not be encoded. Only its own caller fails.
struct RefusedRequest {
    number: JointRequestNumber,
    refusal: Report<TransportError>,
}

/// One answer as it came off the stream, decoded for its caller.
struct Answered<M: InterconnectRequest> {
    number: JointRequestNumber,
    result: JointResult<M>,
}

impl<M: InterconnectRequest> AskedRequests<M> {
    fn new(first: JointCall<M>, unanswered: UnansweredRequests) -> Self {
        Self {
            unanswered,
            next_call: Some(first),
            next_number: JointRequestNumber::FIRST,
            waiting: BTreeMap::new(),
            withdrawn: VecDeque::new(),
            withdrew: false,
        }
    }

    fn nobody_waits(&self) -> bool {
        self.next_call.is_none() && self.waiting.is_empty()
    }

    /// Whether the request of one more caller may be sent now.
    fn takes_a_call(&self) -> bool {
        if self.next_call.is_some() {
            return false;
        }
        match self.unanswered {
            UnansweredRequests::AsManyAsAsked => true,
            UnansweredRequests::AtMost(limit) => self.waiting.len() < limit.get(),
        }
    }

    /// Takes the request sent next, unless its caller left while it waited to be handed over.
    fn take(&mut self, call: JointCall<M>) {
        if !call.answer.is_closed() {
            self.next_call = Some(call);
        }
    }

    /// Withdraws the requests of the callers that left.
    fn withdraw_departed(&mut self) {
        if let Some(call) = &self.next_call
            && call.answer.is_closed()
        {
            self.next_call = None;
        }
        let departed = self
            .waiting
            .extract_if(.., |_number, answer| answer.is_closed());
        for (number, _answer) in departed {
            self.withdrawn.push_back(number);
            self.withdrew = true;
        }
    }

    /// What the peer is told next, a caller that left before a caller that asks.
    fn next_ask(&mut self) -> Option<NextAsk<M>> {
        if let Some(number) = self.withdrawn.pop_front() {
            return Some(NextAsk::Withdrawn { number });
        }
        let JointCall { message, answer } = self.next_call.take()?;
        let number = self.next_number;
        self.next_number = number.next();
        self.waiting.insert(number, answer);
        Some(NextAsk::Request { number, message })
    }

    /// Fails the caller of a request that was never sent.
    fn refuse(&mut self, refused: RefusedRequest) {
        let RefusedRequest { number, refusal } = refused;
        if let Some(caller) = self.waiting.remove(&number) {
            caller
                .send(Err(
                    refusal.change_context(RequestError::Encode { request: M::NAME })
                ))
                .means_peer_left("caller of a joint stream");
        }
    }

    /// Hands an answer to the caller of the request it names. The answer to a withdrawn request may
    /// have been on its way when its caller left, so one nobody waits for is dropped.
    fn answer(&mut self, answer: Answered<M>) -> Result<(), Report<TransportError>> {
        let Answered { number, result } = answer;
        if number >= self.next_number {
            return Err(Report::new(TransportError::Decode(
                "the peer answered a request this joint stream never carried".to_string(),
            )));
        }
        if let Some(caller) = self.waiting.remove(&number) {
            caller
                .send(result)
                .means_peer_left("caller of a joint stream");
        }
        Ok(())
    }
}

/// Writes one frame at a time in the requests' direction. Each write takes the writer and gives it
/// back, so the next one starts only after it.
struct RequestWriter<Requests> {
    executor: Executor,
    requests: Requests,
}

impl<Requests: FrameSink> RequestWriter<Requests> {
    /// Writes `ask`. A request that cannot be encoded comes back instead, and the stream goes on
    /// without it.
    async fn write<M: InterconnectRequest>(
        mut self,
        ask: NextAsk<M>,
    ) -> (Self, Result<Option<RefusedRequest>, Report<TransportError>>) {
        let number = ask.number();
        let written = match ask.encode(&self.executor).await {
            Ok(frame) => self.requests.send(frame).await.map(|()| None),
            Err(refusal) => Ok(Some(RefusedRequest { number, refusal })),
        };
        (self, written)
    }
}

/// Reads one answer at a time from the answers' direction. Each read takes the reader and gives it
/// back, so a read is never dropped halfway.
struct AnswerReader<M, Answers> {
    executor: Executor,
    peer: ClusterNodeName,
    answers: Answers,
    request: PhantomData<fn(M)>,
}

impl<M: InterconnectRequest, Answers: FrameSource> AnswerReader<M, Answers> {
    /// The next answer, or `None` once the peer ended its direction.
    async fn read(mut self) -> (Self, Result<Option<Answered<M>>, Report<TransportError>>) {
        let answer = self.next().await;
        (self, answer)
    }

    async fn next(&mut self) -> Result<Option<Answered<M>>, Report<TransportError>> {
        let Some(frame) = self.answers.next().await? else {
            return Ok(None);
        };
        let decoded = wire::decode_rkyv_payload::<JointAnswer>(
            &self.executor,
            M::CLASS.memory_class(),
            frame,
        )
        .await?;
        let (JointAnswer { number, result }, frame_charge) = decoded.into_parts();
        // The typed answer's decoding copies the payload this frame carries, so the frame's charge
        // is given back before that decoding waits for its own. The stream decodes one answer at a
        // time, which bounds the copy.
        drop(frame_charge);
        let result = match result {
            Ok(payload) => {
                let decoded =
                    M::Response::decode_rkyv(self.executor.clone(), M::CLASS, payload).await;
                match decoded {
                    Ok((response, _response_charge)) => Ok(response),
                    Err(error) => {
                        Err(error.change_context(RequestError::Decode { request: M::NAME }))
                    }
                }
            }
            Err(failure) => Err(Report::new(RequestError::RemoteRejected {
                node: self.peer.clone(),
                request: M::NAME,
                failure,
            })),
        };
        Ok(Some(Answered { number, result }))
    }
}
