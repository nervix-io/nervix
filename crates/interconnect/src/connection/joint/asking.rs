//! The asking end of a joint stream: one task sends its lane's calls and hands each caller the
//! answer to its own.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Opening the stream for its first caller, the numbers of the calls it sends, telling
//!   the peer which callers stopped waiting, handing every answer to its caller, and when the stream
//!   takes no more calls and ends.
//! - **Depends on.** The parent module's entrance and carrier, the bounded wire codecs and execution
//!   admission.
//! - **Must not know.** HTTP/2, why a caller asks or stops waiting, or when it asks again.
//!
//! The task never waits for one caller's answer before it sends another caller's request. It writes
//! one frame at a time and reads and decodes one answer at a time, so a stream holds the memory of
//! one request and one answer however many it carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::collections::{BTreeMap, VecDeque};

use error_stack::Report;
use futures_util::future::OptionFuture;
use meticulous::OptionExt as _;
use nervix_execution::{ChargedBytes, Executor, MemoryClass};
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::{Arc, CancellationToken, Notify, StdArc, mpsc, oneshot};
use nervix_recovery::{Discarded as _, NoReceiver as _};

use super::{
    DeliverFuture, EntrancePlace, FrameSink, FrameSource, JointCall, JointCarrier, JointConnection,
    JointStream, JointStreamFailure, JointStreamKey, JointStreams, OpenedJointStream,
    RequestEncoder, ResponseDeliverer,
};
use crate::{
    ControlEnvelope, PoolClass, RelayAdmissionStatus, RelayDelivery, RequestError, TransportError,
    connection::{OutboundRelayKey, RelayPeerOwner},
    request::RemoteRequestFailure,
    wire::{
        self, JointAnswer, JointAsk, JointRequestNumber, RelayAdmissionRequest,
        RelayAdmissionResponse,
    },
};

/// The task of one joint stream on the node that asks.
pub(super) struct AskingTask {
    /// Held while callers find the stream. It goes before the queue closes, so a caller whose
    /// operation the queue no longer takes does not find this stream again.
    entrance: Option<EntrancePlace>,
    calls: mpsc::Receiver<JointCall>,
    departures: Arc<Notify>,
    peer: ClusterNodeName,
    class: PoolClass,
    executor: Executor,
    stopping: CancellationToken,
}

impl AskingTask {
    pub(super) fn new(
        streams: JointStreams,
        key: JointStreamKey,
        calls: mpsc::Receiver<JointCall>,
        departures: Arc<Notify>,
    ) -> Self {
        let peer = key.peer.clone();
        let class = key.class;
        Self {
            calls,
            departures,
            peer,
            class,
            executor: streams.shared.executor.clone(),
            stopping: streams.shared.stopping.clone(),
            entrance: Some(EntrancePlace { streams, key }),
        }
    }

    /// Opens the stream for `first` and serves every caller that finds it, until no caller can find
    /// it any more and each has its answer.
    pub(super) async fn run<C: JointCarrier>(mut self, carrier: C, first: JointCall) {
        let stopping = self.stopping.clone();
        nervix_primitives::select! {
            biased;
            // The transport ends every caller's wait as it stops, so nobody waits for what this
            // drops.
            _ = stopping.cancelled() => {}
            () = self.serve(carrier, first) => {}
        }
    }

    async fn serve<C: JointCarrier>(&mut self, carrier: C, first: JointCall) {
        let mut asked = AskedRequests::new(first);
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
        asked: &mut AskedRequests,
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

    /// Carries calls and answers until nobody waits for one and no caller finds the stream.
    async fn converse<Answers: FrameSource>(
        &mut self,
        requests: impl FrameSink,
        answers: Answers,
        connection: &impl JointConnection,
        asked: &mut AskedRequests,
    ) -> Result<(), Report<TransportError>> {
        let reader = AnswerReader {
            executor: self.executor.clone(),
            class: self.class,
            answers,
        };
        let reading = OptionFuture::from(Some(reader.read()));
        tokio::pin!(reading);
        let mut parked_reader: Option<AnswerReader<Answers>> = None;
        let decoding: OptionFuture<DeliverFuture> = OptionFuture::from(None);
        tokio::pin!(decoding);
        let writing = OptionFuture::from(None);
        tokio::pin!(writing);
        // The writer rests here while no frame is being written.
        let mut resting = Some(RequestWriter {
            executor: self.executor.clone(),
            class: self.class,
            requests,
        });
        let mut calls_may_come = true;
        loop {
            nervix_primitives::task::consume_budget().await;
            if asked.nobody_waits() && parked_reader.is_none() {
                let Some(call) = self.next_call().await else {
                    break;
                };
                asked.take(call);
                continue;
            }
            if let Some(writer) = resting.take() {
                let mut sent_frame = None;
                loop {
                    match asked.next_ask(&self.peer, connection) {
                        NextAskOutcome::Send(ask) => {
                            sent_frame = Some(ask);
                            break;
                        }
                        NextAskOutcome::AnsweredLocally => {
                            if asked.nobody_waits() {
                                break;
                            }
                        }
                        NextAskOutcome::Idle => break,
                    }
                }
                match sent_frame {
                    Some(ask) => {
                        // A connection that is being replaced still carries this call, and the
                        // ones after it travel on the next connection.
                        if !connection.takes_new_streams() {
                            self.leave_entrance();
                        }
                        #[cfg(feature = "testing")]
                        if let NextAsk::Request { encoder, .. } = &ask {
                            connection
                                .break_armed_link_for_test(&self.peer, encoder.name())
                                .await;
                        }
                        writing.set(Some(writer.write(ask)).into());
                    }
                    None => {
                        resting = Some(writer);
                        if asked.nobody_waits() && parked_reader.is_none() {
                            continue;
                        }
                    }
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
                Some(()) = &mut decoding, if parked_reader.is_some() => {
                    decoding.set(None.into());
                    let reader = parked_reader
                        .take()
                        .verified("a parked reader waits for its one active decoding");
                    reading.set(Some(reader.read()).into());
                }
                Some((reader, answer)) = &mut reading, if parked_reader.is_none() => {
                    reading.set(None.into());
                    let Some(answer) = answer? else {
                        return Err(Report::new(TransportError::Decode(
                            "the peer ended a joint stream that still owed answers".to_string(),
                        )));
                    };
                    match asked.deliver_answer(answer, &self.executor, &self.peer, connection)? {
                        Some(deliver) => {
                            parked_reader = Some(reader);
                            decoding.set(Some(deliver).into());
                        }
                        None => {
                            reading.set(Some(reader.read()).into());
                        }
                    }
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
            if let Some((_reader, end)) = reading.await {
                end.map(|_no_answer| ())?;
            }
            Ok::<(), Report<TransportError>>(())
        };
        closing
            .await
            .discarded("every caller has its answer, so a stream that breaks now costs nobody");
        Ok(())
    }

    /// The next call handed over. When there is none, callers stop finding the stream, and `None`
    /// says that no call can reach it any more.
    async fn next_call(&mut self) -> Option<JointCall> {
        if let Ok(call) = self.calls.try_recv() {
            return Some(call);
        }
        self.leave_entrance();
        self.calls.recv().await
    }

    /// Lets no further caller find the stream. A call handed over before still reaches it.
    fn leave_entrance(&mut self) {
        self.entrance = None;
        self.calls.close();
    }

    /// Tells every caller the stream still has that it ended.
    async fn fail(&mut self, asked: AskedRequests, failure: Report<TransportError>) {
        self.leave_entrance();
        let failure = JointStreamFailure(StdArc::new(failure));
        if let Some(call) = asked.next_call {
            self.fail_call(call, &failure);
        }
        for waiting in asked.waiting.into_values() {
            self.fail_waiting(waiting, &failure);
        }
        while let Some(call) = self.calls.recv().await {
            nervix_primitives::task::consume_budget().await;
            self.fail_call(call, &failure);
        }
    }

    fn fail_call(&self, call: JointCall, failure: &JointStreamFailure) {
        let ended = Report::new(failure.clone()).change_context(TransportError::JointStreamEnded);
        match call {
            JointCall::Request {
                name, deliverer, ..
            } => {
                deliverer.fail(RequestError::control_with_cause(ended, &self.peer, name));
            }
            JointCall::Control { answer, .. } => {
                answer
                    .send(Err(ended))
                    .means_peer_left("caller of a joint stream");
            }
            JointCall::RelayAdmission { answer, .. } => {
                answer
                    .send(Err(ended))
                    .means_peer_left("caller of a joint stream");
            }
        }
    }

    fn fail_waiting(&self, waiting: WaitingCaller, failure: &JointStreamFailure) {
        let ended = Report::new(failure.clone()).change_context(TransportError::JointStreamEnded);
        match waiting {
            WaitingCaller::Request { name, deliverer } => {
                deliverer.fail(RequestError::control_with_cause(ended, &self.peer, name));
            }
            WaitingCaller::Control { answer } => {
                answer
                    .send(Err(ended))
                    .means_peer_left("caller of a joint stream");
            }
            WaitingCaller::RelayAdmission { answer, .. } => {
                answer
                    .send(Err(ended))
                    .means_peer_left("caller of a joint stream");
            }
        }
    }
}

/// One caller waiting for its numbered answer on the joint stream.
enum WaitingCaller {
    Request {
        name: &'static str,
        deliverer: Box<dyn ResponseDeliverer>,
    },
    Control {
        answer: oneshot::Sender<Result<(), Report<TransportError>>>,
    },
    RelayAdmission {
        delivery: RelayDelivery,
        receiver_epoch: u64,
        answer: oneshot::Sender<Result<RelayAdmissionStatus, Report<TransportError>>>,
    },
}

impl WaitingCaller {
    fn is_closed(&self) -> bool {
        match self {
            Self::Request { deliverer, .. } => deliverer.is_closed(),
            Self::Control { answer } => answer.is_closed(),
            Self::RelayAdmission { answer, .. } => answer.is_closed(),
        }
    }
}

/// The callers of one joint stream that wait for an answer, and what the peer has yet to be told of
/// their operations.
struct AskedRequests {
    /// The caller whose operation is sent next.
    next_call: Option<JointCall>,
    next_number: JointRequestNumber,
    /// The callers whose operations were sent, by the number that names their answer.
    waiting: BTreeMap<JointRequestNumber, WaitingCaller>,
    /// The operations whose callers left, until the peer is told.
    withdrawn: VecDeque<JointRequestNumber>,
    /// Whether any caller left after its operation was sent.
    withdrew: bool,
}

enum NextAskOutcome {
    Send(NextAsk),
    AnsweredLocally,
    Idle,
}

/// What the asking end tells the peer next.
enum NextAsk {
    Request {
        number: JointRequestNumber,
        encoder: Box<dyn RequestEncoder>,
    },
    Control {
        number: JointRequestNumber,
        control: Box<ControlEnvelope>,
    },
    RelayAdmission {
        number: JointRequestNumber,
        cancel: bool,
        request: RelayAdmissionRequest,
    },
    Withdrawn {
        number: JointRequestNumber,
    },
}

impl NextAsk {
    fn number(&self) -> JointRequestNumber {
        match self {
            Self::Request { number, .. }
            | Self::Control { number, .. }
            | Self::RelayAdmission { number, .. }
            | Self::Withdrawn { number } => *number,
        }
    }

    async fn encode(
        self,
        executor: &Executor,
        class: PoolClass,
    ) -> Result<ChargedBytes, Report<TransportError>> {
        let ask = match self {
            Self::Withdrawn { number } => JointAsk::Withdrawn { number },
            Self::Request {
                number, encoder, ..
            } => {
                let request = encoder.encode(executor.clone()).await?;
                JointAsk::Request { number, request }
            }
            Self::Control { number, control } => JointAsk::Control {
                number,
                control: *control,
            },
            Self::RelayAdmission {
                number,
                cancel,
                request,
            } => JointAsk::RelayAdmission {
                number,
                cancel,
                request,
            },
        };
        wire::encode_rkyv(
            executor,
            class.memory_class(),
            class.control_body_limit(executor),
            ask,
        )
        .await
    }
}

/// A call that could not be encoded. Only its own caller fails.
struct RefusedRequest {
    number: JointRequestNumber,
    refusal: Report<TransportError>,
}

impl AskedRequests {
    fn new(first: JointCall) -> Self {
        Self {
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

    /// Whether the operation of one more caller may be taken from the entrance now.
    fn takes_a_call(&self) -> bool {
        self.next_call.is_none()
    }

    /// Takes the call sent next, unless its caller left while it waited to be handed over.
    fn take(&mut self, call: JointCall) {
        if !call.is_closed() {
            self.next_call = Some(call);
        }
    }

    /// Withdraws the operations of the callers that left.
    fn withdraw_departed(&mut self) {
        if let Some(call) = &self.next_call
            && call.is_closed()
        {
            self.next_call = None;
        }
        let departed = self
            .waiting
            .extract_if(.., |_number, caller| caller.is_closed());
        for (number, _caller) in departed {
            self.withdrawn.push_back(number);
            self.withdrew = true;
        }
    }

    /// What the peer is told next, a caller that left before a caller that asks.
    fn next_ask(
        &mut self,
        peer: &ClusterNodeName,
        connection: &impl JointConnection,
    ) -> NextAskOutcome {
        if let Some(number) = self.withdrawn.pop_front() {
            return NextAskOutcome::Send(NextAsk::Withdrawn { number });
        }
        let Some(call) = self.next_call.take() else {
            return NextAskOutcome::Idle;
        };
        if call.is_closed() {
            return NextAskOutcome::AnsweredLocally;
        }
        match call {
            JointCall::Request {
                name,
                expected_epoch,
                encoder,
                deliverer,
            } => {
                if let Some(expected) = expected_epoch {
                    let actual = connection.peer_epoch();
                    if expected != actual {
                        deliverer.fail(Report::new(RequestError::PeerProcessChanged {
                            node: peer.clone(),
                            request: name,
                            expected,
                            actual,
                        }));
                        return NextAskOutcome::AnsweredLocally;
                    }
                }
                let number = self.next_number;
                self.next_number = number.next();
                self.waiting
                    .insert(number, WaitingCaller::Request { name, deliverer });
                NextAskOutcome::Send(NextAsk::Request { number, encoder })
            }
            JointCall::Control { control, answer } => {
                let number = self.next_number;
                self.next_number = number.next();
                self.waiting
                    .insert(number, WaitingCaller::Control { answer });
                NextAskOutcome::Send(NextAsk::Control { number, control })
            }
            JointCall::RelayAdmission {
                cancel,
                sender_epoch,
                delivery,
                timing,
                answer,
            } => {
                let relay_owner = connection
                    .relay_owner()
                    .assured("a leased connection completed its authenticated binding");
                let outbound_key = OutboundRelayKey {
                    peer_node_id: peer.clone(),
                    delivery,
                };
                let receiver_epoch = relay_owner
                    .outbound_epoch(&outbound_key)
                    .unwrap_or(connection.peer_epoch());
                if receiver_epoch != connection.peer_epoch() {
                    relay_owner.retire_outbound(&outbound_key);
                    answer
                        .send(Ok(RelayAdmissionStatus::Indeterminate))
                        .means_peer_left("caller of a joint stream");
                    return NextAskOutcome::AnsweredLocally;
                }
                let number = self.next_number;
                self.next_number = number.next();
                self.waiting.insert(
                    number,
                    WaitingCaller::RelayAdmission {
                        delivery,
                        receiver_epoch,
                        answer,
                    },
                );
                NextAskOutcome::Send(NextAsk::RelayAdmission {
                    number,
                    cancel,
                    request: RelayAdmissionRequest {
                        sender_epoch,
                        receiver_epoch,
                        delivery,
                        ack_timing: timing,
                    },
                })
            }
        }
    }

    /// Fails the caller of an operation that was never sent.
    fn refuse(&mut self, refused: RefusedRequest) {
        let RefusedRequest { number, refusal } = refused;
        let Some(caller) = self.waiting.remove(&number) else {
            return;
        };
        match caller {
            WaitingCaller::Request { name, deliverer } => {
                deliverer.fail(refusal.change_context(RequestError::Encode { request: name }));
            }
            WaitingCaller::Control { answer } => {
                answer
                    .send(Err(refusal))
                    .means_peer_left("caller of a joint stream");
            }
            WaitingCaller::RelayAdmission { answer, .. } => {
                answer
                    .send(Err(refusal))
                    .means_peer_left("caller of a joint stream");
            }
        }
    }

    /// Prepares delivery of `answer` to the caller it names. Returns `Some(future)` when decoding
    /// must run asynchronously before the next answer frame is read, or `None` when delivered
    /// immediately (or dropped because the caller withdrew).
    fn deliver_answer(
        &mut self,
        answer: JointAnswer,
        executor: &Executor,
        peer: &ClusterNodeName,
        connection: &impl JointConnection,
    ) -> Result<Option<DeliverFuture>, Report<TransportError>> {
        let JointAnswer { number, result } = answer;
        if number >= self.next_number {
            return Err(Report::new(TransportError::Decode(
                "the peer answered a request this joint stream never carried".to_string(),
            )));
        }
        let Some(caller) = self.waiting.remove(&number) else {
            return Ok(None);
        };
        if caller.is_closed() {
            return Ok(None);
        }
        match caller {
            WaitingCaller::Request { deliverer, .. } => Ok(Some(deliverer.deliver(
                executor.clone(),
                peer.clone(),
                result,
            ))),
            WaitingCaller::Control { answer } => {
                let outcome = match result {
                    Ok(_) => Ok(()),
                    Err(failure) => Err(Report::new(TransportError::RemoteRejected {
                        status: failure.status().as_u16(),
                        message: failure.to_string(),
                    })),
                };
                answer
                    .send(outcome)
                    .means_peer_left("caller of a joint stream");
                Ok(None)
            }
            WaitingCaller::RelayAdmission {
                delivery,
                receiver_epoch,
                answer,
            } => {
                let relay_owner = StdArc::clone(
                    connection
                        .relay_owner()
                        .assured("a leased connection completed its authenticated binding"),
                );
                let executor = executor.clone();
                let peer = peer.clone();
                Ok(Some(Box::pin(deliver_relay_admission(
                    executor,
                    peer,
                    relay_owner,
                    delivery,
                    receiver_epoch,
                    result,
                    answer,
                ))))
            }
        }
    }
}

async fn deliver_relay_admission(
    executor: Executor,
    peer: ClusterNodeName,
    relay_owner: StdArc<RelayPeerOwner>,
    delivery: RelayDelivery,
    receiver_epoch: u64,
    result: Result<Vec<u8>, RemoteRequestFailure>,
    answer: oneshot::Sender<Result<RelayAdmissionStatus, Report<TransportError>>>,
) {
    let outbound_key = OutboundRelayKey {
        peer_node_id: peer,
        delivery,
    };
    let outcome = match result {
        Ok(payload) => match wire::decode_rkyv_payload::<RelayAdmissionResponse>(
            &executor,
            MemoryClass::Management,
            payload,
        )
        .await
        {
            Ok(decoded) => {
                let response = decoded.into_value();
                if response.receiver_epoch != receiver_epoch {
                    relay_owner.retire_outbound(&outbound_key);
                    Ok(RelayAdmissionStatus::Indeterminate)
                } else {
                    if response.status.is_terminal()
                        || matches!(
                            &response.status,
                            RelayAdmissionStatus::Unknown | RelayAdmissionStatus::Indeterminate
                        )
                    {
                        relay_owner.retire_outbound(&outbound_key);
                    }
                    Ok(response.status)
                }
            }
            Err(error) => Err(error),
        },
        Err(failure) => Err(Report::new(TransportError::RemoteRejected {
            status: failure.status().as_u16(),
            message: failure.to_string(),
        })),
    };
    answer
        .send(outcome)
        .means_peer_left("caller of a joint stream");
}

/// Writes one frame at a time in the requests' direction. Each write takes the writer and gives it
/// back, so the next one starts only after it.
struct RequestWriter<Requests> {
    executor: Executor,
    class: PoolClass,
    requests: Requests,
}

impl<Requests: FrameSink> RequestWriter<Requests> {
    /// Writes `ask`. A request that cannot be encoded comes back instead, and the stream goes on
    /// without it.
    async fn write(
        mut self,
        ask: NextAsk,
    ) -> (Self, Result<Option<RefusedRequest>, Report<TransportError>>) {
        let number = ask.number();
        let written = match ask.encode(&self.executor, self.class).await {
            Ok(frame) => self.requests.send(frame).await.map(|()| None),
            Err(refusal) => Ok(Some(RefusedRequest { number, refusal })),
        };
        (self, written)
    }
}

/// Reads one answer frame at a time from the answers' direction. Each read takes the reader and
/// gives it back, so a read is never dropped halfway.
struct AnswerReader<Answers> {
    executor: Executor,
    class: PoolClass,
    answers: Answers,
}

impl<Answers: FrameSource> AnswerReader<Answers> {
    /// The next answer, or `None` once the peer ended its direction.
    async fn read(mut self) -> (Self, Result<Option<JointAnswer>, Report<TransportError>>) {
        let answer = self.next().await;
        (self, answer)
    }

    async fn next(&mut self) -> Result<Option<JointAnswer>, Report<TransportError>> {
        let Some(frame) = self.answers.next().await? else {
            return Ok(None);
        };
        let decoded = wire::decode_rkyv_payload::<JointAnswer>(
            &self.executor,
            self.class.memory_class(),
            frame,
        )
        .await?;
        // The typed answer's decoding copies the payload this frame carries, so the frame's charge
        // is given back before that decoding waits for its own. The stream decodes one answer at a
        // time, which bounds the copy.
        let (answer, frame_charge) = decoded.into_parts();
        drop(frame_charge);
        Ok(Some(answer))
    }
}
