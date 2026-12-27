//! The one charge of relay memory each delivery to another node takes, while it holds none of
//! the class, for everything the delivery keeps until it ends.
//!
//! Layer: data plane.
//!
//! - **Owns.** The parts of a delivery's charge (its encoded body, the records of its rows and its
//!   question to the receiver), whether the relay class can ever hold them and how many rows go at
//!   a time when it cannot, the largest charge a delivery waits for behind other work, taking the
//!   parts as one charge while the delivery holds nothing of the class, giving all of it back to
//!   take a larger one when the body outgrows its share, sending rows back for smaller deliveries
//!   when their body outgrows what this node encodes for one, counting what a part of a batch in
//!   parts holds, and the question every attempt asks in the room the charge kept for it.
//! - **Depends on.** The execution budgets, the dispatcher's record storage, the batch's Arrow body
//!   and the interconnect's relay question.
//! - **Must not know.** Branches, routes, relay units, or what a row carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every relay delivery to another node takes its one charge here"
    )
)]

use std::ops::Range;

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_execution::{AdmissionError, Charge, ChargedBytes, DataKind, Reservation};
use nervix_interconnect::{
    RelayDelivery, RelayPartsHold, RelayPartsMemory, RelayPayload, RelayQuestion,
    RelayQuestionWrite, Transport, TransportError,
};
use nervix_models::{ClusterNodeName, RemoteAckRegistration, RemoteAckTiming};
use nervix_primitives::time::{Instant, timeout_at};

use super::{
    relay_batch_parts::PARTS_OUT,
    relay_boundary::RelayDeliveryChannel,
    relay_refusal::RelayRefusal,
    relay_slicing::{EncodedRelayBody, OutboundRelayBody},
    remote_ack_owner::RemoteDispatchRegistry,
    remote_dispatch::{PendingRemoteAckDelivery, RemoteDispatchError, RemoteDispatcher},
};
use crate::{
    runtime_ack::AckSet,
    runtime_schema::{ArrowBodyError, RelayBodyWrite, batch_payload_bytes},
};

/// The question a delivery asks its receiver, kept across the delivery's attempts in the room its
/// charge took for it.
///
/// Every question of one delivery fits that room: the first one fills it exactly, a later attempt's
/// question names another position and admission, integers of a fixed width, and a part's question
/// describes fewer rows than the whole batch's.
pub(super) struct OutboundQuestion {
    /// The room, while no written question holds it.
    room: Option<Reservation>,
    /// The question written last, which holds the room.
    asked: Option<RelayQuestion>,
}

impl OutboundQuestion {
    fn new(room: Reservation) -> Self {
        Self {
            room: Some(room),
            asked: None,
        }
    }

    /// The question `payload` asks along `course`: the one written last when it names the payload's
    /// position and admission, and otherwise one written into the room the last one held, once the
    /// room comes back. Asking again with the same position and admission therefore writes nothing,
    /// and no question waits for memory others can take.
    pub(super) async fn asked_by(
        &mut self,
        transport: &Transport,
        course: DeliveryCourse<'_>,
        payload: &RelayPayload,
    ) -> Result<&RelayQuestion, Report<RemoteDispatchError>> {
        let sequence = payload.delivery.sequence;
        let current = matches!(&self.asked, Some(question) if question.asks_for(payload));
        if !current {
            if let Some(earlier) = self.asked.take() {
                // The room comes back once no send holds the last question: at once, unless the
                // transport is still letting go of bytes of it that it sent.
                let room = course.room_back(earlier.into_room(), sequence).await?;
                self.room = Some(room);
            }
            // A failed write, or a room that did not come back in time, ended the delivery, which
            // asks nothing more; the room went back to its class.
            let room = self
                .room
                .take()
                .ok_or_else(|| Report::new(course.send_failed()))?;
            let written = transport
                .relay_question(payload, room)
                .await
                .change_context(course.send_failed())?;
            let failure = match written {
                RelayQuestionWrite::Asked(question) => {
                    let asked: &RelayQuestion = self.asked.insert(question);
                    return Ok(asked);
                }
                // A question that describes more rows than this node writes in one message sends
                // its batch in parts, whose questions the room keeps holding.
                RelayQuestionWrite::TooLong { room, limit } => {
                    self.room = Some(room);
                    Report::new(TransportError::RelayRowDescriptions { limit }).change_context(
                        RemoteDispatchError::DescriptionLimit {
                            target: course.node.clone(),
                            limited_by: transport.node_id().clone(),
                        },
                    )
                }
                RelayQuestionWrite::Short { room, needed } => {
                    self.room = Some(room);
                    let exhausted = AdmissionError::BudgetExhausted {
                        class: Charge::Data(DataKind::Transfer).as_str(),
                        requested: needed,
                    };
                    Report::new(exhausted).change_context(course.send_failed())
                }
            };
            return Err(failure);
        }
        self.asked
            .as_ref()
            .ok_or_else(|| Report::new(course.send_failed()))
    }
}

/// Where one delivery goes and what bounds it.
#[derive(Clone, Copy)]
pub(super) struct DeliveryCourse<'a> {
    pub(super) node: &'a ClusterNodeName,
    /// The channel the delivery holds, whose end, or its producer's, ends the delivery.
    pub(super) channel: RelayDeliveryChannel<'a>,
    /// The delivery's bound, which its wait for its charge counts towards.
    pub(super) deadline: Instant,
    pub(super) timing: RemoteAckTiming,
    /// Where the delivery counts what it takes of the relay memory, when it carries a part of a
    /// batch in parts. A batch that goes whole counts nowhere.
    pub(super) parts_memory: Option<&'a RelayPartsMemory>,
}

impl DeliveryCourse<'_> {
    /// Counts `bytes` of the relay memory as held for a batch in parts until the hold ends, when
    /// the delivery carries a part of one.
    fn hold_for_parts(self, bytes: u64) -> Option<RelayPartsHold> {
        self.parts_memory.map(|memory| memory.hold(bytes))
    }

    /// The room `returned` gives back to the delivery at the position of `sequence`, once nothing
    /// holds the bytes written into it: at once, unless the transport still holds bytes it sent
    /// from it, which it lets go of as it writes them out or as their exchange or connection ends.
    /// No other work takes the room meanwhile, so the wait is never one behind work waiting for
    /// memory. It ends with the delivery's channel or producer, and fails once the delivery's
    /// bound passes.
    pub(super) async fn room_back(
        self,
        returned: impl std::future::Future<Output = Reservation>,
        sequence: u64,
    ) -> Result<Reservation, Report<RemoteDispatchError>> {
        let waited = nervix_primitives::select! {
            biased;
            () = self.channel.cancelled() => None,
            waited = nervix_primitives::declare_timer!(
                deadline,
                "Bounds a delivery's wait for its room to come back by the delivery's operation \
                 ceiling",
                timeout_at(self.deadline, returned)
            ) => Some(waited),
        };
        match waited {
            Some(Ok(room)) => Ok(room),
            Some(Err(_)) => Err(Report::new(RemoteDispatchError::AdmissionTotalTimeout {
                target: self.node.clone(),
                timeout: self.timing.remote_relay_total_timeout,
            })),
            None => Err(Report::new(RemoteDispatchError::BranchEvicted {
                target: self.node.clone(),
                sequence,
            })),
        }
    }

    /// The failure of a send to the delivery's receiver.
    fn send_failed(self) -> RemoteDispatchError {
        RemoteDispatchError::Send {
            target: self.node.clone(),
        }
    }
}

/// What a delivery's payload is, once its body is encoded and its records are stored: the payload
/// at a channel position carrying the given rows of the sender's batch, the body they encode into
/// and the registrations they carry.
pub(super) type PayloadOf<'a> = dyn Fn(
        Range<usize>,
        EncodedRelayBody,
        Vec<Option<RemoteAckRegistration>>,
        RelayDelivery,
    ) -> RelayPayload
    + Send
    + Sync
    + 'a;

/// The position a delivery's question is counted at before the delivery takes one. A position is
/// integers of a fixed width, so the question at any position takes as many bytes; this one never
/// leaves the count.
const COUNTED_POSITION: RelayDelivery = RelayDelivery {
    channel_incarnation: [0; 16],
    sequence: 0,
};

/// A delivery ready to be sent: its payload, the records of its rows stored in its charge, and the
/// room its questions are written in.
pub(super) struct PreparedDelivery {
    pub(super) payload: RelayPayload,
    /// The records of the rows, when the delivery reports acknowledgements to their sources.
    pub(super) records: Option<PendingRemoteAckDelivery>,
    pub(super) question: OutboundQuestion,
    /// What the body and the question count as held for a batch in parts, until the delivery ends.
    pub(super) on_its_way: Option<RelayPartsHold>,
}

/// How preparing a delivery ended.
pub(super) enum DeliveryPreparation {
    Prepared(Box<PreparedDelivery>),
    /// The delivery's channel or producer ended while it waited for its charge or encoded its
    /// body. Nothing was stored, and the shares it was handed come back unresolved: whatever ends
    /// the delivery resolves them.
    Cancelled {
        unstored: Vec<AckSet>,
    },
    /// The delivery's rows, which are several, are too much for one delivery: its charge is larger
    /// than such a delivery waits for and the relay class had no room for it at once, or its body is
    /// longer than this node encodes for one delivery. Nothing was stored, and the shares the
    /// delivery was handed come back unresolved, for smaller deliveries of the same rows.
    TooMuchAtOnce {
        unstored: Vec<AckSet>,
    },
    /// The delivery's charge could not be taken or its records not be stored, or its body or its
    /// question could not be encoded, as `step` says. Nothing was stored, and the shares it was
    /// handed come back unresolved beside the failure.
    Failed {
        unstored: Vec<AckSet>,
        failure: Report<RemoteDispatchError>,
        step: PreparationStep,
    },
}

/// The step of a delivery's preparation that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PreparationStep {
    /// Taking the delivery's charge, or storing its records in it.
    Charge,
    /// Encoding the delivery's body, or measuring its question.
    Encoding,
}

impl PreparationStep {
    /// Why rows are refused whose delivery failed at this step.
    pub(super) fn refusal(self) -> RelayRefusal {
        match self {
            Self::Charge => RelayRefusal::RemoteAcknowledgements,
            Self::Encoding => RelayRefusal::RemoteEncoding,
        }
    }
}

/// Why a delivery's charge could not be sized.
enum UnsizedCharge {
    /// The relay class can never hold it, however long the delivery waits, so the class was asked
    /// for none of it.
    AboveClass(Report<RemoteDispatchError>),
    /// The delivery's question or its body could not be measured.
    Unmeasured(Report<RemoteDispatchError>),
}

impl UnsizedCharge {
    /// A charge of at least `requested` bytes, more than the `capacity` of the whole class.
    fn above_class(requested: u64, capacity: u64) -> Self {
        let exceeded = AdmissionError::ExceedsBudget {
            class: Charge::Data(DataKind::Transfer).as_str(),
            requested,
            capacity,
        };
        Self::AboveClass(
            Report::new(exceeded).change_context(RemoteDispatchError::CorrelationMemory),
        )
    }
}

/// The sizes of the three parts of a delivery's charge.
#[derive(Debug, Clone, Copy)]
struct ChargeParts {
    /// The estimate or the bound encoding the body starts from, or what an encoding needed.
    body: u64,
    records: u64,
    question: u64,
}

impl ChargeParts {
    /// Everything but the body.
    fn rest(self) -> Option<u64> {
        self.records.checked_add(self.question)
    }

    fn total(self) -> Option<u64> {
        self.body.checked_add(self.rest()?)
    }

    /// Everything the delivery gives back as it ends: all but the records.
    fn on_its_way(self) -> Option<u64> {
        self.body.checked_add(self.question)
    }
}

/// How taking a delivery's charge ended.
enum ChargeTaking {
    Taken(TakenCharge),
    /// The delivery's channel or producer ended first.
    Cancelled,
    /// The charge is larger than a delivery of several rows waits for, and the class had no room
    /// for it at once.
    NoRoomAtOnce,
}

/// A delivery's charge, divided between its parts.
struct TakenCharge {
    /// The body's share, `None` when the delivery keeps the body an earlier destination encoded.
    body: Option<Reservation>,
    /// The records' share, `None` when the delivery stores no records.
    records: Option<Reservation>,
    question: Reservation,
}

impl TakenCharge {
    /// Divides `charge`, which holds the records' and the question's shares of `parts` and, unless
    /// the delivery keeps a body it holds already, the body's share too.
    fn divide(
        charge: Reservation,
        parts: ChargeParts,
        with_body: bool,
    ) -> Result<Self, Report<RemoteDispatchError>> {
        let (body, rest) = if with_body {
            let (body, rest) = charge
                .split(parts.body)
                .change_context(RemoteDispatchError::CorrelationMemory)?;
            (Some(body), rest)
        } else {
            (None, charge)
        };
        let (records, question) = rest
            .split(parts.records)
            .change_context(RemoteDispatchError::CorrelationMemory)?;
        Ok(Self {
            body,
            records: (parts.records > 0).then_some(records),
            question,
        })
    }
}

impl RemoteDispatcher {
    /// Takes the one charge the delivery of `outbound`'s rows along `course` needs, while the
    /// delivery holds none of the relay class, and divides it: the encoded body, which `outbound`
    /// keeps for the rows' next destination, the records of `acks`, the shares the delivery reports
    /// to their sources, and the room the delivery's questions are written in. No step after the
    /// charge waits for relay memory, so a delivery its receiver holds back asks again without
    /// waiting, and so does a delivery asked for in parts. The delivery takes its channel position
    /// last, after every wait, so a delivery that ends before it is sent leaves the channel's
    /// sequence as it found it.
    ///
    /// A body `outbound` already holds for an earlier destination is kept only while this
    /// destination's records and question find room at once: otherwise `outbound` gives it back
    /// before the delivery waits, and the delivery encodes it again in its own charge. A body that
    /// outgrows its share gives everything back as well, before anything is stored, and the
    /// delivery waits for a charge with room for all of it. The wait for the charge ends with the
    /// delivery's channel or producer and fails once the delivery's bound passes.
    ///
    /// A delivery of several rows waits for no more than [`Self::longest_charge_waited_for`]: it
    /// takes a larger charge only when the class has room for it at once, and otherwise its rows
    /// come back for smaller deliveries. So do several rows whose body is longer than this node
    /// encodes for one delivery, whether or not it has room. Rows that found no room at their first
    /// destination and went there in smaller deliveries can find it at the next one, which gets
    /// them all the same. A charge larger than the whole class fails before the class is asked for
    /// any of it, which rows never meet that go whole only when [`Self::delivers_whole`] says so.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the delivery's owner supplies how the encoded body, the \
                                   records and the channel position become its relay payload; \
                                   it builds that value and waits for nothing")
    )]
    pub(super) async fn prepare_delivery(
        &self,
        course: DeliveryCourse<'_>,
        outbound: &mut OutboundRelayBody<'_>,
        acks: Option<Vec<AckSet>>,
        payload_of: &PayloadOf<'_>,
    ) -> DeliveryPreparation {
        let rows = outbound.rows().batch().num_rows();
        let divisible = rows > 1;
        let shares = acks.unwrap_or_default();
        let sized = self
            .size_charge(course.node, outbound, &shares, payload_of)
            .await;
        let mut parts = match sized {
            Ok(parts) => parts,
            Err(UnsizedCharge::AboveClass(failure)) => {
                return DeliveryPreparation::Failed {
                    unstored: shares,
                    failure,
                    step: PreparationStep::Charge,
                };
            }
            Err(UnsizedCharge::Unmeasured(failure)) => {
                return DeliveryPreparation::Failed {
                    unstored: shares,
                    failure,
                    step: PreparationStep::Encoding,
                };
            }
        };
        let reports = !shares.is_empty();
        loop {
            nervix_primitives::task::consume_budget().await;
            // A part counts from before it asks for its charge, since what the class has for it
            // goes to no delivery that asks later.
            let records_in_parts = course.hold_for_parts(parts.records);
            let on_its_way = course.hold_for_parts(
                parts
                    .on_its_way()
                    .assured("two shares of a charge the class can hold fit in u64"),
            );
            let charge = match self.take_charge(course, outbound, parts, &shares).await {
                Ok(ChargeTaking::Taken(charge)) => charge,
                Ok(ChargeTaking::Cancelled) => {
                    return DeliveryPreparation::Cancelled { unstored: shares };
                }
                Ok(ChargeTaking::NoRoomAtOnce) => {
                    return DeliveryPreparation::TooMuchAtOnce { unstored: shares };
                }
                Err(failure) => {
                    return DeliveryPreparation::Failed {
                        unstored: shares,
                        failure,
                        step: PreparationStep::Charge,
                    };
                }
            };
            let TakenCharge {
                body,
                records,
                question,
            } = charge;
            if let Some(room) = body {
                let encoding = outbound.encode_within(self, course.channel.executor(), room);
                match course.channel.while_producer_lives(encoding).await {
                    None => return DeliveryPreparation::Cancelled { unstored: shares },
                    Some(Ok(RelayBodyWrite::Written { body, room })) => outbound.keep(body, room),
                    Some(Ok(RelayBodyWrite::Short { needed })) => {
                        // Nothing is stored yet, so the delivery gives back the rest of its charge
                        // and waits, holding nothing, for a charge its whole body fits.
                        drop((records, question));
                        parts.body = needed;
                        continue;
                    }
                    Some(Err(error)) => {
                        if divisible
                            && let ArrowBodyError::EncodedPastLimit { .. } = error.current_context()
                        {
                            return DeliveryPreparation::TooMuchAtOnce { unstored: shares };
                        }
                        return DeliveryPreparation::Failed {
                            unstored: shares,
                            failure: error.change_context(RemoteDispatchError::Send {
                                target: course.node.clone(),
                            }),
                            step: PreparationStep::Encoding,
                        };
                    }
                }
            }
            let body = outbound
                .held()
                .verified("the body was encoded above or kept from an earlier destination");
            let registrations = match records {
                None => vec![None; rows],
                Some(room) => {
                    let stored = self.registry.store_charged_acks(
                        course.node.clone(),
                        shares,
                        room,
                        records_in_parts,
                        course.timing,
                    );
                    match stored {
                        Ok(ids) => ids
                            .into_iter()
                            .map(|id| id.map(|id| self.registration(id)))
                            .collect(),
                        Err(failure) => {
                            return DeliveryPreparation::Failed {
                                unstored: Vec::new(),
                                failure,
                                step: PreparationStep::Charge,
                            };
                        }
                    }
                }
            };
            let records = reports.then(|| {
                PendingRemoteAckDelivery::new(self.registry.clone(), registrations.clone())
            });
            // The body's charge is its own length now, whatever its share was.
            drop(on_its_way);
            let body_bytes: u64 = body.batch_ipc.len().arch_into();
            let on_its_way = course.hold_for_parts(
                body_bytes
                    .checked_add(question.bytes())
                    .assured("two charges the class holds fit in u64"),
            );
            let delivery = course.channel.slot.next_delivery_with_policy(course.timing);
            return DeliveryPreparation::Prepared(Box::new(PreparedDelivery {
                payload: payload_of(outbound.range(), body, registrations, delivery),
                records,
                question: OutboundQuestion::new(question),
                on_its_way,
            }));
        }
    }

    /// Whether the relay class can hold everything `outbound`'s rows take on their way to `node`,
    /// whose sources wait for the acknowledgement shares `shares`. Rows it can never hold go to
    /// `node` in parts of [`Self::rows_in_a_part`] rows, each once at most one part before it still
    /// has rows to be answered.
    ///
    /// Rows that could not be measured are not divided: their delivery meets the reason and answers
    /// for it.
    pub(super) async fn delivers_whole(
        &self,
        node: &ClusterNodeName,
        outbound: &OutboundRelayBody<'_>,
        shares: &[AckSet],
        payload_of: &PayloadOf<'_>,
    ) -> bool {
        if outbound.rows().batch().num_rows() <= self.rows_always_held(node) {
            return true;
        }
        match self.size_charge(node, outbound, shares, payload_of).await {
            Ok(_) | Err(UnsizedCharge::Unmeasured(_)) => true,
            Err(UnsizedCharge::AboveClass(_)) => false,
        }
    }

    /// How many rows on their way to `node` the relay class can hold whatever they carry: it holds
    /// the records of so many beside the longest question and the longest body this node writes.
    fn rows_always_held(&self, node: &ClusterNodeName) -> usize {
        let executor = self.executor();
        let longest = executor.limits().relay_encoded_bytes.as_u64();
        let capacity = executor
            .data_limits()
            .ceiling(DataKind::Transfer)
            .assured("Data and the Transfer Extra add up to a byte count");
        let Some(beside_the_question) = capacity.checked_sub(longest) else {
            return 0;
        };
        let Some(beside_the_body) = beside_the_question.checked_sub(longest) else {
            return 0;
        };
        RemoteDispatchRegistry::rows_recorded_within([node], beside_the_body)
    }

    /// How many rows of a batch this node can never hold whole go to `receivers` in one part: as
    /// many as have their records for all of the receivers in their share of the memory one
    /// delivery may wait for, which the parts that are out at once divide, and at least one, since a
    /// delivery carries no fewer.
    ///
    /// The records of a part are out until its receivers answered for every row. As small as this,
    /// those of all the parts that are out leave the rest of the class to the deliveries other nodes
    /// send this one meanwhile, the parts' own rows included when their way leads back here.
    pub(super) fn rows_in_a_part<'n>(
        &self,
        receivers: impl IntoIterator<Item = &'n ClusterNodeName>,
    ) -> usize {
        let room = self.longest_charge_waited_for() / PARTS_OUT;
        RemoteDispatchRegistry::rows_recorded_within(receivers, room).max(1)
    }

    /// The largest charge a delivery of several rows waits for behind other work: what this node
    /// takes to decode one batch another node sends it, beside the batch's body.
    ///
    /// The charge at the head of the class's queue takes every byte that comes free and keeps back
    /// all that is behind it, work included that has to finish before it gives back what it holds.
    /// So a delivery waits there for no more than comes free without any such work. The node was
    /// charged this much, beside what it keeps of the rows, for every batch it took in, and has it
    /// back once the batch is decoded, however many of the rows it has yet to work through.
    fn longest_charge_waited_for(&self) -> u64 {
        self.executor()
            .limits()
            .relay_decoding_bytes()
            .assured("a node starts only with relay limits whose sum fits in u64")
    }

    /// The sizes of the one charge the delivery of `outbound`'s rows to `node` takes, whose
    /// sources wait for the acknowledgement shares `shares`.
    ///
    /// What a body takes is known only once it is encoded. As long as the class leaves room for the
    /// longest body this node writes beside the rest of the charge, the body's share is the estimate
    /// encoding starts from: a body that needs more is encoded again, and its charge still fits.
    /// Otherwise the body's share is its bound, counted from its rows, so a charge the class can
    /// hold is told from one it never can before the delivery waits for either.
    ///
    /// The estimate counts the buffers behind the rows, all of them even when the rows are a part
    /// of the batch the buffers were made for. So a charge above
    /// [`Self::longest_charge_waited_for`] takes no more for its body than the bound, and rows go
    /// in smaller deliveries only for room they need themselves.
    async fn size_charge(
        &self,
        node: &ClusterNodeName,
        outbound: &OutboundRelayBody<'_>,
        shares: &[AckSet],
        payload_of: &PayloadOf<'_>,
    ) -> Result<ChargeParts, UnsizedCharge> {
        let executor = self.executor();
        let capacity = executor
            .data_limits()
            .ceiling(DataKind::Transfer)
            .assured("Data and the Transfer Extra add up to a byte count");
        let records = match RemoteDispatchRegistry::record_storage_bytes(node, shares) {
            Ok(records) => records.unwrap_or(0),
            // One delivery does not number so many records, which a smaller one does.
            Err(failure) => return Err(UnsizedCharge::AboveClass(failure)),
        };
        if records > capacity {
            return Err(UnsizedCharge::above_class(records, capacity));
        }
        let send_failed = || RemoteDispatchError::Send {
            target: node.clone(),
        };
        let question = self
            .question_len(outbound, shares, payload_of)
            .await
            .map_err(|failure| UnsizedCharge::Unmeasured(failure.change_context(send_failed())))?;
        let rest = records
            .checked_add(question)
            .assured("records within the class and one message fit in u64");
        let Some(left) = capacity.checked_sub(rest) else {
            return Err(UnsizedCharge::above_class(rest, capacity));
        };
        let holds_any_body = executor.limits().relay_encoded_bytes.as_u64() <= left;
        let estimate = outbound.estimate(executor);
        let estimated = rest
            .checked_add(estimate)
            .assured("records within the class and two messages fit in u64");
        if holds_any_body && estimated <= self.longest_charge_waited_for() {
            return Ok(ChargeParts {
                body: estimate,
                records,
                question,
            });
        }
        let bound = outbound
            .bound(executor)
            .map_err(|failure| UnsizedCharge::Unmeasured(failure.change_context(send_failed())))?;
        if bound > left {
            let requested = rest
                .checked_add(bound)
                .assured("records within the class and two messages fit in u64");
            return Err(UnsizedCharge::above_class(requested, capacity));
        }
        let body = if holds_any_body {
            estimate.min(bound)
        } else {
            bound
        };
        Ok(ChargeParts {
            body,
            records,
            question,
        })
    }

    /// The room the questions of `outbound`'s delivery take: the bytes of one about its rows,
    /// with registrations of the rows `shares` covers and an admission, counted before any of them
    /// exists, and no more than this node writes in one message. Registrations and positions are
    /// integers of a fixed width, so the ones this node hands out later take exactly as many bytes
    /// as the ones counted here, and so does the body's length.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the delivery's owner supplies how a body, records and a \
                                   channel position become its relay payload; it builds the \
                                   value whose question is counted and waits for nothing")
    )]
    async fn question_len(
        &self,
        outbound: &OutboundRelayBody<'_>,
        shares: &[AckSet],
        payload_of: &PayloadOf<'_>,
    ) -> Result<u64, Report<TransportError>> {
        let counted = self.registration(0);
        let registrations = if shares.is_empty() {
            vec![None; outbound.rows().batch().num_rows()]
        } else {
            shares
                .iter()
                .map(|acks| (!acks.is_empty()).then(|| counted.clone()))
                .collect()
        };
        let nothing = self.executor().charge_nothing(DataKind::Transfer);
        let body = EncodedRelayBody {
            batch_ipc: ChargedBytes::from_owned(Vec::new(), nothing),
            decoded_bytes: batch_payload_bytes(outbound.rows().batch()),
        };
        let mut payload = payload_of(outbound.range(), body, registrations, COUNTED_POSITION);
        payload.admission = Some(counted);
        let len = self.interconnect.relay_question_len(&payload).await?;
        // A question longer than this node writes in one message is never written whole: its batch
        // goes in parts, each described by a question no longer than that, so no question of the
        // delivery needs more room.
        let limit = self.executor().limits().relay_encoded_bytes.as_u64();
        Ok(len.min(limit))
    }

    /// Takes the charge `parts` make up, while the delivery holds none of the relay class, and
    /// divides it. A body `outbound` holds already needs no share as long as the rest finds room at
    /// once beside it; otherwise `outbound` gives it back and the charge takes room for it too.
    ///
    /// The delivery waits for its charge behind the work that asked before it, unless the charge is
    /// larger than [`Self::longest_charge_waited_for`] and the rows can go in smaller deliveries.
    /// The rows a smaller one has no place for are an extra: they go along only while that takes no
    /// turn from work that waits.
    async fn take_charge(
        &self,
        course: DeliveryCourse<'_>,
        outbound: &mut OutboundRelayBody<'_>,
        parts: ChargeParts,
        shares: &[AckSet],
    ) -> Result<ChargeTaking, Report<RemoteDispatchError>> {
        let executor = course.channel.executor();
        let rest = parts
            .rest()
            .ok_or_else(|| Report::new(RemoteDispatchError::CorrelationMemory))?;
        if outbound.held().is_some() {
            // The body the rows' last destination encoded is an extra this destination keeps only
            // while the rest of its charge finds room at once, so a delivery never waits holding it.
            match executor.try_reserve(DataKind::Transfer, rest) {
                Ok(charge) => {
                    return TakenCharge::divide(charge, parts, false).map(ChargeTaking::Taken);
                }
                Err(_) => outbound.give_back(),
            }
        }
        if shares.iter().any(|acks| !acks.is_empty()) {
            self.fault_injection
                .fill_transfer_room_before_record_storage_if_armed(self.local_node_id(), executor);
        }
        let total = parts
            .total()
            .ok_or_else(|| Report::new(RemoteDispatchError::CorrelationMemory))?;
        let divisible = outbound.rows().batch().num_rows() > 1;
        let only_at_once = divisible && total > self.longest_charge_waited_for();
        let reserve = async {
            if only_at_once {
                executor.try_reserve(DataKind::Transfer, total)
            } else {
                executor.reserve(DataKind::Transfer, total).await
            }
        };
        let reserved = nervix_primitives::select! {
            biased;
            () = course.channel.cancelled() => return Ok(ChargeTaking::Cancelled),
            reserved = nervix_primitives::declare_timer!(
                deadline,
                "Bounds a delivery's wait for its charge by the delivery's operation ceiling",
                timeout_at(course.deadline, reserve)
            ) => reserved,
        };
        let charge = match reserved {
            // The smaller deliveries of these rows wait for their charges, so they also meet a
            // class that closed.
            Ok(Err(_)) if only_at_once => return Ok(ChargeTaking::NoRoomAtOnce),
            Ok(charge) => charge.change_context(RemoteDispatchError::CorrelationMemory)?,
            Err(_) => {
                // Transfer work had no room for the charge within the delivery's bound.
                let exhausted = AdmissionError::BudgetExhausted {
                    class: Charge::Data(DataKind::Transfer).as_str(),
                    requested: total,
                };
                return Err(Report::new(exhausted).change_context(
                    RemoteDispatchError::AdmissionTotalTimeout {
                        target: course.node.clone(),
                        timeout: course.timing.remote_relay_total_timeout,
                    },
                ));
            }
        };
        TakenCharge::divide(charge, parts, true).map(ChargeTaking::Taken)
    }
}

#[cfg(test)]
impl RemoteDispatcher {
    /// The room of the question a delivery of `payload`, a payload its caller built whole, asks,
    /// taken at once from an idle Data total, for a test that delivers such a payload itself.
    pub(super) async fn question_room_for(&self, payload: &RelayPayload) -> OutboundQuestion {
        let mut counted = payload.clone();
        counted.admission = Some(self.registration(0));
        let len = self
            .interconnect
            .relay_question_len(&counted)
            .await
            .expect("the fixture's question is counted");
        let room = self
            .executor()
            .try_reserve(DataKind::Transfer, len)
            .expect("an idle Data total takes the fixture's question");
        OutboundQuestion::new(room)
    }
}

#[cfg(test)]
#[path = "relay_delivery_charge_tests.rs"]
pub(super) mod tests;
