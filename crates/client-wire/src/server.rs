//! Server frames: replies that answer requests, the parts of replies too large for one frame, and
//! unsolicited messages.
//!
//! A reply always names the request it answers, and an unsolicited message never names one, so a
//! client can route every frame without guessing which waiter it belongs to.

use error_stack::Report;
use meticulous::OptionExt as _;

use crate::{
    choice::ChoiceOutcome,
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError},
    command::{AttachOutcome, CommandOutcome},
    common::RequestId,
    consumer::{
        CloseEmitterOutcome, OpenEmitterOutcome, ReadEmitterBatchOutcome, SettleEmitterBatchOutcome,
    },
    domain::{
        ClusterObserved, DomainList, DomainSelection, DomainSnapshotObserved, DomainsObserved,
    },
    domain_clock::{
        DomainClockAttachOutcome, DomainClockAttachmentEnded, DomainClockDetachOutcome,
        DomainClockObserved, DomainClockTicked,
    },
    event::{LeadershipObserved, ServerNotice, SessionEnding},
    frame::{EncodedFrame, ServerFrame, VerifiedFrame},
    limits::SessionLimits,
    producer::{
        CloseIngestorOutcome, OpenIngestorOutcome, ProducerAdmissionChanged, ProducerCreditOutcome,
        ProducerEnded, SubmissionOutcome,
    },
    refused_open::RefusedOpenAvailable,
    reply::{
        CancelOutcome, InspectionOutcome, RequestCancelled, RequestRejected, SubscribeOutcome,
        SuggestOutcome, UnsubscribeOutcome,
    },
    submission_rows::SubmissionRowsPart,
    subscription::{
        SubscriptionDeliveryLost, SubscriptionEnded, SubscriptionRows, SubscriptionRowsSkipped,
    },
    transfer::{TransferPart, TransferParts},
    wire,
};

/// The complete body of a reply. [`ReplyBodyKind`] names which reply it is, without its fields,
/// and its `snake_case` name is how a diagnostic names it.
#[derive(Debug, Clone, PartialEq, Eq, strum::EnumDiscriminants)]
#[strum_discriminants(
    name(ReplyBodyKind),
    derive(Hash, strum::Display, strum::IntoStaticStr, strum::EnumIter),
    strum(serialize_all = "snake_case")
)]
pub enum ReplyBody {
    Command(Box<CommandOutcome>),
    WasmStateRecord(Box<crate::WasmStateRecord>),
    DescribeRecord(Box<crate::DescribeRecord>),
    Attach(AttachOutcome),
    Suggest(SuggestOutcome),
    Choice(ChoiceOutcome),
    DomainList(DomainList),
    DomainSelection(DomainSelection),
    Inspection(InspectionOutcome),
    Subscribe(SubscribeOutcome),
    Unsubscribe(UnsubscribeOutcome),
    Cancel(CancelOutcome),
    Cancelled(RequestCancelled),
    Rejected(RequestRejected),
    DomainClockAttach(DomainClockAttachOutcome),
    DomainClockDetach(DomainClockDetachOutcome),
    OpenIngestor(OpenIngestorOutcome),
    ProducerCredit(ProducerCreditOutcome),
    Submission(SubmissionOutcome),
    SubmissionRowsPart(Box<SubmissionRowsPart>),
    CloseIngestor(CloseIngestorOutcome),
    OpenEmitter(OpenEmitterOutcome),
    ReadEmitterBatch(ReadEmitterBatchOutcome),
    SettleEmitterBatch(SettleEmitterBatchOutcome),
    CloseEmitter(CloseEmitterOutcome),
}

/// A complete reply to one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    pub request_id: RequestId,
    pub body: ReplyBody,
}

/// How a reply travels: in one frame, or as transfer parts when it is larger than a frame.
#[derive(Debug)]
pub enum ReplyDelivery {
    Frame(EncodedFrame<ServerFrame>),
    Transfer(TransferParts),
}

impl Reply {
    /// Encodes the reply, splitting it into transfer parts when it does not fit one frame.
    ///
    /// A reply larger than the session transfer limit is refused; the server answers the request
    /// with a rejection instead of truncating it.
    pub fn encode(&self, limits: &SessionLimits) -> Result<ReplyDelivery, Report<WireEncodeError>> {
        let maximum = if matches!(self.body, ReplyBody::SubmissionRowsPart(_)) {
            limits.frame_bytes()
        } else {
            limits.transfer_bytes()
        };
        let mut encoder = Encoder::new(maximum, limits);
        let body = match &self.body {
            ReplyBody::Command(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::WasmStateRecord(record) => record.encode_body(&mut encoder)?,
            ReplyBody::DescribeRecord(record) => record.encode_body(&mut encoder)?,
            ReplyBody::Attach(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::Suggest(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::Choice(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::DomainList(list) => list.encode_body(&mut encoder)?,
            ReplyBody::DomainSelection(selection) => selection.encode_body(&mut encoder)?,
            ReplyBody::Inspection(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::Subscribe(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::Unsubscribe(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::Cancel(outcome) => outcome.encode_body(&mut encoder),
            ReplyBody::Cancelled(cancelled) => cancelled.encode_body(&mut encoder),
            ReplyBody::Rejected(rejected) => rejected.encode_body(&mut encoder)?,
            ReplyBody::DomainClockAttach(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::DomainClockDetach(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::OpenIngestor(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::ProducerCredit(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::Submission(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::SubmissionRowsPart(part) => part.encode_body(&mut encoder)?,
            ReplyBody::CloseIngestor(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::OpenEmitter(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::ReadEmitterBatch(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::SettleEmitterBatch(outcome) => outcome.encode_body(&mut encoder)?,
            ReplyBody::CloseEmitter(outcome) => outcome.encode_body(&mut encoder)?,
        };
        let reply = wire::Reply::create(
            encoder.fbb(),
            &wire::ReplyArgs {
                request_id: self.request_id.wire(),
                body_type: body.discriminant,
                body: Some(body.value),
            },
        );
        let frame =
            finish_server_message(encoder, EncodedUnion::new(wire::ServerBody::Reply, reply))?;
        if frame.len() <= limits.frame_bytes() {
            return Ok(ReplyDelivery::Frame(frame));
        }
        Ok(ReplyDelivery::Transfer(TransferParts::new(
            self.request_id,
            frame.into_bytes(),
            limits,
        )))
    }

    fn decode(
        frame: &VerifiedFrame<ServerFrame>,
        decoder: Decoder<'_>,
        request_id: RequestId,
        reply: wire::Reply<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        let body = match reply.body_type() {
            wire::ReplyBody::CommandOutcome => {
                ReplyBody::Command(Box::new(CommandOutcome::decode(
                    decoder,
                    reply_member(reply.body_as_command_outcome()),
                    frame.bytes(),
                    frame.limits(),
                )?))
            }
            wire::ReplyBody::WasmStateRecord => {
                ReplyBody::WasmStateRecord(Box::new(crate::WasmStateRecord::decode(
                    frame,
                    decoder,
                    reply_member(reply.body_as_wasm_state_record()),
                )?))
            }
            wire::ReplyBody::DescribeRecord => {
                ReplyBody::DescribeRecord(Box::new(crate::DescribeRecord::decode(
                    decoder,
                    reply_member(reply.body_as_describe_record()),
                )?))
            }
            wire::ReplyBody::AttachOutcome => ReplyBody::Attach(AttachOutcome::decode(
                decoder,
                reply_member(reply.body_as_attach_outcome()),
            )?),
            wire::ReplyBody::SuggestOutcome => ReplyBody::Suggest(SuggestOutcome::decode(
                decoder,
                reply_member(reply.body_as_suggest_outcome()),
            )?),
            wire::ReplyBody::ChoiceOutcome => ReplyBody::Choice(ChoiceOutcome::decode(
                decoder,
                reply_member(reply.body_as_choice_outcome()),
            )?),
            wire::ReplyBody::DomainList => ReplyBody::DomainList(DomainList::decode(
                decoder,
                reply_member(reply.body_as_domain_list()),
            )?),
            wire::ReplyBody::DomainSelectionOutcome => {
                ReplyBody::DomainSelection(DomainSelection::decode(
                    decoder,
                    reply_member(reply.body_as_domain_selection_outcome()),
                )?)
            }
            wire::ReplyBody::InspectionOutcome => ReplyBody::Inspection(InspectionOutcome::decode(
                decoder,
                reply_member(reply.body_as_inspection_outcome()),
            )?),
            wire::ReplyBody::SubscribeOutcome => ReplyBody::Subscribe(SubscribeOutcome::decode(
                decoder,
                reply_member(reply.body_as_subscribe_outcome()),
            )?),
            wire::ReplyBody::UnsubscribeOutcome => {
                ReplyBody::Unsubscribe(UnsubscribeOutcome::decode(
                    decoder,
                    reply_member(reply.body_as_unsubscribe_outcome()),
                )?)
            }
            wire::ReplyBody::CancelOutcome => ReplyBody::Cancel(CancelOutcome::decode(
                decoder,
                reply_member(reply.body_as_cancel_outcome()),
            )?),
            wire::ReplyBody::RequestCancelled => ReplyBody::Cancelled(RequestCancelled::decode(
                decoder,
                reply_member(reply.body_as_request_cancelled()),
            )?),
            wire::ReplyBody::RequestRejected => ReplyBody::Rejected(RequestRejected::decode(
                decoder,
                reply_member(reply.body_as_request_rejected()),
            )?),
            wire::ReplyBody::DomainClockAttachOutcome => {
                ReplyBody::DomainClockAttach(DomainClockAttachOutcome::decode(
                    decoder,
                    reply_member(reply.body_as_domain_clock_attach_outcome()),
                )?)
            }
            wire::ReplyBody::DomainClockDetachOutcome => {
                ReplyBody::DomainClockDetach(DomainClockDetachOutcome::decode(
                    decoder,
                    reply_member(reply.body_as_domain_clock_detach_outcome()),
                )?)
            }
            wire::ReplyBody::OpenIngestorOutcome => {
                ReplyBody::OpenIngestor(OpenIngestorOutcome::decode(
                    decoder,
                    reply_member(reply.body_as_open_ingestor_outcome()),
                )?)
            }
            wire::ReplyBody::ProducerCreditOutcome => {
                ReplyBody::ProducerCredit(ProducerCreditOutcome::decode(
                    decoder,
                    reply_member(reply.body_as_producer_credit_outcome()),
                )?)
            }
            wire::ReplyBody::SubmissionOutcome => ReplyBody::Submission(SubmissionOutcome::decode(
                decoder,
                reply_member(reply.body_as_submission_outcome()),
            )?),
            wire::ReplyBody::SubmissionRowsPart => {
                ReplyBody::SubmissionRowsPart(Box::new(SubmissionRowsPart::decode(
                    decoder,
                    reply_member(reply.body_as_submission_rows_part()),
                )?))
            }
            wire::ReplyBody::CloseIngestorOutcome => {
                ReplyBody::CloseIngestor(CloseIngestorOutcome::decode(
                    decoder,
                    reply_member(reply.body_as_close_ingestor_outcome()),
                )?)
            }
            wire::ReplyBody::OpenEmitterOutcome => {
                ReplyBody::OpenEmitter(OpenEmitterOutcome::decode(
                    decoder,
                    reply_member(reply.body_as_open_emitter_outcome()),
                )?)
            }
            wire::ReplyBody::ReadEmitterBatchOutcome => {
                ReplyBody::ReadEmitterBatch(ReadEmitterBatchOutcome::decode(
                    frame,
                    decoder,
                    reply_member(reply.body_as_read_emitter_batch_outcome()),
                )?)
            }
            wire::ReplyBody::SettleEmitterBatchOutcome => {
                ReplyBody::SettleEmitterBatch(SettleEmitterBatchOutcome::decode(
                    decoder,
                    reply_member(reply.body_as_settle_emitter_batch_outcome()),
                )?)
            }
            wire::ReplyBody::CloseEmitterOutcome => {
                ReplyBody::CloseEmitter(CloseEmitterOutcome::decode(
                    decoder,
                    reply_member(reply.body_as_close_emitter_outcome()),
                )?)
            }
            undeclared => return Err(decoder.unknown_union("Reply.body", undeclared.0)),
        };
        Ok(Self { request_id, body })
    }
}

/// Reads the reply member a matched discriminant names.
fn reply_member<T>(member: Option<T>) -> T {
    member.assured("a reply's discriminant names the member its accessor reads")
}

/// A message the server sends without a request.
#[derive(Debug, Clone)]
pub enum ServerEvent {
    SessionOpened(crate::SessionOpened),
    Notice(ServerNotice),
    Leadership(LeadershipObserved),
    LeaderWriteReady,
    Domains(DomainsObserved),
    DomainSnapshot(DomainSnapshotObserved),
    Cluster(ClusterObserved),
    SubscriptionRows(SubscriptionRows),
    SubscriptionDeliveryLost(SubscriptionDeliveryLost),
    SubscriptionRowsSkipped(SubscriptionRowsSkipped),
    SubscriptionEnded(SubscriptionEnded),
    SessionEnding(SessionEnding),
    DomainClockObserved(DomainClockObserved),
    DomainClockTicked(DomainClockTicked),
    DomainClockAttachmentEnded(DomainClockAttachmentEnded),
    ProducerAdmissionChanged(ProducerAdmissionChanged),
    ProducerEnded(ProducerEnded),
    RefusedOpenAvailable(RefusedOpenAvailable),
}

/// Everything a server frame can hold.
#[derive(Debug, Clone)]
pub enum ServerMessage {
    Reply(Reply),
    /// One part of a reply too large for a single frame; see [`crate::TransferAssembly`].
    TransferPart(TransferPart),
    /// A report that the server still serves a request; see [`crate::RequestProgress`]. It
    /// completes nothing.
    Progress(crate::RequestProgress),
    Event(ServerEvent),
}

impl ServerMessage {
    pub fn decode(frame: &VerifiedFrame<ServerFrame>) -> Result<Self, Report<WireDecodeError>> {
        let decoder = Decoder::new(frame.limits());
        let message = frame.root();
        let event = match message.body_type() {
            wire::ServerBody::SessionOpened => {
                ServerEvent::SessionOpened(crate::SessionOpened::decode(
                    decoder,
                    server_member(message.body_as_session_opened()),
                )?)
            }
            wire::ServerBody::Reply => {
                let reply = server_member(message.body_as_reply());
                let request_id =
                    RequestId::decode(decoder, "Reply.request_id", reply.request_id())?;
                if let Some(part) = reply.body_as_transfer_part() {
                    let part = TransferPart::decode(frame, decoder, request_id, part)?;
                    return Ok(Self::TransferPart(part));
                }
                if let Some(progress) = reply.body_as_request_progress() {
                    return Ok(Self::Progress(crate::RequestProgress::decode(
                        decoder, request_id, progress,
                    )?));
                }
                return Ok(Self::Reply(Reply::decode(
                    frame, decoder, request_id, reply,
                )?));
            }
            wire::ServerBody::ServerNotice => ServerEvent::Notice(ServerNotice::decode(
                decoder,
                server_member(message.body_as_server_notice()),
            )?),
            wire::ServerBody::LeadershipObserved => {
                ServerEvent::Leadership(LeadershipObserved::decode(
                    decoder,
                    server_member(message.body_as_leadership_observed()),
                )?)
            }
            wire::ServerBody::LeaderWriteReady => ServerEvent::LeaderWriteReady,
            wire::ServerBody::DomainsObserved => ServerEvent::Domains(DomainsObserved::decode(
                decoder,
                server_member(message.body_as_domains_observed()),
            )?),
            wire::ServerBody::DomainSnapshotObserved => {
                ServerEvent::DomainSnapshot(DomainSnapshotObserved::decode(
                    frame,
                    decoder,
                    server_member(message.body_as_domain_snapshot_observed()),
                )?)
            }
            wire::ServerBody::ClusterObserved => ServerEvent::Cluster(ClusterObserved::decode(
                server_member(message.body_as_cluster_observed()),
            )),
            wire::ServerBody::SubscriptionRows => {
                ServerEvent::SubscriptionRows(SubscriptionRows::decode(
                    frame,
                    decoder,
                    server_member(message.body_as_subscription_rows()),
                )?)
            }
            wire::ServerBody::SubscriptionDeliveryLost => {
                ServerEvent::SubscriptionDeliveryLost(SubscriptionDeliveryLost::decode(
                    decoder,
                    server_member(message.body_as_subscription_delivery_lost()),
                )?)
            }
            wire::ServerBody::SubscriptionRowsSkipped => {
                ServerEvent::SubscriptionRowsSkipped(SubscriptionRowsSkipped::decode(
                    decoder,
                    server_member(message.body_as_subscription_rows_skipped()),
                )?)
            }
            wire::ServerBody::SubscriptionEnded => {
                ServerEvent::SubscriptionEnded(SubscriptionEnded::decode(
                    decoder,
                    server_member(message.body_as_subscription_ended()),
                )?)
            }
            wire::ServerBody::SessionEnding => ServerEvent::SessionEnding(SessionEnding::decode(
                decoder,
                server_member(message.body_as_session_ending()),
            )?),
            wire::ServerBody::DomainClockObserved => {
                ServerEvent::DomainClockObserved(DomainClockObserved::decode(
                    decoder,
                    server_member(message.body_as_domain_clock_observed()),
                )?)
            }
            wire::ServerBody::DomainClockTicked => {
                ServerEvent::DomainClockTicked(DomainClockTicked::decode(
                    decoder,
                    server_member(message.body_as_domain_clock_ticked()),
                )?)
            }
            wire::ServerBody::DomainClockAttachmentEnded => {
                ServerEvent::DomainClockAttachmentEnded(DomainClockAttachmentEnded::decode(
                    decoder,
                    server_member(message.body_as_domain_clock_attachment_ended()),
                )?)
            }
            wire::ServerBody::ProducerAdmissionChanged => {
                ServerEvent::ProducerAdmissionChanged(ProducerAdmissionChanged::decode(
                    decoder,
                    server_member(message.body_as_producer_admission_changed()),
                )?)
            }
            wire::ServerBody::ProducerEnded => ServerEvent::ProducerEnded(ProducerEnded::decode(
                decoder,
                server_member(message.body_as_producer_ended()),
            )?),
            wire::ServerBody::RefusedOpenAvailable => {
                ServerEvent::RefusedOpenAvailable(RefusedOpenAvailable::decode(
                    decoder,
                    server_member(message.body_as_refused_open_available()),
                )?)
            }
            undeclared => {
                return Err(decoder.unknown_union("ServerMessage.body", undeclared.0));
            }
        };
        Ok(Self::Event(event))
    }
}

/// Reads the server message member a matched discriminant names.
fn server_member<T>(member: Option<T>) -> T {
    member.assured("a server message's discriminant names the member its accessor reads")
}

impl VerifiedFrame<ServerFrame> {
    /// The request a reply or transfer part answers, read without decoding the rest of the frame.
    ///
    /// `None` for an unsolicited message, and for a reply whose request identity is zero, which
    /// decoding then rejects.
    pub fn request_id(&self) -> Option<RequestId> {
        let reply = self.root().body_as_reply()?;
        let request_id = std::num::NonZeroU64::new(reply.request_id())?;
        Some(RequestId::new(request_id))
    }
}

/// Finishes a server frame around its body.
pub(crate) fn finish_server_message(
    mut encoder: Encoder<'_>,
    body: EncodedUnion<wire::ServerBody>,
) -> Result<EncodedFrame<ServerFrame>, Report<WireEncodeError>> {
    let message = wire::ServerMessage::create(
        encoder.fbb(),
        &wire::ServerMessageArgs {
            body_type: body.discriminant,
            body: Some(body.value),
        },
    );
    encoder.finish::<ServerFrame>(message)
}
