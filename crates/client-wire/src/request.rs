//! Client frames: the requests of a session.

use error_stack::Report;
use flatbuffers::WIPOffset;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    CommandExecutionReference, DomainName, SubscriptionName, TransactionInspectionTarget,
    TransactionOperationNumber, TransactionPosition, TransactionPreviewIdentity,
};

use crate::{
    choice::ChoiceLookupRequest,
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError, wire_size},
    common::{RequestId, WireValueError},
    consumer::{
        CloseEmitterRequest, OpenEmitterRequest, ReadEmitterBatchRequest, SettleEmitterBatchRequest,
    },
    frame::{ClientFrame, EncodedFrame, VerifiedFrame},
    limits::SessionLimits,
    producer::{
        CloseIngestorRequest, OpenIngestorRequest, ProducerCreditRequest, SubmitBatchRequest,
    },
    row::RowSchema,
    server::ReplyBodyKind,
    subscription::SubscriptionType,
    transaction::{
        decode_inspection_target, decode_operation_number, decode_preview_identity,
        encode_inspection_target, encode_operation_number, encode_preview_identity,
    },
    wire,
};

/// Executes Plexus statements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandRequest {
    pub query: String,
    /// The selected domain, when one is selected.
    pub domain: Option<DomainName>,
    /// The durable identity of the command's effects. A retry after a lost reply, a redirect or a
    /// reconnect repeats it and recovers the recorded outcome.
    pub execution_reference: CommandExecutionReference,
    /// The position an append to the bound transaction expects.
    pub expected_transaction_position: Option<TransactionPosition>,
    /// The whole-transaction preview a COMMIT expects to apply.
    pub expected_preview: Option<TransactionPreviewIdentity>,
}

/// Asks for completions of Plexus source at a cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuggestRequest {
    input: String,
    cursor: usize,
    domain: Option<DomainName>,
    page_size: u16,
    continuation: Option<String>,
}

impl SuggestRequest {
    /// A request for completions at `cursor`, a UTF-8 byte offset on a character boundary of
    /// `input`.
    pub fn new(
        input: String,
        cursor: usize,
        domain: Option<DomainName>,
    ) -> Result<Self, Report<WireValueError>> {
        if !input.is_char_boundary(cursor) {
            return Err(Report::new(WireValueError::CursorOffCharBoundary {
                cursor,
                length: input.len(),
            }));
        }
        Ok(Self {
            input,
            cursor,
            domain,
            page_size: 64,
            continuation: None,
        })
    }

    pub fn with_page(
        mut self,
        page_size: u16,
        continuation: Option<String>,
    ) -> Result<Self, Report<WireValueError>> {
        if !(1..=100).contains(&page_size) {
            return Err(Report::new(WireValueError::InvalidCompletionPageSize {
                size: page_size,
            }));
        }
        self.page_size = page_size;
        self.continuation = continuation;
        Ok(self)
    }

    pub fn page_size(&self) -> usize {
        usize::from(self.page_size)
    }

    pub fn continuation(&self) -> Option<&str> {
        self.continuation.as_deref()
    }

    pub fn input(&self) -> &str {
        &self.input
    }

    /// A byte offset on a character boundary of the input.
    pub fn cursor(&self) -> usize {
        self.cursor
    }

    pub fn domain(&self) -> Option<&DomainName> {
        self.domain.as_ref()
    }
}

/// Selects the domain whose observations the session receives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectDomainRequest {
    pub domain: DomainName,
}

/// Binds an existing transaction to the session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachTransactionRequest {
    pub transaction_id: String,
}

/// Reads a transaction's impact report without attaching or changing it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InspectTransactionRequest {
    pub target: TransactionInspectionTarget,
    /// The operation to inspect, or `None` for the whole transaction.
    pub operation: Option<TransactionOperationNumber>,
}

/// Opens a subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeRequest {
    pub domain: DomainName,
    /// Exactly one CREATE SUBSCRIPTION statement.
    pub statement: String,
    pub subscription_type: SubscriptionType,
    /// The schema the generation a restoration replaces announced, or `None` for a first
    /// subscribe. The server opens a restoration only while the relay announces exactly this
    /// schema, and refuses it as [`SubscriptionRefusal::RelayChanged`](crate::SubscriptionRefusal)
    /// otherwise.
    pub expected_schema: Option<RowSchema>,
}

/// The depth of a subscribe request's expected schema table in its frame: the client message, the
/// subscribe request, and the schema.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "session.fbs nests a subscribe request's expected schema in the client message \
                  and the subscribe request, so the schema table sits at this depth"
    )
)]
const EXPECTED_SCHEMA_DEPTH: usize = 3;

/// Closes a subscription of the session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsubscribeRequest {
    pub subscription: SubscriptionName,
}

/// Stops waiting for an in-flight request. Cancelling a waiter never rolls back admitted work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CancelRequest {
    pub target: RequestId,
}

/// Attaches the session to a domain's clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachDomainClockRequest {
    pub domain: DomainName,
}

/// Detaches the session from a domain's clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetachDomainClockRequest {
    pub domain: DomainName,
}

/// One request of a session. [`ClientRequestKind`] names which request it is, without its
/// fields; its `snake_case` name labels the node's request series.
#[derive(Debug, Clone, PartialEq, Eq, strum::EnumDiscriminants)]
#[strum_discriminants(
    name(ClientRequestKind),
    derive(Hash, strum::IntoStaticStr, strum::EnumIter),
    strum(serialize_all = "snake_case")
)]
pub enum ClientRequest {
    Command(CommandRequest),
    Suggest(SuggestRequest),
    Choice(ChoiceLookupRequest),
    ListDomains,
    SelectDomain(SelectDomainRequest),
    AttachTransaction(AttachTransactionRequest),
    InspectTransaction(InspectTransactionRequest),
    Subscribe(SubscribeRequest),
    Unsubscribe(UnsubscribeRequest),
    Cancel(CancelRequest),
    AttachDomainClock(AttachDomainClockRequest),
    DetachDomainClock(DetachDomainClockRequest),
    OpenIngestor(OpenIngestorRequest),
    ProducerCredit(ProducerCreditRequest),
    SubmitBatch(SubmitBatchRequest),
    CloseIngestor(CloseIngestorRequest),
    OpenEmitter(OpenEmitterRequest),
    ReadEmitterBatch(ReadEmitterBatchRequest),
    SettleEmitterBatch(SettleEmitterBatchRequest),
    CloseEmitter(CloseEmitterRequest),
}

impl ClientRequestKind {
    /// Whether a reply of kind `reply` answers a request of this kind: the request's own
    /// outcome, a rejection, which can refuse any request, or a cancellation, which ends a request
    /// a cancellation can reach. Every other reply under the request's identity breaks the
    /// session contract.
    pub fn is_answered_by(self, reply: ReplyBodyKind) -> bool {
        match reply {
            ReplyBodyKind::Rejected => true,
            ReplyBodyKind::Cancelled => self.is_cancellable(),
            outcome => outcome == self.outcome(),
        }
    }

    /// The kind of the outcome a request of this kind is answered with once it is served.
    pub fn outcome(self) -> ReplyBodyKind {
        match self {
            Self::Command => ReplyBodyKind::Command,
            Self::Suggest => ReplyBodyKind::Suggest,
            Self::Choice => ReplyBodyKind::Choice,
            Self::ListDomains => ReplyBodyKind::DomainList,
            Self::SelectDomain => ReplyBodyKind::DomainSelection,
            Self::AttachTransaction => ReplyBodyKind::Attach,
            Self::InspectTransaction => ReplyBodyKind::Inspection,
            Self::Subscribe => ReplyBodyKind::Subscribe,
            Self::Unsubscribe => ReplyBodyKind::Unsubscribe,
            Self::Cancel => ReplyBodyKind::Cancel,
            Self::AttachDomainClock => ReplyBodyKind::DomainClockAttach,
            Self::DetachDomainClock => ReplyBodyKind::DomainClockDetach,
            Self::OpenIngestor => ReplyBodyKind::OpenIngestor,
            Self::ProducerCredit => ReplyBodyKind::ProducerCredit,
            Self::SubmitBatch => ReplyBodyKind::Submission,
            Self::CloseIngestor => ReplyBodyKind::CloseIngestor,
            Self::OpenEmitter => ReplyBodyKind::OpenEmitter,
            Self::ReadEmitterBatch => ReplyBodyKind::ReadEmitterBatch,
            Self::SettleEmitterBatch => ReplyBodyKind::SettleEmitterBatch,
            Self::CloseEmitter => ReplyBodyKind::CloseEmitter,
        }
    }

    /// Whether a cancellation can end a request of this kind with `RequestCancelled`. A
    /// cancellation is answered at once, so nothing cancels it, and neither a credit request nor a
    /// submitted batch can be withdrawn: a cancellation naming either is refused and its outcome
    /// always follows.
    pub fn is_cancellable(self) -> bool {
        match self {
            Self::Cancel | Self::ProducerCredit | Self::SubmitBatch => false,
            Self::Command
            | Self::Suggest
            | Self::Choice
            | Self::ListDomains
            | Self::SelectDomain
            | Self::AttachTransaction
            | Self::InspectTransaction
            | Self::Subscribe
            | Self::Unsubscribe
            | Self::AttachDomainClock
            | Self::DetachDomainClock
            | Self::OpenIngestor
            | Self::CloseIngestor
            | Self::OpenEmitter
            | Self::ReadEmitterBatch
            | Self::SettleEmitterBatch
            | Self::CloseEmitter => true,
        }
    }
}

/// One request of a session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientMessage {
    pub request_id: RequestId,
    pub request: ClientRequest,
    /// How often the server is asked to report that it still serves the request. `None` asks for
    /// no reports.
    pub progress: Option<crate::ProgressInterval>,
}

impl ClientMessage {
    pub fn encode(
        &self,
        limits: &SessionLimits,
    ) -> Result<EncodedFrame<ClientFrame>, Report<WireEncodeError>> {
        let mut encoder = Encoder::new(limits.frame_bytes(), limits);
        let request = self.request.encode(&mut encoder)?;
        let message = wire::ClientMessage::create(
            encoder.fbb(),
            &wire::ClientMessageArgs {
                request_id: self.request_id.wire(),
                request_type: request.discriminant,
                request: Some(request.value),
                progress_interval_ms: self.progress.map(crate::ProgressInterval::wire),
            },
        );
        encoder.finish::<ClientFrame>(message)
    }

    /// Decodes a verified client frame.
    ///
    /// A failure names the request it concerns whenever the frame carries a valid request
    /// identity, which [`VerifiedFrame::request_id`] reads, so the server can reject that request
    /// and keep the session.
    pub fn decode(frame: &VerifiedFrame<ClientFrame>) -> Result<Self, Report<WireDecodeError>> {
        let decoder = Decoder::new(frame.limits());
        let message = frame.root();
        let request_id =
            RequestId::decode(decoder, "ClientMessage.request_id", message.request_id())?;
        let request = ClientRequest::decode(frame, decoder, message)?;
        let progress = crate::ProgressInterval::decode(
            "ClientMessage.progress_interval_ms",
            message.progress_interval_ms(),
        )?;
        Ok(Self {
            request_id,
            request,
            progress,
        })
    }
}

impl VerifiedFrame<ClientFrame> {
    /// The request identity, read without decoding the request. `None` when it is zero, which
    /// decoding rejects.
    pub fn request_id(&self) -> Option<RequestId> {
        let request_id = std::num::NonZeroU64::new(self.root().request_id())?;
        Some(RequestId::new(request_id))
    }
}

impl ClientRequest {
    fn encode(
        &self,
        encoder: &mut Encoder<'_>,
    ) -> Result<EncodedUnion<wire::ClientRequest>, Report<WireEncodeError>> {
        let union = match self {
            Self::Command(command) => EncodedUnion::new(
                wire::ClientRequest::CommandRequest,
                command.encode(encoder)?,
            ),
            Self::Suggest(suggest) => {
                let input = encoder.text("SuggestRequest.input", &suggest.input)?;
                let domain = suggest.domain.as_ref().map(DomainName::as_str);
                let domain = encoder.optional_text("SuggestRequest.domain", domain)?;
                let continuation = encoder.optional_text(
                    "SuggestRequest.continuation",
                    suggest.continuation.as_deref(),
                )?;
                let cursor = u32::try_from(suggest.cursor).verified(
                    "the cursor lies within the input, which passed a string limit of at most \
                     SessionFrameBytes::MAXIMUM above",
                );
                let request = wire::SuggestRequest::create(
                    encoder.fbb(),
                    &wire::SuggestRequestArgs {
                        input: Some(input),
                        cursor,
                        domain,
                        page_size: suggest.page_size,
                        continuation,
                    },
                );
                EncodedUnion::new(wire::ClientRequest::SuggestRequest, request)
            }
            Self::Choice(choice) => EncodedUnion::new(
                wire::ClientRequest::ChoiceLookupRequest,
                choice.encode(encoder)?,
            ),
            Self::ListDomains => EncodedUnion::new(
                wire::ClientRequest::ListDomainsRequest,
                wire::ListDomainsRequest::create(encoder.fbb(), &wire::ListDomainsRequestArgs {}),
            ),
            Self::SelectDomain(select) => {
                let domain = encoder.text("SelectDomainRequest.domain", select.domain.as_str())?;
                let request = wire::SelectDomainRequest::create(
                    encoder.fbb(),
                    &wire::SelectDomainRequestArgs {
                        domain: Some(domain),
                    },
                );
                EncodedUnion::new(wire::ClientRequest::SelectDomainRequest, request)
            }
            Self::AttachTransaction(attach) => {
                let transaction_id = encoder.text(
                    "AttachTransactionRequest.transaction_id",
                    &attach.transaction_id,
                )?;
                let request = wire::AttachTransactionRequest::create(
                    encoder.fbb(),
                    &wire::AttachTransactionRequestArgs {
                        transaction_id: Some(transaction_id),
                    },
                );
                EncodedUnion::new(wire::ClientRequest::AttachTransactionRequest, request)
            }
            Self::InspectTransaction(inspect) => {
                let target = encode_inspection_target(encoder, &inspect.target)?;
                let operation = inspect.operation.map(encode_operation_number);
                let request = wire::InspectTransactionRequest::create(
                    encoder.fbb(),
                    &wire::InspectTransactionRequestArgs {
                        target_type: target.discriminant,
                        target: Some(target.value),
                        operation,
                    },
                );
                EncodedUnion::new(wire::ClientRequest::InspectTransactionRequest, request)
            }
            Self::Subscribe(subscribe) => {
                let domain = encoder.text("SubscribeRequest.domain", subscribe.domain.as_str())?;
                let statement = encoder.text("SubscribeRequest.statement", &subscribe.statement)?;
                let expected_schema = match &subscribe.expected_schema {
                    Some(schema) => Some(schema.encode(encoder, EXPECTED_SCHEMA_DEPTH)?),
                    None => None,
                };
                let request = wire::SubscribeRequest::create(
                    encoder.fbb(),
                    &wire::SubscribeRequestArgs {
                        domain: Some(domain),
                        statement: Some(statement),
                        subscription_type: Some(subscribe.subscription_type.into()),
                        expected_schema,
                    },
                );
                EncodedUnion::new(wire::ClientRequest::SubscribeRequest, request)
            }
            Self::Unsubscribe(unsubscribe) => {
                let subscription = encoder.text(
                    "UnsubscribeRequest.subscription",
                    unsubscribe.subscription.as_str(),
                )?;
                let request = wire::UnsubscribeRequest::create(
                    encoder.fbb(),
                    &wire::UnsubscribeRequestArgs {
                        subscription: Some(subscription),
                    },
                );
                EncodedUnion::new(wire::ClientRequest::UnsubscribeRequest, request)
            }
            Self::Cancel(cancel) => {
                let request = wire::CancelRequest::create(
                    encoder.fbb(),
                    &wire::CancelRequestArgs {
                        target_request_id: cancel.target.wire(),
                    },
                );
                EncodedUnion::new(wire::ClientRequest::CancelRequest, request)
            }
            Self::AttachDomainClock(attach) => {
                let domain =
                    encoder.text("AttachDomainClockRequest.domain", attach.domain.as_str())?;
                let request = wire::AttachDomainClockRequest::create(
                    encoder.fbb(),
                    &wire::AttachDomainClockRequestArgs {
                        domain: Some(domain),
                    },
                );
                EncodedUnion::new(wire::ClientRequest::AttachDomainClockRequest, request)
            }
            Self::DetachDomainClock(detach) => {
                let domain =
                    encoder.text("DetachDomainClockRequest.domain", detach.domain.as_str())?;
                let request = wire::DetachDomainClockRequest::create(
                    encoder.fbb(),
                    &wire::DetachDomainClockRequestArgs {
                        domain: Some(domain),
                    },
                );
                EncodedUnion::new(wire::ClientRequest::DetachDomainClockRequest, request)
            }
            Self::OpenIngestor(open) => EncodedUnion::new(
                wire::ClientRequest::OpenIngestorRequest,
                open.encode(encoder)?,
            ),
            Self::ProducerCredit(credit) => EncodedUnion::new(
                wire::ClientRequest::ProducerCreditRequest,
                credit.encode(encoder),
            ),
            Self::SubmitBatch(submit) => EncodedUnion::new(
                wire::ClientRequest::SubmitBatchRequest,
                submit.encode(encoder)?,
            ),
            Self::CloseIngestor(close) => EncodedUnion::new(
                wire::ClientRequest::CloseIngestorRequest,
                close.encode(encoder),
            ),
            Self::OpenEmitter(open) => EncodedUnion::new(
                wire::ClientRequest::OpenEmitterRequest,
                open.encode(encoder)?,
            ),
            Self::ReadEmitterBatch(read) => EncodedUnion::new(
                wire::ClientRequest::ReadEmitterBatchRequest,
                read.encode(encoder),
            ),
            Self::SettleEmitterBatch(settle) => EncodedUnion::new(
                wire::ClientRequest::SettleEmitterBatchRequest,
                settle.encode(encoder)?,
            ),
            Self::CloseEmitter(close) => EncodedUnion::new(
                wire::ClientRequest::CloseEmitterRequest,
                close.encode(encoder),
            ),
        };
        Ok(union)
    }

    fn decode(
        frame: &VerifiedFrame<ClientFrame>,
        decoder: Decoder<'_>,
        message: wire::ClientMessage<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        let request = match message.request_type() {
            wire::ClientRequest::CommandRequest => Self::Command(CommandRequest::decode(
                decoder,
                request_member(message.request_as_command_request()),
            )?),
            wire::ClientRequest::SuggestRequest => {
                let suggest = request_member(message.request_as_suggest_request());
                let input = decoder.text("SuggestRequest.input", suggest.input())?;
                let domain = decoder.optional_name("SuggestRequest.domain", suggest.domain())?;
                let continuation =
                    decoder.optional_text("SuggestRequest.continuation", suggest.continuation())?;
                let cursor = decoder.size("SuggestRequest.cursor", u64::from(suggest.cursor()))?;
                let request = SuggestRequest::new(input, cursor, domain).map_err(|error| {
                    error.change_context(WireDecodeError::InvalidValue {
                        field: "SuggestRequest.cursor",
                        kind: "character boundary of the input",
                    })
                })?;
                let request = request
                    .with_page(suggest.page_size(), continuation)
                    .map_err(|error| {
                        error.change_context(WireDecodeError::InvalidValue {
                            field: "SuggestRequest.page_size",
                            kind: "page size between 1 and 100",
                        })
                    })?;
                Self::Suggest(request)
            }
            wire::ClientRequest::ChoiceLookupRequest => {
                let choice = request_member(message.request_as_choice_lookup_request());
                Self::Choice(ChoiceLookupRequest::decode(decoder, choice)?)
            }
            wire::ClientRequest::ListDomainsRequest => Self::ListDomains,
            wire::ClientRequest::SelectDomainRequest => {
                let select = request_member(message.request_as_select_domain_request());
                Self::SelectDomain(SelectDomainRequest {
                    domain: decoder.name("SelectDomainRequest.domain", select.domain())?,
                })
            }
            wire::ClientRequest::AttachTransactionRequest => {
                let attach = request_member(message.request_as_attach_transaction_request());
                Self::AttachTransaction(AttachTransactionRequest {
                    transaction_id: decoder.text(
                        "AttachTransactionRequest.transaction_id",
                        attach.transaction_id(),
                    )?,
                })
            }
            wire::ClientRequest::InspectTransactionRequest => {
                let inspect = request_member(message.request_as_inspect_transaction_request());
                let target = decode_inspection_target(decoder, inspect)?;
                let operation = match inspect.operation() {
                    Some(operation) => Some(decode_operation_number(
                        decoder,
                        "InspectTransactionRequest.operation",
                        operation,
                    )?),
                    None => None,
                };
                Self::InspectTransaction(InspectTransactionRequest { target, operation })
            }
            wire::ClientRequest::SubscribeRequest => {
                let subscribe = request_member(message.request_as_subscribe_request());
                let expected_schema = match subscribe.expected_schema() {
                    Some(schema) => Some(RowSchema::decode(decoder, schema)?),
                    None => None,
                };
                Self::Subscribe(SubscribeRequest {
                    domain: decoder.name("SubscribeRequest.domain", subscribe.domain())?,
                    statement: decoder.text("SubscribeRequest.statement", subscribe.statement())?,
                    subscription_type: decoder.required_enumeration(
                        "SubscribeRequest.subscription_type",
                        subscribe.subscription_type(),
                    )?,
                    expected_schema,
                })
            }
            wire::ClientRequest::UnsubscribeRequest => {
                let unsubscribe = request_member(message.request_as_unsubscribe_request());
                Self::Unsubscribe(UnsubscribeRequest {
                    subscription: decoder.name(
                        "UnsubscribeRequest.subscription",
                        unsubscribe.subscription(),
                    )?,
                })
            }
            wire::ClientRequest::CancelRequest => {
                let cancel = request_member(message.request_as_cancel_request());
                Self::Cancel(CancelRequest {
                    target: RequestId::decode(
                        decoder,
                        "CancelRequest.target_request_id",
                        cancel.target_request_id(),
                    )?,
                })
            }
            wire::ClientRequest::AttachDomainClockRequest => {
                let attach = request_member(message.request_as_attach_domain_clock_request());
                Self::AttachDomainClock(AttachDomainClockRequest {
                    domain: decoder.name("AttachDomainClockRequest.domain", attach.domain())?,
                })
            }
            wire::ClientRequest::DetachDomainClockRequest => {
                let detach = request_member(message.request_as_detach_domain_clock_request());
                Self::DetachDomainClock(DetachDomainClockRequest {
                    domain: decoder.name("DetachDomainClockRequest.domain", detach.domain())?,
                })
            }
            wire::ClientRequest::OpenIngestorRequest => {
                let open = request_member(message.request_as_open_ingestor_request());
                Self::OpenIngestor(OpenIngestorRequest::decode(decoder, open)?)
            }
            wire::ClientRequest::ProducerCreditRequest => {
                let credit = request_member(message.request_as_producer_credit_request());
                Self::ProducerCredit(ProducerCreditRequest::decode(decoder, credit)?)
            }
            wire::ClientRequest::SubmitBatchRequest => {
                let submit = request_member(message.request_as_submit_batch_request());
                Self::SubmitBatch(SubmitBatchRequest::decode(frame, decoder, submit)?)
            }
            wire::ClientRequest::CloseIngestorRequest => {
                let close = request_member(message.request_as_close_ingestor_request());
                Self::CloseIngestor(CloseIngestorRequest::decode(decoder, close)?)
            }
            wire::ClientRequest::OpenEmitterRequest => {
                let open = request_member(message.request_as_open_emitter_request());
                Self::OpenEmitter(OpenEmitterRequest::decode(decoder, open)?)
            }
            wire::ClientRequest::ReadEmitterBatchRequest => {
                let read = request_member(message.request_as_read_emitter_batch_request());
                Self::ReadEmitterBatch(ReadEmitterBatchRequest::decode(decoder, read)?)
            }
            wire::ClientRequest::SettleEmitterBatchRequest => {
                let settle = request_member(message.request_as_settle_emitter_batch_request());
                Self::SettleEmitterBatch(SettleEmitterBatchRequest::decode(decoder, settle)?)
            }
            wire::ClientRequest::CloseEmitterRequest => {
                let close = request_member(message.request_as_close_emitter_request());
                Self::CloseEmitter(CloseEmitterRequest::decode(decoder, close)?)
            }
            undeclared => {
                return Err(decoder.unknown_union("ClientMessage.request", undeclared.0));
            }
        };
        Ok(request)
    }
}

/// Reads the request member a matched discriminant names.
fn request_member<T>(member: Option<T>) -> T {
    member.assured("a client message's discriminant names the member its accessor reads")
}

impl CommandRequest {
    fn encode<'fbb>(
        &self,
        encoder: &mut Encoder<'fbb>,
    ) -> Result<WIPOffset<wire::CommandRequest<'fbb>>, Report<WireEncodeError>> {
        let query = encoder.text("CommandRequest.query", &self.query)?;
        let domain = self.domain.as_ref().map(DomainName::as_str);
        let domain = encoder.optional_text("CommandRequest.domain", domain)?;
        let execution_reference = encoder.text(
            "CommandRequest.execution_reference",
            self.execution_reference.as_str(),
        )?;
        let expected_transaction_position = self
            .expected_transaction_position
            .map(|position| wire_size(position.accepted_operations()));
        let expected_preview = match &self.expected_preview {
            Some(preview) => Some(encode_preview_identity(encoder, preview)?),
            None => None,
        };
        Ok(wire::CommandRequest::create(
            encoder.fbb(),
            &wire::CommandRequestArgs {
                query: Some(query),
                domain,
                execution_reference: Some(execution_reference),
                expected_transaction_position,
                expected_preview,
            },
        ))
    }

    fn decode(
        decoder: Decoder<'_>,
        command: wire::CommandRequest<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        let query = decoder.text("CommandRequest.query", command.query())?;
        let domain = decoder.optional_name("CommandRequest.domain", command.domain())?;
        let execution_reference = decoder.check_text(
            "CommandRequest.execution_reference",
            command.execution_reference(),
        )?;
        let execution_reference = match CommandExecutionReference::parse(execution_reference) {
            Ok(reference) => reference,
            Err(error) => {
                return Err(error.change_context(WireDecodeError::InvalidValue {
                    field: "CommandRequest.execution_reference",
                    kind: "execution reference",
                }));
            }
        };
        let expected_transaction_position = match command.expected_transaction_position() {
            Some(position) => {
                let position =
                    decoder.size("CommandRequest.expected_transaction_position", position)?;
                Some(TransactionPosition::new(position))
            }
            None => None,
        };
        let expected_preview = match command.expected_preview() {
            Some(preview) => Some(decode_preview_identity(decoder, preview)?),
            None => None,
        };
        Ok(Self {
            query,
            domain,
            execution_reference,
            expected_transaction_position,
            expected_preview,
        })
    }
}
