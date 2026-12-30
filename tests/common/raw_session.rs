//! The harness's own session client, speaking the FlatBuffers session protocol directly.
//!
//! Outside the layer order: a test harness. Product code must not name it.
//!
//! - **Owns.** One native gRPC exchange per test session: request identities, reply routing and
//!   transfer reassembly, the subscriptions the session opened and the display text of their rows,
//!   every frame about a subscription outside the lifetime its replies and events announced, the
//!   notices it received, the domain clock replies and frames it read in their arrival order, raw
//!   frames a scenario sends to probe the server's refusals, backup downloads and restore streams a
//!   scenario shapes itself, a command's original request and transaction target, and the answering
//!   command exchange retained when recovery must preserve this exchange's observations.
//! - **Depends on.** The client wire contract and its gRPC codec, the Plexus client statement parser
//!   to route subscription statements and to tell which statements change what a session holds,
//!   and the shared TLS and credential fixtures.
//! - **Must not know.** Server internals; everything it observes arrives through the public
//!   protocol.
//!
//! The session reads frames only while a caller waits for something, so every reply and event
//! that arrives while it waits for another is kept until asked for. A successful clock detach
//! retires unread frames from that attachment; the ordered clock log still retains them.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io,
    num::NonZeroU64,
    str::FromStr as _,
    time::Duration,
};

use ahash::{HashMap, HashMapExt as _, HashSet, HashSetExt as _};
use bytes::{BufMut as _, Bytes};
use meticulous::OptionExt as _;
use nervix_client_wire::{
    AttachDisposition, AttachDomainClockRequest, AttachOutcome, AttachTransactionRequest,
    BackupArchiveStart, BackupDownloadFailed, BackupDownloadMessage, BackupDownloadRequest,
    BufferedWasmStateRead, CancelRequest, ClientMessage, ClientRequest, CommandDisposition,
    CommandOutcome, CommandRequest, DetachDomainClockRequest, Diagnostic,
    DomainClockAttachmentEnded, DomainClockDetachDisposition, DomainClockObserved,
    DomainClockTicked, LeaderRedirect, Leadership, NodeEndpoints, NoticeLevel, OutcomeOrigin,
    Reply, ReplyBody, RequestId, RestoreChunk, RestoreReply, RestoreStart, RowSchema, ServerEvent,
    ServerFrame, ServerMessage, SessionEndReason, SessionLimits, SubscribeDisposition,
    SubscribeRequest, SubscriptionDeliveryLost, SubscriptionEnded, SubscriptionHandle,
    SubscriptionType, TransferAssembly, UnsubscribeDisposition, UnsubscribeRequest, UploadChunk,
    UploadReply, UploadStart, VerifiedFrame,
    grpc::{
        ClientBackupDownloadCodec, ClientExchangeCodec, ClientRestoreCodec, ClientUploadCodec,
        DOWNLOAD_BACKUP_PATH, EXCHANGE_PATH, FrameDecoder, RESTORE_BACKUP_PATH,
        UPLOAD_RESOURCE_PATH,
    },
};
use nervix_models::{
    ArchiveDigest, CommandExecutionReference, DomainName, ResourceName, ResourceUploadIdentity,
    RestoreArchive, SubscriptionName, TransactionPosition, TransactionStatus,
};
use nervix_plexus::client_statement::{ClientStatement, ClientStatementGrammar};
use nervix_primitives::{stream::wrappers::ReceiverStream, sync::mpsc, time::Instant};
use tonic::{
    Request, Status, Streaming,
    codec::{Codec, EncodeBuf, Encoder},
    codegen::http,
    metadata::MetadataValue,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};

use super::cluster::{dev_tls_ca_pem, test_basic_authorization};

/// How long a session waits for the reply to a request it just sent. A wait ends as soon as the
/// reply arrives, so the bound is generous: a START that compiles a WASM processor on every node of a
/// coverage-instrumented diagnostic build, on a loaded machine, has taken more than two minutes.
const REPLY_TIMEOUT: Duration = Duration::from_secs(300);

nervix_primitives::thread_local! {
    /// The statement grammar the harness reads statements with on this thread. A raw session
    /// parses every command it routes, and building the grammar costs far more than parsing a
    /// command with it.
    static STATEMENT_GRAMMAR: ClientStatementGrammar = ClientStatementGrammar::new();
}

/// Lends `read` the statement grammar the harness reads statements with on this thread.
pub(crate) fn with_statement_grammar<T>(read: impl FnOnce(&ClientStatementGrammar) -> T) -> T {
    STATEMENT_GRAMMAR.with(read)
}

/// A row a subscription delivered, as a client displays it.
#[derive(Debug, Clone)]
pub(crate) struct TestSubscriptionEvent {
    /// The subscription that delivered the row.
    pub subscription: SubscriptionName,
    pub payload: String,
}

/// A notice, or a subscription failure, the server sent without a request.
#[derive(Debug, Clone)]
pub(crate) struct TestServerEvent {
    pub(crate) level: NoticeLevel,
    pub(crate) message: String,
    /// The class and producing node of the error a runtime notice reports; absent on a notice
    /// that reports no classified error and on a subscription failure.
    pub(crate) error: Option<nervix_models::ReportedError>,
}

/// A subscription the session opened, and the schema its rows are read against.
#[derive(Debug)]
struct OpenSubscription {
    schema: RowSchema,
}

/// A frame about a domain clock the session follows.
#[derive(Debug, Clone)]
pub(crate) enum TestClockFrame {
    Observed(DomainClockObserved),
    Ticked(DomainClockTicked),
    Ended(DomainClockAttachmentEnded),
}

impl TestClockFrame {
    pub(crate) fn domain(&self) -> &DomainName {
        match self {
            Self::Observed(observed) => &observed.domain,
            Self::Ticked(ticked) => &ticked.domain,
            Self::Ended(ended) => &ended.domain,
        }
    }
}

/// A domain clock reply or frame, in the order the session read it.
#[derive(Debug, Clone)]
pub(crate) enum TestClockLogEntry {
    /// The terminal reply to an attach or detach request.
    Reply(RequestId),
    Frame(TestClockFrame),
}

/// Sends frames as they are given, so a scenario can send bytes that are not a valid frame.
#[derive(Debug, Clone, Copy)]
struct RawFrameCodec {
    limits: SessionLimits,
}

struct RawFrameEncoder;

impl Encoder for RawFrameEncoder {
    type Item = Bytes;
    type Error = Status;

    fn encode(&mut self, item: Bytes, destination: &mut EncodeBuf<'_>) -> Result<(), Status> {
        destination.put_slice(&item);
        Ok(())
    }
}

impl Codec for RawFrameCodec {
    type Encode = Bytes;
    type Decode = VerifiedFrame<ServerFrame>;
    type Encoder = RawFrameEncoder;
    type Decoder = FrameDecoder<ServerFrame>;

    fn encoder(&mut self) -> Self::Encoder {
        RawFrameEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        ClientExchangeCodec::new(self.limits).decoder()
    }
}

/// One native session a scenario drives.
pub(crate) struct TestSession {
    domain: Option<DomainName>,
    /// The credentials the session presented. An execution reference belongs to the user that
    /// sent it, so a session that repeats one of this session's commands presents them too.
    authorization: String,
    limits: SessionLimits,
    transaction: Option<TransactionStatus>,
    command_peer: Option<CommandPeer>,
    frames: mpsc::Sender<Bytes>,
    responses: Streaming<VerifiedFrame<ServerFrame>>,
    next_request: NonZeroU64,
    outstanding: BTreeSet<RequestId>,
    replies: BTreeMap<RequestId, ReplyBody>,
    transfers: BTreeMap<RequestId, TransferAssembly>,
    wasm_reads: BTreeMap<RequestId, BufferedWasmStateRead>,
    subscriptions: HashMap<SubscriptionHandle, OpenSubscription>,
    /// Generations a reply deleted or an event ended. No frame about one of them may follow.
    closed_subscriptions: HashSet<SubscriptionHandle>,
    /// Every frame about a subscription that arrived before the reply announcing it, or after the
    /// reply or event that closed it.
    frames_outside_lifetime: Vec<String>,
    /// Every row any subscription of the session delivered, as a client displays it.
    delivered_payloads: Vec<String>,
    /// The rows the server told the session each subscription lost.
    lost_rows: BTreeMap<SubscriptionName, u64>,
    pending_subscriptions: VecDeque<TestSubscriptionEvent>,
    pending_subscription_ends: VecDeque<SubscriptionEnded>,
    /// Every report of rows a subscription dropped, in the order the session read them.
    delivery_losses: Vec<SubscriptionDeliveryLost>,
    pending_server_errors: VecDeque<TestServerEvent>,
    /// Domain clock frames no step has taken yet.
    pending_clock_frames: VecDeque<TestClockFrame>,
    /// Every domain clock reply and frame, in the order the session read it.
    clock_log: Vec<TestClockLogEntry>,
    /// Every leadership observation the session was told, in the order it read them.
    leadership: Vec<TestLeadershipObservation>,
    /// Why the server said it ends the session, once it said so.
    ending: Option<SessionEndReason>,
    /// The status the server ended the call with, once it ended it.
    ended: Option<Status>,
}

/// One leadership observation a session was told, with the instant the harness read it.
#[derive(Debug, Clone)]
pub(crate) struct TestLeadershipObservation {
    pub(crate) read_at: Instant,
    pub(crate) leadership: Leadership,
}

/// The recovered transaction exchange; subscriptions and raw probes keep their original exchange.
struct CommandPeer {
    node: String,
    session: Box<TestSession>,
}

impl std::fmt::Debug for TestSession {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TestSession")
            .field("domain", &self.domain)
            .field("transaction", &self.transaction)
            .finish_non_exhaustive()
    }
}

/// A channel to `server`, trusting the development CA for `https` servers.
pub(crate) async fn session_channel(server: &str) -> io::Result<Channel> {
    let mut endpoint = Endpoint::from_shared(server.to_string()).map_err(io::Error::other)?;
    if server.starts_with("https://") {
        endpoint = endpoint
            .tls_config(
                ClientTlsConfig::new().ca_certificate(Certificate::from_pem(dev_tls_ca_pem()?)),
            )
            .map_err(io::Error::other)?;
    }
    endpoint.connect().await.map_err(io::Error::other)
}

fn authorized<T>(message: T) -> io::Result<Request<T>> {
    authorized_as(message, &test_basic_authorization())
}

fn authorized_as<T>(message: T, authorization: &str) -> io::Result<Request<T>> {
    let mut request = Request::new(message);
    let authorization = MetadataValue::from_str(authorization).map_err(io::Error::other)?;
    request
        .metadata_mut()
        .insert("authorization", authorization);
    Ok(request)
}

fn parse_domain(domain: &str) -> Option<DomainName> {
    if domain.is_empty() {
        return None;
    }
    Some(DomainName::parse(domain).expect("scenario domains are valid domain names"))
}

/// A fresh execution reference, as a client generates one for each command.
pub(crate) fn fresh_execution_reference() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn execution_reference(raw: &str) -> CommandExecutionReference {
    CommandExecutionReference::parse(raw).expect("scenario execution references are valid")
}

/// Opens a session on `server`, sending `domain` with every command.
pub(crate) async fn open_raw_session(server: &str, domain: &str) -> io::Result<TestSession> {
    let opened = open_session_as(server, domain, &test_basic_authorization()).await?;
    opened.map_err(|status| io::Error::other(*status))
}

/// Opens a session on `server` presenting `authorization`. The outer error is the harness's own
/// failure; the inner one is the status the server refused the call with.
pub(crate) async fn open_session_as(
    server: &str,
    domain: &str,
    authorization: &str,
) -> io::Result<Result<TestSession, Box<Status>>> {
    let channel = session_channel(server).await?;
    open_session_on_channel(channel, domain, authorization).await
}

/// Opens the same public exchange through a transport fixture supplied by a scenario.
pub(crate) async fn open_session_on_channel(
    channel: Channel,
    domain: &str,
    authorization: &str,
) -> io::Result<Result<TestSession, Box<Status>>> {
    let limits = SessionLimits::DEFAULT;
    // The harness sends whatever a scenario asks it to, including messages above the frame limit
    // the server must refuse, so only what it receives is held to that limit.
    let mut client =
        tonic::client::Grpc::new(channel).max_decoding_message_size(limits.frame_bytes());
    client.ready().await.map_err(io::Error::other)?;
    let (frames, outgoing) = mpsc::channel(64);
    let request = authorized_as(ReceiverStream::new(outgoing), authorization)?;
    let opened = client
        .streaming(
            request,
            http::uri::PathAndQuery::from_static(EXCHANGE_PATH),
            RawFrameCodec { limits },
        )
        .await;
    let response = match opened {
        Ok(response) => response,
        Err(status) => return Ok(Err(Box::new(status))),
    };
    Ok(Ok(TestSession {
        domain: parse_domain(domain),
        authorization: authorization.to_string(),
        limits,
        transaction: None,
        command_peer: None,
        frames,
        responses: response.into_inner(),
        next_request: NonZeroU64::MIN,
        outstanding: BTreeSet::new(),
        replies: BTreeMap::new(),
        transfers: BTreeMap::new(),
        wasm_reads: BTreeMap::new(),
        subscriptions: HashMap::new(),
        closed_subscriptions: HashSet::new(),
        frames_outside_lifetime: Vec::new(),
        delivered_payloads: Vec::new(),
        lost_rows: BTreeMap::new(),
        pending_subscriptions: VecDeque::new(),
        pending_subscription_ends: VecDeque::new(),
        delivery_losses: Vec::new(),
        pending_server_errors: VecDeque::new(),
        pending_clock_frames: VecDeque::new(),
        clock_log: Vec::new(),
        leadership: Vec::new(),
        ending: None,
        ended: None,
    }))
}

/// One frame of an upload stream a scenario shapes itself.
pub(crate) enum TestUploadPart {
    /// An upload start for the upload's resource and identity, declaring the archive's size.
    Start {
        declared_bytes: NonZeroU64,
    },
    Chunk(Vec<u8>),
}

/// What an upload stream carries, for uploads a scenario shapes itself. The parts are sent in
/// order, so a scenario can send a stream the protocol does not allow.
pub(crate) struct TestUpload<'a> {
    pub(crate) domain: &'a str,
    pub(crate) resource: &'a str,
    pub(crate) identity: &'a str,
    pub(crate) parts: Vec<TestUploadPart>,
}

/// Streams one upload to `server` and returns the server's reply. The upload stays the caller's,
/// so a refusal that decides nothing can send the same frames again.
pub(crate) async fn send_upload(server: &str, upload: &TestUpload<'_>) -> io::Result<UploadReply> {
    let limits = SessionLimits::DEFAULT;
    let channel = session_channel(server).await?;
    let mut client = tonic::client::Grpc::new(channel)
        .max_decoding_message_size(limits.frame_bytes())
        .max_encoding_message_size(limits.frame_bytes());
    client.ready().await.map_err(io::Error::other)?;
    let domain = DomainName::parse(upload.domain).map_err(io::Error::other)?;
    let resource = ResourceName::parse(upload.resource).map_err(io::Error::other)?;
    let upload_identity =
        ResourceUploadIdentity::parse(upload.identity).map_err(io::Error::other)?;
    let mut frames = Vec::with_capacity(upload.parts.len());
    for part in &upload.parts {
        let frame = match part {
            TestUploadPart::Start { declared_bytes } => {
                let start = UploadStart {
                    request_id: RequestId::new(NonZeroU64::MIN),
                    domain: domain.clone(),
                    resource: resource.clone(),
                    upload_identity: upload_identity.clone(),
                    total_bytes: *declared_bytes,
                };
                start.encode(&limits)
            }
            TestUploadPart::Chunk(bytes) => UploadChunk::encode(bytes, &limits),
        };
        frames.push(frame.map_err(io::Error::other)?);
    }
    let mut request = authorized(nervix_primitives::stream::iter(frames))?;
    nervix_client_wire::grpc::limits::write(request.metadata_mut(), limits);
    let response = client
        .client_streaming(
            request,
            http::uri::PathAndQuery::from_static(UPLOAD_RESOURCE_PATH),
            ClientUploadCodec::new(limits),
        )
        .await
        .map_err(io::Error::other)?;
    UploadReply::decode(response.get_ref()).map_err(io::Error::other)
}

/// How a backup download a scenario shapes itself ended.
#[derive(Debug)]
pub(crate) enum TestDownloadEnd {
    /// Every frame arrived: the archive's start, and every byte after it.
    Complete {
        start: BackupArchiveStart,
        bytes: Vec<u8>,
    },
    /// The scenario stopped reading and dropped the call, as a client that loses its connection
    /// does.
    Abandoned,
    /// The node refused the download.
    Refused(BackupDownloadFailed),
    /// The node sent the download to the leader.
    Redirected(LeaderRedirect),
    /// The node sent the download to the node that retains the archive.
    SentToHolder(NodeEndpoints),
    /// The call itself failed with this status.
    Status(Box<Status>),
}

/// A backup download a scenario shapes itself.
pub(crate) struct TestDownload<'a> {
    pub(crate) reference: &'a CommandExecutionReference,
    /// The `authorization` metadata the call presents, or none.
    pub(crate) authorization: Option<&'a str>,
    /// Stops reading and drops the call once this many chunks arrived.
    pub(crate) abandon_after_chunks: Option<usize>,
}

/// How long a download waits for each of its frames.
const DOWNLOAD_FRAME_TIMEOUT: Duration = Duration::from_secs(60);

/// Downloads the archive of a backup from `server`, as `download` shapes the call.
pub(crate) async fn download_backup(
    server: &str,
    download: TestDownload<'_>,
) -> io::Result<TestDownloadEnd> {
    let limits = SessionLimits::DEFAULT;
    let channel = session_channel(server).await?;
    let mut client = tonic::client::Grpc::new(channel)
        .max_decoding_message_size(limits.frame_bytes())
        .max_encoding_message_size(limits.frame_bytes());
    client.ready().await.map_err(io::Error::other)?;
    let frame = BackupDownloadRequest {
        execution_reference: download.reference.clone(),
    }
    .encode(&limits)
    .map_err(io::Error::other)?;
    let request = match download.authorization {
        Some(authorization) => authorized_as(frame, authorization)?,
        None => Request::new(frame),
    };
    let response = client
        .server_streaming(
            request,
            http::uri::PathAndQuery::from_static(DOWNLOAD_BACKUP_PATH),
            ClientBackupDownloadCodec::new(limits),
        )
        .await;
    let mut frames = match response {
        Ok(response) => response.into_inner(),
        Err(status) => return Ok(TestDownloadEnd::Status(Box::new(status))),
    };
    let mut start = None;
    let mut bytes = Vec::new();
    let mut chunks = 0_usize;
    loop {
        nervix_primitives::task::consume_budget().await;
        let next = nervix_primitives::time::timeout(DOWNLOAD_FRAME_TIMEOUT, frames.message())
            .await
            .map_err(|_| io::Error::other("a download frame did not arrive within a minute"))?;
        let frame = match next {
            Ok(Some(frame)) => frame,
            Ok(None) => return Err(io::Error::other("the download ended before its last frame")),
            Err(status) => return Ok(TestDownloadEnd::Status(Box::new(status))),
        };
        match BackupDownloadMessage::decode(&frame).map_err(io::Error::other)? {
            BackupDownloadMessage::Start(started) => start = Some(started),
            BackupDownloadMessage::Chunk(chunk) => {
                bytes.extend_from_slice(chunk.bytes());
                chunks += 1;
                if download.abandon_after_chunks == Some(chunks) {
                    drop(frames);
                    return Ok(TestDownloadEnd::Abandoned);
                }
            }
            BackupDownloadMessage::Complete => {
                let Some(start) = start else {
                    return Err(io::Error::other("the download completed without its start"));
                };
                return Ok(TestDownloadEnd::Complete { start, bytes });
            }
            BackupDownloadMessage::Failed(failed) => return Ok(TestDownloadEnd::Refused(failed)),
            BackupDownloadMessage::NotLeader(redirect) => {
                return Ok(TestDownloadEnd::Redirected(redirect));
            }
            BackupDownloadMessage::Holder(holder) => {
                return Ok(TestDownloadEnd::SentToHolder(holder));
            }
        }
    }
}

/// A restore stream a scenario shapes itself.
pub(crate) struct TestRestore<'a> {
    pub(crate) reference: &'a CommandExecutionReference,
    /// The `RESTORE` statement the start names, as canonical Plexus.
    pub(crate) statement: &'a str,
    pub(crate) archive: &'a [u8],
    /// The digest the start declares, when it is not the archive's own.
    pub(crate) declared_digest: Option<[u8; 32]>,
    /// Goes away without ending the stream once this many chunks were sent, as a client that loses
    /// its connection does.
    pub(crate) abandon_after_chunks: Option<usize>,
}

/// How a restore stream a scenario shaped itself ended.
#[derive(Debug)]
pub(crate) enum TestRestoreEnd {
    /// The node answered the stream.
    Replied(RestoreReply),
    /// The scenario went away before the stream ended, and the node had not answered it.
    Abandoned,
    /// The call itself failed with this status.
    Status(Box<Status>),
}

/// How long a restore waits for its reply once every frame was sent: the restore applies before it
/// answers.
const RESTORE_REPLY_TIMEOUT: Duration = Duration::from_secs(300);

/// How long an abandoned restore keeps its connection after its last chunk before it goes away.
/// The scenario does not depend on it: a node that has not read the chunks by then has less to
/// release.
const RESTORE_ABANDON_HOLD: Duration = Duration::from_secs(1);

/// Streams the restore `restore` shapes to `server`, and returns how it ended.
pub(crate) async fn send_restore(
    server: &str,
    restore: TestRestore<'_>,
) -> io::Result<TestRestoreEnd> {
    let limits = SessionLimits::DEFAULT;
    let channel = session_channel(server).await?;
    let mut client = tonic::client::Grpc::new(channel)
        .max_decoding_message_size(limits.frame_bytes())
        .max_encoding_message_size(limits.frame_bytes());
    client.ready().await.map_err(io::Error::other)?;
    let length = u64::try_from(restore.archive.len()).map_err(io::Error::other)?;
    let Some(total_bytes) = NonZeroU64::new(length) else {
        return Err(io::Error::other("a restore streams a non-empty archive"));
    };
    let digest = match restore.declared_digest {
        Some(declared) => declared,
        None => *blake3::hash(restore.archive).as_bytes(),
    };
    let start = RestoreStart {
        request_id: RequestId::new(NonZeroU64::MIN),
        execution_reference: restore.reference.clone(),
        statement: restore.statement.to_string(),
        archive: RestoreArchive {
            total_bytes,
            digest: ArchiveDigest::from_bytes(digest),
        },
    }
    .encode(&limits)
    .map_err(io::Error::other)?;
    let mut frames = vec![start];
    // Chunks as the Rust client sends them under the same limits.
    for chunk in restore.archive.chunks(RestoreChunk::largest_bytes(&limits)) {
        frames.push(RestoreChunk::encode(chunk, &limits).map_err(io::Error::other)?);
    }
    let path = http::uri::PathAndQuery::from_static(RESTORE_BACKUP_PATH);
    let codec = ClientRestoreCodec::new(limits);
    let Some(chunks) = restore.abandon_after_chunks else {
        let mut request = authorized(nervix_primitives::stream::iter(frames))?;
        nervix_client_wire::grpc::limits::write(request.metadata_mut(), limits);
        let call = client.client_streaming(request, path, codec);
        let response = match nervix_primitives::time::timeout(RESTORE_REPLY_TIMEOUT, call).await {
            Ok(Ok(response)) => response,
            Ok(Err(status)) => return Ok(TestRestoreEnd::Status(Box::new(status))),
            Err(_) => {
                return Err(io::Error::other(
                    "the restore was not answered within five minutes",
                ));
            }
        };
        let reply = RestoreReply::decode(response.get_ref()).map_err(io::Error::other)?;
        return Ok(TestRestoreEnd::Replied(reply));
    };
    let Some(sent) = chunks.checked_add(1) else {
        return Err(io::Error::other(
            "a scenario abandons a restore after a handful of chunks",
        ));
    };
    frames.truncate(sent);
    // The stream never ends, so only a node that refuses it outright answers before the client
    // goes away; dropping the call resets the stream, as a lost connection does.
    let parts = nervix_primitives::stream::StreamExt::chain(
        nervix_primitives::stream::iter(frames),
        nervix_primitives::stream::pending(),
    );
    let mut request = authorized(parts)?;
    nervix_client_wire::grpc::limits::write(request.metadata_mut(), limits);
    let call = client.client_streaming(request, path, codec);
    match nervix_primitives::time::timeout(RESTORE_ABANDON_HOLD, call).await {
        Ok(Ok(response)) => {
            let reply = RestoreReply::decode(response.get_ref()).map_err(io::Error::other)?;
            Ok(TestRestoreEnd::Replied(reply))
        }
        Ok(Err(status)) => Ok(TestRestoreEnd::Status(Box::new(status))),
        Err(_) => Ok(TestRestoreEnd::Abandoned),
    }
}

/// A command outcome for a subscription statement the session sent as its own request.
fn subscription_outcome(
    execution_reference: CommandExecutionReference,
    succeeded: bool,
    message: String,
    diagnostics: Vec<Diagnostic>,
) -> CommandOutcome {
    let disposition = if succeeded {
        CommandDisposition::Completed {
            already_existed: false,
        }
    } else {
        CommandDisposition::Failed
    };
    CommandOutcome {
        execution_reference,
        origin: OutcomeOrigin::Executed,
        disposition,
        message,
        diagnostics,
        statements: Vec::new(),
        transaction: None,
        transaction_admission: None,
        inspection: None,
        entity_labels: None,
        node_inspection: None,
        user_inspection: None,
        state: None,
        resource: None,
        backup: None,
        restore: None,
        drop_report: None,
        stop_report: None,
        state_change: None,
        memory_warnings: None,
        domain_memory: None,
        cluster_status: None,
        sync_report: None,
    }
}

/// Whether a command completed or succeeded as an unchanged access-status no-op.
pub(crate) fn outcome_succeeded(outcome: &CommandOutcome) -> bool {
    matches!(
        outcome.disposition,
        CommandDisposition::Completed { .. } | CommandDisposition::Unchanged
    )
}

/// Whether the leader that admitted the command lost leadership before its outcome was known: the
/// same execution reference, sent again to the current leader, learns it.
pub(crate) fn outcome_unknown(outcome: &CommandOutcome) -> bool {
    matches!(outcome.disposition, CommandDisposition::OutcomeUnknown(_))
}

/// Whether the node that received the command is not the leader.
pub(crate) fn outcome_not_leader(outcome: &CommandOutcome) -> bool {
    matches!(outcome.disposition, CommandDisposition::NotLeader(_))
}

/// The messages of a command that completed, or the failure of one that did not.
pub(crate) fn command_output(outcome: &CommandOutcome) -> io::Result<String> {
    if outcome_succeeded(outcome) {
        return Ok(flatten_command_messages(outcome));
    }
    Err(io::Error::other(format!(
        "command failed: {}\ndiagnostics: {:?}",
        outcome.message, outcome.diagnostics
    )))
}

/// Whether only the current leader can tell the command's outcome: the node that received it does
/// not lead, or leadership moved before its outcome was known.
pub(crate) fn outcome_awaits_leader(outcome: &CommandOutcome) -> bool {
    outcome_unknown(outcome) || outcome_not_leader(outcome)
}

/// Whether a statement can repeat elsewhere with its original transaction context. Subscription,
/// clock and domain-selection operations belong to their specific exchange.
fn statement_repeats_elsewhere(statement: &ClientStatement) -> bool {
    match statement {
        ClientStatement::Server(_)
        | ClientStatement::ListDomains
        | ClientStatement::UploadResource(_)
        | ClientStatement::DescribeBackup(_)
        | ClientStatement::BeginTransaction
        | ClientStatement::CommitTransaction
        | ClientStatement::RevertTransaction => true,
        ClientStatement::UseDomain(_)
        | ClientStatement::AttachDomainClock
        | ClientStatement::DetachDomainClock
        | ClientStatement::CreateSubscription(_)
        | ClientStatement::DeleteSubscription(_) => false,
    }
}

fn command_repeats_elsewhere(query: &str) -> bool {
    let parsed = with_statement_grammar(|grammar| grammar.parse_sources(query));
    let Ok(statements) = parsed else {
        return false;
    };
    statements
        .iter()
        .all(|parsed| statement_repeats_elsewhere(&parsed.statement))
}

/// The questions scenarios ask of a wire outcome, spelled the way the native client spells them.
pub(crate) trait WireOutcome {
    /// Whether the request completed.
    fn succeeded(&self) -> bool;
}

impl WireOutcome for CommandOutcome {
    fn succeeded(&self) -> bool {
        outcome_succeeded(self)
    }
}

impl WireOutcome for AttachOutcome {
    fn succeeded(&self) -> bool {
        matches!(self.disposition, AttachDisposition::Attached(_))
    }
}

/// Renders a batched command outcome as its aggregate message followed by every non-empty
/// statement message.
pub(crate) fn flatten_command_messages(outcome: &CommandOutcome) -> String {
    let mut messages = Vec::new();
    if !outcome.message.is_empty() {
        messages.push(outcome.message.clone());
    }
    for statement in &outcome.statements {
        if !statement.message.is_empty() {
            messages.push(statement.message.clone());
        }
    }
    messages.join("\n")
}

/// One original wire request, its authenticated user and the transaction it was issued against.
/// Attaching may report a later position or a finished transaction; neither changes this request.
#[derive(Clone)]
pub(crate) struct PreparedCommand {
    request: CommandRequest,
    authorization: String,
    transaction_id: Option<String>,
}

impl PreparedCommand {
    pub(crate) fn reference(&self) -> &CommandExecutionReference {
        &self.request.execution_reference
    }

    pub(crate) fn expected_position(&self) -> Option<TransactionPosition> {
        self.request.expected_transaction_position
    }

    pub(crate) fn awaits_recovery(&self, outcome: &CommandOutcome) -> bool {
        command_repeats_elsewhere(&self.request.query)
            && (outcome_awaits_leader(outcome)
                || (self.transaction_id.is_some()
                    && matches!(
                        outcome.disposition,
                        CommandDisposition::TransactionDetached { .. }
                    )))
    }

    pub(crate) fn transfers_transaction_binding(&self) -> bool {
        if self.transaction_id.is_some() {
            return true;
        }
        let parsed = with_statement_grammar(|grammar| grammar.parse_sources(&self.request.query));
        let Ok(statements) = parsed else {
            return false;
        };
        statements.iter().any(|parsed| {
            matches!(
                parsed.statement,
                ClientStatement::BeginTransaction
                    | ClientStatement::CommitTransaction
                    | ClientStatement::RevertTransaction
            )
        })
    }

    /// Repeats the exact request, independently of a session's newer transaction position.
    pub(crate) async fn run(&self, session: &mut TestSession) -> io::Result<CommandOutcome> {
        let outcome = session.run_command_request(self.request.clone()).await?;
        if outcome.execution_reference != self.request.execution_reference {
            return Err(io::Error::other(
                "a command reply changed its execution reference",
            ));
        }
        Ok(outcome)
    }

    /// A named raw request gets a new correlation id while retaining its durable identity.
    pub(crate) async fn send(&self, session: &mut TestSession) -> io::Result<RequestId> {
        let id = session
            .send_request(ClientRequest::Command(self.request.clone()))
            .await?;
        Ok(id)
    }

    pub(crate) async fn open_for_recovery(&self, server: &str) -> io::Result<TestSession> {
        let opened = open_session_as(server, "", &self.authorization).await?;
        let mut session = opened.map_err(|status| io::Error::other(*status))?;
        session.domain = self.request.domain.clone();
        Ok(session)
    }

    /// A finished or refused attachment does not resolve the original request: replay it anyway.
    pub(crate) async fn reattach(&self, session: &mut TestSession) -> io::Result<bool> {
        if let Some(transaction_id) = &self.transaction_id {
            let attached = session.attach_transaction(transaction_id).await?;
            if matches!(attached.disposition, AttachDisposition::NotLeader(_)) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// How a command's text is sent.
enum CommandRoute {
    Command,
    Subscribe,
    Unsubscribe(SubscriptionName),
}

impl TestSession {
    pub(crate) fn set_domain(&mut self, domain: String) {
        self.domain = parse_domain(&domain);
        if let Some(peer) = &mut self.command_peer {
            peer.session.domain = self.domain.clone();
        }
    }

    /// Captures identity before the first attempt can change the retained transaction status.
    pub(crate) fn prepare_command(&self, query: &str, reference: &str) -> PreparedCommand {
        self.prepare_command_with_position(query, reference, self.expected_position())
    }

    /// Captures identity like [`Self::prepare_command`] for a request a step sends at the
    /// transaction position it names, as a replay of an earlier append does.
    pub(crate) fn prepare_command_at_position(
        &self,
        query: &str,
        reference: &str,
        expected_transaction_position: usize,
    ) -> PreparedCommand {
        let position = TransactionPosition::new(expected_transaction_position);
        self.prepare_command_with_position(query, reference, Some(position))
    }

    fn prepare_command_with_position(
        &self,
        query: &str,
        reference: &str,
        expected_transaction_position: Option<TransactionPosition>,
    ) -> PreparedCommand {
        PreparedCommand {
            request: self.command_request(query, reference, expected_transaction_position),
            authorization: self.authorization.clone(),
            transaction_id: self
                .transaction
                .as_ref()
                .map(|status| status.transaction_id().to_string()),
        }
    }

    /// Ordinary transaction commands follow the recovered binding. Exchange-local operations and
    /// raw protocol probes keep the exchange whose observations they inspect.
    pub(crate) fn held_command_session(&mut self, query: &str) -> &mut TestSession {
        if !command_repeats_elsewhere(query) || self.command_peer.is_none() {
            return self;
        }
        &mut self
            .command_peer
            .as_mut()
            .verified("the command peer was checked")
            .session
    }

    pub(crate) fn held_command_node(&self, query: &str) -> Option<&str> {
        if !command_repeats_elsewhere(query) {
            return None;
        }
        self.command_peer.as_ref().map(|peer| peer.node.as_str())
    }

    /// Stateless recovery preserves its original exchange. Binding recovery retains the answering
    /// exchange and moves the primary only when it holds no observations or unread requests.
    pub(crate) fn retain_recovered_binding(
        &mut self,
        command: &PreparedCommand,
        node: String,
        session: TestSession,
    ) -> Option<String> {
        if !command.transfers_transaction_binding() && self.command_peer.is_none() {
            return None;
        }
        if self.command_peer.is_some()
            || !self.subscriptions.is_empty()
            || !self.closed_subscriptions.is_empty()
            || !self.frames_outside_lifetime.is_empty()
            || !self.delivery_losses.is_empty()
            || !self.clock_log.is_empty()
            || !self.outstanding.is_empty()
            || !self.replies.is_empty()
            || !self.transfers.is_empty()
            || !self.pending_server_errors.is_empty()
        {
            self.command_peer = Some(CommandPeer {
                node,
                session: Box::new(session),
            });
            return None;
        }
        *self = session;
        Some(node)
    }

    fn next_request_id(&mut self) -> RequestId {
        let id = RequestId::new(self.next_request);
        self.next_request = self
            .next_request
            .checked_add(1)
            .expect("a test session sends fewer than u64::MAX requests");
        id
    }

    /// Sends one request and returns its identity.
    pub(crate) async fn send_request(&mut self, request: ClientRequest) -> io::Result<RequestId> {
        let request_id = self.next_request_id();
        let message = ClientMessage {
            request_id,
            request,
            progress: None,
        };
        let frame = message.encode(&self.limits).map_err(io::Error::other)?;
        let bytes = frame.into_bytes();
        self.send_raw_frame(bytes).await?;
        self.outstanding.insert(request_id);
        Ok(request_id)
    }

    /// Sends bytes as one gRPC message, whether or not they are a valid frame.
    pub(crate) async fn send_raw_frame(&mut self, bytes: Bytes) -> io::Result<()> {
        self.frames
            .send(bytes)
            .await
            .map_err(|_| io::Error::other("the session's request stream closed"))
    }

    /// Reads one frame and files it. `false` means the call ended.
    async fn read_frame(&mut self) -> io::Result<bool> {
        if self.ended.is_some() {
            return Ok(false);
        }
        let frame = match self.responses.message().await {
            Ok(Some(frame)) => frame,
            Ok(None) => {
                self.ended = Some(Status::ok("the server ended the session"));
                return Ok(false);
            }
            Err(status) => {
                self.ended = Some(status);
                return Ok(false);
            }
        };
        let message = ServerMessage::decode(&frame).map_err(io::Error::other)?;
        match message {
            ServerMessage::Reply(reply) => self.file_reply(reply)?,
            ServerMessage::TransferPart(part) => {
                let request_id = part.request_id();
                let limits = self.limits;
                let assembly = self
                    .transfers
                    .entry(request_id)
                    .or_insert_with(|| TransferAssembly::new(request_id, &limits));
                assembly.append(&part).map_err(io::Error::other)?;
                if assembly.is_complete() {
                    let assembly = self
                        .transfers
                        .remove(&request_id)
                        .expect("the assembly was just appended to");
                    let reply = assembly.finish().map_err(io::Error::other)?;
                    self.file_reply(reply)?;
                }
            }
            // A raw session asks for no progress reports, so one answers nothing it files.
            ServerMessage::Progress(_) => {}
            ServerMessage::Event(event) => self.file_event(event)?,
        }
        Ok(true)
    }

    fn file_reply(&mut self, reply: Reply) -> io::Result<()> {
        let Reply {
            request_id,
            mut body,
        } = reply;
        if let ReplyBody::WasmStateRecord(record) = body {
            return self
                .wasm_reads
                .entry(request_id)
                .or_default()
                .push(*record, &self.limits)
                .map_err(io::Error::other);
        }
        // A streamed DESCRIBE's parts precede its terminal outcome, which repeats the complete
        // description, so a raw session files only that outcome.
        if let ReplyBody::DescribeRecord(_) = body {
            return Ok(());
        }
        self.transfers.remove(&request_id);
        if let Some(read) = self.wasm_reads.remove(&request_id)
            && let ReplyBody::Command(outcome) = &mut body
        {
            read.finish(outcome).map_err(io::Error::other)?;
        }
        match &body {
            ReplyBody::Subscribe(outcome) => {
                if let SubscribeDisposition::Opened(opened) = &outcome.disposition {
                    self.subscriptions.insert(
                        opened.subscription.clone(),
                        OpenSubscription {
                            schema: opened.schema.clone(),
                        },
                    );
                }
            }
            ReplyBody::Unsubscribe(outcome) => {
                if let UnsubscribeDisposition::Deleted(handle) = &outcome.disposition {
                    self.subscriptions.remove(handle);
                    self.closed_subscriptions.insert(handle.clone());
                }
            }
            ReplyBody::DomainClockAttach(_) => {
                self.clock_log.push(TestClockLogEntry::Reply(request_id));
            }
            ReplyBody::DomainClockDetach(outcome) => {
                if let DomainClockDetachDisposition::Detached(domain) = &outcome.disposition {
                    // These frames arrived before the detach reply. Keep their ordering evidence
                    // in clock_log without presenting them as events after the attachment ended.
                    self.pending_clock_frames
                        .retain(|frame| frame.domain() != domain);
                }
                self.clock_log.push(TestClockLogEntry::Reply(request_id));
            }
            _ => {}
        }
        self.replies.insert(request_id, body);
        Ok(())
    }

    fn file_event(&mut self, event: ServerEvent) -> io::Result<()> {
        match event {
            ServerEvent::SessionOpened(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "a gRPC session announced its bounds inside an event frame",
                ));
            }
            ServerEvent::Notice(notice) => {
                if let NoticeLevel::Error = notice.level {
                    self.pending_server_errors.push_back(TestServerEvent {
                        level: notice.level,
                        message: notice.message,
                        error: notice.error,
                    });
                }
            }
            ServerEvent::SubscriptionRows(rows) => {
                let Some(subscription) = self.subscriptions.get(rows.subscription()) else {
                    self.record_outside_lifetime("rows", rows.subscription());
                    return Ok(());
                };
                let lines = rows
                    .batch()
                    .display_lines(&subscription.schema)
                    .map_err(io::Error::other)?;
                for payload in lines {
                    self.delivered_payloads.push(payload.clone());
                    self.pending_subscriptions.push_back(TestSubscriptionEvent {
                        subscription: rows.subscription().name.clone(),
                        payload,
                    });
                }
            }
            ServerEvent::SubscriptionRowsSkipped(skipped) => {
                if !self.subscriptions.contains_key(&skipped.subscription) {
                    self.record_outside_lifetime("a skip report", &skipped.subscription);
                }
                self.pending_server_errors.push_back(TestServerEvent {
                    level: NoticeLevel::Error,
                    message: skipped.message,
                    error: None,
                });
            }
            ServerEvent::SubscriptionEnded(ended) => {
                if self.subscriptions.remove(&ended.subscription).is_none() {
                    self.record_outside_lifetime("an end", &ended.subscription);
                }
                self.closed_subscriptions.insert(ended.subscription.clone());
                self.pending_server_errors.push_back(TestServerEvent {
                    level: NoticeLevel::Error,
                    message: ended.message.clone(),
                    error: None,
                });
                self.pending_subscription_ends.push_back(ended);
            }
            ServerEvent::SessionEnding(ending) => {
                self.ending = Some(ending.reason);
            }
            ServerEvent::SubscriptionDeliveryLost(lost) => {
                if !self.subscriptions.contains_key(&lost.subscription) {
                    self.record_outside_lifetime("a loss report", &lost.subscription);
                }
                let told = self
                    .lost_rows
                    .entry(lost.subscription.name.clone())
                    .or_default();
                *told = told
                    .checked_add(lost.dropped_rows.get())
                    .assured("a scenario loses far fewer than 2^64 rows");
                self.delivery_losses.push(lost);
            }
            ServerEvent::DomainClockObserved(observed) => {
                self.file_clock_frame(TestClockFrame::Observed(observed));
            }
            ServerEvent::DomainClockTicked(ticked) => {
                self.file_clock_frame(TestClockFrame::Ticked(ticked));
            }
            ServerEvent::DomainClockAttachmentEnded(ended) => {
                self.file_clock_frame(TestClockFrame::Ended(ended));
            }
            ServerEvent::Leadership(observed) => {
                self.leadership.push(TestLeadershipObservation {
                    read_at: Instant::now(),
                    leadership: observed.leadership,
                });
            }
            // Producers are driven through the producer session, never through this one, and this
            // session restores nothing, so an announcement that a refused open may open again
            // finds no restoration to wake.
            ServerEvent::ProducerAdmissionChanged(_)
            | ServerEvent::LeaderWriteReady
            | ServerEvent::RefusedOpenAvailable(_)
            | ServerEvent::ProducerEnded(_)
            | ServerEvent::Domains(_)
            | ServerEvent::DomainSnapshot(_)
            | ServerEvent::Cluster(_) => {}
        }
        Ok(())
    }

    fn file_clock_frame(&mut self, frame: TestClockFrame) {
        self.clock_log.push(TestClockLogEntry::Frame(frame.clone()));
        self.pending_clock_frames.push_back(frame);
    }

    /// Every domain clock reply and frame, in the order the session read them.
    pub(crate) fn clock_log(&self) -> &[TestClockLogEntry] {
        &self.clock_log
    }

    /// Every leadership observation the session was told, in the order it read them.
    pub(crate) fn leadership_log(&self) -> &[TestLeadershipObservation] {
        &self.leadership
    }

    /// Reads frames until the session was told more than `seen` leadership observations, or until
    /// `deadline` passes. `false` means none arrived in time; a session the server ends first is
    /// an error, since it can never be told another one.
    pub(crate) async fn read_leadership_beyond(
        &mut self,
        seen: usize,
        deadline: Instant,
    ) -> io::Result<bool> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.leadership.len() > seen {
                return Ok(true);
            }
            let read = nervix_primitives::time::timeout_at(deadline, self.read_frame()).await;
            let open = match read {
                Ok(open) => open?,
                Err(_) => return Ok(false),
            };
            if !open {
                return Err(io::Error::other(format!(
                    "the session ended before it was told about leadership: {:?}",
                    self.ended
                )));
            }
        }
    }

    /// Drops unread frames for `domain` that were filed while waiting for a reply already read.
    /// The caller checks the clock log's wire order before discarding them.
    pub(crate) fn discard_queued_clock_frames_for(&mut self, domain: &DomainName) {
        self.pending_clock_frames
            .retain(|frame| frame.domain() != domain);
    }

    /// Sends a request attaching the session to the clock of `domain`, without waiting for its
    /// reply.
    pub(crate) async fn send_domain_clock_attach(
        &mut self,
        domain: DomainName,
    ) -> io::Result<RequestId> {
        let request = ClientRequest::AttachDomainClock(AttachDomainClockRequest { domain });
        let request_id = self.send_request(request).await?;
        Ok(request_id)
    }

    /// Sends a request detaching the session from the clock of `domain`, without waiting for its
    /// reply.
    pub(crate) async fn send_domain_clock_detach(
        &mut self,
        domain: DomainName,
    ) -> io::Result<RequestId> {
        let request = ClientRequest::DetachDomainClock(DetachDomainClockRequest { domain });
        let request_id = self.send_request(request).await?;
        Ok(request_id)
    }

    /// Waits for the next domain clock frame no step has taken yet.
    pub(crate) async fn try_next_clock_frame(
        &mut self,
        timeout_duration: Duration,
    ) -> io::Result<Option<TestClockFrame>> {
        let deadline = Instant::now() + timeout_duration;
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(frame) = self.pending_clock_frames.pop_front() {
                return Ok(Some(frame));
            }
            let read = nervix_primitives::time::timeout_at(deadline, self.read_frame()).await;
            let open = match read {
                Ok(open) => open?,
                Err(_) => return Ok(None),
            };
            if !open {
                return Err(io::Error::other(format!(
                    "the session ended before a domain clock frame: {:?}",
                    self.ended
                )));
            }
        }
    }

    /// Records a frame about `subscription` that arrived while the session did not hold it.
    fn record_outside_lifetime(&mut self, frame: &str, subscription: &SubscriptionHandle) {
        let when = if self.closed_subscriptions.contains(subscription) {
            "after it was closed"
        } else {
            "before it was announced"
        };
        self.frames_outside_lifetime.push(format!(
            "{frame} for subscription '{}' generation {} {when}",
            subscription.name, subscription.generation
        ));
    }

    /// Every frame about a subscription that arrived outside the lifetime the session was told.
    pub(crate) fn frames_outside_lifetime(&self) -> &[String] {
        &self.frames_outside_lifetime
    }

    /// Every row any subscription of the session delivered so far.
    pub(crate) fn delivered_payloads(&self) -> &[String] {
        &self.delivered_payloads
    }

    /// How many rows the server told the session that subscriptions named `subscription` lost.
    pub(crate) fn lost_rows(&self, subscription: &SubscriptionName) -> u64 {
        match self.lost_rows.get(subscription) {
            Some(lost) => *lost,
            None => 0,
        }
    }

    /// Waits for the terminal reply of `request_id`.
    pub(crate) async fn reply_to(&mut self, request_id: RequestId) -> io::Result<ReplyBody> {
        let deadline = Instant::now() + REPLY_TIMEOUT;
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(reply) = self.replies.remove(&request_id) {
                self.outstanding.remove(&request_id);
                return Ok(reply);
            }
            let read = nervix_primitives::time::timeout_at(deadline, self.read_frame()).await;
            let open = match read {
                Ok(open) => open?,
                Err(_) => {
                    return Err(io::Error::other(format!(
                        "timed out waiting for the reply to request {request_id}"
                    )));
                }
            };
            if !open {
                return Err(io::Error::other(format!(
                    "the session ended before request {request_id} was answered: {:?}",
                    self.ended
                )));
            }
        }
    }

    fn route(query: &str) -> io::Result<CommandRoute> {
        let parsed = with_statement_grammar(|grammar| grammar.parse_sources(query));
        let Ok(statements) = parsed else {
            return Ok(CommandRoute::Command);
        };
        let subscription_statements = statements
            .iter()
            .filter(|parsed| {
                matches!(
                    parsed.statement,
                    ClientStatement::CreateSubscription(_) | ClientStatement::DeleteSubscription(_)
                )
            })
            .count();
        if subscription_statements == 0 {
            return Ok(CommandRoute::Command);
        }
        if statements.len() != 1 {
            return Err(io::Error::other(
                "the harness sends a subscription statement as its own request",
            ));
        }
        let Some(parsed) = statements.into_iter().next() else {
            return Ok(CommandRoute::Command);
        };
        match parsed.statement {
            ClientStatement::CreateSubscription(_) => Ok(CommandRoute::Subscribe),
            ClientStatement::DeleteSubscription(delete) => {
                Ok(CommandRoute::Unsubscribe(delete.name))
            }
            _ => Ok(CommandRoute::Command),
        }
    }

    fn command_request(
        &self,
        query: &str,
        execution_reference: &str,
        expected_transaction_position: Option<TransactionPosition>,
    ) -> CommandRequest {
        CommandRequest {
            query: query.to_string(),
            domain: self.domain.clone(),
            execution_reference: self::execution_reference(execution_reference),
            expected_transaction_position,
            expected_preview: None,
        }
    }

    /// The position the next append to the bound transaction expects.
    fn expected_position(&self) -> Option<TransactionPosition> {
        let transaction = self.transaction.as_ref()?;
        if !transaction.lifecycle().is_active() {
            return None;
        }
        Some(transaction.accepted_operations())
    }

    /// Sends a command without waiting for its reply, and returns the request's identity.
    pub(crate) async fn send_command_request_with_reference(
        &mut self,
        query: &str,
        execution_reference: &str,
    ) -> io::Result<RequestId> {
        let request = self.command_request(query, execution_reference, self.expected_position());
        let request_id = self.send_request(ClientRequest::Command(request)).await?;
        Ok(request_id)
    }

    /// The domain the session sends with its commands.
    pub(crate) fn domain(&self) -> Option<&DomainName> {
        self.domain.as_ref()
    }

    /// Sends `original` with the bytes that tell it apart from `variant` replaced by
    /// `replacement`.
    ///
    /// Both messages must encode to frames of one size that differ only in the one field the
    /// scenario alters, so every byte outside that field stays a valid part of the frame. This is
    /// how a scenario sends a value no typed request can hold, such as a cursor inside a
    /// character.
    pub(crate) async fn send_altered(
        &mut self,
        original: &ClientMessage,
        variant: &ClientMessage,
        replacement: &[u8],
    ) -> io::Result<()> {
        let original = original.encode(&self.limits).map_err(io::Error::other)?;
        let variant = variant.encode(&self.limits).map_err(io::Error::other)?;
        let original = original.into_bytes();
        let variant = variant.into_bytes();
        if original.len() != variant.len() {
            return Err(io::Error::other(
                "the altered field changes the size of the frame",
            ));
        }
        let mut differing = Vec::new();
        for (index, (left, right)) in original.iter().zip(variant.iter()).enumerate() {
            if left != right {
                differing.push(index);
            }
        }
        let (Some(&first), Some(&last)) = (differing.first(), differing.last()) else {
            return Err(io::Error::other("the variant does not alter the frame"));
        };
        if last - first + 1 != replacement.len() {
            return Err(io::Error::other(format!(
                "the altered field spans {} bytes, not the {} bytes of its replacement",
                last - first + 1,
                replacement.len()
            )));
        }
        let mut altered = original.to_vec();
        altered[first..=last].copy_from_slice(replacement);
        self.send_raw_frame(Bytes::from(altered)).await
    }

    /// The next request identity this session would use, reserved for a request a scenario
    /// encodes itself.
    pub(crate) fn reserve_request_id(&mut self) -> RequestId {
        let request_id = self.next_request_id();
        self.outstanding.insert(request_id);
        request_id
    }

    /// Why the server said it ends the session, once it said so.
    pub(crate) fn ending(&self) -> Option<&SessionEndReason> {
        self.ending.as_ref()
    }

    pub(crate) fn is_ended(&self) -> bool {
        self.ended.is_some()
    }

    pub(crate) async fn run_command(&mut self, query: &str) -> io::Result<String> {
        let result = self.run_command_result(query).await?;
        command_output(&result)
    }

    pub(crate) async fn run_command_result(&mut self, query: &str) -> io::Result<CommandOutcome> {
        let execution_reference = fresh_execution_reference();
        self.run_command_result_with_reference(query, &execution_reference)
            .await
    }

    pub(crate) async fn run_command_result_with_reference(
        &mut self,
        query: &str,
        execution_reference: &str,
    ) -> io::Result<CommandOutcome> {
        let request = self.command_request(query, execution_reference, self.expected_position());
        self.run_command_request(request).await
    }

    pub(crate) async fn run_command_result_with_reference_at_position(
        &mut self,
        query: &str,
        execution_reference: &str,
        expected_transaction_position: usize,
    ) -> io::Result<CommandOutcome> {
        let request = self.command_request(
            query,
            execution_reference,
            Some(TransactionPosition::new(expected_transaction_position)),
        );
        self.run_command_request(request).await
    }

    async fn run_command_request(&mut self, request: CommandRequest) -> io::Result<CommandOutcome> {
        match Self::route(&request.query)? {
            CommandRoute::Command => {}
            CommandRoute::Subscribe => {
                return self
                    .subscribe(&request.query, &request.execution_reference.to_string())
                    .await;
            }
            CommandRoute::Unsubscribe(name) => {
                return self
                    .unsubscribe(name, &request.execution_reference.to_string())
                    .await;
            }
        }
        let request_id = self.send_request(ClientRequest::Command(request)).await?;
        let body = self.reply_to(request_id).await?;
        let ReplyBody::Command(outcome) = body else {
            return Err(io::Error::other(format!(
                "a command was answered with {body:?}"
            )));
        };
        if outcome.transaction.is_some() {
            self.transaction = outcome.transaction.clone();
        }
        if let Some(transaction) = &outcome.transaction
            && !transaction.lifecycle().is_active()
        {
            self.transaction = None;
        }
        Ok(*outcome)
    }

    async fn subscribe(
        &mut self,
        statement: &str,
        execution_reference: &str,
    ) -> io::Result<CommandOutcome> {
        let domain = self
            .domain
            .clone()
            .ok_or_else(|| io::Error::other("a subscription needs an active domain"))?;
        let request = SubscribeRequest {
            domain,
            statement: statement.to_string(),
            subscription_type: SubscriptionType::Row,
            expected_schema: None,
        };
        let request_id = self.send_request(ClientRequest::Subscribe(request)).await?;
        let body = self.reply_to(request_id).await?;
        let ReplyBody::Subscribe(outcome) = body else {
            return Err(io::Error::other(format!(
                "a subscribe request was answered with {body:?}"
            )));
        };
        let succeeded = matches!(outcome.disposition, SubscribeDisposition::Opened(_));
        Ok(subscription_outcome(
            self::execution_reference(execution_reference),
            succeeded,
            outcome.message,
            outcome.diagnostics,
        ))
    }

    async fn unsubscribe(
        &mut self,
        subscription: SubscriptionName,
        execution_reference: &str,
    ) -> io::Result<CommandOutcome> {
        let request = UnsubscribeRequest { subscription };
        let request_id = self
            .send_request(ClientRequest::Unsubscribe(request))
            .await?;
        let body = self.reply_to(request_id).await?;
        let ReplyBody::Unsubscribe(outcome) = body else {
            return Err(io::Error::other(format!(
                "an unsubscribe request was answered with {body:?}"
            )));
        };
        let succeeded = matches!(outcome.disposition, UnsubscribeDisposition::Deleted(_));
        Ok(subscription_outcome(
            self::execution_reference(execution_reference),
            succeeded,
            outcome.message,
            outcome.diagnostics,
        ))
    }

    pub(crate) async fn attach_transaction(
        &mut self,
        transaction_id: &str,
    ) -> io::Result<AttachOutcome> {
        let request = AttachTransactionRequest {
            transaction_id: transaction_id.to_string(),
        };
        let request_id = self
            .send_request(ClientRequest::AttachTransaction(request))
            .await?;
        let body = self.reply_to(request_id).await?;
        let ReplyBody::Attach(outcome) = body else {
            return Err(io::Error::other(format!(
                "an attach request was answered with {body:?}"
            )));
        };
        if let AttachDisposition::Attached(status) = &outcome.disposition {
            self.transaction = Some(status.clone());
        }
        Ok(outcome)
    }

    /// Asks the server to stop waiting for `target` and returns the cancel request's identity.
    pub(crate) async fn cancel(&mut self, target: RequestId) -> io::Result<RequestId> {
        let request_id = self
            .send_request(ClientRequest::Cancel(CancelRequest { target }))
            .await?;
        Ok(request_id)
    }

    pub(crate) async fn try_next_subscription(
        &mut self,
        timeout_duration: Duration,
    ) -> io::Result<Option<TestSubscriptionEvent>> {
        self.read_subscription(Some(Instant::now() + timeout_duration))
            .await
    }

    /// Read the next row while the caller owns the deadline and cancellation of this borrow.
    /// A receipt observer keeps this read active across publication, then bounds its completion
    /// from the assertion step, so the publishing request does not consume the receive budget.
    pub(crate) async fn next_subscription(&mut self) -> io::Result<TestSubscriptionEvent> {
        let event = self.read_subscription(None).await?;
        Ok(event.assured("a read without a deadline ends only with a row or an error"))
    }

    async fn read_subscription(
        &mut self,
        deadline: Option<Instant>,
    ) -> io::Result<Option<TestSubscriptionEvent>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(event) = self.pending_subscriptions.pop_front() {
                return Ok(Some(event));
            }
            let open = match deadline {
                Some(deadline) => {
                    match nervix_primitives::time::timeout_at(deadline, self.read_frame()).await {
                        Ok(open) => open?,
                        Err(_) => return Ok(None),
                    }
                }
                None => self.read_frame().await?,
            };
            if !open {
                return Err(io::Error::other(format!(
                    "the session ended before a subscription event: {:?}",
                    self.ended
                )));
            }
        }
    }

    /// Sends an unsubscribe request without waiting for its reply, and returns its identity.
    pub(crate) async fn send_unsubscribe(
        &mut self,
        subscription: SubscriptionName,
    ) -> io::Result<RequestId> {
        let request = UnsubscribeRequest { subscription };
        let request_id = self
            .send_request(ClientRequest::Unsubscribe(request))
            .await?;
        Ok(request_id)
    }

    /// Waits for the next subscription the server ended.
    pub(crate) async fn try_next_subscription_end(
        &mut self,
        timeout_duration: Duration,
    ) -> io::Result<Option<SubscriptionEnded>> {
        let deadline = Instant::now() + timeout_duration;
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(ended) = self.pending_subscription_ends.pop_front() {
                return Ok(Some(ended));
            }
            let read = nervix_primitives::time::timeout_at(deadline, self.read_frame()).await;
            let open = match read {
                Ok(open) => open?,
                Err(_) => return Ok(None),
            };
            if !open {
                return Err(io::Error::other(format!(
                    "the session ended before a subscription ended: {:?}",
                    self.ended
                )));
            }
        }
    }

    /// Reads frames until the server has reported at least `rows` dropped rows of `subscription`,
    /// and returns how many it reported by then, or by the end of `timeout_duration`.
    pub(crate) async fn read_dropped_rows(
        &mut self,
        subscription: &str,
        rows: u64,
        timeout_duration: Duration,
    ) -> io::Result<u64> {
        let deadline = Instant::now() + timeout_duration;
        loop {
            nervix_primitives::task::consume_budget().await;
            let reported = self
                .delivery_losses
                .iter()
                .filter(|lost| lost.subscription.name.as_str() == subscription)
                .map(|lost| lost.dropped_rows.get())
                .sum();
            if reported >= rows {
                return Ok(reported);
            }
            let read = nervix_primitives::time::timeout_at(deadline, self.read_frame()).await;
            let open = match read {
                Ok(open) => open?,
                Err(_) => return Ok(reported),
            };
            if !open {
                return Err(io::Error::other(format!(
                    "the session ended before it reported {rows} dropped rows of subscription \
                     '{subscription}': {:?}",
                    self.ended
                )));
            }
        }
    }

    /// Reads and files every frame that arrives within `duration`.
    pub(crate) async fn read_for(&mut self, duration: Duration) -> io::Result<()> {
        let deadline = Instant::now() + duration;
        loop {
            nervix_primitives::task::consume_budget().await;
            let read = nervix_primitives::time::timeout_at(deadline, self.read_frame()).await;
            match read {
                Ok(open) => {
                    if !open? {
                        return Ok(());
                    }
                }
                Err(_) => return Ok(()),
            }
        }
    }

    pub(crate) async fn try_next_server_error(
        &mut self,
        timeout_duration: Duration,
    ) -> io::Result<Option<TestServerEvent>> {
        let deadline = Instant::now() + timeout_duration;
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(event) = self.pending_server_errors.pop_front() {
                return Ok(Some(event));
            }
            let read = nervix_primitives::time::timeout_at(deadline, self.read_frame()).await;
            let open = match read {
                Ok(open) => open?,
                Err(_) => return Ok(None),
            };
            if !open {
                return Err(io::Error::other(format!(
                    "the session ended before a server event: {:?}",
                    self.ended
                )));
            }
        }
    }

    /// Reads frames until the server ends the call, and returns the status it ended it with.
    pub(crate) async fn wait_until_ended(
        &mut self,
        timeout_duration: Duration,
    ) -> io::Result<Status> {
        let deadline = Instant::now() + timeout_duration;
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(status) = &self.ended {
                return Ok(status.clone());
            }
            let read = nervix_primitives::time::timeout_at(deadline, self.read_frame()).await;
            match read {
                Ok(open) => {
                    open?;
                }
                Err(_) => {
                    return Err(io::Error::other(
                        "timed out waiting for the server to end the session",
                    ));
                }
            }
        }
    }
}
