//! Downloading a completed backup's archive in the browser.
//!
//! A download is the `DownloadBackup` call carried over a console WebSocket of its own: one
//! request names the backup's execution reference, and the answer is one refusal or redirect, or
//! the archive's start, its chunks in order and a completion. Every chunk is checked against the
//! summary the backup reported as it arrives, and the archive reaches the browser as a download
//! only once its exact size and BLAKE3 digest match, so a partial or foreign archive is never
//! saved under the name the operator asked for.
//!
//! A download that fails in transport, stalls or ends early starts again from the first byte after
//! a pause, and one that is answered without a leader once the console's session names one, for as
//! long as the server retains the archive: until the instant the backup's summary names, which the
//! browser's clock measures because the console issued the backup's execution reference on it. Each
//! frame must arrive within the request timeout of the node the attempt reached; the download as a
//! whole is not bounded, because an archive may be far larger than any reply. A frame that arrives
//! as its timeout ends still counts.

use std::{num::NonZeroU64, pin::pin, time::Duration};

use error_stack::Report;
use futures_util::future::{Either, select};
use meticulous::ResultExt as _;
use nervix_client_wire::{
    BackupArchiveStart, BackupDownloadFailure, BackupDownloadMessage, BackupDownloadRequest,
    LeaderRedirect, NodeEndpoints,
    websocket::{CONSOLE_BACKUP_DOWNLOAD_PATH, ClientBackupDownloadWebSocketCodec, WebSocketData},
};
use nervix_models::{ArchiveDigest, BackupArchiveSummary, CommandExecutionReference};
use thiserror::Error;

use super::{
    attempt_wait::{AttemptCause, AttemptLimits, AttemptWait, next_attempt},
    browser::{Browser, CallSocket as _, DownloadedArchive, Received},
};
use crate::{
    leader_watch::LeaderFollower, pacing::ConsolePacing, redirect_chain::RedirectChain,
    web_console_websocket_url_from_base,
};

/// Why a backup's archive was not downloaded. The backup itself completed either way.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum DownloadError {
    #[error("authentication has ended. Sign in again to recover the backup download.")]
    AuthenticationRevoked,
    #[error("the server refused the download ({failure:?}): {message}")]
    Refused {
        failure: BackupDownloadFailure,
        message: String,
    },
    #[error("the download's connection failed")]
    Transport,
    #[error("no frame of the download arrived within {}", nervix_models::timing_text(*.timeout))]
    Stalled { timeout: Duration },
    #[error("the download ended before its archive completed")]
    Interrupted,
    #[error("the node does not retain the archive, and no leader console is known to ask instead")]
    NoLeader,
    #[error("the node that retains the archive advertises no console to download it from")]
    HolderUnreachable,
    #[error("the download was still being sent elsewhere when the archive's retention ended")]
    RedirectLoop,
    #[error("the server sent download frames out of order")]
    OutOfOrder,
    #[error("a download frame does not decode")]
    InvalidFrame,
    #[error("the archive's size or BLAKE3 digest is not the one the backup reported")]
    Mismatch,
    #[error("the console has no address to download the archive from")]
    NoAddress,
    #[error("the browser could not save the archive")]
    Save,
}

impl DownloadError {
    /// Whether downloading the archive again from its first byte may succeed: the server keeps
    /// an archive it could not read, and a transport failure says nothing about the archive.
    pub(crate) fn is_retryable(&self) -> bool {
        match self {
            Self::Refused { failure, .. } => *failure == BackupDownloadFailure::ReadFailed,
            Self::Transport | Self::Stalled { .. } | Self::Interrupted => true,
            Self::AuthenticationRevoked
            | Self::NoLeader
            | Self::HolderUnreachable
            | Self::RedirectLoop
            | Self::OutOfOrder
            | Self::InvalidFrame
            | Self::Mismatch
            | Self::NoAddress
            | Self::Save => false,
        }
    }
}

/// What a download received of the archive its backup reported, checked as it arrives.
pub(crate) struct ArchiveReceipt {
    total_bytes: NonZeroU64,
    digest: ArchiveDigest,
    received: u64,
    /// Non-security BLAKE3: checks downloaded bytes against the selected server summary.
    hasher: blake3::Hasher,
}

impl ArchiveReceipt {
    /// Non-security BLAKE3: starts a download consistency check; session policy owns trust.
    pub(crate) fn new(summary: &BackupArchiveSummary) -> Self {
        Self {
            total_bytes: summary.total_bytes,
            digest: summary.digest,
            received: 0,
            hasher: blake3::Hasher::new(),
        }
    }

    /// The bytes received so far.
    pub(crate) fn received(&self) -> u64 {
        self.received
    }

    /// Whether the archive a download starts is the one the backup reported.
    fn starts(&self, start: &BackupArchiveStart) -> bool {
        start.total_bytes == self.total_bytes && start.digest == self.digest
    }

    /// Takes one chunk, refusing an archive that grows past the size its backup reported.
    pub(crate) fn append(&mut self, bytes: &[u8]) -> Result<(), Report<DownloadError>> {
        let length = u64::try_from(bytes.len())
            .assured("a chunk held in memory is shorter than u64 counts on every target");
        let Some(received) = self.received.checked_add(length) else {
            return Err(Report::new(DownloadError::Mismatch));
        };
        if received > self.total_bytes.get() {
            return Err(Report::new(DownloadError::Mismatch));
        }
        self.hasher.update(bytes);
        self.received = received;
        Ok(())
    }

    /// Accepts the archive once every byte arrived with the reported digest.
    pub(crate) fn accept(&self) -> Result<(), Report<DownloadError>> {
        if self.received != self.total_bytes.get() {
            return Err(Report::new(DownloadError::Mismatch));
        }
        if ArchiveDigest::from_bytes(*self.hasher.finalize().as_bytes()) != self.digest {
            return Err(Report::new(DownloadError::Mismatch));
        }
        Ok(())
    }
}

/// Where one download attempt stands in the order its frames must follow.
pub(crate) enum AttemptStage {
    /// The start has not arrived.
    AwaitingStart,
    /// The start arrived, and the archive's chunks follow until its completion.
    Receiving,
}

/// What one frame did to a download attempt.
#[derive(Debug, PartialEq)]
pub(crate) enum FrameStep {
    /// The next frame follows.
    Continue,
    /// Every byte arrived and matches the summary.
    Complete,
    /// The node does not retain the archive and is not the leader.
    Redirect(LeaderRedirect),
    /// Another node retains the archive.
    Holder(NodeEndpoints),
}

impl AttemptStage {
    /// Takes the next frame of an attempt, whose chunks `receipt` checks.
    pub(crate) fn accept(
        &mut self,
        message: &BackupDownloadMessage,
        receipt: &mut ArchiveReceipt,
    ) -> Result<FrameStep, Report<DownloadError>> {
        match (&self, message) {
            (Self::AwaitingStart, BackupDownloadMessage::Start(start)) => {
                if !receipt.starts(start) {
                    return Err(Report::new(DownloadError::Mismatch));
                }
                *self = Self::Receiving;
                Ok(FrameStep::Continue)
            }
            (Self::AwaitingStart, BackupDownloadMessage::NotLeader(redirect)) => {
                Ok(FrameStep::Redirect(redirect.clone()))
            }
            (Self::AwaitingStart, BackupDownloadMessage::Holder(holder)) => {
                Ok(FrameStep::Holder(holder.clone()))
            }
            (Self::AwaitingStart | Self::Receiving, BackupDownloadMessage::Failed(failed)) => {
                Err(Report::new(DownloadError::Refused {
                    failure: failed.failure,
                    message: failed.message.clone(),
                }))
            }
            (Self::Receiving, BackupDownloadMessage::Chunk(chunk)) => {
                receipt.append(chunk.bytes())?;
                Ok(FrameStep::Continue)
            }
            (Self::Receiving, BackupDownloadMessage::Complete) => {
                receipt.accept()?;
                Ok(FrameStep::Complete)
            }
            (
                Self::AwaitingStart,
                BackupDownloadMessage::Chunk(_) | BackupDownloadMessage::Complete,
            )
            | (
                Self::Receiving,
                BackupDownloadMessage::Start(_)
                | BackupDownloadMessage::NotLeader(_)
                | BackupDownloadMessage::Holder(_),
            ) => Err(Report::new(DownloadError::OutOfOrder)),
        }
    }
}

/// The archive one completed backup assembled, and where the console downloads it from.
pub(crate) struct ArchiveDownload {
    pub(crate) reference: CommandExecutionReference,
    pub(crate) summary: BackupArchiveSummary,
    /// The console of the node whose session reported the backup, where the download starts. That
    /// node streams the archive when it retains it, or names the node that does.
    pub(crate) base_url: Option<String>,
    /// What the console's session learns about the leader while the download runs.
    pub(crate) leader: LeaderFollower,
    pub(crate) auth_token: String,
    pub(crate) credential_revision: Option<nervix_models::CredentialRevision>,
    /// The name the browser saves the archive under.
    pub(crate) file_name: String,
    /// The pacing the download follows: the session's when it starts, and then that of the node
    /// each attempt's opening reached.
    pub(crate) pacing: ConsolePacing,
}

/// How one attempt ended, when it did not fail.
enum AttemptEnd<A> {
    /// Every byte arrived and matched; the browser keeps the archive.
    Complete(A),
    /// The download goes on at the leader's console.
    Redirect(LeaderRedirect),
    /// The download goes on at the console of the node that retains the archive.
    Holder(NodeEndpoints),
}

impl ArchiveDownload {
    /// Downloads the archive in `browser` and saves it there, starting again from the first byte
    /// after every failure a retry may overcome, until the archive is retained no longer. `progress`
    /// is told every byte count received.
    pub(crate) async fn run<B: Browser>(
        mut self,
        browser: &B,
        progress: impl Fn(u64) + Copy,
    ) -> Result<(), Report<DownloadError>> {
        // Every attempt that does not end the download names why, before the retention is checked.
        let mut last_failure: Report<DownloadError>;
        // The console the download started from, or the leader's once the session named one, which
        // a download that fails at the archive's holder asks again: that node names the holder
        // again, or answers why it cannot.
        let mut reporting_console = self.base_url.clone();
        let mut at_holder = false;
        let mut consoles = RedirectChain::starting_at(self.base_url.as_deref());
        loop {
            progress(0);
            self.leader.begin_attempt();
            let ended = self.attempt(browser, progress).await;
            // Why the next attempt has to wait, or `None` when it goes out at once.
            let cause = match ended {
                Ok(AttemptEnd::Complete(archive)) => return self.save(archive),
                Ok(AttemptEnd::Redirect(redirect)) => match redirect_console(&redirect) {
                    Some(leader) => {
                        let next = consoles.follow(&leader);
                        self.base_url = Some(leader);
                        at_holder = false;
                        last_failure = Report::new(DownloadError::RedirectLoop);
                        AttemptCause::of_redirect(next)
                    }
                    // No leader is known yet: wait until the session names one, then ask again.
                    None => {
                        last_failure = Report::new(DownloadError::NoLeader);
                        Some(AttemptCause::NoLeader)
                    }
                },
                Ok(AttemptEnd::Holder(holder)) => match holder.web_console_uri {
                    Some(console) => {
                        let console = console.to_string();
                        let next = consoles.follow(&console);
                        self.base_url = Some(console);
                        at_holder = true;
                        last_failure = Report::new(DownloadError::RedirectLoop);
                        AttemptCause::of_redirect(next)
                    }
                    // The holder advertises no console yet, and no message tells the console when
                    // discovery established it: ask again after a pause.
                    None => {
                        last_failure = Report::new(DownloadError::HolderUnreachable);
                        Some(AttemptCause::Unannounced)
                    }
                },
                Err(failure) => {
                    if !failure.current_context().is_retryable() {
                        return Err(failure);
                    }
                    if at_holder {
                        self.base_url.clone_from(&reporting_console);
                        at_holder = false;
                    }
                    last_failure = failure;
                    Some(AttemptCause::Unannounced)
                }
            };
            // Once the server retains the archive no longer, no later attempt can download it.
            let limits = AttemptLimits {
                pause: self.pacing.web_console().restoration_backoff(),
                over_at: Some(self.summary.retained_until),
            };
            let Some(cause) = cause else {
                if limits.are_over(browser) {
                    return Err(last_failure);
                }
                continue;
            };
            match next_attempt(browser, &mut self.leader, cause, limits).await {
                AttemptWait::Over => return Err(last_failure),
                AttemptWait::LeaderNamed => {
                    self.base_url = self.leader.console();
                    reporting_console.clone_from(&self.base_url);
                    at_holder = false;
                }
                AttemptWait::Paused => {}
            }
            consoles.paused_at(self.base_url.as_deref());
        }
    }

    /// Downloads the archive once, from the console the download is addressed to.
    async fn attempt<B: Browser>(
        &mut self,
        browser: &B,
        progress: impl Fn(u64),
    ) -> Result<AttemptEnd<B::Archive>, Report<DownloadError>> {
        let Some(url) = self.socket_url() else {
            return Err(Report::new(DownloadError::NoAddress));
        };
        let Some(mut socket) = browser.open(&url) else {
            return Err(Report::new(DownloadError::Transport));
        };
        let opening_timeout = self.pacing.web_console().request_timeout();
        let opening = super::browser::read_opening(browser, &mut socket, opening_timeout).await;
        let opened = match opening {
            Ok(opened) => opened,
            Err(report) => {
                let context = match report.current_context() {
                    super::browser::CallOpeningError::AuthenticationRevoked => {
                        DownloadError::AuthenticationRevoked
                    }
                    super::browser::CallOpeningError::Transport => DownloadError::Transport,
                    super::browser::CallOpeningError::TimedOut => DownloadError::Stalled {
                        timeout: opening_timeout,
                    },
                    super::browser::CallOpeningError::Invalid => DownloadError::InvalidFrame,
                };
                return Err(report.change_context(context));
            }
        };
        if !opened.credential_revision.matches(self.credential_revision) {
            return Err(Report::new(DownloadError::AuthenticationRevoked));
        }
        self.credential_revision = Some(opened.credential_revision);
        // This attempt and the pauses after it follow the node its opening reached.
        self.pacing.adopt(opened.pacing);
        let limits = opened.limits;
        let frame_timeout = self.pacing.web_console().request_timeout();
        let codec = ClientBackupDownloadWebSocketCodec::new(limits);
        let request = BackupDownloadRequest {
            execution_reference: self.reference.clone(),
        }
        .encode(&limits)
        .assured("an execution reference is far shorter than a frame");
        if socket.send(Vec::from(codec.encode(request))).await.is_err() {
            return Err(Report::new(DownloadError::Transport));
        }
        let mut stage = AttemptStage::AwaitingStart;
        let mut receipt = ArchiveReceipt::new(&self.summary);
        let mut archive = browser.new_archive();
        loop {
            let message = next_frame(browser, &mut socket, &codec, frame_timeout).await?;
            match stage.accept(&message, &mut receipt)? {
                FrameStep::Continue => {}
                FrameStep::Complete => return Ok(AttemptEnd::Complete(archive)),
                FrameStep::Redirect(redirect) => return Ok(AttemptEnd::Redirect(redirect)),
                FrameStep::Holder(holder) => return Ok(AttemptEnd::Holder(holder)),
            }
            let BackupDownloadMessage::Chunk(chunk) = &message else {
                continue;
            };
            // Each checked chunk leaves the page at once, so the archive never accumulates as one
            // buffer here.
            if archive.keep(chunk.bytes()).is_err() {
                return Err(Report::new(DownloadError::Save));
            }
            progress(receipt.received());
        }
    }

    fn socket_url(&self) -> Option<String> {
        let base = self.base_url.as_deref()?;
        let base = url::Url::parse(base).ok()?;
        web_console_websocket_url_from_base(&base, CONSOLE_BACKUP_DOWNLOAD_PATH, &self.auth_token)
    }

    /// Hands the verified archive to the browser as a download named after the backup's file.
    fn save<A: DownloadedArchive>(&self, archive: A) -> Result<(), Report<DownloadError>> {
        match archive.save(&self.file_name) {
            Ok(()) => Ok(()),
            Err(failure) => Err(Report::new(failure).change_context(DownloadError::Save)),
        }
    }
}

/// The next frame of a download, which must arrive within `timeout`, the request timeout of the
/// node the attempt reached.
async fn next_frame<B: Browser>(
    browser: &B,
    socket: &mut B::Socket,
    codec: &ClientBackupDownloadWebSocketCodec,
    timeout: Duration,
) -> Result<BackupDownloadMessage, Report<DownloadError>> {
    let received = pin!(socket.receive());
    let waited = pin!(nervix_primitives::declare_timer!(
        deadline,
        "Bounds the wait for the next archive or restore response",
        browser.wait(timeout)
    ));
    let received = match select(received, waited).await {
        Either::Left((received, _)) => received,
        Either::Right(((), _)) => return Err(Report::new(DownloadError::Stalled { timeout })),
    };
    let data = match received {
        Received::Binary(payload) => WebSocketData::Binary(payload.into()),
        Received::Text => WebSocketData::Text,
        // A close before the completion, or a failed connection, ends the attempt early.
        Received::Ended => return Err(Report::new(DownloadError::Interrupted)),
        Received::AuthenticationRevoked => {
            return Err(Report::new(DownloadError::AuthenticationRevoked));
        }
    };
    let frame = match codec.decode(data) {
        Ok(frame) => frame,
        Err(error) => return Err(error.change_context(DownloadError::InvalidFrame)),
    };
    match BackupDownloadMessage::decode(&frame) {
        Ok(message) => Ok(message),
        Err(error) => Err(error.change_context(DownloadError::InvalidFrame)),
    }
}

/// The console of the leader a redirect names, when it advertises one.
fn redirect_console(redirect: &LeaderRedirect) -> Option<String> {
    let leader = redirect.leader.as_ref()?;
    let console = leader.web_console_uri.as_ref()?;
    Some(console.to_string())
}
