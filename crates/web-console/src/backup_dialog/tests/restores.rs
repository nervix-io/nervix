//! The restore driver against the in-memory browser: how it measures an archive file, streams it
//! in chunks within the connection's room, stops when the leader answers early, follows the
//! leader, streams again while the outcome is unknown, reports what it could not learn, and keeps
//! a restore an earlier attempt may have run unknown when a later attempt ends without its outcome.

use std::{cell::Cell, time::Duration};

use error_stack::Report;
use futures_util::FutureExt as _;
use leptos::prelude::{GetUntracked as _, Owner};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    CommandDisposition, LeaderRedirect, NodeEndpoints, OutcomeOrigin, RestoreChunk,
    RestoreDisposition, RestoreMessage, RestoreReply, RestoreUploadFailure, SessionPacing,
    UnknownOutcomeCause,
    websocket::{ServerRestoreWebSocketCodec, WebSocketData},
};
use nervix_models::{
    ArchiveDigest, ClusterNodeName, CommandExecutionReference, RestoreArchive, RestoreMode,
    RestoreStepOutcome, Setting, WebConsoleCapabilities,
};

use super::{dialog_signals, outcome, reference, restore_report};
use crate::{
    SESSION_LIMITS,
    backup_dialog::{
        RestoreProgress,
        browser::{
            Received,
            in_memory::{InMemoryBrowser, MemoryFile, Reply, Script},
        },
        restore_stream::{
            DRAIN_POLL, MEASURE_SLICE_BYTES, RestoreEnd, RestoreStreamError, RestoreUpload,
            drain_polls, measure_archive, queued_bytes_limit,
        },
    },
    leader_watch::LeaderWatch,
    pacing::ConsolePacing,
};

const CONSOLE: &str = "http://127.0.0.1:47420";
const LEADER_CONSOLE: &str = "http://127.0.0.1:47421";
const STATEMENT: &str = "RESTORE DOMAIN tenant AS tenant_copy FROM 'tenant.nvxb' DRY RUN;";

/// The pause before a restore is streamed again, at the declared restoration backoff.
fn retry_pause() -> Duration {
    ConsolePacing::default().web_console().restoration_backoff()
}

/// The declared request timeout, within which a connection must take each chunk.
fn request_timeout() -> Duration {
    ConsolePacing::default().web_console().request_timeout()
}

/// The length of an archive that streams as three chunks, the last one short.
fn archive_length() -> usize {
    let two_chunks = RestoreChunk::largest_bytes(&SESSION_LIMITS)
        .checked_mul(2)
        .assured("two chunks of a quarter mebibyte fit usize");
    two_chunks
        .checked_add(1000)
        .assured("a short third chunk after two fits usize")
}

/// A reading of queued bytes above the most a restore lets the browser hold: the declared restore
/// frame capacity in chunks of the default session frame.
fn over_the_cap() -> u32 {
    let capacity = ConsolePacing::default()
        .web_console()
        .restore_frame_capacity();
    let limit = queued_bytes_limit(capacity, &SESSION_LIMITS);
    let limit = u32::try_from(limit).assured("the declared queue fits the browser's count");
    limit
        .checked_add(1)
        .assured("one byte more than a mebibyte fits u32")
}

/// The bytes of an archive file of [`archive_length`] bytes.
fn archive_bytes() -> Vec<u8> {
    (0..archive_length())
        .map(|index| u8::try_from(index % 251).assured("a remainder of 251 fits a byte"))
        .collect()
}

fn archive_of(bytes: &[u8]) -> RestoreArchive {
    let length = u64::try_from(bytes.len()).assured("a test archive's length fits u64");
    RestoreArchive {
        total_bytes: std::num::NonZeroU64::new(length).assured("a test archive has bytes"),
        digest: ArchiveDigest::from_bytes(*blake3::hash(bytes).as_bytes()),
    }
}

fn upload(bytes: Vec<u8>) -> RestoreUpload<MemoryFile> {
    upload_of_session(LeaderWatch::new(Some(CONSOLE.to_string())), bytes)
}

/// A restore started in the console whose session learns of the leader through `session`.
fn upload_of_session(session: LeaderWatch, bytes: Vec<u8>) -> RestoreUpload<MemoryFile> {
    RestoreUpload {
        reference: reference(),
        statement: STATEMENT.to_string(),
        archive: archive_of(&bytes),
        file: MemoryFile::readable(bytes),
        base_url: Some(CONSOLE.to_string()),
        leader: session.follow(),
        auth_token: "token".to_string(),
        credential_revision: None,
        pacing: ConsolePacing::default(),
    }
}

/// The binary message that carries `disposition` as the server's reply.
fn reply(disposition: RestoreDisposition) -> Received {
    let reply = RestoreReply {
        request_id: None,
        disposition,
    };
    let frame = reply
        .encode(&SESSION_LIMITS)
        .assured("a test reply fits a frame");
    let codec = ServerRestoreWebSocketCodec::new(SESSION_LIMITS);
    Received::Binary(Vec::from(codec.encode(frame)))
}

fn answered(disposition: CommandDisposition) -> Received {
    reply(RestoreDisposition::Outcome(Box::new(outcome(disposition))))
}

fn completed() -> Received {
    answered(CommandDisposition::Completed {
        already_existed: false,
    })
}

/// A connection whose server answers with `received` once `after_sent` messages arrived.
fn answering_after(after_sent: usize, received: Received) -> Script {
    Script {
        replies: [Reply {
            after_sent,
            received,
        }]
        .into(),
        ..Script::default()
    }
}

/// A connection whose server answers with `received` once the start and every chunk arrived.
fn answering_at_the_end(received: Received) -> Script {
    answering_after(4, received)
}

/// How a restore in the in-memory browser ended, and the last progress it reported.
struct Ended {
    result: Result<RestoreEnd, Report<RestoreStreamError>>,
    sent: u64,
}

impl Ended {
    fn failure(&self) -> &RestoreStreamError {
        let Err(failure) = &self.result else {
            panic!("the restore was expected to fail: {:?}", self.result);
        };
        failure.current_context()
    }
}

/// Runs `upload` in `browser`, whose timers elapse at once.
fn run(upload: RestoreUpload<MemoryFile>, browser: &InMemoryBrowser) -> Ended {
    let sent = Cell::new(0);
    let progress = |done: u64, _total: u64| sent.set(done);
    let result = upload
        .run(browser, progress)
        .now_or_never()
        .assured("an in-memory restore never waits on the network");
    Ended {
        result,
        sent: sent.get(),
    }
}

/// The restore frames the server received, in order.
fn received_by_server(sent: &[Vec<u8>]) -> Vec<RestoreMessage> {
    let codec = ServerRestoreWebSocketCodec::new(SESSION_LIMITS);
    let mut messages = Vec::with_capacity(sent.len());
    for payload in sent {
        let frame = codec
            .decode(WebSocketData::Binary(payload.clone().into()))
            .assured("the console sends restore frames");
        messages.push(RestoreMessage::decode(&frame).assured("each restore frame decodes"));
    }
    messages
}

fn redirect_to(console: Option<&str>) -> LeaderRedirect {
    let leader = console.map(|console| NodeEndpoints {
        node: ClusterNodeName::parse("node-2").assured("the test node name is valid"),
        grpc_uri: None,
        web_console_uri: Some(url::Url::parse(console).assured("the test URL parses")),
    });
    LeaderRedirect { leader }
}

#[test]
fn an_archive_file_is_measured_and_digested_slice_by_slice() {
    let slice = usize::try_from(MEASURE_SLICE_BYTES).assured("a 4 MiB slice fits usize");
    let length = slice
        .checked_add(5)
        .assured("a slice and five bytes fit usize");
    let bytes = vec![7_u8; length];
    let file = MemoryFile::readable(bytes.clone());
    let reads = std::cell::RefCell::new(Vec::new());
    let progress = |done: u64, total: u64| reads.borrow_mut().push((done, total));
    let measured = measure_archive(&file, progress)
        .now_or_never()
        .assured("an in-memory file reads at once")
        .assured("a readable file measures");
    assert_eq!(measured, archive_of(&bytes));
    let total = u64::try_from(length).assured("the test length fits u64");
    assert_eq!(
        reads.into_inner(),
        vec![(MEASURE_SLICE_BYTES, total), (total, total)]
    );

    let empty = MemoryFile::readable(Vec::new());
    let refused = measure_archive(&empty, |_, _| {})
        .now_or_never()
        .assured("an empty file is refused at once");
    let Err(error) = refused else {
        panic!("an empty archive file is refused");
    };
    assert_eq!(*error.current_context(), RestoreStreamError::EmptyArchive);

    let unreadable = MemoryFile::unreadable(vec![1, 2, 3]);
    let refused = measure_archive(&unreadable, |_, _| {})
        .now_or_never()
        .assured("an unreadable file is refused at once");
    let Err(error) = refused else {
        panic!("an unreadable archive file is refused");
    };
    assert_eq!(*error.current_context(), RestoreStreamError::ReadArchive);
}

#[test]
fn a_restore_streams_its_start_and_chunks_and_returns_the_reply() {
    let bytes = archive_bytes();
    let browser = InMemoryBrowser::with_scripts([answering_at_the_end(completed())]);
    let ended = run(upload(bytes.clone()), &browser);
    let Ok(RestoreEnd::Outcome(outcome)) = &ended.result else {
        panic!("the reply ends the restore: {:?}", ended.result);
    };
    assert_eq!(outcome.execution_reference, reference());
    let total = u64::try_from(bytes.len()).assured("the test length fits u64");
    assert_eq!(ended.sent, total);

    let observed = browser.observed();
    assert_eq!(
        observed.opened,
        vec!["ws://127.0.0.1:47420/console/backups/restore?auth=token".to_string()]
    );
    let messages = received_by_server(&observed.sent);
    let [RestoreMessage::Start(start), chunks @ ..] = messages.as_slice() else {
        panic!("a restore begins with its start");
    };
    assert_eq!(start.statement, STATEMENT);
    assert_eq!(start.execution_reference, reference());
    assert_eq!(start.archive, archive_of(&bytes));
    let mut streamed = Vec::with_capacity(bytes.len());
    for chunk in chunks {
        let RestoreMessage::Chunk(chunk) = chunk else {
            panic!("only chunks follow the start");
        };
        streamed.extend_from_slice(chunk.bytes());
    }
    assert_eq!(chunks.len(), 3);
    assert_eq!(streamed, bytes);
}

#[test]
fn a_restore_the_leader_answers_early_sends_nothing_more() {
    let refused = reply(RestoreDisposition::UploadFailed {
        failure: RestoreUploadFailure::DigestMismatch,
        message: "the archive's digest is not the declared one".to_string(),
    });
    let browser = InMemoryBrowser::with_scripts([answering_after(1, refused)]);
    let ended = run(upload(archive_bytes()), &browser);
    let Ok(RestoreEnd::Refused { failure, .. }) = &ended.result else {
        panic!("an early refusal ends the restore: {:?}", ended.result);
    };
    assert_eq!(*failure, RestoreUploadFailure::DigestMismatch);
    assert_eq!(
        browser.observed().sent.len(),
        1,
        "only the start was sent before the answer"
    );
}

#[test]
fn a_restore_waits_for_its_connection_to_drain_and_stalls_when_it_never_does() {
    let mut draining = answering_at_the_end(completed());
    draining.buffered = [over_the_cap(), over_the_cap()].into();
    let browser = InMemoryBrowser::with_scripts([draining]);
    let ended = run(upload(archive_bytes()), &browser);
    assert!(matches!(ended.result, Ok(RestoreEnd::Outcome(_))));
    assert_eq!(browser.observed().waits, vec![DRAIN_POLL, DRAIN_POLL]);

    // One more reading than the polls a stalled connection is given.
    let polls =
        usize::try_from(drain_polls(request_timeout())).assured("the drain polls fit usize");
    let readings = polls
        .checked_add(1)
        .assured("one more reading than the polls fits usize");
    let mut full = answering_at_the_end(completed());
    full.buffered = std::iter::repeat_n(over_the_cap(), readings).collect();
    let browser = InMemoryBrowser::with_scripts([full, answering_at_the_end(completed())]);
    let ended = run(upload(archive_bytes()), &browser);
    assert!(
        matches!(ended.result, Ok(RestoreEnd::Outcome(_))),
        "a stalled connection is streamed again: {:?}",
        ended.result
    );
    let observed = browser.observed();
    assert_eq!(observed.opened.len(), 2);
    assert_eq!(observed.waits.last(), Some(&retry_pause()));
}

#[test]
fn a_restore_follows_the_leader_and_streams_again_while_its_outcome_is_unknown() {
    let redirected = answering_at_the_end(answered(CommandDisposition::NotLeader(redirect_to(
        Some(LEADER_CONSOLE),
    ))));
    let no_leader =
        answering_at_the_end(answered(CommandDisposition::NotLeader(redirect_to(None))));
    let unknown = answering_at_the_end(answered(CommandDisposition::OutcomeUnknown(
        UnknownOutcomeCause::StillApplying,
    )));
    let browser = InMemoryBrowser::with_scripts([
        redirected,
        no_leader,
        unknown,
        answering_at_the_end(completed()),
    ]);
    let ended = run(upload(archive_bytes()), &browser);
    assert!(matches!(ended.result, Ok(RestoreEnd::Outcome(_))));
    let observed = browser.observed();
    let leader = "ws://127.0.0.1:47421/console/backups/restore?auth=token".to_string();
    assert_eq!(
        observed.opened,
        vec![
            "ws://127.0.0.1:47420/console/backups/restore?auth=token".to_string(),
            leader.clone(),
            leader.clone(),
            leader,
        ]
    );
    assert_eq!(observed.waits, vec![retry_pause(), retry_pause()]);
}

#[test]
fn a_restore_goes_on_at_the_leader_the_session_names_without_a_pause() {
    for waited in [
        CommandDisposition::NotLeader(redirect_to(None)),
        CommandDisposition::OutcomeUnknown(UnknownOutcomeCause::StillApplying),
    ] {
        let browser = InMemoryBrowser::with_scripts([
            answering_at_the_end(answered(waited)),
            answering_at_the_end(completed()),
        ])
        .holding_timers();
        let session = LeaderWatch::new(Some(CONSOLE.to_string()));
        let upload = upload_of_session(session, archive_bytes());
        let mut running = std::pin::pin!(upload.run(&browser, |_, _| ()));
        assert!(running.as_mut().now_or_never().is_none());
        session.no_leader_known();
        assert!(running.as_mut().now_or_never().is_none());
        assert_eq!(browser.observed().opened.len(), 1);
        session.leader_at(LEADER_CONSOLE.to_string());
        let ended = running
            .as_mut()
            .now_or_never()
            .assured("the named leader ends the restore's wait");
        assert!(matches!(ended, Ok(RestoreEnd::Outcome(_))));
        assert_eq!(
            browser.observed().opened,
            vec![
                "ws://127.0.0.1:47420/console/backups/restore?auth=token".to_string(),
                "ws://127.0.0.1:47421/console/backups/restore?auth=token".to_string(),
            ]
        );
    }
}

#[test]
fn a_restore_without_a_leader_ends_with_its_retry_validity_and_arms_no_pause() {
    let validity = Duration::from_secs(5);
    let pacing = SessionPacing::new(
        Setting::resolve(None, &()).assured("the default snapshot interval is valid"),
        Some(Setting::new(validity, &()).assured("five seconds is a valid retry validity")),
        WebConsoleCapabilities::default(),
    );
    let refused_early = answering_after(
        1,
        answered(CommandDisposition::NotLeader(redirect_to(None))),
    );
    let browser = InMemoryBrowser::with_scripts([refused_early]).announcing(pacing);
    let session = LeaderWatch::new(Some(CONSOLE.to_string()));
    session.no_leader_known();
    let ended = run(upload_of_session(session, archive_bytes()), &browser);
    assert!(ended.result.is_err());
    let observed = browser.observed();
    assert_eq!(observed.opened.len(), 1);
    assert_eq!(
        observed.waits,
        vec![validity],
        "only the end of the retry validity is timed while no leader is known"
    );
}

#[test]
fn a_restore_whose_outcome_stays_unknown_streams_again_until_its_announced_retry_validity_ends() {
    let validity = Duration::from_secs(5);
    let pacing = SessionPacing::new(
        Setting::resolve(None, &()).assured("the default snapshot interval is valid"),
        Some(Setting::new(validity, &()).assured("five seconds is a valid retry validity")),
        WebConsoleCapabilities::default(),
    );
    // The reference was issued as the browser's clock started, and the clock moves only while the
    // restore pauses between attempts, so the attempts fill the validity the opening announced and
    // one more starts as it ends. A further attempt would find no connection to open.
    let pauses = validity
        .as_nanos()
        .checked_div(retry_pause().as_nanos())
        .assured("the pause is positive");
    let pauses = usize::try_from(pauses).assured("the pauses of a short validity fit usize");
    let attempts = pauses.checked_add(1).assured("one more attempt fits usize");
    let mut scripts = Vec::with_capacity(attempts);
    for _ in 0..attempts {
        scripts.push(answering_at_the_end(answered(
            CommandDisposition::OutcomeUnknown(UnknownOutcomeCause::StillApplying),
        )));
    }
    let browser = InMemoryBrowser::with_scripts(scripts).announcing(pacing);
    let ended = run(upload(archive_bytes()), &browser);
    assert_eq!(*ended.failure(), RestoreStreamError::Exhausted);
    assert!(ended.failure().leaves_outcome_unknown());
    let observed = browser.observed();
    assert_eq!(observed.opened.len(), attempts);
    assert_eq!(observed.waits, vec![retry_pause(); pauses]);
    assert_eq!(
        attempts_of_one_restore(&observed.sent, &archive_bytes()),
        attempts
    );
}

#[test]
fn a_restore_that_cannot_learn_its_outcome_says_so() {
    let browser = InMemoryBrowser::default();
    let ended = run(upload(archive_bytes()), &browser);
    assert_eq!(*ended.failure(), RestoreStreamError::Transport);
    assert!(ended.failure().leaves_outcome_unknown());
    // The reference was issued as the browser's clock started, and every attempt pauses once, so
    // the attempts last exactly the declared retry validity, and one more starts as it ends.
    let validity = ConsolePacing::default().command_retry_validity();
    let pauses = validity
        .as_nanos()
        .checked_div(retry_pause().as_nanos())
        .assured("the pause is positive");
    let pauses = usize::try_from(pauses).assured("the pauses of the declared validity fit usize");
    let attempts = pauses.checked_add(1).assured("one more attempt fits usize");
    assert_eq!(browser.observed().opened.len(), attempts);

    let silent = Script::default();
    let browser = InMemoryBrowser::with_scripts([silent]);
    let ended = run(upload(archive_bytes()), &browser);
    assert_eq!(*ended.failure(), RestoreStreamError::Transport);

    let refused_send = Script {
        accepted: Some(1),
        ..Script::default()
    };
    let browser = InMemoryBrowser::with_scripts([refused_send]);
    let ended = run(upload(archive_bytes()), &browser);
    assert_eq!(*ended.failure(), RestoreStreamError::Transport);
    assert_eq!(browser.observed().sent.len(), 1, "the start was sent");
}

/// Every restore stream context of `failure`, from the outermost to the one it began with.
fn contexts(failure: &Report<RestoreStreamError>) -> Vec<RestoreStreamError> {
    let mut contexts = Vec::new();
    for frame in failure.frames() {
        if let Some(context) = frame.downcast_ref::<RestoreStreamError>() {
            contexts.push(context.clone());
        }
    }
    contexts
}

/// Where the dialog shows the restore under the test's reference once its stream ended in
/// `failure`.
fn shown(failure: &Report<RestoreStreamError>) -> RestoreProgress {
    Owner::new().with(|| {
        let backups = dialog_signals();
        backups.restore_failed(reference(), failure);
        backups.restore.get_untracked()
    })
}

/// Checks that every attempt the server received started with the same reference, statement and
/// archive, and returns how many attempts started.
fn attempts_of_one_restore(sent: &[Vec<u8>], bytes: &[u8]) -> usize {
    let mut starts = 0_usize;
    for message in received_by_server(sent) {
        let RestoreMessage::Start(start) = message else {
            continue;
        };
        assert_eq!(start.execution_reference, reference());
        assert_eq!(start.statement, STATEMENT);
        assert_eq!(start.archive, archive_of(bytes));
        starts = starts
            .checked_add(1)
            .assured("a test restore starts far fewer than usize::MAX attempts");
    }
    starts
}

/// Checks that a restore whose first attempt sent the whole archive and then ended as `earlier`
/// tells, once the next attempt cannot read the archive file, that its outcome is unknown under
/// its own reference, with the read failure beneath.
fn stays_unknown_when_the_next_attempt_cannot_read_the_archive(earlier: Script) {
    let bytes = archive_bytes();
    // The first attempt reads all three chunks; the next one cannot read its first.
    let upload = RestoreUpload {
        file: MemoryFile::readable_for(bytes.clone(), 3),
        ..upload(bytes.clone())
    };
    let browser = InMemoryBrowser::with_scripts([earlier, answering_at_the_end(completed())]);
    let ended = run(upload, &browser);
    let Err(failure) = &ended.result else {
        panic!("a restore whose next attempt cannot read its archive learns no outcome");
    };
    assert!(
        failure.current_context().leaves_outcome_unknown(),
        "an attempt that sent the whole archive may have run the restore, so a later attempt's \
         read failure leaves its outcome unknown: {failure:#}"
    );
    assert_eq!(
        contexts(failure).last(),
        Some(&RestoreStreamError::ReadArchive),
        "the read failure stays beneath: {failure:#}"
    );
    assert_eq!(attempts_of_one_restore(&browser.observed().sent, &bytes), 2);
    let RestoreProgress::Unknown {
        reference: unknown,
        reason,
    } = shown(failure)
    else {
        panic!("the dialog shows the restore's outcome as unknown: {failure:#}");
    };
    assert_eq!(unknown, reference());
    assert!(
        reason.contains(&RestoreStreamError::ReadArchive.to_string()),
        "the dialog names the read failure: {reason}"
    );
    assert!(
        reason.ends_with(&format!(
            "the outcome of restore '{}' is unknown",
            reference()
        )),
        "{reason}"
    );
}

#[test]
fn a_restore_whose_reply_was_lost_stays_unknown_when_the_next_attempt_cannot_read_the_archive() {
    stays_unknown_when_the_next_attempt_cannot_read_the_archive(answering_at_the_end(
        Received::Ended,
    ));
}

#[test]
fn a_restore_that_got_no_reply_stays_unknown_when_the_next_attempt_cannot_read_the_archive() {
    stays_unknown_when_the_next_attempt_cannot_read_the_archive(Script::default());
}

#[test]
fn a_restore_answered_as_unknown_stays_unknown_when_the_next_attempt_cannot_read_the_archive() {
    stays_unknown_when_the_next_attempt_cannot_read_the_archive(answering_at_the_end(answered(
        CommandDisposition::OutcomeUnknown(UnknownOutcomeCause::LeadershipLost),
    )));
}

#[test]
fn a_restore_redirected_once_streamed_stays_unknown_when_the_next_attempt_cannot_read_the_archive()
{
    // A leader that loses its leadership while the restore applies answers with a redirect too.
    stays_unknown_when_the_next_attempt_cannot_read_the_archive(answering_at_the_end(answered(
        CommandDisposition::NotLeader(redirect_to(Some(LEADER_CONSOLE))),
    )));
}

#[test]
fn a_restore_whose_reply_was_lost_stays_unknown_when_the_leader_refuses_a_later_stream() {
    // The leader refuses a stream before it looks the restore up, as when its cluster parameters
    // are unavailable, or while it stages the archive of a restore it admitted but does not hold,
    // so no refusal of a later stream settles an earlier one.
    for refusal in [
        RestoreUploadFailure::InvalidStream,
        RestoreUploadFailure::InvalidStatement,
        RestoreUploadFailure::SizeMismatch,
        RestoreUploadFailure::DigestMismatch,
        RestoreUploadFailure::QuotaExceeded,
        RestoreUploadFailure::StagingFailed,
    ] {
        let refused = reply(RestoreDisposition::UploadFailed {
            failure: refusal,
            message: "the leader's reason".to_string(),
        });
        let browser = InMemoryBrowser::with_scripts([
            answering_at_the_end(Received::Ended),
            answering_after(1, refused),
        ]);
        let ended = run(upload(archive_bytes()), &browser);
        let Err(failure) = &ended.result else {
            panic!(
                "a refusal of a later stream says nothing about the earlier one: {:?}",
                ended.result
            );
        };
        assert!(
            failure.current_context().leaves_outcome_unknown(),
            "{failure:#}"
        );
        let RestoreProgress::Unknown {
            reference: unknown,
            reason,
        } = shown(failure)
        else {
            panic!("the dialog shows the restore's outcome as unknown: {failure:#}");
        };
        assert_eq!(unknown, reference());
        assert!(
            reason.contains(&format!("{refusal:?}")) && reason.contains("the leader's reason"),
            "the dialog names the refusal: {reason}"
        );
    }
}

#[test]
fn a_restore_whose_reply_was_lost_stays_unknown_when_the_leader_no_longer_holds_its_reference() {
    // The leader answers a reference it no longer holds without the outcome of the restore an
    // earlier attempt may have had admitted under it.
    let expired = answering_after(1, answered(CommandDisposition::ExecutionReferenceExpired));
    let browser = InMemoryBrowser::with_scripts([answering_at_the_end(Received::Ended), expired]);
    let ended = run(upload(archive_bytes()), &browser);
    let Err(failure) = &ended.result else {
        panic!(
            "an expired reference says nothing about the earlier attempt: {:?}",
            ended.result
        );
    };
    assert!(
        failure.current_context().leaves_outcome_unknown(),
        "{failure:#}"
    );
    let RestoreProgress::Unknown {
        reference: unknown,
        reason,
    } = shown(failure)
    else {
        panic!("the dialog shows the restore's outcome as unknown: {failure:#}");
    };
    assert_eq!(unknown, reference());
    assert!(
        reason.contains("the server's message"),
        "the dialog names the leader's answer: {reason}"
    );
}

#[test]
fn a_restore_whose_reply_was_lost_stays_unknown_when_a_later_reply_names_another_execution() {
    let mut foreign = outcome(CommandDisposition::Completed {
        already_existed: false,
    });
    foreign.execution_reference =
        CommandExecutionReference::parse("0192d4e4-7b36-7c3e-9f00-000000000001")
            .assured("the test's foreign reference is a valid literal");
    let foreign = answering_after(1, reply(RestoreDisposition::Outcome(Box::new(foreign))));
    let browser = InMemoryBrowser::with_scripts([answering_at_the_end(Received::Ended), foreign]);
    let ended = run(upload(archive_bytes()), &browser);
    let Err(failure) = &ended.result else {
        panic!(
            "another execution's outcome says nothing about this restore: {:?}",
            ended.result
        );
    };
    assert!(
        failure.current_context().leaves_outcome_unknown(),
        "{failure:#}"
    );
    assert!(
        matches!(
            contexts(failure).last(),
            Some(RestoreStreamError::ReferenceMismatch { .. })
        ),
        "the mismatch stays beneath: {failure:#}"
    );
    let RestoreProgress::Unknown {
        reference: unknown, ..
    } = shown(failure)
    else {
        panic!("the dialog shows the restore's outcome as unknown: {failure:#}");
    };
    assert_eq!(unknown, reference());
}

#[test]
fn an_expired_reference_ends_a_restore_no_attempt_can_have_had_admitted() {
    let expired = answering_after(1, answered(CommandDisposition::ExecutionReferenceExpired));
    let browser = InMemoryBrowser::with_scripts([expired]);
    let ended = run(upload(archive_bytes()), &browser);
    let Ok(RestoreEnd::Outcome(outcome)) = &ended.result else {
        panic!(
            "the answer to the only attempt is the restore's outcome: {:?}",
            ended.result
        );
    };
    assert_eq!(
        outcome.disposition,
        CommandDisposition::ExecutionReferenceExpired
    );
}

#[test]
fn a_restore_no_attempt_sent_whole_is_refused_when_a_later_attempt_cannot_read_its_archive() {
    let bytes = archive_bytes();
    // The connection takes the start and the first chunk, and fails the second; the next
    // attempt cannot read its first chunk.
    let interrupted = Script {
        accepted: Some(2),
        ..Script::default()
    };
    let browser = InMemoryBrowser::with_scripts([interrupted, answering_at_the_end(completed())]);
    let ended = run(
        RestoreUpload {
            file: MemoryFile::readable_for(bytes.clone(), 2),
            ..upload(bytes.clone())
        },
        &browser,
    );
    assert_eq!(*ended.failure(), RestoreStreamError::ReadArchive);
    assert!(!ended.failure().leaves_outcome_unknown());
    assert_eq!(attempts_of_one_restore(&browser.observed().sent, &bytes), 2);

    // A follower answers at once, before the first chunk, and the leader's attempt cannot read
    // the archive.
    let redirected = answering_after(
        1,
        answered(CommandDisposition::NotLeader(redirect_to(Some(
            LEADER_CONSOLE,
        )))),
    );
    let browser = InMemoryBrowser::with_scripts([redirected, answering_at_the_end(completed())]);
    let ended = run(
        RestoreUpload {
            file: MemoryFile::unreadable(bytes.clone()),
            ..upload(bytes.clone())
        },
        &browser,
    );
    assert_eq!(*ended.failure(), RestoreStreamError::ReadArchive);
    assert_eq!(attempts_of_one_restore(&browser.observed().sent, &bytes), 2);
    let Err(failure) = &ended.result else {
        panic!("the read failure ends the restore");
    };
    assert_eq!(
        shown(failure),
        RestoreProgress::Refused {
            reason: RestoreStreamError::ReadArchive.to_string()
        },
        "no attempt could have run the restore, so nothing changed"
    );
}

#[test]
fn a_refusal_of_the_stream_that_sent_the_whole_archive_changed_nothing() {
    let refused = reply(RestoreDisposition::UploadFailed {
        failure: RestoreUploadFailure::DigestMismatch,
        message: "the archive's digest is not the declared one".to_string(),
    });
    let browser = InMemoryBrowser::with_scripts([answering_at_the_end(refused)]);
    let ended = run(upload(archive_bytes()), &browser);
    let Ok(RestoreEnd::Refused { failure, .. }) = &ended.result else {
        panic!(
            "the leader refused the only stream it was sent: {:?}",
            ended.result
        );
    };
    assert_eq!(*failure, RestoreUploadFailure::DigestMismatch);
}

#[test]
fn a_restore_whose_reply_was_lost_ends_with_the_outcome_a_later_attempt_recovers() {
    let browser = InMemoryBrowser::with_scripts([
        answering_at_the_end(Received::Ended),
        answering_after(1, completed()),
    ]);
    let ended = run(upload(archive_bytes()), &browser);
    let Ok(RestoreEnd::Outcome(outcome)) = &ended.result else {
        panic!("the recovered outcome ends the restore: {:?}", ended.result);
    };
    assert_eq!(outcome.execution_reference, reference());
    let observed = browser.observed();
    assert_eq!(attempts_of_one_restore(&observed.sent, &archive_bytes()), 2);
    assert_eq!(
        observed.sent.len(),
        5,
        "the leader answered the later attempt after its start, before any chunk"
    );
}

#[test]
fn an_unrecorded_request_failure_cannot_settle_an_earlier_possibly_admitted_restore() {
    for earlier_unknown in [false, true] {
        for after_sent in [1, 4] {
            let earlier = if earlier_unknown {
                answering_after(
                    1,
                    answered(CommandDisposition::OutcomeUnknown(
                        UnknownOutcomeCause::StillApplying,
                    )),
                )
            } else {
                answering_at_the_end(Received::Ended)
            };
            let mut later = outcome(CommandDisposition::Failed);
            later.diagnostics.push(nervix_client_wire::Diagnostic {
                message: "the attempt's structured diagnostic".to_string(),
                span: Some(
                    nervix_client_wire::SourceSpan::new(0, 7)
                        .assured("RESTORE occupies the first seven bytes"),
                ),
            });
            let browser = InMemoryBrowser::with_scripts([
                earlier,
                answering_after(
                    after_sent,
                    reply(RestoreDisposition::Outcome(Box::new(later.clone()))),
                ),
            ]);
            let bytes = archive_bytes();
            let ended = run(upload(bytes.clone()), &browser);
            let Ok(RestoreEnd::Unresolved(unrecorded)) = ended.result else {
                panic!(
                    "an unrecorded failure cannot settle the earlier attempt \
                     (unknown={earlier_unknown}, after_sent={after_sent}): {:?}",
                    ended.result
                );
            };
            assert_eq!(
                unrecorded.as_ref(),
                &later,
                "the entire typed later answer stays beneath"
            );
            Owner::new().with(|| {
                let backups = dialog_signals();
                backups.restore_ended(
                    RestoreEnd::Unresolved(unrecorded),
                    STATEMENT,
                    RestoreMode::Apply,
                    0,
                );
                let RestoreProgress::Unknown {
                    reference: unknown,
                    reason,
                } = backups.restore.get_untracked()
                else {
                    panic!("the dialog keeps the original restore unknown");
                };
                assert_eq!(unknown, reference());
                assert!(reason.contains(&later.message), "{reason}");
                let lines = super::terminal_texts(backups);
                assert_eq!(
                    lines.len(),
                    2,
                    "one uncertainty line and the original diagnostic"
                );
                assert!(lines[0].contains(reference().as_str()) && lines[0].contains("unknown"));
                assert_eq!(
                    lines[1],
                    "- RESTORE at 0..7: the attempt's structured diagnostic"
                );
            });
            assert_eq!(attempts_of_one_restore(&browser.observed().sent, &bytes), 2);
        }
    }
}

#[test]
fn an_unrecorded_request_failure_keeps_its_statement_diagnostics_beneath_uncertainty() {
    let mut later = outcome(CommandDisposition::Failed);
    later.statements.push(nervix_client_wire::StatementOutcome {
        disposition: nervix_client_wire::StatementDisposition::Failed,
        message: "the statement's failure".to_string(),
        diagnostics: vec![nervix_client_wire::Diagnostic {
            message: "the statement's structured diagnostic".to_string(),
            span: Some(
                nervix_client_wire::SourceSpan::new(0, 7)
                    .assured("RESTORE occupies the first seven bytes"),
            ),
        }],
    });
    let conclusion = crate::backup_dialog::RestoreConclusion::of(
        RestoreEnd::Unresolved(Box::new(later)),
        STATEMENT,
        RestoreMode::Apply,
        0,
    );
    assert!(matches!(conclusion.progress,
        RestoreProgress::Unknown { reference: own, .. } if own == reference()));
    let lines: Vec<_> = conclusion
        .lines
        .iter()
        .map(|line| line.text.as_str())
        .collect();
    assert_eq!(lines.len(), 3);
    assert!(lines[0].contains(reference().as_str()) && lines[0].contains("unknown"));
    assert_eq!(lines[1], "error: the statement's failure");
    assert_eq!(
        lines[2],
        "- RESTORE at 0..7: the statement's structured diagnostic"
    );
}

#[test]
fn an_initial_unrecorded_request_failure_is_definitive() {
    for after_sent in [1, 4] {
        let failed = outcome(CommandDisposition::Failed);
        let browser = InMemoryBrowser::with_scripts([answering_after(
            after_sent,
            reply(RestoreDisposition::Outcome(Box::new(failed.clone()))),
        )]);
        let ended = run(upload(archive_bytes()), &browser);
        assert_eq!(
            ended
                .result
                .as_ref()
                .assured("the initial refusal is final"),
            &RestoreEnd::Outcome(Box::new(failed))
        );
        assert_eq!(browser.observed().opened.len(), 1);
        assert!(browser.observed().waits.is_empty());
    }
}

#[test]
fn a_recorded_or_report_bearing_failure_settles_an_earlier_possibly_admitted_restore() {
    let mut recovered = outcome(CommandDisposition::Failed);
    recovered.origin = OutcomeOrigin::Recovered;
    let mut applied = outcome(CommandDisposition::Failed);
    applied.restore = Some(Box::new(restore_report(
        RestoreMode::Apply,
        [
            RestoreStepOutcome::Applied,
            RestoreStepOutcome::Failed,
            RestoreStepOutcome::NotAttempted,
        ],
    )));
    for failed in [recovered, applied] {
        let browser = InMemoryBrowser::with_scripts([
            answering_at_the_end(Received::Ended),
            answering_after(
                1,
                reply(RestoreDisposition::Outcome(Box::new(failed.clone()))),
            ),
        ]);
        let ended = run(upload(archive_bytes()), &browser);
        assert_eq!(
            ended
                .result
                .as_ref()
                .assured("the recorded or reported failure settles the restore"),
            &RestoreEnd::Outcome(Box::new(failed))
        );
        assert_eq!(browser.observed().opened.len(), 2);
    }
}

#[test]
fn a_restore_ends_at_once_when_its_file_or_reply_cannot_be_read() {
    let unreadable = RestoreUpload {
        file: MemoryFile::unreadable(archive_bytes()),
        ..upload(archive_bytes())
    };
    let browser = InMemoryBrowser::with_scripts([answering_at_the_end(completed())]);
    let ended = run(unreadable, &browser);
    assert_eq!(*ended.failure(), RestoreStreamError::ReadArchive);
    assert!(!ended.failure().leaves_outcome_unknown());

    // The reply the console cannot read arrived once the whole archive was sent, so the restore
    // may have run: the stream ends at once, its outcome unknown with the reply failure beneath.
    let browser = InMemoryBrowser::with_scripts([answering_at_the_end(Received::Text)]);
    let ended = run(upload(archive_bytes()), &browser);
    let Err(failure) = &ended.result else {
        panic!("a reply the console cannot read ends the restore");
    };
    assert_eq!(
        contexts(failure).last(),
        Some(&RestoreStreamError::InvalidReply)
    );
    assert!(
        failure.current_context().leaves_outcome_unknown(),
        "{failure:#}"
    );
    assert_eq!(browser.observed().opened.len(), 1);

    let browser = InMemoryBrowser::with_scripts([answering_at_the_end(completed())]);
    let ended = run(
        RestoreUpload {
            base_url: None,
            ..upload(archive_bytes())
        },
        &browser,
    );
    assert_eq!(*ended.failure(), RestoreStreamError::NoAddress);
}

#[test]
fn an_unreadable_restore_reply_naming_another_execution_leaves_its_own_outcome_unknown() {
    let mut foreign = outcome(CommandDisposition::Failed);
    foreign.execution_reference =
        nervix_models::CommandExecutionReference::parse("0192d4e4-7b36-7c3e-9f00-000000000001")
            .assured("a literal execution reference");
    assert_ne!(foreign.execution_reference, reference());
    let browser = InMemoryBrowser::with_scripts([answering_at_the_end(reply(
        RestoreDisposition::Outcome(Box::new(foreign)),
    ))]);
    let ended = run(upload(archive_bytes()), &browser);
    assert!(matches!(
        ended.failure(),
        RestoreStreamError::ReferenceMismatch { .. }
    ));
    assert_eq!(browser.observed().opened.len(), 1);
    shows_unknown(ended);
}

#[test]
fn an_unreadable_restore_reply_leaves_its_outcome_unknown() {
    let browser = InMemoryBrowser::with_scripts([answering_at_the_end(Received::Text)]);
    let ended = run(upload(archive_bytes()), &browser);
    assert_eq!(*ended.failure(), RestoreStreamError::InvalidReply);
    assert_eq!(browser.observed().opened.len(), 1);
    shows_unknown(ended);
}

#[test]
fn an_unreadable_restore_reply_answering_another_request_leaves_its_outcome_unknown() {
    let reply = RestoreReply {
        request_id: Some(nervix_client_wire::RequestId::new(
            std::num::NonZeroU64::new(2).assured("the fixture's request identity is nonzero"),
        )),
        disposition: RestoreDisposition::Outcome(Box::new(outcome(CommandDisposition::Failed))),
    };
    let frame = reply
        .encode(&SESSION_LIMITS)
        .assured("the reply fits one frame");
    let codec = ServerRestoreWebSocketCodec::new(SESSION_LIMITS);
    let received = Received::Binary(Vec::from(codec.encode(frame)));
    let browser = InMemoryBrowser::with_scripts([answering_at_the_end(received)]);
    let ended = run(upload(archive_bytes()), &browser);
    assert_eq!(*ended.failure(), RestoreStreamError::UnexpectedReply);
    assert_eq!(browser.observed().opened.len(), 1);
    shows_unknown(ended);
}

fn shows_unknown(ended: Ended) {
    assert!(
        ended.failure().leaves_outcome_unknown(),
        "an unreadable reply proves nothing about this restore"
    );
    leptos::prelude::Owner::new().with(|| {
        use leptos::prelude::GetUntracked as _;
        let backups = super::dialog_signals();
        let Err(failure) = ended.result else {
            panic!("the reply breaks W-3");
        };
        backups.restore_failed(reference(), &failure);
        assert!(matches!(
            backups.restore.get_untracked(),
            crate::backup_dialog::RestoreProgress::Unknown { reference: own, .. }
                if own == reference()
        ));
    });
}
