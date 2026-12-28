//! Steps that drive the session protocol directly.
//!
//! Layer: test harness.
//! - **Owns.** Requests a scenario names and answers by name, cancellations, altered and malformed
//!   frames, upload streams shaped the way the protocol does not allow, the typed dispositions and
//!   transport statuses a session reports, and the lifetime a session observes for each of its
//!   subscriptions.
//! - **Depends on.** The harness's own session client and the scenario cluster.
//! - **Must not know.** How the server correlates, admits or cancels a request.

use std::io::{BufRead as _, Seek as _};

use cucumber::{given, then, when};
use nervix_client_wire::{
    CancelState, CancellationStage, ClientMessage, ClientRequest, CommandDisposition,
    CommandRequest, DomainList, InspectTransactionRequest, InspectionOutcome, Leadership,
    ReplyBody, RequestId, RequestRejection, SessionEndReason, SubscriptionEndReason,
    SuggestRequest, SuggestionStatus, UnknownOutcomeCause, UnsubscribeDisposition,
    UploadDisposition,
};
use nervix_models::{
    CommandExecutionReference, ResourceUploadIdentity, SubscriptionName,
    TransactionInspectionRejection, TransactionInspectionTarget, parse_duration_text,
};

use super::*;
use crate::common::{
    command_probe::CommandRefusalPhase,
    raw_session::{PreparedCommand, open_raw_session, open_session_as},
};

/// How long a scenario waits for the server to end a session it broke.
const SESSION_END_TIMEOUT: Duration = Duration::from_secs(30);

/// The unchanged public-listener grace, measured from the actual stop request.
const CONNECTION_GRACE: Duration = Duration::from_secs(2);
const UNREAD_STOP_DEADLINE: Duration = Duration::from_secs(30);

pub(crate) enum UnreadSession {
    Open {
        node: String,
        port: u16,
        peer: crate::common::unread_session::UnreadSession,
    },
    Stopped(UnreadSessionStop),
}

pub(crate) struct UnreadSessionStop {
    node: String,
    port: u16,
    requested_at: Instant,
    node_elapsed: Duration,
    ended: crate::common::runner_observation::ObservedArrival<Result<(), h2::Error>>,
    log_offset: u64,
}

#[given("a native session on the leader reads nothing until request acceptance waits")]
async fn given_unread_native_session_waits(world: &mut ScenarioWorld) -> std::io::Result<()> {
    let node = world.cluster().wait_for_leader_among_running().await?;
    let endpoint = world.cluster().grpc_uri(&node)?;
    let port = url::Url::parse(&endpoint)
        .map_err(std::io::Error::other)?
        .port()
        .ok_or_else(|| std::io::Error::other("the native listener has a port"))?;
    let mut waiting = world
        .fault_injection
        .observe_session_backpressure_on(crate::common::cluster::node_name(&node));
    let peer = nervix_primitives::time::timeout(
        SESSION_END_TIMEOUT,
        crate::common::unread_session::UnreadSession::open(&endpoint),
    )
    .await
    .map_err(std::io::Error::other)??;
    // Cancel requests are answered inside accept_frame. The observer requires Pending and a full
    // control channel, so a cooperative-budget yield with room cannot satisfy this precondition.
    let request =
        nervix_primitives::time::timeout(SESSION_END_TIMEOUT, waiting.wait_for(Option::is_some))
            .await
            .map_err(std::io::Error::other)?
            .map_err(std::io::Error::other)?
            .verified("the wait predicate selected a request identity");
    append_cucumber_log_line(&format!(
        "unread native Exchange on {node}: request {request} is waiting for response capacity"
    ));
    world.unread_session = Some(UnreadSession::Open { node, port, peer });
    Ok(())
}

#[when("the node serving the unread native session is stopped")]
async fn when_unread_native_session_node_stops(world: &mut ScenarioWorld) -> std::io::Result<()> {
    let Some(UnreadSession::Open { node, port, peer }) = world.unread_session.take() else {
        return Err(std::io::Error::other(
            "an unread native session must be open",
        ));
    };
    let log_offset = std::fs::metadata("tests/logs/scenarios.log")?.len();
    let requested_at = Instant::now();
    world.cluster_mut().stop_node(&node).await?;
    let node_elapsed = requested_at.elapsed();
    let remaining = UNREAD_STOP_DEADLINE
        .checked_sub(requested_at.elapsed())
        .ok_or_else(|| std::io::Error::other("the unread peer held the node past its deadline"))?;
    let ended = nervix_primitives::time::timeout(remaining, peer.ended())
        .await
        .map_err(std::io::Error::other)?;
    world.unread_session = Some(UnreadSession::Stopped(UnreadSessionStop {
        node,
        port,
        requested_at,
        node_elapsed,
        ended,
        log_offset,
    }));
    Ok(())
}

#[then(
    "the unread native connection ends after its grace period and the stop completes within its \
     deadline"
)]
fn then_unread_native_session_was_cut(world: &mut ScenarioWorld) -> std::io::Result<()> {
    let Some(UnreadSession::Stopped(stopped)) = &world.unread_session else {
        return Err(std::io::Error::other(
            "the unread session's node must have stopped",
        ));
    };
    let elapsed = stopped
        .ended
        .received_at
        .checked_duration_since(stopped.requested_at)
        .ok_or_else(|| std::io::Error::other("the unread connection ended before the stop"))?;
    assert!(
        elapsed >= CONNECTION_GRACE && elapsed <= UNREAD_STOP_DEADLINE,
        "the unread connection must end after its {CONNECTION_GRACE:?} grace and within \
         {UNREAD_STOP_DEADLINE:?}; ended after {elapsed:?}: {:?}",
        stopped.ended.value
    );
    assert!(
        stopped.node_elapsed <= UNREAD_STOP_DEADLINE,
        "the node outlasted its shutdown deadline: {:?}",
        stopped.node_elapsed
    );
    let shutdown = world
        .cluster()
        .last_shutdown_outcome(&stopped.node)
        .verified("the node stop retained its shutdown outcome");
    assert_eq!(
        shutdown.stop_admission,
        nervix_server::application::ShutdownPhaseOutcome::Completed,
        "the listener join must finish after cutting the unread connection: {shutdown:?}"
    );
    let mut log = std::fs::File::open("tests/logs/scenarios.log")?;
    log.seek(std::io::SeekFrom::Start(stopped.log_offset))?;
    let scope = format!("scenario_node{{grpc_port={}}}", stopped.port);
    let mut cut = false;
    for line in std::io::BufReader::new(log).lines() {
        let line = line?;
        if line.contains(&scope)
            && line.contains(
                "public listeners still hold client connections after their grace period; cutting \
                 them",
            )
        {
            cut = true;
            break;
        }
    }
    assert!(
        cut,
        "the stopping node must log its connection cut within {scope}"
    );
    append_cucumber_log_line(&format!(
        "unread native Exchange on {}: connection ended after {elapsed:?}, node stopped after \
         {:?}, admission {:?}, scoped cut log present",
        stopped.node, stopped.node_elapsed, shutdown.stop_admission
    ));
    Ok(())
}

/// One named correlation and, for commands, the immutable request behind that correlation.
pub(crate) struct NamedRequest {
    id: RequestId,
    command: Option<PreparedCommand>,
}

impl NamedRequest {
    fn other(id: RequestId) -> Self {
        Self { id, command: None }
    }

    fn command(id: RequestId, command: PreparedCommand) -> Self {
        Self {
            id,
            command: Some(command),
        }
    }
}

fn active_session(world: &mut ScenarioWorld) -> &mut TestSession {
    world
        .active_session
        .as_mut()
        .expect("an active session must exist")
}

fn named_request(world: &ScenarioWorld, name: &str) -> RequestId {
    world
        .session_requests
        .get(name)
        .unwrap_or_else(|| panic!("request '{name}' was never sent"))
        .id
}

async fn reply_to_named(world: &mut ScenarioWorld, name: &str) -> ReplyBody {
    let request_id = named_request(world, name);
    active_session(world)
        .reply_to(request_id)
        .await
        .unwrap_or_else(|error| panic!("request '{name}' was not answered: {error}"))
}

fn execution_reference(raw: &str) -> CommandExecutionReference {
    CommandExecutionReference::parse(raw).expect("scenario execution references are valid")
}

#[when(expr = "the active session sends request {string} with this Plexus command")]
async fn when_active_session_sends_named_command(
    world: &mut ScenarioWorld,
    name: String,
    #[step] step: &Step,
) {
    let query = expand_placeholders(world, docstring(step));
    let reference = crate::common::raw_session::fresh_execution_reference();
    let command = active_session(world).prepare_command(&query, &reference);
    let request_id = command
        .send(active_session(world))
        .await
        .unwrap_or_else(|error| panic!("failed to send request '{name}': {error}"));
    append_cucumber_log_line(&format!(
        "named command {name}, node {:?}, request {request_id}, execution reference {reference}, \
         original position {:?}",
        world.active_session_node,
        command.expected_position()
    ));
    world
        .session_requests
        .insert(name, NamedRequest::command(request_id, command));
}

#[when(
    expr = "the active session sends request {string} with execution reference {string} and this \
            Plexus command"
)]
async fn when_active_session_sends_named_referenced_command(
    world: &mut ScenarioWorld,
    name: String,
    execution_reference: String,
    #[step] step: &Step,
) {
    let query = expand_placeholders(world, docstring(step));
    let reference = command_execution_reference(world, &execution_reference);
    let command = active_session(world).prepare_command(&query, &reference);
    let request_id = command
        .send(active_session(world))
        .await
        .unwrap_or_else(|error| panic!("failed to send request '{name}': {error}"));
    append_cucumber_log_line(&format!(
        "named command {name}, node {:?}, request {request_id}, execution reference {reference}, \
         original position {:?}",
        world.active_session_node,
        command.expected_position()
    ));
    world
        .session_requests
        .insert(name, NamedRequest::command(request_id, command));
}

#[then(expr = "request {string} reaches the durable command admission pause on node {string}")]
async fn then_named_request_reaches_durable_admission(
    world: &mut ScenarioWorld,
    name: String,
    node: String,
) {
    let node = expand_placeholders(world, &node);
    let node_name = crate::common::cluster::node_name(&node);
    let command = world
        .session_requests
        .get(&name)
        .verified("the scenario sent its named request")
        .command
        .as_ref()
        .verified("a durable command boundary belongs to a command request")
        .clone();
    let faults = world.fault_injection.clone();
    // This is the existing pause budget. A retry consumes the time left in it.
    nervix_primitives::time::timeout(Duration::from_secs(30), async {
        let mut pause = Box::pin(faults.wait_for_command_durable_admission_pause(&node_name));
        loop {
            nervix_primitives::task::consume_budget().await;
            let id = named_request(world, &name);
            let body = nervix_primitives::select! {
                () = &mut pause => {
                    append_cucumber_log_line(&format!("named command {name}, request {id}, execution reference {}, reached durable admission on {node}", command.reference()));
                    return;
                },
                body = active_session(world).reply_to(id) => body
                    .unwrap_or_else(|error| panic!("named command '{name}' transport failed before durable admission: {error}")),
            };
            let ReplyBody::Command(outcome) = body else {
                panic!("named command '{name}' ended before durable admission: {body:?}");
            };
            assert_eq!(&outcome.execution_reference, command.reference(), "the reply must retain its original execution reference");
            append_cucumber_log_line(&format!("named command {name}, request {id}, execution reference {}, before durable admission on {node}: {:?}: {}", command.reference(), outcome.disposition, outcome.message));
            assert!(command.awaits_recovery(&outcome), "named command '{name}' ended before its durable admission pause: {outcome:?}");
            nervix_primitives::time::sleep(crate::common::command_recovery::LEADER_POLL_INTERVAL).await;
            let repeated = command.send(active_session(world)).await
                .unwrap_or_else(|error| panic!("named command '{name}' retry transport failed: {error}"));
            world.session_requests.get_mut(&name).verified("the named request remains registered").id = repeated;
        }
    }).await.unwrap_or_else(|error| panic!("named command '{name}' did not reach durable admission on '{node}': {error}"));
}

#[when(expr = "the active session sends request {string} listing domains")]
async fn when_active_session_lists_domains(world: &mut ScenarioWorld, name: String) {
    let request_id = active_session(world)
        .send_request(ClientRequest::ListDomains)
        .await
        .unwrap_or_else(|error| panic!("failed to send request '{name}': {error}"));
    world
        .session_requests
        .insert(name, NamedRequest::other(request_id));
}

#[then(expr = "request {string} lists domain {string}")]
async fn then_request_lists_domain(world: &mut ScenarioWorld, name: String, domain: String) {
    let domain = expand_placeholders(world, &domain);
    let body = reply_to_named(world, &name).await;
    let ReplyBody::DomainList(DomainList { domains }) = body else {
        panic!("request '{name}' was answered with {body:?}");
    };
    assert!(
        domains.iter().any(|info| info.domain.as_str() == domain),
        "request '{name}' did not list domain '{domain}': {domains:?}"
    );
}

#[when(expr = "the active session sends request {string} completing {string} at byte {int}")]
async fn when_active_session_requests_completions(
    world: &mut ScenarioWorld,
    name: String,
    input: String,
    cursor: usize,
) {
    let session = active_session(world);
    let domain = session.domain().cloned();
    let request = SuggestRequest::new(input, cursor, domain)
        .unwrap_or_else(|error| panic!("request '{name}' has an invalid cursor: {error}"));
    let request_id = session
        .send_request(ClientRequest::Suggest(request))
        .await
        .unwrap_or_else(|error| panic!("failed to send request '{name}': {error}"));
    world
        .session_requests
        .insert(name, NamedRequest::other(request_id));
}

#[then(expr = "request {string} suggests {string}")]
async fn then_request_suggests(world: &mut ScenarioWorld, name: String, expected: String) {
    let body = reply_to_named(world, &name).await;
    let ReplyBody::Suggest(outcome) = body else {
        panic!("request '{name}' was answered with {body:?}");
    };
    assert!(
        outcome
            .suggestions
            .iter()
            .any(|suggestion| suggestion.value == expected),
        "request '{name}' did not suggest '{expected}': {:?}",
        outcome.suggestions
    );
}

#[when(
    expr = "the active session collects completion pages for {string} at byte {int} with page \
            size {int}"
)]
async fn when_active_session_collects_completion_pages(
    world: &mut ScenarioWorld,
    input: String,
    cursor: usize,
    page_size: usize,
) {
    let domain = active_session(world).domain().cloned();
    let page_size = u16::try_from(page_size).assured("scenario page size fits u16");
    let mut continuation = None;
    let mut seen_tokens = std::collections::BTreeSet::new();
    let mut values = Vec::new();
    let mut page_count = 0_usize;
    loop {
        nervix_primitives::task::consume_budget().await;
        let request = SuggestRequest::new(input.clone(), cursor, domain.clone())
            .assured("scenario cursor is a character boundary")
            .with_page(page_size, continuation.take())
            .assured("scenario page size is valid");
        let request_id = active_session(world)
            .send_request(ClientRequest::Suggest(request))
            .await
            .assured("the connected scenario session sends the completion page");
        let body = active_session(world)
            .reply_to(request_id)
            .await
            .assured("the connected scenario session receives the completion page");
        let ReplyBody::Suggest(outcome) = body else {
            panic!("completion page request received {body:?}");
        };
        assert_eq!(outcome.status, SuggestionStatus::Ready);
        page_count = page_count
            .checked_add(1)
            .assured("the scenario cannot request usize::MAX completion pages");
        values.extend(
            outcome
                .suggestions
                .into_iter()
                .map(|suggestion| suggestion.value),
        );
        let Some(next) = outcome.continuation else {
            break;
        };
        assert!(
            seen_tokens.insert(next.clone()),
            "completion page token repeated"
        );
        continuation = Some(next);
    }
    world.last_completion_values = values;
    world.last_completion_page_count = page_count;
}

#[then(expr = "the collected completion pages contain {string} exactly once")]
async fn then_collected_completion_pages_contain_once(world: &mut ScenarioWorld, expected: String) {
    assert_eq!(
        world
            .last_completion_values
            .iter()
            .filter(|value| *value == &expected)
            .count(),
        1,
        "completion pages: {:?}",
        world.last_completion_values
    );
}

#[then(expr = "the completion search used at least {int} pages without duplicate candidates")]
async fn then_completion_search_used_pages_without_duplicates(
    world: &mut ScenarioWorld,
    minimum: usize,
) {
    assert!(world.last_completion_page_count >= minimum);
    let values = &world.last_completion_values;
    let unique = values.iter().collect::<std::collections::BTreeSet<_>>();
    assert_eq!(unique.len(), values.len(), "completion pages: {values:?}");
}

#[then("the collected completion candidates are")]
fn then_collected_completion_candidates_are(world: &mut ScenarioWorld, #[step] step: &Step) {
    let expected = docstring(step)
        .trim()
        .lines()
        .collect::<std::collections::BTreeSet<_>>();
    let actual = world
        .last_completion_values
        .iter()
        .map(String::as_str)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(actual.len(), world.last_completion_values.len());
    assert_eq!(actual, expected);
}

#[when(expr = "the active session cancels request {string}")]
async fn when_active_session_cancels_request(world: &mut ScenarioWorld, name: String) {
    let target = named_request(world, &name);
    let session = active_session(world);
    let cancel = session
        .cancel(target)
        .await
        .unwrap_or_else(|error| panic!("failed to cancel request '{name}': {error}"));
    let body = session
        .reply_to(cancel)
        .await
        .unwrap_or_else(|error| panic!("the cancellation of '{name}' was not answered: {error}"));
    let ReplyBody::Cancel(outcome) = body else {
        panic!("the cancellation of '{name}' was answered with {body:?}");
    };
    assert_eq!(outcome.target, target);
    assert_eq!(
        outcome.state,
        CancelState::Requested,
        "request '{name}' must still be in flight when it is cancelled"
    );
}

async fn assert_cancelled(world: &mut ScenarioWorld, name: &str, expected: CancellationStage) {
    let body = reply_to_named(world, name).await;
    let ReplyBody::Cancelled(cancelled) = body else {
        panic!("request '{name}' was answered with {body:?} instead of its cancellation");
    };
    assert_eq!(
        cancelled.stage, expected,
        "request '{name}' was cancelled at the wrong stage"
    );
}

#[then(expr = "request {string} is cancelled before admission")]
async fn then_request_is_cancelled_before_admission(world: &mut ScenarioWorld, name: String) {
    assert_cancelled(world, &name, CancellationStage::BeforeAdmission).await;
}

#[then(expr = "request {string} is cancelled after admission")]
async fn then_request_is_cancelled_after_admission(world: &mut ScenarioWorld, name: String) {
    assert_cancelled(world, &name, CancellationStage::AfterAdmission).await;
}

/// A command request carrying `reference`, for a scenario that alters its encoding.
fn command_message(
    request_id: RequestId,
    reference: &str,
    domain: Option<nervix_models::DomainName>,
) -> ClientMessage {
    ClientMessage {
        request_id,
        request: ClientRequest::Command(CommandRequest {
            query: "SHOW CLUSTER STATUS;".to_string(),
            domain,
            execution_reference: execution_reference(reference),
            expected_transaction_position: None,
            expected_preview: None,
        }),
        progress: None,
    }
}

#[when(expr = "the active session sends request {string} with execution reference text {string}")]
async fn when_active_session_sends_malformed_reference(
    world: &mut ScenarioWorld,
    name: String,
    reference: String,
) {
    let session = active_session(world);
    let request_id = session.reserve_request_id();
    let domain = session.domain().cloned();
    // Two valid references of the text's length tell the reference's bytes apart from the rest of
    // the frame, which the text then replaces.
    let original = command_message(request_id, &"a".repeat(reference.len()), domain.clone());
    let variant = command_message(request_id, &"b".repeat(reference.len()), domain);
    session
        .send_altered(&original, &variant, reference.as_bytes())
        .await
        .unwrap_or_else(|error| panic!("failed to send request '{name}': {error}"));
    world
        .session_requests
        .insert(name, NamedRequest::other(request_id));
}

#[when(
    expr = "the active session sends request {string} completing {string} at byte {int} inside a \
            character"
)]
async fn when_active_session_sends_split_cursor(
    world: &mut ScenarioWorld,
    name: String,
    input: String,
    cursor: usize,
) {
    assert!(
        !input.is_char_boundary(cursor),
        "byte {cursor} of {input:?} must fall inside a character"
    );
    let before = (0..cursor)
        .rev()
        .find(|offset| input.is_char_boundary(*offset))
        .expect("offset zero is a character boundary");
    let after = (cursor..=input.len())
        .find(|offset| input.is_char_boundary(*offset))
        .expect("the end of the input is a character boundary");
    let session = active_session(world);
    let request_id = session.reserve_request_id();
    let domain = session.domain().cloned();
    let suggestion = |offset: usize| ClientMessage {
        request_id,
        request: ClientRequest::Suggest(
            SuggestRequest::new(input.clone(), offset, domain.clone())
                .expect("a character boundary is a valid cursor"),
        ),
        progress: None,
    };
    let original = suggestion(before);
    let variant = suggestion(after);
    let cursor_byte = u8::try_from(cursor).expect("a scenario cursor fits one byte");
    session
        .send_altered(&original, &variant, &[cursor_byte])
        .await
        .unwrap_or_else(|error| panic!("failed to send request '{name}': {error}"));
    world
        .session_requests
        .insert(name, NamedRequest::other(request_id));
}

#[when(expr = "the active session sends request {string} completing with invalid page size {int}")]
async fn when_active_session_sends_invalid_page_size(
    world: &mut ScenarioWorld,
    name: String,
    page_size: u8,
) {
    assert!(page_size == 0 || page_size > 100);
    let session = active_session(world);
    let request_id = session.reserve_request_id();
    let domain = session.domain().cloned();
    let suggestion = |size| ClientMessage {
        request_id,
        request: ClientRequest::Suggest(
            SuggestRequest::new("SHOW ".to_owned(), 5, domain.clone())
                .assured("the cursor is at the end of the literal ASCII input")
                .with_page(size, None)
                .assured("one and two are valid completion page sizes"),
        ),
        progress: None,
    };
    session
        .send_altered(&suggestion(1), &suggestion(2), &[page_size])
        .await
        .assured("the connected scenario session sends the altered page size");
    world
        .session_requests
        .insert(name, NamedRequest::other(request_id));
}

#[then(expr = "request {string} is rejected as an invalid request naming {string}")]
async fn then_request_is_rejected_naming(world: &mut ScenarioWorld, name: String, field: String) {
    let body = reply_to_named(world, &name).await;
    let ReplyBody::Rejected(rejected) = body else {
        panic!("request '{name}' was answered with {body:?} instead of a rejection");
    };
    assert_eq!(rejected.rejection, RequestRejection::InvalidRequest);
    assert_eq!(rejected.field.as_deref(), Some(field.as_str()));
}

#[when("the active session sends a request whose identity is zero")]
async fn when_active_session_sends_zero_identity(world: &mut ScenarioWorld) {
    let session = active_session(world);
    let domain = session.domain().cloned();
    let first = RequestId::new(std::num::NonZeroU64::MIN);
    let second = RequestId::new(
        std::num::NonZeroU64::MIN
            .checked_add(1)
            .expect("two is a non-zero identity"),
    );
    let original = command_message(first, "zero-identity", domain.clone());
    let variant = command_message(second, "zero-identity", domain);
    session
        .send_altered(&original, &variant, &[0])
        .await
        .unwrap_or_else(|error| panic!("failed to send the zero-identity request: {error}"));
}

#[then("the active session is ended for violating the protocol")]
async fn then_active_session_is_ended_for_violating_protocol(world: &mut ScenarioWorld) {
    let session = active_session(world);
    let status = session
        .wait_until_ended(SESSION_END_TIMEOUT)
        .await
        .unwrap_or_else(|error| panic!("the session did not end: {error}"));
    let ending = session.ending().cloned();
    assert!(
        matches!(ending, Some(SessionEndReason::ProtocolViolated { .. })),
        "the session must end for violating the protocol, ended with {ending:?} and {status:?}"
    );
}

#[when("the node serving the active session is stopped")]
async fn when_node_serving_active_session_is_stopped(world: &mut ScenarioWorld) {
    let node = world
        .active_session_node
        .clone()
        .verified("the step that opened the active session recorded the node serving it");
    world
        .cluster_mut()
        .stop_node(&node)
        .await
        .unwrap_or_else(|error| panic!("node '{node}' did not stop: {error}"));
}

#[then("the active session ends because its node is shutting down")]
async fn then_active_session_ends_because_its_node_is_shutting_down(world: &mut ScenarioWorld) {
    let session = active_session(world);
    let status = session
        .wait_until_ended(SESSION_END_TIMEOUT)
        .await
        .unwrap_or_else(|error| panic!("the session did not end: {error}"));
    let ending = session.ending().cloned();
    assert_eq!(
        ending,
        Some(SessionEndReason::ServerShuttingDown),
        "the session must be told that its node is shutting down; it ended with {ending:?} and \
         {status:?}"
    );
    assert_eq!(
        status.code(),
        tonic::Code::Ok,
        "the call must end after the session's ending rather than fail with its connection: \
         {status:?}"
    );
}

#[when(expr = "the active session sends {int} bytes that are not a frame")]
async fn when_active_session_sends_garbage(world: &mut ScenarioWorld, length: usize) {
    let garbage = bytes::Bytes::from(vec![0x5a_u8; length]);
    active_session(world)
        .send_raw_frame(garbage)
        .await
        .unwrap_or_else(|error| panic!("failed to send bytes that are not a frame: {error}"));
}

#[when("the active session sends a message larger than the frame limit")]
async fn when_active_session_sends_oversized_message(world: &mut ScenarioWorld) {
    let limit = nervix_client_wire::SessionLimits::DEFAULT.frame_bytes();
    let length = limit
        .checked_add(1)
        .expect("the frame limit is far below usize::MAX");
    when_active_session_sends_garbage(world, length).await;
}

#[then(expr = "the active session ends with status {string}")]
async fn then_active_session_ends_with_status(world: &mut ScenarioWorld, expected: String) {
    let status = active_session(world)
        .wait_until_ended(SESSION_END_TIMEOUT)
        .await
        .unwrap_or_else(|error| panic!("the session did not end: {error}"));
    assert_eq!(
        format!("{:?}", status.code()),
        expected,
        "the session ended with {status:?}"
    );
}

#[then(
    expr = "a session opened on the leader node with a wrong password is refused with status \
            {string}"
)]
async fn then_wrong_password_session_is_refused(world: &mut ScenarioWorld, expected: String) {
    let leader = current_leader_node(world).await;
    let server = world
        .cluster()
        .grpc_uri(&leader)
        .unwrap_or_else(|error| panic!("the leader has no gRPC address: {error}"));
    let authorization =
        crate::common::cluster::test_basic_authorization_for_password("not-the-password");
    let opened = open_session_as(&server, &world.domain, &authorization)
        .await
        .unwrap_or_else(|error| panic!("the session could not be attempted: {error}"));
    let Err(status) = opened else {
        panic!("a session with a wrong password must be refused");
    };
    assert_eq!(
        format!("{:?}", status.code()),
        expected,
        "refused with {status:?}"
    );
}

#[then("the background command request reports an unknown outcome because leadership was lost")]
async fn then_background_command_request_reports_unknown_outcome(world: &mut ScenarioWorld) {
    let task = world
        .background_command_result
        .take()
        .expect("a background command request must be active");
    let result = nervix_primitives::time::timeout(Duration::from_secs(60), task)
        .await
        .unwrap_or_else(|error| panic!("background command request did not finish: {error}"))
        .unwrap_or_else(|error| panic!("background command request task failed: {error}"))
        .unwrap_or_else(|error| panic!("background command request transport failed: {error}"));
    assert_eq!(
        result.disposition,
        CommandDisposition::OutcomeUnknown(UnknownOutcomeCause::LeadershipLost),
        "leadership lost after durable admission leaves the outcome unknown: {result:?}"
    );
    assert_reports_moved_leadership(&result.message);
}

/// A leadership transfer the scenario completed is reported as a move, never as a lease the leader
/// could not confirm.
pub(crate) fn assert_reports_moved_leadership(message: &str) {
    assert!(
        message.starts_with("leadership moved"),
        "a completed leadership transfer must be reported as a move: {message}"
    );
    assert!(
        !message.contains("could not confirm its lease"),
        "a completed leadership transfer is not an unconfirmed lease: {message}"
    );
}

/// The proposal of a command execution a scenario names.
fn command_write(write: &str) -> CommandRefusalPhase {
    match write {
        "admission" => CommandRefusalPhase::Admission,
        "finalization" => CommandRefusalPhase::Finalization,
        other => panic!("a scenario names a command's admission or finalization, not '{other}'"),
    }
}

/// The reference a scenario's reference name stands for.
fn scenario_execution_reference(
    world: &mut ScenarioWorld,
    name: &str,
) -> CommandExecutionReference {
    let reference = command_execution_reference(world, name);
    CommandExecutionReference::parse(reference)
        .assured("the scenario maps every reference name to a UUIDv7 execution reference")
}

#[when(
    expr = "the native client with retry backoff {string} sends {string} to node {string} under \
            reference {string}"
)]
async fn when_native_client_sends_a_command(
    world: &mut ScenarioWorld,
    backoff: String,
    query: String,
    node: String,
    reference: String,
) -> std::io::Result<()> {
    let node = expand_placeholders(world, &node);
    let endpoint = world.cluster().grpc_uri(&node)?;
    let mut options = crate::common::cluster::client_connect_options(&endpoint)?;
    options.retry_backoff = parse_duration_text(&backoff).map_err(std::io::Error::other)?;
    options.retry_max_backoff = options.retry_backoff;
    let client = Client::connect_with_options(&endpoint, client_domain(&world.domain), options)
        .await
        .map_err(std::io::Error::other)?;
    // Consume the opening observation before sending. Only a later change can then wake
    // this request, so the same-leader scenario needs the actual write readiness notice.
    nervix_primitives::time::timeout(Duration::from_secs(20), async {
        while !matches!(client.leadership(), Some(Leadership::ServingNode(_))) {
            nervix_primitives::time::sleep(crate::common::command_recovery::LEADER_POLL_INTERVAL)
                .await;
        }
    })
    .await
    .map_err(|_| {
        std::io::Error::other("the native session did not announce its leader at opening")
    })?;
    let query = expand_placeholders(world, &query);
    let expected = scenario_execution_reference(world, &reference);
    let execution = client
        .prepare_execution(&query)
        .await
        .with_reference(expected.clone());
    let sent_at = Instant::now();
    let outcome = client
        .execute_prepared(&execution)
        .await
        .map_err(std::io::Error::other)?;
    world.native_command_elapsed = Some(sent_at.elapsed());
    assert_eq!(outcome.execution_reference, Some(expected));
    world.last_client_outcome = Some(outcome);
    Ok(())
}

#[then(expr = "the native client completes the command within {string} of sending it")]
fn then_native_client_command_completed(world: &mut ScenarioWorld, bound: String) {
    let bound = parse_duration_text(&bound).assured("the scenario provides a valid duration");
    let elapsed = world
        .native_command_elapsed
        .assured("the scenario sent a timed native command");
    let outcome = world
        .last_client_outcome
        .as_ref()
        .assured("the native command returned an outcome");
    assert!(
        outcome.succeeded(),
        "the command must complete: {outcome:?}"
    );
    append_cucumber_log_line(&format!("The native command completed after {elapsed:?}."));
    assert!(
        elapsed < bound,
        "the command completed after {elapsed:?}, beyond {bound:?}"
    );
}

#[given(
    expr = "the leader refuses the {word} of execution reference {string} as a leader whose lease \
            lapsed"
)]
async fn given_leader_refuses_command_write_as_lapsed_lease(
    world: &mut ScenarioWorld,
    write: String,
    execution_reference: String,
) {
    let reference = scenario_execution_reference(world, &execution_reference);
    let write = command_write(&write);
    world
        .fault_injection
        .refuse_command_write_as_lapsed_lease(reference.clone(), write.into())
        .await;
    append_cucumber_log_line(&format!(
        "armed {write:?} lease refusal for execution reference {reference}"
    ));
    world.command_probes.arm_refusal(reference, write);
}

#[then(
    expr = "the leader refused the {word} of execution reference {string} as a leader whose lease \
            lapsed"
)]
async fn then_leader_refused_command_write_as_lapsed_lease(
    world: &mut ScenarioWorld,
    write: String,
    execution_reference: String,
) {
    let reference = scenario_execution_reference(world, &execution_reference);
    assert!(
        world
            .fault_injection
            .command_write_refused_as_lapsed_lease(&reference, command_write(&write).into())
            .await,
        "no node refused the {write} of execution reference '{reference}' as armed"
    );
}

#[then(
    "the background command request reports an unknown outcome because the leader could not \
     confirm its lease"
)]
async fn then_background_command_request_reports_unconfirmed_lease(world: &mut ScenarioWorld) {
    let task = world
        .background_command_result
        .take()
        .expect("a background command request must be active");
    let result = nervix_primitives::time::timeout(Duration::from_secs(60), task)
        .await
        .unwrap_or_else(|error| panic!("background command request did not finish: {error}"))
        .unwrap_or_else(|error| panic!("background command request task failed: {error}"))
        .unwrap_or_else(|error| panic!("background command request transport failed: {error}"));
    assert_eq!(
        result.disposition,
        CommandDisposition::OutcomeUnknown(UnknownOutcomeCause::LeadershipLost),
        "a leader that could not confirm its lease leaves the outcome unknown: {result:?}"
    );
    assert!(
        result
            .message
            .starts_with("the leader could not confirm its lease in term "),
        "the outcome must say the leader could not confirm its lease: {}",
        result.message
    );
    assert!(
        !result.message.contains("moved"),
        "a leader that kept its term did not move: {}",
        result.message
    );
}

/// Waits until `node_id` refuses a command that needs the leader with a redirect naming `leader`
/// and none of its endpoints. A node without quorum keeps naming the leader it last followed, and
/// once discovery no longer reaches that leader the redirect must not guess an address for it.
#[then(
    expr = "within {string} node {string} redirects commands to leader {string} without an \
            endpoint"
)]
async fn then_node_redirects_without_an_endpoint(
    world: &mut ScenarioWorld,
    duration: String,
    node_id: String,
    leader: String,
) {
    let duration = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let node_id = expand_placeholders(world, &node_id);
    let leader = expand_placeholders(world, &leader);
    let server = world
        .cluster()
        .grpc_uri(&node_id)
        .unwrap_or_else(|error| panic!("node '{node_id}' has no gRPC address: {error}"));
    let deadline = Instant::now() + duration;
    let mut last = None;
    loop {
        nervix_primitives::task::consume_budget().await;
        assert!(
            Instant::now() < deadline,
            "node '{node_id}' never redirected to '{leader}' without an endpoint within \
             {duration:?}; last: {last:?}"
        );
        let session = open_raw_session(&server, &world.domain).await;
        let mut session = match session {
            Ok(session) => session,
            Err(error) => {
                last = Some(format!("session failed: {error}"));
                nervix_primitives::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
        };
        let result = session
            .run_command_result("CREATE SCHEMA unreachable_leader ( id I64 );")
            .await;
        match result {
            Ok(result) => {
                if let CommandDisposition::NotLeader(redirect) = &result.disposition
                    && let Some(named) = &redirect.leader
                    && named.node.as_str() == leader
                    && named.grpc_uri.is_none()
                    && named.web_console_uri.is_none()
                {
                    return;
                }
                last = Some(format!("{result:?}"));
            }
            Err(error) => last = Some(format!("request failed: {error}")),
        }
        nervix_primitives::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Opens the console WebSocket on the leader, sends one message that is not a session frame, and
/// waits for the close that ends the connection.
#[then(
    expr = "a console WebSocket on the leader node that sends {string} is closed with code {int}"
)]
async fn then_console_websocket_closes_with_code(
    world: &mut ScenarioWorld,
    message_kind: String,
    expected: u16,
) {
    use futures_util::{SinkExt as _, StreamExt as _};
    use tokio_tungstenite::tungstenite::Message;

    let leader = current_leader_node(world).await;
    let console = world
        .cluster()
        .web_console_url(&leader)
        .unwrap_or_else(|error| panic!("the leader has no console address: {error}"));
    let mut url = url::Url::parse(&console).expect("the console address is a URL");
    url.set_scheme("ws")
        .unwrap_or_else(|()| panic!("a console address can use the ws scheme"));
    url.set_path("/console/ws");
    let (mut socket, _) = tokio_tungstenite::connect_async(url.as_str())
        .await
        .unwrap_or_else(|error| panic!("the console WebSocket did not open: {error}"));
    let message = match message_kind.as_str() {
        "text" => Message::Text("not a session frame".to_string()),
        "garbage" => Message::Binary(vec![0x5a; 12]),
        other => panic!("unknown console message kind '{other}'"),
    };
    socket
        .send(message)
        .await
        .unwrap_or_else(|error| panic!("the console WebSocket refused the message: {error}"));
    let deadline = Instant::now() + SESSION_END_TIMEOUT;
    loop {
        nervix_primitives::task::consume_budget().await;
        let remaining = deadline.saturating_duration_since(Instant::now());
        let received = nervix_primitives::time::timeout(remaining, socket.next())
            .await
            .unwrap_or_else(|_| panic!("the console WebSocket was not closed in time"));
        match received {
            Some(Ok(Message::Close(Some(frame)))) => {
                assert_eq!(u16::from(frame.code), expected, "closed with {frame:?}");
                return;
            }
            Some(Ok(Message::Close(None))) => panic!("the console closed without a close code"),
            Some(Ok(_)) => {}
            Some(Err(error)) => panic!("the console WebSocket failed before closing: {error}"),
            None => panic!("the console WebSocket ended without a close frame"),
        }
    }
}

#[when(expr = "the active session sends request {string} inspecting its attached transaction")]
async fn when_active_session_inspects_attached_transaction(
    world: &mut ScenarioWorld,
    name: String,
) {
    let request = InspectTransactionRequest {
        target: TransactionInspectionTarget::Attached,
        operation: None,
    };
    let request_id = active_session(world)
        .send_request(ClientRequest::InspectTransaction(request))
        .await
        .unwrap_or_else(|error| panic!("failed to send request '{name}': {error}"));
    world
        .session_requests
        .insert(name, NamedRequest::other(request_id));
}

#[then(expr = "request {string} is refused because no transaction is attached")]
async fn then_request_is_refused_without_attached_transaction(
    world: &mut ScenarioWorld,
    name: String,
) {
    let body = reply_to_named(world, &name).await;
    let ReplyBody::Inspection(InspectionOutcome::Rejected { rejection, .. }) = body else {
        panic!("request '{name}' was answered with {body:?}");
    };
    assert_eq!(
        rejection,
        TransactionInspectionRejection::NoAttachedTransaction
    );
}

/// Waits for the background command request to end and asserts that its session ended before
/// answering it, as a session does for a request it had not admitted when its node stopped.
#[then("the background command request ends without an answer")]
async fn then_background_command_request_ends_without_an_answer(world: &mut ScenarioWorld) {
    let task = world
        .background_command_result
        .take()
        .expect("a background command request must be active");
    let result = nervix_primitives::time::timeout(Duration::from_secs(60), task)
        .await
        .unwrap_or_else(|error| panic!("background command request did not finish: {error}"))
        .unwrap_or_else(|error| panic!("background command request task failed: {error}"));
    if let Ok(outcome) = result {
        panic!("the background command request was answered: {outcome:?}");
    }
}

#[when(expr = "the active session sends request {string} deleting subscription {string}")]
async fn when_active_session_sends_unsubscribe(
    world: &mut ScenarioWorld,
    name: String,
    subscription: String,
) {
    let subscription = SubscriptionName::parse(&expand_placeholders(world, &subscription))
        .expect("scenario subscription names are valid");
    let request_id = active_session(world)
        .send_unsubscribe(subscription)
        .await
        .unwrap_or_else(|error| panic!("failed to send request '{name}': {error}"));
    world
        .session_requests
        .insert(name, NamedRequest::other(request_id));
}

#[then(expr = "request {string} deleted subscription {string}")]
async fn then_request_deleted_subscription(
    world: &mut ScenarioWorld,
    name: String,
    subscription: String,
) {
    let subscription = expand_placeholders(world, &subscription);
    let body = reply_to_named(world, &name).await;
    let ReplyBody::Unsubscribe(outcome) = body else {
        panic!("request '{name}' was answered with {body:?}");
    };
    let UnsubscribeDisposition::Deleted(handle) = &outcome.disposition else {
        panic!("request '{name}' did not delete a subscription: {outcome:?}");
    };
    assert_eq!(
        handle.name.as_str(),
        subscription,
        "request '{name}' deleted another subscription"
    );
}

#[then(
    expr = "within {string} subscription {string} of the active session ends because its relay \
            was {word}"
)]
async fn then_active_session_subscription_ends(
    world: &mut ScenarioWorld,
    duration: String,
    subscription: String,
    cause: String,
) {
    let duration = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let subscription = expand_placeholders(world, &subscription);
    let expected = match cause.as_str() {
        "removed" => SubscriptionEndReason::RelayRemoved,
        "redefined" => SubscriptionEndReason::RelayChanged,
        other => panic!("unknown subscription end cause '{other}'"),
    };
    let ended = active_session(world)
        .try_next_subscription_end(duration)
        .await
        .unwrap_or_else(|error| panic!("failed while waiting for a subscription end: {error}"))
        .unwrap_or_else(|| panic!("subscription '{subscription}' did not end within {duration:?}"));
    assert_eq!(
        ended.subscription.name.as_str(),
        subscription,
        "another subscription ended: {ended:?}"
    );
    assert_eq!(ended.reason, expected, "{ended:?}");
}

#[then(
    expr = "within {string} the active session is told that subscription {string} dropped {int} \
            row(s)"
)]
async fn then_active_session_is_told_of_dropped_rows(
    world: &mut ScenarioWorld,
    duration: String,
    subscription: String,
    rows: u64,
) {
    let duration = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let subscription = expand_placeholders(world, &subscription);
    let reported = active_session(world)
        .read_dropped_rows(&subscription, rows, duration)
        .await
        .unwrap_or_else(|error| panic!("failed while waiting for a loss report: {error}"));
    assert_eq!(
        reported, rows,
        "the active session was told of another number of dropped rows of '{subscription}'"
    );
}

#[then(expr = "no row the active session received contains {string}")]
async fn then_no_received_row_contains(world: &mut ScenarioWorld, fragment: String) {
    let fragment = expand_placeholders(world, &fragment);
    let leaked = active_session(world)
        .delivered_payloads()
        .iter()
        .filter(|payload| payload.contains(&fragment))
        .cloned()
        .collect::<Vec<_>>();
    assert!(
        leaked.is_empty(),
        "the active session received rows containing {fragment:?}: {leaked:?}"
    );
}

#[when(expr = "the active session reads its frames for {string}")]
async fn when_active_session_reads_frames(world: &mut ScenarioWorld, duration: String) {
    let duration = parse_duration_text(&duration).expect("step duration must be a valid duration");
    active_session(world)
        .read_for(duration)
        .await
        .unwrap_or_else(|error| panic!("failed to read the active session's frames: {error}"));
}

#[then("the active session received no frame about a subscription outside its lifetime")]
async fn then_no_frame_outside_subscription_lifetime(world: &mut ScenarioWorld) {
    let outside = active_session(world).frames_outside_lifetime();
    assert!(
        outside.is_empty(),
        "the active session received frames about subscriptions it did not hold: {outside:?}"
    );
}

#[when("the active session closes its session cleanly")]
async fn when_active_session_closes_cleanly(world: &mut ScenarioWorld) {
    let session = world
        .active_session
        .take()
        .expect("an active session must exist");
    drop(session);
    world.active_session_node = None;
    world.active_session_has_subscription = false;
}

/// The frames of an upload stream shaped the way a scenario names it.
fn shaped_upload_parts(shape: &str) -> Vec<TestUploadPart> {
    let declaring_one_byte = || TestUploadPart::Start {
        declared_bytes: NonZeroU64::MIN,
    };
    match shape {
        "is empty" => Vec::new(),
        "begins with a chunk" => vec![TestUploadPart::Chunk(vec![0])],
        "carries a second start" => vec![declaring_one_byte(), declaring_one_byte()],
        "carries more bytes than it declares" => {
            vec![declaring_one_byte(), TestUploadPart::Chunk(vec![0, 0])]
        }
        "declares more bytes than an archive may hold" => vec![TestUploadPart::Start {
            declared_bytes: NonZeroU64::MAX,
        }],
        other => panic!("unsupported upload shape '{other}'"),
    }
}

#[when(
    regex = r#"^an upload of resource "([^"]+)" with identity "([^"]+)" that (is empty|begins with a chunk|carries a second start|carries more bytes than it declares|declares more bytes than an archive may hold) is sent to the leader node$"#
)]
async fn when_shaped_upload_is_sent(
    world: &mut ScenarioWorld,
    resource: String,
    identity: String,
    shape: String,
) {
    let resource = expand_placeholders(world, &resource);
    let identity = expand_placeholders(world, &identity);
    let leader = current_leader_node(world).await;
    let upload = TestUpload {
        domain: &world.domain,
        resource: &resource,
        identity: &identity,
        parts: shaped_upload_parts(&shape),
    };
    let reply = world
        .cluster()
        .send_shaped_resource_upload(&leader, &upload)
        .await
        .unwrap_or_else(|error| panic!("the upload that {shape} was not answered: {error}"));
    world.last_command_error = Some(reply.message.clone());
    world.last_upload_reply = Some(reply);
}

/// The failure of the last shaped upload, which a stream the protocol does not allow always
/// ends with, and which never assigns a version.
fn last_upload_refusal(world: &ScenarioWorld, expected: &str) -> Option<ResourceUploadIdentity> {
    let reply = world
        .last_upload_reply
        .as_ref()
        .expect("a shaped upload must have been sent");
    let UploadDisposition::Failed {
        upload_identity,
        failure,
        assigned_version,
    } = &reply.disposition
    else {
        panic!("the upload was not refused: {reply:?}");
    };
    assert_eq!(
        format!("{failure:?}"),
        expected,
        "the upload was refused for another reason: {}",
        reply.message
    );
    assert_eq!(
        *assigned_version, None,
        "a refused stream assigns no version"
    );
    upload_identity.clone()
}

#[then(expr = "the last upload is refused as {string} for identity {string}")]
async fn then_last_upload_is_refused_for_identity(
    world: &mut ScenarioWorld,
    failure: String,
    identity: String,
) {
    let identity = expand_placeholders(world, &identity);
    let Some(refused) = last_upload_refusal(world, &failure) else {
        panic!("the refusal names no upload identity");
    };
    assert_eq!(refused.as_str(), identity);
}

#[then(expr = "the last upload is refused as {string} before it names an identity")]
async fn then_last_upload_is_refused_before_it_names_an_identity(
    world: &mut ScenarioWorld,
    failure: String,
) {
    let refused = last_upload_refusal(world, &failure);
    assert_eq!(
        refused, None,
        "a stream without a valid start names no identity"
    );
    let reply = world
        .last_upload_reply
        .as_ref()
        .verified("last_upload_refusal above found the reply");
    assert_eq!(reply.request_id, None);
}
