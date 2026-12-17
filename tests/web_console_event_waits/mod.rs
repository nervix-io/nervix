//! Steps that measure how soon a web console page continues after the event it waits for.
//!
//! Layer: test harness.
//! - **Owns.** The time from an event a scenario saved to the moment the page shows what that event
//!   should have caused, and the bound it must keep; the timers a page arms and the browser runs for
//!   it while it waits for nothing; the moment an upload or a restore begins to wait; a tab whose
//!   restoration is refused until it is announced; and a page whose own credentials its nodes refuse
//!   from now on.
//! - **Depends on.** The scenario's browser page, its gate for session requests and its connection
//!   record, the client wire contract, the scenario's placeholders and the instants it saved.
//! - **Must not know.** How the console waits, or how a node serves it.

use std::time::Duration;

use cucumber::{then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    ClientMessage, ClientRequest, RefusalRecovery, RefusedOpenAvailable, RefusedOpenKind, Reply,
    ReplyBody, ReplyDelivery, RequestId, SessionLimits, SubscribeDisposition, SubscribeOutcome,
    SubscriptionRefusal,
    websocket::{ServerWebSocketCodec, WebSocketData},
};
use nervix_models::parse_duration_text;
use nervix_primitives::time::{Instant, sleep};

use super::{
    ScenarioWorld, append_cucumber_log_line,
    backup::branch_state::elapsed_since_saved_instant,
    expand_placeholders,
    web_console_connections::{InitialSession, browser_page, open_console_on_leader, read_record},
};

/// How long a step looks at the page, however short its bound is. It outlasts every pause these
/// scenarios configure, so a page that continues only at the end of a pause of its own fails with
/// the delay it really took.
const MEASUREMENT_WAIT: Duration = Duration::from_secs(90);

/// Makes every later request of the page carry refused credentials in place of those it was opened
/// with.
const REFUSE_OPENED_CREDENTIALS: &str = include_str!("refused_credentials.js");

/// Counts the timers of a page, installed before any script of its own.
const COUNT_TIMERS: &str = include_str!("counted_timers.js");

/// Reads how many timer callbacks the browser ran for the page, and how many one-shot timers the
/// page armed.
const READ_TIMERS: &str = "() => window.__nervixTimers.read()";

pub(super) fn timer_counter_script() -> &'static str {
    COUNT_TIMERS
}

/// What the browser did for the page's timers so far.
struct TimerCounts {
    /// Callbacks the browser ran.
    fired: u64,
    /// One-shot timers the page armed.
    armed_once: u64,
}

impl TimerCounts {
    async fn read(world: &ScenarioWorld) -> Self {
        let counts = browser_page(world)
            .evaluate::<(), Vec<u64>>(READ_TIMERS, None::<&()>)
            .await
            .assured("the scenario opened the console with its timers counted");
        let [fired, armed_once] = counts.as_slice() else {
            panic!("the timer counter reports two counts, not {counts:?}");
        };
        Self {
            fired: *fired,
            armed_once: *armed_once,
        }
    }
}

/// Counts the page's uploads a node answered because it could not act as the leader, by what the
/// browser recorded of their answers.
const READ_UNDECIDED_UPLOADS: &str = "() => performance.getEntriesByType('resource')
    .filter((entry) => entry.name.includes('/console/resources/upload')
        && entry.responseStatus === 409)
    .length";

/// Waits until `count` of the page's uploads were answered that nothing was decided, so each of them
/// waits when the scenario goes on.
#[then(expr = "within {string} {int} upload answer(s) without a leader reached the web console")]
async fn uploads_are_answered_without_a_leader(
    world: &mut ScenarioWorld,
    bound: String,
    count: usize,
) {
    let page = browser_page(world);
    watch_page(
        &bound,
        &format!("{count} uploads answered without a leader"),
        async || {
            let undecided = page
                .evaluate::<(), usize>(READ_UNDECIDED_UPLOADS, None::<&()>)
                .await
                .assured("the browser lists the page's requests");
            undecided >= count
        },
    )
    .await;
}

/// Waits until an attempt of the page's restore ended, so the restore waits for its next one when the
/// scenario goes on.
#[then(expr = "within {string} an attempt of the web console's restore has ended")]
async fn restore_attempt_has_ended(world: &mut ScenarioWorld, bound: String) {
    let page = browser_page(world);
    watch_page(&bound, "an ended restore attempt", async || {
        read_record(page).await.ended_restore_attempts() > 0
    })
    .await;
}

/// Looks at the page until `holds`, and fails naming `what` once `bound` passed.
async fn watch_page(bound: &str, what: &str, mut holds: impl AsyncFnMut() -> bool) {
    let bound = parse_duration_text(bound).assured("a valid observation bound");
    let deadline = Instant::now() + bound;
    while !holds().await {
        nervix_primitives::task::consume_budget().await;
        assert!(
            Instant::now() < deadline,
            "the web console showed no {what} within {bound:?}"
        );
        sleep(Duration::from_millis(20)).await;
    }
}

/// Reads the requests the page's gate holds, in the order the console sent them.
const READ_HELD_REQUESTS: &str = "() => window.__nervixSessionRequests.read()";

/// Refuses one held request in the page and sends the others.
const REFUSE_HELD_REQUEST: &str = "(refused) => window.__nervixSessionRequests.refuse(refused)";

/// Announces that the refused request can be sent again.
const ANNOUNCE_REFUSED_REQUEST: &str = "() => window.__nervixSessionRequests.announce()";

/// The place and the identity of the one subscription the held requests open.
fn held_restoration(requests: &[Vec<u8>], codec: &ServerWebSocketCodec) -> (usize, RequestId) {
    let mut restorations = Vec::new();
    for (place, request) in requests.iter().enumerate() {
        let frame = codec
            .decode(WebSocketData::Binary(request.clone().into()))
            .assured("the console sends only session frames");
        let message =
            ClientMessage::decode(&frame).assured("the console sends only requests a node reads");
        if let ClientRequest::Subscribe(_) = message.request {
            restorations.push((place, message.request_id));
        }
    }
    let [restoration] = restorations.as_slice() else {
        panic!("the replacement session restores one tab, not {restorations:?}");
    };
    *restoration
}

/// Answers the tab's restoration in the page, as a node answers one it cannot open yet and announces
/// once it can. No node receives that request, and every other held one goes out.
#[when("the held restoration is refused until the server announces that it can be opened")]
async fn held_restoration_is_refused(world: &mut ScenarioWorld) {
    let page = browser_page(world);
    let limits = SessionLimits::DEFAULT;
    let codec = ServerWebSocketCodec::new(limits);
    let requests = page
        .evaluate::<(), Vec<Vec<u8>>>(READ_HELD_REQUESTS, None::<&()>)
        .await
        .assured("the gate holds the replacement session's requests");
    let (place, request_id) = held_restoration(&requests, &codec);
    let refusal = Reply {
        request_id,
        body: ReplyBody::Subscribe(SubscribeOutcome {
            disposition: SubscribeDisposition::Refused {
                refusal: SubscriptionRefusal::Unavailable,
                recovery: RefusalRecovery::Announced,
            },
            message: "the serving node cannot open the subscription yet".to_string(),
            diagnostics: Vec::new(),
        }),
    };
    let ReplyDelivery::Frame(refusal) = refusal
        .encode(&limits)
        .assured("a refusal without diagnostics fits the session's bounds")
    else {
        panic!("a refusal without diagnostics fits one frame");
    };
    let available = RefusedOpenAvailable {
        kind: RefusedOpenKind::Subscription,
        request_id,
    }
    .encode(&limits)
    .assured("an announcement fits one frame");
    let refused = serde_json::json!({
        "request": place,
        "refusal": Vec::from(codec.encode(refusal)),
        "available": Vec::from(codec.encode(available)),
    });
    let answered = page
        .evaluate::<_, bool>(REFUSE_HELD_REQUEST, Some(&refused))
        .await
        .assured("the gate answers the restoration it holds");
    assert!(answered, "the gate reports the refusal it delivered");
}

#[when("the server announces to the web console that the refused restoration can be opened")]
async fn refused_restoration_is_announced(world: &mut ScenarioWorld) {
    let announced = browser_page(world)
        .evaluate::<(), bool>(ANNOUNCE_REFUSED_REQUEST, None::<&()>)
        .await
        .assured("the session whose restoration was refused is still open");
    assert!(announced, "the gate reports the announcement it delivered");
}

#[when("the web console is opened on the leader node with its timers counted")]
async fn open_console_with_counted_timers(world: &mut ScenarioWorld) {
    open_console_on_leader(world, InitialSession::CountTimers).await;
}

/// Watches a page that waits for nothing: it may redraw what time itself changes, on its intervals,
/// and arms no timer of its own to look again at anything.
#[then(expr = "the web console arms no timer of its own for {string}")]
async fn console_arms_no_timer_of_its_own(world: &mut ScenarioWorld, watched: String) {
    let watched = parse_duration_text(&watched).assured("a valid watch duration");
    let before = TimerCounts::read(world).await;
    let started = Instant::now();
    sleep(watched).await;
    let after = TimerCounts::read(world).await;
    let elapsed = started.elapsed();
    let fired = after.fired.abs_diff(before.fired);
    let armed_once = after.armed_once.abs_diff(before.armed_once);
    append_cucumber_log_line(&format!(
        "console idle page measured: the browser ran {fired} timer callbacks and the page armed \
         {armed_once} one-shot timers in {elapsed:?}"
    ));
    assert_eq!(
        armed_once, 0,
        "a page that waits for nothing armed {armed_once} one-shot timers in {elapsed:?}"
    );
}

#[when("the credentials the web console was opened with stop being accepted")]
async fn opened_credentials_stop_being_accepted(world: &mut ScenarioWorld) {
    browser_page(world)
        .evaluate::<(), ()>(REFUSE_OPENED_CREDENTIALS, None::<&()>)
        .await
        .assured("the page replaces the credentials of its later requests");
}

/// Measures how long after the instant saved in a timestamp placeholder the selector shows the
/// text, and requires it within the step's bound.
#[then(
    expr = "within {string} of timestamp placeholder {string} selector {string} contains {string}"
)]
async fn selector_contains_within(
    world: &mut ScenarioWorld,
    bound: String,
    anchor: String,
    selector: String,
    expected: String,
) {
    let bound = parse_duration_text(&bound).assured("a valid delay bound");
    let selector = expand_placeholders(world, &selector);
    let expected = expand_placeholders(world, &expected);
    let locator = browser_page(world).locator(&selector);
    let deadline = Instant::now() + MEASUREMENT_WAIT;
    loop {
        nervix_primitives::task::consume_budget().await;
        let text = locator
            .all_inner_texts()
            .await
            .assured("the selector's text is readable while the page is open")
            .join("\n");
        if text.contains(&expected) {
            let delay = elapsed_since_saved_instant(world, &anchor);
            append_cucumber_log_line(&format!(
                "console wait measured: selector '{selector}' contained '{expected}' {delay:?} \
                 after timestamp placeholder '{anchor}'"
            ));
            assert!(
                delay < bound,
                "selector '{selector}' contained '{expected}' {delay:?} after timestamp \
                 placeholder '{anchor}', not within {bound:?}"
            );
            return;
        }
        assert!(
            Instant::now() < deadline,
            "selector '{selector}' did not contain '{expected}' within {MEASUREMENT_WAIT:?}; it \
             contained '{text}'"
        );
        sleep(Duration::from_millis(50)).await;
    }
}
