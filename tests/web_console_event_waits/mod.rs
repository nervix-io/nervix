//! Steps that measure how soon a web console page continues after the event it waits for.
//!
//! Layer: test harness.
//! - **Owns.** The time from an event a scenario saved to the moment the page shows what that event
//!   should have caused, and the bound it must keep; the timers a page arms and the browser runs for
//!   it while it waits for nothing; the moment an upload begins to wait; and a page whose own
//!   credentials its nodes refuse from now on.
//! - **Depends on.** The scenario's browser page, its placeholders and the instants it saved.
//! - **Must not know.** How the console waits, or how a node serves it.

use std::time::Duration;

use cucumber::{then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::parse_duration_text;
use nervix_primitives::time::{Instant, sleep};

use super::{
    ScenarioWorld, append_cucumber_log_line,
    backup::branch_state::elapsed_since_saved_instant,
    common::cluster::node_name,
    expand_placeholders,
    web_console_connections::{InitialSession, open_console_on_leader},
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
        let counts = world
            .browser_page
            .as_ref()
            .assured("the scenario opened the console before reading its timers")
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

/// Waits until the node refused the upload start a scenario armed, so what the page does next finds
/// its upload waiting.
#[then(expr = "within {string} node {string} has refused its resource upload start")]
async fn resource_upload_start_is_refused_within(
    world: &mut ScenarioWorld,
    bound: String,
    node: String,
) {
    let bound = parse_duration_text(&bound).assured("a valid refusal bound");
    let node = node_name(&expand_placeholders(world, &node));
    let deadline = Instant::now() + bound;
    while world.fault_injection.refused_resource_upload_start(&node) != Some(true) {
        nervix_primitives::task::consume_budget().await;
        assert!(
            Instant::now() < deadline,
            "node '{node}' did not refuse the resource upload start armed for it within {bound:?}"
        );
        sleep(Duration::from_millis(20)).await;
    }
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
    world
        .browser_page
        .as_ref()
        .assured("the scenario opened the console before closing its account")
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
    let page = world
        .browser_page
        .as_ref()
        .assured("the scenario opened the console before measuring it");
    let locator = page.locator(&selector);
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
