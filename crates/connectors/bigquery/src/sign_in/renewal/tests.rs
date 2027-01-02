//! Outside the layer order: when a token is renewed, and how the client's emitters share the one
//! exchange that renews it.

use std::{cell::Cell, future::pending, task::Poll};

use futures_util::future::join_all;
use nervix_models::SignInStep;
use nervix_primitives::time::sleep;

use super::*;
use crate::sign_in::scripted::{from_now, timeout_of};

const HOUR: Duration = Duration::from_secs(3600);

/// The exchanges of one client, which number the tokens they bring.
struct Exchanges {
    renewal: TokenRenewal,
    begun: Cell<u32>,
}

impl Exchanges {
    fn new() -> Self {
        Self {
            renewal: TokenRenewal::new(timeout_of(30_000)),
            begun: Cell::new(0),
        }
    }

    fn granted(&self, lasts: Duration) -> GrantedToken {
        let text = format!("token-{}", self.begun.get());
        GrantedToken {
            value: AccessToken::granted(text).expect("the text is one visible word"),
            expires: from_now(lasts),
        }
    }

    /// The token for a request, where an exchange takes `takes` and its token lasts `lasts`.
    async fn current(
        &self,
        refused: Option<TokenNumber>,
        takes: Duration,
        lasts: Duration,
    ) -> Result<Arc<HeldToken>, SignInFailure> {
        self.renewal
            .current(refused, |_| async move {
                self.begun.set(self.begun.get() + 1);
                sleep(takes).await;
                Ok(self.granted(lasts))
            })
            .await
    }

    /// The same for an exchange that fails after `takes`.
    async fn failing(&self, takes: Duration) -> Result<Arc<HeldToken>, SignInFailure> {
        self.renewal
            .current(None, |_| async move {
                self.begun.set(self.begun.get() + 1);
                sleep(takes).await;
                Err(unreachable_account())
            })
            .await
    }
}

fn unreachable_account() -> SignInFailure {
    SignInError::Unreachable {
        step: SignInStep::ServiceAccount,
    }
    .into()
}

fn text(token: &Result<Arc<HeldToken>, SignInFailure>) -> &str {
    token
        .as_ref()
        .expect("the client has a token")
        .value
        .expose()
}

#[test]
fn a_token_is_usable_until_the_renewal_margin_before_it_expires() {
    let expires = Timestamp::from_unix_nanos(1_000_000_000_000);
    let mark = TokenMark {
        number: TokenNumber(7),
        expires,
    };
    let margin = Duration::from_secs(225);
    let due = expires.checked_sub(margin).expect("the margin fits");
    let before = due
        .checked_sub(Duration::from_nanos(1))
        .expect("one nanosecond less fits");
    let after = expires
        .checked_add(Duration::from_nanos(1))
        .expect("one nanosecond more fits");
    for (now, usable) in [
        (Timestamp::from_unix_nanos(i64::MIN), true),
        (before, true),
        (due, false),
        (expires, false),
        (after, false),
        (Timestamp::from_unix_nanos(i64::MAX), false),
    ] {
        assert_eq!(mark.is_usable(None, now), usable, "{now}");
        assert_eq!(mark.is_usable(Some(TokenNumber(6)), now), usable, "{now}");
        assert!(!mark.is_usable(Some(TokenNumber(7)), now), "{now}");
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_held_token_serves_until_it_is_due_or_refused() {
    let client = Exchanges::new();
    let second = Duration::from_secs(1);
    let first = client.current(None, second, HOUR).await;
    let again = client.current(None, second, HOUR).await;
    assert_eq!((text(&first), text(&again)), ("token-1", "token-1"));
    assert_eq!(client.begun.get(), 1);

    let refused = first.expect("checked above").mark.number;
    let replaced = client.current(Some(refused), second, HOUR).await;
    assert_eq!(text(&replaced), "token-2");
    // An emitter that BigQuery refused an earlier token takes the newer one as it is.
    let kept = client.current(Some(refused), second, HOUR).await;
    assert_eq!(text(&kept), "token-2");
    assert_eq!(client.begun.get(), 2);

    // A token that lasts no longer than the margin is due at once, so each request renews it.
    let client = Exchanges::new();
    for expected in ["token-1", "token-2"] {
        let token = client.current(None, second, RENEWAL_MARGIN).await;
        assert_eq!(text(&token), expected);
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn emitters_that_ask_at_once_share_one_exchange_and_its_token() {
    let client = Exchanges::new();
    let began = Instant::now();
    let takes = Duration::from_secs(3);
    // The token is due as soon as it arrives, and still serves everyone who waited for it.
    let tokens = join_all((0..4).map(|_| client.current(None, takes, RENEWAL_MARGIN))).await;
    for token in &tokens {
        assert_eq!(text(token), "token-1");
    }
    assert_eq!(client.begun.get(), 1);
    assert_eq!(began.elapsed(), takes);
}

#[nervix_primitives::test(start_paused = true)]
async fn emitters_that_wait_for_a_failing_exchange_take_its_failure_and_ask_google_no_more() {
    let client = Exchanges::new();
    let takes = Duration::from_secs(3);
    let failures = join_all((0..4).map(|_| client.failing(takes))).await;
    for failure in failures {
        let failure = failure.expect_err("the exchange failed");
        assert_eq!(
            failure.error(),
            SignInError::Unreachable {
                step: SignInStep::ServiceAccount
            }
        );
    }
    assert_eq!(client.begun.get(), 1);

    // The next request is another attempt, which the emitter makes after its own retry wait.
    let token = client.current(None, takes, HOUR).await;
    assert_eq!(text(&token), "token-2");
}

#[nervix_primitives::test(start_paused = true)]
async fn a_failed_renewal_fails_the_request_that_needed_it() {
    let client = Exchanges::new();
    let second = Duration::from_secs(1);
    let due = client.current(None, second, RENEWAL_MARGIN).await;
    assert_eq!(text(&due), "token-1");
    client
        .failing(second)
        .await
        .expect_err("the token was due and its renewal failed");
    let renewed = client.current(None, second, HOUR).await;
    assert_eq!(text(&renewed), "token-3");
}

#[nervix_primitives::test(start_paused = true)]
async fn an_emitter_that_is_cut_off_leaves_the_exchange_to_the_next_one_that_waits() {
    let client = Exchanges::new();
    let takes = Duration::from_secs(3);
    let mut cut_off = Box::pin(client.current(None, takes, HOUR));
    let mut next = Box::pin(client.current(None, takes, HOUR));
    assert!(matches!(
        futures_util::poll!(cut_off.as_mut()),
        Poll::Pending
    ));
    assert!(matches!(futures_util::poll!(next.as_mut()), Poll::Pending));
    sleep(Duration::from_secs(1)).await;
    drop(cut_off);
    let token = next.await;
    assert_eq!(text(&token), "token-2");
    assert_eq!(client.begun.get(), 2);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_wait_for_another_emitters_exchange_ends_with_the_clients_timeout() {
    let client = Exchanges::new();
    // An exchange that ignores its deadline stands for one whose emitter is not polled.
    let mut stuck = std::pin::pin!(client.renewal.current(None, |_| pending()));
    assert!(matches!(futures_util::poll!(stuck.as_mut()), Poll::Pending));
    let began = Instant::now();
    let failure = client
        .current(None, Duration::ZERO, HOUR)
        .await
        .expect_err("the other emitter's exchange never ends");
    assert_eq!(began.elapsed(), Duration::from_secs(30));
    assert_eq!(
        failure.error().to_string(),
        "waiting for the sign-in of another emitter did not finish within timeout_ms 30s"
    );
    assert_eq!(client.begun.get(), 0);
}

#[nervix_primitives::test(start_paused = true)]
async fn the_wait_and_the_exchange_that_follows_it_have_one_timeout_together() {
    let client = &Exchanges::new();
    let mut cut_off = Box::pin(client.renewal.current(None, |_| pending()));
    assert!(matches!(
        futures_util::poll!(cut_off.as_mut()),
        Poll::Pending
    ));
    let began = Instant::now();
    let asked = client.renewal.current(None, |deadline| async move {
        let left = deadline.duration_since(Instant::now());
        assert_eq!(left, Duration::from_secs(18));
        Ok(client.granted(HOUR))
    });
    let end = async {
        sleep(Duration::from_secs(12)).await;
        drop(cut_off);
    };
    let (token, ()) = futures_util::join!(asked, end);
    assert!(token.is_ok());
    assert_eq!(began.elapsed(), Duration::from_secs(12));
}
