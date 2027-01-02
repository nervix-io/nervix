//! Outside the layer order: the client's emitters share one exchange in every order their tasks
//! can run in.

use std::{
    pin::Pin,
    task::{Context, Waker},
};

use nervix_model_harness::shuttle::check_dfs;
use nervix_models::SignInStep;
use nervix_primitives::{
    sync::atomic::AtomicUsize,
    task::{spawn, yield_now},
};

use super::*;
use crate::sign_in::scripted::{from_now, timeout_of};

const HOUR: Duration = Duration::from_secs(3600);

type Outcome = Result<Arc<HeldToken>, SignInFailure>;

fn pending<F: Future>(future: Pin<&mut F>) -> bool {
    let mut context = Context::from_waker(Waker::noop());
    future.poll(&mut context).is_pending()
}

/// Two emitters that both asked before the exchange of the first one ended. Their tasks go on from
/// there in every order.
fn asked_together<F>(ask: impl Fn() -> F) -> [Pin<Box<F>>; 2]
where
    F: Future<Output = Outcome>,
{
    let mut renewing = Box::pin(ask());
    assert!(
        pending(renewing.as_mut()),
        "the first emitter runs the exchange"
    );
    let mut waiting = Box::pin(ask());
    assert!(
        pending(waiting.as_mut()),
        "the second emitter waits for the first one's exchange"
    );
    [renewing, waiting]
}

/// One client's renewal, with the exchanges it began and how many of them run now.
struct Client {
    renewal: TokenRenewal,
    begun: AtomicUsize,
    running: AtomicUsize,
}

/// Ends with its exchange, the one that is cut off included.
struct Running<'a>(&'a AtomicUsize);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Client {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            renewal: TokenRenewal::new(timeout_of(30_000)),
            begun: AtomicUsize::new(0),
            running: AtomicUsize::new(0),
        })
    }

    fn begun(&self) -> usize {
        self.begun.load(Ordering::SeqCst)
    }

    /// Counts an exchange that begins and lets every other task run before it ends.
    async fn exchange(&self) -> usize {
        let number = self.begun.fetch_add(1, Ordering::SeqCst) + 1;
        assert_eq!(
            self.running.fetch_add(1, Ordering::SeqCst),
            0,
            "the client has at most one exchange in progress"
        );
        let _running = Running(&self.running);
        yield_now().await;
        number
    }

    async fn current(&self, refused: Option<TokenNumber>, lasts: Duration) -> Outcome {
        self.renewal
            .current(refused, |_| async move {
                let number = self.exchange().await;
                Ok(GrantedToken {
                    value: AccessToken::granted(format!("token-{number}"))
                        .expect("the text is one visible word"),
                    expires: from_now(lasts),
                })
            })
            .await
    }

    /// Runs an exchange that fails. The size limit in the failure is the number of the exchange, so
    /// that an emitter shows which one its failure came from.
    async fn failing(&self) -> Outcome {
        self.renewal
            .current(None, |_| async move {
                let number = self.exchange().await;
                Err(SignInError::TooLarge {
                    step: SignInStep::ServiceAccount,
                    limit: u64::try_from(number).expect("a check runs a few exchanges"),
                }
                .into())
            })
            .await
    }
}

/// The number of the exchange whose failure an emitter got.
fn failed_exchange(outcome: &Outcome) -> usize {
    let failure = outcome.as_ref().expect_err("the exchange failed");
    match failure.error() {
        SignInError::TooLarge { limit, .. } => {
            usize::try_from(limit).expect("a check runs a few exchanges")
        }
        other => panic!("no exchange of this check fails with {other}"),
    }
}

fn text(token: &Outcome) -> &str {
    token
        .as_ref()
        .expect("the client has a token")
        .value
        .expose()
}

#[test]
fn shuttle_emitters_share_one_exchange_and_never_run_two_at_once() {
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let client = Client::new();
                let other = {
                    let client = client.clone();
                    spawn(async move { client.current(None, HOUR).await })
                };
                let own = client.current(None, HOUR).await;
                let other = other.await.expect("the other emitter's task ends");
                assert_eq!((text(&own), text(&other)), ("token-1", "token-1"));
                assert_eq!(client.begun(), 1);
            })
        },
        None,
    );
}

/// The next exchange would bring no better token, so a token that is due as soon as it arrives
/// costs no second exchange.
#[test]
fn shuttle_a_token_that_is_due_again_still_serves_the_emitters_that_waited_for_it() {
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let client = Client::new();
                let [renewing, waiting] = asked_together(|| {
                    let client = client.clone();
                    async move { client.current(None, RENEWAL_MARGIN).await }
                });
                let renewing = spawn(renewing);
                // This one asks at any moment, before the exchange ends or after it.
                let late = {
                    let client = client.clone();
                    spawn(async move { client.current(None, RENEWAL_MARGIN).await })
                };
                let waiting = waiting.await;
                let renewing = renewing.await.expect("the first emitter's task ends");
                let late = late.await.expect("the late emitter's task ends");
                assert_eq!((text(&renewing), text(&waiting)), ("token-1", "token-1"));
                // It took the token as well, or asked after it came and found it due.
                assert_eq!(text(&late), format!("token-{}", client.begun()));
            })
        },
        None,
    );
}

#[test]
fn shuttle_a_failure_reaches_exactly_the_emitters_that_waited_for_it() {
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let client = Client::new();
                let [renewing, waiting] = asked_together(|| {
                    let client = client.clone();
                    async move { client.failing().await }
                });
                let renewing = spawn(renewing);
                // This one asks at any moment, before the exchange ends or after it.
                let late = {
                    let client = client.clone();
                    spawn(async move { client.failing().await })
                };
                let waiting = waiting.await;
                let renewing = renewing.await.expect("the first emitter's task ends");
                let late = late.await.expect("the late emitter's task ends");
                assert_eq!(
                    (failed_exchange(&renewing), failed_exchange(&waiting)),
                    (1, 1)
                );
                // It took the failure as well, or asked after it and made the one further attempt.
                let begun = client.begun();
                assert_eq!(failed_exchange(&late), begun);
                let renewed = client.current(None, HOUR).await;
                assert_eq!(text(&renewed), format!("token-{}", begun + 1));
            })
        },
        None,
    );
}

#[test]
fn shuttle_an_emitter_cut_off_during_its_exchange_never_strands_the_next_one() {
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let client = Client::new();
                let mut cut_off = Box::pin(client.current(None, HOUR));
                assert!(pending(cut_off.as_mut()));
                let waiting = {
                    let client = client.clone();
                    spawn(async move { client.current(None, HOUR).await })
                };
                yield_now().await;
                drop(cut_off);
                let token = waiting.await.expect("the waiting emitter's task ends");
                assert_eq!(text(&token), "token-2");
                assert_eq!(client.begun(), 2);
            })
        },
        None,
    );
}

#[test]
fn shuttle_a_refused_token_is_replaced_once_for_every_emitter_it_was_refused() {
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let client = Client::new();
                let first = client
                    .current(None, HOUR)
                    .await
                    .expect("the first exchange brings a token");
                let refused = Some(first.mark.number);
                let other = {
                    let client = client.clone();
                    spawn(async move { client.current(refused, HOUR).await })
                };
                let own = client.current(refused, HOUR).await;
                let other = other.await.expect("the other emitter's task ends");
                assert_eq!((text(&own), text(&other)), ("token-2", "token-2"));
                assert_eq!(client.begun(), 2);
            })
        },
        None,
    );
}
