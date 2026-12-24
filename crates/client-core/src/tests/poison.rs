//! A session that a panic in one of its tasks poisoned: the request waiting on it, the wait for its
//! events and every later call end with the fatal failure, and so does the call that waits for a
//! restoration which panicked.

use std::{
    future::Future as _,
    pin::pin,
    task::{Context, Poll, Wake, Waker},
};

use meticulous::ResultExt as _;
use nervix_client_wire::ClientRequest;
use nervix_primitives::sync::{StdArc, blocking::OnceLock};
use nervix_recovery::Discarded as _;

use super::{Loopback, domain};
use crate::{ClientError, poison::Poison};

#[nervix_primitives::test]
async fn a_panic_in_a_session_task_fails_its_waiting_and_later_calls_with_the_fatal_failure() {
    let mut loopback = Loopback::new(Some(domain("tenant")));
    let client = loopback.client.clone();
    let listing = nervix_primitives::task::spawn(async move { client.list_domains().await });
    let request = loopback.next_request().await;
    assert!(matches!(request.request, ClientRequest::ListDomains));
    let client = loopback.client.clone();
    let notices = nervix_primitives::task::spawn(async move { client.next_server_event().await });

    // A task of the session panics. Its handle is dropped, so nothing awaits its panic.
    let poison = loopback.client.inner.events.emitters.poison.clone();
    drop(poison.spawn("an injected session task", async {
        panic!("injected panic in a session task")
    }));

    let waiting = listing
        .await
        .assured("the listing task completes")
        .expect_err("a request waiting on a poisoned session fails");
    assert!(
        matches!(
            waiting.current_context(),
            ClientError::Fatal {
                work: "an injected session task"
            }
        ),
        "the waiting request ends with the fatal failure, not {waiting:?}"
    );
    let notice = notices
        .await
        .assured("the notice task completes")
        .expect_err("a wait on a poisoned session's events fails");
    assert!(
        matches!(notice.current_context(), ClientError::Fatal { .. }),
        "the event wait ends with the fatal failure, not {notice:?}"
    );
    let later = loopback
        .client
        .list_domains()
        .await
        .expect_err("a later call on a poisoned session fails");
    assert!(
        matches!(later.current_context(), ClientError::Fatal { .. }),
        "a later call fails with the fatal failure, not {later:?}"
    );
    assert_eq!(
        loopback.client.poisoned_by(),
        Some("an injected session task")
    );
}

/// The waker of a wait that ends because a task of the session panicked. It keeps what the woken
/// caller would find: a caller on another thread runs as soon as it is woken.
struct FoundWhenWoken {
    poison: Poison,
    found: OnceLock<Option<&'static str>>,
}

impl Wake for FoundWhenWoken {
    fn wake(self: StdArc<Self>) {
        self.found
            .set(self.poison.poisoned_by())
            .discarded("only the first wake is judged");
    }
}

#[nervix_primitives::test]
async fn a_panic_in_a_restoration_fails_the_call_that_waits_for_it_with_the_fatal_failure() {
    const WORK: &str = "an injected restoration";
    let loopback = Loopback::new(Some(domain("tenant")));
    let mut restored = pin!(
        loopback
            .client
            .run_to_its_end(WORK, async { panic!("injected panic in a restoration") })
    );
    let woken = StdArc::new(FoundWhenWoken {
        poison: loopback.client.inner.events.emitters.poison.clone(),
        found: OnceLock::new(),
    });
    let waker = Waker::from(woken.clone());
    let started: Poll<error_stack::Result<(), ClientError>> =
        restored.as_mut().poll(&mut Context::from_waker(&waker));
    assert!(started.is_pending(), "the restoration has not run yet");

    // Lets the restoration's task run, which panics.
    while woken.found.get().is_none() {
        nervix_primitives::task::yield_now().await;
    }
    assert_eq!(
        woken.found.get(),
        Some(&Some(WORK)),
        "the call is woken only once the session is poisoned"
    );
    let Err(failed) = restored.await else {
        panic!("a restoration that panicked restored nothing");
    };
    assert!(
        matches!(failed.current_context(), ClientError::Fatal { work: WORK }),
        "the call ends with the fatal failure, not {failed:?}"
    );
}
