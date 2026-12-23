//! A session that a panic in one of its tasks poisoned: the request waiting on it, the wait for its
//! events and every later call end with the fatal failure.

use meticulous::ResultExt as _;
use nervix_client_wire::ClientRequest;

use super::{Loopback, domain};
use crate::ClientError;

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
