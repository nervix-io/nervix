//! Owner checks for where one instance stands with the URL of its queue.
//!
//! Layer: test harness.
//! - **Owns.** Evidence that an address is looked up until it resolves, keeps its URL for the
//!   messages received through it once an answer leaves it stale, and is looked up again then.
//! - **Depends on.** The queue address alone.
//! - **Must not know.** The SDK, the service, requests or the host. The lookup itself is checked
//!   against a stand-in service with the client's other requests.

use super::*;

const URL: &str = "http://sqs.nervix.test/000000000000/orders";

#[test]
fn an_unresolved_address_is_looked_up_and_addresses_nothing() {
    let mut address = QueueAddress::Unresolved;

    assert!(address.needs_lookup());
    assert_eq!(address.resolved(), None);
    assert_eq!(address.received_through(), None);
    address.mark_stale();
    assert_eq!(
        address,
        QueueAddress::Unresolved,
        "an address without a URL has none to leave stale"
    );
}

#[test]
fn a_resolved_address_serves_every_request_until_an_answer_leaves_it_stale() {
    let mut address = QueueAddress::Resolved(URL.to_string());

    assert!(!address.needs_lookup());
    assert_eq!(address.resolved(), Some(URL));
    assert_eq!(address.received_through(), Some(URL));

    address.mark_stale();
    assert!(address.needs_lookup(), "a stale address is looked up again");
    assert_eq!(
        address.resolved(),
        None,
        "no new request addresses a stale URL"
    );
    assert_eq!(
        address.received_through(),
        Some(URL),
        "the messages received through the URL still settle through it"
    );
    address.mark_stale();
    assert_eq!(address, QueueAddress::Stale(URL.to_string()));
}
