//! Unit tests of the waits a serving node keeps for the client endpoints another node executes.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Assertions that one executing node's wait set holds each awaited endpoint once,
//!   changes only when an endpoint joins or leaves it, ends exactly the waits of the endpoints an
//!   answer names, and never lets a late wait release the entry that replaced the one it joined.
//! - **Depends on.** The production wait set of one executing node.
//! - **Must not know.** The transport, the runtime or the sessions that wait.

use std::time::Duration;

use futures_util::FutureExt as _;
use nervix_models::{DomainName, EmitterName, IngestorName};

use super::*;

const WAIT: Duration = Duration::from_secs(10);

fn ingestor() -> ClientEndpoint {
    ClientEndpoint {
        domain: DomainName::parse("orders").assured("a literal domain name is valid"),
        entity: ClientEndpointEntity::Ingestor(
            IngestorName::parse("intake").assured("a literal ingestor name is valid"),
        ),
    }
}

fn emitter() -> ClientEndpoint {
    ClientEndpoint {
        domain: DomainName::parse("orders").assured("a literal domain name is valid"),
        entity: ClientEndpointEntity::Emitter(
            EmitterName::parse("outlet").assured("a literal emitter name is valid"),
        ),
    }
}

#[nervix_primitives::test]
async fn an_answer_ends_exactly_the_waits_of_the_endpoints_it_names() {
    let owner = Arc::new(OwnerAwaits::new());
    let mut changes = owner.state.subscribe();
    let mut first = OwnerAwaits::join(&owner, ingestor());
    let mut second = OwnerAwaits::join(&owner, ingestor());
    let mut other = OwnerAwaits::join(&owner, emitter());
    assert!(
        changes.has_changed().assured("the set's publisher lives"),
        "a joining endpoint changes the set the owner is asked for"
    );
    changes.borrow_and_update();
    assert_eq!(
        owner.awaited(),
        BTreeSet::from([ingestor(), emitter()]),
        "an endpoint is awaited once however many waits join it"
    );

    owner.answer(&[ingestor()]);
    nervix_primitives::time::timeout(WAIT, first.answered())
        .await
        .assured("an answered endpoint ends its first wait");
    nervix_primitives::time::timeout(WAIT, second.answered())
        .await
        .assured("an answered endpoint ends every wait on it");
    assert!(
        other.answered().now_or_never().is_none(),
        "an endpoint the answer does not name keeps waiting"
    );
    assert_eq!(
        owner.awaited(),
        BTreeSet::from([emitter()]),
        "an answered endpoint leaves the set"
    );
    assert!(
        !changes.has_changed().assured("the set's publisher lives"),
        "an answer does not ask the owner again by itself"
    );

    drop(first);
    drop(second);
    assert_eq!(owner.awaited(), BTreeSet::from([emitter()]));
    drop(other);
    assert!(owner.awaited().is_empty(), "the last wait leaves the set");
    assert!(
        changes.has_changed().assured("the set's publisher lives"),
        "an endpoint leaving changes the set"
    );
}

#[nervix_primitives::test]
async fn a_wait_on_an_answered_entry_never_releases_the_entry_that_replaced_it() {
    let owner = Arc::new(OwnerAwaits::new());
    let answered = OwnerAwaits::join(&owner, ingestor());
    owner.answer(&[ingestor()]);
    let later = OwnerAwaits::join(&owner, ingestor());
    drop(answered);
    assert_eq!(
        owner.awaited(),
        BTreeSet::from([ingestor()]),
        "the later wait keeps its endpoint awaited"
    );
    drop(later);
    assert!(owner.awaited().is_empty());
}
