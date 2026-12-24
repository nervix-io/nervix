//! Layer: test harness.
//!
//! - **Owns.** When a statement asks a node again that turns off, or whose answer never came.
//! - **Depends on.** Two connected transports of one test cluster.
//! - **Must not know.** What a run does on the node that carries it out.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, pin::pin, time::Duration};

use futures_util::poll;
use meticulous::ResultExt as _;
use nervix_primitives::time::timeout;

use super::*;
use crate::application::test_fixtures::{
    TestCertificateAuthority, node_named, test_teardown_ceiling,
};

/// The longest the test waits for a step that has to come.
const WAIT: Duration = Duration::from_secs(30);

/// The first answer of a node can come before the asking node knows the process that gave it. That
/// process may have ended by then, so nothing says that the node still has to leave and to return.
/// The statement asks it again as soon as it knows a process of the node.
#[nervix_primitives::test]
async fn a_node_whose_process_was_unknown_is_asked_again_once_one_is_known() {
    let authority = TestCertificateAuthority::generate();
    let asker = node_named("asker");
    let owner = node_named("owner");
    let asking = authority.interconnect("shop", &asker).await;
    let owning = authority.interconnect("shop", &owner).await;
    asking.replace_live_nodes(&BTreeSet::from([asker, owner.clone()]));
    let mut asked_again = pin!(PeerRun::until_asked_again(
        &asking,
        &owner,
        AskAgain::AfterRunEnds(None),
    ));
    assert_eq!(asking.peer_run(&owner), None);
    assert!(
        poll!(asked_again.as_mut()).is_pending(),
        "no process of the node is known yet"
    );

    asking.register_outbound_target(owner.clone(), owning.local_addr().into());
    timeout(WAIT, asked_again)
        .await
        .assured("a live node is asked again without having to leave first");

    let process = asking.peer_run(&owner);
    assert!(process.is_some());
    // The same process answers the same, and is now waited for by name.
    let mut turned_off = pin!(PeerRun::until_asked_again(
        &asking,
        &owner,
        AskAgain::AfterRunEnds(process),
    ));
    assert!(
        poll!(turned_off.as_mut()).is_pending(),
        "the process that turns off still runs"
    );

    asking.shutdown(test_teardown_ceiling()).await;
    owning.shutdown(test_teardown_ceiling()).await;
}
