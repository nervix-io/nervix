//! The retained log's wait for room, on the ordinary runtime.

use meticulous::ResultExt as _;
use nervix_primitives::{sync::Arc, task};

use super::RetainedLogSize;

#[nervix_primitives::test]
async fn a_wait_for_room_ends_at_once_at_the_cap_and_otherwise_with_the_removal_that_makes_it() {
    let size = Arc::new(RetainedLogSize::new(200));
    size.wait_for_room(200).await;

    let waiting = task::spawn({
        let size = size.clone();
        async move { size.wait_for_room(100).await }
    });
    size.removal_committed(150, 50);
    task::yield_now().await;
    assert!(
        !waiting.is_finished(),
        "150 retained bytes are above the cap"
    );
    size.removal_committed(100, 50);
    waiting
        .await
        .assured("the wait returns once a removal leaves the log at its cap");
    assert_eq!(size.removals.receiver_count(), 0);
}
