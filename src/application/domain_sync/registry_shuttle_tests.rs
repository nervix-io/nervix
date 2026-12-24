//! The end of a sync beside a `CANCEL` and beside the same command sent again, explored under
//! Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** That a sync has one ending, which is the one whoever called it off was told, and that
//!   a run is listed for as long as it lasts, whatever becomes of an earlier run of its command.
//! - **Depends on.** The production list of running syncs and Shuttle's scheduler.
//! - **Must not know.** What a sync waits for, who asks for its partitions, or how an answer reads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{SyncReplicas, SyncTarget};
use nervix_primitives::task;
use shuttle::future::block_on;

use super::*;

const COMMAND: &str = "sync-shop";

/// The two runs of the command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Run {
    First,
    Again,
}

impl Run {
    /// When the run was admitted, which tells it from the other one.
    fn since(self) -> Timestamp {
        match self {
            Self::First => Timestamp::from_unix_nanos(1),
            Self::Again => Timestamp::from_unix_nanos(2),
        }
    }

    fn sync(self) -> RunningSync {
        RunningSync::new(
            command(),
            DomainName::parse("shop").assured("the check's domain is a valid literal"),
            SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::All)),
            self.since(),
            None,
        )
    }
}

/// A client that lost its connection sends its `SYNC` again while this server still ends the first
/// run, and another session cancels the statement by its id meanwhile.
///
/// The second run calls the first one off and stays on the list until it ends itself, so a `CANCEL`
/// finds it. When that run ends by itself, nobody was told that it is called off, and when somebody
/// was, the run learns of it. A `CANCEL` that raced the end would otherwise be confirmed for a
/// statement that then reports success, and a first run that took its successor off the list would
/// leave a sync nobody can cancel.
#[test]
fn shuttle_a_sync_is_either_called_off_or_ended_and_listed_until_then() {
    check_interleavings(|| block_on(a_command_sent_again_and_cancelled()));
}

async fn a_command_sent_again_and_cancelled() {
    let syncs = Arc::new(DomainSyncs::default());
    let first = syncs.register(Run::First.sync());
    let again = task::spawn({
        let syncs = syncs.clone();
        async move { runs_to_its_end(&syncs).await }
    });
    let cancel = task::spawn({
        let syncs = syncs.clone();
        async move {
            let listed = syncs.find(&command())?;
            listed.cancel().then_some(listed.since)
        }
    });

    first.called_off().await;
    assert!(!first.end(), "no ending overrules a calling-off");
    drop(first);

    let ended_by_itself = again
        .await
        .assured("a panicking check task fails its Shuttle execution");
    let called_off = cancel
        .await
        .assured("a panicking check task fails its Shuttle execution");
    assert_eq!(
        ended_by_itself,
        called_off != Some(Run::Again.since()),
        "whoever called the sync off was told how it ended"
    );
    assert!(syncs.list().is_empty(), "a sync that ended is not listed");
    assert!(syncs.operations().is_empty());
}

/// Runs the command a second time, and ends at once unless somebody calls the run off first. Answers
/// whether the run ended by itself.
async fn runs_to_its_end(syncs: &DomainSyncs) -> bool {
    let run = syncs.register(Run::Again.sync());
    // The first run may leave the list here.
    task::yield_now().await;
    let listed = syncs
        .find(&command())
        .assured("a run is listed for as long as it lasts");
    assert_eq!(
        listed.since,
        Run::Again.since(),
        "the second run took the first one's place"
    );
    assert!(syncs.operations().contains_key(&command()));
    let ended_by_itself = run.end();
    if !ended_by_itself {
        run.called_off().await;
    }
    ended_by_itself
}

fn command() -> CommandExecutionReference {
    CommandExecutionReference::parse(COMMAND).assured("the check's reference is a valid literal")
}
