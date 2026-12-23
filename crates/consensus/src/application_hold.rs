//! A test harness's hold on the application of one committed entry.
//!
//! Layer: engines and infrastructure; arming is exposed only to test harnesses.
//! - **Owns.** One armed hold, whether an entry met it, and its release.
//! - **Depends on.** The writes a harness names, the entries Raft hands the state machine, and value
//!   publication.
//! - **Must not know.** What the held entry changes, who reads the state without it, or elections.
//!
//! Only the application waits. The node keeps appending entries and saving votes, so it can become
//! the leader with the held entry, and everything the log holds after it, still unapplied. A held
//! entry that was read together with later ones keeps their working set of the Commands class, so a
//! harness holds one back only on nodes whose class has room for another.

use futures_util::Stream;
use openraft::storage::EntryResponder;

use crate::TypeConfig;

/// The committed entries Raft hands the state machine, in log order.
pub(crate) trait CommittedEntries:
    Stream<Item = std::io::Result<EntryResponder<TypeConfig>>> + Unpin + openraft::OptionalSend
{
}

impl<Entries> CommittedEntries for Entries where
    Entries:
        Stream<Item = std::io::Result<EntryResponder<TypeConfig>>> + Unpin + openraft::OptionalSend
{
}

#[cfg(not(any(test, feature = "testing")))]
#[derive(Clone, Default)]
pub(crate) struct ApplicationHold(());

#[cfg(not(any(test, feature = "testing")))]
impl ApplicationHold {
    /// The entries to apply. Only a test harness holds one back.
    pub(crate) fn entries_to_apply(
        &self,
        committed: impl CommittedEntries,
    ) -> impl CommittedEntries {
        committed
    }
}

#[cfg(any(test, feature = "testing"))]
pub use enabled::ApplicationHold;

#[cfg(any(test, feature = "testing"))]
mod enabled {
    use futures_util::StreamExt as _;
    use meticulous::ResultExt as _;
    use nervix_primitives::sync::{Arc, watch};
    use openraft::entry::EntryPayload;

    use super::*;
    use crate::lease_refusal::NamedWrite;

    /// The hold a test harness armed on this node.
    #[derive(Clone, Debug, Default)]
    pub struct ApplicationHold {
        held: Arc<watch::Sender<Held>>,
    }

    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    enum Held {
        #[default]
        Nothing,
        /// The next entry that carries this write is held back.
        Next(NamedWrite),
        /// An entry that carries this write waits to be applied.
        Waiting(NamedWrite),
    }

    impl Held {
        /// Whether an entry that carries `write` waits to be applied.
        fn is_waiting(&self, write: &NamedWrite) -> bool {
            matches!(self, Self::Waiting(waiting) if waiting == write)
        }
    }

    impl ApplicationHold {
        /// Holds back the next committed entry that carries `write`, replacing any hold armed
        /// before and releasing an entry it held.
        pub(crate) fn arm(&self, write: NamedWrite) {
            self.held.send_replace(Held::Next(write));
        }

        /// Whether an entry that carries `write` waits to be applied.
        pub(crate) fn holds(&self, write: &NamedWrite) -> bool {
            self.held.borrow().is_waiting(write)
        }

        /// Lets the held entry, and everything after it, apply. A hold no entry met yet is disarmed.
        pub(crate) fn release(&self) {
            self.held.send_replace(Held::Nothing);
        }

        /// The entries to apply. The stream waits at the held entry, after every entry before it.
        pub(crate) fn entries_to_apply(
            &self,
            committed: impl CommittedEntries,
        ) -> impl CommittedEntries {
            let hold = self.clone();
            Box::pin(committed.then(move |committed| {
                let hold = hold.clone();
                let write = match &committed {
                    Ok((entry, _responder)) => match &entry.payload {
                        EntryPayload::Normal(command) => NamedWrite::for_proposal(command),
                        EntryPayload::Blank | EntryPayload::Membership(_) => None,
                    },
                    Err(_) => None,
                };
                async move {
                    if let Some(write) = write {
                        hold.pass(write).await;
                    }
                    committed
                }
            }))
        }

        /// Completes once the entry that carries `write` may be applied: at once, unless it is the
        /// entry the hold was armed for.
        async fn pass(&self, write: NamedWrite) {
            let mut released = self.held.subscribe();
            let met = self.held.send_if_modified(|held| {
                if !matches!(held, Held::Next(next) if *next == write) {
                    return false;
                }
                *held = Held::Waiting(write.clone());
                true
            });
            if !met {
                return;
            }
            let passed = released
                .wait_for(|held| !held.is_waiting(&write))
                .await
                .assured("this hold keeps the sender it waits on");
            drop(passed);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::ClusterNodeName;
    use nervix_primitives::{
        task::consume_budget,
        time::{sleep, timeout},
    };
    use openraft::{
        entry::RaftEntry as _,
        storage::RaftStateMachine as _,
        type_config::alias::{EntryOf, LeaderIdOf},
        vote::RaftLeaderIdExt,
    };

    use super::ApplicationHold;
    use crate::{
        ConsensusCommand, FjallStore, LicensingEnvironment, LicensingWrite, LogIdOf,
        RaftOperationSettings, RaftRetentionSettings, StorageFault, TypeConfig,
        lease_refusal::NamedWrite,
    };

    /// How long the test waits for the application to reach the held entry, or to end.
    const APPLICATION: Duration = Duration::from_secs(10);

    fn position(index: u64) -> LogIdOf {
        let node = ClusterNodeName::parse("node-1").assured("the literal is a node name");
        let leader = <LeaderIdOf<TypeConfig> as RaftLeaderIdExt>::new_committed(1, node);
        LogIdOf::new(leader, index)
    }

    fn trust(index: u64) -> EntryOf<TypeConfig> {
        EntryOf::<TypeConfig>::new_normal(
            position(index),
            ConsensusCommand::InstallTrustDocuments {
                documents: Vec::new(),
            },
        )
    }

    fn blank(index: u64) -> EntryOf<TypeConfig> {
        EntryOf::<TypeConfig>::new_blank(position(index))
    }

    fn applied_index(store: &FjallStore) -> u64 {
        store
            .inner
            .last_applied()
            .assured("the entry before the held one is applied")
            .index
    }

    #[nervix_primitives::test]
    async fn only_the_armed_entry_and_what_follows_it_wait_until_the_release()
    -> Result<(), Box<dyn std::error::Error>> {
        let hold = ApplicationHold::default();
        let mut store = FjallStore::from_database_with_test_hooks(
            crate::tests::temp_database(),
            nervix_execution::Executor::default(),
            StorageFault::default(),
            hold.clone(),
            RaftOperationSettings::default(),
            RaftRetentionSettings::default(),
            LicensingEnvironment::default(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Consensus),
        )
        .await?;
        // Nothing is armed, so the first licensing entry applies. An armed write of another kind
        // holds no entry either.
        store
            .apply(futures_util::stream::iter([Ok((trust(1), None))]))
            .await?;
        hold.arm(NamedWrite::Licensing(LicensingWrite::Release));
        store
            .apply(futures_util::stream::iter([Ok((trust(2), None))]))
            .await?;
        assert_eq!(applied_index(&store), 2);

        let trusted = NamedWrite::Licensing(LicensingWrite::Trust);
        hold.arm(trusted.clone());
        let applying = {
            let mut store = store.clone();
            let entries = [blank(3), trust(4), blank(5), trust(6)];
            nervix_primitives::task::spawn(async move {
                let entries = entries.into_iter().map(|entry| Ok((entry, None)));
                store.apply(futures_util::stream::iter(entries)).await
            })
        };
        timeout(APPLICATION, async {
            while !hold.holds(&trusted) {
                consume_budget().await;
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        timeout(APPLICATION, async {
            while applied_index(&store) < 3 {
                consume_budget().await;
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        assert_eq!(
            applied_index(&store),
            3,
            "every entry before the held one is applied, and none from it on"
        );
        assert!(!applying.is_finished());

        hold.release();
        timeout(APPLICATION, applying).await???;
        assert_eq!(
            applied_index(&store),
            6,
            "the release lets the held entry, and everything after it, apply"
        );
        assert!(!hold.holds(&trusted));
        Ok(())
    }
}
