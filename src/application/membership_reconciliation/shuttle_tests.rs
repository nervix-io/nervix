//! Retained membership, parameter and verdict observations under Shuttle.
//!
//! Layer: test harness outside the product layer order.
//! - **Owns.** Interleavings between the production waiters and publication of their inputs.
//! - **Depends on.** The membership waiters and modeled watches.
//! - **Must not know.** Chitchat transport, Raft replication or data-plane state.

use std::{collections::BTreeMap, future::pending, num::NonZeroU64};

use futures_util::FutureExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{AdmissionVerdicts, ClusterParameterRecord, ClusterParameterValues};
use nervix_primitives::{
    sync::{CancellationToken, mpsc, watch},
    task,
};
use shuttle::future::block_on;

use super::{
    InputChange, RetainedInput, VerdictPublication, publish_verdict_changes, wait_for_change,
    wait_for_parameters, wait_for_reconciliation_input,
};

struct ModeledInput<T, R> {
    observations: watch::Receiver<T>,
    read: fn(&T) -> R,
}

impl<T: Send + Sync, R> RetainedInput<R> for ModeledInput<T, R> {
    async fn read(&self) -> R {
        (self.read)(&self.observations.borrow())
    }

    async fn changed(&mut self) -> bool {
        self.observations.changed().await.is_ok()
    }
}

#[test]
fn shuttle_gossip_and_raft_changes_wake_a_pass_that_has_already_read() {
    for change_gossip in [false, true] {
        check_interleavings(move || {
            block_on(async {
                let (gossip, observations) = watch::channel(0_u64);
                let mut live_nodes = ModeledInput {
                    observations,
                    read: |candidate| *candidate,
                };
                let (raft, mut topology) = watch::channel(0_u64);
                let candidates = live_nodes.read().await;
                assert_eq!(*topology.borrow(), 0);
                let publication = task::spawn(async move {
                    if change_gossip {
                        gossip.send_replace(1);
                    } else {
                        raft.send_replace(1);
                    }
                    (gossip, raft)
                });
                let wake = wait_for_reconciliation_input(
                    wait_for_change(&candidates, &mut live_nodes),
                    async { topology.changed().await.is_ok() },
                    pending(),
                )
                .await;
                assert!(matches!(wake, InputChange::Changed));
                drop(publication.await.expect("the publication finishes"));
            });
        });
    }
}

#[test]
fn shuttle_a_burst_is_coalesced_and_a_pass_ignores_its_gossip_publications() {
    check_interleavings(|| {
        block_on(async {
            // The first field is the candidate observation. The second stands for verdicts,
            // settings and subscription interest, all of which travel on the same gossip watch.
            let (gossip, observations) = watch::channel((0_u64, 0_u64));
            let mut live = ModeledInput {
                observations,
                read: |publication| publication.0,
            };
            let observed = live.read().await;
            let burst = task::spawn(async move {
                for candidate in 1..=3 {
                    gossip.send_modify(|publication| publication.0 = candidate);
                    task::yield_now().await;
                }
                gossip
            });
            for _ in 0..3 {
                task::yield_now().await;
            }
            let gossip = burst.await.expect("the burst finishes during the pass");
            assert!(wait_for_change(&observed, &mut live).await);
            live.observations.mark_unchanged();
            let next = live.read().await;
            assert_eq!(next, 3);
            gossip.send_modify(|publication| publication.1 = 1);
            assert!(wait_for_change(&next, &mut live).now_or_never().is_none());
        });
    });
}

struct ObservedGossip {
    topology: watch::Receiver<Option<u64>>,
    sent: mpsc::Sender<Option<u64>>,
}

impl VerdictPublication for ObservedGossip {
    fn current_local_term(&self) -> Option<u64> {
        *self.topology.borrow()
    }

    async fn topology_changed(&mut self) -> bool {
        self.topology.changed().await.is_ok()
    }

    async fn publish(&self, verdicts: Option<&AdmissionVerdicts>) {
        self.sent
            .send(verdicts.map(AdmissionVerdicts::leader_term))
            .await
            .expect("the observer reads each publication");
    }
}

#[test]
fn shuttle_a_judgement_wakes_the_publisher_and_leadership_loss_withdraws_it() {
    check_interleavings(|| {
        block_on(async {
            let (judge, verdicts) = watch::channel(None);
            let (election, topology) = watch::channel(Some(7_u64));
            let (sent, mut published) = mpsc::channel(2);
            let stop = CancellationToken::new();
            let publisher = task::spawn({
                let stop = stop.clone();
                async move {
                    stop.run_until_cancelled(publish_verdict_changes(
                        verdicts,
                        ObservedGossip { topology, sent },
                    ))
                    .await;
                }
            });
            task::yield_now().await;
            judge.send_replace(Some(AdmissionVerdicts::new(7, BTreeMap::new())));
            assert_eq!(published.recv().await, Some(Some(7)));
            election.send_replace(None);
            assert_eq!(published.recv().await, Some(None));
            stop.cancel();
            publisher.await.expect("the stopped publisher finishes");
            assert_eq!(judge.receiver_count(), 0);
            assert_eq!(election.receiver_count(), 0);
        });
    });
}

#[test]
fn shuttle_startup_sees_parameters_published_while_it_reads() {
    check_interleavings(|| {
        block_on(async {
            let (publish, observations) = watch::channel(None);
            let parameters = ModeledInput {
                observations,
                read: |record| *record,
            };
            let record = ClusterParameterRecord {
                revision: NonZeroU64::MIN,
                values: ClusterParameterValues::default(),
            };
            let writing = task::spawn(async move {
                publish.send_replace(Some(record));
                publish
            });
            let selected = wait_for_parameters(parameters)
                .await
                .expect("publication makes the parameters available");
            assert_eq!(selected, record);
            drop(writing.await.expect("the publication finishes"));
        });
    });
}
