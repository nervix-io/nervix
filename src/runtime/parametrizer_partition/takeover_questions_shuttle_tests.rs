//! Records of one key that come to several partitions while its branch moves, explored under
//! Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that each such record gets its branch whatever becomes of a claim, that
//!   the branch the key had goes on in exactly one partition, and that nothing is left to move once
//!   every partition had its record of the key.
//! - **Depends on.** The production place requests, claims and takeover passes of the partitions of
//!   one node, the question between them, and the Shuttle runner of the model harness.
//! - **Must not know.** What a replica confirmed, how a request crosses nodes, or why one ends
//!   early.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::{check_pct, check_random, check_spinning_interleavings};
use nervix_models::{CheckpointLineage, ParametrizerPartitionEpoch};

use super::super::{
    tests::{at, ordered},
    transition_tests::{
        begin_transition, changed_epoch, first_epoch, inherited, inherited_tenant, scheduled,
    },
    *,
};
use crate::runtime::{
    DomainClockLifecycle,
    domain_execution::DomainRoutingSnapshot,
    test_fixtures::{
        domain, install_test_domain_revision, install_unpaced_test_domain,
        let_the_raced_work_go_on, named,
    },
};

/// The node of every partition, which so answers itself what they ask each other.
const NODE: &str = "node-1";

const OWNED: &str = "this node owns the partition";
const MODEL_TASK_JOINS: &str =
    "Shuttle fails the execution when a model task panics, so no join observes one";

/// How far apart the partitions begin to number their lifetimes, which is more than a check begins
/// in one of them. A partition numbers its lifetimes by itself, so two that begin alike use the same
/// number for different branches.
const LIFETIMES_APART: u64 = 100;

/// The owner of partition `partition` in `epoch`, which has no branch yet.
fn owner_of(partition: u32, epoch: &ParametrizerPartitionEpoch) -> ParametrizerPartition {
    let mut owner = ParametrizerPartition::new(
        BranchPartitionSubject {
            domain: domain("default"),
            parametrizer: named("by_tenant"),
            unit: Unit::partition(partition),
            epoch: epoch.number,
        },
        Some(NonZeroUsize::new(64).assured("64 is positive")),
        Duration::from_secs(3600),
        Vec::new(),
        tenant_order(),
        CheckpointLineage::new(1).into(),
    );
    let version = u64::from(partition)
        .checked_mul(LIFETIMES_APART)
        .assured("a check has a handful of partitions");
    owner.registry.set_version(version);
    owner.table.version = version;
    owner
}

/// One of a grown topic's partitions that begin with it, and what a record from there names acme.
struct NewPartition {
    service: Arc<ParametrizerPartitionService>,
    acme: BranchKey,
}

/// A topic that had two partitions and grew. Partition 1 had the branch of acme before that, and the
/// topic's partition 1 still has older records of acme. New ones come from the topic's new
/// partitions.
struct GrownTopic {
    runtime: Runtime,
    clock: DomainClockLifecycle,
    epoch: PartitionEpochNumber,
    former: Arc<ParametrizerPartitionService>,
    /// What an older record names acme.
    older: BranchKey,
    /// The partitions from 2 on.
    current: Vec<NewPartition>,
    /// The lifetime of the branch acme had before the topic grew.
    lifetime: u64,
}

impl GrownTopic {
    /// The topic once it has `partitions` partitions.
    fn grown_to(partitions: u16) -> Self {
        let (from, to) = (inherited(2), inherited(partitions));
        let epoch = changed_epoch(from, to);
        let domain = domain("default");
        let runtime = Runtime::default();
        install_unpaced_test_domain(&runtime, &domain);
        let scheduled = scheduled(&epoch);
        runtime.install_schedule_state_identities(&scheduled);
        install_test_domain_revision(
            &runtime,
            &domain,
            ExecutionRevision::from_scheduled(&scheduled)
                .assured("the fixture schedules a complete domain revision"),
            DomainRoutingSnapshot::default(),
        );

        let install = |mut owner: ParametrizerPartition| {
            begin_transition(&runtime, &mut owner, from, to);
            let subject = owner.subject.clone();
            let clock = runtime
                .domain_clock_lifecycle(&subject.domain)
                .assured("this node has the domain");
            let service = ParametrizerPartitionService::new(
                subject.clone(),
                Some(owner),
                named(NODE),
                tenant_order(),
                runtime.next_branch_place_request(),
                clock,
                ServiceOrigin {
                    partitioning: RelayPartitioning::of_partitions(to),
                    ..ServiceOrigin::on(&runtime, &subject)
                },
            );
            runtime.install_partition_service(&service);
            service
        };
        // Whoever looks for an inherited key asks every partition, so the first one runs too.
        install(owner_of(0, &epoch));
        let mut holder = owner_of(1, &epoch);
        let acme = inherited_tenant("acme", 1, &first_epoch(from));
        let before = holder.place(ordered(&acme), at(1));
        let former = install(holder);
        let current = (2..u32::from(partitions))
            .map(|partition| NewPartition {
                service: install(owner_of(partition, &epoch)),
                acme: inherited_tenant("acme", partition, &epoch),
            })
            .collect();

        let clock = runtime
            .domain_clock_lifecycle(&domain)
            .assured("this node has the domain");
        Self {
            runtime,
            clock,
            epoch: epoch.number,
            former,
            older: inherited_tenant("acme", 1, &epoch),
            current,
            lifetime: before.incarnation,
        }
    }

    /// Hands the partition of `service` a record of `key`, as an entry point does that knows no
    /// branch for it, and returns the lifetime of the branch it got.
    async fn hand_over(
        &self,
        service: &ParametrizerPartitionService,
        key: &BranchKey,
    ) -> Result<u64, RemoteOperationFailure> {
        let node = named::<ClusterNodeName>(NODE);
        let request = BranchOwnershipRequest::Place {
            subject: service.subject.clone(),
            key: BranchKey::to_remote_key(&Some(key.clone())),
            source: node.clone(),
            request: 1,
            mode: BranchPlaceMode::EvictBusy,
            accepted_at: at(2),
        };
        let answer = self.runtime.answer_branch_ownership(&node, request).await?;
        let BranchOwnershipAnswer::Placed { incarnation, .. } = answer else {
            panic!("a place request is answered with a branch, not with {answer:?}");
        };
        Ok(incarnation)
    }

    /// Hands the partition of `service` a record of `key` until the record has its branch. Its entry
    /// point asks again after each refusal, and lets nothing past the record meanwhile.
    async fn place(&self, service: &ParametrizerPartitionService, key: &BranchKey) -> u64 {
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.hand_over(service, key).await {
                Ok(lifetime) => return lifetime,
                Err(RemoteOperationFailure::NotReady { .. }) => {
                    nervix_primitives::task::yield_now().await;
                }
                Err(refusal) => panic!("the record can never get its branch: {refusal:?}"),
            }
        }
    }

    /// Has the partition of `service` take over what the others hold for it, once at some moment and
    /// then whenever one of them asks about a key, as its maintenance does. There is no further tick
    /// to help out.
    async fn take_keys_over(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        ended: &CancellationToken,
    ) {
        let mut asked = service.takeovers.subscribe();
        let_the_raced_work_go_on().await;
        loop {
            nervix_primitives::task::consume_budget().await;
            self.runtime.claim_moved_keys(service, &self.clock).await;
            nervix_primitives::select! {
                biased;
                () = ended.cancelled() => return,
                asked = asked.changed() => {
                    asked.assured("the topic keeps the service that asks its maintenance");
                }
            }
        }
    }

    /// The lifetime of the branch of acme that the partition of `service` goes on with. A branch
    /// that only waits there to be forgotten goes on elsewhere.
    async fn goes_on_with(&self, service: &ParametrizerPartitionService) -> Option<u64> {
        let guard = service.owner.lock().await;
        let owner = guard.as_ref().assured(OWNED);
        if owner.table.is_released(&self.older) {
            return None;
        }
        owner.registry.incarnation_of(&self.older)
    }

    /// The partitions that still have a key to move away or to take over.
    fn unsettled(&self) -> Vec<Unit> {
        self.runtime
            .partition_transition_holdings(&domain("default"), &named("by_tenant"), self.epoch)
            .into_iter()
            .filter(|published| !published.counts.is_settled())
            .map(|published| published.unit)
            .collect()
    }

    /// Waits for the tasks of the runtime that announce what the partitions stored. They end with
    /// the model.
    async fn end(&self) {
        self.runtime.inner.state_replication_tasks.close();
        self.runtime.inner.state_replication_tasks.wait().await;
    }

    /// Marks every installed partition service of this topic as taking part in its transition so
    /// branch-table views track the change as production installation does.
    async fn enter_views_in_transition(&self) -> Vec<Arc<ParametrizerPartitionService>> {
        let mut entered = Vec::new();
        for unit in [Unit::partition(0), self.former.subject.unit]
            .into_iter()
            .chain(self.current.iter().map(|part| part.service.subject.unit))
        {
            let subject = BranchPartitionSubject {
                domain: domain("default"),
                parametrizer: named("by_tenant"),
                unit,
                epoch: self.epoch,
            };
            let service = self
                .runtime
                .branch_partition_service(&subject)
                .assured("the topic installed every partition service");
            let transition = service
                .owner
                .lock()
                .await
                .as_ref()
                .assured(OWNED)
                .transition
                .as_ref()
                .assured("every partition runs in the transition")
                .unit
                .clone();
            self.runtime.note_departures(&service, transition, None);
            entered.push(service);
        }
        entered
    }
}

/// Two older records of acme come to partition 1 while partition 2 claims acme for a new one. The
/// entry point of the new record can stop at any moment, and that of one older record as well. Their
/// requests end there: perhaps just when partition 1 gave the branch away and before partition 2 had
/// it. The maintenance of partition 2 may have looked for keys before that and found none, and it
/// looks again only once somebody asks for that.
///
/// The other older record gets its branch all the same. Where that is the one acme had, partition 1
/// goes on with it, and a claim no longer takes it away. Otherwise partition 2 has it by then. Once
/// another entry point hands over the new record again, each partition goes on with a branch of its
/// own, one of them the one acme had, and the change has nothing left to move.
fn an_older_record_meets_the_claim_of_its_key() {
    shuttle::future::block_on(async {
        let topic = Arc::new(GrownTopic::grown_to(3));
        let [current] = topic.current.as_slice() else {
            panic!("the topic grew by one partition");
        };
        let ended = CancellationToken::new();
        let maintenance = {
            let (topic, ended) = (topic.clone(), ended.clone());
            let service = current.service.clone();
            nervix_primitives::task::spawn(
                async move { topic.take_keys_over(&service, &ended).await },
            )
        };
        let claiming = {
            let topic = topic.clone();
            let (service, acme) = (current.service.clone(), current.acme.clone());
            nervix_primitives::task::spawn(async move { topic.hand_over(&service, &acme).await })
        };
        let [stopping, older] = [topic.clone(), topic.clone()].map(|topic| {
            nervix_primitives::task::spawn(
                async move { topic.place(&topic.former, &topic.older).await },
            )
        });
        let_the_raced_work_go_on().await;
        claiming.abort();
        let_the_raced_work_go_on().await;
        stopping.abort();

        let placed = older.await.assured(MODEL_TASK_JOINS);
        if placed != topic.lifetime {
            assert_eq!(
                topic.goes_on_with(&current.service).await,
                Some(topic.lifetime),
                "partition 1 drops the branch acme had only once partition 2 has it"
            );
        }
        if let Ok(also_placed) = stopping.await {
            assert_eq!(also_placed, placed, "both older records are of one branch");
        }
        // Whatever partition 2 answered the new record, or whether it did, its entry point is gone.
        drop(claiming.await);
        ended.cancel();
        maintenance.await.assured(MODEL_TASK_JOINS);

        for service in [&current.service, &topic.former] {
            topic.runtime.claim_moved_keys(service, &topic.clock).await;
            topic
                .runtime
                .finish_queued_partition_forgets_for_test(service, &topic.clock)
                .await;
        }
        let continued = topic
            .hand_over(&current.service, &current.acme)
            .await
            .expect("no claim is left that a new record could wait for");
        assert_eq!(topic.goes_on_with(&topic.former).await, Some(placed));
        assert_eq!(topic.goes_on_with(&current.service).await, Some(continued));
        assert_ne!(placed, continued, "a branch goes on in one partition");
        assert!(
            [placed, continued].contains(&topic.lifetime),
            "the branch acme had is lost"
        );
        assert_eq!(topic.unsettled(), Vec::new());
        topic.end().await;
    });
}

/// The producer hands new records of acme to two of the topic's new partitions at once. The entry
/// point of one of these records can stop at any moment, and its request ends there: perhaps when
/// partition 1 gave the branch away and before the partition that asked had it.
///
/// Partition 1 gives the branch to one of the two. The other one learns to which, and waits until
/// that one has the branch, which its question also asks for. So acme's branch goes on in exactly
/// one partition, and the other begins one of its own.
fn two_partitions_ask_for_one_branch() {
    shuttle::future::block_on(async {
        let topic = Arc::new(GrownTopic::grown_to(4));
        let ended = CancellationToken::new();
        let mut maintenance = Vec::new();
        let mut placing = Vec::new();
        for partition in &topic.current {
            maintenance.push({
                let (topic, ended) = (topic.clone(), ended.clone());
                let service = partition.service.clone();
                nervix_primitives::task::spawn(async move {
                    topic.take_keys_over(&service, &ended).await;
                })
            });
            placing.push({
                let topic = topic.clone();
                let (service, acme) = (partition.service.clone(), partition.acme.clone());
                nervix_primitives::task::spawn(async move { topic.place(&service, &acme).await })
            });
        }
        let stopping = {
            let topic = topic.clone();
            let [first, _] = topic.current.as_slice() else {
                panic!("the topic grew by two partitions");
            };
            let (service, acme) = (first.service.clone(), first.acme.clone());
            nervix_primitives::task::spawn(async move { topic.hand_over(&service, &acme).await })
        };
        let_the_raced_work_go_on().await;
        stopping.abort();

        let mut lifetimes = Vec::new();
        for placing in placing {
            lifetimes.push(placing.await.assured(MODEL_TASK_JOINS));
        }
        // Whatever its partition answered the record, or whether it did, its entry point is gone.
        drop(stopping.await);
        ended.cancel();
        for maintenance in maintenance {
            maintenance.await.assured(MODEL_TASK_JOINS);
        }

        let with_the_branch_acme_had = lifetimes
            .iter()
            .filter(|lifetime| **lifetime == topic.lifetime)
            .count();
        assert_eq!(
            with_the_branch_acme_had, 1,
            "the branch acme had goes on in one partition: {lifetimes:?}"
        );
        for (partition, lifetime) in topic.current.iter().zip(lifetimes) {
            topic
                .runtime
                .claim_moved_keys(&partition.service, &topic.clock)
                .await;
            topic
                .runtime
                .finish_queued_partition_forgets_for_test(&partition.service, &topic.clock)
                .await;
            assert_eq!(
                topic.goes_on_with(&partition.service).await,
                Some(lifetime),
                "a partition goes on with the branch its record got"
            );
        }
        assert_eq!(topic.goes_on_with(&topic.former).await, None);
        assert_eq!(topic.unsettled(), Vec::new());
        topic.end().await;
    });
}

#[test]
fn shuttle_an_older_record_gets_its_branch_whatever_becomes_of_the_claim_of_its_key() {
    check_spinning_interleavings(an_older_record_meets_the_claim_of_its_key);
}

#[test]
fn shuttle_a_branch_goes_on_in_one_partition_although_two_ask_for_it() {
    check_spinning_interleavings(two_partitions_ask_for_one_branch);
}

/// A branch is released by partition 1 to partition 2 whose owner was replaced without the branch,
/// while partition 2's maintenance runs its initial inherited-catalog pass concurrently (holding
/// `service.claims` and finishing its pass at any interleaving against `answer_key_takeover`).
/// `confirm_given_branches` must never miss the wakeup or return before partition 2's published
/// view names the released branch at its original lifetime.
fn a_statement_recovers_a_released_branch_racing_takeover_passes_and_claims() {
    shuttle::future::block_on(async {
        let topic = Arc::new(GrownTopic::grown_to(3));
        let entered = topic.enter_views_in_transition().await;
        let [current] = topic.current.as_slice() else {
            panic!("the topic grew by one partition");
        };
        let claimant_transition = current
            .service
            .view
            .load()
            .change()
            .assured("the claimant service entered the transition")
            .as_ref()
            .clone();
        let ended = CancellationToken::new();
        let maintenance = {
            let (topic, ended) = (topic.clone(), ended.clone());
            let service = current.service.clone();
            nervix_primitives::task::spawn(
                async move { topic.take_keys_over(&service, &ended).await },
            )
        };
        // Race partition 1 releasing the branch to partition 2 against maintenance's initial pass.
        let release_subject = PartitionClaimSubject {
            domain: domain("default"),
            entity: NodeRef::new(ModelKind::Parametrizer, named::<ModelName>("by_tenant")),
            epoch: topic.epoch,
            holder: topic.former.subject.unit,
            claimant: current.service.subject.unit,
        };
        let_the_raced_work_go_on().await;
        let released = topic
            .runtime
            .answer_parametrizer_partition_claim(
                &release_subject,
                Some(current.acme.clone()),
                PartitionClaimStep::Release,
            )
            .await
            .assured("partition 1 releases the key to partition 2");
        assert!(matches!(
            released,
            PartitionTransitionAnswer::Claim(PartitionClaimOutcome::Released { .. })
        ));

        let confirmed = topic
            .runtime
            .confirm_given_branches(&domain("default"), &claimant_transition)
            .await;
        assert_eq!(confirmed, ChangeConfirmation::Confirmed);
        assert_eq!(
            current
                .service
                .view
                .load()
                .entry(&topic.older)
                .map(|entry| entry.incarnation),
            Some(topic.lifetime),
            "confirm_given_branches returns only once the replacement owner's view names the \
             released branch"
        );

        ended.cancel();
        maintenance.await.assured(MODEL_TASK_JOINS);
        for service in &entered {
            service.leave_transition();
        }
        topic.end().await;
    });
}

#[test]
fn shuttle_a_statement_recovers_a_released_branch_racing_takeover_passes_and_claims() {
    check_random(
        a_statement_recovers_a_released_branch_racing_takeover_passes_and_claims,
        1_000,
    );
    check_pct(
        a_statement_recovers_a_released_branch_racing_takeover_passes_and_claims,
        1_000,
        3,
    );
}
