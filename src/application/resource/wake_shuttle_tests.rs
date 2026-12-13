//! A committed resource publication racing its owner's read still wakes reconciliation.
//!
//! Layer: test harness.
//! - **Owns.** No publication between subscription, read and wait is lost.
//! - **Depends on.** The production resource change watcher and Shuttle's scheduler.
//! - **Must not know.** Resource storage, consensus or elapsed time.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, DomainName, ResourceId,
    ResourceName, ResourceNodeState, ResourceNodeStatus, ResourceReplicaKey, ResourceVersion,
    Timestamp,
};
use nervix_primitives::{sync::watch, task};

use super::{
    ResourceChanges, ResourceReconciliation, ResourceReplicationOutcome, ResourceReplicationResult,
    choose_resource_source,
};

fn a_publication_races_the_reconciliation_read() {
    shuttle::future::block_on(async {
        let (publication, receiver) = watch::channel(0_u64);
        let mut changes = ResourceChanges::new(receiver);
        let publishing = task::spawn(async move {
            publication.send_modify(|revision| *revision += 1);
        });
        // This is the owner's resource read. The producer may publish before, during or after it.
        // There is no timeout: a lost event deadlocks the modeled run.
        let _observed = *changes.0.borrow();
        task::yield_now().await;
        assert!(changes.changed().await);
        publishing.await.expect("the publication task completed");
    });
}

#[test]
fn shuttle_a_committed_resource_racing_the_read_wakes_reconciliation() {
    check_random(a_publication_races_the_reconciliation_read, 1_000);
    check_pct(a_publication_races_the_reconciliation_read, 1_000, 3);
}

fn a_cancelled_wait_and_status_burst_retain_one_change() {
    shuttle::future::block_on(async {
        let (publication, receiver) = watch::channel(0_u64);
        let mut changes = ResourceChanges::new(receiver);
        let mut cancelled = Box::pin(changes.changed());
        nervix_primitives::select! {
            _ = &mut cancelled => panic!("no resource has changed"),
            _ = task::yield_now() => {}
        }
        drop(cancelled);
        let sending = publication.clone();
        let publishing = task::spawn(async move {
            sending.send_modify(|revision| *revision += 1);
            task::yield_now().await;
            sending.send_modify(|revision| *revision += 1);
        });
        let _observed = *changes.0.borrow();
        task::yield_now().await;
        publishing.await.expect("the status publications completed");
        assert!(changes.changed().await);
        assert_eq!(*changes.0.borrow(), 2);
        assert!(!changes.0.has_changed().expect("the sender remains open"));
    });
}

#[test]
fn shuttle_a_cancelled_resource_wait_and_status_burst_keep_one_change() {
    check_random(a_cancelled_wait_and_status_burst_retain_one_change, 1_000);
    check_pct(
        a_cancelled_wait_and_status_burst_retain_one_change,
        1_000,
        3,
    );
}

fn an_owners_status_write_cannot_override_its_failure_cause() {
    shuttle::future::block_on(async {
        let local = ClusterNodeIdentity::new(
            ClusterNodeName::parse("local").assured("valid test node name"),
            ClusterNodeIncarnation::new(1),
        );
        let source = ClusterNodeIdentity::new(
            ClusterNodeName::parse("source").assured("valid test node name"),
            ClusterNodeIncarnation::new(1),
        );
        let id = ResourceId::new(
            DomainName::parse("default").assured("valid test domain"),
            ResourceName::parse("archive").assured("valid test resource"),
            1,
        );
        let version = ResourceVersion {
            id: id.clone(),
            root_checksum: "root".to_string(),
            manifest_checksum: "manifest".to_string(),
            file_count: 1,
            total_bytes: 1,
            archive_bytes: 1,
            created_at: Timestamp::from_unix_nanos(1),
            created_by_node: source.node_id().clone(),
        };
        let ready = ResourceNodeStatus {
            key: ResourceReplicaKey::new(
                id.domain.clone(),
                id.identifier.clone(),
                id.version,
                source.clone(),
            ),
            state: ResourceNodeState::Ready,
            root_checksum: Some(version.root_checksum.clone()),
            last_verified_at: Some(Timestamp::from_unix_nanos(1)),
            source_node: Some(source.clone()),
            error: None,
        };
        let replicas = BTreeMap::from([(source.clone(), ready)]);
        let live = BTreeSet::from([source.clone()]);
        let mut owner = ResourceReconciliation::default();
        owner.record(
            ResourceReplicationResult {
                id: id.clone(),
                source_node: source.clone(),
                outcome: ResourceReplicationOutcome::FetchFailed,
            },
            Duration::from_secs(30),
        );
        let (publication, receiver) = watch::channel(0_u64);
        let mut changes = ResourceChanges::new(receiver);
        let sending = publication.clone();
        let publishing = task::spawn(async move {
            sending.send_modify(|revision| *revision += 1);
        });
        // This publication models the owner's Failed status. The same owner receives it, but the
        // production source choice must keep the failed source gated by its original deadline.
        let choice = choose_resource_source(
            &local,
            &version,
            Some(&replicas),
            &live,
            owner.failures.get(&id),
        );
        assert!(choice.source_node.is_none());
        assert!(choice.retry_at.is_some());
        assert!(changes.changed().await);
        publishing
            .await
            .expect("the failed-status publication completed");
        let after_own_write = choose_resource_source(
            &local,
            &version,
            Some(&replicas),
            &live,
            owner.failures.get(&id),
        );
        assert!(after_own_write.source_node.is_none());
        assert!(!changes.0.has_changed().expect("the sender remains open"));

        owner.record(
            ResourceReplicationResult {
                id,
                source_node: source,
                outcome: ResourceReplicationOutcome::Ready,
            },
            Duration::from_secs(30),
        );
        publication.send_modify(|revision| *revision += 1);
        assert!(changes.changed().await);
        assert!(owner.next_retry().is_none());
        assert!(!changes.0.has_changed().expect("the sender remains open"));
    });
}

#[test]
fn shuttle_an_owners_own_status_write_cannot_override_its_failure_cause() {
    check_random(
        an_owners_status_write_cannot_override_its_failure_cause,
        1_000,
    );
    check_pct(
        an_owners_status_write_cannot_override_its_failure_cause,
        1_000,
        3,
    );
}
