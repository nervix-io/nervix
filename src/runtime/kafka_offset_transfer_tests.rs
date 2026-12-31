//! Copies of Kafka offsets between two nodes, one of which has no staging room.
//!
//! Layer: test harness.
//! - **Owns.** An owner and a replica of one ingestor's offsets joined by a real connection, and
//!   what a full staging area on either of them does to a copy.
//! - **Depends on.** The offset transfer, the offsets' owner and replica states, the staging area
//!   and runtime test fixtures.
//! - **Must not know.** Kafka brokers, consumer groups or scheduling policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, time::Duration};

use nervix_connector::DomainOffsetPosition;
use nervix_interconnect::{PoolClass, Transport};
use nervix_models::{DomainNodeRef, ModelKind, ModelName, SchemaFingerprint};
use nervix_primitives::{sync::watch, task::JoinHandle, time::timeout};

use super::*;
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    runtime::{
        CheckpointOwners, KafkaOffsetStateAssignment, KafkaOffsetStateOriginator, RuntimeStateKind,
        ScheduledStateAssignment, ScheduledStateIdentity, StagedSnapshotWriter,
        test_fixtures::{attach_loopback_cluster_over, connect_transports, domain, named},
    },
};

/// How long a test waits for something that has to happen.
const PATIENCE: Duration = Duration::from_secs(30);

const TOPIC: &str = "orders";

/// How many partitions of the topic have a committed offset.
const PARTITIONS: i32 = 16;

/// One of the two nodes.
struct CopyingNode {
    name: ClusterNodeName,
    runtime: Runtime,
    transport: Transport,
}

impl CopyingNode {
    async fn start(authority: &TestCertificateAuthority, name: &str, runtime: Runtime) -> Self {
        let name = named::<ClusterNodeName>(name);
        let transport = authority.interconnect("test", &name).await;
        attach_loopback_cluster_over(&runtime, &name, transport.clone()).await;
        Self {
            name,
            runtime,
            transport,
        }
    }

    /// Takes the only mebibyte of this node's staging area for as long as the file is kept.
    async fn fill_staging(&self) -> StagedSnapshotWriter {
        self.runtime
            .snapshot_staging()
            .stage(1)
            .await
            .assured("nothing holds any of the staging area yet")
    }

    /// Waits until a request on this node is parked waiting for staging room.
    async fn until_waiting_for_staging(&self) {
        let mut waiters = self.runtime.snapshot_staging().waiters();
        timeout(PATIENCE, waiters.wait_for(|waiting| *waiting > 0))
            .await
            .expect("the replica waits for staging room")
            .assured("the staging area keeps its waiter channel");
    }

    /// Follows the schedule in which `owner` runs the ingestor and `replica` keeps a copy of its
    /// offsets, and opens this node's side of them.
    fn follow_schedule(
        &self,
        owner: &ClusterNodeName,
        replica: &ClusterNodeName,
    ) -> KafkaOffsetStateAssignment {
        let domain = domain("default");
        let ingestor = named::<ModelName>("orders_in");
        self.runtime.publish_state_assignment(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
            ScheduledStateAssignment {
                checkpoint_lineage: CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    wasm_state_generations: None,
                },
                checkpoint_owners: Some(CheckpointOwners {
                    primary: Some(owner.clone()),
                    executors: BTreeSet::from([owner.clone()]),
                    replicas: BTreeSet::from([replica.clone()]),
                }),
            },
        );
        let placement = self
            .runtime
            .state_placement(
                &domain,
                RuntimeStateKind::KafkaOffset,
                ModelKind::Ingestor,
                ingestor,
                None,
            )
            .assured("the published schedule places the ingestor's offsets");
        self.runtime
            .replicated_kafka_offset_state(
                placement,
                Some(owner.clone()),
                vec![replica.clone()],
                0,
                Some(&self.name),
            )
            .assured("offsets nobody stored yet open empty")
    }
}

/// The offsets of one ingestor, which `owner` commits and `replica` copies.
struct CopiedOffsets {
    owner: CopyingNode,
    replica: CopyingNode,
    originator: KafkaOffsetStateOriginator,
    installer: KafkaOffsetSnapshotInstaller,
    /// How many copies the owner was asked for so far.
    asked: watch::Receiver<u64>,
}

impl CopiedOffsets {
    /// `owner` holds a committed offset of every partition, and `replica` holds none yet.
    async fn between(owner: Runtime, replica: Runtime) -> Self {
        let authority = TestCertificateAuthority::generate();
        let owner = CopyingNode::start(&authority, "node-1", owner).await;
        let replica = CopyingNode::start(&authority, "node-2", replica).await;
        connect_transports(&owner.transport, &replica.transport);
        let originator = owner
            .follow_schedule(&owner.name, &replica.name)
            .originator
            .assured("the owner commits offsets");
        let installer = replica
            .follow_schedule(&owner.name, &replica.name)
            .installer
            .assured("the replica installs copies");

        let describing = owner.runtime.clone();
        owner
            .transport
            .register_handler::<DescribeKafkaOffsets, _, _>(move |_context, request| {
                let owner = describing.clone();
                async move { owner.describe_kafka_offsets(request) }
            })
            .assured("the owner registers its handler once");
        let (copies, asked) = watch::channel(0_u64);
        let copying = owner.runtime.clone();
        owner
            .transport
            .register_stream_handler::<SyncKafkaOffsets, _, _>(move |_context, request| {
                copies.send_modify(|asked| *asked += 1);
                let owner = copying.clone();
                async move { owner.stream_kafka_offsets(request).await }
            })
            .assured("the owner registers its handler once");

        let offsets = Self {
            owner,
            replica,
            originator,
            installer,
            asked,
        };
        for partition in 0..PARTITIONS {
            offsets.commit(partition, i64::from(partition) + 100);
        }
        offsets
    }

    /// The owner commits `offset` of `partition`.
    fn commit(&self, partition: i32, offset: i64) {
        self.originator
            .apply_committed_offset(&DomainOffsetPosition {
                topic: TOPIC.to_string(),
                partition,
                offset,
            })
            .assured("the owner's assignment is current");
    }

    /// Starts one round of the replica: it asks the owner for what it lacks and installs it.
    fn start_copy(
        &self,
    ) -> JoinHandle<error_stack::Result<CheckpointRevision, StateReplicationError>> {
        let runtime = self.replica.runtime.clone();
        let owner = self.owner.name.clone();
        let installer = self.installer.clone();
        nervix_primitives::task::spawn(async move {
            let after = installer.read().current_revision();
            runtime
                .sync_kafka_offsets_from(&owner, &installer, after)
                .await
        })
    }

    /// Asserts that the replica holds every offset the owner committed, at the owner's revision.
    fn assert_copied(&self) {
        let committed = self.originator.read();
        let copied = self.installer.read();
        assert_eq!(copied.current_revision().lsm, committed.current_lsm());
        for partition in 0..PARTITIONS {
            let offset = committed.next_offset(TOPIC, partition);
            assert!(offset.is_some(), "partition {partition} has an offset");
            assert_eq!(
                copied.next_offset(TOPIC, partition),
                offset,
                "partition {partition}"
            );
        }
    }

    async fn shut_down(self) {
        self.replica
            .transport
            .shutdown(test_teardown_ceiling())
            .await;
        self.owner.transport.shutdown(test_teardown_ceiling()).await;
    }
}

/// Waits until `copy` installed what it copied.
async fn copied(
    copy: JoinHandle<error_stack::Result<CheckpointRevision, StateReplicationError>>,
    reason: &str,
) {
    timeout(PATIENCE, copy)
        .await
        .expect(reason)
        .assured("nothing cancels the copy")
        .assured("the owner's offsets copy whole");
}

/// A full owner saves the offsets in the state store. Its replica still gets the complete
/// checkpoint while ordinary Data and the staging area on the owner remain occupied.
#[nervix_primitives::test]
async fn an_owner_at_data_and_out_of_staging_room_copies_its_stored_offsets() {
    let dir = tempfile::tempdir().assured("the owner has a database directory");
    let db = fjall::Database::builder(dir.path())
        .open()
        .assured("the owner opens its database");
    let offsets =
        CopiedOffsets::between(Runtime::with_staging_area(1, Some(db)), Runtime::new()).await;
    let filled = offsets.owner.fill_staging().await;
    let executor = offsets.owner.runtime.executor();
    let data = executor
        .try_reserve(
            DataKind::Source,
            executor.data_memory().available_bytes(DataKind::Source),
        )
        .assured("the fixture fills the owner's Data");
    copied(
        offsets.start_copy(),
        "the owner copies with full Data and staging",
    )
    .await;
    offsets.assert_copied();
    let stored = offsets
        .owner
        .runtime
        .inner
        .state_store
        .as_ref()
        .assured("the owner has a state store")
        .selected_copy(offsets.originator.read().placement())
        .assured("the store opens the checkpoint");
    assert!(
        stored.is_some(),
        "the full staging area sends the checkpoint through the store"
    );
    drop((stored, data, filled));
    offsets.shut_down().await;
}

/// The replica has no staging room for the copy, whose length it learns only from the head of the
/// owner's answer. It gives that answer back before it waits, so it holds no bulk stream while
/// waiting and another copy from the same owner goes on meanwhile. Once it has room it asks again,
/// and takes what the owner committed by then.
#[nervix_primitives::test]
async fn a_replica_without_staging_room_waits_without_its_owners_stream() {
    let offsets = CopiedOffsets::between(Runtime::new(), Runtime::with_staging_area(1, None)).await;
    let filled = offsets.replica.fill_staging().await;
    let waiting = offsets.start_copy();
    offsets.replica.until_waiting_for_staging().await;
    assert_eq!(
        *offsets.asked.borrow(),
        1,
        "the waiting copy asked its owner once before waiting for staging room"
    );
    assert_eq!(
        offsets.replica.transport.snapshot().leased_streams[PoolClass::Bulk.index()],
        0,
        "a copy that waits for staging room holds no stream to its owner"
    );

    let dispatcher = offsets
        .replica
        .runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("the replica's node reaches its peers");
    let other = dispatcher.request_stream(
        &offsets.owner.name,
        SyncKafkaOffsets {
            placement: offsets.installer.read().placement().to_remote(),
            after: None,
        },
    );
    let other = timeout(PATIENCE, other)
        .await
        .expect("a copy that waits for staging room leaves its place on the connection to others")
        .assured("the owner answers the other copy");
    assert!(
        other.content_length() > 0,
        "the owner has offsets to send to whoever asks"
    );
    drop(other);
    assert!(
        !waiting.is_finished(),
        "a copy waits for as long as nothing gives staging room back"
    );

    offsets.commit(0, 500);
    drop(filled);
    copied(waiting, "the copy goes on once staging room came back").await;
    offsets.assert_copied();
    assert_eq!(
        *offsets.asked.borrow(),
        3,
        "the waiting copy asked its owner once more, beside the other copy"
    );
    offsets.shut_down().await;
}
