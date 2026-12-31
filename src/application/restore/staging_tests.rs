//! The staging room a restore takes, through the stream a client sends it over.
//!
//! Layer: test harness.
//! - **Owns.** Restores sent to a node whose staging area is full, holds little more than their
//!   archive or could never hold it, and what each was answered, read and left behind.
//! - **Depends on.** The restore's stream service, the runtime's staging area and stored state, and the
//!   archives of the restore's memory tests.
//! - **Must not know.** How a restore converts state or which transport carries its stream.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::{convert::Infallible, time::Duration};

use arch_into::ArchInto as _;
use arrow_array::{
    RecordBatch,
    cast::AsArray as _,
    types::{Int64Type, TimestampNanosecondType},
};
use futures_util::{
    StreamExt as _,
    stream::{self, BoxStream},
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{Consensus, UserAuthentication, UserRecord};
use nervix_execution::Cancellation;
use nervix_models::{
    CommandExecutionReference, DomainStatus, EntityLabels, PasswordCredential, Restore,
    RestoreMode, RestoreState,
};
use nervix_primitives::{
    sync::{StdArc, oneshot, watch},
    task::JoinHandle,
    time::timeout,
};
use nervix_recovery::Discarded as _;

use super::{
    RestoreAnswer,
    archives::{RestoreStreamPart, StagingRefusal},
    memory_tests::{
        Keyspace, LARGE_KEYS, domain, installable_archive, key_schema, parts_of, request_of,
        restore, user,
    },
};
use crate::{
    application::{
        command_result::{CommandDisposition, CommandOrigin, CommandResponse},
        session_service::SessionServiceImpl,
        test_fixtures::{
            TestService, build_test_service_inner, expiring_execution_reference,
            test_execution_reference,
        },
    },
    runtime::{CapturedBranchStateKind, Runtime, SnapshotStaging},
    runtime_schema::RuntimeRecordBatch,
};

/// How long a test watches work that must not end while the staging room it needs is held. The
/// room is released only afterwards, so a loaded host can never fail the watch.
const HELD_BACK: Duration = Duration::from_millis(250);

/// How long a test waits for work nothing holds back any more.
const PROGRESS: Duration = Duration::from_secs(20);

const MIB: u64 = 1024 * 1024;

/// The smallest staging area, in MiB, that a restore of a small archive with state runs in: one block
/// for the archive and one to convert its state in.
const SMALLEST_AREA: u64 = 2;

/// One short key, so an archive of it takes a single block of a staging area.
const SMALL_KEY: Keyspace = Keyspace {
    groups: 1,
    keys_per_group: 1,
    text_bytes: 8,
};

/// A node that leads its cluster, keeps its state in a database of its own and stages in an area of
/// a chosen size.
struct RestoringNode {
    fixture: TestService,
    consensus: Consensus,
    runtime: Runtime,
    /// Holds the node database that restored state is stored in.
    _state: tempfile::TempDir,
}

/// One client's call under way: a restore sent to the node with its archive.
struct RestoreCall {
    answer: JoinHandle<Result<RestoreAnswer, Infallible>>,
    /// How many chunks of the archive the node has read.
    read: watch::Receiver<usize>,
}

/// One key of the archived deduplicator, and when it was seen.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SeenKey {
    transaction_id: String,
    amount: i64,
    seen_at: i64,
}

impl SeenKey {
    /// The keys of `batch`, whose columns are those of an archived key section.
    fn of_section(batch: &RecordBatch) -> Vec<Self> {
        let transaction_ids = batch.column(0).as_string::<i32>();
        let amounts = batch.column(1).as_primitive::<Int64Type>();
        let seen = batch.column(2).as_primitive::<TimestampNanosecondType>();
        let mut keys = Vec::new();
        for row in 0..batch.num_rows() {
            keys.push(Self {
                transaction_id: transaction_ids.value(row).to_owned(),
                amount: amounts.value(row),
                seen_at: seen.value(row),
            });
        }
        keys
    }

    /// Every key of `keyspace` as its archive holds it, in key order.
    fn archived(keyspace: Keyspace) -> Vec<Self> {
        let mut keys = Vec::new();
        for group in 0..keyspace.groups {
            keys.extend(Self::of_section(&keyspace.batch(group)));
        }
        keys.sort();
        keys
    }
}

impl RestoreCall {
    /// Watches that the node neither answers the call nor reads any of its archive.
    async fn assert_waits_unread(&mut self) {
        let answered = timeout(HELD_BACK, &mut self.answer).await;
        assert!(
            answered.is_err(),
            "a restore waits while the staging area has no room for it"
        );
        assert_eq!(
            *self.read.borrow(),
            0,
            "a restore reads none of its archive before it has room for it"
        );
    }

    /// What the node answers now that nothing holds the restore back.
    async fn answer(self) -> RestoreAnswer {
        let Ok(answer) = timeout(PROGRESS, self.answer)
            .await
            .expect("nothing holds the restore back any more")
            .assured("no test cancels a restore call");
        answer
    }

    /// The outcome of a restore whose archive the node took.
    async fn outcome(self) -> CommandResponse {
        match self.answer().await {
            RestoreAnswer::Outcome(response) => *response,
            RestoreAnswer::Refused(refusal) => panic!("the archive is refused: {refusal}"),
        }
    }

    /// Why the node did not take the restore's archive.
    async fn refusal(self) -> StagingRefusal {
        match self.answer().await {
            RestoreAnswer::Refused(refusal) => refusal,
            RestoreAnswer::Outcome(response) => {
                panic!("the archive is refused, but the restore ran: {response:?}")
            }
        }
    }
}

impl RestoringNode {
    async fn with_staging_area(mebibytes: u64) -> Self {
        let state = tempfile::tempdir().assured("the fixture's state directory opens");
        let database = fjall::Database::builder(state.path())
            .open()
            .assured("the fixture's node database opens");
        let runtime = Runtime::with_staging_area(mebibytes, Some(database));
        let (fixture, consensus) = build_test_service_inner(false, None, runtime.clone()).await;
        // A node keeps restored state only where a schedule assigns it to the node, and a node knows
        // itself among the assigned ones only once it has joined its cluster.
        let service = &fixture.service.inner;
        runtime.attach_remote_dispatcher(service.cluster.clone(), service.interconnect.clone());
        let name = user();
        if service.consensus.current_user(&name).await.is_none() {
            let password_credential = PasswordCredential::from_parts(1000, [1; 16], [1; 64])
                .assured("the fixture credential uses the password work floor");
            service
                .consensus
                .initialize_user_directory(UserRecord {
                    name,
                    password_credential,
                    labels: EntityLabels::default(),
                    status: nervix_models::UserAccessStatus::Enabled,
                })
                .await
                .assured("the fixture leader installs its user");
        }
        Self {
            fixture,
            consensus,
            runtime,
            _state: state,
        }
    }

    fn service(&self) -> &SessionServiceImpl {
        &self.fixture.service
    }

    fn staging(&self) -> &SnapshotStaging {
        self.runtime.snapshot_staging()
    }

    /// An archive of `keyspace` that this node's restores install.
    async fn archive(&self, keyspace: Keyspace) -> Vec<u8> {
        installable_archive(self.service(), keyspace).await
    }

    /// Sends `restore` with `archive` under a reference of its own, as a client does.
    fn send(&self, restore: Restore, archive: &[u8]) -> RestoreCall {
        let chunks = stream::iter(parts_of(archive)).boxed();
        self.send_as(test_execution_reference(), restore, archive, chunks)
    }

    fn authentication(&self) -> UserAuthentication {
        let consensus = &self.service().inner.consensus;
        let name = user();
        let input = consensus
            .authentication_input(Some(&name))
            .assured("the fixture installed the test user");
        let account_id = input
            .account_id()
            .assured("the fixture installed the test user account");
        let revision = input
            .revision()
            .assured("the fixture installed the test user");
        consensus
            .authenticate_current_credential(account_id, name, revision)
            .assured("the fixture credential is current")
    }

    /// Sends `restore` under `reference`, with `chunks` as the stream of its `archive`.
    fn send_as(
        &self,
        reference: CommandExecutionReference,
        restore: Restore,
        archive: &[u8],
        chunks: BoxStream<'static, Result<RestoreStreamPart, Infallible>>,
    ) -> RestoreCall {
        fn revoked() -> Infallible {
            unreachable!("test credentials are not revoked")
        }

        let (counter, read) = watch::channel(0);
        let chunks = chunks.inspect(move |_| counter.send_modify(|chunks| *chunks += 1));
        let service = self.service().clone();
        let authentication = self.authentication();
        let request = request_of(reference, restore, archive);
        let answer = nervix_primitives::task::spawn(async move {
            service
                .serve_restore_stream(&authentication, request, chunks, revoked)
                .await
        });
        RestoreCall { answer, read }
    }

    /// Whether the cluster has the archived domain.
    async fn has_the_domain(&self) -> bool {
        let domains = self.service().inner.consensus.current_domains().await;
        domains.contains_key(&domain())
    }

    /// Every key this node's store holds for the restored deduplicator, in key order.
    async fn stored_keys(&self) -> Vec<SeenKey> {
        let inner = &self.service().inner;
        let schedule = inner.consensus.current_schedule().await;
        let scheduled = schedule
            .domain(&domain())
            .assured("the restored domain is scheduled");
        let mut primaries = ahash::HashSet::default();
        primaries.extend(
            scheduled
                .placement
                .primary_units_on(inner.consensus.local_node_id()),
        );
        let captured = self
            .runtime
            .capture_backup_state_on_node(
                &domain(),
                false,
                DomainStatus::Stopped,
                &primaries,
                &Cancellation::cooperative(),
            )
            .assured("the node reads its stored state");
        let executor = self.runtime.executor();
        let schema = key_schema();
        let mut keys = Vec::new();
        for state in captured.branch_states {
            let CapturedBranchStateKind::StoredDeduplicator(checkpoint) = state.state else {
                panic!("the archive holds no other branch state");
            };
            let room = self
                .staging()
                .reserve(checkpoint.stored_bytes())
                .await
                .assured("the area holds the stored keyspace");
            let keyspace = checkpoint
                .open_keyspace(room, executor, &schema)
                .await
                .assured("the stored keyspace opens");
            for key in 0..keyspace.key_count() {
                let next = key.checked_add(1).assured("the test keyspace is small");
                let section = keyspace
                    .encode_group(executor, &schema, key..next)
                    .await
                    .assured("a stored key encodes");
                let section = RuntimeRecordBatch::decode_arrow_snapshot_section(
                    executor,
                    StdArc::clone(&schema),
                    section,
                )
                .await
                .assured("an encoded key decodes");
                keys.extend(SeenKey::of_section(section.batch()));
            }
        }
        keys.sort();
        keys
    }

    fn discard(self) {
        let path = self.fixture.path.clone();
        drop(self);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }
}

/// The restore of the archived domain that only plans.
fn dry_run() -> Restore {
    Restore {
        mode: RestoreMode::DryRun,
        ..restore()
    }
}

/// The restore of the archived domain without any of its state.
fn configuration_only() -> Restore {
    Restore {
        state: RestoreState::ConfigurationOnly,
        ..restore()
    }
}

/// A dry run that finds the staging area full waits before it reads a byte of its archive. It plans
/// the archive once room frees, and keeps none of the room.
#[nervix_primitives::test]
async fn a_dry_run_waits_for_staging_room_before_it_reads_its_archive() {
    let node = RestoringNode::with_staging_area(SMALLEST_AREA).await;
    let archive = node.archive(SMALL_KEY).await;
    let held = node.staging().filled();

    let mut call = node.send(dry_run(), &archive);
    call.assert_waits_unread().await;
    drop(held);
    let response = call.outcome().await;

    assert!(response.result.succeeded(), "{response:?}");
    let report = response
        .result
        .restore
        .assured("a dry run reports what it planned");
    assert_eq!(report.domains.len(), 1);
    assert!(
        !node.has_the_domain().await,
        "a dry run changes nothing in the cluster"
    );
    assert!(
        node.staging().can_promise(SMALLEST_AREA),
        "a dry run that ended keeps no room"
    );
    node.discard();
}

/// A restore that finds the staging area full waits before it reads a byte of its archive, and then
/// installs all of the archived state. Beside the archive the area has less than a fourth of the
/// room the deduplicator's checkpoint takes, so the restore writes the checkpoint in pieces.
#[nervix_primitives::test]
async fn a_restore_waits_for_staging_room_and_installs_state_larger_than_the_area_leaves() {
    let node = RestoringNode::with_staging_area(6).await;
    let archive = node.archive(LARGE_KEYS).await;
    let archive_bytes: u64 = archive.len().arch_into();
    assert!(
        archive_bytes > 4 * MIB && archive_bytes <= 5 * MIB,
        "one of the area's MiB is left beside an archive of more than four"
    );
    let held = node.staging().filled();

    let mut call = node.send(restore(), &archive);
    call.assert_waits_unread().await;
    assert!(
        !node.has_the_domain().await,
        "a restore that waits has changed nothing"
    );
    drop(held);
    let response = call.outcome().await;

    assert!(response.result.succeeded(), "{response:?}");
    assert_eq!(response.origin, CommandOrigin::Executed);
    assert!(
        response.result.diagnostics.is_empty(),
        "the restore skipped none of the state: {:?}",
        response.result.diagnostics
    );
    assert!(
        node.staging().can_promise(6),
        "a restore that ended keeps no room"
    );
    assert!(
        node.stored_keys().await == SeenKey::archived(LARGE_KEYS),
        "the node stores exactly the archived keys"
    );
    node.discard();
}

/// A client that goes away while its restore waits takes the restore's place in the line with it.
#[nervix_primitives::test]
async fn a_restore_whose_caller_goes_away_takes_no_room() {
    let node = RestoringNode::with_staging_area(SMALLEST_AREA).await;
    let archive = node.archive(SMALL_KEY).await;
    let held = node.staging().filled();

    let mut call = node.send(restore(), &archive);
    call.assert_waits_unread().await;
    call.answer.abort();
    let ended = timeout(PROGRESS, &mut call.answer)
        .await
        .expect("a cancelled call ends");
    assert!(ended.is_err(), "the call had no room to end otherwise");
    drop(held);

    assert!(
        node.staging().can_promise(SMALLEST_AREA),
        "nobody waits for the room any more"
    );
    assert_eq!(*call.read.borrow(), 0);
    assert!(!node.has_the_domain().await);
    node.discard();
}

/// No node admits a restore whose retry validity ended, so it stops waiting for room then, and says
/// what it waited for.
#[nervix_primitives::test]
async fn a_restore_stops_waiting_for_staging_room_when_its_retry_validity_ends() {
    let node = RestoringNode::with_staging_area(SMALLEST_AREA).await;
    let archive = node.archive(SMALL_KEY).await;
    let held = node.staging().filled();
    let validity = node.service().command_execution_policy().retry_validity();
    let reference = expiring_execution_reference(validity, HELD_BACK);

    let chunks = stream::iter(parts_of(&archive)).boxed();
    let call = node.send_as(reference, restore(), &archive, chunks);
    let read = call.read.clone();
    let refusal = call.refusal().await;

    assert_eq!(
        refusal,
        StagingRefusal::NoRoomInTime {
            declared: archive.len().arch_into()
        }
    );
    assert_eq!(*read.borrow(), 0);
    drop(held);
    assert!(
        node.staging().can_promise(SMALLEST_AREA),
        "a restore that ended has no claim to the room any more"
    );
    node.discard();
}

/// A restore belongs to the node that leads the cluster, so one that waits on a node that stops
/// leading is sent on instead of held.
#[nervix_primitives::test]
async fn a_restore_stops_waiting_for_staging_room_when_its_node_stops_leading() {
    let node = RestoringNode::with_staging_area(SMALLEST_AREA).await;
    let archive = node.archive(SMALL_KEY).await;
    let held = node.staging().filled();

    let mut call = node.send(restore(), &archive);
    call.assert_waits_unread().await;
    node.consensus.shutdown().await;
    let read = call.read.clone();
    let response = call.outcome().await;

    assert!(
        matches!(
            response.result.disposition,
            CommandDisposition::NotLeader(_)
        ),
        "{response:?}"
    );
    assert_eq!(*read.borrow(), 0);
    drop(held);
    assert!(node.staging().can_promise(SMALLEST_AREA));
    node.discard();
}

/// An archive the area could never hold is refused at once, before any of it is read.
#[nervix_primitives::test]
async fn an_archive_larger_than_the_staging_area_is_refused_unread() {
    let node = RestoringNode::with_staging_area(4).await;
    let archive = node.archive(LARGE_KEYS).await;

    let call = node.send(restore(), &archive);
    let read = call.read.clone();
    let refusal = call.refusal().await;

    assert_eq!(
        refusal,
        StagingRefusal::TooLarge {
            declared: archive.len().arch_into(),
            limit: 4 * MIB
        }
    );
    assert_eq!(*read.borrow(), 0);
    assert!(node.staging().can_promise(4));
    node.discard();
}

/// An archive that fills the whole area leaves no room to convert its state in. A restore of that
/// state is refused before it changes anything, while a restore of the configuration alone needs no
/// such room and completes.
#[nervix_primitives::test]
async fn an_archive_that_leaves_no_room_for_its_state_is_refused_before_anything_changes() {
    let node = RestoringNode::with_staging_area(5).await;
    let archive = node.archive(LARGE_KEYS).await;

    let refused = node.send(restore(), &archive).outcome().await;

    assert_eq!(refused.result.disposition, CommandDisposition::Failed);
    assert!(
        refused.result.message.contains(&format!(
            "the archive's {} bytes fill the leader's staging area of {} bytes, which leaves no \
             room to convert the state it holds",
            archive.len(),
            5 * MIB
        )),
        "{}",
        refused.result.message
    );
    assert!(
        !node.has_the_domain().await,
        "a refused restore changes nothing"
    );
    assert!(node.staging().can_promise(5));

    let restored = node.send(configuration_only(), &archive).outcome().await;

    assert!(restored.result.succeeded(), "{restored:?}");
    assert!(node.has_the_domain().await);
    node.discard();
}

/// A client whose call was cut sends its restore again while the node still reads the archive of the
/// first call. The repetition finds the area full, waits for its turn without reading, and is then
/// answered with the outcome of the restore, which ran once.
#[nervix_primitives::test]
async fn a_repeated_restore_waits_for_the_one_before_it_and_returns_its_outcome() {
    let node = RestoringNode::with_staging_area(SMALLEST_AREA).await;
    let archive = node.archive(SMALL_KEY).await;
    let other =
        node.staging().stage(1).await.assured(
            "the empty area has room for a file beside the one archive it is left room for",
        );
    let reference = test_execution_reference();
    let (released, release) = oneshot::channel::<()>();
    let mut parts = parts_of(&archive).into_iter();
    let first_chunk = parts.next().assured("the archive has a chunk");
    let rest = stream::once(async move {
        release
            .await
            .assured("the test releases the stream before it ends");
        stream::iter(parts)
    });
    let held_up = stream::iter([first_chunk]).chain(rest.flatten()).boxed();

    let mut first = node.send_as(reference.clone(), configuration_only(), &archive, held_up);
    timeout(PROGRESS, first.read.wait_for(|chunks| *chunks > 0))
        .await
        .expect("the first call has the room and reads its archive")
        .assured("the first call still holds its stream");
    let chunks = stream::iter(parts_of(&archive)).boxed();
    let mut second = node.send_as(reference, configuration_only(), &archive, chunks);
    second.assert_waits_unread().await;

    released.send(()).assured("the first call still reads");
    let executed = first.outcome().await;
    let read = second.read.clone();
    let recovered = second.outcome().await;

    assert!(executed.result.succeeded(), "{executed:?}");
    assert_eq!(executed.origin, CommandOrigin::Executed);
    assert_eq!(recovered.origin, CommandOrigin::Recovered);
    assert_eq!(recovered.result.disposition, executed.result.disposition);
    assert_eq!(recovered.result.message, executed.result.message);
    assert_eq!(
        *read.borrow(),
        0,
        "the outcome is recorded, so the repeated archive is not needed"
    );
    drop(other);
    assert!(node.staging().can_promise(SMALLEST_AREA));
    node.discard();
}
