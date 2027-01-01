//! Ordered durable Raft storage and atomic publication of immutable state revisions.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Log/vote persistence, semantic record batches, recovery and observer publication.
//! - **Depends on.** The bounded executor, Fjall, and the replicated vocabulary.
//! - **Must not know.** Network transport, graph execution or application lifecycle policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    collections::BTreeSet,
    fmt, io,
    ops::{Bound, RangeBounds},
};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use fjall::{
    Database, Keyspace, KeyspaceCreateOptions, PersistMode, Readable as _,
    Snapshot as FjallSnapshot,
};
use futures_util::{FutureExt as _, Stream, StreamExt as _, stream};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Charge, DataKind, Executor, MemoryClass, OrderedConsensusIo, Reservation};
use nervix_models::{
    LocalDatabaseFailures, LocalDatabaseFault, LocalDatabaseOperation, LocalDatabaseStore,
};
use nervix_primitives::sync::{
    Arc, OwnedSemaphorePermit, Semaphore, StdArc,
    atomic::{AtomicBool, Ordering},
    blocking::{Mutex, RwLock},
    watch,
};
use openraft::{
    Snapshot, SnapshotMeta, StoredMembership,
    entry::{EntryPayload, RaftPayload},
    errors::LeaderChanged,
    storage::{
        ApplyResponder, EntryResponder, IOFlushed, LeaderBoundedStreamError,
        LeaderBoundedStreamResult, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
        RaftStateMachine,
    },
    type_config::alias::{EntryOf, LeaderIdOf},
};
use rkyv::{Archive, Deserialize, Serialize};
use thiserror::Error;

mod snapshot_threshold;

pub(crate) use snapshot_threshold::SnapshotThreshold;

#[cfg(test)]
use crate::apply_consensus_command;
use crate::{
    AppliedConsensusCommand, AppliedEntryContext, ConsensusCommand, ConsensusResponse, LogIdOf,
    SnapshotOf, StateMachineChanges, StateMachineData, StoredMembershipOf, TypeConfig, VoteOf,
    application_hold::ApplicationHold,
    apply_consensus_command_at,
    durable_batch::{DurableBatch, StorageFailure},
    local_database::{self, LocalDatabaseResultExt as _},
    raft_record::{EntryRecord, LogIdRecord, StoredMembershipRecord, VoteRecord},
    read_key,
    records::{Records, ResourceRecords},
    replication::append_batch_target_bytes,
    schedule_records::ScheduleRecords,
    snapshot::{
        KEY_MANIFEST, SealedSnapshot, SectionWriter, SnapshotGenerations, SnapshotManifest,
        SnapshotManifestRecord, SnapshotRetention, SnapshotSection, generation_prefix,
        section_generation, section_key,
    },
    storage_decode,
    storage_fault::{StorageBoundary, StorageFault},
};

mod log_size;
pub(crate) use log_size::RetainedLogSize;

/// Commits `batch` to `db`, mostly to `store`. A genuine failure of the database, its write or the
/// sync the commit carries, stops the node as the commit reports it.
fn commit_reported(
    db: &Database,
    failures: &LocalDatabaseFailures,
    store: LocalDatabaseStore,
    batch: DurableBatch<'_>,
) -> io::Result<()> {
    let committed = batch.commit(db);
    #[cfg(any(test, feature = "testing"))]
    let committed = match committed {
        // The batch is stored before the test fails it, as a commit that fails its sync may be.
        Ok(()) if failures.injects(store, LocalDatabaseOperation::Write) => Err(io::Error::other(
            StorageFailure::Write(local_database::injected()),
        )),
        committed => committed,
    };
    committed.inspect_err(|error| local_database::stop_on_commit_failure(error, failures, store))
}

/// Consensus storage as opening it found the database, before anything it holds is published.
struct OpenedStore {
    store: FjallStore,
    /// The generation whose records still have to replace the state machine, left by an install
    /// the node was part-way through when it stopped.
    installing: Option<u64>,
}

/// One consistent state-machine view while it is sealed into independently admitted sections.
struct GenerationSeal {
    source: FjallSnapshot,
    metadata: StateMetadata,
    start: Bound<Vec<u8>>,
    section_count: u32,
    total_bytes: u64,
    log_bytes_at_open: u64,
    complete: bool,
}

/// The progress one section write made through its generation's consistent state-machine view.
struct SectionWrite {
    continuation: Option<Bound<Vec<u8>>>,
    encoded_bytes: u64,
}

const KEY_METADATA: &[u8] = b"metadata";
const KEY_INSTALLING: &[u8] = b"installing";
const KEY_VOTE: &[u8] = b"vote";
const KEY_COMMITTED: &[u8] = b"committed";
const KEY_LAST_PURGED: &[u8] = b"last_purged";

/// Names one keyspace of the consensus database: `raft_`, the stored-shape marker, then the
/// keyspace's role.
///
/// The marker identifies the shape of everything consensus stores, and opening refuses a keyspace
/// under any other marker, so a database written in another shape fails to open instead of being
/// read as the current one. The marker is 16 lowercase hexadecimal digits, a random 64-bit value,
/// so the names keep their length however many stored-shape changes follow. A change to a stored
/// consensus shape replaces it with a fresh random value, never an earlier one, and a merge where
/// both sides replaced it takes another fresh value, never either side's. The Consensus Storage
/// And Replication chapter states the convention.
macro_rules! consensus_keyspace_name {
    ($role:literal) => {
        concat!("raft_", "e7b2d419f083a5c6", "_", $role)
    };
}

/// The store a failure of the log keyspace or of the vote and log positions beside it names.
const LOG: LocalDatabaseStore = LocalDatabaseStore::ConsensusLog;
/// The store a failure of the state-machine keyspace names.
const STATE_MACHINE: LocalDatabaseStore = LocalDatabaseStore::ConsensusStateMachine;
/// The store a failure of the snapshot keyspace names.
const SNAPSHOTS: LocalDatabaseStore = LocalDatabaseStore::ConsensusSnapshot;

const KEYSPACE_LOGS: &str = consensus_keyspace_name!("logs");
const KEYSPACE_META: &str = consensus_keyspace_name!("meta");
const KEYSPACE_STATE_MACHINE: &str = consensus_keyspace_name!("state");
const KEYSPACE_SNAPSHOT: &str = consensus_keyspace_name!("snapshots");
const KEY_CLUSTER_IDENTITY: &[u8] = b"K";
const KEY_LICENSING: &[u8] = b"L";
const KEY_CONTINUATION_SECRET: &[u8] = b"S";

/// The budget one storage operation is charged against. Storage writes votes and metadata as
/// management work, log entries and normalized state as commands, and snapshot sections as bulk
/// transfers; it never holds relay or credential memory. A read of stored log entries is commands
/// work too: the database hands each stored entry out whole, even to a read that needs only the
/// entry's key, its length or its log id, so the read holds the whole entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StorageCharge {
    Management,
    Commands,
    Snapshot,
}

impl StorageCharge {
    fn charge(self) -> Charge {
        match self {
            Self::Management => MemoryClass::Management.into(),
            Self::Commands => MemoryClass::Commands.into(),
            Self::Snapshot => DataKind::Quiesce.into(),
        }
    }

    /// The working memory one operation of this kind reserves. A management operation reserves
    /// the working set the executor validated its management budget against.
    fn working_bytes(self, executor: &Executor) -> io::Result<u64> {
        let bytes = match self {
            Self::Management => executor.limits().management_storage_working_bytes(),
            Self::Snapshot => executor.limits().snapshot_section_working_bytes(),
            Self::Commands => executor.limits().command_state_storage_working_bytes(),
        };
        let Some(bytes) = bytes else {
            return Err(io::Error::other(StorageFailure::Capacity));
        };
        Ok(bytes)
    }
}

/// How the store admits the working memory of its operations.
///
/// Every operation charged to the Commands class reserves the command state storage working set,
/// which is most of the class: the default class holds one 16 MiB working set in its 24 MiB. A
/// working set that asked the class for room it cannot have yet would take a place in the class's
/// queue, and a place takes every byte the class releases until it is satisfied. The rest of the
/// class would then wait behind room that only this store's own earlier working set can release: a
/// source's control call would be refused, and a replication frame or a follower's answer would
/// wait for storage. Commands working sets therefore take one of the store's turns before they ask
/// the class, and the store has as many turns as the class holds working sets with room left
/// beside them. A working set that waits for a turn holds no place in the class's queue.
/// Snapshot working sets use an independent turn. A waiting section takes its turn before it
/// reserves against the node's total as Quiesce work.
struct WorkingSetAdmission {
    /// Shared with each turn a working set takes, because a log chunk keeps its turn beyond the
    /// read that took it.
    commands_turns: StdArc<Semaphore>,
    /// The ordered storage worker handles one snapshot section at a time. Waiters for its
    /// next section wait here before reserving the section's memory.
    snapshot_turn: StdArc<Semaphore>,
}

impl WorkingSetAdmission {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the ordered storage worker handles exactly one snapshot section at a time"
        )
    )]
    const SNAPSHOT_TURNS: usize = 1;

    fn new(executor: &Executor) -> io::Result<Self> {
        Ok(Self {
            commands_turns: Self::turns(executor, StorageCharge::Commands)?,
            snapshot_turn: StdArc::new(Semaphore::new(Self::SNAPSHOT_TURNS)),
        })
    }

    fn turns(executor: &Executor, charge: StorageCharge) -> io::Result<StdArc<Semaphore>> {
        let capacity = executor.budget_capacity(charge.charge());
        let working_set = charge.working_bytes(executor)?;
        let beside_working_sets = capacity
            .checked_sub(1)
            .assured("the executor refuses to build an empty memory class");
        // A working set that fills the class, or one that charges nothing, still has one turn.
        let turns = match beside_working_sets.checked_div(working_set) {
            Some(0) | None => 1,
            Some(turns) => turns,
        };
        let turns: u32 = turns.try_into().assured(
            "the turns are at most the class capacity, which the executor counts in u32 permits",
        );
        Ok(StdArc::new(Semaphore::new(turns.arch_into())))
    }

    /// Admit one operation's working memory. Commands and Bulk working sets take independent
    /// class-specific turns before asking for their memory.
    async fn admit(&self, executor: &Executor, charge: StorageCharge) -> io::Result<WorkingSet> {
        let bytes = charge.working_bytes(executor)?;
        let turns = match charge {
            StorageCharge::Commands => Some(&self.commands_turns),
            StorageCharge::Snapshot => Some(&self.snapshot_turn),
            StorageCharge::Management => None,
        };
        let turn = match turns {
            Some(turns) => Some(
                StdArc::clone(turns)
                    .acquire_owned()
                    .await
                    .assured("the store never closes its working-set turns"),
            ),
            None => None,
        };
        let reservation = executor
            .reserve(charge.charge(), bytes)
            .await
            .map_err(io::Error::other)?;
        Ok(WorkingSet { reservation, turn })
    }
}

/// One operation's admitted working memory, with its Commands or Bulk turn.
///
/// The fields drop in declaration order: the bytes return to their class before the turn passes, so
/// the next working set never waits in the class's queue for bytes this one still holds.
struct WorkingSet {
    reservation: Reservation,
    turn: Option<OwnedSemaphorePermit>,
}

const KEYSPACE_NAMES: [&str; 4] = [
    KEYSPACE_LOGS,
    KEYSPACE_META,
    KEYSPACE_STATE_MACHINE,
    KEYSPACE_SNAPSHOT,
];

/// The longest keyspace name fjall accepts.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "fjall's Database::keyspace accepts only a non-empty keyspace name whose length \
                  in bytes fits a u8, and panics on any other name"
    )
)]
const KEYSPACE_NAME_MAX_BYTES: usize = (1_usize << u8::BITS) - 1;

/// Whether fjall accepts `name` as a keyspace name: it must be non-empty and at most
/// [`KEYSPACE_NAME_MAX_BYTES`] long. fjall also documents a set of characters a name may use
/// (alphanumerics, `_`, `-`, `.`, `#` and `$`), which it does not check.
const fn fjall_accepts_keyspace_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= KEYSPACE_NAME_MAX_BYTES
}

// Every keyspace name is checked when the crate compiles, so a name fjall would refuse fails the
// build instead of panicking when the database opens.
const _: () = {
    let mut index = 0;
    while index < KEYSPACE_NAMES.len() {
        assert!(
            fjall_accepts_keyspace_name(KEYSPACE_NAMES[index]),
            "every consensus keyspace name must be non-empty and at most 255 bytes long, the \
             keyspace name limit fjall's Database::keyspace enforces with a panic"
        );
        index += 1;
    }
};

/// The options a keyspace of this store is created with. The engine records them on creation
/// and reuses the recorded memtable size on every later open.
fn keyspace_options() -> KeyspaceCreateOptions {
    KeyspaceCreateOptions::default().max_memtable_size(nervix_models::KEYSPACE_MEMTABLE_BYTES)
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
#[repr(u8)]
enum StateEncoding {
    ClusterState = 135,
}

#[derive(Debug)]
struct StateMetadata {
    encoding: StateEncoding,
    cluster_identity: Option<uuid::Uuid>,
    last_applied_log_id: Option<LogIdOf>,
    last_membership: Arc<StoredMembershipOf>,
    runtime_revision: u64,
    placement_generation: u64,
    parameters: Option<nervix_models::ClusterParameterRecord>,
    password_work: Option<nervix_models::PasswordCost>,
    user_directory_bootstrap: nervix_models::UserDirectoryBootstrap,
    next_user_account_id: nervix_models::UserAccountId,
    command_retry_fence: Option<nervix_models::Timestamp>,
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct StateMetadataRecord {
    encoding: StateEncoding,
    cluster_identity: Option<[u8; 16]>,
    last_applied_log_id: Option<LogIdRecord>,
    last_membership: StoredMembershipRecord,
    runtime_revision: u64,
    placement_generation: u64,
    parameters: Option<nervix_models::ClusterParameterRecord>,
    password_work: Option<nervix_models::PasswordCost>,
    user_directory_bootstrap: nervix_models::UserDirectoryBootstrap,
    next_user_account_id: nervix_models::UserAccountId,
    command_retry_fence: Option<nervix_models::Timestamp>,
}

impl From<&StateMetadata> for StateMetadataRecord {
    fn from(value: &StateMetadata) -> Self {
        Self {
            encoding: value.encoding.clone(),
            cluster_identity: value.cluster_identity.map(uuid::Uuid::into_bytes),
            last_applied_log_id: value.last_applied_log_id.clone().map(Into::into),
            last_membership: StoredMembershipRecord::from(value.last_membership.as_ref()),
            runtime_revision: value.runtime_revision,
            placement_generation: value.placement_generation,
            parameters: value.parameters,
            password_work: value.password_work,
            user_directory_bootstrap: value.user_directory_bootstrap,
            next_user_account_id: value.next_user_account_id,
            command_retry_fence: value.command_retry_fence,
        }
    }
}

impl TryFrom<StateMetadataRecord> for StateMetadata {
    type Error = io::Error;

    fn try_from(value: StateMetadataRecord) -> Result<Self, Self::Error> {
        Ok(Self {
            encoding: value.encoding,
            cluster_identity: value.cluster_identity.map(uuid::Uuid::from_bytes),
            last_applied_log_id: value.last_applied_log_id.map(Into::into),
            last_membership: Arc::new(
                StoredMembershipOf::try_from(value.last_membership)
                    .change_context(StorageFailure::InvalidState)
                    .map_err(crate::durable_batch::storage_report_io)?,
            ),
            runtime_revision: value.runtime_revision,
            placement_generation: value.placement_generation,
            parameters: value.parameters,
            password_work: value.password_work,
            user_directory_bootstrap: value.user_directory_bootstrap,
            next_user_account_id: value.next_user_account_id,
            command_retry_fence: value.command_retry_fence,
        })
    }
}

impl From<&StateMachineData> for StateMetadata {
    fn from(state: &StateMachineData) -> Self {
        Self {
            encoding: StateEncoding::ClusterState,
            cluster_identity: state
                .cluster_identity
                .as_ref()
                .map(|identity| identity.cluster_uid()),
            last_applied_log_id: state.last_applied_log_id.clone(),
            last_membership: state.last_membership.clone(),
            runtime_revision: state.runtime_revision,
            placement_generation: state.placement_generation,
            parameters: state.parameters,
            password_work: state.password_work,
            user_directory_bootstrap: state.user_directory_bootstrap,
            next_user_account_id: state.next_user_account_id,
            command_retry_fence: state.command_executions.retry_fence(),
        }
    }
}

impl StateMetadata {
    fn read(sm: &Keyspace, failures: &LocalDatabaseFailures) -> io::Result<Option<Self>> {
        let Some(bytes) = sm
            .get(KEY_METADATA)
            .stop_on_failure(failures, STATE_MACHINE, LocalDatabaseOperation::Read)
            .map_err(io::Error::other)?
        else {
            return Ok(None);
        };
        let record: StateMetadataRecord = storage_decode(bytes.as_ref())
            .map_err(|error| io::Error::other(StorageFailure::StateMetadata(error)))?;
        record.try_into().map(Some)
    }

    fn read_from(
        snapshot: &FjallSnapshot,
        sm: &Keyspace,
        failures: &LocalDatabaseFailures,
    ) -> io::Result<Option<Self>> {
        let Some(bytes) = snapshot
            .get(sm, KEY_METADATA)
            .stop_on_failure(failures, STATE_MACHINE, LocalDatabaseOperation::Read)
            .map_err(io::Error::other)?
        else {
            return Ok(None);
        };
        let record: StateMetadataRecord = storage_decode(bytes.as_ref())
            .map_err(|error| io::Error::other(StorageFailure::StateMetadata(error)))?;
        record.try_into().map(Some)
    }
}

fn load_cluster_licensing(
    sm: &Keyspace,
    failures: &LocalDatabaseFailures,
    expected_identity: Option<uuid::Uuid>,
) -> io::Result<(
    Option<crate::ClusterIdentityRecord>,
    Option<crate::LicensingRecord>,
)> {
    let identity: Option<crate::ClusterIdentityRecord> =
        read_key(sm, failures, STATE_MACHINE, KEY_CLUSTER_IDENTITY)?;
    let licensing: Option<crate::LicensingRecord> =
        read_key(sm, failures, STATE_MACHINE, KEY_LICENSING)?;
    if identity
        .as_ref()
        .map(crate::ClusterIdentityRecord::cluster_uid)
        != expected_identity
    {
        return Err(io::Error::other(StorageFailure::InvalidState));
    }
    match (&identity, &licensing) {
        (Some(identity), Some(record)) => record.validate(&identity.public()).map_err(|error| {
            crate::durable_batch::storage_report_io(
                error.change_context(StorageFailure::InvalidState),
            )
        })?,
        (None, None) => {}
        _ => return Err(io::Error::other(StorageFailure::InvalidState)),
    }
    Ok((identity, licensing))
}

fn load_users(
    sm: &Keyspace,
    failures: &LocalDatabaseFailures,
    user_directory_bootstrap: nervix_models::UserDirectoryBootstrap,
    next_user_account_id: nervix_models::UserAccountId,
) -> io::Result<(
    Records<nervix_models::UserName, crate::CommittedUser>,
    std::collections::BTreeMap<nervix_models::UserAccountId, nervix_models::UserName>,
)> {
    let users: Records<nervix_models::UserName, crate::CommittedUser> =
        Records::load(b'u', sm, failures)?;
    let mut user_accounts = std::collections::BTreeMap::new();
    for (name, committed) in users.iter() {
        if committed.account_id >= next_user_account_id
            || user_accounts
                .insert(committed.account_id, name.clone())
                .is_some()
        {
            return Err(io::Error::other(StorageFailure::InvalidState));
        }
    }
    if !user_accounts.is_empty()
        && user_directory_bootstrap != nervix_models::UserDirectoryBootstrap::Initialized
    {
        return Err(io::Error::other(StorageFailure::InvalidState));
    }
    Ok((users, user_accounts))
}

impl StateMachineData {
    fn load(
        sm: &Keyspace,
        failures: &LocalDatabaseFailures,
        metadata: StateMetadata,
        licensing_environment: Arc<crate::LicensingEnvironment>,
    ) -> io::Result<Self> {
        let StateMetadata {
            encoding: StateEncoding::ClusterState,
            cluster_identity: expected_identity,
            last_applied_log_id,
            last_membership,
            runtime_revision,
            placement_generation,
            parameters,
            password_work,
            user_directory_bootstrap,
            next_user_account_id,
            command_retry_fence,
        } = metadata;
        let (identity, licensing) = load_cluster_licensing(sm, failures, expected_identity)?;
        let licensing_verification = match (&identity, &licensing) {
            (Some(identity), Some(record)) => {
                record.verify(&identity.public(), &licensing_environment)
            }
            _ => None,
        };
        let continuation_secret: Option<crate::continuation_secret::ContinuationSecretRecord> =
            read_key(sm, failures, STATE_MACHINE, KEY_CONTINUATION_SECRET)?;
        let (users, user_accounts) =
            load_users(sm, failures, user_directory_bootstrap, next_user_account_id)?;
        let state = Self {
            cluster_identity: identity.map(Arc::new),
            continuation_secret: continuation_secret.map(Arc::new),
            licensing: licensing.map(Arc::new),
            licensing_environment,
            licensing_verification,
            last_applied_log_id,
            last_membership,
            runtime_revision,
            placement_generation,
            parameters,
            password_work,
            user_directory_bootstrap,
            next_user_account_id,
            schedule: ScheduleRecords::load(sm, failures)?,
            domains: Records::load(b'd', sm, failures)?,
            domain_clock_authorities: Records::load(b'a', sm, failures)?,
            users,
            user_accounts,
            resources: ResourceRecords {
                catalog: Records::load(b'c', sm, failures)?,
                versions: Records::load(b'v', sm, failures)?,
                replicas: Records::load(b'r', sm, failures)?,
                uploads: Records::load(b'o', sm, failures)?,
            },
            cordoned_node_ids: Records::load(b'n', sm, failures)?,
            node_admission_fences: Records::load(b'f', sm, failures)?,
            node_records: Records::load(b'C', sm, failures)?,
            node_losses: Records::load(b'g', sm, failures)?,
            run_admission_requests: Records::load(b'A', sm, failures)?,
            run_admission_decisions: Records::load(b'D', sm, failures)?,
            domain_mutations: Records::load(b'x', sm, failures)?,
            domain_restore_installations: Records::load(b'I', sm, failures)?,
            transactions: crate::transaction_records::TransactionRecords::load(sm, failures)?,
            transaction_commit_plans: crate::transaction_plan::TransactionCommitPlanRecords::load(
                sm, failures,
            )?,
            transaction_reports: crate::transaction_report::TransactionReportRecords::load(
                sm, failures,
            )?,
            command_executions: crate::command_execution::CommandExecutionRecords::load(
                sm,
                failures,
                command_retry_fence,
            )?,
        };
        state.check_recovered(sm, failures)?;
        Ok(state)
    }

    fn check_recovered(&self, sm: &Keyspace, failures: &LocalDatabaseFailures) -> io::Result<()> {
        self.resources.check_recovered()?;
        self.schedule.check_recovered()?;
        self.check_recovered_entity_labels()?;
        self.check_recovered_node_losses()?;
        self.check_recovered_run_admissions()?;
        self.check_recovered_password_work()?;
        // Every family above read only the keys under its own tag, so a record under any other
        // key would otherwise be left in place unread. The metadata record is the one other key.
        let stored = sm
            .len()
            .stop_on_failure(failures, STATE_MACHINE, LocalDatabaseOperation::Iterate)
            .map_err(io::Error::other)?;
        let Some(recovered) = self.stored_records() else {
            return Err(io::Error::other(StorageFailure::InvalidState));
        };
        if recovered.checked_add(1) != Some(stored) {
            return Err(io::Error::other(StorageFailure::InvalidState));
        }
        Ok(())
    }

    /// Checks every recovered label map under the recovered record's committed policy.
    fn check_recovered_entity_labels(&self) -> io::Result<()> {
        let Some(parameters) = self.parameters.as_ref() else {
            if !self.schedule.is_empty()
                || self.entity_label_sets().any(|labels| !labels.is_empty())
            {
                return Err(io::Error::other(StorageFailure::InvalidState));
            }
            return Ok(());
        };
        let limits = nervix_models::EntityLabelLimits::from(&parameters.values);
        for labels in self.entity_label_sets() {
            labels
                .validate(&limits)
                .map_err(crate::durable_batch::storage_report_io)?;
        }
        Ok(())
    }

    /// Checks that every recovered verdict is about the run its node's recovered record names.
    fn check_recovered_node_losses(&self) -> io::Result<()> {
        for (node, loss) in self.node_losses.iter() {
            let recorded = self
                .node_records
                .get(node)
                .map(|committed| committed.record.identity().incarnation());
            if recorded != Some(loss.incarnation) {
                return Err(io::Error::other(StorageFailure::InvalidState));
            }
        }
        Ok(())
    }

    /// Checks that every recovered run-admission request and decision matches its node's
    /// recovered record and satisfies log-index and loss invariants.
    fn check_recovered_run_admissions(&self) -> io::Result<()> {
        for (node, request) in self.run_admission_requests.iter() {
            let Some(recorded) = self.node_records.get(node) else {
                return Err(io::Error::other(StorageFailure::InvalidState));
            };
            if recorded.record.identity() != &request.admission.run {
                return Err(io::Error::other(StorageFailure::InvalidState));
            }
        }
        for (node, decision) in self.run_admission_decisions.iter() {
            let Some(recorded) = self.node_records.get(node) else {
                return Err(io::Error::other(StorageFailure::InvalidState));
            };
            if recorded.record.identity() != &decision.admission.run {
                return Err(io::Error::other(StorageFailure::InvalidState));
            }
            if self.node_losses.contains_key(node) {
                return Err(io::Error::other(StorageFailure::InvalidState));
            }
            if nervix_models::validate_run_admission_boundaries(
                decision.admission.run.incarnation(),
                decision.admission.generation,
                decision.basis.request_log_index,
                decision.admission.run.incarnation(),
                decision.admission.generation,
                decision.basis,
            )
            .is_err()
            {
                return Err(io::Error::other(StorageFailure::InvalidState));
            }
        }
        Ok(())
    }

    /// Checks that the recovered password work covers what the recovered cluster parameters require
    /// and what every recovered user's credential took.
    fn check_recovered_password_work(&self) -> io::Result<()> {
        if let Some(parameters) = self.parameters {
            let required =
                nervix_models::PasswordCost::try_from(parameters.values.password_iterations())
                    .map_err(|error| io::Error::other(error.into_error()))?;
            if self
                .password_work
                .is_none_or(|work| work.get() < required.get())
            {
                return Err(io::Error::other(StorageFailure::InvalidState));
            }
        }
        for (_, user) in self.users.iter() {
            if self
                .password_work
                .is_none_or(|work| work.get() < user.record.password_credential.cost().get())
                || user.credential_revision.revision() > self.credential_revision().revision()
                || user.credential_change.as_ref().is_some_and(|change| {
                    change.replaced.revision() >= user.credential_revision.revision()
                })
            {
                return Err(io::Error::other(StorageFailure::InvalidState));
            }
        }
        Ok(())
    }

    /// How many keyed records this revision stores, besides its metadata.
    fn stored_records(&self) -> Option<usize> {
        let families = [
            usize::from(self.cluster_identity.is_some()),
            usize::from(self.continuation_secret.is_some()),
            usize::from(self.licensing.is_some()),
            self.schedule.stored_records()?,
            self.domains.len(),
            self.domain_clock_authorities.len(),
            self.users.len(),
            self.resources.stored_records()?,
            self.cordoned_node_ids.len(),
            self.node_admission_fences.len(),
            self.node_records.len(),
            self.node_losses.len(),
            self.run_admission_requests.len(),
            self.run_admission_decisions.len(),
            self.domain_mutations.len(),
            self.domain_restore_installations.len(),
            self.transactions.len(),
            self.transaction_commit_plans.stored_records()?,
            self.transaction_reports.stored_records()?,
            self.command_executions.stored_records(),
        ];
        let mut records = 0_usize;
        for family in families {
            records = records.checked_add(family)?;
        }
        Some(records)
    }

    /// Apply one committed entry: its log position, the membership it carries and its command.
    fn apply_entry(&mut self, entry: &EntryOf<TypeConfig>) -> AppliedConsensusCommand {
        self.last_applied_log_id = Some(entry.log_id.clone());
        let membership_changed = if let Some(membership) = entry.get_membership() {
            self.last_membership = Arc::new(StoredMembership::new(
                Some(entry.log_id.clone()),
                membership,
            ));
            true
        } else {
            false
        };
        if membership_changed {
            self.placement_generation = self
                .placement_generation
                .checked_add(1)
                .assured("placement generation cannot overflow u64 in a cluster lifetime");
        }
        let EntryPayload::Normal(command) = &entry.payload else {
            return AppliedConsensusCommand::applied(StateMachineChanges::default());
        };
        let earlier_lineages = matches!(
            command,
            ConsensusCommand::AnnounceNodeRecord { .. }
                | ConsensusCommand::FenceNodeAdmission { .. }
        )
        .then(|| self.checkpoint_lineages());
        let applied = apply_consensus_command_at(
            self,
            command,
            AppliedEntryContext {
                leader_term: entry.log_id.leader_id.term,
            },
        );
        let checkpoint_lineages_changed =
            earlier_lineages.is_some_and(|earlier| earlier != self.checkpoint_lineages());
        self.record_runtime_revision(entry.log_id.index, &applied, checkpoint_lineages_changed);
        let is_run_admission_command = matches!(
            command,
            ConsensusCommand::RequestRunAdmission { .. }
                | ConsensusCommand::CommitRunAdmissionDecision { .. }
        );
        if !membership_changed
            && !is_run_admission_command
            && (applied.schedule_changed
                || applied.moves_changed
                || applied.domains_changed
                || applied.placement_changed
                || checkpoint_lineages_changed)
        {
            self.placement_generation = self
                .placement_generation
                .checked_add(1)
                .assured("placement generation cannot overflow u64 in a cluster lifetime");
        }
        applied
    }

    /// What storing this revision's changes from `preceding` charges, measured in a batch that is
    /// never committed.
    fn charge_since(
        &self,
        preceding: &Self,
        reservation: &Reservation,
        sm: &Keyspace,
    ) -> io::Result<EntryCharge> {
        let mut batch = DurableBatch::new(reservation)?;
        self.write_record_changes(preceding, &mut batch, sm)?;
        let records = batch.charged();
        self.write_metadata(&mut batch, sm)?;
        Ok(EntryCharge {
            records,
            with_metadata: batch.charged(),
        })
    }

    fn write_changes(
        &self,
        preceding: &Self,
        batch: &mut DurableBatch<'_>,
        sm: &Keyspace,
    ) -> io::Result<()> {
        self.write_record_changes(preceding, batch, sm)?;
        self.write_metadata(batch, sm)
    }

    fn write_record_changes(
        &self,
        preceding: &Self,
        batch: &mut DurableBatch<'_>,
        sm: &Keyspace,
    ) -> io::Result<()> {
        batch.write_singleton(
            sm,
            KEY_CLUSTER_IDENTITY,
            self.cluster_identity.as_ref(),
            preceding.cluster_identity.as_ref(),
        )?;
        batch.write_singleton(
            sm,
            KEY_LICENSING,
            self.licensing.as_ref(),
            preceding.licensing.as_ref(),
        )?;
        batch.write_singleton(
            sm,
            KEY_CONTINUATION_SECRET,
            self.continuation_secret.as_ref(),
            preceding.continuation_secret.as_ref(),
        )?;
        self.schedule
            .write_changes(&preceding.schedule, batch, sm)?;
        self.domains
            .write_changes(&preceding.domains, b'd', batch, sm)?;
        self.domain_clock_authorities.write_changes(
            &preceding.domain_clock_authorities,
            b'a',
            batch,
            sm,
        )?;
        self.users
            .write_changes(&preceding.users, b'u', batch, sm)?;
        self.resources
            .catalog
            .write_changes(&preceding.resources.catalog, b'c', batch, sm)?;
        self.resources
            .versions
            .write_changes(&preceding.resources.versions, b'v', batch, sm)?;
        self.resources
            .replicas
            .write_changes(&preceding.resources.replicas, b'r', batch, sm)?;
        self.resources
            .uploads
            .write_changes(&preceding.resources.uploads, b'o', batch, sm)?;
        self.cordoned_node_ids
            .write_changes(&preceding.cordoned_node_ids, b'n', batch, sm)?;
        self.node_admission_fences.write_changes(
            &preceding.node_admission_fences,
            b'f',
            batch,
            sm,
        )?;
        self.domain_mutations
            .write_changes(&preceding.domain_mutations, b'x', batch, sm)?;
        self.node_records
            .write_changes(&preceding.node_records, b'C', batch, sm)?;
        self.node_losses
            .write_changes(&preceding.node_losses, b'g', batch, sm)?;
        self.run_admission_requests.write_changes(
            &preceding.run_admission_requests,
            b'A',
            batch,
            sm,
        )?;
        self.run_admission_decisions.write_changes(
            &preceding.run_admission_decisions,
            b'D',
            batch,
            sm,
        )?;
        self.domain_restore_installations.write_changes(
            &preceding.domain_restore_installations,
            b'I',
            batch,
            sm,
        )?;
        self.transactions
            .write_changes(&preceding.transactions, batch, sm)?;
        self.transaction_commit_plans.write_changes(
            &preceding.transaction_commit_plans,
            batch,
            sm,
        )?;
        self.transaction_reports
            .write_changes(&preceding.transaction_reports, batch, sm)?;
        self.command_executions
            .write_changes(&preceding.command_executions, batch, sm)
    }

    fn write_metadata(&self, batch: &mut DurableBatch<'_>, sm: &Keyspace) -> io::Result<()> {
        let metadata = StateMetadata::from(self);
        batch.insert(sm, KEY_METADATA, &StateMetadataRecord::from(&metadata))
    }
}

impl StateMachineChanges {
    /// Add the observers `applied` notifies to the ones a write already notifies.
    fn include(&mut self, applied: &AppliedConsensusCommand) {
        self.schedule_changed |= applied.schedule_changed;
        self.moves_changed |= applied.moves_changed;
        self.domains_changed |= applied.domains_changed;
        self.resources_changed |= applied.resources_changed;
        self.transactions_changed |= applied.transactions_changed;
        self.placement_changed |= applied.placement_changed;
    }
}

/// The storage operation an applied entry is committed as, which is what a storage fault names.
enum AppliedOperation<'a> {
    Command(&'a ConsensusCommand),
    /// A leader's blank entry or a membership change, neither of which carries a command.
    Entry,
}

impl fmt::Display for AppliedOperation<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Command(command) => write!(formatter, "{command}"),
            Self::Entry => formatter.write_str("apply"),
        }
    }
}

/// A committed entry applied in memory and waiting for the durable write that stores it.
struct AppliedEntry {
    entry: EntryOf<TypeConfig>,
    responder: Option<ApplyResponder<TypeConfig>>,
    response: ConsensusResponse,
}

impl AppliedEntry {
    fn operation(&self) -> AppliedOperation<'_> {
        match &self.entry.payload {
            EntryPayload::Normal(command) => AppliedOperation::Command(command),
            EntryPayload::Blank | EntryPayload::Membership(_) => AppliedOperation::Entry,
        }
    }
}

/// Batch bytes one applied entry adds to the write that stores it.
struct EntryCharge {
    /// The records the entry changed. A later entry of the same write that changes one of them
    /// replaces its write, so summing this over a write bounds the records the write stores.
    records: usize,
    /// The records together with the application metadata the entry leaves behind, which a write
    /// stores only for its last entry.
    with_metadata: usize,
}

/// Committed entries applied in memory since the last durable write, and the revision they leave.
struct AppliedRange {
    /// The published revision whose difference from `state` the range's write stores.
    base: StateMachineData,
    state: StateMachineData,
    changes: StateMachineChanges,
    entries: Vec<AppliedEntry>,
    /// The record bytes the entries charged one by one, which bounds the records the write stores.
    record_bytes: usize,
}

impl AppliedRange {
    fn new(base: StateMachineData) -> Self {
        Self {
            state: base.clone(),
            base,
            changes: StateMachineChanges::default(),
            entries: Vec::new(),
            record_bytes: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Whether the range's write would exceed `limit` if it also stored an entry charging `charge`.
    fn exceeds(&self, charge: &EntryCharge, limit: usize) -> bool {
        let bytes = self.record_bytes.checked_add(charge.with_metadata).assured(
            "a range's record bytes and an entry's charge are each at most the batch limit, half \
             of a 64-bit reservation",
        );
        bytes > limit
    }

    /// Extend the range by one applied entry, whose application left `state`.
    ///
    /// The entry fits: either the range is empty or `exceeds` found room for its charge.
    fn include(
        &mut self,
        state: StateMachineData,
        entry: EntryOf<TypeConfig>,
        responder: Option<ApplyResponder<TypeConfig>>,
        applied: AppliedConsensusCommand,
        charge: &EntryCharge,
    ) {
        self.record_bytes = self.record_bytes.checked_add(charge.records).assured(
            "an entry joins a range only when its charge fits beside the range's record bytes \
             within the batch limit",
        );
        self.changes.include(&applied);
        self.state = state;
        self.entries.push(AppliedEntry {
            entry,
            responder,
            response: applied.response,
        });
    }
}

pub(super) struct StoreState {
    db: Database,
    pub(super) executor: Executor,
    io: OrderedConsensusIo,
    append_batch_entries: u64,
    pub(super) licensing_environment: Arc<crate::LicensingEnvironment>,
    admission: WorkingSetAdmission,
    pub(super) faults: StorageFault,
    /// A test harness's hold on the application of one committed entry; inert outside test builds.
    application_hold: ApplicationHold,
    failed: AtomicBool,
    /// Reports the database's genuine failures, which stop the node, as each storage call meets
    /// one.
    failures: LocalDatabaseFailures,
    logs: Keyspace,
    meta: Keyspace,
    sm: Keyspace,
    snapshot: Keyspace,
    pub(super) state_machine: RwLock<StateMachineData>,
    pub(super) credential_sessions: crate::credential_sessions::CredentialSessions,
    pub(super) snapshots: SnapshotGenerations,
    /// Appended entry bytes since the last completed snapshot, which the byte-based snapshot
    /// cadence watches, and the announcement that they crossed its threshold. Truncation leaves
    /// them high, so the cadence only ever fires early.
    pub(super) snapshot_threshold: SnapshotThreshold,
    /// Encoded value bytes held by the current Raft log. The ordered storage worker updates this
    /// with each append, purge and truncation; opening the store rebuilds it from the log.
    retained_log: RetainedLogSize,
    pub(super) applied_tx: watch::Sender<u64>,
    pub(super) schedule_tx: watch::Sender<u64>,
    pub(super) domain_tx: watch::Sender<u64>,
    pub(super) domain_mutation_tx: watch::Sender<u64>,
    pub(super) resource_tx: watch::Sender<u64>,
    pub(super) transaction_tx: watch::Sender<u64>,
    pub(super) placement_tx: watch::Sender<u64>,
    pub(super) command_execution_tx: watch::Sender<u64>,
    pub(super) restore_retention_tx: watch::Sender<u64>,
    pub(super) parameters_tx: watch::Sender<u64>,
    pub(super) membership_tx: watch::Sender<u64>,
}

#[derive(Clone)]
pub(super) struct StoreInner {
    shared: Arc<StoreState>,
}

/// The append caller and its detached storage job share callback ownership until submission is
/// known to have succeeded. Exactly one of them completes it.
#[derive(Clone)]
struct AppendCompletion {
    callback: Arc<Mutex<Option<IOFlushed<TypeConfig>>>>,
}

impl AppendCompletion {
    fn new(callback: IOFlushed<TypeConfig>) -> Self {
        Self {
            callback: Arc::new(Mutex::new(Some(callback))),
        }
    }

    fn complete(&self, result: io::Result<()>) {
        let callback = self.callback.lock().take();
        if let Some(callback) = callback {
            callback.io_completed(result);
        }
    }
}

impl std::ops::Deref for StoreInner {
    type Target = StoreState;
    fn deref(&self) -> &Self::Target {
        &self.shared
    }
}

#[derive(Clone, Copy)]
enum LogReadLimit {
    Complete,
    Bounded { bytes: u64, entries: u64 },
}

struct DecodedLogRange {
    entries: Vec<EntryOf<TypeConfig>>,
    continuation: Option<Bound<Vec<u8>>>,
}

impl GenerationSeal {
    fn open(inner: &StoreInner) -> io::Result<Self> {
        let source = inner.db.snapshot();
        let metadata = StateMetadata::read_from(&source, &inner.sm, &inner.failures)?
            .ok_or_else(|| io::Error::other(StorageFailure::InvalidState))?;
        Ok(Self {
            source,
            metadata,
            start: Bound::Unbounded,
            section_count: 0,
            total_bytes: 0,
            log_bytes_at_open: inner.snapshot_threshold.since_snapshot(),
            complete: false,
        })
    }

    async fn write_next(
        &mut self,
        inner: &StoreInner,
        generation: u64,
        section_limit: u64,
    ) -> io::Result<()> {
        let source = self.source.clone();
        let start = self.start.clone();
        let index = self.section_count;
        let written = inner
            .run(StorageCharge::Snapshot, move |inner, reservation| {
                inner.write_generation_section(
                    source,
                    generation,
                    index,
                    start,
                    section_limit,
                    reservation,
                )
            })
            .await?;
        self.section_count = self
            .section_count
            .checked_add(1)
            .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
        self.total_bytes = self
            .total_bytes
            .checked_add(written.encoded_bytes)
            .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
        match written.continuation {
            Some(start) => self.start = start,
            None => self.complete = true,
        }
        Ok(())
    }

    fn into_manifest(self, generation: u64) -> SnapshotManifest {
        SnapshotManifest {
            generation,
            last_applied_log_id: self.metadata.last_applied_log_id,
            last_membership: self.metadata.last_membership,
            section_count: self.section_count,
            total_bytes: self.total_bytes,
        }
    }
}

impl StoreInner {
    pub(super) fn state(&self) -> StateMachineData {
        self.state_machine.read().clone()
    }

    /// The continuation secret the published state holds.
    pub(super) fn continuation_secret(
        &self,
    ) -> Option<Arc<crate::continuation_secret::ContinuationSecretRecord>> {
        self.state_machine.read().continuation_secret.clone()
    }

    /// The newest entry the published state was applied through.
    pub(super) fn last_applied(&self) -> Option<LogIdOf> {
        self.state_machine.read().last_applied_log_id.clone()
    }

    pub(super) fn with_restore_state_reclamation<T>(
        &self,
        reclaim: impl FnOnce(&crate::RestoreStateRetention<'_>) -> T,
    ) -> T {
        crate::restore::with_restore_state_reclamation(&self.state_machine, reclaim)
    }

    pub(super) fn with_restore_state_installation<T>(
        &self,
        domain: &nervix_models::DomainName,
        authority: &nervix_models::RestoreStateAuthority,
        tenure: impl FnOnce() -> Option<crate::LeaderTenure>,
        publish: impl FnOnce() -> T,
    ) -> error_stack::Result<T, crate::RestoreStateInstallationError> {
        crate::restore::with_restore_state_installation(
            &self.state_machine,
            domain,
            authority,
            tenure,
            publish,
        )
    }

    async fn run<T: Send + 'static>(
        &self,
        charge: StorageCharge,
        operation: impl FnOnce(&Self, &Reservation) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let WorkingSet { reservation, turn } = self.admit(charge).await?;
        let inner = self.clone();
        // Consensus storage answers no waiting caller with a refusal: a full queue holds the
        // operation back until the ordered worker has room.
        self.io
            .run(reservation, move |reservation, cancellation| {
                let working_set = WorkingSet { reservation, turn };
                cancellation.check().map_err(io::Error::other)?;
                operation(&inner, &working_set.reservation)
            })
            .await
            .map_err(io::Error::other)?
    }

    async fn admit(&self, charge: StorageCharge) -> io::Result<WorkingSet> {
        self.admission.admit(&self.executor, charge).await
    }

    fn commit(
        &self,
        store: LocalDatabaseStore,
        operation: &str,
        batch: DurableBatch<'_>,
    ) -> io::Result<()> {
        self.commit_operations(store, [operation], batch)
    }

    /// Commit one batch that stores every operation in `operations`, mostly to `store`. A storage
    /// fault armed for any of them fails the whole batch.
    ///
    /// The first failed commit stops the store: it refuses every later write. A genuine failure,
    /// or a fault a test armed at a boundary, which stands for the disk failing there, also stops
    /// the node, which this reports before any caller sees the error.
    fn commit_operations<Operation: fmt::Display>(
        &self,
        store: LocalDatabaseStore,
        operations: impl IntoIterator<Item = Operation> + Clone,
        batch: DurableBatch<'_>,
    ) -> io::Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(io::Error::other(StorageFailure::Stopped));
        }
        let result = (|| {
            self.faults
                .check(operations.clone(), StorageBoundary::BeforeCommit)
                .inspect_err(|failure| {
                    self.failures.stop(
                        store,
                        LocalDatabaseOperation::Write,
                        LocalDatabaseFault::of(failure),
                    );
                })?;
            commit_reported(&self.db, &self.failures, store, batch)?;
            // Past this boundary the batch is durable, so a failure reported here leaves a write
            // that reached the disk reported as failed.
            self.faults
                .check(operations, StorageBoundary::AfterSync)
                .inspect_err(|failure| {
                    self.failures.stop(
                        store,
                        LocalDatabaseOperation::Sync,
                        LocalDatabaseFault::of(failure),
                    );
                })
        })();
        if result.is_err() {
            self.failed.store(true, Ordering::Release);
        }
        result
    }

    /// Encode and durably append all ready entries in the fewest reservation-bounded writes.
    fn append_entries(
        &self,
        entries: Vec<EntryOf<TypeConfig>>,
        reservation: &Reservation,
    ) -> io::Result<()> {
        let encoding_limit = reservation.bytes() / 2;
        let mut batch = DurableBatch::new(reservation)?;
        let mut batch_bytes = 0_u64;
        for entry in entries {
            let key = Self::log_key(entry.log_id.index);
            let record = EntryRecord::from(entry);
            let encoded = DurableBatch::encode(&record, encoding_limit)?;
            if batch.would_exceed_encoded_insert(&key, &encoded)? {
                if batch.is_empty() {
                    return Err(io::Error::other(StorageFailure::Capacity));
                }
                self.commit_append_batch(batch, batch_bytes)?;
                batch = DurableBatch::new(reservation)?;
                batch_bytes = 0;
            }
            let entry_bytes = u64::try_from(encoded.len()).map_err(io::Error::other)?;
            batch_bytes = batch_bytes
                .checked_add(entry_bytes)
                .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
            batch.insert_encoded(&self.logs, &key, encoded)?;
        }
        if !batch.is_empty() {
            self.commit_append_batch(batch, batch_bytes)?;
        }
        Ok(())
    }

    fn commit_append_batch(&self, batch: DurableBatch<'_>, encoded_bytes: u64) -> io::Result<()> {
        let retained_log_bytes = self
            .retained_log
            .bytes()
            .checked_add(encoded_bytes)
            .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
        self.commit(LOG, "append", batch)?;
        self.retained_log.append_committed(retained_log_bytes);
        self.snapshot_threshold.appended(encoded_bytes);
        Ok(())
    }

    /// Add removals for one log range to `batch` and return their encoded value bytes.
    fn remove_log_entries(
        &self,
        bounds: (Bound<Vec<u8>>, Bound<Vec<u8>>),
        batch: &mut DurableBatch<'_>,
    ) -> io::Result<u64> {
        let mut removed_bytes = 0_u64;
        for item in self.logs.range(bounds) {
            let (key, value) = item
                .into_inner()
                .stop_on_failure(&self.failures, LOG, LocalDatabaseOperation::Iterate)
                .map_err(io::Error::other)?;
            let entry_bytes = u64::try_from(value.len()).map_err(io::Error::other)?;
            removed_bytes = removed_bytes
                .checked_add(entry_bytes)
                .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
            batch.remove(&self.logs, &key)?;
        }
        Ok(removed_bytes)
    }

    /// Commit one log removal, then count and announce the resulting retained byte count.
    fn commit_log_removal(
        &self,
        operation: &str,
        batch: DurableBatch<'_>,
        removed_bytes: u64,
    ) -> io::Result<()> {
        let retained_log_bytes = self
            .retained_log
            .bytes()
            .checked_sub(removed_bytes)
            .ok_or_else(|| io::Error::other(StorageFailure::InvalidState))?;
        self.commit(LOG, operation, batch)?;
        self.retained_log
            .removal_committed(retained_log_bytes, removed_bytes);
        Ok(())
    }

    fn publish(&self, state: StateMachineData, changes: &StateMachineChanges) {
        let revision = match &state.last_applied_log_id {
            Some(id) => id.index,
            None => 0,
        };
        // Swap one coherent revision and revoke its superseded credentials before releasing the
        // lock. Destruction and other notifications run after releasing it.
        // The derived announcements compare tree roots of the two revisions while both are held.
        let mut current = self.state_machine.write();
        let preceding = std::mem::replace(&mut *current, state);
        let derived = current.derived_changes_since(&preceding);
        self.credential_sessions.publish(&current, &preceding);
        drop(current);
        drop(preceding);
        self.applied_tx.send_replace(revision);
        if changes.schedule_changed || changes.moves_changed {
            self.schedule_tx.send_replace(revision);
        }
        if changes.domains_changed {
            self.domain_tx.send_replace(revision);
        }
        if derived.domain_mutations {
            self.domain_mutation_tx.send_replace(revision);
        }
        if changes.resources_changed {
            self.resource_tx.send_replace(revision);
        }
        if changes.transactions_changed {
            self.transaction_tx.send_replace(revision);
        }
        if changes.placement_changed {
            self.placement_tx.send_replace(revision);
        }
        if derived.command_executions {
            self.command_execution_tx.send_replace(revision);
        }
        if derived.restore_retention {
            self.restore_retention_tx.send_replace(revision);
        }
        if derived.cluster_parameters {
            self.parameters_tx.send_replace(revision);
        }
        if derived.membership {
            self.membership_tx.send_replace(revision);
        }
    }

    /// Apply ready committed entries in the fewest reservation-bounded durable writes.
    ///
    /// Consecutive entries share a write until the next entry's changes would take it past the
    /// batch limit. An entry is answered only once the write that stores it is durable and its
    /// revision is published.
    fn apply_entries(
        &self,
        entries: Vec<EntryResponder<TypeConfig>>,
        reservation: &Reservation,
    ) -> io::Result<()> {
        let limit = DurableBatch::byte_limit(reservation)?;
        let mut range = AppliedRange::new(self.state());
        for (entry, responder) in entries {
            let mut state = range.state.clone();
            let applied = state.apply_entry(&entry);
            let charge = match state.charge_since(&range.state, reservation, &self.sm) {
                Ok(charge) => charge,
                Err(error) => {
                    // The entries before one that cannot be stored are still written and answered,
                    // as they would be one by one.
                    self.write_applied_range(range, reservation)?;
                    return Err(error);
                }
            };
            if !range.is_empty() && range.exceeds(&charge, limit) {
                let following = AppliedRange::new(range.state.clone());
                let written = std::mem::replace(&mut range, following);
                self.write_applied_range(written, reservation)?;
            }
            range.include(state, entry, responder, applied, &charge);
        }
        self.write_applied_range(range, reservation)
    }

    /// Store a range's changed records with its final metadata in one durable batch, publish the
    /// revision it leaves, then answer its entries. A range without entries stores nothing.
    fn write_applied_range(
        &self,
        range: AppliedRange,
        reservation: &Reservation,
    ) -> io::Result<()> {
        if range.is_empty() {
            return Ok(());
        }
        let mut batch = DurableBatch::new(reservation)?;
        range
            .state
            .write_changes(&range.base, &mut batch, &self.sm)?;
        self.commit_operations(
            STATE_MACHINE,
            range.entries.iter().map(AppliedEntry::operation),
            batch,
        )?;
        self.publish(range.state, &range.changes);
        for applied in range.entries {
            if let Some(responder) = applied.responder {
                responder.send(applied.response);
            }
        }
        Ok(())
    }

    /// Seal one consistent view of the state machine as a new generation and publish it.
    ///
    /// The view is opened on the ordered consensus storage worker, so its records, applied index
    /// and membership belong to one committed revision. Each worker turn seals and synchronizes
    /// one section from that view, releasing its bulk reservation before the next turn.
    async fn seal_generation(&self) -> io::Result<SnapshotManifest> {
        let section_limit = self.executor.limits().snapshot_section_bytes.as_u64();
        let generation = self.snapshots.claim_generation();
        let result = async {
            let mut seal = self
                .run(StorageCharge::Snapshot, |inner, _| {
                    GenerationSeal::open(inner)
                })
                .await?;
            while !seal.complete {
                nervix_primitives::task::consume_budget().await;
                seal.write_next(self, generation, section_limit).await?;
            }
            let log_bytes_at_open = seal.log_bytes_at_open;
            let manifest = seal.into_manifest(generation);
            self.publish_manifest(manifest.clone(), None).await?;
            self.snapshot_threshold.sealed(log_bytes_at_open);
            Ok(manifest)
        }
        .await;
        if result.is_err() {
            self.snapshots.abandon(generation);
        }
        result
    }

    /// Seal and synchronize one section from a pinned state-machine view.
    fn write_generation_section(
        &self,
        source: FjallSnapshot,
        generation: u64,
        index: u32,
        start: Bound<Vec<u8>>,
        section_limit: u64,
        reservation: &Reservation,
    ) -> io::Result<SectionWrite> {
        let mut writer = SectionWriter::new(section_limit);
        let mut continuation = None;
        let mut reached_end = true;
        for item in source.range(&self.sm, (start, Bound::Unbounded)) {
            let (key, value) = item
                .into_inner()
                .stop_on_failure(
                    &self.failures,
                    STATE_MACHINE,
                    LocalDatabaseOperation::Iterate,
                )
                .map_err(io::Error::other)?;
            if !writer.try_push(&key, &value)? {
                reached_end = false;
                break;
            }
            continuation = Some(Bound::Excluded(key.to_vec()));
        }
        if reached_end {
            continuation = None;
        }
        let bytes = writer
            .finish()?
            .ok_or_else(|| io::Error::other(StorageFailure::InvalidState))?;
        let encoded_bytes = u64::try_from(bytes.len()).map_err(io::Error::other)?;
        let mut batch = DurableBatch::new(reservation)?;
        batch.insert(&self.snapshot, &section_key(generation, index), &bytes)?;
        drop(bytes);
        self.commit(SNAPSHOTS, "snapshot_section", batch)?;
        Ok(SectionWrite {
            continuation,
            encoded_bytes,
        })
    }

    /// Write one sealed section of a staged generation.
    pub(super) async fn stage_section(
        &self,
        generation: u64,
        index: u32,
        bytes: Vec<u8>,
    ) -> io::Result<()> {
        self.run(StorageCharge::Snapshot, move |inner, reservation| {
            let mut batch = DurableBatch::new(reservation)?;
            batch.insert(&inner.snapshot, &section_key(generation, index), &bytes)?;
            inner.commit(SNAPSHOTS, "snapshot_section", batch)
        })
        .await
    }

    pub(super) async fn read_section(&self, generation: u64, index: u32) -> io::Result<Vec<u8>> {
        if self.snapshots.is_obsolete(generation) {
            return Err(io::Error::other(StorageFailure::SnapshotSuperseded));
        }
        self.run(StorageCharge::Snapshot, move |inner, _| {
            read_key::<Vec<u8>>(
                &inner.snapshot,
                &inner.failures,
                SNAPSHOTS,
                &section_key(generation, index),
            )?
            .ok_or_else(|| io::Error::other(StorageFailure::InvalidState))
        })
        .await
    }

    /// Publish `manifest` as the node's snapshot in one durable batch.
    ///
    /// `installing` names the generation whose records still have to replace the state machine, so
    /// a node that stops between the publication and the replacement resumes it on the next start.
    async fn publish_manifest(
        &self,
        manifest: SnapshotManifest,
        installing: Option<u64>,
    ) -> io::Result<()> {
        self.run(StorageCharge::Snapshot, move |inner, reservation| {
            let mut batch = DurableBatch::new(reservation)?;
            batch.insert(
                &inner.snapshot,
                KEY_MANIFEST,
                &SnapshotManifestRecord::from(&manifest),
            )?;
            match installing {
                Some(generation) => {
                    batch.insert(&inner.snapshot, KEY_INSTALLING, &generation)?;
                }
                None => {
                    inner.snapshots.publish(manifest);
                    inner.delete_unreferenced_generations(&mut batch)?;
                }
            }
            inner.commit(SNAPSHOTS, "snapshot_manifest", batch)
        })
        .await
    }

    /// Replace the state machine with the records of `manifest`, then clear the installing marker.
    ///
    /// Every step is idempotent, so a node that stops part-way redoes the whole replacement on its
    /// next start rather than loading a half-replaced state.
    pub(super) async fn replace_state_machine(
        &self,
        manifest: &SnapshotManifest,
    ) -> io::Result<StateMachineData> {
        let generation = manifest.generation;
        self.run(StorageCharge::Snapshot, move |inner, reservation| {
            let mut batch = DurableBatch::new(reservation)?;
            for item in inner.sm.iter() {
                let key = item
                    .key()
                    .stop_on_failure(
                        &inner.failures,
                        STATE_MACHINE,
                        LocalDatabaseOperation::Iterate,
                    )
                    .map_err(io::Error::other)?;
                batch.remove(&inner.sm, &key)?;
            }
            inner.commit(STATE_MACHINE, "snapshot_clear", batch)
        })
        .await?;
        for index in 0..manifest.section_count {
            nervix_primitives::task::consume_budget().await;
            let bytes = self.read_section(generation, index).await?;
            self.run(StorageCharge::Snapshot, move |inner, reservation| {
                let section: SnapshotSection = storage_decode(&bytes)?;
                let mut batch = DurableBatch::new(reservation)?;
                for record in section.records {
                    batch.insert_encoded(&inner.sm, &record.key, record.value)?;
                }
                inner.commit(STATE_MACHINE, "snapshot_records", batch)
            })
            .await?;
        }
        let manifest = manifest.clone();
        self.run(StorageCharge::Snapshot, move |inner, reservation| {
            let mut batch = DurableBatch::new(reservation)?;
            batch.remove(&inner.snapshot, KEY_INSTALLING)?;
            inner.snapshots.publish(manifest);
            inner.delete_unreferenced_generations(&mut batch)?;
            inner.commit(SNAPSHOTS, "snapshot_installed", batch)?;
            let metadata = StateMetadata::read(&inner.sm, &inner.failures)?
                .ok_or_else(|| io::Error::other(StorageFailure::InvalidState))?;
            StateMachineData::load(
                &inner.sm,
                &inner.failures,
                metadata,
                inner.licensing_environment.clone(),
            )
        })
        .await
    }

    /// A reader for a published generation, holding it against deletion until the reader is done.
    pub(super) fn open_sealed_snapshot(&self, manifest: SnapshotManifest) -> SealedSnapshot {
        self.snapshots.pin(manifest.generation);
        SealedSnapshot::new(self.clone(), manifest)
    }

    fn delete_unreferenced_generations(&self, batch: &mut DurableBatch<'_>) -> io::Result<()> {
        for generation in self.snapshots.take_unreferenced() {
            for item in self.snapshot.prefix(generation_prefix(generation)) {
                let key = item
                    .key()
                    .stop_on_failure(&self.failures, SNAPSHOTS, LocalDatabaseOperation::Iterate)
                    .map_err(io::Error::other)?;
                batch.remove(&self.snapshot, &key)?;
            }
        }
        Ok(())
    }

    fn log_key(index: u64) -> Vec<u8> {
        index.to_be_bytes().to_vec()
    }

    /// The entry a stored log record holds. An append stores every entry under its own index, so
    /// a record under another index, or one whose membership no configuration can hold, is a
    /// record no append wrote.
    fn decode_log_entry(key: &[u8], value: &[u8]) -> io::Result<EntryOf<TypeConfig>> {
        let index = Self::log_index(key)?;
        let record: EntryRecord = storage_decode(value)?;
        let entry = record
            .into_entry()
            .change_context(StorageFailure::InvalidState)
            .map_err(crate::durable_batch::storage_report_io)?;
        if entry.log_id.index != index {
            return Err(io::Error::other(StorageFailure::InvalidState));
        }
        Ok(entry)
    }

    /// The log index a stored log key names. A log key is exactly the index's eight big-endian
    /// bytes, so any other length is a key no append wrote.
    fn log_index(key: &[u8]) -> io::Result<u64> {
        let index = <[u8; 8]>::try_from(key)
            .change_context(StorageFailure::InvalidState)
            .map_err(crate::durable_batch::storage_report_io)?;
        Ok(u64::from_be_bytes(index))
    }

    fn log_bounds<R: RangeBounds<u64>>(range: R) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
        let convert = |bound: Bound<&u64>| match bound {
            Bound::Included(index) => Bound::Included(Self::log_key(*index)),
            Bound::Excluded(index) => Bound::Excluded(Self::log_key(*index)),
            Bound::Unbounded => Bound::Unbounded,
        };
        (convert(range.start_bound()), convert(range.end_bound()))
    }

    /// Decode one complete range or the first bounded part of it.
    fn read_log_entries(
        &self,
        bounds: (Bound<Vec<u8>>, Bound<Vec<u8>>),
        limit: LogReadLimit,
    ) -> io::Result<DecodedLogRange> {
        let mut entries = Vec::new();
        let mut bytes = 0_u64;
        let mut continuation = None;
        for item in self.logs.range(bounds) {
            let (key, value) = item
                .into_inner()
                .stop_on_failure(&self.failures, LOG, LocalDatabaseOperation::Iterate)
                .map_err(io::Error::other)?;
            if let LogReadLimit::Bounded {
                bytes: byte_limit,
                entries: entry_limit,
            } = limit
            {
                let length = u64::try_from(value.len()).map_err(io::Error::other)?;
                let next_bytes = bytes
                    .checked_add(length)
                    .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
                let entry_count = u64::try_from(entries.len()).map_err(io::Error::other)?;
                // One semantic command is never split. A first entry larger than the target
                // therefore travels alone, just as it does for replication.
                if !entries.is_empty() && (next_bytes > byte_limit || entry_count >= entry_limit) {
                    return Ok(DecodedLogRange {
                        entries,
                        continuation,
                    });
                }
                bytes = next_bytes;
            }
            let entry = Self::decode_log_entry(&key, &value)?;
            if let LogReadLimit::Bounded { .. } = limit {
                continuation = Some(Bound::Excluded(key.to_vec()));
            }
            entries.push(entry);
        }
        Ok(DecodedLogRange {
            entries,
            continuation: None,
        })
    }

    fn read_optional_log_id(&self, key: &[u8]) -> io::Result<Option<LogIdOf>> {
        match read_key::<Option<LogIdRecord>>(&self.meta, &self.failures, LOG, key)? {
            Some(value) => Ok(value.map(Into::into)),
            None => Ok(None),
        }
    }

    fn read_vote(&self) -> io::Result<Option<VoteOf>> {
        let vote = read_key::<VoteRecord>(&self.meta, &self.failures, LOG, KEY_VOTE)?;
        Ok(vote.map(Into::into))
    }

    /// Read one byte- and count-bounded part of a log range on the ordered storage worker.
    ///
    /// A leader-bound read validates the durable vote before every part. This lets a long stream
    /// release the worker between parts while still stopping before it reads through a truncation
    /// performed under a different leader.
    async fn read_log_chunk(
        &self,
        start: Bound<Vec<u8>>,
        end: Bound<Vec<u8>>,
        expected_leader: Option<LeaderIdOf<TypeConfig>>,
    ) -> io::Result<LogChunkRead> {
        let WorkingSet { reservation, turn } = self.admit(StorageCharge::Commands).await?;
        let inner = self.clone();
        self.io
            .run(reservation, move |reservation, cancellation| {
                let working_set = WorkingSet { reservation, turn };
                cancellation.check().map_err(io::Error::other)?;
                if let Some(expected_leader) = expected_leader {
                    let current_vote = inner.read_vote()?;
                    let is_current_leader = match &current_vote {
                        Some(vote) => vote.leader_id() == &expected_leader && vote.is_committed(),
                        None => false,
                    };
                    if !is_current_leader {
                        return Ok(LogChunkRead::LeaderChanged(LeaderChanged::new(
                            expected_leader,
                            current_vote,
                        )));
                    }
                }

                let decoded = inner.read_log_entries(
                    (start, end),
                    LogReadLimit::Bounded {
                        bytes: append_batch_target_bytes(&inner.executor),
                        entries: inner.append_batch_entries,
                    },
                )?;
                let continuation = decoded.continuation;
                let entries = decoded.entries;
                if entries.is_empty() {
                    return Ok(LogChunkRead::Entries {
                        chunk: None,
                        continuation,
                    });
                }
                Ok(LogChunkRead::Entries {
                    chunk: Some(LogEntryChunk {
                        entries: entries.into_iter(),
                        _working_set: working_set,
                    }),
                    continuation,
                })
            })
            .await
            .map_err(io::Error::other)?
    }
}

#[derive(Clone)]
pub(super) struct FjallStore {
    pub(super) inner: StoreInner,
}

impl FjallStore {
    /// The store `db` holds, whose genuine failures `failures` reports.
    pub(super) async fn from_database(
        db: Database,
        executor: Executor,
        operations: crate::RaftOperationSettings,
        retention: crate::RaftRetentionSettings,
        licensing: crate::LicensingEnvironment,
        failures: LocalDatabaseFailures,
    ) -> io::Result<Self> {
        Self::open(
            db,
            executor,
            StorageFault::default(),
            ApplicationHold::default(),
            operations,
            retention,
            licensing,
            failures,
        )
        .await
    }

    #[cfg(any(test, feature = "testing"))]
    #[expect(
        clippy::too_many_arguments,
        reason = "a test opens the store with each hook the store itself is opened with"
    )]
    pub(super) async fn from_database_with_test_hooks(
        db: Database,
        executor: Executor,
        fault: StorageFault,
        application_hold: ApplicationHold,
        operations: crate::RaftOperationSettings,
        retention: crate::RaftRetentionSettings,
        licensing: crate::LicensingEnvironment,
        failures: LocalDatabaseFailures,
    ) -> io::Result<Self> {
        Self::open(
            db,
            executor,
            fault,
            application_hold,
            operations,
            retention,
            licensing,
            failures,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the store is opened from the database and every owner it reports to or is paced \
                  by"
    )]
    async fn open(
        db: Database,
        executor: Executor,
        fault: StorageFault,
        application_hold: ApplicationHold,
        operations: crate::RaftOperationSettings,
        retention: crate::RaftRetentionSettings,
        licensing: crate::LicensingEnvironment,
        failures: LocalDatabaseFailures,
    ) -> io::Result<Self> {
        let snapshot_byte_threshold = retention.snapshot_byte_threshold.value().as_u64();
        let licensing_environment = Arc::new(licensing);
        let admission = WorkingSetAdmission::new(&executor)?;
        let WorkingSet { reservation, turn } =
            admission.admit(&executor, StorageCharge::Commands).await?;
        let io = executor.ordered_consensus_io();
        let store_io = io.clone();
        let opened = io
            .run(reservation, move |reservation, _| {
                let working_set = WorkingSet { reservation, turn };
                let empty_state = StateMachineData::empty(licensing_environment.clone());
                for name in db.list_keyspace_names() {
                    // Consensus owns this complete database, so every keyspace must be one of
                    // the four that make up its current durable shape.
                    if !KEYSPACE_NAMES.contains(&name.as_ref()) {
                        return Err(io::Error::other(StorageFailure::InvalidState));
                    }
                }
                let open = |name: &str, store: LocalDatabaseStore| {
                    db.keyspace(name, keyspace_options)
                        .stop_on_failure(&failures, store, LocalDatabaseOperation::Open)
                        .map_err(io::Error::other)
                };
                let logs = open(KEYSPACE_LOGS, LOG)?;
                let meta = open(KEYSPACE_META, LOG)?;
                let sm = open(KEYSPACE_STATE_MACHINE, STATE_MACHINE)?;
                let snapshot = open(KEYSPACE_SNAPSHOT, SNAPSHOTS)?;
                let is_empty = |keyspace: &Keyspace, store: LocalDatabaseStore| {
                    keyspace
                        .is_empty()
                        .stop_on_failure(&failures, store, LocalDatabaseOperation::Read)
                        .map_err(io::Error::other)
                };
                let installing = read_key::<u64>(&snapshot, &failures, SNAPSHOTS, KEY_INSTALLING)?;
                // An install that was cut short has already cleared the state-machine
                // records, so the metadata naming them is absent until the replacement
                // finishes. Only a database with no install pending can be a fresh one.
                if installing.is_none() && StateMetadata::read(&sm, &failures)?.is_none() {
                    if !is_empty(&sm, STATE_MACHINE)?
                        || !is_empty(&logs, LOG)?
                        || !is_empty(&meta, LOG)?
                        || !is_empty(&snapshot, SNAPSHOTS)?
                    {
                        return Err(io::Error::other(StorageFailure::InvalidState));
                    }
                    let mut batch = DurableBatch::new(&working_set.reservation)?;
                    let metadata = StateMetadata::from(&empty_state);
                    batch.insert(&sm, KEY_METADATA, &StateMetadataRecord::from(&metadata))?;
                    commit_reported(&db, &failures, STATE_MACHINE, batch)?;
                }
                let mut retained_log_bytes = 0_u64;
                for item in logs.iter() {
                    let (_, value) = item
                        .into_inner()
                        .stop_on_failure(&failures, LOG, LocalDatabaseOperation::Iterate)
                        .map_err(io::Error::other)?;
                    let entry_bytes = u64::try_from(value.len()).map_err(io::Error::other)?;
                    retained_log_bytes = retained_log_bytes
                        .checked_add(entry_bytes)
                        .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
                }
                let manifest = match read_key::<SnapshotManifestRecord>(
                    &snapshot,
                    &failures,
                    SNAPSHOTS,
                    KEY_MANIFEST,
                )? {
                    Some(record) => Some(record.try_into()?),
                    None => None,
                };
                let generations = SnapshotGenerations::new(manifest);
                let mut stored_generations = BTreeSet::new();
                for item in snapshot.iter() {
                    let key = item
                        .key()
                        .stop_on_failure(&failures, SNAPSHOTS, LocalDatabaseOperation::Iterate)
                        .map_err(io::Error::other)?;
                    if let Some(generation) = section_generation(&key) {
                        stored_generations.insert(generation);
                    }
                }
                generations.observe_stored(stored_generations.into_iter());
                Ok(OpenedStore {
                    store: Self {
                        inner: StoreInner {
                            shared: Arc::new(StoreState {
                                db,
                                executor,
                                io: store_io,
                                append_batch_entries: *operations.append_batch_entries.value(),
                                licensing_environment,
                                admission,
                                faults: fault,
                                application_hold,
                                failed: AtomicBool::new(false),
                                failures,
                                logs,
                                meta,
                                sm,
                                snapshot,
                                state_machine: RwLock::new(empty_state),
                                credential_sessions:
                                    crate::credential_sessions::CredentialSessions::default(),
                                snapshots: generations,
                                snapshot_threshold: SnapshotThreshold::opened(
                                    snapshot_byte_threshold,
                                ),
                                retained_log: RetainedLogSize::new(retained_log_bytes),
                                applied_tx: watch::channel(0).0,
                                schedule_tx: watch::channel(0).0,
                                domain_tx: watch::channel(0).0,
                                domain_mutation_tx: watch::channel(0).0,
                                resource_tx: watch::channel(0).0,
                                transaction_tx: watch::channel(0).0,
                                placement_tx: watch::channel(0).0,
                                command_execution_tx: watch::channel(0).0,
                                restore_retention_tx: watch::channel(0).0,
                                parameters_tx: watch::channel(0).0,
                                membership_tx: watch::channel(0).0,
                            }),
                        },
                    },
                    installing,
                })
            })
            .await
            .map_err(io::Error::other)??;
        let OpenedStore { store, installing } = opened;
        // The store opens with nothing published, so an install the node was part-way through is
        // finished before the state it left behind could be read as if it were current.
        let state = store.recover_state(installing).await?;
        store.inner.publish(
            state,
            &StateMachineChanges {
                schedule_changed: true,
                moves_changed: true,
                domains_changed: true,
                resources_changed: true,
                transactions_changed: true,
                placement_changed: true,
            },
        );
        Ok(store)
    }

    /// The state machine as it stands once an interrupted install has been finished.
    ///
    /// `installing` names the generation whose records still have to replace the state machine.
    /// Replacing is idempotent, so a node redoes the whole replacement however far the
    /// interrupted one had got.
    async fn recover_state(&self, installing: Option<u64>) -> io::Result<StateMachineData> {
        let Some(generation) = installing else {
            return self
                .inner
                .run(StorageCharge::Commands, |inner, _| {
                    let metadata = StateMetadata::read(&inner.sm, &inner.failures)?
                        .ok_or_else(|| io::Error::other(StorageFailure::InvalidState))?;
                    StateMachineData::load(
                        &inner.sm,
                        &inner.failures,
                        metadata,
                        inner.licensing_environment.clone(),
                    )
                })
                .await;
        };
        let Some(manifest) = self.inner.snapshots.active() else {
            return Err(io::Error::other(StorageFailure::InvalidState));
        };
        if manifest.generation != generation {
            return Err(io::Error::other(StorageFailure::InvalidState));
        }
        self.inner.replace_state_machine(&manifest).await
    }

    /// Whether this node already holds Raft state: a vote or a log entry.
    ///
    /// The check reads the log only on a node without a vote. Raft saves a vote before it appends
    /// any entry but the single-node membership entry that initialization appends first, so such
    /// a node holds at most that one small entry and the check stays within the management working
    /// set.
    pub(super) async fn has_raft_state(&self) -> io::Result<bool> {
        self.inner
            .run(StorageCharge::Management, |inner, _| {
                Ok(
                    read_key::<VoteRecord>(&inner.meta, &inner.failures, LOG, KEY_VOTE)?.is_some()
                        || !inner
                            .logs
                            .is_empty()
                            .stop_on_failure(&inner.failures, LOG, LocalDatabaseOperation::Read)
                            .map_err(io::Error::other)?,
                )
            })
            .await
    }

    /// Join storage work whose async caller was cancelled after its blocking job began.
    ///
    /// Raft is stopped before this barrier is submitted, so no new storage operation can be
    /// admitted behind it. The consensus store owns one ordered lane. Reaching this no-op proves
    /// every earlier blocking job has returned and released its store
    /// handle.
    pub(super) async fn wait_for_idle(&self) -> io::Result<()> {
        self.inner
            .run(StorageCharge::Management, |_, _| Ok(()))
            .await
    }

    /// Makes everything this store wrote durable before its database closes. The engine syncs its
    /// journal as it closes but reports nothing when that fails, so the store syncs it first: a
    /// genuine failure stops the node rather than vanishing into the close. A store that already
    /// failed a write syncs nothing more, since that failure already stopped the node.
    ///
    /// Raft is stopped first, so nothing writes behind the sync.
    pub(super) async fn sync_before_close(&self) -> io::Result<()> {
        self.inner
            .run(StorageCharge::Management, |inner, _| {
                if inner.failed.load(Ordering::Acquire) {
                    return Ok(());
                }
                inner
                    .db
                    .persist(PersistMode::SyncAll)
                    .stop_on_failure(
                        &inner.failures,
                        LocalDatabaseStore::Engine,
                        LocalDatabaseOperation::Close,
                    )
                    .map_err(io::Error::other)
            })
            .await
    }

    /// Encoded value bytes held by the current Raft log.
    pub(super) fn retained_log_bytes(&self) -> u64 {
        self.retained_log_size().bytes()
    }

    pub(super) fn retained_log_size(&self) -> &RetainedLogSize {
        &self.inner.retained_log
    }

    /// The appended bytes since the completed snapshot, and their announcement to retention when
    /// they cross the snapshot byte threshold.
    pub(super) fn snapshot_threshold(&self) -> &SnapshotThreshold {
        &self.inner.snapshot_threshold
    }

    /// What this node is keeping in snapshot storage.
    pub(super) fn snapshot_retention(&self) -> SnapshotRetention {
        self.inner.shared.snapshots.retention()
    }

    /// The highest index that may be purged so the snapshot-covered log stays inside its bounds.
    ///
    /// The scan walks back from the snapshot index and stops as soon as either bound is reached,
    /// so it reads no more than the retention policy keeps. `None` means the covered log is
    /// already inside both bounds.
    ///
    /// Each entry the scan passes is read whole, so the scan is charged as Commands work, like
    /// every other read of stored log entries. The retention task that asks for it holds no
    /// Commands turn, so the scan never waits behind a turn its caller holds.
    pub(super) async fn covered_retention_boundary(
        &self,
        snapshot_index: u64,
        entries_retained: u64,
        bytes_retained: u64,
    ) -> io::Result<Option<u64>> {
        self.inner
            .run(StorageCharge::Commands, move |inner, _| {
                let bounds = StoreInner::log_bounds(..=snapshot_index);
                let mut kept_entries = 0_u64;
                let mut kept_bytes = 0_u64;
                let mut boundary = None;
                for item in inner.logs.range(bounds).rev() {
                    let (key, value) = item
                        .into_inner()
                        .stop_on_failure(&inner.failures, LOG, LocalDatabaseOperation::Iterate)
                        .map_err(io::Error::other)?;
                    let index = StoreInner::log_index(&key)?;
                    let length = u64::try_from(value.len()).map_err(io::Error::other)?;
                    if kept_entries >= entries_retained || kept_bytes >= bytes_retained {
                        boundary = Some(index);
                        break;
                    }
                    kept_entries = kept_entries
                        .checked_add(1)
                        .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
                    kept_bytes = kept_bytes
                        .checked_add(length)
                        .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
                }
                Ok(boundary)
            })
            .await
    }

    /// The generation number the next staged transfer writes its sections under.
    pub(super) fn claim_snapshot_generation(&self) -> u64 {
        self.inner.snapshots.claim_generation()
    }

    /// Give up a staged generation. Its sections are deleted by the next durable batch.
    pub(super) fn abandon_snapshot_generation(&self, generation: u64) {
        self.inner.snapshots.abandon(generation);
    }

    pub(super) fn limits(&self) -> nervix_execution::OperationLimits {
        *self.inner.executor.limits()
    }

    pub(super) async fn stage_snapshot_section(
        &self,
        generation: u64,
        index: u32,
        bytes: Vec<u8>,
    ) -> io::Result<()> {
        self.inner.stage_section(generation, index, bytes).await
    }

    /// A reader for a generation that has been staged but not yet published.
    pub(super) fn open_staged_snapshot(&self, manifest: SnapshotManifest) -> SealedSnapshot {
        self.inner.open_sealed_snapshot(manifest)
    }

    pub(super) fn log_reader(&self) -> FjallLogReader {
        FjallLogReader {
            inner: self.inner.clone(),
        }
    }
}

pub(super) struct FjallLogReader {
    inner: StoreInner,
}

struct LogEntryChunk {
    entries: std::vec::IntoIter<EntryOf<TypeConfig>>,
    /// The decoded entries remain charged, and keep the store's Commands turn, until the stream has
    /// handed out this complete chunk.
    _working_set: WorkingSet,
}

/// The read boundary survives exhaustion without retaining the chunk's allocation or charge.
enum LogChunkState {
    Unread,
    Buffered(LogEntryChunk),
    Exhausted,
}

impl LogChunkState {
    fn next_entry(&mut self) -> Option<EntryOf<TypeConfig>> {
        let Self::Buffered(chunk) = self else {
            return None;
        };
        let entry = chunk.entries.next();
        if chunk.entries.as_slice().is_empty() {
            // A consumer may park after taking this entry. Free the allocation and its permits
            // now, rather than making another read or source control call wait for its next poll.
            *self = Self::Exhausted;
        }
        entry
    }

    fn begin_read(&mut self) -> bool {
        let crossed_boundary = matches!(self, Self::Exhausted);
        *self = Self::Unread;
        crossed_boundary
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod chunk_shuttle_tests;

#[cfg(all(test, feature = "shuttle"))]
mod working_set_shuttle_tests;

enum LogChunkRead {
    Entries {
        chunk: Option<LogEntryChunk>,
        continuation: Option<Bound<Vec<u8>>>,
    },
    LeaderChanged(LeaderChanged<TypeConfig>),
}

#[derive(Debug, Error)]
enum LogEntryStreamError {
    #[error("failed to read a Raft log entry chunk")]
    Io(#[source] io::Error),
    #[error(transparent)]
    LeaderChanged(LeaderChanged<TypeConfig>),
}

impl LogEntryStreamError {
    fn report_into_io(report: Report<Self>) -> io::Error {
        crate::durable_batch::storage_report_io(report)
    }

    fn report_into_leader_bounded(report: Report<Self>) -> LeaderBoundedStreamError<TypeConfig> {
        let changed = match report.current_context() {
            Self::LeaderChanged(error) => Some(error.clone()),
            Self::Io(_) => None,
        };
        match changed {
            Some(error) => LeaderBoundedStreamError::LeaderChanged(error),
            None => {
                LeaderBoundedStreamError::IoError(crate::durable_batch::storage_report_io(report))
            }
        }
    }
}

/// State retained between polls of one incremental log read.
struct LogEntryStream {
    inner: StoreInner,
    start: Bound<Vec<u8>>,
    end: Bound<Vec<u8>>,
    chunk: LogChunkState,
    complete: bool,
    expected_leader: Option<LeaderIdOf<TypeConfig>>,
}

impl LogEntryStream {
    fn new<R: RangeBounds<u64>>(
        inner: StoreInner,
        range: R,
        expected_leader: Option<LeaderIdOf<TypeConfig>>,
    ) -> Self {
        let (start, end) = StoreInner::log_bounds(range);
        Self {
            inner,
            start,
            end,
            chunk: LogChunkState::Unread,
            complete: false,
            expected_leader,
        }
    }

    async fn next(&mut self) -> Result<Option<EntryOf<TypeConfig>>, Report<LogEntryStreamError>> {
        if let Some(entry) = self.chunk.next_entry() {
            return Ok(Some(entry));
        }
        let crossed_chunk_boundary = self.chunk.begin_read();
        if self.complete {
            return Ok(None);
        }

        // `RaftStateMachine::apply` probes for another immediately ready entry after every one it
        // receives. Make crossing a chunk boundary pending before starting another storage job,
        // so that the apply job for the chunk already in hand reaches the ordered worker first.
        if crossed_chunk_boundary {
            nervix_primitives::task::yield_now().await;
        }
        let read_result = self
            .inner
            .read_log_chunk(
                self.start.clone(),
                self.end.clone(),
                self.expected_leader.clone(),
            )
            .await;
        let read = match read_result {
            Ok(read) => read,
            Err(error) => return Err(Report::new(LogEntryStreamError::Io(error))),
        };
        let (chunk, continuation) = match read {
            LogChunkRead::Entries {
                chunk,
                continuation,
            } => (chunk, continuation),
            LogChunkRead::LeaderChanged(error) => {
                return Err(Report::new(LogEntryStreamError::LeaderChanged(error)));
            }
        };
        match continuation {
            Some(start) => self.start = start,
            None => self.complete = true,
        }
        let Some(chunk) = chunk else {
            return Ok(None);
        };
        self.chunk = LogChunkState::Buffered(chunk);
        let entry = self
            .chunk
            .next_entry()
            .verified("a present log chunk contains at least one decoded entry");
        Ok(Some(entry))
    }
}

impl RaftLogReader<TypeConfig> for FjallLogReader {
    async fn leader_bounded_stream<
        RB: RangeBounds<u64> + Clone + fmt::Debug + openraft::OptionalSend,
    >(
        &mut self,
        leader: LeaderIdOf<TypeConfig>,
        range: RB,
    ) -> impl Stream<Item = LeaderBoundedStreamResult<TypeConfig>> + openraft::OptionalSend {
        let state = LogEntryStream::new(self.inner.clone(), range, Some(leader));
        stream::try_unfold(state, |mut state| async move {
            let next = state
                .next()
                .await
                .map_err(LogEntryStreamError::report_into_leader_bounded)?;
            match next {
                Some(entry) => Ok(Some((entry, state))),
                None => Ok(None),
            }
        })
    }

    async fn entries_stream<RB: RangeBounds<u64> + Clone + fmt::Debug + openraft::OptionalSend>(
        &mut self,
        range: RB,
    ) -> impl Stream<Item = io::Result<EntryOf<TypeConfig>>> + openraft::OptionalSend {
        let state = LogEntryStream::new(self.inner.clone(), range, None);
        stream::try_unfold(state, |mut state| async move {
            let next = state
                .next()
                .await
                .map_err(LogEntryStreamError::report_into_io)?;
            match next {
                Some(entry) => Ok(Some((entry, state))),
                None => Ok(None),
            }
        })
    }

    async fn try_get_log_entries<
        RB: RangeBounds<u64> + Clone + std::fmt::Debug + openraft::OptionalSend,
    >(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<EntryOf<TypeConfig>>> {
        let bounds = StoreInner::log_bounds(range);
        self.inner
            .run(StorageCharge::Commands, move |inner, _| {
                let decoded = inner.read_log_entries(bounds, LogReadLimit::Complete)?;
                Ok(decoded.entries)
            })
            .await
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf>> {
        self.inner
            .run(StorageCharge::Management, |inner, _| inner.read_vote())
            .await
    }

    /// Fill one replication batch up to the append target, never splitting an entry.
    ///
    /// Admission for the bytes this materializes is acquired before the range is read, so a
    /// batch is bounded at the point it comes out of the log rather than at the network send.
    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> io::Result<Vec<EntryOf<TypeConfig>>> {
        let bounds = StoreInner::log_bounds(start..end);
        self.inner
            .run(StorageCharge::Commands, move |inner, _| {
                let decoded = inner.read_log_entries(
                    bounds,
                    LogReadLimit::Bounded {
                        bytes: append_batch_target_bytes(&inner.executor),
                        entries: inner.append_batch_entries,
                    },
                )?;
                Ok(decoded.entries)
            })
            .await
    }
}

impl RaftLogStorage<TypeConfig> for FjallStore {
    type LogReader = FjallLogReader;
    /// Where this node's log ends and what it has purged.
    ///
    /// The last log id comes from the last stored entry, which the read holds whole and decodes,
    /// so the read is charged as Commands work, like every other read of stored log entries. A node
    /// asks for it before it starts Raft, and Raft asks for it only while it starts, between its
    /// other storage operations and never while it holds a log chunk, so the read never waits
    /// behind a turn its caller holds.
    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        self.inner
            .run(StorageCharge::Commands, |inner, _| {
                let last_purged_log_id = inner.read_optional_log_id(KEY_LAST_PURGED)?;
                let last_log_id = match inner.logs.iter().next_back() {
                    Some(item) => {
                        let (key, value) = item
                            .into_inner()
                            .stop_on_failure(&inner.failures, LOG, LocalDatabaseOperation::Iterate)
                            .map_err(io::Error::other)?;
                        let entry = StoreInner::decode_log_entry(&key, &value)?;
                        Some(entry.log_id)
                    }
                    None => last_purged_log_id.clone(),
                };
                Ok(LogState {
                    last_purged_log_id,
                    last_log_id,
                })
            })
            .await
    }
    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.log_reader()
    }
    async fn save_vote(&mut self, vote: &VoteOf) -> io::Result<()> {
        let vote = VoteRecord::from(vote.clone());
        self.inner
            .run(StorageCharge::Management, move |inner, reservation| {
                let mut batch = DurableBatch::new(reservation)?;
                batch.insert(&inner.meta, KEY_VOTE, &vote)?;
                inner.commit(LOG, "vote", batch)
            })
            .await
    }
    async fn save_committed(&mut self, committed: Option<LogIdOf>) -> io::Result<()> {
        let committed = committed.map(LogIdRecord::from);
        self.inner
            .run(StorageCharge::Management, move |inner, reservation| {
                let mut batch = DurableBatch::new(reservation)?;
                batch.insert(&inner.meta, KEY_COMMITTED, &committed)?;
                inner.commit(LOG, "committed", batch)
            })
            .await
    }
    async fn read_committed(&mut self) -> io::Result<Option<LogIdOf>> {
        self.inner
            .run(StorageCharge::Management, |inner, _| {
                inner.read_optional_log_id(KEY_COMMITTED)
            })
            .await
    }
    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<TypeConfig>> + openraft::OptionalSend,
        I::IntoIter: openraft::OptionalSend,
    {
        let entries = entries.into_iter().collect::<Vec<_>>();
        if entries.is_empty() {
            callback.io_completed(Ok(()));
            return Ok(());
        }
        // Ready entries share one reservation-bounded atomic write, with another only when that
        // limit is full. A queued vote waits for one fsync per batch instead of one per entry.
        let completion = AppendCompletion::new(callback);
        let WorkingSet { reservation, turn } = match self.inner.admit(StorageCharge::Commands).await
        {
            Ok(working_set) => working_set,
            Err(error) => {
                self.inner.failed.store(true, Ordering::Release);
                completion.complete(Err(io::Error::other(StorageFailure::Stopped)));
                return Err(error);
            }
        };
        let inner = self.inner.clone();
        let job_completion = completion.clone();
        let submitted = self
            .inner
            .io
            .submit(reservation, move |reservation| {
                let working_set = WorkingSet { reservation, turn };
                let result = inner.append_entries(entries, &working_set.reservation);
                if result.is_err() {
                    inner.failed.store(true, Ordering::Release);
                }
                drop(working_set);
                job_completion.complete(result);
            })
            .await;
        match submitted {
            Ok(()) => Ok(()),
            Err(error) => {
                self.inner.failed.store(true, Ordering::Release);
                completion.complete(Err(io::Error::other(StorageFailure::Stopped)));
                Err(io::Error::other(error))
            }
        }
    }
    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf>) -> io::Result<()> {
        let start = match last_log_id {
            Some(id) => Bound::Excluded(StoreInner::log_key(id.index)),
            None => Bound::Unbounded,
        };
        self.inner
            .run(StorageCharge::Commands, move |inner, reservation| {
                let mut batch = DurableBatch::new(reservation)?;
                let removed_bytes =
                    inner.remove_log_entries((start, Bound::Unbounded), &mut batch)?;
                inner.commit_log_removal("truncate", batch, removed_bytes)
            })
            .await
    }
    async fn purge(&mut self, log_id: LogIdOf) -> io::Result<()> {
        self.inner
            .run(StorageCharge::Commands, move |inner, reservation| {
                let mut batch = DurableBatch::new(reservation)?;
                let bounds = StoreInner::log_bounds(..=log_id.index);
                let removed_bytes = inner.remove_log_entries(bounds, &mut batch)?;
                batch.insert(
                    &inner.meta,
                    KEY_LAST_PURGED,
                    &Some(LogIdRecord::from(log_id)),
                )?;
                // Reclaiming covered log space is also when a generation nothing reads any more
                // stops occupying storage.
                inner.delete_unreferenced_generations(&mut batch)?;
                inner.commit_log_removal("purge", batch, removed_bytes)
            })
            .await
    }
}

impl RaftStateMachine<TypeConfig> for FjallStore {
    type SnapshotData = SealedSnapshot;
    type SnapshotBuilder = Self;
    async fn applied_state(&mut self) -> io::Result<(Option<LogIdOf>, StoredMembershipOf)> {
        let state = self.inner.state();
        Ok((
            state.last_applied_log_id,
            state.last_membership.as_ref().clone(),
        ))
    }
    async fn apply<Strm>(&mut self, entries: Strm) -> io::Result<()>
    where
        Strm: futures_util::Stream<Item = io::Result<EntryResponder<TypeConfig>>>
            + Unpin
            + openraft::OptionalSend,
    {
        // Gathering ready entries may already have reached the end of the stream.
        let mut entries = self.inner.application_hold.entries_to_apply(entries).fuse();
        while let Some(item) = entries.next().await {
            nervix_primitives::task::consume_budget().await;
            let mut ready = vec![item?];
            // Entries the stream yields without waiting share one storage job. An entry it still
            // has to read starts the next job, so entries already read are never held back.
            let mut read_failure = None;
            while let Some(Some(item)) = entries.next().now_or_never() {
                match item {
                    Ok(entry) => ready.push(entry),
                    Err(error) => {
                        read_failure = Some(error);
                        break;
                    }
                }
            }
            self.inner
                .run(StorageCharge::Commands, move |inner, reservation| {
                    inner.apply_entries(ready, reservation)
                })
                .await?;
            // Entries read before a failed read are applied first, as they would be one by one.
            if let Some(error) = read_failure {
                return Err(error);
            }
        }
        Ok(())
    }
    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }
    /// Make a staged generation the node's state.
    ///
    /// The sections are already sealed in storage, so this is one durable batch that switches the
    /// state-machine records, the applied index, the membership and the active generation
    /// together. A batch that fails leaves the preceding generation active and unchanged.
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<
            openraft::type_config::alias::CommittedLeaderIdOf<TypeConfig>,
            crate::ClusterNodeName,
            crate::Node,
        >,
        snapshot: SealedSnapshot,
    ) -> io::Result<()> {
        let meta = meta.clone();
        let manifest = snapshot.manifest().clone();
        if manifest.last_applied_log_id != meta.last_log_id
            || manifest.last_membership.as_ref() != &meta.last_membership
        {
            return Err(io::Error::other(StorageFailure::InvalidState));
        }
        // The staged sections are already sealed, so this batch is the commit point: it names the
        // new generation and marks the state machine as not yet replaced from it.
        self.inner
            .publish_manifest(manifest.clone(), Some(manifest.generation))
            .await?;
        let state = self.inner.replace_state_machine(&manifest).await?;
        self.inner.publish(
            state,
            &StateMachineChanges {
                schedule_changed: true,
                moves_changed: true,
                domains_changed: true,
                resources_changed: true,
                transactions_changed: true,
                placement_changed: true,
            },
        );
        Ok(())
    }
    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf>> {
        let Some(manifest) = self.inner.snapshots.active() else {
            return Ok(None);
        };
        Ok(Some(Snapshot {
            meta: manifest.snapshot_meta(),
            snapshot: self.inner.open_sealed_snapshot(manifest),
        }))
    }
}

impl RaftSnapshotBuilder<TypeConfig> for FjallStore {
    type SnapshotData = SealedSnapshot;

    /// Seal one consistent view of the state machine as a new generation, then publish it.
    ///
    /// Sections are written and synchronized first; the manifest that names the generation, its
    /// applied index and its membership is published afterwards. A build that fails part-way
    /// leaves the preceding generation active, and the sections it wrote are deleted by the next
    /// publication or by the next startup.
    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf> {
        let manifest = self.inner.seal_generation().await?;
        Ok(Snapshot {
            meta: manifest.snapshot_meta(),
            snapshot: self.inner.open_sealed_snapshot(manifest),
        })
    }
}

#[cfg(test)]
pub(crate) mod generators;
#[cfg(test)]
mod properties;
#[cfg(test)]
mod raft_properties;
#[cfg(test)]
mod tests;

#[cfg(feature = "testing")]
impl crate::ConsensusTestProbe {
    /// Edit a current licensing record only while the scenario owns a stopped database.
    /// The harness calls this from its bounded off-runner inspection owner.
    pub fn rewrite_stopped_licensing_record(
        path: &std::path::Path,
        edit: impl FnOnce(&mut crate::LicensingRecord),
    ) -> io::Result<()> {
        Self::rewrite_stopped_state(path, |state, failures| {
            let mut record =
                read_key::<crate::LicensingRecord>(state, failures, STATE_MACHINE, KEY_LICENSING)?
                    .ok_or_else(|| io::Error::other("current licensing singleton is absent"))?;
            edit(&mut record);
            Self::put_stopped_record(state, KEY_LICENSING, &record)
        })
    }

    /// Edit the committed Models of `domain` only while the scenario owns a stopped database, as
    /// a server with other validation rules would have committed them. The record keeps its
    /// generation, so the node differs from its peers in nothing but the edited Models. The harness
    /// calls this from its bounded off-runner inspection owner.
    pub fn rewrite_stopped_domain_models(
        path: &std::path::Path,
        domain: &nervix_models::DomainName,
        edit: impl FnOnce(&mut nervix_models::DomainSchedule),
    ) -> io::Result<()> {
        Self::rewrite_stopped_state(path, |state, failures| {
            let key = ScheduleRecords::stored_models_key(domain)?;
            let mut record = read_key::<crate::schedule_records::ModelsRecord>(
                state,
                failures,
                STATE_MACHINE,
                &key,
            )?
            .ok_or_else(|| io::Error::other("the domain never had committed Models"))?;
            let schedule = record
                .schedule
                .as_mut()
                .ok_or_else(|| io::Error::other("the domain has no committed Models"))?;
            edit(schedule);
            Self::put_stopped_record(state, &key, &record)
        })
    }

    /// Opens the state machine of a stopped node's database for `rewrite`, and synchronizes what
    /// it wrote.
    fn rewrite_stopped_state(
        path: &std::path::Path,
        rewrite: impl FnOnce(&Keyspace, &LocalDatabaseFailures) -> io::Result<()>,
    ) -> io::Result<()> {
        let database = Database::builder(path).open().map_err(io::Error::other)?;
        if !database
            .list_keyspace_names()
            .iter()
            .any(|name| name.as_ref() == KEYSPACE_STATE_MACHINE)
        {
            return Err(io::Error::other(
                "current consensus state keyspace is absent",
            ));
        }
        let state = database
            .keyspace(KEYSPACE_STATE_MACHINE, KeyspaceCreateOptions::default)
            .map_err(io::Error::other)?;
        // The harness edits a stopped database no node serves from, so its failures stay its own.
        let failures = LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Consensus);
        rewrite(&state, &failures)?;
        database
            .persist(fjall::PersistMode::SyncAll)
            .map_err(io::Error::other)
    }

    fn put_stopped_record(
        state: &Keyspace,
        key: &[u8],
        record: &impl crate::durable_batch::StorageEncode,
    ) -> io::Result<()> {
        let encoded = DurableBatch::encode(
            record,
            nervix_execution::OperationLimits::default()
                .command_bytes
                .as_u64(),
        )?;
        state.insert(key, encoded).map_err(io::Error::other)
    }
}
