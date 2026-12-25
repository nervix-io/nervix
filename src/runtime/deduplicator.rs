//! Layer: data plane.
//! Owns: branch-local deduplicator keys, their immutable snapshot codec, and keyspace restoration.
//! May depend on: the shared replicated branch-state owner, expiry maps, typed keys, and the
//! bounded executor.
//! Must not know: snapshot cadence, replica scheduling, control-plane transactions, or Plexus parsing.

use std::{io::Write, mem::MaybeUninit, time::Duration};

use arrow_buffer::BooleanBuffer;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_branches::{BranchLifetime, StateOpening, StateRemoval};
use nervix_execution::{Cancellation, CooperativeUnits, Executor};
use nervix_expiry_map::ExpiryMap;
use nervix_models::{ModelName, Timestamp, i256};
use nervix_primitives::sync::{Arc, StdArc};
use nervix_vm::CompiledProgram as VmCompiledProgram;
use ordered_float::OrderedFloat;
use rkyv::{
    Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize,
    api::access_with_context,
    rancor::Error as ArchiveError,
    validation::{Validator, archive::ArchiveValidator, shared::SharedValidator},
};

pub(in crate::runtime) mod stored_view;

use super::{
    CompiledSchema, KeyPartErrors, PersistedRuntimeStateEntry, ProcessorCompileError,
    ReorderKeyPart, RuntimePersistenceError, RuntimeStateKind, RuntimeStateOperationError,
    RuntimeStatePlacement, RuntimeStateResult, RuntimeStateStore, StoredStateIssue, UdfExecutor,
    checked_add_duration_to_timestamp,
    native_checkpoint_encoding::{
        CancellableEntry, CancellableIterator, IteratorAsVec, scratch_bytes,
    },
    published_generation::{Generation, PublishedGenerations},
    replicated_branch_state::{BranchSnapshotCodec, ReplicatedBranchState},
    snapshot_staging::SnapshotStaging,
    vm_compile::{KeyProjectionKind, compile_named_key_projection},
};

#[derive(Debug)]
pub(super) struct DeduplicatorKey(Vec<ReorderKeyPart>, Option<nervix_execution::HeldBytes>);

impl Clone for DeduplicatorKey {
    fn clone(&self) -> Self {
        // Copies are rollback values until they are installed. A published generation shares
        // the original Arc, so it also shares the guard of the allocation it keeps alive.
        Self::new(self.0.clone())
    }
}

impl PartialEq for DeduplicatorKey {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Eq for DeduplicatorKey {}

impl std::hash::Hash for DeduplicatorKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

impl DeduplicatorKey {
    pub(super) fn new(parts: Vec<ReorderKeyPart>) -> Self {
        Self(parts, None)
    }

    fn account(mut self, line: Option<&nervix_execution::HeldLine>) -> Self {
        self.1 = line.map(|line| line.hold(self.state_allocation_bytes()));
        self
    }

    pub(super) fn state_allocation_bytes(&self) -> u64 {
        let header = crate::std_collection_memory::shared_allocation_bytes::<Self>()
            .assured("a shared key header fits in memory");
        super::state_memory::slots::<u8>(header)
            .checked_add(self.resident_bytes())
            .assured("the shared allocation and parts reside in addressable memory")
    }

    /// The key's normalized parts in schema field order.
    pub(super) fn parts(&self) -> &[ReorderKeyPart] {
        &self.0
    }

    /// An estimate for batching consecutive keys into typed archive groups.
    pub(super) fn estimated_bytes(&self, masked_widths: &[u64]) -> Option<u64> {
        if self.0.len() != masked_widths.len() {
            return None;
        }
        self.0
            .iter()
            .zip(masked_widths)
            .map(|(part, masked)| match part {
                ReorderKeyPart::Null => *masked,
                _ => part.projected_bytes(),
            })
            .try_fold(8, u64::checked_add)
    }

    pub(super) fn part_count(&self) -> usize {
        self.0
            .iter()
            .map(ReorderKeyPart::part_count)
            .try_fold(0, usize::checked_add)
            .assured("all parts are stored in one addressable key")
    }
}

/// One row's key, as a deduplicator admits it.
#[derive(Debug, Clone)]
pub(super) enum AdmittedKey {
    /// The key the row's `DEDUPLICATE ON` parts computed, null parts included.
    Computed(DeduplicatorKey),
    /// A part could not be computed, so the row has no key.
    Failed,
}

/// What a deduplicator does with one row of a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RowAdmission {
    /// No equal key is held within `MAX TIME`: the row reserved its key and goes on.
    Forward,
    /// An equal key is held within `MAX TIME`: the row is a repeat, dropped as a good result.
    Repeat,
    /// The row has no key: it reserved nothing and was compared with nothing.
    Failed,
}

/// One batch's rows, as a deduplicator admitted them.
#[derive(Debug)]
pub(super) struct BatchAdmission {
    /// Each row's admission, in row order.
    pub(super) rows: Vec<RowAdmission>,
    /// The keys the forwarded rows reserved, which the batch gives back when its own dispatch fails.
    pub(super) reserved: Vec<DeduplicatorKey>,
}

#[derive(Debug, Clone)]
pub(super) struct CompiledDeduplicatorKeyProgram {
    pub(super) program: Arc<VmCompiledProgram>,
    pub(super) key_column_offset: usize,
    pub(super) key_count: usize,
    /// What each `DEDUPLICATE ON` part reports when it cannot be computed for a row.
    pub(super) part_errors: KeyPartErrors,
}

/// What one deduplicator branch keeps beyond the branch task that processes it.
///
/// The keys belong to that task's [`DeduplicatorKeyspace`], which reserves and releases them without
/// a lock. Everything outside the task reads the keys it last published here: the snapshot task
/// persists them, replicas and ownership handoff receive them, and the next task for the same
/// branch restores its keyspace from them.
pub(super) type ReplicatedDeduplicatorState = ReplicatedBranchState<DeduplicatorSnapshotCodec>;

/// The deduplicator's published keys and resident checkpoint encoding.
#[derive(Debug, Default)]
pub(super) struct DeduplicatorSnapshotCodec;

/// One key a deduplicator branch held when its task published the keyspace, shared with that
/// keyspace rather than copied from it.
#[derive(Debug)]
pub(super) struct PublishedDeduplicatorKey {
    pub(super) key: Arc<DeduplicatorKey>,
    pub(super) seen_at: Timestamp,
}

/// The keys one publication of a deduplicator holds, oldest first, and the branch lifetime they
/// belong to.
#[derive(Debug)]
pub(super) struct PublishedKeys {
    /// The incarnation of the branch that published the keys. Absent for unparametrized work, which
    /// has no branch, and where no branch's keys are left: none was published yet, or the
    /// partition removed the branch that published them.
    pub(super) incarnation: Option<u64>,
    pub(super) keys: Vec<PublishedDeduplicatorKey>,
}

impl PublishedKeys {
    /// What a deduplicator starts from, and what is left of a branch the partition removed.
    pub(super) fn none() -> Self {
        Self {
            incarnation: None,
            keys: Vec::new(),
        }
    }

    /// The lifetime of the branch key the keys belong to.
    fn lifetime(&self) -> BranchLifetime {
        BranchLifetime::new(self.incarnation)
    }
}

/// The keys one deduplicator branch admitted within its `MAX TIME`, owned by the branch task.
#[derive(Debug)]
pub(super) struct DeduplicatorKeyspace {
    state: Arc<ReplicatedDeduplicatorState>,
    /// The branch lifetime the keys belong to, absent for unparametrized work.
    incarnation: Option<u64>,
    recent_keys: ExpiryMap<DeduplicatorKey, Timestamp>,
    index_memory: Option<nervix_execution::HeldBytes>,
    index_capacity: usize,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct DeduplicatorSnapshot {
    /// The branch lifetime the entries belong to, as [`PublishedKeys::incarnation`] describes it.
    incarnation: Option<u64>,
    entries: Vec<DeduplicatorEntrySnapshot>,
}

/// One decoded keyspace checkpoint.
#[derive(Debug)]
pub(super) struct SavedKeys {
    pub(super) incarnation: Option<u64>,
    pub(super) recent_keys: ExpiryMap<DeduplicatorKey, Timestamp>,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct DeduplicatorEntrySnapshot {
    key: DeduplicatorKeySnapshot,
    seen_at: Timestamp,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct DeduplicatorKeySnapshot(Vec<DeduplicatorKeyPartSnapshot>);

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
#[rkyv(serialize_bounds(
    __S: rkyv::ser::Writer + rkyv::ser::Allocator,
    __S::Error: rkyv::rancor::Source,
))]
#[rkyv(deserialize_bounds(__D::Error: rkyv::rancor::Source))]
#[rkyv(bytecheck(bounds(__C: rkyv::validation::ArchiveContext)))]
enum DeduplicatorKeyPartSnapshot {
    Null,
    Boolean(bool),
    Int64(i64),
    UInt64(u64),
    Float32(u32),
    Float64(u64),
    Utf8(String),
    Bytes(Vec<u8>),
    Datetime(i64),
    Duration(i64),
    List(#[rkyv(omit_bounds)] Vec<DeduplicatorKeyPartSnapshot>),
    /// A decimal's unscaled integer as 32 little-endian two's complement bytes, boxed so the
    /// archived part of every other key keeps its size.
    Decimal(Box<[u8; 32]>),
}

/// A serialization view of the current archived keyspace root, whose entries are converted from
/// the keys they share one at a time.
#[derive(Archive, RkyvSerialize)]
#[rkyv(as = ArchivedDeduplicatorSnapshot)]
#[rkyv(serialize_bounds(__S: rkyv::ser::Writer + rkyv::ser::Allocator, __S::Error: rkyv::rancor::Source))]
struct StreamingDeduplicatorSnapshot<
    'a,
    I: ExactSizeIterator<Item = DeduplicatorEntrySnapshot> + Clone,
> {
    incarnation: Option<u64>,
    #[rkyv(with = IteratorAsVec<CancellableEntry<'a, DeduplicatorEntrySnapshot>>, omit_bounds)]
    entries: CancellableIterator<'a, I>,
}

// The header identifies this persisted shape before rkyv interprets its contents. Its length
// preserves the archive's alignment when the header is stripped on restore.
const SNAPSHOT_HEADER: &[u8; 16] = b"NAMED DEDUP KEYS";

/// A key's collections can nest as deeply as their schema in the durable consensus Model.
/// The keyspace root has fewer enclosing records than the durable Model that declares it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "bounds native archive validation at the durable Model depth"
    )
)]
const SNAPSHOT_ARCHIVE_DEPTH: std::num::NonZeroUsize = nonzero_ext::nonzero!(64_usize);

/// What each key adds to a streamed keyspace checkpoint's serializer scratch: the resolver of its
/// entry, which stays there until the entries are written.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "streamed checkpoint scratch holds one archived entry resolver per key"
    )
)]
pub(super) const STREAMED_KEY_RESOLVER_BYTES: usize =
    std::mem::size_of::<<DeduplicatorEntrySnapshot as Archive>::Resolver>();

/// The resolvers one key's parts occupy in serializer scratch while that key is written.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "streamed checkpoint scratch holds one archived resolver per key part"
    )
)]
const STREAMED_PART_RESOLVER_BYTES: usize =
    std::mem::size_of::<<DeduplicatorKeyPartSnapshot as Archive>::Resolver>();

/// What one entry and each of its parts can occupy in the encoded checkpoint beyond the bytes of
/// their text and byte values, alignment padding included.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "checkpoint admission covers the archived entry layout and alignment"
    )
)]
const ENCODED_ENTRY_BYTES: u64 = 64;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "checkpoint admission covers the archived key-part layout and alignment"
    )
)]
const ENCODED_PART_BYTES: u64 = 48;

/// What a keyspace checkpoint occupies beside its entries: its header, the archived root and the
/// root's alignment.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "checkpoint admission covers the persisted header root and alignment"
    )
)]
pub(super) const ENCODED_SNAPSHOT_BYTES: u64 = 128;

impl DeduplicatorKey {
    /// What the key's parts and their descendants occupy on the heap.
    pub(super) fn resident_bytes(&self) -> u64 {
        let slots = super::state_memory::slots::<ReorderKeyPart>(self.0.capacity());
        self.0
            .iter()
            .map(ReorderKeyPart::private_heap_bytes)
            .try_fold(slots, u64::checked_add)
            .assured("the key owns only addressable allocations")
    }

    /// The most this key can occupy in a keyspace checkpoint, alignment padding included.
    pub(super) fn encoded_bound(&self) -> u64 {
        let parts = u64::try_from(self.part_count()).assured("a key part count fits in 64 bits");
        let overhead = parts
            .checked_mul(ENCODED_PART_BYTES)
            .and_then(|bytes| bytes.checked_add(ENCODED_ENTRY_BYTES))
            .assured("the bounded key parts fit the native size estimate");
        self.0
            .iter()
            .map(ReorderKeyPart::value_bytes)
            .try_fold(overhead, u64::checked_add)
            .assured("the key's bounded overhead and values fit the native size estimate")
    }
}

/// The serializer scratch a streamed checkpoint of `keys` keys needs when its largest key has
/// `largest_parts` parts: one entry resolver per key, and the part resolvers of one key at a time.
pub(super) fn streamed_snapshot_scratch_bytes(keys: usize, largest_parts: usize) -> Option<usize> {
    let nested = largest_parts.checked_mul(STREAMED_PART_RESOLVER_BYTES)?;
    scratch_bytes::<DeduplicatorEntrySnapshot>(keys, nested)
}

/// Write the current keyspace checkpoint of `keys`, which belong to the branch lifetime
/// `incarnation`, oldest first, converting one entry at a time.
///
/// The encoding is exactly what [`encode_deduplicator_snapshot`] produces for the same keys, but
/// neither the converted entries nor the encoded bytes collect into a second whole keyspace: only
/// the entry resolvers occupy serializer scratch, sized by [`streamed_snapshot_scratch_bytes`]
/// for `largest_parts`, the most parts any of the keys has.
pub(super) fn write_deduplicator_snapshot<'k>(
    incarnation: Option<u64>,
    keys: impl ExactSizeIterator<Item = (&'k DeduplicatorKey, &'k Timestamp)> + Clone,
    largest_parts: usize,
    writer: &mut dyn Write,
    cancellation: &Cancellation,
) -> error_stack::Result<(), RuntimePersistenceError> {
    let encode_error = || RuntimePersistenceError::NativeEncoding {
        state: RuntimeStateKind::Deduplicator,
    };
    let capacity = streamed_snapshot_scratch_bytes(keys.len(), largest_parts)
        .ok_or_else(|| Report::new(encode_error()))?;
    writer
        .write_all(SNAPSHOT_HEADER)
        .map_err(|error| Report::new(error).change_context(encode_error()))?;
    let mut scratch = vec![MaybeUninit::uninit(); capacity];
    let snapshot = StreamingDeduplicatorSnapshot {
        incarnation,
        entries: CancellableIterator {
            cancellation,
            entries: keys.map(|(key, seen_at)| DeduplicatorEntrySnapshot {
                key: DeduplicatorKeySnapshot::from(key),
                seen_at: *seen_at,
            }),
        },
    };
    {
        let mapping_input = rkyv::api::low::to_bytes_in_with_alloc::<_, _, rkyv::rancor::Error>(
            &snapshot,
            rkyv::ser::writer::IoWriter::new(writer),
            rkyv::ser::allocator::SubAllocator::new(&mut scratch),
        )
        .map(|_| ());
        match mapping_input {
            Ok(mapped_value) => Ok(mapped_value),
            Err(error) => Err(Report::new(error).change_context(encode_error())),
        }
    }
}

impl From<&DeduplicatorKey> for DeduplicatorKeySnapshot {
    fn from(key: &DeduplicatorKey) -> Self {
        Self(
            key.0
                .iter()
                .map(DeduplicatorKeyPartSnapshot::from)
                .collect(),
        )
    }
}

impl From<&ReorderKeyPart> for DeduplicatorKeyPartSnapshot {
    fn from(part: &ReorderKeyPart) -> Self {
        match part {
            ReorderKeyPart::Null => Self::Null,
            ReorderKeyPart::Boolean(value) => Self::Boolean(*value),
            ReorderKeyPart::Int64(value) => Self::Int64(*value),
            ReorderKeyPart::UInt64(value) => Self::UInt64(*value),
            ReorderKeyPart::Float32(value) => Self::Float32(value.into_inner().to_bits()),
            ReorderKeyPart::Float64(value) => Self::Float64(value.into_inner().to_bits()),
            ReorderKeyPart::Utf8(value) => Self::Utf8(value.clone()),
            ReorderKeyPart::Bytes(value) => Self::Bytes(value.clone()),
            ReorderKeyPart::Datetime(value) => Self::Datetime(*value),
            ReorderKeyPart::Duration(value) => Self::Duration(*value),
            ReorderKeyPart::List(values) => Self::List(values.iter().map(Self::from).collect()),
            ReorderKeyPart::Decimal(value) => Self::Decimal(Box::new(value.to_le_bytes())),
        }
    }
}

impl From<DeduplicatorKeySnapshot> for DeduplicatorKey {
    fn from(key: DeduplicatorKeySnapshot) -> Self {
        Self::new(key.0.into_iter().map(ReorderKeyPart::from).collect())
    }
}

impl From<DeduplicatorKeyPartSnapshot> for ReorderKeyPart {
    fn from(part: DeduplicatorKeyPartSnapshot) -> Self {
        match part {
            DeduplicatorKeyPartSnapshot::Null => Self::Null,
            DeduplicatorKeyPartSnapshot::Boolean(value) => Self::Boolean(value),
            DeduplicatorKeyPartSnapshot::Int64(value) => Self::Int64(value),
            DeduplicatorKeyPartSnapshot::UInt64(value) => Self::UInt64(value),
            DeduplicatorKeyPartSnapshot::Float32(value) => {
                Self::Float32(OrderedFloat(f32::from_bits(value)))
            }
            DeduplicatorKeyPartSnapshot::Float64(value) => {
                Self::Float64(OrderedFloat(f64::from_bits(value)))
            }
            DeduplicatorKeyPartSnapshot::Utf8(value) => Self::Utf8(value),
            DeduplicatorKeyPartSnapshot::Bytes(value) => Self::Bytes(value),
            DeduplicatorKeyPartSnapshot::Datetime(value) => Self::Datetime(value),
            DeduplicatorKeyPartSnapshot::Duration(value) => Self::Duration(value),
            DeduplicatorKeyPartSnapshot::List(values) => {
                Self::List(values.into_iter().map(Self::from).collect())
            }
            DeduplicatorKeyPartSnapshot::Decimal(value) => {
                Self::Decimal(Box::new(i256::from_le_bytes(*value)))
            }
        }
    }
}

pub(super) fn compile_deduplicator_key_program(
    processor: &ModelName,
    key: &crate::registry::ProcessorKeyPlan,
    input_schema: &CompiledSchema,
    udfs: Option<&UdfExecutor>,
    vm_settings: nervix_vm::VmSettings,
) -> error_stack::Result<CompiledDeduplicatorKeyProgram, ProcessorCompileError> {
    if key.schema.fields.is_empty() {
        return Err(Report::new(
            ProcessorCompileError::DeduplicatorWithoutKeys {
                processor: processor.clone(),
            },
        ));
    }
    let compiled = compile_named_key_projection(
        KeyProjectionKind::Deduplicator,
        processor,
        key,
        input_schema,
        udfs,
        vm_settings,
    )
    .change_context_lazy(|| ProcessorCompileError::DeduplicatorKeyProgram {
        processor: processor.clone(),
    })?;
    Ok(CompiledDeduplicatorKeyProgram {
        key_column_offset: 0,
        key_count: key.schema.fields.len(),
        program: Arc::new(compiled.program),
        part_errors: compiled.part_errors,
    })
}

impl ReplicatedDeduplicatorState {
    pub(super) fn new(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
    ) -> error_stack::Result<Self, RuntimePersistenceError> {
        Self::from_checkpoint(placement, initial, None)
    }

    pub(super) fn counted(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
        runtime: &super::Runtime,
    ) -> error_stack::Result<Self, RuntimePersistenceError> {
        let line = super::state_memory::line(runtime.executor());
        Self::from_checkpoint(placement, initial, Some(&line)).map(|state| {
            state.account(runtime, |generation, memory| {
                memory.add_private(generation.index_bytes());
                for entry in &generation.value.keys {
                    memory.add_private(entry.key.state_allocation_bytes());
                }
            })
        })
    }

    fn from_checkpoint(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
        line: Option<&nervix_execution::HeldLine>,
    ) -> error_stack::Result<Self, RuntimePersistenceError> {
        let generations = match initial {
            Some(initial) => {
                let SavedKeys {
                    incarnation,
                    recent_keys,
                } = decode_keys(&initial.payload, line)?;
                let keys = Self::published_keys(&recent_keys);
                let held = line.map(|line| line.hold(published_slots(keys.capacity())));
                let published = PublishedKeys { incarnation, keys };
                PublishedGenerations::restored_with_memory(initial.lsm, published, held)
            }
            None => PublishedGenerations::restored(0, PublishedKeys::none()),
        };
        Ok(Self::from_generations(placement, generations))
    }

    /// Publish that no key is left, unless the last publication already says so, and return whether
    /// it had to.
    pub(super) fn withdraw_keys(&self) -> bool {
        if self.generations.load().value.keys.is_empty() {
            return false;
        }
        self.publish(PublishedKeys::none());
        true
    }

    /// Build the keyspace a branch task owns from the keys published last, for the branch lifetime
    /// `incarnation`.
    ///
    /// The keys follow the lifetimes of their branch key as [`BranchLifetime::opening`] decides. A
    /// branch continues only from keys its own lifetime published. Keys an earlier lifetime of its
    /// key left behind, in a checkpoint written before the partition removed that branch, are
    /// withdrawn, so nothing reads them as this branch's. Keys of a later lifetime stay as they
    /// are: a unit restored from a branch list saved before the key's present branch began finds
    /// them under the branch that one replaced, and the present branch continues from them once the
    /// unit follows its partition. Unparametrized work names no lifetime, and no partition removes
    /// it, so it continues from the keys it finds.
    pub(super) fn keyspace(state: &Arc<Self>, incarnation: u64) -> DeduplicatorKeyspace {
        let incarnation = state.placement.branch_key.as_ref().map(|_| incarnation);
        let published = state.generations.load();
        let mut recent_keys = ExpiryMap::new();
        match BranchLifetime::new(incarnation).opening(published.value.lifetime()) {
            StateOpening::Continue => {
                for published_key in &published.value.keys {
                    // Published keys come from one keyspace or one decoded snapshot, and each of
                    // those holds a key once, so every key is new to the keyspace rebuilt from them.
                    recent_keys.insert_shared(published_key.key.clone(), published_key.seen_at);
                }
            }
            StateOpening::Withdraw => {
                state.withdraw_keys();
            }
            StateOpening::Leave => {}
        }
        let mut keyspace = DeduplicatorKeyspace {
            state: state.clone(),
            incarnation,
            index_memory: state.held_state.as_ref().map(|line| line.hold(0)),
            index_capacity: 0,
            recent_keys,
        };
        keyspace.measure_index();
        keyspace
    }

    /// The keys a keyspace holds, oldest first, each shared with that keyspace.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the retained expiry map supplies its snapshot iterator for \
                                   one published generation")
    )]
    pub(super) fn published_keys(
        recent_keys: &ExpiryMap<DeduplicatorKey, Timestamp>,
    ) -> Vec<PublishedDeduplicatorKey> {
        let mut published = Vec::with_capacity(recent_keys.len());
        for (key, seen_at) in recent_keys.iter_shared() {
            published.push(PublishedDeduplicatorKey {
                key: key.clone(),
                seen_at: *seen_at,
            });
        }
        published
    }

    /// Encode the keys published last, stamped with the revision they stand at.
    pub(super) fn latest_snapshot(
        &self,
    ) -> Result<PersistedRuntimeStateEntry, Report<RuntimePersistenceError>> {
        let published = self.generations.load();
        self.snapshot_of(&published)
    }

    /// Encode the keys published last when their revision is after `after_lsm`. A requester that
    /// already holds that revision costs no encode.
    pub(super) fn snapshot_after(
        &self,
        after_lsm: Option<u64>,
    ) -> Result<Option<PersistedRuntimeStateEntry>, Report<RuntimePersistenceError>> {
        let Some(published) = self.generations.load_after(after_lsm) else {
            return Ok(None);
        };
        Ok(Some(self.snapshot_of(&published)?))
    }

    fn snapshot_of(
        &self,
        published: &Generation<PublishedKeys>,
    ) -> Result<PersistedRuntimeStateEntry, Report<RuntimePersistenceError>> {
        Ok(PersistedRuntimeStateEntry {
            lineage: self.placement.checkpoint_lineage.current(),
            lsm: published.revision,
            payload: encode_deduplicator_snapshot(&published.value)?,
        })
    }
}

impl BranchSnapshotCodec for DeduplicatorSnapshotCodec {
    type Published = PublishedKeys;

    async fn persist_after(
        state: &ReplicatedDeduplicatorState,
        after_lsm: u64,
        store: &Arc<RuntimeStateStore>,
        _executor: &Executor,
        _staging: &SnapshotStaging,
    ) -> RuntimeStateResult<Option<u64>> {
        let snapshot = state
            .snapshot_after(Some(after_lsm))
            .change_context(RuntimeStateOperationError::Persistence)?;
        let Some(snapshot) = snapshot else {
            return Ok(None);
        };
        store
            .persist_captured_snapshot(&state.placement, &snapshot)
            .change_context(RuntimeStateOperationError::Persistence)?;
        Ok(Some(snapshot.lsm))
    }
}

impl Generation<PublishedKeys> {
    /// What the branch keeps in memory for its keys beside the keys themselves: the list it
    /// published and the index it looks a key up in.
    pub(super) fn index_bytes(&self) -> u64 {
        self.owner_bytes
            .checked_add(published_slots(self.value.keys.capacity()))
            .assured("what one branch keeps in memory fits the address space")
    }
}

fn published_slots(capacity: usize) -> u64 {
    super::state_memory::slots::<PublishedDeduplicatorKey>(capacity)
}

impl DeduplicatorKeyspace {
    fn measure_index(&mut self) {
        if let Some(memory) = &mut self.index_memory {
            let entries = ExpiryMap::<DeduplicatorKey, Timestamp>::ENTRY_ALLOCATION_BYTES;
            // Removing entries can create tombstones while leaving the same table allocated.
            self.index_capacity = self.index_capacity.max(self.recent_keys.index_capacity());
            let index = crate::std_collection_memory::hash_set_bytes::<(
                Arc<DeduplicatorKey>,
                Arc<()>,
            )>(self.index_capacity)
            .assured("the resident expiry index fits in memory");
            let bytes = super::state_memory::slots::<u8>(entries * self.recent_keys.len());
            memory.resize(index + bytes);
        }
    }

    pub(super) fn state(&self) -> &Arc<ReplicatedDeduplicatorState> {
        &self.state
    }

    fn prune_expired(&mut self, now: Timestamp, max_time: Duration) {
        let before = self.recent_keys.len();
        while let Some((_, seen_at)) = self.recent_keys.oldest() {
            if checked_add_duration_to_timestamp(*seen_at, max_time) > now {
                break;
            }
            self.recent_keys.remove_oldest();
        }
        if self.recent_keys.len() != before {
            self.state.generations.mark_live_dirty();
        }
    }

    pub(super) fn reserve_new_key(
        &mut self,
        key: DeduplicatorKey,
        seen_at: Timestamp,
        max_time: Duration,
    ) -> bool {
        self.prune_expired(seen_at, max_time);
        let inserted = self
            .recent_keys
            .insert(key.account(self.state.held_state.as_ref()), seen_at);
        self.measure_index();
        if inserted {
            self.state.generations.mark_live_dirty();
        }
        inserted
    }

    /// Admits one batch's rows in row order, every one seen at `seen_at`. A row whose key is held
    /// within `max_time` is a repeat, and one whose key is not reserves it, so a later row of the
    /// batch with an equal key is its repeat. A row without a key reserves nothing and is compared
    /// with nothing, so every other row is admitted as if it were absent.
    pub(super) fn admit(
        &mut self,
        keys: Vec<AdmittedKey>,
        seen_at: Timestamp,
        max_time: Duration,
    ) -> BatchAdmission {
        let mut rows = Vec::with_capacity(keys.len());
        let mut reserved = Vec::new();
        for key in keys {
            let AdmittedKey::Computed(key) = key else {
                rows.push(RowAdmission::Failed);
                continue;
            };
            if self.reserve_new_key(key.clone(), seen_at, max_time) {
                reserved.push(key);
                rows.push(RowAdmission::Forward);
            } else {
                rows.push(RowAdmission::Repeat);
            }
        }
        BatchAdmission { rows, reserved }
    }

    pub(super) fn remove_reserved_keys(&mut self, keys: &[DeduplicatorKey]) {
        if keys.is_empty() {
            return;
        }
        for key in keys {
            self.recent_keys.remove(key);
        }
        self.measure_index();
        self.state.generations.mark_live_dirty();
    }

    /// Publish the keys the branch remembers at `now`, and return that publication, for a statement
    /// that judges them outside the branch's task.
    pub(super) fn capture(
        &mut self,
        now: Timestamp,
        max_time: Duration,
    ) -> StdArc<Generation<PublishedKeys>> {
        self.prune_expired(now, max_time);
        self.measure_index();
        self.publish();
        self.state.generations.load()
    }

    /// Forget the keys of the publication `captured` that `selected` marks, publish what is left,
    /// and return how many keys went.
    ///
    /// A key the branch has forgotten since then is not counted. A key that expired since then and
    /// that a newer row brought back is that row's: it stays.
    pub(super) async fn forget(
        &mut self,
        captured: &Generation<PublishedKeys>,
        selected: &BooleanBuffer,
    ) -> u64 {
        // The branch may be stopped between two of the units below, so its keys count as changed
        // from the first one on.
        self.state.generations.mark_live_dirty();
        let mut units = CooperativeUnits::new();
        let mut forgotten = 0_u64;
        for position in selected.set_indices() {
            units.item().await;
            let key = &captured
                .value
                .keys
                .get(position)
                .assured("a selection has one bit for each key of the publication it was judged on")
                .key;
            let Some((held, _)) = self.recent_keys.get_shared(key) else {
                continue;
            };
            if !Arc::ptr_eq(held, key) {
                continue;
            }
            self.recent_keys.remove(key);
            forgotten = forgotten
                .checked_add(1)
                .assured("a branch holds fewer than 2^64 keys");
        }
        self.measure_index();
        self.publish();
        forgotten
    }

    /// Forget every key the branch remembers at `now`, publish that none is left, and return how
    /// many keys went.
    pub(super) async fn forget_all(&mut self, now: Timestamp, max_time: Duration) -> u64 {
        self.prune_expired(now, max_time);
        if self.recent_keys.is_empty() {
            self.measure_index();
            self.publish();
            return 0;
        }
        // The branch may be stopped between two of the units below, so its keys count as changed
        // from the first one on.
        self.state.generations.mark_live_dirty();
        let mut units = CooperativeUnits::new();
        let mut forgotten = 0_u64;
        while self.recent_keys.remove_oldest().is_some() {
            units.item().await;
            forgotten = forgotten
                .checked_add(1)
                .assured("a branch holds fewer than 2^64 keys");
        }
        // An emptied map keeps the table it grew to; a new one gives that memory back.
        self.recent_keys = ExpiryMap::new();
        self.index_capacity = 0;
        self.measure_index();
        self.publish();
        forgotten
    }

    /// Publish the keys this branch holds when they changed after the last publication.
    ///
    /// Publishing shares every key with the keyspace instead of copying it, and nothing outside this
    /// task reads the keyspace itself, so a reservation never waits for a snapshot or a replica.
    pub(super) fn publish(&self) {
        if !self.state.generations.is_live_dirty() {
            return;
        }
        let published = ReplicatedDeduplicatorState::published_keys(&self.recent_keys);
        let held = self
            .state
            .held_state
            .as_ref()
            .map(|line| line.hold(published_slots(published.capacity())));
        let index = match &self.index_memory {
            Some(memory) => memory.bytes(),
            None => 0,
        };
        let published = PublishedKeys {
            incarnation: self.incarnation,
            keys: published,
        };
        self.state.publish_with_memory(published, held, index);
    }

    /// The lifetime of the branch key this keyspace belongs to.
    fn lifetime(&self) -> BranchLifetime {
        BranchLifetime::new(self.incarnation)
    }

    /// Begin with a branch the partition has just created. Every other lifetime of its key has
    /// ended, so keys one of them left behind are withdrawn, also those under a higher number: a
    /// partition that lost its branches numbers them anew ([`BranchLifetime::beginning`]).
    pub(super) fn begin_with_branch(&mut self) {
        let beginning = self
            .lifetime()
            .beginning(self.state.generations.load().value.lifetime());
        if let StateOpening::Withdraw = beginning {
            self.state.withdraw_keys();
        }
    }

    /// End with the branch the partition removed: drop every key, and publish that none is left.
    ///
    /// The publication takes the next revision, so it replaces every copy of the keys this node
    /// saved or offered to a replica, and the next lifetime of the branch key publishes after it.
    /// Keys a later lifetime of the branch key published are not this branch's to withdraw
    /// ([`BranchLifetime::removal`]).
    pub(super) fn remove_with_branch(&mut self) {
        self.recent_keys = ExpiryMap::new();
        self.index_capacity = 0;
        self.measure_index();
        self.state.generations.discard_live_changes();
        let removal = self
            .lifetime()
            .removal(self.state.generations.load().value.lifetime());
        if let StateRemoval::Withdraw = removal {
            self.state.withdraw_keys();
        }
    }
}

pub(super) fn encode_deduplicator_snapshot(
    published: &PublishedKeys,
) -> error_stack::Result<Vec<u8>, RuntimePersistenceError> {
    let PublishedKeys { incarnation, keys } = published;
    let mut entries = Vec::with_capacity(keys.len());
    for published in keys {
        entries.push(DeduplicatorEntrySnapshot {
            key: DeduplicatorKeySnapshot::from(published.key.as_ref()),
            seen_at: published.seen_at,
        });
    }
    let snapshot = DeduplicatorSnapshot {
        incarnation: *incarnation,
        entries,
    };
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot)
        .change_context(RuntimePersistenceError::EncodeState)?;
    let capacity = SNAPSHOT_HEADER
        .len()
        .checked_add(bytes.len())
        .assured("a Vec snapshot is bounded by isize::MAX, and its 16-byte header fits in usize");
    let mut payload = Vec::with_capacity(capacity);
    payload.extend_from_slice(SNAPSHOT_HEADER);
    payload.extend_from_slice(&bytes);
    Ok(payload)
}

#[cfg(test)]
pub(super) fn decode_deduplicator_snapshot(
    payload: &[u8],
) -> error_stack::Result<SavedKeys, RuntimePersistenceError> {
    decode_keys(payload, None)
}

fn validated_key_archive(
    payload: &[u8],
) -> error_stack::Result<&ArchivedDeduplicatorSnapshot, RuntimePersistenceError> {
    let archive = payload
        .strip_prefix(SNAPSHOT_HEADER)
        .ok_or_else(|| Report::new(RuntimePersistenceError::InvalidDeduplicatorSnapshotHeader))?;
    let mut validator = Validator::new(
        ArchiveValidator::with_max_depth(archive, Some(SNAPSHOT_ARCHIVE_DEPTH)),
        SharedValidator::new(),
    );
    access_with_context::<ArchivedDeduplicatorSnapshot, _, ArchiveError>(archive, &mut validator)
        .change_context(RuntimePersistenceError::DecodeState)
}

fn decode_keys(
    payload: &[u8],
    line: Option<&nervix_execution::HeldLine>,
) -> error_stack::Result<SavedKeys, RuntimePersistenceError> {
    let snapshot =
        rkyv::deserialize::<DeduplicatorSnapshot, ArchiveError>(validated_key_archive(payload)?)
            .change_context(RuntimePersistenceError::DecodeState)?;
    let mut recent_keys = ExpiryMap::new();
    for entry in snapshot.entries {
        let key = DeduplicatorKey::from(entry.key).account(line);
        if !recent_keys.insert(key, entry.seen_at) {
            return Err(StoredStateIssue::DuplicateDeduplicatorKey.decode_failure());
        }
    }
    Ok(SavedKeys {
        incarnation: snapshot.incarnation,
        recent_keys,
    })
}

/// One key part of any kind a deduplicator key holds, floats of any bit pattern included.
#[cfg(test)]
fn generated_key_part(arbitrary: &mut nervix_arbitrary::Arbitrary<'_>) -> ReorderKeyPart {
    generated_key_part_at_depth(arbitrary, 2)
}

#[cfg(test)]
fn generated_key_part_at_depth(
    arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
    depth: usize,
) -> ReorderKeyPart {
    let kind = arbitrary.entropy().byte() % if depth == 0 { 11 } else { 12 };
    match kind {
        0 => ReorderKeyPart::Null,
        1 => ReorderKeyPart::Boolean(arbitrary.entropy().flag()),
        2 => ReorderKeyPart::Int64(arbitrary.entropy().any_i64()),
        3 => ReorderKeyPart::UInt64(arbitrary.entropy().any_u64()),
        4 => ReorderKeyPart::Float64(OrderedFloat(f64::from_bits(arbitrary.entropy().any_u64()))),
        5 => ReorderKeyPart::Utf8(arbitrary.string()),
        6 => ReorderKeyPart::Bytes(arbitrary.string().into_bytes()),
        7 => ReorderKeyPart::Datetime(arbitrary.entropy().any_i64()),
        8 => ReorderKeyPart::Duration(arbitrary.entropy().any_i64()),
        9 => {
            let bytes = std::array::from_fn(|_| arbitrary.entropy().byte());
            ReorderKeyPart::Float32(OrderedFloat(f32::from_le_bytes(bytes)))
        }
        10 => {
            let decimal = arbitrary.decimal_type();
            ReorderKeyPart::Decimal(Box::new(arbitrary.decimal_value(decimal).unscaled()))
        }
        _ => ReorderKeyPart::List(
            arbitrary.records(|value| generated_key_part_at_depth(value, depth - 1)),
        ),
    }
}

/// Whether two key parts hold the same kind and the same bits, floats compared by bit pattern.
#[cfg(test)]
fn same_key_part(left: &ReorderKeyPart, right: &ReorderKeyPart) -> bool {
    match (left, right) {
        (ReorderKeyPart::Float64(left), ReorderKeyPart::Float64(right)) => {
            left.into_inner().to_bits() == right.into_inner().to_bits()
        }
        (ReorderKeyPart::Float32(left), ReorderKeyPart::Float32(right)) => {
            left.into_inner().to_bits() == right.into_inner().to_bits()
        }
        (ReorderKeyPart::List(left), ReorderKeyPart::List(right)) => {
            left.len() == right.len() && left.iter().zip(right).all(|(a, b)| same_key_part(a, b))
        }
        (left, right) => left == right,
    }
}

/// A generated keyspace, built through the keyspace's own insertion so equal keys collapse as they
/// do in a live branch, stores through `stored`, the checkpoint envelope a node keeps it in, and
/// restores every key part bit for bit with its arrival time, in arrival order.
#[cfg(test)]
pub(in crate::runtime) fn assert_generated_keys_survive(
    arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
    stored: impl FnOnce(Vec<u8>) -> Vec<u8>,
) {
    use meticulous::ResultExt as _;

    let mut keys = ExpiryMap::new();
    for _ in 0..arbitrary.entropy().count(3) {
        let parts = arbitrary.records(generated_key_part);
        keys.insert(DeduplicatorKey::new(parts), arbitrary.timestamp());
    }
    let incarnation = arbitrary
        .entropy()
        .flag()
        .then(|| arbitrary.entropy().any_u64());
    let published = PublishedKeys {
        incarnation,
        keys: ReplicatedDeduplicatorState::published_keys(&keys),
    };
    let payload =
        encode_deduplicator_snapshot(&published).assured("a bounded generated keyspace encodes");
    let SavedKeys {
        incarnation: restored_incarnation,
        recent_keys: restored,
    } = decode_deduplicator_snapshot(&stored(payload))
        .assured("a stored keyspace decodes from its own encoding");
    assert_eq!(restored_incarnation, incarnation);
    assert_eq!(restored.len(), keys.len());
    for ((restored_key, restored_seen), (key, seen)) in restored.iter().zip(keys.iter()) {
        assert_eq!(restored_seen, seen);
        assert_eq!(restored_key.0.len(), key.0.len());
        for (restored_part, part) in restored_key.0.iter().zip(&key.0) {
            assert!(
                same_key_part(restored_part, part),
                "{restored_part:?} {part:?}"
            );
        }
    }
}

/// Arbitrary bytes read as a stored keyspace either fail with the typed header or decode failure,
/// or restore a keyspace that stores back unchanged.
#[cfg(test)]
pub(in crate::runtime) fn assert_key_payload_decodes_typed(payload: &[u8]) {
    use meticulous::ResultExt as _;

    match decode_deduplicator_snapshot(payload) {
        Ok(SavedKeys {
            incarnation,
            recent_keys: keys,
        }) => {
            let published = PublishedKeys {
                incarnation,
                keys: ReplicatedDeduplicatorState::published_keys(&keys),
            };
            let encoded =
                encode_deduplicator_snapshot(&published).assured("a decoded keyspace encodes");
            let SavedKeys {
                incarnation: again_incarnation,
                recent_keys: again,
            } = decode_deduplicator_snapshot(&encoded).assured("a re-encoded keyspace decodes");
            assert_eq!(again_incarnation, incarnation);
            assert_eq!(again.len(), keys.len());
            for ((again_key, again_seen), (key, seen)) in again.iter().zip(keys.iter()) {
                assert_eq!(again_seen, seen);
                assert_eq!(again_key.0.len(), key.0.len());
                for (again_part, part) in again_key.0.iter().zip(&key.0) {
                    assert!(same_key_part(again_part, part), "{again_part:?} {part:?}");
                }
            }
        }
        Err(error) => assert!(
            matches!(
                error.current_context(),
                RuntimePersistenceError::InvalidDeduplicatorSnapshotHeader
                    | RuntimePersistenceError::DecodeState
            ),
            "{error:?}"
        ),
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::time::Duration;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_arbitrary::Entropy;
    use nervix_expiry_map::ExpiryMap;
    use nervix_models::{DomainName, ModelKind, ModelName, SchemaFingerprint, Timestamp};
    use nervix_primitives::sync::Arc;
    use nonzero_ext::nonzero;
    use ordered_float::OrderedFloat;

    use super::{
        AdmittedKey, DeduplicatorKey, DeduplicatorKeyPartSnapshot, DeduplicatorKeyspace,
        PublishedKeys, ReorderKeyPart, ReplicatedDeduplicatorState, RowAdmission,
        RuntimeStatePlacement, decode_deduplicator_snapshot, encode_deduplicator_snapshot,
    };
    use crate::runtime::{BranchKey, RuntimeState, test_fixtures::string_branch_key};

    const MAX_TIME: Duration = Duration::from_secs(600);

    /// A text and bytes were the widest payloads of a key part before a `DECIMAL` joined it, in
    /// memory and archived, so an enum of the widest two has the size a key part had.
    #[test]
    fn a_decimal_makes_no_key_part_larger() {
        let in_memory = size_of::<Result<String, Vec<u8>>>();
        assert_eq!(size_of::<ReorderKeyPart>(), in_memory);
        assert_eq!(size_of::<DeduplicatorKeyPartSnapshot>(), in_memory);
        assert_eq!(
            size_of::<rkyv::Archived<DeduplicatorKeyPartSnapshot>>(),
            size_of::<rkyv::Archived<Result<i64, String>>>()
        );
    }

    fn empty_state() -> Arc<ReplicatedDeduplicatorState> {
        state_of(None)
    }

    /// The state of the branch `branch_key` names, or of unparametrized work, before anything was
    /// published in it.
    fn state_of(branch_key: Option<BranchKey>) -> Arc<ReplicatedDeduplicatorState> {
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: DomainName::parse("test").assured("the domain name is well formed"),
            state: RuntimeState::Deduplicator {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Deduplicator,
            identifier: ModelName::parse("dedup_orders").assured("the identifier is well formed"),
            unit: nervix_models::Unit::SINGLE,
            branch_key,
        };
        Arc::new(
            ReplicatedDeduplicatorState::new(placement, None)
                .assured("an empty deduplicator state has nothing to decode"),
        )
    }

    fn key(value: &str) -> DeduplicatorKey {
        DeduplicatorKey::new(vec![ReorderKeyPart::Utf8(value.to_string())])
    }

    /// What unparametrized work that holds `keys` publishes.
    fn unparametrized_keys(keys: &ExpiryMap<DeduplicatorKey, Timestamp>) -> PublishedKeys {
        PublishedKeys {
            incarnation: None,
            keys: ReplicatedDeduplicatorState::published_keys(keys),
        }
    }

    /// The partition removed the branch: its keys go, and the publication that says so takes the
    /// next revision, so it replaces every copy that still holds them.
    #[test]
    fn a_removed_branch_publishes_that_no_key_is_left() {
        let state = state_of(string_branch_key("tenant", "acme"));
        let mut keyspace = ReplicatedDeduplicatorState::keyspace(&state, 4);
        assert!(keyspace.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(1), MAX_TIME));
        keyspace.publish();
        assert!(keyspace.reserve_new_key(key("txn-2"), Timestamp::from_unix_nanos(2), MAX_TIME));

        keyspace.remove_with_branch();

        let left = state.generations.load();
        assert_eq!(left.revision, 2);
        assert!(left.value.keys.is_empty());
        assert_eq!(left.value.incarnation, None);
        assert!(
            !state.generations.is_live_dirty(),
            "a key the branch never published is published after its removal"
        );
        keyspace.publish();
        assert_eq!(
            state.generations.load().revision,
            2,
            "the branch task's last publication brought the removed branch back"
        );
        let saved = state.latest_snapshot().assured("an empty keyspace encodes");
        let saved = decode_deduplicator_snapshot(&saved.payload)
            .assured("the last checkpoint of a removed branch decodes");
        assert_eq!(saved.incarnation, None);
        assert_eq!(saved.recent_keys.len(), 0);
    }

    /// Nothing outside the branch task ever held a key of this branch, so its removal replaces no
    /// copy and writes nothing.
    #[test]
    fn a_removed_branch_that_published_no_key_publishes_nothing() {
        let state = state_of(string_branch_key("tenant", "acme"));
        let mut keyspace = ReplicatedDeduplicatorState::keyspace(&state, 4);
        assert!(keyspace.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(1), MAX_TIME));

        keyspace.remove_with_branch();
        keyspace.publish();

        assert_eq!(state.generations.load().revision, 0);
        assert!(!state.generations.is_live_dirty());
    }

    /// A checkpoint of an earlier lifetime can outlive it: its node ended before the branch's last
    /// checkpoint was written, or a replica copied it before the removal. The key's next branch
    /// never reads it, and a branch that continues the same lifetime still does.
    #[test]
    fn a_branch_continues_only_from_the_keys_of_its_own_lifetime() {
        let branch = string_branch_key("tenant", "acme");
        let first = state_of(branch.clone());
        let mut keyspace = ReplicatedDeduplicatorState::keyspace(&first, 4);
        assert!(keyspace.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(1), MAX_TIME));
        keyspace.publish();
        let saved = first
            .latest_snapshot()
            .assured("a bounded keyspace encodes");
        let reopened = || {
            Arc::new(
                ReplicatedDeduplicatorState::new(first.placement.clone(), Some(saved.clone()))
                    .assured("the saved keyspace decodes"),
            )
        };

        let same = reopened();
        let mut continued = ReplicatedDeduplicatorState::keyspace(&same, 4);
        assert!(!continued.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(2), MAX_TIME));
        assert_eq!(same.generations.load().revision, saved.lsm);

        let next = reopened();
        let mut returned = ReplicatedDeduplicatorState::keyspace(&next, 5);
        let withdrawn = next.generations.load();
        assert!(
            withdrawn.value.keys.is_empty(),
            "a reader finds the earlier lifetime's keys under the new branch"
        );
        assert!(withdrawn.revision > saved.lsm);
        assert!(returned.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(2), MAX_TIME));
        returned.publish();
        let published = next.generations.load();
        assert_eq!(published.value.incarnation, Some(5));
        assert!(published.revision > withdrawn.revision);
    }

    /// A unit that restores a branch list saved before its key's present branch began opens the
    /// branch that one replaced. The keys the present branch saved stay through that branch's
    /// opening and its removal, and the present branch continues from them.
    #[test]
    fn a_branch_a_stale_branch_list_restores_leaves_the_keys_of_the_branch_that_replaced_it() {
        let state = state_of(string_branch_key("tenant", "acme"));
        let mut present = ReplicatedDeduplicatorState::keyspace(&state, 5);
        assert!(present.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(1), MAX_TIME));
        present.publish();
        drop(present);

        let mut replaced = ReplicatedDeduplicatorState::keyspace(&state, 4);
        assert_eq!(
            replaced.recent_keys.len(),
            0,
            "a branch reads the keys of the branch that replaced it as its own"
        );
        replaced.publish();
        replaced.remove_with_branch();
        replaced.publish();
        drop(replaced);

        let mut present = ReplicatedDeduplicatorState::keyspace(&state, 5);
        assert!(
            !present.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(2), MAX_TIME),
            "the removal of an earlier lifetime cost the present branch its keys"
        );
        assert_eq!(state.generations.load().revision, 1);
    }

    /// A branch its partition has just created follows every other lifetime of its key, whatever
    /// their numbers: a partition that lost its branches numbers them anew.
    #[test]
    fn a_branch_its_partition_has_just_created_withdraws_every_other_lifetimes_keys() {
        for other in [4, 6] {
            let state = state_of(string_branch_key("tenant", "acme"));
            let mut earlier = ReplicatedDeduplicatorState::keyspace(&state, other);
            assert!(earlier.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(1), MAX_TIME));
            earlier.publish();
            drop(earlier);

            let mut created = ReplicatedDeduplicatorState::keyspace(&state, 5);
            created.begin_with_branch();
            assert!(state.generations.load().value.keys.is_empty());
            assert!(created.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(2), MAX_TIME));
        }
    }

    /// No partition removes unparametrized work, so a run that numbers its one branch anew, as after
    /// a crash that lost the lifecycle, still continues from the keys it saved.
    #[test]
    fn unparametrized_work_continues_from_its_keys_whatever_its_incarnation() {
        let state = empty_state();
        let mut first = ReplicatedDeduplicatorState::keyspace(&state, 4);
        assert!(first.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(1), MAX_TIME));
        first.publish();
        drop(first);

        let mut next = ReplicatedDeduplicatorState::keyspace(&state, 5);
        next.begin_with_branch();
        assert!(!next.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(2), MAX_TIME));
    }

    #[test]
    fn typed_deduplicator_keys_round_trip_without_string_collisions() {
        let numeric = DeduplicatorKey::new(vec![
            ReorderKeyPart::UInt64(1),
            ReorderKeyPart::Float64(OrderedFloat(1.5)),
            ReorderKeyPart::Null,
        ]);
        let text = DeduplicatorKey::new(vec![
            ReorderKeyPart::Utf8("1".to_string()),
            ReorderKeyPart::Float64(OrderedFloat(1.5)),
            ReorderKeyPart::Null,
        ]);
        let binary = DeduplicatorKey::new(vec![ReorderKeyPart::Bytes(vec![0, 255])]);
        assert_ne!(numeric, text);
        assert_ne!(text, binary);

        let mut keys = ExpiryMap::new();
        keys.insert(numeric.clone(), Timestamp::from_unix_nanos(10));
        keys.insert(text.clone(), Timestamp::from_unix_nanos(20));
        keys.insert(binary.clone(), Timestamp::from_unix_nanos(30));

        let encoded = encode_deduplicator_snapshot(&unparametrized_keys(&keys))
            .assured("the current key variants serialize into a snapshot");
        let decoded = decode_deduplicator_snapshot(&encoded)
            .assured("the snapshot just encoded has the current header and archive shape")
            .recent_keys;

        assert_eq!(decoded.get(&numeric), Some(&Timestamp::from_unix_nanos(10)));
        assert_eq!(decoded.get(&text), Some(&Timestamp::from_unix_nanos(20)));
        assert_eq!(decoded.get(&binary), Some(&Timestamp::from_unix_nanos(30)));
    }

    #[test]
    fn pruning_removes_the_expired_prefix_without_disturbing_newer_keys() {
        let first = key("first");
        let second = key("second");
        let third = key("third");
        let mut keyspace = ReplicatedDeduplicatorState::keyspace(&empty_state(), 1);
        assert!(
            keyspace
                .recent_keys
                .insert(first.clone(), Timestamp::from_unix_nanos(10))
        );
        assert!(
            keyspace
                .recent_keys
                .insert(second.clone(), Timestamp::from_unix_nanos(20))
        );
        assert!(
            keyspace
                .recent_keys
                .insert(third.clone(), Timestamp::from_unix_nanos(30))
        );

        keyspace.prune_expired(Timestamp::from_unix_nanos(25), Duration::from_nanos(10));

        assert!(!keyspace.recent_keys.contains_key(&first));
        assert!(keyspace.recent_keys.contains_key(&second));
        assert!(keyspace.recent_keys.contains_key(&third));
        assert_eq!(
            keyspace.recent_keys.oldest(),
            Some((&second, &Timestamp::from_unix_nanos(20)))
        );
    }

    #[test]
    fn restored_key_expires_at_its_original_three_minute_deadline() {
        let original = key("payment");
        let seen_at = Timestamp::from_unix_nanos(1_000_000_000);
        let mut keys = ExpiryMap::new();
        assert!(keys.insert(original.clone(), seen_at));
        let encoded = encode_deduplicator_snapshot(&unparametrized_keys(&keys))
            .assured("the live keyspace encodes");
        let restored = decode_deduplicator_snapshot(&encoded)
            .assured("the keyspace restores")
            .recent_keys;
        assert_eq!(restored.get(&original), Some(&seen_at));

        let mut keyspace = super::DeduplicatorKeyspace {
            state: empty_state(),
            incarnation: None,
            recent_keys: restored,
            index_memory: None,
            index_capacity: 0,
        };
        let max_time = Duration::from_secs(180);
        let before_deadline = Timestamp::from_unix_nanos(180_999_999_999);
        let at_deadline = Timestamp::from_unix_nanos(181_000_000_000);
        assert!(!keyspace.reserve_new_key(original.clone(), before_deadline, max_time));
        assert_eq!(keyspace.recent_keys.get(&original), Some(&seen_at));
        assert!(keyspace.reserve_new_key(original.clone(), at_deadline, max_time));
        assert_eq!(keyspace.recent_keys.get(&original), Some(&at_deadline));
    }

    /// The snapshot task, replicas and ownership handoff read the keys a branch published for as
    /// long as encoding them takes. The branch keeps reserving keys meanwhile, and the keys they
    /// read stay the generation they loaded.
    #[test]
    fn a_key_reservation_proceeds_while_a_snapshot_reads_the_published_keys() {
        let state = empty_state();
        let mut keyspace = ReplicatedDeduplicatorState::keyspace(&state, 1);
        assert!(keyspace.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(1), MAX_TIME));
        keyspace.publish();
        let snapshot_read = state.generations.load();

        assert!(keyspace.reserve_new_key(key("txn-2"), Timestamp::from_unix_nanos(2), MAX_TIME));
        keyspace.publish();

        assert_eq!(snapshot_read.revision, 1);
        assert_eq!(
            snapshot_read.value.keys.len(),
            1,
            "a later reservation changed the keys a snapshot was reading"
        );
        let latest = state.generations.load();
        assert_eq!(latest.revision, 2);
        assert_eq!(latest.value.keys.len(), 2);
        assert!(
            Arc::ptr_eq(&snapshot_read.value.keys[0].key, &latest.value.keys[0].key),
            "publishing copied a key the keyspace already shared"
        );
    }

    /// A branch task publishes its keys when it stops, and the next task for the branch restores
    /// them, so a key reserved before the stop is still a duplicate after it.
    #[test]
    fn the_next_keyspace_for_a_branch_restores_the_published_keys() {
        let state = empty_state();
        let mut stopping = ReplicatedDeduplicatorState::keyspace(&state, 1);
        assert!(stopping.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(1), MAX_TIME));
        assert!(stopping.reserve_new_key(key("txn-2"), Timestamp::from_unix_nanos(2), MAX_TIME));
        stopping.remove_reserved_keys(&[key("txn-2")]);
        stopping.publish();
        let published_revision = state.generations.load().revision;
        stopping.publish();
        assert_eq!(
            state.generations.load().revision,
            published_revision,
            "publishing an unchanged keyspace stamped a new revision"
        );
        drop(stopping);

        let mut next = ReplicatedDeduplicatorState::keyspace(&state, 1);
        assert!(!next.reserve_new_key(key("txn-1"), Timestamp::from_unix_nanos(3), MAX_TIME));
        assert!(next.reserve_new_key(key("txn-2"), Timestamp::from_unix_nanos(3), MAX_TIME));
    }

    /// The value one generated key part holds at a position.
    #[derive(Debug, Clone, Copy)]
    enum GeneratedPartKind {
        Integer,
        Text,
        List,
    }

    /// One generated row's key: a part that cannot be computed in about one row of four, and
    /// otherwise a null or one of three values at every position, so that equal keys, null parts
    /// included, recur within a run.
    fn generated_admitted_key(
        entropy: &mut Entropy<'_>,
        part_kinds: &[GeneratedPartKind],
    ) -> AdmittedKey {
        if entropy.byte().is_multiple_of(4) {
            return AdmittedKey::Failed;
        }
        let mut parts = Vec::with_capacity(part_kinds.len());
        for kind in part_kinds {
            let value = entropy.byte() % 4;
            if value == 0 {
                parts.push(ReorderKeyPart::Null);
                continue;
            }
            let part = match kind {
                GeneratedPartKind::Integer => ReorderKeyPart::Int64(i64::from(value)),
                GeneratedPartKind::Text => ReorderKeyPart::Utf8(format!("order-{value}")),
                GeneratedPartKind::List => ReorderKeyPart::List(match value {
                    1 => Vec::new(),
                    2 => vec![ReorderKeyPart::List(vec![ReorderKeyPart::Int64(1)])],
                    _ => vec![ReorderKeyPart::List(vec![ReorderKeyPart::Int64(2)])],
                }),
            };
            parts.push(part);
        }
        AdmittedKey::Computed(DeduplicatorKey::new(parts))
    }

    /// One key a keyspace holds, and when it was first seen.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct HeldKey {
        key: DeduplicatorKey,
        seen_at_nanos: i64,
    }

    /// What admitting one batch decided, by the reference.
    struct ReferenceAdmission {
        rows: Vec<RowAdmission>,
        reserved: Vec<DeduplicatorKey>,
    }

    /// The deduplication contract, kept apart from the keyspace it checks: a key is held from the
    /// time it was first seen until `MAX TIME` later, a row whose key is held is a repeat, a row
    /// whose key is not holds it from then on, and a row without a key changes nothing.
    ///
    /// The keys are generated from at most 64 distinct values, so a scan of the held keys is
    /// bounded.
    struct ReferenceKeyspace {
        max_time_nanos: i64,
        held: Vec<HeldKey>,
    }

    impl ReferenceKeyspace {
        fn held_at(&self, now_nanos: i64) -> Vec<HeldKey> {
            let mut held = Vec::new();
            for key in &self.held {
                if self.holds(key, now_nanos) {
                    held.push(key.clone());
                }
            }
            held
        }

        fn holds(&self, key: &HeldKey, now_nanos: i64) -> bool {
            let expires_at = key
                .seen_at_nanos
                .checked_add(self.max_time_nanos)
                .assured("generated times stay far below the nanosecond range");
            expires_at > now_nanos
        }

        fn admit(&mut self, keys: &[AdmittedKey], now_nanos: i64) -> ReferenceAdmission {
            let mut rows = Vec::with_capacity(keys.len());
            let mut reserved = Vec::new();
            for key in keys {
                let AdmittedKey::Computed(key) = key else {
                    rows.push(RowAdmission::Failed);
                    continue;
                };
                self.held = self.held_at(now_nanos);
                let mut repeat = false;
                for held in &self.held {
                    if held.key == *key {
                        repeat = true;
                    }
                }
                if repeat {
                    rows.push(RowAdmission::Repeat);
                    continue;
                }
                self.held.push(HeldKey {
                    key: key.clone(),
                    seen_at_nanos: now_nanos,
                });
                reserved.push(key.clone());
                rows.push(RowAdmission::Forward);
            }
            ReferenceAdmission { rows, reserved }
        }

        fn give_back(&mut self, reserved: &[DeduplicatorKey]) {
            let mut kept = Vec::with_capacity(self.held.len());
            for held in self.held.drain(..) {
                if !reserved.contains(&held.key) {
                    kept.push(held);
                }
            }
            self.held = kept;
        }
    }

    /// Every key `keyspace` stores, in the order it stores them.
    fn stored_keys(keyspace: &DeduplicatorKeyspace) -> Vec<HeldKey> {
        let mut stored = Vec::new();
        for (key, seen_at) in keyspace.recent_keys.iter() {
            stored.push(HeldKey {
                key: key.clone(),
                seen_at_nanos: seen_at.unix_nanos(),
            });
        }
        stored
    }

    /// The keys `keyspace` holds at `now_nanos`, in the order it stores them: those `MAX TIME` has not
    /// passed for. A key whose time passed may stay stored until the next key is reserved.
    fn held_keys(
        keyspace: &DeduplicatorKeyspace,
        now_nanos: i64,
        max_time_nanos: i64,
    ) -> Vec<HeldKey> {
        let reference = ReferenceKeyspace {
            max_time_nanos,
            held: stored_keys(keyspace),
        };
        reference.held_at(now_nanos)
    }

    /// Batches whose rows hold keys, null parts included, or none, separated by advances of the
    /// domain clock across `MAX TIME`, and some of them failing their dispatch: every row is
    /// admitted as the reference decides, a row without a key reserves nothing and is compared with
    /// nothing, so a keyspace that never saw the failed rows decides every other row the same and
    /// stores the same keys, and a failed dispatch gives back exactly the keys its batch reserved.
    #[test]
    fn bolero_keyspace_admits_rows_whose_key_fails_as_if_they_were_absent() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .for_each(|input| {
                let mut entropy = Entropy::new(input);
                let max_time_nanos = entropy.between(1..=20);
                let max_time = Duration::from_nanos(max_time_nanos);
                let max_time_nanos =
                    i64::try_from(max_time_nanos).verified("the generated MAX TIME is at most 20");
                let part_count = entropy.positive_count(nonzero!(2_usize));
                let mut part_kinds = Vec::with_capacity(part_count);
                for _ in 0..part_count {
                    part_kinds.push(entropy.pick([
                        GeneratedPartKind::Integer,
                        GeneratedPartKind::Text,
                        GeneratedPartKind::List,
                    ]));
                }
                let mut keyspace = ReplicatedDeduplicatorState::keyspace(&empty_state(), 1);
                let mut without_failures = ReplicatedDeduplicatorState::keyspace(&empty_state(), 1);
                let mut reference = ReferenceKeyspace {
                    max_time_nanos,
                    held: Vec::new(),
                };
                let mut now_nanos = 1_000_i64;
                for _ in 0..entropy.count(32) {
                    if entropy.byte().is_multiple_of(3) {
                        let advance = i64::from(entropy.byte() % 26);
                        now_nanos = now_nanos
                            .checked_add(advance)
                            .assured("at most 32 advances of at most 25 nanoseconds each");
                        continue;
                    }
                    let row_count = entropy.positive_count(nonzero!(6_usize));
                    let mut keys = Vec::with_capacity(row_count);
                    for _ in 0..row_count {
                        keys.push(generated_admitted_key(&mut entropy, &part_kinds));
                    }
                    let mut present = Vec::with_capacity(row_count);
                    for key in &keys {
                        if let AdmittedKey::Computed(key) = key {
                            present.push(AdmittedKey::Computed(key.clone()));
                        }
                    }
                    let seen_at = Timestamp::from_unix_nanos(now_nanos);

                    let expected = reference.admit(&keys, now_nanos);
                    let admitted = keyspace.admit(keys, seen_at, max_time);
                    assert_eq!(
                        admitted.rows, expected.rows,
                        "every row is admitted by the contract"
                    );
                    assert_eq!(
                        admitted.reserved, expected.reserved,
                        "the batch reserves exactly the keys of its forwarded rows"
                    );
                    let alone = without_failures.admit(present, seen_at, max_time);
                    let mut admitted_present = Vec::with_capacity(admitted.rows.len());
                    for row in &admitted.rows {
                        if *row != RowAdmission::Failed {
                            admitted_present.push(*row);
                        }
                    }
                    assert_eq!(
                        alone.rows, admitted_present,
                        "the rows around one without a key are admitted as if it were absent"
                    );
                    assert_eq!(alone.reserved, admitted.reserved);

                    if entropy.flag() {
                        // The batch's own dispatch failed, so it gives back what it reserved.
                        keyspace.remove_reserved_keys(&admitted.reserved);
                        without_failures.remove_reserved_keys(&alone.reserved);
                        reference.give_back(&expected.reserved);
                    }
                    assert_eq!(
                        held_keys(&keyspace, now_nanos, max_time_nanos),
                        reference.held_at(now_nanos),
                        "the keyspace holds exactly the keys the contract holds"
                    );
                    assert_eq!(
                        stored_keys(&keyspace),
                        stored_keys(&without_failures),
                        "a row without a key leaves the keyspace as it found it"
                    );
                }
            });
    }

    #[test]
    fn a_restored_nested_key_keeps_the_first_float_bits_and_expiry() {
        use std::hash::{DefaultHasher, Hash as _, Hasher as _};

        let key = |zero, nan| {
            DeduplicatorKey::new(vec![ReorderKeyPart::List(vec![
                ReorderKeyPart::Float32(OrderedFloat(zero)),
                ReorderKeyPart::List(vec![ReorderKeyPart::Float64(OrderedFloat(nan))]),
            ])])
        };
        let first = key(-0.0, f64::from_bits(0x7ff8_0000_0000_0001));
        let repeat = key(0.0, f64::from_bits(0x7ff8_0000_0000_0002));
        let hash = |key: &DeduplicatorKey| {
            let mut hasher = DefaultHasher::new();
            key.hash(&mut hasher);
            hasher.finish()
        };
        assert_eq!(first, repeat);
        assert_eq!(hash(&first), hash(&repeat));

        let state = empty_state();
        let mut live = ReplicatedDeduplicatorState::keyspace(&state, 1);
        let max_time = Duration::from_nanos(100);
        assert!(live.reserve_new_key(first.clone(), Timestamp::from_unix_nanos(10), max_time));
        assert!(!live.reserve_new_key(repeat.clone(), Timestamp::from_unix_nanos(80), max_time));
        live.publish();
        let checkpoint = state
            .latest_snapshot()
            .assured("the nested key checkpoint encodes");
        let restored = Arc::new(
            ReplicatedDeduplicatorState::new(state.placement.clone(), Some(checkpoint))
                .assured("the nested key checkpoint restores"),
        );
        let mut keys = ReplicatedDeduplicatorState::keyspace(&restored, 1);
        let (held, seen) = keys
            .recent_keys
            .oldest()
            .assured("the restored key is held");
        assert!(super::same_key_part(&held.parts()[0], &first.parts()[0]));
        assert_eq!(*seen, Timestamp::from_unix_nanos(10));
        assert!(!keys.reserve_new_key(repeat.clone(), Timestamp::from_unix_nanos(109), max_time));
        assert!(keys.reserve_new_key(repeat, Timestamp::from_unix_nanos(110), max_time));
    }

    #[test]
    fn a_checkpoint_with_excessive_collection_nesting_is_refused() {
        let mut part = ReorderKeyPart::Null;
        for _ in 0..=super::SNAPSHOT_ARCHIVE_DEPTH.get() {
            part = ReorderKeyPart::List(vec![part]);
        }
        let mut keys = ExpiryMap::new();
        keys.insert(
            DeduplicatorKey::new(vec![part]),
            Timestamp::from_unix_nanos(1),
        );
        let snapshot = encode_deduplicator_snapshot(&unparametrized_keys(&keys))
            .assured("the fixture reaches validation with a complete native archive");
        let failure = decode_deduplicator_snapshot(&snapshot)
            .expect_err("the checkpoint exceeds the supported validation depth");
        assert!(matches!(
            failure.current_context(),
            super::RuntimePersistenceError::DecodeState
        ));
    }

    #[test]
    fn deduplicator_key_program_requires_fields_in_its_schema() {
        let plan = crate::runtime::test_key_plan("INHERIT ALL", &[]);
        let Err(error) = super::compile_deduplicator_key_program(
            &ModelName::parse("dedup_orders").assured("the identifier is well formed"),
            &plan,
            &crate::runtime::test_schema(&[]),
            None,
            nervix_vm::VmSettings::default(),
        ) else {
            panic!("a deduplicator without fields in its key schema must not compile");
        };
        assert_eq!(
            error.current_context().to_string(),
            "deduplicator 'dedup_orders' requires at least one field in its key schema"
        );
    }
}
