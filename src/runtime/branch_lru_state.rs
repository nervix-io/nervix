//! The persisted lifecycle checkpoint for processor branches.
//!
//! Layer: data plane.
//! - **Owns.** Encoding and validating branch keys, last activity, and incarnations in the
//!   lifecycle snapshot, measuring what encoding one takes, and walking a validated stored snapshot
//!   one branch at a time.
//! - **Depends on.** Typed branch identities, timestamps, and the state codec.
//! - **Must not know.** Plexus parsing, graph scheduling, connector protocols, or record payloads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{
    io::Write,
    mem::{MaybeUninit, size_of},
};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_execution::Cancellation;
use nervix_models::{
    BranchWasmState, BranchWasmStates, ModelName, RemoteRuntimeElementValue, RemoteRuntimeField,
    RemoteRuntimeValue, Timestamp,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use thiserror::Error;

use super::{
    BackupBranchLifecycleEntry, BranchKey, BranchSnapshotEntry,
    native_checkpoint_encoding::{
        CancellableEntry, CancellableIterator, IteratorAsVec, scratch_bytes,
    },
};
use crate::runtime_schema::{RemoteFootprint, alignment_padding};

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct BranchLruSnapshotEntry {
    key: nervix_models::RemoteBranchKey,
    last_ingestion_unix_nanos: i64,
    incarnation: u64,
    /// What the lifetime records about WASM guest state, which the lifecycle's owner keeps with
    /// the lifetime: a partition's per-processor generations and recovery budgets, or the
    /// generation a WASM unit's branch runs.
    wasm: BranchWasmStates,
}

impl From<&BranchSnapshotEntry<Option<BranchKey>>> for BranchLruSnapshotEntry {
    fn from(branch: &BranchSnapshotEntry<Option<BranchKey>>) -> Self {
        Self {
            key: BranchKey::to_remote_key(&branch.key),
            last_ingestion_unix_nanos: branch.last_ingestion.unix_nanos(),
            incarnation: branch.incarnation,
            wasm: branch.wasm.clone(),
        }
    }
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct BranchLruSnapshot {
    entries: Vec<BranchLruSnapshotEntry>,
}

/// A serialization view of the current archived lifecycle root.
#[derive(Archive, RkyvSerialize)]
#[rkyv(as = ArchivedBranchLruSnapshot)]
#[rkyv(serialize_bounds(__S: rkyv::ser::Writer + rkyv::ser::Allocator, __S::Error: rkyv::rancor::Source))]
struct StreamingBranchLruSnapshot<'a, I: ExactSizeIterator<Item = BranchLruSnapshotEntry> + Clone> {
    #[rkyv(with = IteratorAsVec<CancellableEntry<'a, BranchLruSnapshotEntry>>, omit_bounds)]
    entries: CancellableIterator<'a, I>,
}

/// Writes the current native shape without retaining converted entries or encoded output.
/// The caller holds the archive's preparation charge, including these bounded resolver and
/// per-entry conversion allocations, for the complete storage job.
pub(super) fn write_branch_lru_snapshot(
    entries: impl ExactSizeIterator<Item = BackupBranchLifecycleEntry> + Clone,
    writer: &mut dyn Write,
    cancellation: &Cancellation,
) -> error_stack::Result<(), BranchLruSnapshotError> {
    let encode_error = || BranchLruSnapshotError::Encode {
        entries: entries.len(),
    };
    let mut nested = 0;
    for (index, entry) in entries.clone().enumerate() {
        cancellation.check().change_context_lazy(encode_error)?;
        if entry.incarnation == 0 {
            return Err(Report::new(BranchLruSnapshotError::Incarnation {
                entry: index,
            }));
        }
        let key = BranchKey::from_remote_key(entry.key)
            .change_context(BranchLruSnapshotError::BranchKey { entry: index })?;
        let fields = BranchKey::to_remote_key(&key);
        nested = nested.max(
            field_scratch(fields.fields().unwrap_or(&[]))
                .ok_or_else(|| Report::new(encode_error()))?,
        );
    }
    let entries = entries.map(|entry| {
        // The immutable input was validated above; both serializer passes reconstruct exactly
        // that entry. Typed normalization preserves the ordinary checkpoint's field ordering.
        let key = BranchKey::from_remote_key(entry.key)
            .verified("every entry of this immutable lifecycle was validated before serialization");
        BranchLruSnapshotEntry {
            key: BranchKey::to_remote_key(&key),
            last_ingestion_unix_nanos: entry.last_ingestion.unix_nanos(),
            incarnation: entry.incarnation,
            // A restored lifecycle starts every branch in its processors' every-branch generation
            // with an unspent budget, as the restored schedule does; an empty record also needs no
            // scratch beyond the key's.
            wasm: BranchWasmStates::none(),
        }
    });
    stream_branch_lru_snapshot(entries, nested, writer, cancellation)
}

/// Streams `entries` into `writer` in the current native shape, byte for byte what
/// [`encode_branch_lru_snapshot`] writes for the same branches. Each entry is converted when it is
/// serialized and again when it is resolved, so one converted entry exists at a time. `nested` is
/// the most serializer scratch the key of any one entry takes.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "each caller's iterator converts the branches of one lifecycle it already holds; \
                  it waits for nothing and acquires nothing"
    )
)]
fn stream_branch_lru_snapshot(
    entries: impl ExactSizeIterator<Item = BranchLruSnapshotEntry> + Clone,
    nested: usize,
    writer: &mut dyn Write,
    cancellation: &Cancellation,
) -> error_stack::Result<(), BranchLruSnapshotError> {
    let count = entries.len();
    let encode_error = || BranchLruSnapshotError::Encode { entries: count };
    let capacity = scratch_bytes::<BranchLruSnapshotEntry>(count, nested)
        .ok_or_else(|| Report::new(encode_error()))?;
    let mut scratch = vec![MaybeUninit::uninit(); capacity];
    let snapshot = StreamingBranchLruSnapshot {
        entries: CancellableIterator {
            cancellation,
            entries,
        },
    };
    rkyv::api::low::to_bytes_in_with_alloc::<_, _, rkyv::rancor::Error>(
        &snapshot,
        rkyv::ser::writer::IoWriter::new(writer),
        rkyv::ser::allocator::SubAllocator::new(&mut scratch),
    )
    .map_err(|error| Report::new(error).change_context(encode_error()))?;
    Ok(())
}

/// What encoding one lifecycle takes, counted from its branches one at a time.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct LifecycleFootprint {
    branches: usize,
    /// What the branches' keys archive to beyond their archived entries.
    archived: u64,
    /// The most serializer resolvers archiving one branch's key holds at once.
    nested: u64,
    /// The most heap one branch's remote key takes while it is built. One is built at a time.
    converted: u64,
}

impl LifecycleFootprint {
    /// Counts one more branch: its key and its WASM record. Nothing when what the lifecycle takes
    /// does not fit a `u64`.
    pub(super) fn add(&mut self, branch: &BranchSnapshotEntry<Option<BranchKey>>) -> Option<()> {
        let key = BranchKey::remote_footprint(&branch.key)?;
        let wasm = wasm_record_footprint(&branch.wasm)?;
        self.branches = self.branches.checked_add(1)?;
        self.archived = self
            .archived
            .checked_add(key.archived)?
            .checked_add(wasm.archived)?;
        // The entry archives its key and then its record, each with the scratch of its own.
        self.nested = self.nested.max(key.resolvers).max(wasm.resolvers);
        // The converted branch holds its remote key and its copy of the record at once.
        let converted = key.heap.checked_add(key.growing)?.checked_add(wasm.heap)?;
        self.converted = self.converted.max(converted);
        Some(())
    }

    /// The encoded lifecycle, at most: the archived root and the archived branches, each behind the
    /// padding that aligns it, and what the branches' keys write beyond them. Nothing when that
    /// does not fit the address space.
    pub(super) fn payload_bytes(&self) -> Option<usize> {
        let root = size_of::<rkyv::Archived<BranchLruSnapshot>>()
            .checked_add(alignment_padding::<rkyv::Archived<BranchLruSnapshot>>())?;
        let branches = self
            .branches
            .checked_mul(size_of::<rkyv::Archived<BranchLruSnapshotEntry>>())?
            .checked_add(alignment_padding::<rkyv::Archived<BranchLruSnapshotEntry>>())?;
        root.checked_add(branches)?
            .checked_add(usize::try_from(self.archived).ok()?)
    }

    /// The most [`Self::encode`] holds beside the branches it reads: the encoded lifecycle, the
    /// serializer's scratch and one converted branch. Nothing when that does not fit a `u64`.
    pub(super) fn encoding_bytes(&self) -> Option<u64> {
        let scratch = scratch_bytes::<BranchLruSnapshotEntry>(self.branches, self.nested()?)?;
        let held: u64 = self.payload_bytes()?.checked_add(scratch)?.arch_into();
        held.checked_add(self.converted)
    }

    fn nested(&self) -> Option<usize> {
        usize::try_from(self.nested).ok()
    }

    /// Encodes the lifecycle of `branches`, the branches this footprint counted, into one buffer
    /// of the measured size, checking `cancellation` before each branch.
    pub(super) fn encode(
        &self,
        branches: &[BranchSnapshotEntry<Option<BranchKey>>],
        cancellation: &Cancellation,
    ) -> error_stack::Result<Vec<u8>, BranchLruSnapshotError> {
        debug_assert_eq!(self.branches, branches.len(), "every branch was counted");
        let encode_error = || {
            Report::new(BranchLruSnapshotError::Encode {
                entries: branches.len(),
            })
        };
        let capacity = self.payload_bytes().ok_or_else(encode_error)?;
        let nested = self.nested().ok_or_else(encode_error)?;
        let mut payload = Vec::with_capacity(capacity);
        stream_branch_lru_snapshot(
            branches.iter().map(BranchLruSnapshotEntry::from),
            nested,
            &mut payload,
            cancellation,
        )?;
        debug_assert!(
            payload.len() <= capacity,
            "the encoded lifecycle outgrew its measure"
        );
        Ok(payload)
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "rkyv 0.8 archives an ordered map as a B-tree of five entries in a node, its \
                  DEFAULT_ENTRIES_PER_NODE"
    )
)]
const ARCHIVED_BTREE_NODE_ENTRIES: usize = 5;

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an inner node of rkyv 0.8's archived B-tree points to one more child than its \
                  entries"
    )
)]
const ARCHIVED_BTREE_NODE_CHILDREN: usize = ARCHIVED_BTREE_NODE_ENTRIES + 1;

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a node of rkyv 0.8's archived B-tree lays out its kind, its keys and values, \
                  its count or children in that order, each field at most one alignment short of \
                  the next, the node rounded to its alignment, and the node starts behind one more"
    )
)]
const ARCHIVED_BTREE_NODE_PADDINGS: usize = 5;

/// One node of rkyv's archived B-tree of a branch's WASM record, at most, behind the padding that
/// aligns it: the node's kind, its keys and values, and both its count, which a leaf holds, and its
/// children, which an inner node points to.
fn archived_wasm_node_bytes() -> Option<usize> {
    type Key = rkyv::Archived<ModelName>;
    type Value = rkyv::Archived<BranchWasmState>;
    type Count = rkyv::primitive::ArchivedUsize;
    type Child = rkyv::RawRelPtr;
    let padding = alignment_padding::<Key>()
        .max(alignment_padding::<Value>())
        .max(alignment_padding::<Count>())
        .max(alignment_padding::<Child>());
    let entries = ARCHIVED_BTREE_NODE_ENTRIES
        .checked_mul(size_of::<Key>().checked_add(size_of::<Value>())?)?;
    let children = ARCHIVED_BTREE_NODE_CHILDREN.checked_mul(size_of::<Child>())?;
    size_of::<u8>()
        .checked_add(entries)?
        .checked_add(size_of::<Count>())?
        .checked_add(children)?
        .checked_add(ARCHIVED_BTREE_NODE_PADDINGS.checked_mul(padding)?)
}

/// What a branch's WASM record takes beyond its archived entry, at most.
///
/// Archived: rkyv writes at most one B-tree node for each processor the record names, each behind
/// the padding that aligns it, and the text of each processor's name and of each recovery request.
/// Resolvers: while the tree is written, rkyv keeps one open node of borrowed entries for each level
/// above the leaves, fewer levels than processors. Heap: the copy of the record the converted entry
/// holds, the ordered map and each recovery request's text; a name's copy shares its text.
fn wasm_record_footprint(record: &BranchWasmStates) -> Option<RemoteFootprint> {
    type OpenNode<'a> = rkyv::util::InlineVec<
        (&'a ModelName, &'a BranchWasmState, Option<usize>),
        ARCHIVED_BTREE_NODE_ENTRIES,
    >;
    let processors = record.iter().count();
    if processors == 0 {
        return Some(RemoteFootprint::default());
    }
    let node = archived_wasm_node_bytes()?;
    let mut archived: u64 = processors.checked_mul(node)?.arch_into();
    let resolvers: u64 = processors
        .checked_mul(size_of::<OpenNode<'_>>())?
        .checked_add(alignment_padding::<OpenNode<'_>>())?
        .arch_into();
    let mut heap =
        crate::std_collection_memory::btree_map_bytes::<ModelName, BranchWasmState>(processors)?;
    for (processor, state) in record.iter() {
        let name: u64 = processor.as_str().len().arch_into();
        archived = archived.checked_add(name)?;
        if let Some(attempt) = state.recovery.attempt() {
            let request: u64 = attempt.request().as_str().len().arch_into();
            archived = archived.checked_add(request)?;
            heap = heap.checked_add(request)?;
        }
    }
    Some(RemoteFootprint {
        heap,
        archived,
        resolvers,
        growing: 0,
    })
}

fn field_scratch(fields: &[RemoteRuntimeField]) -> Option<usize> {
    let mut bytes = fields
        .len()
        .checked_mul(std::mem::size_of::<<RemoteRuntimeField as Archive>::Resolver>())?;
    for field in fields {
        if let RemoteRuntimeValue::Array(values) | RemoteRuntimeValue::Vec(values) = &field.value {
            bytes = bytes.checked_add(element_scratch(values)?)?;
        }
    }
    Some(bytes)
}

fn element_scratch(values: &[RemoteRuntimeElementValue]) -> Option<usize> {
    let mut bytes = values.len().checked_mul(std::mem::size_of::<
        <RemoteRuntimeElementValue as Archive>::Resolver,
    >())?;
    for value in values {
        if let RemoteRuntimeElementValue::Array(values) | RemoteRuntimeElementValue::Vec(values) =
            value
        {
            bytes = bytes.checked_add(element_scratch(values)?)?;
        }
    }
    Some(bytes)
}

#[derive(Debug, Error)]
pub(super) enum BranchLruSnapshotError {
    #[error("failed to encode {entries} branch-LRU entries")]
    Encode { entries: usize },
    #[error("storing {entries} branch-LRU entries was not admitted to bounded execution")]
    Admission { entries: usize },
    #[error("failed to decode the branch-LRU snapshot")]
    Decode,
    #[error("reading the branch-LRU snapshot was cancelled between entries")]
    Cancelled,
    #[error("branch-LRU entry {entry} carries an invalid branch key")]
    BranchKey { entry: usize },
    #[error("branch-LRU entry {entry} carries no branch incarnation")]
    Incarnation { entry: usize },
    #[error("branch-LRU entry {entry} stores its branch key outside the key's canonical form")]
    NonCanonicalKey { entry: usize },
    #[error("the branch lifecycle has no placement under the committed schedule")]
    Unplaced,
    #[error("failed to read the restorable branch-LRU snapshot")]
    Read,
    #[error("failed to restore the branch of branch-LRU entry {entry}")]
    Restore { entry: usize },
    #[error("failed to persist the branch-LRU snapshot at lsm {lsm}")]
    Persist { lsm: u64 },
    #[error("the state store keeps another owner's branch-LRU snapshot instead of lsm {lsm}")]
    Superseded { lsm: u64 },
    #[error("failed to carry the branch lifecycle checkpoint to the replacement")]
    Handoff,
}

pub(super) fn encode_branch_lru_snapshot(
    entries: &[BranchSnapshotEntry<Option<BranchKey>>],
) -> error_stack::Result<Vec<u8>, BranchLruSnapshotError> {
    let snapshot = BranchLruSnapshot {
        entries: entries.iter().map(BranchLruSnapshotEntry::from).collect(),
    };
    {
        let mapping_input =
            rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).map(|bytes| bytes.to_vec());
        match mapping_input {
            Ok(mapped_value) => Ok(mapped_value),
            Err(error) => Err(Report::new(BranchLruSnapshotError::Encode {
                entries: entries.len(),
            })
            .attach_printable(error)),
        }
    }
}

pub(super) fn decode_branch_lru_snapshot(
    payload: &[u8],
) -> error_stack::Result<Vec<BranchSnapshotEntry<Option<BranchKey>>>, BranchLruSnapshotError> {
    let snapshot = access_snapshot(payload)?;
    let mut entries = Vec::with_capacity(snapshot.entries.len());
    for (index, entry) in snapshot.entries.iter().enumerate() {
        entries.push(entry.instance(index)?);
    }
    Ok(entries)
}

fn access_snapshot(
    payload: &[u8],
) -> error_stack::Result<&ArchivedBranchLruSnapshot, BranchLruSnapshotError> {
    rkyv::access::<ArchivedBranchLruSnapshot, rkyv::rancor::Error>(payload)
        .map_err(|error| Report::new(BranchLruSnapshotError::Decode).attach_printable(error))
}

impl ArchivedBranchLruSnapshotEntry {
    /// The typed branch the archived entry at `index` records: its key, last ingestion and
    /// incarnation, which is never zero.
    fn instance(
        &self,
        index: usize,
    ) -> error_stack::Result<BranchSnapshotEntry<Option<BranchKey>>, BranchLruSnapshotError> {
        let incarnation = self.incarnation.to_native();
        if incarnation == 0 {
            return Err(Report::new(BranchLruSnapshotError::Incarnation {
                entry: index,
            }));
        }
        let key = BranchKey::from_remote_key(self.stored_key()?)
            .change_context(BranchLruSnapshotError::BranchKey { entry: index })?;
        let wasm = rkyv::deserialize::<BranchWasmStates, rkyv::rancor::Error>(&self.wasm)
            .map_err(|error| Report::new(BranchLruSnapshotError::Decode).attach_printable(error))?;
        Ok(BranchSnapshotEntry {
            key,
            last_ingestion: self.last_ingestion(),
            incarnation,
            wasm,
        })
    }

    /// The entry's branch key in the remote form it is stored in.
    fn stored_key(
        &self,
    ) -> error_stack::Result<nervix_models::RemoteBranchKey, BranchLruSnapshotError> {
        rkyv::deserialize::<nervix_models::RemoteBranchKey, rkyv::rancor::Error>(&self.key)
            .map_err(|error| Report::new(BranchLruSnapshotError::Decode).attach_printable(error))
    }

    fn last_ingestion(&self) -> Timestamp {
        Timestamp::from_unix_nanos(self.last_ingestion_unix_nanos.to_native())
    }
}

/// A stored lifecycle snapshot validated once in its aligned allocation. Its branches convert one
/// at a time as they are walked, so reading a lifecycle never collects its keys.
pub(crate) struct NativeBranchLifecycle {
    payload: rkyv::util::AlignedVec<16>,
}

impl NativeBranchLifecycle {
    /// Validates the archived snapshot and every branch's incarnation and typed key, and that each
    /// key is stored in the remote form its typed key gives, checking `cancellation` before each
    /// branch. A validated branch's stored key therefore stands for its typed key unconverted.
    pub(super) fn validate(
        payload: rkyv::util::AlignedVec<16>,
        cancellation: &Cancellation,
    ) -> error_stack::Result<Self, BranchLruSnapshotError> {
        let snapshot = access_snapshot(&payload)?;
        for (index, entry) in snapshot.entries.iter().enumerate() {
            cancellation
                .check()
                .change_context(BranchLruSnapshotError::Cancelled)?;
            let instance = entry.instance(index)?;
            if BranchKey::to_remote_key(&instance.key) != entry.stored_key()? {
                return Err(Report::new(BranchLruSnapshotError::NonCanonicalKey {
                    entry: index,
                }));
            }
        }
        Ok(Self { payload })
    }

    /// Hands `visit` the branches in LRU order, through an iterator it may clone and walk again.
    pub(crate) fn with_branches<R>(&self, visit: impl FnOnce(LifecycleBranches<'_>) -> R) -> R {
        let snapshot = access_snapshot(&self.payload)
            .verified("the lifecycle was validated when it was read and has not changed since");
        visit(LifecycleBranches {
            entries: snapshot.entries.iter().enumerate(),
        })
    }
}

/// One branch of a validated lifecycle, converted only into the form it is asked for.
#[derive(Clone, Copy)]
pub(crate) struct LifecycleBranch<'a> {
    entry: &'a ArchivedBranchLruSnapshotEntry,
    index: usize,
}

impl LifecycleBranch<'_> {
    /// The branch with its typed key, which also names its fingerprint.
    pub(crate) fn typed(self) -> BranchSnapshotEntry<Option<BranchKey>> {
        self.entry
            .instance(self.index)
            .verified("every branch was validated when the lifecycle was read")
    }

    /// The branch with its key as stored, which validation found to be the remote form of its
    /// typed key.
    pub(crate) fn stored(self) -> BackupBranchLifecycleEntry {
        BackupBranchLifecycleEntry {
            key: self
                .entry
                .stored_key()
                .verified("every branch key was read when the lifecycle was validated"),
            last_ingestion: self.entry.last_ingestion(),
            incarnation: self.entry.incarnation.to_native(),
        }
    }
}

/// The branches of a validated lifecycle in LRU order.
#[derive(Clone)]
pub(crate) struct LifecycleBranches<'a> {
    entries: std::iter::Enumerate<std::slice::Iter<'a, ArchivedBranchLruSnapshotEntry>>,
}

impl<'a> Iterator for LifecycleBranches<'a> {
    type Item = LifecycleBranch<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let (index, entry) = self.entries.next()?;
        Some(LifecycleBranch { entry, index })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.entries.size_hint()
    }
}

impl ExactSizeIterator for LifecycleBranches<'_> {
    fn len(&self) -> usize {
        self.entries.len()
    }
}

/// A branch key's remote form as archived bytes, which tell apart what value equality does not:
/// NaN payloads, signed zeros and datetime offsets.
#[cfg(test)]
fn key_bits(key: &Option<BranchKey>) -> Vec<u8> {
    use meticulous::ResultExt as _;

    rkyv::to_bytes::<rkyv::rancor::Error>(&BranchKey::to_remote_key(key))
        .assured("a remote branch key archives")
        .to_vec()
}

/// Asserts that `restored` holds exactly the entries of `expected`, in order, with bit-exact keys.
#[cfg(test)]
fn assert_same_entries(
    restored: &[BranchSnapshotEntry<Option<BranchKey>>],
    expected: &[BranchSnapshotEntry<Option<BranchKey>>],
) {
    assert_eq!(restored.len(), expected.len());
    for (restored, expected) in restored.iter().zip(expected) {
        assert_eq!(key_bits(&restored.key), key_bits(&expected.key));
        assert_eq!(restored.last_ingestion, expected.last_ingestion);
        assert_eq!(restored.incarnation, expected.incarnation);
        assert_eq!(restored.wasm, expected.wasm);
    }
}

/// A generated lifecycle snapshot stores through `stored`, the checkpoint envelope a node keeps it
/// in, and restores every branch's typed key, last activity, incarnation and WASM record in order.
#[cfg(test)]
pub(in crate::runtime) fn assert_generated_lifecycle_survives(
    arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
    stored: impl FnOnce(Vec<u8>) -> Vec<u8>,
) {
    use meticulous::ResultExt as _;

    let entries = arbitrary.records(|arbitrary| BranchSnapshotEntry {
        key: BranchKey::generated_scope(arbitrary),
        last_ingestion: arbitrary.timestamp(),
        incarnation: arbitrary.positive_u64().get(),
        wasm: arbitrary.branch_wasm_states(),
    });
    let payload =
        encode_branch_lru_snapshot(&entries).assured("a bounded generated lifecycle encodes");
    assert_eq!(
        measured_encoding(&entries),
        payload,
        "the measured encoding writes the bytes of the ordinary one"
    );
    let restored = decode_branch_lru_snapshot(&stored(payload))
        .assured("a stored lifecycle decodes from its own encoding");
    assert_same_entries(&restored, &entries);
}

#[cfg(test)]
fn footprint_of(entries: &[BranchSnapshotEntry<Option<BranchKey>>]) -> LifecycleFootprint {
    use meticulous::OptionExt as _;

    let mut footprint = LifecycleFootprint::default();
    for entry in entries {
        footprint
            .add(entry)
            .assured("a bounded lifecycle is counted");
    }
    footprint
}

/// `entries` encoded as a save beside its unit encodes them: measured first, then written into a
/// buffer of the measured size, which the encoding stays within.
#[cfg(test)]
fn measured_encoding(entries: &[BranchSnapshotEntry<Option<BranchKey>>]) -> Vec<u8> {
    use meticulous::{OptionExt as _, ResultExt as _};

    let footprint = footprint_of(entries);
    let bound = footprint
        .payload_bytes()
        .assured("a bounded lifecycle's size fits the address space");
    let payload = footprint
        .encode(entries, &Cancellation::cooperative())
        .assured("a counted lifecycle encodes");
    assert!(
        payload.len() <= bound,
        "{} branches encode to {} bytes, past the {bound} they were measured at",
        entries.len(),
        payload.len()
    );
    payload
}

/// Arbitrary bytes read as a stored lifecycle either fail with the snapshot's typed decode, key or
/// incarnation failure, or restore entries that store back unchanged.
#[cfg(test)]
pub(in crate::runtime) fn assert_lifecycle_payload_decodes_typed(payload: &[u8]) {
    use meticulous::ResultExt as _;

    match decode_branch_lru_snapshot(payload) {
        Ok(entries) => {
            let encoded =
                encode_branch_lru_snapshot(&entries).assured("a decoded lifecycle encodes");
            let again =
                decode_branch_lru_snapshot(&encoded).assured("a re-encoded lifecycle decodes");
            assert_same_entries(&again, &entries);
        }
        Err(report) => assert!(
            matches!(
                report.current_context(),
                BranchLruSnapshotError::Decode
                    | BranchLruSnapshotError::BranchKey { .. }
                    | BranchLruSnapshotError::Incarnation { .. }
            ),
            "{report:?}"
        ),
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::OptionExt as _;

    use super::*;
    use crate::runtime_schema::RuntimeValue;

    #[test]
    fn lifecycle_snapshot_preserves_the_branch_incarnation() {
        let entries = vec![BranchSnapshotEntry {
            key: None,
            last_ingestion: Timestamp::from_unix_nanos(42),
            incarnation: 7,
            wasm: BranchWasmStates::none(),
        }];
        let encoded = encode_branch_lru_snapshot(&entries)
            .expect("a current lifecycle snapshot should encode");
        let decoded = decode_branch_lru_snapshot(&encoded)
            .expect("a current lifecycle snapshot should decode");
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].key, None);
        assert_eq!(decoded[0].last_ingestion, Timestamp::from_unix_nanos(42));
        assert_eq!(decoded[0].incarnation, 7);
    }

    #[test]
    fn lifecycle_snapshot_refuses_an_absent_incarnation() {
        let snapshot = BranchLruSnapshot {
            entries: vec![BranchLruSnapshotEntry {
                key: nervix_models::RemoteBranchKey::Unparametrized,
                last_ingestion_unix_nanos: 42,
                incarnation: 0,
                wasm: BranchWasmStates::none(),
            }],
        };
        let payload = rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot)
            .expect("the malformed current snapshot shape should encode");
        let error = decode_branch_lru_snapshot(&payload)
            .expect_err("an absent branch incarnation must not restore");
        assert!(matches!(
            error.current_context(),
            BranchLruSnapshotError::Incarnation { entry: 0 }
        ));
    }

    fn aligned(payload: &[u8]) -> rkyv::util::AlignedVec<16> {
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(payload.len());
        aligned.extend_from_slice(payload);
        aligned
    }

    /// The WASM record of a branch that `processors` WASM processors with long names reset on
    /// their own, each with a recovery attempt whose request has a long reference.
    fn wasm_record(processors: u64) -> BranchWasmStates {
        let mut record = BranchWasmStates::none();
        for index in 0..processors {
            let processor = ModelName::from(
                &nervix_models::WasmProcessorName::parse(&format!(
                    "a_guest_with_a_long_name_{index}"
                ))
                .assured("a literal processor name parses"),
            );
            let generation = nervix_models::WasmStateGeneration::try_from(index + 2)
                .assured("a positive test generation");
            record.begin_generation(processor.clone(), generation);
            let request = nervix_models::CommandExecutionReference::parse(format!(
                "a-recovery-request-with-a-long-reference-{index}"
            ))
            .assured("a literal reference parses");
            let admission = record.recovery_of(processor).admit(
                generation,
                nervix_models::WasmSavedStateRejection::ApplicationState,
                request,
            );
            assert!(matches!(
                admission,
                nervix_models::WasmStateRecoveryAdmission::Admitted(_)
            ));
        }
        record
    }

    /// Lifecycles of the shapes a unit stores: none, the unparametrized branch alone, many
    /// branches with a short key, a key past the archive's inline text and a key of several fields
    /// with a list, and branches whose WASM records name from one to more processors than one node
    /// of the archived tree holds.
    fn lifecycles() -> Vec<Vec<BranchSnapshotEntry<Option<BranchKey>>>> {
        let branch = |index: u64, key| BranchSnapshotEntry {
            key,
            last_ingestion: Timestamp::from_unix_nanos(42),
            incarnation: index + 1,
            wasm: BranchWasmStates::none(),
        };
        let text = |name: &str, value: String| {
            (
                nervix_models::FieldName::parse(name).assured("a literal field name parses"),
                RuntimeValue::String(value),
            )
        };
        let wide = |index: u64| {
            let values = (0..8)
                .map(|position| RuntimeValue::String(format!("value-{index}-{position}")))
                .collect();
            BranchKey::from_fields([
                text("region", format!("a region with a long name {index}")),
                (
                    nervix_models::FieldName::parse("path").assured("a literal field name parses"),
                    RuntimeValue::Vec(values),
                ),
                text("tenant", format!("t{index}")),
            ])
            .assured("a key of three distinct fields forms")
        };
        vec![
            Vec::new(),
            vec![branch(0, None)],
            (0..300)
                .map(|index| branch(index, super::super::string_branch_key("tenant", "beta")))
                .collect(),
            (0..300)
                .map(|index| {
                    let tenant = format!("a tenant with a long name {index}");
                    branch(index, super::super::string_branch_key("tenant", &tenant))
                })
                .collect(),
            (0..300)
                .map(|index| branch(index, Some(wide(index))))
                .collect(),
            (0..300)
                .map(|index| {
                    let tenant = format!("a tenant with a long name {index}");
                    BranchSnapshotEntry {
                        wasm: wasm_record(index % 13 + 1),
                        ..branch(index, super::super::string_branch_key("tenant", &tenant))
                    }
                })
                .collect(),
        ]
    }

    /// Encoding a measured lifecycle holds at most what its measure says, so the save that admits
    /// that much allocates within its charge.
    #[test]
    fn encoding_a_measured_lifecycle_holds_at_most_what_it_was_measured_at() {
        // The executor gives a job its cancellation, so the job's charge does not cover it.
        let cancellation = Cancellation::cooperative();
        for entries in lifecycles() {
            let footprint = footprint_of(&entries);
            let held = footprint
                .encoding_bytes()
                .assured("a test lifecycle's measure fits a u64");
            let (peak, payload) = crate::test_allocator::peak_of(|| {
                footprint
                    .encode(&entries, &cancellation)
                    .assured("a counted lifecycle encodes")
            });
            assert!(
                peak <= held,
                "encoding {} branches held {peak} bytes at once, past the {held} it was measured \
                 at",
                entries.len()
            );
            assert_eq!(
                payload,
                encode_branch_lru_snapshot(&entries).assured("the lifecycle encodes"),
                "the measured encoding writes the bytes of the ordinary one"
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_validated_lifecycle_walks_every_branch_in_order_each_time() {
        let entries = vec![
            BranchSnapshotEntry {
                key: super::super::string_branch_key("tenant", "beta"),
                last_ingestion: Timestamp::from_unix_nanos(7),
                incarnation: 3,
                wasm: BranchWasmStates::none(),
            },
            BranchSnapshotEntry {
                key: None,
                last_ingestion: Timestamp::from_unix_nanos(5),
                incarnation: 1,
                wasm: BranchWasmStates::none(),
            },
            BranchSnapshotEntry {
                key: super::super::string_branch_key("tenant", "alpha"),
                last_ingestion: Timestamp::from_unix_nanos(9),
                incarnation: 8,
                wasm: BranchWasmStates::none(),
            },
        ];
        let payload = encode_branch_lru_snapshot(&entries).assured("a current lifecycle encodes");
        let executor = nervix_execution::Executor::default();
        let reservation = executor
            .reserve_admission(nervix_execution::MemoryClass::Bulk)
            .await
            .assured("the job is admitted");
        let walked = executor
            .run(
                nervix_execution::CpuForm::Behind(nervix_execution::CpuSemaphore::DataPath),
                reservation,
                move |_charge, cancellation| {
                    let lifecycle =
                        NativeBranchLifecycle::validate(aligned(&payload), cancellation)
                            .assured("a current lifecycle validates");
                    lifecycle.with_branches(|branches| {
                        assert_eq!(branches.len(), 3);
                        let typed = branches
                            .clone()
                            .map(LifecycleBranch::typed)
                            .collect::<Vec<_>>();
                        let stored = branches.map(LifecycleBranch::stored).collect::<Vec<_>>();
                        assert_eq!(typed.len(), stored.len());
                        for (typed, stored) in typed.iter().zip(&stored) {
                            assert_eq!(BranchKey::to_remote_key(&typed.key), stored.key);
                            assert_eq!(typed.last_ingestion, stored.last_ingestion);
                            assert_eq!(typed.incarnation, stored.incarnation);
                        }
                        typed
                    })
                },
            )
            .await
            .assured("the job finishes");
        assert_same_entries(&walked, &entries);
    }

    #[nervix_primitives::test]
    async fn validating_a_lifecycle_keeps_the_decoder_s_typed_failures() {
        let zero = BranchLruSnapshot {
            entries: vec![BranchLruSnapshotEntry {
                key: nervix_models::RemoteBranchKey::Unparametrized,
                last_ingestion_unix_nanos: 42,
                incarnation: 0,
                wasm: BranchWasmStates::none(),
            }],
        };
        let zero = rkyv::to_bytes::<rkyv::rancor::Error>(&zero)
            .assured("the malformed current snapshot shape encodes")
            .to_vec();
        let empty_key = BranchLruSnapshot {
            entries: vec![BranchLruSnapshotEntry {
                key: nervix_models::RemoteBranchKey::Direct((Vec::new()).into()),
                last_ingestion_unix_nanos: 0,
                incarnation: 1,
                wasm: BranchWasmStates::none(),
            }],
        };
        let empty_key = rkyv::to_bytes::<rkyv::rancor::Error>(&empty_key)
            .assured("the malformed current snapshot shape encodes")
            .to_vec();
        // A typed key orders its fields by name, so a key stored with them reversed is not the
        // remote form of the key it stands for.
        let field = |name: &str| RemoteRuntimeField {
            name: name.to_string(),
            value: RemoteRuntimeValue::U8(1),
        };
        let unordered_key = BranchLruSnapshot {
            entries: vec![BranchLruSnapshotEntry {
                key: nervix_models::RemoteBranchKey::Direct(
                    (vec![field("zone"), field("tenant")]).into(),
                ),
                last_ingestion_unix_nanos: 0,
                incarnation: 1,
                wasm: BranchWasmStates::none(),
            }],
        };
        let unordered_key = rkyv::to_bytes::<rkyv::rancor::Error>(&unordered_key)
            .assured("the unordered current snapshot shape encodes")
            .to_vec();
        let executor = nervix_execution::Executor::default();
        let reservation = executor
            .reserve_admission(nervix_execution::MemoryClass::Bulk)
            .await
            .assured("the job is admitted");
        executor
            .run(
                nervix_execution::CpuForm::Behind(nervix_execution::CpuSemaphore::DataPath),
                reservation,
                move |_charge, cancellation| {
                    for (payload, expected) in [
                        (b"not a branch LRU snapshot".to_vec(), "decode"),
                        (zero, "incarnation"),
                        (empty_key, "key"),
                        (unordered_key, "canonical"),
                    ] {
                        let failure =
                            NativeBranchLifecycle::validate(aligned(&payload), cancellation)
                                .err()
                                .assured("an invalid lifecycle is refused");
                        let classified = match failure.current_context() {
                            BranchLruSnapshotError::Decode => "decode",
                            BranchLruSnapshotError::Incarnation { entry: 0 } => "incarnation",
                            BranchLruSnapshotError::BranchKey { entry: 0 } => "key",
                            BranchLruSnapshotError::NonCanonicalKey { entry: 0 } => "canonical",
                            other => panic!("unexpected classification {other:?}"),
                        };
                        assert_eq!(classified, expected);
                    }
                },
            )
            .await
            .assured("the job finishes");
    }

    #[test]
    fn snapshot_decode_failures_keep_their_typed_classification() {
        let malformed = decode_branch_lru_snapshot(b"not a branch LRU snapshot")
            .expect_err("malformed snapshot bytes must fail");
        assert!(matches!(
            malformed.current_context(),
            BranchLruSnapshotError::Decode
        ));

        let snapshot = BranchLruSnapshot {
            entries: vec![BranchLruSnapshotEntry {
                key: nervix_models::RemoteBranchKey::Direct((Vec::new()).into()),
                last_ingestion_unix_nanos: 0,
                incarnation: 1,
                wasm: BranchWasmStates::none(),
            }],
        };
        let payload = rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot)
            .expect("the current snapshot shape must encode");
        let invalid_key =
            decode_branch_lru_snapshot(&payload).expect_err("a branch key cannot have zero fields");
        assert!(matches!(
            invalid_key.current_context(),
            BranchLruSnapshotError::BranchKey { entry: 0 }
        ));
    }
}
