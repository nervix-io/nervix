//! One deduplicator branch's keyspace as typed archive columns, and the keyspace rebuilt from them.
//!
//! Layer: data plane.
//! - **Owns.** Typed key columns and the `seen_at` column built from the keys a branch published
//!   or persisted, bounded key groups, and the native keyspace checkpoint rebuilt from archived
//!   groups with the same key normalization the branch task applies.
//! - **Depends on.** The deduplicator keyspace and its checkpoint codec, the VM's typed arrays, and
//!   Arrow.
//! - **Must not know.** Archive records or paths, capture fencing, or restore placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{io::Write, ops::Range};

use arrow_array::{
    Array, ArrayRef, RecordBatch, TimestampNanosecondArray, builder::TimestampNanosecondBuilder,
};
use arrow_schema::Schema as ArrowSchema;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Cancellation, ChargedBytes, Executor, Reservation};
use nervix_expiry_map::ExpiryMap;
use nervix_models::Timestamp;
#[cfg(test)]
use nervix_models::{DecimalType, i256};
use nervix_primitives::sync::StdArc;

use super::{
    DeduplicatorKey, PublishedDeduplicatorKey, ReorderKeyPart, ReplicatedDeduplicatorState,
    VmTypedArray,
    deduplicator::{
        PublishedKeys,
        stored_view::{StoredKeyGroup, StoredKeyspaceView},
        write_deduplicator_snapshot,
    },
    processor_key_columns::{
        column_depth, count_key_part, masked_key_bytes, named_key_column, named_key_part,
    },
    published_generation::Generation,
    snapshot_staging::MappedArtifact,
};
use crate::runtime_schema::{RowsLayout, RuntimeRecordBatch, SectionEncoding};

/// Why a keyspace could not become archive columns, or archive columns a keyspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum DeduplicatorArchiveError {
    #[error("the archived key schema does not end in a nanosecond seen_at column")]
    SeenAtColumn,
    #[error("key field at column {column} does not have its declared type")]
    KeyPart { column: usize },
    #[error("a key has {found} parts where its keyspace has {expected} key columns")]
    KeyArity { expected: usize, found: usize },
    #[error("an archived key column {column} has a type no key part can hold")]
    KeyColumn { column: usize },
    #[error("the archived keyspace holds one key more than once")]
    DuplicateKey,
    #[error("an archived key carries no seen_at time")]
    MissingSeenAt,
    #[error("the keyspace could not be assembled into Arrow columns")]
    Columns,
    #[error("the keyspace's Arrow columns could not be admitted")]
    Admission,
    #[error("the restored keyspace checkpoint could not be encoded")]
    Encode,
    #[error("the persisted keyspace checkpoint could not be decoded")]
    Decode,
    #[error("rebuilding the keyspace was cancelled")]
    Cancelled,
}

/// The keys one deduplicator branch held at a backup cut, oldest first, and their revision.
///
/// The keys are shared with the generation the branch task published, or with a checkpoint read
/// from the state store; nothing is copied until a group of them becomes Arrow columns.
#[derive(Debug, Clone)]
pub(crate) struct CapturedDeduplicatorKeyspace {
    source: KeyspaceSource,
}

#[derive(Debug, Clone)]
enum KeyspaceSource {
    Published(PublishedKeyspace),
    Stored {
        revision: u64,
        view: StoredKeyspaceView,
    },
}

#[derive(Debug, Clone)]
struct PublishedKeyspace {
    generation: StdArc<Generation<PublishedKeys>>,
}

impl CapturedDeduplicatorKeyspace {
    /// The keys the branch task published last.
    pub(super) fn published(state: &ReplicatedDeduplicatorState) -> Self {
        Self::from_generation(state.generations.load())
    }

    fn from_generation(generation: StdArc<Generation<PublishedKeys>>) -> Self {
        Self {
            source: KeyspaceSource::Published(PublishedKeyspace { generation }),
        }
    }

    /// The keys a persisted checkpoint at `revision` holds.
    pub(in crate::runtime) async fn stored(
        executor: &Executor,
        revision: u64,
        payload: MappedArtifact,
        schema: &ArrowSchema,
    ) -> error_stack::Result<Self, DeduplicatorArchiveError> {
        let masked_widths = masked_key_widths(schema)?;
        let view = StoredKeyspaceView::open(executor, payload, masked_widths).await?;
        Ok(Self {
            source: KeyspaceSource::Stored { revision, view },
        })
    }

    pub(crate) fn revision(&self) -> u64 {
        match &self.source {
            KeyspaceSource::Published(keys) => keys.generation.revision,
            KeyspaceSource::Stored { revision, .. } => *revision,
        }
    }

    /// The branch lifetime the keys belong to. Absent for unparametrized work, and for a branch
    /// that published no key.
    pub(crate) fn incarnation(&self) -> Option<u64> {
        match &self.source {
            KeyspaceSource::Published(keys) => keys.generation.value.incarnation,
            KeyspaceSource::Stored { view, .. } => view.incarnation(),
        }
    }

    pub(crate) fn key_count(&self) -> usize {
        match &self.source {
            KeyspaceSource::Published(keys) => keys.generation.value.keys.len(),
            KeyspaceSource::Stored { view, .. } => view.count(),
        }
    }

    pub(crate) fn groups(
        &self,
        schema: &ArrowSchema,
        limit: u64,
    ) -> error_stack::Result<Vec<Range<usize>>, DeduplicatorArchiveError> {
        match &self.source {
            KeyspaceSource::Published(keys) => keys.groups(limit, &masked_key_widths(schema)?),
            KeyspaceSource::Stored { view, .. } => Ok(view.groups(limit)),
        }
    }

    pub(crate) async fn encode_group(
        &self,
        executor: &Executor,
        schema: &StdArc<ArrowSchema>,
        group: Range<usize>,
    ) -> error_stack::Result<ChargedBytes, DeduplicatorArchiveError> {
        match &self.source {
            KeyspaceSource::Published(keys) => keys.encode_group(executor, schema, group).await,
            KeyspaceSource::Stored { revision, view } => {
                let StoredKeyGroup {
                    keys,
                    _memory: memory,
                } = view.read_group(executor, group).await?;
                let count = keys.len();
                let keys = PublishedKeyspace {
                    generation: StdArc::new(Generation {
                        owner_bytes: 0,
                        _private: None,
                        revision: *revision,
                        value: PublishedKeys {
                            incarnation: view.incarnation(),
                            keys,
                        },
                    }),
                };
                let encoded = keys.encode_group(executor, schema, 0..count).await;
                drop(memory);
                encoded
            }
        }
    }
}

fn masked_key_widths(
    schema: &ArrowSchema,
) -> error_stack::Result<Vec<u64>, DeduplicatorArchiveError> {
    let Some((_, fields)) = schema.fields().split_last() else {
        return Err(Report::new(DeduplicatorArchiveError::SeenAtColumn));
    };
    fields
        .iter()
        .map(|field| {
            masked_key_bytes(field.data_type())
                .ok_or_else(|| Report::new(DeduplicatorArchiveError::Admission))
        })
        .collect()
}

impl PublishedKeyspace {
    /// Consecutive keys whose estimated Arrow payload stays within `limit`, oldest first. A key
    /// larger than the limit occupies a group of its own.
    fn groups(
        &self,
        limit: u64,
        masked_widths: &[u64],
    ) -> error_stack::Result<Vec<Range<usize>>, DeduplicatorArchiveError> {
        let mut groups = Vec::new();
        let mut start = 0;
        let mut bytes = 0_u64;
        for (index, published) in self.generation.value.keys.iter().enumerate() {
            let key_bytes = published
                .key
                .estimated_bytes(masked_widths)
                .ok_or_else(|| Report::new(DeduplicatorArchiveError::Columns))?;
            let next = bytes.checked_add(key_bytes);
            let overruns = match next {
                Some(next) => next > limit,
                None => true,
            };
            if index > start && overruns {
                groups.push(start..index);
                start = index;
                bytes = key_bytes;
                continue;
            }
            bytes = next.unwrap_or(limit);
        }
        if start < self.generation.value.keys.len() {
            groups.push(start..self.generation.value.keys.len());
        }
        Ok(groups)
    }

    /// The keys in `group` as one Arrow IPC stream of `schema`. Building the columns and writing
    /// the stream share one bulk admission and one CPU job.
    pub(crate) async fn encode_group(
        &self,
        executor: &Executor,
        schema: &StdArc<ArrowSchema>,
        group: Range<usize>,
    ) -> error_stack::Result<ChargedBytes, DeduplicatorArchiveError> {
        let Some(keys) = self.generation.value.keys.get(group.clone()) else {
            return Err(Report::new(DeduplicatorArchiveError::Columns));
        };
        let charge = Self::section_encoding(schema, keys)?;
        let keyspace = self.clone();
        let schema = StdArc::clone(schema);
        RuntimeRecordBatch::encode_arrow_snapshot_projection(executor, charge, move || {
            keyspace.key_batch(&schema, group.clone())
        })
        .await
        .change_context(DeduplicatorArchiveError::Columns)
    }

    /// The key column builders reserve their row count and exact text and binary payloads.
    /// Count that layout before admitting the builders, Arrow's writer, and the output together.
    fn section_encoding(
        schema: &StdArc<ArrowSchema>,
        keys: &[PublishedDeduplicatorKey],
    ) -> error_stack::Result<SectionEncoding, DeduplicatorArchiveError> {
        let too_large = || Report::new(DeduplicatorArchiveError::Admission);
        let mut counts = Vec::new();
        let mut child_slots = 0_u64;
        let Some((_seen_at, key_fields)) = schema.fields().split_last() else {
            return Err(Report::new(DeduplicatorArchiveError::SeenAtColumn));
        };
        Self::check_key_arity(keys, key_fields.len())?;
        for (column, field) in key_fields.iter().enumerate() {
            let first = counts.len();
            let end = first
                .checked_add(column_depth(field.data_type()))
                .ok_or_else(too_large)?;
            counts.resize(end, (0_u64, 0_u64));
            let field_counts = &mut counts[first..];
            for published in keys {
                count_key_part(
                    field_counts,
                    field.data_type(),
                    &published.key.parts()[column],
                )
                .ok_or_else(too_large)?;
            }
            for &(elements, _) in &field_counts[1..] {
                child_slots = child_slots.checked_add(elements).ok_or_else(too_large)?;
            }
        }
        let rows = u64::try_from(keys.len()).map_err(|_| too_large())?;
        counts.push((rows, 0));
        let layout = RowsLayout::for_counted_columns(schema, rows, &counts)
            .change_context(DeduplicatorArchiveError::Admission)?;
        let child_ref = u64::try_from(std::mem::size_of::<&ReorderKeyPart>())
            .assured("a pointer's size fits 64 bits");
        let flattening = child_slots.checked_mul(child_ref).ok_or_else(too_large)?;
        let projection = layout.direct_projection_bytes().ok_or_else(too_large)?;
        let projection = projection.checked_add(flattening).ok_or_else(too_large)?;
        let body = layout.body_bytes().ok_or_else(too_large)?;
        let framing = RuntimeRecordBatch::empty_snapshot_section_length(schema)
            .change_context(DeduplicatorArchiveError::Columns)?;
        let encoded = SectionEncoding::encoded_bound(body, framing).ok_or_else(too_large)?;
        SectionEncoding::with_growing_writer(projection, encoded).ok_or_else(too_large)
    }

    /// The keys in `range` as one batch of `schema`: a column per key part, typed as `schema`
    /// declares, and the `seen_at` column last.
    fn key_batch(
        &self,
        schema: &StdArc<ArrowSchema>,
        range: Range<usize>,
    ) -> error_stack::Result<RuntimeRecordBatch, DeduplicatorArchiveError> {
        let keys = self
            .generation
            .value
            .keys
            .get(range)
            .ok_or_else(|| Report::new(DeduplicatorArchiveError::Columns))?;
        let Some((_seen_at, key_fields)) = schema.fields().split_last() else {
            return Err(Report::new(DeduplicatorArchiveError::SeenAtColumn));
        };
        Self::check_key_arity(keys, key_fields.len())?;
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (column, field) in key_fields.iter().enumerate() {
            let parts = keys.iter().map(|published| &published.key.parts()[column]);
            let typed = named_key_column(field.data_type(), parts, keys.len())
                .change_context(DeduplicatorArchiveError::KeyPart { column })?;
            columns.push(typed);
        }
        let mut seen_at = TimestampNanosecondBuilder::with_capacity(keys.len());
        for published in keys {
            seen_at.append_value(published.seen_at.unix_nanos());
        }
        let seen_at: ArrayRef = StdArc::new(seen_at.finish().with_timezone("+00:00"));
        columns.push(seen_at);
        let batch = RecordBatch::try_new(StdArc::clone(schema), columns)
            .change_context(DeduplicatorArchiveError::Columns)?;
        RuntimeRecordBatch::from_record_batch(StdArc::clone(schema), batch)
            .change_context(DeduplicatorArchiveError::Columns)
    }

    fn check_key_arity(
        keys: &[PublishedDeduplicatorKey],
        expected: usize,
    ) -> error_stack::Result<(), DeduplicatorArchiveError> {
        for published in keys {
            let found = published.key.parts().len();
            if found != expected {
                return Err(Report::new(DeduplicatorArchiveError::KeyArity {
                    expected,
                    found,
                }));
            }
        }
        Ok(())
    }
}

/// What each archived key takes of its restore conversion whatever its values: its entry in the
/// resident keyspace and its resolver in the streamed checkpoint's serializer scratch.
fn restored_key_fixed_bytes() -> u64 {
    let bytes = ExpiryMap::<DeduplicatorKey, Timestamp>::ENTRY_BYTES
        .checked_add(super::deduplicator::STREAMED_KEY_RESOLVER_BYTES)
        .assured("an entry and a resolver are a few hundred bytes");
    u64::try_from(bytes).assured("a few hundred bytes fit 64 bits")
}

/// The most restore metadata converting an archived keyspace takes: `keys` keys of `parts` parts
/// each, whose Arrow groups hold the bytes `groups` yields. Absent when it exceeds 64 bits.
///
/// A key's entry and parts have one size whatever its values, the box a decimal field's value is
/// held in included: it is wider than the 16 bytes a narrow decimal column gives the value, so the
/// groups do not cover it. Its text and byte values are copied out of the Arrow groups that hold
/// them, so all of them together never exceed the groups, and one key's never exceed the largest of
/// them.
#[cfg(test)]
fn restored_keyspace_bytes(
    keys: u64,
    schema: &ArrowSchema,
    groups: impl IntoIterator<Item = u64>,
) -> Option<u64> {
    let (_, fields) = schema.fields().split_last()?;
    let parts = fields.len();
    let depth = fields
        .iter()
        .map(|field| column_depth(field.data_type()))
        .max()
        .unwrap_or(1);
    let mut part_bytes = parts.checked_mul(std::mem::size_of::<ReorderKeyPart>())?;
    for field in fields {
        if DecimalType::of_arrow(field.data_type()).is_some() {
            part_bytes = part_bytes.checked_add(std::mem::size_of::<i256>())?;
        }
    }
    let part_bytes = u64::try_from(part_bytes).ok()?;
    let key_bytes = restored_key_fixed_bytes().checked_add(part_bytes)?;
    let mut bytes = keys.checked_mul(key_bytes)?;
    let mut largest = 0_u64;
    // A nested child with its own buffer costs at least one Arrow bit. A fixed-size list may
    // have no buffer of its own, so cover a full chain of children for each such bit. Keep the
    // original scalar bound when there are no nested fields.
    let nested_parts_per_byte = if depth > 1 { depth.checked_mul(8)? } else { 0 };
    let nested_parts_per_byte = u64::try_from(nested_parts_per_byte).ok()?;
    let one_part = u64::try_from(std::mem::size_of::<ReorderKeyPart>()).ok()?;
    let nested_bytes_per_byte = nested_parts_per_byte.checked_mul(one_part)?;
    for group in groups {
        let resident = group.checked_mul(1_u64.checked_add(nested_bytes_per_byte)?)?;
        bytes = bytes.checked_add(resident)?;
        largest = largest.max(group);
    }
    let nested_parts = usize::try_from(largest.checked_mul(nested_parts_per_byte)?).ok()?;
    let resolvers =
        super::deduplicator::streamed_snapshot_scratch_bytes(0, parts.checked_add(nested_parts)?)?;
    let resolvers = u64::try_from(resolvers).ok()?;
    let largest_entry = largest.checked_mul(1_u64.checked_add(nested_bytes_per_byte)?)?;
    let encoded_entry = part_bytes
        .checked_add(largest_entry)?
        .checked_add(resolvers)?;
    bytes.checked_add(encoded_entry)
}

/// How far the keyspace's restore metadata charge grows at a time, so that admitting keys asks the
/// budget once per mebibyte rather than once per key.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "resident restore metadata is charged in one-MiB reservation increments"
    )
)]
const RESIDENT_GROWTH_BYTES: u64 = 1024 * 1024;

/// A keyspace rebuilt from archived key groups, oldest key first.
///
/// Every key is held as the runtime holds a restored keyspace, normalized in an expiry map, so a
/// key the archive holds twice is refused. Each key's entry, parts and values are charged to
/// restore metadata as its group is admitted.
#[derive(Debug)]
pub(crate) struct ArchivedDeduplicatorKeys {
    recent_keys: ExpiryMap<DeduplicatorKey, Timestamp>,
    /// The restore metadata charge, at least `charged_bytes`.
    charge: Reservation,
    /// What the admitted keys' parts and values occupy.
    charged_bytes: u64,
    /// The most parts and the most part and value bytes of one key, which the streamed encoding
    /// converts one entry at a time.
    largest_parts: usize,
    largest_key_bytes: u64,
    /// The most the native checkpoint of the admitted keys can occupy.
    encoded_bound: u64,
}

impl ArchivedDeduplicatorKeys {
    /// An empty keyspace whose charges are drawn through `executor`, at once: from the class, or
    /// from the room its restore waited for.
    pub(crate) fn new(executor: &Executor) -> Self {
        Self {
            recent_keys: ExpiryMap::new(),
            charge: executor.charge_nothing(nervix_execution::DataKind::Source),
            charged_bytes: 0,
            largest_parts: 0,
            largest_key_bytes: 0,
            encoded_bound: super::deduplicator::ENCODED_SNAPSHOT_BYTES,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.recent_keys.len()
    }

    /// The most the native checkpoint of the admitted keys can occupy.
    pub(crate) fn encoded_bound(&self) -> u64 {
        self.encoded_bound
    }

    /// Returns the optional growth headroom before the conversion opens another group or needs
    /// its encoding buffer. The keys keep precisely what they occupy beside those allocations.
    pub(crate) fn release_spare(&mut self, executor: &Executor) {
        let charge = std::mem::replace(
            &mut self.charge,
            executor.charge_nothing(nervix_execution::DataKind::Source),
        );
        let (used, spare) = charge
            .split(self.charged_bytes)
            .verified("the admitted charge covers all the keys");
        self.charge = used;
        drop(spare);
    }

    /// Charge `bytes` more to the restore metadata budget before they are allocated. Growth the
    /// budget has no room for now fails rather than waits: the keys already held cannot free it, so
    /// the restore gives back everything it holds, keys included, before it waits for room.
    fn charge_more(&mut self, bytes: u64) -> error_stack::Result<(), DeduplicatorArchiveError> {
        let target = self
            .charged_bytes
            .checked_add(bytes)
            .ok_or_else(|| Report::new(DeduplicatorArchiveError::Admission))?;
        if target > self.charge.bytes() {
            let ahead = target
                .checked_add(RESIDENT_GROWTH_BYTES)
                .ok_or_else(|| Report::new(DeduplicatorArchiveError::Admission))?;
            // Growing ahead only spares the next keys a growth of their own, so a budget without
            // room for it grows to what these keys need.
            if self.charge.try_grow_to(ahead).is_err() {
                self.charge
                    .grow_to(target)
                    .change_context(DeduplicatorArchiveError::Admission)?;
            }
        }
        self.charged_bytes = target;
        Ok(())
    }

    /// Admits one group's keys in row order, normalizing each column exactly as a branch task
    /// normalizes the fields its key program constructs.
    pub(crate) fn admit_group(
        &mut self,
        batch: &RecordBatch,
        cancellation: &Cancellation,
    ) -> error_stack::Result<(), DeduplicatorArchiveError> {
        let Some((seen_at, key_columns)) = batch.columns().split_last() else {
            return Err(Report::new(DeduplicatorArchiveError::SeenAtColumn));
        };
        let Some(seen_at) = seen_at.as_any().downcast_ref::<TimestampNanosecondArray>() else {
            return Err(Report::new(DeduplicatorArchiveError::SeenAtColumn));
        };
        let mut typed = Vec::with_capacity(key_columns.len());
        for (column, array) in key_columns.iter().enumerate() {
            let array = VmTypedArray::try_from_array_ref(StdArc::clone(array))
                .change_context(DeduplicatorArchiveError::KeyColumn { column })?;
            typed.push(array);
        }
        let fixed_bytes = restored_key_fixed_bytes();
        for row in 0..batch.num_rows() {
            cancellation
                .check()
                .change_context(DeduplicatorArchiveError::Cancelled)?;
            if !seen_at.is_valid(row) {
                return Err(Report::new(DeduplicatorArchiveError::MissingSeenAt));
            }
            let mut parts = Vec::with_capacity(typed.len());
            for array in &typed {
                parts.push(named_key_part(array, row));
            }
            let key = DeduplicatorKey::new(parts);
            let key_bytes = key.resident_bytes();
            let entry_bytes = key_bytes
                .checked_add(fixed_bytes)
                .ok_or_else(|| Report::new(DeduplicatorArchiveError::Admission))?;
            self.charge_more(entry_bytes)?;
            self.largest_parts = self.largest_parts.max(key.part_count());
            self.largest_key_bytes = self.largest_key_bytes.max(key_bytes);
            self.encoded_bound = self
                .encoded_bound
                .checked_add(key.encoded_bound())
                .ok_or_else(|| Report::new(DeduplicatorArchiveError::Encode))?;
            let seen = Timestamp::from_unix_nanos(seen_at.value(row));
            if !self.recent_keys.insert(key, seen) {
                return Err(Report::new(DeduplicatorArchiveError::DuplicateKey));
            }
        }
        Ok(())
    }

    /// Charge what streaming the checkpoint adds beside the resident keys: the parts and values of
    /// the one entry it converts at a time, and that entry's part resolvers.
    pub(crate) fn admit_encoding(&mut self) -> error_stack::Result<(), DeduplicatorArchiveError> {
        let nested = super::deduplicator::streamed_snapshot_scratch_bytes(0, self.largest_parts)
            .ok_or_else(|| Report::new(DeduplicatorArchiveError::Admission))?;
        let nested =
            u64::try_from(nested).map_err(|_| Report::new(DeduplicatorArchiveError::Admission))?;
        let conversion = self
            .largest_key_bytes
            .checked_add(nested)
            .ok_or_else(|| Report::new(DeduplicatorArchiveError::Admission))?;
        self.charge_more(conversion)
    }

    /// Stream the native keyspace checkpoint a deduplicator branch of the lifetime `incarnation`
    /// restores from into `output`, converting one entry at a time.
    pub(crate) fn write_checkpoint(
        &self,
        incarnation: Option<u64>,
        output: &mut dyn Write,
        cancellation: &Cancellation,
    ) -> error_stack::Result<(), DeduplicatorArchiveError> {
        write_deduplicator_snapshot(
            incarnation,
            self.recent_keys.iter(),
            self.largest_parts,
            output,
            cancellation,
        )
        .change_context(DeduplicatorArchiveError::Encode)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use arrow_array::{
        BinaryArray, BooleanArray, DurationNanosecondArray, FixedSizeListArray, Float32Array,
        Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, ListArray, StringArray,
        UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    };
    use arrow_schema::{DataType, Field, TimeUnit};
    use nervix_arbitrary::Entropy;
    use nervix_execution::ExecutionConfig;
    use nonzero_ext::nonzero;
    use ordered_float::OrderedFloat;

    use super::{super::deduplicator::decode_deduplicator_snapshot, *};

    /// A key field type, bounded to two collection levels over any supported scalar.
    fn generated_key_type(entropy: &mut Entropy<'_>, depth: usize) -> DataType {
        let bound = if depth == 0 {
            nonzero!(17_usize)
        } else {
            nonzero!(19_usize)
        };
        match entropy.index(bound) {
            0 => DataType::Int8,
            1 => DataType::Int16,
            2 => DataType::Int32,
            3 => DataType::Int64,
            4 => DataType::UInt8,
            5 => DataType::UInt16,
            6 => DataType::UInt32,
            7 => DataType::UInt64,
            8 => DataType::Float32,
            9 => DataType::Float64,
            10 => DataType::Boolean,
            11 => DataType::Utf8,
            12 => DataType::Binary,
            13 => DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
            14 => DataType::Duration(TimeUnit::Nanosecond),
            15 => DataType::Decimal128(10, 2),
            16 => DataType::Decimal256(40, 4),
            index => {
                let element = StdArc::new(Field::new_list_field(
                    generated_key_type(entropy, depth - 1),
                    true,
                ));
                if index == 17 {
                    DataType::List(element)
                } else {
                    DataType::FixedSizeList(element, 2)
                }
            }
        }
    }

    /// One key part as its exact representation, so a float compares by its bits.
    #[derive(Debug, PartialEq, Eq)]
    enum ExactPart {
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
        List(Vec<ExactPart>),
        Decimal(nervix_models::i256),
    }

    impl From<&ReorderKeyPart> for ExactPart {
        fn from(part: &ReorderKeyPart) -> Self {
            match part {
                ReorderKeyPart::Null => Self::Null,
                ReorderKeyPart::Boolean(value) => Self::Boolean(*value),
                ReorderKeyPart::Int64(value) => Self::Int64(*value),
                ReorderKeyPart::UInt64(value) => Self::UInt64(*value),
                ReorderKeyPart::Float32(OrderedFloat(value)) => Self::Float32(value.to_bits()),
                ReorderKeyPart::Float64(OrderedFloat(value)) => Self::Float64(value.to_bits()),
                ReorderKeyPart::Utf8(value) => Self::Utf8(value.clone()),
                ReorderKeyPart::Bytes(value) => Self::Bytes(value.clone()),
                ReorderKeyPart::Datetime(value) => Self::Datetime(*value),
                ReorderKeyPart::Duration(value) => Self::Duration(*value),
                ReorderKeyPart::List(values) => Self::List(values.iter().map(Self::from).collect()),
                ReorderKeyPart::Decimal(value) => Self::Decimal(**value),
            }
        }
    }

    /// One published key as its exact parts and its `seen_at` time.
    #[derive(Debug, PartialEq, Eq)]
    struct ExactKey {
        parts: Vec<ExactPart>,
        seen_at: Timestamp,
    }

    fn exact_keys(keys: &[PublishedDeduplicatorKey]) -> Vec<ExactKey> {
        let mut exact = Vec::with_capacity(keys.len());
        for published in keys {
            let mut parts = Vec::with_capacity(published.key.parts().len());
            for part in published.key.parts() {
                parts.push(ExactPart::from(part));
            }
            exact.push(ExactKey {
                parts,
                seen_at: published.seen_at,
            });
        }
        exact
    }

    fn executor() -> Executor {
        Executor::new(ExecutionConfig::default()).assured("default bounds are valid")
    }

    fn key_schema(key_types: &[DataType]) -> StdArc<ArrowSchema> {
        let mut fields = Vec::with_capacity(key_types.len() + 1);
        for (index, data_type) in key_types.iter().enumerate() {
            fields.push(Field::new(
                format!("event_field_{index}"),
                data_type.clone(),
                true,
            ));
        }
        fields.push(Field::new(
            nervix_backup::DEDUPLICATOR_SEEN_AT_COLUMN,
            DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
            false,
        ));
        StdArc::new(ArrowSchema::new(fields))
    }

    fn four_bytes(entropy: &mut Entropy<'_>) -> [u8; 4] {
        [
            entropy.byte(),
            entropy.byte(),
            entropy.byte(),
            entropy.byte(),
        ]
    }

    /// A column of `rows` generated values of `data_type`, each valid or null as `entropy` picks.
    fn generated_column(entropy: &mut Entropy<'_>, data_type: &DataType, rows: usize) -> ArrayRef {
        macro_rules! values {
            ($array:ty, $value:expr) => {{
                let mut values = Vec::with_capacity(rows);
                for _ in 0..rows {
                    if entropy.flag() {
                        values.push(None);
                    } else {
                        values.push(Some($value));
                    }
                }
                let array: ArrayRef = StdArc::new(<$array>::from(values));
                array
            }};
        }
        match data_type {
            DataType::Int8 => values!(Int8Array, i8::from_le_bytes([entropy.byte()])),
            DataType::Int16 => {
                values!(
                    Int16Array,
                    i16::from_le_bytes([entropy.byte(), entropy.byte()])
                )
            }
            DataType::Int32 => values!(Int32Array, i32::from_le_bytes(four_bytes(entropy))),
            DataType::Int64 => values!(Int64Array, entropy.any_i64()),
            DataType::UInt8 => values!(UInt8Array, entropy.byte()),
            DataType::UInt16 => {
                values!(
                    UInt16Array,
                    u16::from_le_bytes([entropy.byte(), entropy.byte()])
                )
            }
            DataType::UInt32 => values!(UInt32Array, u32::from_le_bytes(four_bytes(entropy))),
            DataType::UInt64 => values!(UInt64Array, entropy.any_u64()),
            DataType::Float32 => {
                values!(
                    Float32Array,
                    f32::from_bits(u32::from_le_bytes(four_bytes(entropy)))
                )
            }
            DataType::Float64 => values!(Float64Array, f64::from_bits(entropy.any_u64())),
            DataType::Boolean => values!(BooleanArray, entropy.flag()),
            DataType::Utf8 => values!(StringArray, {
                let length = entropy.count(4);
                let mut text = String::with_capacity(length);
                for _ in 0..length {
                    text.push(entropy.pick(['a', 'é', '7', '\u{1F600}']));
                }
                text
            }),
            DataType::Binary => {
                let mut values = Vec::with_capacity(rows);
                for _ in 0..rows {
                    if entropy.flag() {
                        values.push(None);
                        continue;
                    }
                    let length = entropy.count(4);
                    let mut bytes = Vec::with_capacity(length);
                    for _ in 0..length {
                        bytes.push(entropy.byte());
                    }
                    values.push(Some(bytes));
                }
                let array: ArrayRef = StdArc::new(BinaryArray::from_iter(values));
                array
            }
            DataType::Timestamp(_, zone) => {
                let mut values = Vec::with_capacity(rows);
                for _ in 0..rows {
                    if entropy.flag() {
                        values.push(None);
                    } else {
                        values.push(Some(entropy.any_i64()));
                    }
                }
                let array = TimestampNanosecondArray::from(values).with_timezone_opt(zone.clone());
                let array: ArrayRef = StdArc::new(array);
                array
            }
            DataType::Duration(TimeUnit::Nanosecond) => {
                values!(DurationNanosecondArray, entropy.any_i64())
            }
            // Values well within their digits: below ten to the tenth for ten digits, and any 64-bit
            // integer for forty.
            DataType::Decimal128(_, _) => {
                let mut values = Vec::with_capacity(rows);
                for _ in 0..rows {
                    if entropy.flag() {
                        values.push(None);
                    } else {
                        values.push(Some(i128::from(entropy.any_i64() % 10_000_000_000)));
                    }
                }
                let array =
                    arrow_array::Decimal128Array::from(values).with_data_type(data_type.clone());
                let array: ArrayRef = StdArc::new(array);
                array
            }
            DataType::Decimal256(_, _) => {
                let mut values = Vec::with_capacity(rows);
                for _ in 0..rows {
                    if entropy.flag() {
                        values.push(None);
                    } else {
                        values.push(Some(nervix_models::i256::from_i128(i128::from(
                            entropy.any_i64(),
                        ))));
                    }
                }
                let array =
                    arrow_array::Decimal256Array::from(values).with_data_type(data_type.clone());
                let array: ArrayRef = StdArc::new(array);
                array
            }
            DataType::List(field) => {
                let mut offsets = vec![0_i32];
                let mut nulls = arrow_buffer::NullBufferBuilder::new(rows);
                let mut count = 0;
                for _ in 0..rows {
                    let valid = entropy.flag();
                    nulls.append(valid);
                    if valid {
                        count += entropy.count(3);
                    }
                    offsets
                        .push(i32::try_from(count).assured("bounded generated list offsets fit"));
                }
                let child = generated_column(entropy, field.data_type(), count);
                StdArc::new(
                    ListArray::try_new(
                        field.clone(),
                        arrow_buffer::OffsetBuffer::new(arrow_buffer::ScalarBuffer::from(offsets)),
                        child,
                        nulls.finish(),
                    )
                    .assured("generated lists match the field"),
                )
            }
            DataType::FixedSizeList(field, width) => {
                let mut nulls = arrow_buffer::NullBufferBuilder::new(rows);
                for _ in 0..rows {
                    nulls.append(entropy.flag());
                }
                let count = rows * usize::try_from(*width).assured("the fixture width is positive");
                let child = generated_column(entropy, field.data_type(), count);
                StdArc::new(
                    FixedSizeListArray::try_new(field.clone(), *width, child, nulls.finish())
                        .assured("generated fixed lists match the field"),
                )
            }
            other => unreachable!("the generator only picks key types, not {other}"),
        }
    }

    /// Build the keys through the production normalizer, keeping the original Arrow columns
    /// independently to check normalization and reconstruction together.
    fn generated_keyspace(
        entropy: &mut Entropy<'_>,
        key_types: &[DataType],
    ) -> (ExpiryMap<DeduplicatorKey, Timestamp>, Vec<ArrayRef>) {
        let rows = entropy.count(8);
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(key_types.len());
        columns.push(StdArc::new(UInt64Array::from(
            (0..u64::try_from(rows).assured("the generated row count fits")).collect::<Vec<_>>(),
        )));
        for data_type in &key_types[1..] {
            columns.push(generated_column(entropy, data_type, rows));
        }
        let typed = columns
            .iter()
            .map(|column| {
                VmTypedArray::try_from_array_ref(column.clone())
                    .assured("every generated key type is a VM typed array")
            })
            .collect::<Vec<_>>();
        let mut keys = ExpiryMap::new();
        for row in 0..rows {
            let parts = typed
                .iter()
                .map(|column| named_key_part(column, row))
                .collect();
            let seen_at = Timestamp::from_unix_nanos(entropy.any_i64());
            assert!(keys.insert(DeduplicatorKey::new(parts), seen_at));
        }
        (keys, columns)
    }

    /// `keys` with `batch` admitted in one bulk job, as restore conversion admits a key group,
    /// and what admitting it returned.
    async fn admit_into(
        executor: &Executor,
        mut keys: ArchivedDeduplicatorKeys,
        batch: RecordBatch,
    ) -> (
        ArchivedDeduplicatorKeys,
        error_stack::Result<(), DeduplicatorArchiveError>,
    ) {
        // The input is already built by the fixture. Only the admitted keys draw on Data.
        let charge = executor.charge_nothing(nervix_execution::DataKind::Source);
        executor
            .run(
                nervix_execution::CpuForm::Behind(nervix_execution::CpuSemaphore::Control),
                charge,
                move |_charge, cancellation| {
                    let admitted = keys.admit_group(&batch, cancellation);
                    (keys, admitted)
                },
            )
            .await
            .assured("the admission job runs")
    }

    /// The native checkpoint a restored keyspace converts into, and the restore metadata the
    /// conversion took.
    struct Converted {
        checkpoint: Vec<u8>,
        charged_bytes: u64,
    }

    /// `keys` converted into the checkpoint of the branch lifetime `incarnation` in one bulk job.
    async fn converted(
        executor: &Executor,
        mut keys: ArchivedDeduplicatorKeys,
        incarnation: Option<u64>,
    ) -> Converted {
        keys.admit_encoding()
            .assured("a bounded keyspace's conversion is admitted");
        let charge = executor
            .reserve_admission(nervix_execution::DataKind::Source)
            .await
            .assured("a one-byte test charge is admitted");
        executor
            .run(
                nervix_execution::CpuForm::Behind(nervix_execution::CpuSemaphore::Control),
                charge,
                move |_charge, cancellation| {
                    let mut checkpoint = Vec::new();
                    keys.write_checkpoint(incarnation, &mut checkpoint, cancellation)
                        .assured("a restored keyspace streams");
                    assert!(
                        u64::try_from(checkpoint.len()).assured("a test checkpoint fits 64 bits")
                            <= keys.encoded_bound(),
                        "the checkpoint stays within the disk bound reserved for it"
                    );
                    Converted {
                        checkpoint,
                        charged_bytes: keys.charged_bytes,
                    }
                },
            )
            .await
            .assured("the encoding job runs")
    }

    /// The keys `keyspace` archives, restored, with the lengths of the groups they were archived in.
    async fn archived_and_restored(
        executor: &Executor,
        keyspace: &CapturedDeduplicatorKeyspace,
        schema: &StdArc<ArrowSchema>,
        limit: u64,
    ) -> (ArchivedDeduplicatorKeys, Vec<u64>) {
        let mut restored = ArchivedDeduplicatorKeys::new(executor);
        let mut lengths = Vec::new();
        for group in keyspace
            .groups(schema, limit)
            .assured("the keyspace groups")
        {
            let bytes = keyspace
                .encode_group(executor, schema, group)
                .await
                .assured("a bounded key group encodes");
            lengths.push(u64::try_from(bytes.len()).assured("a test group's length fits 64 bits"));
            let decoded = RuntimeRecordBatch::decode_arrow_snapshot_section(
                executor,
                StdArc::clone(schema),
                bytes,
            )
            .await
            .assured("an encoded key group decodes under its exact schema");
            let (keys, admitted) = admit_into(executor, restored, decoded.batch().clone()).await;
            admitted.assured("archived keys of the keyspace's own shape are admitted");
            restored = keys;
        }
        (restored, lengths)
    }

    /// The native checkpoint behind an admitted immutable view, through the production staging
    /// and mapping owners. The property compares every complete encoded archive group.
    async fn mapped_keyspace(
        executor: &Executor,
        revision: u64,
        keys: &PublishedKeys,
        schema: &ArrowSchema,
    ) -> CapturedDeduplicatorKeyspace {
        let directory = tempfile::tempdir().assured("property staging directory opens");
        let staging = super::super::snapshot_staging::SnapshotStaging::new(
            directory.path().to_path_buf(),
            executor.clone(),
            super::super::snapshot_staging::SnapshotStagingLimits::default(),
        );
        let native = super::super::deduplicator::encode_deduplicator_snapshot(keys)
            .assured("bounded current keys encode");
        let mut writer = staging
            .try_stage(u64::try_from(native.len()).assured("bounded native bytes fit"))
            .await
            .assured("the native view has disk quota");
        let native = executor
            .charge_owned(nervix_execution::DataKind::Source, native)
            .await
            .assured("bounded fixture bytes are admitted");
        writer
            .write_chunk(native)
            .await
            .assured("the native bytes are staged");
        let mapped = writer
            .finish_artifact()
            .await
            .assured("the native artifact finishes")
            .into_mapped()
            .await
            .assured("the native view is admitted");
        CapturedDeduplicatorKeyspace::stored(executor, revision, mapped, schema)
            .await
            .assured("the current native keyspace opens")
    }

    #[nervix_primitives::test]
    async fn missing_fixed_arrays_use_their_masked_width_in_each_archive_group() {
        let items = StdArc::new(Field::new_list_field(DataType::Int64, false));
        let schema = key_schema(&[DataType::UInt64, DataType::FixedSizeList(items, 4)]);
        let mut keys = ExpiryMap::new();
        for id in [1, 2] {
            assert!(keys.insert(
                DeduplicatorKey::new(vec![ReorderKeyPart::UInt64(id), ReorderKeyPart::Null]),
                Timestamp::from_unix_nanos(123),
            ));
        }
        let generation = StdArc::new(Generation {
            owner_bytes: 0,
            _private: None,
            revision: 1,
            value: PublishedKeys {
                incarnation: None,
                keys: ReplicatedDeduplicatorState::published_keys(&keys),
            },
        });
        let executor = Executor::default();
        let stored = mapped_keyspace(&executor, 1, &generation.value, &schema).await;
        let published = CapturedDeduplicatorKeyspace::from_generation(generation);
        for keyspace in [published, stored] {
            assert_eq!(
                keyspace.groups(&schema, 64).assured("groups fit"),
                [0..1, 1..2]
            );
        }
    }

    /// A decimal column stores 16 or 32 bytes for each row, a missing value's included. A present
    /// decimal counts the wider column's bytes, since a key part does not know its column's digits.
    /// Each key here also counts 8 bytes for its first-seen time and 8 for its `U64`, so under 64
    /// bytes two keys missing a narrow decimal (32 each) share a group and two missing a wide one
    /// (48 each) do not.
    #[nervix_primitives::test]
    async fn decimal_keys_count_their_column_width_in_each_archive_group() {
        for (decimal, expected) in [
            (DataType::Decimal128(10, 2), vec![0..1, 1..2, 2..4]),
            (DataType::Decimal256(40, 4), vec![0..1, 1..2, 2..3, 3..4]),
        ] {
            let schema = key_schema(&[DataType::UInt64, decimal]);
            let price = |unscaled| {
                ReorderKeyPart::Decimal(Box::new(nervix_models::i256::from_i128(unscaled)))
            };
            let mut keys = ExpiryMap::new();
            for (id, part) in [
                (1, price(1990)),
                (2, price(-5)),
                (3, ReorderKeyPart::Null),
                (4, ReorderKeyPart::Null),
            ] {
                assert!(keys.insert(
                    DeduplicatorKey::new(vec![ReorderKeyPart::UInt64(id), part]),
                    Timestamp::from_unix_nanos(123),
                ));
            }
            let generation = StdArc::new(Generation {
                owner_bytes: 0,
                _private: None,
                revision: 1,
                value: PublishedKeys {
                    incarnation: None,
                    keys: ReplicatedDeduplicatorState::published_keys(&keys),
                },
            });
            let executor = Executor::default();
            let stored = mapped_keyspace(&executor, 1, &generation.value, &schema).await;
            let published = CapturedDeduplicatorKeyspace::from_generation(generation);
            for keyspace in [published, stored] {
                assert_eq!(keyspace.groups(&schema, 64).assured("groups fit"), expected);
            }
        }
    }

    /// A narrow decimal takes 16 bytes of its Arrow column and a 32-byte box of the restored key, so
    /// the archive's groups alone do not cover a keyspace keyed by one.
    #[nervix_primitives::test]
    async fn keys_of_one_narrow_decimal_stay_within_their_conversion_bound() {
        const KEYS: u64 = 2_000;
        let schema = key_schema(&[DataType::Decimal128(10, 2)]);
        let mut keys = ExpiryMap::new();
        for unscaled in 0..KEYS {
            let price = ReorderKeyPart::Decimal(Box::new(i256::from_i128(unscaled.into())));
            let seen_at = i64::try_from(unscaled).assured("two thousand keys fit 64 bits");
            assert!(keys.insert(
                DeduplicatorKey::new(vec![price]),
                Timestamp::from_unix_nanos(seen_at),
            ));
        }
        let keyspace = CapturedDeduplicatorKeyspace::from_generation(StdArc::new(Generation {
            owner_bytes: 0,
            _private: None,
            revision: 1,
            value: PublishedKeys {
                incarnation: None,
                keys: ReplicatedDeduplicatorState::published_keys(&keys),
            },
        }));
        let executor = executor();
        let (restored, groups) =
            archived_and_restored(&executor, &keyspace, &schema, 16 * 1024).await;
        let charged = converted(&executor, restored, None).await.charged_bytes;
        let most =
            restored_keyspace_bytes(KEYS, &schema, groups).assured("a small keyspace has a bound");
        assert!(
            charged <= most,
            "the conversion takes {charged} of {most} bytes"
        );
        let box_bytes =
            u64::try_from(std::mem::size_of::<i256>()).assured("an integer's size fits 64 bits");
        assert!(
            charged > most - KEYS * box_bytes,
            "the groups alone do not cover the keys' boxes"
        );
    }

    #[test]
    fn bolero_named_key_groups_reject_foreign_schema_fields() {
        bolero::check!()
            .with_iterations(64)
            .with_max_len(16)
            .for_each(|input| {
                let mut entropy = Entropy::new(input);
                let child = StdArc::new(Field::new_list_field(DataType::Int16, true));
                let trail = DataType::List(StdArc::new(Field::new_list_field(
                    DataType::FixedSizeList(child.clone(), 2),
                    true,
                )));
                let schema = key_schema(&[DataType::Int16, trail]);
                let mut fields = schema
                    .fields()
                    .iter()
                    .map(|field| field.as_ref().clone())
                    .collect::<Vec<_>>();
                match entropy.index(nonzero!(4_usize)) {
                    0 => fields[0] = fields[0].clone().with_name("unrelated_field"),
                    1 => fields.swap(0, 1),
                    2 => {
                        fields[1] = fields[1].clone().with_data_type(DataType::List(StdArc::new(
                            Field::new_list_field(DataType::FixedSizeList(child, 3), true),
                        )))
                    }
                    _ => fields[2] = fields[2].clone().with_nullable(true),
                }
                let foreign = StdArc::new(ArrowSchema::new(fields));
                let keyspace = one_key_keyspace(vec![
                    ReorderKeyPart::Int64(i64::from(i8::from_le_bytes([entropy.byte()]))),
                    ReorderKeyPart::List(vec![ReorderKeyPart::List(vec![
                        ReorderKeyPart::Int64(1),
                        ReorderKeyPart::Int64(2),
                    ])]),
                ]);
                let executor = executor();
                let runtime = nervix_primitives::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .assured("property runtime opens");
                runtime.block_on(async {
                    let before = executor.reserved(nervix_execution::DataKind::Source);
                    let payload = keyspace
                        .encode_group(&executor, &schema, 0..1)
                        .await
                        .assured("a valid group encodes under its named schema");
                    let error = RuntimeRecordBatch::decode_arrow_snapshot_section(
                        &executor, foreign, payload,
                    )
                    .await
                    .expect_err("the foreign schema must be refused");
                    assert!(
                        error
                            .current_context()
                            .to_string()
                            .contains("schema does not match")
                    );
                    assert_eq!(
                        executor.reserved(nervix_execution::DataKind::Source),
                        before
                    );
                });
            });
    }

    #[test]
    fn bolero_deduplicator_archive_keys_preserve_every_key_and_seen_at() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(2048)
            .for_each(|input| {
                let runtime = nervix_primitives::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .assured("property runtime opens");
                let executor = executor();
                let mut entropy = Entropy::new(input);
                let column_count = entropy.positive_count(nonzero!(4_usize));
                let mut key_types = Vec::with_capacity(column_count + 1);
                key_types.push(DataType::UInt64);
                for _ in 0..column_count {
                    key_types.push(generated_key_type(&mut entropy, 2));
                }
                let (keys, source) = generated_keyspace(&mut entropy, &key_types);
                let revision = entropy.any_u64();
                let incarnation = entropy.flag().then(|| entropy.any_u64());
                let limit = entropy.between(1..=96);
                let generation = StdArc::new(Generation {
                    owner_bytes: 0,
                    _private: None,
                    revision,
                    value: PublishedKeys {
                        incarnation,
                        keys: ReplicatedDeduplicatorState::published_keys(&keys),
                    },
                });
                let keyspace =
                    CapturedDeduplicatorKeyspace::from_generation(StdArc::clone(&generation));
                assert_eq!(keyspace.revision(), revision);
                assert_eq!(keyspace.incarnation(), incarnation);
                assert_eq!(keyspace.key_count(), keys.len());

                let schema = key_schema(&key_types);
                let widths = masked_key_widths(&schema).assured("bounded masks fit");
                let groups = keyspace
                    .groups(&schema, limit)
                    .assured("the keyspace groups");
                let mut next = 0;
                for group in &groups {
                    assert_eq!(group.start, next, "groups cover the keys in order");
                    assert!(group.end > group.start, "no group is empty");
                    if group.len() > 1 {
                        let mut bytes = 0_u64;
                        for published in &generation.value.keys[group.clone()] {
                            bytes = bytes
                                .checked_add(
                                    published
                                        .key
                                        .estimated_bytes(&widths)
                                        .assured("a bounded generated key has the declared fields"),
                                )
                                .assured("a few bounded keys stay far below u64::MAX bytes");
                        }
                        assert!(
                            bytes <= limit,
                            "a group of several keys stays within its bound"
                        );
                    }
                    next = group.end;
                }
                assert_eq!(next, keys.len(), "groups cover every key");

                let (conversion, group_lengths) = runtime.block_on(async {
                    let stored =
                        mapped_keyspace(&executor, revision, &generation.value, &schema).await;
                    assert_eq!(stored.revision(), keyspace.revision());
                    assert_eq!(stored.incarnation(), incarnation);
                    assert_eq!(stored.key_count(), keyspace.key_count());
                    assert_eq!(
                        stored
                            .groups(&schema, limit)
                            .assured("the stored keyspace groups"),
                        groups
                    );
                    for group in &groups {
                        let projection = match &keyspace.source {
                            KeyspaceSource::Published(published) => published,
                            _ => unreachable!("the fixture captured a publication"),
                        };
                        let columns = projection
                            .key_batch(&schema, group.clone())
                            .assured("a generated key group has every declared column");
                        for (index, column) in source.iter().enumerate() {
                            let expected = column.slice(group.start, group.len());
                            assert_eq!(columns.batch().column(index).to_data(), expected.to_data());
                        }
                        let resident = keyspace
                            .encode_group(&executor, &schema, group.clone())
                            .await
                            .assured("a published group encodes");
                        let from_stored = stored
                            .encode_group(&executor, &schema, group.clone())
                            .await
                            .assured("the corresponding stored group encodes");
                        assert_eq!(
                            from_stored.as_ref(),
                            resident.as_ref(),
                            "every complete Arrow group matches the resident path byte for byte"
                        );
                    }
                    drop(stored);
                    let (restored, lengths) =
                        archived_and_restored(&executor, &keyspace, &schema, limit).await;
                    assert_eq!(restored.len(), keys.len());
                    (converted(&executor, restored, incarnation).await, lengths)
                });
                let Converted {
                    checkpoint,
                    charged_bytes,
                } = conversion;
                let most = restored_keyspace_bytes(
                    u64::try_from(keys.len()).assured("a few keys fit 64 bits"),
                    &schema,
                    group_lengths,
                )
                .assured("a bounded keyspace's conversion fits 64 bits");
                assert!(
                    charged_bytes <= most,
                    "a conversion takes at most what the archive says of its keyspace: \
                     {charged_bytes} of {most} bytes"
                );
                assert_eq!(
                    executor.data_memory().total_bytes,
                    0,
                    "the resident keyspace's charge ends with its conversion"
                );
                let decoded = decode_deduplicator_snapshot(&checkpoint)
                    .assured("a restored checkpoint decodes as a keyspace");
                assert_eq!(
                    decoded.incarnation, incarnation,
                    "the restored keys belong to the archived branch lifetime"
                );
                assert_eq!(
                    exact_keys(&ReplicatedDeduplicatorState::published_keys(
                        &decoded.recent_keys
                    )),
                    exact_keys(&generation.value.keys),
                    "every key, its order, its exact parts and its seen_at survive the archive"
                );
                assert_eq!(
                    checkpoint,
                    super::super::deduplicator::encode_deduplicator_snapshot(&generation.value)
                        .assured("the published keys encode"),
                    "streaming writes exactly the ordinary checkpoint of the same keys"
                );
            });
    }

    fn one_key_keyspace(parts: Vec<ReorderKeyPart>) -> PublishedKeyspace {
        let mut keys = ExpiryMap::new();
        keys.insert(DeduplicatorKey::new(parts), Timestamp::from_unix_nanos(7));
        PublishedKeyspace {
            generation: StdArc::new(Generation {
                owner_bytes: 0,
                _private: None,
                revision: 1,
                value: PublishedKeys {
                    incarnation: None,
                    keys: ReplicatedDeduplicatorState::published_keys(&keys),
                },
            }),
        }
    }

    #[test]
    fn encoding_a_key_section_holds_at_most_its_charge() {
        let key_types = [
            DataType::Boolean,
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Float32,
            DataType::Float64,
            DataType::Utf8,
            DataType::Binary,
            DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
            DataType::Duration(TimeUnit::Nanosecond),
            DataType::Decimal128(10, 2),
            DataType::Decimal256(40, 4),
            DataType::List(StdArc::new(Field::new_list_field(DataType::Int64, true))),
        ];
        let schema = key_schema(&key_types);
        let keyspace = one_key_keyspace(vec![
            ReorderKeyPart::Boolean(true),
            ReorderKeyPart::Int64(-8),
            ReorderKeyPart::Int64(-16),
            ReorderKeyPart::Int64(-32),
            ReorderKeyPart::Int64(-64),
            ReorderKeyPart::UInt64(8),
            ReorderKeyPart::UInt64(16),
            ReorderKeyPart::UInt64(32),
            ReorderKeyPart::UInt64(64),
            ReorderKeyPart::Float64(OrderedFloat(1.5)),
            ReorderKeyPart::Float64(OrderedFloat(0.1)),
            ReorderKeyPart::Utf8("é".repeat(256 * 1024 + 8)),
            ReorderKeyPart::Bytes(vec![255; 32 * 1024 + 3]),
            ReorderKeyPart::Datetime(7),
            ReorderKeyPart::Duration(9),
            ReorderKeyPart::Decimal(Box::new(i256::from_i128(-1_999))),
            ReorderKeyPart::Decimal(Box::new(i256::from_i128(199_999))),
            ReorderKeyPart::Null,
        ]);
        assert_key_section_charge(&keyspace, &schema, 0..1);
        assert_key_section_charge(&keyspace, &schema, 0..0);

        let schema = key_schema(&[
            DataType::Null,
            DataType::Boolean,
            DataType::Utf8,
            DataType::Binary,
            DataType::FixedSizeList(
                StdArc::new(Field::new_list_field(DataType::Int64, false)),
                128,
            ),
        ]);
        let null_key = one_key_keyspace(vec![ReorderKeyPart::Null; 5]);
        assert_key_section_charge(&null_key, &schema, 0..1);
    }

    fn assert_key_section_charge(
        keyspace: &PublishedKeyspace,
        schema: &StdArc<ArrowSchema>,
        group: Range<usize>,
    ) {
        use nervix_execution::BudgetedBuffer;

        use crate::{runtime_schema::write_ipc_stream, test_allocator::peak_of};

        let charge = PublishedKeyspace::section_encoding(
            schema,
            &keyspace.generation.value.keys[group.clone()],
        )
        .assured("the key section has an addressable charge");
        let executor = executor();
        let section = executor
            .try_reserve(nervix_execution::DataKind::Source, charge.encoded)
            .assured("the idle bulk pool admits the encoded section");
        let (peak, written) = peak_of(|| {
            let (projection_peak, batch) = peak_of(|| {
                keyspace
                    .key_batch(schema, group)
                    .assured("the keys fit their declared columns")
            });
            assert!(
                projection_peak <= charge.projection,
                "the key columns hold {projection_peak} bytes, charged {}",
                charge.projection
            );
            let mut buffer = BudgetedBuffer::with_limit(section, u64::MAX);
            write_ipc_stream(&mut buffer, batch.batch()).assured("the key section writes");
            let written = ChargedBytes::from_buffer(buffer);
            drop(batch);
            written
        });
        let length = u64::try_from(written.len()).assured("the section's length fits u64");
        assert!(length <= charge.encoded, "{length} bytes exceed {charge:?}");
        let total = charge
            .working()
            .assured("the working charge for a bounded group fits u64")
            .checked_add(charge.encoded)
            .assured("the full charge for a bounded group fits u64");
        assert!(
            peak <= total,
            "the key section holds {peak} bytes, charged {total} ({charge:?})"
        );
        eprintln!(
            "The key section holds {peak} bytes with {total} charged, and writes {length} bytes"
        );
    }

    fn key_batch_error(
        parts: Vec<ReorderKeyPart>,
        key_types: &[DataType],
    ) -> DeduplicatorArchiveError {
        let keyspace = one_key_keyspace(parts);
        let error = keyspace
            .key_batch(&key_schema(key_types), 0..1)
            .expect_err("a key that does not fit its columns is refused");
        *error.current_context()
    }

    #[test]
    fn key_columns_refuse_parts_their_type_does_not_produce() {
        assert_eq!(
            key_batch_error(vec![ReorderKeyPart::Int64(300)], &[DataType::Int8]),
            DeduplicatorArchiveError::KeyPart { column: 0 },
            "an integer outside the column's type was never this column's part"
        );
        assert_eq!(
            key_batch_error(
                vec![ReorderKeyPart::Float64(OrderedFloat(0.1))],
                &[DataType::Float32]
            ),
            DeduplicatorArchiveError::KeyPart { column: 0 },
            "a double that no single-precision value widens to was never this column's part"
        );
        assert_eq!(
            key_batch_error(
                vec![ReorderKeyPart::Utf8("a".to_string())],
                &[DataType::Binary]
            ),
            DeduplicatorArchiveError::KeyPart { column: 0 }
        );
        assert_eq!(
            key_batch_error(
                vec![ReorderKeyPart::Boolean(true)],
                &[DataType::List(StdArc::new(Field::new_list_field(
                    DataType::Int64,
                    true
                )))]
            ),
            DeduplicatorArchiveError::KeyPart { column: 0 },
            "a scalar is refused in a list column"
        );
        assert_eq!(
            key_batch_error(
                vec![ReorderKeyPart::Int64(1)],
                &[DataType::Int64, DataType::Int64]
            ),
            DeduplicatorArchiveError::KeyArity {
                expected: 2,
                found: 1
            }
        );
        let keyspace = one_key_keyspace(vec![ReorderKeyPart::Null]);
        let no_seen_at = StdArc::new(ArrowSchema::empty());
        let error = keyspace
            .key_batch(&no_seen_at, 0..1)
            .expect_err("a schema without its seen_at column is refused");
        assert_eq!(
            error.current_context(),
            &DeduplicatorArchiveError::SeenAtColumn
        );
    }

    fn archived_batch(keys: ArrayRef, seen_at: ArrayRef) -> RecordBatch {
        let schema = StdArc::new(ArrowSchema::new(vec![
            Field::new("event_field", keys.data_type().clone(), true),
            Field::new("seen_at", seen_at.data_type().clone(), true),
        ]));
        RecordBatch::try_new(schema, vec![keys, seen_at]).assured("the test columns align")
    }

    #[nervix_primitives::test]
    async fn restoring_keys_refuses_repeated_keys_and_missing_seen_at_times() {
        let executor = executor();
        let fresh = || ArchivedDeduplicatorKeys::new(&executor);
        let seen_at: ArrayRef = StdArc::new(
            TimestampNanosecondArray::from(vec![Some(1), Some(2)]).with_timezone("+00:00"),
        );
        let repeated: ArrayRef = StdArc::new(Int32Array::from(vec![Some(4), Some(4)]));
        let (_, admitted) = admit_into(
            &executor,
            fresh(),
            archived_batch(repeated, StdArc::clone(&seen_at)),
        )
        .await;
        let error = admitted.expect_err("a keyspace holds every key once");
        assert_eq!(
            error.current_context(),
            &DeduplicatorArchiveError::DuplicateKey
        );

        let keys: ArrayRef = StdArc::new(Int32Array::from(vec![Some(4), Some(5)]));
        let missing: ArrayRef = StdArc::new(
            TimestampNanosecondArray::from(vec![Some(1), None]).with_timezone("+00:00"),
        );
        let (_, admitted) = admit_into(
            &executor,
            fresh(),
            archived_batch(StdArc::clone(&keys), missing),
        )
        .await;
        let error = admitted.expect_err("every archived key was seen at some time");
        assert_eq!(
            error.current_context(),
            &DeduplicatorArchiveError::MissingSeenAt
        );

        let not_a_time: ArrayRef = StdArc::new(Int64Array::from(vec![Some(1), Some(2)]));
        let (_, admitted) = admit_into(&executor, fresh(), archived_batch(keys, not_a_time)).await;
        let error = admitted.expect_err("seen_at is a nanosecond timestamp");
        assert_eq!(
            error.current_context(),
            &DeduplicatorArchiveError::SeenAtColumn
        );

        let keys: ArrayRef = StdArc::new(Int32Array::from(vec![Some(4), None]));
        let (restored, admitted) =
            admit_into(&executor, fresh(), archived_batch(keys, seen_at)).await;
        admitted.assured("distinct keys with their times are admitted");
        let converted = converted(&executor, restored, None).await;
        let decoded = decode_deduplicator_snapshot(&converted.checkpoint)
            .assured("a restored checkpoint decodes");
        let published = ReplicatedDeduplicatorState::published_keys(&decoded.recent_keys);
        assert_eq!(
            exact_keys(&published),
            vec![
                ExactKey {
                    parts: vec![ExactPart::Int64(4)],
                    seen_at: Timestamp::from_unix_nanos(1),
                },
                ExactKey {
                    parts: vec![ExactPart::Null],
                    seen_at: Timestamp::from_unix_nanos(2),
                },
            ],
            "a 32-bit key widens as a branch task widens it, and a null stays a null part"
        );
    }

    /// The resident keyspace is charged to the restore metadata budget as its keys arrive. Keys the
    /// budget has no room for now are refused at once with what the conversion needs, rather than
    /// waited for beside the keys already held or grown uncharged.
    #[nervix_primitives::test]
    async fn the_resident_keyspace_reports_the_data_it_needs() {
        let config = ExecutionConfig::default();
        let budget = config.data.data.as_u64();
        let executor = Executor::new(config).assured("default bounds are valid");
        let keys: ArrayRef = StdArc::new(StringArray::from(vec![
            Some("a".repeat(3 * 1024 * 1024)),
            Some("b".repeat(1024)),
        ]));
        let seen_at: ArrayRef = StdArc::new(
            TimestampNanosecondArray::from(vec![Some(1), Some(2)]).with_timezone("+00:00"),
        );
        let batch = archived_batch(keys, seen_at);
        let restored = ArchivedDeduplicatorKeys::new(&executor);
        assert_eq!(
            executor.data_memory().total_bytes,
            0,
            "a keyspace without keys holds nothing"
        );
        let (restored, admitted) = admit_into(&executor, restored, batch.clone()).await;
        admitted.assured("two keys fit the restore metadata budget");
        let needed = restored.charged_bytes;
        assert!(
            needed > 3 * 1024 * 1024 + 1024,
            "the resident keys' entries, parts and values are charged: {needed}"
        );
        let charged = executor.data_memory().total_bytes;
        assert!(
            (needed..=needed + RESIDENT_GROWTH_BYTES).contains(&charged),
            "the keys are charged, and at most one growth step ahead of them: {charged}"
        );
        drop(restored);
        assert_eq!(executor.data_memory().total_bytes, 0);

        // Room for exactly the keys holds them: growing ahead of them is optional.
        let occupied = executor
            .try_reserve(nervix_execution::DataKind::Source, budget - needed)
            .assured("the test occupies the restore metadata budget but for the keys");
        let fits = ArchivedDeduplicatorKeys::new(&executor);
        let (fits, admitted) = admit_into(&executor, fits, batch.clone()).await;
        admitted.assured("the room holds exactly the keys");
        drop((occupied, fits));

        let occupied = executor
            .try_reserve(nervix_execution::DataKind::Source, budget - needed + 1)
            .assured("the test occupies one byte of the keys' room");
        let restored = ArchivedDeduplicatorKeys::new(&executor);
        let (restored, admitted) = admit_into(&executor, restored, batch).await;
        let error = admitted.expect_err("a keyspace the budget cannot hold now is refused");
        assert_eq!(
            error.current_context(),
            &DeduplicatorArchiveError::Admission
        );
        assert_eq!(
            nervix_execution::Shortfall::beneath(&error),
            Some(nervix_execution::Shortfall {
                charge: nervix_execution::DataKind::Source.into(),
                needed,
            }),
            "the refusal names what the keys need"
        );
        drop((occupied, restored));
        assert_eq!(executor.data_memory().total_bytes, 0);
    }
}
