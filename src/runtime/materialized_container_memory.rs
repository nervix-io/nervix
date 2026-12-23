//! What each step of encoding a sealed container takes and where it takes it from, and what
//! opening one takes.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The charge of every step that encodes or opens a sealed container, each derived from
//!   what the step builds: a group's identity seal from its records' keys, its column seal from
//!   its rows' buffer layout and the framing of the schema's empty section, the header from its
//!   archive, and each opening step from the section's length and the representation it decodes
//!   into. Also the plan a page that carries a container sets aside by, the two places the encoding
//!   steps draw their memory from (the node's pools, or memory taken one step ahead), and what
//!   opening a container takes: a relay container of a given layout, which a reader admits before
//!   it receives the container, or a container held in memory, which its opener admits before it
//!   opens the container.
//! - **Depends on.** The sealed container's frames, header and sections, the representation of
//!   branch keys and their remote form, the Arrow body codec's encoding and decoding charges and
//!   the executor's memory classes.
//! - **Must not know.** Who reads a container, where it is stored, or how its bytes reach another
//!   node.
//!
//! Every derived size is asserted where its step allocates, in debug builds, so a rule that
//! underestimates fails its owner's test rather than a node.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::mem::size_of;

use arch_into::ArchInto as _;
use arrow_schema::Schema as ArrowSchema;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_execution::{ChargedBytes, CpuSemaphore, Executor, MemoryClass, Reservation};
use nervix_models::{InheritedRemoteBranchKey, RemoteRuntimeElementValue, RemoteRuntimeField};

use super::{
    BranchKey, CONTAINER_FRAME_BYTES, DecodedIdentity, MaterializedGenerationRecord,
    MaterializedRecordLayout, MaterializedSnapshotError, RestoredMaterializedRecord, RestoredRows,
    SECTION_FRAME_BYTES, SealedRecordIdentities, SealedRecordIdentity, SealedSnapshotHeader,
    SliceCursor,
};
use crate::{
    runtime_schema::{
        REMOTE_DATETIME_TEXT_CAPACITY, REMOTE_DATETIME_WRITER_CAPACITY, RowsLayout,
        RuntimeRecordBatch, SectionDecoding, SectionEncoding, alignment_padding,
    },
    std_collection_memory::{hash_set_bytes, shared_allocation_bytes},
};

/// The bytes rkyv's serializer arena heads each of its blocks with: the pointer to the next block
/// and that block's size.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "rkyv's arena heads every block with a pointer to the next block and its size"
    )
)]
const ARENA_BLOCK_HEADER_BYTES: usize = 2 * size_of::<usize>();

/// The bytes an archived string holds inline: a name or a text of up to this many bytes takes
/// nothing out of line.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "rkyv's archived string holds up to its own inline capacity inside the archived \
                  value"
    )
)]
const INLINE_TEXT_BYTES: usize = rkyv::string::repr::INLINE_CAPACITY;

/// What a container header's archive takes: the archived header alone, which holds nothing out of
/// line and needs no padding at the archive's first byte.
pub(super) fn header_bytes() -> u64 {
    size_of::<rkyv::Archived<SealedSnapshotHeader>>().arch_into()
}

/// The most bytes of `native` one archived part of `archived` bytes stands for, for each of its
/// bytes, rounded up; nothing for a part that archives to nothing.
fn per_archived_byte(native: usize, archived: usize) -> Option<u64> {
    let native: u64 = native.arch_into();
    let archived: u64 = archived.arch_into();
    if archived == 0 {
        return None;
    }
    Some(native.div_ceil(archived))
}

/// What one byte of an archived identity section stands for at most once its step allocates, by
/// the parts the section is made of: an archived identity, a key's field, a list element, an
/// inherited key's origin, and the bytes of a text or a name written out of line.
#[derive(Debug, Clone, Copy)]
struct IdentityExpansion {
    /// The remote identities a section decodes into: each part's remote value, the inline texts
    /// it holds on the heap, and one byte of heap for each byte of text out of line.
    decoded: u64,
    /// The remote identities a section is archived from: as `decoded`, with a datetime's text at
    /// the capacity its RFC 3339 writer holds.
    archived_from: u64,
    /// The serializer resolvers archiving a section holds: one for each identity, field and list
    /// element, behind the padding that aligns each list of them.
    resolvers: u64,
    /// The branch keys the decoded identities convert into, by
    /// [`BranchKey::decoded_parts`]: a key's own part beside its first field's, each further
    /// field's, each list element's, and each byte of text out of line.
    kept: u64,
}

impl IdentityExpansion {
    /// The expansion of the identity section's representation. Nothing when a ratio does not fit
    /// a `u64`.
    fn of_representation() -> Option<Self> {
        let archived = ArchivedParts::of_representation();
        Some(Self {
            decoded: archived.decoded()?,
            archived_from: archived.archived_from()?,
            resolvers: archived.resolvers()?,
            kept: archived.kept()?,
        })
    }
}

/// The archived size of each part of an identity section: an identity, a field, a list element
/// and an inherited key's origin.
#[derive(Debug, Clone, Copy)]
struct ArchivedParts {
    identity: usize,
    field: usize,
    element: usize,
    origin: usize,
}

impl ArchivedParts {
    fn of_representation() -> Self {
        Self {
            identity: size_of::<rkyv::Archived<SealedRecordIdentity>>(),
            field: size_of::<rkyv::Archived<RemoteRuntimeField>>(),
            element: size_of::<rkyv::Archived<RemoteRuntimeElementValue>>(),
            origin: size_of::<rkyv::Archived<InheritedRemoteBranchKey>>(),
        }
    }

    /// What the remote identities a section decodes into take for each archived byte. A field's
    /// name and its value's text, and an element's text, sit inline in the archive up to the inline
    /// capacity, and on the heap once decoded.
    fn decoded(&self) -> Option<u64> {
        let most = per_archived_byte(size_of::<SealedRecordIdentity>(), self.identity)?
            .max(per_archived_byte(
                size_of::<RemoteRuntimeField>().checked_add(INLINE_TEXT_BYTES.checked_mul(2)?)?,
                self.field,
            )?)
            .max(per_archived_byte(
                size_of::<RemoteRuntimeElementValue>().checked_add(INLINE_TEXT_BYTES)?,
                self.element,
            )?)
            .max(per_archived_byte(
                size_of::<InheritedRemoteBranchKey>(),
                self.origin,
            )?);
        Some(most.max(1))
    }

    /// What the remote identities a section is archived from take for each archived byte: as
    /// [`Self::decoded`], with a datetime's text at the capacity its RFC 3339 writer holds.
    fn archived_from(&self) -> Option<u64> {
        let datetime = usize::try_from(REMOTE_DATETIME_TEXT_CAPACITY).ok()?;
        let text = datetime.max(INLINE_TEXT_BYTES);
        let most = per_archived_byte(size_of::<SealedRecordIdentity>(), self.identity)?
            .max(per_archived_byte(
                size_of::<RemoteRuntimeField>()
                    .checked_add(INLINE_TEXT_BYTES)?
                    .checked_add(text)?,
                self.field,
            )?)
            .max(per_archived_byte(
                size_of::<RemoteRuntimeElementValue>().checked_add(text)?,
                self.element,
            )?)
            .max(per_archived_byte(
                size_of::<InheritedRemoteBranchKey>(),
                self.origin,
            )?);
        Some(most.max(1))
    }

    /// The serializer resolvers archiving a section holds for each archived byte: one for each
    /// identity, field and list element, behind the padding that aligns each list of them.
    fn resolvers(&self) -> Option<u64> {
        let identity = per_archived_byte(
            size_of::<rkyv::Resolver<SealedRecordIdentity>>()
                .checked_add(alignment_padding::<rkyv::Resolver<SealedRecordIdentity>>())?,
            self.identity,
        )?;
        let field = per_archived_byte(
            size_of::<rkyv::Resolver<RemoteRuntimeField>>()
                .checked_add(alignment_padding::<rkyv::Resolver<RemoteRuntimeField>>())?,
            self.field,
        )?;
        let element = per_archived_byte(
            size_of::<rkyv::Resolver<RemoteRuntimeElementValue>>()
                .checked_add(alignment_padding::<rkyv::Resolver<RemoteRuntimeElementValue>>())?,
            self.element,
        )?;
        Some(identity.max(field).max(element))
    }

    /// What the branch keys a section's identities convert into keep for each archived byte, by
    /// [`BranchKey::decoded_parts`].
    fn kept(&self) -> Option<u64> {
        let parts = BranchKey::decoded_parts()?;
        // Every parametrized key has at least one field, so its own part is counted with its first
        // field's archive; an unparametrized identity keeps nothing.
        let key = per_archived_byte(
            usize::try_from(parts.key.checked_add(parts.field)?).ok()?,
            self.identity.checked_add(self.field)?,
        )?;
        let field = per_archived_byte(usize::try_from(parts.field).ok()?, self.field)?;
        let element = per_archived_byte(usize::try_from(parts.element).ok()?, self.element)?;
        Some(key.max(field).max(element).max(parts.text_byte).max(1))
    }
}

/// What the remote identities an identity section of `length` bytes decodes into take at most,
/// by the expansion of the section's representation.
pub(super) fn identity_decoded_bound(
    length: u64,
) -> Result<u64, Report<MaterializedSnapshotError>> {
    let too_large = || Report::new(MaterializedSnapshotError::MetadataTooLarge);
    let expansion = IdentityExpansion::of_representation().ok_or_else(too_large)?;
    length.checked_mul(expansion.decoded).ok_or_else(too_large)
}

/// What decoding an identity section of `length` bytes takes on the bulk class: the aligned copy
/// of the section rkyv reads from, and the remote identities it decodes into.
pub(super) fn identity_decode_scratch(
    length: u64,
) -> Result<u64, Report<MaterializedSnapshotError>> {
    identity_decoded_bound(length)?
        .checked_add(length)
        .ok_or_else(|| Report::new(MaterializedSnapshotError::MetadataTooLarge))
}

/// What opening an identity section takes while its decoded remote identities become branch keys:
/// decode scratch plus one scalar text writer. Only one key converts at a time, and its canonical
/// text is written into its final buffer, so this bound does not grow with the number of fields.
pub(super) fn identity_open_scratch(length: u64) -> Result<u64, Report<MaterializedSnapshotError>> {
    identity_decode_scratch(length)?
        .checked_add(super::super::branch_key::KEY_CONVERSION_TRANSIENT_BYTES)
        .ok_or_else(|| Report::new(MaterializedSnapshotError::MetadataTooLarge))
}

/// What the branch keys of an identity section of `length` bytes keep once opened, at most, by the
/// expansion of the section's representation: the bound a reader admits before it holds the
/// section, which the keys' exact charge ([`identity_kept_bytes`]) stays within.
pub(super) fn identity_kept_bound(length: u64) -> Result<u64, Report<MaterializedSnapshotError>> {
    let too_large = || Report::new(MaterializedSnapshotError::MetadataTooLarge);
    let expansion = IdentityExpansion::of_representation().ok_or_else(too_large)?;
    length.checked_mul(expansion.kept).ok_or_else(too_large)
}

/// What the branch keys `identities` convert into keep, exactly as
/// [`BranchKey::conversion_bound`] counts each from its remote key.
pub(super) fn identity_kept_bytes(
    identities: &SealedRecordIdentities,
) -> Result<u64, Report<MaterializedSnapshotError>> {
    let too_large = || Report::new(MaterializedSnapshotError::MetadataTooLarge);
    let mut kept = 0_u64;
    for identity in &identities.identities {
        let conversion = BranchKey::conversion_bound(&identity.branch).ok_or_else(too_large)?;
        kept = kept.checked_add(conversion.kept).ok_or_else(too_large)?;
    }
    Ok(kept)
}

/// What one group's records take to seal their identities, counted from their keys.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct IdentityTally {
    records: u64,
    /// The heap of the records' remote keys.
    heap: u64,
    /// What archiving the keys writes beyond each archived identity.
    archived: u64,
    /// The most serializer resolvers archiving one record's key holds at once.
    nested: u64,
    /// The most one text's writer holds beside the text it grows, while the remote keys are built.
    growing: u64,
}

/// What sealing one group's identities takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct IdentitySeal {
    /// What the seal holds while it writes and gives back once the section is written: the remote
    /// identities, each with its key's heap, and the arena block the serializer's resolvers live
    /// in.
    pub(super) working: u64,
    /// The identity section, at most, which the seal keeps.
    pub(super) section: u64,
    /// The capacity the serializer's arena is built with, which its one block holds.
    pub(super) arena: usize,
}

impl IdentitySeal {
    /// What sealing an identity section of `section` bytes takes at most, from its length alone,
    /// by the expansion of its representation: the remote identities it is archived from with the
    /// string one datetime's writer frees as it grows, and the arena block that holds every
    /// resolver its archive takes.
    fn bound(section: u64) -> Result<Self, Report<MaterializedSnapshotError>> {
        let too_large = || Report::new(MaterializedSnapshotError::Admission);
        let expansion = IdentityExpansion::of_representation().ok_or_else(too_large)?;
        let remote = section
            .checked_mul(expansion.archived_from)
            .ok_or_else(too_large)?
            .checked_add(REMOTE_DATETIME_WRITER_CAPACITY)
            .ok_or_else(too_large)?;
        let resolvers = section
            .checked_mul(expansion.resolvers)
            .ok_or_else(too_large)?;
        let arena = usize::try_from(resolvers).map_err(|_| too_large())?;
        let block = arena_block_bytes(arena)?;
        Ok(Self {
            working: remote.checked_add(block).ok_or_else(too_large)?,
            section,
            arena,
        })
    }
}

/// The block an arena of capacity `arena` allocates: the power of two that holds the capacity
/// beside the block's header.
fn arena_block_bytes(arena: usize) -> Result<u64, Report<MaterializedSnapshotError>> {
    let too_large = || Report::new(MaterializedSnapshotError::Admission);
    let headed = arena
        .checked_add(ARENA_BLOCK_HEADER_BYTES)
        .ok_or_else(too_large)?;
    let block = headed.checked_next_power_of_two().ok_or_else(too_large)?;
    Ok(block.arch_into())
}

impl IdentityTally {
    /// Counts one more record, of the key `branch`.
    pub(super) fn add(
        &mut self,
        branch: &Option<BranchKey>,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        let too_large = || Report::new(MaterializedSnapshotError::Admission);
        let key = BranchKey::remote_footprint(branch).ok_or_else(too_large)?;
        self.records = self.records.checked_add(1).ok_or_else(too_large)?;
        self.heap = self.heap.checked_add(key.heap).ok_or_else(too_large)?;
        self.archived = self
            .archived
            .checked_add(key.archived)
            .ok_or_else(too_large)?;
        self.nested = self.nested.max(key.resolvers);
        self.growing = self.growing.max(key.growing);
        Ok(())
    }

    /// The identity section the records archive to, at most: the archived list of identities and
    /// the padding that aligns it, each archived identity behind the padding that aligns them, and
    /// what archiving their keys writes beyond them.
    pub(super) fn section(&self) -> Result<u64, Report<MaterializedSnapshotError>> {
        let too_large = || Report::new(MaterializedSnapshotError::Admission);
        let records = usize::try_from(self.records).map_err(|_| too_large())?;
        let root = size_of::<rkyv::Archived<SealedRecordIdentities>>()
            .checked_add(alignment_padding::<rkyv::Archived<SealedRecordIdentities>>())
            .ok_or_else(too_large)?;
        let identities = records
            .checked_mul(size_of::<rkyv::Archived<SealedRecordIdentity>>())
            .ok_or_else(too_large)?
            .checked_add(alignment_padding::<rkyv::Archived<SealedRecordIdentity>>())
            .ok_or_else(too_large)?;
        let inline = root.checked_add(identities).ok_or_else(too_large)?;
        let inline: u64 = inline.arch_into();
        inline.checked_add(self.archived).ok_or_else(too_large)
    }

    /// What sealing these identities takes: the remote identities with their keys' heap and the
    /// string one text's writer frees as it grows, the arena block whose capacity holds the
    /// resolvers of every identity beside the most one key's archive holds at once, and the
    /// section.
    pub(super) fn seal(&self) -> Result<IdentitySeal, Report<MaterializedSnapshotError>> {
        let too_large = || Report::new(MaterializedSnapshotError::Admission);
        let records = usize::try_from(self.records).map_err(|_| too_large())?;
        let remote = records
            .checked_mul(size_of::<SealedRecordIdentity>())
            .ok_or_else(too_large)?;
        let remote: u64 = remote.arch_into();
        let remote = remote
            .checked_add(self.heap)
            .ok_or_else(too_large)?
            .checked_add(self.growing)
            .ok_or_else(too_large)?;
        let resolvers = records
            .checked_mul(size_of::<rkyv::Resolver<SealedRecordIdentity>>())
            .ok_or_else(too_large)?
            .checked_add(alignment_padding::<rkyv::Resolver<SealedRecordIdentity>>())
            .ok_or_else(too_large)?;
        let nested = usize::try_from(self.nested).map_err(|_| too_large())?;
        let arena = resolvers.checked_add(nested).ok_or_else(too_large)?;
        let block = arena_block_bytes(arena)?;
        Ok(IdentitySeal {
            working: remote.checked_add(block).ok_or_else(too_large)?,
            section: self.section()?,
            arena,
        })
    }
}

/// What sealing one group's columns takes, from its rows' buffer layout `layout` and `framing`,
/// the length of the schema's empty section: the projected buffers and the gather that builds
/// them; Arrow's IPC writer, whose copy of the body and message buffers grow as vectors do; and
/// the section, which is the framing of the empty section, one alignment more for the lengths a
/// non-empty batch's messages carry, and the body.
pub(super) fn column_encoding(
    layout: &RowsLayout,
    framing: u64,
) -> Result<SectionEncoding, Report<MaterializedSnapshotError>> {
    let too_large = || Report::new(MaterializedSnapshotError::Admission);
    let projection = layout
        .projected_buffers()
        .ok_or_else(too_large)?
        .checked_add(layout.gather_working().ok_or_else(too_large)?)
        .ok_or_else(too_large)?;
    let encoded = section_bound(layout, framing)?;
    SectionEncoding::with_growing_writer(projection, encoded).ok_or_else(too_large)
}

/// The column section a group of `layout`'s rows encodes to, at most, for a schema whose empty
/// section takes `framing` bytes.
fn section_bound(
    layout: &RowsLayout,
    framing: u64,
) -> Result<u64, Report<MaterializedSnapshotError>> {
    let too_large = || Report::new(MaterializedSnapshotError::Admission);
    let body = layout.body_bytes().ok_or_else(too_large)?;
    SectionEncoding::encoded_bound(body, framing).ok_or_else(too_large)
}

/// What one group's sections of `identities` and `columns` bytes take in a container, each behind
/// its frame.
fn framed_sections(
    identities: u64,
    columns: u64,
) -> Result<u64, Report<MaterializedSnapshotError>> {
    let too_large = || Report::new(MaterializedSnapshotError::Admission);
    let frame: u64 = SECTION_FRAME_BYTES.arch_into();
    let identities = identities.checked_add(frame).ok_or_else(too_large)?;
    let columns = columns.checked_add(frame).ok_or_else(too_large)?;
    identities.checked_add(columns).ok_or_else(too_large)
}

/// What a container's framed header takes, which is the same for every container.
pub(super) fn framed_header_bytes() -> u64 {
    let frame: u64 = CONTAINER_FRAME_BYTES.arch_into();
    frame
        .checked_add(header_bytes())
        .assured("a twelve-byte frame and a header of five numbers fit a u64")
}

/// The shape of a sealed container that a reader admits memory for before it holds any of the
/// container: how many records it carries, and the exact length of each group's sections, in
/// container order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct SealedContainerLayout {
    pub(in crate::runtime) records: u64,
    pub(in crate::runtime) groups: Vec<SealedGroupLayout>,
}

/// The exact lengths of one group's record identity section and its Arrow column section.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct SealedGroupLayout {
    pub(in crate::runtime) identities: u64,
    pub(in crate::runtime) columns: u64,
}

/// A resident container and its layout.
pub(in crate::runtime) struct ResidentContainer {
    pub(in crate::runtime) bytes: ChargedBytes,
    pub(in crate::runtime) layout: SealedContainerLayout,
}

impl MaterializedRecordLayout {
    /// The row views `records` records in `groups` groups take once opened: the restored records;
    /// the keys and watermarks of the group being opened, which wait for its columns, at most every
    /// record's; each group's column charge and the shared batch its rows view; and for a relay the
    /// table that checks every record's key is unique. Refused when the counts contradict each
    /// other or the views pass `rows`' own ceiling.
    pub(super) fn of(
        records: u64,
        groups: u32,
        rows: RestoredRows,
        relay_budget: u64,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        if (records == 0) != (groups == 0) || u64::from(groups) > records {
            return Err(MaterializedSnapshotError::decoding(
                "invalid materialized group count",
            ));
        }
        let too_large = || Report::new(MaterializedSnapshotError::MetadataTooLarge);
        let record_count = usize::try_from(records).map_err(|_| too_large())?;
        let group_count = usize::try_from(groups).map_err(|_| too_large())?;
        let views = record_count
            .checked_mul(
                size_of::<RestoredMaterializedRecord>()
                    .checked_add(size_of::<DecodedIdentity>())
                    .ok_or_else(too_large)?,
            )
            .ok_or_else(too_large)?;
        let per_group = size_of::<Reservation>()
            .checked_add(shared_allocation_bytes::<RuntimeRecordBatch>().ok_or_else(too_large)?)
            .ok_or_else(too_large)?;
        let group_bytes = group_count.checked_mul(per_group).ok_or_else(too_large)?;
        let mut metadata_bytes: u64 = views
            .checked_add(group_bytes)
            .ok_or_else(too_large)?
            .arch_into();
        if let RestoredRows::Relay = rows {
            let unique = hash_set_bytes::<Option<BranchKey>>(record_count).ok_or_else(too_large)?;
            metadata_bytes = metadata_bytes.checked_add(unique).ok_or_else(too_large)?;
        }
        if rows.exceeds_ceiling(metadata_bytes, relay_budget) {
            return Err(too_large());
        }
        Ok(Self {
            records: record_count,
            groups: group_count,
            metadata_bytes,
        })
    }
}

/// What opening one group's sections takes, from their lengths alone: the bulk scratch each
/// section's decoding draws while it decodes, and what the opened rows keep of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct GroupOpening {
    /// The aligned copy and remote identities, plus one key's temporary scalar text.
    pub(super) identity_scratch: u64,
    /// What the column section's decoding borrows beside what its batch keeps.
    pub(super) column_scratch: u64,
    /// What the group's branch keys and decoded columns keep, at most.
    pub(super) kept: u64,
}

impl GroupOpening {
    /// What opening a group whose identity section takes `identities` bytes and whose column
    /// section takes `columns` bytes of a batch of `schema` takes.
    pub(super) fn of(
        schema: &ArrowSchema,
        identities: u64,
        columns: u64,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let too_large = || Report::new(MaterializedSnapshotError::MetadataTooLarge);
        let decoding = column_decoding(schema, columns)?;
        Ok(Self {
            identity_scratch: identity_open_scratch(identities)?,
            column_scratch: decoding.scratch,
            kept: identity_kept_bound(identities)?
                .checked_add(decoding.kept)
                .ok_or_else(too_large)?,
        })
    }
}

/// What decoding a column section of `length` bytes into a batch of `schema` takes, by the Arrow
/// body codec's own charge for it.
pub(super) fn column_decoding(
    schema: &ArrowSchema,
    length: u64,
) -> Result<SectionDecoding, Report<MaterializedSnapshotError>> {
    RuntimeRecordBatch::snapshot_section_decoding(schema, length)
        .ok_or_else(|| Report::new(MaterializedSnapshotError::MetadataTooLarge))
}

/// What opening a sealed container takes, by the opener's own charge rules, which its opener admits
/// before any of it is spent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct ContainerOpening {
    /// The scratch the container's decoders draw from, one section at a time, giving it back after
    /// each: the most the header's or any one section's decoding takes.
    pub(in crate::runtime) scratch: u64,
    /// What each group's branch keys and decoded columns keep at most, by their section lengths.
    pub(in crate::runtime) sections: u64,
    /// The opened rows' views and uniqueness table.
    pub(in crate::runtime) metadata: u64,
}

impl ContainerOpening {
    /// What opening `container`, a container of `rows` of `schema`'s records held whole in memory,
    /// takes on `executor`, read in place from its header and the lengths its frames declare,
    /// without decoding a section. A container whose frames end early, name another section, leave
    /// bytes over or pass a bound is refused here, as opening it would refuse it.
    pub(in crate::runtime) fn of_container(
        executor: &Executor,
        schema: &ArrowSchema,
        container: &[u8],
        rows: RestoredRows,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let mut cursor = SliceCursor::new(container);
        let header = cursor.take_header(executor.limits().snapshot_header_bytes.as_u64())?;
        let mut count = OpeningCount::new(executor, schema, header.records, header.groups, rows)?;
        for _ in 0..header.groups {
            count.add(cursor.take_group()?)?;
        }
        cursor.finish()?;
        Ok(count.finish())
    }

    /// The state-read share admitted before decoding. Each step draws its retained charges from
    /// this bound, and the opener returns the unused part once the snapshot is open.
    pub(in crate::runtime) fn kept(&self) -> Result<u64, Report<MaterializedSnapshotError>> {
        self.sections
            .checked_add(self.metadata)
            .ok_or_else(|| Report::new(MaterializedSnapshotError::MetadataTooLarge))
    }

    /// All of it, which a reader admits as one charge.
    pub(in crate::runtime) fn need(&self) -> Result<u64, Report<MaterializedSnapshotError>> {
        self.kept()?
            .checked_add(self.scratch)
            .ok_or_else(|| Report::new(MaterializedSnapshotError::MetadataTooLarge))
    }
}

/// What opening a container takes, added up one group at a time by the opener's own charge rules,
/// so that a declared layout and a container held in memory count alike.
struct OpeningCount<'a> {
    schema: &'a ArrowSchema,
    rows: RestoredRows,
    identity_limit: u64,
    section_limit: u64,
    relay_budget: u64,
    /// The opened rows' views and uniqueness table.
    metadata: u64,
    /// `metadata` with what the identity sections added so far keep beside it.
    kept_metadata: u64,
    /// The most the header's or any one section added so far takes as scratch.
    scratch: u64,
    /// What the opened rows keep of the sections added so far.
    sections: u64,
}

impl<'a> OpeningCount<'a> {
    /// The count of a container of `rows` of `schema`'s records that declares `records` records in
    /// `groups` groups, none of which it added yet.
    fn new(
        executor: &Executor,
        schema: &'a ArrowSchema,
        records: u64,
        groups: u32,
        rows: RestoredRows,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let limits = executor.limits();
        let relay_budget = executor.memory(MemoryClass::Relay).capacity_bytes;
        let layout = MaterializedRecordLayout::of(records, groups, rows, relay_budget)?;
        let metadata = layout.metadata_bytes.max(1);
        Ok(Self {
            schema,
            rows,
            identity_limit: limits.snapshot_record_bytes.as_u64(),
            section_limit: limits.snapshot_section_bytes.as_u64(),
            relay_budget,
            metadata,
            kept_metadata: metadata,
            scratch: header_bytes(),
            sections: 0,
        })
    }

    /// Adds one group. A section past its bound, or row views past the ceiling of the container's
    /// rows, are refused as opening the container would refuse them.
    fn add(&mut self, group: SealedGroupLayout) -> Result<(), Report<MaterializedSnapshotError>> {
        let too_large = || Report::new(MaterializedSnapshotError::MetadataTooLarge);
        if group.identities > self.identity_limit {
            return Err(Report::new(MaterializedSnapshotError::RecordTooLarge {
                size: group.identities,
                limit: self.identity_limit,
            }));
        }
        if group.columns > self.section_limit {
            return Err(Report::new(MaterializedSnapshotError::SectionTooLarge {
                size: group.columns,
                limit: self.section_limit,
            }));
        }
        let opening = GroupOpening::of(self.schema, group.identities, group.columns)?;
        self.kept_metadata = self
            .kept_metadata
            .checked_add(identity_kept_bound(group.identities)?)
            .ok_or_else(too_large)?;
        if self
            .rows
            .exceeds_ceiling(self.kept_metadata, self.relay_budget)
        {
            return Err(too_large());
        }
        self.scratch = self
            .scratch
            .max(opening.identity_scratch)
            .max(opening.column_scratch);
        self.sections = self
            .sections
            .checked_add(opening.kept)
            .ok_or_else(too_large)?;
        Ok(())
    }

    /// What opening the counted container takes.
    fn finish(self) -> ContainerOpening {
        ContainerOpening {
            scratch: self.scratch,
            sections: self.sections,
            metadata: self.metadata,
        }
    }
}

impl SealedContainerLayout {
    /// What opening a relay container of this layout, of `schema`'s records, takes on
    /// `executor`: the most one section's decoding takes as scratch, and the share the opened rows
    /// keep, which [`RestoredMaterializedSnapshot::open_relay`] draws every step of the opening
    /// from. A layout whose sections pass their bounds, or whose row views pass the relay's budget,
    /// is refused as opening the container would refuse it.
    ///
    /// [`RestoredMaterializedSnapshot::open_relay`]: super::RestoredMaterializedSnapshot::open_relay
    pub(in crate::runtime) fn relay_opening(
        &self,
        executor: &Executor,
        schema: &ArrowSchema,
    ) -> Result<ContainerOpening, Report<MaterializedSnapshotError>> {
        let groups = u32::try_from(self.groups.len())
            .map_err(|_| Report::new(MaterializedSnapshotError::MetadataTooLarge))?;
        let mut count =
            OpeningCount::new(executor, schema, self.records, groups, RestoredRows::Relay)?;
        for group in &self.groups {
            count.add(*group)?;
        }
        Ok(count.finish())
    }
}

/// Fills groups of records that each fit one Arrow section and one identity record, by the bound
/// of the section each would seal into, so one enormous record occupies a group of its own instead
/// of pushing a section past its limit.
#[derive(Debug, Clone)]
pub(super) struct GroupFill {
    identity_limit: u64,
    section_limit: u64,
    /// The length of the schema's empty column section.
    framing: u64,
    /// The open group's identities and its columns' layout.
    identities: IdentityTally,
    columns: RowsLayout,
    /// The open group with the record [`Self::fits`] last tried, which [`Self::join`] takes.
    trial_identities: IdentityTally,
    trial_columns: RowsLayout,
    /// Whether a group is open.
    open: bool,
}

impl GroupFill {
    /// Groups records of `schema`, whose empty column section takes `framing` bytes, within the
    /// identity record bound `identity_limit` and the section bound `section_limit`.
    pub(super) fn new(
        schema: &ArrowSchema,
        framing: u64,
        identity_limit: u64,
        section_limit: u64,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let columns =
            RowsLayout::new(schema).change_context(MaterializedSnapshotError::Admission)?;
        Ok(Self {
            identity_limit,
            section_limit,
            framing,
            identities: IdentityTally::default(),
            trial_identities: IdentityTally::default(),
            trial_columns: columns.clone(),
            columns,
            open: false,
        })
    }

    /// Adds `record`. When it closes the open group and starts the next one, the answer is the most
    /// bytes the closed group's framed sections take.
    pub(super) fn add(
        &mut self,
        record: &MaterializedGenerationRecord,
    ) -> Result<Option<u64>, Report<MaterializedSnapshotError>> {
        if self.open && !self.fits(record)? {
            let closed = self.framed()?;
            self.start(record)?;
            return Ok(Some(closed));
        }
        if self.open {
            self.join();
        } else {
            self.start(record)?;
        }
        Ok(None)
    }

    /// The most bytes the open group's two sections take behind their frames.
    pub(super) fn framed(&self) -> Result<u64, Report<MaterializedSnapshotError>> {
        framed_sections(
            self.identities.section()?,
            section_bound(&self.columns, self.framing)?,
        )
    }

    /// Whether `record` joins the open group within both bounds, leaving the group with it as the
    /// trial [`Self::join`] takes. A count past `u64` is past every bound there is, so it fits no
    /// group, exactly as an ordinary overrun.
    fn fits(
        &mut self,
        record: &MaterializedGenerationRecord,
    ) -> Result<bool, Report<MaterializedSnapshotError>> {
        self.trial_identities = self.identities;
        if self.trial_identities.add(&record.branch).is_err() {
            return Ok(false);
        }
        self.trial_columns.copy_counts_from(&self.columns);
        self.trial_columns
            .add(&record.row)
            .change_context(MaterializedSnapshotError::Admission)?;
        let identities = self.trial_identities.section();
        let columns = section_bound(&self.trial_columns, self.framing);
        let fits = match (identities, columns) {
            (Ok(identities), Ok(columns)) => {
                identities <= self.identity_limit && columns <= self.section_limit
            }
            _ => false,
        };
        Ok(fits)
    }

    /// The open group takes the record [`Self::fits`] last tried.
    fn join(&mut self) {
        self.identities = self.trial_identities;
        std::mem::swap(&mut self.columns, &mut self.trial_columns);
    }

    /// Opens the next group with `record` alone.
    fn start(
        &mut self,
        record: &MaterializedGenerationRecord,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        self.identities = IdentityTally::default();
        self.identities.add(&record.branch)?;
        self.columns.clear_counts();
        self.columns
            .add(&record.row)
            .change_context(MaterializedSnapshotError::Admission)?;
        self.open = true;
        Ok(())
    }

    /// The open group's identities.
    pub(super) fn identities(&self) -> &IdentityTally {
        &self.identities
    }

    /// The open group's columns' layout.
    pub(super) fn columns(&self) -> &RowsLayout {
        &self.columns
    }
}

/// Where encoding a resident container takes the memory each of its steps spends, and which
/// semaphore a step that cannot yield waits behind.
pub(super) enum EncodingCharges {
    /// Each step takes its memory from the bulk pool as it reaches it. The container is data-plane
    /// work, behind the data-path semaphore.
    Pools,
    /// Every step draws on `memory`, what a page set aside for its container as it selected the
    /// records: what is left of it, absent only once a step failed. Its steps wait behind
    /// `semaphore`, the semaphore of the work the page serves.
    SetAside {
        memory: Option<Reservation>,
        semaphore: CpuSemaphore,
    },
}

impl EncodingCharges {
    /// Takes `bytes` for one step: from the bulk pool, waiting for room there, or from what the page
    /// set aside.
    pub(super) async fn take(
        &mut self,
        executor: &Executor,
        bytes: u64,
    ) -> Result<Reservation, Report<MaterializedSnapshotError>> {
        match self {
            Self::Pools => executor
                .reserve(MemoryClass::Bulk, bytes.max(1))
                .await
                .change_context(MaterializedSnapshotError::Admission),
            Self::SetAside { .. } => self.draw(executor, bytes).await,
        }
    }

    /// Takes `bytes` from what the page set aside, and what that lacks as a charge the encoding
    /// requires: the page encodes within its allowance, so a share without room for it runs the
    /// page again within a larger one.
    async fn draw(
        &mut self,
        executor: &Executor,
        bytes: u64,
    ) -> Result<Reservation, Report<MaterializedSnapshotError>> {
        let Self::SetAside { memory, .. } = self else {
            return Err(Report::new(MaterializedSnapshotError::Admission));
        };
        let left = memory
            .take()
            .ok_or_else(|| Report::new(MaterializedSnapshotError::Admission))?;
        let Some(lacking) = bytes.checked_sub(left.bytes()) else {
            let (taken, rest) = left
                .split(bytes)
                .change_context(MaterializedSnapshotError::Admission)?;
            *memory = Some(rest);
            return Ok(taken);
        };
        // Everything set aside goes to this step; nothing is left for the next.
        *memory = Some(executor.charge_nothing(MemoryClass::Bulk));
        let more = executor
            .reserve(MemoryClass::Bulk, lacking)
            .await
            .change_context(MaterializedSnapshotError::Admission)?;
        left.merge(more)
            .change_context(MaterializedSnapshotError::Admission)
    }

    /// Gives back what a step only borrowed: to the pool, or to what the page set aside.
    pub(super) fn give_back(
        &mut self,
        charge: Reservation,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        match self {
            Self::Pools => {
                drop(charge);
                Ok(())
            }
            Self::SetAside { memory, .. } => {
                let left = memory
                    .take()
                    .ok_or_else(|| Report::new(MaterializedSnapshotError::Admission))?;
                let merged = left
                    .merge(charge)
                    .change_context(MaterializedSnapshotError::Admission)?;
                *memory = Some(merged);
                Ok(())
            }
        }
    }

    /// The semaphore a step of the encoding that cannot yield waits behind.
    pub(super) const fn semaphore(&self) -> CpuSemaphore {
        match self {
            Self::Pools => CpuSemaphore::DataPath,
            Self::SetAside { semaphore, .. } => *semaphore,
        }
    }

    /// Encodes one group's columns, projected by `project`, under `charge`.
    pub(super) async fn encode_columns<E: error_stack::Context>(
        &mut self,
        executor: &Executor,
        charge: SectionEncoding,
        project: impl FnMut() -> error_stack::Result<RuntimeRecordBatch, E> + Send + 'static,
    ) -> Result<ChargedBytes, Report<MaterializedSnapshotError>> {
        let unwritable = |error| {
            MaterializedSnapshotError::arrow(
                error,
                MaterializedSnapshotError::Encode {
                    reason: "the Arrow section could not be written".to_string(),
                },
            )
        };
        let body = if let Self::Pools = self {
            RuntimeRecordBatch::encode_arrow_snapshot_projection(executor, charge, project)
                .await
                .map_err(unwritable)?
        } else {
            let limit = executor.limits().snapshot_section_bytes.as_u64();
            let working_bytes = charge
                .working()
                .ok_or_else(|| Report::new(MaterializedSnapshotError::Admission))?;
            let working = self.take(executor, working_bytes).await?;
            let encoded = self.take(executor, charge.encoded.min(limit)).await?;
            let (body, working) = RuntimeRecordBatch::encode_arrow_snapshot_projection_within(
                executor,
                self.semaphore(),
                working,
                encoded,
                project,
            )
            .await
            .map_err(unwritable)?;
            self.give_back(working)?;
            body
        };
        let written: u64 = body.len().arch_into();
        debug_assert!(
            written <= charge.encoded,
            "a column section of {written} bytes outgrew the {} bytes it was charged",
            charge.encoded
        );
        Ok(body)
    }

    /// The container header's encoding, which takes exactly its archive. From the pool it waits
    /// for room.
    pub(super) async fn header(
        &mut self,
        executor: &Executor,
    ) -> Result<Reservation, Report<MaterializedSnapshotError>> {
        self.take(executor, header_bytes()).await
    }

    /// The container of `length` bytes. From the pool it waits for room. From what the page set
    /// aside, a container whose sections came out larger than the plan bounded them takes the rest
    /// as a charge it requires, within the page's allowance.
    pub(super) async fn container(
        &mut self,
        executor: &Executor,
        length: u64,
    ) -> Result<Reservation, Report<MaterializedSnapshotError>> {
        self.take(executor, length).await
    }
}

/// What encoding the resident container of the records added so far takes, for a page that sets
/// that memory aside as it selects the records: the most the encoding holds at once, step by step
/// in the order [`super::MaterializedGeneration::encode_resident_container_within`] takes it. Each
/// group borrows its identity seal's working memory and its column projection and writer for their
/// steps alone and keeps its two sections, at most what their charges name; then the header keeps
/// its archive and the container takes its sections and frames.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct ResidentEncodingPlan {
    fill: GroupFill,
    identity_limit: u64,
    section_limit: u64,
    /// The length of the schema's empty column section.
    framing: u64,
    /// What the closed groups' sections keep, at most.
    kept: u64,
    /// The most the closed groups' steps held at once.
    peak: u64,
    /// The closed groups' framed sections in the container, at most.
    framed: u64,
}

impl ResidentEncodingPlan {
    /// The plan of an empty container of `schema`'s records under `executor`'s bounds.
    pub(in crate::runtime) fn new(
        executor: &Executor,
        schema: &arrow_schema::SchemaRef,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let limits = executor.limits();
        let identity_limit = limits.snapshot_record_bytes.as_u64();
        let section_limit = limits.snapshot_section_bytes.as_u64();
        let framing = empty_section_length(schema)?;
        Ok(Self {
            fill: GroupFill::new(schema, framing, identity_limit, section_limit)?,
            identity_limit,
            section_limit,
            framing,
            kept: 0,
            peak: 0,
            framed: 0,
        })
    }

    /// The plan with `record` added as the container's next record. A record whose identity or
    /// columns alone pass their section's bound can never be sealed and is refused.
    pub(in crate::runtime) fn with(
        &self,
        record: &MaterializedGenerationRecord,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let mut next = self.clone();
        if next.fill.open && next.fill.fits(record)? {
            next.fill.join();
            return Ok(next);
        }
        if next.fill.open {
            next.close()?;
        }
        next.fill.start(record)?;
        let identity = next.fill.identities().section()?;
        if identity > next.identity_limit {
            return Err(Report::new(MaterializedSnapshotError::RecordTooLarge {
                size: identity,
                limit: next.identity_limit,
            }));
        }
        let columns = section_bound(next.fill.columns(), next.framing)?;
        if columns > next.section_limit {
            return Err(Report::new(MaterializedSnapshotError::SectionTooLarge {
                size: columns,
                limit: next.section_limit,
            }));
        }
        Ok(next)
    }

    /// Closes the open group into what the closed groups take.
    fn close(&mut self) -> Result<(), Report<MaterializedSnapshotError>> {
        let steps = self.open_steps(self.kept)?;
        self.kept = steps.kept;
        self.peak = self.peak.max(steps.peak);
        self.framed = self
            .framed
            .checked_add(steps.framed)
            .ok_or_else(|| Report::new(MaterializedSnapshotError::Admission))?;
        Ok(())
    }

    /// The open group's steps after `kept` bytes of earlier sections.
    fn open_steps(&self, kept: u64) -> Result<GroupSteps, Report<MaterializedSnapshotError>> {
        let identities = self.fill.identities().seal()?;
        let columns = column_encoding(self.fill.columns(), self.framing)?;
        GroupSteps::of(kept, &identities, &columns, self.section_limit)
    }

    /// What encoding the container of every record added so far takes.
    pub(in crate::runtime) fn need(&self) -> Result<u64, Report<MaterializedSnapshotError>> {
        let too_large = || Report::new(MaterializedSnapshotError::Admission);
        let mut peak = self.peak;
        let mut kept = self.kept;
        let mut framed = self.framed;
        if self.fill.open {
            let steps = self.open_steps(kept)?;
            peak = peak.max(steps.peak);
            kept = steps.kept;
            framed = framed.checked_add(steps.framed).ok_or_else(too_large)?;
        }
        GroupSteps::with_container(peak, kept, framed)
    }

    /// What encoding a container of one group of at most `rows` of `schema`'s records whose
    /// columns hold at most `bytes` bytes, as a page counts them, takes under `executor`'s bounds,
    /// by this plan's own charges: the most a page that may return that much sets aside for its
    /// container, when the group's identity section is at its bound.
    pub(in crate::runtime) fn bound(
        executor: &Executor,
        schema: &arrow_schema::SchemaRef,
        rows: u64,
        bytes: u64,
    ) -> Result<u64, Report<MaterializedSnapshotError>> {
        let too_large = || Report::new(MaterializedSnapshotError::Admission);
        let limits = executor.limits();
        let section_limit = limits.snapshot_section_bytes.as_u64();
        let identities = IdentitySeal::bound(limits.snapshot_record_bytes.as_u64())?;
        let layout = RowsLayout::bound(schema, rows, bytes)
            .change_context(MaterializedSnapshotError::Admission)?;
        let framing = empty_section_length(schema)?;
        let encoded = SectionEncoding::encoded_bound(layout.body, framing)
            .ok_or_else(too_large)?
            .min(section_limit);
        let projection = layout
            .projected
            .checked_add(layout.gather)
            .ok_or_else(too_large)?;
        let columns =
            SectionEncoding::with_growing_writer(projection, encoded).ok_or_else(too_large)?;
        let steps = GroupSteps::of(0, &identities, &columns, section_limit)?;
        GroupSteps::with_container(steps.peak, steps.kept, steps.framed)
    }
}

impl GroupSteps {
    /// One group's steps after `kept` bytes of earlier sections: its identity seal, which holds its
    /// working memory and its section; then its column seal, which holds its projection and writer
    /// and its section, within `section_limit`; the most they hold at once, what is kept after
    /// them, and the group's framed sections in the container.
    fn of(
        kept: u64,
        identities: &IdentitySeal,
        columns: &SectionEncoding,
        section_limit: u64,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let too_large = || Report::new(MaterializedSnapshotError::Admission);
        let encoded = columns.encoded.min(section_limit);
        let identity_step = kept
            .checked_add(identities.working)
            .ok_or_else(too_large)?
            .checked_add(identities.section)
            .ok_or_else(too_large)?;
        let kept = kept.checked_add(identities.section).ok_or_else(too_large)?;
        let column_step = kept
            .checked_add(columns.working().ok_or_else(too_large)?)
            .ok_or_else(too_large)?
            .checked_add(encoded)
            .ok_or_else(too_large)?;
        let kept = kept.checked_add(encoded).ok_or_else(too_large)?;
        Ok(GroupSteps {
            peak: identity_step.max(column_step),
            kept,
            framed: framed_sections(identities.section, encoded)?,
        })
    }

    /// The most a container's encoding holds at once, from the most its groups' steps held at once,
    /// `peak`, what their sections keep, `kept`, and their framed sections, `framed`: the header's
    /// encoding keeps its archive beside the sections, and the container holds its frame, the
    /// header and every framed section at once beside them.
    fn with_container(
        peak: u64,
        kept: u64,
        framed: u64,
    ) -> Result<u64, Report<MaterializedSnapshotError>> {
        let too_large = || Report::new(MaterializedSnapshotError::Admission);
        let mut peak = peak;
        let mut kept = kept;
        // The header's encoding keeps its archive.
        let header = header_bytes();
        peak = peak.max(kept.checked_add(header).ok_or_else(too_large)?);
        kept = kept.checked_add(header).ok_or_else(too_large)?;
        // The container holds the frame, the header and every framed section at once.
        let container_frame: u64 = CONTAINER_FRAME_BYTES.arch_into();
        let container = container_frame
            .checked_add(header)
            .ok_or_else(too_large)?
            .checked_add(framed)
            .ok_or_else(too_large)?;
        Ok(peak.max(kept.checked_add(container).ok_or_else(too_large)?))
    }
}

/// The length of the column section an empty batch of `schema` encodes to, by Arrow's own writer.
pub(super) fn empty_section_length(
    schema: &arrow_schema::SchemaRef,
) -> Result<u64, Report<MaterializedSnapshotError>> {
    RuntimeRecordBatch::empty_snapshot_section_length(schema).map_err(|error| {
        MaterializedSnapshotError::arrow(
            error,
            MaterializedSnapshotError::Encode {
                reason: "the empty Arrow section could not be measured".to_string(),
            },
        )
    })
}

/// What one group's encoding steps hold: the most at once, what is kept after them, and the
/// group's framed sections in the container.
struct GroupSteps {
    peak: u64,
    kept: u64,
    framed: u64,
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "materialized_container_memory_tests.rs"]
mod tests;
