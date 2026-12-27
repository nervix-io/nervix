use std::num::{NonZeroU64, NonZeroUsize};

use error_stack::ResultExt as _;
use nervix_models::{
    BranchShares, ExternalPartition, InheritedPartitionOrigin, InheritedRemoteBranchKey,
    PartitionEpochNumber, RemoteBranchKey, SchemaField,
};
use nervix_primitives::sync::{ArcUnion, ArcUnionBorrow};
use serde::{
    Serialize, Serializer,
    ser::{SerializeMap as _, SerializeSeq as _},
};

use super::*;
use crate::{
    runtime_schema::{
        JSON_ESCAPED_BYTE_MAX, REMOTE_DATETIME_TEXT_CAPACITY, REMOTE_DATETIME_WRITER_CAPACITY,
        RemoteFootprint, RuntimeValueTypeError, alignment_padding, grown_text_capacity,
        inline_conversion_bound, json_string_length,
    },
    std_collection_memory::shared_allocation_bytes,
};

/// A branch key: its typed fields, the canonical text they render to, and the fingerprint
/// of that text, which also gives the key's partition seed. The text and the fingerprint are
/// computed once, when the key is constructed, so every later reader takes them as they are.
#[derive(Debug, PartialEq, Eq, Hash)]
struct BranchKeyInner {
    fields: KeyFields,
    json: String,
    fingerprint: BranchKeyFingerprint,
}

/// The fields of one key in the order of their names, in which its canonical text lists them. No
/// name repeats.
#[derive(PartialEq, Eq, Hash)]
struct KeyFields(Box<[KeyField]>);

#[derive(PartialEq, Eq, Hash)]
struct KeyField {
    name: FieldName,
    value: RuntimeValue,
}

impl KeyFields {
    /// Puts `fields` in the order of their names. The last value of a repeated name is the
    /// field's.
    fn of(mut fields: Vec<KeyField>) -> Self {
        fields.sort_by(|left, right| left.name.cmp(&right.name));
        fields.dedup_by(|later, kept| {
            let repeated = later.name == kept.name;
            if repeated {
                std::mem::swap(later, kept);
            }
            repeated
        });
        Self(fields.into_boxed_slice())
    }

    fn len(&self) -> usize {
        self.0.len()
    }

    fn iter(&self) -> std::slice::Iter<'_, KeyField> {
        self.0.iter()
    }

    fn value(&self, name: &str) -> Option<&RuntimeValue> {
        let position = self
            .0
            .binary_search_by(|field| field.name.as_str().cmp(name))
            .ok()?;
        self.0.get(position).map(|field| &field.value)
    }

    /// What the list of `len` fields allocates, without what their names and values hold. Nothing
    /// when that does not fit a `u64`.
    fn bytes(len: usize) -> Option<u64> {
        u64::try_from(len.checked_mul(std::mem::size_of::<KeyField>())?).ok()
    }
}

impl std::fmt::Debug for KeyFields {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_map()
            .entries(self.iter().map(|field| (&field.name, &field.value)))
            .finish()
    }
}

#[derive(Debug)]
struct InheritedBranchKeyInner {
    key: BranchKeyInner,
    origin: InheritedPartitionOrigin,
}

/// What converting one remote key into a branch key takes at most: what the key keeps, and the
/// largest scalar writer's temporary text while it renders the canonical key.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct KeyConversion {
    pub(crate) kept: u64,
    pub(crate) transient: u64,
}

/// What a field name of `length` bytes holds: the shared string its text lives in, and the text,
/// which parsing the name copies exactly. Nothing when that does not fit a `u64`.
fn field_name_bytes(length: usize) -> Option<u64> {
    u64::try_from(shared_allocation_bytes::<String>()?.checked_add(length)?).ok()
}

/// The largest temporary scalar text while a key is rendered directly to its final buffer. A
/// datetime's RFC 3339 writer can hold its 32-byte first buffer beside its 64-byte grown buffer;
/// a duration's at most 39-byte literal grows from 32 to 64 bytes at most. Strings and lists are
/// borrowed and written without a second representation.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the largest scalar writer holds its 32-byte first buffer beside its 64-byte \
                  grown buffer while rendering one branch-key field"
    )
)]
pub(in crate::runtime) const KEY_CONVERSION_TRANSIENT_BYTES: u64 =
    REMOTE_DATETIME_WRITER_CAPACITY + REMOTE_DATETIME_TEXT_CAPACITY;

/// Counts canonical JSON bytes without holding a copy of the text.
#[derive(Default)]
struct JsonLength(usize);

impl std::io::Write for JsonLength {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| std::io::Error::other("branch key JSON length overflow"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Streams the same sorted JSON object that `serde_json::Map` builds from the key's ordered fields,
/// without allocating a map or copies of all its field names and values.
struct CanonicalKeyJson<'a>(&'a KeyFields);

impl Serialize for CanonicalKeyJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut object = serializer.serialize_map(Some(self.0.len()))?;
        for field in self.0.iter() {
            object.serialize_entry(field.name.as_str(), &CanonicalValueJson(&field.value))?;
        }
        object.end()
    }
}

/// Serializes the untagged JSON value of a key field without building `serde_json::Value` or a
/// second list. `RuntimeValue`'s general Serialize form is tagged, so it cannot be used here.
struct CanonicalValueJson<'a>(&'a RuntimeValue);

impl Serialize for CanonicalValueJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            RuntimeValue::U8(value) => value.serialize(serializer),
            RuntimeValue::I8(value) => value.serialize(serializer),
            RuntimeValue::U16(value) => value.serialize(serializer),
            RuntimeValue::I16(value) => value.serialize(serializer),
            RuntimeValue::U32(value) => value.serialize(serializer),
            RuntimeValue::I32(value) => value.serialize(serializer),
            RuntimeValue::U64(value) => value.serialize(serializer),
            RuntimeValue::I64(value) => value.serialize(serializer),
            RuntimeValue::Bool(value) => value.serialize(serializer),
            RuntimeValue::String(value) => value.serialize(serializer),
            RuntimeValue::Datetime(value) => serializer.serialize_str(&value.to_rfc3339()),
            RuntimeValue::Duration(value) => serializer.serialize_str(&value.to_string()),
            RuntimeValue::Decimal(value) => serializer.serialize_str(&value.to_string()),
            RuntimeValue::F32(value) => {
                serialize_canonical_float(f64::from(value.into_inner()), serializer)
            }
            RuntimeValue::F64(value) => serialize_canonical_float(value.into_inner(), serializer),
            RuntimeValue::Array(values) | RuntimeValue::Vec(values) => {
                let mut list = serializer.serialize_seq(Some(values.len()))?;
                for value in values {
                    list.serialize_element(&CanonicalValueJson(value))?;
                }
                list.end()
            }
        }
    }
}

fn serialize_canonical_float<S: Serializer>(value: f64, serializer: S) -> Result<S::Ok, S::Error> {
    if let Some(number) = serde_json::Number::from_f64(value) {
        number.serialize(serializer)
    } else {
        let word = if value.is_nan() {
            "NaN"
        } else if value.is_sign_negative() {
            "-Infinity"
        } else {
            "Infinity"
        };
        serializer.serialize_str(word)
    }
}

fn canonical_key_json(fields: &KeyFields) -> error_stack::Result<String, BranchKeyError> {
    let json = CanonicalKeyJson(fields);
    let mut length = JsonLength::default();
    serde_json::to_writer(&mut length, &json)
        .map_err(|error| Report::new(BranchKeyError::CanonicalText).attach_printable(error))?;
    let mut bytes = Vec::with_capacity(length.0);
    serde_json::to_writer(&mut bytes, &json)
        .map_err(|error| Report::new(BranchKeyError::CanonicalText).attach_printable(error))?;
    String::from_utf8(bytes)
        .map_err(|error| Report::new(BranchKeyError::CanonicalText).attach_printable(error))
}

/// What a branch key converted from its remote form keeps at most for each part of that form, by
/// the representation [`BranchKey::conversion_bound`] counts it in. Each part's text counts twice,
/// as the canonical text's capacity holds at most twice its length beyond the least a text grows
/// to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DecodedKeyParts {
    /// A key beyond its fields: its shared allocation, inherited or not, and its canonical text's
    /// braces within the least capacity a text grows to.
    pub(crate) key: u64,
    /// One field whose name and value text sit inline in the archive: its place in the list of
    /// fields; its name's shared string and its value's text on the heap; and its quoted name,
    /// colon, value text and comma.
    pub(crate) field: u64,
    /// One list element whose text sits inline: its runtime value and its text on the heap, and
    /// its text and comma.
    pub(crate) element: u64,
    /// One byte of a text out of line: the byte on the heap, and its escaped form.
    pub(crate) text_byte: u64,
}

/// A one-word shared handle. Direct keys retain their field-only allocation.
#[derive(Clone)]
pub struct BranchKey(ArcUnion<BranchKeyInner, InheritedBranchKeyInner>);

impl PartialEq for BranchKey {
    fn eq(&self, other: &Self) -> bool {
        self.inner() == other.inner()
    }
}
impl Eq for BranchKey {}
impl std::hash::Hash for BranchKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.inner().hash(state);
    }
}

/// Why a set of fields does not form a branch key.
///
/// A branch key is non-empty and typed, and unparametrized execution is an absent key rather
/// than any value of [`BranchKey`]. No variant carries or names a branch, so a failure can never be
/// read as an empty or synthetic root branch.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum BranchKeyError {
    #[error("a branch key names at least one field")]
    NoFields,
    #[error("remote branch key field '{field}' is not a valid field name")]
    RemoteFieldName { field: String },
    #[error("remote branch key field '{field}' holds a value that is not a runtime value")]
    RemoteFieldValue { field: FieldName },
    #[error("branch key field '{field}' holds a non-finite float")]
    NonFiniteFloat { field: FieldName },
    #[error("branch key canonical text cannot be written")]
    CanonicalText,
}

/// Why a branch key is not a key of a declared branch schema. No variant carries a field
/// value, which the schema may declare sensitive.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum BranchKeyShapeError {
    #[error("the key has no field '{field}'")]
    MissingField { field: FieldName },
    #[error("the key has field '{field}', which its branch schema does not declare")]
    UndeclaredField { field: FieldName },
    #[error("field '{field}' does not hold a value of its declared type")]
    FieldValue {
        field: FieldName,
        mismatch: RuntimeValueTypeError,
    },
}

impl std::fmt::Debug for BranchKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BranchKey")
            .field("fields", &self.inner().fields)
            .field("json", &self.inner().json)
            .field("fingerprint", &self.inner().fingerprint)
            .finish()
    }
}

/// How the concrete keys of one relay are divided among its units, as its parametrizer declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RelayPartitioning {
    /// An unparametrized relay, or one whose parametrizer declares one partition: its one `Single` unit owns
    /// every key.
    Whole,
    AwaitingTopology,
    /// A relay whose parametrizer declares several partitions: `Partition(seed mod n)` owns a key.
    Partitioned(ResolvedParametrizerPartitions),
}

/// Why a batch names no unit of its relay.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum RelayPartitionError {
    #[error("a batch of a partitioned relay names no branch key")]
    UnparametrizedBatchOfPartitionedRelay,
    #[error("an inherited branch key has no external partition coordinate")]
    MissingExternalPartition,
    #[error("the inherited parametrizer has no committed external partition topology")]
    AwaitingTopology,
}

impl RelayPartitioning {
    /// The partitioning a relay of `parametrization` has.
    pub(crate) fn of(parametrization: Option<&ResolvedParametrization>) -> Self {
        if parametrization.is_some_and(ResolvedParametrization::is_awaiting_topology) {
            return Self::AwaitingTopology;
        }
        match parametrization.and_then(ResolvedParametrization::partitions) {
            Some(partitions) => Self::of_partitions(partitions),
            None => Self::Whole,
        }
    }

    /// The partitioning a relay of a parametrizer declaring `partitions` has: one owner for a
    /// single partition, and one unit per partition otherwise.
    pub(crate) fn of_partitions(partitions: ResolvedParametrizerPartitions) -> Self {
        if partitions.is_partitioned() || partitions.is_inherited() {
            Self::Partitioned(partitions)
        } else {
            Self::Whole
        }
    }

    pub(super) fn is_inherited(self) -> bool {
        matches!(self, Self::Partitioned(partitions) if partitions.is_inherited())
    }

    /// The layout this partitioning divides keys by: the one partition of a whole relay, and none
    /// while its inherited topology is awaited.
    pub(crate) fn layout(self) -> Option<ResolvedParametrizerPartitions> {
        match self {
            Self::Whole => Some(ResolvedParametrizerPartitions::ONE),
            Self::AwaitingTopology => None,
            Self::Partitioned(partitions) => Some(partitions),
        }
    }

    /// The most branches `unit` holds of a parametrizer whose `MAX BRANCHES` is `max_branches`:
    /// its partition's share under this partitioning, or none when this partitioning does not
    /// schedule it.
    pub(crate) fn branch_share(self, max_branches: NonZeroU64, unit: Unit) -> Option<NonZeroUsize> {
        let layout = self.layout()?;
        let share = BranchShares::new(max_branches, layout).of_unit(unit)?;
        Some(super::relay_boundary::addressable_count(share))
    }

    /// The most branches `unit` holds while keys may still lie where the `previous` partitioning of
    /// a partition transition placed them: its share under this partitioning when this one
    /// schedules it, and otherwise its share under the previous one, which keeps it for the keys it
    /// placed there. A unit neither schedules holds only keys waiting to move or expire and takes
    /// no new key, so no share applies to it.
    pub(crate) fn unit_branch_share(
        self,
        previous: Option<Self>,
        max_branches: NonZeroU64,
        unit: Unit,
    ) -> Option<NonZeroUsize> {
        if let Some(share) = self.branch_share(max_branches, unit) {
            return Some(share);
        }
        match previous {
            Some(previous) => previous.branch_share(max_branches, unit),
            None => None,
        }
    }

    /// The units such a relay is scheduled as, in partition order.
    pub(crate) fn units(self) -> Vec<Unit> {
        match self {
            Self::Whole => vec![Unit::SINGLE],
            Self::AwaitingTopology => Vec::new(),
            Self::Partitioned(partitions) => partitions.units(),
        }
    }

    /// Whether a key this partitioning places in `unit` can be one that `next` places in `target`.
    pub(super) fn may_move(self, unit: Unit, next: Self, target: Unit) -> bool {
        match (self.layout(), next.layout()) {
            (Some(layout), Some(next)) => layout.may_move(unit, next, target),
            _ => false,
        }
    }

    /// Whether this partitioning gives `key` to another unit than `unit`. A key it gives to no unit
    /// is no other unit's either.
    pub(super) fn places_outside(self, unit: Unit, key: &Option<BranchKey>) -> bool {
        match self.unit_of(key) {
            Ok(owner) => owner != unit,
            Err(_) => false,
        }
    }

    /// Whether the declared partition count gives `key` to another unit than `unit`. The external
    /// producer of an inherited parametrizer places its keys, so no count declares their unit.
    pub(super) fn declares_outside(self, unit: Unit, key: &Option<BranchKey>) -> bool {
        !self.is_inherited() && self.places_outside(unit, key)
    }

    /// The unit that owns the branch `key` names. A relay divided into partitions has a concrete
    /// key on every batch, so an absent key there is refused rather than given a unit.
    pub(crate) fn unit_of(
        self,
        key: &Option<BranchKey>,
    ) -> error_stack::Result<Unit, RelayPartitionError> {
        match (self, key) {
            (Self::Whole, _) => Ok(Unit::SINGLE),
            (Self::Partitioned(partitions), Some(key)) => {
                let seed = if partitions.is_inherited() {
                    key.external_partition()
                        .ok_or_else(|| Report::new(RelayPartitionError::MissingExternalPartition))?
                        .seed()
                } else {
                    key.partition_seed()
                };
                Ok(partitions.unit_of(seed))
            }
            (Self::AwaitingTopology, _) => Err(Report::new(RelayPartitionError::AwaitingTopology)),
            (Self::Partitioned(_), None) => Err(Report::new(
                RelayPartitionError::UnparametrizedBatchOfPartitionedRelay,
            )),
        }
    }
}

impl BranchKey {
    pub(crate) fn field_value(&self, name: &str) -> Option<&RuntimeValue> {
        self.inner().fields.value(name)
    }

    /// The value of field `name` where it is the key's field number `position` in the order of
    /// their names, for a caller that worked the position out once for every key of one schema.
    pub(super) fn field_at(&self, position: usize, name: &FieldName) -> Option<&RuntimeValue> {
        let field = self.inner().fields.0.get(position)?;
        (field.name == *name).then_some(&field.value)
    }

    pub(crate) fn field_count(&self) -> usize {
        self.inner().fields.len()
    }

    /// Checks that this key is a key of the branch schema that declares `fields`: it holds every
    /// declared field and no other, each with a value of exactly the field's declared type.
    ///
    /// A key keeps its fields in name order, its canonical order, so a declared field is found by
    /// its name whatever order the schema declares the fields in.
    pub(crate) fn conform_to(
        &self,
        fields: &[SchemaField],
    ) -> error_stack::Result<(), BranchKeyShapeError> {
        for field in fields {
            let Some(value) = self.field_value(field.name.as_str()) else {
                return Err(Report::new(BranchKeyShapeError::MissingField {
                    field: field.name.clone(),
                }));
            };
            if let Err(mismatch) = value.conform_to(&field.ty) {
                let context = BranchKeyShapeError::FieldValue {
                    field: field.name.clone(),
                    mismatch: mismatch.current_context().clone(),
                };
                return Err(mismatch.change_context(context));
            }
        }
        if self.field_count() == fields.len() {
            return Ok(());
        }
        // Every declared field is present, so the key holds another field. The declared names are
        // collected only on this failure, which keeps the conforming case free of allocation.
        let declared = fields
            .iter()
            .map(|field| &field.name)
            .collect::<BTreeSet<_>>();
        for field in self.inner().fields.iter() {
            if !declared.contains(&field.name) {
                return Err(Report::new(BranchKeyShapeError::UndeclaredField {
                    field: field.name.clone(),
                }));
            }
        }
        // A schema that declared one name twice leaves nothing undeclared: the key holds exactly
        // the fields it names.
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies an iterator of typed branch fields")
    )]
    pub(crate) fn from_fields(
        fields: impl IntoIterator<Item = (FieldName, RuntimeValue)>,
    ) -> error_stack::Result<Self, BranchKeyError> {
        Self::from_values(Self::listed(fields), None)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies an iterator of typed branch fields")
    )]
    pub(crate) fn from_inherited_fields(
        fields: impl IntoIterator<Item = (FieldName, RuntimeValue)>,
        partition: InheritedPartitionOrigin,
    ) -> error_stack::Result<Self, BranchKeyError> {
        Self::from_values(Self::listed(fields), Some(partition))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies an iterator of typed branch fields")
    )]
    fn listed(fields: impl IntoIterator<Item = (FieldName, RuntimeValue)>) -> Vec<KeyField> {
        fields
            .into_iter()
            .map(|(name, value)| KeyField { name, value })
            .collect()
    }

    fn from_values(
        fields: Vec<KeyField>,
        partition: Option<InheritedPartitionOrigin>,
    ) -> error_stack::Result<Self, BranchKeyError> {
        if fields.is_empty() {
            return Err(Report::new(BranchKeyError::NoFields));
        }
        let fields = KeyFields::of(fields);
        // The VM turns a non-finite float result into a row error, so a branch is keyed only by
        // finite values; a non-finite float also has no canonical text to key a branch by. Only a
        // damaged checkpoint or a malformed peer frame names one, and it is refused here.
        for field in fields.iter() {
            if !field.value.holds_only_finite_floats() {
                return Err(Report::new(BranchKeyError::NonFiniteFloat {
                    field: field.name.clone(),
                }));
            }
        }
        let json = canonical_key_json(&fields)?;
        let fingerprint = BranchKeyFingerprint::of_canonical_text(&json);
        let key = BranchKeyInner {
            fields,
            json,
            fingerprint,
        };
        Ok(Self(match partition {
            None => ArcUnion::from_first(Arc::new(key)),
            Some(partition) => ArcUnion::from_second(Arc::new(InheritedBranchKeyInner {
                key,
                origin: partition,
            })),
        }))
    }

    pub(crate) fn from_remote_key(
        remote: RemoteBranchKey,
    ) -> error_stack::Result<Option<Self>, BranchKeyError> {
        let Some((fields, partition)) = remote.into_parts() else {
            return Ok(None);
        };
        let mut values = Vec::with_capacity(fields.len());
        for field in fields {
            let name = FieldName::parse(&field.name).change_context_lazy(|| {
                BranchKeyError::RemoteFieldName {
                    field: field.name.clone(),
                }
            })?;
            let value = RuntimeValue::from_remote(field.value).change_context_lazy(|| {
                BranchKeyError::RemoteFieldValue {
                    field: name.clone(),
                }
            })?;
            values.push(KeyField { name, value });
        }
        Self::from_values(values, partition).map(Some)
    }

    pub(crate) fn to_remote_key(key: &Option<Self>) -> RemoteBranchKey {
        match key {
            Some(key) => key.to_remote_key_of(key.inherited_origin()),
            None => RemoteBranchKey::Unparametrized,
        }
    }

    /// The remote form of this key as a record from `origin` has it, whatever origin this handle of
    /// the key names.
    pub(super) fn to_remote_key_of(
        &self,
        origin: Option<InheritedPartitionOrigin>,
    ) -> RemoteBranchKey {
        let fields = self
            .inner()
            .fields
            .iter()
            .map(|field| RemoteRuntimeField {
                name: field.name.as_str().to_string(),
                value: field.value.to_remote(),
            })
            .collect::<Box<[_]>>();
        RemoteBranchKey::parametrized(fields, origin)
    }

    /// What a branch key converted from its remote form keeps at most for each part of that form,
    /// for remote texts that sit inline in an archive up to rkyv's inline capacity. A field's name
    /// is a field name, which JSON never escapes. Nothing when that does not fit a `u64`.
    pub(crate) fn decoded_parts() -> Option<DecodedKeyParts> {
        let inline: u64 = rkyv::string::repr::INLINE_CAPACITY.arch_into();
        let shared = shared_allocation_bytes::<BranchKeyInner>()?
            .max(shared_allocation_bytes::<InheritedBranchKeyInner>()?);
        // The braces, twice, within the least capacity a text grows to.
        let key = u64::try_from(shared)
            .ok()?
            .checked_add(grown_text_capacity(0)?)?
            .checked_add(4)?;
        let value = inline_conversion_bound(inline)?;
        // The quoted name, its colon, the value's text and a comma.
        let field_text = inline
            .checked_add(2)?
            .checked_add(1)?
            .checked_add(value.json_text)?
            .checked_add(1)?;
        let field = field_name_bytes(usize::try_from(inline).ok()?)?
            .checked_add(value.decoded_heap)?
            .checked_add(KeyFields::bytes(1)?)?
            .checked_add(field_text.checked_mul(2)?)?;
        let element_size: u64 = std::mem::size_of::<RuntimeValue>().arch_into();
        let element = element_size
            .checked_add(value.decoded_heap)?
            .checked_add(value.json_text.checked_add(1)?.checked_mul(2)?)?;
        let text_byte = JSON_ESCAPED_BYTE_MAX.checked_mul(2)?.checked_add(1)?;
        Some(DecodedKeyParts {
            key,
            field,
            element,
            text_byte,
        })
    }

    /// What `key`'s remote form ([`Self::to_remote_key`]) takes, by the representation of remote
    /// keys: the heap of its field list, of every field's name and value, and of an inherited
    /// key's boxed origin; what archiving it writes beyond the record that holds the archived key
    /// inline; and the serializer resolvers that writing holds at once. The unparametrized record's
    /// key takes nothing. Nothing when that does not fit a `u64`.
    pub(crate) fn remote_footprint(key: &Option<Self>) -> Option<RemoteFootprint> {
        type Field = RemoteRuntimeField;
        let Some(key) = key else {
            return Some(RemoteFootprint::default());
        };
        let fields = key.inner().fields.len();
        // The field list is collected from an exactly sized iterator, so it holds its fields and no
        // more; the archive writes it after the padding that aligns it.
        let mut heap = fields.checked_mul(std::mem::size_of::<Field>())?;
        let mut archived = fields
            .checked_mul(std::mem::size_of::<rkyv::Archived<Field>>())?
            .checked_add(alignment_padding::<rkyv::Archived<Field>>())?;
        let resolvers = fields
            .checked_mul(std::mem::size_of::<rkyv::Resolver<Field>>())?
            .checked_add(alignment_padding::<rkyv::Resolver<Field>>())?;
        if key.inherited_origin().is_some() {
            heap = heap.checked_add(std::mem::size_of::<InheritedRemoteBranchKey>())?;
            archived = archived
                .checked_add(std::mem::size_of::<rkyv::Archived<InheritedRemoteBranchKey>>())?
                .checked_add(alignment_padding::<rkyv::Archived<InheritedRemoteBranchKey>>())?;
        }
        let mut footprint = RemoteFootprint {
            heap: u64::try_from(heap).ok()?,
            archived: u64::try_from(archived).ok()?,
            resolvers: u64::try_from(resolvers).ok()?,
            growing: 0,
        };
        let mut nested = 0_u64;
        for field in key.inner().fields.iter() {
            // A field's name is copied into a string exactly as long as it, which its archive
            // writes at most once beyond the archived field.
            let name: u64 = field.name.as_str().len().arch_into();
            let value = field.value.remote_footprint()?;
            footprint.heap = footprint.heap.checked_add(name)?.checked_add(value.heap)?;
            footprint.archived = footprint
                .archived
                .checked_add(name)?
                .checked_add(value.archived)?;
            footprint.growing = footprint.growing.max(value.growing);
            nested = nested.max(value.resolvers);
        }
        footprint.resolvers = footprint.resolvers.checked_add(nested)?;
        Some(footprint)
    }

    /// What this key holds, by its representation: its shared allocation, the list of its fields,
    /// every field name's shared string and every value's heap, and its canonical text's capacity.
    /// Nothing when that does not fit a `u64`.
    pub(crate) fn retained_bytes(&self) -> Option<u64> {
        let (shared, key) = match self.0.borrow() {
            ArcUnionBorrow::First(key) => (shared_allocation_bytes::<BranchKeyInner>()?, key.get()),
            ArcUnionBorrow::Second(key) => (
                shared_allocation_bytes::<InheritedBranchKeyInner>()?,
                &key.get().key,
            ),
        };
        let mut bytes = u64::try_from(shared)
            .ok()?
            .checked_add(KeyFields::bytes(key.fields.len())?)?
            .checked_add(key.json.capacity().arch_into())?;
        for field in key.fields.iter() {
            bytes = bytes
                .checked_add(field_name_bytes(field.name.as_str().len())?)?
                .checked_add(field.value.heap_bytes()?)?;
        }
        Some(bytes)
    }

    /// What converting `remote` into a branch key ([`Self::from_remote_key`]) takes at most, from
    /// the remote key itself: what the key keeps, by the representation [`Self::retained_bytes`]
    /// measures, with its canonical text's capacity bounded by the length of the text it renders
    /// to; and the most one scalar writer holds while the text is written directly into its
    /// exactly sized buffer. The unparametrized record's key takes nothing. Nothing when that does
    /// not fit a `u64`.
    pub(crate) fn conversion_bound(remote: &RemoteBranchKey) -> Option<KeyConversion> {
        let Some(fields) = remote.fields() else {
            return Some(KeyConversion::default());
        };
        let shared = match remote {
            RemoteBranchKey::Inherited(_) => shared_allocation_bytes::<InheritedBranchKeyInner>()?,
            RemoteBranchKey::Direct(_) | RemoteBranchKey::Unparametrized => {
                shared_allocation_bytes::<BranchKeyInner>()?
            }
        };
        let mut kept = u64::try_from(shared)
            .ok()?
            .checked_add(KeyFields::bytes(fields.len())?)?;
        // The braces, and a comma between each two fields.
        let separators = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a key of one field renders no comma",
            fields.len().saturating_sub(1)
        );
        let mut text = u64::try_from(separators.checked_add(2)?).ok()?;
        for field in fields {
            let value = RuntimeValue::conversion_from_remote(&field.value)?;
            kept = kept
                .checked_add(field_name_bytes(field.name.len())?)?
                .checked_add(value.decoded_heap)?;
            // The quoted name, its colon and the value's text.
            text = text
                .checked_add(json_string_length(&field.name)?)?
                .checked_add(1)?
                .checked_add(value.json_text)?;
        }
        kept = kept.checked_add(grown_text_capacity(text)?)?;
        Some(KeyConversion {
            kept,
            transient: KEY_CONVERSION_TRANSIENT_BYTES,
        })
    }

    #[inline]
    fn inner(&self) -> &BranchKeyInner {
        match self.0.borrow() {
            ArcUnionBorrow::First(key) => key.get(),
            ArcUnionBorrow::Second(key) => &key.get().key,
        }
    }

    #[inline]
    pub(crate) fn external_partition(&self) -> Option<ExternalPartition> {
        match self.0.borrow() {
            ArcUnionBorrow::First(_) => None,
            ArcUnionBorrow::Second(key) => Some(key.origin.partition),
        }
    }

    pub(crate) fn inherited_origin(&self) -> Option<InheritedPartitionOrigin> {
        match self.0.borrow() {
            ArcUnionBorrow::First(_) => None,
            ArcUnionBorrow::Second(key) => Some(key.origin),
        }
    }

    pub(super) fn same_origin(left: &Option<Self>, right: &Option<Self>) -> bool {
        left.as_ref().and_then(Self::inherited_origin)
            == right.as_ref().and_then(Self::inherited_origin)
    }

    /// Whether `self` carries an inherited origin from `epoch`.
    ///
    /// Under inherited partitioning, only a record or report bearing the partition's current epoch
    /// confirms where a key belongs. Output a branch emitted on its own timer after a topic grew
    /// still carries its earlier epoch's origin.
    pub(super) fn is_of_epoch(&self, epoch: PartitionEpochNumber) -> bool {
        self.inherited_origin()
            .is_some_and(|origin| origin.epoch == epoch)
    }

    /// Whether `incoming` carries an inherited origin that may replace `self`'s stored origin.
    ///
    /// An origin from an earlier partition epoch never replaces a newer epoch's origin.
    pub(super) fn origin_replaced_by(&self, incoming: &Self) -> bool {
        let stored_origin = self.inherited_origin();
        let incoming_origin = incoming.inherited_origin();
        if stored_origin == incoming_origin {
            return false;
        }
        match (stored_origin, incoming_origin) {
            (Some(stored), Some(incoming)) => incoming.epoch >= stored.epoch,
            (None, Some(_)) | (Some(_), None) => true,
            (None, None) => false,
        }
    }

    /// Whether `incoming` carries an inherited origin that may replace `stored`'s origin.
    ///
    /// An origin from an earlier partition epoch never replaces a newer epoch's origin.
    pub(super) fn replaces_origin(stored: &Option<Self>, incoming: &Option<Self>) -> bool {
        let stored_origin = stored.as_ref().and_then(Self::inherited_origin);
        let incoming_origin = incoming.as_ref().and_then(Self::inherited_origin);
        if stored_origin == incoming_origin {
            return false;
        }
        match (stored_origin, incoming_origin) {
            (Some(stored), Some(incoming)) => incoming.epoch >= stored.epoch,
            (None, Some(_)) | (Some(_), None) => true,
            (None, None) => false,
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        self.inner().json.as_str()
    }

    /// The non-sensitive identity the control plane names this branch by, computed when
    /// the key was constructed.
    pub(crate) fn fingerprint(&self) -> BranchKeyFingerprint {
        self.inner().fingerprint
    }

    /// Orders keys of one key schema so that equal order means an equal key. The fingerprint
    /// decides almost always; the canonical text, which identifies a typed key within its schema,
    /// separates keys whose fingerprints agree.
    pub(crate) fn identity_order(&self, other: &Self) -> std::cmp::Ordering {
        self.fingerprint()
            .cmp(&other.fingerprint())
            .then_with(|| self.as_str().cmp(other.as_str()))
    }

    /// The seed this key is partitioned by: the first eight bytes of its fingerprint. A key lands
    /// in partition `seed mod n` of a parametrizer declared with n partitions.
    pub(crate) fn partition_seed(&self) -> PartitionSeed {
        self.inner().fingerprint.partition_seed()
    }

    /// Orders two branch scopes by their canonical key text, the unparametrized execution first, so
    /// that reports and published generations list their branches in one stable order.
    pub(crate) fn canonical_order(left: &Option<Self>, right: &Option<Self>) -> std::cmp::Ordering {
        match (left, right) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (Some(left), Some(right)) => left.as_str().cmp(right.as_str()),
        }
    }
}

#[cfg(test)]
impl BranchKey {
    /// A branch key of one to three fields, each holding a runtime value of any kind a
    /// branch field reaches, for generated storage and wire properties.
    pub(in crate::runtime) fn generated(arbitrary: &mut nervix_arbitrary::Arbitrary<'_>) -> Self {
        use meticulous::ResultExt as _;

        let mut fields = Vec::new();
        let count = arbitrary.entropy().between(1..=3);
        for _ in 0..count {
            let name = arbitrary.rule_name::<FieldName>();
            let value = Self::generated_value(arbitrary, 2);
            fields.push((name, value));
        }
        Self::from_fields(fields).assured("at least one field was drawn above")
    }

    /// A branch key, or the absent key of unparametrized execution.
    pub(in crate::runtime) fn generated_scope(
        arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
    ) -> Option<Self> {
        if arbitrary.entropy().flag() {
            Some(Self::generated(arbitrary))
        } else {
            None
        }
    }

    /// A runtime value of any kind a branch field holds: integers of every width, booleans, text, a
    /// datetime anywhere a timestamp reaches with a whole-minute offset as RFC 3339 writes one, a
    /// duration of any signed count of nanoseconds, a decimal of any digits of either width, finite
    /// floats of any bit pattern, signed zeros and subnormals included, and arrays and lists nested
    /// `depth` levels at most. The VM turns a non-finite float result into a row error, so no branch
    /// is keyed by one.
    fn generated_value(arbitrary: &mut nervix_arbitrary::Arbitrary<'_>, depth: u8) -> RuntimeValue {
        use meticulous::{OptionExt as _, ResultExt as _};

        let kinds = if depth == 0 { 15 } else { 17 };
        match arbitrary.entropy().byte() % kinds {
            0 => RuntimeValue::String(arbitrary.string()),
            1 => RuntimeValue::Bool(arbitrary.entropy().flag()),
            2 => RuntimeValue::U8(arbitrary.entropy().byte()),
            3 => {
                let bits = u8::try_from(arbitrary.entropy().up_to(u64::from(u8::MAX)))
                    .verified("the draw ends at u8::MAX");
                RuntimeValue::I8(bits.cast_signed())
            }
            4 => RuntimeValue::U16(
                u16::try_from(arbitrary.entropy().up_to(u64::from(u16::MAX)))
                    .verified("the draw ends at u16::MAX"),
            ),
            5 => {
                let bits = u16::try_from(arbitrary.entropy().up_to(u64::from(u16::MAX)))
                    .verified("the draw ends at u16::MAX");
                RuntimeValue::I16(bits.cast_signed())
            }
            6 => RuntimeValue::U32(
                u32::try_from(arbitrary.entropy().up_to(u64::from(u32::MAX)))
                    .verified("the draw ends at u32::MAX"),
            ),
            7 => {
                let bits = u32::try_from(arbitrary.entropy().up_to(u64::from(u32::MAX)))
                    .verified("the draw ends at u32::MAX");
                RuntimeValue::I32(bits.cast_signed())
            }
            8 => RuntimeValue::U64(arbitrary.entropy().any_u64()),
            9 => RuntimeValue::I64(arbitrary.entropy().any_i64()),
            10 => {
                let instant = chrono::DateTime::from_timestamp_nanos(arbitrary.entropy().any_i64());
                let minutes = arbitrary.entropy().up_to(2 * 1439);
                let minutes = i32::try_from(minutes).verified("the draw ends below i32::MAX");
                let minutes = minutes
                    .checked_sub(1439)
                    .verified("the draw stays within a day either side of zero");
                let offset_seconds = minutes
                    .checked_mul(60)
                    .verified("a whole-minute offset within a day fits in i32");
                let offset = chrono::FixedOffset::east_opt(offset_seconds)
                    .assured("an offset of less than a day is a valid fixed offset");
                RuntimeValue::Datetime(instant.with_timezone(&offset))
            }
            11 => {
                let bits = u32::try_from(arbitrary.entropy().up_to(u64::from(u32::MAX)))
                    .verified("the draw ends at u32::MAX");
                let value = f32::from_bits(bits);
                let value = if value.is_finite() { value } else { -0.0 };
                RuntimeValue::F32(OrderedFloat(value))
            }
            12 => {
                let value = f64::from_bits(arbitrary.entropy().any_u64());
                let value = if value.is_finite() {
                    value
                } else {
                    f64::MIN_POSITIVE
                };
                RuntimeValue::F64(OrderedFloat(value))
            }
            13 => RuntimeValue::Duration(nervix_models::DurationValue::from_nanoseconds(
                arbitrary.entropy().any_i64(),
            )),
            14 => {
                let decimal = arbitrary.decimal_type();
                RuntimeValue::Decimal(Box::new(arbitrary.decimal_value(decimal)))
            }
            15 => {
                let next = depth
                    .checked_sub(1)
                    .verified("a nested kind is drawn above depth zero");
                let elements =
                    arbitrary.records(|arbitrary| Self::generated_value(arbitrary, next));
                RuntimeValue::Array(elements)
            }
            _ => {
                let next = depth
                    .checked_sub(1)
                    .verified("a nested kind is drawn above depth zero");
                let elements =
                    arbitrary.records(|arbitrary| Self::generated_value(arbitrary, next));
                RuntimeValue::Vec(elements)
            }
        }
    }
}

/// The execution a branch scope selects, as errors, runtime events, negative acknowledgements and
/// logs name it: a branch by the fingerprint of its key, or the unparametrized execution.
///
/// A branch schema may declare its key fields `SENSITIVE`, and these texts reach sessions as server
/// notices and logs as they are, so a branch is never named by its key's field values. It reads as
/// `branch <fingerprint>`, with the lowercase hexadecimal fingerprint `DESCRIBE` and backup
/// inspection print for the same branch, or as `unparametrized`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BranchScope(Option<BranchKeyFingerprint>);

impl From<&Option<BranchKey>> for BranchScope {
    fn from(key: &Option<BranchKey>) -> Self {
        match key {
            Some(key) => Self::from(key),
            None => Self(None),
        }
    }
}

impl From<&BranchKey> for BranchScope {
    fn from(key: &BranchKey) -> Self {
        Self(Some(key.fingerprint()))
    }
}

impl std::fmt::Display for BranchScope {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Some(fingerprint) => write!(formatter, "branch {fingerprint}"),
            None => formatter.write_str("unparametrized"),
        }
    }
}

/// Conservative archive accounting, independent of data values and with no temporary remote
/// allocation. Each JSON character pays 32 bytes: more than an archived scalar/list element
/// and its alignment; strings' escaped spelling never understates their encoded bytes. A field
/// additionally pays 64 bytes for its name/value descriptors. The frame reserves 256 bytes for
/// its root, vectors, cursor and alignment. One oversized key still makes cursor progress; the
/// transport's actual frame limit remains the authority for refusing an unrepresentable key.
#[derive(Clone, Copy)]
pub(super) struct BranchKeyPageBudget {
    entries: std::num::NonZeroUsize,
    remaining: u64,
}
impl BranchKeyPageBudget {
    pub(super) fn entries(self) -> std::num::NonZeroUsize {
        self.entries
    }
    pub(super) fn new(bytes: u64, entry: usize) -> Self {
        let entries =
            usize::try_from(bytes / u64::try_from(entry).assured("archive entry size fits u64"))
                .unwrap_or(usize::MAX)
                .max(1);
        Self {
            entries: std::num::NonZeroUsize::new(entries).assured("at least one entry"),
            remaining: nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "a frame budget smaller than its envelope leaves zero key capacity",
                bytes.saturating_sub(256)
            ),
        }
    }
    pub(super) fn include(&mut self, branch: Option<&BranchKey>, listed: usize) -> bool {
        let bytes = match branch {
            Some(key) => {
                let text = u64::try_from(key.as_str().len()).assured("branch key length fits u64");
                let fields =
                    u64::try_from(key.field_count()).assured("branch field count fits u64");
                let text_bytes = nervix_primitives::expect_lint!(
                    nervix::clamped_arithmetic,
                    "an unrepresentable text charge consumes the entire page budget",
                    text.saturating_mul(32)
                );
                let field_bytes = nervix_primitives::expect_lint!(
                    nervix::clamped_arithmetic,
                    "an unrepresentable descriptor charge consumes the entire page budget",
                    fields.saturating_mul(64)
                );
                let key_bytes = nervix_primitives::expect_lint!(
                    nervix::clamped_arithmetic,
                    "an unrepresentable combined key charge consumes the entire page budget",
                    text_bytes.saturating_add(field_bytes)
                );
                nervix_primitives::expect_lint!(
                    nervix::clamped_arithmetic,
                    "adding the fixed key envelope cannot wrap an oversized charge into capacity",
                    key_bytes.saturating_add(128)
                )
            }
            None => 128,
        };
        if bytes > self.remaining && listed != 0 {
            return false;
        }
        self.remaining = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "the first oversized key is allowed for cursor progress and leaves zero remaining \
             capacity",
            self.remaining.saturating_sub(bytes)
        );
        true
    }
}
#[cfg(test)]
impl From<std::num::NonZeroUsize> for BranchKeyPageBudget {
    fn from(entries: std::num::NonZeroUsize) -> Self {
        Self {
            entries,
            remaining: u64::MAX,
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;
    use crate::runtime::{branch_runtime::BranchEntrypointError, test_fixtures::string_branch_key};

    #[test]
    fn immutable_inherited_origins_preserve_field_identity_and_the_compact_direct_handle() {
        use meticulous::{OptionExt as _, ResultExt as _};
        assert_eq!(
            std::mem::size_of::<BranchKey>(),
            std::mem::size_of::<usize>()
        );
        assert_eq!(
            std::mem::size_of::<Option<BranchKey>>(),
            std::mem::size_of::<usize>()
        );
        assert_eq!(
            std::mem::size_of::<nervix_models::RemoteBranchKey>(),
            3 * std::mem::size_of::<usize>()
        );
        assert_eq!(
            std::mem::size_of::<rkyv::Archived<nervix_models::RemoteBranchKey>>(),
            12
        );
        let fields = || {
            [(
                FieldName::parse("tenant").assured("valid fixture field"),
                RuntimeValue::String("alpha".to_owned()),
            )]
        };
        let origin = |partition, epoch, unit| InheritedPartitionOrigin {
            partition: nervix_models::ExternalPartition::new(partition),
            epoch: nervix_models::PartitionEpochNumber::new(
                std::num::NonZeroU64::new(epoch).assured("positive fixture epoch"),
            ),
            unit,
        };
        let first = BranchKey::from_inherited_fields(
            fields(),
            origin(7, 1, nervix_models::Unit::partition(3)),
        )
        .assured("a typed inherited key validates");
        let captured = first.clone();
        let next = BranchKey::from_inherited_fields(
            fields(),
            origin(13, 2, nervix_models::Unit::partition(1)),
        )
        .assured("the replacement origin validates");
        let direct = BranchKey::from_fields(fields()).assured("the same direct fields validate");
        assert_eq!(first, next);
        assert_eq!(direct, next);
        assert_eq!(first.as_str(), next.as_str());
        assert_eq!(first.fingerprint(), next.fingerprint());
        assert_eq!(
            captured.inherited_origin(),
            Some(origin(7, 1, nervix_models::Unit::partition(3)))
        );
        assert_eq!(
            next.inherited_origin(),
            Some(origin(13, 2, nervix_models::Unit::partition(1)))
        );
        let remote = BranchKey::to_remote_key(&Some(next.clone()));
        let restored = BranchKey::from_remote_key(remote)
            .assured("the current remote key validates")
            .assured("it stays concrete");
        assert!(BranchKey::same_origin(
            &Some(restored.clone()),
            &Some(next.clone())
        ));
        assert_eq!(restored.inherited_origin(), next.inherited_origin());
    }

    /// How every diagnostic names the branch keyed by tenant `acme-secret`.
    const SECRET_TENANT_BRANCH: &str =
        "branch 3525112b62a3c2262596c624543a4333a324f9e7bc945c6031936604e166af12";

    /// A branch is named by the lowercase hexadecimal fingerprint of its key, the text `DESCRIBE`
    /// prints for the same branch, and never by the key's values, which a branch schema may declare
    /// `SENSITIVE`. Unparametrized execution has no key to name.
    #[test]
    fn a_branch_scope_names_a_branch_by_the_fingerprint_of_its_key() {
        let secret = string_branch_key("tenant", "acme-secret");

        assert_eq!(BranchScope::from(&secret).to_string(), SECRET_TENANT_BRANCH);
        assert_eq!(BranchScope::from(&None).to_string(), "unparametrized");
    }

    /// Every error a branch-local failure is reported with names its branch through its scope, so
    /// a key value never reaches the runtime events, negative acknowledgements and logs the failure
    /// is rendered into.
    #[test]
    fn every_branch_local_failure_names_its_branch_by_fingerprint() {
        let branch = BranchScope::from(&string_branch_key("tenant", "acme-secret"));
        let processor = ModelName::parse("orders")
            .assured("the fixed test literal satisfies the model name grammar");
        let failures = [
            ProcessorBranchTaskError::Instantiate { branch }.to_string(),
            ProcessorBranchTaskError::InitializeWindow { branch }.to_string(),
            ProcessorBranchTaskError::AcceptedInputClock { branch }.to_string(),
            ProcessorBranchTaskError::Unavailable { branch }.to_string(),
            ProcessorBranchTaskError::HandedOffLifetimeAfterLifecycle {
                branch,
                incarnation: 7,
                lsm: 3,
            }
            .to_string(),
            ProcessorMaterializedError::DomainRouting { branch }.to_string(),
            ProcessorMaterializedError::Resolve { branch }.to_string(),
            ProcessorMaterializedError::EvictedRequiredSkip { branch }.to_string(),
            ProcessorMaterializedError::EvictedRequiredWait { branch }.to_string(),
            ProcessorLiveStateError { branch }.to_string(),
            ProcessorTemplateError::ReplicatedState {
                kind: ModelKind::Deduplicator,
                processor: processor.clone(),
                branch,
            }
            .to_string(),
            ProcessorTemplateError::WindowRestore { processor, branch }.to_string(),
            CorrelatorError::MixedBranchKeys {
                left: branch,
                right: BranchScope::from(&None),
            }
            .to_string(),
            BranchEntrypointError::Instantiate { branch }.to_string(),
            BranchEntrypointError::DispatchTask { branch }.to_string(),
        ];

        for failure in failures {
            assert!(failure.contains(SECRET_TENANT_BRANCH), "{failure}");
            assert!(!failure.contains("acme-secret"), "{failure}");
        }
    }

    /// Reports list branches by their canonical key text, with unparametrized execution first.
    #[test]
    fn branch_scopes_order_by_canonical_key_text_with_unparametrized_execution_first() {
        let acme = string_branch_key("tenant", "acme");
        let beta = string_branch_key("tenant", "beta");
        let mut scopes = [beta.clone(), None, acme.clone(), beta.clone()];

        scopes.sort_by(BranchKey::canonical_order);

        assert_eq!(scopes, [None, acme, beta.clone(), beta]);
    }

    #[test]
    fn branch_key_rejects_empty_fields() {
        let error = BranchKey::from_fields([]).expect_err("an empty field set is not a branch key");

        assert_eq!(error.current_context(), &BranchKeyError::NoFields);
    }

    #[test]
    fn a_remote_key_decodes_to_an_absent_or_branch() {
        assert_eq!(
            BranchKey::from_remote_key(RemoteBranchKey::Unparametrized).ok(),
            Some(None)
        );

        let fields = vec![RemoteRuntimeField {
            name: "tenant".to_string(),
            value: RuntimeValue::String("acme".to_string()).to_remote(),
        }];
        let key = BranchKey::from_remote_key(RemoteBranchKey::Direct(fields.into()))
            .assured("a valid remote field decodes to a branch key")
            .assured("a present remote key decodes to a present branch key");

        assert_eq!(key.as_str(), r#"{"tenant":"acme"}"#);
    }

    #[test]
    fn direct_canonical_writer_keeps_the_persisted_json_bytes() {
        use meticulous::ResultExt as _;

        let fields = [
            ("z_text", RuntimeValue::String("\u{1}\"\\é".repeat(32))),
            (
                "b_list",
                RuntimeValue::Vec(vec![
                    RuntimeValue::String("north".to_string()),
                    RuntimeValue::Array(vec![RuntimeValue::Bool(false), RuntimeValue::I64(-7)]),
                ]),
            ),
            (
                "c_datetime",
                RuntimeValue::Datetime(
                    chrono::DateTime::parse_from_rfc3339("2026-12-09T12:34:56.123456789+05:30")
                        .assured("the datetime parses"),
                ),
            ),
            (
                "d_duration",
                RuntimeValue::Duration(nervix_models::DurationValue::from_nanoseconds(i64::MIN)),
            ),
            (
                "e_f32",
                RuntimeValue::F32(ordered_float::OrderedFloat(-0.0)),
            ),
            (
                "f_f64",
                RuntimeValue::F64(ordered_float::OrderedFloat(-1.0e-300)),
            ),
            (
                "g_decimal",
                RuntimeValue::Decimal(Box::new(
                    nervix_models::DecimalValue::read(
                        "-0.50",
                        nervix_models::DecimalDigits::new(40, 4)
                            .assured("forty digits are within the bounds"),
                    )
                    .assured("the text is a value of forty digits"),
                )),
            ),
        ];
        let key = BranchKey::from_fields(fields.into_iter().map(|(name, value)| {
            (
                FieldName::parse(name).assured("a test field name is valid"),
                value,
            )
        }))
        .assured("the test fields make a key");

        let mut legacy = serde_json::Map::new();
        for field in key.inner().fields.iter() {
            legacy.insert(field.name.as_str().to_string(), field.value.to_json_value());
        }
        assert_eq!(key.as_str(), serde_json::Value::Object(legacy).to_string());
    }

    #[test]
    fn a_remote_key_rejects_an_empty_field_set_and_an_invalid_field_name() {
        let empty = BranchKey::from_remote_key(RemoteBranchKey::Direct(Box::new([])))
            .expect_err("a present remote key must name at least one field");
        assert_eq!(empty.current_context(), &BranchKeyError::NoFields);

        let invalid = BranchKey::from_remote_key(RemoteBranchKey::Direct(
            vec![RemoteRuntimeField {
                name: "bad/name".to_string(),
                value: RuntimeValue::String("acme".to_string()).to_remote(),
            }]
            .into(),
        ))
        .expect_err("a remote field must carry a valid field name");
        assert_eq!(
            invalid.current_context(),
            &BranchKeyError::RemoteFieldName {
                field: "bad/name".to_string()
            }
        );
    }

    /// Stored and peer branch keys carry floats as bits, so a non-finite float, which no branch is
    /// keyed by and whose canonical text cannot be written, fails the key's typed validation
    /// instead of stopping the node that reads it.
    #[test]
    fn a_remote_key_rejects_a_non_finite_float() {
        for value in [
            nervix_models::RemoteRuntimeValue::F64(f64::NAN),
            nervix_models::RemoteRuntimeValue::F64(f64::NEG_INFINITY),
            nervix_models::RemoteRuntimeValue::F32(f32::INFINITY),
        ] {
            let malformed = BranchKey::from_remote_key(RemoteBranchKey::Direct(
                vec![RemoteRuntimeField {
                    name: "reading".to_string(),
                    value,
                }]
                .into(),
            ));

            let error = malformed.expect_err("a non-finite float must not form a branch key");
            assert_eq!(
                error.current_context(),
                &BranchKeyError::NonFiniteFloat {
                    field: FieldName::parse("reading")
                        .assured("the fixed test literal satisfies the field name grammar"),
                }
            );
        }
    }

    /// Stored and peer branch keys carry a datetime as text, so text that is not RFC 3339 fails
    /// the key's typed validation instead of stopping the node that reads it.
    #[test]
    fn a_remote_key_rejects_datetime_text_it_cannot_read() {
        let malformed = BranchKey::from_remote_key(RemoteBranchKey::Direct(
            vec![RemoteRuntimeField {
                name: "seen_at".to_string(),
                value: nervix_models::RemoteRuntimeValue::Datetime(
                    "2026-13-40T25:61:61Z".to_string(),
                ),
            }]
            .into(),
        ))
        .expect_err("a datetime field whose text is not RFC 3339 must not form a branch key");

        assert_eq!(
            malformed.current_context(),
            &BranchKeyError::RemoteFieldValue {
                field: FieldName::parse("seen_at")
                    .assured("the fixed test literal satisfies the field name grammar"),
            }
        );
    }

    /// A stored key carries only a branch's canonical text, and the control plane names the branch
    /// by the fingerprint of its typed key, so both must identify the same branch.
    #[test]
    fn a_branch_fingerprint_is_the_fingerprint_of_its_canonical_text() {
        let tenant = |value: &str| {
            BranchKey::from_fields([(
                FieldName::parse("tenant")
                    .assured("the fixed test literal satisfies the field name grammar"),
                RuntimeValue::String(value.to_string()),
            )])
            .assured("the fixed field produces a non-empty branch key")
        };
        let acme = tenant("acme");

        assert_eq!(
            acme.fingerprint(),
            BranchKeyFingerprint::of_canonical_text(acme.as_str())
        );
        assert_ne!(acme.fingerprint(), tenant("beta").fingerprint());
    }

    fn declared(name: &str, ty: ParseAsType) -> SchemaField {
        SchemaField {
            name: FieldName::parse(name)
                .assured("the fixed test literal satisfies the field name grammar"),
            ty,
            optional: false,
            sensitive: false,
        }
    }

    fn tenant_shard_key(fields: &[(&str, RuntimeValue)]) -> BranchKey {
        let fields = fields.iter().map(|(name, value)| {
            (
                FieldName::parse(name)
                    .assured("the fixed test literal satisfies the field name grammar"),
                value.clone(),
            )
        });
        BranchKey::from_fields(fields).assured("every test key names at least one field")
    }

    /// A key conforms to its branch schema when it holds exactly the declared fields, found by
    /// name whatever order the schema declares them in, each with a value of the declared type.
    #[test]
    fn a_branch_key_conforms_only_to_a_schema_of_exactly_its_fields_and_types() {
        let schema = [
            declared("tenant", ParseAsType::String),
            declared("shard", ParseAsType::I32),
        ];
        let field = |name: &str| {
            FieldName::parse(name)
                .assured("the fixed test literal satisfies the field name grammar")
        };

        tenant_shard_key(&[
            ("shard", RuntimeValue::I32(4)),
            ("tenant", RuntimeValue::String("north".to_string())),
        ])
        .conform_to(&schema)
        .assured("the key holds exactly the declared fields with their declared types");

        let missing = tenant_shard_key(&[("tenant", RuntimeValue::String("north".to_string()))])
            .conform_to(&schema)
            .expect_err("a key without a declared field does not conform");
        assert_eq!(
            missing.current_context(),
            &BranchKeyShapeError::MissingField {
                field: field("shard"),
            }
        );

        let renamed = tenant_shard_key(&[
            ("tenant", RuntimeValue::String("north".to_string())),
            ("zone", RuntimeValue::I32(4)),
        ])
        .conform_to(&schema)
        .expect_err("a key whose field has another name does not conform");
        assert_eq!(
            renamed.current_context(),
            &BranchKeyShapeError::MissingField {
                field: field("shard"),
            }
        );

        let extra = tenant_shard_key(&[
            ("region", RuntimeValue::String("west".to_string())),
            ("shard", RuntimeValue::I32(4)),
            ("tenant", RuntimeValue::String("north".to_string())),
        ])
        .conform_to(&schema)
        .expect_err("a key with an undeclared field does not conform");
        assert_eq!(
            extra.current_context(),
            &BranchKeyShapeError::UndeclaredField {
                field: field("region"),
            }
        );

        let retyped = tenant_shard_key(&[
            ("shard", RuntimeValue::String("4".to_string())),
            ("tenant", RuntimeValue::String("north".to_string())),
        ])
        .conform_to(&schema)
        .expect_err("a key whose field holds another type does not conform");
        assert_eq!(
            retyped.current_context(),
            &BranchKeyShapeError::FieldValue {
                field: field("shard"),
                mismatch: RuntimeValueTypeError::Type {
                    expected: ParseAsType::I32,
                    actual: crate::runtime_schema::RuntimeValueKind::String,
                },
            }
        );
        assert_eq!(
            format!("{retyped:#}"),
            "field 'shard' does not hold a value of its declared type: expected I32, found STRING"
        );
    }

    #[test]
    fn cloning_names_and_branch_keys_does_not_allocate() {
        let relay = RelayName::parse("orders")
            .assured("the fixed test literal satisfies the relay name grammar");
        let branch = BranchKey::from_fields([(
            FieldName::parse("tenant")
                .assured("the fixed test literal satisfies the field name grammar"),
            RuntimeValue::String("acme".to_string()),
        )])
        .assured("the fixed field produces a non-empty branch key");

        let (name_allocations, ()) = alloc_count::alloc_count!({
            std::hint::black_box(relay.clone());
        });
        let (branch_allocations, ()) = alloc_count::alloc_count!({
            std::hint::black_box(branch.clone());
        });

        assert_eq!(
            (name_allocations.alloc_calls, name_allocations.realloc_calls),
            (0, 0),
            "cloning names must remain allocation-free"
        );
        assert_eq!(
            (
                branch_allocations.alloc_calls,
                branch_allocations.realloc_calls
            ),
            (0, 0),
            "cloning branch keys must remain allocation-free"
        );
    }
}
