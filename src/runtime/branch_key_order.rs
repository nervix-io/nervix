//! The order in which a partition keeps its parametrizer's branch keys.
//!
//! Layer: data plane.
//!
//! - **Owns.** How two keys of one parametrizer compare, and the bytes a table sorts and finds them
//!   by.
//! - **Depends on.** Branch keys, the fields a key schema declares and the lookup contract of an
//!   ordered map.
//! - **Must not know.** What a table keeps for a branch, who decides a branch's lifetime, or how a
//!   table reaches other nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "owns the order one parametrizer's branch keys stand in"
    )
)]

use std::cmp::Ordering;

use equivalent::{Comparable, Equivalent};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{DecimalType, DecimalWidth, FieldName, ParseAsType, SchemaField, i256};
use nervix_primitives::sync::Arc;

use super::BranchKey;
use crate::runtime_schema::RuntimeValue;

mod range;

pub(super) use range::{AfterKey, KeyEdge, KeyRange};

/// How many words of its sort bytes a key keeps in its slot of a table. A comparison these words
/// decide reads no other memory. They have room for the text of a UUID and ten bytes behind it, so
/// one text in front of a key's other fields rarely fills them.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the in-memory layout of one slot of an ordered branch table, measured against \
                  the lookups and the memory of a hashed one"
    )
)]
const HEAD_WORDS: usize = 6;

#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "the size of the words a slot keeps")
)]
const HEAD_BYTES: usize = HEAD_WORDS * size_of::<u64>();

/// How many sort bytes one lookup writes on its stack before it needs the heap.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "one stack frame's room for the sort bytes of a key, enough for the text of six \
                  UUIDs; a longer key takes the heap"
    )
)]
const STACK_BYTES: usize = 256;

const _: () = assert!(
    HEAD_BYTES <= STACK_BYTES,
    "a head is read from the stack whenever the bytes fit there"
);

/// Ends a text. It sorts before every byte the text could go on with.
const TEXT_END: [u8; 2] = [0, 1];
/// A zero byte inside a text, which sorts after the text's end and before every other byte.
const TEXT_ZERO: [u8; 2] = [0, u8::MAX];
/// Precedes each element of a list.
const LIST_ELEMENT: [u8; 1] = [1];
/// Ends a list, before any element it could go on with.
const LIST_END: [u8; 1] = [0];
/// Precedes the bytes that tell keys of equal values apart, and sorts after their absence.
const IDENTITY: [u8; 1] = [1];
/// The bit that a negative float has set and a positive one has not.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "the sign bit of an IEEE 754 binary32 number")
)]
const F32_SIGN: u32 = (-0.0_f32).to_bits();
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "the sign bit of an IEEE 754 binary64 number")
)]
const F64_SIGN: u64 = (-0.0_f64).to_bits();

/// The order of one parametrizer's branch keys: field by field as its key schema declares them,
/// each value compared the way a reorderer compares it.
///
/// Two different keys never stand in one place, even where every value of one equals the other's,
/// such as one instant written with two offsets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BranchKeyOrder {
    fields: Arc<[OrderedField]>,
}

/// One field of a key schema, in its declared place among the others.
#[derive(Debug, PartialEq, Eq)]
struct OrderedField {
    name: FieldName,
    ty: ParseAsType,
    /// Where a key holds this field. A key keeps its fields in the order of their names.
    position: usize,
}

impl BranchKeyOrder {
    /// The order of the keys whose schema declares `fields`.
    pub(crate) fn of(fields: &[SchemaField]) -> Self {
        let mut names = fields.iter().map(|field| &field.name).collect::<Vec<_>>();
        names.sort_unstable();
        let fields = fields
            .iter()
            .map(|field| OrderedField {
                name: field.name.clone(),
                ty: field.ty.clone(),
                position: names
                    .binary_search(&&field.name)
                    .verified("every declared name was collected above"),
            })
            .collect::<Vec<_>>();
        Self {
            fields: Arc::from(fields),
        }
    }

    /// The bytes `key` sorts by, or nothing when it is not a key of this parametrizer's schema.
    pub(super) fn sort_bytes(&self, key: &BranchKey) -> Option<SortBytes> {
        if key.field_count() != self.fields.len() {
            return None;
        }
        // The bytes are written where the caller reads them, because a copy of the buffer would
        // cost a lookup in a small table a quarter of its time.
        let mut bytes = SortBytes {
            head: [0; HEAD_WORDS],
            buffer: SortBuffer::new(),
        };
        let buffer = &mut bytes.buffer;
        for field in self.fields.iter() {
            let value = key.field_at(field.position, &field.name)?;
            if !buffer.write(value, &field.ty) {
                return None;
            }
        }
        if buffer.values_hide_identity {
            buffer.push(&IDENTITY);
            for field in self.fields.iter() {
                buffer.write_identity(key.field_at(field.position, &field.name)?);
            }
        }
        bytes.read_head();
        Some(bytes)
    }

    /// `key` beside what it sorts by, or nothing when it is not a key of this parametrizer's
    /// schema.
    pub(super) fn ordered(&self, key: BranchKey) -> Option<OrderedBranchKey> {
        let sort_key = self.sort_bytes(&key)?.stored();
        Some(OrderedBranchKey { sort_key, key })
    }
}

/// A branch key beside what it sorts by among its parametrizer's others.
#[derive(Clone)]
pub(super) struct OrderedBranchKey {
    sort_key: BranchSortKey,
    key: BranchKey,
}

impl OrderedBranchKey {
    pub(super) fn key(&self) -> &BranchKey {
        &self.key
    }

    #[cfg(test)]
    pub(super) fn sort_key(&self) -> &BranchSortKey {
        &self.sort_key
    }

    pub(super) fn into_parts(self) -> (BranchSortKey, BranchKey) {
        (self.sort_key, self.key)
    }
}

/// What an ordered table sorts and finds one branch by: the values of its key, as bytes that
/// compare the way the values do.
///
/// The key itself stands in the table's entry. A table copies a path of its tree for every change
/// it publishes. These bytes are copied without reading any other memory, where a copy of the key
/// would have to count one more owner of it.
#[derive(Clone)]
pub(super) struct BranchSortKey {
    head: [u64; HEAD_WORDS],
    /// The sort bytes the head has no room for, shared by every copy of this value. A comparison
    /// that needs them reads one place in memory, whose length stands here.
    rest: Option<Arc<[u8]>>,
}

impl BranchSortKey {
    fn sorted(&self) -> Sorted<'_> {
        Sorted {
            head: &self.head,
            rest: match &self.rest {
                Some(rest) => rest,
                None => &[],
            },
        }
    }
}

impl Ord for BranchSortKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.sorted().compare(other.sorted())
    }
}

impl PartialOrd for BranchSortKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for BranchSortKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for BranchSortKey {}

/// The bytes one key sorts by, which find it in a table without a copy of the key.
pub(super) struct SortBytes {
    /// The first bytes of the buffer, once all of them are written.
    head: [u64; HEAD_WORDS],
    buffer: SortBuffer,
}

impl SortBytes {
    fn read_head(&mut self) {
        let Self { head, buffer } = self;
        let start = match buffer.heap.first_chunk::<HEAD_BYTES>() {
            Some(start) => start,
            None => buffer
                .stack
                .first_chunk::<HEAD_BYTES>()
                .assured("the stack has room for a head, as asserted above"),
        };
        let (words, _) = start.as_chunks();
        for (word, bytes) in head.iter_mut().zip(words) {
            *word = u64::from_be_bytes(*bytes);
        }
    }

    fn rest(&self) -> &[u8] {
        match self.buffer.bytes().get(HEAD_BYTES..) {
            Some(rest) => rest,
            None => &[],
        }
    }

    fn sorted(&self) -> Sorted<'_> {
        Sorted {
            head: &self.head,
            rest: self.rest(),
        }
    }

    /// What a table keeps of these bytes beside the slot it stores them in.
    pub(super) fn kept_beside_slot(&self) -> usize {
        let rest = self.rest();
        if rest.is_empty() {
            return 0;
        }
        let counted = size_of::<usize>()
            .checked_add(rest.len())
            .assured("bytes that are in memory have room for a count of their owners");
        counted
            .checked_next_multiple_of(align_of::<usize>())
            .assured("an allocation of a few bytes more has room in memory too")
    }

    /// These bytes as a table stores them.
    pub(super) fn stored(&self) -> BranchSortKey {
        let rest = match self.rest() {
            [] => None,
            rest => Some(Arc::from(rest)),
        };
        BranchSortKey {
            head: self.head,
            rest,
        }
    }
}

impl Equivalent<BranchSortKey> for SortBytes {
    fn equivalent(&self, key: &BranchSortKey) -> bool {
        self.compare(key) == Ordering::Equal
    }
}

impl Comparable<BranchSortKey> for SortBytes {
    fn compare(&self, key: &BranchSortKey) -> Ordering {
        self.sorted().compare(key.sorted())
    }
}

/// Sort bytes as they are compared: whole words first, then whatever is left.
#[derive(Clone, Copy)]
struct Sorted<'a> {
    head: &'a [u64; HEAD_WORDS],
    rest: &'a [u8],
}

impl Sorted<'_> {
    #[inline]
    fn compare(self, other: Sorted<'_>) -> Ordering {
        for (word, other) in self.head.iter().zip(other.head) {
            if word != other {
                return word.cmp(other);
            }
        }
        // Most keys end within their head. Comparing two empty slices would still call `memcmp`
        // with addresses that name no memory, which costs more than the rest of a lookup.
        match (self.rest, other.rest) {
            ([], []) => Ordering::Equal,
            ([], _) => Ordering::Less,
            (_, []) => Ordering::Greater,
            (rest, other) => rest.cmp(other),
        }
    }
}

/// Sort bytes while they are written.
///
/// The values of one key never begin those of another, because every value has a fixed width or an
/// end of its own, and what may follow them begins with a byte that is not zero. A head can
/// therefore pad a short key with zeros and still tell it from every other.
struct SortBuffer {
    stack: [u8; STACK_BYTES],
    /// How many bytes of the stack are written, while the heap holds none.
    written: usize,
    /// Every byte, once they outgrow the stack.
    heap: Vec<u8>,
    /// Whether a value was written that compares equal to one of another key.
    values_hide_identity: bool,
}

impl SortBuffer {
    fn new() -> Self {
        Self {
            stack: [0; STACK_BYTES],
            written: 0,
            heap: Vec::new(),
            values_hide_identity: false,
        }
    }

    fn bytes(&self) -> &[u8] {
        if self.heap.is_empty() {
            self.stack
                .get(..self.written)
                .verified("a write that would pass the end of the stack moves to the heap")
        } else {
            &self.heap
        }
    }

    #[inline]
    fn push(&mut self, bytes: &[u8]) {
        if self.heap.is_empty() {
            let end = self
                .written
                .checked_add(bytes.len())
                .assured("two lengths of allocated bytes fit a usize together");
            if let Some(room) = self.stack.get_mut(self.written..end) {
                room.copy_from_slice(bytes);
                self.written = end;
                return;
            }
            let mut heap = Vec::with_capacity(end);
            heap.extend_from_slice(self.bytes());
            self.heap = heap;
        }
        self.heap.extend_from_slice(bytes);
    }

    /// Writes `value` so that the bytes of two values of `ty` compare as the values do. Answers
    /// whether `value` is of that type; the bytes of a value that is not mean nothing.
    fn write(&mut self, value: &RuntimeValue, ty: &ParseAsType) -> bool {
        match (value, ty) {
            (RuntimeValue::Bool(value), ParseAsType::Bool) => self.push(&[u8::from(*value)]),
            (RuntimeValue::U8(value), ParseAsType::U8) => self.push(&value.to_be_bytes()),
            (RuntimeValue::U16(value), ParseAsType::U16) => self.push(&value.to_be_bytes()),
            (RuntimeValue::U32(value), ParseAsType::U32) => self.push(&value.to_be_bytes()),
            (RuntimeValue::U64(value), ParseAsType::U64) => self.push(&value.to_be_bytes()),
            // The sign bit is inverted, so negative numbers sort before positive ones.
            (RuntimeValue::I8(value), ParseAsType::I8) => {
                self.push(&(value ^ i8::MIN).to_be_bytes());
            }
            (RuntimeValue::I16(value), ParseAsType::I16) => {
                self.push(&(value ^ i16::MIN).to_be_bytes());
            }
            (RuntimeValue::I32(value), ParseAsType::I32) => {
                self.push(&(value ^ i32::MIN).to_be_bytes());
            }
            (RuntimeValue::I64(value), ParseAsType::I64) => self.push_i64(*value),
            (RuntimeValue::Duration(value), ParseAsType::Duration) => {
                self.push_i64(value.nanoseconds());
            }
            (RuntimeValue::Datetime(value), ParseAsType::Datetime) => {
                self.push_i64(value.timestamp());
                self.push(&value.timestamp_subsec_nanos().to_be_bytes());
                self.values_hide_identity |= value.offset().local_minus_utc() != 0;
            }
            // A float's magnitude grows with its bits. Inverting those of a negative one reverses
            // them and clears its sign, which every other one sets. Both zeros sort as one value.
            (RuntimeValue::F32(value), ParseAsType::F32) => {
                let bits = if value.into_inner() == 0.0 {
                    0
                } else {
                    value.to_bits()
                };
                self.values_hide_identity |= bits != value.to_bits();
                let sorted = if bits & F32_SIGN == 0 {
                    bits | F32_SIGN
                } else {
                    !bits
                };
                self.push(&sorted.to_be_bytes());
            }
            (RuntimeValue::F64(value), ParseAsType::F64) => {
                let bits = if value.into_inner() == 0.0 {
                    0
                } else {
                    value.to_bits()
                };
                self.values_hide_identity |= bits != value.to_bits();
                let sorted = if bits & F64_SIGN == 0 {
                    bits | F64_SIGN
                } else {
                    !bits
                };
                self.push(&sorted.to_be_bytes());
            }
            // A decimal sorts as its unscaled integer, which one type stores in one width.
            (RuntimeValue::Decimal(value), ParseAsType::Decimal(ty)) => {
                if DecimalType::from(value.digits()) != *ty {
                    return false;
                }
                match ty.width() {
                    DecimalWidth::Bits128 => {
                        let unscaled = value
                            .unscaled_i128()
                            .assured("a decimal stored in 128 bits has an integer that fits them");
                        self.push(&(unscaled ^ i128::MIN).to_be_bytes());
                    }
                    DecimalWidth::Bits256 => {
                        self.push(&(value.unscaled() ^ i256::MIN).to_be_bytes());
                    }
                }
            }
            (RuntimeValue::String(value), ParseAsType::String) => self.push_text(value.as_bytes()),
            (RuntimeValue::Array(elements), ParseAsType::Array { element, len }) => {
                return u32::try_from(elements.len()).is_ok_and(|length| length == len.get())
                    && self.write_list(elements, element);
            }
            (RuntimeValue::Vec(elements), ParseAsType::Vec { element }) => {
                return self.write_list(elements, element);
            }
            // Every type is named here, so a new one states its order before it can key a branch.
            // The registry refuses `BYTES` in a key schema.
            (
                _,
                ParseAsType::Bool
                | ParseAsType::U8
                | ParseAsType::U16
                | ParseAsType::U32
                | ParseAsType::U64
                | ParseAsType::I8
                | ParseAsType::I16
                | ParseAsType::I32
                | ParseAsType::I64
                | ParseAsType::Duration
                | ParseAsType::Datetime
                | ParseAsType::Decimal(_)
                | ParseAsType::F32
                | ParseAsType::F64
                | ParseAsType::String
                | ParseAsType::Array { .. }
                | ParseAsType::Vec { .. }
                | ParseAsType::Bytes,
            ) => return false,
        }
        true
    }

    fn push_i64(&mut self, value: i64) {
        self.push(&(value ^ i64::MIN).to_be_bytes());
    }

    fn push_text(&mut self, text: &[u8]) {
        if text.contains(&0) {
            for (index, part) in text.split(|byte| *byte == 0).enumerate() {
                if index > 0 {
                    self.push(&TEXT_ZERO);
                }
                self.push(part);
            }
        } else {
            self.push(text);
        }
        self.push(&TEXT_END);
    }

    /// A list sorts by its first differing element, and before every longer list it begins.
    fn write_list(&mut self, elements: &[RuntimeValue], ty: &ParseAsType) -> bool {
        for element in elements {
            self.push(&LIST_ELEMENT);
            if !self.write(element, ty) {
                return false;
            }
        }
        self.push(&LIST_END);
        true
    }

    /// Writes what comparing `value` leaves out and its key still depends on: the sign of a zero
    /// and the offset an instant was written with. Keys whose values all compare equal write the
    /// same number of bytes here, so their order is as fixed as that of any two others.
    fn write_identity(&mut self, value: &RuntimeValue) {
        match value {
            RuntimeValue::F32(value) => {
                self.push(&[u8::from(value.to_bits() == F32_SIGN)]);
            }
            RuntimeValue::F64(value) => {
                self.push(&[u8::from(value.to_bits() == F64_SIGN)]);
            }
            RuntimeValue::Datetime(value) => {
                self.push(&(value.offset().local_minus_utc() ^ i32::MIN).to_be_bytes());
            }
            RuntimeValue::Array(elements) | RuntimeValue::Vec(elements) => {
                for element in elements {
                    self.write_identity(element);
                }
            }
            RuntimeValue::Bool(_)
            | RuntimeValue::U8(_)
            | RuntimeValue::U16(_)
            | RuntimeValue::U32(_)
            | RuntimeValue::U64(_)
            | RuntimeValue::I8(_)
            | RuntimeValue::I16(_)
            | RuntimeValue::I32(_)
            | RuntimeValue::I64(_)
            | RuntimeValue::Duration(_)
            | RuntimeValue::Decimal(_)
            | RuntimeValue::String(_) => {}
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{collections::BTreeMap, num::NonZeroU32, ops::Bound};

    use chrono::{DateTime, FixedOffset, TimeZone as _, Utc};
    use imbl::{GenericOrdMap, shared_ptr::DefaultSharedPtr};
    use nervix_arbitrary::{Arbitrary, Domain};
    use nervix_models::{DecimalValue, DurationValue};
    use ordered_float::OrderedFloat;

    use super::{
        super::{
            processors::ReorderKeyPart, reorderer::reorder_key_part,
            vm_input::runtime_values_input_column,
        },
        *,
    };

    /// The names of generated key fields, declared in another order than the one they sort in.
    const NAMES: [&str; 3] = ["zone", "area", "kind"];

    pub(super) fn field(name: &str, ty: ParseAsType) -> SchemaField {
        SchemaField {
            name: FieldName::parse(name).assured("a test field's name is valid"),
            ty,
            optional: false,
            sensitive: false,
        }
    }

    fn list_of(element: ParseAsType) -> ParseAsType {
        ParseAsType::Vec {
            element: Box::new(element),
        }
    }

    fn array_of(element: ParseAsType, len: u32) -> ParseAsType {
        ParseAsType::Array {
            element: Box::new(element),
            len: NonZeroU32::new(len).assured("a test array has elements"),
        }
    }

    pub(super) fn text(text: &str) -> RuntimeValue {
        RuntimeValue::String(text.to_owned())
    }

    fn at(offset_seconds: i32, instant: DateTime<Utc>) -> RuntimeValue {
        let offset = FixedOffset::east_opt(offset_seconds).assured("a test offset is under a day");
        RuntimeValue::Datetime(instant.with_timezone(&offset))
    }

    pub(super) fn key(
        fields: &[SchemaField],
        values: impl IntoIterator<Item = RuntimeValue>,
    ) -> BranchKey {
        let names = fields.iter().map(|field| field.name.clone());
        BranchKey::from_fields(names.zip(values)).assured("a test key holds a field")
    }

    /// What a table keeps `key` by, which is of the schema `order` was made from.
    pub(super) fn placed(order: &BranchKeyOrder, key: BranchKey) -> BranchSortKey {
        let ordered = order
            .ordered(key)
            .assured("the key is of the declared schema");
        ordered.into_parts().0
    }

    /// What `value` sorts by in a schema whose only field declares `ty`.
    fn alone(ty: &ParseAsType, value: &RuntimeValue) -> BranchSortKey {
        let fields = [field("only", ty.clone())];
        placed(&BranchKeyOrder::of(&fields), key(&fields, [value.clone()]))
    }

    fn decimal(ty: DecimalType, unscaled: i256) -> RuntimeValue {
        let value = DecimalValue::new(unscaled, ty.digits());
        RuntimeValue::Decimal(Box::new(value.assured("a test decimal fits its type")))
    }

    #[test]
    fn keys_compare_first_by_the_field_their_schema_declares_first() {
        // `area` comes before `zone` by name, and 9 after 10 as text.
        let fields = [
            field("zone", ParseAsType::String),
            field("area", ParseAsType::U64),
        ];
        let order = BranchKeyOrder::of(&fields);
        let at = |zone: &str, area: u64| {
            placed(&order, key(&fields, [text(zone), RuntimeValue::U64(area)]))
        };
        assert!(at("a", 10) < at("b", 1));
        assert!(at("a", 9) < at("a", 10));
        assert!(at("a", 10) == at("a", 10));
    }

    #[test]
    fn the_values_of_every_type_stand_in_their_own_order() {
        let instant = |seconds: i64, nanos: u32| {
            Utc.timestamp_opt(seconds, nanos)
                .single()
                .assured("a test instant exists")
        };
        let decimal_type = |precision: u64, scale: u64| {
            DecimalType::new(precision, scale).assured("a test decimal is within the bounds")
        };
        let (price, wide) = (decimal_type(4, 2), decimal_type(76, 3));
        let ascending = [
            (
                ParseAsType::Bool,
                vec![RuntimeValue::Bool(false), RuntimeValue::Bool(true)],
            ),
            (
                ParseAsType::U8,
                [0, 1, u8::MAX].map(RuntimeValue::U8).to_vec(),
            ),
            (
                ParseAsType::U16,
                [0, 255, 256, u16::MAX].map(RuntimeValue::U16).to_vec(),
            ),
            (
                ParseAsType::U32,
                [0, 65_535, 65_536, u32::MAX]
                    .map(RuntimeValue::U32)
                    .to_vec(),
            ),
            (
                ParseAsType::U64,
                [0, 9, 10, 1 << 63, u64::MAX]
                    .map(RuntimeValue::U64)
                    .to_vec(),
            ),
            (
                ParseAsType::I8,
                [i8::MIN, -1, 0, 1, i8::MAX].map(RuntimeValue::I8).to_vec(),
            ),
            (
                ParseAsType::I16,
                [i16::MIN, -256, -1, 0, i16::MAX]
                    .map(RuntimeValue::I16)
                    .to_vec(),
            ),
            (
                ParseAsType::I32,
                [i32::MIN, -1, 0, 256, i32::MAX]
                    .map(RuntimeValue::I32)
                    .to_vec(),
            ),
            (
                ParseAsType::I64,
                [i64::MIN, -10, -9, 0, i64::MAX]
                    .map(RuntimeValue::I64)
                    .to_vec(),
            ),
            (
                ParseAsType::Duration,
                [i64::MIN, -1, 0, 1, i64::MAX]
                    .map(|nanos| RuntimeValue::Duration(DurationValue::from_nanoseconds(nanos)))
                    .to_vec(),
            ),
            // -99.99, -0.05, 0.00, 0.01, 19.90 and 99.99, whose text would sort 19.90 before 0.01.
            (
                ParseAsType::Decimal(price),
                [-9_999, -5, 0, 1, 1_990, 9_999]
                    .map(|unscaled| decimal(price, i256::from_i128(unscaled)))
                    .to_vec(),
            ),
            (
                ParseAsType::Decimal(wide),
                [
                    i256::from_parts(0, -1),
                    i256::from_i128(-1),
                    i256::ZERO,
                    i256::from_i128(i128::MAX),
                    i256::from_parts(0, 1),
                ]
                .map(|unscaled| decimal(wide, unscaled))
                .to_vec(),
            ),
            (
                ParseAsType::F32,
                [
                    f32::MIN,
                    -1.5,
                    -f32::from_bits(1),
                    0.0,
                    f32::from_bits(1),
                    f32::MAX,
                ]
                .map(|value| RuntimeValue::F32(OrderedFloat(value)))
                .to_vec(),
            ),
            (
                ParseAsType::F64,
                [
                    f64::MIN,
                    -1.5,
                    -f64::from_bits(1),
                    0.0,
                    f64::from_bits(1),
                    f64::MAX,
                ]
                .map(|value| RuntimeValue::F64(OrderedFloat(value)))
                .to_vec(),
            ),
            (
                ParseAsType::Datetime,
                vec![
                    at(0, instant(-1, 999_999_999)),
                    // A later wall clock at an earlier instant.
                    at(7_200, instant(0, 0)),
                    at(0, instant(0, 1)),
                    at(-3_600, instant(1, 0)),
                    at(0, instant(253_402_300_799, 0)),
                ],
            ),
            (
                ParseAsType::String,
                [
                    "",
                    "\0",
                    "\0\0",
                    "\0a",
                    "\u{1}",
                    "a",
                    "a\0",
                    "a\0\0",
                    "a\0b",
                    "a\u{1}",
                    "aa",
                    "b",
                    "\u{e9}",
                    "\u{10ffff}",
                ]
                .map(text)
                .to_vec(),
            ),
            // One text that begins the next, across the end of the head and of the stack.
            (
                ParseAsType::String,
                (0..200).map(|length| text(&"x".repeat(length))).collect(),
            ),
            (
                list_of(ParseAsType::I8),
                [
                    vec![],
                    vec![-1],
                    vec![-1, -1],
                    vec![-1, 0],
                    vec![0],
                    vec![0, -1],
                ]
                .map(|list| RuntimeValue::Vec(list.into_iter().map(RuntimeValue::I8).collect()))
                .to_vec(),
            ),
            (
                array_of(ParseAsType::String, 2),
                [["", "b"], ["a", ""], ["a", "a"], ["aa", ""]]
                    .map(|pair| RuntimeValue::Array(pair.map(text).to_vec()))
                    .to_vec(),
            ),
        ];
        for (ty, values) in ascending {
            let placed = values
                .iter()
                .map(|value| alone(&ty, value))
                .collect::<Vec<_>>();
            for (left, before) in placed.iter().enumerate() {
                for (right, after) in placed.iter().enumerate() {
                    assert!(
                        before.cmp(after) == left.cmp(&right),
                        "{:?} and {:?} of {ty:?} stand in the wrong order",
                        values[left],
                        values[right],
                    );
                }
            }
        }
    }

    #[test]
    fn keys_whose_values_compare_equal_keep_places_of_their_own() {
        let instant = DateTime::from_timestamp_nanos(1_700_000_000_000_000_001);
        let equal = [
            (
                ParseAsType::F32,
                [0.0, -0.0]
                    .map(|zero| RuntimeValue::F32(OrderedFloat(zero)))
                    .to_vec(),
            ),
            (
                ParseAsType::F64,
                [0.0, -0.0]
                    .map(|zero| RuntimeValue::F64(OrderedFloat(zero)))
                    .to_vec(),
            ),
            (
                ParseAsType::Datetime,
                vec![at(0, instant), at(-3_600, instant), at(3_600, instant)],
            ),
            (
                list_of(ParseAsType::F64),
                [[0.0, 0.0], [0.0, -0.0], [-0.0, 0.0], [-0.0, -0.0]]
                    .map(|list| {
                        let elements = list.map(|zero| RuntimeValue::F64(OrderedFloat(zero)));
                        RuntimeValue::Vec(elements.to_vec())
                    })
                    .to_vec(),
            ),
        ];
        for (ty, values) in equal {
            let fields = [field("only", ty)];
            let order = BranchKeyOrder::of(&fields);
            let mut table = GenericOrdMap::<BranchSortKey, usize, DefaultSharedPtr>::new();
            for (index, value) in values.iter().enumerate() {
                table.insert(placed(&order, key(&fields, [value.clone()])), index);
            }
            assert_eq!(table.len(), values.len(), "no key took another's place");
            // The plain writing of a value, a positive zero or an instant in UTC, comes first.
            assert_eq!(
                table.values().copied().collect::<Vec<_>>(),
                (0..values.len()).collect::<Vec<_>>()
            );
            for (index, value) in values.iter().enumerate() {
                let probe = order.sort_bytes(&key(&fields, [value.clone()]));
                let probe = probe.assured("the value is of the declared type");
                assert_eq!(table.get(&probe), Some(&index));
            }
        }
    }

    #[test]
    fn a_table_finds_its_keys_and_walks_them_from_any_of_them() {
        let fields = [
            field("tenant", ParseAsType::String),
            field("user_id", ParseAsType::U32),
        ];
        let order = BranchKeyOrder::of(&fields);
        // Each tenant's name begins the next one's, and the fourth fills the head of its keys.
        let branch = |tenant: usize, user: u32| {
            key(
                &fields,
                [text(&"x".repeat(tenant * 10)), RuntimeValue::U32(user)],
            )
        };
        let mut table = GenericOrdMap::<BranchSortKey, (usize, u32), DefaultSharedPtr>::new();
        for user in (0..100).rev() {
            for tenant in 0..5 {
                table.insert(placed(&order, branch(tenant, user)), (tenant, user));
            }
        }
        let mut expected = Vec::new();
        for tenant in 0..5 {
            for user in 0..100 {
                let probe = order.sort_bytes(&branch(tenant, user));
                let probe = probe.assured("the key is of the declared schema");
                assert_eq!(table.get(&probe), Some(&(tenant, user)));
                expected.push((tenant, user));
            }
            let absent = order.sort_bytes(&branch(tenant, 100));
            let absent = absent.assured("the key is of the declared schema");
            assert_eq!(table.get(&absent), None);
        }
        assert_eq!(table.values().copied().collect::<Vec<_>>(), expected);
        let last = order.sort_bytes(&branch(2, 16));
        let last = last.assured("the key is of the declared schema");
        let walked = table
            .range::<_, SortBytes>((Bound::Excluded(&last), Bound::Unbounded))
            .map(|(_, branch)| *branch)
            .collect::<Vec<_>>();
        assert_eq!(walked, expected[217..]);
    }

    #[test]
    fn a_key_of_another_schema_takes_no_place() {
        let pair = [
            field("tenant", ParseAsType::String),
            field("levels", array_of(ParseAsType::U8, 2)),
        ];
        let order = BranchKeyOrder::of(&pair);
        let levels = |levels: &[u8]| {
            RuntimeValue::Array(levels.iter().copied().map(RuntimeValue::U8).collect())
        };
        let refused = |fields: &[SchemaField], values: Vec<RuntimeValue>| {
            order.sort_bytes(&key(fields, values)).is_none()
        };
        assert!(!refused(&pair, vec![text("a"), levels(&[1, 2])]));
        // Too few fields, too many, another name and another type.
        assert!(refused(&pair[..1], vec![text("a")]));
        let mut extended = pair.to_vec();
        extended.push(field("user_id", ParseAsType::U8));
        let values = vec![text("a"), levels(&[1, 2]), RuntimeValue::U8(1)];
        assert!(refused(&extended, values));
        let mut renamed = pair.to_vec();
        renamed[0] = field("customer", ParseAsType::String);
        assert!(refused(&renamed, vec![text("a"), levels(&[1, 2])]));
        assert!(refused(&pair, vec![RuntimeValue::U8(1), levels(&[1, 2])]));
        // An array of another length, a list in its place, and an element of another type.
        assert!(refused(&pair, vec![text("a"), levels(&[1])]));
        assert!(refused(
            &pair,
            vec![text("a"), RuntimeValue::Vec(Vec::new())]
        ));
        let elements = vec![RuntimeValue::U8(1), RuntimeValue::I8(2)];
        assert!(refused(
            &pair,
            vec![text("a"), RuntimeValue::Array(elements)]
        ));
        // A decimal of other digits, even where it holds the same number.
        let declared = DecimalType::new(10, 2).assured("a test decimal is within the bounds");
        let priced = [field("price", ParseAsType::Decimal(declared))];
        let order = BranchKeyOrder::of(&priced);
        let takes_place = |precision: u64, scale: u64| {
            let ty = DecimalType::new(precision, scale).assured("a test decimal is within bounds");
            let price = decimal(ty, i256::ZERO);
            order.sort_bytes(&key(&priced, [price])).is_some()
        };
        assert!(takes_place(10, 2));
        assert!(!takes_place(11, 2));
        assert!(!takes_place(10, 3));
    }

    /// A type a key field can have, its lists nested at most `depth` deep.
    fn key_type(arbitrary: &mut Arbitrary<'_>, depth: u8) -> ParseAsType {
        let decimal = arbitrary.decimal_type();
        let scalar = arbitrary.entropy().pick([
            ParseAsType::Decimal(decimal),
            ParseAsType::String,
            ParseAsType::Datetime,
            ParseAsType::F32,
            ParseAsType::F64,
            ParseAsType::Duration,
            ParseAsType::Bool,
            ParseAsType::U8,
            ParseAsType::U16,
            ParseAsType::U32,
            ParseAsType::U64,
            ParseAsType::I8,
            ParseAsType::I16,
            ParseAsType::I32,
            ParseAsType::I64,
        ]);
        let Some(below) = depth.checked_sub(1) else {
            return scalar;
        };
        match arbitrary.entropy().byte() % 6 {
            0 => list_of(key_type(arbitrary, below)),
            1 => {
                let len = arbitrary.entropy().pick([1, 2, 3]);
                array_of(key_type(arbitrary, below), len)
            }
            _ => scalar,
        }
    }

    pub(super) fn key_fields(arbitrary: &mut Arbitrary<'_>) -> Vec<SchemaField> {
        let count = arbitrary.entropy().pick([1, 2, 3]);
        NAMES
            .iter()
            .take(count)
            .map(|name| field(name, key_type(arbitrary, 2)))
            .collect()
    }

    /// A short text over the characters whose order an encoding could get wrong.
    fn key_text(arbitrary: &mut Arbitrary<'_>) -> String {
        let pieces = arbitrary.entropy().pick([0, 1, 1, 2, 3]);
        let mut text = String::new();
        for _ in 0..pieces {
            text.push_str(arbitrary.entropy().pick([
                "a",
                "b",
                "\0",
                "\u{1}",
                "\u{e9}",
                "\u{10ffff}",
                "a text that fills the head of a key",
            ]));
        }
        text
    }

    /// A finite float: a zero of either sign, a number next to it, or any other.
    fn key_float(arbitrary: &mut Arbitrary<'_>) -> f64 {
        let any = f64::from_bits(arbitrary.entropy().any_u64());
        let any = if any.is_finite() { any } else { f64::MAX };
        arbitrary
            .entropy()
            .pick([0.0, -0.0, f64::MIN_POSITIVE, -1.5, any])
    }

    fn key_offset(arbitrary: &mut Arbitrary<'_>) -> i32 {
        arbitrary.entropy().pick([0, 60, -60, 86_340, -86_340])
    }

    pub(super) fn drawn(arbitrary: &mut Arbitrary<'_>, ty: &ParseAsType) -> RuntimeValue {
        let bits = arbitrary.entropy().any_u64();
        let bits = arbitrary.entropy().pick([bits, 0, 1, u64::MAX, bits >> 56]);
        let [a, b, c, d, ..] = bits.to_le_bytes();
        match ty {
            ParseAsType::Bool => RuntimeValue::Bool(a % 2 == 1),
            ParseAsType::U8 => RuntimeValue::U8(a),
            ParseAsType::I8 => RuntimeValue::I8(a.cast_signed()),
            ParseAsType::U16 => RuntimeValue::U16(u16::from_le_bytes([a, b])),
            ParseAsType::I16 => RuntimeValue::I16(i16::from_le_bytes([a, b])),
            ParseAsType::U32 => RuntimeValue::U32(u32::from_le_bytes([a, b, c, d])),
            ParseAsType::I32 => RuntimeValue::I32(i32::from_le_bytes([a, b, c, d])),
            ParseAsType::U64 => RuntimeValue::U64(bits),
            ParseAsType::I64 => RuntimeValue::I64(bits.cast_signed()),
            ParseAsType::Duration => {
                RuntimeValue::Duration(DurationValue::from_nanoseconds(bits.cast_signed()))
            }
            ParseAsType::Datetime => {
                let instant = DateTime::from_timestamp_nanos(bits.cast_signed());
                at(key_offset(arbitrary), instant)
            }
            ParseAsType::F32 => {
                let any = f32::from_le_bytes([a, b, c, d]);
                let any = if any.is_finite() { any } else { f32::MIN };
                let value = arbitrary
                    .entropy()
                    .pick([0.0, -0.0, f32::MIN_POSITIVE, -1.5, any]);
                RuntimeValue::F32(OrderedFloat(value))
            }
            ParseAsType::F64 => RuntimeValue::F64(OrderedFloat(key_float(arbitrary))),
            ParseAsType::Decimal(ty) => {
                RuntimeValue::Decimal(Box::new(arbitrary.decimal_value(*ty)))
            }
            ParseAsType::String => RuntimeValue::String(key_text(arbitrary)),
            ParseAsType::Vec { element } => {
                let len = arbitrary.entropy().pick([0, 1, 2]);
                RuntimeValue::Vec((0..len).map(|_| drawn(arbitrary, element)).collect())
            }
            ParseAsType::Array { element, len } => {
                RuntimeValue::Array((0..len.get()).map(|_| drawn(arbitrary, element)).collect())
            }
            ParseAsType::Bytes => unreachable!("no key field is declared BYTES"),
        }
    }

    /// A value of `ty` that often is `value`, or one an encoding could mistake for it.
    pub(super) fn neighbour(
        arbitrary: &mut Arbitrary<'_>,
        value: &RuntimeValue,
        ty: &ParseAsType,
    ) -> RuntimeValue {
        let choice = arbitrary.entropy().byte() % 4;
        match (value, ty) {
            _ if choice < 2 => value.clone(),
            (RuntimeValue::String(value), _) if choice == 2 => {
                RuntimeValue::String(format!("{value}{}", key_text(arbitrary)))
            }
            (RuntimeValue::Datetime(value), _) if choice == 2 => {
                at(key_offset(arbitrary), value.with_timezone(&Utc))
            }
            (RuntimeValue::F32(value), _) if choice == 2 => RuntimeValue::F32(-*value),
            (RuntimeValue::F64(value), _) if choice == 2 => RuntimeValue::F64(-*value),
            (RuntimeValue::Vec(elements), ParseAsType::Vec { element }) if choice == 2 => {
                let mut elements = elements
                    .iter()
                    .map(|value| neighbour(arbitrary, value, element))
                    .collect::<Vec<_>>();
                elements.push(drawn(arbitrary, element));
                RuntimeValue::Vec(elements)
            }
            (RuntimeValue::Array(elements), ParseAsType::Array { element, .. }) => {
                RuntimeValue::Array(
                    elements
                        .iter()
                        .map(|value| neighbour(arbitrary, value, element))
                        .collect(),
                )
            }
            _ => drawn(arbitrary, ty),
        }
    }

    /// What a reorderer compares of `value`, read from the column its key expression produces. A
    /// list compares element by element.
    pub(super) fn reordered_by(value: &RuntimeValue, ty: &ParseAsType) -> ReorderKeyPart {
        match (value, ty) {
            (RuntimeValue::Vec(elements), ParseAsType::Vec { element })
            | (RuntimeValue::Array(elements), ParseAsType::Array { element, .. }) => {
                ReorderKeyPart::List(
                    elements
                        .iter()
                        .map(|value| reordered_by(value, element))
                        .collect(),
                )
            }
            _ => {
                let field = arrow_schema::Field::new("value", ty.arrow_data_type(), false);
                let column = runtime_values_input_column(std::iter::once(Some(value)), 1, &field)
                    .assured("the value is of the field's type");
                reorder_key_part(&column, 0)
            }
        }
    }

    #[test]
    fn bolero_keys_stand_in_the_order_a_reorderer_gives_their_values() {
        bolero::check!()
            .with_iterations(512)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let fields = key_fields(&mut arbitrary);
                let order = BranchKeyOrder::of(&fields);
                let mut expected = Ordering::Equal;
                let (mut left, mut right) = (Vec::new(), Vec::new());
                for field in &fields {
                    let value = drawn(&mut arbitrary, &field.ty);
                    let other = neighbour(&mut arbitrary, &value, &field.ty);
                    expected = expected.then_with(|| {
                        reordered_by(&value, &field.ty).cmp(&reordered_by(&other, &field.ty))
                    });
                    left.push(value);
                    right.push(other);
                }
                let (left, right) = (key(&fields, left), key(&fields, right));
                let (before, after) = (placed(&order, left.clone()), placed(&order, right.clone()));
                let found = before.cmp(&after);
                if expected == Ordering::Equal {
                    assert_eq!(
                        found == Ordering::Equal,
                        left == right,
                        "{left:?} and {right:?} share a place exactly when they are one key"
                    );
                } else {
                    assert_eq!(found, expected, "{left:?} against {right:?}");
                }
                assert_eq!(after.cmp(&before), found.reverse());
                // A lookup compares its bytes as the stored key would compare.
                let probe = order
                    .sort_bytes(&left)
                    .assured("the key is of the declared schema");
                assert_eq!(probe.compare(&after), found);
                assert_eq!(probe.equivalent(&after), found == Ordering::Equal);
            });
    }

    #[test]
    fn bolero_a_key_takes_a_place_exactly_when_it_conforms_to_its_schema() {
        bolero::check!()
            .with_iterations(512)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let declared = key_fields(&mut arbitrary);
                let mut held = declared
                    .iter()
                    .map(|field| (field.name.clone(), drawn(&mut arbitrary, &field.ty)))
                    .collect::<BTreeMap<_, _>>();
                for name in NAMES {
                    let name = FieldName::parse(name).assured("a test field's name is valid");
                    match arbitrary.entropy().byte() % 8 {
                        0 => {
                            let ty = key_type(&mut arbitrary, 2);
                            held.insert(name, drawn(&mut arbitrary, &ty));
                        }
                        1 if held.len() > 1 => {
                            held.remove(&name);
                        }
                        _ => {}
                    }
                }
                let key = BranchKey::from_fields(held).assured("the key keeps a field");
                let conforms = key.conform_to(&declared).is_ok();
                let order = BranchKeyOrder::of(&declared);
                assert_eq!(order.sort_bytes(&key).is_some(), conforms, "{key:?}");
                assert_eq!(order.ordered(key).is_some(), conforms);
            });
    }
}
