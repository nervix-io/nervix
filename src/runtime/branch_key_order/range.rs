//! Where a read enters and leaves the order of a parametrizer's branch keys.
//!
//! Layer: data plane.
//!
//! - **Owns.** The position of a key, the places between two keys, and the part of the order whose
//!   keys begin with given values.
//! - **Depends on.** The sort bytes of a key and the lookup contract of an ordered map.
//! - **Must not know.** What a condition says, what a table keeps for a branch, or who reads it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "owns the places between one parametrizer's branch keys"
    )
)]

use std::{cmp::Ordering, ops::Bound};

use arch_into::ArchInto as _;
use equivalent::{Comparable, Equivalent};
use meticulous::OptionExt as _;
use nervix_models::BranchKeyPosition;

use super::{BranchKeyOrder, BranchSortKey, SortBytes};
use crate::{runtime::BranchKey, runtime_schema::RuntimeValue};

/// Follows the bytes of a key in the place right after it. The bytes of another key that begin
/// with those go on with a greater one, which tells apart two keys of equal values.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the format of a key's sort bytes: the one byte they never go on with"
    )
)]
const KEY_END: u8 = 0;

/// On which side of the keys that begin with its bytes an edge lies.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum EdgeSide {
    Before,
    After,
}

impl EdgeSide {
    /// How an edge on this side compares with what begins with its bytes.
    fn beside_its_keys(self) -> Ordering {
        match self {
            Self::Before => Ordering::Less,
            Self::After => Ordering::Greater,
        }
    }
}

/// A place between two keys: right before or right after every key whose sort bytes begin with the
/// edge's own.
///
/// It equals no key, so an ordered map finds the key that follows it. The bytes hold the values of
/// a key, so an edge has no `Debug` text.
#[derive(Clone, PartialEq, Eq)]
pub(in crate::runtime) struct KeyEdge {
    bytes: Vec<u8>,
    side: EdgeSide,
}

impl KeyEdge {
    /// The place right before the key at `position`.
    pub(in crate::runtime) fn before(position: &BranchKeyPosition) -> Self {
        Self {
            bytes: position.as_bytes().to_vec(),
            side: EdgeSide::Before,
        }
    }

    /// The place right after the key at `position`, whether or not a table still holds that key.
    pub(in crate::runtime) fn after(position: &BranchKeyPosition) -> Self {
        let mut bytes = position.as_bytes().to_vec();
        bytes.push(KEY_END);
        Self {
            bytes,
            side: EdgeSide::After,
        }
    }
}

impl KeyEdge {
    /// Whether this place lies after `key`.
    pub(in crate::runtime) fn follows(&self, key: &BranchSortKey) -> bool {
        self.compare(key) == Ordering::Greater
    }
}

impl Ord for KeyEdge {
    fn cmp(&self, other: &Self) -> Ordering {
        let differ = self
            .bytes
            .iter()
            .zip(&other.bytes)
            .find(|(byte, other)| byte != other);
        if let Some((byte, other)) = differ {
            return byte.cmp(other);
        }
        // One edge's bytes begin the other's, so the shorter one lies beside both.
        match self.bytes.len().cmp(&other.bytes.len()) {
            Ordering::Less => self.side.beside_its_keys(),
            Ordering::Equal => self.side.cmp(&other.side),
            Ordering::Greater => other.side.beside_its_keys().reverse(),
        }
    }
}

impl PartialOrd for KeyEdge {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Equivalent<BranchSortKey> for KeyEdge {
    fn equivalent(&self, _: &BranchSortKey) -> bool {
        false
    }
}

impl Comparable<BranchSortKey> for KeyEdge {
    fn compare(&self, key: &BranchSortKey) -> Ordering {
        let key: &[u8] = &key.0;
        let beginning = match key.get(..self.bytes.len()) {
            Some(beginning) => beginning,
            None => key,
        };
        self.bytes
            .as_slice()
            .cmp(beginning)
            .then(self.side.beside_its_keys())
    }
}

/// The place right after a key a table was just asked for.
pub(in crate::runtime) struct AfterKey<'a>(pub(in crate::runtime) &'a BranchSortKey);

impl Equivalent<BranchSortKey> for AfterKey<'_> {
    fn equivalent(&self, _: &BranchSortKey) -> bool {
        false
    }
}

impl Comparable<BranchSortKey> for AfterKey<'_> {
    fn compare(&self, key: &BranchSortKey) -> Ordering {
        self.0.cmp(key).then(Ordering::Greater)
    }
}

/// The keys of a parametrizer between two places in their order.
#[derive(Clone, PartialEq, Eq)]
pub(in crate::runtime) struct KeyRange {
    start: KeyEdge,
    end: KeyEdge,
}

impl KeyRange {
    /// The same keys without those before `edge`.
    pub(in crate::runtime) fn starting_at(self, edge: KeyEdge) -> Self {
        Self {
            start: self.start.max(edge),
            end: self.end,
        }
    }

    /// The same keys without those after `edge`.
    pub(in crate::runtime) fn ending_at(self, edge: KeyEdge) -> Self {
        Self {
            start: self.start,
            end: self.end.min(edge),
        }
    }

    /// The place its first key follows.
    pub(in crate::runtime) fn start(&self) -> &KeyEdge {
        &self.start
    }

    /// Whether `key`, which follows the range's start, lies before its end.
    pub(in crate::runtime) fn reaches(&self, key: &BranchSortKey) -> bool {
        self.end.follows(key)
    }

    /// Whether `key` lies strictly after the range's start and before its end.
    pub(in crate::runtime) fn contains(&self, key: &BranchSortKey) -> bool {
        self.start.compare(key) == Ordering::Less && self.reaches(key)
    }
}

impl BranchKeyOrder {
    /// Every key in this order.
    pub(in crate::runtime) fn full_range(&self) -> KeyRange {
        self.range(&[], Bound::Unbounded, Bound::Unbounded)
            .assured("an unbounded range needs no field values")
    }

    /// The keys whose first fields have the values `fixed`, in the order the schema declares them,
    /// and whose next field lies between `lower` and `upper`. Nothing when one of the values is not
    /// of its field's type or has no field.
    pub(in crate::runtime) fn range(
        &self,
        fixed: &[RuntimeValue],
        lower: Bound<&RuntimeValue>,
        upper: Bound<&RuntimeValue>,
    ) -> Option<KeyRange> {
        let start = match lower {
            Bound::Unbounded => self.edge(fixed, None, EdgeSide::Before)?,
            Bound::Included(value) => self.edge(fixed, Some(value), EdgeSide::Before)?,
            Bound::Excluded(value) => self.edge(fixed, Some(value), EdgeSide::After)?,
        };
        let end = match upper {
            Bound::Unbounded => self.edge(fixed, None, EdgeSide::After)?,
            Bound::Included(value) => self.edge(fixed, Some(value), EdgeSide::After)?,
            Bound::Excluded(value) => self.edge(fixed, Some(value), EdgeSide::Before)?,
        };
        Some(KeyRange { start, end })
    }

    /// The place on `side` of the keys whose first fields have the values `fixed` and then `next`.
    fn edge(
        &self,
        fixed: &[RuntimeValue],
        next: Option<&RuntimeValue>,
        side: EdgeSide,
    ) -> Option<KeyEdge> {
        let mut bytes = SortBytes::default();
        let mut fields = self.fields.iter();
        for value in fixed.iter().chain(next) {
            if !bytes.write(value, &fields.next()?.ty) {
                return None;
            }
        }
        Some(KeyEdge {
            bytes: bytes.written,
            side,
        })
    }

    /// The position of `key`, or nothing when it is not a key of this parametrizer's schema.
    pub(crate) fn position(&self, key: &BranchKey) -> Option<BranchKeyPosition> {
        Some(self.sort_key(key)?.position())
    }
}

impl BranchSortKey {
    /// The position of the key these bytes were made from, which names its place in the order
    /// outside a table.
    pub(in crate::runtime) fn position(&self) -> BranchKeyPosition {
        BranchKeyPosition::new(self.0.to_vec())
    }

    /// How many bytes that position has.
    pub(in crate::runtime) fn position_bytes(&self) -> u64 {
        self.0.len().arch_into()
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::slice;

    use imbl::{GenericOrdMap, shared_ptr::DefaultSharedPtr};
    use nervix_arbitrary::{Arbitrary, Domain};
    use nervix_models::ParseAsType;

    use super::{
        super::tests::{drawn, field, key, key_fields, neighbour, placed, reordered_by, text},
        *,
    };

    #[test]
    fn a_range_finds_the_keys_that_begin_with_its_values() {
        let fields = [
            field("tenant", ParseAsType::String),
            field("user_id", ParseAsType::U32),
        ];
        let order = BranchKeyOrder::of(&fields);
        let mut table = GenericOrdMap::<BranchSortKey, (&str, u32), DefaultSharedPtr>::new();
        for tenant in ["", "acme", "acme\0", "acme corp", "beta"] {
            for user in 0..10 {
                let branch = key(&fields, [text(tenant), RuntimeValue::U32(user)]);
                table.insert(placed(&order, branch), (tenant, user));
            }
        }
        let found =
            |fixed: &[RuntimeValue], lower: Bound<&RuntimeValue>, upper: Bound<&RuntimeValue>| {
                let range = order
                    .range(fixed, lower, upper)
                    .assured("the values are of the fields' types");
                let mut found = Vec::new();
                let mut next = table.get_next(range.start());
                while let Some((key, branch)) = next.filter(|(key, _)| range.reaches(key)) {
                    found.push(*branch);
                    next = table.get_next(&AfterKey(key));
                }
                found
            };
        let acme = (0..10).map(|user| ("acme", user)).collect::<Vec<_>>();
        let (three, seven) = (RuntimeValue::U32(3), RuntimeValue::U32(7));
        assert_eq!(
            found(&[text("acme")], Bound::Unbounded, Bound::Unbounded),
            acme
        );
        assert_eq!(
            found(
                &[text("acme")],
                Bound::Included(&three),
                Bound::Excluded(&seven)
            ),
            acme[3..7]
        );
        assert_eq!(
            found(
                &[text("acme")],
                Bound::Excluded(&three),
                Bound::Included(&seven)
            ),
            acme[4..8]
        );
        assert_eq!(
            found(
                &[text("acme")],
                Bound::Included(&seven),
                Bound::Included(&three)
            ),
            []
        );
        assert_eq!(
            found(
                &[text("acme"), three.clone()],
                Bound::Unbounded,
                Bound::Unbounded
            ),
            [("acme", 3)]
        );
        assert_eq!(
            found(&[text("nobody")], Bound::Unbounded, Bound::Unbounded),
            []
        );
        // A range of the first field takes every key of the tenants in it.
        let (from, to) = (text("acme\0"), text("beta"));
        let tenants = found(&[], Bound::Included(&from), Bound::Excluded(&to));
        assert_eq!(tenants.len(), 20);
        assert!(
            tenants
                .iter()
                .all(|(tenant, _)| ["acme\0", "acme corp"].contains(tenant))
        );
        assert_eq!(found(&[], Bound::Unbounded, Bound::Unbounded).len(), 50);
        assert!(
            order
                .range(slice::from_ref(&three), Bound::Unbounded, Bound::Unbounded)
                .is_none(),
            "a tenant is no number"
        );
        assert!(
            order
                .range(
                    &[text("acme"), three],
                    Bound::Included(&seven),
                    Bound::Unbounded
                )
                .is_none(),
            "no field follows the last one"
        );
    }

    #[test]
    fn bolero_a_range_holds_exactly_the_keys_whose_values_it_names() {
        bolero::check!()
            .with_iterations(512)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let fields = key_fields(&mut arbitrary);
                let order = BranchKeyOrder::of(&fields);
                let mut named = Vec::new();
                let mut values = Vec::new();
                for field in &fields {
                    let value = drawn(&mut arbitrary, &field.ty);
                    values.push(neighbour(&mut arbitrary, &value, &field.ty));
                    named.push(value);
                }
                let fixed = arbitrary.entropy().pick([0, 1, 2, 3]).min(fields.len());
                let next = fields.get(fixed).map(|field| {
                    let low = neighbour(&mut arbitrary, &named[fixed], &field.ty);
                    (field, low, named[fixed].clone(), values[fixed].clone())
                });
                let bound = |arbitrary: &mut Arbitrary<'_>| arbitrary.entropy().byte() % 3;
                let (lower, upper) = (bound(&mut arbitrary), bound(&mut arbitrary));
                let mut inside = fields[..fixed].iter().zip(&named).zip(&values).all(
                    |((field, named), value)| {
                        reordered_by(named, &field.ty) == reordered_by(value, &field.ty)
                    },
                );
                let bounded = |kind: u8, value: &'_ RuntimeValue| -> Bound<RuntimeValue> {
                    match kind {
                        0 => Bound::Unbounded,
                        1 => Bound::Included(value.clone()),
                        _ => Bound::Excluded(value.clone()),
                    }
                };
                let (mut low, mut high) = (Bound::Unbounded, Bound::Unbounded);
                if let Some((field, from, to, value)) = &next {
                    low = bounded(lower, from);
                    high = bounded(upper, to);
                    let value = reordered_by(value, &field.ty);
                    let from = reordered_by(from, &field.ty);
                    let to = reordered_by(to, &field.ty);
                    inside &= match lower {
                        0 => true,
                        1 => from <= value,
                        _ => from < value,
                    } && match upper {
                        0 => true,
                        1 => value <= to,
                        _ => value < to,
                    };
                }
                let range = order
                    .range(&named[..fixed], low.as_ref(), high.as_ref())
                    .assured("the values are of the fields' types");
                let key = placed(&order, key(&fields, values));
                let follows = range.start().compare(&key) == Ordering::Less;
                assert_eq!(follows && range.reaches(&key), inside);
            });
    }

    #[test]
    fn bolero_a_position_divides_the_keys_as_its_own_key_does() {
        bolero::check!()
            .with_iterations(512)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let fields = key_fields(&mut arbitrary);
                let order = BranchKeyOrder::of(&fields);
                let (mut values, mut others) = (Vec::new(), Vec::new());
                for field in &fields {
                    let value = drawn(&mut arbitrary, &field.ty);
                    others.push(neighbour(&mut arbitrary, &value, &field.ty));
                    values.push(value);
                }
                let (left, right) = (key(&fields, values), key(&fields, others));
                let position = order
                    .position(&left)
                    .assured("the key is of the declared schema");
                let (left, right) = (placed(&order, left), placed(&order, right));
                assert_eq!(left.position(), position);
                let expected = left.cmp(&right);
                // Positions compare as their keys do, and each edge lies beside its own key alone.
                assert_eq!(position.cmp(&right.position()), expected);
                let (before, after) = (KeyEdge::before(&position), KeyEdge::after(&position));
                assert_eq!(before.compare(&right), expected.then(Ordering::Less));
                assert_eq!(after.compare(&right), expected.then(Ordering::Greater));
                assert_eq!(
                    AfterKey(&left).compare(&right),
                    expected.then(Ordering::Greater)
                );
                assert!(before < after);
                assert_eq!(
                    after.cmp(&KeyEdge::before(&right.position())),
                    expected.then(Ordering::Greater)
                );
                assert_eq!(after.cmp(&KeyEdge::after(&right.position())), expected);
            });
    }
}
