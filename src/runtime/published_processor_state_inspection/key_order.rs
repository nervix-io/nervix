//! The order in which a page lists the keys a branch of a deduplicator remembers.
//!
//! Layer: data plane.
//! - **Owns.** What names a remembered key, and bringing the keys of a branch into the order of
//!   those names behind a position.
//! - **Depends on.** The keys a branch published last, their typed parts, the positions of a state
//!   table and the reader's cooperative units.
//! - **Must not know.** How keys are admitted, saved or restored, conditions, or a page's columns
//!   and bounds.
//!
//! A branch keeps its keys in the order it admitted them. Where a key stands in that order changes
//! as soon as one before it goes. A page therefore names a key by what belongs to the key alone:
//! the time its branch first saw it and, among the keys of one time, a digest of its values. It
//! lists the keys in the order of these names, so the next page finds its way whatever the branch
//! has forgotten or learned since, the key listed last included.
//!
//! A walk brings the keys into that order in passes, and keeps a bounded number of them meanwhile.
//! The times of a branch stand in order already, unless its domain was started again at an earlier
//! time. A pass then ends with the keys of one time. Otherwise every pass looks at all keys of the
//! branch for the next ones.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the boundary declared above")
)]

use std::{cmp::Reverse, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{COOPERATIVE_UNIT_ITEMS, CooperativeUnits};
use nervix_models::{SeenKeyDigest, SeenKeyPosition};
use nervix_primitives::sync::StdArc;

use super::{PublishedKeys, ReadResult, Timestamp, checked_add_duration_to_timestamp, page_memory};
use crate::runtime::{
    DeduplicatorKey, PublishedDeduplicatorKey, ReorderKeyPart, published_generation::Generation,
    state_table_read::RowStep,
};

/// The most keys a pass keeps while it looks for the next ones. When it finds more, it goes on with
/// the earlier half of them.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a pass that has to leave keys to the next one still brings a whole cooperative \
                  unit of them into their order"
    )
)]
const PASS_KEYS: usize = 2 * COOPERATIVE_UNIT_ITEMS;

/// When a deduplicator forgets its keys.
#[derive(Debug, Clone, Copy)]
pub(super) struct KeyExpiry {
    pub(super) max_time: Duration,
    /// The time of the domain when the read asked for it.
    pub(super) now: Timestamp,
}

impl KeyExpiry {
    /// Whether a key that is remembered for as long as one first seen at `seen_at` is forgotten.
    ///
    /// Expiry changes what can suppress a duplicate even when no new input caused the owning task
    /// to prune its expired prefix yet.
    pub(super) fn has_passed(self, seen_at: Timestamp) -> bool {
        checked_add_duration_to_timestamp(seen_at, self.max_time) <= self.now
    }
}

/// A digest of one key, and how many bytes went into it.
struct DigestedKey {
    digest: SeenKeyDigest,
    bytes: u64,
}

impl DeduplicatorKey {
    /// A digest of the key's values, which differs for any two keys a branch tells apart.
    ///
    /// Non-security BLAKE3: names and orders the keys of a state read. It neither hides a key nor
    /// proves where it came from.
    fn digest(&self) -> DigestedKey {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"nervix/deduplicator-key");
        for part in self.parts() {
            part.write_to(&mut hasher);
        }
        let mut digest = [0; SeenKeyDigest::BYTES];
        hasher.finalize_xof().fill(&mut digest);
        DigestedKey {
            digest: SeenKeyDigest::new(digest),
            bytes: hasher.count(),
        }
    }
}

impl ReorderKeyPart {
    /// Writes one byte for the part's type and then its value. A text, a byte string and a list
    /// say their length first, so no two sequences of parts write the same bytes.
    ///
    /// Non-security BLAKE3: a part of the digest that names a key of a state read.
    fn write_to(&self, hasher: &mut blake3::Hasher) {
        match self {
            Self::Null => hasher.update(&[0]),
            Self::Boolean(value) => hasher.update(&[1, u8::from(*value)]),
            Self::Int64(value) => hasher.update(&[2]).update(&value.to_le_bytes()),
            Self::UInt64(value) => hasher.update(&[3]).update(&value.to_le_bytes()),
            Self::Float32(value) => hasher.update(&[4]).update(&value.to_bits().to_le_bytes()),
            Self::Float64(value) => hasher.update(&[5]).update(&value.to_bits().to_le_bytes()),
            Self::Utf8(value) => hasher
                .update(&[6])
                .update(&written_length(value.len()))
                .update(value.as_bytes()),
            Self::Bytes(value) => hasher
                .update(&[7])
                .update(&written_length(value.len()))
                .update(value),
            Self::Datetime(value) => hasher.update(&[8]).update(&value.to_le_bytes()),
            Self::Duration(value) => hasher.update(&[9]).update(&value.to_le_bytes()),
            Self::Decimal(value) => hasher.update(&[10]).update(&value.to_le_bytes()),
            Self::List(parts) => {
                hasher.update(&[11]).update(&written_length(parts.len()));
                for part in parts {
                    part.write_to(hasher);
                }
                hasher
            }
        };
    }
}

fn written_length(length: usize) -> [u8; 8] {
    u64::try_from(length)
        .assured("the length of a value in memory fits a u64")
        .to_le_bytes()
}

/// The keys one branch published last, open for a page.
pub(super) struct OpenKeys {
    generation: StdArc<Generation<PublishedKeys>>,
    /// Whether the branch first saw its keys in the order it keeps them.
    in_time_order: bool,
}

impl OpenKeys {
    pub(super) async fn of(generation: StdArc<Generation<PublishedKeys>>) -> Self {
        let mut units = CooperativeUnits::new();
        let mut in_time_order = true;
        let mut newest = None;
        for key in &generation.value.keys {
            units.item().await;
            if newest.is_some_and(|newest| key.seen_at < newest) {
                in_time_order = false;
                break;
            }
            newest = Some(key.seen_at);
        }
        Self {
            generation,
            in_time_order,
        }
    }

    fn keys(&self) -> &[PublishedDeduplicatorKey] {
        &self.generation.value.keys
    }

    /// The most keys a walk over the branch keeps at once.
    fn kept_keys(&self) -> usize {
        self.keys().len().min(PASS_KEYS)
    }

    /// What a walk over the branch allocates.
    pub(super) fn walk_bytes(&self) -> ReadResult<u64> {
        page_memory::slots::<FoundKey<'_>>(self.kept_keys())
    }

    /// The keys behind `after` that the deduplicator still remembers, in the order of their
    /// positions.
    pub(super) fn behind(&self, after: Option<SeenKeyPosition>, expiry: KeyExpiry) -> KeyWalk<'_> {
        KeyWalk::new(self, after, expiry, self.kept_keys())
    }

    /// The index of the first key the branch saw at `seen_at` or later. Where the times do not
    /// stand in order, any key can be one.
    fn first_seen_from(&self, seen_at: Timestamp) -> usize {
        if !self.in_time_order {
            return 0;
        }
        self.keys().partition_point(|key| key.seen_at < seen_at)
    }
}

/// One key a pass has found, and what names it.
#[derive(Clone, Copy)]
struct FoundKey<'a> {
    position: SeenKeyPosition,
    key: &'a PublishedDeduplicatorKey,
}

/// A walk over the keys of one branch in the order of their positions.
pub(super) struct KeyWalk<'a> {
    branch: &'a OpenKeys,
    expiry: KeyExpiry,
    /// Everything up to this position has been listed.
    after: Option<SeenKeyPosition>,
    /// The index of the key the pass looks at next.
    next: usize,
    /// The latest time the pass has come to. The branch forgets its keys from the front, so it
    /// remembers each for at least as long as those before it.
    newest: Option<Timestamp>,
    /// The most keys a pass keeps.
    room: usize,
    /// The keys the pass has found. Once it is over they stand from the last to the first.
    found: Vec<FoundKey<'a>>,
    /// The first position that the pass had no room for, and leaves to the next one.
    left: Option<SeenKeyPosition>,
    /// Whether the pass is over and the walk lists what it found.
    listing: bool,
}

impl<'a> KeyWalk<'a> {
    /// A pass keeps at most `room` keys, which is at least two unless the branch has fewer.
    fn new(
        branch: &'a OpenKeys,
        after: Option<SeenKeyPosition>,
        expiry: KeyExpiry,
        room: usize,
    ) -> Self {
        let mut next = 0;
        if branch.in_time_order {
            let keys = branch.keys();
            next = keys.partition_point(|key| expiry.has_passed(key.seen_at));
        }
        if let Some(after) = after {
            next = next.max(branch.first_seen_from(after.seen_at));
        }
        Self {
            branch,
            expiry,
            after,
            next,
            newest: None,
            room,
            found: Vec::with_capacity(room),
            left: None,
            listing: false,
        }
    }

    /// Begins the pass behind what the last one found, or says that it left nothing.
    fn begin_pass(&mut self) -> bool {
        if let Some(left) = self.left.take() {
            self.next = self.branch.first_seen_from(left.seen_at);
            self.newest = None;
        } else if self.next == self.branch.keys().len() {
            return false;
        }
        self.listing = false;
        true
    }

    /// The key the pass comes to next. Where the times stand in order, the pass ends before the
    /// first key of a later time than those it found.
    fn next_key(&mut self) -> Option<&'a PublishedDeduplicatorKey> {
        let key = self.branch.keys().get(self.next)?;
        if self.branch.in_time_order
            && let Some(found) = self.found.first()
            && found.position.seen_at < key.seen_at
        {
            return None;
        }
        self.next = self
            .next
            .checked_add(1)
            .assured("the keys of one branch are addressable");
        Some(key)
    }

    /// Finds out whether the walk lists `key` after this pass, and returns how many bytes of it
    /// that took.
    fn look_at(&mut self, key: &'a PublishedDeduplicatorKey) -> u64 {
        let newest = match self.newest {
            Some(newest) => newest.max(key.seen_at),
            None => key.seen_at,
        };
        self.newest = Some(newest);
        if self.expiry.has_passed(newest) {
            return 0;
        }
        // The time alone rules most keys out, without a digest.
        let is_listed = self.after.is_some_and(|after| key.seen_at < after.seen_at);
        let is_left = self.left.is_some_and(|left| key.seen_at > left.seen_at);
        if is_listed || is_left {
            return 0;
        }
        let DigestedKey { digest, bytes } = key.key.digest();
        let position = SeenKeyPosition {
            seen_at: key.seen_at,
            key: digest,
        };
        if self.after.is_some_and(|after| position <= after) || self.leaves(position) {
            return bytes;
        }
        if self.found.len() == self.room {
            self.leave_later_half();
            if self.leaves(position) {
                return bytes;
            }
        }
        self.found.push(FoundKey { position, key });
        bytes
    }

    /// Whether the pass leaves the key at `position` to the next one.
    fn leaves(&self, position: SeenKeyPosition) -> bool {
        self.left.is_some_and(|left| position >= left)
    }

    /// Makes room among the found keys. The next pass finds the later half of them again.
    fn leave_later_half(&mut self) {
        let kept = self.room / 2;
        let (_, first_left, _) = self
            .found
            .select_nth_unstable_by_key(kept, |found| found.position);
        self.left = Some(first_left.position);
        self.found.truncate(kept);
    }
}

impl<'a> Iterator for KeyWalk<'a> {
    type Item = RowStep<SeenKeyPosition, &'a PublishedDeduplicatorKey>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.listing {
            if let Some(FoundKey { position, key }) = self.found.pop() {
                self.after = Some(position);
                return Some(RowStep::Row { position, row: key });
            }
            if !self.begin_pass() {
                return None;
            }
        }
        if let Some(key) = self.next_key() {
            let bytes = self.look_at(key);
            return Some(RowStep::Passed { bytes });
        }
        if self.found.is_empty() {
            return None;
        }
        self.found
            .sort_unstable_by_key(|found| Reverse(found.position));
        self.listing = true;
        Some(RowStep::Passed { bytes: 0 })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        ops::Bound,
    };

    use arrow_buffer::i256;
    use nervix_arbitrary::{Arbitrary, Domain, Entropy};
    use nervix_primitives::sync::Arc;
    use ordered_float::OrderedFloat;

    use super::*;

    fn at(nanos: i64) -> Timestamp {
        Timestamp::from_unix_nanos(nanos)
    }

    /// Remembers what was first seen after the tenth nanosecond.
    fn expiry() -> KeyExpiry {
        KeyExpiry {
            max_time: Duration::from_nanos(90),
            now: at(100),
        }
    }

    /// One key of a test branch, which its number tells from the others.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct NumberedKey {
        number: u64,
        seen_at: i64,
    }

    impl NumberedKey {
        fn publish(self) -> PublishedDeduplicatorKey {
            let parts = vec![ReorderKeyPart::UInt64(self.number)];
            PublishedDeduplicatorKey {
                key: Arc::new(DeduplicatorKey::new(parts)),
                seen_at: at(self.seen_at),
            }
        }

        fn position(self) -> SeenKeyPosition {
            let published = self.publish();
            SeenKeyPosition {
                seen_at: published.seen_at,
                key: published.key.digest().digest,
            }
        }
    }

    async fn published(keys: &[NumberedKey]) -> OpenKeys {
        let keys = keys.iter().copied().map(NumberedKey::publish).collect();
        OpenKeys::of(StdArc::new(Generation {
            revision: 1,
            value: PublishedKeys {
                incarnation: Some(1),
                keys,
            },
            owner_bytes: 0,
            _private: None,
        }))
        .await
    }

    /// The keys a branch still remembers, by their positions.
    fn remembered(keys: &[NumberedKey]) -> BTreeMap<SeenKeyPosition, NumberedKey> {
        let mut remembered = BTreeMap::new();
        let mut newest = i64::MIN;
        for key in keys {
            newest = newest.max(key.seen_at);
            if newest > 10 {
                remembered.insert(key.position(), *key);
            }
        }
        remembered
    }

    fn listed(walk: KeyWalk<'_>, rows: usize) -> Vec<SeenKeyPosition> {
        walk.filter_map(|step| match step {
            RowStep::Row { position, .. } => Some(position),
            RowStep::Passed { .. } => None,
        })
        .take(rows)
        .collect()
    }

    /// Whatever differs between two keys, their digests differ.
    #[test]
    fn keys_that_differ_have_different_digests() {
        use ReorderKeyPart::*;

        let text = |value: &str| Utf8(value.to_owned());
        let keys = [
            vec![],
            vec![Null],
            vec![Null, Null],
            vec![Boolean(false)],
            vec![Boolean(true)],
            vec![Int64(1)],
            vec![Int64(-1)],
            vec![UInt64(1)],
            vec![Datetime(1)],
            vec![Duration(1)],
            vec![Decimal(Box::new(i256::from_i128(1)))],
            vec![Decimal(Box::new(i256::from_i128(-1)))],
            vec![Float32(OrderedFloat(1.0))],
            vec![Float64(OrderedFloat(1.0))],
            vec![Float64(OrderedFloat(1.5))],
            vec![text("")],
            vec![text("ab"), text("c")],
            vec![text("a"), text("bc")],
            vec![text("abc")],
            vec![Bytes(b"abc".to_vec())],
            vec![List(Vec::new())],
            vec![List(vec![Int64(1)])],
            vec![List(vec![Int64(1), Int64(2)])],
            vec![List(vec![Int64(1)]), Int64(2)],
            vec![List(vec![List(vec![Int64(1)]), List(vec![Int64(2)])])],
            vec![List(vec![List(vec![Int64(1), Int64(2)])])],
        ];
        let mut digests = BTreeMap::new();
        for parts in keys {
            let key = DeduplicatorKey::new(parts);
            let digest = key.digest().digest;
            assert_eq!(key.clone().digest().digest, digest);
            if let Some(other) = digests.insert(digest, key.clone()) {
                panic!("{key:?} and {other:?} have one digest");
            }
        }
    }

    /// A branch that saw many keys at once lists them all, although a pass keeps only some.
    #[nervix_primitives::test]
    async fn more_keys_of_one_time_than_a_pass_keeps_are_listed_whole() {
        let mut keys = Vec::new();
        for number in 0..6_000 {
            let seen_at = if number < 5_900 { 20 } else { 30 };
            keys.push(NumberedKey { number, seen_at });
        }
        for clock_goes_back in [false, true] {
            if clock_goes_back {
                keys.reverse();
            }
            let branch = published(&keys).await;
            assert_eq!(branch.in_time_order, !clock_goes_back);
            let expected = remembered(&keys).into_keys().collect::<Vec<_>>();
            assert_eq!(expected.len(), 6_000);
            assert_eq!(listed(branch.behind(None, expiry()), usize::MAX), expected);
            let after = expected[2_999];
            assert_eq!(
                listed(branch.behind(Some(after), expiry()), usize::MAX),
                expected[3_000..]
            );
        }
    }

    /// The keys of a branch that admits and forgets some between the pages of a read.
    struct ChangingKeys {
        keys: Vec<NumberedKey>,
        admitted: u64,
        clock: i64,
        /// Whether the domain is started again at an earlier time now and then.
        clock_goes_back: bool,
    }

    impl ChangingKeys {
        fn admit(&mut self, entropy: &mut Entropy<'_>) {
            let goes_back = self.clock_goes_back && entropy.flag();
            let step = entropy.pick([0, 0, 1, 3]);
            self.clock = if goes_back {
                entropy.pick([8, 11, 14])
            } else {
                self.clock + step
            };
            self.keys.push(NumberedKey {
                number: self.admitted,
                seen_at: self.clock,
            });
            self.admitted += 1;
        }

        fn change(&mut self, entropy: &mut Entropy<'_>) {
            if entropy.flag() {
                self.admit(entropy);
            } else if let Some(count) = std::num::NonZeroUsize::new(self.keys.len()) {
                self.keys.remove(entropy.index(count));
            }
        }
    }

    async fn read_changing_keys(entropy: &mut Entropy<'_>) {
        let mut branch = ChangingKeys {
            keys: Vec::new(),
            admitted: 0,
            clock: 9,
            clock_goes_back: entropy.flag(),
        };
        for _ in 0..entropy.count(24) {
            branch.admit(entropy);
        }
        // Few enough that a pass often finds more than it keeps.
        let room = entropy.count(4) + 2;
        let mut lasting = None::<BTreeSet<SeenKeyPosition>>;
        let mut returned = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let remembered = remembered(&branch.keys);
            let lasted = match lasting.take() {
                Some(mut lasting) => {
                    lasting.retain(|position| remembered.contains_key(position));
                    lasting
                }
                None => remembered.keys().copied().collect(),
            };
            lasting = Some(lasted);

            let after = returned.last().copied();
            let rows = entropy.count(4) + 1;
            let behind = match after {
                Some(after) => Bound::Excluded(after),
                None => Bound::Unbounded,
            };
            let expected = remembered
                .range((behind, Bound::Unbounded))
                .map(|(position, _)| *position)
                .take(rows)
                .collect::<Vec<_>>();
            let published = published(&branch.keys).await;
            let page = listed(KeyWalk::new(&published, after, expiry(), room), rows);
            assert_eq!(page, expected, "of {:?} behind {after:?}", branch.keys);
            if page.is_empty() {
                break;
            }
            returned.extend(page);
            for _ in 0..entropy.count(3) {
                branch.change(entropy);
            }
        }
        for position in lasting.assured("the read had at least one page") {
            let times = returned.iter().filter(|other| **other == position).count();
            assert_eq!(times, 1, "{position:?} was there for the whole read");
        }
    }

    /// A read that goes from page to page behind the key it listed last returns every key that is
    /// remembered all the while exactly once and in order. That holds whatever the branch learns
    /// and forgets between two pages, the key listed last included, and whether or not its times
    /// stand in order.
    #[test]
    fn bolero_a_key_that_lasts_through_a_read_is_listed_once_in_its_order() {
        bolero::check!()
            .with_iterations(512)
            .with_max_len(256)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                nervix_primitives::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .assured("the property's runtime opens")
                    .block_on(read_changing_keys(arbitrary.entropy()));
            });
    }
}
