//! Sequential claims over the publication keys that name a budget slot.

use super::Key;

// The documented key layout, written here independently of the production constants so that a
// changed shift or generation bound fails these claims: the slot index in the low 32 bits, the
// generation in the high 32 bits, and generations ending before the top bit the inline budget
// word uses as its tag.
const GENERATION_SHIFT: u32 = 32;
const LAST_GENERATION: u32 = (1 << 31) - 1;
const TAG_SHIFT: u32 = 63;

/// Reachable endpoints of the key space and of a slot's generations.
fn cover_key_endpoints(index: u32, generation: u32) {
    kani::cover!(index == 0 && generation == 0, "the initial key");
    kani::cover!(
        index == u32::MAX && generation == LAST_GENERATION,
        "the last generation of the last slot retires"
    );
    kani::cover!(
        generation == LAST_GENERATION - 1,
        "the last generation a successor reaches"
    );
}

#[kani::proof]
fn every_key_round_trips_and_retires_at_its_last_generation() {
    let index: u32 = kani::any();
    let generation: u32 = kani::any();
    kani::assume(generation <= LAST_GENERATION);
    cover_key_endpoints(index, generation);

    let key = Key { index, generation };
    let bits = key.bits();
    assert_eq!(
        bits,
        u64::from(index) | (u64::from(generation) << GENERATION_SHIFT)
    );
    assert_eq!(bits >> TAG_SHIFT, 0, "a key never carries the inline tag");
    let decoded = Key::from_bits(bits);
    assert_eq!(decoded.index, index);
    assert_eq!(decoded.generation, generation);

    let Some(next) = key.successor() else {
        assert_eq!(
            generation, LAST_GENERATION,
            "only the last generation retires"
        );
        return;
    };
    assert!(
        generation < LAST_GENERATION,
        "the last generation has no successor"
    );
    assert_eq!(next.index, index);
    assert_eq!(u64::from(next.generation), u64::from(generation) + 1);
    assert_eq!(
        next.bits() >> TAG_SHIFT,
        0,
        "a successor never carries the inline tag"
    );
}

#[kani::proof]
fn every_untagged_word_names_exactly_one_key() {
    let word: u64 = kani::any();
    kani::assume(word >> TAG_SHIFT == 0);
    kani::cover!(word == 0, "the initial key's word");
    kani::cover!(word == (1 << TAG_SHIFT) - 1, "the largest untagged word");

    let key = Key::from_bits(word);
    assert!(
        key.generation <= LAST_GENERATION,
        "an untagged word names a generation a slot can reach"
    );
    assert_eq!(u64::from(key.index), word & u64::from(u32::MAX));
    assert_eq!(u64::from(key.generation), word >> GENERATION_SHIFT);
    assert_eq!(key.bits(), word);
}
