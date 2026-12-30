//! The stored record of a WASM guest-state save.
//!
//! Layer: test harness.
//! - **Owns.** Bounded saves of every lifetime and guest length, sealed in place and opened again,
//!   and arbitrary bytes read as a stored save.
//! - **Depends on.** The production save record and branch lifetimes.
//! - **Must not know.** Guest execution, storage or replication.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_branches::BranchLifetime;

use super::wasm_guest_save::{GuestSaveError, SealedGuestSave};

/// The lifetime and guest bytes `bytes` describe: no lifetime, the first, the last, or any between,
/// and the rest of the input as the guest's bytes.
fn save_of(bytes: &[u8]) -> (BranchLifetime, Vec<u8>) {
    let (selector, rest) = match bytes.split_first() {
        Some((selector, rest)) => (*selector, rest),
        None => (0, bytes),
    };
    let (number, guest) = match rest.split_first_chunk::<8>() {
        Some((number, guest)) => (u64::from_le_bytes(*number), guest),
        None => (0, rest),
    };
    let incarnation = match selector % 4 {
        0 => None,
        1 => Some(1),
        2 => Some(u64::MAX),
        _ => Some(number.max(1)),
    };
    (BranchLifetime::new(incarnation), guest.to_vec())
}

#[test]
fn bolero_guest_saves_seal_in_place_and_open_with_their_lifetime_and_bytes() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(4096)
        .for_each(|bytes| {
            let (lifetime, guest) = save_of(bytes);
            let mut buffer = Vec::with_capacity(guest.len() + SealedGuestSave::SEAL_CAPACITY);
            buffer.extend_from_slice(&guest);
            let start = buffer.as_ptr();
            let sealed = SealedGuestSave::seal(buffer, lifetime).assured("a bounded save seals");
            assert_eq!(sealed.as_ptr(), start, "sealing moved the guest's bytes");
            let opened = SealedGuestSave::open(&sealed).assured("a sealed save opens");
            assert_eq!(opened.lifetime, lifetime);
            assert_eq!(opened.guest, guest.as_slice());
            if !guest.is_empty() {
                assert_eq!(
                    sealed,
                    SealedGuestSave::new(lifetime, guest.clone()).encode()
                );
            }
        });
}

#[test]
fn bolero_malformed_guest_saves_fail_typed_or_open_to_a_save_that_seals_alike() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(4096)
        .for_each(|bytes| {
            // Stored bytes are read from an allocation, so the record is decoded from an aligned
            // copy rather than from wherever the fuzzer's input happens to start.
            let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
            aligned.extend_from_slice(bytes);
            match SealedGuestSave::open(&aligned) {
                Ok(opened) => {
                    let mut buffer =
                        Vec::with_capacity(opened.guest.len() + SealedGuestSave::SEAL_CAPACITY);
                    buffer.extend_from_slice(opened.guest);
                    let sealed = SealedGuestSave::seal(buffer, opened.lifetime)
                        .assured("an opened save seals");
                    let reopened = SealedGuestSave::open(&sealed).assured("a sealed save opens");
                    assert_eq!(reopened.lifetime, opened.lifetime);
                    assert_eq!(reopened.guest, opened.guest);
                }
                Err(error) => assert!(matches!(error.current_context(), GuestSaveError::Decode)),
            }
        });
}
