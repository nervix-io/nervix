//! The stored form of one WASM processor branch's guest-state save.
//!
//! Layer: data plane.
//! - **Owns.** The record a guest-state save is written, replicated, transferred and archived as:
//!   the lifetime of the branch that saved it and the bytes its guest returned. It seals a guest's
//!   bytes into that record where they already lie, and opens a stored record again.
//! - **Depends on.** rkyv and the branch lifetimes of `nervix-branches`.
//! - **Must not know.** Where a save is stored or sent, guest execution, or what a lifetime decides.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::{Report, ResultExt as _};
#[cfg(test)]
use meticulous::ResultExt as _;
use nervix_branches::BranchLifetime;
use rkyv::{
    Archive, Place, Serialize as RkyvSerialize,
    rancor::Fallible,
    vec::{ArchivedVec, VecResolver},
};

/// One guest-state save as it is stored: the lifetime of the branch that saved it, and what its
/// guest returned. A branch continues only from a save its own lifetime made, so a save of an ended
/// lifetime that a stale copy still holds is never restored as a later lifetime's.
///
/// Unparametrized work names no lifetime.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, rkyv::Deserialize)]
pub(super) struct SealedGuestSave {
    lifetime: Option<u64>,
    guest: Vec<u8>,
}

/// A failure to read a stored guest-state save.
#[derive(Debug, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "opening a stored save is a pure decoding refusal of bytes that are not a save"
    )
)]
pub(super) enum GuestSaveError {
    #[error("the stored WASM guest-state save is not a valid save record")]
    Decode,
    #[error("failed to seal a WASM guest-state save")]
    Seal,
}

/// A stored save, read in place.
#[derive(Debug, Clone, Copy)]
pub(super) struct OpenedGuestSave<'a> {
    pub(super) lifetime: BranchLifetime,
    pub(super) guest: &'a [u8],
}

/// The guest's bytes of a save, already at the start of the buffer being sealed. They are archived
/// in place: sealing writes only the record's root after them.
struct GuestBytesInPlace {
    len: usize,
}

impl Archive for GuestBytesInPlace {
    type Archived = ArchivedVec<u8>;
    type Resolver = VecResolver;

    fn resolve(&self, resolver: Self::Resolver, out: Place<Self::Archived>) {
        ArchivedVec::resolve_from_len(self.len, resolver, out);
    }
}

impl<S: Fallible + ?Sized> RkyvSerialize<S> for GuestBytesInPlace {
    fn serialize(&self, _serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        // The bytes are the buffer's first `len` bytes, written before the serializer started.
        Ok(VecResolver::from_pos(0))
    }
}

/// The root of a [`SealedGuestSave`] over guest bytes already in the buffer, archived exactly as a
/// [`SealedGuestSave`] is, so a sealed save opens like any other.
#[derive(Archive, RkyvSerialize)]
#[rkyv(as = ArchivedSealedGuestSave)]
struct GuestSaveRoot {
    lifetime: Option<u64>,
    guest: GuestBytesInPlace,
}

impl SealedGuestSave {
    /// The spare capacity a guest's saved bytes need after them, so that sealing them grows the
    /// buffer without moving it: the record's root and the padding that aligns it.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the persisted record's root is exactly one archived SealedGuestSave, \
                      aligned after the guest's bytes"
        )
    )]
    pub(super) const SEAL_CAPACITY: usize = std::mem::size_of::<ArchivedSealedGuestSave>()
        + std::mem::align_of::<ArchivedSealedGuestSave>();

    /// Seal `guest`, the bytes a guest of the branch of `lifetime` returned, into a stored save.
    /// The bytes stay where they are: only the record's root is written after them, into the
    /// spare capacity [`Self::SEAL_CAPACITY`] names.
    pub(super) fn seal(
        guest: Vec<u8>,
        lifetime: BranchLifetime,
    ) -> error_stack::Result<Vec<u8>, GuestSaveError> {
        let sealed = GuestSaveRoot {
            lifetime: lifetime.incarnation(),
            guest: GuestBytesInPlace { len: guest.len() },
        };
        rkyv::api::high::to_bytes_in::<_, rkyv::rancor::Error>(&sealed, guest)
            .change_context(GuestSaveError::Seal)
    }

    /// Read the stored save `stored` in place. A stored save is always a buffer of its own, which
    /// the allocator aligns for the record's root; a misaligned buffer is refused like any other
    /// bytes that are not a save.
    pub(super) fn open(stored: &[u8]) -> error_stack::Result<OpenedGuestSave<'_>, GuestSaveError> {
        let archived = rkyv::access::<ArchivedSealedGuestSave, rkyv::rancor::Error>(stored)
            .map_err(|error| Report::new(GuestSaveError::Decode).attach_printable(error))?;
        let lifetime = archived
            .lifetime
            .as_ref()
            .map(|incarnation| incarnation.to_native());
        Ok(OpenedGuestSave {
            lifetime: BranchLifetime::new(lifetime),
            guest: archived.guest.as_slice(),
        })
    }

    /// The save of `guest` by the branch of `lifetime`, as its owned record.
    #[cfg(test)]
    pub(super) fn new(lifetime: BranchLifetime, guest: Vec<u8>) -> Self {
        Self {
            lifetime: lifetime.incarnation(),
            guest,
        }
    }

    /// This save's stored record, encoded by value.
    #[cfg(test)]
    pub(super) fn encode(&self) -> Vec<u8> {
        rkyv::to_bytes::<rkyv::rancor::Error>(self)
            .map(|bytes| bytes.to_vec())
            .assured("an owned save of bounded test bytes encodes")
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    fn guest_bytes(guest: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(guest.len() + SealedGuestSave::SEAL_CAPACITY);
        bytes.extend_from_slice(guest);
        bytes
    }

    #[test]
    fn a_sealed_save_opens_with_its_lifetime_and_guest_bytes() {
        for lifetime in [None, Some(1), Some(u64::MAX)] {
            for guest in [&b""[..], &b"x"[..], &[7_u8; 4099][..]] {
                let sealed =
                    SealedGuestSave::seal(guest_bytes(guest), BranchLifetime::new(lifetime))
                        .expect("a save seals");
                let opened = SealedGuestSave::open(&sealed).expect("a sealed save opens");
                assert_eq!(opened.lifetime, BranchLifetime::new(lifetime));
                assert_eq!(opened.guest, guest);
            }
        }
    }

    #[test]
    fn sealing_writes_the_root_after_the_guest_bytes_without_moving_them() {
        let guest = guest_bytes(&[3_u8; 1024]);
        let start = guest.as_ptr();
        let sealed =
            SealedGuestSave::seal(guest, BranchLifetime::new(Some(4))).expect("a save seals");
        assert_eq!(sealed.as_ptr(), start, "the guest's bytes were not moved");
        assert_eq!(&sealed[..1024], &[3_u8; 1024][..]);
    }

    #[test]
    fn a_sealed_save_is_the_encoding_of_its_owned_record() {
        let lifetime = BranchLifetime::new(Some(9));
        let sealed =
            SealedGuestSave::seal(guest_bytes(b"guest state"), lifetime).expect("a save seals");
        let owned = SealedGuestSave::new(lifetime, b"guest state".to_vec());
        assert_eq!(sealed, owned.encode());
    }

    #[test]
    fn bytes_that_are_not_a_save_are_refused() {
        assert!(SealedGuestSave::open(&[0_u8; 3]).is_err());
    }
}
