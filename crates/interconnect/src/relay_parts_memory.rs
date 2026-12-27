//! How much of a node's relay memory the batches it sends to other nodes in parts hold.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The count of those bytes, and the holds that add to it and take back what they added.
//! - **Depends on.** Nothing but the count's atomic.
//! - **Must not know.** The reservations the bytes belong to, which part or batch a hold stands for,
//!   the grants its reader decides about, relays or branches.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every part of a relay batch counts what it holds, and every relay grant reads it"
    )
)]

use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

/// How much of its relay memory a node holds for the batches it sends to other nodes in parts: the
/// records of the rows that went, until those rows are answered, and what a part on its way holds
/// beside them.
///
/// Those rows are answered only once they are through, and their way can lead back to this node. So
/// a delivery another node asks room for can carry the very rows this memory waits for, and it must
/// never wait for the memory to come back. The transport reads the count to ask for such a delivery
/// in a size that fits beside it.
///
/// The count is on its own: it orders nothing, and a reader sees it as it stood at some moment. A
/// delivery that was judged by an earlier count is judged again when its sender asks again.
#[derive(Clone, Debug, Default)]
pub struct RelayPartsMemory {
    held_bytes: Arc<AtomicU64>,
}

impl RelayPartsMemory {
    /// Counts `bytes` of the relay memory as held for a batch that goes in parts, until the hold is
    /// dropped.
    pub fn hold(&self, bytes: u64) -> RelayPartsHold {
        self.held_bytes.fetch_add(bytes, Ordering::Relaxed);
        RelayPartsHold {
            memory: self.clone(),
            bytes,
        }
    }

    /// What all holds count now.
    pub fn held_bytes(&self) -> u64 {
        self.held_bytes.load(Ordering::Relaxed)
    }
}

/// Bytes of a node's relay memory that count as held for a batch in parts for as long as this lives.
#[derive(Debug)]
pub struct RelayPartsHold {
    memory: RelayPartsMemory,
    bytes: u64,
}

impl Drop for RelayPartsHold {
    /// Takes back what this hold added, so the count never passes zero.
    fn drop(&mut self) {
        self.memory
            .held_bytes
            .fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_count_is_what_its_holds_have_not_given_back() {
        let memory = RelayPartsMemory::default();
        assert_eq!(memory.held_bytes(), 0);
        let records = memory.hold(700);
        let on_its_way = memory.clone().hold(300);
        assert_eq!(memory.held_bytes(), 1000);
        drop(on_its_way);
        assert_eq!(memory.held_bytes(), 700);
        drop(records);
        assert_eq!(memory.held_bytes(), 0);
    }
}
