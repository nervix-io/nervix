//! The WASM state page replies a scenario made too large for their request class, so a public read
//! meets the owner's fitting of its page to one reply.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The WASM processors whose owner page replies a scenario made overflow, and which of
//!   their replies overflow.
//! - **Depends on.** Vocabulary identities and the entries of a WASM state page.
//! - **Must not know.** The reply's archived layout, the request class's payload limit or how an
//!   owner fits its page to a reply.

#![cfg_attr(
    nervix_lint,
    nervix::context(outside, reason = "owns test WASM state page reply overflows")
)]

use nervix_models::{DomainName, DomainNodeRef, ModelKind, ModelName};

use super::FaultInjection;

/// Which owner page replies of a WASM processor a scenario made too large for their request class,
/// as replies whose entries pad beyond the payload limit inside one reply would be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WasmStatePageFault {
    /// Every reply that holds more than one branch entry, so an owner keeps only the first entry of
    /// each page and reports that more remain.
    BeyondOneEntry,
    /// Every reply that holds an entry its guest described, so a page reduced to its first entry
    /// carries that entry's description failure instead.
    DescribedEntry,
    /// Every reply, so the owner refuses the read as too large.
    EveryReply,
    /// Keep the next branch pending after the first completed record was written.
    HoldAfterFirstEntry,
}

impl FaultInjection {
    /// Arms a fault on every owner of a WASM processor's state inspection.
    pub fn set_wasm_state_page_fault(&self, processor: DomainNodeRef, fault: WasmStatePageFault) {
        self.inner.wasm_state_page_faults.insert(processor, fault);
    }

    /// The overflow a scenario armed for the processor's streamed reply records.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a scenario-owned overflow is read each time an owner checks whether its \
                      WASM state page reply fits",
            key = "one test processor",
            bound = "one keyed read; its guard ends before the page is judged"
        )
    )]
    pub(crate) fn wasm_state_page_fault(
        &self,
        domain: &DomainName,
        processor: &ModelName,
    ) -> Option<WasmStatePageFault> {
        let processor =
            DomainNodeRef::node_in(domain.clone(), ModelKind::WasmProcessor, processor.clone());
        self.inner
            .wasm_state_page_faults
            .get(&processor)
            .map(|overflow| *overflow.value())
    }
}
