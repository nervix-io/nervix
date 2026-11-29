//! A WASM state owner returns completed entries and only the pending part is cut on a refusal.
//!
//! Layer: test harness.
//! - **Owns.** Production-owner tests for the record budgets and the read's cutoff.
//! - **Depends on.** The test service and the WASM inspection vocabulary.
//! - **Must not know.** The session encoding or the interconnect implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::{num::NonZeroU64, time::Duration};

use nervix_models::{
    BranchKeyFingerprint, WasmCheckpointStage, WasmCheckpointState, WasmGuestStateDescription,
    WasmGuestStateRender, WasmGuestStateRenderStage, WasmStateGeneration,
};

use super::*;
use crate::application::test_fixtures::{TestService, build_test_service};

fn domain() -> DomainName {
    DomainName::parse("inspected").assured("a literal domain name follows the name rules")
}

fn processor() -> ModelName {
    ModelName::from(&wasm_processor())
}

fn wasm_processor() -> WasmProcessorName {
    WasmProcessorName::parse("counting_guest")
        .assured("a literal processor name follows the name rules")
}

/// The entry of branch `branch` with a committed checkpoint, and with a failed render whose
/// diagnostic is `diagnostic_bytes` bytes when `diagnostic_bytes` is `Some`, so that the entry takes
/// about that much of a reply.
fn entry(branch: u8, diagnostic_bytes: Option<usize>) -> WasmBranchStateInspection {
    let revision = NonZeroU64::new(1);
    let mut description = None;
    if let Some(bytes) = diagnostic_bytes {
        description = Some(WasmGuestStateDescription {
            generation: WasmStateGeneration::FIRST,
            revision,
            render: WasmGuestStateRender::Failed {
                stage: WasmGuestStateRenderStage::StateDescription,
                diagnostic: "d".repeat(bytes),
            },
        });
    }
    WasmBranchStateInspection {
        branch: Some(BranchKeyFingerprint::new([branch; 32])),
        checkpoint: Some(WasmCheckpointState {
            generation: WasmStateGeneration::FIRST,
            committed_revision: revision,
            latest_revision: revision,
            stage: WasmCheckpointStage::LocallyDurable,
            required_replicas: None,
            confirmed_replicas: None,
        }),
        recovery: None,
        description,
    }
}

fn records(
    service: SessionServiceImpl,
    entries: Vec<WasmBranchStateInspection>,
) -> WasmOwnerRecords {
    let read = service.wasm_description_read_size(&SessionLimits::DEFAULT);
    let archived_bytes = ReadWasmStatePage::entry_room(service.inner.runtime.inspection_executor());
    let budget = || WasmPageRoom {
        sections: read.sections,
        session_bytes: read.bytes,
        archived_bytes,
    };
    WasmOwnerRecords {
        service,
        render_plan: None,
        sources: Vec::new(),
        entries: entries.into_iter(),
        room: budget(),
        whole_read: budget(),
        read,
        deadline: Instant::now() + Duration::from_secs(60),
        more: false,
        ended: false,
        wrote_entry: false,
    }
}

#[nervix_primitives::test]
async fn an_owner_streams_the_prefix_that_fits_its_page() {
    let TestService {
        service,
        registry: _,
        path,
    } = build_test_service(false).await;
    let room = usize::try_from(ReadWasmStatePage::entry_room(
        service.inner.runtime.inspection_executor(),
    ))
    .assured("an encoded entry limit fits usize");
    let share = room / 5 * 2;
    let first = entry(1, Some(share));
    let second = entry(2, Some(share));
    let mut stream = records(
        service,
        vec![first.clone(), second.clone(), entry(3, Some(share))],
    );
    let domain = domain();
    let processor = processor();
    assert_eq!(
        stream.next(&domain, &processor).await,
        Some(WasmStatePageFrame::Branch(first))
    );
    assert_eq!(
        stream.next(&domain, &processor).await,
        Some(WasmStatePageFrame::Branch(second))
    );
    assert_eq!(
        stream.next(&domain, &processor).await,
        Some(WasmStatePageFrame::End { more: true })
    );
    assert_eq!(stream.next(&domain, &processor).await, None);
    std::fs::remove_dir_all(path).expect("remove the throwaway database");
}

#[nervix_primitives::test]
async fn a_cutoff_leaves_an_emitted_entry_and_stops_the_next_one() {
    let TestService {
        service,
        registry: _,
        path,
    } = build_test_service(false).await;
    let first = entry(1, None);
    let mut stream = records(service, vec![first.clone(), entry(2, None)]);
    let domain = domain();
    let processor = processor();
    let emitted = stream.next(&domain, &processor).await;
    stream.deadline = Instant::now();
    assert_eq!(
        stream.next(&domain, &processor).await,
        Some(WasmStatePageFrame::Refused(
            StateInspectionRejection::Deadline
        )),
    );
    assert_eq!(stream.next(&domain, &processor).await, None);
    assert_eq!(emitted, Some(WasmStatePageFrame::Branch(first)));
    std::fs::remove_dir_all(path).expect("remove the throwaway database");
}
