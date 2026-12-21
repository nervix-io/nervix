//! The page coordination every state inspection shares.
//!
//! Layer: test harness.
//! - **Owns.** The memory each page of a read waits for, holding nothing beside work that holds
//!   one class and needs another, and the names appended columns take.
//! - **Depends on.** The coordination's own entry points and the executor's memory classes.
//! - **Must not know.** Sessions, the interconnect or how any kind of state is held.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::time::Duration;

use meticulous::OptionExt as _;
use nervix_execution::{CapacityWaits, Reservation};
use nervix_primitives::time::timeout;

use super::*;
use crate::application::command_result::CommandDisposition;

/// How long a test waits for work that nothing it left held can keep from finishing.
const PROGRESS: Duration = Duration::from_secs(30);

/// What one page of the read under test needs of the class a test names.
const PAGE: u64 = 8192;

/// Takes one page this node serves, which needs `bytes` of `class` beside the least bulk share.
async fn served_page(
    pages: &Executor,
    class: MemoryClass,
    bytes: u64,
) -> Result<(), StateInspectionRejection> {
    let served = within_owner_page_shares(pages, 1, |page| async move {
        page.reserve(class, bytes).await.map(drop)
    })
    .await;
    match served {
        Ok(Ok(())) => Ok(()),
        Ok(Err(refusal)) | Err(refusal) => Err(owner_page_refusal(refusal)),
    }
}

/// A read of two units under test, whose first page needs [`PAGE`] bytes of a class a test names.
#[derive(Clone, Copy)]
struct TwoUnitRead {
    class: MemoryClass,
}

impl TwoUnitRead {
    async fn run(self, executor: &Executor) -> Result<(), StateInspectionRejection> {
        served_page(executor, self.class, PAGE).await?;
        served_page(executor, self.class, 1).await
    }

    /// Starts the read, and returns once it waits for room.
    async fn until_it_waits(self, executor: &Executor) -> WaitingRead {
        let waits = CapacityWaits::new();
        let reporting = executor.reporting_waits_to(&waits);
        let task = nervix_primitives::task::spawn(async move { self.run(&reporting).await });
        timeout(PROGRESS, waits.began())
            .await
            .assured("the read waits for room");
        WaitingRead { task }
    }
}

/// A read that waits for room a test holds.
struct WaitingRead {
    task: nervix_primitives::task::JoinHandle<Result<(), StateInspectionRejection>>,
}

impl WaitingRead {
    /// The answer of the read, which ends once the room it waits for frees.
    async fn finished(self) {
        timeout(PROGRESS, self.task)
            .await
            .assured("the read ends once the room it waits for frees")
            .assured("the read's task joins")
            .assured("the read answers");
    }
}

/// Holds every byte of `class` but `room`.
fn hold_all_but(executor: &Executor, class: MemoryClass, room: u64) -> Reservation {
    let held = executor
        .memory(class)
        .available_bytes()
        .checked_sub(room)
        .assured("the class has more room than the test leaves");
    executor
        .try_reserve(class, held)
        .assured("the test holds the class but the room it leaves")
}

/// Takes the whole bulk class, as work beside the read does, and gives it back.
async fn take_the_whole_bulk_class(executor: &Executor) {
    let bulk = executor.memory(MemoryClass::Bulk).capacity_bytes;
    let whole = timeout(PROGRESS, executor.reserve(MemoryClass::Bulk, bulk))
        .await
        .assured("work beside the read gets the whole bulk class")
        .assured("the executor grants its whole bulk class");
    drop(whole);
}

/// A page that could never fit the state-read class refuses the read at once.
#[nervix_primitives::test]
async fn a_page_the_state_read_class_could_never_hold_refuses_the_read() {
    let executor = Executor::default();
    let beyond = executor
        .memory(MemoryClass::StateRead)
        .capacity_bytes
        .checked_add(1)
        .assured("a class's capacity fits u32");
    let refused = timeout(
        PROGRESS,
        served_page(&executor, MemoryClass::StateRead, beyond),
    )
    .await
    .assured("a share no class could grant is not waited for");
    assert_eq!(refused, Err(StateInspectionRejection::ReplyTooLarge));
    assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
}

/// Each page of a read waits for its own share, holding nothing, so work beside it that needs a
/// whole class is never held up by the read.
#[nervix_primitives::test]
async fn each_page_of_a_read_waits_for_its_own_share_holding_nothing() {
    let executor = Executor::default();
    let held = hold_all_but(&executor, MemoryClass::StateRead, 1);
    let read = TwoUnitRead {
        class: MemoryClass::StateRead,
    };
    let waiting = read.until_it_waits(&executor).await;
    take_the_whole_bulk_class(&executor).await;
    drop(held);
    waiting.finished().await;
    assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
}

#[nervix_primitives::test]
async fn appended_columns_remain_addressable_after_dense_name_collisions() {
    let base = "ingested_at_low_watermark";
    let mut fields = Vec::new();
    for suffix in 0..128 {
        let candidate = format!("{base}{}", "_".repeat(suffix));
        let Ok(name) = FieldName::parse(&candidate) else {
            break;
        };
        fields.push(SchemaField {
            name,
            ty: ParseAsType::I64,
            optional: false,
            sensitive: false,
        });
    }
    assert!(fields.len() > 1);
    let executor = Executor::default();
    let charge = executor
        .try_reserve(MemoryClass::Bulk, 4096)
        .assured("fixture admission");
    executor
        .run(
            nervix_execution::CpuForm::Inline,
            charge,
            move |_charge, cancellation| {
                let appended = distinct_field(
                    &fields,
                    base,
                    ParseAsType::Datetime,
                    false,
                    false,
                    cancellation,
                )
                .assured("a distinct column name fits");
                assert!(fields.iter().all(|field| field.name != appended.name));
                assert_eq!(appended.ty, ParseAsType::Datetime);
                assert!(!appended.optional && !appended.sensitive);
            },
        )
        .await
        .assured("bounded naming job");
}

#[cfg(feature = "shuttle")]
mod shuttle_checks {
    use nervix_model_harness::shuttle::check_random_and_pct;

    use super::*;

    /// A read of two units, beside work that holds the whole state-read class and then needs the
    /// whole bulk class. Each ends, whichever of the two takes room first.
    fn read_beside_a_state_read_holder() {
        shuttle::future::block_on(async {
            let executor = Executor::default();
            let read = TwoUnitRead {
                class: MemoryClass::StateRead,
            };
            let reading = nervix_primitives::task::spawn({
                let executor = executor.clone();
                async move { read.run(&executor).await }
            });
            let holder = nervix_primitives::task::spawn({
                let executor = executor.clone();
                async move {
                    let capacity = |class| executor.memory(class).capacity_bytes;
                    let state_read = executor
                        .reserve(MemoryClass::StateRead, capacity(MemoryClass::StateRead))
                        .await
                        .assured("a class grants a charge of its whole capacity");
                    let bulk = executor
                        .reserve(MemoryClass::Bulk, capacity(MemoryClass::Bulk))
                        .await
                        .assured("a class grants a charge of its whole capacity");
                    drop(bulk);
                    drop(state_read);
                }
            });
            holder
                .await
                .assured("a failing model participant fails the entire execution");
            reading
                .await
                .assured("a failing model participant fails the entire execution")
                .assured("the read answers");
            assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
            assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
        });
    }

    #[test]
    fn shuttle_a_read_and_a_state_read_holder_that_needs_bulk_both_end() {
        check_random_and_pct(read_beside_a_state_read_holder);
    }
}

/// A deduplicator's page whose continuation token is `token_bytes` long: one string field the
/// read's projection carries whole, so the test controls how long that projection is.
fn page_with_token(token_bytes: usize) -> StateInspection {
    let entity = nervix_models::DomainNodeRef::node_in(
        nervix_models::DomainName::parse("payments").assured("the fixture domain name is valid"),
        nervix_models::ModelKind::Deduplicator,
        nervix_models::ModelName::parse("distinct_events")
            .assured("the fixture entity name is valid"),
    );
    StateInspection {
        entity: entity.into(),
        result: StateInspectionResult::Page(nervix_client_wire::StateInspectionPage {
            counts: StateInspectionCounts::default(),
            unit_count: 0,
            units: Vec::new(),
            continuation: Some("c".repeat(token_bytes)),
            wasm_binding: None,
        }),
    }
}

/// The smallest limits a session can have, whose message bound is one kilobyte.
const SMALL: SessionLimits = SessionLimits::OPENING;

/// A read whose projection does not fit the session's string limit is answered with the typed
/// refusal `reply_too_large`, in the format it asked for, instead of carrying a message the reply
/// could not encode; the projection is never built past the limit.
#[test]
fn a_projection_past_the_session_limit_answers_reply_too_large_in_its_format() {
    for format in [InspectionFormat::Text, InspectionFormat::Json] {
        let state = page_with_token(SMALL.string_bytes());
        let answered = rendered_inspection(state.clone(), format, &SMALL);
        assert_eq!(
            answered.disposition,
            CommandDisposition::Failed,
            "{format:?}"
        );
        let rendered = answered.state.assured("a read carries its envelope");
        let refused = StateInspection {
            entity: state.entity.clone(),
            result: StateInspectionResult::Rejected(StateInspectionRejection::ReplyTooLarge.into()),
        };
        assert_eq!(rendered.inspection, refused, "{format:?}");
        assert_eq!(rendered.format, format);
        let expected = match format {
            InspectionFormat::Json => refused.to_json(),
            InspectionFormat::Text => refused.display_text().assured("a refusal renders"),
        };
        assert_eq!(answered.message, expected, "{format:?}");
        assert!(answered.message.len() <= SMALL.string_bytes());
    }
}

/// A read whose projection fits the session's string limit keeps its page and carries exactly the
/// projection an unbounded rendering writes.
#[test]
fn a_projection_within_the_session_limit_carries_the_whole_page() {
    for format in [InspectionFormat::Text, InspectionFormat::Json] {
        let state = page_with_token(16);
        let answered = rendered_inspection(state.clone(), format, &SMALL);
        let expected = match format {
            InspectionFormat::Json => state.to_json(),
            InspectionFormat::Text => state.display_text().assured("the page renders"),
        };
        assert_eq!(answered.message, expected, "{format:?}");
        assert!(
            matches!(answered.disposition, CommandDisposition::Completed { .. }),
            "{format:?}"
        );
        let rendered = answered.state.assured("a read carries its envelope");
        assert_eq!(rendered.inspection, state);
    }
}
