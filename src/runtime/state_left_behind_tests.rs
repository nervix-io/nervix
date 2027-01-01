//! Rows that would end in state a swap leaves behind, at the parts that would confirm them.
//!
//! Layer: test harness.
//! - **Owns.** Tests that a window, the relay in front of a `DETACHED` one, or a WASM processor
//!   sends such a row back to its source from the start of the swap on, and takes rows again once a
//!   swap has failed. Tests that the window or the guest hears for as long that another node sends
//!   what falls due in that state.
//! - **Depends on.** The production swap and guest-state reset, the registry's rule for the units
//!   that confirm such rows, the guest protocol, the swap fault injection and the runtime's test
//!   fixtures.
//! - **Must not know.** Control-plane orchestration, or what a window computes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{path::Path, time::Duration};

use arrow_array::Int64Array;
use arrow_schema::Field as ArrowField;
use nervix_models::{
    OwnershipStateRecoveryOutcome, OwnershipTransition, ScheduledDomain, SchemaFingerprint,
    WasmStateReset, WasmStateResetReason, WasmStateResetScope,
};
use nervix_primitives::time::timeout;
use nervix_wasm::WasmAckTokenSet;

use super::*;
use crate::{
    runtime::{
        test_fixtures::{
            node_worker_stack::on_a_node_worker_stack,
            running_domain::{node_running_on, relay_services, swap_running_domain},
            wasm_generated_pool,
        },
        wasm_processor::wasm_envelope_from_relay_batch,
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for what has to happen. Only a hang takes this long.
const PATIENCE: Duration = Duration::from_secs(120);

/// What reads the relay `incoming` on the same node and keeps what it reads in its state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reader {
    /// It confirms each row as it takes it in.
    Window,
    /// The relay in front of it confirms each row.
    DetachedWindow,
    /// The processor confirms each row as it saves the guest that counted it.
    Guest,
}

impl Reader {
    /// The statement that creates the reader as `counts`. A window waits for far more rows than any
    /// test sends, and the guest answers each row with one for `totals`.
    fn statement(self) -> String {
        let window = |mode: &str| {
            format!(
                "CREATE WINDOW PROCESSOR counts FROM incoming {mode} WIDTH 100 MESSAGES STEP 100 \
                 MESSAGES MAX STATE SIZE 1MiB UNPARAMETRIZED TO totals SET seq = COUNT(input.seq)"
            )
        };
        match self {
            Self::Window => window("ATTACHED"),
            Self::DetachedWindow => window("DETACHED"),
            Self::Guest => "CREATE WASM PROCESSOR counts FROM incoming ATTACHED USING RESOURCE \
                            guest VERSION 1 FILE 'guest.wasm' MAX FUEL 1000000 MAX MEMORY 16MiB \
                            MAX TABLE ELEMENTS 4096 UNPARAMETRIZED TO totals SET seq = seq"
                .to_string(),
        }
    }

    fn node(self) -> NodeRef {
        let kind = match self {
            Self::Window | Self::DetachedWindow => ModelKind::WindowProcessor,
            Self::Guest => ModelKind::WasmProcessor,
        };
        NodeRef::new(kind, named::<ModelName>("counts"))
    }

    /// Why a row goes back to its source.
    fn refusal(self) -> &'static str {
        match self {
            Self::Window | Self::DetachedWindow => "another node has gone on from an earlier copy",
            Self::Guest => "this node no longer holds the lifetime or ownership of",
        }
    }
}

/// What another node takes over in a forced recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TakenOver {
    TheReader,
    TheReaderAndItsRelay,
}

impl TakenOver {
    fn names(self) -> &'static [&'static str] {
        match self {
            Self::TheReader => &["counts"],
            Self::TheReaderAndItsRelay => &["counts", "incoming"],
        }
    }
}

fn cluster_node(name: &str) -> ClusterNodeName {
    named(name)
}

/// `reader` with its relays. The units named in `taken_over` run on node-2, which went on from an
/// earlier copy of their state, and every other one runs on node-1.
fn schedule(domain: &DomainName, reader: Reader, taken_over: &[&str]) -> ScheduledDomain {
    // The schema comes before the relays, and no node owns it.
    let mut nodes = test_event_relays(&["incoming", "totals"]);
    let mut placed = nodes.split_off(1);
    placed.extend(scheduled_statements(&[&reader.statement()]));
    let (first_owner, next_owner) = (cluster_node("node-1"), cluster_node("node-2"));
    for node in placed {
        if !taken_over.contains(&node.identity().identifier.as_str()) {
            nodes.push(node.placed_on(Some(first_owner.clone()), vec![first_owner.clone()]));
            continue;
        }
        let mut node = node.placed_on(Some(next_owner.clone()), vec![next_owner.clone()]);
        for unit in node.placement.units.values_mut() {
            unit.ownership_transition = Some(OwnershipTransition {
                id: "taken-from-a-live-node".into(),
                source: first_owner.clone(),
                destination: next_owner.clone(),
                state_recovery: OwnershipStateRecoveryOutcome::Unverified,
                resets: Vec::new(),
            });
        }
        nodes.push(node);
    }
    ScheduledDomain::new(domain.clone(), nodes, Vec::new())
}

/// The module of the guest `counts`, which saves how many rows it has counted, and answers each of
/// them with a row for `totals` and the confirmation of the row it read.
///
/// Both messages are encoded here, once with the same token. Every message about one row holds its
/// token at the same place, so the guest copies it from there in what it reads to there in the
/// answer.
async fn counting_guest() -> String {
    /// A token that nothing else in either message looks like.
    const TOKEN: u64 = 0x5EED_CAFE_F00D_BEEF;
    /// Where the guest keeps the answer in its memory.
    const ANSWER: usize = 1_024;

    let place_of_token = |message: &[u8]| {
        message
            .windows(TOKEN.to_le_bytes().len())
            .position(|bytes| bytes == TOKEN.to_le_bytes())
            .assured("the message holds the token of its one row")
    };
    let row = RelayRecordBatch::single(
        test_schema(&[("seq", ParseAsType::I64)]),
        None,
        test_runtime_row([("seq".to_string(), RuntimeValue::I64(0))]),
        AckSet::empty(),
    )
    .assured("the row matches its schema");
    let mut next_token = TOKEN;
    let read = wasm_envelope_from_relay_batch(
        &Executor::default(),
        &SharedRemoteAckTiming::default(),
        &row,
        &mut next_token,
    )
    .await
    .assured("one row becomes a message to a guest");
    let read = read.envelope.encode().assured("the message encodes");
    let answer = WasmEnvelope::output(
        wasm_generated_pool(
            vec![ArrowField::new("seq", ArrowDataType::Int64, false)],
            vec![StdArc::new(Int64Array::from(vec![1]))],
        ),
        vec![WasmRoutedOutput::new(
            "totals",
            vec![WasmOutputColumnRef::Generated { column_index: 0 }],
            WasmAckSidecar {
                rows: vec![WasmOutputRow::default()],
                acked: vec![WasmAckTokenSet {
                    tokens: vec![WasmAckToken(TOKEN)],
                }],
                ..WasmAckSidecar::default()
            },
        )],
    )
    .encode()
    .assured("the answer encodes");
    let (read_token, answer_token) = (place_of_token(&read), place_of_token(&answer));
    let answer_length = answer.len();
    let answer: String = answer.iter().map(|byte| format!("\\{byte:02x}")).collect();
    format!(
        r#"
        (module
            (memory (export "memory") 4)
            (global $rows (mut i64) (i64.const 0))
            (global $answered (mut i32) (i32.const 0))
            (global $offered (mut i32) (i32.const 0))
            (data (i32.const {ANSWER}) "{answer}")
            (func (export "nervix_buffer_ptr") (result i32) global.get $offered)
            (func (export "nervix_alloc") (param i32) (result i32) i32.const 65536)
            (func (export "nervix_init") (param i32 i32) (result i32) i32.const 0)
            (func (export "nervix_current_domain_time_nanos") (result i64) i64.const 0)
            (func (export "nervix_process_batch") (param $read i32) (param i32) (result i32)
                (i64.store offset={answer_token}
                    (i32.const {ANSWER})
                    (i64.load offset={read_token} (local.get $read)))
                (global.set $rows (i64.add (global.get $rows) (i64.const 1)))
                (global.set $answered (i32.const {answer_length}))
                (i32.const 0))
            (func (export "nervix_on_timeout") (param i64) (result i32) i32.const 0)
            (func (export "nervix_flush") (result i32) i32.const 0)
            (func (export "nervix_read_emit") (result i32)
                (global.set $offered (i32.const {ANSWER}))
                (global.get $answered)
                (global.set $answered (i32.const 0)))
            (func (export "nervix_dump_state") (result i32)
                (global.set $offered (i32.const 0))
                (i64.store (i32.const 0) (global.get $rows))
                (i32.const 8))
            (func (export "nervix_load_state") (param $saved i32) (param i32) (result i32)
                (global.set $rows (i64.load (local.get $saved)))
                (i32.const 0))
            (func (export "nervix_reset_state") (result i32)
                (global.set $rows (i64.const 0))
                (i32.const 0))
            (func (export "nervix_state_tables") (result i32) i32.const 0)
            (func (export "nervix_scan_state_table") (param i32 i32) (result i32) i32.const -5)
            (func (export "nervix_delete_state_rows") (param i32 i32) (result i32) i32.const -5)
            (func (export "nervix_update_state_rows") (param i32 i32) (result i32) i32.const -5)
            (func (export "nervix_global_error_ptr") (result i32) i32.const 0)
            (func (export "nervix_global_error_len") (result i32) i32.const 0)
            (func (export "nervix_clear_global_error") (result i32) i32.const 0)
        )
        "#
    )
}

/// A store under `root` that holds version 1 of the resource `guest` of `domain`.
async fn store_with_the_guest(root: &Path, domain: &DomainName) -> ResourceStore {
    let store = ResourceStore::open(root, Executor::default()).assured("the store opens");
    let content = store.content_root(&ResourceId::new(domain.clone(), named("guest"), 1));
    std::fs::create_dir_all(&content).assured("the version's directory is created");
    std::fs::write(content.join("guest.wasm"), counting_guest().await)
        .assured("the version's module is written");
    store
}

/// A reader and its relays running on node-1.
struct RunningReader {
    runtime: Runtime,
    domain: DomainName,
    reader: Reader,
    _directory: tempfile::TempDir,
}

impl RunningReader {
    async fn start(reader: Reader) -> Self {
        let domain = domain("default");
        let directory = tempfile::tempdir().assured("the store's directory is created");
        let runtime = Runtime::default();
        let store = store_with_the_guest(directory.path(), &domain).await;
        runtime.attach_resource_store(StdArc::new(store));
        let scheduled = schedule(&domain, reader, &[]);
        let runtime = node_running_on(runtime, "node-1", &domain, scheduled).await;
        Self {
            runtime,
            domain,
            reader,
            _directory: directory,
        }
    }

    /// Hands the row `seq` to the owner of `incoming`, and answers with what its source waits for.
    async fn send(&self, seq: i64) -> AckCompletion {
        let schema = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the test domain keeps its execution installed")
            .relay_schemas
            .get(&named::<RelayName>("incoming"))
            .assured("the fixture declares the relay")
            .clone();
        let (source, answer) = AckSet::root();
        let batch = RelayRecordBatch::single(
            schema,
            None,
            test_runtime_row([("seq".to_string(), RuntimeValue::I64(seq))]),
            source.clone(),
        )
        .assured("the row matches the schema of the relay");
        let services = relay_services(&self.runtime, &self.domain, "incoming");
        let taken = self
            .runtime
            .ingest_stream_boundary_message(&self.domain, &named("incoming"), &services, &batch)
            .await;
        assert!(
            taken.is_ok(),
            "the owner of a running relay takes every row"
        );
        source.ack_success();
        answer
    }

    /// Whether the row `seq` is confirmed, and not sent back to its source.
    async fn confirms(&self, seq: i64) -> bool {
        let answer = self.send(seq).await;
        self.is_confirmed(answer).await
    }

    async fn is_confirmed(&self, answer: AckCompletion) -> bool {
        let answer = timeout(PATIENCE, answer.wait())
            .await
            .expect("each row is answered once its reader has taken it in");
        match answer {
            AckOutcome::Ack => true,
            AckOutcome::NoAck(reason) => {
                assert!(
                    reason.contains(self.reader.refusal()),
                    "nothing else refuses the row: {reason}"
                );
                false
            }
            AckOutcome::Stopped => {
                panic!("the domain stays running while state-left-behind checks refuse a row")
            }
        }
    }

    /// How many batches the reader has put into `totals`.
    fn results(&self) -> u64 {
        relay_services(&self.runtime, &self.domain, "totals")
            .fanout
            .transit()
            .admissions()
    }

    /// Tells the parts here that node-2 has gone on from an earlier copy of the reader's state.
    fn tell_of_the_state_left_behind(&self) -> ToldOfStateLeftBehind {
        self.tell_of_the_change_to(schedule(
            &self.domain,
            self.reader,
            TakenOver::TheReader.names(),
        ))
    }

    /// Tells the parts here what the change to `desired`, which gives the reader to node-2, leaves
    /// behind.
    fn tell_of_the_change_to(&self, desired: ScheduledDomain) -> ToldOfStateLeftBehind {
        let state = StateLeftBehind::between(
            &schedule(&self.domain, self.reader, &[]),
            &desired,
            &[self.unit()],
        );
        let revision = ExecutionRevision::from_scheduled(&desired)
            .assured("the fixture schedules a complete revision");
        self.runtime
            .tell_of_state_left_behind(&self.domain, &revision, &state)
    }

    fn unit(&self) -> NodeUnitRef {
        NodeUnitRef::new(self.reader.node(), Unit::SINGLE)
    }

    /// What the reader knows of who goes on from its state.
    fn course(&self) -> UnitCourse {
        self.runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the test domain keeps its execution installed")
            .node_tasks
            .get(&self.unit())
            .assured("node-1 runs the reader until a swap ends it")
            .current_course()
    }

    /// Applies the change with which the cluster has taken `taken_over` from this node.
    async fn give_up(&self, taken_over: TakenOver) -> error_stack::Result<(), RuntimeError> {
        let installed = schedule(&self.domain, self.reader, &[]);
        let desired = schedule(&self.domain, self.reader, taken_over.names());
        let swapped = swap_running_domain(&self.runtime, &self.domain, &installed, &desired);
        timeout(PATIENCE, swapped)
            .await
            .expect("a swap never waits for what it holds back itself")
    }

    /// Starts the guest again without what it has saved, as an operator's reset does with the two
    /// schedules it commits.
    async fn reset(&self) {
        let revision = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the test domain keeps its execution installed")
            .revision
            .clone();
        let publishing = WasmStateReset::publishing(
            CommandExecutionReference::parse("reset-counts")
                .assured("the reference is an identifier-shaped literal"),
            WasmStateResetScope::Unparametrized,
            WasmStateResetReason::Guest,
            nervix_models::WasmStateGeneration::FIRST,
        );
        let mut ready = publishing.clone();
        ready.mark_ready();
        for reset in [publishing, ready] {
            let update = DynamicExecutionUpdate::WasmStateReset {
                processor: named("counts"),
                reset,
            };
            timeout(
                PATIENCE,
                self.runtime
                    .apply_dynamic_model_updates(&self.domain, &revision, &[update]),
            )
            .await
            .expect("a running guest answers each step of its reset")
            .expect("a running guest is reset");
        }
    }
}

#[rstest::rstest]
fn rows_are_sent_back_while_the_state_they_end_in_is_left_behind(
    #[values(Reader::Window, Reader::DetachedWindow, Reader::Guest)] reader: Reader,
) {
    on_a_node_worker_stack(async move {
        let counts = RunningReader::start(reader).await;
        assert!(counts.confirms(1).await);
        let told = counts.tell_of_the_state_left_behind();
        assert!(!counts.confirms(2).await);
        drop(told);
        assert!(counts.confirms(3).await);
    });
}

/// Node-2 sends what falls due in the copy it went on from. The swap ends the reader here only once
/// it has come to it, so the reader hears of that before, and it hears as well that a swap has
/// failed.
#[rstest::rstest]
fn a_reader_hears_who_sends_what_falls_due_in_its_state(
    #[values(Reader::Window, Reader::DetachedWindow, Reader::Guest)] reader: Reader,
) {
    on_a_node_worker_stack(async move {
        let counts = RunningReader::start(reader).await;
        assert_eq!(counts.course(), UnitCourse::RunsOn);
        let told = counts.tell_of_the_state_left_behind();
        assert_eq!(counts.course(), UnitCourse::HandedOver);
        drop(told);
        assert_eq!(counts.course(), UnitCourse::RunsOn);
    });
}

/// The same change gives the reader's state another identity, so node-2 has no copy it could use.
#[test]
fn a_reader_whose_state_ends_with_the_change_sends_what_falls_due_itself() {
    on_a_node_worker_stack(async {
        let counts = RunningReader::start(Reader::Window).await;
        let mut desired = schedule(&counts.domain, counts.reader, TakenOver::TheReader.names());
        desired
            .schedule
            .nodes
            .get_mut(&counts.reader.node())
            .assured("the schedule has the reader")
            .schema_fingerprint = SchemaFingerprint::from_digest([8; 32]);
        let _told = counts.tell_of_the_change_to(desired);
        assert_eq!(counts.course(), UnitCourse::RunsOn);
    });
}

/// Some sources never send a row again. What a guest has made of such a row goes on all the same.
#[test]
fn a_guest_passes_on_what_it_made_of_a_row_that_goes_back() {
    on_a_node_worker_stack(async {
        let guest = RunningReader::start(Reader::Guest).await;
        assert!(guest.confirms(1).await);
        assert_eq!(guest.results(), 1);
        let _told = guest.tell_of_the_state_left_behind();
        assert!(!guest.confirms(2).await);
        assert_eq!(guest.results(), 2);
    });
}

/// A reset ends the guest and starts it again, and the new one has to hear of the change as well.
#[test]
fn a_guest_that_was_reset_sends_rows_back_too() {
    on_a_node_worker_stack(async {
        let guest = RunningReader::start(Reader::Guest).await;
        assert!(guest.confirms(1).await);
        guest.reset().await;
        assert!(guest.confirms(2).await);
        let _told = guest.tell_of_the_state_left_behind();
        assert!(!guest.confirms(3).await);
    });
}

/// Node-2 took over while node-1 could not be reached. As node-1 hears of it, a row is still in the
/// relay in front of the reader. For attached readers, it goes on to the reader whose state nobody
/// continues, so its source has to send it again. For a detached reader, the relay already
/// confirmed the row upon entry before the swap began, while rows arriving once the swap starts
/// are refused (covered by `rows_are_sent_back_while_the_state_they_end_in_is_left_behind`).
#[rstest::rstest]
fn a_row_on_its_way_into_state_left_behind_goes_back_to_its_source(
    #[values(Reader::Window, Reader::DetachedWindow, Reader::Guest)] reader: Reader,
) {
    on_a_node_worker_stack(async move {
        let counts = RunningReader::start(reader).await;
        assert!(counts.confirms(1).await);
        let on_its_way = counts.send(2).await;
        let usage = relay_services(&counts.runtime, &counts.domain, "incoming")
            .bind_part(&None, None)
            .assured("an unparametrized relay has its one part")
            .part()
            .usage();
        assert!(
            usage.taken >= 1,
            "the row is still in the relay as the swap begins: {usage:?}"
        );
        counts
            .give_up(TakenOver::TheReaderAndItsRelay)
            .await
            .expect("nothing fails the swap");
        if reader == Reader::DetachedWindow {
            assert!(counts.is_confirmed(on_its_way).await);
        } else {
            assert!(!counts.is_confirmed(on_its_way).await);
        }
    });
}

/// The domain runs on here until the next try, and confirms rows meanwhile as it did before.
#[rstest::rstest]
fn a_swap_that_fails_has_the_parts_here_take_rows_again(
    #[values(Reader::Window, Reader::DetachedWindow, Reader::Guest)] reader: Reader,
    #[values(TakenOver::TheReader, TakenOver::TheReaderAndItsRelay)] taken_over: TakenOver,
) {
    on_a_node_worker_stack(async move {
        let counts = RunningReader::start(reader).await;
        let faults = &counts.runtime.inner.fault_injection;
        let local_node = cluster_node("node-1");
        faults.fail_entity_swaps_while_replacing_on(&local_node, &counts.domain, reader.node());
        let error = counts
            .give_up(taken_over)
            .await
            .expect_err("the armed reader fails the swap");
        assert!(
            format!("{error:#}").ends_with("injected entity-level schedule apply failure"),
            "nothing else fails the swap: {error:#}"
        );
        faults.clear_entity_swap_failures_on(&local_node, &counts.domain);
        assert!(counts.confirms(1).await);
    });
}
