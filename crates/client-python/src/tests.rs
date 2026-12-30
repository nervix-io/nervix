//! The package at its binding boundary, with CPython embedded in the test process: blocking waits
//! that release the GIL and are cancelled from another Python thread, objects whose lifetime is
//! Python's, the exception every failure kind raises, and the Arrow PyCapsule exchange.
//!
//! Endpoint tests run Python in steps against an in-process session server: a Python thread
//! waits in the package with the GIL released while the test answers the request it sent.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

#[path = "cluster_status_tests.rs"]
mod cluster_status;
#[path = "command_report_tests.rs"]
mod command_reports;
#[path = "domain_memory_tests.rs"]
mod domain_memory;
#[path = "inspection_tests.rs"]
mod inspection;
#[path = "memory_warnings_tests.rs"]
mod memory_warnings;
mod server;
#[path = "state_change_tests.rs"]
mod state_change;

use std::{
    ffi::CStr,
    num::{NonZeroU32, NonZeroU64},
};

use bytes::Bytes;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::{
    AckWindow, ClientAttachmentId, ClientEndpointContract, ClientProducerAdmission,
    ClientProducerDescription, ClientProducerGrant, ClientProducerPolicy, DomainName, EmitterName,
    IngestorName, RowSchema, SchemaField, SubscriptionEvent, SubscriptionHandle,
    SubscriptionRowsEvent, Timestamp,
    wire::{
        ClientRequest, CloseEmitterOutcome, CloseIngestorDisposition, CloseIngestorOutcome,
        EmitterBatchReceived, EmitterCloseDisposition, EmitterOpened, OpenEmitterDisposition,
        OpenEmitterOutcome, OpenIngestorDisposition, OpenIngestorOutcome, ProducerOpened,
        ReadEmitterBatchOutcome, ReadEmitterDisposition, ReplyBody, ServerEvent, ServerMessage,
        SessionLimits, SubmissionOutcome, SubmissionRowsPart, SubscriptionRowsEncoder,
    },
};
use nervix_client_host as host;
use nervix_models::{
    ClientConsumerLimits, ClientProcessingFailure, ClientRowOutcome, ClientRowResult,
    ClientSubmissionOutcome, ParseAsType, RelayName,
};
use nervix_primitives::sync::Arc;
use pyo3::{prelude::*, types::PyDict};
use uuid::Uuid;

use self::server::TestServer;

/// Python globals a test keeps across the steps it runs, with the package imported as `nx`.
struct Script {
    globals: Py<PyDict>,
}

impl Script {
    fn new() -> Self {
        Python::initialize();
        Python::attach(|py| {
            let globals = globals(py).assured("the package imports into fresh globals");
            Self {
                globals: globals.unbind(),
            }
        })
    }

    /// Sets the global `name` to what `value` makes.
    fn set(&self, name: &str, value: impl for<'py> FnOnce(Python<'py>) -> PyResult<Py<PyAny>>) {
        Python::attach(|py| {
            let globals = self.globals.bind(py);
            let set = value(py).and_then(|value| globals.set_item(name, value));
            if let Err(error) = set {
                error.print(py);
                panic!("setting {name} raised {error}");
            }
        });
    }

    /// Runs one step of the script, failing the test with Python's traceback when it raises. The
    /// GIL is released when the step returns, so the threads it started run on.
    fn run(&self, code: &CStr) {
        Python::attach(|py| {
            let globals = self.globals.bind(py);
            if let Err(error) = py.run(code, Some(globals), None) {
                error.print(py);
                panic!("the Python code raised {error}");
            }
        });
    }
}

/// Runs `code` with the package imported as `nx`, failing the test with Python's traceback when it
/// raises.
fn run(code: &CStr) {
    run_with(code, |_, _| Ok(()));
}

/// Runs `code` with the package imported as `nx` and the globals `prepare` sets.
fn run_with(code: &CStr, prepare: impl FnOnce(Python<'_>, &Bound<'_, PyDict>) -> PyResult<()>) {
    Python::initialize();
    Python::attach(|py| {
        let outcome = globals(py).and_then(|globals| {
            prepare(py, &globals)?;
            py.run(code, Some(&globals), None)
        });
        if let Err(error) = outcome {
            error.print(py);
            panic!("the Python code raised {error}");
        }
    });
}

/// Globals with the package imported as `nx`, registered under its own name so threads and
/// `import` find it.
fn globals(py: Python<'_>) -> PyResult<Bound<'_, PyDict>> {
    let module = pyo3::wrap_pymodule!(crate::nervix_client)(py);
    let modules = py.import("sys")?.getattr("modules")?;
    modules.set_item("nervix_client", &module)?;
    let globals = PyDict::new(py);
    globals.set_item("nx", module)?;
    Ok(globals)
}

fn name<N>(raw: &str) -> N
where
    N: for<'a> TryFrom<&'a str, Error = nervix_models::NameError>,
{
    N::try_from(raw).assured("the test passes a valid name")
}

fn field(raw: &str, ty: ParseAsType) -> SchemaField {
    SchemaField {
        name: name(raw),
        ty,
        optional: false,
        sensitive: false,
    }
}

fn decimal(precision: u64, scale: u64) -> ParseAsType {
    ParseAsType::Decimal(
        nervix_models::DecimalType::new(precision, scale)
            .assured("the test's digits are within the bounds"),
    )
}

fn list(element: ParseAsType) -> ParseAsType {
    ParseAsType::Vec {
        element: Box::new(element),
    }
}

#[test]
fn a_wait_releases_the_gil_and_another_python_thread_cancels_it() {
    run(c"
import socket, threading, time

# A server that accepts every connection and never answers, so opening a session waits until its
# token ends the wait.
listener = socket.create_server(('127.0.0.1', 0))
held = []
def accept():
    while True:
        try:
            held.append(listener.accept()[0])
        except OSError:
            return
threading.Thread(target=accept, daemon=True).start()
port = listener.getsockname()[1]

cancel = nx.Cancel()
ticks = []
def tick_then_cancel():
    for _ in range(5):
        ticks.append(time.monotonic())
        time.sleep(0.02)
    cancel.trigger()
canceller = threading.Thread(target=tick_then_cancel)
canceller.start()
try:
    nx.Session(f'http://127.0.0.1:{port}', domain='sim', cancel=cancel)
except nx.CancelledError as failure:
    assert failure.kind == nx.FailureKind.CANCELLED, failure.kind
    assert isinstance(failure, nx.ClientError)
    assert failure.execution_reference is None
else:
    raise AssertionError('a wait nothing answers returned without its token')
canceller.join()
# The other thread ran five times while the main thread waited, so the wait released the GIL.
assert len(ticks) == 5, ticks

# A deadline ends the same wait on its own.
started = time.monotonic()
try:
    nx.Session(f'http://127.0.0.1:{port}', cancel=nx.Cancel(deadline=0.05))
except nx.DeadlineError as failure:
    assert failure.kind == nx.FailureKind.DEADLINE
else:
    raise AssertionError('an expired wait returned without failing')
assert time.monotonic() - started < 30
listener.close()
for connection in held:
    connection.close()
");
}

#[test]
fn every_failure_kind_raises_its_exception() {
    use nervix_client_core::{ClientError, CommandExecutionReference};
    use nervix_client_host::{Failure, FailureKind};

    let kinds = [
        (
            FailureKind::InvalidArgument,
            "InvalidArgumentError",
            "INVALID_ARGUMENT",
        ),
        (FailureKind::Connect, "ConnectError", "CONNECT"),
        (FailureKind::Transport, "TransportError", "TRANSPORT"),
        (FailureKind::Uncertain, "UncertainOutcomeError", "UNCERTAIN"),
        (FailureKind::Rejected, "RejectedError", "REJECTED"),
        (FailureKind::Deadline, "DeadlineError", "DEADLINE"),
        (FailureKind::Cancelled, "CancelledError", "CANCELLED"),
        (FailureKind::Overflow, "EventOverflowError", "OVERFLOW"),
        (FailureKind::Protocol, "ProtocolError", "PROTOCOL"),
        (FailureKind::Type, "TypeMismatchError", "TYPE"),
        (FailureKind::Closed, "ClosedError", "CLOSED"),
        (
            FailureKind::Interrupted,
            "ConsumerInterruptedError",
            "INTERRUPTED",
        ),
        (
            FailureKind::ReopenRequired,
            "ReopenRequiredError",
            "REOPEN_REQUIRED",
        ),
        (FailureKind::Fatal, "FatalError", "FATAL"),
        (
            FailureKind::AuthenticationRevoked,
            "AuthenticationRevokedError",
            "AUTHENTICATION_REVOKED",
        ),
    ];
    for (kind, class, member) in kinds {
        let reference = CommandExecutionReference::parse("cer-test-reference")
            .assured("the test reference is valid");
        let failure = Failure::new(kind, format!("the {member} failure")).concerning(&reference);
        run_with(
            c"
assert isinstance(raised, getattr(nx, expected_class)), type(raised)
assert isinstance(raised, nx.ClientError)
assert raised.kind == getattr(nx.FailureKind, expected_member), raised.kind
assert raised.message == f'the {expected_member} failure', raised.message
assert str(raised) == raised.message
assert raised.execution_reference == 'cer-test-reference'
assert raised.open_refusal is None
",
            |py, globals| {
                let error = crate::errors::raise(py, failure.clone());
                globals.set_item("raised", error.value(py))?;
                globals.set_item("expected_class", class)?;
                globals.set_item("expected_member", member)
            },
        );
    }

    // A refused open carries its refusal, classified by the report's context.
    let refused = Failure::from(ClientError::SessionClosed);
    run_with(
        c"
assert isinstance(raised, nx.ClosedError)
assert raised.open_refusal is None
assert raised.execution_reference is None
assert 'session' in raised.message
",
        |py, globals| globals.set_item("raised", crate::errors::raise(py, refused).value(py)),
    );
}

/// A rows event of an unparametrized relay with an id, an optional name and a sensitive secret, whose
/// frame the wire contract encoded: one row with a name and one without.
fn rows_event() -> host::Event {
    let schema = RowSchema {
        fields: vec![
            field("id", ParseAsType::U32),
            SchemaField {
                optional: true,
                ..field("name", ParseAsType::String)
            },
            SchemaField {
                sensitive: true,
                ..field("secret", ParseAsType::String)
            },
        ],
        parametrization: None,
    };
    let handle = SubscriptionHandle {
        name: name("watch"),
        generation: NonZeroU64::new(7).assured("seven is not zero"),
    };
    let limits = SessionLimits::DEFAULT;
    let mut rows = SubscriptionRowsEncoder::unparametrized(handle, &limits)
        .assured("the subscription fits the limits");
    rows.push_row(|cells| {
        cells.push_u32(7)?;
        cells.push_string("seven")?;
        cells.push_redacted()
    })
    .assured("the row fits the limits");
    rows.push_row(|cells| {
        cells.push_u32(u32::MAX)?;
        cells.push_null()?;
        cells.push_redacted()
    })
    .assured("the row fits the limits");
    let frame = rows
        .finish()
        .assured("the batch fits the limits")
        .verify(&limits)
        .assured("an encoded frame verifies");
    let ServerMessage::Event(ServerEvent::SubscriptionRows(rows)) =
        ServerMessage::decode(&frame).assured("an encoded frame decodes")
    else {
        panic!("a rows frame decodes as rows");
    };
    let event = SubscriptionEvent::Rows(SubscriptionRowsEvent {
        relay: name::<RelayName>("orders"),
        schema: Arc::new(schema),
        rows,
    });
    host::Event::new(event).assured("the rows conform to their schema")
}

#[test]
fn a_frame_view_keeps_its_event_alive() {
    let event = rows_event();
    run_with(
        c"
import ctypes, gc, sys

assert event.kind == nx.EventKind.ROWS
assert event.row_count == 2
frame = bytes(event.frame)
assert len(frame) > 0
assert event.frame.readonly

# A view holds a reference to the event, and releasing it drops that reference.
held = sys.getrefcount(event)
view = memoryview(event)
assert sys.getrefcount(event) == held + 1, (held, sys.getrefcount(event))
view.release()
assert sys.getrefcount(event) == held

# The frame is read only.
try:
    ctypes.c_char.from_buffer(event)
except (BufferError, TypeError):
    pass
else:
    raise AssertionError('a writable view of a frame was granted')

# A withheld value reads as REDACTED from the event, and as a null of a nullable field from its
# rows, whose states tell the two apart.
assert event.column(0) == [7, 2**32 - 1]
assert event.column(1) == ['seven', None]
assert event.column(2) == [nx.REDACTED, nx.REDACTED]
assert event.states(1) == [nx.CellState.VALUE, nx.CellState.NULL]
assert event.states(2) == [nx.CellState.REDACTED, nx.CellState.REDACTED]
rows = event.rows()
assert [field.nullable for field in rows.schema.fields] == [False, True, True]
assert rows.column(2) == [None, None]
assert rows.column(1) == ['seven', None]

# Once the views are the only references left, they still read what they borrowed.
view = memoryview(event)
stream = rows.ipc
streamed = bytes(stream)
del event, rows
gc.collect()
assert bytes(view) == frame
assert bytes(stream) == streamed
view.release()
stream.release()
",
        |py, globals| {
            let event = Bound::new(py, crate::event::Event::new(event))?;
            globals.set_item("event", event)
        },
    );
}

/// The fields of the producer the endpoint tests open: an id and a list of tags.
fn endpoint_fields() -> Vec<SchemaField> {
    vec![
        field("id", ParseAsType::U32),
        field("tags", list(ParseAsType::String)),
    ]
}

fn opened_producer() -> ReplyBody {
    let description = ClientProducerDescription {
        attachment: ClientAttachmentId::from_u128(7),
        fields: endpoint_fields(),
        generation: 3,
        contract: ClientEndpointContract::from_digest([5; 32]),
        policy: ClientProducerPolicy {
            window: AckWindow::Parallel {
                max: NonZeroU64::new(4).assured("four is not zero"),
            },
            ack_timeout: std::time::Duration::from_secs(30),
            retry_backoff: std::time::Duration::from_millis(100),
            retry_max_backoff: std::time::Duration::from_secs(1),
        },
        grant: ClientProducerGrant {
            batches: NonZeroU32::new(2).assured("two is not zero"),
            bytes: NonZeroU64::new(4096).assured("a literal size is not zero"),
            max_batch_bytes: NonZeroU64::new(4096).assured("a literal size is not zero"),
            max_batch_rows: NonZeroU32::new(16).assured("a literal count is not zero"),
        },
        admission: ClientProducerAdmission::Open,
    };
    ReplyBody::OpenIngestor(OpenIngestorOutcome {
        disposition: OpenIngestorDisposition::Opened(Box::new(ProducerOpened {
            domain: DomainName::parse("sim").assured("the test domain name is valid"),
            ingestor: IngestorName::parse("orders_in").assured("the test ingestor name is valid"),
            description,
        })),
        message: "producer attached".to_owned(),
    })
}

#[test]
fn a_panic_in_a_call_poisons_its_session_and_raises_fatal_error() {
    let mut server = TestServer::start();
    let script = Script::new();
    let address = server.address.to_string();
    script.set("address", |py| {
        Ok(address.into_pyobject(py)?.into_any().unbind())
    });
    script.run(c"session = nx.Session(f'http://{address}', domain='sim')");
    let mut exchange = server.next_exchange();

    // A panic in a call on the session, as the binding's boundary meets it.
    let raised_fatal = Python::attach(|py| -> PyResult<bool> {
        let globals = script.globals.bind(py);
        let session = globals
            .get_item("session")?
            .assured("the script bound the session");
        let boundary = session
            .cast::<crate::session::Session>()?
            .borrow()
            .boundary();
        let called = crate::errors::guarded(boundary, || -> PyResult<()> {
            panic!("injected panic in a call on the session")
        });
        match called {
            Ok(()) => Ok(false),
            Err(error) => Ok(error.is_instance_of::<crate::errors::FatalError>(py)),
        }
    })
    .assured("the script's globals hold the session");
    assert!(raised_fatal, "a panic in a call raises FatalError");

    // Every later call on the poisoned session raises it too, and another session still opens.
    script.run(
        c"
try:
    session.prepare('SHOW DOMAINS')
except nx.FatalError as error:
    assert error.kind == nx.FailureKind.FATAL, error.kind
    assert 'a call of the Python binding' in error.message, error.message
else:
    raise AssertionError('a call on a poisoned session raised nothing')
other = nx.Session(f'http://{address}', domain='sim')
",
    );
    let mut other = server.next_exchange();
    script.run(
        c"
import gc
del session, other
gc.collect()
",
    );
    server.ends(&mut exchange);
    server.ends(&mut other);
}

#[test]
fn a_producer_outlives_its_session() {
    let mut server = TestServer::start();
    let script = Script::new();
    let address = server.address.to_string();
    script.set("address", |py| {
        Ok(address.into_pyobject(py)?.into_any().unbind())
    });
    script.run(
        c"
import gc, sys, threading

session = nx.Session(f'http://{address}', domain='sim')
references = sys.getrefcount(session)
fields = nx.Fields()
fields.add('id', nx.FieldType.U32)
fields.add('tags', nx.FieldType.LIST)
fields.element(nx.FieldType.STRING)
opened = []
def open_producer():
    opened.append(session.open_ingestor('sim', 'orders_in', fields, batches=2, bytes=4096))
opening = threading.Thread(target=open_producer)
opening.start()
",
    );
    let mut exchange = server.next_exchange();
    let (request_id, request) = server.next_request(&mut exchange);
    let ClientRequest::OpenIngestor(open) = request else {
        panic!("an open is an OpenIngestor request");
    };
    assert_eq!(open.expected_fields, endpoint_fields());
    assert_eq!(open.limits.batches.get(), 2);
    assert_eq!(open.limits.bytes.get(), 4096);
    server.answer(&exchange, request_id, opened_producer());

    // The producer holds no reference to the session object, so deleting it collects it.
    script.run(
        c"
opening.join()
producer = opened.pop()
assert producer.state == nx.EndpointState.ACTIVE
assert sys.getrefcount(session) == references, (references, sys.getrefcount(session))
del session
gc.collect()
assert producer.state == nx.EndpointState.ACTIVE

builder = nx.BatchBuilder(producer.schema, 1)
builder.fixed(0, 0, (5).to_bytes(4, sys.byteorder))
builder.offsets(1, 0, [0, 1])
builder.varlen(1, 1, [0, 5], b'tag-5')
batch = builder.finish()
outcomes = []
def submit():
    outcomes.append(producer.rejoin(producer.submit(batch)))
submitting = threading.Thread(target=submit)
submitting.start()
",
    );
    let (request_id, request) = server.next_request(&mut exchange);
    assert!(matches!(request, ClientRequest::SubmitBatch(_)));
    server.answer(
        &exchange,
        request_id,
        ReplyBody::Submission(SubmissionOutcome {
            outcome: ClientSubmissionOutcome::Completed,
            message: String::new(),
        }),
    );

    script.run(
        c"
submitting.join()
assert outcomes.pop().result == nx.SubmissionResult.COMPLETED
builder = nx.BatchBuilder(producer.schema, 3)
builder.fixed(0, 0, b''.join(value.to_bytes(4, sys.byteorder) for value in (5, 6, 7)))
builder.offsets(1, 0, [0, 1, 1, 1])
builder.varlen(1, 1, [0, 5], b'tag-5')
batch = builder.finish()
submitting = threading.Thread(target=submit)
submitting.start()
",
    );
    let (request_id, request) = server.next_request(&mut exchange);
    assert!(matches!(request, ClientRequest::SubmitBatch(_)));
    for (offset, row, result) in [
        (
            0,
            0,
            ClientRowResult::failed(ClientProcessingFailure::Rejected),
        ),
        (
            1,
            1,
            ClientRowResult::Throttled {
                retry_after: nervix_models::DurationValue::from_nanoseconds(250_000_000),
            },
        ),
        (2, 2, ClientRowResult::Interrupted),
    ] {
        server.answer(
            &exchange,
            request_id,
            ReplyBody::SubmissionRowsPart(Box::new(SubmissionRowsPart {
                row_count: NonZeroU32::new(3).assured("the Python batch has three rows"),
                total_results: NonZeroU32::new(3).assured("the fixture reports three entries"),
                offset,
                incomplete: vec![ClientRowOutcome { row, result }],
            })),
        );
    }
    script.run(
        c"
submitting.join()
outcome = outcomes.pop()
assert outcome.result == nx.SubmissionResult.ROW_OUTCOMES
assert outcome.row_count == 3
assert [(row.row, row.result, row.retry_after_nanos) for row in outcome.incomplete] == [
    (0, nx.SubmissionRowResult.REJECTED, None),
    (1, nx.SubmissionRowResult.THROTTLED, 250_000_000),
    (2, nx.SubmissionRowResult.INTERRUPTED, None),
]
assert outcome.incomplete[0].message
assert outcome.incomplete[1].message == ''
assert outcome.incomplete[2].message == ''
closing = threading.Thread(target=producer.close)
closing.start()
",
    );
    let (request_id, request) = server.next_request(&mut exchange);
    assert!(matches!(request, ClientRequest::CloseIngestor(_)));
    server.answer(
        &exchange,
        request_id,
        ReplyBody::CloseIngestor(CloseIngestorOutcome {
            disposition: CloseIngestorDisposition::Closed,
            message: String::new(),
        }),
    );

    // Collecting the producer releases the last share of the session, which ends its exchange.
    script.run(
        c"
closing.join()
assert producer.state == nx.EndpointState.CLOSED
del producer, closing
gc.collect()
",
    );
    server.ends(&mut exchange);
}

#[test]
fn a_malformed_row_sequence_leaves_the_python_submission_unknown() {
    let mut server = TestServer::start();
    let script = Script::new();
    let address = server.address.to_string();
    script.set("address", |py| {
        Ok(address.into_pyobject(py)?.into_any().unbind())
    });
    script.run(
        c"
import threading
session = nx.Session(f'http://{address}', domain='sim')
fields = nx.Fields()
fields.add('id', nx.FieldType.U32)
fields.add('tags', nx.FieldType.LIST)
fields.element(nx.FieldType.STRING)
outcomes = []
def submit():
    producer = session.open_ingestor('sim', 'orders_in', fields, batches=2, bytes=4096)
    token = nx.Cancel(deadline=5)
    outcomes.append(producer.rejoin(producer.submit(b'fixture batch', cancel=token), cancel=token))
submitting = threading.Thread(target=submit)
submitting.start()
",
    );
    let mut exchange = server.next_exchange();
    let (request, body) = server.next_request(&mut exchange);
    assert!(matches!(body, ClientRequest::OpenIngestor(_)));
    server.answer(&exchange, request, opened_producer());
    let (request, body) = server.next_request(&mut exchange);
    assert!(matches!(body, ClientRequest::SubmitBatch(_)));
    server.answer(
        &exchange,
        request,
        ReplyBody::SubmissionRowsPart(Box::new(SubmissionRowsPart {
            row_count: NonZeroU32::new(2).assured("the fixture claims two rows"),
            total_results: NonZeroU32::new(2).assured("the fixture claims two results"),
            offset: 1,
            incomplete: vec![ClientRowOutcome {
                row: 1,
                result: ClientRowResult::Interrupted,
            }],
        })),
    );
    script.run(
        c"
submitting.join()
outcome, = outcomes
assert outcome.result == nx.SubmissionResult.OUTCOME_UNKNOWN
assert outcome.uncertainty == nx.Uncertainty.SESSION_LOST
assert outcome.incomplete == []
",
    );
}

#[test]
fn a_pycapsule_round_trip_keeps_every_column_kind_at_its_bounds() {
    let pair = ParseAsType::Array {
        element: Box::new(ParseAsType::I64),
        len: NonZeroU32::new(2).assured("two is not zero"),
    };
    let fields = vec![
        field("u8", ParseAsType::U8),
        field("i8", ParseAsType::I8),
        field("u16", ParseAsType::U16),
        field("i16", ParseAsType::I16),
        field("u32", ParseAsType::U32),
        field("i32", ParseAsType::I32),
        field("u64", ParseAsType::U64),
        field("i64", ParseAsType::I64),
        field("f32", ParseAsType::F32),
        field("f64", ParseAsType::F64),
        field("flag", ParseAsType::Bool),
        field("at", ParseAsType::Datetime),
        SchemaField {
            optional: true,
            ..field("text", ParseAsType::String)
        },
        field("raw", ParseAsType::Bytes),
        field("tags", list(ParseAsType::String)),
        field("pair", pair),
        field("nested", list(list(ParseAsType::U8))),
        field("wait", ParseAsType::Duration),
        field("price", decimal(10, 2)),
        field("notional", decimal(76, 76)),
        field("fees", list(decimal(39, 0))),
    ];
    let mut retyped = fields.clone();
    retyped[0].ty = ParseAsType::U16;
    let schema = host::Schema::of_fields(fields);
    let retyped = host::Schema::of_fields(retyped);
    run_with(
        c"
import ctypes, struct, sys
from decimal import Decimal

def words(value, width):
    return value.to_bytes(width, sys.byteorder, signed=True)

builder = nx.BatchBuilder(schema, 2)
fixed = [
    ('B', [2**8 - 1, 0]),
    ('b', [-2**7, 2**7 - 1]),
    ('H', [2**16 - 1, 0]),
    ('h', [-2**15, 2**15 - 1]),
    ('I', [2**32 - 1, 0]),
    ('i', [-2**31, 2**31 - 1]),
    ('Q', [2**64 - 1, 0]),
    ('q', [-2**63, 2**63 - 1]),
    ('f', [-0.0, float('inf')]),
    ('d', [5e-324, float('-inf')]),
    ('?', [True, False]),
    ('q', [2**63 - 1, -2**63]),
]
for column, (code, values) in enumerate(fixed):
    builder.fixed(column, 0, struct.pack(f'={len(values)}{code}', *values))
text = 'h\\u00e9\\u0000'.encode()
builder.states(12, [True, False])
builder.varlen(12, 0, [0, len(text), len(text)], text)
builder.varlen(13, 0, [0, 3, 3], bytes([0, 255, 0x80]))
builder.offsets(14, 0, [0, 2, 2])
builder.varlen(14, 1, [0, 1, 3], b'abc')
builder.fixed(15, 1, struct.pack('=4q', -2**63, 2**63 - 1, 0, -1))
builder.offsets(16, 0, [0, 2, 3])
builder.offsets(16, 1, [0, 1, 1, 3])
builder.fixed(16, 2, bytes([255, 0, 7]))
builder.fixed(17, 0, struct.pack('=2q', -2**63, 2**63 - 1))
builder.fixed(18, 0, words(1990, 16) + words(1 - 10**10, 16))
builder.fixed(19, 0, words(10**76 - 1, 32) + words(-1, 32))
builder.offsets(20, 0, [0, 0, 2])
builder.fixed(20, 1, words(1 - 10**39, 32) + words(0, 32))
batch = builder.finish()
columns = len(schema.fields)
expected = [batch.column(index) for index in range(columns)]
assert expected[12] == ['h\\u00e9\\u0000', None], expected[12]
assert expected[14] == [['a', 'bc'], []], expected[14]
assert expected[15] == [[-2**63, 2**63 - 1], [0, -1]], expected[15]
assert expected[16] == [[[255], []], [[0, 7]]], expected[16]
assert expected[17] == [-2**63, 2**63 - 1], expected[17]
assert [str(value) for value in expected[18]] == ['19.90', '-99999999.99'], expected[18]
largest = (Decimal('0.' + '9' * 76), Decimal((1, (1,), -76)))
assert expected[19] == list(largest), expected[19]
assert expected[19][1].as_tuple() == (1, (1,), -76), expected[19]
assert expected[20] == [[], [Decimal(-(10**39 - 1)), Decimal(0)]], expected[20]

# Every capsule carries the name the interface gives what it holds.
is_valid = ctypes.pythonapi.PyCapsule_IsValid
is_valid.restype = ctypes.c_int
is_valid.argtypes = [ctypes.py_object, ctypes.c_char_p]
assert is_valid(batch.__arrow_c_schema__(), b'arrow_schema')
exported_schema, exported_array = batch.__arrow_c_array__()
assert is_valid(exported_schema, b'arrow_schema')
assert is_valid(exported_array, b'arrow_array')
assert is_valid(batch.__arrow_c_stream__(), b'arrow_array_stream')
del exported_schema, exported_array

class ArrayOnly:
    def __init__(self, data):
        self.data = data
    def __arrow_c_array__(self, requested_schema=None):
        return self.data.__arrow_c_array__(requested_schema)

# Through the stream and through the struct array, the copy is the same batch, down to its
# canonical stream, which keeps the bits of -0.0 apart from 0.0.
for copy in (nx.Batch.from_arrow(schema, batch), nx.Batch.from_arrow(schema, ArrayOnly(batch))):
    assert copy.row_count == 2
    assert [copy.column(index) for index in range(columns)] == expected
    assert bytes(copy.ipc) == bytes(batch.ipc)

# Arrow data of other types is refused before anything reads it as the schema's.
try:
    nx.Batch.from_arrow(retyped, batch)
except nx.InvalidArgumentError:
    pass
else:
    raise AssertionError('a batch of another type was imported')

# A capsule of another name is refused, never read as the structure it does not hold.
class WrongCapsule:
    def __arrow_c_stream__(self, requested_schema=None):
        return batch.__arrow_c_schema__()
try:
    nx.Batch.from_arrow(schema, WrongCapsule())
except ValueError:
    pass
else:
    raise AssertionError('a schema capsule was read as a stream')
",
        |py, globals| {
            globals.set_item(
                "schema",
                Bound::new(py, crate::schema::Schema::new(schema))?,
            )?;
            globals.set_item(
                "retyped",
                Bound::new(py, crate::schema::Schema::new(retyped))?,
            )
        },
    );
}

fn opened_consumer() -> ReplyBody {
    ReplyBody::OpenEmitter(OpenEmitterOutcome {
        disposition: OpenEmitterDisposition::Opened(Box::new(EmitterOpened {
            domain: DomainName::parse("sim").assured("the test domain name is valid"),
            emitter: EmitterName::parse("orders_out").assured("the test emitter name is valid"),
            fields: endpoint_fields(),
            generation: 3,
            contract: ClientEndpointContract::from_digest([6; 32]),
            window: AckWindow::Sequential,
            ack_timeout: std::time::Duration::from_secs(20),
            retry_backoff: std::time::Duration::from_millis(50),
            retry_max_backoff: std::time::Duration::from_secs(2),
            granted: ClientConsumerLimits {
                batches: NonZeroU32::new(2).assured("two is not zero"),
                bytes: NonZeroU64::new(8192).assured("a literal size is not zero"),
            },
            max_batch_bytes: 8192,
            max_batch_rows: 32,
        })),
        message: String::new(),
    })
}

/// The canonical Arrow IPC stream of one row of the endpoint's fields.
fn endpoint_stream() -> Vec<u8> {
    let mut builder = host::BatchBuilder::new(host::Schema::of_fields(endpoint_fields()), 1);
    builder
        .fixed(0, 0, &7_u32.to_ne_bytes())
        .assured("an id is four bytes");
    builder
        .offsets(1, 0, &[0, 1])
        .assured("one row holds one list");
    builder
        .varlen(1, 1, &[0, 5], b"tag-7")
        .assured("the list holds one tag");
    let batch = builder.finish().assured("every column was set");
    batch
        .ipc()
        .assured("a finished batch writes its stream")
        .to_vec()
}

fn delivered(ipc: Vec<u8>) -> ReplyBody {
    ReplyBody::ReadEmitterBatch(ReadEmitterBatchOutcome {
        disposition: ReadEmitterDisposition::Batch(EmitterBatchReceived {
            identity: Uuid::from_u128(1),
            reference: Uuid::from_u128(2),
            source_relay: RelayName::parse("orders").assured("the test relay name is valid"),
            branch_fingerprint: None,
            batch: Bytes::from(ipc),
            members: 1,
            execution_now: Timestamp::from_unix_nanos(1_700_000_000_000_000_007),
        }),
        message: String::new(),
    })
}

#[test]
fn a_with_block_releases_its_object_and_a_view_outlives_the_release() {
    let mut server = TestServer::start();
    let script = Script::new();
    let address = server.address.to_string();
    script.set("address", |py| {
        Ok(address.into_pyobject(py)?.into_any().unbind())
    });
    script.run(
        c"
import gc, threading

session = nx.Session(f'http://{address}', domain='sim')
fields = nx.Fields()
fields.add('id', nx.FieldType.U32)
fields.add('tags', nx.FieldType.LIST)
fields.element(nx.FieldType.STRING)
opened = []
def open_endpoints():
    opened.append(session.open_ingestor('sim', 'orders_in', fields, batches=2, bytes=4096))
    opened.append(session.subscribe_emitter('sim', 'orders_out', fields, batches=2, bytes=8192))
opening = threading.Thread(target=open_endpoints)
opening.start()
",
    );
    let mut exchange = server.next_exchange();
    let (request_id, request) = server.next_request(&mut exchange);
    assert!(matches!(request, ClientRequest::OpenIngestor(_)));
    server.answer(&exchange, request_id, opened_producer());
    let (request_id, request) = server.next_request(&mut exchange);
    assert!(matches!(request, ClientRequest::OpenEmitter(_)));
    server.answer(&exchange, request_id, opened_consumer());

    script.run(
        c"
opening.join()
producer, consumer = opened
deliveries = []
reading = threading.Thread(target=lambda: deliveries.append(consumer.next()))
reading.start()
",
    );
    let (request_id, request) = server.next_request(&mut exchange);
    assert!(matches!(request, ClientRequest::ReadEmitterBatch(_)));
    let ipc = endpoint_stream();
    server.answer(&exchange, request_id, delivered(ipc.clone()));
    script.set("written", |py| {
        Ok(pyo3::types::PyBytes::new(py, &ipc).into_any().unbind())
    });

    // Every object enters as itself, and leaving its block releases it: a later call raises
    // ClosedError, an exception raised inside the block still releases it and is not swallowed,
    // and a view of the delivery's stream outlives the release.
    script.run(
        c"
reading.join()
delivery = deliveries.pop()

def closed(call):
    try:
        call()
    except nx.ClosedError as failure:
        assert failure.kind == nx.FailureKind.CLOSED, failure.kind
        return
    raise AssertionError('a released object answered a call')

with delivery as entered:
    assert entered is delivery
    view = memoryview(delivery)
    assert bytes(view) == written
closed(lambda: delivery.identity)
closed(lambda: delivery.ipc)
closed(lambda: delivery.ack())
gc.collect()
assert bytes(view) == written

try:
    with producer as entered:
        assert entered is producer
        assert producer.state == nx.EndpointState.ACTIVE
        raise KeyError('raised inside the block')
except KeyError:
    pass
else:
    raise AssertionError('leaving a block swallowed its exception')
closed(lambda: producer.state)
closed(lambda: producer.submit(b''))
closed(lambda: producer.__enter__())

with consumer:
    assert consumer.state == nx.EndpointState.ACTIVE
closed(lambda: consumer.state)
closed(lambda: consumer.next())

with session as entered:
    assert entered is session
    assert session.domain_clock('sim') is None
closed(lambda: session.domain_clock('sim'))
closed(lambda: session.prepare('LIST DOMAINS;'))
del opened, deliveries, entered
",
    );
    // Releasing an open producer or consumer closes it without waiting, in either order.
    let mut closed = (false, false);
    while closed != (true, true) {
        let (request_id, request) = server.next_request(&mut exchange);
        let body = match request {
            ClientRequest::CloseIngestor(_) if !closed.0 => {
                closed.0 = true;
                ReplyBody::CloseIngestor(CloseIngestorOutcome {
                    disposition: CloseIngestorDisposition::Closed,
                    message: String::new(),
                })
            }
            ClientRequest::CloseEmitter(_) if !closed.1 => {
                closed.1 = true;
                ReplyBody::CloseEmitter(CloseEmitterOutcome {
                    disposition: EmitterCloseDisposition::Closed,
                    message: String::new(),
                })
            }
            other => panic!("a release sent {other:?} where it closes its endpoint once"),
        };
        server.answer(&exchange, request_id, body);
    }
    // The view still holds the delivery's share of the session, so the exchange outlives every
    // other release until the view is released too.
    script.run(
        c"
view.release()
del view
gc.collect()
",
    );
    server.ends(&mut exchange);
}

#[test]
fn an_ended_restoration_and_a_refused_one_say_why() {
    let handle = SubscriptionHandle {
        name: name("live"),
        generation: NonZeroU64::new(3).assured("three is non-zero"),
    };
    let ended = SubscriptionEvent::Ended(nervix_client_core::SubscriptionEnded {
        subscription: handle.clone(),
        reason: nervix_client_core::wire::SubscriptionEndReason::RelayChanged,
        message: "relay 'orders' was redefined".to_string(),
    });
    let refused =
        SubscriptionEvent::RestorationFailed(nervix_client_core::SubscriptionRestorationFailure {
            subscription: handle,
            cause: nervix_client_core::SubscriptionRestorationCause::InTransaction,
            message: "the session holds a transaction".to_string(),
            wait: nervix_client_core::RestorationWait::TransactionEnd,
        });
    let clock_refused = nervix_client_core::DomainClockEvent::RestorationFailed(
        nervix_client_core::DomainClockRestorationFailure {
            domain: name("simulation"),
            cause: nervix_client_core::DomainClockRestorationCause::Rejected(
                nervix_client_core::wire::RequestRejection::TooManyRequestsInFlight,
            ),
            message: "the session already has 64 requests in flight".to_string(),
            wait: nervix_client_core::RestorationWait::Retry {
                after: std::time::Duration::from_secs(1),
            },
        },
    );
    run_with(
        c"
assert ended.kind == nx.EventKind.ENDED
assert ended.end_reason == nx.EndReason.RELAY_CHANGED
assert ended.restoration_failure is None

assert refused.kind == nx.EventKind.RESTORATION_FAILED
failure = refused.restoration_failure
assert failure.cause == nx.RestorationCause.IN_TRANSACTION
assert failure.message == 'the session holds a transaction'
assert failure.wait == nx.RestorationWait.TRANSACTION_END
assert failure.retry_after_nanos is None
try:
    refused.end_reason
except nx.TypeMismatchError:
    pass
else:
    raise AssertionError('a restoration failure carries no end reason')

assert clock_refused.kind == nx.ClockEventKind.RESTORATION_FAILED
assert clock_refused.restoration_failure.cause == nx.RestorationCause.REJECTED
assert clock_refused.restoration_failure.wait == nx.RestorationWait.RETRY
assert clock_refused.restoration_failure.retry_after_nanos == 1_000_000_000
",
        |py, globals| {
            let ended = host::Event::new(ended).assured("an end carries no rows");
            let refused = host::Event::new(refused).assured("a refusal carries no rows");
            globals.set_item("ended", Bound::new(py, crate::event::Event::new(ended))?)?;
            globals.set_item(
                "refused",
                Bound::new(py, crate::event::Event::new(refused))?,
            )?;
            globals.set_item(
                "clock_refused",
                Bound::new(
                    py,
                    crate::clock::ClockEvent::new(host::ClockEvent::new(clock_refused)),
                )?,
            )
        },
    );
}

/// A notice as the host holds it once its session decoded it.
fn notice(
    level: nervix_client_core::NoticeLevel,
    kind: nervix_client_core::NoticeKind,
    message: &str,
    error: Option<nervix_models::ReportedError>,
) -> crate::notice::Notice {
    let notice = nervix_client_core::wire::ServerNotice {
        level,
        kind,
        message: message.to_string(),
        error,
    };
    let event = nervix_client_core::ServerEvent::from(notice);
    crate::notice::Notice::new(host::Notice::new(event))
}

#[test]
fn a_notice_reads_its_kind_level_and_text_and_the_error_it_reports() {
    use nervix_client_core::{NoticeKind, NoticeLevel};
    use nervix_models::{MessageErrorClass, ModelKind, ModelName, NodeRef, ReportedError};

    let text = "junction 'scorer' message error in domain 'shop': integer division by zero";
    let reported = notice(
        NoticeLevel::Error,
        NoticeKind::Runtime,
        text,
        Some(ReportedError {
            class: MessageErrorClass::EVALUATION,
            node: NodeRef::new(ModelKind::Junction, name::<ModelName>("scorer")),
        }),
    );
    let joined = notice(
        NoticeLevel::Info,
        NoticeKind::Membership,
        "node-2 joined",
        None,
    );
    run_with(
        c"
assert reported.kind == nx.NoticeKind.RUNTIME
assert reported.level == nx.NoticeLevel.ERROR
assert reported.message == text
assert reported.error_class == 'evaluation'
assert reported.error_node_kind == 'junction'
assert reported.error_node == 'scorer'

# A notice that reports no classified error of a graph node carries none of its fields.
assert joined.kind == nx.NoticeKind.MEMBERSHIP
assert joined.level == nx.NoticeLevel.INFO
assert joined.message == 'node-2 joined'
assert joined.error_class is None
assert joined.error_node_kind is None
assert joined.error_node is None
",
        |py, globals| {
            globals.set_item("reported", Bound::new(py, reported)?)?;
            globals.set_item("joined", Bound::new(py, joined)?)?;
            globals.set_item("text", text)
        },
    );
}

#[test]
fn every_notice_level_and_kind_reads_as_the_member_of_its_stable_value() {
    use nervix_client_core::{NoticeKind, NoticeLevel};

    let levels = [
        (NoticeLevel::Info, "INFO", 1),
        (NoticeLevel::Warning, "WARNING", 2),
        (NoticeLevel::Error, "ERROR", 3),
    ];
    let kinds = [
        (NoticeKind::Membership, "MEMBERSHIP", 1),
        (NoticeKind::Leadership, "LEADERSHIP", 2),
        (NoticeKind::ClusterParameters, "CLUSTER_PARAMETERS", 3),
        (NoticeKind::Runtime, "RUNTIME", 4),
        (NoticeKind::ControlPlane, "CONTROL_PLANE", 5),
        (NoticeKind::Licensing, "LICENSING", 6),
    ];
    for (level, level_member, level_value) in levels {
        for (kind, kind_member, kind_value) in kinds {
            let read = notice(level, kind, "observed", None);
            run_with(
                c"
assert read.level == getattr(nx.NoticeLevel, level_member), read.level
assert int(read.level) == level_value
assert read.kind == getattr(nx.NoticeKind, kind_member), read.kind
assert int(read.kind) == kind_value
",
                |py, globals| {
                    globals.set_item("read", Bound::new(py, read)?)?;
                    globals.set_item("level_member", level_member)?;
                    globals.set_item("level_value", level_value)?;
                    globals.set_item("kind_member", kind_member)?;
                    globals.set_item("kind_value", kind_value)
                },
            );
        }
    }
    // The members a host compares with convert back to the runtime's own values.
    for (level, _, _) in levels {
        let host_level = host::NoticeLevel::from(level);
        let member = crate::enums::NoticeLevel::from(host_level);
        assert_eq!(host::NoticeLevel::from(member), host_level);
    }
    for (kind, _, _) in kinds {
        let host_kind = host::NoticeKind::from(kind);
        let member = crate::enums::NoticeKind::from(host_kind);
        assert_eq!(host::NoticeKind::from(member), host_kind);
    }
}
