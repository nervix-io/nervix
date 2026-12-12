//! Every outcome of one ClickHouse write, observed through the emitter's own `publish` against a
//! scripted ClickHouse on a loopback listener.
//!
//! Layer: test harness.
//! - **Owns.** The scripted ClickHouse and the answers it gives, the reading of an insert request
//!   back into the binary rows its compressed body carries, the writes each check
//!   publishes, and what every row of a write must get: delivered once, rejected with its class,
//!   operation and code, or left unanswered by the write's failure, with the measured inserts and
//!   halvings the host must see.
//! - **Depends on.** The table module with the resolver of its connection checks, the fake emitter
//!   host, the connector contract's mapped rows and per-record outcome, the binary row reader, vocabulary values, Arrow arrays, `lz4_flex`'s block decompression, Tokio's
//!   I/O traits, and the primitives boundary's sockets, tasks and channels.
//! - **Must not know.** A real ClickHouse server and its own refusals, the host's retry policy or
//!   the cadence it publishes on.
//!
//! The scripted server reads each insert request whole and recovers the row identities its body
//! carries. The driver streams an insert's body in chunks. Its client compresses, so the body is
//! ClickHouse's native compressed frames, each holding an LZ4 block, and the request asks the server
//! to `decompress` it. The server records the row identities and answers as its script decides for them:
//! an empty success, a ClickHouse exception that names itself in parentheses as the server's text
//! does, the HTTP interface's `413 Payload Too Large`, or a connection closed without an answer.
//! Every answer closes its connection, so each insert dials anew and the server reads the inserts in
//! the order the emitter sends them. The real server's own refusals are the Cucumber suite's.

use std::net::{Ipv4Addr, SocketAddr};

use arrow_array::{DurationNanosecondArray, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use clickhouse_rowbinary::{RowBinaryFormat, RowBinaryValueReader, Value};
use nervix_connector::{EmitterPayloadMeasurement, MappedEmitterCarrier, PerRecordOutcomeParts};
use nervix_connector_fake::FakeEmitterHost;
use nervix_models::{BatchMessageLimit, MessageErrorOperation, RejectedErrorClass};
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::{StdArc, mpsc},
    task::AbortOnDropHandle,
};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};

use super::{binary::RowEncodingError, *};
use crate::table::connection_tests::Fixture;

/// A request timeout, in milliseconds, no check expects to reach.
const GENEROUS_TIMEOUT_MS: &str = "30000";
/// The checksum each native frame of a compressed body starts with.
const FRAME_CHECKSUM_BYTES: usize = 16;
/// The method byte and the two four-byte sizes that follow a frame's checksum.
const FRAME_HEADER_BYTES: usize = 9;
/// Where a frame's compressed block starts.
const FRAME_BLOCK_START: usize = FRAME_CHECKSUM_BYTES + FRAME_HEADER_BYTES;
/// The method byte of a frame compressed with LZ4.
const LZ4_METHOD: u8 = 0x82;

/// The ID of a row the scripted server refuses as a number ClickHouse cannot parse.
const UNPARSABLE: i64 = 2;
/// The ID of a row the scripted server refuses as a string longer than ClickHouse stores.
const TOO_LONG: i64 = 4;
const CANNOT_PARSE_NUMBER: Answer = Answer::Exception {
    code: 72,
    exception: "CANNOT_PARSE_NUMBER",
};
const TOO_LARGE_STRING_SIZE: Answer = Answer::Exception {
    code: 131,
    exception: "TOO_LARGE_STRING_SIZE",
};

/// How the scripted server answers one insert.
#[derive(Debug, Clone, Copy)]
enum Answer {
    /// An empty success: ClickHouse stored every row the insert carried.
    Stored,
    /// ClickHouse refused the insert with `exception`, whose `code` heads its text and whose name
    /// ends it in parentheses, as the server writes an exception.
    Exception { code: u16, exception: &'static str },
    /// The HTTP interface refused the request as larger than it accepts, with no ClickHouse text.
    PayloadTooLarge,
    /// The connection closes once the whole insert arrived, before any answer.
    HangUp,
}

impl Answer {
    /// The status this answer's response line carries, or nothing for a connection closed without
    /// an answer.
    fn status(self) -> Option<&'static str> {
        match self {
            Self::Stored => Some("200 OK"),
            Self::Exception { .. } => Some("500 Internal Server Error"),
            Self::PayloadTooLarge => Some("413 Payload Too Large"),
            Self::HangUp => None,
        }
    }

    /// Sends this answer on the connection the insert arrived on, which then closes.
    async fn send(self, mut connection: TcpStream) {
        // Dropping the connection closes it with no answer at all.
        let Some(status) = self.status() else {
            return;
        };
        let mut response = format!("HTTP/1.1 {status}\r\n");
        let mut text = String::new();
        if let Self::Exception { code, exception } = self {
            response.push_str(&format!("X-ClickHouse-Exception-Code: {code}\r\n"));
            text = format!(
                "Code: {code}. DB::Exception: The script refused the insert. ({exception}) \
                 (version 25.8.1.1 (official build))\n"
            );
        }
        response.push_str(&format!("Content-Length: {}\r\n", text.len()));
        response.push_str("Connection: close\r\n\r\n");
        response.push_str(&text);
        connection
            .write_all(response.as_bytes())
            .await
            .expect("the emitter waits for the answer to its insert");
    }
}

/// A ClickHouse stand-in on a loopback port that answers each insert as its script decides.
struct ScriptedClickHouse {
    /// Ends the server with the check. It is declared first so that it is dropped first, before
    /// the record its server writes to.
    _server: AbortOnDropHandle<()>,
    address: SocketAddr,
    /// The row identities of every insert the server read, in the order it read them.
    inserts: mpsc::UnboundedReceiver<Vec<i64>>,
}

impl ScriptedClickHouse {
    /// A server that answers each insert with what `script` decides for the rows it carries.
    async fn start(script: impl Fn(&[i64]) -> Answer + Send + 'static) -> Self {
        let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .expect("a loopback port is available");
        let address = listener
            .local_addr()
            .expect("a bound listener has an address");
        let (recorded, inserts) = mpsc::unbounded_channel();
        let server = nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let (mut connection, _) = listener
                    .accept()
                    .await
                    .expect("the emitter under test dials this listener");
                let rows = read_insert(&mut connection).await;
                let answer = script(&rows);
                // An insert is on record before it is answered, so it is there by the time the
                // publish that sent it returns.
                recorded
                    .send(rows)
                    .expect("the check keeps the record for as long as its server runs");
                answer.send(connection).await;
            }
        });
        Self {
            _server: AbortOnDropHandle::new(server),
            address,
            inserts,
        }
    }

    /// The address an emitter dials this server at.
    fn addr(&self) -> String {
        format!("http://{}", self.address)
    }

    /// The row identities of every insert the server read since this was last asked, in the order it read
    /// them.
    fn inserts(&mut self) -> Vec<Vec<i64>> {
        let mut inserts = Vec::new();
        while let Ok(rows) = self.inserts.try_recv() {
            inserts.push(rows);
        }
        inserts
    }
}

/// Reads one insert request and returns the identities of the rows its body carries.
async fn read_insert(connection: &mut TcpStream) -> Vec<i64> {
    let mut request = BufReader::new(connection);
    let mut request_line = String::new();
    request
        .read_line(&mut request_line)
        .await
        .expect("the emitter sends its request line");
    // The emitter's client compresses what it sends and asks the server to decompress it.
    assert!(
        request_line.contains("decompress=1"),
        "the driver asks the server to decompress the insert it compressed: {request_line}"
    );
    let mut chunked = false;
    loop {
        nervix_primitives::task::consume_budget().await;
        let mut header = String::new();
        request
            .read_line(&mut header)
            .await
            .expect("the emitter sends its request headers");
        if header == "\r\n" {
            break;
        }
        if header.eq_ignore_ascii_case("transfer-encoding: chunked\r\n") {
            chunked = true;
        }
    }
    assert!(chunked, "the driver streams an insert body in chunks");
    let mut body = Vec::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        let mut size_line = String::new();
        request
            .read_line(&mut size_line)
            .await
            .expect("the emitter sends the size of each chunk");
        let size =
            usize::from_str_radix(size_line.trim_end(), 16).expect("a chunk size is hexadecimal");
        let mut chunk = vec![0_u8; size];
        request
            .read_exact(&mut chunk)
            .await
            .expect("the emitter sends every byte of a chunk");
        let mut chunk_end = [0_u8; 2];
        request
            .read_exact(&mut chunk_end)
            .await
            .expect("the emitter ends every chunk");
        // The last chunk is the empty one.
        if size == 0 {
            break;
        }
        body.extend_from_slice(&chunk);
    }
    let decoded = decompress_frames(&body);
    let reader = RowBinaryValueReader::new(
        decoded.as_slice(),
        RowBinaryFormat::RowBinaryWithNamesAndTypes,
    )
    .assured("each insert starts with its declared column names and types");
    let header = reader
        .header()
        .assured("the selected format includes a header");
    assert_eq!(header.names.first().map(String::as_str), Some("id"));
    let mut ids = Vec::new();
    for row in reader.rows() {
        let row = row.assured("the inserted row matches its binary header");
        let Some(Value::Int64(id)) = row.first() else {
            panic!("the first insert column holds the test row's Int64 identity");
        };
        ids.push(*id);
    }
    ids
}

/// The bytes the native compressed frames of an insert body hold, frame after frame.
///
/// A frame is a checksum, a header and a compressed block. The header is the method byte, then the
/// frame's size after its checksum and the size its block decompresses to, both four little-endian
/// bytes. The driver compresses with LZ4.
fn decompress_frames(mut frames: &[u8]) -> Vec<u8> {
    let mut decompressed = Vec::new();
    while !frames.is_empty() {
        let header = frames
            .get(FRAME_CHECKSUM_BYTES..FRAME_BLOCK_START)
            .expect("a frame starts with its checksum and its header");
        assert_eq!(
            header[0], LZ4_METHOD,
            "the driver compresses an insert with LZ4"
        );
        let after_checksum = little_endian_size(&header[1..5]);
        let original = little_endian_size(&header[5..9]);
        let frame_end = FRAME_CHECKSUM_BYTES
            .checked_add(after_checksum)
            .expect("a frame's size is that of the body it arrived in");
        let block = frames
            .get(FRAME_BLOCK_START..frame_end)
            .expect("a frame holds the block its header sizes");
        let text = lz4_flex::block::decompress(block, original)
            .expect("the driver's LZ4 block decompresses");
        assert_eq!(
            text.len(),
            original,
            "a block decompresses to the size its header names"
        );
        decompressed.extend_from_slice(&text);
        frames = frames
            .get(frame_end..)
            .expect("the next frame starts where this one ends");
    }
    decompressed
}

/// A size a frame header writes as four little-endian bytes.
fn little_endian_size(bytes: &[u8]) -> usize {
    let bytes: [u8; 4] = bytes.try_into().expect("a frame size is four bytes");
    usize::try_from(u32::from_le_bytes(bytes))
        .expect("Nervix builds for 64-bit targets only, where usize holds every u32")
}

/// ClickHouse refusing every insert that holds [`UNPARSABLE`] or [`TOO_LONG`], for the first of
/// them it reads.
fn refuse_unparsable_and_too_long(rows: &[i64]) -> Answer {
    for &row in rows {
        if row == UNPARSABLE {
            return CANNOT_PARSE_NUMBER;
        }
        if row == TOO_LONG {
            return TOO_LARGE_STRING_SIZE;
        }
    }
    Answer::Stored
}

/// A ClickHouse emitter opened against a scripted server, and the host it reports through.
struct OpenedEmitter {
    emitter: ClickHouseTableEmitter,
    host: FakeEmitterHost,
    /// The resolver the emitter's client dials through.
    _dns: Fixture,
}

impl OpenedEmitter {
    /// An emitter that writes to `server` in inserts of at most `max_messages` rows whose body is
    /// at most `max_size`.
    async fn open(server: &ScriptedClickHouse, max_messages: u32, max_size: &str) -> Self {
        let dns = Fixture::start().await;
        let host = FakeEmitterHost::default().with_dns(dns.dns());
        let mut emitter = <ClickHouseTableEmitter as nervix_connector::EmitterConnector>::open(
            ClickHouseTableEmitterConfig {
                config: vec![
                    ClientConfigEntry {
                        key: "addr".to_string(),
                        value: server.addr(),
                    },
                    ClientConfigEntry {
                        key: "timeout_ms".to_string(),
                        value: GENEROUS_TIMEOUT_MS.to_string(),
                    },
                ],
                table: ClickHouseTableName::parse("events").expect("valid table name"),
                target_columns: vec!["id".to_string()],
                batch: EmitterBatchPolicy {
                    max_messages: BatchMessageLimit::try_from(max_messages)
                        .expect("every check lets an insert carry rows"),
                    max_size: max_size.parse().expect("every check writes a valid size"),
                },
            },
            host.host(),
        )
        .await
        .expect("opening prepares the client without reaching the server");
        emitter.column_types = Some(BTreeMap::from([
            ("id".to_string(), TypeDesc::Int64),
            ("payload".to_string(), TypeDesc::String),
        ]));
        Self {
            emitter,
            host,
            _dns: dns,
        }
    }

    /// Writes `rows` through the emitter's own `publish`, as its host does.
    async fn publish(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> PerRecordOutcomeParts<EmitterRecordPosition> {
        self.emitter.publish(rows).await.into_parts()
    }
}

/// The one mapped column of every write in these checks.
fn id_column() -> [String; 1] {
    ["id".to_string()]
}

/// A batch whose `id` column holds `ids`.
fn ids(ids: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        StdArc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![StdArc::new(Int64Array::from(ids.to_vec()))],
    )
    .expect("the batch matches its schema")
}

/// Carrier `batch_index` of a write, selecting `rows` of `batch`.
fn carrier<'a>(
    batch_index: usize,
    batch: &'a RecordBatch,
    rows: &'a [usize],
) -> MappedEmitterCarrier<'a> {
    MappedEmitterCarrier {
        batch_index,
        batch,
        selected_rows: rows,
        occurred_at: mapped_at(batch_index),
        acknowledgements: None,
    }
}

/// When carrier `batch_index` was mapped, a time of its own that the rejection of one of its rows
/// reports.
fn mapped_at(batch_index: usize) -> Timestamp {
    let index = i64::try_from(batch_index).expect("a check writes a handful of carriers");
    let nanos = 1_000_000_i64
        .checked_add(index)
        .expect("a handful of nanoseconds past a millisecond fits i64");
    Timestamp::from_unix_nanos(nanos)
}

/// Where row `row_index` of carrier `batch_index` sits in the host's batches.
fn at(batch_index: usize, row_index: usize) -> EmitterRecordPosition {
    EmitterRecordPosition {
        batch_index,
        row_index,
    }
}

/// What the rejection of one row says, without the reference each rejection draws afresh.
#[derive(Debug, PartialEq, Eq)]
struct Rejection {
    position: EmitterRecordPosition,
    class: RejectedErrorClass,
    operation: MessageErrorOperation,
    message: String,
    external_code: Option<ExternalErrorCode>,
    occurred_at: Timestamp,
}

impl Rejection {
    /// What `rejected` says about its row.
    fn of(rejected: &RejectedEmitterMember<EmitterRecordPosition>) -> Self {
        assert!(
            rejected.error.fields.is_empty(),
            "a ClickHouse rejection names no field"
        );
        Self {
            position: rejected.id,
            class: rejected.error.class,
            operation: rejected.error.operation,
            message: rejected.error.message.clone(),
            external_code: rejected.error.external_code.clone(),
            occurred_at: rejected.error.occurred_at,
        }
    }

    /// What every rejection of a write says, in the order the write rejected its rows.
    fn all(outcome: &PerRecordOutcomeParts<EmitterRecordPosition>) -> Vec<Self> {
        outcome.rejected.iter().map(Self::of).collect()
    }

    /// The rejection of the row at `position`, which ClickHouse refused with `exception`.
    fn refused(position: EmitterRecordPosition, exception: &'static str) -> Self {
        Self {
            position,
            class: RejectedErrorClass::Refused,
            operation: MessageErrorOperation::Publish,
            message: format!("CLICKHOUSE rejected record with {exception}"),
            external_code: ExternalErrorCode::new(exception),
            occurred_at: mapped_at(position.batch_index),
        }
    }
}

/// The failure a write ended with, the publish of the ClickHouse emitter.
fn write_failure(
    outcome: &PerRecordOutcomeParts<EmitterRecordPosition>,
) -> &Report<EmitterWriteError> {
    let failure = outcome
        .infrastructure_error
        .as_ref()
        .expect("the write failed");
    assert_eq!(
        *failure.current_context(),
        EmitterWriteError::Publish {
            connector: ConnectorKind::ClickHouse.keyword(),
        }
    );
    failure
}

/// An unsupported carrier type fails the entire write before the first insert.
#[nervix_primitives::test]
async fn an_unsupported_carrier_type_fails_the_write_before_any_insert() {
    let mut server = ScriptedClickHouse::start(|_| Answer::Stored).await;
    let mut emitter = OpenedEmitter::open(&server, 4, "1KiB").await;
    let first = ids(&[1, 2]);
    let durations = RecordBatch::try_new(
        StdArc::new(Schema::new(vec![Field::new(
            "id",
            DataType::Duration(TimeUnit::Nanosecond),
            false,
        )])),
        vec![StdArc::new(DurationNanosecondArray::from(vec![1_000]))],
    )
    .expect("the batch matches its schema");
    let columns = id_column();

    let outcome = emitter
        .publish(MappedEmitterRows {
            target_columns: &columns,
            carriers: vec![carrier(0, &first, &[0, 1]), carrier(1, &durations, &[0])],
        })
        .await;

    assert_eq!(outcome.delivered, []);
    assert_eq!(Rejection::all(&outcome), []);
    let failure = write_failure(&outcome);
    assert!(
        failure.frames().any(|frame| matches!(
            frame.downcast_ref::<RowEncodingError>(),
            Some(RowEncodingError::UnsupportedColumn { column, .. }) if column == "id"
        )),
        "the column's typed refusal stays beneath the publish: {failure:?}"
    );
    assert_eq!(server.inserts(), Vec::<Vec<i64>>::new());
    assert_eq!(emitter.host.observations().payloads, []);
}

/// A selection outside the batch fails the entire write before the first insert.
#[nervix_primitives::test]
async fn a_selection_outside_the_batch_fails_the_write_before_any_insert() {
    let mut server = ScriptedClickHouse::start(|_| Answer::Stored).await;
    let mut emitter = OpenedEmitter::open(&server, 4, "1KiB").await;
    let batch = ids(&[1, 2]);
    let columns = id_column();

    let outcome = emitter
        .publish(MappedEmitterRows {
            target_columns: &columns,
            carriers: vec![carrier(0, &batch, &[0, 2])],
        })
        .await;

    assert_eq!(outcome.delivered, []);
    assert_eq!(Rejection::all(&outcome), []);
    let failure = write_failure(&outcome);
    assert!(
        failure.frames().any(|frame| matches!(
            frame.downcast_ref::<RowEncodingError>(),
            Some(RowEncodingError::RowOutOfBounds { row: 2, rows: 2 })
        )),
        "the row's typed refusal stays beneath the publish: {failure:?}"
    );
    assert_eq!(server.inserts(), Vec::<Vec<i64>>::new());
    assert_eq!(emitter.host.observations().payloads, []);
}

/// Rows whose one insert would exceed `MAX SIZE` are split across smaller inserts, one of them
/// carrying rows of two carriers. Each insert is measured at the body it sends, the split is
/// reported to the host, and every row is delivered once.
#[nervix_primitives::test]
async fn rows_over_max_size_together_are_split_across_inserts_and_each_is_delivered_once() {
    let mut server = ScriptedClickHouse::start(|_| Answer::Stored).await;
    let mut emitter = OpenedEmitter::open(&server, 4, "26B").await;
    let first = ids(&[1, 22, 333]);
    let second = ids(&[4]);
    let columns = id_column();

    let outcome = emitter
        .publish(MappedEmitterRows {
            target_columns: &columns,
            carriers: vec![carrier(0, &first, &[0, 1, 2]), carrier(1, &second, &[0])],
        })
        .await;

    assert_eq!(outcome.delivered, [at(0, 0), at(0, 1), at(0, 2), at(1, 0)]);
    assert_eq!(Rejection::all(&outcome), []);
    assert!(outcome.infrastructure_error.is_none());
    // Each request carries a 10-byte header and fits exactly two eight-byte rows.
    assert_eq!(server.inserts(), [vec![1, 22], vec![333, 4],]);
    let observations = emitter.host.observations();
    assert_eq!(observations.subdivisions, 1);
    assert_eq!(
        observations.payloads,
        [
            EmitterPayloadMeasurement::sized(2, 26),
            EmitterPayloadMeasurement::sized(2, 26),
        ]
    );
}

/// A row whose own insert exceeds `MAX SIZE` is refused in Nervix's own `limit` class, naming the
/// body `MAX SIZE` measures, and never reaches ClickHouse, while the rows around it are inserted.
#[nervix_primitives::test]
async fn a_row_over_max_size_alone_is_refused_and_the_rows_around_it_are_inserted() {
    let mut server = ScriptedClickHouse::start(|_| Answer::Stored).await;
    let mut emitter = OpenedEmitter::open(&server, 3, "45B").await;
    let columns = ["id".to_string(), "payload".to_string()];
    let large = "x".repeat(40);
    let batch = RecordBatch::try_new(
        StdArc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ])),
        vec![
            StdArc::new(Int64Array::from(vec![1, 2, 3])),
            StdArc::new(StringArray::from(vec!["", large.as_str(), ""])),
        ],
    )
    .assured("a three-row batch supplies both declared columns");

    let outcome = emitter
        .publish(MappedEmitterRows {
            target_columns: &columns,
            carriers: vec![carrier(0, &batch, &[0, 1, 2])],
        })
        .await;

    assert_eq!(outcome.delivered, [at(0, 0), at(0, 2)]);
    assert_eq!(
        Rejection::all(&outcome),
        [Rejection {
            position: at(0, 1),
            class: RejectedErrorClass::Limit,
            operation: MessageErrorOperation::Encode,
            message: "CLICKHOUSE TABLE RowBinaryWithNamesAndTypes body of one row measures 74 \
                      bytes, above MAX SIZE 45B"
                .to_string(),
            external_code: None,
            occurred_at: mapped_at(0),
        }]
    );
    assert!(outcome.infrastructure_error.is_none());
    assert_eq!(server.inserts(), [vec![1], vec![3]]);
}

/// ClickHouse refusing a multi-row insert for one of its rows has every row of it inserted alone.
/// The rows of both carriers that land alone are delivered, and each row refused again is rejected
/// with the exception ClickHouse refused it with as its code. A row its carrier does not select is
/// never sent.
#[nervix_primitives::test]
async fn a_multi_row_insert_refused_for_its_rows_is_isolated_row_by_row_across_carriers() {
    let mut server = ScriptedClickHouse::start(refuse_unparsable_and_too_long).await;
    let mut emitter = OpenedEmitter::open(&server, 4, "1KiB").await;
    let first = ids(&[2, 1]);
    let second = ids(&[3, 5, 4]);
    let columns = id_column();

    let outcome = emitter
        .publish(MappedEmitterRows {
            target_columns: &columns,
            carriers: vec![carrier(0, &first, &[0, 1]), carrier(1, &second, &[0, 2])],
        })
        .await;

    assert_eq!(outcome.delivered, [at(0, 1), at(1, 0)]);
    assert_eq!(
        Rejection::all(&outcome),
        [
            Rejection::refused(at(0, 0), "CANNOT_PARSE_NUMBER"),
            Rejection::refused(at(1, 2), "TOO_LARGE_STRING_SIZE"),
        ]
    );
    assert!(outcome.infrastructure_error.is_none());
    assert_eq!(
        server.inserts(),
        [
            vec![UNPARSABLE, 1, 3, TOO_LONG],
            vec![UNPARSABLE],
            vec![1],
            vec![3],
            vec![TOO_LONG],
        ]
    );
    // The split prepared one insert; the rows inserted alone are a retry of it.
    assert_eq!(
        emitter.host.observations().payloads,
        [EmitterPayloadMeasurement::sized(4, 42)]
    );
}

/// A connection lost during row isolation reports just that insert's row. Earlier rows keep
/// the answers ClickHouse gave them, and later rows remain available for a normal retry.
#[nervix_primitives::test]
async fn a_connection_lost_while_rows_are_isolated_fails_the_write_and_keeps_earlier_answers() {
    let lost = 3;
    let mut server = ScriptedClickHouse::start(move |rows: &[i64]| {
        if let [id] = rows
            && *id == lost
        {
            return Answer::HangUp;
        }
        refuse_unparsable_and_too_long(rows)
    })
    .await;
    let mut emitter = OpenedEmitter::open(&server, 4, "1KiB").await;
    let first = ids(&[1, 2]);
    let second = ids(&[3, 4]);
    let columns = id_column();

    let outcome = emitter
        .publish(MappedEmitterRows {
            target_columns: &columns,
            carriers: vec![carrier(0, &first, &[0, 1]), carrier(1, &second, &[0, 1])],
        })
        .await;

    assert_eq!(outcome.delivered, [at(0, 0)]);
    assert_eq!(
        Rejection::all(&outcome),
        [Rejection::refused(at(0, 1), "CANNOT_PARSE_NUMBER")]
    );
    assert_eq!(outcome.lost_in_flight, [at(1, 0)]);
    let failure = write_failure(&outcome);
    assert!(
        failure.frames().any(|frame| matches!(
            frame.downcast_ref::<ClickHouseWriteError>(),
            Some(ClickHouseWriteError::Driver(ClickHouseError::Network(_)))
        )),
        "the lost connection stays beneath the publish: {failure:?}"
    );
    assert_eq!(
        server.inserts(),
        [
            vec![1, UNPARSABLE, lost, TOO_LONG],
            vec![1],
            vec![UNPARSABLE],
            vec![lost],
        ]
    );
}

#[nervix_primitives::test]
async fn a_connection_lost_reports_only_the_rows_in_the_interrupted_insert() {
    let mut server = ScriptedClickHouse::start(|rows| {
        if rows.contains(&3) {
            Answer::HangUp
        } else {
            Answer::Stored
        }
    })
    .await;
    let mut emitter = OpenedEmitter::open(&server, 2, "1KiB").await;
    let first = ids(&[1, 2, 3]);
    let second = ids(&[4, 5]);
    let columns = id_column();
    let outcome = emitter
        .publish(MappedEmitterRows {
            target_columns: &columns,
            carriers: vec![carrier(0, &first, &[0, 1, 2]), carrier(1, &second, &[0, 1])],
        })
        .await;

    assert_eq!(outcome.delivered, [at(0, 0), at(0, 1)]);
    assert!(outcome.rejected.is_empty());
    assert_eq!(outcome.lost_in_flight, [at(0, 2), at(1, 0)]);
    write_failure(&outcome);
    assert_eq!(server.inserts(), [vec![1, 2], vec![3, 4],]);
}

/// An insert of one row that ClickHouse refuses rejects that row with the exception as its code;
/// it is neither isolated nor sent again, and the rows inserted beside it land.
#[nervix_primitives::test]
async fn a_refused_single_row_insert_rejects_its_row_with_the_exception_as_its_code() {
    let mut server = ScriptedClickHouse::start(refuse_unparsable_and_too_long).await;
    let mut emitter = OpenedEmitter::open(&server, 1, "1KiB").await;
    let batch = ids(&[1, 2, 3]);
    let columns = id_column();

    let outcome = emitter
        .publish(MappedEmitterRows {
            target_columns: &columns,
            carriers: vec![carrier(0, &batch, &[0, 1, 2])],
        })
        .await;

    assert_eq!(outcome.delivered, [at(0, 0), at(0, 2)]);
    assert_eq!(
        Rejection::all(&outcome),
        [Rejection::refused(at(0, 1), "CANNOT_PARSE_NUMBER")]
    );
    assert!(outcome.infrastructure_error.is_none());
    assert_eq!(server.inserts(), [vec![1], vec![UNPARSABLE], vec![3]]);
}

/// The HTTP interface refusing an insert as too large has a multi-row insert isolated like a
/// ClickHouse refusal, and a row it refuses so alone is over the destination's limit, with no code,
/// since that answer names no ClickHouse exception.
#[nervix_primitives::test]
async fn a_row_refused_as_too_large_is_over_the_destination_limit_with_no_code() {
    let mut server = ScriptedClickHouse::start(|rows: &[i64]| {
        if rows.len() > 1 || rows.contains(&UNPARSABLE) {
            return Answer::PayloadTooLarge;
        }
        Answer::Stored
    })
    .await;
    let mut emitter = OpenedEmitter::open(&server, 2, "1KiB").await;
    let batch = ids(&[1, 2]);
    let columns = id_column();

    let outcome = emitter
        .publish(MappedEmitterRows {
            target_columns: &columns,
            carriers: vec![carrier(0, &batch, &[0, 1])],
        })
        .await;

    assert_eq!(outcome.delivered, [at(0, 0)]);
    assert_eq!(
        Rejection::all(&outcome),
        [Rejection {
            position: at(0, 1),
            class: RejectedErrorClass::DestinationLimit,
            operation: MessageErrorOperation::Publish,
            message: "CLICKHOUSE rejected record with PAYLOAD_TOO_LARGE".to_string(),
            external_code: None,
            occurred_at: mapped_at(0),
        }]
    );
    assert!(outcome.infrastructure_error.is_none());
    assert_eq!(
        server.inserts(),
        [vec![1, UNPARSABLE], vec![1], vec![UNPARSABLE],]
    );
}

/// ClickHouse refusing a multi-row insert for a reason that is none of its rows fails the write as
/// a whole: no row is inserted alone, delivered or rejected.
#[nervix_primitives::test]
async fn a_multi_row_insert_refused_for_no_row_fails_the_write_without_isolating_its_rows() {
    let mut server = ScriptedClickHouse::start(|_| Answer::Exception {
        code: 202,
        exception: "TOO_MANY_SIMULTANEOUS_QUERIES",
    })
    .await;
    let mut emitter = OpenedEmitter::open(&server, 2, "1KiB").await;
    let batch = ids(&[1, 3]);
    let columns = id_column();

    let outcome = emitter
        .publish(MappedEmitterRows {
            target_columns: &columns,
            carriers: vec![carrier(0, &batch, &[0, 1])],
        })
        .await;

    assert_eq!(outcome.delivered, []);
    assert_eq!(Rejection::all(&outcome), []);
    let failure = write_failure(&outcome);
    assert!(
        failure.frames().any(|frame| matches!(
            frame.downcast_ref::<ClickHouseWriteError>(),
            Some(ClickHouseWriteError::Response { answer: None })
        )),
        "the refusal that names no row stays beneath the publish: {failure:?}"
    );
    assert_eq!(server.inserts(), [vec![1, 3]]);
}

/// ClickHouse answering an insert that its table does not exist fails the write as a
/// misconfiguration that names the table, and the emitter verifies its table again before it writes
/// more.
#[nervix_primitives::test]
async fn an_insert_answered_with_a_missing_table_fails_as_a_misconfiguration_and_reverifies() {
    let mut server = ScriptedClickHouse::start(|_| Answer::Exception {
        code: 60,
        exception: "UNKNOWN_TABLE",
    })
    .await;
    let mut emitter = OpenedEmitter::open(&server, 2, "1KiB").await;
    let batch = ids(&[1]);
    let columns = id_column();

    let outcome = emitter
        .publish(MappedEmitterRows {
            target_columns: &columns,
            carriers: vec![carrier(0, &batch, &[0])],
        })
        .await;

    assert_eq!(outcome.delivered, []);
    assert_eq!(Rejection::all(&outcome), []);
    let failure = outcome
        .infrastructure_error
        .as_ref()
        .expect("the write failed");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Misconfigured {
            connector: ConnectorKind::ClickHouse.keyword(),
        }
    );
    assert_eq!(
        failure.downcast_ref::<MissingExternalEntity>(),
        Some(&MissingExternalEntity {
            kind: TABLE,
            name: "events".to_string(),
        })
    );
    assert!(emitter.emitter.needs_resume());
    assert_eq!(server.inserts(), [vec![1]]);
}
