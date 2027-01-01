/*
 * The shared Rust binding of the Nervix client session.
 *
 * Every host that loads this library drives the same session state machine the Rust client uses:
 * request correlation, leader redirects, reconnection, execution identity across retries,
 * desired-subscription restoration and domain clock re-attachment all happen inside the library.
 * A host never retries, reroutes or reinterprets an outcome on its own.
 *
 * Text
 *   Every string crosses the boundary as a pointer and a byte length. Input strings are UTF-8 and
 *   need no terminator; output strings are UTF-8, are never terminated, and may contain NUL.
 *
 * Errors and ownership
 *   A function that can fail returns an `nx_error *`: NULL on success, otherwise an error the
 *   caller owns and releases with `nx_error_free`. Out-parameters are written only on success.
 *   Every object a function hands out through an out-parameter is owned by the caller and has
 *   exactly one release function. A borrowed pointer an accessor writes stays valid until the
 *   object it was read from is released, and never longer. A producer, a consumer and a delivery
 *   keep the session they came from running: `nx_session_free` releases the host's session, and
 *   the session ends once every producer, consumer and delivery of it is released as well, in any
 *   order.
 *
 * Threads
 *   The library calls no host code: it has no callbacks, so no host function ever runs on a thread
 *   the library owns. Every blocking call runs on the calling thread until it completes, fails,
 *   or is cancelled. A session, a producer, a consumer, a delivery and a batch may be used from
 *   several threads at once; a field list and a batch builder are used from one thread at a time.
 *   Releasing an object while another thread still uses it is the caller's error; releasing an
 *   event, a clock event, a domain clock, a notice, a delivery or a batch while another thread
 *   holds a retained reference to it is not.
 *
 * Cancellation and deadlines
 *   Every blocking call accepts an optional `nx_cancel`. Triggering it, from any thread, makes the
 *   call return NX_ERROR_CANCELLED; a token created with a deadline makes the call return
 *   NX_ERROR_DEADLINE once the deadline passes. Cancelling a wait never rolls back work the server
 *   already admitted: a cancelled durable command keeps its execution reference, and executing
 *   the same `nx_execution` again recovers its outcome; a cancelled submission wait leaves the
 *   batch with its producer; a cancelled read leaves the read with its consumer; a cancelled
 *   settlement may still have settled its delivery. A DELETE ... STATE or UPDATE ... STATE is no
 *   durable command: it goes on after a cancelled wait until it is done, its CANCEL AFTER passes or
 *   its session ends, and executing it again changes the matching rows again.
 *
 * Bulk data
 *   Row events keep the verified frame they were decoded from. `nx_event_frame` borrows those
 *   bytes without copying them. Column accessors copy one whole column into caller-provided
 *   memory in a single call, so reading a batch costs one call per column rather than one per
 *   value. `nx_event_cell_varlen` borrows one string or bytes value without copying it.
 *
 *   Producers and consumers exchange typed Arrow batches, each one canonical Arrow IPC stream: its
 *   schema message, one record batch and the end-of-stream marker, uncompressed, without
 *   dictionaries, with exactly the endpoint's fields and no metadata. A host builds a batch column
 *   by column with `nx_batch_builder`, which copies every buffer it is given before the call
 *   returns, and reads a delivered one column by column from `nx_batch`, one call per level of a
 *   column's type. A host with Arrow tooling of its own may instead submit a stream it wrote with
 *   `nx_producer_submit_ipc`, which copies it, and borrow the stream a delivery carried with
 *   `nx_delivery_ipc`, without a copy.
 */

#ifndef NERVIX_CLIENT_H
#define NERVIX_CLIENT_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct nx_session nx_session;
typedef struct nx_connect_options nx_connect_options;
typedef struct nx_execution nx_execution;
typedef struct nx_outcome nx_outcome;
typedef struct nx_inspection nx_inspection;
typedef struct nx_entity_labels nx_entity_labels;
typedef struct nx_node_inspection nx_node_inspection;
typedef struct nx_user_inspection nx_user_inspection;
typedef enum {
    NX_USER_INSPECTION_DIRECTORY = 1,
    NX_USER_INSPECTION_CURRENT_USER = 2,
    NX_USER_INSPECTION_DESCRIPTION = 3,
    NX_USER_INSPECTION_CREATE_DECLARATION = 4,
    NX_USER_INSPECTION_REFUSED = 5
} nx_user_inspection_kind;
typedef enum {
    NX_USER_ACCESS_ENABLED = 1,
    NX_USER_ACCESS_DISABLED = 2
} nx_user_access_status;
typedef enum {
    NX_USER_INSPECTION_REFUSAL_INVALID_LIMIT = 1,
    NX_USER_INSPECTION_REFUSAL_USER_NOT_FOUND = 2,
    NX_USER_INSPECTION_REFUSAL_REPLY_TOO_LARGE = 3
} nx_user_inspection_refusal;
typedef struct nx_drop_report nx_drop_report;
typedef struct nx_stop_report nx_stop_report;
typedef struct nx_state_change_report nx_state_change_report;
typedef struct nx_memory_warnings nx_memory_warnings;
typedef struct nx_domain_memory nx_domain_memory;
typedef struct nx_cluster_status nx_cluster_status;
typedef struct nx_sync_report nx_sync_report;
typedef enum {
    NX_ENTITY_LABEL_VIEW_COMMITTED = 1,
    NX_ENTITY_LABEL_VIEW_STAGED = 2
} nx_entity_label_view_kind;
typedef struct nx_schema nx_schema;
typedef struct nx_event nx_event;
typedef struct nx_clock_event nx_clock_event;
typedef struct nx_domain_clock nx_domain_clock;
typedef struct nx_notice nx_notice;
typedef struct nx_cancel nx_cancel;
typedef struct nx_error nx_error;
typedef struct nx_suggestions nx_suggestions;
typedef struct nx_fields nx_fields;
typedef struct nx_producer nx_producer;
typedef struct nx_submission_outcome nx_submission_outcome;
typedef struct nx_consumer nx_consumer;
typedef struct nx_delivery nx_delivery;
typedef struct nx_batch nx_batch;
typedef struct nx_batch_builder nx_batch_builder;

/* A client that begins on HTTPS requires HTTPS for every later seed and redirect. An explicit
   requirement also refuses an HTTP initial endpoint. */
typedef enum nx_tls_requirement {
    NX_TLS_PREFERRED = 1,
    NX_TLS_REQUIRED = 2
} nx_tls_requirement;

typedef enum nx_timeout_kind {
    NX_TIMEOUT_CONNECT = 1,
    NX_TIMEOUT_REQUEST = 2,
    NX_TIMEOUT_RETRY = 3,
    NX_TIMEOUT_BACKUP_WAIT = 4,
    /* How long a connection with a call open may go without hearing from the node before the
       session pings it; 30 seconds by default. */
    NX_TIMEOUT_KEEPALIVE_INTERVAL = 5,
    /* How long that ping may go unanswered before the connection is lost and recovered; 20
       seconds by default. */
    NX_TIMEOUT_KEEPALIVE_TIMEOUT = 6,
    /* How long the session remembers a call it cancelled, so that frames the node sent for it are
       ignored; 1 second by default. */
    NX_TIMEOUT_RESET_STREAM_DURATION = 7,
    /* How long a connection attempt to an address of one family runs before an address of the
       other family is tried too; 300 milliseconds by default, 10 milliseconds through 2 seconds
       (RFC 8305). */
    NX_TIMEOUT_CONNECTION_ATTEMPT_DELAY = 8
} nx_timeout_kind;

/* The HTTP/2 receive windows: how many bytes the node may send before the session reads them. */
typedef enum nx_window_kind {
    /* Of one call: 2 MiB by default, 1 through 2147483647 bytes. */
    NX_WINDOW_STREAM = 1,
    /* Of all calls on one connection together: 5 MiB by default, 65535 through 2147483647
       bytes. */
    NX_WINDOW_CONNECTION = 2
} nx_window_kind;

/* The connection's other limits. */
typedef enum nx_limit_kind {
    /* Calls that wait for a connection while it is opened before the next caller waits: 1024 by
       default. */
    NX_LIMIT_CALL_QUEUE_CAPACITY = 1,
    /* The largest header list, headers or trailers, accepted from the node on one call, each field
       counted as its name and value plus 32 bytes: 16 KiB by default. */
    NX_LIMIT_HEADER_LIST_BYTES = 2,
    /* Request bytes one call queues for the connection before it waits for the node to read: 1
       MiB by default. */
    NX_LIMIT_SEND_BUFFER_BYTES = 3,
    /* Calls reset for the node's protocol errors before the connection is ended: 1024 by
       default. */
    NX_LIMIT_MAX_ERROR_RESET_STREAMS = 4,
    /* Cancelled calls remembered at once, so that frames the node sent for them are ignored: 50
       by default. */
    NX_LIMIT_REMEMBERED_RESET_STREAMS = 5,
    /* The DATA framing overhead one connection may hold unread before it is ended, in thousandths
       of the connection window: every nonempty DATA frame shorter than 256 bytes counts its
       shortfall from 256 until it is read. 500, half the window, by default. */
    NX_LIMIT_DATA_FRAME_BUDGET_PERMILLE = 6,
    /* Empty DATA frames that end no call the node may send over the life of one connection, beyond
       the one each call may receive when it opens and after each nonempty DATA frame, before the
       connection is ended: 100 by default. */
    NX_LIMIT_MAX_EMPTY_DATA_FRAMES = 7
} nx_limit_kind;

/* What kind of failure an `nx_error` reports. */
typedef enum nx_error_kind {
    /* An argument was missing, not UTF-8, out of range, or too small for the result. */
    NX_ERROR_INVALID_ARGUMENT = 1,
    /* No session could be opened with the servers and credentials given. */
    NX_ERROR_CONNECT = 2,
    /* The session failed after it was opened. */
    NX_ERROR_TRANSPORT = 3,
    /* Admitted work may have taken effect, and its outcome is not known. For a durable command the
       error carries the execution reference, and executing the same `nx_execution` again recovers
       its outcome. For a settlement the session was lost before the server's answer: the delivery
       may be settled, or delivered again with a new reference. */
    NX_ERROR_UNCERTAIN = 4,
    /* The server refused to serve the request. Nothing was admitted. */
    NX_ERROR_REJECTED = 5,
    /* The call's deadline passed. */
    NX_ERROR_DEADLINE = 6,
    /* The call was cancelled, by its token or by the server. */
    NX_ERROR_CANCELLED = 7,
    /* The session could not retain more subscription events, or more server notices, for the
       caller. */
    NX_ERROR_OVERFLOW = 8,
    /* The server answered with something the protocol does not allow here. */
    NX_ERROR_PROTOCOL = 9,
    /* A column or field was read as a type it does not hold, or a domain clock was read for what
       its state does not carry. */
    NX_ERROR_TYPE = 10,
    /* The session ended and cannot be recovered, or the producer or consumer was closed. */
    NX_ERROR_CLOSED = 11,
    /* The consumer's attachment ended with its session, or when its endpoint moved. The next read
       continues on a restored attachment; no delivery read before the gap can be settled, and the
       server delivers what they carried again. */
    NX_ERROR_INTERRUPTED = 12,
    /* The endpoint no longer has the START generation, schema or contract the handle was opened
       with, or it stopped or was removed: the handle cannot continue, and the host opens a new
       one. nx_producer_reopen_reason and nx_consumer_reopen_reason say why. */
    NX_ERROR_REOPEN_REQUIRED = 13,
    /* A panic in the Nervix client, a defect in the library and never an outcome of the call. It
       poisoned the session the call was made on, so every later call on that session that can
       fail returns this error too; other sessions keep working. The library never ends the
       process, but the process should stop. A call that cannot fail, such as reading a count or a
       kind, returns a neutral value after such a panic: 0, false, NULL or a fixed kind. */
    NX_ERROR_FATAL = 14,
    /* The signed-in credential was superseded. Open a fresh session. */
    NX_ERROR_AUTHENTICATION_REVOKED = 15
} nx_error_kind;

/* What became of a command. */
typedef enum nx_disposition {
    NX_DISPOSITION_COMPLETED = 1,
    NX_DISPOSITION_FAILED = 2,
    NX_DISPOSITION_NOT_LEADER = 3,
    NX_DISPOSITION_TRANSACTION_DETACHED = 4,
    NX_DISPOSITION_TRANSACTION_TAKEN_OVER = 5,
    NX_DISPOSITION_OUTCOME_UNKNOWN = 6,
    NX_DISPOSITION_EXECUTION_REFERENCE_CONFLICT = 7,
    NX_DISPOSITION_EXECUTION_REFERENCE_EXPIRED = 8,
    NX_DISPOSITION_PREVIEW_STALE = 9,
    NX_DISPOSITION_USER_NOT_FOUND = 10,
    NX_DISPOSITION_PASSWORD_TOO_SHORT = 11,
    NX_DISPOSITION_PASSWORD_TOO_LONG = 12,
    NX_DISPOSITION_UNCHANGED = 13,
    NX_DISPOSITION_USER_ACCESS_SELF_TARGET = 14,
    NX_DISPOSITION_LAST_ENABLED_USER = 15
} nx_disposition;

/* Why a resource upload failed. */
typedef enum nx_upload_failure {
    NX_UPLOAD_INVALID_STREAM = 1,
    NX_UPLOAD_RESOURCE_NOT_DECLARED = 2,
    NX_UPLOAD_SIZE_MISMATCH = 3,
    NX_UPLOAD_QUOTA_EXCEEDED = 4,
    NX_UPLOAD_INSTALLATION_FAILED = 5,
    /* The identity already names another archive; the retained upload outcome is unchanged. */
    NX_UPLOAD_IDENTITY_CONFLICT = 6
} nx_upload_failure;

typedef enum nx_completion_status {
    NX_COMPLETION_READY = 1,
    NX_COMPLETION_MISSING_CONTEXT = 2,
    NX_COMPLETION_STALE_CONTEXT = 3,
    NX_COMPLETION_LOOKUP_FAILED = 4
} nx_completion_status;

typedef enum nx_completion_kind {
    NX_COMPLETION_TEXT = 1,
    NX_COMPLETION_LOCAL_DIRECTORY_LOOKUP = 2
} nx_completion_kind;

/* The type of a schema field, or of one level of it. A LIST or FIXED_LIST level holds lists whose
   elements are the next level; nx_schema_field_level reads every level of a field. A subscription's
   list values are read from its frame with a FlatBuffers reader, and an endpoint batch's one level
   at a time. */
typedef enum nx_type {
    NX_TYPE_U8 = 1,
    NX_TYPE_I8 = 2,
    NX_TYPE_U16 = 3,
    NX_TYPE_I16 = 4,
    NX_TYPE_U32 = 5,
    NX_TYPE_I32 = 6,
    NX_TYPE_U64 = 7,
    NX_TYPE_I64 = 8,
    NX_TYPE_F32 = 9,
    NX_TYPE_F64 = 10,
    NX_TYPE_BOOL = 11,
    NX_TYPE_STRING = 12,
    NX_TYPE_BYTES = 13,
    /* Signed nanoseconds since the Unix epoch in UTC, read as int64_t. */
    NX_TYPE_DATETIME = 14,
    NX_TYPE_FIXED_LIST = 15,
    NX_TYPE_LIST = 16,
    /* A DURATION: a signed count of nanoseconds, read as int64_t. */
    NX_TYPE_DURATION = 17,
    /* A DECIMAL: its unscaled integer, the value times ten to its scale, in native byte order: 16
       bytes for a precision up to 38 and 32 above it. nx_schema_field_level_decimal reads its
       precision and scale, and nx_decimal_text writes its canonical text. */
    NX_TYPE_DECIMAL = 18
} nx_type;

/* Which cells of a schema or a batch an accessor reads. */
typedef enum nx_part {
    /* The rows' fields. */
    NX_PART_ROWS = 1,
    /* The branch key's fields. A batch of a parametrized relay has exactly one branch key. */
    NX_PART_BRANCH_KEY = 2
} nx_part;

/* What a cell holds. */
typedef enum nx_cell_state {
    NX_CELL_VALUE = 1,
    NX_CELL_NULL = 2,
    /* The field is sensitive and its value is withheld. */
    NX_CELL_REDACTED = 3
} nx_cell_state;

/* What a subscription event reports. */
typedef enum nx_event_kind {
    NX_EVENT_ROWS = 1,
    /* The subscription lost rows its session did not take in time; `nx_event_row_count` is how
     * many. */
    NX_EVENT_DELIVERY_LOST = 2,
    /* Rows were skipped and the subscription stays open; `nx_event_row_count` is how many. */
    NX_EVENT_ROWS_SKIPPED = 3,
    /* The server ended the subscription's generation, because its relay was redefined or removed,
       or a new session refused to open it again for the same reason; `nx_event_end_reason`
       tells which. It is the generation's last event, and the session never opens the
       generation again. */
    NX_EVENT_ENDED = 4,
    /* The session was lost, leaving a gap before the subscription is restored. */
    NX_EVENT_INTERRUPTED = 5,
    /* The session could not retain more events for this subscription. */
    NX_EVENT_CONSUMER_OVERFLOW = 6,
    /* The session refused for now to open the interrupted subscription again, for the cause
       `nx_event_restoration_cause` reads; the subscription stays interrupted and the session
       tries again after the reported wait. An unanswered reopening ends the session at its
       request deadline; the waiting event reader opens the next session instead. */
    NX_EVENT_RESTORATION_FAILED = 7
} nx_event_kind;

/* Why a subscription's generation ended. */
typedef enum nx_end_reason {
    /* The relay, or the domain that held it, no longer exists. */
    NX_END_RELAY_REMOVED = 1,
    /* The relay was redefined, so the schema the subscription announced no longer describes its
       rows. Subscribing again reads them under the current schema. */
    NX_END_RELAY_CHANGED = 2
} nx_end_reason;

/* Why a session refused for now to open an interrupted subscription again, or to attach an
   interrupted clock again. A clock's restoration reports only IN_TRANSACTION, REJECTED or FAILED. */
typedef enum nx_restoration_cause {
    /* The session holds a transaction, which refuses session-local requests until it ends. */
    NX_RESTORATION_IN_TRANSACTION = 1,
    /* The server refused the subscription's statement. */
    NX_RESTORATION_INVALID_STATEMENT = 2,
    /* The session already holds a subscription of that name. */
    NX_RESTORATION_NAME_IN_USE = 3,
    /* The subscription's filter does not compile against its relay's definition. */
    NX_RESTORATION_INVALID_FILTER = 4,
    /* The serving node could not open the subscription now. */
    NX_RESTORATION_UNAVAILABLE = 5,
    /* The session rejected the request without serving it. */
    NX_RESTORATION_REJECTED = 6,
    /* The library could not send the request, or could not use its reply. */
    NX_RESTORATION_FAILED = 7
} nx_restoration_cause;

/* What a restoration the session refused for now waits for before the library sends it again. Only
   RETRY has a length, which the restoration's retry_after accessor reads; every other wait ends at
   its event. A clock's restoration never waits for ANNOUNCEMENT. */
typedef enum nx_restoration_wait {
    /* The server announces when the cause of the refusal has passed. */
    NX_RESTORATION_WAIT_ANNOUNCEMENT = 1,
    /* The session's transaction ends. */
    NX_RESTORATION_WAIT_TRANSACTION_END = 2,
    /* One of the session's requests in flight has its terminal reply. */
    NX_RESTORATION_WAIT_REQUEST_ANSWERED = 3,
    /* Nothing announces the cause's end: the library sends the restoration again after a declared
       retry, which starts at the restoration backoff and doubles up to its maximum. */
    NX_RESTORATION_WAIT_RETRY = 4
} nx_restoration_wait;

/* What a domain clock event reports. */
typedef enum nx_clock_event_kind {
    /* The serving node's installation of the clock changed, or an attachment the library restored
       on a new session reported the clock again. */
    NX_CLOCK_EVENT_STATE = 1,
    /* The serving node accepted newer progress of its installed paced generation. A tick never
       precedes the state of its generation, which the attach reported, as nx_session_domain_clock
       reads it, or a STATE event reported first. */
    NX_CLOCK_EVENT_TICK = 2,
    /* The server ended the attachment. Nothing more follows about the domain's clock unless the
       session attaches to it again. */
    NX_CLOCK_EVENT_ENDED = 3,
    /* The session holding the attachment ended. The library attaches to the clock again on its
       next session, and the clock that attachment reports follows as a STATE event; changes in
       between are not reported. */
    NX_CLOCK_EVENT_INTERRUPTED = 4,
    /* The session refused for now to attach the interrupted clock again, for the cause
       `nx_clock_event_restoration_cause` reads; the attachment stays interrupted and the session
       tries again later. An attach the session leaves unanswered past the request timeout is not
       reported this way: it ends that session, and the next session attaches the clock again. */
    NX_CLOCK_EVENT_RESTORATION_FAILED = 5
} nx_clock_event_kind;

/* The installation state of one domain clock generation on the serving node. */
typedef enum nx_clock_state {
    /* The generation is stopped and runs no domain work. */
    NX_CLOCK_STOPPED = 1,
    /* The generation is paced and running, and the serving node lacks its committed mapping or an
       assigned clock authority, so its clock cannot be read. */
    NX_CLOCK_UNINSTALLED = 2,
    /* The generation reads actual UTC. */
    NX_CLOCK_UNPACED = 3,
    /* The generation projects UTC through its committed mapping, which nx_clock_event_paced and
       nx_domain_clock_paced read. */
    NX_CLOCK_PACED = 4
} nx_clock_state;

/* Why the server ended an attachment to a domain clock. */
typedef enum nx_clock_end_reason {
    /* The domain no longer exists on the serving node. */
    NX_CLOCK_END_DOMAIN_REMOVED = 1
} nx_clock_end_reason;

/* How urgently a server notice asks for an operator's attention. */
typedef enum nx_notice_level {
    NX_NOTICE_LEVEL_INFO = 1,
    NX_NOTICE_LEVEL_WARNING = 2,
    NX_NOTICE_LEVEL_ERROR = 3
} nx_notice_level;

/* What a server notice reports. A host routes a notice by its kind, never by its text. */
typedef enum nx_notice_kind {
    /* A node of the serving node's live set joined, left, or restarted as a new incarnation. */
    NX_NOTICE_KIND_MEMBERSHIP = 1,
    /* A Raft transition of the serving node, or a membership operation it proposes as leader. */
    NX_NOTICE_KIND_LEADERSHIP = 2,
    /* A committed cluster-parameter revision the serving node installed. */
    NX_NOTICE_KIND_CLUSTER_PARAMETERS = 3,
    /* A failure the runtime of the serving node, or of another node, recovered from. When it is a
       classified error of a graph node, nx_notice_error reads its class and the node. */
    NX_NOTICE_KIND_RUNTIME = 4,
    /* A control-plane failure the serving node recovered from. */
    NX_NOTICE_KIND_CONTROL_PLANE = 5,
    /* A licensing lifecycle observation or policy warning. */
    NX_NOTICE_KIND_LICENSING = 6
} nx_notice_kind;

/* Why the server refused to open a producer or a consumer. Nothing is left attached. */
typedef enum nx_open_refusal {
    NX_OPEN_DOMAIN_NOT_FOUND = 1,
    /* The domain exists and is not running. */
    NX_OPEN_DOMAIN_STOPPED = 2,
    /* The domain has no ingestor or emitter of that name. */
    NX_OPEN_ENDPOINT_NOT_FOUND = 3,
    /* The ingestor or emitter is not a CLIENT endpoint. */
    NX_OPEN_NOT_CLIENT_ENDPOINT = 4,
    /* The endpoint is not running on the node that owns it right now; opening again later may
       succeed. */
    NX_OPEN_ENDPOINT_UNAVAILABLE = 5,
    /* The expected fields differ from the endpoint's in a field, its position, its exact type,
       its nullability or its sensitivity. */
    NX_OPEN_SCHEMA_MISMATCH = 6,
    /* The session already holds as many producers, or consumers, as it may. */
    NX_OPEN_TOO_MANY_ENDPOINTS = 7,
    /* The session's byte budget cannot hold the credit asked for. */
    NX_OPEN_SESSION_CAPACITY_EXHAUSTED = 8,
    /* The credit asked for is larger than one producer or consumer may ask for. */
    NX_OPEN_INVALID_LIMITS = 9,
    /* The session holds a transaction. */
    NX_OPEN_IN_TRANSACTION = 10
} nx_open_refusal;

/* Whether a producer or a consumer is attached. */
typedef enum nx_endpoint_state {
    NX_ENDPOINT_ACTIVE = 1,
    /* The session holding the attachment ended. The next call that needs the attachment, or a
       batch the producer has not sent yet, opens a session and restores it. */
    NX_ENDPOINT_INTERRUPTED = 2,
    /* A new session is opening the endpoint again. */
    NX_ENDPOINT_RESTORING = 3,
    /* The handle cannot continue; the host opens a new one. */
    NX_ENDPOINT_REOPEN_REQUIRED = 4,
    /* The host closed the handle. */
    NX_ENDPOINT_CLOSED = 5
} nx_endpoint_state;

/* Why a handle has to be opened again. */
typedef enum nx_reopen_reason {
    /* The domain stopped, or its START generation ended. */
    NX_REOPEN_DOMAIN_STOPPED = 1,
    NX_REOPEN_ENDPOINT_REMOVED = 2,
    NX_REOPEN_SCHEMA_CHANGED = 3,
    /* The endpoint's contract, acknowledgement policy or granted credit changed. */
    NX_REOPEN_CONTRACT_CHANGED = 4,
    /* The domain was started again since the handle was opened. */
    NX_REOPEN_GENERATION_CHANGED = 5,
    /* The server broke the protocol, or the producer exceeded its credit. */
    NX_REOPEN_PROTOCOL_VIOLATED = 6,
    /* The server refused to restore the endpoint for good; the refusal says why. */
    NX_REOPEN_REFUSED = 7
} nx_reopen_reason;

/* How many acknowledgements of an endpoint may be outstanding at once. */
typedef enum nx_ack_window {
    /* One at a time: ACK SEQUENTIAL. */
    NX_ACK_SEQUENTIAL = 1,
    /* Up to a maximum: ACK PARALLEL MAX. */
    NX_ACK_PARALLEL = 2
} nx_ack_window;

/* Whether a producer's batches are admitted. */
typedef enum nx_admission {
    NX_ADMISSION_OPEN = 1,
    /* The ingestor is quiesced or shedding load: the producer keeps its batches and sends them
       once admission opens. */
    NX_ADMISSION_SUSPENDED = 2
} nx_admission;

/* What became of a submitted batch. */
typedef enum nx_submission_result {
    /* No row of the batch entered the graph. */
    NX_SUBMISSION_NOT_ADMITTED = 1,
    /* Every row completed under the graph's acknowledgement rules. */
    NX_SUBMISSION_COMPLETED = 2,
    /* The batch was admitted and at least one row failed or was interrupted. */
    NX_SUBMISSION_ROW_OUTCOMES = 3,
    /* The batch may have been admitted and processed; replaying it may duplicate its effects. */
    NX_SUBMISSION_OUTCOME_UNKNOWN = 4
} nx_submission_result;

/* Why a batch was not admitted. The library keeps a batch refused as suspended, busy or draining,
   or because its attachment ended, and sends it again, so a submission's outcome reports only an
   invalid batch, an exceeded credit or an ended producer. */
typedef enum nx_submission_refusal {
    /* The batch is not a canonical Arrow IPC batch of the producer's schema within its limits;
       nx_submission_outcome_defect says how. */
    NX_REFUSAL_INVALID_BATCH = 1,
    NX_REFUSAL_SUSPENDED = 2,
    NX_REFUSAL_BUSY = 3,
    /* The ingestor is stopping or moving; the producer's attachment ends. */
    NX_REFUSAL_DRAINING = 4,
    /* Before the batch was admitted, the producer was closed or released or came to need a new
       open, or its session ended and the library knows no server to open another on. */
    NX_REFUSAL_PRODUCER_ENDED = 5,
    /* The batch exceeded the producer's credit. */
    NX_REFUSAL_CREDIT_EXCEEDED = 6
} nx_submission_refusal;

/* What made a refused batch invalid. */
typedef enum nx_batch_defect {
    NX_DEFECT_MALFORMED = 1,
    NX_DEFECT_UNEXPECTED_MESSAGE = 2,
    NX_DEFECT_COMPRESSED = 3,
    NX_DEFECT_SCHEMA_MISMATCH = 4,
    NX_DEFECT_NOT_ONE_BATCH = 5,
    NX_DEFECT_TOO_MANY_ROWS = 6,
    NX_DEFECT_TOO_LARGE = 7,
    NX_DEFECT_INVALID_DATA = 8
} nx_batch_defect;

/* What happened to a submitted row that did not complete. */
typedef enum nx_submission_row_result {
    /* No progress within the ingestor's ACK TIMEOUT; the admitted work may still complete. */
    NX_SUBMISSION_ROW_ACK_TIMED_OUT = 1,
    /* A route, a policy, a downstream node or a consumer's rejection failed the row. */
    NX_SUBMISSION_ROW_REJECTED = 2,
    /* The execution or producer ended before this row's acknowledgement was established. */
    NX_SUBMISSION_ROW_INTERRUPTED = 3,
    /* A RATE LIMIT SKIP clause refused the row; read the wait with
       nx_submission_outcome_row_retry_after. */
    NX_SUBMISSION_ROW_THROTTLED = 4,
    /* A RATE LIMIT PAUSE clause stopped the batch at or before this row; it never entered the
       graph and stays with the producer to send again once admission opens. */
    NX_SUBMISSION_ROW_NOT_TAKEN = 5
} nx_submission_row_result;

/* Why no outcome could be established for a batch. */
typedef enum nx_submission_uncertainty {
    /* The node executing the ingestor, or the connection to it, was lost. */
    NX_UNCERTAINTY_OWNER_LOST = 2,
    /* The session that carried the batch ended before its outcome arrived. */
    NX_UNCERTAINTY_SESSION_LOST = 3
} nx_submission_uncertainty;

/* What the server did with a settlement. */
typedef enum nx_settlement {
    NX_SETTLEMENT_CONFIRMED = 1,
    /* The reference is not the delivery's current attempt: it was retried, timed out or revoked. */
    NX_SETTLEMENT_STALE_REFERENCE = 2,
    NX_SETTLEMENT_WRONG_CONSUMER = 3,
    NX_SETTLEMENT_INVALID_REASON = 4,
    /* The consumer that received the delivery has ended. */
    NX_SETTLEMENT_CONSUMER_ENDED = 5
} nx_settlement;

/* What a dropped entity held when its nodes destroyed it. */
typedef enum nx_discarded_work_kind {
    /* Records an emitter had not delivered. */
    NX_DISCARDED_UNDELIVERED_RECORDS = 1,
    /* Rows a reorderer held until their release time. */
    NX_DISCARDED_HELD_ROWS = 2,
    /* Records a correlator held until their partner arrived. */
    NX_DISCARDED_WAITING_RECORDS = 3,
    /* Messages a REQUIRED WAIT retained until their materialized state was present. */
    NX_DISCARDED_WAITING_MESSAGES = 4,
    /* Payloads an ingestor retained without admitting them. */
    NX_DISCARDED_RETAINED_PAYLOADS = 5,
    NX_DISCARDED_RELAY_MESSAGES = 6,
    /* Messages a node had taken in and not passed on. */
    NX_DISCARDED_UNPROCESSED_MESSAGES = 7
} nx_discarded_work_kind;

/* How a stop ended. */
typedef enum nx_stop_ending {
    /* Every message in motion came to rest before the domain's tasks ended. */
    NX_STOP_COMPLETED = 1,
    /* An operator's request ended the domain's tasks while work was still in motion. */
    NX_STOP_ENFORCED_BY_OPERATOR = 2,
    /* The licensing stop ended the domain's tasks while work was still in motion. */
    NX_STOP_ENFORCED_BY_LICENSING = 3
} nx_stop_ending;

/* What a stop's teardown cut. The first five are states of motion, whose counts overlap: counts of
 * different kinds do not add up to a number of records. */
typedef enum nx_stop_cut_kind {
    /* Steps a node had in hand, and batches it had queued, collected or buffered for a route. */
    NX_STOP_CUT_NODE_WORK_IN_MOTION = 1,
    /* Batches a relay was still delivering to consumers that take them. */
    NX_STOP_CUT_RELAY_BATCHES_IN_MOTION = 2,
    /* A relay that took a batch while the node looked at what the domain held. */
    NX_STOP_CUT_RELAY_ADMITTING = 3,
    /* Records an emitter held to publish, the records of a publish on the wire included. A record
     * its connector confirmed as delivered is not counted, however much of its batch is left. */
    NX_STOP_CUT_EMITTER_RECORDS_IN_MOTION = 4,
    /* Publish attempts of an emitter that were on the wire. */
    NX_STOP_CUT_PUBLISH_ON_THE_WIRE = 5,
    NX_STOP_CUT_REORDERER_ROWS = 6,
    NX_STOP_CUT_CORRELATOR_RECORDS = 7,
    NX_STOP_CUT_REQUIRED_WAIT_MESSAGES = 8,
    NX_STOP_CUT_EMITTER_UNDELIVERED = 9,
    NX_STOP_CUT_BRANCH_LIMIT_ENTRY = 10,
    NX_STOP_CUT_RELAY_BATCHES = 11,
    NX_STOP_CUT_NODE_BATCHES = 12,
    NX_STOP_CUT_INGESTOR_PAUSE_BUFFER = 13
} nx_stop_cut_kind;

/* Why a stop's teardown cut what an entity held. */
typedef enum nx_stop_cut_reason {
    /* The stop ended work that was still in motion: an enforcement's, or a completed stop's, when
     * work moved again after its drain had rested. */
    NX_STOP_CUT_REASON_ENFORCEMENT = 1,
    /* The kind has no saved form yet, so a stop cuts what it holds rather than wait for it. */
    NX_STOP_CUT_REASON_NOT_SAVED_YET = 2,
    /* The stop ended the ingestor's session and the payloads it retained. */
    NX_STOP_CUT_REASON_SESSION_ENDED = 3
} nx_stop_cut_reason;

/* What a statement does with the rows it selects in a state table. */
typedef enum nx_state_change_operation {
    /* DELETE: the rows go. */
    NX_STATE_CHANGE_DELETE = 1,
    /* UPDATE: the rows stay, with the values the statement sets. */
    NX_STATE_CHANGE_UPDATE = 2
} nx_state_change_operation;

/* How a statement's change of one partition ended. */
typedef enum nx_partition_change_outcome {
    /* Every branch of the partition was changed as the statement asks. */
    NX_PARTITION_CHANGE_APPLIED = 1,
    /* The statement ended before it reached every branch. The branches it changed stay changed. */
    NX_PARTITION_CHANGE_CANCELLED = 2,
    /* At least one branch could not be changed, and the statement reached all the others. With
     * NX_STATE_CHANGE_FAILURE_REFUSED the partition's node refused the change instead, and the
     * branches it had not reached stay as they were. */
    NX_PARTITION_CHANGE_FAILED = 3
} nx_partition_change_outcome;

/* Why a statement did not finish its change of a partition. */
typedef enum nx_state_change_cancellation {
    /* The client cancelled the statement, or its session ended. */
    NX_STATE_CHANGE_CANCELLATION_REQUESTED = 1,
    /* The statement's CANCEL AFTER passed. */
    NX_STATE_CHANGE_CANCELLATION_LIMIT_PASSED = 2,
    /* A change of the domain redefined or removed the graph node, or gave its parametrizer other
     * partitions. */
    NX_STATE_CHANGE_CANCELLATION_TARGET_CHANGED = 3
} nx_state_change_cancellation;

/* Why a branch, or a partition as a whole, could not be changed. */
typedef enum nx_state_change_failure {
    /* The condition could not be evaluated on a row of the branch, so none of its rows changed. */
    NX_STATE_CHANGE_FAILURE_CONDITION_FAILED = 1,
    /* A row of the branch needs more memory for the condition than the node can ever give one
     * evaluation, so none of the branch's rows changed. */
    NX_STATE_CHANGE_FAILURE_ROWS_TOO_LARGE = 2,
    /* The branch's task ended before the change was done, so whether its rows changed is not
     * known. */
    NX_STATE_CHANGE_FAILURE_INTERRUPTED = 3,
    /* The node that runs the partition refused the change. */
    NX_STATE_CHANGE_FAILURE_REFUSED = 4,
    /* A value of the SET list could not be computed for the branch's row, so the row stays as it
     * was. */
    NX_STATE_CHANGE_FAILURE_ASSIGNMENT_FAILED = 5,
    /* The WASM guest refused the change, leaving the branch's state as it was. */
    NX_STATE_CHANGE_FAILURE_GUEST_REFUSED = 6,
    /* The WASM guest trapped while changing its state; the live instance was dropped so the next
     * callback restores from the newest save, leaving the change unapplied. */
    NX_STATE_CHANGE_FAILURE_GUEST_TRAPPED = 7,
    /* The WASM guest exceeded its execution limits while changing its state; the live instance was
     * dropped and the change was not applied. */
    NX_STATE_CHANGE_FAILURE_GUEST_LIMIT_EXCEEDED = 8,
    /* The WASM guest returned a scan batch or change reply that did not match its declared table. */
    NX_STATE_CHANGE_FAILURE_GUEST_INVALID_REPLY = 9,
    /* The WASM guest could not be instantiated, restored, or saved for the change. */
    NX_STATE_CHANGE_FAILURE_GUEST_FAILED = 10
} nx_state_change_failure;

/* The safety a SYNC asked for: where the state of every partition had to be. */
typedef enum nx_sync_level {
    /* On the disk of the server that runs the partition. */
    NX_SYNC_LEVEL_DURABLE_TO_OWNER = 1,
    /* On the disk of the server that runs the partition, and on the disks of as many replicas as
     * the statement named. */
    NX_SYNC_LEVEL_DURABLE_TO_REPLICAS = 2,
    /* On the disk of the server that runs the partition, and on the disks of as many replicas as
     * the cluster keeps of every partition. */
    NX_SYNC_LEVEL_DURABLE_TO_ALL_REPLICAS = 3,
    /* On as many replicas as the statement named, at least in memory. */
    NX_SYNC_LEVEL_IN_MEMORY_TO_REPLICAS = 4,
    /* On as many replicas as the cluster keeps of every partition, at least in memory. */
    NX_SYNC_LEVEL_IN_MEMORY_TO_ALL_REPLICAS = 5
} nx_sync_level;

/* How a SYNC ended. */
typedef enum nx_sync_ending {
    /* Every partition reached the level. */
    NX_SYNC_REACHED = 1,
    /* CANCEL from any session, or the interruption of the one that waited, called it off. */
    NX_SYNC_CANCELLED_BY_REQUEST = 2,
    /* Its own CANCEL AFTER passed. */
    NX_SYNC_CANCELLED_BY_LIMIT = 3,
    /* The domain began to stop, which never waits for a SYNC. */
    NX_SYNC_CANCELLED_BY_STOP = 4,
    /* The server that ran it no longer leads the cluster, and the new leader does not go on with
     * it. */
    NX_SYNC_CANCELLED_BY_LEADERSHIP_LOSS = 5,
    /* A partition can no longer reach the level, so it ended without waiting for the others. */
    NX_SYNC_FAILED = 6
} nx_sync_ending;

/* Whether one partition reached the level a SYNC asked for. */
typedef enum nx_partition_sync_outcome {
    /* Everything the partition held at the request is where the level asks for it. */
    NX_PARTITION_SYNC_REACHED = 1,
    /* The statement ended while the partition still waited. */
    NX_PARTITION_SYNC_CANCELLED = 2,
    /* The partition can no longer reach the level for what it held at the request. */
    NX_PARTITION_SYNC_FAILED = 3
} nx_partition_sync_outcome;

/* What a cancelled partition was waiting for. */
typedef enum nx_sync_wait_kind {
    /* A server to run it: none did. */
    NX_SYNC_WAIT_NO_OWNER = 1,
    /* The server that runs it, which had not begun to save it: it took the partition over, started
     * it, handed it to another server, was being replaced by one, or could not be reached. */
    NX_SYNC_WAIT_OWNER = 2,
    /* The server that runs it, which was saving some of its states. */
    NX_SYNC_WAIT_SAVE = 3,
    /* Memory or a free worker on the server that runs it, to save some of its states with. */
    NX_SYNC_WAIT_CAPACITY = 4,
    /* More servers to keep a copy: the cluster has fewer than the level asks for. */
    NX_SYNC_WAIT_SERVERS = 5,
    /* Replicas that had not confirmed their copies yet. */
    NX_SYNC_WAIT_REPLICAS = 6
} nx_sync_wait_kind;

/* Why a partition can no longer reach the level. */
typedef enum nx_sync_failure {
    /* The server that ran the partition was lost. The copy that took its place may lack what
     * changed before the request. */
    NX_SYNC_FAILURE_OWNER_LOST = 1,
    /* The server that runs the partition could not save its state. */
    NX_SYNC_FAILURE_SAVE_FAILED = 2
} nx_sync_failure;

/* A state a graph node keeps. */
typedef enum nx_ownership_state_component {
    /* The metrics a graph node aggregates over its branches. */
    NX_OWNERSHIP_STATE_BRANCH_AGGREGATED = 1,
    /* The branches a graph node has, which name the branches whose own states it keeps. */
    NX_OWNERSHIP_STATE_BRANCH_LIFECYCLE = 2,
    /* The keys a deduplicator has seen within its time. */
    NX_OWNERSHIP_STATE_DEDUPLICATOR = 3,
    /* The positions a Kafka topic ingestor has read, which the domain keeps. */
    NX_OWNERSHIP_STATE_KAFKA_OFFSETS = 4,
    /* The rows of a relay's materialized state. */
    NX_OWNERSHIP_STATE_MATERIALIZED_RELAY = 5,
    /* What a WASM processor's guest saved. */
    NX_OWNERSHIP_STATE_WASM_PROCESSOR = 6,
    /* The windows a window processor has open. */
    NX_OWNERSHIP_STATE_WINDOW_PROCESSOR = 7,
    /* The tensors an inferencer carries from one message to the next. */
    NX_OWNERSHIP_STATE_INFERENCER = 8,
    /* Rows a reorderer holds until their release time. */
    NX_OWNERSHIP_STATE_REORDERER_ROWS = 9,
    /* Records a correlator holds until their partner arrives. */
    NX_OWNERSHIP_STATE_CORRELATOR_RECORDS = 10,
    /* Messages a REQUIRED WAIT retains until their state is present. */
    NX_OWNERSHIP_STATE_REQUIRED_WAIT_MESSAGES = 11,
    /* Records an emitter has not completed at its completion point: the publish confirmation, or
     * the commit. */
    NX_OWNERSHIP_STATE_EMITTER_UNCOMMITTED_RECORDS = 12,
    /* Rows an Iceberg emitter staged for its next commit. */
    NX_OWNERSHIP_STATE_ICEBERG_STAGED_ROWS = 13,
    /* What an ingestor's RATE LIMIT still allows. */
    NX_OWNERSHIP_STATE_RATE_LIMIT_ALLOWANCES = 14
} nx_ownership_state_component;

/* Which kind of execution unit of its entity a partition is. */
typedef enum nx_unit_kind {
    /* The entity's only unit. */
    NX_UNIT_SINGLE = 1,
    /* One of the partitions the entity's branches are divided into. */
    NX_UNIT_PARTITION = 2,
    /* One of the instances an ingestor or an emitter runs as. */
    NX_UNIT_INSTANCE = 3
} nx_unit_kind;

/* What a planned memory figure stands on. */
typedef enum nx_plan_basis {
    /* The MEMORY REQUEST the graph node declares. */
    NX_PLAN_BASIS_REQUEST = 1,
    /* The most the graph node can hold by the limits its graph declares. */
    NX_PLAN_BASIS_MAXIMUM = 2
} nx_plan_basis;

/* What bounds the room a server has for more memory. */
typedef enum nx_memory_room_bound {
    /* Data, the limit on what the server's graphs hold. */
    NX_MEMORY_ROOM_BOUND_DATA = 1,
    /* The RAM the operating system reports as available on the whole server. */
    NX_MEMORY_ROOM_BOUND_AVAILABLE_RAM = 2,
    /* The memory limit of a control group. */
    NX_MEMORY_ROOM_BOUND_CONTROL_GROUP = 3
} nx_memory_room_bound;

/* A class of physical memory. */
typedef enum nx_physical_memory_class {
    /* The RAM of a server. */
    NX_PHYSICAL_MEMORY_CLASS_HOST = 1,
    /* The memory a GPU has of its own. */
    NX_PHYSICAL_MEMORY_CLASS_GPU = 2
} nx_physical_memory_class;

/* What a limit of a graph node applies to. */
typedef enum nx_limited_resource {
    /* The state of a window, which MAX STATE SIZE limits. */
    NX_LIMITED_RESOURCE_WINDOW_STATE = 1,
    /* The state an inferencer carries from message to message, which its STATE SCHEMA sizes. */
    NX_LIMITED_RESOURCE_CARRIED_STATE = 2,
    /* The linear memory of a WASM guest, which MAX MEMORY limits. */
    NX_LIMITED_RESOURCE_GUEST_MEMORY = 3,
    /* The tables of a WASM guest, which MAX TABLE ELEMENTS limits. */
    NX_LIMITED_RESOURCE_GUEST_TABLES = 4
} nx_limited_resource;

/* Why nobody counted the branches of some partitions. */
typedef enum nx_uncounted_reason {
    /* No server runs them. */
    NX_UNCOUNTED_REASON_WITHOUT_SERVER = 1,
    /* The server that runs them gave no answer. */
    NX_UNCOUNTED_REASON_UNANSWERED = 2,
    /* The server that is to run them has yet to install them. */
    NX_UNCOUNTED_REASON_NOT_INSTALLED = 3
} nx_uncounted_reason;

/* ---- Errors ------------------------------------------------------------------------------- */

nx_error_kind nx_error_kind_of(const nx_error *error);
/* The error and every cause behind it, as one message. */
void nx_error_message(const nx_error *error, const uint8_t **message, size_t *message_len);
/* Whether the error names the execution reference of the command it concerns, and that
   reference when it does: an uncertain command, or a backup whose archive failed to download,
   which running the same execution again downloads while the server retains it. */
bool nx_error_execution_reference(const nx_error *error, const uint8_t **reference,
                                  size_t *reference_len);
/* Whether the error is the server's refusal to open a producer or a consumer, which is an
   NX_ERROR_REJECTED, and the refusal when it is. */
bool nx_error_open_refusal(const nx_error *error, nx_open_refusal *refusal);
void nx_error_free(nx_error *error);

/* ---- Cancellation ------------------------------------------------------------------------- */

nx_cancel *nx_cancel_new(void);
/* A token that also expires `deadline_millis` milliseconds from now. The deadline is from 1
   through 86,400,000 milliseconds (one day), the deadlines the Rust client accepts; any other is
   NX_ERROR_INVALID_ARGUMENT. */
nx_error *nx_cancel_with_deadline(uint64_t deadline_millis, nx_cancel **out);
/* Cancels every call waiting on the token, now and later. Safe from any thread. */
void nx_cancel_trigger(const nx_cancel *cancel);
void nx_cancel_free(nx_cancel *cancel);

/* ---- Sessions ----------------------------------------------------------------------------- */

/* An options handle starts with the Rust client's defaults. The host may change it on one thread
   at a time and release it after nx_session_connect: connecting copies the values it needs. Input
   strings and certificate bytes are copied before each setter returns. The client validates all
   URLs, the TLS policy, credentials and deadline bounds when it connects. */
nx_connect_options *nx_connect_options_new(void);
void nx_connect_options_free(nx_connect_options *options);
nx_error *nx_connect_options_basic_auth(nx_connect_options *options, const uint8_t *username,
                                        size_t username_len, const uint8_t *password,
                                        size_t password_len);
nx_error *nx_connect_options_tls_requirement(nx_connect_options *options, int32_t requirement);
nx_error *nx_connect_options_ca_certificate(nx_connect_options *options, const uint8_t *pem,
                                            size_t pem_len);
nx_error *nx_connect_options_add_seed(nx_connect_options *options, const uint8_t *server,
                                      size_t server_len);
/* Milliseconds; each deadline must be from 1 millisecond through 24 hours, and the connection
   attempt delay from 10 milliseconds through 2 seconds. Invalid values are rejected when the
   session connects. */
nx_error *nx_connect_options_timeout(nx_connect_options *options, int32_t kind, uint64_t millis);
/* Bytes; zero and a value above UINT32_MAX are rejected at once, and a window outside its
   nx_window_kind bounds when the session connects. */
nx_error *nx_connect_options_window(nx_connect_options *options, int32_t kind, uint64_t bytes);
/* A count, bytes or thousandths, by nx_limit_kind; zero, and a byte bound, count or share above
   UINT32_MAX, are rejected at once, and a call queue beyond the native channel limit or a data
   frame budget whose share of the connection window this platform cannot address when the
   session connects. */
nx_error *nx_connect_options_limit(nx_connect_options *options, int32_t kind, uint64_t value);

/* Opens a session on `server`, an http or https URI of a node's session endpoint. `domain` may
   be NULL for no selected domain. `options` is required and is read as a snapshot; the host must
   not change or release it while the call runs. */
nx_error *nx_session_connect(const uint8_t *server, size_t server_len, const uint8_t *domain,
                             size_t domain_len, const nx_connect_options *options,
                             const nx_cancel *cancel, nx_session **out);
/* Releases the host's session, which ends once every producer, consumer and delivery of it is
   released too. Events, notices, outcomes and batches read from it stay valid. */
void nx_session_free(nx_session *session);

/* Captures one statement and an execution reference before anything is sent. Only durable commands
   use the reference for outcome recovery; session-local requests have no durable identity. */
nx_error *nx_session_prepare(nx_session *session, const uint8_t *query, size_t query_len,
                             const nx_cancel *cancel, nx_execution **out);
void nx_execution_reference(const nx_execution *execution, const uint8_t **reference,
                            size_t *reference_len);
void nx_execution_free(nx_execution *execution);

/* Runs a prepared statement. For a durable command, running the same execution again after an
   uncertain, cancelled or expired call recovers its outcome instead of running it twice. CREATE
   SUBSCRIPTION, DELETE SUBSCRIPTION and ATTACH or DETACH DOMAIN CLOCK are session-local requests.
   A repeated CREATE, DELETE or ATTACH may be refused after the first succeeded; for example a
   repeated DELETE fails when the subscription is already absent. None recovers the earlier
   outcome under the execution reference. Inspect the session or its events to establish current
   state. DELETE ... STATE and UPDATE ... STATE have no durable outcome either: running one again
   changes the rows that match then, and a SHOW with the same condition lists the rows that match
   now. */
nx_error *nx_session_execute(nx_session *session, const nx_execution *execution,
                             const nx_cancel *cancel, nx_outcome **out);

/* Waits for the next event of any subscription the session holds. The wait continues across a
   lost session: the events of subscriptions restored or opened on the next session follow, and
   NX_ERROR_CLOSED is returned only when no server is known to open another session on. When unread
   events are dropped from the bounded queue, it returns NX_ERROR_OVERFLOW; later reads continue. */
nx_error *nx_session_next_event(nx_session *session, const nx_cancel *cancel, nx_event **out);

/* Reads one bounded completion page for the full input at a UTF-8 byte cursor. `page_size` is
   1..100. Pass a returned continuation to read the next page; NULL starts a new search. */
nx_error *nx_session_suggest(const nx_session *session, const uint8_t *input, size_t input_len,
                             size_t cursor, uint16_t page_size, const uint8_t *continuation,
                             size_t continuation_len, const nx_cancel *cancel,
                             nx_suggestions **out);

/* Each candidate's edit range addresses the input passed to nx_session_suggest. Borrowed text
   pointers remain valid until nx_suggestions_free. A missing continuation returns false. */
nx_completion_status nx_suggestions_status(const nx_suggestions *suggestions);
size_t nx_suggestions_count(const nx_suggestions *suggestions);
nx_error *nx_suggestions_at(const nx_suggestions *suggestions, size_t index,
                             nx_completion_kind *kind, const uint8_t **value,
                             size_t *value_len, uint32_t *start, uint32_t *end,
                             const uint8_t **replacement, size_t *replacement_len);
bool nx_suggestions_continuation(const nx_suggestions *suggestions,
                                  const uint8_t **continuation, size_t *continuation_len);
void nx_suggestions_free(nx_suggestions *suggestions);

/* ---- State inspections -------------------------------------------------------------------- */
/* Retain exact entity metadata independently of outcome. Free with nx_entity_labels_free. */
nx_error *nx_outcome_entity_labels(const nx_outcome *outcome, nx_entity_labels **out);

/* Retain a SHOW NODES reply independently of its outcome. The JSON and names borrow this handle. */
nx_error *nx_outcome_node_inspection(const nx_outcome *outcome, nx_node_inspection **out);
size_t nx_node_inspection_count(const nx_node_inspection *inspection);
/* Returns false when index is outside the list. */
bool nx_node_inspection_name(const nx_node_inspection *inspection, size_t index, const uint8_t **data, size_t *len);
void nx_node_inspection_json(const nx_node_inspection *inspection, const uint8_t **data, size_t *len);
void nx_node_inspection_free(nx_node_inspection *inspection);

/* Retain a typed cluster user inspection (SHOW USERS, SHOW CURRENT USER, DESCRIBE USER,
   SHOW CREATE USER, or typed refusal) independently of its outcome. Free with
   nx_user_inspection_free. All returned byte spans borrow the handle. */
nx_error *nx_outcome_user_inspection(const nx_outcome *outcome, nx_user_inspection **out);
void nx_user_inspection_free(nx_user_inspection *inspection);
nx_user_inspection_kind nx_user_inspection_kind_of(const nx_user_inspection *inspection);
void nx_user_inspection_json(const nx_user_inspection *inspection, const uint8_t **data, size_t *len);
bool nx_user_inspection_revision(const nx_user_inspection *inspection, uint64_t *out);
bool nx_user_inspection_current_user(const nx_user_inspection *inspection, const uint8_t **data, size_t *len);
bool nx_user_inspection_name(const nx_user_inspection *inspection, const uint8_t **data, size_t *len);
bool nx_user_inspection_status(const nx_user_inspection *inspection, nx_user_access_status *out);
bool nx_user_inspection_declaration(const nx_user_inspection *inspection, const uint8_t **data, size_t *len);
bool nx_user_inspection_next_after(const nx_user_inspection *inspection, const uint8_t **data, size_t *len);
size_t nx_user_inspection_user_count(const nx_user_inspection *inspection);
nx_error *nx_user_inspection_user_at(const nx_user_inspection *inspection, size_t index,
                                     const uint8_t **name, size_t *name_len,
                                     nx_user_access_status *status);
size_t nx_user_inspection_label_count(const nx_user_inspection *inspection);
nx_error *nx_user_inspection_label_at(const nx_user_inspection *inspection, size_t index,
                                      const uint8_t **key, size_t *key_len,
                                      const uint8_t **value, size_t *value_len);
bool nx_user_inspection_policy(const nx_user_inspection *inspection, uint64_t *revision,
                               uint64_t *count, uint64_t *key_bytes, uint64_t *value_bytes,
                               uint64_t *bytes);
bool nx_user_inspection_refusal_of(const nx_user_inspection *inspection,
                                   nx_user_inspection_refusal *out);
bool nx_user_inspection_refusal_detail(const nx_user_inspection *inspection,
                                       const uint8_t **data, size_t *len);
void nx_entity_labels_free(nx_entity_labels *labels);
/* All returned byte spans borrow labels, and retain exact UTF-8 including empty values. */
/* Returns false for a cluster-wide user. */
bool nx_entity_labels_domain(const nx_entity_labels *labels, const uint8_t **data, size_t *len);
void nx_entity_labels_entity_kind(const nx_entity_labels *labels, const uint8_t **data, size_t *len);
void nx_entity_labels_entity_name(const nx_entity_labels *labels, const uint8_t **data, size_t *len);
nx_entity_label_view_kind nx_entity_labels_view(const nx_entity_labels *labels);
/* Optional accessors return false when the explicit view has no such field; zero is a value. */
bool nx_entity_labels_revision(const nx_entity_labels *labels, uint64_t *out);
bool nx_entity_labels_transaction_id(const nx_entity_labels *labels, const uint8_t **data, size_t *len);
bool nx_entity_labels_position(const nx_entity_labels *labels, uint64_t *out);
bool nx_entity_labels_planning_basis(const nx_entity_labels *labels, const uint8_t **data, size_t *len);
uint64_t nx_entity_labels_policy_revision(const nx_entity_labels *labels);
void nx_entity_labels_limits(const nx_entity_labels *labels, uint64_t *count, uint64_t *key_bytes, uint64_t *value_bytes, uint64_t *bytes);
size_t nx_entity_labels_count(const nx_entity_labels *labels);
/* Entries are ordered lexicographically by exact key; an invalid index is InvalidArgument. */
nx_error *nx_entity_labels_entry(const nx_entity_labels *labels, size_t index, const uint8_t **key, size_t *key_len, const uint8_t **value, size_t *value_len);

/* Which scope a flat state-table column belongs to. */
typedef enum nx_inspection_column_scope {
    /* The U32 partition number (`partition`). */
    NX_INSPECTION_COLUMN_PARTITION = 1,
    /* A branch key field (`branch.<field>`). */
    NX_INSPECTION_COLUMN_BRANCH = 2,
    /* A column of the inspected state table (`state.<column>`). */
    NX_INSPECTION_COLUMN_STATE = 3,
    /* A field of the key a reorderer's held row is ordered by (`ordering_key.<field>`). */
    NX_INSPECTION_COLUMN_ORDERING_KEY = 4,
    /* A field of the key a correlator's waiting record waits under (`correlation_key.<field>`). */
    NX_INSPECTION_COLUMN_CORRELATION_KEY = 5
} nx_inspection_column_scope;

/* Why one branch's WASM guest state-table scan failed while healthy branches were read. */
typedef enum nx_inspection_branch_failure_reason {
    NX_INSPECTION_BRANCH_FAILURE_MODULE_COMPILATION = 1,
    NX_INSPECTION_BRANCH_FAILURE_INSTANTIATION = 2,
    NX_INSPECTION_BRANCH_FAILURE_INITIALIZATION = 3,
    NX_INSPECTION_BRANCH_FAILURE_STATE_RESTORE = 4,
    NX_INSPECTION_BRANCH_FAILURE_TRAP = 5,
    NX_INSPECTION_BRANCH_FAILURE_LIMIT_EXCEEDED = 6,
    NX_INSPECTION_BRANCH_FAILURE_INVALID_REPLY = 7,
    NX_INSPECTION_BRANCH_FAILURE_GUEST_REFUSED = 8,
    NX_INSPECTION_BRANCH_FAILURE_DEADLINE = 9
} nx_inspection_branch_failure_reason;

/* Retain the typed state envelope independently of outcome. Free with nx_inspection_free. */
nx_error *nx_outcome_inspection(const nx_outcome *outcome, nx_inspection **out);
/* One lossless typed JSON document; borrowed until the inspection handle is freed. */
void nx_inspection_json(const nx_inspection *inspection, const uint8_t **data, size_t *len);
/* False when the inspection is not a refusal or has no refusal detail. Bytes borrow inspection. */
bool nx_inspection_rejection_detail(const nx_inspection *inspection, const uint8_t **data, size_t *len);
/* False when the inspection has no continuation token (last page or refusal). Bytes borrow inspection. */
bool nx_inspection_continuation(const nx_inspection *inspection, const uint8_t **data, size_t *len);
/* False for a flat state table or a typed refusal. Counts include rows omitted from this page. */
bool nx_inspection_counts(const nx_inspection *inspection, uint64_t *branches, uint64_t *rows, uint64_t *bytes);
/* False when this inspection has no resident-state measurement. */
bool nx_inspection_state_memory(const nx_inspection *inspection, uint64_t *private_bytes, uint64_t *shared_input_bytes);
nx_error *nx_inspection_schema(const nx_inspection *inspection, size_t unit, size_t section, nx_schema **out);
/* A verified NXRB RowBatch frame; borrowed until the inspection handle is freed. */
nx_error *nx_inspection_row_frame(const nx_inspection *inspection, size_t unit, size_t section, size_t frame, const uint8_t **data, size_t *len);
/* False for a unit-page inspection or a typed refusal. Table name bytes borrow inspection. */
bool nx_inspection_table(const nx_inspection *inspection, const uint8_t **name, size_t *name_len, uint64_t *rows, size_t *column_count, size_t *frame_count);
/* Scope and unmodified column name of one flat state-table column; bytes borrow inspection. */
nx_error *nx_inspection_table_column(const nx_inspection *inspection, size_t index, nx_inspection_column_scope *scope, const uint8_t **name, size_t *name_len);
/* Flat unparametrized schema matching the state table's columns positionally. Free with nx_schema_free. */
nx_error *nx_inspection_table_schema(const nx_inspection *inspection, nx_schema **out);
/* A verified NXRB RowBatch frame of a flat state table; borrowed until inspection is freed. */
nx_error *nx_inspection_table_row_frame(const nx_inspection *inspection, size_t frame, const uint8_t **data, size_t *len);
/* Number of branches whose guest table scan failed; zero for native tables or refusals. */
size_t nx_inspection_table_branch_failure_count(const nx_inspection *inspection);
/* One failed branch of a flat state table; fingerprint (32 bytes or NULL) and detail (UTF-8 or NULL) borrow inspection. */
nx_error *nx_inspection_table_branch_failure(const nx_inspection *inspection, size_t index, const uint8_t **fingerprint, size_t *fingerprint_len, nx_inspection_branch_failure_reason *reason, const uint8_t **detail, size_t *detail_len);
void nx_inspection_free(nx_inspection *inspection);

/* ---- Drop, stop and sync reports ---------------------------------------------------------- */

/* Retain what dropping entities discarded, independently of outcome. A DROP, or the COMMIT of a
   transaction, that dropped an entity that runs on nodes reports it; every other outcome fails with
   NX_ERROR_INVALID_ARGUMENT. Free with nx_drop_report_free. */
nx_error *nx_outcome_drop_report(const nx_outcome *outcome, nx_drop_report **out);
/* The dropped entities, ordered by kind and then by name. */
size_t nx_drop_report_entity_count(const nx_drop_report *report);
/* One dropped entity's kind as Plexus names it, such as WINDOW PROCESSOR, its name and how many
   kinds of work it discarded, zero when it discarded nothing. Returns false when index is outside
   the list. The bytes borrow the report. */
bool nx_drop_report_entity(const nx_drop_report *report, size_t index, const uint8_t **kind,
                           size_t *kind_len, const uint8_t **name, size_t *name_len,
                           size_t *discarded);
/* One kind of work an entity discarded and how many records, rows, messages or payloads of it,
   summed over the nodes that reported. Returns false when either index is outside its list. */
bool nx_drop_report_discarded(const nx_drop_report *report, size_t entity, size_t index,
                              nx_discarded_work_kind *kind, uint64_t *items);
/* The nodes whose discards are not known, in name order. */
size_t nx_drop_report_unreported_count(const nx_drop_report *report);
bool nx_drop_report_unreported_node(const nx_drop_report *report, size_t index,
                                    const uint8_t **name, size_t *name_len);
void nx_drop_report_free(nx_drop_report *report);

/* Retain how a stop ended and what its teardown cut, independently of outcome. A STOP whose stop
   ended reports it; every other outcome fails with NX_ERROR_INVALID_ARGUMENT. Free with
   nx_stop_report_free. */
nx_error *nx_outcome_stop_report(const nx_outcome *outcome, nx_stop_report **out);
void nx_stop_report_domain(const nx_stop_report *report, const uint8_t **domain,
                           size_t *domain_len);
nx_stop_ending nx_stop_report_ending(const nx_stop_report *report);
/* Whether an operator's request enforced the stop, and its execution reference when it did. */
bool nx_stop_report_enforcing_request(const nx_stop_report *report, const uint8_t **reference,
                                      size_t *reference_len);
/* Every node that ran the domain, in name order. */
size_t nx_stop_report_node_count(const nx_stop_report *report);
/* One node's name, whether its cuts are known and how many it has. A node that left or restarted
   before it reported has no known cuts. Returns false when index is outside the list. */
bool nx_stop_report_node(const nx_stop_report *report, size_t index, const uint8_t **name,
                         size_t *name_len, bool *reported, size_t *cuts);
/* One cut of one entity's work on one node: the entity's kind as Plexus names it, its name, what was
   cut, why, and how many rows, records, messages, batches, steps, publishes or payloads. A node has
   at most one cut of an entity for each kind, and the counts of the states of motion overlap, so
   counts of different kinds do not add up. Returns false when either index is outside its list. The
   bytes borrow the report. */
bool nx_stop_report_cut(const nx_stop_report *report, size_t node, size_t index,
                        const uint8_t **entity_kind, size_t *entity_kind_len,
                        const uint8_t **entity, size_t *entity_len, nx_stop_cut_kind *kind,
                        nx_stop_cut_reason *reason, uint64_t *items);
void nx_stop_report_free(nx_stop_report *report);

/* ---- State change reports ----------------------------------------------------------------- */

/* Retain what a statement that changes a state table changed, independently of outcome. A DELETE or
   UPDATE of state rows that began reports it, also when it was cancelled or failed on part of the
   table. Every other outcome fails with NX_ERROR_INVALID_ARGUMENT. Free with
   nx_state_change_report_free. */
nx_error *nx_outcome_state_change(const nx_outcome *outcome, nx_state_change_report **out);
/* The changed graph node: its kind as Plexus names it, such as DEDUPLICATOR, and its name. The bytes
   borrow the report. */
void nx_state_change_report_entity(const nx_state_change_report *report, const uint8_t **kind,
                                   size_t *kind_len, const uint8_t **name, size_t *name_len);
/* The state table by the name its statements use, such as keys. The bytes borrow the report. */
void nx_state_change_report_table(const nx_state_change_report *report, const uint8_t **name,
                                  size_t *name_len);
nx_state_change_operation nx_state_change_report_operation(const nx_state_change_report *report);
/* One entry for each partition of the graph node, in partition order. */
size_t nx_state_change_report_partition_count(const nx_state_change_report *report);
/* One partition's number and counts. A graph node that runs as one unit, because it has no branches
   or its parametrizer declares one partition, has one entry that is not numbered, and its number is
   written as zero. Branches examined are those the statement reached, whether or not it selected a
   row of theirs, and branches changed those of which at least one row changed. Rows in flight are
   selected rows the statement left alone because a message that brought them is still on its way.
   Returns false when index is outside the list. */
bool nx_state_change_report_partition(const nx_state_change_report *report, size_t index,
                                      bool *numbered, uint32_t *partition,
                                      uint64_t *branches_examined, uint64_t *branches_changed,
                                      uint64_t *rows_changed, uint64_t *rows_in_flight);
/* How the change of one partition ended. The cancellation is written only beside
   NX_PARTITION_CHANGE_CANCELLED, and the failure only beside NX_PARTITION_CHANGE_FAILED. Returns
   false when index is outside the list. */
bool nx_state_change_report_partition_outcome(const nx_state_change_report *report, size_t index,
                                              nx_partition_change_outcome *outcome,
                                              nx_state_change_cancellation *cancellation,
                                              nx_state_change_failure *failure);
/* The first branches on which the change went wrong, at most a hundred, ordered by partition and
   then by fingerprint. */
size_t nx_state_change_report_failed_branch_count(const nx_state_change_report *report);
/* The number of the partition that ran one failed branch, as nx_state_change_report_partition
   writes it, and why the change went wrong there. Returns false when index is outside the list. */
bool nx_state_change_report_failed_branch(const nx_state_change_report *report, size_t index,
                                          bool *numbered, uint32_t *partition,
                                          nx_state_change_failure *failure);
/* One failed branch's opaque 32-byte fingerprint. Returns false for a graph node without branches
   and when index is outside the list. The bytes borrow the report. */
bool nx_state_change_report_failed_branch_fingerprint(const nx_state_change_report *report,
                                                      size_t index, const uint8_t **fingerprint,
                                                      size_t *fingerprint_len);
/* How many more branches the change went wrong on. */
uint64_t nx_state_change_report_failed_branches_not_shown(const nx_state_change_report *report);
void nx_state_change_report_free(nx_state_change_report *report);

/* Retain how a SYNC ended and how far each partition came, independently of outcome. A SYNC that
   ran reports it whether it completed, was cancelled or failed; every other outcome fails with
   NX_ERROR_INVALID_ARGUMENT. Free with nx_sync_report_free. */
nx_error *nx_outcome_sync_report(const nx_outcome *outcome, nx_sync_report **out);
/* The domain whose state the statement saved. */
void nx_sync_report_domain(const nx_sync_report *report, const uint8_t **domain,
                           size_t *domain_len);
nx_sync_level nx_sync_report_level(const nx_sync_report *report);
/* Whether the level names a number of replicas for each partition, and that number, at least one,
   when it does. */
bool nx_sync_report_level_replicas(const nx_sync_report *report, uint32_t *replicas);
nx_sync_ending nx_sync_report_ending(const nx_sync_report *report);
/* Whether the statement's own CANCEL AFTER ended it, and that limit when it did. */
bool nx_sync_report_cancel_after(const nx_sync_report *report, uint64_t *nanos);
/* Every partition whose state is saved, once each, ordered by its entity's kind's text, such as
   window_processor, then by the entity's name, then by the unit and then by the owner. One server
   runs a unit of a graph node, so a unit is one partition. The exception is a graph node that runs
   on every server, such as an HTTP endpoint's ingestor: its unit is a partition on each of them. */
size_t nx_sync_report_partition_count(const nx_sync_report *report);
/* One partition's entity, its kind as Plexus names it, such as WINDOW PROCESSOR, and its name; how
   the partition ended; and how many replicas confirmed its whole state at the level, and how many
   had to: as many as the level asks for, and none for a graph node that runs on every server.
   Returns false when index is outside the list. The bytes borrow the report. */
bool nx_sync_report_partition(const nx_sync_report *report, size_t index,
                              const uint8_t **entity_kind, size_t *entity_kind_len,
                              const uint8_t **entity, size_t *entity_len,
                              nx_partition_sync_outcome *outcome, uint32_t *confirmed,
                              uint32_t *asked);
/* Which execution unit of its entity a partition is. The number among the entity's partitions or
   instances is written only for those two kinds. Returns false when index is outside the list. */
bool nx_sync_report_partition_unit(const nx_sync_report *report, size_t index, nx_unit_kind *kind,
                                   uint64_t *number);
/* The server that ran a partition last, its new one after a move and the lost one after a loss.
   Returns false when none did or index is outside the list. The bytes borrow the report. */
bool nx_sync_report_partition_owner(const nx_sync_report *report, size_t index,
                                    const uint8_t **owner, size_t *owner_len);
/* Why a partition can no longer reach the level. Returns false unless the partition failed. */
bool nx_sync_report_partition_failure(const nx_sync_report *report, size_t index,
                                      nx_sync_failure *failure);
/* What a partition was waiting for, and how many states and how many servers that names, zero for a
   kind that names none. Returns false unless the partition was cancelled. */
bool nx_sync_report_partition_wait(const nx_sync_report *report, size_t index,
                                   nx_sync_wait_kind *kind, size_t *states, size_t *nodes);
/* How many servers keep a copy of a partition, fewer than the level asks for. Returns false unless
   the partition waited for more of them. */
bool nx_sync_report_partition_wait_assigned(const nx_sync_report *report, size_t index,
                                            uint32_t *assigned);
/* One state that still had to be saved, in the order nx_ownership_state_component declares them.
   Returns false when either index is outside its list. */
bool nx_sync_report_partition_wait_state(const nx_sync_report *report, size_t index,
                                         size_t state_index, nx_ownership_state_component *state);
/* One server that keeps a copy and had not confirmed it, in name order. Returns false when either
   index is outside its list. The bytes borrow the report. */
bool nx_sync_report_partition_wait_node(const nx_sync_report *report, size_t index,
                                        size_t node_index, const uint8_t **name,
                                        size_t *name_len);
/* Every graph node that keeps a state with no saved form, so neither a SYNC nor the regular schedule
   saves it, ordered by its kind's text and then by its name. */
size_t nx_sync_report_unsaved_count(const nx_sync_report *report);
/* One such graph node's kind as Plexus names it, such as REORDERER, its name and how many of those
   states it keeps, at least one. Returns false when index is outside the list. The bytes borrow the
   report. */
bool nx_sync_report_unsaved(const nx_sync_report *report, size_t index,
                            const uint8_t **entity_kind, size_t *entity_kind_len,
                            const uint8_t **entity, size_t *entity_len, size_t *states);
/* One of those states, in the order nx_ownership_state_component declares them. Returns false when
   either index is outside its list. */
bool nx_sync_report_unsaved_state(const nx_sync_report *report, size_t index, size_t state_index,
                                  nx_ownership_state_component *state);
void nx_sync_report_free(nx_sync_report *report);

/* ---- Memory warnings ---------------------------------------------------------------------- */

/* Retain what the servers lack of the memory planned for the change the command made, independently
   of outcome. The change was made all the same. A command without such a warning fails with
   NX_ERROR_INVALID_ARGUMENT. Free with nx_memory_warnings_free.

   A planned figure is a number of bytes. It is only a lower bound when something it counts has no
   size limit, and then its at_least is written as true. */
nx_error *nx_outcome_memory_warnings(const nx_outcome *outcome, nx_memory_warnings **out);
/* The servers that lack the room for what the change adds to them, in name order. A command that
   makes several changes warns of each in turn, so a server can be listed more than once. */
size_t nx_memory_warnings_shortfall_count(const nx_memory_warnings *warnings);
/* One server's name, what the change is planned to add to it in all, how much more that is than it
   has room for, and how many graph nodes the change adds to it. Returns false when index is outside
   the list. The bytes borrow the warnings. */
bool nx_memory_warnings_shortfall(const nx_memory_warnings *warnings, size_t index,
                                  const uint8_t **server, size_t *server_len,
                                  uint64_t *planned_bytes, bool *planned_at_least,
                                  uint64_t *short_by_bytes, bool *short_by_at_least,
                                  size_t *nodes);
/* The room that server had when the change was planned, what bounds it, and whether the server read
   every figure its room depends on. A figure it could not read may bound the room more tightly.
   Returns false when index is outside the list. */
bool nx_memory_warnings_shortfall_room(const nx_memory_warnings *warnings, size_t index,
                                       uint64_t *bytes, nx_memory_room_bound *bound,
                                       bool *complete);
/* The path of the control group that bounds that room. Returns false for every other bound and when
   index is outside the list. The bytes borrow the warnings. */
bool nx_memory_warnings_shortfall_control_group(const nx_memory_warnings *warnings, size_t index,
                                                const uint8_t **path, size_t *path_len);
/* One graph node the change adds to one of those servers: its kind as Plexus names it, such as
   DEDUPLICATOR, its name, how many of its partitions or instances the server gets, what these are
   planned to hold together and what that figure stands on. A graph node that runs as one unit counts
   as one. Returns false when either index is outside its list. The bytes borrow the warnings. */
bool nx_memory_warnings_shortfall_node(const nx_memory_warnings *warnings, size_t shortfall,
                                       size_t index, const uint8_t **entity_kind,
                                       size_t *entity_kind_len, const uint8_t **entity,
                                       size_t *entity_len, uint64_t *units,
                                       uint64_t *planned_bytes, bool *planned_at_least,
                                       nx_plan_basis *basis);
/* Another server that has the room for that graph node and that its placement rules allow. Returns
   false when there is none and when either index is outside its list. The bytes borrow the
   warnings. */
bool nx_memory_warnings_shortfall_node_elsewhere(const nx_memory_warnings *warnings,
                                                 size_t shortfall, size_t index,
                                                 const uint8_t **server, size_t *server_len);
/* The graph nodes that are planned before their input has reported how many partitions it has,
   ordered by kind and name. */
size_t nx_memory_warnings_awaiting_count(const nx_memory_warnings *warnings);
/* One of them: its kind as Plexus names it, its name, what is planned for it in all and what that
   figure stands on. What one partition of it is planned to hold is not known yet. Returns false when
   index is outside the list. The bytes borrow the warnings. */
bool nx_memory_warnings_awaiting(const nx_memory_warnings *warnings, size_t index,
                                 const uint8_t **entity_kind, size_t *entity_kind_len,
                                 const uint8_t **entity, size_t *entity_len,
                                 uint64_t *planned_bytes, bool *planned_at_least,
                                 nx_plan_basis *basis);
/* The parametrizers whose input has more partitions than MAX BRANCHES, in name order. */
size_t nx_memory_warnings_crowded_count(const nx_memory_warnings *warnings);
/* One of them: its name, its partitions and its MAX BRANCHES. Every partition holds at least one
   branch, so the parametrizer can hold more than MAX BRANCHES of them. Returns false when index is
   outside the list. The bytes borrow the warnings. */
bool nx_memory_warnings_crowded(const nx_memory_warnings *warnings, size_t index,
                                const uint8_t **parametrizer, size_t *parametrizer_len,
                                uint32_t *partitions, uint64_t *max_branches);
void nx_memory_warnings_free(nx_memory_warnings *warnings);

/* ---- Domain memory ------------------------------------------------------------------------ */

/* Retain what a DESCRIBE DOMAIN found the graph to hold on every server, beside what is planned for
   it, independently of outcome. Every other outcome fails with NX_ERROR_INVALID_ARGUMENT, and so does
   one whose message says that the plan of the graph could not be calculated. Free with
   nx_domain_memory_free.

   A figure of what is held is a measured number of bytes. Its at_least is written as true when
   something it stands for was not measured, so that more can be held. A list a function reads is
   addressed by the indexes of the lists around it, and every function returns false when one of them
   is outside its list. The bytes a function writes borrow the memory. */
nx_error *nx_outcome_domain_memory(const nx_outcome *outcome, nx_domain_memory **out);
/* What the domain holds on all of its servers together, one figure for each class of memory, the RAM
   first. */
size_t nx_domain_memory_total_count(const nx_domain_memory *memory);
bool nx_domain_memory_total(const nx_domain_memory *memory, size_t index,
                            nx_physical_memory_class *memory_class, uint64_t *bytes,
                            bool *at_least);
/* Every server that runs a part of the graph or holds something for it, in name order. */
size_t nx_domain_memory_server_count(const nx_domain_memory *memory);
/* One server's name, and how many of its memories the domain holds something in, its RAM always
   among them. A server that gave no answer has none. */
bool nx_domain_memory_server(const nx_domain_memory *memory, size_t index, const uint8_t **server,
                             size_t *server_len, size_t *memories);
/* Why a server gave no answer, in words. Returns false for a server that answered. */
bool nx_domain_memory_server_unavailable(const nx_domain_memory *memory, size_t index,
                                         const uint8_t **reason, size_t *reason_len);
/* What the server holds for all of its domains, the limit on what its graphs hold, the room it has
   for more, what bounds that room, and whether the server read every figure its room depends on.
   Returns false for a server that gave no answer. */
bool nx_domain_memory_server_reading(const nx_domain_memory *memory, size_t index,
                                     uint64_t *held_bytes, uint64_t *data_limit_bytes,
                                     uint64_t *room_bytes, nx_memory_room_bound *room_bound,
                                     bool *room_complete);
/* The path of the control group that bounds that room. Returns false for every other bound. */
bool nx_domain_memory_server_control_group(const nx_domain_memory *memory, size_t index,
                                           const uint8_t **path, size_t *path_len);
/* What the domain holds in one memory of a server, every allocation once however many graph nodes
   keep it. */
bool nx_domain_memory_server_memory(const nx_domain_memory *memory, size_t server, size_t index,
                                    nx_physical_memory_class *memory_class, uint64_t *bytes,
                                    bool *at_least);
/* Which GPU that memory belongs to, whether it is the memory of one instance of a divided GPU, and
   the number of that instance, which is written only for one. Returns false for the RAM. */
bool nx_domain_memory_server_memory_gpu(const nx_domain_memory *memory, size_t server,
                                        size_t index, const uint8_t **gpu, size_t *gpu_len,
                                        bool *is_instance, uint32_t *instance);
/* Every graph node with a plan, in the order the graph is planned, and then every other one a server
   holds something for. */
size_t nx_domain_memory_graph_node_count(const nx_domain_memory *memory);
/* One graph node's kind as Plexus names it, such as DEDUPLICATOR, its name, and the lengths of the
   lists of its totals and of its servers. */
bool nx_domain_memory_graph_node(const nx_domain_memory *memory, size_t index,
                                 const uint8_t **entity_kind, size_t *entity_kind_len,
                                 const uint8_t **entity, size_t *entity_len, size_t *totals,
                                 size_t *servers);
/* What is planned for all copies the graph node can run, what that figure stands on, and the most
   those copies can hold by the limits the graph declares. A planned figure is only a lower bound when
   something it counts has no size limit, and then its at_least is written as true. Returns false for
   a graph node nothing is planned for. */
bool nx_domain_memory_graph_node_plan(const nx_domain_memory *memory, size_t index,
                                      uint64_t *planned_bytes, bool *planned_at_least,
                                      nx_plan_basis *basis, uint64_t *maximum_bytes,
                                      bool *maximum_at_least);
/* The MEMORY REQUEST of each copy of the graph node. Returns false when it declares none. */
bool nx_domain_memory_graph_node_request(const nx_domain_memory *memory, size_t index,
                                         uint64_t *bytes);
/* What the graph node holds on its servers together in one class of memory, the RAM first. */
bool nx_domain_memory_graph_node_total(const nx_domain_memory *memory, size_t graph_node,
                                       size_t index, nx_physical_memory_class *memory_class,
                                       uint64_t *bytes, bool *at_least);
/* One server that runs a part of the graph node or holds something for it, in name order: its name,
   whether it answered, and in how many of its memories the graph node holds something. A server that
   answered with none measured nothing for the graph node. */
bool nx_domain_memory_graph_node_server(const nx_domain_memory *memory, size_t graph_node,
                                        size_t index, const uint8_t **server, size_t *server_len,
                                        bool *answered, size_t *holdings);
/* What is planned for the part of the graph node that server runs. Returns false when it is to run
   none, and keeps a replica or only still holds something. */
bool nx_domain_memory_graph_node_server_planned(const nx_domain_memory *memory, size_t graph_node,
                                                size_t index, uint64_t *bytes, bool *at_least);
/* What the graph node holds in one memory of that server: what it alone holds, the messages it holds
   by reference, which every graph node that holds them shows and the domain counts once, whether it
   can hold more than these two, and the lengths of the lists of its limits and of its connector's
   buffers. */
bool nx_domain_memory_holdings(const nx_domain_memory *memory, size_t graph_node, size_t server,
                               size_t index, nx_physical_memory_class *memory_class,
                               uint64_t *own_bytes, uint64_t *shared_bytes, bool *at_least,
                               size_t *limits, size_t *buffers);
/* Which GPU that memory belongs to, as nx_domain_memory_server_memory_gpu tells it. */
bool nx_domain_memory_holdings_gpu(const nx_domain_memory *memory, size_t graph_node, size_t server,
                                   size_t index, const uint8_t **gpu, size_t *gpu_len,
                                   bool *is_instance, uint32_t *instance);
/* One limit of the graph node beside its use: the most one copy may use, how many copies run now,
   what they use together and what the fullest of them uses. */
bool nx_domain_memory_holdings_limit(const nx_domain_memory *memory, size_t graph_node,
                                     size_t server, size_t holdings, size_t index,
                                     nx_limited_resource *resource, uint64_t *limit_bytes,
                                     uint64_t *copies, uint64_t *used_bytes,
                                     uint64_t *fullest_bytes);
/* One buffer between an external system and the graph node: the connector and its entity as Plexus
   names them, such as PULSAR and TOPIC, and the buffer's name, such as receive_queue. */
bool nx_domain_memory_holdings_buffer(const nx_domain_memory *memory, size_t graph_node,
                                      size_t server, size_t holdings, size_t index,
                                      const uint8_t **connector, size_t *connector_len,
                                      const uint8_t **entity, size_t *entity_len,
                                      const uint8_t **buffer, size_t *buffer_len);
/* The bytes in that buffer, a part of what the graph node alone holds. Returns false when nobody
   measures it. */
bool nx_domain_memory_holdings_buffer_held(const nx_domain_memory *memory, size_t graph_node,
                                           size_t server, size_t holdings, size_t index,
                                           uint64_t *bytes);
/* What bounds a buffer nobody measures, in words. A bound is no measurement, and some count messages
   rather than bytes. Returns false for a measured buffer. */
bool nx_domain_memory_holdings_buffer_bounded_by(const nx_domain_memory *memory, size_t graph_node,
                                                 size_t server, size_t holdings, size_t index,
                                                 const uint8_t **bounded_by,
                                                 size_t *bounded_by_len);
/* A buffer's accounting state, declared bound, physical owner and observed owner count. The count
   is written only when count_known is true. An empty shared_client identifies an independent
   buffer. limits is the number of configured quantities. */
bool nx_domain_memory_holdings_buffer_details(
    const nx_domain_memory *memory, size_t graph_node, size_t server, size_t holdings, size_t index,
    const uint8_t **accounting, size_t *accounting_len, const uint8_t **declared_bound,
    size_t *declared_bound_len, const uint8_t **owner, size_t *owner_len,
    bool *count_known, uint64_t *count, const uint8_t **shared_client, size_t *shared_client_len,
    size_t *limits);
/* One configured quantity in the buffer's declared unit and scope. */
bool nx_domain_memory_holdings_buffer_limit(
    const nx_domain_memory *memory, size_t graph_node, size_t server, size_t holdings, size_t buffer,
    size_t index, uint64_t *amount, const uint8_t **unit, size_t *unit_len, const uint8_t **scope,
    size_t *scope_len);
/* The live branches of each parametrizer, in name order. */
size_t nx_domain_memory_branches_count(const nx_domain_memory *memory);
/* One parametrizer's name, its MAX BRANCHES, whether the domain runs, how many of its branches live,
   which is zero while the domain is stopped, and in how many entries partitions follow that nobody
   counted. While there are any, more branches can live. */
bool nx_domain_memory_branches(const nx_domain_memory *memory, size_t index,
                               const uint8_t **parametrizer, size_t *parametrizer_len,
                               uint64_t *max_branches, bool *running, uint64_t *counted,
                               size_t *uncounted);
/* Why nobody counted some partitions of that parametrizer, and how many they are. */
bool nx_domain_memory_uncounted(const nx_domain_memory *memory, size_t branches, size_t index,
                                nx_uncounted_reason *reason, uint64_t *partitions);
/* The server those partitions are on. Returns false when they have none. */
bool nx_domain_memory_uncounted_server(const nx_domain_memory *memory, size_t branches,
                                       size_t index, const uint8_t **server, size_t *server_len);
/* Why that server gave no answer, in words. Returns false for every other reason. */
bool nx_domain_memory_uncounted_detail(const nx_domain_memory *memory, size_t branches,
                                       size_t index, const uint8_t **detail, size_t *detail_len);
/* The parametrizers whose input has more partitions than MAX BRANCHES, as
   nx_memory_warnings_crowded tells them. */
size_t nx_domain_memory_crowded_count(const nx_domain_memory *memory);
bool nx_domain_memory_crowded(const nx_domain_memory *memory, size_t index,
                              const uint8_t **parametrizer, size_t *parametrizer_len,
                              uint32_t *partitions, uint64_t *max_branches);
void nx_domain_memory_free(nx_domain_memory *memory);

/* ---- Cluster status ----------------------------------------------------------------------- */

/* Retain what SHOW CLUSTER STATUS says of the node that answered it and the cluster schedule,
   independently of outcome. Every other outcome fails with NX_ERROR_INVALID_ARGUMENT. Free with
   nx_cluster_status_free. */
nx_error *nx_outcome_cluster_status(const nx_outcome *outcome, nx_cluster_status **out);
/* The node that answered. All returned byte spans borrow status. */
void nx_cluster_status_node(const nx_cluster_status *status, const uint8_t **data, size_t *len);
/* The runtime revision whose graphs the node loaded last. Returns false while the node has loaded
   none since it started: it runs no graph. */
bool nx_cluster_status_loaded_revision(const nx_cluster_status *status, uint64_t *revision);
/* The newest revision whose graphs the node could not load, the domain that does not build on it and
   why. Returns false once the node loaded the graphs of that revision or of a later one. */
bool nx_cluster_status_refused_graphs(const nx_cluster_status *status, uint64_t *revision,
                                      const uint8_t **domain, size_t *domain_len,
                                      const uint8_t **reason, size_t *reason_len);
/* How many scheduled units that keep replicated state currently have fewer assigned replicas than
   the cluster asks for. */
size_t nx_cluster_status_under_replicated_unit_count(const nx_cluster_status *status);
/* One under-replicated stateful unit, in domain, entity and unit order. Returns false when index
   is outside the list. When unit_kind is NX_UNIT_SINGLE, has_unit_index is false and unit_index is
   zero; otherwise has_unit_index is true and unit_index is the partition or instance number. All
   returned byte spans borrow status. */
bool nx_cluster_status_under_replicated_unit(const nx_cluster_status *status, size_t index,
                                             const uint8_t **domain, size_t *domain_len,
                                             const uint8_t **entity_kind, size_t *entity_kind_len,
                                             const uint8_t **entity, size_t *entity_len,
                                             nx_unit_kind *unit_kind, bool *has_unit_index,
                                             uint64_t *unit_index, uint32_t *replicas,
                                             uint32_t *requested_replicas);
/* One lossless JSON document of the same facts. */
void nx_cluster_status_json(const nx_cluster_status *status, const uint8_t **data, size_t *len);
void nx_cluster_status_free(nx_cluster_status *status);

/* ---- Outcomes ----------------------------------------------------------------------------- */

nx_disposition nx_outcome_disposition(const nx_outcome *outcome);
/* Returns true and writes the typed upload failure when present. Completed uploads and other
   commands return false without writing `failure`. A null out-parameter is allowed. */
bool nx_outcome_upload_failure(const nx_outcome *outcome, nx_upload_failure *failure);
void nx_outcome_message(const nx_outcome *outcome, const uint8_t **message, size_t *message_len);
bool nx_outcome_execution_reference(const nx_outcome *outcome, const uint8_t **reference,
                                    size_t *reference_len);
size_t nx_outcome_diagnostic_count(const nx_outcome *outcome);
/* One diagnostic. `has_span` says whether `start` and `end`, byte offsets into the query, were
   written. */
nx_error *nx_outcome_diagnostic(const nx_outcome *outcome, size_t index, const uint8_t **message,
                                size_t *message_len, bool *has_span, uint32_t *start,
                                uint32_t *end);
/* Whether the command opened a subscription, and its name and generation when it did. */
bool nx_outcome_subscription(const nx_outcome *outcome, const uint8_t **name, size_t *name_len,
                             uint64_t *generation);
/* Whether the command was a completed BACKUP, and the size and BLAKE3 digest of the archive the
   client verified and wrote to the file the statement names. `digest` points at 32 bytes. */
bool nx_outcome_backup(const nx_outcome *outcome, uint64_t *total_bytes, const uint8_t **digest,
                       size_t *digest_len);
/* Whether the command was a RESTORE that verified its archive, and what its report says: whether
   it was a DRY RUN, how many domains, completed resource versions and models it restores, and
   whether one of its steps failed, which leaves the steps before it applied. */
bool nx_outcome_restore(const nx_outcome *outcome, bool *dry_run, uint64_t *domains,
                        uint64_t *resource_versions, uint64_t *models, bool *failed);
/* The schema of the subscription the command opened. An outcome that opened none fails with
   NX_ERROR_INVALID_ARGUMENT. */
nx_error *nx_outcome_schema(const nx_outcome *outcome, nx_schema **out);
void nx_outcome_free(nx_outcome *outcome);

/* ---- Schemas ------------------------------------------------------------------------------ */

/* The fields of one part. An unparametrized relay's branch key has none. */
nx_error *nx_schema_field_count(const nx_schema *schema, int32_t part, size_t *count);
nx_error *nx_schema_field(const nx_schema *schema, int32_t part, size_t index,
                          const uint8_t **name, size_t *name_len, nx_type *type, bool *nullable,
                          bool *sensitive);
/* How many levels the type of a field has: one for a scalar, and one more for every LIST or
   FIXED_LIST around its innermost element. */
nx_error *nx_schema_field_levels(const nx_schema *schema, int32_t part, size_t index,
                                 size_t *levels);
/* The type at one level of a field: level 0 is the type nx_schema_field reads, and every deeper
   level is the element of the list above it. `length` receives a FIXED_LIST level's element
   count and zero for every other level. A level past the field's innermost element fails with
   NX_ERROR_INVALID_ARGUMENT. */
nx_error *nx_schema_field_level(const nx_schema *schema, int32_t part, size_t index, size_t level,
                                nx_type *type, uint32_t *length);
/* The precision and scale of a DECIMAL level of a field: `precision` digits in all, from 1 to 76,
   `scale` of them after the point, from 0 to the precision. A level that holds no DECIMAL fails
   with NX_ERROR_TYPE, and a level past the field's innermost element with
   NX_ERROR_INVALID_ARGUMENT. */
nx_error *nx_schema_field_level_decimal(const nx_schema *schema, int32_t part, size_t index,
                                        size_t level, uint8_t *precision, uint8_t *scale);
/* Whether the relay is parametrized, and its parametrizer's name when it is. An endpoint's schema is
   never parametrized. */
bool nx_schema_parametrizer(const nx_schema *schema, const uint8_t **name, size_t *name_len);
void nx_schema_free(nx_schema *schema);

/* ---- Events ------------------------------------------------------------------------------- */

nx_event_kind nx_event_kind_of(const nx_event *event);
void nx_event_subscription(const nx_event *event, const uint8_t **name, size_t *name_len,
                           uint64_t *generation);
/* The rows a ROWS event carries, the rows a DELIVERY_LOST or ROWS_SKIPPED event counts, and zero
   for every other event. */
uint64_t nx_event_row_count(const nx_event *event);
/* Why the generation an ENDED event reports ended. Fails with NX_ERROR_TYPE for an event of
   another kind, and with NX_ERROR_INVALID_ARGUMENT for a NULL `reason`. */
nx_error *nx_event_end_reason(const nx_event *event, nx_end_reason *reason);
/* Why the attempt a RESTORATION_FAILED event reports opened nothing. Fails with NX_ERROR_TYPE for
   an event of another kind, and with NX_ERROR_INVALID_ARGUMENT for a NULL `cause`. */
nx_error *nx_event_restoration_cause(const nx_event *event, nx_restoration_cause *cause);
/* Only RESTORATION_FAILED carries these fields: the message, borrowed until the event is released,
   and what the next attempt waits for. Another kind returns NX_ERROR_TYPE. A missing out-parameter
   returns NX_ERROR_INVALID_ARGUMENT. */
nx_error *nx_event_restoration_message(const nx_event *event, const uint8_t **message,
                                       size_t *message_len);
nx_error *nx_event_restoration_wait(const nx_event *event, nx_restoration_wait *wait);
/* The length of a declared retry in nanoseconds. Only a NX_RESTORATION_WAIT_RETRY wait has one;
   any other wait returns NX_ERROR_TYPE. */
nx_error *nx_event_restoration_retry_after(const nx_event *event, uint64_t *retry_after_nanos);
/* Adds a reference. Every reference, including the one `nx_session_next_event` returned, is
   released once with `nx_event_release`; the event and its frame are freed with the last one. */
nx_event *nx_event_retain(nx_event *event);
void nx_event_release(nx_event *event);

/* The schema the rows of a ROWS event follow. This and every accessor below fail with NX_ERROR_TYPE
   for an event that carries no rows, and with NX_ERROR_INVALID_ARGUMENT for a part that is not an
   nx_part or a column the part does not have. */
nx_error *nx_event_schema(const nx_event *event, nx_schema **out);
/* Borrows the verified ServerMessage frame a ROWS event was decoded from. */
nx_error *nx_event_frame(const nx_event *event, const uint8_t **frame, size_t *frame_len);
/* Writes one nx_cell_state byte per cell of a column. `states_len` is the number of cells: the
   batch's rows, or 1 for the branch key. */
nx_error *nx_event_column_states(const nx_event *event, int32_t part, size_t column,
                                 uint8_t *states, size_t states_len);
/* Copies a fixed-width column in native byte order: 1 byte for U8, I8 and BOOL, 2 for U16 and
   I16, 4 for U32, I32 and F32, 8 for U64, I64, F64, DATETIME and DURATION, and a DECIMAL's
   unscaled integer, 16 bytes for a precision up to 38 and 32 above it. `values_len` is the cell
   count times that width. A null or redacted cell is written as zero bytes; its state tells it
   apart. */
nx_error *nx_event_column_fixed(const nx_event *event, int32_t part, size_t column, void *values,
                                size_t values_len);
/* Copies a STRING or BYTES column: `offsets` receives cell count + 1 offsets into `data`, and
   `data_len` the bytes the column needs. With `data` NULL only `data_len` is written, so a caller
   can size its buffer first; a `data_capacity` below `data_len` fails with
   NX_ERROR_INVALID_ARGUMENT after writing `data_len`. */
nx_error *nx_event_column_varlen(const nx_event *event, int32_t part, size_t column,
                                 uint64_t *offsets, size_t offsets_len, uint8_t *data,
                                 size_t data_capacity, size_t *data_len);
/* Borrows one STRING or BYTES value. A null or redacted cell fails with NX_ERROR_TYPE. */
nx_error *nx_event_cell_varlen(const nx_event *event, int32_t part, size_t row, size_t column,
                               const uint8_t **value, size_t *value_len);

/* ---- Domain clocks ------------------------------------------------------------------------ */

/* `ATTACH DOMAIN CLOCK;` and `DETACH DOMAIN CLOCK;` run through nx_session_prepare and
   nx_session_execute like any statement, for the session's selected domain. An attached session
   follows the domain's clock across every reconnection, until it detaches or the server ends the
   attachment.

   An attach that completes leaves the clock its reply reported for nx_session_domain_clock to
   read, before any event about the attachment. An attach the server refuses completes with
   NX_DISPOSITION_FAILED and the server's reason: the session already follows the clock, the domain
   does not exist on the serving node, or the request was refused. An attach whose session was lost
   is sent again on the next session the library opens, and the call fails when none opens. An
   attach that returns NX_ERROR_CANCELLED or NX_ERROR_DEADLINE may still have attached the session:
   repeating the same nx_execution sends another session-local request, which may be refused as
   already attached. nx_session_domain_clock tells whether the session follows the clock. */

/* Waits for the next event about the domain clocks the session follows. Events are coalesced per
   domain, so a caller that reads late receives the newest state and the newest tick of each domain
   rather than every change in between, and tick ids may skip. After an attach to a running paced
   clock, the first event is the tick its serving node accepted last, when it has accepted one, and
   nx_session_domain_clock reads the clock of its generation. A session that follows no clock waits
   until it attaches to one. */
nx_error *nx_session_next_clock_event(nx_session *session, const nx_cancel *cancel,
                                      nx_clock_event **out);

nx_clock_event_kind nx_clock_event_kind_of(const nx_clock_event *event);
/* The domain whose clock the event concerns. */
void nx_clock_event_domain(const nx_clock_event *event, const uint8_t **domain,
                           size_t *domain_len);
/* Only RESTORATION_FAILED carries these fields: the message, borrowed until the event is released,
   and what the next attempt waits for. Another kind returns NX_ERROR_TYPE. A missing out-parameter
   returns NX_ERROR_INVALID_ARGUMENT. */
nx_error *nx_clock_event_restoration_message(const nx_clock_event *event, const uint8_t **message,
                                             size_t *message_len);
nx_error *nx_clock_event_restoration_wait(const nx_clock_event *event, nx_restoration_wait *wait);
/* The length of a declared retry in nanoseconds. Only a NX_RESTORATION_WAIT_RETRY wait has one;
   any other wait returns NX_ERROR_TYPE. */
nx_error *nx_clock_event_restoration_retry_after(const nx_clock_event *event,
                                                uint64_t *retry_after_nanos);
/* The START generation of a STATE or TICK event: the number of STARTs the domain has committed,
   zero before its first. This and every accessor below fail with NX_ERROR_TYPE for an event whose
   kind does not carry what they read. */
nx_error *nx_clock_event_generation(const nx_clock_event *event, uint64_t *generation);
/* The installation state a STATE event reports. */
nx_error *nx_clock_event_state(const nx_clock_event *event, nx_clock_state *state);
/* The committed clock of a STATE event in the PACED state: the tick period and the admission skew
   in nanoseconds, the mapping's logical origin and UTC anchor in signed nanoseconds since the Unix
   epoch, and its time rate. Any out-parameter may be NULL. */
nx_error *nx_clock_event_paced(const nx_clock_event *event, uint64_t *period_nanos,
                               uint64_t *skew_nanos, int64_t *logical_origin,
                               int64_t *utc_anchor, double *time_rate);
/* The progress a TICK event reports: the tick's id, which increases within a generation and may
   skip ids the clock authority coalesced; its logical boundary, the logical origin plus one period
   for every id before it; the clock authority's UTC observation of it; and the serving node's own
   logical reading taken as the frame was built, which anchors a host whose UTC differs from the
   cluster's. The instants are signed nanoseconds since the Unix epoch. Any out-parameter may be
   NULL. */
nx_error *nx_clock_event_tick(const nx_clock_event *event, uint64_t *tick_id,
                              int64_t *logical_boundary, int64_t *authority_utc,
                              int64_t *serving_logical);
/* Why the server ended the attachment an ENDED event reports. */
nx_error *nx_clock_event_end_reason(const nx_clock_event *event, nx_clock_end_reason *reason);
/* Why the attempt a RESTORATION_FAILED event reports attached nothing: IN_TRANSACTION, REJECTED
   or FAILED. */
nx_error *nx_clock_event_restoration_cause(const nx_clock_event *event,
                                           nx_restoration_cause *cause);
/* Adds a reference. Every reference, including the one nx_session_next_clock_event returned, is
   released once with nx_clock_event_release; the event is freed with the last one. */
nx_clock_event *nx_clock_event_retain(nx_clock_event *event);
void nx_clock_event_release(nx_clock_event *event);

/* Reads the clock of `domain` as the session last received it. It never blocks. After
   `ATTACH DOMAIN CLOCK;` completes it is the clock the attach reply carried: the domain's START
   generation and its installation on the serving node, so a host that attaches to a running clock
   knows its committed mapping before it uses a tick. It reflects every clock and tick the session
   has received since, including those of every event nx_session_next_clock_event has already
   returned about the domain, so it is never older than an event a host consumed, and it comes with
   the newest tick the session accepted for its generation. Once the session holding the
   attachment ends, which an NX_CLOCK_EVENT_INTERRUPTED event reports, it is the clock that session
   reported last, without a tick, until the restored attachment reports the clock again. `out` is
   set to NULL when the session follows no clock of the domain: before it attaches, when the server
   refused every attach, once a detach is answered detached or not attached, and once the server
   ends the attachment, which an NX_CLOCK_EVENT_ENDED event reports. A domain name that is not
   valid fails with NX_ERROR_INVALID_ARGUMENT. */
nx_error *nx_session_domain_clock(const nx_session *session, const uint8_t *domain,
                                  size_t domain_len, nx_domain_clock **out);

/* A domain clock is one read of the session: it never changes, and a host reads the session again
   for a newer one. It stays valid after the session is freed. */

/* The domain whose clock was read. */
void nx_domain_clock_domain(const nx_domain_clock *clock, const uint8_t **domain,
                            size_t *domain_len);
/* The START generation: the number of STARTs the domain has committed, zero before its first. */
uint64_t nx_domain_clock_generation(const nx_domain_clock *clock);
/* The installation state of the generation on the serving node. */
nx_clock_state nx_domain_clock_state(const nx_domain_clock *clock);
/* The committed clock of a PACED clock, with nx_clock_event_paced's fields and units. Any other
   state fails with NX_ERROR_TYPE. Any out-parameter may be NULL. */
nx_error *nx_domain_clock_paced(const nx_domain_clock *clock, uint64_t *period_nanos,
                                uint64_t *skew_nanos, int64_t *logical_origin,
                                int64_t *utc_anchor, double *time_rate);
/* Whether the session holds an accepted tick of the clock's generation, and that tick, with
   nx_clock_event_tick's fields and units, when it does. Any out-parameter may be NULL. */
bool nx_domain_clock_tick(const nx_domain_clock *clock, uint64_t *tick_id,
                          int64_t *logical_boundary, int64_t *authority_utc,
                          int64_t *serving_logical);

/* The projections below are the ones the Rust client's attached clock answers with the arithmetic
   the ingestor admits by, so a host computes no mapping itself. They hold for the host's UTC: a host
   whose UTC is offset from the cluster's reads answers shifted by that offset times the rate.
   Instants are signed nanoseconds since the Unix epoch. A STOPPED or UNINSTALLED clock has no
   logical time, and every projection of it fails with NX_ERROR_TYPE; arithmetic that leaves the
   range of 64-bit nanoseconds fails with NX_ERROR_INVALID_ARGUMENT. */

/* The domain's logical time at the UTC instant `utc`: the committed mapping's projection of a
   PACED clock, rounded down to the nanosecond and never before the logical origin, and `utc`
   itself for an UNPACED one. */
nx_error *nx_domain_clock_logical_time_at(const nx_domain_clock *clock, int64_t utc,
                                          int64_t *logical);
/* How many nanoseconds after the UTC instant `utc` the domain's logical time reaches `target`:
   rounded up, so a host that waits it never arrives early, and zero once it has. */
nx_error *nx_domain_clock_wall_duration_until(const nx_domain_clock *clock, int64_t utc,
                                              int64_t target, uint64_t *wait_nanos);
/* The tick centers a `TIMESTAMP AT` ingestor of the domain admits events around at the UTC
   instant `utc`, reconstructed as the ingestor reconstructs them: one period apart, from the
   oldest it retains to the newest it has reached. An event is admitted within the skew of one of
   them. `has_window` is false for an UNPACED clock, whose ingestors admit every timestamp, and the
   centers are written only when it is true. Either center may be NULL. */
nx_error *nx_domain_clock_admission_window(const nx_domain_clock *clock, int64_t utc,
                                           bool *has_window, int64_t *earliest_center,
                                           int64_t *latest_center);
/* Whether a `TIMESTAMP AT` ingestor of the domain admits an event at `event` at the UTC instant
   `utc`. An UNPACED clock admits every event. */
nx_error *nx_domain_clock_admits(const nx_domain_clock *clock, int64_t utc, int64_t event,
                                 bool *admitted);
/* Adds a reference. Every reference, including the one nx_session_domain_clock returned, is
   released once with nx_domain_clock_release; the clock is freed with the last one. */
nx_domain_clock *nx_domain_clock_retain(nx_domain_clock *clock);
void nx_domain_clock_release(nx_domain_clock *clock);

/* ---- Server notices ----------------------------------------------------------------------- */

/* Waits for the next server notice: a condition worth an operator's attention that belongs to no
   request, such as a node joining the cluster or a message error a graph node's route reported
   with. Each notice the session receives is read once, in the order it
   arrived. Notices end with the session that delivered them, including those not read yet: the
   wait continues across a lost session with the notices of the next session the library opens,
   and never opens a session itself. When notices arrive faster than they are read, the library
   drops the ones it holds and the call returns NX_ERROR_OVERFLOW once; the next call returns the
   notices that arrived after the gap. NX_ERROR_CLOSED is returned only when the session ended and
   no server is known to open another session on. */
nx_error *nx_session_next_notice(nx_session *session, const nx_cancel *cancel, nx_notice **out);

/* A notice never changes, and it stays valid after the session is freed. */

/* How urgently the notice asks for an operator's attention. */
nx_notice_level nx_notice_level_of(const nx_notice *notice);
/* What the notice reports, which a host routes the notice by. */
nx_notice_kind nx_notice_kind_of(const nx_notice *notice);
/* The notice's display text, borrowed until the notice is released. A host shows it, and never
   routes by it or parses it. */
void nx_notice_message(const nx_notice *notice, const uint8_t **message, size_t *message_len);
/* Whether the notice reports a classified error of a graph node, and that error when it does: its
   class, as the class's canonical lower-case name such as `evaluation`, `refused` or `limit`; the
   kind of the graph node that produced it, as the model kind's snake_case name such as `junction`,
   `emitter` or `window_processor`; and that node's name. Only a RUNTIME notice reports one, and a
   runtime failure that is no classified error of a graph node, such as a connector failure an
   emitter recovered from, reports none, so nothing is written. The names are borrowed until the
   notice is released. Any out-parameter may be NULL. */
bool nx_notice_error(const nx_notice *notice, const uint8_t **error_class,
                     size_t *error_class_len, const uint8_t **node_kind, size_t *node_kind_len,
                     const uint8_t **node, size_t *node_len);
/* Adds a reference. Every reference, including the one nx_session_next_notice returned, is
   released once with nx_notice_release, on any thread; the notice is freed with the last one. */
nx_notice *nx_notice_retain(nx_notice *notice);
void nx_notice_release(nx_notice *notice);

/* ---- Expected fields ---------------------------------------------------------------------- */

/* The fields a host expects an endpoint to have, exactly: every name, its position, its type at
   every level, its nullability and its sensitivity. An open whose fields differ is refused with
   NX_OPEN_SCHEMA_MISMATCH. A field list is used from one thread at a time. */
nx_fields *nx_fields_new(void);
/* Adds a field whose type starts with `type`, an nx_type. A scalar type completes the field; a
   LIST or FIXED_LIST needs its element next, from nx_fields_element. `length` is a FIXED_LIST's
   element count, from 1 to INT32_MAX, and zero for every other type. `name` follows Nervix's name
   rule, and its ASCII letters are folded to lower case, as a schema reads them back. Adding a
   field while the last one lacks its element fails with NX_ERROR_INVALID_ARGUMENT. */
nx_error *nx_fields_add(nx_fields *fields, const uint8_t *name, size_t name_len, int32_t type,
                        uint32_t length, bool nullable, bool sensitive);
/* Adds the element of the innermost list of the last field, with nx_fields_add's `type` and
   `length`. A field nests at most 32 lists. NX_TYPE_DECIMAL names its digits, so it is added
   with nx_fields_add_decimal or nx_fields_element_decimal and refused here and in nx_fields_add. */
nx_error *nx_fields_element(nx_fields *fields, int32_t type, uint32_t length);
/* Adds a field of a DECIMAL of `precision` digits, from 1 to 76, `scale` of them after the point,
   from 0 to the precision; digits outside those bounds fail with NX_ERROR_INVALID_ARGUMENT. */
nx_error *nx_fields_add_decimal(nx_fields *fields, const uint8_t *name, size_t name_len,
                                uint8_t precision, uint8_t scale, bool nullable, bool sensitive);
/* Adds a DECIMAL of `precision` digits, `scale` of them after the point, as the element of the
   innermost list of the last field. */
nx_error *nx_fields_element_decimal(nx_fields *fields, uint8_t precision, uint8_t scale);

/* ---- Decimals ----------------------------------------------------------------------------- */

/* Writes the canonical text of the DECIMAL whose unscaled integer `words` holds in native byte
   order, under `precision` and `scale`: every digit of the scale written, no exponent, a '-' below
   zero. `words_len` is 16 for a precision up to 38 and 32 above it; words of another length, or
   that hold more digits than the precision, fail with NX_ERROR_INVALID_ARGUMENT. `text_len`
   receives the text's length; with `text` NULL only `text_len` is written, so a caller can size
   its buffer first, and a `text_capacity` below `text_len` fails with NX_ERROR_INVALID_ARGUMENT
   after writing `text_len`. The text is not NUL-terminated. */
nx_error *nx_decimal_text(const uint8_t *words, size_t words_len, uint8_t precision, uint8_t scale,
                          uint8_t *text, size_t text_capacity, size_t *text_len);
/* Writes the unscaled integer of the DECIMAL `text` names under `precision` and `scale`, in
   native byte order, into `words`, whose `words_len` is 16 for a precision up to 38 and 32 above
   it. The text is read exactly: text with more digits after the point than the scale, or more
   before it than the precision leaves room for, fails with NX_ERROR_INVALID_ARGUMENT instead of
   being rounded. */
nx_error *nx_decimal_words(const uint8_t *text, size_t text_len, uint8_t precision, uint8_t scale,
                           uint8_t *words, size_t words_len);
void nx_fields_free(nx_fields *fields);

/* ---- Producers ---------------------------------------------------------------------------- */

/* Opens a producer on the client ingestor `ingestor` of `domain`, which is named explicitly: the
   session's selected domain is not used, and a later USE does not move the producer. `batches`
   and `bytes` are the credit it asks for: how many batches, and bytes of their streams, may be
   outstanding at once, from a submission until the host takes its outcome. The library copies
   `fields`. A refusal fails with NX_ERROR_REJECTED, and nx_error_open_refusal reads why; nothing
   is left attached. A cancelled open that the server answers anyway releases what it opened.

   A producer follows its endpoint across sessions: after a session ends, the next call that needs
   the attachment, or a batch the producer has not sent yet, opens a session and attaches again,
   but only while the endpoint keeps the START generation, schema, contract, policy and credit of
   this open. Otherwise the producer needs a new open, and its calls fail with
   NX_ERROR_REOPEN_REQUIRED. */
nx_error *nx_session_open_ingestor(const nx_session *session, const uint8_t *domain,
                                   size_t domain_len, const uint8_t *ingestor,
                                   size_t ingestor_len, const nx_fields *fields, uint32_t batches,
                                   uint64_t bytes, const nx_cancel *cancel, nx_producer **out);

/* What the open established, which the producer keeps across sessions: the schema of its
   batches; the domain's START generation; the 32-byte digest of the endpoint contract; the
   granted credit and the rows and bytes one batch may carry; and the ingestor's acknowledgement
   window, how many acknowledgements it lets be outstanding, its ACK TIMEOUT and the backoff the
   library applies before sending a temporarily refused batch again, in nanoseconds. Any
   out-parameter may be NULL. */
nx_error *nx_producer_schema(const nx_producer *producer, nx_schema **out);
uint64_t nx_producer_generation(const nx_producer *producer);
void nx_producer_contract(const nx_producer *producer, const uint8_t **digest,
                          size_t *digest_len);
void nx_producer_grant(const nx_producer *producer, uint32_t *batches, uint64_t *bytes,
                       uint32_t *max_batch_rows, uint64_t *max_batch_bytes);
void nx_producer_policy(const nx_producer *producer, nx_ack_window *window,
                        uint64_t *outstanding, uint64_t *ack_timeout_nanos,
                        uint64_t *retry_backoff_nanos, uint64_t *retry_max_backoff_nanos);
/* Whether the producer's batches are admitted right now. A producer without an attachment reads
   NX_ADMISSION_SUSPENDED. */
nx_admission nx_producer_admission(const nx_producer *producer);
nx_endpoint_state nx_producer_state(const nx_producer *producer);
/* Whether the producer needs a new open, and why when it does. `refusal` is written only for
   NX_REOPEN_REFUSED. */
bool nx_producer_reopen_reason(const nx_producer *producer, nx_reopen_reason *reason,
                               nx_open_refusal *refusal);

/* Waits for credit and submits `batch`, which must have exactly the producer's schema and at most
   its rows per batch, and writes the submission's identity once the producer holds the batch.
   The batch is written as its canonical stream, which the producer keeps, immutable, until the
   submission's outcome is taken or it is released; the host may release `batch` as soon as the
   call returns, and may submit it again. A batch of another schema or with too many rows fails
   with NX_ERROR_INVALID_ARGUMENT and sends nothing. A wait that is cancelled or expires before the
   producer holds the batch submits nothing; one that returns an identity has submitted it. While
   the producer is interrupted the call waits for its restoration. */
nx_error *nx_producer_submit(const nx_producer *producer, const nx_batch *batch,
                             const nx_cancel *cancel, uint64_t *submission);
/* The same for one canonical Arrow IPC stream the host wrote with its own Arrow tooling. The
   library copies `ipc` before it waits, so the host may reuse or free it as soon as the call
   returns; the server, not the library, checks it, and refuses a stream that is not the
   producer's canonical batch as NX_REFUSAL_INVALID_BATCH. */
nx_error *nx_producer_submit_ipc(const nx_producer *producer, const uint8_t *ipc, size_t ipc_len,
                                 const nx_cancel *cancel, uint64_t *submission);
/* Waits for a submission's terminal outcome and takes it, which returns its credit. A submission
   keeps its credit until its outcome is taken, so a host that stops taking outcomes stops being
   able to submit. A cancelled or expired wait leaves the submission and its outcome with the
   producer, and a later call takes it. An identity the producer does not hold, or holds no more,
   fails with NX_ERROR_INVALID_ARGUMENT. */
nx_error *nx_producer_rejoin(const nx_producer *producer, uint64_t submission,
                             const nx_cancel *cancel, nx_submission_outcome **out);
/* The submissions the producer holds, in submission order: writes `count`, the number it holds,
   and the identity and whether it has its outcome of the first `capacity` of them. Either buffer
   may be NULL. */
nx_error *nx_producer_pending(const nx_producer *producer, uint64_t *submissions, bool *resolved,
                              size_t capacity, size_t *count);
/* Lets go of a submission. One with its outcome returns it in `out` and its credit now; one
   without writes NULL, and returns its credit once its outcome arrives, which nobody reads. */
nx_error *nx_producer_release(const nx_producer *producer, uint64_t submission,
                              nx_submission_outcome **out);
/* Stops the producer's admission and waits until the server released it; every batch it sent
   has its outcome by then. A producer without an attachment, or closed already, returns at once.
   A cancelled close keeps releasing the attachment. */
nx_error *nx_producer_close(const nx_producer *producer, const nx_cancel *cancel);
/* Releases the producer, closing it without waiting when it is still open. Outcomes it had not
   handed out are not read by anyone. */
void nx_producer_free(nx_producer *producer);

/* ---- Submission outcomes ------------------------------------------------------------------ */

/* The library sends a batch again only when the server holds nothing of it: after a refusal for
   the attachment's sake, or when the session ended before the batch was sent. Such a batch waits
   with its producer, whose session the library opens again without another call. The library never
   sends again a batch whose outcome is a failure or unknown: replaying it is the host's decision,
   and it may duplicate the batch's effects. A batch that was sent and had no outcome when its
   session ended is NX_UNCERTAINTY_SESSION_LOST. */
nx_submission_result nx_submission_outcome_result(const nx_submission_outcome *outcome);
/* The server's bounded, non-sensitive description of the outcome; empty for a completed batch. */
void nx_submission_outcome_message(const nx_submission_outcome *outcome, const uint8_t **message,
                                   size_t *message_len);
/* The typed cause of an outcome. Each fails with NX_ERROR_TYPE for an outcome that does not carry
   it: a refusal for NOT_ADMITTED, a defect for NX_REFUSAL_INVALID_BATCH and an uncertainty for
   OUTCOME_UNKNOWN. */
nx_error *nx_submission_outcome_refusal(const nx_submission_outcome *outcome,
                                        nx_submission_refusal *refusal);
nx_error *nx_submission_outcome_defect(const nx_submission_outcome *outcome,
                                       nx_batch_defect *defect);
/* Row counts are present for ROW_OUTCOMES. Other outcomes return zero. Entries are ordered by
   original row index, starting at zero. Every unlisted row of a ROW_OUTCOMES batch completed. */
uint32_t nx_submission_outcome_row_count(const nx_submission_outcome *outcome);
size_t nx_submission_outcome_incomplete_count(const nx_submission_outcome *outcome);
/* Reads one entry by its position in the incomplete list. The diagnostic bytes are borrowed from
   the outcome. A position outside the list fails with NX_ERROR_TYPE. */
nx_error *nx_submission_outcome_row(const nx_submission_outcome *outcome, size_t position,
                                    uint32_t *row, nx_submission_row_result *result,
                                    const uint8_t **message, size_t *message_len);
/* The wait duration in signed nanoseconds (a Nervix DURATION) for a NX_SUBMISSION_ROW_THROTTLED
   entry at `position`. Fails with NX_ERROR_TYPE for any other row result or an out-of-range
   position. */
nx_error *nx_submission_outcome_row_retry_after(const nx_submission_outcome *outcome,
                                                size_t position, int64_t *retry_after_nanos);
nx_error *nx_submission_outcome_uncertainty(const nx_submission_outcome *outcome,
                                            nx_submission_uncertainty *uncertainty);
void nx_submission_outcome_free(nx_submission_outcome *outcome);

/* ---- Consumers ---------------------------------------------------------------------------- */

/* Opens a competing consumer of the client emitter `emitter` of `domain`, named explicitly as for
   a producer. `batches` and `bytes` are the credit it asks for, and `bytes` must hold one batch
   of the emitter's maximum size. Refusals, cancellation and following the endpoint across
   sessions are a producer's. */
nx_error *nx_session_subscribe_emitter(const nx_session *session, const uint8_t *domain,
                                       size_t domain_len, const uint8_t *emitter,
                                       size_t emitter_len, const nx_fields *fields,
                                       uint32_t batches, uint64_t bytes, const nx_cancel *cancel,
                                       nx_consumer **out);

/* What the open established, with the producer accessors' fields and units. `max_batch_rows` and
   `max_batch_bytes` are the emitter's BATCH MAX MESSAGES and MAX SIZE. */
nx_error *nx_consumer_schema(const nx_consumer *consumer, nx_schema **out);
uint64_t nx_consumer_generation(const nx_consumer *consumer);
void nx_consumer_contract(const nx_consumer *consumer, const uint8_t **digest,
                          size_t *digest_len);
void nx_consumer_grant(const nx_consumer *consumer, uint32_t *batches, uint64_t *bytes,
                       uint32_t *max_batch_rows, uint64_t *max_batch_bytes);
void nx_consumer_policy(const nx_consumer *consumer, nx_ack_window *window, uint64_t *outstanding,
                        uint64_t *ack_timeout_nanos, uint64_t *retry_backoff_nanos,
                        uint64_t *retry_max_backoff_nanos);
nx_endpoint_state nx_consumer_state(const nx_consumer *consumer);
/* As nx_producer_reopen_reason. */
bool nx_consumer_reopen_reason(const nx_consumer *consumer, nx_reopen_reason *reason,
                               nx_open_refusal *refusal);

/* Waits for the next delivery. After the consumer's attachment ends, the next call fails once
   with NX_ERROR_INTERRUPTED, and the one after it restores the attachment and reads on. A
   cancelled or expired wait leaves its read with the consumer, and a later call receives what it
   reads, so no delivery waits for its ACK TIMEOUT because a wait was abandoned. A closed consumer
   fails with NX_ERROR_CLOSED, and one that needs a new open with NX_ERROR_REOPEN_REQUIRED. */
nx_error *nx_consumer_next(const nx_consumer *consumer, const nx_cancel *cancel,
                           nx_delivery **out);
/* Closes the consumer and waits until the server released its attachment, which revokes every
   delivery it has not settled. Its other behavior is nx_producer_close's. */
nx_error *nx_consumer_close(const nx_consumer *consumer, const nx_cancel *cancel);
/* Releases the consumer, closing it without waiting when it is still open. */
void nx_consumer_free(nx_consumer *consumer);

/* ---- Deliveries --------------------------------------------------------------------------- */

/* One delivered attempt of a batch. Releasing a delivery settles nothing: an attempt nobody
   settles stays with its consumer until the emitter's ACK TIMEOUT or the end of the consumer's
   attachment, and is then delivered again. A retried, timed-out or revoked attempt comes again
   with the same identity and a new reference, possibly to another consumer, so a host keys its
   effects by the identity. */

/* The identity every attempt of the batch shares, and this attempt's reference: 16 bytes each. */
void nx_delivery_identity(const nx_delivery *delivery, const uint8_t **identity,
                          size_t *identity_len);
void nx_delivery_reference(const nx_delivery *delivery, const uint8_t **reference,
                           size_t *reference_len);
/* The relay the batch's rows came from. */
void nx_delivery_source_relay(const nx_delivery *delivery, const uint8_t **name,
                              size_t *name_len);
/* Whether the rows came from a branch, and its opaque 32-byte fingerprint when they did.
   It carries no branch key value. */
bool nx_delivery_branch_fingerprint(const nx_delivery *delivery, const uint8_t **fingerprint,
                                    size_t *fingerprint_len);
/* How many rows the batch carries. */
uint32_t nx_delivery_members(const nx_delivery *delivery);
/* The domain's time when the batch was prepared, in signed nanoseconds since the Unix epoch. */
int64_t nx_delivery_execution_now(const nx_delivery *delivery);
/* Borrows the canonical Arrow IPC stream the attempt carried, without a copy. */
void nx_delivery_ipc(const nx_delivery *delivery, const uint8_t **ipc, size_t *ipc_len);
/* The batch the stream holds, decoded the first time it is asked for and held to the consumer's
   schema and to the rows nx_delivery_members counts; a stream that differs fails with
   NX_ERROR_PROTOCOL. Every call returns a new reference to the same batch. */
nx_error *nx_delivery_batch(const nx_delivery *delivery, nx_batch **out);

/* Acknowledges the attempt: its batch is settled, and an attached producer's submission completes
   once every output of it is. Only this attempt's current reference settles it; the settlement
   reads what the server did. A delivery whose attachment ended fails with NX_ERROR_REJECTED and
   sends nothing; one whose answer the session lost fails with NX_ERROR_UNCERTAIN; a cancelled or
   expired wait may still have settled the attempt, and settling it again reads the result the
   server retains, or NX_SETTLEMENT_STALE_REFERENCE. */
nx_error *nx_delivery_ack(const nx_delivery *delivery, const nx_cancel *cancel,
                          nx_settlement *settlement);
/* Asks the server to deliver the batch again, unchanged, after the emitter's retry backoff. */
nx_error *nx_delivery_retry(const nx_delivery *delivery, const nx_cancel *cancel,
                            nx_settlement *settlement);
/* Rejects the batch for good: every row reaches the emitter's error arms. `reason` is
   UTF-8, 1 to 1024 bytes, and must not hold sensitive values; another fails with
   NX_ERROR_INVALID_ARGUMENT and sends nothing. */
nx_error *nx_delivery_reject(const nx_delivery *delivery, const uint8_t *reason,
                             size_t reason_len, const nx_cancel *cancel,
                             nx_settlement *settlement);
/* Adds a reference. Every reference, including the one nx_consumer_next returned, is released once
   with nx_delivery_release, on any thread; the delivery, its stream and its batch's share of it
   are freed with the last one. */
nx_delivery *nx_delivery_retain(nx_delivery *delivery);
void nx_delivery_release(nx_delivery *delivery);

/* ---- Batches ------------------------------------------------------------------------------ */

/* A batch is immutable. A column is read one level of its type at a time: level 0 holds one cell
   per row; a LIST or FIXED_LIST level holds lists whose elements are the cells of the next level;
   and the innermost level holds the values. Only a row can be null: list elements never are. The
   bytes a null row holds at any level mean nothing, and its state tells it apart. Every copy
   writes one whole level in one call, and a level's offsets start at zero. Accessors fail with
   NX_ERROR_INVALID_ARGUMENT for a column or level past the batch's, or a buffer of another size,
   and with NX_ERROR_TYPE for a level whose type does not hold what they read. */

size_t nx_batch_row_count(const nx_batch *batch);
/* The schema of the batch's endpoint, with every field's nullability and sensitivity. */
nx_error *nx_batch_schema(const nx_batch *batch, nx_schema **out);
/* Borrows the batch's canonical Arrow IPC stream: the one its delivery carried, or, for a batch a
   host built, the one the library writes the first time it is read. */
nx_error *nx_batch_ipc(const nx_batch *batch, const uint8_t **ipc, size_t *ipc_len);
/* How many cells one level of a column holds. */
nx_error *nx_batch_cells(const nx_batch *batch, size_t column, size_t level, size_t *cells);
/* Writes one nx_cell_state byte per row of a column: NX_CELL_VALUE or NX_CELL_NULL. */
nx_error *nx_batch_states(const nx_batch *batch, size_t column, uint8_t *states,
                          size_t states_len);
/* Copies the offsets of the lists of a LIST level into the next level: one per list and a final
   end. */
nx_error *nx_batch_offsets(const nx_batch *batch, size_t column, size_t level, uint64_t *offsets,
                           size_t offsets_len);
/* Copies the fixed-width values of a column's innermost level, with nx_event_column_fixed's widths
   and native byte order. */
nx_error *nx_batch_fixed(const nx_batch *batch, size_t column, size_t level, void *values,
                         size_t values_len);
/* Copies the STRING or BYTES values of a column's innermost level, as nx_event_column_varlen
   copies a column: with `data` NULL only `data_len` is written. */
nx_error *nx_batch_varlen(const nx_batch *batch, size_t column, size_t level, uint64_t *offsets,
                          size_t offsets_len, uint8_t *data, size_t data_capacity,
                          size_t *data_len);
/* Adds a reference. Every reference, including the one nx_delivery_batch or
   nx_batch_builder_finish returned, is released once with nx_batch_release, on any thread. */
nx_batch *nx_batch_retain(nx_batch *batch);
void nx_batch_release(nx_batch *batch);

/* ---- Batch builders ----------------------------------------------------------------------- */

/* Builds a batch of `rows` rows of a schema's row fields, such as a producer's. A builder copies
   every buffer before the call that received it returns, so a host may reuse or free its
   buffers at once, and it converts nothing: a value takes exactly its type's width, a BOOL is 0
   or 1, and a STRING is UTF-8. A builder is used from one thread at a time. */
nx_error *nx_batch_builder_new(const nx_schema *schema, size_t rows, nx_batch_builder **out);
/* Sets whether each row of a column holds a value: one NX_CELL_VALUE or NX_CELL_NULL byte per row.
   Unset, every row holds one. A null row of a field that is not nullable fails with
   NX_ERROR_INVALID_ARGUMENT. */
nx_error *nx_batch_builder_states(nx_batch_builder *builder, size_t column, const uint8_t *states,
                                  size_t states_len);
/* Sets the offsets of the lists of a LIST level into the next level: one per list and a final
   end, starting at zero and never decreasing. A FIXED_LIST level needs none. */
nx_error *nx_batch_builder_offsets(nx_batch_builder *builder, size_t column, size_t level,
                                   const uint64_t *offsets, size_t offsets_len);
/* Sets the fixed-width values of a column's innermost level, in native byte order. A DECIMAL
   level takes unscaled integers, and nx_batch_builder_finish refuses a value with more digits than
   its field's precision with NX_ERROR_INVALID_ARGUMENT, before the batch can be sent. */
nx_error *nx_batch_builder_fixed(nx_batch_builder *builder, size_t column, size_t level,
                                 const void *values, size_t values_len);
/* Sets the STRING or BYTES values of a column's innermost level: one offset per value and a final
   end, starting at zero, into `data`, which the last offset ends. */
nx_error *nx_batch_builder_varlen(nx_batch_builder *builder, size_t column, size_t level,
                                  const uint64_t *offsets, size_t offsets_len,
                                  const uint8_t *data, size_t data_len);
/* Finishes the batch from every column the host set. A missing level, values that do not fill
   their level, or text that is not UTF-8 fail with NX_ERROR_INVALID_ARGUMENT. The builder is then
   empty, and may be filled again for another batch of the same rows. */
nx_error *nx_batch_builder_finish(nx_batch_builder *builder, nx_batch **out);
void nx_batch_builder_free(nx_batch_builder *builder);

#ifdef __cplusplus
}
#endif

#endif /* NERVIX_CLIENT_H */
