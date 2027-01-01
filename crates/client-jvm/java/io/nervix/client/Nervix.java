package io.nervix.client;

import java.lang.ref.Cleaner;
import java.lang.ref.Reference;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongConsumer;
import java.util.function.LongFunction;

/**
 * Java 21 client for Nervix, using the shared Rust session runtime through JNI.
 * Close handles promptly; Cleaner provides fallback cleanup. Close releases ownership; endpoint
 * end(Cancel) explicitly waits for the server to close the attachment. No Java monitor is held
 * while a host operation waits. Cancellation tokens may be triggered from another Java thread.
 * Unsigned 64-bit identities, counts, offsets and durations retain their bits in long; use
 * Long.compareUnsigned and Long.toUnsignedString. Fixed-width column bytes use native byte order.
 * Completion cursor and edit ranges are UTF-8 byte offsets, not Java UTF-16 indices.
 */
public final class Nervix {
    private Nervix() {}
    private static final Cleaner CLEANER = Cleaner.create();

    private interface Coded { int code(); }
    private static <T extends Enum<T> & Coded> T decode(T[] values, int code) {
        if (code > 0 && code <= values.length) {
            T value = values[code - 1];
            if (value.code() == code) return value;
        }
        throw new IllegalArgumentException("unknown native vocabulary code " + code);
    }
    private static <T extends Enum<T> & Coded> T optional(T[] values, int code) {
        return code == 0 ? null : decode(values, code);
    }
    /** State byte values returned by bulk column reads. */
    public enum CellState implements Coded {
        VALUE(1), NULL(2), REDACTED(3);
        private final int code;
        CellState(int code) { this.code = code; }
        public int code() { return code; }
        public static CellState fromCode(byte code) { return decode(values(), Byte.toUnsignedInt(code)); }
    }
    public enum TlsRequirement implements Coded {
        PREFERRED(1), REQUIRED(2);
        private final int code;
        TlsRequirement(int code) { this.code = code; }
        public int code() { return code; }
    }
    public enum FieldType implements Coded {
        U8(1), I8(2), U16(3), I16(4), U32(5), I32(6), U64(7), I64(8), F32(9), F64(10), BOOL(11), STRING(12), BYTES(13), DATETIME(14), FIXED_LIST(15), LIST(16), DURATION(17), DECIMAL(18);
        private final int code;
        FieldType(int code) { this.code = code; }
        public int code() { return code; }
        static FieldType of(int code) { return decode(values(), code); }
    }
    public enum Part implements Coded {
        ROWS(1), BRANCH(2);
        private final int code;
        Part(int code) { this.code = code; }
        public int code() { return code; }
        static Part of(int code) { return decode(values(), code); }
    }
    public enum Disposition implements Coded {
        COMPLETED(1), FAILED(2), NOT_LEADER(3), TRANSACTION_DETACHED(4), TRANSACTION_TAKEN_OVER(5), OUTCOME_UNKNOWN(6), EXECUTION_REFERENCE_CONFLICT(7), EXECUTION_REFERENCE_EXPIRED(8), PREVIEW_STALE(9), USER_NOT_FOUND(10), PASSWORD_TOO_SHORT(11), PASSWORD_TOO_LONG(12), UNCHANGED(13), USER_ACCESS_SELF_TARGET(14), LAST_ENABLED_USER(15);
        private final int code;
        Disposition(int code) { this.code = code; }
        public int code() { return code; }
        static Disposition of(int code) { return decode(values(), code); }
    }
    /** Why a resource upload failed. */
    public enum UploadFailure implements Coded {
        INVALID_STREAM(1), RESOURCE_NOT_DECLARED(2), SIZE_MISMATCH(3), QUOTA_EXCEEDED(4), INSTALLATION_FAILED(5), IDENTITY_CONFLICT(6);
        private final int code;
        UploadFailure(int code) { this.code = code; }
        public int code() { return code; }
    }
    public enum EventKind implements Coded {
        ROWS(1), DELIVERY_LOST(2), ROWS_SKIPPED(3), ENDED(4), INTERRUPTED(5), CONSUMER_OVERFLOW(6), RESTORATION_FAILED(7);
        private final int code;
        EventKind(int code) { this.code = code; }
        public int code() { return code; }
        static EventKind of(int code) { return decode(values(), code); }
    }
    /** What a dropped entity held when its nodes destroyed it, by kind. */
    public enum DiscardedWorkKind implements Coded {
        UNDELIVERED_RECORDS(1), HELD_ROWS(2), WAITING_RECORDS(3), WAITING_MESSAGES(4), RETAINED_PAYLOADS(5), RELAY_MESSAGES(6), UNPROCESSED_MESSAGES(7);
        private final int code;
        DiscardedWorkKind(int code) { this.code = code; }
        public int code() { return code; }
        static DiscardedWorkKind of(int code) { return decode(values(), code); }
    }
    /** How a stop ended: every message in motion finished, or a request ended the domain's tasks first. */
    public enum StopEnding implements Coded {
        COMPLETED(1), ENFORCED_BY_OPERATOR(2), ENFORCED_BY_LICENSING(3);
        private final int code;
        StopEnding(int code) { this.code = code; }
        public int code() { return code; }
        static StopEnding of(int code) { return decode(values(), code); }
    }
    /** What a stop's teardown cut, by kind. */
    public enum StopCutKind implements Coded {
        NODE_WORK_IN_MOTION(1), RELAY_BATCHES_IN_MOTION(2), RELAY_ADMITTING(3), EMITTER_RECORDS_IN_MOTION(4), PUBLISH_ON_THE_WIRE(5), REORDERER_ROWS(6), CORRELATOR_RECORDS(7), REQUIRED_WAIT_MESSAGES(8), EMITTER_UNDELIVERED(9), BRANCH_LIMIT_ENTRY(10), RELAY_BATCHES(11), NODE_BATCHES(12), INGESTOR_PAUSE_BUFFER(13);
        private final int code;
        StopCutKind(int code) { this.code = code; }
        public int code() { return code; }
        static StopCutKind of(int code) { return decode(values(), code); }
    }
    /** Why a stop's teardown cut what an entity held. */
    public enum StopCutReason implements Coded {
        ENFORCEMENT(1), NOT_SAVED_YET(2), SESSION_ENDED(3);
        private final int code;
        StopCutReason(int code) { this.code = code; }
        public int code() { return code; }
        static StopCutReason of(int code) { return decode(values(), code); }
    }
    /** What a statement does with the rows of a state table it selects. */
    public enum StateChangeOperation implements Coded {
        DELETE(1), UPDATE(2);
        private final int code;
        StateChangeOperation(int code) { this.code = code; }
        public int code() { return code; }
        static StateChangeOperation of(int code) { return decode(values(), code); }
    }
    /** How a statement's change of one partition ended. */
    public enum PartitionChangeOutcome implements Coded {
        APPLIED(1), CANCELLED(2), FAILED(3);
        private final int code;
        PartitionChangeOutcome(int code) { this.code = code; }
        public int code() { return code; }
        static PartitionChangeOutcome of(int code) { return decode(values(), code); }
    }
    /** Why a statement did not finish its change of a partition. */
    public enum StateChangeCancellation implements Coded {
        REQUESTED(1), LIMIT_PASSED(2), TARGET_CHANGED(3);
        private final int code;
        StateChangeCancellation(int code) { this.code = code; }
        public int code() { return code; }
        static StateChangeCancellation of(int code) { return decode(values(), code); }
    }
    /** Why a branch, or a partition as a whole, could not be changed. */
    public enum StateChangeFailure implements Coded {
        CONDITION_FAILED(1), ROWS_TOO_LARGE(2), INTERRUPTED(3), REFUSED(4), ASSIGNMENT_FAILED(5),
        GUEST_REFUSED(6), GUEST_TRAPPED(7), GUEST_LIMIT_EXCEEDED(8), GUEST_INVALID_REPLY(9), GUEST_FAILED(10);
        private final int code;
        StateChangeFailure(int code) { this.code = code; }
        public int code() { return code; }
        static StateChangeFailure of(int code) { return decode(values(), code); }
    }
    /** The safety a SYNC asked for: where the state of every partition had to be. */
    public enum SyncLevel implements Coded {
        /** On the disk of the server that runs the partition. */
        DURABLE_TO_OWNER(1),
        /** On the disk of the server that runs the partition, and on the disks of as many replicas as the statement named. */
        DURABLE_TO_REPLICAS(2),
        /** On the disk of the server that runs the partition, and on the disks of as many replicas as the cluster keeps of every partition. */
        DURABLE_TO_ALL_REPLICAS(3),
        /** On as many replicas as the statement named, at least in memory. */
        IN_MEMORY_TO_REPLICAS(4),
        /** On as many replicas as the cluster keeps of every partition, at least in memory. */
        IN_MEMORY_TO_ALL_REPLICAS(5);
        private final int code;
        SyncLevel(int code) { this.code = code; }
        public int code() { return code; }
        static SyncLevel of(int code) { return decode(values(), code); }
    }
    /** How a SYNC ended. */
    public enum SyncEnding implements Coded {
        /** Every partition reached the level. */
        REACHED(1),
        /** CANCEL from any session, or the interruption of the one that waited, called it off. */
        CANCELLED_BY_REQUEST(2),
        /** Its own CANCEL AFTER passed. */
        CANCELLED_BY_LIMIT(3),
        /** The domain began to stop, which never waits for a SYNC. */
        CANCELLED_BY_STOP(4),
        /** The server that ran it no longer leads the cluster, and the new leader does not go on with it. */
        CANCELLED_BY_LEADERSHIP_LOSS(5),
        /** A partition can no longer reach the level, so it ended without waiting for the others. */
        FAILED(6);
        private final int code;
        SyncEnding(int code) { this.code = code; }
        public int code() { return code; }
        static SyncEnding of(int code) { return decode(values(), code); }
    }
    /** Whether one partition reached the level a SYNC asked for. */
    public enum PartitionSyncOutcome implements Coded {
        /** Everything the partition held at the request is where the level asks for it. */
        REACHED(1),
        /** The statement ended while the partition still waited. */
        CANCELLED(2),
        /** The partition can no longer reach the level for what it held at the request. */
        FAILED(3);
        private final int code;
        PartitionSyncOutcome(int code) { this.code = code; }
        public int code() { return code; }
        static PartitionSyncOutcome of(int code) { return decode(values(), code); }
    }
    /** What a cancelled partition was waiting for. */
    public enum SyncWaitKind implements Coded {
        /** A server to run it: none did. */
        NO_OWNER(1),
        /** The server that runs it, which had not begun to save it: it took the partition over, started it, handed it to another server, was being replaced by one, or could not be reached. */
        OWNER(2),
        /** The server that runs it, which was saving some of its states. */
        SAVE(3),
        /** Memory or a free worker on the server that runs it, to save some of its states with. */
        CAPACITY(4),
        /** More servers to keep a copy: the cluster has fewer than the level asks for. */
        SERVERS(5),
        /** Replicas that had not confirmed their copies yet. */
        REPLICAS(6);
        private final int code;
        SyncWaitKind(int code) { this.code = code; }
        public int code() { return code; }
        static SyncWaitKind of(int code) { return decode(values(), code); }
    }
    /** Why a partition can no longer reach the level a SYNC asked for. */
    public enum SyncFailure implements Coded {
        /** The server that ran the partition was lost. The copy that took its place may lack what changed before the request. */
        OWNER_LOST(1),
        /** The server that runs the partition could not save its state. */
        SAVE_FAILED(2);
        private final int code;
        SyncFailure(int code) { this.code = code; }
        public int code() { return code; }
        static SyncFailure of(int code) { return decode(values(), code); }
    }
    /** A state a graph node keeps. */
    public enum OwnershipStateComponent implements Coded {
        /** The metrics a graph node aggregates over its branches. */
        BRANCH_AGGREGATED(1),
        /** The branches a graph node has, which name the branches whose own states it keeps. */
        BRANCH_LIFECYCLE(2),
        /** The keys a deduplicator has seen within its time. */
        DEDUPLICATOR(3),
        /** The positions a Kafka topic ingestor has read, which the domain keeps. */
        KAFKA_OFFSETS(4),
        /** The rows of a relay's materialized state. */
        MATERIALIZED_RELAY(5),
        /** What a WASM processor's guest saved. */
        WASM_PROCESSOR(6),
        /** The windows a window processor has open. */
        WINDOW_PROCESSOR(7),
        /** The tensors an inferencer carries from one message to the next. */
        INFERENCER(8),
        /** Rows a reorderer holds until their release time. */
        REORDERER_ROWS(9),
        /** Records a correlator holds until their partner arrives. */
        CORRELATOR_RECORDS(10),
        /** Messages a REQUIRED WAIT retains until their state is present. */
        REQUIRED_WAIT_MESSAGES(11),
        /** Records an emitter has not completed at its completion point: the publish confirmation, or the commit. */
        EMITTER_UNCOMMITTED_RECORDS(12),
        /** Rows an Iceberg emitter staged for its next commit. */
        ICEBERG_STAGED_ROWS(13),
        /** What an ingestor's RATE LIMIT still allows. */
        RATE_LIMIT_ALLOWANCES(14);
        private final int code;
        OwnershipStateComponent(int code) { this.code = code; }
        public int code() { return code; }
        static OwnershipStateComponent of(int code) { return decode(values(), code); }
    }
    /** What a planned memory figure stands on: the graph node's MEMORY REQUEST, or the most it can hold by the limits its graph declares. */
    public enum PlanBasis implements Coded {
        REQUEST(1), MAXIMUM(2);
        private final int code;
        PlanBasis(int code) { this.code = code; }
        public int code() { return code; }
        static PlanBasis of(int code) { return decode(values(), code); }
    }
    /** What bounds the room a server has for more memory: Data, the RAM available on the whole server, or the limit of a control group. */
    public enum MemoryRoomBound implements Coded {
        DATA(1), AVAILABLE_RAM(2), CONTROL_GROUP(3);
        private final int code;
        MemoryRoomBound(int code) { this.code = code; }
        public int code() { return code; }
        static MemoryRoomBound of(int code) { return decode(values(), code); }
    }
    /** A class of physical memory: the RAM of a server, or the memory a GPU has of its own. */
    public enum PhysicalMemoryClass implements Coded {
        HOST(1), GPU(2);
        private final int code;
        PhysicalMemoryClass(int code) { this.code = code; }
        public int code() { return code; }
        static PhysicalMemoryClass of(int code) { return decode(values(), code); }
    }
    /** What a limit of a graph node applies to. */
    public enum LimitedResource implements Coded {
        /** The state of a window, which MAX STATE SIZE limits. */
        WINDOW_STATE(1),
        /** The state an inferencer carries from message to message, which its STATE SCHEMA sizes. */
        CARRIED_STATE(2),
        /** The linear memory of a WASM guest, which MAX MEMORY limits. */
        GUEST_MEMORY(3),
        /** The tables of a WASM guest, which MAX TABLE ELEMENTS limits. */
        GUEST_TABLES(4);
        private final int code;
        LimitedResource(int code) { this.code = code; }
        public int code() { return code; }
        static LimitedResource of(int code) { return decode(values(), code); }
    }
    /** Why nobody counted the branches of some partitions. */
    public enum UncountedReason implements Coded {
        /** No server runs them. */
        WITHOUT_SERVER(1),
        /** The server that runs them gave no answer. */
        UNANSWERED(2),
        /** The server that is to run them has yet to install them. */
        NOT_INSTALLED(3);
        private final int code;
        UncountedReason(int code) { this.code = code; }
        public int code() { return code; }
        static UncountedReason of(int code) { return decode(values(), code); }
    }
    /** A typed refusal to read graph state; an empty page has no refusal. */
    public enum InspectionRejection implements Coded {
        UNKNOWN_ENTITY(1), NOT_MATERIALIZED(2), INVALID_SELECTION(3), INVALID_LIMIT(4), STALE_CONTINUATION(5), OWNER_UNAVAILABLE(6), NOT_READY(7), DEADLINE(8), REPLY_TOO_LARGE(9), UNKNOWN_TABLE(10), UNKNOWN_COLUMN(11), INVALID_CONDITION(12);
        private final int code;
        InspectionRejection(int code) { this.code = code; }
        public int code() { return code; }
    }
    /** Which scope a flat state-table column belongs to. */
    public enum InspectionColumnScope implements Coded {
        PARTITION(1), BRANCH(2), STATE(3), ORDERING_KEY(4), CORRELATION_KEY(5);
        private final int code;
        InspectionColumnScope(int code) { this.code = code; }
        public int code() { return code; }
        static InspectionColumnScope of(int code) { return decode(values(), code); }
    }
    /** One column declaration of a flat state table. */
    public record InspectionColumn(InspectionColumnScope scope, String name, String displayName) {}
    /** Why one branch's WASM guest state-table scan failed while healthy branches were read. */
    public enum InspectionBranchFailureReason implements Coded {
        MODULE_COMPILATION(1), INSTANTIATION(2), INITIALIZATION(3), STATE_RESTORE(4), TRAP(5),
        LIMIT_EXCEEDED(6), INVALID_REPLY(7), GUEST_REFUSED(8), DEADLINE(9);
        private final int code;
        InspectionBranchFailureReason(int code) { this.code = code; }
        public int code() { return code; }
        static InspectionBranchFailureReason of(int code) { return decode(values(), code); }
    }
    /** One branch whose guest table scan failed on a flat state table page. */
    public record InspectionBranchFailure(byte[] branchFingerprint, InspectionBranchFailureReason reason, String detail) {}
    /** Whether metadata was read from applied configuration or this transaction's candidate. */
    public enum EntityLabelViewKind implements Coded {
        COMMITTED(1), STAGED(2);
        private final int code;
        EntityLabelViewKind(int code) { this.code = code; }
        public int code() { return code; }
    }
    /** Which cluster user inspection result an outcome carries. */
    public enum UserInspectionKind implements Coded {
        DIRECTORY(1), CURRENT_USER(2), DESCRIPTION(3), CREATE_DECLARATION(4), REFUSED(5);
        private final int code;
        UserInspectionKind(int code) { this.code = code; }
        public int code() { return code; }
    }
    /** Effective access status of a committed cluster user account. */
    public enum UserAccessStatus implements Coded {
        ENABLED(1), DISABLED(2);
        private final int code;
        UserAccessStatus(int code) { this.code = code; }
        public int code() { return code; }
    }
    /** Typed refusal reason for a cluster user inspection command. */
    public enum UserInspectionRefusal implements Coded {
        INVALID_LIMIT(1), USER_NOT_FOUND(2), REPLY_TOO_LARGE(3);
        private final int code;
        UserInspectionRefusal(int code) { this.code = code; }
        public int code() { return code; }
    }
    /** One entry in a committed cluster user directory page. */
    public record UserDirectoryEntry(String name, UserAccessStatus status) {}
    public enum InspectionStage implements Coded {
        LIVE(1), STORED(2);
        private final int code;
        InspectionStage(int code) { this.code = code; }
        public int code() { return code; }
        static InspectionStage of(int code) { return decode(values(), code); }
    }
    public enum InspectionUnitKind implements Coded {
        SINGLE(1), PARTITION(2), INSTANCE(3);
        private final int code;
        InspectionUnitKind(int code) { this.code = code; }
        public int code() { return code; }
        static InspectionUnitKind of(int code) { return decode(values(), code); }
    }
    /** Complete selected-state counts, including rows omitted from this page; longs retain unsigned bits. */
    public record InspectionCounts(
        long branches, long rows, long bytes, Long privateStateBytes, Long sharedStateInputBytes
    ) {
        public InspectionCounts(long branches, long rows, long bytes) {
            this(branches, rows, bytes, null, null);
        }
    }
    public enum ClockEventKind implements Coded {
        STATE(1), TICK(2), ENDED(3), INTERRUPTED(4), RESTORATION_FAILED(5);
        private final int code;
        ClockEventKind(int code) { this.code = code; }
        public int code() { return code; }
        static ClockEventKind of(int code) { return decode(values(), code); }
    }
    public enum ClockState implements Coded {
        STOPPED(1), UNINSTALLED(2), UNPACED(3), PACED(4);
        private final int code;
        ClockState(int code) { this.code = code; }
        public int code() { return code; }
        static ClockState of(int code) { return decode(values(), code); }
    }
    public enum EndReason implements Coded {
        RELAY_REMOVED(1), RELAY_CHANGED(2);
        private final int code;
        EndReason(int code) { this.code = code; }
        public int code() { return code; }
        static EndReason of(int code) { return decode(values(), code); }
    }
    public enum RestorationCause implements Coded {
        IN_TRANSACTION(1), INVALID_STATEMENT(2), NAME_IN_USE(3), INVALID_FILTER(4), UNAVAILABLE(5), REJECTED(6), FAILED(7);
        private final int code;
        RestorationCause(int code) { this.code = code; }
        public int code() { return code; }
        static RestorationCause of(int code) { return decode(values(), code); }
    }
    /** What a restoration the session refused for now waits for before the session sends it again. Only RETRY has a length; a clock's restoration never waits for ANNOUNCEMENT. */
    public enum RestorationWait implements Coded {
        ANNOUNCEMENT(1), TRANSACTION_END(2), REQUEST_ANSWERED(3), RETRY(4);
        private final int code;
        RestorationWait(int code) { this.code = code; }
        public int code() { return code; }
        static RestorationWait of(int code) { return decode(values(), code); }
    }
    public enum ClockEndReason implements Coded {
        DOMAIN_REMOVED(1);
        private final int code;
        ClockEndReason(int code) { this.code = code; }
        public int code() { return code; }
        static ClockEndReason of(int code) { return decode(values(), code); }
    }
    /** How urgently a server notice asks for an operator's attention. */
    public enum NoticeLevel implements Coded {
        INFO(1), WARNING(2), ERROR(3);
        private final int code;
        NoticeLevel(int code) { this.code = code; }
        public int code() { return code; }
        static NoticeLevel of(int code) { return decode(values(), code); }
    }
    /** What a server notice reports; route notices by kind, never by their text. */
    public enum NoticeKind implements Coded {
        MEMBERSHIP(1), LEADERSHIP(2), CLUSTER_PARAMETERS(3), RUNTIME(4), CONTROL_PLANE(5), LICENSING(6);
        private final int code;
        NoticeKind(int code) { this.code = code; }
        public int code() { return code; }
        static NoticeKind of(int code) { return decode(values(), code); }
    }
    public enum EndpointState implements Coded {
        ACTIVE(1), INTERRUPTED(2), RESTORING(3), REOPEN_REQUIRED(4), CLOSED(5);
        private final int code;
        EndpointState(int code) { this.code = code; }
        public int code() { return code; }
        static EndpointState of(int code) { return decode(values(), code); }
    }
    public enum Admission implements Coded {
        OPEN(1), SUSPENDED(2);
        private final int code;
        Admission(int code) { this.code = code; }
        public int code() { return code; }
        static Admission of(int code) { return decode(values(), code); }
    }
    public enum WindowKind implements Coded {
        SEQUENTIAL(1), PARALLEL(2);
        private final int code;
        WindowKind(int code) { this.code = code; }
        public int code() { return code; }
        static WindowKind of(int code) { return decode(values(), code); }
    }
    public enum Settlement implements Coded {
        CONFIRMED(1), STALE_REFERENCE(2), WRONG_CONSUMER(3), INVALID_REASON(4), CONSUMER_ENDED(5);
        private final int code;
        Settlement(int code) { this.code = code; }
        public int code() { return code; }
        static Settlement of(int code) { return decode(values(), code); }
    }
    public enum OpenRefusal implements Coded {
        DOMAIN_NOT_FOUND(1), DOMAIN_STOPPED(2), ENDPOINT_NOT_FOUND(3), NOT_CLIENT_ENDPOINT(4), ENDPOINT_UNAVAILABLE(5), SCHEMA_MISMATCH(6), TOO_MANY_ENDPOINTS(7), SESSION_CAPACITY_EXHAUSTED(8), INVALID_LIMITS(9), IN_TRANSACTION(10);
        private final int code;
        OpenRefusal(int code) { this.code = code; }
        public int code() { return code; }
        static OpenRefusal of(int code) { return decode(values(), code); }
    }
    public enum ReopenReason implements Coded {
        DOMAIN_STOPPED(1), ENDPOINT_REMOVED(2), SCHEMA_CHANGED(3), CONTRACT_CHANGED(4), GENERATION_CHANGED(5), PROTOCOL_VIOLATED(6), REFUSED(7);
        private final int code;
        ReopenReason(int code) { this.code = code; }
        public int code() { return code; }
        static ReopenReason of(int code) { return decode(values(), code); }
    }
    public enum SubmissionResult implements Coded {
        NOT_ADMITTED(1), COMPLETED(2), ROW_OUTCOMES(3), OUTCOME_UNKNOWN(4);
        private final int code;
        SubmissionResult(int code) { this.code = code; }
        public int code() { return code; }
        static SubmissionResult of(int code) { return decode(values(), code); }
    }
    public enum SubmissionRefusal implements Coded {
        INVALID_BATCH(1), SUSPENDED(2), BUSY(3), DRAINING(4), PRODUCER_ENDED(5), CREDIT_EXCEEDED(6);
        private final int code;
        SubmissionRefusal(int code) { this.code = code; }
        public int code() { return code; }
        static SubmissionRefusal of(int code) { return decode(values(), code); }
    }
    public enum BatchDefect implements Coded {
        MALFORMED(1), UNEXPECTED_MESSAGE(2), COMPRESSED(3), SCHEMA_MISMATCH(4), NOT_ONE_BATCH(5), TOO_MANY_ROWS(6), TOO_LARGE(7), INVALID_DATA(8);
        private final int code;
        BatchDefect(int code) { this.code = code; }
        public int code() { return code; }
        static BatchDefect of(int code) { return decode(values(), code); }
    }
    public enum SubmissionRowResult implements Coded {
        ACK_TIMED_OUT(1), REJECTED(2), INTERRUPTED(3), THROTTLED(4), NOT_TAKEN(5);
        private final int code;
        SubmissionRowResult(int code) { this.code = code; }
        public int code() { return code; }
        static SubmissionRowResult of(int code) { return decode(values(), code); }
    }
    public enum Uncertainty implements Coded {
        OWNER_LOST(2), SESSION_LOST(3);
        private final int code;
        Uncertainty(int code) { this.code = code; }
        public int code() { return code; }
        static Uncertainty of(int code) {
            return switch (code) {
                case 2 -> OWNER_LOST;
                case 3 -> SESSION_LOST;
                default -> throw new IllegalArgumentException("unknown native uncertainty code " + code);
            };
        }
    }
    public enum CompletionStatus implements Coded {
        READY(1), MISSING_CONTEXT(2), STALE_CONTEXT(3), LOOKUP_FAILED(4);
        private final int code;
        CompletionStatus(int code) { this.code = code; }
        public int code() { return code; }
        static CompletionStatus of(int code) { return decode(values(), code); }
    }
    public enum CompletionKind implements Coded {
        TEXT(1), LOCAL_DIRECTORY_LOOKUP(2);
        private final int code;
        CompletionKind(int code) { this.code = code; }
        public int code() { return code; }
        static CompletionKind of(int code) { return decode(values(), code); }
    }
    public enum FailureKind implements Coded {
        INVALID_ARGUMENT(1), CONNECT(2), TRANSPORT(3), UNCERTAIN(4), REJECTED(5), DEADLINE(6), CANCELLED(7), OVERFLOW(8), PROTOCOL(9), TYPE(10), CLOSED(11), INTERRUPTED(12), REOPEN_REQUIRED(13), FATAL(14), AUTHENTICATION_REVOKED(15);
        private final int code;
        FailureKind(int code) { this.code = code; }
        public int code() { return code; }
        static FailureKind of(int code) { return decode(values(), code); }
    }

    /** Base of classified host failures; command disposition remains an Outcome value. */
    public static class ClientException extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final FailureKind kind;
        private final String executionReference;
        private final OpenRefusal openRefusal;
        ClientException(FailureKind kind, String message, String reference, int refusal) {
            super(message); this.kind = kind; this.executionReference = reference;
            this.openRefusal = optional(OpenRefusal.values(), refusal);
        }
        public FailureKind kind() { return kind; }
        public String executionReference() { return executionReference; }
        public OpenRefusal openRefusal() { return openRefusal; }
    }
    public static final class InvalidArgumentException extends ClientException {
        private static final long serialVersionUID = 1L;
        InvalidArgumentException(String message, String reference, int refusal) {
            super(FailureKind.INVALID_ARGUMENT, message, reference, refusal);
        }
    }
    public static final class ConnectException extends ClientException {
        private static final long serialVersionUID = 1L;
        ConnectException(String message, String reference, int refusal) {
            super(FailureKind.CONNECT, message, reference, refusal);
        }
    }
    public static final class TransportException extends ClientException {
        private static final long serialVersionUID = 1L;
        TransportException(String message, String reference, int refusal) {
            super(FailureKind.TRANSPORT, message, reference, refusal);
        }
    }
    public static final class UncertainOutcomeException extends ClientException {
        private static final long serialVersionUID = 1L;
        UncertainOutcomeException(String message, String reference, int refusal) {
            super(FailureKind.UNCERTAIN, message, reference, refusal);
        }
    }
    public static final class RejectedException extends ClientException {
        private static final long serialVersionUID = 1L;
        RejectedException(String message, String reference, int refusal) {
            super(FailureKind.REJECTED, message, reference, refusal);
        }
    }
    public static final class DeadlineException extends ClientException {
        private static final long serialVersionUID = 1L;
        DeadlineException(String message, String reference, int refusal) {
            super(FailureKind.DEADLINE, message, reference, refusal);
        }
    }
    public static final class CancelledException extends ClientException {
        private static final long serialVersionUID = 1L;
        CancelledException(String message, String reference, int refusal) {
            super(FailureKind.CANCELLED, message, reference, refusal);
        }
    }
    public static final class EventOverflowException extends ClientException {
        private static final long serialVersionUID = 1L;
        EventOverflowException(String message, String reference, int refusal) {
            super(FailureKind.OVERFLOW, message, reference, refusal);
        }
    }
    public static final class ProtocolException extends ClientException {
        private static final long serialVersionUID = 1L;
        ProtocolException(String message, String reference, int refusal) {
            super(FailureKind.PROTOCOL, message, reference, refusal);
        }
    }
    public static final class TypeMismatchException extends ClientException {
        private static final long serialVersionUID = 1L;
        TypeMismatchException(String message, String reference, int refusal) {
            super(FailureKind.TYPE, message, reference, refusal);
        }
    }
    public static final class ClosedException extends ClientException {
        private static final long serialVersionUID = 1L;
        ClosedException(String message, String reference, int refusal) {
            super(FailureKind.CLOSED, message, reference, refusal);
        }
    }
    public static final class ConsumerInterruptedException extends ClientException {
        private static final long serialVersionUID = 1L;
        ConsumerInterruptedException(String message, String reference, int refusal) {
            super(FailureKind.INTERRUPTED, message, reference, refusal);
        }
    }
    public static final class ReopenRequiredException extends ClientException {
        private static final long serialVersionUID = 1L;
        ReopenRequiredException(String message, String reference, int refusal) {
            super(FailureKind.REOPEN_REQUIRED, message, reference, refusal);
        }
    }
    /**
     * A defect in the Nervix client, never an outcome of the call. It poisoned the session the
     * call was made on, so every later call on that session, and on what was opened on it, throws
     * it too; other sessions keep working. The client never ends the JVM, but the application
     * should stop once it is thrown.
     */
    public static final class FatalException extends ClientException {
        private static final long serialVersionUID = 1L;
        FatalException(String message, String reference, int refusal) {
            super(FailureKind.FATAL, message, reference, refusal);
        }
    }

    /** The credential that opened the session was superseded. Sign in again. */
    public static final class AuthenticationRevokedException extends ClientException {
        private static final long serialVersionUID = 1L;
        AuthenticationRevokedException(String message, String reference, int refusal) {
            super(FailureKind.AUTHENTICATION_REVOKED, message, reference, refusal);
        }
    }

    /** State never references its Cleaner referent. Its monitor covers only native short calls. */
    private static final class State implements Runnable {
        private enum Phase { OPEN, CLOSING, CLOSED }
        private long pointer;
        private Phase phase = Phase.OPEN;
        private boolean active;
        State(long pointer) {
            if (pointer == 0) throw new IllegalArgumentException("a handle must be present");
            this.pointer = pointer;
        }
        private long present() {
            if (phase != Phase.OPEN) throw new ClosedException("the Java handle is closed", null, 0);
            return pointer;
        }
        private long enter() {
            long owned = present();
            if (active) throw new IllegalStateException("reentrant access to a native handle");
            active = true;
            return owned;
        }
        private void leave() {
            active = false;
            if (phase == Phase.CLOSING) release();
        }
        private void release() {
            long owned = pointer;
            pointer = 0;
            phase = Phase.CLOSED;
            Native.release(owned);
        }
        synchronized <T> T read(LongFunction<T> call) {
            long owned = enter();
            try { return call.apply(owned); } finally { leave(); }
        }
        synchronized void write(LongConsumer call) {
            long owned = enter();
            try { call.accept(owned); } finally { leave(); }
        }
        synchronized Lease lease() {
            long owned = enter();
            try {
                long retained = Native.retain(owned);
                try { return new Lease(retained); }
                catch (Throwable failure) { Native.release(retained); throw failure; }
            } finally { leave(); }
        }
        @Override public synchronized void run() {
            if (phase == Phase.OPEN) {
                // A class loader may call close again on this same thread during JNI marshalling.
                // Stop admission immediately; the last admitted call releases its live borrow.
                phase = Phase.CLOSING;
                if (!active) release();
            }
        }
    }
    private static final class Lease implements AutoCloseable {
        private long pointer;
        Lease(long pointer) { this.pointer = pointer; }
        // Cleanup after a failed buffer publication can race the root buffer's Cleaner.
        @Override public synchronized void close() {
            if (pointer != 0) { long owned = pointer; pointer = 0; Native.release(owned); }
        }
    }
    public abstract static class Handle implements AutoCloseable {
        private final State state;
        private final Cleaner.Cleanable cleanup;
        Handle(long pointer) {
            State owned;
            try { owned = new State(pointer); }
            catch (Throwable failure) {
                if (pointer != 0) Native.release(pointer);
                throw failure;
            }
            try { this.cleanup = CLEANER.register(this, owned); this.state = owned; }
            catch (Throwable failure) { owned.run(); throw failure; }
        }
        final <T> T read(LongFunction<T> call) {
            try { return state.read(call); } finally { Reference.reachabilityFence(this); }
        }
        final void write(LongConsumer call) {
            try { state.write(call); } finally { Reference.reachabilityFence(this); }
        }
        final Lease lease() {
            try { return state.lease(); } finally { Reference.reachabilityFence(this); }
        }
        final ByteBuffer directBuffer() {
            Lease retained = lease();
            try {
                ByteBuffer root = (ByteBuffer) Native.buffer(retained.pointer);
                // A direct view's attachment retains the root across slice/duplicate chains.
                // The Cleaner belongs to that root, which is never exposed as writable.
                CLEANER.register(root, retained::close);
                return root.asReadOnlyBuffer();
            } catch (Throwable failure) { retained.close(); throw failure; }
        }
        @Override public void close() { cleanup.clean(); }
    }
    private static Lease token(Cancel cancel) { return cancel == null ? new Lease(0) : cancel.lease(); }

    public record Varlen(long[] offsets, byte[] data) {}
    public record Subscription(String name, long generation) {}
    /** A restoration the session refused for now: why, and what the session waits for before its next attempt. {@code retryAfterNanos} is the declared retry's length when {@code restorationWait} is RETRY, and null for a wait that ends at its event. */
    public record RestorationFailure(RestorationCause cause, String message, RestorationWait restorationWait, Long retryAfterNanos) {
        RestorationFailure(int cause, String message, int restorationWait, Long retryAfterNanos) { this(RestorationCause.of(cause), message, RestorationWait.of(restorationWait), retryAfterNanos); }
    }
    public record Diagnostic(String message, long[] span) {}
    public record Backup(long bytes, byte[] digest) {}
    public record Restore(boolean dryRun, long domains, long resourceVersions, long models, boolean failed) {}
    /**
     * What the nodes discarded for the entities a command dropped: a DROP, or the COMMIT of a
     * transaction that dropped them. Counts retain unsigned bits.
     *
     * @param entities each dropped entity that runs on nodes
     * @param unreported the nodes whose discards are not known, in name order
     */
    public record DropReport(List<DroppedEntity> entities, List<String> unreported) {
        DropReport(Object[] fields) {
            this(dropped((Object[]) fields[0]), values((Object[]) fields[1], String.class));
        }
        private static List<DroppedEntity> dropped(Object[] entities) {
            return Arrays.stream(entities).map(entity -> new DroppedEntity((Object[]) entity)).toList();
        }
    }
    /**
     * One dropped entity.
     *
     * @param kind the entity's kind as Plexus names it, such as WINDOW PROCESSOR
     * @param name the entity's name
     * @param discarded the work discarded for it, by kind; empty when nothing was discarded
     */
    public record DroppedEntity(String kind, String name, Map<DiscardedWorkKind, Long> discarded) {
        DroppedEntity(Object[] fields) {
            this((String) fields[0], (String) fields[1], discarded((long[]) fields[2]));
        }
        private static Map<DiscardedWorkKind, Long> discarded(long[] numbers) {
            var discarded = new java.util.EnumMap<DiscardedWorkKind, Long>(DiscardedWorkKind.class);
            for (int index = 0; index < numbers.length; index += 2) {
                discarded.put(DiscardedWorkKind.of(Math.toIntExact(numbers[index])), numbers[index + 1]);
            }
            return java.util.Collections.unmodifiableMap(discarded);
        }
    }
    /**
     * How a stop ended and what its teardown cut.
     *
     * @param domain the domain that stopped
     * @param ending how the stop ended
     * @param enforcingRequest the execution reference of the operator's request that enforced the
     *     stop, or null when the stop completed or the licensing stop enforced it
     * @param nodes every node that ran the domain, in name order
     */
    public record StopReport(String domain, StopEnding ending, String enforcingRequest, List<StopNode> nodes) {
        StopReport(Object[] fields) {
            this((String) fields[0], StopEnding.of(Math.toIntExact(((long[]) fields[1])[0])), (String) fields[2], nodes((Object[]) fields[3]));
        }
        private static List<StopNode> nodes(Object[] nodes) {
            return Arrays.stream(nodes).map(node -> new StopNode((Object[]) node)).toList();
        }
    }
    /**
     * One node that ran a stopped domain.
     *
     * @param node the node's name
     * @param cuts what its teardown cut, empty when it cut nothing, or null when the node left or
     *     restarted before its report was collected
     */
    public record StopNode(String node, List<StopCut> cuts) {
        StopNode(Object[] fields) {
            this((String) fields[0], fields[1] == null ? null : cuts((Object[]) fields[1]));
        }
        private static List<StopCut> cuts(Object[] cuts) {
            return Arrays.stream(cuts).map(cut -> new StopCut((Object[]) cut)).toList();
        }
    }
    /**
     * One cut of one entity's work on one node. A node has at most one cut of an entity for each kind,
     * and the counts of the states of motion overlap, so counts of different kinds do not add up. The
     * count retains unsigned bits.
     *
     * @param entityKind the entity's kind as Plexus names it, such as WINDOW PROCESSOR
     * @param entity the entity's name
     * @param kind what was cut
     * @param reason why it was cut
     * @param items how many rows, records, messages, batches, steps, publishes or payloads were cut
     */
    public record StopCut(String entityKind, String entity, StopCutKind kind, StopCutReason reason, long items) {
        StopCut(Object[] fields) {
            this((String) fields[0], (String) fields[1], (long[]) fields[2]);
        }
        private StopCut(String entityKind, String entity, long[] numbers) {
            this(entityKind, entity, StopCutKind.of(Math.toIntExact(numbers[0])), StopCutReason.of(Math.toIntExact(numbers[1])), numbers[2]);
        }
    }
    /**
     * What a statement that changes a state table did, whether or not it finished. Counts retain
     * unsigned bits.
     *
     * @param entityKind the graph node's kind as Plexus names it, such as DEDUPLICATOR
     * @param entity the graph node's name
     * @param table the state table by the name its statements use, such as keys
     * @param operation what the statement does with the rows it selects
     * @param partitions one entry for each partition of the graph node, in partition order
     * @param failedBranches the first branches on which the change went wrong, at most a hundred,
     *     ordered by partition and then by fingerprint
     * @param failedBranchesNotShown how many more branches the change went wrong on
     */
    public record StateChangeReport(
        String entityKind, String entity, String table, StateChangeOperation operation,
        List<PartitionStateChange> partitions, List<FailedBranchChange> failedBranches, long failedBranchesNotShown
    ) {
        StateChangeReport(Object[] fields) {
            this((String) fields[0], (String) fields[1], (String) fields[2], (long[]) fields[3], (Object[]) fields[4], (Object[]) fields[5]);
        }
        private StateChangeReport(String entityKind, String entity, String table, long[] numbers, Object[] partitions, Object[] failedBranches) {
            this(
                entityKind, entity, table, StateChangeOperation.of(Math.toIntExact(numbers[0])),
                Arrays.stream(partitions).map(change -> new PartitionStateChange((Object[]) change)).toList(),
                Arrays.stream(failedBranches).map(failed -> new FailedBranchChange((Object[]) failed)).toList(),
                numbers[1]
            );
        }
    }
    /**
     * What a statement changed in one partition of the graph node. Counts retain unsigned bits.
     *
     * @param partition the partition's number, or null for a graph node that runs as one unit,
     *     because it has no branches or its parametrizer declares one partition
     * @param branchesExamined branches the statement reached, whether or not it selected a row of
     *     theirs; a graph node without branches counts as one
     * @param branchesChanged branches of which at least one row changed
     * @param rowsChanged rows the statement changed
     * @param rowsInFlight selected rows the statement left alone because a message that brought them
     *     is still in flight
     * @param outcome how the change of the partition ended
     * @param cancellation why the statement ended before it reached every branch, or null for every
     *     other outcome
     * @param failure the first failed branch's reason, or why the partition as a whole could not be
     *     changed, or null for every other outcome
     */
    public record PartitionStateChange(
        Long partition, long branchesExamined, long branchesChanged, long rowsChanged, long rowsInFlight,
        PartitionChangeOutcome outcome, StateChangeCancellation cancellation, StateChangeFailure failure
    ) {
        PartitionStateChange(Object[] fields) {
            this((Long) fields[0], (long[]) fields[1]);
        }
        private PartitionStateChange(Long partition, long[] numbers) {
            this(
                partition, numbers[0], numbers[1], numbers[2], numbers[3],
                PartitionChangeOutcome.of(Math.toIntExact(numbers[4])),
                optional(StateChangeCancellation.values(), Math.toIntExact(numbers[5])),
                optional(StateChangeFailure.values(), Math.toIntExact(numbers[6]))
            );
        }
    }
    /**
     * One branch on which the change went wrong. A branch key can be sensitive, so its fingerprint
     * names the branch.
     *
     * @param partition the number of the partition that ran the branch, or null for a graph node
     *     that runs as one unit
     * @param branch the branch's opaque 32-byte fingerprint, or null for a graph node without
     *     branches
     * @param failure why the branch could not be changed
     */
    public record FailedBranchChange(Long partition, byte[] branch, StateChangeFailure failure) {
        FailedBranchChange(Object[] fields) {
            this((Long) fields[0], (byte[]) fields[1], StateChangeFailure.of(Math.toIntExact(((long[]) fields[2])[0])));
        }
    }
    /**
     * What a change is warned about. No warning refuses the change.
     *
     * @param shortfalls the servers that lack the room for what the change adds to them, in name
     *     order; a command that makes several changes warns of each in turn, so a server can be
     *     listed more than once
     * @param awaiting the graph nodes that are planned before their input has reported how many
     *     partitions it has, ordered by kind and name
     * @param crowded the parametrizers whose input has more partitions than MAX BRANCHES, in name
     *     order
     */
    public record MemoryWarnings(List<ServerShortfall> shortfalls, List<AwaitingMemory> awaiting, List<CrowdedParametrizer> crowded) {
        MemoryWarnings(Object[] fields) {
            this(
                Arrays.stream((Object[]) fields[0]).map(shortfall -> new ServerShortfall((Object[]) shortfall)).toList(),
                Arrays.stream((Object[]) fields[1]).map(awaiting -> new AwaitingMemory((Object[]) awaiting)).toList(),
                Arrays.stream((Object[]) fields[2]).map(crowded -> new CrowdedParametrizer((Object[]) crowded)).toList()
            );
        }
    }
    /**
     * An amount of memory a change is planned to need. The bytes retain unsigned bits.
     *
     * @param bytes the bytes that are planned
     * @param atLeast whether something the figure counts has no size limit, so that it can be more
     */
    public record PlannedMemory(long bytes, boolean atLeast) {
        private static PlannedMemory of(long[] numbers, int index) {
            return new PlannedMemory(numbers[index], numbers[index + 1] != 0);
        }
    }
    /**
     * A server that lacks the room for what the change adds to it.
     *
     * @param server the server's name
     * @param room the room it had when the change was planned
     * @param planned what the change adds to it in all
     * @param shortBy how much more that is than the server has room for
     * @param nodes everything the change adds to it, ordered by kind and name
     */
    public record ServerShortfall(String server, MemoryRoom room, PlannedMemory planned, PlannedMemory shortBy, List<NodeShortfall> nodes) {
        ServerShortfall(Object[] fields) {
            this(
                (String) fields[0], new MemoryRoom((Object[]) fields[2]),
                PlannedMemory.of((long[]) fields[1], 0), PlannedMemory.of((long[]) fields[1], 2),
                Arrays.stream((Object[]) fields[3]).map(node -> new NodeShortfall((Object[]) node)).toList()
            );
        }
    }
    /**
     * The room a server had for more memory when the change was planned. The bytes retain unsigned
     * bits.
     *
     * @param bytes the room
     * @param bound what bounds it
     * @param controlGroup the path of the control group that bounds it, or null for every other bound
     * @param complete whether the server read every figure its room depends on; a figure it could not
     *     read may bound the room more tightly
     */
    public record MemoryRoom(long bytes, MemoryRoomBound bound, String controlGroup, boolean complete) {
        MemoryRoom(Object[] fields) {
            this((long[]) fields[0], (String) fields[1]);
        }
        private MemoryRoom(long[] numbers, String controlGroup) {
            this(numbers[0], MemoryRoomBound.of(Math.toIntExact(numbers[1])), controlGroup, numbers[2] != 0);
        }
    }
    /**
     * A graph node the change adds to a server that lacks the room. The units retain unsigned bits.
     *
     * @param entityKind the graph node's kind as Plexus names it, such as DEDUPLICATOR
     * @param entity the graph node's name
     * @param units how many of its partitions or instances the server gets; a graph node that runs as
     *     one unit counts as one
     * @param planned what these units are planned to hold together
     * @param basis what that figure stands on
     * @param elsewhere another server that has the room and that the graph node's placement rules
     *     allow, or null when there is none
     */
    public record NodeShortfall(String entityKind, String entity, long units, PlannedMemory planned, PlanBasis basis, String elsewhere) {
        NodeShortfall(Object[] fields) {
            this((String) fields[0], (String) fields[1], (long[]) fields[2], (String) fields[3]);
        }
        private NodeShortfall(String entityKind, String entity, long[] numbers, String elsewhere) {
            this(entityKind, entity, numbers[0], PlannedMemory.of(numbers, 1), PlanBasis.of(Math.toIntExact(numbers[3])), elsewhere);
        }
    }
    /**
     * A graph node that is planned before its input has reported how many partitions it has. What one
     * partition of it is planned to hold is not known yet.
     *
     * @param entityKind the graph node's kind as Plexus names it, such as INGESTOR
     * @param entity the graph node's name
     * @param planned what is planned for it in all
     * @param basis what that figure stands on
     */
    public record AwaitingMemory(String entityKind, String entity, PlannedMemory planned, PlanBasis basis) {
        AwaitingMemory(Object[] fields) {
            this((String) fields[0], (String) fields[1], (long[]) fields[2]);
        }
        private AwaitingMemory(String entityKind, String entity, long[] numbers) {
            this(entityKind, entity, PlannedMemory.of(numbers, 0), PlanBasis.of(Math.toIntExact(numbers[2])));
        }
    }
    /**
     * A parametrizer whose input has more partitions than MAX BRANCHES. Every partition holds at
     * least one branch, so the parametrizer can hold more than MAX BRANCHES of them. The branches
     * retain unsigned bits.
     *
     * @param parametrizer the parametrizer's name
     * @param partitions how many partitions its input has
     * @param maxBranches its MAX BRANCHES
     */
    public record CrowdedParametrizer(String parametrizer, int partitions, long maxBranches) {
        CrowdedParametrizer(Object[] fields) {
            this((String) fields[0], Math.toIntExact(((long[]) fields[1])[0]), ((long[]) fields[1])[1]);
        }
    }
    /**
     * The memory of a domain's graph on every server, beside what is planned for it.
     *
     * @param totals what the domain holds on all of its servers together in each class of memory,
     *     RAM first
     * @param servers every server that runs a part of the graph or holds something for it, in name
     *     order
     * @param graphNodes every graph node with a plan, in the order the graph is planned, and then
     *     every other one a server holds something for
     * @param branches the live branches of each parametrizer, in name order
     * @param crowded the parametrizers whose input has more partitions than MAX BRANCHES, in name
     *     order
     */
    public record DomainMemory(List<MemoryTotal> totals, List<ServerMemory> servers, List<GraphNodeMemory> graphNodes, List<LiveBranches> branches, List<CrowdedParametrizer> crowded) {
        DomainMemory(Object[] fields) {
            this(
                MemoryTotal.all((long[]) fields[0]),
                Arrays.stream((Object[]) fields[1]).map(server -> new ServerMemory((Object[]) server)).toList(),
                Arrays.stream((Object[]) fields[2]).map(node -> new GraphNodeMemory((Object[]) node)).toList(),
                Arrays.stream((Object[]) fields[3]).map(branches -> new LiveBranches((Object[]) branches)).toList(),
                Arrays.stream((Object[]) fields[4]).map(crowded -> new CrowdedParametrizer((Object[]) crowded)).toList()
            );
        }
    }
    /**
     * What is held in one class of physical memory.
     *
     * @param memoryClass the class
     * @param held the bytes held in it
     */
    public record MemoryTotal(PhysicalMemoryClass memoryClass, MeasuredMemory held) {
        private static List<MemoryTotal> all(long[] numbers) {
            var totals = new ArrayList<MemoryTotal>(numbers.length / 3);
            for (int at = 0; at < numbers.length; at += 3) {
                totals.add(new MemoryTotal(PhysicalMemoryClass.of(Math.toIntExact(numbers[at])), MeasuredMemory.of(numbers, at + 1)));
            }
            return List.copyOf(totals);
        }
    }
    /**
     * Bytes the servers measured. They retain unsigned bits.
     *
     * @param bytes the bytes that were measured
     * @param atLeast whether something the figure stands for was not measured, so that more can be held
     */
    public record MeasuredMemory(long bytes, boolean atLeast) {
        private static MeasuredMemory of(long[] numbers, int index) {
            return new MeasuredMemory(numbers[index], numbers[index + 1] != 0);
        }
    }
    /**
     * A server that runs a part of the graph or holds something for it. It has either a reading or
     * the reason why there is none.
     *
     * @param server the server's name
     * @param reading what the server answered, or null when it gave no answer
     * @param unavailable why it gave no answer, or null when it did
     */
    public record ServerMemory(String server, ServerReading reading, String unavailable) {
        ServerMemory(Object[] fields) {
            this((String) fields[0], fields[1] == null ? null : new ServerReading((Object[]) fields[1]), (String) fields[2]);
        }
    }
    /**
     * What a server measured of its own memory and of the domain's. The bytes retain unsigned bits.
     *
     * @param heldBytes what the server holds for all of its domains together
     * @param dataLimitBytes the limit on what its graphs hold
     * @param room the room it had for more
     * @param memories what this domain holds in each memory of the server, its RAM first
     */
    public record ServerReading(long heldBytes, long dataLimitBytes, MemoryRoom room, List<HeldInMemory> memories) {
        ServerReading(Object[] fields) {
            this(
                ((long[]) fields[0])[0], ((long[]) fields[0])[1], new MemoryRoom((Object[]) fields[1]),
                Arrays.stream((Object[]) fields[2]).map(held -> new HeldInMemory((Object[]) held)).toList()
            );
        }
    }
    /**
     * What the domain holds in one physical memory of a server.
     *
     * @param memory the memory
     * @param held the bytes held in it, every allocation once, however many graph nodes share it
     */
    public record HeldInMemory(PhysicalMemory memory, MeasuredMemory held) {
        HeldInMemory(Object[] fields) {
            this(new PhysicalMemory((Object[]) fields[0]), MeasuredMemory.of((long[]) fields[1], 0));
        }
    }
    /**
     * One physical memory of a server: its RAM, or the memory of one of its GPUs.
     *
     * @param memoryClass its class
     * @param gpu the identifier of the GPU, or null for the RAM of the server
     * @param gpuInstance the number of the instance when the GPU is divided into instances with
     *     memory of their own, or null otherwise
     */
    public record PhysicalMemory(PhysicalMemoryClass memoryClass, String gpu, Long gpuInstance) {
        PhysicalMemory(Object[] fields) {
            this(PhysicalMemoryClass.of(Math.toIntExact(((long[]) fields[0])[0])), (String) fields[1], (Long) fields[2]);
        }
    }
    /**
     * A graph node over all of its servers.
     *
     * @param entityKind the graph node's kind as Plexus names it, such as RELAY
     * @param entity the graph node's name
     * @param plan what is planned for it, or null when nothing is and a server still holds something
     *     for it
     * @param totals what it holds on its servers together in each class of memory, RAM first; two
     *     graph nodes that share a message both count it, and the domain counts it once
     * @param servers every server that runs a part of it or holds something for it, in name order
     */
    public record GraphNodeMemory(String entityKind, String entity, GraphNodePlan plan, List<MemoryTotal> totals, List<GraphNodeOnServer> servers) {
        GraphNodeMemory(Object[] fields) {
            this(
                (String) fields[0], (String) fields[1],
                fields[2] == null ? null : new GraphNodePlan((Object[]) fields[2]),
                MemoryTotal.all((long[]) fields[3]),
                Arrays.stream((Object[]) fields[4]).map(onServer -> new GraphNodeOnServer((Object[]) onServer)).toList()
            );
        }
    }
    /**
     * What is planned for a graph node. The request retains unsigned bits.
     *
     * @param requestBytes the MEMORY REQUEST of each copy it runs, or null when it declares none
     * @param planned what is planned for all copies it can run
     * @param basis what that figure stands on
     * @param maximum the most all of those copies can hold by the limits the graph declares
     */
    public record GraphNodePlan(Long requestBytes, PlannedMemory planned, PlanBasis basis, PlannedMemory maximum) {
        GraphNodePlan(Object[] fields) {
            this((Long) fields[0], (long[]) fields[1]);
        }
        private GraphNodePlan(Long requestBytes, long[] numbers) {
            this(requestBytes, PlannedMemory.of(numbers, 0), PlanBasis.of(Math.toIntExact(numbers[2])), PlannedMemory.of(numbers, 3));
        }
    }
    /**
     * A graph node on one server.
     *
     * @param server the server's name
     * @param planned what is planned for the part of the graph node the server runs, or null when it
     *     is to run none, and keeps a replica or only still holds something
     * @param holdings what the graph node holds in each memory of the server, its RAM first, or null
     *     when the server gave no answer; an empty list is a measured nothing
     */
    public record GraphNodeOnServer(String server, PlannedMemory planned, List<GraphNodeHoldings> holdings) {
        GraphNodeOnServer(Object[] fields) {
            this(
                (String) fields[0],
                fields[1] == null ? null : PlannedMemory.of((long[]) fields[1], 0),
                fields[2] == null ? null : Arrays.stream((Object[]) fields[2]).map(holdings -> new GraphNodeHoldings((Object[]) holdings)).toList()
            );
        }
    }
    /**
     * What a graph node holds in one physical memory of a server. The bytes retain unsigned bits.
     *
     * @param memory the memory
     * @param held everything the graph node holds there, its own memory and what it shares
     * @param ownBytes the memory only this graph node holds
     * @param sharedBytes the messages it holds by reference, which the domain counts once
     * @param limits its limits beside what is used of them
     * @param buffers the buffers of its connector
     */
    public record GraphNodeHoldings(PhysicalMemory memory, MeasuredMemory held, long ownBytes, long sharedBytes, List<LimitedUse> limits, List<ConnectorBuffer> buffers) {
        GraphNodeHoldings(Object[] fields) {
            this(new PhysicalMemory((Object[]) fields[0]), (long[]) fields[1], (long[]) fields[2], (Object[]) fields[3]);
        }
        private GraphNodeHoldings(PhysicalMemory memory, long[] numbers, long[] limits, Object[] buffers) {
            this(
                memory, MeasuredMemory.of(numbers, 0), numbers[2], numbers[3], LimitedUse.all(limits),
                Arrays.stream(buffers).map(buffer -> new ConnectorBuffer((Object[]) buffer)).toList()
            );
        }
    }
    /**
     * A limit of a graph node beside what the copies that run now use of it. The numbers retain
     * unsigned bits.
     *
     * @param resource what is limited
     * @param limitBytes the most one copy may use
     * @param copies the copies that run now, one for each branch or one for the whole graph node
     * @param usedBytes what all of these copies use together
     * @param fullestBytes what the fullest of them uses
     */
    public record LimitedUse(LimitedResource resource, long limitBytes, long copies, long usedBytes, long fullestBytes) {
        private static List<LimitedUse> all(long[] numbers) {
            var limits = new ArrayList<LimitedUse>(numbers.length / 5);
            for (int at = 0; at < numbers.length; at += 5) {
                limits.add(new LimitedUse(LimitedResource.of(Math.toIntExact(numbers[at])), numbers[at + 1], numbers[at + 2], numbers[at + 3], numbers[at + 4]));
            }
            return List.copyOf(limits);
        }
    }
    /**
     * A buffer between an external system and an ingestor or emitter. It has either its bytes, which
     * retain unsigned bits, or what bounds it.
     *
     * @param connector the connector, such as PULSAR
     * @param entity what the graph node reads or writes there, such as TOPIC
     * @param buffer the buffer's name, such as receive_queue
     * @param heldBytes the bytes in the buffer, or null when nobody measures it
     * @param boundedBy what bounds a buffer nobody measures, in words, or null for a measured one
     * @param accounting how this buffer's bytes are accounted for
     * @param declaredBound the bound in words, including any conditions
     * @param owner the kind of physical owner
     * @param ownerCount the observed number of owners, or null when unavailable
     * @param sharedClient the named client that owns a shared pool, or null for independent storage
     * @param limits the configured quantities in their original units and scopes
     */
    public record ConnectorBuffer(
        String connector, String entity, String buffer, Long heldBytes, String boundedBy,
        String accounting, String declaredBound, String owner, Long ownerCount, String sharedClient,
        List<ConnectorBufferLimit> limits
    ) {
        ConnectorBuffer(Object[] fields) {
            this(
                (String) fields[0], (String) fields[1], (String) fields[2], (Long) fields[3],
                (String) fields[4], (String) fields[5], (String) fields[6], (String) fields[7],
                (Long) fields[8], (String) fields[9],
                Arrays.stream((Object[]) fields[10])
                    .map(limit -> new ConnectorBufferLimit((Object[]) limit)).toList()
            );
        }
    }

    /** A connector buffer's configured amount, unit and scope. The amount retains unsigned bits. */
    public record ConnectorBufferLimit(long amount, String unit, String scope) {
        ConnectorBufferLimit(Object[] fields) {
            this((Long) fields[0], (String) fields[1], (String) fields[2]);
        }
    }
    /**
     * The branches that live under a parametrizer beside the most it allows. The branches retain
     * unsigned bits.
     *
     * @param parametrizer the parametrizer's name
     * @param maxBranches its MAX BRANCHES
     * @param counted the branches that were counted, or null while the domain is stopped and runs none
     * @param uncounted the partitions whose branches nobody counted; with any of them, more branches
     *     can live than were counted
     */
    public record LiveBranches(String parametrizer, long maxBranches, Long counted, List<UncountedPartitions> uncounted) {
        LiveBranches(Object[] fields) {
            this(
                (String) fields[0], ((long[]) fields[1])[0], (Long) fields[2],
                Arrays.stream((Object[]) fields[3]).map(partitions -> new UncountedPartitions((Object[]) partitions)).toList()
            );
        }
    }
    /**
     * Partitions whose branches nobody counted, for one reason. Their number retains unsigned bits.
     *
     * @param reason why nobody counted them
     * @param partitions how many they are
     * @param server the server they are on, or null when they have none
     * @param detail why that server gave no answer, in words, or null for every other reason
     */
    public record UncountedPartitions(UncountedReason reason, long partitions, String server, String detail) {
        UncountedPartitions(Object[] fields) {
            this(UncountedReason.of(Math.toIntExact(((long[]) fields[0])[0])), ((long[]) fields[0])[1], (String) fields[1], (String) fields[2]);
        }
    }
    /**
     * What a cluster status says of the node that answered it and the cluster schedule. A revision
     * retains unsigned bits.
     *
     * @param node the node that answered
     * @param loadedRevision the runtime revision whose graphs the node loaded last, or null while it
     *     has loaded none since it started and runs no graph
     * @param refused the newest revision whose graphs the node could not load, or null
     * @param underReplicatedUnits scheduled stateful units with fewer assigned replicas than the
     *     cluster asks for, in domain, entity and unit order
     * @param json one lossless JSON document of the same facts
     */
    public record ClusterStatus(String node, Long loadedRevision, RefusedGraphs refused, List<UnderReplicatedUnit> underReplicatedUnits, String json) {
        public ClusterStatus {
            underReplicatedUnits = List.copyOf(underReplicatedUnits);
        }
        ClusterStatus(Object[] fields) {
            this(
                (String) fields[0],
                fields[1] == null ? null : (Long) ((long[]) fields[1])[0],
                fields[2] == null ? null : new RefusedGraphs((Object[]) fields[2]),
                Arrays.stream((Object[]) fields[3]).map(unit -> new UnderReplicatedUnit((Object[]) unit)).toList(),
                (String) fields[4]);
        }
    }
    /**
     * One scheduled stateful unit that currently has fewer assigned replicas than the cluster asks
     * for.
     *
     * @param domain the domain that owns the unit
     * @param entityKind the graph node's kind as Plexus names it, such as {@code DEDUPLICATOR}
     * @param entity the graph node's name within its domain
     * @param unitKind whether the unit is a single execution, a partition, or an instance
     * @param unitIndex the partition or instance number, or null for a single unit
     * @param replicas how many replicas the committed schedule currently assigns to the unit
     * @param requestedReplicas how many replicas the cluster asks for
     */
    public record UnderReplicatedUnit(String domain, String entityKind, String entity, InspectionUnitKind unitKind, Long unitIndex, long replicas, long requestedReplicas) {
        UnderReplicatedUnit(Object[] fields) {
            this(
                (String) fields[0],
                (String) fields[1],
                (String) fields[2],
                InspectionUnitKind.of(Math.toIntExact(((long[]) fields[4])[0])),
                (Long) fields[3],
                ((long[]) fields[4])[1],
                ((long[]) fields[4])[2]);
        }
    }
    /**
     * A committed revision whose graphs a node could not load. The revision retains unsigned bits.
     *
     * @param revision the runtime revision
     * @param domain the domain that does not build on the node
     * @param reason why it does not, as the node describes it
     */
    public record RefusedGraphs(long revision, String domain, String reason) {
        RefusedGraphs(Object[] fields) { this(((long[]) fields[0])[0], (String) fields[1], (String) fields[2]); }
    }
    /**
     * How a SYNC ended, how far each partition came, and what the domain keeps that no save covers.
     *
     * @param domain the domain whose state the statement saved
     * @param level the safety the statement asked for
     * @param levelReplicas how many replicas of each partition the statement named, or null for a
     *     level that names no number
     * @param ending how the statement ended
     * @param cancelAfterNanos the CANCEL AFTER that passed, or null unless it ended the statement;
     *     nanoseconds that retain unsigned bits
     * @param partitions every partition whose state is saved, once each, ordered by its entity's
     *     kind's text, such as window_processor, then by the entity's name, then by the unit and then
     *     by the owner
     * @param unsaved every graph node that keeps a state with no saved form, ordered by its kind's
     *     text and then by its name
     */
    public record SyncReport(String domain, SyncLevel level, Long levelReplicas, SyncEnding ending, Long cancelAfterNanos, List<PartitionSync> partitions, List<UnsavedStates> unsaved) {
        SyncReport(Object[] fields) {
            this((String) fields[0], (long[]) fields[1], (Long) fields[2], (Long) fields[3], (Object[]) fields[4], (Object[]) fields[5]);
        }
        private SyncReport(String domain, long[] numbers, Long levelReplicas, Long cancelAfterNanos, Object[] partitions, Object[] unsaved) {
            this(domain, SyncLevel.of(Math.toIntExact(numbers[0])), levelReplicas, SyncEnding.of(Math.toIntExact(numbers[1])), cancelAfterNanos, partitions(partitions), unsaved(unsaved));
        }
        private static List<PartitionSync> partitions(Object[] partitions) {
            return Arrays.stream(partitions).map(partition -> new PartitionSync((Object[]) partition)).toList();
        }
        private static List<UnsavedStates> unsaved(Object[] unsaved) {
            return Arrays.stream(unsaved).map(entity -> new UnsavedStates((Object[]) entity)).toList();
        }
    }
    /**
     * One partition a SYNC covered, and how it ended. One server runs a unit of a graph node, so a
     * unit is one partition. The exception is a graph node that runs on every server, such as an
     * HTTP endpoint's ingestor: its unit is a partition on each of them, and no replica copies its
     * state.
     *
     * @param entityKind the entity's kind as Plexus names it, such as WINDOW PROCESSOR
     * @param entity the entity's name
     * @param unitKind which kind of the entity's execution units the partition is
     * @param unitIndex the unit's number among the entity's partitions or instances, retaining
     *     unsigned bits, or null for its single unit
     * @param owner the server that ran the partition last, its new one after a move and the lost one
     *     after a loss, or null while no server ran it
     * @param confirmed how many replicas confirmed the partition's whole state at the level
     * @param asked how many replicas had to confirm it: as many as the level asks for, and none for
     *     a graph node that runs on every server
     * @param outcome whether the partition reached the level
     * @param waitingFor what the partition was waiting for, or null unless it was cancelled
     * @param failure why the partition can no longer reach the level, or null unless it failed
     */
    public record PartitionSync(String entityKind, String entity, InspectionUnitKind unitKind, Long unitIndex, String owner, long confirmed, long asked, PartitionSyncOutcome outcome, SyncWait waitingFor, SyncFailure failure) {
        PartitionSync(Object[] fields) {
            this((String) fields[0], (String) fields[1], (long[]) fields[2], (Long) fields[3], (String) fields[4], (Object[]) fields[5], (Long) fields[6]);
        }
        private PartitionSync(String entityKind, String entity, long[] numbers, Long unitIndex, String owner, Object[] waitingFor, Long failure) {
            this(entityKind, entity, InspectionUnitKind.of(Math.toIntExact(numbers[0])), unitIndex, owner, numbers[2], numbers[3], PartitionSyncOutcome.of(Math.toIntExact(numbers[1])), waitingFor == null ? null : new SyncWait(waitingFor), failure == null ? null : SyncFailure.of(Math.toIntExact(failure)));
        }
    }
    /**
     * What a partition was waiting for when its SYNC ended.
     *
     * @param kind what it was waiting for
     * @param states the states that still had to be saved, at least one and in declared order, or
     *     null unless the partition waited for a save or for the capacity to save with
     * @param assigned how many servers keep a copy of the partition, fewer than the level asks for,
     *     or null unless it waited for more of them
     * @param nodes the servers that keep a copy and had not confirmed it, at least one and in name
     *     order, or null unless the partition waited for them
     */
    public record SyncWait(SyncWaitKind kind, List<OwnershipStateComponent> states, Long assigned, List<String> nodes) {
        SyncWait(Object[] fields) {
            this(SyncWaitKind.of(Math.toIntExact(((long[]) fields[0])[0])), fields[1] == null ? null : UnsavedStates.states((long[]) fields[1]), (Long) fields[2], fields[3] == null ? null : values((Object[]) fields[3], String.class));
        }
    }
    /**
     * The states one graph node keeps that have no saved form, so neither a SYNC nor the regular
     * schedule saves them.
     *
     * @param entityKind the entity's kind as Plexus names it, such as REORDERER
     * @param entity the entity's name
     * @param states the states, at least one and in declared order
     */
    public record UnsavedStates(String entityKind, String entity, List<OwnershipStateComponent> states) {
        UnsavedStates(Object[] fields) {
            this((String) fields[0], (String) fields[1], states((long[]) fields[2]));
        }
        private static List<OwnershipStateComponent> states(long[] codes) {
            return Arrays.stream(codes).mapToObj(code -> OwnershipStateComponent.of(Math.toIntExact(code))).toList();
        }
    }
    public record PacedClock(long generation, long periodNanos, long skewNanos, long logicalOrigin, long utcAnchor, double rate) {}
    public record Tick(long generation, long id, long logicalBoundary, long authorityUtc, long servingLogical) {}
    public record AdmissionWindow(long earliestCenter, long latestCenter) {}
    public record Reopen(ReopenReason reason, OpenRefusal refusal) {
        static Reopen from(int[] values) {
            return values == null ? null : new Reopen(ReopenReason.of(values[0]), optional(OpenRefusal.values(), values[1]));
        }
    }
    /** The digits of a DECIMAL level: {@code precision} digits in all, {@code scale} of them after the point. */
    public record Digits(int precision, int scale) {
        /** The bytes one unscaled integer of these digits takes in a copied column: 16 up to 38 digits, 32 above. */
        public int width() { return precision <= 38 ? 16 : 32; }
    }
    /** One level of a field's type; {@code digits} is a DECIMAL level's precision and scale, and null for every other level. */
    public record FieldLevel(FieldType type, long length, Digits digits) {
        public FieldLevel {
            Objects.requireNonNull(type);
            if ((type == FieldType.DECIMAL) != (digits != null)) {
                throw new IllegalArgumentException("a DECIMAL level, and only a DECIMAL level, names its digits");
            }
        }
        /** A level of any type but DECIMAL, which names no digits. */
        public FieldLevel(FieldType type, long length) { this(type, length, null); }
    }
    public static final class Field {
        private final String name;
        private final List<FieldLevel> levels;
        private final boolean nullable;
        private final boolean sensitive;
        Field(String name, int[] kinds, long[] lengths, int[] precisions, int[] scales, boolean nullable, boolean sensitive) {
            this.name = name; this.nullable = nullable; this.sensitive = sensitive;
            var values = new FieldLevel[kinds.length];
            for (int index = 0; index < kinds.length; index++) {
                var type = FieldType.of(kinds[index]);
                var digits = type == FieldType.DECIMAL ? new Digits(precisions[index], scales[index]) : null;
                values[index] = new FieldLevel(type, lengths[index], digits);
            }
            this.levels = List.of(values);
        }
        public String name() { return name; }
        public FieldType type() { return levels.getFirst().type(); }
        public List<FieldLevel> levels() { return levels; }
        public boolean nullable() { return nullable; }
        public boolean sensitive() { return sensitive; }
    }
    private static <T> List<T> values(Object[] array, Class<T> type) {
        return Arrays.stream(array).map(type::cast).toList();
    }
    public static final class EndpointDescription {
        private final long[] numbers;
        private final byte[] contract;
        private final String attachment;
        EndpointDescription(long[] numbers, byte[] contract, String attachment) {
            this.numbers = numbers; this.contract = contract; this.attachment = attachment;
        }
        public long generation() { return numbers[0]; }
        public long batches() { return numbers[1]; }
        public long bytes() { return numbers[2]; }
        public long maxBatchRows() { return numbers[3]; }
        public long maxBatchBytes() { return numbers[4]; }
        public WindowKind window() { return WindowKind.of(Math.toIntExact(numbers[5])); }
        public long outstanding() { return numbers[6]; }
        public long ackTimeoutNanos() { return numbers[7]; }
        public long retryBackoffNanos() { return numbers[8]; }
        public long retryMaxBackoffNanos() { return numbers[9]; }
        public byte[] contract() { return contract.clone(); }
        public String attachment() { return attachment; }
    }
    /** A row that did not complete, indexed from zero within the submission. */
    public record SubmissionRow(long row, SubmissionRowResult result, String message, Long retryAfterNanos) {
        SubmissionRow(long row, int result, String message, long retryAfterNanos) {
            this(row, SubmissionRowResult.of(result), message, retryAfterNanos < 0 ? null : retryAfterNanos);
        }
    }
    public static final class SubmissionInfo {
        private final SubmissionResult result;
        private final String message;
        private final SubmissionRefusal refusal;
        private final BatchDefect defect;
        private final Uncertainty uncertainty;
        private final long rowCount;
        private final List<SubmissionRow> incomplete;
        SubmissionInfo(int result, String message, int refusal, int defect, int uncertainty,
                       long rowCount, Object[] incomplete) {
            this.result = SubmissionResult.of(result); this.message = message;
            this.refusal = optional(SubmissionRefusal.values(), refusal); this.defect = optional(BatchDefect.values(), defect);
            this.uncertainty = uncertainty == 0 ? null : Uncertainty.of(uncertainty);
            this.rowCount = rowCount;
            this.incomplete = incomplete == null ? List.of()
                : Arrays.stream(incomplete).map(SubmissionRow.class::cast).toList();
        }
        public SubmissionResult result() { return result; }
        public String message() { return message; }
        public SubmissionRefusal refusal() { return refusal; }
        public BatchDefect defect() { return defect; }
        public Uncertainty uncertainty() { return uncertainty; }
        /** The submitted row count when individual results were needed. */
        public Long rowCount() { return rowCount == 0 ? null : rowCount; }
        /** The rows that failed or were interrupted, in their original submission order. */
        public List<SubmissionRow> incomplete() { return incomplete; }
    }
    public record Pending(long id, SubmissionInfo outcome) {}
    public static final class Suggestion {
        private final String value;
        private final CompletionKind kind;
        private final long start;
        private final long end;
        private final String replacement;
        Suggestion(String value, int kind, long start, long end, String replacement) {
            this.value = value; this.kind = CompletionKind.of(kind); this.start = start; this.end = end; this.replacement = replacement;
        }
        public String value() { return value; }
        public CompletionKind kind() { return kind; }
        public long start() { return start; }
        public long end() { return end; }
        public String replacement() { return replacement; }
    }
    /**
     * A server notice, a plain value that owns nothing native. Its message is display text: route by kind.
     * A RUNTIME notice that reports a classified error of a graph node carries that error's class and
     * producing node; the three error fields are null together on every other notice.
     */
    public static final class Notice {
        private final NoticeLevel level;
        private final NoticeKind kind;
        private final String message;
        private final String errorClass;
        private final String errorNodeKind;
        private final String errorNode;
        Notice(int level, int kind, String message, String errorClass, String errorNodeKind, String errorNode) {
            this.level = NoticeLevel.of(level); this.kind = NoticeKind.of(kind); this.message = message;
            this.errorClass = errorClass; this.errorNodeKind = errorNodeKind; this.errorNode = errorNode;
        }
        public NoticeLevel level() { return level; }
        public NoticeKind kind() { return kind; }
        public String message() { return message; }
        /** The reported error's canonical lower-case class name, such as "evaluation", or null. */
        public String errorClass() { return errorClass; }
        /** The producing node's model kind as its snake_case name, such as "junction", or null. */
        public String errorNodeKind() { return errorNodeKind; }
        /** The producing node's name, or null. */
        public String errorNode() { return errorNode; }
    }
    public static final class Cancel extends Handle {
        public Cancel() { super(Native.cancelNew()); }
        private Cancel(long pointer) { super(pointer); }
        public static Cancel deadline(double seconds) { return new Cancel(Native.cancelDeadline(seconds)); }
        public void trigger() { write(Native::cancelTrigger); }
    }
    public static final class ConnectOptions extends Handle {
        public ConnectOptions() { super(Native.optionsNew()); }
        public ConnectOptions auth(String username, String password) { write(p -> Native.optionsAuth(p, username, password)); return this; }
        public ConnectOptions tls(TlsRequirement requirement) { write(p -> Native.optionsTls(p, requirement.code())); return this; }
        public ConnectOptions caCertificate(byte[] pem) { write(p -> Native.optionsCa(p, Objects.requireNonNull(pem))); return this; }
        public ConnectOptions seeds(String... servers) { write(p -> Native.optionsSeeds(p, Objects.requireNonNull(servers))); return this; }
        public ConnectOptions connectTimeout(double seconds) { write(p -> Native.optionsTimeout(p, 1, seconds)); return this; }
        public ConnectOptions requestTimeout(double seconds) { write(p -> Native.optionsTimeout(p, 2, seconds)); return this; }
        public ConnectOptions retryTimeout(double seconds) { write(p -> Native.optionsTimeout(p, 3, seconds)); return this; }
        public ConnectOptions backupWaitTimeout(double seconds) { write(p -> Native.optionsTimeout(p, 4, seconds)); return this; }
        /** Seconds a connection with a call open may go without hearing from the node before it is pinged; 30 by default. */
        public ConnectOptions keepaliveInterval(double seconds) { write(p -> Native.optionsTimeout(p, 5, seconds)); return this; }
        /** Seconds that ping may go unanswered before the connection is lost and recovered; 20 by default. */
        public ConnectOptions keepaliveTimeout(double seconds) { write(p -> Native.optionsTimeout(p, 6, seconds)); return this; }
        /** Bytes of one call the node may send before the session reads them; 2 MiB by default. */
        public ConnectOptions streamWindowBytes(long bytes) { write(p -> Native.optionsWindow(p, 1, bytes)); return this; }
        /** Bytes of all calls on one connection the node may send before the session reads them; 5 MiB by default. */
        public ConnectOptions connectionWindowBytes(long bytes) { write(p -> Native.optionsWindow(p, 2, bytes)); return this; }
        /** Calls that wait for a connection while it is opened before the next caller waits; 1,024 by default. */
        public ConnectOptions callQueueCapacity(long calls) { write(p -> Native.optionsLimit(p, 1, calls)); return this; }
        /** Largest header list accepted from the node on one call, each field counted as its name and value plus 32 bytes; 16 KiB by default. */
        public ConnectOptions headerListBytes(long bytes) { write(p -> Native.optionsLimit(p, 2, bytes)); return this; }
        /** Request bytes one call queues for the connection before it waits for the node to read; 1 MiB by default. */
        public ConnectOptions sendBufferBytes(long bytes) { write(p -> Native.optionsLimit(p, 3, bytes)); return this; }
        /** Calls reset for the node's protocol errors before the connection is ended; 1,024 by default. */
        public ConnectOptions maxErrorResetStreams(long streams) { write(p -> Native.optionsLimit(p, 4, streams)); return this; }
        /** Cancelled calls remembered at once, so that frames the node sent for them are ignored; 50 by default. */
        public ConnectOptions rememberedResetStreams(long streams) { write(p -> Native.optionsLimit(p, 5, streams)); return this; }
        /** Seconds each cancelled call is remembered; 1 by default. */
        public ConnectOptions resetStreamDuration(double seconds) { write(p -> Native.optionsTimeout(p, 7, seconds)); return this; }
        /** DATA framing overhead one connection may hold unread before it is ended, in thousandths of the connection window: every nonempty DATA frame shorter than 256 bytes counts its shortfall from 256 until it is read; 500, half the window, by default. */
        public ConnectOptions dataFrameBudgetPermille(long thousandths) { write(p -> Native.optionsLimit(p, 6, thousandths)); return this; }
        /** Empty DATA frames that end no call the node may send over the life of one connection, beyond the one each call may receive when it opens and after each nonempty DATA frame, before the connection is ended; 100 by default. */
        public ConnectOptions maxEmptyDataFrames(long frames) { write(p -> Native.optionsLimit(p, 7, frames)); return this; }
        /** Seconds a connection attempt to an address of one family runs before an address of the other family is tried too; 0.3 by default, 0.01 through 2 (RFC 8305). */
        public ConnectOptions connectionAttemptDelay(double seconds) { write(p -> Native.optionsTimeout(p, 8, seconds)); return this; }
    }
    public static final class Fields extends Handle {
        public Fields() { super(Native.fieldsNew()); }
        public Fields add(String name, FieldType type, long length, boolean nullable, boolean sensitive) {
            write(p -> Native.fieldsAdd(p, Objects.requireNonNull(name), type.code(), length, nullable, sensitive)); return this;
        }
        public Fields element(FieldType type, long length) { write(p -> Native.fieldsElement(p, type.code(), length)); return this; }
        /** Adds a field of a DECIMAL of {@code precision} digits, {@code scale} of them after the point. */
        public Fields addDecimal(String name, int precision, int scale, boolean nullable, boolean sensitive) {
            write(p -> Native.fieldsAddDecimal(p, Objects.requireNonNull(name), precision, scale, nullable, sensitive)); return this;
        }
        /** Adds a DECIMAL of {@code precision} digits, {@code scale} of them after the point, as the element of the innermost list of the last field. */
        public Fields elementDecimal(int precision, int scale) { write(p -> Native.fieldsElementDecimal(p, precision, scale)); return this; }
        public Schema schema() { return read(p -> new Schema(Native.fieldsSchema(p))); }
    }
    public static final class Schema extends Handle {
        private Schema(long pointer) { super(pointer); }
        public List<Field> fields(Part part) { return read(p -> values(Native.schemaFields(p, part.code()), Field.class)); }
        public String parametrizer() { return read(Native::schemaParametrizer); }
    }
    public static final class BatchBuilder extends Handle {
        public BatchBuilder(Schema schema, int rows) { super(schema.read(p -> Native.builderNew(p, rows))); }
        public BatchBuilder states(int column, byte[] states) { write(p -> Native.builderStates(p, column, states)); return this; }
        public BatchBuilder offsets(int column, int level, long[] offsets) { write(p -> Native.builderOffsets(p, column, level, offsets)); return this; }
        public BatchBuilder fixed(int column, int level, byte[] data) { write(p -> Native.builderFixed(p, column, level, data)); return this; }
        public BatchBuilder varlen(int column, int level, long[] offsets, byte[] data) { write(p -> Native.builderVarlen(p, column, level, offsets, data)); return this; }
        public Batch finish() { return read(p -> new Batch(Native.builderFinish(p))); }
    }
    public static final class Batch extends Handle {
        private Batch(long pointer) { super(pointer); }
        public static Batch fromIpc(Schema schema, int rows, byte[] ipc) { return schema.read(p -> new Batch(Native.batchFromIpc(p, rows, ipc))); }
        public int rows() { return read(Native::batchRows); }
        public Schema schema() { return read(p -> new Schema(Native.batchSchema(p))); }
        public byte[] ipc() { return read(Native::batchIpc); }
        public ByteBuffer ipcBuffer() { return directBuffer(); }
        public int cells(int column, int level) { return read(p -> Native.batchCells(p, column, level)); }
        public byte[] states(int column) { return read(p -> Native.batchStates(p, column)); }
        public long[] offsets(int column, int level) { return read(p -> Native.batchOffsets(p, column, level)); }
        public byte[] fixed(int column, int level) { return read(p -> Native.batchFixed(p, column, level)); }
        public Varlen varlen(int column, int level) { return read(p -> (Varlen) Native.batchVarlen(p, column, level)); }
        /** The values of a DECIMAL level of {@code column}, each exactly its number; null for a null row of level 0. */
        public BigDecimal[] decimals(int column, int level) {
            Digits digits;
            try (var schema = schema()) { digits = decimalDigits(schema.fields(Part.ROWS).get(column), level); }
            return Nervix.decimals(fixed(column, level), digits, level == 0 ? states(column) : null);
        }
    }
    public static final class Session extends Handle {
        private Session(long pointer) { super(pointer); }
        public static Session connect(String server, String domain, ConnectOptions options, Cancel cancel) {
            try (var settings = options.lease(); var cancellation = token(cancel)) {
                return new Session(Native.connect(Objects.requireNonNull(server), domain, settings.pointer, cancellation.pointer));
            }
        }
        public static Session connect(String server, String domain) {
            try (var options = new ConnectOptions()) { return connect(server, domain, options, null); }
        }
        public Execution prepare(String query, Cancel cancel) {
            try (var session = lease(); var cancellation = token(cancel)) {
                return new Execution(Native.prepare(session.pointer, Objects.requireNonNull(query), cancellation.pointer));
            }
        }
        public Outcome execute(Execution execution, Cancel cancel) {
            try (var session = lease(); var prepared = execution.lease(); var cancellation = token(cancel)) {
                return new Outcome(Native.execute(session.pointer, prepared.pointer, cancellation.pointer));
            }
        }
        public Outcome command(String query, Cancel cancel) {
            try (var execution = prepare(query, cancel)) { return execute(execution, cancel); }
        }
        public Event nextEvent(Cancel cancel) {
            try (var session = lease(); var cancellation = token(cancel)) {
                return new Event(Native.nextEvent(session.pointer, cancellation.pointer));
            }
        }
        public ClockEvent nextClockEvent(Cancel cancel) {
            try (var session = lease(); var cancellation = token(cancel)) {
                return new ClockEvent(Native.nextClockEvent(session.pointer, cancellation.pointer));
            }
        }
        /** Waits for the next server notice; the notices of a session end with it. */
        public Notice nextNotice(Cancel cancel) {
            try (var session = lease(); var cancellation = token(cancel)) {
                return (Notice) Native.nextNotice(session.pointer, cancellation.pointer);
            }
        }
        public DomainClock domainClock(String domain) {
            return read(p -> { long handle = Native.domainClock(p, domain); return handle == 0 ? null : new DomainClock(handle); });
        }
        public Suggestions suggest(String input, int cursor, int pageSize, String continuation, Cancel cancel) {
            try (var session = lease(); var cancellation = token(cancel)) {
                return new Suggestions(Native.suggest(session.pointer, input, cursor, pageSize, continuation, cancellation.pointer));
            }
        }
        public Producer openProducer(String domain, String ingestor, Fields fields, int batches, long bytes, Cancel cancel) {
            try (var session = lease(); var expected = fields.lease(); var cancellation = token(cancel)) {
                return new Producer(Native.producerOpen(session.pointer, domain, ingestor, expected.pointer, batches, bytes, cancellation.pointer));
            }
        }
        public Consumer openConsumer(String domain, String emitter, Fields fields, int batches, long bytes, Cancel cancel) {
            try (var session = lease(); var expected = fields.lease(); var cancellation = token(cancel)) {
                return new Consumer(Native.consumerOpen(session.pointer, domain, emitter, expected.pointer, batches, bytes, cancellation.pointer));
            }
        }
    }
    public static final class Execution extends Handle {
        private Execution(long pointer) { super(pointer); }
        public String reference() { return read(Native::executionReference); }
    }
    public static final class Outcome extends Handle {
        private Outcome(long pointer) { super(pointer); }
        public Disposition disposition() { return read(p -> Disposition.of(Native.outcomeDisposition(p))); }
        /** The typed upload failure, or null for a completed upload or another command. */
        public UploadFailure uploadFailure() { return read(p -> optional(UploadFailure.values(), Native.outcomeUploadFailure(p))); }
        public String message() { return read(Native::outcomeMessage); }
        public String executionReference() { return read(Native::outcomeReference); }
        public List<Diagnostic> diagnostics() { return read(p -> values(Native.outcomeDiagnostics(p), Diagnostic.class)); }
        public Subscription subscription() { return read(p -> (Subscription) Native.outcomeSubscription(p)); }
        public Schema schema() { return read(p -> { long handle = Native.outcomeSchema(p); return handle == 0 ? null : new Schema(handle); }); }
        public Backup backup() { return read(p -> (Backup) Native.outcomeBackup(p)); }
        public Restore restore() { return read(p -> (Restore) Native.outcomeRestore(p)); }
        /** What the nodes discarded for the entities this command dropped, or null when it dropped none. */
        public DropReport dropReport() {
            return read(p -> { Object[] fields = Native.outcomeDropReport(p); return fields == null ? null : new DropReport(fields); });
        }
        /** How the stop this command requested ended and what it cut, or null for another command. */
        public StopReport stopReport() {
            return read(p -> { Object[] fields = Native.outcomeStopReport(p); return fields == null ? null : new StopReport(fields); });
        }
        /**
         * What this statement changed in a state table, or null for another command and for a
         * statement that was refused before it changed anything.
         */
        public StateChangeReport stateChange() {
            return read(p -> { Object[] fields = Native.outcomeStateChange(p); return fields == null ? null : new StateChangeReport(fields); });
        }
        /**
         * What the servers lack of the memory planned for the change this command made, or null
         * without such a warning. The change was made all the same.
         */
        public MemoryWarnings memoryWarnings() {
            return read(p -> { Object[] fields = Native.outcomeMemoryWarnings(p); return fields == null ? null : new MemoryWarnings(fields); });
        }
        /**
         * What a domain's graph holds in memory on every server beside what is planned for it, which
         * DESCRIBE DOMAIN reports, or null for another command and without a report.
         */
        public DomainMemory domainMemory() {
            return read(p -> { Object[] fields = Native.outcomeDomainMemory(p); return fields == null ? null : new DomainMemory(fields); });
        }
        /** What a cluster status says of the node that answered it, or null for another command. */
        public ClusterStatus clusterStatus() {
            return read(p -> { Object[] fields = Native.outcomeClusterStatus(p); return fields == null ? null : new ClusterStatus(fields); });
        }
        /**
         * How the SYNC this command ran ended and how far each partition came, whether it completed,
         * was cancelled or failed, or null for another command.
         */
        public SyncReport syncReport() {
            return read(p -> { Object[] fields = Native.outcomeSyncReport(p); return fields == null ? null : new SyncReport(fields); });
        }
        public EntityLabelsInspection entityLabels() {
            return read(p -> { long handle = Native.outcomeEntityLabels(p); return handle == 0 ? null : new EntityLabelsInspection(handle); });
        }
        public Inspection stateInspection() {
            return read(p -> { long handle = Native.outcomeInspection(p); return handle == 0 ? null : new Inspection(handle); });
        }
        public NodeInspection nodeInspection() {
            return read(p -> { long handle = Native.outcomeNodeInspection(p); return handle == 0 ? null : new NodeInspection(handle); });
        }
        public UserInspection userInspection() {
            return read(p -> { long handle = Native.outcomeUserInspection(p); return handle == 0 ? null : new UserInspection(handle); });
        }
    }
    /** A cluster user inspection retained independently of the originating outcome. */
    public static final class UserInspection extends Handle {
        private UserInspection(long pointer) { super(pointer); }
        public UserInspectionKind kind() { return read(p -> decode(UserInspectionKind.values(), Native.userInspectionKind(p))); }
        public String json() { return read(Native::userInspectionJson); }
        public Long revision() { return read(p -> (Long) Native.userInspectionRevision(p)); }
        public String currentUser() { return read(Native::userInspectionCurrentUser); }
        public String name() { return read(Native::userInspectionName); }
        public UserAccessStatus status() { return read(p -> optional(UserAccessStatus.values(), Native.userInspectionStatus(p))); }
        public String declaration() { return read(Native::userInspectionDeclaration); }
        public String nextAfter() { return read(Native::userInspectionNextAfter); }
        public Long policyRevision() { return read(p -> (Long) Native.userInspectionPolicyRevision(p)); }
        public UserInspectionRefusal refusal() { return read(p -> optional(UserInspectionRefusal.values(), Native.userInspectionRefusal(p))); }
        public String refusalDetail() { return read(Native::userInspectionRefusalDetail); }
        public List<UserDirectoryEntry> users() {
            return read(p -> {
                Object[] entries = Native.userInspectionUsers(p);
                var result = new ArrayList<UserDirectoryEntry>(entries.length / 2);
                for (int index = 0; index < entries.length; index += 2) {
                    String entryName = (String) entries[index];
                    String entryStatus = (String) entries[index + 1];
                    UserAccessStatus status = switch (entryStatus) {
                        case "enabled" -> UserAccessStatus.ENABLED;
                        case "disabled" -> UserAccessStatus.DISABLED;
                        default -> null;
                    };
                    if (status == null) throw new IllegalStateException("unknown user access status: " + entryStatus);
                    result.add(new UserDirectoryEntry(entryName, status));
                }
                return List.copyOf(result);
            });
        }
        public Map<String, String> labels() {
            return read(p -> {
                Object[] entries = Native.userInspectionLabels(p);
                if (entries == null) return null;
                var labels = new java.util.LinkedHashMap<String, String>(entries.length / 2);
                for (int index = 0; index < entries.length; index += 2) {
                    labels.put((String) entries[index], (String) entries[index + 1]);
                }
                return java.util.Collections.unmodifiableMap(labels);
            });
        }
    }
    /** A cluster node inspection retained independently of the originating outcome. */
    public static final class NodeInspection extends Handle {
        private NodeInspection(long pointer) { super(pointer); }
        public List<String> names() { return read(p -> values(Native.nodeInspectionNames(p), String.class)); }
        public String json() { return read(Native::nodeInspectionJson); }
    }
    /** Exact metadata and its captured policy, retained independently of the originating outcome. */
    public static final class EntityLabelsInspection extends Handle {
        private EntityLabelsInspection(long pointer) { super(pointer); }
        /** The associated domain, or null for cluster-wide user labels. */
        public String domain() { return read(Native::entityLabelsDomain); }
        public String entityKind() { return read(Native::entityLabelsEntityKind); }
        public String entityName() { return read(Native::entityLabelsEntityName); }
        public EntityLabelViewKind view() { return read(p -> decode(EntityLabelViewKind.values(), Native.entityLabelsView(p))); }
        public Long revision() { return read(p -> (Long) Native.entityLabelsRevision(p)); }
        public String transactionId() { return read(Native::entityLabelsTransactionId); }
        public Long position() { return read(p -> (Long) Native.entityLabelsPosition(p)); }
        public byte[] planningBasis() { return read(Native::entityLabelsPlanningBasis); }
        public long policyRevision() { return read(Native::entityLabelsPolicyRevision); }
        public long maxCount() { return read(Native::entityLabelsMaxCount); }
        public long maxKeyBytes() { return read(Native::entityLabelsMaxKeyBytes); }
        public long maxValueBytes() { return read(Native::entityLabelsMaxValueBytes); }
        public long maxBytes() { return read(Native::entityLabelsMaxBytes); }
        public Map<String, String> labels() {
            return read(p -> {
                Object[] entries = Native.entityLabelsEntries(p);
                var labels = new java.util.LinkedHashMap<String, String>(entries.length / 2);
                for (int index = 0; index < entries.length; index += 2) labels.put((String) entries[index], (String) entries[index + 1]);
                return java.util.Collections.unmodifiableMap(labels);
            });
        }
    }
    /** An independently owned typed state page or refusal, with the complete lossless JSON view. */
    public static final class Inspection extends Handle {
        private Inspection(long pointer) { super(pointer); }
        /** The graph domain, or null for a cluster license inspection. */
        public String domain() { return read(Native::inspectionDomain); }
        public String entityKind() { return read(Native::inspectionEntityKind); }
        /** The graph entity name, or null for a cluster license inspection. */
        public String entityName() { return read(Native::inspectionEntityName); }
        public String json() { return read(Native::inspectionJson); }
        public InspectionRejection rejection() { return read(p -> optional(InspectionRejection.values(), Native.inspectionRejection(p))); }
        public String rejectionDetail() { return read(Native::inspectionRejectionDetail); }
        public InspectionTable table() { return read(p -> Native.inspectionHasTable(p) ? new InspectionTable(Native.retain(p)) : null); }
        public InspectionCounts counts() { return read(p -> (InspectionCounts) Native.inspectionCounts(p)); }
        public Long unitCount() { return read(p -> (Long) Native.inspectionUnitCount(p)); }
        public String continuation() { return read(Native::inspectionContinuation); }
        public List<InspectionUnit> units() {
            return read(p -> {
                int count = Native.inspectionUnitsLen(p);
                var units = new ArrayList<InspectionUnit>(count);
                for (int index = 0; index < count; index++) units.add(new InspectionUnit(Native.retain(p), index));
                return List.copyOf(units);
            });
        }
    }
    /** A unit metadata view owns its inspection independently of the originating handle. */
    public static final class InspectionUnit extends Handle {
        private final int unit;
        private InspectionUnit(long pointer, int unit) { super(pointer); this.unit = unit; }
        public InspectionUnitKind kind() { return read(p -> InspectionUnitKind.of(Native.inspectionUnitKind(p, unit))); }
        public Long index() { return read(p -> (Long) Native.inspectionUnitIndex(p, unit)); }
        public String owner() { return read(p -> Native.inspectionUnitOwner(p, unit)); }
        public List<String> replicas() { return read(p -> values(Native.inspectionUnitReplicas(p, unit), String.class)); }
        public String originNode() { return read(p -> Native.inspectionUnitOriginNode(p, unit)); }
        public long originIncarnation() { return read(p -> Native.inspectionUnitOriginIncarnation(p, unit)); }
        public byte[] originFingerprint() { return read(p -> Native.inspectionUnitOriginFingerprint(p, unit)); }
        public long originGeneration() { return read(p -> Native.inspectionUnitOriginGeneration(p, unit)); }
        public long originRevision() { return read(p -> Native.inspectionUnitOriginRevision(p, unit)); }
        public InspectionStage originStage() { return read(p -> InspectionStage.of(Native.inspectionUnitOriginStage(p, unit))); }
        public InspectionCounts counts() { return read(p -> (InspectionCounts) Native.inspectionUnitCounts(p, unit)); }
        public List<InspectionSection> sections() {
            return read(p -> {
                int count = Native.inspectionSectionsLen(p, unit);
                var sections = new ArrayList<InspectionSection>(count);
                for (int index = 0; index < count; index++) sections.add(new InspectionSection(Native.retain(p), unit, index));
                return List.copyOf(sections);
            });
        }
    }
    public static final class InspectionSection extends Handle {
        private final int unit;
        private final int section;
        private InspectionSection(long pointer, int unit, int section) { super(pointer); this.unit = unit; this.section = section; }
        public String name() { return read(p -> Native.inspectionSectionName(p, unit, section)); }
        public long omittedRows() { return read(p -> Native.inspectionSectionOmittedRows(p, unit, section)); }
        public Long watermarkLow() { return read(p -> { long[] columns = Native.inspectionSectionWatermarks(p, unit, section); return columns == null ? null : columns[0]; }); }
        public Long watermarkHigh() { return read(p -> { long[] columns = Native.inspectionSectionWatermarks(p, unit, section); return columns == null ? null : columns[1]; }); }
        public Schema schema() { return read(p -> new Schema(Native.inspectionSectionSchema(p, unit, section))); }
        public List<InspectionFrame> frames() {
            return read(p -> {
                int count = Native.inspectionFramesLen(p, unit, section);
                var frames = new ArrayList<InspectionFrame>(count);
                for (int index = 0; index < count; index++) frames.add(new InspectionFrame(Native.inspectionFrame(p, unit, section, index)));
                return List.copyOf(frames);
            });
        }
    }
    /** A flat state-table view owns its inspection independently of the originating handle. */
    public static final class InspectionTable extends Handle {
        private InspectionTable(long pointer) { super(pointer); }
        public String name() { return read(Native::inspectionTableName); }
        public long rows() { return read(Native::inspectionTableRows); }
        public String continuation() { return read(Native::inspectionContinuation); }
        public List<InspectionColumn> columns() {
            return read(p -> {
                int count = Native.inspectionTableColumnsLen(p);
                var columns = new ArrayList<InspectionColumn>(count);
                for (int index = 0; index < count; index++) {
                    columns.add(new InspectionColumn(
                        InspectionColumnScope.of(Native.inspectionTableColumnScope(p, index)),
                        Native.inspectionTableColumnName(p, index),
                        Native.inspectionTableColumnDisplayName(p, index)
                    ));
                }
                return List.copyOf(columns);
            });
        }
        public Schema schema() { return read(p -> new Schema(Native.inspectionTableSchema(p))); }
        public List<InspectionFrame> frames() {
            return read(p -> {
                int count = Native.inspectionTableFramesLen(p);
                var frames = new ArrayList<InspectionFrame>(count);
                for (int index = 0; index < count; index++) frames.add(new InspectionFrame(Native.inspectionTableFrame(p, index)));
                return List.copyOf(frames);
            });
        }
        public List<InspectionBranchFailure> branchFailures() {
            return read(p -> {
                int count = Native.inspectionTableBranchFailuresLen(p);
                var failures = new ArrayList<InspectionBranchFailure>(count);
                for (int index = 0; index < count; index++) {
                    failures.add(new InspectionBranchFailure(
                        Native.inspectionTableBranchFailureFingerprint(p, index),
                        InspectionBranchFailureReason.of(Native.inspectionTableBranchFailureReason(p, index)),
                        Native.inspectionTableBranchFailureDetail(p, index)
                    ));
                }
                return List.copyOf(failures);
            });
        }
    }
    /** The verified frame and its schema survive their inspection; buffers also survive this handle's close. */
    public static final class InspectionFrame extends Handle {
        private InspectionFrame(long pointer) { super(pointer); }
        public long rowCount() { return read(Native::inspectionFrameRows); }
        public Schema schema() { return read(p -> new Schema(Native.inspectionFrameSchema(p))); }
        public ByteBuffer frame() { return directBuffer(); }
    }
    public static final class Event extends Handle {
        private Event(long pointer) { super(pointer); }
        public EventKind kind() { return read(p -> EventKind.of(Native.eventKind(p))); }
        public long rows() { return read(Native::eventRows); }
        public Subscription subscription() { return read(p -> (Subscription) Native.eventSubscription(p)); }
        public Schema schema() { return read(p -> new Schema(Native.eventSchema(p))); }
        public Batch batch() { return read(p -> new Batch(Native.eventBatch(p))); }
        public ByteBuffer frame() { return directBuffer(); }
        public EndReason endReason() { return read(p -> EndReason.of(Native.eventEnd(p))); }
        public RestorationFailure restorationFailure() { return read(p -> (RestorationFailure) Native.eventRestoration(p)); }
        public byte[] states(Part part, int column) { return read(p -> Native.eventStates(p, part.code(), column)); }
        public byte[] fixed(Part part, int column) { return read(p -> Native.eventFixed(p, part.code(), column)); }
        public Varlen varlen(Part part, int column) { return read(p -> (Varlen) Native.eventVarlen(p, part.code(), column)); }
        public byte[] cell(Part part, int row, int column) { return read(p -> Native.eventCell(p, part.code(), row, column)); }
        /** The values of a DECIMAL column of {@code part}, each exactly its number; null for a null or withheld cell. */
        public BigDecimal[] decimals(Part part, int column) {
            Digits digits;
            try (var schema = schema()) { digits = decimalDigits(schema.fields(part).get(column), 0); }
            return Nervix.decimals(fixed(part, column), digits, states(part, column));
        }
    }
    /** The digits of level {@code level} of {@code field}, refused when that level holds no DECIMAL. */
    private static Digits decimalDigits(Field field, int level) {
        var digits = field.levels().get(level).digits();
        if (digits == null) throw new IllegalArgumentException("level " + level + " of field " + field.name() + " holds no DECIMAL");
        return digits;
    }
    /**
     * The values of a copied DECIMAL column: each value's unscaled integer, in native byte order, read under its digits'
     * scale; a cell whose state is not VALUE reads as null.
     */
    static BigDecimal[] decimals(byte[] words, Digits digits, byte[] states) {
        int width = digits.width();
        var values = new BigDecimal[words.length / width];
        boolean little = ByteOrder.nativeOrder() == ByteOrder.LITTLE_ENDIAN;
        for (int index = 0; index < values.length; index++) {
            if (states != null && states[index] != CellState.VALUE.code()) continue;
            var bigEndian = new byte[width];
            for (int position = 0; position < width; position++) {
                int source = index * width + (little ? width - 1 - position : position);
                bigEndian[position] = words[source];
            }
            values[index] = new BigDecimal(new BigInteger(bigEndian), digits.scale());
        }
        return values;
    }
    public static final class ClockEvent extends Handle {
        private ClockEvent(long pointer) { super(pointer); }
        public ClockEventKind kind() { return read(p -> ClockEventKind.of(Native.clockEventKind(p))); }
        public String domain() { return read(Native::clockEventDomain); }
        public long generation() { return read(Native::clockEventGeneration); }
        public ClockState state() { return read(p -> ClockState.of(Native.clockEventState(p))); }
        public PacedClock paced() { return read(p -> (PacedClock) Native.clockEventPaced(p)); }
        public Tick tick() { return read(p -> (Tick) Native.clockEventTick(p)); }
        public ClockEndReason endReason() { return read(p -> ClockEndReason.of(Native.clockEventEnd(p))); }
        public RestorationFailure restorationFailure() { return read(p -> (RestorationFailure) Native.clockEventRestoration(p)); }
    }
    public static final class DomainClock extends Handle {
        private DomainClock(long pointer) { super(pointer); }
        public String domain() { return read(Native::clockDomain); }
        public long generation() { return read(Native::clockGeneration); }
        public ClockState state() { return read(p -> ClockState.of(Native.clockState(p))); }
        public PacedClock paced() { return read(p -> (PacedClock) Native.clockPaced(p)); }
        public Tick tick() { return read(p -> (Tick) Native.clockTick(p)); }
        public long logicalTimeAt(long utcNanos) { return read(p -> Native.clockLogical(p, utcNanos)); }
        public long wallNanosUntil(long utcNanos, long logicalNanos) { return read(p -> Native.clockWait(p, utcNanos, logicalNanos)); }
        public AdmissionWindow admissionWindow(long utcNanos) {
            return read(p -> { long[] range = Native.clockWindow(p, utcNanos); return range == null ? null : new AdmissionWindow(range[0], range[1]); });
        }
        public boolean admits(long utcNanos, long eventNanos) { return read(p -> Native.clockAdmits(p, utcNanos, eventNanos)); }
    }
    public static final class Suggestions extends Handle {
        private Suggestions(long pointer) { super(pointer); }
        public CompletionStatus status() { return read(p -> CompletionStatus.of(Native.suggestionsStatus(p))); }
        public String continuation() { return read(Native::suggestionsContinuation); }
        public List<Suggestion> candidates() { return read(p -> values(Native.suggestionsValues(p), Suggestion.class)); }
    }
    public static final class Producer extends Handle {
        private Producer(long pointer) { super(pointer); }
        public Schema schema() { return read(p -> new Schema(Native.producerSchema(p))); }
        public EndpointDescription description() { return read(p -> (EndpointDescription) Native.producerDescription(p)); }
        public EndpointState state() { return read(p -> EndpointState.of(Native.producerState(p))); }
        public Admission admission() { return read(p -> Admission.of(Native.producerAdmission(p))); }
        public Reopen reopen() { return read(p -> Reopen.from(Native.producerReopen(p))); }
        public List<Pending> pending() { return read(p -> values(Native.producerPending(p), Pending.class)); }
        public long submit(Batch batch, Cancel cancel) {
            try (var producer = lease(); var payload = batch.lease(); var cancellation = token(cancel)) {
                return Native.producerSubmit(producer.pointer, payload.pointer, cancellation.pointer);
            }
        }
        public long submitIpc(byte[] ipc, Cancel cancel) {
            try (var producer = lease(); var cancellation = token(cancel)) {
                return Native.producerSubmitIpc(producer.pointer, ipc, cancellation.pointer);
            }
        }
        public Submission rejoin(long id, Cancel cancel) {
            try (var producer = lease(); var cancellation = token(cancel)) {
                return new Submission(Native.producerRejoin(producer.pointer, id, cancellation.pointer));
            }
        }
        public Submission release(long id) {
            return read(p -> { long handle = Native.producerRelease(p, id); return handle == 0 ? null : new Submission(handle); });
        }
        public void end(Cancel cancel) {
            try (var producer = lease(); var cancellation = token(cancel)) { Native.producerClose(producer.pointer, cancellation.pointer); }
        }
    }
    public static final class Consumer extends Handle {
        private Consumer(long pointer) { super(pointer); }
        public Schema schema() { return read(p -> new Schema(Native.consumerSchema(p))); }
        public EndpointDescription description() { return read(p -> (EndpointDescription) Native.consumerDescription(p)); }
        public EndpointState state() { return read(p -> EndpointState.of(Native.consumerState(p))); }
        public Reopen reopen() { return read(p -> Reopen.from(Native.consumerReopen(p))); }
        public Delivery next(Cancel cancel) {
            try (var consumer = lease(); var cancellation = token(cancel)) {
                return new Delivery(Native.consumerNext(consumer.pointer, cancellation.pointer));
            }
        }
        public void end(Cancel cancel) {
            try (var consumer = lease(); var cancellation = token(cancel)) { Native.consumerClose(consumer.pointer, cancellation.pointer); }
        }
    }
    public static final class Delivery extends Handle {
        private Delivery(long pointer) { super(pointer); }
        public byte[] identity() { return read(Native::deliveryIdentity); }
        public byte[] reference() { return read(Native::deliveryReference); }
        public String sourceRelay() { return read(Native::deliverySource); }
        public byte[] branchFingerprint() { return read(Native::deliveryBranch); }
        public long members() { return read(Native::deliveryMembers); }
        public long executionNow() { return read(Native::deliveryNow); }
        public byte[] ipc() { return read(Native::deliveryIpc); }
        public ByteBuffer ipcBuffer() { return directBuffer(); }
        public Batch batch() { return read(p -> new Batch(Native.deliveryBatch(p))); }
        public Settlement ack(Cancel cancel) {
            try (var delivery = lease(); var cancellation = token(cancel)) { return Settlement.of(Native.deliveryAck(delivery.pointer, cancellation.pointer)); }
        }
        public Settlement retry(Cancel cancel) {
            try (var delivery = lease(); var cancellation = token(cancel)) { return Settlement.of(Native.deliveryRetry(delivery.pointer, cancellation.pointer)); }
        }
        public Settlement reject(String reason, Cancel cancel) {
            try (var delivery = lease(); var cancellation = token(cancel)) { return Settlement.of(Native.deliveryReject(delivery.pointer, reason, cancellation.pointer)); }
        }
    }
    public static final class Submission extends Handle {
        private Submission(long pointer) { super(pointer); }
        public SubmissionInfo info() { return read(p -> (SubmissionInfo) Native.submissionInfo(p)); }
    }
}
