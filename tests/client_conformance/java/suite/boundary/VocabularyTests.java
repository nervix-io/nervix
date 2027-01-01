package io.nervix.client;

import static org.junit.jupiter.api.Assertions.*;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** The declared Java vocabulary and records, with the host widths and value semantics. */
@Tag("boundary")
public final class VocabularyTests {
    @Test
    void everyEnumerationKeepsItsMembersAndCodes() {
        assertArrayEquals(new Nervix.InspectionRejection[] { Nervix.InspectionRejection.UNKNOWN_ENTITY, Nervix.InspectionRejection.NOT_MATERIALIZED, Nervix.InspectionRejection.INVALID_SELECTION, Nervix.InspectionRejection.INVALID_LIMIT, Nervix.InspectionRejection.STALE_CONTINUATION, Nervix.InspectionRejection.OWNER_UNAVAILABLE, Nervix.InspectionRejection.NOT_READY, Nervix.InspectionRejection.DEADLINE, Nervix.InspectionRejection.REPLY_TOO_LARGE, Nervix.InspectionRejection.UNKNOWN_TABLE, Nervix.InspectionRejection.UNKNOWN_COLUMN, Nervix.InspectionRejection.INVALID_CONDITION }, Nervix.InspectionRejection.values());
        assertEquals(1, Nervix.InspectionRejection.UNKNOWN_ENTITY.code());
        assertEquals(2, Nervix.InspectionRejection.NOT_MATERIALIZED.code());
        assertEquals(3, Nervix.InspectionRejection.INVALID_SELECTION.code());
        assertEquals(4, Nervix.InspectionRejection.INVALID_LIMIT.code());
        assertEquals(5, Nervix.InspectionRejection.STALE_CONTINUATION.code());
        assertEquals(6, Nervix.InspectionRejection.OWNER_UNAVAILABLE.code());
        assertEquals(7, Nervix.InspectionRejection.NOT_READY.code());
        assertEquals(8, Nervix.InspectionRejection.DEADLINE.code());
        assertEquals(9, Nervix.InspectionRejection.REPLY_TOO_LARGE.code());
        assertEquals(10, Nervix.InspectionRejection.UNKNOWN_TABLE.code());
        assertEquals(11, Nervix.InspectionRejection.UNKNOWN_COLUMN.code());
        assertEquals(12, Nervix.InspectionRejection.INVALID_CONDITION.code());
        assertArrayEquals(new Nervix.InspectionColumnScope[] { Nervix.InspectionColumnScope.PARTITION, Nervix.InspectionColumnScope.BRANCH, Nervix.InspectionColumnScope.STATE, Nervix.InspectionColumnScope.ORDERING_KEY, Nervix.InspectionColumnScope.CORRELATION_KEY }, Nervix.InspectionColumnScope.values());
        assertEquals(1, Nervix.InspectionColumnScope.PARTITION.code());
        assertEquals(2, Nervix.InspectionColumnScope.BRANCH.code());
        assertEquals(3, Nervix.InspectionColumnScope.STATE.code());
        assertEquals(4, Nervix.InspectionColumnScope.ORDERING_KEY.code());
        assertEquals(5, Nervix.InspectionColumnScope.CORRELATION_KEY.code());
        assertArrayEquals(new Nervix.InspectionBranchFailureReason[] {
            Nervix.InspectionBranchFailureReason.MODULE_COMPILATION,
            Nervix.InspectionBranchFailureReason.INSTANTIATION,
            Nervix.InspectionBranchFailureReason.INITIALIZATION,
            Nervix.InspectionBranchFailureReason.STATE_RESTORE,
            Nervix.InspectionBranchFailureReason.TRAP,
            Nervix.InspectionBranchFailureReason.LIMIT_EXCEEDED,
            Nervix.InspectionBranchFailureReason.INVALID_REPLY,
            Nervix.InspectionBranchFailureReason.GUEST_REFUSED,
            Nervix.InspectionBranchFailureReason.DEADLINE
        }, Nervix.InspectionBranchFailureReason.values());
        assertEquals(1, Nervix.InspectionBranchFailureReason.MODULE_COMPILATION.code());
        assertEquals(2, Nervix.InspectionBranchFailureReason.INSTANTIATION.code());
        assertEquals(3, Nervix.InspectionBranchFailureReason.INITIALIZATION.code());
        assertEquals(4, Nervix.InspectionBranchFailureReason.STATE_RESTORE.code());
        assertEquals(5, Nervix.InspectionBranchFailureReason.TRAP.code());
        assertEquals(6, Nervix.InspectionBranchFailureReason.LIMIT_EXCEEDED.code());
        assertEquals(7, Nervix.InspectionBranchFailureReason.INVALID_REPLY.code());
        assertEquals(8, Nervix.InspectionBranchFailureReason.GUEST_REFUSED.code());
        assertEquals(9, Nervix.InspectionBranchFailureReason.DEADLINE.code());
        byte[] sampleFingerprint = new byte[] { 1, 2, 3, 4 };
        var branchFailure = new Nervix.InspectionBranchFailure(
            sampleFingerprint, Nervix.InspectionBranchFailureReason.TRAP, "guest trapped");
        assertArrayEquals(sampleFingerprint, branchFailure.branchFingerprint());
        assertEquals(Nervix.InspectionBranchFailureReason.TRAP, branchFailure.reason());
        assertEquals("guest trapped", branchFailure.detail());
        assertArrayEquals(new Nervix.InspectionStage[] { Nervix.InspectionStage.LIVE, Nervix.InspectionStage.STORED }, Nervix.InspectionStage.values());
        assertEquals(1, Nervix.InspectionStage.LIVE.code());
        assertEquals(2, Nervix.InspectionStage.STORED.code());
        assertArrayEquals(new Nervix.InspectionUnitKind[] { Nervix.InspectionUnitKind.SINGLE, Nervix.InspectionUnitKind.PARTITION, Nervix.InspectionUnitKind.INSTANCE }, Nervix.InspectionUnitKind.values());
        assertEquals(1, Nervix.InspectionUnitKind.SINGLE.code());
        assertEquals(2, Nervix.InspectionUnitKind.PARTITION.code());
        assertEquals(3, Nervix.InspectionUnitKind.INSTANCE.code());
        assertArrayEquals(new Nervix.DiscardedWorkKind[] { Nervix.DiscardedWorkKind.UNDELIVERED_RECORDS, Nervix.DiscardedWorkKind.HELD_ROWS, Nervix.DiscardedWorkKind.WAITING_RECORDS, Nervix.DiscardedWorkKind.WAITING_MESSAGES, Nervix.DiscardedWorkKind.RETAINED_PAYLOADS, Nervix.DiscardedWorkKind.RELAY_MESSAGES, Nervix.DiscardedWorkKind.UNPROCESSED_MESSAGES }, Nervix.DiscardedWorkKind.values());
        assertEquals(1, Nervix.DiscardedWorkKind.UNDELIVERED_RECORDS.code());
        assertEquals(2, Nervix.DiscardedWorkKind.HELD_ROWS.code());
        assertEquals(3, Nervix.DiscardedWorkKind.WAITING_RECORDS.code());
        assertEquals(4, Nervix.DiscardedWorkKind.WAITING_MESSAGES.code());
        assertEquals(5, Nervix.DiscardedWorkKind.RETAINED_PAYLOADS.code());
        assertEquals(6, Nervix.DiscardedWorkKind.RELAY_MESSAGES.code());
        assertEquals(7, Nervix.DiscardedWorkKind.UNPROCESSED_MESSAGES.code());
        assertArrayEquals(new Nervix.StopEnding[] { Nervix.StopEnding.COMPLETED, Nervix.StopEnding.ENFORCED_BY_OPERATOR, Nervix.StopEnding.ENFORCED_BY_LICENSING }, Nervix.StopEnding.values());
        assertEquals(1, Nervix.StopEnding.COMPLETED.code());
        assertEquals(2, Nervix.StopEnding.ENFORCED_BY_OPERATOR.code());
        assertEquals(3, Nervix.StopEnding.ENFORCED_BY_LICENSING.code());
        assertArrayEquals(new Nervix.StopCutKind[] { Nervix.StopCutKind.NODE_WORK_IN_MOTION, Nervix.StopCutKind.RELAY_BATCHES_IN_MOTION, Nervix.StopCutKind.RELAY_ADMITTING, Nervix.StopCutKind.EMITTER_RECORDS_IN_MOTION, Nervix.StopCutKind.PUBLISH_ON_THE_WIRE, Nervix.StopCutKind.REORDERER_ROWS, Nervix.StopCutKind.CORRELATOR_RECORDS, Nervix.StopCutKind.REQUIRED_WAIT_MESSAGES, Nervix.StopCutKind.EMITTER_UNDELIVERED, Nervix.StopCutKind.BRANCH_LIMIT_ENTRY, Nervix.StopCutKind.RELAY_BATCHES, Nervix.StopCutKind.NODE_BATCHES, Nervix.StopCutKind.INGESTOR_PAUSE_BUFFER }, Nervix.StopCutKind.values());
        assertEquals(1, Nervix.StopCutKind.NODE_WORK_IN_MOTION.code());
        assertEquals(2, Nervix.StopCutKind.RELAY_BATCHES_IN_MOTION.code());
        assertEquals(3, Nervix.StopCutKind.RELAY_ADMITTING.code());
        assertEquals(4, Nervix.StopCutKind.EMITTER_RECORDS_IN_MOTION.code());
        assertEquals(5, Nervix.StopCutKind.PUBLISH_ON_THE_WIRE.code());
        assertEquals(6, Nervix.StopCutKind.REORDERER_ROWS.code());
        assertEquals(7, Nervix.StopCutKind.CORRELATOR_RECORDS.code());
        assertEquals(8, Nervix.StopCutKind.REQUIRED_WAIT_MESSAGES.code());
        assertEquals(9, Nervix.StopCutKind.EMITTER_UNDELIVERED.code());
        assertEquals(10, Nervix.StopCutKind.BRANCH_LIMIT_ENTRY.code());
        assertEquals(11, Nervix.StopCutKind.RELAY_BATCHES.code());
        assertEquals(12, Nervix.StopCutKind.NODE_BATCHES.code());
        assertEquals(13, Nervix.StopCutKind.INGESTOR_PAUSE_BUFFER.code());
        assertArrayEquals(new Nervix.StopCutReason[] { Nervix.StopCutReason.ENFORCEMENT, Nervix.StopCutReason.NOT_SAVED_YET, Nervix.StopCutReason.SESSION_ENDED }, Nervix.StopCutReason.values());
        assertEquals(1, Nervix.StopCutReason.ENFORCEMENT.code());
        assertEquals(2, Nervix.StopCutReason.NOT_SAVED_YET.code());
        assertEquals(3, Nervix.StopCutReason.SESSION_ENDED.code());
        assertArrayEquals(new Nervix.StateChangeOperation[] { Nervix.StateChangeOperation.DELETE, Nervix.StateChangeOperation.UPDATE }, Nervix.StateChangeOperation.values());
        assertEquals(1, Nervix.StateChangeOperation.DELETE.code());
        assertEquals(2, Nervix.StateChangeOperation.UPDATE.code());
        assertArrayEquals(new Nervix.PartitionChangeOutcome[] { Nervix.PartitionChangeOutcome.APPLIED, Nervix.PartitionChangeOutcome.CANCELLED, Nervix.PartitionChangeOutcome.FAILED }, Nervix.PartitionChangeOutcome.values());
        assertEquals(1, Nervix.PartitionChangeOutcome.APPLIED.code());
        assertEquals(2, Nervix.PartitionChangeOutcome.CANCELLED.code());
        assertEquals(3, Nervix.PartitionChangeOutcome.FAILED.code());
        assertArrayEquals(new Nervix.StateChangeCancellation[] { Nervix.StateChangeCancellation.REQUESTED, Nervix.StateChangeCancellation.LIMIT_PASSED, Nervix.StateChangeCancellation.TARGET_CHANGED }, Nervix.StateChangeCancellation.values());
        assertEquals(1, Nervix.StateChangeCancellation.REQUESTED.code());
        assertEquals(2, Nervix.StateChangeCancellation.LIMIT_PASSED.code());
        assertEquals(3, Nervix.StateChangeCancellation.TARGET_CHANGED.code());
        assertArrayEquals(new Nervix.StateChangeFailure[] {
            Nervix.StateChangeFailure.CONDITION_FAILED,
            Nervix.StateChangeFailure.ROWS_TOO_LARGE,
            Nervix.StateChangeFailure.INTERRUPTED,
            Nervix.StateChangeFailure.REFUSED,
            Nervix.StateChangeFailure.ASSIGNMENT_FAILED,
            Nervix.StateChangeFailure.GUEST_REFUSED,
            Nervix.StateChangeFailure.GUEST_TRAPPED,
            Nervix.StateChangeFailure.GUEST_LIMIT_EXCEEDED,
            Nervix.StateChangeFailure.GUEST_INVALID_REPLY,
            Nervix.StateChangeFailure.GUEST_FAILED
        }, Nervix.StateChangeFailure.values());
        assertEquals(1, Nervix.StateChangeFailure.CONDITION_FAILED.code());
        assertEquals(2, Nervix.StateChangeFailure.ROWS_TOO_LARGE.code());
        assertEquals(3, Nervix.StateChangeFailure.INTERRUPTED.code());
        assertEquals(4, Nervix.StateChangeFailure.REFUSED.code());
        assertEquals(5, Nervix.StateChangeFailure.ASSIGNMENT_FAILED.code());
        assertEquals(6, Nervix.StateChangeFailure.GUEST_REFUSED.code());
        assertEquals(7, Nervix.StateChangeFailure.GUEST_TRAPPED.code());
        assertEquals(8, Nervix.StateChangeFailure.GUEST_LIMIT_EXCEEDED.code());
        assertEquals(9, Nervix.StateChangeFailure.GUEST_INVALID_REPLY.code());
        assertEquals(10, Nervix.StateChangeFailure.GUEST_FAILED.code());
        assertArrayEquals(new Nervix.SyncLevel[] { Nervix.SyncLevel.DURABLE_TO_OWNER, Nervix.SyncLevel.DURABLE_TO_REPLICAS, Nervix.SyncLevel.DURABLE_TO_ALL_REPLICAS, Nervix.SyncLevel.IN_MEMORY_TO_REPLICAS, Nervix.SyncLevel.IN_MEMORY_TO_ALL_REPLICAS }, Nervix.SyncLevel.values());
        assertEquals(1, Nervix.SyncLevel.DURABLE_TO_OWNER.code());
        assertEquals(2, Nervix.SyncLevel.DURABLE_TO_REPLICAS.code());
        assertEquals(3, Nervix.SyncLevel.DURABLE_TO_ALL_REPLICAS.code());
        assertEquals(4, Nervix.SyncLevel.IN_MEMORY_TO_REPLICAS.code());
        assertEquals(5, Nervix.SyncLevel.IN_MEMORY_TO_ALL_REPLICAS.code());
        assertArrayEquals(new Nervix.SyncEnding[] { Nervix.SyncEnding.REACHED, Nervix.SyncEnding.CANCELLED_BY_REQUEST, Nervix.SyncEnding.CANCELLED_BY_LIMIT, Nervix.SyncEnding.CANCELLED_BY_STOP, Nervix.SyncEnding.CANCELLED_BY_LEADERSHIP_LOSS, Nervix.SyncEnding.FAILED }, Nervix.SyncEnding.values());
        assertEquals(1, Nervix.SyncEnding.REACHED.code());
        assertEquals(2, Nervix.SyncEnding.CANCELLED_BY_REQUEST.code());
        assertEquals(3, Nervix.SyncEnding.CANCELLED_BY_LIMIT.code());
        assertEquals(4, Nervix.SyncEnding.CANCELLED_BY_STOP.code());
        assertEquals(5, Nervix.SyncEnding.CANCELLED_BY_LEADERSHIP_LOSS.code());
        assertEquals(6, Nervix.SyncEnding.FAILED.code());
        assertArrayEquals(new Nervix.PartitionSyncOutcome[] { Nervix.PartitionSyncOutcome.REACHED, Nervix.PartitionSyncOutcome.CANCELLED, Nervix.PartitionSyncOutcome.FAILED }, Nervix.PartitionSyncOutcome.values());
        assertEquals(1, Nervix.PartitionSyncOutcome.REACHED.code());
        assertEquals(2, Nervix.PartitionSyncOutcome.CANCELLED.code());
        assertEquals(3, Nervix.PartitionSyncOutcome.FAILED.code());
        assertArrayEquals(new Nervix.SyncWaitKind[] { Nervix.SyncWaitKind.NO_OWNER, Nervix.SyncWaitKind.OWNER, Nervix.SyncWaitKind.SAVE, Nervix.SyncWaitKind.CAPACITY, Nervix.SyncWaitKind.SERVERS, Nervix.SyncWaitKind.REPLICAS }, Nervix.SyncWaitKind.values());
        assertEquals(1, Nervix.SyncWaitKind.NO_OWNER.code());
        assertEquals(2, Nervix.SyncWaitKind.OWNER.code());
        assertEquals(3, Nervix.SyncWaitKind.SAVE.code());
        assertEquals(4, Nervix.SyncWaitKind.CAPACITY.code());
        assertEquals(5, Nervix.SyncWaitKind.SERVERS.code());
        assertEquals(6, Nervix.SyncWaitKind.REPLICAS.code());
        assertArrayEquals(new Nervix.SyncFailure[] { Nervix.SyncFailure.OWNER_LOST, Nervix.SyncFailure.SAVE_FAILED }, Nervix.SyncFailure.values());
        assertEquals(1, Nervix.SyncFailure.OWNER_LOST.code());
        assertEquals(2, Nervix.SyncFailure.SAVE_FAILED.code());
        assertArrayEquals(new Nervix.OwnershipStateComponent[] { Nervix.OwnershipStateComponent.BRANCH_AGGREGATED, Nervix.OwnershipStateComponent.BRANCH_LIFECYCLE, Nervix.OwnershipStateComponent.DEDUPLICATOR, Nervix.OwnershipStateComponent.KAFKA_OFFSETS, Nervix.OwnershipStateComponent.MATERIALIZED_RELAY, Nervix.OwnershipStateComponent.WASM_PROCESSOR, Nervix.OwnershipStateComponent.WINDOW_PROCESSOR, Nervix.OwnershipStateComponent.INFERENCER, Nervix.OwnershipStateComponent.REORDERER_ROWS, Nervix.OwnershipStateComponent.CORRELATOR_RECORDS, Nervix.OwnershipStateComponent.REQUIRED_WAIT_MESSAGES, Nervix.OwnershipStateComponent.EMITTER_UNCOMMITTED_RECORDS, Nervix.OwnershipStateComponent.ICEBERG_STAGED_ROWS, Nervix.OwnershipStateComponent.RATE_LIMIT_ALLOWANCES }, Nervix.OwnershipStateComponent.values());
        assertEquals(1, Nervix.OwnershipStateComponent.BRANCH_AGGREGATED.code());
        assertEquals(2, Nervix.OwnershipStateComponent.BRANCH_LIFECYCLE.code());
        assertEquals(3, Nervix.OwnershipStateComponent.DEDUPLICATOR.code());
        assertEquals(4, Nervix.OwnershipStateComponent.KAFKA_OFFSETS.code());
        assertEquals(5, Nervix.OwnershipStateComponent.MATERIALIZED_RELAY.code());
        assertEquals(6, Nervix.OwnershipStateComponent.WASM_PROCESSOR.code());
        assertEquals(7, Nervix.OwnershipStateComponent.WINDOW_PROCESSOR.code());
        assertEquals(8, Nervix.OwnershipStateComponent.INFERENCER.code());
        assertEquals(9, Nervix.OwnershipStateComponent.REORDERER_ROWS.code());
        assertEquals(10, Nervix.OwnershipStateComponent.CORRELATOR_RECORDS.code());
        assertEquals(11, Nervix.OwnershipStateComponent.REQUIRED_WAIT_MESSAGES.code());
        assertEquals(12, Nervix.OwnershipStateComponent.EMITTER_UNCOMMITTED_RECORDS.code());
        assertEquals(13, Nervix.OwnershipStateComponent.ICEBERG_STAGED_ROWS.code());
        assertEquals(14, Nervix.OwnershipStateComponent.RATE_LIMIT_ALLOWANCES.code());
        assertArrayEquals(new Nervix.PlanBasis[] { Nervix.PlanBasis.REQUEST, Nervix.PlanBasis.MAXIMUM }, Nervix.PlanBasis.values());
        assertEquals(1, Nervix.PlanBasis.REQUEST.code());
        assertEquals(2, Nervix.PlanBasis.MAXIMUM.code());
        assertArrayEquals(new Nervix.MemoryRoomBound[] { Nervix.MemoryRoomBound.DATA, Nervix.MemoryRoomBound.AVAILABLE_RAM, Nervix.MemoryRoomBound.CONTROL_GROUP }, Nervix.MemoryRoomBound.values());
        assertEquals(1, Nervix.MemoryRoomBound.DATA.code());
        assertEquals(2, Nervix.MemoryRoomBound.AVAILABLE_RAM.code());
        assertEquals(3, Nervix.MemoryRoomBound.CONTROL_GROUP.code());
        assertArrayEquals(new Nervix.PhysicalMemoryClass[] { Nervix.PhysicalMemoryClass.HOST, Nervix.PhysicalMemoryClass.GPU }, Nervix.PhysicalMemoryClass.values());
        assertEquals(1, Nervix.PhysicalMemoryClass.HOST.code());
        assertEquals(2, Nervix.PhysicalMemoryClass.GPU.code());
        assertArrayEquals(new Nervix.LimitedResource[] { Nervix.LimitedResource.WINDOW_STATE, Nervix.LimitedResource.CARRIED_STATE, Nervix.LimitedResource.GUEST_MEMORY, Nervix.LimitedResource.GUEST_TABLES }, Nervix.LimitedResource.values());
        assertEquals(1, Nervix.LimitedResource.WINDOW_STATE.code());
        assertEquals(2, Nervix.LimitedResource.CARRIED_STATE.code());
        assertEquals(3, Nervix.LimitedResource.GUEST_MEMORY.code());
        assertEquals(4, Nervix.LimitedResource.GUEST_TABLES.code());
        assertArrayEquals(new Nervix.UncountedReason[] { Nervix.UncountedReason.WITHOUT_SERVER, Nervix.UncountedReason.UNANSWERED, Nervix.UncountedReason.NOT_INSTALLED }, Nervix.UncountedReason.values());
        assertEquals(1, Nervix.UncountedReason.WITHOUT_SERVER.code());
        assertEquals(2, Nervix.UncountedReason.UNANSWERED.code());
        assertEquals(3, Nervix.UncountedReason.NOT_INSTALLED.code());
        assertArrayEquals(new Nervix.CellState[] {
            Nervix.CellState.VALUE, Nervix.CellState.NULL, Nervix.CellState.REDACTED
        }, Nervix.CellState.values());
        assertEquals(1, Nervix.CellState.VALUE.code());
        assertEquals(2, Nervix.CellState.NULL.code());
        assertEquals(3, Nervix.CellState.REDACTED.code());

        assertArrayEquals(new Nervix.TlsRequirement[] {
            Nervix.TlsRequirement.PREFERRED, Nervix.TlsRequirement.REQUIRED
        }, Nervix.TlsRequirement.values());
        assertEquals(1, Nervix.TlsRequirement.PREFERRED.code());
        assertEquals(2, Nervix.TlsRequirement.REQUIRED.code());

        assertArrayEquals(new Nervix.FieldType[] {
            Nervix.FieldType.U8, Nervix.FieldType.I8, Nervix.FieldType.U16, Nervix.FieldType.I16, Nervix.FieldType.U32, Nervix.FieldType.I32, Nervix.FieldType.U64, Nervix.FieldType.I64, Nervix.FieldType.F32, Nervix.FieldType.F64, Nervix.FieldType.BOOL, Nervix.FieldType.STRING, Nervix.FieldType.BYTES, Nervix.FieldType.DATETIME, Nervix.FieldType.FIXED_LIST, Nervix.FieldType.LIST, Nervix.FieldType.DURATION, Nervix.FieldType.DECIMAL
        }, Nervix.FieldType.values());
        assertEquals(1, Nervix.FieldType.U8.code());
        assertEquals(2, Nervix.FieldType.I8.code());
        assertEquals(3, Nervix.FieldType.U16.code());
        assertEquals(4, Nervix.FieldType.I16.code());
        assertEquals(5, Nervix.FieldType.U32.code());
        assertEquals(6, Nervix.FieldType.I32.code());
        assertEquals(7, Nervix.FieldType.U64.code());
        assertEquals(8, Nervix.FieldType.I64.code());
        assertEquals(9, Nervix.FieldType.F32.code());
        assertEquals(10, Nervix.FieldType.F64.code());
        assertEquals(11, Nervix.FieldType.BOOL.code());
        assertEquals(12, Nervix.FieldType.STRING.code());
        assertEquals(13, Nervix.FieldType.BYTES.code());
        assertEquals(14, Nervix.FieldType.DATETIME.code());
        assertEquals(15, Nervix.FieldType.FIXED_LIST.code());
        assertEquals(16, Nervix.FieldType.LIST.code());
        assertEquals(17, Nervix.FieldType.DURATION.code());
        assertEquals(18, Nervix.FieldType.DECIMAL.code());

        assertArrayEquals(new Nervix.Part[] {
            Nervix.Part.ROWS, Nervix.Part.BRANCH
        }, Nervix.Part.values());
        assertEquals(1, Nervix.Part.ROWS.code());
        assertEquals(2, Nervix.Part.BRANCH.code());

        assertArrayEquals(new Nervix.Disposition[] {
            Nervix.Disposition.COMPLETED, Nervix.Disposition.FAILED, Nervix.Disposition.NOT_LEADER, Nervix.Disposition.TRANSACTION_DETACHED, Nervix.Disposition.TRANSACTION_TAKEN_OVER, Nervix.Disposition.OUTCOME_UNKNOWN, Nervix.Disposition.EXECUTION_REFERENCE_CONFLICT, Nervix.Disposition.EXECUTION_REFERENCE_EXPIRED, Nervix.Disposition.PREVIEW_STALE, Nervix.Disposition.USER_NOT_FOUND, Nervix.Disposition.PASSWORD_TOO_SHORT, Nervix.Disposition.PASSWORD_TOO_LONG, Nervix.Disposition.UNCHANGED, Nervix.Disposition.USER_ACCESS_SELF_TARGET, Nervix.Disposition.LAST_ENABLED_USER
        }, Nervix.Disposition.values());
        assertEquals(1, Nervix.Disposition.COMPLETED.code());
        assertEquals(2, Nervix.Disposition.FAILED.code());
        assertEquals(3, Nervix.Disposition.NOT_LEADER.code());
        assertEquals(4, Nervix.Disposition.TRANSACTION_DETACHED.code());
        assertEquals(5, Nervix.Disposition.TRANSACTION_TAKEN_OVER.code());
        assertEquals(6, Nervix.Disposition.OUTCOME_UNKNOWN.code());
        assertEquals(7, Nervix.Disposition.EXECUTION_REFERENCE_CONFLICT.code());
        assertEquals(8, Nervix.Disposition.EXECUTION_REFERENCE_EXPIRED.code());
        assertEquals(9, Nervix.Disposition.PREVIEW_STALE.code());
        assertEquals(10, Nervix.Disposition.USER_NOT_FOUND.code());
        assertEquals(11, Nervix.Disposition.PASSWORD_TOO_SHORT.code());
        assertEquals(12, Nervix.Disposition.PASSWORD_TOO_LONG.code());
        assertEquals(13, Nervix.Disposition.UNCHANGED.code());
        assertEquals(14, Nervix.Disposition.USER_ACCESS_SELF_TARGET.code());
        assertEquals(15, Nervix.Disposition.LAST_ENABLED_USER.code());

        assertArrayEquals(new Nervix.UserAccessStatus[] {
            Nervix.UserAccessStatus.ENABLED, Nervix.UserAccessStatus.DISABLED
        }, Nervix.UserAccessStatus.values());
        assertEquals(1, Nervix.UserAccessStatus.ENABLED.code());
        assertEquals(2, Nervix.UserAccessStatus.DISABLED.code());

        assertArrayEquals(new Nervix.UploadFailure[] {
            Nervix.UploadFailure.INVALID_STREAM, Nervix.UploadFailure.RESOURCE_NOT_DECLARED, Nervix.UploadFailure.SIZE_MISMATCH, Nervix.UploadFailure.QUOTA_EXCEEDED, Nervix.UploadFailure.INSTALLATION_FAILED, Nervix.UploadFailure.IDENTITY_CONFLICT
        }, Nervix.UploadFailure.values());
        assertEquals(1, Nervix.UploadFailure.INVALID_STREAM.code());
        assertEquals(2, Nervix.UploadFailure.RESOURCE_NOT_DECLARED.code());
        assertEquals(3, Nervix.UploadFailure.SIZE_MISMATCH.code());
        assertEquals(4, Nervix.UploadFailure.QUOTA_EXCEEDED.code());
        assertEquals(5, Nervix.UploadFailure.INSTALLATION_FAILED.code());
        assertEquals(6, Nervix.UploadFailure.IDENTITY_CONFLICT.code());

        assertArrayEquals(new Nervix.EventKind[] {
            Nervix.EventKind.ROWS, Nervix.EventKind.DELIVERY_LOST, Nervix.EventKind.ROWS_SKIPPED, Nervix.EventKind.ENDED, Nervix.EventKind.INTERRUPTED, Nervix.EventKind.CONSUMER_OVERFLOW, Nervix.EventKind.RESTORATION_FAILED
        }, Nervix.EventKind.values());
        assertEquals(1, Nervix.EventKind.ROWS.code());
        assertEquals(2, Nervix.EventKind.DELIVERY_LOST.code());
        assertEquals(3, Nervix.EventKind.ROWS_SKIPPED.code());
        assertEquals(4, Nervix.EventKind.ENDED.code());
        assertEquals(5, Nervix.EventKind.INTERRUPTED.code());
        assertEquals(6, Nervix.EventKind.CONSUMER_OVERFLOW.code());
        assertEquals(7, Nervix.EventKind.RESTORATION_FAILED.code());

        assertArrayEquals(new Nervix.ClockEventKind[] {
            Nervix.ClockEventKind.STATE, Nervix.ClockEventKind.TICK, Nervix.ClockEventKind.ENDED, Nervix.ClockEventKind.INTERRUPTED, Nervix.ClockEventKind.RESTORATION_FAILED
        }, Nervix.ClockEventKind.values());
        assertEquals(1, Nervix.ClockEventKind.STATE.code());
        assertEquals(2, Nervix.ClockEventKind.TICK.code());
        assertEquals(3, Nervix.ClockEventKind.ENDED.code());
        assertEquals(4, Nervix.ClockEventKind.INTERRUPTED.code());
        assertEquals(5, Nervix.ClockEventKind.RESTORATION_FAILED.code());

        assertArrayEquals(new Nervix.ClockState[] {
            Nervix.ClockState.STOPPED, Nervix.ClockState.UNINSTALLED, Nervix.ClockState.UNPACED, Nervix.ClockState.PACED
        }, Nervix.ClockState.values());
        assertEquals(1, Nervix.ClockState.STOPPED.code());
        assertEquals(2, Nervix.ClockState.UNINSTALLED.code());
        assertEquals(3, Nervix.ClockState.UNPACED.code());
        assertEquals(4, Nervix.ClockState.PACED.code());

        assertArrayEquals(new Nervix.EndReason[] {
            Nervix.EndReason.RELAY_REMOVED, Nervix.EndReason.RELAY_CHANGED
        }, Nervix.EndReason.values());
        assertEquals(1, Nervix.EndReason.RELAY_REMOVED.code());
        assertEquals(2, Nervix.EndReason.RELAY_CHANGED.code());

        assertArrayEquals(new Nervix.RestorationCause[] {
            Nervix.RestorationCause.IN_TRANSACTION, Nervix.RestorationCause.INVALID_STATEMENT, Nervix.RestorationCause.NAME_IN_USE, Nervix.RestorationCause.INVALID_FILTER, Nervix.RestorationCause.UNAVAILABLE, Nervix.RestorationCause.REJECTED, Nervix.RestorationCause.FAILED
        }, Nervix.RestorationCause.values());
        assertEquals(1, Nervix.RestorationCause.IN_TRANSACTION.code());
        assertEquals(2, Nervix.RestorationCause.INVALID_STATEMENT.code());
        assertEquals(3, Nervix.RestorationCause.NAME_IN_USE.code());
        assertEquals(4, Nervix.RestorationCause.INVALID_FILTER.code());
        assertEquals(5, Nervix.RestorationCause.UNAVAILABLE.code());
        assertEquals(6, Nervix.RestorationCause.REJECTED.code());
        assertEquals(7, Nervix.RestorationCause.FAILED.code());

        assertArrayEquals(new Nervix.RestorationWait[] {
            Nervix.RestorationWait.ANNOUNCEMENT, Nervix.RestorationWait.TRANSACTION_END, Nervix.RestorationWait.REQUEST_ANSWERED, Nervix.RestorationWait.RETRY
        }, Nervix.RestorationWait.values());
        assertEquals(1, Nervix.RestorationWait.ANNOUNCEMENT.code());
        assertEquals(2, Nervix.RestorationWait.TRANSACTION_END.code());
        assertEquals(3, Nervix.RestorationWait.REQUEST_ANSWERED.code());
        assertEquals(4, Nervix.RestorationWait.RETRY.code());

        assertArrayEquals(new Nervix.ClockEndReason[] {
            Nervix.ClockEndReason.DOMAIN_REMOVED
        }, Nervix.ClockEndReason.values());
        assertEquals(1, Nervix.ClockEndReason.DOMAIN_REMOVED.code());

        assertArrayEquals(new Nervix.NoticeLevel[] {
            Nervix.NoticeLevel.INFO, Nervix.NoticeLevel.WARNING, Nervix.NoticeLevel.ERROR
        }, Nervix.NoticeLevel.values());
        assertEquals(1, Nervix.NoticeLevel.INFO.code());
        assertEquals(2, Nervix.NoticeLevel.WARNING.code());
        assertEquals(3, Nervix.NoticeLevel.ERROR.code());

        assertArrayEquals(new Nervix.NoticeKind[] {
            Nervix.NoticeKind.MEMBERSHIP, Nervix.NoticeKind.LEADERSHIP, Nervix.NoticeKind.CLUSTER_PARAMETERS, Nervix.NoticeKind.RUNTIME, Nervix.NoticeKind.CONTROL_PLANE, Nervix.NoticeKind.LICENSING
        }, Nervix.NoticeKind.values());
        assertEquals(1, Nervix.NoticeKind.MEMBERSHIP.code());
        assertEquals(2, Nervix.NoticeKind.LEADERSHIP.code());
        assertEquals(3, Nervix.NoticeKind.CLUSTER_PARAMETERS.code());
        assertEquals(4, Nervix.NoticeKind.RUNTIME.code());
        assertEquals(5, Nervix.NoticeKind.CONTROL_PLANE.code());
        assertEquals(6, Nervix.NoticeKind.LICENSING.code());

        assertArrayEquals(new Nervix.EndpointState[] {
            Nervix.EndpointState.ACTIVE, Nervix.EndpointState.INTERRUPTED, Nervix.EndpointState.RESTORING, Nervix.EndpointState.REOPEN_REQUIRED, Nervix.EndpointState.CLOSED
        }, Nervix.EndpointState.values());
        assertEquals(1, Nervix.EndpointState.ACTIVE.code());
        assertEquals(2, Nervix.EndpointState.INTERRUPTED.code());
        assertEquals(3, Nervix.EndpointState.RESTORING.code());
        assertEquals(4, Nervix.EndpointState.REOPEN_REQUIRED.code());
        assertEquals(5, Nervix.EndpointState.CLOSED.code());

        assertArrayEquals(new Nervix.Admission[] {
            Nervix.Admission.OPEN, Nervix.Admission.SUSPENDED
        }, Nervix.Admission.values());
        assertEquals(1, Nervix.Admission.OPEN.code());
        assertEquals(2, Nervix.Admission.SUSPENDED.code());

        assertArrayEquals(new Nervix.WindowKind[] {
            Nervix.WindowKind.SEQUENTIAL, Nervix.WindowKind.PARALLEL
        }, Nervix.WindowKind.values());
        assertEquals(1, Nervix.WindowKind.SEQUENTIAL.code());
        assertEquals(2, Nervix.WindowKind.PARALLEL.code());

        assertArrayEquals(new Nervix.Settlement[] {
            Nervix.Settlement.CONFIRMED, Nervix.Settlement.STALE_REFERENCE, Nervix.Settlement.WRONG_CONSUMER, Nervix.Settlement.INVALID_REASON, Nervix.Settlement.CONSUMER_ENDED
        }, Nervix.Settlement.values());
        assertEquals(1, Nervix.Settlement.CONFIRMED.code());
        assertEquals(2, Nervix.Settlement.STALE_REFERENCE.code());
        assertEquals(3, Nervix.Settlement.WRONG_CONSUMER.code());
        assertEquals(4, Nervix.Settlement.INVALID_REASON.code());
        assertEquals(5, Nervix.Settlement.CONSUMER_ENDED.code());

        assertArrayEquals(new Nervix.OpenRefusal[] {
            Nervix.OpenRefusal.DOMAIN_NOT_FOUND, Nervix.OpenRefusal.DOMAIN_STOPPED, Nervix.OpenRefusal.ENDPOINT_NOT_FOUND, Nervix.OpenRefusal.NOT_CLIENT_ENDPOINT, Nervix.OpenRefusal.ENDPOINT_UNAVAILABLE, Nervix.OpenRefusal.SCHEMA_MISMATCH, Nervix.OpenRefusal.TOO_MANY_ENDPOINTS, Nervix.OpenRefusal.SESSION_CAPACITY_EXHAUSTED, Nervix.OpenRefusal.INVALID_LIMITS, Nervix.OpenRefusal.IN_TRANSACTION
        }, Nervix.OpenRefusal.values());
        assertEquals(1, Nervix.OpenRefusal.DOMAIN_NOT_FOUND.code());
        assertEquals(2, Nervix.OpenRefusal.DOMAIN_STOPPED.code());
        assertEquals(3, Nervix.OpenRefusal.ENDPOINT_NOT_FOUND.code());
        assertEquals(4, Nervix.OpenRefusal.NOT_CLIENT_ENDPOINT.code());
        assertEquals(5, Nervix.OpenRefusal.ENDPOINT_UNAVAILABLE.code());
        assertEquals(6, Nervix.OpenRefusal.SCHEMA_MISMATCH.code());
        assertEquals(7, Nervix.OpenRefusal.TOO_MANY_ENDPOINTS.code());
        assertEquals(8, Nervix.OpenRefusal.SESSION_CAPACITY_EXHAUSTED.code());
        assertEquals(9, Nervix.OpenRefusal.INVALID_LIMITS.code());
        assertEquals(10, Nervix.OpenRefusal.IN_TRANSACTION.code());

        assertArrayEquals(new Nervix.ReopenReason[] {
            Nervix.ReopenReason.DOMAIN_STOPPED, Nervix.ReopenReason.ENDPOINT_REMOVED, Nervix.ReopenReason.SCHEMA_CHANGED, Nervix.ReopenReason.CONTRACT_CHANGED, Nervix.ReopenReason.GENERATION_CHANGED, Nervix.ReopenReason.PROTOCOL_VIOLATED, Nervix.ReopenReason.REFUSED
        }, Nervix.ReopenReason.values());
        assertEquals(1, Nervix.ReopenReason.DOMAIN_STOPPED.code());
        assertEquals(2, Nervix.ReopenReason.ENDPOINT_REMOVED.code());
        assertEquals(3, Nervix.ReopenReason.SCHEMA_CHANGED.code());
        assertEquals(4, Nervix.ReopenReason.CONTRACT_CHANGED.code());
        assertEquals(5, Nervix.ReopenReason.GENERATION_CHANGED.code());
        assertEquals(6, Nervix.ReopenReason.PROTOCOL_VIOLATED.code());
        assertEquals(7, Nervix.ReopenReason.REFUSED.code());

        assertArrayEquals(new Nervix.SubmissionResult[] {
            Nervix.SubmissionResult.NOT_ADMITTED, Nervix.SubmissionResult.COMPLETED, Nervix.SubmissionResult.ROW_OUTCOMES, Nervix.SubmissionResult.OUTCOME_UNKNOWN
        }, Nervix.SubmissionResult.values());
        assertEquals(1, Nervix.SubmissionResult.NOT_ADMITTED.code());
        assertEquals(2, Nervix.SubmissionResult.COMPLETED.code());
        assertEquals(3, Nervix.SubmissionResult.ROW_OUTCOMES.code());
        assertEquals(4, Nervix.SubmissionResult.OUTCOME_UNKNOWN.code());

        assertArrayEquals(new Nervix.SubmissionRefusal[] {
            Nervix.SubmissionRefusal.INVALID_BATCH, Nervix.SubmissionRefusal.SUSPENDED, Nervix.SubmissionRefusal.BUSY, Nervix.SubmissionRefusal.DRAINING, Nervix.SubmissionRefusal.PRODUCER_ENDED, Nervix.SubmissionRefusal.CREDIT_EXCEEDED
        }, Nervix.SubmissionRefusal.values());
        assertEquals(1, Nervix.SubmissionRefusal.INVALID_BATCH.code());
        assertEquals(2, Nervix.SubmissionRefusal.SUSPENDED.code());
        assertEquals(3, Nervix.SubmissionRefusal.BUSY.code());
        assertEquals(4, Nervix.SubmissionRefusal.DRAINING.code());
        assertEquals(5, Nervix.SubmissionRefusal.PRODUCER_ENDED.code());
        assertEquals(6, Nervix.SubmissionRefusal.CREDIT_EXCEEDED.code());

        assertArrayEquals(new Nervix.BatchDefect[] {
            Nervix.BatchDefect.MALFORMED, Nervix.BatchDefect.UNEXPECTED_MESSAGE, Nervix.BatchDefect.COMPRESSED, Nervix.BatchDefect.SCHEMA_MISMATCH, Nervix.BatchDefect.NOT_ONE_BATCH, Nervix.BatchDefect.TOO_MANY_ROWS, Nervix.BatchDefect.TOO_LARGE, Nervix.BatchDefect.INVALID_DATA
        }, Nervix.BatchDefect.values());
        assertEquals(1, Nervix.BatchDefect.MALFORMED.code());
        assertEquals(2, Nervix.BatchDefect.UNEXPECTED_MESSAGE.code());
        assertEquals(3, Nervix.BatchDefect.COMPRESSED.code());
        assertEquals(4, Nervix.BatchDefect.SCHEMA_MISMATCH.code());
        assertEquals(5, Nervix.BatchDefect.NOT_ONE_BATCH.code());
        assertEquals(6, Nervix.BatchDefect.TOO_MANY_ROWS.code());
        assertEquals(7, Nervix.BatchDefect.TOO_LARGE.code());
        assertEquals(8, Nervix.BatchDefect.INVALID_DATA.code());

        assertArrayEquals(new Nervix.SubmissionRowResult[] {
            Nervix.SubmissionRowResult.ACK_TIMED_OUT, Nervix.SubmissionRowResult.REJECTED,
            Nervix.SubmissionRowResult.INTERRUPTED, Nervix.SubmissionRowResult.THROTTLED,
            Nervix.SubmissionRowResult.NOT_TAKEN
        }, Nervix.SubmissionRowResult.values());
        assertEquals(1, Nervix.SubmissionRowResult.ACK_TIMED_OUT.code());
        assertEquals(2, Nervix.SubmissionRowResult.REJECTED.code());
        assertEquals(3, Nervix.SubmissionRowResult.INTERRUPTED.code());
        assertEquals(4, Nervix.SubmissionRowResult.THROTTLED.code());
        assertEquals(5, Nervix.SubmissionRowResult.NOT_TAKEN.code());
        var row = new Nervix.SubmissionRow(7, Nervix.SubmissionRowResult.REJECTED, "row rejected", null);
        assertEquals(7, row.row());
        assertEquals(Nervix.SubmissionRowResult.REJECTED, row.result());
        assertEquals("row rejected", row.message());
        assertNull(row.retryAfterNanos());
        var throttled = new Nervix.SubmissionRow(8, Nervix.SubmissionRowResult.THROTTLED, "", 250_000_000L);
        assertEquals(Nervix.SubmissionRowResult.THROTTLED, throttled.result());
        assertEquals(Long.valueOf(250_000_000L), throttled.retryAfterNanos());
        var notTaken = new Nervix.SubmissionRow(9, Nervix.SubmissionRowResult.NOT_TAKEN, "", null);
        assertEquals(Nervix.SubmissionRowResult.NOT_TAKEN, notTaken.result());
        assertNull(notTaken.retryAfterNanos());

        assertArrayEquals(new Nervix.Uncertainty[] {
            Nervix.Uncertainty.OWNER_LOST, Nervix.Uncertainty.SESSION_LOST
        }, Nervix.Uncertainty.values());
        assertEquals(2, Nervix.Uncertainty.OWNER_LOST.code());
        assertEquals(3, Nervix.Uncertainty.SESSION_LOST.code());

        assertArrayEquals(new Nervix.CompletionStatus[] {
            Nervix.CompletionStatus.READY, Nervix.CompletionStatus.MISSING_CONTEXT, Nervix.CompletionStatus.STALE_CONTEXT, Nervix.CompletionStatus.LOOKUP_FAILED
        }, Nervix.CompletionStatus.values());
        assertEquals(1, Nervix.CompletionStatus.READY.code());
        assertEquals(2, Nervix.CompletionStatus.MISSING_CONTEXT.code());
        assertEquals(3, Nervix.CompletionStatus.STALE_CONTEXT.code());
        assertEquals(4, Nervix.CompletionStatus.LOOKUP_FAILED.code());

        assertArrayEquals(new Nervix.CompletionKind[] {
            Nervix.CompletionKind.TEXT, Nervix.CompletionKind.LOCAL_DIRECTORY_LOOKUP
        }, Nervix.CompletionKind.values());
        assertEquals(1, Nervix.CompletionKind.TEXT.code());
        assertEquals(2, Nervix.CompletionKind.LOCAL_DIRECTORY_LOOKUP.code());

        assertArrayEquals(new Nervix.FailureKind[] {
            Nervix.FailureKind.INVALID_ARGUMENT, Nervix.FailureKind.CONNECT, Nervix.FailureKind.TRANSPORT, Nervix.FailureKind.UNCERTAIN, Nervix.FailureKind.REJECTED, Nervix.FailureKind.DEADLINE, Nervix.FailureKind.CANCELLED, Nervix.FailureKind.OVERFLOW, Nervix.FailureKind.PROTOCOL, Nervix.FailureKind.TYPE, Nervix.FailureKind.CLOSED, Nervix.FailureKind.INTERRUPTED, Nervix.FailureKind.REOPEN_REQUIRED, Nervix.FailureKind.FATAL, Nervix.FailureKind.AUTHENTICATION_REVOKED
        }, Nervix.FailureKind.values());
        assertEquals(1, Nervix.FailureKind.INVALID_ARGUMENT.code());
        assertEquals(2, Nervix.FailureKind.CONNECT.code());
        assertEquals(3, Nervix.FailureKind.TRANSPORT.code());
        assertEquals(4, Nervix.FailureKind.UNCERTAIN.code());
        assertEquals(5, Nervix.FailureKind.REJECTED.code());
        assertEquals(6, Nervix.FailureKind.DEADLINE.code());
        assertEquals(7, Nervix.FailureKind.CANCELLED.code());
        assertEquals(8, Nervix.FailureKind.OVERFLOW.code());
        assertEquals(9, Nervix.FailureKind.PROTOCOL.code());
        assertEquals(10, Nervix.FailureKind.TYPE.code());
        assertEquals(11, Nervix.FailureKind.CLOSED.code());
        assertEquals(12, Nervix.FailureKind.INTERRUPTED.code());
        assertEquals(13, Nervix.FailureKind.REOPEN_REQUIRED.code());
        assertEquals(14, Nervix.FailureKind.FATAL.code());
        assertEquals(15, Nervix.FailureKind.AUTHENTICATION_REVOKED.code());
        assertEquals(Nervix.ClientException.class, Nervix.AuthenticationRevokedException.class.getSuperclass());

    }

    @Test
    void recordsExposeTheirComponentsAndUseJavaValueEquality() {
        // ANCHOR: records
        var tick = new Nervix.Tick(2, 3, 400, 500, 600);
        assertEquals(new Nervix.Tick(2, 3, 400, 500, 600), tick);
        assertEquals(2, tick.generation());
        assertEquals(3, tick.id());
        assertEquals(400, tick.logicalBoundary());
        assertEquals(500, tick.authorityUtc());
        assertEquals(600, tick.servingLogical());
        assertEquals(tick.hashCode(), new Nervix.Tick(2, 3, 400, 500, 600).hashCode());
        assertTrue(tick.toString().startsWith("Tick[generation=2"));
        // ANCHOR_END: records
        var subscription = new Nervix.Subscription("rows", -1L);
        assertEquals("rows", subscription.name());
        assertEquals("18446744073709551615", Long.toUnsignedString(subscription.generation()));
        assertEquals(subscription, new Nervix.Subscription("rows", -1L));
        var level = new Nervix.FieldLevel(Nervix.FieldType.FIXED_LIST, 2);
        assertEquals(Nervix.FieldType.FIXED_LIST, level.type());
        assertEquals(2, level.length());
        assertNull(level.digits());
        var digits = new Nervix.Digits(10, 2);
        assertEquals(10, digits.precision());
        assertEquals(2, digits.scale());
        assertEquals(16, digits.width());
        assertEquals(32, new Nervix.Digits(40, 4).width());
        var decimal = new Nervix.FieldLevel(Nervix.FieldType.DECIMAL, 0, digits);
        assertEquals(digits, decimal.digits());
        // Only a DECIMAL level names digits, and a DECIMAL level always does.
        assertThrows(IllegalArgumentException.class, () -> new Nervix.FieldLevel(Nervix.FieldType.DECIMAL, 0));
        assertThrows(IllegalArgumentException.class, () -> new Nervix.FieldLevel(Nervix.FieldType.U8, 0, digits));
        var failure = new Nervix.RestorationFailure(Nervix.RestorationCause.UNAVAILABLE, "unavailable", Nervix.RestorationWait.RETRY, 10L);
        assertEquals(Nervix.RestorationCause.UNAVAILABLE, failure.cause());
        assertEquals("unavailable", failure.message());
        assertEquals(Nervix.RestorationWait.RETRY, failure.restorationWait());
        assertEquals(10L, failure.retryAfterNanos());
        var announced = new Nervix.RestorationFailure(Nervix.RestorationCause.UNAVAILABLE, "unavailable", Nervix.RestorationWait.ANNOUNCEMENT, null);
        assertNull(announced.retryAfterNanos());
        var diagnostic = new Nervix.Diagnostic("expected a statement", new long[] {0, 1});
        assertEquals("expected a statement", diagnostic.message());
        assertArrayEquals(new long[] {0, 1}, diagnostic.span());
        var backup = new Nervix.Backup(15, new byte[] {1, 2});
        assertEquals(15, backup.bytes());
        assertArrayEquals(new byte[] {1, 2}, backup.digest());
        var restore = new Nervix.Restore(true, 2, 3, 4, false);
        assertTrue(restore.dryRun());
        assertEquals(2, restore.domains());
        assertEquals(3, restore.resourceVersions());
        assertEquals(4, restore.models());
        assertFalse(restore.failed());
        var dropped = new Nervix.DroppedEntity("REORDERER", "held", Map.of(Nervix.DiscardedWorkKind.HELD_ROWS, -1L));
        assertEquals("REORDERER", dropped.kind());
        assertEquals("held", dropped.name());
        assertEquals("18446744073709551615", Long.toUnsignedString(dropped.discarded().get(Nervix.DiscardedWorkKind.HELD_ROWS)));
        var drop = new Nervix.DropReport(List.of(dropped), List.of("node-3"));
        assertEquals(List.of(dropped), drop.entities());
        assertEquals(List.of("node-3"), drop.unreported());
        assertEquals(new Nervix.DropReport(List.of(dropped), List.of("node-3")), drop);
        var cut = new Nervix.StopCut("EMITTER", "published", Nervix.StopCutKind.PUBLISH_ON_THE_WIRE, Nervix.StopCutReason.ENFORCEMENT, 5);
        assertEquals("EMITTER", cut.entityKind());
        assertEquals("published", cut.entity());
        assertEquals(Nervix.StopCutKind.PUBLISH_ON_THE_WIRE, cut.kind());
        assertEquals(Nervix.StopCutReason.ENFORCEMENT, cut.reason());
        assertEquals(5, cut.items());
        var stopped = new Nervix.StopNode("node-1", List.of(cut));
        var missing = new Nervix.StopNode("node-2", null);
        assertEquals("node-1", stopped.node());
        assertEquals(List.of(cut), stopped.cuts());
        assertNull(missing.cuts());
        var stop = new Nervix.StopReport("tenant", Nervix.StopEnding.ENFORCED_BY_OPERATOR, "reference", List.of(stopped, missing));
        assertEquals("tenant", stop.domain());
        assertEquals(Nervix.StopEnding.ENFORCED_BY_OPERATOR, stop.ending());
        assertEquals("reference", stop.enforcingRequest());
        assertEquals(List.of(stopped, missing), stop.nodes());
        var changed = new Nervix.PartitionStateChange(
            1L, 4, 3, -1L, 2, Nervix.PartitionChangeOutcome.FAILED, null, Nervix.StateChangeFailure.CONDITION_FAILED);
        assertEquals(1L, changed.partition());
        assertEquals(4, changed.branchesExamined());
        assertEquals(3, changed.branchesChanged());
        assertEquals("18446744073709551615", Long.toUnsignedString(changed.rowsChanged()));
        assertEquals(2, changed.rowsInFlight());
        assertEquals(Nervix.PartitionChangeOutcome.FAILED, changed.outcome());
        assertNull(changed.cancellation());
        assertEquals(Nervix.StateChangeFailure.CONDITION_FAILED, changed.failure());
        var fingerprint = new byte[32];
        var failed = new Nervix.FailedBranchChange(1L, fingerprint, Nervix.StateChangeFailure.CONDITION_FAILED);
        assertEquals(1L, failed.partition());
        assertSame(fingerprint, failed.branch());
        assertEquals(Nervix.StateChangeFailure.CONDITION_FAILED, failed.failure());
        var stateChange = new Nervix.StateChangeReport(
            "DEDUPLICATOR", "seen", "keys", Nervix.StateChangeOperation.DELETE, List.of(changed), List.of(failed), 7);
        assertEquals("DEDUPLICATOR", stateChange.entityKind());
        assertEquals("seen", stateChange.entity());
        assertEquals("keys", stateChange.table());
        assertEquals(Nervix.StateChangeOperation.DELETE, stateChange.operation());
        assertEquals(List.of(changed), stateChange.partitions());
        assertEquals(List.of(failed), stateChange.failedBranches());
        assertEquals(7, stateChange.failedBranchesNotShown());
        var requested = new Nervix.PlannedMemory(-1L, false);
        assertEquals("18446744073709551615", Long.toUnsignedString(requested.bytes()));
        assertFalse(requested.atLeast());
        var most = new Nervix.PlannedMemory(4096, true);
        var node = new Nervix.NodeShortfall("DEDUPLICATOR", "first_seen", 2, most, Nervix.PlanBasis.MAXIMUM, "node-2");
        assertEquals("DEDUPLICATOR", node.entityKind());
        assertEquals("first_seen", node.entity());
        assertEquals(2, node.units());
        assertSame(most, node.planned());
        assertEquals(Nervix.PlanBasis.MAXIMUM, node.basis());
        assertEquals("node-2", node.elsewhere());
        var room = new Nervix.MemoryRoom(1024, Nervix.MemoryRoomBound.CONTROL_GROUP, "/orders/server", false);
        assertEquals(1024, room.bytes());
        assertEquals(Nervix.MemoryRoomBound.CONTROL_GROUP, room.bound());
        assertEquals("/orders/server", room.controlGroup());
        assertFalse(room.complete());
        var shortBy = new Nervix.PlannedMemory(3072, true);
        var shortfall = new Nervix.ServerShortfall("node-1", room, most, shortBy, List.of(node));
        assertEquals("node-1", shortfall.server());
        assertSame(room, shortfall.room());
        assertSame(most, shortfall.planned());
        assertSame(shortBy, shortfall.shortBy());
        assertEquals(List.of(node), shortfall.nodes());
        var awaiting = new Nervix.AwaitingMemory("INGESTOR", "orders_in", requested, Nervix.PlanBasis.REQUEST);
        assertEquals("INGESTOR", awaiting.entityKind());
        assertEquals("orders_in", awaiting.entity());
        assertSame(requested, awaiting.planned());
        assertEquals(Nervix.PlanBasis.REQUEST, awaiting.basis());
        var crowded = new Nervix.CrowdedParametrizer("by_customer", 5, 3);
        assertEquals("by_customer", crowded.parametrizer());
        assertEquals(5, crowded.partitions());
        assertEquals(3, crowded.maxBranches());
        var warnings = new Nervix.MemoryWarnings(List.of(shortfall), List.of(awaiting), List.of(crowded));
        assertEquals(List.of(shortfall), warnings.shortfalls());
        assertEquals(List.of(awaiting), warnings.awaiting());
        assertEquals(List.of(crowded), warnings.crowded());
        var measured = new Nervix.MeasuredMemory(-1L, true);
        assertEquals("18446744073709551615", Long.toUnsignedString(measured.bytes()));
        assertTrue(measured.atLeast());
        var inMemory = new Nervix.MemoryTotal(Nervix.PhysicalMemoryClass.HOST, measured);
        assertEquals(Nervix.PhysicalMemoryClass.HOST, inMemory.memoryClass());
        assertSame(measured, inMemory.held());
        var instance = new Nervix.PhysicalMemory(
            Nervix.PhysicalMemoryClass.GPU, "GPU-8f0c1f4e-6d2b-4c5a-9e3d-7b1a2c3d4e5f", 4294967295L);
        assertEquals(Nervix.PhysicalMemoryClass.GPU, instance.memoryClass());
        assertEquals("GPU-8f0c1f4e-6d2b-4c5a-9e3d-7b1a2c3d4e5f", instance.gpu());
        assertEquals(4294967295L, instance.gpuInstance());
        var onDevice = new Nervix.HeldInMemory(instance, measured);
        assertSame(instance, onDevice.memory());
        assertSame(measured, onDevice.held());
        var reading = new Nervix.ServerReading(512, 4096, room, List.of(onDevice));
        assertEquals(512, reading.heldBytes());
        assertEquals(4096, reading.dataLimitBytes());
        assertSame(room, reading.room());
        assertEquals(List.of(onDevice), reading.memories());
        var answered = new Nervix.ServerMemory("node-1", reading, null);
        assertEquals("node-1", answered.server());
        assertSame(reading, answered.reading());
        assertNull(answered.unavailable());
        var plan = new Nervix.GraphNodePlan(2048L, requested, Nervix.PlanBasis.REQUEST, most);
        assertEquals(2048L, plan.requestBytes());
        assertSame(requested, plan.planned());
        assertEquals(Nervix.PlanBasis.REQUEST, plan.basis());
        assertSame(most, plan.maximum());
        var limited = new Nervix.LimitedUse(Nervix.LimitedResource.GUEST_TABLES, 65536, 3, 4096, 2048);
        assertEquals(Nervix.LimitedResource.GUEST_TABLES, limited.resource());
        assertEquals(65536, limited.limitBytes());
        assertEquals(3, limited.copies());
        assertEquals(4096, limited.usedBytes());
        assertEquals(2048, limited.fullestBytes());
        var queue = new Nervix.ConnectorBuffer(
            "PULSAR", "TOPIC", "receive_queue", null, "a receiver queue of 1000 messages",
            "unknown", "a receiver queue of 1000 messages", "topic_partition_consumer", 2L, null,
            List.of(new Nervix.ConnectorBufferLimit(1000, "messages", "per_owner"))
        );
        assertEquals("PULSAR", queue.connector());
        assertEquals("TOPIC", queue.entity());
        assertEquals("receive_queue", queue.buffer());
        assertNull(queue.heldBytes());
        assertEquals("a receiver queue of 1000 messages", queue.boundedBy());
        assertEquals("topic_partition_consumer", queue.owner());
        assertEquals(2L, queue.ownerCount());
        assertEquals(1000L, queue.limits().getFirst().amount());
        var holdings = new Nervix.GraphNodeHoldings(instance, measured, 1024, 512, List.of(limited), List.of(queue));
        assertSame(instance, holdings.memory());
        assertSame(measured, holdings.held());
        assertEquals(1024, holdings.ownBytes());
        assertEquals(512, holdings.sharedBytes());
        assertEquals(List.of(limited), holdings.limits());
        assertEquals(List.of(queue), holdings.buffers());
        var onServer = new Nervix.GraphNodeOnServer("node-1", requested, List.of(holdings));
        assertEquals("node-1", onServer.server());
        assertSame(requested, onServer.planned());
        assertEquals(List.of(holdings), onServer.holdings());
        var graphNode = new Nervix.GraphNodeMemory("INGESTOR", "orders_in", plan, List.of(inMemory), List.of(onServer));
        assertEquals("INGESTOR", graphNode.entityKind());
        assertEquals("orders_in", graphNode.entity());
        assertSame(plan, graphNode.plan());
        assertEquals(List.of(inMemory), graphNode.totals());
        assertEquals(List.of(onServer), graphNode.servers());
        var unanswered = new Nervix.UncountedPartitions(Nervix.UncountedReason.UNANSWERED, 2, "node-3", "the node is not live");
        assertEquals(Nervix.UncountedReason.UNANSWERED, unanswered.reason());
        assertEquals(2, unanswered.partitions());
        assertEquals("node-3", unanswered.server());
        assertEquals("the node is not live", unanswered.detail());
        var liveBranches = new Nervix.LiveBranches("by_customer", 3000, 12L, List.of(unanswered));
        assertEquals("by_customer", liveBranches.parametrizer());
        assertEquals(3000, liveBranches.maxBranches());
        assertEquals(12L, liveBranches.counted());
        assertEquals(List.of(unanswered), liveBranches.uncounted());
        var memory = new Nervix.DomainMemory(
            List.of(inMemory), List.of(answered), List.of(graphNode), List.of(liveBranches), List.of(crowded));
        assertEquals(List.of(inMemory), memory.totals());
        assertEquals(List.of(answered), memory.servers());
        assertEquals(List.of(graphNode), memory.graphNodes());
        assertEquals(List.of(liveBranches), memory.branches());
        assertEquals(List.of(crowded), memory.crowded());
        var refused = new Nervix.RefusedGraphs(43, "orders", "relay 'paid' names no schema");
        assertEquals(43, refused.revision());
        assertEquals("orders", refused.domain());
        assertEquals("relay 'paid' names no schema", refused.reason());
        var underReplicated = new Nervix.UnderReplicatedUnit("orders", "DEDUPLICATOR", "ledger", Nervix.InspectionUnitKind.SINGLE, null, 0L, 1L);
        assertEquals("orders", underReplicated.domain());
        assertEquals("DEDUPLICATOR", underReplicated.entityKind());
        assertEquals("ledger", underReplicated.entity());
        assertEquals(Nervix.InspectionUnitKind.SINGLE, underReplicated.unitKind());
        assertNull(underReplicated.unitIndex());
        assertEquals(0L, underReplicated.replicas());
        assertEquals(1L, underReplicated.requestedReplicas());
        var status = new Nervix.ClusterStatus("node-3", null, refused, List.of(underReplicated), "{}");
        assertEquals("node-3", status.node());
        assertNull(status.loadedRevision());
        assertEquals(refused, status.refused());
        assertEquals(List.of(underReplicated), status.underReplicatedUnits());
        assertEquals("{}", status.json());
        var levelled = new Nervix.PartitionSync("DEDUPLICATOR", "ledger", Nervix.InspectionUnitKind.INSTANCE, -1L, "node-1", 4294967295L, 4294967295L, Nervix.PartitionSyncOutcome.REACHED, null, null);
        assertEquals("DEDUPLICATOR", levelled.entityKind());
        assertEquals("ledger", levelled.entity());
        assertEquals(Nervix.InspectionUnitKind.INSTANCE, levelled.unitKind());
        assertEquals("18446744073709551615", Long.toUnsignedString(levelled.unitIndex()));
        assertEquals("node-1", levelled.owner());
        assertEquals(4294967295L, levelled.confirmed());
        assertEquals(4294967295L, levelled.asked());
        assertEquals(Nervix.PartitionSyncOutcome.REACHED, levelled.outcome());
        assertNull(levelled.waitingFor());
        assertNull(levelled.failure());
        var saving = new Nervix.SyncWait(Nervix.SyncWaitKind.SAVE, List.of(Nervix.OwnershipStateComponent.DEDUPLICATOR), null, null);
        assertEquals(Nervix.SyncWaitKind.SAVE, saving.kind());
        assertEquals(List.of(Nervix.OwnershipStateComponent.DEDUPLICATOR), saving.states());
        assertNull(saving.assigned());
        assertNull(saving.nodes());
        assertEquals(1L, new Nervix.SyncWait(Nervix.SyncWaitKind.SERVERS, null, 1L, null).assigned());
        assertEquals(List.of("node-2"), new Nervix.SyncWait(Nervix.SyncWaitKind.REPLICAS, null, null, List.of("node-2")).nodes());
        var called = new Nervix.PartitionSync("DEDUPLICATOR", "ledger", Nervix.InspectionUnitKind.SINGLE, null, null, 0, 2, Nervix.PartitionSyncOutcome.CANCELLED, saving, null);
        assertNull(called.unitIndex());
        assertNull(called.owner());
        assertEquals(saving, called.waitingFor());
        var lost = new Nervix.PartitionSync("DEDUPLICATOR", "ledger", Nervix.InspectionUnitKind.PARTITION, 3L, "node-1", 1, 2, Nervix.PartitionSyncOutcome.FAILED, null, Nervix.SyncFailure.OWNER_LOST);
        assertEquals(Nervix.SyncFailure.OWNER_LOST, lost.failure());
        var unsaved = new Nervix.UnsavedStates("EMITTER", "receipts", List.of(Nervix.OwnershipStateComponent.EMITTER_UNCOMMITTED_RECORDS));
        assertEquals("EMITTER", unsaved.entityKind());
        assertEquals("receipts", unsaved.entity());
        assertEquals(List.of(Nervix.OwnershipStateComponent.EMITTER_UNCOMMITTED_RECORDS), unsaved.states());
        var sync = new Nervix.SyncReport("tenant", Nervix.SyncLevel.DURABLE_TO_REPLICAS, 2L, Nervix.SyncEnding.CANCELLED_BY_LIMIT, -1L, List.of(levelled, called), List.of(unsaved));
        assertEquals("tenant", sync.domain());
        assertEquals(Nervix.SyncLevel.DURABLE_TO_REPLICAS, sync.level());
        assertEquals(2L, sync.levelReplicas());
        assertEquals(Nervix.SyncEnding.CANCELLED_BY_LIMIT, sync.ending());
        assertEquals("18446744073709551615", Long.toUnsignedString(sync.cancelAfterNanos()));
        assertEquals(List.of(levelled, called), sync.partitions());
        assertEquals(List.of(unsaved), sync.unsaved());
        var mapping = new Nervix.PacedClock(1, 100, 10, 1000, 2000, 2.0);
        assertEquals(1, mapping.generation());
        assertEquals(100, mapping.periodNanos());
        assertEquals(10, mapping.skewNanos());
        assertEquals(1000, mapping.logicalOrigin());
        assertEquals(2000, mapping.utcAnchor());
        assertEquals(2.0, mapping.rate());
        var window = new Nervix.AdmissionWindow(10, 20);
        assertEquals(10, window.earliestCenter());
        assertEquals(20, window.latestCenter());
        var reopen = new Nervix.Reopen(Nervix.ReopenReason.REFUSED, Nervix.OpenRefusal.DOMAIN_STOPPED);
        assertEquals(Nervix.ReopenReason.REFUSED, reopen.reason());
        assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, reopen.refusal());
        var bytes = new Nervix.Varlen(new long[] {0, 2}, new byte[] {0, 1});
        assertArrayEquals(new long[] {0, 2}, bytes.offsets());
        assertArrayEquals(new byte[] {0, 1}, bytes.data());
        var pending = new Nervix.Pending(42, null);
        assertEquals(42, pending.id());
        assertNull(pending.outcome());
    }

    @Test
    void everyTypedFailureIsAClientExceptionWithItsClassification() {
        {
            Nervix.ClientException failure = new Nervix.InvalidArgumentException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.INVALID_ARGUMENT, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
        {
            Nervix.ClientException failure = new Nervix.ConnectException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.CONNECT, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
        {
            Nervix.ClientException failure = new Nervix.TransportException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.TRANSPORT, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
        {
            Nervix.ClientException failure = new Nervix.UncertainOutcomeException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.UNCERTAIN, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
        {
            Nervix.ClientException failure = new Nervix.RejectedException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.REJECTED, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
        {
            Nervix.ClientException failure = new Nervix.DeadlineException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.DEADLINE, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
        {
            Nervix.ClientException failure = new Nervix.CancelledException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.CANCELLED, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
        {
            Nervix.ClientException failure = new Nervix.EventOverflowException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.OVERFLOW, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
        {
            Nervix.ClientException failure = new Nervix.ProtocolException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.PROTOCOL, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
        {
            Nervix.ClientException failure = new Nervix.TypeMismatchException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.TYPE, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
        {
            Nervix.ClientException failure = new Nervix.ClosedException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.CLOSED, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
        {
            Nervix.ClientException failure = new Nervix.ConsumerInterruptedException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.INTERRUPTED, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
        {
            Nervix.ClientException failure = new Nervix.ReopenRequiredException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.REOPEN_REQUIRED, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
        {
            Nervix.ClientException failure = new Nervix.FatalException("cause", "execution", Nervix.OpenRefusal.DOMAIN_STOPPED.code());
            assertEquals(Nervix.FailureKind.FATAL, failure.kind());
            assertEquals("cause", failure.getMessage());
            assertEquals("execution", failure.executionReference());
            assertEquals(Nervix.OpenRefusal.DOMAIN_STOPPED, failure.openRefusal());
        }
    }
}
