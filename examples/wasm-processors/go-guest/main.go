//go:build tinygo

package main

import (
	"encoding/binary"
	"strconv"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow/nervix-wasm-processor-go-guest/tinyipc"
)

const (
	success             int32  = 0
	errInvalidSize      int32  = -1
	errOutOfBounds      int32  = -2
	errNotInitialized   int32  = -3
	errArrowIPC         int32  = -4
	errEnvelope         int32  = -5
	errErrorState       int32  = -6
	defaultTimeoutNanos int64  = 1_000_000_000
	flushEveryBatches   uint64 = 2
	maxGuestBufferBytes        = 4 * 1024 * 1024
	// A first value that leaves the guest unable to serialize its state.
	unserializableStateValue int32 = -400
	// A first value that asks the host for a new guest-state lifetime.
	requestStateResetValue int32 = -500
	// The processed row count, the only application state, is eight little-endian bytes.
	processedRowsStateBytes = 8
)

// nervix_load_state answers with one of these codes when the saved state itself is unusable.
const (
	errSnapshotEnvelopeRejected int32 = -7
	errApplicationStateRejected int32 = -8
)

// nervix_request_state_reset answers with this code when the guest operation in progress cannot
// carry a request, which is every operation that is not a callback.
const stateResetRefused int32 = -9

//go:wasmimport env nervix_domain_time_nanos
func hostDomainTimeNanos() int64

//go:wasmimport env nervix_timeout_after_nanos
func hostTimeoutAfterNanos(delayNanos int64) int64

//go:wasmimport env nervix_request_state_reset
func hostRequestStateReset() int32

// Nervix calls only the nervix_* exports and never calls TinyGo's _initialize reactor entry point.
// Linking to runtime.wasmEntryReactor initializes TinyGo's heapStart/heapEnd/heapptr and package
// initializers once before the first heap allocation, preventing the first allocation from landing
// at address 0 (which Go treats as a nil pointer).
//
//go:linkname wasmEntryReactor _initialize
func wasmEntryReactor()

var runtimeInitialized bool

func ensureRuntimeInitialized() {
	if !runtimeInitialized {
		runtimeInitialized = true
		wasmEntryReactor()
	}
}

var fixedBuffer [maxGuestBufferBytes]byte
var buffer []byte
var initMetadata []byte
var outputRoutes []routedOutput
var initialized bool

// processedRows counts the rows this branch has accepted. It is the guest's durable computation
// state and the only state it saves: a recreated instance numbers the rows that follow from it.
var processedRows uint64

// Everything below is execution state of this instance and is never saved. The pending batch
// carries ACK tokens that are only valid inside the instance that received them, so a quiesce flush
// releases it instead of a snapshot carrying it.
var processedBatches uint64
var pendingBatch []byte
var pendingStartRow uint64
var pendingEmit [][]byte
var globalError []byte
var unserializableBy int32

type guestSnapshot struct {
	InitMetadata     []byte
	ApplicationState []byte
}

type envelope struct {
	Kind                   string
	ArrowIPCBatch          []byte
	Acks                   ackSidecar
	GeneratedArrowIPCBatch []byte
	Outputs                []routedOutput
}

type routedOutput struct {
	OutputRelay string
	Columns     []outputColumn
	Acks        ackSidecar
}

type outputColumn struct {
	Kind        string
	ColumnIndex uint32
}

type ackSidecar struct {
	Rows          []outputRow
	Acked         []ackTokenSet
	Nacked        []nackSet
	MessageErrors []messageErrorSet
}

type outputRow struct {
	Tokens      []uint64
	SourceToken *uint64
}

type ackTokenSet struct {
	Tokens []uint64
}

type nackSet struct {
	Tokens []uint64
	Reason string
}

type messageErrorSet struct {
	Tokens []uint64
	Reason string
}

func main() {}

//export nervix_buffer_ptr
func nervixBufferPtr() int32 {
	if len(buffer) == 0 {
		return 0
	}
	return int32(uintptr(unsafe.Pointer(&buffer[0])))
}

//export nervix_global_error_ptr
func nervixGlobalErrorPtr() int32 {
	if len(globalError) == 0 {
		return 0
	}
	return int32(uintptr(unsafe.Pointer(&globalError[0])))
}

//export nervix_global_error_len
func nervixGlobalErrorLen() int32 {
	return int32(len(globalError))
}

//export nervix_clear_global_error
func nervixClearGlobalError() int32 {
	clearGlobalError()
	return success
}

//export nervix_alloc
func nervixAlloc(size int32) int32 {
	ensureRuntimeInitialized()
	if size < 0 {
		return errInvalidSize
	}
	if int(size) > len(fixedBuffer) {
		return errInvalidSize
	}
	buffer = fixedBuffer[:int(size)]
	return nervixBufferPtr()
}

//export nervix_init
func nervixInit(ptr int32, size int32) int32 {
	data, code := readBufferRange(ptr, size)
	if code != success {
		return code
	}
	routes, code := decodeBranchInitRoutes(data)
	if code != success {
		return code
	}
	initMetadata = append(initMetadata[:0], data...)
	outputRoutes = routes
	initialized = true
	return success
}

//export nervix_current_domain_time_nanos
func nervixCurrentDomainTimeNanos() int64 {
	return hostDomainTimeNanos()
}

//export nervix_process_batch
func nervixProcessBatch(ptr int32, size int32) int32 {
	if !initialized {
		return errNotInitialized
	}
	data, code := readBufferRange(ptr, size)
	if code != success {
		return code
	}
	processedBatches++
	input, code := decodeEnvelope(data)
	if code != success {
		return code
	}
	if input.Kind != "input" {
		return errEnvelope
	}
	firstValue, hasFirstValue, code := firstInt32Value(input.ArrowIPCBatch)
	if code != success {
		return code
	}
	if hasFirstValue && firstValue == -300 {
		setGlobalError("guest error state for value -300")
		return errErrorState
	}
	if hasFirstValue && firstValue == -200 {
		setGlobalError("guest global error for value -200")
		return success
	}
	if hasFirstValue && firstValue == -100 {
		if len(outputRoutes) == 0 {
			return errNotInitialized
		}
		errorOutput := outputRoutes[0]
		errorOutput.Acks = messageErrorSidecar(input, "guest message error for value -100")
		encoded, code := encodeEnvelope(envelope{
			Kind:                   "output",
			GeneratedArrowIPCBatch: make([]byte, 0),
			Outputs:                []routedOutput{errorOutput},
		})
		if code != success {
			return code
		}
		pendingEmit = pendingEmit[:0]
		pendingEmit = append(pendingEmit, encoded)
		return success
	}
	if hasFirstValue && firstValue == requestStateResetValue {
		// The row ordinal this guest counts is unusable, so it asks for the whole state lifetime
		// rather than clearing the field. The host replaces it after this callback returns: the
		// batch still buffered here and the one that asked are both left to their sources, and the
		// instance that asked runs nothing more.
		if hostRequestStateReset() == stateResetRefused {
			setGlobalError("host refused a state reset request from nervix_process_batch")
			return errErrorState
		}
		return success
	}
	if hasFirstValue && firstValue == unserializableStateValue {
		unserializableBy = unserializableStateValue
	}
	pendingEmit = pendingEmit[:0]
	if len(pendingBatch) > 0 {
		if code := flushPending(); code != success {
			return code
		}
	}
	rowCount, code := arrowIPCRowCount(input.ArrowIPCBatch)
	if code != success {
		return code
	}
	pendingStartRow = processedRows
	processedRows += rowCount
	pendingBatch = append(pendingBatch[:0], data...)
	if unserializableBy != 0 || processedBatches%flushEveryBatches == 0 {
		return flushPending()
	}
	hostTimeoutAfterNanos(defaultTimeoutNanos)
	return success
}

//export nervix_on_timeout
func nervixOnTimeout(handle int64) int32 {
	if len(pendingBatch) == 0 {
		return success
	}
	pendingEmit = pendingEmit[:0]
	return flushPending()
}

// nervix_flush releases everything the guest still buffers because the host is quiescing this
// branch. Anything not emitted here stays unacknowledged until the branch resumes and is never
// part of the guest's saved state.
//
//export nervix_flush
func nervixFlush() int32 {
	if len(pendingBatch) == 0 {
		return success
	}
	pendingEmit = pendingEmit[:0]
	return flushPending()
}

//export nervix_read_emit
func nervixReadEmit() int32 {
	if len(pendingEmit) == 0 {
		return 0
	}
	buffer = append(buffer[:0], pendingEmit[0]...)
	pendingEmit = pendingEmit[1:]
	return int32(len(buffer))
}

// nervix_dump_state saves the processed row count together with the branch configuration it
// belongs to. A guest that cannot serialize its state reports why and returns a negative code, and
// the host keeps the state it saved last.
//
//export nervix_dump_state
func nervixDumpState() int32 {
	if !initialized {
		return errNotInitialized
	}
	if unserializableBy != 0 {
		setGlobalError("guest cannot serialize its state for value " + strconv.Itoa(int(unserializableBy)))
		return errErrorState
	}
	applicationState := binary.LittleEndian.AppendUint64(nil, processedRows)
	encoded := encodeSnapshot(guestSnapshot{
		InitMetadata:     initMetadata,
		ApplicationState: applicationState,
	})
	buffer = append(buffer[:0], encoded...)
	return int32(len(buffer))
}

//export nervix_load_state
func nervixLoadState(ptr int32, size int32) int32 {
	data, code := readBufferRange(ptr, size)
	if code != success {
		return code
	}
	if !initialized {
		return errNotInitialized
	}
	return loadStateBytes(data)
}

//export nervix_reset_state
func nervixResetState() int32 {
	initMetadata = initMetadata[:0]
	outputRoutes = nil
	initialized = false
	processedRows = 0
	processedBatches = 0
	pendingBatch = pendingBatch[:0]
	pendingStartRow = 0
	pendingEmit = pendingEmit[:0]
	clearGlobalError()
	unserializableBy = 0
	return success
}

// nervix_state_tables declares the state tables this guest exposes for inspection.
// The declaration is fixed per module version and read on a scratch instance before a statement
// referencing the module commits.
//
//export nervix_state_tables
func nervixStateTables() int32 {
	ensureRuntimeInitialized()
	encoded := encodeProgressStateTablesDeclaration()
	buffer = append(buffer[:0], encoded...)
	return int32(len(buffer))
}

// nervix_scan_state_table scans rows of one declared state table on a scratch instance restored
// from the branch's newest saved state in memory.
//
//export nervix_scan_state_table
func nervixScanStateTable(ptr int32, size int32) int32 {
	if !initialized {
		return errNotInitialized
	}
	data, code := readBufferRange(ptr, size)
	if code != success {
		return code
	}
	request, ok := decodeStateScanRequest(data)
	if !ok {
		setGlobalError("invalid state scan request")
		return errEnvelope
	}
	if request.Table != "progress" {
		setGlobalError("state table '" + request.Table + "' is not declared by this processor")
		return errEnvelope
	}
	var values []uint64
	if !request.HasPosition && request.MaxRows > 0 {
		values = []uint64{processedRows}
	}
	batch := tinyipc.EncodeUint64Column("processed_rows", values)
	encoded := encodeStateScanReply(batch, nil)
	buffer = append(buffer[:0], encoded...)
	return int32(len(buffer))
}

// nervix_delete_state_rows deletes matched rows of a declared state table on the live branch
// instance between callbacks.
//
//export nervix_delete_state_rows
func nervixDeleteStateRows(ptr int32, size int32) int32 {
	if !initialized {
		return errNotInitialized
	}
	data, code := readBufferRange(ptr, size)
	if code != success {
		return code
	}
	request, ok := decodeStateDeleteRequest(data)
	if !ok {
		setGlobalError("invalid state delete request")
		return errEnvelope
	}
	if request.Table != "progress" {
		encoded := encodeStateChangeReplyRefused("state table '" + request.Table + "' does not accept DELETE")
		buffer = append(buffer[:0], encoded...)
		return int32(len(buffer))
	}
	stream, ok := tinyipc.ParseStream(request.ArrowIPCBatch)
	if !ok {
		return errArrowIPC
	}
	var changed uint64
	if stream.RowCount() > 0 {
		processedRows = 0
		changed = 1
	}
	encoded := encodeStateChangeReplyChanged(changed)
	buffer = append(buffer[:0], encoded...)
	return int32(len(buffer))
}

// nervix_update_state_rows updates matched rows of a declared state table on the live branch
// instance between callbacks.
//
//export nervix_update_state_rows
func nervixUpdateStateRows(ptr int32, size int32) int32 {
	if !initialized {
		return errNotInitialized
	}
	data, code := readBufferRange(ptr, size)
	if code != success {
		return code
	}
	request, ok := decodeStateUpdateRequest(data)
	if !ok {
		setGlobalError("invalid state update request")
		return errEnvelope
	}
	if request.Table != "progress" {
		encoded := encodeStateChangeReplyRefused("state table '" + request.Table + "' does not accept UPDATE")
		buffer = append(buffer[:0], encoded...)
		return int32(len(buffer))
	}
	newStream, ok := tinyipc.ParseStream(request.NewArrowIPCBatch)
	if !ok {
		return errArrowIPC
	}
	newValue, found := newStream.FirstUint64Value()
	var changed uint64
	if found {
		processedRows = newValue
		changed = 1
	}
	encoded := encodeStateChangeReplyChanged(changed)
	buffer = append(buffer[:0], encoded...)
	return int32(len(buffer))
}

func setGlobalError(reason string) {
	globalError = append(globalError[:0], []byte(reason)...)
}

func clearGlobalError() {
	globalError = globalError[:0]
}

func flushPending() int32 {
	if len(pendingBatch) == 0 {
		return success
	}
	input, code := decodeEnvelope(pendingBatch)
	if code != success {
		return code
	}
	filtered, code := filterEnvelopeByGlobalRow(input, pendingStartRow)
	if code != success {
		return code
	}
	if len(outputRoutes) == 0 {
		return errNotInitialized
	}
	outputs := make([]routedOutput, 0, len(outputRoutes))
	for i, route := range outputRoutes {
		output := route
		output.Acks = filtered
		if i > 0 {
			output.Acks.Acked = make([]ackTokenSet, 0)
			output.Acks.Nacked = make([]nackSet, 0)
			output.Acks.MessageErrors = make([]messageErrorSet, 0)
		}
		outputs = append(outputs, output)
	}
	encoded, code := encodeEnvelope(envelope{
		Kind:                   "output",
		GeneratedArrowIPCBatch: make([]byte, 0),
		Outputs:                outputs,
	})
	if code != success {
		return code
	}
	pendingEmit = append(pendingEmit, encoded)
	pendingBatch = pendingBatch[:0]
	return success
}

func encodeEnvelope(value envelope) ([]byte, int32) {
	return encodeFlatBufferEnvelope(value)
}

func (acks *ackSidecar) normalize() {
	if acks.Rows == nil {
		acks.Rows = make([]outputRow, 0)
	}
	if acks.Acked == nil {
		acks.Acked = make([]ackTokenSet, 0)
	}
	if acks.Nacked == nil {
		acks.Nacked = make([]nackSet, 0)
	}
	if acks.MessageErrors == nil {
		acks.MessageErrors = make([]messageErrorSet, 0)
	}
	for i := 0; i < len(acks.Rows); i++ {
		if acks.Rows[i].Tokens == nil {
			acks.Rows[i].Tokens = make([]uint64, 0)
		}
	}
	for i := 0; i < len(acks.Acked); i++ {
		if acks.Acked[i].Tokens == nil {
			acks.Acked[i].Tokens = make([]uint64, 0)
		}
	}
	for i := 0; i < len(acks.Nacked); i++ {
		if acks.Nacked[i].Tokens == nil {
			acks.Nacked[i].Tokens = make([]uint64, 0)
		}
	}
	for i := 0; i < len(acks.MessageErrors); i++ {
		if acks.MessageErrors[i].Tokens == nil {
			acks.MessageErrors[i].Tokens = make([]uint64, 0)
		}
	}
}

func decodeEnvelope(data []byte) (envelope, int32) {
	return decodeFlatBufferEnvelope(data)
}

func readBufferRange(ptr int32, size int32) ([]byte, int32) {
	if ptr < 0 || size < 0 {
		return nil, errInvalidSize
	}
	base := nervixBufferPtr()
	if base == 0 && size == 0 {
		return nil, success
	}
	start := int(ptr - base)
	if start < 0 {
		return nil, errOutOfBounds
	}
	end := start + int(size)
	if end < start || end > len(buffer) {
		return nil, errOutOfBounds
	}
	return buffer[start:end], success
}

// loadStateBytes restores the processed row count from a snapshot of this instance's branch
// configuration. The instance keeps the configuration nervix_init gave it; a snapshot taken under
// another one is rejected rather than restored into it.
func loadStateBytes(data []byte) int32 {
	snapshot, ok := decodeSnapshot(data)
	if !ok {
		setGlobalError("saved state is not a guest snapshot envelope")
		return errSnapshotEnvelopeRejected
	}
	sameBranch, ok := sameBranchConfiguration(snapshot.InitMetadata, initMetadata)
	if !ok {
		setGlobalError("saved snapshot carries init metadata this guest cannot decode")
		return errSnapshotEnvelopeRejected
	}
	if !sameBranch {
		setGlobalError("saved snapshot was taken under a different branch configuration")
		return errSnapshotEnvelopeRejected
	}
	if len(snapshot.ApplicationState) != processedRowsStateBytes {
		setGlobalError("saved row ordinal must be exactly 8 bytes")
		return errApplicationStateRejected
	}
	processedRows = binary.LittleEndian.Uint64(snapshot.ApplicationState)
	return success
}

func arrowIPCRowCount(data []byte) (uint64, int32) {
	stream, ok := tinyipc.ParseStream(data)
	if !ok {
		return 0, errArrowIPC
	}
	return stream.RowCount(), success
}

func filterEnvelopeByGlobalRow(input envelope, startRow uint64) (ackSidecar, int32) {
	if input.Kind != "input" {
		return ackSidecar{}, errEnvelope
	}
	stream, ok := tinyipc.ParseStream(input.ArrowIPCBatch)
	if !ok {
		return ackSidecar{}, errArrowIPC
	}
	outputAcks := ackSidecar{
		Rows:          make([]outputRow, 0, len(input.Acks.Rows)),
		Acked:         append([]ackTokenSet(nil), input.Acks.Acked...),
		Nacked:        append([]nackSet(nil), input.Acks.Nacked...),
		MessageErrors: append([]messageErrorSet(nil), input.Acks.MessageErrors...),
	}
	nextRow := startRow
	inputRow := 0
	for batchIndex := 0; batchIndex < len(stream.Batches); batchIndex++ {
		inputBatch := stream.Batches[batchIndex]
		for row := 0; row < len(inputBatch.Rows); row++ {
			if inputRow >= len(input.Acks.Rows) {
				return ackSidecar{}, errEnvelope
			}
			nextRow++
			if nextRow%2 == 0 && inputBatch.Rows[row].Valid {
				outputAcks.Rows = append(outputAcks.Rows, input.Acks.Rows[inputRow])
			} else {
				outputAcks.Acked = append(outputAcks.Acked, ackTokenSet{
					Tokens: append([]uint64(nil), input.Acks.Rows[inputRow].Tokens...),
				})
			}
			inputRow++
		}
	}
	return outputAcks, success
}

func firstInt32Value(data []byte) (int32, bool, int32) {
	stream, ok := tinyipc.ParseStream(data)
	if !ok {
		return 0, false, errArrowIPC
	}
	value, found := stream.FirstInt32Value()
	return value, found, success
}

func messageErrorSidecar(input envelope, reason string) ackSidecar {
	tokens := []uint64(nil)
	if len(input.Acks.Rows) > 0 {
		tokens = append(tokens, input.Acks.Rows[0].Tokens...)
	}
	return ackSidecar{
		Rows:          make([]outputRow, 0),
		Acked:         append([]ackTokenSet(nil), input.Acks.Acked...),
		Nacked:        append([]nackSet(nil), input.Acks.Nacked...),
		MessageErrors: []messageErrorSet{{Tokens: tokens, Reason: reason}},
	}
}
