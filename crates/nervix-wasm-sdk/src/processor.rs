use arrow_array::RecordBatch;
use error_stack::Result;

use crate::{
    context::{BranchContext, GuestContext, TimeoutHandle},
    envelope::InputBatch,
    error::GuestError,
    state_tables::{StateChangeOutcome, StateScanBatch, StateTableSpec},
};

/// Branch-local guest processor logic.
///
/// The host creates one instance per branch, so implementations own
/// only branch-local state and must never aggregate across branch keys.
/// Register the implementation with [`crate::export_processor!`].
pub trait Processor: Sized {
    /// Creates the branch from the host `BranchInit` configuration.
    fn create(branch: &BranchContext) -> Result<Self, GuestError>;

    /// Handles one host input envelope. Queue output envelopes with
    /// [`GuestContext::emit`]; the host collects them after this call
    /// returns.
    fn process_batch(
        &mut self,
        ctx: &mut GuestContext<'_>,
        input: InputBatch,
    ) -> Result<(), GuestError>;

    /// Handles a domain-clock timeout previously requested through
    /// [`GuestContext::request_timeout`].
    fn on_timeout(
        &mut self,
        ctx: &mut GuestContext<'_>,
        handle: TimeoutHandle,
    ) -> Result<(), GuestError> {
        let _ = (ctx, handle);
        Ok(())
    }

    /// Releases everything the processor is still holding because the host is quiescing this
    /// branch: for an entity or domain pause, an ownership move, a coordinated reset, or a
    /// shutdown.
    ///
    /// Emit every buffered output envelope through [`GuestContext::emit`]. Any input the
    /// processor keeps beyond this call stays unacknowledged until the branch resumes and never
    /// reaches a replacement, so a processor that buffers input has to emit it here rather than
    /// wait for more. State that survives the handoff belongs in [`Processor::save_state`], which
    /// the host calls next.
    ///
    /// The default is correct only for processors that never buffer between calls.
    fn flush(&mut self, ctx: &mut GuestContext<'_>) -> Result<(), GuestError> {
        let _ = ctx;
        Ok(())
    }

    /// Serializes the processor's durable computation state: what an instance recreated from it
    /// needs to continue, such as counters, aggregates, or open windows. The SDK stores the bytes
    /// in the guest snapshot and hands them back to [`Processor::restore`].
    ///
    /// Never serialize execution state. Buffered [`InputBatch`]es with their ACK sidecars and output
    /// envelopes the processor has not emitted belong to the live instance and mean nothing to one
    /// created later. Pending host-scheduled timeouts (`ctx.timeout_after`) are persisted and
    /// restored by Nervix automatically alongside the guest state bytes.
    ///
    /// Return an error when the state cannot be serialized: the host reports the failed save,
    /// refuses the inputs the callback decided, and starts the branch's next instance from the
    /// state saved last. As from every callback, [`GuestError::failed`] also latches this instance
    /// into error state. The default saves the empty state of a stateless processor.
    fn save_state(&self) -> Result<Vec<u8>, GuestError> {
        Ok(Vec::new())
    }

    /// Restores the branch from the application state [`Processor::save_state`] returned
    /// when the branch was saved last. Whenever the branch has saved state, including empty state,
    /// the instance this returns replaces the one [`Processor::create`] built for the branch. The
    /// default restores only stateless processors and rejects non-empty state instead of silently
    /// dropping it.
    ///
    /// The restored instance starts without error state. Pending host-scheduled timeouts from the
    /// saved branch state are restored automatically by Nervix with their original handles and
    /// deadlines and continue following the domain clock without waiting for another input record.
    ///
    /// Returning an error is the processor's verdict that the saved application
    /// state cannot be restored: the SDK reports it to the host as a rejected
    /// application state, with the error as the reason. Whether that state is
    /// ever discarded is the host's decision, never this method's.
    fn restore(branch: &BranchContext, state: &[u8]) -> Result<Self, GuestError> {
        if state.is_empty() {
            Self::create(branch)
        } else {
            Err(GuestError::failed("processor does not restore saved state"))
        }
    }

    /// Declares the state tables this processor exposes for inspection (and optionally changes).
    ///
    /// The declaration is fixed for a module version: the host calls `nervix_state_tables` on a
    /// freshly instantiated scratch instance before committing any statement that binds the module.
    /// The default declares no tables, leaving only the host-owned read-only `header` table.
    fn state_tables() -> Vec<StateTableSpec> {
        Vec::new()
    }

    /// Scans up to `max_rows` rows of `table`, continuing after the opaque `position` returned by
    /// an earlier scan (or starting at the beginning when `position` is `None`).
    ///
    /// The host calls this on a scratch instance restored from the branch's newest save in memory
    /// and discards the instance afterwards, never on the live instance that processes input.
    /// Return a [`StateScanBatch`] whose columns match the table's declared schema in order, with
    /// the next opaque position (or `None` when the scan reached the end). The default refuses
    /// every table name as unknown.
    fn scan_state_table(
        &self,
        table: &str,
        position: Option<&[u8]>,
        max_rows: usize,
    ) -> Result<StateScanBatch, GuestError> {
        let _ = (position, max_rows);
        Err(error_stack::Report::new(GuestError::UnknownStateTable {
            table: table.to_string(),
        }))
    }

    /// Deletes the matched rows in `rows` from the guest-declared state table `table`.
    ///
    /// The host invokes this on the live branch instance between callbacks immediately after
    /// scanning and filtering `table`, then saves the resulting state. Returning
    /// [`StateChangeOutcome::Refused`] leaves branch state untouched without latching error state.
    /// The default refuses every delete.
    fn delete_state_rows(
        &mut self,
        table: &str,
        rows: &[RecordBatch],
    ) -> Result<StateChangeOutcome, GuestError> {
        let _ = rows;
        Ok(StateChangeOutcome::Refused(format!(
            "state table '{table}' does not accept DELETE"
        )))
    }

    /// Updates the matched rows in `current_rows` to `new_rows` in the guest-declared state table
    /// `table`.
    ///
    /// Both slices carry the table's declared columns in order with matching row counts, and
    /// `new_rows` has already been validated against the declared schema. Returning
    /// [`StateChangeOutcome::Refused`] leaves branch state untouched without latching error state.
    /// The default refuses every update.
    fn update_state_rows(
        &mut self,
        table: &str,
        current_rows: &[RecordBatch],
        new_rows: &[RecordBatch],
    ) -> Result<StateChangeOutcome, GuestError> {
        let _ = (current_rows, new_rows);
        Ok(StateChangeOutcome::Refused(format!(
            "state table '{table}' does not accept UPDATE"
        )))
    }
}
