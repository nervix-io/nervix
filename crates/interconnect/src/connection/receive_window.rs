//! The HTTP/2 receive windows a client connection advertises, and the memory that backs them.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The stream and connection windows each pool's client connections advertise, the
//!   reservation every bulk stream and every bulk connection's binding exchange holds.
//! - **Depends on.** The transport's options, the pool classes and the executor's transfer admission.
//! - **Must not know.** What a bulk response carries, or how its reader consumes it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use super::*;

/// The HTTP/2 receive credit one client connection advertises: what each of its streams, and the
/// whole connection, may receive before the reader returns any of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReceiveWindows {
    pub(super) stream: u32,
    pub(super) connection: u32,
}

impl TransportState {
    /// How many bulk streams could back their receive windows within the node's total and HTTP/2's
    /// connection window. Opening each stream still waits for its own reservation.
    ///
    pub(crate) fn bulk_transfer_streams(&self) -> usize {
        let window = self.bulk_receive_window_bytes();
        let budget = self
            .executor
            .data_limits()
            .ceiling(DataKind::Transfer)
            .assured("validated Data and the transfer extra fit a byte count");
        let by_budget = budget / window;
        let by_http2 = crate::MAX_HTTP2_WINDOW_BYTES / window;
        let streams = by_budget.min(by_http2).max(1);
        usize::try_from(streams)
            .unwrap_or(usize::MAX)
            .min(Semaphore::MAX_PERMITS)
    }

    /// The windows a client connection of `class` advertises. A bulk connection grants each of
    /// its streams the bulk receive window and its connection room for every bulk transfer slot,
    /// so a stream with a backed window can use it even when other streams stall.
    pub(super) fn receive_windows(&self, class: PoolClass) -> ReceiveWindows {
        if !class.grants_bulk_receive_window() {
            return ReceiveWindows {
                stream: self.options.initial_stream_window_bytes,
                connection: self.options.initial_connection_window_bytes,
            };
        }
        let stream = u32::try_from(self.bulk_receive_window_bytes())
            .assured("a resolved bulk receive window fits HTTP/2's 31-bit window");
        let streams = u32::try_from(self.bulk_transfer_streams())
            .assured("derived bulk transfer streams are bounded by MAX_HTTP2_WINDOW_BYTES");
        let connection = stream.checked_mul(streams).assured(
            "bulk transfer streams are bounded by MAX_HTTP2_WINDOW_BYTES divided by the window",
        );
        ReceiveWindows { stream, connection }
    }

    /// What one bulk stream's window holds, which its lease reserves before the stream opens.
    pub(super) fn bulk_receive_window_bytes(&self) -> u64 {
        self.peer_receive.bulk_window_bytes.value().as_u64()
    }
}

impl TransportState {
    /// Back the receive window a connection's binding exchange grants its peer. The exchange is the
    /// connection's first stream, so a bulk connection grants it the bulk receive window like every
    /// stream after it. The connection's setup deadline bounds the wait.
    pub(super) async fn reserve_binding_receive_window(
        &self,
        key: &ConnectionSlotKey,
    ) -> Result<Option<Reservation>, Report<TransportError>> {
        if !key.class.grants_bulk_receive_window() {
            return Ok(None);
        }
        let window = self
            .executor
            .reserve_transfer_receive(
                self.bulk_receive_window_bytes(),
                self.executor.limits().bulk_chunk_bytes.as_u64(),
            )
            .await
            .map_err(|error| {
                error.change_context(TransportError::BulkReceiveWindowRefused {
                    peer: key.node_id.clone(),
                })
            })?;
        Ok(Some(window))
    }

    /// Reserve a stream's advertised window against the node's total before sending its request.
    /// Ending the request while it waits releases its place in the admission line.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "every bulk stream request reserves its receive window before it is sent"
        )
    )]
    pub(super) async fn reserve_transfer_receive(
        &self,
        node_id: &ClusterNodeName,
        deadline: Option<crate::ExchangeDeadline>,
        working_set: u64,
    ) -> Result<Reservation, Report<TransportError>> {
        if working_set == 0 {
            return Ok(self.executor.charge_nothing(DataKind::Transfer));
        }
        nervix_primitives::select! {
            _ = self.admission_closed.cancelled() => {
                Err(Report::new(TransportError::ShuttingDown))
            }
            deadline = crate::settings::passed(deadline) => {
                Err(Report::new(TransportError::DeadlinePassed {
                    peer: node_id.clone(),
                    deadline,
                }))
            }
            reserved = self.executor.reserve_transfer_receive(
                working_set,
                self.executor.limits().bulk_chunk_bytes.as_u64(),
            ) => {
                reserved.map_err(|error| {
                    error.change_context(TransportError::BulkReceiveWindowRefused {
                        peer: node_id.clone(),
                    })
                })
            }
        }
    }
}
