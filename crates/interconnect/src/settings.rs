//! Receiver-owned relay, bulk chunk and flow-control capacity settings.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Peer receive setting definitions and their executor-relative limits, and the
//!   HTTP/2 window bounds: the largest window, which the bulk window and the connection window
//!   derived from it must fit, and the initial window of every connection, below which a
//!   connection window bounds nothing.
//! - **Depends on.** The vocabulary's setting classes and byte quantities, and the bulk connection's
//!   stream partition.
//! - **Must not know.** Command-line parsing, or the memory budget that backs each window.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_execution::{BulkChunkBytes as ExecutionBulkChunkBytes, OperationLimits, TransferExtra};
use nervix_models::{NodeCapabilities, PeerReceiveBounds, Setting, SettingDefinition};
use thiserror::Error;
use ubyte::ByteUnit;

mod deadlines;
pub use deadlines::*;
mod liveness;
mod relay;
pub use relay::*;
mod transport;
pub use liveness::*;
pub use transport::*;

/// Why the receiver cannot enforce an advertised capacity claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum PeerReceiveSettingsError {
    #[error("{setting} must be greater than zero")]
    Empty { setting: &'static str },
    #[error("{setting} must be greater than zero and at most the executor's {maximum} bytes")]
    Operation { setting: &'static str, maximum: u64 },
    #[error("the bulk receive window cannot be advertised")]
    Window,
    #[error(
        "{transfer_setting} ({allowance}) cannot back {window_setting} ({window}), \
         {chunk_setting} ({chunk}), a {buffer}-byte storage buffer, and room for a \
         {send_setting} chunk ({send}) when Data is full",
        transfer_setting = TransferExtra::NAME,
        window_setting = BulkReceiveWindow::NAME,
        chunk_setting = BulkChunkBytes::NAME,
        send_setting = ExecutionBulkChunkBytes::NAME,
    )]
    TransferWorkingSet {
        allowance: ByteUnit,
        window: ByteUnit,
        chunk: ByteUnit,
        buffer: u64,
        send: ByteUnit,
    },
}

/// Local requests retained until startup has resolved the executor's actual operation limits.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PeerReceiveOverrides {
    pub relay_batch_bytes: Option<ByteUnit>,
    pub relay_decoded_bytes: Option<ByteUnit>,
    pub bulk_chunk_bytes: Option<ByteUnit>,
    pub bulk_window_bytes: Option<ByteUnit>,
}

impl PeerReceiveOverrides {
    /// Checks relationships that need no detected capacity, before startup performs I/O.
    pub fn validate(&self) -> Result<(), Report<PeerReceiveSettingsError>> {
        for (setting, value) in [
            (RelayBatchBytes::NAME, self.relay_batch_bytes),
            (RelayDecodedBytes::NAME, self.relay_decoded_bytes),
            (BulkChunkBytes::NAME, self.bulk_chunk_bytes),
        ] {
            if let Some(value) = value
                && value.as_u64() == 0
            {
                return Err(Report::new(PeerReceiveSettingsError::Empty { setting }));
            }
        }
        BulkReceiveWindow::resolve(self.bulk_window_bytes)
            .map_err(|error| error.change_context(PeerReceiveSettingsError::Window))?;
        Ok(())
    }

    /// Resolve omitted bounds from the final executor while preserving every explicit request.
    pub fn resolve(
        &self,
        limits: &OperationLimits,
    ) -> Result<PeerReceiveSettings, Report<PeerReceiveSettingsError>> {
        self.validate()?;
        PeerReceiveSettings::resolve(
            self.relay_batch_bytes,
            self.relay_decoded_bytes,
            self.bulk_chunk_bytes,
            self.bulk_window_bytes,
            limits,
        )
    }
}

macro_rules! operation_bound {
    ($definition:ident, $name:literal, $field:ident) => {
        pub struct $definition;
        impl SettingDefinition for $definition {
            type Class = NodeCapabilities;
            type Value = ByteUnit;
            type Context = OperationLimits;
            type Error = PeerReceiveSettingsError;
            const NAME: &'static str = $name;
            const DERIVATION: Option<&'static str> =
                Some("the executor's corresponding operation limit");
            fn default_value(limits: &OperationLimits) -> ByteUnit {
                limits.$field
            }
            fn validate(
                value: &ByteUnit,
                limits: &OperationLimits,
            ) -> Result<(), Report<Self::Error>> {
                if value.as_u64() == 0 || *value > limits.$field {
                    return Err(Report::new(PeerReceiveSettingsError::Operation {
                        setting: Self::NAME,
                        maximum: limits.$field.as_u64(),
                    }));
                }
                Ok(())
            }
        }
    };
}

operation_bound!(
    RelayBatchBytes,
    "interconnect-relay-batch-bytes",
    relay_encoded_bytes
);
operation_bound!(
    RelayDecodedBytes,
    "interconnect-relay-decoded-bytes",
    relay_decoded_bytes
);
operation_bound!(
    BulkChunkBytes,
    "interconnect-bulk-chunk-bytes",
    bulk_chunk_bytes
);

/// The receiver's declared bounds, validated independently of public client admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerReceiveSettings {
    pub relay_batch_bytes: Setting<RelayBatchBytes>,
    pub relay_decoded_bytes: Setting<RelayDecodedBytes>,
    pub bulk_chunk_bytes: Setting<BulkChunkBytes>,
    pub bulk_window_bytes: Setting<BulkReceiveWindow>,
}

impl PeerReceiveSettings {
    /// Check that an incoming copy can back its advertised window and one piece of data,
    /// with room for a send while Data is full. Product startup includes the storage buffer.
    pub fn validate_bulk_transfer_allowance(
        &self,
        allowance: ByteUnit,
        send: ByteUnit,
        buffer: u64,
    ) -> Result<(), Report<PeerReceiveSettingsError>> {
        let window = *self.bulk_window_bytes.value();
        let chunk = *self.bulk_chunk_bytes.value();
        if [window.as_u64(), chunk.as_u64(), buffer, send.as_u64()]
            .into_iter()
            .try_fold(allowance.as_u64(), u64::checked_sub)
            .is_some()
        {
            return Ok(());
        }
        Err(Report::new(PeerReceiveSettingsError::TransferWorkingSet {
            allowance,
            window,
            chunk,
            buffer,
            send,
        }))
    }

    pub fn resolve(
        relay: Option<ByteUnit>,
        decoded: Option<ByteUnit>,
        chunk: Option<ByteUnit>,
        window: Option<ByteUnit>,
        limits: &OperationLimits,
    ) -> Result<Self, Report<PeerReceiveSettingsError>> {
        Ok(Self {
            relay_batch_bytes: Setting::resolve(relay, limits)?,
            relay_decoded_bytes: Setting::resolve(decoded, limits)?,
            bulk_chunk_bytes: Setting::resolve(chunk, limits)?,
            bulk_window_bytes: BulkReceiveWindow::resolve(window)
                .map_err(|error| error.change_context(PeerReceiveSettingsError::Window))?,
        })
    }

    pub fn bounds(&self) -> PeerReceiveBounds {
        use std::num::NonZeroU64;

        use meticulous::OptionExt as _;
        PeerReceiveBounds {
            relay_batch_bytes: NonZeroU64::new(self.relay_batch_bytes.value().as_u64())
                .assured("validated positive relay bound"),
            relay_decoded_bytes: NonZeroU64::new(self.relay_decoded_bytes.value().as_u64())
                .assured("validated positive decoded bound"),
            bulk_chunk_bytes: NonZeroU64::new(self.bulk_chunk_bytes.value().as_u64())
                .assured("validated positive chunk bound"),
            bulk_window_bytes: NonZeroU64::new(self.bulk_window_bytes.value().as_u64())
                .assured("validated positive window"),
        }
    }
}

impl Default for PeerReceiveSettings {
    fn default() -> Self {
        Self::resolve(None, None, None, None, &OperationLimits::default())
            .assured("default receive settings fit their operation limits")
    }
}

/// The largest flow-control window HTTP/2 can advertise, for one stream or a whole connection.
///
/// The public gRPC listener validates its windows against the same RFC bound.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 9113 caps every flow-control window at 2^31-1 octets"
    )
)]
pub const MAX_HTTP2_WINDOW_BYTES: u64 = 2_147_483_647;

/// The flow-control window RFC 9113 gives every new HTTP/2 connection before any WINDOW_UPDATE.
///
/// A connection window only grows from it, so a smaller declared window would bound nothing. The
/// interconnect's connection receive window starts from it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 9113 section 6.9.2 starts every connection flow-control window at 65,535 \
                  octets, and the receiver can only raise it"
    )
)]
pub const HTTP2_INITIAL_CONNECTION_WINDOW_BYTES: u64 = 65_535;

/// Why a bulk receive window cannot be advertised.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum BulkReceiveWindowError {
    #[error("{name} must be greater than zero", name = BulkReceiveWindow::NAME)]
    Empty,
    #[error(
        "{name} ({window}) exceeds the {maximum}-byte window HTTP/2 can advertise for a stream",
        name = BulkReceiveWindow::NAME
    )]
    AboveHttp2Window { window: ByteUnit, maximum: u64 },
}

/// The bulk data a node accepts ahead of one reader: the HTTP/2 receive window each stream of the
/// node's bulk connections grants the peer that answers it.
///
/// Resource archives, runtime checkpoints and snapshots arrive as bulk responses. A sender moves
/// at most one window of a response per round trip, and on a loaded node every round trip waits
/// for several scheduled tasks on both sides, so a window of a few chunks paces a large response
/// by round trips rather than by bandwidth. A bulk connection's concurrent transfer streams and
/// connection receive window follow how many windows fit the node's Data and transfer extra within
/// HTTP/2's connection limit. An open stream backs its window with a transfer reservation.
pub struct BulkReceiveWindow;

impl SettingDefinition for BulkReceiveWindow {
    type Class = NodeCapabilities;
    type Value = ByteUnit;
    type Context = ();
    type Error = BulkReceiveWindowError;

    const NAME: &'static str = "interconnect-bulk-receive-window";
    const DERIVATION: Option<&'static str> = None;

    fn default_value(_: &()) -> ByteUnit {
        ByteUnit::Mebibyte(1)
    }

    fn validate(window: &ByteUnit, _: &()) -> Result<(), Report<BulkReceiveWindowError>> {
        if window.as_u64() == 0 {
            return Err(Report::new(BulkReceiveWindowError::Empty));
        }
        if window.as_u64() > MAX_HTTP2_WINDOW_BYTES {
            return Err(Report::new(BulkReceiveWindowError::AboveHttp2Window {
                window: *window,
                maximum: MAX_HTTP2_WINDOW_BYTES,
            }));
        }
        Ok(())
    }
}

impl BulkReceiveWindow {
    /// Resolve the default or a local capacity claim through the same validation boundary.
    pub fn resolve(
        value: Option<ByteUnit>,
    ) -> Result<Setting<Self>, Report<BulkReceiveWindowError>> {
        Setting::resolve(value, &())
    }
}

#[cfg(test)]
mod tests {
    use meticulous::OptionExt as _;

    use super::*;

    #[test]
    fn omitted_bounds_follow_the_final_executor_but_explicit_defaults_stay_explicit() {
        let limits = OperationLimits {
            relay_encoded_bytes: ByteUnit::Mebibyte(4),
            ..Default::default()
        };
        let derived = PeerReceiveOverrides::default()
            .resolve(&limits)
            .expect("omitted bounds fit the final limits");
        assert_eq!(
            derived.relay_batch_bytes.value().as_u64(),
            limits.relay_encoded_bytes.as_u64()
        );
        let explicit = PeerReceiveOverrides {
            relay_batch_bytes: Some(OperationLimits::default().relay_encoded_bytes),
            ..Default::default()
        };
        let refused = explicit
            .resolve(&limits)
            .expect_err("an explicit 32 MiB bound cannot fit a four MiB executor");
        assert!(matches!(
            refused.current_context(),
            PeerReceiveSettingsError::Operation { .. }
        ));
    }

    #[test]
    fn the_default_window_grants_each_bulk_stream_one_mebibyte() {
        let window = BulkReceiveWindow::resolve(None).assured("the default window is valid");
        assert_eq!(*window.value(), ByteUnit::Mebibyte(1));
    }

    #[test]
    fn a_window_must_fit_http2_for_a_stream() {
        let accepted = BulkReceiveWindow::resolve(Some(ByteUnit::Byte(MAX_HTTP2_WINDOW_BYTES)))
            .assured("the largest window HTTP/2 can advertise is valid");
        assert_eq!(accepted.value().as_u64(), MAX_HTTP2_WINDOW_BYTES);

        let above = ByteUnit::Byte(
            MAX_HTTP2_WINDOW_BYTES
                .checked_add(1)
                .assured("one byte above the largest window fits in u64"),
        );
        let error = BulkReceiveWindow::resolve(Some(above))
            .err()
            .assured("a window exceeding HTTP/2 is refused");
        assert_eq!(
            error.current_context(),
            &BulkReceiveWindowError::AboveHttp2Window {
                window: above,
                maximum: MAX_HTTP2_WINDOW_BYTES,
            }
        );

        let empty = BulkReceiveWindow::resolve(Some(ByteUnit::Byte(0)))
            .err()
            .assured("an empty window is refused");
        assert_eq!(empty.current_context(), &BulkReceiveWindowError::Empty);
    }
}
