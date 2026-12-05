//! The form a broker connector publishes under, from the publication its emitter declares.
//!
//! Layer: data plane.
//! - **Owns.** The one conversion of a declared window and timeout to a connector's confirmation.
//! - **Depends on.** The decided broker publication and the connector contract.
//! - **Must not know.** Any one connector, its driver or its configuration, placement, buffering or
//!   retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::num::NonZeroUsize;

use arch_into::ArchInto as _;
use meticulous::OptionExt as _;
use nervix_connector::{AckConfirmation, BrokerPublishingMode};
use nervix_models::AckWindow;

use super::super::{BrokerPublication, PublicationConfirmation};

impl BrokerPublication {
    /// The mode its connector publishes under. `ACK SEQUENTIAL` keeps one record outstanding, as
    /// `ACK PARALLEL MAX 1` does.
    pub(super) fn connector_mode(self) -> BrokerPublishingMode {
        match self {
            Self::NoAck => BrokerPublishingMode::NoAck,
            Self::Ack(confirmation) => {
                BrokerPublishingMode::Ack(confirmation.connector_confirmation())
            }
        }
    }
}

impl PublicationConfirmation {
    pub(super) fn connector_confirmation(self) -> AckConfirmation {
        let max_in_flight = match self.window {
            AckWindow::Sequential => NonZeroUsize::MIN,
            AckWindow::Parallel { max } => NonZeroUsize::new(max.get().arch_into()).assured(
                "the configured non-zero ACK window fits the supported target pointer width",
            ),
        };
        AckConfirmation {
            max_in_flight,
            timeout: self.timeout,
        }
    }
}
