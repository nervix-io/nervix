//! What a broker emitter's statement declares of the plan its connector opens with, generated and
//! read back.
//!
//! Layer: test harness.
//!
//! - **Owns.** The generated declaration every broker emitter's property shares, its plan as an
//!   execution holds it, and the declaration a connector's publishing mode was decided from.
//! - **Depends on.** Generated statements, the emitter decision and the contract's publishing mode.
//! - **Must not know.** Any one connector's plan, connectors at work, brokers, tasks, or how a
//!   client's mounts are resolved.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{convert::Infallible, num::NonZeroU64, time::Duration};

use nervix_arbitrary::Arbitrary;
use nervix_connector::{AckConfirmation, BrokerPublishingMode, ResolvedClientConfig};
use nervix_models::{
    AckWindow, ClientConfigEntry, CreateEmitter, EmitterRetryPolicy, Model, RetryPolicy,
};

use super::super::*;

/// The bytes one case reads its statement from.
pub(super) const CASE_BYTES: usize = 1024;

/// What a statement declares of the plan its connector opens with. A window of one record is what
/// `ACK SEQUENTIAL` and `ACK PARALLEL MAX 1` both declare, so it is held as the first.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Declared<Topic> {
    pub(super) config: Vec<ClientConfigEntry>,
    pub(super) topic: Topic,
    pub(super) partition_from_branch: bool,
    /// Absent for `NO ACK`.
    pub(super) acknowledgement: Option<Acknowledgement>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Acknowledgement {
    window: AckWindow,
    timeout: Duration,
}

impl Acknowledgement {
    /// The acknowledgement a connector that publishes in `mode` was declared with.
    pub(super) fn read_back(mode: BrokerPublishingMode) -> Option<Self> {
        match mode {
            BrokerPublishingMode::NoAck => None,
            BrokerPublishingMode::Ack(AckConfirmation {
                max_in_flight,
                timeout,
            }) => {
                let records: u64 = max_in_flight.get().arch_into();
                let max = NonZeroU64::new(records).assured("a window holds at least one record");
                Some(Self {
                    window: canonical(AckWindow::Parallel { max }),
                    timeout,
                })
            }
        }
    }
}

fn canonical(window: AckWindow) -> AckWindow {
    match window {
        AckWindow::Parallel {
            max: NonZeroU64::MIN,
        } => AckWindow::Sequential,
        window => window,
    }
}

/// What a case declares and its property compares. It is read before the rest of the statement,
/// which takes the bytes an ordinary run has few of.
pub(super) struct BrokerCase {
    pub(super) acknowledged: bool,
    pub(super) window: AckWindow,
    /// How the statement writes `timeout`.
    pub(super) ack_timeout: String,
    timeout: Duration,
    pub(super) config: Vec<ClientConfigEntry>,
}

impl BrokerCase {
    pub(super) fn read(arbitrary: &mut Arbitrary<'_>) -> Self {
        let acknowledged = arbitrary.entropy().flag();
        let window = arbitrary.ack_window();
        let (ack_timeout, timeout) = written_duration(arbitrary);
        let config = arbitrary.config_entries();
        Self {
            acknowledged,
            window,
            ack_timeout,
            timeout,
            config,
        }
    }

    pub(super) fn retry_policy() -> EmitterRetryPolicy {
        EmitterRetryPolicy {
            pacing: RetryPolicy {
                backoff: "1ms".to_owned(),
                max_backoff: "1s".to_owned(),
            },
            give_up_after: None,
            lost_in_flight: None,
        }
    }

    pub(super) fn confirmation(&self) -> PublicationConfirmation {
        PublicationConfirmation {
            window: self.window,
            timeout: self.timeout,
        }
    }

    pub(super) fn publication(&self) -> BrokerPublication {
        if self.acknowledged {
            BrokerPublication::Ack(self.confirmation())
        } else {
            BrokerPublication::NoAck
        }
    }

    /// What a statement of this case declares, over `topic`.
    pub(super) fn declares<Topic>(
        &self,
        topic: Topic,
        partition_from_branch: bool,
    ) -> Declared<Topic> {
        Declared {
            config: self.config.clone(),
            topic,
            partition_from_branch,
            acknowledgement: self.acknowledged.then(|| Acknowledgement {
                window: canonical(self.window),
                timeout: self.timeout,
            }),
        }
    }
}

/// A duration as a statement writes it, and the time it stands for.
fn written_duration(arbitrary: &mut Arbitrary<'_>) -> (String, Duration) {
    let count = arbitrary.entropy().boundary_biased(1..=u64::from(u32::MAX));
    let (unit, length) = arbitrary.entropy().pick([
        ("ms", Duration::from_millis(1)),
        ("s", Duration::from_secs(1)),
        ("m", Duration::from_secs(60)),
        ("h", Duration::from_secs(3600)),
    ]);
    let count = u32::try_from(count).assured("the range above ends at u32::MAX");
    let time = length
        .checked_mul(count)
        .assured("u32::MAX hours fit a duration");
    (format!("{count}{unit}"), time)
}

/// The plan `emitter` executes over `client`, its entries resolved as they are written.
pub(super) fn planned(emitter: &CreateEmitter, client: &Model) -> EmitterConnectorPlan {
    EmitterStartPlan::decide(
        emitter,
        EmitterClientModels {
            client: Some(client),
            catalog_client: None,
        },
    )
    .assured("a statement with usable durations over its own client is planned")
    .resolve_clients(|client| {
        Ok::<_, Infallible>(ResolvedClientConfig {
            entries: client.config.entries.clone(),
            mounts: None,
        })
    })
    .assured("the resolution above cannot fail")
    .connector
}
