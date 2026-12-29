//! The allowances an ingestor's body declares with `RATE LIMIT`, and which entities and delivery
//! modes can honor `PAUSE` or `SKIP`.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The `RATE LIMIT` clause as a body writes it (including its required `PAUSE` or
//!   `SKIP` behavior), the ordered clauses of one body, the declaration of which behaviors each
//!   delivery mode accepts, and the typed refusal a statement meets where a clause or behavior is
//!   not available.
//! - **Depends on.** The structured expression Model, the ingestor entity and delivery kinds, and
//!   the shared duration and byte-size text rules.
//! - **Must not know.** The allowance engine, its clock, or how a host pauses or skips a message.
//!
//! A clause keeps its counts and its period as written, so `16MiB` reads back as `16MiB`; what
//! they count is read through [`RateQuantity::units`] and [`RateLimit::period`], which the registry
//! checks and the plan converts once.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{fmt, num::NonZeroU64, time::Duration};

use error_stack::{Report, ResultExt as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, EnumIter};

use crate::{Expression, IngestDeliveryKind, IngestorEntityKind, parse_duration_text};

/// A count as a `RATE LIMIT` clause writes its rate or its burst: a positive whole number such as
/// `100`, or a byte size such as `16MiB`, which counts its bytes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
#[serde(transparent)]
pub struct RateQuantity(String);

/// Why the text of a `RATE LIMIT` count is not one.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "reading a written count is a pure refusal of the text"
    )
)]
pub enum RateQuantityError {
    #[error("`{text}` is not a whole number or a byte size")]
    Unreadable { text: String },
    #[error("a RATE LIMIT count must be greater than 0")]
    Zero,
}

/// Why the byte-size parser reads no quantity from a count's text. The parser's refusal is
/// displayable but no standard error, so it stays a report frame beneath
/// [`RateQuantityError::Unreadable`] instead of only its printed description.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct RateQuantityCause(ubyte::Error);

impl RateQuantity {
    /// The quantity `text` writes, which counts at least one unit.
    pub fn parse(text: &str) -> error_stack::Result<Self, RateQuantityError> {
        let quantity = Self(text.to_owned());
        quantity.units()?;
        Ok(quantity)
    }

    /// The quantity as it is written.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// How many units the quantity counts: the number, or the bytes a byte size names.
    pub fn units(&self) -> error_stack::Result<NonZeroU64, RateQuantityError> {
        let units = match self.0.parse::<ubyte::ByteUnit>() {
            Ok(units) => units.as_u64(),
            Err(cause) => {
                let refusal = RateQuantityError::Unreadable {
                    text: self.0.clone(),
                };
                return Err(Report::new(RateQuantityCause(cause)).change_context(refusal));
            }
        };
        NonZeroU64::new(units).ok_or_else(|| Report::new(RateQuantityError::Zero))
    }
}

/// What a `RATE LIMIT` clause does with a message that exceeds its allowance.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
    EnumIter,
)]
pub enum RateLimitBehavior {
    /// Leave the message at the source and continue later once the allowance refills.
    #[strum(serialize = "PAUSE")]
    Pause,
    /// Consume the message as a `THROTTLED` error and continue with the next message.
    #[strum(serialize = "SKIP")]
    Skip,
}

impl RateLimitBehavior {
    /// The keyword this behavior writes at the end of a `RATE LIMIT` clause.
    pub const fn keyword(self) -> &'static str {
        match self {
            Self::Pause => "PAUSE",
            Self::Skip => "SKIP",
        }
    }

    /// The lowercase key used in form controls and tests.
    pub const fn form_key(self) -> &'static str {
        match self {
            Self::Pause => "pause",
            Self::Skip => "skip",
        }
    }
}

impl fmt::Display for RateLimitBehavior {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.keyword())
    }
}

/// One `RATE LIMIT <count> [OF <measure>] PER <period> BURST <burst> PAUSE | SKIP` clause: an
/// allowance that holds at most `burst` units and refills at `count` units every `period`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RateLimit {
    pub count: RateQuantity,
    /// What one payload costs in this allowance. Without one, every payload costs one unit.
    pub measure: Option<Expression>,
    /// The period the count refills over, as written.
    pub period: String,
    pub burst: RateQuantity,
    /// What happens to a message that exceeds this clause's allowance.
    pub behavior: RateLimitBehavior,
}

/// Why the period of a `RATE LIMIT` clause is not one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "reading a written period is a pure refusal of the text"
    )
)]
pub enum RatePeriodError {
    #[error("a RATE LIMIT period must be a duration")]
    Unreadable,
    #[error("a RATE LIMIT period must be longer than 0")]
    Zero,
}

impl RateLimit {
    /// The period the count refills over, which is longer than zero.
    pub fn period(&self) -> error_stack::Result<Duration, RatePeriodError> {
        let period =
            parse_duration_text(&self.period).change_context(RatePeriodError::Unreadable)?;
        if period.is_zero() {
            return Err(Report::new(RatePeriodError::Zero));
        }
        Ok(period)
    }

    /// Whether every payload costs one unit of this allowance, so that the allowance alone bounds
    /// how many payloads a read may take.
    pub fn counts_payloads(&self) -> bool {
        self.measure.is_none()
    }
}

/// The `RATE LIMIT` clauses of one ingestor body, in the order it writes them. A payload is
/// admitted once every one of them can pay for it; the first clause that cannot pay decides with
/// its own behavior.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(transparent)]
pub struct RateLimits(Vec<RateLimit>);

/// The clauses of a body that writes none.
pub(crate) static NO_RATE_LIMITS: RateLimits = RateLimits::NONE;

impl RateLimits {
    /// The clauses of `input`, which reads the pair `Source`, for an alteration that replaces or
    /// drops them. Whether the delivery mode of the complete result accepts each clause's behavior
    /// is checked once every operation applied.
    pub(crate) fn altered<Source>(
        input: &mut crate::IngestorInput,
    ) -> error_stack::Result<&mut Self, crate::AlterIngestorError>
    where
        Source: crate::connector::AlteredIngestorEntity,
    {
        Source::rate_limits_of_mut(input).ok_or_else(|| {
            Report::new(crate::AlterIngestorError::RateLimitUnsupported { kind: Source::KIND })
        })
    }

    /// A body that writes no `RATE LIMIT`.
    pub const NONE: Self = Self(Vec::new());

    /// The clauses in the order written.
    pub fn clauses(&self) -> &[RateLimit] {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether at least one clause skips excess messages as `THROTTLED` errors.
    pub fn has_skip(&self) -> bool {
        self.0
            .iter()
            .any(|clause| clause.behavior == RateLimitBehavior::Skip)
    }

    /// Whether at least one clause pauses excess messages at the source.
    pub fn has_pause(&self) -> bool {
        self.0
            .iter()
            .any(|clause| clause.behavior == RateLimitBehavior::Pause)
    }
}

impl From<Vec<RateLimit>> for RateLimits {
    fn from(clauses: Vec<RateLimit>) -> Self {
        Self(clauses)
    }
}

/// Why an ingestor entity (in a given delivery mode) cannot honor `PAUSE` on a `RATE LIMIT`
/// clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RateLimitPauseRefusal {
    /// `RABBITMQ QUEUE` in `NO ACK`: the broker deletes each delivery as it sends it.
    BrokerDeletesNoAck,
    /// `MQTT TOPIC`, `ZEROMQ PULL`, `SYSLOG LISTENER`: read messages cannot be returned.
    ReadCannotReturn,
    /// `NATS SUBJECT`, `REDIS PUBSUB`, `WEBSOCKETS CONNECTION`: push transports keep no backlog.
    ServerPushesWithoutKeeping,
}

impl RateLimitPauseRefusal {
    /// The plain-language reason shown in parser, registry, console, and capability diagnostics.
    pub const fn reason(self) -> &'static str {
        match self {
            Self::BrokerDeletesNoAck => {
                "In NO ACK the broker deletes a delivery when it sends it, so it cannot take one \
                 back"
            }
            Self::ReadCannotReturn => "A message that was read cannot go back to its sender",
            Self::ServerPushesWithoutKeeping => "The server pushes every message and keeps none",
        }
    }
}

/// Refuses a payload fact that describes a whole batch rather than a single row when written as a
/// `RATE LIMIT` measure on `entity`, returning the plain-language reason shown in parser and
/// registry diagnostics.
pub fn rate_limit_batch_measure_refusal(
    entity: IngestorEntityKind,
    field: &str,
) -> Option<&'static str> {
    if entity != IngestorEntityKind::Client(crate::ClientIngestorEntity::Producer) {
        return None;
    }
    match field {
        "rows" => Some(
            "payload.rows describes a batch, not a single row, so it cannot be used as a RATE \
             LIMIT measure on CLIENT PRODUCER",
        ),
        "bytes" => Some(
            "payload.bytes describes a batch, not a single row, so it cannot be used as a RATE \
             LIMIT measure on CLIENT PRODUCER",
        ),
        _ => None,
    }
}

impl fmt::Display for RateLimitPauseRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.reason())
    }
}

/// Both `PAUSE` and `SKIP`, in declared completion order.
const PAUSE_AND_SKIP: &[RateLimitBehavior] = &[RateLimitBehavior::Pause, RateLimitBehavior::Skip];
/// `SKIP` only.
const SKIP_ONLY: &[RateLimitBehavior] = &[RateLimitBehavior::Skip];

/// How a `PAUSE`-capable ingestor entity leaves excess messages at its transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitReturn {
    /// Transitional pre-read budgeting for entities whose transport return operation has not
    /// landed yet; removed by Rate Limit Behavior 09.
    BudgetedRead,
    /// The entity returns unconsumed positions to its transport when a `PAUSE` clause stops a
    /// batch, and `guarantee` states what the transport has done when the operation answers.
    Return { guarantee: &'static str },
}

/// Which `RATE LIMIT` behaviors an entity's delivery modes accept, and why any omitted behavior is
/// refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitDeclaration {
    /// Every declared delivery mode takes both `PAUSE` and `SKIP`.
    PauseAndSkip { returns: RateLimitReturn },
    /// `pause_modes` take both `PAUSE` and `SKIP`; every other declared delivery mode takes `SKIP`
    /// only and refuses `PAUSE` with `pause_refusal`.
    PauseIn {
        pause_modes: &'static [IngestDeliveryKind],
        pause_refusal: RateLimitPauseRefusal,
        returns: RateLimitReturn,
    },
    /// Every declared delivery mode takes `SKIP` only and refuses `PAUSE` with `pause_refusal`.
    SkipOnly {
        pause_refusal: RateLimitPauseRefusal,
    },
    /// The transport or its peers push every message, but this entity has no rate-limit intake yet.
    Unheld,
    /// It reads on its `EVERY` cadence, which already decides how often it reads.
    Paced,
}

impl RateLimitDeclaration {
    /// The behaviors a declared delivery mode accepts on a `RATE LIMIT` clause.
    pub fn allowed_behaviors(self, delivery: IngestDeliveryKind) -> &'static [RateLimitBehavior] {
        match self {
            Self::PauseAndSkip { .. } => PAUSE_AND_SKIP,
            Self::PauseIn { pause_modes, .. } if pause_modes.contains(&delivery) => PAUSE_AND_SKIP,
            Self::PauseIn { .. } | Self::SkipOnly { .. } => SKIP_ONLY,
            Self::Unheld | Self::Paced => &[],
        }
    }

    /// The behaviors at least one declared delivery mode of this entity accepts, used by `ALTER …
    /// SET RATE LIMIT` where the delivery mode is only resolved against the stored ingestor.
    pub fn allowed_behaviors_in_any_mode(self) -> &'static [RateLimitBehavior] {
        match self {
            Self::PauseAndSkip { .. } | Self::PauseIn { .. } => PAUSE_AND_SKIP,
            Self::SkipOnly { .. } => SKIP_ONLY,
            Self::Unheld | Self::Paced => &[],
        }
    }

    /// Whether `delivery` accepts `behavior`.
    pub fn allows_behavior(
        self,
        delivery: IngestDeliveryKind,
        behavior: RateLimitBehavior,
    ) -> bool {
        self.allowed_behaviors(delivery).contains(&behavior)
    }

    /// Whether `delivery` accepts any `RATE LIMIT` clause.
    pub fn accepts_in_mode(self, delivery: IngestDeliveryKind) -> bool {
        !self.allowed_behaviors(delivery).is_empty()
    }

    /// Whether some delivery mode accepts `RATE LIMIT` in creation and alteration.
    pub fn accepts_in_some_mode(self) -> bool {
        !self.allowed_behaviors_in_any_mode().is_empty()
    }

    /// The return guarantee declared for `delivery`, when this entity returns read messages on
    /// `PAUSE` in that delivery mode.
    pub fn return_guarantee(self, delivery: IngestDeliveryKind) -> Option<&'static str> {
        if !self.allows_behavior(delivery, RateLimitBehavior::Pause) {
            return None;
        }
        self.return_guarantee_in_some_mode()
    }

    /// Whether this entity returns read messages to its transport unconsumed on `PAUSE` in
    /// `delivery`, rather than sizing reads before taking messages from the transport.
    pub fn supports_return(self, delivery: IngestDeliveryKind) -> bool {
        self.return_guarantee(delivery).is_some()
    }

    /// The return guarantee declared for this entity's `PAUSE`-capable delivery modes, if the
    /// entity declares a transport return operation.
    pub const fn return_guarantee_in_some_mode(self) -> Option<&'static str> {
        match self {
            Self::PauseAndSkip {
                returns: RateLimitReturn::Return { guarantee },
            }
            | Self::PauseIn {
                returns: RateLimitReturn::Return { guarantee },
                ..
            } => Some(guarantee),
            Self::PauseAndSkip {
                returns: RateLimitReturn::BudgetedRead,
            }
            | Self::PauseIn {
                returns: RateLimitReturn::BudgetedRead,
                ..
            }
            | Self::SkipOnly { .. }
            | Self::Unheld
            | Self::Paced => None,
        }
    }

    /// Whether this entity declares a transport return operation for its `PAUSE`-capable modes.
    pub const fn supports_return_in_some_mode(self) -> bool {
        self.return_guarantee_in_some_mode().is_some()
    }

    /// The entity's refusal of `PAUSE`, when some or all delivery modes refuse `PAUSE`.
    pub const fn pause_refusal(self) -> Option<RateLimitPauseRefusal> {
        match self {
            Self::PauseIn { pause_refusal, .. } | Self::SkipOnly { pause_refusal } => {
                Some(pause_refusal)
            }
            Self::PauseAndSkip { .. } | Self::Unheld | Self::Paced => None,
        }
    }

    /// The refusal of any `RATE LIMIT` clause where the entity and mode take none.
    pub fn refusal(
        self,
        entity: IngestorEntityKind,
        delivery: IngestDeliveryKind,
    ) -> Option<RateLimitRefusal> {
        match self {
            Self::Paced => Some(RateLimitRefusal::Paced { entity }),
            Self::Unheld => Some(RateLimitRefusal::Unheld { entity, delivery }),
            Self::PauseAndSkip { .. } | Self::PauseIn { .. } | Self::SkipOnly { .. } => None,
        }
    }

    /// The refusal of one `RATE LIMIT` clause in `delivery`, checking entity support, `PAUSE`
    /// eligibility in that delivery mode, and whether the entity declares a return operation for
    /// measured `PAUSE`.
    pub fn behavior_refusal(
        self,
        entity: IngestorEntityKind,
        delivery: IngestDeliveryKind,
        behavior: RateLimitBehavior,
        measured: bool,
    ) -> Option<RateLimitRefusal> {
        if let Some(refusal) = self.refusal(entity, delivery) {
            return Some(refusal);
        }
        if behavior == RateLimitBehavior::Pause {
            match self {
                Self::PauseAndSkip { .. } => {}
                Self::PauseIn {
                    pause_modes,
                    pause_refusal,
                    ..
                } => {
                    if !pause_modes.contains(&delivery) {
                        return Some(RateLimitRefusal::PauseUnsupported {
                            entity,
                            delivery,
                            reason: pause_refusal,
                        });
                    }
                }
                Self::SkipOnly { pause_refusal } => {
                    return Some(RateLimitRefusal::PauseUnsupported {
                        entity,
                        delivery,
                        reason: pause_refusal,
                    });
                }
                Self::Unheld | Self::Paced => {}
            }
            if measured && !self.supports_return(delivery) {
                return Some(RateLimitRefusal::MeasuredPauseUnsupported { entity });
            }
        }
        None
    }

    /// The refusal of one `RATE LIMIT` clause in `ALTER … SET RATE LIMIT`, where the ingestor's
    /// delivery mode is not known at parse time.
    pub fn alter_behavior_refusal(
        self,
        entity: IngestorEntityKind,
        behavior: RateLimitBehavior,
        measured: bool,
    ) -> Option<RateLimitRefusal> {
        match self {
            Self::Paced => return Some(RateLimitRefusal::Paced { entity }),
            Self::Unheld => return None,
            Self::PauseAndSkip { .. } | Self::PauseIn { .. } | Self::SkipOnly { .. } => {}
        }
        if behavior == RateLimitBehavior::Pause {
            if let Self::SkipOnly { pause_refusal } = self {
                return Some(RateLimitRefusal::PauseUnsupportedForEntity {
                    entity,
                    reason: pause_refusal,
                });
            }
            if measured && !self.supports_return_in_some_mode() {
                return Some(RateLimitRefusal::MeasuredPauseUnsupported { entity });
            }
        }
        None
    }
}

/// A `RATE LIMIT` written where its ingestor cannot honor it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "checking a RATE LIMIT against its entity's declaration is a pure refusal"
    )
)]
pub enum RateLimitRefusal {
    #[error(
        "{entity} ingestors in MODE {} cannot hold their source back, so they take no RATE LIMIT",
        .delivery.phrase()
    )]
    Unheld {
        entity: IngestorEntityKind,
        delivery: IngestDeliveryKind,
    },
    #[error("{entity} ingestors read on their EVERY cadence, so they take no RATE LIMIT")]
    Paced { entity: IngestorEntityKind },
    #[error(
        "{entity} ingestors in MODE {} do not support RATE LIMIT PAUSE: {reason}",
        .delivery.phrase()
    )]
    PauseUnsupported {
        entity: IngestorEntityKind,
        delivery: IngestDeliveryKind,
        reason: RateLimitPauseRefusal,
    },
    #[error("{entity} ingestors do not support RATE LIMIT PAUSE: {reason}")]
    PauseUnsupportedForEntity {
        entity: IngestorEntityKind,
        reason: RateLimitPauseRefusal,
    },
    #[error(
        "{entity} ingestors cannot return a read message yet, so a measured RATE LIMIT clause \
         cannot use PAUSE"
    )]
    MeasuredPauseUnsupported { entity: IngestorEntityKind },
}

#[cfg(test)]
#[path = "rate_limit_tests.rs"]
mod tests;
