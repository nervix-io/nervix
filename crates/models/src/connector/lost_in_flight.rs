//! What an emitter does with the messages of a transfer whose connection broke partway, and where
//! an entity's transfers can break that way.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The `ON LOST IN FLIGHT` action a statement writes, the declaration of whether an
//!   entity's transfers of several messages can break after part of one was written, in which
//!   publishing modes and over which client transports, and the refusals a statement meets where
//!   the clause is missing or does not apply.
//! - **Depends on.** The emitter entity and publishing mode kinds.
//! - **Must not know.** The grammar, the registry, a connector's driver or how the host settles
//!   the messages of a broken transfer.
//!
//! A transfer carries several messages and gets no answer for each of them, such as the frames a
//! Syslog collector streams over one connection. When its connection breaks after part of it was
//! written, nobody knows what the destination kept: one that processes as it reads has probably
//! kept most of it, one that buffers the whole transfer first probably kept none. Only the user
//! knows which, so the statement says what happens to those messages, and nothing else decides it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{EmitterEntityKind, EmitterPublishingModeKind};

/// What an emitter does with the messages of a transfer it had at least partly written when the
/// transfer broke: its connection closed, or the answer that settles it did not come within the
/// entity's deadline. The messages of the transfer not written yet are sent as usual whatever the
/// action, and a message the destination answered for keeps that answer.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum LostInFlightAction {
    /// Keep them unresolved and send them again under the emitter's `RETRY POLICY`, with `GIVE UP
    /// AFTER` applying as to any unresolved message: a destination that kept one receives it
    /// twice.
    Resend,
    /// Settle them as delivered and confirm them upstream: Nervix never sends them again, and one
    /// the destination did not keep is lost.
    AssumeDelivered,
    /// Settle each as a message error of class `unavailable` and operation `publish` saying its
    /// outcome is unknown, for the emitter's error arms and its origin to handle.
    Fail,
}

impl LostInFlightAction {
    /// Every action, in the order Plexus documents them.
    pub const ALL: [Self; 3] = [Self::Resend, Self::AssumeDelivered, Self::Fail];

    /// The action as a statement writes it after `ON LOST IN FLIGHT`.
    pub const fn keywords(self) -> &'static str {
        match self {
            Self::Resend => "RESEND",
            Self::AssumeDelivered => "ASSUME DELIVERED",
            Self::Fail => "FAIL",
        }
    }

    /// The action as metric labels and inspection name it.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Resend => "resend",
            Self::AssumeDelivered => "assume_delivered",
            Self::Fail => "fail",
        }
    }

    /// The position of the action in [`Self::ALL`].
    pub const fn index(self) -> usize {
        match self {
            Self::Resend => 0,
            Self::AssumeDelivered => 1,
            Self::Fail => 2,
        }
    }
}

/// What one transfer of an entity carries, which a transfer that broke partway may or may not have
/// delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransferUnit {
    /// The frames of the current batch written on a connection that then broke, a partly written
    /// frame included. The destination answers none of them.
    StreamedFrames,
    /// The records one Core NATS write handed to its client before the connection was replaced
    /// ahead of its flush, or before the write ran out of its configured deadline.
    CoreNatsWriteRecords,
    /// The rows of one ClickHouse insert whose upload began before its connection or reply was lost.
    ClickHouseInsertRows,
    /// Documents the HTTP upload took before the reply was lost or stopped naming its items.
    ElasticsearchBulkDocuments,
    /// The messages written before the broker's round-trip answer, including a partly written
    /// message whose disposition remains unknown.
    RoundTripMessages,
}

impl TransferUnit {
    /// How the documentation and the capability matrix describe the unit.
    pub const fn description(self) -> &'static str {
        match self {
            Self::StreamedFrames => {
                "the frames of the current batch written on the broken connection, a partly \
                 written frame included"
            }
            Self::CoreNatsWriteRecords => {
                "the records one Core NATS write handed to its client before its connection \
                 changed or its timeout_ms expired, with no completed flush"
            }
            Self::ClickHouseInsertRows => {
                "the rows of one insert whose upload began before its connection broke or its \
                 timeout_ms expired without an answer"
            }
            Self::ElasticsearchBulkDocuments => {
                "Elasticsearch documents the HTTP client took for upload and the bulk reply did \
                 not settle"
            }
            Self::RoundTripMessages => {
                "the messages of one write whose channel was lost or whose round-trip answer \
                 missed its deadline, including a partly written message"
            }
        }
    }
}

/// The client transports over which an entity's transfers can break partway.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LostInFlightTransports {
    /// Every transport its client offers.
    Any,
    /// Only the transports its client selects by writing one of `choices` for its `CONFIG` key
    /// `key`. Every other choice of that key sends transfers that cannot break partway.
    Choice {
        key: &'static str,
        choices: &'static [&'static str],
    },
}

/// Where an entity's transfers of several messages can break after part of one was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartialTransfers {
    /// What one transfer carries.
    pub unit: TransferUnit,
    /// The publishing modes in which a transfer can break partway.
    pub modes: &'static [EmitterPublishingModeKind],
    /// The client transports over which it can.
    pub transports: LostInFlightTransports,
}

/// Whether an entity's emitters say what happens to the messages of a transfer that broke partway.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LostInFlightDeclaration {
    /// Its statements take no `ON LOST IN FLIGHT`.
    Refused,
    /// A transfer of several messages can break partway where these say, and a statement there
    /// writes the clause.
    Partial(PartialTransfers),
}

impl LostInFlightDeclaration {
    /// Whether a statement of the entity in the publishing mode `mode` may write the clause, which
    /// the grammar offers and accepts only there.
    pub fn offered_in(self, mode: EmitterPublishingModeKind) -> bool {
        match self {
            Self::Refused => false,
            Self::Partial(partial) => partial.modes.contains(&mode),
        }
    }

    /// Whether `mode` requires an action for every client transport the entity can use.
    pub fn requires_in_every_transport(self, mode: EmitterPublishingModeKind) -> bool {
        match self {
            Self::Partial(PartialTransfers {
                modes,
                transports: LostInFlightTransports::Any,
                ..
            }) => modes.contains(&mode),
            _ => false,
        }
    }

    /// Whether some publishing mode of the entity takes the clause, so that an alteration may set
    /// it.
    pub fn offered(self) -> bool {
        match self {
            Self::Refused => false,
            Self::Partial(partial) => !partial.modes.is_empty(),
        }
    }

    /// The refusal of a clause a statement of `entity` writes in the publishing mode `mode`, where
    /// the declaration offers none.
    pub fn refusal(
        self,
        entity: EmitterEntityKind,
        mode: EmitterPublishingModeKind,
    ) -> Option<LostInFlightRefusal> {
        match self {
            Self::Refused => Some(LostInFlightRefusal::Undeclared { entity }),
            Self::Partial(partial) => {
                if partial.modes.contains(&mode) {
                    None
                } else {
                    Some(LostInFlightRefusal::Mode { entity, mode })
                }
            }
        }
    }

    /// The refusal of `SET ON LOST IN FLIGHT` on an emitter of `entity`, whose statements never
    /// take the clause.
    pub fn alteration_refusal(self, entity: EmitterEntityKind) -> Option<LostInFlightRefusal> {
        if self.offered() {
            None
        } else {
            Some(LostInFlightRefusal::Undeclared { entity })
        }
    }

    /// Checks the clause a statement of `entity` in the publishing mode `mode` writes, `written`,
    /// against where the entity's transfers can break partway. `chosen` reads the value its
    /// client writes for a `CONFIG` key, and answers nothing for a key it does not write as a
    /// literal value.
    ///
    /// The clause is required where a transfer can break partway and refused elsewhere. A client
    /// whose transport key still holds a template is not judged here: the value it renders to is
    /// held to the key's choices before the change commits.
    pub fn check(
        self,
        entity: EmitterEntityKind,
        mode: EmitterPublishingModeKind,
        written: Option<LostInFlightAction>,
        chosen: &dyn Fn(&str) -> Option<String>,
    ) -> Result<(), LostInFlightRefusal> {
        let partial = match self {
            Self::Refused => {
                return match written {
                    Some(_) => Err(LostInFlightRefusal::Undeclared { entity }),
                    None => Ok(()),
                };
            }
            Self::Partial(partial) => partial,
        };
        if !partial.modes.contains(&mode) {
            return match written {
                Some(_) => Err(LostInFlightRefusal::Mode { entity, mode }),
                None => Ok(()),
            };
        }
        let (key, choices) = match partial.transports {
            LostInFlightTransports::Any => {
                return match written {
                    Some(_) => Ok(()),
                    None => Err(LostInFlightRefusal::Missing { entity, mode }),
                };
            }
            LostInFlightTransports::Choice { key, choices } => (key, choices),
        };
        let Some(value) = chosen(key) else {
            return Ok(());
        };
        let breaks_partway = choices.contains(&value.as_str());
        match (breaks_partway, written) {
            (true, Some(_)) | (false, None) => Ok(()),
            (true, None) => Err(LostInFlightRefusal::MissingOver { key, value }),
            (false, Some(_)) => Err(LostInFlightRefusal::RefusedOver { key, value }),
        }
    }
}

/// An `ON LOST IN FLIGHT` clause written where it does not apply, or missing where it is required.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "checking an ON LOST IN FLIGHT clause against its entity's declaration is a pure \
                  refusal"
    )
)]
pub enum LostInFlightRefusal {
    #[error("{entity} emitters take no ON LOST IN FLIGHT")]
    Undeclared { entity: EmitterEntityKind },
    #[error("{entity} emitters in MODE {} take no ON LOST IN FLIGHT", .mode.label())]
    Mode {
        entity: EmitterEntityKind,
        mode: EmitterPublishingModeKind,
    },
    #[error(
        "{entity} emitters in MODE {} send transfers that can break after part of one was \
         written, so they must write ON LOST IN FLIGHT RESEND, ASSUME DELIVERED or FAIL",
        .mode.label()
    )]
    Missing {
        entity: EmitterEntityKind,
        mode: EmitterPublishingModeKind,
    },
    #[error(
        "a write over {key} '{value}' can break after part of it was written, so the emitter must \
         write ON LOST IN FLIGHT RESEND, ASSUME DELIVERED or FAIL"
    )]
    MissingOver { key: &'static str, value: String },
    #[error(
        "a write over {key} '{value}' cannot break after part of it was written, so the emitter \
         takes no ON LOST IN FLIGHT"
    )]
    RefusedOver { key: &'static str, value: String },
}

#[cfg(test)]
#[path = "lost_in_flight_tests.rs"]
mod tests;
