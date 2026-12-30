//! The relay Model and how it changes.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The relay Model with its capacity, parametrization and materialized state, its
//!   `ALTER` operations and their typed failures.
//! - **Depends on.** Relay, schema and parametrizer names.
//! - **Must not know.** How a relay is validated, scheduled, buffered or read.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::num::NonZeroUsize;

use error_stack::Report;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, EnumIter};
use thiserror::Error;

use crate::{ParametrizerName, RelayName, SchemaName};

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CreateRelay {
    pub labels: crate::EntityLabels,
    /// `MEMORY REQUEST <bytes>`, absent where the statement writes none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_request: Option<crate::MemoryRequest>,
    pub name: RelayName,
    pub schema: SchemaName,
    #[serde(default = "default_relay_buffer")]
    #[rkyv(with = crate::CountAsU64)]
    pub buffer: NonZeroUsize,
    pub parametrization: RelayParametrization,
    #[serde(default)]
    pub materialized_state: Option<MaterializedRelayState>,
}

impl CreateRelay {
    pub fn apply_alter(&mut self, alter: &AlterRelay) -> error_stack::Result<(), AlterRelayError> {
        if self.name != alter.relay {
            return Err(Report::new(AlterRelayError::RelayNameMismatch {
                stored: self.name.clone(),
                requested: alter.relay.clone(),
            }));
        }

        let mut candidate = self.clone();
        for operation in &alter.operations {
            candidate.apply_alter_operation(operation)?;
        }
        *self = candidate;
        Ok(())
    }

    fn apply_alter_operation(
        &mut self,
        operation: &AlterRelayOperation,
    ) -> error_stack::Result<(), AlterRelayError> {
        match operation {
            AlterRelayOperation::SetCapacity { capacity } => {
                self.buffer = *capacity;
            }
            AlterRelayOperation::SetSchema { schema } => {
                self.schema = schema.clone();
            }
            AlterRelayOperation::SetParametrization { parametrization } => {
                self.parametrization = parametrization.clone();
            }
            AlterRelayOperation::SetMaterializedState => {
                self.materialized_state = Some(MaterializedRelayState::LastByTimestamp);
            }
            AlterRelayOperation::DropMaterializedState => {
                if self.materialized_state.take().is_none() {
                    return Err(Report::new(AlterRelayError::MaterializedStateNotConfigured));
                }
            }
            AlterRelayOperation::AlterMemoryRequest { alteration } => {
                self.memory_request = alteration.request();
            }
        }
        Ok(())
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct AlterRelay {
    pub relay: RelayName,
    pub operations: Vec<AlterRelayOperation>,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum AlterRelayOperation {
    SetCapacity {
        #[rkyv(with = crate::CountAsU64)]
        capacity: NonZeroUsize,
    },
    SetSchema {
        schema: SchemaName,
    },
    SetParametrization {
        parametrization: RelayParametrization,
    },
    SetMaterializedState,
    DropMaterializedState,
    /// `SET MEMORY REQUEST <bytes>` or `DROP MEMORY REQUEST`.
    AlterMemoryRequest {
        alteration: crate::MemoryRequestAlteration,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AlterRelayError {
    #[error("ALTER targets relay `{requested}`, but the stored relay is `{stored}`")]
    RelayNameMismatch {
        stored: RelayName,
        requested: RelayName,
    },
    #[error("relay materialized state is not configured")]
    MaterializedStateNotConfigured,
}

pub const fn default_relay_buffer() -> NonZeroUsize {
    NonZeroUsize::MIN
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum RelayParametrization {
    ParametrizedBy { parametrizer: ParametrizerName },
    Unparametrized,
}

impl RelayParametrization {
    pub fn parametrized_by(parametrizer: ParametrizerName) -> Self {
        Self::ParametrizedBy { parametrizer }
    }

    pub fn unparametrized() -> Self {
        Self::Unparametrized
    }

    pub fn parametrizer(&self) -> Option<&ParametrizerName> {
        match self {
            Self::ParametrizedBy { parametrizer } => Some(parametrizer),
            Self::Unparametrized => None,
        }
    }

    pub fn is_unparametrized(&self) -> bool {
        match self {
            Self::Unparametrized => true,
            Self::ParametrizedBy { .. } => false,
        }
    }
}

/// The materialized state a relay keeps, spelled in `AsRefStr` as the keyword phrase that follows
/// `WITH MATERIALIZED STATE`.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
    EnumIter,
)]
pub enum MaterializedRelayState {
    #[strum(serialize = "LAST BY TIMESTAMP")]
    LastByTimestamp,
}
