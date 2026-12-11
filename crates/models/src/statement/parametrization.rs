//! Resolved parametrization operations.
//!
//! Layer: vocabulary.
//! - **Owns.** Parametrization identity, key-schema comparison and declared unit accessors.
//! - **Depends on.** Typed parametrizations, schema definitions and vocabulary names.
//! - **Must not know.** Registry validation, scheduling decisions or runtime tasks.

use super::{
    FieldName, ParametrizerName, ResolvedParametrization, ResolvedParametrizerPartitions, Unit,
};

impl ResolvedParametrization {
    pub fn unparametrized() -> Self {
        Self::Unparametrized
    }

    pub fn awaiting_topology(
        parametrizer: ParametrizerName,
        schema: impl Into<crate::SchemaDefinition>,
    ) -> Self {
        Self::AwaitingTopology {
            parametrizer,
            schema: schema.into(),
        }
    }

    pub fn is_awaiting_topology(&self) -> bool {
        matches!(self, Self::AwaitingTopology { .. })
    }

    pub fn with_partitions(self, partitions: ResolvedParametrizerPartitions) -> Self {
        match self {
            Self::Unparametrized => Self::Unparametrized,
            Self::AwaitingTopology {
                parametrizer,
                schema,
            }
            | Self::Parametrized {
                parametrizer,
                schema,
                ..
            } => Self::Parametrized {
                parametrizer,
                schema,
                partitions,
            },
        }
    }

    pub fn parametrized(
        parametrizer: ParametrizerName,
        schema: impl Into<crate::SchemaDefinition>,
        partitions: ResolvedParametrizerPartitions,
    ) -> Self {
        Self::Parametrized {
            parametrizer,
            schema: schema.into(),
            partitions,
        }
    }

    pub fn parametrizer(&self) -> Option<&ParametrizerName> {
        match self {
            Self::Unparametrized => None,
            Self::Parametrized { parametrizer, .. }
            | Self::AwaitingTopology { parametrizer, .. } => Some(parametrizer),
        }
    }

    /// Whether `other` names the same parametrizer with the same key schema, whatever partition
    /// count each places keys by: the keys and their values are the same under either count.
    pub fn same_key_as(&self, other: &Self) -> bool {
        self.parametrizer() == other.parametrizer() && self.schema() == other.schema()
    }

    /// The partitions of the parametrizer, when the declaration is parametrized.
    pub fn partitions(&self) -> Option<ResolvedParametrizerPartitions> {
        match self {
            Self::Unparametrized | Self::AwaitingTopology { .. } => None,
            Self::Parametrized { partitions, .. } => Some(*partitions),
        }
    }

    /// The units a relay of this declaration is scheduled as: one `Single` unit when it is
    /// unparametrized or its parametrizer has one partition, and one `Partition` unit per partition
    /// otherwise.
    pub fn units(&self) -> Vec<Unit> {
        match self {
            Self::Unparametrized => vec![Unit::SINGLE],
            Self::AwaitingTopology { .. } => Vec::new(),
            Self::Parametrized { partitions, .. } => partitions.units(),
        }
    }

    pub fn schema(&self) -> Option<&crate::SchemaDefinition> {
        match self {
            Self::Unparametrized => None,
            Self::Parametrized { schema, .. } | Self::AwaitingTopology { schema, .. } => {
                Some(schema)
            }
        }
    }

    pub fn fields(&self) -> &[crate::SchemaField] {
        match self {
            Self::Unparametrized => &[],
            Self::Parametrized { schema, .. } | Self::AwaitingTopology { schema, .. } => {
                &schema.fields
            }
        }
    }

    pub fn field_names(&self) -> impl Iterator<Item = &FieldName> {
        self.fields().iter().map(|field| &field.name)
    }

    pub fn is_unparametrized(&self) -> bool {
        matches!(self, Self::Unparametrized)
    }
}
