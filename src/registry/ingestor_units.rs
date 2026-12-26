//! The intake units a validated ingestor declares.
//!
//! Layer: decisions.
//! - **Owns.** Capability validation, with the option choices an instancing form requires as its
//!   entity declares them, partition-structure validation, and the resulting unit set and
//!   corresponding relay units.
//! - **Depends on.** Semantic Models, shared parametrization resolution and registry errors.
//! - **Must not know.** Tasks, locks, connector drivers or node-local execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{
    collections::BTreeSet,
    num::{NonZeroU16, NonZeroU64},
};

use error_stack::{Report, ResultExt as _};
use nervix_models::{
    CreateIngestor, DomainName, IngestorEntityKind, IngestorInstances,
    IngestorInstancingCapability, ModelIndex, ModelName, NodeParametrization, ParametrizerName,
    RelayName, Unit, UnmetInstancingRequirement,
};
use thiserror::Error;

use super::{
    error::RegistryError,
    validation::parametrization::{parametrizer_model, resolve_parametrization},
};

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum IngestorInstancingError {
    #[error("INSTANCES {count} cannot be represented as execution units on this target")]
    UnaddressableCount { count: NonZeroU64 },
    #[error("installed transport-partition intake has {count} units, above the partition bound")]
    InstalledPartitionUnitCount { count: usize },
    #[error("{entity} does not support the declared instancing form")]
    Unsupported { entity: IngestorEntityKind },
    /// The form needs option choices its entity declares, which the statement does not make.
    #[error("{0}")]
    Requirement(UnmetInstancingRequirement),
    #[error(
        "INSTANCES PER TRANSPORT PARTITION requires constructing routes to one parametrizer \
         partition structure"
    )]
    MissingConstruction,
    #[error(
        "INSTANCES PER TRANSPORT PARTITION requires constructing routes to one parametrizer \
         partition structure; route to '{relay}' differs"
    )]
    DifferentStructure { relay: RelayName },
}

/// The complete unit declaration after reference and structural validation.
#[derive(Debug, Clone)]
pub(in crate::registry) enum IngestorUnits {
    Single,
    Instances(NonZeroU64),
    PerTransportPartition {
        count: Option<NonZeroU16>,
        relays: Vec<RelayName>,
        parametrizers: Vec<ParametrizerName>,
    },
}

impl IngestorUnits {
    pub(in crate::registry) fn decide(
        domain: &DomainName,
        ingestor: &CreateIngestor,
        models: &ModelIndex,
    ) -> Result<Self, Report<RegistryError>> {
        let entity = ingestor.input.entity_kind();
        let capability = nervix_models::IngestorEntityCapabilities::of(entity).instancing;
        let context = || RegistryError::IngestorInstancing {
            domain: domain.clone(),
            ingestor: ingestor.name.clone(),
        };
        let refusal = |issue| Report::new(issue).change_context(context());
        let Some(instances) = ingestor.input.instances() else {
            return if capability == IngestorInstancingCapability::Single {
                Ok(Self::Single)
            } else {
                Err(refusal(IngestorInstancingError::Unsupported { entity }))
            };
        };
        if !capability.permits(instances) {
            return Err(refusal(IngestorInstancingError::Unsupported { entity }));
        }
        // The grammar refuses a form beside choices that leave its requirement unmet on a statement
        // it reads whole; an alteration of one part, such as `SET OFFSET BY` or `SET TYPE`, reaches
        // the complete Model here.
        if let Some(unmet) = ingestor.input.unmet_instancing() {
            return Err(refusal(IngestorInstancingError::Requirement(unmet)));
        }
        match instances {
            IngestorInstances::Count(count) => {
                let capacity = usize::try_from(count.get())
                    .change_context(IngestorInstancingError::UnaddressableCount { count })
                    .change_context_lazy(context)?;
                std::alloc::Layout::array::<(Unit, nervix_models::ScheduledUnit)>(capacity)
                    .change_context(IngestorInstancingError::UnaddressableCount { count })
                    .change_context_lazy(context)?;
                return Ok(Self::Instances(count));
            }
            IngestorInstances::PerTransportPartition => {}
        }
        let identifier = ModelName::from(&ingestor.name);
        let mut structure = None;
        let mut relays = BTreeSet::new();
        let mut parametrizers = BTreeSet::new();
        for route in ingestor.output_routes.outputs() {
            let Some(parametrizer) = route
                .parametrization
                .as_ref()
                .and_then(|parametrization| parametrization.parametrizer())
            else {
                continue;
            };
            let resolved = resolve_parametrization(
                domain,
                &identifier,
                models,
                &NodeParametrization::ParametrizedBy {
                    parametrizer: parametrizer.clone(),
                },
            )?;
            let fields = resolved.fields().to_vec();
            let declaration =
                parametrizer_model(domain, &identifier, models, parametrizer)?.partitions;
            if let Some((expected_fields, expected_declaration, _)) = &structure {
                if *expected_fields != fields || *expected_declaration != declaration {
                    return Err(refusal(IngestorInstancingError::DifferentStructure {
                        relay: route.relay.clone(),
                    }));
                }
            } else {
                structure = Some((
                    fields,
                    declaration,
                    resolved.partitions().map(|value| value.count()),
                ));
            }
            parametrizers.insert(parametrizer.clone());
            relays.insert(route.relay.clone());
        }
        let Some((_, _, count)) = structure else {
            return Err(refusal(IngestorInstancingError::MissingConstruction));
        };
        Ok(Self::PerTransportPartition {
            count,
            relays: relays.into_iter().collect(),
            parametrizers: parametrizers.into_iter().collect(),
        })
    }

    /// Retains the installed units while a changed topology is unresolved, so their native
    /// position states remain available to the eventual unit-layout transfer.
    pub(in crate::registry) fn resolve_topology(
        &mut self,
        domain: &DomainName,
        ingestor: &nervix_models::IngestorName,
        topology: &nervix_models::PartitionTopology,
        existing: Option<nervix_models::PlacedNode<'_>>,
        restored: Option<NonZeroU16>,
    ) -> Result<(), Report<RegistryError>> {
        let Self::PerTransportPartition {
            count,
            parametrizers,
            ..
        } = self
        else {
            return Ok(());
        };
        let mut observed = None;
        let mut complete = true;
        for parametrizer in parametrizers {
            let Some(layout) = topology.parametrizers.get(parametrizer) else {
                complete = false;
                break;
            };
            let found = layout.partitions().count();
            if observed.is_some_and(|expected| expected != found) {
                complete = false;
                break;
            }
            observed = Some(found);
        }
        if complete {
            *count = observed;
            return Ok(());
        }
        if count.is_some() {
            return Ok(());
        }
        if let Some(installed) = restored {
            *count = Some(installed);
            return Ok(());
        }
        if let Some(existing) = existing
            && matches!(existing.node.config.as_ref(), nervix_models::Model::Ingestor(model)
                if model.input.instances() == Some(IngestorInstances::PerTransportPartition))
        {
            let installed_units = existing.placement.units.len();
            let installed = u16::try_from(installed_units)
                .change_context(IngestorInstancingError::InstalledPartitionUnitCount {
                    count: installed_units,
                })
                .change_context(RegistryError::IngestorInstancing {
                    domain: domain.clone(),
                    ingestor: ingestor.clone(),
                })?;
            *count = NonZeroU16::new(installed);
        }
        Ok(())
    }

    pub(in crate::registry) fn unit_layout(&self) -> super::unit_placement::UnitLayout {
        use super::unit_placement::UnitLayout;
        match self {
            Self::Single => UnitLayout::Single,
            Self::Instances(count) => UnitLayout::Instances(*count),
            Self::PerTransportPartition {
                count: Some(count), ..
            } => UnitLayout::Instances(NonZeroU64::from(*count)),
            Self::PerTransportPartition { count: None, .. } => UnitLayout::AwaitingTopology,
        }
    }
}

#[cfg(test)]
mod tests;
