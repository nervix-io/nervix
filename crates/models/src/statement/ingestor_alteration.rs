//! How an ingestor's Model changes under an `ALTER … INGESTOR` statement.
//!
//! Layer: vocabulary.
//! - **Owns.** Applying an ingestor alteration's operations to the stored ingestor, in order, and
//!   refusing one that names another ingestor, another kind or a route it does not have.
//! - **Depends on.** The ingestor Model, its alteration statements and the shared error arms.
//! - **Must not know.** Registry storage, validation of the result or runtime tasks.

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;

use super::{
    AlterIngestor, AlterIngestorError, AlterIngestorOperation, AlterTransportIngestorOperation,
    CreateIngestor, RelayName,
};

impl CreateIngestor {
    /// Applies an alteration whose head names the pair this ingestor reads, operation by
    /// operation, and keeps the result only when every operation applies.
    pub fn apply_alter(
        &mut self,
        alter: &AlterIngestor,
    ) -> error_stack::Result<(), AlterIngestorError> {
        if self.name != alter.ingestor {
            return Err(Report::new(AlterIngestorError::IngestorNameMismatch {
                stored: self.name.clone(),
                requested: alter.ingestor.clone(),
            }));
        }
        let stored = self.input.entity_kind();
        let requested = alter.alteration.kind();
        if stored != requested {
            return Err(Report::new(AlterIngestorError::KindMismatch {
                stored,
                requested,
            }));
        }

        let mut candidate = self.clone();
        alter.alteration.apply_to(&mut candidate)?;
        *self = candidate;
        Ok(())
    }

    /// Applies the operations of an alteration of a transport's pair in order.
    pub(crate) fn apply_transport_operations<Source>(
        &mut self,
        operations: &[AlterTransportIngestorOperation<Source>],
    ) -> error_stack::Result<(), AlterIngestorError>
    where
        Source: crate::connector::AlteredIngestorEntity,
    {
        for operation in operations {
            match operation {
                AlterTransportIngestorOperation::Ingestor(operation) => {
                    self.apply_operation(operation)?;
                }
                AlterTransportIngestorOperation::SetDecodeUsing { codec } => {
                    let held = self
                        .input
                        .codec_mut()
                        .verified(crate::connector::ALTERED_PAIR_CHECKED);
                    *held = codec.clone();
                }
            }
        }
        Ok(())
    }

    /// Applies the operations of an alteration in order.
    pub(crate) fn apply_operations<Source>(
        &mut self,
        operations: &[AlterIngestorOperation<Source>],
    ) -> error_stack::Result<(), AlterIngestorError>
    where
        Source: crate::connector::AlteredIngestorEntity,
    {
        for operation in operations {
            self.apply_operation(operation)?;
        }
        Ok(())
    }

    fn apply_operation<Source>(
        &mut self,
        operation: &AlterIngestorOperation<Source>,
    ) -> error_stack::Result<(), AlterIngestorError>
    where
        Source: crate::connector::AlteredIngestorEntity,
    {
        match operation {
            AlterIngestorOperation::SetSource { source } => {
                source.set_into(&mut self.input);
            }
            AlterIngestorOperation::Change { change } => {
                crate::IngestorEntityChange::apply_to(
                    change,
                    Source::entity_of_mut(&mut self.input),
                )?;
            }
            AlterIngestorOperation::SetClient { client } => {
                let Some(held) = Source::client_of_mut(&mut self.input) else {
                    return Err(Report::new(AlterIngestorError::ClientUnsupported {
                        kind: Source::KIND,
                    }));
                };
                *held = client.clone();
            }
            AlterIngestorOperation::SetQuiesce { quiesce } => {
                Source::set_quiesce_of(&mut self.input, quiesce.clone())?;
            }
            AlterIngestorOperation::SetRateLimit { limits } => {
                *crate::RateLimits::altered::<Source>(&mut self.input)? = limits.clone();
            }
            AlterIngestorOperation::DropRateLimit => {
                *crate::RateLimits::altered::<Source>(&mut self.input)? = crate::RateLimits::NONE;
            }
            AlterIngestorOperation::SetTimestamp { source } => {
                self.timestamp_source = Some(source.clone());
            }
            AlterIngestorOperation::DropTimestamp => {
                self.timestamp_source = None;
            }
            AlterIngestorOperation::SetFilterWhere { where_clause } => {
                self.filter_where = Some(where_clause.clone());
            }
            AlterIngestorOperation::DropFilterWhere => {
                self.filter_where = None;
            }
            AlterIngestorOperation::AddRoute { route } => {
                self.output_routes.routes.push(route.clone());
            }
            AlterIngestorOperation::DropRoute { relay } => {
                let index = self.unique_route_index(relay)?;
                if self.output_routes.routes.len() == 1 {
                    return Err(Report::new(AlterIngestorError::CannotDropLastRoute));
                }
                self.output_routes.routes.remove(index);
            }
            AlterIngestorOperation::ReplaceRoute { route } => {
                let index = self.unique_route_index(&route.relay)?;
                self.output_routes.routes[index] = route.clone();
            }
            AlterIngestorOperation::AlterRoute { relay, alteration } => {
                let index = self.unique_route_index(relay)?;
                self.output_routes.routes[index]
                    .construction
                    .apply_alteration(alteration)
                    .change_context(AlterIngestorError::RouteConstruction {
                        relay: relay.clone(),
                    })?;
            }
            AlterIngestorOperation::AlterRouteErrorArms { relay, alteration } => {
                let index = self.unique_route_index(relay)?;
                self.output_routes.routes[index]
                    .error_arms
                    .apply_alteration(alteration)
                    .change_context(AlterIngestorError::RouteErrorArms {
                        relay: relay.clone(),
                    })?;
            }
            AlterIngestorOperation::AlterErrorArms { alteration } => {
                self.error_arms
                    .apply_alteration(alteration)
                    .change_context(AlterIngestorError::ErrorArms)?;
            }
            AlterIngestorOperation::AlterMemoryRequest { alteration } => {
                self.memory_request = alteration.request();
            }
        }
        Ok(())
    }

    fn unique_route_index(
        &self,
        relay: &RelayName,
    ) -> error_stack::Result<usize, AlterIngestorError> {
        let mut indexes = self
            .output_routes
            .routes
            .iter()
            .enumerate()
            .filter_map(|(index, route)| (route.relay == *relay).then_some(index));
        let Some(index) = indexes.next() else {
            return Err(Report::new(AlterIngestorError::RouteTargetNotFound {
                relay: relay.clone(),
            }));
        };
        if indexes.next().is_some() {
            return Err(Report::new(AlterIngestorError::RouteTargetAmbiguous {
                relay: relay.clone(),
            }));
        }
        Ok(index)
    }
}
