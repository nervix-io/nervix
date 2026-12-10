//! Summaries and per-unit state counts for deduplicators, window processors, reorderers and
//! correlators.
//!
//! Layer: control plane.
//! - **Owns.** The configuration, state-count and metric lines of these processor descriptions.
//! - **Depends on.** Registry Models and schedules, owner inspection and processor metrics.
//! - **Must not know.** How the reported state is executed, mutated or persisted.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns processor description assembly")
)]

use super::*;

impl SessionServiceImpl {
    pub(in crate::application) async fn describe_deduplicator(
        &self,
        domain: &DomainName,
        describe: DescribeDeduplicator,
        output: &mut CommandRecordOutput<'_>,
    ) -> CommandResult {
        let DescribedModel {
            config: deduplicator,
            scheduled: scheduled_node,
        } = match self
            .described_model::<CreateDeduplicator>(domain, &describe.name)
            .await
        {
            Ok(Some(described)) => described,
            Ok(None) => {
                return command_error(format!(
                    "deduplicator '{}' does not exist in domain '{}'",
                    describe.name.as_str(),
                    domain.as_str()
                ));
            }
            Err(error) => {
                return command_error(format!(
                    "failed to read deduplicator '{}' in domain '{}': {error:?}",
                    describe.name.as_str(),
                    domain.as_str()
                ));
            }
        };

        let processor = NodeRef::new(ModelKind::Deduplicator, describe.name.clone());
        self.describe_stateful_processor(
            domain,
            processor,
            format_deduplicator_describe_output(
                &describe.name,
                &deduplicator,
                scheduled_node.as_ref(),
            ),
            scheduled_node.as_ref(),
            output,
        )
        .await
    }

    pub(in crate::application) async fn describe_window_processor(
        &self,
        domain: &DomainName,
        describe: DescribeWindowProcessor,
        output: &mut CommandRecordOutput<'_>,
    ) -> CommandResult {
        let processor = match self
            .inner
            .registry
            .get::<CreateWindowProcessor>(domain, &describe.name)
        {
            Ok(Some(processor)) => processor,
            Ok(None) => {
                return command_error(format!(
                    "window processor '{}' does not exist in domain '{}'",
                    describe.name.as_str(),
                    domain.as_str()
                ));
            }
            Err(error) => {
                return command_error(format!(
                    "failed to read window processor '{}' in domain '{}': {error:?}",
                    describe.name.as_str(),
                    domain.as_str()
                ));
            }
        };
        let aggregate = match processor
            .output_routes
            .routes
            .iter()
            .map(|output| {
                lower_window_assignments(&output.construction).map(|program| program.inner)
            })
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(programs) if !programs.is_empty() => {
                WindowAggregateProgram::combine_route_programs(&programs)
            }
            Ok(_) => {
                return command_error("window processor has no output routes".to_string());
            }
            Err(error) => {
                return command_error(format!(
                    "failed to lower aggregate outputs for window processor '{}': {error}",
                    describe.name.as_str()
                ));
            }
        };

        let scheduled_node = self
            .scheduled_model_node(domain, ModelKind::WindowProcessor, &describe.name)
            .await;

        let described = NodeRef::new(ModelKind::WindowProcessor, describe.name.clone());
        self.describe_stateful_processor(
            domain,
            described,
            format_window_processor_describe_output(
                &describe.name,
                &processor,
                &aggregate,
                scheduled_node.as_ref(),
            ),
            scheduled_node.as_ref(),
            output,
        )
        .await
    }

    /// A deduplicator's, window processor's, reorderer's or correlator's description, streamed:
    /// the description that needs no owner at once, then each unit's counts and the metrics as
    /// soon as each is ready. The final reply holds the complete description, units in unit order.
    async fn describe_stateful_processor(
        &self,
        domain: &DomainName,
        processor: NodeRef,
        description: error_stack::Result<String, nervix_models::CanonicalPlexusError>,
        scheduled: Option<&NodeSchedule>,
        output: &mut CommandRecordOutput<'_>,
    ) -> CommandResult {
        let head = match description {
            Ok(head) => head,
            Err(error) => return command_error(format!("{error:#}")),
        };
        let units = match scheduled {
            Some(node) => {
                self.processor_unit_summaries(domain, processor.clone(), node)
                    .await
            }
            None => Vec::new(),
        };
        let entity = nervix_models::DomainNodeRef::node_in(
            domain.clone(),
            processor.kind,
            processor.identifier.clone(),
        );
        let metrics: PendingPart<'_> = Box::pin(async move {
            let metrics = self
                .describe_metrics_for_scheduled_node(
                    domain,
                    processor.kind,
                    processor.identifier,
                    scheduled,
                )
                .await;
            match metrics {
                Ok(lines) => SummaryPart::Metrics(Ok(lines)),
                Err(failure) => SummaryPart::Metrics(Err(failure)),
            }
        });
        let streamed = StreamedDescribe {
            entity,
            head,
            unit_count: units.len(),
            parts: concurrent_parts(units, Some(metrics)),
        };
        match streamed.run(output).await {
            Ok(text) => command_ok(text),
            Err(failure) => command_error(format!("{failure:#}")),
        }
    }

    pub(in crate::application) async fn describe_correlator(
        &self,
        domain: &DomainName,
        describe: DescribeCorrelator,
        output: &mut CommandRecordOutput<'_>,
    ) -> CommandResult {
        let DescribedModel {
            config: correlator,
            scheduled: scheduled_node,
        } = match self
            .described_model::<CreateCorrelator>(domain, &describe.name)
            .await
        {
            Ok(Some(described)) => described,
            Ok(None) => {
                return command_error(format!(
                    "correlator '{}' does not exist in domain '{}'",
                    describe.name.as_str(),
                    domain.as_str()
                ));
            }
            Err(error) => {
                return command_error(format!(
                    "failed to read correlator '{}' in domain '{}': {error:?}",
                    describe.name.as_str(),
                    domain.as_str()
                ));
            }
        };

        let processor = NodeRef::new(ModelKind::Correlator, describe.name.clone());
        self.describe_stateful_processor(
            domain,
            processor,
            format_correlator_describe_output(&describe.name, &correlator, scheduled_node.as_ref()),
            scheduled_node.as_ref(),
            output,
        )
        .await
    }

    pub(in crate::application) async fn describe_reorderer(
        &self,
        domain: &DomainName,
        describe: DescribeReorderer,
        output: &mut CommandRecordOutput<'_>,
    ) -> CommandResult {
        let DescribedModel {
            config: reorderer,
            scheduled: scheduled_node,
        } = match self
            .described_model::<CreateReorderer>(domain, &describe.name)
            .await
        {
            Ok(Some(described)) => described,
            Ok(None) => {
                return command_error(format!(
                    "reorderer '{}' does not exist in domain '{}'",
                    describe.name.as_str(),
                    domain.as_str()
                ));
            }
            Err(error) => {
                return command_error(format!(
                    "failed to read reorderer '{}' in domain '{}': {error:?}",
                    describe.name.as_str(),
                    domain.as_str()
                ));
            }
        };

        let processor = NodeRef::new(ModelKind::Reorderer, describe.name.clone());
        self.describe_stateful_processor(
            domain,
            processor,
            format_reorderer_describe_output(&describe.name, &reorderer, scheduled_node.as_ref()),
            scheduled_node.as_ref(),
            output,
        )
        .await
    }
}
