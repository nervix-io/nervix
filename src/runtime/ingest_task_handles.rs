//! Dependencies retained by an ingestor execution and every group it admits.
//!
//! Layer: data plane.
//! - **Owns.** The lifecycle, acknowledgement accounting and metric mark bound at source startup.
//! - **Depends on.** Domain clock publication, acknowledgement roots and metric replication.
//! - **Must not know.** Codecs, connector drivers, graph planning or payload construction.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

#[derive(Clone)]
pub(super) struct IngestTaskHandles {
    inner: Arc<IngestTaskDependencies>,
}

struct IngestTaskDependencies {
    clock: domain_clock::DomainClockLifecycle,
    trackers: IngestorAckRootTrackers,
    metrics: BranchMetricsMark,
    /// The node's installed remote acknowledgement timing, kept from the ingestor's start.
    remote_ack_timing: SharedRemoteAckTiming,
    /// The node's executor, counting for the ingestor's unit.
    executor: Executor,
}

impl IngestTaskHandles {
    pub(super) fn tracked_root(&self) -> (AckSet, AckCompletion) {
        self.inner.trackers.tracked_root()
    }

    /// The drain trackers the intake retained when it bound its routes.
    pub(super) fn ack_root_trackers(&self) -> &IngestorAckRootTrackers {
        &self.inner.trackers
    }

    pub(super) fn ingestion_time<'a>(
        &self,
        domain: &'a DomainName,
        ingestor: &'a IngestorName,
    ) -> error_stack::Result<ingestion_time::IngestionTime<'a>, ingestion_time::IngestionTimeError>
    {
        self.inner.clock.ingestion_time(domain, ingestor)
    }

    pub(super) fn mark_metrics(&self) {
        self.inner.metrics.mark();
    }

    /// The executor the ingestor decodes, filters and routes its input through: the node's, and
    /// what it reserves counts for the ingestor's unit.
    pub(super) fn executor(&self) -> &Executor {
        &self.inner.executor
    }

    /// The timing the acknowledgements of the ingestor's groups are reported alive by while work
    /// on them waits.
    pub(super) fn remote_ack_timing(&self) -> &SharedRemoteAckTiming {
        &self.inner.remote_ack_timing
    }

    /// Handles of an ingestor no runtime started, whose work reserves through `executor`.
    #[cfg(test)]
    pub(super) fn detached(domain: &DomainName, executor: &Executor) -> Self {
        let clock = domain_clock::DomainClockLifecycle::new(domain.clone());
        clock.synchronize(
            &unpaced_domain_state(domain.as_str()),
            &test_domain_clock_authority(),
        );
        Self {
            inner: Arc::new(IngestTaskDependencies {
                clock,
                trackers: IngestorAckRootTrackers::detached(),
                metrics: BranchMetricsMark::default(),
                remote_ack_timing: SharedRemoteAckTiming::default(),
                executor: executor.clone(),
            }),
        }
    }
}

impl Runtime {
    pub(super) fn ingest_task_handles(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
    ) -> domain_clock::DomainClockAccessResult<IngestTaskHandles> {
        let clock = self.domain_clock_lifecycle(domain)?;
        let member = NodeUnitRef::new(NodeRef::new(ModelKind::Ingestor, ingestor), unit);
        let counted = DomainNodeUnitRef::new(member.node.in_domain(domain), unit);
        Ok(IngestTaskHandles {
            inner: Arc::new(IngestTaskDependencies {
                clock,
                trackers: self.ingestor_ack_root_trackers(domain, ingestor, unit),
                metrics: self.unit_branch_metrics_mark(domain, &member),
                remote_ack_timing: self.remote_ack_timing().clone(),
                executor: self.executor_for_unit(&counted),
            }),
        })
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn an_instance_handoff_counts_only_the_selected_units_ack_roots() {
        let runtime = Runtime::new();
        let domain = domain("instances");
        let ingestor = named::<IngestorName>("source");
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        let first = runtime
            .ingest_task_handles(&domain, &ingestor, Unit::FIRST_INSTANCE)
            .expect("the first unit binds its domain");
        let sibling = runtime
            .ingest_task_handles(
                &domain,
                &ingestor,
                Unit::try_instance(2).assured("the fixture index fits the execution-unit range"),
            )
            .expect("the sibling binds its domain");
        let (first_ack, first_completion) = first.tracked_root();
        let (sibling_ack, sibling_completion) = sibling.tracked_root();
        let entity = NodeRef::new(ModelKind::Ingestor, &ingestor);
        let targets =
            EntityGateTargets::Units(vec![NodeUnitRef::new(entity.clone(), Unit::FIRST_INSTANCE)]);
        let status = || {
            runtime.entity_drain_status(
                &domain,
                &[],
                &targets,
                nervix_interconnect::EntityGatePurpose::OwnershipHandoff,
            )
        };
        assert_eq!(status().outstanding_acks, 1);
        first_ack.ack_success();
        drop(first_completion);
        assert!(status().is_drained());
        assert_eq!(runtime.domain_outstanding_work(&domain), 1);
        let all = runtime.entity_drain_status(
            &domain,
            &[],
            &EntityGateTargets::Entities(vec![entity]),
            nervix_interconnect::EntityGatePurpose::ModelAlteration,
        );
        assert_eq!(all.outstanding_acks, 1);
        sibling_ack.ack_success();
        drop(sibling_completion);
        assert_eq!(runtime.domain_outstanding_work(&domain), 0);
    }

    #[test]
    fn replacing_one_units_readiness_leaves_its_sibling_ready() {
        let runtime = Runtime::new();
        let domain = domain("instances");
        let ingestor = named::<IngestorName>("source");
        let ending = runtime.prepare_ingestor_readiness(&domain, &ingestor, Unit::FIRST_INSTANCE);
        let sibling = runtime.prepare_ingestor_readiness(
            &domain,
            &ingestor,
            Unit::try_instance(2).assured("the fixture index fits the execution-unit range"),
        );
        ending.mark_ready();
        sibling.mark_ready();
        let replacement =
            runtime.prepare_ingestor_readiness(&domain, &ingestor, Unit::FIRST_INSTANCE);
        replacement.mark_ready();
        ending.mark_unready();
        assert!(runtime.ingestor_ready(&domain, &ingestor, Unit::FIRST_INSTANCE));
        assert!(runtime.ingestor_ready(
            &domain,
            &ingestor,
            Unit::try_instance(2).assured("the fixture index fits the execution-unit range")
        ));
        assert!(!ending.is_ready());
    }

    #[test]
    fn retained_ingest_handles_share_drain_accounting_and_follow_domain_lifecycle() {
        let runtime = Runtime::new();
        let domain = domain("retained");
        let ingestor = named("source");
        let mut state = unpaced_domain_state(domain.as_str());
        runtime.sync_domains(&BTreeMap::from([(domain.clone(), state.clone())]));
        let handles = runtime
            .ingest_task_handles(&domain, &ingestor, nervix_models::Unit::SINGLE)
            .assured("the source binds an installed domain");
        let observer =
            runtime.ingestor_ack_root_trackers(&domain, &ingestor, nervix_models::Unit::SINGLE);
        let (acks, completion) = handles.tracked_root();
        assert_eq!(runtime.domain_outstanding_work(&domain), 1);
        assert_eq!(observer.ingestor_outstanding(), 1);
        acks.ack_success();
        drop(completion);
        assert_eq!(runtime.domain_outstanding_work(&domain), 0);
        assert_eq!(observer.ingestor_outstanding(), 0);

        handles
            .ingestion_time(&domain, &ingestor)
            .assured("the retained lifecycle admits running intake");
        state.status = nervix_models::DomainStatus::Paused;
        runtime.sync_domains(&BTreeMap::from([(domain.clone(), state.clone())]));
        handles
            .ingestion_time(&domain, &ingestor)
            .assured("the same retained handle gives admitted work its time during a pause");

        state.status = nervix_models::DomainStatus::Running;
        state.start_version = 1;
        runtime.sync_domains(&BTreeMap::from([(domain.clone(), state)]));
        handles
            .ingestion_time(&domain, &ingestor)
            .assured("the ingestor lifecycle follows the restarted generation");
        runtime.sync_domains(&BTreeMap::new());
        let missing = handles
            .ingestion_time(&domain, &ingestor)
            .err()
            .assured("domain removal fences the retained handle");
        assert!(matches!(
            missing.downcast_ref::<DomainClockAccessError>(),
            Some(DomainClockAccessError::Missing { .. })
        ));
    }
}
