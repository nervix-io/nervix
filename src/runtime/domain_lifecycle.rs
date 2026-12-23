//! Lifecycle observations retained with a task's domain clock.
//!
//! Layer: data plane.
//! - **Owns.** Pause, generation and start-point observations in the complete clock publication.
//! - **Depends on.** Clock capabilities, domain lifecycle vocabulary and publication snapshots.
//! - **Must not know.** Connector drivers, graph planning or task scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "domain start, pause and stop change the installed execution lifetime"
    )
)]

use error_stack::Report;
use nervix_models::{DomainName, DomainState};

use super::{
    DomainClock, DomainClockAccessError, DomainClockAccessResult, DomainClockLifecycle,
    DomainExecutionSnapshot, DomainIngestionSnapshot, NodeSave, Runtime,
};

/// Lifecycle information read by recurring task paths from the clock's coherent publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct DomainTaskState {
    pub(in crate::runtime) status: nervix_models::DomainStatus,
    pub(in crate::runtime) generation: u64,
    pub(in crate::runtime) last_start: nervix_models::DomainStartPoint,
}

impl From<&DomainState> for DomainTaskState {
    fn from(state: &DomainState) -> Self {
        Self {
            status: state.status.clone(),
            generation: state.start_version,
            last_start: state.last_start.clone(),
        }
    }
}

impl DomainClockLifecycle {
    /// Subscriptions outlive a START and read the generation currently installed in this owner.
    pub(crate) fn execution_snapshot(&self) -> DomainClockAccessResult<DomainExecutionSnapshot> {
        let published = self.inner.published.load();
        let generation = published.installation.generation().ok_or_else(|| {
            Report::new(DomainClockAccessError::Missing {
                domain: self.inner.domain.clone(),
            })
        })?;
        let clock = DomainClock {
            inner: self.inner.clone(),
            generation,
        };
        let source = clock.source(&published.installation)?;
        clock.observe(source, &published.watermark)
    }

    /// The ingestion time of the generation this owner has installed. A pause does not refuse it:
    /// the pause holds new intake through each ingestor's quiesce and keeps the generation
    /// installed, and the work an ingestor took in before its quiesce engaged takes its time from
    /// that generation as it reaches the graph.
    pub(in crate::runtime) fn ingestion_read(
        &self,
    ) -> DomainClockAccessResult<DomainIngestionSnapshot> {
        let published = self.inner.published.load();
        let state = published.task_state.as_ref().ok_or_else(|| {
            Report::new(DomainClockAccessError::Missing {
                domain: self.inner.domain.clone(),
            })
        })?;
        let clock = DomainClock {
            inner: self.inner.clone(),
            generation: state.generation,
        };
        clock.ingestion_snapshot_from(&published)
    }
}

impl DomainClockLifecycle {
    pub(in crate::runtime) fn task_state(&self) -> Option<DomainTaskState> {
        self.inner.published.load().task_state.clone()
    }
}

impl DomainClockLifecycle {
    pub(in crate::runtime) fn generation(&self) -> Option<u64> {
        self.inner.published.load().installation.generation()
    }
}

impl DomainClock {
    /// Whether the domain is stopping on this node: a stop of the domain, or the save of the node
    /// it runs on, lets the work in motion finish and waits for no work that cannot move on.
    pub(in crate::runtime) fn is_stopping(&self) -> bool {
        let publication = self.inner.published.load();
        if publication.node == NodeSave::Saving {
            return true;
        }
        matches!(
            publication.task_state.as_ref(),
            Some(DomainTaskState {
                status: nervix_models::DomainStatus::Stopping,
                ..
            })
        )
    }

    /// Whether the domain holds its intake: a pause holds it until the domain resumes, and a stop
    /// until the stop ends or is called off. The work already admitted runs on either way.
    pub(in crate::runtime) fn holds_intake(&self) -> bool {
        let publication = self.inner.published.load();
        matches!(
            publication.task_state.as_ref(),
            Some(DomainTaskState {
                status: nervix_models::DomainStatus::Paused | nervix_models::DomainStatus::Stopping,
                ..
            })
        )
    }
}

impl DomainClockLifecycle {
    /// Whether the domain's work comes to rest on this node, so nothing new may begin that is not
    /// part of that: the domain pauses, stops or is stopped, or its node saves what it holds to stop.
    fn comes_to_rest(&self) -> bool {
        let publication = self.inner.published.load();
        if publication.node == NodeSave::Saving {
            return true;
        }
        match publication.task_state.as_ref().map(|state| &state.status) {
            Some(
                nervix_models::DomainStatus::Paused
                | nervix_models::DomainStatus::Stopping
                | nervix_models::DomainStatus::Stopped,
            ) => true,
            Some(nervix_models::DomainStatus::Running) | None => false,
        }
    }
}

impl Runtime {
    /// Whether the work of `domain` comes to rest on this node, as the newest revision it applied
    /// and its own save say. A domain this node does not know has no work to bring to rest.
    pub(in crate::runtime) fn domain_comes_to_rest(&self, domain: &DomainName) -> bool {
        match self.domain_clock_lifecycle(domain) {
            Ok(lifecycle) => lifecycle.comes_to_rest(),
            Err(_) => false,
        }
    }

    /// Resolves once `domain` takes new work on this node.
    ///
    /// The nodes hear of a pause or a stop, and of its end, through the revisions they apply. A node
    /// that saves its state never leaves that, and ends its tasks instead.
    pub(in crate::runtime) async fn until_domain_runs(&self, domain: &DomainName) {
        let mut applied = self.inner.applied_runtime_revisions.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            // Marked seen before the read, so a revision applied after it wakes the wait.
            applied.mark_unchanged();
            if !self.domain_comes_to_rest(domain) {
                return;
            }
            if applied.changed().await.is_err() {
                // The runtime owns the sender for as long as it lives, and `self` keeps it alive.
                return std::future::pending().await;
            }
        }
    }

    pub(crate) fn domain_clock_lifecycle(
        &self,
        domain: &DomainName,
    ) -> DomainClockAccessResult<DomainClockLifecycle> {
        let entry = self.inner.domains.get(domain).ok_or_else(|| {
            Report::new(DomainClockAccessError::Missing {
                domain: domain.clone(),
            })
        })?;
        Ok(entry.clock.clone())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::collections::BTreeMap;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{DomainStatus, Timestamp};

    use super::*;
    use crate::runtime::{domain, named, paced_domain_state, unpaced_domain_state};

    #[test]
    fn a_domain_comes_to_rest_until_it_runs_and_on_a_node_that_saves_for_good() {
        let runtime = Runtime::new();
        let domain = domain("orders");
        assert!(
            !runtime.domain_comes_to_rest(&domain),
            "a node has nothing to bring to rest in a domain it does not know"
        );

        for (status, comes_to_rest) in [
            (DomainStatus::Running, false),
            (DomainStatus::Paused, true),
            (DomainStatus::Stopping, true),
            (DomainStatus::Stopped, true),
            (DomainStatus::Running, false),
        ] {
            let state = nervix_models::DomainState {
                status: status.clone(),
                ..unpaced_domain_state(domain.as_str())
            };
            runtime.sync_domains(&BTreeMap::from([(domain.clone(), state)]));
            assert_eq!(
                runtime.domain_comes_to_rest(&domain),
                comes_to_rest,
                "{status:?}"
            );
        }

        runtime
            .domain_clock_lifecycle(&domain)
            .assured("the node runs the domain")
            .mark_node_saving();
        assert!(
            runtime.domain_comes_to_rest(&domain),
            "a node that saves its state to stop begins nothing more"
        );
    }

    #[test]
    fn a_retained_subscription_clock_follows_start_pause_restart_and_stop() {
        let runtime = Runtime::new();
        let domain = domain("subscription_clock");
        let mut state = paced_domain_state(domain.as_str());
        state.status = DomainStatus::Stopped;
        runtime.sync_domains(&BTreeMap::from([(domain.clone(), state.clone())]));
        let lifecycle = runtime
            .domain_clock_lifecycle(&domain)
            .assured("a stopped domain still owns its lifecycle");
        assert!(matches!(
            lifecycle
                .execution_snapshot()
                .err()
                .assured("a stopped domain has no execution time")
                .current_context(),
            DomainClockAccessError::Stopped { .. }
        ));

        state.status = DomainStatus::Running;
        state.start_version = 1;
        state.clock = Some(nervix_models::DomainClockState::new(
            Timestamp::now(),
            Timestamp::from_unix_nanos(0),
            nervix_models::DomainTimeRate::ONE,
        ));
        runtime.sync_domains(&BTreeMap::from([(domain.clone(), state.clone())]));
        assert_eq!(
            lifecycle
                .execution_snapshot()
                .assured("the retained subscription follows START")
                .generation(),
            1
        );
        state.status = DomainStatus::Paused;
        state.clock = None;
        runtime.sync_domains(&BTreeMap::from([(domain.clone(), state.clone())]));
        assert_eq!(
            lifecycle
                .execution_snapshot()
                .assured("an alteration pause keeps execution time installed")
                .generation(),
            1
        );
        // The pause holds new intake through the ingestors' quiesce, not through the clock: work
        // they admitted before it still takes its ingestion time from the same publication.
        lifecycle
            .ingestion_time(&domain, &named("source"))
            .assured("an alteration pause keeps ingestion time for admitted work");

        state.status = DomainStatus::Running;
        state.start_version = 2;
        state.clock = Some(nervix_models::DomainClockState::new(
            Timestamp::now(),
            Timestamp::from_unix_nanos(100),
            nervix_models::DomainTimeRate::ONE,
        ));
        runtime.sync_domains(&BTreeMap::from([(domain.clone(), state.clone())]));
        assert_eq!(
            lifecycle
                .execution_snapshot()
                .assured("a subscription follows the current installed generation")
                .generation(),
            2
        );
        state.status = DomainStatus::Stopped;
        state.clock = None;
        runtime.sync_domains(&BTreeMap::from([(domain, state)]));
        assert!(matches!(
            lifecycle
                .execution_snapshot()
                .err()
                .assured("STOP withdraws execution time from the retained owner")
                .current_context(),
            DomainClockAccessError::Stopped { generation: 2, .. }
        ));
    }
}
