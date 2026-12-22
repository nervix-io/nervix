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
use meticulous::ResultExt as _;
use nervix_models::{DomainName, DomainState};
use nervix_primitives::sync::watch;

use super::{
    DomainClock, DomainClockAccessError, DomainClockAccessResult, DomainClockLifecycle,
    DomainClockPublication, DomainExecutionSnapshot, DomainIngestionSnapshot, Runtime,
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

    /// Where the domain stops, as every handle bound to this clock reads it.
    pub(in crate::runtime) fn stopping(&self) -> DomainStopping {
        self.inner.published.load().stopping()
    }
}

/// Where a domain stops, as its clock on this node reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum DomainStopping {
    /// The domain does not stop on this node.
    Nowhere,
    /// This node saves what it holds to stop, and another node goes on running the domain.
    ThisNode,
    /// Every node that runs the domain stops it: the domain itself stops, or has stopped and its
    /// teardown is still to end its tasks, or this node saves what it holds and no other node goes
    /// on running the domain.
    EveryNode,
}

impl DomainClockPublication {
    /// Where the domain stops, as [`DomainClock::follow_stopping`] reads it.
    pub(super) fn stopping(&self) -> DomainStopping {
        if let Some(DomainTaskState {
            status: nervix_models::DomainStatus::Stopping | nervix_models::DomainStatus::Stopped,
            ..
        }) = self.task_state.as_ref()
        {
            return DomainStopping::EveryNode;
        }
        self.node_save
    }
}

impl DomainClock {
    /// Whether the domain is stopping on this node: a stop of the domain, or the save of the node
    /// it runs on, lets the work in motion finish and waits for no work that cannot move on. A task
    /// of a domain that has stopped still reads it so, until the teardown ends the task.
    pub(in crate::runtime) fn is_stopping(&self) -> bool {
        self.inner.published.load().stopping() != DomainStopping::Nowhere
    }

    /// Follows where the domain stops, for a task that has to act on a stop that begins, reaches
    /// further or is called off while the task waits for something else. The value the follower
    /// reads first is the current one, and every change after that read wakes it.
    pub(in crate::runtime) fn follow_stopping(&self) -> watch::Receiver<DomainStopping> {
        self.inner.stopping.subscribe()
    }

    /// Resolves once the domain is stopping on this node, at once when it already is.
    pub(in crate::runtime) async fn stopping(&self) {
        let mut stopping = self.follow_stopping();
        stopping
            .wait_for(|stopping| *stopping != DomainStopping::Nowhere)
            .await
            .assured("this bound clock holds the sender the follower reads");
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

impl Runtime {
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

    use meticulous::OptionExt as _;
    use nervix_models::{DomainStatus, Timestamp};

    use super::*;
    use crate::runtime::{domain, named, paced_domain_state};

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

    /// A task that waits for something else hears each stop that begins and each that is called
    /// off, and the save of its node, which no committed status announces, with every change of
    /// whether other nodes go on running the domain meanwhile. A commit that leaves the domain as
    /// it was says nothing, and neither does one that completes the stop.
    #[nervix_primitives::test]
    async fn a_follower_hears_where_its_domain_stops_and_when_a_stop_is_called_off() {
        let lifecycle = DomainClockLifecycle::new(domain("followed"));
        let commit = |status| {
            let mut state = crate::runtime::unpaced_domain_state("followed");
            state.status = status;
            lifecycle.synchronize(&state, &crate::runtime::test_domain_clock_authority());
        };
        commit(DomainStatus::Running);
        let clock = lifecycle
            .bind()
            .assured("a running unpaced domain installs its clock");
        let mut followed = clock.follow_stopping();
        assert_eq!(*followed.borrow_and_update(), DomainStopping::Nowhere);
        let mut stopping = std::pin::pin!(clock.stopping());
        assert!(futures_util::poll!(stopping.as_mut()).is_pending());

        commit(DomainStatus::Running);
        assert!(
            !followed
                .has_changed()
                .assured("the clock holds the announcing sender")
        );

        commit(DomainStatus::Stopping);
        assert!(futures_util::poll!(stopping.as_mut()).is_ready());
        assert_eq!(*followed.borrow_and_update(), DomainStopping::EveryNode);
        assert!(clock.is_stopping());

        commit(DomainStatus::Running);
        assert_eq!(*followed.borrow_and_update(), DomainStopping::Nowhere);
        assert!(!clock.is_stopping());

        commit(DomainStatus::Stopping);
        assert_eq!(*followed.borrow_and_update(), DomainStopping::EveryNode);
        commit(DomainStatus::Stopped);
        assert!(
            !followed
                .has_changed()
                .assured("the clock holds the announcing sender"),
            "a task the teardown has not ended yet still belongs to a domain that stops"
        );
        assert!(clock.is_stopping());
        commit(DomainStatus::Running);
        assert_eq!(*followed.borrow_and_update(), DomainStopping::Nowhere);

        lifecycle.mark_node_saving(DomainStopping::ThisNode);
        assert_eq!(*followed.borrow_and_update(), DomainStopping::ThisNode);
        assert!(clock.is_stopping());
        commit(DomainStatus::Running);
        assert!(
            !followed
                .has_changed()
                .assured("the clock holds the announcing sender"),
            "a later commit does not call the save off"
        );
        clock.stopping().await;

        commit(DomainStatus::Stopping);
        assert_eq!(
            *followed.borrow_and_update(),
            DomainStopping::EveryNode,
            "a stop of the domain reaches every node while this one saves"
        );
        commit(DomainStatus::Running);
        assert_eq!(*followed.borrow_and_update(), DomainStopping::ThisNode);
        lifecycle.mark_node_saving(DomainStopping::EveryNode);
        assert_eq!(*followed.borrow_and_update(), DomainStopping::EveryNode);
        lifecycle.mark_node_saving(DomainStopping::ThisNode);
        assert_eq!(
            *followed.borrow_and_update(),
            DomainStopping::ThisNode,
            "a node that comes back runs the domain again"
        );
    }
}
