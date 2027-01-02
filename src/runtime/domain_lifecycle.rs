//! Lifecycle observations retained with a task's domain clock.
//!
//! Layer: data plane.
//! - **Owns.** Pause, generation and start-point observations in the complete clock publication,
//!   and what this node notes about a pause while it lasts: that its capture holds the keys it takes
//!   over, and that the domain's processor units rest.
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

/// What this node notes about the present pause of a domain. A replacement of the clock's
/// publication keeps the notes only with the same [`DomainTaskState`], so they end with the pause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PauseNotes {
    pub(super) capture: PausedCapture,
    pub(super) units: PausedUnits,
}

impl PauseNotes {
    /// The notes as a pause begins, which a domain that isn't paused has as well.
    pub(super) const fn at_the_beginning() -> Self {
        Self {
            capture: PausedCapture::NotBegun,
            units: PausedUnits::RunOn,
        }
    }
}

/// Whether this node has begun to capture a domain for the backup that paused it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PausedCapture {
    NotBegun,
    /// The domain stays paused until every other node has captured its part as well.
    Begun,
}

/// Whether the processor units of a paused domain rest on this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum PausedUnits {
    RunOn,
    /// What falls due in a unit stays in the state of its branches until the domain runs on.
    Rest,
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

/// Whether a stopping domain's emitters may still begin scheduled retry attempts on this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum StoppingEmitters {
    /// Retrying emitters still begin attempts as their backoff comes due, while the stop drains
    /// other work in motion.
    RunOn,
    /// The stop or node save has begun confirming that the domain rests (or the domain has
    /// stopped), so emitters start no further attempts and only keep held acknowledgements alive.
    Rest,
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

    /// Whether retrying emitters on this node must start no further attempts, as
    /// [`DomainClock::emitters_rest`] and [`DomainClock::follow_emitters_rest`] read it.
    pub(super) fn emitters_rest(&self) -> bool {
        if matches!(
            self.task_state.as_ref(),
            Some(DomainTaskState {
                status: nervix_models::DomainStatus::Stopped,
                ..
            })
        ) {
            return true;
        }
        self.stopping() != DomainStopping::Nowhere && self.stop_emitters == StoppingEmitters::Rest
    }

    /// Whether the domain's work comes to rest on this node: paused, stopping, stopped, or its
    /// node saves what it holds to stop.
    pub(super) fn comes_to_rest(&self) -> bool {
        if self.node_save != DomainStopping::Nowhere {
            return true;
        }
        match self.task_state.as_ref().map(|state| &state.status) {
            Some(
                nervix_models::DomainStatus::Paused
                | nervix_models::DomainStatus::Stopping
                | nervix_models::DomainStatus::Stopped,
            ) => true,
            Some(nervix_models::DomainStatus::Running) | None => false,
        }
    }
}

impl DomainClockLifecycle {
    /// Records whether retrying emitters of this domain may begin further attempts while a stop or
    /// node save drains it.
    pub(in crate::runtime) fn note_stopping_emitters(&self, emitters: StoppingEmitters) {
        self.mark(|publication| publication.resting_emitters(emitters));
    }

    /// Whether retrying emitters of this domain currently rest on this node.
    #[cfg(test)]
    pub(in crate::runtime) fn emitters_rest(&self) -> bool {
        self.inner.published.load().emitters_rest()
    }
}

/// The hold that this node's capture of a paused domain puts on the keys the node takes over.
///
/// The nodes capture a paused domain one beside the other, while its keys may still move between
/// them. A key this node takes over after its own capture began can be missing from that capture,
/// so the capture of the node it came from has to contain it. That one may still be to come. So
/// from the beginning of its capture until the domain leaves the pause, which is after every node
/// ended its own, this node asks no former holder to forget a key.
///
/// A forget that this node does send went out before its capture began, and after the key was
/// installed here. This node's capture then contains the key.
impl DomainClockLifecycle {
    /// Holds the domain for the capture this node begins now. A domain that is not paused is not
    /// held: the backup that asked for the capture gave it up when it ended the pause.
    pub(in crate::runtime) fn hold_for_capture(&self) {
        self.mark(DomainClockPublication::capturing);
    }

    /// Whether this node's capture holds the domain.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a partition reads the publication before each key it takes over"
        )
    )]
    pub(in crate::runtime) fn is_held_for_capture(&self) -> bool {
        self.inner.published.load().pause.capture == PausedCapture::Begun
    }

    /// Subscribes to the ends of the captures of this node. A caller reads
    /// [`Self::is_held_for_capture`] after it subscribed, so an end after that read wakes it.
    pub(in crate::runtime) fn subscribe_capture_ends(&self) -> watch::Receiver<()> {
        self.inner.capture_ends.subscribe()
    }

    /// Resolves once no capture of this node holds the domain, at once when none does now.
    pub(in crate::runtime) async fn capture_hold_ended(&self) {
        let mut ends = self.subscribe_capture_ends();
        while self.is_held_for_capture() {
            nervix_primitives::task::consume_budget().await;
            ends.changed()
                .await
                .assured("this lifecycle holds the sender of its capture ends");
        }
    }
}

/// The hold that a resting domain puts on the branches its partitions would remove.
///
/// A result that falls due in a resting unit stays in the state of its branch, and whoever goes on
/// from that state sends it. Nobody goes on from a branch that its partition removes, so the branch
/// would have to send the result first, and in a domain that is about to be rebuilt or stopped no
/// relay may be left to take it. So this node's partitions remove no branch until the units run on.
impl DomainClockLifecycle {
    /// Notes what the units of the paused domain do on this node from now on. A domain that isn't
    /// paused gets no note: its units run on.
    pub(in crate::runtime) fn note_paused_units(&self, units: PausedUnits) {
        self.mark(|published| published.with_units(units));
    }

    /// Notes that the timed units of the domain rest for the stop that began at
    /// `began_at_revision`. A stop that already ended, or that a newer revision already called off,
    /// gets no note.
    pub(in crate::runtime) fn note_stopping_units_rest(&self, began_at_revision: u64) {
        self.mark(|published| published.resting_for_stop(began_at_revision));
    }

    /// Notes that the timed units of the domain rest for this node's save. A node that is not
    /// saving gets no note.
    pub(in crate::runtime) fn note_saving_units_rest(&self) {
        self.mark(DomainClockPublication::resting_for_save);
    }

    /// Whether the domain's timed units rest on this node — for a paused domain's drain, a
    /// stopping domain's confirmation, or this node's save.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a partition reads the publication once before each scan of its branches"
        )
    )]
    pub(in crate::runtime) fn units_rest(&self) -> bool {
        let published = self.inner.published.load();
        published.pause.units == PausedUnits::Rest
            || published.stop_units_rest.is_some()
            || published.save_units_rest
    }

    /// The `began_at_revision` of the stop whose confirmation rested this domain's timed units, if
    /// one currently holds them at rest.
    pub(in crate::runtime) fn stop_units_rest(&self) -> Option<u64> {
        self.inner.published.load().stop_units_rest
    }

    /// Whether this node's save holds this domain's timed units at rest.
    pub(in crate::runtime) fn saving_units_rest(&self) -> bool {
        self.inner.published.load().save_units_rest
    }
}

impl DomainClock {
    /// The owner of the installations this clock reads.
    pub(in crate::runtime) fn lifecycle(&self) -> DomainClockLifecycle {
        DomainClockLifecycle {
            inner: self.inner.clone(),
        }
    }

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

    /// Whether a stopping domain's emitters rest on this node: once a stop or node save begins
    /// confirming that the domain rests, or once the domain has stopped, emitters begin no further
    /// retry attempts until the stop returns to releasing or is called off.
    pub(in crate::runtime) fn emitters_rest(&self) -> bool {
        self.inner.published.load().emitters_rest()
    }

    /// Follows whether retrying emitters of this domain rest on this node. The value the follower
    /// reads first is the current one, and every change after that read wakes it.
    pub(in crate::runtime) fn follow_emitters_rest(&self) -> watch::Receiver<bool> {
        self.inner.emitters_rest.subscribe()
    }

    /// Follows whether the domain's work comes to rest on this node (paused, stopping, stopped, or
    /// saving). The value the follower reads first is the current one, and every change after that
    /// read wakes it.
    pub(in crate::runtime) fn follow_comes_to_rest(&self) -> watch::Receiver<bool> {
        self.inner.comes_to_rest.subscribe()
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

    /// Whether this bound generation has ended on this node: the domain was removed, advanced to a
    /// newer start generation, or committed `DomainStatus::Stopped`.
    pub(in crate::runtime) fn generation_stopped(&self) -> bool {
        let publication = self.inner.published.load();
        publication.task_state.as_ref().is_none_or(|state| {
            state.generation != self.generation
                || state.status == nervix_models::DomainStatus::Stopped
        })
    }
}

impl DomainClockLifecycle {
    /// Whether the domain's work comes to rest on this node, so nothing new may begin that is not
    /// part of that: the domain pauses, stops or is stopped, or its node saves what it holds to stop.
    fn comes_to_rest(&self) -> bool {
        self.inner.published.load().comes_to_rest()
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

    /// Whether this node's capture holds `domain`. None holds a domain this node no longer has.
    pub(in crate::runtime) fn is_domain_held_for_capture(&self, domain: &DomainName) -> bool {
        self.domain_clock_lifecycle(domain)
            .is_ok_and(|clock| clock.is_held_for_capture())
    }

    /// Begins this node's capture of `domain` for the backup that paused it. From here on until the
    /// pause ends, no key this node takes over leaves the node it came from.
    pub(crate) fn hold_domain_for_capture(
        &self,
        domain: &DomainName,
    ) -> DomainClockAccessResult<()> {
        self.domain_clock_lifecycle(domain)?.hold_for_capture();
        Ok(())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{collections::BTreeMap, pin::pin};

    use futures_util::FutureExt as _;
    use meticulous::OptionExt as _;
    use nervix_models::{DomainStatus, Timestamp};

    use super::*;
    use crate::runtime::{
        domain, install_test_domain_status, named, paced_domain_state, test_domain_clock_authority,
        unpaced_domain_state,
    };

    /// How a pause can end on a node: with the domain in another status, or without the domain.
    #[derive(Debug)]
    enum PauseEnd {
        Status(DomainStatus),
        DomainRemoved,
    }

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
            .mark_node_saving(DomainStopping::ThisNode);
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

    /// The hold of a capture lasts exactly as long as the pause, however the pause ends, and its
    /// end reaches whoever waits for it.
    #[test]
    fn a_capture_holds_its_domain_until_the_pause_ends() {
        for end in [
            PauseEnd::Status(DomainStatus::Running),
            PauseEnd::Status(DomainStatus::Stopping),
            PauseEnd::Status(DomainStatus::Stopped),
            PauseEnd::DomainRemoved,
        ] {
            let runtime = Runtime::new();
            let domain = domain("captured");
            install_test_domain_status(&runtime, &domain, DomainStatus::Paused);
            let lifecycle = runtime
                .domain_clock_lifecycle(&domain)
                .assured("the paused domain owns its lifecycle");
            assert!(
                !lifecycle.is_held_for_capture(),
                "a pause holds nothing before this node captures the domain"
            );
            let ends = lifecycle.subscribe_capture_ends();

            runtime
                .hold_domain_for_capture(&domain)
                .assured("this node has the domain");
            let mut ended = pin!(lifecycle.capture_hold_ended());
            assert!(ended.as_mut().now_or_never().is_none());
            // What this node hears again during the pause, and its own shutdown, end no pause.
            install_test_domain_status(&runtime, &domain, DomainStatus::Paused);
            lifecycle.mark_node_saving(DomainStopping::ThisNode);
            assert!(lifecycle.is_held_for_capture());
            assert!(ended.as_mut().now_or_never().is_none());
            assert!(
                !ends
                    .has_changed()
                    .assured("the lifecycle keeps its notifications"),
                "nothing has ended yet"
            );

            match &end {
                PauseEnd::Status(status) => {
                    install_test_domain_status(&runtime, &domain, status.clone());
                }
                PauseEnd::DomainRemoved => runtime.sync_domains(&BTreeMap::new()),
            }

            assert!(!lifecycle.is_held_for_capture(), "after {end:?}");
            assert!(ended.now_or_never().is_some(), "after {end:?}");
            assert!(
                ends.has_changed()
                    .assured("the lifecycle keeps its notifications"),
                "after {end:?}"
            );
            // The next pause starts without a hold.
            install_test_domain_status(&runtime, &domain, DomainStatus::Paused);
            assert!(!lifecycle.is_held_for_capture(), "after {end:?}");
        }
    }

    /// Retrying emitters rest only while a stop or node save confirms rest (or once the domain has
    /// stopped), and resume automatically when a stop is called off or a new generation starts.
    #[test]
    fn stopping_emitters_rest_during_confirmation_and_resume_on_cancel_or_start() {
        let runtime = Runtime::new();
        let domain = domain("orders");
        install_test_domain_status(&runtime, &domain, DomainStatus::Running);
        let lifecycle = runtime
            .domain_clock_lifecycle(&domain)
            .assured("the domain owns a clock lifecycle");
        let clock = lifecycle.bind().assured("the running domain binds a clock");
        let mut follower = clock.follow_emitters_rest();
        assert!(!*follower.borrow_and_update());

        // Resting is ignored while the domain is not stopping.
        lifecycle.note_stopping_emitters(StoppingEmitters::Rest);
        assert!(!clock.emitters_rest());

        // Entering Stopping lets retries run until confirmation rests them.
        install_test_domain_status(&runtime, &domain, DomainStatus::Stopping);
        assert!(!clock.emitters_rest());
        lifecycle.note_stopping_emitters(StoppingEmitters::Rest);
        assert!(clock.emitters_rest());
        assert!(
            follower
                .has_changed()
                .assured("the clock holds the emitters_rest sender")
        );
        assert!(*follower.borrow_and_update());

        // Returning to Release un-rests them.
        lifecycle.note_stopping_emitters(StoppingEmitters::RunOn);
        assert!(!clock.emitters_rest());
        assert!(!*follower.borrow_and_update());

        // Resting again and then cancelling STOP (Stopping -> Running) resumes them automatically.
        lifecycle.note_stopping_emitters(StoppingEmitters::Rest);
        assert!(clock.emitters_rest());
        install_test_domain_status(&runtime, &domain, DomainStatus::Running);
        assert!(!clock.emitters_rest());
        assert!(!*follower.borrow_and_update());

        // A Stopped domain always rests emitters, and the next START (new generation) resumes them.
        install_test_domain_status(&runtime, &domain, DomainStatus::Stopped);
        assert!(clock.emitters_rest());
        let mut started = unpaced_domain_state("orders");
        started.status = DomainStatus::Running;
        started.start_version += 1;
        runtime.sync_domains(&BTreeMap::from([(domain.clone(), started)]));
        assert!(!lifecycle.emitters_rest());

        // A saving node keeps the rest mark across revisions.
        lifecycle.mark_node_saving(DomainStopping::EveryNode);
        lifecycle.note_stopping_emitters(StoppingEmitters::Rest);
        assert!(lifecycle.emitters_rest());
        install_test_domain_status(&runtime, &domain, DomainStatus::Running);
        assert!(lifecycle.emitters_rest());
    }

    /// The clock of a paused domain can lose its authority and get a new one. That replaces what the
    /// clock reads and not the pause, so the hold goes on.
    #[test]
    fn a_new_clock_authority_ends_no_hold() {
        let lifecycle = DomainClockLifecycle::new(domain("captured"));
        let mut state = paced_domain_state("captured");
        state.status = DomainStatus::Paused;
        state.clock = Some(nervix_models::DomainClockState::new(
            Timestamp::now(),
            Timestamp::from_unix_nanos(0),
            nervix_models::DomainTimeRate::ONE,
        ));
        lifecycle.synchronize(&state, &test_domain_clock_authority());
        lifecycle.hold_for_capture();

        for authority in [
            nervix_models::DomainClockAuthority::initial(),
            test_domain_clock_authority(),
        ] {
            lifecycle.synchronize(&state, &authority);
            assert!(lifecycle.is_held_for_capture(), "after {authority:?}");
        }
    }

    /// Units rest until a later step of the drain lets them run on, or until the pause ends, however
    /// it ends. Nothing else that happens during the pause ends their rest.
    #[test]
    fn units_rest_until_they_are_let_run_on_or_the_pause_ends() {
        for end in [
            PauseEnd::Status(DomainStatus::Running),
            PauseEnd::Status(DomainStatus::Stopping),
            PauseEnd::Status(DomainStatus::Stopped),
            PauseEnd::DomainRemoved,
        ] {
            let runtime = Runtime::new();
            let domain = domain("resting");
            install_test_domain_status(&runtime, &domain, DomainStatus::Paused);
            let lifecycle = runtime
                .domain_clock_lifecycle(&domain)
                .assured("the paused domain owns its lifecycle");
            assert!(
                !lifecycle.units_rest(),
                "a pause alone puts no unit to rest"
            );

            lifecycle.note_paused_units(PausedUnits::Rest);
            lifecycle.hold_for_capture();
            lifecycle.mark_node_saving(DomainStopping::ThisNode);
            install_test_domain_status(&runtime, &domain, DomainStatus::Paused);
            assert!(lifecycle.units_rest());
            lifecycle.note_paused_units(PausedUnits::RunOn);
            assert!(!lifecycle.units_rest());
            assert!(
                lifecycle.is_held_for_capture(),
                "the capture holds the domain whatever its units do"
            );

            lifecycle.note_paused_units(PausedUnits::Rest);
            match &end {
                PauseEnd::Status(status) => {
                    install_test_domain_status(&runtime, &domain, status.clone());
                }
                PauseEnd::DomainRemoved => runtime.sync_domains(&BTreeMap::new()),
            }
            assert!(!lifecycle.units_rest(), "after {end:?}");
            // A step that begins only now is about a pause that is over.
            lifecycle.note_paused_units(PausedUnits::Rest);
            assert!(!lifecycle.units_rest(), "after {end:?}");
            // The next pause starts with units that run on.
            install_test_domain_status(&runtime, &domain, DomainStatus::Paused);
            assert!(!lifecycle.units_rest(), "after {end:?}");
        }
    }

    /// A backup that gave its cut up has ended the pause, so a capture that only begins then holds
    /// nothing. A node that no longer has the domain says so.
    #[test]
    fn a_capture_holds_only_a_paused_domain() {
        let runtime = Runtime::new();
        let domain = domain("captured");
        install_test_domain_status(&runtime, &domain, DomainStatus::Running);
        let lifecycle = runtime
            .domain_clock_lifecycle(&domain)
            .assured("the running domain owns its lifecycle");

        runtime
            .hold_domain_for_capture(&domain)
            .assured("this node has the domain");

        assert!(!lifecycle.is_held_for_capture());
        assert!(lifecycle.capture_hold_ended().now_or_never().is_some());
        runtime.sync_domains(&BTreeMap::new());
        assert!(matches!(
            runtime
                .hold_domain_for_capture(&domain)
                .err()
                .assured("this node no longer has the domain")
                .current_context(),
            DomainClockAccessError::Missing { .. }
        ));
    }

    /// Stop confirmation rests timed units across Stopping and Stopped (including on a lagging
    /// follower that has not applied Stopping yet), and clears on a cancelled stop or a new START
    /// generation. Stale confirmations after a cancel or once Stopped are ignored.
    #[test]
    fn stopping_units_rest_across_stop_and_clear_on_cancel_or_start() {
        let lifecycle = DomainClockLifecycle::new(domain("stopping"));
        let authority = test_domain_clock_authority();
        let state_of = |status, start_version| {
            let mut state = unpaced_domain_state("stopping");
            state.status = status;
            state.start_version = start_version;
            state
        };

        lifecycle.synchronize_at_revision(5, &state_of(DomainStatus::Running, 1), &authority);
        assert!(!lifecycle.units_rest());
        assert_eq!(lifecycle.stop_units_rest(), None);

        // Lagging follower still at Running rev 5 receives Confirm for a stop that began at rev 10.
        lifecycle.note_stopping_units_rest(10);
        assert!(lifecycle.units_rest());
        assert_eq!(lifecycle.stop_units_rest(), Some(10));

        // An unrelated earlier Running revision (< 10) keeps the rest mark intact.
        lifecycle.synchronize_at_revision(6, &state_of(DomainStatus::Running, 1), &authority);
        assert!(lifecycle.units_rest());
        assert_eq!(lifecycle.stop_units_rest(), Some(10));

        // Applying Stopping (rev 10) and Stopped (rev 11, same generation) keeps branch expiry held.
        lifecycle.synchronize_at_revision(10, &state_of(DomainStatus::Stopping, 1), &authority);
        assert!(lifecycle.units_rest());
        lifecycle.synchronize_at_revision(11, &state_of(DomainStatus::Stopped, 1), &authority);
        assert!(lifecycle.units_rest());
        assert_eq!(lifecycle.stop_units_rest(), Some(10));

        // START advances the generation and clears stop rest.
        lifecycle.synchronize_at_revision(12, &state_of(DomainStatus::Running, 2), &authority);
        assert!(!lifecycle.units_rest());
        assert_eq!(lifecycle.stop_units_rest(), None);

        // A cancelled stop returns to Running at rev 21 >= 20, clearing stop rest and rejecting
        // stale confirmations from rev 20.
        lifecycle.synchronize_at_revision(20, &state_of(DomainStatus::Stopping, 2), &authority);
        lifecycle.note_stopping_units_rest(20);
        assert!(lifecycle.units_rest());
        lifecycle.synchronize_at_revision(21, &state_of(DomainStatus::Running, 2), &authority);
        assert!(!lifecycle.units_rest());
        assert_eq!(lifecycle.stop_units_rest(), None);
        lifecycle.note_stopping_units_rest(20);
        assert!(
            !lifecycle.units_rest(),
            "a stale confirmation from a cancelled stop must not rest units"
        );

        // A stopped domain ignores late stop-rest notes.
        lifecycle.synchronize_at_revision(22, &state_of(DomainStatus::Stopped, 2), &authority);
        lifecycle.note_stopping_units_rest(25);
        assert!(!lifecycle.units_rest());
    }

    /// Saving rest takes effect only once the node is saving, survives later committed revisions,
    /// and clears only if the domain leaves the node.
    #[test]
    fn saving_units_rest_only_when_node_is_saving_and_survives_committed_revisions() {
        let lifecycle = DomainClockLifecycle::new(domain("saving"));
        let authority = test_domain_clock_authority();
        let state_of = |status, start_version| {
            let mut state = unpaced_domain_state("saving");
            state.status = status;
            state.start_version = start_version;
            state
        };

        lifecycle.synchronize_at_revision(1, &state_of(DomainStatus::Running, 1), &authority);
        lifecycle.note_saving_units_rest();
        assert!(!lifecycle.saving_units_rest());
        assert!(!lifecycle.units_rest());

        lifecycle.mark_node_saving(DomainStopping::ThisNode);
        lifecycle.note_saving_units_rest();
        assert!(lifecycle.saving_units_rest());
        assert!(lifecycle.units_rest());

        for (revision, status, generation) in [
            (2, DomainStatus::Running, 1),
            (3, DomainStatus::Stopping, 1),
            (4, DomainStatus::Stopped, 1),
            (5, DomainStatus::Running, 2),
        ] {
            lifecycle.synchronize_at_revision(revision, &state_of(status, generation), &authority);
            assert!(
                lifecycle.saving_units_rest() && lifecycle.units_rest(),
                "rev {revision} must not wake a saving node's rested units"
            );
        }

        lifecycle.mark_missing();
        assert!(!lifecycle.saving_units_rest());
        assert!(!lifecycle.units_rest());
    }
}
