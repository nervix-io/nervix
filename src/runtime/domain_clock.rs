//! Runtime adapters for validated domain-clock mappings and progress delivery.
//!
//! Layer: data plane.
//!
//! - **Owns.** Installing committed mappings, observing progress, following installations for
//!   client attachments, and adapting clock arithmetic to runtime lifecycle decisions.
//! - **Depends on.** Vocabulary clock models and branch-local runtime state.
//! - **Must not know.** Plexus parsing, consensus decisions or clock-authority selection.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "clock bindings are resolved when a domain, task or branch is installed"
    )
)]

use std::time::Duration;

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::physical_time::{PhysicalDeadlineCapability, actual_utc_now};
#[cfg(test)]
use nervix_models::DomainTick;
use nervix_models::{
    DomainAdmissionWindow, DomainClockAuthority, DomainClockObservation, DomainClockObservedState,
    DomainClockPeriod, DomainClockProgress, DomainClockSkew, DomainClockState,
    DomainClockTickObservation, DomainName, DomainPace, DomainState, PacedDomainClock, Timestamp,
};
// Shuttle schedules around the watermark's atomic maximum, so a read can be preempted between
// loading its publication and raising the watermark published with it.
use nervix_primitives::sync::atomic::{AtomicI64, Ordering};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{Arc, CancellationToken, StdArc, watch},
};
#[cfg(test)]
use nervix_wasm::WasmExecutionContext;
use thiserror::Error;

#[cfg(test)]
use super::VmExecutionContext;
use super::{ObservedDomainTick, Runtime};

#[path = "domain_lifecycle.rs"]
mod lifecycle;
pub(super) use lifecycle::{DomainStopping, DomainTaskState, PausedUnits, StoppingEmitters};
use lifecycle::{PauseNotes, PausedCapture};

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub(crate) enum DomainClockAccessError {
    #[error("domain '{domain}' is missing from this runtime")]
    Missing { domain: DomainName },
    #[error("domain '{domain}' clock generation {generation} is stopped")]
    Stopped { domain: DomainName, generation: u64 },
    #[error("domain '{domain}' clock generation {generation} is not installed")]
    Uninstalled { domain: DomainName, generation: u64 },
    #[error(
        "domain '{domain}' clock generation {bound_generation} is stale; current generation is \
         {current_generation}"
    )]
    StaleGeneration {
        domain: DomainName,
        bound_generation: u64,
        current_generation: u64,
    },
    #[error(
        "logical deadline for domain '{deadline_domain}' cannot be used by domain '{clock_domain}'"
    )]
    DeadlineDomainMismatch {
        clock_domain: DomainName,
        deadline_domain: DomainName,
    },
    #[error("domain '{domain}' clock arithmetic failed during {operation}")]
    Arithmetic {
        domain: DomainName,
        operation: DomainClockArithmetic,
    },
}

impl DomainClockAccessError {
    /// Whether the clock's generation stopped, as the stop of its domain ends it: the tasks bound
    /// to it end with it, which is no failure of theirs.
    pub(crate) fn is_stopped(&self) -> bool {
        matches!(self, Self::Stopped { .. })
    }

    /// Whether the clock is only missing until this node applies a later revision: it does not run
    /// the domain, the domain stopped, or its next start is not installed yet.
    pub(crate) fn ends_with_a_later_revision(&self) -> bool {
        match self {
            Self::Missing { .. }
            | Self::Stopped { .. }
            | Self::Uninstalled { .. }
            | Self::StaleGeneration { .. } => true,
            Self::DeadlineDomainMismatch { .. } | Self::Arithmetic { .. } => false,
        }
    }
}

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DomainClockArithmetic {
    #[error("logical-time projection")]
    Projection,
    #[error("logical-deadline conversion")]
    DeadlineConversion,
    #[error("cadence scheduling")]
    CadenceScheduling,
}

pub(in crate::runtime) type DomainClockAccessResult<T> = Result<T, Report<DomainClockAccessError>>;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DomainClockWaitError {
    #[error("domain '{domain}' clock became unavailable while waiting for a logical deadline")]
    Clock { domain: DomainName },
    #[error("domain '{domain}' logical deadline wait was cancelled")]
    Cancelled { domain: DomainName },
    #[error("domain '{domain}' physical deadline could not be scheduled")]
    PhysicalDeadline { domain: DomainName },
}

pub type DomainClockWaitResult<T> = Result<T, Report<DomainClockWaitError>>;

#[derive(Debug, Clone, PartialEq, Eq)]
enum DomainClockSource {
    Unpaced,
    Paced {
        mapping: DomainClockState,
        period: DomainClockPeriod,
        skew: DomainClockSkew,
    },
    /// The clock of a check: it reads exactly the instant the check holds it at, and moves only
    /// when the check holds it at another, whatever the time on the host. It paces nothing, so an
    /// observer and ingestion see it as unpaced.
    #[cfg(any(test, feature = "benchmarks"))]
    Held(Timestamp),
}

impl DomainClockSource {
    fn now(&self, domain: &DomainName, wall_now: Timestamp) -> DomainClockAccessResult<Timestamp> {
        match self {
            Self::Unpaced => Ok(wall_now),
            #[cfg(any(test, feature = "benchmarks"))]
            Self::Held(instant) => Ok(*instant),
            Self::Paced { mapping, .. } => mapping.logical_time_at(wall_now).change_context(
                DomainClockAccessError::Arithmetic {
                    domain: domain.clone(),
                    operation: DomainClockArithmetic::Projection,
                },
            ),
        }
    }

    fn physical_duration_until(
        &self,
        domain: &DomainName,
        current: Timestamp,
        target: Timestamp,
    ) -> DomainClockAccessResult<Duration> {
        match self {
            Self::Unpaced => Ok(target.duration_since(current).unwrap_or(Duration::ZERO)),
            // A held clock reaches `target` only when its check holds it there, and that replaces
            // the installation, which wakes every waiter. Until then a waiter reads it again after
            // the logical delta, as it reads an unpaced clock.
            #[cfg(any(test, feature = "benchmarks"))]
            Self::Held(_) => Ok(target.duration_since(current).unwrap_or(Duration::ZERO)),
            Self::Paced { mapping, .. } => mapping
                .wall_duration_until(current, target)
                .change_context(DomainClockAccessError::Arithmetic {
                    domain: domain.clone(),
                    operation: DomainClockArithmetic::DeadlineConversion,
                }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum DomainClockInstallation {
    Missing,
    Stopped {
        generation: u64,
    },
    Uninstalled {
        generation: u64,
    },
    Installed {
        generation: u64,
        source: DomainClockSource,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DomainClockBinding {
    Active,
    Passive,
}

impl DomainClockInstallation {
    const fn generation(&self) -> Option<u64> {
        match self {
            Self::Missing => None,
            Self::Stopped { generation }
            | Self::Uninstalled { generation }
            | Self::Installed { generation, .. } => Some(*generation),
        }
    }

    /// The generation bound handles can read through this installation, if it is readable.
    const fn installed_generation(&self) -> Option<u64> {
        match self {
            Self::Installed { generation, .. } => Some(*generation),
            Self::Missing | Self::Stopped { .. } | Self::Uninstalled { .. } => None,
        }
    }

    /// This installation as a client observes it, or `None` once the domain has left this node.
    fn observation(&self) -> Option<DomainClockObservation> {
        match self {
            Self::Missing => None,
            Self::Stopped { generation } => Some(DomainClockObservation {
                generation: *generation,
                state: DomainClockObservedState::Stopped,
            }),
            Self::Uninstalled { generation } => Some(DomainClockObservation {
                generation: *generation,
                state: DomainClockObservedState::Uninstalled,
            }),
            Self::Installed {
                generation,
                source: DomainClockSource::Unpaced,
            } => Some(DomainClockObservation {
                generation: *generation,
                state: DomainClockObservedState::Unpaced,
            }),
            #[cfg(any(test, feature = "benchmarks"))]
            Self::Installed {
                generation,
                source: DomainClockSource::Held(_),
            } => Some(DomainClockObservation {
                generation: *generation,
                state: DomainClockObservedState::Unpaced,
            }),
            Self::Installed {
                generation,
                source:
                    DomainClockSource::Paced {
                        mapping,
                        period,
                        skew,
                    },
            } => Some(DomainClockObservation {
                generation: *generation,
                state: DomainClockObservedState::Paced(PacedDomainClock {
                    period: *period,
                    skew: *skew,
                    mapping: mapping.clone(),
                }),
            }),
        }
    }
}

/// The latest time this node's reads have returned through the publications that share it.
///
/// Concurrent reads raise it with one atomic maximum instead of serializing on a lock. The cell
/// stores the signed Unix-nanosecond boundary form of a timestamp and accepts and returns only
/// typed timestamps.
#[derive(Debug)]
struct DomainClockReadWatermark {
    unix_nanos: AtomicI64,
}

impl DomainClockReadWatermark {
    /// Starts at the earliest representable timestamp, the identity of the maximum, so the first
    /// read returns its projection unchanged.
    fn new() -> Self {
        Self {
            unix_nanos: AtomicI64::new(i64::MIN),
        }
    }

    /// Raises the watermark to `projected` and returns the raised watermark.
    ///
    /// Every read that returned through this watermark before this call had already raised it to
    /// its own result, so the returned time is never earlier than any of those results.
    fn raise(&self, projected: Timestamp) -> Timestamp {
        let projected_nanos = projected.unix_nanos();
        let previous_nanos = self
            .unix_nanos
            .fetch_max(projected_nanos, Ordering::Relaxed);
        Timestamp::from_unix_nanos(previous_nanos.max(projected_nanos))
    }
}

/// One domain-clock installation as bound handles read it.
///
/// Every lifecycle change publishes a replacement whole. A read therefore loads one consistent
/// installation without taking a lock, and a replacement never alters a publication that an
/// in-flight read already holds.
#[derive(Debug)]
struct DomainClockPublication {
    task_state: Option<DomainTaskState>,
    /// The committed runtime revision whose lifecycle `task_state` came from, or `None` when a
    /// test synchronized the clock directly without a revision.
    revision: Option<u64>,
    /// Where the domain stops on account of the save of the node this clock runs on: nowhere while
    /// that node serves. A saving node never serves again, so every replacement keeps the mark.
    node_save: DomainStopping,
    /// Whether retrying emitters of this domain rest while a stop or node save confirms that the
    /// domain is quiet. Cleared automatically when a stop is called off or a new generation starts
    /// while the node is not saving.
    stop_emitters: StoppingEmitters,
    /// What this node notes about the domain's present pause. A replacement keeps the notes only
    /// with the same `task_state`, so they end with the pause.
    pause: PauseNotes,
    /// The `began_at_revision` of the stop whose confirmation put this domain's timed units to
    /// rest. Kept until the domain runs on at or after that revision, starts a new generation, or
    /// leaves this node.
    stop_units_rest: Option<u64>,
    /// Whether this node's save put this domain's timed units to rest. Kept for as long as the
    /// domain stays on this saving node.
    save_units_rest: bool,
    installation: DomainClockInstallation,
    /// Shared with a replacement only when that replacement keeps the same generation installed,
    /// so reads of that generation cannot decrease even when they race the replacement. Every
    /// other replacement starts a new watermark, which a read still holding an earlier publication
    /// cannot raise.
    watermark: Arc<DomainClockReadWatermark>,
}

impl DomainClockPublication {
    fn new(installation: DomainClockInstallation) -> Self {
        Self {
            task_state: None,
            revision: None,
            node_save: DomainStopping::Nowhere,
            stop_emitters: StoppingEmitters::RunOn,
            pause: PauseNotes::at_the_beginning(),
            stop_units_rest: None,
            save_units_rest: false,
            installation,
            watermark: Arc::new(DomainClockReadWatermark::new()),
        }
    }

    /// The publication that installs `installation` in place of this one, or `None` when this
    /// publication already installs it.
    fn successor(
        &self,
        installation: &DomainClockInstallation,
        task_state: &Option<DomainTaskState>,
        revision: Option<u64>,
    ) -> Option<Self> {
        let keeps_state = self.task_state == *task_state;
        let stop_units_rest = match (
            self.stop_units_rest,
            self.task_state.as_ref(),
            task_state.as_ref(),
        ) {
            (Some(began), Some(prev), Some(next)) if prev.generation == next.generation => {
                let keep = match next.status {
                    nervix_models::DomainStatus::Stopping
                    | nervix_models::DomainStatus::Stopped => true,
                    nervix_models::DomainStatus::Running | nervix_models::DomainStatus::Paused => {
                        revision.is_some_and(|applied| applied < began)
                    }
                };
                if keep { Some(began) } else { None }
            }
            _ => None,
        };
        let save_units_rest = self.save_units_rest && task_state.is_some();
        if self.installation == *installation
            && keeps_state
            && self.revision == revision
            && self.stop_units_rest == stop_units_rest
            && self.save_units_rest == save_units_rest
        {
            return None;
        }
        let pause = if keeps_state {
            self.pause
        } else {
            PauseNotes::at_the_beginning()
        };
        let keeps_stop_emitters = self.node_save != DomainStopping::Nowhere
            || matches!(
                (self.task_state.as_ref(), task_state.as_ref()),
                (
                    Some(DomainTaskState {
                        status: nervix_models::DomainStatus::Stopping
                            | nervix_models::DomainStatus::Stopped,
                        generation: prev_gen,
                        ..
                    }),
                    Some(DomainTaskState {
                        status: nervix_models::DomainStatus::Stopping
                            | nervix_models::DomainStatus::Stopped,
                        generation: next_gen,
                        ..
                    }),
                ) if prev_gen == next_gen
            );
        let stop_emitters = if keeps_stop_emitters {
            self.stop_emitters
        } else {
            StoppingEmitters::RunOn
        };
        if let Some(generation) = self.installation.installed_generation()
            && installation.installed_generation() == Some(generation)
        {
            return Some(Self {
                task_state: task_state.clone(),
                revision,
                node_save: self.node_save,
                stop_emitters,
                pause,
                stop_units_rest,
                save_units_rest,
                installation: installation.clone(),
                watermark: self.watermark.clone(),
            });
        }
        let mut successor = Self::new(installation.clone());
        successor.task_state = task_state.clone();
        successor.revision = revision;
        successor.node_save = self.node_save;
        successor.stop_emitters = stop_emitters;
        successor.pause = pause;
        successor.stop_units_rest = stop_units_rest;
        successor.save_units_rest = save_units_rest;
        Some(successor)
    }

    /// The publication that says where the domain stops on account of its node's save, or `None`
    /// when this publication already says so. It keeps the installation, so it shares the
    /// watermark.
    fn saving(&self, node_save: DomainStopping) -> Option<Self> {
        if self.node_save == node_save {
            return None;
        }
        Some(Self {
            task_state: self.task_state.clone(),
            revision: self.revision,
            node_save,
            stop_emitters: self.stop_emitters,
            pause: self.pause,
            stop_units_rest: self.stop_units_rest,
            save_units_rest: self.save_units_rest,
            installation: self.installation.clone(),
            watermark: self.watermark.clone(),
        })
    }

    /// The publication that records whether retrying emitters rest while this domain stops or its
    /// node saves, or `None` when this publication already says so or the domain is not stopping.
    fn resting_emitters(&self, stop_emitters: StoppingEmitters) -> Option<Self> {
        if stop_emitters == StoppingEmitters::Rest && self.stopping() == DomainStopping::Nowhere {
            return None;
        }
        if self.stop_emitters == stop_emitters {
            return None;
        }
        Some(Self {
            task_state: self.task_state.clone(),
            revision: self.revision,
            node_save: self.node_save,
            stop_emitters,
            pause: self.pause,
            stop_units_rest: self.stop_units_rest,
            save_units_rest: self.save_units_rest,
            installation: self.installation.clone(),
            watermark: self.watermark.clone(),
        })
    }

    /// The publication that marks this domain's timed units as resting for the stop that began at
    /// `began_at_revision`, or `None` when the stop is already noted, already ended, or already
    /// superseded by a newer revision. It keeps the installation, so it shares the watermark.
    pub(super) fn resting_for_stop(&self, began_at_revision: u64) -> Option<Self> {
        let state = self.task_state.as_ref()?;
        let eligible = match state.status {
            nervix_models::DomainStatus::Stopping => true,
            nervix_models::DomainStatus::Running | nervix_models::DomainStatus::Paused => self
                .revision
                .is_some_and(|applied| applied < began_at_revision),
            nervix_models::DomainStatus::Stopped => false,
        };
        if !eligible
            || self
                .stop_units_rest
                .is_some_and(|current| current >= began_at_revision)
        {
            return None;
        }
        Some(Self {
            task_state: self.task_state.clone(),
            revision: self.revision,
            node_save: self.node_save,
            stop_emitters: self.stop_emitters,
            pause: self.pause,
            stop_units_rest: Some(began_at_revision),
            save_units_rest: self.save_units_rest,
            installation: self.installation.clone(),
            watermark: self.watermark.clone(),
        })
    }

    /// The publication that marks this domain's timed units as resting for this node's save, or
    /// `None` when this node is not saving, the domain is absent, or the mark is already set. It
    /// keeps the installation, so it shares the watermark.
    pub(super) fn resting_for_save(&self) -> Option<Self> {
        if self.node_save == DomainStopping::Nowhere
            || self.task_state.is_none()
            || self.save_units_rest
        {
            return None;
        }
        Some(Self {
            task_state: self.task_state.clone(),
            revision: self.revision,
            node_save: self.node_save,
            stop_emitters: self.stop_emitters,
            pause: self.pause,
            stop_units_rest: self.stop_units_rest,
            save_units_rest: true,
            installation: self.installation.clone(),
            watermark: self.watermark.clone(),
        })
    }

    /// The publication that marks this one's paused domain as captured by its node from now on, or
    /// `None` when this publication already carries the mark or its domain is not paused.
    fn capturing(&self) -> Option<Self> {
        self.noting(PauseNotes {
            capture: PausedCapture::Begun,
            ..self.pause
        })
    }

    /// The publication that says what the units of this one's paused domain do on its node, or
    /// `None` when this publication already says so or its domain is not paused.
    fn with_units(&self, units: PausedUnits) -> Option<Self> {
        self.noting(PauseNotes {
            units,
            ..self.pause
        })
    }

    /// The publication with the notes `pause` about this one's paused domain, or `None` when it
    /// would change nothing or the domain is not paused. It keeps the installation, so it shares the
    /// watermark.
    fn noting(&self, pause: PauseNotes) -> Option<Self> {
        let paused = matches!(
            &self.task_state,
            Some(DomainTaskState {
                status: nervix_models::DomainStatus::Paused,
                ..
            })
        );
        if !paused || self.pause == pause {
            return None;
        }
        Some(Self {
            task_state: self.task_state.clone(),
            revision: self.revision,
            node_save: self.node_save,
            stop_emitters: self.stop_emitters,
            pause,
            stop_units_rest: self.stop_units_rest,
            save_units_rest: self.save_units_rest,
            installation: self.installation.clone(),
            watermark: self.watermark.clone(),
        })
    }
}

#[derive(Debug)]
struct DomainClockInner {
    domain: DomainName,
    published: ArcSwap<DomainClockPublication>,
    /// Wakes logical waiters after every published replacement.
    changes: watch::Sender<()>,
    /// Where the domain stops as the newest publication reads, for the tasks that follow it. A
    /// stop, its cancellation and a node's save replace no installation, so `changes` says nothing
    /// of them.
    stopping: watch::Sender<DomainStopping>,
    /// Whether retrying emitters of this domain rest on this node as the newest publication reads.
    emitters_rest: watch::Sender<bool>,
    /// Whether the domain's work comes to rest on this node (paused, stopping, stopped, or saving)
    /// as the newest publication reads.
    comes_to_rest: watch::Sender<bool>,
    /// Wakes whoever waits for the end of this node's capture of the paused domain, after the
    /// replacement that ended it.
    capture_ends: watch::Sender<()>,
}

/// The lifecycle owner for one domain clock on one runtime node.
///
/// Bound execution capabilities and lifecycle updates share this one allocation. Publishing an
/// installation therefore reaches every bound handle and wakes every waiter without copying a
/// mapping into task-local state.
#[derive(Debug, Clone)]
pub(crate) struct DomainClockLifecycle {
    inner: Arc<DomainClockInner>,
}

impl DomainClockLifecycle {
    pub(in crate::runtime) fn new(domain: DomainName) -> Self {
        let (changes, _) = watch::channel(());
        let (stopping, _) = watch::channel(DomainStopping::Nowhere);
        let (emitters_rest, _) = watch::channel(false);
        let (comes_to_rest, _) = watch::channel(false);
        let (capture_ends, _) = watch::channel(());
        let published = ArcSwap::from_pointee(DomainClockPublication::new(
            DomainClockInstallation::Missing,
        ));
        Self {
            inner: Arc::new(DomainClockInner {
                domain,
                published,
                changes,
                stopping,
                emitters_rest,
                comes_to_rest,
                capture_ends,
            }),
        }
    }

    #[cfg(any(test, feature = "benchmarks"))]
    pub(in crate::runtime) fn synchronize(
        &self,
        state: &DomainState,
        authority: &DomainClockAuthority,
    ) {
        self.synchronize_with_revision(None, state, authority);
    }

    pub(in crate::runtime) fn synchronize_at_revision(
        &self,
        revision: u64,
        state: &DomainState,
        authority: &DomainClockAuthority,
    ) {
        self.synchronize_with_revision(Some(revision), state, authority);
    }

    fn synchronize_with_revision(
        &self,
        revision: Option<u64>,
        state: &DomainState,
        authority: &DomainClockAuthority,
    ) {
        if let nervix_models::DomainStatus::Paused = state.status
            && let DomainPace::Paced { .. } = state.config.pace
            && state.clock.is_none()
            && authority.owner().is_some()
        {
            let published = self.inner.published.load();
            if matches!(
                &published.installation,
                DomainClockInstallation::Installed {
                    generation,
                    source: DomainClockSource::Paced { .. },
                } if *generation == state.start_version
            ) {
                let installation = published.installation.clone();
                drop(published);
                self.replace_with_task_state(
                    installation,
                    Some(DomainTaskState::from(state)),
                    revision,
                );
                return;
            }
        }

        let installation = match state.status {
            nervix_models::DomainStatus::Stopped => DomainClockInstallation::Stopped {
                generation: state.start_version,
            },
            // A stopping domain's clock runs on: the work in motion still reads its time until
            // the stop ends.
            nervix_models::DomainStatus::Running
            | nervix_models::DomainStatus::Paused
            | nervix_models::DomainStatus::Stopping => match state.config.pace {
                DomainPace::Unpaced => DomainClockInstallation::Installed {
                    generation: state.start_version,
                    source: DomainClockSource::Unpaced,
                },
                DomainPace::Paced { period, skew } => match (&state.clock, authority.owner()) {
                    (Some(mapping), Some(_)) => DomainClockInstallation::Installed {
                        generation: state.start_version,
                        source: DomainClockSource::Paced {
                            mapping: mapping.clone(),
                            period,
                            skew,
                        },
                    },
                    (None, _) | (_, None) => DomainClockInstallation::Uninstalled {
                        generation: state.start_version,
                    },
                },
            },
        };
        self.replace_with_task_state(installation, Some(DomainTaskState::from(state)), revision);
    }

    #[cfg(test)]
    pub(in crate::runtime) fn install_paced(&self, generation: u64, mapping: DomainClockState) {
        self.replace(DomainClockInstallation::Installed {
            generation,
            source: DomainClockSource::Paced {
                mapping,
                period: "1s".parse().assured("one second is a valid fixture period"),
                skew: DomainClockSkew::ZERO,
            },
        });
    }

    /// Holds the installed generation's clock at `instant`: from now on it reads exactly the instant
    /// a check last held it at. Holding it at another instant replaces the installation, which
    /// wakes every task waiting on the clock. The generation keeps its read watermark, so a check
    /// holds it no earlier than it was last read.
    #[cfg(test)]
    pub(in crate::runtime) fn hold(&self, instant: Timestamp) {
        let generation = self
            .inner
            .published
            .load()
            .installation
            .installed_generation()
            .assured("a check holds the clock of a domain its node has installed");
        self.replace(DomainClockInstallation::Installed {
            generation,
            source: DomainClockSource::Held(instant),
        });
    }

    /// Installs generation one with its clock held at `instant`, for a check that needs nothing else
    /// of the clock's domain.
    #[cfg(any(test, feature = "benchmarks"))]
    pub(in crate::runtime) fn install_held(&self, instant: Timestamp) {
        self.replace(DomainClockInstallation::Installed {
            generation: 1,
            source: DomainClockSource::Held(instant),
        });
    }

    #[cfg(test)]
    pub(in crate::runtime) fn stop(&self, generation: u64) {
        self.replace(DomainClockInstallation::Stopped { generation });
    }

    /// The receivers this clock's replacements wake: one for every logical deadline a bound handle
    /// is waiting for, and one for every observer.
    #[cfg(test)]
    pub(in crate::runtime) fn notification_receivers(&self) -> usize {
        self.inner.changes.receiver_count()
    }

    pub(in crate::runtime) fn mark_missing(&self) {
        self.replace_with_task_state(DomainClockInstallation::Missing, None, None);
    }

    /// Marks where the domain stops on account of this node's save, whatever its committed status:
    /// nowhere while the node serves. No later replacement withdraws the mark. A node that saves
    /// what it holds marks its clocks again when other nodes take the domain up or let it go.
    pub(in crate::runtime) fn mark_node_saving(&self, stopping: DomainStopping) {
        self.mark(|publication| publication.saving(stopping));
    }

    /// Publishes the marked form `marked` gives of the current publication, unless it gives none.
    /// A mark changes neither the installation nor the domain's state, so only the followers of
    /// where the domain stops can hear of it.
    fn mark(&self, marked: impl Fn(&DomainClockPublication) -> Option<DomainClockPublication>) {
        loop {
            let current = self.inner.published.load();
            let Some(successor) = marked(&current) else {
                return;
            };
            let previous = self
                .inner
                .published
                .compare_and_swap(&*current, StdArc::new(successor));
            if StdArc::ptr_eq(&*previous, &*current) {
                break;
            }
        }
        self.announce_stopping();
    }

    /// Tells the tasks that follow it where the domain stops, as this node's clock reads now.
    ///
    /// Every announcement reads the publication while it holds the channel's lock. So whichever of
    /// two racing replacements announces last announces the newer publication, and the followers end
    /// with what the clock reads.
    fn announce_stopping(&self) {
        self.inner.stopping.send_if_modified(|announced| {
            let stopping = self.inner.published.load().stopping();
            if *announced == stopping {
                return false;
            }
            *announced = stopping;
            true
        });
        self.inner.emitters_rest.send_if_modified(|announced| {
            let resting = self.inner.published.load().emitters_rest();
            if *announced == resting {
                return false;
            }
            *announced = resting;
            true
        });
        self.inner.comes_to_rest.send_if_modified(|announced| {
            let resting = self.inner.published.load().comes_to_rest();
            if *announced == resting {
                return false;
            }
            *announced = resting;
            true
        });
    }

    pub(in crate::runtime) fn bind(&self) -> DomainClockAccessResult<DomainClock> {
        self.bind_for(DomainClockBinding::Active)
    }

    /// Starts following this clock's installation for a client attachment.
    ///
    /// The observer subscribes to the lifecycle notification before its first read, so a
    /// replacement published after that read always wakes it.
    fn observe(
        &self,
        progress_owner: watch::Sender<Option<ObservedDomainTick>>,
    ) -> DomainClockObserver {
        DomainClockObserver {
            changes: self.inner.changes.subscribe(),
            progress: progress_owner.subscribe(),
            _progress_owner: progress_owner,
            inner: self.inner.clone(),
        }
    }

    /// Binds the generation carried by a passive execution for a stopped domain.
    ///
    /// Passive executions own model and routing state but run no domain work. Their clock handle
    /// therefore preserves domain and generation identity while every attempted read continues to
    /// return the typed `Stopped` outcome.
    pub(super) fn bind_passive(&self) -> DomainClockAccessResult<DomainClock> {
        self.bind_for(DomainClockBinding::Passive)
    }

    fn bind_for(&self, binding: DomainClockBinding) -> DomainClockAccessResult<DomainClock> {
        let published = self.inner.published.load();
        let generation = match published.installation {
            DomainClockInstallation::Missing => {
                return Err(Report::new(DomainClockAccessError::Missing {
                    domain: self.inner.domain.clone(),
                }));
            }
            DomainClockInstallation::Stopped { generation }
                if binding == DomainClockBinding::Active =>
            {
                return Err(Report::new(DomainClockAccessError::Stopped {
                    domain: self.inner.domain.clone(),
                    generation,
                }));
            }
            DomainClockInstallation::Stopped { generation } => generation,
            DomainClockInstallation::Uninstalled { generation } => {
                return Err(Report::new(DomainClockAccessError::Uninstalled {
                    domain: self.inner.domain.clone(),
                    generation,
                }));
            }
            DomainClockInstallation::Installed { generation, .. } => generation,
        };
        Ok(DomainClock {
            inner: self.inner.clone(),
            generation,
        })
    }

    /// Publishes `installation` unless it is already the published installation.
    ///
    /// The successor is derived from the publication it replaces and stored only while that
    /// publication is still current, so an unchanged installation wakes no waiter and a watermark
    /// is shared only across the replacement it was derived for.
    #[cfg(any(test, feature = "benchmarks"))]
    fn replace(&self, installation: DomainClockInstallation) {
        let current = self.inner.published.load();
        let task_state = current.task_state.clone();
        let revision = current.revision;
        drop(current);
        self.replace_with_task_state(installation, task_state, revision);
    }

    fn replace_with_task_state(
        &self,
        installation: DomainClockInstallation,
        task_state: Option<DomainTaskState>,
        revision: Option<u64>,
    ) {
        let (installation_changed, capture_ended) = loop {
            let current = self.inner.published.load();
            let Some(successor) = current.successor(&installation, &task_state, revision) else {
                return;
            };
            let capture_ended = successor.pause.capture != current.pause.capture;
            let previous = self
                .inner
                .published
                .compare_and_swap(&*current, StdArc::new(successor));
            if StdArc::ptr_eq(&*previous, &*current) {
                break (current.installation != installation, capture_ended);
            }
        };
        if installation_changed {
            self.inner.changes.send_replace(());
        }
        if capture_ended {
            self.inner.capture_ends.send_replace(());
        }
        self.announce_stopping();
    }
}

/// Follows the installation one domain clock publishes on this node, for a client attachment.
///
/// It reads the publication bound handles read and subscribes to installation and progress
/// notifications before its first read. An installation observation is the generation and
/// committed mapping; a tick observation adds a snapshot of this node's logical reading.
#[derive(Debug)]
pub(crate) struct DomainClockObserver {
    inner: Arc<DomainClockInner>,
    changes: watch::Receiver<()>,
    progress: watch::Receiver<Option<ObservedDomainTick>>,
    /// Keeps the notification channel open after the runtime removes this domain entry; the
    /// lifecycle's missing publication then wakes delivery to end the attachment.
    _progress_owner: watch::Sender<Option<ObservedDomainTick>>,
}

impl DomainClockObserver {
    /// The installation this node publishes now, or `None` once the domain has left this node.
    pub(crate) fn current(&self) -> Option<DomainClockObservation> {
        let published = self.inner.published.load();
        published.installation.observation()
    }

    /// Resolves once the published installation has been replaced since the observer was created
    /// or last woke. Several replacements between two waits wake it once, so a caller that reads
    /// [`Self::current`] afterwards sees the newest.
    #[cfg(test)]
    pub(crate) async fn changed(&mut self) {
        self.changes
            .changed()
            .await
            .assured("the observer holds the lifecycle that owns the notification sender");
    }

    /// The newest accepted tick of the installed paced generation, with a fresh reading from
    /// this node. A concurrent installation change makes the snapshot unavailable here; the
    /// delivery owner re-reads the installation before sending any tick.
    pub(crate) fn current_tick(&self) -> Option<DomainClockTickObservation> {
        let tick = self.progress.borrow().clone()?;
        let clock = self.current()?;
        if tick.generation != clock.generation
            || !matches!(clock.state, DomainClockObservedState::Paced(_))
        {
            return None;
        }
        let bound = DomainClock {
            inner: self.inner.clone(),
            generation: tick.generation,
        };
        let Ok(snapshot) = bound.snapshot() else {
            return None;
        };
        Some(DomainClockTickObservation {
            generation: tick.generation,
            tick_id: tick.tick_id,
            logical_boundary: tick.logical_boundary,
            authority_utc: tick.authority_utc,
            serving_logical: snapshot.now(),
        })
    }

    /// Wakes on either an installation or accepted progress change.
    pub(crate) async fn any_changed(&mut self) {
        nervix_primitives::select! {
            changed = self.changes.changed() => {
                changed.assured("the observer holds the clock lifecycle sender");
            }
            changed = self.progress.changed() => {
                changed.assured("the observer holds the runtime progress sender");
            }
        }
    }
}

/// A clock capability bound to one domain and one installed lifecycle generation.
#[derive(Debug, Clone)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "running tasks read their retained domain clock and execution snapshot"
    )
)]
pub struct DomainClock {
    inner: Arc<DomainClockInner>,
    generation: u64,
}

impl DomainClock {
    pub(in crate::runtime) fn snapshot(&self) -> DomainClockAccessResult<DomainExecutionSnapshot> {
        let published = self.inner.published.load();
        let source = self.source(&published.installation)?;
        self.observe(source, &published.watermark)
    }

    /// Projects actual UTC through a source validated for this handle's generation and raises the
    /// watermark published with that source to the projection.
    fn observe(
        &self,
        source: &DomainClockSource,
        watermark: &DomainClockReadWatermark,
    ) -> DomainClockAccessResult<DomainExecutionSnapshot> {
        let wall_now = actual_utc_now();
        let projected = source.now(&self.inner.domain, wall_now)?;
        let now = watermark.raise(projected);
        Ok(DomainExecutionSnapshot {
            generation: self.generation,
            now,
        })
    }

    fn ingestion_snapshot_from(
        &self,
        published: &DomainClockPublication,
    ) -> DomainClockAccessResult<DomainIngestionSnapshot> {
        let source = self.source(&published.installation)?;
        let snapshot = self.observe(source, &published.watermark)?;
        let window = match source {
            DomainClockSource::Unpaced => None,
            #[cfg(any(test, feature = "benchmarks"))]
            DomainClockSource::Held(_) => None,
            DomainClockSource::Paced {
                mapping,
                period,
                skew,
            } => Some(
                DomainAdmissionWindow::reached(
                    mapping.logical_start(),
                    snapshot.now(),
                    *period,
                    *skew,
                )
                .assured(
                    "a projected, nondecreasing clock read never precedes its generation's origin",
                ),
            ),
        };
        Ok(DomainIngestionSnapshot { snapshot, window })
    }

    /// Subscribes to the replacements of this clock's installation. A caller marks the subscription
    /// seen before it reads the clock, so a replacement after that read wakes it.
    pub(in crate::runtime) fn subscribe_changes(&self) -> watch::Receiver<()> {
        self.inner.changes.subscribe()
    }

    pub(in crate::runtime) fn deadline_at(&self, due_at: Timestamp) -> LogicalDeadline {
        LogicalDeadline {
            domain: self.inner.domain.clone(),
            generation: self.generation,
            due_at,
        }
    }

    pub(super) fn deadline_reached(
        &self,
        deadline: &LogicalDeadline,
        snapshot: &DomainExecutionSnapshot,
    ) -> DomainClockAccessResult<bool> {
        self.revalidate()?;
        if deadline.domain != self.inner.domain {
            return Err(Report::new(
                DomainClockAccessError::DeadlineDomainMismatch {
                    clock_domain: self.inner.domain.clone(),
                    deadline_domain: deadline.domain.clone(),
                },
            ));
        }
        if deadline.generation != self.generation {
            return Err(Report::new(DomainClockAccessError::StaleGeneration {
                domain: self.inner.domain.clone(),
                bound_generation: deadline.generation,
                current_generation: self.generation,
            }));
        }
        if snapshot.generation != self.generation {
            return Err(Report::new(DomainClockAccessError::StaleGeneration {
                domain: self.inner.domain.clone(),
                bound_generation: snapshot.generation,
                current_generation: self.generation,
            }));
        }
        Ok(snapshot.now >= deadline.due_at)
    }

    pub(in crate::runtime) fn physical_duration_until(
        &self,
        current: Timestamp,
        target: Timestamp,
    ) -> DomainClockAccessResult<Duration> {
        let published = self.inner.published.load();
        let source = self.source(&published.installation)?;
        source.physical_duration_until(&self.inner.domain, current, target)
    }

    fn revalidate(&self) -> DomainClockAccessResult<()> {
        let published = self.inner.published.load();
        self.source(&published.installation)?;
        Ok(())
    }

    pub async fn wait_until(
        &self,
        deadline: LogicalDeadline,
        cancellation: &CancellationToken,
    ) -> DomainClockWaitResult<LogicalDeadlineReached> {
        if deadline.domain != self.inner.domain {
            return Err(Report::new(DomainClockAccessError::DeadlineDomainMismatch {
                clock_domain: self.inner.domain.clone(),
                deadline_domain: deadline.domain,
            })
            .change_context(DomainClockWaitError::Clock {
                domain: self.inner.domain.clone(),
            }));
        }
        if deadline.generation != self.generation {
            return Err(Report::new(DomainClockAccessError::StaleGeneration {
                domain: self.inner.domain.clone(),
                bound_generation: deadline.generation,
                current_generation: self.generation,
            })
            .change_context(DomainClockWaitError::Clock {
                domain: self.inner.domain.clone(),
            }));
        }

        let mut changes = self.inner.changes.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            let snapshot = self
                .snapshot()
                .change_context(DomainClockWaitError::Clock {
                    domain: self.inner.domain.clone(),
                })?;
            if snapshot.now >= deadline.due_at {
                return Ok(LogicalDeadlineReached {
                    due_at: deadline.due_at,
                    snapshot,
                });
            }
            let duration = self
                .physical_duration_until(snapshot.now, deadline.due_at)
                .change_context(DomainClockWaitError::Clock {
                    domain: self.inner.domain.clone(),
                })?;
            let physical_time = PhysicalDeadlineCapability::operational();
            let physical = physical_time.after(duration).change_context(
                DomainClockWaitError::PhysicalDeadline {
                    domain: self.inner.domain.clone(),
                },
            )?;
            nervix_primitives::select! {
                _ = nervix_primitives::declare_timer!(deadline, "Wakes when the domain clock reaches the caller's logical deadline", physical_time.wait_until(physical)) => {}
                changed = changes.changed() => {
                    changed.assured(
                        "the bound clock holds its lifecycle notification sender for every waiter",
                    );
                }
                _ = cancellation.cancelled() => {
                    return Err(Report::new(DomainClockWaitError::Cancelled {
                        domain: self.inner.domain.clone(),
                    }));
                }
            }
        }
    }

    /// Validates an installation for this handle's generation and borrows its source.
    fn source<'installation>(
        &self,
        installation: &'installation DomainClockInstallation,
    ) -> DomainClockAccessResult<&'installation DomainClockSource> {
        if let Some(current_generation) = installation.generation()
            && current_generation != self.generation
        {
            return Err(Report::new(DomainClockAccessError::StaleGeneration {
                domain: self.inner.domain.clone(),
                bound_generation: self.generation,
                current_generation,
            }));
        }
        match installation {
            DomainClockInstallation::Missing => Err(Report::new(DomainClockAccessError::Missing {
                domain: self.inner.domain.clone(),
            })),
            DomainClockInstallation::Stopped { generation } => {
                Err(Report::new(DomainClockAccessError::Stopped {
                    domain: self.inner.domain.clone(),
                    generation: *generation,
                }))
            }
            DomainClockInstallation::Uninstalled { generation } => {
                Err(Report::new(DomainClockAccessError::Uninstalled {
                    domain: self.inner.domain.clone(),
                    generation: *generation,
                }))
            }
            DomainClockInstallation::Installed { source, .. } => Ok(source),
        }
    }
}

/// The installation a scenario withdrew from a bound clock, which installing it again restores.
#[cfg(feature = "testing")]
#[derive(Debug)]
pub(crate) struct WithdrawnDomainClock {
    lifecycle: DomainClockLifecycle,
    installation: DomainClockInstallation,
}

#[cfg(feature = "testing")]
impl DomainClock {
    /// Publishes this clock's domain as uninstalled at the bound generation, as a paced domain
    /// whose clock authority is unassigned reads, and answers the installation it replaced. The
    /// replacement wakes every task waiting on the clock, and none of them can read it meanwhile.
    pub(crate) fn withdraw_for_test(&self) -> WithdrawnDomainClock {
        let lifecycle = DomainClockLifecycle {
            inner: self.inner.clone(),
        };
        let published = self.inner.published.load();
        let installation = published.installation.clone();
        let task_state = published.task_state.clone();
        let revision = published.revision;
        drop(published);
        lifecycle.replace_with_task_state(
            DomainClockInstallation::Uninstalled {
                generation: self.generation,
            },
            task_state,
            revision,
        );
        WithdrawnDomainClock {
            lifecycle,
            installation,
        }
    }
}

#[cfg(feature = "testing")]
impl WithdrawnDomainClock {
    /// Installs the withdrawn installation again, which wakes every task waiting on the clock.
    pub(crate) fn install_again(self) {
        let published = self.lifecycle.inner.published.load();
        let task_state = published.task_state.clone();
        let revision = published.revision;
        drop(published);
        self.lifecycle
            .replace_with_task_state(self.installation, task_state, revision);
    }
}

/// Delivery time and admission boundaries captured together from one installed generation.
pub(super) struct DomainIngestionSnapshot {
    pub(super) snapshot: DomainExecutionSnapshot,
    pub(super) window: Option<DomainAdmissionWindow>,
}

/// The time value handed to one VM or WASM invocation after its clock generation is validated.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "running tasks read their retained domain clock and execution snapshot"
    )
)]
pub(crate) struct DomainExecutionSnapshot {
    generation: u64,
    now: Timestamp,
}

impl DomainExecutionSnapshot {
    #[cfg(test)]
    pub(in crate::runtime) const fn generation(&self) -> u64 {
        self.generation
    }

    pub(crate) const fn now(&self) -> Timestamp {
        self.now
    }

    #[cfg(test)]
    pub(in crate::runtime) fn vm_context(&self) -> VmExecutionContext {
        VmExecutionContext {
            now: self.now,
            injector: None,
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) const fn wasm_context(&self) -> WasmExecutionContext {
        WasmExecutionContext::new(self.now)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalDeadline {
    domain: DomainName,
    generation: u64,
    due_at: Timestamp,
}

impl LogicalDeadline {
    pub(super) const fn due_at(&self) -> Timestamp {
        self.due_at
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalDeadlineReached {
    due_at: Timestamp,
    snapshot: DomainExecutionSnapshot,
}

#[cfg(test)]
impl LogicalDeadlineReached {
    pub(in crate::runtime) const fn due_at(&self) -> Timestamp {
        self.due_at
    }

    pub(in crate::runtime) const fn snapshot(&self) -> &DomainExecutionSnapshot {
        &self.snapshot
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DomainCadenceStart {
    Immediate,
    AfterInterval,
}

/// Where the cadence of a polled ingestor starts, as its entity declares its first poll.
impl From<nervix_models::FirstPoll> for DomainCadenceStart {
    fn from(first: nervix_models::FirstPoll) -> Self {
        match first {
            nervix_models::FirstPoll::Immediate => Self::Immediate,
            nervix_models::FirstPoll::AfterOnePeriod => Self::AfterInterval,
        }
    }
}

/// One occurrence on a domain-bound recurring schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DomainCadenceOccurrence {
    due_at: Timestamp,
}

impl DomainCadenceOccurrence {
    pub(super) const fn due_at(&self) -> Timestamp {
        self.due_at
    }
}

/// A recurring logical schedule bound to one installed domain-clock generation.
#[derive(Debug)]
pub(super) struct DomainCadence {
    clock: DomainClock,
    interval: DomainClockPeriod,
    next_due_at: Timestamp,
}

impl DomainCadence {
    fn new(
        clock: DomainClock,
        interval: DomainClockPeriod,
        start: DomainCadenceStart,
    ) -> DomainClockAccessResult<Self> {
        let snapshot = clock.snapshot()?;
        let next_due_at = match start {
            DomainCadenceStart::Immediate => snapshot.now(),
            DomainCadenceStart::AfterInterval => snapshot
                .now()
                .checked_add(interval.as_duration())
                .change_context(DomainClockAccessError::Arithmetic {
                    domain: clock.inner.domain.clone(),
                    operation: DomainClockArithmetic::CadenceScheduling,
                })?,
        };
        Ok(Self {
            clock,
            interval,
            next_due_at,
        })
    }

    pub(super) const fn clock(&self) -> &DomainClock {
        &self.clock
    }

    /// Returns the newest due occurrence and advances directly to the first future boundary.
    pub(super) async fn next(
        &mut self,
        cancellation: &CancellationToken,
    ) -> DomainClockWaitResult<DomainCadenceOccurrence> {
        let domain = self.clock.inner.domain.clone();
        let snapshot = self
            .clock
            .snapshot()
            .change_context(DomainClockWaitError::Clock {
                domain: domain.clone(),
            })?;
        if let Some(occurrence) =
            self.take_due(snapshot)
                .change_context(DomainClockWaitError::Clock {
                    domain: domain.clone(),
                })?
        {
            return Ok(occurrence);
        }

        let reached = self
            .clock
            .wait_until(self.clock.deadline_at(self.next_due_at), cancellation)
            .await?;
        let occurrence = self
            .take_due(reached.snapshot)
            .change_context(DomainClockWaitError::Clock { domain })?
            .assured("a completed cadence wait returns a snapshot at or after its due boundary");
        Ok(occurrence)
    }

    fn take_due(
        &mut self,
        snapshot: DomainExecutionSnapshot,
    ) -> DomainClockAccessResult<Option<DomainCadenceOccurrence>> {
        if snapshot.now() < self.next_due_at {
            return Ok(None);
        }
        let elapsed = snapshot
            .now()
            .duration_since(self.next_due_at)
            .verified("this branch requires the cadence boundary to be reached");
        let interval_nanos = u128::from(self.interval.as_nanos());
        let elapsed_intervals = elapsed.as_nanos() / interval_nanos;
        let due_offset_nanos = elapsed_intervals
            .checked_mul(interval_nanos)
            .assured("the whole-interval offset is no greater than the elapsed timestamp duration");
        let due_offset_nanos = u64::try_from(due_offset_nanos)
            .assured("the difference between two signed Unix-nanosecond timestamps fits in u64");
        let due_at = self
            .next_due_at
            .checked_add(Duration::from_nanos(due_offset_nanos))
            .assured("the coalesced due instant is no later than the observed timestamp");
        self.next_due_at = due_at
            .checked_add(self.interval.as_duration())
            .change_context(DomainClockAccessError::Arithmetic {
                domain: self.clock.inner.domain.clone(),
                operation: DomainClockArithmetic::CadenceScheduling,
            })?;
        Ok(Some(DomainCadenceOccurrence { due_at }))
    }
}

/// Waits for one branch's logical deadline on the branch's own bound clock.
///
/// An absent deadline never completes, so a supervisor may write this as one select branch and
/// let the deadline's presence gate it instead of converting logical instants to physical sleeps.
pub(super) async fn wait_for_branch_deadline(
    clock: &DomainClock,
    deadline: Option<LogicalDeadline>,
) -> DomainClockWaitResult<()> {
    let Some(deadline) = deadline else {
        std::future::pending::<()>().await;
        return Ok(());
    };
    let cancellation = CancellationToken::new();
    clock.wait_until(deadline, &cancellation).await?;
    Ok(())
}

pub(super) fn checked_add_duration_to_timestamp(base: Timestamp, duration: Duration) -> Timestamp {
    // Saturation is the meaning here: a schedule further out than the nanosecond range is already
    // further out than any timestamp this clock will reach.
    base.checked_add(duration)
        .unwrap_or_else(|_| Timestamp::from_unix_nanos(i64::MAX))
}

impl Runtime {
    pub(super) fn bind_domain_cadence(
        &self,
        domain: &DomainName,
        interval: DomainClockPeriod,
        start: DomainCadenceStart,
    ) -> DomainClockAccessResult<DomainCadence> {
        DomainCadence::new(self.bind_domain_clock(domain)?, interval, start)
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_domain_clock_initial_elapsed(
        &self,
        domain: &DomainName,
    ) -> Option<Duration> {
        self.inner
            .fault_injection
            .take_domain_clock_initial_elapsed(domain)
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_domain_clock_progress_if_armed(
        &self,
        domain: &DomainName,
        node: &nervix_models::ClusterNodeName,
        shutdown: &CancellationToken,
    ) -> bool {
        self.inner
            .fault_injection
            .pause_domain_clock_progress_if_armed(domain, node, shutdown)
            .await
    }

    #[cfg(feature = "testing")]
    pub(crate) fn clock_authority_proposal_probe(
        &self,
        node: &nervix_models::ClusterNodeName,
    ) -> Option<Arc<crate::ClockAuthorityProposalProbe>> {
        self.inner
            .fault_injection
            .clock_authority_proposal_probe(node)
    }

    #[cfg(feature = "testing")]
    pub(crate) fn take_domain_clock_authority_proposal_rejection(
        &self,
        node: &nervix_models::ClusterNodeName,
    ) -> bool {
        self.inner
            .fault_injection
            .take_domain_clock_authority_proposal_rejection(node)
    }

    #[cfg(feature = "testing")]
    pub(crate) fn mark_domain_clock_progress_delivered(
        &self,
        domain: &DomainName,
        node: &nervix_models::ClusterNodeName,
    ) {
        self.inner
            .fault_injection
            .mark_domain_clock_progress_delivered(domain, node);
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "clock maintenance accepts at most one progress report per tick period, \
                      domain and authority node, coalesced to one request in flight"
        )
    )]
    pub(crate) fn handle_domain_clock_progress(
        &self,
        domain: &DomainName,
        authenticated_node: &nervix_models::ClusterNodeName,
        progress: &DomainClockProgress,
    ) -> DomainClockAccessResult<()> {
        let Some(entry) = self.inner.domains.get(domain) else {
            return Err(Report::new(DomainClockAccessError::Missing {
                domain: domain.clone(),
            }));
        };
        if matches!(&entry.status, nervix_models::DomainStatus::Stopped)
            || entry.start_version != progress.generation
            || entry.clock_authority.revision() != progress.authority_revision
            || entry.clock_authority.owner() != Some(&progress.authority)
            || progress.authority.node_id() != authenticated_node
            || progress.tick.tick_id == 0
        {
            return Ok(());
        }

        // The watch serializes the compare and replacement so concurrent progress deliveries
        // cannot publish an older tick after a newer one. It stores the value even with no
        // subscribers, which lets a late attachment read the accepted frontier immediately.
        entry.progress.send_if_modified(|observed| {
            if observed.as_ref().is_some_and(|observed| {
                observed.generation == progress.generation
                    && (observed.tick_id >= progress.tick.tick_id
                        || observed.authority_utc > progress.tick.wall_clock)
            }) {
                return false;
            }
            *observed = Some(ObservedDomainTick {
                generation: progress.generation,
                tick_id: progress.tick.tick_id,
                logical_boundary: progress.tick.logical_timestamp,
                authority_utc: progress.tick.wall_clock,
            });
            true
        });
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn handle_domain_tick(
        &self,
        domain: &DomainName,
        tick: &DomainTick,
    ) -> DomainClockAccessResult<()> {
        let Some(entry) = self.inner.domains.get(domain) else {
            return Err(Report::new(DomainClockAccessError::Missing {
                domain: domain.clone(),
            }));
        };
        let authority = entry
            .clock_authority
            .owner()
            .cloned()
            .assured("test domain synchronization installs a clock authority");
        let progress = DomainClockProgress {
            generation: entry.start_version,
            authority_revision: entry.clock_authority.revision(),
            authority: authority.clone(),
            tick: tick.clone(),
        };
        drop(entry);
        self.handle_domain_clock_progress(domain, authority.node_id(), &progress)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    pub(super) fn bind_domain_clock(
        &self,
        domain: &DomainName,
    ) -> DomainClockAccessResult<DomainClock> {
        if let Some(execution) = self.inner.executions.get(domain) {
            execution.domain_clock.revalidate()?;
            return Ok(execution.domain_clock.clone());
        }
        let Some(entry) = self.inner.domains.get(domain) else {
            return Err(Report::new(DomainClockAccessError::Missing {
                domain: domain.clone(),
            }));
        };
        entry.clock.bind()
    }

    pub(super) fn bind_passive_domain_clock(
        &self,
        domain: &DomainName,
    ) -> DomainClockAccessResult<DomainClock> {
        let Some(entry) = self.inner.domains.get(domain) else {
            return Err(Report::new(DomainClockAccessError::Missing {
                domain: domain.clone(),
            }));
        };
        entry.clock.bind_passive()
    }

    /// Starts observing the clock of `domain` as this node installs it, for a client attachment.
    /// `None` when this node holds no such domain.
    pub(crate) fn observe_domain_clock(&self, domain: &DomainName) -> Option<DomainClockObserver> {
        let entry = self.inner.domains.get(domain)?;
        Some(entry.clock.observe(entry.progress.clone()))
    }

    pub(crate) fn current_paced_domain_time(
        &self,
        domain: &DomainName,
    ) -> DomainClockAccessResult<Option<Timestamp>> {
        let Some(domain_state) = self.inner.domains.get(domain) else {
            return Err(Report::new(DomainClockAccessError::Missing {
                domain: domain.clone(),
            }));
        };
        if let DomainPace::Unpaced = domain_state.config.pace {
            return Ok(None);
        }
        let clock = domain_state.clock.bind()?;
        let snapshot = clock.snapshot()?;
        Ok(Some(snapshot.now()))
    }

    /// Reads the logical domain timestamp for read-only state-table `WHERE` evaluation,
    /// including when the domain is stopped.
    pub(crate) fn state_inspection_domain_time(
        &self,
        domain: &DomainName,
    ) -> DomainClockAccessResult<Timestamp> {
        let clock = self.bind_passive_domain_clock(domain)?;
        Ok(clock.snapshot()?.now())
    }
}

#[cfg(test)]
#[path = "../../tests/runtime/domain_clock.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod shuttle_lifecycle_tests {
    use std::collections::BTreeMap;

    use nervix_model_harness::shuttle::{check_pct, check_random};
    use nervix_models::DomainTimeRate;
    use nervix_primitives::{sync::blocking::Mutex, thread};

    use super::*;
    use crate::{
        application::{ClockDeliveryOrder, NextClockFrame},
        runtime::{domain, paced_domain_state, test_domain_clock_authority},
    };

    // Shuttle does not model time, so every mapping in these models anchors its physical start at
    // the latest representable instant. Each projection is then exactly the mapping's logical
    // start: a read returns the same time in every run, and a persisted schedule replays the same
    // reads. A logical deadline years past a projection converts to a physical wait beyond the
    // one-year horizon within which Shuttle completes a sleep at once, so a waiter parked on that
    // deadline can return only through a lifecycle notification.

    /// The domain every model clock belongs to.
    const MODEL_DOMAIN: &str = "paced";
    /// The logical time the model mappings start from.
    const ORIGIN: &str = "2030-01-01T00:00:00Z";
    /// A logical time after the origin, for a generation-one mapping that projects later.
    const AFTER_ORIGIN: &str = "2031-01-01T00:00:00Z";
    /// A logical deadline whose physical wait from the origin is beyond Shuttle's sleep horizon.
    const BEYOND_SLEEP_HORIZON: &str = "2040-01-01T00:00:00Z";

    const RANDOM_ITERATIONS: usize = 200;
    const PCT_ITERATIONS: usize = 200;
    const PCT_DEPTH: usize = 3;

    /// The operations each concurrent reader performs, so that some can finish on either side of a
    /// concurrent publication.
    const READER_OPERATIONS: usize = 3;

    /// Why a join never returns a panic: the panic ends the schedule before the join resumes.
    const PANICS_END_THE_SCHEDULE: &str = "Shuttle ends the schedule when a model task panics";

    /// Explores `model` under the random scheduler and then under the PCT scheduler.
    fn check_random_and_pct(model: fn()) {
        check_random(model, RANDOM_ITERATIONS);
        check_pct(model, PCT_ITERATIONS, PCT_DEPTH);
    }

    fn model_time(rfc3339: &str) -> Timestamp {
        rfc3339
            .parse()
            .assured("every model time is a valid RFC 3339 literal")
    }

    /// A committed mapping that projects `logical_start` for every read a model makes.
    fn frozen_mapping(logical_start: &str) -> DomainClockState {
        DomainClockState::new(
            Timestamp::from_unix_nanos(i64::MAX),
            model_time(logical_start),
            DomainTimeRate::ONE,
        )
    }

    /// A running paced generation committed with a frozen mapping.
    fn running_generation(generation: u64, logical_start: &str) -> DomainState {
        let mut state = paced_domain_state(MODEL_DOMAIN);
        state.start_version = generation;
        state.clock = Some(frozen_mapping(logical_start));
        state
    }

    /// A lifecycle whose generation one is installed from `logical_start` under an assigned
    /// authority.
    fn installed_generation_one(logical_start: &str) -> DomainClockLifecycle {
        let lifecycle = DomainClockLifecycle::new(domain(MODEL_DOMAIN));
        lifecycle.synchronize(
            &running_generation(1, logical_start),
            &test_domain_clock_authority(),
        );
        lifecycle
    }

    /// Invariant: a task that marks the clock's replacements seen before it reads a clock it
    /// cannot read, as the emitter does before it computes its wake, is woken by the replacement
    /// that installs the clock again, wherever that replacement lands. A lost wake leaves the
    /// waiter parked with no runnable thread, which Shuttle reports as a deadlock.
    #[test]
    fn shuttle_a_wait_registered_before_an_unreadable_read_sees_the_clock_installed_again() {
        check_random_and_pct(wait_for_the_clock_installed_again);
    }

    fn wait_for_the_clock_installed_again() {
        let lifecycle = installed_generation_one(ORIGIN);
        let clock = lifecycle
            .bind()
            .assured("the model installs generation one before binding it");
        lifecycle.replace(DomainClockInstallation::Uninstalled { generation: 1 });
        let installing = {
            let lifecycle = lifecycle.clone();
            thread::spawn(move || {
                lifecycle.synchronize(
                    &running_generation(1, ORIGIN),
                    &test_domain_clock_authority(),
                );
            })
        };
        let mut changes = clock.subscribe_changes();
        shuttle::future::block_on(async {
            loop {
                changes.mark_unchanged();
                if clock.snapshot().is_ok() {
                    return;
                }
                changes
                    .changed()
                    .await
                    .assured("the bound clock holds its lifecycle notification sender");
            }
        });
        installing.join().assured(PANICS_END_THE_SCHEDULE);
    }

    /// Invariant: a capture that begins while its pause ends leaves no hold behind, and whoever
    /// waits for the end of a hold is woken by it, wherever the end lands between the waiter's
    /// subscription and its read. A lost wake leaves the waiter parked with no runnable thread,
    /// which Shuttle reports as a deadlock.
    #[test]
    fn shuttle_the_hold_of_a_capture_ends_with_its_pause_and_wakes_its_waiter() {
        check_random_and_pct(wait_for_the_end_of_a_capture);
    }

    fn wait_for_the_end_of_a_capture() {
        let lifecycle = installed_generation_one(ORIGIN);
        let mut paused = running_generation(1, ORIGIN);
        paused.status = nervix_models::DomainStatus::Paused;
        lifecycle.synchronize(&paused, &test_domain_clock_authority());
        let capturing = {
            let lifecycle = lifecycle.clone();
            thread::spawn(move || lifecycle.hold_for_capture())
        };
        let resuming = {
            let lifecycle = lifecycle.clone();
            thread::spawn(move || {
                lifecycle.synchronize(
                    &running_generation(1, ORIGIN),
                    &test_domain_clock_authority(),
                );
            })
        };
        shuttle::future::block_on(lifecycle.capture_hold_ended());
        capturing.join().assured(PANICS_END_THE_SCHEDULE);
        resuming.join().assured(PANICS_END_THE_SCHEDULE);
        assert!(
            !lifecycle.is_held_for_capture(),
            "a running domain is held for a capture of its last pause"
        );
    }

    /// Invariant: the production attachment order sends a generation's state before its tick,
    /// and no tick older than one already delivered is delivered. The observer and delivery
    /// owner are the same types used by the session task; the harness supplies the transport's
    /// instantaneous queue completion and explores concurrent progress and generation changes.
    #[test]
    fn shuttle_delivery_sends_state_before_ticks_without_regressing_progress() {
        check_random(
            race_attachment_delivery_with_progress_and_generation,
            RANDOM_ITERATIONS,
        );
        check_pct(
            race_attachment_delivery_with_progress_and_generation,
            PCT_ITERATIONS,
            PCT_DEPTH,
        );
    }

    fn race_attachment_delivery_with_progress_and_generation() {
        let runtime = Runtime::new();
        let name = domain(MODEL_DOMAIN);
        let mut state = paced_domain_state(MODEL_DOMAIN);
        state.start_version = 1;
        state.clock = Some(DomainClockState::new(
            Timestamp::from_unix_nanos(0),
            Timestamp::from_unix_nanos(0),
            DomainTimeRate::ONE,
        ));
        let mut domains = BTreeMap::new();
        domains.insert(name.clone(), state.clone());
        runtime.sync_domains(&domains);
        let observer = runtime
            .observe_domain_clock(&name)
            .assured("the model synchronized the domain before observing it");
        let initial = observer
            .current()
            .assured("the model retains the domain for its attachment");
        let mut delivery = ClockDeliveryOrder::new(initial);

        let publishing = runtime.clone();
        let published_name = name.clone();
        let publisher = thread::spawn(move || {
            publish_model_tick(&publishing, &published_name, 1, 1);
            thread::yield_now();
            publish_model_tick(&publishing, &published_name, 1, 2);
            publishing.sync_committed_domains(2, &domains, &BTreeMap::new());
            thread::yield_now();
            publishing.sync_committed_domains(
                3,
                &domains,
                &BTreeMap::from([(published_name.clone(), test_domain_clock_authority())]),
            );
            thread::yield_now();
            publish_model_tick(&publishing, &published_name, 1, 3);
            state.start_version = 2;
            domains.insert(published_name.clone(), state);
            publishing.sync_domains(&domains);
            thread::yield_now();
            publish_model_tick(&publishing, &published_name, 2, 1);
            publish_model_tick(&publishing, &published_name, 2, 3);
        });

        let mut delivered_generation = 1;
        let mut last_id = 0;
        for _ in 0..8 {
            take_model_delivery(
                &mut delivery,
                &observer,
                &mut delivered_generation,
                &mut last_id,
            );
            thread::yield_now();
        }
        publisher.join().assured(PANICS_END_THE_SCHEDULE);
        for _ in 0..3 {
            take_model_delivery(
                &mut delivery,
                &observer,
                &mut delivered_generation,
                &mut last_id,
            );
        }
        assert_eq!(delivered_generation, 2);
        assert_eq!(last_id, 3);
    }

    fn publish_model_tick(runtime: &Runtime, domain: &DomainName, generation: u64, id: u64) {
        let authority = test_domain_clock_authority();
        let owner = authority.owner().assured("the model authority is assigned");
        let progress = DomainClockProgress {
            generation,
            authority_revision: authority.revision(),
            authority: owner.clone(),
            tick: DomainTick {
                tick_id: id,
                logical_timestamp: Timestamp::from_unix_nanos(
                    i64::try_from(id).assured("the model ids fit in timestamps"),
                ),
                wall_clock: Timestamp::from_unix_nanos(
                    i64::try_from(id).assured("the model ids fit in timestamps"),
                ),
                period: "1s".parse().assured("one second is a positive period"),
            },
        };
        runtime
            .handle_domain_clock_progress(domain, owner.node_id(), &progress)
            .assured("the model domain remains installed");
    }

    fn take_model_delivery(
        delivery: &mut ClockDeliveryOrder,
        observer: &DomainClockObserver,
        delivered_generation: &mut u64,
        last_id: &mut u64,
    ) {
        match delivery.next(observer) {
            NextClockFrame::State(clock) => {
                if *delivered_generation != clock.generation {
                    *last_id = 0;
                }
                *delivered_generation = clock.generation;
                delivery.state_queued(clock);
            }
            NextClockFrame::Tick(tick) => {
                assert_eq!(tick.generation, *delivered_generation);
                assert!(tick.tick_id > *last_id);
                *last_id = tick.tick_id;
                delivery.tick_queued(&tick);
            }
            NextClockFrame::Wait => {}
            NextClockFrame::End => panic!("the model does not remove its domain"),
        }
    }

    /// The latest time returned by a read that has finished.
    #[derive(Default)]
    struct FinishedReads {
        latest: Mutex<Option<Timestamp>>,
    }

    impl FinishedReads {
        fn latest(&self) -> Option<Timestamp> {
            *self.latest.lock()
        }

        fn record(&self, now: Timestamp) {
            let mut latest = self.latest.lock();
            if *latest < Some(now) {
                *latest = Some(now);
            }
        }

        /// Reads `clock` repeatedly and requires every read to return no earlier than each read
        /// that had finished when it began.
        fn read_without_decreasing(&self, clock: &DomainClock) {
            for _ in 0..READER_OPERATIONS {
                let finished_before = self.latest();
                let snapshot = clock
                    .snapshot()
                    .assured("the model keeps generation one installed for every read");
                if let Some(finished_before) = finished_before {
                    assert!(
                        snapshot.now() >= finished_before,
                        "a read of generation one returned {} after another read had returned \
                         {finished_before}",
                        snapshot.now()
                    );
                }
                self.record(snapshot.now());
            }
        }
    }

    #[test]
    fn concurrent_reads_of_one_installed_generation_never_decrease() {
        check_random_and_pct(race_readers_against_an_earlier_mapping_of_their_generation);
    }

    /// Two readers race a replacement that keeps generation one installed but projects an earlier
    /// time, so only the read watermark the replacement shares keeps their reads from decreasing.
    fn race_readers_against_an_earlier_mapping_of_their_generation() {
        let lifecycle = installed_generation_one(AFTER_ORIGIN);
        let clock = lifecycle
            .bind()
            .assured("the model installs generation one before it binds");
        let finished = Arc::new(FinishedReads::default());

        let replacement = thread::spawn(move || lifecycle.install_paced(1, frozen_mapping(ORIGIN)));
        let first_clock = clock.clone();
        let first_finished = Arc::clone(&finished);
        let first_reader =
            thread::spawn(move || first_finished.read_without_decreasing(&first_clock));
        let second_clock = clock.clone();
        let second_finished = Arc::clone(&finished);
        let second_reader =
            thread::spawn(move || second_finished.read_without_decreasing(&second_clock));

        replacement.join().assured(PANICS_END_THE_SCHEDULE);
        first_reader.join().assured(PANICS_END_THE_SCHEDULE);
        second_reader.join().assured(PANICS_END_THE_SCHEDULE);
        finished.read_without_decreasing(&clock);
    }

    /// The refusal a generation-one handle receives once generation two is published.
    fn generation_one_replaced_by_two() -> DomainClockAccessError {
        DomainClockAccessError::StaleGeneration {
            domain: domain(MODEL_DOMAIN),
            bound_generation: 1,
            current_generation: 2,
        }
    }

    fn assert_refused_by_generation_two(error: &Report<DomainClockAccessError>) {
        assert_eq!(
            error.current_context(),
            &generation_one_replaced_by_two(),
            "generation one was refused for a reason other than its replacement"
        );
    }

    /// Revalidates a generation-one handle and tests a deadline due at its origin while generation
    /// two is published. A refusal must name the replacement, and nothing may accept the handle
    /// once anything has refused it.
    fn revalidate_across_the_generation_change(
        clock: &DomainClock,
        deadline: &LogicalDeadline,
        snapshot: &DomainExecutionSnapshot,
    ) {
        let mut refused = false;
        for _ in 0..READER_OPERATIONS {
            match clock.revalidate() {
                Ok(()) => assert!(
                    !refused,
                    "revalidation accepted generation one after its replacement was observed"
                ),
                Err(error) => {
                    assert_refused_by_generation_two(&error);
                    refused = true;
                }
            }
            match clock.deadline_reached(deadline, snapshot) {
                Ok(reached) => {
                    assert!(
                        !refused,
                        "a deadline check accepted generation one after its replacement was \
                         observed"
                    );
                    assert!(
                        reached,
                        "the model deadline is due at generation one's origin"
                    );
                }
                Err(error) => {
                    assert_refused_by_generation_two(&error);
                    refused = true;
                }
            }
        }
    }

    #[test]
    fn a_clock_bound_to_a_replaced_generation_is_refused_by_revalidation() {
        check_random_and_pct(check_a_bound_clock_across_a_generation_change);
    }

    fn check_a_bound_clock_across_a_generation_change() {
        let lifecycle = installed_generation_one(ORIGIN);
        let clock = lifecycle
            .bind()
            .assured("the model installs generation one before it binds");
        let snapshot = clock
            .snapshot()
            .assured("generation one stays installed until the replacement starts");
        let deadline = clock.deadline_at(model_time(ORIGIN));

        let replacing_lifecycle = lifecycle.clone();
        let replacement = thread::spawn(move || {
            replacing_lifecycle.synchronize(
                &running_generation(2, ORIGIN),
                &test_domain_clock_authority(),
            );
        });
        let checking_clock = clock.clone();
        let checking_deadline = deadline.clone();
        let checking_snapshot = snapshot.clone();
        let checker = thread::spawn(move || {
            revalidate_across_the_generation_change(
                &checking_clock,
                &checking_deadline,
                &checking_snapshot,
            );
        });
        replacement.join().assured(PANICS_END_THE_SCHEDULE);
        checker.join().assured(PANICS_END_THE_SCHEDULE);

        let Err(revalidation) = clock.revalidate() else {
            panic!("revalidation accepted generation one after generation two was installed");
        };
        assert_refused_by_generation_two(&revalidation);
        let Err(read) = clock.snapshot() else {
            panic!("a generation-one handle read the clock after generation two was installed");
        };
        assert_refused_by_generation_two(&read);
        let Err(deadline_check) = clock.deadline_reached(&deadline, &snapshot) else {
            panic!("a generation-one deadline was tested after generation two was installed");
        };
        assert_refused_by_generation_two(&deadline_check);
        let rebound = lifecycle
            .bind()
            .assured("generation two is installed once its synchronization returns");
        assert_eq!(rebound.generation, 2);
    }

    /// The stages of one generation, in the order the publication model publishes them.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    enum ObservedStage {
        Uninstalled,
        Installed,
        Stopped,
    }

    /// The installation one lifecycle read revealed, ordered as the publication model publishes
    /// installations.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    enum ObservedInstallation {
        Generation {
            generation: u64,
            stage: ObservedStage,
        },
        Missing,
    }

    impl ObservedInstallation {
        /// Binds a new handle, which reveals the published installation exactly.
        fn by_binding(lifecycle: &DomainClockLifecycle) -> Self {
            match lifecycle.bind() {
                Ok(clock) => Self::Generation {
                    generation: clock.generation,
                    stage: ObservedStage::Installed,
                },
                Err(error) => Self::refused(&error),
            }
        }

        /// Reads through a handle bound before the observation.
        fn by_reading(clock: &DomainClock) -> Self {
            match clock.snapshot() {
                Ok(snapshot) => Self::Generation {
                    generation: snapshot.generation(),
                    stage: ObservedStage::Installed,
                },
                Err(error) => Self::refused(&error),
            }
        }

        /// The installation a refused read revealed. A handle bound to an earlier generation sees
        /// a later one only as stale, which names the later generation but not its stage, so that
        /// refusal records the first stage the model publishes for it.
        fn refused(error: &Report<DomainClockAccessError>) -> Self {
            match error.current_context() {
                DomainClockAccessError::Missing { .. } => Self::Missing,
                DomainClockAccessError::Stopped { generation, .. } => Self::Generation {
                    generation: *generation,
                    stage: ObservedStage::Stopped,
                },
                DomainClockAccessError::Uninstalled { generation, .. } => Self::Generation {
                    generation: *generation,
                    stage: ObservedStage::Uninstalled,
                },
                DomainClockAccessError::StaleGeneration {
                    current_generation, ..
                } => Self::Generation {
                    generation: *current_generation,
                    stage: ObservedStage::Uninstalled,
                },
                DomainClockAccessError::DeadlineDomainMismatch { .. }
                | DomainClockAccessError::Arithmetic { .. } => {
                    panic!(
                        "a lifecycle read failed for a reason the model never publishes: {error:?}"
                    )
                }
            }
        }
    }

    /// The installations one reader has observed, which must follow publication order.
    #[derive(Default)]
    struct ReaderHistory {
        latest: Option<ObservedInstallation>,
    }

    impl ReaderHistory {
        fn observe(&mut self, observed: ObservedInstallation) {
            if let Some(latest) = self.latest {
                assert!(
                    observed >= latest,
                    "a reader observed {observed:?} after it had already observed {latest:?}"
                );
            }
            self.latest = Some(observed);
        }
    }

    fn bind_in_publication_order(lifecycle: &DomainClockLifecycle) {
        let mut history = ReaderHistory::default();
        for _ in 0..READER_OPERATIONS {
            history.observe(ObservedInstallation::by_binding(lifecycle));
        }
    }

    fn read_in_publication_order(clock: &DomainClock) {
        let mut history = ReaderHistory::default();
        for _ in 0..READER_OPERATIONS {
            history.observe(ObservedInstallation::by_reading(clock));
        }
    }

    /// Publishes generation one's stop, generation two without and then with an assigned
    /// authority, and the domain's removal.
    fn publish_the_lifecycle(lifecycle: &DomainClockLifecycle) {
        lifecycle.stop(1);
        lifecycle.synchronize(
            &running_generation(2, ORIGIN),
            &DomainClockAuthority::initial(),
        );
        lifecycle.synchronize(
            &running_generation(2, ORIGIN),
            &test_domain_clock_authority(),
        );
        lifecycle.mark_missing();
    }

    #[test]
    fn readers_never_observe_an_installation_older_than_one_they_observed() {
        check_random_and_pct(race_readers_against_the_published_lifecycle);
    }

    /// One reader binds new handles and another reads through a generation-one handle while the
    /// lifecycle is published.
    fn race_readers_against_the_published_lifecycle() {
        let lifecycle = installed_generation_one(ORIGIN);
        let clock = lifecycle
            .bind()
            .assured("the model installs generation one before it binds");

        let publishing_lifecycle = lifecycle.clone();
        let publisher = thread::spawn(move || publish_the_lifecycle(&publishing_lifecycle));
        let binding_lifecycle = lifecycle.clone();
        let binding_reader = thread::spawn(move || bind_in_publication_order(&binding_lifecycle));
        let reading_clock = clock.clone();
        let handle_reader = thread::spawn(move || read_in_publication_order(&reading_clock));
        publisher.join().assured(PANICS_END_THE_SCHEDULE);
        binding_reader.join().assured(PANICS_END_THE_SCHEDULE);
        handle_reader.join().assured(PANICS_END_THE_SCHEDULE);

        assert_eq!(
            ObservedInstallation::by_binding(&lifecycle),
            ObservedInstallation::Missing
        );
        assert_eq!(
            ObservedInstallation::by_reading(&clock),
            ObservedInstallation::Missing
        );
    }

    async fn wait_uncancelled(
        clock: DomainClock,
        deadline: LogicalDeadline,
    ) -> DomainClockWaitResult<LogicalDeadlineReached> {
        let cancellation = CancellationToken::new();
        clock.wait_until(deadline, &cancellation).await
    }

    /// Parks a generation-one waiter on a deadline Shuttle never sleeps through, applies `change`
    /// while the waiter can be anywhere in its wait loop, and returns the waiter's outcome.
    async fn wait_across(
        change: fn(&DomainClockLifecycle),
    ) -> DomainClockWaitResult<LogicalDeadlineReached> {
        let lifecycle = installed_generation_one(ORIGIN);
        let clock = lifecycle
            .bind()
            .assured("the model installs generation one before it binds");
        let deadline = clock.deadline_at(model_time(BEYOND_SLEEP_HORIZON));
        let waiter = nervix_primitives::task::spawn(wait_uncancelled(clock, deadline));
        change(&lifecycle);
        waiter.await.assured(PANICS_END_THE_SCHEDULE)
    }

    fn assert_waiter_refused(
        outcome: DomainClockWaitResult<LogicalDeadlineReached>,
        expected: &DomainClockAccessError,
    ) {
        let Err(error) = outcome else {
            panic!("a waiter reached a deadline that its generation's clock never reached");
        };
        assert_eq!(
            error.downcast_ref::<DomainClockAccessError>(),
            Some(expected),
            "a waiter returned a refusal other than the change it waited across: {error:?}"
        );
    }

    fn stop_generation_one(lifecycle: &DomainClockLifecycle) {
        lifecycle.stop(1);
    }

    #[test]
    fn a_logical_waiter_wakes_when_its_generation_stops() {
        check_random_and_pct(wait_across_a_stop);
    }

    fn wait_across_a_stop() {
        let outcome = shuttle::future::block_on(wait_across(stop_generation_one));
        assert_waiter_refused(
            outcome,
            &DomainClockAccessError::Stopped {
                domain: domain(MODEL_DOMAIN),
                generation: 1,
            },
        );
    }

    fn install_generation_two(lifecycle: &DomainClockLifecycle) {
        lifecycle.synchronize(
            &running_generation(2, ORIGIN),
            &test_domain_clock_authority(),
        );
    }

    #[test]
    fn a_logical_waiter_wakes_when_its_generation_is_replaced() {
        check_random_and_pct(wait_across_a_generation_change);
    }

    fn wait_across_a_generation_change() {
        let outcome = shuttle::future::block_on(wait_across(install_generation_two));
        assert_waiter_refused(outcome, &generation_one_replaced_by_two());
    }

    #[test]
    fn a_logical_waiter_wakes_when_its_domain_is_removed() {
        check_random_and_pct(wait_across_a_removal);
    }

    fn wait_across_a_removal() {
        let outcome = shuttle::future::block_on(wait_across(DomainClockLifecycle::mark_missing));
        assert_waiter_refused(
            outcome,
            &DomainClockAccessError::Missing {
                domain: domain(MODEL_DOMAIN),
            },
        );
    }

    fn map_generation_one_to_the_deadline(lifecycle: &DomainClockLifecycle) {
        lifecycle.install_paced(1, frozen_mapping(BEYOND_SLEEP_HORIZON));
    }

    #[test]
    fn a_logical_waiter_wakes_when_a_replacement_mapping_reaches_its_deadline() {
        check_random_and_pct(wait_across_a_mapping_that_reaches_the_deadline);
    }

    fn wait_across_a_mapping_that_reaches_the_deadline() {
        let outcome = shuttle::future::block_on(wait_across(map_generation_one_to_the_deadline));
        let reached = match outcome {
            Ok(reached) => reached,
            Err(error) => panic!(
                "a waiter did not reach the deadline its replacement mapping reached: {error:?}"
            ),
        };
        assert_eq!(reached.due_at(), model_time(BEYOND_SLEEP_HORIZON));
        assert_eq!(reached.snapshot().generation(), 1);
        assert!(
            reached.snapshot().now() >= reached.due_at(),
            "a waiter returned {} before its deadline {}",
            reached.snapshot().now(),
            reached.due_at()
        );
    }

    /// Invariant: an attach's wait for this node's first installation of the committed domains
    /// releases only once every domain that installation holds is observable, so a node that is
    /// still starting never refuses a domain the cluster has as missing. The installer and the
    /// runtime are the production owners; the attach is reduced to its wait and its lookup.
    #[test]
    fn shuttle_an_attach_waiting_for_the_first_installation_observes_its_domains() {
        check_random_and_pct(race_an_attach_lookup_with_the_first_installation);
    }

    fn race_an_attach_lookup_with_the_first_installation() {
        let runtime = Runtime::new();
        let installing = runtime.clone();
        let installer = thread::spawn(move || {
            let name = domain(MODEL_DOMAIN);
            let domains = BTreeMap::from([(name.clone(), running_generation(1, ORIGIN))]);
            let authorities = BTreeMap::from([(name, test_domain_clock_authority())]);
            installing.sync_committed_domains(1, &domains, &authorities);
        });
        shuttle::future::block_on(runtime.committed_domains_installed());
        let Some(observer) = runtime.observe_domain_clock(&domain(MODEL_DOMAIN)) else {
            panic!("the installation that released the wait holds the domain the attach looks up");
        };
        assert!(
            observer.current().is_some(),
            "the domain the attach looks up holds the clock its installation synchronized"
        );
        installer.join().assured(PANICS_END_THE_SCHEDULE);
    }
}
