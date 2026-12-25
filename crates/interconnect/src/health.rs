//! Application health probes: one probe of a peer, the history that says when a target stopped
//! answering, and what this node's probes found of every member's recorded run.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Sending one probe within the committed probe budget, the rule by which continuous
//!   failures make a target unavailable, the standing of each recorded run this node probes, and
//!   the verdict that standing calls for.
//! - **Depends on.** The request transport, node identities and monotonic time.
//! - **Must not know.** Gossip, Raft, schedules, or what follows from a verdict.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName};
use nervix_primitives::time::Instant;

use crate::{ApplicationHealthProbe, ExchangeDeadline, RequestError, Transport};

impl Transport {
    /// Probes `node`'s application once, within the committed probe budget, and returns the run
    /// that answered.
    pub async fn probe_health(
        &self,
        node: &ClusterNodeName,
    ) -> Result<ClusterNodeIdentity, Report<RequestError>> {
        let budget_ends = Instant::now()
            .checked_add(self.liveness().probe_timeout())
            .assured("the committed probe budget fits the clock");
        // A health probe is liveness itself: its timer is the committed liveness policy's probe
        // budget.
        self.request_by(
            node,
            ApplicationHealthProbe,
            ExchangeDeadline::Protocol(budget_ends),
        )
        .await
    }
}

/// What one probe of a node's application came back with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HealthProbeAnswer {
    /// This run of the node answered within the probe budget.
    Answered(ClusterNodeIdentity),
    /// Nothing answered within the probe budget, or the exchange failed.
    Failed,
    /// This node had no reserved capacity to send the probe, which says nothing about the peer.
    NotSent,
}

impl HealthProbeAnswer {
    /// The answer an ended probe gives.
    pub fn of(ended: &Result<ClusterNodeIdentity, Report<RequestError>>) -> Self {
        match ended {
            Ok(identity) => Self::Answered(identity.clone()),
            Err(error) if error.current_context().is_capacity_exhaustion() => Self::NotSent,
            Err(_) => Self::Failed,
        }
    }
}

/// What one finding says about the target it probed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeEvidence {
    /// The target answered.
    Reached,
    /// The target did not answer.
    Failed,
    /// The finding decides nothing about the target.
    Undecided,
}

/// One kind of finding a probe makes of its target.
pub trait ProbeFinding: Copy + Eq {
    fn evidence(self) -> ProbeEvidence;
}

/// The effective state of one probe target at a particular monotonic instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeStanding {
    /// No probe of the current target has completed.
    Unobserved,
    /// The latest observation is older than the node-unavailability interval.
    Stale,
    /// A recent observation decided nothing, such as a probe refused for local capacity.
    Inconclusive,
    /// The latest recent probe reached the target.
    Healthy,
    /// Recent probes have failed for less than the node-unavailability interval.
    Failure,
    /// Probes have failed continuously for the node-unavailability interval.
    Unavailable,
}

impl ProbeStanding {
    /// Whether an observation from the current interval leaves the target possibly there: it
    /// answered, failed for less than the interval, or was not decided. A target with no
    /// observation in the interval, or one that failed for all of it, has no such evidence.
    pub const fn has_recent_evidence(self) -> bool {
        match self {
            Self::Healthy | Self::Failure | Self::Inconclusive => true,
            Self::Unobserved | Self::Stale | Self::Unavailable => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ProbeObservation<F> {
    finding: F,
    observed_at: Instant,
    failure_since: Option<Instant>,
}

/// What this node's probes found of one target.
///
/// Only continuous, fresh failures for the whole node-unavailability interval make a target
/// unavailable. A finding that reached the target or decided nothing ends the run of failures, and
/// so does a gap in the observations as long as the interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProbeHistory<F> {
    latest: Option<ProbeObservation<F>>,
}

impl<F> Default for ProbeHistory<F> {
    fn default() -> Self {
        Self { latest: None }
    }
}

impl<F: ProbeFinding> ProbeHistory<F> {
    /// Takes one finding observed at `observed_at`, and returns whether it did. A finding no later
    /// than the latest one is superseded.
    pub fn observe(&mut self, finding: F, observed_at: Instant, interval: Duration) -> bool {
        if let Some(latest) = &self.latest
            && latest.observed_at >= observed_at
        {
            return false;
        }
        let failure_since = if finding.evidence() == ProbeEvidence::Failed {
            match &self.latest {
                Some(latest)
                    if latest.finding.evidence() == ProbeEvidence::Failed
                        && observed_at
                            .checked_duration_since(latest.observed_at)
                            .is_some_and(|elapsed| elapsed < interval) =>
                {
                    latest.failure_since
                }
                Some(_) | None => Some(observed_at),
            }
        } else {
            None
        };
        self.latest = Some(ProbeObservation {
            finding,
            observed_at,
            failure_since,
        });
        true
    }

    /// The latest finding.
    pub fn latest(&self) -> Option<F> {
        let latest = self.latest?;
        Some(latest.finding)
    }

    /// When the latest finding was observed.
    pub fn observed_at(&self) -> Option<Instant> {
        let latest = self.latest?;
        Some(latest.observed_at)
    }

    /// Where the target stands at `now`.
    pub fn standing(&self, now: Instant, interval: Duration) -> ProbeStanding {
        let Some(latest) = &self.latest else {
            return ProbeStanding::Unobserved;
        };
        // An observation completed after `now` was read is recent but not yet evaluable.
        let Some(age) = now.checked_duration_since(latest.observed_at) else {
            return ProbeStanding::Inconclusive;
        };
        if age >= interval {
            return ProbeStanding::Stale;
        }
        match latest.finding.evidence() {
            ProbeEvidence::Reached => ProbeStanding::Healthy,
            ProbeEvidence::Undecided => ProbeStanding::Inconclusive,
            ProbeEvidence::Failed => {
                let Some(failure_since) = latest.failure_since else {
                    return ProbeStanding::Inconclusive;
                };
                let Some(failure_age) = now.checked_duration_since(failure_since) else {
                    return ProbeStanding::Inconclusive;
                };
                if failure_age >= interval {
                    ProbeStanding::Unavailable
                } else {
                    ProbeStanding::Failure
                }
            }
        }
    }

    /// When the standing next changes without another finding.
    pub fn next_transition(&self, now: Instant, interval: Duration) -> Option<Instant> {
        let latest = self.latest.as_ref()?;
        let stale_at = latest.observed_at.checked_add(interval)?;
        if stale_at <= now {
            return None;
        }
        if latest.finding.evidence() != ProbeEvidence::Failed {
            return Some(stale_at);
        }
        let unavailable_at = latest.failure_since?.checked_add(interval)?;
        if unavailable_at > now && unavailable_at < stale_at {
            Some(unavailable_at)
        } else {
            Some(stale_at)
        }
    }
}

/// What one probe of a member found of the run the member's record names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunFinding {
    /// The recorded run answered.
    Answered,
    /// A later run than the recorded one answered, or any run of a member that has no record yet.
    /// It has not committed its record.
    Unrecorded(ClusterNodeIncarnation),
    /// Nothing answered, or a run before the recorded one did.
    Failed,
    /// This node had no capacity to probe.
    NotSent,
}

impl ProbeFinding for RunFinding {
    fn evidence(self) -> ProbeEvidence {
        match self {
            Self::Answered => ProbeEvidence::Reached,
            Self::Failed => ProbeEvidence::Failed,
            Self::Unrecorded(_) | Self::NotSent => ProbeEvidence::Undecided,
        }
    }
}

/// What this node's own probes say about a member's recorded run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunStanding {
    /// No probe within the node-unavailability interval decided anything about the run.
    Unknown,
    /// The run answered its latest probe.
    Answering,
    /// This run of the member, which has not committed its record, answered the latest probe.
    Unrecorded(ClusterNodeIncarnation),
    /// The latest probe failed, and probes have failed for less than the interval.
    Failing,
    /// Probes have failed without a break for the whole interval.
    Silent,
}

impl RunStanding {
    /// Whether the latest probe failed, for however long probes have.
    pub const fn is_unreachable(self) -> bool {
        match self {
            Self::Failing | Self::Silent => true,
            Self::Unknown | Self::Answering | Self::Unrecorded(_) => false,
        }
    }

    /// Whether probes have failed without a break for the whole interval.
    pub const fn is_silent(self) -> bool {
        match self {
            Self::Silent => true,
            Self::Unknown | Self::Answering | Self::Unrecorded(_) | Self::Failing => false,
        }
    }
}

/// A change to what is recorded about one run that this node's probes of it call for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LossRuling {
    /// The run stayed silent for the whole interval: record that it is lost.
    Record,
    /// The run answers although it is recorded lost: withdraw that.
    Withdraw,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ProbedMember {
    /// The run the member's record names, absent before it commits one.
    recorded: Option<ClusterNodeIncarnation>,
    /// Whether that run answered a probe since this node follows it, and no later run has since.
    answered: bool,
    history: ProbeHistory<RunFinding>,
}

/// What this node's probes found of every member's recorded run.
///
/// A run's standing comes from its own answers alone, so a member whose gossip is slow or silent
/// stands as it answers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunProbes {
    members: BTreeMap<ClusterNodeName, ProbedMember>,
}

impl RunProbes {
    /// Makes `members` the members whose runs this node probes, each with the run its record
    /// names. A member whose recorded run is unchanged keeps what its probes found, and any other
    /// starts unobserved. Returns whether anything changed.
    pub fn follow(
        &mut self,
        members: &BTreeMap<ClusterNodeName, Option<ClusterNodeIncarnation>>,
    ) -> bool {
        let mut followed = BTreeMap::new();
        for (node, recorded) in members {
            let member = match self.members.get(node) {
                Some(member) if member.recorded == *recorded => *member,
                Some(_) | None => ProbedMember {
                    recorded: *recorded,
                    answered: false,
                    history: ProbeHistory::default(),
                },
            };
            followed.insert(node.clone(), member);
        }
        let changed = followed != self.members;
        self.members = followed;
        changed
    }

    /// Takes what one probe of `node` came back with, sent while `recorded` was its recorded run.
    /// A result for a run this node no longer follows, or no later than the latest, is superseded.
    /// Returns whether it was taken.
    pub fn record(
        &mut self,
        node: &ClusterNodeName,
        recorded: Option<ClusterNodeIncarnation>,
        answer: &HealthProbeAnswer,
        observed_at: Instant,
        interval: Duration,
    ) -> bool {
        let Some(member) = self.members.get_mut(node) else {
            return false;
        };
        if member.recorded != recorded {
            return false;
        }
        let finding = match answer {
            HealthProbeAnswer::Answered(identity) if identity.node_id() != node => {
                RunFinding::Failed
            }
            HealthProbeAnswer::Answered(identity) => match recorded {
                Some(recorded) if identity.incarnation() == recorded => RunFinding::Answered,
                Some(recorded) if identity.incarnation() < recorded => RunFinding::Failed,
                Some(_) | None => RunFinding::Unrecorded(identity.incarnation()),
            },
            HealthProbeAnswer::Failed => RunFinding::Failed,
            HealthProbeAnswer::NotSent => RunFinding::NotSent,
        };
        if !member.history.observe(finding, observed_at, interval) {
            return false;
        }
        match finding {
            RunFinding::Answered => member.answered = true,
            RunFinding::Unrecorded(_) => member.answered = false,
            RunFinding::Failed | RunFinding::NotSent => {}
        }
        true
    }

    /// The recorded runs that are present at `now`: each answered this node's probes, and they have
    /// since neither failed for the whole interval nor met a later run of its node. A run that
    /// never answered this node is not present, however briefly its probes have failed.
    pub fn present_runs(&self, now: Instant, interval: Duration) -> BTreeSet<ClusterNodeIdentity> {
        let mut present = BTreeSet::new();
        for (node, member) in &self.members {
            let Some(recorded) = member.recorded else {
                continue;
            };
            if member.answered && member.history.standing(now, interval).has_recent_evidence() {
                present.insert(ClusterNodeIdentity::new(node.clone(), recorded));
            }
        }
        present
    }

    /// The recorded runs this node has not probed yet: no probe of the run a member's record names
    /// has ended since this node began to follow it. A node that has just started, or whose member
    /// has just recorded another run, has no evidence yet whether that run answers.
    pub fn unprobed_runs(&self) -> BTreeSet<ClusterNodeIdentity> {
        let mut unprobed = BTreeSet::new();
        for (node, member) in &self.members {
            let Some(recorded) = member.recorded else {
                continue;
            };
            if member.history.latest().is_none() {
                unprobed.insert(ClusterNodeIdentity::new(node.clone(), recorded));
            }
        }
        unprobed
    }

    /// What this node's probes say at `now` about the run of `node` that `recorded` names.
    pub fn standing(
        &self,
        node: &ClusterNodeName,
        recorded: Option<ClusterNodeIncarnation>,
        now: Instant,
        interval: Duration,
    ) -> RunStanding {
        let Some(member) = self.members.get(node) else {
            return RunStanding::Unknown;
        };
        if member.recorded != recorded {
            return RunStanding::Unknown;
        }
        match member.history.standing(now, interval) {
            ProbeStanding::Unobserved | ProbeStanding::Stale => RunStanding::Unknown,
            ProbeStanding::Healthy => RunStanding::Answering,
            ProbeStanding::Failure => RunStanding::Failing,
            ProbeStanding::Unavailable => RunStanding::Silent,
            ProbeStanding::Inconclusive => match member.history.latest() {
                Some(RunFinding::Unrecorded(incarnation)) => RunStanding::Unrecorded(incarnation),
                Some(RunFinding::Answered | RunFinding::Failed | RunFinding::NotSent) | None => {
                    RunStanding::Unknown
                }
            },
        }
    }

    /// Whether this node follows the runs of `node`, as it does while `node` is a member.
    pub fn follows(&self, node: &ClusterNodeName) -> bool {
        self.members.contains_key(node)
    }

    /// What this node's probes say at `now` about the run of `node` that this node follows: the one
    /// its record names. A node this node does not follow stands [`RunStanding::Unknown`].
    pub fn followed_standing(
        &self,
        node: &ClusterNodeName,
        now: Instant,
        interval: Duration,
    ) -> RunStanding {
        let Some(member) = self.members.get(node) else {
            return RunStanding::Unknown;
        };
        self.standing(node, member.recorded, now, interval)
    }

    /// The change to the recorded verdict about `run` that its standing at `now` calls for, given
    /// whether the run is recorded lost.
    pub fn ruling(
        &self,
        run: &ClusterNodeIdentity,
        lost: bool,
        now: Instant,
        interval: Duration,
    ) -> Option<LossRuling> {
        let standing = self.standing(run.node_id(), Some(run.incarnation()), now, interval);
        match (lost, standing) {
            (false, RunStanding::Silent) => Some(LossRuling::Record),
            (true, RunStanding::Answering) => Some(LossRuling::Withdraw),
            (false | true, _) => None,
        }
    }

    /// When the standing of a followed run next changes without another probe.
    pub fn next_transition(&self, now: Instant, interval: Duration) -> Option<Instant> {
        self.members
            .values()
            .filter_map(|member| member.history.next_transition(now, interval))
            .min()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INTERVAL: Duration = Duration::from_secs(10);

    fn node() -> ClusterNodeName {
        ClusterNodeName::parse("node-3").expect("the test node name is valid")
    }

    fn run(incarnation: u64) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(node(), ClusterNodeIncarnation::new(incarnation))
    }

    fn answered(incarnation: u64) -> HealthProbeAnswer {
        HealthProbeAnswer::Answered(run(incarnation))
    }

    fn after(start: Instant, seconds: u64) -> Instant {
        start
            .checked_add(Duration::from_secs(seconds))
            .expect("a short test duration fits the clock")
    }

    /// Probes that follow run 7 of one member, and the instant their checks start from.
    fn following() -> (RunProbes, Instant) {
        let mut probes = RunProbes::default();
        let recorded = BTreeMap::from([(node(), Some(ClusterNodeIncarnation::new(7)))]);
        assert!(probes.follow(&recorded));
        assert!(!probes.follow(&recorded), "the same members change nothing");
        (probes, Instant::now())
    }

    impl RunProbes {
        fn take(&mut self, answer: &HealthProbeAnswer, observed_at: Instant) -> bool {
            self.record(
                &node(),
                Some(ClusterNodeIncarnation::new(7)),
                answer,
                observed_at,
                INTERVAL,
            )
        }

        fn stands(&self, now: Instant) -> RunStanding {
            self.standing(&node(), Some(ClusterNodeIncarnation::new(7)), now, INTERVAL)
        }

        fn ruled(&self, lost: bool, now: Instant) -> Option<LossRuling> {
            self.ruling(&run(7), lost, now, INTERVAL)
        }
    }

    #[test]
    fn a_run_is_lost_only_once_its_probes_failed_for_the_whole_interval() {
        let (mut probes, start) = following();
        assert_eq!(probes.stands(start), RunStanding::Unknown);
        for second in 0..10 {
            assert!(probes.take(&HealthProbeAnswer::Failed, after(start, second)));
            assert_eq!(probes.stands(after(start, second)), RunStanding::Failing);
            assert_eq!(probes.ruled(false, after(start, second)), None);
        }
        assert_eq!(
            probes.next_transition(after(start, 9), INTERVAL),
            Some(after(start, 10))
        );
        assert_eq!(probes.stands(after(start, 10)), RunStanding::Silent);
        assert_eq!(
            probes.ruled(false, after(start, 10)),
            Some(LossRuling::Record)
        );
        assert_eq!(
            probes.ruled(true, after(start, 10)),
            None,
            "a run already recorded lost needs no other verdict"
        );
    }

    #[test]
    fn the_followed_standing_reads_the_run_the_record_names() {
        let (mut probes, start) = following();
        let unfollowed = ClusterNodeName::parse("node-4").expect("the test node name is valid");
        assert!(!probes.follows(&unfollowed));
        assert_eq!(
            probes.followed_standing(&unfollowed, start, INTERVAL),
            RunStanding::Unknown
        );
        assert!(probes.follows(&node()));
        assert_eq!(
            probes.followed_standing(&node(), start, INTERVAL),
            RunStanding::Unknown,
            "a run no probe has decided about is not unreachable"
        );
        assert!(probes.take(&HealthProbeAnswer::Failed, start));
        assert_eq!(
            probes.followed_standing(&node(), start, INTERVAL),
            probes.stands(start)
        );
        assert!(
            probes
                .followed_standing(&node(), start, INTERVAL)
                .is_unreachable()
        );
        assert!(probes.take(&answered(7), after(start, 1)));
        assert_eq!(
            probes.followed_standing(&node(), after(start, 1), INTERVAL),
            RunStanding::Answering
        );
        let recorded = BTreeMap::from([(node(), Some(ClusterNodeIncarnation::new(8)))]);
        assert!(probes.follow(&recorded));
        assert_eq!(
            probes.followed_standing(&node(), after(start, 1), INTERVAL),
            RunStanding::Unknown,
            "a newly recorded run starts unobserved"
        );
    }

    #[test]
    fn an_answer_an_undecided_probe_or_a_gap_ends_the_run_of_failures() {
        for interruption in [answered(7), HealthProbeAnswer::NotSent, answered(8)] {
            let (mut probes, start) = following();
            for second in 0..9 {
                probes.take(&HealthProbeAnswer::Failed, after(start, second));
            }
            probes.take(&interruption, after(start, 9));
            for second in 10..20 {
                probes.take(&HealthProbeAnswer::Failed, after(start, second));
                assert_eq!(
                    probes.ruled(false, after(start, second)),
                    None,
                    "{interruption:?}"
                );
            }
            assert_eq!(
                probes.ruled(false, after(start, 20)),
                Some(LossRuling::Record),
                "{interruption:?}"
            );
        }

        let (mut probes, start) = following();
        probes.take(&HealthProbeAnswer::Failed, start);
        assert_eq!(
            probes.stands(after(start, 10)),
            RunStanding::Unknown,
            "an observation as old as the interval decides nothing"
        );
        probes.take(&HealthProbeAnswer::Failed, after(start, 10));
        assert_eq!(probes.ruled(false, after(start, 10)), None);
        assert_eq!(probes.stands(after(start, 10)), RunStanding::Failing);
    }

    #[test]
    fn only_the_lost_run_itself_withdraws_its_verdict() {
        struct Step {
            answer: HealthProbeAnswer,
            standing: RunStanding,
            ruling: Option<LossRuling>,
        }
        let steps = [
            Step {
                answer: HealthProbeAnswer::Failed,
                standing: RunStanding::Failing,
                ruling: None,
            },
            Step {
                answer: HealthProbeAnswer::NotSent,
                standing: RunStanding::Unknown,
                ruling: None,
            },
            Step {
                answer: answered(8),
                standing: RunStanding::Unrecorded(ClusterNodeIncarnation::new(8)),
                ruling: None,
            },
            Step {
                answer: answered(6),
                standing: RunStanding::Failing,
                ruling: None,
            },
            Step {
                answer: answered(7),
                standing: RunStanding::Answering,
                ruling: Some(LossRuling::Withdraw),
            },
        ];
        let (mut probes, start) = following();
        let mut now = start;
        for Step {
            answer,
            standing,
            ruling,
        } in steps
        {
            now = after(now, 1);
            assert!(probes.take(&answer, now));
            assert_eq!(probes.stands(now), standing, "{answer:?}");
            assert_eq!(probes.ruled(true, now), ruling, "{answer:?}");
            assert_eq!(probes.ruled(false, now), None, "{answer:?}");
        }
    }

    #[test]
    fn a_newly_recorded_run_starts_unobserved_and_late_results_of_the_earlier_one_are_superseded() {
        let (mut probes, start) = following();
        for second in 0..=10 {
            probes.take(&HealthProbeAnswer::Failed, after(start, second));
        }
        assert_eq!(probes.stands(after(start, 10)), RunStanding::Silent);

        let successor = Some(ClusterNodeIncarnation::new(8));
        assert!(probes.follow(&BTreeMap::from([(node(), successor)])));
        assert!(
            !probes.take(&HealthProbeAnswer::Failed, after(start, 11)),
            "a probe sent while the earlier run was recorded says nothing about its successor"
        );
        assert_eq!(
            probes.standing(&node(), successor, after(start, 11), INTERVAL),
            RunStanding::Unknown
        );
        assert_eq!(probes.stands(after(start, 11)), RunStanding::Unknown);
        assert_eq!(
            probes.ruling(&run(8), false, after(start, 11), INTERVAL),
            None
        );
        assert!(probes.record(&node(), successor, &answered(8), after(start, 12), INTERVAL));
        assert_eq!(
            probes.standing(&node(), successor, after(start, 12), INTERVAL),
            RunStanding::Answering
        );
        assert!(
            !probes.record(&node(), successor, &answered(8), after(start, 12), INTERVAL),
            "a result no later than the latest is superseded"
        );

        assert!(probes.follow(&BTreeMap::new()));
        assert_eq!(
            probes.standing(&node(), successor, after(start, 12), INTERVAL),
            RunStanding::Unknown,
            "a node that left the membership is not followed"
        );
    }

    #[test]
    fn any_run_of_a_member_without_a_record_is_unrecorded_and_never_ruled_lost() {
        let mut probes = RunProbes::default();
        probes.follow(&BTreeMap::from([(node(), None)]));
        let start = Instant::now();
        assert!(probes.record(&node(), None, &answered(3), start, INTERVAL));
        assert_eq!(
            probes.standing(&node(), None, start, INTERVAL),
            RunStanding::Unrecorded(ClusterNodeIncarnation::new(3))
        );
        for second in 1..=20 {
            probes.record(
                &node(),
                None,
                &HealthProbeAnswer::Failed,
                after(start, second),
                INTERVAL,
            );
        }
        assert_eq!(
            probes.standing(&node(), None, after(start, 20), INTERVAL),
            RunStanding::Silent
        );
        assert_eq!(
            probes.ruling(&run(3), false, after(start, 20), INTERVAL),
            None,
            "a verdict is about a recorded run"
        );
    }

    #[test]
    fn a_run_is_present_from_its_first_answer_until_its_probes_fail_for_the_whole_interval() {
        let (mut probes, start) = following();
        let present = |probes: &RunProbes, now| probes.present_runs(now, INTERVAL);
        probes.take(&HealthProbeAnswer::Failed, start);
        assert!(
            present(&probes, start).is_empty(),
            "a run that never answered is not present"
        );
        probes.take(&answered(7), after(start, 1));
        assert_eq!(present(&probes, after(start, 1)), BTreeSet::from([run(7)]));
        for second in 2..=11 {
            probes.take(&HealthProbeAnswer::Failed, after(start, second));
            assert_eq!(
                present(&probes, after(start, second)),
                BTreeSet::from([run(7)]),
                "its probes have failed for less than the interval"
            );
        }
        probes.take(&HealthProbeAnswer::NotSent, after(start, 11));
        probes.take(&HealthProbeAnswer::Failed, after(start, 12));
        assert!(present(&probes, after(start, 12)).is_empty());

        probes.take(&answered(7), after(start, 13));
        assert_eq!(present(&probes, after(start, 13)), BTreeSet::from([run(7)]));
        assert!(
            present(&probes, after(start, 23)).is_empty(),
            "an answer as old as the interval leaves the run unknown"
        );
    }

    #[test]
    fn a_run_a_later_one_replaced_is_not_present_and_neither_is_the_later_one_until_it_is_recorded()
    {
        let (mut probes, start) = following();
        probes.take(&answered(7), start);
        probes.take(&answered(8), after(start, 1));
        assert!(probes.present_runs(after(start, 1), INTERVAL).is_empty());
        probes.take(&HealthProbeAnswer::Failed, after(start, 2));
        assert!(
            probes.present_runs(after(start, 2), INTERVAL).is_empty(),
            "the process that answered as the recorded run is gone"
        );

        let successor = Some(ClusterNodeIncarnation::new(8));
        probes.follow(&BTreeMap::from([(node(), successor)]));
        assert!(probes.present_runs(after(start, 3), INTERVAL).is_empty());
        probes.record(&node(), successor, &answered(8), after(start, 4), INTERVAL);
        assert_eq!(
            probes.present_runs(after(start, 4), INTERVAL),
            BTreeSet::from([run(8)])
        );
        probes.follow(&BTreeMap::new());
        assert!(
            probes.present_runs(after(start, 4), INTERVAL).is_empty(),
            "a node that left the membership is not followed"
        );
    }

    #[test]
    fn a_recorded_run_is_unprobed_until_the_first_probe_of_it_ends() {
        let (mut probes, start) = following();
        assert_eq!(
            probes.unprobed_runs(),
            BTreeSet::from([run(7)]),
            "no probe of the run has ended yet"
        );
        assert!(probes.present_runs(start, INTERVAL).is_empty());
        assert!(probes.take(&HealthProbeAnswer::Failed, start));
        assert!(
            probes.unprobed_runs().is_empty(),
            "a probe that failed has ended"
        );

        let successor = Some(ClusterNodeIncarnation::new(8));
        assert!(probes.follow(&BTreeMap::from([(node(), successor)])));
        assert_eq!(
            probes.unprobed_runs(),
            BTreeSet::from([run(8)]),
            "a newly recorded run starts unprobed"
        );
        assert!(
            !probes.take(&HealthProbeAnswer::Failed, after(start, 1)),
            "a probe sent while the earlier run was recorded says nothing about its successor"
        );
        assert_eq!(probes.unprobed_runs(), BTreeSet::from([run(8)]));
        assert!(probes.record(&node(), successor, &answered(8), after(start, 2), INTERVAL));
        assert!(probes.unprobed_runs().is_empty());
        assert_eq!(
            probes.present_runs(after(start, 2), INTERVAL),
            BTreeSet::from([run(8)])
        );

        let successor = Some(ClusterNodeIncarnation::new(9));
        assert!(probes.follow(&BTreeMap::from([(node(), successor)])));
        assert!(probes.record(
            &node(),
            successor,
            &HealthProbeAnswer::NotSent,
            after(start, 3),
            INTERVAL
        ));
        assert!(
            probes.unprobed_runs().is_empty(),
            "a probe this node had no capacity to send has ended too"
        );

        assert!(probes.follow(&BTreeMap::from([(node(), None)])));
        assert!(
            probes.unprobed_runs().is_empty(),
            "a member without a record names no run"
        );
        assert!(probes.follow(&BTreeMap::new()));
        assert!(
            probes.unprobed_runs().is_empty(),
            "a node that left the membership is not followed"
        );
    }

    #[test]
    fn an_answer_under_another_nodes_name_is_a_failure() {
        let (mut probes, start) = following();
        let impostor = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-2").expect("the test node name is valid"),
            ClusterNodeIncarnation::new(7),
        );
        assert!(probes.take(&HealthProbeAnswer::Answered(impostor), start));
        assert_eq!(probes.stands(start), RunStanding::Failing);
        assert!(probes.stands(start).is_unreachable());
    }
}
