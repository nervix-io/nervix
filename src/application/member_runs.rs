//! The run of every member that placement counts on.
//!
//! Layer: control plane.
//! - **Owns.** Judging, from the committed members, their records and the recorded verdicts about
//!   them, and from this node's own probes, which members keep the work they own, which run of each
//!   is the current one, and which may take new work.
//! - **Depends on.** The committed schedule topology and the cluster handle's run evidence.
//! - **Must not know.** Gossip liveness, schedules, how a verdict is recorded or how a unit moves.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "judges the member runs placement counts on")
)]

use std::collections::{BTreeMap, BTreeSet};

use nervix_consensus::{CountedNodes, ScheduleTopologyInputs, TransactionScheduleEligibility};
use nervix_interconnect::RunStanding;
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, CommittedNodeRecord, DomainName,
};

use super::session_service::SessionServiceImpl;
use crate::cluster::RunEvidence;

/// The members placement counts on, each with its current run.
///
/// A member counts until its recorded run is recorded lost and this node's latest probe of it
/// failed too. A verdict this node's probes do not bear out, such as one a new leader finds, moves
/// nothing: it is withdrawn, or the probes come to bear it out.
///
/// A member whose run could not build the committed graphs, and so runs none, does not count either
/// while another voter does: it answers and votes, and runs none of the work it owns. When no voter
/// runs graphs, nothing could take that work, so every member keeps its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct MemberRuns {
    runs: BTreeMap<ClusterNodeName, MemberRun>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MemberRun {
    /// The member's newest known run: the one its committed record names, or a later one that
    /// answered a probe.
    identity: ClusterNodeIdentity,
    /// Whether that run committed the member's record. One that has not yet takes no new work.
    recorded: bool,
    /// Whether the run is recorded lost, or this node's probes of it have failed for long enough
    /// to record it so. It keeps its work until both hold, and takes no new work under either.
    doubted: bool,
    /// Whether the run advertised that it is terminating.
    terminating: bool,
    voter: bool,
    cordoned: bool,
}

impl MemberRun {
    /// Whether nothing recorded or observed about the run keeps new work away from it.
    const fn is_open(&self) -> bool {
        self.voter && !self.doubted && !self.cordoned && !self.terminating
    }

    /// Whether placement may give the run new work: it is open and committed its record.
    const fn takes_new_work(&self) -> bool {
        self.is_open() && self.recorded
    }
}

impl MemberRuns {
    pub(in crate::application) fn of(
        topology: &ScheduleTopologyInputs,
        evidence: &RunEvidence,
    ) -> Self {
        let mut runs = Self::answering(topology, evidence);
        let another_voter_runs_graphs = runs
            .runs
            .values()
            .any(|run| run.voter && !evidence.runs_no_graph(&run.identity));
        if another_voter_runs_graphs {
            runs.runs
                .retain(|_, run| !evidence.runs_no_graph(&run.identity));
        }
        runs
    }

    /// The members that are not lost, whether or not they run graphs.
    fn answering(topology: &ScheduleTopologyInputs, evidence: &RunEvidence) -> Self {
        let voters = topology.voters().iter().collect::<BTreeSet<_>>();
        let cordoned = topology.cordoned().iter().collect::<BTreeSet<_>>();
        let lost = topology
            .lost_runs()
            .iter()
            .map(ClusterNodeIdentity::node_id)
            .collect::<BTreeSet<_>>();
        let mut runs = BTreeMap::new();
        for member in topology.members() {
            let recorded = topology
                .records()
                .get(member)
                .map(|committed| committed.record.identity().incarnation());
            let standing = evidence.standing(member, recorded);
            let newest = match (standing, recorded) {
                (RunStanding::Unrecorded(incarnation), _) => incarnation,
                (_, Some(incarnation)) => incarnation,
                // A member that never committed a record counts only while a run of it answers.
                (_, None) => continue,
            };
            let recorded_lost = lost.contains(member);
            if recorded_lost && standing.is_unreachable() {
                continue;
            }
            let identity = ClusterNodeIdentity::new(member.clone(), newest);
            let terminating = evidence.is_terminating(&identity);
            runs.insert(
                member.clone(),
                MemberRun {
                    identity,
                    recorded: recorded == Some(newest),
                    doubted: recorded_lost || standing == RunStanding::Silent,
                    terminating,
                    voter: voters.contains(member),
                    cordoned: cordoned.contains(member),
                },
            );
        }
        Self { runs }
    }

    /// Whether this node's probes decided about every voter: one of its runs answered, or its
    /// recorded run stayed silent for the whole node-unavailability interval.
    #[cfg(feature = "testing")]
    pub(in crate::application) fn every_voter_is_judged(
        topology: &ScheduleTopologyInputs,
        evidence: &RunEvidence,
    ) -> bool {
        topology.voters().iter().all(|voter| {
            let recorded = topology
                .records()
                .get(voter)
                .map(|committed| committed.record.identity().incarnation());
            match evidence.standing(voter, recorded) {
                RunStanding::Answering | RunStanding::Unrecorded(_) | RunStanding::Silent => true,
                RunStanding::Unknown | RunStanding::Failing => false,
            }
        })
    }

    /// Whether `member` counts: work can be handed to it and taken from it.
    pub(in crate::application) fn counts(&self, member: &ClusterNodeName) -> bool {
        self.runs.contains_key(member)
    }

    /// The current run identity of `member` if it counts.
    pub(in crate::application) fn identity(
        &self,
        member: &ClusterNodeName,
    ) -> Option<&ClusterNodeIdentity> {
        self.runs.get(member).map(|run| &run.identity)
    }

    /// Whether `member` counts and advertised that it is terminating.
    pub(in crate::application) fn is_terminating(&self, member: &ClusterNodeName) -> bool {
        self.runs.get(member).is_some_and(|run| run.terminating)
    }

    /// Every member that counts, voter or learner, in name order.
    pub(in crate::application) fn members(&self) -> impl Iterator<Item = &ClusterNodeName> {
        self.runs.keys()
    }

    /// The current run of every member that counts.
    pub(in crate::application) fn incarnations(
        &self,
    ) -> BTreeMap<ClusterNodeName, ClusterNodeIncarnation> {
        self.runs
            .iter()
            .map(|(member, run)| (member.clone(), run.identity.incarnation()))
            .collect()
    }

    /// The voters that count, in name order: the ones that keep the work they own.
    pub(in crate::application) fn voters(&self) -> impl Iterator<Item = &ClusterNodeName> {
        self.runs
            .iter()
            .filter(|(_, run)| run.voter)
            .map(|(member, _)| member)
    }

    /// The current runs of the voters that count.
    pub(in crate::application) fn voter_identities(&self) -> BTreeSet<ClusterNodeIdentity> {
        self.runs
            .values()
            .filter(|run| run.voter)
            .map(|run| run.identity.clone())
            .collect()
    }

    /// The current runs nothing keeps new work away from, whether or not each has committed its
    /// record. A plan is fenced by these, and a run's record is fenced with the committed topology.
    pub(in crate::application) fn open_identities(&self) -> BTreeSet<ClusterNodeIdentity> {
        self.runs
            .values()
            .filter(|run| run.is_open())
            .map(|run| run.identity.clone())
            .collect()
    }

    /// What these runs say about `nodes`: which of them keep their work, and which of those a change
    /// uses take new work. A change made while they counted may still be made while they say the
    /// same about the nodes it counts on. Anything else that changed, such as a cordoned run that
    /// began to terminate, changes no plan.
    pub(in crate::application) fn eligibility(
        &self,
        domain: DomainName,
        nodes: CountedNodes,
    ) -> TransactionScheduleEligibility {
        TransactionScheduleEligibility::of_nodes(
            domain,
            nodes,
            &self.voter_identities(),
            &self.open_identities(),
        )
    }

    /// The members placement may give new work, in name order.
    pub(in crate::application) fn candidates(&self) -> impl Iterator<Item = &ClusterNodeName> {
        self.runs
            .iter()
            .filter(|(_, run)| run.takes_new_work())
            .map(|(member, _)| member)
    }

    /// The committed record of every voter that counts under the run that committed it.
    pub(in crate::application) fn current_records(
        &self,
        topology: &ScheduleTopologyInputs,
    ) -> BTreeMap<ClusterNodeName, CommittedNodeRecord> {
        self.runs
            .iter()
            .filter(|(_, run)| run.voter && run.recorded)
            .filter_map(|(member, _)| {
                let committed = topology.records().get(member)?;
                Some((member.clone(), committed.clone()))
            })
            .collect()
    }

    /// The voters that count and advertised that they are terminating.
    pub(in crate::application) fn terminating_voters(&self) -> BTreeSet<ClusterNodeName> {
        self.runs
            .iter()
            .filter(|(_, run)| run.voter && run.terminating)
            .map(|(member, _)| member.clone())
            .collect()
    }
}

impl SessionServiceImpl {
    /// The member runs placement counts on now, as this node's applied state, its own probes and
    /// the progress the runs reported to it have them.
    pub(in crate::application) async fn member_runs(&self) -> MemberRuns {
        let topology = self.inner.consensus.schedule_topology();
        let evidence = self.run_evidence().await;
        MemberRuns::of(&topology, &evidence)
    }

    /// What this node knows first-hand of the members' runs, with the ones that run no graph.
    pub(in crate::application) async fn run_evidence(&self) -> RunEvidence {
        let without_graphs = self.incarnations_without_graphs();
        self.inner
            .cluster
            .run_evidence()
            .await
            .with_runs_without_graphs(without_graphs)
    }

    /// The incarnations that run no graph because they could not build the committed ones, as this
    /// node knows while it leads. A node that does not lead knows of itself alone.
    pub(in crate::application) fn incarnations_without_graphs(
        &self,
    ) -> BTreeSet<ClusterNodeIdentity> {
        let term = match self.inner.consensus.current_leader_tenure() {
            Some(tenure) => tenure.term(),
            None => return BTreeSet::new(),
        };
        self.inner
            .application_progress
            .incarnations_without_graphs(term)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use meticulous::ResultExt as _;
    use nervix_arbitrary::{Arbitrary, Domain};
    use nervix_interconnect::{HealthProbeAnswer, RunProbes};
    use nervix_primitives::time::Instant;

    use super::*;

    const INTERVAL: Duration = Duration::from_secs(10);

    fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).expect("the test node name is valid")
    }

    fn run(name: &str, incarnation: u64) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(node(name), ClusterNodeIncarnation::new(incarnation))
    }

    fn committed(identity: &ClusterNodeIdentity) -> CommittedNodeRecord {
        let mut committed = Arbitrary::new(&[], Domain::Vocabulary).committed_node_record();
        committed.record.claim.identity = identity.clone();
        committed
    }

    /// Three voters, each with the record of its run 1.
    fn topology() -> ScheduleTopologyInputs {
        let names = ["node-1", "node-2", "node-3"];
        let mut topology = ScheduleTopologyInputs::of_voters(names.map(node));
        for name in names {
            topology = topology.with_record(committed(&run(name, 1)));
        }
        topology
    }

    /// Node-1's evidence after `answers` came back from the peers of `topology`, one second apart.
    fn evidence(
        topology: &ScheduleTopologyInputs,
        answers: &[(&str, HealthProbeAnswer)],
    ) -> RunEvidence {
        let mut probes = RunProbes::default();
        let members = topology
            .members()
            .iter()
            .filter(|member| **member != node("node-1"))
            .map(|member| {
                let recorded = topology
                    .records()
                    .get(member)
                    .map(|committed| committed.record.identity().incarnation());
                (member.clone(), recorded)
            })
            .collect::<BTreeMap<_, _>>();
        probes.follow(&members);
        let mut now = Instant::now();
        for (name, answer) in answers {
            now = now
                .checked_add(Duration::from_secs(1))
                .expect("a short test duration fits the clock");
            let member = node(name);
            let recorded = members.get(&member).copied().flatten();
            probes.record(&member, recorded, answer, now, INTERVAL);
        }
        RunEvidence::of_probes(run("node-1", 1), probes, now, INTERVAL)
    }

    fn answered(name: &str, incarnation: u64) -> (&str, HealthProbeAnswer) {
        (name, HealthProbeAnswer::Answered(run(name, incarnation)))
    }

    /// Node-3's probes failing without a break for the whole interval.
    fn silent_node_3() -> Vec<(&'static str, HealthProbeAnswer)> {
        vec![("node-3", HealthProbeAnswer::Failed); 11]
    }

    fn names<'a>(members: impl Iterator<Item = &'a ClusterNodeName>) -> Vec<&'a str> {
        members.map(ClusterNodeName::as_str).collect()
    }

    #[test]
    fn a_member_counts_before_any_probe_of_it_and_while_its_probes_fail() {
        let topology = topology();
        for answers in [
            Vec::new(),
            vec![answered("node-3", 1)],
            vec![("node-3", HealthProbeAnswer::Failed)],
            vec![("node-3", HealthProbeAnswer::NotSent)],
        ] {
            let runs = MemberRuns::of(&topology, &evidence(&topology, &answers));
            assert_eq!(
                names(runs.voters()),
                ["node-1", "node-2", "node-3"],
                "{answers:?}"
            );
            assert_eq!(
                names(runs.candidates()),
                ["node-1", "node-2", "node-3"],
                "{answers:?}"
            );
        }
    }

    #[test]
    fn a_silent_member_keeps_its_work_and_takes_none_until_it_is_recorded_lost() {
        let topology = topology();
        let silent = evidence(&topology, &silent_node_3());
        let runs = MemberRuns::of(&topology, &silent);
        assert_eq!(names(runs.voters()), ["node-1", "node-2", "node-3"]);
        assert_eq!(names(runs.candidates()), ["node-1", "node-2"]);

        let lost = topology.with_lost_run(run("node-3", 1));
        let runs = MemberRuns::of(&lost, &silent);
        assert_eq!(names(runs.members()), ["node-1", "node-2"]);
        assert_eq!(names(runs.voters()), ["node-1", "node-2"]);
        assert_eq!(names(runs.candidates()), ["node-1", "node-2"]);
        assert_eq!(
            runs.voter_identities(),
            BTreeSet::from([run("node-1", 1), run("node-2", 1)])
        );
        assert!(!runs.current_records(&lost).contains_key(&node("node-3")));
        assert!(!runs.incarnations().contains_key(&node("node-3")));
    }

    #[test]
    fn a_verdict_moves_nothing_until_this_nodes_own_probe_bears_it_out() {
        let lost = topology().with_lost_run(run("node-3", 1));
        for (answers, keeps) in [
            (Vec::new(), true),
            (vec![answered("node-3", 1)], true),
            (vec![answered("node-3", 2)], true),
            (vec![("node-3", HealthProbeAnswer::NotSent)], true),
            (vec![("node-3", HealthProbeAnswer::Failed)], false),
        ] {
            let runs = MemberRuns::of(&lost, &evidence(&lost, &answers));
            assert_eq!(
                names(runs.voters()).contains(&"node-3"),
                keeps,
                "{answers:?}"
            );
            assert_eq!(
                names(runs.candidates()),
                ["node-1", "node-2"],
                "a run recorded lost takes no new work: {answers:?}"
            );
        }
    }

    #[test]
    fn a_run_without_graphs_counts_only_while_no_other_voter_runs_any() {
        let topology = topology();
        let answering = evidence(&topology, &[answered("node-2", 1), answered("node-3", 1)]);
        let refusing = answering
            .clone()
            .with_runs_without_graphs(BTreeSet::from([run("node-3", 1)]));
        let runs = MemberRuns::of(&topology, &refusing);
        assert_eq!(names(runs.members()), ["node-1", "node-2"]);
        assert_eq!(names(runs.voters()), ["node-1", "node-2"]);
        assert_eq!(names(runs.candidates()), ["node-1", "node-2"]);
        assert!(
            !runs
                .current_records(&topology)
                .contains_key(&node("node-3"))
        );

        let earlier_run = answering
            .clone()
            .with_runs_without_graphs(BTreeSet::from([run("node-3", 0)]));
        assert_eq!(
            MemberRuns::of(&topology, &earlier_run),
            MemberRuns::of(&topology, &answering),
            "an earlier run's refusal says nothing about the run that answers now"
        );

        let every_run = ["node-1", "node-2", "node-3"].map(|name| run(name, 1));
        let nobody = answering
            .clone()
            .with_runs_without_graphs(BTreeSet::from(every_run));
        assert_eq!(
            MemberRuns::of(&topology, &nobody),
            MemberRuns::of(&topology, &answering),
            "work no other voter could take stays with its owners"
        );

        let with_learner = topology.with_learner(node("node-4"));
        let only_a_learner_runs_graphs = evidence(&with_learner, &[answered("node-4", 5)])
            .with_runs_without_graphs(BTreeSet::from(
                ["node-1", "node-2", "node-3"].map(|name| run(name, 1)),
            ));
        assert_eq!(
            names(MemberRuns::of(&with_learner, &only_a_learner_runs_graphs).voters()),
            ["node-1", "node-2", "node-3"],
            "a learner takes no work, so it does not take over a voter's"
        );
    }

    #[test]
    fn a_later_run_that_answers_keeps_the_work_and_takes_none_before_it_is_recorded() {
        let topology = topology();
        let runs = MemberRuns::of(&topology, &evidence(&topology, &[answered("node-3", 2)]));
        assert_eq!(names(runs.voters()), ["node-1", "node-2", "node-3"]);
        assert_eq!(names(runs.candidates()), ["node-1", "node-2"]);
        assert_eq!(
            runs.incarnations().get(&node("node-3")),
            Some(&ClusterNodeIncarnation::new(2))
        );
        assert!(runs.open_identities().contains(&run("node-3", 2)));
        assert!(
            !runs
                .current_records(&topology)
                .contains_key(&node("node-3"))
        );

        let recorded = topology.with_record(committed(&run("node-3", 2)));
        let runs = MemberRuns::of(&recorded, &evidence(&recorded, &[answered("node-3", 2)]));
        assert_eq!(names(runs.candidates()), ["node-1", "node-2", "node-3"]);
    }

    #[test]
    fn a_member_without_a_record_counts_only_while_a_run_of_it_answers() {
        let topology = topology().with_learner(node("node-4"));
        let unheard = MemberRuns::of(&topology, &evidence(&topology, &[]));
        assert!(!names(unheard.members()).contains(&"node-4"));
        let heard = MemberRuns::of(&topology, &evidence(&topology, &[answered("node-4", 5)]));
        assert!(names(heard.members()).contains(&"node-4"));
        assert!(!names(heard.voters()).contains(&"node-4"));
        assert!(!names(heard.candidates()).contains(&"node-4"));
    }

    #[test]
    fn this_node_answers_for_its_own_run() {
        let topology = topology().with_lost_run(run("node-1", 1));
        let runs = MemberRuns::of(&topology, &evidence(&topology, &[]));
        assert!(
            names(runs.voters()).contains(&"node-1"),
            "an earlier leader's verdict about this node does not move its work"
        );
        assert!(!names(runs.candidates()).contains(&"node-1"));

        let restarted = RunEvidence::of_probes(
            run("node-1", 2),
            RunProbes::default(),
            Instant::now(),
            INTERVAL,
        );
        let runs = MemberRuns::of(&topology, &restarted);
        assert_eq!(
            runs.incarnations().get(&node("node-1")),
            Some(&ClusterNodeIncarnation::new(2))
        );
        assert!(!names(runs.candidates()).contains(&"node-1"));
    }

    /// What `runs` say about `nodes`.
    fn eligibility_of(runs: &MemberRuns, nodes: &[&str]) -> TransactionScheduleEligibility {
        let domain = "orders".parse().assured("the test names a valid domain");
        runs.eligibility(
            domain,
            CountedNodes::used(nodes.iter().map(|name| node(name))),
        )
    }

    #[test]
    fn eligibility_tracks_a_used_voters_termination_run_and_cordon_and_nothing_of_a_learner() {
        let used: &[&str] = &["node-1", "node-3", "learner"];
        let planned_topology = topology().with_learner(node("learner"));
        let planned_evidence = evidence(&planned_topology, &[answered("node-3", 1)]);
        let planned = MemberRuns::of(&planned_topology, &planned_evidence);

        let terminating = planned_evidence.clone().with_terminating(run("node-3", 1));
        let changed = MemberRuns::of(&planned_topology, &terminating);
        assert_ne!(changed.open_identities(), planned.open_identities());
        assert_eq!(changed.voter_identities(), planned.voter_identities());
        assert_ne!(
            eligibility_of(&changed, used),
            eligibility_of(&planned, used)
        );
        assert_eq!(
            eligibility_of(&changed, &["node-1"]),
            eligibility_of(&planned, &["node-1"]),
            "a run of a node a change does not use decides nothing about it"
        );
        assert_eq!(
            changed.terminating_voters(),
            BTreeSet::from([node("node-3")])
        );

        let restarted = evidence(&planned_topology, &[answered("node-3", 2)]);
        let changed = MemberRuns::of(&planned_topology, &restarted);
        assert_ne!(changed.voter_identities(), planned.voter_identities());
        assert_ne!(
            eligibility_of(&changed, used),
            eligibility_of(&planned, used)
        );
        assert_eq!(
            eligibility_of(&changed, &["node-1"]),
            eligibility_of(&planned, &["node-1"])
        );

        let failing = evidence(
            &planned_topology,
            &[answered("node-3", 1), ("node-3", HealthProbeAnswer::Failed)],
        );
        assert_eq!(
            eligibility_of(&MemberRuns::of(&planned_topology, &failing), used),
            eligibility_of(&planned, used),
            "a probe that fails once changes no plan"
        );

        let learner = evidence(&planned_topology, &[answered("learner", 1)])
            .with_terminating(run("learner", 1));
        let unchanged = MemberRuns::of(&planned_topology, &learner);
        assert_eq!(unchanged.open_identities(), planned.open_identities());
        assert_eq!(unchanged.voter_identities(), planned.voter_identities());
        assert_eq!(
            eligibility_of(&unchanged, used),
            eligibility_of(&planned, used)
        );

        // A cordoned owner that begins to terminate was no destination before it did.
        let cordoned = planned_topology.with_cordon(node("node-3"));
        let before = MemberRuns::of(&cordoned, &planned_evidence);
        let after = MemberRuns::of(&cordoned, &terminating);
        assert_eq!(after.open_identities(), before.open_identities());
        assert_eq!(after.voter_identities(), before.voter_identities());
        assert_eq!(eligibility_of(&after, used), eligibility_of(&before, used));
        assert_ne!(
            eligibility_of(&MemberRuns::of(&cordoned, &restarted), used),
            eligibility_of(&before, used)
        );
    }
}
