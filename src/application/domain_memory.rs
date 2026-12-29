//! The memory planned for a domain's graph, as `DESCRIBE DOMAIN` and a scrape show it, and beside it
//! the branches that live in the domain and what its servers hold now.
//!
//! Layer: control plane.
//! - **Owns.** Planning the graphs of the committed schedule for whoever reads them, asking the
//!   servers that run a domain how many branches its partitions hold and how much memory they have,
//!   all at once, and matching each count with the partition the committed schedule names.
//! - **Depends on.** The committed schedule and the plan calculated from it, the live runs of the
//!   cluster, and the typed requests another server answers.
//! - **Must not know.** How a plan is calculated, how the owner of a partition counts its branches,
//!   how the lines read or how a series is encoded.
//!
//! The plan follows from the committed schedule alone. The counts and the memory are read when they
//! are asked for, and nothing keeps them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    num::NonZeroU64,
};

use error_stack::ResultExt as _;
use meticulous::OptionExt as _;
use nervix_consensus::Observer;
use nervix_interconnect::{CountBranchesRequest, CountBranchesResponse, PartitionBranchCount};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeName, ClusterSchedule, CreateParametrizer, DomainName,
    DomainStatus, InspectedNodeMemory, Model, NodeMemoryPlan, NodePlacement, ParametrizerName,
    PartitionEpochNumber, ScheduledDomain, Unit,
};
use tracing::warn;

use super::{AppError, memory_report::DomainMemoryText, session_service::SessionServiceImpl};
use crate::{
    metrics::{DomainMemoryPlans, PlannedMemorySeries},
    registry::placed_memory,
};

/// The memory planned for the units one server runs, in every domain.
pub(in crate::application) struct ServerMemoryPlans {
    server: ClusterNodeName,
    schedule: ClusterSchedule,
    plans: BTreeMap<DomainName, Vec<NodeMemoryPlan>>,
}

impl ServerMemoryPlans {
    /// Plans every domain of the committed schedule this node has applied.
    pub(in crate::application) async fn read(
        consensus: &Observer,
        server: &ClusterNodeName,
    ) -> Self {
        let schedule = consensus.current_schedule().await;
        let mut plans = BTreeMap::new();
        for (domain, scheduled) in &schedule.domains {
            nervix_primitives::task::consume_budget().await;
            match placed_memory(scheduled, std::slice::from_ref(server)) {
                Ok(placed) => {
                    plans.insert(domain.clone(), placed.plans);
                }
                // The change that committed the graph calculated the same plan first, so this says
                // that a stored graph is not one that calculation admits.
                Err(error) => warn!(
                    domain = domain.as_str(),
                    error = %format_args!("{error:#}"),
                    "cannot plan the memory of a committed graph"
                ),
            }
        }
        Self {
            server: server.clone(),
            schedule,
            plans,
        }
    }

    pub(in crate::application) fn series(&self) -> PlannedMemorySeries<'_> {
        let mut domains = Vec::with_capacity(self.plans.len());
        for (domain, plans) in &self.plans {
            if let Some(scheduled) = self.schedule.domain(domain) {
                domains.push(DomainMemoryPlans {
                    domain,
                    placement: &scheduled.placement,
                    plans,
                });
            }
        }
        PlannedMemorySeries {
            node: &self.server,
            domains,
        }
    }
}

/// Why a server that the committed schedule names is not asked.
const NOT_LIVE: &str = "the node is not live";

/// The branches that live under one parametrizer, beside the most it declares.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::application) struct LiveBranches {
    pub(in crate::application) parametrizer: ParametrizerName,
    pub(in crate::application) max_branches: NonZeroU64,
    pub(in crate::application) count: LiveBranchCount,
}

/// How many branches live under a parametrizer.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::application) enum LiveBranchCount {
    /// No branch runs while the domain is stopped.
    Stopped,
    Running {
        /// The branches of every partition whose owner counted them.
        counted: u64,
        /// How many partitions nobody counted, by the reason.
        uncounted: BTreeMap<Uncounted, NonZeroU64>,
    },
}

/// Why nobody counted the branches of a partition.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::application) enum Uncounted {
    /// No server runs the partition.
    WithoutServer,
    /// The server that runs the partition gave no answer.
    Unanswered {
        server: ClusterNodeName,
        reason: String,
    },
    /// The server that runs the partition has yet to install it as the committed schedule has it.
    NotInstalled { server: ClusterNodeName },
}

/// A partition as its owner names it.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct CountedPartition {
    parametrizer: ParametrizerName,
    unit: Unit,
    epoch: PartitionEpochNumber,
}

/// What a server answered when it was asked for the branches of its partitions.
#[derive(Debug)]
enum BranchCountAnswer {
    Counted(BTreeMap<CountedPartition, u64>),
    /// The request ended without an answer.
    Failed {
        reason: String,
    },
}

impl BranchCountAnswer {
    fn of(partitions: Vec<PartitionBranchCount>) -> Self {
        let mut counted = BTreeMap::new();
        for partition in partitions {
            let PartitionBranchCount {
                parametrizer,
                unit,
                epoch,
                branches,
            } = partition;
            let partition = CountedPartition {
                parametrizer,
                unit,
                epoch,
            };
            counted.insert(partition, branches);
        }
        Self::Counted(counted)
    }
}

/// The branches of one partition, or why nobody counted them.
enum PartitionCount {
    Counted(u64),
    Uncounted(Uncounted),
}

/// A parametrizer of a committed schedule, with the server that runs each of its partitions.
struct ScheduledParametrizer<'schedule> {
    declaration: &'schedule CreateParametrizer,
    epoch: PartitionEpochNumber,
    placement: &'schedule NodePlacement,
}

impl<'schedule> ScheduledParametrizer<'schedule> {
    /// Every parametrizer of `scheduled`, in order of name.
    fn all_of(scheduled: &'schedule ScheduledDomain) -> Vec<Self> {
        let mut parametrizers = Vec::new();
        for placed in scheduled.nodes() {
            if let Model::Parametrizer(declaration) = placed.node.config.as_ref() {
                parametrizers.push(Self {
                    declaration,
                    epoch: scheduled.schedule.partition_epoch_of(&declaration.name),
                    placement: placed.placement,
                });
            }
        }
        parametrizers
            .sort_unstable_by(|left, right| left.declaration.name.cmp(&right.declaration.name));
        parametrizers
    }

    /// The branches of every partition by what its owner answered. An owner that runs another
    /// revision than the committed one names other partitions, or another epoch of them, and those
    /// count for nothing here.
    fn count(&self, answers: &BTreeMap<ClusterNodeName, BranchCountAnswer>) -> LiveBranchCount {
        let mut counted = 0_u64;
        let mut uncounted = BTreeMap::new();
        for (unit, scheduled) in &self.placement.units {
            match self.count_of(*unit, scheduled.execution_node(), answers) {
                PartitionCount::Counted(branches) => {
                    counted = counted
                        .checked_add(branches)
                        .assured("the servers hold fewer than 2^64 branches in all");
                }
                PartitionCount::Uncounted(because) => match uncounted.entry(because) {
                    Entry::Vacant(entry) => {
                        entry.insert(NonZeroU64::MIN);
                    }
                    Entry::Occupied(mut entry) => {
                        let partitions = entry.get_mut();
                        *partitions = partitions
                            .checked_add(1)
                            .assured("a parametrizer has fewer than 2^32 partitions");
                    }
                },
            }
        }
        LiveBranchCount::Running { counted, uncounted }
    }

    fn count_of(
        &self,
        unit: Unit,
        owner: Option<&ClusterNodeName>,
        answers: &BTreeMap<ClusterNodeName, BranchCountAnswer>,
    ) -> PartitionCount {
        let Some(server) = owner else {
            return PartitionCount::Uncounted(Uncounted::WithoutServer);
        };
        let counted = match answers.get(server) {
            Some(BranchCountAnswer::Counted(counted)) => counted,
            Some(BranchCountAnswer::Failed { reason }) => {
                return PartitionCount::Uncounted(Uncounted::Unanswered {
                    server: server.clone(),
                    reason: reason.clone(),
                });
            }
            None => {
                return PartitionCount::Uncounted(Uncounted::Unanswered {
                    server: server.clone(),
                    reason: NOT_LIVE.to_owned(),
                });
            }
        };
        let partition = CountedPartition {
            parametrizer: self.declaration.name.clone(),
            unit,
            epoch: self.epoch,
        };
        match counted.get(&partition) {
            Some(branches) => PartitionCount::Counted(*branches),
            None => PartitionCount::Uncounted(Uncounted::NotInstalled {
                server: server.clone(),
            }),
        }
    }
}

impl SessionServiceImpl {
    /// The `DESCRIBE DOMAIN` lines for the memory of `domain`; none for a domain whose graph holds
    /// nothing. Only the servers that run a part of the graph are asked, and the wait for each of
    /// them ends with its answer or with the server.
    pub(in crate::application) async fn describe_domain_memory(
        &self,
        domain: &DomainName,
    ) -> Vec<String> {
        let inputs = self.inner.consensus.domain_planning_inputs(domain).await;
        let Some(scheduled) = inputs.scheduled() else {
            return Vec::new();
        };
        let live = self.member_runs().await.voter_identities();
        let live_nodes = live
            .iter()
            .map(|run| run.node_id().clone())
            .collect::<Vec<_>>();
        let placed = match placed_memory(scheduled, &live_nodes) {
            Ok(placed) => placed,
            // The reply's reporting boundary: the whole chain of contexts, on one line.
            Err(error) => return vec![format!("memory plan: {error:#}")],
        };
        if placed.plans.is_empty() {
            return Vec::new();
        }
        let running = match inputs.state() {
            Some(state) => state.status != DomainStatus::Stopped,
            None => false,
        };
        let parametrizers = ScheduledParametrizer::all_of(scheduled);
        let mut owners = BTreeSet::new();
        if running {
            for parametrizer in &parametrizers {
                for scheduled in parametrizer.placement.units.values() {
                    owners.extend(scheduled.execution_node());
                }
            }
        }
        let servers = placed.servers();
        let mut asked_for_memory = BTreeSet::new();
        let mut asked_for_branches = Vec::new();
        for run in &live {
            if servers.contains(run.node_id()) {
                asked_for_memory.insert(run.clone());
            }
            if owners.contains(run.node_id()) {
                asked_for_branches.push(run);
            }
        }
        let (mut memory, answers) = futures_util::future::join(
            self.server_memory(&asked_for_memory),
            self.branch_counts(domain, asked_for_branches),
        )
        .await;
        for server in servers {
            if !memory.contains_key(server) {
                let reason = NOT_LIVE.to_owned();
                memory.insert(server.clone(), InspectedNodeMemory::Unavailable { reason });
            }
        }
        let mut branches = Vec::with_capacity(parametrizers.len());
        for parametrizer in &parametrizers {
            let count = if running {
                parametrizer.count(&answers)
            } else {
                LiveBranchCount::Stopped
            };
            branches.push(LiveBranches {
                parametrizer: parametrizer.declaration.name.clone(),
                max_branches: parametrizer.declaration.max_branches,
                count,
            });
        }
        DomainMemoryText {
            placed: &placed,
            branches: &branches,
            servers: &memory,
        }
        .lines()
    }

    /// Asks each of `runs` how many branches its partitions of `domain` hold, all at once. A request
    /// has no timer: a server that is live answers, and one that leaves ends its request through the
    /// transport's liveness.
    async fn branch_counts(
        &self,
        domain: &DomainName,
        runs: Vec<&ClusterNodeIdentity>,
    ) -> BTreeMap<ClusterNodeName, BranchCountAnswer> {
        let local = self.inner.consensus.local_node_id();
        let answers = futures_util::future::join_all(runs.into_iter().map(|run| async move {
            let server = run.node_id();
            if server == local {
                let counts = self.inner.runtime.owned_branch_counts(domain).await;
                return (server.clone(), BranchCountAnswer::of(counts));
            }
            let request = CountBranchesRequest {
                domain: domain.clone(),
            };
            let answer = match self.inner.interconnect.request(server, request).await {
                Ok(CountBranchesResponse { partitions }) => BranchCountAnswer::of(partitions),
                // The reply's reporting boundary: the whole chain of contexts, on one line.
                Err(error) => BranchCountAnswer::Failed {
                    reason: format!("{error:#}"),
                },
            };
            (server.clone(), answer)
        }))
        .await;
        answers.into_iter().collect()
    }

    /// Answers another node how many branches the partitions hold that this one owns.
    pub(super) fn register_branch_count_handler(&self) -> error_stack::Result<(), AppError> {
        let runtime = self.inner.runtime.clone();
        self.inner
            .interconnect
            .register_handler::<CountBranchesRequest, _, _>(move |_context, request| {
                let runtime = runtime.clone();
                async move {
                    CountBranchesResponse {
                        partitions: runtime.owned_branch_counts(&request.domain).await,
                    }
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)
    }
}

#[cfg(test)]
mod tests;
