//! The memory of a domain's graph, as `DESCRIBE DOMAIN` reports it: what is planned for it, what
//! every server holds for it now and the branches that live in it. A scrape shows the planned part
//! for its own server.
//!
//! Layer: control plane.
//! - **Owns.** Planning the graphs of the committed schedule for whoever reads them, asking the live
//!   servers what they hold for a domain and how many branches its partitions there have, all at
//!   once, matching each count with the partition the committed schedule names, and naming the
//!   servers that owe an answer.
//! - **Depends on.** The committed schedule and the plan calculated from it, the live runs of the
//!   cluster, and the typed requests another server answers.
//! - **Must not know.** How a plan is calculated, how a server measures what it holds, how the owner
//!   of a partition counts its branches, how the lines read or how a series is encoded.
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
use nervix_interconnect::{
    CountBranchesRequest, CountBranchesResponse, DescribeDomainMemoryRequest, PartitionBranchCount,
};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeName, ClusterSchedule, CreateParametrizer, DomainMemory,
    DomainName, DomainStatus, LiveBranchCount, LiveBranches, Model, NodeMemoryPlan, NodePlacement,
    ParametrizerName, PartitionEpochNumber, ScheduledDomain, Uncounted, UncountedPartitions, Unit,
};
use tracing::warn;

use super::{
    AppError,
    node_memory::{DOES_NOT_ADD_UP, JOINED_LATER, NOT_LIVE},
    session_service::SessionServiceImpl,
};
use crate::{
    metrics::{DomainMemoryPlans, PlannedMemorySeries},
    registry::{MemoryPlanningError, PlacedMemory, placed_memory},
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

/// A partition as its owner names it.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct CountedPartition {
    parametrizer: ParametrizerName,
    unit: Unit,
    epoch: PartitionEpochNumber,
}

/// What a server answered when it was asked for the branches of its partitions.
#[derive(Debug, PartialEq, Eq)]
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

/// What each run that was asked for its branches answered.
struct BranchCountAnswers {
    by_run: BTreeMap<ClusterNodeIdentity, BranchCountAnswer>,
}

impl BranchCountAnswers {
    /// The answer of each run in `owners`, the runs that own a partition once every answer is in. A
    /// run that was not asked has the reason in place of a count. An answer of a run that has ended
    /// is dropped, because its branches ended with it.
    fn of_live_runs<'runs>(
        mut self,
        owners: impl IntoIterator<Item = &'runs ClusterNodeIdentity>,
    ) -> BTreeMap<ClusterNodeName, BranchCountAnswer> {
        let mut shown = BTreeMap::new();
        for run in owners {
            let answer = match self.by_run.remove(run) {
                Some(answer) => answer,
                None => BranchCountAnswer::Failed {
                    reason: JOINED_LATER.to_owned(),
                },
            };
            shown.insert(run.node_id().clone(), answer);
        }
        shown
    }
}

/// The branches of one partition, or why nobody counted them.
enum PartitionCount<'schedule> {
    Counted {
        server: &'schedule ClusterNodeName,
        branches: u64,
    },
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
            let because = match self.count_of(*unit, scheduled.execution_node(), answers) {
                PartitionCount::Counted { server, branches } => {
                    if let Some(sum) = counted.checked_add(branches) {
                        counted = sum;
                        continue;
                    }
                    Uncounted::Unanswered {
                        server: server.clone(),
                        reason: DOES_NOT_ADD_UP.to_owned(),
                    }
                }
                PartitionCount::Uncounted(because) => because,
            };
            match uncounted.entry(because) {
                Entry::Vacant(entry) => {
                    entry.insert(NonZeroU64::MIN);
                }
                Entry::Occupied(mut entry) => {
                    let partitions: &mut NonZeroU64 = entry.get_mut();
                    *partitions = partitions
                        .checked_add(1)
                        .assured("a parametrizer has fewer than 2^32 partitions");
                }
            }
        }
        let uncounted = uncounted
            .into_iter()
            .map(|(because, partitions)| UncountedPartitions {
                because,
                partitions,
            })
            .collect();
        LiveBranchCount::Running { counted, uncounted }
    }

    fn count_of(
        &self,
        unit: Unit,
        owner: Option<&'schedule ClusterNodeName>,
        answers: &BTreeMap<ClusterNodeName, BranchCountAnswer>,
    ) -> PartitionCount<'schedule> {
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
            Some(branches) => PartitionCount::Counted {
                server,
                branches: *branches,
            },
            None => PartitionCount::Uncounted(Uncounted::NotInstalled {
                server: server.clone(),
            }),
        }
    }
}

impl SessionServiceImpl {
    /// The memory of `domain`: what is planned for its graph and what every server holds for it now.
    ///
    /// Every live server is asked, because one that runs no part of the graph may still hold
    /// something for it, such as the rows of a subscriber. The wait for each of them ends with its
    /// answer or with the server. A server can restart or leave while the others still answer, so
    /// the live runs are read again after the last answer, and the answers are shown for those.
    pub(in crate::application) async fn domain_memory(
        &self,
        domain: &DomainName,
    ) -> error_stack::Result<DomainMemory, MemoryPlanningError> {
        let inputs = self.inner.consensus.domain_planning_inputs(domain).await;
        let asked = self.member_runs().await.voter_identities();
        let asked_nodes = asked
            .iter()
            .map(|run| run.node_id().clone())
            .collect::<Vec<_>>();
        let mut placed = PlacedMemory::default();
        let mut parametrizers = Vec::new();
        // A domain without a Model has no schedule, and nothing is planned for it.
        if let Some(scheduled) = inputs.scheduled() {
            placed = placed_memory(scheduled, &asked_nodes)?;
            parametrizers = ScheduledParametrizer::all_of(scheduled);
        }
        let running = match inputs.state() {
            Some(state) => state.status != DomainStatus::Stopped,
            None => false,
        };
        let mut owners = BTreeSet::new();
        if running {
            for parametrizer in &parametrizers {
                for scheduled in parametrizer.placement.units.values() {
                    owners.extend(scheduled.execution_node());
                }
            }
        }
        let owns_a_partition = |run: &&ClusterNodeIdentity| owners.contains(run.node_id());
        let asked_for_branches = asked.iter().filter(owns_a_partition).collect();
        let (held, counts) = futures_util::future::join(
            self.inner
                .node_memory
                .ask_about(domain, asked_nodes, &self.inner.interconnect),
            self.branch_counts(domain, asked_for_branches),
        )
        .await;
        let live = self.member_runs().await.voter_identities();
        let counts = counts.of_live_runs(live.iter().filter(owns_a_partition));
        let servers = held.of_live_runs(live, placed.expected_servers());
        let mut branches = Vec::with_capacity(parametrizers.len());
        for parametrizer in &parametrizers {
            let count = if running {
                parametrizer.count(&counts)
            } else {
                LiveBranchCount::Stopped
            };
            branches.push(LiveBranches {
                parametrizer: parametrizer.declaration.name.clone(),
                max_branches: parametrizer.declaration.max_branches,
                count,
            });
        }
        let PlacedMemory {
            plans,
            crowded,
            replicas: _,
        } = placed;
        Ok(DomainMemory {
            plans,
            crowded,
            branches,
            servers,
        })
    }

    /// Asks each of `runs` how many branches its partitions of `domain` hold, all at once. A request
    /// has no timer: a server that is live answers, and one that leaves ends its request through the
    /// transport's liveness.
    async fn branch_counts(
        &self,
        domain: &DomainName,
        runs: Vec<&ClusterNodeIdentity>,
    ) -> BranchCountAnswers {
        let local = self.inner.consensus.local_node_id();
        let answers = futures_util::future::join_all(runs.into_iter().map(|run| async move {
            let server = run.node_id();
            if server == local {
                let counts = self.inner.runtime.owned_branch_counts(domain).await;
                return (run.clone(), BranchCountAnswer::of(counts));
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
            (run.clone(), answer)
        }))
        .await;
        BranchCountAnswers {
            by_run: answers.into_iter().collect(),
        }
    }

    /// Answers another node what a domain holds on this one, and how many branches the partitions
    /// have that this one owns.
    pub(super) fn register_domain_memory_handlers(&self) -> error_stack::Result<(), AppError> {
        let node_memory = self.inner.node_memory.clone();
        self.inner
            .interconnect
            .register_handler::<DescribeDomainMemoryRequest, _, _>(move |_context, request| {
                let node_memory = node_memory.clone();
                async move { node_memory.answer_about(&request.domain).await }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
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
