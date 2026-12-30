//! Which partitions a `SYNC` covers, which server is asked about each, and when one is lost.
//!
//! Layer: decisions.
//! - **Owns.** The graph nodes a `SYNC` covers, the partitions they have at each committed revision,
//!   the server to ask about each, whether a partition goes on from what the server asked before
//!   held, and how often the partitions of a node have to be asked while keys move between them.
//! - **Depends on.** One committed revision of the domain at a time, and the units another server
//!   is being prepared to take over.
//! - **Must not know.** What a server answered, how it is asked, or how the statement waits and
//!   ends.
//!
//! What a server saves for a `SYNC` holds everything that changed before the request, as long as the
//! server got the partition's state from the one asked before it. The schedule says so for a planned
//! move, which it records as a complete hand-over, as long as the run that was asked still goes on.
//! Everything else that puts a partition on another server, or on another run of the same one, may
//! have started from an older copy. The partition counts as lost then, even where nothing is
//! missing: the statement may fail without need, but it never reports a safety that was not reached.
//!
//! A server can still answer while another one is being prepared to take one of its units over. The
//! copy the other one goes on from may be chosen already, so nothing the first one saves from there
//! on is safe. The unit waits until the takeover is given up, and is lost once it is applied. The
//! verdict that a server is lost holds nothing back by itself: as long as no takeover is prepared,
//! the copy is still to be chosen.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        decisions,
        reason = "judges from committed revisions what a SYNC has to ask"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use meticulous::OptionExt as _;
use nervix_consensus::CommittedDomain;
use nervix_models::{
    CheckpointLineage, ClusterNodeIncarnation, ClusterNodeName, DomainSchedule, DomainStatus,
    NodeRef, NodeUnitRef, OwnershipStateComponent, OwnershipStateRecoveryOutcome, ParametrizerName,
    PartitionOwnership, PartitionSyncLevel, ScheduledNode, ScheduledUnit,
};

/// The domain as one look at it found it.
#[derive(Debug, Clone)]
pub(super) struct DomainReading {
    pub(super) committed: CommittedDomain,
    /// The units another server was being prepared to take over just before `committed` was read.
    pub(super) takeovers: BTreeSet<NodeUnitRef>,
}

/// One partition a `SYNC` covers.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum CoveredPartition {
    /// A unit that one server runs at a time, whichever servers it moves between.
    Unit(NodeUnitRef),
    /// What one server keeps of a unit that every server runs. No other server copies it.
    ServerPart {
        unit: NodeUnitRef,
        server: ClusterNodeName,
    },
}

impl CoveredPartition {
    pub(super) fn unit(&self) -> &NodeUnitRef {
        match self {
            Self::Unit(unit) | Self::ServerPart { unit, .. } => unit,
        }
    }
}

/// What a `SYNC` asks one server about a partition. The server is asked anew once any of it changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PartitionQuestion {
    pub(super) server: ClusterNodeName,
    /// How the server owns the partition.
    pub(super) ownership: PartitionOwnership,
    pub(super) level: PartitionSyncLevel,
    /// The round of questions this one belongs to.
    round: u64,
}

/// What a `SYNC` has to do about a partition at the latest look.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PartitionNeed {
    /// The partition's server saves it, and its replicas copy it.
    Ask(PartitionQuestion),
    /// No server runs the partition. `last` did before, and saved it when it gave it up.
    Nobody { last: Option<ClusterNodeName> },
    /// The partition is what `server` keeps, and that server has not committed its run yet.
    NotBegun { server: ClusterNodeName },
    /// `server` runs the partition, and another one is being prepared to take it over, maybe from a
    /// copy that is older than what `server` saves now.
    TakeoverPrepared { server: ClusterNodeName },
    /// The level counts copies only, and no other server ever copies what `server` keeps.
    Nothing { server: ClusterNodeName },
    /// `last` ran the partition, and what replaced it need not hold what `last` held.
    Lost { last: ClusterNodeName },
}

/// The server a partition was last asked of, and what its answer stands for.
#[derive(Debug, Clone, PartialEq, Eq)]
struct AskedServer {
    server: ClusterNodeName,
    /// The run of the server. What it holds in memory ends with it.
    run: ClusterNodeIncarnation,
    ownership: PartitionOwnership,
    /// The latest hand-over the schedule records of the partition. A later one has another id.
    handover: Option<String>,
}

/// Where a covered partition is, as the latest look found it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PartitionPlace {
    On(AskedServer),
    Nowhere { last: Option<AskedServer> },
    Lost { last: ClusterNodeName },
}

/// How a parametrizer's partition count stood at the request.
#[derive(Debug, Clone, Copy)]
struct EpochAtRequest {
    number: u64,
    /// Whether keys placed under the count before may still have to move to their partition.
    keys_move: bool,
}

/// A graph node a `SYNC` covers.
#[derive(Debug)]
struct CoveredNode {
    /// The servers that ran the node at the request, for a node that every server runs. One that
    /// joins afterwards holds nothing the request is about.
    servers: BTreeSet<ClusterNodeName>,
    /// The round of questions the node's partitions are in, from one.
    round: u64,
    /// How many rounds the partitions need. While keys move between the partitions of a node, one of
    /// them can leave a partition that has not saved it for one that already saved, and one round
    /// misses it. A key moves at most once for each change of the partition count, so with one round
    /// more than there are such changes, one of the rounds finds every key at rest.
    rounds_needed: u64,
}

/// What a `SYNC` covers, as the newest committed revision it looked at has it.
#[derive(Debug)]
pub(super) struct SyncCoverage {
    level: PartitionSyncLevel,
    /// The start of the domain the request was made for.
    start_version: u64,
    epochs: BTreeMap<ParametrizerName, EpochAtRequest>,
    /// The graph nodes the domain had at the request and still has.
    nodes: BTreeMap<NodeRef, CoveredNode>,
    partitions: BTreeMap<CoveredPartition, PartitionPlace>,
    /// The units another server is being prepared to take over.
    takeovers: BTreeSet<NodeUnitRef>,
    /// What these nodes keep that no save covers.
    unsaved: BTreeMap<NodeRef, BTreeSet<OwnershipStateComponent>>,
}

impl EpochAtRequest {
    fn of(schedule: &DomainSchedule, parametrizer: &ParametrizerName) -> Self {
        Self {
            number: schedule.partition_epoch_of(parametrizer).get(),
            keys_move: schedule.partition_transition_of(parametrizer).is_some(),
        }
    }
}

impl AskedServer {
    /// Whether the run the server was asked in goes on.
    fn still_runs(&self, runs: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>) -> bool {
        runs.get(&self.server) == Some(&self.run)
    }
}

impl PartitionPlace {
    /// The server asked last, unless the partition is lost.
    fn asked(&self) -> Option<&AskedServer> {
        match self {
            Self::On(asked) => Some(asked),
            Self::Nowhere { last } => last.as_ref(),
            Self::Lost { .. } => None,
        }
    }

    /// Where a unit is that one server runs at a time.
    fn of_unit(
        former: Option<Self>,
        unit: &ScheduledUnit,
        lineage: Option<CheckpointLineage>,
        runs: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    ) -> Self {
        let server = unit.execution_node();
        let handover = unit.ownership_transition.as_ref();
        let asked = match former {
            None => None,
            Some(Self::Lost { last }) => return Self::Lost { last },
            Some(Self::On(asked)) => Some(asked),
            Some(Self::Nowhere { last }) => last,
        };
        if let Some(asked) = &asked {
            let recorded_since = match handover {
                Some(handover) if asked.handover.as_ref() != Some(&handover.id) => Some(handover),
                Some(_) | None => None,
            };
            let stayed_or_was_handed_over = match recorded_since {
                // The unit moved, and its former server is no longer needed.
                Some(handover) => {
                    handover.source == asked.server
                        && handover.state_recovery == OwnershipStateRecoveryOutcome::Complete
                }
                None => server.is_none() || server == Some(&asked.server),
            };
            // What the asked run held in memory ends with it. Where that run ended since the last
            // look, nothing says whether the unit had left it by then: the server may have started
            // again from an older copy and handed that one over.
            if !asked.still_runs(runs) || !stayed_or_was_handed_over {
                return Self::Lost {
                    last: asked.server.clone(),
                };
            }
        }
        // A server without a committed run, or a unit without a history, is one whose owner has not
        // committed itself yet. Another look follows when it does.
        if let Some(server) = server
            && let Some(run) = runs.get(server)
            && let Some(lineage) = lineage
        {
            return Self::On(AskedServer {
                server: server.clone(),
                run: *run,
                ownership: PartitionOwnership::OneServer { lineage },
                handover: handover.map(|handover| handover.id.clone()),
            });
        }
        Self::Nowhere { last: asked }
    }

    /// Where the part is that `server` keeps of a unit every server runs. The one history the cluster
    /// commits for such a unit is that of its first server by name, and starts over with that server,
    /// so it says nothing about this part.
    fn of_server_part(
        former: Option<Self>,
        server: &ClusterNodeName,
        runs: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    ) -> Self {
        let asked = match former {
            None => None,
            Some(Self::Lost { last }) => return Self::Lost { last },
            Some(Self::On(asked)) => Some(asked),
            Some(Self::Nowhere { last }) => last,
        };
        if let Some(asked) = &asked
            && !asked.still_runs(runs)
        {
            return Self::Lost {
                last: asked.server.clone(),
            };
        }
        // A server without a committed run has not committed itself yet. Another look follows when it
        // does.
        let Some(run) = runs.get(server) else {
            return Self::Nowhere { last: asked };
        };
        Self::On(AskedServer {
            server: server.clone(),
            run: *run,
            ownership: PartitionOwnership::EveryServer,
            handover: None,
        })
    }
}

impl SyncCoverage {
    /// What a `SYNC` to `level` of the domain covers that `requested` holds as the request finds it.
    pub(super) fn of_request(level: PartitionSyncLevel, requested: &DomainReading) -> Self {
        let mut coverage = Self {
            level,
            start_version: requested.committed.state.start_version,
            epochs: BTreeMap::new(),
            nodes: BTreeMap::new(),
            partitions: BTreeMap::new(),
            takeovers: BTreeSet::new(),
            unsaved: BTreeMap::new(),
        };
        if let Some(scheduled) = &requested.committed.scheduled {
            for placed in scheduled.nodes() {
                if let Some(parametrizer) = placed.node.partition_parametrizer() {
                    let epoch = EpochAtRequest::of(&scheduled.schedule, parametrizer);
                    coverage.epochs.insert(parametrizer.clone(), epoch);
                }
                let mut servers = BTreeSet::new();
                if placed.node.executes_on_every_cluster_node() {
                    for unit in placed.placement.units.values() {
                        servers.extend(unit.assigned_nodes.iter().cloned());
                    }
                }
                let covered = CoveredNode {
                    servers,
                    round: 1,
                    rounds_needed: 1,
                };
                coverage.nodes.insert(placed.node.identity(), covered);
            }
        }
        coverage.look(requested);
        coverage
    }

    /// Whether the domain still runs as it did at the request. A domain that stops, stopped or was
    /// started again since does not, and its `SYNC` ends with it.
    pub(super) fn runs_on(&self, committed: &CommittedDomain) -> bool {
        let running = match committed.state.status {
            DomainStatus::Running | DomainStatus::Paused => true,
            DomainStatus::Stopping | DomainStatus::Stopped => false,
        };
        running && committed.state.start_version == self.start_version
    }

    /// Follows the covered graph nodes to what `found` holds, which is no older than what the last
    /// look found.
    pub(super) fn look(&mut self, found: &DomainReading) {
        let DomainReading {
            committed,
            takeovers,
        } = found;
        self.takeovers.clone_from(takeovers);
        let mut formerly = std::mem::take(&mut self.partitions);
        let mut nodes = std::mem::take(&mut self.nodes);
        self.unsaved.clear();
        let Some(scheduled) = &committed.scheduled else {
            // The domain has no graph node left, so nothing of the request is left either.
            return;
        };
        let runs = &committed.runs;
        for placed in scheduled.nodes() {
            let identity = placed.node.identity();
            // A graph node created after the request holds nothing the request is about.
            let Some(mut covered) = nodes.remove(&identity) else {
                continue;
            };
            covered.rounds_needed = self.rounds_needed(&scheduled.schedule, placed.node);
            let mut is_saved = false;
            let mut unsaved = BTreeSet::new();
            for component in placed.node.ownership_state_components() {
                if component.replication().is_replicated() {
                    is_saved = true;
                } else {
                    unsaved.insert(component);
                }
            }
            if !unsaved.is_empty() {
                self.unsaved.insert(identity.clone(), unsaved);
            }
            if is_saved {
                let on_every_server = placed.node.executes_on_every_cluster_node();
                for (unit, placement) in &placed.placement.units {
                    let unit = NodeUnitRef::new(identity.clone(), *unit);
                    if !on_every_server {
                        let lineage = committed.lineages.get(&unit).copied();
                        let partition = CoveredPartition::Unit(unit);
                        let former = formerly.remove(&partition);
                        let place = PartitionPlace::of_unit(former, placement, lineage, runs);
                        self.partitions.insert(partition, place);
                        continue;
                    }
                    for server in &placement.assigned_nodes {
                        if !covered.servers.contains(server) {
                            continue;
                        }
                        let partition = CoveredPartition::ServerPart {
                            unit: unit.clone(),
                            server: server.clone(),
                        };
                        let former = formerly.remove(&partition);
                        let place = PartitionPlace::of_server_part(former, server, runs);
                        self.partitions.insert(partition, place);
                    }
                }
            }
            self.nodes.insert(identity, covered);
        }
        self.keep_lost(formerly, committed);
    }

    /// Keeps those of `gone`, partitions that the newest revision no longer has, that were lost and
    /// not given up in an orderly way.
    ///
    /// A partition retires in order once the ones that replace it hold its keys, unless its server
    /// was lost before. The run of a server that is recorded lost goes on in its record until
    /// another run of the server commits one, so both are looked at. The part of a server is never
    /// given up in order: every server that counts runs such a graph node, a cordoned one too, so
    /// only a server that left the cluster, is recorded lost or runs no graph has none.
    fn keep_lost(
        &mut self,
        gone: BTreeMap<CoveredPartition, PartitionPlace>,
        committed: &CommittedDomain,
    ) {
        for (partition, place) in gone {
            // A dropped graph node takes what it kept with it, however its servers ended.
            if !self.nodes.contains_key(&partition.unit().node) {
                continue;
            }
            let last = match (&partition, &place) {
                (_, PartitionPlace::Lost { last }) => Some(last.clone()),
                (CoveredPartition::ServerPart { server, .. }, _) => Some(server.clone()),
                (CoveredPartition::Unit(_), _) => match place.asked() {
                    Some(asked)
                        if !asked.still_runs(&committed.runs)
                            || committed.lost.contains(&asked.server) =>
                    {
                        Some(asked.server.clone())
                    }
                    Some(_) | None => None,
                },
            };
            if let Some(last) = last {
                self.partitions
                    .insert(partition, PartitionPlace::Lost { last });
            }
        }
    }

    /// How many rounds of questions the partitions of `node` need so that no key slips through.
    fn rounds_needed(&self, schedule: &DomainSchedule, node: &ScheduledNode) -> u64 {
        // A node without a parametrizer, or with one created since the request, had no key at the
        // request that could move.
        let Some(parametrizer) = node.partition_parametrizer() else {
            return 1;
        };
        let Some(requested) = self.epochs.get(parametrizer) else {
            return 1;
        };
        let now = schedule.partition_epoch_of(parametrizer).get();
        // A lower number belongs to a parametrizer created since the request under the name of a
        // dropped one, and the keys of the dropped one went with it.
        let Some(begun_since) = now.checked_sub(requested.number) else {
            return 1;
        };
        // The questions of the request itself, asked twice when keys were moving at that time.
        let at_request = if requested.keys_move { 2 } else { 1 };
        begun_since
            .checked_add(at_request)
            .assured("a domain commits far fewer than 2^64 changes of one parametrizer's count")
    }

    /// Begins another round for every graph node whose keys may have slipped between two saves of the
    /// one that just ended, and answers whether there is one. A round ends once every partition has
    /// reached the level.
    pub(super) fn begin_missing_rounds(&mut self) -> bool {
        let mut begun = false;
        for node in self.nodes.values_mut() {
            if node.round < node.rounds_needed {
                node.round = node
                    .round
                    .checked_add(1)
                    .verified("a round below the number of rounds needed has a next one");
                begun = true;
            }
        }
        begun
    }

    /// Every partition the `SYNC` covers now, with what it has to do about it.
    pub(super) fn partitions(&self) -> impl Iterator<Item = (&CoveredPartition, PartitionNeed)> {
        self.partitions
            .iter()
            .map(|(partition, place)| (partition, self.need(partition, place)))
    }

    fn need(&self, partition: &CoveredPartition, place: &PartitionPlace) -> PartitionNeed {
        let asked = match place {
            PartitionPlace::On(asked) => asked,
            PartitionPlace::Nowhere { last } => {
                return match partition {
                    CoveredPartition::Unit(_) => PartitionNeed::Nobody {
                        last: last.as_ref().map(|last| last.server.clone()),
                    },
                    CoveredPartition::ServerPart { server, .. } => PartitionNeed::NotBegun {
                        server: server.clone(),
                    },
                };
            }
            PartitionPlace::Lost { last } => return PartitionNeed::Lost { last: last.clone() },
        };
        // No other server ever goes on from a copy of the part a server keeps, so a takeover of its
        // unit takes nothing from what that server saves.
        if let CoveredPartition::Unit(unit) = partition
            && self.takeovers.contains(unit)
        {
            return PartitionNeed::TakeoverPrepared {
                server: asked.server.clone(),
            };
        }
        let level = match (partition, self.level) {
            (CoveredPartition::Unit(_), level) => level,
            (CoveredPartition::ServerPart { .. }, PartitionSyncLevel::Durable { .. }) => {
                PartitionSyncLevel::Durable { replicas: 0 }
            }
            (CoveredPartition::ServerPart { .. }, PartitionSyncLevel::InMemory { .. }) => {
                return PartitionNeed::Nothing {
                    server: asked.server.clone(),
                };
            }
        };
        let round = match self.nodes.get(&partition.unit().node) {
            Some(node) => node.round,
            None => 1,
        };
        PartitionNeed::Ask(PartitionQuestion {
            server: asked.server.clone(),
            ownership: asked.ownership,
            level,
            round,
        })
    }

    /// Whether the `SYNC` still covers `partition`.
    pub(super) fn covers(&self, partition: &CoveredPartition) -> bool {
        self.partitions.contains_key(partition)
    }

    /// How many replicas have to confirm `partition`.
    pub(super) fn replicas_asked(&self, partition: &CoveredPartition) -> u32 {
        match partition {
            CoveredPartition::Unit(_) => self.level.replicas(),
            CoveredPartition::ServerPart { .. } => 0,
        }
    }

    /// What the covered graph nodes keep that no save covers.
    pub(super) fn unsaved(&self) -> &BTreeMap<NodeRef, BTreeSet<OwnershipStateComponent>> {
        &self.unsaved
    }
}

#[cfg(test)]
#[path = "coverage_tests.rs"]
mod tests;
