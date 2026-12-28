//! The whole-node checks of a `SYNC` whose links break while it runs. The leader asks the server
//! that runs a partition to save it, and that server asks the one that keeps the partition's copy
//! to copy what was saved. The plans break the link that carries either question: before the
//! question arrives, while its server has it, and once only the answer is left to cross. A link
//! that heals lets the statement go on by itself. A server that is lost, or that starts again
//! without what its memory held, ends it as failed. No answer claims a level that was not reached,
//! judged by the keys the deduplicator holds on the server that takes over.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The placement of the graph, of its copies and of the leader on three servers, the
//!   steps of the four plans, and judging each answer against what the servers hold.
//! - **Depends on.** The whole-node fixture's faults, cluster status and client sessions, and the
//!   fault injection that holds both questions and makes a replica refuse its copies.
//! - **Must not know.** How a server saves or copies a partition, or how a question travels.

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::Client;
use nervix_client_wire::{CellView, StateInspectionResult, StateInspectionSection};
use nervix_models::{
    ClusterNodeName, PartitionSync, PartitionSyncOutcome, SyncCancellation, SyncEnding,
    SyncFailure, SyncReport, SyncWait,
};
use nervix_primitives::{
    task::{AbortOnDropHandle, consume_budget, spawn},
    time::{Instant, sleep, sleep_until, timeout, timeout_at},
};
use nervix_server::{ConfiguredFaultInjection, HeldDomainQuestion};

use super::{
    EVENT_KEY, Fault, FaultRequest, GRAPH, NODES, POLL, READY, SemanticTrace, command, domain,
    host_name, mpsc, publish, ready, request, wait_for_checkpoint_keys,
    wait_for_node_recorded_lost, wait_for_status_line,
};

/// The interval between two saves of a state and between two publications of it, both longer than a
/// whole run. After a partition's first change only a `SYNC` saves it, publishes it or offers it to
/// a replica. No schedule explains what a plan sees, and a step that waits for one misses its
/// bound.
pub(super) const QUIET_INTERVAL: Duration = Duration::from_secs(600);

/// How long a plan watches a statement wait: long enough for its questions and their answers to
/// cross a whole link many times over.
const SETTLE: Duration = Duration::from_secs(3);

/// How long the link between the leader and the owner stays cut in a step that has it return. The
/// cluster records a server lost once the leader's probes of it have failed for 10 s without a
/// break. Pings find a connection broken 2.5 s to 7.5 s after the cut, and the pauses before its
/// next dials double from 200 ms, so after this cut a dial succeeds within 8.7 s of the cut and a
/// probe is answered in time.
const LEADER_CUT: Duration = Duration::from_millis(5_500);

/// How long the link between the owner and its replica stays cut in a step that has it return:
/// longer than the 7.5 s within which pings find every connection over it broken, so whatever the
/// replica fetches afterwards crosses a connection dialled after the link returned. The leader
/// does not probe over this link, so the longer cut loses no server.
const REPLICA_CUT: Duration = Duration::from_millis(8_300);

/// How soon after its link returned a statement must have reached its level. The next dial comes
/// at most 5 s later, and the questions, the copy and the answers cross within a small part of the
/// rest.
const MENDED_BOUND: Duration = Duration::from_secs(15);

/// How soon a statement must end once nothing but the hops between the servers holds it up.
const HOPS_BOUND: Duration = Duration::from_secs(5);

/// The `CANCEL AFTER` of the statement whose copies can never be made.
const LIMIT: Duration = Duration::from_secs(10);

/// The graph nodes that keep state, each in one partition.
const STATEFUL: [&str; 2] = ["dedupe", "ingest"];

/// What breaks while a `SYNC` runs.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SyncFault {
    /// The link between the leader and the owner of both partitions: before the owner is asked,
    /// while it has the question, once only its answer is left to cross, and then for good.
    LeaderLink,
    /// The link between that owner and its replica: before the replica is asked, once only its
    /// answer is left to cross, and while its copy is behind. The replica also starts again while
    /// it has the question.
    ReplicaLink,
    /// The deduplicator's owner is cut off from its replica for good before it saves its last key,
    /// and from the leader once it saved it.
    LostOwner,
    /// The owner starts again while it has the question, without what only its memory held.
    RestartedOwner,
}

pub(super) async fn sync_fault_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    pauses: &ConfiguredFaultInjection,
    leader: &ClusterNodeName,
    fault: SyncFault,
) -> io::Result<()> {
    let cluster = SyncCluster::start(trace, sessions, faults, pauses, leader, fault).await?;
    match fault {
        SyncFault::LeaderLink => cluster.break_the_leaders_link().await,
        SyncFault::ReplicaLink => cluster.break_the_replicas_link().await,
        SyncFault::LostOwner => cluster.lose_the_owner().await,
        SyncFault::RestartedOwner => cluster.restart_the_owner().await,
    }
}

/// The running graph, where its partitions and their copies are, and what a plan acts on.
struct SyncCluster<'a> {
    trace: SemanticTrace,
    faults: &'a mpsc::Sender<FaultRequest>,
    pauses: &'a ConfiguredFaultInjection,
    /// Leads the cluster. It is cordoned, so it runs no partition and keeps no copy.
    leader: &'static str,
    /// The follower that runs the deduplicator.
    owner: &'static str,
    /// The other follower, the one server that can keep the deduplicator's copy.
    replica: &'static str,
    /// The leader's session that runs the statements, one at a time.
    statements: &'a Client,
    /// Another session of the leader, which reads what a running statement waits for.
    observer: Client,
    /// A session of the server that runs the ingestor, so a record crosses no link a step broke.
    source: &'a Client,
    /// A session of the replica, which says when the owner's run is recorded lost. `SHOW NODES` asks
    /// every server that still gossips for its figures, and only the replica reaches an owner that is
    /// cut off from the leader alone.
    bystander: &'a Client,
}

/// A link that a step cuts, and for how long when it has the link return.
#[derive(Clone, Copy)]
struct Link {
    from: &'static str,
    to: &'static str,
    cut: Duration,
}

/// The questions of one kind that a server holds as they arrive.
#[derive(Clone, Copy)]
struct HeldQuestions {
    on: &'static str,
    question: HeldDomainQuestion,
}

/// A `SYNC` the leader's session waits for.
struct PendingSync {
    statement: String,
    report: AbortOnDropHandle<io::Result<SyncReport>>,
}

/// What the leader lists for a partition that has not reached the level.
#[derive(Debug, PartialEq, Eq)]
struct ListedWait {
    /// The server that runs the partition, or nothing while no server does.
    server: Option<String>,
    waits_for: String,
}

/// What the leader lists for the running statement, by the graph node of each partition.
type Listing = BTreeMap<String, ListedWait>;

impl<'a> SyncCluster<'a> {
    /// Starts the graph with its partitions on the two followers and has the first key saved and
    /// copied while every link is whole.
    async fn start(
        trace: SemanticTrace,
        sessions: [&'a Client; NODES.len()],
        faults: &'a mpsc::Sender<FaultRequest>,
        pauses: &'a ConfiguredFaultInjection,
        leader: &ClusterNodeName,
        fault: SyncFault,
    ) -> io::Result<Self> {
        let leader = host_name(leader)?;
        let mut others = NODES.into_iter().filter(|name| *name != leader);
        let (Some(owner), Some(replica), None) = (others.next(), others.next(), others.next())
        else {
            return Err(io::Error::other(format!(
                "the leader {leader} is not one of the three simulated nodes"
            )));
        };
        let intake = match fault {
            SyncFault::LostOwner => replica,
            SyncFault::LeaderLink | SyncFault::ReplicaLink | SyncFault::RestartedOwner => owner,
        };
        let statements = session_of(sessions, leader);
        // The followers run everything, so each partition has one server that can keep its copy.
        command(statements, &format!("CORDON NODE {leader};")).await?;
        command(statements, "CREATE UNPACED DOMAIN replay_domain;").await?;
        let observer = ready(leader).await?;
        observer.set_domain(Some(domain())).await;
        for session in sessions {
            consume_budget().await;
            session.set_domain(Some(domain())).await;
        }
        for statement in ["BEGIN;", GRAPH, "COMMIT;", "START;"] {
            consume_budget().await;
            command(statements, statement).await?;
        }
        for (kind, name, node) in [
            ("relay", "inbound", owner),
            ("relay", "deduped", owner),
            ("deduplicator", "dedupe", owner),
            ("ingestor", "ingest", intake),
        ] {
            consume_budget().await;
            place(statements, kind, name, node).await?;
        }
        let cluster = Self {
            trace,
            faults,
            pauses,
            leader,
            owner,
            replica,
            statements,
            observer,
            source: session_of(sessions, intake),
            bystander: session_of(sessions, replica),
        };
        cluster.record(format!(
            "{leader} leads, {owner} runs the deduplicator and {intake} the ingestor"
        ));
        publish(cluster.source, EVENT_KEY).await?;
        let sync = cluster.begin("DURABLE TO 1 REPLICAS");
        cluster
            .reaches(sync, 1, Instant::now(), READY, "over whole links")
            .await?;
        Ok(cluster)
    }

    /// The four steps around the link between the leader and the owner of both partitions.
    async fn break_the_leaders_link(&self) -> io::Result<()> {
        // A follower that hears nothing from its leader runs a pre-vote each time its election
        // timeout passes. After the repair the leader grants the first such pre-vote that reaches
        // it, unless its own append reached the follower before. The follower would then lead, and a
        // statement ends with the tenure of the leader that runs it, so the server that is cut off
        // does not campaign.
        self.pauses
            .withhold_consensus_elections(&node_name(self.owner));
        self.question_meets_a_cut_link(2, self.leader_link(), &SyncWait::Owner)
            .await?;
        self.owner_is_asked_again_over_the_next_connection().await?;
        self.answer_meets_a_cut_link(self.leader_link()).await?;
        self.owner_is_lost_with_its_answer().await?;
        self.replica_takes_over_with(&[EVENT_KEY, 2, 3, 4]).await
    }

    /// The four steps around the link between the owner of both partitions and its replica.
    async fn break_the_replicas_link(&self) -> io::Result<()> {
        self.question_meets_a_cut_link(2, self.replica_link(), &copy_on(self.replica))
            .await?;
        self.answer_meets_a_cut_link(self.replica_link()).await?;
        self.replica_starts_again_with_the_question().await?;
        self.link_breaks_while_the_copy_is_behind().await?;
        // The owner is gone before anything else can bring its last key to the replica, so the
        // replica had that key when the statement said so.
        self.crash(self.owner).await?;
        self.replica_takes_over_with(&[EVENT_KEY, 2, 3, 4]).await
    }

    /// `link` is cut before the statement is sent, so the question that has to cross it arrives
    /// only once the link returned. Until then both partitions wait for `wait`.
    async fn question_meets_a_cut_link(
        &self,
        key: i64,
        link: Link,
        wait: &SyncWait,
    ) -> io::Result<()> {
        publish(self.source, key).await?;
        let cut_ends = self.sever(link).await?;
        let sync = self.begin("DURABLE TO 1 REPLICAS");
        let waiting = self.both_wait_for(wait);
        self.wait_until_listed(&sync, &waiting).await?;
        sleep_until(cut_ends).await;
        self.still_lists(&sync, &waiting, "before the question could cross the link")
            .await?;
        let mended = self.mend(link).await?;
        self.reaches(sync, 1, mended, MENDED_BOUND, "after the link was mended")
            .await
    }

    /// The replica has every key and holds the question until `link` is cut. The copies are then
    /// complete, and only the answer that says so is left to cross the link.
    async fn answer_meets_a_cut_link(&self, link: Link) -> io::Result<()> {
        let sync = self
            .begin_held(
                "DURABLE TO ALL REPLICAS",
                self.copy_questions(),
                &copy_on(self.replica),
            )
            .await?;
        let cut_ends = self.sever(link).await?;
        self.release(self.copy_questions());
        sleep_until(cut_ends).await;
        self.still_lists_both(&sync, "before the answer could cross the link")
            .await?;
        let mended = self.mend(link).await?;
        self.reaches(sync, 1, mended, MENDED_BOUND, "after the link was mended")
            .await
    }

    /// The owner has the questions but has not begun when its link to the leader is cut, so they
    /// end with their connection and the next one has to bring them again.
    async fn owner_is_asked_again_over_the_next_connection(&self) -> io::Result<()> {
        publish(self.source, 3).await?;
        let sync = self
            .begin_held(
                "IN MEMORY TO 1 REPLICAS",
                self.owner_questions(),
                &SyncWait::Owner,
            )
            .await?;
        let waiting = self.both_wait_for(&SyncWait::Owner);
        let cut_ends = self.sever(self.leader_link()).await?;
        // Nothing releases the questions held so far. This holds the ones that arrive from now on.
        self.hold(self.owner_questions());
        sleep_until(cut_ends).await;
        self.still_lists(&sync, &waiting, "before the owner could be asked again")
            .await?;
        let mended = self.mend(self.leader_link()).await?;
        self.arrives(self.owner_questions(), mended, MENDED_BOUND)
            .await?;
        self.still_lists(&sync, &waiting, "once the owner was asked again")
            .await?;
        self.release(self.owner_questions());
        let released = Instant::now();
        self.reaches(sync, 1, released, HOPS_BOUND, "after the owner began")
            .await
    }

    /// The link to the leader breaks for good. The copies are completed behind the cut, so the
    /// owner reached the level, but the cluster records it lost before anyone could say so.
    async fn owner_is_lost_with_its_answer(&self) -> io::Result<()> {
        publish(self.source, 4).await?;
        let sync = self
            .begin_held(
                "DURABLE TO 1 REPLICAS",
                self.copy_questions(),
                &copy_on(self.replica),
            )
            .await?;
        let could_return = self.sever(self.leader_link()).await?;
        self.release(self.copy_questions());
        sleep_until(could_return).await;
        self.still_lists_both(&sync, "while the owner could still return")
            .await?;
        let report = self.ended_by_the_owners_loss(sync).await?;
        expect_lost_owner(&report)
    }

    /// The replica stops while it holds the questions and starts again as another run. Only the
    /// answer of that run counts, whatever the one before it had stored.
    async fn replica_starts_again_with_the_question(&self) -> io::Result<()> {
        publish(self.source, 3).await?;
        let sync = self
            .begin_held(
                "DURABLE TO 1 REPLICAS",
                self.copy_questions(),
                &copy_on(self.replica),
            )
            .await?;
        self.crash(self.replica).await?;
        self.release(self.copy_questions());
        sleep(SETTLE).await;
        self.still_lists_both(&sync, "while the replica was down")
            .await?;
        let restarted = self.restart(self.replica).await?;
        self.reaches(sync, 1, restarted, READY, "after the replica started again")
            .await
    }

    /// The replica refuses to install the copy until its link to the owner is cut, so it can only
    /// fetch the copy once the link returned.
    async fn link_breaks_while_the_copy_is_behind(&self) -> io::Result<()> {
        publish(self.source, 4).await?;
        self.pauses.fail_state_replica_installation();
        let sync = self.begin("IN MEMORY TO 1 REPLICAS");
        // The replica goes on storing the ingestor's totals, so only the deduplicator is sure to
        // wait.
        let behind = Listing::from([(
            "dedupe".to_string(),
            ListedWait::on(self.owner, &copy_on(self.replica)),
        )]);
        self.wait_until_listed(&sync, &behind).await?;
        sleep(SETTLE).await;
        self.still_lists(&sync, &behind, "while the replica refused the copy")
            .await?;
        let cut_ends = self.sever(self.replica_link()).await?;
        self.pauses.restore_state_replica_installation();
        sleep_until(cut_ends).await;
        self.still_lists(&sync, &behind, "before the copy could cross the link")
            .await?;
        let mended = self.mend(self.replica_link()).await?;
        self.reaches(sync, 1, mended, MENDED_BOUND, "after the link was mended")
            .await
    }

    /// The second key never leaves the deduplicator's owner. No statement may say otherwise: not
    /// the one that asks for its copy, and not the one whose level the owner alone reached before
    /// it was lost.
    async fn lose_the_owner(&self) -> io::Result<()> {
        self.keep_the_second_key_in_memory().await?;
        self.sever(self.replica_link()).await?;
        self.copies_cannot_be_made().await?;
        self.owner_is_lost_once_it_saved().await?;
        self.replica_takes_over_with(&[EVENT_KEY]).await?;
        let sync = self.begin("DURABLE TO OWNER");
        self.reaches(sync, 0, Instant::now(), READY, "on the server that is left")
            .await
    }

    /// Each follower saved its partition and cannot ask the other for a copy, so the statement ends
    /// with its own limit and counts no replica.
    async fn copies_cannot_be_made(&self) -> io::Result<()> {
        let begun = Instant::now();
        let sync = self.begin(&format!(
            "DURABLE TO 1 REPLICAS CANCEL AFTER {}s",
            LIMIT.as_secs()
        ));
        let uncopied = Listing::from([
            (
                "dedupe".to_string(),
                ListedWait::on(self.owner, &copy_on(self.replica)),
            ),
            (
                "ingest".to_string(),
                ListedWait::on(self.replica, &copy_on(self.owner)),
            ),
        ]);
        self.wait_until_listed(&sync, &uncopied).await?;
        let limit = instant_after(begun, LIMIT);
        let report = sync
            .ended_within(limit, HOPS_BOUND, "after its limit passed")
            .await?;
        let unconfirmed = |copier| PartitionSync {
            confirmed: 0,
            asked: 1,
            outcome: PartitionSyncOutcome::Cancelled {
                waiting_for: copy_on(copier),
            },
        };
        expect_report(
            &report,
            SyncEnding::Cancelled(SyncCancellation::Limit { after: LIMIT }),
            unconfirmed(self.replica),
            unconfirmed(self.owner),
        )?;
        let owner = node_name(self.owner);
        wait_for_checkpoint_keys(&self.observer, Some(&owner), &[EVENT_KEY, 2]).await?;
        self.record(format!(
            "{} holds both keys, and no replica was counted",
            self.owner
        ));
        Ok(())
    }

    /// The deduplicator's owner reached the level, and is cut off from the leader too while the
    /// ingestor's server has not begun. What it reached is lost with it.
    async fn owner_is_lost_once_it_saved(&self) -> io::Result<()> {
        let ingestors_questions = HeldQuestions {
            on: self.replica,
            question: HeldDomainQuestion::UnitSync,
        };
        self.hold(ingestors_questions);
        let sync = self.begin("DURABLE TO OWNER");
        let unbegun = Listing::from([(
            "ingest".to_string(),
            ListedWait::on(self.replica, &SyncWait::Owner),
        )]);
        self.wait_for_listing(&sync, "the ingestor alone", |listed| *listed == unbegun)
            .await?;
        let could_return = self.sever(self.leader_link()).await?;
        sleep_until(could_return).await;
        self.still_lists(&sync, &unbegun, "while the owner could still return")
            .await?;
        let report = self.ended_by_the_owners_loss(sync).await?;
        self.release(ingestors_questions);
        let unreached = |outcome| PartitionSync {
            confirmed: 0,
            asked: 0,
            outcome,
        };
        expect_report(
            &report,
            SyncEnding::Failed,
            unreached(PartitionSyncOutcome::Failed {
                reason: SyncFailure::OwnerLost,
            }),
            unreached(PartitionSyncOutcome::Cancelled {
                waiting_for: SyncWait::Owner,
            }),
        )
    }

    /// The owner stops while it holds the questions and starts again at once from what it had
    /// saved. That run can save what is left, which is not what the statement was asked for.
    async fn restart_the_owner(&self) -> io::Result<()> {
        self.keep_the_second_key_in_memory().await?;
        let sync = self
            .begin_held("DURABLE TO OWNER", self.owner_questions(), &SyncWait::Owner)
            .await?;
        self.crash(self.owner).await?;
        self.release(self.owner_questions());
        let restarted = self.restart(self.owner).await?;
        let report = sync
            .ended_within(restarted, READY, "after its owner started again")
            .await?;
        expect_lost_owner(&report)?;
        let resumed = wait_for_checkpoint_keys(&self.observer, None, &[EVENT_KEY]).await?;
        self.record(format!("{resumed} goes on without the second key"));
        Ok(())
    }

    /// Publishes a second key. The owner published its state with the first one, so nothing but a
    /// `SYNC` takes this key out of its memory within the run.
    async fn keep_the_second_key_in_memory(&self) -> io::Result<()> {
        publish(self.source, 2).await?;
        let owner = node_name(self.owner);
        wait_for_checkpoint_keys(&self.observer, Some(&owner), &[EVENT_KEY]).await?;
        Ok(())
    }

    /// Waits until the replica runs the deduplicator and serves exactly `keys` from its copy.
    async fn replica_takes_over_with(&self, keys: &[i64]) -> io::Result<()> {
        let replica = node_name(self.replica);
        wait_for_checkpoint_keys(&self.observer, Some(&replica), keys).await?;
        self.record(format!("{replica} took over with the keys {keys:?}"));
        Ok(())
    }

    fn leader_link(&self) -> Link {
        Link {
            from: self.leader,
            to: self.owner,
            cut: LEADER_CUT,
        }
    }

    fn replica_link(&self) -> Link {
        Link {
            from: self.owner,
            to: self.replica,
            cut: REPLICA_CUT,
        }
    }

    /// The leader's questions, one for each partition, as the owner of both receives them.
    fn owner_questions(&self) -> HeldQuestions {
        HeldQuestions {
            on: self.owner,
            question: HeldDomainQuestion::UnitSync,
        }
    }

    /// That owner's questions, one for each partition, as its replica receives them.
    fn copy_questions(&self) -> HeldQuestions {
        HeldQuestions {
            on: self.replica,
            question: HeldDomainQuestion::UnitCopy,
        }
    }

    /// Both partitions on the deduplicator's owner, each waiting for `wait`.
    fn both_wait_for(&self, wait: &SyncWait) -> Listing {
        let mut listing = Listing::new();
        for node in STATEFUL {
            listing.insert(node.to_string(), ListedWait::on(self.owner, wait));
        }
        listing
    }

    /// Sends `SYNC {level};` through the leader's session, and follows it in a task of its own.
    fn begin(&self, level: &str) -> PendingSync {
        let session = self.statements.clone();
        let statement = format!("SYNC {level};");
        let sent = statement.clone();
        let report = AbortOnDropHandle::new(spawn(async move { run_sync(&session, &sent).await }));
        PendingSync { statement, report }
    }

    /// Sends `SYNC {level};` while `questions` are held, and returns it once both partitions have
    /// waited for `wait` for a while because of that.
    async fn begin_held(
        &self,
        level: &str,
        questions: HeldQuestions,
        wait: &SyncWait,
    ) -> io::Result<PendingSync> {
        self.hold(questions);
        let begun = Instant::now();
        let sync = self.begin(level);
        self.arrives(questions, begun, READY).await?;
        let waiting = self.both_wait_for(wait);
        self.wait_until_listed(&sync, &waiting).await?;
        sleep(SETTLE).await;
        self.still_lists(&sync, &waiting, "while its questions were held")
            .await?;
        self.record(format!(
            "{} holds the questions of '{}'",
            questions.on, sync.statement
        ));
        Ok(sync)
    }

    /// Waits until `sync` reached its level within `bound` of `since`, with both partitions
    /// confirmed by the `copies` replicas its level asks for.
    async fn reaches(
        &self,
        sync: PendingSync,
        copies: u32,
        since: Instant,
        bound: Duration,
        after: &str,
    ) -> io::Result<()> {
        let statement = sync.statement.clone();
        let report = sync.ended_within(since, bound, after).await?;
        let took = since.elapsed();
        let reached = PartitionSync {
            confirmed: copies,
            asked: copies,
            outcome: PartitionSyncOutcome::Reached,
        };
        expect_report(&report, SyncEnding::Reached, reached.clone(), reached)?;
        self.record(format!("'{statement}' reached its level {took:?} {after}"));
        Ok(())
    }

    /// Waits until the cluster recorded the deduplicator's owner lost and `sync` ended with it.
    async fn ended_by_the_owners_loss(&self, sync: PendingSync) -> io::Result<SyncReport> {
        wait_for_node_recorded_lost(self.bystander, self.owner).await?;
        self.record(format!("the cluster recorded {} lost", self.owner));
        sync.ended_within(Instant::now(), READY, "after its owner was recorded lost")
            .await
    }

    /// Waits until the leader lists every wait of `expected` for `sync`. It may list others too.
    async fn wait_until_listed(&self, sync: &PendingSync, expected: &Listing) -> io::Result<()> {
        self.wait_for_listing(sync, &format!("{expected:?}"), |listed| {
            lists(listed, expected)
        })
        .await
    }

    /// Waits until the leader lists what `accepted` takes for `sync`, which `expected` names.
    async fn wait_for_listing(
        &self,
        sync: &PendingSync,
        expected: &str,
        accepted: impl Fn(&Listing) -> bool,
    ) -> io::Result<()> {
        let mut listed = Listing::new();
        let waited = timeout(READY, async {
            loop {
                consume_budget().await;
                sync.still_runs("before it was listed as expected")?;
                listed = self.listing().await?;
                if accepted(&listed) {
                    return Ok::<(), io::Error>(());
                }
                sleep(POLL).await;
            }
        })
        .await;
        match waited {
            Ok(found) => found,
            Err(_) => Err(io::Error::other(format!(
                "'{}' never listed {expected} as waiting; it last listed {listed:?}",
                sync.statement
            ))),
        }
    }

    /// Checks that `sync` runs and that the leader still lists every wait of `expected` for it.
    async fn still_lists(
        &self,
        sync: &PendingSync,
        expected: &Listing,
        when: &str,
    ) -> io::Result<()> {
        let listed = self.listing().await?;
        sync.still_runs(when)?;
        if !lists(&listed, expected) {
            return Err(io::Error::other(format!(
                "'{}' waited for {listed:?} instead of {expected:?} {when}",
                sync.statement
            )));
        }
        Ok(())
    }

    /// Checks that `sync` runs and that neither partition of the deduplicator's owner has reached
    /// the level as far as the leader lists, whatever each waits for.
    async fn still_lists_both(&self, sync: &PendingSync, when: &str) -> io::Result<()> {
        let listed = self.listing().await?;
        sync.still_runs(when)?;
        for node in STATEFUL {
            let on_the_owner = match listed.get(node) {
                Some(wait) => wait.server.as_deref() == Some(self.owner),
                None => false,
            };
            if !on_the_owner {
                return Err(io::Error::other(format!(
                    "'{}' waited for {listed:?} without {node} on {} {when}",
                    sync.statement, self.owner
                )));
            }
        }
        Ok(())
    }

    /// What `SHOW OPERATIONS` says the one running statement waits for.
    async fn listing(&self) -> io::Result<Listing> {
        let outcome = command(&self.observer, "SHOW OPERATIONS;").await?;
        let Some(state) = outcome.state else {
            return Err(io::Error::other("the operations came without typed state"));
        };
        let StateInspectionResult::Page(page) = &state.result else {
            return Err(io::Error::other(format!(
                "the operations came without a page: {:?}",
                state.result
            )));
        };
        let mut listing = Listing::new();
        for unit in &page.units {
            for section in &unit.sections {
                if section.name == "waits" {
                    read_waits(section, &mut listing)?;
                }
            }
        }
        Ok(listing)
    }

    /// Cuts `link`, and returns when a step that has it return may mend it.
    async fn sever(&self, link: Link) -> io::Result<Instant> {
        request(self.faults, Fault::Sever(link.from, link.to)).await?;
        self.record(format!(
            "cut the link between {} and {}",
            link.from, link.to
        ));
        Ok(instant_after(Instant::now(), link.cut))
    }

    /// Mends `link`, and returns when it did.
    async fn mend(&self, link: Link) -> io::Result<Instant> {
        request(self.faults, Fault::Mend(link.from, link.to)).await?;
        self.record(format!(
            "mended the link between {} and {}",
            link.from, link.to
        ));
        Ok(Instant::now())
    }

    async fn crash(&self, node: &'static str) -> io::Result<()> {
        request(self.faults, Fault::Crash(node)).await?;
        self.record(format!("crashed {node}"));
        Ok(())
    }

    /// Starts the crashed `node` again with its own files, and returns when it did.
    async fn restart(&self, node: &'static str) -> io::Result<Instant> {
        request(self.faults, Fault::Restart(node)).await?;
        self.record(format!("started {node} again"));
        Ok(Instant::now())
    }

    /// Holds the `questions` that arrive from now on, until [`Self::release`].
    fn hold(&self, questions: HeldQuestions) {
        self.pauses
            .pause_domain_question_on(node_name(questions.on), domain(), questions.question);
    }

    /// Lets the server go on with the `questions` it holds, and holds no more of them.
    fn release(&self, questions: HeldQuestions) {
        self.pauses.release_domain_question_pause(
            &node_name(questions.on),
            &domain(),
            questions.question,
        );
    }

    /// Waits until one of the held `questions` arrived within `bound` of `since`.
    async fn arrives(
        &self,
        questions: HeldQuestions,
        since: Instant,
        bound: Duration,
    ) -> io::Result<()> {
        let node = node_name(questions.on);
        let domain = domain();
        let arrival =
            self.pauses
                .wait_for_domain_question_pause(&node, &domain, questions.question);
        timeout_at(instant_after(since, bound), arrival)
            .await
            .map_err(|_| {
                io::Error::other(format!(
                    "{node} was asked no {:?} question within {bound:?}",
                    questions.question
                ))
            })
    }

    fn record(&self, event: String) {
        self.trace.record("observer", event);
    }
}

impl PendingSync {
    fn still_runs(&self, when: &str) -> io::Result<()> {
        if self.report.is_finished() {
            return Err(io::Error::other(format!(
                "'{}' ended {when}",
                self.statement
            )));
        }
        Ok(())
    }

    /// Waits until the statement ended within `bound` of `since`, and returns what it reported.
    async fn ended_within(
        self,
        since: Instant,
        bound: Duration,
        after: &str,
    ) -> io::Result<SyncReport> {
        let Self { statement, report } = self;
        let ended = timeout_at(instant_after(since, bound), report)
            .await
            .map_err(|_| {
                io::Error::other(format!(
                    "'{statement}' did not end within {bound:?} {after}"
                ))
            })?;
        ended.map_err(io::Error::other)?
    }
}

impl ListedWait {
    fn on(server: &str, wait: &SyncWait) -> Self {
        Self {
            server: Some(server.to_string()),
            waits_for: wait.to_string(),
        }
    }
}

/// Runs the `SYNC` `statement` until it ends, and returns how far it says each partition came. It
/// reports that however it ended, and succeeds exactly when it reached its level.
async fn run_sync(session: &Client, statement: &str) -> io::Result<SyncReport> {
    let outcome = session
        .execute(statement)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let succeeded = outcome.succeeded();
    let Some(report) = outcome.sync_report else {
        return Err(io::Error::other(format!(
            "'{statement}' ended without a report: {}",
            outcome.message
        )));
    };
    if succeeded != report.ending.is_reached() {
        return Err(io::Error::other(format!(
            "'{statement}' answered success as {succeeded} and reported {report:?}"
        )));
    }
    Ok(*report)
}

/// Checks that `report` ended as `ending`, with the partitions of the deduplicator and of the
/// ingestor as given.
fn expect_report(
    report: &SyncReport,
    ending: SyncEnding,
    dedupe: PartitionSync,
    ingest: PartitionSync,
) -> io::Result<()> {
    let expected = BTreeMap::from([("dedupe", dedupe), ("ingest", ingest)]);
    let mut reported = BTreeMap::new();
    for (partition, sync) in &report.partitions {
        reported.insert(partition.unit.node.identifier.as_str(), sync.clone());
    }
    if report.ending != ending || report.partitions.len() != expected.len() || reported != expected
    {
        return Err(io::Error::other(format!(
            "the statement had to end as {ending:?} with {expected:?}: {report:?}"
        )));
    }
    Ok(())
}

/// Checks that `report` failed for the loss of the server that ran both partitions, and claims
/// nothing for either.
fn expect_lost_owner(report: &SyncReport) -> io::Result<()> {
    let lost = PartitionSyncOutcome::Failed {
        reason: SyncFailure::OwnerLost,
    };
    let mut names_the_loss = false;
    let mut claims = false;
    for partition in report.partitions.values() {
        names_the_loss |= partition.outcome == lost;
        claims |= partition.confirmed > 0 || partition.outcome == PartitionSyncOutcome::Reached;
    }
    if report.ending != SyncEnding::Failed || !names_the_loss || claims {
        return Err(io::Error::other(format!(
            "the statement had to fail for its lost owner and claim nothing: {report:?}"
        )));
    }
    Ok(())
}

/// Adds the partitions that `section`, the waits of the cluster's operations, lists to `listing`.
/// The row of a statement none of whose partitions waits any more names no graph node.
fn read_waits(section: &StateInspectionSection, listing: &mut Listing) -> io::Result<()> {
    let column = |name: &str| {
        section
            .schema
            .fields
            .iter()
            .position(|field| field.name.as_str() == name)
            .ok_or_else(|| io::Error::other(format!("the waits have no column {name}")))
    };
    let entity_column = column("entity")?;
    let server_column = column("node")?;
    let wait_column = column("waits_for")?;
    for frame in &section.frames {
        for row in frame.batch().rows() {
            let Some(CellView::String(entity)) = row.get(entity_column) else {
                continue;
            };
            let server = match row.get(server_column) {
                Some(CellView::String(server)) => Some(server.to_string()),
                _ => None,
            };
            let Some(CellView::String(waits_for)) = row.get(wait_column) else {
                return Err(io::Error::other(format!(
                    "{entity} waits for nothing named"
                )));
            };
            let waits_for = waits_for.to_string();
            listing.insert(entity.to_string(), ListedWait { server, waits_for });
        }
    }
    Ok(())
}

/// Whether `listed` has every wait of `expected`.
fn lists(listed: &Listing, expected: &Listing) -> bool {
    expected
        .iter()
        .all(|(node, wait)| listed.get(node) == Some(wait))
}

/// The wait for the copy `node` keeps.
fn copy_on(node: &str) -> SyncWait {
    SyncWait::Replicas {
        nodes: BTreeSet::from([node_name(node)]),
    }
}

fn node_name(node: &str) -> ClusterNodeName {
    node.parse().assured("the simulated nodes have valid names")
}

/// The session of `node` among the `sessions` of the simulated nodes, in their order.
fn session_of<'a>(sessions: [&'a Client; NODES.len()], node: &str) -> &'a Client {
    let position = NODES
        .into_iter()
        .position(|name| name == node)
        .assured("the node is one of the simulated nodes");
    sessions[position]
}

/// Moves the graph node `kind` `name` to `node`, wherever the scheduler put it first, and waits
/// until it runs there.
async fn place(client: &Client, kind: &str, name: &str, node: &str) -> io::Result<()> {
    let keyword = kind.to_uppercase();
    command(
        client,
        &format!("RELOCATE {keyword} {name} ONTO NODE {node} IGNORE PREFERENCES;"),
    )
    .await?;
    let placed = format!("owner={node}");
    wait_for_status_line(client, kind, name, &format!("placed on {node}"), |fields| {
        fields.contains(&placed.as_str())
    })
    .await?;
    Ok(())
}

fn instant_after(since: Instant, bound: Duration) -> Instant {
    since
        .checked_add(bound)
        .assured("the bound after a simulated instant is representable")
}
