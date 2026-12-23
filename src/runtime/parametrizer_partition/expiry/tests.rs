//! What the owner decides about idle and draining branches from the answers of two nodes.

use std::{num::NonZeroU16, slice};

use futures_util::FutureExt as _;
use nervix_models::ResolvedParametrizerPartitions;

use super::{
    super::tests::{clock_at, subject, tenant},
    *,
};

const TTL: std::time::Duration = std::time::Duration::from_secs(5);

fn second(second: i64) -> Timestamp {
    Timestamp::from_unix_nanos(second * 1_000_000_000)
}

fn owner_of(limit: usize) -> ParametrizerPartition {
    ParametrizerPartition::new(
        subject(),
        NonZeroUsize::new(limit).expect("a positive limit"),
        TTL,
        Vec::new(),
        BranchRegistry::new(),
    )
}

impl ParametrizerPartition {
    /// Run one whole expiry scan at `now`, whose nodes have nothing of any branch in motion. Returns
    /// the removal it publishes.
    pub(in crate::runtime::parametrizer_partition) fn expire(
        &mut self,
        now: Timestamp,
    ) -> Option<BranchTablePublication> {
        let asked = |branch: NamedBranch| AskedBranch {
            branch,
            answers: vec![FINISHED],
        };
        let quiet = self.quiet_branches(now).into_iter().map(asked).collect();
        let (drained, _) = self.drain_idle_branches(now, quiet);
        let rounds = drained.into_iter().map(|before| {
            let now = asked(before.branch.clone());
            (before, now)
        });
        self.settle_draining_branches(rounds).removal
    }
}

fn named(owner: &ParametrizerPartition, key: &BranchKey) -> NamedBranch {
    NamedBranch {
        key: key.clone(),
        incarnation: owner
            .registry
            .incarnation_of(key)
            .expect("the partition holds the branch"),
    }
}

/// What two nodes said about `branch`.
fn asked(branch: &NamedBranch, answers: [NodeWork; 2]) -> AskedBranch {
    AskedBranch {
        branch: branch.clone(),
        answers: answers.to_vec(),
    }
}

/// A node that heard that the branch is draining and has nothing of it in motion.
const FINISHED: NodeWork = NodeWork {
    draining: true,
    ..NodeWork::UNKNOWN
};

/// The kinds of the decisions in `publication`, each with its key.
fn kinds(publication: &BranchTablePublication) -> Vec<(BranchKey, BranchDecisionKind)> {
    publication
        .changes
        .iter()
        .map(|change| {
            let key = BranchKey::from_remote_key(change.key.clone())
                .expect("a published key is valid")
                .expect("a partition's branch has a key");
            (key, change.kind)
        })
        .collect()
}

/// The decision of `owner` to drain the branches that were idle for their `TTL` at `now`, while no
/// node has anything of them in motion.
pub(in crate::runtime::parametrizer_partition) fn drain_idle(
    owner: &mut ParametrizerPartition,
    now: Timestamp,
) -> Option<BranchTablePublication> {
    let mut quiet = Vec::new();
    for branch in owner.quiet_branches(now) {
        quiet.push(asked(&branch, [NodeWork::UNKNOWN; 2]));
    }
    owner.drain_idle_branches(now, quiet).1
}

/// The decision of `owner` to remove its draining branches, once no node has anything of them in
/// motion.
pub(in crate::runtime::parametrizer_partition) fn remove_drained(
    owner: &mut ParametrizerPartition,
) -> Option<BranchTablePublication> {
    let mut rounds = Vec::new();
    for branch in owner.draining_branches() {
        rounds.push((asked(&branch, [FINISHED; 2]), asked(&branch, [FINISHED; 2])));
    }
    owner.settle_draining_branches(rounds).removal
}

#[test]
fn a_branch_that_was_idle_for_its_ttl_drains_and_is_then_removed() {
    let mut owner = owner_of(4);
    let (acme, beta) = (tenant("acme"), tenant("beta"));
    owner.place(acme.clone(), second(1));
    owner.place(beta.clone(), second(4));
    let branch = named(&owner, &acme);
    assert_eq!(
        owner.quiet_branches(second(5)),
        [],
        "neither TTL has passed yet"
    );
    assert_eq!(owner.quiet_branches(second(6)), slice::from_ref(&branch));

    let first_round = asked(&branch, [NodeWork::UNKNOWN; 2]);
    let (draining, drain) = owner.drain_idle_branches(second(6), vec![first_round]);
    let drain = drain.expect("the nodes have to hear that the branch drains");
    assert_eq!(kinds(&drain), [(acme.clone(), BranchDecisionKind::Drain)]);
    assert_eq!(drain.version, owner.table.version);
    assert_eq!(owner.draining_branches(), slice::from_ref(&branch));
    assert_eq!(
        owner.quiet_branches(second(6)),
        [],
        "a draining branch is not looked at as a quiet one"
    );

    let second_round = asked(&branch, [FINISHED; 2]);
    let settled = owner.settle_draining_branches(draining.into_iter().zip([second_round]));
    let removal = settled.removal.expect("a drained branch is removed");
    assert_eq!(
        kinds(&removal),
        [(acme.clone(), BranchDecisionKind::Remove)]
    );
    assert!(removal.version > drain.version);
    assert!(settled.moving.is_empty() && !settled.unheard);
    assert!(!owner.registry.contains_key(&acme));
    assert!(!owner.table.branches.contains_key(&acme));
    assert!(owner.registry.contains_key(&beta));
}

#[test]
fn a_branch_counts_its_ttl_from_the_last_message_a_node_finished() {
    let mut owner = owner_of(4);
    let (acme, beta) = (tenant("acme"), tenant("beta"));
    owner.place(acme.clone(), second(1));
    owner.place(beta.clone(), second(1));
    let (acme, beta) = (named(&owner, &acme), named(&owner, &beta));
    let finished = NodeWork {
        finished_at: Some(second(8)),
        ..NodeWork::UNKNOWN
    };
    let busy = NodeWork {
        accepted: true,
        ..NodeWork::UNKNOWN
    };
    let version = owner.table.version;
    let (draining, drain) = owner.drain_idle_branches(
        second(10),
        vec![
            asked(&acme, [NodeWork::UNKNOWN, finished]),
            asked(&beta, [busy, NodeWork::UNKNOWN]),
        ],
    );
    assert!(draining.is_empty() && drain.is_none());
    assert_eq!(owner.table.version, version, "no node has to hear anything");
    assert_eq!(owner.registry.idle_since(&acme.key), Some(second(8)));
    assert_eq!(owner.registry.idle_since(&beta.key), Some(second(10)));
    assert_eq!(
        owner.registry.last_activity_of(&acme.key),
        Some(second(1)),
        "finishing a message is no input, so the branch keeps its place in the LRU order"
    );
    assert_eq!(owner.quiet_branches(second(12)), []);
    assert_eq!(owner.quiet_branches(second(13)), slice::from_ref(&acme));
    assert_eq!(owner.quiet_branches(second(15)), [acme, beta]);
}

#[test]
fn output_a_branch_made_by_itself_does_not_keep_it_from_draining() {
    let mut owner = owner_of(4);
    let acme = tenant("acme");
    owner.place(acme.clone(), second(1));
    let branch = named(&owner, &acme);
    let emitting = NodeWork {
        generated: true,
        taken: 3,
        ..NodeWork::UNKNOWN
    };
    let round = asked(&branch, [NodeWork::UNKNOWN, emitting]);
    let (draining, drain) = owner.drain_idle_branches(second(6), vec![round]);
    assert!(drain.is_some());

    let still_emitting = NodeWork {
        draining: true,
        ..emitting
    };
    let round = asked(&branch, [FINISHED, still_emitting]);
    let settled = owner.settle_draining_branches(draining.into_iter().zip([round]));
    assert!(settled.removal.is_none() && settled.moving.is_empty() && !settled.unheard);
    assert_eq!(
        owner.draining_branches(),
        slice::from_ref(&branch),
        "the branch stays until the output it already made is delivered"
    );

    let delivered = NodeWork {
        generated: false,
        ..still_emitting
    };
    let rounds = [(
        asked(&branch, [FINISHED, delivered]),
        asked(&branch, [FINISHED, delivered]),
    )];
    let settled = owner.settle_draining_branches(rounds);
    assert!(settled.removal.is_some());
}

#[test]
fn input_that_arrives_while_the_nodes_answer_keeps_the_branch() {
    let mut owner = owner_of(4);
    let acme = tenant("acme");
    let incarnation = owner.place(acme.clone(), second(1)).incarnation;
    let quiet = owner.quiet_branches(second(6));
    assert_eq!(quiet.len(), 1);

    assert!(owner.report(&acme, incarnation, second(6)).0);
    let round = asked(&quiet[0], [NodeWork::UNKNOWN; 2]);
    let (draining, drain) = owner.drain_idle_branches(second(6), vec![round]);
    assert!(draining.is_empty() && drain.is_none());
    assert!(owner.is_living(&acme));
}

#[test]
fn a_draining_branch_takes_no_input_and_keeps_its_place() {
    let mut owner = owner_of(2);
    let (acme, beta, gamma) = (tenant("acme"), tenant("beta"), tenant("gamma"));
    let incarnation = owner.place(acme.clone(), second(1)).incarnation;
    owner.place(beta.clone(), second(4));
    let branch = named(&owner, &acme);
    let round = asked(&branch, [NodeWork::UNKNOWN; 2]);
    let (_, drain) = owner.drain_idle_branches(second(6), vec![round]);
    assert!(drain.is_some());

    assert!(
        !owner.report(&acme, incarnation, second(6)).0,
        "the entry point has to wait for the key's next branch"
    );
    let placed = owner.place(gamma, second(6));
    let changes = placed.publication.expect("a new branch is published");
    assert_eq!(
        kinds(&changes)[0],
        (acme, BranchDecisionKind::Remove),
        "a draining branch counts toward the limit until it is removed"
    );
}

#[test]
fn a_key_that_moved_while_the_nodes_answered_is_left_to_its_new_partition() {
    let mut owner = owner_of(4);
    let (acme, beta) = (tenant("acme"), tenant("beta"));
    owner.place(acme.clone(), second(1));
    owner.place(beta.clone(), second(1));
    let (quiet, draining) = (named(&owner, &acme), named(&owner, &beta));
    let round = asked(&draining, [NodeWork::UNKNOWN; 2]);
    let (beta_drains, _) = owner.drain_idle_branches(second(6), vec![round]);
    // The parametrizer's only partition becomes two others.
    let two = ResolvedParametrizerPartitions::Direct(NonZeroU16::MIN.saturating_add(1));
    let change = UnitPartitionTransition {
        parametrizer: subject().parametrizer,
        epoch: subject().epoch,
        current: RelayPartitioning::of_partitions(two),
        previous: RelayPartitioning::Whole,
        unit: Unit::SINGLE,
    };
    owner.transition = Some(OwnerTransition::begin(
        &Runtime::default(),
        &subject(),
        change,
        &owner.registry,
    ));
    for key in [&acme, &beta] {
        let (released, _) = owner.release(key);
        assert!(matches!(released, PartitionClaimOutcome::Released(_)));
    }

    let round = asked(&quiet, [NodeWork::UNKNOWN; 2]);
    let (acme_drains, drain) = owner.drain_idle_branches(second(6), vec![round]);
    assert!(acme_drains.is_empty() && drain.is_none());
    let round = asked(&draining, [FINISHED; 2]);
    let settled = owner.settle_draining_branches(beta_drains.into_iter().zip([round]));
    assert!(settled.removal.is_none() && settled.moving.is_empty() && !settled.unheard);
    assert_eq!(owner.registry.len(), 2);
}

#[test]
fn a_draining_branch_waits_for_a_node_that_missed_the_decision_or_took_something() {
    let mut owner = owner_of(4);
    let acme = tenant("acme");
    owner.place(acme.clone(), second(1));
    let branch = named(&owner, &acme);
    let round = asked(&branch, [NodeWork::UNKNOWN; 2]);
    let (mut draining, _) = owner.drain_idle_branches(second(6), vec![round]);
    let first_round = draining.pop().expect("the branch drains");

    let missed = asked(&branch, [FINISHED, NodeWork::UNKNOWN]);
    let settled = owner.settle_draining_branches([(first_round, missed)]);
    assert!(settled.unheard && settled.removal.is_none());

    let passed_through = NodeWork {
        taken: 1,
        ..FINISHED
    };
    let rounds = [(
        asked(&branch, [FINISHED; 2]),
        asked(&branch, [FINISHED, passed_through]),
    )];
    let settled = owner.settle_draining_branches(rounds);
    assert_eq!(settled.moving, [branch]);
    assert!(settled.removal.is_none() && !settled.unheard);
}

#[test]
fn a_node_names_a_finished_branch_once_and_again_after_it_took_in_the_whole_table() {
    let node = |name: &str| ClusterNodeName::parse(name).expect("a valid node");
    let former = FormerViews::default();
    let mut owner = owner_of(4);
    let (acme, beta) = (tenant("acme"), tenant("beta"));
    owner.place(acme.clone(), second(1));
    owner.place(beta.clone(), second(1));
    let (acme, beta) = (named(&owner, &acme), named(&owner, &beta));
    let follower = ParametrizerPartitionService::new(
        subject(),
        None,
        node("node-1"),
        RelayPartitioning::Whole,
        1,
        clock_at(second(10)),
        ServiceOrigin::default(),
    );
    let owners_table = |owner: &ParametrizerPartition| OwnersTable {
        owner: node("node-1"),
        table: owner.table.clone(),
    };
    follower.replace_view(owners_table(&owner), &former);
    let output = follower
        .view
        .load()
        .work(&beta.key, beta.incarnation)
        .and_then(|work| work.start(crate::runtime::branch_work::WorkOrigin::Generated))
        .expect("a living branch makes output");

    let rounds = [&acme, &beta].map(|branch| asked(branch, [NodeWork::UNKNOWN; 2]));
    let (_, drain) = owner.drain_idle_branches(second(10), rounds.into());
    let drain = drain.expect("both branches drain");
    assert!(follower.publish(&drain, &former));
    assert_eq!(
        follower.take_finished_branches(),
        [],
        "the owner asks every node itself about the branches it has just begun to drain"
    );

    let whole_table = || std::future::ready(Ok(owners_table(&owner)));
    let installed = follower
        .install_table(FormerViews::default, whole_table)
        .now_or_never()
        .expect("the owner's table is at hand");
    assert!(
        installed.is_ok(),
        "nothing else reached the follower meanwhile"
    );
    assert_eq!(follower.take_finished_branches(), slice::from_ref(&acme));
    drop(output);
    assert_eq!(follower.take_finished_branches(), slice::from_ref(&beta));
    assert_eq!(follower.take_finished_branches(), []);

    // On the owner's node this stands for what another node said.
    follower.note_finished_branches(std::slice::from_ref(&beta));
    assert_eq!(follower.take_finished_branches(), [beta]);
}

/// How many bytes `branch` takes in a message between nodes.
fn encoded_size(branch: &NamedBranch) -> u64 {
    let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&branch.reference())
        .expect("a branch's name encodes");
    encoded.len().arch_into()
}

#[test]
fn a_scan_asks_about_its_branches_in_lists_that_each_fit_into_one_command() {
    let branch = |name: &str| NamedBranch {
        key: tenant(name),
        incarnation: 1,
    };
    let short = ["a", "b", "c", "d", "e"].map(branch);
    let long = branch(&"x".repeat(1_000));
    let room_for_two = encoded_size(&short[0]) * 2;
    assert!(encoded_size(&long) > room_for_two);

    assert_eq!(
        branch_pages(room_for_two, &short),
        [&short[..2], &short[2..4], &short[4..]],
        "each list takes as many names as fit"
    );
    let [first, second, third, ..] = short;
    assert_eq!(
        branch_pages(
            room_for_two,
            &[first.clone(), long.clone(), second.clone(), third.clone()]
        ),
        [vec![first], vec![long], vec![second, third]],
        "a name that fits into no list is asked about alone"
    );
    assert!(branch_pages(room_for_two, &[]).is_empty());
}

#[test]
fn a_scan_asks_about_every_draining_branch_when_an_answer_is_missing_or_a_node_ran_again() {
    let run = |incarnation| NodeRun {
        node: ClusterNodeName::parse("node-2").expect("a valid node"),
        incarnation: ClusterNodeIncarnation::new(incarnation),
    };
    let mut expiry = BranchExpiry::new(&[]);
    assert!(!expiry.asks_about_every_draining_branch(&[]));
    assert!(expiry.asks_about_every_draining_branch(&[run(1)]));
    assert!(!expiry.asks_about_every_draining_branch(&[run(1)]));
    assert!(expiry.asks_about_every_draining_branch(&[run(2)]));
    expiry.ask_again();
    assert!(expiry.asks_about_every_draining_branch(&[run(2)]));
    assert!(!expiry.asks_about_every_draining_branch(&[run(2)]));
}
