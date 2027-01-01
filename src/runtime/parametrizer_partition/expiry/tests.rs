//! What the owner decides about idle and draining branches from the answers of two nodes.

use std::{num::NonZeroU16, slice};

use futures_util::FutureExt as _;
use nervix_models::{
    AckMode, CreateDeduplicator, CreateRelay, CreateReorderer, CreateSchema, CreateWindowProcessor,
    ErrorArms, Model, NodeParametrization, NodeSchedule, ParseAsType, ProcessorInputs,
    ProcessorOutputs, RelayParametrization, ResolvedParametrizerPartitions, SchemaField,
    SchemaFingerprint, WindowBound, WindowStateLimit,
};
use nervix_primitives::sync::mpsc;
use nonzero_ext::nonzero;

use super::{
    super::tests::{clock_at, ordered, subject, tenant},
    *,
};
use crate::runtime::{
    DomainRoutingSnapshot, UnitRestore,
    test_fixtures::{
        install_test_domain_execution, named, scheduled_model, scheduled_unit_without_reads,
        test_execution_revision, test_key_declaration, window_outputs,
    },
};

const TTL: std::time::Duration = std::time::Duration::from_secs(5);

fn second(second: i64) -> Timestamp {
    Timestamp::from_unix_nanos(second * 1_000_000_000)
}

fn owner_of(limit: usize) -> ParametrizerPartition {
    ParametrizerPartition::new(
        subject(),
        Some(NonZeroUsize::new(limit).expect("a positive limit")),
        TTL,
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    )
}

impl ParametrizerPartition {
    /// Run one whole expiry scan at `now`, whose nodes have nothing of any branch in motion. Returns
    /// the removal it publishes.
    pub(in crate::runtime) fn expire(&mut self, now: Timestamp) -> Option<BranchTablePublication> {
        self.expire_publications(now).1
    }

    /// Run one whole expiry scan at `now`, whose nodes have nothing of any branch in motion. Returns
    /// both the drain publication and the removal publication it produces.
    pub(in crate::runtime::parametrizer_partition) fn expire_publications(
        &mut self,
        now: Timestamp,
    ) -> (
        Option<BranchTablePublication>,
        Option<BranchTablePublication>,
    ) {
        let asked = |branch: NamedBranch| AskedBranch {
            branch,
            answers: vec![FINISHED],
        };
        let quiet = self.quiet_branches(now).into_iter().map(asked).collect();
        let (drained, drain_publication) = self.drain_idle_branches(now, quiet);
        let rounds = drained.into_iter().map(|before| {
            let now = asked(before.branch.clone());
            (before, now)
        });
        (
            drain_publication,
            self.settle_draining_branches(rounds).removal,
        )
    }
}

fn branch_of(owner: &ParametrizerPartition, key: &BranchKey) -> NamedBranch {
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
    owner.place(ordered(&acme), second(1));
    owner.place(ordered(&beta), second(4));
    let branch = branch_of(&owner, &acme);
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
    owner.place(ordered(&acme), second(1));
    owner.place(ordered(&beta), second(1));
    let (acme, beta) = (branch_of(&owner, &acme), branch_of(&owner, &beta));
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
    owner.place(ordered(&acme), second(1));
    let branch = branch_of(&owner, &acme);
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
    let incarnation = owner.place(ordered(&acme), second(1)).incarnation;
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
    let incarnation = owner.place(ordered(&acme), second(1)).incarnation;
    owner.place(ordered(&beta), second(4));
    let branch = branch_of(&owner, &acme);
    let round = asked(&branch, [NodeWork::UNKNOWN; 2]);
    let (_, drain) = owner.drain_idle_branches(second(6), vec![round]);
    assert!(drain.is_some());

    assert!(
        !owner.report(&acme, incarnation, second(6)).0,
        "the entry point has to wait for the key's next branch"
    );
    let placed = owner.place(ordered(&gamma), second(6));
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
    owner.place(ordered(&acme), second(1));
    owner.place(ordered(&beta), second(1));
    let (quiet, draining) = (branch_of(&owner, &acme), branch_of(&owner, &beta));
    let round = asked(&draining, [NodeWork::UNKNOWN; 2]);
    let (beta_drains, _) = owner.drain_idle_branches(second(6), vec![round]);
    // The parametrizer's only partition becomes two others.
    let two = ResolvedParametrizerPartitions::Direct(NonZeroU16::MIN.saturating_add(1));
    let current = RelayPartitioning::of_partitions(two);
    let change = UnitPartitionTransition {
        parametrizer: subject().parametrizer,
        epoch: subject().epoch,
        current,
        previous: RelayPartitioning::Whole,
        holding: BTreeSet::new(),
        unit: Unit::SINGLE,
    };
    owner.transition = Some(OwnerTransition::begin(
        &Runtime::default(),
        &subject(),
        change,
        Arc::default(),
        &owner.registry,
    ));
    for key in [&acme, &beta] {
        let claimant = current
            .unit_of(&Some(key.clone()))
            .expect("direct partitioning maps every branch key to a partition");
        let (released, _) = owner.release(key, claimant);
        assert!(matches!(released, PartitionClaimOutcome::Released { .. }));
    }

    let round = asked(&quiet, [NodeWork::UNKNOWN; 2]);
    let (acme_drains, drain) = owner.drain_idle_branches(second(6), vec![round]);
    assert!(acme_drains.is_empty() && drain.is_none());
    let round = asked(&draining, [FINISHED; 2]);
    let settled = owner.settle_draining_branches(beta_drains.into_iter().zip([round]));
    assert!(settled.removal.is_none() && settled.moving.is_empty() && !settled.unheard);
    assert_eq!(owner.registry.len(), 2);

    owner.ended.clear();
    for key in [&acme, &beta] {
        assert!(owner.forget(key).is_some());
    }
    assert_eq!(
        owner.ended,
        [],
        "no session hears that a branch ended which lives on in another partition"
    );
}

/// The sessions on a node that does not follow the partition hear of the branches that take nothing
/// new any more from a list that the owner keeps.
#[test]
fn an_owner_lists_each_branch_that_drains_and_each_one_it_removes() {
    let mut owner = owner_of(2);
    let (acme, beta) = (tenant("acme"), tenant("beta"));
    owner.place(ordered(&acme), second(1));
    owner.place(ordered(&beta), second(4));
    let (acme, beta) = (branch_of(&owner, &acme), branch_of(&owner, &beta));
    assert_eq!(owner.ended, []);

    assert!(drain_idle(&mut owner, second(6)).is_some());
    assert!(remove_drained(&mut owner).is_some());
    assert_eq!(
        std::mem::take(&mut owner.ended),
        [acme.clone(), acme],
        "rows of the branch can reach a session after its node heard of the drain"
    );

    owner.place(ordered(&tenant("gamma")), second(7));
    let gamma = branch_of(&owner, &tenant("gamma"));
    owner.place(ordered(&tenant("delta")), second(8));
    assert_eq!(
        std::mem::take(&mut owner.ended),
        [beta],
        "the limit ends the branch that was idle for longest"
    );

    owner.limit = Some(NonZeroUsize::MIN);
    assert!(owner.trim_to_limit(None).is_some());
    assert_eq!(owner.ended, [gamma]);
}

#[test]
fn a_draining_branch_waits_for_a_node_that_missed_the_decision_or_took_something() {
    let mut owner = owner_of(4);
    let acme = tenant("acme");
    owner.place(ordered(&acme), second(1));
    let branch = branch_of(&owner, &acme);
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
    owner.place(ordered(&acme), second(1));
    owner.place(ordered(&beta), second(1));
    let (acme, beta) = (branch_of(&owner, &acme), branch_of(&owner, &beta));
    let follower = ParametrizerPartitionService::new(
        subject(),
        None,
        node("node-1"),
        tenant_order(),
        1,
        clock_at(second(10)),
        ServiceOrigin::default(),
    );
    let owners_table = |owner: &ParametrizerPartition| OwnersTable {
        owner: node("node-1"),
        start: owner.start,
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

/// A node that does not follow the owner has no table that says which branches drain. It names each
/// branch that the owner asked it about as a draining one, once the last of it is finished.
#[test]
fn a_node_without_a_table_names_each_branch_that_finishes_after_the_owners_question() {
    let former = FormerViews::default();
    let asked = ParametrizerPartitionService::new(
        subject(),
        None,
        named("node-1"),
        tenant_order(),
        1,
        clock_at(second(10)),
        ServiceOrigin::default(),
    );
    let [acme, beta] = ["acme", "beta"].map(|name| NamedBranch {
        key: tenant(name),
        incarnation: 4,
    });
    let start = |branch: &NamedBranch| {
        let count = asked
            .count_ahead(&branch.key, branch.incarnation, &former)
            .expect("the node goes by this view");
        count
            .start(crate::runtime::branch_work::WorkOrigin::Accepted)
            .expect("nothing says that the branch ends")
    };
    let (of_acme, of_beta) = (start(&acme), start(&beta));

    let answer = asked.work_of_draining(slice::from_ref(&acme), &former);
    assert!(answer.is_some_and(|works| works[0].accepted));
    assert_eq!(asked.take_finished_branches(), []);
    drop(of_beta);
    assert_eq!(
        asked.take_finished_branches(),
        [],
        "the owner has not said that this branch drains"
    );
    drop(of_acme);
    assert_eq!(asked.take_finished_branches(), [acme]);
    assert_eq!(asked.take_finished_branches(), []);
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
    let asking = |incarnation, follows| AskedNodes {
        others: vec![NodeRun {
            node: named("node-2"),
            incarnation: ClusterNodeIncarnation::new(incarnation),
            follows,
            row_holders: Vec::new(),
        }],
        own_row_holders: Vec::new(),
    };
    let run = |incarnation| asking(incarnation, true);
    let mut expiry = BranchExpiry::new(&[]);
    assert!(!expiry.asks_about_every_draining_branch(&AskedNodes::default()));
    assert!(expiry.asks_about_every_draining_branch(&run(1)));
    assert!(!expiry.asks_about_every_draining_branch(&run(1)));
    assert!(expiry.asks_about_every_draining_branch(&run(2)));
    expiry.ask_again();
    assert!(expiry.asks_about_every_draining_branch(&run(2)));
    assert!(!expiry.asks_about_every_draining_branch(&run(2)));

    let with_a_reorderer = AskedNodes {
        own_row_holders: vec![reorderer("ordered", Unit::SINGLE)],
        ..run(2)
    };
    assert!(expiry.asks_about_every_draining_branch(&with_a_reorderer));

    let listening = asking(2, false);
    assert!(expiry.asks_about_every_draining_branch(&listening));
    assert!(!expiry.asks_about_every_draining_branch(&listening));
    assert!(
        expiry.asks_about_every_draining_branch(&run(2)),
        "what a node that follows the owner by now said before went by no table"
    );
}

fn reorderer(name: &str, unit: Unit) -> NodeUnitRef {
    NodeUnitRef::new(
        NodeRef::new(ModelKind::Reorderer, named::<ModelName>(name)),
        unit,
    )
}

fn schema_of(name: &str, field: &str, ty: ParseAsType) -> CreateSchema {
    CreateSchema {
        labels: Default::default(),
        name: named(name),
        fields: vec![SchemaField {
            name: named(field),
            ty,
            optional: false,
            sensitive: false,
        }],
    }
}

/// The schedule of `processors`, which all read the relay `incoming` and send to `outgoing`.
fn revision_with(processors: Vec<NodeSchedule>) -> Arc<ExecutionRevision> {
    let parcel = schema_of("parcel", "rank", ParseAsType::I64);
    let mut nodes = Vec::new();
    for relay in ["incoming", "outgoing"] {
        nodes.push(scheduled_model(Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named(relay),
            schema: parcel.name.clone(),
            buffer: nonzero!(1usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        })));
    }
    for schema in [
        parcel,
        schema_of("order", "rank", ParseAsType::I64),
        schema_of("identity", "rank", ParseAsType::I64),
    ] {
        nodes.push(scheduled_model(Model::Schema(schema)));
    }
    nodes.extend(processors);
    test_execution_revision(&subject().domain, nodes)
}

/// The schedule entry of `model`, whose unit for each of the two partitions of `parametrizer` runs
/// on the node of `placed` at the partition's place.
fn scheduled_by(model: Model, parametrizer: &str, placed: [&str; 2]) -> NodeSchedule {
    let mut scheduled = NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]))
        .with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
            named(parametrizer),
            schema_of("tenant_key", "tenant", ParseAsType::String),
            ResolvedParametrizerPartitions::Direct(nonzero!(2u16)),
        )));
    for (unit, node) in scheduled.placement.units.values_mut().zip(placed) {
        unit.primary_node = Some(named(node));
        unit.assigned_nodes = vec![named(node)];
    }
    scheduled
}

fn reorderer_model(name: &str) -> Model {
    Model::Reorderer(CreateReorderer {
        labels: Default::default(),
        memory_request: None,
        name: named(name),
        from: ProcessorInputs::single(named("incoming")),
        output_routes: ProcessorOutputs::single(named("outgoing")),
        parametrized_by: NodeParametrization::unparametrized(),
        order_by: test_key_declaration("order", "INHERIT rank"),
        max_time: "1h".to_string(),
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
        error_arms: ErrorArms::NONE,
    })
}

fn deduplicator_model(name: &str) -> Model {
    Model::Deduplicator(CreateDeduplicator {
        labels: Default::default(),
        memory_request: None,
        name: named(name),
        from: ProcessorInputs::single(named("incoming")),
        output_routes: ProcessorOutputs::single(named("outgoing")),
        parametrized_by: NodeParametrization::unparametrized(),
        deduplicate_on: test_key_declaration("identity", "INHERIT rank"),
        max_time: "1h".to_string(),
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
        error_arms: ErrorArms::NONE,
    })
}

fn window_model(name: &str) -> Model {
    let one_message = || WindowBound {
        messages: Some(1),
        duration: None,
    };
    Model::WindowProcessor(CreateWindowProcessor {
        labels: Default::default(),
        memory_request: None,
        name: named(name),
        from: ProcessorInputs::single(named("incoming")),
        output_routes: window_outputs("outgoing", "SET rank = SUM(input.rank)"),
        parametrized_by: NodeParametrization::unparametrized(),
        width: one_message(),
        step: one_message(),
        state_limit: WindowStateLimit::Unbounded,
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
        error_arms: ErrorArms::NONE,
    })
}

/// A reorderer comes back with rows that are in motion, and a window processor with a result that can
/// be due. Only their units for the partition can have something of the partition's branches.
#[test]
fn an_owner_names_the_units_that_come_back_with_rows_of_its_partition() {
    let revision = revision_with(vec![
        scheduled_by(reorderer_model("ordered"), "tenants", ["node-1", "node-2"]),
        scheduled_by(
            deduplicator_model("distinct"),
            "tenants",
            ["node-2", "node-2"],
        ),
        scheduled_by(window_model("totals"), "tenants", ["node-2", "node-1"]),
        scheduled_by(reorderer_model("foreign"), "regions", ["node-2", "node-2"]),
    ]);
    let partition = |index| BranchPartitionSubject {
        unit: Unit::partition(index),
        ..subject()
    };
    let holders =
        |index| RowHolders::scheduled(&revision, &partition(index)).expect("every unit has a node");
    let (first, second) = (named("node-1"), named("node-2"));
    let window = |unit| {
        let processor = NodeRef::new(ModelKind::WindowProcessor, named::<ModelName>("totals"));
        NodeUnitRef::new(processor, unit)
    };
    assert_eq!(
        holders(0).on(&first),
        [reorderer("ordered", Unit::partition(0))]
    );
    assert_eq!(holders(0).on(&second), [window(Unit::partition(0))]);
    assert_eq!(holders(1).on(&first), [window(Unit::partition(1))]);
    assert_eq!(
        holders(1).on(&second),
        [reorderer("ordered", Unit::partition(1))]
    );
    assert!(
        holders(2).0.is_empty(),
        "a partition of the count before has no unit of either"
    );

    let mut nowhere = scheduled_by(reorderer_model("ordered"), "tenants", ["node-1", "node-2"]);
    for unit in nowhere.placement.units.values_mut() {
        unit.primary_node = None;
        unit.assigned_nodes.clear();
    }
    let revision = revision_with(vec![nowhere]);
    assert!(
        RowHolders::scheduled(&revision, &partition(0)).is_none(),
        "nobody can tell which rows a unit without a node comes back with"
    );
}

/// The rows a reorderer comes back with count only once it has them, so until then its node would
/// call a branch finished that still holds some.
#[nervix_primitives::test]
async fn a_node_answers_about_branches_once_its_reorderers_have_their_rows_back() {
    let runtime = Runtime::default();
    let subject = subject();
    let owner = named::<ClusterNodeName>("node-2");
    let branch = NamedBranch {
        key: tenant("acme"),
        incarnation: 7,
    };
    runtime.install_test_branch_partition(
        &subject.domain,
        &subject.parametrizer,
        subject.unit,
        owner.clone(),
        [(branch.key.clone(), branch.incarnation)],
    );
    let ordered = reorderer("ordered", subject.unit);
    let ask = |row_holders: &[NodeUnitRef]| {
        let branches = vec![branch.reference()];
        runtime.answer_branch_work(
            &owner,
            &subject,
            row_holders,
            AskedStanding::Followed,
            branches,
        )
    };
    let nothing_in_motion = Ok(BranchOwnershipAnswer::Work {
        reports: vec![report_of(NodeWork::UNKNOWN)],
    });
    let still_without_rows = Err(RemoteOperationFailure::not_ready(
        RemoteOperationSubject::Entity {
            domain: subject.domain.clone(),
            entity: ordered.node.clone(),
        },
    ));
    let holders = slice::from_ref(&ordered);
    assert_eq!(ask(&[]), nothing_in_motion, "no reorderer runs here");
    assert_eq!(
        ask(holders),
        still_without_rows,
        "the node has not installed the domain"
    );

    install_test_domain_execution(
        &runtime,
        &subject.domain,
        Vec::new(),
        DomainRoutingSnapshot::default(),
    );
    assert_eq!(
        ask(holders),
        still_without_rows,
        "the node does not run the unit yet"
    );
    assert_eq!(ask(&[]), nothing_in_motion);

    let (restore, unit_restore) = watch::channel(UnitRestore::Pending);
    let (commands, _unread) = mpsc::channel(1);
    let task = nervix_primitives::task::spawn(std::future::ready(()));
    let unit = ScheduledNodeTask {
        restore: unit_restore,
        ..scheduled_unit_without_reads(commands, task)
    };
    runtime
        .inner
        .executions
        .get_mut(&subject.domain)
        .expect("the domain was installed")
        .node_tasks
        .insert(ordered.clone(), unit);
    assert_eq!(ask(holders), still_without_rows);
    restore.send_replace(UnitRestore::Finished);
    assert_eq!(ask(holders), nothing_in_motion);
}

/// The owner makes good for a node that lost the partition's table, and for nothing else: the table
/// would not bring a reorderer's rows back.
#[test]
fn only_a_node_that_lost_the_partitions_table_gets_it_again() {
    let node = named::<ClusterNodeName>("node-2");
    let refused = |about| BranchWorkError::Refused {
        node: node.clone(),
        failure: RemoteOperationFailure::not_ready(about),
    };
    let lost_table = refused(subject_failure(&subject()));
    assert_eq!(lost_table.follower_without_table(&subject()), Some(&node));
    let lacks_rows = refused(RemoteOperationSubject::entity(
        &subject().domain,
        ModelKind::Reorderer,
        named::<ModelName>("ordered"),
    ));
    assert_eq!(lacks_rows.follower_without_table(&subject()), None);
}

/// A node that runs no graph is alive, and would hold up every branch's end if the owner waited for
/// its word. It has nothing of any branch, unless a reorderer there is to bring back its rows.
#[test]
fn a_node_that_runs_no_graph_is_done_with_every_branch_unless_it_held_rows() {
    let node = named::<ClusterNodeName>("node-3");
    let told = |row_holders: Vec<NodeUnitRef>| {
        let asked = NodeRun {
            node: node.clone(),
            incarnation: ClusterNodeIncarnation::new(1),
            follows: true,
            row_holders,
        };
        let runs_no_graph = BranchOwnershipResponse {
            result: Err(BranchExchangeRefusal::RunsNoGraph),
        };
        asked.work_told(2, runs_no_graph)
    };

    let work = told(Vec::new()).expect("the owner goes on without the node");
    assert_eq!(work, [FINISHED; 2]);

    let keeps_rows = told(vec![reorderer("ordered", Unit::SINGLE)])
        .expect_err("nobody can tell what the reorderer comes back with");
    let keeps_rows = keeps_rows.current_context();
    assert!(matches!(keeps_rows, BranchWorkError::WithoutGraphs { .. }));
    assert_eq!(
        keeps_rows.follower_without_table(&subject()),
        None,
        "the table would not bring the rows back"
    );
}
