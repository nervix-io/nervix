//! What a page of a deletion of keys comes to when the task of one of its branches ends beside it,
//! or has ended before, and what it waits for before it asks a branch for anything.
//!
//! Layer: test harness.
//!
//! - **Owns.** The order of one page's requests to a unit whose supervisor and branch tasks the test
//!   plays, what the page says of a branch that ended before it took the change, which branches
//!   without a task a unit still has, the page's waits for the table that lists the branches, and
//!   its wait for an operation that holds its unit.
//! - **Depends on.** The deletion of keys, the lookup of a unit's branches, a partition's table, the
//!   keys a branch published, the unit's work counts and the holds of a node.
//! - **Must not know.** How a running supervisor or branch task serves these requests.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{pin::pin, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_branches::{KeyHold, StateOrigin};
use nervix_interconnect::{
    BranchDecisionKind, BranchExchangeRefusal, BranchOwnershipAnswer, BranchOwnershipResponse,
    BranchTableEntryWire, BranchTablePageRequest, BranchTableStanding, EntityGatePurpose,
    RemoteOperationFailure, RemoteOperationSubject,
};
use nervix_models::{
    ClusterNodeName, CoordinationIdentity, DomainName, DomainNodeRef, DomainNodeUnitRef,
    EntityGateTargets, FailedBranchChange, FieldName, ModelKind, ModelName, ParseAsType, RelayName,
    SchemaField, StateChangeCounts, Timestamp, Unit,
};
use nervix_primitives::{
    sync::{
        DropGuard, StdArc,
        atomic::{AtomicBool, Ordering},
        blocking, watch,
    },
    task::{consume_budget, spawn, yield_now},
    time::{Instant, timeout},
};

use super::*;
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::{
        BranchKeyOrder, BranchTemplate, DeduplicatorKey, DomainRoutingSnapshot, EntityGateLease,
        EntityGateOperationError, ProcessorParts, RelayBoundaryFanout, ReorderKeyPart,
        ReplicatedDeduplicatorState, Runtime, RuntimeStateKind, UnitRestore,
        branch_listing::ListConfirmation,
        entity_gate::OwnershipHandoffFreezeWatch,
        parametrizer_partition::{TestBranchPartition, test_table_view},
        processor_branch_task::ProcessorBranchTask,
        processor_unit_steps::deduplicator_branch_removal_tests::{deduplicator, unique_users},
        state_change::{
            ChangeTurn, StateOwner,
            lookup::{StateKeeper as _, UnitBranches},
            moves::RangeVisits,
            page::{KeyRange, NextPage, UnitTables},
        },
        test_fixtures::{
            attach_loopback_cluster_over, domain, install_test_domain_execution, named,
            nonzero_capacity, publish_state_identity, string_branch_key,
            tenant_parametrizer_schedule,
        },
    },
};

/// The longest a test waits for a step that has to come.
const WAIT: Duration = Duration::from_secs(30);
/// How often a test looks whether a page that has to wait began anything.
const LOOKS: usize = 16;

/// The commands a branch task the test plays receives.
type BranchCommands = mpsc::Receiver<ProcessorBranchCommand>;

/// The supervisor of a deduplicator's one unit, played by the test.
struct PlayedSupervisor {
    runtime: Runtime,
    domain: DomainName,
    template: BranchTemplate,
    parts: ProcessorParts,
    /// The partition that decides about the unit's branches.
    partition: TestBranchPartition,
    confirmation: ListConfirmation,
    /// Where the supervisor tells that it runs every branch it restored.
    restore: watch::Sender<UnitRestore>,
    reads: mpsc::Receiver<ProcessorUnitRead>,
    /// Tells the page that the supervisor's task ended, once the test drops the supervisor.
    _running: DropGuard,
}

impl PlayedSupervisor {
    /// Runs the branch of `key` in a task of its own, in place of the one it ran in before, and in
    /// the lifetime `incarnation`. The test plays that task with the commands it receives.
    fn run(&mut self, key: &BranchKey, incarnation: u64) -> BranchCommands {
        let (input, _inputs) = mpsc::channel(1);
        let (commands, received) = mpsc::channel(1);
        let task = ProcessorBranchTask {
            input,
            commands,
            delivery_lifetime: CancellationToken::new(),
            task: blocking::Mutex::new(None),
            continued_copy: None,
            claimed: None,
            wasm_generation: None,
            claimed_copy: None,
        };
        self.parts.restored(
            Some(key.clone()),
            Timestamp::from_unix_nanos(1),
            incarnation,
            ProcessorBranchSlot::Live(task),
        );
        received
    }

    /// Has the branch of `key` publish one key in its lifetime `incarnation`, as its task did
    /// before it ended.
    fn publish_a_key(&self, key: &BranchKey, incarnation: u64) {
        let placement = self
            .runtime
            .run_state_placement_for_unit(
                &self.domain,
                RuntimeStateKind::Deduplicator,
                ModelKind::Deduplicator,
                deduplicator(),
                Unit::SINGLE,
                Some(key.clone()),
            )
            .assured("the fixture publishes the deduplicator's state identity");
        let state = self
            .runtime
            .replicated_deduplicator_state(placement)
            .assured("a runtime without a store opens an empty state");
        let mut keys = ReplicatedDeduplicatorState::keyspace(&state, incarnation);
        let user = DeduplicatorKey::new(vec![ReorderKeyPart::Int64(7)]);
        assert!(keys.reserve_new_key(
            user,
            Timestamp::from_unix_nanos(1),
            Duration::from_secs(600)
        ));
        keys.publish();
    }

    /// The unit's branches between two of its events.
    fn branches(&self) -> UnitBranches<'_> {
        UnitBranches {
            runtime: &self.runtime,
            domain: &self.domain,
            template: &self.template,
            parts: &self.parts,
            restoring: false,
            building: None,
            confirmation: &self.confirmation,
            moves: None,
        }
    }

    /// Answers the page's next look for its branches.
    async fn answer_lookup(&mut self) {
        let Some(ProcessorUnitRead::LocateBranches(lookup)) = self.reads.recv().await else {
            panic!("the page asks the unit where its branches run");
        };
        assert!(
            lookup.advance(&mut self.branches()).is_none(),
            "nothing keeps the unit from answering at once"
        );
    }
}

/// The one unit of a deduplicator, as a statement reaches it.
struct PlayedUnit {
    unit: StateChangeUnit,
    reads: mpsc::Sender<ProcessorUnitRead>,
    supervisor: PlayedSupervisor,
}

impl PlayedUnit {
    /// A unit whose partition holds the branches of `keys`, each in its first lifetime.
    fn new(keys: &[BranchKey]) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        publish_state_identity(&runtime, &domain, ModelKind::Deduplicator, deduplicator());
        install_test_domain_execution(
            &runtime,
            &domain,
            tenant_parametrizer_schedule(),
            DomainRoutingSnapshot::default(),
        );
        let partition = runtime.install_test_branch_partition(
            &domain,
            &named("test_branch"),
            Unit::SINGLE,
            named("node-1"),
            keys.iter().map(|key| (key.clone(), 1)),
        );
        let mut template = unique_users();
        template.parametrizer = Some(named("test_branch"));
        let unit =
            DomainNodeUnitRef::new(template.owner.node.in_domain(&domain), template.owner.unit);
        let (reads, supervised) = mpsc::channel(1);
        let freeze = OwnershipHandoffFreezeWatch::for_unit(&runtime, unit.clone());
        let counters = runtime.unit_quiesce_counters(&domain, template.owner.clone());
        let turn = ChangeTurn::default();
        let running = turn.held_by_task();
        let (restore, _) = watch::channel(UnitRestore::Finished);
        Self {
            unit: StateChangeUnit {
                runtime: runtime.clone(),
                unit,
                parametrizer: template.parametrizer.clone(),
                transition: None,
                order: Some(BranchKeyOrder::of(&[SchemaField {
                    name: FieldName::parse("tenant").assured("valid field name"),
                    ty: ParseAsType::String,
                    optional: false,
                    sensitive: false,
                }])),
                owner: StateOwner::Deduplicator {
                    reads: reads.clone(),
                    restore: restore.subscribe(),
                    key: Vec::new(),
                },
                freeze,
                counters,
                turn,
            },
            reads,
            supervisor: PlayedSupervisor {
                // The unit follows the partition installed above, which decides about its branches.
                parts: ProcessorParts::new(&runtime, &domain, &template),
                runtime,
                domain,
                template,
                partition,
                confirmation: ListConfirmation::without_restored_branches(),
                restore,
                reads: supervised,
                _running: running,
            },
        }
    }
}

/// The two branches of a page, in the order the page has them.
fn two_branches() -> [BranchKey; 2] {
    ["acme", "beta"]
        .map(|tenant| string_branch_key("tenant", tenant).assured("a tenant forms a branch key"))
}

/// The page of a partition whose table lists `keys`.
async fn page_of(keys: &[BranchKey]) -> ChangePage {
    let listed = keys.iter().map(|key| (key.clone(), 1));
    let tables = UnitTables {
        tables: vec![StdArc::new(test_table_view(named("node-1"), 1, listed))],
        moving: None,
    };
    let range = KeyRange {
        after: None,
        through: None,
    };
    ChangePage::of_tables(&tables, &range, None).await
}

/// What a page counts that forgot the one key of one of its two branches.
const ONE_KEY_OF_TWO_BRANCHES: StateChangeCounts = StateChangeCounts {
    branches_examined: 2,
    branches_changed: 1,
    rows_changed: 1,
    rows_in_flight: 0,
};

/// The branch of `key`, named because its task ended before the change was done.
fn interrupted(key: &BranchKey) -> FailedBranchChange {
    FailedBranchChange {
        unit: Unit::SINGLE,
        branch: Some(key.fingerprint()),
        failure: StateChangeFailure::Interrupted,
    }
}

/// Takes the deletion the page asks of a branch, and forgets the one key the branch remembers.
async fn forget_one_key(commands: &mut BranchCommands) {
    let Some(ProcessorBranchCommand::ChangeState(change)) = commands.recv().await else {
        panic!("the page asks the branch to change its state");
    };
    let BranchStateChange::ForgetKeys { work, ticket, .. } = *change else {
        panic!("a deletion without a condition asks for no keys first");
    };
    ticket
        .begin()
        .assured("nobody calls the statement off")
        .finish(1);
    drop(work);
}

/// While one branch of a page forgets its key, the partition removes the other one before that one
/// took the change, and a new record of its key begins it again. The keys went with the removed
/// branch, so the page is done. Were the branch changed after all, that would be another step of
/// the unit. Here a planned move already waits for the unit's work, so the step would come at the
/// unit's next owner, and there the changed branch would lose what it has remembered since.
#[nervix_primitives::test]
async fn a_branch_that_began_again_beside_the_change_is_not_changed_after_it() {
    let keys = two_branches();
    let PlayedUnit {
        unit,
        reads,
        mut supervisor,
    } = PlayedUnit::new(&keys);
    let [first, second] = &keys;
    let mut changed = supervisor.run(first, 1);
    let removed = supervisor.run(second, 1);
    let mut page = page_of(&keys).await;
    let stop = CancellationToken::new();
    let change = KeysChange {
        unit: &unit,
        visited: VisitedKeys::Placed(Arc::new(RangeVisits::default())),
        reads: &reads,
        key: &[],
        condition: None,
        stop: &stop,
    };
    let beside = async {
        supervisor.answer_lookup().await;
        forget_one_key(&mut changed).await;
        let move_waits = unit.counters.admitted_count().observe();
        drop(removed);
        // The partition removes the branch, whose part the unit ends, and a new record of its key
        // begins it again in a lifetime of its own, which the unit follows.
        drop(supervisor.parts.remove(&Some(second.clone())));
        supervisor.partition.publish(
            2,
            [
                (second.clone(), 1, BranchDecisionKind::Remove),
                (second.clone(), 2, BranchDecisionKind::Create),
            ],
        );
        let began_again = supervisor.run(second, 2);
        supervisor.answer_lookup().await;
        (move_waits, began_again)
    };

    let both = futures_util::future::join(change.change(&mut page), beside);
    let (ended, (_move_waits, mut began_again)) = timeout(WAIT, both)
        .await
        .expect("the page needs no step the planned move would hold up");

    assert_eq!(ended, Ok(()));
    assert!(
        began_again.try_recv().is_err(),
        "nothing is asked of the branch that began again"
    );
    let page = page.finish(Unit::SINGLE, &RangeVisits::default(), None);
    assert_eq!(page.next, NextPage::Finished);
    assert!(page.failed.is_empty(), "{page:?}");
    assert_eq!(page.counts, ONE_KEY_OF_TWO_BRANCHES);
}

/// What there is of a branch whose task ended by itself, once the page asks for the branch again.
#[derive(Debug, Clone, Copy)]
enum TaskEnded {
    /// The place the task ran in. The branch's next record clears it.
    LeavingItsPlace,
    /// The keys the task published, and no task.
    LeavingItsKeys,
    /// The task that the branch's next records began, which goes on with those keys.
    BeforeTheNextTask,
    /// Nothing: the whole unit ended too.
    WithItsUnit,
}

/// The task of a branch ends by itself before it took the change. The branch goes on with the keys
/// it had once its next task begins, so it is named for it, whatever its unit has of it by then. The
/// same holds when the whole unit ends before it could say what became of the branch: the unit's
/// next task goes on behind the page, and deletes nothing again from the branch that did take the
/// change.
#[nervix_primitives::test]
async fn a_branch_whose_task_ended_is_named_and_the_page_is_done_with_it() {
    for ends in [
        TaskEnded::LeavingItsPlace,
        TaskEnded::LeavingItsKeys,
        TaskEnded::BeforeTheNextTask,
        TaskEnded::WithItsUnit,
    ] {
        let keys = two_branches();
        let PlayedUnit {
            unit,
            reads,
            mut supervisor,
        } = PlayedUnit::new(&keys);
        let [first, second] = &keys;
        supervisor.publish_a_key(first, 1);
        let ended_branch = supervisor.run(first, 1);
        let mut changed = supervisor.run(second, 1);
        let mut page = page_of(&keys).await;
        let stop = CancellationToken::new();
        let change = KeysChange {
            unit: &unit,
            visited: VisitedKeys::Placed(Arc::new(RangeVisits::default())),
            reads: &reads,
            key: &[],
            condition: None,
            stop: &stop,
        };
        let mut next_task = None;
        let beside = async {
            supervisor.answer_lookup().await;
            forget_one_key(&mut changed).await;
            drop(ended_branch);
            match ends {
                TaskEnded::LeavingItsPlace => {}
                TaskEnded::LeavingItsKeys => {
                    drop(supervisor.parts.remove(&Some(first.clone())));
                }
                TaskEnded::BeforeTheNextTask => next_task = Some(supervisor.run(first, 1)),
                TaskEnded::WithItsUnit => {
                    drop(supervisor);
                    return None;
                }
            }
            supervisor.answer_lookup().await;
            Some(supervisor)
        };

        let both = futures_util::future::join(change.change(&mut page), beside);
        let (ended, _supervisor) = timeout(WAIT, both)
            .await
            .expect("the page ends with its unit or with its unit's answer");

        if let Some(mut next_task) = next_task {
            assert!(
                next_task.try_recv().is_err(),
                "nothing is asked of the branch's next task"
            );
        }
        let (cut, next) = if let TaskEnded::WithItsUnit = ends {
            let order = BranchKeyOrder::of(&[SchemaField {
                name: FieldName::parse("tenant").assured("valid field name"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }]);
            let after = Some(order.position(second).assured("test key matches order"));
            (Some(PageCut::UnitEnded), NextPage::UnitEnded { after })
        } else {
            (None, NextPage::Finished)
        };
        assert_eq!(ended.err(), cut, "{ends:?}");
        let page = page.finish(Unit::SINGLE, &RangeVisits::default(), cut);
        assert_eq!(page.next, next, "{ends:?}");
        assert_eq!(page.failed.shown(), [interrupted(first)], "{ends:?}");
        assert_eq!(page.counts, ONE_KEY_OF_TWO_BRANCHES, "{ends:?}");
    }
}

/// The task of a branch had ended by itself before the statement came to the branch, and no record
/// has begun its next one. Its keys are there still, so the page names it, and changes the rest.
#[nervix_primitives::test]
async fn a_branch_without_a_task_is_named_when_its_keys_are_there() {
    let keys = two_branches();
    let PlayedUnit {
        unit,
        reads,
        mut supervisor,
    } = PlayedUnit::new(&keys);
    let [first, second] = &keys;
    supervisor.publish_a_key(first, 1);
    let mut changed = supervisor.run(second, 1);
    let mut page = page_of(&keys).await;
    let stop = CancellationToken::new();
    let change = KeysChange {
        unit: &unit,
        visited: VisitedKeys::Placed(Arc::new(RangeVisits::default())),
        reads: &reads,
        key: &[],
        condition: None,
        stop: &stop,
    };
    let beside = async {
        supervisor.answer_lookup().await;
        forget_one_key(&mut changed).await;
    };

    let both = futures_util::future::join(change.change(&mut page), beside);
    let (ended, ()) = timeout(WAIT, both)
        .await
        .expect("the page waits for no task of the branch");

    assert_eq!(ended, Ok(()));
    let page = page.finish(Unit::SINGLE, &RangeVisits::default(), None);
    assert_eq!(page.next, NextPage::Finished);
    assert_eq!(page.failed.shown(), [interrupted(first)]);
    assert_eq!(page.counts, ONE_KEY_OF_TWO_BRANCHES);
}

/// Of a branch without a task its unit has the keys that the branch's next task would go on with:
/// the ones published in the lifetime its partition's table names now. Keys of a lifetime that the
/// partition ended are nobody's, and a branch that published none has nothing to forget. While this
/// node has no table of the partition's owner, it cannot tell, so it takes the keys for the
/// branch's.
#[nervix_primitives::test]
async fn a_unit_has_a_branch_without_a_task_for_as_long_as_its_next_one_goes_on_with_its_keys() {
    let keys = two_branches();
    let PlayedUnit { supervisor, .. } = PlayedUnit::new(&keys);
    let [first, second] = &keys;
    let has = |key: &BranchKey| match supervisor.branches().hold(&Some(key.clone())) {
        KeyHold::Held {
            state: UnitBranch::Unattended,
            origin: StateOrigin::Unknown,
            ..
        } => true,
        KeyHold::NotHeld => false,
        _ => panic!("no task runs a branch of this unit, and none is on its way"),
    };

    assert!(!has(first), "the branch published nothing");
    supervisor.publish_a_key(first, 1);
    assert!(has(first));
    assert!(!has(second), "each branch has its own keys");

    supervisor
        .partition
        .replace(2, [(first.clone(), 2), (second.clone(), 1)]);
    assert!(
        !has(first),
        "the key's present lifetime begins without them"
    );

    supervisor.partition.replace(3, [(second.clone(), 1)]);
    assert!(!has(first), "the partition removed the branch");

    supervisor
        .runtime
        .install_test_branch_partition_without_table(
            &supervisor.domain,
            &named("test_branch"),
            Unit::SINGLE,
            named("node-1"),
        );
    assert!(has(first), "nothing says that the keys are nobody's");
}

/// The owner of a partition tells the nodes that follow it of its next change only. So a node that
/// returned has no table of a partition that another node decides about, and a page that waited to
/// be told would wait for as long as no record comes. It asks the owner, and asks again when the
/// owner cannot answer yet.
#[nervix_primitives::test]
async fn a_page_asks_the_partitions_owner_for_the_table_its_node_has_not_got() {
    let keys = two_branches();
    let PlayedUnit {
        unit, supervisor, ..
    } = PlayedUnit::new(&keys);
    let runtime = supervisor.runtime.clone();
    let partition = named("test_branch");
    let this_node: ClusterNodeName = named("node-1");
    let deciding: ClusterNodeName = named("node-2");
    runtime.install_test_branch_partition_without_table(
        &supervisor.domain,
        &partition,
        Unit::SINGLE,
        deciding.clone(),
    );

    let authority = TestCertificateAuthority::generate();
    let owner = authority.interconnect("test", &deciding).await;
    let entries = keys
        .iter()
        .map(|key| BranchTableEntryWire {
            key: BranchKey::to_remote_key(&Some(key.clone())),
            incarnation: 1,
            standing: BranchTableStanding::Living,
            wasm: nervix_models::BranchWasmStates::none(),
        })
        .collect::<Vec<_>>();
    let took_over = AtomicBool::new(false);
    owner
        .register_handler::<BranchTablePageRequest, _, _>(move |_context, asked| {
            let result = if took_over.swap(true, Ordering::Relaxed) {
                Ok(BranchOwnershipAnswer::Table {
                    version: 7,
                    total: 2,
                    entries: entries.clone(),
                })
            } else {
                Err(BranchExchangeRefusal::Operation(
                    RemoteOperationFailure::not_ready(RemoteOperationSubject::entity(
                        &asked.subject.domain,
                        ModelKind::Parametrizer,
                        ModelName::from(&asked.subject.parametrizer),
                    )),
                ))
            };
            async move { BranchOwnershipResponse { result } }
        })
        .expect("the owner registers its handler once");
    let local = authority.interconnect("test", &this_node).await;
    local.register_outbound_target(deciding, owner.local_addr().into());
    attach_loopback_cluster_over(&runtime, &this_node, local).await;

    let stop = CancellationToken::new();
    let table = timeout(WAIT, unit.partition_table(&partition, Unit::SINGLE, &stop))
        .await
        .expect("the owner is asked, for it sends nothing by itself")
        .expect("nothing cuts the page")
        .expect("the node has its part of the partition");

    assert_eq!(table.version, 7);
    for key in &keys {
        assert_eq!(table.entry(key).map(|entry| entry.incarnation), Some(1));
    }
}

/// The table of a node that was out of reach lacks a branch that began meanwhile. A unit that
/// restores this branch there knows that it has it only once it is restored, and has the owner asked
/// about the table then. A page that went by the table before the owner answered would leave the
/// branch's keys in place and say that it was done.
#[nervix_primitives::test]
async fn a_page_leaves_out_no_restored_branch_that_its_nodes_table_lacks() {
    let [known, missed] = two_branches();
    let PlayedUnit {
        unit, supervisor, ..
    } = PlayedUnit::new(std::slice::from_ref(&known));
    supervisor.restore.send_replace(UnitRestore::Pending);
    let partition = named("test_branch");
    let stop = CancellationToken::new();
    let mut tables = pin!(unit.tables(&partition, &stop));
    assert!(
        futures_util::poll!(tables.as_mut()).is_pending(),
        "the unit has yet to restore its branches"
    );

    let asked = supervisor.runtime.followed_partition_tables(
        &supervisor.domain,
        &partition,
        Unit::SINGLE,
        None,
    );
    assert!(!asked.own.is_empty(), "another node decides the partition");
    supervisor.restore.send_replace(UnitRestore::Finished);
    assert!(
        futures_util::poll!(tables.as_mut()).is_pending(),
        "the owner has yet to confirm the table, which lacks a branch"
    );

    let present = [(known.clone(), 1), (missed.clone(), 1)];
    supervisor.partition.replace(2, present);
    let tables = timeout(WAIT, tables)
        .await
        .expect("the owner's present table is there")
        .expect("nothing cuts the page");
    let [table] = tables.tables.as_slice() else {
        panic!("one partition lists every branch while its count does not change");
    };
    for key in [&known, &missed] {
        assert!(table.entry(key).is_some());
    }
}

/// How the operation that holds the page's unit ends.
#[derive(Debug, Clone, Copy)]
enum HoldEnds {
    /// Its coordinator is done with it and releases it.
    WithItsRelease,
    /// A relay it closed handed no batch on by its deadline, so it never held the unit.
    BeforeItHeld,
}

/// A commit holds the graph nodes it changes and replaces their tasks once they were drained. A
/// step that begins in between ends with those tasks, half done. So the page asks no branch for
/// anything while the hold stands, and goes on by itself once it ended, however it ended.
#[nervix_primitives::test]
async fn a_page_begins_no_step_while_an_operation_holds_its_unit() {
    for ends in [HoldEnds::WithItsRelease, HoldEnds::BeforeItHeld] {
        let keys = two_branches();
        let PlayedUnit {
            unit,
            reads,
            mut supervisor,
        } = PlayedUnit::new(&keys);
        let mut branches = [&keys[0], &keys[1]].map(|key| supervisor.run(key, 1));
        let runtime = supervisor.runtime.clone();
        let domain = supervisor.domain.clone();

        let relay: RelayName = named("transactions");
        let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(1));
        let gate = fanout.dispatch_gate();
        runtime.inner.relay_boundary_fanouts.insert(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
            fanout,
        );
        let (handing_on, engaging_for) = match ends {
            HoldEnds::WithItsRelease => (None, Duration::from_secs(3_600)),
            HoldEnds::BeforeItHeld => (
                Some(gate.acquire_dispatch().await),
                Duration::from_millis(200),
            ),
        };
        let coordination = CoordinationIdentity::new(named("node-2"), 1, 1);
        let engaging = spawn({
            let runtime = runtime.clone();
            let domain = domain.clone();
            let coordination = coordination.clone();
            let targets = EntityGateTargets::Entities(vec![unit.unit.entity.node.clone()]);
            async move {
                runtime
                    .engage_entity_gate_operation(
                        &coordination,
                        &domain,
                        &[relay],
                        &targets,
                        EntityGatePurpose::ModelAlteration,
                        EntityGateLease {
                            deadline: Instant::now() + engaging_for,
                            reason: "a change of the deduplicator",
                        },
                    )
                    .await
            }
        });
        while !gate.is_closed() {
            consume_budget().await;
            yield_now().await;
        }

        let mut page = page_of(&keys).await;
        let stop = CancellationToken::new();
        let change = KeysChange {
            unit: &unit,
            visited: VisitedKeys::Placed(Arc::new(RangeVisits::default())),
            reads: &reads,
            key: &[],
            condition: None,
            stop: &stop,
        };
        let beside = async {
            supervisor.answer_lookup().await;
            let engaged = engaging.await.expect("the engagement does not panic");
            match ends {
                HoldEnds::WithItsRelease => {
                    engaged.assured("a relay without a batch comes to rest at once");
                    for _ in 0..LOOKS {
                        yield_now().await;
                        assert_eq!(
                            unit.counters.admitted_work(),
                            0,
                            "the page adds nothing to the work the commit found done"
                        );
                        for commands in &mut branches {
                            assert!(commands.try_recv().is_err(), "a branch was asked");
                        }
                    }
                    runtime
                        .release_entity_gate_operation(&coordination, &domain)
                        .await
                        .assured("the coordinator releases its own hold");
                }
                HoldEnds::BeforeItHeld => {
                    let Err(failure) = engaged else {
                        panic!("the relay never came to rest");
                    };
                    assert!(matches!(
                        failure.current_context(),
                        EntityGateOperationError::RelayFenceDeadline { .. }
                    ));
                }
            }
            for commands in &mut branches {
                forget_one_key(commands).await;
            }
        };

        let both = futures_util::future::join(change.change(&mut page), beside);
        let (ended, ()) = timeout(WAIT, both)
            .await
            .expect("the page goes on once the operation ended");
        drop(handing_on);

        assert_eq!(ended, Ok(()), "{ends:?}");
        let page = page.finish(Unit::SINGLE, &RangeVisits::default(), None);
        assert_eq!(page.next, NextPage::Finished, "{ends:?}");
        assert!(page.failed.is_empty(), "{page:?}");
        assert_eq!(page.counts.rows_changed, 2, "{ends:?}");
    }
}
