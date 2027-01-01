//! Layer: test harness.
//!
//! - **Owns.** Which targets a statement may name, what refuses the others, which units a condition
//!   can select rows in, and which commits change a statement's target.
//! - **Depends on.** The committed schedules of a single-node test service.
//! - **Must not know.** How a unit's rows are changed or how a statement is answered.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::path::PathBuf;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    Assignment, AssignmentTarget, AssignmentTargetScope, ChangeState, DomainName, Literal,
    ModelName, ParametrizerName, PartitionEpochNumber, PartitionTransition, ReordererName,
    StateAssignments, StateInspectedProcessor, StateRowChange, Timestamp,
};
use nervix_primitives::sync::Arc;
use nervix_recovery::Discarded as _;
use nervix_roto::UdfExecutor;
use nervix_vm::VmSettings;
use nonzero_ext::nonzero;

use super::*;
use crate::{
    application::{
        session_service::SessionServiceImpl,
        state_change::columns::{TableColumns, UnitChangeError},
        subscription::SessionSubscriptions,
        test_fixtures::{TestService, build_test_service, named, test_command_request},
    },
    registry::Registry,
};

/// A deduplicator divided into four partitions, a materialized relay in the same partitions, and a
/// reorderer that runs unparametrized, in the stopped `default` domain.
const GRAPH: [&str; 13] = [
    "CREATE SCHEMA tenant_key ( tenant STRING );",
    "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT \
     LRU;",
    "CREATE SCHEMA payment ( tenant STRING, txn_id I64, paid_at DATETIME );",
    "CREATE SCHEMA payment_key ( txn_id I64 );",
    "CREATE RELAY incoming SCHEMA payment PARAMETRIZED BY by_tenant;",
    "CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY by_tenant;",
    "CREATE RELAY profiles SCHEMA payment PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST \
     BY TIMESTAMP;",
    "CREATE RELAY unordered SCHEMA payment UNPARAMETRIZED;",
    "CREATE RELAY ordered SCHEMA payment UNPARAMETRIZED;",
    "CREATE DEDUPLICATOR seen_txns FROM incoming DEDUPLICATE ON SCHEMA payment_key INHERIT txn_id \
     MAX TIME 10m PARAMETRIZED BY by_tenant TO unique_payments INHERIT ALL FLUSH IMMEDIATE;",
    "CREATE JUNCTION keep_profile FROM unique_payments PARAMETRIZED BY by_tenant TO profiles \
     INHERIT ALL FLUSH IMMEDIATE;",
    "CREATE SCHEMA payment_order ( paid_at DATETIME );",
    "CREATE REORDERER in_order FROM unordered BY SCHEMA payment_order INHERIT paid_at MAX TIME \
     10s UNPARAMETRIZED TO ordered INHERIT ALL FLUSH IMMEDIATE;",
];

/// The test service whose `default` domain holds `GRAPH`.
pub(in crate::application::state_change) struct Shop {
    pub(in crate::application::state_change) service: SessionServiceImpl,
    registry: Arc<Registry>,
    path: PathBuf,
    session: SessionSubscriptions,
}

impl Shop {
    pub(in crate::application::state_change) async fn open() -> Self {
        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let mut shop = Self {
            service,
            registry,
            path,
            session: SessionSubscriptions::new(),
        };
        for command in GRAPH {
            shop.run(command).await;
        }
        shop
    }

    async fn run(&mut self, command: &str) {
        let request = test_command_request(command, "default");
        let result = self.service.test_command(request, &mut self.session).await;
        assert!(result.succeeded(), "{command}: {}", result.message);
    }

    async fn schedule(&self) -> ClusterSchedule {
        self.service.inner.consensus.current_schedule().await
    }

    /// The change `statement` makes, planned against the newest committed schedule.
    pub(in crate::application::state_change) async fn planned(
        &self,
        statement: ChangeState,
    ) -> StateTableChange {
        let state = self.service.inner.consensus.current_runtime_state().await;
        let target = target_of(domain_of(&state.schedule), &statement);
        StateTableChange {
            domain: named("default"),
            target: statement.target,
            table: target.table,
            row_change: statement.change,
            condition: statement.where_clause,
            revision: state.revision,
            definition: target.identity.definition,
            partition_epoch: target.identity.partition_epoch,
        }
    }

    pub(in crate::application::state_change) async fn close(mut self) {
        self.session.stop_all().await;
        drop(self.service);
        drop(self.registry);
        std::fs::remove_dir_all(self.path)
            .discarded("the throwaway test database may already be gone");
    }
}

fn domain_of(schedule: &ClusterSchedule) -> &ScheduledDomain {
    schedule
        .domain(&named::<DomainName>("default"))
        .assured("the fixture's domain holds graph nodes")
}

pub(in crate::application::state_change) fn keys_of_seen_txns() -> ChangeState {
    ChangeState {
        target: StateTableTarget::Processor(StateInspectedProcessor::Deduplicator(named(
            "seen_txns",
        ))),
        table: named("keys"),
        change: StateRowChange::Delete,
        where_clause: None,
        cancel_after: None,
    }
}

fn record_of(relay: &str) -> ChangeState {
    ChangeState {
        target: StateTableTarget::MaterializedRelay(named(relay)),
        table: named("record"),
        change: StateRowChange::Delete,
        where_clause: None,
        cancel_after: None,
    }
}

/// The change that sets `txn_id` to one in every selected row.
fn set_txn_id() -> StateRowChange {
    let one = Assignment {
        target: AssignmentTarget {
            scope: AssignmentTargetScope::Bare,
            field: named("txn_id"),
        },
        value: Expression::Literal(Literal::I64(1)),
    };
    StateRowChange::Update(Box::new(StateAssignments::new(one, Vec::new())))
}

/// What `statement` names in `domain`, which declares it.
fn target_of(domain: &ScheduledDomain, statement: &ChangeState) -> StateChangeTarget {
    StateChangeTarget::named(
        domain,
        &statement.target,
        &statement.table,
        statement.change.operation(),
    )
    .assured("the fixture declares the target")
}

fn refusal(schedule: &ClusterSchedule, statement: &ChangeState) -> String {
    let refused = StateChangeTarget::named(
        domain_of(schedule),
        &statement.target,
        &statement.table,
        statement.change.operation(),
    )
    .expect_err("the statement must be refused");
    format!("{refused:#}")
}

#[nervix_primitives::test]
async fn a_statement_resolves_the_rows_and_the_branch_key_of_what_it_names() {
    let shop = Shop::open().await;
    let schedule = shop.schedule().await;
    let domain = domain_of(&schedule);

    let keys = target_of(domain, &keys_of_seen_txns());
    let TargetRows::DeduplicatorKeys { deduplicator, key } = &keys.rows else {
        panic!("a deduplicator's rows are its keys: {keys:?}");
    };
    assert_eq!(deduplicator.as_str(), "seen_txns");
    assert_eq!(names(key), ["txn_id"]);
    assert_eq!(names(&keys.branch_fields), ["tenant"]);
    assert_eq!(keys.parametrizer, Some(named("by_tenant")));
    assert_eq!(
        keys.identity.partition_epoch,
        Some(PartitionEpochNumber::FIRST)
    );

    let record = target_of(domain, &record_of("profiles"));
    let TargetRows::RelayRecord {
        relay,
        record: fields,
    } = &record.rows
    else {
        panic!("a materialized relay's rows are records: {record:?}");
    };
    assert_eq!(relay.as_str(), "profiles");
    assert_eq!(names(fields), ["tenant", "txn_id", "paid_at"]);
    assert_ne!(record.identity, keys.identity);

    let update = ChangeState {
        change: set_txn_id(),
        ..record_of("profiles")
    };
    assert_eq!(target_of(domain, &update), record);

    shop.close().await;
}

fn names(fields: &[SchemaField]) -> Vec<&str> {
    fields.iter().map(|field| field.name.as_str()).collect()
}

#[nervix_primitives::test]
async fn a_statement_that_names_no_changeable_table_is_refused_with_what_would_be() {
    let shop = Shop::open().await;
    let schedule = shop.schedule().await;

    let unknown = ChangeState {
        target: StateTableTarget::Processor(StateInspectedProcessor::Deduplicator(named(
            "elsewhere",
        ))),
        ..keys_of_seen_txns()
    };
    assert_eq!(
        refusal(&schedule, &unknown),
        "deduplicator 'elsewhere' does not exist in this domain"
    );
    assert_eq!(
        refusal(&schedule, &record_of("incoming")),
        "relay 'incoming' keeps no materialized state"
    );
    let unknown_table = ChangeState {
        table: named("rows"),
        ..keys_of_seen_txns()
    };
    assert_eq!(
        refusal(&schedule, &unknown_table),
        "unknown state table 'rows'; offered tables: keys"
    );
    let rewritten_keys = ChangeState {
        change: set_txn_id(),
        ..keys_of_seen_txns()
    };
    assert_eq!(
        refusal(&schedule, &rewritten_keys),
        "table 'keys' of deduplicator 'seen_txns' does not accept UPDATE; tables of this \
         deduplicator that accept a change: keys (DELETE); tables that accept UPDATE: inferencer \
         state, relay record"
    );
    let waiting = ChangeState {
        target: StateTableTarget::Processor(StateInspectedProcessor::Reorderer(named::<
            ReordererName,
        >(
            "in_order"
        ))),
        table: named("pending"),
        ..keys_of_seen_txns()
    };
    assert_eq!(
        refusal(&schedule, &waiting),
        "table 'pending' of reorderer 'in_order' does not accept DELETE, because its rows are \
         messages that wait to be sent; no table of this reorderer accepts a change; tables that \
         accept DELETE: inferencer state, relay record, deduplicator keys"
    );

    shop.close().await;
}

/// Every table of every kind is either changed or refused, and a refusal always says what the
/// statement could have named instead.
#[test]
fn every_declared_table_accepts_a_change_or_says_which_tables_do() {
    let record = (ModelKind::Relay, StateTable::Record);
    let keys = (
        ModelKind::Deduplicator,
        StateTable::Section(ProcessorStateSection::Keys),
    );
    let state = (
        ModelKind::Inferencer,
        StateTable::Section(ProcessorStateSection::State),
    );
    for operation in StateChangeOperation::iter() {
        let (accepting, named_instead) = match operation {
            StateChangeOperation::Delete => (
                vec![state, record, keys],
                "tables that accept DELETE: inferencer state, relay record, deduplicator keys",
            ),
            StateChangeOperation::Update => (
                vec![state, record],
                "tables that accept UPDATE: inferencer state, relay record",
            ),
        };
        let mut accepted = Vec::new();
        for kind in ModelKind::iter() {
            for table in kind.state_tables() {
                let target = NodeRef::new(kind, named::<ModelName>("target"));
                if table.accepts(operation) {
                    accepted.push((kind, table));
                    continue;
                }
                let text = StateChangeRefusal::ChangeNotAccepted {
                    target,
                    table,
                    operation,
                }
                .to_string();
                assert!(text.ends_with(named_instead), "{text}");
            }
        }
        assert_eq!(accepted, accepting);
    }
}

/// A refusal lists a table once, with every change it accepts.
#[test]
fn a_refusal_names_every_change_a_table_of_the_same_kind_accepts() {
    let unaccepted = UnacceptedChange::of(
        &NodeRef::new(ModelKind::Relay, named::<ModelName>("profiles")),
        StateTable::Section(ProcessorStateSection::Rows),
        StateChangeOperation::Update,
    )
    .to_string();
    assert_eq!(
        unaccepted,
        "table 'rows' of relay 'profiles' does not accept UPDATE; tables of this relay that \
         accept a change: record (DELETE, UPDATE); tables that accept UPDATE: inferencer state, \
         relay record"
    );
}

/// Planning refuses an update of a deduplicator's keys, so only a request that no plan made asks a
/// unit for one. The node that runs the unit refuses it too, and never takes it for a deletion.
#[nervix_primitives::test]
async fn the_node_that_runs_a_unit_refuses_an_update_of_keys_too() {
    let shop = Shop::open().await;
    let deletion = shop.planned(keys_of_seen_txns()).await;
    let update = StateTableChange {
        row_change: set_txn_id(),
        ..deletion.clone()
    };
    let schedule = shop.schedule().await;
    let target = target_of(domain_of(&schedule), &keys_of_seen_txns());
    let compiled = |change: &StateTableChange| {
        TableColumns::of(&target).compile(
            change,
            Unit::partition(2),
            &UdfExecutor::default(),
            VmSettings::default(),
            Timestamp::from_unix_nanos(0),
        )
    };
    assert!(compiled(&deletion).is_ok());
    let Err(refusal) = compiled(&update) else {
        panic!("an update of a deduplicator's keys has no fields it could set");
    };
    assert!(matches!(
        refusal.current_context(),
        UnitChangeError::NotAccepted
    ));
    shop.close().await;
}

#[nervix_primitives::test]
async fn only_a_commit_that_redefines_the_target_changes_it() {
    let mut shop = Shop::open().await;
    let keys = shop.planned(keys_of_seen_txns()).await;
    let record = shop.planned(record_of("profiles")).await;

    async fn stands(shop: &Shop, change: &StateTableChange) -> bool {
        TargetIdentity::stands_in(&shop.schedule().await, change)
            .assured("the fixture's schedule reads")
    }

    assert!(stands(&shop, &keys).await);
    // Neither a label of the target nor another graph node is part of it.
    shop.run("SET LABELS ON DEDUPLICATOR seen_txns { 'owner' = 'payments' };")
        .await;
    shop.run("CREATE RELAY aside SCHEMA payment UNPARAMETRIZED;")
        .await;
    assert!(stands(&shop, &keys).await);
    assert!(stands(&shop, &record).await);

    shop.run("ALTER DEDUPLICATOR seen_txns SET MAX TIME 20m;")
        .await;
    assert!(!stands(&shop, &keys).await);
    assert!(stands(&shop, &record).await);

    // Another partition count begins an epoch, which every graph node of the parametrizer is in.
    let keys = shop.planned(keys_of_seen_txns()).await;
    shop.run("ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;")
        .await;
    assert!(!stands(&shop, &keys).await);
    assert!(!stands(&shop, &record).await);

    shop.close().await;
}

#[nervix_primitives::test]
async fn a_dropped_target_and_a_unit_without_a_node_read_as_such() {
    let mut shop = Shop::open().await;
    let change = shop.planned(keys_of_seen_txns()).await;
    let schedule = shop.schedule().await;
    let local = shop.service.inner.consensus.local_node_id();

    let unit = Unit::partition(2);
    assert_eq!(
        TargetUnit::read(&schedule, &change, unit).assured("the fixture's schedule reads"),
        TargetUnit::RunsOn(Some(local))
    );
    assert_eq!(
        TargetUnit::read(&schedule, &change, Unit::partition(4))
            .assured("the fixture's schedule reads"),
        TargetUnit::Retired
    );

    shop.run("DROP DEDUPLICATOR seen_txns;").await;
    assert_eq!(
        TargetUnit::read(&shop.schedule().await, &change, unit)
            .assured("the fixture's schedule reads"),
        TargetUnit::Changed
    );

    shop.close().await;
}

#[nervix_primitives::test]
async fn a_condition_selects_only_the_units_it_can_hold_in() {
    let shop = Shop::open().await;
    let schedule = shop.schedule().await;
    let domain = domain_of(&schedule);
    let target = target_of(domain, &keys_of_seen_txns());
    let every = (0..4).map(Unit::partition).collect::<Vec<_>>();

    let all = target.units(domain, None);
    assert_eq!(all.homes, every);
    assert_eq!(all.moving, None);
    assert!(all.excluded.is_empty());

    // Under four partitions the branch of tenant `gamma` lies in partition 1.
    let one = target.units(domain, Some(&condition("branch.tenant = 'gamma'")));
    assert_eq!(one.homes, [Unit::partition(1)]);
    assert_eq!(one.excluded.len(), 3);

    let none = target.units(
        domain,
        Some(&condition(
            "branch.tenant = 'gamma' AND branch.tenant = 'eta'",
        )),
    );
    assert!(none.selected().is_empty());
    assert_eq!(none.excluded, every);

    let open = target.units(domain, Some(&condition("state.txn_id = 21234")));
    assert_eq!(open.homes, every);

    shop.close().await;
}

/// While keys move between partitions, a key lies in the unit of either count, and a unit beyond
/// the current count stays until it gave its last one away.
#[nervix_primitives::test]
async fn while_keys_move_the_units_of_both_partition_counts_are_selected() {
    let partitions = |count| (0..count).map(Unit::partition).collect::<Vec<_>>();
    for (count, homes, all) in [
        (8, partitions(8), partitions(8)),
        (2, partitions(2), partitions(4)),
    ] {
        let mut shop = Shop::open().await;
        shop.run(&format!(
            "ALTER PARAMETRIZER by_tenant SET PARTITIONS {count};"
        ))
        .await;
        let schedule = shop.schedule().await;
        let domain = domain_of(&schedule);
        let target = target_of(domain, &keys_of_seen_txns());
        let current = std::num::NonZeroU16::new(count).assured("both counts are above zero");
        let moving = |holders| {
            Some(MovingKeys {
                holders,
                placed_by: Some(ResolvedParametrizerPartitions::Direct(current)),
            })
        };

        // A branch key fixed by the condition may lie in its former unit still.
        for condition in [None, Some(condition("branch.tenant = 'gamma'"))] {
            let units = target.units(domain, condition.as_ref());
            assert_eq!(units.homes, homes);
            assert_eq!(units.moving, moving(partitions(4)));
            assert!(units.excluded.is_empty());
            assert_eq!(Vec::from_iter(units.selected()), all);
        }

        let one = target.units(domain, Some(&condition("partition = 1")));
        assert_eq!(one.homes, [Unit::partition(1)]);
        assert_eq!(one.moving, moving(vec![Unit::partition(1)]));
        assert_eq!(one.excluded.len(), all.len() - 1);

        shop.close().await;
    }
}

/// Where records alone tell a key's partition, a unit of the current count that started anew holds
/// all its keys for units yet to be found, the units the last growth added included. So a statement
/// asks every unit first what it holds.
#[nervix_primitives::test]
async fn while_records_place_the_keys_every_unit_may_hold_keys_for_others() {
    let mut shop = Shop::open().await;
    shop.run("ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;")
        .await;
    let schedule = shop.schedule().await;
    let mut domain = domain_of(&schedule).clone();
    let epoch = domain
        .schedule
        .partition_epochs
        .get_mut(&named::<ParametrizerName>("by_tenant"))
        .assured("the count of the parametrizer changed");
    epoch.transition = Some(PartitionTransition {
        previous: ResolvedParametrizerPartitions::Inherited(nonzero!(4_u16)),
    });
    let target = target_of(&domain, &keys_of_seen_txns());

    let every = (0..8).map(Unit::partition).collect::<Vec<_>>();
    let units = target.units(&domain, None);
    assert_eq!(units.homes, every);
    assert_eq!(
        units.moving,
        Some(MovingKeys {
            holders: every,
            placed_by: None,
        })
    );

    shop.close().await;
}

/// The condition a statement over the deduplicator's keys has in its text.
fn condition(text: &str) -> Expression {
    let parsed = nervix_plexus::client_statement::parse_client_statement_sources(&format!(
        "DELETE DEDUPLICATOR seen_txns STATE keys WHERE {text};"
    ))
    .assured("the fixture's statement parses");
    match parsed.into_iter().next().map(|parsed| parsed.statement) {
        Some(nervix_plexus::client_statement::ClientStatement::Server(
            nervix_models::Statement::ChangeState(change),
        )) => change.where_clause.assured("the statement has a condition"),
        other => panic!("the fixture's statement deletes state rows: {other:?}"),
    }
}

#[test]
fn inferencer_state_update_checks_types_shapes_literals_sensitivity_and_volatility() {
    use nervix_models::{
        DomainSchedule, InferencerName, NodeDefinitionFingerprint, ParseAsType, SchemaField,
        StateTable,
    };

    let parse_change = |sql: &str| -> ChangeState {
        let parsed = nervix_plexus::client_statement::parse_client_statement_sources(sql)
            .assured("the fixture's statement parses");
        match parsed.into_iter().next().map(|parsed| parsed.statement) {
            Some(nervix_plexus::client_statement::ClientStatement::Server(
                nervix_models::Statement::ChangeState(change),
            )) => change,
            other => panic!("expected ChangeState: {other:?}"),
        }
    };
    let field = |name: &str, ty: ParseAsType, sensitive: bool| SchemaField {
        name: named(name),
        ty,
        optional: false,
        sensitive,
    };
    let pair = ParseAsType::Array {
        element: Box::new(ParseAsType::F32),
        len: nonzero!(2_u32),
    };
    let target = StateChangeTarget {
        node: NodeRef::new(ModelKind::Inferencer, named::<ModelName>("running")),
        table: nervix_models::ChangedStateTable::Builtin(StateTable::Section(
            ProcessorStateSection::State,
        )),
        rows: TargetRows::InferencerState {
            inferencer: named::<InferencerName>("running"),
            fields: vec![
                field("total", pair.clone(), false),
                field("secret", pair, true),
            ],
        },
        identity: TargetIdentity {
            definition: NodeDefinitionFingerprint::from_digest([1; 32]),
            partition_epoch: Some(PartitionEpochNumber::new(nonzero!(1_u64))),
        },
        parametrizer: Some(named::<ParametrizerName>("by_tenant")),
        branch_fields: vec![field("tenant", ParseAsType::String, false)],
    };
    let columns = TableColumns::of(&target);
    let schedule = DomainSchedule::new(named::<DomainName>("default"), Vec::new(), Vec::new());
    let check = |sql: &str| {
        let statement = parse_change(sql);
        columns.validate(
            &statement.change,
            statement.where_clause.as_ref(),
            &schedule,
        )
    };

    // Bare float literals and list functions work without CAST.
    assert!(check("UPDATE INFERENCER running STATE state SET total = [0.0, 0.0];").is_ok());
    assert!(
        check(
            "UPDATE INFERENCER running STATE state SET total = list_add(state.total, [1.5, 2.5]) \
             WHERE branch.tenant = 'acme';"
        )
        .is_ok()
    );
    // DELETE with a condition testing a sensitive field is allowed.
    assert!(check("DELETE INFERENCER running STATE state WHERE max(state.secret) > 1.0;").is_ok());
    // Sensitive into sensitive is allowed; sensitive into non-sensitive requires leak_sensitive.
    assert!(check("UPDATE INFERENCER running STATE state SET secret = state.secret;").is_ok());
    assert!(
        check("UPDATE INFERENCER running STATE state SET total = leak_sensitive(state.secret);")
            .is_ok()
    );
    assert!(check("UPDATE INFERENCER running STATE state SET total = state.secret;").is_err());
    // Wrong shape, wrong type, unknown field, and volatile functions in SET are refused.
    assert!(check("UPDATE INFERENCER running STATE state SET total = [1.0];").is_err());
    assert!(check("UPDATE INFERENCER running STATE state SET total = ['a', 'b'];").is_err());
    assert!(check("UPDATE INFERENCER running STATE state SET missing = [0.0, 0.0];").is_err());
    assert!(
        check(
            "UPDATE INFERENCER running STATE state SET total = [CASE WHEN now() > \
             PARSE::<DATETIME>('2026-01-01T00:00:00Z') THEN 1.0 ELSE 0.0 END, 0.0];"
        )
        .is_err()
    );
}
