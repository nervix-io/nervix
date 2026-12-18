//! A model run is judged by the graph it leaves, whatever order its statements were written in.
//!
//! Layer: test harness.
//!
//! - **Owns.** Runs written as Plexus statements, planned in every order through the production
//!   transaction planner, and the independent model of their results the property checks against.
//! - **Depends on.** The transaction planner, the Plexus statement parser and the registry test
//!   fixtures.
//! - **Must not know.** Consensus, sessions or the runtime that executes a committed plan.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::NonZeroUsize,
};

use nervix_arbitrary::{Arbitrary, Domain, Entropy};
use nervix_models::{
    AlterJunction, AlterPlacement, AlterPlacementOperation, AlterProcessorOperation,
    ClusterNodeName, CreatePlacement, CreateStatement, DropModel, Model, ModelKind, ModelName,
    PlacementPolicy, Statement,
};
use petgraph::{algo::is_cyclic_directed, graphmap::DiGraphMap};

use super::{
    tests::{scheduled_snapshot, unparametrized_junction},
    *,
};
use crate::registry::{
    RegistryError,
    test_fixtures::{example_graph_models, explicitly_unparametrized_relay, named, schema},
};

/// The relays and links every example starts from.
const LINKED_RELAYS: &str = "
    CREATE UNPACED DOMAIN default;
    CREATE SCHEMA rec ( k STRING, v I64 );
    CREATE RELAY a SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY b SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY c SCHEMA rec UNPARAMETRIZED;
    CREATE JUNCTION forward FROM a UNPARAMETRIZED TO b INHERIT ALL FLUSH IMMEDIATE;
    CREATE JUNCTION onward FROM b UNPARAMETRIZED TO c INHERIT ALL FLUSH IMMEDIATE;
    CREATE PLACEMENT pin FROM forward TO onward PREFER COLOCATION;
";

const DEDUPLICATOR_KEY_SCHEMA: &str = "CREATE SCHEMA key_fields ( k STRING );";

fn models(source: &str) -> Vec<Model> {
    example_graph_models("model run", source).1
}

fn statements(source: &str) -> Vec<Statement> {
    let parsed = nervix_plexus::client_statement::parse_client_statement_sources(source)
        .unwrap_or_else(|error| panic!("the run should parse: {error:?}"));
    let mut statements = Vec::with_capacity(parsed.len());
    for statement in parsed {
        let nervix_plexus::client_statement::ClientStatement::Server(statement) =
            statement.statement
        else {
            panic!("a model run holds server statements only");
        };
        statements.push(statement);
    }
    statements
}

/// Plans `run` against `base` as `COMMIT` does, scheduling the graph it leaves on one node.
fn plan(
    base: &[Model],
    run: &[Statement],
) -> Result<PlannedTransaction, Report<TransactionPlanningError>> {
    plan_final_run(base, run, false)
}

fn plan_final_run(
    base: &[Model],
    run: &[Statement],
    allow_incomplete: bool,
) -> Result<PlannedTransaction, Report<TransactionPlanningError>> {
    let node = ClusterNodeName::parse("node-a").assured("the node name is an identifier literal");
    let captured = scheduled_snapshot(DomainStatus::Running, base.iter().cloned());
    let domain = captured.domain.id.clone();
    Registry::plan_transaction(captured, run, 0, allow_incomplete, |graph, current, _| {
        let schedule = match graph {
            Some(graph) => Some(
                graph
                    .schedule_for_domain(
                        &domain,
                        std::slice::from_ref(&node),
                        0,
                        None,
                        &crate::registry::uniform_records(std::slice::from_ref(&node)),
                    )
                    .assured("one live node takes every unit"),
            ),
            None => current.cloned(),
        };
        Ok(TransactionScheduleDecision {
            schedule,
            ownership_moves: CanonicalImpactSet::default(),
            depends_on: ChangeDependencies::default(),
        })
    })
}

fn only_model_step(plan: &PlannedTransaction) -> (&PlannedTransactionStep, &PlannedMutations) {
    let [step] = plan.steps() else {
        panic!("one model run forms one execution step");
    };
    let PlannedTransactionStepKind::Models { plan } = &step.kind else {
        panic!("the run changes Models");
    };
    let planned = plan
        .planned
        .as_ref()
        .assured("a committed run has a complete plan");
    (step, planned)
}

/// What a plan does apart from which statement it is attributed to. Two orders of one run number
/// their statements differently, so the numbers are the one part that may differ.
fn unattributed(impact: &PlannedExecutionStepImpact) -> serde_json::Value {
    fn strip(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Object(fields) => {
                fields.remove("attribution");
                fields.values_mut().for_each(strip);
            }
            serde_json::Value::Array(items) => {
                items.iter_mut().for_each(strip);
                items.sort_by_cached_key(ToString::to_string);
            }
            _ => {}
        }
    }
    let mut value = serde_json::to_value(impact).assured("a planned impact is plain data");
    strip(&mut value);
    value
}

#[track_caller]
fn assert_same_outcome(left: &PlannedTransaction, right: &PlannedTransaction) {
    let (left_step, left) = only_model_step(left);
    let (right_step, right) = only_model_step(right);
    assert_eq!(left.domain_state.models, right.domain_state.models);
    assert_eq!(left.drops_in_batch, right.drops_in_batch);
    assert_eq!(left.quiesce.level(), right.quiesce.level());
    assert_eq!(
        unattributed(left_step.impact.planned()),
        unattributed(right_step.impact.planned())
    );
}

fn refusal(error: &Report<TransactionPlanningError>) -> &RegistryError {
    error
        .downcast_ref::<RegistryError>()
        .assured("a model run is refused by the registry")
}

/// The same statements in the order written and in the reverse order.
fn both_orders(source: &str) -> [Vec<Statement>; 2] {
    let written = statements(source);
    let mut reversed = written.clone();
    reversed.reverse();
    [written, reversed]
}

#[test]
fn reversing_a_link_is_accepted_in_either_order() {
    let base = models(LINKED_RELAYS);
    let [create_first, drop_first] = both_orders(
        "CREATE JUNCTION backward FROM b UNPARAMETRIZED TO a INHERIT ALL FLUSH IMMEDIATE;
         ALTER PLACEMENT pin SET FROM backward TO onward;
         DROP JUNCTION forward;",
    );
    let create_first = plan(&base, &create_first)
        .assured("only the graph the run leaves counts, and it has no loop");
    let drop_first =
        plan(&base, &drop_first).assured("the same graph is accepted in the other order");
    assert_same_outcome(&create_first, &drop_first);
    let (_, planned) = only_model_step(&create_first);
    assert!(planned.domain_state.models.contains(&NodeRef::new(
        ModelKind::Junction,
        named::<ModelName>("backward")
    )));
}

#[test]
fn a_dropped_entity_may_be_released_before_or_after_its_drop() {
    let base = models(LINKED_RELAYS);
    for released in [
        "DROP JUNCTION forward; ALTER PLACEMENT pin SET FROM b TO onward;",
        "DROP JUNCTION forward; DROP PLACEMENT pin;",
        "DROP RELAY a; DROP JUNCTION forward; DROP PLACEMENT pin;",
        "DROP RELAY c; ALTER JUNCTION onward ADD ROUTE TO d INHERIT ALL FLUSH IMMEDIATE;
         ALTER JUNCTION onward DROP ROUTE TO c; CREATE RELAY d SCHEMA rec UNPARAMETRIZED;",
    ] {
        let written = statements(released);
        // The last example alters one junction twice, so its own statements keep their order.
        let mut rotated = written.clone();
        rotated.rotate_left(1);
        let first = plan(&base, &written)
            .unwrap_or_else(|error| panic!("{released} should be accepted: {error:#}"));
        let second = plan(&base, &rotated)
            .unwrap_or_else(|error| panic!("{released} rotated should be accepted: {error:#}"));
        assert_same_outcome(&first, &second);
    }
}

#[test]
fn a_run_that_leaves_a_loop_is_refused_in_either_order() {
    let base = models(LINKED_RELAYS);
    for run in both_orders(
        "CREATE JUNCTION backward FROM b UNPARAMETRIZED TO a INHERIT ALL FLUSH IMMEDIATE;
         DROP PLACEMENT pin;
         DROP JUNCTION onward;",
    ) {
        let error = plan(&base, &run).expect_err("the run leaves a loop");
        let RegistryError::GraphLoop { graph_loop, .. } = refusal(&error) else {
            panic!("unexpected refusal: {error:#}");
        };
        assert_eq!(
            graph_loop.to_string(),
            "RELAY 'a' → JUNCTION 'forward' → RELAY 'b' → JUNCTION 'backward' → RELAY 'a'"
        );
        assert_eq!(
            error.current_context().operation(),
            Some(TransactionOperationNumber::from_index(0).assured("the first index fits")),
            "a refused run is reported at its first operation"
        );
    }
}

#[test]
fn a_drop_the_result_still_uses_is_refused_in_either_order_naming_every_user() {
    let base = models(&format!("{LINKED_RELAYS}{DEDUPLICATOR_KEY_SCHEMA}"));
    for (run, identifier, users) in [
        // Two users stay, one of them created by the run itself, and a dropped user is not named.
        (
            "DROP RELAY b;
             CREATE JUNCTION late FROM b UNPARAMETRIZED TO c INHERIT ALL FLUSH IMMEDIATE;
             DROP PLACEMENT pin;
             DROP JUNCTION onward;",
            "b",
            "forward, late",
        ),
        // A placement names its member without a kind.
        (
            "DROP JUNCTION forward; ALTER PLACEMENT pin SET POLICY SUGGEST SEPARATION;",
            "forward",
            "pin",
        ),
        (
            "DROP SCHEMA key_fields;
             CREATE DEDUPLICATOR keep_distinct FROM a
               DEDUPLICATE ON SCHEMA key_fields SET k = input.k MAX TIME 1m UNPARAMETRIZED
               TO c INHERIT ALL FLUSH IMMEDIATE;",
            "key_fields",
            "keep_distinct",
        ),
        // An entity the run itself created and dropped is gone as well.
        (
            "CREATE RELAY brief SCHEMA rec UNPARAMETRIZED;
             DROP RELAY brief;
             CREATE JUNCTION late FROM brief UNPARAMETRIZED TO c INHERIT ALL FLUSH IMMEDIATE;",
            "brief",
            "late",
        ),
    ] {
        let written = statements(run);
        // The brief relay is created before it is dropped in every order, so only its reader moves.
        let mut reordered = written.clone();
        if identifier == "brief" {
            reordered.rotate_right(1);
        } else {
            reordered.reverse();
        }
        for run in [written, reordered] {
            let error = plan(&base, &run).expect_err("the result still names the dropped entity");
            let RegistryError::DeleteInUse {
                identifier: dropped,
                blockers,
                ..
            } = refusal(&error)
            else {
                panic!("unexpected refusal: {error:#}");
            };
            assert_eq!((dropped.as_str(), blockers.as_str()), (identifier, users));
        }
    }
}

/// A hash map and a UDF that expressions can call, beside the linked relays.
const CALLED_ENTITIES: &str = "
    CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
    CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
    CREATE HASH MAP names KEY k FROM RESOURCE bundle VERSION 1 PATH 'names.jsonl'
      DECODE USING rec_codec;
    CREATE UDF refused WITH ROTO_0_13 ARGS (text STRING) RETURNS BOOL CODE $roto$
      fn refused(text: StringColumn) -> BoolColumn {
          let out = ColumnBuilder.bool(text.len());
          out.finish()
      }
    $roto$;
";

#[test]
fn a_dropped_entity_an_expression_calls_is_still_in_use() {
    let base = models(&format!("{LINKED_RELAYS}{CALLED_ENTITIES}"));
    for (run, identifier, user) in [
        (
            "CREATE JUNCTION named FROM a UNPARAMETRIZED
               TO c INHERIT ALL SET v = COALESCE(LOOKUP_HASH_MAP('names', input.k, 'v'), input.v) \
             FLUSH IMMEDIATE;
             DROP HASH MAP names;",
            "names",
            "named",
        ),
        // The graph node's own error arms call it, before its first route.
        (
            "CREATE JUNCTION judged FROM a UNPARAMETRIZED
               ON ANY ERROR WHERE udf::refused(input.k) DROP
               TO c INHERIT ALL FLUSH IMMEDIATE;
             DROP UDF refused;",
            "refused",
            "judged",
        ),
    ] {
        for run in both_orders(run) {
            let error = plan(&base, &run).expect_err("an expression still calls the entity");
            let RegistryError::DeleteInUse {
                identifier: dropped,
                blockers,
                ..
            } = refusal(&error)
            else {
                panic!("unexpected refusal: {error:#}");
            };
            assert_eq!((dropped.as_str(), blockers.as_str()), (identifier, user));
        }
    }
}

#[test]
fn a_placement_member_means_the_runtime_node_the_result_gives_that_name() {
    let base = models(&format!("{LINKED_RELAYS}{DEDUPLICATOR_KEY_SCHEMA}"));
    let [create_first, drop_first] = both_orders(
        "CREATE DEDUPLICATOR forward FROM a
           DEDUPLICATE ON SCHEMA key_fields SET k = input.k MAX TIME 1m UNPARAMETRIZED
           TO b INHERIT ALL FLUSH IMMEDIATE;
         DROP JUNCTION forward;",
    );
    let create_first =
        plan(&base, &create_first).assured("the placement names the deduplicator the run leaves");
    let drop_first = plan(&base, &drop_first).assured("the same graph in the other order");
    assert_same_outcome(&create_first, &drop_first);
}

/// COMMIT replays the plan admission froze against the Models it was planned from: it leaves the
/// same Models, drops and quiesce level, and a base another change altered since is refused.
#[test]
fn a_frozen_commit_plan_restores_the_run_it_was_made_from() {
    let base = models(LINKED_RELAYS);
    let run = statements(
        "CREATE JUNCTION backward FROM b UNPARAMETRIZED TO a INHERIT ALL FLUSH IMMEDIATE;
         ALTER PLACEMENT pin SET FROM backward TO onward;
         DROP JUNCTION forward;",
    );
    let planned = plan(&base, &run).assured("the run leaves no loop");
    let (step, original) = only_model_step(&planned);
    let PlannedTransactionStepKind::Models { plan: frozen } = &step.kind else {
        panic!("the run changes Models");
    };
    let commit = planned.commit_plan("tx".to_string(), &BTreeMap::new());
    let [commit_step] = commit.steps.as_slice() else {
        panic!("one model run forms one commit step");
    };
    let domain = named("default");
    let base = base.into_iter().collect::<ModelIndex>();

    let restored = Registry::restore_transaction_commit_step(
        &domain,
        base.clone(),
        frozen.expected_schedule.clone(),
        commit_step.clone(),
    )
    .assured("the base is the one the plan was made from");
    let PlannedTransactionStepKind::Models { plan: restored } = &restored.kind else {
        panic!("a model step restores as a model step");
    };
    let restored = restored
        .planned
        .as_ref()
        .assured("a restored step carries its complete plan");
    assert_eq!(restored.domain_state.models, original.domain_state.models);
    assert_eq!(restored.drops_in_batch, original.drops_in_batch);
    assert_eq!(restored.quiesce.level(), original.quiesce.level());

    let changed = models(&LINKED_RELAYS.replace(
        "TO b INHERIT ALL FLUSH IMMEDIATE",
        "TO b INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB",
    ))
    .into_iter()
    .collect::<ModelIndex>();
    let forward = NodeRef::new(ModelKind::Junction, named::<ModelName>("forward"));
    assert_ne!(changed.get(&forward), base.get(&forward));
    let error = Registry::restore_transaction_commit_step(
        &domain,
        changed,
        frozen.expected_schedule.clone(),
        commit_step.clone(),
    )
    .expect_err("another change altered the junction the plan drops");
    assert!(matches!(
        refusal(&error),
        RegistryError::ConcurrentMutation { .. }
    ));
}

#[test]
fn queue_admission_keeps_a_run_whose_result_does_not_build_yet() {
    let base = models(LINKED_RELAYS);
    let run = statements("DROP RELAY c;");
    let admitted = plan_final_run(&base, &run, true)
        .assured("a later statement of the same run may still release the relay");
    let [step] = admitted.steps() else {
        panic!("one model run forms one execution step");
    };
    let PlannedTransactionStepKind::Models { plan: models } = &step.kind else {
        panic!("the run changes Models");
    };
    assert!(models.planned.is_none());
    let ImpactReportCompleteness::Incomplete { diagnostics } = &step.impact.planned().completeness
    else {
        panic!("a run that does not build is reported incomplete");
    };
    assert!(
        diagnostics
            .iter()
            .any(|diagnostic| diagnostic.message.contains("onward")),
        "the diagnostic names the node that still uses the relay: {diagnostics:?}"
    );
    let error = plan(&base, &run).expect_err("COMMIT requires a complete run");
    assert!(matches!(refusal(&error), RegistryError::DeleteInUse { .. }));
}

/// Each plan copies its Models into an index of its own, laid out differently, so a verdict that
/// followed the layout would differ between two plans of one run.
#[test]
fn planning_one_run_again_reports_the_same_problem() {
    let base = models(LINKED_RELAYS);
    for (run, problem) in [
        (
            "CREATE JUNCTION late_c FROM late UNPARAMETRIZED TO c INHERIT ALL FLUSH IMMEDIATE;
             CREATE JUNCTION late_a FROM late UNPARAMETRIZED TO c INHERIT ALL FLUSH IMMEDIATE;
             CREATE JUNCTION late_b FROM late UNPARAMETRIZED TO c INHERIT ALL FLUSH IMMEDIATE;",
            "model 'late_a' in domain 'default' requires missing relay 'late'",
        ),
        (
            "DROP RELAY b;",
            "cannot delete model 'b' in domain 'default' because it is used by forward, onward",
        ),
        (
            "CREATE VHOST west shared.example.com;
             CREATE VHOST east shared.example.com;
             CREATE VHOST north shared.example.com;",
            "hostname 'shared.example.com' is already assigned to vhost 'east'",
        ),
    ] {
        let run = statements(run);
        for _ in 0..16 {
            let error = plan(&base, &run).expect_err("the result does not build");
            assert!(
                refusal(&error).to_string().contains(problem),
                "expected {problem:?}, got {error:#}"
            );
        }
    }
}

const RELAYS: [&str; 4] = ["r0", "r1", "r2", "r3"];
const JUNCTIONS: [&str; 4] = ["j0", "j1", "j2", "j3"];
const PLACEMENT: &str = "pin";

/// The junctions, relays and placement of a small domain, as plain names.
///
/// It is the model the planner's verdict is compared with, so it shares no code with it.
#[derive(Debug, Clone, Default)]
struct Outline {
    relays: BTreeSet<&'static str>,
    /// Each junction with the relays it reads and the relay it writes into.
    junctions: BTreeMap<&'static str, (BTreeSet<&'static str>, &'static str)>,
    placement: Option<(&'static str, &'static str)>,
}

#[derive(Debug, PartialEq, Eq)]
enum ExpectedVerdict {
    Accepted,
    InUse {
        dropped: &'static str,
        users: BTreeSet<&'static str>,
    },
    MissingReference,
    Loop,
    UnknownMember,
}

impl Outline {
    /// A domain without loops: every junction writes into a later relay than the ones it reads.
    fn base(entropy: &mut Entropy<'_>) -> Self {
        let mut outline = Self {
            relays: BTreeSet::from(RELAYS),
            ..Self::default()
        };
        for junction in JUNCTIONS {
            if entropy.flag() {
                let into = 1 + usize::from(entropy.byte()) % (RELAYS.len() - 1);
                let from = usize::from(entropy.byte()) % into;
                outline
                    .junctions
                    .insert(junction, (BTreeSet::from([RELAYS[from]]), RELAYS[into]));
            }
        }
        if entropy.flag() {
            outline.placement = Some(outline.members(entropy));
        }
        outline
    }

    /// Two different runtime nodes that exist now.
    fn members(&self, entropy: &mut Entropy<'_>) -> (&'static str, &'static str) {
        let names = self
            .relays
            .iter()
            .chain(self.junctions.keys())
            .copied()
            .collect::<Vec<_>>();
        let Some(count) = NonZeroUsize::new(names.len()) else {
            return (RELAYS[0], JUNCTIONS[0]);
        };
        let from = entropy.index(count);
        let to = (from + 1) % names.len();
        if from == to {
            return (names[from], JUNCTIONS[0]);
        }
        (names[from], names[to])
    }

    fn models(&self) -> Vec<Model> {
        let mut models = vec![schema("rec")];
        for relay in &self.relays {
            models.push(explicitly_unparametrized_relay(relay, "rec"));
        }
        for (junction, (from, into)) in &self.junctions {
            models.push(junction_model(junction, from, into));
        }
        if let Some((from, to)) = self.placement {
            models.push(placement_model(from, to));
        }
        models
    }

    /// The verdict the result alone calls for, `dropped` being what the run removed for good.
    fn verdict(&self, dropped: &BTreeSet<&'static str>) -> ExpectedVerdict {
        let mut users = BTreeMap::<&str, BTreeSet<&'static str>>::new();
        let mut missing = false;
        for (junction, (from, into)) in &self.junctions {
            for relay in from.iter().chain([into]) {
                if self.relays.contains(relay) {
                    continue;
                }
                if dropped.contains(relay) {
                    users.entry(relay).or_default().insert(junction);
                } else {
                    missing = true;
                }
            }
        }
        let mut unknown_member = false;
        if let Some((from, to)) = self.placement {
            for member in [from, to] {
                if self.relays.contains(member) || self.junctions.contains_key(member) {
                    continue;
                }
                if dropped.contains(member) {
                    users.entry(member).or_default().insert(PLACEMENT);
                } else {
                    unknown_member = true;
                }
            }
        }
        // Junctions order before relays by kind, as their names do here.
        if let Some((dropped, users)) = users.pop_first() {
            return ExpectedVerdict::InUse {
                dropped: RELAYS
                    .into_iter()
                    .chain(JUNCTIONS)
                    .find(|name| *name == dropped)
                    .assured("only generated names are dropped"),
                users,
            };
        }
        if missing {
            return ExpectedVerdict::MissingReference;
        }
        let mut flow = DiGraphMap::<&str, ()>::new();
        for (junction, (from, into)) in &self.junctions {
            for relay in from {
                flow.add_edge(relay, junction, ());
            }
            flow.add_edge(junction, into, ());
        }
        if is_cyclic_directed(&flow) {
            return ExpectedVerdict::Loop;
        }
        if unknown_member {
            return ExpectedVerdict::UnknownMember;
        }
        ExpectedVerdict::Accepted
    }
}

fn junction_model(name: &str, from: &BTreeSet<&'static str>, into: &str) -> Model {
    let first = from.first().assured("a generated junction reads a relay");
    let Model::Junction(mut junction) = unparametrized_junction(name, first, into) else {
        unreachable!("the fixture builds a junction");
    };
    junction.from.from = from.iter().map(|relay| named(relay)).collect();
    Model::Junction(junction)
}

fn placement_model(from: &str, to: &str) -> Model {
    Model::Placement(
        CreatePlacement::new(
            named(PLACEMENT),
            vec![named(from)],
            vec![named(to)],
            PlacementPolicy::PreferColocation,
            None,
        )
        .assured("a placement names one member on each side"),
    )
}

/// One run and what it leaves. Every statement is one the Models it addresses can take when each
/// name's own statements stay in order, so any refusal is about the result.
struct GeneratedRun {
    statements: Vec<(&'static str, Statement)>,
    result: Outline,
    dropped: BTreeSet<&'static str>,
}

impl GeneratedRun {
    fn generate(base: &Outline, entropy: &mut Entropy<'_>) -> Self {
        let mut run = Self {
            statements: Vec::new(),
            result: base.clone(),
            dropped: BTreeSet::new(),
        };
        for _ in 0..1 + entropy.byte() % 7 {
            match entropy.byte() % 5 {
                0 | 1 => run.change_relay(entropy.pick(RELAYS)),
                2 | 3 => run.change_junction(entropy.pick(JUNCTIONS), entropy),
                _ => run.change_placement(entropy),
            }
        }
        let result = &run.result;
        run.dropped
            .retain(|name| !result.relays.contains(name) && !result.junctions.contains_key(name));
        run
    }

    fn create(&mut self, name: &'static str, model: Model) {
        self.statements.push((
            name,
            Statement::Create(CreateStatement::new(Box::new(model.into()), false)),
        ));
    }

    fn drop(&mut self, kind: ModelKind, name: &'static str) {
        self.dropped.insert(name);
        self.statements.push((
            name,
            Statement::Drop(DropModel {
                kind,
                name: named(name),
            }),
        ));
    }

    fn change_relay(&mut self, relay: &'static str) {
        if self.result.relays.remove(relay) {
            self.drop(ModelKind::Relay, relay);
        } else {
            self.result.relays.insert(relay);
            self.create(relay, explicitly_unparametrized_relay(relay, "rec"));
        }
    }

    fn change_junction(&mut self, junction: &'static str, entropy: &mut Entropy<'_>) {
        let relay = entropy.pick(RELAYS);
        let Some((from, _)) = self.result.junctions.get_mut(junction) else {
            let from = BTreeSet::from([relay]);
            let into = entropy.pick(RELAYS);
            self.create(junction, junction_model(junction, &from, into));
            self.result.junctions.insert(junction, (from, into));
            return;
        };
        if entropy.flag() {
            self.result.junctions.remove(junction);
            self.drop(ModelKind::Junction, junction);
            return;
        }
        let operation = if from.contains(relay) {
            if from.len() == 1 {
                return;
            }
            from.remove(relay);
            AlterProcessorOperation::DropFrom {
                relay: named(relay),
            }
        } else {
            from.insert(relay);
            AlterProcessorOperation::AddFrom {
                relay: named(relay),
                where_clause: None,
            }
        };
        self.statements.push((
            junction,
            Statement::AlterJunction(AlterJunction {
                junction: named(junction),
                operations: vec![operation],
            }),
        ));
    }

    fn change_placement(&mut self, entropy: &mut Entropy<'_>) {
        let (from, to) = self.result.members(entropy);
        if self.result.placement.is_none() {
            self.result.placement = Some((from, to));
            self.create(PLACEMENT, placement_model(from, to));
            return;
        }
        if entropy.flag() {
            self.result.placement = None;
            self.statements.push((
                PLACEMENT,
                Statement::Drop(DropModel {
                    kind: ModelKind::Placement,
                    name: named(PLACEMENT),
                }),
            ));
            return;
        }
        self.result.placement = Some((from, to));
        self.statements.push((
            PLACEMENT,
            Statement::AlterPlacement(AlterPlacement {
                placement: named(PLACEMENT),
                operations: vec![AlterPlacementOperation::SetMembers {
                    from: vec![named(from)],
                    to: vec![named(to)],
                }],
            }),
        ));
    }

    fn written(&self) -> Vec<Statement> {
        self.statements
            .iter()
            .map(|(_, statement)| statement.clone())
            .collect()
    }

    /// The same statements in another order that keeps each name's own statements in theirs.
    fn reordered(&self, entropy: &mut Entropy<'_>) -> Vec<Statement> {
        let mut waiting = BTreeMap::<&str, VecDeque<Statement>>::new();
        for (name, statement) in &self.statements {
            waiting
                .entry(name)
                .or_default()
                .push_back(statement.clone());
        }
        let mut reordered = Vec::with_capacity(self.statements.len());
        while let Some(count) = NonZeroUsize::new(waiting.len()) {
            let name = *waiting
                .keys()
                .nth(entropy.index(count))
                .assured("the index is below the number of waiting names");
            let queue = waiting
                .get_mut(name)
                .assured("the name was read from this map");
            let next = queue
                .pop_front()
                .assured("a name leaves the map with its last statement");
            reordered.push(next);
            if queue.is_empty() {
                waiting.remove(name);
            }
        }
        reordered
    }
}

#[track_caller]
fn assert_verdict(
    planned: &Result<PlannedTransaction, Report<TransactionPlanningError>>,
    expected: &ExpectedVerdict,
) {
    let error = match (planned, expected) {
        (Ok(_), ExpectedVerdict::Accepted) => return,
        (Ok(_), expected) => panic!("accepted a run whose result calls for {expected:?}"),
        (Err(error), _) => error,
    };
    let as_expected = match (refusal(error), expected) {
        (
            RegistryError::DeleteInUse {
                identifier,
                blockers,
                ..
            },
            ExpectedVerdict::InUse { dropped, users },
        ) => {
            let users = users.iter().copied().collect::<Vec<_>>().join(", ");
            identifier == dropped && *blockers == users
        }
        (RegistryError::MissingReference { .. }, ExpectedVerdict::MissingReference)
        | (RegistryError::GraphLoop { .. }, ExpectedVerdict::Loop)
        | (RegistryError::InvalidModel { .. }, ExpectedVerdict::UnknownMember) => true,
        _ => false,
    };
    assert!(as_expected, "expected {expected:?}, got {error:#}");
}

/// Every order of a run that keeps each name's own statements in theirs gets the verdict its
/// result calls for, and an accepted one leaves the same Models with the same planned impact.
#[test]
fn bolero_a_model_run_is_judged_by_its_result_in_every_order() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(128)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let base = Outline::base(arbitrary.entropy());
            let run = GeneratedRun::generate(&base, arbitrary.entropy());
            if run.statements.is_empty() {
                return;
            }
            let expected = run.result.verdict(&run.dropped);
            let models = base.models();
            let written = plan(&models, &run.written());
            assert_verdict(&written, &expected);
            for _ in 0..2 {
                let reordered = plan(&models, &run.reordered(arbitrary.entropy()));
                assert_verdict(&reordered, &expected);
                if let (Ok(written), Ok(reordered)) = (&written, &reordered) {
                    assert_same_outcome(written, reordered);
                }
            }
        });
}
