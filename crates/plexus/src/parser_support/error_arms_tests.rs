//! Parsing and completion of error arms through the composed statement grammar.
//!
//! Layer: test harness.
//!
//! - **Owns.** Positive and negative parses of arms and of every change an `ALTER` makes to a list
//!   of them, on every statement kind that writes one, and completion expectations that guard
//!   against grammar-branch leakage.
//! - **Depends on.** The composed statement grammar and the vocabulary Models.
//! - **Must not know.** Validation, persistence or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_models::{
    AlterDeduplicatorOperation, AlterEmitterOperation, AlterGeneratorOperation,
    AlterIngestorOperation, AlterProcessorOperation, AlterReordererOperation,
    AlterTransportIngestorOperation, Assignment, AssignmentTarget, ClientIngestorAlteration,
    Expression, FieldName, HttpRequestIngestorAlteration, IngestorAlteration, Model, RelayName,
    Statement,
};

use super::*;
use crate::{
    conformance_support::{assert_reads_back_canonically, created_model},
    parse_expression,
    statement::{parse_statement, suggest_statement},
};

/// A statement that writes error arms, around the place it writes them.
struct Writer {
    kind: &'static str,
    before: &'static str,
    after: &'static str,
}

/// Every statement kind that writes error arms, each ending its list where a clause of its own
/// follows or the statement ends.
const WRITERS: [Writer; 11] = [
    Writer {
        kind: "ingestor",
        before: "CREATE HTTP ENDPOINT INGESTOR source FROM intake MODE NO ACK ON QUIESCE BUFFER \
                 MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING codec TO out UNPARAMETRIZED FLUSH \
                 IMMEDIATE",
        after: " ON GENERAL ERROR LOG;",
    },
    Writer {
        kind: "reingestor",
        before: "CREATE REINGESTOR node FROM incoming TO out UNPARAMETRIZED FLUSH IMMEDIATE",
        after: ";",
    },
    Writer {
        kind: "junction",
        before: "CREATE JUNCTION node FROM incoming UNPARAMETRIZED TO out INHERIT ALL FLUSH \
                 IMMEDIATE",
        after: " LABELS {'team' = 'ingest'};",
    },
    Writer {
        kind: "deduplicator",
        before: "CREATE DEDUPLICATOR node FROM incoming DEDUPLICATE ON input.id MAX TIME 10m \
                 UNPARAMETRIZED TO out INHERIT ALL FLUSH IMMEDIATE",
        after: ";",
    },
    Writer {
        kind: "reorderer",
        before: "CREATE REORDERER node FROM incoming BY input.id MAX TIME 10s UNPARAMETRIZED TO \
                 out INHERIT ALL FLUSH IMMEDIATE",
        after: ";",
    },
    Writer {
        kind: "window processor",
        before: "CREATE WINDOW PROCESSOR node FROM incoming WIDTH 2 MESSAGES STEP 2 MESSAGES \
                 UNPARAMETRIZED TO out SET total = SUM(input.value)",
        after: ";",
    },
    Writer {
        kind: "correlator",
        before: "CREATE CORRELATOR node LEFT FROM incoming RIGHT FROM settlements CORRELATE WHERE \
                 left.id = right.id MATCH EARLIEST MAX TIME 5s ON CORRELATION TIMEOUT DROP, DROP \
                 UNPARAMETRIZED TO out SET id = left.id FLUSH IMMEDIATE",
        after: ";",
    },
    Writer {
        kind: "generator",
        before: "CREATE GENERATOR node USING MATERIALIZED STATE readings EACH 100ms \
                 UNPARAMETRIZED TO out SET value = relay_state.readings.value FLUSH IMMEDIATE",
        after: ";",
    },
    Writer {
        kind: "inferencer",
        before: "CREATE INFERENCER node FROM incoming USING RESOURCE model VERSION 1 FILE \
                 'model.onnx' WORKING MEMORY RELEASED INPUTS { \"features\" DENSE TENSOR<F32>[2] \
                 = input.vector } OUTPUT SCHEMA { \"score\" DENSE TENSOR<F32>[1] } UNPARAMETRIZED \
                 TO out SET score = score FLUSH IMMEDIATE",
        after: ";",
    },
    Writer {
        kind: "WASM processor",
        before: "CREATE WASM PROCESSOR node FROM incoming USING RESOURCE guest VERSION 1 FILE \
                 'guest.wasm' MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 \
                 UNPARAMETRIZED TO out",
        after: " ON REJECTED STATE RESET ON GLOBAL ERROR LOG;",
    },
    Writer {
        kind: "emitter",
        before: "CREATE KAFKA TOPIC EMITTER node FROM incoming TO broker TOPIC 'out' MODE NO ACK \
                 RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING codec FLUSH IMMEDIATE",
        after: " ON GENERAL ERROR LOG;",
    },
];

impl Writer {
    fn text(&self, arms: &str) -> String {
        format!("{} {arms}{}", self.before, self.after)
    }

    /// The arms the statement reads from `arms`, which its canonical text reads back alike.
    fn parsed(&self, arms: &str) -> ErrorArms {
        let text = self.text(arms);
        let statement = parse_statement(&text)
            .unwrap_or_else(|error| panic!("{} should read {text}\n{error:?}", self.kind));
        assert_reads_back_canonically(&statement);
        let model = created_model(&text).assured("the statement parsed as a creation above");
        let outputs = match &model {
            Model::Ingestor(node) => &node.output_routes,
            Model::Reingestor(node) => &node.output_routes,
            Model::Junction(node) => &node.output_routes,
            Model::Deduplicator(node) => &node.output_routes,
            Model::Reorderer(node) => &node.output_routes,
            Model::WindowProcessor(node) => &node.output_routes,
            Model::Correlator(node) => &node.output_routes,
            Model::Generator(node) => &node.output_routes,
            Model::Inferencer(node) => &node.output_routes,
            Model::WasmProcessor(node) => &node.output_routes,
            Model::Emitter(node) => return node.error_arms.clone(),
            _ => panic!("{} writes no error arms", self.kind),
        };
        assert_eq!(outputs.routes.len(), 1, "{}", self.kind);
        outputs.routes[0].error_arms.clone()
    }

    fn refuses(&self, arms: &str) {
        let text = self.text(arms);
        assert!(
            parse_statement(&text).is_err(),
            "{} should refuse {text}",
            self.kind
        );
    }

    /// What completion offers after `arms`.
    fn suggestions(&self, arms: &str) -> Vec<String> {
        let input = format!("{} {arms}", self.before);
        suggest_statement(&input, input.len())
    }
}

fn expression(text: &str) -> Expression {
    parse_expression(text).assured("the test expression is a Plexus expression")
}

fn send_to(relay: &str, assignments: &[(&str, &str)]) -> ErrorArmAction {
    let mut written = Vec::new();
    for (target, value) in assignments {
        written.push(Assignment {
            target: AssignmentTarget::bare(
                FieldName::parse(target).assured("the test name satisfies the field name grammar"),
            ),
            value: expression(value),
        });
    }
    ErrorArmAction::SendTo {
        relay: RelayName::parse(relay).assured("the test name satisfies the relay name grammar"),
        assignments: written,
    }
}

fn arm(
    class: ErrorClassSelector,
    condition: Option<&str>,
    actions: Vec<ErrorArmAction>,
    rethrow: bool,
) -> ErrorArm {
    ErrorArm {
        class,
        where_clause: condition.map(expression),
        body: ErrorArmBody::new(actions, rethrow).assured("the test arm acts or rethrows"),
    }
}

fn position(number: u64) -> ErrorArmPosition {
    ErrorArmPosition::new(
        std::num::NonZeroU64::new(number).assured("test positions count from one"),
    )
}

#[test]
fn every_statement_kind_writes_no_arm_or_several_in_order() {
    for writer in &WRITERS {
        assert_eq!(writer.parsed(""), ErrorArms::NONE, "{}", writer.kind);
        assert_eq!(
            writer.parsed(
                "ON EVALUATION ERROR SEND TO bad_orders SET reason = error.message, at = \
                 error.occurred_at ON REFUSED ERROR WHERE error.external_code = '23505' DROP ON \
                 REJECTED ERROR LOG RETHROW ON ANY ERROR RETHROW"
            ),
            ErrorArms::new(vec![
                arm(
                    ErrorClassSelector::Class(MessageErrorClass::EVALUATION),
                    None,
                    vec![send_to(
                        "bad_orders",
                        &[("reason", "error.message"), ("at", "error.occurred_at")]
                    )],
                    false,
                ),
                arm(
                    ErrorClassSelector::Class(MessageErrorClass::REFUSED),
                    Some("error.external_code = '23505'"),
                    vec![ErrorArmAction::Drop],
                    false,
                ),
                arm(
                    ErrorClassSelector::Group(MessageErrorClassGroup::Rejected),
                    None,
                    vec![ErrorArmAction::Log],
                    true,
                ),
                arm(ErrorClassSelector::Any, None, Vec::new(), true),
            ]),
            "{}",
            writer.kind
        );
    }
}

#[test]
fn an_arm_is_read_for_every_class_word_whatever_its_case() {
    let writer = &WRITERS[2];
    for selector in ErrorClassSelector::ALL {
        for words in [
            selector.keyword().to_string(),
            selector.keyword().to_lowercase(),
        ] {
            assert_eq!(
                writer.parsed(&format!("oN {words} eRRoR lOg")),
                ErrorArms::new(vec![arm(selector, None, vec![ErrorArmAction::Log], false)]),
                "{words}"
            );
        }
    }
}

#[test]
fn actions_run_in_their_written_order_and_one_arm_sends_to_several_relays() {
    let writer = &WRITERS[2];
    assert_eq!(
        writer.parsed(
            "ON ANY ERROR WHERE error.class IN ('refused', 'limit') AND input.kind = 'on' LOG \
             SEND TO first SET a = error.class DROP SEND TO second SET b = error.node, c = \
             coalesce(error.external_code, 'none') LOG RETHROW"
        ),
        ErrorArms::new(vec![arm(
            ErrorClassSelector::Any,
            Some("error.class IN ('refused', 'limit') AND input.kind = 'on'"),
            vec![
                ErrorArmAction::Log,
                send_to("first", &[("a", "error.class")]),
                ErrorArmAction::Drop,
                send_to(
                    "second",
                    &[
                        ("b", "error.node"),
                        ("c", "coalesce(error.external_code, 'none')")
                    ]
                ),
                ErrorArmAction::Log,
            ],
            true,
        )])
    );
}

#[test]
fn a_field_spelled_like_a_word_of_an_arm_is_an_ordinary_operand() {
    let writer = &WRITERS[2];
    let condition = "log(input.rethrow) > input.drop";
    assert_eq!(
        writer.parsed(&format!(
            "ON ANY ERROR WHERE {condition} SEND TO log SET at = input.at, internal = \
             input.internal LOG"
        )),
        ErrorArms::new(vec![arm(
            ErrorClassSelector::Any,
            Some(condition),
            vec![
                send_to("log", &[("at", "input.at"), ("internal", "input.internal")]),
                ErrorArmAction::Log,
            ],
            false,
        )])
    );
}

#[test]
fn what_is_not_an_arm_is_refused_on_every_statement_kind() {
    for writer in &WRITERS {
        for arms in [
            // A class is always written, and is one of the class tree.
            "ON ERROR LOG",
            "ON EVERY ERROR LOG",
            "ON CODEC, LIMIT ERROR LOG",
            "ON DESTINATION ERROR LOG",
            "ON ANY LOG",
            // An arm acts, rethrows or does both.
            "ON ANY ERROR",
            "ON ANY ERROR WHERE error.class = 'codec'",
            "ON ANY ERROR RETHROW LOG",
            "ON ANY ERROR RETHROW RETHROW",
            "ON ANY ERROR ACK",
            "ON ANY ERROR IGNORE",
            // The condition stands before the actions, after WHERE.
            "ON ANY ERROR LOG WHERE error.class = 'codec'",
            "ON ANY ERROR IF error.class = 'codec' LOG",
            "ON ANY ERROR WHERE LOG",
            // SEND TO constructs its record with bare assignments alone.
            "ON ANY ERROR SEND TO errors",
            "ON ANY ERROR SEND TO errors LOG",
            "ON ANY ERROR SEND TO errors INHERIT ALL",
            "ON ANY ERROR SEND TO errors SET message.reason = error.message",
            "ON ANY ERROR SEND TO errors SET reason = error.message WHERE true",
            "ON ANY ERROR SEND TO errors SET reason = error.message INVOKE write_header('a', 'b')",
        ] {
            writer.refuses(arms);
        }
    }
}

/// Every statement kind that alters its arms, with the head and the route its operations name. The
/// emitter has no routes and alters its one list directly.
const ALTERERS: [&str; 8] = [
    "ALTER HTTP ENDPOINT INGESTOR source ALTER ROUTE TO out",
    "ALTER CLIENT PRODUCER INGESTOR source ALTER ROUTE TO out",
    "ALTER REINGESTOR node ALTER ROUTE TO out",
    "ALTER JUNCTION node ALTER ROUTE TO out",
    "ALTER DEDUPLICATOR node ALTER ROUTE TO out",
    "ALTER REORDERER node ALTER ROUTE TO out",
    "ALTER GENERATOR node ALTER ROUTE TO out",
    "ALTER KAFKA TOPIC EMITTER node",
];

/// One operation as the change it makes to the arms of the route to `out`, or to an emitter's.
trait ArmsOperation {
    fn arms_alteration(&self) -> Option<ErrorArmsAlteration>;
}

/// The change to the arms of the one route the test statements name.
fn of_route(relay: &RelayName, alteration: &ErrorArmsAlteration) -> Option<ErrorArmsAlteration> {
    assert_eq!(relay.as_str(), "out");
    Some(alteration.clone())
}

impl<Source: nervix_models::IngestorEntityModel> ArmsOperation for AlterIngestorOperation<Source> {
    fn arms_alteration(&self) -> Option<ErrorArmsAlteration> {
        match self {
            Self::AlterRouteErrorArms { relay, alteration } => of_route(relay, alteration),
            _ => None,
        }
    }
}

impl<Source: nervix_models::IngestorEntityModel> ArmsOperation
    for AlterTransportIngestorOperation<Source>
{
    fn arms_alteration(&self) -> Option<ErrorArmsAlteration> {
        match self {
            Self::Ingestor(operation) => operation.arms_alteration(),
            Self::SetDecodeUsing { .. } => None,
        }
    }
}

impl ArmsOperation for AlterProcessorOperation {
    fn arms_alteration(&self) -> Option<ErrorArmsAlteration> {
        match self {
            Self::AlterRouteErrorArms { relay, alteration } => of_route(relay, alteration),
            _ => None,
        }
    }
}

impl ArmsOperation for AlterDeduplicatorOperation {
    fn arms_alteration(&self) -> Option<ErrorArmsAlteration> {
        match self {
            Self::Processor(operation) => operation.arms_alteration(),
            _ => None,
        }
    }
}

impl ArmsOperation for AlterReordererOperation {
    fn arms_alteration(&self) -> Option<ErrorArmsAlteration> {
        match self {
            Self::Processor(operation) => operation.arms_alteration(),
            _ => None,
        }
    }
}

impl ArmsOperation for AlterGeneratorOperation {
    fn arms_alteration(&self) -> Option<ErrorArmsAlteration> {
        match self {
            Self::AlterRouteErrorArms { relay, alteration } => of_route(relay, alteration),
            _ => None,
        }
    }
}

impl ArmsOperation for AlterEmitterOperation {
    fn arms_alteration(&self) -> Option<ErrorArmsAlteration> {
        match self {
            Self::AlterErrorArms { alteration } => Some(alteration.clone()),
            _ => None,
        }
    }
}

/// The changes to lists of arms `operations` make, which is all they do.
fn of_operations<Operation: ArmsOperation>(operations: &[Operation]) -> Vec<ErrorArmsAlteration> {
    let mut alterations = Vec::with_capacity(operations.len());
    for operation in operations {
        let Some(alteration) = operation.arms_alteration() else {
            panic!("the statement should alter error arms alone");
        };
        alterations.push(alteration);
    }
    alterations
}

/// The changes to lists of arms the statement reads from `text`, in order, which its canonical
/// text reads back alike.
fn alterations(text: &str) -> Vec<ErrorArmsAlteration> {
    let statement =
        parse_statement(text).unwrap_or_else(|error| panic!("{text} should parse\n{error:?}"));
    assert_reads_back_canonically(&statement);
    match &statement {
        Statement::AlterIngestor(alter) => match &alter.alteration {
            IngestorAlteration::Http(HttpRequestIngestorAlteration::Endpoint(operations)) => {
                of_operations(operations)
            }
            IngestorAlteration::Client(ClientIngestorAlteration::Producer(operations)) => {
                of_operations(operations)
            }
            _ => panic!("{text} should alter one of the tested ingestors"),
        },
        Statement::AlterReingestor(alter) => of_operations(&alter.operations),
        Statement::AlterJunction(alter) => of_operations(&alter.operations),
        Statement::AlterDeduplicator(alter) => of_operations(&alter.operations),
        Statement::AlterReorderer(alter) => of_operations(&alter.operations),
        Statement::AlterGenerator(alter) => of_operations(&alter.operations),
        Statement::AlterEmitter(alter) => of_operations(&alter.operations),
        _ => panic!("{text} should alter a node that writes error arms"),
    }
}

#[test]
fn every_altered_statement_kind_changes_its_arms_by_position_or_as_a_whole() {
    let codec = ErrorClassSelector::Class(MessageErrorClass::CODEC);
    let sending = arm(
        codec,
        Some("error.external_code = '7'"),
        vec![send_to(
            "errors",
            &[("a", "error.message"), ("b", "error.class")],
        )],
        false,
    );
    let sending_text = "ON CODEC ERROR WHERE error.external_code = '7' SEND TO errors SET a = \
                        error.message, b = error.class";
    let rethrowing = arm(ErrorClassSelector::Any, None, Vec::new(), true);
    let rethrowing_text = "ON ANY ERROR RETHROW";
    for alterer in ALTERERS {
        for (operation, expected) in [
            (
                format!("ADD {sending_text}"),
                ErrorArmsAlteration::Add {
                    arm: sending.clone(),
                    position: None,
                },
            ),
            (
                format!("ADD {sending_text} AT 2"),
                ErrorArmsAlteration::Add {
                    arm: sending.clone(),
                    position: Some(position(2)),
                },
            ),
            (
                format!("ADD {rethrowing_text} AT 1"),
                ErrorArmsAlteration::Add {
                    arm: rethrowing.clone(),
                    position: Some(position(1)),
                },
            ),
            (
                "DROP ON ERROR 3".to_string(),
                ErrorArmsAlteration::Drop {
                    position: position(3),
                },
            ),
            (
                format!("REPLACE ON ERROR 12 {sending_text}"),
                ErrorArmsAlteration::Replace {
                    position: position(12),
                    arm: sending.clone(),
                },
            ),
            (
                format!("SET {rethrowing_text}"),
                ErrorArmsAlteration::Set {
                    first: rethrowing.clone(),
                    rest: Vec::new(),
                },
            ),
            (
                format!("SET {sending_text} LOG {rethrowing_text}"),
                ErrorArmsAlteration::Set {
                    first: arm(
                        codec,
                        Some("error.external_code = '7'"),
                        vec![
                            send_to("errors", &[("a", "error.message"), ("b", "error.class")]),
                            ErrorArmAction::Log,
                        ],
                        false,
                    ),
                    rest: vec![rethrowing.clone()],
                },
            ),
            ("DROP ON ERROR".to_string(), ErrorArmsAlteration::DropAll),
        ] {
            assert_eq!(
                alterations(&format!("{alterer} {operation};")),
                [expected],
                "{alterer} {operation}"
            );
        }
    }
}

#[test]
fn several_changes_to_one_list_apply_in_one_statement() {
    let first = "ADD ON LIMIT ERROR SEND TO errors SET a = error.message, b = error.class AT 1";
    let second = "DROP ON ERROR 2";
    let third = "SET ON ANY ERROR SEND TO errors SET a = error.message, b = error.class";
    for alterer in ALTERERS {
        let route = match alterer.split_once(" ALTER ROUTE TO out") {
            Some(_) => "ALTER ROUTE TO out ",
            None => "",
        };
        let text = format!("{alterer} {first}, {route}{second}, {route}{third};");
        let read = alterations(&text);
        assert_eq!(
            read.iter().map(std::mem::discriminant).collect::<Vec<_>>(),
            [
                ErrorArmsAlteration::Add {
                    arm: arm(ErrorClassSelector::Any, None, Vec::new(), true),
                    position: None,
                },
                ErrorArmsAlteration::Drop {
                    position: position(1),
                },
                ErrorArmsAlteration::Set {
                    first: arm(ErrorClassSelector::Any, None, Vec::new(), true),
                    rest: Vec::new(),
                },
            ]
            .iter()
            .map(std::mem::discriminant)
            .collect::<Vec<_>>(),
            "{text}"
        );
    }
}

#[test]
fn what_is_not_a_change_to_a_list_of_arms_is_refused() {
    for alterer in ALTERERS {
        for operation in [
            "ADD",
            "ADD ON ANY ERROR",
            "ADD ON ANY ERROR LOG AT",
            "ADD ON ANY ERROR LOG AT 0",
            "ADD ON ANY ERROR LOG AT last",
            "ADD ON ANY ERROR LOG ON CODEC ERROR LOG",
            "DROP ON ERROR 0",
            "DROP ON ANY ERROR",
            "DROP ON ERROR 1 2",
            "REPLACE ON ERROR",
            "REPLACE ON ERROR 1",
            "REPLACE ON ERROR ON ANY ERROR LOG",
            "REPLACE ON ANY ERROR LOG",
            "REPLACE ON ERROR 0 ON ANY ERROR LOG",
            "SET ON ERROR 1 ON ANY ERROR LOG",
            "SET ON ANY ERROR",
        ] {
            let text = format!("{alterer} {operation};");
            assert!(parse_statement(&text).is_err(), "{text} should be refused");
        }
    }
}

#[test]
fn the_statement_kinds_without_an_alteration_take_none_for_their_arms() {
    for node in [
        "WINDOW PROCESSOR",
        "CORRELATOR",
        "INFERENCER",
        "WASM PROCESSOR",
    ] {
        let text = format!("ALTER {node} node ALTER ROUTE TO out DROP ON ERROR 1;");
        assert!(parse_statement(&text).is_err(), "{text} should be refused");
    }
}

/// Every word completion may offer between `ON` and `ERROR`.
fn class_words() -> Vec<String> {
    let mut words = Vec::new();
    for selector in ErrorClassSelector::ALL {
        words.push(selector.keyword().to_string());
    }
    words
}

fn assert_offers(suggestions: &[String], expected: &[&str], context: &str) {
    for word in expected {
        assert!(
            suggestions.iter().any(|suggestion| suggestion == word),
            "{word} should be offered after {context}, found {suggestions:?}"
        );
    }
}

fn assert_withholds(suggestions: &[String], refused: &[&str], context: &str) {
    for word in refused {
        assert!(
            !suggestions.iter().any(|suggestion| suggestion == word),
            "{word} should not be offered after {context}, found {suggestions:?}"
        );
    }
}

#[test]
fn completion_offers_every_class_word_after_on() {
    for writer in &WRITERS {
        let suggestions = writer.suggestions("ON ");
        for word in class_words() {
            assert!(
                suggestions.contains(&word),
                "{word} should be offered on a {}, found {suggestions:?}",
                writer.kind
            );
        }
        assert_withholds(
            &suggestions,
            &[
                "LOG",
                "RETHROW",
                "SEND TO",
                "WHERE",
                "TO",
                "FLUSH EACH",
                "LIMITS",
            ],
            writer.kind,
        );
        assert_eq!(
            suggestions.contains(&"GENERAL".to_string()),
            writer.kind == "ingestor" || writer.kind == "emitter",
            "{}",
            writer.kind
        );
        assert_eq!(
            writer.suggestions("ON DEST"),
            ["DESTINATION LIMIT"],
            "{}",
            writer.kind
        );
    }
}

#[test]
fn completion_follows_an_arm_word_by_word() {
    for writer in &WRITERS {
        assert_eq!(
            writer.suggestions("ON CODEC "),
            ["ERROR"],
            "{}",
            writer.kind
        );
        let mut opening = writer.suggestions("ON CODEC ERROR ");
        opening.sort();
        assert_eq!(
            opening,
            ["DROP", "LOG", "RETHROW", "SEND TO", "WHERE"],
            "{}",
            writer.kind
        );
        let after_condition = writer.suggestions("ON CODEC ERROR WHERE error.class = 'codec' ");
        assert_offers(
            &after_condition,
            &["DROP", "LOG", "RETHROW", "SEND TO"],
            writer.kind,
        );
        assert_withholds(&after_condition, &["ERROR", "TO", "ON", "SET"], writer.kind);

        let after_action = writer.suggestions("ON CODEC ERROR LOG ");
        assert_offers(
            &after_action,
            &["DROP", "LOG", "RETHROW", "SEND TO", "ON"],
            writer.kind,
        );
        assert_withholds(&after_action, &["WHERE", "ERROR", "AT", "SET"], writer.kind);

        let after_rethrow = writer.suggestions("ON CODEC ERROR LOG RETHROW ");
        assert_offers(&after_rethrow, &["ON"], writer.kind);
        assert_withholds(
            &after_rethrow,
            &["DROP", "LOG", "RETHROW", "SEND TO", "WHERE", "AT"],
            writer.kind,
        );

        let target = writer.suggestions("ON CODEC ERROR SEND TO errors ");
        assert_eq!(target, ["SET"], "{}", writer.kind);
        let after_send = writer.suggestions("ON CODEC ERROR SEND TO errors SET a = error.class ");
        assert_offers(
            &after_send,
            &["DROP", "LOG", "RETHROW", "SEND TO", "ON"],
            writer.kind,
        );
        assert_withholds(
            &after_send,
            &["ERROR", "FLUSH EACH", "PARAMETRIZED BY"],
            writer.kind,
        );
    }
}

#[test]
fn completion_of_a_route_offers_the_next_route_after_its_arms() {
    for writer in &WRITERS {
        let suggestions = writer.suggestions("ON CODEC ERROR LOG ");
        assert_eq!(
            suggestions.contains(&"TO".to_string()),
            writer.kind != "emitter",
            "{}",
            writer.kind
        );
    }
}

#[test]
fn completion_offers_the_changes_to_a_list_of_arms() {
    for alterer in ALTERERS {
        let input = format!("{alterer} ");
        let suggestions = suggest_statement(&input, input.len());
        assert_offers(
            &suggestions,
            &["ADD", "DROP ON ERROR", "REPLACE ON ERROR", "SET"],
            alterer,
        );
        let input = format!("{alterer} ADD ");
        let suggestions = suggest_statement(&input, input.len());
        assert_offers(&suggestions, &["ON"], alterer);
        assert_withholds(&suggestions, &["LOG", "RETHROW", "AT"], alterer);

        let input = format!("{alterer} ADD ON ANY ERROR LOG ");
        let suggestions = suggest_statement(&input, input.len());
        assert_offers(
            &suggestions,
            &["AT", "LOG", "DROP", "RETHROW", "SEND TO"],
            alterer,
        );
        assert_withholds(&suggestions, &["ON", "WHERE", "FLUSH EACH"], alterer);

        let input = format!("{alterer} ADD ON ANY ERROR LOG AT ");
        assert_eq!(
            suggest_statement(&input, input.len()),
            ["error_arm_number"],
            "{alterer}"
        );

        let input = format!("{alterer} DROP ON ERROR ");
        let suggestions = suggest_statement(&input, input.len());
        assert_offers(&suggestions, &["error_arm_number"], alterer);
        assert_withholds(&suggestions, &["ON", "LOG", "ANY"], alterer);

        let input = format!("{alterer} REPLACE ON ERROR ");
        assert_eq!(
            suggest_statement(&input, input.len()),
            ["error_arm_number"],
            "{alterer}"
        );
        let input = format!("{alterer} REPLACE ON ERROR 1 ");
        assert_eq!(suggest_statement(&input, input.len()), ["ON"], "{alterer}");

        let input = format!("{alterer} SET ON ANY ERROR LOG ");
        let suggestions = suggest_statement(&input, input.len());
        assert_offers(&suggestions, &["ON", "LOG", "DROP", "RETHROW"], alterer);
        assert_withholds(&suggestions, &["AT", "TO", "WHERE"], alterer);
    }
}

/// A statement whose arms could go on is complete without them, so completion offers what the
/// operation in hand can still read, and never the comma of an operation the user has not named.
#[test]
fn completion_of_an_altered_route_offers_its_arms_and_not_the_next_operation() {
    for input in [
        "ALTER JUNCTION node ADD ROUTE TO out INHERIT ALL FLUSH IMMEDIATE ",
        "ALTER DEDUPLICATOR node REPLACE ROUTE TO out INHERIT ALL FLUSH IMMEDIATE ",
        "ALTER REINGESTOR node ADD ROUTE TO out INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ",
        "ALTER GENERATOR node ADD ROUTE TO out SET a = 1 FLUSH IMMEDIATE ",
        "ALTER HTTP ENDPOINT INGESTOR source ADD ROUTE TO out INHERIT ALL UNPARAMETRIZED FLUSH \
         IMMEDIATE ",
    ] {
        parse_statement(input).unwrap_or_else(|error| panic!("{input}: {error:?}"));
        let suggestions = suggest_statement(input, input.len());
        assert_offers(&suggestions, &["ON"], input);
        assert_withholds(
            &suggestions,
            &["alter_operation_separator", ",", "AT", "RETHROW"],
            input,
        );
        let arm = format!("{input}ON ANY ERROR LOG ");
        let suggestions = suggest_statement(&arm, arm.len());
        assert_offers(
            &suggestions,
            &["ON", "LOG", "DROP", "RETHROW", "SEND TO"],
            &arm,
        );
        assert_withholds(
            &suggestions,
            &["alter_operation_separator", ",", "AT"],
            &arm,
        );
    }
}

#[test]
fn completion_of_a_processor_route_offers_only_changes_it_accepts() {
    for (alterer, changes_construction) in [
        (
            "ALTER HTTP ENDPOINT INGESTOR source ALTER ROUTE TO out ",
            true,
        ),
        ("ALTER JUNCTION node ALTER ROUTE TO out ", false),
        ("ALTER GENERATOR node ALTER ROUTE TO out ", false),
    ] {
        let suggestions = suggest_statement(alterer, alterer.len());
        for word in ["SET INHERIT", "ADD SET", "DROP WHERE"] {
            assert_eq!(
                suggestions.contains(&word.to_string()),
                changes_construction,
                "{alterer}{word}: {suggestions:?}"
            );
        }
    }
}

/// Every list of arms, and every change to one, renders to canonical text that the one grammar of
/// each reads back as the same Model, whatever statement embeds it.
#[test]
fn bolero_error_arms_and_their_alterations_read_back_as_they_render() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(4096)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary =
                nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Plexus);
            let arms = arbitrary.error_arms();
            let mut canonical = Vec::with_capacity(arms.len());
            for arm in &arms {
                canonical.push(
                    arm.to_canonical_plexus()
                        .assured("a generated error arm renders"),
                );
            }
            let canonical = canonical.join(" ");
            let tokens = lexed(&canonical);
            assert_eq!(
                error_arms().parse(&tokens).into_result(),
                Ok(arms),
                "{canonical}"
            );

            let alteration = arbitrary.error_arms_alteration();
            let canonical = alteration
                .to_canonical_plexus()
                .assured("a generated alteration renders");
            let tokens = lexed(&canonical);
            assert_eq!(
                error_arms_alteration().parse(&tokens).into_result(),
                Ok(alteration),
                "{canonical}"
            );
        });
}

fn lexed(text: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    for token in crate::lexer::lex(text).assured("canonical Plexus lexes") {
        tokens.push(token.token);
    }
    tokens
}
