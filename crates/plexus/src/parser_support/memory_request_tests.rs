//! Parsing and completion of the memory request through the composed statement grammar.
//!
//! Layer: test harness.
//!
//! - **Owns.** Positive and negative parses of the clause and of the change an `ALTER` makes to it,
//!   on every statement kind that takes one and on those that take none, and completion
//!   expectations that guard against grammar-branch leakage.
//! - **Depends on.** The composed statement grammar and the vocabulary Models.
//! - **Must not know.** Validation, persistence or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::Statement;
use nonzero_ext::nonzero;

use super::*;
use crate::{
    conformance_support::{
        assert_offers_exactly, assert_reads_back_canonically, created_model, refused,
    },
    statement::{parse_statement, suggest_statement},
};

/// A statement that takes a memory request, around the place it writes it.
struct Requester {
    kind: &'static str,
    before: &'static str,
    after: &'static str,
}

impl Requester {
    fn with(&self, clause: &str) -> String {
        format!("{} {clause} {}", self.before, self.after)
    }
}

/// Every statement kind that takes a memory request.
const REQUESTERS: [Requester; 11] = [
    Requester {
        kind: "RELAY",
        before: "CREATE RELAY node SCHEMA event UNPARAMETRIZED CAPACITY 4 WITH MATERIALIZED STATE \
                 LAST BY TIMESTAMP",
        after: "LABELS {'team' = 'ingest'};",
    },
    Requester {
        kind: "HTTP ENDPOINT INGESTOR",
        before: "CREATE HTTP ENDPOINT INGESTOR node FROM intake MODE NO ACK ON QUIESCE BUFFER MAX \
                 SIZE 1MiB RESPOND IMMEDIATE DECODE USING codec TIMESTAMP NOW FILTER WHERE \
                 message.kept",
        after: "ON ANY ERROR DROP TO out UNPARAMETRIZED FLUSH IMMEDIATE;",
    },
    Requester {
        kind: "REINGESTOR",
        before: "CREATE REINGESTOR node FROM incoming USING MATERIALIZED STATE rates REQUIRED SKIP",
        after: "ON ANY ERROR DROP TO out UNPARAMETRIZED FLUSH IMMEDIATE;",
    },
    Requester {
        kind: "GENERATOR",
        before: "CREATE GENERATOR node USING MATERIALIZED STATE rates EACH 1s UNPARAMETRIZED",
        after: "TO out SET total = 1 FLUSH IMMEDIATE;",
    },
    Requester {
        kind: "JUNCTION",
        before: "CREATE JUNCTION node FROM incoming PARAMETRIZED BY by_tenant",
        after: "ON ANY ERROR DROP TO out INHERIT ALL FLUSH IMMEDIATE;",
    },
    Requester {
        kind: "DEDUPLICATOR",
        before: "CREATE DEDUPLICATOR node FROM incoming DEDUPLICATE ON SCHEMA remembered INHERIT \
                 id MAX TIME 10m PARAMETRIZED BY by_tenant USING MATERIALIZED STATE rates \
                 REQUIRED WAIT",
        after: "TO out INHERIT ALL FLUSH IMMEDIATE;",
    },
    Requester {
        kind: "REORDERER",
        before: "CREATE REORDERER node FROM incoming BY SCHEMA ordering INHERIT id MAX TIME 10s \
                 UNPARAMETRIZED",
        after: "TO out INHERIT ALL FLUSH IMMEDIATE;",
    },
    Requester {
        kind: "WINDOW PROCESSOR",
        before: "CREATE WINDOW PROCESSOR node FROM incoming WIDTH 2 MESSAGES STEP 2 MESSAGES MAX \
                 STATE SIZE 1MiB UNPARAMETRIZED",
        after: "TO out SET total = SUM(input.value);",
    },
    Requester {
        kind: "CORRELATOR",
        before: "CREATE CORRELATOR node LEFT FROM incoming RIGHT FROM settlements CORRELATE BY \
                 SCHEMA matched LEFT INHERIT id RIGHT INHERIT id MATCH EARLIEST MAX TIME 1m ON \
                 CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED",
        after: "TO out SET id = left.id FLUSH IMMEDIATE;",
    },
    Requester {
        kind: "WASM PROCESSOR",
        before: "CREATE WASM PROCESSOR node FROM incoming USING RESOURCE guest VERSION 1 FILE \
                 'guest.wasm' MAX FUEL 100000 MAX MEMORY 1MiB MAX TABLE ELEMENTS 4096 \
                 UNPARAMETRIZED",
        after: "TO out;",
    },
    Requester {
        kind: "KAFKA TOPIC EMITTER",
        before: "CREATE KAFKA TOPIC EMITTER node FROM incoming INSTANCES 2 ATTACHED USING \
                 MATERIALIZED STATE rates REQUIRED SKIP",
        after: "TO broker TOPIC 'out' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING \
                codec FLUSH IMMEDIATE;",
    },
];

#[test]
fn every_kind_reads_its_request_between_its_own_clauses_and_its_first_destination() {
    for requester in &REQUESTERS {
        let without = requester.with("");
        let Some(mut expected) = created_model(&without) else {
            panic!("the {} fixture must parse: {without}", requester.kind);
        };
        assert_eq!(expected.memory_request(), None, "{}", requester.kind);

        let with = requester.with("memory REQUEST 256KiB");
        let Some(model) = created_model(&with) else {
            panic!("{with} must parse");
        };
        let place = expected
            .memory_request_mut()
            .unwrap_or_else(|| panic!("{} takes a request", requester.kind));
        *place = Some(MemoryRequest::new(nonzero!(262_144u64)));
        assert_eq!(model, expected, "{with}");
        let statement = parse_statement(&with).unwrap_or_else(|error| panic!("{with}: {error:?}"));
        assert_reads_back_canonically(&statement);
    }
}

#[test]
fn a_request_is_a_positive_whole_number_of_bytes_with_its_unit_written_once_in_its_place() {
    for requester in &REQUESTERS {
        for clause in [
            "MEMORY REQUEST",
            "MEMORY REQUEST 0B",
            "MEMORY REQUEST 0MiB",
            "MEMORY REQUEST 1.5MiB",
            "MEMORY REQUEST 256",
            "MEMORY REQUEST -1MiB",
            "MEMORY REQUEST 20000000000GiB",
            "MEMORY 1MiB",
            "REQUEST 1MiB",
            "MEMORY REQUEST 1MiB MEMORY REQUEST 1MiB",
        ] {
            let statement = requester.with(clause);
            assert!(refused(&statement), "{statement}");
        }
        // After the node's first destination, or after the labels every statement ends with, the
        // clause would read as one of a route or of nothing.
        let Some(statement) = requester.with("").strip_suffix(';').map(str::to_owned) else {
            panic!("every fixture ends its statement");
        };
        let misplaced = format!("{statement} MEMORY REQUEST 1MiB;");
        assert!(refused(&misplaced), "{misplaced}");
    }
    let error = parse_statement("CREATE RELAY node SCHEMA event UNPARAMETRIZED MEMORY REQUEST 0B;")
        .expect_err("a request of nothing says nothing");
    assert!(format!("{error:?}").contains("MEMORY REQUEST"), "{error:?}");
}

#[test]
fn a_kind_without_a_figure_for_one_copy_takes_no_request() {
    let inferencer = |clause: &str| {
        format!(
            "CREATE INFERENCER node FROM incoming USING RESOURCE model VERSION 1 FILE \
             'model.onnx' WORKING MEMORY RELEASED INPUTS {{ 'features' DENSE TENSOR<F32>[2] = \
             input.vector }} OUTPUT SCHEMA {{ 'score' DENSE TENSOR<F32>[1] }} UNPARAMETRIZED \
             {clause} TO out SET value = score FLUSH IMMEDIATE;"
        )
    };
    let hash_map = |clause: &str| {
        format!(
            "CREATE HASH MAP node KEY id FROM RESOURCE rows VERSION 1 PATH 'rows.csv' DECODE \
             USING codec {clause};"
        )
    };
    let parametrizer = |clause: &str| {
        format!(
            "CREATE PARAMETRIZER node SCHEMA tenant TTL 5m MAX BRANCHES 2000 EVICT LRU {clause};"
        )
    };
    let statements: [&dyn Fn(&str) -> String; 3] = [&inferencer, &hash_map, &parametrizer];
    for statement in statements {
        assert!(created_model(&statement("")).is_some(), "{}", statement(""));
        let requesting = statement("MEMORY REQUEST 1MiB");
        assert!(refused(&requesting), "{requesting}");
    }
    assert!(refused("ALTER INFERENCER node SET MEMORY REQUEST 1MiB;"));
    assert!(refused("ALTER INFERENCER node DROP MEMORY REQUEST;"));
}

#[test]
fn an_alter_of_every_kind_sets_and_drops_its_request_beside_its_other_operations() {
    for Requester { kind, .. } in &REQUESTERS {
        for operations in [
            "SET MEMORY REQUEST 256KiB",
            "DROP MEMORY REQUEST",
            "SET MEMORY REQUEST 256KiB, DROP MEMORY REQUEST",
        ] {
            let source = format!("ALTER {kind} node {operations};");
            let statement =
                parse_statement(&source).unwrap_or_else(|error| panic!("{source}: {error:?}"));
            let canonical = statement
                .to_canonical_plexus()
                .unwrap_or_else(|error| panic!("{source} must render: {error:?}"));
            assert_eq!(canonical, source);
        }
        for operations in [
            "SET MEMORY REQUEST",
            "SET MEMORY REQUEST 0B",
            "SET MEMORY REQUEST 1.5MiB",
            "DROP MEMORY REQUEST 1MiB",
            "ADD MEMORY REQUEST 1MiB",
            "DROP MEMORY",
        ] {
            let source = format!("ALTER {kind} node {operations};");
            assert!(refused(&source), "{source}");
        }
    }
}

/// A request stands beside every other change of its statement, whichever of them comes first.
#[test]
fn a_request_changes_with_the_error_arms_of_a_processor_nothing_else_alters() {
    for kind in ["WINDOW PROCESSOR", "CORRELATOR", "WASM PROCESSOR"] {
        for operations in [
            "ADD ON ANY ERROR DROP, SET MEMORY REQUEST 1MiB, ALTER ROUTE TO out DROP ON ERROR 1",
            "DROP MEMORY REQUEST, SET ON ANY ERROR LOG",
        ] {
            let source = format!("ALTER {kind} node {operations};");
            let statement =
                parse_statement(&source).unwrap_or_else(|error| panic!("{source}: {error:?}"));
            assert_reads_back_canonically(&statement);
        }
    }
    let statement = parse_statement("ALTER WINDOW PROCESSOR node DROP MEMORY REQUEST;")
        .unwrap_or_else(|error| panic!("{error:?}"));
    let Statement::AlterWindowProcessor(alter) = statement else {
        panic!("the statement alters a window processor");
    };
    assert_eq!(
        alter.operations,
        [AlterHostProcessorOperation::AlterMemoryRequest {
            alteration: MemoryRequestAlteration::Drop
        }]
    );
}

#[test]
fn completion_offers_the_request_as_one_phrase_and_then_its_size() {
    for requester in &REQUESTERS {
        let prefix = format!("{} ", requester.before);
        let suggestions = suggest_statement(&prefix, prefix.len());
        assert!(
            suggestions.contains(&"MEMORY REQUEST".to_string()),
            "{}: {suggestions:?}",
            requester.kind
        );
        assert_offers_exactly(
            &format!("{} MEMORY REQUEST ", requester.before),
            &["byte_size_literal"],
        );
        let after = format!("{} MEMORY REQUEST 1MiB ", requester.before);
        let suggestions = suggest_statement(&after, after.len());
        assert!(
            !suggestions.contains(&"MEMORY REQUEST".to_string()),
            "{}: {suggestions:?}",
            requester.kind
        );

        for operation in ["SET", "DROP"] {
            let prefix = format!("ALTER {} node {operation} ", requester.kind);
            let suggestions = suggest_statement(&prefix, prefix.len());
            assert!(
                suggestions.contains(&"MEMORY REQUEST".to_string()),
                "{prefix}: {suggestions:?}"
            );
        }
    }
    for operation in ["SET", "DROP"] {
        let prefix = format!("ALTER INFERENCER node {operation} ");
        let suggestions = suggest_statement(&prefix, prefix.len());
        assert!(
            !suggestions.contains(&"MEMORY REQUEST".to_string()),
            "{prefix}: {suggestions:?}"
        );
    }
}
