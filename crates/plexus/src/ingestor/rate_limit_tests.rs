//! The `RATE LIMIT` clause through the composed statement grammar.
//!
//! Layer: test harness.
//!
//! - **Owns.** What a written clause becomes, what the grammar refuses inside one, the alterations
//!   that replace or drop the clauses, and completion inside a clause.
//! - **Depends on.** The composed statement grammar, its completion and canonical Plexus.
//! - **Must not know.** Which entities declare which modes; the generated conformance tests read
//!   that from the declarations.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_models::{
    AlterIngestorOperation, AlterTransportIngestorOperation, Expression, FieldScope,
    IngestorAlteration, IngestorEntity, IngestorInput, KafkaIngestor, KafkaTopicIngestor,
    KafkaTopicIngestorAlteration, Model, RateLimits, Statement,
};

use crate::{
    conformance_support::{assert_offers_exactly, assert_reads_back_canonically, created_model},
    parser_support::ParseFromSourceError,
    statement::parse_statement,
};

/// A `KAFKA TOPIC` ingestor whose body writes `clauses` after its delivery mode.
fn kafka(clauses: &str) -> String {
    format!(
        "CREATE KAFKA TOPIC INGESTOR limited FROM broker TOPIC 'orders' OFFSET BY DOMAIN MODE NO \
         ACK {clauses} ON QUIESCE SUSPEND DECODE USING codec TO events UNPARAMETRIZED FLUSH \
         IMMEDIATE;"
    )
}

fn rate_limits(statement: &str) -> RateLimits {
    let Some(Model::Ingestor(ingestor)) = created_model(statement) else {
        panic!("the grammar refuses {statement}");
    };
    ingestor.input.rate_limits().clone()
}

fn refusal_messages(statement: &str) -> Vec<String> {
    let Err(error) = parse_statement(statement) else {
        panic!("the grammar accepts {statement}");
    };
    let ParseFromSourceError::Parse { diagnostics, .. } = error.current_context() else {
        panic!("expected a parse error for {statement}, got {error:?}");
    };
    diagnostics
        .iter()
        .map(|diagnostic| diagnostic.message.clone())
        .collect()
}

#[test]
fn a_clause_keeps_its_counts_and_period_as_written() {
    let limits = rate_limits(&kafka(
        "RATE LIMIT 16MiB OF payload.bytes PER 1s BURST 64MiB SKIP",
    ));
    let [clause] = limits.clauses() else {
        panic!("one clause: {limits:?}");
    };
    assert_eq!(clause.count.as_str(), "16MiB");
    assert_eq!(clause.period, "1s");
    assert_eq!(clause.burst.as_str(), "64MiB");
    assert_eq!(clause.behavior, nervix_models::RateLimitBehavior::Skip);
    assert_eq!(
        clause.count.units().map(|units| units.get()).ok(),
        Some(16 * 1024 * 1024)
    );
    let Some(Expression::Field(field)) = &clause.measure else {
        panic!("payload.bytes is a field read: {:?}", clause.measure);
    };
    assert_eq!(field.scope, FieldScope::Payload);
    assert_eq!(field.field.as_str(), "bytes");
}

#[test]
fn clauses_keep_their_written_order_and_read_back_canonically() {
    let statement = kafka(
        "RATE LIMIT 4 PER 1s BURST 1 PAUSE RATE LIMIT 60 PER 1m BURST 3 SKIP RATE LIMIT 1KiB OF \
         payload.bytes - (CAST::<U64>(10)) PER 10s BURST 2KiB SKIP",
    );
    let limits = rate_limits(&statement);
    let counts: Vec<_> = limits
        .clauses()
        .iter()
        .map(|clause| (clause.count.as_str(), clause.behavior))
        .collect();
    assert_eq!(
        counts,
        [
            ("4", nervix_models::RateLimitBehavior::Pause),
            ("60", nervix_models::RateLimitBehavior::Skip),
            ("1KiB", nervix_models::RateLimitBehavior::Skip),
        ]
    );
    let parsed = parse_statement(&statement).expect("the statement parses");
    assert_reads_back_canonically(&parsed);
    let canonical = parsed.to_canonical_plexus().expect("the statement renders");
    assert!(
        canonical.contains(
            "MODE NO ACK RATE LIMIT 4 PER 1s BURST 1 PAUSE RATE LIMIT 60 PER 1m BURST 3 SKIP RATE \
             LIMIT 1KiB OF payload.bytes - CAST::<U64>(10) PER 10s BURST 2KiB SKIP ON QUIESCE \
             SUSPEND"
        ),
        "{canonical}"
    );
}

#[test]
fn push_style_sources_keep_their_written_rate_limits() {
    for (kind, body) in [
        (
            "NATS SUBJECT",
            "FROM broker SUBJECT 'events' QUEUE GROUP 'workers' INSTANCES 1",
        ),
        ("REDIS PUBSUB", "FROM broker CHANNEL 'events'"),
        ("WEBSOCKETS CONNECTION", "FROM broker"),
    ] {
        let statement = format!(
            "CREATE {kind} INGESTOR limited {body} MODE NO ACK RATE LIMIT 1 PER 1h BURST 1 SKIP \
             ON QUIESCE DROP DECODE USING codec TO events UNPARAMETRIZED FLUSH IMMEDIATE;"
        );
        let limits = rate_limits(&statement);
        assert_eq!(limits.clauses().len(), 1, "{kind}");
        let parsed = parse_statement(&statement)
            .assured("the clause is supported by this entity's NO ACK declaration");
        assert_reads_back_canonically(&parsed);
    }
}

#[test]
fn push_style_sources_replace_and_drop_their_rate_limits() {
    for (kind, body) in [
        (
            "NATS SUBJECT",
            "FROM broker SUBJECT 'events' QUEUE GROUP 'workers' INSTANCES 1",
        ),
        ("REDIS PUBSUB", "FROM broker CHANNEL 'events'"),
        ("WEBSOCKETS CONNECTION", "FROM broker"),
    ] {
        let statement = format!(
            "CREATE {kind} INGESTOR limited {body} MODE NO ACK ON QUIESCE DROP DECODE USING codec \
             TO events UNPARAMETRIZED FLUSH IMMEDIATE;"
        );
        let Some(Model::Ingestor(mut ingestor)) = created_model(&statement) else {
            panic!("the grammar accepts the push-style ingestor");
        };
        let set = format!("ALTER {kind} INGESTOR limited SET RATE LIMIT 2 PER 1s BURST 2 SKIP;");
        let Ok(Statement::AlterIngestor(set)) = parse_statement(&set) else {
            panic!("the grammar accepts SET RATE LIMIT for the push-style ingestor");
        };
        ingestor
            .apply_alter(&set)
            .assured("the created ingestor declares RATE LIMIT for this mode");
        assert_eq!(ingestor.input.rate_limits().clauses().len(), 1, "{kind}");

        let drop = format!("ALTER {kind} INGESTOR limited DROP RATE LIMIT;");
        let Ok(Statement::AlterIngestor(drop)) = parse_statement(&drop) else {
            panic!("the grammar accepts DROP RATE LIMIT for the push-style ingestor");
        };
        ingestor
            .apply_alter(&drop)
            .assured("the created ingestor declares RATE LIMIT for this mode");
        assert!(ingestor.input.rate_limits().is_empty(), "{kind}");
    }
}

#[test]
fn a_count_or_burst_that_counts_nothing_is_refused_where_it_is_written() {
    for clauses in [
        "RATE LIMIT 0 PER 1s BURST 10 PAUSE",
        "RATE LIMIT 10 PER 1s BURST 0 PAUSE",
        "RATE LIMIT 0KiB PER 1s BURST 10 SKIP",
    ] {
        let messages = refusal_messages(&kafka(clauses));
        assert!(
            messages
                .iter()
                .any(|message| message == "a RATE LIMIT count must be greater than 0"),
            "{clauses}: {messages:?}"
        );
    }
}

#[test]
fn a_clause_needs_its_period_its_burst_and_its_behavior_word() {
    for clauses in [
        "RATE LIMIT 10 BURST 10 PAUSE",
        "RATE LIMIT 10 PER 1s PAUSE",
        "RATE LIMIT PER 1s BURST 10 PAUSE",
        "RATE LIMIT 10 OF PER 1s BURST 10 SKIP",
        "RATE LIMIT 10 PER 1s BURST 10",
        "RATE LIMIT 10 OF payload.bytes PER 1s BURST 10",
    ] {
        assert!(
            parse_statement(&kafka(clauses)).is_err(),
            "{clauses} is refused"
        );
    }
}

#[test]
fn disallowed_pause_is_refused_at_the_pause_word_with_its_entity_reason() {
    for (statement, expected) in [
        (
            "CREATE ZEROMQ PULL INGESTOR z FROM broker MODE NO ACK RATE LIMIT 10 PER 1s BURST 10 \
             PAUSE ON QUIESCE SUSPEND DECODE USING codec TO events UNPARAMETRIZED FLUSH IMMEDIATE;",
            "ZEROMQ PULL ingestors in MODE NO ACK do not support RATE LIMIT PAUSE: A message that \
             was read cannot go back to its sender",
        ),
        (
            "CREATE RABBITMQ QUEUE INGESTOR r FROM broker QUEUE 'q' MODE NO ACK RATE LIMIT 10 PER \
             1s BURST 10 PAUSE ON QUIESCE SUSPEND DECODE USING codec TO events UNPARAMETRIZED \
             FLUSH IMMEDIATE;",
            "RABBITMQ QUEUE ingestors in MODE NO ACK do not support RATE LIMIT PAUSE: In NO ACK \
             the broker deletes a delivery when it sends it, so it cannot take one back",
        ),
        (
            "CREATE NATS SUBJECT INGESTOR n FROM broker SUBJECT 's' QUEUE GROUP 'g' INSTANCES 1 \
             MODE NO ACK RATE LIMIT 10 PER 1s BURST 10 PAUSE ON QUIESCE DROP DECODE USING codec \
             TO events UNPARAMETRIZED FLUSH IMMEDIATE;",
            "NATS SUBJECT ingestors in MODE NO ACK do not support RATE LIMIT PAUSE: The server \
             pushes every message and keeps none",
        ),
        (
            "ALTER ZEROMQ PULL INGESTOR z SET RATE LIMIT 10 PER 1s BURST 10 PAUSE;",
            "ZEROMQ PULL ingestors do not support RATE LIMIT PAUSE: A message that was read \
             cannot go back to its sender",
        ),
    ] {
        let Err(error) = parse_statement(statement) else {
            panic!("the grammar must refuse {statement}");
        };
        let ParseFromSourceError::Parse { diagnostics, .. } = error.current_context() else {
            panic!("expected parse diagnostics for {statement}: {error:?}");
        };
        let pause_offset = statement
            .find("PAUSE")
            .expect("the test statement writes PAUSE");
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| diagnostic.message == expected
                    && diagnostic.span.start == pause_offset),
            "{expected:?} at byte {pause_offset} in {diagnostics:?} for {statement}"
        );
    }
}

#[test]
fn client_producer_accepts_pause_and_skip_and_refuses_batch_payload_measures() {
    for mode in [
        "ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s",
        "ACK PARALLEL MAX 4 ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s",
    ] {
        for behavior in ["PAUSE", "SKIP"] {
            let statement = format!(
                "CREATE CLIENT PRODUCER INGESTOR c FROM SCHEMA s MODE {mode} RATE LIMIT 5 PER 1s \
                 BURST 5 {behavior} ON QUIESCE SUSPEND TO events UNPARAMETRIZED FLUSH IMMEDIATE;"
            );
            let parsed = parse_statement(&statement).unwrap_or_else(|error| {
                panic!("CLIENT PRODUCER should accept {statement}: {error:#}")
            });
            assert_reads_back_canonically(&parsed);
        }
        let count_head =
            format!("CREATE CLIENT PRODUCER INGESTOR c FROM SCHEMA s MODE {mode} RATE LIMIT 5 ");
        assert_offers_exactly(&count_head, &["PER"]);
        let head = format!(
            "CREATE CLIENT PRODUCER INGESTOR c FROM SCHEMA s MODE {mode} RATE LIMIT 5 PER 1s \
             BURST 5 "
        );
        assert_offers_exactly(&head, &["PAUSE", "SKIP"]);
    }

    for alter in [
        "ALTER CLIENT PRODUCER INGESTOR c SET RATE LIMIT 5 PER 1s BURST 5 PAUSE;",
        "ALTER CLIENT PRODUCER INGESTOR c SET RATE LIMIT 5 PER 1s BURST 5 SKIP;",
    ] {
        let parsed = parse_statement(alter).unwrap_or_else(|error| {
            panic!("CLIENT PRODUCER alter should accept {alter}: {error:#}")
        });
        assert_reads_back_canonically(&parsed);
    }

    for (field, measure) in [
        ("rows", "payload.rows"),
        ("bytes", "payload.bytes"),
        ("rows", "payload.rows + CAST::<U64>(1)"),
        ("bytes", "payload.bytes + CAST::<U64>(1)"),
    ] {
        for behavior in ["SKIP", "PAUSE"] {
            let create = format!(
                "CREATE CLIENT PRODUCER INGESTOR c FROM SCHEMA s MODE ACK SEQUENTIAL ACK TIMEOUT \
                 5s RETRY POLICY BACKOFF 100ms MAX 1s RATE LIMIT 5 OF {measure} PER 1s BURST 5 \
                 {behavior} ON QUIESCE SUSPEND TO events UNPARAMETRIZED FLUSH IMMEDIATE;"
            );
            let messages = refusal_messages(&create);
            assert!(
                messages.iter().any(|message| {
                    message.contains(&format!("payload.{field} describes a batch"))
                }),
                "{create}: {messages:?}"
            );
            let alter = format!(
                "ALTER CLIENT PRODUCER INGESTOR c SET RATE LIMIT 5 OF {measure} PER 1s BURST 5 \
                 {behavior};"
            );
            let alter_messages = refusal_messages(&alter);
            assert!(
                alter_messages.iter().any(|message| {
                    message.contains(&format!("payload.{field} describes a batch"))
                }),
                "{alter}: {alter_messages:?}"
            );
        }
    }
}

#[test]
fn completion_walks_a_clause_keyword_by_keyword() {
    let head = "CREATE KAFKA TOPIC INGESTOR limited FROM broker TOPIC 'orders' OFFSET BY DOMAIN \
                MODE NO ACK ";
    assert_offers_exactly(head, &["RATE LIMIT", "ON QUIESCE"]);
    assert_offers_exactly(&format!("{head}RATE LIMIT "), &["rate_limit_count"]);
    assert_offers_exactly(&format!("{head}RATE LIMIT 10 "), &["OF", "PER"]);
    assert_offers_exactly(&format!("{head}RATE LIMIT 10 PER "), &["duration_literal"]);
    assert_offers_exactly(&format!("{head}RATE LIMIT 10 PER 1s "), &["BURST"]);
    assert_offers_exactly(
        &format!("{head}RATE LIMIT 10 PER 1s BURST "),
        &["rate_limit_burst"],
    );
    assert_offers_exactly(
        &format!("{head}RATE LIMIT 10 PER 1s BURST 10 "),
        &["PAUSE", "SKIP"],
    );
    assert_offers_exactly(
        &format!("{head}RATE LIMIT 10 OF payload.bytes PER 1s BURST 10 "),
        &["PAUSE", "SKIP"],
    );
    assert_offers_exactly(
        "CREATE PULSAR TOPIC INGESTOR limited FROM broker TOPIC 'orders' SUBSCRIPTION 'readers' \
         PROVISIONED TYPE SHARED MODE NO ACK RATE LIMIT 10 OF payload.bytes PER 1s BURST 10 ",
        &["PAUSE", "SKIP"],
    );
    assert_offers_exactly(
        "CREATE NATS STREAM INGESTOR limited FROM broker STREAM 'orders' CONSUMER 'readers' MODE \
         ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s RATE LIMIT 10 OF \
         payload.bytes PER 1s BURST 10 ",
        &["PAUSE", "SKIP"],
    );
    assert_offers_exactly(
        "CREATE RABBITMQ QUEUE INGESTOR limited FROM broker QUEUE 'orders' MODE ACK SEQUENTIAL \
         ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s RATE LIMIT 10 OF payload.bytes PER 1s \
         BURST 10 ",
        &["PAUSE", "SKIP"],
    );
    assert_offers_exactly(
        "CREATE RABBITMQ QUEUE INGESTOR limited FROM broker QUEUE 'orders' MODE NO ACK RATE LIMIT \
         10 OF payload.bytes PER 1s BURST 10 ",
        &["SKIP"],
    );
    assert_offers_exactly(
        &format!("{head}RATE LIMIT 10 PER 1s BURST 10 PAUSE "),
        &["RATE LIMIT", "ON QUIESCE"],
    );
    assert_offers_exactly(
        &format!("{head}RATE LIMIT 10 PER 1s BURST 10 SKIP "),
        &["RATE LIMIT", "ON QUIESCE"],
    );
}

/// The operations of `ALTER KAFKA TOPIC INGESTOR limited <operations>`.
fn kafka_operations(operations: &str) -> Vec<AlterTransportIngestorOperation<KafkaTopicIngestor>> {
    let statement = format!("ALTER KAFKA TOPIC INGESTOR limited {operations};");
    let Ok(Statement::AlterIngestor(alter)) = parse_statement(&statement) else {
        panic!("the grammar refuses {statement}");
    };
    let IngestorAlteration::Kafka(KafkaTopicIngestorAlteration::Topic(operations)) =
        alter.alteration
    else {
        panic!("{statement} alters a KAFKA TOPIC ingestor");
    };
    operations
}

#[test]
fn set_rate_limit_replaces_every_clause_and_drop_rate_limit_removes_them() {
    let operations = kafka_operations(
        "SET RATE LIMIT 2 PER 1s BURST 2 PAUSE RATE LIMIT 30 PER 1m BURST 5 SKIP, DROP RATE LIMIT",
    );
    let [set, drop] = operations.as_slice() else {
        panic!("two operations: {operations:?}");
    };
    let AlterTransportIngestorOperation::Ingestor(set) = set else {
        panic!("SET RATE LIMIT is an operation every held ingestor accepts: {set:?}");
    };
    let AlterIngestorOperation::SetRateLimit { limits } = set.as_ref() else {
        panic!("SET RATE LIMIT sets the clauses: {set:?}");
    };
    assert_eq!(limits.clauses().len(), 2);
    assert!(matches!(
        drop,
        AlterTransportIngestorOperation::Ingestor(operation)
            if matches!(operation.as_ref(), AlterIngestorOperation::DropRateLimit)
    ));

    let created = kafka("RATE LIMIT 1 PER 1h BURST 1 PAUSE");
    let Some(Model::Ingestor(mut ingestor)) = created_model(&created) else {
        panic!("the grammar refuses {created}");
    };
    let alter = "ALTER KAFKA TOPIC INGESTOR limited SET RATE LIMIT 2 PER 1s BURST 2 PAUSE RATE \
                 LIMIT 30 PER 1m BURST 5 SKIP;";
    let Ok(Statement::AlterIngestor(alter)) = parse_statement(alter) else {
        panic!("the grammar refuses {alter}");
    };
    ingestor
        .apply_alter(&alter)
        .expect("SET RATE LIMIT applies to a held ingestor");
    let counts: Vec<_> = ingestor
        .input
        .rate_limits()
        .clauses()
        .iter()
        .map(|clause| (clause.count.as_str().to_owned(), clause.behavior))
        .collect();
    assert_eq!(
        counts,
        [
            ("2".to_owned(), nervix_models::RateLimitBehavior::Pause),
            ("30".to_owned(), nervix_models::RateLimitBehavior::Skip),
        ]
    );
    let drop = "ALTER KAFKA TOPIC INGESTOR limited DROP RATE LIMIT;";
    let Ok(Statement::AlterIngestor(drop)) = parse_statement(drop) else {
        panic!("the grammar refuses {drop}");
    };
    ingestor
        .apply_alter(&drop)
        .expect("DROP RATE LIMIT applies to a held ingestor");
    assert!(ingestor.input.rate_limits().is_empty());
    let IngestorInput::Transport(input) = &ingestor.input else {
        panic!("a Kafka ingestor reads a transport");
    };
    let IngestorEntity::Kafka(KafkaIngestor::Topic(_)) = &input.source else {
        panic!("the alteration kept the Kafka topic body");
    };
}

#[test]
fn the_alterations_read_back_canonically() {
    for operations in [
        "SET RATE LIMIT 16MiB OF payload.bytes PER 1s BURST 64MiB PAUSE",
        "SET RATE LIMIT 16MiB OF payload.bytes PER 1s BURST 64MiB SKIP",
        "SET RATE LIMIT 2 PER 1s BURST 2 PAUSE RATE LIMIT 30 PER 1m BURST 5 SKIP",
        "DROP RATE LIMIT",
    ] {
        let statement = format!("ALTER KAFKA TOPIC INGESTOR limited {operations};");
        let parsed = match parse_statement(&statement) {
            Ok(parsed) => parsed,
            Err(error) => panic!("the alteration should parse: {error:#}"),
        };
        assert_reads_back_canonically(&parsed);
    }
}

#[test]
fn kafka_accepts_measured_pause_in_create_and_alter() {
    let created = kafka("RATE LIMIT 1KiB OF payload.bytes PER 1s BURST 2KiB PAUSE");
    let parsed = parse_statement(&created).expect("Kafka accepts measured PAUSE");
    assert_reads_back_canonically(&parsed);
    let limits = rate_limits(&created);
    assert_eq!(limits.clauses().len(), 1);
    assert_eq!(
        limits.clauses()[0].behavior,
        nervix_models::RateLimitBehavior::Pause
    );
    assert!(limits.clauses()[0].measure.is_some());
}

#[test]
fn sqs_accepts_measured_pause_in_create_and_alter() {
    let created = "CREATE SQS QUEUE INGESTOR limited FROM sqs_main QUEUE 'orders' MODE ACK \
                   SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s RATE LIMIT 1KiB OF \
                   payload.bytes PER 1s BURST 2KiB PAUSE ON QUIESCE SUSPEND DECODE USING codec TO \
                   events UNPARAMETRIZED FLUSH IMMEDIATE;";
    let parsed = parse_statement(created).expect("SQS accepts measured PAUSE on CREATE");
    assert_reads_back_canonically(&parsed);
    let limits = rate_limits(created);
    assert_eq!(limits.clauses().len(), 1);
    assert_eq!(
        limits.clauses()[0].behavior,
        nervix_models::RateLimitBehavior::Pause
    );
    assert!(limits.clauses()[0].measure.is_some());

    let altered = "ALTER SQS QUEUE INGESTOR limited SET RATE LIMIT 1KiB OF payload.bytes PER 1s \
                   BURST 2KiB PAUSE;";
    let parsed_alter = parse_statement(altered).expect("SQS accepts measured PAUSE on ALTER");
    assert_reads_back_canonically(&parsed_alter);
}

#[test]
fn rabbitmq_accepts_measured_pause_in_create_and_alter() {
    for mode in [
        "ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s",
        "ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s",
    ] {
        let created = format!(
            "CREATE RABBITMQ QUEUE INGESTOR limited FROM rabbit_main QUEUE 'orders' MODE {mode} \
             RATE LIMIT 1KiB OF payload.bytes PER 1s BURST 2KiB PAUSE ON QUIESCE SUSPEND DECODE \
             USING codec TO events UNPARAMETRIZED FLUSH IMMEDIATE;"
        );
        let parsed = parse_statement(&created)
            .expect("RabbitMQ acknowledged modes accept measured PAUSE on CREATE");
        assert_reads_back_canonically(&parsed);
        let limits = rate_limits(&created);
        assert_eq!(limits.clauses().len(), 1);
        assert_eq!(
            limits.clauses()[0].behavior,
            nervix_models::RateLimitBehavior::Pause
        );
        assert!(limits.clauses()[0].measure.is_some());
    }

    let altered = "ALTER RABBITMQ QUEUE INGESTOR limited SET RATE LIMIT 1KiB OF payload.bytes PER \
                   1s BURST 2KiB PAUSE;";
    let parsed_alter = parse_statement(altered).expect("RabbitMQ accepts measured PAUSE on ALTER");
    assert_reads_back_canonically(&parsed_alter);
}

#[test]
fn a_paced_entity_refuses_the_alterations_by_name() {
    for operation in ["SET RATE LIMIT 10 PER 1s BURST 10 PAUSE", "DROP RATE LIMIT"] {
        let statement = format!("ALTER PROMETHEUS QUERY INGESTOR intake {operation};");
        let messages = refusal_messages(&statement);
        assert!(
            messages.iter().any(|message| message
                == "PROMETHEUS QUERY ingestors read on their EVERY cadence, so they take no RATE \
                    LIMIT"),
            "{statement}: {messages:?}"
        );
    }
}

#[test]
fn push_style_ingestors_can_set_and_drop_a_rate_limit() {
    for entity in ["NATS SUBJECT", "REDIS PUBSUB", "WEBSOCKETS CONNECTION"] {
        for operation in ["SET RATE LIMIT 10 PER 1s BURST 10 SKIP", "DROP RATE LIMIT"] {
            let statement = format!("ALTER {entity} INGESTOR intake {operation};");
            let parsed = match parse_statement(&statement) {
                Ok(parsed) => parsed,
                Err(error) => panic!("{entity} should accept the alteration: {error:#}"),
            };
            assert_reads_back_canonically(&parsed);
        }
    }
}

#[test]
fn completion_offers_the_alterations_for_held_and_throttled_entities() {
    let held = crate::statement::suggest_statement(
        "ALTER RABBITMQ QUEUE INGESTOR intake SET ",
        "ALTER RABBITMQ QUEUE INGESTOR intake SET ".len(),
    );
    assert!(held.iter().any(|item| item == "RATE LIMIT"), "{held:?}");
    let throttled = crate::statement::suggest_statement(
        "ALTER NATS SUBJECT INGESTOR intake SET ",
        "ALTER NATS SUBJECT INGESTOR intake SET ".len(),
    );
    assert!(
        throttled.iter().any(|item| item == "RATE LIMIT"),
        "{throttled:?}"
    );
}
