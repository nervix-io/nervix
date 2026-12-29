//! SNOWFLAKE emitter grammar in Plexus.
//!
//! Layer: language.
//! - **Owns.** The destination body and typed publication grammar of SNOWFLAKE emitters.
//! - **Depends on.** Shared emitter clauses and this connector's declared entity Models.
//! - **Must not know.** Connector drivers, execution planning or runtime publication.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use super::*;

pub(super) fn mode<'src>()
-> impl Parser<'src, &'src [Token], SnowflakeTablePublishingMode, extra::Err<ParseError<'src>>> + Clone
{
    request_mode!(SnowflakeTablePublishingMode, SnowflakeTableEmitter)
}
pub(super) fn table_body<'src>() -> impl Parser<
    'src,
    &'src [Token],
    ParsedDestination<SnowflakeTableEmitter>,
    extra::Err<ParseError<'src>>,
> + Clone {
    values_destination(
        client_ref()
            .then_ignore(kw(Identifier::Table))
            .then(external_name::<SnowflakeTableName>())
            .then_ignore(kw(Identifier::Mode))
            .then(mode())
            .then_ignore(kw(Identifier::Values))
            .then(value_mappings())
            .map(|(((client, table), mode), values)| SnowflakeTableEmitter {
                client,
                table,
                mode,
                values,
            }),
    )
}

/// `SET TABLE '<name>'` or `SET MODE <mode>`: one part of a `SNOWFLAKE TABLE` body.
pub(super) fn change<'src>()
-> impl Parser<'src, &'src [Token], SnowflakeTableEmitterChange, extra::Err<ParseError<'src>>> + Clone
{
    let locator = kw(Identifier::Table)
        .ignore_then(external_name::<SnowflakeTableName>())
        .map(SnowflakeTableEmitterChange::Table);
    let publishing = kw(Identifier::Mode)
        .ignore_then(mode())
        .map(SnowflakeTableEmitterChange::Mode);
    kw(Identifier::Set)
        .ignore_then(choice((locator, publishing)))
        .boxed()
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::{
        ClientName, EmitterBody, EmitterEntity, EmitterRetryPolicy, FlushPolicy, Model,
        RetryPolicy, SnowflakeEmitter, SnowflakeTableEmitter, SnowflakeTableName,
        SnowflakeTablePublishingMode, SnowflakeValueMapping,
    };

    use crate::{
        conformance_support::{assert_reads_back_canonically, created_model, refused},
        emitter::suggest_create_emitter,
        statement::parse_statement,
    };

    /// An emitter of one column that writes to `table` and ends its mode with `policy`.
    fn emitter(table: &str, policy: &str) -> String {
        format!(
            "CREATE SNOWFLAKE TABLE EMITTER archive FROM readings TO writer TABLE '{table}' MODE \
             ACK RETRY POLICY BACKOFF 250ms MAX 30s {policy} VALUES {{ 'Device' = input.device_id \
             }} BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE;"
        )
    }

    #[test]
    fn the_documented_emitter_is_read_as_it_is_written() {
        let source = "
            CREATE SNOWFLAKE TABLE EMITTER archive_readings
              FROM readings
              TO readings_writer TABLE 'Measurements'
                MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
                VALUES { 'Device' = input.device_id, 'Value' = input.temperature }
              BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
              FLUSH EACH 1s MAX BATCH SIZE 1MiB;
        ";
        let Some(Model::Emitter(emitter)) = created_model(source) else {
            panic!("the documented emitter parses");
        };
        let column = |name: &str, expression: &str| SnowflakeValueMapping {
            column: name.to_owned(),
            expression: crate::parse_expression(expression)
                .assured("the fixture expression is valid"),
        };
        assert_eq!(
            *emitter.connector,
            EmitterEntity::Snowflake(SnowflakeEmitter::Table(SnowflakeTableEmitter {
                mode: SnowflakeTablePublishingMode::Ack {
                    retry_policy: EmitterRetryPolicy {
                        pacing: RetryPolicy {
                            backoff: "250ms".to_owned(),
                            max_backoff: "30s".to_owned(),
                        },
                        give_up_after: None,
                        lost_in_flight: None,
                    },
                },
                client: ClientName::parse("readings_writer").assured("the name is valid"),
                table: SnowflakeTableName::parse("Measurements").assured("the name is valid"),
                values: vec![
                    column("Device", "input.device_id"),
                    column("Value", "input.temperature"),
                ],
            }))
        );
        assert_eq!(emitter.body, EmitterBody::Values);
        let batch = emitter.batch.assured("the emitter writes its BATCH clause");
        assert_eq!(batch.max_messages.get().get(), 1000);
        assert_eq!(batch.max_size.bytes().get(), 512 * 1024);
        assert_eq!(
            emitter.flush_policy,
            FlushPolicy::Each {
                interval: "1s".to_owned(),
                max_batch_size: "1MiB".to_owned(),
            }
        );
    }

    #[test]
    fn a_name_keeps_its_spelling() {
        for table in [
            "Measurements",
            "sales.Orders",
            "of \"today\" only",
            "\u{c4}pfel \u{1f34e}",
        ] {
            let source = emitter(table, "");
            let statement = parse_statement(&source).assured("the table name is one Snowflake has");
            assert_reads_back_canonically(&statement);
            let Some(Model::Emitter(created)) = created_model(&source) else {
                panic!("the emitter parses: {source}");
            };
            let EmitterEntity::Snowflake(SnowflakeEmitter::Table(destination)) = *created.connector
            else {
                panic!("the statement creates a Snowflake table emitter");
            };
            assert_eq!(destination.table.as_str(), table);
        }
        let longest = "n".repeat(255);
        assert!(!refused(&emitter(&longest, "")));
        for table in ["", "\"\"", "a\"\"b", "a\\\"b", &format!("{longest}n")] {
            assert!(refused(&emitter(table, "")), "{table:?}");
        }
    }

    #[test]
    fn an_insert_waits_for_its_answer_and_breaks_nowhere_partway() {
        assert!(!refused(&emitter("Measurements", "GIVE UP AFTER 10m")));
        for policy in [
            "ON LOST IN FLIGHT RESEND",
            "ON CONFLICT DO NOTHING",
            "ENCODE USING readings_codec",
        ] {
            assert!(refused(&emitter("Measurements", policy)), "{policy}");
        }
        let whole = emitter("Measurements", "");
        for (clause, replacement) in [
            ("MODE ACK", "MODE NO ACK"),
            ("VALUES { 'Device' = input.device_id }", "VALUES { }"),
            ("FLUSH IMMEDIATE", ""),
            ("TABLE 'Measurements'", ""),
            ("TABLE 'Measurements'", "TABLE Measurements"),
        ] {
            assert!(whole.contains(clause), "{clause}");
            let changed = whole.replacen(clause, replacement, 1);
            assert!(refused(&changed), "{changed}");
        }

        let head = "CREATE SNOWFLAKE TABLE EMITTER archive FROM readings TO writer TABLE \
                    'Measurements' MODE ";
        let modes = suggest_create_emitter(head, head.len());
        assert_eq!(modes, ["ACK"]);
        let paced = format!("{head}ACK RETRY POLICY BACKOFF 250ms MAX 30s ");
        let mut offered = suggest_create_emitter(&paced, paced.len());
        offered.sort();
        assert_eq!(offered, ["GIVE UP AFTER", "VALUES"]);
    }

    #[test]
    fn its_table_mode_and_values_are_changed_one_at_a_time() {
        for change in [
            "SET TABLE 'Archive of 2026'",
            "SET MODE ACK RETRY POLICY BACKOFF 1s MAX 1m GIVE UP AFTER 10m",
            "SET VALUES { 'Device' = input.device_id }",
        ] {
            let source = format!("ALTER SNOWFLAKE TABLE EMITTER archive {change};");
            let statement = parse_statement(&source).assured("the change parses");
            assert_reads_back_canonically(&statement);
        }
        for change in ["SET TABLE ''", "DROP TABLE", "SET ON LOST IN FLIGHT FAIL"] {
            let source = format!("ALTER SNOWFLAKE TABLE EMITTER archive {change};");
            assert!(refused(&source), "{source}");
        }
    }
}
