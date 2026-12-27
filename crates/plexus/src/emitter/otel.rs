//! OTEL emitter grammar in Plexus.
//!
//! Layer: language.
//! - **Owns.** The destination body and typed publication grammar of OTEL emitters.
//! - **Depends on.** Shared emitter clauses and this connector's declared entity Models.
//! - **Must not know.** Connector drivers, execution planning or runtime publication.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use super::*;

pub(super) fn otel_temporality_parser<'src>()
-> impl Parser<'src, &'src [Token], OtelAggregationTemporality, extra::Err<ParseError<'src>>> + Clone
{
    choice((
        kw(Identifier::Delta).to(OtelAggregationTemporality::Delta),
        kw(Identifier::Cumulative).to(OtelAggregationTemporality::Cumulative),
    ))
}

pub(super) fn otel_metric_kind_parser<'src>()
-> impl Parser<'src, &'src [Token], OtelMetricKind, extra::Err<ParseError<'src>>> + Clone {
    choice((
        kw(Identifier::Gauge).to(OtelMetricKind::Gauge),
        kw(Identifier::Sum)
            .ignore_then(kw(Identifier::Monotonic).or_not())
            .then(otel_temporality_parser())
            .map(|(monotonic, temporality)| OtelMetricKind::Sum {
                monotonic: monotonic.is_some(),
                temporality,
            }),
        kw(Identifier::Histogram)
            .ignore_then(otel_temporality_parser())
            .map(|temporality| OtelMetricKind::Histogram { temporality }),
    ))
}

pub(super) fn otel_literal_expression(expression: &nervix_models::Expression) -> bool {
    match expression {
        nervix_models::Expression::Literal(_) => true,
        nervix_models::Expression::Array(items) => items.iter().all(otel_literal_expression),
        nervix_models::Expression::Field(_)
        | nervix_models::Expression::Unary { .. }
        | nervix_models::Expression::Binary { .. }
        | nervix_models::Expression::Conversion { .. }
        | nervix_models::Expression::Call { .. }
        | nervix_models::Expression::UdfCall { .. }
        | nervix_models::Expression::If { .. }
        | nervix_models::Expression::Case { .. }
        | nervix_models::Expression::Membership { .. }
        | nervix_models::Expression::Range { .. }
        | nervix_models::Expression::JsonValue { .. }
        | nervix_models::Expression::TryJsonValue { .. }
        | nervix_models::Expression::JsonExists { .. } => false,
    }
}

pub(super) fn otel_resource_values<'src>()
-> impl Parser<'src, &'src [Token], Vec<OtelValueMapping>, extra::Err<ParseError<'src>>> + Clone {
    value_mappings().try_map(|values, span| {
        if values
            .iter()
            .all(|mapping| otel_literal_expression(&mapping.expression))
        {
            Ok(values)
        } else {
            Err(Rich::custom(
                span,
                "OTEL RESOURCE values must be literal expressions",
            ))
        }
    })
}

pub(super) fn otel_scope_parser<'src>()
-> impl Parser<'src, &'src [Token], OtelScope, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Scope)
        .ignore_then(string_lit().labelled("otel_scope_name"))
        .then(
            kw(Identifier::Version)
                .ignore_then(string_lit().labelled("otel_scope_version"))
                .or_not(),
        )
        .map(|(name, version)| OtelScope { name, version })
}
fn metric_locator<'src>()
-> impl Parser<'src, &'src [Token], OtelMetric, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Metric)
        .ignore_then(string_lit().labelled("otel_metric_name"))
        .then_ignore(kw(Identifier::Unit))
        .then(string_lit().labelled("otel_metric_unit"))
        .then(
            kw(Identifier::Description)
                .ignore_then(string_lit().labelled("otel_metric_description"))
                .or_not(),
        )
        .then(otel_metric_kind_parser())
        .map(|(((name, unit), description), kind)| OtelMetric {
            name,
            unit,
            description,
            kind,
        })
        .boxed()
}
fn otel_value_fields(entity: OtelEmitterEntity, shape_index: usize) -> &'static [ClosedValueField] {
    defined_names(ConnectorKind::Otel)
        .values_for(EmitterEntityKind::Otel(entity))
        .assured("every OTEL emitter entity declares its closed VALUES")
        .shapes[shape_index]
        .fields
}

fn mappings<'src>(
    fields: &'static [ClosedValueField],
) -> impl Parser<'src, &'src [Token], OtelMappings, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Values)
        .ignore_then(closed_value_mappings(fields))
        .then(
            kw(Identifier::Attributes)
                .ignore_then(value_mappings())
                .or_not(),
        )
        .then(
            kw(Identifier::Resource)
                .ignore_then(otel_resource_values())
                .or_not(),
        )
        .then(otel_scope_parser().or_not())
        .map(|(((values, attributes), resource), scope)| OtelMappings {
            values,
            attributes: attributes.unwrap_or_default(),
            resource: resource.unwrap_or_default(),
            scope,
        })
        .boxed()
}
pub(super) fn logs_mode<'src>()
-> impl Parser<'src, &'src [Token], OtelLogsPublishingMode, extra::Err<ParseError<'src>>> + Clone {
    request_mode!(OtelLogsPublishingMode, OtelLogsEmitter)
}
pub(super) fn logs_body<'src>()
-> impl Parser<'src, &'src [Token], ParsedDestination<OtelLogsEmitter>, extra::Err<ParseError<'src>>>
+ Clone {
    values_destination(
        client_ref()
            .then_ignore(kw(Identifier::Mode))
            .then(logs_mode())
            .then(mappings(otel_value_fields(OtelEmitterEntity::Logs, 0)))
            .map(|((client, mode), mappings)| OtelLogsEmitter {
                client,
                mode,
                mappings,
            }),
    )
}
pub(super) fn traces_mode<'src>()
-> impl Parser<'src, &'src [Token], OtelTracesPublishingMode, extra::Err<ParseError<'src>>> + Clone
{
    request_mode!(OtelTracesPublishingMode, OtelTracesEmitter)
}
pub(super) fn traces_body<'src>()
-> impl Parser<'src, &'src [Token], ParsedDestination<OtelTracesEmitter>, extra::Err<ParseError<'src>>>
+ Clone {
    values_destination(
        client_ref()
            .then_ignore(kw(Identifier::Mode))
            .then(traces_mode())
            .then(mappings(otel_value_fields(OtelEmitterEntity::Traces, 0)))
            .map(|((client, mode), mappings)| OtelTracesEmitter {
                client,
                mode,
                mappings,
            }),
    )
}
pub(super) fn metrics_mode<'src>()
-> impl Parser<'src, &'src [Token], OtelMetricsPublishingMode, extra::Err<ParseError<'src>>> + Clone
{
    request_mode!(OtelMetricsPublishingMode, OtelMetricsEmitter)
}
pub(super) fn metrics_body<'src>()
-> impl Parser<'src, &'src [Token], ParsedDestination<OtelMetricsEmitter>, extra::Err<ParseError<'src>>>
+ Clone {
    let head = client_ref()
        .then(metric_locator())
        .then_ignore(kw(Identifier::Mode))
        .then(metrics_mode());
    let number_mappings = mappings(otel_value_fields(OtelEmitterEntity::Metrics, 0));
    let histogram_mappings = mappings(otel_value_fields(OtelEmitterEntity::Metrics, 1));
    values_destination(
        custom(move |input| {
            let ((client, metric), mode) = input.parse(head.clone())?;
            let mappings = match metric.kind {
                OtelMetricKind::Gauge | OtelMetricKind::Sum { .. } => {
                    input.parse(number_mappings.clone())?
                }
                OtelMetricKind::Histogram { .. } => input.parse(histogram_mappings.clone())?,
            };
            Ok(OtelMetricsEmitter {
                client,
                metric,
                mode,
                mappings,
            })
        })
        .boxed(),
    )
}

/// `SET ATTRIBUTES { … }`, `SET RESOURCE { … }`, `SET SCOPE '<name>' [VERSION '<version>']`, or the
/// `DROP` of one: the mappings an OpenTelemetry emitter writes besides its `VALUES`.
fn mapping_change<'src>()
-> impl Parser<'src, &'src [Token], OtelMappingChange, extra::Err<ParseError<'src>>> + Clone {
    let attributes = kw(Identifier::Attributes)
        .ignore_then(value_mappings())
        .map(OtelMappingChange::Attributes);
    let resource = kw(Identifier::Resource)
        .ignore_then(otel_resource_values())
        .map(OtelMappingChange::Resource);
    let scope = otel_scope_parser().map(OtelMappingChange::Scope);
    let set = kw(Identifier::Set).ignore_then(choice((attributes, resource, scope)));
    let drop = kw(Identifier::Drop).ignore_then(choice((
        kw(Identifier::Attributes).to(OtelMappingChange::DropAttributes),
        kw(Identifier::Resource).to(OtelMappingChange::DropResource),
        kw(Identifier::Scope).to(OtelMappingChange::DropScope),
    )));
    choice((set, drop)).boxed()
}

/// One of the mappings, or `SET MODE <mode>`: one part of an `OTEL LOGS` body.
pub(super) fn logs_change<'src>()
-> impl Parser<'src, &'src [Token], OtelLogsEmitterChange, extra::Err<ParseError<'src>>> + Clone {
    let publishing = kw_phrase2(Identifier::Set, Identifier::Mode)
        .ignore_then(logs_mode())
        .map(OtelLogsEmitterChange::Mode);
    choice((
        mapping_change().map(OtelLogsEmitterChange::Mappings),
        publishing,
    ))
    .boxed()
}

/// One of the mappings, or `SET MODE <mode>`: one part of an `OTEL TRACES` body.
pub(super) fn traces_change<'src>()
-> impl Parser<'src, &'src [Token], OtelTracesEmitterChange, extra::Err<ParseError<'src>>> + Clone {
    let publishing = kw_phrase2(Identifier::Set, Identifier::Mode)
        .ignore_then(traces_mode())
        .map(OtelTracesEmitterChange::Mode);
    choice((
        mapping_change().map(OtelTracesEmitterChange::Mappings),
        publishing,
    ))
    .boxed()
}

/// `SET METRIC …`, one of the mappings, or `SET MODE <mode>`: one part of an `OTEL METRICS` body.
pub(super) fn metrics_change<'src>()
-> impl Parser<'src, &'src [Token], OtelMetricsEmitterChange, extra::Err<ParseError<'src>>> + Clone
{
    let metric = kw(Identifier::Set)
        .ignore_then(metric_locator())
        .map(OtelMetricsEmitterChange::Metric);
    let publishing = kw_phrase2(Identifier::Set, Identifier::Mode)
        .ignore_then(metrics_mode())
        .map(OtelMetricsEmitterChange::Mode);
    choice((
        metric,
        mapping_change().map(OtelMetricsEmitterChange::Mappings),
        publishing,
    ))
    .boxed()
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks the OTEL declaration grammar")
)]
mod tests {
    //! Layer: test harness.
    //! - **Owns.** Parsing, refusal, completion and mapping order for every declared OTEL signal
    //!   field.
    //! - **Depends on.** The composed emitter parser and public field declarations.
    //! - **Must not know.** Registry decisions, OTLP encoding or runtime publication.

    use meticulous::ResultExt as _;
    use nervix_models::{
        ClosedValueField, ConnectorKind, EmitterEntity, EmitterEntityKind,
        OtelAggregationTemporality, OtelEmitter, OtelEmitterEntity, OtelLogsEmitter, OtelMetric,
        OtelMetricKind, OtelMetricsEmitter, defined_names,
    };
    use strum::IntoEnumIterator as _;

    use crate::{
        emitter::{parse_alter_emitter, parse_create_emitter, suggest_create_emitter},
        lexer::Identifier,
        statement::parse_statement,
    };

    /// Every closed `VALUES` key any connector declares must belong to the shared lexer token set
    /// in exact lower case and stay non-reserved in expressions.
    #[test]
    fn every_declared_closed_value_key_is_a_non_reserved_lexer_token() {
        for connector in ConnectorKind::iter() {
            for values in defined_names(connector).values {
                for shape in values.shapes {
                    for field in shape.fields {
                        let iden = field.key.parse::<Identifier>().unwrap_or_else(|error| {
                            panic!(
                                "{connector:?} {} {} declares closed VALUES key '{}' which is not \
                                 an Identifier token: {error}",
                                values.entity, shape.shape, field.key
                            )
                        });
                        assert_eq!(
                            <&'static str>::from(iden).to_ascii_lowercase(),
                            field.key,
                            "declared closed VALUES key '{}' must be exact lower case",
                            field.key
                        );
                        assert!(
                            !iden.is_expression_keyword(),
                            "closed VALUES key '{}' must remain usable as an expression term",
                            field.key
                        );
                    }
                }
            }
        }
    }

    /// An Export request holds every record it carries while it is sent, so each OTEL emitter
    /// bounds it with its own `BATCH`: a statement without one is refused.
    #[test]
    fn otel_emitters_require_a_batch_clause() {
        for (entity, metric, values) in [
            ("LOGS", "", "time = input.event_ts, body = input.message"),
            ("TRACES", "", "trace_id = input.trace_id"),
            (
                "METRICS",
                "METRIC 'requests' UNIT '1' GAUGE",
                "time = input.event_ts, value = input.value",
            ),
        ] {
            let statement = |batch: &str| {
                format!(
                    "CREATE OTEL {entity} EMITTER telemetry FROM events TO collector {metric} \
                     MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES {{{values}}} {batch} \
                     FLUSH IMMEDIATE;"
                )
            };
            let error = parse_create_emitter(&statement(""))
                .expect_err("an OTEL emitter without BATCH is refused");
            assert!(
                format!("{error:?}").contains("BATCH"),
                "{entity}: {error:?}"
            );
            let parsed = parse_create_emitter(&statement("BATCH MAX MESSAGES 100 MAX SIZE 1MiB"))
                .assured("a batched OTEL emitter parses");
            assert!(parsed.batch.is_some(), "{entity}");
        }
    }

    #[test]
    fn every_declared_otel_value_key_parses_and_keeps_its_written_order() {
        struct Shape {
            signal: &'static str,
            metric: &'static str,
            fields: &'static [ClosedValueField],
        }
        let otel_names = defined_names(ConnectorKind::Otel);
        let logs_fields = otel_names
            .values_for(EmitterEntityKind::Otel(OtelEmitterEntity::Logs))
            .expect("OTEL LOGS declares its closed VALUES")
            .shape("LOGS")
            .expect("OTEL LOGS declares its LOGS shape")
            .fields;
        let traces_fields = otel_names
            .values_for(EmitterEntityKind::Otel(OtelEmitterEntity::Traces))
            .expect("OTEL TRACES declares its closed VALUES")
            .shape("TRACES")
            .expect("OTEL TRACES declares its TRACES shape")
            .fields;
        let metrics_values = otel_names
            .values_for(EmitterEntityKind::Otel(OtelEmitterEntity::Metrics))
            .expect("OTEL METRICS declares its closed VALUES");
        let number_fields = metrics_values
            .shape("GAUGE / SUM")
            .expect("OTEL METRICS declares its GAUGE / SUM shape")
            .fields;
        let histogram_fields = metrics_values
            .shape("HISTOGRAM")
            .expect("OTEL METRICS declares its HISTOGRAM shape")
            .fields;
        let shapes = [
            Shape {
                signal: "LOGS",
                metric: "",
                fields: logs_fields,
            },
            Shape {
                signal: "TRACES",
                metric: "",
                fields: traces_fields,
            },
            Shape {
                signal: "METRICS",
                metric: "METRIC 'events' UNIT '1' GAUGE",
                fields: number_fields,
            },
            Shape {
                signal: "METRICS",
                metric: "METRIC 'events' UNIT '1' SUM MONOTONIC DELTA",
                fields: number_fields,
            },
            Shape {
                signal: "METRICS",
                metric: "METRIC 'events' UNIT '1' HISTOGRAM CUMULATIVE",
                fields: histogram_fields,
            },
        ];
        for Shape {
            signal,
            metric,
            fields,
        } in shapes
        {
            let values: Vec<_> = fields
                .iter()
                .map(|field| format!("{} = input.{}", field.key, field.key))
                .collect();
            let text = format!(
                "CREATE OTEL {signal} EMITTER outgoing FROM events TO collector {metric} MODE ACK \
                 RETRY POLICY BACKOFF 1s MAX 30s VALUES {{ {} }} ATTRIBUTES {{'nested' = [true, \
                 false]}} RESOURCE {{'service.name' = 'nervix'}} SCOPE 'nervix' VERSION '1' BATCH \
                 MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;",
                values.join(", ")
            );
            let emitter = parse_create_emitter(&text)
                .assured("every declared signal field belongs to its VALUES grammar");
            let nervix_models::EmitterEntity::Otel(connector) = emitter.connector.as_ref() else {
                panic!("the selected OTEL grammar produces its connector");
            };
            let keys: Vec<_> = connector
                .mappings()
                .values
                .iter()
                .map(|mapping| mapping.column.as_str())
                .collect();
            let expected: Vec<_> = fields.iter().map(|field| field.key).collect();
            assert_eq!(keys, expected);
        }
    }

    fn otel_emitter(signal: &str, values: &str, tail: &str) -> String {
        let (entity, option) = match signal {
            "LOGS" | "TRACES" => (signal, ""),
            _ => ("METRICS", signal),
        };
        format!(
            "CREATE OTEL {entity} EMITTER telemetry FROM telemetry_relay TO otel_main {option} \
             MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES {{{values}}} {tail} BATCH MAX \
             MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;"
        )
    }

    #[test]
    fn parses_otel_logs_traces_and_metric_shapes() {
        let logs = parse_create_emitter(&otel_emitter(
            "LOGS",
            "time = input.event_ts, body = input.message",
            "ATTRIBUTES {'service.instance.id' = input.instance_id} RESOURCE {'service.name' = \
             'checkout'} SCOPE 'nervix/audit' VERSION '1.0'",
        ))
        .expect("OTEL logs emitter should parse");
        let EmitterEntity::Otel(OtelEmitter::Logs(OtelLogsEmitter { mappings, .. })) =
            logs.connector.as_ref()
        else {
            panic!("expected OTEL logs emitter");
        };
        assert_eq!(mappings.attributes.len(), 1);
        assert_eq!(mappings.resource.len(), 1);
        assert_eq!(
            mappings.scope.as_ref().map(|scope| scope.name.as_str()),
            Some("nervix/audit")
        );

        let traces = parse_create_emitter(&otel_emitter(
            "TRACES",
            "trace_id = input.trace_id, span_id = input.span_id, name = input.name, start_time = \
             input.started_at, end_time = input.finished_at",
            "",
        ))
        .expect("OTEL traces emitter should parse");
        assert!(matches!(
            traces.connector.as_ref(),
            EmitterEntity::Otel(OtelEmitter::Traces(_))
        ));

        let gauge = parse_create_emitter(&otel_emitter(
            "METRIC 'queue.depth' UNIT '1' DESCRIPTION 'Pending work' GAUGE",
            "time = input.observed_at, value = input.depth",
            "",
        ))
        .expect("OTEL gauge emitter should parse");
        assert!(matches!(
            gauge.connector.as_ref(),
            EmitterEntity::Otel(OtelEmitter::Metrics(OtelMetricsEmitter {
                metric: OtelMetric {
                    kind: OtelMetricKind::Gauge,
                    ..
                },
                ..
            }))
        ));

        let sum = parse_create_emitter(&otel_emitter(
            "METRIC 'http.requests' UNIT '1' SUM MONOTONIC DELTA",
            "time = input.finished_at, start_time = input.started_at, value = input.count",
            "",
        ))
        .expect("OTEL sum emitter should parse");
        assert!(matches!(
            sum.connector.as_ref(),
            EmitterEntity::Otel(OtelEmitter::Metrics(OtelMetricsEmitter {
                metric: OtelMetric {
                    kind: OtelMetricKind::Sum {
                        monotonic: true,
                        temporality: OtelAggregationTemporality::Delta,
                    },
                    ..
                },
                ..
            }))
        ));

        let histogram = parse_create_emitter(&otel_emitter(
            "METRIC 'http.duration' UNIT 'ms' HISTOGRAM CUMULATIVE",
            "time = input.observed_at, count = input.count, bucket_counts = input.bucket_counts, \
             explicit_bounds = input.bounds",
            "",
        ))
        .expect("OTEL histogram emitter should parse");
        assert!(matches!(
            histogram.connector.as_ref(),
            EmitterEntity::Otel(OtelEmitter::Metrics(OtelMetricsEmitter {
                metric: OtelMetric {
                    kind: OtelMetricKind::Histogram {
                        temporality: OtelAggregationTemporality::Cumulative,
                    },
                    ..
                },
                ..
            }))
        ));
    }

    #[test]
    fn rejects_invalid_otel_emitter_clause_surfaces() {
        assert!(
            parse_create_emitter(
                "CREATE OTEL LOGS EMITTER telemetry FROM telemetry_relay TO otel_main  MODE ACK \
                 RETRY POLICY BACKOFF 250ms MAX 30s BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH \
                 IMMEDIATE;"
            )
            .is_err()
        );
        assert!(
            parse_create_emitter(&otel_emitter(
                "LOGS",
                "time = input.event_ts, body = input.message",
                "RESOURCE {'service.name' = input.service_name}",
            ))
            .is_err()
        );
        assert!(
            parse_create_emitter(
                "CREATE OTEL LOGS EMITTER telemetry FROM telemetry_relay TO otel_main  MODE NO \
                 ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES {time = input.event_ts, body = \
                 input.message} BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE ON GENERAL \
                 ERROR LOG;"
            )
            .is_err()
        );
        assert!(
            parse_create_emitter(
                "CREATE OTEL LOGS EMITTER telemetry FROM telemetry_relay TO otel_main  MODE ACK \
                 RETRY POLICY BACKOFF 250ms MAX 30s VALUES {time = input.event_ts, body = \
                 input.message} ENCODE USING telemetry_codec BATCH MAX MESSAGES 100 MAX SIZE 1MiB \
                 FLUSH IMMEDIATE;"
            )
            .is_err()
        );
    }

    #[test]
    fn refuses_wrong_case_quoted_duplicate_and_cross_signal_otel_values_at_the_key() {
        for (signal, values, bad_token, expected_fragment) in [
            ("LOGS", "'time' = input.event_ts", "'time'", "time"),
            ("LOGS", "TIME = input.event_ts", "TIME", "time"),
            (
                "LOGS",
                "parent_span_id = input.span_id",
                "parent_span_id",
                "severity_text",
            ),
            (
                "LOGS",
                "time = input.event_ts, time = input.other",
                "time = input.other",
                "duplicate VALUES key 'time'",
            ),
            (
                "TRACES",
                "severity_text = input.level",
                "severity_text",
                "trace_id",
            ),
            (
                "METRIC 'm' UNIT '1' GAUGE",
                "count = input.c",
                "count",
                "value",
            ),
            (
                "METRIC 'm' UNIT '1' HISTOGRAM CUMULATIVE",
                "value = input.v",
                "value",
                "bucket_counts",
            ),
        ] {
            let source = otel_emitter(signal, values, "");
            let error = parse_create_emitter(&source)
                .expect_err(&format!("expected refusal for {signal}: {values}"));
            let diagnostic = error
                .current_context()
                .diagnostics()
                .first()
                .expect("parse rejection carries a diagnostic");
            assert!(
                diagnostic.message.contains(expected_fragment),
                "{signal} ({values}): expected '{expected_fragment}' in '{}'",
                diagnostic.message
            );
            let bad_slice = &source[diagnostic.span.clone()];
            assert!(
                bad_token.starts_with(bad_slice) && !bad_slice.is_empty(),
                "{signal} ({values}): expected span on '{bad_token}', got '{bad_slice}'"
            );
        }

        // ALTER ... SET TO enforces the same closed VALUES grammar.
        assert!(
            parse_alter_emitter(
                "ALTER OTEL LOGS EMITTER telemetry SET TO otel_main MODE ACK RETRY POLICY BACKOFF \
                 250ms MAX 30s VALUES { 'time' = input.event_ts };"
            )
            .is_err()
        );
        assert!(
            parse_alter_emitter(
                "ALTER OTEL LOGS EMITTER telemetry SET TO otel_main MODE ACK RETRY POLICY BACKOFF \
                 250ms MAX 30s VALUES { time = input.event_ts, body = input.message };"
            )
            .is_ok()
        );
    }

    #[test]
    fn otel_values_completion_offers_only_remaining_declared_keys() {
        let logs_open = "CREATE OTEL LOGS EMITTER e FROM events TO collector MODE ACK RETRY \
                         POLICY BACKOFF 1s MAX 5s VALUES { ";
        let logs_suggestions = suggest_create_emitter(logs_open, logs_open.len());
        assert_eq!(
            logs_suggestions,
            vec![
                "body",
                "severity_number",
                "severity_text",
                "span_id",
                "time",
                "trace_id",
            ]
        );

        let logs_after_time = "CREATE OTEL LOGS EMITTER e FROM events TO collector MODE ACK RETRY \
                               POLICY BACKOFF 1s MAX 5s VALUES { time = input.ts, ";
        let remaining = suggest_create_emitter(logs_after_time, logs_after_time.len());
        assert!(!remaining.contains(&"time".to_owned()), "{remaining:?}");
        assert!(remaining.contains(&"body".to_owned()), "{remaining:?}");
        assert!(remaining.contains(&"}".to_owned()), "{remaining:?}");

        let gauge_open = "CREATE OTEL METRICS EMITTER e FROM events TO collector METRIC 'm' UNIT \
                          '1' GAUGE MODE ACK RETRY POLICY BACKOFF 1s MAX 5s VALUES { ";
        assert_eq!(
            suggest_create_emitter(gauge_open, gauge_open.len()),
            vec!["start_time", "time", "value"]
        );

        let hist_open = "CREATE OTEL METRICS EMITTER e FROM events TO collector METRIC 'm' UNIT \
                         '1' HISTOGRAM CUMULATIVE MODE ACK RETRY POLICY BACKOFF 1s MAX 5s VALUES \
                         { ";
        assert_eq!(
            suggest_create_emitter(hist_open, hist_open.len()),
            vec![
                "bucket_counts",
                "count",
                "explicit_bounds",
                "max",
                "min",
                "start_time",
                "sum",
                "time",
            ]
        );
    }

    #[test]
    fn new_otel_value_tokens_stay_usable_as_entity_schema_field_and_call_names() {
        let names = [
            "severity_text",
            "severity_number",
            "trace_id",
            "span_id",
            "parent_span_id",
            "name",
            "kind",
            "start_time",
            "end_time",
            "status_code",
            "status_message",
            "value",
            "count",
            "bucket_counts",
            "explicit_bounds",
        ];
        let schema_fields: Vec<_> = names.iter().map(|n| format!("{n} STRING")).collect();
        let schema_stmt = format!("CREATE SCHEMA name ({});", schema_fields.join(", "));
        assert!(
            parse_statement(&schema_stmt).is_ok(),
            "schema using new tokens must parse: {schema_stmt}"
        );
        for entity_name in names {
            let relay_stmt = format!("CREATE RELAY {entity_name} SCHEMA name UNPARAMETRIZED;");
            assert!(
                parse_statement(&relay_stmt).is_ok(),
                "entity named '{entity_name}' must parse: {relay_stmt}"
            );
        }
        let window_stmt = "CREATE WINDOW PROCESSOR value FROM count WIDTH 10s DURATION STEP 5s \
                           DURATION MAX STATE SIZE 1MiB PARAMETRIZED BY kind TO name SET count = \
                           COUNT(input.value), sum = SUM(input.value), min = MIN(input.value), \
                           max = MAX(input.value), trace_id = FIRST(input.trace_id), span_id = \
                           LAST(input.span_id);";
        assert!(
            parse_statement(window_stmt).is_ok(),
            "window using new tokens as names and aggregates must parse"
        );
    }
}
