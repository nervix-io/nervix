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
fn mappings<'src>()
-> impl Parser<'src, &'src [Token], OtelMappings, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Values)
        .ignore_then(value_mappings())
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
            .then(mappings())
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
            .then(mappings())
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
    values_destination(
        client_ref()
            .then(metric_locator())
            .then_ignore(kw(Identifier::Mode))
            .then(metrics_mode())
            .then(mappings())
            .map(|(((client, metric), mode), mappings)| OtelMetricsEmitter {
                client,
                metric,
                mode,
                mappings,
            }),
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
    //! - **Owns.** Parsing and mapping order for every declared OTEL signal field.
    //! - **Depends on.** The composed emitter parser and public field declarations.
    //! - **Must not know.** Registry decisions, OTLP encoding or runtime publication.

    use meticulous::ResultExt as _;
    use nervix_models::{
        ClosedValueField, ConnectorKind, EmitterEntity, EmitterEntityKind,
        OtelAggregationTemporality, OtelEmitter, OtelEmitterEntity, OtelLogsEmitter, OtelMetric,
        OtelMetricKind, OtelMetricsEmitter, defined_names,
    };

    use crate::emitter::parse_create_emitter;

    /// An Export request holds every record it carries while it is sent, so each OTEL emitter
    /// bounds it with its own `BATCH`: a statement without one is refused.
    #[test]
    fn otel_emitters_require_a_batch_clause() {
        for (entity, metric, values) in [
            (
                "LOGS",
                "",
                "'time' = input.event_ts, 'body' = input.message",
            ),
            ("TRACES", "", "'trace_id' = input.trace_id"),
            (
                "METRICS",
                "METRIC 'requests' UNIT '1' GAUGE",
                "'time' = input.event_ts, 'value' = input.value",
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
                .map(|field| format!("'{}' = input.{}", field.key, field.key))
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
            "'time' = input.event_ts, 'body' = input.message",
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
            "'trace_id' = input.trace_id, 'span_id' = input.span_id, 'name' = input.name, \
             'start_time' = input.started_at, 'end_time' = input.finished_at",
            "",
        ))
        .expect("OTEL traces emitter should parse");
        assert!(matches!(
            traces.connector.as_ref(),
            EmitterEntity::Otel(OtelEmitter::Traces(_))
        ));

        let gauge = parse_create_emitter(&otel_emitter(
            "METRIC 'queue.depth' UNIT '1' DESCRIPTION 'Pending work' GAUGE",
            "'time' = input.observed_at, 'value' = input.depth",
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
            "'time' = input.finished_at, 'start_time' = input.started_at, 'value' = input.count",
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
            "'time' = input.observed_at, 'count' = input.count, 'bucket_counts' = \
             input.bucket_counts, 'explicit_bounds' = input.bounds",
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
                "'time' = input.event_ts, 'body' = input.message",
                "RESOURCE {'service.name' = input.service_name}",
            ))
            .is_err()
        );
        assert!(
            parse_create_emitter(
                "CREATE OTEL LOGS EMITTER telemetry FROM telemetry_relay TO otel_main  MODE NO \
                 ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES {'time' = input.event_ts, 'body' = \
                 input.message} BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE ON GENERAL \
                 ERROR LOG;"
            )
            .is_err()
        );
        assert!(
            parse_create_emitter(
                "CREATE OTEL LOGS EMITTER telemetry FROM telemetry_relay TO otel_main  MODE ACK \
                 RETRY POLICY BACKOFF 250ms MAX 30s VALUES {'time' = input.event_ts, 'body' = \
                 input.message} ENCODE USING telemetry_codec BATCH MAX MESSAGES 100 MAX SIZE 1MiB \
                 FLUSH IMMEDIATE;"
            )
            .is_err()
        );
    }
}
