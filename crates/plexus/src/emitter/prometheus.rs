//! PROMETHEUS emitter grammar in Plexus.
//!
//! Layer: language.
//! - **Owns.** The destination body and alteration grammar of `PROMETHEUS EXPOSITION EMITTER`.
//! - **Depends on.** Shared emitter clauses and this connector's declared entity Models.
//! - **Must not know.** Connector drivers, execution planning or runtime exposition.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use super::*;

fn metric_clause<'src>()
-> impl Parser<'src, &'src [Token], PrometheusExpositionMetric, extra::Err<ParseError<'src>>> + Clone
{
    kw(Identifier::Metric)
        .ignore_then(external_name::<PrometheusMetricName>())
        .then(
            kw(Identifier::Help)
                .ignore_then(string_lit().labelled("prometheus_metric_help").try_map(
                    |text, span| {
                        if text.is_empty() {
                            Err(Rich::custom(
                                span,
                                "Prometheus metric HELP must not be empty",
                            ))
                        } else {
                            Ok(text)
                        }
                    },
                ))
                .or_not(),
        )
        .then(choice((
            kw(Identifier::Counter).to(PrometheusMetricKind::Counter),
            kw(Identifier::Gauge).to(PrometheusMetricKind::Gauge),
        )))
        .map(|((name, help), kind)| PrometheusExpositionMetric { name, help, kind })
        .boxed()
}

fn max_series_clause<'src>()
-> impl Parser<'src, &'src [Token], std::num::NonZeroU64, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase2(Identifier::Max, Identifier::Series)
        .ignore_then(nonzero_u64_value(
            "max_series",
            "MAX SERIES must be greater than 0",
        ))
        .boxed()
}

fn label_mapping<'src>()
-> impl Parser<'src, &'src [Token], EmitterValueMapping, extra::Err<ParseError<'src>>> + Clone {
    external_name::<PrometheusLabelName>()
        .then_ignore(tok(Token::Eq))
        .then(value_mapping_expression())
        .map(|(column, expression)| EmitterValueMapping {
            column: column.as_str().to_owned(),
            expression,
        })
}

fn label_mappings<'src>()
-> impl Parser<'src, &'src [Token], Vec<EmitterValueMapping>, extra::Err<ParseError<'src>>> + Clone
{
    label_mapping()
        .separated_by(tok(Token::Comma))
        .at_least(1)
        .allow_trailing()
        .collect::<Vec<_>>()
        .delimited_by(tok(Token::LBrace), tok(Token::RBrace))
}

fn exposition_value_fields() -> &'static [ClosedValueField] {
    defined_names(ConnectorKind::Prometheus)
        .values_for(EmitterEntityKind::Prometheus(
            PrometheusEmitterEntity::Exposition,
        ))
        .assured("PROMETHEUS EXPOSITION EMITTER declares its closed VALUES")
        .shapes[0]
        .fields
}

pub(super) fn exposition_body<'src>() -> impl Parser<
    'src,
    &'src [Token],
    ParsedDestination<PrometheusExpositionEmitter>,
    extra::Err<ParseError<'src>>,
> + Clone {
    values_destination(
        endpoint_ref()
            .then(metric_clause())
            .then(max_series_clause())
            .then_ignore(kw(Identifier::Values))
            .then(closed_value_mappings(exposition_value_fields()))
            .then(
                kw(Identifier::Labels)
                    .ignore_then(label_mappings())
                    .or_not(),
            )
            .map(|((((endpoint, metric), max_series), values), labels)| {
                PrometheusExpositionEmitter {
                    endpoint,
                    metric,
                    max_series,
                    values,
                    labels: labels.unwrap_or_default(),
                }
            }),
    )
}

/// `SET METRIC …`, `SET MAX SERIES <n>`, `SET VALUES { … }`, `SET LABELS { … }`, or `DROP LABELS`.
pub(super) fn change<'src>()
-> impl Parser<'src, &'src [Token], PrometheusExpositionEmitterChange, extra::Err<ParseError<'src>>>
+ Clone {
    let metric = metric_clause().map(PrometheusExpositionEmitterChange::Metric);
    let max_series = max_series_clause().map(PrometheusExpositionEmitterChange::MaxSeries);
    let values = kw(Identifier::Values)
        .ignore_then(closed_value_mappings(exposition_value_fields()))
        .map(PrometheusExpositionEmitterChange::Values);
    let labels = kw(Identifier::Labels)
        .ignore_then(label_mappings())
        .map(PrometheusExpositionEmitterChange::Labels);
    let set = kw(Identifier::Set).ignore_then(choice((metric, max_series, values, labels)));
    let drop_labels = kw_phrase2(Identifier::Drop, Identifier::Labels)
        .to(PrometheusExpositionEmitterChange::DropLabels);
    choice((set, drop_labels)).boxed()
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::{
        EmitterEntity, EmitterPublishing, Model, PrometheusEmitter, PrometheusExpositionEmitter,
        PrometheusMetricKind,
    };

    use crate::{
        conformance_support::{assert_reads_back_canonically, created_model, refused},
        emitter::{parse_alter_emitter, parse_create_emitter, suggest_create_emitter},
        statement::parse_statement,
    };

    fn created_exposition(source: &str) -> PrometheusExpositionEmitter {
        let Some(Model::Emitter(emitter)) = created_model(source) else {
            panic!("expected PROMETHEUS EXPOSITION EMITTER to parse: {source}");
        };
        assert_eq!(emitter.connector.publishing(), EmitterPublishing::None);
        let EmitterEntity::Prometheus(PrometheusEmitter::Exposition(destination)) =
            *emitter.connector
        else {
            panic!("expected PrometheusExpositionEmitter");
        };
        destination
    }

    #[test]
    fn parses_counter_and_gauge_exposition_emitters_and_round_trips() {
        for source in [
            "CREATE PROMETHEUS EXPOSITION EMITTER orders_total FROM orders TO orders_metrics \
             METRIC 'orders_total' HELP 'Completed orders' COUNTER MAX SERIES 10000 VALUES { \
             value = 1 } LABELS { 'region' = input.region, 'status' = input.status } FLUSH \
             IMMEDIATE ON REJECTED ERROR LOG;",
            "CREATE PROMETHEUS EXPOSITION EMITTER queue_depth FROM orders TO orders_metrics \
             METRIC 'queue_depth' GAUGE MAX SERIES 64 VALUES { value = input.depth } FLUSH \
             IMMEDIATE;",
        ] {
            let statement = parse_statement(source).assured("exposition emitter parses");
            assert_reads_back_canonically(&statement);
        }

        let alter = parse_statement(
            "ALTER PROMETHEUS EXPOSITION EMITTER orders_total SET VALUES { value = input.count };",
        )
        .assured("exposition ALTER SET VALUES parses");
        assert_reads_back_canonically(&alter);

        let counter = created_exposition(
            "CREATE PROMETHEUS EXPOSITION EMITTER orders_total FROM orders TO orders_metrics \
             METRIC 'orders_total' HELP 'Completed orders' COUNTER MAX SERIES 10000 VALUES { \
             value = 1 } LABELS { 'region' = input.region } FLUSH IMMEDIATE;",
        );
        assert_eq!(counter.endpoint.as_str(), "orders_metrics");
        assert_eq!(counter.metric.name.as_str(), "orders_total");
        assert_eq!(counter.metric.help.as_deref(), Some("Completed orders"));
        assert_eq!(counter.metric.kind, PrometheusMetricKind::Counter);
        assert_eq!(counter.max_series.get(), 10_000);
        assert_eq!(counter.labels.len(), 1);
        assert_eq!(counter.labels[0].column, "region");
    }

    #[test]
    fn refuses_mode_instances_empty_help_and_invalid_or_reserved_names() {
        for source in [
            // MODE is refused
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' COUNTER MAX \
             SERIES 10 MODE NO ACK RETRY POLICY BACKOFF 1s MAX 5s VALUES { value = 1 } FLUSH \
             IMMEDIATE;",
            // INSTANCES is refused
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders INSTANCES 2 TO ep METRIC 'm' \
             COUNTER MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            // Empty HELP is refused
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HELP '' COUNTER \
             MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            // Zero MAX SERIES is refused
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' COUNTER MAX \
             SERIES 0 VALUES { value = 1 } FLUSH IMMEDIATE;",
            // Invalid metric name
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC '1bad-name' COUNTER \
             MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            // Reserved and __-prefixed label names
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' COUNTER MAX \
             SERIES 10 VALUES { value = 1 } LABELS { 'domain' = input.a } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' COUNTER MAX \
             SERIES 10 VALUES { value = 1 } LABELS { 'emitter' = input.a } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' COUNTER MAX \
             SERIES 10 VALUES { value = 1 } LABELS { '__name__' = input.a } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' COUNTER MAX \
             SERIES 10 VALUES { value = 1 } LABELS { 'bad:label' = input.a } FLUSH IMMEDIATE;",
            // Closed VALUES refuses quoted, wrong-case, unknown and duplicate keys
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' COUNTER MAX \
             SERIES 10 VALUES { 'value' = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' COUNTER MAX \
             SERIES 10 VALUES { VALUE = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' COUNTER MAX \
             SERIES 10 VALUES { count = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' COUNTER MAX \
             SERIES 10 VALUES { value = 1, value = 2 } FLUSH IMMEDIATE;",
        ] {
            assert!(refused(source), "expected refusal for: {source}");
        }
        assert!(
            parse_create_emitter(
                "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders INSTANCES 2 TO ep METRIC 'm' \
                 COUNTER MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;"
            )
            .is_err()
        );
        assert!(
            parse_alter_emitter("ALTER PROMETHEUS EXPOSITION EMITTER e SET INSTANCES 2;").is_err()
        );
        assert!(
            parse_alter_emitter(
                "ALTER PROMETHEUS EXPOSITION EMITTER e SET MODE NO ACK RETRY POLICY BACKOFF 1s \
                 MAX 5s;"
            )
            .is_err()
        );
        assert!(
            parse_alter_emitter(
                "ALTER PROMETHEUS EXPOSITION EMITTER e SET VALUES { 'value' = 1 };"
            )
            .is_err()
        );
    }

    #[test]
    fn completion_never_offers_mode_or_instances_and_offers_declared_value_key() {
        let after_max_series = "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC \
                                'm' COUNTER MAX SERIES 10 ";
        let suggestions = suggest_create_emitter(after_max_series, after_max_series.len());
        assert!(
            suggestions.contains(&"VALUES".to_owned()),
            "{suggestions:?}"
        );
        assert!(!suggestions.contains(&"MODE".to_owned()), "{suggestions:?}");

        let after_values_open = "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC \
                                 'm' COUNTER MAX SERIES 10 VALUES { ";
        assert_eq!(
            suggest_create_emitter(after_values_open, after_values_open.len()),
            vec!["value"]
        );

        let after_from = "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders ";
        let suggestions = suggest_create_emitter(after_from, after_from.len());
        assert!(
            !suggestions.contains(&"INSTANCES".to_owned()),
            "{suggestions:?}"
        );
    }
}
