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

use nervix_models::{PrometheusHistogramBuckets, PrometheusHistogramBucketsError};

use super::*;

fn histogram_bucket_bound<'src>()
-> impl Parser<'src, &'src [Token], f64, extra::Err<ParseError<'src>>> + Clone {
    let label = "prometheus_histogram_bucket";
    let sign = choice((
        tok(Token::Plus).to('+').labelled(label),
        tok(Token::Hyphen).to('-').labelled(label),
    ))
    .or_not();
    let magnitude = choice((
        select! { Token::NumberLiteral(raw) => (true, raw) }.labelled(label),
        word_raw().map(|raw| (false, raw)).labelled(label),
    ));
    sign.then(magnitude)
        .try_map(|(sign, (is_number, raw)), span| {
            let signed = match sign {
                Some(prefix) => format!("{prefix}{raw}"),
                None => raw,
            };
            let value = signed.parse::<f64>().map_err(|error| {
                Rich::custom(
                    span,
                    format!("invalid Prometheus histogram bucket bound '{signed}': {error}"),
                )
            })?;
            if value.is_infinite() && value.is_sign_positive() && !is_number {
                return Err(Rich::custom(
                    span,
                    PrometheusHistogramBucketsError::ExplicitPositiveInfinity.to_string(),
                ));
            }
            if !value.is_finite() {
                return Err(Rich::custom(
                    span,
                    PrometheusHistogramBucketsError::NonFinite.to_string(),
                ));
            }
            Ok(value)
        })
        .boxed()
}

fn histogram_buckets_clause<'src>()
-> impl Parser<'src, &'src [Token], PrometheusHistogramBuckets, extra::Err<ParseError<'src>>> + Clone
{
    kw(Identifier::Buckets)
        .ignore_then(
            histogram_bucket_bound()
                .separated_by(tok(Token::Comma))
                .at_least(1)
                .collect::<Vec<_>>()
                .delimited_by(tok(Token::LParen), tok(Token::RParen))
                .try_map(|bounds, span| {
                    PrometheusHistogramBuckets::parse(bounds)
                        .map_err(|error| Rich::custom(span, error.current_context().to_string()))
                }),
        )
        .boxed()
}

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
            kw(Identifier::Histogram)
                .ignore_then(histogram_buckets_clause())
                .map(|buckets| PrometheusMetricKind::Histogram { buckets }),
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
        PrometheusHistogramBuckets, PrometheusMetricKind,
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
    fn parses_counter_gauge_and_histogram_exposition_emitters_and_round_trips() {
        for source in [
            "CREATE PROMETHEUS EXPOSITION EMITTER orders_total FROM orders TO orders_metrics \
             METRIC 'orders_total' HELP 'Completed orders' COUNTER MAX SERIES 10000 VALUES { \
             value = 1 } LABELS { 'region' = input.region, 'status' = input.status } FLUSH \
             IMMEDIATE ON REJECTED ERROR LOG;",
            "CREATE PROMETHEUS EXPOSITION EMITTER queue_depth FROM orders TO orders_metrics \
             METRIC 'queue_depth' GAUGE MAX SERIES 64 VALUES { value = input.depth } FLUSH \
             IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER latency FROM orders TO orders_metrics METRIC \
             'latency_seconds' HELP 'Request latency' HISTOGRAM BUCKETS (0.005, 0.01, 0.025, \
             0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10) MAX SERIES 1000 VALUES { value = input.seconds \
             } LABELS { 'route' = input.route } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER delta FROM orders TO orders_metrics METRIC \
             'clock_skew_seconds' HISTOGRAM BUCKETS (-1.5, -0.0, 0.5, 1e2) MAX SERIES 64 VALUES { \
             value = input.skew } FLUSH IMMEDIATE;",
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

        let histogram = created_exposition(
            "CREATE PROMETHEUS EXPOSITION EMITTER latency FROM orders TO orders_metrics METRIC \
             'latency_seconds' HELP 'Request latency' HISTOGRAM BUCKETS (0.005, 0.01, 0.025, \
             0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10) MAX SERIES 1000 VALUES { value = input.seconds \
             } LABELS { 'route' = input.route } FLUSH IMMEDIATE;",
        );
        assert_eq!(
            histogram.metric.kind,
            PrometheusMetricKind::Histogram {
                buckets: PrometheusHistogramBuckets::parse(vec![
                    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
                ])
                .assured("valid buckets"),
            }
        );

        let alter = parse_statement(
            "ALTER PROMETHEUS EXPOSITION EMITTER latency SET METRIC 'latency_seconds' HISTOGRAM \
             BUCKETS (0.1, 1, 10);",
        )
        .assured("ALTER PROMETHEUS EXPOSITION EMITTER histogram parses");
        assert_reads_back_canonically(&alter);
    }

    #[test]
    fn refuses_mode_instances_empty_help_invalid_buckets_and_invalid_or_reserved_names() {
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
            // HISTOGRAM requires BUCKETS; COUNTER and GAUGE refuse BUCKETS
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HISTOGRAM MAX \
             SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' COUNTER BUCKETS \
             (1, 5) MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' GAUGE BUCKETS \
             (1, 5) MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            // Empty, non-increasing, duplicate, non-finite, and explicit +Inf buckets
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HISTOGRAM \
             BUCKETS () MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HISTOGRAM \
             BUCKETS (1, 0.5) MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HISTOGRAM \
             BUCKETS (1, 1) MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HISTOGRAM \
             BUCKETS (-0.0, 0.0) MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HISTOGRAM \
             BUCKETS (0.1, 1e309) MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HISTOGRAM \
             BUCKETS (-1e309, 1) MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HISTOGRAM \
             BUCKETS (0.1, +Inf) MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HISTOGRAM \
             BUCKETS (0.1, Inf) MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HISTOGRAM \
             BUCKETS (-Inf, 1) MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HISTOGRAM \
             BUCKETS (0.1, NaN) MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HISTOGRAM \
             BUCKETS (foo) MAX SERIES 10 VALUES { value = 1 } FLUSH IMMEDIATE;",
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
    fn completion_offers_histogram_buckets_declared_value_key_and_never_mode_or_instances() {
        let after_metric_name =
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' ";
        let kind_suggestions = suggest_create_emitter(after_metric_name, after_metric_name.len());
        for expected in ["COUNTER", "GAUGE", "HISTOGRAM", "HELP"] {
            assert!(
                kind_suggestions.contains(&expected.to_owned()),
                "{kind_suggestions:?}"
            );
        }

        let after_histogram =
            "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC 'm' HISTOGRAM ";
        let buckets_suggestions = suggest_create_emitter(after_histogram, after_histogram.len());
        assert_eq!(buckets_suggestions, vec!["BUCKETS".to_owned()]);

        let after_buckets_open = "CREATE PROMETHEUS EXPOSITION EMITTER e FROM orders TO ep METRIC \
                                  'm' HISTOGRAM BUCKETS (";
        let bound_suggestions =
            suggest_create_emitter(after_buckets_open, after_buckets_open.len());
        assert_eq!(
            bound_suggestions,
            vec!["prometheus_histogram_bucket".to_owned()]
        );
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
