//! Turning a completion label back into text a user could actually type.
//!
//! The completion API returns bare `String` labels with no machine-readable kind, so the walker
//! reconstructs the convention: `ref:*` is a semantic reference, an uppercase label (or a declared
//! lower-case option keyword, such as an emitter `PROPERTIES` name) is a keyword or phrase to emit
//! verbatim, a label with no alphanumerics is punctuation, and any other lowercase snake_case label
//! is a placeholder that has to be filled in. Quoted suggestions are lexer-checked string literals
//! and are emitted verbatim.
//!
//! Every placeholder needs an entry here. A label with no entry is reported rather than guessed at,
//! so a grammar label added without a completion contract shows up in the report instead of
//! silently truncating the walk.

use ahash_compile_time::HashMap;
use nervix_models::{
    ClientConfigKeyWrittenForm, ClientDeclaration, ConnectorKind, EmitterEntityKind, defined_names,
};
use nervix_plexus::{Token, lex};
use strum::IntoEnumIterator as _;
use thiserror::Error;

/// Prefix for every synthesized name, chosen so it lexes as an unknown word and can never collide
/// with a language keyword.
const SYNTHETIC_PREFIX: &str = "nx_";

/// Placeholders that stand for a literal rather than a name.
const LITERAL_FILLERS: &[(&str, &str)] = &[
    ("array_length", "4"),
    ("batch_size", "1000"),
    ("byte_size_literal", "1MiB"),
    ("completed_resource_version", "1"),
    // A decimal's digits: drawn so the pair is declared, a scale no larger than the precision, so
    // the walk reaches what follows the type rather than the refusal of its digits.
    ("decimal_precision", "10"),
    ("decimal_scale", "2"),
    ("fixed_point_scale", "1"),
    ("instance_count", "2"),
    ("instance_index", "0"),
    ("integer_literal", "1"),
    ("invocation_number", "1"),
    ("max_fuel", "1000000"),
    ("max_in_flight", "10"),
    ("max_branches", "16"),
    // Drawn so the pair is orderable: a walk that wrote a minimum above the maximum would report
    // the ordering check rather than the branch it set out to reach.
    ("max_pool_size", "8"),
    ("max_requests", "2"),
    ("max_series", "100"),
    ("min_pool_size", "1"),
    ("mqtt_qos", "1"),
    ("operation_number", "1"),
    ("partition_count", "4"),
    ("partition_index", "0"),
    ("replica_count", "1"),
    ("request_window", "8"),
    ("resource_version", "1"),
    // Deliberately constant: a conflict target has to name a column the VALUES record already
    // maps, so a fresh name per occurrence would never match.
    ("column_name", "'nx_column'"),
    ("adls_config_key", "'adls.nx_key'"),
    ("client_config_key", "'client.nx_key'"),
    ("config_key", "'nx.key'"),
    ("config_value", "'nx_value'"),
    ("gcs_config_key", "'gcs.nx_key'"),
    ("header_config_key", "'header.nx_key'"),
    ("s3_config_key", "'s3.nx_key'"),
    ("duration_literal", "100ms"),
    // The unit after a number in an expression makes the number a DURATION literal part.
    ("duration_unit", "s"),
    ("endpoint_path", "'/nx/path'"),
    ("error_arm_number", "1"),
    ("hostname", "nx-host"),
    ("hostname_label", "nx"),
    ("iceberg_location", "'s3://nx/table'"),
    ("local_path", "'./nx/path'"),
    ("jaq_capture", "'{captured: .}'"),
    ("jaq_matcher", "'. == null'"),
    ("jaq_program", "'.'"),
    // External names follow their own system's rules and are quoted, so each filler satisfies the
    // rule of its kind.
    ("bigquery_table", "'nx_table'"),
    ("clickhouse_table", "'nx_table'"),
    ("elasticsearch_index", "'nx_index'"),
    ("elasticsearch_data_stream", "'nx_stream'"),
    ("iceberg_table", "'nx_table'"),
    ("iceberg_namespace", "'Analytics.Events'"),
    ("mongodb_collection", "'nx_collection'"),
    ("mqtt_topic", "'nx/topic'"),
    ("mysql_table", "'nx_table'"),
    ("nats_publish_subject", "'nx.subject'"),
    ("postgres_table", "'nx_table'"),
    ("snowflake_table", "'nx_table'"),
    ("kafka_consumer_group", "'nx-group'"),
    ("kafka_topic", "'nx.topic'"),
    ("message_count", "100"),
    ("mqtt_topic_filter", "'nx/topic'"),
    ("nats_queue_group", "'nx-workers'"),
    ("nats_stream", "'nx_stream'"),
    ("nats_consumer", "'nx_consumer'"),
    ("nats_subject", "'nx.subject'"),
    ("protobuf_message", "'nx.Message'"),
    ("node_id", "nx-node"),
    ("number", "1"),
    ("number_literal", "1"),
    // An operation is named by the execution reference it was requested under.
    ("operation_id", "'nx-operation'"),
    ("otel_metric_description", "'nx metric description'"),
    ("otel_metric_name", "'nx.metric'"),
    ("otel_metric_unit", "'1'"),
    ("otel_scope_name", "'nx/scope'"),
    ("otel_scope_version", "'1.0'"),
    ("placement_rank", "1"),
    ("prometheus_metric_help", "'nx metric help'"),
    ("prometheus_metric_name", "'nx_metric'"),
    ("pulsar_subscription", "'nx-subscription'"),
    ("pulsar_topic", "'nx-topic'"),
    ("rabbitmq_exchange", "'nx.exchange'"),
    ("rabbitmq_queue", "'nx.queue'"),
    ("rate_limit_burst", "10"),
    ("rate_limit_count", "10"),
    ("redis_channel", "'nx.channel'"),
    ("redis_channel_pattern", "'nx.*'"),
    ("relay_capacity", "1024"),
    ("sqs_queue", "'nx-queue'"),
    ("string", "'nx_value'"),
    ("string_literal", "'nx_value'"),
    ("time_rate", "1.0"),
    ("timestamp", "'2026-01-01T00:00:00Z'"),
    // Server-issued identities are quoted literals rather than Plexus names.
    ("transaction_id", "'nx_transaction'"),
    ("request_header_name", "'x-nx-header'"),
    ("client_secret_key", "'secret.nx_key'"),
    ("upgrade_header_name", "'x-nx-header'"),
    ("user_limit", "10"),
    ("word", "nx_word"),
];

/// Expression bodies and semantic references whose shortest complete continuation needs more
/// than one name. The expression grammar owns each body; the walker supplies one complete unit.
const FREE_FORM_FILLERS: &[(&str, &str)] = &[
    ("assignment_target", "nx_out"),
    ("default_assignments", "nx_field = 1"),
    ("elasticsearch_document_id", "'nx_document'"),
    ("fifo_group_expression", "'nx_group'"),
    ("inherit_targets", "ALL"),
    ("ref:inherit_field", "nx_field"),
    ("invocations", "nx_udf()"),
    ("node_selector_expression", "node.name = 'nx_node'"),
    ("ref:expression_invocation", "nx_udf()"),
    ("ref:expression_target", "nx_out = 1"),
    ("ref:expression_udf", "nx_udf()"),
    ("rate_limit_measure", "payload.bytes"),
    ("routing_key_expression", "input.nx_field"),
    ("set_assignments", "nx_out = 1"),
    ("string_expression", "'nx_value'"),
    ("key_expression", "branch.nx_field"),
    ("timestamp_expression", "input.nx_field"),
    ("value_expression", "1"),
    ("where_expression", "1 = 1"),
];

/// What shape of continuation a completion label describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SuggestionClass {
    /// A keyword or space-separated keyword phrase, emitted verbatim.
    Keyword,
    /// Punctuation, emitted verbatim.
    Punctuation,
    /// A complete string literal accepted by the shared lexer, emitted verbatim.
    StringLiteral,
    /// A `ref:*` semantic reference to an existing object.
    Reference,
    /// A lowercase snake_case placeholder that must be filled in.
    Placeholder,
}

impl SuggestionClass {
    /// Classify a raw completion label, or `None` if it matches no known shape.
    pub fn classify(label: &str) -> Option<Self> {
        let first = label.chars().next()?;
        if matches!(first, '\'' | '"' | '$') {
            let Ok(tokens) = lex(label) else {
                return None;
            };
            return match tokens.as_slice() {
                [only]
                    if matches!(&only.token, Token::StringLiteral(_))
                        && only.span.end == label.len() =>
                {
                    Some(Self::StringLiteral)
                }
                _ => None,
            };
        }
        if label.starts_with("ref:") {
            Some(Self::Reference)
        } else if first.is_ascii_uppercase() || is_declared_option_name(label) {
            Some(Self::Keyword)
        } else if first.is_ascii_lowercase() {
            Some(Self::Placeholder)
        } else if !label.chars().any(|ch| ch.is_ascii_alphanumeric()) {
            Some(Self::Punctuation)
        } else {
            None
        }
    }
}

/// Whether `label` is a lower-case declared option-block key (client configuration, protobuf
/// `CONFIG`, emitter `PROPERTIES`, or closed `VALUES`). Such names are literal keywords rather
/// than placeholders to synthesize.
fn is_declared_option_name(label: &str) -> bool {
    nervix_models::ProtobufConfigKey::from_exact_name(label).is_some()
        || ConnectorKind::iter().any(|connector| {
            ClientDeclaration::of(connector).is_some_and(|declaration| {
                declaration
                    .config
                    .key(label)
                    .is_some_and(|key| key.written_form() == ClientConfigKeyWrittenForm::Keyword)
            })
        })
        || EmitterEntityKind::all().any(|entity| {
            defined_names(entity.connector())
                .property(entity, label)
                .is_some()
        })
        || ConnectorKind::iter().any(|connector| {
            defined_names(connector).values.iter().any(|values| {
                values
                    .shapes
                    .iter()
                    .any(|shape| shape.fields.iter().any(|field| field.key == label))
            })
        })
}

/// Text the walker will append for one suggestion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Materialized {
    /// The text to append, already whitespace-joinable.
    pub text: String,
    /// Whether the text carries a canned free-form expression body. A parse failure over one of
    /// those is the walker's own fault, not a completion defect, and is reported separately.
    pub free_form: bool,
}

/// Why a label could not be turned into text.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MaterializeError {
    #[error("label matches no known completion shape")]
    UnknownShape,
    #[error("placeholder has no registered filler")]
    UnfilledPlaceholder,
}

/// Owns the label-to-text tables.
#[derive(Debug)]
pub struct Materializer {
    literals: HashMap<&'static str, &'static str>,
    free_form: HashMap<&'static str, &'static str>,
}

impl Materializer {
    pub fn new() -> Self {
        Self {
            literals: LITERAL_FILLERS.iter().copied().collect(),
            free_form: FREE_FORM_FILLERS.iter().copied().collect(),
        }
    }

    /// Turn one completion label into appendable text.
    ///
    /// `occurrence` is how many times this label has already been filled along the current path.
    /// Synthesized names carry it as a suffix so a statement that names two things does not name
    /// them the same: `ON CONFLICT (c) DO UPDATE` over a record whose only field is `c` has nothing
    /// left to update, and that would be reported against the grammar rather than the walker.
    pub fn materialize(
        &self,
        label: &str,
        occurrence: usize,
    ) -> Result<Materialized, MaterializeError> {
        let Some(class) = SuggestionClass::classify(label) else {
            return Err(MaterializeError::UnknownShape);
        };

        match class {
            SuggestionClass::Keyword
            | SuggestionClass::Punctuation
            | SuggestionClass::StringLiteral => Ok(Materialized::verbatim(label)),
            SuggestionClass::Reference => {
                if let Some(body) = self.free_form.get(label) {
                    return Ok(Materialized::free_form(body));
                }
                Ok(Materialized::verbatim(&synthetic_name(
                    label.trim_start_matches("ref:"),
                    occurrence,
                )))
            }
            SuggestionClass::Placeholder => self.fill_placeholder(label, occurrence),
        }
    }

    fn fill_placeholder(
        &self,
        label: &str,
        occurrence: usize,
    ) -> Result<Materialized, MaterializeError> {
        if label == "label_key" || label == "prometheus_label_name" {
            return Ok(Materialized::verbatim(&format!(
                "'{}'",
                synthetic_name("label", occurrence)
            )));
        }
        if label == "http_status" {
            // Each status an ON RESPONSE arm list names is a new one: a status named twice can
            // never match the second time, and the arms refuse it.
            return Ok(Materialized::verbatim(&(404 + occurrence).to_string()));
        }
        if label == "prometheus_histogram_bucket" {
            // Each bucket upper bound in BUCKETS (...) must be strictly greater than the last.
            return Ok(Materialized::verbatim(&(occurrence + 1).to_string()));
        }
        if let Some(filler) = self.literals.get(label) {
            return Ok(Materialized::verbatim(filler));
        }
        if let Some(body) = self.free_form.get(label) {
            return Ok(Materialized::free_form(body));
        }
        if let Some(stem) = label.strip_suffix("_name") {
            return Ok(Materialized::verbatim(&synthetic_name(stem, occurrence)));
        }
        Err(MaterializeError::UnfilledPlaceholder)
    }
}

impl Default for Materializer {
    fn default() -> Self {
        Self::new()
    }
}

impl Materialized {
    fn verbatim(text: &str) -> Self {
        Self {
            text: text.to_string(),
            free_form: false,
        }
    }

    pub fn free_form(text: &str) -> Self {
        Self {
            text: text.to_string(),
            free_form: true,
        }
    }
}

/// A name derived from the label it fills, so a failing reproduction says which slot it came from.
fn synthetic_name(stem: &str, occurrence: usize) -> String {
    match occurrence {
        0 => format!("{SYNTHETIC_PREFIX}{stem}"),
        n => format!("{SYNTHETIC_PREFIX}{stem}_{}", n + 1),
    }
}
