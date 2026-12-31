//! The Prometheus exposition emitter vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** Validated Prometheus metric and label names, the `PROMETHEUS EXPOSITION EMITTER`
//!   Model with its metric kind, series bound, `VALUES` and `LABELS` mappings, its declared
//!   capabilities and bounds, and its `ALTER` operations.
//! - **Depends on.** Shared emitter declarations, external name validation, mapped value types,
//!   and endpoint names.
//! - **Must not know.** The `prometheus` crate's collectors or registries, HTTP scraping, runtime
//!   tasks, or registry validation across sibling emitters.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::num::NonZeroU64;

use rkyv::{
    Archive, Archived, Deserialize as RkyvDeserialize, Place, Serialize as RkyvSerialize,
    rancor::{Fallible, Source},
    with::{ArchiveWith, DeserializeWith, SerializeWith},
};
use serde::{Deserialize, Serialize};
use strum::AsRefStr;
use thiserror::Error;

use super::super::{
    bounds::{
        BufferBound, BufferCapacity, BufferCounting, BufferName, BufferOverflow, DeclaredBounds,
        DeclaredBuffer,
    },
    entity_union::connector_emitters,
    external_name::{ExternalNameError, external_names},
};
use crate::{
    AlterEmitterError, BatchUnavailability, ConnectorKind, DeclaredEvents, EmitterBatchLegality,
    EmitterBodyForm, EmitterDeclaration, EmitterEntityBody, EmitterEntityCapabilities,
    EmitterEntityChange, EmitterEntityKind, EmitterEntityModel, EmitterInstancingCapability,
    EmitterPayloadFormat, EmitterPublishing, EmitterReference, EmitterReferenceKind,
    EmitterValueMapping, EmitterValueMappings, EmitterValuesDeclaration, EndpointName,
    EndpointType, ExternalAnswers, Float64Literal, LostInFlightDeclaration, MappedValueTypes,
    OptionChoice, OptionDeclaration, OptionForm, OptionPresence, OptionValue,
    PrometheusEmitterEntity, SingleEmitterReason, string_literal,
};

/// The domain label attached by Nervix to every Prometheus exposition series.
pub const PROMETHEUS_DOMAIN_LABEL: &str = "domain";
/// The emitter label attached by Nervix to every Prometheus exposition series.
pub const PROMETHEUS_EMITTER_LABEL: &str = "emitter";
/// The bucket upper-bound label reserved by Prometheus on every histogram series.
pub const PROMETHEUS_HISTOGRAM_BUCKET_LABEL: &str = "le";
/// Label names reserved by Nervix on every exposition series.
pub const PROMETHEUS_RESERVED_LABELS: &[&str] =
    &[PROMETHEUS_DOMAIN_LABEL, PROMETHEUS_EMITTER_LABEL];

/// Checks `name` against the Prometheus metric name rule (`[a-zA-Z_:][a-zA-Z0-9_:]*`), mirroring
/// `prometheus::Desc::new`.
fn check_prometheus_metric_name(name: &str) -> Result<(), ExternalNameError> {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err(ExternalNameError::Empty);
    };
    if !(first.is_ascii_alphabetic() || first == '_' || first == ':') {
        return Err(ExternalNameError::InvalidFirstChar { ch: first });
    }
    if let Some(ch) = chars.find(|ch| !(ch.is_ascii_alphanumeric() || *ch == '_' || *ch == ':')) {
        return Err(ExternalNameError::InvalidChar { ch });
    }
    Ok(())
}

/// Checks `name` against the Prometheus label name rule (`[a-zA-Z_][a-zA-Z0-9_]*`), and refuses
/// `__`-prefixed, `domain`, and `emitter` labels.
fn check_prometheus_label_name(name: &str) -> Result<(), ExternalNameError> {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err(ExternalNameError::Empty);
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(ExternalNameError::InvalidFirstChar { ch: first });
    }
    if let Some(ch) = chars.find(|ch| !(ch.is_ascii_alphanumeric() || *ch == '_')) {
        return Err(ExternalNameError::InvalidChar { ch });
    }
    if name.starts_with("__") {
        return Err(ExternalNameError::ReservedPrefix { prefix: "__" });
    }
    for reserved in PROMETHEUS_RESERVED_LABELS {
        if name == *reserved {
            return Err(ExternalNameError::Reserved { name: reserved });
        }
    }
    Ok(())
}

external_names! {
    /// A Prometheus metric family name validated against `[a-zA-Z_:][a-zA-Z0-9_:]*`.
    pub struct PrometheusMetricName => check_prometheus_metric_name, label "prometheus_metric_name", example "orders_total";
    /// A user-declared Prometheus label name validated against `[a-zA-Z_][a-zA-Z0-9_]*`, excluding
    /// `__`-prefixed names, `domain`, and `emitter`.
    pub struct PrometheusLabelName => check_prometheus_label_name, label "prometheus_label_name", example "region";
}

/// Why a Prometheus histogram's `BUCKETS (...)` declaration is invalid.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "histogram bucket construction returns pure bound and ordering validation \
                  refusals"
    )
)]
pub enum PrometheusHistogramBucketsError {
    #[error("Prometheus histogram BUCKETS must list at least one upper bound")]
    Empty,
    #[error(
        "Prometheus histogram BUCKETS must not include explicit +Inf; Prometheus adds the +Inf \
         bucket automatically"
    )]
    ExplicitPositiveInfinity,
    #[error("Prometheus histogram bucket bound must be finite")]
    NonFinite,
    #[error(
        "Prometheus histogram BUCKETS must be strictly increasing: {current} does not follow \
         {previous}"
    )]
    NotStrictlyIncreasing { previous: String, current: String },
}

/// A validated, non-empty, strictly increasing sequence of finite histogram upper bounds.
///
/// Negative zero (`-0.0`) is normalized to `0.0` so equality, hashing, and canonical Plexus
/// rendering agree with numerical order. Explicit `+Inf` is refused because Prometheus appends
/// the `+Inf` bucket automatically.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(try_from = "Vec<f64>", into = "Vec<f64>")]
pub struct PrometheusHistogramBuckets(
    #[rkyv(with = ValidatedHistogramBuckets)] Vec<Float64Literal>,
);

impl PrometheusHistogramBuckets {
    /// Validates and constructs explicit histogram upper bounds.
    pub fn parse(bounds: Vec<f64>) -> error_stack::Result<Self, PrometheusHistogramBucketsError> {
        Self::try_from(bounds).map_err(error_stack::Report::new)
    }

    /// Validates raw archived float literals, rejecting non-empty violations, non-finite values,
    /// non-normalized `-0.0`, and non-increasing sequences.
    fn validate_literals(
        literals: &[Float64Literal],
    ) -> Result<(), PrometheusHistogramBucketsError> {
        if literals.is_empty() {
            return Err(PrometheusHistogramBucketsError::Empty);
        }
        let mut previous: Option<f64> = None;
        for literal in literals {
            let value = literal.value();
            if value.is_infinite() && value.is_sign_positive() {
                return Err(PrometheusHistogramBucketsError::ExplicitPositiveInfinity);
            }
            if !value.is_finite() {
                return Err(PrometheusHistogramBucketsError::NonFinite);
            }
            if value == 0.0 && value.is_sign_negative() {
                return Err(PrometheusHistogramBucketsError::NonFinite);
            }
            if let Some(prev) = previous
                && value <= prev
            {
                return Err(PrometheusHistogramBucketsError::NotStrictlyIncreasing {
                    previous: prev.to_string(),
                    current: value.to_string(),
                });
            }
            previous = Some(value);
        }
        Ok(())
    }

    /// The number of declared finite upper bounds (always at least one).
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Always `false`: a validated bucket list contains at least one finite bound.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Iterates the declared finite upper bounds in strictly increasing order.
    pub fn bounds(&self) -> impl ExactSizeIterator<Item = f64> + '_ {
        self.0.iter().copied().map(Float64Literal::value)
    }

    /// Returns the finite upper bounds as a `Vec<f64>` for the Prometheus histogram options.
    pub fn to_f64_vec(&self) -> Vec<f64> {
        self.bounds().collect()
    }

    /// Renders the bounds inside `BUCKETS (...)` in canonical Plexus form.
    pub fn to_canonical_plexus(&self) -> String {
        self.bounds()
            .map(|bound| bound.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

impl TryFrom<Vec<f64>> for PrometheusHistogramBuckets {
    type Error = PrometheusHistogramBucketsError;

    fn try_from(bounds: Vec<f64>) -> Result<Self, Self::Error> {
        if bounds.is_empty() {
            return Err(PrometheusHistogramBucketsError::Empty);
        }
        let mut normalized = Vec::with_capacity(bounds.len());
        let mut previous: Option<f64> = None;
        for raw in bounds {
            if raw.is_infinite() && raw.is_sign_positive() {
                return Err(PrometheusHistogramBucketsError::ExplicitPositiveInfinity);
            }
            if !raw.is_finite() {
                return Err(PrometheusHistogramBucketsError::NonFinite);
            }
            let value = if raw == 0.0 { 0.0 } else { raw };
            if let Some(prev) = previous
                && value <= prev
            {
                return Err(PrometheusHistogramBucketsError::NotStrictlyIncreasing {
                    previous: prev.to_string(),
                    current: value.to_string(),
                });
            }
            previous = Some(value);
            normalized.push(Float64Literal::new(value));
        }
        Ok(Self(normalized))
    }
}

impl From<PrometheusHistogramBuckets> for Vec<f64> {
    fn from(buckets: PrometheusHistogramBuckets) -> Self {
        buckets.to_f64_vec()
    }
}

struct ValidatedHistogramBuckets;

impl ArchiveWith<Vec<Float64Literal>> for ValidatedHistogramBuckets {
    type Archived = Archived<Vec<Float64Literal>>;
    type Resolver = <Vec<Float64Literal> as Archive>::Resolver;

    fn resolve_with(
        field: &Vec<Float64Literal>,
        resolver: Self::Resolver,
        out: Place<Self::Archived>,
    ) {
        field.resolve(resolver, out);
    }
}

impl<S> SerializeWith<Vec<Float64Literal>, S> for ValidatedHistogramBuckets
where
    S: Fallible + ?Sized,
    Vec<Float64Literal>: RkyvSerialize<S>,
{
    fn serialize_with(
        field: &Vec<Float64Literal>,
        serializer: &mut S,
    ) -> Result<Self::Resolver, S::Error> {
        RkyvSerialize::serialize(field, serializer)
    }
}

impl<D> DeserializeWith<Archived<Vec<Float64Literal>>, Vec<Float64Literal>, D>
    for ValidatedHistogramBuckets
where
    D: Fallible + ?Sized,
    D::Error: Source,
    Archived<Vec<Float64Literal>>: RkyvDeserialize<Vec<Float64Literal>, D>,
{
    fn deserialize_with(
        field: &Archived<Vec<Float64Literal>>,
        deserializer: &mut D,
    ) -> Result<Vec<Float64Literal>, D::Error> {
        let literals = field.deserialize(deserializer)?;
        PrometheusHistogramBuckets::validate_literals(&literals).map_err(D::Error::new)?;
        Ok(literals)
    }
}

/// The metric family kind an exposition emitter exposes.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum PrometheusMetricKind {
    Counter,
    Gauge,
    Histogram { buckets: PrometheusHistogramBuckets },
}

/// `METRIC '<name>' [HELP '<text>'] (COUNTER | GAUGE | HISTOGRAM BUCKETS (<bound>, …))`: the
/// metric family an exposition emitter publishes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct PrometheusExpositionMetric {
    pub name: PrometheusMetricName,
    pub help: Option<String>,
    pub kind: PrometheusMetricKind,
}

impl PrometheusExpositionMetric {
    /// What follows `METRIC` in canonical Plexus:
    /// `'<name>' [HELP '<text>'] (COUNTER | GAUGE | HISTOGRAM BUCKETS (<bound>, …))`.
    pub fn to_canonical_plexus(&self) -> String {
        let mut parts = vec![string_literal(self.name.as_str())];
        if let Some(help) = &self.help {
            parts.push(format!("HELP {}", string_literal(help)));
        }
        match &self.kind {
            PrometheusMetricKind::Counter => parts.push("COUNTER".to_owned()),
            PrometheusMetricKind::Gauge => parts.push("GAUGE".to_owned()),
            PrometheusMetricKind::Histogram { buckets } => {
                parts.push(format!(
                    "HISTOGRAM BUCKETS ({})",
                    buckets.to_canonical_plexus()
                ));
            }
        }
        parts.join(" ")
    }
}

const fn prometheus_exposition_values() -> &'static EmitterValuesDeclaration {
    match crate::defined_names(ConnectorKind::Prometheus).values_for(EmitterEntityKind::Prometheus(
        PrometheusEmitterEntity::Exposition,
    )) {
        Some(declaration) => declaration,
        None => panic!("Prometheus exposition declares a closed VALUES contract"),
    }
}

/// `METRIC '<name>' [HELP '<text>'] (COUNTER | GAUGE | HISTOGRAM BUCKETS (<bound>, …))`.
const METRIC_OPTION: OptionDeclaration = OptionDeclaration {
    keywords: "METRIC",
    presence: OptionPresence::Required,
    form: OptionForm::Choice(&[
        OptionChoice {
            name: "COUNTER",
            value: Some(OptionValue::Clause),
            example: "METRIC 'orders_total' HELP 'Completed orders' COUNTER",
        },
        OptionChoice {
            name: "GAUGE",
            value: Some(OptionValue::Clause),
            example: "METRIC 'queue_depth' HELP 'Queue depth' GAUGE",
        },
        OptionChoice {
            name: "HISTOGRAM",
            value: Some(OptionValue::Clause),
            example: "METRIC 'latency_seconds' HELP 'Request latency' HISTOGRAM BUCKETS (0.005, \
                      0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)",
        },
    ]),
};

/// `MAX SERIES <n>`: the maximum number of distinct label sets an exposition emitter holds.
const MAX_SERIES_OPTION: OptionDeclaration = OptionDeclaration {
    keywords: "MAX SERIES",
    presence: OptionPresence::Required,
    form: OptionForm::Value {
        value: OptionValue::Count,
        example: "MAX SERIES 10000",
    },
};

/// `LABELS { '<name>' = <expression>, … }`: optional STRING label expressions for each series.
const LABELS_OPTION: OptionDeclaration = OptionDeclaration {
    keywords: "LABELS",
    presence: OptionPresence::Optional { default: None },
    form: OptionForm::Value {
        value: OptionValue::Mapping,
        example: "LABELS {'region' = region}",
    },
};

/// What a Prometheus exposition emitter holds and waits on: one bounded series table (for
/// histograms, `MAX SERIES × (buckets + 3)` samples) and no network waits or driver limits.
const PROMETHEUS_EXPOSITION_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[DeclaredBuffer {
        name: BufferName::new("exposed_series"),
        owner: crate::BufferOwner::Instance,
        counting: BufferCounting::Unknown,
        holds: "the series held for exposition (for histograms, MAX SERIES × (buckets + 3) \
                samples)",
        bound: BufferBound::Bounded {
            capacity: BufferCapacity::Series,
            overflow: BufferOverflow::RejectNewSeries,
        },
    }],
    waits: &[],
    driver_limits: &[],
};

/// An exposition emitter declares no `MODE` clause and no retry or reopen policy.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct PrometheusExpositionPublishingMode;

impl PrometheusExpositionPublishingMode {
    pub const fn publishing(&self) -> EmitterPublishing<'_> {
        EmitterPublishing::None
    }
}

/// A `PROMETHEUS EXPOSITION EMITTER` publishing counter, gauge, or histogram series onto a
/// domain's `PROMETHEUS ENDPOINT`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct PrometheusExpositionEmitter {
    pub endpoint: EndpointName,
    pub metric: PrometheusExpositionMetric,
    pub max_series: NonZeroU64,
    pub values: Vec<EmitterValueMapping>,
    pub labels: Vec<EmitterValueMapping>,
}

impl EmitterDeclaration for PrometheusExpositionEmitter {
    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: DeclaredEvents::NONE,
        instancing: EmitterInstancingCapability::Single {
            reason: SingleEmitterReason::OneExpositionFamily,
        },
        headers: None,
        reference: EmitterReferenceKind::Endpoint(EndpointType::Prometheus),
        body: EmitterBodyForm::Values,
        payload: EmitterPayloadFormat::PrometheusExposition,
        batch: EmitterBatchLegality::Unavailable {
            reason: BatchUnavailability::InMemoryExposition,
        },
        requires_batch_transformation: false,
        publishing_modes: &[],
        lost_in_flight: LostInFlightDeclaration::Refused,
        locator: None,
        options: &[METRIC_OPTION, MAX_SERIES_OPTION, LABELS_OPTION],
        envelope: &[],
        external_code: None,
        bounds: PROMETHEUS_EXPOSITION_BOUNDS,
    };

    const EXTERNAL_ANSWERS: ExternalAnswers = ExternalAnswers::None;
}

impl EmitterEntityBody for PrometheusExpositionEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Endpoint(&self.endpoint)
    }

    fn client_mut(&mut self) -> Option<&mut crate::ClientName> {
        None
    }

    fn value_mappings(&self) -> EmitterValueMappings<'_> {
        EmitterValueMappings {
            values: &self.values,
            attributes: &[],
            resource: &[],
            labels: &self.labels,
            document_id: None,
        }
    }

    fn mapped_value_types(&self) -> Option<MappedValueTypes> {
        Some(MappedValueTypes::of_values(
            prometheus_exposition_values(),
            0,
        ))
    }
}

/// One change an `ALTER PROMETHEUS EXPOSITION EMITTER` writes to the emitter's body.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum PrometheusExpositionEmitterChange {
    /// `SET METRIC '<name>' [HELP '<text>'] (COUNTER | GAUGE | HISTOGRAM BUCKETS (<bound>, …))`.
    Metric(PrometheusExpositionMetric),
    /// `SET MAX SERIES <n>`.
    MaxSeries(NonZeroU64),
    /// `SET VALUES { value = <expression> }`.
    Values(Vec<EmitterValueMapping>),
    /// `SET LABELS { '<name>' = <expression>, … }`.
    Labels(Vec<EmitterValueMapping>),
    /// `DROP LABELS`: clear all user-defined labels, keeping only `domain` and `emitter`.
    DropLabels,
}

impl EmitterEntityChange for PrometheusExpositionEmitterChange {
    type Entity = PrometheusExpositionEmitter;

    fn apply_to(
        &self,
        entity: &mut PrometheusExpositionEmitter,
    ) -> error_stack::Result<(), AlterEmitterError> {
        match self {
            Self::Metric(metric) => entity.metric = metric.clone(),
            Self::MaxSeries(max_series) => entity.max_series = *max_series,
            Self::Values(values) => entity.values = values.clone(),
            Self::Labels(labels) => entity.labels = labels.clone(),
            Self::DropLabels => {
                if entity.labels.is_empty() {
                    return Err(error_stack::Report::new(
                        AlterEmitterError::OptionNotWritten {
                            entity: <PrometheusExpositionEmitter as EmitterEntityModel>::KIND,
                            option: "LABELS",
                        },
                    ));
                }
                entity.labels.clear();
            }
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Metric(metric) => format!("SET METRIC {}", metric.to_canonical_plexus()),
            Self::MaxSeries(max_series) => format!("SET MAX SERIES {max_series}"),
            Self::Values(values) => {
                let items = crate::canonical::closed_value_mapping_items(values)?;
                format!("SET VALUES {{ {} }}", items.join(", "))
            }
            Self::Labels(labels) => {
                let items = crate::canonical::value_mapping_items(labels)?;
                format!("SET LABELS {{ {} }}", items.join(", "))
            }
            Self::DropLabels => "DROP LABELS".to_owned(),
        };
        Ok(text)
    }
}

connector_emitters! {
    connector Prometheus = "PROMETHEUS";
    /// What a Prometheus emitter publishes to.
    pub enum PrometheusEmitter;
    /// Publishing-policy update placeholder for Prometheus emitters (exposition declares no MODE).
    pub enum PrometheusEmitterMode;
    /// Alterations to a Prometheus emitter's body.
    pub enum PrometheusEmitterChange;
    /// The entities a Prometheus emitter writes.
    pub enum PrometheusEmitterEntity {
        Exposition(
            PrometheusExpositionEmitter,
            @no_mode PrometheusExpositionPublishingMode,
            PrometheusExpositionEmitterChange
        ) = "EXPOSITION";
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metric_names_follow_prometheus_desc_rules() {
        for valid in ["orders_total", "http:requests:rate5m", "_private", "A0_b:1"] {
            assert_eq!(
                PrometheusMetricName::parse(valid)
                    .expect("valid Prometheus metric name")
                    .as_str(),
                valid,
                "{valid}"
            );
        }
        assert_eq!(
            PrometheusMetricName::parse("")
                .expect_err("empty metric name is refused")
                .current_context(),
            &ExternalNameError::Empty
        );
        assert_eq!(
            PrometheusMetricName::parse("1orders")
                .expect_err("digit-led metric name is refused")
                .current_context(),
            &ExternalNameError::InvalidFirstChar { ch: '1' }
        );
        assert_eq!(
            PrometheusMetricName::parse("orders-total")
                .expect_err("hyphenated metric name is refused")
                .current_context(),
            &ExternalNameError::InvalidChar { ch: '-' }
        );
    }

    #[test]
    fn label_names_refuse_invalid_dunder_and_reserved_names() {
        for valid in ["region", "status_code", "_ok", "A1"] {
            assert_eq!(
                PrometheusLabelName::parse(valid)
                    .expect("valid Prometheus label name")
                    .as_str(),
                valid,
                "{valid}"
            );
        }
        assert_eq!(
            PrometheusLabelName::parse("")
                .expect_err("empty label name is refused")
                .current_context(),
            &ExternalNameError::Empty
        );
        assert_eq!(
            PrometheusLabelName::parse("0region")
                .expect_err("digit-led label name is refused")
                .current_context(),
            &ExternalNameError::InvalidFirstChar { ch: '0' }
        );
        assert_eq!(
            PrometheusLabelName::parse("region:us")
                .expect_err("colon in label name is refused")
                .current_context(),
            &ExternalNameError::InvalidChar { ch: ':' }
        );
        assert_eq!(
            PrometheusLabelName::parse("__name__")
                .expect_err("dunder label name is refused")
                .current_context(),
            &ExternalNameError::ReservedPrefix { prefix: "__" }
        );
        assert_eq!(
            PrometheusLabelName::parse("__custom")
                .expect_err("dunder label name is refused")
                .current_context(),
            &ExternalNameError::ReservedPrefix { prefix: "__" }
        );
        assert_eq!(
            PrometheusLabelName::parse("domain")
                .expect_err("domain label name is reserved")
                .current_context(),
            &ExternalNameError::Reserved { name: "domain" }
        );
        assert_eq!(
            PrometheusLabelName::parse("emitter")
                .expect_err("emitter label name is reserved")
                .current_context(),
            &ExternalNameError::Reserved { name: "emitter" }
        );
    }

    #[test]
    fn histogram_buckets_enforce_non_empty_finite_strictly_increasing_without_inf() {
        let valid = PrometheusHistogramBuckets::parse(vec![
            0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
        ])
        .expect("valid histogram buckets");
        assert_eq!(valid.len(), 11);
        assert!(!valid.is_empty());
        assert_eq!(
            valid.to_canonical_plexus(),
            "0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10"
        );

        let negative_zero =
            PrometheusHistogramBuckets::parse(vec![-1.5, -0.0, 2.5]).expect("normalizes -0.0");
        let positive_zero =
            PrometheusHistogramBuckets::parse(vec![-1.5, 0.0, 2.5]).expect("accepts 0.0");
        assert_eq!(negative_zero, positive_zero);
        assert_eq!(negative_zero.to_canonical_plexus(), "-1.5, 0, 2.5");

        assert_eq!(
            PrometheusHistogramBuckets::parse(vec![])
                .expect_err("empty buckets refused")
                .current_context(),
            &PrometheusHistogramBucketsError::Empty
        );
        assert_eq!(
            PrometheusHistogramBuckets::parse(vec![0.1, f64::INFINITY])
                .expect_err("+Inf refused")
                .current_context(),
            &PrometheusHistogramBucketsError::ExplicitPositiveInfinity
        );
        assert_eq!(
            PrometheusHistogramBuckets::parse(vec![f64::NEG_INFINITY, 1.0])
                .expect_err("-Inf refused")
                .current_context(),
            &PrometheusHistogramBucketsError::NonFinite
        );
        assert_eq!(
            PrometheusHistogramBuckets::parse(vec![0.1, f64::NAN])
                .expect_err("NaN refused")
                .current_context(),
            &PrometheusHistogramBucketsError::NonFinite
        );
        assert_eq!(
            PrometheusHistogramBuckets::parse(vec![1.0, 1.0])
                .expect_err("duplicate bound refused")
                .current_context(),
            &PrometheusHistogramBucketsError::NotStrictlyIncreasing {
                previous: "1".to_owned(),
                current: "1".to_owned(),
            }
        );
        assert_eq!(
            PrometheusHistogramBuckets::parse(vec![-0.0, 0.0])
                .expect_err("-0.0 followed by 0.0 refused")
                .current_context(),
            &PrometheusHistogramBucketsError::NotStrictlyIncreasing {
                previous: "0".to_owned(),
                current: "0".to_owned(),
            }
        );
        assert_eq!(
            PrometheusHistogramBuckets::parse(vec![2.0, 1.0])
                .expect_err("decreasing bound refused")
                .current_context(),
            &PrometheusHistogramBucketsError::NotStrictlyIncreasing {
                previous: "2".to_owned(),
                current: "1".to_owned(),
            }
        );
    }
}
