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

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::AsRefStr;

use super::super::{
    bounds::{BufferBound, BufferCapacity, BufferOverflow, DeclaredBounds, DeclaredBuffer},
    entity_union::connector_emitters,
    external_name::{ExternalNameError, external_names},
};
use crate::{
    AlterEmitterError, BatchUnavailability, DeclaredEvents, EmitterBatchLegality, EmitterBodyForm,
    EmitterDeclaration, EmitterEntityBody, EmitterEntityCapabilities, EmitterEntityChange,
    EmitterEntityModel, EmitterInstancingCapability, EmitterPayloadFormat, EmitterPublishing,
    EmitterReference, EmitterReferenceKind, EmitterValueMapping, EmitterValueMappings,
    EndpointName, EndpointType, ExternalAnswers, LostInFlightDeclaration, MappedValueField,
    MappedValueType, MappedValueTypes, OptionChoice, OptionDeclaration, OptionForm, OptionPresence,
    OptionValue, SingleEmitterReason, string_literal,
};

/// The domain label attached by Nervix to every Prometheus exposition series.
pub const PROMETHEUS_DOMAIN_LABEL: &str = "domain";
/// The emitter label attached by Nervix to every Prometheus exposition series.
pub const PROMETHEUS_EMITTER_LABEL: &str = "emitter";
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

/// The metric family kind an exposition emitter exposes.
#[derive(
    Debug,
    Clone,
    Copy,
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
}

/// `METRIC '<name>' [HELP '<text>'] (COUNTER | GAUGE)`: the metric family an exposition emitter
/// publishes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct PrometheusExpositionMetric {
    pub name: PrometheusMetricName,
    pub help: Option<String>,
    pub kind: PrometheusMetricKind,
}

impl PrometheusExpositionMetric {
    /// What follows `METRIC` in canonical Plexus: `'<name>' [HELP '<text>'] (COUNTER | GAUGE)`.
    pub fn to_canonical_plexus(&self) -> String {
        let mut parts = vec![string_literal(self.name.as_str())];
        if let Some(help) = &self.help {
            parts.push(format!("HELP {}", string_literal(help)));
        }
        parts.push(self.kind.as_ref().to_owned());
        parts.join(" ")
    }
}

/// The closed `VALUES` contract of a Prometheus exposition emitter: one required `'value'` key
/// carrying an integer-family or `F64` value.
pub const PROMETHEUS_EXPOSITION_VALUE_FIELDS: &[MappedValueField] = &[MappedValueField {
    key: "value",
    value_type: MappedValueType::IntegerOrF64,
}];

/// Exact mapped value types of a Prometheus exposition emitter.
pub const PROMETHEUS_EXPOSITION_VALUE_TYPES: MappedValueTypes =
    MappedValueTypes::PrometheusExposition {
        values: PROMETHEUS_EXPOSITION_VALUE_FIELDS,
        label: MappedValueType::String,
    };

/// `METRIC '<name>' [HELP '<text>'] (COUNTER | GAUGE)`.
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

/// What a Prometheus exposition emitter holds and waits on: one bounded series table and no
/// network waits or driver limits.
const PROMETHEUS_EXPOSITION_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[DeclaredBuffer {
        holds: "the series held for exposition",
        bound: BufferBound::Bounded {
            capacity: BufferCapacity::Setting("MAX SERIES"),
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

/// A `PROMETHEUS EXPOSITION EMITTER` publishing counter or gauge series onto a domain's
/// `PROMETHEUS ENDPOINT`.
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
        properties: &[],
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
        }
    }

    fn mapped_value_types(&self) -> Option<MappedValueTypes> {
        Some(PROMETHEUS_EXPOSITION_VALUE_TYPES)
    }
}

/// One change an `ALTER PROMETHEUS EXPOSITION EMITTER` writes to the emitter's body.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum PrometheusExpositionEmitterChange {
    /// `SET METRIC '<name>' [HELP '<text>'] (COUNTER | GAUGE)`.
    Metric(PrometheusExpositionMetric),
    /// `SET MAX SERIES <n>`.
    MaxSeries(NonZeroU64),
    /// `SET VALUES { 'value' = <expression> }`.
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
                let items = crate::canonical::value_mapping_items(values)?;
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
}
