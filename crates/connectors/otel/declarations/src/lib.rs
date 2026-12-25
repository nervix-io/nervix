//! Driver-free declaration of the names the OpenTelemetry connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The OTEL client `CONFIG` keys, transport constraints, and the closed `VALUES`
//!   field contracts for `OTEL LOGS`, `OTEL TRACES` and `OTEL METRICS`, exposed through
//!   [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** OTLP protobuf/gRPC/HTTP drivers, Arrow arrays, Models or registry
//!   decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free OpenTelemetry connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the OpenTelemetry connector defines without its OTLP drivers"
    )
)]

use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigSchema, ClientConfigValue, ClosedValueField,
    ConnectorClientDeclaration, ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
    EmitterEntityKind, EmitterValuesDeclaration, MappedValueType, OtelEmitterEntity,
    UnsupportedValueFeature, ValueFieldPresence, ValueFieldRule, ValueShapeDeclaration,
};

pub const PROTOCOL_GRPC: &str = "grpc";
pub const PROTOCOL_HTTP_PROTOBUF: &str = "http/protobuf";
pub const COMPRESSION_GZIP: &str = "gzip";

pub const COMPRESSION: ClientConfigKey = ClientConfigKey::optional(
    "compression",
    ClientConfigValue::Choice(&[COMPRESSION_GZIP]),
);
pub const ENDPOINT: ClientConfigKey =
    ClientConfigKey::required("endpoint", ClientConfigValue::Url(&["http", "https"]));
pub const HEADERS: ClientConfigKey =
    ClientConfigKey::optional("headers", ClientConfigValue::PercentEncodedHeaders).secret();
pub const HTTP2_CONNECTION_WINDOW: ClientConfigKey = ClientConfigKey::HTTP2_CONNECTION_WINDOW;
pub const HTTP2_STREAM_WINDOW: ClientConfigKey = ClientConfigKey::HTTP2_STREAM_WINDOW;
pub const PROTOCOL: ClientConfigKey = ClientConfigKey::required(
    "protocol",
    ClientConfigValue::Choice(&[PROTOCOL_GRPC, PROTOCOL_HTTP_PROTOBUF]),
);
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT.as_required();
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA.only_for_scheme(ENDPOINT.name, "https");
pub const TLS_CERT: ClientConfigKey =
    ClientConfigKey::TLS_CERT.only_for_scheme(ENDPOINT.name, "https");
pub const TLS_KEY: ClientConfigKey =
    ClientConfigKey::TLS_KEY.only_for_scheme(ENDPOINT.name, "https");

/// Exact current decoding, shared by the public declaration and the manual.
pub const OTEL_HEADERS_FORMAT: &str = "comma-separated key=value pairs; split at the first '='; \
                                       trim surrounding whitespace; lowercase keys; \
                                       percent-decode values once as UTF-8; keep literal plus \
                                       signs; empty input means no headers";

/// Pairing declared independently of the selected OTLP transport.
pub const OTEL_TLS_ENDPOINT_RULE: &str = "tls_ca_file, tls_cert_file and tls_key_file require an \
                                          https endpoint for both grpc and http/protobuf; \
                                          tls_cert_file and tls_key_file must occur together";

pub const OTEL_ATTRIBUTES_ENCODING: &str = "DATETIME becomes RFC 3339 text; ARRAY and VEC may \
                                            nest; NULL attributes are omitted; BYTES and maps are \
                                            refused";
pub const OTEL_RESOURCE_ENCODING: &str =
    "literal expressions only, including nested literal arrays; one resource for the emitter";

/// The OTEL client configuration schema, shared by validation, completion, inspection and the
/// OTEL connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        COMPRESSION,
        ENDPOINT,
        HEADERS,
        HTTP2_CONNECTION_WINDOW,
        HTTP2_STREAM_WINDOW,
        PROTOCOL,
        TIMEOUT,
        TLS_CA,
        TLS_CERT,
        TLS_KEY,
    ],
    &[],
    &[],
);

/// Closed `VALUES` fields for `OTEL LOGS`.
pub mod log_fields {
    use super::*;

    pub const TIME: ClosedValueField = ClosedValueField {
        key: "time",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::Timestamp,
    };
    pub const SEVERITY_TEXT: ClosedValueField = ClosedValueField {
        key: "severity_text",
        presence: ValueFieldPresence::Optional,
        rule: ValueFieldRule::String,
    };
    pub const SEVERITY_NUMBER: ClosedValueField = ClosedValueField {
        key: "severity_number",
        presence: ValueFieldPresence::Optional,
        rule: ValueFieldRule::SeverityNumber,
    };
    pub const BODY: ClosedValueField = ClosedValueField {
        key: "body",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::String,
    };
    pub const TRACE_ID: ClosedValueField = ClosedValueField {
        key: "trace_id",
        presence: ValueFieldPresence::Optional,
        rule: ValueFieldRule::TraceId,
    };
    pub const SPAN_ID: ClosedValueField = ClosedValueField {
        key: "span_id",
        presence: ValueFieldPresence::Optional,
        rule: ValueFieldRule::SpanId,
    };

    pub const ALL: &[ClosedValueField] = &[
        TIME,
        SEVERITY_TEXT,
        SEVERITY_NUMBER,
        BODY,
        TRACE_ID,
        SPAN_ID,
    ];
}

/// Closed `VALUES` fields for `OTEL TRACES`.
pub mod trace_fields {
    use super::*;

    pub const TRACE_ID: ClosedValueField = ClosedValueField {
        key: "trace_id",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::TraceId,
    };
    pub const SPAN_ID: ClosedValueField = ClosedValueField {
        key: "span_id",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::SpanId,
    };
    pub const PARENT_SPAN_ID: ClosedValueField = ClosedValueField {
        key: "parent_span_id",
        presence: ValueFieldPresence::Optional,
        rule: ValueFieldRule::SpanId,
    };
    pub const NAME: ClosedValueField = ClosedValueField {
        key: "name",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::String,
    };
    pub const KIND: ClosedValueField = ClosedValueField {
        key: "kind",
        presence: ValueFieldPresence::Optional,
        rule: ValueFieldRule::SpanKind,
    };
    pub const START_TIME: ClosedValueField = ClosedValueField {
        key: "start_time",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::Timestamp,
    };
    pub const END_TIME: ClosedValueField = ClosedValueField {
        key: "end_time",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::Timestamp,
    };
    pub const STATUS_CODE: ClosedValueField = ClosedValueField {
        key: "status_code",
        presence: ValueFieldPresence::Optional,
        rule: ValueFieldRule::StatusCode,
    };
    pub const STATUS_MESSAGE: ClosedValueField = ClosedValueField {
        key: "status_message",
        presence: ValueFieldPresence::Optional,
        rule: ValueFieldRule::String,
    };

    pub const ALL: &[ClosedValueField] = &[
        TRACE_ID,
        SPAN_ID,
        PARENT_SPAN_ID,
        NAME,
        KIND,
        START_TIME,
        END_TIME,
        STATUS_CODE,
        STATUS_MESSAGE,
    ];
}

/// Closed `VALUES` fields for `OTEL METRICS` (`GAUGE` and `SUM`).
pub mod number_fields {
    use super::*;

    pub const TIME: ClosedValueField = ClosedValueField {
        key: "time",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::Timestamp,
    };
    pub const START_TIME: ClosedValueField = ClosedValueField {
        key: "start_time",
        presence: ValueFieldPresence::Delta,
        rule: ValueFieldRule::Timestamp,
    };
    pub const VALUE: ClosedValueField = ClosedValueField {
        key: "value",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::Number,
    };

    pub const ALL: &[ClosedValueField] = &[TIME, START_TIME, VALUE];
}

/// Closed `VALUES` fields for `OTEL METRICS` (`HISTOGRAM`).
pub mod histogram_fields {
    use super::*;

    pub const TIME: ClosedValueField = ClosedValueField {
        key: "time",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::Timestamp,
    };
    pub const START_TIME: ClosedValueField = ClosedValueField {
        key: "start_time",
        presence: ValueFieldPresence::Delta,
        rule: ValueFieldRule::Timestamp,
    };
    pub const COUNT: ClosedValueField = ClosedValueField {
        key: "count",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::Count,
    };
    pub const SUM: ClosedValueField = ClosedValueField {
        key: "sum",
        presence: ValueFieldPresence::Optional,
        rule: ValueFieldRule::Float,
    };
    pub const BUCKET_COUNTS: ClosedValueField = ClosedValueField {
        key: "bucket_counts",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::BucketCounts,
    };
    pub const EXPLICIT_BOUNDS: ClosedValueField = ClosedValueField {
        key: "explicit_bounds",
        presence: ValueFieldPresence::Required,
        rule: ValueFieldRule::ExplicitBounds,
    };
    pub const MIN: ClosedValueField = ClosedValueField {
        key: "min",
        presence: ValueFieldPresence::Optional,
        rule: ValueFieldRule::Float,
    };
    pub const MAX: ClosedValueField = ClosedValueField {
        key: "max",
        presence: ValueFieldPresence::Optional,
        rule: ValueFieldRule::Float,
    };

    pub const ALL: &[ClosedValueField] = &[
        TIME,
        START_TIME,
        COUNT,
        SUM,
        BUCKET_COUNTS,
        EXPLICIT_BOUNDS,
        MIN,
        MAX,
    ];
}

pub const LOGS_SHAPE_NAME: &str = "LOGS";
pub const TRACES_SHAPE_NAME: &str = "TRACES";
pub const NUMBER_SHAPE_NAME: &str = "GAUGE / SUM";
pub const HISTOGRAM_SHAPE_NAME: &str = "HISTOGRAM";

pub const OTEL_UNSUPPORTED_FEATURES: &[UnsupportedValueFeature] = &[
    UnsupportedValueFeature {
        feature: "exponential histograms and summaries",
        reason: "METRIC declares only GAUGE, SUM and explicit HISTOGRAM",
    },
    UnsupportedValueFeature {
        feature: "per-record resource and scope",
        reason: "RESOURCE is literal-only and SCOPE is fixed for the emitter",
    },
    UnsupportedValueFeature {
        feature: "span events and links",
        reason: "the closed span VALUES table has no event or link mapping",
    },
    UnsupportedValueFeature {
        feature: "trace_state",
        reason: "the closed span VALUES table does not map trace state",
    },
    UnsupportedValueFeature {
        feature: "log event_name and flags",
        reason: "the closed log VALUES table maps neither field",
    },
    UnsupportedValueFeature {
        feature: "exemplars",
        reason: "metric points expose values and attributes without exemplar mappings",
    },
    UnsupportedValueFeature {
        feature: "non-string log bodies",
        reason: "the log body field requires STRING",
    },
    UnsupportedValueFeature {
        feature: "bytes_value and map attributes",
        reason: "attributes admit scalars and nested ARRAY or VEC values; BYTES and maps are \
                 unavailable",
    },
    UnsupportedValueFeature {
        feature: "scope attributes",
        reason: "SCOPE declares only a name and optional version",
    },
    UnsupportedValueFeature {
        feature: "OTLP/JSON",
        reason: "the client declares only grpc and http/protobuf",
    },
];

pub const LOGS_VALUES: EmitterValuesDeclaration = EmitterValuesDeclaration {
    entity: EmitterEntityKind::Otel(OtelEmitterEntity::Logs),
    shapes: &[ValueShapeDeclaration {
        shape: LOGS_SHAPE_NAME,
        fields: log_fields::ALL,
    }],
    attributes_type: Some(MappedValueType::Attribute),
    resource_type: Some(MappedValueType::Literal),
    labels_type: None,
    attributes_encoding: OTEL_ATTRIBUTES_ENCODING,
    resource_encoding: OTEL_RESOURCE_ENCODING,
    unsupported: OTEL_UNSUPPORTED_FEATURES,
};

pub const TRACES_VALUES: EmitterValuesDeclaration = EmitterValuesDeclaration {
    entity: EmitterEntityKind::Otel(OtelEmitterEntity::Traces),
    shapes: &[ValueShapeDeclaration {
        shape: TRACES_SHAPE_NAME,
        fields: trace_fields::ALL,
    }],
    attributes_type: Some(MappedValueType::Attribute),
    resource_type: Some(MappedValueType::Literal),
    labels_type: None,
    attributes_encoding: OTEL_ATTRIBUTES_ENCODING,
    resource_encoding: OTEL_RESOURCE_ENCODING,
    unsupported: OTEL_UNSUPPORTED_FEATURES,
};

pub const METRICS_VALUES: EmitterValuesDeclaration = EmitterValuesDeclaration {
    entity: EmitterEntityKind::Otel(OtelEmitterEntity::Metrics),
    shapes: &[
        ValueShapeDeclaration {
            shape: NUMBER_SHAPE_NAME,
            fields: number_fields::ALL,
        },
        ValueShapeDeclaration {
            shape: HISTOGRAM_SHAPE_NAME,
            fields: histogram_fields::ALL,
        },
    ],
    attributes_type: Some(MappedValueType::Attribute),
    resource_type: Some(MappedValueType::Literal),
    labels_type: None,
    attributes_encoding: OTEL_ATTRIBUTES_ENCODING,
    resource_encoding: OTEL_RESOURCE_ENCODING,
    unsupported: OTEL_UNSUPPORTED_FEATURES,
};

/// The unified name declaration of the OpenTelemetry connector.
pub struct OtelDeclarations;

impl ConnectorDeclarations for OtelDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Otel,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Otel,
            schema: CLIENT_CONFIG,
            constraints: &[OTEL_HEADERS_FORMAT, OTEL_TLS_ENDPOINT_RULE],
        }],
        properties: &[],
        values: &[LOGS_VALUES, TRACES_VALUES, METRICS_VALUES],
    };
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    #[test]
    fn defined_names_expose_otel_client_schema_and_all_three_closed_value_contracts() {
        let names = OtelDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::Otel);
        assert_eq!(names.clients.len(), 1);
        assert_eq!(names.clients[0].schema, CLIENT_CONFIG);
        assert!(names.properties.is_empty());
        assert_eq!(names.values.len(), 3);
        assert_eq!(log_fields::ALL.len(), 6);
        assert_eq!(trace_fields::ALL.len(), 9);
        assert_eq!(number_fields::ALL.len(), 3);
        assert_eq!(histogram_fields::ALL.len(), 8);
    }
}
