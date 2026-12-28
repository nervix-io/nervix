//! Pure model-size checks against a captured committed cluster policy.
//!
//! Layer: decisions.
//! - **Owns.** Checking model requirements against the policy used to plan their publication.
//! - **Depends on.** Typed Models, parameter values and registry refusals.
//! - **Must not know.** Consensus, locks, runtime tasks or sessions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns parameter-dependent model validation")
)]

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_models::{ClusterParameterKey, ClusterParameterValues, DomainName, Model};

use super::RegistryError;

pub(crate) fn validate_resource_parameters(
    resources: &[nervix_models::ResourceVersion],
    parameters: &ClusterParameterValues,
) -> error_stack::Result<(), RegistryError> {
    struct Requirement {
        parameter: ClusterParameterKey,
        actual: u64,
        maximum: u64,
    }

    for resource in resources {
        for Requirement {
            parameter,
            actual,
            maximum,
        } in [
            Requirement {
                parameter: ClusterParameterKey::ResourceMaxArchiveBytes,
                actual: resource.archive_bytes,
                maximum: parameters.resource_max_archive_bytes(),
            },
            Requirement {
                parameter: ClusterParameterKey::ResourceMaxExtractedBytes,
                actual: resource.total_bytes,
                maximum: parameters.resource_max_extracted_bytes(),
            },
            Requirement {
                parameter: ClusterParameterKey::ResourceMaxFileCount,
                actual: resource.file_count,
                maximum: parameters.resource_max_file_count(),
            },
        ] {
            if actual > maximum {
                return Err(Report::new(RegistryError::ResourceParameterLimit {
                    resource: resource.id.clone(),
                    parameter,
                    actual,
                    maximum,
                }));
            }
        }
    }
    Ok(())
}

fn validate_ingestor_header_parameters(
    domain: &DomainName,
    ingestor: &nervix_models::CreateIngestor,
    parameters: &ClusterParameterValues,
    clients: &std::collections::BTreeMap<
        nervix_models::ClientName,
        &nervix_models::CreateClientHttp,
    >,
    check: impl Fn(ClusterParameterKey, u64, u64) -> error_stack::Result<(), RegistryError>,
) -> error_stack::Result<(), RegistryError> {
    if let Some(nervix_models::IngestorEntity::Websockets(
        nervix_models::WebsocketsIngestor::Connection(source),
    )) = ingestor.input.transport_entity()
    {
        let headers = nervix_models::WebsocketsUpgradeHeaders::parse(&source.headers)
            .change_context(RegistryError::InvalidWebsocketsUpgradeHeaders {
                domain: domain.clone(),
                ingestor: ingestor.name.clone().into(),
            })?;
        check(
            ClusterParameterKey::HttpHeaderFields,
            headers.iter().count().arch_into(),
            parameters.http_header_fields(),
        )?;
        let mut total = 0_u64;
        for (name, value) in headers.iter() {
            let bytes = name
                .as_str()
                .len()
                .checked_add(value.as_str().len())
                .assured("literal header bytes fit the process address space");
            let bytes: u64 = bytes.arch_into();
            check(
                ClusterParameterKey::HttpHeaderBytes,
                bytes,
                parameters.http_header_bytes(),
            )?;
            total = total
                .checked_add(bytes)
                .assured("literal headers fit the process address space");
        }
        check(
            ClusterParameterKey::HttpHeaderBytes,
            total,
            parameters.http_header_bytes(),
        )?;
    }
    if let Some(nervix_models::IngestorEntity::Http(nervix_models::HttpIngestor::Request(source))) =
        ingestor.input.transport_entity()
    {
        validate_request_header_parameters(
            &source.headers,
            clients.get(&source.client).copied(),
            parameters,
            &check,
        )?;
    }
    Ok(())
}

/// Holds `headers`, the `HEADERS` an HTTP request declares through `client`, to the committed
/// header bounds: each field, their count and their total. A client secret whose value is not
/// known yet counts its name alone.
fn validate_request_header_parameters(
    headers: &[nervix_models::HttpRequestHeader],
    client: Option<&nervix_models::CreateClientHttp>,
    parameters: &ClusterParameterValues,
    check: &impl Fn(ClusterParameterKey, u64, u64) -> error_stack::Result<(), RegistryError>,
) -> error_stack::Result<(), RegistryError> {
    let mut fields = std::collections::BTreeMap::<String, u64>::new();
    for header in headers {
        let value_bytes = match header.known_value_from(client) {
            Some(value) => value.len(),
            None => 0,
        };
        let bytes = header
            .name
            .len()
            .checked_add(value_bytes)
            .assured("literal header bytes fit the process address space");
        check(
            ClusterParameterKey::HttpHeaderBytes,
            bytes.arch_into(),
            parameters.http_header_bytes(),
        )?;
        fields.insert(header.name.to_ascii_lowercase(), value_bytes.arch_into());
    }
    check(
        ClusterParameterKey::HttpHeaderFields,
        fields.len().arch_into(),
        parameters.http_header_fields(),
    )?;
    let total = fields.iter().fold(0_u64, |total, (name, value_bytes)| {
        total
            .checked_add(name.len().arch_into())
            .assured("literal headers fit the process address space")
            .checked_add(*value_bytes)
            .assured("literal headers fit the process address space")
    });
    check(
        ClusterParameterKey::HttpHeaderBytes,
        total,
        parameters.http_header_bytes(),
    )
}

pub(crate) fn validate_model_parameters<'a>(
    domain: &DomainName,
    models: impl IntoIterator<Item = &'a Model>,
    parameters: &ClusterParameterValues,
) -> error_stack::Result<(), RegistryError> {
    let models = models.into_iter().collect::<Vec<_>>();
    let clients = models
        .iter()
        .filter_map(|model| match model {
            Model::ClientHttp(client) => Some((client.name.clone(), client)),
            _ => None,
        })
        .collect();
    let label_limits = nervix_models::EntityLabelLimits::from(parameters);
    for model in &models {
        model
            .labels()
            .validate(&label_limits)
            .map_err(|error| RegistryError::invalid_model(domain, model.name().as_str(), error))?;
        let check = |parameter: ClusterParameterKey, actual: u64, maximum: u64| {
            if actual > maximum {
                Err(Report::new(RegistryError::ClusterParameterLimit {
                    domain: domain.clone(),
                    node: model.node_ref(),
                    parameter,
                    actual,
                    maximum,
                }))
            } else {
                Ok(())
            }
        };
        match model {
            Model::Ingestor(ingestor) => {
                validate_ingestor_header_parameters(domain, ingestor, parameters, &clients, check)?;
            }
            Model::Udf(udf) => check(
                ClusterParameterKey::UdfCodeBytes,
                udf.code.len().arch_into(),
                parameters.udf_code_bytes(),
            )?,
            Model::Emitter(emitter) => {
                if let Some(batch) = emitter.batch {
                    check(
                        ClusterParameterKey::MaxBatchMessages,
                        u64::from(batch.max_messages.get().get()),
                        parameters.max_batch_messages(),
                    )?;
                    if matches!(
                        emitter.connector.as_ref(),
                        nervix_models::EmitterEntity::Client(_)
                    ) {
                        check(
                            ClusterParameterKey::ClientConsumerSessionBytes,
                            batch.max_size.bytes().get(),
                            parameters.client_consumer_session_bytes(),
                        )?;
                    }
                }
                if let nervix_models::EmitterEntity::Http(nervix_models::HttpEmitter::Request(
                    request,
                )) = emitter.connector.as_ref()
                {
                    validate_request_header_parameters(
                        &request.headers,
                        clients.get(&request.client).copied(),
                        parameters,
                        &check,
                    )?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::{
        AckMode, ClientName, ClusterParameterChange, ClusterParameterUpdates, CreateEmitter,
        EmitterBody, EmitterEntity, EmitterName, FlushPolicy, HttpEmitter, HttpRequestEmitter,
        HttpRequestHeader, HttpRequestHeaderValue, HttpRequestPublishingMode, ProcessorInputs,
        RelayName, RetryPolicy, RouteConstruction,
    };

    use super::*;

    fn emitter(headers: Vec<HttpRequestHeader>) -> Model {
        Model::Emitter(CreateEmitter {
            labels: Default::default(),
            memory_request: None,
            instances: nervix_models::EmitterInstances::ONE,
            name: EmitterName::parse("headers").assured("the fixture emitter name is valid"),
            from: ProcessorInputs::single(
                RelayName::parse("events").assured("the fixture relay name is valid"),
            ),
            body: EmitterBody::WithoutBody,
            connector: Box::new(EmitterEntity::Http(HttpEmitter::Request(
                HttpRequestEmitter {
                    mode: HttpRequestPublishingMode::Ack {
                        retry_policy: nervix_models::EmitterRetryPolicy {
                            pacing: RetryPolicy {
                                backoff: "100ms".to_string(),
                                max_backoff: "1s".to_string(),
                            },
                            give_up_after: None,
                            lost_in_flight: None,
                        },
                    },
                    client: ClientName::parse("api").assured("the fixture client name is valid"),
                    method: "POST".to_string(),
                    path: "/events".to_string(),
                    headers,
                    responses: nervix_models::HttpResponseRules::every_status(
                        nervix_models::HttpResponseOutcome::Retry,
                    ),
                },
            ))),
            batch: None,
            envelope: Default::default(),
            flush_policy: FlushPolicy::Immediate,
            error_arms: nervix_models::ErrorArms::NONE,
            mode: AckMode::Attached,
            construction: RouteConstruction::default(),
            materialized_state: Vec::new(),
        })
    }

    fn parameters(fields: u64, bytes: u64) -> ClusterParameterValues {
        let updates = ClusterParameterUpdates::try_from(vec![
            ClusterParameterChange::HttpHeaderFields(fields),
            ClusterParameterChange::HttpHeaderBytes(bytes),
        ])
        .assured("the fixture assigns each header bound once");
        ClusterParameterValues::default()
            .changed(&updates)
            .assured("the fixture header bounds are positive")
    }

    fn polling_headers(headers: Vec<nervix_models::HttpRequestHeader>) -> Model {
        use nervix_models::{
            CodecName, CreateIngestor, HttpIngestor, HttpRequestIngestMode, HttpRequestIngestor,
            IngestQuiesceMode, IngestorEntity, IngestorInput, IngestorName, TransportIngestorInput,
        };

        Model::Ingestor(CreateIngestor {
            labels: Default::default(),
            memory_request: None,
            name: IngestorName::parse("polling").assured("the fixture name is valid"),
            output_routes: crate::registry::test_fixtures::unparametrized_transforming_outputs(
                "events",
            ),
            input: IngestorInput::Transport(TransportIngestorInput {
                source: IngestorEntity::Http(HttpIngestor::Request(HttpRequestIngestor {
                    client: ClientName::parse("api").assured("the fixture client is valid"),
                    method: "GET".to_string(),
                    headers,
                    max_body_size: None,
                    responses: nervix_models::HttpResponseRules::every_status(
                        nervix_models::HttpResponseOutcome::Retry,
                    ),
                    every: "1s".parse().assured("the fixture cadence is positive"),
                    mode: HttpRequestIngestMode::NoAck,
                    quiesce: IngestQuiesceMode::Suspend,
                })),
                codec: CodecName::parse("events").assured("the fixture codec is valid"),
            }),
            timestamp_source: None,
            error_arms: nervix_models::ErrorArms::NONE,
            filter_where: None,
        })
    }

    fn websocket_headers(headers: Vec<nervix_models::WebsocketsUpgradeHeader>) -> Model {
        let Model::Ingestor(mut ingestor) = polling_headers(Vec::new()) else {
            unreachable!("the fixture builds an ingestor");
        };
        ingestor.input =
            nervix_models::IngestorInput::Transport(nervix_models::TransportIngestorInput {
                source: nervix_models::IngestorEntity::Websockets(
                    nervix_models::WebsocketsIngestor::Connection(
                        nervix_models::WebsocketsConnectionIngestor {
                            client: ClientName::parse("api").assured("the fixture client is valid"),
                            headers,
                            mode: nervix_models::WebsocketsIngestMode::NoAck,
                            rate_limits: nervix_models::RateLimits::NONE,
                            quiesce: nervix_models::IngestQuiesceMode::Drop,
                        },
                    ),
                ),
                codec: nervix_models::CodecName::parse("events")
                    .assured("the fixture codec is valid"),
            });
        Model::Ingestor(ingestor)
    }

    #[test]
    fn websocket_header_requirements_use_committed_caps_and_the_canonical_offer() {
        let domain = DomainName::parse("scope").assured("the fixture domain is valid");
        let header = |name: &str, value: &str| nervix_models::WebsocketsUpgradeHeader {
            name: name.to_string(),
            value: value.to_string(),
        };
        let model = websocket_headers(vec![
            header("x-key", "v"),
            header("Sec-WebSocket-Protocol", "chat, events"),
        ]);
        validate_model_parameters(&domain, [&model], &parameters(2, 39))
            .assured("canonical fields need exactly39bytes and two fields");
        let fields = validate_model_parameters(&domain, [&model], &parameters(1, 39))
            .expect_err("the offer is one of the two application fields");
        assert!(matches!(
            fields.current_context(),
            RegistryError::ClusterParameterLimit {
                parameter: ClusterParameterKey::HttpHeaderFields,
                actual: 2,
                maximum: 1,
                ..
            }
        ));
        let bytes = validate_model_parameters(&domain, [&model], &parameters(2, 38))
            .expect_err("the complete canonical envelope needs39bytes");
        assert!(matches!(
            bytes.current_context(),
            RegistryError::ClusterParameterLimit {
                parameter: ClusterParameterKey::HttpHeaderBytes,
                actual: 39,
                maximum: 38,
                ..
            }
        ));
        let model = websocket_headers(
            (0..129)
                .map(|index| header(&format!("x-field-{index}"), "v"))
                .collect(),
        );
        validate_model_parameters(&domain, [&model], &parameters(129, 4096))
            .assured("a raised committed field cap admits the complete upgrade");
        let value = "v".repeat(32 * 1024);
        let model = websocket_headers(vec![header("x-key", &value)]);
        validate_model_parameters(&domain, [&model], &parameters(1, 32773))
            .assured("a raised committed byte cap admits the complete upgrade");
        let bytes = validate_model_parameters(&domain, [&model], &parameters(1, 32772))
            .expect_err("the individual field also keeps its captured byte cap");
        assert!(matches!(
            bytes.current_context(),
            RegistryError::ClusterParameterLimit {
                parameter: ClusterParameterKey::HttpHeaderBytes,
                actual: 32773,
                maximum: 32772,
                ..
            }
        ));
    }

    #[test]
    fn polling_header_requirements_use_the_committed_caps() {
        let domain = DomainName::parse("scope").assured("the fixture domain is valid");
        let model = polling_headers(vec![nervix_models::HttpRequestHeader {
            name: "X-KEY".to_string(),
            value: nervix_models::HttpRequestHeaderValue::Literal("bb".to_string()),
        }]);
        validate_model_parameters(&domain, [&model], &parameters(1, 7))
            .assured("the complete literal field fits the committed cap");
        let error = validate_model_parameters(&domain, [&model], &parameters(1, 6))
            .expect_err("the complete retained header needs seven bytes");
        assert!(matches!(
            error.current_context(),
            RegistryError::ClusterParameterLimit {
                parameter: ClusterParameterKey::HttpHeaderBytes,
                actual: 7,
                maximum: 6,
                ..
            }
        ));
        let model = polling_headers(
            (0..129)
                .map(|index| nervix_models::HttpRequestHeader {
                    name: format!("x-key-{index}"),
                    value: nervix_models::HttpRequestHeaderValue::Literal("a".to_string()),
                })
                .collect(),
        );
        validate_model_parameters(&domain, [&model], &parameters(129, 4096))
            .assured("a raised committed cap admits every literal header");
        let error = validate_model_parameters(&domain, [&model], &parameters(128, 4096))
            .expect_err("the model needs its complete distinct-field count");
        assert!(matches!(
            error.current_context(),
            RegistryError::ClusterParameterLimit {
                parameter: ClusterParameterKey::HttpHeaderFields,
                actual: 129,
                maximum: 128,
                ..
            }
        ));
    }

    #[test]
    fn polling_client_secret_headers_count_known_values_and_templated_names() {
        use nervix_models::{
            ClientConfigEntry, CreateClientHttp, HttpRequestHeader, HttpRequestHeaderValue,
        };

        let domain = DomainName::parse("scope").assured("the fixture domain is valid");
        let model = polling_headers(vec![HttpRequestHeader {
            name: "x-key".to_string(),
            value: HttpRequestHeaderValue::ClientSecret("secret.payload".to_string()),
        }]);
        for (value, minimum_bytes) in [("bb", 7), ("{{ token }}", 5)] {
            let client = Model::ClientHttp(CreateClientHttp {
                labels: Default::default(),
                max_requests: None,
                name: ClientName::parse("api").assured("the fixture client is valid"),
                mount: None,
                config: vec![
                    ClientConfigEntry {
                        key: "endpoint".to_string(),
                        value: "http://example.invalid".to_string(),
                    },
                    ClientConfigEntry {
                        key: "timeout_ms".to_string(),
                        value: "5000".to_string(),
                    },
                    ClientConfigEntry {
                        key: "secret.payload".to_string(),
                        value: value.to_string(),
                    },
                ]
                .into(),
            });
            validate_model_parameters(&domain, [&model, &client], &parameters(1, minimum_bytes))
                .assured("every known byte fits the captured policy");
            let error = validate_model_parameters(
                &domain,
                [&model, &client],
                &parameters(1, minimum_bytes - 1),
            )
            .expect_err("the known name and resolved value must fit");
            assert!(
                matches!(error.current_context(), RegistryError::ClusterParameterLimit {
                parameter: ClusterParameterKey::HttpHeaderBytes, actual, maximum, ..
            } if *actual == minimum_bytes && *maximum == minimum_bytes - 1)
            );
        }
    }

    #[test]
    fn polling_size_checks_leave_unresolved_client_secrets_to_graph_validation() {
        use nervix_models::{
            ClientConfigEntry, CreateClientHttp, HttpRequestHeader, HttpRequestHeaderValue,
        };

        let domain = DomainName::parse("scope").assured("the fixture domain is valid");
        let model = polling_headers(vec![HttpRequestHeader {
            name: "x-key".to_string(),
            value: HttpRequestHeaderValue::ClientSecret("secret.future".to_string()),
        }]);
        let client = Model::ClientHttp(CreateClientHttp {
            labels: Default::default(),
            max_requests: None,
            name: ClientName::parse("api").assured("the fixture client is valid"),
            mount: None,
            config: vec![
                ClientConfigEntry {
                    key: "endpoint".to_string(),
                    value: "http://example.invalid".to_string(),
                },
                ClientConfigEntry {
                    key: "timeout_ms".to_string(),
                    value: "5000".to_string(),
                },
            ]
            .into(),
        });
        for models in [vec![&model], vec![&model, &client]] {
            validate_model_parameters(&domain, models, &parameters(1, 5)).assured(
                "sizing retains the known name while graph validation owns unresolved bindings",
            );
        }
    }

    #[test]
    fn the_maximum_application_header_count_leaves_transport_capacity() {
        let maximum = usize::try_from(nervix_models::HttpHeaderFields::MAXIMUM)
            .assured("the native header maximum fits this target");
        let mut headers = http::HeaderMap::with_capacity(maximum);
        for index in 0..maximum {
            let name = http::header::HeaderName::from_bytes(format!("x-limit-{index}").as_bytes())
                .assured("the generated header name is valid");
            headers
                .try_insert(name, http::header::HeaderValue::from_static("v"))
                .assured("each field up to the declared maximum fits the native map");
        }
        assert_eq!(headers.len(), maximum);
        let transport_names = [
            http::header::ACCEPT,
            http::header::ACCEPT_ENCODING,
            http::header::AUTHORIZATION,
            http::header::CONTENT_LENGTH,
            http::header::CONTENT_TYPE,
            http::header::HOST,
            http::header::PROXY_AUTHORIZATION,
            http::header::REFERER,
            http::header::TRANSFER_ENCODING,
            http::header::USER_AGENT,
        ];
        let transport_fields = transport_names.len();
        for name in transport_names {
            headers
                .try_insert(name, http::header::HeaderValue::from_static("v"))
                .assured("the application maximum leaves room for transport-owned fields");
        }
        assert_eq!(headers.len(), maximum + transport_fields);
    }

    #[test]
    fn resource_parameters_accept_exact_bounds_and_identify_each_exceeded_requirement() {
        use nervix_models::{
            ClusterNodeName, ResourceId, ResourceName, ResourceVersion, Timestamp,
        };

        struct RefusedResourceBound {
            change: ClusterParameterChange,
            parameter: ClusterParameterKey,
            actual: u64,
            maximum: u64,
        }

        let resource = ResourceVersion {
            id: ResourceId::new(
                DomainName::parse("scope").assured("the fixture domain name is valid"),
                ResourceName::parse("bundle").assured("the fixture resource name is valid"),
                1,
            ),
            root_checksum: "0".repeat(64),
            manifest_checksum: "0".repeat(64),
            file_count: 3,
            total_bytes: 20,
            archive_bytes: 10,
            created_at: Timestamp::from_unix_nanos(0),
            created_by_node: ClusterNodeName::parse("node-1")
                .assured("the fixture node name is valid"),
        };
        let updates = ClusterParameterUpdates::try_from(vec![
            ClusterParameterChange::ResourceMaxArchiveBytes(10),
            ClusterParameterChange::ResourceMaxExtractedBytes(20),
            ClusterParameterChange::ResourceMaxFileCount(3),
        ])
        .assured("the fixture assigns each resource bound once");
        let exact = ClusterParameterValues::default()
            .changed(&updates)
            .assured("the fixture resource bounds are positive");
        validate_resource_parameters(std::slice::from_ref(&resource), &exact)
            .assured("an existing resource fits all three exact bounds");

        for refused in [
            RefusedResourceBound {
                change: ClusterParameterChange::ResourceMaxArchiveBytes(9),
                parameter: ClusterParameterKey::ResourceMaxArchiveBytes,
                actual: 10,
                maximum: 9,
            },
            RefusedResourceBound {
                change: ClusterParameterChange::ResourceMaxExtractedBytes(19),
                parameter: ClusterParameterKey::ResourceMaxExtractedBytes,
                actual: 20,
                maximum: 19,
            },
            RefusedResourceBound {
                change: ClusterParameterChange::ResourceMaxFileCount(2),
                parameter: ClusterParameterKey::ResourceMaxFileCount,
                actual: 3,
                maximum: 2,
            },
        ] {
            let updates = ClusterParameterUpdates::try_from(vec![refused.change])
                .assured("the fixture changes one bound");
            let limits = exact
                .changed(&updates)
                .assured("each lower fixture bound is positive");
            let error = validate_resource_parameters(std::slice::from_ref(&resource), &limits)
                .expect_err("the resource exceeds the lower bound");
            assert_eq!(
                error.current_context(),
                &RegistryError::ResourceParameterLimit {
                    resource: resource.id.clone(),
                    parameter: refused.parameter,
                    actual: refused.actual,
                    maximum: refused.maximum,
                }
            );
        }
    }

    #[test]
    fn emitter_header_requirements_use_the_committed_caps() {
        let domain = DomainName::parse("scope").assured("the fixture domain name is valid");
        let header = |name: &str, value: &str| HttpRequestHeader {
            name: name.to_string(),
            value: HttpRequestHeaderValue::Literal(value.to_string()),
        };
        let model = emitter(vec![header("X-KEY", "bb"), header("x-second", "ccc")]);
        // Seven bytes and eleven: eighteen in all.
        validate_model_parameters(&domain, [&model], &parameters(2, 18))
            .assured("both complete literal fields fit the committed caps");
        for (limits, parameter, actual, maximum) in [
            (
                parameters(1, 18),
                ClusterParameterKey::HttpHeaderFields,
                2,
                1,
            ),
            (
                parameters(2, 17),
                ClusterParameterKey::HttpHeaderBytes,
                18,
                17,
            ),
            (
                parameters(2, 10),
                ClusterParameterKey::HttpHeaderBytes,
                11,
                10,
            ),
        ] {
            let error = validate_model_parameters(&domain, [&model], &limits)
                .expect_err("the declared headers exceed the proposed bound");
            assert_eq!(
                error.current_context(),
                &RegistryError::ClusterParameterLimit {
                    domain: domain.clone(),
                    node: model.node_ref(),
                    parameter,
                    actual,
                    maximum,
                }
            );
        }
    }
}
