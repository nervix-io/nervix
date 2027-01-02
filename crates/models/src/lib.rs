//! The Models and the vocabulary every other layer speaks.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** Every Plexus Model, validated name and HTTP request-field types, `Timestamp`, branch
//!   and node references, the index that keys a domain's Models by the node each one configures,
//!   structured message errors, and the canonical Plexus rendering of a Model.
//! - **Depends on.** Serialization and primitive crates, and Arrow's schema types behind the
//!   `arrow` feature for the one Arrow data type each schema type is represented as.
//! - **Must not know.** How a Model was parsed, validated, scheduled or executed. No parser span,
//!   no registry state, no Arrow array and no Tokio type belongs here.
//!
//! This crate breaks its own contract. It also carries replicated control-plane state —
//! `ClusterSchedule`, `DomainState`, `ResourceVersionStatus` and their neighbours — which belongs to
//! consensus, and the interconnect's wire values in `remote`, which belong to the transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

mod admission;
mod archived_count;
#[cfg(feature = "arrow")]
mod arrow_types;
mod backup;
mod byte_size;
mod canonical;
mod client_consumer;
mod client_producer;
mod cluster_node;
mod cluster_parameters;
mod cluster_status;
mod command;
mod completion;
mod connector;
mod construction_alteration;
mod data_plane_settings;
mod database_settings;
pub use data_plane_settings::*;
mod decimal_type;
mod domain_clock;
mod domain_memory;
mod domain_stop;
mod domain_sync;
mod duration_text;
mod duration_value;
mod emitter;
mod emitter_batch;
mod emitter_envelope;
mod emitter_instances;
mod entity_drop;
mod entity_labels;
mod error_arm;
mod execution_unit;
mod expression;
mod gpu_memory;
mod held_memory;
mod http_request;
mod inferencer_model_fingerprint;
mod inferencer_state_summary;
mod ingestor_input;
mod json_path;
mod listener_bounds;
mod local_database;
pub use local_database::*;
mod memory_plan;
mod memory_reading;
mod memory_request;
mod message_error;
mod model_index;
mod name_spelling;
mod names;
mod node_capabilities;
mod node_definition;
pub use database_settings::*;
mod checkpoint_lineage;
mod node_endpoint;
mod node_loss;
mod node_operations;
mod node_record;
mod node_selector;
mod node_state;
mod parametrizer_partitions;
pub use node_selector::{NODE_SCOPE, NODE_TAG_FUNCTION, NodeSelectorField};
mod node_ref;
mod operation;
mod partition_epoch;
mod partition_topology;
mod password_credential;
mod physical_memory;
mod placement;
mod prerequisites;
pub use node_operations::*;
pub use node_state::{
    OwnershipStateComponent, StateChangeOperation, StateOrigin, StateReplication, StateTable,
};
pub use password_credential::{
    CredentialRevision, PasswordCost, PasswordCredential, PasswordProfileError, UserPassword,
};
mod mqtt_session_retirement;
mod processor;
mod quiesce;
mod rebind_resource;
mod relay;
mod relay_access;
mod remote;
mod remote_branch_key;
mod resource;
mod resource_binding;
mod restore;
mod run_admission;
mod schedule;
mod scheduled_domain;
pub use mqtt_session_retirement::OwedSessionRetirements;
mod schema;
mod schema_definition;
mod schema_fingerprint;
pub use schema_definition::{SchemaDefinition, SchemaRef, processor_key_metadata_field};
mod settings;
mod shutdown_settings;
pub use shutdown_settings::*;
mod state_change;
mod state_inspection;
mod state_inspection_catalog;
mod state_inspection_settings;
mod state_table_position;
mod statement;
mod sync_report;
mod timestamp;
mod udf;
mod unit_move;
mod unit_placement;
mod user_access;
mod user_inspection;
mod vhost_hostnames;
mod wasm_state_generation;
mod wasm_state_inspection;
mod window_model_digest;
mod wire_schema_definition;
pub use admission::{AdmissionVerdict, AdmissionVerdicts, AdmissionVerdictsTextError};
pub use archived_count::{ArchivedCountError, CountAsU64};
pub use backup::{
    ArchiveDigest, Backup, BackupArchiveSummary, BackupCapture, BackupCut, BackupCutKind,
    BackupDomainSummary, BackupQuiesceCounters, BackupResources, BackupScope, DescribeBackup,
};
pub use byte_size::ByteSize;
pub use canonical::{
    CanonicalPlexusError, EmitterPayloadContainer, EmitterPayloadPresentation, EntityPresentation,
    PLEXUS_LANGUAGE_VERSION, alter_avro_wire_schema_to_canonical_plexus,
    alter_cbor_wire_schema_to_canonical_plexus, alter_json_wire_schema_to_canonical_plexus,
    canonical_plexus_document, expression_to_plexus, ingest_quiesce_to_plexus,
    ingestor_input_body_to_plexus, string_literal,
};
pub use checkpoint_lineage::{CheckpointLineage, CheckpointRevision};
pub use client_consumer::{
    ClientConsumerLimits, MAX_CLIENT_CONSUMER_BATCHES, MAX_CLIENT_CONSUMERS_PER_SESSION,
};
pub use client_producer::{
    ClientAttachmentId, ClientBatchDefect, ClientBatchRowVerdict, ClientBatchSplit,
    ClientEndpointContract, ClientOutcomeUncertainty, ClientProcessingFailure,
    ClientProducerAdmission, ClientProducerDescription, ClientProducerEndReason,
    ClientProducerGrant, ClientProducerLimits, ClientProducerPolicy, ClientProducerRefusal,
    ClientRowOutcome, ClientRowResult, ClientSubmissionOutcome, ClientSubmissionRefusal,
    ClientSubmissionRows, MAX_CLIENT_PRODUCER_BATCHES, MAX_CLIENT_PRODUCERS_PER_SESSION,
    MAX_CLIENT_ROW_DETAIL_BYTES, split_client_batch,
};
pub use cluster_node::{ClusterNodeIdentity, ClusterNodeIncarnation, CoordinationIdentity};
pub use cluster_parameters::*;
pub use cluster_status::{
    ClusterStatus, NodeGraphs, RefusedGraphs, UnderReplicatedUnit, domain_under_replicated_units,
    under_replicated_units,
};
pub use command::{
    CommandExecutionReference, CommandExecutionReferenceError,
    CommandExecutionReferenceTimestampError,
};
pub use completion::{
    BuiltinFunctionScope, CodecDirection, KeyedProcessor, RelayQuestion, RelayRule,
    SemanticReference, StateTableTarget, WindowRouteValue,
};
pub use connector::{
    AcknowledgementConfirmation, AlterClient, AlterClientError, AlterClientOperation,
    AzureBlobConfigEntry, BIGQUERY_APPEND_REQUEST, BIGQUERY_APPEND_STREAM_REQUESTS,
    BIGQUERY_ERROR_CODES, BIGQUERY_GRPC_RESPONSE_BYTES, BIGQUERY_HTTP2_CONNECTION_WINDOW_BYTES,
    BIGQUERY_HTTP2_STREAM_WINDOW_BYTES, BIGQUERY_MAX_APPEND_ROWS_BYTES,
    BIGQUERY_SIGN_IN_REPLY_BYTES, BIGQUERY_STORE_ENCODINGS, BIGQUERY_TABLE_METADATA_BYTES,
    BigQueryConfigEntry, BigQueryEmitter, BigQueryEmitterChange, BigQueryEmitterEntity,
    BigQueryTableEmitter, BigQueryTableEmitterChange, BigQueryTableEmitterMode, BigQueryTableName,
    BigQueryTablePublishingMode, BigQueryValueMapping, BufferBound, BufferCapacity, BufferCounting,
    BufferLimit, BufferLimitScope, BufferLimitUnit, BufferName, BufferOverflow, BufferOwner,
    CLICKHOUSE_EXCEPTION_NAMES, CLICKHOUSE_PAYLOAD_TOO_LARGE, CLICKHOUSE_REQUEST_ENTITY_TOO_LARGE,
    CLICKHOUSE_STORE_ENCODINGS, CLIENT_CONFIG_REDACTION, ChoiceRequirement, ClickHouseConfigEntry,
    ClickHouseEmitter, ClickHouseEmitterChange, ClickHouseEmitterEntity, ClickHouseTableEmitter,
    ClickHouseTableEmitterChange, ClickHouseTableEmitterMode, ClickHouseTableName,
    ClickHouseTablePublishingMode, ClickHouseValueMapping, ClientConfig, ClientConfigAlias,
    ClientConfigBlock, ClientConfigChoice, ClientConfigEntity, ClientConfigEntry, ClientConfigFile,
    ClientConfigKey, ClientConfigKeyWrittenForm, ClientConfigNamespace, ClientConfigOwner,
    ClientConfigPresence, ClientConfigReader, ClientConfigReaders, ClientConfigSchema,
    ClientConfigSchemaError, ClientConfigStatementKey, ClientConfigStrippedPrefix,
    ClientConfigValue, ClientConsumerEmitter, ClientConsumerEmitterChange,
    ClientConsumerPublishingMode, ClientDeadline, ClientDeadlineError, ClientDeclaration,
    ClientEmitter, ClientEmitterChange, ClientEmitterEntity, ClientEmitterMode, ClientIngestMode,
    ClientIngestorAlteration, ClientIngestorEntity, ClientPoolBounds, ClientPoolBoundsError,
    ClientPooling, ClientProducerIngestor, ClientProducerIngestorChange, ClientResourceMount,
    ClosedValueField, ConfiguredClientRef, ConnectorClientDeclaration, ConnectorDeclarations,
    ConnectorDefinedNames, ConnectorEvent, ConnectorKind, ConnectorOutcome, CreateClientAzureBlob,
    CreateClientBigQuery, CreateClientClickHouse, CreateClientElasticsearch, CreateClientGcs,
    CreateClientHttp, CreateClientIcebergRest, CreateClientKafka, CreateClientMongoDb,
    CreateClientMqtt, CreateClientMySql, CreateClientNats, CreateClientOtel, CreateClientPostgres,
    CreateClientPrometheus, CreateClientPulsar, CreateClientRabbitMq, CreateClientRedis,
    CreateClientS3, CreateClientSentry, CreateClientSnowflake, CreateClientSqs, CreateClientSyslog,
    CreateClientWebsockets, CreateClientZeroMq, DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_REDIS_COMMAND_TIMEOUT, DeclaredBounds, DeclaredBuffer, DeclaredDelivery,
    DeclaredEvents, DeclaredIntakeBatch, DeclaredPolls, DeclaredPublishing, DeclaredQuiesce,
    DeclaredValueMapping, DeclaredWait, DriverUrl, ELASTICSEARCH_DATA_STREAM_TIMESTAMP,
    ELASTICSEARCH_DOCUMENT_ID, ELASTICSEARCH_ERROR_TYPES, ELASTICSEARCH_MAX_DOCUMENT_ID_BYTES,
    ElasticsearchConfigEntry, ElasticsearchDataStreamEmitter, ElasticsearchDataStreamEmitterChange,
    ElasticsearchDataStreamName, ElasticsearchDataStreamPublishingMode, ElasticsearchDocumentId,
    ElasticsearchEmitter, ElasticsearchEmitterChange, ElasticsearchEmitterEntity,
    ElasticsearchIndexEmitter, ElasticsearchIndexEmitterChange, ElasticsearchIndexEmitterMode,
    ElasticsearchIndexName, ElasticsearchIndexPublishingMode, EmitterBodyForm, EmitterChange,
    EmitterClientReference, EmitterDeclaration, EmitterEntity, EmitterEntityBody,
    EmitterEntityCapabilities, EmitterEntityChange, EmitterEntityKind, EmitterEntityModel,
    EmitterModeChange, EmitterPayloadFormat, EmitterPropertiesDeclaration, EmitterPublication,
    EmitterReference, EmitterReferenceKind, EmitterValueMapping, EmitterValueMappings,
    EmitterValuesDeclaration, EndpointIngestMode, EndpointPauseResponse, EnvelopeClauseForm,
    EnvelopeClauseKind, EnvelopeValueType, ExternalAnswers, ExternalCodeDeclaration, ExternalName,
    ExternalNameDeclaration, ExternalNameError, ExternalOutcomeDeclaration, ExternalResponseCode,
    FirstPoll, GcsConfigEntry, HTTP_BODY_CODE_CLAUSE, HTTP_BODY_CONDITION_CLAUSE,
    HTTP_DEFAULT_MAX_BODY_SIZE, HTTP_HIGHEST_STATUS, HTTP_LOWEST_STATUS, HTTP_MAX_BODY_SIZE_CLAUSE,
    HTTP_MAX_RESPONSE_SIZE_CLAUSE, HTTP_RESPONSE_ARM_CLAUSE, HTTP_RESPONSE_BODY,
    HTTP_RESPONSE_FORMAT_CLAUSE, HeaderLayout, HeaderModel, HeaderNames, HeaderPair,
    HeaderPairsError, HeaderValueType, HeaderValues, HostPort, HostPortError, HttpBodyCondition,
    HttpBodyReading, HttpConfigEntry, HttpEmitter, HttpEmitterChange, HttpEmitterEntity,
    HttpEndpointIngestor, HttpEndpointIngestorChange, HttpIngestor, HttpIngestorEntity,
    HttpJudgedBody, HttpRequestEmitter, HttpRequestEmitterChange, HttpRequestEmitterMode,
    HttpRequestHeader, HttpRequestHeaderValue, HttpRequestHeadersError, HttpRequestIngestMode,
    HttpRequestIngestor, HttpRequestIngestorAlteration, HttpRequestIngestorChange,
    HttpRequestPublishingMode, HttpResponseArm, HttpResponseFormat, HttpResponseOutcome,
    HttpResponseReader, HttpResponseRules, HttpResponseRulesError, HttpStatusPattern,
    HttpStatusPatternError, ICEBERG_STORE_ENCODINGS, IcebergCatalog, IcebergCatalogProperties,
    IcebergEmitter, IcebergEmitterChange, IcebergEmitterEntity, IcebergFileIoEntry,
    IcebergLocationError, IcebergNamespace, IcebergPropertyCollision, IcebergRestConfigEntry,
    IcebergStorageBackend, IcebergStorageBackendError, IcebergTableEmitter,
    IcebergTableEmitterChange, IcebergTableEmitterMode, IcebergTableName,
    IcebergTablePublishingMode, IcebergValueMapping, IngestAcknowledgement, IngestDeliveryKind,
    IngestQuiesceKind, IngestQuiesceMode, IngestQuiesceOverflow, IngestStartPosition,
    IngestorAlteration, IngestorDeclaration, IngestorDrive, IngestorEntity, IngestorEntityBody,
    IngestorEntityCapabilities, IngestorEntityChange, IngestorEntityKind, IngestorEntityModel,
    IngestorExecution, IngestorExternalPartitions, IngestorHostPolicy, IngestorInstances,
    IngestorInstancingCapability, IngestorMetadataDeclaration, IngestorMetadataField,
    IngestorMetadataType, IngestorPayloadDeclaration, IngestorPayloadField, IngestorReference,
    IngestorReferenceKind, IntakeFlush, InvalidDeclaredBool, JSON_TEXT_ELEMENTS,
    KAFKA_AUTHENTICATION_REFUSALS, KAFKA_COMMIT_ANSWER_DEADLINE, KafkaConfigEntry,
    KafkaConsumerGroupName, KafkaEmitter, KafkaEmitterChange, KafkaEmitterEntity, KafkaIngestMode,
    KafkaIngestor, KafkaIngestorEntity, KafkaOffsetMode, KafkaTopicEmitter,
    KafkaTopicEmitterChange, KafkaTopicEmitterMode, KafkaTopicIngestor,
    KafkaTopicIngestorAlteration, KafkaTopicIngestorChange, KafkaTopicName,
    KafkaTopicPublishingMode, LiteralHeaderWrite, LocatorDeclaration, LocatorName,
    LostInFlightAction, LostInFlightDeclaration, LostInFlightRefusal, LostInFlightTransports,
    MONGODB_BSON_OBJECT_TOO_LARGE_CODE, MONGODB_ERROR_CODES, MONGODB_MAX_DOCUMENT_BYTES,
    MONGODB_NAMESPACE_MAX_BYTES, MONGODB_NAMESPACE_NOT_FOUND_CODE, MONGODB_STORE_ENCODINGS,
    MQTT_EMITTER_INCOMING_PACKET_BYTES, MQTT_EMITTER_REASON_CODES, MQTT_MAX_REMAINING_LENGTH,
    MQTT_MAXIMUM_PACKET_BYTES, MQTT_SHARED_SUBSCRIPTION_LEVEL,
    MQTT_SHARED_SUBSCRIPTIONS_UNAVAILABLE, MYSQL_MAX_PLACEHOLDERS, MYSQL_SERVER_ERROR_CODES,
    MYSQL_STORE_ENCODINGS, MappedValueSection, MappedValueType, MappedValueTypes,
    MissingDeclaredKey, MissingSecretKey, MongoDbCollectionEmitter, MongoDbCollectionEmitterChange,
    MongoDbCollectionEmitterMode, MongoDbCollectionName, MongoDbCollectionPublishingMode,
    MongoDbConfigEntry, MongoDbConflictAction, MongoDbConflictError, MongoDbEmitter,
    MongoDbEmitterChange, MongoDbEmitterEntity, MongoDbValueMapping, MqttBroker, MqttClientConfig,
    MqttClientConfigError, MqttConfigEntry, MqttConnectRefusal, MqttEmitter, MqttEmitterChange,
    MqttEmitterEntity, MqttIngestMode, MqttIngestor, MqttIngestorEntity, MqttPassword, MqttQos,
    MqttSession, MqttTlsFiles, MqttTlsIdentity, MqttTopicEmitter, MqttTopicEmitterChange,
    MqttTopicEmitterMode, MqttTopicFilter, MqttTopicIngestor, MqttTopicIngestorAlteration,
    MqttTopicIngestorChange, MqttTopicName, MqttTopicPublishingMode, MqttTransport,
    MySqlConfigEntry, MySqlConflictAction, MySqlEmitter, MySqlEmitterChange, MySqlEmitterEntity,
    MySqlTableEmitter, MySqlTableEmitterChange, MySqlTableEmitterMode, MySqlTableName,
    MySqlTablePublishingMode, MySqlValueMapping, NATS_AUTHORIZATION_VIOLATION,
    NATS_MAX_PAYLOAD_EXCEEDED, NATS_NO_RESPONDERS, NATS_PUBLISH_PERMISSION_VIOLATION,
    NATS_STREAM_EMITTER_CODES, NATS_SUBSCRIPTION_PERMISSION_VIOLATION, NatsConfigEntry,
    NatsConsumerName, NatsEmitter, NatsEmitterChange, NatsEmitterEntity, NatsEmitterMode,
    NatsIngestMode, NatsIngestor, NatsIngestorEntity, NatsPublishSubjectName, NatsQueueGroupName,
    NatsStreamEmitter, NatsStreamEmitterChange, NatsStreamIngestMode, NatsStreamIngestor,
    NatsStreamIngestorChange, NatsStreamName, NatsStreamPublishingMode, NatsSubjectEmitter,
    NatsSubjectEmitterChange, NatsSubjectIngestor, NatsSubjectIngestorAlteration,
    NatsSubjectIngestorChange, NatsSubjectName, NatsSubjectPublishingMode, NodeResolverUse,
    OTEL_EXPORT_REQUEST, OTEL_EXPORT_RESPONSE, OTEL_EXPORT_RESPONSE_BYTES,
    OTEL_EXPORT_STATUS_CODES, OmittedDeadline, OptionChoice, OptionDeclaration, OptionForm,
    OptionPresence, OptionValue, OtelAggregationTemporality, OtelConfigEntry, OtelEmitter,
    OtelEmitterChange, OtelEmitterEntity, OtelEmitterMode, OtelLogsEmitter, OtelLogsEmitterChange,
    OtelLogsPublishingMode, OtelMappingChange, OtelMappings, OtelMetric, OtelMetricKind,
    OtelMetricsEmitter, OtelMetricsEmitterChange, OtelMetricsPublishingMode, OtelScope,
    OtelTracesEmitter, OtelTracesEmitterChange, OtelTracesPublishingMode, OtelValueMapping,
    OwnedQueryOption, POSTGRES_DRIVER_URL, POSTGRES_MESSAGE_SIZE_MAXIMUM, POSTGRES_SQLSTATE_CODES,
    POSTGRES_STORE_ENCODINGS, PROMETHEUS_DEFAULT_MAX_BODY_SIZE, PROMETHEUS_DOMAIN_LABEL,
    PROMETHEUS_EMITTER_LABEL, PROMETHEUS_HISTOGRAM_BUCKET_LABEL, PROMETHEUS_QUERY_RESPONSE,
    PROMETHEUS_RESERVED_LABELS, PROMETHEUS_VECTOR_RESULT, PULSAR_AUTHENTICATION_ERROR,
    PULSAR_AUTHORIZATION_ERROR, PULSAR_DELIVERY_DELAY_REFUSAL, PULSAR_MAX_MESSAGE_SIZE_EXCEEDED,
    PULSAR_NOT_ALLOWED_ERROR, PULSAR_OUTBOUND_CAPACITY, PULSAR_SUBSCRIPTION_NOT_FOUND,
    PULSAR_TOPIC_EMITTER_CODES, PULSAR_TOPIC_NOT_FOUND, PULSAR_TOPIC_SIZE_REFUSAL,
    PartialTransfers, PayloadArrival, PercentEncodedHeaders, PollIntakeBatch, PositionClass,
    PostgresConfigEntry, PostgresConflictAction, PostgresConflictError, PostgresEmitter,
    PostgresEmitterChange, PostgresEmitterEntity, PostgresSslMode, PostgresTableEmitter,
    PostgresTableEmitterChange, PostgresTableEmitterMode, PostgresTableName,
    PostgresTablePublishingMode, PostgresValueMapping, PrometheusApiRoot, PrometheusApiRootError,
    PrometheusClientConfigError, PrometheusConfigEntry, PrometheusEmitter, PrometheusEmitterChange,
    PrometheusEmitterEntity, PrometheusEmitterMode, PrometheusErrorType,
    PrometheusExpositionEmitter, PrometheusExpositionEmitterChange, PrometheusExpositionMetric,
    PrometheusExpositionPublishingMode, PrometheusHistogramBuckets,
    PrometheusHistogramBucketsError, PrometheusIngestMode, PrometheusIngestor,
    PrometheusIngestorEntity, PrometheusLabelName, PrometheusMetricKind, PrometheusMetricName,
    PrometheusNonFiniteValue, PrometheusQueryIngestor, PrometheusQueryIngestorAlteration,
    PrometheusQueryIngestorChange, PrometheusSample, PrometheusSampleValue,
    PrometheusSampleValueError, PrometheusUnsupportedResult, PropertyDeclaration, PropertyType,
    PulsarConfigEntry, PulsarEmitter, PulsarEmitterChange, PulsarEmitterEntity, PulsarIngestMode,
    PulsarIngestor, PulsarIngestorEntity, PulsarSubscription, PulsarSubscriptionName,
    PulsarSubscriptionOwnership, PulsarSubscriptionType, PulsarTopicEmitter,
    PulsarTopicEmitterChange, PulsarTopicEmitterMode, PulsarTopicIngestor,
    PulsarTopicIngestorAlteration, PulsarTopicIngestorChange, PulsarTopicName,
    PulsarTopicPublishingMode, QuiescedIntake, RABBITMQ_MESSAGE_SIZE_REFUSAL, RABBITMQ_REPLY_CODES,
    REDIS_PUBSUB_EXTERNAL_CODES, RabbitMqConfigEntry, RabbitMqEmitter, RabbitMqEmitterChange,
    RabbitMqEmitterEntity, RabbitMqEmitterMode, RabbitMqExchangeEmitter,
    RabbitMqExchangeEmitterChange, RabbitMqExchangeName, RabbitMqExchangePublishingMode,
    RabbitMqIngestMode, RabbitMqIngestor, RabbitMqIngestorEntity, RabbitMqQueueEmitter,
    RabbitMqQueueEmitterChange, RabbitMqQueueIngestor, RabbitMqQueueIngestorAlteration,
    RabbitMqQueueIngestorChange, RabbitMqQueueName, RabbitMqQueuePublishingMode, RateLimit,
    RateLimitBehavior, RateLimitDeclaration, RateLimitPauseRefusal, RateLimitRefusal, RateLimits,
    RatePeriodError, RateQuantity, RateQuantityError, RedisChannelName, RedisChannelPattern,
    RedisConfigEntry, RedisEmitter, RedisEmitterChange, RedisEmitterEntity, RedisIngestor,
    RedisIngestorAlteration, RedisIngestorEntity, RedisPubSubEmitter, RedisPubSubEmitterChange,
    RedisPubSubEmitterMode, RedisPubSubIngestMode, RedisPubSubIngestor, RedisPubSubIngestorChange,
    RedisPubSubPublishingMode, RedisSubscriptionTarget, ReplacedHeaderWrite, RuntimeCapability,
    S3ConfigEntry, SENTRY_DEFAULT_PLATFORM, SENTRY_EVENT_STATUS_CODES, SENTRY_MAX_EVENT_BYTES,
    SNOWFLAKE_ANSWER_BYTES, SNOWFLAKE_ERROR_CODES, SNOWFLAKE_LIST_LEVELS,
    SNOWFLAKE_STORE_ENCODINGS, SQS_ATTRIBUTE_VALUES, SQS_DELAY_MAXIMUM, SQS_EMITTER_OUTCOMES,
    SQS_MESSAGE_SIZE_MAXIMUM, SQS_MESSAGE_TOO_LONG_CODE, SQS_NON_EXISTENT_QUEUE_CODE,
    SQS_QUEUE_DOES_NOT_EXIST_CODE, SYSLOG_COMPLETED_FRAMES, SYSLOG_DATAGRAMS,
    SYSLOG_FRAME_ASSEMBLY, SYSLOG_FRAME_LIMITS, ScalarEncoding, SentryConfigEntry, SentryEmitter,
    SentryEmitterChange, SentryEmitterEntity, SentryEventEmitter, SentryEventEmitterChange,
    SentryEventEmitterMode, SentryEventPublishingMode, SignInOutcome, SignInStep,
    SnowflakeConfigEntry, SnowflakeEmitter, SnowflakeEmitterChange, SnowflakeEmitterEntity,
    SnowflakeTableEmitter, SnowflakeTableEmitterChange, SnowflakeTableEmitterMode,
    SnowflakeTableName, SnowflakeTablePublishingMode, SnowflakeValueMapping, SqsConfigEntry,
    SqsEmitter, SqsEmitterChange, SqsEmitterEntity, SqsIngestMode, SqsIngestor, SqsIngestorEntity,
    SqsQueueEmitter, SqsQueueEmitterChange, SqsQueueEmitterMode, SqsQueueIngestor,
    SqsQueueIngestorAlteration, SqsQueueIngestorChange, SqsQueueName, SqsQueuePublishingMode,
    SqsReceiveMax, SqsReceiveMaxError, SqsSend, StoreEncoding, StoreEncodings, StorePrecision,
    StoreScalar, StoreTypePosition, StoreTypeRefusal, SyslogCollectorClient,
    SyslogCollectorEmitter, SyslogCollectorEmitterChange, SyslogCollectorEmitterMode,
    SyslogCollectorPublishingMode, SyslogCollectorTransport, SyslogConfigEntry, SyslogEmitter,
    SyslogEmitterChange, SyslogEmitterEntity, SyslogFrameLimits, SyslogFraming, SyslogIngestMode,
    SyslogIngestor, SyslogIngestorEntity, SyslogListenerClient, SyslogListenerIngestor,
    SyslogListenerIngestorAlteration, SyslogListenerIngestorChange, SyslogListenerTls,
    SyslogListenerTransport, TransferUnit, UnmetDeliveryRequirement, UnmetInstancingRequirement,
    UnmetPublishingRequirement, UnsupportedValueFeature, ValueFieldPresence, ValueFieldRule,
    ValueShapeDeclaration, WEBSOCKETS_CONTROL_FRAME_BUDGET, WEBSOCKETS_TLS_FAILURE, WaitBound,
    WebsocketsClientConfig, WebsocketsClientConfigError, WebsocketsConfigEntry,
    WebsocketsConnectionIngestor, WebsocketsConnectionIngestorChange, WebsocketsEndpointIngestor,
    WebsocketsEndpointIngestorChange, WebsocketsFrameType, WebsocketsIngestMode,
    WebsocketsIngestor, WebsocketsIngestorAlteration, WebsocketsIngestorEntity,
    WebsocketsUpgradeHeader, WebsocketsUpgradeHeaders, WebsocketsUpgradeHeadersError,
    WrittenChoice, ZeroMqConfigEntry, ZeroMqEmitter, ZeroMqEmitterChange, ZeroMqEmitterEntity,
    ZeroMqIngestMode, ZeroMqIngestor, ZeroMqIngestorEntity, ZeroMqPullIngestor,
    ZeroMqPullIngestorAlteration, ZeroMqPullIngestorChange, ZeroMqPushEmitter,
    ZeroMqPushEmitterChange, ZeroMqPushEmitterMode, ZeroMqPushPublishingMode,
    admits_elasticsearch_document_id_size, defined_names, normalize_snowflake_account,
    normalize_snowflake_user, rate_limit_batch_measure_refusal, validate_bigquery_client_config,
    validate_clickhouse_client_config, validate_snowflake_client_config,
    validate_syslog_client_config, value_rule_admits_literal,
};
pub use construction_alteration::{ConstructionAlteration, ConstructionAlterationError};
pub use decimal_type::{
    DecimalBytesRefusal, DecimalDigits, DecimalDigitsRefusal, DecimalFixedPointScale,
    DecimalRescaleRefusal, DecimalScaleComparison, DecimalTextRefusal, DecimalType,
    DecimalUnscaledBytes, DecimalValue, DecimalValueRefusal, DecimalWidth, FixedPointBounds,
    FixedPointScale, FixedPointScaleRefusal, FixedPointWriteRefusal, i256,
};
pub use domain_clock::{
    DomainAdmissionWindow, DomainClockAdvancement, DomainClockAuthority,
    DomainClockAuthorityRevision, DomainClockBoundary, DomainClockError, DomainClockObservation,
    DomainClockObservedState, DomainClockPeriod, DomainClockProgress, DomainClockSkew,
    DomainClockState, DomainClockTickObservation, DomainTimeRate, PacedDomainClock,
};
pub use domain_memory::{
    BufferMeasurement, BufferMemory, BufferOwners, BufferReading, DomainHoldings, DomainMemory,
    DomainMemoryLine, DomainUnitHoldings, GraphNodeHoldings, GraphNodeMemory, GraphNodeOnServer,
    HeldOnServer, LimitedResource, LimitedUse, LiveBranchCount, LiveBranches, MeasuredMemory,
    MeasuredSum, NodeHoldings, PhysicalHoldings, ServerDomainMemory, Uncounted,
    UncountedPartitions, UnitHoldings,
};
pub use domain_stop::{
    DomainStop, DomainStopCause, DomainStopEnding, DomainStopReport, DomainStopping,
    LICENSING_STOP_ENFORCE_AFTER, NodeStopReport, OperatorStopRequest, StopCut, StopCutKind,
    StopCutReason, StopCuts, StopEnding, StopReport, StopRequest, StopRequestAdmission,
    StopRequestId, StopWithdrawal,
};
pub use domain_sync::{
    PartitionOwnership, PartitionSyncLevel, SyncDomain, SyncLevel, SyncReplicas, SyncReplicasError,
    SyncTarget,
};
pub use duration_text::{DurationTextError, DurationTextUnit, parse_duration_text};
pub use duration_value::{
    DurationLiteralError, DurationLiteralPart, DurationLiteralUnit, DurationLiteralWord,
    DurationValue,
};
pub use emitter::{
    AckMode, AlterEmitter, AlterEmitterError, AlterEmitterOperation, CreateEmitter,
    EmitterBatchContractError, EmitterBody, EmitterPublishing, EmitterPublishingModeKind,
};
pub use emitter_batch::{
    BatchMessageLimit, BatchUnavailability, ByteSizeUnit, EmitterBatchLegality,
    EmitterBatchLimitError, EmitterBatchPolicy, PayloadSizeError, PayloadSizeLimit,
};
pub use emitter_envelope::{
    EmitterEnvelope, EmitterEnvelopeAlteration, EnvelopeClause, EnvelopeClauseValue,
    EnvelopeDeclarationError, EnvelopeProperty,
};
pub use emitter_instances::{
    EmitterInstances, EmitterInstancingCapability, SingleEmitterReason, SingleInstanceRefusal,
};
pub use entity_drop::{DiscardedWork, DiscardedWorkKind, DropReport};
pub use entity_labels::*;
pub use error_arm::{
    ErrorArm, ErrorArmAction, ErrorArmActions, ErrorArmBody, ErrorArmPosition, ErrorArms,
    ErrorArmsAlteration, ErrorArmsAlterationError, ErrorClassSelector, UnreachableErrorArm,
};
pub use execution_unit::{Unit, UnitIndexError, UnitKind};
pub use expression::{
    Assignment, AssignmentTarget, AssignmentTargetScope, BinaryOperator, CaseBranch,
    ConversionFunction, Expression, ExternalValue, FieldReference, FieldScope, Float64Literal,
    Inheritance, InheritedField, Invocation, Literal, MaterializedStateDependency,
    MaterializedStatePolicy, MembershipOperator, RangeOperator, RouteConstruction,
    RouteParametrization, TotalFunction, UnaryOperator,
};
pub use gpu_memory::{
    GpuIdentifierError, GpuMemory, GpuPartition, GpuPartitionUuid, GpuPartitions, GpuUuid,
    MAX_GPU_PARTITIONS,
};
pub use held_memory::{HeldMemoryHolder, HeldMemoryLine, HeldMemoryReport};
pub use http_request::{
    HttpApplicationHeaders, HttpBodyMode, HttpHeaderLimits, HttpHeaderName, HttpHeaderValue,
    HttpMethod, HttpOrigin, HttpRequestFieldError, HttpTarget,
};
pub use inferencer_model_fingerprint::InferencerModelFingerprint;
pub use inferencer_state_summary::{InferencerReplicaProgress, InferencerStateSummary};
pub use ingestor_input::{IngestorInput, TransportIngestorInput};
pub use json_path::{JsonPath, JsonPathError, JsonPathStep};
pub use listener_bounds::{ListenerBounds, websocket_write_capacity};
pub use memory_plan::{
    AddedUnits, AssessedNode, AssessedServer, AwaitingMemory, CrowdedParametrizer, HeldPer,
    HoldingLimit, MemoryAssessment, MemoryPlanError, MemoryWarnings, NodeMemoryPlan,
    NodeMemoryPlanParts, NodeMemoryPlanText, NodeShortfall, PlanBasis, PlannedHolding,
    PlannedHoldingKind, PlannedMemory, PlannedServerRoom, PlannedUnitRange, PlannedUnitRun,
    PlannedUnits, RunningCopies, ServerShortfall, UnitsOnServer, UnlimitedHolding,
};
pub use memory_reading::{
    ControlGroup, ControlGroupHierarchy, ControlGroupMemory, InspectedNodeMemory, Measured,
    MemoryFigure, MemoryRoom, MemoryRoomBound, MissingMemoryFigure, NodeMemoryReading,
    UnmeasuredReason,
};
pub use memory_request::{MemoryRequest, MemoryRequestAlteration};
pub use message_error::{
    ExternalErrorCode, FailedErrorClass, FieldPath, MessageErrorClass, MessageErrorClassGroup,
    MessageErrorOperation, RaisedMessageError, RejectedErrorClass, ReportedError,
    StructuredMessageError, message_error_scope,
};
pub use model_index::ModelIndex;
pub use name_spelling::NamePosition;
pub use names::{
    BuiltinFunctionName, ClientName, ClusterNodeName, CodecName, CorrelatorName, DeduplicatorName,
    DomainName, DotPolicy, EmitterName, EndpointName, FieldName, GeneratorName, InferencerName,
    IngestorName, JunctionName, LookupName, MAX_NAME_LEN, ModelName, NameError, ParametrizerName,
    PlacementName, ReingestorName, RelayName, ReordererName, ResourceName, SchemaName,
    SignalingProtocolName, SubscriptionName, UdfName, UserName, VhostName, WasmProcessorName,
    WindowProcessorName, WireSchemaName,
};
pub use nervix_licensing_vocabulary::ActivationKind;
pub use node_capabilities::{
    ConnectorHostCapabilities, ConsensusCapabilities, CpuPermitCapabilities,
    DataMemoryCapabilities, DnsAddressFamilies, DnsCapabilities, EngineCapabilities,
    InterconnectCapabilities, MembershipCapabilities, NodeCapabilities, NodeCapabilityRecord,
    PeerReceiveBounds, ShutdownCapabilities,
};
pub use node_definition::NodeDefinitionFingerprint;
pub use node_endpoint::{
    NodeEndpoint, NodeEndpointParseError, NodeServiceUrl, NodeServiceUrlParseError,
};
pub use node_loss::NodeLoss;
pub use node_record::{
    CommittedNodeRecord, CudaProviderRegistration, Detected, ExecutionProviders, GpuDevice,
    GpuDevices, GpuInventory, MAX_NODE_TAGS, MAX_PROPERTY_LIST_ITEMS, MAX_PROPERTY_TEXT_BYTES,
    MAX_TAG_KEY_BYTES, MAX_TAG_VALUE_BYTES, NodeInspection, NodeInspectionRecord,
    NodeInspectionRow, NodeProperties, NodeRecord, NodeTag, NodeTagError, NodeTags, OnnxRuntime,
    PropertyText, PropertyValueError, TagKey, TagValue, UndetectedReason,
};
pub use node_ref::{DomainNodeRef, NodeRef};
pub use operation::{
    OperationResolution, ResolveOperation, ShowOperations, WaitingOperation, WaitingOperationKind,
};
pub use parametrizer_partitions::{
    BranchShareGroup, BranchShares, ParametrizerPartitions, ParametrizerPartitionsKind,
    ResolvedParametrizerPartitions,
};
pub use partition_epoch::{
    HolderStart, ParametrizerPartitionEpoch, PartitionEpochNumber, PartitionTransition,
    StatePartitioning,
};
pub use partition_topology::{
    ExternalPartition, ExternalPartitionAssignment, ExternalPartitionRead, ExternalPartitionSet,
    InheritedCopyStanding, InheritedPartitionLayout, InheritedPartitionOrigin,
    PartitionSourceFingerprint, PartitionTopology, PartitionTopologySnapshot,
    SourcePartitionObservation,
};
pub use physical_memory::{
    GpuInstanceMemory, PhysicalMemory, PhysicalMemoryClass, PhysicalMemoryId,
};
pub use placement::{
    AlterPlacement, AlterPlacementError, AlterPlacementOperation, CreatePlacement, NodePolicy,
    NodeRuleScope, PlacementPolicy, PlacementRule, PlacementScope,
};
pub use prerequisites::{
    ConsensusFloors, DescribedPrerequisite, FingerprintTextError, NodePrerequisites, Prerequisite,
    PrerequisiteMismatch, PrerequisiteRecordError, PrerequisiteTimings, RaftLogDurability,
    TIMING_COMPATIBILITY_FACTOR, TimingPrerequisite, TrustRootFingerprint, WireContractFingerprint,
    timing_text,
};
pub use processor::{
    AlterCorrelator, AlterDeduplicator, AlterDeduplicatorError, AlterDeduplicatorOperation,
    AlterErrorArmsError, AlterErrorArmsOperation, AlterHostProcessorOperation, AlterInferencer,
    AlterJunction, AlterJunctionError, AlterProcessorError, AlterProcessorOperation,
    AlterReingestor, AlterReingestorError, AlterReorderer, AlterReordererError,
    AlterReordererOperation, AlterWasmProcessor, AlterWindowProcessor, CorrelationKey,
    CorrelationTimeoutAction, CorrelationTimeoutPolicy, CorrelatorMatchPolicy, CorrelatorSide,
    CreateCorrelator, CreateDeduplicator, CreateInferencer, CreateJunction, CreateReingestor,
    CreateReorderer, CreateWasmProcessor, CreateWindowProcessor, DescribeInferencer,
    DescribeWasmProcessor, FlushPolicy, InferencerExecutionMode, InferencerInputSource,
    InferencerStateDeclaration, InferencerStateInitial, InferencerStateInitialization,
    InferencerStateSave, InferencerTensorDeclaration, InferencerTensorDimension,
    InferencerTensorElementType, InferencerTensorMapping, InferencerTensorRepresentation,
    InferencerTensorSchema, InferencerTensorSchemaError, InferencerWorkingMemory,
    InputCollectPolicy, KeyConstruction, ProcessorInputWhere, ProcessorInputs, ProcessorKey,
    ProcessorOutput, ProcessorOutputs, WasmProcessorLimits, WasmRejectedStatePolicy, WindowBound,
    WindowStateLimit,
};
pub use quiesce::{
    ActivationAction, ActivationImpact, ActualExecutionStepImpact, ActualQuiescence,
    AffectedTopology, AttributedGateBoundary, AttributedImpactNode, BranchCoverage,
    BranchKeyFingerprint, CanonicalImpactSet, ConfigurationImpact, ConfigurationTransition,
    DynamicModelUpdate, ExecutionStepImpactReport, ExecutionStepOutcome, ForceFlushImpact,
    ImpactAttribution, ImpactDiagnostic, ImpactDiagnosticKind, ImpactEdgeKind, ImpactEffects,
    ImpactGateBoundary, ImpactNodeCoverage, ImpactPlanningBasis, ImpactReportCompleteness,
    ImpactReportError, ImpactTopology, ImpactTopologyEdge, ModelChangeAspect, ModelChangeAspects,
    OperationImpactReason, OperationImpactReport, OwnershipMoveImpact, PauseRequirement,
    PlannedExecutionStepImpact, QuiesceLevel, QuiesceSubgraph, QuiescenceOutcome, RebuildImpact,
    RebuildReason, ResourceBindingImpact, ResourceCatalogAction, ResourceCatalogImpact, StatePurge,
    StateResetImpact, TransactionCommitPlan, TransactionCommitPlanHeader,
    TransactionCommitPlanStep, TransactionCommitStepKind, TransactionEntityGatePlan,
    TransactionImpactReport, TransactionImpactSummary, TransactionInspection,
    TransactionInspectionRejection, TransactionInspectionRequest, TransactionInspectionTarget,
    TransactionLifecycle, TransactionModelTransition, TransactionOperation,
    TransactionOperationAdmission, TransactionOperationNumber, TransactionOperationRange,
    TransactionPosition, TransactionPreviewIdentity, TransactionStatus, TransactionStatusError,
    WaitLimit,
};
pub use rebind_resource::{RebindResource, RebindResourceMembers, RebindResourceSelection};
pub use relay::{
    AlterRelay, AlterRelayError, AlterRelayOperation, CreateRelay, MaterializedRelayState,
    RelayParametrization, default_relay_buffer,
};
pub use relay_access::{
    RelayAccess, RelayStateRead, RelayStateReadWay, RelayWrite, RelayWriteWay, RowAcknowledgement,
};
pub use remote::{
    RemoteAckOutcome, RemoteAckRegistration, RemoteAckResolution, RemoteDecimal,
    RemoteDecimalRefusal, RemoteRuntimeElementValue, RemoteRuntimeField,
    RemoteRuntimeRecordMetadata, RemoteRuntimeValue,
};
pub use remote_branch_key::{
    BranchKeyFields, InheritedBranchKeyFields, InheritedRemoteBranchKey, RemoteBranchKey,
};
pub use resource::{
    RequestedResourceVersion, ResourceCatalogKey, ResourceDescription, ResourceEntryContent,
    ResourceId, ResourceManifestEntry, ResourceNodeState, ResourceNodeStatus, ResourceReplicaKey,
    ResourceUpload, ResourceUploadIdentity, ResourceUploadIdentityError, ResourceUploadKey,
    ResourceUploadState, ResourceUploads, ResourceUploadsError, ResourceUsage, ResourceVersion,
    ResourceVersionCounter, ResourceVersionDescription, ResourceVersionEntries, ResourceVersionKey,
    ResourceVersionResolutionError, ResourceVersionStatus,
};
pub use resource_binding::ResourceRebinding;
/// Restore policy, fenced state installation and lifecycle reporting.
pub use restore::{
    ExistingUserPolicy, Restore, RestoreArchive, RestoreLifecycle, RestoreMode, RestoreReport,
    RestoreScope, RestoreState, RestoreStateAuthority, RestoreStep, RestoreStepOutcome,
    RestoreStepReport, RestoredDomain, RestoredUsers,
};
pub use run_admission::{
    AdmissionGeneration, AdmissionGenerationExhausted, AuthorizedUnitAssignment,
    AuthorizedUnitRole, CommittedRunAdmissionRequest, ProposeRunAdmissionDecision,
    ProposeRunAdmissionRequest, RunAdmissionBasis, RunAdmissionDecision, RunAdmissionId,
    RunAdmissionRejection, authorize_primary_under_move, validate_run_admission_boundaries,
};
pub use schedule::{
    ClusterSchedule, DomainNodeUnitRef, DomainSchedule, EntityGateTargets, NodeUnitRef,
    PlacementGroup, ScheduledModel, ScheduledNode, ScheduledNodes, WasmStateTableSchema,
};
pub use scheduled_domain::{
    ChangeDependencies, DomainWrites, ModelsWrite, NodeSchedule, PlacedModel, PlacedNode,
    ScheduledDomain, UnitWrite,
};
pub use schema::{
    AlterSchema, AlterSchemaError, AlterSchemaOperation, AlterWireSchema, AlterWireSchemaError,
    AlterWireSchemaOperation, AvroType, CborType, CreateAvroWireSchema, CreateCborWireSchema,
    CreateJsonWireSchema, CreateSchema, CreateWireSchema, JsonType, ParseAsType, ScalarKind,
    SchemaField, WireSchemaField, WireSchemaStrictness,
};
pub use schema_fingerprint::SchemaFingerprint;
pub use settings::{
    ClusterParameters, Permille, Prerequisites, SHORTEST_POSITIVE_DURATION, Setting, SettingClass,
    SettingDefinition,
};
pub use state_change::{
    ChangeState, ChangedStateTable, FailedBranchChange, FailedBranchChanges, KeyVisit,
    PartitionChangeOutcome, PartitionStateChange, StateAssignments, StateChangeCancellation,
    StateChangeCounts, StateChangeFailure, StateChangeReport, StateRowChange,
};
pub use state_inspection::{
    CORRELATION_KEY_SCOPE, ORDERING_KEY_SCOPE, PartitionTransitionTotals, ProcessorStateSection,
    ResidentStateMemory, RotateContinuationSecret, StateInspectionBranchSelection,
    StateInspectionCounts, StateInspectionEntity, StateInspectionOrigin, StateInspectionRefusal,
    StateInspectionRejection, StateInspectionStage, StateTableBranchFailure,
    StateTableBranchFailureReason, StateTableColumn, StateTableColumnScope, StateTableKeyScope,
    StateTableRef, UnitPartitionCounts,
};
pub use state_inspection_catalog::{StateInspectionFingerprints, StateInspectionKeyCatalog};
pub use state_inspection_settings::{
    StateInspectionMaxRows, StateInspectionMaxSections, StateInspectionReadTimeout,
    StateInspectionSettings, StateInspectionSettingsError,
};
pub use state_table_position::{
    BranchKeyPosition, GuestBatchRow, GuestRowPosition, HeldRowPosition,
    MAX_GUEST_ROW_POSITION_BYTES, SeenKeyDigest, SeenKeyPosition, StateTableBranchPosition,
    StateTableBranchRows, StateTableLane, StateTablePosition, StateTableReach,
    StateTableRowPosition, StateTableRowPositions,
};
pub use statement::{
    AckWindow, AlterCodec, AlterCodecError, AlterCodecOperation, AlterGenerator,
    AlterGeneratorError, AlterGeneratorOperation, AlterIngestor, AlterIngestorError,
    AlterIngestorOperation, AlterParametrizer, AlterParametrizerError, AlterParametrizerOperation,
    AlterTransportIngestorOperation, CodecBatchContainer, CodecEncoding, CodecEncodingRule,
    CodecJaqFormat, CodecJaqTransformations, CodecProtobufConfig, CodecWireFormat, CordonNode,
    CreateCodec, CreateDomain, CreateEndpoint, CreateGenerator, CreateIngestor, CreateLookup,
    CreateParametrizer, CreateResource, CreateSignalingProtocol, CreateStatement,
    CreateSubscription, CreateUser, CreateVhost, DeleteSubscription, DescribeClient,
    DescribeCluster, DescribeCorrelator, DescribeDeduplicator, DescribeDomain, DescribeEmitter,
    DescribeEndpoint, DescribeIngestor, DescribeJunction, DescribeLicense, DescribeLookup,
    DescribeParametrizer, DescribePlacement, DescribeReingestor, DescribeRelay, DescribeReorderer,
    DescribeResource, DescribeTransaction, DescribeUdf, DescribeWindowProcessor, DomainConfig,
    DomainLifecycleCommand, DomainPace, DomainStartPoint, DomainState, DomainStatus, DomainTick,
    DrainNode, DropModel, DropNode, DurationRounding, EmitterRetryPolicy, EndpointKind,
    EndpointType, IngestTimestampSource, InspectionFormat, LookupQuery, Model, ModelKind,
    NodeParametrization, PartitionSeed, ProtobufConfigKey, Relocation, RelocationMember,
    RelocationPreferenceOverride, RelocationPreferenceStrategy, RelocationSelection,
    RelocationUnitSelection, ResolvedCodecWireFormat, ResolvedParametrization, RetryPolicy,
    SetUserPassword, ShowClusterStatus, ShowCreate, ShowEmitters, ShowIngestors, ShowNodes,
    ShowPlacements, ShowProcessorState, ShowRelayMaterializedState, ShowTransactions, ShowUdfs,
    SignalingProtobufConfig, SignalingProtocolOnConnect, SignalingStep, SignalingWaitStep,
    SignalingWireFormat, StartDomain, StateInspectedProcessor, StateInspectionPageRequest,
    Statement, StopDomain, SubscriptionBinding, SubscriptionDeliveryBehavior, SubscriptionLiteral,
    UncordonNode, UniquelyKindedModel, UploadResource, VhostTlsResource, WireCodecKind,
    WireSchemaLookup,
};
pub use sync_report::{
    PartitionSync, PartitionSyncOutcome, SyncCancellation, SyncCounts, SyncEnding, SyncFailure,
    SyncReport, SyncWait, SyncedPartition,
};
pub use timestamp::{AtomicTimestamp, Timestamp, TimestampError};
pub use udf::{CreateUdf, UdfArgument, UdfLanguage, UdfReturn};
pub use unit_move::{
    EndedMove, EndedMoveUnit, GateOperation, MoveConclusion, MoveId, MoveKind, MovePhase,
    MoveRecord, MoveStep, MoveWrite, NodeRun, RecordedMove, RecordedMoves, UnitMove,
};
pub use unit_placement::{
    DomainPlacement, NodePlacement, OwnershipStateRecoveryOutcome, OwnershipStateReset,
    OwnershipStateResetCause, OwnershipTransition, RecordGeneration, ScheduledUnit, UnitRecord,
};
pub use user_access::{
    DeleteUser, RestoreUserEntryAction, RestoreUsersSafety, SetUserAccess, UserAccessDecision,
    UserAccountId, UserAccountIdExhausted, UserDeletionDecision, UserDirectoryBootstrap,
    UserPasswordChangeDecision, decide_restore_users_safety, decide_user_access_change,
    decide_user_bootstrap, decide_user_deletion, decide_user_password_change,
    restore_user_entry_action,
};
pub use user_inspection::{
    CurrentUserInspection, DescribeUser, REDACTED_USER_PASSWORD_MARKER, ShowCreateUser,
    ShowCurrentUser, ShowUsers, UserAccessStatus, UserCreateDeclaration, UserDescription,
    UserDirectoryEntry, UserDirectoryPage, UserDirectoryPageRequest, UserInspection,
    UserInspectionError, UserInspectionRefusal, UserInspectionRefused, redacted_create_user_plexus,
};
pub use vhost_hostnames::{
    HostnameClaim, HostnameOwner, HostnameOwners, comparable_hostname, vhosts_among,
};
pub use wasm_state_generation::{
    BranchWasmState, BranchWasmStates, InvalidWasmStateGeneration, WasmSavedStateRejection,
    WasmStateGeneration, WasmStateGenerations, WasmStateRecovery, WasmStateRecoveryAdmission,
    WasmStateRecoveryBudget, WasmStateRecoveryOutcome, WasmStateReset, WasmStateResetPhase,
    WasmStateResetReason, WasmStateResetScope,
};
pub use wasm_state_inspection::{
    WasmBranchRecovery, WasmBranchStateInspection, WasmCheckpointCounts, WasmCheckpointInspection,
    WasmCheckpointState, WasmRecoveryCounts, WasmRecoveryInspection, WasmReplicaProgress,
    WasmStateBinding, WasmStateEntryKey, WasmStateInspectionError, WasmStateProgress,
    WasmStateResetInspection, WasmStateResetReadiness, WasmUnitDescription, WasmUnitGuests,
    WasmUnitStateInspection, WasmUnitStatePage, WasmUnitStateSelection,
};
pub use window_model_digest::WindowModelDigest;
pub use wire_schema_definition::{WireSchemaDefinition, WireSchemaRef};

mod licensing;
pub use licensing::{
    ActivateLicense, AuditLogUse, CapabilityVerdict, LicensingConnectionState,
    LicensingConnectivity, LicensingConnectivityPublication, LicensingStopReason,
    LicensingTransportFailure, RefreshLicense, ReleaseLicense, RotateLicenseClusterKey,
    effective_capability_grace,
};
