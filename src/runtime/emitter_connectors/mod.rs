//! The composition root of the emitter host's connectors.
//!
//! Layer: data plane.
//! - **Owns.** Selecting the start plan each variant of an emitter's connector plan carries, whose
//!   connector the composition path opens. It is the only place that names every emitter entity.
//! - **Depends on.** The emitter start plan, the composition path and the conversion each entity's
//!   start plan supplies.
//! - **Must not know.** When the emitter publishes, how it buffers or retries, or how a batch is
//!   encoded or mapped.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

mod broker_publication;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod broker_publication_properties;
mod clickhouse;
mod client;
mod composition;
mod http;
mod iceberg;
mod kafka;
mod mongodb;
mod mqtt;
mod mysql;
mod nats;
mod otel;
mod postgres;
mod pulsar;
mod rabbitmq;
mod redis;
#[cfg(feature = "testing")]
mod scripted_topic;
mod sentry;
mod sqs;
mod syslog;
mod zeromq;

use composition::{ComposedEmitter, EmitterUnit};

use super::*;

/// The composition root of the emitter side: one selection of a plan's variant, and one path for
/// every connector behind it.
pub(super) struct EmitterConnectorStarter;

impl EmitterConnectorStarter {
    /// The start plan `connector` carries. An emitter plan's variant selects a connector only here.
    fn composed(connector: &EmitterConnectorPlan) -> &dyn ComposedEmitter {
        match connector {
            EmitterConnectorPlan::Client(ClientEmitterPlan::Consumer(plan)) => plan,
            EmitterConnectorPlan::Http(HttpEmitterPlan::Request(plan)) => plan,
            EmitterConnectorPlan::Kafka(KafkaEmitterPlan::Topic(plan)) => plan,
            EmitterConnectorPlan::Pulsar(PulsarEmitterPlan::Topic(plan)) => plan,
            EmitterConnectorPlan::RabbitMq(RabbitMqEmitterPlan::Queue(plan)) => plan,
            EmitterConnectorPlan::RabbitMq(RabbitMqEmitterPlan::Exchange(plan)) => plan,
            EmitterConnectorPlan::Redis(RedisEmitterPlan::PubSub(plan)) => plan,
            EmitterConnectorPlan::Mqtt(MqttEmitterPlan::Topic(plan)) => plan,
            EmitterConnectorPlan::Nats(NatsEmitterPlan::Subject(plan)) => plan,
            EmitterConnectorPlan::Nats(NatsEmitterPlan::Stream(plan)) => plan,
            EmitterConnectorPlan::ZeroMq(ZeroMqEmitterPlan::Push(plan)) => plan,
            EmitterConnectorPlan::Syslog(SyslogEmitterPlan::Collector(plan)) => plan,
            EmitterConnectorPlan::Sqs(SqsEmitterPlan::Queue(plan)) => plan,
            EmitterConnectorPlan::Sentry(SentryEmitterPlan::Event(plan)) => plan,
            EmitterConnectorPlan::Otel(OtelEmitterPlan::Logs(plan)) => plan,
            EmitterConnectorPlan::Otel(OtelEmitterPlan::Traces(plan)) => plan,
            EmitterConnectorPlan::Otel(OtelEmitterPlan::Metrics(plan)) => plan,
            EmitterConnectorPlan::ClickHouse(ClickHouseEmitterPlan::Table(plan)) => plan,
            EmitterConnectorPlan::Postgres(PostgresEmitterPlan::Table(plan)) => plan,
            EmitterConnectorPlan::MySql(MySqlEmitterPlan::Table(plan)) => plan,
            EmitterConnectorPlan::MongoDb(MongoDbEmitterPlan::Collection(plan)) => plan,
            EmitterConnectorPlan::Iceberg(IcebergEmitterPlan::Table(plan)) => plan.as_ref(),
        }
    }

    /// Refuses, while the emitter is built, a plan whose connector can already tell that it will
    /// never open. Every other emitter reports its client when it opens.
    pub(super) fn check_client_config(plan: &EmitterStartPlan) -> EmitterRuntimeResult<()> {
        Self::composed(&plan.connector).check()
    }

    /// Opens the connector `plan` names.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installs one emitter instance before publishing through it; recovery \
                      retains that instance and never calls this constructor"
        )
    )]
    pub(super) async fn start(
        plan: &EmitterStartPlan,
        context: &EmitterConnectorContext,
        input_schema: &CompiledSchema,
        output_schema: &Arc<CompiledSchema>,
        codec: Option<&Arc<CompiledCodec>>,
    ) -> EmitterRuntimeResult<Box<dyn EmitterConnector>> {
        context
            .runtime
            .inner
            .fault_injection
            .record_emitter_open(&context.emitter);
        let unit = EmitterUnit {
            plan,
            context,
            input_schema,
            output_schema,
            codec,
        };
        #[cfg(feature = "testing")]
        if let EmitterConnectorPlan::Kafka(KafkaEmitterPlan::Topic(_)) = &plan.connector
            && let Some(topic) = scripted_topic::ScriptedKafkaTopic::of(context)
        {
            return ComposedEmitter::open(&topic, &unit).await;
        }
        Self::composed(&plan.connector).open(&unit).await
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_connector::{
        EmitterOpenError, EmitterStartResult, ParsedRetryPolicy, ResolvedClientConfig,
    };
    use nervix_connector_fake::{EmitterLifecycleOperation, FakeEmitter, Records, Rows};
    use nervix_models::{ClientConfigEntry, ConnectorKind};
    use nervix_primitives::sync::blocking::Mutex;

    use super::{
        composition::{EmitterComposition, EncodedRecords, MappedEmitter, MappedRows},
        *,
    };
    use crate::runtime::test_fixtures::{
        EntrypointTestDomain, emitter_context, input_schema, named,
    };

    fn plan(connector: EmitterConnectorPlan) -> EmitterStartPlan {
        EmitterStartPlan {
            label: connector.kind().connector().keyword().to_ascii_lowercase(),
            retry_policy: ParsedRetryPolicy {
                backoff: Duration::from_millis(10),
                max_backoff: Duration::from_millis(100),
            },
            give_up_after: None,
            connector,
        }
    }

    fn client(entries: &[(&str, &str)]) -> EmitterClientSpec {
        EmitterClientSpec {
            name: named("collector"),
            config: ResolvedClientConfig {
                entries: entries
                    .iter()
                    .map(|(key, value)| ClientConfigEntry {
                        key: key.to_string(),
                        value: value.to_string(),
                    })
                    .collect(),
                mounts: None,
            },
        }
    }

    /// Syslog reads its transport from its configuration alone, so a configuration it could never
    /// open is rejected while the emitter is built, and every other emitter reports its client only
    /// when it opens.
    #[test]
    fn only_a_syslog_client_that_could_never_open_is_rejected_before_the_emitter_starts() {
        let valid = plan(EmitterConnectorPlan::Syslog(SyslogEmitterPlan::Collector(
            SyslogCollectorEmitterPlan {
                client: client(&[("protocol", "udp"), ("addr", "127.0.0.1:5514")]),
                batch: None,
            },
        )));
        assert!(EmitterConnectorStarter::check_client_config(&valid).is_ok());

        let unopenable = plan(EmitterConnectorPlan::Syslog(SyslogEmitterPlan::Collector(
            SyslogCollectorEmitterPlan {
                client: client(&[("protocol", "tcp"), ("addr", "missing-port")]),
                batch: None,
            },
        )));
        let Err(error) = EmitterConnectorStarter::check_client_config(&unopenable) else {
            panic!("a Syslog address without a port must fail the client check")
        };
        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::InvalidConnectorConfig
        );
        let reason = emitter_error_message(&error);
        assert!(
            reason.contains("addr"),
            "the rejection names the key the connector refused: {reason}"
        );

        let unchecked = plan(EmitterConnectorPlan::ZeroMq(ZeroMqEmitterPlan::Push(
            ZeroMqPushEmitterPlan {
                client: client(&[]),
                batch: None,
            },
        )));
        assert!(EmitterConnectorStarter::check_client_config(&unchecked).is_ok());
    }

    /// A Sentry client whose DSN names no project makes no plan, so nothing of its connector opens,
    /// and the host judges it as the connector would: a configuration it never opens again.
    #[nervix_primitives::test]
    async fn a_dsn_that_names_no_project_is_refused_before_its_connector_opens() {
        let unopenable = SentryEventEmitterPlan {
            client: client(&[
                ("dsn", "https://private-key@sentry.invalid/"),
                ("timeout_ms", "1000"),
            ]),
            batch: None,
            platform: nervix_models::SENTRY_DEFAULT_PLATFORM.to_string(),
        };
        let Err(error) = open(&unopenable, None).await else {
            panic!("a DSN that names no project makes no plan");
        };
        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::InitializeConnector
        );
        let connector = ConnectorKind::Sentry.keyword();
        assert_eq!(
            error.downcast_ref::<EmitterOpenError>(),
            Some(&EmitterOpenError::InvalidConfiguration { connector })
        );
        assert!(
            crate::runtime::emitter_publishing::EmitterConnectorState::refuses_configuration(
                &error
            )
        );
        let reason = emitter_error_message(&error);
        assert_eq!(reason, format!("invalid {connector} emitter configuration"));
        assert!(
            !format!("{error:#}").contains("private-key"),
            "a refused DSN is never shown: {error:#}"
        );
    }

    /// A record emitter's start plan whose scripted connector the test keeps the observations of.
    struct ScriptedRecords(Mutex<Option<FakeEmitter<Records>>>);

    impl ScriptedRecords {
        fn opening(emitter: FakeEmitter<Records>) -> Self {
            Self(Mutex::new(Some(emitter)))
        }
    }

    impl EmitterComposition for ScriptedRecords {
        type Connector = FakeEmitter<Records>;
        type Input = EncodedRecords;

        fn connector_plan(
            &self,
            _unit: &EmitterUnit<'_>,
            _input: &EncodedRecords,
        ) -> EmitterStartResult<FakeEmitter<Records>> {
            Ok(self
                .0
                .lock()
                .take()
                .assured("each test opens its scripted plan once"))
        }
    }

    /// A row emitter's start plan whose scripted connector the test keeps the observations of.
    struct ScriptedRows {
        emitter: Mutex<Option<FakeEmitter<Rows>>>,
        mapping: MappedValuesPlan,
    }

    impl MappedEmitter for ScriptedRows {
        fn mapping(&self) -> &MappedValuesPlan {
            &self.mapping
        }
    }

    impl EmitterComposition for ScriptedRows {
        type Connector = FakeEmitter<Rows>;
        type Input = MappedRows;

        fn connector_plan(
            &self,
            _unit: &EmitterUnit<'_>,
            _input: &MappedRows,
        ) -> EmitterStartResult<FakeEmitter<Rows>> {
            Ok(self
                .emitter
                .lock()
                .take()
                .assured("each test opens its scripted plan once"))
        }
    }

    /// Opens `composed` through the one path, over the one-field schema the fixture's batches carry,
    /// with `codec`.
    async fn open(
        composed: &dyn ComposedEmitter,
        codec: Option<&Arc<CompiledCodec>>,
    ) -> EmitterRuntimeResult<Box<dyn EmitterConnector>> {
        let plan = plan(EmitterConnectorPlan::ZeroMq(ZeroMqEmitterPlan::Push(
            ZeroMqPushEmitterPlan {
                client: client(&[]),
                batch: None,
            },
        )));
        let context = emitter_context();
        let schema = input_schema();
        composed
            .open(&EmitterUnit {
                plan: &plan,
                context: &context,
                input_schema: &schema,
                output_schema: &schema,
                codec,
            })
            .await
    }

    /// The `VALUES` of a row emitter that maps `expression` to one column.
    fn mapping(expression: &str) -> MappedValuesPlan {
        MappedValuesPlan::decide(
            &named("output"),
            "ClickHouse",
            "clickhouse",
            &[nervix_models::EmitterValueMapping {
                column: "mapped".to_string(),
                expression: crate::runtime::test_fixtures::expression(expression),
            }],
        )
        .assured("the mapping lowers whatever schema it reads")
    }

    /// A connector decides why its own configuration is unusable, so the host states only that the
    /// emitter could not be initialized and reports the connector's message as the reason it is
    /// unavailable.
    #[nervix_primitives::test]
    async fn a_connector_start_failure_leaves_the_emitter_unavailable_with_its_own_message() {
        let mut emitter = FakeEmitter::<Records>::new([]);
        emitter.open_refusal = Some(
            Report::new(EmitterOpenError::InvalidConfiguration { connector: "NATS" })
                .attach_printable("missing NATS client config key 'servers'"),
        );
        let Err(error) = open(&ScriptedRecords::opening(emitter), None).await else {
            panic!("a start failure must leave the emitter unavailable")
        };
        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::InitializeConnector
        );
        assert_eq!(
            emitter_error_message(&error),
            "missing NATS client config key 'servers'"
        );
    }

    /// A record emitter's connector opens before the host pairs it with its codec, so one without a
    /// codec is refused by the host once its connector opened.
    #[nervix_primitives::test]
    async fn a_record_emitter_is_paired_with_its_codec_once_its_connector_opened() {
        let emitter = FakeEmitter::<Records>::new([]);
        let observations = emitter.observations();
        let Err(error) = open(&ScriptedRecords::opening(emitter), None).await else {
            panic!("a record emitter needs its codec")
        };
        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::InvalidConnectorConfig
        );
        assert_eq!(
            emitter_error_message(&error),
            "zeromq emitter requires an encoding codec"
        );
        assert_eq!(
            observations.lock().lifecycle,
            [EmitterLifecycleOperation::Open]
        );

        let codec = EntrypointTestDomain {
            relays: &[],
            fields: &[("value", ParseAsType::I64)],
            branch_fields: &[],
        }
        .codec();
        let emitter = FakeEmitter::<Records>::new([]);
        let observations = emitter.observations();
        if let Err(error) = open(&ScriptedRecords::opening(emitter), Some(&codec)).await {
            panic!("a record emitter with its codec opens: {error:#}");
        }
        assert_eq!(
            observations.lock().lifecycle,
            [EmitterLifecycleOperation::Open]
        );
    }

    /// The columns a row emitter maps are compiled before its connector opens, so a mapping that
    /// cannot compile is the failure and nothing of the connector runs.
    #[nervix_primitives::test]
    async fn a_mapping_that_does_not_compile_fails_before_its_connector_opens() {
        let emitter = FakeEmitter::<Rows>::new([]);
        let observations = emitter.observations();
        let unmapped = ScriptedRows {
            emitter: Mutex::new(Some(emitter)),
            mapping: mapping("input.absent"),
        };
        let Err(error) = open(&unmapped, None).await else {
            panic!("a mapping of an absent field does not compile")
        };
        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::InitializeConnector
        );
        assert!(
            error.contains::<crate::runtime::emitter_values::MappedValuesError>(),
            "{error:#}"
        );
        assert!(observations.lock().lifecycle.is_empty());

        let emitter = FakeEmitter::<Rows>::new([]);
        let observations = emitter.observations();
        let mapped = ScriptedRows {
            emitter: Mutex::new(Some(emitter)),
            mapping: mapping("input.value"),
        };
        if let Err(error) = open(&mapped, None).await {
            panic!("a row emitter whose mapping compiles opens: {error:#}");
        }
        assert_eq!(
            observations.lock().lifecycle,
            [EmitterLifecycleOperation::Open]
        );
    }
}
