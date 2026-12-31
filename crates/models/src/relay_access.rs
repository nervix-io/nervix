//! The relays a node reads and writes.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** For every kind of Model, the relays whose rows its node reads, the relays whose
//!   materialized state it reads and the relays it writes rows into, with how it reads or writes
//!   each, whose rows it carries there and what becomes of the acknowledgement those rows carry.
//! - **Depends on.** The Models and the clauses of them that name a relay.
//! - **Must not know.** How a graph is built, held, stopped, placed or executed from the answer.
//!
//! Every decision that follows data through a domain's graph reads this one answer, so they all
//! count the same writers: a route, an error arm of a route, an error arm of the node itself and a
//! correlation timeout alike. The answer is written by taking every Model, and every clause that
//! can name a relay, apart field by field. A new kind, field or clause therefore fails to compile
//! here until it says which relays it reads or writes.
//!
//! An expression names a relay only to read its materialized state, and only a relay its node
//! declares as a dependency, so the fields that hold expressions add nothing to the answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use crate::{
    AckMode, CorrelationTimeoutAction, CorrelationTimeoutPolicy, CreateClientAzureBlob,
    CreateClientBigQuery, CreateClientClickHouse, CreateClientElasticsearch, CreateClientGcs,
    CreateClientHttp, CreateClientIcebergRest, CreateClientKafka, CreateClientMongoDb,
    CreateClientMqtt, CreateClientMySql, CreateClientNats, CreateClientOtel, CreateClientPostgres,
    CreateClientPrometheus, CreateClientPulsar, CreateClientRabbitMq, CreateClientRedis,
    CreateClientS3, CreateClientSentry, CreateClientSnowflake, CreateClientSqs, CreateClientSyslog,
    CreateClientWebsockets, CreateClientZeroMq, CreateCodec, CreateCorrelator, CreateDeduplicator,
    CreateEmitter, CreateEndpoint, CreateGenerator, CreateInferencer, CreateIngestor,
    CreateJunction, CreateLookup, CreateParametrizer, CreatePlacement, CreateReingestor,
    CreateRelay, CreateReorderer, CreateSchema, CreateSignalingProtocol, CreateUdf, CreateVhost,
    CreateWasmProcessor, CreateWindowProcessor, CreateWireSchema, ErrorArms, FlushPolicy,
    MaterializedStateDependency, MaterializedStatePolicy, Model, ProcessorInputs, ProcessorOutput,
    ProcessorOutputs, RelayName,
};

/// The relays one node reads and writes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RelayAccess<'model> {
    /// The relays whose rows the node reads, in written order, a correlator's left side first.
    pub record_inputs: Vec<&'model RelayName>,
    /// What the node does with the acknowledgement of the rows it reads.
    pub acknowledgement: RowAcknowledgement,
    /// The relays whose materialized state the node reads, in written order. State is resolved by
    /// key rather than delivered, so a read of it carries no rows.
    pub state_reads: Vec<RelayStateRead<'model>>,
    /// Every way the node writes rows into a relay. A relay it writes in several ways is listed
    /// once for each.
    pub writes: Vec<RelayWrite<'model>>,
}

/// What a node does with the acknowledgement of the rows it reads, by which each row's source
/// learns that the row is finished. The Data-Plane Concurrency chapter's table of pass-through and
/// terminal nodes states where each kind answers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RowAcknowledgement {
    /// The node reads no rows.
    #[default]
    NoRows,
    /// The node is `DETACHED`: the relay answers for a row as it hands the row over, so the source
    /// of a row the node holds waits for nothing more.
    AnsweredByRelay,
    /// The node is terminal: it answers for each row itself, and no row it writes carries the
    /// acknowledgement on.
    EndsHere,
    /// The node is pass-through: the rows it writes from a row carry the row's acknowledgement on,
    /// and it answers itself only for a row that ends at the node.
    PassedOn,
}

impl RowAcknowledgement {
    /// Of a pass-through node that reads its rows in `mode`.
    const fn passed_on(mode: AckMode) -> Self {
        match mode {
            AckMode::Attached => Self::PassedOn,
            AckMode::Detached => Self::AnsweredByRelay,
        }
    }

    /// Of a terminal node that reads its rows in `mode`.
    const fn ending(mode: AckMode) -> Self {
        match mode {
            AckMode::Attached => Self::EndsHere,
            AckMode::Detached => Self::AnsweredByRelay,
        }
    }
}

/// One relay whose materialized state a node reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelayStateRead<'model> {
    pub relay: &'model RelayName,
    pub way: RelayStateReadWay<'model>,
}

/// How a node reads a relay's materialized state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayStateReadWay<'model> {
    /// A declared dependency, whose state the node's expressions read beside its input, with what
    /// a key absent from that state does: a `REQUIRED WAIT` holds the message until it is present.
    Dependency(&'model MaterializedStatePolicy),
    /// The one relay a generator samples on its cadence, which takes the place of an input.
    GeneratorSource,
}

/// One way a node writes rows into a relay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayWrite<'model> {
    pub relay: &'model RelayName,
    pub way: RelayWriteWay,
    /// The flush that sends the rows written this way: the route's for its own rows and for what
    /// its error arms send, and the emitter's for what its error arms send. Without one the node
    /// sends them as soon as it has them.
    pub flush_policy: Option<&'model FlushPolicy>,
    /// The record inputs whose rows the node carries into `relay` this way: every one of them,
    /// except along a correlation timeout, which sends only its own side's unmatched rows. A node
    /// that reads no rows carries none.
    pub carries: Vec<&'model RelayName>,
}

/// How a node writes rows into a relay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayWriteWay {
    /// `TO <relay>`: the route at this place among the node's routes, counted from zero.
    Route { position: usize },
    /// `SEND TO <relay>` in an error arm of the route at this place among the node's routes.
    RouteErrorArm { position: usize },
    /// `SEND TO <relay>` in an error arm the node writes before its first route.
    NodeErrorArm,
    /// `SEND TO <relay>` in an error arm of an emitter, which has no routes.
    EmitterErrorArm,
    /// `ON CORRELATION TIMEOUT SEND TO <relay>`.
    CorrelationTimeout,
}

impl RelayWriteWay {
    /// Whether a row a pass-through node writes this way carries on the acknowledgement of the row
    /// it came from. A record an error arm sends is a new row: the node answers for the failed row
    /// itself, once the relay has taken the record.
    pub const fn carries_acknowledgement_on(self) -> bool {
        match self {
            Self::Route { position: _ } | Self::CorrelationTimeout => true,
            Self::RouteErrorArm { position: _ } | Self::NodeErrorArm | Self::EmitterErrorArm => {
                false
            }
        }
    }
}

impl<'model> RelayAccess<'model> {
    /// The relays the node takes its work from, in written order: every relay whose rows it reads,
    /// and the relay a generator samples. Nothing new reaches the node once all of them are closed.
    /// A declared dependency is not among them, since its state only accompanies the rows the node
    /// reads.
    pub fn intake(&self) -> impl Iterator<Item = &'model RelayName> + '_ {
        self.record_inputs.iter().copied().chain(self.sampled())
    }

    /// The relay a generator samples. A generator makes a new record on every cadence for as long as
    /// this relay is open, whether or not anything new is written into it.
    pub fn sampled(&self) -> impl Iterator<Item = &'model RelayName> + '_ {
        self.state_reads
            .iter()
            .filter(|read| read.way == RelayStateReadWay::GeneratorSource)
            .map(|read| read.relay)
    }

    /// What a node with routes reads and writes: the rows of `inputs` with what becomes of their
    /// `acknowledgement`, the state of `dependencies`, its routes with their error arms, and its
    /// own error arms.
    fn of_processor(
        inputs: &'model ProcessorInputs,
        acknowledgement: RowAcknowledgement,
        dependencies: &'model [MaterializedStateDependency],
        outputs: &'model ProcessorOutputs,
        error_arms: &'model ErrorArms,
    ) -> Self {
        let mut access = Self {
            record_inputs: input_relays(inputs),
            acknowledgement,
            state_reads: dependency_reads(dependencies),
            writes: Vec::new(),
        };
        access.write_routes(outputs);
        access.write_error_arms(error_arms, RelayWriteWay::NodeErrorArm, None);
        access
    }

    /// Adds every route of `outputs` and the error arms of each.
    fn write_routes(&mut self, outputs: &'model ProcessorOutputs) {
        let ProcessorOutputs { routes } = outputs;
        for (position, route) in routes.iter().enumerate() {
            let ProcessorOutput {
                relay,
                construction: _,
                flush_policy,
                error_arms,
                parametrization: _,
            } = route;
            let flush_policy = flush_policy.as_ref();
            self.writes.push(RelayWrite {
                relay,
                way: RelayWriteWay::Route { position },
                flush_policy,
                carries: self.record_inputs.clone(),
            });
            let way = RelayWriteWay::RouteErrorArm { position };
            self.write_error_arms(error_arms, way, flush_policy);
        }
    }

    /// Adds every relay the arms of one list send to, once each, with the flush that sends what
    /// they write.
    fn write_error_arms(
        &mut self,
        error_arms: &'model ErrorArms,
        way: RelayWriteWay,
        flush_policy: Option<&'model FlushPolicy>,
    ) {
        for relay in error_arms.send_relays() {
            self.writes.push(RelayWrite {
                relay,
                way,
                flush_policy,
                carries: self.record_inputs.clone(),
            });
        }
    }

    /// Adds the relay a correlator's timeout action sends the unmatched rows of `side` to.
    fn write_correlation_timeout(
        &mut self,
        action: &'model CorrelationTimeoutAction,
        side: &'model ProcessorInputs,
    ) {
        match action {
            CorrelationTimeoutAction::SendTo { relay } => self.writes.push(RelayWrite {
                relay,
                way: RelayWriteWay::CorrelationTimeout,
                flush_policy: None,
                carries: input_relays(side),
            }),
            CorrelationTimeoutAction::Drop => {}
        }
    }

    fn of_correlator(correlator: &'model CreateCorrelator) -> Self {
        let CreateCorrelator {
            labels: _,
            memory_request: _,
            name: _,
            left,
            right,
            output_routes,
            parametrized_by: _,
            correlate_by: _,
            match_policy: _,
            max_time: _,
            timeout_policy,
            mode,
            filter_where: _,
            materialized_state,
            error_arms,
        } = correlator;
        let mut record_inputs = input_relays(left);
        record_inputs.extend(input_relays(right));
        let mut access = Self {
            record_inputs,
            acknowledgement: RowAcknowledgement::passed_on(*mode),
            state_reads: dependency_reads(materialized_state),
            writes: Vec::new(),
        };
        access.write_routes(output_routes);
        let CorrelationTimeoutPolicy {
            left: left_timeout,
            right: right_timeout,
        } = timeout_policy;
        access.write_correlation_timeout(left_timeout, left);
        access.write_correlation_timeout(right_timeout, right);
        access.write_error_arms(error_arms, RelayWriteWay::NodeErrorArm, None);
        access
    }

    fn of_emitter(emitter: &'model CreateEmitter) -> Self {
        let CreateEmitter {
            labels: _,
            memory_request: _,
            name: _,
            from,
            instances: _,
            body: _,
            envelope: _,
            connector: _,
            batch: _,
            flush_policy,
            error_arms,
            mode,
            construction: _,
            materialized_state,
        } = emitter;
        let mut access = Self {
            record_inputs: input_relays(from),
            acknowledgement: RowAcknowledgement::ending(*mode),
            state_reads: dependency_reads(materialized_state),
            writes: Vec::new(),
        };
        access.write_error_arms(
            error_arms,
            RelayWriteWay::EmitterErrorArm,
            Some(flush_policy),
        );
        access
    }

    fn of_generator(generator: &'model CreateGenerator) -> Self {
        let CreateGenerator {
            labels: _,
            memory_request: _,
            name: _,
            materialized_relay,
            parametrized_by: _,
            each: _,
            output_routes,
        } = generator;
        let mut access = Self {
            record_inputs: Vec::new(),
            acknowledgement: RowAcknowledgement::NoRows,
            state_reads: vec![RelayStateRead {
                relay: materialized_relay,
                way: RelayStateReadWay::GeneratorSource,
            }],
            writes: Vec::new(),
        };
        access.write_routes(output_routes);
        access
    }

    /// An ingestor reads an external system, whatever its `input` is, and no relay.
    fn of_ingestor(ingestor: &'model CreateIngestor) -> Self {
        let CreateIngestor {
            labels: _,
            memory_request: _,
            name: _,
            output_routes,
            input: _,
            timestamp_source: _,
            filter_where: _,
            error_arms,
        } = ingestor;
        let mut access = Self::default();
        access.write_routes(output_routes);
        access.write_error_arms(error_arms, RelayWriteWay::NodeErrorArm, None);
        access
    }
}

/// The relays `inputs` names. Each `WHERE` filters the rows of one of them.
fn input_relays(inputs: &ProcessorInputs) -> Vec<&RelayName> {
    let ProcessorInputs {
        from,
        r#where: _,
        collect_policy: _,
    } = inputs;
    from.iter().collect()
}

fn dependency_reads(dependencies: &[MaterializedStateDependency]) -> Vec<RelayStateRead<'_>> {
    let mut reads = Vec::with_capacity(dependencies.len());
    for dependency in dependencies {
        let MaterializedStateDependency { relay, policy } = dependency;
        reads.push(RelayStateRead {
            relay,
            way: RelayStateReadWay::Dependency(policy),
        });
    }
    reads
}

impl<Version> Model<Version> {
    /// The relays this Model's node reads and writes. A relay is read and written only by other
    /// nodes, and configuration carries no data, so both read and write none.
    pub fn relay_access(&self) -> RelayAccess<'_> {
        match self {
            Self::Ingestor(ingestor) => RelayAccess::of_ingestor(ingestor),
            Self::Generator(generator) => RelayAccess::of_generator(generator),
            Self::Correlator(correlator) => RelayAccess::of_correlator(correlator),
            Self::Emitter(emitter) => RelayAccess::of_emitter(emitter),
            Self::Reingestor(CreateReingestor {
                labels: _,
                memory_request: _,
                name: _,
                from,
                output_routes,
                mode,
                materialized_state,
                filter_where: _,
                error_arms,
            })
            | Self::Junction(CreateJunction {
                labels: _,
                memory_request: _,
                name: _,
                from,
                output_routes,
                parametrized_by: _,
                mode,
                filter_where: _,
                materialized_state,
                error_arms,
            })
            | Self::Deduplicator(CreateDeduplicator {
                labels: _,
                memory_request: _,
                name: _,
                from,
                output_routes,
                parametrized_by: _,
                deduplicate_on: _,
                max_time: _,
                mode,
                filter_where: _,
                materialized_state,
                error_arms,
            })
            | Self::Reorderer(CreateReorderer {
                labels: _,
                memory_request: _,
                name: _,
                from,
                output_routes,
                parametrized_by: _,
                order_by: _,
                max_time: _,
                mode,
                filter_where: _,
                materialized_state,
                error_arms,
            })
            | Self::Inferencer(CreateInferencer {
                labels: _,
                name: _,
                from,
                output_routes,
                parametrized_by: _,
                resource: _,
                resource_version: _,
                file: _,
                working_memory: _,
                inputs: _,
                state: _,
                output_schema: _,
                mode,
                filter_where: _,
                materialized_state,
                error_arms,
            })
            | Self::WasmProcessor(CreateWasmProcessor {
                labels: _,
                memory_request: _,
                name: _,
                from,
                output_routes,
                parametrized_by: _,
                resource: _,
                resource_version: _,
                file: _,
                limits: _,
                rejected_state_policy: _,
                mode,
                filter_where: _,
                materialized_state,
                error_arms,
            }) => RelayAccess::of_processor(
                from,
                RowAcknowledgement::passed_on(*mode),
                materialized_state,
                output_routes,
                error_arms,
            ),
            Self::WindowProcessor(CreateWindowProcessor {
                labels: _,
                memory_request: _,
                name: _,
                from,
                output_routes,
                parametrized_by: _,
                width: _,
                step: _,
                state_limit: _,
                mode,
                filter_where: _,
                materialized_state,
                error_arms,
            }) => RelayAccess::of_processor(
                from,
                RowAcknowledgement::ending(*mode),
                materialized_state,
                output_routes,
                error_arms,
            ),
            Self::Relay(CreateRelay {
                labels: _,
                memory_request: _,
                name: _,
                schema: _,
                buffer: _,
                parametrization: _,
                materialized_state: _,
            })
            | Self::Schema(CreateSchema {
                labels: _,
                name: _,
                fields: _,
            })
            | Self::WireJsonSchema(CreateWireSchema {
                labels: _,
                name: _,
                strictness: _,
                fields: _,
            })
            | Self::WireCborSchema(CreateWireSchema {
                labels: _,
                name: _,
                strictness: _,
                fields: _,
            })
            | Self::WireAvroSchema(CreateWireSchema {
                labels: _,
                name: _,
                strictness: _,
                fields: _,
            })
            | Self::Codec(CreateCodec {
                labels: _,
                name: _,
                wire_format: _,
                schema: _,
                encoding_rules: _,
            })
            | Self::ClientKafka(CreateClientKafka {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientPulsar(CreateClientPulsar {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientSentry(CreateClientSentry {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientOtel(CreateClientOtel {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientPrometheus(CreateClientPrometheus {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientMqtt(CreateClientMqtt {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientNats(CreateClientNats {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientRabbitMq(CreateClientRabbitMq {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientZeroMq(CreateClientZeroMq {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientSqs(CreateClientSqs {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientSyslog(CreateClientSyslog {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientS3(CreateClientS3 {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientGcs(CreateClientGcs {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientAzureBlob(CreateClientAzureBlob {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientIcebergRest(CreateClientIcebergRest {
                labels: _,
                name: _,
                mount: _,
                config: _,
            })
            | Self::ClientHttp(CreateClientHttp {
                labels: _,
                name: _,
                max_requests: _,
                mount: _,
                config: _,
            })
            | Self::ClientClickHouse(CreateClientClickHouse {
                labels: _,
                name: _,
                max_requests: _,
                mount: _,
                config: _,
            })
            | Self::ClientBigQuery(CreateClientBigQuery {
                labels: _,
                name: _,
                max_requests: _,
                mount: _,
                config: _,
            })
            | Self::ClientSnowflake(CreateClientSnowflake {
                labels: _,
                name: _,
                max_requests: _,
                mount: _,
                config: _,
            })
            | Self::ClientElasticsearch(CreateClientElasticsearch {
                labels: _,
                name: _,
                max_requests: _,
                mount: _,
                config: _,
            })
            | Self::ClientRedis(CreateClientRedis {
                labels: _,
                name: _,
                pool: _,
                mount: _,
                config: _,
            })
            | Self::ClientPostgres(CreateClientPostgres {
                labels: _,
                name: _,
                pool: _,
                mount: _,
                config: _,
            })
            | Self::ClientMySql(CreateClientMySql {
                labels: _,
                name: _,
                pool: _,
                mount: _,
                config: _,
            })
            | Self::ClientMongoDb(CreateClientMongoDb {
                labels: _,
                name: _,
                pool: _,
                mount: _,
                config: _,
            })
            | Self::ClientWebsockets(CreateClientWebsockets {
                labels: _,
                name: _,
                mount: _,
                signaling_protocol: _,
                config: _,
            })
            | Self::Vhost(CreateVhost {
                labels: _,
                name: _,
                hostnames: _,
                tls: _,
            })
            | Self::Parametrizer(CreateParametrizer {
                labels: _,
                name: _,
                schema: _,
                ttl: _,
                partitions: _,
                max_branches: _,
            })
            | Self::Endpoint(CreateEndpoint {
                labels: _,
                name: _,
                on_vhost: _,
                path: _,
                kind: _,
            })
            | Self::SignalingProtocol(CreateSignalingProtocol {
                labels: _,
                name: _,
                format: _,
                on_connect: _,
            })
            | Self::Lookup(CreateLookup {
                labels: _,
                name: _,
                key_field: _,
                resource: _,
                resource_version: _,
                path: _,
                decode_using_codec: _,
            })
            | Self::Placement(CreatePlacement {
                labels: _,
                name: _,
                rule: _,
                rank: _,
            })
            | Self::Udf(CreateUdf {
                labels: _,
                name: _,
                language: _,
                arguments: _,
                returns: _,
                volatile: _,
                code: _,
                code_hash: _,
            }) => RelayAccess::default(),
        }
    }
}
