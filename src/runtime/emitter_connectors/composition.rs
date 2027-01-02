//! The one path that opens an emitter's connector from its start plan.
//!
//! Layer: data plane.
//! - **Owns.** The steps every emitter connector is opened in, and their order: preparing the input
//!   the host hands the connector, taking the handle it reaches its node through with the lease of
//!   a client it shares, converting its start plan to its connector's plan, opening the connector,
//!   and pairing the opened connector with that input.
//! - **Depends on.** The connector emitter contract, the host's record encoding, request
//!   preparation and values projection, the lease a pooled client's host takes, and the conversion
//!   each start plan supplies.
//! - **Must not know.** Any one connector, its driver or its configuration, when the emitter
//!   publishes, or how it buffers or retries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "an emitter's connector is opened before the emitter publishes through it"
    )
)]

use std::future::{self, Future};

use async_trait::async_trait;
use error_stack::ResultExt as _;
use nervix_connector::{
    EmitterHost, EmitterStartResult, PooledClient, RecordEmitter, RowEmitter, RowRequestEmitter,
    RowWriteEmitter,
};
use nervix_models::EmitterBodyForm;

use super::super::{
    emitter_http_requests::{HttpRequestBody, PreparedRequestEmitter},
    *,
};

/// What one emitter's connector is opened for.
pub(super) struct EmitterUnit<'a> {
    pub(super) plan: &'a EmitterStartPlan,
    pub(super) context: &'a EmitterConnectorContext,
    pub(super) input_schema: &'a CompiledSchema,
    pub(super) output_schema: &'a Arc<CompiledSchema>,
    pub(super) codec: Option<&'a Arc<CompiledCodec>>,
}

/// Proves at compile time that a composed emitter connector exposes the exact same declaration
/// that the vocabulary reaches through its `ConnectorKind`.
const fn assert_emitter_declarations<C: nervix_connector::EmitterConnector>() {
    assert!(
        C::DEFINED_NAMES.const_eq(&nervix_models::defined_names(C::KIND.connector())),
        "composed emitter connector declarations must match the vocabulary declaration for its \
         connector"
    );
}

/// Proves at compile time that a composed pooled client exposes the exact same declaration that
/// the vocabulary reaches through its `ConnectorKind`.
const fn assert_pooled_client_declarations<K: PooledClient>() {
    assert!(
        K::DEFINED_NAMES.const_eq(&nervix_models::defined_names(K::CONNECTOR)),
        "composed pooled client declarations must match the vocabulary declaration for its \
         connector"
    );
}

impl EmitterUnit<'_> {
    /// The handle of a connector whose entity shares `client`, with the lease this host takes for
    /// it within the `bounds` of its pool.
    pub(super) async fn host_leasing<K: PooledClient>(
        &self,
        client: &EmitterClientSpec,
        bounds: K::Bounds,
    ) -> EmitterRuntimeResult<EmitterHost> {
        self.leasing::<K>(self.context.emitter_host(), client, bounds)
            .await
    }

    /// `host` with the lease taken on what the emitters of `client` share, for an entity whose
    /// handle already carries its client's request places.
    pub(super) async fn leasing<K: PooledClient>(
        &self,
        host: EmitterHost,
        client: &EmitterClientSpec,
        bounds: K::Bounds,
    ) -> EmitterRuntimeResult<EmitterHost> {
        const {
            assert_pooled_client_declarations::<K>();
        }
        let lease = self
            .context
            .lease_pooled_client::<K>(client, bounds)
            .await?;
        Ok(EmitterHost::leasing(host, lease))
    }
}

/// One transport entity's start plan, as the composition path opens its connector.
///
/// A plan supplies only what is particular to its connector: the input the host prepares for it,
/// the client it shares, and the conversion to the connector's own plan.
pub(super) trait EmitterComposition: Sync {
    /// The connector that publishes to the entity.
    type Connector: nervix_connector::EmitterConnector;
    /// The input the host prepares for the connector.
    type Input: EmitterInput<Self>;

    /// The handle the connector reaches its node through.
    fn host(
        &self,
        unit: &EmitterUnit<'_>,
    ) -> impl Future<Output = EmitterRuntimeResult<EmitterHost>> + Send {
        future::ready(Ok(unit.context.emitter_host()))
    }

    /// Converts this start plan to the plan its connector opens, for an `input` the host prepared.
    ///
    /// A plan whose conversion its connector could never open with, such as a Sentry client whose
    /// `dsn` names no project, is refused before anything of the connector opens, as the connector
    /// would refuse it.
    fn connector_plan(
        &self,
        unit: &EmitterUnit<'_>,
        input: &Self::Input,
    ) -> EmitterStartResult<<Self::Connector as nervix_connector::EmitterConnector>::Plan>;
}

/// The input the host prepares for the connectors of one family.
pub(super) trait EmitterInput<P: EmitterComposition + ?Sized>: Sized + Send {
    /// Prepares the input before anything of the connector opens. Preparing another input than the
    /// body the entity of `P` declares fails to compile.
    fn prepare(plan: &P, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<Self>;

    /// Pairs the opened `connector` with the input the host publishes through it.
    fn pair(
        self,
        connector: P::Connector,
        unit: &EmitterUnit<'_>,
    ) -> EmitterRuntimeResult<Box<dyn EmitterConnector>>;
}

/// Records the host encodes with the emitter's codec, one for each message or one for each batch of
/// the `BATCH` clause the emitter declares.
pub(super) struct EncodedRecords;

impl<P> EmitterInput<P> for EncodedRecords
where
    P: EmitterComposition,
    P::Connector: RecordEmitter + 'static,
{
    fn prepare(_plan: &P, _unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<Self> {
        const {
            assert!(
                matches!(declared_body::<P>(), EmitterBodyForm::Codec),
                "the host encodes records for an entity whose declared body is a codec's"
            );
        }
        Ok(Self)
    }

    /// The registry requires `ENCODE USING` on exactly the emitters that publish encoded records,
    /// so a record emitter always receives its codec here.
    fn pair(
        self,
        connector: P::Connector,
        unit: &EmitterUnit<'_>,
    ) -> EmitterRuntimeResult<Box<dyn EmitterConnector>> {
        let Some(codec) = unit.codec else {
            return Err(
                Report::new(EmitterRuntimeError::InvalidConnectorConfig).attach_printable(format!(
                    "{} emitter requires an encoding codec",
                    unit.plan.label
                )),
            );
        };
        Ok(Box::new(EncodedRecordEmitter {
            connector: Box::new(connector),
            codec: codec.clone(),
            batch: unit.plan.connector.batch(),
        }))
    }
}

/// Requests whose body is the bytes of the codec the emitter encodes its records with, or no
/// content for an emitter declared `WITHOUT BODY`, which names no codec.
pub(super) struct EncodedRequests;

impl<P> EmitterInput<P> for EncodedRequests
where
    P: EmitterComposition,
    P::Connector: nervix_connector::HttpRequestEmitter + 'static,
{
    fn prepare(_plan: &P, _unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<Self> {
        const {
            assert!(
                matches!(declared_body::<P>(), EmitterBodyForm::CodecOrWithoutBody),
                "the host forms requests for an entity whose declared body may be absent"
            );
        }
        Ok(Self)
    }

    fn pair(
        self,
        connector: P::Connector,
        unit: &EmitterUnit<'_>,
    ) -> EmitterRuntimeResult<Box<dyn EmitterConnector>> {
        let body = match unit.codec {
            Some(codec) => HttpRequestBody::Encoded(codec.clone()),
            None => HttpRequestBody::Absent,
        };
        Ok(Box::new(PreparedRequestEmitter::new(
            Box::new(connector),
            body,
        )))
    }
}

/// How the entity of `P` declares the body of its emitters.
const fn declared_body<P: EmitterComposition>() -> EmitterBodyForm {
    nervix_models::EmitterEntityCapabilities::of(
        <P::Connector as nervix_connector::EmitterConnector>::KIND,
    )
    .body
}

/// A start plan whose statement maps its columns in `VALUES`.
pub(super) trait MappedEmitter {
    fn mapping(&self) -> &MappedValuesPlan;
}

/// Compiles the `VALUES` mapping of `plan` before the connector it feeds opens.
///
/// A mapping that cannot compile never produces a column, so the emitter reports the failure the
/// same way it reports a client it could not open and recompiles on its next attempt.
fn projection<P>(plan: &P, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<MappedValuesProjection>
where
    P: EmitterComposition + MappedEmitter,
{
    const {
        assert!(
            matches!(declared_body::<P>(), EmitterBodyForm::Values),
            "the host maps columns for an entity whose declared body is VALUES"
        );
    }
    MappedValuesProjection::compile(MappedValuesProjectionInit {
        vm_settings: unit.context.runtime.inner.vm_settings,
        emitter: &unit.context.emitter,
        mapping: plan.mapping(),
        input_schema: unit.input_schema.arrow_schema(),
        input_sensitivity: unit.input_schema.vm_sensitivity(),
        udfs: unit.context.udfs.as_ref(),
    })
    .change_context(EmitterRuntimeError::InitializeConnector)
}

/// The mapped columns of rows a connector writes.
pub(super) struct MappedRows {
    pub(super) projection: MappedValuesProjection,
}

impl<P> EmitterInput<P> for MappedRows
where
    P: EmitterComposition + MappedEmitter,
    P::Connector: RowEmitter + 'static,
{
    fn prepare(plan: &P, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<Self> {
        Ok(Self {
            projection: projection(plan, unit)?,
        })
    }

    fn pair(
        self,
        connector: P::Connector,
        _unit: &EmitterUnit<'_>,
    ) -> EmitterRuntimeResult<Box<dyn EmitterConnector>> {
        Ok(Box::new(MappedRowEmitter::new(
            Box::new(connector),
            self.projection,
        )))
    }
}

/// The mapped columns a connector prepares its requests from.
pub(super) struct MappedRowRequests {
    pub(super) projection: MappedValuesProjection,
}

impl<P> EmitterInput<P> for MappedRowRequests
where
    P: EmitterComposition + MappedEmitter,
    P::Connector: RowRequestEmitter + 'static,
{
    fn prepare(plan: &P, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<Self> {
        Ok(Self {
            projection: projection(plan, unit)?,
        })
    }

    fn pair(
        self,
        connector: P::Connector,
        _unit: &EmitterUnit<'_>,
    ) -> EmitterRuntimeResult<Box<dyn EmitterConnector>> {
        Ok(Box::new(MappedRequestEmitter::new(
            Box::new(connector),
            self.projection,
        )))
    }
}

/// The mapped columns a connector plans whole writes from, each repeated unchanged until it is
/// answered for.
pub(super) struct MappedRowWrites {
    pub(super) projection: MappedValuesProjection,
}

impl<P> EmitterInput<P> for MappedRowWrites
where
    P: EmitterComposition + MappedEmitter,
    P::Connector: RowWriteEmitter + 'static,
{
    fn prepare(plan: &P, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<Self> {
        Ok(Self {
            projection: projection(plan, unit)?,
        })
    }

    fn pair(
        self,
        connector: P::Connector,
        _unit: &EmitterUnit<'_>,
    ) -> EmitterRuntimeResult<Box<dyn EmitterConnector>> {
        Ok(Box::new(MappedRowWriteEmitter::new(
            Box::new(connector),
            self.projection,
        )))
    }
}

/// A start plan behind the one place its variant is selected.
#[async_trait]
pub(super) trait ComposedEmitter: Sync {
    /// Opens the plan's connector for `unit`.
    async fn open(&self, unit: &EmitterUnit<'_>)
    -> EmitterRuntimeResult<Box<dyn EmitterConnector>>;
}

#[async_trait]
impl<P> ComposedEmitter for P
where
    P: EmitterComposition,
{
    async fn open(
        &self,
        unit: &EmitterUnit<'_>,
    ) -> EmitterRuntimeResult<Box<dyn EmitterConnector>> {
        use nervix_connector::EmitterConnector as _;

        const {
            assert_emitter_declarations::<P::Connector>();
        }
        let input = P::Input::prepare(self, unit)?;
        let host = self.host(unit).await?;
        let plan = self
            .connector_plan(unit, &input)
            .change_context(EmitterRuntimeError::InitializeConnector)?;
        let connector = P::Connector::open(plan, host)
            .await
            .change_context(EmitterRuntimeError::InitializeConnector)?;
        input.pair(connector, unit)
    }
}
