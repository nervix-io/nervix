//! Redis Pub/Sub entities: the emitter and the command pool it publishes through, here, and the
//! ingestor in a module of its own.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The pooled client of a Redis `CLIENT`: opening the node's one pool of command
//!   connections, trying every address of a new connection at once, Redis's setup and check of each
//!   of them, the `connect_timeout_ms` that bounds opening one and checking one out, the
//!   `timeout_ms` that bounds Redis's answer to each command, keeping the declared minimum
//!   established, checked-out connections counted with idle ones, and the idle and maximum
//!   lifetimes it retires them at. The emitter: publishing each record to its channel on a
//!   connection it borrows for that record alone, and what Redis's answer, or its absence within
//!   `timeout_ms`, makes of the record.
//! - **Depends on.** The connector contract's record emitter, its pooled client and the lease on
//!   one, this crate's connections of a client and its keeper of a pool's minimum, the node's DNS
//!   resolver, vocabulary values, `error-stack`, `redis`, `bb8`, `futures-util`'s joins, and the
//!   primitives boundary's tasks and timers.
//! - **Must not know.** How a name is looked up, an address dialled or a connection secured, how an
//!   ingestor subscribes, runtime batches, relays, branches, schedules, registry state, or another
//!   connector implementation. The host owns the node's one instance of the pool, every emitter's
//!   interest in it and what becomes of a published wait; the emitter reaches the pool only through
//!   the lease its handle carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        dns,
        executor,
        metrics,
        pool,
        tls_policy,
        reason = "the Redis Pub/Sub emitter publishes through the pool its host leased for it, \
                  whose connections dial through the node's resolver under the node's outward TLS \
                  policy and read TLS files on its bounded executor, and counts the publishes no \
                  subscriber received"
    )
)]

impl nervix_connector::ConnectorDeclarations for RedisPubSubEmitter {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_connector_redis_declarations::RedisDeclarations::DEFINED_NAMES;
}

impl nervix_connector::EmitterConnector for RedisPubSubEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = RedisPubSubEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests remain outside product execution")
)]
mod event_tests;
mod ingestor;
mod outcomes;
mod pool_minimum;
mod session;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
pub(crate) mod test_fixture;

use std::{fmt, num::NonZeroU32, time::Duration};

use async_trait::async_trait;
use error_stack::{FrameKind, Report, ResultExt as _};
pub use ingestor::{
    RedisPubSubIngestor, RedisPubSubIngestorError, RedisPubSubIngestorMessage,
    RedisPubSubIngestorPlan,
};
use meticulous::ResultExt as _;
use nervix_connector::{
    ClientConfigError, ClientConfigKey, ClientConfigReader, ClientPlaces, ConfiguredDeadline,
    ConnectorDeclarations, ConnectorDefinedNames, EmitterFinish, EmitterFinishResult, EmitterHost,
    EmitterLifecycle, EmitterOpenError, EmitterRecord, EmitterRecordId, EmitterStartResult,
    EmitterWriteError, HostTrustReading, PerRecordOutcome, PooledClient, PooledClientHost,
    PooledClientLease, RecordEmitter,
};
use nervix_connector_redis_declarations::{
    POOL_IDLE_TIMEOUT, POOL_MAX_LIFETIME, RedisDeclarations,
};
use nervix_dns::{DnsResolver, LookupShare};
use nervix_models::{
    ClientConfigEntry, ClientDeadline, ClientPoolBounds, ConnectorKind, ConnectorOutcome,
    DEFAULT_REDIS_COMMAND_TIMEOUT, ExternalOutcomeDeclaration, REDIS_PUBSUB_EXTERNAL_CODES,
    RedisChannelName,
};
use nervix_primitives::{
    publication::ArcSwapOption,
    sync::{Arc, OwnedSemaphorePermit, StdArc},
    task::{AbortOnDropHandle, spawn},
    time::{Instant, timeout},
};
use pool_minimum::{
    ConnectionClosures, EstablishedConnections, KeptPool, PoolMinimum, PoolMinimumError,
    Restoration,
};
use redis::{
    AsyncCommands, AsyncConnectionConfig, RedisConnectionInfo, RedisError, RedisFuture,
    aio::{ConnectionLike, MultiplexedConnection},
};
use session::CommandSetup;
use thiserror::Error;

use crate::connection::{Dialling, RedisServer};

/// The Redis replies the emitter and its command pool classify.
const EMITTER_OUTCOMES: &[ExternalOutcomeDeclaration] = REDIS_PUBSUB_EXTERNAL_CODES.outcomes;

/// Why the command pool could not open or establish a usable connection.
#[derive(Debug, Error)]
pub enum RedisCommandPoolError {
    /// The shared Redis client could not open, as the client error beneath says.
    #[error("failed to open the {connector} client of the command pool", connector = ConnectorKind::Redis)]
    Client,
    /// The shared connection owner could not open the socket or secure it.
    #[error("failed to open a {connector} command connection", connector = ConnectorKind::Redis)]
    Connection,
    /// The host could not supply the pool with the node's resolver.
    #[error("the {connector} command pool needs the DNS resolver of its node", connector = ConnectorKind::Redis)]
    MissingNodeResolver,
    /// One of the pool's lifetimes breaks the client schema's value rule.
    #[error("invalid {connector} client {key}", connector = ConnectorKind::Redis)]
    InvalidPoolLifetime { key: &'static str },
    /// The client's `timeout_ms` breaks the deadline rule, which the cause beneath names.
    #[error("invalid {connector} client timeout_ms", connector = ConnectorKind::Redis)]
    InvalidTimeout,
    /// Setting up a command connection failed or ran out of time.
    #[error("failed to set up the {connector} command connection", connector = ConnectorKind::Redis)]
    CommandSetup,
    /// The checkout probe did not get the required reply.
    #[error("the check of a {connector} command connection failed", connector = ConnectorKind::Redis)]
    CommandCheck,
}

/// Opens each physical command connection of the pool, within the client's `connect_timeout_ms`:
/// name resolution, the connection, TLS, Redis's own setup and the first `PING`. Each connection it
/// opens waits at most the client's `timeout_ms` for Redis to answer a command.
pub struct RedisCommandManager {
    server: RedisServer,
    dns: DnsResolver,
    /// How long a connection waits for Redis to answer one command: the checkout's `PING` or a
    /// `PUBLISH`.
    command_timeout: ConfiguredDeadline,
    refusals: CommandConnectionRefusals,
    /// Handed to every connection this manager opens, which signals it when it closes.
    closures: ConnectionClosures,
}

impl bb8::ManageConnection for RedisCommandManager {
    type Connection = RedisCommandConnection;
    type Error = Report<RedisCommandPoolError>;

    async fn connect(&self) -> Result<Self::Connection, Self::Error> {
        let opened = self.open().await;
        match &opened {
            Ok(_) => self.refusals.clear(),
            Err(error) => self.refusals.record(error),
        }
        opened
    }

    async fn is_valid(&self, connection: &mut Self::Connection) -> Result<(), Self::Error> {
        let checked = connection.check().await;
        if let Err(error) = &checked {
            self.refusals.record(error);
        }
        checked
    }

    fn has_broken(&self, _: &mut Self::Connection) -> bool {
        false
    }
}

impl RedisCommandManager {
    /// Open one connection and have Redis answer its login, its database selection and a `PING`.
    ///
    /// A connection Redis refuses one of them on is a connection that could not be opened, which
    /// the pool tries again only after a pause. The pool asks for another connection at once when
    /// the check of one it already holds fails.
    async fn open(&self) -> Result<RedisCommandConnection, Report<RedisCommandPoolError>> {
        // A command connection's lookup also keeps within the node's bound on the lookups of its
        // client libraries.
        let budget = self
            .server
            .budget(LookupShare::AtMost(self.dns.hook_budget()));
        let mut stream = self
            .server
            .connect(&self.dns, Dialling::AtOnce, &budget)
            .await
            .change_context(RedisCommandPoolError::Connection)?;
        let settings = self.server.settings();
        let setup = CommandSetup::new(&mut stream, settings).run();
        let Ok(set_up) = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(budget.remaining(), setup)
        )
        .await
        else {
            return Err(self
                .server
                .not_established("Redis's setup of the command connection")
                .change_context(RedisCommandPoolError::CommandSetup));
        };
        set_up?;
        // Redis is set up on the stream already, so the driver is left nothing to ask for.
        let nothing_to_set_up = RedisConnectionInfo::default().set_skip_set_lib_name();
        // The client's deadline replaces the half second the driver would otherwise give an answer.
        let answers =
            AsyncConnectionConfig::new().set_response_timeout(Some(self.command_timeout.bound()));
        let (connection, driver) =
            MultiplexedConnection::new_with_config(&nothing_to_set_up, stream, answers)
                .await
                .change_context(RedisCommandPoolError::CommandSetup)?;
        Ok(RedisCommandConnection {
            connection,
            database: settings.db(),
            _driver: AbortOnDropHandle::new(spawn(driver)),
            closures: self.closures.clone(),
        })
    }
}

/// One physical command connection of the pool, which tells the keeper of the pool's minimum when
/// the pool closes it.
pub struct RedisCommandConnection {
    connection: MultiplexedConnection,
    /// The database its setup selected.
    database: i64,
    /// The task that carries the connection's commands and answers, stopped with the connection.
    _driver: AbortOnDropHandle<()>,
    closures: ConnectionClosures,
}

impl RedisCommandConnection {
    /// Have Redis answer a `PING`, as every checkout does before it hands the connection over.
    async fn check(&mut self) -> Result<(), Report<RedisCommandPoolError>> {
        let answered: redis::RedisResult<String> = redis::Cmd::ping().query_async(self).await;
        let pong = answered.change_context(RedisCommandPoolError::CommandCheck)?;
        session::check_pong(pong)
    }
}

impl fmt::Debug for RedisCommandConnection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RedisCommandConnection")
            .finish_non_exhaustive()
    }
}

impl ConnectionLike for RedisCommandConnection {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a redis::Cmd) -> RedisFuture<'a, redis::Value> {
        self.connection.req_packed_command(cmd)
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        pipeline: &'a redis::Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<redis::Value>> {
        self.connection.req_packed_commands(pipeline, offset, count)
    }

    fn get_db(&self) -> i64 {
        self.database
    }
}

impl Drop for RedisCommandConnection {
    fn drop(&mut self) {
        self.closures.closed();
    }
}

/// The node's shared pool of Redis command connections for one named client.
///
/// Every entry is an independent connection, so the declared maximum bounds sockets rather than
/// handles, and a checked-out connection carries one publisher's outstanding operation alone.
/// Checking a connection out waits at most the client's `connect_timeout_ms`, which also bounds
/// opening each new connection; an open that fails is tried again within that deadline, after
/// 400 ms and then twice as long each time, at most half the deadline. The pool keeps the declared
/// minimum of established connections, counting the ones publishers have checked out with the idle
/// ones, and opens another only for a publisher that finds none idle. It closes a connection idle
/// for the client's `pool_idle_timeout_ms` or older than its `pool_max_lifetime_ms`, then opens
/// connections again to keep the minimum. Every connection waits at most the client's `timeout_ms`
/// for Redis to answer one command, half a second where the client leaves the key out.
#[derive(Clone, Debug)]
pub struct RedisCommandPool {
    shared: Arc<RedisCommandPoolShared>,
}

/// What every handle to one command pool shares.
#[derive(Debug)]
struct RedisCommandPoolShared {
    commands: CommandConnections,
    /// The task keeping `POOL SIZE MIN` established, stopped with the last handle. A pool whose
    /// minimum is zero keeps nothing.
    _minimum: Option<PoolMinimum>,
}

/// The pool's connections, the deadline that every checkout and every new connection keeps, and
/// the one every answer to a command keeps.
///
/// The task keeping the pool's minimum holds its own copy, so it never holds the handles that stop
/// it.
#[derive(Clone, Debug)]
struct CommandConnections {
    connections: bb8::Pool<RedisCommandManager>,
    places: Arc<ClientPlaces>,
    connect_timeout: ConfiguredDeadline,
    /// The client's `timeout_ms`, which the publish whose answer ran out of it names.
    command_timeout: ConfiguredDeadline,
    refusals: CommandConnectionRefusals,
}

/// The refusal Redis last answered the pool with, kept while nothing has changed it: a connection
/// that opens clears it, and any other failure replaces it.
///
/// bb8 hands a checkout no failure of a connection it opens or tests, so the owner of those two
/// steps leaves what Redis answered here for the checkout that ends without a connection.
#[derive(Clone, Default)]
struct CommandConnectionRefusals(Arc<ArcSwapOption<RedisError>>);

impl fmt::Debug for CommandConnectionRefusals {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CommandConnectionRefusals")
            .finish_non_exhaustive()
    }
}

impl CommandConnectionRefusals {
    fn latest(&self) -> Option<StdArc<RedisError>> {
        self.0.load_full()
    }

    /// Keep the refusal `failure` carries, or none where it is a failure of another kind.
    fn record(&self, failure: &Report<RedisCommandPoolError>) {
        let refusal = outcomes::misconfiguration(EMITTER_OUTCOMES, failure).cloned();
        self.0.store(refusal.map(StdArc::new));
    }

    fn clear(&self) {
        self.0.store(None);
    }
}

impl CommandConnections {
    async fn borrow(
        &self,
    ) -> Result<CommandBorrow<'_>, bb8::RunError<Report<RedisCommandPoolError>>> {
        let place = self.places.acquire().await;
        let connection = self.connections.get().await?;
        Ok(CommandBorrow {
            connection,
            _place: place,
        })
    }

    /// Open `minimum` connections into the pool before anything borrows from it.
    ///
    /// Nothing else holds the pool yet, so each one fits its maximum, and a connection that fails
    /// keeps its typed cause, which the open reports.
    async fn open_minimum(&self, minimum: NonZeroU32) -> Result<(), Report<RedisCommandPoolError>> {
        let opening = (0..minimum.get()).map(|_| self.connections.dedicated_connection());
        let opened = futures_util::future::try_join_all(opening).await?;
        for connection in opened {
            self.connections.add(connection).assured(
                "the minimum fits the maximum, nothing else borrows from the pool yet, and a \
                 command connection never reports itself broken",
            );
        }
        Ok(())
    }

    /// Why one checkout did not hand a connection over, beneath the restoration it belonged to.
    fn restoration_error(
        &self,
        error: bb8::RunError<Report<RedisCommandPoolError>>,
        restoration: Restoration,
    ) -> Report<PoolMinimumError> {
        let not_restored = PoolMinimumError::NotRestored {
            minimum: restoration.minimum,
        };
        match error {
            bb8::RunError::User(failure) => failure.change_context(not_restored),
            bb8::RunError::TimedOut => {
                let elapsed = self
                    .connect_timeout
                    .elapsed("checking out a Redis command connection");
                Report::new(elapsed).change_context(not_restored)
            }
        }
    }
}

impl KeptPool for CommandConnections {
    fn established(&self) -> EstablishedConnections {
        let state = self.connections.state();
        EstablishedConnections {
            total: state.connections,
            idle: state.idle_connections,
        }
    }

    async fn restore(&self, restoration: Restoration) -> Result<(), Report<PoolMinimumError>> {
        let checkouts = (0..restoration.checkouts.get()).map(|_| self.borrow());
        // Every checkout is held until all of them finish, so the idle connections are taken once
        // and the pool opens one for each checkout left without one.
        let held = futures_util::future::join_all(checkouts).await;
        let mut failure = None;
        for checkout in held {
            if let Err(error) = checkout
                && failure.is_none()
            {
                failure = Some(error);
            }
        }
        match failure {
            None => Ok(()),
            Some(error) => Err(self.restoration_error(error, restoration)),
        }
    }
}

/// One command connection borrowed from that pool, returned when it is dropped.
pub type RedisPooledConnection<'pool> = bb8::PooledConnection<'pool, RedisCommandManager>;

/// A borrow retains its place until the driver connection has been returned.
struct CommandBorrow<'pool> {
    connection: RedisPooledConnection<'pool>,
    _place: OwnedSemaphorePermit,
}

impl RedisCommandPool {
    /// Opens the pool of the client `config` declares through the services of its node, sized by
    /// its declared bounds and retiring connections at its declared lifetimes.
    ///
    /// Subscription connections are not drawn from here: a Redis Pub/Sub ingestor owns its own
    /// dedicated connection, so command-pool pressure never interrupts a healthy subscription.
    async fn establish(
        config: &[ClientConfigEntry],
        bounds: ClientPoolBounds,
        host: &PooledClientHost,
    ) -> Result<Self, Report<RedisCommandPoolError>> {
        let dns = host
            .dns()
            .change_context(RedisCommandPoolError::MissingNodeResolver)?;
        // The pool outlives any one of its connections, so an authority an operator adds to the
        // host's trust store counts from the next connection on, without the pool being reopened.
        let server = RedisServer::open(
            config,
            HostTrustReading::EachConnection,
            host.tls_policy(),
            host.executor(),
        )
        .await
        .change_context(RedisCommandPoolError::Client)?;
        let reader = ClientConfigReader::for_connector::<RedisDeclarations>(config);
        let connect_timeout = server.connect_timeout();
        let command_timeout = ConfiguredDeadline::timeout_or(reader, DEFAULT_REDIS_COMMAND_TIMEOUT)
            .change_context(RedisCommandPoolError::InvalidTimeout)?;
        let lifetimes = RedisPoolLifetimes::read(reader)?;
        let closures = ConnectionClosures::default();
        let refusals = CommandConnectionRefusals::default();
        let manager = RedisCommandManager {
            server,
            dns,
            command_timeout,
            refusals: refusals.clone(),
            closures: closures.clone(),
        };
        // Without the driver's idle minimum, which counts idle connections only and would open
        // another beside every connection a publisher checks out: the pool's own keeper holds the
        // minimum.
        //
        // bb8 tries again to open a connection that failed, and stops at the first failure that
        // comes after `connect_timeout_ms` has passed since its first try: the deadline the
        // checkout waiting for it also keeps. It is kept: bb8 hands a waiting checkout no open
        // failure, so without it a checkout would still wait out the whole deadline, only with one
        // open instead of several. The publish that checkout serves fails once when it ends
        // without a connection, and the emitter's `RETRY POLICY` decides the next attempt.
        let connections = bb8::Pool::builder()
            .max_size(bounds.maximum().get())
            .connection_timeout(connect_timeout.bound())
            .retry_connection(true)
            .idle_timeout(Some(lifetimes.idle))
            .max_lifetime(Some(lifetimes.maximum))
            .build_unchecked(manager);
        let commands = CommandConnections {
            connections,
            places: Arc::new(ClientPlaces::new(bounds.maximum())),
            connect_timeout,
            command_timeout,
            refusals,
        };
        let minimum = match NonZeroU32::new(bounds.minimum()) {
            None => None,
            Some(minimum) => {
                commands.open_minimum(minimum).await?;
                Some(PoolMinimum::keep(commands.clone(), minimum, closures))
            }
        };
        Ok(Self {
            shared: Arc::new(RedisCommandPoolShared {
                commands,
                _minimum: minimum,
            }),
        })
    }
}

/// How long the command pool keeps a connection, as the client's effective configuration declares
/// it: an omitted key takes the default the client schema declares for it.
///
/// `bb8` closes a connection idle for `idle`, the ones it keeps for the declared minimum included,
/// and one that has lived `maximum` when it is returned or while it is idle; it checks its idle
/// connections every 30 seconds, its own reaper interval.
#[derive(Debug, Clone, Copy)]
struct RedisPoolLifetimes {
    /// `pool_idle_timeout_ms`: how long a connection may sit idle in the pool.
    idle: Duration,
    /// `pool_max_lifetime_ms`: how old a connection may become.
    maximum: Duration,
}

impl RedisPoolLifetimes {
    fn read(reader: ClientConfigReader<'_>) -> Result<Self, Report<RedisCommandPoolError>> {
        Ok(Self {
            idle: Self::lifetime(reader, &POOL_IDLE_TIMEOUT)?,
            maximum: Self::lifetime(reader, &POOL_MAX_LIFETIME)?,
        })
    }

    /// The lifetime the declared `key` sets in `reader`, held to its declared value rule.
    fn lifetime(
        reader: ClientConfigReader<'_>,
        key: &ClientConfigKey,
    ) -> Result<Duration, Report<RedisCommandPoolError>> {
        let value = reader.defaulted(key);
        key.validate(value)
            .change_context(RedisCommandPoolError::InvalidPoolLifetime { key: key.name })?;
        let lifetime = ClientDeadline::parse(value)
            .verified("the declared value rule checked above parses the same milliseconds");
        Ok(lifetime.duration())
    }
}

impl RedisCommandPoolError {
    /// Attach what an ingestor of the same client shows of `error`, for the emitter to show: a TLS
    /// file the node cannot use with the reason, and the deepest cause of any other failure.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the cause is formatted through its context's Display contract")
    )]
    fn described(error: Report<Self>) -> Report<Self> {
        if let Some(unusable) = ClientConfigError::unusable_tls_file(&error) {
            return error.attach_printable(unusable);
        }
        let mut deepest = None;
        for frame in error.frames() {
            if let FrameKind::Context(context) = frame.kind() {
                deepest = Some(context);
            }
        }
        let Some(deepest) = deepest else {
            return error;
        };
        let description = deepest.to_string();
        error.attach_printable(description)
    }
}

impl ConnectorDeclarations for RedisCommandPool {
    const DEFINED_NAMES: ConnectorDefinedNames = RedisDeclarations::DEFINED_NAMES;
}

/// The node's shared command pool is the pooled client of a Redis `CLIENT`, which the host opens
/// once and leases to every local emitter of that client.
#[async_trait]
impl PooledClient for RedisCommandPool {
    const CONNECTOR: ConnectorKind = ConnectorKind::Redis;

    type Bounds = ClientPoolBounds;
    type OpenError = RedisCommandPoolError;

    /// The pool keeps what its connections open through: the node's resolver, its outward TLS
    /// policy and its bounded executor. A node without its resolver opens no pool.
    async fn open(
        config: &[ClientConfigEntry],
        bounds: ClientPoolBounds,
        host: &PooledClientHost,
    ) -> Result<Self, Report<Self::OpenError>> {
        let established = Self::establish(config, bounds, host).await;
        let Err(error) = established else {
            return established;
        };
        let code = match error.downcast_ref::<RedisError>() {
            Some(answer) => outcomes::server_code(answer),
            None => None,
        };
        let misconfigured = outcomes::misconfiguration(EMITTER_OUTCOMES, &error).is_some();
        let mut error = RedisCommandPoolError::described(error);
        if let Some(code) = code {
            error = error.attach(code);
        }
        if misconfigured {
            error = error.attach(EmitterOpenError::DestinationMisconfigured {
                connector: Self::CONNECTOR.keyword(),
            });
        }
        Err(error)
    }
}

/// What one Redis emitter publishes to: the channel it writes.
///
/// The pool it borrows command connections from reaches the emitter through its host handle,
/// which carries the lease its host took on the node's instance of the emitter's client.
pub struct RedisPubSubEmitterConfig {
    pub channel: RedisChannelName,
}

pub struct RedisPubSubEmitter {
    /// The lease its host took on the shared command pool this emitter's client opened on this
    /// node. The host owns the interest that keeps the pool open and the wait it records while a
    /// connection is handed over; the lease holds both for as long as the emitter publishes
    /// through them.
    pool: PooledClientLease<RedisCommandPool>,
    channel: RedisChannelName,
    published_without_subscribers: nervix_connector::ConnectorEventCounter,
}

impl RedisPubSubEmitter {
    fn prepare(config: RedisPubSubEmitterConfig, host: EmitterHost) -> EmitterStartResult<Self> {
        // An emitter whose host leased it no pool cannot open at all, so that is reported before
        // anything else.
        let connector = Self::KIND.connector().keyword();
        let pool = host
            .pool::<RedisCommandPool>()
            .change_context(EmitterOpenError::Initialize { connector })?;
        let published_without_subscribers = host
            .event_counter(nervix_models::ConnectorEvent::PublishedWithoutSubscribers)
            .change_context(EmitterOpenError::InvalidConfiguration { connector })?;
        Ok(Self {
            pool,
            channel: config.channel,
            published_without_subscribers,
        })
    }

    /// Borrow a command connection for one publish, publishing the wait until the pool hands one
    /// over. Waiting for a busy connection is outside `connect_timeout_ms`, which starts when the
    /// borrower has a place and the driver can open or check the connection.
    async fn connection(&self) -> Result<CommandBorrow<'_>, Report<EmitterWriteError>> {
        let commands = &self.pool.client().shared.commands;
        let borrowed = self.pool.checkout(commands.borrow()).await;
        // A checkout can use a healthy connection that opens or is returned while it waits. The
        // refusal ended it only when the pool has no established connection, and a connection
        // Redis refuses never becomes one.
        if let Err(bb8::RunError::TimedOut) = &borrowed
            && commands.connections.state().connections == 0
            && let Some(cause) = commands.refusals.latest()
        {
            return Err(Self::publish_error(
                (*cause).clone(),
                ConnectorOutcome::Misconfiguration,
            ));
        }
        borrowed.map_err(|error| Self::publish_pool_error(error, commands.connect_timeout))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "formats the typed external Redis driver failure; no internal runtime \
                      ownership is inferred"
        )
    )]
    fn publish_error(error: RedisError, outcome: ConnectorOutcome) -> Report<EmitterWriteError> {
        let connector = Self::KIND.connector().keyword();
        let context = if outcome == ConnectorOutcome::Misconfiguration {
            EmitterWriteError::Misconfigured { connector }
        } else {
            EmitterWriteError::Publish { connector }
        };
        let code = outcomes::server_code(&error);
        let message = error.to_string();
        let mut failure = Report::new(error)
            .change_context(context)
            .attach_printable(message);
        if let Some(code) = code {
            failure = failure.attach(code);
        }
        failure
    }

    fn publish_pool_error(
        error: bb8::RunError<Report<RedisCommandPoolError>>,
        connect_timeout: ConfiguredDeadline,
    ) -> Report<EmitterWriteError> {
        let context = EmitterWriteError::Publish {
            connector: Self::KIND.connector().keyword(),
        };
        match error {
            bb8::RunError::User(failure) => {
                RedisCommandPoolError::described(failure).change_context(context)
            }
            bb8::RunError::TimedOut => {
                // The emitter shows the message an emitter attached, so the deadline leads.
                let elapsed = connect_timeout.elapsed("checking out a Redis command connection");
                Report::new(elapsed)
                    .change_context(context)
                    .attach_printable(elapsed.to_string())
            }
        }
    }

    /// The failure of a publish Redis did not answer within the client's `timeout_ms`. The emitter
    /// shows the message an emitter attached, so the deadline leads, with the driver's report of
    /// the late answer beneath it. Redis may still have published the record.
    fn unanswered(
        error: RedisError,
        command_timeout: ConfiguredDeadline,
    ) -> Report<EmitterWriteError> {
        let elapsed = command_timeout.elapsed("Redis's answer to the PUBLISH");
        Report::new(error)
            .change_context(elapsed)
            .change_context(EmitterWriteError::Publish {
                connector: Self::KIND.connector().keyword(),
            })
            .attach_printable(elapsed.to_string())
    }
}

impl RedisPubSubEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Redis(nervix_models::RedisEmitterEntity::PubSub);
}

#[async_trait]
impl EmitterLifecycle for RedisPubSubEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    /// Each `PUBLISH` is answered before the publish returns, so the client holds nothing.
    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait]
impl RecordEmitter for RedisPubSubEmitter {
    async fn publish(&mut self, records: Vec<EmitterRecord>) -> PerRecordOutcome<EmitterRecordId> {
        let mut outcome = PerRecordOutcome::with_capacity(records.len());
        for record in records {
            nervix_primitives::task::consume_budget().await;
            // Borrowed per publish and returned with the guard: an emitter between publishes, or
            // waiting out a flush interval, holds no connection at all.
            let mut connection = match self.connection().await {
                Ok(connection) => connection,
                Err(error) => {
                    outcome.fail(error);
                    break;
                }
            };
            let published: redis::RedisResult<i64> = connection
                .connection
                .publish(self.channel.as_str(), record.payload.as_slice())
                .await;
            match published {
                Ok(receivers) => {
                    if receivers == 0 {
                        self.published_without_subscribers.increment();
                    }
                    outcome.deliver(record.id);
                }
                Err(error) => {
                    let classification = outcomes::classify(EMITTER_OUTCOMES, &error);
                    match classification {
                        ConnectorOutcome::RecordRejection => {
                            outcome.reject(record.over_destination_limit(
                                format!("{error:#}"),
                                outcomes::server_code(&error),
                            ));
                        }
                        ConnectorOutcome::Transient | ConnectorOutcome::Misconfiguration => {
                            let failure = if error.is_timeout() {
                                let commands = &self.pool.client().shared.commands;
                                Self::unanswered(error, commands.command_timeout)
                            } else {
                                Self::publish_error(error, classification)
                            };
                            outcome.fail(failure);
                            break;
                        }
                    }
                }
            }
        }
        outcome
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{io, net::Ipv4Addr, time::Duration};

    use meticulous::OptionExt as _;
    use nervix_connector::{DeadlineElapsed, OutwardTlsPolicy, TlsClientConfigError};
    use nervix_dns::{DnsLookupError, DnsLookupFailure, DnsSettingValues};
    use nervix_execution::Executor;
    use nervix_models::{ClientConfigSchemaError, EmitterEntityCapabilities, ExternalErrorCode};
    use nervix_primitives::net::TcpListener;
    use nervix_test_environment::{
        counting_redis::{ConnectionCounts, CountingRedis, NO_LOGIN},
        dns_authority::DnsAnswer,
    };
    use redis::{ErrorKind as RedisErrorKind, ServerErrorKind};

    use super::*;
    use crate::{
        connection::{RedisAttemptError, RedisClientError},
        pubsub::test_fixture::Fixture,
    };

    /// The deadline a client that leaves `connect_timeout_ms` out connects within.
    fn default_connect_timeout() -> ConfiguredDeadline {
        ConfiguredDeadline::connect(ClientConfigReader::for_connector::<RedisDeclarations>(&[]))
            .expect("a client without the key takes the default")
    }

    #[test]
    fn only_definitive_redis_command_rejections_are_record_failures() {
        let rejected = redis::RedisError::from((
            RedisErrorKind::Server(ServerErrorKind::ResponseError),
            "record rejected",
            "Protocol error: invalid bulk length".to_string(),
        ));
        let ambiguous = redis::RedisError::from((
            RedisErrorKind::Server(ServerErrorKind::ResponseError),
            "record rejected",
            "OOM command not allowed when used memory is greater than maxmemory".to_string(),
        ));
        let disconnected = redis::RedisError::from((RedisErrorKind::Io, "connection interrupted"));

        assert_eq!(
            outcomes::classify(EMITTER_OUTCOMES, &rejected),
            ConnectorOutcome::RecordRejection
        );
        assert_eq!(
            outcomes::classify(EMITTER_OUTCOMES, &ambiguous),
            ConnectorOutcome::Transient
        );
        assert_eq!(
            outcomes::classify(EMITTER_OUTCOMES, &disconnected),
            ConnectorOutcome::Transient
        );

        // The server's error prefix is the code; a failure no server answered has none.
        let denied = redis::RedisError::from((
            RedisErrorKind::Server(ServerErrorKind::NoPerm),
            "publish denied",
            "this user has no permissions to access one of the channels".to_string(),
        ));
        assert_eq!(
            outcomes::server_code(&rejected),
            ExternalErrorCode::new("ERR")
        );
        assert_eq!(
            outcomes::server_code(&denied),
            ExternalErrorCode::new("NOPERM")
        );
        assert_eq!(outcomes::server_code(&disconnected), None);
    }

    #[test]
    fn the_last_refusal_is_kept_until_redis_answers_otherwise() {
        let refusals = CommandConnectionRefusals::default();
        let refused = Report::new(RedisError::from((
            RedisErrorKind::Server(ServerErrorKind::NoPerm),
            "setup refused",
        )))
        .change_context(RedisCommandPoolError::CommandSetup);
        refusals.record(&refused);
        // Nothing has changed, so every checkout that ends meanwhile meets the same refusal.
        for _ in 0..2 {
            let kept = refusals.latest().expect("the refusal is kept");
            assert_eq!(kept.kind(), RedisErrorKind::Server(ServerErrorKind::NoPerm));
        }

        let disconnected = RedisError::from((RedisErrorKind::Io, "connection interrupted"));
        refusals
            .record(&Report::new(disconnected).change_context(RedisCommandPoolError::CommandSetup));
        assert!(
            refusals.latest().is_none(),
            "an outage replaces the refusal"
        );

        refusals.record(&refused);
        refusals.clear();
        assert!(
            refusals.latest().is_none(),
            "an opened connection clears it"
        );
    }

    /// A manager of command connections to the server at `addr`, which closes nothing it counts.
    async fn manager(fixture: &Fixture, entries: &[(&str, &str)]) -> RedisCommandManager {
        let entries = config(entries);
        let server = RedisServer::open(
            &entries,
            HostTrustReading::EachConnection,
            &OutwardTlsPolicy::default(),
            &Executor::default(),
        )
        .await
        .assured("the fixture's client is valid");
        let command_timeout = ConfiguredDeadline::timeout_or(
            ClientConfigReader::for_connector::<RedisDeclarations>(&entries),
            DEFAULT_REDIS_COMMAND_TIMEOUT,
        )
        .assured("the fixture's client is valid");
        RedisCommandManager {
            server,
            dns: fixture.dns.clone(),
            command_timeout,
            refusals: CommandConnectionRefusals::default(),
            closures: ConnectionClosures::default(),
        }
    }

    /// Why one command connection of `manager` could not be opened.
    async fn refusal(manager: &RedisCommandManager) -> Report<RedisCommandPoolError> {
        match bb8::ManageConnection::connect(manager).await {
            Ok(_) => panic!("the fixture opens no command connection"),
            Err(error) => error,
        }
    }

    fn config(entries: &[(&str, &str)]) -> Vec<ClientConfigEntry> {
        entries
            .iter()
            .map(|(key, value)| ClientConfigEntry {
                key: (*key).to_string(),
                value: (*value).to_string(),
            })
            .collect()
    }

    #[nervix_primitives::test]
    async fn a_command_connection_failure_keeps_the_typed_dns_cause() {
        let fixture = Fixture::start().await;
        let name = "missing.nervix.test";
        fixture.authority.set(
            name,
            DnsAnswer::NameNotFound {
                negative_ttl: Duration::from_secs(1),
            },
        );
        let manager = manager(&fixture, &[("addr", "redis://missing.nervix.test:6379")]).await;
        let error = refusal(&manager).await;
        assert!(matches!(
            error.current_context(),
            RedisCommandPoolError::Connection
        ));
        assert!(matches!(
            error.downcast_ref::<RedisClientError>(),
            Some(RedisClientError::Resolve {
                host,
                failure: DnsLookupFailure::NameNotFound
            }) if host == name
        ));
        let emitter_error = RedisPubSubEmitter::publish_pool_error(
            bb8::RunError::User(error),
            default_connect_timeout(),
        );
        assert_eq!(
            *emitter_error.current_context(),
            EmitterWriteError::Publish {
                connector: ConnectorKind::Redis.keyword()
            }
        );
        assert!(matches!(
            emitter_error.downcast_ref::<DnsLookupError>(),
            Some(lookup) if lookup.name() == name
                && lookup.failure() == DnsLookupFailure::NameNotFound
        ));
        assert_eq!(
            shown(&emitter_error),
            "resolving 'missing.nervix.test' failed: the name does not exist"
        );
    }

    /// What an emitter shows of `error`: the first message attached to it.
    fn shown<C: error_stack::Context>(error: &Report<C>) -> &str {
        let attached = error
            .frames()
            .find_map(|frame| frame.downcast_ref::<String>());
        let Some(attached) = attached else {
            panic!("a pooled failure attaches the message its emitter shows: {error:?}");
        };
        attached
    }

    #[nervix_primitives::test]
    async fn command_connections_classify_empty_and_silent_answers() {
        let fixture = Fixture::start().await;
        for (name, answer, expected) in [
            (
                "empty.nervix.test",
                DnsAnswer::NoAddresses {
                    negative_ttl: Duration::from_secs(1),
                },
                DnsLookupFailure::NoAddresses,
            ),
            (
                "silent.nervix.test",
                DnsAnswer::Silent,
                DnsLookupFailure::Timeout,
            ),
        ] {
            fixture.authority.set(name, answer);
            let addr = format!("redis://{name}:6379");
            let manager = manager(&fixture, &[("addr", &addr)]).await;
            let error = refusal(&manager).await;
            assert_eq!(
                error
                    .downcast_ref::<DnsLookupError>()
                    .map(DnsLookupError::failure),
                Some(expected),
                "{name}: {error:?}"
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_lookup_ends_at_the_nodes_bound_and_at_connect_timeout_whichever_is_shorter() {
        let name = "silent.nervix.test";
        // The resolver waits a second for an answer, and neither bound here is longer than a tenth
        // of that.
        let short = Duration::from_millis(100);
        for (hook_budget, connect_timeout_ms) in [(Some(short), "30000"), (None, "100")] {
            let fixture = Fixture::start_with(DnsSettingValues {
                hook_lookup_budget: hook_budget,
                ..DnsSettingValues::default()
            })
            .await;
            fixture.authority.set(name, DnsAnswer::Silent);
            let manager = manager(
                &fixture,
                &[
                    ("addr", "redis://silent.nervix.test:6379"),
                    ("connect_timeout_ms", connect_timeout_ms),
                ],
            )
            .await;
            let started = Instant::now();
            let error = refusal(&manager).await;
            let elapsed = started.elapsed();
            assert!(
                matches!(
                    error.downcast_ref::<RedisClientError>(),
                    Some(RedisClientError::Resolve {
                        failure: DnsLookupFailure::Timeout,
                        ..
                    })
                ),
                "{error:?}"
            );
            assert!(
                elapsed < Duration::from_secs(1),
                "the lookup waited {elapsed:?} for an answer past its bound of {short:?}"
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_command_connection_ends_at_connect_timeout_and_names_the_step_it_waited_in() {
        let fixture = Fixture::start().await;
        // Accepts the connection and never answers Redis's setup of it.
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("a loopback port is available to tests");
        let address = listener
            .local_addr()
            .assured("a bound listener has an address");
        let addr = format!("redis://{address}");
        let manager = manager(&fixture, &[("addr", &addr), ("connect_timeout_ms", "200")]).await;
        let error = refusal(&manager).await;
        assert!(
            matches!(error.current_context(), RedisCommandPoolError::CommandSetup),
            "{error:?}"
        );
        assert!(
            matches!(
                error.downcast_ref::<RedisClientError>(),
                Some(RedisClientError::NotEstablished)
            ),
            "{error:?}"
        );
        let elapsed = error
            .downcast_ref::<DeadlineElapsed>()
            .assured("the elapsed deadline stays beneath the connection failure");
        assert_eq!(elapsed.key, &ClientConfigKey::CONNECT_TIMEOUT);
        assert_eq!(elapsed.bound, Duration::from_millis(200));
        assert_eq!(
            shown(&RedisCommandPoolError::described(error)),
            "Redis's setup of the command connection did not finish within connect_timeout_ms \
             200ms"
        );
        drop(listener);
    }

    #[nervix_primitives::test]
    async fn a_connection_whose_check_is_not_answered_as_it_must_fails_it_with_the_typed_cause() {
        let fixture = Fixture::start().await;
        for (answer, expected) in [
            (
                b"+LATER\r\n".as_slice(),
                RedisErrorKind::UnexpectedReturnType,
            ),
            (
                b"-LOADING Redis is loading the dataset in memory\r\n".as_slice(),
                RedisErrorKind::Server(ServerErrorKind::BusyLoading),
            ),
        ] {
            let redis = CountingRedis::start_with_ping_response(answer).await;
            let manager = manager(&fixture, &[("addr", &redis.url())]).await;
            let error = refusal(&manager).await;
            assert!(matches!(
                error.current_context(),
                RedisCommandPoolError::CommandCheck
            ));
            let kind = error.downcast_ref().map(redis::RedisError::kind);
            assert_eq!(kind, Some(expected), "{error:?}");
        }
    }

    #[nervix_primitives::test]
    async fn a_refused_setup_keeps_the_drivers_typed_cause() {
        let fixture = Fixture::start().await;
        // The stand-in answers the authentication a password asks for with an error.
        let redis = CountingRedis::start().await;
        let addr = redis.url().replace("redis://", "redis://:secret@");
        let manager = manager(&fixture, &[("addr", &addr)]).await;
        let error = refusal(&manager).await;
        assert!(
            matches!(error.current_context(), RedisCommandPoolError::CommandSetup),
            "{error:?}"
        );
        assert!(
            error.downcast_ref::<redis::RedisError>().is_some(),
            "{error:?}"
        );
    }

    #[test]
    fn a_checkout_that_outlasts_connect_timeout_names_the_key_and_its_bound() {
        let entries = [ClientConfigEntry {
            key: "connect_timeout_ms".to_string(),
            value: "1000".to_string(),
        }];
        let connect_timeout = ConfiguredDeadline::connect(ClientConfigReader::for_connector::<
            RedisDeclarations,
        >(&entries))
        .expect("one second is a valid deadline");
        let error =
            RedisPubSubEmitter::publish_pool_error(bb8::RunError::TimedOut, connect_timeout);
        assert_eq!(
            *error.current_context(),
            EmitterWriteError::Publish {
                connector: ConnectorKind::Redis.keyword()
            }
        );
        let elapsed = error
            .frames()
            .find_map(|frame| frame.downcast_ref::<DeadlineElapsed>())
            .expect("the elapsed deadline stays beneath the publish failure");
        assert_eq!(elapsed.key, &ClientConfigKey::CONNECT_TIMEOUT);
        assert_eq!(elapsed.bound, Duration::from_secs(1));
        assert!(format!("{error:#}").contains("within connect_timeout_ms 1s"));
        let leading = error
            .frames()
            .find_map(|frame| frame.downcast_ref::<String>());
        assert_eq!(
            leading.map(String::as_str),
            Some(
                "checking out a Redis command connection did not finish within connect_timeout_ms \
                 1s"
            )
        );
    }

    #[nervix_primitives::test]
    async fn an_invalid_connect_timeout_refuses_to_open_the_pool() {
        let fixture = Fixture::start().await;
        for value in ["0", "soon", "-5"] {
            let config = [
                ClientConfigEntry {
                    key: "addr".to_string(),
                    value: "redis://127.0.0.1:1".to_string(),
                },
                ClientConfigEntry {
                    key: "connect_timeout_ms".to_string(),
                    value: value.to_string(),
                },
            ];
            let error =
                RedisCommandPool::open(&config, bounds(0, 1), &fixture.pooled_client_host())
                    .await
                    .expect_err("an invalid deadline cannot open a pool");
            assert!(
                matches!(
                    error.downcast_ref::<RedisClientError>(),
                    Some(RedisClientError::InvalidConnectTimeout)
                ),
                "{value}: {error:?}"
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_pool_keeps_the_shared_missing_address_error() {
        let fixture = Fixture::start().await;
        let error = RedisCommandPool::open(&[], bounds(0, 1), &fixture.pooled_client_host())
            .await
            .expect_err("a client must name its Redis address");
        assert!(matches!(
            error.current_context(),
            RedisCommandPoolError::Client
        ));
        assert!(matches!(
            error.downcast_ref::<RedisClientError>(),
            Some(RedisClientError::MissingConfig { key: "addr" })
        ));
        assert_eq!(
            shown(&error),
            format!("missing {} client config key 'addr'", ConnectorKind::Redis)
        );
    }

    /// The pool a client opens with `entries` beside an address nothing listens on. Its minimum is
    /// zero, so it opens without a connection.
    async fn open_unconnected_pool(
        fixture: &Fixture,
        entries: &[(&str, &str)],
    ) -> Result<RedisCommandPool, Report<RedisCommandPoolError>> {
        let mut config = vec![ClientConfigEntry {
            key: "addr".to_string(),
            value: "redis://127.0.0.1:1".to_string(),
        }];
        for (key, value) in entries {
            config.push(ClientConfigEntry {
                key: (*key).to_string(),
                value: (*value).to_string(),
            });
        }
        RedisCommandPool::open(&config, bounds(0, 1), &fixture.pooled_client_host()).await
    }

    #[nervix_primitives::test]
    async fn a_pool_without_lifetime_keys_takes_the_declared_defaults() {
        let fixture = Fixture::start().await;
        let pool = open_unconnected_pool(&fixture, &[])
            .await
            .expect("a pool with no minimum opens without a connection");
        let config = pool.shared.commands.connections.config();
        assert_eq!(config.idle_timeout, Some(Duration::from_secs(10 * 60)));
        assert_eq!(config.max_lifetime, Some(Duration::from_secs(30 * 60)));
        assert_eq!(config.connection_timeout, default_connect_timeout().bound());
        // An open that fails is tried again within the checkout's deadline.
        assert!(config.retry_connection);
        // The driver's idle minimum would open a connection beside every checkout.
        assert_eq!(config.min_idle, None);
        // A minimum of zero has nothing to keep.
        assert!(pool.shared._minimum.is_none());
    }

    #[nervix_primitives::test]
    async fn a_checkout_tries_again_to_open_a_connection_only_within_connect_timeout_ms() {
        use nervix_primitives::sync::atomic::{AtomicUsize, Ordering};

        let fixture = Fixture::start().await;
        // A peer that closes every connection before Redis's setup is answered, so each open fails.
        let listener = nervix_primitives::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("a loopback listener binds");
        let address = listener
            .local_addr()
            .assured("a bound listener has an address");
        let opens = nervix_primitives::sync::Arc::new(AtomicUsize::new(0));
        let counted = opens.clone();
        let _peer = nervix_primitives::task::AbortOnDropHandle::new(
            nervix_primitives::task::spawn(async move {
                loop {
                    nervix_primitives::task::consume_budget().await;
                    let Ok((connection, _)) = listener.accept().await else {
                        return;
                    };
                    counted.fetch_add(1, Ordering::AcqRel);
                    drop(connection);
                }
            }),
        );
        let config = [
            ClientConfigEntry {
                key: "addr".to_string(),
                value: format!("redis://{address}"),
            },
            ClientConfigEntry {
                key: "connect_timeout_ms".to_string(),
                value: "1000".to_string(),
            },
        ];
        let pool = RedisCommandPool::open(&config, bounds(0, 1), &fixture.pooled_client_host())
            .await
            .assured("a pool with no minimum opens without a connection");

        let checkout = pool.shared.commands.connections.get().await;
        let opened = opens.load(Ordering::Acquire);

        assert!(
            matches!(checkout, Err(bb8::RunError::TimedOut)),
            "a checkout that finds no connection ends at connect_timeout_ms"
        );
        assert!(
            opened >= 2,
            "the pool tries opening again within the checkout's deadline: {opened} opens"
        );
    }

    /// Far above what the pool's paced opens reach in the checks below, and far below what opening
    /// without a pause reaches.
    const FEW_CONNECTIONS: usize = 10;

    #[nervix_primitives::test]
    async fn a_checkout_whose_ping_redis_refuses_opens_few_connections_and_keeps_the_refusal() {
        let fixture = Fixture::start().await;
        let redis = CountingRedis::start_with_ping_response(NO_LOGIN).await;
        let pool = open_counted_pool(
            &fixture,
            &redis,
            bounds(0, 2),
            &[("connect_timeout_ms", "1000")],
        )
        .await;
        let commands = &pool.shared.commands;
        // Every checkout ends the same way, the ones that begin between two opens included.
        for _ in 0..3 {
            let checkout = commands.connections.get().await;
            assert!(matches!(checkout, Err(bb8::RunError::TimedOut)));
            assert_eq!(commands.connections.state().connections, 0);
            let refusal = commands.refusals.latest().expect("Redis refused the PING");
            assert_eq!(refusal.code(), Some("NOAUTH"));
        }
        let counts = redis.counts();
        assert!(counts.accepted <= FEW_CONNECTIONS, "{counts:?}");
    }

    #[nervix_primitives::test]
    async fn restoring_the_minimum_opens_few_connections_while_redis_refuses_the_ping() {
        let fixture = Fixture::start().await;
        let redis = CountingRedis::start_with_ping_response(NO_LOGIN).await;
        let pool = open_counted_pool(
            &fixture,
            &redis,
            bounds(0, 2),
            &[("connect_timeout_ms", "1000")],
        )
        .await;
        let restoration = Restoration {
            minimum: std::num::NonZeroU32::MIN,
            checkouts: std::num::NonZeroU32::MIN,
        };
        for _ in 0..2 {
            let restored = pool.shared.commands.restore(restoration).await;
            assert!(restored.is_err(), "Redis refuses every connection");
        }
        let counts = redis.counts();
        assert!(counts.accepted <= FEW_CONNECTIONS, "{counts:?}");
    }

    #[nervix_primitives::test]
    async fn a_pool_whose_minimum_redis_refuses_fails_to_open_with_the_code_redis_gave() {
        let fixture = Fixture::start().await;
        let redis = CountingRedis::start_with_ping_response(NO_LOGIN).await;
        let refused = RedisCommandPool::open(
            &counted_client(&redis),
            bounds(1, 2),
            &fixture.pooled_client_host(),
        )
        .await;
        let error = refused.expect_err("Redis refuses the pool's minimum");
        let code = error
            .frames()
            .find_map(|frame| frame.downcast_ref::<ExternalErrorCode>())
            .cloned();
        assert_eq!(code, ExternalErrorCode::new("NOAUTH"));
        let outcome = error
            .frames()
            .find_map(|frame| frame.downcast_ref::<EmitterOpenError>())
            .map(EmitterOpenError::outcome);
        assert_eq!(outcome, Some(ConnectorOutcome::Misconfiguration));
        assert_eq!(redis.counts().accepted, 1);
    }

    #[nervix_primitives::test]
    async fn a_pool_takes_the_lifetimes_its_client_declares() {
        let fixture = Fixture::start().await;
        let pool = open_unconnected_pool(
            &fixture,
            &[
                ("pool_idle_timeout_ms", "45000"),
                ("pool_max_lifetime_ms", "5000"),
            ],
        )
        .await
        .expect("a pool with no minimum opens without a connection");
        let config = pool.shared.commands.connections.config();
        assert_eq!(config.idle_timeout, Some(Duration::from_secs(45)));
        assert_eq!(config.max_lifetime, Some(Duration::from_secs(5)));
    }

    #[nervix_primitives::test]
    async fn an_invalid_pool_lifetime_refuses_to_open_the_pool() {
        let fixture = Fixture::start().await;
        for key in ["pool_idle_timeout_ms", "pool_max_lifetime_ms"] {
            for value in ["0", "soon", "-5"] {
                let error = open_unconnected_pool(&fixture, &[(key, value)])
                    .await
                    .expect_err("an invalid lifetime cannot open a pool");
                assert!(
                    matches!(
                        error.current_context(),
                        RedisCommandPoolError::InvalidPoolLifetime { key: refused } if *refused == key
                    ),
                    "{key} = {value}: {error:?}"
                );
                let cause = error
                    .frames()
                    .find_map(|frame| frame.downcast_ref::<ClientConfigSchemaError>());
                assert!(
                    matches!(
                        cause,
                        Some(ClientConfigSchemaError::InvalidValue { key: refused, .. })
                            if refused == key
                    ),
                    "{key} = {value}: {error:?}"
                );
            }
        }
    }

    #[nervix_primitives::test]
    async fn an_invalid_timeout_refuses_to_open_the_pool() {
        let fixture = Fixture::start().await;
        for value in ["0", "soon", "-5"] {
            let error = open_unconnected_pool(&fixture, &[("timeout_ms", value)])
                .await
                .expect_err("an invalid answer deadline cannot open a pool");
            assert!(
                matches!(
                    error.current_context(),
                    RedisCommandPoolError::InvalidTimeout
                ),
                "timeout_ms = {value}: {error:?}"
            );
            let cause = error
                .frames()
                .find_map(|frame| frame.downcast_ref::<nervix_connector::ClientConfigError>());
            assert!(
                matches!(
                    cause,
                    Some(nervix_connector::ClientConfigError::InvalidDeadline {
                        key: "timeout_ms"
                    })
                ),
                "timeout_ms = {value}: {error:?}"
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_pool_reads_its_answer_deadline_from_timeout_ms() {
        let fixture = Fixture::start().await;
        let pool = open_unconnected_pool(&fixture, &[("timeout_ms", "60000")])
            .await
            .expect("a pool with no minimum opens without a connection");
        let answers = pool.shared.commands.command_timeout;
        assert_eq!(answers.key(), &ClientConfigKey::TIMEOUT);
        assert_eq!(answers.bound(), Duration::from_secs(60));
        let pool = open_unconnected_pool(&fixture, &[])
            .await
            .expect("a pool with no minimum opens without a connection");
        assert_eq!(
            pool.shared.commands.command_timeout.bound(),
            nervix_models::DEFAULT_REDIS_COMMAND_TIMEOUT
        );
    }

    /// How long a check waits for a connection that must never arrive. Lengthening it only
    /// strengthens the check.
    const NO_FURTHER_CONNECTION: Duration = Duration::from_millis(500);

    /// How long a check waits for the stand-in's counts. Generous, because the wait ends as soon as
    /// they reach what the check expects.
    const COUNTS_REACHED: Duration = Duration::from_secs(30);

    /// The configuration of a client whose only key is the stand-in's address.
    fn counted_client(redis: &CountingRedis) -> [ClientConfigEntry; 1] {
        [ClientConfigEntry {
            key: "addr".to_string(),
            value: redis.url(),
        }]
    }

    #[nervix_primitives::test]
    async fn a_publisher_checking_connections_out_opens_none_beyond_the_minimum() {
        let fixture = Fixture::start().await;
        let redis = CountingRedis::start().await;
        let pool = RedisCommandPool::open(
            &counted_client(&redis),
            bounds(1, 4),
            &fixture.pooled_client_host(),
        )
        .await
        .expect("the stand-in accepts the pool's minimum");
        assert_eq!(redis.counts().accepted, 1);
        for _ in 0..5 {
            let mut connection = pool
                .shared
                .commands
                .connections
                .get()
                .await
                .expect("the pool hands its idle connection over");
            let _subscribers: i64 = connection
                .publish("events", b"payload".as_slice())
                .await
                .expect("the stand-in answers the publish");
        }
        let further = nervix_primitives::time::timeout(
            NO_FURTHER_CONNECTION,
            redis.reach(
                COUNTS_REACHED,
                "a connection beyond the minimum",
                |counts| counts.accepted > 1,
            ),
        )
        .await;
        assert!(
            further.is_err(),
            "one publisher at a time made the pool open a connection beyond its minimum: {:?}",
            redis.counts()
        );
        assert_eq!(pool.shared.commands.connections.state().connections, 1);
    }

    /// Open a pool of `bounds` against the stand-in, with `entries` beside its address.
    async fn open_counted_pool(
        fixture: &Fixture,
        redis: &CountingRedis,
        bounds: ClientPoolBounds,
        entries: &[(&str, &str)],
    ) -> RedisCommandPool {
        let mut config = counted_client(redis).to_vec();
        for (key, value) in entries {
            config.push(ClientConfigEntry {
                key: (*key).to_string(),
                value: (*value).to_string(),
            });
        }
        RedisCommandPool::open(&config, bounds, &fixture.pooled_client_host())
            .await
            .expect("the stand-in accepts the pool's minimum")
    }

    fn bounds(minimum: u32, maximum: u32) -> ClientPoolBounds {
        let maximum = std::num::NonZeroU32::new(maximum).expect("the test maximum is positive");
        ClientPoolBounds::new(minimum, maximum).expect("the test minimum fits its maximum")
    }

    #[nervix_primitives::test]
    async fn opening_a_pool_establishes_its_minimum() {
        let fixture = Fixture::start().await;
        let redis = CountingRedis::start().await;
        let pool = open_counted_pool(&fixture, &redis, bounds(3, 4), &[]).await;
        assert!(pool.shared._minimum.is_some());
        let state = pool.shared.commands.connections.state();
        assert_eq!((state.connections, state.idle_connections), (3, 3));
        assert_eq!(
            redis
                .reach(COUNTS_REACHED, "three open connections", |counts| counts
                    .open
                    == 3)
                .await,
            ConnectionCounts {
                accepted: 3,
                open: 3
            }
        );
    }

    #[nervix_primitives::test]
    async fn a_closed_connection_is_replaced_counting_the_ones_checked_out() {
        let lifetime = Duration::from_millis(250);
        let fixture = Fixture::start().await;
        let redis = CountingRedis::start().await;
        let lifetime_ms = lifetime.as_millis().to_string();
        let pool = open_counted_pool(
            &fixture,
            &redis,
            bounds(2, 4),
            &[("pool_max_lifetime_ms", lifetime_ms.as_str())],
        )
        .await;
        let opened_at = Instant::now();
        let connections = &pool.shared.commands.connections;
        let held = connections
            .get()
            .await
            .expect("the pool hands its first idle connection over");
        let returned = connections
            .get()
            .await
            .expect("the pool hands its second idle connection over");
        // Both were opened before the pool was, so this is when both have outlived the lifetime.
        nervix_primitives::time::sleep_until(opened_at + lifetime).await;
        // Returned past its lifetime, this one is closed while the other stays checked out.
        drop(returned);
        let counts = redis
            .reach(
                COUNTS_REACHED,
                "one replacement beside the checked-out connection",
                |counts| counts.accepted == 3 && counts.open == 2,
            )
            .await;
        assert_eq!(
            counts,
            ConnectionCounts {
                accepted: 3,
                open: 2
            }
        );
        let further = nervix_primitives::time::timeout(
            NO_FURTHER_CONNECTION,
            redis.reach(COUNTS_REACHED, "a second replacement", |counts| {
                counts.accepted > 3
            }),
        )
        .await;
        assert!(
            further.is_err(),
            "the pool replaced its closed connection beside the checked-out one with more than \
             one: {:?}",
            redis.counts()
        );
        let state = connections.state();
        assert_eq!((state.connections, state.idle_connections), (2, 1));
        drop(held);
    }

    #[nervix_primitives::test]
    async fn a_minimum_that_cannot_be_opened_fails_the_open_with_the_connection_cause() {
        let fixture = Fixture::start().await;
        let name = "missing.nervix.test";
        fixture.authority.set(
            name,
            DnsAnswer::NameNotFound {
                negative_ttl: Duration::from_secs(1),
            },
        );
        let missing = [ClientConfigEntry {
            key: "addr".to_string(),
            value: format!("redis://{name}:6379"),
        }];
        let host = fixture.pooled_client_host();
        let error = RedisCommandPool::open(&missing, bounds(1, 4), &host)
            .await
            .expect_err("a missing name cannot open the pool's minimum");
        assert!(
            matches!(
                error.downcast_ref::<RedisClientError>(),
                Some(RedisClientError::Resolve {
                    host,
                    failure: DnsLookupFailure::NameNotFound
                }) if host == name
            ),
            "{error:?}"
        );
        let refused = [ClientConfigEntry {
            key: "addr".to_string(),
            value: "redis://127.0.0.1:1".to_string(),
        }];
        let error = RedisCommandPool::open(&refused, bounds(1, 4), &host)
            .await
            .expect_err("a refused address cannot open the pool's minimum");
        assert!(
            matches!(
                error.downcast_ref::<RedisClientError>(),
                Some(RedisClientError::Connect)
            ),
            "{error:?}"
        );
        assert!(
            matches!(
                error.downcast_ref(),
                Some(RedisAttemptError::Address { failure, .. })
                    if failure.kind() == io::ErrorKind::ConnectionRefused
            ),
            "{error:?}"
        );
        let prefix = format!(
            "failed to connect to {} at 127.0.0.1:1: ",
            ConnectorKind::Redis
        );
        assert!(shown(&error).starts_with(&prefix), "{error:?}");
    }

    /// The pooled client shows its emitters what an ingestor of the same client shows: the file and
    /// why the node could not read it.
    #[nervix_primitives::test]
    async fn a_tls_file_that_cannot_be_read_fails_the_open_and_names_the_file_and_the_reason() {
        let fixture = Fixture::start().await;
        let directory = tempfile::tempdir().assured("a temporary directory can be created");
        let missing = directory.path().join("missing.pem");
        let config = config(&[
            ("addr", "rediss://redis.nervix.test:6380"),
            ("tls_ca_file", &missing.to_string_lossy()),
        ]);
        // No connection is opened for a minimum of zero: the file fails the open by itself.
        let error = RedisCommandPool::open(&config, bounds(0, 1), &fixture.pooled_client_host())
            .await
            .expect_err("the client's authority file is missing");
        assert!(matches!(
            error.downcast_ref::<RedisClientError>(),
            Some(RedisClientError::Tls)
        ));
        assert!(matches!(
            error.downcast_ref::<TlsClientConfigError>(),
            Some(TlsClientConfigError::ReadCaCertificate { path }) if *path == missing
        ));
        assert_eq!(
            shown(&error),
            format!(
                "failed to read TLS CA certificate '{}': No such file or directory (os error 2)",
                missing.display()
            ),
            "{error:?}"
        );
    }

    /// The pool of a client that names no CA file, on a node whose bounded executor is `executor`.
    ///
    /// Nothing listens at the client's address, so a connection that is done reading what it trusts
    /// is refused by the address it dials.
    async fn pool_that_trusts_its_host(
        fixture: &Fixture,
        executor: &Executor,
        connect_timeout_ms: &str,
    ) -> RedisCommandPool {
        let config = config(&[
            ("addr", "rediss://127.0.0.1:1"),
            ("connect_timeout_ms", connect_timeout_ms),
        ]);
        let host = fixture.pooled_client_host_on(executor.clone());
        RedisCommandPool::open(&config, bounds(0, 1), &host)
            .await
            .assured("a client without TLS files trusts its host")
    }

    /// Why one further connection of `pool` could not be opened.
    async fn connection_refusal(pool: &RedisCommandPool) -> Report<RedisCommandPoolError> {
        let opened = pool
            .shared
            .commands
            .connections
            .dedicated_connection()
            .await;
        match opened {
            Ok(_) => panic!("nothing listens at the fixture's address"),
            Err(error) => error,
        }
    }

    #[nervix_primitives::test]
    async fn each_command_connection_that_trusts_its_host_reads_the_store() {
        let fixture = Fixture::start().await;
        let executor = Executor::default();
        let pool = pool_that_trusts_its_host(&fixture, &executor, "30000").await;
        let opened_with = executor.ordinary_blocking().submitted;
        for connection in 1..=2 {
            let refused = connection_refusal(&pool).await;
            assert!(
                matches!(
                    refused.downcast_ref::<RedisClientError>(),
                    Some(RedisClientError::Connect)
                ),
                "{refused:?}"
            );
            let read = executor.ordinary_blocking().submitted;
            assert_eq!(read, opened_with + connection);
        }
    }

    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn a_command_connection_waits_for_a_blocking_thread_within_connect_timeout() {
        use crate::pubsub::test_fixture::HeldBlockingThread;

        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .assured("the fixture runtime opens");
        runtime.block_on(async {
            let fixture = Fixture::start().await;
            let executor = Executor::default();
            let pool = pool_that_trusts_its_host(&fixture, &executor, "300").await;
            let _held = HeldBlockingThread::take(&executor).await;
            let waited = timeout(Duration::from_secs(10), connection_refusal(&pool))
                .await
                .assured("connect_timeout_ms bounds the wait for a worker");
            assert!(
                matches!(
                    waited.downcast_ref::<RedisClientError>(),
                    Some(RedisClientError::NotEstablished)
                ),
                "{waited:?}"
            );
            let elapsed = waited
                .downcast_ref::<DeadlineElapsed>()
                .assured("the elapsed deadline stays beneath the connection failure");
            assert_eq!(elapsed.key, &ClientConfigKey::CONNECT_TIMEOUT);
            assert_eq!(elapsed.bound, Duration::from_millis(300));
            assert_eq!(elapsed.operation, "preparing TLS for the Redis server");
        });
    }

    #[nervix_primitives::test]
    async fn a_pool_on_a_node_without_its_resolver_fails_to_open_and_names_the_resolver() {
        let config = [ClientConfigEntry {
            key: "addr".to_string(),
            value: "redis://127.0.0.1:1".to_string(),
        }];
        let host = PooledClientHost::new(None, Executor::default(), OutwardTlsPolicy::default());

        let error = RedisCommandPool::open(&config, bounds(0, 1), &host)
            .await
            .expect_err("a pool whose connections dial by name needs its node's resolver");

        assert!(
            matches!(
                error.current_context(),
                RedisCommandPoolError::MissingNodeResolver
            ),
            "{error:?}"
        );
        assert_eq!(
            error.downcast_ref::<nervix_connector::HostServiceError>(),
            Some(&nervix_connector::HostServiceError::DnsNotInstalled)
        );
    }

    #[nervix_primitives::test]
    async fn a_pool_its_host_opens_dials_through_the_resolver_of_its_node() {
        let fixture = Fixture::start().await;
        let name = "missing.nervix.test";
        fixture.authority.set(
            name,
            DnsAnswer::NameNotFound {
                negative_ttl: Duration::from_secs(1),
            },
        );
        let config = [ClientConfigEntry {
            key: "addr".to_string(),
            value: format!("redis://{name}:6379"),
        }];
        let host = fixture.pooled_client_host();

        let error = RedisCommandPool::open(&config, bounds(1, 4), &host)
            .await
            .expect_err("a missing name cannot open the pool's minimum");

        assert!(
            matches!(
                error.downcast_ref::<RedisClientError>(),
                Some(RedisClientError::Resolve {
                    host,
                    failure: DnsLookupFailure::NameNotFound
                }) if host == name
            ),
            "{error:?}"
        );
        assert!(fixture.authority.questions_for(name) > 0);
    }

    #[nervix_primitives::test]
    async fn dropping_the_pool_stops_its_keeper_and_closes_its_connections() {
        let fixture = Fixture::start().await;
        let redis = CountingRedis::start().await;
        let pool = open_counted_pool(&fixture, &redis, bounds(2, 4), &[]).await;
        assert_eq!(
            redis.counts(),
            ConnectionCounts {
                accepted: 2,
                open: 2
            }
        );
        drop(pool);
        let counts = redis
            .reach(
                COUNTS_REACHED,
                "every connection closed with the pool",
                |counts| counts.open == 0,
            )
            .await;
        assert_eq!(counts.accepted, 2);
    }

    #[nervix_primitives::test]
    async fn a_restoration_that_cannot_check_out_names_the_minimum_above_its_cause() {
        let fixture = Fixture::start().await;
        // Nothing listens on the address, so every connection the pool opens is refused.
        let pool = open_unconnected_pool(&fixture, &[("connect_timeout_ms", "200")])
            .await
            .expect("a pool with no minimum opens without a connection");
        let commands = &pool.shared.commands;
        let restoration = Restoration {
            minimum: std::num::NonZeroU32::MIN,
            checkouts: std::num::NonZeroU32::MIN,
        };
        let error = commands
            .restore(restoration)
            .await
            .expect_err("a pool that cannot open a connection cannot restore its minimum");
        assert!(
            matches!(
                error.current_context(),
                PoolMinimumError::NotRestored { minimum } if *minimum == restoration.minimum
            ),
            "{error:?}"
        );
        let connector = ConnectorKind::Redis;
        let minimum = restoration.minimum;
        assert_eq!(
            error.current_context().to_string(),
            format!(
                "restoring the {connector} command pool to its minimum of {minimum} connections \
                 failed"
            )
        );
        let elapsed = error
            .frames()
            .find_map(|frame| frame.downcast_ref::<DeadlineElapsed>())
            .expect("the checkout's elapsed deadline stays beneath the restoration");
        assert_eq!(elapsed.key, &ClientConfigKey::CONNECT_TIMEOUT);
        assert_eq!(elapsed.bound, Duration::from_millis(200));

        let refused = Report::new(RedisCommandPoolError::CommandCheck);
        let error = commands.restoration_error(bb8::RunError::User(refused), restoration);
        assert!(matches!(
            error.current_context(),
            PoolMinimumError::NotRestored { .. }
        ));
        assert!(
            matches!(
                error.downcast_ref::<RedisCommandPoolError>(),
                Some(RedisCommandPoolError::CommandCheck)
            ),
            "{error:?}"
        );
    }

    #[nervix_primitives::test]
    async fn a_pooled_connection_carries_pipelines_and_names_its_database() {
        let fixture = Fixture::start().await;
        let redis = CountingRedis::start().await;
        let pool = open_counted_pool(&fixture, &redis, bounds(1, 1), &[]).await;
        let mut connection = pool
            .shared
            .commands
            .connections
            .get()
            .await
            .expect("the pool hands its connection over");
        let answers: (String, String) = redis::pipe()
            .cmd("PING")
            .cmd("PING")
            .query_async(&mut *connection)
            .await
            .expect("the stand-in answers both commands of the pipeline");
        assert_eq!(answers, ("PONG".to_string(), "PONG".to_string()));
        assert_eq!(connection.get_db(), 0);
    }

    fn emitter_config() -> RedisPubSubEmitterConfig {
        RedisPubSubEmitterConfig {
            channel: RedisChannelName::parse("events").expect("a plain channel name parses"),
        }
    }

    #[nervix_primitives::test]
    async fn an_emitter_whose_host_leased_no_pool_fails_to_open_and_names_the_lease() {
        let host = nervix_connector_fake::FakeEmitterHost::declaring(
            EmitterEntityCapabilities::of(RedisPubSubEmitter::KIND).events,
        );
        let opened = <RedisPubSubEmitter as nervix_connector::EmitterConnector>::open(
            emitter_config(),
            host.host(),
        )
        .await;
        let error = match opened {
            Ok(_) => panic!("a pooled emitter publishes only through the pool its host leased"),
            Err(error) => error,
        };

        // The failure is the host's, not the configuration's, so the host opens the emitter again.
        assert_eq!(
            *error.current_context(),
            EmitterOpenError::Initialize {
                connector: ConnectorKind::Redis.keyword()
            }
        );
        assert_eq!(
            error
                .frames()
                .find_map(|frame| frame.downcast_ref::<nervix_connector::HostServiceError>()),
            Some(&nervix_connector::HostServiceError::PooledClientNotLeased)
        );
    }

    #[nervix_primitives::test]
    async fn a_publisher_waits_for_a_busy_connection_outside_the_connect_timeout() {
        let fixture = Fixture::start().await;
        let redis = CountingRedis::start().await;
        let pool = open_counted_pool(
            &fixture,
            &redis,
            bounds(1, 1),
            &[("connect_timeout_ms", "200")],
        )
        .await;
        let waits = nervix_connector_fake::FakePooledClientWaits::default();
        let lease = PooledClientLease::new(Arc::new(pool), waits, ());
        let host = nervix_connector_fake::FakeEmitterHost::declaring(
            EmitterEntityCapabilities::of(RedisPubSubEmitter::KIND).events,
        );
        let emitter = <RedisPubSubEmitter as nervix_connector::EmitterConnector>::open(
            emitter_config(),
            host.leasing(lease),
        )
        .await
        .assured("the host leased the pool it opened with one live connection");
        let held = emitter
            .connection()
            .await
            .assured("the only live connection is available");

        let mut waiting = std::pin::pin!(emitter.connection());
        let early =
            nervix_primitives::time::timeout(Duration::from_millis(500), waiting.as_mut()).await;
        match early {
            Err(_) => {}
            Ok(Err(error)) => panic!("waiting for a busy connection failed: {error:#}"),
            Ok(Ok(_)) => panic!("the pool lent another connection while its only place was held"),
        }

        drop(held);
        nervix_primitives::time::timeout(Duration::from_secs(5), waiting)
            .await
            .assured("the returned connection wakes the waiter")
            .assured("the connection still passes its health check");
        assert_eq!(redis.counts().accepted, 1);
    }

    /// An emitter publishing through a pool of one live connection to `redis`, whose client also
    /// writes `entries`.
    async fn counted_emitter(
        fixture: &Fixture,
        redis: &CountingRedis,
        entries: &[(&str, &str)],
    ) -> RedisPubSubEmitter {
        let pool = open_counted_pool(fixture, redis, bounds(1, 1), entries).await;
        let lease = PooledClientLease::new(
            Arc::new(pool),
            nervix_connector_fake::FakePooledClientWaits::default(),
            (),
        );
        let host = nervix_connector_fake::FakeEmitterHost::declaring(
            EmitterEntityCapabilities::of(RedisPubSubEmitter::KIND).events,
        );
        <RedisPubSubEmitter as nervix_connector::EmitterConnector>::open(
            emitter_config(),
            host.leasing(lease),
        )
        .await
        .assured("the host leased the pool it opened with one live connection")
    }

    /// One record for an emitter to publish.
    fn one_event() -> Vec<EmitterRecord> {
        vec![EmitterRecord::new(
            EmitterRecordId::new(0),
            None,
            b"event".to_vec(),
            Vec::new(),
            nervix_models::Timestamp::from_unix_nanos(0),
        )]
    }

    /// The deadline beneath `failure`, which a publish whose answer came too late reports.
    fn unanswered_within(failure: &Report<EmitterWriteError>) -> DeadlineElapsed {
        *failure
            .frames()
            .find_map(|frame| frame.downcast_ref::<DeadlineElapsed>())
            .expect("the deadline the answer ran out of stays beneath the publish failure")
    }

    #[nervix_primitives::test]
    async fn a_publish_redis_answers_after_half_a_second_is_delivered_within_timeout_ms() {
        let fixture = Fixture::start().await;
        // Later than the half second the driver gives an answer of its own accord.
        let redis = CountingRedis::start_with_publish_delay(Duration::from_millis(800)).await;
        let mut emitter = counted_emitter(&fixture, &redis, &[("timeout_ms", "10000")]).await;

        let outcome = emitter.publish(one_event()).await.into_parts();

        if let Some(error) = &outcome.infrastructure_error {
            panic!("an answer within timeout_ms delivers the record: {error:#}");
        }
        assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
        assert_eq!(redis.counts().accepted, 1);
    }

    #[nervix_primitives::test]
    async fn a_publish_redis_answers_after_timeout_ms_fails_and_names_the_deadline() {
        let fixture = Fixture::start().await;
        let redis = CountingRedis::start_with_publish_delay(Duration::from_secs(30)).await;
        let mut emitter = counted_emitter(&fixture, &redis, &[("timeout_ms", "300")]).await;

        let outcome = emitter.publish(one_event()).await.into_parts();

        assert!(outcome.delivered.is_empty());
        assert!(outcome.rejected.is_empty());
        let failure = outcome
            .infrastructure_error
            .expect("an answer later than timeout_ms fails the publish");
        assert_eq!(
            *failure.current_context(),
            EmitterWriteError::Publish {
                connector: ConnectorKind::Redis.keyword()
            }
        );
        let elapsed = unanswered_within(&failure);
        assert_eq!(elapsed.key, &ClientConfigKey::TIMEOUT);
        assert_eq!(elapsed.bound, Duration::from_millis(300));
        // The driver's own report of the late answer stays beneath the deadline.
        assert!(failure.frames().any(|frame| {
            frame
                .downcast_ref::<RedisError>()
                .is_some_and(RedisError::is_timeout)
        }));
        assert!(
            format!("{failure:?}").contains("did not finish within timeout_ms 300ms"),
            "the emitter's message names the deadline: {failure:?}"
        );
    }

    #[nervix_primitives::test]
    async fn a_client_without_timeout_ms_gives_redis_the_declared_default_to_answer() {
        let fixture = Fixture::start().await;
        let redis = CountingRedis::start_with_publish_delay(Duration::from_secs(30)).await;
        let mut emitter = counted_emitter(&fixture, &redis, &[]).await;

        let outcome = emitter.publish(one_event()).await.into_parts();

        let failure = outcome
            .infrastructure_error
            .expect("an answer later than the default fails the publish");
        let elapsed = unanswered_within(&failure);
        assert_eq!(elapsed.key, &ClientConfigKey::TIMEOUT);
        assert_eq!(elapsed.bound, nervix_models::DEFAULT_REDIS_COMMAND_TIMEOUT);
    }

    #[nervix_primitives::test]
    async fn an_emitter_checks_out_of_the_pool_its_host_leased_and_publishes_the_wait() {
        let fixture = Fixture::start().await;
        // Nothing listens on the address, so the checkout waits out the client's deadline.
        let pool = open_unconnected_pool(&fixture, &[("connect_timeout_ms", "200")])
            .await
            .expect("a pool with no minimum opens without a connection");
        let waits = nervix_connector_fake::FakePooledClientWaits::default();
        let lease = PooledClientLease::new(Arc::new(pool), waits.clone(), ());
        let host = nervix_connector_fake::FakeEmitterHost::declaring(
            EmitterEntityCapabilities::of(RedisPubSubEmitter::KIND).events,
        );
        let mut emitter = <RedisPubSubEmitter as nervix_connector::EmitterConnector>::open(
            emitter_config(),
            host.leasing(lease),
        )
        .await
        .expect("the host leased this connector's pool");

        let outcome = emitter
            .publish(vec![EmitterRecord::new(
                EmitterRecordId::new(0),
                None,
                b"event".to_vec(),
                Vec::new(),
                nervix_models::Timestamp::from_unix_nanos(0),
            )])
            .await
            .into_parts();

        assert!(outcome.delivered.is_empty());
        assert!(outcome.rejected.is_empty());
        let failure = outcome
            .infrastructure_error
            .expect("a publish the pool hands no connection fails");
        assert_eq!(
            *failure.current_context(),
            EmitterWriteError::Publish {
                connector: ConnectorKind::Redis.keyword()
            }
        );
        let elapsed = failure
            .frames()
            .find_map(|frame| frame.downcast_ref::<DeadlineElapsed>())
            .expect("the deadline the checkout ran out of stays beneath the publish failure");
        assert_eq!(elapsed.key, &ClientConfigKey::CONNECT_TIMEOUT);
        assert_eq!(elapsed.bound, Duration::from_millis(200));
        let published = waits.observations();
        assert_eq!(
            (published.begun, published.ended),
            (1, 1),
            "the checkout the pool did not answer at once published one wait and ended it"
        );
        assert_eq!(published.waiting_since, None);
    }
}
