//! ZeroMQ emitter transport.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Binding the PUSH socket on resume for at most the client's `max_connections` peers,
//!   each with the client's `handshake_timeout_ms` to complete its handshake and the node's accept
//!   retry delay after a failed accept, or connecting it, with the client's `max_message_size` on
//!   every handshake frame its peers send, the client's `connect_timeout_ms` and `timeout_ms`
//!   deadlines, per-record publication of one message at a time, and dropping the socket after a
//!   failed send.
//! - **Depends on.** The connector contract, typed client configuration, `error-stack`,
//!   `nervix-primitives` for deadlines and cooperative scheduling, and the ZeroMQ driver.
//! - **Must not know.** Host retry cadence, runtime batches, relays, branches, schedules, registry
//!   state, or another connector implementation.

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

impl nervix_connector::ConnectorDeclarations for ZeroMqPushEmitter {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_connector_zeromq_declarations::ZeroMqDeclarations::DEFINED_NAMES;
}

impl nervix_connector::EmitterConnector for ZeroMqPushEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = ZeroMqPushEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host).await
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod emitter_tests;

use std::time::Duration;

use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use nervix_connector::{
    ClientConfigReader, ClientConfigReaderExt as _, ConfiguredDeadline, EmitterFinish,
    EmitterFinishResult, EmitterHost, EmitterLifecycle, EmitterOpenError, EmitterRecord,
    EmitterRecordId, EmitterStartResult, EmitterWriteError, EmitterWriteResult, PerRecordOutcome,
    RecordEmitter,
};
use nervix_connector_zeromq_declarations::{ADDR, ZeroMqDeclarations};
use nervix_models::{ClientConfigEntry, ConnectorKind};
use nervix_primitives::time::{Instant, timeout};
use thiserror::Error;
use zeromq::{PushSocket, Socket, SocketSend, ZmqError, ZmqMessage};

use crate::{attachment::ZeroMqAttachment, message_size::ZeroMqMessageSize};

const ZEROMQ: ConnectorKind = ConnectorKind::ZeroMq;

/// What one ZeroMQ emitter publishes through: the entries its client configures its socket with,
/// and the node's accept retry delay.
pub struct ZeroMqPushEmitterConfig {
    pub config: Vec<ClientConfigEntry>,
    /// How long a listening socket waits after an accept failed for a reason of its own, the
    /// node's `listener-accept-retry-delay`.
    pub accept_retry_delay: Duration,
}

/// Why a ZeroMQ emitter could not take up its PUSH socket or send a message on it.
///
/// Each variant names its own step, and the address where it has one. A failure the driver
/// returned stays the frame beneath it, so a caller finds the driver's `ZmqError` by type and the
/// rendered chain carries the driver's wording.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ZeroMqPushEmitterError {
    #[error("failed to bind the {kind} socket to '{addr}'", kind = ZeroMqPushEmitter::KIND)]
    Bind { addr: String },
    #[error("failed to connect the {kind} socket to '{addr}'", kind = ZeroMqPushEmitter::KIND)]
    Connect { addr: String },
    #[error("failed to send a message on the {kind} socket", kind = ZeroMqPushEmitter::KIND)]
    Send,
    /// The socket has no peer to send to. The driver hands such a message back with its failure:
    /// the record's own payload, which the report does not keep.
    #[error("no peer is connected to the {kind} socket", kind = ZeroMqPushEmitter::KIND)]
    NoPeer,
}

pub struct ZeroMqPushEmitter {
    socket: Option<PushSocket>,
    addr: String,
    /// Whether the socket listens for at most the client's `max_connections` peers or connects.
    attachment: ZeroMqAttachment,
    connect_timeout: ConfiguredDeadline,
    /// The client's `timeout_ms`, which bounds each send, where it sets one.
    send_timeout: Option<ConfiguredDeadline>,
    /// The client's `max_message_size`, which holds every frame a peer sends in the handshake.
    message_size: ZeroMqMessageSize,
    /// How long a listening socket waits after an accept failed for a reason of its own.
    accept_retry_delay: Duration,
}

impl ZeroMqPushEmitter {
    async fn prepare(
        config: ZeroMqPushEmitterConfig,
        _host: EmitterHost,
    ) -> EmitterStartResult<Self> {
        let reader = ClientConfigReader::for_connector::<ZeroMqDeclarations>(&config.config);
        let connect_timeout = Self::connect_timeout(reader)?;
        let send_timeout = Self::send_timeout(reader)?;
        let addr = Self::addr_from_config(reader)?;
        let attachment = Self::attachment_from_config(reader)?;
        let message_size = Self::message_size_from_config(reader)?;
        Ok(Self {
            socket: None,
            addr,
            attachment,
            connect_timeout,
            send_timeout,
            message_size,
            accept_retry_delay: config.accept_retry_delay,
        })
    }

    /// Binds `socket` to `addr`, where peers connect to it.
    async fn bind(socket: &mut PushSocket, addr: &str) -> EmitterStartResult<()> {
        match socket.bind(addr).await {
            Ok(_) => Ok(()),
            Err(refused) => Err(Self::start_error(
                refused,
                ZeroMqPushEmitterError::Bind {
                    addr: addr.to_string(),
                },
            )),
        }
    }

    /// Connects `socket` to its peer at `addr` within the client's `connect_timeout_ms`. The driver
    /// retries a refused connection without limit and waits for the peer's ZMTP handshake without
    /// a deadline, so the deadline is what ends the attempt of a peer that never accepts. An
    /// address the driver refuses outright fails the connect at once.
    async fn connect(
        socket: &mut PushSocket,
        addr: &str,
        connect_timeout: ConfiguredDeadline,
    ) -> EmitterStartResult<()> {
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(connect_timeout.bound(), socket.connect(addr))
        )
        .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(refused)) => Err(Self::start_error(
                refused,
                ZeroMqPushEmitterError::Connect {
                    addr: addr.to_string(),
                },
            )),
            Err(_) => Err(Self::connect_elapsed(connect_timeout)),
        }
    }

    /// The deadline the client's `connect_timeout_ms` sets on connecting to the peer, its ZMTP
    /// handshake included.
    fn connect_timeout(reader: ClientConfigReader<'_>) -> EmitterStartResult<ConfiguredDeadline> {
        ConfiguredDeadline::connect(reader).change_context(EmitterOpenError::InvalidConfiguration {
            connector: ZEROMQ.keyword(),
        })
    }

    /// The deadline the client's `timeout_ms` sets on each send, where it sets one.
    fn send_timeout(
        reader: ClientConfigReader<'_>,
    ) -> EmitterStartResult<Option<ConfiguredDeadline>> {
        ConfiguredDeadline::timeout(reader).change_context(EmitterOpenError::InvalidConfiguration {
            connector: ZEROMQ.keyword(),
        })
    }

    /// The failure of a connection that ran out of the client's `connect_timeout_ms`, with the
    /// elapsed deadline beneath it. Its message is attached last, so it leads the report the
    /// emitter shows.
    fn connect_elapsed(deadline: ConfiguredDeadline) -> Report<EmitterOpenError> {
        let elapsed = deadline.elapsed("connecting to the ZeroMQ peer");
        let message = elapsed.to_string();
        Report::new(elapsed)
            .change_context(EmitterOpenError::Initialize {
                connector: ZEROMQ.keyword(),
            })
            .attach_printable(message)
    }

    /// Sends one message, and fails the send once it has taken longer than the client's
    /// `timeout_ms`: a peer that stops reading fills the connection's buffers and holds the send.
    /// The driver returns a peer to its round robin only when a send to it completes, so this
    /// socket never writes to that connection again and a message a timed-out send left partly
    /// written is never continued; the retained emitter acquires a new socket before the next publish.
    async fn send(&mut self, payload: Vec<u8>) -> EmitterWriteResult<()> {
        let Some(mut socket) = self.socket.take() else {
            return Err(Report::new(EmitterWriteError::NotInitialized {
                connector: ZEROMQ.keyword(),
            }));
        };
        let send = socket.send(ZmqMessage::from(payload));
        let sent = match self.send_timeout {
            None => send.await.map_err(Self::publish_error),
            Some(deadline) => match nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout(deadline.bound(), send)
            )
            .await
            {
                Ok(sent) => sent.map_err(Self::publish_error),
                Err(_) => Err(Self::send_elapsed(deadline)),
            },
        };
        if sent.is_ok() {
            self.socket = Some(socket);
        }
        sent
    }

    /// The failure of a send that ran out of the client's `timeout_ms`, with the elapsed deadline
    /// beneath it. Its message is attached last, so it leads the report the emitter shows.
    fn send_elapsed(deadline: ConfiguredDeadline) -> Report<EmitterWriteError> {
        let elapsed = deadline.elapsed("sending a message to the ZeroMQ peer");
        let message = elapsed.to_string();
        Report::new(elapsed)
            .change_context(EmitterWriteError::Publish {
                connector: ZEROMQ.keyword(),
            })
            .attach_printable(message)
    }

    fn addr_from_config(reader: ClientConfigReader<'_>) -> EmitterStartResult<String> {
        match reader.required_config(&ADDR) {
            Ok(mapped_value) => Ok(mapped_value.to_owned()),
            Err(error) => {
                let message = error.current_context().to_string();
                Err(error
                    .change_context(EmitterOpenError::InvalidConfiguration {
                        connector: ZEROMQ.keyword(),
                    })
                    .attach_printable(message))
            }
        }
    }

    /// Whether the client's socket listens for at most its `max_connections` peers, one beyond
    /// them closed at once, or connects to its one peer.
    fn attachment_from_config(
        reader: ClientConfigReader<'_>,
    ) -> EmitterStartResult<ZeroMqAttachment> {
        ZeroMqAttachment::from_config(reader).change_context(
            EmitterOpenError::InvalidConfiguration {
                connector: ZEROMQ.keyword(),
            },
        )
    }

    /// The client's `max_message_size`. A PUSH socket reads nothing from a peer after the
    /// handshake, so the size holds the `READY` command a peer sends in it: a peer that announces a
    /// larger one loses its connection, or fails the connect, before anything is reserved for it.
    fn message_size_from_config(
        reader: ClientConfigReader<'_>,
    ) -> EmitterStartResult<ZeroMqMessageSize> {
        ZeroMqMessageSize::from_config(reader).change_context(
            EmitterOpenError::InvalidConfiguration {
                connector: ZEROMQ.keyword(),
            },
        )
    }

    /// The failure of a bind or a connect the driver refused: the driver's error beneath the `step`
    /// that failed, beneath the emitter's start failure. The emitter shows the rendered chain of
    /// the step, which names the address and then the driver's cause.
    fn start_error(refused: ZmqError, step: ZeroMqPushEmitterError) -> Report<EmitterOpenError> {
        let failure = Report::new(refused).change_context(step);
        let description = format!("{failure:#}");
        failure
            .change_context(EmitterOpenError::Initialize {
                connector: ZEROMQ.keyword(),
            })
            .attach_printable(description)
    }

    /// The failure of a send the driver refused, with the driver's error beneath
    /// [`ZeroMqPushEmitterError::Send`]. A PUSH socket hands a message back only when it has no
    /// peer to send it to, and its error then holds that message, the record's own payload: that
    /// failure is [`ZeroMqPushEmitterError::NoPeer`] alone, so the report keeps no payload. The
    /// emitter shows the rendered chain of the failure.
    fn publish_error(refused: ZmqError) -> Report<EmitterWriteError> {
        let failure = match refused {
            ZmqError::ReturnToSender { .. } => Report::new(ZeroMqPushEmitterError::NoPeer),
            refused => Report::new(refused).change_context(ZeroMqPushEmitterError::Send),
        };
        let description = format!("{failure:#}");
        failure
            .change_context(EmitterWriteError::Publish {
                connector: ZEROMQ.keyword(),
            })
            .attach_printable(description)
    }
}

impl ZeroMqPushEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::ZeroMq(nervix_models::ZeroMqEmitterEntity::Push);
}

#[async_trait]
impl EmitterLifecycle for ZeroMqPushEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    fn needs_resume(&mut self) -> bool {
        self.socket.is_none()
    }

    fn resume(
        &mut self,
    ) -> nervix_connector::EmitterLifecycleStep<'_, nervix_connector::EmitterResume> {
        if !self.needs_resume() {
            return nervix_connector::EmitterLifecycleStep::ready(Ok(
                nervix_connector::EmitterResume::Ready,
            ));
        }
        nervix_connector::EmitterLifecycleStep::run(async move {
            if self.socket.is_none() {
                let mut socket = PushSocket::with_options(
                    self.attachment
                        .socket_options(self.message_size, self.accept_retry_delay),
                );
                let opened = match self.attachment {
                    ZeroMqAttachment::Listen { .. } => Self::bind(&mut socket, &self.addr).await,
                    ZeroMqAttachment::Connect => {
                        Self::connect(&mut socket, &self.addr, self.connect_timeout).await
                    }
                };
                opened.change_context(nervix_connector::EmitterLifecycleError::Resume {
                    connector: ZEROMQ.keyword(),
                })?;
                self.socket = Some(socket);
            }
            Ok(nervix_connector::EmitterResume::Ready)
        })
    }

    fn close(&mut self) -> nervix_connector::EmitterLifecycleStep<'_, ()> {
        self.socket = None;
        nervix_connector::EmitterLifecycleStep::ready(Ok(()))
    }

    /// A send that completes has written and flushed its frame to a peer's socket, and what a
    /// timed-out send left belongs to a record its publish failed, so the socket holds no record a
    /// publish reported delivered.
    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait]
impl RecordEmitter for ZeroMqPushEmitter {
    async fn publish(&mut self, records: Vec<EmitterRecord>) -> PerRecordOutcome<EmitterRecordId> {
        let mut outcome = PerRecordOutcome::with_capacity(records.len());
        for record in records {
            nervix_primitives::task::consume_budget().await;
            match self.send(record.payload).await {
                Ok(()) => outcome.deliver(record.id),
                Err(error) => {
                    outcome.fail(error);
                    break;
                }
            }
        }
        outcome
    }
}
