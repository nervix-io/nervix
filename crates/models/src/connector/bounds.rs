//! What one connector entity declares about how much its connector holds and how long it waits.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The declaration of every buffer a connector holds between its transport and the
//!   host, with its name, its capacity, what happens when it is full and whether the node knows how
//!   many bytes it holds; of every network wait, with what ends it; of the limits a driver imposes
//!   that no Nervix key changes; and the one meaning of each client deadline key.
//! - **Depends on.** Durations.
//! - **Must not know.** Any one connector, the driver that holds a buffer, or how a host or a
//!   connector applies a bound.
//!
//! The capability matrix renders these declarations. A node's memory report names a buffer the node
//! cannot measure by its declaration, so an unknown size never looks like an empty buffer, and an
//! entity that declares a buffer decides in the same place how the report treats it. Each deadline
//! key an entity's waits name is also a runtime capability, so the capability inventory names a
//! scenario in which a peer that stops answering during a wait that key bounds surfaces as the
//! entity's transient status within that bound. A node setting a bound names belongs to the node,
//! which declares it; the server's settings tests hold every such name to a setting the node
//! actually reads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{collections::BTreeSet, fmt, time::Duration};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, Display};

use crate::{ClientConfigKey, ClientConfigPresence};

/// How much one entity's connector holds and how long it waits, whatever its statement says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeclaredBounds {
    /// Every buffer the connector holds between its transport and the host, in the order data
    /// passes through them.
    pub buffers: &'static [DeclaredBuffer],
    /// Every network wait the connector performs, with what ends it.
    pub waits: &'static [DeclaredWait],
    /// The limits its driver imposes that no Nervix key changes, each as the matrix states it.
    pub driver_limits: &'static [&'static str],
}

impl DeclaredBounds {
    /// The deadline keys the entity's waits name, each once, in the order of
    /// [`ClientConfigKey::DEADLINE_KEYS`].
    ///
    /// An entity declares a handful of waits in one constant, so scanning them for each of the
    /// declared keys is bounded by the declaration.
    pub fn deadline_keys(&self) -> Vec<ClientConfigKey> {
        let mut keys = Vec::new();
        for key in ClientConfigKey::DEADLINE_KEYS {
            let named = self.waits.iter().any(|wait| {
                wait.bound
                    .key()
                    .is_some_and(|declared| declared.name == key.name)
            });
            if named {
                keys.push(key);
            }
        }
        keys
    }

    /// The buffers whose bytes the entity's connector counts by themselves, each once. It takes a
    /// line from its host for each of them and for no other.
    pub fn measured_buffers(&self) -> BTreeSet<BufferName> {
        let measured = self
            .buffers
            .iter()
            .filter(|buffer| buffer.counting == BufferCounting::Measured);
        measured.map(|buffer| buffer.name).collect()
    }

    /// The node settings the entity's buffers and waits name, each once.
    pub fn node_settings(&self) -> BTreeSet<&'static str> {
        let mut settings = BTreeSet::new();
        for buffer in self.buffers {
            let BufferBound::Bounded { capacity, .. } = buffer.bound else {
                continue;
            };
            if let Some(setting) = capacity.node_setting() {
                settings.insert(setting);
            }
        }
        for wait in self.waits {
            if let Some(setting) = wait.bound.node_setting() {
                settings.insert(setting);
            }
        }
        settings
    }
}

/// The response data an HTTP client's HTTP/2 flow control lets a server send before the client
/// reads it, which every connector sending through such a client holds: at most the client's
/// `http2_stream_window_bytes` of one response, within `http2_connection_window_bytes` for its
/// connection. Over HTTP/1.1 the socket's own buffers hold the sender back.
pub(crate) const HTTP2_RESPONSE_WINDOW: DeclaredBuffer = DeclaredBuffer {
    name: BufferName::new("response_window"),
    owner: crate::BufferOwner::Operation,
    counting: BufferCounting::Unknown,
    holds: "response data HTTP/2 flow control admits before the client reads it: \
            http2_stream_window_bytes of each response, within http2_connection_window_bytes of \
            its connection",
    bound: BufferBound::Bounded {
        capacity: BufferCapacity::Within {
            capacity: &BufferCapacity::client(
                &ClientConfigKey::HTTP2_STREAM_WINDOW,
                BufferLimitUnit::Bytes,
                BufferLimitScope::PerStream,
            ),
            enclosing: &BufferCapacity::client(
                &ClientConfigKey::HTTP2_CONNECTION_WINDOW,
                BufferLimitUnit::Bytes,
                BufferLimitScope::PerConnection,
            ),
        },
        overflow: BufferOverflow::Backpressure,
    },
};

/// One buffer a connector holds between its transport and the host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeclaredBuffer {
    /// The buffer's name. Declarations of one entity share a name, and then the counting too, only
    /// where they state the bounds of one buffer under different settings.
    pub name: BufferName,
    /// Whether a node knows how many bytes the buffer holds, and where it counts them.
    pub counting: BufferCounting,
    /// The lifetime that owns the allocation.
    pub owner: BufferOwner,
    /// What the buffer holds, as the matrix names it.
    pub holds: &'static str,
    /// How much it holds, and what happens to more.
    pub bound: BufferBound,
}

/// The owner whose lifetime creates and releases a connector buffer.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
    Display,
)]
#[strum(serialize_all = "snake_case")]
pub enum BufferOwner {
    Instance,
    Operation,
    TopicPartitionConsumer,
    Consumer,
    Connection,
    ClientPool,
    ClientSession,
    Listener,
}

impl BufferOwner {
    pub const fn in_words(self) -> &'static str {
        match self {
            Self::Instance => "connector instance",
            Self::Operation => "operation",
            Self::TopicPartitionConsumer => "topic-partition consumer",
            Self::Consumer => "consumer",
            Self::Connection => "connection",
            Self::ClientPool => "client pool",
            Self::ClientSession => "client session",
            Self::Listener => "listener",
        }
    }
}

/// The unit of a configured limit. Only a byte observation contributes to measured memory.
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
    Display,
)]
#[strum(serialize_all = "snake_case")]
pub enum BufferLimitUnit {
    Bytes,
    Kilobytes,
    Kibibytes,
    Messages,
    FlowPermits,
    Connections,
    Commands,
    Rows,
    Batches,
    Frames,
    Headers,
    Packets,
    Records,
    Requests,
    Positions,
    Reports,
    Jobs,
    Lists,
    Receipts,
    Series,
    Samples,
    Discards,
}

impl BufferLimitUnit {
    pub const fn in_words(self) -> &'static str {
        match self {
            Self::Bytes => "bytes",
            Self::Kilobytes => "kilobytes",
            Self::Kibibytes => "kibibytes",
            Self::Messages => "messages",
            Self::FlowPermits => "flow permits",
            Self::Connections => "connections",
            Self::Commands => "commands",
            Self::Rows => "rows",
            Self::Batches => "batches",
            Self::Frames => "frames",
            Self::Headers => "headers",
            Self::Packets => "packets",
            Self::Records => "records",
            Self::Requests => "requests",
            Self::Positions => "positions",
            Self::Reports => "reports",
            Self::Jobs => "jobs",
            Self::Lists => "lists",
            Self::Receipts => "receipts",
            Self::Series => "series",
            Self::Samples => "samples",
            Self::Discards => "discards",
        }
    }
}

/// The part of a buffer or group of buffers to which a limit applies.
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
    Display,
)]
#[strum(serialize_all = "snake_case")]
pub enum BufferLimitScope {
    PerOwner,
    PerFrame,
    PerRequest,
    PerConnection,
    PerMessage,
    PerPoll,
    PerResponse,
    PerStream,
    PerServer,
    PerValue,
    PerPacket,
    PerListener,
    FetchThreshold,
    PerDatabaseServer,
    PerProducerGrant,
}

/// A declared quantity whose value and unit are known. This is a bound, never a measurement.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct BufferLimit {
    pub amount: u64,
    pub unit: BufferLimitUnit,
    pub scope: BufferLimitScope,
}

impl BufferLimit {
    pub fn text(self, owner: BufferOwner) -> String {
        let scope = match self.scope {
            BufferLimitScope::PerOwner => owner.in_words(),
            BufferLimitScope::PerFrame => "frame",
            BufferLimitScope::PerRequest => "request",
            BufferLimitScope::PerConnection => "connection",
            BufferLimitScope::PerMessage => "message",
            BufferLimitScope::PerPoll => "poll",
            BufferLimitScope::PerResponse => "response",
            BufferLimitScope::PerStream => "stream",
            BufferLimitScope::PerServer => "physical server",
            BufferLimitScope::PerValue => "decoded value",
            BufferLimitScope::PerPacket => "packet",
            BufferLimitScope::PerListener => "listener",
            BufferLimitScope::FetchThreshold => {
                return format!(
                    "{} {} before fetching more",
                    self.amount,
                    self.unit.in_words()
                );
            }
            BufferLimitScope::PerDatabaseServer => "database server",
            BufferLimitScope::PerProducerGrant => "producer grant",
        };
        format!("{} {} per {scope}", self.amount, self.unit.in_words())
    }
}

/// The short name one entity gives a buffer: the word a memory report and a metric label use for
/// it, and the word its connector asks the host by for the line that counts it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BufferName(&'static str);

impl BufferName {
    pub const fn new(name: &'static str) -> Self {
        Self(name)
    }

    pub const fn as_str(self) -> &'static str {
        self.0
    }
}

impl fmt::Display for BufferName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

/// Whether a node knows how many bytes of a graph's data one buffer holds, and where it counts
/// them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum BufferCounting {
    /// The connector counts the buffer's bytes by themselves, so a report shows its size and shows
    /// an empty buffer as nothing.
    Measured,
    /// The host counts the bytes among everything the ingestor or emitter holds, so a report
    /// includes them there and shows no size for the buffer alone.
    WithHolder,
    /// Nothing tells the node how many bytes the buffer holds, as with a queue a driver keeps to
    /// itself. A report names the buffer and its capacity instead, and calls every figure the
    /// buffer belongs in a part of the whole.
    Unknown,
    /// The buffer belongs to a listener that every domain of the node shares, so it is no single
    /// domain's memory.
    SharedListener,
    /// The buffer keeps no graph data in memory: connections, positions, receipts, commands and
    /// credentials, or records on disk.
    NoData,
}

impl BufferCounting {
    /// What a memory report does with the buffer, as the matrix states it.
    pub const fn meaning(self) -> &'static str {
        match self {
            Self::Measured => "measured by itself",
            Self::WithHolder => "counted with the rest its ingestor or emitter holds",
            Self::Unknown => "not measured",
            Self::SharedListener => "the node's shared listener, counted for no domain",
            Self::NoData => "holds no data in memory",
        }
    }
}

/// How much one buffer holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BufferBound {
    /// The buffer holds at most `capacity`, and `overflow` says what happens to more.
    Bounded {
        capacity: BufferCapacity,
        overflow: BufferOverflow,
    },
    /// Nothing bounds the buffer yet: it grows with whatever the peer sends.
    Unbounded,
}

impl BufferBound {
    /// How much the buffer holds, in words.
    pub fn capacity_in_words(&self) -> String {
        match self {
            Self::Bounded { capacity, .. } => capacity.to_string(),
            Self::Unbounded => "unbounded".to_owned(),
        }
    }
}

/// What sets the capacity of a bounded buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BufferCapacity {
    /// A fixed number of items, `count` of `unit`, that Nervix sets.
    Items {
        count: u64,
        unit: BufferLimitUnit,
        detail: &'static str,
    },
    /// A fixed number of bytes that Nervix sets.
    Bytes(u64),
    /// The statement clause or client key that sets it, as a statement writes it.
    Setting(&'static str),
    /// The node setting that sets it on each node, named as its definition names it: its
    /// command-line flag without the leading dashes. An operator chooses it when the node starts,
    /// and no statement or client key changes it.
    NodeSetting(&'static str),
    /// The byte limit committed by the cluster for every node.
    ClusterParameter(crate::ClusterParameterKey),
    /// The driver's own default, which no Nervix key sets, as the matrix states it.
    Driver(&'static str),
    /// A driver default that has a known quantity and unit.
    DriverLimit {
        description: &'static str,
        limit: BufferLimit,
    },
    /// A limit whose effective value comes from a declared client key.
    ClientLimit {
        key: &'static ClientConfigKey,
        unit: BufferLimitUnit,
        scope: BufferLimitScope,
        /// The pinned driver's own default where Nervix leaves the key unset.
        driver_default: Option<u64>,
        /// An extra allowance the driver adds around the configured payload size.
        overhead: u64,
    },
    /// The maximum number of connections declared by the named client's pool.
    PoolConnections(BufferLimitScope),
    /// The configured emitter batch size applies to one encoded operation.
    BatchBytes(BufferLimitScope),
    /// The smaller of the configured emitter batch size and the protocol's per-request ceiling.
    CappedBatchBytes(u64),
    /// The configured number of messages in an emitter batch.
    BatchMessages(BufferLimitScope),
    /// The size of a body or decoded value, with the clause that sets it.
    ResponseBody(&'static str),
    /// The configured bytes an ingestor may keep during an `ON QUIESCE BUFFER` pause.
    QuiesceBytes,
    /// The maximum number of retained Prometheus series.
    Series,
    /// The protocol's batch ceiling on one CLIENT PRODUCER grant.
    ProducerBatches,
    /// A pipeline limited by the operating mode's acknowledgement window.
    Acknowledgements {
        description: &'static str,
        unit: BufferLimitUnit,
        scope: BufferLimitScope,
        additional: u64,
    },
    /// A message limit set by the acknowledgement window or by the unacknowledged mode.
    DeliveryMessages {
        description: &'static str,
        no_ack: &'static BufferCapacity,
    },
    /// A configured limit applies to a part of the surrounding storage.
    Scoped {
        capacity: &'static BufferCapacity,
        scope: BufferLimitScope,
    },
    /// A capacity that also shares a single enclosing limit with other buffers.
    Within {
        capacity: &'static BufferCapacity,
        enclosing: &'static BufferCapacity,
    },
}

impl BufferCapacity {
    pub const fn client(
        key: &'static ClientConfigKey,
        unit: BufferLimitUnit,
        scope: BufferLimitScope,
    ) -> Self {
        Self::ClientLimit {
            key,
            unit,
            scope,
            driver_default: None,
            overhead: 0,
        }
    }

    pub const fn driver(
        description: &'static str,
        amount: u64,
        unit: BufferLimitUnit,
        scope: BufferLimitScope,
    ) -> Self {
        Self::DriverLimit {
            description,
            limit: BufferLimit {
                amount,
                unit,
                scope,
            },
        }
    }

    /// The node setting that sets the capacity, where one does.
    pub fn node_setting(&self) -> Option<&'static str> {
        match self {
            Self::NodeSetting(setting) => Some(*setting),
            Self::Items { .. }
            | Self::Bytes(_)
            | Self::Setting(_)
            | Self::ClusterParameter(_)
            | Self::Driver(_)
            | Self::DriverLimit { .. }
            | Self::ClientLimit { .. }
            | Self::PoolConnections(_)
            | Self::BatchBytes(_)
            | Self::CappedBatchBytes(_)
            | Self::BatchMessages(_)
            | Self::ResponseBody(_)
            | Self::QuiesceBytes
            | Self::Series
            | Self::ProducerBatches
            | Self::Acknowledgements { .. }
            | Self::DeliveryMessages { .. }
            | Self::Within { .. } => None,
            Self::Scoped { capacity, .. } => capacity.node_setting(),
        }
    }
}

impl fmt::Display for BufferCapacity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Items { count, detail, .. } => write!(formatter, "at most {count} {detail}"),
            Self::Bytes(bytes) => write!(formatter, "at most {bytes} bytes"),
            Self::Setting(setting)
            | Self::ResponseBody(setting)
            | Self::DeliveryMessages {
                description: setting,
                ..
            }
            | Self::Acknowledgements {
                description: setting,
                ..
            } => write!(formatter, "set by {setting}"),
            Self::NodeSetting(setting) => write!(formatter, "set by node setting `--{setting}`"),
            Self::ClusterParameter(parameter) => write!(
                formatter,
                "set by cluster parameter `{}`",
                parameter.keyword()
            ),
            Self::Driver(default) => write!(formatter, "driver default, {default}"),
            Self::DriverLimit { description, .. } => {
                write!(formatter, "driver default, {description}")
            }
            Self::ClientLimit {
                key,
                unit,
                scope,
                driver_default,
                overhead,
            } => {
                write!(formatter, "set by {}", key.name)?;
                if *overhead > 0 {
                    write!(formatter, " plus {overhead} bytes")?;
                }
                if *scope == BufferLimitScope::PerFrame {
                    formatter.write_str(" per frame")?;
                }
                if *overhead == 0
                    && let ClientConfigPresence::Defaulted(default) = key.presence
                {
                    write!(formatter, ", {default} {} when omitted", unit.in_words())?;
                }
                if let Some(default) = driver_default {
                    write!(formatter, ", driver default {default} {}", unit.in_words())?;
                }
                Ok(())
            }
            Self::PoolConnections(BufferLimitScope::PerDatabaseServer) => {
                formatter.write_str("set by POOL SIZE MAX per database server")
            }
            Self::PoolConnections(_) => formatter.write_str("set by POOL SIZE MAX"),
            Self::BatchBytes(_) => formatter.write_str("set by BATCH MAX SIZE for one request"),
            Self::CappedBatchBytes(cap) => {
                write!(
                    formatter,
                    "set by BATCH MAX SIZE for one request, up to {cap} bytes"
                )
            }
            Self::BatchMessages(_) => {
                formatter.write_str("set by BATCH MAX MESSAGES for one request")
            }
            Self::QuiesceBytes => formatter.write_str("set by ON QUIESCE BUFFER MAX SIZE"),
            Self::Series => formatter.write_str("set by MAX SERIES"),
            Self::ProducerBatches => write!(
                formatter,
                "at most {} batches per producer grant",
                crate::MAX_CLIENT_PRODUCER_BATCHES,
            ),
            Self::Scoped { capacity, .. } => capacity.fmt(formatter),
            Self::Within {
                capacity,
                enclosing,
            } => {
                write!(formatter, "{capacity}, within the limit {enclosing}")
            }
        }
    }
}

/// What happens to what does not fit in a full buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum BufferOverflow {
    /// Whatever fills the buffer waits for room, so a connector stops reading and its transport's
    /// own flow control holds the peer back, or a publish waits for the buffer to drain.
    Backpressure,
    /// What does not fit is dropped and counted.
    DropAndCount,
    /// What does not fit is dropped without being counted: a gap until its connector counts it.
    DropUncounted,
    /// A hand-over that does not fit fails the publish, and the host retries it on its policy.
    FailPublish,
    /// An unreadable response ends an export with unknown delivery and reports its source rows
    /// as unavailable without retrying the export.
    FailExport,
    /// The connector tells its peer the capacity, and the peer discards what does not fit instead
    /// of sending it, so it never reaches the connector, which cannot count it: a maximum packet
    /// size a protocol lets a client advertise when it connects.
    PeerDiscards,
    /// The request is refused immediately; its sender owns retry.
    RefuseRequest,
    /// A request above the bound is refused as too large, and nothing of it reaches the host.
    /// Unlike [`Self::RefuseRequest`], the refusal is final: the same request sent again is
    /// refused again, so its sender has to send less instead of retrying.
    RefuseOversized,
    /// A response that exceeds the bound fails the poll that read it: the ingestor reports the
    /// failure as its transient error, and the next poll reads again.
    FailPoll,
    /// A response that exceeds the bound cannot be judged: it refuses the record it answers, or the
    /// poll, with a `limit` error on the entity's error arms.
    RefuseUnjudged,
    /// A value of a payload read value by value that exceeds the bound ends the payload at that
    /// value as a decode rejection: the messages of the values before it stay sent, and nothing
    /// after it is read.
    RejectValue,
    /// What the buffer holds for an error's payload is not kept once it exceeds the bound: the
    /// error still reaches its arms, without a payload.
    OmitPayload,
    /// An incoming message or frame above the bound fails the ingestor read and ends its
    /// connection. The host reconnects on its declared retry policy.
    FailRead,
    /// An oversized frame or message ends only the session that sent it. The listener keeps
    /// serving its other peers.
    CloseSession,
    /// An incoming frame above the bound ends its connection, and the instance using the client
    /// stops at once with a typed client failure naming both sizes. It is the client's failure,
    /// never a record's, and nothing retries it.
    StopClient,
    /// A row that would create a new series beyond the bound is rejected under the emitter's
    /// message-error policy; existing series keep updating.
    RejectNewSeries,
}

/// One network wait a connector performs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeclaredWait {
    /// The wait, as the matrix names it.
    pub wait: &'static str,
    /// What ends it.
    pub bound: WaitBound,
}

/// What ends one network wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitBound {
    /// A client deadline key, declared as one of [`ClientConfigKey::DEADLINE_KEYS`].
    Key {
        key: ClientConfigKey,
        omitted: OmittedDeadline,
    },
    /// A statement clause, as a statement writes it: `ACK TIMEOUT`, a signaling protocol's
    /// `TIMEOUT`.
    Clause(&'static str),
    /// A protocol interval another client key sets, such as MQTT's `keep_alive_ms`, and how the
    /// wait follows from it, including what applies where the client leaves the key out. Unlike a
    /// [`DeadlineKey`], the key keeps its protocol's own meaning.
    ClientKey {
        key: &'static str,
        rule: &'static str,
    },
    /// A fixed physical bound that Nervix sets.
    Fixed(Duration),
    /// A node setting that bounds the wait on each node, named as its definition names it (its
    /// command-line flag without the leading dashes), and what ending the wait does, as the matrix
    /// states it. An operator chooses it when the node starts, and no statement or client key
    /// changes it; unlike a [`DeadlineKey`], it is no client's to set.
    NodeSetting {
        setting: &'static str,
        expiry: &'static str,
    },
    /// The driver's own default, which no Nervix key sets, as the matrix states it.
    Driver(&'static str),
    /// No outside system takes part: the read waits until the host cancels it, as the host does
    /// at a stop, a pause, a quiesce change or the instance's replacement.
    HostCancellation,
    /// Nothing ends the wait yet: a peer that stops answering holds it until the host stops the
    /// entity.
    Unbounded,
}

impl WaitBound {
    /// The deadline key that ends the wait, where one does.
    pub fn key(&self) -> Option<ClientConfigKey> {
        match self {
            Self::Key { key, .. } => Some(*key),
            Self::Clause(_)
            | Self::ClientKey { .. }
            | Self::Fixed(_)
            | Self::NodeSetting { .. }
            | Self::Driver(_)
            | Self::HostCancellation
            | Self::Unbounded => None,
        }
    }

    /// The node setting that ends the wait, where one does.
    pub fn node_setting(&self) -> Option<&'static str> {
        match self {
            Self::NodeSetting { setting, .. } => Some(*setting),
            Self::Key { .. }
            | Self::Clause(_)
            | Self::ClientKey { .. }
            | Self::Fixed(_)
            | Self::Driver(_)
            | Self::HostCancellation
            | Self::Unbounded => None,
        }
    }
}

/// What bounds a wait whose client leaves its deadline key out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OmittedDeadline {
    /// The client cannot leave the key out.
    Required,
    /// The wait takes this deadline.
    Default(Duration),
    /// A bound derived from another declared client value, with its omission rule.
    Derived(&'static str),
    /// Nothing bounds the wait.
    Unbounded,
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;
    use crate::{DEFAULT_CONNECT_TIMEOUT, RuntimeCapability};

    /// Waits that name every key, one of them twice and the idle one first, beside one a clause
    /// bounds.
    const KEYED: DeclaredBounds = DeclaredBounds {
        buffers: &[],
        waits: &[
            DeclaredWait {
                wait: "reading a connection",
                bound: WaitBound::Key {
                    key: ClientConfigKey::IDLE_TIMEOUT,
                    omitted: OmittedDeadline::Unbounded,
                },
            },
            DeclaredWait {
                wait: "a connection",
                bound: WaitBound::Key {
                    key: ClientConfigKey::CONNECT_TIMEOUT,
                    omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
                },
            },
            DeclaredWait {
                wait: "a request",
                bound: WaitBound::Key {
                    key: ClientConfigKey::TIMEOUT,
                    omitted: OmittedDeadline::Unbounded,
                },
            },
            DeclaredWait {
                wait: "a reconnection",
                bound: WaitBound::Key {
                    key: ClientConfigKey::CONNECT_TIMEOUT,
                    omitted: OmittedDeadline::Required,
                },
            },
            DeclaredWait {
                wait: "a pool checkout",
                bound: WaitBound::Key {
                    key: ClientConfigKey::POOL_ACQUIRE_TIMEOUT,
                    omitted: OmittedDeadline::Required,
                },
            },
            DeclaredWait {
                wait: "the handshake of an accepted connection",
                bound: WaitBound::Key {
                    key: ClientConfigKey::HANDSHAKE_TIMEOUT,
                    omitted: OmittedDeadline::Required,
                },
            },
            DeclaredWait {
                wait: "an acknowledgement",
                bound: WaitBound::Clause("ACK TIMEOUT"),
            },
        ],
        driver_limits: &[],
    };

    #[test]
    fn each_deadline_key_a_wait_names_is_listed_once_in_key_order() {
        assert_eq!(
            KEYED.deadline_keys(),
            vec![
                ClientConfigKey::TIMEOUT,
                ClientConfigKey::CONNECT_TIMEOUT,
                ClientConfigKey::HANDSHAKE_TIMEOUT,
                ClientConfigKey::IDLE_TIMEOUT,
                ClientConfigKey::POOL_ACQUIRE_TIMEOUT,
            ]
        );
    }

    #[test]
    fn waits_another_bound_ends_name_no_deadline_key() {
        const UNKEYED: DeclaredBounds = DeclaredBounds {
            buffers: &[DeclaredBuffer {
                name: BufferName::new("read_ahead"),
                owner: crate::BufferOwner::Instance,
                counting: BufferCounting::Unknown,
                holds: "messages read ahead",
                bound: BufferBound::Unbounded,
            }],
            waits: &[
                DeclaredWait {
                    wait: "the next message",
                    bound: WaitBound::Unbounded,
                },
                DeclaredWait {
                    wait: "a connection",
                    bound: WaitBound::Fixed(DEFAULT_CONNECT_TIMEOUT),
                },
                DeclaredWait {
                    wait: "an answer",
                    bound: WaitBound::Driver("500 ms"),
                },
                DeclaredWait {
                    wait: "a request head",
                    bound: WaitBound::NodeSetting {
                        setting: "public-listener-http1-request-head-timeout",
                        expiry: "closes the connection without an answer",
                    },
                },
            ],
            driver_limits: &["one request at a time"],
        };
        assert_eq!(UNKEYED.deadline_keys(), Vec::new());
    }

    #[test]
    fn each_node_setting_a_buffer_or_a_wait_names_is_listed_once() {
        const LISTENER: DeclaredBounds = DeclaredBounds {
            buffers: &[
                DeclaredBuffer {
                    name: BufferName::new("request_body"),
                    owner: crate::BufferOwner::Instance,
                    counting: BufferCounting::WithHolder,
                    holds: "a request body",
                    bound: BufferBound::Bounded {
                        capacity: BufferCapacity::NodeSetting(
                            "endpoint-http-max-request-body-bytes",
                        ),
                        overflow: BufferOverflow::RefuseOversized,
                    },
                },
                DeclaredBuffer {
                    name: BufferName::new("unresolved_requests"),
                    owner: crate::BufferOwner::Instance,
                    counting: BufferCounting::NoData,
                    holds: "unresolved requests",
                    bound: BufferBound::Bounded {
                        capacity: BufferCapacity::Setting("MODE ACK MAX"),
                        overflow: BufferOverflow::RefuseRequest,
                    },
                },
                DeclaredBuffer {
                    name: BufferName::new("read_ahead"),
                    owner: crate::BufferOwner::Instance,
                    counting: BufferCounting::Unknown,
                    holds: "frames read ahead",
                    bound: BufferBound::Unbounded,
                },
            ],
            waits: &[
                DeclaredWait {
                    wait: "a request head",
                    bound: WaitBound::NodeSetting {
                        setting: "public-listener-http1-request-head-timeout",
                        expiry: "closes the connection without an answer",
                    },
                },
                DeclaredWait {
                    wait: "a request body",
                    bound: WaitBound::NodeSetting {
                        setting: "endpoint-http-request-body-timeout",
                        expiry: "refuses the request as timed out",
                    },
                },
                DeclaredWait {
                    wait: "the rest of a request body",
                    bound: WaitBound::NodeSetting {
                        setting: "endpoint-http-request-body-timeout",
                        expiry: "refuses the request as timed out",
                    },
                },
                DeclaredWait {
                    wait: "an acknowledgement",
                    bound: WaitBound::Clause("ACK TIMEOUT"),
                },
            ],
            driver_limits: &[],
        };
        assert_eq!(
            LISTENER.node_settings(),
            BTreeSet::from([
                "endpoint-http-max-request-body-bytes",
                "endpoint-http-request-body-timeout",
                "public-listener-http1-request-head-timeout"
            ])
        );
        assert_eq!(LISTENER.deadline_keys(), Vec::new());
        assert!(
            RuntimeCapability::of_bounds(LISTENER).is_empty(),
            "a node setting is no client deadline key, so it adds no stalled-peer check"
        );
        assert_eq!(KEYED.node_settings(), BTreeSet::new());
    }

    #[test]
    fn each_named_key_is_one_stalled_peer_check_written_as_its_client_key() {
        assert_eq!(ClientConfigKey::TIMEOUT.name, "timeout_ms");
        assert_eq!(ClientConfigKey::CONNECT_TIMEOUT.name, "connect_timeout_ms");
        assert_eq!(
            ClientConfigKey::HANDSHAKE_TIMEOUT.name,
            "handshake_timeout_ms"
        );
        assert_eq!(ClientConfigKey::IDLE_TIMEOUT.name, "idle_timeout_ms");
        assert_eq!(
            ClientConfigKey::POOL_ACQUIRE_TIMEOUT.name,
            "pool_acquire_timeout_ms"
        );
        let checks: Vec<String> = RuntimeCapability::of_bounds(KEYED)
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            checks,
            vec![
                "STALLED PEER timeout_ms".to_string(),
                "STALLED PEER connect_timeout_ms".to_string(),
                "STALLED PEER handshake_timeout_ms".to_string(),
                "STALLED PEER idle_timeout_ms".to_string(),
                "STALLED PEER pool_acquire_timeout_ms".to_string()
            ]
        );
    }
}
