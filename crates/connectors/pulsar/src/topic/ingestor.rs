//! Pulsar topic ingestor and its subscription operations.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The ingestor's resolved plan and local client preparation in `open`. On `resume`
//!   it connects, resolves assigned partition topics and joins the declared subscription as the
//!   instance's consumer. It also owns the provisioned-subscription check, the removal of an owned
//!   subscription, checked message metadata and ordered properties, broker-confirmed
//!   acknowledgements, redelivery requests and their typed outcomes, and which failures of its
//!   connection, lookups and joins the outcomes it declares make its setup's.
//! - **Depends on.** The connector contract and ingestor host handle, the shared Pulsar client
//!   builder and topic qualification, typed client entries, the recovery vocabulary,
//!   `error-stack`, Tokio and `pulsar`.
//! - **Must not know.** Runtime collectors, relays, branches, schedules, registry state, why an
//!   ingestor's subscription is removed, or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "connector host supplies validated plans")
)]
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        tls_policy,
        reason = "the Pulsar topic ingestor connects its client under its node's outward TLS \
                  policy"
    )
)]

use std::{
    borrow::Cow, collections::BTreeMap, fmt, future::Future, io, num::NonZeroUsize, time::Duration,
};

use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use futures_util::{FutureExt as _, Stream, StreamExt as _, stream::FuturesUnordered};
use meticulous::ResultExt as _;
use nervix_connector::{
    BrokerIngestorConnector, IngestMessageHeaders, IngestMessageMetadata, IngestMetadataRow,
    IngestMetadataValues, IngestRowHeaders, IngestorBatch, IngestorBatchRequest, IngestorConnector,
    IngestorError, IngestorHost, IngestorMessage, IngestorReadCancellation, IngestorResult,
    IngestorResume, client_config_value,
};
use nervix_models::{
    ClientConfigEntry, ConnectorKind, ConnectorOutcome, ExternalOutcomeDeclaration,
    ExternalPartition, ExternalPartitionRead, PulsarSubscription, PulsarSubscriptionName,
    PulsarSubscriptionOwnership, PulsarSubscriptionType, PulsarTopicName, Timestamp,
};
use nervix_primitives::time::{Instant, sleep_until, timeout_at};
use nervix_recovery::Reported as _;
use pulsar::{
    ConnectionRetryOptions as PulsarConnectionRetryOptions, Consumer as PulsarConsumer,
    ConsumerBuilder as PulsarConsumerBuilder, ConsumerOptions as PulsarConsumerOptions,
    Error as PulsarError, Pulsar, SubType as PulsarSubType, TokioExecutor,
    consumer::{InitialPosition as PulsarInitialPosition, Message as PulsarMessage},
    error::{ConnectionError as PulsarConnectionError, ConsumerError as PulsarConsumerError},
    message::proto::ServerError as PulsarServerError,
    proto::MessageIdData,
};
use thiserror::Error;
use url::Url;

use super::connection::{
    PreparedPulsarClient, PulsarClientConnection, PulsarClientError, PulsarRefusal,
};

/// The connector every failure of this ingestor names, as the vocabulary spells it.
const PULSAR: ConnectorKind = ConnectorKind::Pulsar;

#[cfg(test)]
#[path = "ingestor_metadata_tests.rs"]
mod metadata_tests;

/// The reason a broker gives when it refuses a non-durable subscribe because a durable
/// subscription of the same name exists. The broker refuses other subscribes with the same
/// `NotAllowedError`, such as one past a topic's subscription limit, so only this reason says that
/// the subscription exists.
const DURABLE_SUBSCRIPTION_EXISTS: &str = "Durable subscription with the same name already exists";

/// Why a request of a Pulsar consumer has no outcome it can rely on: the broker may or may not
/// have applied it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum PulsarUnresolvedRequest {
    /// Nothing answered within the client's operation timeout, such as while its connection is
    /// stalled or a reconnection holds the consumer back.
    #[error("the client's operation timeout passed first")]
    OperationTimeout,
    /// The connection closed before the request was answered or sent.
    #[error("the connection closed first")]
    ConnectionClosed,
    /// The consumer stopped before the request was answered or sent.
    #[error("the consumer stopped first")]
    ConsumerStopped,
}

impl PulsarUnresolvedRequest {
    /// What `error` leaves unresolved, when it says the request went unanswered rather than that
    /// the broker refused it or the client failed otherwise.
    fn of(error: &PulsarConsumerError) -> Option<Self> {
        match error {
            PulsarConsumerError::Connection(PulsarConnectionError::Io(source))
                if source.kind() == io::ErrorKind::TimedOut =>
            {
                Some(Self::OperationTimeout)
            }
            PulsarConsumerError::Connection(
                PulsarConnectionError::Disconnected
                | PulsarConnectionError::Canceled
                | PulsarConnectionError::Shutdown,
            ) => Some(Self::ConnectionClosed),
            PulsarConsumerError::Closed => Some(Self::ConsumerStopped),
            _ => None,
        }
    }
}

/// Why a Pulsar ingestor could not connect, consume, or settle a message.
#[derive(Debug, Error)]
pub enum PulsarTopicIngestorError {
    #[error("invalid {connector} client configuration", connector = ConnectorKind::Pulsar)]
    ClientConfig,
    #[error(
        "{connector} service address must use pulsar or pulsar+ssl and name a host",
        connector = ConnectorKind::Pulsar
    )]
    InvalidServiceAddress,
    /// The ingestor's client did not connect; [`super::PulsarClientError`] beneath says why.
    #[error("failed to connect {connector} client", connector = ConnectorKind::Pulsar)]
    Connect,
    #[error(
        "failed to subscribe to {connector} topic '{topic}'",
        connector = ConnectorKind::Pulsar
    )]
    Subscribe { topic: String },
    /// The broker refused a consumer of the subscription, such as one another consumer holds.
    #[error(
        "the {connector} broker refused a consumer of subscription '{subscription}' of topic \
         '{topic}' with {refusal}",
        connector = ConnectorKind::Pulsar
    )]
    SubscriptionRefused {
        subscription: PulsarSubscriptionName,
        topic: String,
        refusal: PulsarRefusal,
    },
    #[error("failed to receive a {connector} message", connector = ConnectorKind::Pulsar)]
    Receive,
    /// The broker sent a frame larger than the maximum message size it announced allows, with
    /// room for the frame's command and metadata, so the client refused it before reading it whole
    /// and ended the consumer. A new consumer receives the same message again: reading on needs the
    /// broker's limit raised or the message removed.
    #[error(
        "the {connector} broker sent a frame of {size} bytes, larger than the {max_frame_size} \
         bytes its announced maximum message size allows",
        connector = ConnectorKind::Pulsar
    )]
    FrameTooLarge { size: usize, max_frame_size: usize },
    #[error("{connector} message {position} on '{topic}' has an unsupported publish_time", connector = ConnectorKind::Pulsar, topic = .position.topic)]
    PublishTime {
        position: PulsarTopicIngestorPosition,
    },
    #[error("{connector} message {position} on '{topic}' has an unsupported event_time", connector = ConnectorKind::Pulsar, topic = .position.topic)]
    EventTime {
        position: PulsarTopicIngestorPosition,
    },
    #[error("{connector} message {position} on '{topic}' has a sequence_id outside I64", connector = ConnectorKind::Pulsar, topic = .position.topic)]
    SequenceId {
        position: PulsarTopicIngestorPosition,
    },
    #[error("{connector} consumer closed", connector = ConnectorKind::Pulsar)]
    ConsumerClosed,
    /// The broker refused an acknowledgement, so the messages it named stay unacknowledged on the
    /// subscription.
    #[error(
        "the {connector} broker refused an acknowledgement with {refusal}",
        connector = ConnectorKind::Pulsar
    )]
    AcknowledgementRefused { refusal: PulsarRefusal },
    /// The broker did not confirm an acknowledgement, so whether it applied it is unknown.
    #[error(
        "the {connector} broker did not confirm an acknowledgement: {unresolved}",
        connector = ConnectorKind::Pulsar
    )]
    AcknowledgementUnconfirmed { unresolved: PulsarUnresolvedRequest },
    /// The consumer did not confirm that it sent a redelivery request. The broker answers none,
    /// and it redelivers an unacknowledged message once the connection that delivered it is gone.
    #[error(
        "the {connector} consumer did not confirm sending a redelivery request: {unresolved}",
        connector = ConnectorKind::Pulsar
    )]
    RedeliveryRequestUnsent { unresolved: PulsarUnresolvedRequest },
    /// An acknowledgement failed in a way this ingestor does not classify; the client's error is the
    /// cause beneath.
    #[error("failed to acknowledge a {connector} message", connector = ConnectorKind::Pulsar)]
    Acknowledge,
    /// A redelivery request failed in a way this ingestor does not classify; the client's error is
    /// the cause beneath.
    #[error(
        "failed to negatively acknowledge a {connector} message",
        connector = ConnectorKind::Pulsar
    )]
    NegativelyAcknowledge,
    /// The consumer did not close; the client's error is the cause beneath.
    #[error("failed to close the {connector} consumer", connector = ConnectorKind::Pulsar)]
    Close,
    #[error(
        "{connector} batch timeout exceeds the monotonic clock range",
        connector = ConnectorKind::Pulsar
    )]
    BatchDeadline,
    /// The subscription an operator provisioned does not exist. A provisioned subscription is
    /// never created, so the ingestor reports it until the operator provisions it.
    #[error(
        "{connector} subscription '{subscription}' of topic '{topic}' does not exist",
        connector = ConnectorKind::Pulsar
    )]
    MissingSubscription {
        subscription: PulsarSubscriptionName,
        topic: String,
    },
    /// The topic does not exist, and the broker creates none in its namespace. The ingestor
    /// reports it until an operator creates it or the namespace's policy lets the broker do so.
    #[error("{connector} topic '{topic}' does not exist", connector = ConnectorKind::Pulsar)]
    MissingTopic { topic: String },
    /// The broker refused the lookup of the topic's partitions, such as for a role that may not
    /// consume from it.
    #[error(
        "the {connector} broker refused the lookup of topic '{topic}' with {refusal}",
        connector = ConnectorKind::Pulsar
    )]
    LookupRefused {
        topic: String,
        refusal: PulsarRefusal,
    },
    /// Whether a provisioned subscription exists could not be learned; the client's error is the
    /// cause beneath.
    #[error(
        "failed to verify {connector} subscription '{subscription}' of topic '{topic}'",
        connector = ConnectorKind::Pulsar
    )]
    VerifySubscription {
        subscription: PulsarSubscriptionName,
        topic: String,
    },
    /// Removing a subscription its ingestor owned failed; the cause beneath says why.
    #[error(
        "failed to remove {connector} subscription '{subscription}' of topic '{topic}'",
        connector = ConnectorKind::Pulsar
    )]
    RemoveSubscription {
        subscription: PulsarSubscriptionName,
        topic: String,
    },
    /// The consumer that removes the subscription could not join it; the client's error is the
    /// cause beneath.
    #[error("failed to join the {connector} subscription to remove it", connector = ConnectorKind::Pulsar)]
    JoinSubscription,
    /// The broker did not remove the subscription, such as while another consumer is connected
    /// to it; the client's error is the cause beneath.
    #[error("the {connector} broker did not unsubscribe the subscription", connector = ConnectorKind::Pulsar)]
    Unsubscribe,
    /// The removal did not finish within its budget, such as while the broker cannot be reached, or
    /// while a removal the broker refused had no time left to try again.
    #[error(
        "{connector} subscription removal exceeded its connection budget of {budget:?}",
        connector = ConnectorKind::Pulsar
    )]
    RemovalDeadline { budget: Duration },
}

impl PulsarTopicIngestorError {
    /// The outcome the ingestor's declared outcomes give this failure, where it is one they
    /// classify: a topic or subscription the broker does not have, and the broker's refusal of a
    /// lookup or a join.
    fn outcome(&self, declared: &[ExternalOutcomeDeclaration]) -> Option<ConnectorOutcome> {
        match self {
            Self::MissingSubscription { .. }
            | Self::MissingTopic { .. }
            | Self::FrameTooLarge { .. } => Some(ConnectorOutcome::Misconfiguration),
            Self::SubscriptionRefused { refusal, .. } | Self::LookupRefused { refusal, .. } => {
                Some(refusal.outcome(declared))
            }
            _ => None,
        }
    }

    /// What a failed receive means: a frame above what the broker announced, which ended the
    /// consumer, or another failure of the client, whose error stays beneath.
    fn receive_failure(error: PulsarError) -> Report<Self> {
        let context = match RefusedFrame::of_receive(&error) {
            Some(RefusedFrame {
                size,
                max_frame_size,
            }) => Self::FrameTooLarge {
                size,
                max_frame_size,
            },
            None => Self::Receive,
        };
        Report::new(error).change_context(context)
    }

    /// The frame whose refusal ended the consumer, when the failure is one: the next read resumes
    /// with a new consumer.
    fn refused_frame(&self) -> Option<RefusedFrame> {
        match self {
            Self::FrameTooLarge {
                size,
                max_frame_size,
            } => Some(RefusedFrame {
                size: *size,
                max_frame_size: *max_frame_size,
            }),
            _ => None,
        }
    }

    /// What a failed acknowledgement means: the refusal the broker answered with, an answer the
    /// client could not get, or a failure this ingestor does not classify, which keeps the client's
    /// error beneath it.
    fn unsettled_acknowledgement(error: PulsarConsumerError) -> Report<Self> {
        if let PulsarConsumerError::Connection(PulsarConnectionError::PulsarError(code, reason)) =
            &error
        {
            return Report::new(Self::AcknowledgementRefused {
                refusal: PulsarRefusal {
                    error: *code,
                    reason: reason.clone(),
                },
            });
        }
        if let Some(unresolved) = PulsarUnresolvedRequest::of(&error) {
            return Report::new(Self::AcknowledgementUnconfirmed { unresolved });
        }
        Report::new(error).change_context(Self::Acknowledge)
    }

    /// What a failed redelivery request means: a request the consumer could not confirm sending,
    /// or a failure this ingestor does not classify, which keeps the client's error beneath it.
    fn unsent_redelivery_request(error: PulsarConsumerError) -> Report<Self> {
        if let Some(unresolved) = PulsarUnresolvedRequest::of(&error) {
            return Report::new(Self::RedeliveryRequestUnsent { unresolved });
        }
        Report::new(error).change_context(Self::NegativelyAcknowledge)
    }
}

type PulsarTopicIngestorResult<T> = Result<T, Report<PulsarTopicIngestorError>>;

/// Whether acknowledging a Pulsar ingestor's positions waits for the broker's answer, which the
/// ingestor's acknowledgement mode decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PulsarAckReceipts {
    /// `MODE NO ACK`: acknowledging returns once the client queued the acknowledgements. A mode
    /// that holds no acknowledgement tree reads one message at a time, and waiting for the broker
    /// would add a round trip to every read.
    Unawaited,
    /// An `ACK` mode: acknowledging returns once the broker answered the acknowledgements, which
    /// is the progress the host reports for the batch.
    Awaited,
}

impl PulsarAckReceipts {
    /// Whether the client sends acknowledgements with a request id and waits for their answer.
    fn enabled(self) -> bool {
        match self {
            Self::Unawaited => false,
            Self::Awaited => true,
        }
    }
}

/// What one Pulsar ingestor subscribes with: its resolved client entries, the topic it reads, the
/// subscription it joins with who owns it and its type, the name its consumers register under, and
/// whether acknowledging waits for the broker.
pub struct PulsarTopicIngestorSettings<'a> {
    pub config: Cow<'a, [ClientConfigEntry]>,
    pub topic: &'a PulsarTopicName,
    pub subscription: PulsarSubscription,
    /// Each instance's consumer registers under this name suffixed with `-` and its instance
    /// index.
    pub consumer_name: String,
    pub ack_receipts: PulsarAckReceipts,
    pub assignment: Option<ExternalPartitionRead>,
}

impl PulsarTopicIngestorSettings<'_> {
    /// Whether both inputs read the same broker subscription. Consumer policy, declared ownership
    /// and declared type do not change that identity. Configuration is resolved by the host first;
    /// comparison opens no connection and performs no DNS lookup.
    pub fn reads_same_subscription(&self, replacement: &Self) -> PulsarTopicIngestorResult<bool> {
        let previous = self.service_url()?;
        let next = replacement.service_url()?;
        let same_host = previous.host_str().map(str::to_ascii_lowercase)
            == next.host_str().map(str::to_ascii_lowercase);
        let same_broker =
            previous.scheme() == next.scheme() && same_host && previous.port() == next.port();
        let previous_topic = super::qualified_topic(&self.config, self.topic);
        let next_topic = super::qualified_topic(&replacement.config, replacement.topic);
        Ok(same_broker
            && previous_topic == next_topic
            && self.subscription.name == replacement.subscription.name)
    }

    /// The subscription these settings declare, as removals of one subscription name it.
    pub fn owned_subscription(&self) -> PulsarOwnedSubscription {
        PulsarOwnedSubscription {
            topic: super::qualified_topic(&self.config, self.topic),
            name: self.subscription.name.clone(),
        }
    }

    fn service_url(&self) -> PulsarTopicIngestorResult<Url> {
        let addr = client_config_value(&self.config, "addr", PULSAR)
            .change_context(PulsarTopicIngestorError::ClientConfig)?;
        let mut url = Url::parse(&addr).change_context(PulsarTopicIngestorError::ClientConfig)?;
        let default_port = match url.scheme() {
            "pulsar" => 6650,
            "pulsar+ssl" => 6651,
            _ => return Err(Report::new(PulsarTopicIngestorError::InvalidServiceAddress)),
        };
        if !url.has_host() {
            return Err(Report::new(PulsarTopicIngestorError::InvalidServiceAddress));
        }
        if url.port().is_none() {
            url.set_port(Some(default_port))
                .map_err(|()| Report::new(PulsarTopicIngestorError::InvalidServiceAddress))?;
        }
        Ok(url)
    }
}

/// The resolved configuration of a Pulsar ingestor and the subscription its unit reads.
pub struct PulsarTopicIngestorPlan {
    config: Vec<ClientConfigEntry>,
    subscription: PulsarIngestorSubscription,
    assignment: Option<ExternalPartitionRead>,
}

impl PulsarTopicIngestorPlan {
    /// Converts the resolved settings to the unit's connector plan.
    pub fn new(settings: PulsarTopicIngestorSettings<'_>) -> Self {
        let PulsarTopicIngestorSettings {
            config,
            topic,
            subscription,
            consumer_name,
            ack_receipts,
            assignment,
        } = settings;
        let topic = super::qualified_topic(&config, topic);
        Self {
            config: config.into_owned(),
            subscription: PulsarIngestorSubscription {
                topic,
                subscription,
                consumer_name,
                ack_receipts,
            },
            assignment,
        }
    }
}

/// The qualified topic and subscription settings used by consumers and subscription removal.
struct PulsarIngestorSubscription {
    topic: String,
    subscription: PulsarSubscription,
    consumer_name: String,
    ack_receipts: PulsarAckReceipts,
}

impl PulsarIngestorSubscription {
    /// The consumer instance `instance_index` reads through. An instance of a provisioned
    /// subscription first checks that the subscription exists, because joining an absent one
    /// would create it. The subscription can still disappear between that check and the join, in
    /// which case the join creates it as an owned subscription's join does.
    async fn consumer(
        &self,
        client: &Pulsar<TokioExecutor>,
        assigned_topics: Option<&[String]>,
        instance_index: u64,
    ) -> PulsarTopicIngestorResult<PulsarConsumer<Vec<u8>, TokioExecutor>> {
        let consumer_name = format!("{}-{instance_index}", self.consumer_name);
        if matches!(
            self.subscription.ownership,
            PulsarSubscriptionOwnership::Provisioned
        ) {
            self.verify_provisioned(client, assigned_topics, &consumer_name)
                .await?;
        }
        let options = PulsarConsumerOptions::default()
            .with_initial_position(self.initial_position())
            .with_ack_receipt_enabled(self.ack_receipts.enabled());
        self.consumer_builder(client, assigned_topics, consumer_name, options)
            .build()
            .await
            .map_err(|error| self.join_failure(error))
    }

    /// What a failed join means: a topic or a subscription the broker does not have, any other
    /// refusal the broker answered with, or a failure this ingestor does not classify, which keeps
    /// the client's error beneath it.
    fn join_failure(&self, error: PulsarError) -> Report<PulsarTopicIngestorError> {
        if let Some(refusal) = PulsarRefusal::of_request(&error) {
            return self.refused(refusal);
        }
        Report::new(error).change_context(PulsarTopicIngestorError::Subscribe {
            topic: self.topic.clone(),
        })
    }

    /// What the broker's refusal of a join to this subscription, or of the lookup before it, says:
    /// a topic or a subscription that does not exist names it, and any other refusal stays the
    /// refusal of this subscription.
    fn refused(&self, refusal: PulsarRefusal) -> Report<PulsarTopicIngestorError> {
        let missing = match refusal.error {
            Some(PulsarServerError::TopicNotFound) => PulsarTopicIngestorError::MissingTopic {
                topic: self.topic.clone(),
            },
            Some(PulsarServerError::SubscriptionNotFound) => {
                PulsarTopicIngestorError::MissingSubscription {
                    subscription: self.subscription.name.clone(),
                    topic: self.topic.clone(),
                }
            }
            _ => {
                return Report::new(PulsarTopicIngestorError::SubscriptionRefused {
                    subscription: self.subscription.name.clone(),
                    topic: self.topic.clone(),
                    refusal,
                });
            }
        };
        // The answer stays with the failure without becoming the cause an operator reads first.
        Report::new(missing).attach(refusal)
    }

    /// The creation position shared by data consumers and the durable removal consumer.
    fn initial_position(&self) -> PulsarInitialPosition {
        match self.subscription.ownership {
            PulsarSubscriptionOwnership::Ingestor { start_at } => match start_at {
                nervix_models::IngestStartPosition::Earliest => PulsarInitialPosition::Earliest,
                nervix_models::IngestStartPosition::Latest => PulsarInitialPosition::Latest,
            },
            // The existing cursor controls a provisioned join. If it disappeared after the
            // existence check, retain the documented earliest position of that broker race.
            PulsarSubscriptionOwnership::Provisioned => PulsarInitialPosition::Earliest,
        }
    }

    /// A consumer of this ingestor's topic on its subscription, as the subscription's declared
    /// type, registered under `consumer_name`.
    fn consumer_builder(
        &self,
        client: &Pulsar<TokioExecutor>,
        assigned_topics: Option<&[String]>,
        consumer_name: String,
        options: PulsarConsumerOptions,
    ) -> PulsarConsumerBuilder<TokioExecutor> {
        let builder = client.consumer();
        let builder = match assigned_topics {
            Some(topics) => builder.with_topics(topics),
            None => builder.with_topic(self.topic.as_str()),
        };
        builder
            .with_consumer_name(consumer_name)
            .with_subscription(self.subscription.name.as_str())
            .with_subscription_type(self.subscription_type())
            .with_options(options)
    }

    /// The driver's spelling of the subscription's declared type.
    fn subscription_type(&self) -> PulsarSubType {
        match self.subscription.kind {
            PulsarSubscriptionType::Shared => PulsarSubType::Shared,
            PulsarSubscriptionType::KeyShared => PulsarSubType::KeyShared,
            PulsarSubscriptionType::Failover => PulsarSubType::Failover,
            PulsarSubscriptionType::Exclusive => PulsarSubType::Exclusive,
        }
    }

    /// Checks that the subscription an operator provisioned exists before an instance joins it.
    ///
    /// The broker refuses a non-durable subscribe while a durable subscription of the same name
    /// exists. Without one it opens a non-durable cursor of that name instead, which closing the
    /// probe removes again, so the check never creates the subscription it asks about.
    async fn verify_provisioned(
        &self,
        client: &Pulsar<TokioExecutor>,
        assigned_topics: Option<&[String]>,
        consumer_name: &str,
    ) -> PulsarTopicIngestorResult<()> {
        let options = PulsarConsumerOptions::default().durable(false);
        let probe = self
            .consumer_builder(client, assigned_topics, consumer_name.to_string(), options)
            .build::<Vec<u8>>()
            .await;
        let mut probe = match probe {
            Ok(probe) => probe,
            Err(error) => {
                if Self::refused_for_a_durable_subscription(&error) {
                    return Ok(());
                }
                // A probe the broker refuses for the ingestor's setup, such as for a topic it does
                // not have or a role that may not consume from it, says what a refused join would.
                // Any other refusal leaves the subscription unverified.
                if let Some(refusal) = PulsarRefusal::of_request(&error)
                    && refusal.outcome(PulsarTopicIngestor::KIND.external_outcomes())
                        == ConnectorOutcome::Misconfiguration
                {
                    return Err(self.refused(refusal));
                }
                return Err(Report::new(error).change_context(
                    PulsarTopicIngestorError::VerifySubscription {
                        subscription: self.subscription.name.clone(),
                        topic: self.topic.clone(),
                    },
                ));
            }
        };
        // The broker also removes a non-durable cursor once the connection that opened it closes,
        // so a probe whose close fails is gone with its connection at the latest.
        probe
            .close()
            .await
            .reported("closing the probe of a missing provisioned Pulsar subscription");
        Err(Report::new(PulsarTopicIngestorError::MissingSubscription {
            subscription: self.subscription.name.clone(),
            topic: self.topic.clone(),
        }))
    }

    /// Whether the broker refused a non-durable subscribe because a durable subscription of the
    /// same name exists.
    fn refused_for_a_durable_subscription(error: &PulsarError) -> bool {
        let Some(PulsarRefusal {
            error: Some(PulsarServerError::NotAllowedError),
            reason: Some(reason),
        }) = PulsarRefusal::of_request(error)
        else {
            return false;
        };
        reason.starts_with(DURABLE_SUBSCRIPTION_EXISTS)
    }

    /// Joins the subscription with a durable consumer and unsubscribes it.
    async fn unsubscribe(&self, client: &Pulsar<TokioExecutor>) -> Result<(), UnsubscribeFailure> {
        let consumer_name = format!("{}-removal", self.consumer_name);
        let options =
            PulsarConsumerOptions::default().with_initial_position(self.initial_position());
        let joined = self
            .consumer_builder(client, None, consumer_name, options)
            .build::<Vec<u8>>()
            .await;
        let mut consumer = match joined {
            Ok(consumer) => consumer,
            Err(error) => {
                let busy = PulsarRefusal::of_request(&error)
                    .is_some_and(|refusal| refusal.holds_only_for_now());
                let failure =
                    Report::new(error).change_context(PulsarTopicIngestorError::JoinSubscription);
                return Err(UnsubscribeFailure::of(failure, busy));
            }
        };
        let unsubscribed = consumer.unsubscribe().await;
        let Err(error) = unsubscribed else {
            return Ok(());
        };
        // A refused unsubscribe leaves this consumer joined, which would keep the subscription it
        // was asked to remove busy while its connection stays open.
        consumer
            .close()
            .await
            .reported("closing the consumer of a refused Pulsar unsubscribe");
        let refused = PulsarRefusal::of_request(&error).is_some();
        let failure = Report::new(error).change_context(PulsarTopicIngestorError::Unsubscribe);
        Err(UnsubscribeFailure::of(failure, refused))
    }
}

/// Why a removal did not unsubscribe its subscription.
enum UnsubscribeFailure {
    /// The broker answered, and it answers differently once nothing else is connected to the
    /// subscription: it refused to unsubscribe it, or to let another consumer join it for now.
    Refused(Report<PulsarTopicIngestorError>),
    /// Anything else, which another attempt would not change.
    Failed(Report<PulsarTopicIngestorError>),
}

impl UnsubscribeFailure {
    fn of(failure: Report<PulsarTopicIngestorError>, refused: bool) -> Self {
        if refused {
            Self::Refused(failure)
        } else {
            Self::Failed(failure)
        }
    }
}

/// One subscription of one topic, which several ingestors may own.
///
/// The broker address is not part of it. One broker cluster answers at several addresses, and a
/// node cannot tell which of them name the same one. Two ingestors that own a subscription of one
/// name on two clusters share the name and nothing else, and their removals run at once.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PulsarOwnedSubscription {
    topic: String,
    name: PulsarSubscriptionName,
}

/// The time one removal has, from the moment its client starts to connect, and the subscription it
/// removes.
#[derive(Debug)]
struct PulsarRemovalBudget {
    subscription: PulsarOwnedSubscription,
    budget: Duration,
    deadline: Instant,
}

impl PulsarRemovalBudget {
    /// The context a failed removal reports.
    fn failure(&self) -> PulsarTopicIngestorError {
        PulsarTopicIngestorError::RemoveSubscription {
            subscription: self.subscription.name.clone(),
            topic: self.subscription.topic.clone(),
        }
    }

    /// The failure of a removal that did not finish within its time.
    fn deadline_passed(&self) -> Report<PulsarTopicIngestorError> {
        Report::new(PulsarTopicIngestorError::RemovalDeadline {
            budget: self.budget,
        })
        .change_context(self.failure())
    }
}

/// The removal of a subscription its ingestor owned, whose client is connected.
pub struct PulsarSubscriptionRemoval {
    client: Pulsar<TokioExecutor>,
    subscription: PulsarIngestorSubscription,
    time: PulsarRemovalBudget,
}

/// What one attempt of a removal came to.
enum RemovalAttempt {
    /// The broker unsubscribed the subscription.
    Removed,
    /// The broker refused for now. The removal keeps its connection, and `refusal` is what the
    /// broker answered.
    Refused {
        removal: Box<PulsarSubscriptionRemoval>,
        refusal: Report<PulsarTopicIngestorError>,
    },
}

impl PulsarSubscriptionRemoval {
    /// Connects the client that removes an owned subscription after its ingestor stops. The
    /// driver's connection timeout covers the connection, join, unsubscribe and any second try.
    pub async fn connect(
        settings: PulsarTopicIngestorSettings<'_>,
        host: &IngestorHost,
    ) -> PulsarTopicIngestorResult<Self> {
        let budget = PulsarConnectionRetryOptions::default().connection_timeout;
        Self::connect_within(settings, budget, &host.tls_policy()).await
    }

    async fn connect_within(
        settings: PulsarTopicIngestorSettings<'_>,
        budget: Duration,
        tls_policy: &nervix_connector::OutwardTlsPolicy,
    ) -> PulsarTopicIngestorResult<Self> {
        let time = PulsarRemovalBudget {
            subscription: settings.owned_subscription(),
            budget,
            deadline: Instant::now() + budget,
        };
        let connection = PulsarClientConnection::new(&settings.config, None, tls_policy);
        let connected = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout_at(time.deadline, connection.open())
        )
        .await;
        let Ok(connected) = connected else {
            return Err(time.deadline_passed());
        };
        let client = connected
            .change_context(PulsarTopicIngestorError::Connect)
            .change_context_lazy(|| time.failure())?;
        let subscription = PulsarIngestorSubscription {
            topic: time.subscription.topic.clone(),
            subscription: settings.subscription,
            consumer_name: settings.consumer_name,
            ack_receipts: settings.ack_receipts,
        };
        Ok(Self {
            client,
            subscription,
            time,
        })
    }

    /// Removes one subscription for every ingestor that owned it, as each of `connecting` connects
    /// its client, and answers what each came to, in that order.
    ///
    /// They all connect and try at once, so a broker that does not answer one holds up no other.
    /// The broker removes a subscription with its backlog. It refuses to while another consumer is
    /// connected, which is how it refuses one of several removals of one subscription; a refused
    /// removal tries again, one at a time, once every other one has ended. The broker says who else
    /// is connected, so that holds whatever address each client reached it through. An absent
    /// subscription is created by the join and removed again.
    pub async fn remove_each<C>(connecting: Vec<C>) -> Vec<PulsarTopicIngestorResult<()>>
    where
        C: Future<Output = PulsarTopicIngestorResult<Self>>,
    {
        let alone = connecting.len() == 1;
        let mut attempts = connecting
            .into_iter()
            .enumerate()
            .map(|(index, connecting)| async move {
                let attempt = async { connecting.await?.attempt().await }.await;
                (index, attempt)
            })
            .collect::<FuturesUnordered<_>>();
        let mut ended = Vec::new();
        let mut refused = Vec::new();
        while let Some((index, attempt)) = attempts.next().await {
            nervix_primitives::task::consume_budget().await;
            match attempt {
                Ok(RemovalAttempt::Removed) => ended.push((index, Ok(()))),
                Ok(RemovalAttempt::Refused { removal, refusal }) => {
                    refused.push((index, removal, refusal));
                }
                Err(failure) => ended.push((index, Err(failure))),
            }
        }
        // Every other removal has ended, and with it whatever the broker refused for, unless it is a
        // consumer of someone else's.
        refused.sort_by_key(|(index, ..)| *index);
        for (index, removal, refusal) in refused {
            nervix_primitives::task::consume_budget().await;
            let tried_again = if alone {
                Err(refusal.change_context(removal.time.failure()))
            } else {
                removal.attempt_again().await
            };
            ended.push((index, tried_again));
        }
        ended.sort_by_key(|(index, _)| *index);
        ended.into_iter().map(|(_, outcome)| outcome).collect()
    }

    /// Joins the subscription with a durable consumer and unsubscribes it, within what is left of
    /// this removal's time.
    async fn attempt(self) -> PulsarTopicIngestorResult<RemovalAttempt> {
        let attempted = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout_at(
                self.time.deadline,
                self.subscription.unsubscribe(&self.client),
            )
        )
        .await;
        let Ok(attempted) = attempted else {
            return Err(self.time.deadline_passed());
        };
        match attempted {
            Ok(()) => Ok(RemovalAttempt::Removed),
            Err(UnsubscribeFailure::Refused(refusal)) => Ok(RemovalAttempt::Refused {
                removal: Box::new(self),
                refusal,
            }),
            Err(UnsubscribeFailure::Failed(failure)) => {
                Err(failure.change_context(self.time.failure()))
            }
        }
    }

    /// The last attempt of a removal the broker refused: a refusal now is its failure.
    async fn attempt_again(self) -> PulsarTopicIngestorResult<()> {
        match self.attempt().await? {
            RemovalAttempt::Removed => Ok(()),
            RemovalAttempt::Refused { removal, refusal } => {
                Err(refusal.change_context(removal.time.failure()))
            }
        }
    }
}

/// The message one acknowledgement or negative acknowledgement settles: the topic it arrived on,
/// which a partitioned subscription routes by, and its Pulsar message id.
#[derive(Debug, Clone)]
pub struct PulsarTopicIngestorPosition {
    topic: String,
    message_id: MessageIdData,
}

impl PulsarTopicIngestorPosition {
    /// A child consumer's topic carries its native coordinate when the broker omits it from
    /// MessageIdData. Keep the acknowledgement identity exactly as the driver received it.
    fn partition(&self) -> i32 {
        if let Some(index) = self.message_id.partition
            && index >= 0
        {
            return index;
        }
        let Some((_, index)) = self.topic.rsplit_once("-partition-") else {
            return -1;
        };
        match index.parse::<i32>() {
            Ok(index) if index >= 0 => index,
            _ => -1,
        }
    }
}

impl fmt::Display for PulsarTopicIngestorPosition {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let id = &self.message_id;
        write!(
            formatter,
            "{}:{}:{}",
            id.ledger_id,
            id.entry_id,
            id.partition.unwrap_or(-1)
        )?;
        if let Some(batch_index) = id.batch_index {
            write!(formatter, ":{batch_index}")?;
        }
        Ok(())
    }
}

/// The ordered properties a received message lends as ingest headers.
pub struct PulsarMessageProperties {
    properties: Vec<pulsar::proto::KeyValue>,
}

impl IngestMessageHeaders for PulsarMessageProperties {
    fn visit(&self, visit: &mut dyn FnMut(&str, &str)) {
        for property in &self.properties {
            visit(&property.key, &property.value);
        }
    }
}

/// Metadata validated once when a driver delivery crosses into the connector.
struct PulsarReceivedMetadata {
    publish_time: Timestamp,
    event_time: Option<Timestamp>,
    key: Option<String>,
    ordering_key: Option<Vec<u8>>,
    producer_name: String,
    sequence_id: i64,
    redelivery_count: i64,
}

/// A validated message, retaining its exact broker position for settlement.
pub struct PulsarTopicIngestorMessage {
    payload: Vec<u8>,
    properties: PulsarMessageProperties,
    position: PulsarTopicIngestorPosition,
    metadata: PulsarReceivedMetadata,
}

impl TryFrom<PulsarMessage<Vec<u8>>> for PulsarTopicIngestorMessage {
    type Error = Report<PulsarTopicIngestorError>;

    fn try_from(message: PulsarMessage<Vec<u8>>) -> Result<Self, Self::Error> {
        // CommandMessage defines an omitted redelivery_count as zero.
        let redelivery_count = i64::from(message.redelivery_count().unwrap_or(0));
        let position = PulsarTopicIngestorPosition {
            topic: message.topic,
            message_id: message.message_id.id,
        };
        let raw = message.payload.metadata;
        let publish_time = Timestamp::from_unix_nanos(0)
            .checked_add(Duration::from_millis(raw.publish_time))
            .change_context_lazy(|| PulsarTopicIngestorError::PublishTime {
                position: position.clone(),
            })?;
        let event_time = match raw.event_time {
            Some(millis) => {
                let instant = Timestamp::from_unix_nanos(0)
                    .checked_add(Duration::from_millis(millis))
                    .change_context_lazy(|| PulsarTopicIngestorError::EventTime {
                        position: position.clone(),
                    })?;
                Some(instant)
            }
            None => None,
        };
        let sequence_id = i64::try_from(raw.sequence_id).change_context_lazy(|| {
            PulsarTopicIngestorError::SequenceId {
                position: position.clone(),
            }
        })?;
        Ok(Self {
            payload: message.payload.data,
            properties: PulsarMessageProperties {
                properties: raw.properties,
            },
            position,
            metadata: PulsarReceivedMetadata {
                publish_time,
                event_time,
                key: raw.partition_key,
                ordering_key: raw.ordering_key,
                producer_name: raw.producer_name,
                sequence_id,
                redelivery_count,
            },
        })
    }
}

impl IngestMessageMetadata for PulsarTopicIngestorMessage {
    fn payload_bytes(&self) -> usize {
        nervix_connector::IngestorMessage::payload(self).len()
    }

    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        values.string(&self.position.topic);
        values.rendered(&self.position);
        values.datetime(self.metadata.publish_time);
        match self.metadata.event_time {
            Some(instant) => values.datetime(instant),
            None => values.absent(),
        }
        match &self.metadata.key {
            Some(key) => values.string(key),
            None => values.absent(),
        }
        match &self.metadata.ordering_key {
            Some(key) => values.bytes(key),
            None => values.absent(),
        }
        values.string(&self.metadata.producer_name);
        values.i64(self.metadata.sequence_id);
        values.i64(self.metadata.redelivery_count);
        values.deferred(nervix_models::IngestorMetadataType::I32, &|values| {
            values.i32(self.position.partition());
        });
    }
}

impl IngestorMessage for PulsarTopicIngestorMessage {
    type Position = PulsarTopicIngestorPosition;

    fn payload(&self) -> &[u8] {
        &self.payload
    }
    fn position(&self) -> &Self::Position {
        &self.position
    }
    fn headers(&self) -> &dyn IngestMessageHeaders {
        &self.properties
    }
    fn metadata(&self) -> IngestMetadataRow<'_> {
        IngestMetadataRow {
            fields: self,
            headers: IngestRowHeaders::Borrowed(&self.properties),
            position: None,
        }
    }
}

/// One Pulsar ingestor instance and the transport it acquires on resume.
pub struct PulsarTopicIngestor {
    subscription: PulsarIngestorSubscription,
    instance_index: u64,
    connection: PulsarIngestorConnection,
    /// The subscription consumer, or why the ingestor holds none. Suspending it leaves the client
    /// and its selected topics ready for the next join.
    consumer: PulsarConsumerSlot,
    pending_read_error: Option<Report<PulsarTopicIngestorError>>,
}

/// The subscription consumer of an ingestor, or why it holds none.
enum PulsarConsumerSlot {
    /// None: the ingestor has not joined yet, or suspension or a failure took its consumer away.
    Empty,
    /// The consumer the ingestor reads and settles through, boxed because a join is rare and the
    /// consumer is much larger than the slot's other states.
    Joined(Box<PulsarConsumer<Vec<u8>, TokioExecutor>>),
    /// A frame the broker sent above its announced maximum stopped the consumer, and with it the
    /// connection that delivered every message the ingestor has not acknowledged, which the broker
    /// therefore delivers again to the next consumer.
    Refused(RefusedFrame),
}

/// A frame the client refused from its length, larger than the broker's announced maximum message
/// size and the room it allows a frame's command and metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RefusedFrame {
    size: usize,
    max_frame_size: usize,
}

impl RefusedFrame {
    /// The refused frame a failed receive names, when its connection refused one.
    fn of_receive(error: &PulsarError) -> Option<Self> {
        match error {
            PulsarError::Connection(PulsarConnectionError::FrameTooLarge {
                size,
                max_frame_size,
            }) => Some(Self {
                size: *size,
                max_frame_size: *max_frame_size,
            }),
            _ => None,
        }
    }

    /// The frame whose refusal stopped a consumer, among what the consumer still holds: the
    /// messages it took in before the refusal, then the refusal. Takes only what `held` already
    /// holds, up to the refusal, and never waits for more.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "polls, without waiting, the queue of a stopped consumer: the external \
                      Pulsar driver's consumer, whose implementation belongs to the driver, or a \
                      scripted stream in its tests"
        )
    )]
    async fn among<T>(
        held: &mut (impl Stream<Item = Result<T, PulsarError>> + Unpin),
    ) -> Option<Self> {
        // Each turn takes one item the queue already holds; the first that finds it empty or ended
        // ends the drain without waiting.
        while let Some(Some(item)) = held.next().now_or_never() {
            nervix_primitives::task::consume_budget().await;
            if let Err(error) = item
                && let Some(frame) = Self::of_receive(&error)
            {
                return Some(frame);
            }
        }
        None
    }

    /// The refused frame a consumer's failed request names, when it names one: a request that
    /// found its connection stopped by a refused frame fails with that refusal.
    fn of_request(error: &PulsarConsumerError) -> Option<Self> {
        match error {
            PulsarConsumerError::Connection(PulsarConnectionError::FrameTooLarge {
                size,
                max_frame_size,
            }) => Some(Self {
                size: *size,
                max_frame_size: *max_frame_size,
            }),
            _ => None,
        }
    }

    /// The failure an operation of the consumer this frame stopped reports, as its read did.
    fn failure(self) -> Report<PulsarTopicIngestorError> {
        PulsarTopicIngestorError::receive_failure(PulsarError::Connection(
            PulsarConnectionError::FrameTooLarge {
                size: self.size,
                max_frame_size: self.max_frame_size,
            },
        ))
    }
}

/// A prepared client, a unit with no assigned topics, or a connected client that retains its
/// partition selection across consumer suspension and resume.
enum PulsarIngestorConnection {
    Prepared {
        client: PreparedPulsarClient,
        assignment: Option<ExternalPartitionRead>,
    },
    Idle,
    Connected {
        client: Pulsar<TokioExecutor>,
        /// Absent when the consumer reads the whole topic.
        assigned_topics: Option<Vec<String>>,
    },
}

impl PulsarIngestorConnection {
    /// What a failed lookup of `topic`'s partitions means: a topic the broker does not have, the
    /// broker's refusal of the lookup, or a failure this ingestor does not classify, which keeps
    /// the client's error beneath it.
    fn lookup_failure(error: PulsarError, topic: &str) -> Report<PulsarTopicIngestorError> {
        let Some(refusal) = PulsarRefusal::of_request(&error) else {
            return Report::new(error).change_context(PulsarTopicIngestorError::Subscribe {
                topic: topic.to_owned(),
            });
        };
        if refusal.error == Some(PulsarServerError::TopicNotFound) {
            return Report::new(PulsarTopicIngestorError::MissingTopic {
                topic: topic.to_owned(),
            })
            .attach(refusal);
        }
        Report::new(PulsarTopicIngestorError::LookupRefused {
            topic: topic.to_owned(),
            refusal,
        })
    }

    async fn connect(
        prepared: &PreparedPulsarClient,
        topic: &str,
        assignment: Option<ExternalPartitionRead>,
        instance_index: u64,
    ) -> PulsarTopicIngestorResult<Self> {
        let client = prepared
            .open()
            .await
            .change_context(PulsarTopicIngestorError::Connect)?;
        let assigned_topics = if let Some(assignment) = assignment {
            let topics = client
                .lookup_partitioned_topic(topic.to_owned())
                .await
                .map_err(|error| Self::lookup_failure(error, topic))?;
            let mut assigned = Vec::new();
            for (index, (topic, _)) in topics.into_iter().enumerate() {
                let index =
                    u32::try_from(index).verified("the driver enumerates a u32 partition count");
                if assignment.contains(instance_index, ExternalPartition::new(index)) {
                    assigned.push(topic);
                }
            }
            if assigned.is_empty() {
                return Ok(Self::Idle);
            }
            Some(assigned)
        } else {
            None
        };
        Ok(Self::Connected {
            client,
            assigned_topics,
        })
    }
}

impl PulsarTopicIngestor {
    fn prepare(
        plan: PulsarTopicIngestorPlan,
        tls_policy: &nervix_connector::OutwardTlsPolicy,
        instance_index: u64,
        operation_timeout: Option<Duration>,
    ) -> IngestorResult<Self> {
        let connector = PULSAR.keyword();
        let client = PulsarClientConnection::new(&plan.config, operation_timeout, tls_policy)
            .prepare()
            .change_context(IngestorError::Open { connector })?;
        Ok(Self {
            subscription: plan.subscription,
            instance_index,
            connection: PulsarIngestorConnection::Prepared {
                client,
                assignment: plan.assignment,
            },
            consumer: PulsarConsumerSlot::Empty,
            pending_read_error: None,
        })
    }

    /// Closes the consumer, after taking off its receive queue every message already in it.
    ///
    /// The driver's engine hands each message the broker delivers into a bounded receive queue and
    /// answers a close only after that hand-over, so a queue the ingestor stopped reading, such as
    /// while a payload waited for a data-path permit, would hold the close forever. The
    /// messages taken off here were never taken in or acknowledged, so the subscription delivers
    /// them again to whoever reads it next. A close that fails keeps the client's error beneath
    /// it, and the ingestor holds no consumer either way, so the next resume joins again.
    async fn close_consumer(&mut self) -> PulsarTopicIngestorResult<()> {
        let PulsarConsumerSlot::Joined(mut consumer) =
            std::mem::replace(&mut self.consumer, PulsarConsumerSlot::Empty)
        else {
            return Ok(());
        };
        // Each turn takes one message the queue already holds; the first that finds it empty ends
        // the drain without waiting.
        while let Some(Some(_unread)) = consumer.next().now_or_never() {
            nervix_primitives::task::consume_budget().await;
        }
        consumer
            .close()
            .await
            .change_context(PulsarTopicIngestorError::Close)
    }

    /// The refused frame behind a failed request of the joined consumer, when one stopped it, which
    /// leaves the ingestor without the consumer. The request names the refusal when its connection
    /// stopped first; a consumer whose engine stopped first answers it as closed.
    async fn refused_frame_behind(&mut self, error: &PulsarConsumerError) -> Option<RefusedFrame> {
        let refused = match RefusedFrame::of_request(error) {
            Some(refused) => refused,
            None if matches!(error, PulsarConsumerError::Closed) => {
                return self.refused_frame_of_stopped_consumer().await;
            }
            None => return None,
        };
        self.consumer = PulsarConsumerSlot::Refused(refused);
        Some(refused)
    }

    /// The frame whose refusal stopped the joined consumer, when one did. A consumer whose engine
    /// stopped keeps its last error behind the messages the host has not taken. Those were never
    /// taken in or acknowledged, so the subscription delivers them again, and taking them off here
    /// loses none. Only call it once an operation found the consumer stopped.
    async fn refused_frame_of_stopped_consumer(&mut self) -> Option<RefusedFrame> {
        let PulsarConsumerSlot::Joined(consumer) = &mut self.consumer else {
            return None;
        };
        // A stopped consumer's queue only ends, so taking what it holds finds its last error.
        let refused = RefusedFrame::among(consumer).await?;
        self.consumer = PulsarConsumerSlot::Refused(refused);
        Some(refused)
    }
}

/// A failed resume, which the outcomes the ingestor declares classify: its setup's where the broker
/// refused the client's credential or a lookup or join for its topic, or does not have its topic
/// or subscription, and transient otherwise.
fn resume_failure(failure: Report<PulsarTopicIngestorError>) -> Report<IngestorError> {
    let connector = PULSAR.keyword();
    classified_failure(failure, IngestorError::Resume { connector })
}

/// A failed read, classified as [`resume_failure`] classifies a resume: its setup's where the broker
/// sent a frame above what it announced, and transient otherwise.
fn read_failure(failure: Report<PulsarTopicIngestorError>) -> Report<IngestorError> {
    let connector = PULSAR.keyword();
    classified_failure(failure, IngestorError::Read { connector })
}

/// `failure` beneath the misconfiguration of the ingestor's setup where the outcomes it declares
/// say the setup prevents the operation, and beneath `operation` otherwise.
fn classified_failure(
    failure: Report<PulsarTopicIngestorError>,
    operation: IngestorError,
) -> Report<IngestorError> {
    let connector = PULSAR.keyword();
    let declared = PulsarTopicIngestor::KIND.external_outcomes();
    let misconfigured = failure.frames().any(|frame| {
        let outcome = match frame.downcast_ref::<PulsarTopicIngestorError>() {
            Some(error) => error.outcome(declared),
            None => frame
                .downcast_ref::<PulsarClientError>()
                .map(|error| error.outcome(declared)),
        };
        outcome == Some(ConnectorOutcome::Misconfiguration)
    });
    let context = if misconfigured {
        IngestorError::Misconfigured { connector }
    } else {
        operation
    };
    failure.change_context(context)
}

#[async_trait]
impl IngestorConnector for PulsarTopicIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Pulsar(nervix_models::PulsarIngestorEntity::Topic);

    type Plan = PulsarTopicIngestorPlan;

    /// Prepares the client from the resolved settings. The host connects and joins the subscription
    /// when it resumes the installed ingestor.
    fn open(
        plan: Self::Plan,
        host: &IngestorHost,
        instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        std::future::ready(Self::prepare(
            plan,
            &host.tls_policy(),
            instance_index,
            None,
        ))
    }

    fn needs_resume(&mut self) -> bool {
        match &self.connection {
            PulsarIngestorConnection::Prepared { .. } => true,
            PulsarIngestorConnection::Idle => false,
            PulsarIngestorConnection::Connected { .. } => {
                !matches!(self.consumer, PulsarConsumerSlot::Joined(_))
            }
        }
    }

    /// Suspension disconnects the consumer, and the durable subscription redelivers what it held
    /// unacknowledged.
    async fn suspend(&mut self) -> IngestorResult<()> {
        let connector = PULSAR.keyword();
        self.close_consumer()
            .await
            .change_context(IngestorError::Suspend { connector })
    }

    async fn resume(&mut self, _host: &IngestorHost) -> IngestorResult<IngestorResume> {
        if let PulsarIngestorConnection::Prepared { client, assignment } = &self.connection {
            self.connection = PulsarIngestorConnection::connect(
                client,
                &self.subscription.topic,
                *assignment,
                self.instance_index,
            )
            .await
            .map_err(resume_failure)?;
        }
        if let PulsarIngestorConnection::Connected {
            client,
            assigned_topics,
        } = &self.connection
            && !matches!(self.consumer, PulsarConsumerSlot::Joined(_))
        {
            let subscribed = self
                .subscription
                .consumer(client, assigned_topics.as_deref(), self.instance_index)
                .await
                .map_err(resume_failure)?;
            self.consumer = PulsarConsumerSlot::Joined(Box::new(subscribed));
        }
        Ok(IngestorResume::Ready)
    }

    async fn close(&mut self) -> IngestorResult<()> {
        let connector = PULSAR.keyword();
        self.close_consumer()
            .await
            .change_context(IngestorError::Close { connector })
    }
}

#[async_trait]
impl BrokerIngestorConnector for PulsarTopicIngestor {
    type Message = PulsarTopicIngestorMessage;
    type Position = PulsarTopicIngestorPosition;

    async fn next_batch(
        &mut self,
        _host: &IngestorHost,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        let connector = PULSAR.keyword();
        if let PulsarIngestorConnection::Idle = self.connection {
            return Ok(
                match cancellation
                    .unless_cancelled(nervix_primitives::expect_lint!(nervix::undeclared_timer, "An unassigned unit wakes to return an empty batch. The host can announce a partition assignment. https://app.clickup.com/t/86bd9gv0y", nervix_primitives::time::sleep(
                        request.batch_timeout.unwrap_or_else(|| {
                            pulsar::OperationRetryOptions::default().operation_timeout
                        }),
                    )))
                    .await
                {
                    Some(()) => IngestorBatch::Messages(Vec::new()),
                    None => IngestorBatch::Interrupted {
                        gathered: Vec::new(),
                    },
                },
            );
        }
        if self.pending_read_error.is_some() && cancellation.is_cancelled() {
            return Ok(IngestorBatch::Interrupted {
                gathered: Vec::new(),
            });
        }
        if let Some(error) = self.pending_read_error.take() {
            if let Some(refused) = error.current_context().refused_frame() {
                self.consumer = PulsarConsumerSlot::Refused(refused);
            }
            return Err(read_failure(error));
        }
        let PulsarConsumerSlot::Joined(consumer) = &mut self.consumer else {
            return Ok(IngestorBatch::ResumeRequired);
        };
        let Some(first) = cancellation.unless_cancelled(consumer.next()).await else {
            return Ok(IngestorBatch::Interrupted {
                gathered: Vec::new(),
            });
        };
        let first = match first {
            Some(Ok(message)) => message,
            Some(Err(error)) => {
                let failure = PulsarTopicIngestorError::receive_failure(error);
                if let Some(refused) = failure.current_context().refused_frame() {
                    self.consumer = PulsarConsumerSlot::Refused(refused);
                }
                return Err(read_failure(failure));
            }
            None => {
                self.consumer = PulsarConsumerSlot::Empty;
                return Err(Report::new(PulsarTopicIngestorError::ConsumerClosed)
                    .change_context(IngestorError::Read { connector }));
            }
        };
        let mut messages = Vec::with_capacity(request.max_messages.get());
        messages.push(
            PulsarTopicIngestorMessage::try_from(first)
                .change_context(IngestorError::Read { connector })?,
        );
        if request.max_messages == NonZeroUsize::MIN {
            return Ok(IngestorBatch::Messages(messages));
        }
        let Some(batch_timeout) = request.batch_timeout else {
            return Ok(IngestorBatch::Messages(messages));
        };
        let Some(deadline) = Instant::now().checked_add(batch_timeout) else {
            return Err(Report::new(PulsarTopicIngestorError::BatchDeadline)
                .change_context(IngestorError::Read { connector }));
        };
        while messages.len() < request.max_messages.get() {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                _ = nervix_primitives::declare_timer!(cadence, "Batch gather window", sleep_until(deadline)) => break,
                next = consumer.next() => {
                    match next {
                        Some(Ok(message)) => match PulsarTopicIngestorMessage::try_from(message) {
                            Ok(message) => messages.push(message),
                            Err(error) => {
                                self.pending_read_error = Some(error);
                                break;
                            }
                        },
                        Some(Err(error)) => {
                            let failure = PulsarTopicIngestorError::receive_failure(error);
                            self.pending_read_error = Some(failure);
                            break;
                        }
                        None => break,
                    }
                }
                () = cancellation.cancelled() => {
                    return Ok(IngestorBatch::Interrupted { gathered: messages });
                }
            }
        }
        Ok(IngestorBatch::Messages(messages))
    }

    /// The positions of each topic are acknowledged in one command. Under an `ACK` mode
    /// acknowledging returns once the broker answered every one of them, within the client's
    /// operation timeout; under `MODE NO ACK`, once the client queued them. A consumer that a
    /// refused frame stopped cannot acknowledge, and the refusal is what the failure reports.
    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        let connector = PULSAR.keyword();
        let mut by_topic: BTreeMap<&str, Vec<MessageIdData>> = BTreeMap::new();
        for position in positions {
            by_topic
                .entry(position.topic.as_str())
                .or_default()
                .push(position.message_id.clone());
        }
        for (topic, message_ids) in by_topic {
            nervix_primitives::task::consume_budget().await;
            let consumer = match &mut self.consumer {
                PulsarConsumerSlot::Joined(consumer) => consumer,
                PulsarConsumerSlot::Refused(refused) => {
                    return Err(classified_failure(
                        refused.failure(),
                        IngestorError::Acknowledge { connector },
                    ));
                }
                PulsarConsumerSlot::Empty => {
                    return Err(Report::new(PulsarTopicIngestorError::ConsumerClosed)
                        .change_context(IngestorError::Acknowledge { connector }));
                }
            };
            let Err(error) = consumer.ack_with_ids(topic, message_ids).await else {
                continue;
            };
            if let Some(refused) = self.refused_frame_behind(&error).await {
                return Err(classified_failure(
                    refused.failure(),
                    IngestorError::Acknowledge { connector },
                ));
            }
            return Err(PulsarTopicIngestorError::unsettled_acknowledgement(error)
                .change_context(IngestorError::Acknowledge { connector }));
        }
        Ok(())
    }

    /// A rejected message is negatively acknowledged, which asks the broker to redeliver it. A
    /// `FAILOVER` or `EXCLUSIVE` subscription takes no message of its own back: the broker rewinds
    /// the consumer to what it has not acknowledged, so what follows the message comes again too.
    /// Rejecting returns once the consumer sent the request; the broker does not answer it. A
    /// refused frame that stopped the consumer closed the connection that delivered the messages,
    /// so the broker delivers them again without a request.
    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        let connector = PULSAR.keyword();
        for position in positions {
            nervix_primitives::task::consume_budget().await;
            let consumer = match &mut self.consumer {
                PulsarConsumerSlot::Joined(consumer) => consumer,
                PulsarConsumerSlot::Refused(_) => return Ok(()),
                PulsarConsumerSlot::Empty => {
                    return Err(Report::new(PulsarTopicIngestorError::ConsumerClosed)
                        .change_context(IngestorError::Reject { connector }));
                }
            };
            let Err(error) = consumer
                .nack_with_id(&position.topic, position.message_id.clone())
                .await
            else {
                continue;
            };
            if self.refused_frame_behind(&error).await.is_some() {
                return Ok(());
            }
            return Err(PulsarTopicIngestorError::unsent_redelivery_request(error)
                .change_context(IngestorError::Reject { connector }));
        }
        Ok(())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "ingestor_tests.rs"]
mod settlement_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "ingestor_subscription_tests.rs"]
mod subscription_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use pulsar::proto::KeyValue;

    use super::*;

    /// PULSAR TOPIC ingestors declare ordered repeats with exact names: a message's properties
    /// are visited in the order the message carries them, a repeated name once for each of its
    /// values, and names that differ in letter case stay two names.
    #[test]
    fn properties_are_visited_in_the_order_carried_with_every_repeat() {
        let mut properties = Vec::new();
        for (key, value) in [
            ("trace", "a"),
            ("Tenant", "x"),
            ("trace", "b"),
            ("tenant", "y"),
        ] {
            properties.push(KeyValue {
                key: key.to_string(),
                value: value.to_string(),
            });
        }
        let headers = PulsarMessageProperties { properties };
        let mut visited = Vec::new();
        headers.visit(&mut |name, value| visited.push(format!("{name}={value}")));
        assert_eq!(visited, ["trace=a", "Tenant=x", "trace=b", "tenant=y"]);
    }
}
