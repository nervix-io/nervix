//! A provisioned Kafka topic controlled by a connector test.
//!
//! Layer: test harness.
//! - **Owns.** The topic's availability and observations of attempts to check and write it.
//! - **Depends on.** The test primitives.
//! - **Must not know.** Host readiness, retries or graph state.

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_connector::{EntityVerificationError, EntityVerificationResult, MissingExternalEntity};
use nervix_primitives::sync::{Arc, blocking::Mutex};
use thiserror::Error;

#[derive(Clone, Copy, Debug)]
pub enum ProvisionedTopicState {
    Available,
    Missing,
    /// The client may not reach the topic, whether or not it exists.
    Refused,
    Unreachable,
}

/// What the fake broker answers a client that may not reach a topic with.
#[derive(Debug, Error)]
#[error("the fake broker does not let the client read topic '{topic}'")]
struct TopicAccessRefused {
    topic: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProvisionedTopicAttempts {
    pub checks: usize,
    pub writes: usize,
}

#[derive(Debug)]
struct Topic {
    state: ProvisionedTopicState,
    attempts: ProvisionedTopicAttempts,
    fail_next_write_as_missing: bool,
}

/// Clones let the scenario change the same topic the retained fake emitter is using.
#[derive(Clone, Debug)]
pub struct ProvisionedTopic {
    name: String,
    topic: Arc<Mutex<Topic>>,
}

impl ProvisionedTopic {
    pub fn new(name: String, state: ProvisionedTopicState) -> Self {
        Self {
            name,
            topic: Arc::new(Mutex::new(Topic {
                state,
                attempts: ProvisionedTopicAttempts::default(),
                fail_next_write_as_missing: false,
            })),
        }
    }

    pub(crate) fn missing_entity(&self) -> MissingExternalEntity {
        MissingExternalEntity {
            kind: "topic",
            name: self.name.clone(),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a test changes the availability of its scripted topic",
            key = "one fake provisioned topic",
            bound = "one mutex acquisition replaces the topic state"
        )
    )]
    pub fn set_state(&self, state: ProvisionedTopicState) {
        self.topic.lock().state = state;
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a test scripts the answer to one write",
            key = "one fake provisioned topic",
            bound = "one mutex acquisition arms one scripted refusal"
        )
    )]
    pub fn fail_next_write_as_missing(&self) {
        self.topic.lock().fail_next_write_as_missing = true;
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a test observes the current lookup and write counts",
            key = "one fake provisioned topic",
            bound = "one mutex acquisition copies the two counters"
        )
    )]
    pub fn attempts(&self) -> ProvisionedTopicAttempts {
        self.topic.lock().attempts
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the fake connector records one read-only lookup",
            key = "one fake provisioned topic",
            bound = "one mutex acquisition records the attempt and reads the answer"
        )
    )]
    pub(crate) fn verify(&self) -> EntityVerificationResult {
        let state = {
            let mut topic = self.topic.lock();
            topic.attempts.checks = topic
                .attempts
                .checks
                .checked_add(1)
                .assured("the test bounds the number of verification attempts");
            topic.state
        };
        match state {
            ProvisionedTopicState::Available => Ok(()),
            ProvisionedTopicState::Missing => Err(Report::new(EntityVerificationError::Missing(
                self.missing_entity(),
            ))),
            ProvisionedTopicState::Refused => Err(Report::new(TopicAccessRefused {
                topic: self.name.clone(),
            })
            .change_context(EntityVerificationError::Refused {
                kind: "topic",
                name: self.name.clone(),
            })),
            ProvisionedTopicState::Unreachable => {
                Err(Report::new(EntityVerificationError::Unavailable {
                    kind: "topic",
                    name: self.name.clone(),
                }))
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the fake connector records one write and consumes its scripted refusal",
            key = "one fake provisioned topic",
            bound = "one mutex acquisition records the attempt and takes the one-shot fault"
        )
    )]
    pub(crate) fn write_reports_missing(&self) -> bool {
        let mut topic = self.topic.lock();
        topic.attempts.writes = topic
            .attempts
            .writes
            .checked_add(1)
            .assured("the test bounds the number of writes");
        std::mem::take(&mut topic.fail_next_write_as_missing)
    }
}
