//! The retirements MQTT topic ingestor instances owe the broker sessions a preceding input left.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** Which instances of a domain's MQTT topic ingestors owe their broker session a
//!   retirement after a write of the domain's Models, the generation of the write each debt arose
//!   at, and the payment that clears one.
//! - **Depends on.** The domain schedule, its MQTT topic ingestor Models, execution units and record
//!   generations.
//! - **Must not know.** How a session is retired, which node runs an instance, or how the debts are
//!   stored or replicated.
//!
//! When an alteration changes a persistent MQTT topic ingestor's topic or quality of service, the
//! broker session each of its instances connects may still hold the subscription the preceding
//! input declared. An instance that resumed it would read the preceding topic. So every instance
//! the preceding input had owes its session a retirement before it subscribes, whichever node runs
//! it and whatever restarts in between. The debt arises with the write that changes the Models and
//! stays until the instance that paid it is recorded, a clean session or the ingestor's removal
//! makes it moot, or a later change owes it again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::collections::BTreeMap;

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{
    DomainSchedule, IngestorEntity, IngestorInput, IngestorInstances, Model, MqttIngestor,
    MqttSession, MqttTopicIngestor, NodeRef, NodeUnitRef, RecordGeneration, Unit,
};

/// The retirements the instances of one domain's MQTT topic ingestors owe their broker sessions,
/// by instance unit, each with the generation of the Models write it arose at.
///
/// An instance may owe one while its ingestor declares fewer instances: the session it left keeps
/// the preceding subscription until an instance of that index retires it.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct OwedSessionRetirements {
    #[rkyv(with = rkyv::with::AsVec)]
    units: BTreeMap<NodeUnitRef, RecordGeneration>,
}

/// Debts read back from where they are stored, one per unit.
impl FromIterator<(NodeUnitRef, RecordGeneration)> for OwedSessionRetirements {
    fn from_iter<I: IntoIterator<Item = (NodeUnitRef, RecordGeneration)>>(debts: I) -> Self {
        Self {
            units: debts.into_iter().collect(),
        }
    }
}

impl OwedSessionRetirements {
    /// Whether no instance owes a retirement.
    pub fn is_empty(&self) -> bool {
        self.units.is_empty()
    }

    /// The generation of the write the retirement `unit` owes arose at, if it owes one.
    pub fn owed(&self, unit: &NodeUnitRef) -> Option<RecordGeneration> {
        self.units.get(unit).copied()
    }

    /// Every owed retirement, by unit.
    pub fn iter(&self) -> impl Iterator<Item = (&NodeUnitRef, RecordGeneration)> {
        self.units
            .iter()
            .map(|(unit, generation)| (unit, *generation))
    }

    /// Records that `unit` paid the retirement it owed since `generation`. A debt that arose at
    /// another write stays: a payment never clears what a later change owes. Returns whether a debt
    /// was cleared.
    pub fn pay(&mut self, unit: &NodeUnitRef, generation: RecordGeneration) -> bool {
        if self.units.get(unit) != Some(&generation) {
            return false;
        }
        self.units.remove(unit);
        true
    }

    /// The debts once the domain's Models change from `preceding` to `written`, under the write of
    /// `generation`.
    ///
    /// A persistent ingestor whose topic or quality of service changed owes a retirement for every
    /// instance the preceding input had. An ingestor whose input stays the same keeps what it owes.
    /// A clean session starts every connection afresh, and an ingestor that no longer reads an MQTT
    /// topic resumes no session, so either owes nothing.
    pub fn after_models(
        &self,
        preceding: Option<&DomainSchedule>,
        written: Option<&DomainSchedule>,
        generation: RecordGeneration,
    ) -> Self {
        let mut units = BTreeMap::new();
        for (unit, owed) in &self.units {
            let Some(replacement) = written.and_then(|written| topic_input(written, &unit.node))
            else {
                continue;
            };
            if replacement.session == MqttSession::Persistent {
                units.insert(unit.clone(), *owed);
            }
        }
        let Some(written) = written else {
            return Self { units };
        };
        let Some(preceding) = preceding else {
            return Self { units };
        };
        for node in written.nodes.keys() {
            let Some(replacement) = topic_input(written, node) else {
                continue;
            };
            let Some(previous) = topic_input(preceding, node) else {
                continue;
            };
            if !previous.may_leave_subscription_for(replacement) {
                continue;
            }
            let IngestorInstances::Count(count) = previous.instances else {
                continue;
            };
            for index in 0..count.get() {
                let Ok(unit) = Unit::try_instance(index) else {
                    break;
                };
                units.insert(NodeUnitRef::new(node.clone(), unit), generation);
            }
        }
        Self { units }
    }
}

/// The MQTT topic input of the ingestor `node` in `schedule`, if it reads one.
fn topic_input<'a>(schedule: &'a DomainSchedule, node: &NodeRef) -> Option<&'a MqttTopicIngestor> {
    let scheduled = schedule.nodes.get(node)?;
    let Model::Ingestor(ingestor) = scheduled.config.as_ref() else {
        return None;
    };
    let IngestorInput::Transport(input) = &ingestor.input else {
        return None;
    };
    let IngestorEntity::Mqtt(MqttIngestor::Topic(topic)) = &input.source else {
        return None;
    };
    Some(topic)
}

#[cfg(test)]
#[path = "mqtt_session_retirement_tests.rs"]
mod tests;
