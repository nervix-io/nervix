//! Scenario-owned modes for one emitter and its record-answer substitution.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Emitter mode vocabulary, arming, clearing, queries and one-shot record answers.
//! - **Depends on.** Vocabulary emitter identities, connector outcomes and the shared test injector.
//! - **Must not know.** Connector drivers, delivery decisions, placement or metric storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns scenario-controlled emitter modes")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "the harness owns emitter mode control and observations"
    )
)]

use nervix_models::EmitterName;
use nervix_primitives::sync::{Arc, atomic::Ordering};

use super::{FaultInjection, TestPause};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EmitterFaultMode {
    Fail,
    Stall,
    UnknownRecord,
}

impl FaultInjection {
    pub fn install_fake_emitter_topic(
        &self,
        emitter: EmitterName,
        topic: nervix_connector_fake::ProvisionedTopic,
    ) {
        self.inner.fake_emitter_topics.insert(emitter, topic);
    }

    pub fn fake_emitter_topic(
        &self,
        emitter: &EmitterName,
    ) -> Option<nervix_connector_fake::ProvisionedTopic> {
        let topic = self.inner.fake_emitter_topics.get(emitter)?;
        Some(topic.clone())
    }

    /// Holds `emitter` once, just before it reserves room for its next encoding behind the data
    /// path.
    pub fn pause_emitter_encoding(&self, emitter: &str) {
        self.inner
            .emitter_encoding_pauses
            .insert(emitter.to_ascii_lowercase(), Arc::new(TestPause::default()));
    }

    pub async fn wait_for_emitter_encoding_pause(&self, emitter: &str) {
        let pause = self.emitter_encoding_pause(emitter);
        pause.wait_until_reached().await;
    }

    pub fn release_emitter_encoding_pause(&self, emitter: &str) {
        let pause = self.emitter_encoding_pause(emitter);
        pause.release();
    }

    fn emitter_encoding_pause(&self, emitter: &str) -> Arc<TestPause> {
        let Some(pause) = self
            .inner
            .emitter_encoding_pauses
            .get(&emitter.to_ascii_lowercase())
        else {
            panic!("the encoding pause of emitter '{emitter}' is not armed");
        };
        pause.value().clone()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "one scenario-owned pause of an emitter's next encoding is claimed once",
            key = "one test emitter",
            bound = "one keyed read; its guard ends before the test-controlled wait"
        )
    )]
    pub(crate) async fn pause_emitter_encoding_if_armed(&self, emitter: &EmitterName) {
        let key = emitter.as_str().to_ascii_lowercase();
        let Some(pause) = self
            .inner
            .emitter_encoding_pauses
            .get(&key)
            .map(|pause| pause.value().clone())
        else {
            return;
        };
        if pause.claimed.swap(true, Ordering::AcqRel) {
            return;
        }
        pause.reach();
        pause.wait_until_released().await;
    }

    pub fn fail_emitter(&self, emitter: &str) {
        self.inner
            .emitter_faults
            .insert(emitter.to_ascii_lowercase(), EmitterFaultMode::Fail);
    }

    pub fn stall_emitter(&self, emitter: &str) {
        self.inner
            .emitter_faults
            .insert(emitter.to_ascii_lowercase(), EmitterFaultMode::Stall);
    }

    pub fn clear_emitter_fault(&self, emitter: &str) {
        self.inner
            .emitter_faults
            .remove(&emitter.to_ascii_lowercase());
    }

    /// Replaces the next record write's answers with an identity outside that exact write.
    pub fn answer_next_emitter_with_unknown_record(&self, emitter: &str) {
        self.inner.emitter_faults.insert(
            emitter.to_ascii_lowercase(),
            EmitterFaultMode::UnknownRecord,
        );
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the scenario consumes its one-shot unknown-record answer",
            key = "one test emitter",
            bound = "one conditional keyed removal; no guard survives the synchronous operation"
        )
    )]
    pub(crate) fn received_emitter_record_outcome(
        &self,
        emitter: &EmitterName,
        records: usize,
        outcome: nervix_connector::PerRecordOutcome<nervix_connector::EmitterRecordId>,
    ) -> nervix_connector::PerRecordOutcome<nervix_connector::EmitterRecordId> {
        if records == 0 {
            return outcome;
        }
        let armed = self
            .inner
            .emitter_faults
            .remove_if(emitter.as_str(), |_, mode| {
                *mode == EmitterFaultMode::UnknownRecord
            });
        if armed.is_none() {
            return outcome;
        }
        // The substituted answer names one record: the first identity past this write's records.
        let unknown_records = [nervix_connector::EmitterRecordId::new(records)];
        let mut answer = nervix_connector::PerRecordOutcome::with_capacity(unknown_records.len());
        for record in unknown_records {
            answer.deliver(record);
        }
        answer
    }

    pub fn clear_all_emitter_faults(&self) {
        self.inner.emitter_faults.clear();
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the scenario selects one retained emitter fault mode",
            key = "one test emitter",
            bound = "one keyed read; the guard ends with the synchronous predicate"
        )
    )]
    pub(crate) fn emitter_should_fail(&self, emitter: &EmitterName) -> bool {
        self.inner
            .emitter_faults
            .get(&emitter.as_str().to_ascii_lowercase())
            .is_some_and(|mode| *mode == EmitterFaultMode::Fail)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the scenario selects one retained emitter stall mode",
            key = "one test emitter",
            bound = "one keyed read; the guard ends with the synchronous predicate"
        )
    )]
    pub(crate) fn emitter_should_stall(&self, emitter: &EmitterName) -> bool {
        self.inner
            .emitter_faults
            .get(&emitter.as_str().to_ascii_lowercase())
            .is_some_and(|mode| *mode == EmitterFaultMode::Stall)
    }
}
