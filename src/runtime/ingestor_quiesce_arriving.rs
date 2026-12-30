//! What intake does with an answer read value by value as it arrives, decided before any of its
//! body is read.
//!
//! Layer: data plane.
//! - **Owns.** The quiesce decision an arriving answer takes before its body is read: stream it,
//!   read it whole for a pause that retains payloads, or drop or reject it and count it.
//! - **Depends on.** The ingestor's quiesce control and its handling of input while quiesced.
//! - **Must not know.** Transports, decoding, or how the host reads the answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the arriving answer's quiesce decision"),
    nervix::context(
        recurring,
        reason = "the ingestor host decides on each arriving answer a paced poll returns"
    )
)]

use super::*;

/// What intake does with an answer read value by value as it arrives, decided before any of its
/// body is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ArrivingQuiesceIntake {
    /// The answer is decoded as it arrives, and its messages dispatch as they are decoded.
    Stream,
    /// A pause that retains payloads holds the answer: it is read whole, at most `max_size`
    /// bytes, the most its buffer ever holds, and then retained like any payload. An answer
    /// larger than that could never be retained, so it is dropped and counted.
    Retain { max_size: usize },
    /// The answer was dropped and counted.
    Dropped,
    /// The answer was rejected and counted.
    Rejected,
}

impl IngestorQuiesceControl {
    /// What intake does with an answer that arrives as it is read, under `decided`, the decision in
    /// effect before its body is read. A suspension lets an answer that met it in flight stream, as
    /// it lets a payload in hand dispatch; a pause that drops, sheds or rejects drops or rejects
    /// the answer and counts it, as it would the answer read whole.
    pub(in crate::runtime) fn arriving_intake(
        &self,
        decided: &IngestorQuiesceObservation,
    ) -> ArrivingQuiesceIntake {
        let IngestorQuiesceDecision::Quiesced { handling, .. } = decided.publication.decision
        else {
            return ArrivingQuiesceIntake::Stream;
        };
        match handling {
            IngestorQuiesceHandling::Suspend => {
                // Never let an arriving answer jump ahead of records an earlier pause still
                // retains while replay is paused.
                if self.retains_payloads() {
                    return match IngestorQuiesceHandling::declared_by(
                        &decided.publication.modes.active,
                    ) {
                        IngestorQuiesceHandling::Buffer { max_size, .. }
                        | IngestorQuiesceHandling::EndpointBuffer { max_size, .. } => {
                            ArrivingQuiesceIntake::Retain { max_size }
                        }
                        IngestorQuiesceHandling::Reject { .. } => {
                            self.record_rejected(1);
                            ArrivingQuiesceIntake::Rejected
                        }
                        _ => {
                            self.record_dropped(1);
                            ArrivingQuiesceIntake::Dropped
                        }
                    };
                }
                ArrivingQuiesceIntake::Stream
            }
            IngestorQuiesceHandling::SuspendAndShed
            | IngestorQuiesceHandling::Shed { .. }
            | IngestorQuiesceHandling::Drop => {
                self.record_dropped(1);
                ArrivingQuiesceIntake::Dropped
            }
            IngestorQuiesceHandling::Reject { .. } => {
                self.record_rejected(1);
                ArrivingQuiesceIntake::Rejected
            }
            IngestorQuiesceHandling::Buffer { max_size, .. }
            | IngestorQuiesceHandling::EndpointBuffer { max_size, .. } => {
                ArrivingQuiesceIntake::Retain { max_size }
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{IngestQuiesceMode, IngestQuiesceOverflow};

    use super::*;
    use crate::runtime::{
        Runtime,
        test_fixtures::{domain, named, test_ingestor_quiesce_control},
    };

    #[test]
    fn an_arriving_answer_streams_unless_a_pause_retains_or_drops_it_before_its_body_is_read() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let ingestor = named("feed_reader");
        let buffering = test_ingestor_quiesce_control(
            &runtime,
            &domain,
            &ingestor,
            IngestQuiesceMode::Buffer {
                max_size: "128B".to_string(),
                overflow: IngestQuiesceOverflow::DropNewest,
            },
        );
        let arriving =
            |control: &IngestorQuiesceControl| control.arriving_intake(&control.observation());
        assert_eq!(arriving(&buffering), ArrivingQuiesceIntake::Stream);
        buffering.engage(IngestorQuiesceCause::EntityHold);
        assert_eq!(
            arriving(&buffering),
            ArrivingQuiesceIntake::Retain { max_size: 128 }
        );
        assert_eq!(buffering.counters().dropped_total, 0);
        // Memory pressure never adds buffered bytes: it sheds what arrives.
        buffering.engage(IngestorQuiesceCause::MemoryPressure);
        assert_eq!(arriving(&buffering), ArrivingQuiesceIntake::Dropped);
        assert_eq!(buffering.counters().dropped_total, 1);

        let suspending = test_ingestor_quiesce_control(
            &runtime,
            &domain,
            &named("suspended_reader"),
            IngestQuiesceMode::Suspend,
        );
        suspending.engage(IngestorQuiesceCause::EntityHold);
        assert_eq!(
            arriving(&suspending),
            ArrivingQuiesceIntake::Stream,
            "an answer that met a suspension in flight streams, as a payload in hand dispatches"
        );
        assert_eq!(suspending.counters().dropped_total, 0);
    }
}
