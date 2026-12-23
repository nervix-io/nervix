//! How an endpoint ingestor's quiesce decides on a complete request.
//!
//! Layer: data plane.
//! - **Owns.** Whether a request goes in live, waits or is kept in the pause buffer, or is
//!   refused with the delay the mode declares, for a running copy of the ingestor and for the
//!   stand-in that has its seat while none runs; that a request let in live counts among its
//!   ingestor's work from before that decision; and the availability a route checks before it
//!   reads a body.
//! - **Depends on.** The ingestor's quiesce control, its pause buffer, its work counts and the
//!   endpoint's pause replies.
//! - **Must not know.** Transports, routes, decoding, or how a kept request is delivered.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the endpoint request's quiesce decision")
)]

use super::*;

/// Whether an endpoint request a quiesce takes can be let in live while the quiesce is open.
#[derive(Debug, Clone, Copy)]
enum EndpointRetention<'a> {
    /// A running copy of the ingestor took it, so it goes in live when nothing waits ahead of it,
    /// counted among the ingestor's `work`.
    LiveWhenOpen { work: &'a Arc<NodeQuiesceCounters> },
    /// A stand-in took it, so it waits in the pause buffer for the ingestor's next copy.
    ForNextCopy,
}

pub(in crate::runtime) enum EndpointPauseIntake<'a> {
    /// The request goes in live. It counts among its ingestor's work until its holder drops the
    /// guard, once the request's rows are in the graph.
    Live(NodeQuiesceWorkGuard),
    Buffered,
    Waiting(EndpointPauseWait<'a>),
    Refused {
        cause: EndpointAdmissionRefusal,
        retry_after: Option<Duration>,
    },
}

impl IngestorQuiesceHandling {
    /// Whether this handling keeps a new endpoint request, or the retry delay its refusal names.
    fn endpoint_availability(self) -> Result<(), Option<Duration>> {
        if let Self::EndpointBuffer { .. } = self {
            return Ok(());
        }
        Err(self.retry_after())
    }
}

impl IngestorQuiesceEnd {
    /// Why a request the ended quiesce did not deliver is refused.
    fn refusal(self) -> EndpointAdmissionRefusal {
        match self {
            Self::Stopped => EndpointAdmissionRefusal::IntakeEnded,
            Self::InputRetired => EndpointAdmissionRefusal::InputRetired,
        }
    }
}

impl IngestorQuiesceControl {
    /// Decides admission for a complete request, which counts among its ingestor's `work` when it
    /// goes in live. The live path only reads the pause publication and the retained count, and
    /// counts the request. Retention rechecks its decision under the queue lock so a request
    /// arriving during replay cannot jump over the queue. A `frame` whose connection reads ahead
    /// is delivered only while the connection has not called it off.
    pub(in crate::runtime) fn pause_endpoint(
        &self,
        work: &Arc<NodeQuiesceCounters>,
        payload: &[u8],
        metadata: IngestMetadataRow<'_>,
        observed_at: Timestamp,
        deadline: Option<nervix_primitives::time::Instant>,
        frame: Option<&EndpointFramePause>,
    ) -> EndpointPauseIntake<'_> {
        let mut decision = self.decision();
        if self.buffered_records.load(Ordering::SeqCst) == 0
            && let Some(admitted) = self.let_in_live(work, &mut decision)
        {
            return EndpointPauseIntake::Live(admitted);
        }
        if let IngestorQuiesceDecision::Quiesced { handling, .. } = decision
            && !matches!(handling, IngestorQuiesceHandling::EndpointBuffer { .. })
        {
            self.record_rejected(1);
            return EndpointPauseIntake::Refused {
                cause: EndpointAdmissionRefusal::Suspended,
                retry_after: handling.retry_after(),
            };
        }
        let payload = BufferedIngestPayload::new(
            payload,
            BufferedIngestMetadata::retain(&metadata),
            observed_at,
        );
        self.retain_endpoint(
            payload,
            deadline,
            frame,
            EndpointRetention::LiveWhenOpen { work },
        )
    }

    /// Counts a request that nothing waits ahead of among its ingestor's `work` when `decision`
    /// lets it in live, and reads the decision again: the fence against a quiesce that engaged
    /// since `decision` was read. `decision` leaves as the last one read, which keeps the request
    /// out when the answer is `None`.
    ///
    /// The request counts before the deciding read, so either the drain that follows a quiesce
    /// counts the request and waits until its rows are in the graph, or that read observes the
    /// quiesce and the request follows the mode. The request counts itself with a
    /// read-modify-write, and a drain reaches the count with one after the quiesce, so whichever
    /// comes second observes the first, as [`NodeQuiesceCounters::admitted_work_after_quiesce`]
    /// explains. A request the first look already keeps out never counts: refusing or keeping it
    /// moves no work, so it wakes no drain.
    fn let_in_live(
        &self,
        work: &Arc<NodeQuiesceCounters>,
        decision: &mut IngestorQuiesceDecision,
    ) -> Option<NodeQuiesceWorkGuard> {
        let IngestorQuiesceDecision::Open = decision else {
            return None;
        };
        let admitted = NodeQuiesceWorkGuard::begin(work.clone());
        *decision = self.decision();
        match decision {
            IngestorQuiesceDecision::Open => Some(admitted),
            IngestorQuiesceDecision::Quiesced { .. } => None,
        }
    }

    /// Decides a complete request that reached this ingestor through the stand-in that has its seat
    /// while no copy of it runs. Nothing is let in live. While the quiesce holds, the mode decides
    /// as it does for any request. While it is open, a request waits in the pause buffer until the
    /// ingestor's next copy delivers it, under the declared `BUFFER` bound, or is refused as the
    /// mode declares.
    pub(in crate::runtime) fn hold_endpoint(
        &self,
        payload: &[u8],
        metadata: IngestMetadataRow<'_>,
        observed_at: Timestamp,
        deadline: Option<nervix_primitives::time::Instant>,
        frame: Option<&EndpointFramePause>,
    ) -> EndpointPauseIntake<'_> {
        match self.decision() {
            IngestorQuiesceDecision::Quiesced { handling, .. }
                if !matches!(handling, IngestorQuiesceHandling::EndpointBuffer { .. }) =>
            {
                self.record_rejected(1);
                return EndpointPauseIntake::Refused {
                    cause: EndpointAdmissionRefusal::Suspended,
                    retry_after: handling.retry_after(),
                };
            }
            _ => {}
        }
        let payload = BufferedIngestPayload::new(
            payload,
            BufferedIngestMetadata::retain(&metadata),
            observed_at,
        );
        self.retain_endpoint(payload, deadline, frame, EndpointRetention::ForNextCopy)
    }

    /// The `MAX SIZE` of the `BUFFER` this ingestor declares, or `None` when it declares another
    /// mode.
    fn declared_endpoint_buffer(&self) -> Option<usize> {
        match &self.published.load().modes.active {
            IngestQuiesceMode::EndpointBuffer { max_size, .. } => {
                Some(quiesce_max_size_bytes(max_size))
            }
            _ => None,
        }
    }

    fn retain_endpoint(
        &self,
        payload: BufferedIngestPayload,
        deadline: Option<nervix_primitives::time::Instant>,
        frame: Option<&EndpointFramePause>,
        retention: EndpointRetention<'_>,
    ) -> EndpointPauseIntake<'_> {
        let mut buffer = self.buffer.lock();
        if let Some(end) = buffer.endpoint().ended {
            return EndpointPauseIntake::Refused {
                cause: end.refusal(),
                retry_after: None,
            };
        }
        let mut decision = self.decision();
        if let EndpointRetention::LiveWhenOpen { work } = retention
            && buffer.retained_records() == 0
            && let Some(admitted) = self.let_in_live(work, &mut decision)
        {
            return EndpointPauseIntake::Live(admitted);
        }
        let (max_size, response) = match decision {
            IngestorQuiesceDecision::Open => {
                let budget = if buffer.retained_records() == 0 {
                    // Nothing waits, so this is a request a stand-in keeps for the ingestor's next
                    // copy, under the bound the ingestor declares.
                    self.declared_endpoint_buffer()
                } else {
                    Some(
                        buffer
                            .endpoint()
                            .max_size
                            .verified("an endpoint has a budget while its pause buffer drains"),
                    )
                };
                let Some(max_size) = budget else {
                    // An ingestor that declares no buffer refuses as its mode declares.
                    self.record_rejected(1);
                    return EndpointPauseIntake::Refused {
                        cause: EndpointAdmissionRefusal::Suspended,
                        retry_after: IngestorQuiesceHandling::declared_by(
                            &self.published.load().modes.active,
                        )
                        .retry_after(),
                    };
                };
                (max_size, EndpointPauseResponse::AfterResume)
            }
            IngestorQuiesceDecision::Quiesced {
                handling: IngestorQuiesceHandling::EndpointBuffer { max_size, response },
                ..
            } => {
                // Only a request that is owed its delivery's outcome has a deadline. The intake that
                // let it in answers, so it waits even when the ingestor has declared since that
                // its buffer answers at once.
                let response = match deadline {
                    Some(_) => EndpointPauseResponse::AfterResume,
                    None => response,
                };
                (max_size, response)
            }
            IngestorQuiesceDecision::Quiesced { handling, .. } => {
                self.record_rejected(1);
                return EndpointPauseIntake::Refused {
                    cause: EndpointAdmissionRefusal::Suspended,
                    retry_after: handling.retry_after(),
                };
            }
        };
        let bytes = payload.byte_len();
        if buffer.charge(bytes) > buffer.remaining_capacity(max_size) {
            self.record_rejected(1);
            if let Some(metrics) = self.metric_labels.endpoint() {
                metrics.record_pause_refusal(crate::metrics::EndpointPauseRefusal::BufferFull);
            }
            return EndpointPauseIntake::Refused {
                cause: EndpointAdmissionRefusal::PauseBufferFull,
                retry_after: None,
            };
        }
        buffer.endpoint().max_size = Some(max_size);
        let intake = match response {
            EndpointPauseResponse::Immediate => {
                buffer.admit(payload, bytes);
                EndpointPauseIntake::Buffered
            }
            EndpointPauseResponse::AfterResume => {
                buffer.account(bytes);
                let queue = buffer.endpoint();
                let id = queue.begin_waiting();
                let (reply, wait) = EndpointPauseReply::channel(self, id, bytes, deadline, frame);
                queue.push_awaited(id, payload, Some(reply));
                EndpointPauseIntake::Waiting(wait)
            }
        };
        self.count_retained(bytes);
        self.changed.notify_waiters();
        intake
    }

    pub(in crate::runtime) fn remove_waiting_endpoint(&self, id: EndpointPauseId) {
        let mut buffer = self.buffer.lock();
        let Some(payload) = buffer.endpoint().remove_waiting(id) else {
            return;
        };
        let bytes = payload.byte_len();
        buffer.release(bytes);
        self.count_released(bytes);
        self.record_dropped(1);
        self.changed.notify_waiters();
    }

    /// Why a request that waited here is refused when nothing delivers it any more. A quiesce that
    /// has not ended for good lost it to the end of the ingestor's intake on this node.
    pub(in crate::runtime) fn undelivered_refusal(&self) -> EndpointAdmissionRefusal {
        let ended = self.buffer.lock().endpoint().ended;
        match ended {
            Some(end) => end.refusal(),
            None => EndpointAdmissionRefusal::IntakeEnded,
        }
    }

    /// Whether this ingestor's quiesce lets a new endpoint request in now, or the retry delay its
    /// refusal names. Nothing is counted, so a request answered elsewhere is not counted twice.
    pub(in crate::runtime) fn endpoint_availability(&self) -> Result<(), Option<Duration>> {
        match self.decision() {
            IngestorQuiesceDecision::Open => Ok(()),
            IngestorQuiesceDecision::Quiesced { handling, .. } => handling.endpoint_availability(),
        }
    }

    /// Whether the stand-in of this ingestor can keep a new endpoint request for the next copy now,
    /// or the retry delay its refusal names. The declared mode answers for as long as no copy runs,
    /// so also while the quiesce is open. Nothing is counted, as [`Self::endpoint_availability`]
    /// counts nothing.
    pub(in crate::runtime) fn stand_in_availability(&self) -> Result<(), Option<Duration>> {
        let published = self.published.load();
        let handling = match published.decision {
            IngestorQuiesceDecision::Open => {
                IngestorQuiesceHandling::declared_by(&published.modes.active)
            }
            IngestorQuiesceDecision::Quiesced { handling, .. } => handling,
        };
        handling.endpoint_availability()
    }

    /// Admits a new endpoint request as [`Self::endpoint_availability`] decides, counting a
    /// refusal as rejected.
    pub(in crate::runtime) fn endpoint_admission(&self) -> Result<(), Option<Duration>> {
        let availability = self.endpoint_availability();
        if availability.is_err() {
            self.record_rejected(1);
        }
        availability
    }

    /// A replacement endpoint can receive requests during an existing pause or its replay.
    /// A WebSocket then watches for a departing peer even if the new policy will use `REJECT`.
    pub(in crate::runtime) fn has_endpoint_pause_replies(&self) -> bool {
        matches!(
            &self.published.load().modes.active,
            IngestQuiesceMode::EndpointBuffer {
                response: EndpointPauseResponse::AfterResume,
                ..
            }
        ) || self.buffered_records.load(Ordering::SeqCst) != 0
    }
}
