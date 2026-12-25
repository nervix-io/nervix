//! Remote relay dispatch, admission, and acknowledgement coordination.
//!
//! Layer: data plane.
//!
//! - **Owns.** Asking a receiver to take a prepared batch until it is known what became of the
//!   batch, epoch-scoped admission reconciliation, cancellation, relay wire decoding, progress
//!   handling, and remote acknowledgement correlation.
//! - **Depends on.** Branch-local relay boundaries, prepared asks, execution admission, cluster
//!   membership, and the authenticated interconnect.
//! - **Must not know.** Plexus text, transactions, scheduling policy, or connector internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "remote relay delivery, admission and acknowledgements run per payload attempt \
                  or frame"
    )
)]

use error_stack::ResultExt as _;
use nervix_interconnect::{
    RelayGrantRefusal, RelaySendProgress, RemoteAckWatchCharge, RetryEnd, TransportError,
};

use super::{
    relay_ask::{PreparedAsk, UndecidedAsk, WaitingRecords},
    relay_boundary::RelayDeliveryChannel,
    relay_send_attempts::{RelaySendAttempts, RelaySendEnd, RelaySendFailure, RelaySendStep},
    relay_slicing::OutboundDelivery,
    remote_ack_registrar::{RegistrarLook, RegistrarPresence},
    *,
};
use crate::runtime_schema::batch_payload_bytes;

/// Log elapsed time only when a diagnostic subscriber enables relay admission events.
pub(crate) async fn trace_relay_admission_step<T>(
    step: &'static str,
    operation: impl std::future::Future<Output = T>,
) -> T {
    let started = tracing::enabled!(target: "nervix_relay_admission", tracing::Level::DEBUG)
        .then(Instant::now);
    debug!(target: "nervix_relay_admission", step, "relay admission step started");
    let result = operation.await;
    if let Some(started) = started {
        debug!(
            target: "nervix_relay_admission",
            step,
            elapsed = ?started.elapsed(),
            "relay admission step finished"
        );
    }
    result
}

/// The remote acknowledgement timing this node has installed, published whole.
///
/// The node installs each committed timing group here. A delivery loads the group it captures as it
/// starts. An owner of held work keeps this handle from its creation and loads the alive interval
/// only once that work waits, so a committed change reaches a running owner at its next keepalive
/// without rebuilding it.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct SharedRemoteAckTiming(Arc<ArcSwap<nervix_models::RemoteAckTiming>>);

impl Default for SharedRemoteAckTiming {
    /// The default timing, which a node holds until it installs its committed parameters.
    fn default() -> Self {
        Self(Arc::new(ArcSwap::from_pointee(
            nervix_models::RemoteAckTiming::default(),
        )))
    }
}

impl SharedRemoteAckTiming {
    pub(super) fn load(&self) -> nervix_models::RemoteAckTiming {
        **self.0.load()
    }

    pub(super) fn install(&self, timing: nervix_models::RemoteAckTiming) {
        self.0.store(StdArc::new(timing));
    }

    /// The committed `REMOTE_ACK_ALIVE_INTERVAL`: how often held work reports the acknowledgements
    /// it holds alive, as a receiver reports the records of a delivery it holds.
    pub(in crate::runtime) fn ack_alive_interval(&self) -> Duration {
        self.0.load().remote_ack_alive_interval
    }
}

/// How often a node applies membership and the admission bound to the remote deliveries and
/// acknowledgements it waits for, at the default timing the tests exercise.
#[cfg(test)]
pub(super) const REMOTE_ACK_SWEEP_INTERVAL: Duration =
    nervix_models::RemoteAckSweepInterval::DEFAULT;

#[cfg(test)]
pub(super) const REMOTE_RELAY_TOTAL_TIMEOUT: Duration =
    nervix_models::RemoteRelayTotalTimeout::DEFAULT;

/// How one ask of a delivery's receiver to take some rows ended.
#[derive(Debug)]
pub(super) enum AskEnd {
    /// The receiver admitted the rows.
    Admitted,
    /// The ask is too large as a whole for its receiver, and the error says in what. The receiver
    /// holds nothing of the rows, and the ask's position on the channel is unused.
    Smaller(Report<RemoteDispatchError>),
    /// The receiver has no room, or nothing of the ask reached it. It holds nothing of the rows, and
    /// the ask's position on the channel is unused.
    HeldBack {
        failure: RelaySendFailure,
        error: Report<RemoteDispatchError>,
    },
    /// The delivery cannot go on, and nothing of this ask was sent. The ask's position on the channel
    /// is unused.
    Unsent(Report<RemoteDispatchError>),
    /// The receiver gave the ask's position up before it admitted the rows, so they go on under the
    /// channel's next position.
    PositionEnded(Report<RemoteDispatchError>),
    /// The receiver's run never opened the channel, and no earlier run can have admitted the rows.
    ChannelUnopened(Report<RemoteDispatchError>),
    /// The delivery cannot go on.
    Ended(Report<RemoteDispatchError>),
}

/// How sending one ask ended.
enum SendEnd {
    /// The receiver has the whole ask and decides it.
    Taken,
    /// The receiver answered, or nothing reached it. It holds nothing of the ask.
    NothingHeld(AskEnd),
    /// Nobody can tell any more whether an earlier run of the receiver admitted the rows.
    Undecidable(Report<RemoteDispatchError>),
    /// The sending failed while the receiver may hold the ask.
    Failed(Report<RemoteDispatchError>),
}

/// What follows from one failed send of an ask.
enum FailedSend {
    /// The sending is over.
    Over(SendEnd),
    /// The receiver may hold something of the ask, which only the same ask finds.
    SameAgain {
        failure: RelaySendFailure,
        error: Report<TransportError>,
    },
}

/// What ended the wait before a receiver is asked again.
pub(super) enum HeldBackEnd {
    AskAgain,
    /// Membership no longer lists the receiver as live.
    ReceiverLeft,
    /// The delivery's channel or its producer ended.
    ChannelEnded,
}

enum FailedRelayAdmissionResolution {
    Admitted,
    Failed(Report<RemoteDispatchError>),
    Indeterminate(Report<RemoteDispatchError>),
}

/// The attempt of a delivery whose send or admission wait failed: the node it was sent to, its
/// position on its channel, and the slot of the route it was sent on, whose withdrawal tells that
/// failover removed that receiver from the route.
#[derive(Clone, Copy)]
struct FailedRelayAttempt<'a> {
    receiver: &'a ClusterNodeName,
    delivery: RelayDelivery,
    route: &'a RelayOutboundSlot,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub(super) enum RemoteDispatchError {
    #[error("node '{target}' requires a smaller relay batch")]
    ReceiveBounds {
        target: ClusterNodeName,
        bounds: nervix_models::PeerReceiveBounds,
    },
    #[error("one relay row exceeds node '{target}' receive bounds")]
    RowAboveReceiveBounds { target: ClusterNodeName },
    /// The request that asks the receiver for room describes every row of the batch, and it is one
    /// message of the node `limited_by`, the sender or the receiver, whose limit it outgrew.
    #[error(
        "the rows of a relay batch for node '{target}' take more to describe than node \
         '{limited_by}' allows in one message"
    )]
    DescriptionLimit {
        target: ClusterNodeName,
        limited_by: ClusterNodeName,
    },
    /// One row's request also names the batch, its branch key included, so a single row can outgrow
    /// a node's limit.
    #[error(
        "one relay row for node '{target}' takes more to describe than node '{limited_by}' allows \
         in one message"
    )]
    RowAboveDescriptionLimit {
        target: ClusterNodeName,
        limited_by: ClusterNodeName,
    },
    #[error("remote correlation identity space is exhausted")]
    CorrelationIdentityExhausted,
    /// This node's runtime stopped, and with it the owner of what remote deliveries wait for.
    #[error("the owner of this node's remote correlations ended")]
    CorrelationOwnerEnded,
    #[error("failed to encode a relay batch for node '{target}'")]
    Encoding { target: ClusterNodeName },
    /// The encoded batch outgrew what this node writes for one relay operation.
    #[error("a relay batch for node '{target}' is longer encoded than this node writes at once")]
    ExceedsEncodedLimit { target: ClusterNodeName },
    /// The records, the encoded batch and the encoded request of one ask exceed the node's whole
    /// relay memory, so no wait makes room for them.
    #[error("a relay batch for node '{target}' takes more relay memory than this node has")]
    ExceedsRelayMemory { target: ClusterNodeName },
    /// The ask names several rows and takes more relay memory than such an ask waits for, and the
    /// node had no room for all of it at once.
    #[error(
        "a relay batch for node '{target}' takes more relay memory than this node has free now"
    )]
    NoRoomAtOnce { target: ClusterNodeName },
    #[error("relay branch delivery {sequence} to node '{target}' was evicted before admission")]
    BranchEvicted {
        target: ClusterNodeName,
        sequence: u64,
    },
    #[error("node '{target}' rejected relay admission")]
    AdmissionRejected { target: ClusterNodeName },
    #[error("node '{target}' stopped relay body delivery {sequence} before admission")]
    BodyInterrupted {
        target: ClusterNodeName,
        sequence: u64,
    },
    #[error("node '{target}' cancelled relay delivery {sequence} before admission")]
    AdmissionCancelled {
        target: ClusterNodeName,
        sequence: u64,
    },
    /// The receiver gave the delivery back, because another node owns the relay's unit by a newer
    /// graph than the one this node followed.
    #[error(
        "node '{target}' gave relay delivery {sequence} back: another node owns the relay by now"
    )]
    OwnedElsewhere {
        target: ClusterNodeName,
        sequence: u64,
    },
    #[error("node '{target}' refused the relay grant: {refusal}")]
    GrantRefused {
        target: ClusterNodeName,
        refusal: RelayGrantRefusal,
    },
    #[error("relay admission response channel from node '{target}' closed")]
    AdmissionResponseClosed { target: ClusterNodeName },
    /// Membership no longer lists the receiver as live.
    #[error("node '{target}' left the cluster before admitting a relay batch")]
    TargetLeft { target: ClusterNodeName },
    /// The receiver run that granted the delivery ended, replaced by a newer run of its node or
    /// removed by membership, before it admitted the delivery.
    #[error("the run of node '{target}' that granted a relay batch ended before admitting it")]
    ReceiverRunEnded { target: ClusterNodeName },
    /// Failover withdrew the route from the receiver and this node's probes cannot reach it, so
    /// the delivery can give its dispatch permits back while cancellation continues.
    #[error("failover withdrew the relay route to node '{target}', and this node cannot reach it")]
    ReceiverRouteWithdrawn { target: ClusterNodeName },
    #[error("timed out after {timeout:?} waiting for relay admission from node '{target}'")]
    AdmissionTotalTimeout {
        target: ClusterNodeName,
        timeout: Duration,
    },
    /// The receiver took nothing of the delivery and never will along the route the delivery was sent
    /// on, and this node is stopping, so the delivery awaits no other route.
    #[error("this node is stopping, so it awaits no route that replaces node '{target}'")]
    NoRouteWhileStopping { target: ClusterNodeName },
    /// The receiver gave the delivery back, and this node installs its next route only after work
    /// it has in hand ended. That work can be this delivery, or wait behind it.
    #[error(
        "this node installs the route that replaces node '{target}' only after work it has in \
         hand ended, so the delivery awaits no route"
    )]
    NoRouteBeforeWorkEnds { target: ClusterNodeName },
    #[error("failed to cancel relay delivery {sequence} on node '{target}'")]
    AdmissionCancellation {
        target: ClusterNodeName,
        sequence: u64,
    },
    #[error("the outcome of relay delivery {sequence} on node '{target}' is indeterminate")]
    AdmissionIndeterminate {
        target: ClusterNodeName,
        sequence: u64,
    },
    /// No send of the delivery started an exchange with its receiver, so the receiver holds no
    /// attempt of it and cannot have admitted any of its rows.
    #[error("relay delivery {sequence} never reached node '{target}'")]
    Unreached {
        target: ClusterNodeName,
        sequence: u64,
    },
    /// The receiver refused or gave back every ask of the delivery that reached it, so it holds
    /// nothing of its rows.
    #[error("node '{target}' took nothing of relay delivery {sequence}")]
    Unadmitted {
        target: ClusterNodeName,
        sequence: u64,
    },
    #[error("relay delivery {sequence} on node '{target}' returned a non-terminal admission state")]
    AdmissionNonTerminal {
        target: ClusterNodeName,
        sequence: u64,
    },
    #[error("failed to send a remote payload to node '{target}'")]
    Send { target: ClusterNodeName },
    /// This node's runtime stopped before the envelope reached its node.
    #[error("this node's runtime stopped before a remote payload reached node '{target}'")]
    RuntimeStopped { target: ClusterNodeName },
}

impl RemoteDispatchError {
    /// Whether the rows a delivery that ended this way had left were certainly not admitted: none of
    /// them reached the receiver, or it confirmed that it gave them back.
    pub(super) fn nothing_admitted(&self) -> bool {
        match self {
            Self::Unreached { .. }
            | Self::Unadmitted { .. }
            | Self::BranchEvicted { .. }
            | Self::OwnedElsewhere { .. } => true,
            Self::ReceiveBounds { .. }
            | Self::RowAboveReceiveBounds { .. }
            | Self::DescriptionLimit { .. }
            | Self::RowAboveDescriptionLimit { .. }
            | Self::CorrelationIdentityExhausted
            | Self::CorrelationOwnerEnded
            | Self::Encoding { .. }
            | Self::ExceedsEncodedLimit { .. }
            | Self::ExceedsRelayMemory { .. }
            | Self::NoRoomAtOnce { .. }
            | Self::AdmissionRejected { .. }
            | Self::BodyInterrupted { .. }
            | Self::AdmissionCancelled { .. }
            | Self::GrantRefused { .. }
            | Self::AdmissionResponseClosed { .. }
            | Self::TargetLeft { .. }
            | Self::ReceiverRunEnded { .. }
            | Self::ReceiverRouteWithdrawn { .. }
            | Self::AdmissionTotalTimeout { .. }
            | Self::NoRouteWhileStopping { .. }
            | Self::NoRouteBeforeWorkEnds { .. }
            | Self::AdmissionCancellation { .. }
            | Self::AdmissionIndeterminate { .. }
            | Self::AdmissionNonTerminal { .. }
            | Self::Send { .. }
            | Self::RuntimeStopped { .. } => false,
        }
    }

    /// What `refusal`, the answer of `target` to an ask, says about the size of what it was asked
    /// to take, or `None` when it refuses the ask for another reason.
    fn too_large(refusal: &TransportError, target: &ClusterNodeName) -> Option<Self> {
        match refusal {
            TransportError::RelayBoundsRefused(bounds) => Some(Self::ReceiveBounds {
                target: target.clone(),
                bounds: *bounds,
            }),
            TransportError::RelayGrantRefused(RelayGrantRefusal::RowDescriptions) => {
                Some(Self::DescriptionLimit {
                    target: target.clone(),
                    limited_by: target.clone(),
                })
            }
            _ => None,
        }
    }

    /// Whether rows that an ask failed for can go in smaller parts: the ask as a whole was too large
    /// for one of the two nodes, or for the room this node had at once, and the receiver holds
    /// nothing of it, so the first part takes its position on the channel.
    pub(super) fn asks_for_parts(&self) -> bool {
        matches!(
            self,
            Self::ReceiveBounds { .. }
                | Self::DescriptionLimit { .. }
                | Self::ExceedsEncodedLimit { .. }
                | Self::ExceedsRelayMemory { .. }
                | Self::NoRoomAtOnce { .. }
        )
    }

    /// Whether membership removed the receiver of the delivery `report` describes before the
    /// delivery ended: a [`RemoteDispatchError::TargetLeft`] context lies beneath the report's own.
    pub(super) fn receiver_left(report: &Report<Self>) -> bool {
        for frame in report.frames() {
            if let Some(Self::TargetLeft { .. }) = frame.downcast_ref::<Self>() {
                return true;
            }
        }
        false
    }
}

/// Why a relay payload another node sent does not decode into a batch of its relay. A variant
/// that wraps a decoder keeps that decoder's own failure beneath it.
#[derive(Debug, Error, PartialEq, Eq)]
pub(crate) enum RemoteRelayDecodeError {
    #[error("invalid remote acknowledgement timing policy")]
    AckTiming,
    #[error("relay payload is missing its admission registration")]
    MissingAdmission,
    #[error("failed to decode the relay batch body")]
    Body,
    #[error("remote metadata count {metadata} does not match batch row count {rows}")]
    MetadataCount { metadata: usize, rows: usize },
    #[error("remote ack count {acks} does not match batch row count {rows}")]
    AckCount { acks: usize, rows: usize },
    #[error("the routed message position cannot address all {rows} batch rows")]
    MessageSpan { rows: u64 },
    #[error("subscription fanout payload must not carry remote ack registrations")]
    SubscriptionAcks,
    #[error("failed to decode the remote branch key")]
    BranchKey,
    #[error("the payload is addressed to unit {addressed:?}, which does not own its branch key")]
    Unit { addressed: Unit },
    #[error("failed to assemble the relay batch")]
    Batch,
}

/// The rows a remote relay payload carries, decoded, and the branch they belong to.
pub(super) struct DecodedRemoteRows {
    pub(super) batch: RuntimeRecordBatch,
    pub(super) key: Option<BranchKey>,
}

#[derive(Debug, Clone)]
pub(super) enum RelayAdmissionUpdate {
    Pending,
    Alive,
    Admitted,
    Rejected(String),
}

/// One row's receiver-side acknowledgement, owned by the batch that admitted it. The batch
/// multiplexes progress and keepalive polls so a wide relay frame does not create a task per row.
pub(super) struct RemoteAckWatch {
    completion: AckCompletion,
    registration: RemoteAckRegistration,
    registrar: RegistrarPresence,
}

/// What one look at a receiver's acknowledgement watch sends to its registrar.
enum RemoteAckWatchReport {
    /// Send this report. A terminal outcome is the watch's last one.
    Send(RemoteAckOutcome),
    /// End the watch without sending anything more.
    Release,
}

impl RemoteAckWatch {
    /// A watch that starts now, before the registrar's run has appeared in the live view, for an
    /// acknowledgement a delivery captured `timing` for.
    pub(super) fn new(
        completion: AckCompletion,
        registration: RemoteAckRegistration,
        timing: nervix_models::RemoteAckTiming,
    ) -> Self {
        Self {
            completion,
            registration,
            registrar: RegistrarPresence::undiscovered(
                Instant::now(),
                timing.remote_relay_total_timeout,
            ),
        }
    }

    /// What the watch sends after its root reported `progress` since the last look, when the
    /// live view shows `live` for the registrar's node and membership `keeps_node` or no longer
    /// lists it, at `now`.
    fn next_report(
        &mut self,
        progress: Option<AckProgress>,
        live: Option<ClusterNodeIncarnation>,
        keeps_node: bool,
        now: Instant,
    ) -> RemoteAckWatchReport {
        let look = self.registrar.look(
            self.registration.registrar.incarnation(),
            live,
            keeps_node,
            now,
        );
        if look == RegistrarLook::Release {
            return RemoteAckWatchReport::Release;
        }
        let outcome = match progress {
            Some(AckProgress::Complete(AckOutcome::Ack)) => RemoteAckOutcome::Ack,
            Some(AckProgress::Complete(AckOutcome::NoAck(error))) => RemoteAckOutcome::NoAck(error),
            Some(AckProgress::Alive) | None => remote_ack_progress(&self.completion),
        };
        RemoteAckWatchReport::Send(outcome)
    }
}

async fn wait_remote_ack_progress(
    mut watch: RemoteAckWatch,
    timing: &nervix_models::RemoteAckTiming,
) -> (RemoteAckWatch, Option<AckProgress>) {
    let progress = nervix_primitives::select! {
        _ = nervix_primitives::declare_timer!(silence, "Receiver's per-row acknowledgement progress report", sleep(timing.remote_ack_alive_interval)) => None,
        progress = watch.completion.wait_for_progress() => Some(progress),
    };
    (watch, progress)
}

fn remote_ack_progress(completion: &AckCompletion) -> RemoteAckOutcome {
    let (sequence, parked) = completion.remote_progress();
    RemoteAckOutcome::Progress { sequence, parked }
}

/// How this node reaches the rest of its cluster. The node attaches it once, after joining the
/// cluster, and never replaces it.
///
/// It is also the node's identity. The interconnect authenticates the node under its name and the
/// cluster handle carries the incarnation gossip announced for this run, so a runtime holding a
/// dispatcher always knows which node it runs on, and a runtime holding none has not joined a
/// cluster.
pub(super) struct RemoteDispatcher {
    pub(super) cluster: Arc<cluster::ClusterHandle>,
    pub(super) interconnect: Transport,
    /// The same admission the attaching runtime holds, so a body this dispatcher encodes is
    /// charged against the same budgets the runtime's own work is.
    pub(super) executor: Executor,
    /// The node's line for deliveries between nodes, which an encoded body's charge shows in
    /// while the delivery holds it.
    pub(super) held_deliveries: nervix_execution::HeldLine,
    /// The same registry the attaching runtime holds, so an acknowledgement this dispatcher sent
    /// a correlation id for resolves against the entry the runtime is waiting on.
    pub(super) registry: Arc<RemoteDispatchRegistry>,
    /// The same fault seams the attaching runtime holds.
    pub(super) fault_injection: ConfiguredFaultInjection,
    /// The attaching runtime's intake, which closes once the node stops and never reopens.
    pub(super) local_intake: watch::Receiver<LocalIntake>,
    /// The cluster's subscription interest publication, kept from the moment the node attached.
    pub(super) subscription_interest: cluster::SubscriptionInterestWatch,
    /// This node's run probes, kept from the moment the node attached, so a delivery still asking
    /// a receiver that failover removed from its route ends once this node cannot reach it.
    pub(super) run_probes: cluster::RunProbesWatch,
}

/// A delivery can be dropped while its receiver has an ask of it undecided: its producer is aborted,
/// or the sessions it was for are gone. The channel then starts a fresh sequence, so that the next
/// delivery on it meets nothing of this one.
struct InterruptedRelayDelivery<'a>(Option<&'a RelayOutboundSlot>);

impl Drop for InterruptedRelayDelivery<'_> {
    fn drop(&mut self) {
        if let Some(slot) = self.0
            && !slot.cancellation().is_cancelled()
        {
            slot.reopen_delivery_channel();
        }
    }
}

impl std::fmt::Debug for RemoteDispatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteDispatcher").finish_non_exhaustive()
    }
}

impl RemoteDispatcher {
    /// The node's bounded execution and memory admission, which every body this dispatcher
    /// encodes or decodes is submitted through.
    pub(super) fn executor(&self) -> &Executor {
        &self.executor
    }

    /// The node this dispatcher speaks for.
    pub(super) fn local_node_id(&self) -> &ClusterNodeName {
        self.interconnect.node_id()
    }

    /// The incarnation that tells this run of the node apart from its earlier and later runs.
    pub(super) fn local_node_incarnation(&self) -> ClusterNodeIncarnation {
        self.cluster.local_incarnation()
    }

    pub(super) fn is_live_node_identity(&self, identity: &ClusterNodeIdentity) -> bool {
        if identity.node_id() == self.local_node_id() {
            return identity.incarnation() == self.local_node_incarnation();
        }
        self.cluster.live_node_incarnation(identity.node_id()) == Some(identity.incarnation())
    }

    /// This run of the node, which the answers to its registrations come back to.
    pub(super) fn local_identity(&self) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(self.local_node_id().clone(), self.local_node_incarnation())
    }

    /// A registration numbered in this process that names this run of the node, so its resolution
    /// can only ever resolve the entry registered under it here.
    pub(super) fn registration(&self, ack_id: u64) -> RemoteAckRegistration {
        RemoteAckRegistration {
            ack_id,
            registrar: self.local_identity(),
        }
    }

    /// Whether this run of the node handed out `registration`. Each registration includes the
    /// process incarnation in addition to its delivery generation and record position.
    pub(super) fn registered(&self, registration: &RemoteAckRegistration) -> bool {
        registration.registrar.node_id() == self.local_node_id()
            && registration.registrar.incarnation() == self.local_node_incarnation()
    }

    /// Registers `acks` to be resolved by `receiver`, the node the returned registration is sent
    /// to.
    #[cfg(test)]
    pub(super) fn register_pending_ack(
        &self,
        receiver: &ClusterNodeName,
        acks: AckSet,
    ) -> error_stack::Result<RemoteAckRegistration, RemoteDispatchError> {
        let id = self.registry.register_ack(receiver.clone(), acks)?;
        Ok(self.registration(id))
    }

    /// The instant a delivery starting now must be admitted by: one bound covers everything its
    /// asks wait for, and its admission.
    pub(super) fn delivery_deadline(&self, timing: nervix_models::RemoteAckTiming) -> Instant {
        Instant::now()
            .checked_add(timing.remote_relay_total_timeout)
            .assured("the fixed relay admission bound fits the monotonic clock")
    }

    /// Registers a relay admission to be resolved by the node the returned registration is sent
    /// to, and returns the updates its resolutions publish.
    #[cfg(test)]
    pub(super) fn register_pending_relay_admission(
        &self,
    ) -> error_stack::Result<
        (RemoteAckRegistration, watch::Receiver<RelayAdmissionUpdate>),
        RemoteDispatchError,
    > {
        let (id, receiver) = self.registry.register_admission()?;
        Ok((self.registration(id), receiver))
    }

    /// Send one typed request and wait for its answer for as long as the target and its
    /// connection live.
    pub(super) async fn request<M>(
        &self,
        node_id: &ClusterNodeName,
        message: M,
    ) -> error_stack::Result<M::Response, nervix_interconnect::RequestError>
    where
        M: InterconnectRequest,
    {
        self.interconnect.request(node_id, message).await
    }

    /// Whether membership lists `node_id` as live.
    pub(super) fn target_is_live(&self, node_id: &ClusterNodeName) -> bool {
        self.interconnect.target_is_live(node_id)
    }

    /// Resolves once membership no longer lists `node_id` as live, at once when it does not now.
    pub(super) async fn target_left(&self, node_id: &ClusterNodeName) {
        self.interconnect.target_left(node_id).await;
    }

    /// Resolves once membership lists `node_id` as live again, at once when it does now.
    pub(super) async fn target_returned(&self, node_id: &ClusterNodeName) {
        self.interconnect.target_returned(node_id).await;
    }

    /// Subscribes to the members that membership lists again, whichever they are. A caller that acts
    /// on a return subscribes before it reads whom it reaches.
    pub(super) fn subscribe_member_returns(&self) -> nervix_interconnect::MemberReturns {
        self.interconnect.subscribe_member_returns()
    }

    /// The process epoch of the run of `node_id` the latest connection with it authenticated, if
    /// a connection did and membership still lists the node.
    pub(super) fn peer_run(&self, node_id: &ClusterNodeName) -> Option<u64> {
        self.interconnect.peer_run(node_id)
    }

    /// Resolves once `node_id`'s run is no longer the one with process epoch `epoch`.
    pub(super) async fn peer_run_ended(&self, node_id: &ClusterNodeName, epoch: u64) {
        self.interconnect.peer_run_ended(node_id, epoch).await;
    }

    /// The retries of a request of kind `M` to `node_id`, sent until the node answers it: one that
    /// fails on the way is sent again when a new connection to the node exists, with no timer
    /// while none does, and after the interconnect's shared back-off while the connection that
    /// carried the failure stays.
    pub(super) fn retry<'a, M>(
        &'a self,
        node_id: &'a ClusterNodeName,
    ) -> nervix_interconnect::PeerRetry<'a>
    where
        M: InterconnectRequest,
    {
        self.interconnect.retry::<M>(node_id)
    }

    /// The retries of a stream request of kind `M` to `node_id`, requested until the node answers
    /// it with its whole stream, as [`Self::retry`] sends a request again.
    pub(super) fn retry_stream<'a, M>(
        &'a self,
        node_id: &'a ClusterNodeName,
    ) -> nervix_interconnect::PeerRetry<'a>
    where
        M: nervix_interconnect::InterconnectStreamRequest,
    {
        self.interconnect.retry_stream::<M>(node_id)
    }

    /// Send one typed request that also ends at `deadline`, the deadline its caller names and says
    /// the kind of.
    pub(super) async fn request_by<M>(
        &self,
        node_id: &ClusterNodeName,
        message: M,
        deadline: nervix_interconnect::ExchangeDeadline,
    ) -> error_stack::Result<M::Response, nervix_interconnect::RequestError>
    where
        M: InterconnectRequest,
    {
        self.interconnect
            .request_by(node_id, message, deadline)
            .await
    }

    /// Open a bounded, flow-controlled stream of one bulk response's bytes.
    pub(super) async fn request_stream<M>(
        &self,
        node_id: &ClusterNodeName,
        message: M,
    ) -> error_stack::Result<
        nervix_interconnect::IncomingByteStream,
        nervix_interconnect::RequestError,
    >
    where
        M: nervix_interconnect::InterconnectStreamRequest,
    {
        self.interconnect.request_stream(node_id, message).await
    }

    /// Asks the receiver of `delivery` to take the rows that `prepared` carries under the channel
    /// position `position`, and waits until it is known what became of them.
    ///
    /// Nothing but the ask's own outcome ends it: its receiver admitting or refusing the rows, its
    /// receiver leaving the cluster or its run ending, the route changing, or the delivery's
    /// admission bound passing. A receiver that is slow holds the ask back for as long as that takes.
    ///
    /// The ask keeps everything it prepared for as long as the same ask may have to be sent again.
    /// Once the receiver has all of it, the encoded bytes and the turn go back, and only the rows'
    /// records wait for the decision. An ask whose receiver holds nothing of it goes back whole.
    pub(super) async fn ask_receiver(
        &self,
        delivery: &OutboundDelivery<'_>,
        position: RelayDelivery,
        prepared: PreparedAsk,
        attempts: &mut RelaySendAttempts,
    ) -> AskEnd {
        let node = delivery.node;
        let slot = delivery.channel.slot;
        if delivery.channel.is_cancelled() {
            prepared.take_back();
            return AskEnd::Unsent(delivery.evicted(position));
        }
        #[cfg(feature = "testing")]
        if self
            .fault_injection
            .take_relay_body_interruption(self.local_node_id(), delivery.batch.domain)
        {
            self.interconnect
                .interrupt_next_relay_body_for_test(delivery.batch.domain.clone());
        }
        let timing = delivery.batch.timing;
        let mut interrupted = InterruptedRelayDelivery(Some(slot));
        let mut ask = OpenAsk {
            attempt: FailedRelayAttempt {
                receiver: node,
                delivery: position,
                route: slot,
            },
            timing,
            progress: RelaySendProgress::default(),
            cancellation: self.interconnect.relay_cancellation_guard(
                node.clone(),
                position,
                timing,
            ),
        };
        let sent = {
            let sending = self.send_ask(delivery, position, &prepared, attempts, &ask.progress);
            tokio::pin!(sending);
            nervix_primitives::select! {
                biased;
                sent = &mut sending => sent,
                () = delivery.channel.cancelled() => {
                    SendEnd::Failed(delivery.evicted(position))
                }
            }
        };
        let end = match sent {
            SendEnd::Taken => {
                self.await_decision(delivery, &mut ask, prepared.taken())
                    .await
            }
            SendEnd::NothingHeld(end) => {
                // The receiver holds nothing of the ask to cancel or reconcile.
                ask.cancellation.disarm();
                prepared.take_back();
                end
            }
            SendEnd::Undecidable(error) => {
                // The receiver's run never opened the channel, so it has nothing to cancel either,
                // and no run that could decide the ask answers for it any more.
                ask.cancellation.disarm();
                prepared.take_back();
                slot.reopen_delivery_channel();
                AskEnd::Ended(error)
            }
            SendEnd::Failed(error) => {
                let UndecidedAsk { records, admission } = prepared.taken();
                drop(admission);
                self.settle_failed_ask(&mut ask, records, error).await
            }
        };
        interrupted.0 = None;
        end
    }

    /// Sends a prepared ask until its receiver has the whole of it.
    ///
    /// An attempt that may have left something at the receiver is followed by the same ask, under
    /// the retry policy of [`RelaySendAttempts`]. One that left nothing there ends the sending, so
    /// that the ask can go back while the delivery is held back.
    async fn send_ask(
        &self,
        delivery: &OutboundDelivery<'_>,
        position: RelayDelivery,
        prepared: &PreparedAsk,
        attempts: &mut RelaySendAttempts,
        progress: &RelaySendProgress,
    ) -> SendEnd {
        let node = delivery.node;
        let timing = delivery.batch.timing;
        let target_left = self.interconnect.target_left(node);
        tokio::pin!(target_left);
        loop {
            nervix_primitives::task::consume_budget().await;
            let sent = nervix_primitives::select! {
                biased;
                () = &mut target_left => {
                    return SendEnd::Failed(Report::new(RemoteDispatchError::TargetLeft {
                        target: node.clone(),
                    }));
                }
                sent = nervix_primitives::declare_timer!(deadline, "Bounds the wait by the operation's deadline", nervix_primitives::time::timeout_at(
                    attempts.admission_deadline(),
                    self.interconnect.send_relay(node, prepared.ask(), progress),
                )) => sent,
            };
            let error = match sent {
                Ok(Ok(())) => return SendEnd::Taken,
                Ok(Err(error)) => error,
                Err(_) => {
                    return SendEnd::Failed(Report::new(
                        RelaySendEnd::AdmissionBound.dispatch_error(node, timing),
                    ));
                }
            };
            let (failure, error) = match judge_failed_send(node, position, error, progress) {
                FailedSend::Over(end) => return end,
                FailedSend::SameAgain { failure, error } => (failure, error),
            };
            let retry_at = match attempts.after_failure(failure, Instant::now()) {
                RelaySendStep::RetryAt(retry_at) => retry_at,
                RelaySendStep::End(end) => {
                    return SendEnd::Failed(error.change_context(end.dispatch_error(node, timing)));
                }
            };
            match self.hold_back(node, delivery.channel, retry_at).await {
                HeldBackEnd::AskAgain => {}
                HeldBackEnd::ReceiverLeft => {
                    return SendEnd::Failed(error.change_context(
                        RemoteDispatchError::TargetLeft {
                            target: node.clone(),
                        },
                    ));
                }
                HeldBackEnd::ChannelEnded => {
                    return SendEnd::Failed(error.change_context(
                        RemoteDispatchError::BranchEvicted {
                            target: node.clone(),
                            sequence: position.sequence,
                        },
                    ));
                }
            }
        }
    }

    /// Waits until `retry_at` before `node` is asked again, for as long as the delivery on `channel`
    /// can go on.
    pub(super) async fn hold_back(
        &self,
        node: &ClusterNodeName,
        channel: RelayDeliveryChannel<'_>,
        retry_at: Instant,
    ) -> HeldBackEnd {
        nervix_primitives::select! {
            biased;
            () = channel.cancelled() => HeldBackEnd::ChannelEnded,
            () = self.interconnect.target_left(node) => HeldBackEnd::ReceiverLeft,
            () = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Resend after a capacity refusal or a failed send. https://app.clickup.com/t/86bd8220c", sleep_until(retry_at)) => HeldBackEnd::AskAgain,
        }
    }

    /// Waits until the receiver, which has the whole ask, decided it.
    async fn await_decision(
        &self,
        delivery: &OutboundDelivery<'_>,
        ask: &mut OpenAsk<'_>,
        undecided: UndecidedAsk,
    ) -> AskEnd {
        let UndecidedAsk { records, admission } = undecided;
        let node = delivery.node;
        let receiver_run = ask
            .progress
            .receiver_run()
            .verified("a send that ended without failing started an exchange with its receiver");
        let decided = {
            let admitted = Self::await_relay_admission(
                node,
                admission.updates(),
                self.receiver_gone(node, receiver_run),
                delivery.deadline,
                ask.timing.remote_relay_total_timeout,
            );
            tokio::pin!(admitted);
            nervix_primitives::select! {
                biased;
                decided = &mut admitted => decided,
                () = delivery.channel.cancelled() => {
                    Err(delivery.evicted(ask.attempt.delivery))
                }
            }
        };
        drop(admission);
        let Err(error) = decided else {
            ask.cancellation.disarm();
            if let Some(records) = records {
                records.admitted(receiver_run);
            }
            return AskEnd::Admitted;
        };
        self.settle_failed_ask(ask, records, error).await
    }

    /// Learns what became of an ask that failed with `error`, and settles the records of its rows
    /// by that.
    async fn settle_failed_ask(
        &self,
        ask: &mut OpenAsk<'_>,
        records: Option<WaitingRecords>,
        error: Report<RemoteDispatchError>,
    ) -> AskEnd {
        let Some(receiver_run) = ask.progress.receiver_run() else {
            // No send started an exchange, so the receiver holds no attempt of this ask and there
            // is nothing to cancel or reconcile there.
            ask.cancellation.disarm();
            if let Some(records) = records {
                records.take_back();
            }
            return AskEnd::Unsent(error);
        };
        let resolution = self
            .resolve_failed_relay_admission(
                ask.attempt,
                error,
                &mut ask.cancellation,
                ask.timing,
                ask.progress.earlier_run_may_have_admitted(),
            )
            .await;
        let error = match resolution {
            FailedRelayAdmissionResolution::Admitted => {
                if let Some(records) = records {
                    records.admitted(receiver_run);
                }
                return AskEnd::Admitted;
            }
            FailedRelayAdmissionResolution::Failed(error) => error,
            FailedRelayAdmissionResolution::Indeterminate(error) => {
                ask.attempt.route.reopen_delivery_channel();
                error
            }
        };
        if let Some(records) = records {
            records.take_back();
        }
        match error.current_context() {
            RemoteDispatchError::BodyInterrupted { .. }
            | RemoteDispatchError::AdmissionCancelled { .. } => AskEnd::PositionEnded(error),
            _ => AskEnd::Ended(error),
        }
    }

    /// Learn what became of a delivery whose send or admission wait failed, by cancelling it on
    /// its receiver, which answers with the attempt's status.
    ///
    /// The receiver's answer decides the outcome, even after the delivery's admission bound has
    /// passed: whether a live receiver admitted the rows decides whether anything is lost. A
    /// receiver that has not decided yet, and a cancellation that failed in transport while the
    /// receiver stays live, are asked again at the delivery's retry cadence, and each ask keeps the
    /// receiver's record of the attempt. The outcome stays indeterminate only when the receiver
    /// leaves the cluster, the run that held the attempt ended, which the run that replaced it
    /// answers for the channels it never opened, the transport refuses the cancellation for good,
    /// or failover withdrew the attempt's route from the receiver and this node cannot reach it.
    /// The cancellation guard then keeps cancelling it in the background. A forced swap can take
    /// the dispatch permits of a send to an unreachable former owner or consumer before it
    /// publishes the successor routes.
    async fn resolve_failed_relay_admission(
        &self,
        attempt: FailedRelayAttempt<'_>,
        original_error: Report<RemoteDispatchError>,
        cancellation_guard: &mut RelayCancellationGuard,
        timing: nervix_models::RemoteAckTiming,
        earlier_run_may_have_admitted: bool,
    ) -> FailedRelayAdmissionResolution {
        let FailedRelayAttempt {
            receiver: node_id,
            delivery,
            route,
        } = attempt;
        let indeterminate = |original_error: Report<RemoteDispatchError>| {
            FailedRelayAdmissionResolution::Indeterminate(
                Report::new(RemoteDispatchError::AdmissionIndeterminate {
                    target: node_id.clone(),
                    sequence: delivery.sequence,
                })
                .attach_printable(original_error),
            )
        };
        let mut waits = RuntimeReconnectBackoff {
            initial: timing.retry_interval(),
            next: timing.retry_interval(),
            max: timing.retry_ceiling(),
            settings: nervix_connector::RetryBackoffSettings::default(),
        };
        let target_left = self.interconnect.target_left(node_id);
        tokio::pin!(target_left);
        let withdrawn = self.receiver_route_withdrawn(node_id, route);
        tokio::pin!(withdrawn);
        let withdrawn_receiver = |original_error: Report<RemoteDispatchError>| {
            indeterminate(original_error.change_context(
                RemoteDispatchError::ReceiverRouteWithdrawn {
                    target: node_id.clone(),
                },
            ))
        };
        let status = loop {
            nervix_primitives::task::consume_budget().await;
            let answer = nervix_primitives::select! {
                biased;
                () = &mut target_left => return indeterminate(original_error),
                () = &mut withdrawn => return withdrawn_receiver(original_error),
                answer = self.interconnect.cancel_relay(node_id, delivery, timing) => answer,
            };
            match answer {
                Ok(
                    status @ (RelayAdmissionStatus::Admitted
                    | RelayAdmissionStatus::Rejected(_)
                    | RelayAdmissionStatus::OwnedElsewhere
                    | RelayAdmissionStatus::BodyInterrupted
                    | RelayAdmissionStatus::Cancelled
                    | RelayAdmissionStatus::Retired
                    | RelayAdmissionStatus::Indeterminate),
                ) => break status,
                Ok(
                    status @ (RelayAdmissionStatus::Reserved
                    | RelayAdmissionStatus::BodyReceived
                    | RelayAdmissionStatus::Unknown),
                ) => {
                    debug!(
                        target_node = %node_id,
                        sequence = delivery.sequence,
                        ?status,
                        "a relay cancellation its receiver has not decided is asked again"
                    );
                }
                Err(error) => {
                    if !error.current_context().is_transient() {
                        let report = error
                            .change_context(RemoteDispatchError::AdmissionCancellation {
                                target: node_id.clone(),
                                sequence: delivery.sequence,
                            })
                            .attach_printable(original_error);
                        return FailedRelayAdmissionResolution::Indeterminate(report);
                    }
                    debug!(
                        target_node = %node_id,
                        sequence = delivery.sequence,
                        error = %format_args!("{error:#}"),
                        "a relay cancellation is asked again while its receiver stays live"
                    );
                }
            }
            let ask_again = Instant::now()
                .checked_add(waits.take_next_delay())
                .assured("a wait bounded by the retry ceiling fits the monotonic clock");
            nervix_primitives::select! {
                biased;
                () = &mut target_left => return indeterminate(original_error),
                () = &mut withdrawn => return withdrawn_receiver(original_error),
                () = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Re-ask the status of a cancelled relay delivery. https://app.clickup.com/t/86bd8220c", sleep_until(ask_again)) => {}
            }
        };
        match status {
            RelayAdmissionStatus::Admitted => {
                cancellation_guard.disarm();
                FailedRelayAdmissionResolution::Admitted
            }
            RelayAdmissionStatus::Rejected(reason) => {
                cancellation_guard.disarm();
                FailedRelayAdmissionResolution::Failed(
                    original_error
                        .change_context(TransportError::RelayRejected(reason))
                        .change_context(RemoteDispatchError::AdmissionRejected {
                            target: node_id.clone(),
                        }),
                )
            }
            RelayAdmissionStatus::OwnedElsewhere => {
                cancellation_guard.disarm();
                if earlier_run_may_have_admitted {
                    indeterminate(original_error)
                } else {
                    FailedRelayAdmissionResolution::Failed(original_error.change_context(
                        RemoteDispatchError::OwnedElsewhere {
                            target: node_id.clone(),
                            sequence: delivery.sequence,
                        },
                    ))
                }
            }
            RelayAdmissionStatus::BodyInterrupted => {
                cancellation_guard.disarm();
                if earlier_run_may_have_admitted {
                    indeterminate(original_error)
                } else {
                    FailedRelayAdmissionResolution::Failed(original_error.change_context(
                        RemoteDispatchError::BodyInterrupted {
                            target: node_id.clone(),
                            sequence: delivery.sequence,
                        },
                    ))
                }
            }
            RelayAdmissionStatus::Cancelled => {
                cancellation_guard.disarm();
                if earlier_run_may_have_admitted {
                    indeterminate(original_error)
                } else {
                    FailedRelayAdmissionResolution::Failed(original_error.change_context(
                        RemoteDispatchError::AdmissionCancelled {
                            target: node_id.clone(),
                            sequence: delivery.sequence,
                        },
                    ))
                }
            }
            RelayAdmissionStatus::Retired | RelayAdmissionStatus::Indeterminate => {
                cancellation_guard.disarm();
                indeterminate(original_error)
            }
            RelayAdmissionStatus::Reserved
            | RelayAdmissionStatus::BodyReceived
            | RelayAdmissionStatus::Unknown => FailedRelayAdmissionResolution::Indeterminate(
                Report::new(RemoteDispatchError::AdmissionNonTerminal {
                    target: node_id.clone(),
                    sequence: delivery.sequence,
                })
                .attach_printable(original_error),
            ),
        }
    }

    /// Resolves once a forced swap withdrew `route` from `node_id` and this node's own probes
    /// cannot reach the run its record names.
    async fn receiver_route_withdrawn(&self, node_id: &ClusterNodeName, route: &RelayOutboundSlot) {
        route.route_withdrawn().await;
        self.run_probes.until_unreachable(node_id).await;
    }

    /// Resolves once the run of `node_id` with process epoch `receiver_run` is gone, as liveness
    /// and membership decide: membership removed the node, or a connection bound a newer run of it.
    async fn receiver_gone(
        &self,
        node_id: &ClusterNodeName,
        receiver_run: u64,
    ) -> Report<RemoteDispatchError> {
        nervix_primitives::select! {
            biased;
            () = self.interconnect.target_left(node_id) => {
                Report::new(RemoteDispatchError::TargetLeft {
                    target: node_id.clone(),
                })
            }
            () = self.interconnect.peer_run_ended(node_id, receiver_run) => {
                Report::new(RemoteDispatchError::ReceiverRunEnded {
                    target: node_id.clone(),
                })
            }
        }
    }

    /// Wait until `node_id` admits a delivery its receiver run granted.
    ///
    /// The receiver reports the delivery alive while it holds it unadmitted, and a receiver that is
    /// slow, or holds the delivery back for room, costs the delivery latency. The wait ends at the
    /// receiver's verdict, when `receiver_gone` resolves because that run is gone, or when
    /// `total_deadline`, the delivery's admission bound, passes.
    pub(super) async fn await_relay_admission(
        node_id: &ClusterNodeName,
        mut admission: watch::Receiver<RelayAdmissionUpdate>,
        receiver_gone: impl std::future::Future<Output = Report<RemoteDispatchError>>,
        total_deadline: Instant,
        total_timeout: Duration,
    ) -> error_stack::Result<(), RemoteDispatchError> {
        tokio::pin!(receiver_gone);
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                changed = admission.changed() => {
                    if changed.is_err() {
                        return Err(Report::new(RemoteDispatchError::AdmissionResponseClosed {
                            target: node_id.clone(),
                        }));
                    }
                    let update = admission.borrow_and_update().clone();
                    match update {
                        RelayAdmissionUpdate::Pending | RelayAdmissionUpdate::Alive => {}
                        RelayAdmissionUpdate::Admitted => return Ok(()),
                        RelayAdmissionUpdate::Rejected(reason) => {
                            return Err(Report::new(TransportError::RelayRejected(reason))
                                .change_context(RemoteDispatchError::AdmissionRejected {
                                    target: node_id.clone(),
                                }));
                        }
                    }
                }
                gone = &mut receiver_gone => return Err(gone),
                () = nervix_primitives::declare_timer!(deadline, "Bounds the wait by the operation's deadline", sleep_until(total_deadline)) => {
                    return Err(Report::new(RemoteDispatchError::AdmissionTotalTimeout {
                        target: node_id.clone(),
                        timeout: total_timeout,
                    }));
                }
            }
        }
    }

    /// Send `envelope` to `node_id` until it is delivered: an admission outcome, a record
    /// acknowledgement or a report another node waits for.
    ///
    /// A send waits for its connection for as long as the connection lives. A send that fails in
    /// transport is sent again as the interconnect's retry decides, while membership keeps the
    /// node: once a connection to the node returns, and after the retry back-off while the
    /// connection that carried the failure stays. The envelope ends unsent only once the node
    /// leaves the cluster, this node's runtime stops, or no later send can succeed: this node's
    /// transport shutting down or an envelope it cannot encode.
    pub(super) async fn dispatch(
        &self,
        node_id: &ClusterNodeName,
        envelope: Envelope,
    ) -> error_stack::Result<(), RemoteDispatchError> {
        self.dispatch_until_delivered(node_id, envelope, false)
            .await
    }

    /// [`Self::dispatch`], whose first send fails in transport when `fail_first` is set, as a
    /// scenario's fault injection makes a connection break under it.
    async fn dispatch_until_delivered(
        &self,
        node_id: &ClusterNodeName,
        envelope: Envelope,
        fail_first: bool,
    ) -> error_stack::Result<(), RemoteDispatchError> {
        let mut injected_failure = fail_first;
        let delivered = self
            .interconnect
            .retry_envelope(node_id, &envelope)
            .ended_by(self.registry.stop_token())
            .until_delivered(|| {
                let injected = std::mem::take(&mut injected_failure);
                let envelope = envelope.clone();
                async move {
                    if injected {
                        return Err(Report::new(TransportError::Io(std::io::Error::from(
                            std::io::ErrorKind::ConnectionReset,
                        ))));
                    }
                    self.interconnect.send(node_id, envelope).await
                }
            })
            .await;
        let Err(undelivered) = delivered else {
            return Ok(());
        };
        let target = node_id.clone();
        let context = match undelivered.end {
            RetryEnd::MemberLeft => RemoteDispatchError::TargetLeft { target },
            RetryEnd::CallerStopped => RemoteDispatchError::RuntimeStopped { target },
            RetryEnd::RunEnded
            | RetryEnd::TransportStopped
            | RetryEnd::DeadlinePassed
            | RetryEnd::Unavoidable => RemoteDispatchError::Send { target },
        };
        match undelivered.failure {
            Some(failure) => Err(failure.change_context(context)),
            None => Err(Report::new(context)),
        }
    }
}

/// An ask that was sent, or may have been, until it is known what became of it.
struct OpenAsk<'a> {
    attempt: FailedRelayAttempt<'a>,
    /// The policy the ask's delivery captured.
    timing: nervix_models::RemoteAckTiming,
    progress: RelaySendProgress,
    /// Asks the receiver to cancel the ask when its delivery is dropped.
    cancellation: RelayCancellationGuard,
}

/// Decides what follows from the failed send of one ask under `position`, by what `error` and
/// `progress` say about what the receiver holds of it.
fn judge_failed_send(
    node: &ClusterNodeName,
    position: RelayDelivery,
    error: Report<TransportError>,
    progress: &RelaySendProgress,
) -> FailedSend {
    let target = node.clone();
    let sequence = position.sequence;
    if let Some(too_large) = RemoteDispatchError::too_large(error.current_context(), node) {
        // The refusal answers for the send that met it. An earlier one that reached the receiver may
        // still hold the position, so what became of that one is learned before a part is asked for.
        if progress.may_be_held() {
            let context = RemoteDispatchError::Send { target };
            return FailedSend::Over(SendEnd::Failed(error.change_context(context)));
        }
        let refusal = error.change_context(too_large);
        return FailedSend::Over(SendEnd::NothingHeld(AskEnd::Smaller(refusal)));
    }
    let failure = match error.current_context() {
        TransportError::RelayBodyInterrupted
        | TransportError::RelayCancelled
        | TransportError::RelayOwnedElsewhere
            if progress.earlier_run_may_have_admitted() =>
        {
            let context = RemoteDispatchError::AdmissionIndeterminate { target, sequence };
            return FailedSend::Over(SendEnd::Undecidable(error.change_context(context)));
        }
        TransportError::RelayBodyInterrupted => {
            let context = RemoteDispatchError::BodyInterrupted { target, sequence };
            return FailedSend::Over(SendEnd::Failed(error.change_context(context)));
        }
        TransportError::RelayCancelled => {
            let context = RemoteDispatchError::AdmissionCancelled { target, sequence };
            return FailedSend::Over(SendEnd::Failed(error.change_context(context)));
        }
        TransportError::RelayOwnedElsewhere => {
            let context = RemoteDispatchError::OwnedElsewhere { target, sequence };
            return FailedSend::Over(SendEnd::Failed(error.change_context(context)));
        }
        TransportError::RelayGrantRefused(RelayGrantRefusal::ChannelUnopened)
            if progress.undecided_run().is_some() =>
        {
            // The run that took the batch's body no longer answers for the channel, and this one
            // never opened it, so no receiver can tell whether the batch was admitted.
            let context = RemoteDispatchError::AdmissionIndeterminate { target, sequence };
            return FailedSend::Over(SendEnd::Undecidable(error.change_context(context)));
        }
        TransportError::RelayGrantRefused(RelayGrantRefusal::ChannelUnopened) => {
            let context = RemoteDispatchError::GrantRefused {
                target,
                refusal: RelayGrantRefusal::ChannelUnopened,
            };
            return FailedSend::Over(SendEnd::NothingHeld(AskEnd::ChannelUnopened(
                error.change_context(context),
            )));
        }
        TransportError::RelayGrantRefused(refusal) => {
            let refusal = *refusal;
            let failure = RelaySendFailure::Refused(refusal);
            if refusal.is_capacity() && !progress.may_be_held() {
                let context = RemoteDispatchError::GrantRefused { target, refusal };
                return FailedSend::Over(SendEnd::NothingHeld(AskEnd::HeldBack {
                    failure,
                    error: error.change_context(context),
                }));
            }
            failure
        }
        transport => {
            if !transport.is_transient() {
                let context = RemoteDispatchError::Send { target };
                return FailedSend::Over(SendEnd::Failed(error.change_context(context)));
            }
            if !progress.may_be_held() {
                let context = RemoteDispatchError::Send { target };
                return FailedSend::Over(SendEnd::NothingHeld(AskEnd::HeldBack {
                    failure: RelaySendFailure::Transport,
                    error: error.change_context(context),
                }));
            }
            RelaySendFailure::Transport
        }
    };
    FailedSend::SameAgain { failure, error }
}

/// The instantiated relay a remote payload is delivered into: the boundary services that own it,
/// and the schema its Arrow batch must decode against.
pub(in crate::runtime) struct RemoteRelayTarget {
    pub(super) services: Arc<RelayBoundaryServices>,
    pub(super) schema: Arc<CompiledSchema>,
}

impl Runtime {
    /// The remote acknowledgement timing this node installed. An owner of held work keeps a clone
    /// from its creation, and reads its committed alive interval only once that work waits.
    pub(in crate::runtime) fn remote_ack_timing(&self) -> &SharedRemoteAckTiming {
        self.inner.remote_dispatch.ack_timing()
    }

    /// Waits until this node publishes `domain`'s routing, which the installation that started a
    /// task publishes once the task's whole domain is in place. The wait ends with whoever owns
    /// the waiting work: `None` once `stopped` resolves, as it does when that owner stops the work
    /// or drops it.
    pub(crate) async fn wait_for_domain_routing(
        &self,
        domain: &DomainName,
        stopped: impl std::future::Future<Output = ()>,
    ) -> Option<SharedDomainRouting> {
        nervix_primitives::select! {
            biased;
            routing = self.inner.domain_routings.published(domain) => Some(routing),
            () = stopped => None,
        }
    }

    /// Publishes how this node reaches its cluster, and with it the node's identity, once the node
    /// has joined the cluster. `interconnect` is the transport bound under this node's name.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a node attaches its remote dispatcher once, as it joins its cluster"
        )
    )]
    pub(crate) fn attach_remote_dispatcher(
        &self,
        cluster: Arc<cluster::ClusterHandle>,
        interconnect: Transport,
    ) {
        self.inner
            .fault_injection
            .register_relay_memory_owner(interconnect.node_id(), &self.inner.executor);
        // The transport is how this node learns that a receiver left or its run ended, which
        // gives up the acknowledgements that receiver admitted.
        let membership = interconnect.clone();
        let subscription_interest = cluster.subscription_interest_watch();
        let run_probes = cluster.run_probes_watch();
        let dispatcher = RemoteDispatcher {
            cluster,
            interconnect,
            held_deliveries: self
                .inner
                .executor
                .held_memory()
                .line(nervix_models::HeldMemoryHolder::Deliveries),
            executor: self.inner.executor.clone(),
            registry: self.inner.remote_dispatch.clone(),
            fault_injection: self.inner.fault_injection.clone(),
            local_intake: self.inner.local_intake.subscribe(),
            subscription_interest,
            run_probes,
        };
        self.inner
            .remote_dispatcher
            .store(Some(StdArc::new(dispatcher)));
        let registry = self.inner.remote_dispatch.clone();
        self.spawn_remote_ack_watcher_task(async move {
            registry.sweep_pending_acks(&membership).await;
        });
    }

    /// Whether `node_id` names this node. A node that has not joined a cluster has no name, so no
    /// node is local to it.
    pub(in crate::runtime) fn is_local_node(&self, node_id: &ClusterNodeName) -> bool {
        let dispatcher = self.inner.remote_dispatcher.load();
        let Some(dispatcher) = dispatcher.as_deref() else {
            return false;
        };
        dispatcher.local_node_id() == node_id
    }

    pub(super) async fn send_remote_relay_admission_outcome(
        &self,
        admission: &RemoteAckRegistration,
        outcome: RemoteAckOutcome,
    ) {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return;
        };
        if let Err(error) = dispatcher
            .dispatch(
                admission.registrar.node_id(),
                Envelope::Ack(admission.resolution(outcome)),
            )
            .await
        {
            warn!(
                target_node = %admission.registrar,
                admission_id = admission.ack_id,
                error = %format_args!("{error:#}"),
                "failed to return relay admission response"
            );
        }
    }

    pub(in crate::runtime) fn remote_stream_target(
        &self,
        routing: &DomainRoutingSnapshot,
        domain: &DomainName,
        relay: &RelayName,
    ) -> error_stack::Result<RemoteRelayTarget, RuntimeError> {
        let not_instantiated = || Report::new(RuntimeError::relay_not_instantiated(domain, relay));
        if routing.passive_only {
            return Err(not_instantiated());
        }
        let Some(services) = routing.relay_services.get(relay).cloned() else {
            return Err(not_instantiated());
        };
        let Some(schema) = routing.relay_schemas.get(relay).cloned() else {
            return Err(not_instantiated());
        };
        Ok(RemoteRelayTarget { services, schema })
    }

    /// The rows `remote` carries, decoded against `schema` and checked against the metadata and
    /// acknowledgement sidecars that travel with them, and the branch they belong to.
    ///
    /// The grant the body arrived under charged room to decode it. Once it is decoded, the body's
    /// charge keeps the body and the decoded columns, which the runtime holds until it has taken
    /// the batch in, and returns the decode room they did not need, so a delivery waiting for its
    /// relay's buffer holds no more relay memory than its data.
    pub(super) async fn decode_remote_rows(
        &self,
        schema: &CompiledSchema,
        remote: &mut RelayPayload,
    ) -> error_stack::Result<DecodedRemoteRows, RemoteRelayDecodeError> {
        remote
            .ack_timing
            .validate()
            .change_context(RemoteRelayDecodeError::AckTiming)?;
        let dispatcher = self.inner.remote_dispatcher.load();
        let decoded_limit = match dispatcher.as_ref() {
            Some(dispatcher) => dispatcher
                .interconnect
                .local_receive_bounds()
                .relay_decoded_bytes
                .get(),
            None => self.executor().limits().relay_decoded_bytes.as_u64(),
        };
        let batch = schema
            .decode_arrow_body(self.executor(), &mut remote.batch_ipc, decoded_limit)
            .await
            .change_context(RemoteRelayDecodeError::Body)?;
        remote
            .batch_ipc
            .keep_charge_for(batch_payload_bytes(batch.batch()));
        let rows = batch.batch().num_rows();
        if remote.metadata.len() != rows {
            return Err(Report::new(RemoteRelayDecodeError::MetadataCount {
                metadata: remote.metadata.len(),
                rows,
            }));
        }
        if remote.acks.len() != rows {
            return Err(Report::new(RemoteRelayDecodeError::AckCount {
                acks: remote.acks.len(),
                rows,
            }));
        }
        let key = match remote.branch.take() {
            Some(branch) => BranchKey::from_remote_key(branch.into_key())
                .change_context(RemoteRelayDecodeError::BranchKey)?,
            None => None,
        };
        Ok(DecodedRemoteRows { batch, key })
    }

    /// Checks that the unit a payload is addressed to is the unit of the relay its key lands in, so
    /// a batch never enters the buffer, presence or state of a partition that does not own its key.
    pub(super) fn check_remote_unit(
        services: &RelayBoundaryServices,
        key: &Option<BranchKey>,
        addressed: Unit,
    ) -> error_stack::Result<(), RemoteRelayDecodeError> {
        let owning = services
            .unit_of(key)
            .change_context(RemoteRelayDecodeError::Unit { addressed })?;
        if owning != addressed {
            return Err(Report::new(RemoteRelayDecodeError::Unit { addressed }));
        }
        Ok(())
    }

    /// Applies the outcome `resolver` returned for a registration of this node, for the loop that
    /// applies what peers sent in the order it arrived. The loop takes the next envelope only once
    /// this returns.
    pub(crate) async fn apply_remote_ack(
        &self,
        resolver: &ClusterNodeName,
        resolution: RemoteAckResolution,
    ) {
        if !resolution.outcome.is_progress() {
            self.fault_injection()
                .hold_unapplied_remote_acknowledgement_if_armed(resolver, &resolution.registration)
                .await;
        }
        self.handle_remote_ack_resolution(resolution);
    }

    /// Resolves the admission or record acknowledgement that `resolution` names.
    ///
    /// Only a registration this run of the node handed out is resolved. Receivers can keep
    /// resolving registrations after their registrar run ends. A new run can produce the same
    /// numeric route from its own positions and generations, so the full registrar identity fences
    /// those replies before routing them to the exact delivery generation and row this run holds.
    pub(crate) fn handle_remote_ack_resolution(&self, resolution: RemoteAckResolution) {
        let RemoteAckResolution {
            registration,
            outcome,
        } = resolution;
        let dispatcher = self.inner.remote_dispatcher.load();
        let Some(dispatcher) = dispatcher.as_deref() else {
            debug!(
                ack_id = registration.ack_id,
                registrar = %registration.registrar,
                "rejected a remote ack resolution before this node joined its cluster"
            );
            return;
        };
        if !dispatcher.registered(&registration) {
            debug!(
                ack_id = registration.ack_id,
                registrar = %registration.registrar,
                "rejected a remote ack resolution addressed to another run of this node"
            );
            return;
        }
        let ack_id = registration.ack_id;
        let found = match outcome {
            RemoteAckOutcome::Alive => self.inner.remote_dispatch.report_ack(ack_id),
            RemoteAckOutcome::Progress { sequence, parked } => self
                .inner
                .remote_dispatch
                .progress_ack(ack_id, sequence, parked),
            RemoteAckOutcome::Ack => self
                .inner
                .remote_dispatch
                .resolve_ack(ack_id, AckOutcome::Ack),
            RemoteAckOutcome::NoAck(error) => self
                .inner
                .remote_dispatch
                .resolve_ack(ack_id, AckOutcome::NoAck(error)),
        };
        if !found {
            debug!(
                ack_id,
                "received remote acknowledgement for an unknown registration"
            );
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the receiver batch owns the bounded set of row progress \
                                   futures that this stream polls")
    )]
    pub(super) fn spawn_remote_ack_watchers(
        &self,
        domain: DomainName,
        dispatcher: StdArc<RemoteDispatcher>,
        watches: Vec<RemoteAckWatch>,
        charge: RemoteAckWatchCharge,
        timing: nervix_models::RemoteAckTiming,
    ) {
        let fault_injection = self.inner.fault_injection.clone();
        let watcher = async move {
            // Each watch returns its share of the charge as it ends, so a held delivery finds room
            // as soon as rows are reported rather than when the whole batch is.
            let mut charge = charge;
            let mut pending = FuturesUnordered::new();
            for watch in watches {
                pending.push(wait_remote_ack_progress(watch, &timing));
            }
            while let Some((mut watch, progress)) = pending.next().await {
                let registrar = watch.registration.registrar.node_id();
                let live = fault_injection
                    .registrar_live_view_override(dispatcher.local_node_id(), registrar)
                    .unwrap_or_else(|| dispatcher.cluster.live_node_incarnation(registrar));
                let keeps_node = dispatcher.interconnect.target_is_live(registrar);
                let report = watch.next_report(progress, live, keeps_node, Instant::now());
                let outcome = match report {
                    RemoteAckWatchReport::Send(outcome) => outcome,
                    RemoteAckWatchReport::Release => {
                        debug!(domain = domain.as_str(), ack_id = watch.registration.ack_id,
                            target_node = %watch.registration.registrar,
                            registrar = ?watch.registrar,
                            "stopped reporting a remote ack whose registrar run was replaced or \
                             whose node left the cluster");
                        charge = charge.release_watch();
                        continue;
                    }
                };
                let ack = &watch.registration;
                let terminal = !outcome.is_progress();
                trace!(domain = domain.as_str(), ack_id = ack.ack_id, target_node = %ack.registrar,
                    terminal, "sending remote ack progress");
                if terminal {
                    fault_injection
                        .hold_unsent_remote_acknowledgement_if_armed(
                            dispatcher.local_node_id(),
                            ack,
                        )
                        .await;
                }
                let fail_first = terminal
                    && fault_injection.fails_remote_acknowledgement_send(
                        dispatcher.local_node_id(),
                        ack.registrar.node_id(),
                    );
                #[cfg(feature = "testing")]
                if terminal
                    && let Some(broken) = fault_injection.take_link_break(
                        ack.registrar.node_id(),
                        crate::fault_injection::LinkBreakRequest::RecordAcknowledgement,
                    )
                {
                    dispatcher
                        .interconnect
                        .break_link_on_next_acknowledgement_for_test(
                            ack.registrar.node_id().clone(),
                            broken,
                        );
                }
                if let Err(error) = dispatcher
                    .dispatch_until_delivered(
                        ack.registrar.node_id(),
                        Envelope::Ack(ack.resolution(outcome)),
                        fail_first,
                    )
                    .await
                {
                    if let RemoteDispatchError::TargetLeft { .. } = error.current_context() {
                        debug!(domain = domain.as_str(), ack_id = ack.ack_id,
                            target_node = %ack.registrar,
                            "stopped returning remote ack progress to a node that left the cluster");
                    } else {
                        warn!(domain = domain.as_str(), ack_id = ack.ack_id,
                            target_node = %ack.registrar, error = %format_args!("{error:#}"),
                            "failed to return remote ack progress");
                    }
                }
                if terminal {
                    // The registrar's node took the outcome or left the cluster, so the row's root
                    // stops counting here.
                    drop(watch);
                    charge = charge.release_watch();
                } else {
                    pending.push(wait_remote_ack_progress(watch, &timing));
                }
            }
        };
        self.spawn_remote_ack_watcher_task(watcher);
    }

    fn spawn_remote_ack_watcher_task(
        &self,
        task: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        let shutdown = self.inner.remote_ack_watcher_shutdown.clone();
        if shutdown.is_cancelled() {
            return;
        }
        self.inner.remote_ack_watcher_tasks.spawn(async move {
            nervix_primitives::select! {
                biased;
                _ = shutdown.cancelled() => {}
                _ = task => {}
            }
        });
    }

    /// The graph nodes that read each relay on other cluster nodes, as `revision` places them.
    ///
    /// They are planned for every relay, whether this node owns a unit of it or not: the parts of a
    /// unit that left this node still hand their batches to the unit's readers.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the typed revision supplies bounded iteration over its \
                                   installed emitter and entrypoint plans")
    )]
    pub(in crate::runtime) fn remote_runtime_consumers_for_revision(
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
    ) -> HashMap<RelayName, RemoteRuntimeConsumers> {
        let mut consumers = HashMap::<RelayName, RemoteRuntimeConsumers>::new();
        // Edge nodes read every unit of a relay; a processor unit reads its matching one.
        for spec in &revision.processors.processors {
            let identity = NodeRef::new(spec.spec.kind, spec.spec.processor.clone());
            let Some(node) = revision.nodes.get(&identity) else {
                continue;
            };
            for unit in node.units.keys().copied() {
                // A unit retained from the previous partition count takes no new input.
                if node.is_holding_unit(unit) {
                    continue;
                }
                let target_node = node.unit_execution_node(unit);
                if target_node == Some(local_node_id) {
                    continue;
                }
                for relay in &spec.spec.input_relays {
                    consumers.entry(relay.clone()).or_default().add(
                        target_node,
                        &identity,
                        spec.spec.mode,
                        ReadUnits::one(unit),
                    );
                }
            }
        }
        Self::add_emitter_remote_consumers(revision, local_node_id, &mut consumers);
        for plan in revision.entrypoints.reingestors() {
            let identity = NodeRef::new(ModelKind::Reingestor, ModelName::from(&plan.name));
            let node = revision
                .nodes
                .get(&identity)
                .assured("every caller passes the entrypoint plans decided from this schedule");
            let target_node = node.execution_node();
            if target_node == Some(local_node_id) {
                continue;
            }
            for input in &plan.inputs {
                consumers.entry(input.relay.clone()).or_default().add(
                    target_node,
                    &identity,
                    plan.mode,
                    ReadUnits::Every,
                );
            }
        }
        consumers
    }
}

#[cfg(test)]
#[path = "remote_dispatch_properties.rs"]
mod properties;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;

#[cfg(test)]
#[path = "remote_dispatch_receiver_restart_tests.rs"]
mod receiver_restart_tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "remote_dispatch_shuttle_tests.rs"]
mod shuttle_tests;
