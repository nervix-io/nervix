//! Remote relay dispatch, admission, and acknowledgement coordination.
//!
//! Layer: data plane.
//!
//! - **Owns.** Relay wire encoding and decoding, epoch-scoped admission reconciliation,
//!   cancellation, progress handling, and remote acknowledgement correlation.
//! - **Depends on.** Branch-local relay boundaries, execution admission, cluster membership, and
//!   the authenticated interconnect.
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

use std::ops::Range;

use error_stack::ResultExt as _;
use nervix_interconnect::{
    RelayGrantRefusal, RelayQuestion, RelaySendProgress, RelayUndecidedRun, RemoteAckWatchCharge,
    RetryEnd, TransportError,
};

use super::{
    relay_batch_delivery::{BatchDelivery, DeliveryEnd},
    relay_boundary::{
        RelayDeliveryChannel, SubscriptionChannels, UnusedRelayPosition, payload_branch,
    },
    relay_delivery_charge::{DeliveryCourse, OutboundQuestion, PreparationStep},
    relay_held_messages::RelayHeldMessages,
    relay_send_attempts::{RelaySendAttempts, RelaySendEnd, RelaySendFailure, RelaySendStep},
    relay_slicing::{EncodedRelayBody, OutboundRelayBody},
    remote_ack_owner::RecordsReturn,
    remote_ack_registrar::{RegistrarLook, RegistrarPresence},
    remote_ack_watcher::RemoteAckWatcher,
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

/// The run of a delivery's receiver that admitted it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RelayAdmitted {
    /// The process epoch of the receiver run that admitted the delivery, and that holds the
    /// acknowledgement watches of its rows.
    pub(super) receiver_run: u64,
}

/// What became of a delivery whose send or admission wait failed.
enum FailedRelayAdmissionResolution {
    Admitted,
    /// The receiver decided the delivery's position without admitting the batch. The channel's next
    /// position follows it.
    Failed(Report<RemoteDispatchError>),
    /// No run was handed the batch, so none admitted it. The receiver does not tell where the
    /// delivery's position stands, so its channel goes on from a fresh opening.
    Unsent(Report<RemoteDispatchError>),
    /// A run that was handed the batch may have admitted it, and nothing tells any more.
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
    #[error("remote correlation capacity ({capacity}) is exhausted")]
    CorrelationCapacity { capacity: usize },
    #[error("remote correlation identity space is exhausted")]
    CorrelationIdentityExhausted,
    #[error("remote acknowledgement owner could not reserve relay memory")]
    CorrelationMemory,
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
    /// The rows after the parts of a batch that went last waited for the answers to those parts,
    /// and none came for as long as a delivery may take.
    #[error(
        "node '{target}' answered no row of the last parts of a relay batch for {timeout:?}, and \
         the rows after them go only once it has"
    )]
    PartsUnanswered {
        target: ClusterNodeName,
        timeout: Duration,
    },
    /// The receiver left the cluster before the delivery reached it, and this node is stopping,
    /// so the delivery awaits neither its return nor a route that replaces it.
    #[error(
        "this node is stopping, so it awaits neither the return of node '{target}' nor a route \
         that replaces it"
    )]
    ReceiverLeftWhileStopping { target: ClusterNodeName },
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
    /// The delivery ended after an exchange with its receiver had started, and no run of the
    /// receiver admitted it or ever will: the receiver confirmed that, or no run was handed the
    /// batch.
    #[error("relay delivery {sequence} ended before node '{target}' admitted it")]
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
    /// Whether the delivery this error ended is known to have left every row it still carried
    /// unadmitted: no run of its receiver admitted one, and none can any more. Those rows can
    /// go to another owner without reaching two.
    pub(super) fn leaves_rows_unadmitted(&self) -> bool {
        matches!(self, Self::Unreached { .. } | Self::Unadmitted { .. })
    }

    /// What `refusal` asks of a batch for `target` that was too large as it was sent, or `None`
    /// when the refusal is not about the batch's size. `sender` is the node that sends it.
    fn too_large(
        refusal: &TransportError,
        sender: &ClusterNodeName,
        target: &ClusterNodeName,
    ) -> Option<Self> {
        match refusal {
            TransportError::RelayBoundsRefused(bounds) => Some(Self::ReceiveBounds {
                target: target.clone(),
                bounds: *bounds,
            }),
            TransportError::RelayRowDescriptions { .. } => Some(Self::DescriptionLimit {
                target: target.clone(),
                limited_by: sender.clone(),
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

    /// Whether the batch goes through in smaller parts. Nothing of it reached its receiver, which
    /// holds no attempt of the delivery, so the first part takes the delivery's position.
    pub(super) fn asks_for_parts(&self) -> bool {
        matches!(
            self,
            Self::ReceiveBounds { .. } | Self::DescriptionLimit { .. }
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
struct DecodedRemoteRows {
    batch: RuntimeRecordBatch,
    key: Option<BranchKey>,
}

#[derive(Debug, Clone)]
pub(super) enum RelayAdmissionUpdate {
    Pending,
    Alive,
    Admitted,
    Rejected(String),
}

/// A relay delivery as the transport hands it to the runtime, for tests that build one themselves.
#[cfg(test)]
pub(super) struct GrantedRelayPayload {
    payload: RelayPayload,
    ack_watches: Option<RemoteAckWatchCharge>,
}

struct RemoteRelayAdmissionContext<'a> {
    registration: &'a RemoteAckRegistration,
    transport: &'a RelayAdmission,
    admitted: &'a mut bool,
}

/// Completes once the transport has cancelled the delivery `admission` belongs to.
async fn until_delivery_cancelled(admission: Option<&RemoteRelayAdmissionContext<'_>>) {
    match admission {
        Some(admission) => admission.transport.cancelled().await,
        None => std::future::pending().await,
    }
}

/// One row's receiver-side acknowledgement, owned by the batch that admitted it. The batch
/// multiplexes progress and keepalive polls so a wide relay frame does not create a task per row.
pub(super) struct RemoteAckWatch {
    /// Keeps the row's answer counted in the row's branch once there is one, so the watch ends only
    /// when the registrar has the answer or can take it no more.
    pub(super) completion: AckCompletion,
    pub(super) registration: RemoteAckRegistration,
    pub(super) registrar: RegistrarPresence,
}

/// What one look at a receiver's acknowledgement watch sends to its registrar.
pub(super) enum RemoteAckWatchReport {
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
    pub(super) fn next_report(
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

/// An outbound delivery retains every registration until admission, or resolves its held shares
/// negatively when the delivery future is cancelled. Accepted rows pass to their delivery owner.
pub(super) struct PendingRemoteAckDelivery {
    registry: Arc<RemoteDispatchRegistry>,
    registrations: Vec<Option<RemoteAckRegistration>>,
    admitted_rows: usize,
}

/// What ended the wait of a relay owner that leaves this node for a reader's node that had left the
/// cluster before any send of the owner's batch reached it.
enum DepartedReaderWait {
    /// Membership lists the reader's node live again.
    ReaderReturned,
    /// The reader's node is not to be expected back: it has failed this node's probes for the whole
    /// node-unavailability interval, or it is no member of the cluster any more.
    ReaderLost,
    /// The route to the reader ended.
    RouteEnded,
    /// This node is stopping. When every node stops, no reader's node comes back.
    NodeStopping,
    /// The delivery's admission bound passed first.
    BoundPassed,
}

/// The producer can be aborted while admission is unresolved, so its shared channel must start
/// a fresh sequence before another producer can use the gate again.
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

impl PendingRemoteAckDelivery {
    /// The records of one delivery's rows, stored under `registrations` in `registry`, none of
    /// them admitted yet.
    pub(super) fn new(
        registry: Arc<RemoteDispatchRegistry>,
        registrations: Vec<Option<RemoteAckRegistration>>,
    ) -> Self {
        Self {
            registry,
            registrations,
            admitted_rows: 0,
        }
    }

    pub(super) fn registrations(&self) -> &[Option<RemoteAckRegistration>] {
        &self.registrations
    }

    /// Records that the receiver run with process epoch `receiver_run` admitted every row.
    pub(super) fn admit(&mut self, receiver_run: u64) {
        self.admit_prefix(self.registrations.len(), receiver_run);
    }

    pub(super) fn admitted_rows(&self) -> usize {
        self.admitted_rows
    }

    /// Records that the receiver run with process epoch `receiver_run` admitted the rows up to
    /// `rows`: their acknowledgements now wait for that run, while it lasts.
    pub(super) fn admit_prefix(&mut self, rows: usize, receiver_run: u64) {
        assert!(rows >= self.admitted_rows && rows <= self.registrations.len());
        self.registry
            .admit_acks(&self.registrations[self.admitted_rows..rows], receiver_run);
        self.admitted_rows = rows;
    }

    /// The return of the records this delivery stored, once every one of them ended, or `None` when
    /// they have returned already or no row had one to store.
    pub(super) fn records_return(&self) -> Option<RecordsReturn> {
        let stored = self.registrations.iter().flatten().next()?;
        self.registry.records_return(stored.ack_id)
    }

    /// Hands the records of the rows no receiver admitted, or can still admit, back to the delivery
    /// that carries them next: their forwarded shares end, and the records stay undecided rather
    /// than failing as a delivery that ended before admission fails them.
    pub(super) fn release_unadmitted(mut self) {
        for registration in self.registrations[self.admitted_rows..].iter().flatten() {
            self.registry.release_ack(registration.ack_id);
        }
        self.admitted_rows = self.registrations.len();
    }
}

impl Drop for PendingRemoteAckDelivery {
    fn drop(&mut self) {
        for registration in self.registrations[self.admitted_rows..].iter().flatten() {
            self.registry.resolve_ack(
                registration.ack_id,
                AckOutcome::NoAck("remote delivery ended before admission".to_string()),
            );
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
        self.live_node_incarnation(identity.node_id()) == Some(identity.incarnation())
    }

    /// The run of `node_id` the member list names, while it lists the node as live.
    pub(super) fn live_node_incarnation(
        &self,
        node_id: &ClusterNodeName,
    ) -> Option<ClusterNodeIncarnation> {
        self.cluster.live_node_incarnation(node_id)
    }

    /// A registration numbered in this process that names this run of the node, so its resolution
    /// can only ever resolve the entry registered under it here.
    pub(super) fn registration(&self, ack_id: u64) -> RemoteAckRegistration {
        RemoteAckRegistration {
            ack_id,
            registrar: ClusterNodeIdentity::new(
                self.local_node_id().clone(),
                self.local_node_incarnation(),
            ),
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
        let id = self
            .registry
            .register_ack(&self.executor, receiver.clone(), acks)?;
        Ok(self.registration(id))
    }

    /// The instant a delivery starting now must be admitted by: one bound covers taking its charge,
    /// holding its grant and waiting for its admission.
    pub(super) fn delivery_deadline(&self, timing: nervix_models::RemoteAckTiming) -> Instant {
        Instant::now()
            .checked_add(timing.remote_relay_total_timeout)
            .assured("the fixed relay admission bound fits the monotonic clock")
    }

    pub(super) fn forwarded_ack(acks: &AckSet) -> AckSet {
        acks.attached()
    }

    pub(super) fn clear_pending_ack(&self, registration: &RemoteAckRegistration) {
        self.registry.clear_ack(registration.ack_id);
    }

    /// Registers a relay admission to be resolved by the node the returned registration is sent
    /// to, and returns the updates its resolutions publish.
    pub(super) fn register_pending_relay_admission(
        &self,
    ) -> error_stack::Result<
        (RemoteAckRegistration, watch::Receiver<RelayAdmissionUpdate>),
        RemoteDispatchError,
    > {
        let (id, receiver) = self.registry.register_admission()?;
        Ok((self.registration(id), receiver))
    }

    pub(super) fn clear_pending_relay_admission(&self, registration: &RemoteAckRegistration) {
        self.registry.clear_ack(registration.ack_id);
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

    /// Send `payload` to `node_id` and wait for its runtime admission there, and return the
    /// receiver run that admitted it.
    ///
    /// Nothing but the delivery's own outcome ends it: its receiver admitting or refusing it, its
    /// receiver leaving the cluster or its run ending, its route changing, the relay owner that
    /// sends it leaving this node while its receiver answers none of this node's probes, or
    /// `deadline`, the delivery's admission bound, passing. A receiver that is slow or applies
    /// backpressure holds the delivery back for as long as that takes, and so does one that does
    /// not list this node as a live member yet. So does a reader's node that left the cluster
    /// before it was handed the batch, where the owner that sends it leaves this node, until that
    /// reader's node is back or lost.
    pub(super) async fn dispatch_admitted_relay_payload(
        &self,
        node_id: &ClusterNodeName,
        payload: &mut RelayPayload,
        question: &mut OutboundQuestion,
        channel: RelayDeliveryChannel<'_>,
        deadline: Instant,
    ) -> error_stack::Result<RelayAdmitted, RemoteDispatchError> {
        let mut interrupted =
            InterruptedRelayDelivery(channel.has_producer().then_some(channel.slot));
        let mut waits = RuntimeReconnectBackoff {
            initial: payload.ack_timing.retry_interval(),
            next: payload.ack_timing.retry_interval(),
            max: payload.ack_timing.retry_ceiling(),
            settings: nervix_connector::RetryBackoffSettings::default(),
        };
        let mut reopened_unopened = false;
        let result = loop {
            nervix_primitives::task::consume_budget().await;
            let error = match self
                .dispatch_admitted_relay_attempt(node_id, payload, question, channel, deadline)
                .await
            {
                Ok(admitted) => break Ok(admitted),
                Err(error) => error,
            };
            match error.current_context() {
                RemoteDispatchError::BodyInterrupted { .. }
                | RemoteDispatchError::AdmissionCancelled { .. } => {
                    if Instant::now() >= deadline {
                        break Err(error.change_context(
                            RemoteDispatchError::AdmissionTotalTimeout {
                                target: node_id.clone(),
                                timeout: payload.ack_timing.remote_relay_total_timeout,
                            },
                        ));
                    }
                    // The receiver has made this position terminal before admission, or it can tell
                    // nothing of a batch no run was handed. Keep the batch and its ACKs under the
                    // same channel gate, but use the next position.
                    let retry_at = Instant::now()
                        .checked_add(waits.take_next_delay())
                        .assured("a wait bounded by the retry ceiling fits the monotonic clock")
                        .min(deadline);
                    nervix_primitives::select! {
                        biased;
                        () = channel.cancelled() => {
                            break Err(error.change_context(RemoteDispatchError::Unadmitted {
                                target: node_id.clone(),
                                sequence: payload.delivery.sequence,
                            }));
                        }
                        () = nervix_primitives::expect_lint!(nervix::undeclared_timer, "The next delivery position waits on the resend delay after an interrupted body. https://app.clickup.com/t/86bd8220c", sleep_until(retry_at)) => {}
                    }
                    if Instant::now() >= deadline {
                        break Err(error.change_context(
                            RemoteDispatchError::AdmissionTotalTimeout {
                                target: node_id.clone(),
                                timeout: payload.ack_timing.remote_relay_total_timeout,
                            },
                        ));
                    }
                    payload.delivery = channel.slot.next_delivery_with_policy(payload.ack_timing);
                    reopened_unopened = false;
                }
                RemoteDispatchError::GrantRefused {
                    refusal: RelayGrantRefusal::ChannelUnopened,
                    ..
                } if payload.delivery.sequence != 0 && !reopened_unopened => {
                    if Instant::now() >= deadline {
                        break Err(error.change_context(
                            RemoteDispatchError::AdmissionTotalTimeout {
                                target: node_id.clone(),
                                timeout: payload.ack_timing.remote_relay_total_timeout,
                            },
                        ));
                    }
                    // No run admitted the batch: none took its body without refusing it. A fresh
                    // channel starts at zero, so it needs no further reopening attempt.
                    Err::<RelayAdmitted, _>(error).discarded(
                        "the unopened channel admitted no body; its one fresh-channel attempt \
                         supplies the outcome",
                    );
                    channel.slot.reopen_delivery_channel();
                    payload.delivery = channel.slot.next_delivery_with_policy(payload.ack_timing);
                    reopened_unopened = true;
                }
                RemoteDispatchError::Unreached { .. } | RemoteDispatchError::Unadmitted { .. }
                    if payload.route.kind() == RelayPayloadKind::Routed
                        && channel.slot.is_withdrawn()
                        && RemoteDispatchError::receiver_left(&error) =>
                {
                    let given_up = match self
                        .wait_for_departed_reader(node_id, channel, deadline)
                        .await
                    {
                        DepartedReaderWait::ReaderReturned => {
                            payload.delivery =
                                channel.slot.next_delivery_with_policy(payload.ack_timing);
                            reopened_unopened = false;
                            continue;
                        }
                        DepartedReaderWait::RouteEnded => break Err(error),
                        DepartedReaderWait::ReaderLost => {
                            RemoteDispatchError::ReceiverRouteWithdrawn {
                                target: node_id.clone(),
                            }
                        }
                        DepartedReaderWait::NodeStopping => {
                            RemoteDispatchError::ReceiverLeftWhileStopping {
                                target: node_id.clone(),
                            }
                        }
                        DepartedReaderWait::BoundPassed => {
                            RemoteDispatchError::AdmissionTotalTimeout {
                                target: node_id.clone(),
                                timeout: payload.ack_timing.remote_relay_total_timeout,
                            }
                        }
                    };
                    break Err(error.change_context(given_up));
                }
                _ => break Err(error),
            }
        };
        interrupted.0 = None;
        result
    }

    /// Waits for `node_id`, a reader's node that left the cluster before it was handed a batch, on
    /// behalf of the relay owner that sends the batch along `channel` and that a forced swap ends.
    ///
    /// Any other owner gives such a batch up at once and serves on. This one ends when it has
    /// handed on what it holds, and what it gives up is lost where the batch's source does not send
    /// it again. The node may well be there: this one is often ended because it was frozen, and
    /// when it wakes it lists every other node as gone until it hears from each again. So the
    /// batch waits for as long as the reader's node can be expected back, within `deadline`, the
    /// delivery's admission bound.
    ///
    /// Few deliveries ever wait here, so the wait is on the heap. Held in place it would take its
    /// room in the future of every delivery.
    fn wait_for_departed_reader<'a>(
        &'a self,
        node_id: &'a ClusterNodeName,
        channel: RelayDeliveryChannel<'a>,
        deadline: Instant,
    ) -> BoxFuture<'a, DepartedReaderWait> {
        Box::pin(async move {
            nervix_primitives::select! {
                biased;
                () = channel.cancelled() => DepartedReaderWait::RouteEnded,
                () = self.interconnect.target_returned(node_id) => {
                    DepartedReaderWait::ReaderReturned
                }
                () = self.node_stops() => DepartedReaderWait::NodeStopping,
                () = self.run_probes.until_lost(node_id) => DepartedReaderWait::ReaderLost,
                () = nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait by the operation's deadline",
                    sleep_until(deadline)
                ) => DepartedReaderWait::BoundPassed,
            }
        })
    }

    async fn dispatch_admitted_relay_attempt(
        &self,
        node_id: &ClusterNodeName,
        payload: &mut RelayPayload,
        question: &mut OutboundQuestion,
        channel: RelayDeliveryChannel<'_>,
        deadline: Instant,
    ) -> error_stack::Result<RelayAdmitted, RemoteDispatchError> {
        if channel.slot.cancellation().is_cancelled() {
            // Nothing of this delivery was sent, so its receiver holds no attempt of it, and the
            // channel's next delivery takes its unused position.
            drop(UnusedRelayPosition::new(channel.slot, payload.delivery));
            return Err(Report::new(RemoteDispatchError::BranchEvicted {
                target: node_id.clone(),
                sequence: payload.delivery.sequence,
            })
            .change_context(RemoteDispatchError::Unreached {
                target: node_id.clone(),
                sequence: payload.delivery.sequence,
            }));
        }
        let delivery = payload.delivery;
        let kind = payload.route.kind();
        #[cfg(feature = "testing")]
        if self
            .fault_injection
            .take_relay_body_interruption(self.local_node_id(), &payload.domain)
        {
            self.interconnect
                .interrupt_next_relay_body_for_test(payload.domain.clone());
        }
        let mut cancellation_guard = self.interconnect.relay_cancellation_guard(
            node_id.clone(),
            delivery,
            payload.ack_timing,
        );
        let (registration, admission) = self.register_pending_relay_admission()?;
        payload.admission = Some(registration.clone());
        let progress = RelaySendProgress::default();
        let dispatch_result = {
            // The attempt asks with the question the delivery holds for this position and
            // admission, written into the room the delivery's charge took for it, so it never
            // waits for memory others can take; every send of the attempt asks with the same
            // bytes.
            let payload = &*payload;
            let progress = &progress;
            let course = DeliveryCourse {
                node: node_id,
                channel,
                deadline,
                timing: payload.ack_timing,
                // The delivery counted what the attempt uses.
                parts_memory: None,
            };
            let dispatch = async move {
                let asked = question
                    .asked_by(&self.interconnect, course, payload)
                    .await?;
                self.dispatch_relay_payload(node_id, payload, asked, deadline, progress)
                    .await
            };
            tokio::pin!(dispatch);
            nervix_primitives::select! {
                biased;
                result = &mut dispatch => result,
                given_up = self.sender_gives_up(node_id, delivery.sequence, kind, channel) => {
                    Err(given_up)
                },
            }
        };
        if let Err(error) = dispatch_result {
            self.clear_pending_relay_admission(&registration);
            match error.current_context() {
                // The receiver holds nothing of the delivery to cancel or reconcile.
                RemoteDispatchError::ReceiveBounds { .. }
                | RemoteDispatchError::DescriptionLimit { .. }
                | RemoteDispatchError::GrantRefused {
                    refusal: RelayGrantRefusal::ChannelUnopened,
                    ..
                } => {
                    cancellation_guard.disarm();
                    return Err(error);
                }
                // The receiver's run never opened the channel, so it has nothing to cancel either,
                // and no run that could decide the delivery answers for it any more.
                RemoteDispatchError::AdmissionIndeterminate { .. } => {
                    cancellation_guard.disarm();
                    channel.slot.reopen_delivery_channel();
                    return Err(error);
                }
                _ => {}
            }
            let Some(receiver_run) = progress.receiver_run() else {
                // No send started an exchange, so the receiver holds no attempt of this delivery
                // and there is nothing to cancel or reconcile there. The delivery's position on
                // its channel was never used, so the channel's next delivery takes it.
                cancellation_guard.disarm();
                drop(UnusedRelayPosition::new(channel.slot, delivery));
                return Err(error.change_context(RemoteDispatchError::Unreached {
                    target: node_id.clone(),
                    sequence: delivery.sequence,
                }));
            };
            let resolution = self
                .resolve_failed_relay_admission(
                    FailedRelayAttempt {
                        receiver: node_id,
                        delivery,
                        route: channel.slot,
                    },
                    error,
                    &mut cancellation_guard,
                    payload.ack_timing,
                    progress.undecided(),
                )
                .await;
            return match resolution {
                FailedRelayAdmissionResolution::Admitted => Ok(RelayAdmitted { receiver_run }),
                FailedRelayAdmissionResolution::Failed(error) => Err(error),
                FailedRelayAdmissionResolution::Unsent(error)
                | FailedRelayAdmissionResolution::Indeterminate(error) => {
                    channel.slot.reopen_delivery_channel();
                    Err(error)
                }
            };
        }
        let receiver_run = progress
            .receiver_run()
            .verified("a send that ended without failing started an exchange with its receiver");
        let admitted = Self::await_relay_admission(
            node_id,
            admission,
            self.receiver_gone(node_id, receiver_run),
            deadline,
            payload.ack_timing.remote_relay_total_timeout,
        );
        tokio::pin!(admitted);
        let result = nervix_primitives::select! {
            biased;
            result = &mut admitted => result,
            given_up = self.sender_gives_up(node_id, delivery.sequence, kind, channel) => {
                Err(given_up)
            },
        };
        if let Err(error) = result {
            self.clear_pending_relay_admission(&registration);
            let resolution = self
                .resolve_failed_relay_admission(
                    FailedRelayAttempt {
                        receiver: node_id,
                        delivery,
                        route: channel.slot,
                    },
                    error,
                    &mut cancellation_guard,
                    payload.ack_timing,
                    progress.undecided(),
                )
                .await;
            return match resolution {
                FailedRelayAdmissionResolution::Admitted => Ok(RelayAdmitted { receiver_run }),
                FailedRelayAdmissionResolution::Failed(error) => Err(error),
                FailedRelayAdmissionResolution::Unsent(error)
                | FailedRelayAdmissionResolution::Indeterminate(error) => {
                    channel.slot.reopen_delivery_channel();
                    Err(error)
                }
            };
        }
        cancellation_guard.disarm();
        Ok(RelayAdmitted { receiver_run })
    }

    /// Learn what became of a delivery whose send or admission wait failed, by cancelling it on
    /// its receiver, which answers with the attempt's status.
    ///
    /// The receiver's answer decides the outcome, even after the delivery's admission bound has
    /// passed: whether a live receiver admitted the rows decides whether anything is lost. A
    /// receiver that has not decided yet, and a cancellation that failed in transport while the
    /// receiver stays live, are asked again at the delivery's retry cadence, and each ask keeps the
    /// receiver's record of the attempt. No answer comes when the receiver leaves the cluster, the
    /// run that held the attempt ended, which the run that replaced it answers for the channels it
    /// never opened, the transport refuses the cancellation for good, or failover withdrew the
    /// attempt's route from the receiver and this node cannot reach it. A batch that a run was
    /// handed, as `undecided` says, stays indeterminate then. One that no run was handed was
    /// admitted by none, so it needs no answer. The cancellation guard keeps cancelling either in
    /// the background. A forced swap can take the dispatch permits of a send to an unreachable
    /// former owner or consumer before it publishes the successor routes.
    async fn resolve_failed_relay_admission(
        &self,
        attempt: FailedRelayAttempt<'_>,
        original_error: Report<RemoteDispatchError>,
        cancellation_guard: &mut RelayCancellationGuard,
        timing: nervix_models::RemoteAckTiming,
        undecided: RelayUndecidedRun,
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
        // No answer of the receiver comes any more, for the reason `cause` names.
        let unanswered = |cause: Report<RemoteDispatchError>| match undecided {
            RelayUndecidedRun::NoRun => FailedRelayAdmissionResolution::Unsent(
                cause.change_context(RemoteDispatchError::Unadmitted {
                    target: node_id.clone(),
                    sequence: delivery.sequence,
                }),
            ),
            RelayUndecidedRun::Addressed | RelayUndecidedRun::Earlier => indeterminate(cause),
        };
        let mut waits = RuntimeReconnectBackoff {
            initial: timing.retry_interval(),
            next: timing.retry_interval(),
            max: timing.retry_ceiling(),
            settings: nervix_connector::RetryBackoffSettings::default(),
        };
        let target_left = self.interconnect.target_left(node_id);
        tokio::pin!(target_left);
        let departed_receiver = |original_error: Report<RemoteDispatchError>| {
            unanswered(
                original_error.change_context(RemoteDispatchError::TargetLeft {
                    target: node_id.clone(),
                }),
            )
        };
        let withdrawn = self.receiver_route_withdrawn(node_id, route);
        tokio::pin!(withdrawn);
        let withdrawn_receiver = |original_error: Report<RemoteDispatchError>| {
            unanswered(
                original_error.change_context(RemoteDispatchError::ReceiverRouteWithdrawn {
                    target: node_id.clone(),
                }),
            )
        };
        let status = loop {
            nervix_primitives::task::consume_budget().await;
            let answer = nervix_primitives::select! {
                biased;
                () = &mut target_left => return departed_receiver(original_error),
                () = &mut withdrawn => return withdrawn_receiver(original_error),
                answer = self.interconnect.cancel_relay(node_id, delivery, timing) => answer,
            };
            match answer {
                Ok(
                    status @ (RelayAdmissionStatus::Admitted
                    | RelayAdmissionStatus::Rejected(_)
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
                        return match undecided {
                            RelayUndecidedRun::NoRun => unanswered(report),
                            RelayUndecidedRun::Addressed | RelayUndecidedRun::Earlier => {
                                FailedRelayAdmissionResolution::Indeterminate(report)
                            }
                        };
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
                () = &mut target_left => return departed_receiver(original_error),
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
            RelayAdmissionStatus::BodyInterrupted => {
                cancellation_guard.disarm();
                if undecided == RelayUndecidedRun::Earlier {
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
                if undecided == RelayUndecidedRun::Earlier {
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
                match undecided {
                    // The receiver holds nothing of the delivery. It never opened its channel, or
                    // it does not list this node as a member yet.
                    RelayUndecidedRun::NoRun => FailedRelayAdmissionResolution::Unsent(
                        original_error.change_context(RemoteDispatchError::AdmissionCancelled {
                            target: node_id.clone(),
                            sequence: delivery.sequence,
                        }),
                    ),
                    RelayUndecidedRun::Addressed | RelayUndecidedRun::Earlier => {
                        indeterminate(original_error)
                    }
                }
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

    /// Resolves once a forced swap withdrew `route` from `node_id` and this node gives up asking
    /// that node what became of a delivery.
    async fn receiver_route_withdrawn(&self, node_id: &ClusterNodeName, route: &RelayOutboundSlot) {
        route.route_withdrawn().await;
        self.until_withdrawn_receiver_is_given_up(node_id, route)
            .await;
    }

    /// Resolves once this node gives up on an answer of `node_id`, from which a forced swap
    /// withdrew `route`.
    ///
    /// The swap ends the route to a receiver it replaces right after it withdraws it, and waits for
    /// the deliveries along it. There one failed probe of the run that `node_id`'s record names is
    /// enough. The routes of a relay owner that leaves this node stay open instead, and its
    /// receiver is given up only as [`Self::leaving_owner_gives_up`] has it.
    ///
    /// Only a delivery that failed along a withdrawn route waits here, so the wait is on the heap.
    /// Held in place it would take its room in the future of every delivery.
    fn until_withdrawn_receiver_is_given_up<'a>(
        &'a self,
        node_id: &'a ClusterNodeName,
        route: &'a RelayOutboundSlot,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            nervix_primitives::select! {
                biased;
                () = route.cancellation().cancelled() => {
                    self.run_probes.until_unreachable(node_id).await;
                }
                () = self.run_probes.until_silent(node_id) => {}
            }
        })
    }

    /// Resolves with the reason once the side that sends a delivery of `kind` to `node_id`, at
    /// position `sequence` of `channel`, gives it up: its channel or its producer ended, or the
    /// relay owner that sends it leaves this node and [gives the receiver
    /// up](Self::leaving_owner_gives_up).
    ///
    /// The second never ends a producer's delivery to an owner. The swap ends the route to an owner
    /// it replaces right after it withdraws it, and the delivery then follows its unit to the owner
    /// on the route that comes next.
    async fn sender_gives_up(
        &self,
        node_id: &ClusterNodeName,
        sequence: u64,
        kind: RelayPayloadKind,
        channel: RelayDeliveryChannel<'_>,
    ) -> Report<RemoteDispatchError> {
        match kind {
            RelayPayloadKind::Ingress => channel.cancelled().await,
            // The relay's owner sends these, so no producer's end is there to wait for.
            RelayPayloadKind::Routed | RelayPayloadKind::SubscriptionFanout => {
                nervix_primitives::select! {
                    biased;
                    () = channel.slot.cancellation().cancelled() => {}
                    () = self.leaving_owner_gives_up(node_id, channel.slot) => {
                        return Report::new(RemoteDispatchError::ReceiverRouteWithdrawn {
                            target: node_id.clone(),
                        });
                    }
                }
            }
        }
        Report::new(RemoteDispatchError::BranchEvicted {
            target: node_id.clone(),
            sequence,
        })
    }

    /// Resolves once a forced swap ends the relay owner that sends along `route`, and `node_id` has
    /// failed this node's probes for the whole node-unavailability interval. The routes of such an
    /// owner stay open while it hands on what it holds, so nothing else ends its delivery while
    /// membership still lists the node.
    ///
    /// Fewer failed probes do not end it. The owner may leave because its own node was frozen, and
    /// the first probe that node sends after it wakes can fail although `node_id` runs on.
    async fn leaving_owner_gives_up(&self, node_id: &ClusterNodeName, route: &RelayOutboundSlot) {
        route.route_withdrawn().await;
        self.until_receiver_silent(node_id).await;
    }

    /// Resolves once `node_id` has failed this node's probes for the whole node-unavailability
    /// interval.
    ///
    /// Only a delivery along a withdrawn route waits here, so the wait is on the heap. Held in
    /// place it would take its room in the future of every delivery.
    fn until_receiver_silent<'a>(&'a self, node_id: &'a ClusterNodeName) -> BoxFuture<'a, ()> {
        Box::pin(self.run_probes.until_silent(node_id))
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

    /// Which nodes have a session that reads which relay, as the cluster last announced it.
    pub(super) fn subscription_interests(&self) -> StdArc<SubscriptionInterestIndex> {
        StdArc::clone(&self.cluster.subscription_interest_index())
    }

    /// Hands `batch`, which answers nothing and keeps no branch alive, to every node that
    /// `channels` lead to for its sessions.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "subscription delivery keeps its ordering state in its selected outbound \
                      channel",
            key = "subscription channel incarnation",
            bound = "one admitted subscription payload at a time per retained channel"
        )
    )]
    pub(super) async fn dispatch_subscription_fanout(
        &self,
        channels: &SubscriptionChannels,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        batch: &RelayRecordBatch,
        excluded_nodes: &BTreeSet<ClusterNodeName>,
    ) {
        let local_node_id = self.local_node_id();
        // One encode for the whole fanout. Every interested node carries this same allocation,
        // and the first one serializes it inside its own outbound slot: the slot is what orders
        // the batches a node receives, so an encode performed ahead of it lets a later batch
        // overtake an earlier one. Each delivery to a node takes its share of this node's relay
        // memory as one charge while it holds none of it: its question to the node, and the body
        // too unless the batch's earlier node left one that the question finds room beside at
        // once.
        let mut outbound = OutboundRelayBody::new(&batch.batch);
        for node_id in channels.subscribers() {
            nervix_primitives::task::consume_budget().await;
            if node_id == local_node_id || excluded_nodes.contains(node_id) {
                continue;
            }
            let Some(outbound_slot) = channels.slot(node_id, relay) else {
                continue;
            };
            let Some(_slot) = outbound_slot.lock_for_delivery().await else {
                continue;
            };
            let timing = self.registry.timing();
            let deadline = self.delivery_deadline(timing);
            let course = DeliveryCourse {
                node: node_id,
                channel: RelayDeliveryChannel::new(&outbound_slot, None),
                deadline,
                timing,
                parts_memory: None,
            };
            let payload_of =
                |rows: Range<usize>, encoded: EncodedRelayBody, acks, delivery| RelayPayload {
                    ack_timing: timing,
                    decoded_bytes: encoded.decoded_bytes,
                    delivery,
                    route: RelayPayloadRoute::SubscriptionFanout,
                    domain: domain.clone(),
                    relay: relay.clone(),
                    unit,
                    branch: payload_branch(batch),
                    key: BranchKey::to_remote_key(&batch.key),
                    batch_ipc: encoded.batch_ipc,
                    metadata: batch.metadata.slice(rows.start, rows.len()).to_remote(),
                    acks,
                    admission: None,
                };
            // A subscriber node that applies backpressure holds the relay owner's fan-out back,
            // as a BLOCKING session's full queue does. The delivery ends sooner only when the node
            // withdraws its interest in the relay, as its last subscription to the relay ends,
            // when it leaves the cluster, or when the delivery's admission bound passes. A node
            // that withdrew takes nothing more, so its delivery is given up where it stands: the
            // transport asks the node on its own to cancel whatever the delivery started there,
            // and the fan-out goes on to the next node.
            let withdrawn = self.subscription_interest.until_withdrawn(
                node_id,
                domain.as_str(),
                relay.as_str(),
            );
            let sending = self.deliver_batch(course, &mut outbound, None, &payload_of);
            let sent = nervix_primitives::select! {
                biased;
                () = withdrawn => None,
                delivery = sending => Some(delivery),
            };
            let end = match sent {
                Some(BatchDelivery::Admitted(_)) => continue,
                Some(BatchDelivery::Ended(undelivered)) => undelivered.end,
                None => {
                    debug!(
                        target_node = %node_id,
                        domain = domain.as_str(),
                        relay = relay.as_str(),
                        "a subscriber node withdrew its interest in the relay, so the fan-out to \
                         it ended"
                    );
                    continue;
                }
            };
            match end {
                DeliveryEnd::Cancelled => debug!(
                    target_node = %node_id,
                    domain = domain.as_str(),
                    relay = relay.as_str(),
                    "a subscriber node's channel ended before its delivery took its relay memory"
                ),
                // Every node takes the same body, so what cannot be encoded for one reaches none.
                DeliveryEnd::Unprepared {
                    failure,
                    step: PreparationStep::Encoding,
                } => {
                    warn!(
                        domain = domain.as_str(),
                        relay = relay.as_str(),
                        error = %format_args!("{failure:#}"),
                        "failed to serialize remote subscription batch"
                    );
                    return;
                }
                DeliveryEnd::Unprepared {
                    failure,
                    step: PreparationStep::Charge,
                }
                | DeliveryEnd::Refused(failure) => warn!(
                    target_node = %node_id,
                    domain = domain.as_str(),
                    relay = relay.as_str(),
                    error = %format_args!("{failure:#}"),
                    "failed to dispatch remote subscription payload"
                ),
            }
        }
    }

    /// Send `payload` to `node_id` until its receiver takes it in, under the retry policy of
    /// [`RelaySendAttempts`]: a capacity refusal or a failed send holds the delivery back and asks
    /// again, every time with `question`, so asking again takes no memory, until a permanent
    /// refusal, the receiver leaving the cluster, or `deadline`, the delivery's admission bound. A
    /// definitive sizing refusal returns to the slice owner; uncertain attempts still reconcile. A receiver that never opened the delivery's channel ends
    /// it as indeterminate when an earlier run took the body without deciding it, and leaves it to
    /// its channel's owner to open another one when no run can have admitted it.
    async fn dispatch_relay_payload(
        &self,
        node_id: &ClusterNodeName,
        payload: &RelayPayload,
        question: &RelayQuestion,
        deadline: Instant,
        progress: &RelaySendProgress,
    ) -> error_stack::Result<(), RemoteDispatchError> {
        let mut attempts = RelaySendAttempts::new(deadline, payload.ack_timing);
        let mut unresolved_attempt = false;
        let target_left = self.interconnect.target_left(node_id);
        tokio::pin!(target_left);
        loop {
            nervix_primitives::task::consume_budget().await;
            let sent = nervix_primitives::select! {
                biased;
                () = &mut target_left => {
                    return Err(Report::new(RemoteDispatchError::TargetLeft {
                        target: node_id.clone(),
                    }));
                }
                sent = nervix_primitives::declare_timer!(deadline, "Bounds the wait by the operation's deadline", nervix_primitives::time::timeout_at(
                    attempts.admission_deadline(),
                    self.interconnect
                        .send_relay(node_id, payload.clone(), question, progress),
                )) => sent,
            };
            let error = match sent {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(error)) => error,
                Err(_) => {
                    return Err(Report::new(
                        RelaySendEnd::AdmissionBound.dispatch_error(node_id, payload.ack_timing),
                    ));
                }
            };
            if let Some(too_large) = RemoteDispatchError::too_large(
                error.current_context(),
                self.local_node_id(),
                node_id,
            ) {
                // The refusal answers for the attempt that met it. An earlier one that reached the
                // receiver may still hold the position, so it is resolved before any part is sent.
                let outcome = if unresolved_attempt {
                    RemoteDispatchError::Send {
                        target: node_id.clone(),
                    }
                } else {
                    too_large
                };
                return Err(error.change_context(outcome));
            }
            let failure = match error.current_context() {
                TransportError::RelayBodyInterrupted => {
                    if progress.undecided() == RelayUndecidedRun::Earlier {
                        return Err(error.change_context(
                            RemoteDispatchError::AdmissionIndeterminate {
                                target: node_id.clone(),
                                sequence: payload.delivery.sequence,
                            },
                        ));
                    }
                    return Err(error.change_context(RemoteDispatchError::BodyInterrupted {
                        target: node_id.clone(),
                        sequence: payload.delivery.sequence,
                    }));
                }
                TransportError::RelayCancelled => {
                    if progress.undecided() == RelayUndecidedRun::Earlier {
                        return Err(error.change_context(
                            RemoteDispatchError::AdmissionIndeterminate {
                                target: node_id.clone(),
                                sequence: payload.delivery.sequence,
                            },
                        ));
                    }
                    return Err(
                        error.change_context(RemoteDispatchError::AdmissionCancelled {
                            target: node_id.clone(),
                            sequence: payload.delivery.sequence,
                        }),
                    );
                }
                TransportError::RelayGrantRefused(RelayGrantRefusal::ChannelUnopened)
                    if progress.undecided_run().is_some() =>
                {
                    // The run that took the batch's body no longer answers for the channel, and this
                    // one never opened it, so no receiver can tell whether the batch was admitted.
                    return Err(error.change_context(
                        RemoteDispatchError::AdmissionIndeterminate {
                            target: node_id.clone(),
                            sequence: payload.delivery.sequence,
                        },
                    ));
                }
                TransportError::RelayGrantRefused(refusal) => RelaySendFailure::Refused(*refusal),
                transport => {
                    if !transport.is_transient() {
                        return Err(error.change_context(RemoteDispatchError::Send {
                            target: node_id.clone(),
                        }));
                    }
                    // A send that failed before it asked the receiver for anything, as one with no
                    // place among this node's outbound attempts does, left nothing there to
                    // resolve.
                    unresolved_attempt = progress.receiver_run().is_some();
                    RelaySendFailure::Transport
                }
            };
            match attempts.after_failure(failure, Instant::now()) {
                RelaySendStep::RetryAt(retry_at) => {
                    nervix_primitives::select! {
                        biased;
                        () = &mut target_left => {
                            return Err(error.change_context(RemoteDispatchError::TargetLeft {
                                target: node_id.clone(),
                            }));
                        }
                        () = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Resend after a capacity refusal or a failed send. https://app.clickup.com/t/86bd8220c", sleep_until(retry_at)) => {}
                    }
                }
                RelaySendStep::End(end) => {
                    return Err(
                        error.change_context(end.dispatch_error(node_id, payload.ack_timing))
                    );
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
        let delivered = self
            .interconnect
            .retry_envelope(node_id, &envelope)
            .ended_by(self.registry.stop_token())
            .until_delivered(|| self.interconnect.send(node_id, envelope.clone()))
            .await;
        match delivered {
            Ok(()) => Ok(()),
            Err(undelivered) => Err(Self::undelivered(
                node_id,
                undelivered.end,
                undelivered.failure,
            )),
        }
    }

    /// The failure of an envelope to `node_id` whose delivery ended with `end`, after `failure`,
    /// the last failure of a send, when one failed.
    pub(super) fn undelivered(
        node_id: &ClusterNodeName,
        end: RetryEnd,
        failure: Option<Report<TransportError>>,
    ) -> Report<RemoteDispatchError> {
        let target = node_id.clone();
        let context = match end {
            RetryEnd::MemberLeft => RemoteDispatchError::TargetLeft { target },
            RetryEnd::CallerStopped => RemoteDispatchError::RuntimeStopped { target },
            RetryEnd::RunEnded
            | RetryEnd::TransportStopped
            | RetryEnd::DeadlinePassed
            | RetryEnd::Unavoidable => RemoteDispatchError::Send { target },
        };
        match failure {
            Some(failure) => failure.change_context(context),
            None => Report::new(context),
        }
    }
}

pub(super) fn push_remote_runtime_consumer(
    consumers: &mut Vec<RemoteRuntimeConsumer>,
    node_id: &ClusterNodeName,
    relay: &RelayName,
    mode: AckMode,
) {
    push_remote_scoped_runtime_consumer(consumers, node_id, relay, mode, None);
}

pub(super) fn push_remote_scoped_runtime_consumer(
    consumers: &mut Vec<RemoteRuntimeConsumer>,
    node_id: &ClusterNodeName,
    relay: &RelayName,
    mode: AckMode,
    unit: Option<Unit>,
) {
    if let Some(existing) = consumers
        .iter_mut()
        .find(|consumer| consumer.node_id == node_id.clone() && consumer.relay == *relay)
    {
        let selected = match unit {
            Some(unit) => existing.unit_modes.entry(unit).or_insert(mode),
            None => existing.mode.get_or_insert(mode),
        };
        if mode == AckMode::Attached {
            *selected = AckMode::Attached;
        }
        return;
    }

    consumers.push(RemoteRuntimeConsumer {
        node_id: node_id.clone(),
        relay: relay.clone(),
        mode: unit.is_none().then_some(mode),
        unit_modes: match unit {
            Some(unit) => BTreeMap::from([(unit, mode)]),
            None => BTreeMap::new(),
        },
    });
}

/// The instantiated relay a remote payload is delivered into: the boundary services that own it,
/// the schema its Arrow batch must decode against, and the parametrizer whose partitions decide
/// about its branches.
pub(in crate::runtime) struct RemoteRelayTarget {
    pub(super) services: Arc<RelayBoundaryServices>,
    pub(super) schema: Arc<CompiledSchema>,
    parametrizer: Option<ParametrizerName>,
}

/// The unit the rows of an ingress delivery enter their relay at, as the delivery's sender names it.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct RelayIngress {
    pub(super) unit: Unit,
    /// The committed runtime revision that installed the route the sender followed to the unit's
    /// owner; absent for a route no committed revision installed.
    pub(super) followed: Option<u64>,
}

/// Whether the rows of an ingress delivery enter on this node, by the route it installed.
enum RelayIngressOwnership {
    Local,
    /// This node has yet to install the change that settles whose unit it is: the one the sender's
    /// route came from, or the failover of an owner that left the cluster.
    AwaitingRoute,
    Other,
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
        let live_runs = cluster.live_runs_watch();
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
        self.spawn_remote_ack_watcher_task(move || async move {
            registry.sweep_pending_acks(&membership).await;
        });
        self.follow_replica_runs(live_runs);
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

    pub(crate) async fn handle_remote_stream(
        &self,
        payload: RelayPayload,
        mut transport_admission: RelayAdmission,
        routing: &mut DomainRoutingCache,
    ) -> Result<(), Report<RuntimeError>> {
        let Some(admission) = payload.admission.clone() else {
            let error = Report::new(RemoteRelayDecodeError::MissingAdmission).change_context(
                RuntimeError::decode_remote_relay(&payload.domain, &payload.relay),
            );
            return Err(error);
        };
        let branch = match BranchKey::from_remote_key(payload.key.clone()) {
            Ok(Some(branch)) => Some(branch.as_str().to_string()),
            Ok(None) | Err(_) => None,
        };
        self.inner
            .fault_injection
            .pause_remote_relay_admission_if_armed(&payload.domain, branch.as_deref())
            .await;
        let ack_watches = transport_admission.take_ack_watches();
        let mut admitted = false;
        let result = match payload.route {
            RelayPayloadRoute::Routed(_) => {
                self.handle_remote_stream_payload_with_admission(
                    payload,
                    ack_watches,
                    None,
                    routing,
                    Some(RemoteRelayAdmissionContext {
                        registration: &admission,
                        transport: &transport_admission,
                        admitted: &mut admitted,
                    }),
                )
                .await
            }
            RelayPayloadRoute::SubscriptionFanout => {
                self.handle_remote_subscription_payload_with_admission(
                    payload,
                    routing,
                    Some(RemoteRelayAdmissionContext {
                        registration: &admission,
                        transport: &transport_admission,
                        admitted: &mut admitted,
                    }),
                )
                .await
            }
            RelayPayloadRoute::Ingress { installed_by } => {
                let ingress = RelayIngress {
                    unit: payload.unit,
                    followed: installed_by,
                };
                self.handle_remote_stream_payload_with_admission(
                    payload,
                    ack_watches,
                    Some(ingress),
                    routing,
                    Some(RemoteRelayAdmissionContext {
                        registration: &admission,
                        transport: &transport_admission,
                        admitted: &mut admitted,
                    }),
                )
                .await
            }
        };
        if !admitted && let Err(error) = &result {
            self.send_remote_relay_admission_outcome(
                &admission,
                RemoteAckOutcome::NoAck(format!("{error:#}")),
            )
            .await;
        }
        result?;
        Ok(())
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
        let parametrizer = routing
            .relay_parametrizations
            .get(relay)
            .and_then(|parametrization| parametrization.parametrizer().cloned());
        Ok(RemoteRelayTarget {
            services,
            schema,
            parametrizer,
        })
    }

    /// Whether the rows of `ingress` enter `services` on this node. `applied` is the newest
    /// runtime revision this node is known to have applied before `services` was read.
    fn relay_ingress_ownership(
        &self,
        services: &RelayBoundaryServices,
        ingress: RelayIngress,
        applied: Option<u64>,
    ) -> RelayIngressOwnership {
        if services.is_dropped() {
            return RelayIngressOwnership::Local;
        }
        let owners = services.owners.load();
        let dispatcher = self.inner.remote_dispatcher.load();
        match (owners.owner_of(ingress.unit), dispatcher.as_deref()) {
            (Some(owner), Some(dispatcher)) if owner == dispatcher.local_node_id() => {
                RelayIngressOwnership::Local
            }
            (None, None) => RelayIngressOwnership::Local,
            (Some(owner), Some(dispatcher)) if !dispatcher.interconnect.target_is_live(owner) => {
                RelayIngressOwnership::AwaitingRoute
            }
            _ if owners.is_behind(ingress.followed, applied) => {
                RelayIngressOwnership::AwaitingRoute
            }
            _ => RelayIngressOwnership::Other,
        }
    }

    /// The relay a delivery's rows enter on this node, once this node instantiates it.
    ///
    /// A delivery can reach this node before the installation that instantiates its relay
    /// publishes it: the delivery is held, with the room its grant reserved, until the relay is
    /// instantiated, and asks again at the delivery's retry cadence. The hold ends with the
    /// delivery: `None` once `cancelled` resolves, when its sender cancelled it or its sender's run
    /// ended, and the relay's absence once the delivery's own admission bound passes.
    ///
    /// An ingress delivery whose unit the installed route gives to another node also waits, while
    /// this node has yet to install the change that settles whose the unit is. Every node installs
    /// a change on its own, so the sender can already be on the route that names this node while
    /// this node still installs the same change, and a failover is still to come for an owner that
    /// left. When the sender is the one behind, the delivery is refused at once: held, it would
    /// keep the sender from installing the change that ends it.
    pub(in crate::runtime) async fn wait_for_remote_stream_target(
        &self,
        routing: &mut DomainRoutingCache,
        domain: &DomainName,
        relay: &RelayName,
        ingress: Option<RelayIngress>,
        timing: nervix_models::RemoteAckTiming,
        cancelled: impl std::future::Future<Output = ()>,
    ) -> error_stack::Result<Option<RemoteRelayTarget>, RuntimeError> {
        let deadline = Instant::now()
            .checked_add(timing.remote_relay_total_timeout)
            .assured("a validated total admission budget fits the monotonic clock");
        let mut waits = RuntimeReconnectBackoff {
            initial: timing.retry_interval(),
            next: timing.retry_interval(),
            max: timing.retry_ceiling(),
            settings: nervix_connector::RetryBackoffSettings::default(),
        };
        tokio::pin!(cancelled);
        // Read before the routes it is compared with, so the routes show every change it counts.
        // The first look goes without it: the relay's own route settles nearly every delivery, and
        // one it does not settle is asked about again.
        let mut applied = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let error = match self.remote_stream_target(routing.load(), domain, relay) {
                Ok(target) => {
                    let ownership = match ingress {
                        Some(ingress) => {
                            self.relay_ingress_ownership(&target.services, ingress, applied)
                        }
                        None => RelayIngressOwnership::Local,
                    };
                    match ownership {
                        RelayIngressOwnership::Local => return Ok(Some(target)),
                        RelayIngressOwnership::AwaitingRoute => {
                            Report::new(RuntimeError::relay_not_instantiated(domain, relay))
                        }
                        RelayIngressOwnership::Other => {
                            return Err(Report::new(RuntimeError::relay_not_instantiated(
                                domain, relay,
                            )));
                        }
                    }
                }
                Err(error) => error,
            };
            let now = Instant::now();
            if now >= deadline {
                return Err(error);
            }
            let ask_again = now
                .checked_add(waits.take_next_delay())
                .assured("a wait bounded by the retry ceiling fits the monotonic clock")
                .min(deadline);
            nervix_primitives::select! {
                biased;
                () = &mut cancelled => return Ok(None),
                () = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Held delivery waits for its relay to be instantiated. https://app.clickup.com/t/86bd8220c", sleep_until(ask_again)) => {}
            }
            applied = self.latest_applied_runtime_revision();
        }
    }

    #[cfg(test)]
    pub(super) async fn handle_remote_stream_payload_with_owner_ingress(
        &self,
        remote: RelayPayload,
        owner_ingress: bool,
    ) -> error_stack::Result<(), RuntimeError> {
        self.handle_granted_relay_payload(self.granted_relay_payload(remote), owner_ingress)
            .await
    }

    /// `payload` as the transport hands it to the runtime once it granted the delivery: its body
    /// under the grant's charge, beside the grant's charge of the watches of the rows it registers.
    #[cfg(test)]
    pub(super) fn granted_relay_payload(&self, mut payload: RelayPayload) -> GrantedRelayPayload {
        let body = payload.batch_ipc.to_vec();
        payload.batch_ipc = crate::runtime_schema::granted_relay_body(self.executor(), body);
        let watches = NonZeroUsize::new(payload.acks.iter().flatten().count());
        let ack_watches = watches.map(|watches| self.charged_ack_watches(watches));
        GrantedRelayPayload {
            payload,
            ack_watches,
        }
    }

    /// The charge of `watches` acknowledgement watches, as the grant of their delivery takes it.
    #[cfg(test)]
    pub(super) fn charged_ack_watches(&self, watches: NonZeroUsize) -> RemoteAckWatchCharge {
        let bytes = RemoteAckWatchCharge::bytes(watches);
        let charge = self
            .executor()
            .try_reserve(nervix_execution::MemoryClass::Relay, bytes)
            .assured("the fixture grants its delivery while the relay budget has room");
        let (ack_watches, rest) = RemoteAckWatchCharge::split_from(charge, watches)
            .assured("the charge covers exactly the watches");
        assert_eq!(rest.bytes(), 0);
        ack_watches
    }

    #[cfg(test)]
    pub(super) async fn handle_granted_relay_payload(
        &self,
        granted: GrantedRelayPayload,
        owner_ingress: bool,
    ) -> error_stack::Result<(), RuntimeError> {
        let GrantedRelayPayload {
            payload,
            ack_watches,
        } = granted;
        let Some(mut routing) = self.domain_routing_cache(&payload.domain) else {
            return Err(Report::new(RuntimeError::relay_not_instantiated(
                &payload.domain,
                &payload.relay,
            )));
        };
        let followed = match payload.route {
            RelayPayloadRoute::Ingress { installed_by } => installed_by,
            RelayPayloadRoute::Routed(_) | RelayPayloadRoute::SubscriptionFanout => None,
        };
        let ingress = owner_ingress.then_some(RelayIngress {
            unit: payload.unit,
            followed,
        });
        self.handle_remote_stream_payload_with_admission(
            payload,
            ack_watches,
            ingress,
            &mut routing,
            None,
        )
        .await
    }

    /// The rows `remote` carries, decoded against `schema` and checked against the metadata and
    /// acknowledgement sidecars that travel with them, and the branch they belong to.
    ///
    /// The grant the body arrived under charged room to decode it. Once it is decoded, the body's
    /// charge keeps the body and the decoded columns, which the runtime holds until it has taken
    /// the batch in, and returns the decode room they did not need, so a delivery waiting for its
    /// relay's buffer holds no more relay memory than its data.
    async fn decode_remote_rows(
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
        let key = BranchKey::from_remote_key(std::mem::replace(
            &mut remote.key,
            nervix_models::RemoteBranchKey::Unparametrized,
        ))
        .change_context(RemoteRelayDecodeError::BranchKey)?;
        Ok(DecodedRemoteRows { batch, key })
    }

    /// Checks that the unit a payload is addressed to is the unit of the relay its key lands in, so
    /// a batch never enters the buffer, presence or state of a partition that does not own its key.
    fn check_remote_unit(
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

    /// The branch that has the rows of `remote`, received under `key`, as this node counts it.
    ///
    /// `None` when no partition decides about the rows, or when the branch the sender knew is over.
    /// The first rows of a branch can arrive before the partition's decision to create it does. So
    /// the owner's table is read for a branch this node does not know, and while the owner cannot
    /// be reached, the rows count ahead of this node's table.
    async fn branch_of_received_rows(
        &self,
        remote: &RelayPayload,
        parametrizer: Option<&ParametrizerName>,
        key: Option<&BranchKey>,
    ) -> Option<BranchWork> {
        let incarnation = remote.branch?.incarnation;
        self.received_branch_work(
            &remote.domain,
            parametrizer?,
            remote.unit,
            key?,
            incarnation,
        )
        .await
    }

    /// The branch that has the rows of `remote`, received under `key` for the sessions here, as
    /// this node counts it. `None` when no partition decides about the rows.
    fn branch_of_session_rows(
        &self,
        remote: &RelayPayload,
        parametrizer: Option<&ParametrizerName>,
        key: Option<&BranchKey>,
    ) -> Option<BranchWork> {
        let incarnation = remote.branch?.incarnation;
        self.branch_work_for_readers(
            &remote.domain,
            parametrizer?,
            remote.unit,
            key?,
            incarnation,
        )
    }

    /// Take the rows `remote` carries into this node's relay: at the relay's owner here for a
    /// delivery that names an `ingress`, and for the relay's consumers here otherwise.
    ///
    /// The delivery holds all the relay memory it needs when it comes here: its body carries the
    /// grant's charge, which pays for the decoding too, and `ack_watches` is the grant's charge of
    /// the watches of the rows it registers. No step here asks the relay class for more, because
    /// it would wait behind the deliveries that wait for this one's memory.
    async fn handle_remote_stream_payload_with_admission(
        &self,
        mut remote: RelayPayload,
        ack_watches: Option<RemoteAckWatchCharge>,
        ingress: Option<RelayIngress>,
        routing: &mut DomainRoutingCache,
        admission: Option<RemoteRelayAdmissionContext<'_>>,
    ) -> error_stack::Result<(), RuntimeError> {
        let target = trace_relay_admission_step(
            "relay target",
            self.wait_for_remote_stream_target(
                routing,
                &remote.domain,
                &remote.relay,
                ingress,
                remote.ack_timing,
                until_delivery_cancelled(admission.as_ref()),
            ),
        )
        .await?;
        let Some(RemoteRelayTarget {
            services,
            schema,
            parametrizer,
        }) = target
        else {
            return Ok(());
        };
        let dispatcher = self.inner.remote_dispatcher.load_full();
        if let Some(dispatcher) = &dispatcher
            && ack_watches.is_some()
        {
            self.inner
                .fault_injection
                .fill_relay_memory_before_decoding_if_armed(
                    dispatcher.local_node_id(),
                    &dispatcher.executor,
                );
        }
        let row_decode = trace_relay_admission_step(
            "relay row decode",
            self.decode_remote_rows(&schema, &mut remote),
        )
        .await;
        let decoded = match row_decode {
            Ok(decoded) => decoded,
            Err(report) => {
                return Err(report.change_context(RuntimeError::decode_remote_relay(
                    &remote.domain,
                    &remote.relay,
                )));
            }
        };
        if let Err(report) = Self::check_remote_unit(&services, &decoded.key, remote.unit) {
            return Err(report.change_context(RuntimeError::decode_remote_relay(
                &remote.domain,
                &remote.relay,
            )));
        }
        let span = match remote.route {
            RelayPayloadRoute::Routed(first) => {
                let rows = decoded.batch.batch().num_rows().arch_into();
                let span = first
                    .span(rows)
                    .ok_or_else(|| Report::new(RemoteRelayDecodeError::MessageSpan { rows }))
                    .change_context(RuntimeError::decode_remote_relay(
                        &remote.domain,
                        &remote.relay,
                    ))?;
                Some(span)
            }
            RelayPayloadRoute::Ingress { .. } | RelayPayloadRoute::SubscriptionFanout => None,
        };
        // The sender counts the rows in their branch until this node has admitted them, so this
        // node counts them before it does. From then on it counts them, and each row's answer until
        // the sender has it.
        let branch = nervix_primitives::select! {
            biased;
            () = until_delivery_cancelled(admission.as_ref()) => return Ok(()),
            branch = trace_relay_admission_step(
                "branch of the rows",
                self.branch_of_received_rows(
                    &remote,
                    parametrizer.as_ref(),
                    decoded.key.as_ref(),
                ),
            ) => branch,
        };
        let work = branch
            .zip(remote.branch)
            .map(|(branch, rows)| branch.carry_on(rows.origin.into()));
        let mut watches = Vec::with_capacity(remote.acks.iter().flatten().count());
        let mut acks = Vec::with_capacity(remote.acks.len());
        for registration in remote.acks {
            let Some(registration) = registration else {
                acks.push(AckSet::empty());
                continue;
            };
            // The row is finished for a stop only once the node that forwarded it took its outcome,
            // so its root stays counted here until the watch that sends the outcome ends.
            let (record_acks, completion) =
                AckSet::answered_root(services.domain_ack_tracker.clone(), work.as_ref());
            watches.push(RemoteAckWatch::new(
                completion,
                registration,
                remote.ack_timing,
            ));
            acks.push(record_acks);
        }
        let mut batch = RelayRecordBatch::from_runtime_batch(
            schema,
            decoded.key,
            decoded.batch,
            RecordMetadataColumns::from_remote(remote.metadata),
            RowAcks::new(acks, work),
        )
        .map_err(|error| {
            error
                .change_context(RemoteRelayDecodeError::Batch)
                .change_context(RuntimeError::decode_remote_relay(
                    &remote.domain,
                    &remote.relay,
                ))
        })?;
        // The batch has passed the sending node's dispatch gate, whether its owner there routed it
        // to the relay's consumers here or a producer there delivered it to the relay's owner here.
        // Count it on this node before acknowledging admission ends the sender's count, so a
        // cluster drain cannot see the batch missing from both nodes.
        // The count ends only after the delivery answered its own shares, so a stop that finds it
        // gone finds the roots those answers resolved.
        let received = services.begin_received_admission(remote.unit);
        if let Some(span) = span {
            // A peer can observe admission through a status request before its ACK. Publish the
            // hold before either path can tell the sender it may release its copy.
            let held_messages = services.fanout.held_messages();
            held_messages.claim(&mut batch);
            batch.relay_hold =
                RelayHeldMessages::admit_routed(held_messages, span, batch.held_bytes());
        }
        if let Some(admission) = &admission
            && admission.transport.admit() == RelayAdmissionDecision::Cancelled
        {
            debug!(target: "nervix_relay_admission", "relay delivery cancelled before admission");
            return Ok(());
        }
        // The records' watches start only now that this node has admitted them. Before that their
        // sender answers for them, and may have carried them on to another owner, so a watch of a
        // cancelled delivery would fail records that owner took in.
        //
        // A node that has not joined a cluster has no registrar to report an acknowledgement to.
        if let Some(dispatcher) = dispatcher
            && !watches.is_empty()
        {
            let charge = ack_watches
                .assured("a grant charges the watches of every row its delivery registers");
            self.spawn_remote_ack_watchers(
                remote.domain.clone(),
                dispatcher,
                watches,
                charge,
                remote.ack_timing,
            );
        }
        // Take queue turns before answering the sending node with Ack so a later owner's batch
        // cannot overtake this batch while a staying reader's queue is full or while this task
        // yields between the reply and local dispatch.
        let routed_turns = ingress
            .is_none()
            .then(|| services.begin_routed_turns(remote.unit));
        if let Some(admission) = admission {
            *admission.admitted = true;
            debug!(target: "nervix_relay_admission", "relay delivery admitted");
            trace_relay_admission_step(
                "admission reply",
                self.send_remote_relay_admission_outcome(
                    admission.registration,
                    RemoteAckOutcome::Ack,
                ),
            )
            .await;
            self.inner
                .fault_injection
                .pause_remote_relay_dispatch_if_armed(&remote.domain, ingress.is_none())
                .await;
        }
        let dispatch = if ingress.is_some() {
            let ingested = trace_relay_admission_step(
                "relay owner ingress",
                self.ingest_stream_boundary_message(
                    &remote.domain,
                    &remote.relay,
                    &services,
                    &batch,
                    OwnerEntry::Accepted,
                ),
            )
            .await;
            match &ingested {
                Ok(()) => batch.ack_success(),
                Err(rejected) => {
                    // A route change can move the relay's owner before this node's buffer took the
                    // rows, and the new owner on another node can take the first of them before
                    // the rest fails.
                    for ack in rejected.release_taken(&batch.acks) {
                        ack.no_ack("failed to dispatch remote relay message through local runtime");
                    }
                }
            }
            ingested
        } else {
            trace_relay_admission_step(
                "routed relay dispatch",
                services.dispatch_routed_message_with_turns(remote.unit, &mut batch, routed_turns),
            )
            .await
        };
        drop(received);
        if dispatch.is_ok() {
            return Ok(());
        }
        Err(Report::new(RuntimeError::DispatchRemoteRelay {
            domain: remote.domain,
            relay: remote.relay,
        }))
    }

    async fn handle_remote_subscription_payload_with_admission(
        &self,
        mut remote: RelayPayload,
        routing: &mut DomainRoutingCache,
        admission: Option<RemoteRelayAdmissionContext<'_>>,
    ) -> error_stack::Result<(), RuntimeError> {
        let RemoteRelayTarget {
            services,
            schema,
            parametrizer,
        } = self.remote_stream_target(routing.load(), &remote.domain, &remote.relay)?;
        if remote.acks.iter().any(Option::is_some) {
            let error = Report::new(RemoteRelayDecodeError::SubscriptionAcks).change_context(
                RuntimeError::decode_remote_relay(&remote.domain, &remote.relay),
            );
            return Err(error);
        }
        let decoded = match self.decode_remote_rows(&schema, &mut remote).await {
            Ok(decoded) => decoded,
            Err(report) => {
                return Err(report.change_context(RuntimeError::decode_remote_relay(
                    &remote.domain,
                    &remote.relay,
                )));
            }
        };
        // Before this node admits the rows, because the sender tells it of their branch's end next.
        let branch =
            self.branch_of_session_rows(&remote, parametrizer.as_ref(), decoded.key.as_ref());
        let rows = RowAcks::unanswered(remote.acks.len(), branch);
        let batch = RelayRecordBatch::from_runtime_batch(
            schema,
            decoded.key,
            decoded.batch,
            RecordMetadataColumns::from_remote(remote.metadata),
            rows,
        )
        .map_err(|error| {
            error
                .change_context(RemoteRelayDecodeError::Batch)
                .change_context(RuntimeError::decode_remote_relay(
                    &remote.domain,
                    &remote.relay,
                ))
        })?;
        if let Some(admission) = admission {
            if admission.transport.admit() == RelayAdmissionDecision::Cancelled {
                return Ok(());
            }
            let turn = services.begin_subscription_turn();
            *admission.admitted = true;
            self.send_remote_relay_admission_outcome(admission.registration, RemoteAckOutcome::Ack)
                .await;
            services
                .fanout_local_subscriptions_with_turn(&batch, turn)
                .await;
            return Ok(());
        }
        services.fanout_local_subscriptions(&batch).await;
        Ok(())
    }

    #[cfg(test)]
    pub(super) async fn handle_remote_subscription_payload(
        &self,
        remote: RelayPayload,
    ) -> Result<(), Report<RuntimeError>> {
        let Some(mut routing) = self.domain_routing_cache(&remote.domain) else {
            return Err(Report::new(RuntimeError::relay_not_instantiated(
                &remote.domain,
                &remote.relay,
            )));
        };
        let GrantedRelayPayload { payload, .. } = self.granted_relay_payload(remote);
        self.handle_remote_subscription_payload_with_admission(payload, &mut routing, None)
            .await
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

    /// Starts the task that returns what becomes of the rows of `watches`, one admitted delivery's,
    /// to the node that registered them.
    pub(super) fn spawn_remote_ack_watchers(
        &self,
        domain: DomainName,
        dispatcher: StdArc<RemoteDispatcher>,
        watches: Vec<RemoteAckWatch>,
        charge: RemoteAckWatchCharge,
        timing: nervix_models::RemoteAckTiming,
    ) {
        let watcher = RemoteAckWatcher {
            domain,
            dispatcher,
            timing,
        };
        self.spawn_remote_ack_watcher_task(move || watcher.run(watches, charge));
    }

    /// Runs the work that `start` begins, in a task of its own, until it ends or this runtime ends
    /// its acknowledgement watchers. The work begins inside the task, which so keeps it once: a
    /// future handed over here would be kept as this call's argument and in the wait it is part of.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "only this runtime's watcher of one delivery and its \
                                   acknowledgement sweeps begin their work here")
    )]
    fn spawn_remote_ack_watcher_task<W>(&self, start: impl FnOnce() -> W + Send + 'static)
    where
        W: Future<Output = ()> + Send + 'static,
    {
        let shutdown = self.inner.remote_ack_watcher_shutdown.clone();
        if shutdown.is_cancelled() {
            return;
        }
        self.inner.remote_ack_watcher_tasks.spawn(async move {
            nervix_primitives::select! {
                biased;
                _ = shutdown.cancelled() => {}
                _ = start() => {}
            }
        });
    }

    pub(in crate::runtime) fn remote_runtime_consumers_for_revision(
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
    ) -> HashMap<RelayName, Vec<RemoteRuntimeConsumer>> {
        Self::remote_runtime_consumers_leaving_out(revision, local_node_id, &HashSet::default())
    }

    /// The remote consumers the relays this node owns route to under `revision`, leaving out the
    /// consumers `left_out` names: what those relays route to once a drop destroyed them, before
    /// anything else of the revision that drops them is installed.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the typed revision supplies bounded iteration over its \
                                   installed emitter and entrypoint plans")
    )]
    pub(in crate::runtime) fn remote_runtime_consumers_leaving_out(
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
        left_out: &HashSet<NodeRef>,
    ) -> HashMap<RelayName, Vec<RemoteRuntimeConsumer>> {
        let mut consumers = HashMap::<RelayName, Vec<RemoteRuntimeConsumer>>::new();
        // Common consumers read every unit; a partitioned processor reads its matching unit.
        let owned_relays = revision
            .nodes
            .values()
            .filter(|node| node.kind() == ModelKind::Relay)
            .filter(|node| !node.units_executing_on(local_node_id).is_empty())
            .map(|node| RelayName::from(&node.identifier))
            .collect::<HashSet<_>>();
        for spec in &revision.processors.processors {
            let identity = NodeRef::new(spec.spec.kind, spec.spec.processor.clone());
            if left_out.contains(&identity) {
                continue;
            }
            let Some(node) = revision.nodes.get(&identity) else {
                continue;
            };
            for unit in node.units.keys().copied() {
                // A retained unit from the previous partition count takes no new input. A
                // retained Single unit in particular must not become a whole-relay destination
                // for batches addressed to the current partition units.
                if node.is_holding_unit(unit) {
                    continue;
                }
                let Some(target_node) = node.unit_execution_node(unit) else {
                    continue;
                };
                for relay in &spec.spec.input_relays {
                    if !owned_relays.contains(relay) || target_node == local_node_id {
                        continue;
                    }
                    push_remote_scoped_runtime_consumer(
                        consumers.entry(relay.clone()).or_default(),
                        target_node,
                        relay,
                        spec.spec.mode,
                        (unit != Unit::SINGLE).then_some(unit),
                    );
                }
            }
        }
        Self::push_emitter_remote_consumers(
            revision,
            local_node_id,
            &owned_relays,
            left_out,
            &mut consumers,
        );
        for plan in revision.entrypoints.reingestors() {
            let identity = NodeRef::new(ModelKind::Reingestor, ModelName::from(&plan.name));
            if left_out.contains(&identity) {
                continue;
            }
            let node = revision
                .nodes
                .get(&identity)
                .assured("every caller passes the entrypoint plans decided from this schedule");
            let Some(target_node) = node.execution_node() else {
                continue;
            };
            if node.executes_on(local_node_id) {
                continue;
            }
            for input in &plan.inputs {
                if !owned_relays.contains(&input.relay) {
                    continue;
                }
                push_remote_runtime_consumer(
                    consumers.entry(input.relay.clone()).or_default(),
                    target_node,
                    &input.relay,
                    plan.mode,
                );
            }
        }
        consumers
    }

    /// The relay units of the relays this node owns under `revision` that have an active consumer
    /// (processor, emitter or reingestor) assigned to no cluster node.
    pub(in crate::runtime) fn unplaced_runtime_consumers_for_revision(
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
    ) -> HashMap<RelayName, UnplacedRuntimeConsumers> {
        Self::unplaced_runtime_consumers_leaving_out(revision, local_node_id, &HashSet::default())
    }

    /// The relay units of the relays this node owns under `revision` that have an active consumer
    /// assigned to no cluster node, leaving out the consumers `left_out` names.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the typed revision supplies bounded iteration over its \
                                   installed processor, emitter and entrypoint plans")
    )]
    pub(in crate::runtime) fn unplaced_runtime_consumers_leaving_out(
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
        left_out: &HashSet<NodeRef>,
    ) -> HashMap<RelayName, UnplacedRuntimeConsumers> {
        let mut unplaced = HashMap::<RelayName, UnplacedRuntimeConsumers>::new();
        let owned_relays = revision
            .nodes
            .values()
            .filter(|node| node.kind() == ModelKind::Relay)
            .filter(|node| !node.units_executing_on(local_node_id).is_empty())
            .map(|node| RelayName::from(&node.identifier))
            .collect::<HashSet<_>>();
        for spec in &revision.processors.processors {
            let identity = NodeRef::new(spec.spec.kind, spec.spec.processor.clone());
            if left_out.contains(&identity) {
                continue;
            }
            let Some(node) = revision.nodes.get(&identity) else {
                continue;
            };
            if node.units.is_empty() {
                for relay in &spec.spec.input_relays {
                    if owned_relays.contains(relay) {
                        unplaced.entry(relay.clone()).or_default().record(None);
                    }
                }
                continue;
            }
            for unit in node.units.keys().copied() {
                // A retained holding unit from a previous partition count takes no new input.
                if node.is_holding_unit(unit) || node.unit_execution_node(unit).is_some() {
                    continue;
                }
                for relay in &spec.spec.input_relays {
                    if !owned_relays.contains(relay) {
                        continue;
                    }
                    unplaced
                        .entry(relay.clone())
                        .or_default()
                        .record((unit != Unit::SINGLE).then_some(unit));
                }
            }
        }
        Self::push_emitter_unplaced_consumers(revision, &owned_relays, left_out, &mut unplaced);
        for plan in revision.entrypoints.reingestors() {
            let identity = NodeRef::new(ModelKind::Reingestor, ModelName::from(&plan.name));
            if left_out.contains(&identity) {
                continue;
            }
            let node = revision
                .nodes
                .get(&identity)
                .assured("every caller passes the entrypoint plans decided from this schedule");
            if node.execution_node().is_some() {
                continue;
            }
            for input in &plan.inputs {
                if owned_relays.contains(&input.relay) {
                    unplaced
                        .entry(input.relay.clone())
                        .or_default()
                        .record(None);
                }
            }
        }
        unplaced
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

#[cfg(test)]
#[path = "remote_dispatch_awaited_answer_tests.rs"]
mod awaited_answer_tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "remote_dispatch_shuttle_tests.rs"]
mod shuttle_tests;
