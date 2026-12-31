//! The task that returns the acknowledgements of one delivery's rows to the node that registered
//! them.
//!
//! Layer: data plane.
//!
//! - **Owns.** The watches of one admitted delivery's rows: each row's wait for its next report, the
//!   one place its reports go to the registrar's acknowledgement stream from, the reports whose
//!   confirmation it awaits, and the return of each ended watch's memory.
//! - **Depends on.** Acknowledgement completions, the registrar's presence, the remote dispatcher
//!   and membership's word that the registrar's node left.
//! - **Must not know.** How a stream carries an acknowledgement, the relay that took the delivery
//!   in, or what its rows hold.
//!
//! A delivery can carry hundreds of thousands of rows. While rows wait, the task sends one
//! delivery-level keepalive report every alive interval rather than one frame per waiting row,
//! and wakes a row immediately only when it completes or its parked state changes. The task
//! therefore keeps little per row: no per-row timer, and a row either waits for completion or a
//! parked-state transition, or its report is under way and only the report's place in line is
//! kept. The task itself hands the reports over, one after the other: the stream takes them no
//! faster than it writes them, so more of them prepared at once would hold memory and go no
//! sooner. The stream confirms them in the order it took them, so the task awaits the oldest one
//! alone.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a receiver reports every row of every admitted delivery on its alive interval \
                  and once with its outcome"
    )
)]

use std::collections::VecDeque;

use futures_util::future::{Fuse, FusedFuture as _, FutureExt as _};
use nervix_interconnect::{
    AcknowledgementUnderWay, RemoteAckWatchCharge, RetryEnd, TransportError,
};
use nervix_primitives::task::{WithinBudget, within_budget};

use super::{
    remote_ack_registrar::{RegistrarLook, RegistrarPresence},
    remote_dispatch::{
        RemoteAckWatch, RemoteAckWatchReport, RemoteDispatchError, RemoteDispatcher,
    },
    *,
};

/// Returns the acknowledgements of one delivery's rows to the node that registered them.
pub(super) struct RemoteAckWatcher {
    /// The domain the delivery's rows belong to, which the watcher's log lines name.
    pub(super) domain: DomainName,
    /// The bound clock of the domain execution generation that admitted the delivery, so tearing
    /// down a stopped domain reports [`RemoteAckOutcome::Stopped`] instead of an in-flight failure.
    pub(super) domain_clock: Option<DomainClock>,
    pub(super) dispatcher: StdArc<RemoteDispatcher>,
    /// The acknowledgement timing the delivery captured.
    pub(super) timing: nervix_models::RemoteAckTiming,
}

/// A row whose completion or parked-state transition is due.
struct DueReport {
    watch: RemoteAckWatch,
    progress: AckProgress,
}

/// A report the registrar's stream took, whose confirmation is awaited.
struct ReportUnderWay {
    watch: RemoteAckWatch,
    outcome: RemoteAckOutcome,
    acknowledgement: AcknowledgementUnderWay,
}

/// What the task keeps of its rows in the order they came. A row returns its share of the delivery's
/// memory as it ends, so no list sized for the whole delivery may outlast its rows: a line gives half
/// its room back once it uses less than a third of it.
struct Line<T> {
    entries: VecDeque<T>,
}

/// A report the registrar's node took, or whose delivery failed.
struct EndedReport {
    watch: RemoteAckWatch,
    outcome: RemoteAckOutcome,
    delivered: Result<(), Report<TransportError>>,
}

/// What one turn of the watcher came to.
enum Turn {
    /// A row completed or changed its parked state.
    Due(DueReport),
    /// The oldest per-row report under way ended.
    Ended(EndedReport),
    /// The periodic delivery-level alive report is due.
    DeliveryAliveDue,
    /// The delivery-level alive report under way ended.
    DeliveryAliveEnded(Result<(), Report<TransportError>>),
    /// Membership no longer lists the registrar's node, so no report under way is waited for.
    RegistrarLeft,
}

impl ReportUnderWay {
    /// The report, ended with `delivered`.
    fn ended(self, delivered: Result<(), Report<TransportError>>) -> EndedReport {
        let Self { watch, outcome, .. } = self;
        EndedReport {
            watch,
            outcome,
            delivered,
        }
    }
}

impl<T> Line<T> {
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn push(&mut self, entry: T) {
        self.entries.push_back(entry);
    }

    /// Takes the first entry out.
    fn take_first(&mut self) -> Option<T> {
        let first = self.entries.pop_front()?;
        let room = self.entries.capacity();
        if self.entries.len() < room / 3 {
            self.entries.shrink_to(room / 2);
        }
        Some(first)
    }
}

impl Line<ReportUnderWay> {
    /// Waits until the oldest report ends, and takes it out. A wait dropped before that leaves every
    /// report in its place.
    async fn oldest_ended(&mut self) -> EndedReport {
        let Some(oldest) = self.entries.front_mut() else {
            return std::future::pending().await;
        };
        let delivered = oldest.acknowledgement.confirmation().await;
        self.take_first()
            .verified("the wait for the oldest report just ended")
            .ended(delivered)
    }
}

/// Waits until `report` confirms when present, or stays pending when `None`.
async fn confirm_optional(
    report: &mut Option<AcknowledgementUnderWay>,
) -> Result<(), Report<TransportError>> {
    let Some(under_way) = report.as_mut() else {
        return std::future::pending().await;
    };
    let delivered = under_way.confirmation().await;
    *report = None;
    delivered
}

/// The failure of a report whose registrar's node, `registrar`, membership no longer lists.
fn registrar_left(registrar: &ClusterNodeName) -> Report<TransportError> {
    Report::new(TransportError::Undeliverable {
        peer: registrar.clone(),
        end: RetryEnd::MemberLeft,
    })
}

impl RemoteAckWatcher {
    /// Returns what becomes of each row of `watches`, one admitted delivery's, until the node that
    /// registered them took every outcome or nothing more can reach it. `charge` covers the rows
    /// and this task. Each watch returns its share as it ends, so a held delivery finds room as
    /// soon as rows are reported rather than when the whole batch is.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the receiver batch owns the bounded set of row progress \
                                   futures that this stream polls")
    )]
    pub(super) async fn run(self, watches: Vec<RemoteAckWatch>, mut charge: RemoteAckWatchCharge) {
        let Some(first) = watches.first() else {
            return;
        };
        // Every row of one delivery shares the same registrar and delivery route, so one
        // registration identifies the delivery's slot for periodic DeliveryAlive heartbeats.
        let delivery_registration = first.registration.clone();
        let registrar = delivery_registration.registrar.node_id().clone();
        let mut delivery_registrar =
            RegistrarPresence::undiscovered(Instant::now(), self.timing.remote_relay_total_timeout);
        let mut waiting = FuturesUnordered::new();
        let mut unstarted = Line {
            entries: VecDeque::from(watches),
        };
        while let Some(watch) = unstarted.take_first() {
            nervix_primitives::task::consume_budget().await;
            waiting.push(self.until_event(watch));
        }
        let mut under_way = Line {
            entries: VecDeque::new(),
        };
        let mut delivery_alive_under_way: Option<AcknowledgementUnderWay> = None;
        let mut alive_due = std::pin::pin!(nervix_primitives::declare_timer!(
            silence,
            "Receiver's per-delivery acknowledgement alive report",
            sleep(self.timing.remote_ack_alive_interval)
        ));
        // One wait for the node's departure serves every report of the delivery. A departure ends
        // one report's wait, and the wait armed after it ends the next one's.
        let mut departure = std::pin::pin!(Fuse::terminated());
        while !waiting.is_empty() || !under_way.is_empty() {
            nervix_primitives::task::consume_budget().await;
            if departure.is_terminated() {
                departure.set(self.dispatcher.interconnect.target_left(&registrar).fuse());
            }
            let awaits_confirmation = !under_way.is_empty();
            let awaits_delivery_alive = delivery_alive_under_way.is_some();
            let awaits_any = awaits_confirmation || awaits_delivery_alive;
            let delivery_alive_due = !awaits_delivery_alive && !waiting.is_empty();
            let turn = nervix_primitives::select! {
                biased;
                ended = under_way.oldest_ended(), if awaits_confirmation => Turn::Ended(ended),
                delivered = confirm_optional(&mut delivery_alive_under_way), if awaits_delivery_alive => {
                    Turn::DeliveryAliveEnded(delivered)
                }
                Some(due) = waiting.next() => Turn::Due(due),
                () = alive_due.as_mut(), if delivery_alive_due => Turn::DeliveryAliveDue,
                () = departure.as_mut(), if awaits_any => Turn::RegistrarLeft,
            };
            let ended = match turn {
                Turn::Ended(ended) => ended,
                Turn::DeliveryAliveDue => {
                    if self.look_delivery(&mut delivery_registrar, &delivery_registration)
                        == RegistrarLook::Release
                    {
                        return;
                    }
                    let handed = nervix_primitives::select! {
                        biased;
                        handed = self.hand_over_registration(
                            &delivery_registration,
                            &RemoteAckOutcome::DeliveryAlive,
                        ) => handed,
                        () = departure.as_mut() => Err(registrar_left(&registrar)),
                    };
                    match handed {
                        Ok(acknowledgement) => {
                            delivery_alive_under_way = Some(acknowledgement);
                        }
                        Err(error) => {
                            self.conclude_delivery_alive(&delivery_registration, error)
                                .await;
                            alive_due.set(nervix_primitives::declare_timer!(
                                silence,
                                "Receiver's per-delivery acknowledgement alive report",
                                sleep(self.timing.remote_ack_alive_interval)
                            ));
                        }
                    }
                    continue;
                }
                Turn::DeliveryAliveEnded(delivered) => {
                    if let Err(error) = delivered {
                        self.conclude_delivery_alive(&delivery_registration, error)
                            .await;
                    }
                    alive_due.set(nervix_primitives::declare_timer!(
                        silence,
                        "Receiver's per-delivery acknowledgement alive report",
                        sleep(self.timing.remote_ack_alive_interval)
                    ));
                    continue;
                }
                Turn::RegistrarLeft => {
                    if let Some(oldest) = under_way.take_first() {
                        oldest.ended(Err(registrar_left(&registrar)))
                    } else {
                        if delivery_alive_under_way.take().is_some() {
                            self.conclude_delivery_alive(
                                &delivery_registration,
                                registrar_left(&registrar),
                            )
                            .await;
                            alive_due.set(nervix_primitives::declare_timer!(
                                silence,
                                "Receiver's per-delivery acknowledgement alive report",
                                sleep(self.timing.remote_ack_alive_interval)
                            ));
                        }
                        continue;
                    }
                }
                Turn::Due(DueReport {
                    mut watch,
                    progress,
                }) => {
                    let outcome = match self.look(&mut watch, Some(progress)) {
                        RemoteAckWatchReport::Send(outcome) => outcome,
                        RemoteAckWatchReport::Release => {
                            drop(watch);
                            charge = charge.release_watch();
                            continue;
                        }
                    };
                    if let RemoteAckOutcome::Progress { parked, .. } = &outcome {
                        watch.last_parked = *parked;
                    }
                    let handed = nervix_primitives::select! {
                        biased;
                        handed = self.hand_over(&watch, &outcome) => handed,
                        () = departure.as_mut() => Err(registrar_left(&registrar)),
                    };
                    match handed {
                        Ok(acknowledgement) => {
                            under_way.push(ReportUnderWay {
                                watch,
                                outcome,
                                acknowledgement,
                            });
                            continue;
                        }
                        Err(error) => EndedReport {
                            watch,
                            outcome,
                            delivered: Err(error),
                        },
                    }
                }
            };
            let terminal = !ended.outcome.is_progress();
            let watch = self.conclude(ended).await;
            if terminal {
                // The registrar's node took the outcome or left the cluster, so the row's root
                // stops counting here.
                drop(watch);
                charge = charge.release_watch();
            } else {
                waiting.push(self.until_event(watch));
            }
        }
    }

    /// Waits until `watch`'s root resolves or changes its parked state. Unchanged-parked alive
    /// heartbeats from downstream hops are absorbed here so multi-hop chains do not amplify
    /// periodic keepalives; the delivery's single `DeliveryAlive` timer keeps waiting rows alive.
    fn until_event(
        &self,
        mut watch: RemoteAckWatch,
    ) -> WithinBudget<impl Future<Output = DueReport> + use<'_>> {
        within_budget(async move {
            let (_, parked) = watch.completion.remote_progress();
            if parked != watch.last_parked {
                return DueReport {
                    watch,
                    progress: AckProgress::Alive,
                };
            }
            loop {
                nervix_primitives::task::consume_budget().await;
                match watch.completion.wait_for_progress().await {
                    AckProgress::Complete(outcome) => {
                        return DueReport {
                            watch,
                            progress: AckProgress::Complete(outcome),
                        };
                    }
                    AckProgress::Alive => {
                        let (_, parked) = watch.completion.remote_progress();
                        if parked != watch.last_parked {
                            return DueReport {
                                watch,
                                progress: AckProgress::Alive,
                            };
                        }
                    }
                }
            }
        })
    }

    /// Checks whether the delivery's registrar run still lives before sending a delivery-level alive
    /// heartbeat.
    fn look_delivery(
        &self,
        registrar_presence: &mut RegistrarPresence,
        registration: &RemoteAckRegistration,
    ) -> RegistrarLook {
        let registrar = registration.registrar.node_id();
        let live = self
            .dispatcher
            .fault_injection
            .registrar_live_view_override(self.dispatcher.local_node_id(), registrar)
            .unwrap_or_else(|| self.dispatcher.cluster.live_node_incarnation(registrar));
        let keeps_node = self.dispatcher.interconnect.target_is_live(registrar);
        let look = registrar_presence.look(
            registration.registrar.incarnation(),
            live,
            keeps_node,
            Instant::now(),
        );
        if look == RegistrarLook::Release {
            debug!(
                domain = self.domain.as_str(),
                ack_id = registration.ack_id,
                target_node = %registration.registrar,
                registrar = ?registrar_presence,
                "stopped reporting a remote ack whose registrar run was replaced or whose node \
                 left the cluster"
            );
        }
        look
    }

    /// What `watch` sends after its root reported `progress` since the last look, by what this node
    /// knows of the registrar's run now.
    fn look(
        &self,
        watch: &mut RemoteAckWatch,
        progress: Option<AckProgress>,
    ) -> RemoteAckWatchReport {
        let registrar = watch.registration.registrar.node_id();
        let live = self
            .dispatcher
            .fault_injection
            .registrar_live_view_override(self.dispatcher.local_node_id(), registrar)
            .unwrap_or_else(|| self.dispatcher.cluster.live_node_incarnation(registrar));
        let keeps_node = self.dispatcher.interconnect.target_is_live(registrar);
        let domain_stopped = self
            .domain_clock
            .as_ref()
            .is_some_and(DomainClock::generation_stopped);
        let report = watch.next_report(progress, live, keeps_node, domain_stopped, Instant::now());
        if let RemoteAckWatchReport::Release = report {
            debug!(domain = self.domain.as_str(), ack_id = watch.registration.ack_id,
                target_node = %watch.registration.registrar,
                registrar = ?watch.registrar,
                "stopped reporting a remote ack whose registrar run was replaced or whose node \
                 left the cluster");
        }
        report
    }

    /// Hands `outcome`, the next report of `watch`, to the stream of the registrar's node, once the
    /// stream has taken what was handed over before.
    async fn hand_over(
        &self,
        watch: &RemoteAckWatch,
        outcome: &RemoteAckOutcome,
    ) -> Result<AcknowledgementUnderWay, Report<TransportError>> {
        self.hand_over_registration(&watch.registration, outcome)
            .await
    }

    /// Hands `outcome` for `ack` to the stream of the registrar's node, once the stream has taken
    /// what was handed over before.
    async fn hand_over_registration(
        &self,
        ack: &RemoteAckRegistration,
        outcome: &RemoteAckOutcome,
    ) -> Result<AcknowledgementUnderWay, Report<TransportError>> {
        let registrar = ack.registrar.node_id();
        let terminal = !outcome.is_progress();
        trace!(domain = self.domain.as_str(), ack_id = ack.ack_id, target_node = %ack.registrar,
            terminal, "sending remote ack progress");
        if terminal {
            let local = self.dispatcher.local_node_id();
            let fault_injection = &self.dispatcher.fault_injection;
            fault_injection
                .hold_unsent_remote_acknowledgement_if_armed(local, ack)
                .await;
            if fault_injection.fails_remote_acknowledgement_send(local, registrar) {
                return Err(Report::new(TransportError::Io(std::io::Error::from(
                    std::io::ErrorKind::ConnectionReset,
                ))));
            }
            #[cfg(feature = "testing")]
            if let Some(broken) = fault_injection.take_link_break(
                registrar,
                crate::fault_injection::LinkBreakRequest::RecordAcknowledgement,
            ) {
                self.dispatcher
                    .interconnect
                    .break_link_on_next_acknowledgement_for_test(registrar.clone(), broken);
            }
        }
        self.dispatcher
            .interconnect
            .hand_over_acknowledgement(registrar, ack.resolution(outcome.clone()))
            .await
    }

    /// Concludes a failed delivery-level alive report, logging its failure unless the registrar
    /// left the cluster.
    async fn conclude_delivery_alive(
        &self,
        ack: &RemoteAckRegistration,
        error: Report<TransportError>,
    ) {
        let registrar = ack.registrar.node_id();
        let failure = match RetryEnd::after(&error) {
            Some(end) => RemoteDispatcher::undelivered(registrar, end, Some(error)),
            None => {
                let again = Envelope::Ack(ack.resolution(RemoteAckOutcome::DeliveryAlive));
                match Box::pin(self.dispatcher.dispatch(registrar, again)).await {
                    Ok(()) => return,
                    Err(failure) => failure,
                }
            }
        };
        if let RemoteDispatchError::TargetLeft { .. } = failure.current_context() {
            debug!(
                domain = self.domain.as_str(),
                ack_id = ack.ack_id,
                target_node = %ack.registrar,
                "stopped returning remote ack progress to a node that left the cluster"
            );
        } else {
            warn!(
                domain = self.domain.as_str(),
                ack_id = ack.ack_id,
                target_node = %ack.registrar,
                error = %format_args!("{failure:#}"),
                "failed to return remote ack progress"
            );
        }
    }

    /// Concludes `ended` and returns its watch. A report that failed in a way a later send may avoid
    /// goes again until the registrar's node takes it or leaves, while the delivery's other reports
    /// wait: they take the same way. A report that failed in any other way is given up.
    async fn conclude(&self, ended: EndedReport) -> RemoteAckWatch {
        let EndedReport {
            watch,
            outcome,
            delivered,
        } = ended;
        let Err(error) = delivered else {
            return watch;
        };
        let ack = &watch.registration;
        let registrar = ack.registrar.node_id();
        let failure = match RetryEnd::after(&error) {
            Some(end) => RemoteDispatcher::undelivered(registrar, end, Some(error)),
            None => {
                // Sending again takes more room than the rest of this task, and is rarely needed.
                let again = Envelope::Ack(ack.resolution(outcome));
                match Box::pin(self.dispatcher.dispatch(registrar, again)).await {
                    Ok(()) => return watch,
                    Err(failure) => failure,
                }
            }
        };
        if let RemoteDispatchError::TargetLeft { .. } = failure.current_context() {
            debug!(domain = self.domain.as_str(), ack_id = ack.ack_id,
                target_node = %ack.registrar,
                "stopped returning remote ack progress to a node that left the cluster");
        } else {
            warn!(domain = self.domain.as_str(), ack_id = ack.ack_id,
                target_node = %ack.registrar, error = %format_args!("{failure:#}"),
                "failed to return remote ack progress");
        }
        watch
    }
}

#[cfg(test)]
#[path = "remote_ack_watcher_tests.rs"]
mod tests;
