//! Burst throughput of progress reports, relay cancellations and relay status queries across a
//! link delayed by 180 ms.
//!
//! Layer: test harness outside the product layer order.
//!
//! - **Owns.** The delayed-link reproduction showing that progress reports, relay cancellations
//!   and relay admission status queries keep the pace of a 180 ms link rather than waiting on
//!   hand-picked stream counts.
//! - **Depends on.** The shared transport fixture, the production progress and relay admission
//!   APIs, and Turmoil link latency control.
//! - **Must not know.** Runtime graphs, persistent stores, consensus or external connectors.

use futures_util::future::join_all;
use nervix_interconnect::{
    ApplicationProgress, ApplicationProgressPhase, ApplicationProgressReceipt,
    ApplicationProgressReport, RelayAdmissionStatus,
};
use nervix_models::RemoteAckTiming;
use nervix_primitives::time::Instant;

use super::*;

const SENDER: &str = "sender";
const RECEIVER: &str = "receiver";
/// One-way link delay matching the chaos `delay` profile (180 ms). Turmoil applies a link's
/// latency in both directions, so one round trip crosses 360 ms.
const DELAYED_LINK_LATENCY: Duration = Duration::from_millis(180);
/// Concurrent exchanges sent in each burst: six times the former 8-slot progress/liveness
/// reservations and twelve times the former 4-slot cancellation reservation.
const BURST_EXCHANGES: u64 = 48;
/// The longest any one burst may take across the 180 ms link: under three round trips (1.0 s),
/// leaving headroom for opening a lane's stream on the first burst while failing decisively when
/// fixed per-request stream slots serialize 48 calls into 6 to 12 round trips (2.16 s to 4.32 s).
const BURST_BOUND: Duration = Duration::from_secs(1);

fn delayed_link_config(seed: u64) -> SimulationConfig {
    let mut scenario = config(seed);
    scenario.network.min_message_latency = Duration::ZERO;
    scenario.network.max_message_latency = Duration::from_millis(1);
    scenario.network.tcp_capacity = 256;
    scenario.bounds.simulated_duration = Duration::from_secs(30);
    scenario.bounds.max_steps =
        NonZeroUsize::new(100_000).assured("the delayed-link step limit is nonzero");
    scenario
}

#[test]
fn progress_cancellations_and_status_queries_keep_the_pace_of_a_180ms_link() {
    Scenario {
        name: "progress reports, relay cancellations and status queries keep a 180 ms link's pace",
        fault_plan: "establish the authenticated link between sender and receiver, delay every \
                     message between them by 180 ms, then send 48 concurrent progress reports, 48 \
                     concurrent relay cancellations and 48 concurrent relay status queries",
        seeds: &[181],
    }
    .check(delayed_link_config, exercise_delayed_link);
}

fn exercise_delayed_link(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let sender_seed = seed
        .checked_add(1)
        .assured("fixture seeds are below u64::MAX");
    let trace = run.trace();
    let authority = Authority::new();
    let receiver_credentials = authority.issue(RECEIVER);
    let sender_credentials = authority.issue(SENDER);
    let (receiver_ready, receiver_ready_rx) = watch::channel(false);
    let (delay_requested, delay_requested_rx) = watch::channel(false);
    let (delay_installed, delay_installed_rx) = watch::channel(false);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    let mut installed = false;

    run.simulate_with_control(
        move |simulation| {
            let receiver_finished = finished.clone();
            simulation.host(RECEIVER, move || {
                let credentials = receiver_credentials.clone();
                let ready = receiver_ready.clone();
                let mut done = done_rx.clone();
                let finished = receiver_finished.clone();
                async move {
                    let result = HostSupervisor::run(async move {
                        let receiver = bind(RECEIVER, credentials, seed).await;
                        receiver
                            .register_handler::<ApplicationProgressReport, _, _>(|_, _| async {
                                ApplicationProgressReceipt::Accepted
                            })
                            .assured("the fixture registers its progress handler once");
                        let live = BTreeSet::from([
                            ClusterNodeName::parse(SENDER).assured("fixture node name is valid"),
                            ClusterNodeName::parse(RECEIVER).assured("fixture node name is valid"),
                        ]);
                        receiver.replace_live_nodes(&live);
                        ready.send_replace(true);
                        wait_for(&mut done).await;
                        receiver.shutdown(teardown_ceiling()).await;
                        assert_stopped(&receiver).await;
                        Ok::<(), io::Error>(())
                    })
                    .await;
                    finished.send_modify(|count| {
                        *count = count
                            .checked_add(1)
                            .assured("only two fixture hosts finish");
                    });
                    result
                }
            });

            let sender_finished = finished.clone();
            let sender_trace = trace.clone();
            simulation.host(SENDER, move || {
                let credentials = sender_credentials.clone();
                let mut receiver_ready = receiver_ready_rx.clone();
                let delay_requested = delay_requested.clone();
                let mut delay_installed = delay_installed_rx.clone();
                let done = done.clone();
                let finished = sender_finished.clone();
                let trace = sender_trace.clone();
                async move {
                    let result = HostSupervisor::run(async move {
                        let sender = bind(SENDER, credentials, sender_seed).await;
                        let peer =
                            ClusterNodeName::parse(RECEIVER).assured("fixture node name is valid");
                        let live = BTreeSet::from([sender.node_id().clone(), peer.clone()]);
                        sender.replace_live_nodes(&live);
                        wait_for(&mut receiver_ready).await;
                        register_peer(&sender, RECEIVER).await;
                        wait_for_connection(&sender, &peer).await;

                        delay_requested.send_replace(true);
                        wait_for(&mut delay_installed).await;
                        trace.record(SENDER, "180 ms link latency installed");

                        let identity = ClusterNodeIdentity::new(
                            sender.node_id().clone(),
                            ClusterNodeIncarnation::new(1),
                        );

                        let progress_started = Instant::now();
                        let progress_receipts = join_all((1..=BURST_EXCHANGES).map(|revision| {
                            let sender = &sender;
                            let peer = &peer;
                            let identity = identity.clone();
                            async move {
                                let mut progress = ApplicationProgress::new(identity);
                                progress.advance(ApplicationProgressPhase::Authoritative, revision);
                                progress
                                    .advance(ApplicationProgressPhase::RuntimePrepared, revision);
                                sender
                                    .request(
                                        peer,
                                        ApplicationProgressReport {
                                            progress,
                                            leader: peer.clone(),
                                            term: 1,
                                        },
                                    )
                                    .await
                                    .assured("every progress report is answered across the link")
                            }
                        }))
                        .await;
                        let progress_elapsed = progress_started.elapsed();
                        assert!(
                            progress_receipts
                                .iter()
                                .all(|receipt| *receipt == ApplicationProgressReceipt::Accepted),
                            "all progress reports are accepted: {progress_receipts:?}"
                        );
                        trace.record(SENDER, "48 progress reports answered across 180 ms link");

                        let delivery_for = |index: u64| {
                            let lane = u8::try_from(index)
                                .assured("the burst size fits in a single channel-id byte");
                            RelayDelivery {
                                channel_incarnation: [
                                    181, lane, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                                ],
                                sequence: 0,
                            }
                        };

                        let cancel_started = Instant::now();
                        let cancel_statuses = join_all((0..BURST_EXCHANGES).map(|index| {
                            let sender = &sender;
                            let peer = &peer;
                            let delivery = delivery_for(index);
                            async move {
                                sender
                                    .cancel_relay(peer, delivery, RemoteAckTiming::default())
                                    .await
                                    .assured("every relay cancellation is answered across the link")
                            }
                        }))
                        .await;
                        let cancel_elapsed = cancel_started.elapsed();
                        assert!(
                            cancel_statuses
                                .iter()
                                .all(|status| *status == RelayAdmissionStatus::Cancelled),
                            "all fresh deliveries cancel cleanly: {cancel_statuses:?}"
                        );
                        trace.record(SENDER, "48 relay cancellations answered across 180 ms link");

                        let status_started = Instant::now();
                        let status_answers = join_all((0..BURST_EXCHANGES).map(|index| {
                            let sender = &sender;
                            let peer = &peer;
                            let delivery = delivery_for(index);
                            async move {
                                sender
                                    .relay_admission_status(
                                        peer,
                                        delivery,
                                        RemoteAckTiming::default(),
                                    )
                                    .await
                                    .assured("every relay status query is answered across the link")
                            }
                        }))
                        .await;
                        let status_elapsed = status_started.elapsed();
                        assert!(
                            status_answers
                                .iter()
                                .all(|status| *status == RelayAdmissionStatus::Cancelled),
                            "all cancelled deliveries report Cancelled: {status_answers:?}"
                        );
                        trace.record(
                            SENDER,
                            "48 relay status queries answered across 180 ms link",
                        );

                        assert!(
                            progress_elapsed <= BURST_BOUND
                                && cancel_elapsed <= BURST_BOUND
                                && status_elapsed <= BURST_BOUND,
                            "48-call bursts over a 180 ms link must stay within {BURST_BOUND:?} \
                             each: progress={progress_elapsed:?}, cancel={cancel_elapsed:?}, \
                             status={status_elapsed:?}"
                        );

                        done.send_replace(true);
                        sender.shutdown(teardown_ceiling()).await;
                        assert_stopped(&sender).await;
                        Ok::<(), io::Error>(())
                    })
                    .await;
                    finished.send_modify(|count| {
                        *count = count
                            .checked_add(1)
                            .assured("only two fixture hosts finish");
                    });
                    result
                }
            });

            simulation.client("observer", async move {
                let mut finished = finished_rx;
                wait_for_count(&mut finished, 2).await;
                Ok(())
            });
        },
        move |simulation| {
            if !installed && *delay_requested_rx.borrow() {
                simulation.set_link_latency(SENDER, RECEIVER, DELAYED_LINK_LATENCY);
                installed = true;
                delay_installed.send_replace(true);
            }
        },
    )
}
