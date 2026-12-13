//! The branch owner's typed decision and activity report across a held interconnect reply.
//!
//! Layer: test harness outside the product layer order.
//! - **Owns.** The simulated link fault and the order in which a source can release two records.
//! - **Depends on.** The production branch ownership wire contract and authenticated transport.
//! - **Must not know.** Server graph state or a connector's payload format.

use std::collections::{BTreeSet, VecDeque};

use nervix_interconnect::{
    BranchActivitySource, BranchOwnershipAnswer, BranchOwnershipRequest, BranchOwnershipResponse,
    BranchPartitionSubject, BranchPlaceMode, ExchangeDeadline, ExchangeDeadlineKind, RequestError,
};
use nervix_models::{
    ParametrizerName, PartitionEpochNumber, RemoteBranchKey, RemoteRuntimeField,
    RemoteRuntimeValue, Timestamp, Unit,
};
use nervix_primitives::{sync::StdArc, time::Instant};

use super::*;

const OWNER: &str = "branch-owner";
const ENTRY: &str = "branch-entry";
const PLACE_DEADLINE: Duration = Duration::from_secs(5);
const STAGE_DEADLINE: Duration = Duration::from_secs(30);

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("fixture node names are valid")
}

fn subject() -> BranchPartitionSubject {
    BranchPartitionSubject {
        domain: DomainName::parse(CLUSTER).assured("valid fixture domain"),
        parametrizer: ParametrizerName::parse("tenants").assured("valid fixture parametrizer"),
        unit: Unit::SINGLE,
        epoch: PartitionEpochNumber::FIRST,
    }
}

fn key(tenant: &str) -> RemoteBranchKey {
    RemoteBranchKey::Direct(Box::new([RemoteRuntimeField {
        name: "tenant".to_string(),
        value: RemoteRuntimeValue::String(tenant.to_string()),
    }]))
}

fn place(tenant: &str, request: u64) -> BranchOwnershipRequest {
    BranchOwnershipRequest::Place {
        subject: subject(),
        key: key(tenant),
        source: node(ENTRY),
        request,
        mode: BranchPlaceMode::EvictBusy,
        accepted_at: Timestamp::from_unix_nanos(10),
    }
}

fn report(tenant: &str, incarnation: u64) -> BranchOwnershipRequest {
    BranchOwnershipRequest::Report {
        subject: subject(),
        key: key(tenant),
        incarnation,
        source: BranchActivitySource::EntrypointInput,
        accepted_at: Timestamp::from_unix_nanos(10),
    }
}

fn config_with_held_reply(seed: u64) -> SimulationConfig {
    let mut simulation = config(seed);
    simulation.bounds.simulated_duration = Duration::from_secs(65);
    simulation.bounds.max_steps = NonZeroUsize::new(100_000).assured("positive step bound");
    simulation
}

fn answer_liveness(transport: &Transport) {
    transport
        .register_handler::<LivenessRequest, _, _>(|context, _| async move {
            LivenessResponse {
                peer: context.peer_node_id().clone(),
            }
        })
        .assured("the fixture registers its liveness handler once");
}

async fn stage(signal: &mut watch::Receiver<bool>) {
    nervix_primitives::time::timeout(STAGE_DEADLINE, async {
        while !*signal.borrow_and_update() {
            nervix_primitives::task::consume_budget().await;
            signal
                .changed()
                .await
                .assured("the other host remains alive");
        }
    })
    .await
    .assured("the other host reaches the stage within the simulated deadline");
}

#[test]
fn a_lost_branch_decision_and_delayed_report_hold_only_the_first_source_record() {
    Scenario {
        name: "a lost branch decision and delayed report hold the first source record",
        fault_plan: "hold the first owner reply past the entry point's deadline, then repair the \
                     link and retry the same place request; delay its activity report; only after \
                     both answers may the source release its second record",
        seeds: &[311, 313],
    }
    .check(
        config_with_held_reply,
        decision_and_report_through_held_reply,
    );
}

fn decision_and_report_through_held_reply(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let authority = Authority::new();
    let owner_credentials = authority.issue(OWNER);
    let entry_credentials = authority.issue(ENTRY);
    let (owner_ready, owner_ready_rx) = watch::channel(false);
    let (entry_ready, entry_ready_rx) = watch::channel(false);
    let (place_seen, place_seen_rx) = watch::channel(false);
    let (release_place, release_place_rx) = watch::channel(false);
    let (report_seen, report_seen_rx) = watch::channel(false);
    let (release_report, release_report_rx) = watch::channel(false);
    let (completed, completed_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);

    run.simulate(move |simulation| {
        let owner_finished = finished.clone();
        simulation.host(OWNER, move || {
            let credentials = owner_credentials.clone();
            let ready = owner_ready.clone();
            let mut entry_ready = entry_ready_rx.clone();
            let place_seen = place_seen.clone();
            let release_place = release_place_rx.clone();
            let report_seen = report_seen.clone();
            let release_report = release_report_rx.clone();
            let mut completed = completed_rx.clone();
            let finished = owner_finished.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let transport = bind(OWNER, credentials, seed).await;
                    let first_place = place_seen.clone();
                    let first_release = release_place.clone();
                    let first_report = report_seen.clone();
                    let report_release = release_report.clone();
                    transport
                        .register_handler::<BranchOwnershipRequest, _, _>(
                            move |_context, request| {
                                let first_place = first_place.clone();
                                let mut first_release = first_release.clone();
                                let first_report = first_report.clone();
                                let mut report_release = report_release.clone();
                                async move {
                                    let answer = match request {
                                        BranchOwnershipRequest::Place {
                                            subject: actual,
                                            key: actual_key,
                                            source,
                                            ..
                                        } => {
                                            assert_eq!(actual, subject());
                                            assert_eq!(source, node(ENTRY));
                                            if actual_key == key("A") {
                                                if !*first_place.borrow() {
                                                    first_place.send_replace(true);
                                                    stage(&mut first_release).await;
                                                }
                                                BranchOwnershipAnswer::Placed {
                                                    incarnation: 7,
                                                    version: 1,
                                                }
                                            } else {
                                                assert_eq!(actual_key, key("B"));
                                                BranchOwnershipAnswer::Placed {
                                                    incarnation: 8,
                                                    version: 2,
                                                }
                                            }
                                        }
                                        BranchOwnershipRequest::Report {
                                            subject: actual,
                                            key: actual_key,
                                            incarnation,
                                            source,
                                            ..
                                        } => {
                                            assert_eq!(actual, subject());
                                            assert_eq!(actual_key, key("A"));
                                            assert_eq!(incarnation, 7);
                                            assert_eq!(
                                                source,
                                                BranchActivitySource::EntrypointInput
                                            );
                                            first_report.send_replace(true);
                                            stage(&mut report_release).await;
                                            BranchOwnershipAnswer::Reported
                                        }
                                        other => panic!("unexpected branch request: {other:?}"),
                                    };
                                    BranchOwnershipResponse { result: Ok(answer) }
                                }
                            },
                        )
                        .assured("the owner registers the branch handler once");
                    answer_liveness(&transport);
                    transport.replace_live_nodes(&BTreeSet::from([node(OWNER), node(ENTRY)]));
                    ready.send_replace(true);
                    wait_for(&mut entry_ready).await;
                    register_peer(&transport, ENTRY).await;
                    stage(&mut completed).await;
                    transport.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| *count += 1);
                result
            }
        });

        let entry_finished = finished.clone();
        simulation.host(ENTRY, move || {
            let credentials = entry_credentials.clone();
            let ready = entry_ready.clone();
            let mut owner_ready = owner_ready_rx.clone();
            let mut place_seen = place_seen_rx.clone();
            let release_place = release_place.clone();
            let mut report_seen = report_seen_rx.clone();
            let release_report = release_report.clone();
            let completed = completed.clone();
            let finished = entry_finished.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let transport = StdArc::new(bind(ENTRY, credentials, seed + 1).await);
                    answer_liveness(&transport);
                    transport.replace_live_nodes(&BTreeSet::from([node(OWNER), node(ENTRY)]));
                    ready.send_replace(true);
                    wait_for(&mut owner_ready).await;
                    register_peer(&transport, OWNER).await;

                    // This models the route's existing input buffer: it releases one record at a
                    // time, and keeps the second in the same buffer while the first is waiting.
                    let mut source = VecDeque::from(["A", "B"]);
                    let first = source
                        .pop_front()
                        .assured("the source has its first record");
                    let requester = transport.clone();
                    let owner = node(OWNER);
                    let first_owner = owner.clone();
                    let first_reply = nervix_primitives::task::spawn(async move {
                        requester
                            .request_by(
                                &first_owner,
                                place(first, 11),
                                ExchangeDeadline::Caller(Instant::now() + PLACE_DEADLINE),
                            )
                            .await
                    });
                    stage(&mut place_seen).await;
                    assert_eq!(source.front(), Some(&"B"));
                    turmoil::hold(OWNER, ENTRY);
                    release_place.send_replace(true);
                    let lost = first_reply
                        .await
                        .assured("the first request reaches its deadline");
                    assert!(
                        matches!(
                            lost.as_ref().err().map(|error| error.current_context()),
                            Some(RequestError::DeadlinePassed {
                                deadline: ExchangeDeadlineKind::Caller,
                                ..
                            })
                        ),
                        "the held reply should end at the caller's deadline: {lost:?}"
                    );
                    assert_eq!(
                        source.len(),
                        1,
                        "a lost decision cannot read the next record"
                    );
                    turmoil::release(OWNER, ENTRY);

                    let placed = transport
                        .request(&owner, place(first, 11))
                        .await
                        .assured("the owner answers the retried first record");
                    assert_eq!(
                        placed.result,
                        Ok(BranchOwnershipAnswer::Placed {
                            incarnation: 7,
                            version: 1,
                        })
                    );
                    let reporter = transport.clone();
                    let report_owner = owner.clone();
                    let reported = nervix_primitives::task::spawn(async move {
                        reporter.request(&report_owner, report(first, 7)).await
                    });
                    stage(&mut report_seen).await;
                    assert_eq!(source.len(), 1, "the delayed report still holds one record");
                    release_report.send_replace(true);
                    let report_answer = reported
                        .await
                        .assured("the activity request finishes")
                        .assured("the owner answers the delayed activity report");
                    assert_eq!(report_answer.result, Ok(BranchOwnershipAnswer::Reported));

                    let second = source
                        .pop_front()
                        .assured("the source has its second record");
                    let placed = transport
                        .request(&owner, place(second, 12))
                        .await
                        .assured("the second record follows the first");
                    assert_eq!(
                        placed.result,
                        Ok(BranchOwnershipAnswer::Placed {
                            incarnation: 8,
                            version: 2,
                        })
                    );
                    assert!(source.is_empty());
                    completed.send_replace(true);
                    transport.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| *count += 1);
                result
            }
        });

        simulation.client("observer", async move {
            let mut finished = finished_rx;
            wait_for_count(&mut finished, 2).await;
            Ok(())
        });
    })
}
