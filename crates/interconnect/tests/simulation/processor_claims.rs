//! The claims on a processor's keys that wait on one stream, over the production transport while a
//! partition and its repair interrupt them.
//!
//! Layer: test harness outside the product layer order.
//! - **Owns.** Two processors in a row whose keys move between two nodes, the full relay between
//!   them as a signal the second processor's claim gives, the partition of the nodes, and what each
//!   claimant learns.
//! - **Depends on.** The authenticated transport fixture, the production claim shapes, and the
//!   retry that a server's claimants use.
//! - **Must not know.** How a server parks input, stops a branch or installs moved state.

use nervix_interconnect::{
    PartitionClaimOutcome, PartitionClaimSubject, PartitionReleaseTime, PartitionTransitionAnswer,
    PartitionTransitionRequest, PartitionTransitionResponse, ProcessorClaimRequest, ReleasedBranch,
    ReleasedKey,
};
use nervix_models::{
    CheckpointLineage, HolderStart, NodeRef, PartitionEpochNumber, RemoteBranchKey,
    RemoteRuntimeField, RemoteRuntimeValue, Timestamp, Unit,
};

use super::*;

const HOLDER: &str = "holder";
const CLAIMANT: &str = "claimant";
/// How many keys of the first processor are claimed at once: more than a connection has stream
/// slots for the claims on state.
const FIRST_PROCESSORS_KEYS: u64 = 40;
/// The number of the second processor's one key, whose claim makes room in the relay.
const SECOND_PROCESSORS_KEY: u64 = FIRST_PROCESSORS_KEYS;
/// How long one host waits for the other to reach a stage. A repaired partition can take most of
/// the liveness recovery budget before the transport carries requests again, so a stage wait spans
/// it.
const STAGE_DEADLINE: Duration = Duration::from_secs(75);
/// How long the observer waits for both hosts to finish, within the configuration's simulated
/// duration.
const RUN_DEADLINE: Duration = Duration::from_secs(110);

/// The two processors in a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Processor {
    /// Its last outputs wait for room in the relay to the second one.
    First,
    /// It takes input again once it has its own key, and that makes the room.
    Second,
}

impl Processor {
    fn entity(self) -> NodeRef {
        let (kind, name) = match self {
            Self::First => (ModelKind::WindowProcessor, "totals"),
            Self::Second => (ModelKind::Deduplicator, "first_of_each_total"),
        };
        NodeRef::new(
            kind,
            ModelName::parse(name).assured("valid fixture processor"),
        )
    }

    /// Asks its holder to release the key `number`.
    fn release(self, number: u64) -> ProcessorClaimRequest {
        ProcessorClaimRequest(PartitionTransitionRequest::Release {
            subject: PartitionClaimSubject {
                domain: DomainName::parse(CLUSTER).assured("valid fixture domain"),
                entity: self.entity(),
                epoch: PartitionEpochNumber::FIRST.next(),
                holder: Unit::partition(1),
                claimant: Unit::partition(5),
            },
            key: RemoteBranchKey::Direct(Box::new([RemoteRuntimeField {
                name: "tenant".to_string(),
                value: RemoteRuntimeValue::U64(number),
            }])),
            time: PartitionReleaseTime::WorkFinished,
        })
    }
}

/// What the holder answers the release of the key `number` with: another branch for each key.
fn released(number: u64) -> PartitionTransitionAnswer {
    PartitionTransitionAnswer::Claim(PartitionClaimOutcome::Released {
        key: ReleasedKey::Branch(ReleasedBranch {
            incarnation: number,
            last_activity: Timestamp::from_unix_nanos(10),
            checkpoints: Vec::new(),
        }),
        start: HolderStart {
            lineage: CheckpointLineage::new(4),
            sequence: 1,
        },
    })
}

/// The number of the key a release names.
fn key_number(key: &RemoteBranchKey) -> u64 {
    let RemoteBranchKey::Direct(fields) = key else {
        panic!("this scenario claims the keys of a direct parametrizer");
    };
    match fields.as_ref() {
        [
            RemoteRuntimeField {
                value: RemoteRuntimeValue::U64(number),
                ..
            },
        ] => *number,
        fields => panic!("a fixture key has one number: {fields:?}"),
    }
}

/// One release the holder works on: it counts until the holder answered it or gave it up.
struct WaitingRelease(watch::Sender<usize>);

impl WaitingRelease {
    fn begin(waiting: watch::Sender<usize>) -> Self {
        waiting.send_modify(|count| {
            *count = count
                .checked_add(1)
                .assured("the fixture claims a few dozen keys");
        });
        Self(waiting)
    }
}

impl Drop for WaitingRelease {
    fn drop(&mut self) {
        self.0.send_modify(|count| {
            *count = count
                .checked_sub(1)
                .assured("a release that ends counted when it began");
        });
    }
}

/// Registers the holder of both processors' keys. A release of the first processor's key is answered
/// once the relay behind that processor has room, which the second processor's claim gives.
/// `waiting` counts the releases that wait for it.
fn serve_claims(holder: &Transport, waiting: watch::Sender<usize>) {
    let (room, _) = watch::channel(false);
    holder
        .register_handler::<ProcessorClaimRequest, _, _>(
            move |_context, ProcessorClaimRequest(request)| {
                let waiting = waiting.clone();
                let room = room.clone();
                async move {
                    let PartitionTransitionRequest::Release { subject, key, .. } = request else {
                        panic!("this scenario only releases keys");
                    };
                    if subject.entity == Processor::Second.entity() {
                        room.send_replace(true);
                    } else {
                        let _waiting = WaitingRelease::begin(waiting);
                        room.subscribe()
                            .wait_for(|room| *room)
                            .await
                            .assured("the handler keeps the sender of its room");
                    }
                    PartitionTransitionResponse {
                        result: Ok(released(key_number(&key))),
                    }
                }
            },
        )
        .assured("the fixture registers its claim handler once");
}

fn live() -> BTreeSet<ClusterNodeName> {
    BTreeSet::from(
        [HOLDER, CLAIMANT]
            .map(|name| ClusterNodeName::parse(name).assured("fixture node names are valid")),
    )
}

/// Waits until as many releases as `expected` wait at the holder.
async fn wait_until_waiting(waiting: &mut watch::Receiver<usize>, expected: usize) {
    nervix_primitives::time::timeout(
        STAGE_DEADLINE,
        waiting.wait_for(|waiting| *waiting == expected),
    )
    .await
    .assured("the holder has the expected releases within the simulated deadline")
    .assured("the holder keeps the count of its releases");
}

/// How many command streams `transport` holds.
fn leased_command_streams(transport: &Transport) -> usize {
    transport.snapshot().leased_streams[PoolClass::Commands.index()]
}

/// Claims the key `number` as a server does: asked again whenever the link to the holder returns.
async fn claim(
    claimant: Transport,
    processor: Processor,
    number: u64,
) -> Result<PartitionTransitionResponse, error_stack::Report<RequestError>> {
    let holder = ClusterNodeName::parse(HOLDER).assured("fixture node names are valid");
    claimant
        .retry::<ProcessorClaimRequest>(&holder)
        .until_answered(|| claimant.request(&holder, processor.release(number)))
        .await
}

fn claims_config(seed: u64) -> SimulationConfig {
    let mut simulation = config(seed);
    simulation.bounds.simulated_duration = Duration::from_secs(120);
    simulation.bounds.max_steps = NonZeroUsize::new(200_000).assured("the step bound is nonzero");
    simulation
}

#[test]
fn claims_that_wait_on_one_stream_are_asked_again_when_the_link_returns() {
    Scenario {
        name: "claims that wait on one stream are asked again when the link returns",
        fault_plan: "let more releases than the connection has slots wait for the claim of the \
                     next processor in the row, partition the two nodes until liveness ends the \
                     connection and the holder gave every release up, repair, wait until each \
                     release reached the holder again, and send the claim they wait for",
        seeds: &[321, 323],
    }
    .check(claims_config, claims_through_a_partition);
}

fn claims_through_a_partition(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let claimant_seed = seed.checked_add(1).assured("fixture seeds fit u64");
    let trace = run.trace();
    let authority = Authority::new();
    let holder_credentials = authority.issue(HOLDER);
    let claimant_credentials = authority.issue(CLAIMANT);
    let (holder_ready, holder_ready_rx) = watch::channel(false);
    let (claimant_ready, claimant_ready_rx) = watch::channel(false);
    let (waiting, waiting_rx) = watch::channel(0_usize);
    let (done, done_rx) = watch::channel(false);
    let (finished, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let holder_finished = finished.clone();
        simulation.host(HOLDER, move || {
            let credentials = holder_credentials.clone();
            let ready = holder_ready.clone();
            let mut claimant_ready = claimant_ready_rx.clone();
            let waiting = waiting.clone();
            let mut done = done_rx.clone();
            let finished = holder_finished.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let transport = bind(HOLDER, credentials, seed).await;
                    serve_claims(&transport, waiting);
                    transport.replace_live_nodes(&live());
                    ready.send_replace(true);
                    wait_for(&mut claimant_ready).await;
                    register_peer(&transport, CLAIMANT).await;
                    nervix_primitives::time::timeout(RUN_DEADLINE, done.wait_for(|done| *done))
                        .await
                        .assured("the claimant finishes within the simulated deadline")
                        .assured("the claimant's signal stays published");
                    transport.shutdown(super::teardown_ceiling()).await;
                    assert_stopped(&transport).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        let claimant_finished = finished.clone();
        simulation.host(CLAIMANT, move || {
            let credentials = claimant_credentials.clone();
            let ready = claimant_ready.clone();
            let mut holder_ready = holder_ready_rx.clone();
            let mut waiting = waiting_rx.clone();
            let done = done.clone();
            let finished = claimant_finished.clone();
            let trace = trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let transport = bind(CLAIMANT, credentials, claimant_seed).await;
                    transport.replace_live_nodes(&live());
                    ready.send_replace(true);
                    wait_for(&mut holder_ready).await;
                    register_peer(&transport, HOLDER).await;

                    let mut claims = Vec::new();
                    for number in 0..FIRST_PROCESSORS_KEYS {
                        claims.push(nervix_primitives::task::spawn(claim(
                            transport.clone(),
                            Processor::First,
                            number,
                        )));
                    }
                    wait_until_waiting(&mut waiting, claims.len()).await;
                    assert_eq!(
                        leased_command_streams(&transport),
                        1,
                        "every release waits on the one stream"
                    );
                    trace.record(CLAIMANT, "every release waits at the holder on one stream");

                    turmoil::partition(CLAIMANT, HOLDER);
                    wait_until_waiting(&mut waiting, 0).await;
                    assert!(
                        claims.iter().all(|claim| !claim.is_finished()),
                        "a claimant whose link is down waits for it"
                    );
                    trace.record(
                        CLAIMANT,
                        "the holder gave up the releases of the lost stream",
                    );

                    turmoil::repair(CLAIMANT, HOLDER);
                    wait_until_waiting(&mut waiting, claims.len()).await;
                    assert_eq!(
                        leased_command_streams(&transport),
                        1,
                        "the releases asked again share the next stream"
                    );
                    trace.record(CLAIMANT, "every release waits at the holder again");

                    let next = nervix_primitives::time::timeout(
                        HOST_DEADLINE,
                        claim(transport.clone(), Processor::Second, SECOND_PROCESSORS_KEY),
                    )
                    .await
                    .assured("no release that waits holds the next processor's claim back")
                    .assured("the holder answers the next processor's claim");
                    assert_eq!(next.result, Ok(released(SECOND_PROCESSORS_KEY)));
                    for (number, claim) in (0..FIRST_PROCESSORS_KEYS).zip(claims) {
                        let answer = nervix_primitives::time::timeout(HOST_DEADLINE, claim)
                            .await
                            .assured("a release ends once the relay has room")
                            .assured("the claiming task does not panic")
                            .assured("the holder answers the release");
                        assert_eq!(answer.result, Ok(released(number)));
                    }
                    trace.record(
                        CLAIMANT,
                        "the next processor's claim ended every release that waited for it",
                    );
                    done.send_replace(true);
                    transport.shutdown(super::teardown_ceiling()).await;
                    assert_stopped(&transport).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("the fixture has two hosts");
                });
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            nervix_primitives::time::timeout(RUN_DEADLINE, finished.wait_for(|hosts| *hosts == 2))
                .await
                .assured("both hosts finish within the scenario's simulated budget")
                .assured("the fixture hosts remain alive");
            Ok(())
        });
    })
}
