//! When a request holds its stream.
//!
//! Layer: test harness.
//!
//! - **Owns.** The order in which a request of a reserved kind leases its stream, encodes its
//!   payload and decodes its answer, which makes the stream the bound of the copies it holds
//!   uncharged while an encoding or decoding waits for room.
//! - **Depends on.** The authenticated interconnect test fixture and the requester's budgets.
//! - **Must not know.** Product runtime graphs or consensus behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{
    CheckpointLineage, ModelKind, ModelName, NodeRef, ParametrizerName, PartitionEpochNumber,
    RemoteBranchKey, RemoteRuntimeField, RemoteRuntimeValue,
};

use super::*;

/// A request leases its stream before it encodes its payload, and keeps the stream until its answer
/// is decoded. The payload's copy goes uncharged while the envelope's encoding waits for room, so
/// the streams a peer's connection has bound those copies: no count of a kind's requests does.
/// Here a cancellation's payload cannot be encoded until room returns, and the request already
/// holds its management stream meanwhile.
#[nervix_primitives::test]
async fn a_request_holds_its_stream_while_its_payload_waits_for_room() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_a,
        ..
    } = connected_transports().await;
    transport_b
        .register_handler::<CancellationRequest, _, _>(|_context, _request| async move {
            CancellationResponse
        })
        .expect("cancellation handler should register");
    // One answered request first, so the management connection is up before its class fills.
    assert_eq!(
        transport_a
            .request(&node_b, CancellationRequest)
            .await
            .expect("the first cancellation should succeed"),
        CancellationResponse
    );
    let management = PoolClass::Management.index();
    timeout(Duration::from_secs(5), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if transport_a.snapshot().leased_streams[management] == 0 {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("an answered request gives its stream back");
    let memory = executor_a.memory(MemoryClass::Management);
    let room = memory
        .capacity_bytes
        .checked_sub(memory.reserved_bytes)
        .expect("a budget never reserves more than its capacity");
    let occupied = executor_a
        .try_reserve(MemoryClass::Management, room)
        .expect("an idle requester's management budget takes the fill");

    let requester = transport_a.clone();
    let target = node_b.clone();
    let request = nervix_primitives::task::spawn(async move {
        requester.request(&target, CancellationRequest).await
    });
    timeout(Duration::from_secs(5), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if transport_a.snapshot().leased_streams[management] == 1 {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the request leases its stream before its payload's encoding waits for room");
    assert!(
        !request.is_finished(),
        "the payload still waits for room in the full management class"
    );

    drop(occupied);
    assert_eq!(
        timeout(Duration::from_secs(5), request)
            .await
            .expect("the request finishes once room returns")
            .expect("the request task should join")
            .expect("the cancellation should succeed once room returns"),
        CancellationResponse
    );
    timeout(Duration::from_secs(5), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if transport_a.snapshot().leased_streams[management] == 0 {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the request gives its stream back once its answer is decoded");
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct BlockingCommandRequest;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct BlockingCommandResponse;

impl InterconnectRequest for BlockingCommandRequest {
    type Response = BlockingCommandResponse;

    const NAME: &'static str = "test_blocking_command";
}

/// Requests that hold every shared command stream from one node to another until they are released,
/// as the placements of many new branches do while they wait for their owners.
struct OccupiedCommandStreams {
    release: watch::Sender<bool>,
    requests: Vec<
        nervix_primitives::task::JoinHandle<
            error_stack::Result<BlockingCommandResponse, RequestError>,
        >,
    >,
}

impl OccupiedCommandStreams {
    /// Occupies every shared command stream from `requester` to `target`, and returns once
    /// `responder`, which runs on that node, serves a request on each.
    async fn occupy(
        requester: &Transport,
        responder: &Transport,
        target: &ClusterNodeName,
    ) -> Self {
        let started = StdArc::new(AtomicUsize::new(0));
        let (release, released) = watch::channel(false);
        responder
            .register_handler::<BlockingCommandRequest, _, _>({
                let started = StdArc::clone(&started);
                move |_context, _request| {
                    let started = StdArc::clone(&started);
                    let mut released = released.clone();
                    async move {
                        started.fetch_add(1, Ordering::AcqRel);
                        released
                            .wait_for(|released| *released)
                            .await
                            .expect("test release sender should remain open");
                        BlockingCommandResponse
                    }
                }
            })
            .expect("blocking command handler should register");
        const HELD_SHARED_COMMANDS: usize = 32;
        let mut requests = Vec::new();
        for _ in 0..HELD_SHARED_COMMANDS {
            let requester = requester.clone();
            let target = target.clone();
            requests.push(nervix_primitives::task::spawn(async move {
                requester.request(&target, BlockingCommandRequest).await
            }));
        }
        timeout(Duration::from_secs(10), async {
            loop {
                nervix_primitives::task::consume_budget().await;
                if started.load(Ordering::Acquire) == HELD_SHARED_COMMANDS {
                    break;
                }
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("every held shared command should reach its handler");
        Self { release, requests }
    }

    /// Ends the requests and returns once each was answered.
    async fn release(self) {
        self.release.send_replace(true);
        for request in self.requests {
            assert_eq!(
                request
                    .await
                    .expect("blocking command request should join")
                    .expect("blocking command request should finish after release"),
                BlockingCommandResponse
            );
        }
    }
}

/// Sends `request` while every shared command stream to `target` is occupied. An answer proves
/// that the request had a stream of its own to travel on.
async fn answered_beside_occupied_streams<M: InterconnectRequest>(
    requester: &Transport,
    target: &ClusterNodeName,
    request: M,
) -> M::Response {
    timeout(Duration::from_secs(5), requester.request(target, request))
        .await
        .unwrap_or_else(|elapsed| {
            panic!(
                "request '{}' waited for a shared command stream: {elapsed}",
                M::NAME
            )
        })
        .expect("the request should succeed")
}

/// The partition whose exchanges these tests send.
fn tenants_partition() -> BranchPartitionSubject {
    BranchPartitionSubject {
        domain: DomainName::parse("test").expect("valid domain"),
        parametrizer: ParametrizerName::parse("tenants").expect("valid parametrizer"),
        unit: Unit::SINGLE,
        epoch: PartitionEpochNumber::FIRST,
    }
}

/// The key of tenant `acme`.
fn acme() -> RemoteBranchKey {
    RemoteBranchKey::parametrized(
        vec![RemoteRuntimeField {
            name: "tenant".to_owned(),
            value: RemoteRuntimeValue::String("acme".to_owned()),
        }]
        .into_boxed_slice(),
        None,
    )
}

/// A branch placement may hold a command stream until its owner sends a complete table. That
/// table's follower must still be able to request a page when every command stream is occupied.
#[nervix_primitives::test]
async fn branch_table_page_fetch_advances_with_all_command_streams_occupied() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let start = BranchTableStart {
        lineage: CheckpointLineage::new(1),
        revision: 0,
        at: None,
    };
    transport_b
        .register_handler::<BranchTablePageRequest, _, _>(move |_context, _request| async move {
            BranchOwnershipResponse {
                result: Ok(BranchOwnershipAnswer::Table {
                    start,
                    version: 1,
                    total: 0,
                    entries: Vec::new(),
                }),
            }
        })
        .expect("branch page handler should register");
    let occupied = OccupiedCommandStreams::occupy(&transport_a, &transport_b, &node_b).await;

    let response = answered_beside_occupied_streams(
        &transport_a,
        &node_b,
        BranchTablePageRequest {
            subject: tenants_partition(),
            version: Some(1),
            offset: 0,
        },
    )
    .await;
    assert!(matches!(
        response.result,
        Ok(BranchOwnershipAnswer::Table {
            start: sent,
            version: 1,
            total: 0,
            entries
        }) if sent == start && entries.is_empty()
    ));

    occupied.release().await;
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// The placements that hold every shared command stream to a node wait for owners there, and those
/// owners answer only after they told their followers what they decided. Two nodes that place many
/// new branches with each other wait for good unless an owner's publication has a stream of its own.
#[nervix_primitives::test]
async fn an_owners_publication_advances_with_every_shared_command_stream_occupied() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    transport_b
        .register_handler::<BranchPublicationRequest, _, _>(|_context, request| async move {
            let BranchPublicationRequest::Publish(publication) = request else {
                panic!("the test publishes one change");
            };
            BranchPublicationResponse {
                result: Ok(HeldBranchTable {
                    version: Some(publication.version),
                }),
            }
        })
        .expect("publication handler should register");
    let occupied = OccupiedCommandStreams::occupy(&transport_a, &transport_b, &node_b).await;

    let response = answered_beside_occupied_streams(
        &transport_a,
        &node_b,
        BranchPublicationRequest::Publish(BranchTablePublication {
            subject: tenants_partition(),
            follows: 0,
            version: 1,
            changes: vec![BranchDecisionChange {
                key: acme(),
                incarnation: 1,
                kind: BranchDecisionKind::Create,
                wasm: nervix_models::BranchWasmStates::none(),
            }],
        }),
    )
    .await;
    assert_eq!(response.result, Ok(HeldBranchTable { version: Some(1) }));

    occupied.release().await;
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// The release of the key of tenant `acme`, which one partition of `entity` still holds after the
/// partition count changed.
fn claim_of_acme(entity: ModelKind, name: &str) -> PartitionTransitionRequest {
    PartitionTransitionRequest::Release {
        subject: PartitionClaimSubject {
            domain: DomainName::parse("test").expect("valid domain"),
            entity: NodeRef::new(entity, ModelName::parse(name).expect("valid entity")),
            epoch: PartitionEpochNumber::FIRST,
            holder: Unit::partition(1),
            claimant: Unit::partition(5),
        },
        key: acme(),
        time: PartitionReleaseTime::WorkFinished,
    }
}

/// Sends `claim` to a node that no longer holds the key while every shared command stream to it is
/// occupied, and requires the answer.
async fn a_claim_is_answered_beside_occupied_streams<M>(claim: M)
where
    M: InterconnectRequest<Response = PartitionTransitionResponse>,
{
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let not_held = PartitionTransitionResponse {
        result: Ok(PartitionTransitionAnswer::Claim(
            PartitionClaimOutcome::NotHeld,
        )),
    };
    let answer = not_held.clone();
    transport_b
        .register_handler::<M, _, _>(move |_context, _request| {
            let answer = answer.clone();
            async move { answer }
        })
        .expect("claim handler should register");
    let occupied = OccupiedCommandStreams::occupy(&transport_a, &transport_b, &node_b).await;

    let response = answered_beside_occupied_streams(&transport_a, &node_b, claim).await;
    assert_eq!(response, not_held);

    occupied.release().await;
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// An owner that claims a moved key keeps a placement waiting meanwhile, so its claim needs a
/// stream that no placement can hold.
#[nervix_primitives::test]
async fn an_owners_key_claim_advances_with_every_shared_command_stream_occupied() {
    a_claim_is_answered_beside_occupied_streams(BranchClaimRequest(claim_of_acme(
        ModelKind::Parametrizer,
        "tenants",
    )))
    .await;
}

/// A processor answers a claim after the batch it runs, and the output of that batch may be waiting
/// for a reingestor that needs a shared stream, so the claims on processors share a stream that no
/// reingestor can hold.
#[nervix_primitives::test]
async fn a_claim_on_a_processors_state_advances_with_every_shared_command_stream_occupied() {
    a_claim_is_answered_beside_occupied_streams(ProcessorClaimRequest(claim_of_acme(
        ModelKind::WindowProcessor,
        "sums",
    )))
    .await;
}

/// The unit that forgets a key answers after the batch it runs too, so the forgets share a stream
/// that no report can hold.
#[nervix_primitives::test]
async fn a_processors_forget_advances_with_every_shared_command_stream_occupied() {
    a_claim_is_answered_beside_occupied_streams(ProcessorForgetRequest(claim_of_acme(
        ModelKind::WindowProcessor,
        "sums",
    )))
    .await;
}

/// A claim on a relay's row has a stream that neither a placement nor a report can hold.
#[nervix_primitives::test]
async fn a_claim_on_a_relays_row_advances_with_every_shared_command_stream_occupied() {
    a_claim_is_answered_beside_occupied_streams(StateClaimRequest(claim_of_acme(
        ModelKind::Relay,
        "profiles",
    )))
    .await;
}
