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

use nervix_models::{ParametrizerName, PartitionEpochNumber};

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
    assert_eq!(
        transport_a.snapshot().leased_streams[management],
        0,
        "an answered request gives its stream back"
    );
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
    assert_eq!(
        transport_a.snapshot().leased_streams[management],
        0,
        "the request gives its stream back once its answer is decoded"
    );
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
    let started = StdArc::new(AtomicUsize::new(0));
    let (release, release_rx) = watch::channel(false);
    transport_b
        .register_handler::<BlockingCommandRequest, _, _>({
            let started = StdArc::clone(&started);
            move |_context, _request| {
                let started = StdArc::clone(&started);
                let mut release_rx = release_rx.clone();
                async move {
                    started.fetch_add(1, Ordering::AcqRel);
                    release_rx
                        .wait_for(|released| *released)
                        .await
                        .expect("test release sender should remain open");
                    BlockingCommandResponse
                }
            }
        })
        .expect("blocking command handler should register");
    transport_b
        .register_handler::<BranchTablePageRequest, _, _>(|_context, _request| async move {
            BranchOwnershipResponse {
                result: Ok(BranchOwnershipAnswer::Table {
                    version: 1,
                    total: 0,
                    entries: Vec::new(),
                }),
            }
        })
        .expect("branch page handler should register");

    let mut blocked = Vec::new();
    for _ in 0..connection::stream_slots::COMMANDS_SHARED_STREAMS {
        let requester = transport_a.clone();
        let target = node_b.clone();
        blocked.push(nervix_primitives::task::spawn(async move {
            requester.request(&target, BlockingCommandRequest).await
        }));
    }
    timeout(Duration::from_secs(10), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if started.load(Ordering::Acquire) == connection::stream_slots::COMMANDS_SHARED_STREAMS
            {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("all command streams should become occupied");

    let request = BranchTablePageRequest {
        subject: BranchPartitionSubject {
            domain: DomainName::parse("test").expect("valid domain"),
            parametrizer: ParametrizerName::parse("tenants").expect("valid parametrizer"),
            unit: Unit::SINGLE,
            epoch: PartitionEpochNumber::FIRST,
        },
        version: Some(1),
        offset: 0,
    };
    let response = timeout(
        Duration::from_secs(5),
        transport_a.request(&node_b, request),
    )
    .await
    .expect("branch page request should not wait for a command stream")
    .expect("branch page request should succeed");
    assert!(matches!(
        response.result,
        Ok(BranchOwnershipAnswer::Table {
            version: 1,
            total: 0,
            entries
        }) if entries.is_empty()
    ));

    release.send_replace(true);
    for request in blocked {
        assert_eq!(
            request
                .await
                .expect("blocking command request should join")
                .expect("blocking command request should finish after release"),
            BlockingCommandResponse
        );
    }
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}
