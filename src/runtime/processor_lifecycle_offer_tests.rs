//! A processor offers its replicas the lifecycle that names a new branch.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of when a processor unit offers its lifecycle: as its first branch appears, at most
//!   once every publication interval, and once an assignment gives it a replica.
//! - **Depends on.** The window fixture of the processor restore tests, the production supervisor loop
//!   and state store.
//! - **Must not know.** How a replica installs what it is offered.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::ClusterNodeName;
use nervix_primitives::time::Instant;

use super::*;

/// Give the fixture's processor, which runs on `node-1`, the replicas `replicas`.
fn assign_replicas(
    fixture: &OpenWindowFixture,
    runtime: &Runtime,
    domain: &DomainName,
    replicas: BTreeSet<ClusterNodeName>,
) {
    let local = named::<ClusterNodeName>("node-1");
    runtime.publish_state_assignment(
        DomainNodeRef::node_in(
            domain.clone(),
            ModelKind::WindowProcessor,
            fixture.processor.clone(),
        ),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                inferencer_model: None,
                wasm_state_generations: None,
            },
            checkpoint_owners: Some(CheckpointOwners {
                primary: Some(local.clone()),
                executors: BTreeSet::from([local]),
                replicas,
            }),
        },
    );
}

/// The branches named by the lifecycle the processor last offered its replicas, or nothing before
/// it offered one.
pub(super) fn offered_branches(
    fixture: &OpenWindowFixture,
    runtime: &Runtime,
    domain: &DomainName,
) -> Option<BTreeSet<String>> {
    let placement = branch_lru_placement(runtime, domain, &fixture.template)
        .expect("the window processor's lifecycle is placed");
    let offered = runtime.branch_lifecycle(&placement)?.offered()?;
    Some(lifecycle_branches(&offered.snapshot().payload))
}

/// Wait until the lifecycle the processor offered names each of `branches`.
async fn until_offered(
    fixture: &OpenWindowFixture,
    runtime: &Runtime,
    domain: &DomainName,
    branches: &[&Option<BranchKey>],
) {
    let expected: BTreeSet<String> = branches
        .iter()
        .map(|branch| {
            let key = branch.as_ref().expect("the fixture's branches have keys");
            key.as_str().to_string()
        })
        .collect();
    timeout(WAIT, async {
        while offered_branches(fixture, runtime, domain).as_ref() != Some(&expected) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the processor offers the lifecycle that names its new branches before its snapshot");
    // The fixture's lifecycle snapshot comes a minute after the processor starts, so only the
    // offer stored this lifecycle.
    assert_eq!(
        stored_branches(fixture, runtime, domain),
        Some(expected),
        "the processor stores each lifecycle before it offers it"
    );
}

/// A replica installs a branch's state only once a lifecycle names the branch. The processor stores
/// and offers one as its first branch appears, long before its lifecycle snapshot, and the branches
/// that appear within a publication interval of that offer share the next one.
#[nervix_primitives::test]
async fn a_processor_offers_its_new_branches_at_most_once_every_publication_interval() {
    let mut fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-1")).await;
    let partition = parametrize(&mut fixture, &runtime, &domain);
    assign_replicas(
        &fixture,
        &runtime,
        &domain,
        BTreeSet::from([named::<ClusterNodeName>("node-2")]),
    );
    let output = fixture.start_output(&runtime, &domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    let gamma = string_branch_key("tenant", "gamma");

    // The first offer comes after this instant, so the second comes no sooner than one interval
    // after it, however slowly this test observes either.
    let before_the_first_offer = Instant::now();
    place(&partition, &acme, 1).await;
    input
        .broadcast(fixture.input_batch(&acme, 10, AckSet::empty()))
        .await
        .expect("the first branch's row queues");
    until_offered(&fixture, &runtime, &domain, &[&acme]).await;
    for (branch, latency) in [(&beta, 20), (&gamma, 30)] {
        place(&partition, branch, latency).await;
        input
            .broadcast(fixture.input_batch(branch, latency, AckSet::empty()))
            .await
            .expect("a later branch's row queues");
    }
    until_offered(&fixture, &runtime, &domain, &[&acme, &beta, &gamma]).await;
    assert!(
        before_the_first_offer.elapsed() >= *runtime.inner.state_publication_interval.value(),
        "the later branches were offered within an interval of the first offer"
    );

    processor.stop().await;
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture relay owner stops");
}

/// A processor without a replica forms no lifecycle for its new branches. Once an assignment gives
/// it a replica, it offers the lifecycle that names the branches that appeared before.
#[nervix_primitives::test]
async fn a_processor_offers_its_branches_once_an_assignment_gives_it_a_replica() {
    let mut fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-1")).await;
    let partition = parametrize(&mut fixture, &runtime, &domain);
    assign_replicas(&fixture, &runtime, &domain, BTreeSet::new());
    let output = fixture.start_output(&runtime, &domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    let acme = string_branch_key("tenant", "acme");
    place(&partition, &acme, 1).await;
    let (acks, completion) = AckSet::root();
    input
        .broadcast(fixture.input_batch(&acme, 10, acks))
        .await
        .expect("the branch's row queues");
    // A window confirms a row as it admits it, so the branch exists once the row is confirmed.
    assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    assert_eq!(
        offered_branches(&fixture, &runtime, &domain),
        None,
        "a processor without a replica has nobody to offer its lifecycle to"
    );

    assign_replicas(
        &fixture,
        &runtime,
        &domain,
        BTreeSet::from([named::<ClusterNodeName>("node-2")]),
    );
    until_offered(&fixture, &runtime, &domain, &[&acme]).await;

    processor.stop().await;
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture relay owner stops");
}
