//! What the owners of a WASM processor's units report for its description, and what the asking node
//! makes of their reports.
//!
//! Layer: test harness.
//! - **Owns.** Checks of an owner's counts, of the owner's refusals and of the description joined
//!   from the owners' reports.
//! - **Depends on.** The test service, the schedule fixtures and the WASM inspection vocabulary.
//! - **Must not know.** The session encoding or the interconnect implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::num::NonZeroU64;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    BranchKeyFingerprint, CreateSchema, Model, NodeParametrization, ParametrizerName, ParseAsType,
    ResolvedParametrization, ResolvedParametrizerPartitions, ScheduledDomain, SchemaField,
    WasmCheckpointCounts, WasmCheckpointState, WasmReplicaProgress, WasmStateGeneration,
};
use nonzero_ext::nonzero;

use super::*;
use crate::application::test_fixtures::{
    TestService, build_test_service, named, node_named, publish_membership_of_this_node_alone,
    scheduled_node,
};

/// Two partitions that place a key by its fingerprint.
const PLACED_BY_KEY: ResolvedParametrizerPartitions =
    ResolvedParametrizerPartitions::Direct(nonzero!(2u16));

/// Two partitions whose keys an external producer places.
const PLACED_BY_PRODUCER: ResolvedParametrizerPartitions =
    ResolvedParametrizerPartitions::Inherited(nonzero!(2u16));

fn processor() -> WasmProcessorName {
    named("counting_guest")
}

/// A WASM processor of two partitions, each executed by the owner given for it and copied to the
/// node "replica".
fn processor_on(
    partitions: ResolvedParametrizerPartitions,
    owners: [&ClusterNodeName; 2],
) -> NodeSchedule {
    let mut node = scheduled_node("counting_guest", ModelKind::WasmProcessor);
    let Model::WasmProcessor(config) = node.node.config.as_mut() else {
        unreachable!("the fixture schedules a WASM processor");
    };
    let parametrizer: ParametrizerName = named("tenants");
    config.parametrized_by = NodeParametrization::parametrized_by(parametrizer.clone());
    let key = CreateSchema {
        labels: Default::default(),
        name: named("tenant_key"),
        fields: vec![SchemaField {
            name: named("tenant"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        }],
    };
    let mut node = node.with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
        parametrizer,
        key,
        partitions,
    )));
    for (partition, owner) in (0u32..).zip(owners) {
        let placed = node.placement.place_unit(
            Unit::partition(partition),
            Some(owner.clone()),
            vec![owner.clone(), node_named("replica")],
        );
        assert!(placed, "a layout of two partitions schedules both units");
    }
    node
}

fn domain_of(node: NodeSchedule) -> ScheduledDomain {
    ScheduledDomain::new(named("default"), vec![node], Vec::new())
}

fn placed(domain: &ScheduledDomain) -> PlacedNode<'_> {
    domain
        .scheduled::<CreateWasmProcessor>(&processor())
        .assured("the fixture schedules the processor")
        .placed
}

/// The first save of the branch with key fingerprint `number`, which waits for a disk and for its
/// replica. A layout of two partitions that places a key by its fingerprint gives the branch to the
/// partition of the number's parity.
fn first_save(number: u64) -> WasmCheckpointInspection {
    let mut fingerprint = [0; 32];
    fingerprint[..8].copy_from_slice(&number.to_le_bytes());
    WasmCheckpointInspection {
        branch: Some(BranchKeyFingerprint::new(fingerprint)),
        state: WasmCheckpointState {
            generation: WasmStateGeneration::FIRST,
            published_revision: NonZeroU64::new(1),
            persisted_revision: None,
            replicas: vec![WasmReplicaProgress {
                node: node_named("replica"),
                replicated_revision: None,
            }],
            latest_save_failed: false,
        },
    }
}

/// What `owner` reports by `domain`'s schedule while it holds `branches` saved branches of each
/// partition.
fn report_of(domain: &ScheduledDomain, owner: &ClusterNodeName, branches: u64) -> WasmOwnerReport {
    let mut checkpoints = BTreeMap::new();
    for partition in 0..2 {
        let mut held = Vec::new();
        for branch in 0..branches {
            held.push(first_save(2 * branch + partition));
        }
        let partition = u32::try_from(partition).assured("a partition of two fits 32 bits");
        checkpoints.insert(Unit::partition(partition), held);
    }
    WasmOwnerReport::of(
        placed(domain),
        owner,
        vec![format!("reported by {owner}")],
        checkpoints,
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .assured("every scheduled unit of a WASM processor has lifetimes")
}

#[nervix_primitives::test]
async fn what_an_owner_reports_of_a_unit_is_as_large_for_one_branch_as_for_twenty_thousand() {
    let owner = node_named("owner");
    let domain = domain_of(processor_on(PLACED_BY_KEY, [&owner, &owner]));
    let mut sizes = Vec::new();
    for branches in [1, 20_000] {
        let report = report_of(&domain, &owner, branches);
        let mut encoded = Vec::new();
        for described in report.units {
            assert_eq!(
                u64::try_from(described.state.checkpoints.total),
                Ok(branches),
                "the owner counts every branch of a unit"
            );
            let frame = WasmProcessorDescriptionFrame::Unit(described);
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&frame)
                .assured("a unit's description encodes");
            encoded.push(bytes.len());
        }
        assert_eq!(encoded.len(), 2, "the owner executes both units");
        sizes.push(encoded);
    }
    assert_eq!(sizes[0], sizes[1]);
}

/// While a partition count changes, a key's state stays in its former unit until its new one claims
/// it, and the two units can run on different nodes.
#[nervix_primitives::test]
async fn a_branch_counts_in_the_unit_that_holds_its_state() {
    let first = node_named("first");
    let second = node_named("second");
    for partitions in [PLACED_BY_KEY, PLACED_BY_PRODUCER] {
        let domain = domain_of(processor_on(partitions, [&first, &second]));
        // The fingerprint of the second branch gives its key to the second unit, which has not
        // claimed it.
        let held = BTreeMap::from([(Unit::partition(0), vec![first_save(0), first_save(1)])]);
        let guests = BTreeMap::from([(
            Unit::partition(0),
            WasmUnitGuests {
                guests: 2,
                bytes: 131_072,
            },
        )]);
        let holding = WasmOwnerReport::of(
            placed(&domain),
            &first,
            Vec::new(),
            held,
            BTreeMap::new(),
            guests,
        )
        .assured("every scheduled unit of a WASM processor has lifetimes");
        let waiting = report_of(&domain, &second, 0);
        let mut reports = WasmReports::of(placed(&domain));
        reports.add(&first, holding);
        reports.add(&second, waiting);
        let description = reports
            .into_description()
            .assured("every scheduled unit of a WASM processor has lifetimes");
        let mut branches = Vec::new();
        let mut guests = Vec::new();
        for described in &description.units {
            branches.push(described.state.checkpoints.total);
            guests.push(described.guests.guests);
        }
        assert_eq!(branches, [2, 0], "{partitions:?}");
        assert_eq!(guests, [2, 0], "{partitions:?}");
    }
}

#[nervix_primitives::test]
async fn the_asking_node_takes_each_unit_from_the_owner_its_schedule_names() {
    let first = node_named("first");
    let second = node_named("second");
    // The second unit has moved. Its former owner still answers from the schedule before the move.
    let before = domain_of(processor_on(PLACED_BY_KEY, [&first, &first]));
    let after = domain_of(processor_on(PLACED_BY_KEY, [&first, &second]));
    for former_owner_first in [true, false] {
        let mut answers = vec![
            (&first, report_of(&before, &first, 5)),
            (&second, report_of(&after, &second, 3)),
        ];
        assert_eq!(answers[0].1.units.len(), 2);
        assert_eq!(
            answers[1].1.units.len(),
            1,
            "an owner reports the units it executes"
        );
        if !former_owner_first {
            answers.reverse();
        }
        let mut reports = WasmReports::of(placed(&after));
        let mut metrics = Vec::new();
        for (owner, report) in answers {
            metrics.extend(report.metrics.clone());
            reports.add(owner, report);
        }
        let description = reports
            .into_description()
            .assured("every scheduled unit of a WASM processor has lifetimes");
        let mut counted = Vec::new();
        for described in &description.units {
            counted.push((described.unit, described.state.checkpoints.total));
        }
        assert_eq!(
            counted,
            [(Unit::partition(0), 5), (Unit::partition(1), 3)],
            "the former owner answered first: {former_owner_first}"
        );
        assert_eq!(description.metrics, metrics);
    }
}

#[nervix_primitives::test]
async fn a_unit_its_owner_left_out_has_its_scheduled_lifetimes_and_counts_nothing() {
    let first = node_named("first");
    let second = node_named("second");
    // The second unit has moved to the owner of the first one, which still answers from the
    // schedule before the move.
    let before = domain_of(processor_on(PLACED_BY_KEY, [&first, &second]));
    let mut moved = processor_on(PLACED_BY_KEY, [&first, &first]);
    moved
        .placement
        .begin_wasm_unit_state_generation(Unit::partition(1));
    let after = domain_of(moved);
    let mut reports = WasmReports::of(placed(&after));
    reports.add(&first, report_of(&before, &first, 4));
    let description = reports
        .into_description()
        .assured("every scheduled unit of a WASM processor has lifetimes");
    let [reported, unreported] = description.units.as_slice() else {
        panic!("a description names both scheduled units");
    };
    assert_eq!(reported.state.checkpoints.total, 4);
    assert_eq!(unreported.unit, Unit::partition(1));
    assert_eq!(
        unreported.state.default_generation,
        WasmStateGeneration::try_from(2).assured("two is a generation")
    );
    assert_eq!(
        unreported.state.checkpoints,
        WasmCheckpointCounts {
            total: 0,
            empty: 0,
            awaiting_storage: 0,
            awaiting_replicas: 0,
            failed: 0,
        }
    );
    assert_eq!(unreported.guests, WasmUnitGuests::default());
}

#[nervix_primitives::test(start_paused = true)]
async fn an_owner_that_left_fails_the_description_with_the_error_of_its_request() {
    let TestService {
        service,
        registry: _,
        path,
    } = build_test_service(false).await;
    publish_membership_of_this_node_alone(&service);
    let departed = node_named("departed");
    let asked = service
        .remote_wasm_report(&named("default"), &processor(), &departed)
        .await;
    let Err(error) = asked else {
        panic!("membership no longer lists the owner");
    };
    let ObservationError::RemoteDescribeRequest {
        domain,
        entity,
        node,
    } = error.current_context()
    else {
        panic!("the report must name the request that failed: {error:?}");
    };
    assert_eq!(domain.as_str(), "default");
    assert_eq!(entity.kind, ModelKind::WasmProcessor);
    assert_eq!(entity.identifier.as_str(), "counting_guest");
    assert_eq!(node, &departed);
    assert!(error.contains::<nervix_interconnect::RequestError>());
    drop(service);
    std::fs::remove_dir_all(path).assured("the test database is removed");
}

#[nervix_primitives::test]
async fn a_node_reports_only_a_scheduled_processor_it_executes() {
    let TestService {
        service,
        registry: _,
        path,
    } = build_test_service(true).await;
    let domain: DomainName = named("default");
    let request = |domain: &str| DescribeWasmProcessorUnits {
        domain: named(domain),
        processor: processor(),
    };
    let subject = RemoteOperationSubject::entity(&domain, ModelKind::WasmProcessor, processor());

    let unknown = service.requested_wasm_report(request("elsewhere")).await;
    assert_eq!(
        unknown.err(),
        Some(RemoteOperationFailure::unavailable(
            RemoteOperationSubject::domain(&named("elsewhere"))
        ))
    );
    let unscheduled = service.requested_wasm_report(request("default")).await;
    assert_eq!(
        unscheduled.err(),
        Some(RemoteOperationFailure::unavailable(subject.clone()))
    );

    let local = service.inner.consensus.local_node_id().clone();
    let other = node_named("other");
    for (owners, answer) in [
        (
            [&other, &other],
            Err(RemoteOperationFailure::rejected(subject)),
        ),
        ([&other, &local], Ok(vec![Unit::partition(1)])),
    ] {
        nervix_primitives::task::consume_budget().await;
        let inputs = service
            .inner
            .consensus
            .domain_planning_inputs(&domain)
            .await;
        let scheduled = domain_of(processor_on(PLACED_BY_KEY, owners));
        service
            .inner
            .consensus
            .change_domain_schedule(inputs.placement_change(Some(&scheduled)), None)
            .await
            .assured("the current captured schedule basis is accepted");
        let mut reported = Vec::new();
        let result = match service.requested_wasm_report(request("default")).await {
            Ok(report) => {
                for described in report.units {
                    reported.push(described.unit);
                }
                Ok(reported)
            }
            Err(failure) => Err(failure),
        };
        assert_eq!(result, answer);
    }
    drop(service);
    std::fs::remove_dir_all(path).assured("the test database is removed");
}
