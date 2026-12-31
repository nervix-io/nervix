//! Unit tests of partition-claim accounting, catalog pagination, forget pages and claim step waits.
//!
//! Layer: test harness.
//!
//! - **Owns.** Deterministic tests for [`PartitionClaimant`], [`ReadCatalog`], [`ForgetPages`],
//!   [`UnitPartitionTransition`], claim step routing and waiting, and what holds for the branch
//!   tables on the claimant's node as a holder is asked.
//! - **Depends on.** The production partition-claim types and loopback test fixtures.
//! - **Must not know.** Processor branch execution or materialized relay storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{RuntimeState, Transport};
use nervix_models::{
    CheckpointLineage, DeduplicatorName, FieldName, ModelName, ResolvedParametrizerPartitions,
    SchemaFingerprint,
};
use nervix_primitives::sync::mpsc;

use super::*;
use crate::{
    runtime::{
        RuntimeStatePlacement,
        parametrizer_partition::{
            follower_tests::OwnerAndFollower,
            transition_tests::{direct, inherited},
        },
        test_fixtures::{
            attach_loopback_cluster, domain, install_test_domain_revision, named, place_test_units,
            test_execution_revision,
        },
    },
    runtime_schema::RuntimeValue,
};

fn tenant(name: &str) -> BranchKey {
    BranchKey::from_fields([(
        FieldName::parse("tenant").assured("the test uses a valid field name"),
        RuntimeValue::String(name.to_string()),
    )])
    .assured("one field forms a branch key")
}

/// A key's partition is the remainder of its fingerprint's seed under each count. So a branch comes
/// to a partition only from the ones whose number leaves the same remainder under the greatest
/// common divisor of both counts. Where external partitions decide, it can come from any.
#[test]
fn a_branch_comes_to_a_unit_only_from_units_that_share_its_remainder() {
    type Partitions = ResolvedParametrizerPartitions;

    let moving_to = |unit: u32, from: u16, to: u16, count: fn(u16) -> Partitions| {
        let change = UnitPartitionTransition {
            parametrizer: named("by_tenant"),
            epoch: PartitionEpochNumber::FIRST,
            current: RelayPartitioning::of_partitions(count(to)),
            previous: RelayPartitioning::of_partitions(count(from)),
            holding: BTreeSet::new(),
            unit: Unit::partition(unit),
        };
        change.units_moving_here()
    };
    let partitions = |numbers: &[u32]| {
        let units = numbers.iter().map(|number| Unit::partition(*number));
        units.collect::<BTreeSet<_>>()
    };
    assert_eq!(moving_to(5, 4, 8, direct), partitions(&[1, 5]));
    assert_eq!(moving_to(1, 4, 8, direct), partitions(&[1]));
    assert_eq!(moving_to(1, 8, 4, direct), partitions(&[1, 5]));
    assert_eq!(moving_to(1, 6, 4, direct), partitions(&[1, 3, 5]));
    assert_eq!(moving_to(2, 3, 4, direct), partitions(&[0, 1, 2]));
    assert_eq!(
        moving_to(5, 1, 8, direct),
        BTreeSet::from([Unit::SINGLE, Unit::partition(5)])
    );
    assert_eq!(moving_to(1, 2, 4, inherited), partitions(&[0, 1, 2, 3]));
}

/// A placement holds a shared stream while its partition claims the key from another one. The
/// holder of a processor's state may wait for a reingestor that needs such a stream before it
/// answers. So the two claims must not take streams from each other, and travel as different
/// requests. Each node here answers only the one it should get.
#[nervix_primitives::test]
async fn a_claim_on_a_partition_and_a_claim_on_state_travel_as_different_requests() {
    let nodes = OwnerAndFollower::start().await;
    let not_held = || PartitionTransitionResponse {
        result: Ok(PartitionTransitionAnswer::Claim(
            PartitionClaimOutcome::NotHeld,
        )),
    };
    nodes
        .owner
        .transport
        .register_handler::<BranchClaimRequest, _, _>(move |_context, _request| async move {
            not_held()
        })
        .assured("the fixture registers no handler for a claim");
    nodes
        .follower
        .transport
        .register_handler::<StateClaimRequest, _, _>(
            move |_context, _request| async move { not_held() },
        )
        .assured("the fixture registers no handler for a claim");

    let on_the_partition = PartitionClaimSubject {
        domain: domain("default"),
        entity: NodeRef::new(ModelKind::Parametrizer, named::<ModelName>("by_tenant")),
        epoch: PartitionEpochNumber::FIRST,
        holder: Unit::SINGLE,
        claimant: Unit::partition(1),
    };
    let on_the_state = PartitionClaimSubject {
        entity: NodeRef::new(ModelKind::Relay, named::<ModelName>("tenant_events")),
        ..on_the_partition.clone()
    };
    for (claimant, subject) in [
        (&nodes.follower, on_the_partition),
        (&nodes.owner, on_the_state),
    ] {
        let outcome = claimant
            .runtime
            .request_partition_release(
                &subject,
                &tenant("acme"),
                PartitionReleaseTime::WorkFinished,
            )
            .await
            .expect("the node that owns the unit answers this kind of claim");
        assert_eq!(outcome, PartitionClaimOutcome::NotHeld);
    }
}

/// A partition took the branch of `beta` over while the claimant's node was out of reach of the
/// partition's owner, so no table on that node tells of it. Once the holder gave up what it keeps
/// of the branch, only the claimant's unit has it. So by the time the holder is asked, nobody on
/// the node lists the unit's branches any more, until the owner confirmed its table. The table
/// names `acme`, whose claim has nobody wait.
#[nervix_primitives::test]
async fn nobody_lists_branches_once_a_holder_is_asked_for_one_that_no_table_tells_of() {
    let nodes = OwnerAndFollower::start().await;
    let claimant = nodes.owner.runtime.clone();
    let transition = UnitPartitionTransition {
        parametrizer: named("by_tenant"),
        epoch: PartitionEpochNumber::FIRST.next(),
        current: RelayPartitioning::of_partitions(inherited(8)),
        previous: RelayPartitioning::of_partitions(inherited(1)),
        holding: BTreeSet::new(),
        unit: Unit::partition(5),
    };
    let own = claimant.install_test_branch_partition_of_epoch(
        &domain("default"),
        &transition.parametrizer,
        transition.unit,
        transition.epoch,
        named("node-3"),
    );
    own.replace(1, [(tenant("acme"), 1)]);
    let lists = {
        let claimant = claimant.clone();
        let parametrizer = transition.parametrizer.clone();
        let unit = transition.unit;
        move || {
            claimant
                .settled_branch_table(&domain("default"), &parametrizer, unit)
                .is_ok()
        }
    };
    let (asked, mut listed_as_asked) = mpsc::channel(1);
    nodes
        .follower
        .transport
        .register_handler::<StateClaimRequest, _, _>({
            let lists = lists.clone();
            move |_context, _request| {
                let listed = lists();
                let asked = asked.clone();
                async move {
                    asked
                        .send(listed)
                        .await
                        .assured("the test reads what each question finds");
                    PartitionTransitionResponse {
                        result: Ok(PartitionTransitionAnswer::Claim(
                            PartitionClaimOutcome::NotHeld,
                        )),
                    }
                }
            }
        })
        .assured("the fixture registers no handler for a claim");

    let subject = PartitionClaimSubject {
        domain: domain("default"),
        entity: NodeRef::new(ModelKind::Relay, named::<ModelName>("tenant_events")),
        epoch: transition.epoch,
        holder: Unit::SINGLE,
        claimant: transition.unit,
    };
    for (name, listed) in [("acme", true), ("beta", false)] {
        claimant
            .ask_for_state(
                &subject,
                &transition,
                &tenant(name),
                PartitionReleaseTime::WorkFinished,
            )
            .await
            .expect("the node that runs the relay answers");
        assert_eq!(listed_as_asked.recv().await, Some(listed));
        assert_eq!(lists(), listed);
    }
    own.receive_complete_table(2, [(tenant("acme"), 1), (tenant("beta"), 1)])
        .await;
    assert!(lists());
}

/// A step of a claim on a processor waits for what other processors do, so it must not keep a
/// stream from the steps that wait for nothing. A forget that a claim or input waits for must
/// not wait behind the ones nothing waits for either.
#[test]
fn a_step_travels_as_the_request_its_holder_and_what_waits_for_it_call_for() {
    let entity = |kind| NodeRef::new(kind, named::<ModelName>("totals"));
    let every = [
        ForgetAwaitedBy::Claim,
        ForgetAwaitedBy::HolderInput,
        ForgetAwaitedBy::Transition,
    ];

    let partition = entity(ModelKind::Parametrizer);
    assert_eq!(
        ClaimRequestKind::reading(&partition),
        ClaimRequestKind::Partition
    );
    assert_eq!(
        ClaimRequestKind::releasing(&partition),
        ClaimRequestKind::Partition
    );
    assert_eq!(
        every.map(|awaited_by| ClaimRequestKind::forgetting(&partition, awaited_by)),
        [ClaimRequestKind::Partition; 3]
    );

    let relay = entity(ModelKind::Relay);
    assert_eq!(ClaimRequestKind::reading(&relay), ClaimRequestKind::State);
    assert_eq!(ClaimRequestKind::releasing(&relay), ClaimRequestKind::State);
    assert_eq!(
        every.map(|awaited_by| ClaimRequestKind::forgetting(&relay, awaited_by)),
        [ClaimRequestKind::State; 3]
    );

    for kind in [
        ModelKind::Correlator,
        ModelKind::Deduplicator,
        ModelKind::Inferencer,
        ModelKind::Reorderer,
        ModelKind::WasmProcessor,
        ModelKind::WindowProcessor,
    ] {
        let processor = entity(kind);
        assert_eq!(
            ClaimRequestKind::reading(&processor),
            ClaimRequestKind::State
        );
        assert_eq!(
            ClaimRequestKind::releasing(&processor),
            ClaimRequestKind::Processor
        );
        assert_eq!(
            every.map(|awaited_by| ClaimRequestKind::forgetting(&processor, awaited_by)),
            [
                ClaimRequestKind::Processor,
                ClaimRequestKind::Processor,
                ClaimRequestKind::ProcessorForget
            ]
        );
    }
}

/// Has `peer` name each request of type `M` it is sent in `arrivals`, and answer it.
fn name_arrivals_of<M>(peer: &Transport, arrivals: &mpsc::Sender<&'static str>)
where
    M: InterconnectRequest<Response = PartitionTransitionResponse>,
{
    let arrivals = arrivals.clone();
    peer.register_handler::<M, _, _>(move |_context, _request| {
        let arrivals = arrivals.clone();
        async move {
            arrivals
                .send(M::NAME)
                .await
                .assured("the test reads every arrival");
            PartitionTransitionResponse {
                result: Ok(PartitionTransitionAnswer::Forgotten),
            }
        }
    })
    .assured("the fixture registers no handler for a claim");
}

/// The owner of a holding unit answers all four requests alike, so only the request that
/// arrives shows which streams the step took.
#[nervix_primitives::test]
async fn every_kind_of_step_reaches_the_holders_node_as_its_own_request() {
    let nodes = OwnerAndFollower::start().await;
    let (arrivals, mut arrived) = mpsc::channel(1);
    name_arrivals_of::<BranchClaimRequest>(&nodes.follower.transport, &arrivals);
    name_arrivals_of::<StateClaimRequest>(&nodes.follower.transport, &arrivals);
    name_arrivals_of::<ProcessorClaimRequest>(&nodes.follower.transport, &arrivals);
    name_arrivals_of::<ProcessorForgetRequest>(&nodes.follower.transport, &arrivals);

    let subject = PartitionClaimSubject {
        domain: domain("default"),
        entity: NodeRef::new(ModelKind::Relay, named::<ModelName>("tenant_events")),
        epoch: PartitionEpochNumber::FIRST,
        holder: Unit::SINGLE,
        claimant: Unit::partition(1),
    };
    for (kind, name) in [
        (ClaimRequestKind::Partition, BranchClaimRequest::NAME),
        (ClaimRequestKind::State, StateClaimRequest::NAME),
        (ClaimRequestKind::Processor, ProcessorClaimRequest::NAME),
        (
            ClaimRequestKind::ProcessorForget,
            ProcessorForgetRequest::NAME,
        ),
    ] {
        let step = PartitionTransitionRequest::Forget {
            subject: subject.clone(),
            keys: Vec::new(),
            confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
        };
        let answer = nodes
            .owner
            .runtime
            .send_partition_request(step, kind)
            .await
            .expect("the node that owns the unit answers");
        assert_eq!(answer, PartitionTransitionAnswer::Forgotten);
        assert_eq!(arrived.recv().await, Some(name));
    }
}

/// A holder stores once for all the keys of a request, so the keys it is asked to forget fill
/// as few requests as their size allows. A key too large to share a request still gets one, and
/// no request names keys of two holders.
#[test]
fn the_keys_a_holder_is_asked_to_forget_fill_as_few_requests_as_their_size_allows() {
    const HOLDER: Unit = Unit::partition(1);
    const OTHER_HOLDER: Unit = Unit::partition(2);
    let page = |holder: Unit, keys: &[&BranchKey]| {
        let mut named = Vec::with_capacity(keys.len());
        for key in keys {
            named.push(PartitionCatalogKey::from(*key));
        }
        ForgetPage {
            holder,
            keys: named,
        }
    };
    // A request of one mebibyte has room for three keys of this length.
    let [first, second, third, fourth] =
        ["a", "b", "c", "d"].map(|letter| tenant(&letter.repeat(10_000)));
    let oversized = tenant(&"o".repeat(40_000));
    let elsewhere = tenant("elsewhere");

    let mut pages = ForgetPages::new(&Executor::default());
    for key in [&first, &second, &third, &oversized, &fourth] {
        pages.add(key, HOLDER);
    }
    pages.add(&elsewhere, OTHER_HOLDER);
    assert_eq!(
        pages.into_pages(),
        vec![
            page(HOLDER, &[&first, &second, &third]),
            page(HOLDER, &[&oversized]),
            page(HOLDER, &[&fourth]),
            page(OTHER_HOLDER, &[&elsewhere]),
        ]
    );
    assert!(
        ForgetPages::new(&Executor::default())
            .into_pages()
            .is_empty(),
        "a unit that owes nothing sends nothing"
    );
}

/// A backup's copy can settle every claim of a unit at once, and all their forgets then wait for
/// the replicas or the end of the pause. So a forget that waits holds no request yet.
#[test]
fn a_forget_that_waits_for_the_replicas_or_the_end_of_a_copy_holds_no_request() {
    let runtime = Runtime::default();
    let subject = PartitionClaimSubject {
        domain: domain("payments"),
        entity: NodeRef::new(ModelKind::Deduplicator, named::<DeduplicatorName>("unique")),
        epoch: PartitionEpochNumber::FIRST.next(),
        holder: Unit::partition(1),
        claimant: Unit::partition(5),
    };
    let beta = ForgetPage::of(&tenant("beta"), subject.holder);
    let lifecycle = RuntimeStatePlacement {
        checkpoint_lineage: CheckpointLineage::new(0).into(),
        domain: subject.domain.clone(),
        state: RuntimeState::BranchLru {
            schema: SchemaFingerprint::from_digest([0; 32]),
        },
        kind: subject.entity.kind,
        identifier: subject.entity.identifier.clone(),
        unit: subject.claimant,
        branch_key: None,
    };
    let taken = TakenOver::branch(lifecycle, 1, tenant("beta"));
    let ended = CancellationToken::new();

    let awaited_by = ForgetAwaitedBy::Transition;
    let waiting =
        size_of_val(&runtime.forget_claimed_keys(&subject, &beta, &taken, awaited_by, &ended));
    let request = size_of_val(&runtime.request_partition_forget(&subject, &beta, awaited_by));

    assert!(
        waiting < request,
        "a waiting forget of {waiting} bytes holds its request of {request} bytes"
    );
}

#[test]
fn inputs_park_until_the_catalog_is_read_and_a_key_no_peer_holds_begins_with_them_in_order() {
    let mut claimant = PartitionClaimant::new(8);
    let eta = tenant("eta");
    assert_eq!(
        claimant.admit(eta.clone(), 1),
        ClaimAdmission::Parked {
            start: ClaimStart::CatalogRead
        }
    );
    assert_eq!(
        claimant.admit(eta.clone(), 2),
        ClaimAdmission::Parked {
            start: ClaimStart::Nothing
        }
    );
    let resolutions = claimant.catalog_read(BTreeMap::new());
    assert_eq!(
        resolutions,
        vec![CatalogResolution::Begin {
            key: eta.clone(),
            inputs: VecDeque::from([1, 2])
        }]
    );
    assert!(!claimant.is_parked(&eta));
    assert_eq!(claimant.admit(tenant("acme"), 3), ClaimAdmission::Begin(3));
}

#[test]
fn a_claimant_counts_the_keys_whose_input_waits_and_not_their_inputs() {
    let mut claimant = PartitionClaimant::new(8);
    let beta = tenant("beta");
    let xi = tenant("xi");
    assert_eq!(claimant.waiting(), 0);
    claimant.admit(beta.clone(), 1);
    claimant.admit(beta.clone(), 2);
    assert_eq!(
        claimant.waiting(),
        1,
        "a further input of a waiting key adds no key"
    );
    claimant.admit(xi.clone(), 3);
    assert_eq!(claimant.waiting(), 2);
    // The catalog names beta's holder: beta's input keeps waiting for its claim, while xi,
    // which no peer holds, begins with its input and waits no longer.
    claimant.catalog_read(BTreeMap::from([(
        beta.fingerprint(),
        Unit::partition(1).into(),
    )]));
    assert_eq!(claimant.waiting(), 1);
    assert_eq!(claimant.claiming(), 1);
    claimant.claim_settled(&beta);
    assert_eq!(claimant.waiting(), 0);
    assert_eq!(claimant.claiming(), 0);
}

#[test]
fn a_key_a_peer_holds_is_claimed_once_and_its_input_runs_after_the_claim_in_arrival_order() {
    let mut claimant = PartitionClaimant::new(8);
    let beta = tenant("beta");
    claimant.catalog_read(BTreeMap::from([(
        beta.fingerprint(),
        Unit::partition(1).into(),
    )]));
    assert_eq!(
        claimant.admit(beta.clone(), 1),
        ClaimAdmission::Parked {
            start: ClaimStart::Claim {
                holder: Unit::partition(1)
            }
        }
    );
    assert_eq!(
        claimant.admit(beta.clone(), 2),
        ClaimAdmission::Parked {
            start: ClaimStart::Nothing
        }
    );
    assert_eq!(
        claimant.claiming(),
        1,
        "the key's claim from its holder is in flight"
    );
    assert_eq!(claimant.claim_settled(&beta), VecDeque::from([1, 2]));
    assert_eq!(claimant.claiming(), 0);
    // The settled key no longer names a holder, so its next input begins at once.
    assert_eq!(claimant.admit(beta, 3), ClaimAdmission::Begin(3));
}

#[test]
fn a_catalog_read_claims_every_parked_key_a_peer_holds_and_begins_the_others() {
    let mut claimant = PartitionClaimant::new(8);
    let beta = tenant("beta");
    let eta = tenant("eta");
    claimant.admit(beta.clone(), 1);
    claimant.admit(eta.clone(), 2);
    let resolutions = claimant.catalog_read(BTreeMap::from([(
        beta.fingerprint(),
        Unit::partition(5).into(),
    )]));
    assert_eq!(
        resolutions,
        vec![
            CatalogResolution::Claim {
                key: beta.clone(),
                holder: Unit::partition(5)
            },
            CatalogResolution::Begin {
                key: eta,
                inputs: VecDeque::from([2])
            }
        ]
    );
    assert!(claimant.is_parked(&beta));
    assert_eq!(claimant.claiming(), 1);
    assert_eq!(claimant.claim_settled(&beta), VecDeque::from([1]));
}

#[test]
fn a_key_that_is_asked_for_settles_as_one_with_input_does_and_takes_no_place() {
    let mut claimant = PartitionClaimant::new(1);
    let beta = tenant("beta");
    let eta = tenant("eta");
    assert_eq!(claimant.demand(beta.clone()), Some(ClaimStart::CatalogRead));
    for key in [&beta, &eta] {
        assert_eq!(
            claimant.demand(key.clone()),
            Some(ClaimStart::Nothing),
            "the catalog that is being read answers for every key"
        );
        assert!(claimant.is_moving(key));
    }
    assert!(!claimant.is_full(), "only inputs count toward the bound");
    assert_eq!(
        claimant.catalog_read(BTreeMap::from([(
            beta.fingerprint(),
            Unit::partition(1).into()
        )])),
        vec![
            CatalogResolution::Claim {
                key: beta.clone(),
                holder: Unit::partition(1)
            },
            CatalogResolution::Begin {
                key: eta.clone(),
                inputs: VecDeque::new()
            }
        ]
    );
    assert!(!claimant.is_moving(&eta));
    assert_eq!(
        claimant.admit(beta.clone(), 1),
        ClaimAdmission::Parked {
            start: ClaimStart::Nothing
        },
        "an input waits behind the claim that was asked for"
    );
    assert!(claimant.is_full());
    assert_eq!(claimant.claim_settled(&beta), VecDeque::from([1]));
    assert!(!claimant.is_moving(&beta));
    for key in [beta, eta] {
        assert_eq!(claimant.demand(key), None, "no unit holds the key any more");
    }
}

#[test]
fn a_key_whose_holder_is_known_or_can_be_looked_up_is_asked_for_directly() {
    let beta = tenant("beta");
    let mut cataloged = PartitionClaimant::<u64>::new(1);
    cataloged.catalog_read(BTreeMap::from([(
        beta.fingerprint(),
        Unit::partition(1).into(),
    )]));
    assert_eq!(
        cataloged.demand(beta.clone()),
        Some(ClaimStart::Claim {
            holder: Unit::partition(1)
        })
    );
    assert_eq!(
        cataloged.demand(beta.clone()),
        Some(ClaimStart::Nothing),
        "a claim in flight is not begun twice"
    );

    let mut inherited = PartitionClaimant::<u64>::new(1);
    inherited.catalog = ClaimCatalog::Lookup;
    assert_eq!(inherited.demand(beta.clone()), Some(ClaimStart::Locate));
    assert_eq!(inherited.demand(beta.clone()), Some(ClaimStart::Nothing));
    assert_eq!(
        inherited.located(beta.clone(), None),
        CatalogResolution::Begin {
            key: beta.clone(),
            inputs: VecDeque::new()
        }
    );
    assert!(!inherited.is_moving(&beta));
}

#[test]
fn the_bound_counts_every_parked_input_and_releases_as_keys_resolve() {
    let mut claimant = PartitionClaimant::new(2);
    let beta = tenant("beta");
    claimant.admit(beta.clone(), 1);
    assert!(!claimant.is_full());
    claimant.admit(tenant("kappa"), 2);
    assert!(claimant.is_full());
    claimant.catalog_read(BTreeMap::new());
    assert!(!claimant.is_full());
}

#[test]
fn a_failed_catalog_read_is_started_again_by_the_next_unresolved_input() {
    let mut claimant = PartitionClaimant::new(4);
    claimant.admit(tenant("beta"), 1);
    assert!(claimant.catalog_failed());
    assert!(!claimant.catalog_failed());
    assert_eq!(
        claimant.admit(tenant("lambda"), 2),
        ClaimAdmission::Parked {
            start: ClaimStart::CatalogRead
        }
    );
}

#[test]
fn a_claim_that_is_given_up_returns_its_input_and_leaves_the_key_with_its_holder() {
    let beta = tenant("beta");
    let eta = tenant("eta");
    let holder = Unit::partition(1);
    let mut cataloged = PartitionClaimant::new(2);
    cataloged.catalog_read(BTreeMap::from([(beta.fingerprint(), holder.into())]));
    cataloged.admit(beta.clone(), 1);
    cataloged.admit(beta.clone(), 2);
    assert!(cataloged.is_full());
    assert_eq!(cataloged.claim_abandoned(&beta), VecDeque::from([1, 2]));
    assert!(!cataloged.is_full());
    assert!(!cataloged.is_moving(&beta));
    assert_eq!(
        cataloged.admit(beta.clone(), 3),
        ClaimAdmission::Parked {
            start: ClaimStart::Claim { holder }
        },
        "the key does not begin here without the state its holder has"
    );

    let mut inherited = PartitionClaimant::new(4);
    inherited.catalog = ClaimCatalog::Lookup;
    inherited.admit(beta.clone(), 1);
    inherited.admit(eta.clone(), 2);
    assert_eq!(inherited.claim_abandoned(&beta), VecDeque::from([1]));
    assert!(
        inherited.is_parked(&eta),
        "input of another key goes on waiting"
    );
    assert_eq!(
        inherited.admit(beta, 3),
        ClaimAdmission::Parked {
            start: ClaimStart::Locate
        }
    );
}

#[test]
fn a_catalog_that_is_given_up_returns_the_input_that_waits_for_it_alone() {
    let mut claimant = PartitionClaimant::new(8);
    let beta = tenant("beta");
    let eta = tenant("eta");
    let offered = tenant("zeta");
    claimant.admit(beta.clone(), 1);
    claimant.admit(eta.clone(), 2);
    claimant.admit(beta, 3);
    // A claim that its holder offered waits for no catalog.
    claimant.claim_offered(offered.clone(), Unit::partition(1));
    claimant.admit(offered.clone(), 4);
    assert_eq!(claimant.catalog_abandoned(), VecDeque::from([1, 3, 2]));
    assert_eq!(claimant.waiting(), 1);
    assert_eq!(claimant.claim_settled(&offered), VecDeque::from([4]));
    assert_eq!(
        claimant.admit(eta, 5),
        ClaimAdmission::Parked {
            start: ClaimStart::CatalogRead
        },
        "the next input asks every holder again"
    );
}

#[test]
fn a_teardown_drains_every_parked_input_in_arrival_order() {
    let mut claimant = PartitionClaimant::new(4);
    claimant.admit(tenant("beta"), 1);
    claimant.admit(tenant("kappa"), 2);
    claimant.admit(tenant("beta"), 3);
    let drained = claimant.drain_parked();
    assert_eq!(
        drained,
        vec![
            (tenant("beta"), VecDeque::from([1, 3])),
            (tenant("kappa"), VecDeque::from([2]))
        ]
    );
    assert!(!claimant.is_full());
}

#[test]
fn a_unit_that_ends_its_claims_one_by_one_settles_those_it_chooses_and_keeps_the_others_input() {
    let mut claimant = PartitionClaimant::new(4);
    let beta = tenant("beta");
    let zeta = tenant("zeta");
    claimant.catalog_read(BTreeMap::from([
        (beta.fingerprint(), Unit::partition(1).into()),
        (zeta.fingerprint(), Unit::partition(1).into()),
    ]));
    claimant.admit(beta.clone(), 1);
    claimant.admit(zeta.clone(), 2);
    claimant.admit(beta.clone(), 3);
    assert!(claimant.claims_any(|key| *key == beta));
    assert!(!claimant.claims_any(|key| *key == tenant("xi")));

    let mut settled = VecDeque::new();
    while let Some(CatalogedKey { key, holder }) = claimant.end_claim() {
        assert_eq!(holder, Unit::partition(1));
        if key == beta {
            settled.extend(claimant.claim_settled(&key));
        }
    }
    assert_eq!(settled, VecDeque::from([1, 3]));
    assert!(!claimant.claims_any(|_| true));
    assert_eq!(
        claimant.drain_parked(),
        vec![(zeta, VecDeque::from([2]))],
        "the input of a claim that ended unsettled stays parked"
    );
}

/// A unit can take back the input of keys before their claims settle, to refuse it. The claims go
/// on: later input of the same keys waits for them as before, and no other key's input moves.
#[test]
fn input_taken_from_waiting_keys_frees_its_places_and_leaves_their_claims_in_flight() {
    let mut claimant = PartitionClaimant::new(2);
    let [beta, xi, zeta] = ["beta", "xi", "zeta"].map(tenant);
    claimant.catalog_read(BTreeMap::from(
        [&beta, &xi, &zeta].map(|key| (key.fingerprint(), Unit::partition(1).into())),
    ));
    claimant.admit(beta.clone(), 1);
    claimant.claim_installed(&beta);
    claimant.park_installed(beta.clone(), 2);
    claimant.park_installed(beta.clone(), 3);
    claimant.admit(zeta.clone(), 4);
    claimant.admit(xi.clone(), 5);
    assert!(claimant.is_full());

    assert_eq!(
        claimant.take_parked(|key| *key != zeta, |key| *key == beta),
        vec![1, 2, 3, 5]
    );
    assert!(
        !claimant.is_full(),
        "the input that was taken holds no place"
    );
    assert_eq!(claimant.claiming(), 3, "a claim goes on without its input");
    assert_eq!(claimant.waiting(), 3);

    claimant.park_installed(beta.clone(), 6);
    assert_eq!(claimant.installed_claim_settled(&beta), VecDeque::from([6]));
    assert_eq!(claimant.claim_settled(&xi), VecDeque::new());
    assert_eq!(claimant.claim_settled(&zeta), VecDeque::from([4]));
    assert!(!claimant.is_full());
    assert_eq!(claimant.waiting(), 0);
}

#[test]
fn a_read_catalog_names_a_keys_holder_until_the_key_is_claimed_or_its_holder_is_dropped() {
    let mut claimant = PartitionClaimant::new(4);
    let beta = tenant("beta");
    let zeta = tenant("zeta");
    assert!(!claimant.has_read_catalog());
    assert_eq!(claimant.unclaimed_holder(&beta), None);
    claimant.catalog_read(BTreeMap::from([
        (beta.fingerprint(), Unit::partition(1).into()),
        (zeta.fingerprint(), Unit::partition(2).into()),
    ]));
    assert!(claimant.has_read_catalog());
    assert_eq!(claimant.unclaimed_holder(&beta), Some(Unit::partition(1)));
    assert_eq!(claimant.unclaimed_holder(&zeta), Some(Unit::partition(2)));
    assert_eq!(claimant.unclaimed_holder(&tenant("xi")), None);

    claimant.admit(beta.clone(), 1);
    assert_eq!(
        claimant.unclaimed_holder(&beta),
        None,
        "a claim in flight settles with its holder itself"
    );
    claimant.claim_settled(&beta);
    assert_eq!(claimant.unclaimed_holder(&beta), None);

    claimant.drop_holder(&zeta);
    assert_eq!(claimant.unclaimed_holder(&zeta), None);
    // No unit keeps the key any more, so its next input begins it here.
    assert_eq!(claimant.admit(zeta, 2), ClaimAdmission::Begin(2));
}

#[test]
fn a_saved_removal_names_its_holder_for_settlement_without_offering_a_copy_to_claim() {
    let key = tenant("beta");
    let holder = Unit::partition(1);
    let mut catalog = ReadCatalog::default();
    catalog.insert_with_status(
        key.fingerprint(),
        CatalogedKey {
            key: key.clone(),
            holder,
        },
        PartitionCatalogStatus::AwaitingReplicaRemoval,
    );

    let mut claimant = PartitionClaimant::<u64>::new(4);
    assert!(claimant.catalog_read(catalog.holders()).is_empty());
    assert_eq!(claimant.unclaimed_holder(&key), Some(holder));
    assert!(!claimant.begin_claim(&key, holder));
    assert_eq!(claimant.admit(key, 1), ClaimAdmission::Begin(1));
}

#[test]
fn an_installed_keys_input_gives_its_place_to_other_keys_and_has_a_bound_of_its_own() {
    let mut claimant = PartitionClaimant::new(1);
    let beta = tenant("beta");
    let eta = tenant("eta");
    let zeta = tenant("zeta");
    claimant.catalog_read(BTreeMap::from([
        (beta.fingerprint(), Unit::partition(1).into()),
        (eta.fingerprint(), Unit::partition(1).into()),
        (zeta.fingerprint(), Unit::partition(1).into()),
    ]));
    claimant.admit(beta.clone(), 1);
    assert!(
        claimant.is_full(),
        "a key being claimed fills the only place"
    );
    claimant.claim_installed(&beta);
    assert!(!claimant.is_full(), "an installed key gives its place back");

    claimant.admit(zeta.clone(), 2);
    assert!(claimant.is_full(), "another key's claim takes the place");
    assert_eq!(claimant.installed_claim_settled(&beta), VecDeque::from([1]));
    assert!(
        claimant.is_full(),
        "settling an installed key frees no place of a key being claimed"
    );

    claimant.claim_installed(&zeta);
    assert!(!claimant.is_full());
    claimant.admit(eta.clone(), 3);
    claimant.claim_installed(&eta);
    assert!(
        claimant.is_full(),
        "more input of installed keys than the capacity stops the unit as well"
    );
    assert_eq!(claimant.installed_claim_settled(&zeta), VecDeque::from([2]));
    assert!(!claimant.is_full());
    assert_eq!(claimant.installed_claim_settled(&eta), VecDeque::from([3]));
    assert!(!claimant.is_full());
}

#[test]
fn input_that_comes_after_an_offered_key_was_installed_takes_no_claims_place() {
    let mut claimant = PartitionClaimant::new(1);
    let beta = tenant("beta");
    let zeta = tenant("zeta");
    claimant.catalog_read(BTreeMap::from([(
        zeta.fingerprint(),
        Unit::partition(1).into(),
    )]));
    claimant.claim_offered(beta.clone(), Unit::partition(1));
    claimant.claim_installed(&beta);
    assert!(!claimant.is_parked(&beta), "no input asked for the key yet");

    claimant.park_installed(beta.clone(), 1);
    assert!(claimant.is_parked(&beta));
    assert!(!claimant.is_full(), "the key's claim is over");
    claimant.admit(zeta.clone(), 2);
    assert!(claimant.is_full(), "another key's claim takes the place");
    assert_eq!(claimant.installed_claim_settled(&beta), VecDeque::from([1]));
    assert!(claimant.is_full(), "the other key is still being claimed");
}

#[test]
fn both_kinds_of_parked_input_together_never_exceed_twice_the_capacity() {
    let mut claimant = PartitionClaimant::new(2);
    let beta = tenant("beta");
    let eta = tenant("eta");
    let theta = tenant("theta");
    let zeta = tenant("zeta");
    claimant.catalog_read(BTreeMap::from([
        (beta.fingerprint(), Unit::partition(1).into()),
        (eta.fingerprint(), Unit::partition(1).into()),
        (theta.fingerprint(), Unit::partition(1).into()),
        (zeta.fingerprint(), Unit::partition(1).into()),
    ]));
    claimant.admit(beta.clone(), 1);
    claimant.claim_installed(&beta);
    claimant.admit(zeta.clone(), 2);
    claimant.claim_installed(&zeta);
    claimant.admit(eta.clone(), 3);
    assert!(!claimant.is_full(), "each kind is still within its bound");
    claimant.admit(theta.clone(), 4);
    assert!(claimant.is_full(), "four inputs are twice the capacity");
    claimant.claim_installed(&eta);
    assert!(
        claimant.is_full(),
        "a further installed claim adds no input and frees no place"
    );
    assert_eq!(claimant.installed_claim_settled(&beta), VecDeque::from([1]));
    assert!(!claimant.is_full());
    assert_eq!(
        claimant.drain_parked(),
        vec![
            (zeta, VecDeque::from([2])),
            (eta, VecDeque::from([3])),
            (theta, VecDeque::from([4])),
        ],
        "a teardown ends the input of installed keys with the rest"
    );
    assert!(!claimant.is_full());
}

#[test]
fn input_that_parks_after_the_unit_lost_an_installed_key_again_is_released_with_the_rest() {
    let mut claimant = PartitionClaimant::new(1);
    let beta = tenant("beta");
    claimant.catalog_read(BTreeMap::from([(
        beta.fingerprint(),
        Unit::partition(1).into(),
    )]));
    claimant.admit(beta.clone(), 1);
    claimant.claim_installed(&beta);
    // The partition ended the key's branch here before its claim settled, so its next input is
    // admitted as that of a key the unit does not hold.
    claimant.admit(beta.clone(), 2);
    assert!(claimant.is_full());
    assert_eq!(
        claimant.installed_claim_settled(&beta),
        VecDeque::from([1, 2])
    );
    assert!(!claimant.is_full());
}

#[test]
fn a_cataloged_key_claimed_before_its_input_parks_that_input_until_the_claim_settles() {
    let mut claimant = PartitionClaimant::new(4);
    assert!(claimant.start_catalog_read());
    assert!(
        !claimant.start_catalog_read(),
        "one catalog read runs at a time"
    );
    let beta = tenant("beta");
    claimant.catalog_read(BTreeMap::from([(
        beta.fingerprint(),
        Unit::partition(1).into(),
    )]));
    assert!(claimant.begin_claim(&beta, Unit::partition(1)));
    assert!(
        !claimant.begin_claim(&beta, Unit::partition(1)),
        "a key is claimed once at a time"
    );
    assert_eq!(
        claimant.admit(beta.clone(), 1),
        ClaimAdmission::Parked {
            start: ClaimStart::Nothing
        },
        "input of a key being claimed waits for the claim it did not start"
    );
    assert_eq!(claimant.claim_settled(&beta), VecDeque::from([1]));
    assert!(
        !claimant.begin_claim(&beta, Unit::partition(1)),
        "a settled key is not claimed again"
    );
    assert!(
        !claimant.begin_claim(&tenant("eta"), Unit::partition(1)),
        "a key the catalog does not name is not claimed"
    );
}

/// A step whose holder's owner left the cluster waits for the domain's next installed
/// revision, which names the unit's next owner, with no timer, and is taken again once it
/// arrives. A step this node could not send at all, having no interconnect, fails at once:
/// nothing announces an interconnect, which a node attaches as it joins.
#[nervix_primitives::test]
async fn a_step_whose_owner_left_is_taken_again_with_the_next_revision() {
    use futures_util::FutureExt as _;
    use nervix_models::{DomainName, ModelKind, ModelName};
    use nervix_primitives::sync::atomic::{AtomicU64, Ordering};

    let runtime = Runtime::default();
    let domain = DomainName::parse("claims").assured("the test domain name is valid");
    crate::runtime::install_unpaced_test_domain(&runtime, &domain);
    let entity = NodeRef::new(
        ModelKind::Deduplicator,
        ModelName::parse("distinct").assured("the test entity name is valid"),
    );
    let attempts = AtomicU64::new(0);
    let ended = CancellationToken::new();
    let mut step = Box::pin(runtime.until_partition_step(&domain, &entity, &ended, || {
        let attempt = attempts.fetch_add(1, Ordering::SeqCst);
        let entity = entity.clone();
        async move {
            if attempt == 0 {
                Err(Report::new(PartitionClaimError::Request {
                    entity,
                    unit: Unit::partition(1),
                })
                .attach_printable(nervix_interconnect::RetryEnd::MemberLeft))
            } else {
                Ok(attempt)
            }
        }
    }));
    assert!(
        step.as_mut().now_or_never().is_none(),
        "the failed step waits for what can end its failure"
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    runtime.announce_installed_revision(&domain);
    let taken = step.await;
    assert!(
        matches!(taken, Some(Ok(1))),
        "the next installed revision takes the step again, found {taken:?}"
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);

    let unsent = runtime
        .until_partition_step(&domain, &entity, &ended, || {
            let entity = entity.clone();
            async move {
                Err::<(), _>(Report::new(PartitionClaimError::Request {
                    entity,
                    unit: Unit::partition(1),
                }))
            }
        })
        .now_or_never();
    assert!(
        matches!(unsent, Some(Some(Err(_)))),
        "a step this node cannot send fails at once, found {unsent:?}"
    );
}

/// Membership can drop a holder's owner for a moment and list it again while it stays the
/// owner, and then no revision follows. A request to that owner and the fetch of a checkpoint
/// it released are both taken again once it is back.
#[nervix_primitives::test]
async fn a_step_whose_owner_is_back_is_taken_again_without_a_revision() {
    use futures_util::FutureExt as _;
    use nervix_models::ModelKind;
    use nervix_primitives::sync::atomic::{AtomicU64, Ordering};

    let runtime = Runtime::default();
    let local = named::<ClusterNodeName>("node-1");
    let owner = named::<ClusterNodeName>("node-2");
    attach_loopback_cluster(&runtime, &local).await;
    let transport = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("joining the loopback cluster attached the dispatcher")
        .interconnect
        .clone();
    let domain = domain("claims");
    crate::runtime::install_unpaced_test_domain(&runtime, &domain);
    let entity = NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("distinct"));
    let holder = Unit::partition(1);
    let mut revision = test_execution_revision(&domain, Vec::new());
    place_test_units(&mut revision, &entity, [holder], &owner);
    install_test_domain_revision(&runtime, &domain, revision, Default::default());

    let unanswered = PartitionClaimError::Request {
        entity: entity.clone(),
        unit: holder,
    };
    let unfetched = PartitionClaimError::Fetch {
        unit: holder,
        branch: BranchScope::from(&Some(tenant("alpha"))),
    };
    for failure in [unanswered, unfetched] {
        let step_name = failure.to_string();
        transport.replace_live_nodes(&BTreeSet::from([local.clone()]));
        let mut failure = Some(failure);
        let attempts = AtomicU64::new(0);
        let ended = CancellationToken::new();
        let mut step =
            std::pin::pin!(runtime.until_partition_step(&domain, &entity, &ended, || {
                attempts.fetch_add(1, Ordering::SeqCst);
                std::future::ready(match failure.take() {
                    Some(failure) => Err(Report::new(failure)
                        .attach_printable(nervix_interconnect::RetryEnd::MemberLeft)),
                    None => Ok(()),
                })
            }));
        assert!(
            step.as_mut().now_or_never().is_none(),
            "the step waits while the owner is away: {step_name}"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 1);

        transport.replace_live_nodes(&BTreeSet::from([local.clone(), owner.clone()]));
        let taken = step.as_mut().now_or_never();
        assert!(
            matches!(taken, Some(Some(Ok(())))),
            "the owner's return takes the step again, found {taken:?}: {step_name}"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }
    transport
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
}

/// A planned move takes the holding unit a step waits for to another node. From then on that
/// node says when the unit can answer, and what the former owner publishes says nothing.
#[nervix_primitives::test]
async fn a_step_whose_holder_moved_waits_for_what_the_holders_next_owner_publishes() {
    use futures_util::FutureExt as _;
    use nervix_interconnect::RemoteOperationSubject;
    use nervix_primitives::sync::atomic::{AtomicU64, Ordering};

    use crate::runtime::{
        DomainRoutingSnapshot,
        partition_holdings::HoldingsTracker,
        test_fixtures::{install_test_domain_revision, place_test_units, test_execution_revision},
    };

    const HOLDER: Unit = Unit::partition(1);
    let nodes = OwnerAndFollower::start().await;
    let runtime = &nodes.owner.runtime;
    let domain = domain("default");
    let entity = NodeRef::new(ModelKind::Relay, named::<ModelName>("profiles"));
    let place_holder_on = |node: &str| {
        let mut revision = test_execution_revision(&domain, Vec::new());
        place_test_units(&mut revision, &entity, [HOLDER], &named(node));
        install_test_domain_revision(runtime, &domain, revision, DomainRoutingSnapshot::default());
    };

    let attempts = AtomicU64::new(0);
    let ended = CancellationToken::new();
    place_holder_on("node-2");
    let mut step = std::pin::pin!(runtime.until_partition_step(&domain, &entity, &ended, || {
        attempts.fetch_add(1, Ordering::SeqCst);
        std::future::ready(Err::<(), _>(Report::new(PartitionClaimError::Refused {
            entity: entity.clone(),
            unit: HOLDER,
            failure: RemoteOperationFailure::not_ready(RemoteOperationSubject::entity(
                &domain,
                ModelKind::Relay,
                entity.identifier.clone(),
            )),
        })))
    }));
    assert!(
        step.as_mut().now_or_never().is_none(),
        "the refused step waits for the holder's owner"
    );

    place_holder_on("node-1");
    assert!(
        step.as_mut().now_or_never().is_none(),
        "the holder's next owner refuses the step as well"
    );
    let refused = attempts.load(Ordering::SeqCst);

    let _holdings = HoldingsTracker::begin(
        runtime,
        DomainNodeUnitRef::new(entity.clone().in_domain(&domain), HOLDER),
        &UnitPartitionTransition {
            parametrizer: named("by_tenant"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: RelayPartitioning::Whole,
            previous: RelayPartitioning::Whole,
            holding: BTreeSet::new(),
            unit: HOLDER,
        },
        [],
    );
    assert!(step.as_mut().now_or_never().is_none());
    assert!(
        attempts.load(Ordering::SeqCst) > refused,
        "what the holder's next owner publishes takes the step again"
    );
}

#[test]
fn a_failed_catalog_read_can_start_again_without_waiting_input() {
    let mut claimant = PartitionClaimant::<u64>::new(4);
    assert!(claimant.start_catalog_read());
    assert!(claimant.catalog_failed());
    assert!(claimant.start_catalog_read());
}

#[test]
fn a_unit_belongs_to_the_counts_that_schedule_it() {
    let partitions = |count: u16| {
        nervix_models::ResolvedParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(count).assured("the test counts are positive"),
        )
    };
    let changing = |previous, current, unit| UnitPartitionTransition {
        parametrizer: ParametrizerName::parse("by_tenant")
            .assured("the test parametrizer name is valid"),
        epoch: PartitionEpochNumber::FIRST.next(),
        current: RelayPartitioning::of_partitions(partitions(current)),
        previous: RelayPartitioning::of_partitions(partitions(previous)),
        holding: BTreeSet::new(),
        unit: Unit::partition(unit),
    };
    assert!(changing(8, 4, 3).is_current_unit());
    assert!(changing(8, 4, 3).is_previous_unit());
    assert!(!changing(8, 4, 5).is_current_unit());
    assert!(changing(8, 4, 5).is_previous_unit());
    assert!(changing(4, 8, 5).is_current_unit());
    assert!(!changing(4, 8, 5).is_previous_unit());
}

#[test]
fn a_unit_misplaces_exactly_the_keys_the_current_count_places_elsewhere() {
    let partitions = |count: u16| {
        nervix_models::ResolvedParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(count).assured("the test counts are positive"),
        )
    };
    let transition = UnitPartitionTransition {
        parametrizer: ParametrizerName::parse("by_tenant")
            .assured("the test parametrizer name is valid"),
        epoch: PartitionEpochNumber::FIRST.next(),
        current: RelayPartitioning::of_partitions(partitions(8)),
        previous: RelayPartitioning::of_partitions(partitions(4)),
        holding: BTreeSet::new(),
        unit: Unit::partition(1),
    };
    let beta = Some(tenant("beta"));
    let gamma = Some(tenant("gamma"));
    // Under eight partitions beta lands in partition 5 and gamma in partition 1.
    assert!(transition.misplaces(&beta));
    assert_eq!(
        transition.target_of(&beta),
        Some(KeyPartitionTarget::Known(Unit::partition(5)))
    );
    assert!(!transition.misplaces(&gamma));
    assert!(!transition.misplaces(&None));
    assert_eq!(
        transition.catalog_peers(),
        vec![Unit::partition(0), Unit::partition(2), Unit::partition(3)]
    );
}

#[test]
fn a_lingering_holding_unit_joins_the_transitions_units_and_peers() {
    let inherited = |count: u16| {
        nervix_models::ResolvedParametrizerPartitions::Inherited(
            std::num::NonZeroU16::new(count).assured("the test counts are positive"),
        )
    };
    let transition = |unit| UnitPartitionTransition {
        parametrizer: ParametrizerName::parse("by_tenant")
            .assured("the test parametrizer name is valid"),
        epoch: PartitionEpochNumber::FIRST.next().next(),
        current: RelayPartitioning::of_partitions(inherited(8)),
        previous: RelayPartitioning::of_partitions(inherited(4)),
        holding: BTreeSet::from([Unit::SINGLE]),
        unit,
    };
    let single = transition(Unit::SINGLE);
    assert!(!single.is_current_unit());
    assert!(single.is_previous_unit());
    assert!(single.misplaces(&Some(tenant("quiet"))));
    assert!(single.units().contains(&Unit::SINGLE));
    assert_eq!(single.units().len(), 9);
    assert_eq!(
        single.catalog_peers(),
        vec![
            Unit::partition(0),
            Unit::partition(1),
            Unit::partition(2),
            Unit::partition(3),
        ]
    );

    let claimant = transition(Unit::partition(6));
    assert!(claimant.is_current_unit());
    assert!(!claimant.is_previous_unit());
    assert!(claimant.units().contains(&Unit::SINGLE));
    assert!(claimant.catalog_peers().contains(&Unit::SINGLE));
}

/// Across two topic growths, a third partition's lookup can find a newer copy in one unit and an
/// older copy in the first partition whose branch belongs to the second partition. The lookup must
/// not tell the first partition to forget that copy while another partition goes on with a branch
/// from before the change.
#[nervix_primitives::test]
async fn a_third_partitions_lookup_does_not_forget_a_lower_epoch_copy_belonging_to_another_partition()
 {
    use nervix_interconnect::PartitionKeyLocation;
    use nervix_models::{
        InheritedPartitionOrigin, ParametrizerPartitionEpoch, ResolvedParametrizerPartitions,
    };

    let nodes = OwnerAndFollower::start().await;
    let owner_id = nodes.owner.transport.node_id().clone();
    let follower_id = nodes.follower.transport.node_id().clone();
    let domain_name = domain("default");
    let entity = NodeRef::new(
        ModelKind::Deduplicator,
        named::<ModelName>("distinct_events"),
    );
    let inherited = |count: u16| {
        ResolvedParametrizerPartitions::Inherited(
            std::num::NonZeroU16::new(count).assured("the test uses positive partition counts"),
        )
    };
    let epoch_1 = PartitionEpochNumber::FIRST;
    let epoch_2 = epoch_1.next();
    let epoch_3 = epoch_2.next();
    let first_growth = ParametrizerPartitionEpoch::changed(None, inherited(4), inherited(8));
    let grown =
        ParametrizerPartitionEpoch::changed(Some(&first_growth), inherited(8), inherited(16));
    let mut revision =
        crate::runtime::test_fixtures::test_repartitioning_revision(&domain_name, &grown, []);
    let units: Vec<Unit> = (0..16).map(Unit::partition).collect();
    place_test_units(&mut revision, &entity, units.iter().copied(), &follower_id);
    crate::runtime::test_fixtures::install_test_domain_revision(
        &nodes.owner.runtime,
        &domain_name,
        revision,
        crate::runtime::DomainRoutingSnapshot::default(),
    );

    let parametrizer = ParametrizerName::parse("by_tenant").assured("valid test name");
    let second = Unit::partition(5);
    let third = Unit::partition(13);
    let holder_old = Unit::partition(1);
    let holder_newer = Unit::partition(4);
    let key = crate::runtime::test_fixtures::inherited_tenant_key("acme", 13, epoch_3);
    let key_second = crate::runtime::test_fixtures::inherited_tenant_key("acme", 5, epoch_3);
    let begun_anew = nervix_branches::EpochLifetimes::of(epoch_3).first();

    for unit in units {
        let table = nodes.owner.runtime.install_test_branch_partition_of_epoch(
            &domain_name,
            &parametrizer,
            unit,
            epoch_3,
            owner_id.clone(),
        );
        if unit == second {
            table.replace(1, [(key_second.clone(), 4)]);
        } else if unit == third {
            table.replace(1, [(key.clone(), begun_anew)]);
        } else {
            table.replace(1, []);
        }
    }

    let (forgotten_tx, mut forgotten_rx) = mpsc::channel(4);
    nodes
        .follower
        .transport
        .register_handler::<StateClaimRequest, _, _>(move |_context, request| async move {
            let answer = match request.0 {
                PartitionTransitionRequest::Locate { subject, .. }
                    if subject.holder == holder_old =>
                {
                    PartitionTransitionAnswer::Located(Some(PartitionKeyLocation {
                        origin: Some(InheritedPartitionOrigin {
                            partition: nervix_models::ExternalPartition::new(1),
                            epoch: epoch_1,
                            unit: holder_old,
                        }),
                        standing: nervix_models::InheritedCopyStanding::Retained,
                    }))
                }
                PartitionTransitionRequest::Locate { subject, .. }
                    if subject.holder == holder_newer =>
                {
                    PartitionTransitionAnswer::Located(Some(PartitionKeyLocation {
                        origin: Some(InheritedPartitionOrigin {
                            partition: nervix_models::ExternalPartition::new(4),
                            epoch: epoch_2,
                            unit: holder_newer,
                        }),
                        standing: nervix_models::InheritedCopyStanding::Retained,
                    }))
                }
                PartitionTransitionRequest::Locate { .. } => {
                    PartitionTransitionAnswer::Located(None)
                }
                _ => PartitionTransitionAnswer::Forgotten,
            };
            PartitionTransitionResponse { result: Ok(answer) }
        })
        .assured("the fixture registers no StateClaimRequest handler");
    nodes
        .follower
        .transport
        .register_handler::<ProcessorClaimRequest, _, _>(move |_context, request| {
            let forgotten_tx = forgotten_tx.clone();
            async move {
                if let PartitionTransitionRequest::Forget { subject, .. } = request.0 {
                    forgotten_tx
                        .send(subject.holder)
                        .await
                        .assured("the test reads every forget");
                }
                PartitionTransitionResponse {
                    result: Ok(PartitionTransitionAnswer::Forgotten),
                }
            }
        })
        .assured("the fixture registers no ProcessorClaimRequest handler");

    let transition = UnitPartitionTransition {
        parametrizer,
        epoch: epoch_3,
        current: RelayPartitioning::of_partitions(inherited(16)),
        previous: RelayPartitioning::of_partitions(inherited(8)),
        holding: BTreeSet::new(),
        unit: third,
    };
    let winner = nodes
        .owner
        .runtime
        .locate_partition_key(&domain_name, &entity, &transition, &key)
        .await
        .expect("lookup succeeds");
    assert_eq!(winner, Some(LocatedKey::only_in(holder_newer)));
    assert!(
        forgotten_rx.try_recv().is_err(),
        "lookup must not tell the first partition to forget a copy while another partition goes \
         on with a former branch"
    );
}
