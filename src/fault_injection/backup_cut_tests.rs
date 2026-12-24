//! Backup cut gate qualification.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The holds a backup cut gate applies to every cut or owner's copy that reaches it,
//!   and cleanup's release of existing waiters and gates nothing reached yet.
//! - **Depends on.** The gate's fault controls and the runtime's paused clock.
//! - **Must not know.** Backup coordination, leases or archive contents.

use std::{collections::BTreeMap, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClusterNodeName, DomainConfig, DomainName, DomainPace, DomainStartPoint, DomainState,
    DomainStatus,
};
use nervix_primitives::{task::JoinHandle, time::Instant};
use strum::IntoEnumIterator as _;

use super::{BackupCopyBoundary, BackupCutBoundary, FaultInjection};

fn domain() -> DomainName {
    DomainName::parse("held").assured("the test domain name is valid")
}

/// The committed domains of a runtime revision in which `name` has `status`.
fn revision_domains(name: DomainName, status: DomainStatus) -> BTreeMap<DomainName, DomainState> {
    let state = DomainState {
        labels: nervix_models::EntityLabels::default(),
        id: name.clone(),
        config: DomainConfig {
            pace: DomainPace::Unpaced,
        },
        status,
        start_version: 0,
        last_start: DomainStartPoint::Resume,
        clock: None,
        stop: None,
    };
    BTreeMap::from([(name, state)])
}

/// A node's wait for every live node to ready a revision with `domains`, on a task of its own.
fn arriving_application(
    faults: &FaultInjection,
    domains: BTreeMap<DomainName, DomainState>,
) -> JoinHandle<()> {
    let faults = faults.clone();
    nervix_primitives::task::spawn(async move {
        faults.pause_backup_cut_application_if_armed(&domains).await;
    })
}

/// A backup cut of `domain` reaching `boundary`, on a task of its own.
fn arriving_cut(faults: &FaultInjection, boundary: BackupCutBoundary) -> JoinHandle<()> {
    let faults = faults.clone();
    nervix_primitives::task::spawn(async move {
        faults.pause_backup_cut_if_armed(&domain(), boundary).await;
    })
}

fn owner(raw: &str) -> ClusterNodeName {
    ClusterNodeName::parse(raw).assured("the test owner's name is valid")
}

/// The copy `owner` makes for a cut of the domain reaching `boundary`, on a task of its own.
fn arriving_copy(
    faults: &FaultInjection,
    owner: &ClusterNodeName,
    boundary: BackupCopyBoundary,
) -> JoinHandle<()> {
    let faults = faults.clone();
    let owner = owner.clone();
    nervix_primitives::task::spawn(async move {
        faults
            .pause_backup_copy_if_armed(&domain(), &owner, boundary)
            .await;
    })
}

#[nervix_primitives::test(start_paused = true)]
async fn a_later_cut_of_the_domain_waits_at_an_armed_gate_too() {
    let faults = FaultInjection::default();
    faults.pause_backup_cut_on(domain(), BackupCutBoundary::Capture);
    let first = arriving_cut(&faults, BackupCutBoundary::Capture);
    faults
        .wait_for_backup_cut_pause(&domain(), BackupCutBoundary::Capture)
        .await;

    // A backup that runs again under its execution reference cuts the domain again.
    let later = arriving_cut(&faults, BackupCutBoundary::Capture);
    nervix_primitives::task::yield_now().await;
    assert!(
        !later.is_finished(),
        "a later cut of the domain passed the armed gate while the first one waits"
    );

    faults.release_backup_cut_pause(&domain(), BackupCutBoundary::Capture);
    first.await.assured("the first cut continues once released");
    later.await.assured("the later cut continues once released");
    arriving_cut(&faults, BackupCutBoundary::Capture)
        .await
        .assured("a cut passes a released gate");
}

#[nervix_primitives::test(start_paused = true)]
async fn a_timed_hold_holds_every_cut_from_its_own_arrival() {
    let faults = FaultInjection::default();
    let hold = Duration::from_secs(12);
    faults.pause_backup_cut_on(domain(), BackupCutBoundary::Capture);
    faults.hold_backup_cuts_for(&domain(), BackupCutBoundary::Capture, hold);

    let first = arriving_cut(&faults, BackupCutBoundary::Capture);
    let first_arrival = faults
        .wait_for_backup_cut_pause(&domain(), BackupCutBoundary::Capture)
        .await;
    first
        .await
        .assured("the first cut continues after its hold");
    assert_eq!(first_arrival.elapsed(), hold);

    let later_arrival = Instant::now();
    arriving_cut(&faults, BackupCutBoundary::Capture)
        .await
        .assured("a later cut continues after its own hold");
    assert_eq!(later_arrival.elapsed(), hold);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_hold_timed_while_a_cut_waits_counts_from_that_cut_s_arrival() {
    let faults = FaultInjection::default();
    faults.pause_backup_cut_on(domain(), BackupCutBoundary::Lease);
    let waiting = arriving_cut(&faults, BackupCutBoundary::Lease);
    let arrival = faults
        .wait_for_backup_cut_pause(&domain(), BackupCutBoundary::Lease)
        .await;
    nervix_primitives::time::advance(Duration::from_secs(5)).await;

    faults.hold_backup_cuts_for(&domain(), BackupCutBoundary::Lease, Duration::from_secs(12));
    waiting
        .await
        .assured("the waiting cut continues at the end of its hold");
    assert_eq!(arrival.elapsed(), Duration::from_secs(12));
}

#[nervix_primitives::test(start_paused = true)]
async fn a_cut_that_waited_longer_than_a_new_hold_continues_at_once() {
    let faults = FaultInjection::default();
    faults.pause_backup_cut_on(domain(), BackupCutBoundary::Lease);
    let waiting = arriving_cut(&faults, BackupCutBoundary::Lease);
    let arrival = faults
        .wait_for_backup_cut_pause(&domain(), BackupCutBoundary::Lease)
        .await;
    nervix_primitives::time::advance(Duration::from_secs(20)).await;

    faults.hold_backup_cuts_for(&domain(), BackupCutBoundary::Lease, Duration::from_secs(12));
    waiting
        .await
        .assured("a cut that already waited its hold continues at once");
    assert_eq!(arrival.elapsed(), Duration::from_secs(20));
}

#[nervix_primitives::test(start_paused = true)]
async fn a_boundary_no_scenario_armed_holds_no_cut() {
    let faults = FaultInjection::default();
    faults.pause_backup_cut_on(domain(), BackupCutBoundary::Lease);
    let started = Instant::now();
    arriving_cut(&faults, BackupCutBoundary::Capture)
        .await
        .assured("a cut passes a boundary no scenario armed");
    assert_eq!(started.elapsed(), Duration::ZERO);
}

#[nervix_primitives::test(start_paused = true)]
async fn cleanup_releases_waiting_cuts_at_every_boundary_before_clearing_the_registry() {
    let faults = FaultInjection::default();
    for boundary in BackupCutBoundary::iter() {
        faults.pause_backup_cut_on(domain(), boundary);
    }
    let mut waiting = Vec::new();
    for boundary in BackupCutBoundary::iter() {
        waiting.push(arriving_cut(&faults, boundary));
    }
    for boundary in BackupCutBoundary::iter() {
        faults.wait_for_backup_cut_pause(&domain(), boundary).await;
    }
    // Cleanup releases a timed hold too, rather than waiting for its duration.
    faults.hold_backup_cuts_for(
        &domain(),
        BackupCutBoundary::Capture,
        Duration::from_secs(300),
    );
    faults.hold_backup_copy(domain(), owner("node-1"));
    let copy = arriving_copy(&faults, &owner("node-1"), BackupCopyBoundary::Start);
    faults
        .wait_for_held_backup_copy(&domain(), &owner("node-1"))
        .await;
    let gates = BackupCutBoundary::iter()
        .count()
        .checked_add(1)
        .assured("a cut has a handful of boundaries");
    let cleanup_started = Instant::now();
    assert_eq!(faults.release_all_backup_cut_pauses(), gates);
    assert!(faults.inner.backup_cut_gates.is_empty());

    nervix_primitives::time::timeout(Duration::from_secs(1), async {
        for cut in waiting {
            cut.await
                .assured("cleanup releases the cut waiting at each boundary");
        }
        copy.await.assured("cleanup releases the held copy too");
        for boundary in BackupCutBoundary::iter() {
            arriving_cut(&faults, boundary)
                .await
                .assured("later cuts pass after cleanup");
        }
    })
    .await
    .assured("releasing the borrowed gates wakes their cuts without waiting for a hold");
    assert_eq!(cleanup_started.elapsed(), Duration::ZERO);
    assert_eq!(faults.release_all_backup_cut_pauses(), 0);
}

#[nervix_primitives::test(start_paused = true)]
async fn cleanup_clears_unreached_gates_of_every_domain_and_is_idempotent() {
    let faults = FaultInjection::default();
    let other = DomainName::parse("another").assured("the other test domain name is valid");
    let mut armed = 0_usize;
    for name in [&domain(), &other] {
        for boundary in BackupCutBoundary::iter() {
            faults.pause_backup_cut_on(name.clone(), boundary);
            armed = armed
                .checked_add(1)
                .assured("two domains arm one gate per boundary");
        }
    }
    assert_eq!(faults.release_all_backup_cut_pauses(), armed);
    assert_eq!(faults.release_all_backup_cut_pauses(), 0);
    assert!(faults.inner.backup_cut_gates.is_empty());
    nervix_primitives::time::timeout(Duration::from_secs(1), async {
        for name in [&domain(), &other] {
            for boundary in BackupCutBoundary::iter() {
                faults.pause_backup_cut_if_armed(name, boundary).await;
            }
        }
    })
    .await
    .assured("a cut arriving at any cleaned-up gate passes immediately");
}

#[nervix_primitives::test(start_paused = true)]
async fn every_wait_for_a_revision_that_pauses_the_domain_is_held_from_its_own_arrival() {
    let faults = FaultInjection::default();
    let hold = Duration::from_secs(45);
    faults.pause_backup_cut_on(domain(), BackupCutBoundary::PauseApplication);
    faults.hold_backup_cuts_for(&domain(), BackupCutBoundary::PauseApplication, hold);

    // The cut's own wait and another node's reconciliation both wait for the paused revision.
    let cut = arriving_application(&faults, revision_domains(domain(), DomainStatus::Paused));
    let first_arrival = faults
        .wait_for_backup_cut_pause(&domain(), BackupCutBoundary::PauseApplication)
        .await;
    nervix_primitives::time::advance(Duration::from_secs(5)).await;
    let reconciliation_arrival = Instant::now();
    let reconciliation =
        arriving_application(&faults, revision_domains(domain(), DomainStatus::Paused));
    cut.await.assured("the cut's wait continues after its hold");
    assert_eq!(first_arrival.elapsed(), hold);
    reconciliation
        .await
        .assured("the reconciliation's wait continues after its own hold");
    assert_eq!(reconciliation_arrival.elapsed(), hold);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_revision_in_which_the_domain_runs_passes_its_armed_pause_application_gate() {
    let faults = FaultInjection::default();
    faults.pause_backup_cut_on(domain(), BackupCutBoundary::PauseApplication);
    let started = Instant::now();

    // The resume, and a revision that pauses only another domain, are never held.
    arriving_application(&faults, revision_domains(domain(), DomainStatus::Running))
        .await
        .assured("the revision that resumes the domain passes");
    let other = DomainName::parse("another").assured("the other test domain name is valid");
    arriving_application(&faults, revision_domains(other, DomainStatus::Paused))
        .await
        .assured("a revision that pauses another domain passes");
    assert_eq!(started.elapsed(), Duration::ZERO);

    let paused = arriving_application(&faults, revision_domains(domain(), DomainStatus::Paused));
    faults
        .wait_for_backup_cut_pause(&domain(), BackupCutBoundary::PauseApplication)
        .await;
    assert!(
        !paused.is_finished(),
        "a revision that pauses the domain passed its armed gate"
    );
    faults.release_backup_cut_pause(&domain(), BackupCutBoundary::PauseApplication);
    paused
        .await
        .assured("the held wait continues once the gate is released");
}

#[nervix_primitives::test(start_paused = true)]
async fn a_wait_that_ends_while_held_leaves_the_gate_holding_later_waits() {
    let faults = FaultInjection::default();
    faults.pause_backup_cut_on(domain(), BackupCutBoundary::PauseApplication);
    let domains = revision_domains(domain(), DomainStatus::Paused);

    // A deadline or a newer revision ends the wait that holds it by dropping it.
    let ended = nervix_primitives::time::timeout(
        Duration::from_secs(20),
        faults.pause_backup_cut_application_if_armed(&domains),
    )
    .await;
    assert!(ended.is_err(), "the held wait ends only when it is dropped");

    let later = arriving_application(&faults, domains);
    nervix_primitives::task::yield_now().await;
    assert!(
        !later.is_finished(),
        "a later wait passed the gate an ended wait had reached"
    );
    faults.release_backup_cut_pause(&domain(), BackupCutBoundary::PauseApplication);
    later
        .await
        .assured("the later wait continues once the gate is released");
}

#[nervix_primitives::test(start_paused = true)]
async fn a_held_owner_begins_no_copy_while_another_owner_copies() {
    let faults = FaultInjection::default();
    let held = owner("node-1");
    faults.hold_backup_copy(domain(), held.clone());
    let first = arriving_copy(&faults, &held, BackupCopyBoundary::Start);
    faults.wait_for_held_backup_copy(&domain(), &held).await;

    let started = Instant::now();
    let other = owner("node-2");
    arriving_copy(&faults, &other, BackupCopyBoundary::Start)
        .await
        .assured("another owner begins its copy");
    arriving_copy(&faults, &other, BackupCopyBoundary::End)
        .await
        .assured("another owner ends its copy");
    assert_eq!(started.elapsed(), Duration::ZERO);

    // A backup that runs again under its execution reference asks the owner for another copy.
    let later = arriving_copy(&faults, &held, BackupCopyBoundary::Start);
    nervix_primitives::task::yield_now().await;
    assert!(
        !first.is_finished() && !later.is_finished(),
        "a copy of the held owner began while the owner was held"
    );

    faults.release_backup_copy(&domain(), &held);
    first.await.assured("the held copy begins once released");
    later
        .await
        .assured("the later held copy begins once released");
    arriving_copy(&faults, &held, BackupCopyBoundary::Start)
        .await
        .assured("a copy begins at once after the release");
}

#[nervix_primitives::test(start_paused = true)]
async fn a_watched_owner_is_seen_at_the_end_of_its_copy_and_never_held() {
    let faults = FaultInjection::default();
    let watched = owner("node-2");
    faults.watch_backup_copy(domain(), watched.clone());
    let seen = {
        let faults = faults.clone();
        let watched = watched.clone();
        nervix_primitives::task::spawn(async move {
            faults.wait_for_backup_copy(&domain(), &watched).await;
        })
    };

    let started = Instant::now();
    arriving_copy(&faults, &watched, BackupCopyBoundary::Start)
        .await
        .assured("a watched owner begins its copy");
    arriving_copy(&faults, &owner("node-1"), BackupCopyBoundary::End)
        .await
        .assured("another owner ends its copy");
    nervix_primitives::task::yield_now().await;
    assert!(
        !seen.is_finished(),
        "the watch took another owner's copy, or a copy that only began, for the watched one"
    );

    arriving_copy(&faults, &watched, BackupCopyBoundary::End)
        .await
        .assured("a watched owner ends its copy");
    seen.await
        .assured("the watch sees the end of the watched owner's copy");
    assert_eq!(started.elapsed(), Duration::ZERO);
}
