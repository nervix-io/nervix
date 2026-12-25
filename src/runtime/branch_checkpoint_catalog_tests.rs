//! Layer: test harness.
//! Owns: the owner's catalog of an entity's branch checkpoints: registration, revisions, removals,
//! cursors and pages.
//! May depend on: the catalog and typed branch keys.
//! Must not know: replicas, the interconnect, or how a checkpoint is stored.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::SchemaFingerprint;

use super::*;
use crate::runtime::test_fixtures::string_branch_key;

const EPOCH: u64 = 11;

fn page_of(entries: usize) -> NonZeroUsize {
    NonZeroUsize::new(entries).expect("a test page lists at least one change")
}

fn state() -> RuntimeState {
    RuntimeState::Deduplicator {
        schema: SchemaFingerprint::from_digest([7; 32]),
    }
}

fn tenant(name: &str) -> Option<BranchKey> {
    string_branch_key("tenant", name)
}

fn cataloged(branch: &Option<BranchKey>, lsm: u64) -> CatalogedCheckpoint {
    CatalogedCheckpoint {
        branch: branch.clone(),
        state: state(),
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm,
        awaited: false,
    }
}

/// `cataloged` while its owner waits for its replicas to confirm it.
fn awaited(cataloged: CatalogedCheckpoint) -> CatalogedCheckpoint {
    CatalogedCheckpoint {
        awaited: true,
        ..cataloged
    }
}

fn cursor(sequence: u64) -> BranchCheckpointCursor {
    BranchCheckpointCursor {
        epoch: EPOCH,
        sequence,
    }
}

/// The page a listing carries, and whether the listing restarted.
fn page(listing: CheckpointListing) -> (bool, CheckpointPage) {
    match listing {
        CheckpointListing::Restarted(page) => (true, page),
        CheckpointListing::Continued(page) => (false, page),
    }
}

#[test]
fn changing_owner_history_reannounces_idle_branches_at_their_existing_numbers() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let _acme = catalog.register_in_line(
        tenant("acme"),
        state(),
        nervix_models::CheckpointLineage::new(10),
        50,
    );
    let _beta = catalog.register_in_line(
        tenant("beta"),
        state(),
        nervix_models::CheckpointLineage::new(10),
        2,
    );
    let before = catalog.cursor();
    catalog.advance_lineage(nervix_models::CheckpointLineage::new(11));
    let (_, page) = page(catalog.changes_after(Some(before), page_of(16)));
    assert_eq!(page.revised.len(), 2);
    assert!(
        page.revised
            .iter()
            .all(|entry| entry.lineage == nervix_models::CheckpointLineage::new(11))
    );
    assert!(page.revised.iter().any(|entry| entry.lsm == 50));
    assert!(page.revised.iter().any(|entry| entry.lsm == 2));
}

#[test]
fn a_replica_without_a_cursor_learns_every_checkpoint_in_the_order_it_changed() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let acme = tenant("acme");
    let beta = tenant("beta");
    let acme_entry = catalog.register(acme.clone(), state(), 4);
    let _beta_entry = catalog.register(beta.clone(), state(), 2);
    acme_entry.record(5);

    let (restarted, listed) = page(catalog.changes_after(None, page_of(16)));

    assert!(restarted);
    assert_eq!(
        listed,
        CheckpointPage {
            cursor: cursor(3),
            removed: Vec::new(),
            revised: vec![cataloged(&beta, 2), cataloged(&acme, 5)],
            more: false,
        }
    );
}

#[test]
fn a_current_cursor_lists_nothing() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let _entry = catalog.register(tenant("acme"), state(), 1);
    let (_, first) = page(catalog.changes_after(None, page_of(16)));

    let (restarted, listed) = page(catalog.changes_after(Some(first.cursor), page_of(16)));

    assert!(!restarted);
    assert_eq!(
        listed,
        CheckpointPage {
            cursor: first.cursor,
            removed: Vec::new(),
            revised: Vec::new(),
            more: false,
        }
    );
}

#[test]
fn a_cursor_lists_only_the_branches_that_changed_after_it() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let acme = tenant("acme");
    let beta = tenant("beta");
    let acme_entry = catalog.register(acme.clone(), state(), 1);
    let _beta_entry = catalog.register(beta, state(), 1);
    let (_, first) = page(catalog.changes_after(None, page_of(16)));

    acme_entry.record(2);
    acme_entry.record(3);
    let (restarted, listed) = page(catalog.changes_after(Some(first.cursor), page_of(16)));

    assert!(!restarted);
    assert_eq!(
        listed,
        CheckpointPage {
            cursor: cursor(4),
            removed: Vec::new(),
            revised: vec![cataloged(&acme, 3)],
            more: false,
        }
    );
}

#[test]
fn a_revision_that_is_not_newer_changes_nothing() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let entry = catalog.register(tenant("acme"), state(), 5);
    let (_, first) = page(catalog.changes_after(None, page_of(16)));

    entry.record(5);
    entry.record(4);

    let (_, listed) = page(catalog.changes_after(Some(first.cursor), page_of(16)));
    assert_eq!(listed.cursor, first.cursor);
    assert!(listed.revised.is_empty());
}

/// A replica that has read a checkpoint long ago has to read it once more to learn that its owner
/// waits for it, however long the wait lasts.
#[test]
fn a_checkpoint_its_owner_begins_to_wait_for_is_listed_once_more() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let acme = tenant("acme");
    let acme_entry = catalog.register(acme.clone(), state(), 1);
    let _beta_entry = catalog.register(tenant("beta"), state(), 1);
    let (_, read) = page(catalog.changes_after(None, page_of(16)));

    catalog.begin_wait(&acme);
    let (restarted, asked) = page(catalog.changes_after(Some(read.cursor), page_of(16)));
    assert!(!restarted);
    assert_eq!(asked.revised, vec![awaited(cataloged(&acme, 1))]);

    catalog.begin_wait(&acme);
    assert_eq!(
        catalog.cursor(),
        asked.cursor,
        "a wait that goes on is listed no second time"
    );

    acme_entry.record(2);
    let (_, newer) = page(catalog.changes_after(Some(asked.cursor), page_of(16)));
    assert_eq!(
        newer.revised,
        vec![awaited(cataloged(&acme, 2))],
        "the owner still waits when the branch publishes a newer checkpoint"
    );
}

/// The end of a wait asks nothing of the replicas, so it costs them no read.
#[test]
fn the_end_of_a_wait_lists_nothing() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let acme = tenant("acme");
    let _entry = catalog.register(acme.clone(), state(), 1);
    catalog.begin_wait(&acme);
    let (_, read) = page(catalog.changes_after(None, page_of(16)));

    catalog.end_wait(&acme);

    assert_eq!(catalog.cursor(), read.cursor);
    let (_, from_scratch) = page(catalog.changes_after(None, page_of(16)));
    assert_eq!(from_scratch.revised, vec![cataloged(&acme, 1)]);
}

/// The wait belongs to the state the branch had. Whoever still waits asks again for the state that
/// took its place.
#[test]
fn a_branch_that_gets_another_state_is_no_longer_waited_for() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let acme = tenant("acme");
    let _replaced = catalog.register(acme.clone(), state(), 3);
    catalog.begin_wait(&acme);

    let _successor = catalog.register(acme.clone(), state(), 1);

    let (_, listed) = page(catalog.changes_after(None, page_of(16)));
    assert_eq!(listed.revised, vec![cataloged(&acme, 1)]);
}

#[test]
fn a_branch_without_a_state_here_has_no_newest_checkpoint_and_nothing_to_wait_for() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let acme = tenant("acme");
    let entry = catalog.register(acme.clone(), state(), 1);
    entry.record(4);
    assert_eq!(catalog.newest(&acme), Some(cataloged(&acme, 4)));

    drop(entry);
    let ended = catalog.cursor();
    catalog.begin_wait(&acme);
    catalog.end_wait(&acme);

    assert_eq!(catalog.newest(&acme), None);
    assert_eq!(catalog.cursor(), ended);
}

/// Whoever asks which copy a branch began with here gets the same answer however busy the branch is.
/// A state that takes the place of the branch's former one began with another copy.
#[test]
fn a_branch_state_keeps_the_copy_it_started_from_until_another_state_takes_its_place() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let acme = tenant("acme");
    let claimed = catalog.register(acme.clone(), state(), 3);
    for lsm in 4..=6 {
        claimed.record(lsm);
    }
    let started_from = |revision| {
        Some(StartingCopy {
            state: state(),
            revision,
        })
    };
    assert_eq!(catalog.starting_copy(&acme), started_from(3));

    let _successor = catalog.register(acme.clone(), state(), 1);
    assert_eq!(catalog.starting_copy(&acme), started_from(1));
}

/// A later owner's history comes after everything of the earlier one, whatever its numbers. The
/// copies of another state are never later ones of this state.
#[test]
fn a_branch_goes_on_from_a_claimed_copy_only_if_its_state_started_there_or_later() {
    let history = nervix_models::CheckpointLineage::new;
    let claimed = ClaimedCopy {
        state: state(),
        revision: CheckpointRevision::new(history(10), 5),
    };
    let other_state = RuntimeState::Deduplicator {
        schema: SchemaFingerprint::from_digest([8; 32]),
    };
    let acme = tenant("acme");
    for (state, lineage, lsm, goes_on) in [
        (state(), history(10), 5, true),
        (state(), history(10), 6, true),
        (state(), history(11), 0, true),
        (state(), history(10), 4, false),
        (state(), history(10), 0, false),
        (state(), history(9), 7, false),
        (other_state, history(11), 9, false),
    ] {
        let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
        let branch = catalog.register_in_line(acme.clone(), state, lineage, lsm);
        // What the state publishes later does not change where it started.
        branch.record(lsm + 5);
        assert_eq!(
            catalog.goes_on_from(&acme, &claimed),
            goes_on,
            "{state:?} from {lsm} in {lineage:?}"
        );
        assert!(!catalog.goes_on_from(&tenant("beta"), &claimed));
    }
}

/// The task that offers changed branches sleeps until the catalog changes, so the wait for an idle
/// branch has to wake it. The end of the wait, and a wait that goes on, must not.
#[nervix_primitives::test]
async fn only_the_start_of_a_wait_wakes_the_offers_of_changed_branches() {
    use futures_util::FutureExt as _;

    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let acme = tenant("acme");
    let _entry = catalog.register(acme.clone(), state(), 1);
    catalog.changed().notified().await;

    catalog.begin_wait(&acme);
    assert!(
        catalog.changed().notified().now_or_never().is_some(),
        "the replicas are told that their owner waits"
    );
    catalog.begin_wait(&acme);
    catalog.end_wait(&acme);
    assert!(
        catalog.changed().notified().now_or_never().is_none(),
        "neither has anything to tell a replica"
    );
}

#[test]
fn a_dropped_branch_state_is_listed_as_removed() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let acme = tenant("acme");
    let entry = catalog.register(acme.clone(), state(), 1);
    let (_, first) = page(catalog.changes_after(None, page_of(16)));

    drop(entry);

    let (restarted, listed) = page(catalog.changes_after(Some(first.cursor), page_of(16)));
    assert!(!restarted);
    assert_eq!(listed.removed, vec![acme]);
    assert!(listed.revised.is_empty());
    let (_, from_scratch) = page(catalog.changes_after(None, page_of(16)));
    assert!(from_scratch.revised.is_empty());
}

#[test]
fn a_replaced_registration_neither_records_nor_removes_its_successors_entry() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let acme = tenant("acme");
    let replaced = catalog.register(acme.clone(), state(), 3);
    let successor = catalog.register(acme.clone(), state(), 1);

    replaced.record(9);
    drop(replaced);
    let (_, listed) = page(catalog.changes_after(None, page_of(16)));
    assert_eq!(listed.revised, vec![cataloged(&acme, 1)]);

    successor.record(2);
    let (_, listed) = page(catalog.changes_after(None, page_of(16)));
    assert_eq!(listed.revised, vec![cataloged(&acme, 2)]);
}

#[test]
fn a_branch_removed_and_registered_again_is_listed_removed_then_revised() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let acme = tenant("acme");
    let first_entry = catalog.register(acme.clone(), state(), 1);
    let (_, first) = page(catalog.changes_after(None, page_of(16)));

    drop(first_entry);
    let _second_entry = catalog.register(acme.clone(), state(), 7);

    let (_, listed) = page(catalog.changes_after(Some(first.cursor), page_of(16)));
    assert_eq!(listed.removed, vec![acme.clone()]);
    assert_eq!(listed.revised, vec![cataloged(&acme, 7)]);
}

#[test]
fn a_cursor_of_another_catalog_restarts_the_listing() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let acme = tenant("acme");
    let _entry = catalog.register(acme.clone(), state(), 1);
    let foreign = BranchCheckpointCursor {
        epoch: EPOCH + 1,
        sequence: 1,
    };

    let (restarted, listed) = page(catalog.changes_after(Some(foreign), page_of(16)));

    assert!(restarted);
    assert_eq!(listed.revised, vec![cataloged(&acme, 1)]);
}

#[test]
fn a_cursor_ahead_of_the_catalog_restarts_the_listing() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let _entry = catalog.register(tenant("acme"), state(), 1);

    let (restarted, _) = page(catalog.changes_after(Some(cursor(9)), page_of(16)));

    assert!(restarted);
}

#[test]
fn a_cursor_older_than_a_discarded_removal_restarts_the_listing() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let survivor = tenant("survivor");
    let _survivor_entry = catalog.register(survivor.clone(), state(), 1);
    let (_, first) = page(catalog.changes_after(None, page_of(16)));
    for index in
        0..=usize::try_from(nervix_models::DataPlaneSettings::default().retained_removals())
            .expect("fixture bound fits usize")
    {
        let entry = catalog.register(tenant(&format!("churn-{index}")), state(), 1);
        drop(entry);
    }

    let (restarted, listed) = page(catalog.changes_after(Some(first.cursor), page_of(16)));

    assert!(restarted);
    assert_eq!(listed.revised, vec![cataloged(&survivor, 1)]);
    assert!(listed.removed.is_empty());
}

#[test]
fn pages_follow_each_other_until_every_change_is_listed() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let mut entries = Vec::new();
    for index in 0..5 {
        entries.push(catalog.register(tenant(&format!("tenant-{index}")), state(), 1));
    }

    let (restarted, first) = page(catalog.changes_after(None, page_of(2)));
    assert!(restarted);
    assert_eq!(first.revised.len(), 2);
    assert!(first.more);
    assert_eq!(first.cursor, cursor(2));

    let (restarted, second) = page(catalog.changes_after(Some(first.cursor), page_of(2)));
    assert!(!restarted);
    assert_eq!(second.revised.len(), 2);
    assert!(second.more);

    let (_, third) = page(catalog.changes_after(Some(second.cursor), page_of(2)));
    assert_eq!(third.revised.len(), 1);
    assert!(!third.more);
    assert_eq!(third.cursor, cursor(5));
}

#[test]
fn a_page_interleaves_removals_and_revisions_in_the_order_they_happened() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let acme = tenant("acme");
    let beta = tenant("beta");
    let gamma = tenant("gamma");
    let acme_entry = catalog.register(acme.clone(), state(), 1);
    let beta_entry = catalog.register(beta.clone(), state(), 1);
    let (_, first) = page(catalog.changes_after(None, page_of(16)));

    drop(beta_entry);
    acme_entry.record(2);
    let _gamma_entry = catalog.register(gamma.clone(), state(), 1);

    let (_, removal_only) = page(catalog.changes_after(Some(first.cursor), page_of(1)));
    assert_eq!(removal_only.removed, vec![beta]);
    assert!(removal_only.revised.is_empty());
    assert!(removal_only.more);
    let (_, rest) = page(catalog.changes_after(Some(removal_only.cursor), page_of(16)));
    assert!(rest.removed.is_empty());
    assert_eq!(
        rest.revised,
        vec![cataloged(&acme, 2), cataloged(&gamma, 1)]
    );
    assert!(!rest.more);
}

#[test]
fn unparametrized_work_is_catalogued_under_the_absent_branch() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let _entry = catalog.register(None, state(), 3);

    let (_, listed) = page(catalog.changes_after(None, page_of(16)));

    assert_eq!(listed.revised, vec![cataloged(&None, 3)]);
}

#[test]
fn replication_byte_budget_pages_variable_keys_without_losing_cursor_progress() {
    let catalog = BranchCheckpointCatalog::with_epoch(EPOCH);
    let keys = [
        tenant(&"a".repeat(1024)),
        tenant(&"b".repeat(1024)),
        tenant(&"c".repeat(1024)),
    ];
    let registrations = keys
        .iter()
        .map(|key| catalog.register(key.clone(), state(), 7))
        .collect::<Vec<_>>();
    let mut cursor = None;
    let mut seen = Vec::new();
    for _ in 0..keys.len() {
        let (_, listed) = page(catalog.changes_within(cursor, 64 * 1024));
        assert_eq!(
            listed.revised.len(),
            1,
            "variable keys consume the frame allowance"
        );
        seen.extend(listed.revised.iter().map(|entry| entry.branch.clone()));
        cursor = Some(listed.cursor);
    }
    assert_eq!(seen, keys);
    let (_, final_page) = page(catalog.changes_within(cursor, 64 * 1024));
    assert!(!final_page.more);
    assert!(final_page.revised.is_empty());
    for registration in registrations {
        drop(registration);
    }
    let mut removed = Vec::new();
    for _ in 0..keys.len() {
        let (_, listed) = page(catalog.changes_within(cursor, 64 * 1024));
        assert_eq!(listed.removed.len(), 1);
        removed.extend(listed.removed);
        cursor = Some(listed.cursor);
    }
    assert_eq!(removed, keys);
}
