//! Layer: test harness.
//! - **Owns.** That a key reads its own visits among those of many keys and units.
//! - **Depends on.** The visits of holding units and the test fixtures' branch keys.
//! - **Must not know.** What the visits of a key mean for a change of it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::state_change::VisitedKey;
use nervix_models::{BranchKeyPosition, KeyVisit, Unit};

use super::*;
use crate::runtime::test_fixtures::{holder_start, u32_branch_key};

const FIRST_HOLDER: Unit = Unit::partition(1);
const SECOND_HOLDER: Unit = Unit::partition(2);

#[test]
fn a_key_reads_its_own_visits_among_those_of_many_keys_and_units() {
    let keys = (0..40)
        .map(|number| u32_branch_key("tenant", number))
        .collect::<Vec<_>>();
    let visited = |keys: &[Option<BranchKey>], visit| {
        let mut keys = keys
            .iter()
            .flatten()
            .enumerate()
            .map(|(index, key)| VisitedKey {
                position: BranchKeyPosition::new(index.to_be_bytes().to_vec()),
                fingerprint: key.fingerprint(),
                visit,
            })
            .collect::<Vec<_>>();
        keys.sort_unstable();
        keys
    };
    let visits = Arc::new(RangeVisits::of(&[
        HolderVisit {
            holder: FIRST_HOLDER,
            start: holder_start(1),
            keys: visited(&keys[..20], KeyVisit::Settled),
        },
        HolderVisit {
            holder: SECOND_HOLDER,
            start: holder_start(1),
            keys: visited(&keys[10..30], KeyVisit::Left),
        },
    ]));
    let placed = VisitedKeys::Placed(visits.clone());
    for (number, key) in keys.iter().enumerate() {
        let mut known = Vec::new();
        for visit in visits.visited(key) {
            known.push((visit.at.holder, visit.visit));
        }
        let mut expected = Vec::new();
        if number < 20 {
            expected.push((FIRST_HOLDER, KeyVisit::Settled));
        }
        if (10..30).contains(&number) {
            expected.push((SECOND_HOLDER, KeyVisit::Left));
        }
        assert_eq!(known, expected, "key {number}");
        assert_eq!(
            placed.counted(key),
            number < 20,
            "a visit that settled key {number} counted its branch"
        );
        assert!(
            !VisitedKeys::Misplaced.counted(key),
            "a holding unit's page counts what it settles itself"
        );
    }
    assert!(
        visits.visited(&None).is_empty(),
        "an unparametrized execution has no key to visit"
    );
}
