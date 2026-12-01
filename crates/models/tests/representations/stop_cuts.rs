//! What a teardown cut keeps every entity, kind and count through every representation, and cuts
//! listed in any order, repeated or of nothing, read as one count for each entity and kind.
//!
//! A list in the cuts' own order names each entity and kind once and nothing it has none of, which
//! is the lossless form. Any other list is canonicalized, which is a contract of its own.

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::{ModelName, NodeRef, StopCut, StopCuts};

#[test]
fn bolero_stop_cuts_round_trip_through_every_representation() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .for_each(|bytes: &[u8]| {
            let cuts = Arbitrary::new(bytes, Domain::Vocabulary).stop_cuts();

            let listed = cuts.list();
            for neighbors in listed.windows(2) {
                let earlier = (&neighbors[0].entity, neighbors[0].kind);
                let later = (&neighbors[1].entity, neighbors[1].kind);
                assert!(earlier < later, "{earlier:?} is listed before {later:?}");
            }
            for cut in &listed {
                assert_ne!(cut.items, 0, "{cut:?} is listed, so something was cut");
            }
            assert_eq!(StopCuts::from(listed.clone()), cuts);

            let json = serde_json::to_string(&cuts).expect("cuts have a JSON form");
            assert_eq!(
                serde_json::from_str::<Vec<StopCut>>(&json).ok(),
                Some(listed),
                "the JSON form is the list of the cuts"
            );
            assert_eq!(
                serde_json::from_str::<StopCuts>(&json).ok(),
                Some(cuts.clone())
            );
            assert_eq!(crate::archive_round_trip!(&cuts, StopCuts), cuts);
        });
}

#[test]
fn bolero_listed_stop_cuts_read_as_one_count_for_each_entity_and_kind() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            // Two entities and two kinds, so that a list repeats them.
            let entities = [
                NodeRef::new(arbitrary.model_kind(), arbitrary.name::<ModelName>()),
                NodeRef::new(arbitrary.model_kind(), arbitrary.name::<ModelName>()),
            ];
            let kinds = [arbitrary.stop_cut_kind(), arbitrary.stop_cut_kind()];
            let mut listed = Vec::new();
            let entropy = arbitrary.entropy();
            for _ in 0..entropy.count(8) {
                listed.push(StopCut {
                    entity: entropy.pick(entities.clone()),
                    kind: entropy.pick(kinds),
                    items: entropy.any_u64(),
                });
            }

            let mut expected: Vec<StopCut> = Vec::new();
            for entity in &entities {
                for kind in kinds {
                    let known = expected
                        .iter()
                        .any(|cut| cut.entity == *entity && cut.kind == kind);
                    if known {
                        continue;
                    }
                    let items = listed
                        .iter()
                        .filter(|cut| cut.entity == *entity && cut.kind == kind)
                        .map(|cut| u128::from(cut.items))
                        .sum::<u128>();
                    // A sum past the largest count reads as that count.
                    let items = u64::try_from(items).unwrap_or(u64::MAX);
                    if items != 0 {
                        expected.push(StopCut {
                            entity: entity.clone(),
                            kind,
                            items,
                        });
                    }
                }
            }
            expected
                .sort_by(|left, right| (&left.entity, left.kind).cmp(&(&right.entity, right.kind)));

            let cuts = StopCuts::from(listed.clone());
            assert_eq!(cuts.list(), expected, "{listed:?}");
            let json = serde_json::to_string(&listed).expect("a list of cuts has a JSON form");
            assert_eq!(serde_json::from_str::<StopCuts>(&json).ok(), Some(cuts));
        });
}
