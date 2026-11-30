//! Error arms and the changes an `ALTER` makes to them keep every part through their stored forms.
//!
//! Layer: test harness.
//! - **Owns.** The round trip of a generated list of error arms, and of a change to one, through
//!   JSON and the archive.
//! - **Depends on.** The vocabulary's error arms and the generators of `nervix-arbitrary`.
//! - **Must not know.** The grammar that spells an arm or the host that runs one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::{ErrorArms, ErrorArmsAlteration};

/// Every generated list, and every generated change to one, keeps its arms, conditions, actions,
/// endings and positions in their written order through its JSON and archived forms.
#[test]
fn bolero_error_arms_and_their_alterations_keep_every_part_through_json_and_the_archive() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(2048)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let arms = arbitrary.error_arms();
            let json = serde_json::to_vec(&arms).expect("error arms serialize");
            let from_json: ErrorArms =
                serde_json::from_slice(&json).expect("serialized error arms read back");
            assert_eq!(from_json, arms);
            assert_eq!(crate::archive_round_trip!(&arms, ErrorArms), arms);

            let alteration = arbitrary.error_arms_alteration();
            let json = serde_json::to_vec(&alteration).expect("an alteration serializes");
            let from_json: ErrorArmsAlteration =
                serde_json::from_slice(&json).expect("a serialized alteration reads back");
            assert_eq!(from_json, alteration);
            assert_eq!(
                crate::archive_round_trip!(&alteration, ErrorArmsAlteration),
                alteration
            );
        });
}
