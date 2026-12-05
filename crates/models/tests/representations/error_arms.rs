//! Error arms and the operation names their predicates read.
//!
//! Layer: test harness.
//! - **Owns.** The round trip of error arms and alterations through JSON and the archive, and of
//!   message error operations through their names and JSON.
//! - **Depends on.** The vocabulary's error arms and the generators of `nervix-arbitrary`.
//! - **Must not know.** The grammar that spells an arm or the host that runs one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::{ErrorArms, ErrorArmsAlteration, MessageErrorOperation};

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

#[test]
fn bolero_message_error_operations_keep_their_canonical_names() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1)
        .for_each(|bytes: &[u8]| {
            let index = match bytes.first() {
                Some(byte) => usize::from(*byte) % MessageErrorOperation::ALL.len(),
                None => 0,
            };
            let operation = MessageErrorOperation::ALL[index];
            let name = operation.as_ref();
            let encoded = serde_json::to_value(operation).assured("an operation is a JSON name");
            assert_eq!(encoded, serde_json::Value::String(name.to_owned()));
            let decoded: MessageErrorOperation = serde_json::from_value(encoded)
                .assured("the operation reads back from its JSON name");
            assert_eq!(decoded, operation);
            let parsed: MessageErrorOperation = name.parse().assured("every operation has a name");
            assert_eq!(parsed, operation);
        });
}
