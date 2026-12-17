//! The continuation secret's installation, rotation, derivation and diagnostics, through its
//! production owner.
//!
//! Layer: test harness.
//! - **Owns.** Checks that the first committed secret wins, that a rotation advances the generation
//!   and replaces the bytes, that keys follow the secret and the input, and that no diagnostic
//!   shows the bytes.
//! - **Depends on.** The secret's owner and the consensus state it changes.
//! - **Must not know.** Raft scheduling, storage, or how a continuation is sealed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns continuation secret verification")
)]

use meticulous::OptionExt as _;

use super::*;

/// A secret whose every byte is `byte`, so a diagnostic that showed the bytes would show it.
fn secret(byte: u8) -> ContinuationSecretBytes {
    ContinuationSecretBytes::from_bytes([byte; CONTINUATION_SECRET_LEN])
}

fn installed(state: &StateMachineData) -> ContinuationSecret {
    ContinuationSecret(
        state
            .continuation_secret
            .clone()
            .assured("the test installed a secret before reading it"),
    )
}

#[test]
fn the_first_committed_secret_wins_and_a_later_installation_changes_nothing() {
    let mut state = StateMachineData::default();
    install(&mut state, &secret(0x5a));
    let first = installed(&state);
    assert_eq!(first.generation(), NonZeroU64::MIN);
    let key = first.derive_key(b"fixed input");

    install(&mut state, &secret(0xa5));
    let after = installed(&state);
    assert_eq!(after.generation(), NonZeroU64::MIN);
    assert!(
        after.derive_key(b"fixed input").constant_time_eq(&key),
        "a later installation keeps the first secret"
    );
}

#[test]
fn a_rotation_replaces_the_secret_under_the_next_generation() {
    let mut state = StateMachineData::default();
    rotate(&mut state, &secret(0x01));
    let first = installed(&state);
    assert_eq!(
        first.generation(),
        NonZeroU64::MIN,
        "a cluster that held no secret takes its first from a rotation"
    );

    rotate(&mut state, &secret(0x02));
    let second = installed(&state);
    assert_eq!(second.generation().get(), 2);
    assert!(
        !second
            .derive_key(b"fixed input")
            .constant_time_eq(&first.derive_key(b"fixed input")),
        "the rotated secret derives other keys"
    );

    install(&mut state, &secret(0x03));
    assert_eq!(
        installed(&state).generation().get(),
        2,
        "an installation never replaces a rotated secret"
    );
}

#[test]
fn a_key_follows_the_secret_and_the_complete_input() {
    let left = ContinuationSecret::for_tests(NonZeroU64::MIN, [7; CONTINUATION_SECRET_LEN]);
    let same = ContinuationSecret::for_tests(NonZeroU64::MIN, [7; CONTINUATION_SECRET_LEN]);
    let other = ContinuationSecret::for_tests(NonZeroU64::MIN, [8; CONTINUATION_SECRET_LEN]);
    let key = left.derive_key(b"node-1");
    assert!(same.derive_key(b"node-1").constant_time_eq(&key));
    assert!(!left.derive_key(b"node-2").constant_time_eq(&key));
    assert!(!other.derive_key(b"node-1").constant_time_eq(&key));
}

#[test]
fn no_diagnostic_shows_the_secret_bytes() {
    let mut state = StateMachineData::default();
    install(&mut state, &secret(0xab));
    let record = state
        .continuation_secret
        .clone()
        .assured("the test installed a secret");
    let rendered = [
        format!("{:?}", secret(0xab)),
        format!("{record:?}"),
        format!("{:?}", installed(&state)),
        format!(
            "{:?}",
            ConsensusCommand::InstallContinuationSecret {
                secret: secret(0xab)
            }
        ),
        format!(
            "{:?}",
            ConsensusCommand::RotateContinuationSecret {
                secret: secret(0xab)
            }
        ),
        format!(
            "{}",
            ConsensusCommand::RotateContinuationSecret {
                secret: secret(0xab)
            }
        ),
    ];
    for text in rendered {
        for spelling in ["171", "ab", "AB", "q6ur"] {
            assert!(
                !text.contains(spelling),
                "a diagnostic shows no secret byte: {text}"
            );
        }
    }
}
