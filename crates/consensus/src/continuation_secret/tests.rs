//! The continuation secret's installation, rotation, derivation and diagnostics, through its
//! production owner.
//!
//! Layer: test harness.
//! - **Owns.** Checks that the first committed secret wins, that a rotation advances the generation,
//!   replaces the bytes and records its generation in its execution, that a rotation proposed
//!   again or without its execution changes nothing, that keys follow the secret and the input,
//!   and that no diagnostic shows the bytes.
//! - **Depends on.** The secret's owner and the consensus state it changes.
//! - **Must not know.** Raft scheduling, storage, or how a continuation is sealed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns continuation secret verification")
)]

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{Timestamp, UserName};

use super::*;
use crate::{
    CommandExecution, CommandExecutionAdmissionPolicy, CommandExecutionDisposition,
    CommandExecutionResult, ConsensusResponse, apply_consensus_command,
};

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

/// Admits the execution `name` applying `effect`, as the session admits a persistent command.
fn admit(
    state: &mut StateMachineData,
    name: &str,
    effect: CommandExecutionEffect,
) -> CommandExecutionReference {
    let reference =
        CommandExecutionReference::parse(name).assured("the test execution reference is valid");
    let execution = CommandExecution::applying(
        reference.clone(),
        UserName::parse("operator").assured("the fixture user is valid"),
        None,
        [3; 32],
        Timestamp::from_unix_nanos(1),
        effect,
    );
    let policy = CommandExecutionAdmissionPolicy::at(
        Timestamp::from_unix_nanos(1),
        Duration::from_secs(60),
        16,
    );
    state.command_executions.insert_admitted(execution, &policy);
    reference
}

fn admit_rotation(state: &mut StateMachineData, name: &str) -> CommandExecutionReference {
    admit(
        state,
        name,
        CommandExecutionEffect::RotateContinuationSecret { rotated: None },
    )
}

/// The generation the rotation `reference` recorded, once it applied.
fn recorded(state: &StateMachineData, reference: &CommandExecutionReference) -> Option<u64> {
    let execution = state.command_executions.get(reference)?;
    let generation = execution.continuation_secret_rotation()?;
    Some(generation.get())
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
fn a_rotation_replaces_the_secret_under_the_next_generation_and_records_it() {
    let mut state = StateMachineData::default();
    let first_rotation = admit_rotation(&mut state, "rotation.1");
    assert_eq!(
        rotate(&mut state, &first_rotation, &secret(0x01)).response,
        ConsensusResponse::Applied
    );
    let first = installed(&state);
    assert_eq!(
        first.generation(),
        NonZeroU64::MIN,
        "a cluster that held no secret takes its first from a rotation"
    );
    assert_eq!(recorded(&state, &first_rotation), Some(1));

    let second_rotation = admit_rotation(&mut state, "rotation.2");
    assert_eq!(
        rotate(&mut state, &second_rotation, &secret(0x02)).response,
        ConsensusResponse::Applied
    );
    let second = installed(&state);
    assert_eq!(second.generation().get(), 2);
    assert_eq!(recorded(&state, &second_rotation), Some(2));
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
fn a_rotation_proposed_again_by_a_resuming_leader_changes_nothing() {
    let mut state = StateMachineData::default();
    install(&mut state, &secret(0x01));
    let rotation = admit_rotation(&mut state, "rotation.1");
    assert_eq!(
        rotate(&mut state, &rotation, &secret(0x02)).response,
        ConsensusResponse::Applied
    );
    let rotated = installed(&state);
    assert_eq!(rotated.generation().get(), 2);

    // The leader that resumes the execution proposes its own fresh bytes under the same reference.
    assert_eq!(
        rotate(&mut state, &rotation, &secret(0x03)).response,
        ConsensusResponse::Applied
    );
    let after = installed(&state);
    assert_eq!(after.generation().get(), 2, "the rotation applied once");
    assert!(
        after
            .derive_key(b"fixed input")
            .constant_time_eq(&rotated.derive_key(b"fixed input")),
        "the secret the first proposal installed stays"
    );
    assert_eq!(recorded(&state, &rotation), Some(2));
}

#[test]
fn a_rotation_without_its_applying_execution_changes_nothing() {
    let mut state = StateMachineData::default();
    install(&mut state, &secret(0x01));
    let unknown = CommandExecutionReference::parse("unknown.1")
        .assured("the test execution reference is valid");
    let statement =
        nervix_models::Statement::RotateContinuationSecret(nervix_models::RotateContinuationSecret);
    let another_effect = admit(
        &mut state,
        "statement.1",
        CommandExecutionEffect::Statement {
            source: "ROTATE CONTINUATION SECRET;".to_owned(),
            statement: Box::new(statement),
        },
    );
    for reference in [unknown, another_effect] {
        assert_eq!(
            rotate(&mut state, &reference, &secret(0x02)).response,
            ConsensusResponse::Conflict(ConsensusConflict::ContinuationSecretExecutionMissing),
            "{reference}"
        );
        assert_eq!(installed(&state).generation(), NonZeroU64::MIN);
        assert_eq!(recorded(&state, &reference), None);
    }
}

#[test]
fn a_rotation_whose_execution_finished_changes_nothing() {
    let mut state = StateMachineData::default();
    let install_first = ConsensusCommand::InstallContinuationSecret {
        secret: secret(0x01),
    };
    assert_eq!(
        apply_consensus_command(&mut state, &install_first).response,
        ConsensusResponse::Applied
    );
    let rotation = admit_rotation(&mut state, "rotation.1");
    let rotate_with = |byte| ConsensusCommand::RotateContinuationSecret {
        reference: rotation.clone(),
        secret: secret(byte),
    };
    assert_eq!(
        apply_consensus_command(&mut state, &rotate_with(0x02)).response,
        ConsensusResponse::Applied
    );
    assert_eq!(installed(&state).generation().get(), 2);
    let finish = ConsensusCommand::FinishCommandExecution {
        reference: rotation.clone(),
        owner: UserName::parse("operator").assured("the fixture user is valid"),
        request_digest: [3; 32],
        at: Timestamp::from_unix_nanos(2),
        result: Box::new(CommandExecutionResult {
            disposition: CommandExecutionDisposition::Completed {
                already_existed: false,
            },
            message: "continuation secret rotated".to_owned(),
            diagnostics: Vec::new(),
            statements: Vec::new(),
            transaction: None,
            transaction_admission: None,
            backup: None,
            restore: None,
            drop_report: None,
            stop_report: None,
            memory_warnings: None,
        }),
    };
    assert_eq!(
        apply_consensus_command(&mut state, &finish).response,
        ConsensusResponse::Applied
    );
    assert_eq!(
        apply_consensus_command(&mut state, &rotate_with(0x03)).response,
        ConsensusResponse::Conflict(ConsensusConflict::ContinuationSecretExecutionMissing),
        "a rotation names an execution that still applies"
    );
    assert_eq!(installed(&state).generation().get(), 2);
}

#[test]
fn every_proposal_draws_fresh_secret_bytes() {
    let first = ContinuationSecretBytes::random();
    let second = ContinuationSecretBytes::random();
    assert_ne!(first, second, "two draws of 256 random bits never coincide");
    assert_ne!(
        first,
        ContinuationSecretBytes::from_bytes([0; CONTINUATION_SECRET_LEN]),
        "the generator fills the secret"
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
    let reference = CommandExecutionReference::parse("rotation.1")
        .assured("the test execution reference is valid");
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
            "{}",
            ConsensusCommand::InstallContinuationSecret {
                secret: secret(0xab)
            }
        ),
        format!(
            "{:?}",
            ConsensusCommand::RotateContinuationSecret {
                reference: reference.clone(),
                secret: secret(0xab)
            }
        ),
        format!(
            "{}",
            ConsensusCommand::RotateContinuationSecret {
                reference,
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
