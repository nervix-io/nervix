//! The cluster's continuation secret: 256 random bits from which every node derives the keys that
//! seal its state inspection continuations.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The replicated secret record, its first installation, its replacement under the
//!   next generation, recorded in the execution that asked for it, and the derivation of a key
//!   from it.
//! - **Depends on.** The cryptography boundary's randomness, key derivation and secret cells, and
//!   consensus state.
//! - **Must not know.** How a continuation is encoded or sealed, statements, sessions or reads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the replicated continuation secret")
)]

#[cfg(test)]
mod tests;

use std::{fmt, num::NonZeroU64};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::{kdf, random, secret::SecretBytes};
use nervix_models::CommandExecutionReference;
use nervix_primitives::sync::Arc;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use zeroize::Zeroize as _;

use crate::{
    AppliedConsensusCommand, CommandExecutionEffect, CommandExecutionState, ConsensusCommand,
    ConsensusConflict, ConsensusError, Observer, Proposer, StateMachineChanges, StateMachineData,
};

/// The width of the continuation secret, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the continuation secret is 256 random bits, the width of the AES-256 keys \
                  derived from it"
    )
)]
pub const CONTINUATION_SECRET_LEN: usize = 32;

/// The width of a key derived from the continuation secret, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a continuation is sealed with AES-256-GCM, whose keys are 256 bits (FIPS 197)"
    )
)]
pub const CONTINUATION_KEY_LEN: usize = 32;

/// The bytes of one continuation secret, as a command and the replicated record carry them.
///
/// They sit in one heap cell, so moving them copies no bytes, and the cell is cleared when they
/// are dropped. `Debug` never shows them, and no `Display` exists.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct ContinuationSecretBytes(Box<[u8; CONTINUATION_SECRET_LEN]>);

impl ContinuationSecretBytes {
    /// Fresh secret bytes from the cryptography boundary's generator, written in place.
    fn random() -> Self {
        let mut bytes = Box::new([0; CONTINUATION_SECRET_LEN]);
        random::fill(bytes.as_mut_slice());
        Self(bytes)
    }

    #[cfg(test)]
    pub(crate) fn from_bytes(bytes: [u8; CONTINUATION_SECRET_LEN]) -> Self {
        Self(Box::new(bytes))
    }
}

impl Drop for ContinuationSecretBytes {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl fmt::Debug for ContinuationSecretBytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ContinuationSecretBytes(redacted)")
    }
}

/// The cluster's one continuation secret, under the generation each rotation advances.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ContinuationSecretRecord {
    generation: NonZeroU64,
    secret: ContinuationSecretBytes,
}

impl ContinuationSecretRecord {
    #[cfg(test)]
    pub(crate) fn new(generation: NonZeroU64, secret: ContinuationSecretBytes) -> Self {
        Self { generation, secret }
    }
}

impl fmt::Debug for ContinuationSecretRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ContinuationSecretRecord")
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

/// The continuation secret a node applied, which it derives its sealing and opening keys from.
///
/// It shows only its generation, and the secret never leaves it: a caller receives keys derived
/// from it, never its bytes.
#[derive(Clone)]
pub struct ContinuationSecret(Arc<ContinuationSecretRecord>);

impl ContinuationSecret {
    /// The secret's generation: 1 for the secret a cluster is formed with, and one more for each
    /// rotation since.
    pub fn generation(&self) -> NonZeroU64 {
        self.0.generation
    }

    /// The key derived from the secret and the caller's complete `fixed_input`, by NIST SP 800-108
    /// counter mode with HMAC-SHA-256. The caller's encoding of its input keeps two different
    /// inputs from deriving the same key.
    pub fn derive_key(&self, fixed_input: &[u8]) -> SecretBytes<CONTINUATION_KEY_LEN> {
        kdf::derive::<CONTINUATION_KEY_LEN>(self.0.secret.0.as_slice(), fixed_input)
            .assured("derivation refuses only an empty secret or output, and both are 32 bytes")
    }

    /// The secret's bytes, for a test that looks for them where they must never appear.
    #[cfg(any(test, feature = "testing"))]
    pub fn bytes_for_tests(&self) -> [u8; CONTINUATION_SECRET_LEN] {
        *self.0.secret.0
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn for_tests(generation: NonZeroU64, secret: [u8; CONTINUATION_SECRET_LEN]) -> Self {
        Self(Arc::new(ContinuationSecretRecord {
            generation,
            secret: ContinuationSecretBytes(Box::new(secret)),
        }))
    }
}

impl fmt::Debug for ContinuationSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ContinuationSecret")
            .field("generation", &self.0.generation)
            .finish_non_exhaustive()
    }
}

/// Installs `secret` as the cluster's first continuation secret, under generation 1. A secret
/// already installed stays, so the first one committed wins.
pub(super) fn install(
    state: &mut StateMachineData,
    secret: &ContinuationSecretBytes,
) -> AppliedConsensusCommand {
    if state.continuation_secret.is_none() {
        state.continuation_secret = Some(Arc::new(ContinuationSecretRecord {
            generation: NonZeroU64::MIN,
            secret: secret.clone(),
        }));
    }
    AppliedConsensusCommand::applied(StateMachineChanges::default())
}

/// Replaces the continuation secret with `secret`, under the generation after the current one, or
/// under generation 1 when the cluster holds none yet, for the `ROTATE CONTINUATION SECRET`
/// execution `reference` names. The same write records the installed generation in that execution,
/// so a second proposal of the same rotation, by a leader that resumed it, changes nothing.
pub(super) fn rotate(
    state: &mut StateMachineData,
    reference: &CommandExecutionReference,
    secret: &ContinuationSecretBytes,
) -> AppliedConsensusCommand {
    let Some(mut execution) = state.command_executions.get(reference).cloned() else {
        return AppliedConsensusCommand::conflict(
            ConsensusConflict::ContinuationSecretExecutionMissing,
        );
    };
    let CommandExecutionState::Applying { effect, .. } = &mut execution.state else {
        return AppliedConsensusCommand::conflict(
            ConsensusConflict::ContinuationSecretExecutionMissing,
        );
    };
    let CommandExecutionEffect::RotateContinuationSecret { rotated } = effect.as_mut() else {
        return AppliedConsensusCommand::conflict(
            ConsensusConflict::ContinuationSecretExecutionMissing,
        );
    };
    if rotated.is_some() {
        // An earlier proposal of this same rotation applied and recorded its generation.
        return AppliedConsensusCommand::applied(StateMachineChanges::default());
    }
    let generation = match &state.continuation_secret {
        Some(current) => current.generation.checked_add(1).assured(
            "a rotation is one committed entry, and a cluster commits far fewer than 2^64 entries",
        ),
        None => NonZeroU64::MIN,
    };
    *rotated = Some(generation);
    state.command_executions.replace(execution);
    state.continuation_secret = Some(Arc::new(ContinuationSecretRecord {
        generation,
        secret: secret.clone(),
    }));
    AppliedConsensusCommand::applied(StateMachineChanges::default())
}

impl Observer {
    /// The continuation secret this node applied, absent until a leader committed the cluster's
    /// first one.
    pub fn continuation_secret(&self) -> Option<ContinuationSecret> {
        self.inner
            .store
            .inner
            .continuation_secret()
            .map(ContinuationSecret)
    }
}

impl Proposer {
    /// Proposes fresh secret bytes as the cluster's first continuation secret. The first committed
    /// secret wins, so a proposal after it changes nothing.
    pub async fn install_continuation_secret(&self) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::InstallContinuationSecret {
                secret: ContinuationSecretBytes::random(),
            })
            .await?;
        Self::applied_response(response.data)
    }

    /// Proposes fresh secret bytes in place of the continuation secret, under its next generation,
    /// for the applying `ROTATE CONTINUATION SECRET` execution `reference`. A rotation that
    /// execution already applied stays the one it recorded.
    pub async fn rotate_continuation_secret(
        &self,
        reference: CommandExecutionReference,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::RotateContinuationSecret {
                reference,
                secret: ContinuationSecretBytes::random(),
            })
            .await?;
        Self::applied_response(response.data)
    }
}
