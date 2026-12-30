//! Bounded, secret-bearing password credentials and the password profile.
//!
//! Layer: vocabulary.
//! - **Owns.** The current password profile, the passwords it admits and the validated stored
//!   derivation cost and the identity of an installed credential.
//! - **Depends on.** Setting validation, fixed byte arrays and serialization.
//! - **Must not know.** Cryptographic operations, authentication, executors or storage engines.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns bounded credential values")
)]

use std::{fmt, num::NonZeroU32};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use serde_big_array::BigArray;
use thiserror::Error;

use crate::{
    ClusterParameterError, PasswordIterations, Setting,
    settings::archive::{self, ValidatedSetting},
};

/// Why a password is outside the password profile. Neither variant carries the password or its
/// length.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum PasswordProfileError {
    #[error("a password needs at least {minimum} characters")]
    TooShort { minimum: usize },
    #[error("a password may have at most {maximum} bytes")]
    TooLong { maximum: usize },
}

/// A password inside the password profile: at least [`UserPassword::MINIMUM_CHARACTERS`]
/// characters, each Unicode code point counted once, and at most [`UserPassword::MAXIMUM_BYTES`]
/// bytes of UTF-8. Its debug form never shows the password.
///
/// The bounds keep every password Nervix accepts inside both NIST SP 800-63B-4's rule for a
/// password used alone and the PBKDF2 passwords AWS-LC's FIPS module approves, in every build.
///
/// ```
/// use nervix_models::UserPassword;
/// let password = UserPassword::try_from("correct-horse-battery".to_string())?;
/// assert_eq!(password.as_bytes(), b"correct-horse-battery");
/// assert!(UserPassword::try_from("fourteen-chars".to_string()).is_err());
/// # Ok::<(), error_stack::Report<nervix_models::PasswordProfileError>>(())
/// ```
///
/// A caller cannot hold a password that skipped the profile:
///
/// ```compile_fail,E0423
/// use nervix_models::UserPassword;
/// let password = UserPassword(String::from("x"));
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct UserPassword(String);

impl UserPassword {
    /// The fewest characters a password has.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "NIST SP 800-63B-4 section 3.1.1.2 requires passwords used alone to have at \
                      least 15 characters, which also covers the 14 bytes from which AWS-LC's \
                      FIPS module approves a PBKDF2 password"
        )
    )]
    pub const MINIMUM_CHARACTERS: usize = 15;
    /// The most bytes a password has.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "AWS-LC's FIPS security policy (certificate #5596, table 9.4) documents \
                      PBKDF2 passwords of 112 to 1,024 bits"
        )
    )]
    pub const MAXIMUM_BYTES: usize = 128;

    /// The password's UTF-8 bytes, the input of its derivation.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl TryFrom<String> for UserPassword {
    type Error = Report<PasswordProfileError>;

    /// The length in bytes is checked first, so an oversized input costs no character count.
    fn try_from(password: String) -> Result<Self, Self::Error> {
        if password.len() > Self::MAXIMUM_BYTES {
            return Err(Report::new(PasswordProfileError::TooLong {
                maximum: Self::MAXIMUM_BYTES,
            }));
        }
        if password.chars().count() < Self::MINIMUM_CHARACTERS {
            return Err(Report::new(PasswordProfileError::TooShort {
                minimum: Self::MINIMUM_CHARACTERS,
            }));
        }
        Ok(Self(password))
    }
}

impl Drop for UserPassword {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.0);
    }
}

impl fmt::Debug for UserPassword {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UserPassword")
            .finish_non_exhaustive()
    }
}

/// A positive iteration count within the cluster's declared verification bound.
///
/// ```
/// use nervix_models::PasswordCost;
/// let cost = PasswordCost::try_from(210_000_u64)?;
/// assert_eq!(cost.get().get(), 210_000);
/// # Ok::<(), error_stack::Report<nervix_models::ClusterParameterError>>(())
/// ```
///
/// A caller cannot bypass validation by constructing the stored count directly:
///
/// ```compile_fail,E0423
/// use nervix_models::PasswordCost;
/// let cost = PasswordCost(0);
/// ```
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(transparent)]
pub struct PasswordCost(
    #[serde(with = "archive")]
    #[rkyv(with = ValidatedSetting)]
    Setting<PasswordIterations>,
);

impl TryFrom<u64> for PasswordCost {
    type Error = Report<ClusterParameterError>;
    fn try_from(value: u64) -> Result<Self, Self::Error> {
        Ok(Self(Setting::new(value, &())?))
    }
}

impl PasswordCost {
    pub fn get(self) -> NonZeroU32 {
        let count =
            u32::try_from(*self.0.value()).assured("the declared password cost bound fits u32");
        NonZeroU32::new(count).assured("the password cost definition refuses zero")
    }
}

/// A complete current credential. Debug deliberately excludes salt and digest.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize)]
#[serde(deny_unknown_fields)]
pub enum PasswordCredential {
    Pbkdf2HmacSha512 {
        cost: PasswordCost,
        salt: [u8; 16],
        #[serde(with = "BigArray")]
        digest: [u8; 64],
    },
}

impl PasswordCredential {
    pub fn from_parts(
        iterations: u64,
        salt: [u8; 16],
        digest: [u8; 64],
    ) -> Result<Self, Report<ClusterParameterError>> {
        Ok(Self::Pbkdf2HmacSha512 {
            cost: PasswordCost::try_from(iterations)?,
            salt,
            digest,
        })
    }
    pub fn cost(&self) -> PasswordCost {
        match self {
            Self::Pbkdf2HmacSha512 { cost, .. } => *cost,
        }
    }
    pub fn salt(&self) -> &[u8; 16] {
        match self {
            Self::Pbkdf2HmacSha512 { salt, .. } => salt,
        }
    }
    pub fn digest(&self) -> &[u8; 64] {
        match self {
            Self::Pbkdf2HmacSha512 { digest, .. } => digest,
        }
    }
}

impl fmt::Debug for PasswordCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Pbkdf2HmacSha512")
            .field("iterations", &self.cost())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;
/// The applied Raft revision that installed an account's current credential.
/// A fresh credential and each restore replacement take the revision of their own write.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct CredentialRevision(u64);

impl CredentialRevision {
    pub const fn at_revision(revision: u64) -> Self {
        Self(revision)
    }

    pub const fn revision(self) -> u64 {
        self.0
    }

    /// The verified credential can open a call. A continuing call must prove the credential that
    /// opened its session, while a fresh sign-in can use any current credential.
    pub fn matches(self, expected: Option<Self>) -> bool {
        match expected {
            Some(expected) => self == expected,
            None => true,
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::CredentialRevision;

    #[kani::proof]
    fn a_continuing_call_requires_the_exact_credential_revision() {
        let verified: u64 = kani::any();
        let expected: Option<u64> = kani::any();
        let credential = CredentialRevision::at_revision(verified);
        let accepted = credential.matches(expected.map(CredentialRevision::at_revision));
        assert_eq!(
            accepted,
            match expected {
                Some(value) => u128::from(value) == u128::from(verified),
                None => true,
            }
        );
        kani::cover!(expected.is_none() && accepted, "fresh sign-in");
        kani::cover!(
            expected == Some(u64::MAX) && accepted,
            "same revision at full width"
        );
        kani::cover!(
            expected == Some(0) && verified == u64::MAX && !accepted,
            "an earlier revision cannot continue"
        );
    }
}
