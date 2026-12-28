//! Password derivation through AWS-LC's PBKDF2-HMAC-SHA-512, inside the bounds AWS-LC's FIPS module
//! approves it within.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Deriving one digest and comparing it in constant time, the iteration count, salt
//!   and password bounds the FIPS module approves PBKDF2 within, and, in a FIPS build, refusing a
//!   calculation the module's service indicator did not approve.
//! - **Depends on.** AWS-LC and, in a FIPS build, its service indicator.
//! - **Must not know.** Credential formats, user identities, cost policy or worker admission.
//!
//! The bounds are the module's own: its security policy (certificate #5596) approves the PBKDF
//! service for an approved PRF, a salt of at least 128 bits, at least 1,000 iterations (section
//! 2.7) and a password of 14 to 128 bytes (section 2.7 and table 9.4), and its service indicator
//! checks the lower bounds. A value outside them cannot be built, so every calculation the boundary
//! performs is one the module approves.

use std::{fmt, num::NonZeroU32};

use error_stack::{Report, Result};
use meticulous::OptionExt as _;
use thiserror::Error;

/// Why a value cannot take part in a PBKDF2 calculation the FIPS module approves.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum PasswordInputError {
    #[error("PBKDF2 needs at least {minimum} iterations")]
    TooFewIterations { minimum: u32 },
    #[error("a PBKDF2 salt needs at least {minimum} bytes")]
    ShortSalt { minimum: usize },
    #[error("a PBKDF2 password needs at least {minimum} bytes")]
    ShortPassword { minimum: usize },
    #[error("a PBKDF2 password may have at most {maximum} bytes")]
    LongPassword { maximum: usize },
}

/// Why a calculation gave no result.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum PasswordServiceError {
    /// A FIPS build's module did not raise its service indicator for the calculation.
    #[error("the FIPS module did not approve the PBKDF2 calculation")]
    NotApproved,
}

/// An iteration count the FIPS module approves: at least [`Iterations::MINIMUM`].
///
/// ```
/// use nervix_crypto::password::Iterations;
/// assert_eq!(Iterations::new(210_000)?.get().get(), 210_000);
/// assert!(Iterations::new(999).is_err());
/// # Ok::<(), error_stack::Report<nervix_crypto::password::PasswordInputError>>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Iterations(NonZeroU32);

impl Iterations {
    /// The fewest iterations the module approves.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "AWS-LC's FIPS security policy (certificate #5596, section 2.7) approves \
                      PBKDF2 from 1,000 iterations, and its service indicator refuses fewer"
        )
    )]
    pub const MINIMUM: u32 = 1_000;

    /// The count, or a refusal below [`Iterations::MINIMUM`].
    ///
    /// # Errors
    ///
    /// Refuses a count below [`Iterations::MINIMUM`].
    pub fn new(count: u32) -> Result<Self, PasswordInputError> {
        if count < Self::MINIMUM {
            return Err(Report::new(PasswordInputError::TooFewIterations {
                minimum: Self::MINIMUM,
            }));
        }
        let count = NonZeroU32::new(count)
            .verified("the count was compared with the positive minimum above");
        Ok(Self(count))
    }

    #[must_use]
    pub fn get(self) -> NonZeroU32 {
        self.0
    }
}

/// A salt the FIPS module approves: at least [`Salt::MINIMUM_BYTES`] bytes.
#[derive(Clone, Copy)]
pub struct Salt<'a>(&'a [u8]);

impl<'a> Salt<'a> {
    /// The fewest salt bytes the module approves.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "AWS-LC's FIPS security policy (certificate #5596, section 2.7) requires a \
                      salt of at least 128 bits, and its service indicator refuses a shorter one"
        )
    )]
    pub const MINIMUM_BYTES: usize = 16;

    /// The salt, or a refusal below [`Salt::MINIMUM_BYTES`].
    ///
    /// # Errors
    ///
    /// Refuses a salt shorter than [`Salt::MINIMUM_BYTES`].
    pub fn new(salt: &'a [u8]) -> Result<Self, PasswordInputError> {
        if salt.len() < Self::MINIMUM_BYTES {
            return Err(Report::new(PasswordInputError::ShortSalt {
                minimum: Self::MINIMUM_BYTES,
            }));
        }
        Ok(Self(salt))
    }
}

/// A stored credential's 128-bit salt is always long enough.
impl<'a> From<&'a [u8; 16]> for Salt<'a> {
    fn from(salt: &'a [u8; 16]) -> Self {
        Self(salt)
    }
}

impl fmt::Debug for Salt<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Salt").finish_non_exhaustive()
    }
}

/// A password the FIPS module approves: [`Password::MINIMUM_BYTES`] to [`Password::MAXIMUM_BYTES`]
/// bytes. Its debug form never shows the password.
#[derive(Clone, Copy)]
pub struct Password<'a>(&'a [u8]);

impl<'a> Password<'a> {
    /// The fewest password bytes the module approves.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "AWS-LC's FIPS security policy (certificate #5596, section 2.7) requires \
                      passwords of at least 14 characters, and its service indicator refuses one \
                      shorter than 14 bytes"
        )
    )]
    pub const MINIMUM_BYTES: usize = 14;
    /// The most password bytes the module's security policy documents.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "AWS-LC's FIPS security policy (certificate #5596, table 9.4) documents \
                      PBKDF2 passwords of 112 to 1,024 bits"
        )
    )]
    pub const MAXIMUM_BYTES: usize = 128;

    /// The password, or a refusal outside [`Password::MINIMUM_BYTES`] to
    /// [`Password::MAXIMUM_BYTES`].
    ///
    /// # Errors
    ///
    /// Refuses a password shorter than [`Password::MINIMUM_BYTES`] or longer than
    /// [`Password::MAXIMUM_BYTES`].
    pub fn new(password: &'a [u8]) -> Result<Self, PasswordInputError> {
        if password.len() < Self::MINIMUM_BYTES {
            return Err(Report::new(PasswordInputError::ShortPassword {
                minimum: Self::MINIMUM_BYTES,
            }));
        }
        if password.len() > Self::MAXIMUM_BYTES {
            return Err(Report::new(PasswordInputError::LongPassword {
                maximum: Self::MAXIMUM_BYTES,
            }));
        }
        Ok(Self(password))
    }
}

impl fmt::Debug for Password<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Password").finish_non_exhaustive()
    }
}

/// Derive the profile's complete 512-bit digest.
///
/// # Errors
///
/// A FIPS build refuses a calculation its module's service indicator did not approve. The
/// bounds of the inputs keep that refusal unreachable, and an ordinary build never refuses.
pub fn derive(
    iterations: Iterations,
    salt: Salt<'_>,
    password: Password<'_>,
) -> Result<[u8; 64], PasswordServiceError> {
    let mut digest = [0; 64];
    approved(|| {
        aws_lc_rs::pbkdf2::derive(
            aws_lc_rs::pbkdf2::PBKDF2_HMAC_SHA512,
            iterations.get(),
            salt.0,
            password.0,
            &mut digest,
        );
    })?;
    Ok(digest)
}

/// Compare a complete digest using the maintained constant-time verification operation.
///
/// # Errors
///
/// A FIPS build refuses a calculation its module's service indicator did not approve. The
/// bounds of the inputs keep that refusal unreachable, and an ordinary build never refuses.
pub fn verify(
    iterations: Iterations,
    salt: Salt<'_>,
    password: Password<'_>,
    digest: &[u8; 64],
) -> Result<bool, PasswordServiceError> {
    let compared = approved(|| {
        aws_lc_rs::pbkdf2::verify(
            aws_lc_rs::pbkdf2::PBKDF2_HMAC_SHA512,
            iterations.get(),
            salt.0,
            password.0,
            digest,
        )
    })?;
    Ok(compared.is_ok())
}

/// Runs one PBKDF2 calculation and refuses its result unless the module's service indicator
/// approved it, as the security policy's `CALL_SERVICE_AND_CHECK_APPROVED` does: the indicator
/// counts each approved calculation on the calling thread.
#[cfg(feature = "fips")]
fn approved<T>(calculation: impl FnOnce() -> T) -> Result<T, PasswordServiceError> {
    // SAFETY: the indicator reads take no argument and read only the calling thread's counter.
    let before = unsafe { aws_lc_fips_sys::FIPS_service_indicator_before_call() };
    let result = calculation();
    // SAFETY: as above.
    let after = unsafe { aws_lc_fips_sys::FIPS_service_indicator_after_call() };
    if after == before {
        return Err(Report::new(PasswordServiceError::NotApproved));
    }
    Ok(result)
}

/// An ordinary build's module has no service indicator; the bounds alone keep its calculations
/// to the ones the FIPS module approves.
#[cfg(not(feature = "fips"))]
fn approved<T>(calculation: impl FnOnce() -> T) -> Result<T, PasswordServiceError> {
    Ok(calculation())
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;

    const SALT: &[u8; 16] = b"sixteen-byte-slt";

    fn iterations(count: u32) -> Iterations {
        Iterations::new(count).assured("the test counts are at least the module's minimum")
    }

    fn password(bytes: &[u8]) -> Password<'_> {
        Password::new(bytes).assured("the test passwords are inside the module's bounds")
    }

    #[test]
    fn sha512_derivation_matches_the_maintained_aws_lc_known_answer() {
        let salt = Salt::new(b"saltSALTsaltSALTsaltSALTsaltSALTsalt")
            .assured("the known-answer salt is longer than the minimum");
        let digest = derive(
            iterations(4096),
            salt,
            password(b"passwordPASSWORDpassword"),
        )
        .assured("the known-answer inputs are inside the module's bounds");
        assert_eq!(
            faster_hex::hex_string(&digest),
            "8c0511f4c6e597c6ac6315d8f0362e225f3c501495ba23b868c005174dc4ee71115b59f9e60cd9532fa33e0f75aefe30225c583a186cd82bd4daea9724a3d3b8"
        );
        assert_eq!(
            verify(
                iterations(4096),
                salt,
                password(b"passwordPASSWORDpassword"),
                &digest
            )
            .ok(),
            Some(true)
        );
        assert_eq!(
            verify(iterations(4096), salt, password(b"wrong password"), &digest).ok(),
            Some(false)
        );
    }

    #[test]
    fn known_answers_cover_the_module_bounds() {
        for (bytes, expected) in [
            (
                b"fourteen-bytes".as_slice(),
                "1e9953dfeff6b835cb2adf20b580514c0ff7213359a6cf139e5944a6341e06028b42a8bea0f3cdcf1b02223964231e4c5a5db30b7422cb9d112623c4b39eed6b",
            ),
            (
                [b'p'; 128].as_slice(),
                "f825eadb6abd59e4c3ff60bc9f5d36d8f30c05e978977953b58a3fce5a2aa6b41931514cdf423276b21d121875ae3b2c4d34e2560bc62f075844a7e41f6a18d7",
            ),
        ] {
            let digest = derive(
                iterations(Iterations::MINIMUM),
                Salt::from(SALT),
                password(bytes),
            )
            .assured("the boundary inputs are inside the module's bounds");
            assert_eq!(faster_hex::hex_string(&digest), expected);
            assert_eq!(
                verify(
                    iterations(Iterations::MINIMUM),
                    Salt::from(SALT),
                    password(bytes),
                    &digest
                )
                .ok(),
                Some(true)
            );
        }
    }

    #[test]
    fn values_outside_the_module_bounds_cannot_be_built() {
        let minimum = Iterations::MINIMUM;
        assert_eq!(
            Iterations::new(minimum - 1).map_err(|error| *error.current_context()),
            Err(PasswordInputError::TooFewIterations { minimum })
        );
        assert_eq!(iterations(minimum).get().get(), minimum);
        assert_eq!(iterations(u32::MAX).get().get(), u32::MAX);
        assert_eq!(
            Salt::new(&[0; 15])
                .map(|_| ())
                .map_err(|error| *error.current_context()),
            Err(PasswordInputError::ShortSalt { minimum: 16 })
        );
        assert!(Salt::new(&[0; 16]).is_ok());
        assert_eq!(
            Password::new(&[b'p'; 13])
                .map(|_| ())
                .map_err(|error| *error.current_context()),
            Err(PasswordInputError::ShortPassword { minimum: 14 })
        );
        assert!(Password::new(&[b'p'; 14]).is_ok());
        assert!(Password::new(&[b'p'; 128]).is_ok());
        assert_eq!(
            Password::new(&[b'p'; 129])
                .map(|_| ())
                .map_err(|error| *error.current_context()),
            Err(PasswordInputError::LongPassword { maximum: 128 })
        );
    }

    #[test]
    fn debug_forms_never_show_salts_or_passwords() {
        let secret = b"never-shown-secret";
        let shown = format!("{:?} {:?}", Salt::from(SALT), password(secret));
        assert_eq!(shown, "Salt { .. } Password { .. }");
    }

    /// The module's service indicator approves every calculation the boundary can perform, at both
    /// ends of its bounds, whether or not the digest matches.
    #[cfg(feature = "fips")]
    #[test]
    fn the_fips_module_approves_every_calculation_inside_the_bounds() {
        for bytes in [b"fourteen-bytes".as_slice(), [b'p'; 128].as_slice()] {
            let digest = derive(
                iterations(Iterations::MINIMUM),
                Salt::from(SALT),
                password(bytes),
            )
            .assured("the module approves the boundary's minimum calculation");
            assert_eq!(
                verify(
                    iterations(Iterations::MINIMUM),
                    Salt::from(SALT),
                    password(bytes),
                    &digest
                )
                .ok(),
                Some(true)
            );
            assert_eq!(
                verify(
                    iterations(Iterations::MINIMUM),
                    Salt::from(SALT),
                    password(bytes),
                    &[0; 64]
                )
                .ok(),
                Some(false)
            );
        }
    }

    /// The indicator check refuses what the bounds keep out, so a calculation the module does not
    /// approve never yields a result.
    #[cfg(feature = "fips")]
    #[test]
    fn the_fips_indicator_check_refuses_calculations_outside_the_bounds() {
        let count = NonZeroU32::new(Iterations::MINIMUM - 1).assured("999 is positive");
        let minimum = iterations(Iterations::MINIMUM).get();
        for (count, salt, password) in [
            (count, SALT.as_slice(), b"fourteen-bytes".as_slice()),
            (minimum, &SALT[..15], b"fourteen-bytes".as_slice()),
            (minimum, SALT.as_slice(), b"thirteen-byte".as_slice()),
        ] {
            let mut digest = [0; 64];
            let refused = approved(|| {
                aws_lc_rs::pbkdf2::derive(
                    aws_lc_rs::pbkdf2::PBKDF2_HMAC_SHA512,
                    count,
                    salt,
                    password,
                    &mut digest,
                );
            });
            assert_eq!(
                refused.map_err(|error| *error.current_context()),
                Err(PasswordServiceError::NotApproved)
            );
        }
    }
}
