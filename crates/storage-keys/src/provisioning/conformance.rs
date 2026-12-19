//! The conformance suite every wrapping authority runs: wrapping returns exactly the secret it was
//! given, every generation is fresh, the wrapped form shows nothing of the secret, what another key
//! wrapped and an altered wrapped secret are refused with their typed refusal, and the documents
//! the authority wraps encode, open, rewrap and refuse a change exactly as the operations promise.
//!
//! Layer: test harness.
//! - **Owns.** The suite's checks, the failure each reports and the fixture an authority supplies.
//! - **Depends on.** The authority contract, the wrapped document and its operations, and the
//!   crypto boundary's randomness.
//! - **Must not know.** Any particular authority, its service or a test framework.
//!
//! A crate that implements an authority enables the `conformance` feature for its tests, supplies a
//! [`Fixture`] with two of its keys and asserts that [`run`] returns `Ok`. Product builds never
//! enable the feature.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "the conformance suite runs only in authorities' tests"
    )
)]

use std::future::Future;

use base64::Engine as _;
use error_stack::{Report, Result};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::secret::SecretBytes;
use thiserror::Error;

use super::{
    authority::{AuthorityError, WrappingAuthority},
    operation::ProvisioningError,
    wrapped::{Association, MAX_WRAPPED_SECRET_BYTES, WrappedMetadata, WrappedSecret},
};
use crate::{names::Name, secrets::SECRET_LEN};

/// The scope every check wraps for.
const SCOPE: &str = "conformance";

/// The keys of one authority kind a run exercises.
pub trait Fixture: Sync {
    type Authority: WrappingAuthority;

    /// A key of the kind, which the checks wrap under.
    fn authority(&self) -> impl Future<Output = Self::Authority> + Send;

    /// Another key of the same kind, which did not wrap what [`Fixture::authority`] wrapped.
    fn other_authority(&self) -> impl Future<Output = Self::Authority> + Send;
}

/// The check that found an authority wanting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "snake_case")]
pub enum Check {
    /// Wrapping a secret and opening it returns exactly that secret.
    RoundTrip,
    /// A generated secret opens, and two generations differ.
    Generation,
    /// The wrapped form shows neither the secret's bytes nor its base64 text.
    Concealment,
    /// What another key of the kind wrapped does not open.
    OtherKey,
    /// An altered wrapped secret does not open.
    Alteration,
    /// The authority's documents encode, open, rewrap and refuse a change as promised.
    Documents,
}

/// Why an authority does not conform.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ConformanceFailure {
    #[error("{check}: the authority refused an operation the check needs")]
    Refused { check: Check },
    #[error("{check}: opening returned another secret than the one wrapped")]
    WrongSecret { check: Check },
    #[error("generation: two generations returned the same secret")]
    RepeatedSecret,
    #[error("{check}: the wrapped form shows the secret")]
    SecretShown { check: Check },
    #[error("other_key: another key of the kind opened what the first key wrapped")]
    OtherKeyOpened,
    #[error(
        "other_key: another key refused what the first key wrapped with {refusal}, not as \
         unopenable"
    )]
    OtherKeyRefusedWrongly { refusal: AuthorityError },
    #[error("alteration: an altered wrapped secret opened")]
    AlteredOpened,
    #[error(
        "alteration: an altered wrapped secret was refused with {refusal}, not as unopenable or \
         malformed"
    )]
    AlteredRefusedWrongly { refusal: AuthorityError },
    #[error("documents: a document did not decode to itself")]
    DocumentChangedByEncoding,
    #[error("documents: rewrapping changed the secret or the scope")]
    RewrapChangedSecret,
    #[error("documents: a document whose {change} was changed opened")]
    ChangedDocumentOpened { change: &'static str },
    #[error("documents: a document whose {change} was changed was refused for another reason")]
    ChangedDocumentRefusedWrongly { change: &'static str },
}

fn scope() -> Name {
    Name::new(SCOPE).assured("the suite's scope is a valid name")
}

fn equal(left: &SecretBytes<SECRET_LEN>, right: &SecretBytes<SECRET_LEN>) -> bool {
    left.constant_time_eq(right)
}

/// Whether `wrapped` shows `secret`: its 32 bytes, or their standard base64 text.
fn shows(wrapped: &WrappedSecret, secret: &SecretBytes<SECRET_LEN>) -> bool {
    let bytes = wrapped.as_bytes();
    let text = base64::engine::general_purpose::STANDARD.encode(secret.expose());
    bytes
        .windows(SECRET_LEN)
        .any(|window| window == secret.expose())
        || bytes
            .windows(text.len())
            .any(|window| window == text.as_bytes())
}

/// Run every check against the fixture's keys.
pub async fn run<F: Fixture>(fixture: &F) -> Result<(), ConformanceFailure> {
    let authority = fixture.authority().await;
    let other = fixture.other_authority().await;
    round_trip(&authority).await?;
    generation(&authority).await?;
    other_key(&authority, &other).await?;
    alteration(&authority).await?;
    documents(&authority, &other).await
}

fn refused<C: error_stack::Context>(
    check: Check,
) -> impl FnOnce(Report<C>) -> Report<ConformanceFailure> {
    move |report| report.change_context(ConformanceFailure::Refused { check })
}

async fn round_trip<A: WrappingAuthority>(authority: &A) -> Result<(), ConformanceFailure> {
    let association = Association::new(scope(), authority.record());
    let secret = SecretBytes::random();
    let wrapped = authority
        .wrap(&secret, &association)
        .await
        .map_err(refused(Check::RoundTrip))?;
    if shows(&wrapped, &secret) {
        return Err(Report::new(ConformanceFailure::SecretShown {
            check: Check::Concealment,
        }));
    }
    let opened = authority
        .unwrap(&wrapped, &association)
        .await
        .map_err(refused(Check::RoundTrip))?;
    if !equal(&opened, &secret) {
        return Err(Report::new(ConformanceFailure::WrongSecret {
            check: Check::RoundTrip,
        }));
    }
    Ok(())
}

async fn generation<A: WrappingAuthority>(authority: &A) -> Result<(), ConformanceFailure> {
    let association = Association::new(scope(), authority.record());
    let first = authority
        .generate(&association)
        .await
        .map_err(refused(Check::Generation))?;
    let second = authority
        .generate(&association)
        .await
        .map_err(refused(Check::Generation))?;
    if equal(&first.secret, &second.secret) {
        return Err(Report::new(ConformanceFailure::RepeatedSecret));
    }
    for generated in [&first, &second] {
        if shows(&generated.wrapped, &generated.secret) {
            return Err(Report::new(ConformanceFailure::SecretShown {
                check: Check::Generation,
            }));
        }
        let opened = authority
            .unwrap(&generated.wrapped, &association)
            .await
            .map_err(refused(Check::Generation))?;
        if !equal(&opened, &generated.secret) {
            return Err(Report::new(ConformanceFailure::WrongSecret {
                check: Check::Generation,
            }));
        }
    }
    Ok(())
}

async fn other_key<A: WrappingAuthority>(
    authority: &A,
    other: &A,
) -> Result<(), ConformanceFailure> {
    let association = Association::new(scope(), authority.record());
    let wrapped = authority
        .wrap(&SecretBytes::random(), &association)
        .await
        .map_err(refused(Check::OtherKey))?;
    match other.unwrap(&wrapped, &association).await {
        Ok(_) => Err(Report::new(ConformanceFailure::OtherKeyOpened)),
        Err(report) => match *report.current_context() {
            AuthorityError::DidNotOpen => Ok(()),
            refusal => {
                Err(report.change_context(ConformanceFailure::OtherKeyRefusedWrongly { refusal }))
            }
        },
    }
}

/// The wrapped forms that differ from `wrapped` by one changed, removed or added byte.
fn alterations(wrapped: &WrappedSecret) -> Vec<Vec<u8>> {
    let bytes = wrapped.as_bytes();
    let last = bytes
        .len()
        .checked_sub(1)
        .assured("a wrapped secret holds at least one byte");
    let mut altered = Vec::new();
    for index in [0, last] {
        let mut flipped = bytes.to_vec();
        if let Some(byte) = flipped.get_mut(index) {
            *byte ^= 0x01;
        }
        altered.push(flipped);
    }
    if last > 0 {
        altered.push(bytes[..last].to_vec());
    }
    if bytes.len() < MAX_WRAPPED_SECRET_BYTES {
        let mut extended = bytes.to_vec();
        extended.push(0);
        altered.push(extended);
    }
    altered
}

async fn alteration<A: WrappingAuthority>(authority: &A) -> Result<(), ConformanceFailure> {
    let association = Association::new(scope(), authority.record());
    let wrapped = authority
        .wrap(&SecretBytes::random(), &association)
        .await
        .map_err(refused(Check::Alteration))?;
    for altered in alterations(&wrapped) {
        let altered = WrappedSecret::new(altered)
            .assured("an alteration keeps a wrapped secret within its 1 to 8192-byte bound");
        match authority.unwrap(&altered, &association).await {
            Ok(_) => return Err(Report::new(ConformanceFailure::AlteredOpened)),
            Err(report) => match *report.current_context() {
                AuthorityError::DidNotOpen | AuthorityError::MalformedWrappedSecret { .. } => {}
                refusal @ (AuthorityError::Unavailable { .. } | AuthorityError::Unverified) => {
                    return Err(report
                        .change_context(ConformanceFailure::AlteredRefusedWrongly { refusal }));
                }
            },
        }
    }
    Ok(())
}

/// Refuse `document`, whose `change` was made after it was wrapped: through its binding, or
/// through its authority when the authority binds what changed itself.
async fn changed_document_is_refused<A: WrappingAuthority>(
    document: &WrappedMetadata,
    authority: &A,
    change: &'static str,
) -> Result<(), ConformanceFailure> {
    let Err(report) = document.open(authority).await else {
        return Err(Report::new(ConformanceFailure::ChangedDocumentOpened {
            change,
        }));
    };
    match report.current_context() {
        ProvisioningError::BindingMismatch { .. } | ProvisioningError::Open { .. } => Ok(()),
        _ => {
            Err(report.change_context(ConformanceFailure::ChangedDocumentRefusedWrongly { change }))
        }
    }
}

async fn documents<A: WrappingAuthority>(
    authority: &A,
    other: &A,
) -> Result<(), ConformanceFailure> {
    let document = WrappedMetadata::generate(scope(), authority)
        .await
        .map_err(refused(Check::Documents))?;
    let decoded = WrappedMetadata::parse(&document.encode()).map_err(refused(Check::Documents))?;
    if decoded != document {
        return Err(Report::new(ConformanceFailure::DocumentChangedByEncoding));
    }
    let secret = document
        .open(authority)
        .await
        .map_err(refused(Check::Documents))?;
    let rewrapped = document
        .rewrap(authority, other)
        .await
        .map_err(refused(Check::Documents))?;
    let moved = rewrapped
        .open(other)
        .await
        .map_err(refused(Check::Documents))?;
    if !equal(&moved, &secret) || rewrapped.association().scope() != document.association().scope()
    {
        return Err(Report::new(ConformanceFailure::RewrapChangedSecret));
    }

    let rescoped = WrappedMetadata::new(
        Association::new(
            Name::new("conformance-elsewhere").assured("a valid name"),
            document.association().authority().clone(),
        ),
        document.wrapped().clone(),
        document.binding(),
    );
    changed_document_is_refused(&rescoped, authority, "scope").await?;

    let exchanged_source = WrappedMetadata::generate(scope(), authority)
        .await
        .map_err(refused(Check::Documents))?;
    let exchanged = WrappedMetadata::new(
        document.association().clone(),
        exchanged_source.wrapped().clone(),
        document.binding(),
    );
    changed_document_is_refused(&exchanged, authority, "wrapped secret").await
}
