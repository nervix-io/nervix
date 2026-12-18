//! The node's local storage key provider.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The operator's key document, its secrets and generations, the replacement rules,
//!   the derivation input, the metadata authority, configuration identities, the provider
//!   contract, the coherent view a node publishes, and the offline provisioning of the metadata
//!   secret wrapped under an authority.
//! - **Depends on.** The `nervix-crypto` boundary, serde_json, base64, Tokio's filesystem and
//!   primitive publication. Offline remote provisioning also uses Nervix DNS, outbound TLS and
//!   the remote authority's maintained clients.
//! - **Must not know.** Stored layouts, Models, licensing, metrics, logs or file notifications.
//!
//! No secret this crate holds is persisted: every secret comes from the document's sources each
//! time a node starts, and is cleared from memory when the last view holding it is dropped.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the local storage key provider")
)]

pub mod derivation;
pub mod document;
pub mod identity;
pub mod keyset;
pub mod loader;
pub mod metadata;
pub mod names;
pub mod provider;
pub mod provisioning;
pub mod secrets;

pub use derivation::{KeyKind, Purpose, Selector, SelectorComponent, SelectorError, SelectorValue};
pub use document::{DocumentError, DocumentLimits};
pub use identity::ConfigurationIdentity;
pub use keyset::{KeyLease, KeySet, ProviderState, StorageKeys, Summary};
pub use loader::{
    CheckOutcome, KeySource, Loader, ReloadApplied, ReloadCandidate, ReloadRefusal,
    ReplacementFailure,
};
pub use metadata::{LookupToken, MetadataAuthority, ObjectId};
pub use names::Name;
pub use provider::{
    GeneratedDataKey, KeyError, KeyProvider, KeySelection, Subject, Unavailability, WrappedDataKey,
};

#[cfg(all(test, not(feature = "shuttle")))]
mod tests;

#[cfg(all(test, not(feature = "shuttle")))]
mod property_tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
