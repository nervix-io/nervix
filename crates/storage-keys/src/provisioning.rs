//! Offline provisioning of the metadata secret: generating a fresh one, wrapping an existing one
//! and rewrapping it under another authority, each into one bounded wrapped document bound to its
//! deployment's scope, the authority that wrapped it and that authority's algorithm.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The wrapping-authority contract and the authorities this build supports, the
//!   providers configuration, the wrapped metadata document and its binding, the generate, wrap,
//!   open and rewrap operations, publishing a document safely and the conformance suite every
//!   authority runs.
//! - **Depends on.** The crypto boundary's randomness, key wrapping, derivation, digests and
//!   fixed-width secrets, validated names, bounded reads, serde_json, base64, the Nervix outbound
//!   network policy the remote authorities use, and the AWS SDK's KMS client.
//! - **Must not know.** Nodes, sessions, licensing, saved state, command lines or runtime policy.
//!
//! Nothing here needs a node, a cluster session, an activation or a license. An authority sees the
//! 32-byte secret only to wrap it and returns it only to the operation that opens or rewraps it;
//! no operation writes it, and a published document holds only its wrapped form and a binding
//! derived from it.

pub mod authority;
pub mod aws_kms;
pub mod azure;
pub mod config;
#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
pub mod google_cloud_kms;
pub mod local;
pub mod operation;
pub mod output;
mod outward;
pub mod vault;
pub mod wrapped;

pub use authority::{Authority, AuthorityError, GeneratedSecret, WrappingAuthority};
pub use aws_kms::{AwsKmsAuthority, AwsKmsProvider};
pub use config::{
    ConfigLocation, LookupError, ProviderDeclaration, ProvidersConfig, ProvidersConfigError,
    VaultRefusal,
};
pub use google_cloud_kms::{CryptoKeyName, GoogleCloudKmsAuthority, GoogleCloudKmsDeclaration};
pub use local::LocalAuthority;
pub use operation::{Provisioner, ProvisioningError, read_secret_file};
pub use output::{Existing, Output, OutputError};
pub use outward::Outward;
pub use vault::{
    VaultAddress, VaultAuthority, VaultDeclaration, VaultNamespace, VaultPath, VaultSetupError,
};
pub use wrapped::{
    Association, AuthorityKind, AuthorityRecord, AwsKmsAlgorithm, Binding, GoogleAlgorithm, KeyArn,
    KeyArnError, KeyVersion, KeyVersionError, LocalAlgorithm, MAX_KEY_ARN_BYTES, VaultAlgorithm,
    WrappedMetadata, WrappedMetadataError, WrappedSecret, WrappedSecretError,
};

#[cfg(all(test, not(feature = "shuttle")))]
mod property_tests;

#[cfg(all(test, not(feature = "shuttle")))]
mod tests;
