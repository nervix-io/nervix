//! Shared licensing activation, quota and capability vocabulary.
//!
//! Layer: vocabulary.
//! - **Owns.** Activation kinds, quota values and their reduction arithmetic, capability names,
//!   decision rejections and service refusal codes.
//! - **Depends on.** Serialization and primitive value types.
//! - **Must not know.** Policies, cryptography, Models, consensus or network I/O.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns shared licensing words")
)]

mod problem;
pub use problem::ProblemCode;

mod decision;
pub use decision::{BindingField, DecisionRejection, RevisionField, TimingField};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

/// The lifetime class of an activation, shared by statements and signed documents.
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ActivationKind {
    Persistent,
    Ephemeral,
}

#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Quota {
    Bounded { value: u64 },
    Unlimited,
}

/// The catalog capabilities: features a license switches on, each enabled or disabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CapabilityName {
    /// Changes nothing. A license enables it so that a cluster shows a verified decision reached it.
    Dummy,
    /// Permits Nervix to protect the state it stores and to read protected state back.
    StorageEncryption,
    /// Permits storage encryption to keep its wrapping keys in one external key provider. It is an
    /// add-on beside `StorageEncryption`, and a license grants each provider on its own.
    ExternalKeyProvider(ExternalKeyProvider),
    /// Permits Nervix to collect audit events and read retained audit history directly.
    AuditLog,
    /// Permits Nervix to stream copies of audit events to external destinations beside `AuditLog`.
    AuditLogStreaming,
}

/// An external service that holds the wrapping keys of protected state. A license grants the use
/// of each one on its own, as an add-on beside `storage.encryption`; a node's own local keys need
/// no add-on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ExternalKeyProvider {
    /// HashiCorp Vault.
    Vault,
    /// AWS Key Management Service.
    AwsKms,
    /// Google Cloud Key Management Service.
    GoogleKms,
    /// Azure Key Vault.
    AzureKeyVault,
}

impl ExternalKeyProvider {
    pub const ALL: [Self; 4] = [
        Self::Vault,
        Self::AwsKms,
        Self::GoogleKms,
        Self::AzureKeyVault,
    ];

    /// The add-on capability that grants this provider.
    pub const fn capability(self) -> CapabilityName {
        CapabilityName::ExternalKeyProvider(self)
    }
}

impl CapabilityName {
    pub const ALL: [Self; 8] = [
        Self::Dummy,
        Self::StorageEncryption,
        Self::ExternalKeyProvider(ExternalKeyProvider::Vault),
        Self::ExternalKeyProvider(ExternalKeyProvider::AwsKms),
        Self::ExternalKeyProvider(ExternalKeyProvider::GoogleKms),
        Self::ExternalKeyProvider(ExternalKeyProvider::AzureKeyVault),
        Self::AuditLog,
        Self::AuditLogStreaming,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dummy => "licensing.dummy",
            Self::StorageEncryption => "storage.encryption",
            Self::ExternalKeyProvider(ExternalKeyProvider::Vault) => "storage.encryption.vault",
            Self::ExternalKeyProvider(ExternalKeyProvider::AwsKms) => "storage.encryption.aws_kms",
            Self::ExternalKeyProvider(ExternalKeyProvider::GoogleKms) => {
                "storage.encryption.google_kms"
            }
            Self::ExternalKeyProvider(ExternalKeyProvider::AzureKeyVault) => {
                "storage.encryption.azure_key_vault"
            }
            Self::AuditLog => "audit.log",
            Self::AuditLogStreaming => "audit.log.streaming",
        }
    }
}

impl Quota {
    /// The quota's kind under its declared name, the one its serialized `kind` tag carries.
    pub const fn kind_name(self) -> &'static str {
        match self {
            Self::Bounded { .. } => "bounded",
            Self::Unlimited => "unlimited",
        }
    }

    /// The most usage a bounded quota admits; an unlimited quota has no bound.
    pub const fn bound(self) -> Option<u64> {
        match self {
            Self::Bounded { value } => Some(value),
            Self::Unlimited => None,
        }
    }

    pub const fn admits(self, usage: u64) -> bool {
        match self {
            Self::Unlimited => true,
            Self::Bounded { value } => usage <= value,
        }
    }

    pub const fn is_reduction_from(self, previous: Self) -> bool {
        match (previous, self) {
            (Self::Unlimited, Self::Bounded { .. }) => true,
            (Self::Bounded { value: previous }, Self::Bounded { value }) => value < previous,
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_quota_names_its_kind_and_its_bound() {
        let bounded = Quota::Bounded { value: 5 };
        assert_eq!((bounded.kind_name(), bounded.bound()), ("bounded", Some(5)));
        assert_eq!(
            (Quota::Unlimited.kind_name(), Quota::Unlimited.bound()),
            ("unlimited", None)
        );
    }

    #[test]
    fn every_capability_name_is_its_catalog_spelling() {
        let spellings: Vec<&str> = CapabilityName::ALL
            .into_iter()
            .map(CapabilityName::as_str)
            .collect();
        assert_eq!(
            spellings,
            [
                "licensing.dummy",
                "storage.encryption",
                "storage.encryption.vault",
                "storage.encryption.aws_kms",
                "storage.encryption.google_kms",
                "storage.encryption.azure_key_vault",
                "audit.log",
                "audit.log.streaming",
            ]
        );
        assert!(
            CapabilityName::ALL.is_sorted(),
            "the catalog order is the order capability names compare in"
        );
    }

    #[test]
    fn each_external_key_provider_is_granted_by_a_capability_of_its_own() {
        let granting: Vec<CapabilityName> = ExternalKeyProvider::ALL
            .into_iter()
            .map(ExternalKeyProvider::capability)
            .collect();
        assert_eq!(
            granting.as_slice(),
            &CapabilityName::ALL[2..6],
            "the providers' capabilities follow storage.encryption in the catalog, one each"
        );
        for provider in ExternalKeyProvider::ALL {
            assert_eq!(
                provider.capability(),
                CapabilityName::ExternalKeyProvider(provider)
            );
            assert!(
                provider
                    .capability()
                    .as_str()
                    .starts_with("storage.encryption."),
                "{provider:?} is an add-on of storage.encryption"
            );
        }
    }

    #[test]
    fn audit_log_capabilities_follow_their_catalog_spelling() {
        assert_eq!(
            &CapabilityName::ALL[6..],
            &[CapabilityName::AuditLog, CapabilityName::AuditLogStreaming]
        );
        assert_eq!(CapabilityName::AuditLog.as_str(), "audit.log");
        assert_eq!(
            CapabilityName::AuditLogStreaming.as_str(),
            "audit.log.streaming"
        );
        assert!(
            CapabilityName::AuditLogStreaming
                .as_str()
                .starts_with("audit.log."),
            "audit.log.streaming is an add-on of audit.log"
        );
    }
}
