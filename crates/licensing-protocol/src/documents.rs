//! The current signed decision and trust-document payloads.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Exact document fields, typed status, timing, binding and transition payloads.
//! - **Depends on.** Public identities, UTC values, condition values and document signing contracts.
//! - **Must not know.** Runtime policy, graphs, consensus, databases, clocks or HTTP.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use error_stack::Report;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;
use uuid::Uuid;

use crate::{
    conditions::{ActivationKind, OperatingConditions, Quota, UsageConditions},
    document::{
        Document, DocumentError, DocumentLimits, DocumentType, ExternalCustodianDocument,
        SignatureSet,
    },
    keys::{KeyId, PublicKey},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionKind {
    LicenseDecision,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorizationKind {
    WorkingKeyAuthorization,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RevocationKind {
    WorkingKeyRevocation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SuccessionKind {
    RootSuccession,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProofOfLifeKind {
    ProofOfLife,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkingKeyUse {
    Decision,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkingKeyAuthorization {
    pub doc: AuthorizationKind,
    pub protocol: u8,
    pub serial: u64,
    pub issued_at: DateTime<Utc>,
    pub root_epoch: u64,
    pub kid: KeyId,
    pub public_jwk: PublicKey,
    pub uses: Vec<WorkingKeyUse>,
    pub not_before: DateTime<Utc>,
    pub not_after: DateTime<Utc>,
}

impl Document for WorkingKeyAuthorization {
    const TYPE: DocumentType = DocumentType::WorkingKey;
}

impl ExternalCustodianDocument for WorkingKeyAuthorization {}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkingKeyRevocation {
    pub doc: RevocationKind,
    pub protocol: u8,
    pub serial: u64,
    pub issued_at: DateTime<Utc>,
    pub root_epoch: u64,
    pub kid: KeyId,
    pub revoked_at: DateTime<Utc>,
    pub reason: String,
}

impl Document for WorkingKeyRevocation {
    const TYPE: DocumentType = DocumentType::Revocation;
}

impl ExternalCustodianDocument for WorkingKeyRevocation {}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootSuccession {
    pub doc: SuccessionKind,
    pub protocol: u8,
    pub serial: u64,
    pub issued_at: DateTime<Utc>,
    pub from_epoch: u64,
    pub to_epoch: u64,
    pub roots: Vec<PublicKey>,
    pub threshold: std::num::NonZeroUsize,
    pub effective_at: DateTime<Utc>,
}

impl Document for RootSuccession {
    const TYPE: DocumentType = DocumentType::Succession;
}

impl ExternalCustodianDocument for RootSuccession {}

/// A root custodian's dated statement that the custodian still holds a root key (licensing
/// specification §5.5). One root signs it alone, so it never meets a threshold and grants
/// nothing: it is no trust document, and a trust state refuses it among the documents it builds
/// from. It proves only that the named root of the named epoch could sign on `issued_at`, so that
/// a lost key is discovered before a ceremony needs it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProofOfLife {
    pub doc: ProofOfLifeKind,
    pub protocol: u8,
    pub issued_at: DateTime<Utc>,
    /// The epoch whose root set holds the signing root.
    pub root_epoch: u64,
    /// The signing root's key identity.
    pub kid: KeyId,
}

impl Document for ProofOfLife {
    const TYPE: DocumentType = DocumentType::ProofOfLife;
}

impl ExternalCustodianDocument for ProofOfLife {}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootSet {
    pub epoch: u64,
    pub roots: Vec<PublicKey>,
    pub threshold: std::num::NonZeroUsize,
}

/// Anchors are a caller-owned immutable build input, never learned from an unsigned response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmbeddedTrustBundle {
    pub epochs: Vec<RootSet>,
    pub successions: Vec<SignatureSet>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Activation {
    pub activation_id: Uuid,
    pub cluster_uid: Uuid,
    pub cluster_key_kid: KeyId,
    pub generation: u64,
    pub kind: ActivationKind,
    pub created_at: DateTime<Utc>,
    pub ephemeral_expires_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanVersion {
    pub plan_code: String,
    pub version: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct License {
    pub license_id: Uuid,
    pub organization_id: Uuid,
    pub term_starts_at: DateTime<Utc>,
    pub term_ends_at: DateTime<Utc>,
    pub plan: PlanVersion,
    pub assignment_revision: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionStatus {
    Active,
    TermEnded,
    Suspended,
    Revoked,
    Released,
    Transferred,
    Expired,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecisionConditions {
    pub conditions_revision: u64,
    pub usage: UsageConditions,
    pub operating: OperatingConditions,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecisionTiming {
    pub refresh_after: DateTime<Utc>,
    pub overdue_at: DateTime<Utc>,
    pub valid_until: Option<DateTime<Utc>>,
    pub term_ends_at: DateTime<Utc>,
    pub ephemeral_expires_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TransitionTrigger {
    Decision { decision_id: Uuid },
    Tick { decision_id: Uuid },
    Release { request_id: Uuid },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransitionReason {
    PlanChanged,
    TermEnded,
    Suspended,
    Revoked,
    Released,
    Transferred,
    OfflineLapse,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AffectedQuota {
    pub condition: String,
    pub previous: Quota,
    pub target: Quota,
    pub usage: u64,
}

/// A capability a transition keeps permitted after a change removed it. A removed capability was
/// enabled and its target is disabled, so the entry names only its condition.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AffectedCapability {
    pub condition: String,
}

/// What one transition keeps: the quotas a change reduced below their usage, or the capabilities it
/// removed. One transition covers conditions of one kind, so one grace sets its one deadline. The
/// signed form is the list of entries, and an entry's fields say its kind: a list that mixes the
/// two kinds matches neither and is refused.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum AffectedConditions {
    Quotas(Vec<AffectedQuota>),
    Capabilities(Vec<AffectedCapability>),
}

impl AffectedConditions {
    pub fn is_empty(&self) -> bool {
        match self {
            Self::Quotas(quotas) => quotas.is_empty(),
            Self::Capabilities(capabilities) => capabilities.is_empty(),
        }
    }

    /// Whether the transition keeps the capability `name`. A transition names each capability at
    /// most once, and only catalog capabilities, so the scan is bounded by the catalog.
    pub fn keeps_capability(&self, name: &str) -> bool {
        match self {
            Self::Quotas(_) => false,
            Self::Capabilities(capabilities) => capabilities
                .iter()
                .any(|capability| capability.condition == name),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Transition {
    pub transition_id: Uuid,
    pub from_conditions_revision: u64,
    pub to_conditions_revision: u64,
    pub started_at: DateTime<Utc>,
    pub deadline: DateTime<Utc>,
    pub trigger: TransitionTrigger,
    pub reason: TransitionReason,
    pub affected: AffectedConditions,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Notice {
    pub code: String,
    pub params: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Decision {
    pub doc: DecisionKind,
    pub protocol: u8,
    pub decision_id: Uuid,
    pub decision_revision: u64,
    pub issued_at: DateTime<Utc>,
    pub service: Url,
    pub activation: Activation,
    pub license: License,
    pub status: DecisionStatus,
    pub conditions: DecisionConditions,
    pub timing: DecisionTiming,
    pub transitions: Vec<Transition>,
    pub notices: Vec<Notice>,
    pub in_reply_to: Uuid,
}

impl Document for Decision {
    const TYPE: DocumentType = DocumentType::Decision;
}

/// Trust response members retain their exact original signed form. Each member is a root-signed
/// signature set; its document type is established only by signature verification.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustDocuments {
    pub documents: Vec<SignedTrustDocument>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SignedTrustDocument {
    Compact(String),
    Signatures(SignatureSet),
}

impl SignedTrustDocument {
    pub(crate) fn check_bounds(
        &self,
        limits: DocumentLimits,
    ) -> Result<usize, Report<DocumentError>> {
        match self {
            Self::Compact(compact) => crate::document::admit_bytes(0, compact.len(), limits.bytes),
            Self::Signatures(set) => set.check_bounds(limits),
        }
    }

    pub fn signature_set(
        &self,
        limits: DocumentLimits,
    ) -> Result<SignatureSet, Report<DocumentError>> {
        self.check_bounds(limits)?;
        let set = match self {
            Self::Compact(compact) => SignatureSet {
                signatures: vec![compact.clone()],
            },
            Self::Signatures(set) => set.clone(),
        };
        Ok(set)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecisionResponse {
    pub decision: String,
    pub trust: TrustDocuments,
    pub server_time: DateTime<Utc>,
}

/// The trust bundle a licensing service publishes (licensing specification §5.4, §9.4): the root
/// sets of its trust state and every signed trust document that state verified, each in its exact
/// original signed form. Only the signed members are authoritative: a receiver verifies them
/// against its own embedded bundle, never trusts `epochs`, and learns no anchor from them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustBundleResponse {
    pub epochs: Vec<RootSet>,
    pub successions: Vec<SignedTrustDocument>,
    pub authorizations: Vec<SignedTrustDocument>,
    pub revocations: Vec<SignedTrustDocument>,
}

impl TrustBundleResponse {
    /// The signed members, successions first, as the trust documents a receiver verifies against
    /// its own embedded bundle.
    pub fn documents(&self) -> TrustDocuments {
        let mut documents = Vec::new();
        documents.extend(self.successions.iter().cloned());
        documents.extend(self.authorizations.iter().cloned());
        documents.extend(self.revocations.iter().cloned());
        TrustDocuments { documents }
    }
}
