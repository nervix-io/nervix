//! Pure derivation of the current cluster licensing policy.
//!
//! Layer: decisions.
//! - **Owns.** Free conditions and permission queries from a coherent committed observation.
//! - **Depends on.** Public identity/record facts, the shared condition catalog and capability names.
//! - **Must not know.** Publication, locks, async tasks, clocks, metrics or service connectivity.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns pure licensing decisions")
)]

use std::collections::BTreeMap;

use meticulous::ResultExt as _;
use nervix_consensus::LicensingSnapshot;
use nervix_licensing_protocol::conditions::{Capability, FREE_POLICY, UsageConditions};
use nervix_licensing_vocabulary::{CapabilityName, ExternalKeyProvider};
pub use nervix_models::{AuditLogUse, CapabilityVerdict};
use nervix_models::{LicensingStopReason, Timestamp, effective_capability_grace};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LicensingPolicy {
    pub snapshot: LicensingSnapshot,
    pub conditions: UsageConditions,
    pub state: PolicyState,
    /// For each catalog capability a committed transition keeps after its removal at committed
    /// licensing time, when the latest such grace ends. Evaluated with the cut, so a capability
    /// verdict reads it without allocating.
    pub capability_grants: BTreeMap<CapabilityName, Timestamp>,
}

/// The revision must travel with identity/record: separate observations could mix cuts.
pub fn evaluate_policy(snapshot: LicensingSnapshot) -> LicensingPolicy {
    let mut policy = LicensingPolicy {
        snapshot,
        conditions: FREE_POLICY.usage(),
        state: PolicyState::Free,
        capability_grants: BTreeMap::new(),
    };
    if let Some(initialized) = &policy.snapshot.initialized
        && let nervix_consensus::LicensingMode::Activated(_) = &initialized.record.mode
    {
        match &initialized.verification {
            Some(Ok(verified)) => {
                let decision = &verified.decision;
                let now = initialized.record.licensing_time.into_datetime();
                policy.conditions = if now >= decision.timing.term_ends_at
                    || decision.status
                        != nervix_licensing_protocol::documents::DecisionStatus::Active
                {
                    FREE_POLICY.usage()
                } else {
                    decision.conditions.usage.clone()
                };
                policy.state = if decision
                    .timing
                    .valid_until
                    .is_some_and(|until| now >= until)
                {
                    PolicyState::Lapsed
                } else if now >= decision.timing.overdue_at {
                    PolicyState::LicensedOverdue
                } else if now >= decision.timing.refresh_after {
                    PolicyState::LicensedDue
                } else {
                    PolicyState::LicensedFresh
                };
            }
            Some(Err(_)) | None => policy.state = PolicyState::Degraded,
        }
        // The stop gate derives from the committed binding alone, so it holds whatever the
        // decision's verification: an ephemeral cluster never falls back to the free policy.
        // Its activation has ended, and every capability ends with it.
        if let Some(reason) = initialized.record.processing_stop() {
            policy.state = PolicyState::Stopped { reason };
            policy.conditions = FREE_POLICY.usage();
        }
    }
    if let Some(initialized) = &policy.snapshot.initialized
        && matches!(
            initialized.record.mode,
            nervix_consensus::LicensingMode::Released(_)
        )
    {
        policy.state = PolicyState::Releasing;
    }
    policy.capability_grants = policy.active_capability_grants();
    policy
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyState {
    Free,
    LicensedFresh,
    LicensedDue,
    LicensedOverdue,
    Lapsed,
    /// The licensing stop gate is closed: processing stops and no domain may start.
    Stopped {
        reason: LicensingStopReason,
    },
    Degraded,
    Releasing,
}

pub fn next_deadline(policy: &LicensingPolicy) -> Option<Timestamp> {
    let initialized = policy.snapshot.initialized.as_ref()?;
    let time = initialized.record.licensing_time;
    if let nervix_consensus::LicensingMode::Released(release) = &initialized.record.mode {
        return release
            .transitions
            .values()
            .iter()
            .map(|transition| {
                Timestamp::try_from(transition.deadline)
                    .assured("committed grant deadline fits Timestamp")
            })
            .filter(|at| *at > time)
            .min();
    }
    let binding_expiry = match &initialized.record.mode {
        nervix_consensus::LicensingMode::Activated(activation) => {
            activation.binding.ephemeral_expires_at
        }
        nervix_consensus::LicensingMode::Free { .. }
        | nervix_consensus::LicensingMode::Released(_) => None,
    };
    let signed = match &initialized.verification {
        Some(Ok(verified)) => {
            let timing = &verified.decision.timing;
            [
                Some(timing.refresh_after),
                Some(timing.overdue_at),
                timing.valid_until,
                Some(timing.term_ends_at),
            ]
            .map(|at| {
                at.map(|at| {
                    Timestamp::try_from(at)
                        .assured("verification admitted the timestamp coordinate")
                })
            })
        }
        _ => [None; 4],
    };
    // A grace period's end is committed on time, so its owner sees the grace end.
    let grace = policy
        .transitions()
        .into_iter()
        .map(|(_, until, _)| until)
        .filter(|until| *until > time)
        .min();
    // The licensing stop is forced a fixed time after the expiry, in committed licensing time, so
    // licensing time is committed at that instant for the stop's owner to see it pass.
    let forced_stop = match binding_expiry {
        Some(expiry) => expiry
            .checked_add(nervix_models::LICENSING_STOP_ENFORCE_AFTER)
            .ok(),
        None => None,
    };
    signed
        .into_iter()
        .flatten()
        .chain(binding_expiry)
        .chain(forced_stop)
        .chain(grace)
        .filter(|at| *at > time)
        .min()
}

impl LicensingPolicy {
    /// The policy state under its declared name, which `DESCRIBE LICENSE` reports as `policy` and
    /// the licensing metrics as their `state` label.
    pub fn state_name(&self) -> &'static str {
        match self.state {
            PolicyState::Free => "free",
            PolicyState::LicensedFresh => "licensed_fresh",
            PolicyState::LicensedDue => "licensed_due",
            PolicyState::LicensedOverdue => "licensed_overdue",
            PolicyState::Lapsed => "lapsed",
            PolicyState::Stopped { .. } => "stopped",
            PolicyState::Degraded => "degraded",
            PolicyState::Releasing => "releasing",
        }
    }

    /// The capability's state for its owner: enabled by the conditions in force, permitted until
    /// the grace of its removal ends, or disabled.
    pub fn capability(&self, name: CapabilityName) -> CapabilityVerdict {
        let state = self.conditions.capability(name.as_str()).verified(
            "the embedded free policy holds known values, and verification refuses an extension \
             value for a catalog name",
        );
        CapabilityVerdict::from_state(
            state == Capability::Enabled,
            self.capability_grants.get(&name).copied(),
        )
    }

    /// When the grace of each catalog capability a committed transition keeps at committed
    /// licensing time ends: the latest effective deadline of the transitions that keep it, once
    /// they started and while they last. A closed stop gate ends every grace.
    fn active_capability_grants(&self) -> BTreeMap<CapabilityName, Timestamp> {
        let mut grants = BTreeMap::new();
        let Some(initialized) = &self.snapshot.initialized else {
            return grants;
        };
        let stopped = self.processing_stop().is_some();
        let now = initialized.record.licensing_time;
        let ephemeral_expires_at = match &initialized.record.mode {
            nervix_consensus::LicensingMode::Activated(activation) => {
                activation.binding.ephemeral_expires_at
            }
            nervix_consensus::LicensingMode::Free { .. }
            | nervix_consensus::LicensingMode::Released(_) => None,
        };
        for (transition, until, _) in self.transitions() {
            let started_at = Timestamp::try_from(transition.started_at)
                .assured("committed transition start fits Timestamp");
            let Some(effective_until) =
                effective_capability_grace(started_at, until, ephemeral_expires_at, now, stopped)
            else {
                continue;
            };
            for name in CapabilityName::ALL {
                if !transition.affected.keeps_capability(name.as_str()) {
                    continue;
                }
                let latest = match grants.get(&name) {
                    Some(earlier) => effective_until.max(*earlier),
                    None => effective_until,
                };
                grants.insert(name, latest);
            }
        }
        grants
    }

    pub fn processing_stop(&self) -> Option<LicensingStopReason> {
        match self.state {
            PolicyState::Stopped { reason } => Some(reason),
            _ => None,
        }
    }
}

/// The kind of provider that holds a wrapping key a storage encryption use needs: the node's own
/// local keys, which need only `storage.encryption`, or an external provider, which also needs its
/// own add-on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyProviderKind {
    Local,
    External(ExternalKeyProvider),
}

/// One use of storage encryption, by the kinds of key provider it needs. A read needs the provider
/// that protected the state it opens, which may be a historical one no longer selected; a write
/// needs the provider the selection names now; and every use needs the provider of the metadata
/// secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageEncryptionUse {
    /// Opens protected state.
    Read {
        /// The provider whose key protected the state.
        protected_by: KeyProviderKind,
        /// The provider of the metadata secret.
        metadata: KeyProviderKind,
    },
    /// Protects new state.
    Write {
        /// The provider the selection names for new state.
        selected: KeyProviderKind,
        /// The provider of the metadata secret.
        metadata: KeyProviderKind,
    },
    /// Replaces protected state: it reads the previous value and protects the new one.
    Update {
        /// The provider whose key protected the previous value.
        protected_by: KeyProviderKind,
        /// The provider the selection names for the new value.
        selected: KeyProviderKind,
        /// The provider of the metadata secret.
        metadata: KeyProviderKind,
    },
}

impl LicensingPolicy {
    /// The verdict of one storage encryption use, judged with this one cut: `storage.encryption`
    /// together with the add-on of each external provider the use needs keys from. The use is
    /// disabled when one of them is disabled, permitted until the earliest deadline among those a
    /// removal grace keeps, and enabled otherwise. A provider the use needs twice counts once, the
    /// node's local keys need no add-on, and a grant supplies no key.
    pub fn storage_encryption(&self, used: StorageEncryptionUse) -> CapabilityVerdict {
        let base = self.capability(CapabilityName::StorageEncryption);
        match used {
            StorageEncryptionUse::Read {
                protected_by,
                metadata,
            } => base
                .and(self.key_provider(protected_by))
                .and(self.key_provider(metadata)),
            StorageEncryptionUse::Write { selected, metadata } => base
                .and(self.key_provider(selected))
                .and(self.key_provider(metadata)),
            StorageEncryptionUse::Update {
                protected_by,
                selected,
                metadata,
            } => base
                .and(self.key_provider(protected_by))
                .and(self.key_provider(selected))
                .and(self.key_provider(metadata)),
        }
    }

    /// The verdict of the add-on keys from `kind` need: the node's local keys need none.
    fn key_provider(&self, kind: KeyProviderKind) -> CapabilityVerdict {
        match kind {
            KeyProviderKind::Local => CapabilityVerdict::Enabled,
            KeyProviderKind::External(provider) => self.capability(provider.capability()),
        }
    }

    /// The verdict of one audit logging use, judged with this one cut: `audit.log` alone for
    /// collection and direct administrative reads of retained history, and `audit.log` together
    /// with `audit.log.streaming` for external delivery. A streaming grant on its own authorizes
    /// no export, and overlapping removal graces end at the earliest effective deadline.
    pub fn audit_log(&self, used: AuditLogUse) -> CapabilityVerdict {
        used.verdict(
            self.capability(CapabilityName::AuditLog),
            self.capability(CapabilityName::AuditLogStreaming),
        )
    }
}

impl LicensingPolicy {
    pub fn transitions(
        &self,
    ) -> Vec<(
        nervix_licensing_protocol::documents::Transition,
        Timestamp,
        bool,
    )> {
        let Some(initialized) = &self.snapshot.initialized else {
            return Vec::new();
        };
        match &initialized.record.mode {
            nervix_consensus::LicensingMode::Activated(activation) => activation
                .transitions
                .values()
                .map(|entry| {
                    let until = match activation.binding.ephemeral_expires_at {
                        Some(expiry) => entry.until().min(expiry),
                        None => entry.until(),
                    };
                    (entry.transition.clone(), until, entry.acknowledged())
                })
                .collect(),
            nervix_consensus::LicensingMode::Released(release) => release
                .transitions
                .values()
                .iter()
                .map(|transition| {
                    (
                        transition.clone(),
                        Timestamp::try_from(transition.deadline)
                            .assured("validated release deadline fits Timestamp"),
                        true,
                    )
                })
                .collect(),
            nervix_consensus::LicensingMode::Free { .. } => Vec::new(),
        }
    }

    pub fn active_transition_count(&self) -> u64 {
        if self.processing_stop().is_some() {
            return 0;
        }
        let Some(initialized) = &self.snapshot.initialized else {
            return 0;
        };
        u64::try_from(
            self.transitions()
                .iter()
                .filter(|(transition, until, _)| {
                    transition.started_at <= initialized.record.licensing_time.into_datetime()
                        && *until > initialized.record.licensing_time
                })
                .count(),
        )
        .assured("bounded transition count fits u64")
    }
}

#[cfg(test)]
mod tests {

    use std::{collections::BTreeSet, time::Duration};

    use meticulous::OptionExt as _;
    use nervix_licensing_protocol::conditions::ConditionValue;

    use super::*;

    fn free_policy() -> LicensingPolicy {
        evaluate_policy(LicensingSnapshot {
            initialized: None,
            revision: None,
        })
    }

    /// `storage.encryption` and its four external key providers, in catalog order.
    const STORAGE: [CapabilityName; 5] = [
        CapabilityName::StorageEncryption,
        CapabilityName::ExternalKeyProvider(ExternalKeyProvider::Vault),
        CapabilityName::ExternalKeyProvider(ExternalKeyProvider::AwsKms),
        CapabilityName::ExternalKeyProvider(ExternalKeyProvider::GoogleKms),
        CapabilityName::ExternalKeyProvider(ExternalKeyProvider::AzureKeyVault),
    ];

    /// Every kind of key provider: the node's local keys and each external provider.
    const KINDS: [KeyProviderKind; 5] = [
        KeyProviderKind::Local,
        KeyProviderKind::External(ExternalKeyProvider::Vault),
        KeyProviderKind::External(ExternalKeyProvider::AwsKms),
        KeyProviderKind::External(ExternalKeyProvider::GoogleKms),
        KeyProviderKind::External(ExternalKeyProvider::AzureKeyVault),
    ];

    /// A free policy whose applied conditions enable exactly `enabled`, with no grace.
    fn granting<'a>(enabled: impl IntoIterator<Item = &'a CapabilityName>) -> LicensingPolicy {
        let mut policy = free_policy();
        for name in enabled {
            policy.conditions.capabilities.insert(
                name.as_str().to_owned(),
                ConditionValue::Known(Capability::Enabled),
            );
        }
        policy
    }

    /// Every read, write and update over every kind of key provider.
    fn every_use() -> Vec<StorageEncryptionUse> {
        let mut uses = Vec::new();
        for first in KINDS {
            for second in KINDS {
                uses.push(StorageEncryptionUse::Read {
                    protected_by: first,
                    metadata: second,
                });
                uses.push(StorageEncryptionUse::Write {
                    selected: first,
                    metadata: second,
                });
                for third in KINDS {
                    uses.push(StorageEncryptionUse::Update {
                        protected_by: first,
                        selected: second,
                        metadata: third,
                    });
                }
            }
        }
        uses
    }

    /// What `used` needs, worked out apart from the policy: `storage.encryption` and the add-on of
    /// each distinct external provider it names.
    fn needed(used: StorageEncryptionUse) -> BTreeSet<CapabilityName> {
        let kinds = match used {
            StorageEncryptionUse::Read {
                protected_by,
                metadata,
            } => vec![protected_by, metadata],
            StorageEncryptionUse::Write { selected, metadata } => vec![selected, metadata],
            StorageEncryptionUse::Update {
                protected_by,
                selected,
                metadata,
            } => vec![protected_by, selected, metadata],
        };
        let mut needed = BTreeSet::from([CapabilityName::StorageEncryption]);
        for kind in kinds {
            if let KeyProviderKind::External(provider) = kind {
                needed.insert(provider.capability());
            }
        }
        needed
    }

    /// The verdict a use that needs `needed` gets when each capability is in the state `states`
    /// gives it: disabled when one is disabled, permitted until the earliest deadline when one is
    /// permitted under a grace, enabled otherwise.
    fn oracle(
        states: &BTreeMap<CapabilityName, CapabilityVerdict>,
        needed: &BTreeSet<CapabilityName>,
    ) -> CapabilityVerdict {
        let mut earliest: Option<Timestamp> = None;
        for name in needed {
            let state = states
                .get(name)
                .copied()
                .verified("the property gives every storage capability a state");
            match state {
                CapabilityVerdict::Disabled => return CapabilityVerdict::Disabled,
                CapabilityVerdict::PermittedUntil { deadline } => {
                    earliest = Some(match earliest {
                        Some(earlier) => earlier.min(deadline),
                        None => deadline,
                    });
                }
                CapabilityVerdict::Enabled => {}
            }
        }
        match earliest {
            Some(deadline) => CapabilityVerdict::PermittedUntil { deadline },
            None => CapabilityVerdict::Enabled,
        }
    }

    /// A deadline `seconds` after a fixed instant.
    fn deadline(seconds: u64) -> Timestamp {
        Timestamp::from_unix_nanos(1_700_000_000_000_000_000)
            .checked_add(Duration::from_secs(seconds))
            .assured("a fixture deadline fits the timestamp coordinate")
    }

    #[test]
    fn every_storage_encryption_use_needs_storage_encryption_and_each_distinct_provider_it_names() {
        let uses = every_use();
        assert_eq!(uses.len(), 175, "25 reads, 25 writes and 125 updates");
        for mask in 0..32_usize {
            let mut enabled = BTreeSet::new();
            for (index, name) in STORAGE.into_iter().enumerate() {
                if (mask >> index) & 1 == 1 {
                    enabled.insert(name);
                }
            }
            let policy = granting(&enabled);
            for used in &uses {
                let expected = if needed(*used).is_subset(&enabled) {
                    CapabilityVerdict::Enabled
                } else {
                    CapabilityVerdict::Disabled
                };
                assert_eq!(
                    policy.storage_encryption(*used),
                    expected,
                    "{used:?} with {enabled:?} enabled"
                );
            }
        }
    }

    #[test]
    fn a_read_needs_the_provider_that_protected_the_state_and_a_write_the_selected_one() {
        use KeyProviderKind::{External, Local};
        let vault = External(ExternalKeyProvider::Vault);
        let aws = External(ExternalKeyProvider::AwsKms);
        let azure = External(ExternalKeyProvider::AzureKeyVault);
        let base = CapabilityName::StorageEncryption;

        let local = granting(&[base]);
        assert_eq!(
            local.storage_encryption(StorageEncryptionUse::Write {
                selected: Local,
                metadata: Local
            }),
            CapabilityVerdict::Enabled,
            "the node's local keys need only storage.encryption"
        );
        assert_eq!(
            free_policy().storage_encryption(StorageEncryptionUse::Read {
                protected_by: Local,
                metadata: Local
            }),
            CapabilityVerdict::Disabled,
            "without storage.encryption no use is permitted"
        );
        let provider_alone = granting(&[ExternalKeyProvider::Vault.capability()]);
        assert_eq!(
            provider_alone.storage_encryption(StorageEncryptionUse::Write {
                selected: vault,
                metadata: Local
            }),
            CapabilityVerdict::Disabled,
            "a provider is an add-on: alone it permits nothing"
        );

        let with_vault = granting(&[base, ExternalKeyProvider::Vault.capability()]);
        assert_eq!(
            with_vault.storage_encryption(StorageEncryptionUse::Write {
                selected: vault,
                metadata: vault
            }),
            CapabilityVerdict::Enabled,
            "a provider used for the data and the metadata secret needs one add-on"
        );
        assert_eq!(
            with_vault.storage_encryption(StorageEncryptionUse::Write {
                selected: vault,
                metadata: azure
            }),
            CapabilityVerdict::Disabled,
            "a metadata secret in another provider needs that provider too"
        );
        let mixed = granting(&[
            base,
            ExternalKeyProvider::Vault.capability(),
            ExternalKeyProvider::AzureKeyVault.capability(),
        ]);
        assert_eq!(
            mixed.storage_encryption(StorageEncryptionUse::Write {
                selected: vault,
                metadata: azure
            }),
            CapabilityVerdict::Enabled
        );

        // New writes moved to AWS KMS, and the license no longer grants Vault, which protected the
        // older state.
        let moved = granting(&[base, ExternalKeyProvider::AwsKms.capability()]);
        assert_eq!(
            moved.storage_encryption(StorageEncryptionUse::Write {
                selected: aws,
                metadata: Local
            }),
            CapabilityVerdict::Enabled
        );
        assert_eq!(
            moved.storage_encryption(StorageEncryptionUse::Read {
                protected_by: vault,
                metadata: Local
            }),
            CapabilityVerdict::Disabled,
            "a read needs the provider that protected the state, not the selected one"
        );
        assert_eq!(
            moved.storage_encryption(StorageEncryptionUse::Update {
                protected_by: vault,
                selected: aws,
                metadata: Local
            }),
            CapabilityVerdict::Disabled,
            "an update reads the previous value"
        );
        let both = granting(&[
            base,
            ExternalKeyProvider::Vault.capability(),
            ExternalKeyProvider::AwsKms.capability(),
        ]);
        assert_eq!(
            both.storage_encryption(StorageEncryptionUse::Update {
                protected_by: vault,
                selected: aws,
                metadata: Local
            }),
            CapabilityVerdict::Enabled
        );
    }

    #[test]
    fn a_storage_encryption_use_is_permitted_until_the_earliest_grace_among_what_it_needs() {
        use KeyProviderKind::{External, Local};
        let vault = External(ExternalKeyProvider::Vault);
        let aws = External(ExternalKeyProvider::AwsKms);
        let azure = External(ExternalKeyProvider::AzureKeyVault);
        let earlier = deadline(60);
        let later = deadline(120);
        let mut policy = granting(&[ExternalKeyProvider::AwsKms.capability()]);
        policy
            .capability_grants
            .insert(CapabilityName::StorageEncryption, later);
        policy
            .capability_grants
            .insert(ExternalKeyProvider::Vault.capability(), earlier);

        assert_eq!(
            policy.storage_encryption(StorageEncryptionUse::Read {
                protected_by: Local,
                metadata: Local
            }),
            CapabilityVerdict::PermittedUntil { deadline: later },
            "local keys follow storage.encryption's grace"
        );
        assert_eq!(
            policy.storage_encryption(StorageEncryptionUse::Write {
                selected: aws,
                metadata: Local
            }),
            CapabilityVerdict::PermittedUntil { deadline: later },
            "an enabled provider keeps storage.encryption's deadline"
        );
        assert_eq!(
            policy.storage_encryption(StorageEncryptionUse::Read {
                protected_by: vault,
                metadata: aws
            }),
            CapabilityVerdict::PermittedUntil { deadline: earlier },
            "the earliest grace among what the use needs ends it"
        );
        assert_eq!(
            policy.storage_encryption(StorageEncryptionUse::Update {
                protected_by: vault,
                selected: azure,
                metadata: Local
            }),
            CapabilityVerdict::Disabled,
            "a disabled provider disables the use whatever the others' graces"
        );

        policy.conditions.capabilities.insert(
            CapabilityName::StorageEncryption.as_str().to_owned(),
            ConditionValue::Known(Capability::Enabled),
        );
        assert_eq!(
            policy.storage_encryption(StorageEncryptionUse::Write {
                selected: vault,
                metadata: vault
            }),
            CapabilityVerdict::PermittedUntil { deadline: earlier }
        );
        assert_eq!(
            policy.storage_encryption(StorageEncryptionUse::Write {
                selected: aws,
                metadata: Local
            }),
            CapabilityVerdict::Enabled,
            "enabling storage.encryption again ends the grace a use followed"
        );
    }

    #[test]
    fn verdicts_combine_to_the_weakest_state_and_the_earliest_deadline() {
        let earlier = CapabilityVerdict::PermittedUntil {
            deadline: deadline(60),
        };
        let later = CapabilityVerdict::PermittedUntil {
            deadline: deadline(120),
        };
        let verdicts = [
            CapabilityVerdict::Enabled,
            CapabilityVerdict::Disabled,
            earlier,
            later,
        ];
        for first in verdicts {
            assert_eq!(first.and(first), first, "needing one capability twice");
            assert_eq!(first.and(CapabilityVerdict::Enabled), first);
            assert_eq!(
                first.and(CapabilityVerdict::Disabled),
                CapabilityVerdict::Disabled
            );
            for second in verdicts {
                assert_eq!(
                    first.and(second),
                    second.and(first),
                    "order changes nothing"
                );
                for third in verdicts {
                    assert_eq!(
                        first.and(second).and(third),
                        first.and(second.and(third)),
                        "grouping changes nothing"
                    );
                }
            }
        }
        assert_eq!(later.and(earlier), earlier);
        assert_eq!(CapabilityVerdict::Enabled.and(later), later);
    }

    #[test]
    fn bolero_storage_encryption_verdict() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(64)
            .for_each(|input: &[u8]| {
                let byte = |index: usize| input.get(index).copied().unwrap_or(0);
                let mut policy = free_policy();
                let mut states = BTreeMap::new();
                for (index, name) in STORAGE.into_iter().enumerate() {
                    // Deadlines a whole number of seconds apart, so ties are reached.
                    let deadline_byte = index
                        .checked_add(STORAGE.len())
                        .assured("five storage capabilities index ten bytes");
                    let grace_end = deadline(u64::from(byte(deadline_byte)));
                    let state = match byte(index) % 3 {
                        0 => {
                            policy.conditions.capabilities.insert(
                                name.as_str().to_owned(),
                                ConditionValue::Known(Capability::Enabled),
                            );
                            CapabilityVerdict::Enabled
                        }
                        1 => CapabilityVerdict::Disabled,
                        _ => {
                            policy.capability_grants.insert(name, grace_end);
                            CapabilityVerdict::PermittedUntil {
                                deadline: grace_end,
                            }
                        }
                    };
                    states.insert(name, state);
                }
                let kind = |index: usize| {
                    KINDS
                        .get(usize::from(byte(index) % 5))
                        .copied()
                        .assured("a remainder of five indexes the five kinds")
                };
                let first = kind(11);
                let second = kind(12);
                let third = kind(13);
                let used = match byte(10) % 3 {
                    0 => StorageEncryptionUse::Read {
                        protected_by: first,
                        metadata: second,
                    },
                    1 => StorageEncryptionUse::Write {
                        selected: first,
                        metadata: second,
                    },
                    _ => StorageEncryptionUse::Update {
                        protected_by: first,
                        selected: second,
                        metadata: third,
                    },
                };
                let verdict = policy.storage_encryption(used);
                assert_eq!(verdict, oracle(&states, &needed(used)), "{used:?}");
                for name in STORAGE {
                    let state = states
                        .get(&name)
                        .copied()
                        .verified("every storage capability was given a state");
                    assert_eq!(
                        policy.capability(name),
                        state,
                        "{name:?} keeps its own state"
                    );
                }
                let reordered = match used {
                    StorageEncryptionUse::Read {
                        protected_by,
                        metadata,
                    } => StorageEncryptionUse::Read {
                        protected_by: metadata,
                        metadata: protected_by,
                    },
                    StorageEncryptionUse::Write { selected, metadata } => {
                        StorageEncryptionUse::Write {
                            selected: metadata,
                            metadata: selected,
                        }
                    }
                    StorageEncryptionUse::Update {
                        protected_by,
                        selected,
                        metadata,
                    } => StorageEncryptionUse::Update {
                        protected_by: metadata,
                        selected: protected_by,
                        metadata: selected,
                    },
                };
                assert_eq!(
                    policy.storage_encryption(reordered),
                    verdict,
                    "the order of a use's providers changes nothing"
                );
                let repeated = StorageEncryptionUse::Update {
                    protected_by: first,
                    selected: first,
                    metadata: first,
                };
                assert_eq!(
                    policy.storage_encryption(repeated),
                    policy.storage_encryption(StorageEncryptionUse::Write {
                        selected: first,
                        metadata: KeyProviderKind::Local,
                    }),
                    "a provider named three times needs its add-on once"
                );
            });
    }

    #[test]
    fn the_free_policy_has_no_stop_or_deadline() {
        let policy = free_policy();
        assert_eq!(policy.state_name(), "free");
        assert_eq!(policy.processing_stop(), None);
        assert_eq!(next_deadline(&policy), None);
        assert!(policy.conditions.quotas.is_empty());
    }

    #[test]
    fn the_free_policy_disables_every_capability_and_applied_conditions_enable_or_leave_one_out() {
        let mut policy = free_policy();
        for name in CapabilityName::ALL {
            let verdict = policy.capability(name);
            assert_eq!(verdict, CapabilityVerdict::Disabled);
            assert_eq!(verdict.state_name(), "disabled");
            assert_eq!(verdict.permitted_until(), None);
            policy.conditions.capabilities.insert(
                name.as_str().to_owned(),
                nervix_licensing_protocol::conditions::ConditionValue::Known(Capability::Enabled),
            );
            assert_eq!(policy.capability(name), CapabilityVerdict::Enabled);
            policy.conditions.capabilities.remove(name.as_str());
            assert_eq!(
                policy.capability(name),
                CapabilityVerdict::Disabled,
                "a capability the applied conditions leave out is disabled"
            );
        }
        let deadline = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
        let permitted = CapabilityVerdict::PermittedUntil { deadline };
        assert_eq!(permitted.state_name(), "permitted");
        assert_eq!(permitted.permitted_until(), Some(deadline));
    }

    #[test]
    fn a_grant_keeps_a_capability_the_conditions_disable_permitted_until_it_ends() {
        let mut policy = free_policy();
        let deadline = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
        policy
            .capability_grants
            .insert(CapabilityName::StorageEncryption, deadline);
        assert_eq!(
            policy.capability(CapabilityName::StorageEncryption),
            CapabilityVerdict::PermittedUntil { deadline }
        );
        assert_eq!(
            policy.capability(CapabilityName::Dummy),
            CapabilityVerdict::Disabled,
            "a grant keeps only the capability it names"
        );
        policy.conditions.capabilities.insert(
            CapabilityName::StorageEncryption.as_str().to_owned(),
            nervix_licensing_protocol::conditions::ConditionValue::Known(Capability::Enabled),
        );
        assert_eq!(
            policy.capability(CapabilityName::StorageEncryption),
            CapabilityVerdict::Enabled,
            "conditions that enable the capability again end its grace"
        );
        assert!(
            free_policy().capability_grants.is_empty(),
            "a cluster without a license has no grant"
        );
    }

    #[test]
    fn a_closed_stop_gate_reports_its_reason() {
        let mut policy = free_policy();
        let reason = LicensingStopReason::EphemeralExpired {
            expired_at: Timestamp::from_unix_nanos(1_700_000_000_000_000_000),
        };
        policy.state = PolicyState::Stopped { reason };
        assert_eq!(policy.state_name(), "stopped");
        assert_eq!(policy.processing_stop(), Some(reason));
    }

    #[test]
    fn audit_log_verdicts_cover_all_four_combinations_and_separate_listed_from_effective_streaming()
    {
        let none = free_policy();
        assert_eq!(
            none.capability(CapabilityName::AuditLog),
            CapabilityVerdict::Disabled
        );
        assert_eq!(
            none.capability(CapabilityName::AuditLogStreaming),
            CapabilityVerdict::Disabled
        );
        assert_eq!(
            none.audit_log(AuditLogUse::Collection),
            CapabilityVerdict::Disabled
        );
        assert_eq!(
            none.audit_log(AuditLogUse::Streaming),
            CapabilityVerdict::Disabled
        );

        let collection_only = granting(&[CapabilityName::AuditLog]);
        assert_eq!(
            collection_only.audit_log(AuditLogUse::Collection),
            CapabilityVerdict::Enabled
        );
        assert_eq!(
            collection_only.audit_log(AuditLogUse::Streaming),
            CapabilityVerdict::Disabled
        );

        // Listed vs effective permission: audit.log.streaming listed as enabled without audit.log
        // authorizes no export.
        let streaming_only = granting(&[CapabilityName::AuditLogStreaming]);
        assert_eq!(
            streaming_only.capability(CapabilityName::AuditLog),
            CapabilityVerdict::Disabled
        );
        assert_eq!(
            streaming_only.capability(CapabilityName::AuditLogStreaming),
            CapabilityVerdict::Enabled,
            "the raw capability row still reports the listed grant"
        );
        assert_eq!(
            streaming_only.audit_log(AuditLogUse::Collection),
            CapabilityVerdict::Disabled
        );
        assert_eq!(
            streaming_only.audit_log(AuditLogUse::Streaming),
            CapabilityVerdict::Disabled,
            "streaming alone authorizes no export"
        );

        let both = granting(&[CapabilityName::AuditLog, CapabilityName::AuditLogStreaming]);
        assert_eq!(
            both.audit_log(AuditLogUse::Collection),
            CapabilityVerdict::Enabled
        );
        assert_eq!(
            both.audit_log(AuditLogUse::Streaming),
            CapabilityVerdict::Enabled
        );
    }

    #[test]
    fn audit_log_uses_earliest_effective_grace_and_preserves_collection_when_streaming_ends() {
        let earlier = deadline(60);
        let later = deadline(120);

        // Both under removal grace with streaming ending first.
        let mut policy = free_policy();
        policy
            .capability_grants
            .insert(CapabilityName::AuditLog, later);
        policy
            .capability_grants
            .insert(CapabilityName::AuditLogStreaming, earlier);
        assert_eq!(
            policy.audit_log(AuditLogUse::Collection),
            CapabilityVerdict::PermittedUntil { deadline: later }
        );
        assert_eq!(
            policy.audit_log(AuditLogUse::Streaming),
            CapabilityVerdict::PermittedUntil { deadline: earlier }
        );

        // Both under removal grace with collection ending first.
        let mut collection_first = free_policy();
        collection_first
            .capability_grants
            .insert(CapabilityName::AuditLog, earlier);
        collection_first
            .capability_grants
            .insert(CapabilityName::AuditLogStreaming, later);
        assert_eq!(
            collection_first.audit_log(AuditLogUse::Collection),
            CapabilityVerdict::PermittedUntil { deadline: earlier }
        );
        assert_eq!(
            collection_first.audit_log(AuditLogUse::Streaming),
            CapabilityVerdict::PermittedUntil { deadline: earlier }
        );

        // Streaming removed while collection remains enabled: collection stays enabled, streaming
        // uses its own grace.
        let mut streaming_grace = granting(&[CapabilityName::AuditLog]);
        streaming_grace
            .capability_grants
            .insert(CapabilityName::AuditLogStreaming, earlier);
        assert_eq!(
            streaming_grace.audit_log(AuditLogUse::Collection),
            CapabilityVerdict::Enabled
        );
        assert_eq!(
            streaming_grace.audit_log(AuditLogUse::Streaming),
            CapabilityVerdict::PermittedUntil { deadline: earlier }
        );

        // Collection removed while streaming remains listed as enabled: both uses end at
        // collection's deadline.
        let mut collection_grace = granting(&[CapabilityName::AuditLogStreaming]);
        collection_grace
            .capability_grants
            .insert(CapabilityName::AuditLog, earlier);
        assert_eq!(
            collection_grace.audit_log(AuditLogUse::Collection),
            CapabilityVerdict::PermittedUntil { deadline: earlier }
        );
        assert_eq!(
            collection_grace.audit_log(AuditLogUse::Streaming),
            CapabilityVerdict::PermittedUntil { deadline: earlier }
        );

        // Offline persistent freeze (Lapsed) preserves existing granted capabilities, unlike
        // ephemeral stop.
        let mut lapsed = granting(&[CapabilityName::AuditLog, CapabilityName::AuditLogStreaming]);
        lapsed.state = PolicyState::Lapsed;
        assert_eq!(lapsed.state_name(), "lapsed");
        assert_eq!(
            lapsed.audit_log(AuditLogUse::Collection),
            CapabilityVerdict::Enabled
        );
        assert_eq!(
            lapsed.audit_log(AuditLogUse::Streaming),
            CapabilityVerdict::Enabled
        );
    }

    #[test]
    fn bolero_audit_log_verdict() {
        const AUDIT: [CapabilityName; 2] =
            [CapabilityName::AuditLog, CapabilityName::AuditLogStreaming];
        bolero::check!()
            .with_iterations(128)
            .with_max_len(32)
            .for_each(|input: &[u8]| {
                let byte = |index: usize| input.get(index).copied().unwrap_or(0);
                let mut policy = free_policy();
                let mut states = BTreeMap::new();
                for (index, name) in AUDIT.into_iter().enumerate() {
                    let deadline_byte = index
                        .checked_add(AUDIT.len())
                        .assured("two audit capabilities index four bytes");
                    let grace_end = deadline(u64::from(byte(deadline_byte)));
                    let state = match byte(index) % 3 {
                        0 => {
                            policy.conditions.capabilities.insert(
                                name.as_str().to_owned(),
                                ConditionValue::Known(Capability::Enabled),
                            );
                            CapabilityVerdict::Enabled
                        }
                        1 => CapabilityVerdict::Disabled,
                        _ => {
                            policy.capability_grants.insert(name, grace_end);
                            CapabilityVerdict::PermittedUntil {
                                deadline: grace_end,
                            }
                        }
                    };
                    states.insert(name, state);
                }
                let collection_needed = BTreeSet::from([CapabilityName::AuditLog]);
                let streaming_needed =
                    BTreeSet::from([CapabilityName::AuditLog, CapabilityName::AuditLogStreaming]);
                assert_eq!(
                    policy.audit_log(AuditLogUse::Collection),
                    oracle(&states, &collection_needed)
                );
                assert_eq!(
                    policy.audit_log(AuditLogUse::Streaming),
                    oracle(&states, &streaming_needed)
                );
                for name in AUDIT {
                    assert_eq!(
                        policy.capability(name),
                        states[&name],
                        "{name:?} preserves its listed state"
                    );
                }
            });
    }
}
