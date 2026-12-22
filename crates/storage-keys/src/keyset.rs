//! The adopted key set, the rules by which a replacement is adopted or refused, and the coherent
//! view an operation leases.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Resolving a document's secrets, adopting a replacement against the current set,
//!   the generation identity index, the provider state a node publishes, and every lookup.
//! - **Depends on.** The document, secret resolution, the metadata authority, the derivation input
//!   and the crypto boundary's key wrapping; primitive publication.
//! - **Must not know.** Files watched, timers, metrics, logs, stored layouts or Models.
//!
//! Replacement rules, which the storage keys chapter states:
//! - a document that is malformed is refused whole and the current set is kept;
//! - a document that changes the scope, the metadata secret or the bytes of a generation the set
//!   holds is refused whole and the current set is kept;
//! - a valid document replaces the set: a key or generation it leaves out is gone at once;
//! - a generation whose secret reads as invalid material keeps the bytes the set holds for it,
//!   since a generation never changes, and is invalid material only when it has none;
//! - a generation whose secret is missing or denied is unavailable with that class.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

use error_stack::{Report, Result};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::{
    key_wrap::{WRAPPED_LEN, WrappedKey, WrappingKey},
    secret::SecretBytes,
};
use nervix_primitives::{
    publication::ArcSwap,
    sync::{Arc, StdArc},
    task::consume_budget,
};
use thiserror::Error;

use crate::{
    derivation::{Context, KeyKind, derive},
    document::{Document, KeyAddress, SecretSource},
    identity::ConfigurationIdentity,
    metadata::MetadataAuthority,
    names::Name,
    provider::{
        GeneratedDataKey, KeyError, KeyProvider, KeySelection, Subject, Unavailability,
        WrappedDataKey,
    },
    secrets::resolve,
};

/// One secret as a key set holds it: its bytes, or why it is unavailable.
#[derive(Clone)]
pub(crate) enum Material {
    Available(Arc<SecretBytes<32>>),
    Unavailable(Unavailability),
}

impl Material {
    /// Whether two materials are the same allocation of available bytes, or the same class.
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Available(bytes), Self::Available(other)) => Arc::ptr_eq(bytes, other),
            (Self::Unavailable(class), Self::Unavailable(other)) => class == other,
            (Self::Available(_), Self::Unavailable(_))
            | (Self::Unavailable(_), Self::Available(_)) => false,
        }
    }

    /// Read one secret reference; a failure keeps only its class, which is what the set reports.
    async fn read(source: SecretSource) -> Self {
        match resolve(source).await {
            Ok(secret) => Self::Available(Arc::new(secret)),
            Err(report) => Self::Unavailable(*report.current_context()),
        }
    }

    #[cfg(test)]
    pub(crate) fn available(&self) -> Option<&Arc<SecretBytes<32>>> {
        match self {
            Self::Available(secret) => Some(secret),
            Self::Unavailable(_) => None,
        }
    }

    pub(crate) fn class(&self) -> Option<Unavailability> {
        match self {
            Self::Available(_) => None,
            Self::Unavailable(class) => Some(*class),
        }
    }
}

/// The metadata authority as a key set holds it.
enum Authority {
    // Boxed so a set's unavailable authority does not occupy the authority's whole width.
    Available(Box<MetadataAuthority>),
    Unavailable(Unavailability),
}

impl Authority {
    /// Whether two sets' authorities hold the same secret allocation, or the same class.
    fn same(authority: Option<&Self>, other: Option<&Self>) -> bool {
        match (authority, other) {
            (None, None) => true,
            (Some(Self::Available(authority)), Some(Self::Available(other))) => {
                Arc::ptr_eq(authority.secret(), other.secret())
            }
            (Some(Self::Unavailable(class)), Some(Self::Unavailable(other))) => class == other,
            _ => false,
        }
    }
}

/// A document whose secrets have been read.
pub struct Resolved {
    pub(crate) scope: Name,
    pub(crate) metadata: Option<Material>,
    pub(crate) keys: BTreeMap<KeyAddress, ResolvedKey>,
    pub(crate) files: BTreeSet<PathBuf>,
}

pub(crate) struct ResolvedKey {
    pub(crate) active: Name,
    pub(crate) generations: BTreeMap<Name, Material>,
}

impl Resolved {
    /// Read every secret the document references.
    pub async fn resolve(document: Document) -> Self {
        let files = document.secret_files().await;
        let metadata = match document.metadata {
            None => None,
            Some(source) => Some(Material::read(source).await),
        };
        let mut keys = BTreeMap::new();
        for (address, definition) in document.keys {
            let mut generations = BTreeMap::new();
            for (generation, source) in definition.generations {
                consume_budget().await;
                generations.insert(generation, Material::read(source).await);
            }
            keys.insert(
                address,
                ResolvedKey {
                    active: definition.active,
                    generations,
                },
            );
        }
        Self {
            scope: document.scope,
            metadata,
            keys,
            files,
        }
    }

    /// The first secret, the metadata secret before every generation in key order, that could not
    /// be read as a valid secret, and why.
    #[must_use]
    pub fn first_unavailable(&self) -> Option<(Subject, Unavailability)> {
        if let Some(Material::Unavailable(class)) = &self.metadata {
            return Some((Subject::Metadata, *class));
        }
        for (address, key) in &self.keys {
            for (generation, material) in &key.generations {
                if let Material::Unavailable(class) = material {
                    let subject = Subject::Generation {
                        kind: address.kind,
                        name: address.name.clone(),
                        generation: generation.clone(),
                    };
                    return Some((subject, *class));
                }
            }
        }
        None
    }

    /// The secret files this document references.
    #[must_use]
    pub fn files(&self) -> &BTreeSet<PathBuf> {
        &self.files
    }
}

/// Why a replacement was refused while the current set was kept.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum Refusal {
    #[error("the replacement changes the scope from {current:?} to {replacement:?}")]
    ScopeChanged { current: Name, replacement: Name },
    #[error("the replacement changes the metadata secret")]
    MetadataChanged,
    #[error("the replacement changes the bytes of {kind} key {name:?} generation {generation:?}", kind = kind.as_ref())]
    GenerationChanged {
        kind: KeyKind,
        name: Name,
        generation: Name,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Changed;

fn merge(new: Material, current: Option<&Material>) -> std::result::Result<Material, Changed> {
    match (new, current) {
        (Material::Available(bytes), Some(Material::Available(held))) => {
            if bytes.constant_time_eq(held) {
                Ok(Material::Available(Arc::clone(held)))
            } else {
                Err(Changed)
            }
        }
        (Material::Available(bytes), _) => Ok(Material::Available(bytes)),
        (
            Material::Unavailable(Unavailability::InvalidMaterial),
            Some(Material::Available(held)),
        ) => Ok(Material::Available(Arc::clone(held))),
        (Material::Unavailable(class), _) => Ok(Material::Unavailable(class)),
    }
}

struct AdoptedGeneration {
    material: Material,
    identity: Option<ConfigurationIdentity>,
}

struct AdoptedKey {
    active: Name,
    generations: BTreeMap<Name, AdoptedGeneration>,
}

impl AdoptedKey {
    fn holds_the_same_as(&self, held: &Self) -> bool {
        if self.active != held.active || self.generations.len() != held.generations.len() {
            return false;
        }
        for ((generation, adopted), (held_generation, held_adopted)) in
            self.generations.iter().zip(&held.generations)
        {
            if generation != held_generation || !adopted.material.same(&held_adopted.material) {
                return false;
            }
        }
        true
    }
}

struct IdentityOwner {
    address: KeyAddress,
    generation: Name,
}

/// Counts an adoption reports, with no names of keys and no secrets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Summary {
    pub single: u64,
    pub dictionary: u64,
    pub roots: u64,
    pub generations: u64,
    pub unavailable_generations: u64,
    pub metadata: bool,
}

/// One adopted, immutable key set.
pub struct KeySet {
    scope: Name,
    metadata: Option<Authority>,
    keys: BTreeMap<KeyAddress, AdoptedKey>,
    identities: BTreeMap<ConfigurationIdentity, IdentityOwner>,
    files: BTreeSet<PathBuf>,
}

fn count(length: usize) -> u64 {
    u64::try_from(length).assured("every supported target addresses memory with at most 64 bits")
}

fn add(total: &mut u64, amount: u64) {
    *total = total
        .checked_add(amount)
        .assured("the node's entry limit bounds every count far below 2^64");
}

impl KeySet {
    /// Adopt `resolved` in place of `current`, or refuse it and keep `current`.
    pub fn adopt(resolved: Resolved, current: Option<&Self>) -> Result<Self, Refusal> {
        if let Some(current) = current
            && current.scope != resolved.scope
        {
            return Err(Report::new(Refusal::ScopeChanged {
                current: current.scope.clone(),
                replacement: resolved.scope,
            }));
        }
        let current_metadata = match current {
            Some(current) => current.metadata_material(),
            None => None,
        };
        let metadata = match resolved.metadata {
            None => None,
            Some(material) => {
                let Ok(merged) = merge(material, current_metadata.as_ref()) else {
                    return Err(Report::new(Refusal::MetadataChanged));
                };
                match merged {
                    Material::Available(secret) => Some(Authority::Available(Box::new(
                        MetadataAuthority::new(resolved.scope.clone(), secret),
                    ))),
                    Material::Unavailable(class) => Some(Authority::Unavailable(class)),
                }
            }
        };

        let mut keys = BTreeMap::new();
        let mut identities = BTreeMap::new();
        for (address, key) in resolved.keys {
            let held = current.and_then(|current| current.keys.get(&address));
            let mut generations = BTreeMap::new();
            for (generation, material) in key.generations {
                let held_generation = match held {
                    Some(held) => held.generations.get(&generation),
                    None => None,
                };
                let held_material = held_generation.map(|held| &held.material);
                let Ok(material) = merge(material, held_material) else {
                    return Err(Report::new(Refusal::GenerationChanged {
                        kind: address.kind,
                        name: address.name.clone(),
                        generation,
                    }));
                };
                let identity = match &metadata {
                    Some(Authority::Available(authority)) => {
                        let identity = authority.identity(address.kind, &address.name, &generation);
                        identities.insert(
                            identity,
                            IdentityOwner {
                                address: address.clone(),
                                generation: generation.clone(),
                            },
                        );
                        Some(identity)
                    }
                    Some(Authority::Unavailable(_)) | None => None,
                };
                generations.insert(generation, AdoptedGeneration { material, identity });
            }
            keys.insert(
                address,
                AdoptedKey {
                    active: key.active,
                    generations,
                },
            );
        }
        Ok(Self {
            scope: resolved.scope,
            metadata,
            keys,
            identities,
            files: resolved.files,
        })
    }

    #[cfg(test)]
    pub(crate) fn generation_material(&self, entry: &Name, generation: &Name) -> Material {
        let address = KeyAddress {
            kind: KeyKind::Dictionary,
            name: entry.clone(),
        };
        let key = self
            .keys
            .get(&address)
            .assured("the test adopted this entry");
        let adopted = key
            .generations
            .get(generation)
            .assured("the test adopted this generation");
        adopted.material.clone()
    }

    fn metadata_material(&self) -> Option<Material> {
        match &self.metadata {
            None => None,
            Some(Authority::Available(authority)) => {
                Some(Material::Available(Arc::clone(authority.secret())))
            }
            Some(Authority::Unavailable(class)) => Some(Material::Unavailable(*class)),
        }
    }

    /// Whether this set holds exactly what `current` holds, secret for secret, as a set adopted
    /// in place of `current` from the same document and secrets does: adoption keeps the held
    /// bytes of a secret that did not change, so an unchanged secret is the same allocation.
    #[must_use]
    pub fn holds_the_same_as(&self, current: &Self) -> bool {
        if self.scope != current.scope || self.files != current.files {
            return false;
        }
        if !Authority::same(self.metadata.as_ref(), current.metadata.as_ref()) {
            return false;
        }
        if self.keys.len() != current.keys.len() {
            return false;
        }
        for ((address, key), (held_address, held)) in self.keys.iter().zip(&current.keys) {
            if address != held_address || !key.holds_the_same_as(held) {
                return false;
            }
        }
        true
    }

    /// The secret files the adopted document references.
    #[must_use]
    pub fn files(&self) -> &BTreeSet<PathBuf> {
        &self.files
    }

    #[must_use]
    pub fn scope(&self) -> &Name {
        &self.scope
    }

    #[must_use]
    pub fn summary(&self) -> Summary {
        let mut summary = Summary {
            metadata: matches!(self.metadata, Some(Authority::Available(_))),
            ..Summary::default()
        };
        for (address, key) in &self.keys {
            let kind_total = match address.kind {
                KeyKind::Single => &mut summary.single,
                KeyKind::Dictionary => &mut summary.dictionary,
                KeyKind::Root => &mut summary.roots,
            };
            add(kind_total, 1);
            add(&mut summary.generations, count(key.generations.len()));
            let unavailable = key
                .generations
                .values()
                .filter(|generation| generation.material.class().is_some())
                .count();
            add(&mut summary.unavailable_generations, count(unavailable));
        }
        summary
    }

    /// Every generation that is unavailable, with its class, for reporting.
    #[must_use]
    pub fn unavailable(&self) -> Vec<(Subject, Unavailability)> {
        let mut unavailable = Vec::new();
        if let Some(Authority::Unavailable(class)) = &self.metadata {
            unavailable.push((Subject::Metadata, *class));
        }
        for (address, key) in &self.keys {
            for (generation, adopted) in &key.generations {
                if let Material::Unavailable(class) = &adopted.material {
                    unavailable.push((
                        Subject::Generation {
                            kind: address.kind,
                            name: address.name.clone(),
                            generation: generation.clone(),
                        },
                        *class,
                    ));
                }
            }
        }
        unavailable
    }

    /// The adopted metadata authority.
    pub fn metadata(&self) -> Result<&MetadataAuthority, KeyError> {
        match &self.metadata {
            Some(Authority::Available(authority)) => Ok(authority),
            Some(Authority::Unavailable(class)) => Err(unavailable(Subject::Metadata, *class)),
            None => Err(unavailable(
                Subject::Metadata,
                Unavailability::NotConfigured,
            )),
        }
    }

    fn key(&self, selection: &KeySelection<'_>) -> Result<(KeyAddress, &AdoptedKey), KeyError> {
        let address = KeyAddress {
            kind: selection.kind(),
            name: selection.name().clone(),
        };
        let Some(key) = self.keys.get(&address) else {
            return Err(unavailable(
                Subject::Key {
                    kind: address.kind,
                    name: address.name,
                },
                Unavailability::NotConfigured,
            ));
        };
        Ok((address, key))
    }

    /// The key-encryption key of one generation for one selection.
    fn wrapping_key(
        &self,
        selection: &KeySelection<'_>,
        address: &KeyAddress,
        generation: &Name,
        adopted: &AdoptedGeneration,
    ) -> Result<WrappingKey, KeyError> {
        let secret = match &adopted.material {
            Material::Available(secret) => secret,
            Material::Unavailable(class) => {
                return Err(unavailable(
                    Subject::Generation {
                        kind: address.kind,
                        name: address.name.clone(),
                        generation: generation.clone(),
                    },
                    *class,
                ));
            }
        };
        let kek = match selection {
            KeySelection::Single(_) | KeySelection::Lookup(_) => {
                SecretBytes::copy_from(secret.expose())
            }
            KeySelection::Derived { root, selector } => derive::<32>(
                secret,
                &self.scope,
                &Context::WrappingKey {
                    root,
                    generation,
                    selector,
                },
            ),
        };
        Ok(WrappingKey::new(kek))
    }

    /// Generate a data key under the selection's active generation.
    pub fn generate_data_key(
        &self,
        selection: KeySelection<'_>,
    ) -> Result<GeneratedDataKey, KeyError> {
        self.metadata()?;
        let (address, key) = self.key(&selection)?;
        let adopted = key
            .generations
            .get(&key.active)
            .assured("validation requires the active generation to be defined");
        let identity = adopted.identity.assured(
            "every generation has an identity while the metadata authority is available, checked \
             above",
        );
        let kek = self.wrapping_key(&selection, &address, &key.active, adopted)?;
        let data_key = SecretBytes::<32>::random();
        let wrapped = kek.wrap(&data_key);
        Ok(GeneratedDataKey {
            data_key,
            wrapped: WrappedDataKey {
                generation: identity,
                blob: wrapped.to_bytes().to_vec(),
            },
        })
    }

    /// Unwrap a data key under the historical generation it names.
    pub fn unwrap_data_key(
        &self,
        selection: KeySelection<'_>,
        wrapped: &WrappedDataKey,
    ) -> Result<SecretBytes<32>, KeyError> {
        self.metadata()?;
        let (address, key) = self.key(&selection)?;
        let Some(owner) = self.identities.get(&wrapped.generation) else {
            return Err(unavailable(
                Subject::Identity(wrapped.generation),
                Unavailability::NotConfigured,
            ));
        };
        if owner.address != address {
            return Err(Report::new(KeyError::IdentityMismatch {
                identity: wrapped.generation,
            }));
        }
        let adopted = key
            .generations
            .get(&owner.generation)
            .assured("the identity index names only generations of adopted keys");
        let kek = self.wrapping_key(&selection, &address, &owner.generation, adopted)?;
        let Ok(blob) = <[u8; WRAPPED_LEN]>::try_from(wrapped.blob.as_slice()) else {
            return Err(Report::new(KeyError::MalformedWrappedKey {
                length: wrapped.blob.len(),
            }));
        };
        kek.unwrap(&WrappedKey::from_bytes(blob)).map_err(|report| {
            report.change_context(KeyError::UnwrapRefused {
                subject: Subject::Generation {
                    kind: address.kind,
                    name: address.name.clone(),
                    generation: owner.generation.clone(),
                },
            })
        })
    }
}

fn unavailable(subject: Subject, class: Unavailability) -> Report<KeyError> {
    Report::new(KeyError::Unavailable { subject, class })
}

/// What a node's key source currently provides.
pub enum ProviderState {
    /// No key source is configured.
    NoSource,
    /// No usable document: none was ever adopted, or its source went away.
    Unavailable(Unavailability),
    /// A document is adopted; `refused` names the last replacement refused since, if any.
    Adopted {
        keys: Arc<KeySet>,
        refused: Option<Unavailability>,
    },
}

impl ProviderState {
    /// The adopted key set, or why there is none.
    pub fn keys(&self) -> Result<&KeySet, KeyError> {
        match self {
            Self::NoSource => Err(unavailable(Subject::Source, Unavailability::NoKeySource)),
            Self::Unavailable(class) => Err(unavailable(Subject::Source, *class)),
            Self::Adopted { keys, .. } => Ok(keys),
        }
    }
}

/// The node's published key source, replaced whole by each adoption.
#[derive(Clone)]
pub struct StorageKeys(Arc<ArcSwap<ProviderState>>);

/// One coherent view of the node's keys, held for one operation. The standard `Arc` is the one
/// the publication's `ArcSwap` hands out.
pub struct KeyLease(StdArc<ProviderState>);

impl std::ops::Deref for KeyLease {
    type Target = ProviderState;

    fn deref(&self) -> &ProviderState {
        &self.0
    }
}

impl std::fmt::Debug for StorageKeys {
    /// Names what the source provides, never a key name or a secret.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match &*self.0.load_full() {
            ProviderState::NoSource => "no source",
            ProviderState::Unavailable(_) => "unavailable",
            ProviderState::Adopted { refused: None, .. } => "adopted",
            ProviderState::Adopted {
                refused: Some(_), ..
            } => "kept",
        };
        formatter.debug_tuple("StorageKeys").field(&state).finish()
    }
}

impl StorageKeys {
    #[must_use]
    pub fn new(state: ProviderState) -> Self {
        Self(Arc::new(ArcSwap::from_pointee(state)))
    }

    /// Lease the current view; a replacement published later does not change it.
    #[must_use]
    pub fn lease(&self) -> KeyLease {
        KeyLease(self.0.load_full())
    }

    /// Publish a replacement view for every later lease.
    pub fn publish(&self, state: ProviderState) {
        self.0.store(StdArc::new(state));
    }
}

impl KeyProvider for StorageKeys {
    async fn generate_data_key(
        &self,
        selection: KeySelection<'_>,
    ) -> Result<GeneratedDataKey, KeyError> {
        self.lease().keys()?.generate_data_key(selection)
    }

    async fn unwrap_data_key(
        &self,
        selection: KeySelection<'_>,
        wrapped: &WrappedDataKey,
    ) -> Result<SecretBytes<32>, KeyError> {
        self.lease().keys()?.unwrap_data_key(selection, wrapped)
    }
}
