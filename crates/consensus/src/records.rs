//! Immutable revisions of keyed consensus records.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Structural sharing, record mutation and incremental persistence of replicated values.
//! - **Depends on.** Vocabulary records, persistent ordered maps, and the durable batch owner.
//! - **Must not know.** Raft transport, graph execution or domain lifecycle policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{borrow::Borrow, collections::BTreeMap, io, num::NonZeroU64};

use error_stack::{Report, ResultExt as _};
use imbl::{OrdMap, ordmap::DiffItem};
use meticulous::ResultExt as _;
use nervix_models::{
    DomainName, EntityLabels, LocalDatabaseFailures, LocalDatabaseOperation, LocalDatabaseStore,
    ResourceCatalogKey, ResourceId, ResourceName, ResourceNodeState, ResourceNodeStatus,
    ResourceReplicaKey, ResourceUpload, ResourceUploadKey, ResourceUploadState, ResourceUploads,
    ResourceVersion, ResourceVersionCounter, ResourceVersionStatus,
};
use nervix_primitives::sync::Arc;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{
    durable_batch::{DurableBatch, StorageDecode, StorageEncode, StorageFailure},
    local_database::LocalDatabaseResultExt as _,
};

/// Each leaf shares its record too: copying a tree path never copies unrelated record contents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Records<K: Ord + Clone, V> {
    entries: OrdMap<K, Arc<V>>,
}

impl<K: Ord + Clone, V> Default for Records<K, V> {
    fn default() -> Self {
        Self {
            entries: OrdMap::new(),
        }
    }
}

impl<K: Ord + Clone, V: Clone> Records<K, V> {
    /// Whether both revisions share the same persistent tree.
    pub(crate) fn shares_entries(&self, other: &Self) -> bool {
        self.entries.ptr_eq(&other.entries)
    }

    pub(crate) fn changed_keys<'a>(&'a self, preceding: &'a Self) -> impl Iterator<Item = &'a K>
    where
        V: PartialEq,
    {
        preceding
            .entries
            .diff(&self.entries)
            .map(|change| match change {
                DiffItem::Add(key, _)
                | DiffItem::Update { new: (key, _), .. }
                | DiffItem::Remove(key, _) => key,
            })
    }

    pub(crate) fn get<Q: Ord + ?Sized>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        self.entries.get(key).map(Arc::as_ref)
    }

    /// Retain one immutable record without retaining unrelated publication contents.
    pub(crate) fn get_shared<Q: Ord + ?Sized>(&self, key: &Q) -> Option<Arc<V>>
    where
        K: Borrow<Q>,
    {
        self.entries.get(key).cloned()
    }

    pub(crate) fn get_mut<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
    {
        self.entries.get_mut(key).map(Arc::make_mut)
    }

    pub(crate) fn contains_key<Q: Ord + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        self.entries.contains_key(key)
    }

    pub(crate) fn insert(&mut self, key: K, value: V) {
        self.entries.insert(key, Arc::new(value));
    }

    pub(crate) fn remove<Q: Ord + ?Sized>(&mut self, key: &Q)
    where
        K: Borrow<Q>,
    {
        self.entries.remove(key);
    }

    pub(crate) fn retain(&mut self, mut keep: impl FnMut(&K, &V) -> bool) {
        let preceding = self.clone();
        for (key, value) in preceding.iter() {
            if !keep(key, value) {
                self.remove(key);
            }
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.entries
            .iter()
            .map(|(key, value)| (key, value.as_ref()))
    }

    pub(crate) fn range_after<Q: Ord + ?Sized>(&self, after: &Q) -> impl Iterator<Item = (&K, &V)>
    where
        K: Borrow<Q>,
    {
        self.entries
            .range::<(std::ops::Bound<&Q>, std::ops::Bound<&Q>), Q>((
                std::ops::Bound::Excluded(after),
                std::ops::Bound::Unbounded,
            ))
            .map(|(key, value)| (key, value.as_ref()))
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = &K> {
        self.entries.keys()
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &V> {
        self.entries.values().map(Arc::as_ref)
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }
}

impl<K: Ord + Clone, V: Clone> FromIterator<(K, V)> for Records<K, V> {
    fn from_iter<T: IntoIterator<Item = (K, V)>>(values: T) -> Self {
        Self {
            entries: values
                .into_iter()
                .map(|(key, value)| (key, Arc::new(value)))
                .collect(),
        }
    }
}

impl<K: Ord + Clone, V: Clone> From<&Records<K, V>> for BTreeMap<K, V> {
    fn from(records: &Records<K, V>) -> Self {
        records
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }
}

/// What a stored value says about the key it is stored under.
///
/// A value that carries its own identity carries the key it is stored under: every mutation writes
/// a record under the key its value names. Only damaged storage holds one that names another, and
/// recovery refuses it before anything reads the record.
pub(crate) trait StoredUnder<K> {
    /// Whether this value can be the record stored under `key`.
    fn is_stored_under(&self, key: &K) -> bool;
}

/// Declares record values that name no key of their own, so any key may hold them.
macro_rules! stored_under_any_key {
    ($($value:ty),+ $(,)?) => {
        $(impl<K> StoredUnder<K> for $value {
            fn is_stored_under(&self, _: &K) -> bool {
                true
            }
        })+
    };
}

stored_under_any_key!(
    u64,
    (),
    ResourceCatalogEntry,
    nervix_models::ClusterNodeIncarnation,
    nervix_models::NodeLoss,
    nervix_models::DomainClockAuthority,
    crate::DomainMutationLease,
    crate::restore::DomainRestoreInstallation,
);

impl StoredUnder<nervix_models::ClusterNodeName> for nervix_models::CommittedNodeRecord {
    fn is_stored_under(&self, node: &nervix_models::ClusterNodeName) -> bool {
        self.record.identity().node_id() == node
    }
}

impl StoredUnder<DomainName> for nervix_models::DomainState {
    fn is_stored_under(&self, domain: &DomainName) -> bool {
        self.id == *domain
    }
}

impl StoredUnder<nervix_models::UserName> for crate::CommittedUser {
    fn is_stored_under(&self, name: &nervix_models::UserName) -> bool {
        self.record.name == *name
    }
}

impl StoredUnder<ResourceId> for ResourceVersion {
    fn is_stored_under(&self, id: &ResourceId) -> bool {
        self.id == *id
    }
}

impl StoredUnder<ResourceReplicaKey> for ResourceNodeStatus {
    fn is_stored_under(&self, key: &ResourceReplicaKey) -> bool {
        self.key == *key
    }
}

impl StoredUnder<ResourceUploadKey> for ResourceUpload {
    fn is_stored_under(&self, key: &ResourceUploadKey) -> bool {
        self.key == *key
    }
}

impl<K, V> Records<K, V>
where
    K: Ord + Clone + Serialize + DeserializeOwned,
    V: Clone + PartialEq + StorageEncode + StorageDecode,
{
    pub(crate) fn write_changes(
        &self,
        preceding: &Self,
        tag: u8,
        batch: &mut DurableBatch,
        keyspace: &fjall::Keyspace,
    ) -> io::Result<()> {
        for change in preceding.entries.diff(&self.entries) {
            match change {
                DiffItem::Add(key, value)
                | DiffItem::Update {
                    new: (key, value), ..
                } => {
                    batch.insert(keyspace, &encode_key(tag, key)?, value.as_ref())?;
                }
                DiffItem::Remove(key, _) => batch.remove(keyspace, &encode_key(tag, key)?)?,
            }
        }
        Ok(())
    }

    /// Every record stored under `tag` of the state machine's `keyspace`, refusing a key or a value
    /// no mutation writes. A read that fails reports a genuine failure through `failures`.
    pub(crate) fn load(
        tag: u8,
        keyspace: &fjall::Keyspace,
        failures: &LocalDatabaseFailures,
    ) -> io::Result<Self>
    where
        V: StoredUnder<K>,
    {
        let mut records = Self::default();
        for item in keyspace.prefix([tag]) {
            let (stored_key, stored_value) = item
                .into_inner()
                .stop_on_failure(
                    failures,
                    LocalDatabaseStore::ConsensusStateMachine,
                    LocalDatabaseOperation::Iterate,
                )
                .map_err(io::Error::other)?;
            let key = Self::decode_key(tag, &stored_key)?;
            let value: V = crate::storage_decode(&stored_value)?;
            if !value.is_stored_under(&key) {
                return Err(io::Error::other(StorageFailure::InvalidState));
            }
            records.insert(key, value);
        }
        Ok(records)
    }

    /// The key a stored record key names. Only the exact encoding of a key names it: trailing bytes
    /// or another spelling of the same key would let a second stored record claim the entry.
    fn decode_key(tag: u8, stored: &[u8]) -> io::Result<K> {
        let Some(encoded) = stored.get(1..) else {
            return Err(io::Error::other(StorageFailure::InvalidState));
        };
        let key: K = storekey::deserialize(encoded)
            .change_context(StorageFailure::InvalidState)
            .map_err(crate::durable_batch::storage_report_io)?;
        if encode_key(tag, &key)? != stored {
            return Err(io::Error::other(StorageFailure::InvalidState));
        }
        Ok(key)
    }
}

impl<O: Ord + Clone, K: Ord + Clone, V> Records<O, Records<K, V>>
where
    V: Clone + PartialEq + StorageEncode + StorageDecode,
{
    /// Persists the members that changed of every owner's records, each under the key `stored`
    /// gives a member of an owner.
    pub(crate) fn write_member_changes<S: Serialize>(
        &self,
        preceding: &Self,
        tag: u8,
        stored: impl Fn(&O, &K) -> S,
        batch: &mut DurableBatch,
        keyspace: &fjall::Keyspace,
    ) -> io::Result<()> {
        let none = Records::default();
        for change in preceding.entries.diff(&self.entries) {
            let (owner, before, after) = match change {
                DiffItem::Add(owner, members) => (owner, &none, members.as_ref()),
                DiffItem::Update {
                    old: (owner, before),
                    new: (_, after),
                } => (owner, before.as_ref(), after.as_ref()),
                DiffItem::Remove(owner, members) => (owner, members.as_ref(), &none),
            };
            for change in before.entries.diff(&after.entries) {
                match change {
                    DiffItem::Add(member, value)
                    | DiffItem::Update {
                        new: (member, value),
                        ..
                    } => {
                        let key = encode_key(tag, &stored(owner, member))?;
                        batch.insert(keyspace, &key, value.as_ref())?;
                    }
                    DiffItem::Remove(member, _) => {
                        let key = encode_key(tag, &stored(owner, member))?;
                        batch.remove(keyspace, &key)?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// The bytes a record of the family `tag` is stored under for `key`.
pub(crate) fn encode_key<K: Serialize>(tag: u8, key: &K) -> io::Result<Vec<u8>> {
    let mut encoded = vec![tag];
    encoded.extend(storekey::serialize(key).map_err(io::Error::other)?);
    Ok(encoded)
}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub(crate) struct ResourceCatalogEntry {
    next_version: NonZeroU64,
    pub(crate) labels: EntityLabels,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ResourceRecords {
    pub(crate) catalog: Records<ResourceCatalogKey, ResourceCatalogEntry>,
    pub(crate) versions: Records<ResourceId, ResourceVersion>,
    pub(crate) replicas: Records<ResourceReplicaKey, ResourceNodeStatus>,
    pub(crate) uploads: Records<ResourceUploadKey, ResourceUpload>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ResourceMutationError {
    #[error("resource '{}' does not exist in domain '{}'", .identifier.as_str(), .domain.as_str())]
    MissingCatalog {
        domain: DomainName,
        identifier: ResourceName,
    },
    #[error("resource '{}' in domain '{}' has exhausted its version sequence", .identifier.as_str(), .domain.as_str())]
    VersionSequenceExhausted {
        domain: DomainName,
        identifier: ResourceName,
    },
    #[error("resource upload identity '{}' has no assigned version", .0.identity)]
    MissingUpload(ResourceUploadKey),
    #[error(
        "resource upload identity '{}' is assigned version {}, not {}",
        .key.identity,
        .assigned_version,
        .received_version
    )]
    VersionMismatch {
        key: ResourceUploadKey,
        assigned_version: u64,
        received_version: u64,
    },
    #[error("resource upload replica does not describe a ready copy of the assigned version")]
    ReplicaMismatch,
    #[error(
        "version {version} of resource '{}' in domain '{}' lies outside its sequence, which \
         continues at {next_version}",
        .identifier.as_str(),
        .domain.as_str()
    )]
    OutsideSequence {
        domain: DomainName,
        identifier: ResourceName,
        version: u64,
        next_version: u64,
    },
    #[error(
        "version {version} of resource '{}' in domain '{}' is already published",
        .identifier.as_str(),
        .domain.as_str()
    )]
    VersionPublished {
        domain: DomainName,
        identifier: ResourceName,
        version: u64,
    },
    #[error(
        "resource upload identity '{}' is assigned version {} with digest {}, not {}",
        .key.identity,
        .version,
        .expected_checksum,
        .received_checksum
    )]
    DigestConflict {
        key: Box<ResourceUploadKey>,
        version: u64,
        expected_checksum: String,
        received_checksum: String,
    },
}

impl ResourceRecords {
    /// Refuses a recovered catalog that assigns one version to two uploads. Every mutation
    /// allocates a version of its own, and every reader of the catalog relies on that.
    pub(crate) fn check_recovered(&self) -> io::Result<()> {
        ResourceUploads::try_from_uploads(self.uploads.values().cloned())
            .map(|_| ())
            .change_context(StorageFailure::InvalidState)
            .map_err(crate::durable_batch::storage_report_io)
    }

    /// How many keyed records the catalog stores.
    pub(crate) fn stored_records(&self) -> Option<usize> {
        self.catalog
            .len()
            .checked_add(self.versions.len())?
            .checked_add(self.replicas.len())?
            .checked_add(self.uploads.len())
    }

    pub(crate) fn declares(&self, domain: &DomainName, identifier: &ResourceName) -> bool {
        self.catalog
            .contains_key(&ResourceCatalogKey::new(domain, identifier))
    }

    /// Declares `identifier` in `domain` with its version sequence at `next_version`, as a restore
    /// recreates an archived catalog: every lower number is either imported under its archived
    /// number or stays assigned to an upload the archive records as failed.
    pub(crate) fn restore_catalog(
        &mut self,
        domain: &DomainName,
        identifier: &ResourceName,
        next_version: NonZeroU64,
        labels: EntityLabels,
    ) {
        self.catalog.insert(
            ResourceCatalogKey::new(domain, identifier),
            ResourceCatalogEntry {
                next_version,
                labels,
            },
        );
    }

    /// Records an imported version under its archived number and publishes it with the leader's
    /// ready copy, in one change, so an imported number is never assigned without a copy to fetch.
    ///
    /// The number must lie below the sequence the restore declared, so no upload ever takes it,
    /// and must not already be published. Importing the same version under the same key again
    /// changes nothing.
    pub(crate) fn import_version(
        &mut self,
        key: &ResourceUploadKey,
        resource: &ResourceVersion,
        replica: &ResourceNodeStatus,
    ) -> Result<(), Report<ResourceMutationError>> {
        let version = resource.id.version;
        if resource.id.domain != key.domain || resource.id.identifier != key.identifier {
            return Err(Report::new(ResourceMutationError::ReplicaMismatch));
        }
        if replica.key.version_key().resource_id() != resource.id
            || replica.state != ResourceNodeState::Ready
            || replica.root_checksum.as_deref() != Some(resource.root_checksum.as_str())
        {
            return Err(Report::new(ResourceMutationError::ReplicaMismatch));
        }
        if let Some(upload) = self.uploads.get(key) {
            if upload.version != version {
                return Err(Report::new(ResourceMutationError::VersionMismatch {
                    key: key.clone(),
                    assigned_version: upload.version,
                    received_version: version,
                }));
            }
            if upload.state.root_checksum() != resource.root_checksum {
                return Err(Report::new(ResourceMutationError::DigestConflict {
                    key: Box::new(key.clone()),
                    version,
                    expected_checksum: upload.state.root_checksum().to_string(),
                    received_checksum: resource.root_checksum.clone(),
                }));
            }
            return Ok(());
        }
        let catalog_key = ResourceCatalogKey::new(&key.domain, &key.identifier);
        let Some(entry) = self.catalog.get(&catalog_key) else {
            return Err(Report::new(ResourceMutationError::MissingCatalog {
                domain: key.domain.clone(),
                identifier: key.identifier.clone(),
            }));
        };
        let next_version = entry.next_version.get();
        if version == 0 || version >= next_version {
            return Err(Report::new(ResourceMutationError::OutsideSequence {
                domain: key.domain.clone(),
                identifier: key.identifier.clone(),
                version,
                next_version,
            }));
        }
        if self.versions.contains_key(&resource.id) {
            return Err(Report::new(ResourceMutationError::VersionPublished {
                domain: key.domain.clone(),
                identifier: key.identifier.clone(),
                version,
            }));
        }
        self.versions.insert(resource.id.clone(), resource.clone());
        self.replicas.insert(replica.key.clone(), replica.clone());
        self.uploads.insert(
            key.clone(),
            ResourceUpload {
                key: key.clone(),
                version,
                state: ResourceUploadState::Applying {
                    root_checksum: resource.root_checksum.clone(),
                },
            },
        );
        Ok(())
    }

    pub(crate) fn ensure_catalog(
        &mut self,
        domain: &DomainName,
        identifier: &ResourceName,
        labels: &EntityLabels,
    ) {
        let key = ResourceCatalogKey::new(domain, identifier);
        if !self.catalog.contains_key(&key) {
            self.restore_catalog(domain, identifier, NonZeroU64::MIN, labels.clone());
        }
    }

    pub(crate) fn begin_upload(
        &mut self,
        key: &ResourceUploadKey,
        root_checksum: &str,
    ) -> Result<(), Report<ResourceMutationError>> {
        if let Some(upload) = self.uploads.get(key) {
            if upload.state.root_checksum() == root_checksum {
                return Ok(());
            }
            return Err(Report::new(ResourceMutationError::DigestConflict {
                key: Box::new(key.clone()),
                version: upload.version,
                expected_checksum: upload.state.root_checksum().to_string(),
                received_checksum: root_checksum.to_string(),
            }));
        }
        let catalog_key = ResourceCatalogKey::new(&key.domain, &key.identifier);
        let Some(entry) = self.catalog.get_mut(&catalog_key) else {
            return Err(Report::new(ResourceMutationError::MissingCatalog {
                domain: key.domain.clone(),
                identifier: key.identifier.clone(),
            }));
        };
        let version = entry.next_version.get();
        let next = entry.next_version.checked_add(1).ok_or_else(|| {
            Report::new(ResourceMutationError::VersionSequenceExhausted {
                domain: key.domain.clone(),
                identifier: key.identifier.clone(),
            })
        })?;
        entry.next_version = next;
        self.uploads.insert(
            key.clone(),
            ResourceUpload {
                key: key.clone(),
                version,
                state: ResourceUploadState::Applying {
                    root_checksum: root_checksum.to_string(),
                },
            },
        );
        Ok(())
    }

    pub(crate) fn publish_upload(
        &mut self,
        key: &ResourceUploadKey,
        resource: &ResourceVersion,
        replica: &ResourceNodeStatus,
    ) -> Result<(), Report<ResourceMutationError>> {
        let Some(upload) = self.uploads.get(key).cloned() else {
            return Err(Report::new(ResourceMutationError::MissingUpload(
                key.clone(),
            )));
        };
        if resource.id.domain != key.domain
            || resource.id.identifier != key.identifier
            || resource.id.version != upload.version
        {
            return Err(Report::new(ResourceMutationError::VersionMismatch {
                key: key.clone(),
                assigned_version: upload.version,
                received_version: resource.id.version,
            }));
        }
        if replica.key.version_key().resource_id() != resource.id
            || replica.state != ResourceNodeState::Ready
            || replica.root_checksum.as_deref() != Some(resource.root_checksum.as_str())
        {
            return Err(Report::new(ResourceMutationError::ReplicaMismatch));
        }

        if upload.state.root_checksum() != resource.root_checksum {
            return Err(Report::new(ResourceMutationError::DigestConflict {
                key: Box::new(key.clone()),
                version: upload.version,
                expected_checksum: upload.state.root_checksum().to_string(),
                received_checksum: resource.root_checksum.clone(),
            }));
        }

        if matches!(
            upload.state,
            ResourceUploadState::Completed { .. } | ResourceUploadState::Failed { .. }
        ) {
            return Ok(());
        }

        self.versions.insert(resource.id.clone(), resource.clone());
        self.replicas.insert(replica.key.clone(), replica.clone());
        self.uploads.insert(
            key.clone(),
            ResourceUpload {
                key: key.clone(),
                version: upload.version,
                state: ResourceUploadState::Applying {
                    root_checksum: resource.root_checksum.clone(),
                },
            },
        );
        Ok(())
    }

    pub(crate) fn complete_upload(
        &mut self,
        key: &ResourceUploadKey,
        outcome_revision: u64,
    ) -> Result<(), Report<ResourceMutationError>> {
        let Some(upload) = self.uploads.get(key).cloned() else {
            return Err(Report::new(ResourceMutationError::MissingUpload(
                key.clone(),
            )));
        };
        match upload.state {
            ResourceUploadState::Applying { root_checksum } => {
                self.uploads.insert(
                    key.clone(),
                    ResourceUpload {
                        key: key.clone(),
                        version: upload.version,
                        state: ResourceUploadState::Completed {
                            root_checksum,
                            outcome_revision,
                        },
                    },
                );
            }
            ResourceUploadState::Completed { .. } | ResourceUploadState::Failed { .. } => {}
        }
        Ok(())
    }

    pub(crate) fn fail_upload(
        &mut self,
        key: &ResourceUploadKey,
        outcome_revision: u64,
        reason: &str,
    ) -> Result<(), Report<ResourceMutationError>> {
        let Some(upload) = self.uploads.get(key).cloned() else {
            return Err(Report::new(ResourceMutationError::MissingUpload(
                key.clone(),
            )));
        };
        match upload.state {
            ResourceUploadState::Applying { root_checksum } => {
                self.uploads.insert(
                    key.clone(),
                    ResourceUpload {
                        key: key.clone(),
                        version: upload.version,
                        state: ResourceUploadState::Failed {
                            root_checksum,
                            outcome_revision,
                            reason: reason.to_string(),
                        },
                    },
                );
            }
            ResourceUploadState::Completed { .. } | ResourceUploadState::Failed { .. } => {}
        }
        Ok(())
    }
}

impl From<&ResourceRecords> for ResourceVersionStatus {
    fn from(resources: &ResourceRecords) -> Self {
        Self {
            next_version_by_resource: resources
                .catalog
                .iter()
                .map(|(key, entry)| ResourceVersionCounter {
                    domain: key.domain.clone(),
                    identifier: key.identifier.clone(),
                    next_version: entry.next_version.get(),
                })
                .collect(),
            versions: resources.versions.values().cloned().collect(),
            replicas: resources.replicas.values().cloned().collect(),
            uploads: ResourceUploads::try_from_uploads(resources.uploads.values().cloned())
                .assured(
                    "every mutation allocates an upload a version of its own, and recovery \
                     refuses a catalog that assigns one version twice",
                ),
        }
    }
}

#[cfg(test)]
mod tests {
    use nervix_primitives::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct Tracked {
        clones: Arc<AtomicUsize>,
    }
    impl Clone for Tracked {
        fn clone(&self) -> Self {
            self.clones.fetch_add(1, Ordering::Relaxed);
            Self {
                clones: self.clones.clone(),
            }
        }
    }

    #[test]
    fn a_new_revision_copies_only_the_record_mutated() {
        use meticulous::OptionExt as _;
        let clones = Arc::new(AtomicUsize::new(0));
        let preceding: Records<usize, Tracked> = (0..10_000)
            .map(|key| {
                (
                    key,
                    Tracked {
                        clones: clones.clone(),
                    },
                )
            })
            .collect();
        let mut next = preceding.clone();
        assert!(preceding.entries.ptr_eq(&next.entries));
        let record = next
            .get_mut(&123)
            .verified("the fixture populated every key below 10000");
        assert!(Arc::ptr_eq(&record.clones, &clones));
        assert_eq!(clones.load(Ordering::Relaxed), 1);
        assert!(!preceding.entries.ptr_eq(&next.entries));
        assert!(Arc::ptr_eq(
            preceding.entries.get(&124).verified("fixture key"),
            next.entries.get(&124).verified("fixture key")
        ));
    }
}
