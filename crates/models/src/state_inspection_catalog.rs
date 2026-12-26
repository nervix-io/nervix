//! The keys one unit of a materialized relay names while the relay's partitions move.
//!
//! Layer: vocabulary.
//! - **Owns.** Key membership and the inherited origins that tell which copy of a key is newest.
//! - **Depends on.** Opaque key fingerprints and committed inherited origins.
//! - **Must not know.** Runtime actors, checkpoints, coordinator policy or transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns inspection census vocabulary")
)]

use std::collections::{BTreeMap, BTreeSet, btree_map, btree_set};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{BranchKeyFingerprint, InheritedPartitionOrigin};

/// Direct censuses keep their fields-only set. Only inherited keys require origin witnesses.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum StateInspectionKeyCatalog {
    Direct(
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "processor or generator bookkeeping independently tracks branches; use branch-owned parts or the partition table in https://app.clickup.com/t/86bd1z1bj"
            )
        )]
        BTreeSet<BranchKeyFingerprint>,
    ),
    Inherited(
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "processor or generator bookkeeping independently tracks branches; use branch-owned parts or the partition table in https://app.clickup.com/t/86bd1z1bj"
            )
        )]
        Box<BTreeMap<BranchKeyFingerprint, Option<InheritedPartitionOrigin>>>,
    ),
}

impl Default for StateInspectionKeyCatalog {
    /// The catalog of a unit that holds no key.
    fn default() -> Self {
        Self::Direct(BTreeSet::new())
    }
}

impl StateInspectionKeyCatalog {
    pub fn len(&self) -> usize {
        match self {
            Self::Direct(keys) => keys.len(),
            Self::Inherited(keys) => keys.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn insert(&mut self, key: BranchKeyFingerprint, origin: Option<InheritedPartitionOrigin>) {
        match self {
            Self::Direct(keys) if origin.is_none() => {
                keys.insert(key);
            }
            Self::Direct(keys) => {
                #[cfg_attr(
                    nervix_lint,
                    expect(
                        nervix::branch_inversion,
                        reason = "processor or generator bookkeeping independently tracks branches; use branch-owned parts or the partition table in https://app.clickup.com/t/86bd1z1bj"
                    )
                )]
                let mut positions = std::mem::take(keys)
                    .into_iter()
                    .map(|key| (key, None))
                    .collect::<BTreeMap<_, _>>();
                positions.insert(key, origin);
                *self = Self::Inherited(Box::new(positions));
            }
            Self::Inherited(keys) => {
                keys.insert(key, origin);
            }
        }
    }

    pub fn origin(&self, key: &BranchKeyFingerprint) -> Option<InheritedPartitionOrigin> {
        match self {
            Self::Inherited(keys) => keys.get(key).copied().flatten(),
            Self::Direct(_) => None,
        }
    }

    /// Whether the unit named `key` and admitted it under exactly `origin`.
    pub fn names(
        &self,
        key: &BranchKeyFingerprint,
        origin: Option<InheritedPartitionOrigin>,
    ) -> bool {
        match self {
            Self::Direct(keys) => origin.is_none() && keys.contains(key),
            Self::Inherited(keys) => keys.get(key) == Some(&origin),
        }
    }

    pub fn fingerprints(&self) -> StateInspectionFingerprints<'_> {
        match self {
            Self::Direct(keys) => StateInspectionFingerprints::Direct(keys.iter()),
            Self::Inherited(keys) => StateInspectionFingerprints::Inherited(keys.keys()),
        }
    }
}

pub enum StateInspectionFingerprints<'a> {
    Direct(btree_set::Iter<'a, BranchKeyFingerprint>),
    Inherited(btree_map::Keys<'a, BranchKeyFingerprint, Option<InheritedPartitionOrigin>>),
}

impl<'a> Iterator for StateInspectionFingerprints<'a> {
    type Item = &'a BranchKeyFingerprint;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Direct(keys) => keys.next(),
            Self::Inherited(keys) => keys.next(),
        }
    }
}
