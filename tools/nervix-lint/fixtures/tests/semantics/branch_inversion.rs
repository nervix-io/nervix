//! Branch state stored in a processor-owned collection.

use std::collections::{BTreeMap as Lookup, BTreeSet};

use nervix_lint_fixtures::{
    BranchIncarnation, BranchKey, BranchSnapshot, BranchSortKey, BranchTask, PayloadRow,
    StoredPayload,
    branch_ownership::{LinkedBranches, NodePart},
};

pub struct BranchKeyWrapper(pub BranchKey);

pub struct Directory<K> {
    pub entries: Lookup<K, u32>,
    pub maximum: usize,
}

type BranchDirectory = Directory<BranchKey>;

pub struct Processor {
    pub timers: Lookup<Option<BranchKeyWrapper>, u32>,
    pub tasks: Vec<BranchTask>,
    pub tasks_with_data: Vec<(BranchTask, PayloadRow)>,
    pub tasks_with_stored_data: Vec<(BranchTask, StoredPayload)>,
    pub deadlines: Lookup<BranchIncarnation, u32>,
    pub sorted: Lookup<BranchSortKey, u32>,
    pub directory: BranchDirectory,
    pub parts_by_number: Lookup<u32, NodePart>,
    pub linked: Option<LinkedBranches>,
}

macro_rules! retained_state {
    () => {
        pub struct MacroBranchLists {
            pub branches: BTreeSet<BranchKey>,
        }
    };
}

retained_state!();

pub static GLOBAL: BTreeSet<BranchKey> = BTreeSet::new();

pub fn keyed_by_lifetime(snapshot: BranchSnapshot, timeouts: &mut Lookup<u64, u32>) {
    let lifetime = snapshot.incarnation;
    Lookup::insert(timeouts, lifetime, 1);
}
