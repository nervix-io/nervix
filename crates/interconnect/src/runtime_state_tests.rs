use std::collections::BTreeMap;

use nervix_models::{ModelKind, OwnershipStateComponent};
use strum::IntoEnumIterator as _;

use super::RuntimeStateKind;

#[test]
fn a_state_is_stored_exactly_when_the_declaration_replicates_it() {
    for component in OwnershipStateComponent::iter() {
        assert_eq!(
            RuntimeStateKind::of_component(component).is_some(),
            component.replication().is_replicated(),
            "{component:?}"
        );
    }
}

#[test]
fn every_replicated_state_is_stored_as_a_kind_of_its_own() {
    let mut stored = BTreeMap::new();
    for component in OwnershipStateComponent::iter() {
        let Some(kind) = RuntimeStateKind::of_component(component) else {
            continue;
        };
        if let Some(previous) = stored.insert(u8::from(kind), component) {
            panic!("{previous:?} and {component:?} are both stored as {kind:?}");
        }
    }
}

/// A recovery and a handoff carry a graph node's per-branch state by the one kind its branch
/// lifecycle names, so no kind may keep two.
#[test]
fn a_kind_keeps_at_most_one_replicated_state_per_branch() {
    for kind in ModelKind::iter() {
        let mut per_branch = Vec::new();
        for component in kind.kept_states() {
            if let Some(stored) = RuntimeStateKind::of_component(*component)
                && stored.is_branch_local()
            {
                per_branch.push(*component);
            }
        }
        assert!(
            per_branch.len() <= 1,
            "{kind:?} keeps {per_branch:?} per branch"
        );
        if !per_branch.is_empty() {
            assert!(
                kind.keeps_branch_lifecycle(),
                "{kind:?} keeps state per branch without the lifecycle that names its branches"
            );
        }
    }
}
