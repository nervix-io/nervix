//! Layer: test harness.
//! Owns: schedule generation and partitioned branch placement regressions.
//! May depend on: runtime state replication fixtures in the parent test module.
//! Must not know: edge protocols or production scheduling decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// Only the generation the committed schedule names for a branch is current. A branch
/// transition leaves every other branch in its lifetime, a transition of every branch replaces all
/// of them at once, and installing the same committed schedule again changes nothing.
#[test]
fn only_the_committed_generation_of_each_branch_is_current() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    let mut node = wasm_processor_node();
    let install = |node: &NodeSchedule| {
        runtime.install_schedule_state_identities(&ScheduledDomain::new(
            domain.clone(),
            vec![node.clone()],
            Vec::new(),
        ));
    };

    install(&node);
    let first_acme = guest_state_placement(&runtime, &domain, acme.clone());
    let first_beta = guest_state_placement(&runtime, &domain, beta.clone());
    assert!(runtime.runtime_state_placement_is_current(&first_acme));
    assert!(runtime.runtime_state_placement_is_current(&first_beta));

    let acme_fingerprint = acme
        .as_ref()
        .expect("the acme branch is concrete")
        .fingerprint();
    node.placement
        .begin_wasm_branch_state_generation(acme_fingerprint, None);
    install(&node);
    let second_acme = guest_state_placement(&runtime, &domain, acme.clone());
    assert_ne!(second_acme, first_acme);
    assert!(!runtime.runtime_state_placement_is_current(&first_acme));
    assert!(runtime.runtime_state_placement_is_current(&second_acme));
    assert_eq!(
        guest_state_placement(&runtime, &domain, beta.clone()),
        first_beta
    );
    assert!(runtime.runtime_state_placement_is_current(&first_beta));

    node.placement.begin_wasm_state_generation();
    install(&node);
    install(&node);
    let third_acme = guest_state_placement(&runtime, &domain, acme);
    let third_beta = guest_state_placement(&runtime, &domain, beta);
    for replaced in [&first_acme, &second_acme, &first_beta] {
        assert!(!runtime.runtime_state_placement_is_current(replaced));
    }
    assert_eq!(third_acme.state, third_beta.state);
    assert!(runtime.runtime_state_placement_is_current(&third_acme));
    assert!(runtime.runtime_state_placement_is_current(&third_beta));
}

/// A branch task that outlives a generation transition must not publish or persist its next
/// checkpoint: nothing restores the lifetime that checkpoint describes.
#[test]
fn a_checkpoint_of_a_replaced_generation_is_refused_before_it_is_published() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let mut node = wasm_processor_node();
    runtime.install_schedule_state_identities(&ScheduledDomain::new(
        domain.clone(),
        vec![node.clone()],
        Vec::new(),
    ));
    let placement = guest_state_placement(&runtime, &domain, string_branch_key("tenant", "acme"));
    let state = runtime
        .replicated_wasm_processor_state(placement)
        .expect("guest state should initialize");
    assert_eq!(
        runtime
            .wasm_checkpoint_boundary(&state)
            .expect("a checkpoint in the current generation is authorized"),
        WasmCheckpointBoundary::LocalStorage
    );

    node.placement.begin_wasm_state_generation();
    runtime.install_schedule_state_identities(&ScheduledDomain::new(
        domain,
        vec![node],
        Vec::new(),
    ));

    let refused = runtime
        .wasm_checkpoint_boundary(&state)
        .expect_err("a checkpoint of a replaced generation must be refused");
    assert!(matches!(
        refused.current_context(),
        StateReplicationError::Superseded { .. }
    ));
    assert!(refused.current_context().is_authority_rejection());
    assert_eq!(state.committed_revision(), 0);
}

/// Evicting a window branch of a partitioned window processor withdraws the state the evicting
/// partition unit retains for it, not the state of the same key under the processor's single unit.
#[nervix_primitives::test]
async fn evicting_a_window_branch_withdraws_the_state_of_the_unit_that_evicts_it() {
    let runtime = Runtime::default();
    let domain = DomainName::parse("payments").expect("the test domain is valid");
    let processor = ModelName::parse("pair_window").expect("the test processor is valid");
    let unit = nervix_models::Unit::partition(3);
    runtime.publish_unit_state_assignment(
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::WindowProcessor,
                processor.clone(),
            ),
            unit,
        ),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                inferencer_model: None,
                wasm_state_generations: None,
            },
            checkpoint_owners: None,
        },
    );
    let branch = crate::runtime::test_fixtures::string_branch_key("tenant", "beta");
    let placement = runtime
        .owner_state_placement_for_unit(
            &domain,
            RuntimeStateKind::WindowProcessor,
            ModelKind::WindowProcessor,
            processor.clone(),
            unit,
            branch.clone(),
        )
        .expect("the partition unit's window state is placed");
    runtime
        .replicated_window_processor_state(placement.clone())
        .expect("the partition unit retains the branch's window state");
    assert!(
        runtime
            .inner
            .replicated_window_processor_states
            .contains_key(&placement)
    );
    runtime.release_departed_branch_state(&placement);
    assert!(
        !runtime
            .inner
            .replicated_window_processor_states
            .contains_key(&placement),
        "the evicted branch's window state stays retained under its partition unit"
    );
}
