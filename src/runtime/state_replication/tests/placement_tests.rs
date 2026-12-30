//! Layer: test harness.
//! Owns: schedule generation and partitioned branch placement regressions.
//! May depend on: runtime state replication fixtures in the parent test module.
//! Must not know: edge protocols or production scheduling decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// A branch's guest state is placed in the generation it runs: the one a reset of that branch
/// began, while the unit's generations still admit it, and every branch's otherwise. A reset of one
/// branch leaves every other branch in its lifetime, a transition of every branch replaces all of
/// them at once, and installing the same committed schedule again changes nothing.
#[test]
fn a_branch_runs_its_own_generation_until_every_branch_moves_on() {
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
    let in_generation = |branch: &Option<BranchKey>, own| {
        let unit = guest_state_placement(&runtime, &domain, branch.clone()).unit;
        runtime
            .run_wasm_state_placement_for_branch(
                &domain,
                named::<ModelName>("counting_guest"),
                unit,
                branch.clone(),
                own,
            )
            .expect("the installed schedule publishes the processor's generations")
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
    let request = CommandExecutionReference::parse("reset-acme").expect("a valid reference");
    assert!(node.placement.begin_wasm_state_reset(
        request,
        WasmStateResetScope::Branch(acme_fingerprint),
        WasmStateResetReason::Operator,
        None,
    ));
    let began = node
        .placement
        .units
        .values()
        .find_map(|unit| unit.wasm_state_reset.as_ref())
        .expect("the reset is published")
        .generation();
    install(&node);
    let second_acme = in_generation(&acme, Some(began));
    assert_ne!(second_acme, first_acme);
    assert!(runtime.runtime_state_placement_is_current(&second_acme));
    assert_eq!(in_generation(&beta, None), first_beta);
    assert!(runtime.runtime_state_placement_is_current(&first_beta));

    node.placement.begin_wasm_state_generation();
    install(&node);
    install(&node);
    let third_acme = in_generation(&acme, Some(began));
    let third_beta = in_generation(&beta, None);
    for replaced in [&first_acme, &second_acme, &first_beta] {
        assert!(!runtime.runtime_state_placement_is_current(replaced));
    }
    assert_eq!(third_acme.state, third_beta.state);
    assert!(runtime.runtime_state_placement_is_current(&third_acme));
    assert!(runtime.runtime_state_placement_is_current(&third_beta));
}

/// A branch task that outlives a generation transition must not save its guest again: nothing
/// restores the lifetime that save would belong to.
#[test]
fn a_save_of_a_replaced_generation_is_refused_before_the_guest_is_asked() {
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
    runtime
        .check_wasm_state_authority(&state)
        .expect("a save in the current generation is authorized");

    node.placement.begin_wasm_state_generation();
    runtime.install_schedule_state_identities(&ScheduledDomain::new(
        domain,
        vec![node],
        Vec::new(),
    ));

    let refused = runtime
        .check_wasm_state_authority(&state)
        .expect_err("a save of a replaced generation must be refused");
    assert!(matches!(
        refused.current_context(),
        StateReplicationError::Superseded { .. }
    ));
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

/// Forced recovery and ownership handoff resolve each WASM branch's checkpoint in the newer of
/// the generation its branch lifecycle lists and the generation its parametrizer partition's view
/// records for that exact incarnation, bounded by the unit's committed generations.
#[test]
fn handoff_and_recovery_place_a_reset_wasm_branch_in_the_newer_known_generation() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let processor = named::<ModelName>("counting_guest");
    let parametrizer = named::<ParametrizerName>("by_tenant");
    let unit = nervix_models::Unit::SINGLE;
    let acme = string_branch_key("tenant", "acme").expect("acme is concrete");
    let mut schedule = wasm_processor_node();
    let request = CommandExecutionReference::parse("reset-acme").expect("a valid reference");
    assert!(schedule.placement.begin_wasm_state_reset(
        request,
        WasmStateResetScope::Branch(acme.fingerprint()),
        WasmStateResetReason::Operator,
        None,
    ));
    let began = schedule
        .placement
        .units
        .values()
        .find_map(|scheduled| scheduled.wasm_state_reset.as_ref())
        .expect("the reset is published")
        .generation();
    let install = |schedule: &NodeSchedule| {
        runtime.install_schedule_state_identities(&ScheduledDomain::new(
            domain.clone(),
            vec![schedule.clone()],
            Vec::new(),
        ));
    };
    install(&schedule);

    let execution_node = ExecutionNode {
        identifier: processor.clone(),
        identity: NodeRef::new(ModelKind::WasmProcessor, processor.clone()),
        resolved_parametrization: Some(nervix_models::ResolvedParametrization::AwaitingTopology {
            parametrizer: parametrizer.clone(),
            schema: nervix_models::SchemaDefinition {
                name: named("tenant_key"),
                fields: Vec::new(),
            },
        }),
        schema_fingerprint: SchemaFingerprint::from_digest([5; 32]),
        inferencer_model: None,
        units: Default::default(),
        materialized_relay: false,
        parametrizer: None,
        ownership_state_components: Vec::new(),
        gate_relays: Vec::new(),
        executes_on_every_cluster_node: false,
        partition_transition: None,
    };
    let generation_of = |entry: &BranchSnapshotEntry<Option<BranchKey>>| {
        let placement = runtime
            .owner_branch_state_placement_for_entry(
                &domain,
                RuntimeStateKind::WasmProcessor,
                &execution_node,
                unit,
                entry,
            )
            .expect("the installed schedule publishes the processor's generations");
        let RuntimeState::WasmProcessor { generation, .. } = placement.state else {
            panic!("expected WASM processor state placement");
        };
        generation
    };

    // Case 1: lifecycle records generation 2 while no partition view is installed yet.
    let mut lifecycle_gen2 = nervix_models::BranchWasmStates::none();
    lifecycle_gen2.begin_generation(processor.clone(), began);
    let entry_with_lifecycle_gen2 = BranchSnapshotEntry {
        key: Some(acme.clone()),
        last_ingestion: Timestamp::from_unix_nanos(1),
        incarnation: 7,
        wasm: lifecycle_gen2,
        claimed_in: None,
    };
    assert_eq!(
        generation_of(&entry_with_lifecycle_gen2),
        began,
        "a lifecycle entry carrying a branch's reset generation selects that generation even \
         before the partition view arrives"
    );

    // Case 2: lifecycle is stale (generation 1) while the partition view already holds generation
    // 2 for incarnation 7.
    let partition = runtime.install_test_branch_partition(
        &domain,
        &parametrizer,
        unit,
        named::<ClusterNodeName>("node-2"),
        [(acme.clone(), 7)],
    );
    let mut partition_gen2 = nervix_models::BranchWasmStates::none();
    partition_gen2.begin_generation(processor.clone(), began);
    let publication = nervix_interconnect::BranchTablePublication {
        subject: partition.service.subject.clone(),
        follows: 1,
        version: 2,
        changes: vec![nervix_interconnect::BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(acme.clone())),
            incarnation: 7,
            kind: nervix_interconnect::BranchDecisionKind::Record,
            wasm: partition_gen2,
        }],
    };
    assert!(partition.service.publish(
        &publication,
        &crate::runtime::parametrizer_partition::FormerViews::default()
    ));

    let stale_lifecycle_entry = BranchSnapshotEntry {
        key: Some(acme.clone()),
        last_ingestion: Timestamp::from_unix_nanos(1),
        incarnation: 7,
        wasm: nervix_models::BranchWasmStates::none(),
        claimed_in: None,
    };
    assert_eq!(
        generation_of(&stale_lifecycle_entry),
        began,
        "a partition view recording generation 2 for the same incarnation overrides a stale \
         lifecycle entry"
    );

    // Case 3: a different incarnation ignores the partition view's record for incarnation 7.
    let other_incarnation_entry = BranchSnapshotEntry {
        key: Some(acme),
        last_ingestion: Timestamp::from_unix_nanos(1),
        incarnation: 8,
        wasm: nervix_models::BranchWasmStates::none(),
        claimed_in: None,
    };
    assert_eq!(
        generation_of(&other_incarnation_entry),
        WasmStateGeneration::FIRST,
        "a partition view record for incarnation 7 does not apply to incarnation 8"
    );

    // Case 4: an every-branch transition supersedes per-branch generation 2.
    schedule.placement.begin_wasm_state_generation();
    let every_branch = schedule
        .placement
        .wasm_state_generations()
        .expect("the schedule carries WASM generations")
        .default_generation();
    install(&schedule);
    assert_eq!(
        generation_of(&entry_with_lifecycle_gen2),
        every_branch,
        "every-branch transitions supersede per-branch generations"
    );
    assert_eq!(generation_of(&stale_lifecycle_entry), every_branch);
}
