//! How a WASM processor's guest-state generations are stored through the actual state store.
//!
//! Layer: test harness.
//! - **Owns.** The recovery of committed generation transitions and their mutation-lease check.
//! - **Depends on.** The production state writer, the schedule vocabulary and the crash disk.
//! - **Must not know.** Placement decisions, runtime publication or Raft scheduling.

use super::*;

/// A WASM processor's guest-state generations are committed control-plane state. The transitions a
/// domain mutation publishes, a reset of one branch and then a generation for every branch, are
/// exactly what the store recovers after a restart, and a publication that does not hold the domain
/// mutation lease changes neither the stored generations nor anything else.
#[nervix_primitives::test]
async fn wasm_state_generation_transitions_survive_restart_and_require_the_mutation_lease()
-> TestResult {
    let mut harness = Harness::with_committed_parameters().await?;
    let domain = Harness::domain("tenant");
    let processor = NodeSchedule::new(
        Model::WasmProcessor(CreateWasmProcessor {
            labels: Default::default(),
            memory_request: None,
            name: WasmProcessorName::parse("guest")?,
            from: ProcessorInputs::single(RelayName::parse("input")?),
            output_routes: ProcessorOutputs::single(RelayName::parse("output")?),
            parametrized_by: NodeParametrization::unparametrized(),
            resource: ResourceName::parse("guest_bundle")?,
            resource_version: 1,
            file: "processors/guest.wasm".to_string(),
            limits: WasmProcessorLimits {
                max_fuel: NonZeroU64::MIN,
                max_memory_bytes: NonZeroU64::MIN,
                max_table_elements: 4_096,
            },
            error_arms: nervix_models::ErrorArms::NONE,
            rejected_state_policy: Default::default(),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
        }),
        SchemaFingerprint::from_digest([1; 32]),
    );
    let created = ScheduledDomain::new(domain.id.clone(), [processor.clone()], vec![]);
    harness
        .apply(
            2,
            ConsensusCommand::PutDomain {
                domain: Box::new(domain.clone()),
                mutation: None,
            },
        )
        .await?;
    let creation = harness.schedule_change(&domain.id, Some(&created));
    harness
        .apply(
            3,
            ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change: creation,
                mutation: None,
            },
        )
        .await?;
    let owner = nervix_models::UserName::parse("operator")?;
    let reference = Harness::command_reference(1);
    harness
        .apply(
            4,
            ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(crate::CommandExecution::applying(
                    reference.clone(),
                    owner.clone(),
                    Some(domain.id.clone()),
                    [7; 32],
                    nervix_models::Timestamp::from_unix_nanos(1_700_000_010_000_000_000),
                    crate::CommandExecutionEffect::CreateUser {
                        labels: nervix_models::EntityLabels::default(),
                        if_not_exists: false,
                        name: owner,
                        password_credential: PasswordCredential::from_parts(
                            210000, [51; 16], [51; 64],
                        )
                        .assured("the fixed credential has a bounded iteration count"),
                    },
                )),
                mutation_domains: BTreeSet::from([domain.id.clone()]),
                policy: Harness::command_policy(),
            },
        )
        .await?;
    let lease = {
        let state = harness.store.inner.state();
        let Some(execution) = state.command_executions.get(&reference) else {
            return Err("the admitted command must be recorded".into());
        };
        let Some(lease) = execution.domain_mutation(&domain.id) else {
            return Err("the admitted command must own the domain mutation".into());
        };
        lease.clone()
    };

    let branch = BranchKeyFingerprint::new([3; 32]);
    let mut transitioned = processor;
    transitioned.placement.begin_wasm_state_reset(
        nervix_models::CommandExecutionReference::parse("reset-branch")?,
        nervix_models::WasmStateResetScope::Branch(branch),
        nervix_models::WasmStateResetReason::Operator,
        None,
    );
    let branch_schedule = ScheduledDomain::new(domain.id.clone(), [transitioned.clone()], vec![]);
    transitioned.placement.begin_wasm_state_generation();
    let every_branch_schedule =
        ScheduledDomain::new(domain.id.clone(), [transitioned.clone()], vec![]);
    let branch_transition = harness.schedule_change(&domain.id, Some(&branch_schedule));
    harness
        .apply(
            5,
            ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change: branch_transition,
                mutation: Some(Box::new(lease.clone())),
            },
        )
        .await?;
    let rejected_transition = harness.schedule_change(&domain.id, Some(&every_branch_schedule));
    harness
        .apply(
            6,
            ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change: rejected_transition,
                mutation: None,
            },
        )
        .await?;
    assert_eq!(
        harness.store.inner.state().schedule.scheduled(&domain.id),
        Some(branch_schedule),
        "a generation transition published without the domain mutation lease must not apply"
    );
    let every_branch_transition = harness.schedule_change(&domain.id, Some(&every_branch_schedule));
    harness
        .apply(
            7,
            ConsensusCommand::ChangeDomainSchedule {
                tenure: None,
                change: every_branch_transition,
                mutation: Some(Box::new(lease)),
            },
        )
        .await?;

    let harness = harness.reopen().await?;
    let recovered = harness.store.inner.state();
    let recovered_schedule = recovered
        .schedule
        .scheduled(&domain.id)
        .ok_or("the committed schedule must recover")?;
    assert_eq!(recovered_schedule, every_branch_schedule);
    let Some(recovered_processor) = recovered_schedule.nodes().next() else {
        return Err("the recovered schedule must carry the WASM processor".into());
    };
    let Some(generations) = recovered_processor.placement.wasm_state_generations() else {
        return Err("the recovered WASM processor must carry its generations".into());
    };
    let third = WasmStateGeneration::try_from(3)?;
    assert_eq!(generations.of_branch(None), third);
    assert_eq!(generations.latest(), third);
    Ok(())
}
