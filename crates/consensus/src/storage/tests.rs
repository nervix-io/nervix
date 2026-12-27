//! Recovery and publication checks through the Raft storage traits.

#[cfg(not(any(feature = "shuttle", feature = "loom")))]
mod blocking_admission_tests;
mod cluster_identity_tests;
mod keyspace_name_tests;
mod licensing_tests;
mod local_database_tests;
mod log_read_charge_tests;
mod management_working_set_tests;
mod placement_tests;
mod schedule_record_tests;

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    time::Duration,
};

use nervix_execution::{ExecutionConfig, MemoryBudgets, OperationLimits};
use nervix_models::{
    AckMode, BranchKeyFingerprint, ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName,
    CreateWasmProcessor, DomainConfig, DomainName, DomainPace, DomainStartPoint, DomainState,
    DomainStatus, DomainWrites, Model, NodeParametrization, NodeSchedule, PasswordCredential,
    PasswordIterations, ProcessorInputs, ProcessorOutputs, RelayName, ResourceName,
    ResourceNodeState, ResourceNodeStatus, ResourceReplicaKey, ScheduledDomain, SchemaFingerprint,
    WasmProcessorLimits, WasmProcessorName, WasmStateGeneration,
};
use openraft::{
    entry::RaftEntry as _, storage::RaftLogStorageExt as _, type_config::TypeConfigExt as _,
    vote::RaftLeaderId as _,
};
use tempfile::TempDir;
use ubyte::ByteUnit;

use super::*;
use crate::{
    ConsensusCommand, ConsensusResponse,
    durable_batch::{CommitBackend, Mutation},
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[nervix_primitives::test]
async fn password_work_and_complete_credentials_survive_recovery() -> TestResult {
    let mut harness = Harness::new().await?;
    let parameters = nervix_models::ClusterParameterValues::resolve(
        nervix_models::ClusterParameterSeedValues {
            password_iterations: Some(PasswordIterations::MINIMUM),
            ..Default::default()
        },
    )?;
    harness
        .apply(
            1,
            ConsensusCommand::SeedClusterParameters {
                values: Box::new(parameters),
            },
        )
        .await?;
    let mut expected = BTreeMap::new();
    for (index, name, iterations, seed) in [(2, "first", 1000, 1), (3, "second", 2000, 2)] {
        let user = crate::UserRecord {
            labels: nervix_models::EntityLabels::default(),
            name: nervix_models::UserName::parse(name)?,
            password_credential: PasswordCredential::from_parts(
                iterations, [seed; 16], [seed; 64],
            )?,
        };
        expected.insert(user.name.clone(), user.clone());
        harness
            .apply(
                index,
                ConsensusCommand::CreateUser {
                    user: Box::new(user),
                },
            )
            .await?;
    }
    let unchanged = crate::UserRecord {
        labels: nervix_models::EntityLabels::default(),
        name: nervix_models::UserName::parse("first")?,
        password_credential: PasswordCredential::from_parts(3000, [3; 16], [3; 64])?,
    };
    harness
        .apply(
            4,
            ConsensusCommand::CreateUser {
                user: Box::new(unchanged),
            },
        )
        .await?;
    let harness = harness.reopen().await?;
    let state = harness.store.inner.state();
    assert_eq!(state.password_work.map(|cost| cost.get().get()), Some(2000));
    assert_eq!(state.user_records(), expected);
    assert_eq!(
        state.parameters.map(|record| record.values),
        Some(parameters)
    );
    Ok(())
}

#[nervix_primitives::test]
async fn restore_installation_authority_and_start_gate_survive_restart() -> TestResult {
    use nervix_models::{
        ArchiveDigest, Restore, RestoreArchive, RestoreMode, RestoreScope, RestoreState,
        RestoreStep,
    };

    use crate::{
        CommandExecution, CommandExecutionEffect, LeaderTenure, RestoreExecution, RestoreStepEffect,
    };
    let mut harness = Harness::new().await?;
    let domain = DomainName::parse("restored")?;
    let reference = Harness::command_reference(1);
    let execution = CommandExecution::applying(
        reference.clone(),
        nervix_models::UserName::parse("operator")?,
        None,
        [1; 32],
        nervix_models::Timestamp::from_unix_nanos(1_700_000_010_000_000_000),
        CommandExecutionEffect::Restore(Box::new(RestoreExecution::new(
            Restore {
                scope: RestoreScope::Domain {
                    domain: domain.clone(),
                    target: None,
                },
                source: "archive.nvxb".into(),
                mode: RestoreMode::Apply,
                state: RestoreState::All,
                lifecycle: nervix_models::RestoreLifecycle::Stopped,
            },
            RestoreArchive {
                total_bytes: NonZeroU64::MIN,
                digest: ArchiveDigest::from_bytes([1; 32]),
            },
        ))),
    );
    harness
        .apply(
            1,
            ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(execution),
                mutation_domains: BTreeSet::from([domain.clone()]),
                policy: Harness::command_policy(),
            },
        )
        .await?;
    harness
        .apply(
            2,
            ConsensusCommand::ApplyRestoreStep {
                reference: reference.clone(),
                step: RestoreStep::CreateDomain(domain.clone()),
                effect: Box::new(RestoreStepEffect::Domain {
                    state: Box::new(Harness::domain("restored")),
                    resources: vec![],
                }),
            },
        )
        .await?;
    harness
        .apply(
            3,
            ConsensusCommand::ApplyRestoreStep {
                reference: reference.clone(),
                step: RestoreStep::ImportResources(domain.clone()),
                effect: Box::new(RestoreStepEffect::Completion),
            },
        )
        .await?;
    let tenure = LeaderTenure {
        leader_id: Harness::node(),
        term: 3,
    };
    harness
        .apply(
            4,
            ConsensusCommand::BeginRestoreStateInstallation {
                reference: reference.clone(),
                domain: domain.clone(),
                tenure: tenure.clone(),
            },
        )
        .await?;
    let mut harness = harness.reopen().await?;
    let state = harness.store.inner.state();
    let Some(crate::restore::DomainRestoreInstallation::Installing(authority)) =
        state.domain_restore_installations.get(&domain)
    else {
        panic!("installation authority must recover");
    };
    let authority = authority.clone();
    assert_eq!(authority.generation, 4);
    assert!(crate::restore::validate_restored_domain_start(&state, &domain).is_err());
    harness
        .store
        .inner
        .with_restore_state_installation(&domain, &authority, || Some(tenure.clone()), || ())
        .assured("current authority enters mutation boundary");
    assert!(
        harness
            .store
            .inner
            .with_restore_state_installation(
                &domain,
                &authority,
                || None,
                || panic!("no leader cannot mutate")
            )
            .is_err()
    );
    let successor = LeaderTenure {
        leader_id: ClusterNodeName::parse("node-2")?,
        term: 4,
    };
    assert!(
        harness
            .store
            .inner
            .with_restore_state_installation(
                &domain,
                &authority,
                || Some(successor),
                || panic!("stale tenure cannot mutate")
            )
            .is_err()
    );
    harness
        .apply(
            5,
            ConsensusCommand::BeginRestoreStateInstallation {
                reference: reference.clone(),
                domain: domain.clone(),
                tenure: tenure.clone(),
            },
        )
        .await?;
    assert!(
        harness
            .store
            .inner
            .with_restore_state_installation(
                &domain,
                &authority,
                || Some(tenure.clone()),
                || panic!("stale generation cannot mutate")
            )
            .is_err()
    );
    let state = harness.store.inner.state();
    let Some(crate::restore::DomainRestoreInstallation::Installing(current)) =
        state.domain_restore_installations.get(&domain)
    else {
        panic!("new authority was admitted");
    };
    harness
        .apply(
            6,
            ConsensusCommand::ApplyRestoreStep {
                reference,
                step: RestoreStep::ApplyModels(domain.clone()),
                effect: Box::new(RestoreStepEffect::InstalledState {
                    authority: current.clone(),
                    clock: None,
                }),
            },
        )
        .await?;
    let harness = harness.reopen().await?;
    crate::restore::validate_restored_domain_start(&harness.store.inner.state(), &domain)
        .assured("completed installation releases durable start gate");
    assert!(
        harness
            .store
            .inner
            .with_restore_state_installation(
                &domain,
                &authority,
                || Some(tenure),
                || panic!("completed installation cannot mutate")
            )
            .is_err()
    );
    Ok(())
}

struct Harness {
    directory: TempDir,
    store: FjallStore,
    executor: Executor,
    licensing: crate::LicensingEnvironment,
}

#[nervix_primitives::test]
async fn a_snapshot_revokes_a_skipped_credential_and_keeps_the_original_rotation_outcome()
-> TestResult {
    use nervix_models::{CredentialRevision, Timestamp, UserName};

    use crate::{CommandExecution, CommandExecutionEffect, CommandExecutionState, UserRecord};

    let mut source = Harness::with_committed_parameters().await?;
    let mut target = Harness::with_committed_parameters().await?;
    let name = UserName::parse("operator")?;
    let first = UserRecord {
        name: name.clone(),
        password_credential: PasswordCredential::from_parts(1000, [1; 16], [1; 64])?,
        labels: serde_json::from_value(serde_json::json!({"team": "operations"}))?,
    };
    for node in [&mut source, &mut target] {
        nervix_primitives::task::consume_budget().await;
        node.apply(
            2,
            ConsensusCommand::CreateUser {
                user: Box::new(first.clone()),
            },
        )
        .await?;
    }
    let authentication = target
        .store
        .inner
        .authenticate_current_credential(name.clone(), CredentialRevision::at_revision(2))
        .assured("the destination has applied the original account");
    let at = Timestamp::from_unix_nanos(1_700_000_010_000_000_000);
    let change = |reference,
                  authenticated_at,
                  seed|
     -> Result<ConsensusCommand, Box<dyn std::error::Error>> {
        let effect = CommandExecutionEffect::SetUserPassword {
            name: name.clone(),
            password_credential: PasswordCredential::from_parts(1000, [seed; 16], [seed; 64])?,
            authenticated_at: CredentialRevision::at_revision(authenticated_at),
        };
        let execution = CommandExecution::applying(
            Harness::command_reference(reference),
            name.clone(),
            None,
            [seed; 32],
            at,
            effect,
        );
        Ok(ConsensusCommand::AdmitCommandExecution {
            execution: Box::new(execution),
            mutation_domains: BTreeSet::new(),
            policy: Harness::command_policy(),
        })
    };
    source.apply(3, change(1, 2, 2)?).await?;
    source.apply(4, change(2, 3, 3)?).await?;
    source.apply(5, change(1, 4, 2)?).await?;
    let snapshot = source.store.build_snapshot().await?;
    let staged = target.receive(&snapshot.snapshot).await?;
    target
        .store
        .install_snapshot(&snapshot.meta, staged)
        .await?;

    let revoked = nervix_primitives::declare_timer!(
        deadline,
        "bounds the test's wait for a published snapshot to end a credential",
        nervix_primitives::time::timeout(Duration::from_secs(30), authentication.revoked())
    )
    .await?;
    assert_eq!(
        revoked.command, None,
        "the snapshot skipped the credential that issued the last change"
    );
    assert!(authentication.while_current(|| ()).is_none());
    assert!(
        target
            .store
            .inner
            .authenticate_current_credential(name.clone(), CredentialRevision::at_revision(2))
            .is_none()
    );
    let target = target.reopen().await?;
    let recovered = target.store.inner.state();
    let user = recovered
        .users
        .get(&name)
        .assured("the snapshot installed the user");
    assert_eq!(user.record.labels, first.labels);
    assert_eq!(
        user.record.password_credential,
        PasswordCredential::from_parts(1000, [3; 16], [3; 64])?
    );
    assert_eq!(user.credential_revision, CredentialRevision::at_revision(4));
    let execution = recovered
        .command_executions
        .get(&Harness::command_reference(1))
        .assured("the admitted rotation's outcome survives the snapshot");
    assert!(matches!(
        execution.state,
        CommandExecutionState::Finished {
            outcome_revision: 3,
            ..
        }
    ));
    assert_eq!(
        execution.password_credential(),
        Some(&PasswordCredential::from_parts(1000, [2; 16], [2; 64])?)
    );
    Ok(())
}

impl Harness {
    /// The change that leaves `domain` scheduled as `after`, planned from the applied state.
    fn schedule_change(
        &self,
        domain: &DomainName,
        after: Option<&ScheduledDomain>,
    ) -> Box<crate::DomainChange> {
        let inputs = self.store.inner.state().domain_planning_inputs(domain);
        Box::new(inputs.placement_change(after))
    }

    fn command_reference(index: u64) -> nervix_models::CommandExecutionReference {
        nervix_models::CommandExecutionReference::parse(format!(
            "018bcfe5-6800-7000-8000-{index:012x}"
        ))
        .assured("the test command reference is a UUIDv7 value")
    }

    fn command_policy() -> crate::CommandExecutionAdmissionPolicy {
        crate::CommandExecutionAdmissionPolicy::at(
            nervix_models::Timestamp::from_unix_nanos(1_700_000_010_000_000_000),
            Duration::from_secs(60),
            65_536,
        )
    }

    async fn new() -> Result<Self, Box<dyn std::error::Error>> {
        Self::with_executor(Executor::default()).await
    }
    async fn with_committed_parameters() -> Result<Self, Box<dyn std::error::Error>> {
        let mut harness = Self::new().await?;
        harness
            .apply(
                1,
                ConsensusCommand::SeedClusterParameters {
                    values: Box::new(nervix_models::ClusterParameterValues::resolve(
                        Default::default(),
                    )?),
                },
            )
            .await?;
        Ok(harness)
    }
    async fn with_executor(executor: Executor) -> Result<Self, Box<dyn std::error::Error>> {
        Self::with_licensing(executor, crate::LicensingEnvironment::default()).await
    }
    async fn with_licensing(
        executor: Executor,
        licensing: crate::LicensingEnvironment,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Self::open(tempfile::tempdir()?, executor, licensing).await
    }
    async fn reopen(self) -> Result<Self, Box<dyn std::error::Error>> {
        let Self {
            directory,
            store,
            executor,
            licensing,
        } = self;
        drop(store);
        Self::open(directory, executor, licensing).await
    }
    /// Opens the store the database in `directory` holds, with no owner for its failures.
    async fn open(
        directory: TempDir,
        executor: Executor,
        licensing: crate::LicensingEnvironment,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let store = FjallStore::from_database(
            Database::builder(directory.path()).open()?,
            executor.clone(),
            crate::RaftOperationSettings::default(),
            crate::RaftRetentionSettings::default(),
            licensing.clone(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Consensus),
        )
        .await?;
        Ok(Self {
            directory,
            store,
            executor,
            licensing,
        })
    }
    fn node() -> ClusterNodeName {
        use meticulous::ResultExt as _;
        ClusterNodeName::parse("node-1").assured("the fixture uses a valid literal node name")
    }
    fn log_id(index: u64) -> LogIdOf {
        LogIdOf::new(
            openraft::type_config::alias::CommittedLeaderIdOf::<TypeConfig>::new(3, Self::node()),
            index,
        )
    }
    fn domain(name: &str) -> DomainState {
        use meticulous::ResultExt as _;
        DomainState {
            labels: nervix_models::EntityLabels::default(),
            id: DomainName::try_from(name).assured("the fixture generates identifier-shaped names"),
            config: DomainConfig {
                pace: DomainPace::Unpaced,
            },
            status: DomainStatus::Stopped,
            start_version: 0,
            last_start: DomainStartPoint::Resume,
            clock: None,
            stop: None,
        }
    }
    /// Copy one generation's sections into this store the way an arriving transfer does.
    async fn receive(&self, source: &SealedSnapshot) -> Result<SealedSnapshot, io::Error> {
        let manifest = source.manifest().clone();
        let generation = self.store.claim_snapshot_generation();
        for index in 0..manifest.section_count {
            let bytes = source.section(index).await?;
            self.store
                .stage_snapshot_section(generation, index, bytes)
                .await?;
        }
        Ok(self.store.open_staged_snapshot(SnapshotManifest {
            generation,
            ..manifest
        }))
    }

    async fn read_sections(snapshot: &SealedSnapshot) -> Result<Vec<Vec<u8>>, io::Error> {
        let mut sections = Vec::new();
        for index in 0..snapshot.manifest().section_count {
            sections.push(snapshot.section(index).await?);
        }
        Ok(sections)
    }

    fn stored_generations(&self) -> Result<BTreeSet<u64>, io::Error> {
        let mut generations = BTreeSet::new();
        for item in self.store.inner.snapshot.iter() {
            let key = item.key().map_err(io::Error::other)?;
            if let Some(generation) = section_generation(&key) {
                generations.insert(generation);
            }
        }
        Ok(generations)
    }

    fn entry(index: u64, command: ConsensusCommand) -> EntryOf<TypeConfig> {
        EntryOf::<TypeConfig> {
            log_id: Self::log_id(index),
            payload: EntryPayload::Normal(command),
        }
    }
    /// Admit one command execution whose stored statement carries `bytes` of source, so the
    /// write that stores it charges a known share of its batch.
    fn admission(index: u64, bytes: usize) -> Result<ConsensusCommand, Box<dyn std::error::Error>> {
        let owner = nervix_models::UserName::parse("operator")?;
        Ok(ConsensusCommand::AdmitCommandExecution {
            execution: Box::new(crate::CommandExecution::applying(
                Self::command_reference(index),
                owner.clone(),
                None,
                [0; 32],
                nervix_models::Timestamp::from_unix_nanos(1_700_000_010_000_000_000),
                crate::CommandExecutionEffect::Statement {
                    source: "x".repeat(bytes),
                    statement: Box::new(nervix_models::Statement::ShowClusterStatus(
                        nervix_models::ShowClusterStatus,
                    )),
                },
            )),
            mutation_domains: BTreeSet::new(),
            policy: Self::command_policy(),
        })
    }
    fn admissions(
        end: u64,
        bytes: usize,
    ) -> Result<Vec<EntryOf<TypeConfig>>, Box<dyn std::error::Error>> {
        let mut entries = Vec::new();
        for index in 1..=end {
            entries.push(Self::entry(index, Self::admission(index, bytes)?));
        }
        Ok(entries)
    }
    async fn apply(&mut self, index: u64, command: ConsensusCommand) -> io::Result<()> {
        self.store
            .apply(futures_util::stream::iter([Ok((
                Self::entry(index, command),
                None,
            ))]))
            .await
    }
    async fn append(&mut self, end: u64) -> io::Result<()> {
        self.store
            .blocking_append(
                (1..=end).map(|index| EntryOf::<TypeConfig>::new_blank(Self::log_id(index))),
            )
            .await
            .map_err(io::Error::other)
    }
}

#[nervix_primitives::test]
async fn node_admission_fence_recovers_after_reopen() -> TestResult {
    let mut harness = Harness::new().await?;
    let identity = ClusterNodeIdentity::new(
        ClusterNodeName::parse("node-2")?,
        ClusterNodeIncarnation::new(7),
    );
    harness
        .apply(
            1,
            ConsensusCommand::FenceNodeAdmission {
                identity: identity.clone(),
            },
        )
        .await?;

    let harness = harness.reopen().await?;
    assert_eq!(
        harness
            .store
            .inner
            .state()
            .node_admission_fences
            .get(identity.node_id()),
        Some(&identity.incarnation())
    );
    Ok(())
}

/// A WASM processor's guest-state generations are committed control-plane state. The transitions a
/// domain mutation publishes, for one branch and then for every branch, are exactly what the
/// store recovers after a restart, and a publication that does not hold the domain mutation lease
/// changes neither the stored generations nor anything else.
#[nervix_primitives::test]
async fn wasm_state_generation_transitions_survive_restart_and_require_the_mutation_lease()
-> TestResult {
    let mut harness = Harness::with_committed_parameters().await?;
    let domain = Harness::domain("tenant");
    let processor = NodeSchedule::new(
        Model::WasmProcessor(CreateWasmProcessor {
            labels: Default::default(),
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
    transitioned
        .placement
        .begin_wasm_branch_state_generation(branch, None);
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
    assert_eq!(generations.of_branch(Some(&branch)), third);
    Ok(())
}

#[nervix_primitives::test]
async fn record_state_and_applied_position_recover_together_at_each_boundary() -> TestResult {
    for boundary in [StorageBoundary::BeforeCommit, StorageBoundary::AfterSync] {
        nervix_primitives::task::consume_budget().await;
        let mut harness = Harness::with_committed_parameters().await?;
        let domain = Harness::domain("tenant");
        let schedule = ScheduledDomain::new(domain.id.clone(), [], vec![]);
        harness
            .apply(
                2,
                ConsensusCommand::PutDomain {
                    domain: Box::new(domain.clone()),
                    mutation: None,
                },
            )
            .await?;
        let change = harness.schedule_change(&domain.id, Some(&schedule));
        harness
            .apply(
                3,
                ConsensusCommand::ChangeDomainSchedule {
                    tenure: None,
                    change,
                    mutation: None,
                },
            )
            .await?;
        let preceding = harness.store.inner.state();
        let domain_watch = harness.store.inner.domain_tx.subscribe();
        let schedule_watch = harness.store.inner.schedule_tx.subscribe();
        let mut changed_domain = domain.clone();
        changed_domain.status = DomainStatus::Running;
        let command = ConsensusCommand::PutDomain {
            domain: Box::new(changed_domain.clone()),
            mutation: None,
        };
        harness
            .store
            .inner
            .faults
            .fail_next(command.to_string(), boundary);
        assert!(harness.apply(4, command).await.is_err());
        assert_eq!(harness.store.inner.state(), preceding);
        assert!(!domain_watch.has_changed()?);
        assert!(!schedule_watch.has_changed()?);
        assert!(
            harness
                .store
                .save_vote(&VoteOf::new(9, Harness::node()))
                .await
                .is_err()
        );
        drop(domain_watch);
        drop(schedule_watch);
        let mut harness = harness.reopen().await?;
        let recovered = harness.store.inner.state();
        match boundary {
            StorageBoundary::BeforeCommit => assert_eq!(recovered, preceding),
            StorageBoundary::AfterSync => {
                assert_eq!(
                    recovered.domains.get(&changed_domain.id),
                    Some(&changed_domain)
                );
                assert_eq!(
                    recovered.schedule.scheduled(&changed_domain.id),
                    Some(schedule)
                );
                assert_eq!(recovered.runtime_revision, 4);
                assert_eq!(
                    harness.store.applied_state().await?.0,
                    Some(Harness::log_id(4))
                );
            }
        }
    }
    Ok(())
}

#[nervix_primitives::test]
async fn votes_appends_and_commit_positions_report_failures_and_recover_durable_values()
-> TestResult {
    for operation in ["vote", "append", "committed"] {
        nervix_primitives::task::consume_budget().await;
        for boundary in [StorageBoundary::BeforeCommit, StorageBoundary::AfterSync] {
            nervix_primitives::task::consume_budget().await;
            let mut harness = Harness::new().await?;
            harness
                .store
                .inner
                .faults
                .fail_next(operation.to_owned(), boundary);
            let result = match operation {
                "vote" => {
                    harness
                        .store
                        .save_vote(&VoteOf::new(3, Harness::node()))
                        .await
                }
                "append" => {
                    let (tx, rx) = TypeConfig::oneshot();
                    harness
                        .store
                        .append(
                            (1..=2).map(|index| {
                                EntryOf::<TypeConfig>::new_blank(Harness::log_id(index))
                            }),
                            IOFlushed::signal(tx),
                        )
                        .await?;
                    rx.await.map_err(io::Error::other)?
                }
                _ => harness.store.save_committed(Some(Harness::log_id(1))).await,
            };
            assert!(
                result.is_err(),
                "{operation} must report the failed boundary"
            );
            harness.store.wait_for_idle().await?;
            let mut harness = harness.reopen().await?;
            let expected = boundary == StorageBoundary::AfterSync;
            match operation {
                "vote" => assert_eq!(
                    harness
                        .store
                        .get_log_reader()
                        .await
                        .read_vote()
                        .await?
                        .is_some(),
                    expected
                ),
                "append" => {
                    let entries = harness
                        .store
                        .get_log_reader()
                        .await
                        .try_get_log_entries(..)
                        .await?;
                    let indexes = entries
                        .iter()
                        .map(|entry| entry.log_id.index)
                        .collect::<Vec<_>>();
                    if expected {
                        assert_eq!(indexes, vec![1, 2]);
                    } else {
                        assert!(indexes.is_empty());
                    }
                }
                _ => assert_eq!(harness.store.read_committed().await?.is_some(), expected),
            }
        }
    }
    Ok(())
}

#[nervix_primitives::test]
async fn responses_and_notifications_wait_for_storage_on_a_single_async_worker() -> TestResult {
    for operation in ["vote", "append", "committed", "put-domain:tenant"] {
        nervix_primitives::task::consume_budget().await;
        let harness = Harness::new().await?;
        let pause = harness
            .store
            .inner
            .faults
            .pause_next(operation.to_owned(), StorageBoundary::BeforeCommit);
        let notifications = harness.store.inner.domain_tx.subscribe();
        let mut store = harness.store.clone();
        let task = nervix_primitives::task::spawn(async move {
            match operation {
                "vote" => store.save_vote(&VoteOf::new(3, Harness::node())).await,
                "append" => store
                    .blocking_append([EntryOf::<TypeConfig>::new_blank(Harness::log_id(1))])
                    .await
                    .map_err(io::Error::other),
                "committed" => store.save_committed(Some(Harness::log_id(1))).await,
                _ => {
                    store
                        .apply(futures_util::stream::iter([Ok((
                            Harness::entry(
                                1,
                                ConsensusCommand::PutDomain {
                                    domain: Box::new(Harness::domain("tenant")),
                                    mutation: None,
                                },
                            ),
                            None,
                        ))]))
                        .await
                }
            }
        });
        nervix_primitives::time::timeout(Duration::from_secs(10), pause.entered()).await?;
        assert!(
            !task.is_finished(),
            "{operation} acknowledged before the durable write"
        );
        assert!(!notifications.has_changed()?);
        assert_eq!(harness.store.inner.state().last_applied_log_id, None);
        pause.release();
        task.await??;
    }
    Ok(())
}

#[nervix_primitives::test]
async fn a_committed_range_is_published_once_after_its_single_durable_write() -> TestResult {
    let harness = Harness::new().await?;
    let mut entries = Vec::new();
    for (index, name) in [(1, "first"), (2, "second"), (3, "third")] {
        entries.push(Ok((
            Harness::entry(
                index,
                ConsensusCommand::PutDomain {
                    domain: Box::new(Harness::domain(name)),
                    mutation: None,
                },
            ),
            None,
        )));
    }
    // Writing entry by entry would already have published the first two entries by the time the
    // last entry's commit is held.
    let pause = harness
        .store
        .inner
        .faults
        .pause_next("put-domain:third".to_owned(), StorageBoundary::BeforeCommit);
    let notifications = harness.store.inner.domain_tx.subscribe();
    let mut store = harness.store.clone();
    let task = nervix_primitives::task::spawn(async move {
        store.apply(futures_util::stream::iter(entries)).await
    });
    nervix_primitives::time::timeout(Duration::from_secs(10), pause.entered()).await?;
    assert!(
        !task.is_finished(),
        "the range was acknowledged before its durable write"
    );
    assert_eq!(
        harness.store.inner.state().last_applied_log_id,
        None,
        "an entry was published before the write that stores the whole range"
    );
    assert!(!notifications.has_changed()?);
    pause.release();
    task.await??;
    let state = harness.store.inner.state();
    assert_eq!(state.last_applied_log_id, Some(Harness::log_id(3)));
    for name in ["first", "second", "third"] {
        assert!(
            state.domains.contains_key(&DomainName::try_from(name)?),
            "domain {name} is missing from the published range"
        );
    }
    assert!(notifications.has_changed()?);
    Ok(())
}

#[nervix_primitives::test]
async fn a_range_is_split_where_the_next_entry_would_exceed_its_write() -> TestResult {
    for boundary in [StorageBoundary::BeforeCommit, StorageBoundary::AfterSync] {
        nervix_primitives::task::consume_budget().await;
        let mut harness = Harness::new().await?;
        let working_set = harness.store.inner.admit(StorageCharge::Commands).await?;
        let limit = DurableBatch::byte_limit(&working_set.reservation)?;
        drop(working_set);
        // Two small entries share a write, a large one does not fit beside both of them but fits
        // beside one, so the range is written as entries 1 and 2, then 3 and 4, then 5.
        let small = limit / 5;
        let large = (limit / 10)
            .checked_mul(7)
            .ok_or("the large fixture entry size overflows usize")?;
        let mut entries = Vec::new();
        for (index, bytes) in [(1, small), (2, small), (3, large), (4, small), (5, small)] {
            entries.push(Ok((
                Harness::entry(index, Harness::admission(index, bytes)?),
                None,
            )));
        }
        // Entry 4 is the second entry of its write, so its failure fails the whole write.
        harness.store.inner.faults.fail_next(
            format!("admit-command-execution:{}", Harness::command_reference(4)),
            boundary,
        );
        assert!(
            harness
                .store
                .apply(futures_util::stream::iter(entries))
                .await
                .is_err()
        );
        assert_eq!(
            harness.store.inner.state().last_applied_log_id,
            Some(Harness::log_id(2)),
            "the write holding entries 1 and 2 is published before the failed write"
        );
        let harness = harness.reopen().await?;
        let recovered = harness.store.inner.state();
        let durable = match boundary {
            StorageBoundary::BeforeCommit => 2,
            StorageBoundary::AfterSync => 4,
        };
        assert_eq!(
            recovered.last_applied_log_id,
            Some(Harness::log_id(durable))
        );
        assert_eq!(u64::try_from(recovered.command_executions.len())?, durable);
    }
    Ok(())
}

#[nervix_primitives::test]
async fn entries_before_one_that_cannot_be_stored_are_written_first() -> TestResult {
    let mut harness = Harness::new().await?;
    let working_set = harness.store.inner.admit(StorageCharge::Commands).await?;
    let limit = DurableBatch::byte_limit(&working_set.reservation)?;
    drop(working_set);
    let entries = vec![
        Ok((Harness::entry(1, Harness::admission(1, limit / 5)?), None)),
        Ok((Harness::entry(2, Harness::admission(2, limit)?), None)),
    ];
    assert!(
        harness
            .store
            .apply(futures_util::stream::iter(entries))
            .await
            .is_err(),
        "an entry larger than a whole write must fail"
    );
    assert_eq!(
        harness.store.inner.state().last_applied_log_id,
        Some(Harness::log_id(1)),
        "the entry before the one that cannot be stored is published"
    );
    let harness = harness.reopen().await?;
    assert_eq!(
        harness.store.inner.state().last_applied_log_id,
        Some(Harness::log_id(1))
    );
    Ok(())
}

#[nervix_primitives::test]
async fn a_queued_vote_runs_after_a_ready_append_batch() -> TestResult {
    let mut harness = Harness::new().await?;
    let append_pause = harness
        .store
        .inner
        .faults
        .pause_next("append".into(), StorageBoundary::BeforeCommit);
    let mut log = harness.store.clone();
    let append = nervix_primitives::task::spawn(async move {
        log.blocking_append(
            (1..=2).map(|index| EntryOf::<TypeConfig>::new_blank(Harness::log_id(index))),
        )
        .await
    });
    nervix_primitives::time::timeout(Duration::from_secs(10), append_pause.entered()).await?;
    let vote_pause = harness
        .store
        .inner
        .faults
        .pause_next("vote".into(), StorageBoundary::BeforeCommit);
    let mut log = harness.store.clone();
    let vote = nervix_primitives::task::spawn(async move {
        log.save_vote(&VoteOf::new(4, Harness::node())).await
    });
    nervix_primitives::time::timeout(Duration::from_secs(10), async {
        while harness.store.inner.io.snapshot().waiting == 0 {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await?;
    append_pause.release();
    nervix_primitives::time::timeout(Duration::from_secs(10), vote_pause.entered()).await?;
    let append_result = nervix_primitives::time::timeout(Duration::from_secs(10), append).await?;
    let append_result = append_result?;
    append_result?;
    vote_pause.release();
    vote.await??;
    let entries = harness
        .store
        .get_log_reader()
        .await
        .try_get_log_entries(..)
        .await?;
    let indexes = entries
        .iter()
        .map(|entry| entry.log_id.index)
        .collect::<Vec<_>>();
    assert_eq!(indexes, vec![1, 2]);
    Ok(())
}

#[nervix_primitives::test]
async fn complete_log_reads_return_every_entry_in_a_large_range() -> TestResult {
    const ENTRY_BYTES: usize = 768 * 1024;
    const ENTRY_COUNT: u64 = 3;

    let mut harness = Harness::new().await?;
    harness
        .store
        .blocking_append(Harness::admissions(ENTRY_COUNT, ENTRY_BYTES)?)
        .await
        .map_err(io::Error::other)?;
    assert!(
        harness.store.retained_log_bytes()
            > append_batch_target_bytes(&harness.executor)
                .checked_mul(2)
                .assured("twice the configured command limit fits in u64"),
        "the fixture must span several byte-bounded read chunks"
    );

    let entries = harness
        .store
        .get_log_reader()
        .await
        .try_get_log_entries(..)
        .await?;
    let indexes = entries
        .iter()
        .map(|entry| entry.log_id.index)
        .collect::<Vec<_>>();
    assert_eq!(indexes, vec![1, 2, 3]);
    Ok(())
}

#[nervix_primitives::test]
async fn log_chunks_keep_their_charge_only_while_they_hold_entries() -> TestResult {
    let mut harness = Harness::new().await?;
    harness.append(2).await?;
    let mut entries = LogEntryStream::new(harness.store.inner.clone(), .., None);

    let first = entries.next().await?.verified("two entries were appended");
    assert_eq!(first.log_id.index, 1);
    assert_eq!(
        harness.executor.snapshot().commands_memory.reserved_bytes,
        harness
            .executor
            .limits()
            .command_state_storage_working_bytes()
            .verified("the default command storage working set is addressable"),
        "a chunk with an unread entry keeps its complete allocation charged"
    );
    let second = entries.next().await?.verified("one stored entry remains");
    assert_eq!(second.log_id.index, 2);
    assert_eq!(
        harness.executor.snapshot().commands_memory.reserved_bytes,
        0
    );
    assert!(entries.next().await?.is_none());
    Ok(())
}

#[nervix_primitives::test]
async fn exhausted_log_chunks_leave_room_for_another_reader_and_source_control() -> TestResult {
    let mut harness = Harness::new().await?;
    harness.append(1).await?;
    let mut first = LogEntryStream::new(harness.store.inner.clone(), .., None);
    let mut second = LogEntryStream::new(harness.store.inner.clone(), .., None);

    let first_entry = first.next().await?.verified("one entry was appended");
    assert_eq!(first_entry.log_id.index, 1);
    // The consumer has taken the complete chunk but has not polled its stream again. A second
    // reader must not consume the remaining budget while waiting for that empty chunk to release.
    let second_read = second.next();
    tokio::pin!(second_read);
    let second_ready = second_read.as_mut().now_or_never();
    let control = harness
        .executor
        .try_reserve(MemoryClass::Commands, 176)
        .assured("an exhausted log chunk leaves room for a source control call");
    let second_entry = match second_ready {
        Some(result) => result?,
        None => second_read.await?,
    }
    .verified("the second reader sees the same stored entry");
    assert_eq!(second_entry.log_id.index, 1);
    drop(control);
    assert_eq!(
        harness.executor.snapshot().commands_memory.reserved_bytes,
        0
    );
    Ok(())
}

#[test]
fn the_store_has_as_many_commands_turns_as_leave_room_beside_its_working_sets()
-> Result<(), Box<dyn std::error::Error>> {
    // Command state working sets are 16 MiB with the default operation limits, and the smallest
    // budget a node starts with holds one beside a follower's 8 MiB resident window.
    for (commands, turns) in [(24, 1), (32, 1), (48, 2)] {
        let executor = Executor::new(ExecutionConfig {
            budgets: MemoryBudgets {
                commands: ByteUnit::Mebibyte(commands),
                ..MemoryBudgets::default()
            },
            ..ExecutionConfig::default()
        })?;
        let admission = WorkingSetAdmission::new(&executor)?;
        assert_eq!(
            admission.commands_turns.available_permits(),
            turns,
            "a {commands} MiB Commands budget"
        );
    }
    Ok(())
}

/// The consensus storage worker held by a job, with another job waiting behind it. Releasing the
/// fill lets the holding job end, so the waiting jobs run in the order they asked.
struct FilledConsensusStorage {
    release: nervix_primitives::sync::blocking::mpsc::Sender<()>,
}

impl FilledConsensusStorage {
    /// Fills an executor whose consensus class has one worker: one job holds the worker until the
    /// fill is released, and a second waits behind it.
    async fn fill(executor: &Executor, lane: &OrderedConsensusIo) -> Self {
        let (release, held) = nervix_primitives::sync::blocking::mpsc::channel::<()>();
        let (started, is_started) = nervix_primitives::sync::oneshot::channel();
        let holder = executor.clone();
        let blocking = lane.clone();
        nervix_primitives::task::spawn(async move {
            let reservation = holder
                .try_reserve(MemoryClass::Commands, 0)
                .assured("an empty charge always fits");
            blocking
                .run(reservation, move |_, _| {
                    started
                        .send(())
                        .assured("the fixture waits for its occupied worker");
                    // Releasing the fill disconnects the channel, which is the release.
                    match held.recv() {
                        Ok(()) | Err(nervix_primitives::sync::blocking::mpsc::RecvError) => {}
                    }
                })
                .await
                .assured("the holding job runs on the idle worker");
        });
        is_started
            .await
            .assured("the fixture's only worker is occupied");
        let (queued, is_queued) = nervix_primitives::sync::oneshot::channel();
        let waiter = executor.clone();
        let blocking = lane.clone();
        nervix_primitives::task::spawn(async move {
            let reservation = waiter
                .try_reserve(MemoryClass::Commands, 0)
                .assured("an empty charge always fits");
            let mut run = std::pin::pin!(blocking.run(reservation, |_, _| ()));
            assert!(run.as_mut().now_or_never().is_none());
            queued
                .send(())
                .assured("the fixture waits for its job behind the occupied worker");
            run.await
                .assured("the waiting job runs once the holder leaves");
        });
        is_queued
            .await
            .assured("a fixture job waits behind the occupied worker");
        Self { release }
    }

    fn release(self) {
        drop(self.release);
    }
}

/// A busy consensus storage worker is a temporary condition: a log append waits for it rather than
/// being refused, so it never marks the store failed, and the store appends again once the worker
/// frees.
#[nervix_primitives::test]
async fn a_busy_consensus_storage_worker_holds_an_append_back_instead_of_failing_the_store()
-> TestResult {
    let executor = Executor::new(ExecutionConfig::default())?;
    let mut harness = Harness::with_executor(executor.clone()).await?;
    let filled = FilledConsensusStorage::fill(&executor, &harness.store.inner.io).await;

    {
        let mut append = std::pin::pin!(harness.append(1));
        assert!(
            append.as_mut().now_or_never().is_none(),
            "the append waits for the busy consensus worker"
        );
        filled.release();
        nervix_primitives::time::timeout(Duration::from_secs(10), append)
            .await
            .map_err(|_| "the append did not complete once the consensus worker freed")??;
    }
    harness.append(2).await?;
    Ok(())
}

#[nervix_primitives::test]
async fn commands_progress_independently_of_a_waiting_bulk_working_set() -> TestResult {
    let executor = Executor::default();
    let admission = WorkingSetAdmission::new(&executor)?;
    let held = admission.admit(&executor, StorageCharge::Bulk).await?;
    let waiting = admission.admit(&executor, StorageCharge::Bulk);
    let mut waiting = std::pin::pin!(waiting);
    assert!(waiting.as_mut().now_or_never().is_none());
    let commands = admission
        .admit(&executor, StorageCharge::Commands)
        .now_or_never()
        .assured("Commands has independent capacity and turns")?;
    drop(commands);
    drop(held);
    drop(waiting.await?);
    assert_eq!(executor.memory(MemoryClass::Commands).reserved_bytes, 0);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
    Ok(())
}

#[nervix_primitives::test]
async fn a_bulk_working_set_waiter_leaves_room_for_snapshot_progress() -> TestResult {
    let executor = Executor::default();
    let admission = WorkingSetAdmission::new(&executor)?;
    let held = admission.admit(&executor, StorageCharge::Bulk).await?;
    let waiting = admission.admit(&executor, StorageCharge::Bulk);
    let mut waiting = std::pin::pin!(waiting);
    assert!(waiting.as_mut().now_or_never().is_none());
    let progress = executor
        .try_reserve(MemoryClass::Bulk, 4096)
        .assured("a waiting storage working set leaves room for a snapshot chunk");
    drop(progress);
    drop(held);
    let next = waiting.await?;
    drop(next);
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
    Ok(())
}

#[nervix_primitives::test]
async fn a_log_read_waiting_behind_a_held_chunk_leaves_room_for_source_control() -> TestResult {
    let mut harness = Harness::new().await?;
    harness.append(2).await?;
    let mut holding = LogEntryStream::new(harness.store.inner.clone(), .., None);
    let mut waiting = LogEntryStream::new(harness.store.inner.clone(), .., None);

    // A replication stream whose follower has not answered yet has taken part of its chunk, so the
    // chunk keeps its whole working set charged until the stream takes the rest.
    let first = holding.next().await?.verified("two entries were appended");
    assert_eq!(first.log_id.index, 1);
    // A second read's working set does not fit beside the held one, so it waits. Its wait must
    // leave the rest of the Commands class to the class's other work.
    let waiting_read = waiting.next();
    tokio::pin!(waiting_read);
    assert!(
        waiting_read.as_mut().now_or_never().is_none(),
        "a second working set does not fit beside the held chunk"
    );
    let control = harness
        .executor
        .try_reserve(MemoryClass::Commands, 176)
        .assured("a log read waiting for its working set leaves room for a source control call");
    drop(control);

    let second = holding
        .next()
        .await?
        .verified("the held chunk has one entry left");
    assert_eq!(second.log_id.index, 2);
    let waited = waiting_read
        .await?
        .verified("the waiting read finds the stored entries");
    assert_eq!(waited.log_id.index, 1);
    Ok(())
}

#[nervix_primitives::test]
async fn a_storage_job_waiting_behind_a_held_chunk_leaves_room_for_source_control() -> TestResult {
    let mut harness = Harness::new().await?;
    harness.append(2).await?;
    let mut holding = LogEntryStream::new(harness.store.inner.clone(), .., None);
    let first = holding.next().await?.verified("two entries were appended");
    assert_eq!(first.log_id.index, 1);

    let mut reader = harness.store.get_log_reader().await;
    let waiting_job = reader.try_get_log_entries(..);
    tokio::pin!(waiting_job);
    assert!(
        waiting_job.as_mut().now_or_never().is_none(),
        "a storage job's working set does not fit beside the held chunk"
    );
    let control = harness
        .executor
        .try_reserve(MemoryClass::Commands, 176)
        .assured("a storage job waiting for its working set leaves room for a source control call");
    drop(control);

    let second = holding
        .next()
        .await?
        .verified("the held chunk has one entry left");
    assert_eq!(second.log_id.index, 2);
    let entries = waiting_job.await?;
    let indexes = entries
        .iter()
        .map(|entry| entry.log_id.index)
        .collect::<Vec<_>>();
    assert_eq!(indexes, vec![1, 2]);
    Ok(())
}

#[nervix_primitives::test]
async fn log_entry_stream_reads_a_large_range_in_separate_chunks() -> TestResult {
    const ENTRY_BYTES: usize = 768 * 1024;
    const ENTRY_COUNT: u64 = 3;

    let mut harness = Harness::new().await?;
    harness
        .store
        .blocking_append(Harness::admissions(ENTRY_COUNT, ENTRY_BYTES)?)
        .await
        .map_err(io::Error::other)?;
    let before = harness.executor.snapshot().commands_memory;
    let mut reader = harness.store.get_log_reader().await;
    let entries = reader.entries_stream(..).await;
    tokio::pin!(entries);

    let first = entries
        .next()
        .await
        .verified("the stored range contains its first entry")?;
    assert_eq!(first.log_id.index, 1);
    assert!(
        entries.next().now_or_never().is_none(),
        "the next byte-bounded chunk must cross an asynchronous read boundary"
    );

    let mut indexes = vec![1];
    while let Some(entry) = entries.next().await {
        nervix_primitives::task::consume_budget().await;
        indexes.push(entry?.log_id.index);
    }
    assert_eq!(indexes, vec![1, 2, 3]);
    let after = harness.executor.snapshot().commands_memory;
    assert!(
        after
            .granted
            .checked_sub(before.granted)
            .verified("the memory grant counter only increases")
            >= ENTRY_COUNT,
        "each oversized pair must be read under a separate memory grant"
    );
    assert_eq!(after.reserved_bytes, before.reserved_bytes);
    Ok(())
}

#[nervix_primitives::test]
async fn log_entry_stream_yields_at_the_entry_count_bound() -> TestResult {
    let entry_count =
        <crate::AppendBatchEntries as nervix_models::SettingDefinition>::default_value(&())
            .checked_add(1)
            .assured("one more than the fixed append entry bound fits in u64");
    let mut harness = Harness::new().await?;
    harness.append(entry_count).await?;
    assert!(
        harness.store.retained_log_bytes() < append_batch_target_bytes(&harness.executor),
        "the fixture must reach the entry bound before the byte bound"
    );

    let mut reader = harness.store.get_log_reader().await;
    let entries = reader.entries_stream(..).await;
    tokio::pin!(entries);
    for expected in
        1..=<crate::AppendBatchEntries as nervix_models::SettingDefinition>::default_value(&())
    {
        nervix_primitives::task::consume_budget().await;
        let entry = entries
            .next()
            .await
            .verified("the first count-bounded chunk contains every expected entry")?;
        assert_eq!(entry.log_id.index, expected);
    }
    assert!(
        entries.next().now_or_never().is_none(),
        "the next count-bounded chunk must cross an asynchronous read boundary"
    );
    let final_entry = entries
        .next()
        .await
        .verified("the second chunk contains the final stored entry")?;
    assert_eq!(final_entry.log_id.index, entry_count);
    assert!(entries.next().await.is_none());
    Ok(())
}

#[nervix_primitives::test]
async fn leader_bounded_log_stream_revalidates_the_vote_between_chunks() -> TestResult {
    const ENTRY_BYTES: usize = 768 * 1024;

    let mut harness = Harness::new().await?;
    harness
        .store
        .blocking_append(Harness::admissions(2, ENTRY_BYTES)?)
        .await
        .map_err(io::Error::other)?;
    let vote = VoteOf::new_committed(3, Harness::node());
    harness.store.save_vote(&vote).await?;

    let mut vote_store = harness.store.clone();
    let mut reader = harness.store.get_log_reader().await;
    let entries = reader
        .leader_bounded_stream(vote.leader_id().clone(), ..)
        .await;
    tokio::pin!(entries);
    let first = entries
        .next()
        .await
        .verified("the stored range contains its first entry")?;
    assert_eq!(first.log_id.index, 1);

    vote_store
        .save_vote(&VoteOf::new(4, Harness::node()))
        .await?;
    let changed = entries
        .next()
        .await
        .verified("the leader change is reported as a stream item");
    assert!(matches!(
        changed,
        Err(LeaderBoundedStreamError::LeaderChanged(_))
    ));
    assert!(entries.next().await.is_none());
    Ok(())
}

#[nervix_primitives::test]
async fn idle_wait_joins_a_blocking_job_abandoned_by_its_async_caller() -> TestResult {
    let harness = Harness::new().await?;
    let pause = harness
        .store
        .inner
        .faults
        .pause_next("append".into(), StorageBoundary::BeforeCommit);
    let mut log = harness.store.clone();
    let append = nervix_primitives::task::spawn(async move {
        log.blocking_append([EntryOf::<TypeConfig>::new_blank(Harness::log_id(1))])
            .await
    });
    nervix_primitives::time::timeout(Duration::from_secs(10), pause.entered()).await?;

    append.abort();
    assert_eq!(
        append.await.err(),
        Some(nervix_primitives::task::Cancelled),
        "the abandoned append future must be cancelled"
    );

    let store = harness.store.clone();
    let idle = nervix_primitives::task::spawn(async move { store.wait_for_idle().await });
    nervix_primitives::time::timeout(Duration::from_secs(10), async {
        while harness.store.inner.io.snapshot().waiting == 0 {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await?;
    assert!(!idle.is_finished(), "the idle barrier passed a running job");

    pause.release();
    idle.await??;
    let mut harness = harness.reopen().await?;
    assert_eq!(
        harness.store.get_log_state().await?.last_log_id,
        Some(Harness::log_id(1))
    );
    Ok(())
}

#[nervix_primitives::test]
async fn purge_and_truncation_recover_with_their_position_metadata() -> TestResult {
    for operation in ["purge", "truncate"] {
        nervix_primitives::task::consume_budget().await;
        for boundary in [StorageBoundary::BeforeCommit, StorageBoundary::AfterSync] {
            nervix_primitives::task::consume_budget().await;
            let mut harness = Harness::new().await?;
            harness.append(6).await?;
            harness
                .store
                .inner
                .faults
                .fail_next(operation.into(), boundary);
            let result = if operation == "purge" {
                harness.store.purge(Harness::log_id(3)).await
            } else {
                harness.store.truncate_after(Some(Harness::log_id(3))).await
            };
            assert!(result.is_err());
            let mut harness = harness.reopen().await?;
            let state = harness.store.get_log_state().await?;
            let entries = harness
                .store
                .get_log_reader()
                .await
                .try_get_log_entries(..)
                .await?;
            let indexes: Vec<_> = entries.iter().map(|entry| entry.log_id.index).collect();
            match (operation, boundary) {
                ("purge", StorageBoundary::AfterSync) => {
                    assert_eq!(indexes, vec![4, 5, 6]);
                    assert_eq!(state.last_purged_log_id, Some(Harness::log_id(3)));
                }
                ("truncate", StorageBoundary::AfterSync) => {
                    assert_eq!(indexes, vec![1, 2, 3]);
                    assert_eq!(state.last_log_id, Some(Harness::log_id(3)));
                }
                _ => {
                    assert_eq!(indexes, vec![1, 2, 3, 4, 5, 6]);
                    assert_eq!(state.last_purged_log_id, None);
                }
            }
        }
    }
    Ok(())
}

#[nervix_primitives::test]
async fn retained_log_bytes_follow_purge_truncation_and_reopen_without_flushing() -> TestResult {
    let mut harness = Harness::new().await?;
    let mut removals = harness.store.retained_log_size().subscribe_removals();
    harness.append(6).await?;
    let appended_bytes = harness.store.retained_log_bytes();
    assert!(appended_bytes > 0, "the appended log must occupy bytes");
    assert_eq!(
        removals.has_changed().ok(),
        Some(false),
        "appends need no removal notification"
    );

    harness.store.purge(Harness::log_id(2)).await?;
    let purged_bytes = harness.store.retained_log_bytes();
    assert_eq!(
        removals.has_changed().ok(),
        Some(true),
        "a durable purge wakes subscribers"
    );
    removals.mark_unchanged();
    assert!(
        purged_bytes < appended_bytes,
        "purging entries must reduce retained bytes before a memtable flush"
    );

    harness
        .store
        .truncate_after(Some(Harness::log_id(4)))
        .await?;
    let truncated_bytes = harness.store.retained_log_bytes();
    assert_eq!(
        removals.has_changed().ok(),
        Some(true),
        "a durable truncation wakes subscribers"
    );
    assert!(
        truncated_bytes < purged_bytes,
        "truncating entries must reduce retained bytes before a memtable flush"
    );

    let harness = harness.reopen().await?;
    assert_eq!(harness.store.retained_log_bytes(), truncated_bytes);
    harness
        .store
        .retained_log_size()
        .wait_for_room(truncated_bytes)
        .await;
    Ok(())
}

#[nervix_primitives::test]
async fn snapshots_recover_state_and_snapshot_metadata_atomically() -> TestResult {
    let mut source = Harness::new().await?;
    let mut domain = Harness::domain("source");
    let labels: nervix_models::EntityLabels = serde_json::from_value(serde_json::json!({
        "owner": " Operations Δ ",
        "empty": ""
    }))?;
    domain.labels = labels.clone();
    let user = crate::UserRecord {
        name: nervix_models::UserName::parse("operator")?,
        password_credential: PasswordCredential::from_parts(1000, [11; 16], [17; 64])?,
        labels: labels.clone(),
    };
    let commands = [
        ConsensusCommand::SeedClusterParameters {
            values: Box::new(nervix_models::ClusterParameterValues::default()),
        },
        ConsensusCommand::CreateResourceCatalog {
            domain: domain.id.clone(),
            identifier: ResourceName::parse("orders")?,
            labels: labels.clone(),
        },
        ConsensusCommand::PutDomain {
            domain: Box::new(domain),
            mutation: None,
        },
        ConsensusCommand::CreateUser {
            user: Box::new(user),
        },
    ];
    for (index, command) in (1_u64..).zip(commands) {
        source.apply(index, command).await?;
    }
    let built = source.store.build_snapshot().await?;
    let expected = source.store.inner.state();
    assert_eq!(
        expected.entity_label_sets().collect::<Vec<_>>(),
        [&labels; 3]
    );
    for boundary in [StorageBoundary::BeforeCommit, StorageBoundary::AfterSync] {
        nervix_primitives::task::consume_budget().await;
        let mut target = Harness::new().await?;
        target
            .apply(
                1,
                ConsensusCommand::PutDomain {
                    domain: Box::new(Harness::domain("target")),
                    mutation: None,
                },
            )
            .await?;
        let preceding = target.store.inner.state();
        let staged = target.receive(&built.snapshot).await?;
        target
            .store
            .inner
            .faults
            .fail_next("snapshot_manifest".into(), boundary);
        assert!(
            target
                .store
                .install_snapshot(&built.meta, staged)
                .await
                .is_err()
        );
        assert_eq!(target.store.inner.state(), preceding);
        let mut target = target.reopen().await?;
        match boundary {
            StorageBoundary::BeforeCommit => {
                assert_eq!(target.store.inner.state(), preceding);
                assert!(target.store.get_current_snapshot().await?.is_none());
            }
            StorageBoundary::AfterSync => {
                // The manifest reached storage, so the interrupted replacement is finished on the
                // next start and the node ends on the generation that was published.
                assert_eq!(target.store.inner.state(), expected);
                let current = target
                    .store
                    .get_current_snapshot()
                    .await?
                    .ok_or("snapshot missing after its durable installation")?;
                assert_eq!(current.meta, built.meta);
                assert_eq!(
                    Harness::read_sections(&current.snapshot).await?,
                    Harness::read_sections(&built.snapshot).await?
                );
            }
        }
    }
    // The reader holds the source database open; a reopen only succeeds once it is released.
    let built_meta = built.meta.clone();
    drop(built);
    let mut source = source.reopen().await?;
    assert_eq!(
        source
            .store
            .get_current_snapshot()
            .await?
            .ok_or("built snapshot missing after reopen")?
            .meta,
        built_meta
    );
    Ok(())
}

#[nervix_primitives::test]
async fn an_interrupted_installation_finishes_on_the_next_start() -> TestResult {
    let mut source = Harness::new().await?;
    source
        .apply(
            1,
            ConsensusCommand::PutDomain {
                domain: Box::new(Harness::domain("source")),
                mutation: None,
            },
        )
        .await?;
    let built = source.store.build_snapshot().await?;
    let expected = source.store.inner.state();
    for operation in ["snapshot_clear", "snapshot_records", "snapshot_installed"] {
        for boundary in [StorageBoundary::BeforeCommit, StorageBoundary::AfterSync] {
            nervix_primitives::task::consume_budget().await;
            let mut target = Harness::new().await?;
            target
                .apply(
                    1,
                    ConsensusCommand::PutDomain {
                        domain: Box::new(Harness::domain("target")),
                        mutation: None,
                    },
                )
                .await?;
            let staged = target.receive(&built.snapshot).await?;
            target
                .store
                .inner
                .faults
                .fail_next(operation.to_owned(), boundary);
            assert!(
                target
                    .store
                    .install_snapshot(&built.meta, staged)
                    .await
                    .is_err(),
                "the injected {operation} failure must stop the installation"
            );
            let mut target = target.reopen().await?;
            assert_eq!(
                target.store.inner.state(),
                expected,
                "a node interrupted at {operation} starts on the generation it published"
            );
            let current = target
                .store
                .get_current_snapshot()
                .await?
                .ok_or("the published generation is missing after the interrupted install")?;
            assert_eq!(current.meta, built.meta);
            assert_eq!(
                Harness::read_sections(&current.snapshot).await?,
                Harness::read_sections(&built.snapshot).await?
            );
        }
    }
    drop(built);
    Ok(())
}

#[nervix_primitives::test]
async fn a_snapshot_is_sealed_as_bounded_sections() -> TestResult {
    let mut source = Harness::new().await?;
    for index in 1..=8 {
        source
            .apply(
                index,
                ConsensusCommand::PutDomain {
                    domain: Box::new(Harness::domain(&format!("domain_{index}"))),
                    mutation: None,
                },
            )
            .await?;
    }
    let built = source.store.build_snapshot().await?;
    let manifest_sections = built.snapshot.manifest().section_count;
    let sections = Harness::read_sections(&built.snapshot).await?;
    assert_eq!(
        u32::try_from(sections.len())?,
        manifest_sections,
        "the manifest names exactly the sections the generation holds"
    );
    let limit = source.executor.limits().snapshot_section_bytes.as_u64();
    for section in &sections {
        assert!(
            u64::try_from(section.len())? <= limit,
            "no section exceeds the configured section limit"
        );
    }
    let mut records = 0_usize;
    for bytes in &sections {
        let section: SnapshotSection = crate::storage_decode(bytes)?;
        records = records
            .checked_add(section.records.len())
            .ok_or("the sealed sections hold more records than a usize counts")?;
    }
    assert!(
        records >= 8,
        "every stored record belongs to one section, got {records}"
    );
    Ok(())
}

#[nervix_primitives::test]
async fn a_generation_larger_than_bulk_memory_seals_one_budgeted_section_at_a_time() -> TestResult {
    const RECORD_BYTES: usize = 40 * 1024;
    const RECORDS: u64 = 12;

    let limits = OperationLimits {
        snapshot_section_bytes: ByteUnit::Kibibyte(64),
        ..OperationLimits::default()
    };
    let executor = Executor::new(ExecutionConfig {
        budgets: MemoryBudgets {
            bulk: ByteUnit::Kibibyte(320),
            ..MemoryBudgets::default()
        },
        limits,
        ..ExecutionConfig::default()
    })?;
    let section_working_bytes = limits
        .snapshot_section_working_bytes()
        .ok_or("the fixture's snapshot working set must fit in u64")?;
    let bulk_capacity = executor.snapshot().bulk_memory.capacity_bytes;
    let mut source = Harness::with_executor(executor.clone()).await?;
    for index in 1..=RECORDS {
        source
            .apply(index, Harness::admission(index, RECORD_BYTES)?)
            .await?;
    }
    source.append(RECORDS).await?;
    let log_bytes_at_open = source.store.snapshot_threshold().since_snapshot();

    let pause = source
        .store
        .inner
        .faults
        .pause_next("snapshot_section".to_owned(), StorageBoundary::AfterSync);
    let mut builder = source.store.clone();
    let mut build = nervix_primitives::task::spawn(async move { builder.build_snapshot().await });
    nervix_primitives::time::timeout(Duration::from_secs(10), async {
        nervix_primitives::select! {
            () = pause.entered() => Ok(()),
            result = &mut build => match result {
                Ok(Ok(_)) => Err(
                    "snapshot build completed before its first section reached storage".to_string()
                ),
                Ok(Err(error)) => Err(format!(
                    "snapshot build failed before its first section reached storage: {error}"
                )),
                Err(error) => Err(format!(
                    "snapshot build task ended before its first section reached storage: {error}"
                )),
            },
        }
    })
    .await
    .map_err(|_| "snapshot build did not reach its first storage boundary within 10 seconds")??;
    assert_eq!(
        executor.snapshot().bulk_memory.reserved_bytes,
        section_working_bytes,
        "one section write must hold exactly its configured working set"
    );

    let following_index = RECORDS
        .checked_add(1)
        .ok_or("the fixture's record count must leave room for one more revision")?;
    let following = Harness::entry(
        following_index,
        Harness::admission(following_index, RECORD_BYTES)?,
    );
    let mut log_store = source.store.clone();
    let append = nervix_primitives::task::spawn(async move {
        log_store
            .blocking_append([EntryOf::<TypeConfig>::new_blank(Harness::log_id(
                following_index,
            ))])
            .await
    });
    nervix_primitives::time::timeout(Duration::from_secs(10), async {
        while source.store.inner.io.snapshot().waiting < 1 {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| "the append did not queue behind the paused snapshot section within 10 seconds")?;
    let next_pause = source
        .store
        .inner
        .faults
        .pause_next("snapshot_section".to_owned(), StorageBoundary::AfterSync);
    pause.release();
    nervix_primitives::time::timeout(Duration::from_secs(10), next_pause.entered())
        .await
        .map_err(|_| "the snapshot did not reach its next section within 10 seconds")?;
    append.await??;

    // A normalized command state write reserves 16 MiB of the 24 MiB Commands class, so the apply
    // cannot hold a second reservation beside the append. Queue it behind the next paused section
    // after the append has released its reservation.
    let mut live_store = source.store.clone();
    let apply = nervix_primitives::task::spawn(async move {
        live_store
            .apply(futures_util::stream::iter([Ok((following, None))]))
            .await
    });
    nervix_primitives::time::timeout(Duration::from_secs(10), async {
        while source.store.inner.io.snapshot().waiting < 1 {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| "the apply did not queue behind the paused snapshot section within 10 seconds")?;
    let following_pause = source
        .store
        .inner
        .faults
        .pause_next("snapshot_section".to_owned(), StorageBoundary::AfterSync);
    next_pause.release();
    apply.await??;
    nervix_primitives::time::timeout(Duration::from_secs(10), following_pause.entered())
        .await
        .map_err(|_| "the snapshot did not reach its following section within 10 seconds")?;
    let concurrent_log_bytes = source
        .store
        .snapshot_threshold()
        .since_snapshot()
        .checked_sub(log_bytes_at_open)
        .ok_or("the appended-byte counter must include its value at snapshot open")?;
    assert_eq!(
        source.store.inner.state().last_applied_log_id,
        Some(Harness::log_id(following_index)),
        "a state-machine write queued between sections must be allowed to proceed"
    );
    assert!(
        !build.is_finished(),
        "the generation must still be writing its later bounded sections"
    );
    following_pause.release();

    let built = build.await??;
    assert_eq!(
        built.meta.last_log_id,
        Some(Harness::log_id(RECORDS)),
        "every section must stay pinned to the view opened before the interleaved write"
    );
    assert!(
        built.snapshot.manifest().section_count > 1,
        "the fixture must span several independently written sections"
    );
    assert!(
        built.snapshot.manifest().total_bytes > bulk_capacity,
        "the complete generation must exceed the memory available to one node"
    );
    assert_eq!(
        source.store.snapshot_threshold().since_snapshot(),
        concurrent_log_bytes,
        "entries appended while the generation seals must count toward the next snapshot"
    );
    assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
    Ok(())
}

#[nervix_primitives::test]
async fn a_superseded_generation_is_deleted_once_nothing_reads_it() -> TestResult {
    let mut source = Harness::new().await?;
    source
        .apply(
            1,
            ConsensusCommand::PutDomain {
                domain: Box::new(Harness::domain("first")),
                mutation: None,
            },
        )
        .await?;
    let first = source.store.build_snapshot().await?;
    let first_generation = first.snapshot.manifest().generation;
    source
        .apply(
            2,
            ConsensusCommand::PutDomain {
                domain: Box::new(Harness::domain("second")),
                mutation: None,
            },
        )
        .await?;
    let second = source.store.build_snapshot().await?;
    assert!(
        source.stored_generations()?.contains(&first_generation),
        "a generation an open reader holds stays in storage"
    );
    drop(first);
    source.store.build_snapshot().await?;
    assert!(
        !source.stored_generations()?.contains(&first_generation),
        "a generation nothing reads is deleted by the next publication"
    );
    drop(second);
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct DiskKey {
    keyspace: String,
    key: Vec<u8>,
}

#[derive(Default)]
struct DiskState {
    volatile: BTreeMap<DiskKey, Vec<u8>>,
    durable: BTreeMap<DiskKey, Vec<u8>>,
    fail_at: Option<StorageBoundary>,
    written_records: usize,
    written_bytes: usize,
}

#[derive(Default)]
struct CrashDisk {
    state: nervix_primitives::sync::blocking::Mutex<DiskState>,
}

impl CrashDisk {
    fn power_loss(&self) {
        let mut state = self.state.lock();
        // Explicitly discard everything the required full sync did not reach.
        state.volatile = state.durable.clone();
    }
}

impl CommitBackend for CrashDisk {
    fn commit(&self, mutations: Vec<Mutation>, mode: fjall::PersistMode) -> io::Result<()> {
        let mut state = self.state.lock();
        state.written_records = mutations.len();
        state.written_bytes = 0;
        for mutation in mutations {
            match mutation {
                Mutation::Put {
                    keyspace,
                    key,
                    value,
                } => {
                    state.written_bytes = state
                        .written_bytes
                        .checked_add(value.len())
                        .ok_or_else(|| io::Error::other("test byte counter exceeded usize"))?;
                    state.volatile.insert(
                        DiskKey {
                            keyspace: keyspace.name().to_string(),
                            key,
                        },
                        value,
                    );
                }
                Mutation::Delete { keyspace, key } => {
                    state.volatile.remove(&DiskKey {
                        keyspace: keyspace.name().to_string(),
                        key,
                    });
                }
            }
        }
        if state.fail_at == Some(StorageBoundary::BeforeCommit) {
            return Err(io::Error::other("power loss before sync"));
        }
        assert_eq!(
            mode,
            fjall::PersistMode::SyncAll,
            "every consensus batch requires data and metadata synchronization"
        );
        state.durable = state.volatile.clone();
        if state.fail_at == Some(StorageBoundary::AfterSync) {
            return Err(io::Error::other("crash before publication"));
        }
        Ok(())
    }
}

#[nervix_primitives::test]
async fn power_loss_discards_unsynced_records_and_keeps_whole_synced_revisions() -> TestResult {
    let harness = Harness::new().await?;
    let working_set = harness.store.inner.admit(StorageCharge::Commands).await?;
    for boundary in [StorageBoundary::BeforeCommit, StorageBoundary::AfterSync] {
        nervix_primitives::task::consume_budget().await;
        let disk = CrashDisk::default();
        let mut preceding = StateMachineData::default();
        let domain = Harness::domain("tenant");
        preceding.domains.insert(domain.id.clone(), domain.clone());
        preceding.schedule_domain(
            &domain.id,
            Some(&ScheduledDomain::new(domain.id.clone(), [], vec![])),
        );
        preceding.last_applied_log_id = Some(Harness::log_id(1));
        let mut batch = DurableBatch::new(&working_set.reservation)?;
        preceding.write_changes(
            &StateMachineData::default(),
            &mut batch,
            &harness.store.inner.sm,
        )?;
        batch.commit(&disk)?;
        let preceding_image = disk.state.lock().durable.clone();
        let mut succeeding = preceding.clone();
        succeeding.schedule_domain(&domain.id, None);
        succeeding
            .domains
            .get_mut(&domain.id)
            .ok_or("fixture domain missing")?
            .status = DomainStatus::Running;
        succeeding.last_applied_log_id = Some(Harness::log_id(2));
        succeeding.runtime_revision = 2;
        disk.state.lock().fail_at = Some(boundary);
        let mut batch = DurableBatch::new(&working_set.reservation)?;
        succeeding.write_changes(&preceding, &mut batch, &harness.store.inner.sm)?;
        assert!(batch.commit(&disk).is_err());
        disk.power_loss();
        let recovered = disk.state.lock().volatile.clone();
        match boundary {
            StorageBoundary::BeforeCommit => assert_eq!(recovered, preceding_image),
            StorageBoundary::AfterSync => {
                let expected_disk = CrashDisk::default();
                let mut batch = DurableBatch::new(&working_set.reservation)?;
                succeeding.write_changes(
                    &StateMachineData::default(),
                    &mut batch,
                    &harness.store.inner.sm,
                )?;
                batch.commit(&expected_disk)?;
                assert_eq!(recovered, expected_disk.state.lock().durable);
            }
        }
    }
    Ok(())
}

#[nervix_primitives::test]
async fn replica_update_writes_one_record_and_metadata_amid_unrelated_graphs() -> TestResult {
    let harness = Harness::new().await?;
    let mut preceding = StateMachineData::default();
    for index in 0..10_000 {
        let domain = Harness::domain(&format!("tenant_{index}"));
        preceding.domains.insert(domain.id.clone(), domain.clone());
        preceding.schedule_domain(
            &domain.id,
            Some(&ScheduledDomain::new(domain.id.clone(), [], vec![])),
        );
    }
    let mut graph_nodes = Vec::new();
    for index in 0..10_000 {
        graph_nodes.push(NodeSchedule::new(
            nervix_models::Model::Schema(nervix_models::CreateSchema {
                labels: Default::default(),
                name: nervix_models::SchemaName::parse(&format!("schema_{index}"))?,
                fields: vec![nervix_models::SchemaField {
                    name: nervix_models::FieldName::parse("value")?,
                    ty: nervix_models::ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            }),
            SchemaFingerprint::from_digest([1; 32]),
        ));
    }
    let graph_domain = DomainName::try_from("tenant_9999")?;
    preceding.schedule_domain(
        &graph_domain,
        Some(&ScheduledDomain::new(
            graph_domain.clone(),
            graph_nodes,
            vec![],
        )),
    );
    let mut succeeding = preceding.clone();
    let replica = ResourceNodeStatus {
        key: ResourceReplicaKey::new(
            DomainName::try_from("tenant_0")?,
            ResourceName::parse("artifact")?,
            1,
            ClusterNodeIdentity::new(Harness::node(), ClusterNodeIncarnation::new(1)),
        ),
        state: ResourceNodeState::Ready,
        root_checksum: Some("digest".into()),
        last_verified_at: None,
        source_node: None,
        error: None,
    };
    let applied = apply_consensus_command(
        &mut succeeding,
        &ConsensusCommand::PutResourceReplica {
            replica: Box::new(replica),
        },
    );
    assert_eq!(applied.response, ConsensusResponse::Applied);
    succeeding.last_applied_log_id = Some(Harness::log_id(20_000));
    succeeding.record_runtime_revision(20_000, &applied, false);
    let working_set = harness.store.inner.admit(StorageCharge::Commands).await?;
    let mut batch = DurableBatch::new(&working_set.reservation)?;
    succeeding.write_changes(&preceding, &mut batch, &harness.store.inner.sm)?;
    let disk = CrashDisk::default();
    batch.commit(&disk)?;
    let state = disk.state.lock();
    assert_eq!(state.written_records, 2);
    assert!(
        state.written_bytes < 1024,
        "one replica update encoded {} bytes",
        state.written_bytes
    );
    assert_eq!(succeeding.runtime_revision, preceding.runtime_revision);
    Ok(())
}

#[nervix_primitives::test]
async fn transaction_append_and_preview_recover_as_one_revision() -> TestResult {
    use nervix_models::{StartDomain, Statement, Timestamp, UserName};

    use crate::{
        ReplicatedTransaction, TransactionActivity, TransactionQueueLimits, TransactionStatement,
        TransactionStatementRequest,
    };

    for boundary in [StorageBoundary::BeforeCommit, StorageBoundary::AfterSync] {
        nervix_primitives::task::consume_budget().await;
        let mut harness = Harness::new().await?;
        let domain = Harness::domain("tenant");
        let owner = UserName::parse("operator")?;
        let at = Timestamp::from_unix_nanos(1);
        let activity = TransactionActivity::from_timeout(at, Duration::from_secs(60));
        harness
            .apply(
                1,
                ConsensusCommand::PutDomain {
                    domain: Box::new(domain.clone()),
                    mutation: None,
                },
            )
            .await?;
        harness
            .apply(
                2,
                ConsensusCommand::OpenTransaction {
                    transaction: Box::new(ReplicatedTransaction::open(
                        "transaction".into(),
                        domain.id.clone(),
                        owner.clone(),
                        activity,
                    )),
                    max_open_transactions: 10,
                },
            )
            .await?;
        let report = crate::transaction_report::test_report_archive("transaction", &domain.id, 1);
        let preview = report.identity().clone();
        let command = ConsensusCommand::QueueTransactionStatement {
            id: "transaction".into(),
            owner,
            domain: domain.id.clone(),
            activity,
            statement: Box::new(TransactionStatement::test_admitted(
                TransactionStatementRequest {
                    request_reference: nervix_models::CommandExecutionReference::parse(
                        "request-0",
                    )?,
                    expected_position: 0,
                    source: "START;".into(),
                    statement: Statement::StartDomain(StartDomain {
                        start: DomainStartPoint::Resume,
                    }),
                },
            )),
            report: Box::new(report),
            limits: TransactionQueueLimits {
                max_statements: 10,
                max_source_bytes: 1024,
            },
        };
        let preceding = harness.store.inner.state();
        harness
            .store
            .inner
            .faults
            .fail_next(command.to_string(), boundary);

        assert!(harness.apply(3, command).await.is_err());
        assert_eq!(harness.store.inner.state(), preceding);

        let harness = harness.reopen().await?;
        let recovered = harness.store.inner.state();
        let transaction = recovered
            .transactions
            .get("transaction")
            .ok_or("transaction missing after reopen")?;
        match boundary {
            StorageBoundary::BeforeCommit => {
                assert!(transaction.statements.is_empty());
                assert!(transaction.latest_preview().is_none());
                assert!(recovered.transaction_reports.report(&preview).is_err());
            }
            StorageBoundary::AfterSync => {
                assert_eq!(transaction.statements.len(), 1);
                assert_eq!(transaction.latest_preview(), Some(&preview));
                let retained = recovered.transaction_reports.report(&preview)?;
                assert_eq!(retained.position(), preview.position);
                assert_eq!(retained.planning_basis(), preview.planning_basis);
            }
        }
    }
    Ok(())
}

#[nervix_primitives::test]
async fn transaction_report_and_frozen_plan_survive_snapshot_installation() -> TestResult {
    use nervix_models::{StartDomain, Statement, Timestamp, UserName};

    use crate::{
        ReplicatedTransaction, TransactionActivity, TransactionQueueLimits, TransactionState,
        TransactionStatement, TransactionStatementRequest,
    };

    let mut source = Harness::new().await?;
    let domain = Harness::domain("tenant");
    let owner = UserName::parse("operator")?;
    let at = Timestamp::from_unix_nanos(1);
    let activity = TransactionActivity::from_timeout(at, Duration::from_secs(60));
    source
        .apply(
            1,
            ConsensusCommand::PutDomain {
                domain: Box::new(domain.clone()),
                mutation: None,
            },
        )
        .await?;
    source
        .apply(
            2,
            ConsensusCommand::OpenTransaction {
                transaction: Box::new(ReplicatedTransaction::open(
                    "transaction".into(),
                    domain.id.clone(),
                    owner.clone(),
                    activity,
                )),
                max_open_transactions: 10,
            },
        )
        .await?;
    source
        .apply(
            3,
            ConsensusCommand::QueueTransactionStatement {
                id: "transaction".into(),
                owner: owner.clone(),
                domain: domain.id.clone(),
                activity,
                statement: Box::new(TransactionStatement::test_admitted(
                    TransactionStatementRequest {
                        request_reference: nervix_models::CommandExecutionReference::parse(
                            "request-0",
                        )?,
                        expected_position: 0,
                        source: "START;".into(),
                        statement: Statement::StartDomain(StartDomain {
                            start: DomainStartPoint::Resume,
                        }),
                    },
                )),
                report: Box::new(crate::transaction_report::test_report_archive(
                    "transaction",
                    &domain.id,
                    1,
                )),
                limits: TransactionQueueLimits {
                    max_statements: 10,
                    max_source_bytes: 1024,
                },
            },
        )
        .await?;
    let plan = crate::transaction::test_commit_plan("transaction", 1);
    let preview = plan.preview.clone();
    let expected_step = plan.steps[0].clone();
    let plan =
        crate::transaction_plan::test_admission_plan(&source.store.inner.state(), &domain.id, plan);
    source
        .apply(
            4,
            ConsensusCommand::StartTransactionCommit {
                id: "transaction".into(),
                owner,
                activity,
                expected_preview: preview.clone(),
                report: Box::new(crate::transaction_report::test_report_archive(
                    "transaction",
                    &domain.id,
                    1,
                )),
                plan: Box::new(plan),
            },
        )
        .await?;
    let expected_report = source
        .store
        .inner
        .state()
        .transaction_reports
        .report(&preview)?;

    let snapshot = source.store.build_snapshot().await?;
    let mut target = Harness::new().await?;
    let staged = target.receive(&snapshot.snapshot).await?;
    target
        .store
        .install_snapshot(&snapshot.meta, staged)
        .await?;
    let restored = target.store.inner.state();
    assert!(matches!(
        restored
            .transactions
            .get("transaction")
            .ok_or("transaction missing from installed snapshot")?
            .state,
        TransactionState::Committing(_)
    ));
    assert_eq!(
        restored.transaction_reports.report(&preview)?,
        expected_report
    );
    assert_eq!(
        restored
            .transaction_commit_plans
            .step("transaction", 0)?
            .decision,
        expected_step
    );
    drop(snapshot);
    Ok(())
}

#[nervix_primitives::test]
async fn reclaimed_command_retry_fence_survives_snapshot_installation() -> TestResult {
    let mut source = Harness::new().await?;
    let reference = Harness::command_reference(1);
    let owner = nervix_models::UserName::parse("operator")?;
    source.apply(1, Harness::admission(1, 64)?).await?;
    source
        .apply(
            2,
            ConsensusCommand::FinishCommandExecution {
                reference: reference.clone(),
                owner,
                request_digest: [0; 32],
                at: nervix_models::Timestamp::from_unix_nanos(1_700_000_011_000_000_000),
                result: Box::new(crate::CommandExecutionResult {
                    disposition: crate::CommandExecutionDisposition::Completed {
                        already_existed: false,
                    },
                    message: "created".to_string(),
                    diagnostics: Vec::new(),
                    statements: Vec::new(),
                    transaction: None,
                    transaction_admission: None,
                    backup: None,
                    restore: None,
                    drop_report: None,
                    stop_report: None,
                }),
            },
        )
        .await?;
    let retry_fence = nervix_models::Timestamp::from_unix_nanos(1_700_000_020_000_000_000);
    source
        .apply(
            3,
            ConsensusCommand::ReclaimCommandExecutions {
                finished_before: retry_fence,
                retry_fence,
            },
        )
        .await?;
    assert!(
        source
            .store
            .inner
            .state()
            .command_executions
            .get(&reference)
            .is_none()
    );

    let snapshot = source.store.build_snapshot().await?;
    let mut target = Harness::new().await?;
    let staged = target.receive(&snapshot.snapshot).await?;
    target
        .store
        .install_snapshot(&snapshot.meta, staged)
        .await?;
    assert_eq!(
        target.store.inner.state().command_executions.retry_fence(),
        Some(retry_fence)
    );

    target.apply(4, Harness::admission(1, 64)?).await?;
    assert!(
        target
            .store
            .inner
            .state()
            .command_executions
            .get(&reference)
            .is_none(),
        "the installed retry fence must reject the reclaimed identity"
    );
    drop(snapshot);
    Ok(())
}

#[nervix_primitives::test]
async fn transaction_effect_progress_and_cleanup_recover_with_the_applied_position() -> TestResult {
    use nervix_models::{DropModel, ModelKind, ModelName, Statement, Timestamp, UserName};

    use crate::{
        ReplicatedTransaction, TransactionActivity, TransactionCommandResult, TransactionOutcome,
        TransactionQueueLimits, TransactionState, TransactionStatement, TransactionStepEffect,
        TransactionStepResult,
    };
    for boundary in [StorageBoundary::BeforeCommit, StorageBoundary::AfterSync] {
        nervix_primitives::task::consume_budget().await;
        let mut harness = Harness::with_committed_parameters().await?;
        let domain = Harness::domain("tenant");
        // The transaction's one model step drops a VHOST and publishes this schedule.
        let schedule = ScheduledDomain::new(domain.id.clone(), Vec::new(), Vec::new());
        let owner = UserName::parse("operator")?;
        let at = Timestamp::from_unix_nanos(1);
        let activity = TransactionActivity::from_timeout(at, Duration::from_secs(60));
        harness
            .apply(
                2,
                ConsensusCommand::PutDomain {
                    domain: Box::new(domain.clone()),
                    mutation: None,
                },
            )
            .await?;
        harness
            .apply(
                3,
                ConsensusCommand::OpenTransaction {
                    transaction: Box::new(ReplicatedTransaction::open(
                        "transaction".into(),
                        domain.id.clone(),
                        owner.clone(),
                        activity,
                    )),
                    max_open_transactions: 10,
                },
            )
            .await?;
        harness
            .apply(
                4,
                ConsensusCommand::QueueTransactionStatement {
                    id: "transaction".into(),
                    owner: owner.clone(),
                    domain: domain.id.clone(),
                    activity,
                    statement: Box::new(TransactionStatement::test_admitted(
                        crate::TransactionStatementRequest {
                            request_reference: nervix_models::CommandExecutionReference::parse(
                                "request-0",
                            )?,
                            expected_position: 0,
                            source: "DROP VHOST edge;".into(),
                            statement: Statement::Drop(DropModel {
                                kind: ModelKind::Vhost,
                                name: ModelName::try_from("edge")?,
                            }),
                        },
                    )),
                    report: Box::new(crate::transaction_report::test_report_archive(
                        "transaction",
                        &domain.id,
                        1,
                    )),
                    limits: TransactionQueueLimits {
                        max_statements: 10,
                        max_source_bytes: 1024,
                    },
                },
            )
            .await?;
        let mut commit_plan = crate::transaction::test_commit_plan("transaction", 1);
        let writes = DomainWrites::between(None, Some(&schedule));
        commit_plan.steps[0].kind = crate::transaction::test_schedule_step(&writes);
        let preview = commit_plan.preview.clone();
        let planned_step = commit_plan.steps[0].clone();
        let commit_plan = crate::transaction_plan::test_admission_plan(
            &harness.store.inner.state(),
            &domain.id,
            commit_plan,
        );
        harness
            .apply(
                5,
                ConsensusCommand::StartTransactionCommit {
                    id: "transaction".into(),
                    owner,
                    activity,
                    expected_preview: commit_plan.decision().preview.clone(),
                    report: Box::new(crate::transaction_report::test_report_archive(
                        "transaction",
                        &domain.id,
                        1,
                    )),
                    plan: Box::new(commit_plan),
                },
            )
            .await?;
        let preceding = harness.store.inner.state();
        let admitted_report = preceding.transaction_reports.report(&preview)?;
        assert_eq!(admitted_report.execution_steps().len(), 1);
        assert_eq!(
            preceding
                .transaction_commit_plans
                .step("transaction", 0)?
                .decision,
            planned_step
        );
        let mutation = preceding
            .transactions
            .get("transaction")
            .and_then(ReplicatedTransaction::domain_mutation)
            .cloned()
            .ok_or("committing transaction mutation lease missing")?;
        assert_eq!(mutation.recovery_fence().revision(), 5);
        assert_eq!(preceding.domain_mutations.get(&domain.id), Some(&mutation));
        let change = preceding
            .domain_planning_inputs(&domain.id)
            .model_change(Some(&schedule));
        let mut applying_impact = planned_step.impact.clone();
        *applying_impact.actual_mut() = nervix_models::ActualExecutionStepImpact::applying();
        let command = ConsensusCommand::AdvanceTransactionCommit {
            tenure: None,
            id: "transaction".into(),
            expected_next_statement: 0,
            next_statement: 1,
            at,
            result: Box::new(TransactionStepResult {
                published_drop: None,
                impact: applying_impact,
                result: TransactionCommandResult {
                    success: true,
                    message: "dropped VHOST 'edge'".into(),
                    diagnostics: vec![],
                    already_existed: false,
                    admission: None,
                },
            }),
            effect: Some(Box::new(TransactionStepEffect::ChangeDomainSchedule {
                change: Box::new(change),
            })),
            completion: Some(TransactionOutcome::Committed),
        };
        harness
            .store
            .inner
            .faults
            .fail_next(command.to_string(), boundary);
        assert!(harness.apply(6, command).await.is_err());
        assert_eq!(harness.store.inner.state(), preceding);
        let mut harness = harness.reopen().await?;
        let recovered = harness.store.inner.state();
        let recovered_report = recovered.transaction_reports.report(&preview)?;
        assert_eq!(recovered_report.domain(), admitted_report.domain());
        assert_eq!(recovered_report.position(), admitted_report.position());
        assert_eq!(recovered_report.operations(), admitted_report.operations());
        let expected_planned = match boundary {
            StorageBoundary::BeforeCommit => admitted_report.execution_steps()[0].planned(),
            StorageBoundary::AfterSync => planned_step.impact.planned(),
        };
        assert_eq!(
            recovered_report.execution_steps()[0].planned(),
            expected_planned
        );
        let expected_outcome = match boundary {
            StorageBoundary::BeforeCommit => nervix_models::ExecutionStepOutcome::Unattempted,
            StorageBoundary::AfterSync => nervix_models::ExecutionStepOutcome::Applying,
        };
        assert_eq!(
            recovered_report.execution_steps()[0].actual().outcome,
            expected_outcome
        );
        assert_eq!(
            recovered
                .transaction_commit_plans
                .step("transaction", 0)?
                .decision,
            planned_step
        );
        assert_eq!(
            recovered.domain_mutations.get(&domain.id),
            Some(&mutation),
            "reopening retains the committing transaction's domain mutation fence"
        );
        match boundary {
            StorageBoundary::BeforeCommit => assert_eq!(harness.store.inner.state(), preceding),
            StorageBoundary::AfterSync => {
                let state = harness.store.inner.state();
                let transaction = state
                    .transactions
                    .get("transaction")
                    .ok_or("committed transaction missing")?;
                assert_eq!(transaction.completed_statement_count(), 0);
                assert!(transaction.finished_outcome().is_none());
                let TransactionState::Committing(progress) = &transaction.state else {
                    return Err("transaction should be applying its committed effect".into());
                };
                assert_eq!(
                    progress
                        .applying
                        .as_ref()
                        .ok_or("applying transaction step missing")?
                        .effect_revision,
                    6
                );
                assert_eq!(state.schedule.scheduled(&domain.id), Some(schedule));
                assert_eq!(state.runtime_revision, 6);
                assert_eq!(state.last_applied_log_id, Some(Harness::log_id(6)));
                harness
                    .apply(
                        7,
                        ConsensusCommand::CompleteTransactionApplication {
                            id: "transaction".into(),
                            expected_next_statement: 0,
                            at,
                            actual: Box::new(nervix_models::ActualExecutionStepImpact::applying()),
                            outcome: crate::TransactionApplicationOutcome::Applied,
                        },
                    )
                    .await?;
                let completed = harness.store.inner.state();
                let transaction = completed
                    .transactions
                    .get("transaction")
                    .ok_or("completed transaction missing")?;
                assert_eq!(transaction.completed_statement_count(), 1);
                assert_eq!(
                    transaction.finished_outcome(),
                    Some(&TransactionOutcome::Committed)
                );
                let completed_report = completed.transaction_reports.report(&preview)?;
                assert!(matches!(
                    completed_report.execution_steps()[0].actual().outcome,
                    nervix_models::ExecutionStepOutcome::Applied
                ));
                assert!(
                    !completed.domain_mutations.contains_key(&domain.id),
                    "the terminal explicit transaction releases its domain mutation"
                );
                harness
                    .apply(
                        8,
                        ConsensusCommand::RemoveFinishedTransactions {
                            finished_before: at,
                        },
                    )
                    .await?;
                let harness = harness.reopen().await?;
                let state = harness.store.inner.state();
                assert_eq!(state.transactions.len(), 0);
                assert!(state.transaction_reports.report(&preview).is_err());
                assert!(
                    state
                        .transaction_commit_plans
                        .step("transaction", 0)
                        .is_err()
                );
                assert_eq!(state.runtime_revision, 6);
                assert_eq!(state.last_applied_log_id, Some(Harness::log_id(8)));
            }
        }
    }
    Ok(())
}

#[nervix_primitives::test]
async fn membership_recovery_uses_the_same_atomic_application_metadata() -> TestResult {
    use std::collections::BTreeSet;
    for boundary in [StorageBoundary::BeforeCommit, StorageBoundary::AfterSync] {
        nervix_primitives::task::consume_budget().await;
        let mut harness = Harness::new().await?;
        let membership = openraft::Membership::new(
            vec![BTreeSet::from([Harness::node()])],
            BTreeMap::from([(Harness::node(), crate::Node::new("https://node-1.invalid"))]),
        )?;
        let entry = EntryOf::<TypeConfig> {
            log_id: Harness::log_id(1),
            payload: EntryPayload::Membership(membership.clone()),
        };
        harness
            .store
            .inner
            .faults
            .fail_next("apply".into(), boundary);
        assert!(
            harness
                .store
                .apply(futures_util::stream::iter([Ok((entry, None))]))
                .await
                .is_err()
        );
        assert_eq!(harness.store.applied_state().await?.0, None);
        let mut harness = harness.reopen().await?;
        let (applied, stored_membership) = harness.store.applied_state().await?;
        match boundary {
            StorageBoundary::BeforeCommit => {
                assert_eq!(applied, None);
                assert_eq!(stored_membership, StoredMembershipOf::default());
            }
            StorageBoundary::AfterSync => {
                assert_eq!(applied, Some(Harness::log_id(1)));
                assert_eq!(
                    stored_membership,
                    StoredMembership::new(applied, membership)
                );
            }
        }
    }
    Ok(())
}

#[nervix_primitives::test]
async fn current_record_storage_requires_its_metadata() -> TestResult {
    let mut harness = Harness::new().await?;
    harness
        .apply(
            1,
            ConsensusCommand::PutDomain {
                domain: Box::new(Harness::domain("tenant")),
                mutation: None,
            },
        )
        .await?;
    harness.store.inner.sm.remove(KEY_METADATA)?;
    harness
        .store
        .inner
        .db
        .persist(fjall::PersistMode::SyncAll)?;
    let Harness {
        directory,
        store,
        executor,
        licensing: _,
    } = harness;
    drop(store);
    let result = Harness::open(directory, executor, crate::LicensingEnvironment::default()).await;
    assert!(matches!(result, Err(error) if error.to_string().contains("recreate")));
    Ok(())
}

#[nervix_primitives::test]
async fn current_consensus_storage_rejects_an_unknown_keyspace() -> TestResult {
    // The previous membership capability shape was stored under this exact namespace.
    for name in ["unrecognized", "raft_8f685aef7a7c4c16_state"] {
        let directory = TempDir::new()?;
        let database = Database::builder(directory.path()).open()?;
        database.keyspace(name, KeyspaceCreateOptions::default)?;
        let result = FjallStore::from_database(
            database,
            Executor::default(),
            crate::RaftOperationSettings::default(),
            crate::RaftRetentionSettings::default(),
            crate::LicensingEnvironment::default(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Consensus),
        )
        .await;
        let Err(error) = result else {
            panic!("keyspace {name} cannot supply the current consensus storage contract");
        };
        let cause = error
            .get_ref()
            .assured("the opening error retains its typed storage cause");
        assert!(matches!(
            cause.downcast_ref::<StorageFailure>(),
            Some(StorageFailure::InvalidState)
        ));
        assert!(
            error
                .to_string()
                .contains("recreate the node's stored state")
        );
    }
    Ok(())
}

/// An append stores every entry under its own index, so a log record under another index is damaged
/// storage, which every read refuses with the documented typed failure.
#[nervix_primitives::test]
async fn a_log_entry_stored_under_another_index_fails_typed() -> TestResult {
    let mut harness = Harness::new().await?;
    harness.append(2).await?;
    let logs = &harness.store.inner.shared.logs;
    let second = logs
        .get(StoreInner::log_key(2))?
        .ok_or("the harness appended a second entry")?;
    logs.remove(StoreInner::log_key(2))?;
    logs.insert(StoreInner::log_key(3), second)?;

    let read = harness
        .store
        .get_log_reader()
        .await
        .try_get_log_entries(..)
        .await;
    let state = harness.store.get_log_state().await;

    for outcome in [read.map(|_| ()), state.map(|_| ())] {
        let error = outcome.expect_err("the entry of index 2 is stored under index 3");
        let failure = error
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<StorageFailure>());
        assert!(
            matches!(failure, Some(StorageFailure::InvalidState)),
            "{error:?}"
        );
    }
    Ok(())
}
