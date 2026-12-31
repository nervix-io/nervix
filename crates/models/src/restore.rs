//! The restore statements, the steps a restore applies, and the report it returns.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The `RESTORE` Model, the policy for users that already exist, the steps a restore
//!   applies in their fixed order, and the report a restore answers and its outcome records.
//! - **Depends on.** Vocabulary names, timestamps, archive digests, the transaction impact report a
//!   dry run carries and the memory warnings of a restore that applied.
//! - **Must not know.** The archive's encoding, how an archive travels to the leader or is staged
//!   there, or how a step reaches consensus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{fmt, num::NonZeroU64};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, EnumString};

use crate::{
    ArchiveDigest, ClusterNodeName, CommandExecutionReference, DomainName, MemoryWarnings,
    Timestamp, TransactionImpactReport,
};

/// Authority for one stopped-domain state installation. The generation is the committed log
/// position that admitted this attempt; checkpoint revisions describe guest history instead.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RestoreStateAuthority {
    pub leader: ClusterNodeName,
    pub term: u64,
    pub execution: CommandExecutionReference,
    pub mutation_revision: u64,
    pub generation: u64,
}

/// `RESTORE CLUSTER FROM '<file>' [RESUME] [ON EXISTING USER FAIL | SKIP | REPLACE] [DRY RUN]` or
/// `RESTORE DOMAIN <name> [AS <new_name>] FROM '<file>' [RESUME] [DRY RUN]`.
///
/// The client that sent the statement reads the archive from `source` and streams it to the
/// leader, which never reads the path.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct Restore {
    pub scope: RestoreScope,
    /// The local archive file the client reads.
    pub source: String,
    pub mode: RestoreMode,
    /// Which archived runtime state the restore installs.
    pub state: RestoreState,
    /// The lifecycle installed after the complete state generation is published.
    pub lifecycle: RestoreLifecycle,
}

/// Whether restoration leaves a domain stopped or resumes its archived start.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum RestoreLifecycle {
    #[default]
    Stopped,
    Resume,
}

/// The runtime state a restore installs into each stopped domain.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum RestoreState {
    #[default]
    All,
    /// Install state other than source positions.
    WithoutSourceOffsets,
    /// Install configuration only.
    ConfigurationOnly,
}

/// What a restore recreates.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum RestoreScope {
    /// Every user and every domain of a cluster archive.
    Cluster { existing_users: ExistingUserPolicy },
    /// One domain of an archive, restored under its archived name or under `target`.
    Domain {
        domain: DomainName,
        /// `AS <new_name>`. Absent restores the domain under its archived name.
        target: Option<DomainName>,
    },
}

impl RestoreScope {
    /// The name a domain named `archived` in the archive is restored under.
    pub fn target_of<'name>(&'name self, archived: &'name DomainName) -> &'name DomainName {
        match self {
            Self::Cluster { .. } => archived,
            Self::Domain {
                target: Some(target),
                ..
            } => target,
            Self::Domain { target: None, .. } => archived,
        }
    }
}

/// What a cluster restore does with an archived user whose name the cluster already has.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
    EnumString,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum ExistingUserPolicy {
    /// Refuses the whole restore before it writes anything.
    #[default]
    Fail,
    /// Keeps the existing user and its password.
    Skip,
    /// Replaces the existing user's password hash with the archived one.
    Replace,
}

/// Whether a restore applies what it plans.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
)]
#[strum(serialize_all = "snake_case")]
pub enum RestoreMode {
    Apply,
    /// `DRY RUN`: verify and plan, and change nothing.
    DryRun,
}

/// The archive a restore reads, as its client declared it before sending a byte.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct RestoreArchive {
    /// The archive file's exact size.
    pub total_bytes: NonZeroU64,
    /// The BLAKE3 digest of the whole archive file.
    pub digest: ArchiveDigest,
}

/// One step of a restore that changes the cluster. A restore applies its steps in a fixed order:
/// the users, then for each domain its creation, its resource versions, and its models.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
pub enum RestoreStep {
    /// Importing the archived users under the restore's policy.
    Users,
    /// Creating the domain, stopped, with its declared resources.
    CreateDomain(DomainName),
    /// Importing every completed resource version of the domain under its archived number.
    ImportResources(DomainName),
    /// Applying the domain's models.
    ApplyModels(DomainName),
}

impl fmt::Display for RestoreStep {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Users => formatter.write_str("import users"),
            Self::CreateDomain(domain) => write!(formatter, "create domain '{domain}'"),
            Self::ImportResources(domain) => {
                write!(formatter, "import resource versions of domain '{domain}'")
            }
            Self::ApplyModels(domain) => write!(formatter, "apply models of domain '{domain}'"),
        }
    }
}

/// What became of one step of a restore.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
)]
#[strum(serialize_all = "snake_case")]
pub enum RestoreStepOutcome {
    /// The step's effects are in place.
    Applied,
    /// A dry run planned the step and applied nothing.
    Planned,
    /// The step failed. The steps before it stay applied, and none after it was attempted.
    Failed,
    /// An earlier step failed before this one was reached.
    NotAttempted,
}

/// One step of a restore and what became of it.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RestoreStepReport {
    pub step: RestoreStep,
    pub outcome: RestoreStepOutcome,
}

/// The users a cluster restore imports, by what it does with each.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct RestoredUsers {
    /// Archived users the cluster did not have.
    pub created: u64,
    /// Existing users `ON EXISTING USER SKIP` kept.
    pub skipped: u64,
    /// Existing users `ON EXISTING USER REPLACE` gave the archived password hash.
    pub replaced: u64,
}

/// One domain a restore recreates.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RestoredDomain {
    /// The domain's name in the archive.
    pub source: DomainName,
    /// The name the domain is restored under.
    pub domain: DomainName,
    /// The completed resource versions the restore imports, each under its archived number.
    pub resource_versions: u64,
    /// The models the restore applies.
    pub models: u64,
    /// The lifecycle after complete publication, or planned lifecycle for a dry run.
    pub status: crate::DomainStatus,
    /// The archived start generation, preserved even when restoration resumes execution.
    pub start_version: u64,
    /// For a dry run, the transaction planner's report on the domain's model run. Absent when the
    /// restore applies, and when the domain holds no models.
    pub planned_models: Option<TransactionImpactReport>,
    /// What the servers lacked of the memory planned for the models the restore applied. Absent when
    /// they lacked nothing that is known, and for a dry run, whose `planned_models` holds the whole
    /// plan.
    pub applied_memory_warnings: Option<MemoryWarnings>,
}

impl RestoredDomain {
    /// What the servers lack of the memory planned for the domain's models, whether the restore
    /// applied them or a dry run planned them. Absent when they lack nothing that is known.
    pub fn memory_warnings(&self) -> Option<MemoryWarnings> {
        if let Some(applied) = &self.applied_memory_warnings {
            return Some(applied.clone());
        }
        let planned = self.planned_models.as_ref()?;
        let warnings = planned.memory()?.warnings();
        if warnings.is_empty() {
            return None;
        }
        Some(warnings)
    }
}

/// What a restore did, or for a dry run what it would do.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RestoreReport {
    pub mode: RestoreMode,
    pub archive: RestoreArchive,
    /// When the backup that wrote the archive read its contents.
    pub captured_at: Timestamp,
    /// The users a cluster restore imports. Absent for a domain restore, which imports none.
    pub users: Option<RestoredUsers>,
    /// Every domain the restore recreates, in archive order.
    pub domains: Vec<RestoredDomain>,
    /// Every step, in the order the restore applies them.
    pub steps: Vec<RestoreStepReport>,
}

impl RestoreReport {
    /// The step that failed, when one did.
    pub fn failed_step(&self) -> Option<&RestoreStep> {
        // A report holds one entry per step of its restore, three for each domain and one for the
        // users, which is what bounds this walk.
        for report in &self.steps {
            if report.outcome == RestoreStepOutcome::Failed {
                return Some(&report.step);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, num::NonZeroU16};

    use meticulous::ResultExt as _;

    use super::*;
    use crate::{
        ActualExecutionStepImpact, CrowdedParametrizer, DomainStatus, ExecutionStepImpactReport,
        ImpactEffects, ImpactPlanningBasis, ImpactReportCompleteness, MemoryAssessment, ModelKind,
        ModelName, NodeRef, OperationImpactReport, ParametrizerName, PauseRequirement,
        PlannedExecutionStepImpact, TransactionOperation, TransactionOperationRange,
        TransactionPosition,
    };

    fn domain(name: &str) -> DomainName {
        DomainName::parse(name).assured("the test domain is an identifier-shaped literal")
    }

    #[test]
    fn a_domain_restores_under_its_target_name_when_one_is_given() {
        let archived = domain("prod");
        let renamed = RestoreScope::Domain {
            domain: archived.clone(),
            target: Some(domain("prod_copy")),
        };
        assert_eq!(renamed.target_of(&archived).as_str(), "prod_copy");
        let same = RestoreScope::Domain {
            domain: archived.clone(),
            target: None,
        };
        assert_eq!(same.target_of(&archived).as_str(), "prod");
        let cluster = RestoreScope::Cluster {
            existing_users: ExistingUserPolicy::Fail,
        };
        assert_eq!(cluster.target_of(&archived).as_str(), "prod");
    }

    #[test]
    fn steps_name_what_they_change() {
        assert_eq!(RestoreStep::Users.to_string(), "import users");
        assert_eq!(
            RestoreStep::CreateDomain(domain("prod")).to_string(),
            "create domain 'prod'"
        );
        assert_eq!(
            RestoreStep::ImportResources(domain("prod")).to_string(),
            "import resource versions of domain 'prod'"
        );
        assert_eq!(
            RestoreStep::ApplyModels(domain("prod")).to_string(),
            "apply models of domain 'prod'"
        );
    }

    #[test]
    fn existing_user_policies_parse_from_their_own_names() {
        for policy in [
            ExistingUserPolicy::Fail,
            ExistingUserPolicy::Skip,
            ExistingUserPolicy::Replace,
        ] {
            assert_eq!(policy.as_ref().parse::<ExistingUserPolicy>(), Ok(policy));
        }
    }

    #[test]
    fn a_restored_domain_warns_of_what_was_planned_or_applied() {
        let crowded = MemoryWarnings {
            crowded: vec![CrowdedParametrizer {
                parametrizer: ParametrizerName::parse("by_tenant")
                    .assured("the test parametrizer is a valid literal name"),
                partitions: NonZeroU16::MAX,
                max_branches: NonZeroU64::MIN,
            }],
            ..MemoryWarnings::default()
        };
        let assessed = |crowded: Vec<CrowdedParametrizer>| {
            let step = TransactionOperationRange::from_index_and_count(0, 1)
                .assured("one test operation forms an addressable range");
            let planned = PlannedExecutionStepImpact {
                completeness: ImpactReportCompleteness::Complete,
                pause: PauseRequirement::NoPause,
                effects: ImpactEffects::default(),
            };
            let memory = MemoryAssessment {
                nodes: Vec::new(),
                servers: BTreeMap::new(),
                crowded,
            };
            let created = NodeRef::new(
                ModelKind::Parametrizer,
                ModelName::parse("by_tenant").assured("the test model is a valid literal name"),
            );
            TransactionImpactReport::new(
                domain("prod"),
                TransactionPosition::new(1),
                ImpactPlanningBasis::new([7; 32]),
                ImpactReportCompleteness::Complete,
                vec![OperationImpactReport {
                    number: step.first(),
                    operation: TransactionOperation::CreateConfiguration {
                        domain: domain("prod"),
                        node: created,
                    },
                    execution_step: step,
                    completeness: ImpactReportCompleteness::Complete,
                    reasons: Vec::new(),
                    contribution: ImpactEffects::default(),
                }],
                vec![
                    ExecutionStepImpactReport::new(
                        step,
                        planned,
                        ActualExecutionStepImpact::unattempted(),
                    )
                    .with_memory(Some(memory)),
                ],
            )
            .assured("the test report has one operation in one step")
        };
        let restored = |planned_models, applied_memory_warnings| RestoredDomain {
            source: domain("prod"),
            domain: domain("prod"),
            resource_versions: 0,
            models: 1,
            status: DomainStatus::Stopped,
            start_version: 1,
            planned_models,
            applied_memory_warnings,
        };
        assert_eq!(restored(None, None).memory_warnings(), None);
        assert_eq!(
            restored(Some(assessed(Vec::new())), None).memory_warnings(),
            None,
            "a plan its servers have room for warns of nothing"
        );
        assert_eq!(
            restored(Some(assessed(crowded.crowded.clone())), None).memory_warnings(),
            Some(crowded.clone())
        );
        assert_eq!(
            restored(None, Some(crowded.clone())).memory_warnings(),
            Some(crowded)
        );
    }

    #[test]
    fn a_report_names_its_failed_step() {
        let prod = domain("prod");
        let report = RestoreReport {
            mode: RestoreMode::Apply,
            archive: RestoreArchive {
                total_bytes: NonZeroU64::MIN,
                digest: ArchiveDigest::from_bytes([7; 32]),
            },
            captured_at: Timestamp::from_unix_nanos(0),
            users: None,
            domains: Vec::new(),
            steps: vec![
                RestoreStepReport {
                    step: RestoreStep::CreateDomain(prod.clone()),
                    outcome: RestoreStepOutcome::Applied,
                },
                RestoreStepReport {
                    step: RestoreStep::ImportResources(prod.clone()),
                    outcome: RestoreStepOutcome::Failed,
                },
                RestoreStepReport {
                    step: RestoreStep::ApplyModels(prod.clone()),
                    outcome: RestoreStepOutcome::NotAttempted,
                },
            ],
        };
        assert_eq!(
            report.failed_step(),
            Some(&RestoreStep::ImportResources(prod))
        );
    }
}
