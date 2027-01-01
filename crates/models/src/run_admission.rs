//! Run-bound scheduler admission requests and decisions.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The monotonic admission generation within a process run, the run-bound admission
//!   identity, the request and scheduler decision payloads, the pure authorization and boundary
//!   validation rules, and their typed refusal reasons.
//! - **Depends on.** Cluster node identities, domain/unit references, record generations, move
//!   identities/phases, and serialization crates.
//! - **Must not know.** Consensus storage, Raft log reads, scheduling heuristics, gossip, or
//!   runtime graph internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{fmt, num::NonZeroU64};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    ClusterNodeIdentity, ClusterNodeIncarnation, DomainName, MoveId, MovePhase, NodeUnitRef,
    RecordGeneration, UnitRecord,
};

/// Monotonic sequence number of one admission lifecycle within a single process run.
///
/// Every process starts at [`AdmissionGeneration::FIRST`]. If the same process run must
/// re-establish admission after its previous grant was invalidated (for example after being
/// recorded lost and returning), it advances to the next generation so progress and grants remain
/// scoped to each admission even within one process incarnation.
#[derive(
    Debug,
    Clone,
    Copy,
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
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord, Hash))]
#[serde(transparent)]
pub struct AdmissionGeneration(NonZeroU64);

/// Raised when an admission generation would overflow `u64::MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("admission generation sequence exhausted at u64::MAX")]
pub struct AdmissionGenerationExhausted;

impl AdmissionGeneration {
    /// The first admission generation of a process run.
    pub const FIRST: Self = Self(NonZeroU64::MIN);

    pub const fn new(value: NonZeroU64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// Returns the strictly greater next admission generation, or reports exhaustion at
    /// `u64::MAX`.
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "pure monotonic admission generation exhaustion check without I/O"
        )
    )]
    pub const fn next(self) -> Result<Self, AdmissionGenerationExhausted> {
        match self.0.checked_add(1) {
            Some(next) => Ok(Self(next)),
            None => Err(AdmissionGenerationExhausted),
        }
    }

    /// Returns the generation following `current`, or [`Self::FIRST`] when none existed yet.
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "pure monotonic admission generation exhaustion check without I/O"
        )
    )]
    pub const fn after(current: Option<Self>) -> Result<Self, AdmissionGenerationExhausted> {
        match current {
            Some(current) => current.next(),
            None => Ok(Self::FIRST),
        }
    }
}

impl fmt::Display for AdmissionGeneration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Identifies one admission attempt of one exact process run.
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
pub struct RunAdmissionId {
    pub run: ClusterNodeIdentity,
    pub generation: AdmissionGeneration,
}

impl RunAdmissionId {
    pub const fn new(run: ClusterNodeIdentity, generation: AdmissionGeneration) -> Self {
        Self { run, generation }
    }
}

impl fmt::Display for RunAdmissionId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}#gen={}", self.run, self.generation)
    }
}

/// A returning or starting server's request for an explicit scheduler decision after its local
/// strict quorum read applied.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ProposeRunAdmissionRequest {
    pub admission: RunAdmissionId,
    /// The Raft log index confirmed by a fresh strict quorum read (`ReadIndex`) and applied
    /// locally before submitting this request.
    pub strict_read_log_index: u64,
}

/// A committed admission request awaiting an explicit scheduler decision.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CommittedRunAdmissionRequest {
    pub admission: RunAdmissionId,
    pub strict_read_log_index: u64,
    /// The Raft log index at which this request committed.
    pub request_log_index: u64,
    /// The revision of the committed `NodeRecord` for `admission.run` when this request committed.
    pub node_record_revision: u64,
}

/// The exact role authorized for one scheduled unit in a [`RunAdmissionDecision`].
#[derive(
    Debug,
    Clone,
    Copy,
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
pub enum AuthorizedUnitRole {
    /// Authorized primary ownership of the unit at the exact record generation and owner revision.
    /// When the unit is in a recorded move, `move_id` and `move_phase` bind the authorization to
    /// that exact move phase (`Preparing` for a returning source revalidated before switch, or
    /// `Switched` for the destination).
    Primary {
        owner_revision: u64,
        unit_generation: RecordGeneration,
        move_id: Option<MoveId>,
        move_phase: Option<MovePhase>,
    },
    /// Authorized replica role for the unit at the exact record generation and owner revision.
    Replica {
        owner_revision: u64,
        unit_generation: RecordGeneration,
    },
    /// Authorized configured-port server listener role (HTTP/HTTPS endpoint ingestor) on a live
    /// server.
    ServerListener,
}

/// One authorized unit assignment within a [`RunAdmissionDecision`].
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct AuthorizedUnitAssignment {
    pub domain: DomainName,
    pub unit: NodeUnitRef,
    pub role: AuthorizedUnitRole,
}

/// The committed consensus basis binding a [`RunAdmissionDecision`] to the exact request,
/// placement generation, runtime revision, and leader tenure that produced it.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct RunAdmissionBasis {
    /// The Raft log index of the [`CommittedRunAdmissionRequest`] answered by this decision.
    pub request_log_index: u64,
    /// The Raft `last_applied` log index the scheduler observed when making this decision.
    pub scheduler_basis_log_index: u64,
    /// The Raft log index at which this decision committed.
    pub decision_log_index: u64,
    /// The committed `runtime_revision` covered by this decision.
    pub runtime_revision: u64,
    /// The monotonic placement/ownership generation covered by this decision.
    pub placement_generation: u64,
    /// The Raft term of the leader whose scheduler issued this decision.
    pub leader_term: u64,
}

/// A leader scheduler's proposed admission decision before Raft assigns its `decision_log_index`
/// and `leader_term`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ProposeRunAdmissionDecision {
    pub admission: RunAdmissionId,
    pub request_log_index: u64,
    pub scheduler_basis_log_index: u64,
    pub runtime_revision: u64,
    pub placement_generation: u64,
    pub assigned_units: Vec<AuthorizedUnitAssignment>,
    pub authorized_clock_domains: Vec<DomainName>,
}

/// A committed, run-bound scheduler decision authorizing one admission of one server run.
///
/// A decision may authorize zero units (`assigned_units.is_empty()`), for example for a learner, a
/// cordoned server, or a server whose units were moved away while it was down.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RunAdmissionDecision {
    pub admission: RunAdmissionId,
    pub basis: RunAdmissionBasis,
    pub assigned_units: Vec<AuthorizedUnitAssignment>,
    pub authorized_clock_domains: Vec<DomainName>,
}

/// Why a candidate [`RunAdmissionDecision`] does not authorize a local admission request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RunAdmissionRejection {
    #[error("decision targets a different node identity or process incarnation")]
    RunMismatch,
    #[error("decision targets a different admission generation within this process run")]
    GenerationMismatch,
    #[error("decision answers a different admission request log index")]
    RequestLogIndexMismatch,
    #[error("scheduler basis log index precedes the admission request log index")]
    BasisPrecedesRequest,
    #[error("decision log index is not strictly after the admission request log index")]
    DecisionNotAfterRequest,
    #[error("decision log index precedes the scheduler basis log index")]
    DecisionPrecedesBasis,
}

/// Pure full-width boundary check for the numeric identity, generation, and log-index ordering of
/// a run-bound scheduler admission decision.
///
/// Separated so both production validation and full-width Kani proofs verify the exact same rules
/// without string allocations.
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "pure boundary validation outcome for run-admission decisions without I/O"
    )
)]
pub const fn validate_run_admission_boundaries(
    expected_incarnation: ClusterNodeIncarnation,
    expected_generation: AdmissionGeneration,
    expected_request_log_index: u64,
    decision_incarnation: ClusterNodeIncarnation,
    decision_generation: AdmissionGeneration,
    basis: RunAdmissionBasis,
) -> Result<(), RunAdmissionRejection> {
    if expected_incarnation.get() != decision_incarnation.get() {
        return Err(RunAdmissionRejection::RunMismatch);
    }
    if expected_generation.get() != decision_generation.get() {
        return Err(RunAdmissionRejection::GenerationMismatch);
    }
    if basis.request_log_index != expected_request_log_index {
        return Err(RunAdmissionRejection::RequestLogIndexMismatch);
    }
    if basis.scheduler_basis_log_index < basis.request_log_index {
        return Err(RunAdmissionRejection::BasisPrecedesRequest);
    }
    if basis.decision_log_index <= basis.request_log_index {
        return Err(RunAdmissionRejection::DecisionNotAfterRequest);
    }
    if basis.decision_log_index < basis.scheduler_basis_log_index {
        return Err(RunAdmissionRejection::DecisionPrecedesBasis);
    }
    Ok(())
}

/// Pure boundary rule deciding whether a returning run may hold primary ownership of a unit when a
/// recorded move is active on that unit.
///
/// - When no move is active (`move_phase == None`), the unit is authorized iff it is placed on the
///   local node (`placed_on_local`).
/// - Before switch (`MovePhase::Preparing`), a returning source may keep the unit only after
///   explicit scheduler revalidation (`placed_on_local && revalidated_for_move`).
/// - After switch (`MovePhase::Switched`), the former source can never take the unit back; only
///   the move's destination (`is_move_destination && placed_on_local`) is authorized.
pub const fn authorize_primary_under_move(
    placed_on_local: bool,
    move_phase: Option<MovePhase>,
    is_move_source: bool,
    is_move_destination: bool,
    revalidated_for_move: bool,
) -> bool {
    if !placed_on_local {
        return false;
    }
    match move_phase {
        None => true,
        Some(MovePhase::Preparing) => !is_move_source || revalidated_for_move,
        Some(MovePhase::Switched) => is_move_destination && !is_move_source,
    }
}

impl RunAdmissionDecision {
    /// Checks whether this decision authorizes `expected_admission` for
    /// `expected_request_log_index`.
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "pure run-admission request matching outcome without I/O"
        )
    )]
    pub fn authorizes_request(
        &self,
        expected_admission: &RunAdmissionId,
        expected_request_log_index: u64,
    ) -> Result<(), RunAdmissionRejection> {
        if self.admission.run.node_id() != expected_admission.run.node_id() {
            return Err(RunAdmissionRejection::RunMismatch);
        }
        validate_run_admission_boundaries(
            expected_admission.run.incarnation(),
            expected_admission.generation,
            expected_request_log_index,
            self.admission.run.incarnation(),
            self.admission.generation,
            self.basis,
        )
    }

    /// Checks whether this decision (or a strictly newer committed runtime revision applied after
    /// this decision) authorizes `local_run` to run `unit` in `domain` given its committed
    /// [`UnitRecord`].
    pub fn authorizes_local_unit(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        committed: &UnitRecord,
        local_run: &ClusterNodeIdentity,
        current_runtime_revision: u64,
    ) -> bool {
        if &self.admission.run != local_run {
            return false;
        }
        let placed_on_local = committed.actual.is_primary_on(local_run.node_id());
        let (move_phase, is_source, is_destination) = match &committed.moving {
            Some(recorded) => (
                Some(recorded.phase),
                &recorded.unit_move.source.node == local_run.node_id(),
                recorded
                    .unit_move
                    .destination
                    .as_ref()
                    .is_some_and(|dest| &dest.node == local_run.node_id()),
            ),
            None => (None, false, false),
        };
        if current_runtime_revision > self.basis.runtime_revision {
            // A later committed schedule revision supersedes the initial decision snapshot, while
            // still enforcing move-phase ownership boundaries for this admitted run.
            return authorize_primary_under_move(
                placed_on_local,
                move_phase,
                is_source,
                is_destination,
                true,
            );
        }
        let matching_assignment = self
            .assigned_units
            .iter()
            .find(|assignment| &assignment.domain == domain && &assignment.unit == unit);
        let Some(assignment) = matching_assignment else {
            return false;
        };
        match assignment.role {
            AuthorizedUnitRole::Primary {
                owner_revision,
                unit_generation,
                move_id,
                move_phase: authorized_phase,
            } => {
                if owner_revision != committed.owner_revision
                    || unit_generation != committed.generation
                {
                    return false;
                }
                let expected_move_id = committed.moving.as_ref().map(|m| m.unit_move.id);
                if move_id != expected_move_id || authorized_phase != move_phase {
                    return false;
                }
                authorize_primary_under_move(
                    placed_on_local,
                    move_phase,
                    is_source,
                    is_destination,
                    true,
                )
            }
            AuthorizedUnitRole::Replica {
                owner_revision,
                unit_generation,
            } => {
                owner_revision == committed.owner_revision
                    && unit_generation == committed.generation
                    && committed
                        .actual
                        .replica_nodes()
                        .into_iter()
                        .any(|replica| replica == local_run.node_id())
            }
            AuthorizedUnitRole::ServerListener => true,
        }
    }

    /// Checks whether this decision authorizes `domain`'s clock on this node at
    /// `current_runtime_revision`.
    pub fn authorizes_clock_domain(
        &self,
        domain: &DomainName,
        current_runtime_revision: u64,
    ) -> bool {
        if current_runtime_revision > self.basis.runtime_revision {
            return true;
        }
        self.authorized_clock_domains.binary_search(domain).is_ok()
    }

    /// Returns true if `self` is strictly newer than `earlier` for the same node name.
    pub fn supersedes(&self, earlier: &Self) -> bool {
        if self.admission.run.node_id() != earlier.admission.run.node_id() {
            return false;
        }
        (
            self.admission.run.incarnation(),
            self.admission.generation,
            self.basis.decision_log_index,
        ) > (
            earlier.admission.run.incarnation(),
            earlier.admission.generation,
            earlier.basis.decision_log_index,
        )
    }
}

#[cfg(kani)]
mod kani_proofs {
    use std::num::NonZeroU64;

    use super::*;

    #[kani::proof]
    fn admission_generation_is_strictly_monotonic_and_reports_exhaustion() {
        let raw: u64 = kani::any();
        let Some(non_zero) = NonZeroU64::new(raw) else {
            return;
        };
        let generation = AdmissionGeneration::new(non_zero);
        match generation.next() {
            Ok(next) => {
                assert!(raw < u64::MAX);
                assert!(next.get() == raw + 1);
                assert!(next > generation);
                kani::cover!(generation == AdmissionGeneration::FIRST);
            }
            Err(AdmissionGenerationExhausted) => {
                assert!(raw == u64::MAX);
                kani::cover!(true);
            }
        }
    }

    #[kani::proof]
    fn run_admission_decision_requires_exact_identity_generation_and_strict_log_order() {
        let expected_inc: u64 = kani::any();
        let decision_inc: u64 = kani::any();
        let expected_gen_raw: u64 = kani::any();
        let decision_gen_raw: u64 = kani::any();
        let Some(expected_gen_nz) = NonZeroU64::new(expected_gen_raw) else {
            return;
        };
        let Some(decision_gen_nz) = NonZeroU64::new(decision_gen_raw) else {
            return;
        };
        let expected_req: u64 = kani::any();
        let basis = RunAdmissionBasis {
            request_log_index: kani::any(),
            scheduler_basis_log_index: kani::any(),
            decision_log_index: kani::any(),
            runtime_revision: kani::any(),
            placement_generation: kani::any(),
            leader_term: kani::any(),
        };

        let result = validate_run_admission_boundaries(
            ClusterNodeIncarnation::new(expected_inc),
            AdmissionGeneration::new(expected_gen_nz),
            expected_req,
            ClusterNodeIncarnation::new(decision_inc),
            AdmissionGeneration::new(decision_gen_nz),
            basis,
        );

        let expected_ok = expected_inc == decision_inc
            && expected_gen_raw == decision_gen_raw
            && basis.request_log_index == expected_req
            && basis.scheduler_basis_log_index >= basis.request_log_index
            && basis.decision_log_index > basis.request_log_index
            && basis.decision_log_index >= basis.scheduler_basis_log_index;

        assert!(result.is_ok() == expected_ok);
        kani::cover!(result.is_ok());
        kani::cover!(matches!(
            result,
            Err(RunAdmissionRejection::IncarnationMismatch { .. })
        ));
        kani::cover!(matches!(
            result,
            Err(RunAdmissionRejection::GenerationMismatch { .. })
        ));
        kani::cover!(matches!(
            result,
            Err(RunAdmissionRejection::DecisionNotAfterRequest { .. })
        ));
    }

    #[kani::proof]
    fn switched_move_never_authorizes_former_source_and_preparing_requires_revalidation() {
        let placed_on_local: bool = kani::any();
        let phase_tag: u8 = kani::any();
        let move_phase = match phase_tag % 3 {
            0 => None,
            1 => Some(MovePhase::Preparing),
            _ => Some(MovePhase::Switched),
        };
        let is_source: bool = kani::any();
        let is_destination: bool = kani::any();
        let revalidated: bool = kani::any();

        let authorized = authorize_primary_under_move(
            placed_on_local,
            move_phase,
            is_source,
            is_destination,
            revalidated,
        );

        if !placed_on_local {
            assert!(!authorized);
        }
        if matches!(move_phase, Some(MovePhase::Switched)) && is_source {
            assert!(!authorized);
        }
        if matches!(move_phase, Some(MovePhase::Switched)) && !is_destination {
            assert!(!authorized);
        }
        if matches!(move_phase, Some(MovePhase::Preparing)) && is_source && !revalidated {
            assert!(!authorized);
        }
        kani::cover!(authorized && move_phase.is_none());
        kani::cover!(
            authorized
                && matches!(move_phase, Some(MovePhase::Preparing))
                && is_source
                && revalidated
        );
        kani::cover!(!authorized && matches!(move_phase, Some(MovePhase::Switched)) && is_source);
        kani::cover!(
            authorized
                && matches!(move_phase, Some(MovePhase::Switched))
                && is_destination
                && !is_source
        );
    }
}

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};

    use super::*;
    use crate::{ClusterNodeName, ModelKind, ModelName, NodeRef, ScheduledUnit, Unit};

    fn node(name: &str, inc: u64) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(
            ClusterNodeName::parse(name).assured("valid literal node name"),
            ClusterNodeIncarnation::new(inc),
        )
    }

    fn decision_for(
        run: ClusterNodeIdentity,
        generation: AdmissionGeneration,
        request_log_index: u64,
        scheduler_basis_log_index: u64,
        decision_log_index: u64,
    ) -> RunAdmissionDecision {
        RunAdmissionDecision {
            admission: RunAdmissionId::new(run, generation),
            basis: RunAdmissionBasis {
                request_log_index,
                scheduler_basis_log_index,
                decision_log_index,
                runtime_revision: 10,
                placement_generation: 3,
                leader_term: 1,
            },
            assigned_units: Vec::new(),
            authorized_clock_domains: Vec::new(),
        }
    }

    #[test]
    fn admission_generation_advances_and_reports_exhaustion() {
        let first = AdmissionGeneration::FIRST;
        assert_eq!(first.get(), 1);
        let second = first.next().assured("generation 1 has a successor");
        assert_eq!(second.get(), 2);
        assert_eq!(
            AdmissionGeneration::after(None).assured("first generation exists"),
            first
        );
        assert_eq!(
            AdmissionGeneration::after(Some(first)).assured("second generation exists"),
            second
        );
        let max = AdmissionGeneration::new(NonZeroU64::MAX);
        assert_eq!(max.next(), Err(AdmissionGenerationExhausted));
    }

    #[test]
    fn decision_rejects_wrong_node_incarnation_generation_or_log_order() {
        let run = node("node-2", 42);
        let id = RunAdmissionId::new(run.clone(), AdmissionGeneration::FIRST);
        let good = decision_for(run.clone(), AdmissionGeneration::FIRST, 100, 100, 101);
        assert_eq!(good.authorizes_request(&id, 100), Ok(()));

        let other_node = decision_for(
            node("node-3", 42),
            AdmissionGeneration::FIRST,
            100,
            100,
            101,
        );
        assert_eq!(
            other_node.authorizes_request(&id, 100),
            Err(RunAdmissionRejection::RunMismatch)
        );

        let older_inc = decision_for(
            node("node-2", 41),
            AdmissionGeneration::FIRST,
            100,
            100,
            101,
        );
        assert_eq!(
            older_inc.authorizes_request(&id, 100),
            Err(RunAdmissionRejection::RunMismatch)
        );

        let second_gen = AdmissionGeneration::FIRST
            .next()
            .assured("generation 2 fits");
        let wrong_gen = decision_for(run.clone(), second_gen, 100, 100, 101);
        assert_eq!(
            wrong_gen.authorizes_request(&id, 100),
            Err(RunAdmissionRejection::GenerationMismatch)
        );

        let wrong_req = decision_for(run.clone(), AdmissionGeneration::FIRST, 99, 100, 101);
        assert_eq!(
            wrong_req.authorizes_request(&id, 100),
            Err(RunAdmissionRejection::RequestLogIndexMismatch)
        );

        let stale_basis = decision_for(run.clone(), AdmissionGeneration::FIRST, 100, 99, 101);
        assert_eq!(
            stale_basis.authorizes_request(&id, 100),
            Err(RunAdmissionRejection::BasisPrecedesRequest)
        );

        let non_strict_decision =
            decision_for(run.clone(), AdmissionGeneration::FIRST, 100, 100, 100);
        assert_eq!(
            non_strict_decision.authorizes_request(&id, 100),
            Err(RunAdmissionRejection::DecisionNotAfterRequest)
        );

        let decision_before_basis = decision_for(run, AdmissionGeneration::FIRST, 100, 105, 104);
        assert_eq!(
            decision_before_basis.authorizes_request(&id, 100),
            Err(RunAdmissionRejection::DecisionPrecedesBasis)
        );
    }

    #[test]
    fn unit_authorization_enforces_move_phase_and_generation() {
        let domain = DomainName::parse("orders").assured("valid domain name");
        let unit = NodeUnitRef::new(
            NodeRef::new(
                ModelKind::Relay,
                ModelName::parse("events").assured("valid model name"),
            ),
            Unit::SINGLE,
        );
        let run = node("node-2", 7);
        let scheduled = ScheduledUnit {
            primary_node: Some(run.node_id().clone()),
            assigned_nodes: vec![run.node_id().clone()],
            ownership_transition: None,
            wasm_state_generations: None,
            wasm_state_reset: None,
            wasm_state_recovery: None,
        };
        let move_id = MoveId::from_u128(1);
        let preparing = UnitRecord {
            generation: RecordGeneration::FIRST,
            owner_revision: 5,
            actual: scheduled.clone(),
            moving: Some(crate::RecordedMove {
                unit_move: crate::UnitMove {
                    id: move_id,
                    kind: crate::MoveKind::Planned,
                    source: crate::NodeRun {
                        node: run.node_id().clone(),
                        incarnation: run.incarnation(),
                    },
                    destination: Some(crate::NodeRun {
                        node: ClusterNodeName::parse("node-3").assured("valid node name"),
                        incarnation: ClusterNodeIncarnation::new(1),
                    }),
                    planned_against: Some(RecordGeneration::FIRST),
                    origin: None,
                },
                phase: MovePhase::Preparing,
                begun_at: 8,
            }),
        };

        // Empty decision authorizes zero units.
        let mut decision = decision_for(run.clone(), AdmissionGeneration::FIRST, 10, 10, 11);
        assert!(!decision.authorizes_local_unit(&domain, &unit, &preparing, &run, 10));

        // Explicit revalidation during Preparing authorizes the returning source.
        decision.assigned_units.push(AuthorizedUnitAssignment {
            domain: domain.clone(),
            unit: unit.clone(),
            role: AuthorizedUnitRole::Primary {
                owner_revision: 5,
                unit_generation: RecordGeneration::FIRST,
                move_id: Some(move_id),
                move_phase: Some(MovePhase::Preparing),
            },
        });
        assert!(decision.authorizes_local_unit(&domain, &unit, &preparing, &run, 10));

        // Once the move switched, the former source is never authorized even if a stale record
        // still had the assignment.
        let mut switched = preparing.clone();
        switched
            .moving
            .as_mut()
            .verified("preparing record has move")
            .phase = MovePhase::Switched;
        assert!(!decision.authorizes_local_unit(&domain, &unit, &switched, &run, 10));
        assert!(!decision.authorizes_local_unit(&domain, &unit, &switched, &run, 12));
    }

    #[test]
    fn bolero_run_admission_boundaries_match_reference() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(128)
            .for_each(|bytes: &[u8]| {
                if bytes.len() < 72 {
                    return;
                }
                let read_u64 = |offset: usize| -> u64 {
                    let mut buf = [0_u8; 8];
                    buf.copy_from_slice(&bytes[offset..offset + 8]);
                    u64::from_le_bytes(buf)
                };
                let expected_inc = ClusterNodeIncarnation::new(read_u64(0));
                let decision_inc = ClusterNodeIncarnation::new(read_u64(8));
                let expected_gen = AdmissionGeneration::new(
                    NonZeroU64::new(read_u64(16)).unwrap_or(NonZeroU64::MIN),
                );
                let decision_gen = AdmissionGeneration::new(
                    NonZeroU64::new(read_u64(24)).unwrap_or(NonZeroU64::MIN),
                );
                let expected_req = read_u64(32);
                let basis = RunAdmissionBasis {
                    request_log_index: read_u64(40),
                    scheduler_basis_log_index: read_u64(48),
                    decision_log_index: read_u64(56),
                    runtime_revision: read_u64(64),
                    placement_generation: 0,
                    leader_term: 1,
                };
                let valid = expected_inc == decision_inc
                    && expected_gen == decision_gen
                    && basis.request_log_index == expected_req
                    && basis.scheduler_basis_log_index >= basis.request_log_index
                    && basis.decision_log_index > basis.request_log_index
                    && basis.decision_log_index >= basis.scheduler_basis_log_index;
                assert_eq!(
                    validate_run_admission_boundaries(
                        expected_inc,
                        expected_gen,
                        expected_req,
                        decision_inc,
                        decision_gen,
                        basis,
                    )
                    .is_ok(),
                    valid
                );
            });
    }
}
