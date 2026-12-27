//! A processor unit's part in moving its parametrizer's keys between units while the parametrizer's
//! partition count changes.
//!
//! Layer: data plane.
//!
//! - **Owns.** The slot a key takes in the processor's branch registry, live or released to the unit
//!   that claims it; a holder's release and forget of one key; a claimant unit's catalog reads,
//!   parked input and claims, whether input or its key's holder asked for them; which input waits
//!   until another unit has taken its key's branch over; the tasks that read catalogs, locate,
//!   claim and forget keys; which stored lifecycle an installed claim and a holder's forget each
//!   wait for, and what the claim does then; from which lifecycle on every branch the unit has is
//!   named; which units a claimed key's copies are left in and the forgets a restored unit still
//!   owes; which keys the unit neither gives away nor builds while a WASM state reset replaces
//!   their guest state; and the unit's published holdings.
//! - **Depends on.** The processor's branch tasks and registry, state placements, the runtime's
//!   checkpoint transfer and store, which revision of the unit's lifecycle is stored, the branch
//!   tables the partitions publish, the interconnect claim exchange, the forgets that wait for the
//!   unit's replicas and the unit's partition transition.
//! - **Must not know.** Plexus text, transaction planning, consensus, or when a transition retires.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a key moves between units once per claim, and a unit's holdings change only \
                  when a key it holds outside its partition is released, forgotten, expires or is \
                  claimed, or when a key's first input parks or its parked input is released"
    )
)]

use std::collections::VecDeque;

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_branches::ClaimOrigin;
use nervix_execution::CapacityWaits;
use nervix_interconnect::{
    PartitionClaimOutcome, PartitionClaimSubject, PartitionKeyTakeover, PartitionReleaseTime,
    ReleasedBranch, ReleasedCheckpoint, ReleasedKey, RemoteOperationFailure,
    RemoteOperationSubject,
};
use nervix_models::{
    BranchKeyFingerprint, DomainName, DomainNodeRef, DomainNodeUnitRef, HolderStart, ModelKind,
    ModelName, NodeRef, PartitionEpochNumber, Timestamp, Unit, WasmStateGeneration,
    WasmStateResetScope,
};
use nervix_primitives::sync::{Arc, CancellationToken, DropGuard, watch};
use nervix_recovery::NoReceiver as _;
use tracing::{debug, error, warn};

use super::{
    BranchKey, BranchRegistry, BranchScope, BranchTemplate, ClaimedCopy, DomainClock, ListedBranch,
    OwnershipHandoffFreezeWatch, ProcessorBranchLifetime, ProcessorBranchTask,
    ProcessorNodeCommand, ProcessorRuntimeContext, RetainedStateOpening, Runtime, RuntimeState,
    RuntimeStateKind, RuntimeStatePlacement, StoredTransition, WindowRecoveries,
    branch_listing::{ListConfirmation, ListedLifetime, UnitBranchLists},
    branch_lru_state::BranchLruSnapshotError,
    branch_runtime::branch_lru_placement,
    capacity_attempt::CapacityAttempt,
    claimed_key_forgets::ClaimedKeyForgets,
    claimed_lifecycle::{ClaimedLifecycle, ClaimedLifecycleSave, LifecycleSaveEnd},
    lost_owners::LOST_OWNER_REFUSAL,
    parametrizer_partition::{PartitionClaimStep, copy_home::HeldCopy},
    partition_claims::{
        CatalogResolution, CatalogedKey, ClaimAdmission, ClaimStart, ForgetAwaitedBy, ForgetPage,
        LocatedKey, PartitionClaimError, PartitionClaimant, ReadCatalog, UnitPartitionTransition,
    },
    partition_holdings::{ForgetAdmission, HolderReply, HoldingsTracker},
    partition_key_handover::{EndedHandover, KeyHandovers},
    processor_branch_task::{
        PreparedProcessorBranch, ProcessorBranchInput, ProcessorBranchStopMode,
        ProcessorBranchTaskError, hand_off_processor_branch, stop_processor_branch_task,
    },
    processor_unit_steps::{ChangingBranch, Forgotten, Released, StepDone, StepReach, UnitSteps},
    stored_revision::StoredRevision,
};

mod key_handover;
mod offered_claims;
pub(super) use offered_claims::TakenOffer;
use offered_claims::{OfferedClaims, claim_step};

pub(super) use super::partition_key_offers::OfferedKey;

mod takeover_check;
use takeover_check::{RestedTakeoverChecks, TakeoverCheckContext};

#[cfg(all(test, feature = "shuttle"))]
#[path = "processor_partition_moves_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
#[path = "processor_claim_fetch_tests.rs"]
mod claim_fetch_tests;

/// The branches of one processor unit, each live or released to the unit claiming it.
pub(super) type ProcessorBranches = BranchRegistry<Option<BranchKey>, ProcessorBranchSlot>;

/// What one key's entry in a processor unit's branch registry holds.
pub(super) enum ProcessorBranchSlot {
    /// The key's branch runs here.
    Live(ProcessorBranchTask),
    /// The key's branch stopped and its state was released to the unit the current partition count
    /// places it in. The state stays here, and the key in this unit's lifecycle, until that unit
    /// installed it and asks this one to forget it. The forget is confirmed once a stored lifecycle
    /// no longer names the key.
    Released(ReleasedProcessorBranch),
    /// The key's branch is being changed. A step of the unit that runs on a task of its own stops it
    /// for a release, a forget, an expiry or an eviction, and holds the branch's running slot until
    /// it ends and its supervisor applies what it did. Or a WASM state reset replaces its guest,
    /// from the start of the reset's preparation until the unit commits or aborts the reset. The key
    /// keeps its lifetime and its place here meanwhile, and its input waits.
    Changing {
        /// See [`ProcessorBranchTask::claimed_copy`]. The unit's lifecycles name the key meanwhile.
        claimed_copy: Option<Arc<ClaimedCopy>>,
    },
}

impl ProcessorBranchSlot {
    /// The key's running branch, unless it was released or is being changed.
    pub(super) fn live(&self) -> Option<&ProcessorBranchTask> {
        match self {
            Self::Live(task) => Some(task),
            Self::Released(_) | Self::Changing { .. } => None,
        }
    }

    /// What stands in the place of this slot while a step of the unit changes its branch.
    pub(super) fn changing(&self) -> Self {
        Self::Changing {
            claimed_copy: self.shared_claimed_copy().clone(),
        }
    }

    /// See [`ProcessorBranchTask::claimed_copy`].
    fn shared_claimed_copy(&self) -> &Option<Arc<ClaimedCopy>> {
        match self {
            Self::Live(task) => &task.claimed_copy,
            Self::Released(released) => &released.claimed_copy,
            Self::Changing { claimed_copy } => claimed_copy,
        }
    }

    /// Whether a step of the unit, or a WASM state reset, is changing the key's branch.
    pub(super) fn is_changing(&self) -> bool {
        match self {
            Self::Changing { .. } => true,
            Self::Live(_) | Self::Released(_) => false,
        }
    }

    /// The lifetime of the key's released state, while it is released.
    fn released_incarnation(&self) -> Option<u64> {
        match self {
            Self::Live(_) | Self::Changing { .. } => None,
            Self::Released(released) => Some(released.incarnation),
        }
    }
}

impl ListedBranch for ProcessorBranchSlot {
    fn claimed_copy(&self) -> Option<&ClaimedCopy> {
        self.shared_claimed_copy().as_deref()
    }
}

/// The state a holding unit released for one key, as the claimant received it.
#[derive(Debug, Clone)]
pub(super) struct ReleasedProcessorBranch {
    pub(super) last_activity: Timestamp,
    pub(super) incarnation: u64,
    pub(super) checkpoints: Vec<ReleasedCheckpoint>,
    /// See [`ProcessorBranchTask::claimed_copy`]. The branch resumes with it where it was released.
    pub(super) claimed_copy: Option<Arc<ClaimedCopy>>,
    /// The start of this unit's part in the transition that released the key.
    pub(super) start: HolderStart,
}

impl ReleasedProcessorBranch {
    fn outcome(&self) -> PartitionClaimOutcome {
        PartitionClaimOutcome::Released {
            key: ReleasedKey::Branch(ReleasedBranch {
                incarnation: self.incarnation,
                last_activity: self.last_activity,
                checkpoints: self.checkpoints.clone(),
            }),
            start: self.start,
        }
    }

    /// What a claimant that asks for `key` again is told. A WASM state reset replaces the lifetime
    /// of the guest state a released key left here, and nothing serves the replaced one any more:
    /// the key then moves without it, and its guest begins afresh.
    fn current_outcome(
        &self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        key: &Option<BranchKey>,
    ) -> PartitionClaimOutcome {
        let Some(current) = current_guest_state(context, template, key) else {
            return self.outcome();
        };
        let mut current_lifetime = self.clone();
        current_lifetime
            .checkpoints
            .retain(|checkpoint| checkpoint.placement.state == current);
        current_lifetime.outcome()
    }
}

/// The guest state that this node keeps now for `key` in a WASM processor's unit, in the generation
/// its schedule names. Absent for every other kind of processor, and while this node knows none.
fn current_guest_state(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    key: &Option<BranchKey>,
) -> Option<RuntimeState> {
    if template.owner.node.kind != ModelKind::WasmProcessor {
        return None;
    }
    let placement = context.runtime_handle.owner_state_placement_for_unit(
        &context.domain,
        RuntimeStateKind::WasmProcessor,
        template.owner.node.kind,
        ModelName::from(&template.owner.node.identifier),
        template.owner.unit,
        key.clone(),
    );
    match placement {
        Ok(placement) => Some(placement.state),
        Err(_) => None,
    }
}

/// A holder's step for one key, as a claimant asked for it.
pub(super) struct HolderKeyRequest {
    /// The epoch the claimant claims in; a holder in another epoch is not ready for it.
    pub(super) epoch: PartitionEpochNumber,
    /// The partition unit asking for the key.
    pub(super) claimant: Unit,
    pub(super) key: Option<BranchKey>,
    pub(super) step: HolderStep,
}

/// What a holder is asked to do with a key, and where it answers.
pub(super) enum HolderStep {
    /// Stop the key's branch at `time` and describe the state it leaves here.
    Release {
        time: PartitionReleaseTime,
        reply: HolderReply<PartitionClaimOutcome>,
    },
    /// Drop the key and its state. The holder answers with the wait for a stored lifecycle that no
    /// longer names the key, and whoever asked confirms the forget only once that wait ended.
    Forget(HolderReply<StoredRevision>),
}

impl HolderStep {
    fn kind(&self) -> PartitionClaimStep {
        match self {
            Self::Release { .. } => PartitionClaimStep::Release,
            Self::Forget(_) => PartitionClaimStep::Forget,
        }
    }
}

impl HolderKeyRequest {
    /// Refuses the step, whichever it is.
    fn refuse(self, failure: RemoteOperationFailure) {
        match self.step {
            HolderStep::Release { reply, .. } => reply.answer(Err(failure)),
            HolderStep::Forget(reply) => reply.answer(Err(failure)),
        }
    }
}

/// What a claim task reports back to its claimant unit's supervisor. The report of a claim that the
/// key's holder asked for carries that offer.
pub(super) enum ClaimProgress {
    /// Where the copies of `key` lie, if any unit has one.
    Located {
        key: BranchKey,
        result: error_stack::Result<Option<LocatedKey>, PartitionClaimError>,
        offer: Option<TakenOffer>,
    },
    /// The catalog every peer unit answered, or why a peer did not answer.
    CatalogRead(error_stack::Result<ReadCatalog, PartitionClaimError>),
    /// The claim of `key` installed the newest of its `copies` here, found that its holder has it
    /// no more, or failed.
    Claimed {
        key: BranchKey,
        copies: LocatedKey,
        result: error_stack::Result<ClaimedKey, PartitionClaimError>,
        offer: Option<TakenOffer>,
    },
    /// A stored lifecycle of this unit names `key`, which the unit installed from the newest of its
    /// `copies`.
    Recorded {
        key: BranchKey,
        /// The first revision of the unit's lifecycle that names the key.
        since: u64,
        copies: LocatedKey,
    },
    /// The holder of `page` confirmed that it forgot the page's keys, or why it did not.
    Forgotten {
        page: ForgetPage,
        result: error_stack::Result<(), PartitionClaimError>,
    },
    /// The branch an install asked for, whose build waited for capacity and went on beside the
    /// unit's commands, was built, or why it could not be. The build is boxed: a prepared branch is
    /// far larger than every other report, which the unit's commands carry too.
    Built {
        install: ClaimedBranchInstall,
        built: Box<ClaimedBranchBuild>,
    },
    /// A claimant unit answered whether it took over, is still claiming, or does not hold each
    /// resting misplaced key asked of it.
    CheckedTakeover {
        claimant: Unit,
        checked: Vec<(BranchKeyFingerprint, PartitionKeyTakeover)>,
    },
    /// The wait of a key for the unit that the key's branch belongs to ended.
    HandedOver(EndedHandover),
}

impl ClaimProgress {
    /// The key whose claim this reports on. A catalog that was read, or keys a holder forgot, change
    /// no branch of the unit and name none here.
    pub(super) fn key(&self) -> Option<&BranchKey> {
        match self {
            Self::Located { key, .. }
            | Self::Claimed { key, .. }
            | Self::Recorded { key, .. }
            | Self::HandedOver(EndedHandover { key, .. }) => Some(key),
            Self::Built { install, .. } => Some(&install.key),
            Self::CatalogRead(_) | Self::Forgotten { .. } | Self::CheckedTakeover { .. } => None,
        }
    }

    /// Whether this report brings a claimed key's branch into its unit, after which the key's holder
    /// is told to forget it.
    pub(super) fn installs_claimed_key(&self) -> bool {
        match self {
            Self::Claimed {
                result: Ok(ClaimedKey::Installed { .. }),
                ..
            } => true,
            Self::Built { install, .. } => match install.settlement {
                InstallSettlement::Claimed { .. } => true,
                // The unit's lifecycle named this branch all along, so whoever a move hands the
                // unit to has the branch as well.
                InstallSettlement::Located { .. } => false,
            },
            Self::Claimed { .. }
            | Self::Located { .. }
            | Self::CatalogRead(_)
            | Self::Recorded { .. }
            | Self::Forgotten { .. }
            | Self::CheckedTakeover { .. }
            | Self::HandedOver(_) => false,
        }
    }

    /// Whether what this reports on was given up, because the owner of a unit that has to take part
    /// is lost or this unit was taken from its node. State that was waited for can still lie with
    /// that owner, or goes to a unit that no longer turns to this one.
    pub(super) fn is_given_up(&self) -> bool {
        match self {
            Self::Located {
                result: Err(error), ..
            }
            | Self::Claimed {
                result: Err(error), ..
            }
            | Self::Forgotten {
                result: Err(error), ..
            }
            | Self::CatalogRead(Err(error)) => error.current_context().is_a_lost_owner(),
            Self::HandedOver(EndedHandover { end, .. }) => end.refusal().is_some(),
            Self::Located { .. }
            | Self::Claimed { .. }
            | Self::Forgotten { .. }
            | Self::CatalogRead(_)
            | Self::Recorded { .. }
            | Self::Built { .. }
            | Self::CheckedTakeover { .. } => false,
        }
    }
}

/// What a settled claim found.
pub(super) enum ClaimedKey {
    /// The holder has the key no more.
    Absent,
    /// The key's released state was fetched and is ready to be installed under this unit's
    /// placements while the unit still owns them: its branch resumes here with the lifetime its
    /// holder gave it.
    Installed {
        origin: ClaimOrigin,
        incarnation: u64,
        last_activity: Timestamp,
        /// The copy the claim stored. None when the branch had never published any state.
        claimed_copy: Option<Arc<ClaimedCopy>>,
        checkpoint: Option<Box<super::state_store::copies::ReceivedCopy>>,
    },
}

/// A processor unit's moves while its parametrizer is in a partition transition.
pub(super) struct ProcessorPartitionMoves {
    transition: UnitPartitionTransition,
    entity: NodeRef,
    claimant: PartitionClaimant<ProcessorBranchInput>,
    holdings: HoldingsTracker,
    /// Refuses the forgets that come while a planned move has the unit frozen.
    forgets: ForgetAdmission,
    /// The supervisor's own command channel, which claim tasks report their progress through.
    commands: nervix_primitives::sync::mpsc::Sender<ProcessorNodeCommand>,
    /// The stored lifecycle that installed claims wait for before their input runs, and forgets
    /// before they are confirmed.
    lifecycle: ClaimedLifecycle,
    /// The first revision of the unit's lifecycle from which on it names every branch the unit
    /// restored or claimed. It changes only when a claim installs a branch, while each record of a
    /// branch changes the lifecycle. So whoever asks again whether the replicas have such a branch
    /// asks for the same revision, however busy the unit is.
    named_since: u64,
    /// Whether the unit restored a key it may have claimed before, whose holder it then never told
    /// to forget it. Such a unit reads its catalog whether or not input waits for it, and this
    /// stays set until [`Self::settle_owed_forgets`] has decided about every such key.
    may_owe_forgets: bool,
    /// The claims this unit began because a key's holder offered it.
    offers: OfferedClaims,
    /// In-flight takeover checks sent to claimant units for resting misplaced branches.
    takeovers: RestedTakeoverChecks,
    /// Whether the holder of a key this unit takes over keeps input of the key waiting. Until no
    /// claim is awaited any more, the forgets that follow a claim then travel as ones that input
    /// waits for.
    holder_waits: bool,
    /// What the waits for keys whose branches go on in other units share.
    handovers: Arc<KeyHandovers>,
    /// The scope whose guest state a WASM state reset is replacing in this unit, until the unit
    /// commits or aborts the reset. The builds that go on beside the unit's commands follow it.
    replaced: watch::Sender<Option<WasmStateResetScope>>,
    /// The parent of every install that waits beside the unit's commands, for capacity or for the
    /// end of the unit's ownership freeze, and of every claim step that waits for what can end its
    /// failure or for the end of a backup's copy of this node, so that the unit's stop, its handoff
    /// or its retired transition ends their waits.
    builds: CancellationToken,
    /// Cancels `builds` once these moves end.
    _builds_end: DropGuard,
}

impl ProcessorPartitionMoves {
    /// Begins the moves of one processor unit whose restored branches are `instances`, publishing
    /// the keys it holds outside their partition. `capacity` bounds the input it parks.
    ///
    /// The unit may have ended between storing the lifecycle that names a claimed key and its
    /// holder's forget. A restored key the previous partition count placed in another unit may be
    /// such a key, so the unit reads its catalog at once and settles what it owes with the holders
    /// that still name one.
    ///
    /// A unit that still has a copy of a restored key can offer it, and may forget it only once this
    /// unit's replicas have the key. They hear of no lifecycle that this node only took over from
    /// the unit's former one. So the lifecycle gets a revision of its own here, which the unit
    /// offers them at once.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit in a transition registers its holdings once, after it restored its \
                      branches"
        )
    )]
    pub(super) fn begin(
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        transition: UnitPartitionTransition,
        instances: &mut ProcessorBranches,
        commands: nervix_primitives::sync::mpsc::Sender<ProcessorNodeCommand>,
        capacity: usize,
    ) -> Self {
        let entity = template.owner.node.clone();
        let unit = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), entity.kind, entity.identifier.clone()),
            transition.unit,
        );
        let entries = instances.snapshot_entries();
        let forgets = ForgetAdmission::of(runtime, unit.clone());
        let holdings = HoldingsTracker::begin(
            runtime,
            unit,
            &transition,
            entries.iter().map(|entry| entry.key.clone()),
        );
        // The keys of an inherited parametrizer have no partition of their own to compare: each is
        // located when its first input asks for it, which finds a holder that still names it.
        let may_owe_forgets = entries
            .iter()
            .any(|entry| transition.moves_here(&entry.key));
        let another_may_have_a_copy = may_owe_forgets
            || transition.needs_key_lookup() && entries.iter().any(|entry| entry.key.is_some());
        let named_since = if another_may_have_a_copy {
            Self::next_lifecycle(instances)
        } else {
            instances.version()
        };
        let claimant = PartitionClaimant::for_transition(capacity, &transition);
        let handovers = KeyHandovers::of(domain.clone(), entity.clone(), transition.clone());
        let builds = CancellationToken::new();
        let builds_end = builds.clone().drop_guard();
        let mut moves = Self {
            transition,
            entity,
            claimant,
            holdings,
            forgets,
            commands,
            lifecycle: ClaimedLifecycle::new(),
            named_since,
            may_owe_forgets,
            offers: OfferedClaims::default(),
            takeovers: RestedTakeoverChecks::default(),
            holder_waits: false,
            handovers,
            replaced: watch::channel(None).0,
            builds,
            _builds_end: builds_end,
        };
        if moves.may_owe_forgets && moves.claimant.start_catalog_read() {
            moves.spawn_catalog_read(runtime, domain);
        }
        moves
    }

    /// Whether the unit holds as much parked input as its bounds allow, so it takes no more.
    pub(super) fn is_full(&self) -> bool {
        self.claimant.is_full()
    }

    /// Whether the unit restored keys that another unit may hold too, and has yet to find out which
    /// copy of each is the newest.
    pub(super) fn may_owe_forgets(&self) -> bool {
        self.may_owe_forgets
    }

    /// Whether the unit holds keys outside its partition, which it offers while they are in use.
    pub(super) fn holds_misplaced(&self) -> bool {
        self.holdings.holds_misplaced()
    }

    /// The partition transition the unit executes in.
    pub(super) fn transition(&self) -> &UnitPartitionTransition {
        &self.transition
    }

    /// Which start of the unit's part in the transition these moves are.
    pub(super) fn start(&self) -> HolderStart {
        self.holdings.start()
    }

    /// The partition epoch these moves belong to.
    pub(super) fn epoch(&self) -> PartitionEpochNumber {
        self.transition.epoch
    }

    /// Whether the unit is finding or claiming `key`, so where the key's branch is settles soon.
    pub(super) fn is_moving(&self, key: &BranchKey) -> bool {
        self.claimant.is_moving(key)
    }

    /// Whether the unit is finding or claiming a key with `fingerprint`.
    pub(super) fn is_moving_fingerprint(&self, fingerprint: BranchKeyFingerprint) -> bool {
        self.claimant.is_moving_fingerprint(fingerprint)
    }

    /// Checks whether any resting misplaced branch in `instances` has been taken over by its
    /// claimant unit, once every partition list decides.
    pub(super) fn check_resting_misplaced(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        instances: &ProcessorBranches,
        lists: &super::branch_listing::UnitBranchLists<'_>,
    ) {
        let context = TakeoverCheckContext {
            runtime,
            domain,
            template,
            transition: &self.transition,
            entity: &self.entity,
            commands: &self.commands,
            ended: &self.builds,
        };
        self.takeovers
            .check_resting_misplaced(&context, instances, lists);
    }

    /// Whether the branch this unit has for `key` is its own, whatever other units have for the key.
    pub(super) fn owns(&self, key: &Option<BranchKey>) -> bool {
        self.holdings.owns(&self.transition, key)
    }

    /// Publishes the unit's holdings again once it takes the forgets that a planned move, since
    /// given up, had it refuse: that publication is what their claimants wait for.
    pub(super) fn observe_freeze(&mut self, frozen: bool) {
        if self.forgets.reopened(frozen) {
            self.publish();
        }
    }

    /// Follows a WASM state reset that replaces the guest state of `replaced` in this unit, from the
    /// start of its preparation until the unit commits or aborts it.
    ///
    /// A key the reset covers stays where it is meanwhile: the unit gives it to no claimant, and
    /// takes none in. The builds of such keys give way as the reset begins, and so does every
    /// offered claim, so the reset waits for none of them. As the reset lets go, the unit publishes
    /// its holdings again: that publication is what the claimants wait for that it refused.
    pub(super) fn follow_reset(&mut self, replaced: Option<WasmStateResetScope>) {
        self.replaced.send_replace(replaced);
        if replaced.is_some() {
            self.give_up_offered_claims();
        } else {
            self.publish();
        }
    }

    /// Whether a WASM state reset is replacing the guest state of `key` in this unit.
    fn is_replacing(&self, key: &Option<BranchKey>) -> bool {
        let Some(scope) = *self.replaced.borrow() else {
            return false;
        };
        scope.contains(key.as_ref().map(BranchKey::fingerprint).as_ref())
    }

    /// What is left to do for `claim`, a report on a key whose guest state a WASM state reset is
    /// replacing here, once the unit commits or aborts the reset. A branch that was built is
    /// dropped and built again then: it opened the state the reset replaces, and would keep the
    /// memory it was built in while the reset waits for some. An offered claim ends here.
    pub(super) fn set_aside(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &ProcessorBranches,
        claim: ClaimProgress,
    ) -> Option<ClaimProgress> {
        let claim = self.end_unusable_offer(context, template, instances, claim)?;
        match claim {
            ClaimProgress::Built { install, .. } => Some(install.asked_again()),
            ClaimProgress::Located { .. }
            | ClaimProgress::CatalogRead(_)
            | ClaimProgress::Claimed { .. }
            | ClaimProgress::Recorded { .. }
            | ClaimProgress::Forgotten { .. }
            | ClaimProgress::CheckedTakeover { .. }
            | ClaimProgress::HandedOver(_) => Some(claim),
        }
    }

    /// Takes the input that waits here for the claims of the keys in `scope`, for a unit that
    /// refuses it. The claims go on, and settle like those that no input waits for.
    pub(super) fn take_parked_in(
        &mut self,
        scope: WasmStateResetScope,
        instances: &ProcessorBranches,
    ) -> Vec<ProcessorBranchInput> {
        let holdings = &self.holdings;
        self.claimant.take_parked(
            |key| scope.contains(Some(&key.fingerprint())),
            |key| is_installed(holdings, instances, key),
        )
    }

    /// Notes that this unit's lifecycle of `revision` is stored, whatever stored it, which settles
    /// every installed claim it names and confirms every forget of a key it no longer names. A key
    /// leaves the published holdings here too, before its forget is confirmed.
    pub(super) fn observe_stored_lifecycle(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        revision: u64,
        instances: &ProcessorBranches,
    ) {
        if self.lifecycle.take_unawaited_covered_by(revision) {
            self.settle_unawaited(runtime, domain, instances);
        }
        if !self.lifecycle.is_awaited() {
            return;
        }
        let mut left = self.holdings.observe_stored(revision);
        if self.lifecycle.is_covered_by(revision) {
            left |= self
                .holdings
                .retain(|key| instances.contains_key(&Some(key.clone())));
        }
        if left {
            self.publish();
        }
        self.lifecycle.observe_stored(revision);
    }

    /// Gives the lifecycle `instances` form now a revision of its own, which no lifecycle stored
    /// before has, and returns it. The unit may have restored its branches from a lifecycle that this
    /// node only held in memory, so the revision it restored says nothing about its store.
    fn next_lifecycle(instances: &mut ProcessorBranches) -> u64 {
        let revision = instances.next_incarnation();
        instances.set_version(revision);
        revision
    }

    /// The wait for a stored lifecycle of the branches `instances` hold now, which no longer names
    /// one that a claimant took over.
    fn await_forgotten(&mut self, instances: &mut ProcessorBranches) -> StoredRevision {
        self.lifecycle.await_forget(Self::next_lifecycle(instances))
    }

    /// Starts storing the lifecycle `instances` form as `save`, when a claim was installed or a key
    /// forgotten since the last save started and none runs. One save covers all of them that came
    /// before it starts, and the keys forgotten by then leave the published holdings once it ends.
    pub(super) fn store_owed_lifecycle(
        &mut self,
        save: &mut ClaimedLifecycleSave,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &ProcessorBranches,
    ) {
        if save.runs() {
            return;
        }
        let Some(reach) = self.lifecycle.take_due_save() else {
            return;
        };
        let runtime = &context.runtime_handle;
        match branch_lru_placement(runtime, &context.domain, template) {
            Ok(placement) => {
                let revision = instances.version();
                let branches = instances.snapshot_entries();
                let transition = StoredTransition::naming(self.transition.epoch, instances);
                let transition = Some(transition);
                save.start(runtime, placement, revision, branches, transition, reach);
                self.holdings
                    .leave_once_stored(revision, |key| instances.contains_key(&Some(key.clone())));
            }
            Err(error) => {
                let error = error.change_context(BranchLruSnapshotError::Unplaced);
                self.report_failed_save(&context.domain, &error);
            }
        }
    }

    /// Takes the end of the save [`Self::store_owed_lifecycle`] started, or nothing when the
    /// runtime ended it as it shut down. Returns whether the unit's own snapshot is due now, because
    /// a claim waits for a lifecycle that is too large for a save beside the unit's loop. Where only
    /// forgets wait for one, they wait until the snapshot falls due: it tells the unit's replicas
    /// that the forgotten keys are gone, which is no sooner than they are to hear of it.
    ///
    /// A failed save is reported and not repeated: its claims and forgets wait for the unit's next
    /// snapshot, or for whatever else stores the lifecycle before it.
    pub(super) fn lifecycle_saved(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        saved: Option<LifecycleSaveEnd>,
        instances: &ProcessorBranches,
    ) -> bool {
        match saved {
            Some(LifecycleSaveEnd::Stored { revision }) => {
                self.observe_stored_lifecycle(runtime, domain, revision, instances);
            }
            Some(LifecycleSaveEnd::Failed(error)) => self.report_failed_save(domain, &error),
            Some(LifecycleSaveEnd::Oversized(error)) => {
                debug!(
                    domain = domain.as_str(),
                    processor = self.entity.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "the branch lifecycle that keys moved into or out of is too large for a save \
                     of its own; the unit's snapshot stores it"
                );
                return self.lifecycle.awaits_claim();
            }
            // The unit ends, and its own end decides what its claims and forgets do.
            Some(LifecycleSaveEnd::Withdrawn) | None => {}
        }
        false
    }

    fn report_failed_save(&self, domain: &DomainName, error: &Report<BranchLruSnapshotError>) {
        warn!(
            domain = domain.as_str(),
            processor = self.entity.identifier.as_str(),
            error = %format_args!("{error:#}"),
            "failed to store the branch lifecycle that keys moved into or out of; the input of \
             claimed keys and the confirmation of forgotten ones wait for the unit's next snapshot"
        );
    }

    pub(super) fn publish(&self) {
        self.holdings
            .publish(self.claimant.claiming(), self.claimant.waiting());
    }

    /// Asks for the branch of `key`, which this unit does not hold, without an input of the key: a
    /// statement changes the branch where the current count places it, and the key's next input may
    /// be long in coming. The key then moves until it is installed here or known to be held
    /// nowhere.
    pub(super) fn demand(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        key: &BranchKey,
    ) {
        if let Some(start) = self.claimant.demand(key.clone()) {
            self.pursue(runtime, domain, template, key.clone(), start);
            self.publish();
        }
    }

    /// Starts the work that settles where `key` lies.
    fn pursue(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        key: BranchKey,
        start: ClaimStart,
    ) {
        match start {
            ClaimStart::Nothing => {}
            ClaimStart::Locate => self.spawn_locate(runtime, domain, key, None),
            ClaimStart::CatalogRead => self.spawn_catalog_read(runtime, domain),
            ClaimStart::Claim { holder } => {
                let claim = KeyClaim::from_only_holder(key, holder, None);
                self.spawn_claim(runtime, domain, template, claim);
            }
        }
    }

    /// Takes `input` for a key this unit does not hold, unless the key may lie in another unit:
    /// then the input waits for the key's claim, which this starts when it is the first to wait.
    /// Returns the input to dispatch now, if any.
    pub(super) fn admit(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        instances: &ProcessorBranches,
        input: ProcessorBranchInput,
    ) -> Option<ProcessorBranchInput> {
        let key = input.batch.key.clone();
        let (parked, claimed_from) = match &key {
            Some(concrete) => (
                self.claimant.is_parked(concrete),
                self.claimant.claim_holder(concrete),
            ),
            None => (false, None),
        };
        // A key whose claim installed its branch is held here already, but its input runs only once
        // a stored lifecycle names it: until then a further input waits behind the parked ones. The
        // claim of an offered key is in flight before any input of it waits.
        let waits = parked || claimed_from.is_some();
        if !waits
            && instances.contains_key(&key)
            && (!self.transition.needs_key_lookup() || !self.holdings.needs_confirmation(&key))
        {
            if self.transition.needs_key_lookup() {
                self.holdings.confirmed_here(&key);
                if let Some(slot) = instances.get(&key)
                    && let Some(task) = slot.live()
                {
                    task.wake_claim_rest();
                }
                self.publish();
            }
            return Some(input);
        }
        let Some(concrete) = key.clone() else {
            return Some(input);
        };
        if waits && self.has_installed(instances, &concrete) {
            // The key's claim is counted already, and starts nothing further but the wait of its
            // first input for the stored lifecycle.
            self.claimant.park_installed(concrete.clone(), input);
            if !parked && let Some(holder) = claimed_from {
                let copies = LocatedKey::only_in(holder);
                self.spawn_recorded(concrete, instances.version(), copies);
                self.publish();
            }
            return None;
        }
        if !waits && !self.transition.may_lie_elsewhere(&key) {
            return Some(input);
        }
        let claimed = concrete.clone();
        match self.claimant.admit(concrete, input) {
            ClaimAdmission::Begin(input) => return Some(input),
            ClaimAdmission::Parked { start } => {
                self.pursue(runtime, domain, template, claimed, start);
            }
        }
        // A key's first parked input changes the keys the unit claims and the keys that wait for
        // it; a further input of a key that already waits changes neither, so it publishes nothing.
        if !parked {
            self.publish();
        }
        None
    }

    fn spawn_locate(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        key: BranchKey,
        offer: Option<TakenOffer>,
    ) {
        let runtime = runtime.clone();
        let domain = domain.clone();
        let entity = self.entity.clone();
        let transition = self.transition.clone();
        let commands = self.commands.clone();
        let ended = self.builds.clone();
        nervix_primitives::task::spawn(async move {
            let Some(result) = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the claimant waits for one key's location once per epoch",
                claim_step(&runtime, &domain, &entity, &ended, offer.is_some(), || {
                    nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "the claimant locates this key once per epoch, again only once what ended \
                         a failed attempt arrived",
                        runtime.locate_partition_key(&domain, &entity, &transition, &key)
                    )
                })
            )
            .await
            else {
                return;
            };
            commands
                .send(ProcessorNodeCommand::PartitionClaim(
                    ClaimProgress::Located { key, result, offer },
                ))
                .await
                .means_shutdown("processor unit awaiting a demanded key location");
        });
    }

    fn spawn_catalog_read(&self, runtime: &Runtime, domain: &DomainName) {
        let runtime = runtime.clone();
        let domain = domain.clone();
        let entity = self.entity.clone();
        let transition = self.transition.clone();
        let commands = self.commands.clone();
        let ended = self.builds.clone();
        nervix_primitives::task::spawn(async move {
            let Some(result) = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a unit waits for its partition catalog once per transition",
                runtime.until_partition_step(&domain, &entity, &ended, || {
                    nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "a unit reads its partition catalog once per transition, again only once \
                         what ended a failed read arrived",
                        runtime.read_partition_catalog(&domain, &entity, &transition)
                    )
                })
            )
            .await
            else {
                return;
            };
            commands
                .send(ProcessorNodeCommand::PartitionClaim(
                    ClaimProgress::CatalogRead(result),
                ))
                .await
                .means_shutdown("processor unit awaiting its partition catalog");
        });
    }

    /// Starts `claim`, of a key whose newest copy another unit has, on a task of its own. The holder
    /// lets a branch finish its work for input of the key that waits here, and releases it only at
    /// rest while none does.
    fn spawn_claim(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        claim: KeyClaim,
    ) {
        let KeyClaim {
            key,
            copies,
            own,
            offer,
        } = claim;
        let time = if self.claimant.is_parked(&key) {
            PartitionReleaseTime::WorkFinished
        } else {
            PartitionReleaseTime::AtRest
        };
        let runtime = runtime.clone();
        let subject = PartitionClaimSubject {
            domain: domain.clone(),
            entity: self.entity.clone(),
            epoch: self.transition.epoch,
            holder: copies.holder,
            claimant: self.transition.unit,
        };
        let transition = self.transition.clone();
        let state = processor_state_kind(template.owner.node.kind);
        let commands = self.commands.clone();
        let ended = self.builds.clone();
        nervix_primitives::task::spawn(async move {
            let Some(result) = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a claim waits for one key's state once per key and epoch",
                claim_step(
                    &runtime,
                    &subject.domain,
                    &subject.entity,
                    &ended,
                    offer.is_some(),
                    || {
                        nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a claim moves one key's state between units once per key and epoch",
                            runtime.claim_processor_key(ProcessorKeyClaim {
                                subject: &subject,
                                transition: &transition,
                                state,
                                key: &key,
                                time,
                                own,
                                ended: &ended,
                            })
                        )
                    }
                )
            )
            .await
            else {
                return;
            };
            commands
                .send(ProcessorNodeCommand::PartitionClaim(
                    ClaimProgress::Claimed {
                        key,
                        copies,
                        result,
                        offer,
                    },
                ))
                .await
                .means_shutdown("processor unit awaiting a partition claim");
        });
    }

    /// Reports the installed claim of `key`, which came from the newest of its `copies`, once a
    /// lifecycle that names it is stored. The unit's does from revision `since` on. The end of these
    /// moves ends the wait without a report.
    fn spawn_recorded(&mut self, key: BranchKey, since: u64, copies: LocatedKey) {
        let stored = self.lifecycle.await_claim(since);
        let commands = self.commands.clone();
        nervix_primitives::task::spawn(async move {
            if stored.reached().await {
                commands
                    .send(ProcessorNodeCommand::PartitionClaim(
                        ClaimProgress::Recorded { key, since, copies },
                    ))
                    .await
                    .means_shutdown("processor unit awaiting a stored lifecycle");
            }
        });
    }

    /// The forgets this unit asks for, or nothing once this node publishes no identity of the
    /// unit's state: the node that runs the unit next finds the copies that are left then.
    fn forgets_of_claimed_keys(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
    ) -> Option<ClaimedKeyForgets> {
        let lifecycle = self.lifecycle_placement(runtime, domain)?;
        Some(ClaimedKeyForgets {
            runtime: runtime.clone(),
            domain: domain.clone(),
            entity: self.entity.clone(),
            epoch: self.transition.epoch,
            claimant: self.transition.unit,
            lifecycle,
            commands: self.commands.clone(),
            ended: self.builds.clone(),
        })
    }

    /// Places the unit's branch lifecycle, which names the keys it claimed, while this node
    /// publishes an identity of the unit's state.
    fn lifecycle_placement(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
    ) -> Option<RuntimeStatePlacement> {
        let lifecycle = runtime.run_state_placement_for_unit(
            domain,
            RuntimeStateKind::BranchLru,
            self.entity.kind,
            self.entity.identifier.clone(),
            self.transition.unit,
            None,
        );
        match lifecycle {
            Ok(lifecycle) => Some(lifecycle),
            Err(error) => {
                debug!(
                    domain = domain.as_str(),
                    processor = self.entity.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "this node publishes no identity of the unit's state any more, so it has no \
                     claimed key forgotten"
                );
                None
            }
        }
    }

    /// Has the holders in `owed` forget the keys this unit claimed before it restarted, after the
    /// wait `stored` for a stored lifecycle that names them, which the unit's does from revision
    /// `since` on.
    fn spawn_owed_forgets(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        owed: ReadCatalog,
        since: u64,
        stored: StoredRevision,
    ) {
        let Some(forgets) = self.forgets_of_claimed_keys(runtime, domain) else {
            return;
        };
        nervix_primitives::task::spawn(async move {
            if stored.reached().await {
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a restored claimant tells each holder that still names some of its keys to \
                     forget them, once",
                    forgets.forget_owed(owed, since)
                )
                .await;
            }
        });
    }

    /// Has the units of `outdated` forget their copies of `key`, whose newest copy this unit has
    /// itself. The unit may have restored that copy from a lifecycle it never stored, so a stored
    /// one has to name the key first.
    fn spawn_outdated_forgets(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        instances: &mut ProcessorBranches,
        key: BranchKey,
        outdated: Vec<Unit>,
    ) {
        if outdated.is_empty() {
            return;
        }
        let Some(forgets) = self.forgets_of_claimed_keys(runtime, domain) else {
            return;
        };
        let own = self.transition.unit;
        let holders = LocatedKey {
            holder: own,
            outdated,
        }
        .into_forget_order(own);
        let since = Self::next_lifecycle(instances);
        let stored = self.lifecycle.await_claim(since);
        nervix_primitives::task::spawn(async move {
            if stored.reached().await {
                forgets
                    .forget(key, since, holders, ForgetAwaitedBy::Transition)
                    .await;
            }
        });
    }

    /// Has every unit with one of the `copies` of `key` forget it. A stored lifecycle of this unit
    /// names the key, which the unit's does from revision `since` on.
    fn spawn_forgets(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        key: BranchKey,
        since: u64,
        copies: LocatedKey,
        awaited_by: ForgetAwaitedBy,
    ) {
        let Some(forgets) = self.forgets_of_claimed_keys(runtime, domain) else {
            return;
        };
        let holders = copies.into_forget_order(self.transition.unit);
        nervix_primitives::task::spawn(async move {
            forgets
                .runtime
                .inner
                .fault_injection
                .pause_processor_partition_forget_if_armed(&forgets.domain, &forgets.entity)
                .await;
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a holder forgets one claimed key once its claimant and the claimant's replicas \
                 have it",
                forgets.forget(key, since, holders, awaited_by)
            )
            .await;
        });
    }

    /// Applies one claim task's progress. Returns the parked inputs the progress released, in the
    /// order they must be dispatched, and the branch it asks the task to build and install when its
    /// state arrived or its origin was confirmed here.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "each claim task reports once per catalog read, claim or forget, and an \
                      installed claim starts its key's branch once"
        )
    )]
    pub(super) fn progress(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &mut ProcessorBranches,
        confirmation: &ListConfirmation,
        progress: ClaimProgress,
    ) -> ClaimProgressOutcome {
        let runtime = &context.runtime_handle;
        let domain = &context.domain;
        let mut released = Vec::new();
        let install = None;
        let usable = self.end_unusable_offer(context, template, instances, progress);
        let Some(progress) = usable else {
            return ClaimProgressOutcome { released, install };
        };
        match progress {
            ClaimProgress::Located {
                key,
                result: Ok(copies),
                offer,
            } => return self.key_located(context, template, instances, key, copies, offer),
            ClaimProgress::Located {
                key,
                result: Err(error),
                ..
            }
            | ClaimProgress::Claimed {
                key,
                result: Err(error),
                ..
            } if error.current_context().is_a_lost_owner() => {
                let inputs = self.claimant.claim_abandoned(&key);
                self.refuse_waiting(domain, inputs, LOST_OWNER_REFUSAL);
            }
            ClaimProgress::Located {
                key,
                result: Err(error),
                ..
            } => {
                // Nothing announces the end of the failure: the key's input stays parked.
                error!(
                    domain = domain.as_str(),
                    processor = template.owner.node.identifier.as_str(),
                    branch = %BranchScope::from(&Some(key)),
                    error = %format_args!("{error:#}"),
                    "demanded partition key lookup failed for good; the key's input stays parked"
                );
            }
            ClaimProgress::CatalogRead(Ok(catalog)) => {
                for resolution in self.claimant.catalog_read(catalog.holders()) {
                    match resolution {
                        CatalogResolution::Begin { inputs, .. } => released.extend(inputs),
                        CatalogResolution::Claim { key, holder } => {
                            let claim = KeyClaim::from_only_holder(key, holder, None);
                            self.spawn_claim(runtime, domain, template, claim);
                        }
                    }
                }
                self.publish();
                self.settle_owed_forgets(runtime, domain, instances, confirmation);
            }
            ClaimProgress::CatalogRead(Err(error)) if error.current_context().is_a_lost_owner() => {
                let inputs = self.claimant.catalog_abandoned();
                self.refuse_waiting(domain, inputs, LOST_OWNER_REFUSAL);
            }
            ClaimProgress::CatalogRead(Err(error)) => {
                error!(
                    domain = domain.as_str(),
                    processor = template.owner.node.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "partition catalog read failed for good; the input it parked stays parked"
                );
                self.claimant.catalog_failed();
            }
            ClaimProgress::Claimed {
                key,
                copies,
                result: Ok(ClaimedKey::Absent),
                offer,
            } => {
                // The newest copy can have gone with its server before that server's replicas had
                // it. The key then goes on from the next newest one. Input of a later lifetime of
                // the key ends a copy whose own lifetime ended.
                self.claimant.claim_lost(&key);
                let older = copies.without_newest();
                return self.key_located(context, template, instances, key, older, offer);
            }
            ClaimProgress::Claimed {
                key,
                copies,
                result:
                    Ok(ClaimedKey::Installed {
                        origin,
                        incarnation,
                        last_activity,
                        claimed_copy,
                        checkpoint,
                    }),
                offer,
            } => {
                // The key's input stays parked until the task has installed the fetched
                // checkpoint and built its branch.
                let opens = current_guest_state(context, template, &Some(key.clone()));
                return ClaimProgressOutcome {
                    released,
                    install: Some(ClaimedBranchInstall {
                        key,
                        incarnation,
                        last_activity,
                        claimed_copy,
                        opens,
                        settlement: InstallSettlement::Claimed { origin, copies },
                        checkpoint,
                        offer,
                    }),
                };
            }
            ClaimProgress::Claimed {
                key,
                result: Err(error),
                ..
            } => {
                error!(
                    domain = domain.as_str(),
                    processor = template.owner.node.identifier.as_str(),
                    branch = %BranchScope::from(&Some(key)),
                    error = %format_args!("{error:#}"),
                    "partition claim failed for good; the key's input stays parked"
                );
            }
            ClaimProgress::Built { mut install, built } => {
                let current = current_guest_state(context, template, &Some(install.key.clone()));
                if install.opens != current {
                    // A WASM state reset replaced the key's guest state since the build began, so
                    // the branch is built again, from what this node keeps now.
                    install.opens = current;
                    return ClaimProgressOutcome {
                        released,
                        install: Some(install),
                    };
                }
                released = self.finish_install(context, template, instances, install, *built);
            }
            ClaimProgress::Recorded { key, since, copies } => {
                released.extend(self.settle_claim(runtime, domain, key, since, copies));
            }
            ClaimProgress::HandedOver(EndedHandover { key, end }) => match end.refusal() {
                None => {
                    let copies = Some(LocatedKey::only_in(self.transition.unit));
                    return self.settle_located(context, template, instances, key, copies, None);
                }
                Some(reason) => {
                    let inputs = self.claimant.claim_abandoned(&key);
                    self.refuse_waiting(domain, inputs, reason);
                }
            },
            ClaimProgress::Forgotten { result: Ok(()), .. } => {}
            // The holder's node stopped with the copies, as it does when it fails before a forget.
            ClaimProgress::Forgotten {
                result: Err(error), ..
            } if error.current_context().is_a_lost_owner() => {}
            ClaimProgress::Forgotten {
                page,
                result: Err(error),
            } => {
                error!(
                    domain = domain.as_str(),
                    processor = template.owner.node.identifier.as_str(),
                    page = %page,
                    error = %format_args!("{error:#}"),
                    "partition forget failed for good; the holder keeps its copies of the keys"
                );
            }
            ClaimProgress::CheckedTakeover { claimant, checked } => {
                if let Some(parametrizer) = template.parametrizer.as_ref()
                    && confirmation.every_list_decides()
                {
                    let lists = super::branch_listing::UnitBranchLists::new(
                        runtime,
                        domain,
                        parametrizer,
                        template.partition_transition.as_ref(),
                        confirmation,
                    );
                    let check_context = TakeoverCheckContext {
                        runtime,
                        domain,
                        template,
                        transition: &self.transition,
                        entity: &self.entity,
                        commands: &self.commands,
                        ended: &self.builds,
                    };
                    self.takeovers.apply_checked(
                        &check_context,
                        instances,
                        &lists,
                        claimant,
                        checked,
                    );
                }
            }
        }
        ClaimProgressOutcome { released, install }
    }

    /// Refuses `inputs`, which waited here for another unit, for `reason`. A source that still waits
    /// for the acknowledgement of a record sends it again. What this unit has of their keys stays
    /// as it is.
    fn refuse_waiting(
        &self,
        domain: &DomainName,
        inputs: VecDeque<ProcessorBranchInput>,
        reason: &str,
    ) {
        debug!(
            domain = domain.as_str(),
            processor = self.entity.identifier.as_str(),
            inputs = inputs.len(),
            reason,
            "a processor unit refuses the input that waited in it for another unit"
        );
        for input in inputs {
            input.return_to_source(reason);
        }
        self.publish();
    }

    /// Takes up where the units with the `copies` of `key` are. Input of a key whose branch lies
    /// here but goes on in another unit waits until that unit has taken the branch over.
    fn key_located(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &mut ProcessorBranches,
        key: BranchKey,
        copies: Option<LocatedKey>,
        offer: Option<TakenOffer>,
    ) -> ClaimProgressOutcome {
        if copies
            .as_ref()
            .is_some_and(|copies| copies.holder == self.transition.unit)
            && let Some(copy) = self.copy_for_another(context, instances, &key)
        {
            self.hand_over(context, key, copy, offer);
            return ClaimProgressOutcome {
                released: Vec::new(),
                install: None,
            };
        }
        self.settle_located(context, template, instances, key, copies, offer)
    }

    /// Settles where the units with the `copies` of `key` are, as [`Self::locate`] does, unless
    /// this unit released the newest copy itself: that branch resumes first, from the install this
    /// returns, and [`Self::finish_install`] settles the location then.
    fn settle_located(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &mut ProcessorBranches,
        key: BranchKey,
        copies: Option<LocatedKey>,
        offer: Option<TakenOffer>,
    ) -> ClaimProgressOutcome {
        if let Some(copies) = &copies
            && copies.holder == self.transition.unit
            && let Some(slot) = instances.get(&Some(key.clone()))
            && let ProcessorBranchSlot::Released(retained) = slot.as_ref()
        {
            let opens = current_guest_state(context, template, &Some(key.clone()));
            return ClaimProgressOutcome {
                released: Vec::new(),
                install: Some(ClaimedBranchInstall {
                    key,
                    incarnation: retained.incarnation,
                    last_activity: retained.last_activity,
                    claimed_copy: retained.claimed_copy.clone(),
                    opens,
                    settlement: InstallSettlement::Located {
                        copies: copies.clone(),
                    },
                    checkpoint: None,
                    offer,
                }),
            };
        }
        ClaimProgressOutcome {
            released: self.locate(context, template, instances, key, copies, offer),
            install: None,
        }
    }

    /// Settles the claim of `key`, whose branch runs here, now that a stored lifecycle names it,
    /// which the unit's does from revision `since` on. The units with its `copies` are asked to
    /// forget it once this unit's replicas have it too. Returns the input the key parked, which
    /// does not wait for that and runs now.
    fn settle_claim(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        key: BranchKey,
        since: u64,
        copies: LocatedKey,
    ) -> VecDeque<ProcessorBranchInput> {
        let inputs = self.claimant.installed_claim_settled(&key);
        self.holdings.claimed_one();
        self.publish();
        let awaited_by = ForgetAwaitedBy::after_claim(self.holder_waits);
        self.spawn_forgets(runtime, domain, key, since, copies, awaited_by);
        if self.claimant.waiting() == 0 {
            self.holder_waits = false;
        }
        inputs
    }

    /// Tells every holder the read catalog still names for a key this unit restored to forget the
    /// key, once a lifecycle this unit stored names it. The unit calls this when its catalog was
    /// read, and again whenever it compared its branches with its partitions' lists.
    ///
    /// The unit had claimed every such key: its restore leaves out each key that the change moves
    /// here and that only a lifecycle from before the change names. The lists say whether the key's
    /// lifetime still goes on. This unit stops a branch whose lifetime ended, and the holder stops
    /// its own, so nobody has to ask it.
    ///
    /// A key stays undecided while this node does not know a list that may name it, or the list's
    /// owner has yet to confirm it, since a list this node held from before can still name a
    /// lifetime that ended. It also stays undecided while a step changes the key's branch, because
    /// the step may end it.
    pub(super) fn settle_owed_forgets(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        instances: &mut ProcessorBranches,
        confirmation: &ListConfirmation,
    ) {
        if !self.may_owe_forgets || !self.claimant.has_read_catalog() {
            return;
        }
        let lists = UnitBranchLists::new(
            runtime,
            domain,
            &self.transition.parametrizer,
            Some(&self.transition),
            confirmation,
        );
        let mut owed = ReadCatalog::default();
        let mut undecided = false;
        for (branch, slot) in instances.branches() {
            let Some(key) = branch else {
                continue;
            };
            let Some(holder) = self.claimant.unclaimed_holder(key) else {
                continue;
            };
            match slot.as_ref() {
                ProcessorBranchSlot::Live(_) => {}
                ProcessorBranchSlot::Changing { .. } => {
                    undecided = true;
                    continue;
                }
                // The key moves on to another unit, which settles with this one.
                ProcessorBranchSlot::Released(_) => continue,
            }
            let incarnation = instances
                .incarnation_of(branch)
                .verified("the registry holds the key it just listed");
            match lists.find(branch, incarnation) {
                ListedLifetime::Named => {
                    self.claimant.drop_holder(key);
                    owed.insert(
                        key.fingerprint(),
                        CatalogedKey {
                            key: key.clone(),
                            holder,
                        },
                    );
                }
                ListedLifetime::Unnamed => {}
                ListedLifetime::Unknown => undecided = true,
            }
        }
        self.may_owe_forgets = undecided;
        if owed.is_empty() {
            return;
        }
        let since = Self::next_lifecycle(instances);
        let stored = self.lifecycle.await_claim(since);
        self.spawn_owed_forgets(runtime, domain, owed, since, stored);
    }

    /// Whether the claim of `key` installed its branch here, so only a stored lifecycle that names
    /// it is missing. A key that is still located or claimed is held elsewhere, or is held here
    /// from before its location was confirmed.
    fn has_installed(&self, instances: &ProcessorBranches, key: &BranchKey) -> bool {
        is_installed(&self.holdings, instances, key)
    }

    /// Whether a claim installed its key's branch and still waits for a stored lifecycle.
    pub(super) fn awaits_stored_lifecycle(&self, instances: &ProcessorBranches) -> bool {
        self.claimant
            .claims_any(|key| self.has_installed(instances, key))
    }

    /// Whether `branch`, which the unit's registry holds, was installed by a claim that still waits
    /// for a stored lifecycle. None of the key's input ran in it yet.
    pub(super) fn holds_input_of(&self, branch: &Option<BranchKey>) -> bool {
        let Some(key) = branch else {
            return false;
        };
        self.claimant.claim_holder(key).is_some() && !self.holdings.needs_confirmation(branch)
    }

    /// Whether this node's table of the unit's partition names the lifetime in which the branch of
    /// `key` runs here.
    fn table_names(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        instances: &ProcessorBranches,
        key: &BranchKey,
    ) -> bool {
        match runtime.transition_branch_incarnation(domain, &self.transition, key) {
            Ok(Some(named)) => instances.incarnation_of(&Some(key.clone())) == Some(named),
            Ok(None) | Err(_) => false,
        }
    }

    /// Settles the claims that installed their keys' branches, for a unit that ends once its stored
    /// lifecycle names them, and returns the input they parked, in the order each key's input must
    /// be delivered.
    ///
    /// The unit asks its partition's owner nothing as it ends, so it settles only the claims whose
    /// branches this node's table names. The others end as the claims still in flight do: their
    /// input stays parked, and their holders keep their keys. A holder also keeps a key that no
    /// input waited for, and a settled one that the unit's replicas have not confirmed yet, since
    /// the unit waits for none of them as it ends. Whoever runs the unit next finds that copy, and
    /// any older one in a third unit.
    pub(super) fn settle_installed(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        instances: &ProcessorBranches,
    ) -> Vec<ProcessorBranchInput> {
        self.settle_unawaited(runtime, domain, instances);
        let mut released = Vec::new();
        let since = instances.version();
        while let Some(CatalogedKey { key, holder }) = self.claimant.end_claim() {
            if self.has_installed(instances, &key)
                && self.table_names(runtime, domain, instances, &key)
            {
                let copies = LocatedKey::only_in(holder);
                released.extend(self.settle_claim(runtime, domain, key, since, copies));
            }
        }
        released
    }

    /// Resolve where `key` lies now that the units with its `copies` are known: it goes on or begins
    /// here, or this unit claims the newest copy from the unit that has it. The older copies stay
    /// until this unit and its replicas have the newest one. Returns the input the resolution
    /// releases.
    fn locate(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &mut ProcessorBranches,
        key: BranchKey,
        copies: Option<LocatedKey>,
        offer: Option<TakenOffer>,
    ) -> Vec<ProcessorBranchInput> {
        let runtime = &context.runtime_handle;
        let domain = &context.domain;
        let here = self.transition.unit;
        let own = OwnCopy::of(&key, instances);
        // This unit's copy can have ended since the lookup found it. The next newest one counts then.
        let copies = match (copies, own) {
            (Some(copies), OwnCopy::Absent) if copies.holder == here => copies.without_newest(),
            (copies, OwnCopy::Absent | OwnCopy::Outdated) => copies,
        };
        let (holder, outdated) = match copies {
            Some(LocatedKey { holder, outdated }) if holder == here => (None, outdated),
            Some(LocatedKey { holder, outdated }) => (Some(holder), outdated),
            None => (None, Vec::new()),
        };
        let mut released = Vec::new();
        match self.claimant.located(key, holder) {
            CatalogResolution::Begin { key, inputs } => {
                if self.confirms_located(&key, &inputs) {
                    self.holdings.confirmed_here(&Some(key.clone()));
                }
                released.extend(inputs);
                self.spawn_outdated_forgets(runtime, domain, instances, key, outdated);
                TakenOffer::keep(offer);
            }
            CatalogResolution::Claim { key, holder } => {
                let copies = LocatedKey { holder, outdated };
                let claim = KeyClaim {
                    key,
                    copies,
                    own,
                    offer,
                };
                self.spawn_claim(runtime, domain, template, claim);
            }
        }
        self.publish();
        released
    }

    /// Install the branch `install` asked for, from what its build produced, and take up what the
    /// install was for. The location of a key whose retained branch resumed here settles at once.
    /// The claim that brought a key's state waits until a stored lifecycle names the key, and its
    /// input stays parked until then: a crash before that brings the unit back without the key,
    /// which is then claimed again, so nothing of the key may have run here. Returns the parked
    /// inputs that settled, in the order they must be dispatched.
    ///
    /// A build that failed installs nothing and is not taken again: it fails the same way however
    /// often it runs, and the key's input stays parked.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an installed claim starts its key's branch once and then waits for a stored \
                      lifecycle that names it"
        )
    )]
    pub(super) fn finish_install(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &mut ProcessorBranches,
        install: ClaimedBranchInstall,
        built: ClaimedBranchBuild,
    ) -> Vec<ProcessorBranchInput> {
        let domain = &context.domain;
        let ClaimedBranchInstall {
            key,
            incarnation,
            last_activity,
            opens: _,
            settlement,
            checkpoint: _,
            offer,
            ..
        } = install;
        match settlement {
            InstallSettlement::Located { copies } => {
                let copies = Some(copies);
                // A forget, or the slot's expiry, can end a released slot while the build that
                // resumes it waits for capacity. The key's location then resolves as if the slot
                // had never been retained, and the built branch is dropped unstarted.
                let still_released = match instances.get(&Some(key.clone())) {
                    Some(slot) => slot.as_ref().released_incarnation() == Some(incarnation),
                    None => false,
                };
                if !still_released {
                    // Neither the built branch nor a failed build is owed to anyone once the slot
                    // it resumed ended, but a failure still leaves a trace.
                    if let Err(error) = built {
                        debug!(
                            error = %format_args!("{error:#}"),
                            "a retained branch's build failed after its released slot ended"
                        );
                    }
                    return self.locate(context, template, instances, key, copies, offer);
                }
                match built {
                    Ok(prepared) => {
                        install_built_branch(
                            context,
                            template,
                            instances,
                            &key,
                            incarnation,
                            last_activity,
                            prepared,
                        );
                        return self.locate(context, template, instances, key, copies, offer);
                    }
                    Err(error) => {
                        let error = error.change_context(PartitionClaimError::Restore {
                            branch: BranchScope::from(&Some(key.clone())),
                        });
                        error!(error = %format_args!("{error:#}"), "a retained branch could not resume after origin confirmation; the key's input stays parked");
                    }
                }
            }
            InstallSettlement::Claimed { origin, copies } => match built {
                Ok(prepared) => {
                    install_built_branch(
                        context,
                        template,
                        instances,
                        &key,
                        incarnation,
                        last_activity,
                        prepared.claimed_from(origin),
                    );
                    self.claimant.claim_installed(&key);
                    self.holdings.confirmed_here(&Some(key.clone()));
                    self.publish();
                    self.named_since = instances.version();
                    if self.claimant.is_parked(&key) {
                        self.spawn_recorded(key, self.named_since, copies);
                    } else {
                        self.lifecycle.note_unawaited(self.named_since);
                    }
                    TakenOffer::keep(offer);
                }
                Err(error) => {
                    let error = error.change_context(PartitionClaimError::Restore {
                        branch: BranchScope::from(&Some(key.clone())),
                    });
                    error!(
                        domain = domain.as_str(),
                        processor = template.owner.node.identifier.as_str(),
                        error = %format_args!("{error:#}"),
                        "claimed branch could not be restored; the key's input stays parked"
                    );
                }
            },
        }
        Vec::new()
    }

    /// Let the install `attempt` builds go on beside the unit's commands while it waits for
    /// capacity. The build continues on a task of its own and reports what it built through the
    /// unit's commands, so the unit keeps answering them, and taking its other keys' input, while
    /// it waits. The key's input stays parked until that report installs the branch, and the end
    /// of these moves ends the wait.
    ///
    /// A WASM state reset that covers the key ends the build, and with it the build's place in line
    /// for capacity, which the reset itself may wait for. The build is asked for again then.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an installed claim whose build waits for capacity continues it once, on a \
                      task of its own"
        )
    )]
    pub(super) fn finish_install_later(
        &self,
        install: ClaimedBranchInstall,
        attempt: CapacityAttempt<ClaimedBranchBuild>,
    ) {
        let commands = self.commands.clone();
        let mut replaced = self.replaced.subscribe();
        let build = self
            .builds
            .child_token()
            .run_until_cancelled_owned(async move {
                let built = nervix_primitives::select! {
                    biased;
                    () = until_replaced(&mut replaced, &install.key) => None,
                    built = attempt.outcome() => Some(built),
                };
                let progress = match built {
                    Some(built) => ClaimProgress::Built {
                        install,
                        built: Box::new(built),
                    },
                    None => install.asked_again(),
                };
                commands
                    .send(ProcessorNodeCommand::PartitionClaim(progress))
                    .await
                    .means_shutdown("processor unit awaiting a claimed branch's build");
            });
        nervix_primitives::task::spawn(build);
    }

    /// Keeps `progress`, which brings a claimed key's branch, until the unit that `freeze` watches is
    /// no longer frozen, and then reports it to the unit again.
    ///
    /// A planned move captures the branches of a frozen unit for its next owner. A branch installed
    /// after that would stay behind with this owner, and the key's holder would be told to forget
    /// it. Until then the holder keeps the key, and when these moves end first, as they do once the
    /// move is complete, the next owner claims it anew. Input of a key keeps its unit from being
    /// frozen, so only a key that a statement asked for can wait here.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimed branch that arrives at a frozen unit waits for the freeze's end \
                      once, on a task of its own"
        )
    )]
    pub(super) fn install_once_thawed(
        &self,
        freeze: OwnershipHandoffFreezeWatch,
        progress: ClaimProgress,
    ) {
        let commands = self.commands.clone();
        let wait = self
            .builds
            .child_token()
            .run_until_cancelled_owned(async move {
                freeze.thawed().await;
                commands
                    .send(ProcessorNodeCommand::PartitionClaim(progress))
                    .await
                    .means_shutdown("processor unit whose freeze ended before a claim's install");
            });
        nervix_primitives::task::spawn(wait);
    }

    /// Drops from the published holdings every key this unit no longer holds because it expired or
    /// evicted it. While something waits for a stored lifecycle, a key that is gone may be a
    /// forgotten one, which a crash would bring back, so every key stays published until
    /// [`Self::observe_stored_lifecycle`] drops it.
    pub(super) fn retain_held(&mut self, instances: &ProcessorBranches) {
        if self.lifecycle.is_awaited() {
            return;
        }
        if self
            .holdings
            .retain(|key| instances.contains_key(&Some(key.clone())))
        {
            self.publish();
        }
    }

    /// Every input the unit parked, for a supervisor that ends its claims before they settle: one
    /// that stops refuses them, and one whose transition retired runs them.
    pub(super) fn drain_parked(&mut self) -> Vec<ProcessorBranchInput> {
        let mut inputs = Vec::new();
        for (_, parked) in self.claimant.drain_parked() {
            inputs.extend(parked);
        }
        inputs
    }
}

/// Whether a unit whose branches are `instances` has the branch of `key`, and nothing about the key's
/// location is left to confirm in `holdings`.
fn is_installed(
    holdings: &HoldingsTracker,
    instances: &ProcessorBranches,
    key: &BranchKey,
) -> bool {
    let key = Some(key.clone());
    instances.contains_key(&key) && !holdings.needs_confirmation(&key)
}

/// Resolves once a WASM state reset replaces the guest state of `key` in the unit whose moves publish
/// `replaced`; never once those moves have ended.
async fn until_replaced(
    replaced: &mut watch::Receiver<Option<WasmStateResetScope>>,
    key: &BranchKey,
) {
    let key = key.fingerprint();
    let ended = replaced
        .wait_for(|scope| match scope {
            Some(scope) => scope.contains(Some(&key)),
            None => false,
        })
        .await
        .is_err();
    if ended {
        std::future::pending::<()>().await;
    }
}

/// The kind of state a processor of `kind` keeps per key.
fn processor_state_kind(kind: ModelKind) -> RuntimeStateKind {
    match kind {
        ModelKind::WindowProcessor => RuntimeStateKind::WindowProcessor,
        ModelKind::WasmProcessor => RuntimeStateKind::WasmProcessor,
        ModelKind::Inferencer => RuntimeStateKind::Inferencer,
        ModelKind::Reorderer => RuntimeStateKind::Reorderer,
        _ => RuntimeStateKind::Deduplicator,
    }
}

/// Start the branch an install attempt built for `key` and record it in `instances` under the
/// lifetime its holder handed over, which changes the unit's lifecycle.
fn install_built_branch(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    instances: &mut ProcessorBranches,
    key: &BranchKey,
    incarnation: u64,
    last_activity: Timestamp,
    mut prepared: PreparedProcessorBranch,
) {
    let branch = Some(key.clone());
    let mut recoveries = WindowRecoveries::default();
    if let Some(published_at) = prepared.take_window_recovery(template) {
        recoveries.observe(published_at);
    }
    recoveries.report(
        &context.runtime_handle,
        &context.domain,
        &ModelName::from(&template.owner.node.identifier),
    );
    let task = prepared.start(VecDeque::new(), None);
    instances.insert_restored(
        branch.clone(),
        last_activity,
        incarnation,
        ProcessorBranchSlot::Live(task),
    );
    if instances.version() < incarnation {
        instances.set_version(incarnation);
    }
    // The claimed branch is a lifecycle change of this unit: refreshing it advances the version, so
    // every lifecycle stored from this revision on names it.
    instances.touch(&branch, last_activity);
    context.runtime_handle.observe_branch_created(
        &context.domain,
        template.parametrizer.as_ref(),
        &branch,
    );
}

/// What one claim task's progress asks of its processor task.
pub(super) struct ClaimProgressOutcome {
    /// The parked inputs the progress released, in the order they must be dispatched.
    pub(super) released: Vec<ProcessorBranchInput>,
    /// The branch the progress asks the task to build and install before its key's input runs.
    pub(super) install: Option<ClaimedBranchInstall>,
}

/// A branch a claim or an origin confirmation installs, built by the processor task as an attempt
/// so that the task keeps serving its other keys and answering its commands while the build waits
/// for capacity.
pub(super) struct ClaimedBranchInstall {
    key: BranchKey,
    incarnation: u64,
    last_activity: Timestamp,
    /// The copy that this claim, or an earlier one of the unit, took the branch over with.
    claimed_copy: Option<Arc<ClaimedCopy>>,
    /// The WASM guest state this node kept for the key as the build was asked for, if the processor
    /// keeps any. What was built from it is not installed once a reset replaced it.
    opens: Option<RuntimeState>,
    settlement: InstallSettlement,
    checkpoint: Option<Box<super::state_store::copies::ReceivedCopy>>,
    offer: Option<TakenOffer>,
}

/// What follows an install once its branch is built.
enum InstallSettlement {
    /// A branch this unit retained, the newest of its key's `copies`, resumes after its origin was
    /// confirmed here, and the key's location then resolves.
    Located { copies: LocatedKey },
    /// The key's state arrived from `origin`, the newest of its `copies`: once a stored lifecycle
    /// names the key, the claim settles. The units with the copies forget the key after that.
    Claimed {
        origin: ClaimOrigin,
        copies: LocatedKey,
    },
}

/// What one install attempt built: the key's branch, ready to start, or why it could not be built.
pub(super) type ClaimedBranchBuild =
    error_stack::Result<PreparedProcessorBranch, ProcessorBranchTaskError>;

impl ClaimedBranchInstall {
    /// The key whose branch this install builds.
    pub(super) fn key(&self) -> &BranchKey {
        &self.key
    }

    /// The report that asked for this install, which asks for it again.
    fn asked_again(self) -> ClaimProgress {
        let Self {
            key,
            incarnation,
            last_activity,
            claimed_copy,
            opens: _,
            settlement,
            checkpoint,
            offer,
        } = self;
        match settlement {
            InstallSettlement::Located { copies } => ClaimProgress::Located {
                key,
                result: Ok(Some(copies)),
                offer,
            },
            InstallSettlement::Claimed { origin, copies } => ClaimProgress::Claimed {
                key,
                copies,
                result: Ok(ClaimedKey::Installed {
                    origin,
                    incarnation,
                    last_activity,
                    claimed_copy,
                    checkpoint,
                }),
                offer,
            },
        }
    }

    /// Whether the key's holder asked for the claim, so its build goes on beside the unit's other
    /// work from its start.
    pub(super) fn is_offered(&self) -> bool {
        self.offer.is_some()
    }

    /// Installs every checkpoint the claim fetched under this unit's placements while the unit
    /// still runs on this server. A claim dropped because its unit left, froze for handoff, or
    /// dropped an offer never reaches this method, so it cannot replace a newer copy kept here for
    /// the unit's next owner.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an installed claim commits its fetched checkpoints once on its owning unit"
        )
    )]
    pub(super) async fn install_checkpoints(
        &mut self,
        context: &ProcessorRuntimeContext,
    ) -> error_stack::Result<(), super::RuntimePersistenceError> {
        if let Some(received) = self.checkpoint.take() {
            if self
                .opens
                .as_ref()
                .is_some_and(|opens| opens != &received.placement().state)
            {
                return Ok(());
            }
            nervix_primitives::task::consume_budget().await;
            context
                .runtime_handle
                .install_claimed_checkpoint(*received)
                .await?;
        }
        Ok(())
    }

    /// Begin building the branch from `template`, opening its retained state through an executor
    /// handle that tells the attempt while the build waits for a place or for room.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "an installed claim builds its key's branch once")
    )]
    pub(super) fn begin(
        &self,
        context: &ProcessorRuntimeContext,
        template: &Arc<BranchTemplate>,
    ) -> CapacityAttempt<ClaimedBranchBuild> {
        let waits = CapacityWaits::new();
        let opening = RetainedStateOpening::ReportingWaits(
            context.runtime_handle.executor().reporting_waits_to(&waits),
        );
        let context = context.clone();
        let template = Arc::clone(template);
        let key = self.key.clone();
        let incarnation = self.incarnation;
        let lifetime = ProcessorBranchLifetime::Restored {
            claimed_copy: self.claimed_copy.clone(),
        };
        CapacityAttempt::start(waits, async move {
            PreparedProcessorBranch::prepare(
                context,
                &template,
                Some(key),
                lifetime,
                incarnation,
                &opening,
            )
            .await
        })
    }
}

/// One key that a unit claims from another one.
struct KeyClaim {
    key: BranchKey,
    /// The units with a copy of the key. The claim takes the newest one.
    copies: LocatedKey,
    own: OwnCopy,
    /// The offer that the key's holder began the claim with, if one did.
    offer: Option<TakenOffer>,
}

impl KeyClaim {
    /// The claim of `key` from `holder`, the only other unit that can have it.
    fn from_only_holder(key: BranchKey, holder: Unit, offer: Option<TakenOffer>) -> Self {
        Self {
            key,
            copies: LocatedKey::only_in(holder),
            own: OwnCopy::Absent,
            offer,
        }
    }
}

/// Whether a unit that claims a key has a copy of it already.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnCopy {
    Absent,
    /// It has one that is older than the one it claims, since another unit took the key over from
    /// it before. After a restart it even runs that one as a branch.
    Outdated,
}

impl OwnCopy {
    /// Whether the unit with `instances` has a copy of `key`.
    fn of(key: &BranchKey, instances: &ProcessorBranches) -> Self {
        if instances.contains_key(&Some(key.clone())) {
            Self::Outdated
        } else {
            Self::Absent
        }
    }
}

/// What a holding unit did with a claimant's step for one key.
pub(super) enum HolderStepStart {
    /// The step needed no branch stopped, and it was answered.
    Answered,
    /// The key's running branch stops on a task of its own, and the step is answered once it has
    /// stopped.
    Started,
    /// A running step of the unit holds what this step needs: the step waits for it.
    Waits(HolderKeyRequest),
}

/// Takes a claimant's step at this holding unit, whose moves are `moves` once it restored its
/// branches, in the claimant's epoch; until then the claimant is told to try again.
///
/// A release stops the key's live branch, which drains its pending work and persists its final
/// state, keeps the key in the lifecycle as a released slot, and answers with the descriptor of each
/// checkpoint of its state. A release at rest does so only while the branch holds no work, and is
/// refused otherwise. A forget drops the slot and the key's state. It answers with the wait for a
/// stored lifecycle that no longer names the branch the claimant took over, whether that branch was
/// still here or had left before. Without a forget the slot stays until no partition's table names
/// the branch any more. Both are idempotent. Stopping a running branch is a step of its own beside
/// the unit's loop: the key's slot changes meanwhile, and the step is answered once it has ended.
///
/// A branch that the unit's own partition goes on with stays. The claimant that asks for it is told
/// that nothing is held for it, and its forget leaves the branch.
///
/// While a WASM state reset replaces the guest state of a key's branch, the unit is not ready for a
/// step of that key, whose claimant asks again once the reset let go of the branch. A key that the
/// unit released already, or does not hold, is answered all the same: its reset lies elsewhere.
///
/// A unit that a planned move has frozen refuses a forget, because its next owner starts from the
/// lifecycle the move captured, which still names the key. A release is answered all the same:
/// input that waits for the key at its claimant may be what the claimant's own move waits for, and
/// two moves would then wait for each other.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a holder releases and forgets each key it holds outside its partition once per \
                  claim"
    )
)]
pub(super) fn begin_holder_step(
    context: &ProcessorRuntimeContext,
    template: &Arc<BranchTemplate>,
    instances: &mut ProcessorBranches,
    steps: &mut UnitSteps,
    moves: Option<&mut ProcessorPartitionMoves>,
    clock: &DomainClock,
    request: HolderKeyRequest,
) -> HolderStepStart {
    let subject = || {
        RemoteOperationSubject::entity(
            &context.domain,
            template.owner.node.kind,
            ModelName::from(&template.owner.node.identifier),
        )
    };
    let Some(moves) = moves.filter(|moves| moves.transition.epoch == request.epoch) else {
        request.refuse(RemoteOperationFailure::not_ready(subject()));
        return HolderStepStart::Answered;
    };
    // A move captures the lifecycle once every running step has ended, so a forget has to count as
    // work only until its own step runs.
    let _work = match &request.step {
        HolderStep::Release { .. } => None,
        HolderStep::Forget(_) => {
            let Some(work) = moves.forgets.begin() else {
                request.refuse(RemoteOperationFailure::not_ready(subject()));
                return HolderStepStart::Answered;
            };
            Some(work)
        }
    };
    let asked_at = match clock.snapshot() {
        Ok(snapshot) => snapshot.now(),
        Err(error) => {
            request.refuse(RemoteOperationFailure::failed(
                subject(),
                format!("{error:#}"),
            ));
            return HolderStepStart::Answered;
        }
    };
    // A checkpoint visits every branch, so no key changes until it has.
    if steps.visits_whole_unit() {
        return behind_running_step(request, subject());
    }
    let Some(slot) = instances.get(&request.key) else {
        return nothing_to_take(moves, instances, request.step);
    };
    let stays = match slot.as_ref() {
        ProcessorBranchSlot::Changing { .. } => false,
        ProcessorBranchSlot::Live(_) if moves.is_replacing(&request.key) => false,
        _ => {
            let live = slot.live().is_some();
            moves.keeps_branch(
                context,
                instances,
                request.claimant,
                &request.key,
                live,
                request.step.kind(),
            )
        }
    };
    if stays {
        return nothing_to_take(moves, instances, request.step);
    }
    match slot.as_ref() {
        ProcessorBranchSlot::Live(_) | ProcessorBranchSlot::Changing { .. }
            if moves.is_replacing(&request.key) =>
        {
            request.refuse(RemoteOperationFailure::not_ready(subject()));
            HolderStepStart::Answered
        }
        ProcessorBranchSlot::Changing { .. } => behind_running_step(request, subject()),
        ProcessorBranchSlot::Released(released) => {
            match request.step {
                HolderStep::Release { reply, .. } => {
                    reply.answer(Ok(released.current_outcome(
                        context,
                        template,
                        &request.key,
                    )));
                }
                HolderStep::Forget(reply) => {
                    instances.remove(&request.key);
                    context.runtime_handle.observe_branch_removed(
                        &context.domain,
                        template.parametrizer.as_ref(),
                        &request.key,
                        None,
                    );
                    context.runtime_handle.retire_moved_branch_state(
                        &context.domain,
                        template,
                        &request.key,
                    );
                    reply.answer(Ok(moves.await_forgotten(instances)));
                }
            }
            HolderStepStart::Answered
        }
        ProcessorBranchSlot::Live(_) => {
            let takes_step = match request.step {
                HolderStep::Release {
                    time: PartitionReleaseTime::AtRest,
                    ..
                } => steps.takes_release_at_rest(),
                HolderStep::Release {
                    time: PartitionReleaseTime::WorkFinished,
                    ..
                }
                | HolderStep::Forget(_) => steps.takes_branch_step(),
            };
            if !takes_step {
                return behind_running_step(request, subject());
            }
            instances.replace_state(&request.key, slot.changing());
            let branch = ChangingBranch {
                key: request.key,
                slot,
            };
            let context = context.clone();
            let template = Arc::clone(template);
            match request.step {
                HolderStep::Release { time, reply } => {
                    let answer = ReleaseAnswer {
                        asked_at,
                        response: reply,
                    };
                    let start = moves.start();
                    let release = release_step(context, template, branch, time, start, answer);
                    match time {
                        PartitionReleaseTime::WorkFinished => {
                            steps.start_branch_step(StepReach::Branches, release);
                        }
                        PartitionReleaseTime::AtRest => steps.start_release_at_rest(release),
                    }
                }
                HolderStep::Forget(response) => {
                    context.runtime_handle.observe_branch_removed(
                        &context.domain,
                        template.parametrizer.as_ref(),
                        &branch.key,
                        None,
                    );
                    steps.start_branch_step(StepReach::Branches, async move {
                        forget_branch(&context, &template, &branch).await;
                        StepDone::Forgotten(Forgotten { branch, response })
                    });
                }
            }
            HolderStepStart::Started
        }
    }
}

/// Answers a claimant's `step` for a key this unit has nothing of for it, because the unit holds no
/// branch of the key or keeps the one it holds.
fn nothing_to_take(
    moves: &mut ProcessorPartitionMoves,
    instances: &mut ProcessorBranches,
    step: HolderStep,
) -> HolderStepStart {
    match step {
        HolderStep::Release { reply, .. } => reply.answer(Ok(PartitionClaimOutcome::NotHeld)),
        HolderStep::Forget(reply) => reply.answer(Ok(moves.await_forgotten(instances))),
    }
    HolderStepStart::Answered
}

/// A claimant's step that a running step of the holding unit keeps from starting. It waits for that
/// step, unless it asks for a branch at rest: nothing waits for such a key, so the claimant is told
/// to try later, and the unit goes on taking input.
fn behind_running_step(
    request: HolderKeyRequest,
    subject: RemoteOperationSubject,
) -> HolderStepStart {
    match request.step {
        HolderStep::Release {
            time: PartitionReleaseTime::AtRest,
            ..
        } => {
            request.refuse(RemoteOperationFailure::not_ready(subject));
            HolderStepStart::Answered
        }
        HolderStep::Release {
            time: PartitionReleaseTime::WorkFinished,
            ..
        }
        | HolderStep::Forget(_) => HolderStepStart::Waits(request),
    }
}

/// Whom a release answers, and when it was asked.
struct ReleaseAnswer {
    asked_at: Timestamp,
    response: HolderReply<PartitionClaimOutcome>,
}

/// Releases `branch` at the time `when` names, in the unit's `start`, and reports what its
/// supervisor applies.
async fn release_step(
    context: ProcessorRuntimeContext,
    template: Arc<BranchTemplate>,
    branch: ChangingBranch,
    when: PartitionReleaseTime,
    start: HolderStart,
    answer: ReleaseAnswer,
) -> StepDone {
    let outcome = release_branch(&context, &template, &branch, when, start).await;
    let ReleaseAnswer { asked_at, response } = answer;
    StepDone::Released(Released {
        branch,
        asked_at,
        response,
        outcome,
    })
}

/// Applies a release that ended: the key's slot is released, its expiry counted from when the
/// release was asked, or, when the release failed, the key's branch is put back where it was.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a holder releases each key it holds outside its partition once per claim"
    )
)]
pub(super) fn finish_release(instances: &mut ProcessorBranches, released: Released) {
    let Released {
        branch,
        asked_at,
        response,
        outcome,
    } = released;
    let answer = match outcome {
        Ok(released) => {
            let outcome = released.outcome();
            instances.replace_state(&branch.key, ProcessorBranchSlot::Released(released));
            // The release is the slot's last activity. It does not start a TTL: the slot stays until
            // it is forgotten or no partition's table names the branch any more.
            instances.touch(&branch.key, asked_at);
            Ok(outcome)
        }
        Err(failure) => {
            instances.restore_state(&branch.key, branch.slot);
            Err(failure)
        }
    };
    response.answer(answer);
}

/// Applies a forget whose branch stopped: the key and its state are dropped, and the answer is the
/// wait for a stored lifecycle without the key. A unit whose moves ended meanwhile stores none for
/// the claimant, which is told to try again.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a holder forgets each key it holds outside its partition once per claim"
    )
)]
pub(super) fn finish_forget(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    instances: &mut ProcessorBranches,
    moves: Option<&mut ProcessorPartitionMoves>,
    forgotten: Forgotten,
) {
    let Forgotten { branch, response } = forgotten;
    instances.remove(&branch.key);
    context
        .runtime_handle
        .retire_moved_branch_state(&context.domain, template, &branch.key);
    let answer = match moves {
        Some(moves) => Ok(moves.await_forgotten(instances)),
        None => Err(RemoteOperationFailure::not_ready(
            RemoteOperationSubject::entity(
                &context.domain,
                template.owner.node.kind,
                ModelName::from(&template.owner.node.identifier),
            ),
        )),
    };
    response.answer(answer);
}

/// Stops the key's branch for its release, in the unit's `start`, and describes each checkpoint of
/// the state it leaves.
async fn release_branch(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    branch: &ChangingBranch,
    when: PartitionReleaseTime,
    start: HolderStart,
) -> Result<ReleasedProcessorBranch, RemoteOperationFailure> {
    let key = &branch.key;
    let task = branch
        .slot
        .live()
        .verified("a holder starts a release only for a key whose branch runs");
    let processor = ModelName::from(&template.owner.node.identifier);
    let handoff = hand_off_processor_branch(
        &context.domain,
        processor.clone(),
        key,
        task,
        when,
        context.runtime_handle.graceful_task_stop(),
    )
    .await;
    let Some(handoff) = handoff else {
        return Err(RemoteOperationFailure::not_ready(
            RemoteOperationSubject::entity(&context.domain, template.owner.node.kind, processor),
        ));
    };
    // Input the branch held for `REQUIRED WAIT` cannot follow its key to another node, since its
    // acknowledgements belong to this one: it is refused, and its source sends it again to the
    // key's unit. A branch at rest holds none.
    for mut pending in handoff.pending_materialized {
        if let Some(batch) = pending.batch.take() {
            for ack in batch.acks.iter() {
                ack.no_ack("the key moved to the partition its parametrizer's count places it in");
            }
        }
    }
    let checkpoints = describe_released_checkpoints(context, template, key).await?;
    Ok(ReleasedProcessorBranch {
        last_activity: handoff.restored_at,
        incarnation: handoff.incarnation,
        checkpoints,
        claimed_copy: handoff.claimed_copy,
        start,
    })
}

async fn describe_released_checkpoints(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    key: &Option<BranchKey>,
) -> Result<Vec<ReleasedCheckpoint>, RemoteOperationFailure> {
    let runtime = &context.runtime_handle;
    let processor = ModelName::from(&template.owner.node.identifier);
    let subject = || {
        RemoteOperationSubject::entity(&context.domain, template.owner.node.kind, processor.clone())
    };
    let placement = runtime
        .owner_state_placement_for_unit(
            &context.domain,
            processor_state_kind(template.owner.node.kind),
            template.owner.node.kind,
            processor.clone(),
            template.owner.unit,
            key.clone(),
        )
        .map_err(|error| RemoteOperationFailure::failed(subject(), format!("{error:#}")))?;
    if runtime.inner.state_store.is_none() && template.owner.node.kind == ModelKind::WindowProcessor
    {
        let existing = runtime
            .inner
            .replicated_window_processor_states
            .get(&placement)
            .map(|state| state.clone());
        let Some(existing) = existing else {
            return Ok(Vec::new());
        };
        let snapshot = existing
            .latest_snapshot(&runtime.inner.executor)
            .await
            .map_err(|error| RemoteOperationFailure::failed(subject(), format!("{error:#}")))?;
        let length = u64::try_from(snapshot.payload.len())
            .map_err(|error| RemoteOperationFailure::failed(subject(), format!("{error:#}")))?;
        return Ok(vec![ReleasedCheckpoint {
            placement: placement.to_remote(),
            snapshot: nervix_interconnect::StateSnapshotEnvelope {
                lineage: snapshot.lineage,
                lsm: snapshot.lsm,
                length,
                digest: [0; 32],
            },
        }]);
    }
    let Some(admitted) = runtime.resolve_state_replication_request(&placement) else {
        // A branch that never published state has nothing to move.
        return Ok(Vec::new());
    };
    // The holder's live state is stored first when it is newer than its store, so the claimant
    // reads the released revision from the holder's store.
    if let Some(state) = &admitted.state {
        state.offer_newest();
    }
    let source = runtime
        .answer_state_sync_request(admitted, None)
        .await
        .map_err(|error| RemoteOperationFailure::failed(subject(), format!("{error:#}")))?;
    let Some(source) = source else {
        return Ok(Vec::new());
    };
    Ok(vec![ReleasedCheckpoint {
        placement: placement.to_remote(),
        snapshot: source.describe().await,
    }])
}

/// The generations of one key's WASM guest state in the two units that its claim moves it between,
/// as one installed revision names them.
struct ClaimedGuestGenerations {
    holder: WasmStateGeneration,
    claimant: WasmStateGeneration,
}

/// Stops the branch of a key its claimant asked this unit to forget, which ran here again after a
/// restart.
async fn forget_branch(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    branch: &ChangingBranch,
) {
    let task = branch
        .slot
        .live()
        .verified("a holder starts a forget's step only for a key whose branch runs");
    stop_processor_branch_task(
        &context.domain,
        ModelName::from(&template.owner.node.identifier),
        &branch.key,
        task,
        ProcessorBranchStopMode::Forget,
        context.runtime_handle.graceful_task_stop(),
    )
    .await;
}

/// One processor key claim that [`Runtime::claim_processor_key`] runs.
struct ProcessorKeyClaim<'a> {
    subject: &'a PartitionClaimSubject,
    transition: &'a UnitPartitionTransition,
    state: RuntimeStateKind,
    key: &'a BranchKey,
    time: PartitionReleaseTime,
    own: OwnCopy,
    ended: &'a CancellationToken,
}

impl Runtime {
    /// Claims `key` for the claimant `subject` names, whose unit executes in `transition`: asks its
    /// holder to release it at `time`, fetches each released checkpoint over the bulk pool and
    /// installs it under the claimant's placement as that placement's newest revision. A branch that
    /// the holder's partition goes on with after all stays there, and the holder resumes it. `ended`,
    /// the end of the claimant's moves, ends a fetch that waits for a connection to the holder.
    ///
    /// Where the claimant has an outdated copy of its own, it ends that one only once this node has
    /// received the newer one, since the holder's server can be lost until then.
    ///
    /// WASM guest state goes on in the claimant's unit only as the state of the same lifetime, which
    /// [`Self::check_released_lifetime`] makes sure of. A holder whose state a reset replaced since
    /// has none to release, and the key's guest begins afresh.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claim moves one key's state between units once per key and epoch"
        )
    )]
    async fn claim_processor_key(
        &self,
        claim: ProcessorKeyClaim<'_>,
    ) -> error_stack::Result<ClaimedKey, PartitionClaimError> {
        let ProcessorKeyClaim {
            subject,
            transition,
            state,
            key,
            time,
            mut own,
            ended,
        } = claim;
        let (released, start) = match self.request_partition_release(subject, key, time).await? {
            PartitionClaimOutcome::NotHeld => return Ok(ClaimedKey::Absent),
            PartitionClaimOutcome::Released {
                key: ReleasedKey::Branch(released),
                start,
            } => (released, start),
            PartitionClaimOutcome::GivenTo(_)
            | PartitionClaimOutcome::Released {
                key: ReleasedKey::Row(_),
                ..
            } => {
                return Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                    entity: subject.entity.clone(),
                    unit: subject.holder,
                }));
            }
        };
        let copy = HeldCopy::Branch(released.incarnation);
        if self
            .released_copy_stays(subject, transition, key, copy)
            .await?
        {
            return Ok(ClaimedKey::Absent);
        }
        let mut revisions = self.installed_revisions(&subject.domain);
        let holder_owner =
            self.partition_unit_owner(&subject.domain, &subject.entity, subject.holder)?;
        self.inner
            .fault_injection
            .pause_processor_partition_install_if_armed(&subject.domain, &subject.entity)
            .await;
        let branch = Some(key.clone());
        let mut claimed_copy = None;
        let mut fetched = None;
        for checkpoint in released.checkpoints {
            nervix_primitives::task::consume_budget().await;
            let holder_placement = RuntimeStatePlacement::from_remote(checkpoint.placement)
                .change_context(PartitionClaimError::ReleasedPlacement)?;
            let target = self
                .run_state_placement_for_unit(
                    &subject.domain,
                    state,
                    subject.entity.kind,
                    subject.entity.identifier.clone(),
                    subject.claimant,
                    branch.clone(),
                )
                .change_context_lazy(|| PartitionClaimError::Install {
                    branch: BranchScope::from(&branch),
                })?;
            if self.inner.state_store.is_none() && state == RuntimeStateKind::WindowProcessor {
                let existing = self
                    .inner
                    .replicated_window_processor_states
                    .get(&holder_placement)
                    .map(|state| state.clone());
                let Some(existing) = existing else {
                    continue;
                };
                let snapshot = existing
                    .latest_snapshot(&self.inner.executor)
                    .await
                    .change_context_lazy(|| PartitionClaimError::Fetch {
                        unit: subject.holder,
                        branch: BranchScope::from(&branch),
                    })?;
                self.drop_retained_branch_state(&target);
                self.resumed_window_processor_state(target, Some(snapshot))
                    .change_context_lazy(|| PartitionClaimError::Install {
                        branch: BranchScope::from(&branch),
                    })?;
                continue;
            }
            if let RuntimeState::WasmProcessor {
                generation: released,
                ..
            } = holder_placement.state
                && let RuntimeState::WasmProcessor {
                    generation: target, ..
                } = target.state
            {
                self.check_released_lifetime(subject, key, released, target)?;
            }
            let receive = || {
                self.receive_released_checkpoint_into(
                    &holder_owner,
                    &holder_placement,
                    &target,
                    &checkpoint.snapshot,
                )
            };
            // A fetch whose connection is lost is requested again by the transport, once another
            // connection to the holder can carry it. The holder keeps what it released until this
            // unit asks it to forget. Nobody waits for the key any more once this unit's moves
            // ended, and once a new schedule moves the holding unit off `holder_owner` the claim
            // starts again at the unit's current owner instead of waiting on the old one.
            let fetch = async {
                match self.inner.remote_dispatcher.load_full() {
                    Some(dispatcher) if !self.is_local_node(&holder_owner) => {
                        dispatcher
                            .retry_stream::<nervix_interconnect::FetchStateCheckpoint>(
                                &holder_owner,
                            )
                            .ended_by(ended)
                            .until_answered(receive)
                            .await
                    }
                    _ => receive().await,
                }
            };
            let mut received = nervix_primitives::select! {
                biased;
                () = ended.cancelled() => {
                    return Err(Report::new(PartitionClaimError::Ended));
                }
                () = self.until_holder_owner_changes(
                    &subject.domain,
                    &subject.entity,
                    subject.holder,
                    &holder_owner,
                    &mut revisions,
                ) => {
                    return Err(Report::new(PartitionClaimError::TopologyChanged {
                        entity: subject.entity.clone(),
                    }));
                }
                received = fetch => received.change_context_lazy(|| PartitionClaimError::Fetch {
                    unit: subject.holder,
                    branch: BranchScope::from(&branch),
                })?,
            };
            if ended.is_cancelled() {
                return Err(Report::new(PartitionClaimError::Ended));
            }
            let install = || PartitionClaimError::Install {
                branch: BranchScope::from(&branch),
            };
            if let OwnCopy::Outdated = own {
                self.end_outdated_branch(subject, key).await?;
                own = OwnCopy::Absent;
                received = self
                    .file_after_stored(received)
                    .await
                    .change_context_lazy(install)?;
            }
            claimed_copy = Some(Arc::new(ClaimedCopy {
                state: target.state,
                revision: received.metadata().revision(),
            }));
            fetched = Some(Box::new(received));
        }
        if ended.is_cancelled() {
            return Err(Report::new(PartitionClaimError::Ended));
        }
        // A branch that never published any state was released without a checkpoint.
        if let OwnCopy::Outdated = own {
            self.end_outdated_branch(subject, key).await?;
        }
        Ok(ClaimedKey::Installed {
            origin: ClaimOrigin {
                holder: subject.holder,
                start,
            },
            incarnation: released.incarnation,
            last_activity: released.last_activity,
            claimed_copy,
            checkpoint: fetched,
        })
    }

    /// Has the claimant `subject` names, which this node runs, forget the older copy of `key` that
    /// it has itself, and its branch if one runs there.
    async fn end_outdated_branch(
        &self,
        subject: &PartitionClaimSubject,
        key: &BranchKey,
    ) -> error_stack::Result<(), PartitionClaimError> {
        let own = PartitionClaimSubject {
            holder: subject.claimant,
            ..subject.clone()
        };
        let page = ForgetPage::of(key, subject.claimant);
        self.request_partition_forget(&own, &page, ForgetAwaitedBy::Claim)
            .await
    }

    /// Resolves once the installed schedule no longer places `holder` of `entity` in `domain` on
    /// `owner`. `revisions` must be subscribed before `owner` was read so a schedule installed in
    /// between still wakes this wait.
    async fn until_holder_owner_changes(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        holder: Unit,
        owner: &nervix_models::ClusterNodeName,
        revisions: &mut Option<nervix_primitives::sync::watch::Receiver<u64>>,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self
                .partition_unit_owner(domain, entity, holder)
                .ok()
                .as_ref()
                != Some(owner)
            {
                return;
            }
            super::partition_claims::revision_changed(revisions).await;
        }
    }

    /// Checks that the WASM guest state `subject`'s holder released for `key` can go on in the
    /// claimant's unit. `released` is the state's generation in the holder's unit, and `target` the
    /// one the claimant's unit runs the key in now.
    ///
    /// Each unit counts the lifetimes of its guest state for itself. A unit that a count change
    /// added starts with the first one, however often its siblings were reset, and a reset of one
    /// branch or a forced recovery advances one unit alone. So the two generations say nothing next
    /// to each other. The released one is compared with the generation this node's installed
    /// revision names for the same unit, the holder's:
    ///
    /// - An earlier one was replaced. The holder has to release the key again, with what it has now.
    /// - A later one comes from a schedule that this node has yet to apply.
    ///
    /// This node publishes the generations of a schedule unit by unit, and installs the schedule's
    /// revision after all of them. So `target` has to be of the installed revision too. Otherwise
    /// this node is applying the next one, and state from before a reset would go on in the
    /// generation that the reset begins.
    pub(super) fn check_released_lifetime(
        &self,
        subject: &PartitionClaimSubject,
        key: &BranchKey,
        released: WasmStateGeneration,
        target: WasmStateGeneration,
    ) -> error_stack::Result<(), PartitionClaimError> {
        let unit = subject.holder;
        let branch = BranchScope::from(&Some(key.clone()));
        let Some(installed) = self.installed_guest_generations(subject, key) else {
            return Err(Report::new(PartitionClaimError::UnappliedLifetime {
                unit,
                branch,
            }));
        };
        if released < installed.holder {
            return Err(Report::new(PartitionClaimError::ReplacedLifetime {
                unit,
                branch,
            }));
        }
        if released > installed.holder || target != installed.claimant {
            return Err(Report::new(PartitionClaimError::UnappliedLifetime {
                unit,
                branch,
            }));
        }
        Ok(())
    }

    /// The generations the installed revision names for the guest state of `key` in the two units of
    /// `subject`. Absent while the revision that places both units is not installed here.
    fn installed_guest_generations(
        &self,
        subject: &PartitionClaimSubject,
        key: &BranchKey,
    ) -> Option<ClaimedGuestGenerations> {
        let execution = self.inner.executions.get(&subject.domain)?;
        let processor = execution.revision.nodes.get(&subject.entity)?;
        let key = key.fingerprint();
        let holder = processor.units.get(&subject.holder)?;
        let claimant = processor.units.get(&subject.claimant)?;
        Some(ClaimedGuestGenerations {
            holder: holder
                .wasm_state_generations
                .as_ref()?
                .of_branch(Some(&key)),
            claimant: claimant
                .wasm_state_generations
                .as_ref()?
                .of_branch(Some(&key)),
        })
    }

    /// Installs `received`, the released state of a claimed key, as the newest revision of
    /// `placement`, this unit's placement of the key. A copy this node kept of the placement from
    /// an earlier lifetime of the key is dropped first, so the branch that resumes opens the
    /// installed state.
    async fn install_claimed_checkpoint(
        &self,
        received: super::state_store::copies::ReceivedCopy,
    ) -> error_stack::Result<(), super::RuntimePersistenceError> {
        self.drop_retained_branch_state(received.placement());
        received.install_replacing().await
    }

    /// Withdraws the in-memory state this node retains for `placement` and its replication route,
    /// leaving the stored checkpoint, as evicting a branch does.
    fn drop_retained_branch_state(&self, placement: &RuntimeStatePlacement) {
        self.inner.state_replication_routing.retire(placement);
        self.inner.replicated_deduplicator_states.remove(placement);
        self.inner
            .replicated_window_processor_states
            .remove(placement);
        self.inner
            .replicated_wasm_processor_states
            .remove(placement);
    }

    /// Withdraws the state this unit kept for `key` of `template`'s processor once the key moved
    /// to the unit its partition count places it in.
    fn retire_moved_branch_state(
        &self,
        domain: &DomainName,
        template: &BranchTemplate,
        key: &Option<BranchKey>,
    ) {
        let state = processor_state_kind(template.owner.node.kind);
        let placement = self.owner_state_placement_for_unit(
            domain,
            state,
            template.owner.node.kind,
            ModelName::from(&template.owner.node.identifier),
            template.owner.unit,
            key.clone(),
        );
        match placement {
            Ok(placement) => self.drop_retained_branch_state(&placement),
            Err(error) => {
                debug!(
                    domain = domain.as_str(),
                    processor = template.owner.node.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "a forgotten branch's placement is no longer published"
                );
            }
        }
    }
}
