//! A processor unit's part in moving its parametrizer's keys between units while the parametrizer's
//! partition count changes.
//!
//! Layer: data plane.
//!
//! - **Owns.** The slot a key takes in the processor's branch registry, live or released to the unit
//!   that claims it; a holder's release and forget of one key; a claimant unit's catalog reads and
//!   claims, whether input or its key's holder asked for them, and which keys' input waits for
//!   them; which input waits until another unit has taken its key's branch over; the tasks that
//!   read catalogs, locate, claim and forget keys; which stored lifecycle an installed claim and a
//!   holder's forget each wait for, and what the claim does then; from which lifecycle on every
//!   branch the unit has is named; which units a claimed key's copies are left in and the forgets a
//!   restored unit still owes; which keys the unit neither gives away nor builds while a WASM state
//!   reset replaces their guest state; and the unit's published holdings.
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
                  claimed, or when a key's input begins to wait for its claim or waits no more"
    )
)]

use std::collections::VecDeque;

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_branches::{ClaimOrigin, inherited_copy_standing};
use nervix_execution::CapacityWaits;
use nervix_interconnect::{
    PartitionClaimOutcome, PartitionClaimSubject, PartitionForgetConfirmation,
    PartitionKeyTakeover, PartitionReleaseTime, ReleasedBranch, ReleasedCheckpoint, ReleasedKey,
    RemoteOperationFailure, RemoteOperationSubject,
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
    BranchKey, BranchScope, BranchTemplate, ClaimedCopy, DomainClock, ListedBranch,
    OwnershipHandoffFreezeWatch, ProcessorBranchLifetime, ProcessorBranchTask,
    ProcessorNodeCommand, ProcessorParts, ProcessorRuntimeContext, RetainedStateOpening, Runtime,
    RuntimeState, RuntimeStateKind, RuntimeStatePlacement, WindowRecoveries,
    branch_listing::{ListConfirmation, ListedLifetime, UnitBranchLists},
    branch_lru_state::{BranchLifecycle as _, BranchLruSnapshotError},
    capacity_attempt::CapacityAttempt,
    claimed_key_forgets::ClaimedKeyForgets,
    claimed_lifecycle::ClaimedLifecycle,
    lost_owners::LOST_OWNER_REFUSAL,
    parametrizer_partition::{PartitionClaimStep, copy_home::HeldCopy},
    partition_claims::{
        CatalogResolution, CatalogedKey, ClaimAdmission, ClaimStart, ForgetAwaitedBy, ForgetPage,
        LocatedKey, PartitionClaimError, PartitionClaimant, ReadCatalog, UnitPartitionTransition,
    },
    partition_holdings::{ForgetAdmission, ForgetOffer, HolderReply, HoldingsTracker},
    partition_key_handover::{EndedHandover, KeyHandovers},
    processor_branch_activity::BranchActivity,
    processor_branch_task::{
        PreparedProcessorBranch, ProcessorBranchStopMode, ProcessorBranchTaskError, UnitRelays,
        hand_off_processor_branch, stop_processor_branch_task,
    },
    processor_unit_steps::{ChangingBranch, Forgotten, Released, StepDone, StepReach, UnitSteps},
    stored_revision::StoredRevision,
};

mod checkpoint_transfer;
mod key_handover;
mod lifecycle_saves;
mod offered_claims;
mod takeover_check;
use checkpoint_transfer::{ProcessorKeyClaim, describe_released_checkpoints, forget_branch};
pub(super) use offered_claims::TakenOffer;
use offered_claims::{OfferedClaims, claim_step};
use takeover_check::{RestedTakeoverChecks, TakeoverCheckContext};

pub(super) use super::partition_key_offers::OfferedKey;

#[cfg(all(test, feature = "shuttle"))]
#[path = "processor_partition_moves_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
#[path = "processor_claim_fetch_tests.rs"]
mod claim_fetch_tests;

/// What a processor unit runs for one branch: its task, or the state it released to the unit
/// claiming the branch's key.
pub(in crate::runtime) enum ProcessorBranchSlot {
    /// The key's branch runs here.
    Live(Box<ProcessorBranchTask>),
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

    /// The generation of guest state a WASM branch runs or held when released, if any.
    pub(super) fn wasm_generation(&self) -> Option<WasmStateGeneration> {
        match self {
            Self::Live(task) => task.wasm_generation,
            Self::Released(released) => released.wasm_generation,
            Self::Changing { .. } => None,
        }
    }
}

/// A processor's part of one branch on this node, held by the branch's parts container: the
/// slot the processor's unit changes, the record of the latest input the branch took here, and
/// when another unit handed the branch over.
pub(in crate::runtime) struct ProcessorBranchPart {
    pub(in crate::runtime) slot: Arc<ProcessorBranchSlot>,
    pub(in crate::runtime) activity: Arc<BranchActivity>,
    pub(in crate::runtime) claimed_in: Option<PartitionEpochNumber>,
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
    pub(super) wasm_generation: Option<WasmStateGeneration>,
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
        let Some(current) = current_guest_state(
            context,
            template,
            key,
            self.incarnation,
            self.wasm_generation,
        ) else {
            return self.outcome();
        };
        let mut current_lifetime = self.clone();
        current_lifetime
            .checkpoints
            .retain(|checkpoint| checkpoint.placement.state == current);
        current_lifetime.outcome()
    }
}

/// The guest state that this node keeps now for `key`'s lifetime `incarnation` in a WASM
/// processor's unit, in the newer of `own` and what its partition records for that lifetime,
/// bounded by the unit's schedule generations. Absent for every other kind of processor, and while
/// this node knows none.
fn current_guest_state(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    key: &Option<BranchKey>,
    incarnation: u64,
    own: Option<WasmStateGeneration>,
) -> Option<RuntimeState> {
    if template.owner.node.kind != ModelKind::WasmProcessor {
        return None;
    }
    let processor = ModelName::from(&template.owner.node.identifier);
    let recorded =
        template
            .parametrizer
            .as_ref()
            .zip(key.as_ref())
            .and_then(|(parametrizer, key)| {
                context.runtime_handle.recorded_branch_wasm_generation(
                    &context.domain,
                    parametrizer,
                    template.owner.unit,
                    key,
                    incarnation,
                    &processor,
                )
            });
    let placement = context
        .runtime_handle
        .owner_wasm_state_placement_for_branch(
            &context.domain,
            processor,
            template.owner.unit,
            key.clone(),
            own.max(recorded),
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
    Forget {
        confirmation: PartitionForgetConfirmation,
        reply: HolderReply<StoredRevision>,
    },
}

impl HolderStep {
    fn kind(&self) -> PartitionClaimStep {
        match self {
            Self::Release { .. } => PartitionClaimStep::Release,
            Self::Forget { confirmation, .. } => PartitionClaimStep::Forget(*confirmation),
        }
    }
}

impl HolderKeyRequest {
    /// Refuses the step, whichever it is.
    fn refuse(self, failure: RemoteOperationFailure) {
        match self.step {
            HolderStep::Release { reply, .. } => reply.answer(Err(failure)),
            HolderStep::Forget { reply, .. } => reply.answer(Err(failure)),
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
        /// The claimed branch's incarnation, when known, so a follow-up replica forget can tell
        /// when the branch ended everywhere rather than undergoing a state replacement.
        incarnation: Option<u64>,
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
    /// A claimant unit answered whether it took over, is still claiming, or does not hold a
    /// resting misplaced key asked of it.
    CheckedTakeover {
        claimant: Unit,
        fingerprint: BranchKeyFingerprint,
        status: PartitionKeyTakeover,
    },
    /// The wait of a key for the unit that the key's branch belongs to ended.
    HandedOver(EndedHandover),
    /// A prompt handover started for a moved timed branch (window or WASM processor) ended.
    PromptHandoverEnded { key: BranchKey },
}

impl ClaimProgress {
    /// The key whose claim this reports on. A catalog that was read, or keys a holder forgot, change
    /// no branch of the unit and name none here.
    pub(super) fn key(&self) -> Option<&BranchKey> {
        match self {
            Self::Located { key, .. }
            | Self::Claimed { key, .. }
            | Self::Recorded { key, .. }
            | Self::HandedOver(EndedHandover { key, .. })
            | Self::PromptHandoverEnded { key } => Some(key),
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
            | Self::HandedOver(_)
            | Self::PromptHandoverEnded { .. } => false,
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
            | Self::CheckedTakeover { .. }
            | Self::PromptHandoverEnded { .. } => false,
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

/// Stands for the input of one key, which waits in the unit's relays while the key is found or
/// claimed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct InputWaits {
    /// Whether the waiting input carries the current partition epoch's origin for an inherited
    /// parametrizer, confirming the key belongs to this unit once located.
    pub(super) confirms_epoch: bool,
}

/// Where the input of a key runs, as far as the unit's moves decide about it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyAdmission {
    /// The key belongs to this unit, which runs its input.
    Here,
    /// The key is being found or claimed, or waits for the stored lifecycle that names it. A report
    /// of its claim says when that ended.
    Awaited,
    /// The unit finds or claims as many keys as it may, and takes up this one after another settled.
    Later,
}

/// Identifies which waiting batches in the relays should be refused because a claim, handover, or
/// catalog read was abandoned.
pub(super) struct RefusedWaiting {
    scope: RefusedWaitingScope,
    pub(super) reason: &'static str,
}

enum RefusedWaitingScope {
    /// One branch key whose lookup, claim, or handover was abandoned.
    Branch(nervix_models::BranchKeyFingerprint),
    /// Keys waiting on a partition catalog read whose peer unit lost its owner.
    Catalog,
}

/// A processor unit's moves while its parametrizer is in a partition transition.
pub(super) struct ProcessorPartitionMoves {
    transition: UnitPartitionTransition,
    entity: NodeRef,
    claimant: PartitionClaimant<InputWaits>,
    /// The key that a lookup just found in no unit while input of it waits: the unit's next look at
    /// that input begins the key here, without a lookup of its own. When another such key takes its
    /// place before that look, the earlier one is looked up again.
    held_nowhere: Option<BranchKey>,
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
    /// The newest holder-side replica-confirmation revision already being awaited for ended
    /// forgotten keys, preventing duplicate confirmation tasks across maintenance passes.
    ended_forget_wait_revision: Option<u64>,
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
    /// Begins the moves of one processor unit whose restored branches are `parts`, publishing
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
        parts: &mut ProcessorParts,
        commands: nervix_primitives::sync::mpsc::Sender<ProcessorNodeCommand>,
        capacity: usize,
    ) -> Self {
        let entity = template.owner.node.clone();
        let unit = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), entity.kind, entity.identifier.clone()),
            transition.unit,
        );
        let entries = parts.snapshot_entries();
        let forgets = ForgetAdmission::of(runtime, unit.clone());
        let holdings = HoldingsTracker::begin_branches(
            runtime,
            unit,
            &transition,
            entries.iter().map(|entry| {
                let mut epoch = None;
                if let Some(key) = entry.key.as_ref()
                    && let Some(origin) = key.inherited_origin()
                {
                    epoch = Some(origin.epoch);
                }
                let standing = inherited_copy_standing(epoch, entry.incarnation, entry.claimed_in);
                (entry.key.clone(), Some(entry.incarnation), standing)
            }),
        );
        // The keys of an inherited parametrizer have no partition of their own to compare: each is
        // located when its first input asks for it, which finds a holder that still names it.
        let may_owe_forgets = entries
            .iter()
            .any(|entry| transition.moves_here(&entry.key));
        let another_may_have_a_copy = may_owe_forgets
            || transition.needs_key_lookup() && entries.iter().any(|entry| entry.key.is_some());
        let named_since = if another_may_have_a_copy {
            Self::next_lifecycle(parts)
        } else {
            parts.version()
        };
        let claimant = PartitionClaimant::for_transition(capacity, &transition);
        let handovers = KeyHandovers::of(domain.clone(), entity.clone(), transition.clone());
        let builds = CancellationToken::new();
        let builds_end = builds.clone().drop_guard();
        let mut moves = Self {
            transition,
            entity,
            claimant,
            held_nowhere: None,
            holdings,
            forgets,
            commands,
            lifecycle: ClaimedLifecycle::new(),
            named_since,
            may_owe_forgets,
            offers: OfferedClaims::default(),
            takeovers: RestedTakeoverChecks::default(),
            holder_waits: false,
            ended_forget_wait_revision: None,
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
    #[cfg(test)]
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

    /// Whether the unit still publishes any locally-forgotten key awaiting replica confirmation.
    pub(super) fn has_pending_forgotten_removals(&self) -> bool {
        self.holdings.has_pending_forgotten()
    }

    /// Lifts `AwaitClaimant` on locally-forgotten keys whose removal revision was already offered
    /// to and confirmed by all of this holder's assigned replicas (for example, via a regular
    /// snapshot), so they stop holding back early offers for other settled removals.
    pub(super) fn release_replicated_withheld_forgets(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
    ) {
        if !self.holdings.has_pending_forgotten() {
            return;
        }
        let Some(placement) = self.lifecycle_placement(runtime, domain) else {
            return;
        };
        self.holdings
            .allow_removal_offer_if(|_key, _incarnation, revision, offer| {
                offer == ForgetOffer::AwaitClaimant
                    && runtime.offered_lifecycle_held_by_replicas(&placement, revision)
            });
    }

    /// Lets pending forgotten keys whose branches have ended everywhere be offered to this unit's
    /// replicas, and confirms them on the holder's replicas even if the claimant restarted or
    /// moved after sending `Stored`.
    pub(super) fn settle_ended_forgets(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        parts: &mut ProcessorParts,
    ) {
        if !self.holdings.has_pending_forgotten() {
            return;
        }
        let mut has_ended_key = false;
        self.holdings
            .allow_removal_offer_if(|key, incarnation, _revision, offer| {
                let Some(incarnation) = incarnation else {
                    return false;
                };
                let ended = runtime.branch_partition_views_hold_incarnation(
                    domain,
                    &self.transition.parametrizer,
                    &self.transition,
                    key,
                    incarnation,
                ) == Some(false);
                if ended {
                    has_ended_key = true;
                }
                ended && offer == ForgetOffer::AwaitClaimant
            });
        if !has_ended_key {
            return;
        }
        self.release_replicated_withheld_forgets(runtime, domain);
        if !self.holdings.may_offer_removals(false) {
            return;
        }
        let Some(unreplicated) = self.holdings.unreplicated_revision() else {
            return;
        };
        if self
            .ended_forget_wait_revision
            .is_some_and(|waiting| waiting >= unreplicated)
        {
            return;
        }
        let offer_revision = Self::next_lifecycle(parts);
        let stored = self.lifecycle.await_forget(offer_revision, true);
        self.ended_forget_wait_revision = Some(offer_revision);
        let Some(placement) = self.lifecycle_placement(runtime, domain) else {
            return;
        };
        let runtime = runtime.clone();
        let commands = self.commands.clone();
        let epoch = self.transition.epoch;
        let subject = RemoteOperationSubject::entity(
            domain,
            self.entity.kind,
            ModelName::from(&self.entity.identifier),
        );
        let wait = self
            .builds
            .child_token()
            .run_until_cancelled_owned(async move {
                if !stored.reached().await {
                    return;
                }
                let Ok(held) = runtime
                    .wait_for_holder_replicas(subject, placement, offer_revision)
                    .await
                else {
                    return;
                };
                let (response, _answered) = nervix_primitives::sync::oneshot::channel();
                commands
                    .send(ProcessorNodeCommand::PartitionForgetReplicated {
                        epoch,
                        revision: offer_revision,
                        held,
                        response,
                    })
                    .await
                    .means_shutdown(
                        "processor holder confirming ended forgotten keys on its replicas",
                    );
            });
        nervix_primitives::task::spawn(wait);
    }

    /// Checks whether any resting misplaced branch in `parts` has been taken over by its
    /// claimant unit, once every partition list decides.
    pub(super) fn check_resting_misplaced(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        parts: &ProcessorParts,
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
            .check_resting_misplaced(&context, parts, lists);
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
        parts: &ProcessorParts,
        claim: ClaimProgress,
    ) -> Option<ClaimProgress> {
        let claim = self.end_unusable_offer(context, template, parts, claim)?;
        match claim {
            ClaimProgress::Built { install, .. } => Some(install.asked_again()),
            ClaimProgress::Located { .. }
            | ClaimProgress::CatalogRead(_)
            | ClaimProgress::Claimed { .. }
            | ClaimProgress::Recorded { .. }
            | ClaimProgress::Forgotten { .. }
            | ClaimProgress::CheckedTakeover { .. }
            | ClaimProgress::HandedOver(_)
            | ClaimProgress::PromptHandoverEnded { .. } => Some(claim),
        }
    }

    /// Takes the waiting marks for the claims of the keys in `scope`, for a unit that refuses
    /// their waiting batches in its relays. The claims go on, and settle like those that no input
    /// waits for.
    pub(super) fn take_parked_in(
        &mut self,
        scope: WasmStateResetScope,
        parts: &ProcessorParts,
    ) -> Vec<InputWaits> {
        let holdings = &self.holdings;
        self.claimant.take_parked(
            |key| scope.contains(Some(&key.fingerprint())),
            |key| is_installed(holdings, parts, key),
        )
    }

    /// Notes that this unit's lifecycle of `revision` is stored and that its replicas are offered
    /// it, as every save of the unit's own loop has them offered what it stored.
    pub(super) fn observe_offered_lifecycle(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        revision: u64,
        parts: &ProcessorParts,
    ) {
        self.lifecycle.observe_offered(revision);
        self.observe_stored_lifecycle(runtime, domain, revision, parts);
    }

    /// Notes that this unit's lifecycle of `revision` is stored, whatever stored it, which settles
    /// every installed claim it names. A forgotten key leaves the published holdings only after
    /// its assigned replicas confirm the saved lifecycle that no longer names it.
    fn observe_stored_lifecycle(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        revision: u64,
        parts: &ProcessorParts,
    ) {
        self.holdings.observe_stored(revision);
        if self.lifecycle.take_unawaited_covered_by(revision) {
            self.settle_unawaited(runtime, domain, parts);
        }
        if !self.lifecycle.is_awaited() {
            return;
        }
        let mut left = false;
        if self.lifecycle.is_covered_by(revision) {
            left |= self
                .holdings
                .retain(|key| parts.contains_key(&Some(key.clone())));
        }
        if left {
            self.publish();
        }
        self.lifecycle.observe_stored(revision);
    }

    /// Gives the lifecycle `parts` form now a revision of its own, which no lifecycle stored
    /// before has, and returns it. The unit may have restored its branches from a lifecycle that this
    /// node only held in memory, so the revision it restored says nothing about its store.
    fn next_lifecycle(parts: &mut ProcessorParts) -> u64 {
        parts.advance_version()
    }

    /// The wait for a stored lifecycle of the branches `parts` hold now, which no longer names
    /// `key`, one that a claimant took over. A forget that settles the key's claim waits for the
    /// unit's replicas as well, so they may hear of its removal.
    fn await_forgotten(
        &mut self,
        parts: &mut ProcessorParts,
        key: &Option<BranchKey>,
        confirmation: PartitionForgetConfirmation,
    ) -> StoredRevision {
        let revision = Self::next_lifecycle(parts);
        let settled = confirmation == PartitionForgetConfirmation::Replicated;
        if let Some(key) = key {
            let forgotten = std::iter::once(key.fingerprint());
            self.holdings
                .leave_once_replicated(revision, forgotten.clone(), |key| {
                    parts.contains_key(&Some(key.clone()))
                });
            if settled {
                self.holdings.allow_removal_offer(forgotten);
            }
        }
        self.lifecycle.await_forget(revision, settled)
    }

    /// A holder's replicas confirmed the saved lifecycle without its forgotten keys. The holder
    /// may now stop publishing those keys as pending in this partition transition.
    pub(super) fn confirm_forgotten(&mut self, revision: u64) {
        if self.holdings.observe_replicated(revision) {
            self.ended_forget_wait_revision = None;
            self.publish();
        }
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

    /// Decides whether the input of `key`, which waits in the unit's relays, runs here now. A key that
    /// may lie in another unit is found or claimed first, which this starts, unless the unit already
    /// does so for as many keys as it may.
    pub(super) fn admit(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        parts: &ProcessorParts,
        key: &Option<BranchKey>,
    ) -> KeyAdmission {
        let Some(concrete) = key else {
            return KeyAdmission::Here;
        };
        // A key whose claim installed its branch is held here already, but its input runs only once
        // a stored lifecycle names it.
        if self.claimant.is_parked(concrete) {
            return KeyAdmission::Awaited;
        }
        // The claim of a key its holder offered is under way before any of the key's input waits.
        let claimed_from = self.claimant.claim_holder(concrete);
        if claimed_from.is_none()
            && parts.contains_key(key)
            && (!self.transition.needs_key_lookup()
                || !self.holdings.needs_confirmation(key)
                || self.held_nowhere.as_ref() == Some(concrete))
        {
            if self.transition.needs_key_lookup() && !self.holdings.needs_confirmation(key) {
                self.holdings.confirmed_here(key);
                if let Some(slot) = parts.get(key)
                    && let Some(task) = slot.live()
                {
                    task.wake_claim_rest();
                }
                self.publish();
            }
            return KeyAdmission::Here;
        }
        let held_nowhere = self.held_nowhere.take_if(|key| key == concrete).is_some();
        if claimed_from.is_none() && (held_nowhere || !self.transition.may_lie_elsewhere(key)) {
            return KeyAdmission::Here;
        }
        let begins_here = self.claimant.has_read_catalog()
            && claimed_from.is_none()
            && self.claimant.unclaimed_holder(concrete).is_none();
        if !begins_here && self.claimant.is_full() {
            return KeyAdmission::Later;
        }
        if let Some(holder) = claimed_from
            && self.has_installed(parts, concrete)
        {
            // The claim that began with the offer installed the key's branch, so all that the
            // key's first input still waits for is a stored lifecycle that names the key.
            self.claimant.park_installed(
                concrete.clone(),
                InputWaits {
                    confirms_epoch: concrete.is_of_epoch(self.transition.epoch),
                },
            );
            let copies = LocatedKey::only_in(holder);
            let incarnation = parts.incarnation_of(&Some(concrete.clone()));
            self.spawn_recorded(concrete.clone(), parts.version(), incarnation, copies);
            self.publish();
            return KeyAdmission::Awaited;
        }
        let start = match self.claimant.admit(
            concrete.clone(),
            InputWaits {
                confirms_epoch: concrete.is_of_epoch(self.transition.epoch),
            },
        ) {
            ClaimAdmission::Begin(_) => return KeyAdmission::Here,
            ClaimAdmission::Parked { start } => start,
        };
        self.pursue(runtime, domain, template, concrete.clone(), start);
        // The keys the unit claims, and the keys whose input waits for that, changed.
        self.publish();
        KeyAdmission::Awaited
    }

    /// Clears the one-shot admission recorded for `key` once its live branch has taken up its
    /// waiting input.
    pub(super) fn clear_held_nowhere(&mut self, key: &Option<BranchKey>) {
        if let Some(concrete) = key {
            self.held_nowhere.take_if(|held| held == concrete);
        }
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
    fn spawn_recorded(
        &mut self,
        key: BranchKey,
        since: u64,
        incarnation: Option<u64>,
        copies: LocatedKey,
    ) {
        let stored = self.lifecycle.await_claim(since);
        let commands = self.commands.clone();
        nervix_primitives::task::spawn(async move {
            if stored.reached().await {
                commands
                    .send(ProcessorNodeCommand::PartitionClaim(
                        ClaimProgress::Recorded {
                            key,
                            since,
                            incarnation,
                            copies,
                        },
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
            transition: self.transition.clone(),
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
        parts: &mut ProcessorParts,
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
        let since = Self::next_lifecycle(parts);
        let stored = self.lifecycle.await_claim(since);
        nervix_primitives::task::spawn(async move {
            if stored.reached().await {
                forgets
                    .forget(key, since, None, holders, ForgetAwaitedBy::Transition)
                    .await;
            }
        });
    }

    /// Has every unit with one of the `copies` of `key` forget it. A stored lifecycle of this unit
    /// names the key, which the unit's does from revision `since` on.
    #[allow(clippy::too_many_arguments)]
    fn spawn_forgets(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        key: BranchKey,
        since: u64,
        incarnation: Option<u64>,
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
                forgets.forget(key, since, incarnation, holders, awaited_by)
            )
            .await;
        });
    }

    /// Applies one claim task's progress. Returns the branch it asks the unit to build and install
    /// when the key's state arrived or its origin was confirmed here, and any keys whose waiting
    /// batches in the relays must be refused because their claim or handover was abandoned. The
    /// input of a key whose claim settled waits in the unit's relays, where the unit looks for it
    /// after each progress.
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
        parts: &mut ProcessorParts,
        confirmation: &ListConfirmation,
        progress: ClaimProgress,
    ) -> ClaimProgressOutcome {
        let runtime = &context.runtime_handle;
        let domain = &context.domain;
        let mut refused = None;
        let install = None;
        let usable = self.end_unusable_offer(context, template, parts, progress);
        let Some(progress) = usable else {
            return ClaimProgressOutcome { refused, install };
        };
        match progress {
            ClaimProgress::Located {
                key,
                result: Ok(copies),
                offer,
            } => return self.key_located(context, template, parts, key, copies, offer),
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
                refused = self.refuse_waiting(
                    domain,
                    inputs,
                    RefusedWaitingScope::Branch(key.fingerprint()),
                    LOST_OWNER_REFUSAL,
                );
            }
            ClaimProgress::Located {
                key,
                result: Err(error),
                ..
            } => {
                // Nothing announces the end of the failure: the key's input waits until the unit ends.
                error!(
                    domain = domain.as_str(),
                    processor = template.owner.node.identifier.as_str(),
                    branch = %BranchScope::from(&Some(key)),
                    error = %format_args!("{error:#}"),
                    "demanded partition key lookup failed for good; the key's input stays in the \
                     relays"
                );
            }
            ClaimProgress::CatalogRead(Ok(catalog)) => {
                for resolution in self.claimant.catalog_read(catalog.holders()) {
                    match resolution {
                        // The unit finds the key's input in its relays and begins the key here.
                        CatalogResolution::Begin { .. } => {}
                        CatalogResolution::Claim { key, holder } => {
                            let claim = KeyClaim::from_only_holder(key, holder, None);
                            self.spawn_claim(runtime, domain, template, claim);
                        }
                    }
                }
                self.publish();
                self.settle_owed_forgets(runtime, domain, parts, confirmation);
            }
            ClaimProgress::CatalogRead(Err(error)) if error.current_context().is_a_lost_owner() => {
                let inputs = self.claimant.catalog_abandoned();
                refused = self.refuse_waiting(
                    domain,
                    inputs,
                    RefusedWaitingScope::Catalog,
                    LOST_OWNER_REFUSAL,
                );
            }
            ClaimProgress::CatalogRead(Err(error)) => {
                error!(
                    domain = domain.as_str(),
                    processor = template.owner.node.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "partition catalog read failed for good; the input that waits for it stays in \
                     the relays"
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
                return self.key_located(context, template, parts, key, older, offer);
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
                // The key's input waits until the unit has installed the fetched checkpoint and
                // built its branch.
                let opens =
                    current_guest_state(context, template, &Some(key.clone()), incarnation, None);
                return ClaimProgressOutcome {
                    refused,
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
                    "partition claim failed for good; the key's input stays in the relays"
                );
            }
            ClaimProgress::Built { mut install, built } => {
                let current = current_guest_state(
                    context,
                    template,
                    &Some(install.key.clone()),
                    install.incarnation,
                    None,
                );
                if install.opens != current {
                    // A WASM state reset replaced the key's guest state since the build began, so
                    // the branch is built again, from what this node keeps now.
                    install.opens = current;
                    return ClaimProgressOutcome {
                        refused,
                        install: Some(install),
                    };
                }
                self.finish_install(context, template, parts, install, *built);
            }
            ClaimProgress::Recorded {
                key,
                since,
                incarnation,
                copies,
            } => {
                self.settle_claim(runtime, domain, key, since, incarnation, copies);
            }
            ClaimProgress::HandedOver(EndedHandover { key, end }) => match end.refusal() {
                None => {
                    let copies = Some(LocatedKey::only_in(self.transition.unit));
                    return self.settle_located(context, template, parts, key, copies, None);
                }
                Some(reason) => {
                    let inputs = self.claimant.claim_abandoned(&key);
                    refused = self.refuse_waiting(
                        domain,
                        inputs,
                        RefusedWaitingScope::Branch(key.fingerprint()),
                        reason,
                    );
                }
            },
            ClaimProgress::PromptHandoverEnded { key } => {
                if let Some(slot) = parts.get(&Some(key))
                    && let Some(branch) = slot.live()
                {
                    branch.end_prompt_handover();
                }
            }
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
            ClaimProgress::CheckedTakeover {
                claimant,
                fingerprint,
                status,
            } => {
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
                        parts,
                        &lists,
                        claimant,
                        fingerprint,
                        status,
                    );
                }
            }
        }
        ClaimProgressOutcome { refused, install }
    }

    /// Whether a waiting batch of `key` belongs to the abandoned lookup, claim, handover, or
    /// catalog read named by `refused`.
    pub(super) fn refuses_waiting(
        &self,
        parts: &ProcessorParts,
        refused: &RefusedWaiting,
        key: &Option<BranchKey>,
    ) -> bool {
        match refused.scope {
            RefusedWaitingScope::Branch(fingerprint) => key
                .as_ref()
                .is_some_and(|branch| branch.fingerprint() == fingerprint),
            RefusedWaitingScope::Catalog => {
                let Some(concrete) = key else {
                    return false;
                };
                self.transition.may_lie_elsewhere(key)
                    && !parts.contains_key(key)
                    && !self.claimant.is_parked(concrete)
                    && self.claimant.claim_holder(concrete).is_none()
                    && self.held_nowhere.as_ref() != Some(concrete)
            }
        }
    }

    /// Names the abandoned wait `scope` for `inputs`, whose batches wait in the unit's relays for
    /// another unit, to refuse for `reason`. A source that still waits for the acknowledgement of
    /// a record sends it again. What this unit has of their keys stays as it is.
    fn refuse_waiting(
        &self,
        domain: &DomainName,
        inputs: VecDeque<InputWaits>,
        scope: RefusedWaitingScope,
        reason: &'static str,
    ) -> Option<RefusedWaiting> {
        self.publish();
        if inputs.is_empty() {
            return None;
        }
        debug!(
            domain = domain.as_str(),
            processor = self.entity.identifier.as_str(),
            keys = inputs.len(),
            reason,
            "a processor unit refuses the input that waited in its relays for another unit"
        );
        Some(RefusedWaiting { scope, reason })
    }

    /// Takes up where the units with the `copies` of `key` are. Input of a key whose branch lies
    /// here but goes on in another unit waits until that unit has taken the branch over.
    fn key_located(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        parts: &mut ProcessorParts,
        key: BranchKey,
        copies: Option<LocatedKey>,
        offer: Option<TakenOffer>,
    ) -> ClaimProgressOutcome {
        if copies
            .as_ref()
            .is_some_and(|copies| copies.holder == self.transition.unit)
            && let Some(copy) = self.copy_for_another(context, parts, &key)
        {
            self.hand_over(context, key, copy, offer);
            return ClaimProgressOutcome {
                refused: None,
                install: None,
            };
        }
        self.settle_located(context, template, parts, key, copies, offer)
    }

    /// Settles where the units with the `copies` of `key` are, as [`Self::locate`] does, unless
    /// this unit released the newest copy itself: that branch resumes first, from the install this
    /// returns, and [`Self::finish_install`] settles the location then.
    fn settle_located(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        parts: &mut ProcessorParts,
        key: BranchKey,
        copies: Option<LocatedKey>,
        offer: Option<TakenOffer>,
    ) -> ClaimProgressOutcome {
        if let Some(copies) = &copies
            && copies.holder == self.transition.unit
            && let Some(slot) = parts.get(&Some(key.clone()))
            && let ProcessorBranchSlot::Released(retained) = slot.as_ref()
        {
            // The retained branch resumes before the key's location settles: the task builds it and
            // settles the location once it is installed.
            let opens = current_guest_state(
                context,
                template,
                &Some(key.clone()),
                retained.incarnation,
                retained.wasm_generation,
            );
            return ClaimProgressOutcome {
                refused: None,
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
        self.locate(context, template, parts, key, copies, offer);
        ClaimProgressOutcome {
            refused: None,
            install: None,
        }
    }

    /// Settles the claim of `key`, whose branch runs here, now that a stored lifecycle names it,
    /// which the unit's does from revision `since` on. The units with its `copies` are asked to
    /// forget it once this unit's replicas have it too. The key's input runs here without waiting
    /// for that.
    fn settle_claim(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        key: BranchKey,
        since: u64,
        incarnation: Option<u64>,
        copies: LocatedKey,
    ) {
        self.claimant.installed_claim_settled(&key);
        self.holdings.claimed_one();
        self.publish();
        let awaited_by = ForgetAwaitedBy::after_claim(self.holder_waits);
        self.spawn_forgets(runtime, domain, key, since, incarnation, copies, awaited_by);
        if self.claimant.waiting() == 0 {
            self.holder_waits = false;
        }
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
        parts: &mut ProcessorParts,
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
        let read = parts.read();
        for held in read.held(parts.node()) {
            let branch = &held.key;
            let slot = &held.slot;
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
            match lists.find(branch, held.incarnation) {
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
        let since = Self::next_lifecycle(parts);
        let stored = self.lifecycle.await_claim(since);
        self.spawn_owed_forgets(runtime, domain, owed, since, stored);
    }

    /// Whether the claim of `key` installed its branch here, so only a stored lifecycle that names
    /// it is missing. A key that is still located or claimed is held elsewhere, or is held here
    /// from before its location was confirmed.
    fn has_installed(&self, parts: &ProcessorParts, key: &BranchKey) -> bool {
        is_installed(&self.holdings, parts, key)
    }

    /// Whether a claim installed its key's branch and still waits for a stored lifecycle.
    pub(super) fn awaits_stored_lifecycle(&self, parts: &ProcessorParts) -> bool {
        self.claimant
            .claims_any(|key| self.has_installed(parts, key))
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
        parts: &ProcessorParts,
        key: &BranchKey,
    ) -> bool {
        match runtime.transition_branch_incarnation(domain, &self.transition, key) {
            Ok(Some(named)) => parts.incarnation_of(&Some(key.clone())) == Some(named),
            Ok(None) | Err(_) => false,
        }
    }

    /// Settles the claims that installed their keys' branches, for a unit that ends once its stored
    /// lifecycle names them, and lets each of those branches read what waits for it in `relays`.
    ///
    /// The unit asks its partition's owner nothing as it ends, so it settles only the claims whose
    /// branches this node's table names. The others end as the claims still in flight do: their
    /// input stays in the relays, and their holders keep their keys. A holder also keeps a key that
    /// no input waited for, and a settled one that the unit's replicas have not confirmed yet, since
    /// the unit waits for none of them as it ends. Whoever runs the unit next finds that copy, and
    /// any older one in a third unit.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit settles its installed claims once as it ends"
        )
    )]
    pub(super) fn settle_installed(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        parts: &ProcessorParts,
        relays: &UnitRelays,
    ) {
        self.settle_unawaited(runtime, domain, parts);
        let since = parts.version();
        while let Some(CatalogedKey { key, holder }) = self.claimant.end_claim() {
            if self.has_installed(parts, &key) && self.table_names(runtime, domain, parts, &key) {
                let branch = Some(key.clone());
                let copies = LocatedKey::only_in(holder);
                let incarnation = parts.incarnation_of(&branch);
                self.settle_claim(runtime, domain, key, since, incarnation, copies);
                relays.let_read_at_unit_end(parts, &branch);
            }
        }
    }

    /// Resolve where `key` lies now that the units with its `copies` are known: it goes on or begins
    /// here, or this unit claims the newest copy from the unit that has it. The older copies stay
    /// until this unit and its replicas have the newest one.
    fn locate(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        parts: &mut ProcessorParts,
        key: BranchKey,
        copies: Option<LocatedKey>,
        offer: Option<TakenOffer>,
    ) {
        let runtime = &context.runtime_handle;
        let domain = &context.domain;
        let here = self.transition.unit;
        let own = OwnCopy::of(&key, parts);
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
        match self.claimant.located(key, holder) {
            CatalogResolution::Begin { key, inputs } => {
                if self.confirms_located(&key, &inputs) {
                    self.holdings.confirmed_here(&Some(key.clone()));
                }
                if !inputs.is_empty() {
                    self.held_nowhere = Some(key.clone());
                }
                self.spawn_outdated_forgets(runtime, domain, parts, key, outdated);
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
    }

    /// Install the branch `install` asked for, from what its build produced, and take up what the
    /// install was for. The location of a key whose retained branch resumed here settles at once.
    /// The claim that brought a key's state waits until a stored lifecycle names the key, and so does
    /// the key's input: a crash before that brings the unit back without the key, which is then
    /// claimed again, so nothing of the key may have run here.
    ///
    /// A build that failed installs nothing and is not taken again: it fails the same way however
    /// often it runs, and the key's input stays in the relays.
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
        parts: &mut ProcessorParts,
        install: ClaimedBranchInstall,
        built: ClaimedBranchBuild,
    ) {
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
                let still_released = match parts.get(&Some(key.clone())) {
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
                    self.locate(context, template, parts, key, copies, offer);
                    return;
                }
                match built {
                    Ok(prepared) => {
                        let claimed_in = parts.claimed_in_of(&Some(key.clone()));
                        install_built_branch(
                            context,
                            template,
                            parts,
                            &key,
                            InstalledBranchMetadata {
                                incarnation,
                                last_activity,
                                claimed_in,
                            },
                            prepared,
                        );
                        self.locate(context, template, parts, key, copies, offer);
                    }
                    Err(error) => {
                        let error = error.change_context(PartitionClaimError::Restore {
                            branch: BranchScope::from(&Some(key.clone())),
                        });
                        error!(
                            error = %format_args!("{error:#}"),
                            "a retained branch could not resume after origin confirmation; the \
                             key's input stays in the relays"
                        );
                    }
                }
            }
            InstallSettlement::Claimed { origin, copies } => match built {
                Ok(prepared) => {
                    install_built_branch(
                        context,
                        template,
                        parts,
                        &key,
                        InstalledBranchMetadata {
                            incarnation,
                            last_activity,
                            claimed_in: key.inherited_origin().map(|origin| origin.epoch),
                        },
                        prepared.claimed_from(origin),
                    );
                    self.claimant.claim_installed(&key);
                    self.holdings.confirmed_here(&Some(key.clone()));
                    self.publish();
                    self.named_since = parts.version();
                    if self.claimant.is_parked(&key) {
                        self.spawn_recorded(key, self.named_since, Some(incarnation), copies);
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
                        "claimed branch could not be restored; the key's input stays in the relays"
                    );
                }
            },
        }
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
    /// evicted it. That looks at every key the unit holds outside its partition, and each step a
    /// claimant asks for ends with it. So while something waits for a stored lifecycle, this leaves
    /// it to [`Self::observe_stored_lifecycle`], which looks once for all of them when the newest is
    /// stored. A forgotten key has left before, and stays published apart from these until the
    /// unit's replicas confirm its removal.
    pub(super) fn retain_held(&mut self, parts: &ProcessorParts) {
        if self.lifecycle.is_awaited() {
            return;
        }
        if self
            .holdings
            .retain(|key| parts.contains_key(&Some(key.clone())))
        {
            self.publish();
        }
    }
}

/// Whether a unit whose parts are `parts` has the branch of `key`, and nothing about the key's
/// location is left to confirm in `holdings`.
fn is_installed(holdings: &HoldingsTracker, parts: &ProcessorParts, key: &BranchKey) -> bool {
    let key = Some(key.clone());
    parts.contains_key(&key) && !holdings.needs_confirmation(&key)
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

/// Lifecycle metadata recorded when starting an installed processor branch.
struct InstalledBranchMetadata {
    incarnation: u64,
    last_activity: Timestamp,
    claimed_in: Option<PartitionEpochNumber>,
}

/// Start the branch an install attempt built for `key` and record it in `parts` under the
/// lifetime its holder handed over, which changes the unit's lifecycle.
fn install_built_branch(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    parts: &mut ProcessorParts,
    key: &BranchKey,
    metadata: InstalledBranchMetadata,
    mut prepared: PreparedProcessorBranch,
) {
    let InstalledBranchMetadata {
        incarnation,
        last_activity,
        claimed_in,
    } = metadata;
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
    // The claimed branch is a lifecycle change of this unit, so every lifecycle stored from this
    // revision on names it.
    parts.install_changed_claimed(
        &branch,
        incarnation,
        last_activity,
        claimed_in,
        ProcessorBranchSlot::Live(Box::new(task)),
    );
    context.runtime_handle.observe_branch_created(
        &context.domain,
        template.parametrizer.as_ref(),
        &branch,
    );
}

/// What one claim task's progress asks of its processor task.
pub(super) struct ClaimProgressOutcome {
    /// Keys whose waiting batches in the relays must be refused because their claim or handover
    /// ended without a branch.
    pub(super) refused: Option<RefusedWaiting>,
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
                crate::runtime::BranchWasmGeneration::Recorded,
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
    /// Whether the unit with `parts` has a copy of `key`.
    fn of(key: &BranchKey, parts: &ProcessorParts) -> Self {
        if parts.contains_key(&Some(key.clone())) {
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
    parts: &mut ProcessorParts,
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
        HolderStep::Forget { .. } => {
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
    let Some(slot) = parts.get(&request.key) else {
        return nothing_to_take(moves, parts, &request.key, request.step);
    };
    let stays = match slot.as_ref() {
        ProcessorBranchSlot::Changing { .. } => false,
        ProcessorBranchSlot::Live(_) if moves.is_replacing(&request.key) => false,
        _ => {
            let live = slot.live().is_some();
            moves.keeps_branch(
                context,
                parts,
                request.claimant,
                &request.key,
                live,
                request.step.kind(),
            )
        }
    };
    if stays {
        return nothing_to_take(moves, parts, &request.key, request.step);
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
                HolderStep::Forget {
                    confirmation,
                    reply,
                } => {
                    parts.remove(&request.key);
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
                        released.wasm_generation,
                    );
                    moves.clear_held_nowhere(&request.key);
                    reply.answer(Ok(moves.await_forgotten(parts, &request.key, confirmation)));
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
                | HolderStep::Forget { .. } => steps.takes_branch_step(),
            };
            if !takes_step {
                return behind_running_step(request, subject());
            }
            parts.replace_slot(&request.key, Arc::new(slot.changing()));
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
                HolderStep::Forget {
                    confirmation,
                    reply: response,
                } => {
                    context.runtime_handle.observe_branch_removed(
                        &context.domain,
                        template.parametrizer.as_ref(),
                        &branch.key,
                        None,
                    );
                    steps.start_branch_step(StepReach::Branches, async move {
                        forget_branch(&context, &template, &branch).await;
                        StepDone::Forgotten(Forgotten {
                            branch,
                            confirmation,
                            response,
                        })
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
    parts: &mut ProcessorParts,
    key: &Option<BranchKey>,
    step: HolderStep,
) -> HolderStepStart {
    match step {
        HolderStep::Release { reply, .. } => reply.answer(Ok(PartitionClaimOutcome::NotHeld)),
        HolderStep::Forget {
            confirmation,
            reply,
        } => reply.answer(Ok(moves.await_forgotten(parts, key, confirmation))),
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
        | HolderStep::Forget { .. } => HolderStepStart::Waits(request),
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
pub(super) fn finish_release(parts: &mut ProcessorParts, released: Released) {
    let Released {
        branch,
        asked_at,
        response,
        outcome,
    } = released;
    let answer = match outcome {
        Ok(released) => {
            let outcome = released.outcome();
            parts.replace_slot(
                &branch.key,
                Arc::new(ProcessorBranchSlot::Released(released)),
            );
            // The release is the slot's last activity. It does not start a TTL: the slot stays until
            // it is forgotten or no partition's table names the branch any more.
            parts.touch(&branch.key, asked_at);
            Ok(outcome)
        }
        Err(failure) => {
            parts.replace_slot(&branch.key, branch.slot);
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
    parts: &mut ProcessorParts,
    moves: Option<&mut ProcessorPartitionMoves>,
    forgotten: Forgotten,
) {
    let Forgotten {
        branch,
        confirmation,
        response,
    } = forgotten;
    parts.remove(&branch.key);
    context.runtime_handle.retire_moved_branch_state(
        &context.domain,
        template,
        &branch.key,
        branch.slot.wasm_generation(),
    );
    let answer = match moves {
        Some(moves) => {
            moves.clear_held_nowhere(&branch.key);
            Ok(moves.await_forgotten(parts, &branch.key, confirmation))
        }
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
    let rested_for_release =
        template.owner.node.kind.starts_results_in_time() && !task.is_resting();
    if rested_for_release {
        task.set_resting(true);
    }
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
        if rested_for_release {
            task.set_resting(false);
        }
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
    let checkpoints =
        describe_released_checkpoints(context, template, key, handoff.wasm_generation).await?;
    Ok(ReleasedProcessorBranch {
        last_activity: handoff.restored_at,
        incarnation: handoff.incarnation,
        wasm_generation: handoff.wasm_generation,
        checkpoints,
        claimed_copy: handoff.claimed_copy,
        start,
    })
}
