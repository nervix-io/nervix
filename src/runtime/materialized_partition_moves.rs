//! A materialized relay unit's part in moving branch keys between units while its parametrizer's
//! partition count changes.
//!
//! Layer: data plane.
//!
//! - **Owns.** A holder's release of one key's row and its forget of several; a claimant unit's
//!   catalog reads, parked batches and row claims; which batches wait until another unit has taken
//!   their key's row over; the tasks that read catalogs, claim and forget rows; which revision of
//!   the unit's state its replicas must have before other units may forget a row it took over, and
//!   in which order they do; when a forget is confirmed; the form a released row travels in; and
//!   the unit's published holdings.
//! - **Depends on.** The unit's replicated materialized state with the revisions this node has
//!   stored of it and offered its replicas, the wait for a stored one, the offer of one to the
//!   replicas, the forget that waits until the replicas have one, the branch tables the partitions
//!   publish, the unit's branch registry, the Arrow body codec, the interconnect claim exchange,
//!   the unit's partition transition and whether this node's capture holds the domain.
//! - **Must not know.** Plexus text, transaction planning, consensus, or when a transition retires.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a row moves between units once per claim, and a unit's holdings change only \
                  when a row it holds outside its partition is forgotten, expires or is evicted, \
                  or when a key's first batch parks or its parked batches are released"
    )
)]

use std::collections::VecDeque;

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_branches::ClaimOrigin;
use nervix_execution::MemoryClass;
use nervix_interconnect::{
    PartitionCatalogKey, PartitionClaimOutcome, PartitionClaimSubject, PartitionReleaseTime,
    ReleasedKey, ReleasedRow, RemoteOperationFailure, RemoteOperationSubject,
};
use nervix_models::{
    DomainName, DomainNodeRef, DomainNodeUnitRef, HolderStart, InheritedCopyStanding, NodeRef,
    PartitionEpochNumber, Unit,
};
use nervix_primitives::sync::{Arc, CancellationToken, DropGuard, StdArc, mpsc, oneshot, watch};
use nervix_recovery::NoReceiver as _;
use tracing::{debug, error};

use super::{
    BranchKey, BranchScope, DomainClockLifecycle, MaterializedRelayStateOriginator,
    MaterializedRelayStateRead, NodeQuiesceWorkGuard, OwnershipHandoffFreezeWatch,
    RelayInteractionCommand, RelayRecordBatch, Runtime,
    lost_owners::LOST_OWNER_REFUSAL,
    materialized_state::{PublishedMaterializedRow, RecordMove, SaveProgress},
    parametrizer_partition::{
        PartitionClaimStep,
        copy_home::{HeldCopy, UsedBranch},
    },
    partition_claims::{
        CatalogResolution, CatalogedKey, ClaimAdmission, ClaimStart, ForgetAwaitedBy, ForgetPage,
        ForgetPages, LocatedKey, PartitionClaimError, PartitionClaimant, ReadCatalog,
        UnitPartitionTransition,
    },
    partition_holdings::{ForgetAdmission, HolderReply, HoldingsTracker, ask_holder},
    partition_key_handover::{DemandedKey, EndedHandover, KeyHandovers},
    partition_key_offers::{HeldBranchQuestion, OfferedKey, PartitionKeyOffers},
    state_change::records::RecordsChange,
    state_replication::{HeldBy, TakenOver},
    stored_revision::{StoredRevision, StoredRevisions},
};
use crate::runtime_schema::{RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow};

mod offered_rows;
mod row_handover;

use offered_rows::AcceptedRowOffer;

/// What a materialized relay unit's state task is asked while its parametrizer moves keys, and by a
/// statement that changes the records it keeps.
pub(super) enum RelayStateCommand {
    /// A claimant asks this unit, which may hold rows outside their partition, to release one of
    /// them or to forget some.
    PartitionKey(RowHolderRequest),
    /// A forget's saved removal reached this unit's replicas; release its pending publication.
    ForgetReplicated {
        epoch: PartitionEpochNumber,
        revision: u64,
        held: HeldBy,
        response: oneshot::Sender<bool>,
    },
    /// A claim task this unit started reports its progress.
    PartitionClaim(RowClaimProgress),
    /// The holder of a row that belongs to this unit now waits until this unit took it over.
    PartitionDemand(DemandedKey),
    /// The offering task asks where a row this unit holds belongs.
    PartitionOfHeldRow(HeldBranchQuestion),
    /// A holder offers a row of a key that is in use, independently of a write to this relay.
    PartitionOffer(OfferedKey),
    /// The partition transition of the relay's parametrizer retired: every row lies in its
    /// partition, so the unit stops claiming rows and applies the batches it parked.
    TransitionRetired,
    /// A statement changes the records the unit keeps.
    ChangeRecords(RecordsChange),
}

impl RelayInteractionCommand for RelayStateCommand {}

/// A command for the unit that holds the rows a claimant took over or takes over.
pub(super) struct RowHolderRequest {
    /// The epoch the claimant claims in; a holder in another epoch is not ready for it.
    pub(super) epoch: PartitionEpochNumber,
    /// The partition unit asking for the rows.
    pub(super) claimant: Unit,
    pub(super) step: RowHolderStep,
}

/// What a holder is asked to do with rows it holds, and where it answers.
pub(super) enum RowHolderStep {
    /// Hand out the key's row as it is now, for the claimant's request to encode.
    CaptureRelease {
        key: Option<BranchKey>,
        reply: HolderReply<Option<RowRelease>>,
    },
    /// Check that the captured row is still the key's newest.
    ConfirmRelease {
        key: Option<BranchKey>,
        capture: RowRelease,
        reply: HolderReply<ReleaseConfirmation>,
    },
    /// Delete the rows of `keys`. The holder answers with the wait for a stored revision of its
    /// state without them, and whoever asked confirms the forget only once that wait ended.
    Forget {
        keys: Vec<PartitionCatalogKey>,
        confirmation: nervix_interconnect::PartitionForgetConfirmation,
        reply: HolderReply<StoredRevision>,
    },
}

impl RowHolderRequest {
    /// Refuses the step, whichever it is.
    pub(super) fn reject(self, failure: RemoteOperationFailure) {
        match self.step {
            RowHolderStep::CaptureRelease { reply, .. } => reply.answer(Err(failure)),
            RowHolderStep::ConfirmRelease { reply, .. } => reply.answer(Err(failure)),
            RowHolderStep::Forget { reply, .. } => reply.answer(Err(failure)),
        }
    }
}

/// A published row captured for one release request, with the transition's lifetime.
pub(super) struct RowRelease {
    row: PublishedMaterializedRow,
    lifetime: CancellationToken,
}

pub(super) enum ReleaseConfirmation {
    /// The captured row is the key's current one, and the named start of the unit's part in the
    /// transition gave it away.
    Released(HolderStart),
    NotHeld,
    Replaced(RowRelease),
}

/// What a row claim task reports back to its claimant unit's state task.
pub(super) enum RowClaimProgress {
    /// The units that have copies of the row of `key`, or why they could not be found.
    Located {
        key: BranchKey,
        result: error_stack::Result<Option<LocatedKey>, PartitionClaimError>,
    },
    /// The catalog every peer unit answered, or why a peer did not answer.
    CatalogRead(error_stack::Result<ReadCatalog, PartitionClaimError>),
    /// The claim of `key` took the newest of its `copies`, found that its holder has it no more, or
    /// failed.
    Claimed {
        key: BranchKey,
        copies: LocatedKey,
        result: error_stack::Result<Option<TakenRow>, PartitionClaimError>,
    },
    /// The holder of `page` confirmed that it forgot the rows of the page's keys, or why it did
    /// not.
    Forgotten {
        page: ForgetPage,
        result: error_stack::Result<(), PartitionClaimError>,
    },
    /// The wait of a key for the unit that the key's row belongs to ended.
    HandedOver(EndedHandover),
}

impl RowClaimProgress {
    /// Whether this report brings a claimed row into its unit, after which the row's holder is told
    /// to forget it.
    pub(super) fn installs_claimed_row(&self) -> bool {
        match self {
            Self::Claimed {
                result: Ok(Some(_)),
                ..
            } => true,
            Self::Claimed { .. }
            | Self::Located { .. }
            | Self::CatalogRead(_)
            | Self::Forgotten { .. }
            | Self::HandedOver(_) => false,
        }
    }

    /// Whether what this reports on was given up, because the owner of a unit that has to take part
    /// is lost or this unit was taken from its node. A row that was waited for can still lie with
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
            | Self::CatalogRead(_) => false,
        }
    }
}

/// A batch that waits for its key's row to be claimed, with the quiesce work it holds, so a drain
/// waits for the claim too.
pub(super) struct ParkedRowBatch {
    pub(super) batch: RelayRecordBatch,
    pub(super) work: Option<NodeQuiesceWorkGuard>,
}

impl ParkedRowBatch {
    /// Refuses every row of the batch for `reason`. The relay hands its rows to their state without a
    /// share of their acknowledgements, so nobody sends them again for it: the relay keeps the row
    /// it had of the key.
    pub(super) fn refuse(self, reason: &str) {
        for ack in self.batch.acks.iter() {
            ack.no_ack(reason);
        }
        drop(self.work);
    }
}

/// What a batch does next once its unit's moves saw it.
pub(super) enum RowAdmission {
    /// Apply the batch now.
    Apply(ParkedRowBatch),
    /// The batch waits for its key's row.
    Parked,
}

/// A row its holder released, taken as a row of the relay's schema.
pub(super) struct TakenRow {
    pub(super) row: RuntimeRow,
    /// The start of the holder's part in the transition that released the row.
    pub(super) start: HolderStart,
}

/// A row claimed from its holder, to install before anything else of its key.
pub(super) struct ClaimedRow {
    pub(super) key: BranchKey,
    /// The units that have the row. The holder of the newest one released it.
    pub(super) copies: LocatedKey,
    /// The start of the holder's part in the transition that released the row.
    pub(super) start: HolderStart,
    pub(super) row: RuntimeRow,
}

impl ClaimedRow {
    pub(super) fn origin(&self) -> ClaimOrigin {
        ClaimOrigin {
            holder: self.copies.holder,
            start: self.start,
        }
    }
}

/// A key of which this unit has the newest row itself, while other units have older ones.
pub(super) struct NewestRow {
    pub(super) key: BranchKey,
    /// The units that have a row of the key, this one first.
    pub(super) copies: LocatedKey,
}

/// What one claim task's progress settled: the row to install first, when one was claimed, the
/// keys whose rows a holder no longer keeps, the batches it released, in arrival order, and the key
/// whose older rows elsewhere have to go once those batches are applied.
#[derive(Default)]
pub(super) struct SettledRows {
    pub(super) claimed: Option<ClaimedRow>,
    pub(super) forgotten: Option<ForgetPage>,
    pub(super) batches: Vec<ParkedRowBatch>,
    pub(super) newest: Option<NewestRow>,
}

/// A row this unit took over, or found to be the newest, while other units have copies of it.
///
/// Those stay until this unit's replicas have a revision of its state that holds the row, which
/// this node has stored by then, so the loss of any one server leaves the row on another. The
/// revision can be stored earlier, in a save that a forget of other rows asked for and the replicas
/// are not told of. The row does not count as safe here on the strength of that.
struct UnofferedClaim {
    key: BranchKey,
    copies: LocatedKey,
    revision: u64,
    /// An offer without waiting input holds its slot until the holder's forget ends.
    offer_end: Option<DropGuard>,
}

/// The materialized relay unit whose keys move, as its state task knows it.
pub(super) struct MovingRelayUnit {
    pub(super) domain: DomainName,
    /// The relay, as the entity whose units the keys move between.
    pub(super) entity: NodeRef,
    /// The relay's schema, which every row claimed into the unit must have.
    pub(super) schema: StdArc<arrow_schema::Schema>,
    pub(super) transition: UnitPartitionTransition,
    /// Announces every raise of what this node stored of the unit's rows and offered their
    /// replicas. A node without a state store saves none.
    pub(super) saves: Option<watch::Receiver<SaveProgress>>,
}

/// A materialized relay unit's moves while its parametrizer is in a partition transition.
///
/// A unit of the current count claims the rows its catalog names or that holders offer once their
/// keys are in use. A materialized row is read far more often than it is written, so waiting for a
/// write can hold the transition open. A unit starts such claims only when its claim bound allows.
///
/// A backup that paused the domain copies its nodes one beside the other. So a row this unit takes
/// over once its node began to copy can miss that copy, and must be in the copy of its holder.
/// Until the domain runs again, the unit has no row forgotten and starts only the claims its
/// batches wait for.
pub(super) struct MaterializedPartitionMoves {
    transition: UnitPartitionTransition,
    domain: DomainName,
    entity: NodeRef,
    /// The relay's schema, which every row claimed into this unit must have.
    schema: StdArc<arrow_schema::Schema>,
    claimant: PartitionClaimant<ParkedRowBatch>,
    /// Whether this unit is one of the current count's, and so claims the rows its catalog names.
    claims_catalog: bool,
    /// The cataloged rows waiting for room among the claims in flight.
    queued: VecDeque<CatalogedKey>,
    /// How many claims may be in flight at once.
    claims_bound: usize,
    holdings: HoldingsTracker,
    offers: Option<PartitionKeyOffers>,
    accepted_offer: Option<AcceptedRowOffer>,
    /// Whether the unit still owes the forget of a row it took through a background offer.
    offer_forget: Option<CancellationToken>,
    /// Refuses the forgets that come while a planned move has the unit frozen.
    forgets: ForgetAdmission,
    /// The rows claimed into this unit, in the order they were installed, while its replicas were
    /// not offered them.
    unoffered: Vec<UnofferedClaim>,
    /// Whether the holder of a row this unit takes over keeps input of the row's key waiting. Its
    /// replicas are then offered each claimed row at once, until no claim is under way any more.
    holder_waits: bool,
    /// What the waits for keys whose rows belong to other units share.
    handovers: Arc<KeyHandovers>,
    /// The stored revisions the forgets of rows this unit gave away wait for.
    stored: StoredRevisions,
    /// Announces every raise of what this node stored of the unit's rows and offered their replicas.
    /// A node without a state store saves none, so nothing waits for a save there.
    saves: Option<watch::Receiver<SaveProgress>>,
    /// The domain's lifecycle on this node. A domain this node does not have is held by no capture.
    clock: Option<DomainClockLifecycle>,
    /// Whether the unit left a claim to start or a row to have forgotten since it last went on,
    /// because this node's capture held the domain. It goes on once the hold has ended.
    held_back: bool,
    /// The state task's own command channel, which claim tasks report their progress through.
    commands: mpsc::Sender<RelayStateCommand>,
    /// Requests borrow this lifetime so their encoders stop with the holding unit's moves, and so
    /// do a claimed row that waits for the end of the unit's ownership freeze and a forget that
    /// waits for its domain to run.
    releases: CancellationToken,
    _releases_end: DropGuard,
}

impl MaterializedPartitionMoves {
    pub(super) fn epoch(&self) -> PartitionEpochNumber {
        self.transition.epoch
    }

    /// The partition transition these moves belong to.
    pub(super) fn transition(&self) -> &UnitPartitionTransition {
        &self.transition
    }

    /// Begins the moves of `moving`, which holds rows for `held`, publishing the keys it holds
    /// outside their partition. `capacity` bounds the batches it parks.
    pub(super) fn begin<'a>(
        runtime: &Runtime,
        moving: MovingRelayUnit,
        held: impl IntoIterator<Item = (&'a Option<BranchKey>, InheritedCopyStanding)>,
        commands: mpsc::Sender<RelayStateCommand>,
        capacity: usize,
    ) -> Self {
        let MovingRelayUnit {
            domain,
            entity,
            schema,
            transition,
            saves,
        } = moving;
        let unit = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), entity.kind, entity.identifier.clone()),
            transition.unit,
        );
        let forgets = ForgetAdmission::of(runtime, unit.clone());
        let holdings = HoldingsTracker::begin(
            runtime,
            unit,
            &transition,
            held.into_iter()
                .map(|(key, standing)| (key.clone(), standing)),
        );
        let offers = (transition.current.is_inherited() && holdings.holds_misplaced()).then(|| {
            PartitionKeyOffers::begin(runtime, &domain, entity.clone(), transition.clone(), None)
        });
        let claims_catalog = transition.is_current_unit() && !transition.needs_key_lookup();
        let claimant = PartitionClaimant::for_transition(capacity, &transition);
        let handovers = KeyHandovers::of(domain.clone(), entity.clone(), transition.clone());
        let clock = runtime.domain_clock_lifecycle(&domain).ok();
        let releases = CancellationToken::new();
        let releases_end = releases.clone().drop_guard();
        let mut moves = Self {
            transition,
            domain,
            entity,
            schema,
            claimant,
            claims_catalog,
            queued: VecDeque::new(),
            claims_bound: capacity.max(1),
            holdings,
            offers,
            accepted_offer: None,
            offer_forget: None,
            forgets,
            unoffered: Vec::new(),
            holder_waits: false,
            handovers,
            stored: StoredRevisions::new(),
            saves,
            clock,
            held_back: false,
            commands,
            releases,
            _releases_end: releases_end,
        };
        if moves.claims_catalog && moves.claimant.start_catalog_read() {
            moves.spawn_catalog_read(runtime);
        }
        moves
    }

    /// After a scan, the holder can offer a row whose key is named in the current epoch.
    pub(super) fn offer_after_scan(&self) {
        if self.holdings.holds_misplaced()
            && let Some(offers) = &self.offers
        {
            offers.offer_after_scan();
        }
    }

    /// Whether this node's capture holds the domain, for a step the unit leaves undone then. The
    /// hold can end between two such steps, so only [`Self::go_on`] takes the mark back.
    fn is_held_back(&mut self) -> bool {
        let held = self
            .clock
            .as_ref()
            .is_some_and(DomainClockLifecycle::is_held_for_capture);
        if held {
            self.held_back = true;
        }
        held
    }

    /// Starts the claims of queued cataloged rows while the claims in flight leave room and nothing
    /// holds the unit back.
    fn claim_queued(&mut self, runtime: &Runtime) {
        if self.queued.is_empty() || self.is_held_back() {
            return;
        }
        while self.claimant.claiming() < self.claims_bound {
            let Some(next) = self.queued.pop_front() else {
                return;
            };
            // A row a batch already claims, or whose claim settled, is not claimed again.
            if self.claimant.begin_claim(&next.key, next.holder) {
                self.spawn_claim(runtime, next.key, LocatedKey::only_in(next.holder));
            }
        }
    }

    /// Whether the unit holds as many parked batches as its bound allows, so it takes no more.
    pub(super) fn is_full(&self) -> bool {
        self.claimant.is_full()
    }

    /// Which start of the unit's part in the transition these moves are.
    pub(super) fn start(&self) -> HolderStart {
        self.holdings.start()
    }

    /// Whether the unit is finding or claiming `key`, so where the key's row is settles soon.
    pub(super) fn is_moving(&self, key: &BranchKey) -> bool {
        self.claimant.is_moving(key)
    }

    /// Whether the row this unit has for `key` is its own, whatever other units have for the key.
    pub(super) fn owns(&self, key: &Option<BranchKey>) -> bool {
        self.holdings.owns(&self.transition, key)
    }

    /// Whether the row this unit keeps for `key` in `state` is another unit's by now: this unit
    /// released it and keeps it only until that unit and its replicas stored theirs. A unit that was
    /// confirmed as the key's own since then keeps the row for itself.
    pub(super) fn gave_away(
        &self,
        state: &MaterializedRelayStateOriginator,
        key: &Option<BranchKey>,
    ) -> bool {
        state.record_move(key) == Some(RecordMove::Released)
            && self.holdings.needs_confirmation(key)
    }

    fn publish(&self) {
        self.holdings
            .publish(self.claimant.claiming(), self.claimant.waiting());
    }

    /// Asks for the row of `key`, of which another unit may keep a copy, without a batch of the
    /// key: a statement changes the row where the current count places it, and only once no other
    /// copy can be read, or the row's holder keeps input of the key waiting. The key then moves
    /// until its row is installed here or known to be held nowhere else.
    pub(super) fn demand(&mut self, runtime: &Runtime, key: &BranchKey) {
        if let Some(start) = self.claimant.demand(key.clone()) {
            self.pursue(runtime, key.clone(), start);
            self.publish();
        }
    }

    /// Starts the work that settles where the row of `key` lies.
    fn pursue(&self, runtime: &Runtime, key: BranchKey, start: ClaimStart) {
        match start {
            ClaimStart::Nothing => {}
            ClaimStart::Locate => self.spawn_locate(runtime, key),
            ClaimStart::CatalogRead => self.spawn_catalog_read(runtime),
            ClaimStart::Claim { holder } => {
                self.spawn_claim(runtime, key, LocatedKey::only_in(holder));
            }
        }
    }

    fn subject(&self, holder: Unit) -> PartitionClaimSubject {
        PartitionClaimSubject {
            domain: self.domain.clone(),
            entity: self.entity.clone(),
            epoch: self.transition.epoch,
            holder,
            claimant: self.transition.unit,
        }
    }

    /// Takes `batch` for a key this unit holds no row for, unless the key's row may lie in another
    /// unit: then the batch waits for the key's claim, which this starts when it is the first to
    /// wait. `held` says whether this unit holds the key's row.
    pub(super) fn admit(
        &mut self,
        runtime: &Runtime,
        held: bool,
        batch: ParkedRowBatch,
    ) -> RowAdmission {
        if held
            && (!self.transition.needs_key_lookup()
                || !self.holdings.needs_confirmation(&batch.batch.key))
        {
            if self.transition.needs_key_lookup() {
                self.holdings.confirmed_here(&batch.batch.key);
                self.publish();
            }
            return RowAdmission::Apply(batch);
        }
        let key = batch.batch.key.clone();
        let Some(concrete) = key.clone() else {
            return RowAdmission::Apply(batch);
        };
        if !self.claimant.is_parked(&concrete) && !self.transition.may_lie_elsewhere(&key) {
            return RowAdmission::Apply(batch);
        }
        // A key's first parked batch changes the keys the unit claims and the keys that wait for
        // it; a further batch of a key that already waits changes neither, so it publishes nothing.
        let first_wait = !self.claimant.is_parked(&concrete);
        match self.claimant.admit(concrete.clone(), batch) {
            ClaimAdmission::Begin(batch) => return RowAdmission::Apply(batch),
            ClaimAdmission::Parked { start } => self.pursue(runtime, concrete, start),
        }
        if first_wait {
            self.publish();
        }
        RowAdmission::Parked
    }

    fn spawn_locate(&self, runtime: &Runtime, key: BranchKey) {
        let runtime = runtime.clone();
        let domain = self.domain.clone();
        let entity = self.entity.clone();
        let transition = self.transition.clone();
        let commands = self.commands.clone();
        let ended = self.releases.clone();
        let offered = if let Some(offer) = &self.accepted_offer
            && offer.key == key
        {
            Some(UsedBranch {
                unit: transition.unit,
                incarnation: offer.incarnation,
            })
        } else {
            None
        };
        nervix_primitives::task::spawn(async move {
            let result = if let Some(branch) = offered {
                ended
                    .run_until_cancelled(std::pin::pin!(runtime.locate_offered_row(
                        &domain,
                        &entity,
                        &transition,
                        &key,
                        branch
                    )))
                    .await
            } else {
                runtime
                    .until_partition_step(&domain, &entity, &ended, || {
                        runtime.locate_partition_key(&domain, &entity, &transition, &key)
                    })
                    .await
            };
            let Some(result) = result else {
                return;
            };
            commands
                .send(RelayStateCommand::PartitionClaim(
                    RowClaimProgress::Located { key, result },
                ))
                .await
                .means_shutdown("materialized unit awaiting a demanded key location");
        });
    }

    fn spawn_catalog_read(&self, runtime: &Runtime) {
        let runtime = runtime.clone();
        let domain = self.domain.clone();
        let entity = self.entity.clone();
        let transition = self.transition.clone();
        let commands = self.commands.clone();
        let ended = self.releases.clone();
        nervix_primitives::task::spawn(async move {
            let Some(result) = runtime
                .until_partition_step(&domain, &entity, &ended, || {
                    runtime.read_partition_catalog(&domain, &entity, &transition)
                })
                .await
            else {
                return;
            };
            commands
                .send(RelayStateCommand::PartitionClaim(
                    RowClaimProgress::CatalogRead(result),
                ))
                .await
                .means_shutdown("materialized relay unit awaiting its partition catalog");
        });
    }

    /// Starts claiming the row of `key` from the unit with the newest of its `copies`.
    fn spawn_claim(&self, runtime: &Runtime, key: BranchKey, copies: LocatedKey) {
        let runtime = runtime.clone();
        let subject = self.subject(copies.holder);
        let transition = self.transition.clone();
        let schema = self.schema.clone();
        let commands = self.commands.clone();
        let ended = self.releases.clone();
        let is_offered = self.is_offered(&key);
        nervix_primitives::task::spawn(async move {
            let claim =
                || runtime.claim_materialized_row(&subject, &transition, schema.clone(), &key);
            let result = if is_offered {
                ended.run_until_cancelled(std::pin::pin!(claim())).await
            } else {
                runtime
                    .until_partition_step(&subject.domain, &subject.entity, &ended, claim)
                    .await
            };
            let Some(result) = result else {
                return;
            };
            commands
                .send(RelayStateCommand::PartitionClaim(
                    RowClaimProgress::Claimed {
                        key,
                        copies,
                        result,
                    },
                ))
                .await
                .means_shutdown("materialized relay unit awaiting a row claim");
        });
    }

    /// Has the holder of each of `pages`, one after another, forget the page's rows once this
    /// unit's replicas have them as `taken` says. A page that fails for good keeps the ones after
    /// it from being asked: where they name the same row, their copies of it are newer than the one
    /// that stays.
    fn spawn_forgets(
        &self,
        runtime: &Runtime,
        pages: Vec<ForgetPage>,
        taken: TakenOver,
        awaited_by: ForgetAwaitedBy,
        offer_end: Option<DropGuard>,
    ) {
        let runtime = runtime.clone();
        let claims = pages
            .into_iter()
            .map(|page| (self.subject(page.holder), page))
            .collect::<Vec<_>>();
        let commands = self.commands.clone();
        let ended = self.releases.clone();
        nervix_primitives::task::spawn(async move {
            let _offer_end = offer_end;
            for (subject, page) in claims {
                nervix_primitives::task::consume_budget().await;
                let Some(result) = runtime
                    .forget_claimed_keys(&subject, &page, &taken, awaited_by, &ended)
                    .await
                else {
                    return;
                };
                let failed = result.is_err();
                commands
                    .send(RelayStateCommand::PartitionClaim(
                        RowClaimProgress::Forgotten { page, result },
                    ))
                    .await
                    .means_shutdown("materialized relay unit awaiting a row forget");
                if failed {
                    return;
                }
            }
        });
    }

    /// Keeps `progress`, which brings a claimed row, until the unit that `freeze` watches is no
    /// longer frozen, and then reports it to the unit again.
    ///
    /// A planned move captures the rows of a frozen unit for its next owner. A row installed after
    /// that would stay behind with this owner, and its holder would be told to forget it. Until then
    /// the holder keeps the row, and when these moves end first, as they do once the move is
    /// complete, the next owner claims it anew.
    pub(super) fn install_once_thawed(
        &self,
        freeze: OwnershipHandoffFreezeWatch,
        progress: RowClaimProgress,
    ) {
        let commands = self.commands.clone();
        let wait = self
            .releases
            .child_token()
            .run_until_cancelled_owned(async move {
                freeze.thawed().await;
                commands
                    .send(RelayStateCommand::PartitionClaim(progress))
                    .await
                    .means_shutdown("materialized unit whose freeze ended before a row's install");
            });
        nervix_primitives::task::spawn(wait);
    }

    /// Publishes the unit's holdings again once it takes the forgets that a planned move, since
    /// given up, had it refuse: that publication is what their claimants wait for.
    pub(super) fn observe_freeze(&mut self, frozen: bool) {
        if self.forgets.reopened(frozen) {
            self.publish();
        }
    }

    /// Resolves when [`Self::go_on`] can do more than when the unit last looked: once this node's
    /// capture no longer holds the unit back, and on every raise of what this node saved of the
    /// unit's rows while something waits for that. A claimed row does, before its holder is asked
    /// to forget it, and a forget, before it is confirmed.
    ///
    /// A capture holds back only what this unit asks of others. The forgets that others asked it
    /// for are confirmed meanwhile.
    pub(super) async fn can_go_on(&mut self) {
        let awaits_save =
            self.stored.is_awaited() || (!self.held_back && !self.unoffered.is_empty());
        let hold = match &self.clock {
            Some(clock) if self.held_back => Some(clock),
            Some(_) | None => None,
        };
        let saves = match &mut self.saves {
            Some(saves) if awaits_save => Some(saves),
            Some(_) | None => None,
        };
        let hold_ended = async {
            match hold {
                Some(clock) => clock.capture_hold_ended().await,
                None => std::future::pending().await,
            }
        };
        let saved = async {
            match saves {
                Some(saves) => saves
                    .changed()
                    .await
                    .assured("the unit's state holds the sender of its saves"),
                None => std::future::pending().await,
            }
        };
        nervix_primitives::select! {
            // Either leads to the same pass over all the unit left undone, so a fixed order skips
            // nothing. A depth-first model check requires one.
            biased;
            () = hold_ended => {}
            () = saved => {}
        }
    }

    /// Goes on with what the unit left undone while it waited: starts the forgets of claimed rows,
    /// confirms the forgets of rows this node has stored as gone, and starts queued claims.
    pub(super) async fn go_on(&mut self, runtime: &Runtime, state: &MaterializedRelayStateRead) {
        self.held_back = false;
        self.saved(runtime, state).await;
        let claiming = self.claimant.claiming();
        self.claim_queued(runtime);
        if self.claimant.claiming() != claiming {
            self.publish();
        }
    }

    /// Takes note of how far this node has saved `state`. The holder of every claimed row the
    /// replicas were offered is to forget the row as soon as they have it, unless this node's
    /// capture holds the unit back, and every forget of rows this node has stored as gone is
    /// confirmed. The rows this unit forgot leave its published holdings together, once the newest
    /// of them is stored as gone.
    ///
    /// A node without a state store saves nothing. No row outlives its process there, so nothing
    /// waits.
    async fn saved(&mut self, runtime: &Runtime, state: &MaterializedRelayStateRead) {
        let saves = match &mut self.saves {
            Some(saves) => {
                // Marked as seen before the revisions are read, so a raise after this read wakes
                // the unit.
                saves.borrow_and_update();
                true
            }
            None => false,
        };
        let offered = if saves {
            state.offered_lsm()
        } else {
            Some(state.current_lsm())
        };
        if let Some(offered) = offered {
            self.forget_offered(runtime, state, offered).await;
        }
        let stored = if saves {
            state.persisted_lsm()
        } else {
            Some(state.current_lsm())
        };
        if let Some(stored) = stored {
            self.holdings.observe_stored(stored);
            self.stored.observe(stored);
        }
    }

    /// The replicas confirmed a stored revision without the rows this holder forgot.
    pub(super) fn confirm_forgotten(&mut self, revision: u64) {
        if self.holdings.observe_replicated(revision) {
            self.publish();
        }
    }

    /// Has the holders of every claimed row that the revision `offered` of `state` holds forget it
    /// once the replicas have it, unless this node's capture holds the unit back.
    async fn forget_offered(
        &mut self,
        runtime: &Runtime,
        state: &MaterializedRelayStateRead,
        offered: u64,
    ) {
        if self.unoffered.is_empty() || self.is_held_back() {
            return;
        }
        // The state's revision never goes back, so the rows installed first are offered first.
        let covered = self
            .unoffered
            .partition_point(|claim| claim.revision <= offered);
        let Some(newest) = self.unoffered[..covered].last() else {
            return;
        };
        let taken = TakenOver::within(state.placement().clone(), newest.revision);
        let later = self.unoffered.split_off(covered);
        let covered = std::mem::replace(&mut self.unoffered, later);
        let awaited_by = ForgetAwaitedBy::after_claim(self.holder_waits);
        let mut pages = ForgetPages::new(runtime.executor());
        for UnofferedClaim {
            key,
            copies,
            revision,
            offer_end,
        } in covered
        {
            nervix_primitives::task::consume_budget().await;
            // An unrelated key's input can wait in a holder while an offer finishes. It
            // must not make the offered row's holder forget before the replicas have that row.
            if let Some(end) = offer_end {
                let taken = TakenOver::within(state.placement().clone(), revision);
                let in_order = copies
                    .into_forget_order(self.transition.unit)
                    .into_iter()
                    .map(|holder| ForgetPage::of(&key, holder))
                    .collect();
                self.spawn_forgets(
                    runtime,
                    in_order,
                    taken,
                    ForgetAwaitedBy::Transition,
                    Some(end),
                );
                continue;
            }
            if copies.outdated.is_empty() {
                pages.add(&key, copies.holder);
                continue;
            }
            // Its copies go in a fixed order, so this row shares no request with others.
            let mut in_order = Vec::new();
            for holder in copies.into_forget_order(self.transition.unit) {
                in_order.push(ForgetPage::of(&key, holder));
            }
            self.spawn_forgets(runtime, in_order, taken.clone(), awaited_by, None);
        }
        for page in pages.into_pages() {
            self.spawn_forgets(runtime, vec![page], taken.clone(), awaited_by, None);
        }
        if self.unoffered.is_empty()
            && self.claimant.claiming() == 0
            && self.claimant.waiting() == 0
        {
            self.holder_waits = false;
        }
    }

    /// Records that the row in `claimed` is installed here at `revision`; the units it came from
    /// forget it once the unit's replicas have that revision and nothing holds the unit back. The
    /// state's next regular save offers it, or one asked for now while a holder keeps input waiting
    /// for that.
    pub(super) async fn installed(
        &mut self,
        runtime: &Runtime,
        state: &MaterializedRelayStateOriginator,
        claimed: ClaimedRow,
        revision: u64,
    ) {
        if self.transition.needs_key_lookup() {
            // The claimed row took the place of an older one that the unit held for another unit.
            self.holdings.confirmed_here(&Some(claimed.key.clone()));
        }
        self.holdings.claimed_one();
        self.publish();
        let ClaimedRow { key, copies, .. } = claimed;
        self.supersede(runtime, state, NewestRow { key, copies }, revision)
            .await;
    }

    /// Has the other units that have copies of the row in `newest`, which this unit's state holds
    /// at `revision`, forget them once the unit's replicas have that revision and nothing holds the
    /// unit back.
    pub(super) async fn supersede(
        &mut self,
        runtime: &Runtime,
        state: &MaterializedRelayStateOriginator,
        newest: NewestRow,
        revision: u64,
    ) {
        let NewestRow { key, copies } = newest;
        let offer = self.take_accepted_offer(&key);
        let offer_end = if let Some(offer) = &offer
            && !offer.demanded
        {
            Some(self.reserve_offer_forget())
        } else {
            None
        };
        let claim = UnofferedClaim {
            key,
            copies,
            revision,
            offer_end,
        };
        self.record_takeover(runtime, state, claim).await;
        if let Some(offer) = offer {
            offer.keep();
        }
    }

    /// Records which holders can forget a row after its revision is offered to the replicas.
    async fn record_takeover(
        &mut self,
        runtime: &Runtime,
        state: &MaterializedRelayStateOriginator,
        claim: UnofferedClaim,
    ) {
        let revision = claim.revision;
        self.offer_restored(runtime, state.read(), revision);
        self.unoffered.push(claim);
        if self.holder_waits {
            state.request_offer(revision);
        }
        self.saved(runtime, state.read()).await;
    }

    /// Offers this unit's replicas the state it was restored from, when that already holds a row
    /// claimed at `revision`.
    ///
    /// A unit that restarts claims every row again whose holder has not forgotten it, and one it
    /// had stored changes nothing now. The save that stored it may have been one that a forget
    /// asked for, which the crash kept from the replicas. And the unit no longer knows whether they
    /// have it, which they have to confirm before the row's holder forgets it. So they are offered
    /// it at once, because the state's next regular save can be long in coming. A replica that was
    /// offered the revision, or reported that it holds it, hears nothing.
    fn offer_restored(&self, runtime: &Runtime, state: &MaterializedRelayStateRead, revision: u64) {
        if runtime.inner.state_store.is_none() {
            return;
        }
        if let Some(offered) = state.offered_lsm()
            && revision <= offered
        {
            runtime.announce_checkpoint(state.placement(), state.replication(), offered);
        }
    }

    /// Refuses `batches`, which waited here for another unit, for `reason`. What this unit has of
    /// their keys stays as it is.
    fn refuse_waiting(
        &mut self,
        runtime: &Runtime,
        batches: VecDeque<ParkedRowBatch>,
        reason: &str,
    ) {
        debug!(
            domain = self.domain.as_str(),
            relay = self.entity.identifier.as_str(),
            batches = batches.len(),
            reason,
            "a materialized relay unit refuses the batches that waited in it for another unit"
        );
        for parked in batches {
            parked.refuse(reason);
        }
        self.claim_queued(runtime);
        self.publish();
    }

    /// Applies one claim task's progress to the moves of the unit that has `state`, returning what
    /// it settled for the state task to apply.
    pub(super) fn progress(
        &mut self,
        runtime: &Runtime,
        state: &MaterializedRelayStateRead,
        progress: RowClaimProgress,
    ) -> SettledRows {
        let mut settled = SettledRows::default();
        match progress {
            RowClaimProgress::Located {
                key,
                result: Ok(copies),
            } => {
                // Batches of a key whose row lies here but goes on in another unit wait until that
                // unit has taken the row over.
                if copies
                    .as_ref()
                    .is_some_and(|copies| copies.holder == self.transition.unit)
                    && let Some(copy) = self.copy_for_another(runtime, state, &key)
                {
                    self.hand_over(runtime, key, copy);
                } else {
                    self.locate(runtime, key, copies, &mut settled);
                    self.publish();
                }
            }
            RowClaimProgress::HandedOver(EndedHandover { key, end }) => match end.refusal() {
                None => {
                    let copies = Some(LocatedKey::only_in(self.transition.unit));
                    self.locate(runtime, key, copies, &mut settled);
                    self.publish();
                }
                Some(reason) => {
                    let batches = self.claimant.claim_abandoned(&key);
                    self.refuse_waiting(runtime, batches, reason);
                }
            },
            RowClaimProgress::Located {
                key,
                result: Err(error),
            }
            | RowClaimProgress::Claimed {
                key,
                result: Err(error),
                ..
            } if error.current_context().is_a_lost_owner() => {
                let offer = self.take_accepted_offer(&key);
                let batches = self.claimant.claim_abandoned(&key);
                self.refuse_waiting(runtime, batches, LOST_OWNER_REFUSAL);
                drop(offer);
            }
            RowClaimProgress::Located {
                key,
                result: Err(error),
            } => {
                if self.abandon_offer(runtime, &key) {
                    return settled;
                }
                // Nothing announces the end of the failure: the key's batches stay parked.
                error!(
                    domain = self.domain.as_str(),
                    relay = self.entity.identifier.as_str(),
                    branch = %BranchScope::from(&Some(key)),
                    error = %format_args!("{error:#}"),
                    "demanded materialized key lookup failed for good; the key's batches stay \
                     parked"
                );
            }
            RowClaimProgress::CatalogRead(Ok(catalog)) => {
                for resolution in self.claimant.catalog_read(catalog.holders()) {
                    match resolution {
                        CatalogResolution::Begin { inputs, .. } => settled.batches.extend(inputs),
                        CatalogResolution::Claim { key, holder } => {
                            self.spawn_claim(runtime, key, LocatedKey::only_in(holder));
                        }
                    }
                }
                if self.claims_catalog {
                    self.queued.extend(catalog.into_keys());
                    self.claim_queued(runtime);
                }
                self.publish();
            }
            RowClaimProgress::CatalogRead(Err(error))
                if error.current_context().is_a_lost_owner() =>
            {
                let batches = self.claimant.catalog_abandoned();
                self.refuse_waiting(runtime, batches, LOST_OWNER_REFUSAL);
            }
            RowClaimProgress::CatalogRead(Err(error)) => {
                error!(
                    domain = self.domain.as_str(),
                    relay = self.entity.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "partition catalog read failed for good; the batches it parked stay parked"
                );
                self.claimant.catalog_failed();
            }
            RowClaimProgress::Claimed {
                key,
                copies,
                result: Ok(Some(TakenRow { row, start })),
            } => {
                settled.batches.extend(self.claimant.claim_settled(&key));
                self.claim_queued(runtime);
                self.publish();
                settled.claimed = Some(ClaimedRow {
                    key,
                    copies,
                    start,
                    row,
                });
            }
            RowClaimProgress::Claimed {
                key,
                copies,
                result: Ok(None),
            } => {
                // The newest copy can have gone with its server before that server's replicas had
                // it. The key then goes on from the next newest one.
                self.claimant.claim_lost(&key);
                self.locate(runtime, key, copies.without_newest(), &mut settled);
                self.claim_queued(runtime);
                self.publish();
            }
            RowClaimProgress::Claimed {
                key,
                copies,
                result: Err(error),
            } => {
                if self.abandon_offer(runtime, &key) {
                    return settled;
                }
                error!(
                    domain = self.domain.as_str(),
                    relay = self.entity.identifier.as_str(),
                    branch = %BranchScope::from(&Some(key)),
                    holder = ?copies.holder,
                    error = %format_args!("{error:#}"),
                    "row claim failed for good; the key's batches stay parked"
                );
            }
            RowClaimProgress::Forgotten {
                page,
                result: Ok(()),
            } => {
                settled.forgotten = Some(page);
            }
            // The holder's node stopped with the copies, as it does when it fails before a forget.
            RowClaimProgress::Forgotten {
                result: Err(error), ..
            } if error.current_context().is_a_lost_owner() => {}
            RowClaimProgress::Forgotten {
                page,
                result: Err(error),
            } => {
                error!(
                    domain = self.domain.as_str(),
                    relay = self.entity.identifier.as_str(),
                    page = %page,
                    error = %format_args!("{error:#}"),
                    "row forget failed for good; the holder keeps its copies of the rows"
                );
            }
        }
        settled
    }

    /// Settles where the row of `key` lies now that the units with its `copies` are known: the key
    /// goes on or begins here, with the batches that waited for it, or the unit claims the newest
    /// copy. The older ones stay until this unit and its replicas have the newest one.
    fn locate(
        &mut self,
        runtime: &Runtime,
        key: BranchKey,
        copies: Option<LocatedKey>,
        settled: &mut SettledRows,
    ) {
        let (holder, outdated) = match copies {
            Some(LocatedKey { holder, outdated }) if holder == self.transition.unit => {
                (None, outdated)
            }
            Some(LocatedKey { holder, outdated }) => (Some(holder), outdated),
            None => (None, Vec::new()),
        };
        match self.claimant.located(key, holder) {
            CatalogResolution::Begin { key, inputs } => {
                let confirms = !self.transition.needs_key_lookup()
                    || key.is_of_epoch(self.transition.epoch)
                    || inputs.iter().any(|parked| {
                        parked
                            .batch
                            .key
                            .as_ref()
                            .is_some_and(|key| key.is_of_epoch(self.transition.epoch))
                    });
                if confirms {
                    self.holdings.confirmed_here(&Some(key.clone()));
                }
                settled.batches.extend(inputs);
                if !outdated.is_empty() {
                    let copies = LocatedKey {
                        holder: self.transition.unit,
                        outdated,
                    };
                    settled.newest = Some(NewestRow { key, copies });
                }
            }
            CatalogResolution::Claim { key, holder } => {
                self.spawn_claim(runtime, key, LocatedKey { holder, outdated });
            }
        }
    }

    /// Takes a holder step in the same order as the unit's other requests and row updates. The
    /// requester encodes the capture between the two release steps, and waits for a forget to be
    /// stored, so neither holds up the unit's other work.
    pub(super) async fn answer_holder(
        &mut self,
        runtime: &Runtime,
        state: &mut MaterializedRelayStateOriginator,
        request: RowHolderRequest,
    ) {
        if request.epoch != self.transition.epoch {
            request.reject(RemoteOperationFailure::not_ready(self.operation()));
            return;
        }
        let claimant = request.claimant;
        match request.step {
            RowHolderStep::CaptureRelease { key, reply } => {
                let capture = self
                    .releases(runtime, state, claimant, &key)
                    .map(|released| {
                        if released {
                            self.capture_release(state.read(), &key)
                        } else {
                            None
                        }
                    });
                reply.answer(capture);
            }
            RowHolderStep::ConfirmRelease {
                key,
                capture,
                reply,
            } => {
                let confirmation = self
                    .releases(runtime, state, claimant, &key)
                    .map(|released| {
                        if released {
                            self.confirm_release(state.read(), &key, capture)
                        } else {
                            ReleaseConfirmation::NotHeld
                        }
                    });
                if let Ok(ReleaseConfirmation::Released(_)) = &confirmation {
                    state.note_move(&key, RecordMove::Released);
                }
                reply.answer(confirmation);
            }
            RowHolderStep::Forget {
                keys,
                confirmation,
                reply,
            } => {
                reply.answer(
                    self.forget_rows(runtime, state, claimant, keys, confirmation)
                        .await,
                );
            }
        }
    }

    /// The relay, as a refusal of a claim names it.
    fn operation(&self) -> RemoteOperationSubject {
        RemoteOperationSubject::Entity {
            domain: self.domain.clone(),
            entity: self.entity.clone(),
        }
    }

    /// Refuses a step for a key the current count places in this unit, whose row no claimant can
    /// own.
    fn require_moving(&self, key: &Option<BranchKey>) -> Result<(), RemoteOperationFailure> {
        if self.transition.misplaces(key) {
            return Ok(());
        }
        Err(RemoteOperationFailure::failed(
            self.operation(),
            "the key belongs to this unit under the current partition count",
        ))
    }

    /// Whether the unit gives the row of `key` to `claimant`. A row that this unit's own partition
    /// or another partition besides `claimant` goes on with stays, and `claimant` hears what it
    /// would have heard had it looked later: no row is held for it here.
    fn releases(
        &mut self,
        runtime: &Runtime,
        state: &mut MaterializedRelayStateOriginator,
        claimant: Unit,
        key: &Option<BranchKey>,
    ) -> Result<bool, RemoteOperationFailure> {
        self.require_moving(key)?;
        Ok(!self.keeps(runtime, state, claimant, key, PartitionClaimStep::Release)?)
    }

    /// Whether the row of `key` stays here although `claimant` asks for `step`.
    fn keeps(
        &mut self,
        runtime: &Runtime,
        state: &mut MaterializedRelayStateOriginator,
        claimant: Unit,
        key: &Option<BranchKey>,
        step: PartitionClaimStep,
    ) -> Result<bool, RemoteOperationFailure> {
        let Some(key) = key else {
            return Ok(false);
        };
        match self.keeps_row(runtime, state, claimant, key, step) {
            Ok(keeps) => Ok(keeps),
            Err(error) => {
                // Another assignment has the rows by now, and its unit answers the claimant.
                debug!(
                    domain = self.domain.as_str(),
                    relay = self.entity.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "a materialized relay unit lost its assignment while a claimant asked for a row"
                );
                Err(RemoteOperationFailure::not_ready(self.operation()))
            }
        }
    }

    /// Deletes the rows of `keys` and answers with the wait for a stored revision of the unit's
    /// state without them, which this node saves at once. The ordinary snapshot offers the removal
    /// to replicas; a settling request waits for their confirmation before answering the claimant.
    ///
    /// The wait counts from the revision the state is at now, also when every row had left it
    /// before or came back since: until that is stored too, a crash could bring back a row that was
    /// taken over. The same goes for the rows deleted before a key that ends the whole request.
    ///
    /// A unit that a planned move has frozen deletes nothing and is not ready, because its next
    /// owner starts from the rows the move captured.
    async fn forget_rows(
        &mut self,
        runtime: &Runtime,
        state: &mut MaterializedRelayStateOriginator,
        claimant: Unit,
        keys: Vec<PartitionCatalogKey>,
        confirmation: nervix_interconnect::PartitionForgetConfirmation,
    ) -> Result<StoredRevision, RemoteOperationFailure> {
        let Some(work) = self.forgets.begin() else {
            return Err(RemoteOperationFailure::not_ready(self.operation()));
        };
        let deleted = self.delete_rows(runtime, state, claimant, &keys).await;
        drop(work);
        let revision = state.read().current_lsm();
        self.holdings
            .leave_once_replicated(revision, |key| state.read().holds_row(&Some(key.clone())));
        if confirmation == nervix_interconnect::PartitionForgetConfirmation::Replicated {
            self.holdings
                .allow_removal_offer(keys.iter().map(|key| key.fingerprint));
        }
        let stored = self.stored.wait_for(revision);
        if self.holdings.may_offer_removals(
            confirmation == nervix_interconnect::PartitionForgetConfirmation::Replicated,
        ) {
            state.request_settled_offer(revision);
        } else {
            state.request_save(revision);
        }
        self.saved(runtime, state.read()).await;
        deleted.map(|()| stored)
    }

    /// Deletes the row of every key of `keys`, up to the first key no claimant may name. A row that
    /// this unit's own partition or another partition besides `claimant` goes on with is not
    /// `claimant`'s to discard, so it stays.
    async fn delete_rows(
        &mut self,
        runtime: &Runtime,
        state: &mut MaterializedRelayStateOriginator,
        claimant: Unit,
        keys: &[PartitionCatalogKey],
    ) -> Result<(), RemoteOperationFailure> {
        for named in keys {
            nervix_primitives::task::consume_budget().await;
            let key = BranchKey::from_remote_key(named.key.clone()).map_err(|error| {
                RemoteOperationFailure::failed(self.operation(), format!("{error:#}"))
            })?;
            self.require_moving(&key)?;
            if self.keeps(
                runtime,
                state,
                claimant,
                &key,
                PartitionClaimStep::Forget(
                    nervix_interconnect::PartitionForgetConfirmation::Replicated,
                ),
            )? {
                continue;
            }
            state.forget_key(&key).map_err(|error| {
                RemoteOperationFailure::failed(self.operation(), format!("{error:#}"))
            })?;
        }
        Ok(())
    }

    fn capture_release(
        &self,
        state: &MaterializedRelayStateRead,
        key: &Option<BranchKey>,
    ) -> Option<RowRelease> {
        let row = state.published_record(key)?;
        Some(RowRelease {
            row,
            lifetime: self.releases.clone(),
        })
    }

    fn confirm_release(
        &self,
        state: &MaterializedRelayStateRead,
        key: &Option<BranchKey>,
        capture: RowRelease,
    ) -> ReleaseConfirmation {
        let Some(current) = state.published_record(key) else {
            return ReleaseConfirmation::NotHeld;
        };
        if !capture.row.same_publication(&current) {
            return ReleaseConfirmation::Replaced(RowRelease {
                row: current,
                lifetime: capture.lifetime,
            });
        }
        ReleaseConfirmation::Released(self.start())
    }

    /// Drops from the published holdings every key this unit no longer holds a row for because the
    /// parametrizer partition removed its branch. While a row the unit forgot is not stored as gone,
    /// they all stay published until it is.
    pub(super) fn retain_held(&mut self, state: &MaterializedRelayStateRead) {
        if self
            .holdings
            .retain(|key| state.holds_row(&Some(key.clone())))
        {
            self.publish();
        }
    }

    /// Every batch the unit parked, for a state task that ends its claims before they settle: one
    /// that stops refuses them, and one whose transition retired applies them.
    pub(super) fn drain_parked(&mut self) -> Vec<ParkedRowBatch> {
        let mut batches = Vec::new();
        for (_, parked) in self.claimant.drain_parked() {
            batches.extend(parked);
        }
        batches
    }
}

/// Why a released row could not be produced or taken.
#[derive(Debug, thiserror::Error)]
pub(super) enum ReleasedRowError {
    #[error("the released row could not be encoded")]
    Encode,
    #[error("the released row could not be admitted for decoding")]
    Admission,
    #[error("the released row is not one row of the relay's schema")]
    Decode,
}

impl Runtime {
    /// The announcements of every raise of what this node stored of `state` and offered its
    /// replicas. A node without a state store saves nothing.
    pub(super) fn relay_saves(
        &self,
        state: &MaterializedRelayStateRead,
    ) -> Option<watch::Receiver<SaveProgress>> {
        if !self.has_state_store() {
            return None;
        }
        Some(state.save_progress())
    }

    /// Asks the unit behind `commands` to release the row of `key`, and answers with the row as it
    /// travels. The holder orders the release with its state changes, and this request does the
    /// encoding beside the state task's other work.
    pub(super) async fn release_materialized_row(
        &self,
        commands: &mpsc::Sender<RelayStateCommand>,
        subject: &PartitionClaimSubject,
        key: &Option<BranchKey>,
    ) -> Result<PartitionClaimOutcome, RemoteOperationFailure> {
        let captured = ask_holder(commands, subject, |reply| {
            RelayStateCommand::PartitionKey(RowHolderRequest {
                epoch: subject.epoch,
                claimant: subject.claimant,
                step: RowHolderStep::CaptureRelease {
                    key: key.clone(),
                    reply,
                },
            })
        })
        .await?;
        let Some(mut capture) = captured else {
            return Ok(PartitionClaimOutcome::NotHeld);
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            let encoding = capture
                .lifetime
                .clone()
                .run_until_cancelled_owned(async {
                    self.inner
                        .fault_injection
                        .pause_materialized_row_release_if_armed(&subject.domain, &subject.entity)
                        .await;
                    self.released_row(capture.row.row()).await
                })
                .await;
            let Some(encoding) = encoding else {
                return Err(RemoteOperationFailure::not_ready(subject.operation()));
            };
            let row = encoding.map_err(|error| {
                RemoteOperationFailure::failed(subject.operation(), format!("{error:#}"))
            })?;
            let confirmation = ask_holder(commands, subject, |reply| {
                RelayStateCommand::PartitionKey(RowHolderRequest {
                    epoch: subject.epoch,
                    claimant: subject.claimant,
                    step: RowHolderStep::ConfirmRelease {
                        key: key.clone(),
                        capture,
                        reply,
                    },
                })
            })
            .await?;
            match confirmation {
                ReleaseConfirmation::Released(start) => {
                    return Ok(PartitionClaimOutcome::Released {
                        key: ReleasedKey::Row(row),
                        start,
                    });
                }
                ReleaseConfirmation::NotHeld => return Ok(PartitionClaimOutcome::NotHeld),
                ReleaseConfirmation::Replaced(current) => capture = current,
            }
        }
    }

    /// The form `row`, a materialized relay's row its holder releases, travels in: one Arrow
    /// section of the relay's schema, carried as a snapshot section is, with the row's metadata.
    async fn released_row(
        &self,
        row: &RuntimeRow,
    ) -> error_stack::Result<ReleasedRow, ReleasedRowError> {
        let section = row
            .one_row_batch()
            .encode_arrow_snapshot_section(&self.inner.executor)
            .await
            .change_context(ReleasedRowError::Encode)?;
        Ok(ReleasedRow {
            batch: section.as_ref().to_vec(),
            metadata: row.metadata().to_remote(),
        })
    }

    /// Takes `released`, a row its holder released, as one row of `schema`.
    pub(in crate::runtime) async fn take_released_row(
        &self,
        schema: StdArc<arrow_schema::Schema>,
        released: ReleasedRow,
    ) -> error_stack::Result<RuntimeRow, ReleasedRowError> {
        let executor = &self.inner.executor;
        let section = executor
            .charge_owned(MemoryClass::Bulk, released.batch)
            .await
            .change_context(ReleasedRowError::Admission)?;
        let batch = RuntimeRecordBatch::decode_arrow_snapshot_section(executor, schema, section)
            .await
            .change_context(ReleasedRowError::Decode)?;
        if batch.batch().num_rows() != 1 {
            return Err(Report::new(ReleasedRowError::Decode));
        }
        RuntimeRow::new(
            Arc::new(batch),
            0,
            RuntimeRecordMetadata::from_remote(released.metadata),
        )
        .change_context(ReleasedRowError::Decode)
    }

    /// Claims the row of `key` for the claimant `subject` names, whose unit executes in
    /// `transition`: asks its holder to release it and takes the row it answers as a row of the
    /// relay's schema, or finds it held nowhere. A row that the holder's partition goes on with
    /// after all stays there.
    async fn claim_materialized_row(
        &self,
        subject: &PartitionClaimSubject,
        transition: &UnitPartitionTransition,
        schema: StdArc<arrow_schema::Schema>,
        key: &BranchKey,
    ) -> error_stack::Result<Option<TakenRow>, PartitionClaimError> {
        #[cfg(feature = "testing")]
        self.inner
            .fault_injection
            .hold_partition_takeover_if_armed(&subject.domain, &subject.entity)
            .await;
        let (released, start) = match self
            .request_partition_release(subject, key, PartitionReleaseTime::WorkFinished)
            .await?
        {
            PartitionClaimOutcome::NotHeld => return Ok(None),
            PartitionClaimOutcome::Released {
                key: ReleasedKey::Row(released),
                start,
            } => (released, start),
            PartitionClaimOutcome::GivenTo(_)
            | PartitionClaimOutcome::Released {
                key: ReleasedKey::Branch(_),
                ..
            } => {
                return Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                    entity: subject.entity.clone(),
                    unit: subject.holder,
                }));
            }
        };
        // A released row names no lifetime. Its holder gave it out as one that no record of the
        // current epoch had reached.
        if self
            .released_copy_stays(subject, transition, key, HeldCopy::Former)
            .await?
        {
            return Ok(None);
        }
        self.inner
            .fault_injection
            .pause_materialized_row_take_if_armed(&subject.domain, &subject.entity)
            .await;
        let branch = Some(key.clone());
        let row = self
            .take_released_row(schema, released)
            .await
            .change_context_lazy(|| PartitionClaimError::ReleasedRow {
                branch: BranchScope::from(&branch),
            })?;
        Ok(Some(TakenRow { row, start }))
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use futures_util::FutureExt as _;
    use meticulous::OptionExt as _;
    use nervix_branches::{EpochLifetimes, KeyHold, StateOrigin};
    use nervix_interconnect::RuntimeState;
    #[cfg(feature = "shuttle")]
    use nervix_models::CheckpointRevision;
    use nervix_models::{
        DomainStatus, ModelKind, ModelName, ParametrizerName, ResolvedParametrizerPartitions,
        SchemaFingerprint, Timestamp,
    };
    use nervix_primitives::sync::oneshot;

    use super::{super::RuntimeStatePlacement, *};
    use crate::{
        runtime::{
            DomainRoutingSnapshot, RelayPartitioning,
            materialized_state::{
                CorrectedRecord, MaterializedRelayStatePersistence, PublishedMaterializedRow,
            },
            parametrizer_partition::copy_home::CopyHome,
            state_change::{
                lookup::{StateKeeper as _, UnitRecords},
                records::{RecordEnd, SelectedRecords},
            },
            test_fixtures::{
                holder_start, install_test_domain_revision, install_test_domain_status,
                install_unpaced_test_domain, named, place_test_units, row_value, string_branch_key,
                test_execution_revision,
            },
        },
        runtime_schema::{RuntimeValue, test_runtime_row},
    };

    fn partitions(count: u16) -> ResolvedParametrizerPartitions {
        ResolvedParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(count).assured("the test counts are positive"),
        )
    }

    /// `unit` of a parametrizer growing from four partitions to eight. Four placed `beta` in unit
    /// 1, and eight place it in unit 5.
    fn transition_of(unit: Unit) -> UnitPartitionTransition {
        UnitPartitionTransition {
            parametrizer: ParametrizerName::parse("by_tenant")
                .assured("the test parametrizer name is valid"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: RelayPartitioning::of_partitions(partitions(8)),
            previous: RelayPartitioning::of_partitions(partitions(4)),
            holding: Default::default(),
            unit,
        }
    }

    /// `unit` of a parametrizer that follows a topic which grew from four partitions to eight.
    fn following_a_topic(unit: Unit) -> UnitPartitionTransition {
        let inherited = |count| {
            RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(count))
        };
        UnitPartitionTransition {
            current: inherited(nonzero_ext::nonzero!(8u16)),
            previous: inherited(nonzero_ext::nonzero!(4u16)),
            ..transition_of(unit)
        }
    }

    /// Unit 1, which keeps `beta` outside its partition.
    fn transition() -> UnitPartitionTransition {
        transition_of(Unit::partition(1))
    }

    /// A tenant besides beta whose row moves from unit 1 to unit 5.
    fn second_moving_tenant() -> BranchKey {
        let transition = transition();
        for number in 0..1_000 {
            let tenant = string_branch_key("tenant", &format!("tenant-{number}"));
            if transition.previous.unit_of(&tenant).ok() == Some(Unit::partition(1))
                && transition.current.unit_of(&tenant).ok() == Some(Unit::partition(5))
            {
                return tenant.assured("a tenant has a key");
            }
        }
        panic!("an eighth of the tenants moves between the two units");
    }

    fn beta() -> BranchKey {
        string_branch_key("tenant", "beta").assured("beta is one tenant's key")
    }

    fn row(status: &str, watermark: i64) -> RuntimeRow {
        test_runtime_row([(
            "status".to_string(),
            RuntimeValue::String(status.to_string()),
        )])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(watermark))
    }

    fn entity() -> NodeRef {
        NodeRef::new(
            ModelKind::Relay,
            ModelName::parse("profiles").assured("the test relay name is valid"),
        )
    }

    fn payments() -> DomainName {
        DomainName::parse("payments").assured("the test domain is valid")
    }

    /// One unit of the relay on a node that holds beta's row in it.
    struct UnitWithBeta {
        runtime: Runtime,
        state: MaterializedRelayStateOriginator,
        persistence: MaterializedRelayStatePersistence,
    }

    impl UnitWithBeta {
        async fn new(unit: Unit, beta: RuntimeRow) -> Self {
            let runtime = Runtime::default();
            install_unpaced_test_domain(&runtime, &payments());
            let placement = RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                domain: payments(),
                state: RuntimeState::MaterializedRelay {
                    schema: SchemaFingerprint::from_digest([9; 32]),
                },
                kind: ModelKind::Relay,
                identifier: entity().identifier,
                unit,
                branch_key: None,
            };
            let mut assignment = runtime.replicated_materialized_stream_state(
                placement,
                beta.arrow_schema(),
                None,
                Vec::new(),
                None,
            );
            let state = assignment
                .originator
                .take()
                .assured("an unplaced test relay holds its authoritative assignment");
            let mut held = Self {
                runtime,
                state,
                persistence: assignment.persistence,
            };
            held.write(beta).await;
            held
        }

        /// Writes beta's row, which begins the next revision of the unit's rows.
        async fn write(&mut self, beta: RuntimeRow) {
            let key = string_branch_key("tenant", "beta");
            self.runtime
                .apply_materialized_stream_records(&mut self.state, &key, [beta])
                .await
                .assured("the test relay's assignment stays authoritative");
        }

        /// Stores the unit's rows as they are now and tells its replicas of that, as the
        /// checkpoint writer does.
        fn save(&self) {
            let state = self.state.read();
            self.persistence
                .record_persisted(state.current_revision(), state.rows_lineage());
            self.persistence.record_offered();
        }

        fn begin_moves(
            &self,
            transition: UnitPartitionTransition,
            saves: Option<watch::Receiver<SaveProgress>>,
            commands: mpsc::Sender<RelayStateCommand>,
        ) -> MaterializedPartitionMoves {
            let moving = MovingRelayUnit {
                domain: payments(),
                entity: entity(),
                schema: self.state.read().schema().clone(),
                transition,
                saves,
            };
            self.state.read().with_held_standings(|held| {
                MaterializedPartitionMoves::begin(&self.runtime, moving, held, commands, 4)
            })
        }
    }

    struct Holder {
        runtime: Runtime,
        state: MaterializedRelayStateOriginator,
        moves: MaterializedPartitionMoves,
        released: RuntimeRow,
    }

    impl Holder {
        async fn new() -> Self {
            Self::in_transition(transition()).await
        }

        async fn in_transition(transition: UnitPartitionTransition) -> Self {
            let released = row("ready", 7);
            let holder = UnitWithBeta::new(transition.unit, released.clone()).await;
            let (commands, _command_rx) = mpsc::channel(1);
            let moves = holder.begin_moves(transition, None, commands);
            Self {
                runtime: holder.runtime,
                state: holder.state,
                moves,
                released,
            }
        }

        /// What unit 5 asks this holder for in `epoch`.
        fn subject(&self, epoch: PartitionEpochNumber) -> PartitionClaimSubject {
            PartitionClaimSubject {
                domain: self.moves.domain.clone(),
                entity: entity(),
                holder: transition().unit,
                claimant: Unit::partition(5),
                epoch,
            }
        }

        /// Runs `request` while the holder takes the steps it sends over `pending`.
        async fn serve<T>(
            &mut self,
            mut pending: mpsc::Receiver<RelayStateCommand>,
            request: impl Future<Output = T>,
        ) -> T {
            let serve = async {
                while let Some(command) = pending.recv().await {
                    nervix_primitives::task::consume_budget().await;
                    let RelayStateCommand::PartitionKey(request) = command else {
                        panic!("the test request sends holder steps");
                    };
                    self.moves
                        .answer_holder(&self.runtime, &mut self.state, request)
                        .await;
                }
            };
            nervix_primitives::select! {
                answer = request => answer,
                () = serve => panic!("the holder's command channel stays open until its answer"),
            }
        }

        /// Asks the holder to release `key`, in `epoch`.
        async fn release(
            &mut self,
            epoch: PartitionEpochNumber,
            key: &Option<BranchKey>,
        ) -> Result<PartitionClaimOutcome, RemoteOperationFailure> {
            let (commands, pending) = mpsc::channel(1);
            let subject = self.subject(epoch);
            let runtime = self.runtime.clone();
            self.serve(
                pending,
                runtime.release_materialized_row(&commands, &subject, key),
            )
            .await
        }

        /// Asks the holder to forget `keys`, in `epoch`, and returns the wait it answers with.
        async fn forget(
            &mut self,
            epoch: PartitionEpochNumber,
            keys: &[&Option<BranchKey>],
        ) -> Result<StoredRevision, RemoteOperationFailure> {
            let (commands, pending) = mpsc::channel(1);
            let subject = self.subject(epoch);
            let mut named = Vec::new();
            for key in keys {
                let key = key.as_ref().assured("every key a test moves has fields");
                named.push(PartitionCatalogKey::from(key));
            }
            self.serve(
                pending,
                ask_holder(&commands, &subject, |reply| {
                    RelayStateCommand::PartitionKey(RowHolderRequest {
                        epoch,
                        claimant: subject.claimant,
                        step: RowHolderStep::Forget {
                            keys: named,
                            confirmation:
                                nervix_interconnect::PartitionForgetConfirmation::Replicated,
                            reply,
                        },
                    })
                }),
            )
            .await
        }

        /// Has the record of `key` arrive with `status` at the watermark `at`.
        async fn keep(&mut self, key: &Option<BranchKey>, status: &str, at: i64) {
            self.runtime
                .apply_materialized_stream_records(&mut self.state, key, [row(status, at)])
                .await
                .assured("the holder can update a row of its unit");
        }

        /// The record the unit keeps for `key`, as a statement reads it.
        fn kept(&self, key: &Option<BranchKey>) -> PublishedMaterializedRow {
            self.state
                .read()
                .published_record(key)
                .assured("the unit keeps a record for the key")
        }

        /// The status of the record the unit keeps for `key`.
        fn status(&self, key: &Option<BranchKey>) -> String {
            match row_value(self.kept(key).row(), "status") {
                Some(RuntimeValue::String(status)) => status,
                other => panic!("a test record has a status: {other:?}"),
            }
        }

        /// Has a statement change `selected` records of the unit, and tells what became of each.
        async fn change(&mut self, selected: SelectedRecords) -> Vec<RecordEnd> {
            let ends = self
                .runtime
                .change_materialized_records(&mut self.state, Some(&self.moves), selected)
                .await
                .assured("the test relay's assignment stays authoritative");
            self.moves.retain_held(self.state.read());
            ends
        }

        /// Where the record of `key` came from, as the unit tells a statement, while it has one
        /// and nothing moves it.
        fn origin_of(&mut self, key: &Option<BranchKey>) -> Option<StateOrigin> {
            let records = UnitRecords {
                runtime: &self.runtime,
                unit: transition().unit,
                state: &self.state,
                moves: Some(&mut self.moves),
            };
            match records.hold(key) {
                KeyHold::Held { origin, .. } => Some(origin),
                KeyHold::Moving | KeyHold::GivenAway | KeyHold::NotHeld => None,
            }
        }

        fn pending(&self) -> u64 {
            let holdings = self.runtime.partition_transition_holdings(
                &payments(),
                &transition().parametrizer,
                transition().epoch,
            );
            let mut pending = 0_u64;
            for unit in &holdings {
                let unit_pending = unit
                    .counts
                    .pending()
                    .assured("a test unit holds a handful of keys");
                pending = pending
                    .checked_add(unit_pending)
                    .assured("a test unit holds a handful of keys");
            }
            pending
        }
    }

    /// Unit 5 on a node that stores its rows. It holds beta's row, which it claimed from unit 1,
    /// and no store has saved it yet.
    struct Claimant {
        unit: UnitWithBeta,
        moves: MaterializedPartitionMoves,
        /// What the tasks that the moves started report. Each task holds a sender until it ends.
        reports: mpsc::Receiver<RelayStateCommand>,
    }

    impl Claimant {
        async fn new() -> Self {
            Self::in_transition(transition_of(Unit::partition(5))).await
        }

        /// The same unit of a parametrizer that follows a topic, once it knows that beta is its
        /// own.
        async fn following_a_topic() -> Self {
            let mut claimant = Self::in_transition(following_a_topic(Unit::partition(5))).await;
            claimant.report(RowClaimProgress::Located {
                key: beta(),
                result: Ok(None),
            });
            claimant
        }

        async fn in_transition(transition: UnitPartitionTransition) -> Self {
            let unit = UnitWithBeta::new(transition.unit, row("ready", 7)).await;
            let saves = unit.state.read().save_progress();
            let (commands, reports) = mpsc::channel(1);
            let moves = unit.begin_moves(transition, Some(saves), commands);
            Self {
                unit,
                moves,
                reports,
            }
        }

        /// Has the unit take what one of its claim tasks reports.
        fn report(&mut self, progress: RowClaimProgress) -> SettledRows {
            self.moves
                .progress(&self.unit.runtime, self.unit.state.read(), progress)
        }

        /// Has `holder` demand in `epoch` that the unit takes over the row of `key`.
        async fn demand_from(&mut self, holder: Unit, epoch: PartitionEpochNumber, key: BranchKey) {
            let demanded = DemandedKey { epoch, key, holder };
            self.moves
                .take_demand(&self.unit.runtime, &self.unit.state, demanded)
                .await;
        }

        /// Has unit 1 demand that the unit takes over the row of `key`.
        async fn demand(&mut self, key: BranchKey) {
            self.demand_from(transition().unit, transition().epoch, key)
                .await;
        }

        /// Finds the row of `key` in unit 1 and claims it from there.
        async fn claim(&mut self, key: BranchKey) {
            let holder = transition().unit;
            self.report(RowClaimProgress::Located {
                key: key.clone(),
                result: Ok(Some(LocatedKey::only_in(holder))),
            });
            let released = TakenRow {
                row: row("ready", 7),
                start: holder_start(1),
            };
            let settled = self.report(RowClaimProgress::Claimed {
                key,
                copies: LocatedKey::only_in(holder),
                result: Ok(Some(released)),
            });
            let claimed = settled
                .claimed
                .assured("a claim that brings a row has the unit install it");
            self.take_in(claimed).await;
        }

        /// Places unit 1 on this node, which does not run it. So each request to it fails at once,
        /// and the task that made the request reports that.
        fn place_holder(&self) {
            let mut revision = test_execution_revision(&payments(), Vec::new());
            place_test_units(
                &mut revision,
                &entity(),
                [transition().unit],
                &named("node-1"),
            );
            install_test_domain_revision(
                &self.unit.runtime,
                &payments(),
                revision,
                DomainRoutingSnapshot::default(),
            );
        }

        /// The next keys that the unit asked their holder to forget.
        async fn next_forget(&mut self) -> ForgetPage {
            let report = self
                .reports
                .recv()
                .await
                .assured("the unit's moves keep the channel of their tasks open");
            let RelayStateCommand::PartitionClaim(RowClaimProgress::Forgotten { page, .. }) =
                report
            else {
                panic!("the unit only asks its holder to forget keys");
            };
            page
        }

        /// Ends the unit's moves and waits until every task they started has ended too.
        async fn end(mut self) {
            drop(self.moves);
            while self.reports.recv().await.is_some() {
                nervix_primitives::task::consume_budget().await;
            }
        }

        /// Installs that the domain is now `status`, as this node does when a backup pauses the
        /// domain and when the pause ends.
        fn install_status(&self, status: DomainStatus) {
            install_test_domain_status(&self.unit.runtime, &payments(), status);
        }

        /// Tells the moves that unit 1 still holds the row of `key`, as its catalog does.
        fn read_catalog(&mut self, key: BranchKey) {
            let mut catalog = ReadCatalog::default();
            let holder = transition().unit;
            catalog.insert(key.fingerprint(), CatalogedKey { key, holder });
            let progress = RowClaimProgress::CatalogRead(Ok(catalog));
            self.moves
                .progress(&self.unit.runtime, self.unit.state.read(), progress);
        }

        /// Tells the moves that beta's row is installed, as the state task does.
        async fn install(&mut self) {
            let claimed = ClaimedRow {
                key: beta(),
                copies: LocatedKey::only_in(transition().unit),
                start: holder_start(1),
                row: row("ready", 7),
            };
            self.take_in(claimed).await;
        }

        /// Tells the moves that `claimed` is installed at the newest revision.
        async fn take_in(&mut self, claimed: ClaimedRow) {
            let revision = self.unit.state.read().current_lsm();
            self.moves
                .installed(&self.unit.runtime, &self.unit.state, claimed, revision)
                .await;
        }

        async fn go_on(&mut self) {
            self.moves
                .go_on(&self.unit.runtime, self.unit.state.read())
                .await;
        }

        /// Whether unit 1 still has to forget a row this unit claimed.
        fn owes_a_forget(&self) -> bool {
            !self.moves.unoffered.is_empty()
        }

        /// Whether the unit has its replicas offered its rows ahead of the next regular save.
        fn asks_for_an_offer(&self) -> bool {
            self.unit.persistence.offer_is_requested()
        }
    }

    /// A node can store a claimed row and tell the unit's replicas of it while the unit is busy
    /// with something else, such as the batches the claim released. The unit still learns of it
    /// when it waits again, and has the row's holder forget the row. A save that the replicas were
    /// not told of leaves the row with its holder.
    #[nervix_primitives::test]
    async fn a_unit_goes_on_with_a_row_its_node_stored_while_the_unit_was_busy() {
        let mut claimant = Claimant::new().await;
        claimant.install().await;
        assert!(claimant.owes_a_forget(), "no store has saved the row yet");
        assert!(claimant.moves.can_go_on().now_or_never().is_none());

        let state = claimant.unit.state.read();
        claimant
            .unit
            .persistence
            .record_persisted(state.current_revision(), state.rows_lineage());
        claimant.go_on().await;
        assert!(
            claimant.owes_a_forget(),
            "the unit's replicas have not heard of the row"
        );

        claimant.unit.persistence.record_offered();
        claimant
            .moves
            .can_go_on()
            .now_or_never()
            .assured("the unit learns that its replicas were told of the row");
        claimant.go_on().await;
        assert!(!claimant.owes_a_forget());
        claimant.end().await;
    }

    /// A unit left a claim undone while its node copied the paused domain. The pause ends, and the
    /// unit takes its next step before it hears of that. The step itself has nothing to wait for any
    /// more. The unit still goes on with the claim.
    #[nervix_primitives::test]
    async fn a_step_that_finds_the_pause_ended_leaves_no_earlier_claim_undone() {
        let mut claimant = Claimant::new().await;
        claimant.install_status(DomainStatus::Paused);
        claimant
            .unit
            .runtime
            .hold_domain_for_capture(&payments())
            .assured("this node has the domain");
        claimant.read_catalog(second_moving_tenant());
        assert_eq!(claimant.moves.claimant.claiming(), 0);
        assert!(claimant.moves.can_go_on().now_or_never().is_none());

        claimant.install_status(DomainStatus::Running);
        claimant.install().await;

        claimant
            .moves
            .can_go_on()
            .now_or_never()
            .assured("the unit hears that the pause ended");
        claimant.go_on().await;
        assert_eq!(claimant.moves.claimant.claiming(), 1);
        claimant.end().await;
    }

    /// A copy of the node holds back what the unit asks of others, never what it owes them. A
    /// forget that another unit asked it for is confirmed during the copy, as soon as the node has
    /// stored that the row is gone. The unit has no row forgotten itself before the domain runs
    /// again.
    #[nervix_primitives::test]
    async fn a_forget_is_confirmed_while_a_copy_of_the_node_holds_the_unit_back() {
        let mut claimant = Claimant::new().await;
        claimant.install().await;
        claimant.install_status(DomainStatus::Paused);
        claimant
            .unit
            .runtime
            .hold_domain_for_capture(&payments())
            .assured("this node has the domain");
        claimant.unit.save();
        claimant.go_on().await;
        assert!(
            claimant.owes_a_forget(),
            "a claimed row stays with its holder during the copy"
        );

        claimant.unit.write(row("ready", 8)).await;
        let forgotten = claimant
            .moves
            .stored
            .wait_for(claimant.unit.state.read().current_lsm());
        assert!(claimant.moves.can_go_on().now_or_never().is_none());
        claimant.unit.save();
        claimant
            .moves
            .can_go_on()
            .now_or_never()
            .assured("the unit hears of the save during the copy");
        claimant.go_on().await;
        assert_eq!(
            forgotten.reached().now_or_never(),
            Some(true),
            "the forget waits for nothing more once the node stored that the row is gone"
        );
        assert!(claimant.owes_a_forget());

        claimant.install_status(DomainStatus::Running);
        claimant
            .moves
            .can_go_on()
            .now_or_never()
            .assured("the unit hears that the pause ended");
        claimant.go_on().await;
        assert!(!claimant.owes_a_forget());
        claimant.end().await;
    }

    /// A holder can keep input of a key waiting for the unit that has the key's row already: it
    /// missed the request to forget its copy, or has restored that copy since. No save follows
    /// that would have the holder asked again, so the unit asks at once.
    #[nervix_primitives::test]
    async fn the_holder_of_a_row_that_was_offered_before_is_asked_again_at_once() {
        let mut claimant = Claimant::following_a_topic().await;
        claimant.place_holder();
        claimant.install().await;
        claimant.unit.save();
        claimant.go_on().await;
        let asked = ForgetPage::of(&beta(), transition().unit);
        assert_eq!(claimant.next_forget().await, asked);

        claimant.demand(beta()).await;
        assert!(!claimant.asks_for_an_offer(), "nothing is left to offer");
        assert_eq!(claimant.next_forget().await, asked);
        claimant.end().await;
    }

    /// A holder can keep input of a key waiting before any batch of the key reached the unit that
    /// the key's row belongs to. That unit then claims the row without one, and has its replicas
    /// offered the row at once. Later rows that no holder waits for are offered with the regular
    /// saves again.
    #[nervix_primitives::test]
    async fn a_demanded_row_is_claimed_and_offered_without_a_batch_of_its_key() {
        let mut claimant = Claimant::following_a_topic().await;
        let demanded = second_moving_tenant();
        claimant.demand(demanded.clone()).await;
        assert_eq!(claimant.moves.claimant.waiting(), 1);
        assert!(!claimant.asks_for_an_offer(), "the row is not here yet");

        claimant.claim(demanded).await;
        assert!(claimant.asks_for_an_offer());
        claimant.unit.save();
        claimant.go_on().await;
        assert!(!claimant.owes_a_forget());

        claimant.unit.write(row("ready", 8)).await;
        claimant.install().await;
        assert!(claimant.owes_a_forget());
        assert!(!claimant.asks_for_an_offer());
        claimant.end().await;
    }

    /// A demand made in another epoch starts nothing, and neither does one that names the unit
    /// itself as the holder.
    #[nervix_primitives::test]
    async fn a_demand_that_concerns_no_row_of_the_unit_starts_nothing() {
        let mut claimant = Claimant::following_a_topic().await;
        let epoch = transition().epoch;
        for (holder, epoch) in [
            (transition().unit, epoch.next()),
            (Unit::partition(5), epoch),
        ] {
            claimant
                .demand_from(holder, epoch, second_moving_tenant())
                .await;
            assert_eq!(claimant.moves.claimant.waiting(), 0);
            claimant.install().await;
            assert!(!claimant.asks_for_an_offer());
        }
        claimant.end().await;
    }

    /// The node stores the unit's rows revision by revision and tells the replicas of each, at any
    /// moment while the unit installs the claimed row at the last one and waits for it. Each step
    /// wakes the unit, so the next one can fall between any two of its own. In every order the unit
    /// goes on and has the row's holder forget the row.
    #[cfg(feature = "shuttle")]
    #[test]
    fn shuttle_a_claimed_row_is_forgotten_whenever_its_node_stores_it() {
        nervix_model_harness::shuttle::check_interleavings(|| {
            shuttle::future::block_on(async {
                let mut claimant = Claimant::new().await;
                for watermark in 8..=9 {
                    claimant.unit.write(row("ready", watermark)).await;
                }
                let claimed = claimant.unit.state.read().current_revision();
                let rows = claimant.unit.state.read().rows_lineage();
                let persistence = claimant.unit.persistence.clone();
                let storing = nervix_primitives::task::spawn(async move {
                    for lsm in 1..=claimed.lsm {
                        let stored = CheckpointRevision::new(claimed.lineage, lsm);
                        persistence.record_persisted(stored, rows);
                        persistence.record_offered();
                    }
                });
                claimant.install().await;
                while claimant.owes_a_forget() {
                    nervix_primitives::task::consume_budget().await;
                    claimant.moves.can_go_on().await;
                    claimant.go_on().await;
                }
                storing
                    .await
                    .assured("Shuttle fails the execution when a model task panics");
                // The unit's tasks end before the model does. Shuttle would drop one in the middle
                // of a step, where it cannot wait for a lock that another task holds.
                claimant.end().await;
            });
        });
    }

    #[nervix_primitives::test]
    async fn a_repeat_offer_waits_until_the_claimed_row_is_offered_to_replicas() {
        let mut claimant = Holder::new().await;
        claimant.moves.transition = following_a_topic(claimant.moves.transition.unit);
        let key = beta();
        let holder = Unit::partition(5);
        let offer_end = claimant.moves.reserve_offer_forget();
        claimant.moves.unoffered.push(UnofferedClaim {
            key: key.clone(),
            copies: LocatedKey::only_in(holder),
            revision: claimant.state.read().current_lsm(),
            offer_end: Some(offer_end),
        });
        let (end, _ended) = oneshot::channel();
        let offered = OfferedKey {
            epoch: claimant.moves.transition.epoch,
            key: key.clone(),
            holder,
            end,
        };
        let work = NodeQuiesceWorkGuard::begin(Arc::new(Default::default()));
        claimant
            .moves
            .take_offer(&claimant.runtime, &mut claimant.state, offered, 1, work)
            .await
            .expect("a repeated offer does not touch the assignment");
        assert!(claimant.moves.accepted_offer.is_none());
        assert!(claimant.moves.claimant.claim_holder(&key).is_none());
    }

    #[nervix_primitives::test]
    async fn only_a_demand_for_the_offered_key_lets_its_holder_forget_after_storage_alone() {
        let key = beta();
        let holder = transition().unit;
        for (demanded, offer_only) in [(second_moving_tenant(), true), (key.clone(), false)] {
            let mut claimant = Claimant::following_a_topic().await;
            let (end, ended) = oneshot::channel();
            claimant.moves.claimant.claim_offered(key.clone(), holder);
            claimant.moves.accepted_offer = Some(AcceptedRowOffer {
                key: key.clone(),
                incarnation: 1,
                demanded: false,
                end,
                _work: NodeQuiesceWorkGuard::begin(Arc::new(Default::default())),
            });
            let epoch = claimant.moves.transition.epoch;
            claimant.demand_from(holder, epoch, demanded).await;
            assert!(claimant.moves.holder_waits);

            claimant.install().await;
            let claim = claimant
                .moves
                .unoffered
                .last()
                .assured("no save has offered the claimant's row to its replicas");
            assert_eq!(claim.offer_end.is_some(), offer_only);
            assert_eq!(claimant.moves.is_forgetting_offer(), offer_only);
            assert!(ended.await.is_ok());
            claimant.end().await;
        }
    }

    #[nervix_primitives::test]
    async fn a_branch_started_during_the_change_declines_a_saved_row() {
        let mut claimant = Holder::new().await;
        claimant.moves.transition = following_a_topic(claimant.moves.transition.unit);
        let key = beta();
        let epoch = claimant.moves.transition.epoch;
        let (end, ended) = oneshot::channel();
        let offered = OfferedKey {
            epoch,
            key: key.clone(),
            holder: Unit::partition(5),
            end,
        };
        let work = NodeQuiesceWorkGuard::begin(Arc::new(Default::default()));
        claimant
            .moves
            .take_offer(
                &claimant.runtime,
                &mut claimant.state,
                offered,
                EpochLifetimes::of(epoch).first(),
                work,
            )
            .await
            .expect("an offer for a new branch does not touch the assignment");
        assert!(claimant.moves.accepted_offer.is_none());
        assert!(claimant.moves.claimant.claim_holder(&key).is_none());
        assert!(ended.await.is_err());
    }

    #[nervix_primitives::test]
    async fn a_lost_holder_releases_an_accepted_offer() {
        let mut claimant = Holder::new().await;
        let key = beta();
        let holder = Unit::partition(5);
        let (end, ended) = oneshot::channel();
        claimant.moves.claimant.claim_offered(key.clone(), holder);
        claimant.moves.accepted_offer = Some(AcceptedRowOffer {
            key: key.clone(),
            incarnation: 1,
            demanded: false,
            end,
            _work: NodeQuiesceWorkGuard::begin(Arc::new(Default::default())),
        });
        let progress = RowClaimProgress::Claimed {
            key: key.clone(),
            copies: LocatedKey::only_in(holder),
            result: Err(Report::new(PartitionClaimError::OwnerLost {
                entity: claimant.moves.entity.clone(),
            })),
        };
        let settled = claimant
            .moves
            .settle_offer_progress(&claimant.runtime, &mut claimant.state, progress)
            .assured("a claim whose holder is lost has nothing to install");
        assert!(settled.claimed.is_none());
        assert!(claimant.moves.accepted_offer.is_none());
        assert!(claimant.moves.claimant.claim_holder(&key).is_none());
        assert!(ended.await.is_err());
    }

    #[nervix_primitives::test]
    async fn an_offered_row_does_not_install_after_its_branch_leaves() {
        let mut claimant = Holder::new().await;
        let key = string_branch_key("tenant", "beta").assured("this test key is parametrized");
        let holder = Unit::partition(5);
        let (end, _ended) = oneshot::channel();
        claimant.moves.claimant.claim_offered(key.clone(), holder);
        claimant.moves.accepted_offer = Some(AcceptedRowOffer {
            key: key.clone(),
            incarnation: 1,
            demanded: false,
            end,
            _work: NodeQuiesceWorkGuard::begin(Arc::new(Default::default())),
        });
        let progress = RowClaimProgress::Claimed {
            key: key.clone(),
            copies: LocatedKey::only_in(holder),
            result: Ok(Some(TakenRow {
                row: claimant.released.clone(),
                start: claimant.moves.start(),
            })),
        };
        assert!(claimant.moves.progress_for_offer(&progress));
        let settled = claimant
            .moves
            .settle_offer_progress(&claimant.runtime, &mut claimant.state, progress)
            .assured("a completed offer without a current branch has nothing to install");
        assert!(settled.claimed.is_none());
        assert!(claimant.moves.accepted_offer.is_none());
        assert!(claimant.moves.claimant.claim_holder(&key).is_none());
    }

    #[nervix_primitives::test]
    async fn a_released_row_stays_with_its_holder_until_forgotten_and_travels_whole() {
        let mut holder = Holder::new().await;
        let beta = string_branch_key("tenant", "beta");
        assert_eq!(
            holder.pending(),
            1,
            "the holder publishes the key it holds outside its unit"
        );
        let epoch = transition().epoch;
        let released = holder
            .release(epoch, &beta)
            .await
            .assured("the holder releases the row it holds");
        let PartitionClaimOutcome::Released {
            key: ReleasedKey::Row(released),
            start,
        } = released
        else {
            panic!("the holder released something other than the key's row");
        };
        assert_eq!(
            start,
            holder.moves.start(),
            "a release names the start of the holder's part that made it"
        );
        assert_eq!(
            holder.state.record_move(&beta),
            Some(RecordMove::Released),
            "the holder knows that its copy is no longer the branch's record"
        );
        let again = holder
            .release(epoch, &beta)
            .await
            .assured("a release asked again is answered again");
        assert_eq!(
            again,
            PartitionClaimOutcome::Released {
                key: ReleasedKey::Row(released.clone()),
                start,
            },
            "a release is idempotent until the claimant forgets the row"
        );
        assert_eq!(
            holder.pending(),
            1,
            "a released row stays held until it is forgotten"
        );
        let taken = holder
            .runtime
            .take_released_row(holder.state.read().schema().clone(), released)
            .await
            .assured("the claimant takes the released row as a row of the relay's schema");
        assert_eq!(
            taken.one_row_batch().batch(),
            holder.released.one_row_batch().batch(),
            "the released row's columns travel whole"
        );
        assert_eq!(
            taken.metadata().to_remote(),
            holder.released.metadata().to_remote(),
            "the released row keeps its ingestion watermarks"
        );

        let forgotten = holder
            .forget(epoch, &[&beta])
            .await
            .assured("the holder forgets the row its claimant installed");
        let forgotten_revision = forgotten.revision();
        assert!(
            forgotten.reached().await,
            "no row outlives the process of a node without a state store, so nothing waits there"
        );
        assert!(holder.state.read().record(&beta).is_none());
        assert!(!holder.state.read().holds_row(&beta));
        assert_eq!(
            holder.pending(),
            1,
            "the holder still publishes the key until the forget is confirmed"
        );
        holder.moves.confirm_forgotten(forgotten_revision);
        assert_eq!(
            holder.pending(),
            0,
            "a forgotten key leaves the holder's holdings"
        );
        let after = holder
            .release(epoch, &beta)
            .await
            .assured("a forgotten key is answered");
        assert_eq!(after, PartitionClaimOutcome::NotHeld);
    }

    #[nervix_primitives::test]
    async fn a_holder_keeps_a_row_when_a_different_branch_asks_for_it() {
        let transition = following_a_topic(Unit::partition(1));
        let epoch = transition.epoch;
        let mut holder = Holder::in_transition(transition.clone()).await;
        let inherited_key = |partition| {
            BranchKey::from_inherited_fields(
                [(
                    nervix_models::FieldName::parse("tenant").assured("valid field"),
                    RuntimeValue::String("beta".into()),
                )],
                nervix_models::InheritedPartitionOrigin {
                    partition: nervix_models::ExternalPartition::new(partition),
                    epoch,
                    unit: Unit::partition(partition),
                },
            )
            .assured("the inherited fixture key validates")
        };
        let new_branch = Unit::partition(5);
        let continued_branch = Unit::partition(6);
        for unit in transition.current.units() {
            let branch = if unit == new_branch {
                Some((inherited_key(5), EpochLifetimes::of(epoch).first()))
            } else if unit == continued_branch {
                Some((inherited_key(6), 1))
            } else {
                None
            };
            holder
                .runtime
                .install_test_branch_partition_of_epoch(
                    &holder.moves.domain,
                    &transition.parametrizer,
                    unit,
                    epoch,
                    named("node-1"),
                )
                .replace(1, branch);
        }
        let key = beta();
        assert_eq!(
            holder
                .runtime
                .copy_home(&holder.moves.domain, &transition, &key, HeldCopy::Former),
            CopyHome::Elsewhere(UsedBranch {
                unit: continued_branch,
                incarnation: 1
            }),
        );
        let branch = Some(key);
        assert_eq!(
            holder
                .release(epoch, &branch)
                .await
                .assured("the holder answers the other partition"),
            PartitionClaimOutcome::NotHeld,
        );
        let saved = holder
            .forget(epoch, &[&branch])
            .await
            .assured("the holder answers the forget");
        assert!(saved.reached().await);
        assert_eq!(holder.status(&branch), "ready");
        assert_eq!(holder.pending(), 1);
    }

    #[nervix_primitives::test]
    async fn a_holder_refuses_a_step_of_another_epoch_or_for_a_key_of_its_own_unit() {
        let mut holder = Holder::new().await;
        let beta = string_branch_key("tenant", "beta");
        let next = transition().epoch.next();
        assert!(
            holder.forget(next, &[&beta]).await.is_err(),
            "a holder in another epoch is not ready for the step"
        );
        // Eight partitions place `gamma` in partition 1, this holder's own unit.
        let gamma = string_branch_key("tenant", "gamma");
        assert!(
            holder.forget(transition().epoch, &[&gamma]).await.is_err(),
            "no claimant may forget a key of the holder's own unit"
        );
        assert!(holder.state.read().record(&beta).is_some());
    }

    /// Only a record tells a unit that a key which inherits its partition belongs there. A row the
    /// unit brought along is one it may hold for another unit until then, and its own from then on,
    /// whatever other units have for the key. Where the count places the keys, one unit at most
    /// holds a row for another, so nothing tells the two apart.
    #[nervix_primitives::test]
    async fn a_row_is_the_units_own_once_a_record_of_its_inherited_key_arrived() {
        let beta = string_branch_key("tenant", "beta");
        for (transition, once_located) in [
            (following_a_topic(transition().unit), StateOrigin::Own),
            (transition(), StateOrigin::Unknown),
        ] {
            let key = if transition.needs_key_lookup() {
                crate::runtime::test_fixtures::inherited_tenant_key("beta", 1, transition.epoch)
            } else {
                beta.clone().assured("the test key is one branch's")
            };
            let mut unit = Holder::in_transition(transition).await;
            assert_eq!(unit.origin_of(&beta), Some(StateOrigin::Unknown));

            let located = RowClaimProgress::Located {
                key,
                result: Ok(None),
            };
            unit.moves
                .progress(&unit.runtime, unit.state.read(), located);
            assert_eq!(unit.origin_of(&beta), Some(once_located));
        }
    }

    /// A statement drops the rows a unit still has. The one it gave away is the claimant's to
    /// change from then on, and stays readable until the unit is told to forget it.
    #[nervix_primitives::test]
    async fn a_row_is_dropped_where_it_is_held_and_left_alone_once_it_was_given_away() {
        let beta = string_branch_key("tenant", "beta");
        let epoch = transition().epoch;

        let mut holder = Holder::new().await;
        assert!(!holder.moves.gave_away(&holder.state, &beta));
        let selected = SelectedRecords::Drop(vec![holder.kept(&beta)]);
        assert_eq!(holder.change(selected).await, [RecordEnd::Changed]);
        let released = holder
            .release(epoch, &beta)
            .await
            .assured("the holder answers for a row it lost");
        assert_eq!(
            released,
            PartitionClaimOutcome::NotHeld,
            "a dropped row does not reach the unit that claims the key"
        );

        let mut holder = Holder::new().await;
        holder
            .release(epoch, &beta)
            .await
            .assured("the holder releases the row it holds");
        assert!(holder.moves.gave_away(&holder.state, &beta));
        let given_away = holder.kept(&beta);
        let selected = SelectedRecords::Correct(vec![CorrectedRecord {
            of: holder.kept(&beta),
            row: row("corrected", 7),
        }]);
        assert_eq!(holder.change(selected).await, [RecordEnd::GivenAway]);
        let selected = SelectedRecords::Drop(vec![holder.kept(&beta)]);
        assert_eq!(holder.change(selected).await, [RecordEnd::GivenAway]);
        assert!(holder.kept(&beta).same_record(&given_away));
        holder
            .forget(epoch, &[&beta])
            .await
            .assured("the holder forgets the row its claimant installed");
        assert!(!holder.moves.gave_away(&holder.state, &beta));
    }

    /// A branch can lose its row, or take in a newer one, after a statement judged the row. The
    /// statement drops the page's rows all the same, tells which one was gone already, and leaves
    /// the newer row where it is.
    #[nervix_primitives::test]
    async fn a_page_drops_exactly_the_rows_it_judged_and_tells_which_was_gone() {
        let mut holder = Holder::new().await;
        let [gone, held, renewed] =
            ["gamma", "beta", "eta"].map(|tenant| string_branch_key("tenant", tenant));
        holder.keep(&gone, "judged", 7).await;
        holder.keep(&renewed, "judged", 7).await;
        let judged = [&gone, &held, &renewed].map(|key| holder.kept(key));
        holder
            .state
            .remove_key(&gone)
            .assured("the test relay's assignment stays authoritative");
        holder.keep(&renewed, "newer", 8).await;
        let newer = holder.kept(&renewed);

        let ends = holder.change(SelectedRecords::Drop(judged.into())).await;

        assert_eq!(
            ends,
            [RecordEnd::Absent, RecordEnd::Changed, RecordEnd::Changed]
        );
        let records = holder.state.read();
        assert!(!records.holds_row(&gone));
        assert!(!records.holds_row(&held));
        assert!(
            holder.kept(&renewed).same_record(&newer),
            "a row that arrived after the judged one stays"
        );
    }

    /// A statement puts its corrected rows in place of exactly the ones they were computed from,
    /// under one revision. They keep the timestamps of those rows: a newer row replaces a corrected
    /// one, and an older one does not. No waiting reader is woken, since no branch began to hold a
    /// row.
    #[nervix_primitives::test]
    async fn a_page_corrects_exactly_the_rows_it_judged_and_a_newer_row_replaces_them() {
        let mut holder = Holder::new().await;
        let [gone, held, other, renewed] =
            ["gamma", "beta", "delta", "eta"].map(|tenant| string_branch_key("tenant", tenant));
        for key in [&gone, &held, &other, &renewed] {
            holder.keep(key, "judged", 7).await;
        }
        let judged = [&gone, &held, &other, &renewed].map(|key| holder.kept(key));
        holder
            .state
            .remove_key(&gone)
            .assured("the test relay's assignment stays authoritative");
        holder.keep(&renewed, "newer", 8).await;
        let newer = holder.kept(&renewed);
        let before = holder.state.read().current_lsm();
        let waiters = holder.state.read().held_branches();

        let corrected = judged
            .into_iter()
            .map(|of| CorrectedRecord {
                of,
                row: row("corrected", 7),
            })
            .collect();
        let ends = holder.change(SelectedRecords::Correct(corrected)).await;

        assert_eq!(
            ends,
            [
                RecordEnd::Absent,
                RecordEnd::Changed,
                RecordEnd::Changed,
                RecordEnd::Changed
            ]
        );
        assert!(!holder.state.read().holds_row(&gone));
        assert_eq!(holder.status(&held), "corrected");
        assert_eq!(holder.status(&other), "corrected");
        assert!(
            holder.kept(&renewed).same_record(&newer),
            "a row that arrived after the judged one stays"
        );
        assert_eq!(
            holder.state.read().current_lsm(),
            before + 1,
            "the rows of one chunk are published under one revision"
        );
        assert_eq!(holder.state.read().held_branches(), waiters);

        holder.keep(&held, "older", 6).await;
        holder.keep(&other, "as old", 7).await;
        assert_eq!(holder.status(&held), "corrected");
        assert_eq!(holder.status(&other), "corrected");
        holder.keep(&held, "newest", 8).await;
        assert_eq!(holder.status(&held), "newest");
    }

    #[nervix_primitives::test]
    async fn a_release_recaptures_the_row_if_the_publication_changed() {
        let mut holder = Holder::new().await;
        let beta = string_branch_key("tenant", "beta");
        let capture = holder
            .moves
            .capture_release(holder.state.read(), &beta)
            .assured("the holder starts with beta's row");
        let newer = row("updated", 8);
        holder
            .runtime
            .apply_materialized_stream_records(&mut holder.state, &beta, [newer])
            .await
            .assured("the holder can update the row it holds");

        let confirmation = holder
            .moves
            .confirm_release(holder.state.read(), &beta, capture);
        let ReleaseConfirmation::Replaced(current) = confirmation else {
            panic!("a release of the earlier row must recapture the current publication");
        };
        assert_eq!(
            current.row.row().metadata().ingested_at_high_watermark(),
            Timestamp::from_unix_nanos(8)
        );
    }
}
