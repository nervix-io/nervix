//! A materialized relay unit's part in moving branch keys between units while its parametrizer's
//! partition count changes.
//!
//! Layer: data plane.
//!
//! - **Owns.** A holder's release and forget of one key's row; a claimant unit's catalog reads,
//!   parked batches and row claims; the tasks that read catalogs, claim and forget rows; when a
//!   claimed row's holder may forget it; the form a released row travels in; and the unit's
//!   published holdings.
//! - **Depends on.** The unit's replicated materialized state and branch registry, the Arrow body
//!   codec, the interconnect claim exchange and the unit's partition transition.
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

use error_stack::{Report, ResultExt as _};
use nervix_branches::ClaimOrigin;
use nervix_execution::MemoryClass;
use nervix_interconnect::{
    PartitionClaimOutcome, PartitionClaimStep, PartitionClaimSubject, ReleasedKey, ReleasedRow,
    RemoteOperationFailure, RemoteOperationSubject,
};
use nervix_models::{
    DomainName, DomainNodeRef, DomainNodeUnitRef, HolderStart, NodeRef, PartitionEpochNumber, Unit,
};
use nervix_primitives::sync::{Arc, CancellationToken, DropGuard, StdArc, mpsc, oneshot, watch};
use nervix_recovery::NoReceiver as _;
use tracing::error;

use super::{
    BranchKey, BranchScope, MaterializedRelayStateOriginator, MaterializedRelayStateRead,
    NodeQuiesceWorkGuard, OwnershipHandoffFreezeWatch, RelayInteractionCommand, RelayRecordBatch,
    Runtime,
    materialized_state::{PublishedMaterializedRow, RecordMove},
    partition_claims::{
        CatalogResolution, CatalogedKey, ClaimAdmission, ClaimStart, PartitionClaimError,
        PartitionClaimant, ReadCatalog, UnitPartitionTransition,
    },
    partition_holdings::HoldingsTracker,
    state_change::records::RecordsChange,
};
use crate::runtime_schema::{RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow};

/// What a materialized relay unit's state task is asked while its parametrizer moves keys, and by a
/// statement that changes the records it keeps.
pub(super) enum RelayStateCommand {
    /// A claimant asks this unit, which may hold a key's row outside its partition, to release or
    /// forget it.
    PartitionKey(RowHolderRequest),
    /// A claim task this unit started reports its progress.
    PartitionClaim(RowClaimProgress),
    /// The partition transition of the relay's parametrizer retired: every row lies in its
    /// partition, so the unit stops claiming rows and applies the batches it parked.
    TransitionRetired,
    /// A statement changes the records the unit keeps.
    ChangeRecords(RecordsChange),
}

impl RelayInteractionCommand for RelayStateCommand {}

/// A command for the unit that holds one key's row.
pub(super) struct RowHolderRequest {
    /// The epoch the claimant claims in; a holder in another epoch is not ready for it.
    epoch: PartitionEpochNumber,
    key: Option<BranchKey>,
    step: RowHolderStep,
}

type HolderReply<T> = oneshot::Sender<Result<T, RemoteOperationFailure>>;

enum RowHolderStep {
    CaptureRelease(HolderReply<Option<RowRelease>>),
    ConfirmRelease {
        capture: RowRelease,
        response: HolderReply<ReleaseConfirmation>,
    },
    Forget(HolderReply<()>),
}

impl RowHolderRequest {
    /// Whether the step ends the unit's own copy of the row.
    pub(super) fn ends_copy(&self) -> bool {
        match self.step {
            RowHolderStep::CaptureRelease(_) | RowHolderStep::ConfirmRelease { .. } => false,
            RowHolderStep::Forget(_) => true,
        }
    }

    pub(super) fn reject(self, failure: RemoteOperationFailure) {
        match self.step {
            RowHolderStep::CaptureRelease(response) => {
                response
                    .send(Err(failure))
                    .means_peer_left("partition claimant");
            }
            RowHolderStep::ConfirmRelease { response, .. } => {
                response
                    .send(Err(failure))
                    .means_peer_left("partition claimant");
            }
            RowHolderStep::Forget(response) => {
                response
                    .send(Err(failure))
                    .means_peer_left("partition claimant");
            }
        }
    }
}

/// A published row captured for one release request, with the transition's lifetime.
struct RowRelease {
    row: PublishedMaterializedRow,
    lifetime: CancellationToken,
}

enum ReleaseConfirmation {
    /// The captured row is the key's current one, and the named start of the unit's part in the
    /// transition gave it away.
    Released(HolderStart),
    NotHeld,
    Replaced(RowRelease),
}

/// What a row claim task reports back to its claimant unit's state task.
pub(super) enum RowClaimProgress {
    Located {
        key: BranchKey,
        result: error_stack::Result<Option<Unit>, PartitionClaimError>,
    },
    /// The catalog every peer unit answered, or why a peer did not answer.
    CatalogRead(error_stack::Result<ReadCatalog, PartitionClaimError>),
    /// The claim of `key` from `holder` found its row, found it held nowhere, or failed.
    Claimed {
        key: BranchKey,
        holder: Unit,
        result: error_stack::Result<Option<TakenRow>, PartitionClaimError>,
    },
    /// The holder of `key` forgot its row, or why it did not.
    Forgotten {
        key: BranchKey,
        holder: Unit,
        result: error_stack::Result<(), PartitionClaimError>,
    },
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
            | Self::Forgotten { .. } => false,
        }
    }
}

/// A batch that waits for its key's row to be claimed, with the quiesce work it holds, so a drain
/// waits for the claim too.
pub(super) struct ParkedRowBatch {
    pub(super) batch: RelayRecordBatch,
    pub(super) work: Option<NodeQuiesceWorkGuard>,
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
    pub(super) origin: ClaimOrigin,
    pub(super) row: RuntimeRow,
}

/// A key whose row its holder forgot, once this unit had stored the row it claimed.
pub(super) struct ForgottenRow {
    pub(super) key: BranchKey,
    pub(super) holder: Unit,
}

/// What one claim task's progress settled: the row to install first, when one was claimed, the
/// row a holder no longer keeps, and the batches it released, in arrival order.
#[derive(Default)]
pub(super) struct SettledRows {
    pub(super) claimed: Option<ClaimedRow>,
    pub(super) forgotten: Option<ForgottenRow>,
    pub(super) batches: Vec<ParkedRowBatch>,
}

/// A claimed row whose holder keeps it until the revision of this unit's state that holds it is
/// persisted here, so neither side's failure loses the row.
struct UnpersistedClaim {
    key: BranchKey,
    holder: Unit,
    revision: u64,
}

/// The materialized relay unit whose keys move, as its state task knows it.
pub(super) struct MovingRelayUnit {
    pub(super) domain: DomainName,
    /// The relay, as the entity whose units the keys move between.
    pub(super) entity: NodeRef,
    /// The relay's schema, which every row claimed into the unit must have.
    pub(super) schema: StdArc<arrow_schema::Schema>,
    /// The announcements of each raise of the revision of the unit's state persisted on this node.
    pub(super) persisted: watch::Receiver<u64>,
    pub(super) transition: UnitPartitionTransition,
}

/// A materialized relay unit's moves while its parametrizer is in a partition transition.
///
/// A unit of the current count claims every row its catalog names, without waiting for a batch of
/// the row's key: a materialized row is read far more often than it is written, so a row moved
/// only by its next write could hold its transition open until its TTL. At most as many claims as
/// the unit parks batches are in flight at once.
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
    queued: std::collections::VecDeque<CatalogedKey>,
    /// How many claims may be in flight at once.
    claims_bound: usize,
    holdings: HoldingsTracker,
    unpersisted: Vec<UnpersistedClaim>,
    /// The announcements of each raise of the persisted revision, which the claimed rows in
    /// `unpersisted` wait for.
    persisted: watch::Receiver<u64>,
    /// The state task's own command channel, which claim tasks report their progress through.
    commands: mpsc::Sender<RelayStateCommand>,
    /// Requests borrow this lifetime so their encoders stop with the holding unit's moves, and so
    /// do a claimed row that waits for the end of the unit's ownership freeze and a forget that
    /// waits for its domain to run.
    releases: CancellationToken,
    _releases_end: DropGuard,
    /// Whether a planned move, which froze the unit, had it refuse a forget that the claimant asks
    /// again only once what the unit publishes changed.
    refused_forget: bool,
}

impl MaterializedPartitionMoves {
    /// The partition transition these moves belong to.
    pub(super) fn transition(&self) -> &UnitPartitionTransition {
        &self.transition
    }

    /// Begins the moves of `moving`, which holds rows for `held`, publishing the keys it holds
    /// outside their partition. `capacity` bounds the batches it parks.
    pub(super) fn begin<'a>(
        runtime: &Runtime,
        moving: MovingRelayUnit,
        held: impl IntoIterator<Item = &'a Option<BranchKey>>,
        commands: mpsc::Sender<RelayStateCommand>,
        capacity: usize,
    ) -> Self {
        let MovingRelayUnit {
            domain,
            entity,
            schema,
            persisted,
            transition,
        } = moving;
        let unit = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), entity.kind, entity.identifier.clone()),
            transition.unit,
        );
        let holdings =
            HoldingsTracker::begin(runtime, unit, &transition, held.into_iter().cloned());
        let claims_catalog = transition.is_current_unit() && !transition.needs_key_lookup();
        let claimant = PartitionClaimant::for_transition(capacity, &transition);
        let releases = CancellationToken::new();
        let releases_end = releases.clone().drop_guard();
        let mut moves = Self {
            transition,
            domain,
            entity,
            schema,
            claimant,
            claims_catalog,
            queued: std::collections::VecDeque::new(),
            claims_bound: capacity.max(1),
            holdings,
            unpersisted: Vec::new(),
            persisted,
            commands,
            releases,
            _releases_end: releases_end,
            refused_forget: false,
        };
        if moves.claims_catalog && moves.claimant.start_catalog_read() {
            moves.spawn_catalog_read(runtime);
        }
        moves
    }

    /// Starts the claims of queued cataloged rows while the claims in flight leave room.
    fn claim_queued(&mut self, runtime: &Runtime) {
        while self.claimant.claiming() < self.claims_bound {
            let Some(next) = self.queued.pop_front() else {
                return;
            };
            // A row a batch already claims, or whose claim settled, is not claimed again.
            if self.claimant.begin_claim(&next.key, next.holder) {
                self.spawn_claim(runtime, next.key, next.holder);
            }
        }
    }

    /// Whether the unit holds as many parked batches as its bound allows, so it takes no more.
    pub(super) fn is_full(&self) -> bool {
        self.claimant.is_full()
    }

    /// Notes that the unit refused a forget because a planned move captures its rows.
    pub(super) fn refuse_forget(&mut self) {
        self.refused_forget = true;
    }

    /// Publishes the unit's holdings again once it is not `frozen` any more and refused a forget
    /// meanwhile. A move that was given up changes nothing the unit holds, and the refused claimant
    /// waits for what the unit publishes before it asks again.
    pub(super) fn observe_freeze(&mut self, frozen: bool) {
        if !frozen && self.refused_forget {
            self.refused_forget = false;
            self.publish();
        }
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
    /// released it and keeps it only until that unit stored its own. A unit that was confirmed as
    /// the key's own since then keeps the row for itself.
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
    /// copy can be read. The key then moves until its row is installed here or known to be held
    /// nowhere else.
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
            ClaimStart::Claim { holder } => self.spawn_claim(runtime, key, holder),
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
        nervix_primitives::task::spawn(async move {
            let Some(result) = runtime
                .until_partition_step(&domain, &entity, &ended, || {
                    runtime.locate_partition_key(&domain, &entity, &transition, &key)
                })
                .await
            else {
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

    fn spawn_claim(&self, runtime: &Runtime, key: BranchKey, holder: Unit) {
        let runtime = runtime.clone();
        let subject = self.subject(holder);
        let schema = self.schema.clone();
        let commands = self.commands.clone();
        let ended = self.releases.clone();
        nervix_primitives::task::spawn(async move {
            let Some(result) = runtime
                .until_partition_step(&subject.domain, &subject.entity, &ended, || {
                    runtime.claim_materialized_row(&subject, schema.clone(), &key)
                })
                .await
            else {
                return;
            };
            commands
                .send(RelayStateCommand::PartitionClaim(
                    RowClaimProgress::Claimed {
                        key,
                        holder,
                        result,
                    },
                ))
                .await
                .means_shutdown("materialized relay unit awaiting a row claim");
        });
    }

    fn spawn_forget(&self, runtime: &Runtime, key: BranchKey, holder: Unit) {
        let runtime = runtime.clone();
        let subject = self.subject(holder);
        let commands = self.commands.clone();
        let ended = self.releases.clone();
        nervix_primitives::task::spawn(async move {
            let Some(result) = runtime
                .request_partition_forget(&subject, &key, &ended)
                .await
            else {
                return;
            };
            commands
                .send(RelayStateCommand::PartitionClaim(
                    RowClaimProgress::Forgotten {
                        key,
                        holder,
                        result,
                    },
                ))
                .await
                .means_shutdown("materialized relay unit awaiting a row forget");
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

    /// Waits until this node persisted a newer revision, and asks the holder of every claimed row
    /// it covers to forget the row. Never ends while no claimed row waits for its revision.
    ///
    /// Only this wait marks an announcement as seen. A revision persisted while the unit's task was
    /// busy with something else, such as the batch behind a row it had just claimed, therefore
    /// still ends the next wait. The unit relies on that: once its state changes no more, no
    /// further announcement comes.
    pub(super) async fn forget_once_persisted(
        &mut self,
        runtime: &Runtime,
        state: &MaterializedRelayStateRead,
    ) {
        if self.unpersisted.is_empty() {
            return std::future::pending().await;
        }
        if self.persisted.changed().await.is_err() {
            // The state the unit's task maintains announces its revisions for as long as it lives.
            return std::future::pending().await;
        }
        self.forget_persisted(runtime, state);
    }

    /// Asks the holder of every claimed row whose revision is persisted here to forget it. A node
    /// without a state store persists nothing, so its claims are forgotten at once.
    fn forget_persisted(&mut self, runtime: &Runtime, state: &MaterializedRelayStateRead) {
        let persists = runtime.inner.state_store.is_some();
        let persisted = state.persisted_lsm();
        let mut waiting = Vec::new();
        for claim in std::mem::take(&mut self.unpersisted) {
            if !persists || claim.revision <= persisted {
                self.spawn_forget(runtime, claim.key, claim.holder);
            } else {
                waiting.push(claim);
            }
        }
        self.unpersisted = waiting;
    }

    /// Records that the row claimed for `key` from `holder` is installed here at `revision`; its
    /// holder forgets it once that revision is persisted.
    pub(super) fn installed(
        &mut self,
        runtime: &Runtime,
        state: &MaterializedRelayStateRead,
        claimed: ClaimedRow,
        revision: u64,
    ) {
        self.holdings.claimed_one();
        self.publish();
        self.unpersisted.push(UnpersistedClaim {
            key: claimed.key,
            holder: claimed.origin.holder,
            revision,
        });
        self.forget_persisted(runtime, state);
    }

    /// Applies one claim task's progress, returning what it settled for the state task to apply.
    pub(super) fn progress(
        &mut self,
        runtime: &Runtime,
        progress: RowClaimProgress,
    ) -> SettledRows {
        let mut settled = SettledRows::default();
        match progress {
            RowClaimProgress::Located {
                key,
                result: Ok(holder),
            } => {
                let holder = holder.filter(|holder| *holder != self.transition.unit);
                match self.claimant.located(key, holder) {
                    CatalogResolution::Begin { key, inputs } => {
                        self.holdings.confirmed_here(&Some(key));
                        settled.batches.extend(inputs);
                    }
                    CatalogResolution::Claim { key, holder } => {
                        self.spawn_claim(runtime, key, holder)
                    }
                }
                self.publish();
            }
            RowClaimProgress::Located {
                key,
                result: Err(error),
            } => {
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
                            self.spawn_claim(runtime, key, holder);
                        }
                    }
                }
                if self.claims_catalog {
                    self.queued.extend(catalog.into_keys());
                    self.claim_queued(runtime);
                }
                self.publish();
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
                holder,
                result: Ok(row),
            } => {
                settled.batches.extend(self.claimant.claim_settled(&key));
                self.claim_queued(runtime);
                self.publish();
                if let Some(TakenRow { row, start }) = row {
                    settled.claimed = Some(ClaimedRow {
                        key,
                        origin: ClaimOrigin { holder, start },
                        row,
                    });
                }
            }
            RowClaimProgress::Claimed {
                key,
                holder,
                result: Err(error),
            } => {
                error!(
                    domain = self.domain.as_str(),
                    relay = self.entity.identifier.as_str(),
                    branch = %BranchScope::from(&Some(key)),
                    holder = ?holder,
                    error = %format_args!("{error:#}"),
                    "row claim failed for good; the key's batches stay parked"
                );
            }
            RowClaimProgress::Forgotten {
                key,
                holder,
                result: Ok(()),
            } => {
                settled.forgotten = Some(ForgottenRow { key, holder });
            }
            RowClaimProgress::Forgotten {
                key,
                holder,
                result: Err(error),
            } => {
                error!(
                    domain = self.domain.as_str(),
                    relay = self.entity.identifier.as_str(),
                    branch = %BranchScope::from(&Some(key)),
                    holder = ?holder,
                    error = %format_args!("{error:#}"),
                    "row forget failed for good; the holder keeps its copy of the row"
                );
            }
        }
        settled
    }

    /// Takes a holder step in the same order as the unit's other requests and row updates. The
    /// requester encodes the capture between the two release steps.
    pub(super) fn answer_holder(
        &mut self,
        runtime: &Runtime,
        state: &mut MaterializedRelayStateOriginator,
        request: RowHolderRequest,
    ) {
        let subject = || RemoteOperationSubject::Entity {
            domain: self.domain.clone(),
            entity: self.entity.clone(),
        };
        if request.epoch != self.transition.epoch {
            request.reject(RemoteOperationFailure::not_ready(subject()));
            return;
        }
        if !self.transition.misplaces(&request.key) {
            // The current count places the key in this unit, so no claimant can own its row.
            request.reject(RemoteOperationFailure::failed(
                subject(),
                "the key belongs to this unit under the current partition count",
            ));
            return;
        }
        match request.step {
            RowHolderStep::CaptureRelease(response) => {
                let capture = self.capture_release(state.read(), &request.key);
                response
                    .send(Ok(capture))
                    .means_peer_left("partition claimant");
            }
            RowHolderStep::ConfirmRelease { capture, response } => {
                let outcome = self.confirm_release(state.read(), &request.key, capture);
                if let ReleaseConfirmation::Released(_) = outcome {
                    state.note_move(&request.key, RecordMove::Released);
                }
                response
                    .send(Ok(outcome))
                    .means_peer_left("partition claimant");
            }
            RowHolderStep::Forget(response) => {
                let outcome = match runtime.delete_materialized_stream_key(state, &request.key) {
                    Ok(()) => {
                        self.retain_held(state.read());
                        Ok(())
                    }
                    Err(error) => Err(RemoteOperationFailure::failed(
                        subject(),
                        format!("{error:#}"),
                    )),
                };
                response.send(outcome).means_peer_left("partition claimant");
            }
        }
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

    /// Drops from the published holdings every key this unit no longer holds a row for, because it
    /// forgot it or the parametrizer partition removed its branch.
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
    /// Serves one claim request. The holder orders its state changes, and this request does its
    /// encoding beside the state task's other work.
    pub(super) async fn answer_materialized_holder_step(
        &self,
        commands: &mpsc::Sender<RelayStateCommand>,
        subject: &PartitionClaimSubject,
        key: Option<BranchKey>,
        step: PartitionClaimStep,
    ) -> Result<PartitionClaimOutcome, RemoteOperationFailure> {
        match step {
            PartitionClaimStep::Release => {
                self.release_materialized_row(commands, subject, &key).await
            }
            PartitionClaimStep::Forget => {
                Self::ask_materialized_holder(commands, subject, &key, RowHolderStep::Forget)
                    .await?;
                Ok(PartitionClaimOutcome::Forgotten)
            }
        }
    }

    async fn ask_materialized_holder<T>(
        commands: &mpsc::Sender<RelayStateCommand>,
        subject: &PartitionClaimSubject,
        key: &Option<BranchKey>,
        step: impl FnOnce(HolderReply<T>) -> RowHolderStep,
    ) -> Result<T, RemoteOperationFailure> {
        let operation = || RemoteOperationSubject::Entity {
            domain: subject.domain.clone(),
            entity: subject.entity.clone(),
        };
        let (response, answer) = oneshot::channel();
        let request = RowHolderRequest {
            epoch: subject.epoch,
            key: key.clone(),
            step: step(response),
        };
        if commands
            .send(RelayStateCommand::PartitionKey(request))
            .await
            .is_err()
        {
            return Err(RemoteOperationFailure::not_ready(operation()));
        }
        match answer.await {
            Ok(answer) => answer,
            Err(_) => Err(RemoteOperationFailure::not_ready(operation())),
        }
    }

    async fn release_materialized_row(
        &self,
        commands: &mpsc::Sender<RelayStateCommand>,
        subject: &PartitionClaimSubject,
        key: &Option<BranchKey>,
    ) -> Result<PartitionClaimOutcome, RemoteOperationFailure> {
        let Some(mut capture) =
            Self::ask_materialized_holder(commands, subject, key, RowHolderStep::CaptureRelease)
                .await?
        else {
            return Ok(PartitionClaimOutcome::NotHeld);
        };
        let operation = || RemoteOperationSubject::Entity {
            domain: subject.domain.clone(),
            entity: subject.entity.clone(),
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
                return Err(RemoteOperationFailure::not_ready(operation()));
            };
            let row = encoding.map_err(|error| {
                RemoteOperationFailure::failed(operation(), format!("{error:#}"))
            })?;
            let confirmation = Self::ask_materialized_holder(commands, subject, key, |response| {
                RowHolderStep::ConfirmRelease { capture, response }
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
    async fn take_released_row(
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

    /// Claims the row of `key` for the claimant `subject` names: asks its holder to release it and
    /// takes the row it answers as a row of the relay's schema, or finds it held nowhere.
    async fn claim_materialized_row(
        &self,
        subject: &PartitionClaimSubject,
        schema: StdArc<arrow_schema::Schema>,
        key: &BranchKey,
    ) -> error_stack::Result<Option<TakenRow>, PartitionClaimError> {
        let outcome = self
            .request_partition_step(subject, key, PartitionClaimStep::Release)
            .await?;
        let (released, start) = match outcome {
            PartitionClaimOutcome::NotHeld => return Ok(None),
            PartitionClaimOutcome::Released {
                key: ReleasedKey::Row(released),
                start,
            } => (released, start),
            PartitionClaimOutcome::Released {
                key: ReleasedKey::Branch(_),
                ..
            }
            | PartitionClaimOutcome::Forgotten => {
                return Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                    entity: subject.entity.clone(),
                    unit: subject.holder,
                }));
            }
        };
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
    use std::time::Duration;

    use futures_util::FutureExt as _;
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_branches::{KeyHold, StateOrigin};
    use nervix_interconnect::RuntimeState;
    use nervix_models::{
        CheckpointRevision, ClusterNodeName, DomainStatus, ModelKind, ModelName, ParametrizerName,
        ResolvedParametrizerPartitions, SchemaFingerprint, Timestamp,
    };
    use nervix_primitives::time::timeout;

    use super::{super::RuntimeStatePlacement, *};
    use crate::{
        runtime::{
            DomainRoutingSnapshot, RelayPartitioning,
            materialized_state::MaterializedRelayStatePersistence,
            state_change::{
                lookup::{StateKeeper as _, UnitRecords},
                records::RecordEnd,
            },
            test_fixtures::{
                apply_test_domain_status, holder_start, install_test_domain_revision,
                place_test_units, string_branch_key, test_execution_revision,
            },
        },
        runtime_schema::{RuntimeValue, test_runtime_row},
    };

    fn partitions(count: u16) -> ResolvedParametrizerPartitions {
        ResolvedParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(count).assured("the test counts are positive"),
        )
    }

    /// Unit 1 of a parametrizer growing from four partitions to eight, which keeps `beta` outside
    /// its partition: eight partitions place it in partition 5.
    fn transition() -> UnitPartitionTransition {
        UnitPartitionTransition {
            parametrizer: ParametrizerName::parse("by_tenant")
                .assured("the test parametrizer name is valid"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: RelayPartitioning::of_partitions(partitions(8)),
            previous: RelayPartitioning::of_partitions(partitions(4)),
            unit: Unit::partition(1),
        }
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

    struct Holder {
        runtime: Runtime,
        state: MaterializedRelayStateOriginator,
        /// What the node's snapshot task records of the revisions it persisted.
        persistence: MaterializedRelayStatePersistence,
        moves: MaterializedPartitionMoves,
        /// What the tasks of the unit's own claims report.
        reports: mpsc::Receiver<RelayStateCommand>,
        released: RuntimeRow,
    }

    impl Holder {
        async fn new() -> Self {
            Self::on(Runtime::default()).await
        }

        async fn on(runtime: Runtime) -> Self {
            Self::in_transition(runtime, transition()).await
        }

        async fn in_transition(runtime: Runtime, transition: UnitPartitionTransition) -> Self {
            let released = row("ready", 7);
            let domain = DomainName::parse("payments").assured("the test domain is valid");
            let placement = RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                domain: domain.clone(),
                state: RuntimeState::MaterializedRelay {
                    schema: SchemaFingerprint::from_digest([9; 32]),
                },
                kind: ModelKind::Relay,
                identifier: entity().identifier,
                unit: Unit::partition(1),
                branch_key: None,
            };
            let mut assignment = runtime.replicated_materialized_stream_state(
                placement,
                released.arrow_schema(),
                None,
                Vec::new(),
                None,
            );
            let mut state = assignment
                .originator
                .take()
                .assured("an unplaced test relay holds its authoritative assignment");
            let beta = string_branch_key("tenant", "beta");
            runtime
                .apply_materialized_stream_records(&mut state, &beta, [released.clone()])
                .await
                .assured("the test relay's assignment stays authoritative");
            let (commands, reports) = mpsc::channel(1);
            let moving = MovingRelayUnit {
                domain,
                entity: entity(),
                schema: state.read().schema().clone(),
                persisted: state.read().persisted_revisions(),
                transition,
            };
            let moves = state.read().with_held_keys(|held| {
                MaterializedPartitionMoves::begin(&runtime, moving, held, commands, 4)
            });
            Self {
                runtime,
                state,
                persistence: assignment.persistence,
                moves,
                reports,
                released,
            }
        }

        /// The unit on a node with a state store, which persists a revision only when the test says
        /// so. The store lives as long as the returned directory. Every unit of the relay runs on
        /// this node, so each claim step finds the owner of the unit it asks; with no interconnect
        /// here, the step then fails at once and reports it.
        async fn with_a_store() -> (tempfile::TempDir, Self) {
            let directory = tempfile::tempdir().assured("the state directory opens");
            let database = fjall::Database::builder(directory.path())
                .open()
                .assured("the state database opens");
            let runtime = Runtime::with_persistence(Some(database), Duration::from_secs(3600))
                .assured("the runtime opens its state store");
            let unit = Self::on(runtime).await;
            let domain = &unit.moves.domain;
            let node = ClusterNodeName::parse("node-1").assured("the test node name is valid");
            let mut revision = test_execution_revision(domain, Vec::new());
            place_test_units(&mut revision, &entity(), (0..8).map(Unit::partition), &node);
            install_test_domain_revision(
                &unit.runtime,
                domain,
                revision,
                DomainRoutingSnapshot::default(),
            );
            (directory, unit)
        }

        /// Notes that the unit took the row of `key` over from `holder`. Returns the revision of
        /// its state that has the row.
        fn claim(&mut self, key: &BranchKey, holder: Unit) -> CheckpointRevision {
            let claimed = ClaimedRow {
                key: key.clone(),
                origin: ClaimOrigin {
                    holder,
                    start: holder_start(1),
                },
                row: self.released.clone(),
            };
            let installed = self.state.read().current_revision();
            self.moves
                .installed(&self.runtime, self.state.read(), claimed, installed.lsm);
            installed
        }

        /// Takes what the unit's tasks report until one asked a holder to forget a row.
        async fn asked_to_forget(&mut self) -> ForgottenRow {
            loop {
                nervix_primitives::task::consume_budget().await;
                let report = self
                    .reports
                    .recv()
                    .await
                    .assured("the unit's moves keep their own command channel open");
                if let RelayStateCommand::PartitionClaim(RowClaimProgress::Forgotten {
                    key,
                    holder,
                    ..
                }) = report
                {
                    return ForgottenRow { key, holder };
                }
            }
        }

        async fn step(
            &mut self,
            epoch: PartitionEpochNumber,
            key: Option<BranchKey>,
            step: PartitionClaimStep,
        ) -> Result<PartitionClaimOutcome, RemoteOperationFailure> {
            let (commands, mut pending) = mpsc::channel(1);
            let subject = PartitionClaimSubject {
                domain: self.moves.domain.clone(),
                entity: entity(),
                holder: transition().unit,
                claimant: Unit::partition(5),
                epoch,
            };
            let runtime = &self.runtime;
            let answer = runtime.answer_materialized_holder_step(&commands, &subject, key, step);
            let serve = async {
                while let Some(command) = pending.recv().await {
                    nervix_primitives::task::consume_budget().await;
                    let RelayStateCommand::PartitionKey(request) = command else {
                        panic!("the test request sends holder steps");
                    };
                    self.moves.answer_holder(runtime, &mut self.state, request);
                }
            };
            nervix_primitives::select! {
                answer = answer => answer,
                () = serve => panic!("the holder's command channel stays open until its answer"),
            }
        }

        /// Has a statement drop the record the unit keeps for `key`.
        async fn drop_record(&mut self, key: &Option<BranchKey>) -> RecordEnd {
            let selected = self
                .state
                .read()
                .published_record(key)
                .assured("the unit keeps a record for the key");
            let ends = self
                .runtime
                .drop_materialized_records(&mut self.state, Some(&self.moves), &[selected])
                .await
                .assured("the test relay's assignment stays authoritative");
            self.moves.retain_held(self.state.read());
            let [end] = ends[..] else {
                panic!("one record was selected: {ends:?}");
            };
            end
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
                &DomainName::parse("payments").assured("the test domain is valid"),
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

    /// The unit installs a row it claimed and goes on with its other work, and the revision that
    /// holds the row is persisted meanwhile. Nothing may change the unit's state after that, so the
    /// unit has to find out by this one announcement that the row's holder can forget it.
    #[nervix_primitives::test]
    async fn a_revision_persisted_while_the_unit_was_busy_still_lets_the_holder_forget_its_row() {
        let (_directory, mut unit) = Holder::with_a_store().await;
        let holder = Unit::partition(3);
        let key = string_branch_key("tenant", "beta").assured("a tenant forms a branch key");
        let installed = unit.claim(&key, holder);
        assert!(
            unit.moves
                .forget_once_persisted(&unit.runtime, unit.state.read())
                .now_or_never()
                .is_none(),
            "the holder keeps its row while a crash of this node would lose the claimed one"
        );

        // The unit waits for nothing while it is at something else.
        unit.persistence.record_persisted(installed);

        timeout(
            Duration::from_secs(30),
            unit.moves
                .forget_once_persisted(&unit.runtime, unit.state.read()),
        )
        .await
        .assured("the next wait ends with the revision persisted before it");
        let asked = timeout(Duration::from_secs(30), unit.asked_to_forget())
            .await
            .assured("the unit asks the row's holder to forget it");
        assert_eq!((asked.key, asked.holder), (key, holder));
        assert!(
            unit.moves
                .forget_once_persisted(&unit.runtime, unit.state.read())
                .now_or_never()
                .is_none(),
            "no claimed row waits any more"
        );
    }

    /// A backup pauses the domain and captures each unit when it comes to it. The claimant may have
    /// been captured before it took a row over, and then only the holder's copy reaches the
    /// archive, provided the holder still has it when its own turn comes. The claimant therefore
    /// asks the holder to forget the row only once the domain runs again.
    #[nervix_primitives::test]
    async fn a_claimant_asks_no_holder_to_forget_a_row_while_its_domain_is_paused() {
        let (_directory, mut unit) = Holder::with_a_store().await;
        let domain = unit.moves.domain.clone();
        let holder = Unit::partition(3);
        let key = string_branch_key("tenant", "beta").assured("a tenant forms a branch key");
        let installed = unit.claim(&key, holder);
        apply_test_domain_status(&unit.runtime, &domain, DomainStatus::Paused, 1);

        unit.persistence.record_persisted(installed);
        timeout(
            Duration::from_secs(30),
            unit.moves
                .forget_once_persisted(&unit.runtime, unit.state.read()),
        )
        .await
        .assured("the node's store has the row");
        let asked = timeout(Duration::from_millis(50), unit.asked_to_forget()).await;
        assert!(
            asked.is_err(),
            "the holder keeps its row while a backup may still capture it"
        );

        apply_test_domain_status(&unit.runtime, &domain, DomainStatus::Running, 2);
        let asked = timeout(Duration::from_secs(30), unit.asked_to_forget())
            .await
            .assured("the unit asks the row's holder once the domain runs again");
        assert_eq!((asked.key, asked.holder), (key, holder));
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
            .step(epoch, beta.clone(), PartitionClaimStep::Release)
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
            .step(epoch, beta.clone(), PartitionClaimStep::Release)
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
            .step(epoch, beta.clone(), PartitionClaimStep::Forget)
            .await
            .assured("the holder forgets the row its claimant installed");
        assert_eq!(forgotten, PartitionClaimOutcome::Forgotten);
        assert!(holder.state.read().record(&beta).is_none());
        assert!(!holder.state.read().holds_row(&beta));
        assert_eq!(
            holder.pending(),
            0,
            "a forgotten key leaves the holder's holdings"
        );
        let after = holder
            .step(epoch, beta, PartitionClaimStep::Release)
            .await
            .assured("a forgotten key is answered");
        assert_eq!(after, PartitionClaimOutcome::NotHeld);
    }

    #[nervix_primitives::test]
    async fn a_holder_refuses_a_step_of_another_epoch_or_for_a_key_of_its_own_unit() {
        let mut holder = Holder::new().await;
        let beta = string_branch_key("tenant", "beta");
        let next = transition().epoch.next();
        assert!(
            holder
                .step(next, beta.clone(), PartitionClaimStep::Forget)
                .await
                .is_err(),
            "a holder in another epoch is not ready for the step"
        );
        // Eight partitions place `gamma` in partition 1, this holder's own unit.
        let gamma = string_branch_key("tenant", "gamma");
        assert!(
            holder
                .step(transition().epoch, gamma, PartitionClaimStep::Forget)
                .await
                .is_err(),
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
        let inherited = |count| {
            RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(count))
        };
        let inheriting = UnitPartitionTransition {
            current: inherited(nonzero_ext::nonzero!(8u16)),
            previous: inherited(nonzero_ext::nonzero!(4u16)),
            ..transition()
        };
        for (transition, once_located) in [
            (inheriting, StateOrigin::Own),
            (transition(), StateOrigin::Unknown),
        ] {
            let mut unit = Holder::in_transition(Runtime::default(), transition).await;
            assert_eq!(unit.origin_of(&beta), Some(StateOrigin::Unknown));

            let located = RowClaimProgress::Located {
                key: beta.clone().assured("the test key is one branch's"),
                result: Ok(None),
            };
            unit.moves.progress(&unit.runtime, located);
            assert_eq!(unit.origin_of(&beta), Some(once_located));
        }
    }

    /// A statement drops the rows a unit still has. The one it gave away is the claimant's to
    /// change from then on, and stays readable until the claimant stored its own.
    #[nervix_primitives::test]
    async fn a_row_is_dropped_where_it_is_held_and_left_alone_once_it_was_given_away() {
        let beta = string_branch_key("tenant", "beta");
        let epoch = transition().epoch;

        let mut holder = Holder::new().await;
        assert!(!holder.moves.gave_away(&holder.state, &beta));
        assert_eq!(holder.drop_record(&beta).await, RecordEnd::Dropped);
        let released = holder
            .step(epoch, beta.clone(), PartitionClaimStep::Release)
            .await
            .assured("the holder answers for a row it lost");
        assert_eq!(
            released,
            PartitionClaimOutcome::NotHeld,
            "a dropped row does not reach the unit that claims the key"
        );

        let mut holder = Holder::new().await;
        holder
            .step(epoch, beta.clone(), PartitionClaimStep::Release)
            .await
            .assured("the holder releases the row it holds");
        assert!(holder.moves.gave_away(&holder.state, &beta));
        assert_eq!(holder.drop_record(&beta).await, RecordEnd::GivenAway);
        assert!(holder.state.read().holds_row(&beta));
        holder
            .step(epoch, beta.clone(), PartitionClaimStep::Forget)
            .await
            .assured("the holder forgets the row its claimant installed");
        assert!(!holder.moves.gave_away(&holder.state, &beta));
    }

    /// A branch can lose its row, or take in a newer one, after a statement judged the row. The
    /// statement drops the page's rows all the same, tells which one was gone already, and leaves
    /// the newer row where it is.
    #[nervix_primitives::test]
    async fn a_page_drops_exactly_the_rows_it_judged_and_tells_which_was_gone() {
        async fn keep(holder: &mut Holder, key: &Option<BranchKey>, value: &str, at: i64) {
            holder
                .runtime
                .apply_materialized_stream_records(&mut holder.state, key, [row(value, at)])
                .await
                .assured("the holder can update a row of its unit");
        }

        let mut holder = Holder::new().await;
        let [gone, held, renewed] =
            ["gamma", "beta", "eta"].map(|tenant| string_branch_key("tenant", tenant));
        keep(&mut holder, &gone, "judged", 7).await;
        keep(&mut holder, &renewed, "judged", 7).await;
        let judged = [&gone, &held, &renewed].map(|key| {
            holder
                .state
                .read()
                .published_record(key)
                .assured("the unit keeps a row for each of the page's keys")
        });
        holder
            .state
            .remove_key(&gone)
            .assured("the test relay's assignment stays authoritative");
        keep(&mut holder, &renewed, "newer", 8).await;

        let ends = holder
            .runtime
            .drop_materialized_records(&mut holder.state, Some(&holder.moves), &judged)
            .await
            .assured("the test relay's assignment stays authoritative");

        assert_eq!(
            ends,
            [RecordEnd::Absent, RecordEnd::Dropped, RecordEnd::Dropped]
        );
        let records = holder.state.read();
        assert!(!records.holds_row(&gone));
        assert!(!records.holds_row(&held));
        let stays = records
            .published_record(&renewed)
            .assured("a row that arrived after the judged one stays");
        assert!(!stays.same_record(&judged[2]));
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
