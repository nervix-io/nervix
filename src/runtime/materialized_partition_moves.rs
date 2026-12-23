//! A materialized relay unit's part in moving branch keys between units while its parametrizer's
//! partition count changes.
//!
//! Layer: data plane.
//!
//! - **Owns.** A holder's release of one key's row and its forget of several; a claimant unit's
//!   catalog reads, parked batches and row claims; the tasks that read catalogs, claim and forget
//!   rows; when a claimed row's holder may forget it, and when a forget is confirmed; the form a
//!   released row travels in; and the unit's published holdings.
//! - **Depends on.** The unit's replicated materialized state with the revisions this node has
//!   persisted of it, the wait for one of them, the unit's branch registry, the Arrow body codec,
//!   the interconnect claim exchange and the unit's partition transition.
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
use nervix_execution::MemoryClass;
use nervix_interconnect::{
    PartitionCatalogKey, PartitionClaimOutcome, PartitionClaimSubject, ReleasedKey, ReleasedRow,
    RemoteOperationFailure, RemoteOperationSubject,
};
use nervix_models::{
    DomainName, DomainNodeRef, DomainNodeUnitRef, NodeRef, PartitionEpochNumber, Unit,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, DropGuard, StdArc, mpsc},
    time::Instant,
};
use nervix_recovery::NoReceiver as _;
use tracing::{debug, warn};

use super::{
    BranchKey, BranchScope, MaterializedRelayStateOriginator, MaterializedRelayStateRead,
    NodeQuiesceWorkGuard, RelayInteractionCommand, RelayRecordBatch, Runtime,
    materialized_state::PublishedMaterializedRow,
    partition_claims::{
        CatalogResolution, CatalogedKey, ClaimAdmission, ClaimRetries, ClaimStart, ForgetPage,
        ForgetPages, PartitionClaimError, PartitionClaimant, ReadCatalog, RetryStep,
        UnitPartitionTransition,
    },
    partition_holdings::{ForgetAdmission, HolderReply, HoldingsTracker, ask_holder},
    stored_revision::{StoredRevision, StoredRevisions},
};
use crate::runtime_schema::{RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow};

/// What a materialized relay unit's state task is asked while its parametrizer moves keys.
pub(super) enum RelayStateCommand {
    /// A claimant asks this unit, which may hold rows outside their partition, to release one of
    /// them or to forget some.
    PartitionKey(RowHolderRequest),
    /// A claim task this unit started reports its progress.
    PartitionClaim(RowClaimProgress),
    /// The partition transition of the relay's parametrizer retired: every row lies in its
    /// partition, so the unit stops claiming rows and applies the batches it parked.
    TransitionRetired,
}

impl RelayInteractionCommand for RelayStateCommand {}

/// A command for the unit that holds the rows a claimant took over or takes over.
pub(super) struct RowHolderRequest {
    /// The epoch the claimant claims in; a holder in another epoch is not ready for it.
    pub(super) epoch: PartitionEpochNumber,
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
    /// Delete the rows of `keys`. The holder answers with the wait for a persisted revision of its
    /// state without them, and whoever asked confirms the forget only once that wait ended.
    Forget {
        keys: Vec<PartitionCatalogKey>,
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
    Released,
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
        result: error_stack::Result<Option<RuntimeRow>, PartitionClaimError>,
    },
    /// The holder of `page` confirmed that it forgot the rows of the page's keys, or why it did
    /// not.
    Forgotten {
        page: ForgetPage,
        result: error_stack::Result<(), PartitionClaimError>,
    },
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

/// A row claimed from its holder, to install before anything else of its key.
pub(super) struct ClaimedRow {
    pub(super) key: BranchKey,
    pub(super) holder: Unit,
    pub(super) row: RuntimeRow,
}

/// What one claim task's progress settled: the row to install first, when one was claimed, and the
/// batches it released, in arrival order.
#[derive(Default)]
pub(super) struct SettledRows {
    pub(super) claimed: Option<ClaimedRow>,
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
    /// Refuses the forgets that come while a planned move has the unit frozen.
    forgets: ForgetAdmission,
    retries: ClaimRetries,
    /// The rows claimed into this unit, in the order they were installed, while this node has not
    /// persisted them.
    unpersisted: Vec<UnpersistedClaim>,
    /// The persisted revisions the forgets of rows this unit gave away wait for.
    stored: StoredRevisions,
    /// The state task's own command channel, which claim tasks report their progress through.
    commands: mpsc::Sender<RelayStateCommand>,
    /// Requests borrow this lifetime so their encoders stop with the holding unit's moves.
    releases: CancellationToken,
    _releases_end: DropGuard,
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
            transition,
        } = moving;
        let unit = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), entity.kind, entity.identifier.clone()),
            transition.unit,
        );
        let forgets = ForgetAdmission::of(runtime, unit.clone());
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
            forgets,
            retries: ClaimRetries::new(),
            unpersisted: Vec::new(),
            stored: StoredRevisions::new(),
            commands,
            releases,
            _releases_end: releases_end,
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

    /// When the unit next has a failed step to try again or claimed rows to check for persistence.
    pub(super) fn next_wake(&self) -> Option<Instant> {
        self.retries.next_due()
    }

    fn publish(&self) {
        self.holdings
            .publish(self.claimant.claiming(), self.claimant.waiting());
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
            ClaimAdmission::Parked {
                start: ClaimStart::Nothing,
            } => {}
            ClaimAdmission::Parked {
                start: ClaimStart::Locate,
            } => self.spawn_locate(runtime, concrete),
            ClaimAdmission::Parked {
                start: ClaimStart::CatalogRead,
            } => self.spawn_catalog_read(runtime),
            ClaimAdmission::Parked {
                start: ClaimStart::Claim { holder },
            } => self.spawn_claim(runtime, concrete, holder),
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
        nervix_primitives::task::spawn(async move {
            let result = runtime
                .locate_partition_key(&domain, &entity, &transition, &key)
                .await;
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
        nervix_primitives::task::spawn(async move {
            let result = runtime
                .read_partition_catalog(&domain, &entity, &transition)
                .await;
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
        nervix_primitives::task::spawn(async move {
            let result = runtime.claim_materialized_row(&subject, schema, &key).await;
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

    fn spawn_forget(&self, runtime: &Runtime, page: ForgetPage) {
        let runtime = runtime.clone();
        let subject = self.subject(page.holder);
        let commands = self.commands.clone();
        nervix_primitives::task::spawn(async move {
            let result = runtime.request_partition_forget(&subject, &page).await;
            commands
                .send(RelayStateCommand::PartitionClaim(
                    RowClaimProgress::Forgotten { page, result },
                ))
                .await
                .means_shutdown("materialized relay unit awaiting a row forget");
        });
    }

    /// Tries every failed step whose time came again.
    pub(super) fn wake(&mut self, runtime: &Runtime) {
        let now = Instant::now();
        for step in self.retries.take_due(now) {
            match step {
                RetryStep::Locate { key } => self.spawn_locate(runtime, key),
                RetryStep::CatalogRead => {
                    if self.claimant.start_catalog_read() {
                        self.spawn_catalog_read(runtime);
                    }
                }
                RetryStep::Claim { key, holder } => self.spawn_claim(runtime, key, holder),
                RetryStep::Forget { page } => self.spawn_forget(runtime, page),
            }
        }
    }

    /// Whether something waits for this node to persist a revision of the unit's state: a claimed
    /// row, before its holder is asked to forget it, or a forget, before it is confirmed. The state
    /// task then wakes on every raise of the persisted revision.
    pub(super) fn awaits_persistence(&self) -> bool {
        !self.unpersisted.is_empty() || self.stored.is_awaited()
    }

    /// Takes note of the newest revision of `state` this node has persisted. The holder of every
    /// claimed row it holds is asked to forget the row, and every forget of a row it no longer
    /// holds is confirmed. The rows this unit forgot leave its published holdings together, once
    /// the newest of them is persisted as gone.
    ///
    /// A node without a state store persists nothing. No row outlives its process there, so
    /// nothing waits.
    pub(super) async fn persisted(
        &mut self,
        runtime: &Runtime,
        state: &MaterializedRelayStateRead,
    ) {
        let persisted = if runtime.inner.state_store.is_some() {
            state.persisted_lsm()
        } else {
            Some(state.current_lsm())
        };
        let Some(persisted) = persisted else {
            return;
        };
        self.forget_persisted(runtime, persisted).await;
        if self.holdings.observe_stored(persisted) {
            self.publish();
        }
        self.stored.observe(persisted);
    }

    /// Asks the holder of every claimed row that the revision `persisted` holds to forget it.
    async fn forget_persisted(&mut self, runtime: &Runtime, persisted: u64) {
        // The state's revision never goes back, so the rows installed first are persisted first.
        let covered = self
            .unpersisted
            .partition_point(|claim| claim.revision <= persisted);
        let mut pages = ForgetPages::new(runtime.executor());
        for claim in self.unpersisted.drain(..covered) {
            nervix_primitives::task::consume_budget().await;
            pages.add(&claim.key, claim.holder);
        }
        for page in pages.into_pages() {
            self.spawn_forget(runtime, page);
        }
    }

    /// Records that the row claimed for `key` from `holder` is installed here at `revision`; its
    /// holder forgets it once that revision is persisted.
    pub(super) async fn installed(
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
            holder: claimed.holder,
            revision,
        });
        self.persisted(runtime, state).await;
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
                warn!(domain = self.domain.as_str(), relay = self.entity.identifier.as_str(), error = %format_args!("{error:#}"), "demanded materialized key lookup failed");
                self.retries.later(RetryStep::Locate { key });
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
                warn!(
                    domain = self.domain.as_str(),
                    relay = self.entity.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "partition catalog read failed; parked batches wait for the next attempt"
                );
                self.claimant.catalog_failed();
                self.retries.later(RetryStep::CatalogRead);
            }
            RowClaimProgress::Claimed {
                key,
                holder,
                result: Ok(row),
            } => {
                settled.batches.extend(self.claimant.claim_settled(&key));
                self.claim_queued(runtime);
                self.publish();
                if let Some(row) = row {
                    settled.claimed = Some(ClaimedRow { key, holder, row });
                }
            }
            RowClaimProgress::Claimed {
                key,
                holder,
                result: Err(error),
            } => {
                warn!(
                    domain = self.domain.as_str(),
                    relay = self.entity.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "row claim failed; the key's batches wait for the next attempt"
                );
                // A claim that already settled has nothing waiting for it.
                if self.claimant.claim_holder(&key).is_some() {
                    self.retries.later(RetryStep::Claim { key, holder });
                }
            }
            RowClaimProgress::Forgotten { result: Ok(()), .. } => {}
            RowClaimProgress::Forgotten {
                page,
                result: Err(error),
            } => {
                debug!(
                    domain = self.domain.as_str(),
                    relay = self.entity.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "row forget failed; it is tried again"
                );
                self.retries.later(RetryStep::Forget { page });
            }
        }
        settled
    }

    /// Takes a holder step in the same order as the unit's other requests and row updates. The
    /// requester encodes the capture between the two release steps, and waits for a forget to be
    /// persisted, so neither holds up the unit's other work.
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
        match request.step {
            RowHolderStep::CaptureRelease { key, reply } => {
                let capture = self
                    .require_moving(&key)
                    .map(|()| self.capture_release(state.read(), &key));
                reply.answer(capture);
            }
            RowHolderStep::ConfirmRelease {
                key,
                capture,
                reply,
            } => {
                let confirmation = self
                    .require_moving(&key)
                    .map(|()| self.confirm_release(state.read(), &key, capture));
                reply.answer(confirmation);
            }
            RowHolderStep::Forget { keys, reply } => {
                reply.answer(self.forget_rows(runtime, state, keys).await);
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

    /// Deletes the rows of `keys` and answers with the wait for a persisted revision of the unit's
    /// state without them, which this node then saves at once.
    ///
    /// The wait counts from the revision the state is at now, also when every row had left it
    /// before: until that is persisted too, a crash could bring one back. The same goes for the
    /// rows deleted before a key that ends the whole request.
    ///
    /// A unit that a planned move has frozen deletes nothing and is not ready, because its next
    /// owner starts from the rows the move captured.
    async fn forget_rows(
        &mut self,
        runtime: &Runtime,
        state: &mut MaterializedRelayStateOriginator,
        keys: Vec<PartitionCatalogKey>,
    ) -> Result<StoredRevision, RemoteOperationFailure> {
        let Some(work) = self.forgets.begin() else {
            return Err(RemoteOperationFailure::not_ready(self.operation()));
        };
        let deleted = self.delete_rows(runtime, state, keys).await;
        drop(work);
        let revision = state.read().current_lsm();
        self.holdings
            .leave_once_stored(revision, |key| state.read().holds_row(&Some(key.clone())));
        let stored = self.stored.wait_for(revision);
        state.request_save(revision);
        self.persisted(runtime, state.read()).await;
        deleted.map(|()| stored)
    }

    /// Deletes the row of every key of `keys`, up to the first one no claimant may name.
    async fn delete_rows(
        &self,
        runtime: &Runtime,
        state: &mut MaterializedRelayStateOriginator,
        keys: Vec<PartitionCatalogKey>,
    ) -> Result<(), RemoteOperationFailure> {
        for named in keys {
            nervix_primitives::task::consume_budget().await;
            let key = BranchKey::from_remote_key(named.key).map_err(|error| {
                RemoteOperationFailure::failed(self.operation(), format!("{error:#}"))
            })?;
            self.require_moving(&key)?;
            runtime
                .delete_materialized_stream_key(state, &key)
                .map_err(|error| {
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
        ReleaseConfirmation::Released
    }

    /// Drops from the published holdings every key this unit no longer holds a row for because the
    /// parametrizer partition removed its branch. While a row the unit forgot is not persisted as
    /// gone, they all stay published until it is.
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
                    step: RowHolderStep::ConfirmRelease {
                        key: key.clone(),
                        capture,
                        reply,
                    },
                })
            })
            .await?;
            match confirmation {
                ReleaseConfirmation::Released => {
                    return Ok(PartitionClaimOutcome::Released(ReleasedKey::Row(row)));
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
    ) -> error_stack::Result<Option<RuntimeRow>, PartitionClaimError> {
        let released = match self.request_partition_release(subject, key).await? {
            PartitionClaimOutcome::NotHeld => return Ok(None),
            PartitionClaimOutcome::Released(ReleasedKey::Row(released)) => released,
            PartitionClaimOutcome::Released(ReleasedKey::Branch(_)) => {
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
        Ok(Some(row))
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_interconnect::RuntimeState;
    use nervix_models::{
        ModelKind, ModelName, ParametrizerName, ResolvedParametrizerPartitions, SchemaFingerprint,
        Timestamp,
    };

    use super::{super::RuntimeStatePlacement, *};
    use crate::{
        runtime::{RelayPartitioning, test_fixtures::string_branch_key},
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
        moves: MaterializedPartitionMoves,
        released: RuntimeRow,
    }

    impl Holder {
        async fn new() -> Self {
            let runtime = Runtime::default();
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
            let (commands, _command_rx) = mpsc::channel(1);
            let moving = MovingRelayUnit {
                domain,
                entity: entity(),
                schema: state.read().schema().clone(),
                transition: transition(),
            };
            let moves = state.read().with_held_keys(|held| {
                MaterializedPartitionMoves::begin(&runtime, moving, held, commands, 4)
            });
            Self {
                runtime,
                state,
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
                        step: RowHolderStep::Forget { keys: named, reply },
                    })
                }),
            )
            .await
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
        let PartitionClaimOutcome::Released(ReleasedKey::Row(released)) = released else {
            panic!("the holder released something other than the key's row");
        };
        let again = holder
            .release(epoch, &beta)
            .await
            .assured("a release asked again is answered again");
        assert_eq!(
            again,
            PartitionClaimOutcome::Released(ReleasedKey::Row(released.clone())),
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
        assert!(
            forgotten.reached().await,
            "no row outlives the process of a node without a state store, so nothing waits there"
        );
        assert!(holder.state.read().record(&beta).is_none());
        assert!(!holder.state.read().holds_row(&beta));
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

    /// A holder that a planned move had frozen says nothing once the move is given up: what it
    /// holds did not change. So a claimant whose forget was refused asks again by itself.
    #[nervix_primitives::test]
    async fn a_claimant_asks_again_by_itself_after_its_holder_was_not_ready_to_forget() {
        let runtime = Runtime::default();
        let (commands, mut reports) = mpsc::channel(1);
        let holder = transition().unit;
        let moving = MovingRelayUnit {
            domain: DomainName::parse("payments").assured("the test domain is valid"),
            entity: entity(),
            schema: row("ready", 7).arrow_schema(),
            transition: UnitPartitionTransition {
                unit: Unit::partition(5),
                ..transition()
            },
        };
        let mut claimant =
            MaterializedPartitionMoves::begin(&runtime, moving, std::iter::empty(), commands, 4);
        let Some(RelayStateCommand::PartitionClaim(RowClaimProgress::CatalogRead(_))) =
            reports.recv().await
        else {
            panic!("a unit of the current count first reads the catalogs of the others");
        };

        let beta = string_branch_key("tenant", "beta").assured("the test key has a field");
        let asked = ForgetPage::of(&beta, holder);
        let refusal = Report::new(PartitionClaimError::Refused {
            entity: entity(),
            unit: holder,
            failure: RemoteOperationFailure::not_ready(claimant.operation()),
        });
        claimant.progress(
            &runtime,
            RowClaimProgress::Forgotten {
                page: asked.clone(),
                result: Err(refusal),
            },
        );

        let next_attempt = claimant
            .next_wake()
            .assured("the claimant tries the refused forget again");
        nervix_primitives::time::sleep_until(next_attempt).await;
        claimant.wake(&runtime);
        let Some(RelayStateCommand::PartitionClaim(RowClaimProgress::Forgotten { page, .. })) =
            reports.recv().await
        else {
            panic!("the claimant asks its holder once more");
        };
        assert_eq!(page, asked, "the holder is asked to forget the same rows");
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
