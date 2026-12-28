//! Layer: test harness.
//!
//! - **Owns.** Tests for materialized branch rows during partition moves and their recovery.
//! - **Depends on.** The production materialized partition move owner and its test fixtures.
//! - **Must not know.** How callers schedule or place the units outside these tests.

use futures_util::FutureExt as _;
use meticulous::OptionExt as _;
use nervix_branches::{EpochLifetimes, KeyHold, StateOrigin};
use nervix_interconnect::{PartitionCatalogStatus, RuntimeState};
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
    let inherited =
        |count| RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(count));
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
                        confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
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
            .progress(&self.unit.runtime, &self.unit.state, progress)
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
        let RelayStateCommand::PartitionClaim(RowClaimProgress::Forgotten { page, .. }) = report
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
            .progress(&self.unit.runtime, &self.unit.state, progress);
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

/// A new owner of a claimed row must resume a holder's pending replica-confirmed removal even
/// when the holder has already saved that the row is gone locally.
#[nervix_primitives::test]
async fn a_restored_row_finishes_a_former_holders_pending_replica_removal() {
    let mut claimant = Claimant::following_a_topic().await;
    claimant.place_holder();
    let key = beta();
    let holder = transition().unit;
    let mut catalog = ReadCatalog::default();
    catalog.insert_with_status(
        key.fingerprint(),
        CatalogedKey {
            key: key.clone(),
            holder,
        },
        PartitionCatalogStatus::AwaitingReplicaRemoval,
    );

    claimant.report(RowClaimProgress::CatalogRead(Ok(catalog)));
    assert!(
        claimant.asks_for_an_offer(),
        "the new owner must offer its restored row before clearing the former holder's replica"
    );
    assert_eq!(claimant.next_forget().await, ForgetPage::of(&key, holder));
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
        unit.moves.progress(&unit.runtime, &unit.state, located);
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
