//! Tests of a live cut whose domain changes, or whose owner fails, while the owner reads it.
//!
//! Layer: test harness.
//! - **Owns.** That a live cut answers with one attempt its domain held still for, that an owner's
//!   failure ends the cut only when the domain held still, that neither another attempt nor a pass
//!   that is cut off leaves anything in staging, and that a count of the domain needs neither.
//! - **Depends on.** A one-node service with a running domain, the gate between an owner's
//!   schedule and the state it reads, and the node's staging area.
//! - **Must not know.** How an owner reads a state, or how the archive is assembled.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::future::{Either, join, select};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::backup::CapturedStateSectionKind;
use nervix_models::ModelName;
use nervix_primitives::time::timeout;
use nervix_recovery::Discarded as _;

use super::*;
use crate::{
    application::{
        subscription::SessionSubscriptions,
        test_fixtures::{
            TestService, build_test_service_inner, named, test_command_request,
            test_execution_reference,
        },
    },
    runtime::{Runtime, RuntimeEnvironment, RuntimeSettings, StagingClaim, StagingNeed},
};

/// How long a test waits for room that nothing it left held can keep.
const PROGRESS: Duration = Duration::from_secs(20);

/// The default domain of a one-node service, running with the materialized relay `kept`.
struct RunningDomain {
    fixture: TestService,
    faults: crate::FaultInjection,
    domain: DomainName,
    owner: ClusterNodeName,
    /// Holds the node database an owner reads its stored state from.
    _state: tempfile::TempDir,
}

impl RunningDomain {
    async fn start() -> Self {
        let faults = crate::FaultInjection::default();
        let state = tempfile::tempdir().assured("the fixture's state directory opens");
        let database = fjall::Database::builder(state.path())
            .open()
            .assured("the fixture's node database opens");
        let environment = RuntimeEnvironment {
            db: Some(database),
            fault_injection: faults.clone(),
            ..RuntimeEnvironment::transient(nervix_execution::Executor::default())
        };
        let runtime = Runtime::with_environment(environment, RuntimeSettings::default())
            .assured("the fixture's runtime opens its state store");
        let (fixture, _consensus) = build_test_service_inner(true, None, runtime).await;
        let node = &fixture.service.inner;
        // An owner archives only state that is assigned to it, and a node knows itself among the
        // assigned ones only once it has joined its cluster.
        node.runtime
            .attach_remote_dispatcher(node.cluster.clone(), node.interconnect.clone());
        let owner = node.consensus.local_node_id().clone();
        let running = Self {
            fixture,
            faults,
            domain: DomainName::parse("default").assured("the fixture domain name is valid"),
            owner,
            _state: state,
        };
        for statement in [
            "CREATE SCHEMA event ( id I64 );",
            "CREATE RELAY kept SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY \
             TIMESTAMP;",
            "START;",
        ] {
            running.execute(statement).await;
        }
        running
    }

    fn service(&self) -> &SessionServiceImpl {
        &self.fixture.service
    }

    /// Runs `statement` in the domain, as a client runs it.
    async fn execute(&self, statement: &str) {
        let mut subscriptions = SessionSubscriptions::new();
        let result = self
            .service()
            .test_command(
                test_command_request(statement, self.domain.as_str()),
                &mut subscriptions,
            )
            .await;
        assert!(result.succeeded(), "'{statement}' succeeds: {result:?}");
        subscriptions.stop_all().await;
    }

    /// Commits a change of the domain that gives its owner one more state to capture.
    async fn change(&self) {
        self.execute(
            "CREATE RELAY added SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY \
             TIMESTAMP;",
        )
        .await;
    }

    /// Holds the owner's next captures once it knows which state its schedule gives it, before it
    /// reads any of it.
    fn hold_owner(&self) {
        self.faults
            .hold_backup_copy(self.domain.clone(), self.owner.clone());
    }

    async fn wait_for_held_owner(&self) {
        self.faults
            .wait_for_held_backup_copy(&self.domain, &self.owner)
            .await;
    }

    fn release_owner(&self) {
        self.faults.release_backup_copy(&self.domain, &self.owner);
    }

    /// Starts a pass of a backup over the domain.
    fn begin(&self, purpose: CapturePurpose) -> CapturePass {
        self.service()
            .begin_capture_pass(purpose)
            .assured("the fixture transport issues a coordination identity")
    }

    /// Captures the domain for a live cut of `pass`.
    async fn capture(
        &self,
        pass: &mut CapturePass,
    ) -> error_stack::Result<CapturedDomain, BackupError> {
        let node = self.service();
        let budget = node.inner.runtime.domain_drain_timeout();
        node.capture_live_domain(&test_execution_reference(), &self.domain, budget, pass)
            .await
    }

    /// Takes the node's whole staging area for another operation, so the owner can stage nothing
    /// while the answer is held.
    async fn take_staging_room(&self) -> StagingClaim {
        let staging = self.service().inner.runtime.snapshot_staging();
        let claim = staging
            .claim(StagingNeed::of_file(staging.area_bytes()))
            .await
            .assured("the whole area is a possible size");
        claim.call_in().await;
        claim
    }

    /// Checks that nothing of `pass` stays in staging once it ended. What stayed would hold its room
    /// for good.
    async fn assert_leaves_nothing(&self, pass: CapturePass) {
        self.service().end_capture_pass(pass).await;
        let room = timeout(PROGRESS, self.take_staging_room()).await;
        assert!(room.is_ok(), "an attempt left something in staging");
    }

    /// The state descriptors of the relays the domain's one owner captured, in the order of their
    /// paths.
    fn described_relays(captured: &CapturedDomain) -> Vec<&str> {
        let [share] = captured.shares.as_slice() else {
            panic!("one node owns the whole domain");
        };
        let mut described: Vec<&str> = share
            .sections
            .iter()
            .filter(|section| section.kind == CapturedStateSectionKind::MaterializedDescriptor)
            .map(|section| section.path.as_str())
            .collect();
        described.sort_unstable();
        described
    }

    /// Checks that `captured` holds the one relay the domain starts with.
    fn assert_captured_before_a_change(&self, captured: &CapturedDomain) {
        let described = Self::described_relays(captured);
        let [kept] = described.as_slice() else {
            panic!("the schedule had one relay: {described:?}");
        };
        assert!(kept.contains("kept"), "{described:?}");
    }

    /// Checks that `captured` is the domain after its change, whole, and that its owner keeps that
    /// share for `pass`.
    fn assert_captured_after_the_change(&self, captured: &CapturedDomain, pass: &CapturePass) {
        let described = Self::described_relays(captured);
        let [added, kept] = described.as_slice() else {
            panic!("the owner staged the state of both relays: {described:?}");
        };
        assert!(added.contains("added"), "{described:?}");
        assert!(kept.contains("kept"), "{described:?}");
        let scheduled = captured
            .capture
            .schedule
            .domain(&self.domain)
            .assured("the captured domain has Models");
        let relay = NodeRef::new(ModelKind::Relay, named::<ModelName>("added"));
        assert!(
            scheduled.schedule.nodes.get(&relay).is_some(),
            "the configuration is the one the owner's state belongs to"
        );
        let kept = self
            .service()
            .inner
            .coordinated_captures
            .inventory(&pass.coordination, &self.domain)
            .assured("the owner keeps its share until the pass ends");
        assert_eq!(kept, captured.shares[0].sections);
    }

    fn stop(self) {
        let TestService {
            service,
            registry,
            path,
        } = self.fixture;
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }
}

#[nervix_primitives::test]
async fn a_live_cut_is_taken_again_when_its_domain_changed_while_its_owner_read_it() {
    let running = RunningDomain::start().await;
    running.hold_owner();
    let mut pass = running.begin(CapturePurpose::Stage);
    let change = async {
        running.wait_for_held_owner().await;
        running.change().await;
        running.release_owner();
    };

    let (captured, ()) = join(running.capture(&mut pass), change).await;

    let captured = captured.assured("the domain held still for the second attempt");
    running.assert_captured_after_the_change(&captured, &pass);
    running.assert_leaves_nothing(pass).await;
    running.stop();
}

#[nervix_primitives::test]
async fn an_owners_failure_does_not_count_when_its_domain_changed_meanwhile() {
    let running = RunningDomain::start().await;
    running.hold_owner();
    let mut pass = running.begin(CapturePurpose::Stage);
    let capture = Box::pin(running.capture(&mut pass));
    let attempts = Box::pin(async {
        running.wait_for_held_owner().await;
        running.change().await;
        let room = running.take_staging_room().await;
        // The first attempt goes on and finds no staging room; the second waits at its own gate.
        running.release_owner();
        running.hold_owner();
        running.wait_for_held_owner().await;
        drop(room);
        running.release_owner();
    });

    // A cut the first attempt's failure ended reaches no second attempt.
    let captured = match select(capture, attempts).await {
        Either::Left((captured, _attempts)) => captured,
        Either::Right(((), capture)) => capture.await,
    };

    let captured = captured.assured("the second attempt has staging room and an unchanged domain");
    running.assert_captured_after_the_change(&captured, &pass);
    running.assert_leaves_nothing(pass).await;
    running.stop();
}

#[nervix_primitives::test]
async fn an_owners_failure_ends_a_live_cut_whose_domain_held_still() {
    let running = RunningDomain::start().await;
    let room = running.take_staging_room().await;
    let mut pass = running.begin(CapturePurpose::Stage);

    let captured = running.capture(&mut pass).await;

    let Err(failure) = captured else {
        panic!("an owner without staging room captures nothing");
    };
    assert!(
        matches!(
            failure.current_context(),
            BackupError::StagingRoomShort { node } if *node == running.owner
        ),
        "{failure:#}"
    );
    drop(room);
    running.assert_leaves_nothing(pass).await;
    running.stop();
}

/// A node's stop cuts its backups off where they stand, without a word to anybody. What the node
/// kept for one goes with it, so nothing that still drains waits for that room.
#[nervix_primitives::test]
async fn a_backup_cut_off_by_its_nodes_stop_leaves_nothing_in_staging() {
    let running = RunningDomain::start().await;
    let staging = running.service().inner.runtime.snapshot_staging();
    let whole = StagingNeed::of_file(staging.area_bytes()).mebibytes();
    let mut pass = running.begin(CapturePurpose::Stage);
    let captured = running
        .capture(&mut pass)
        .await
        .assured("the domain holds still");
    running.assert_captured_before_a_change(&captured);
    drop(captured);
    assert!(
        !staging.can_promise(whole),
        "the owner keeps its share for the pass"
    );

    drop(pass);

    assert!(
        staging.can_promise(whole),
        "the owner gave its share back with the pass"
    );
    running.stop();
}

/// A backup counts what it could not stage while the staging area is full. The count only sizes the
/// room of the next cut, so it needs neither room nor a domain that holds still.
#[nervix_primitives::test]
async fn a_count_ends_with_its_owners_answers_although_its_domain_changed() {
    let running = RunningDomain::start().await;
    running.hold_owner();
    let mut pass = running.begin(CapturePurpose::Measure);
    let change = async {
        running.wait_for_held_owner().await;
        running.change().await;
        let room = running.take_staging_room().await;
        running.release_owner();
        room
    };

    let (counted, room) = join(running.capture(&mut pass), change).await;

    let counted = counted.assured("the owner counts its state in a full staging area");
    running.assert_captured_before_a_change(&counted);
    assert!(
        matches!(
            counted.shares[0].answer,
            DomainStateCapture::Measured { .. }
        ),
        "a count stages nothing"
    );
    drop(room);
    running.assert_leaves_nothing(pass).await;
    running.stop();
}
