//! Tests of a live cut whose domain changes, or whose owner fails, while the owner reads it.
//!
//! Layer: test harness.
//! - **Owns.** That a live cut answers with one attempt its domain held still for, that an owner's
//!   failure ends the cut only when the domain held still, and that no other attempt leaves
//!   anything in staging.
//! - **Depends on.** A one-node service with a running domain, the gate between an owner's
//!   schedule and the state it reads, and the node's staging quota.
//! - **Must not know.** How an owner reads a state, or how the archive is assembled.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::future::{Either, join, select};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::backup::CapturedStateSectionKind;
use nervix_models::{DataPlaneSettings, ModelName};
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
    runtime::{Runtime, RuntimeEnvironment, RuntimeSettings},
};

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

    /// Takes all that is free of the node's staging quota, so the owner can stage nothing while
    /// this is held. The rows a relay last wrote can keep a part of the quota.
    async fn take_staging_room(&self) -> Vec<StagedSnapshotWriter> {
        let runtime = &self.service().inner.runtime;
        let mut room = Vec::new();
        let mut length = DataPlaneSettings::default().snapshot_staging_bytes();
        while length > 0 {
            while let Ok(writer) = runtime.try_stage_artifact(length).await {
                room.push(writer);
            }
            length /= 2;
        }
        room
    }

    /// The coordination every staged section belongs to, and the section's path.
    fn staged(&self) -> Vec<(CoordinationIdentity, String)> {
        self.service()
            .inner
            .captured_backup_sections
            .iter()
            .map(|stage| (stage.key().coordination.clone(), stage.key().path.clone()))
            .collect()
    }

    /// Checks that `captured` is the domain after its change, whole, and all that is staged, and
    /// releases it.
    async fn assert_captured_after_the_change(&self, captured: &LiveCapture) {
        let [inventory] = captured.inventories.as_slice() else {
            panic!("one node owns the whole domain");
        };
        let mut described: Vec<&str> = inventory
            .sections
            .iter()
            .filter(|section| section.kind == CapturedStateSectionKind::MaterializedDescriptor)
            .map(|section| section.path.as_str())
            .collect();
        described.sort_unstable();
        let [added, kept] = described.as_slice() else {
            panic!("the owner staged the state of both relays: {described:?}");
        };
        assert!(added.contains("added"), "{described:?}");
        assert!(kept.contains("kept"), "{described:?}");
        let scheduled = captured
            .configuration
            .schedule
            .domain(&self.domain)
            .assured("the captured domain has Models");
        let relay = NodeRef::new(ModelKind::Relay, named::<ModelName>("added"));
        assert!(
            scheduled.schedule.nodes.get(&relay).is_some(),
            "the configuration is the one the owner's state belongs to"
        );
        for (coordination, path) in self.staged() {
            assert_eq!(
                coordination, inventory.coordination,
                "'{path}' stayed staged after the attempt it belongs to"
            );
        }
        self.service()
            .release_captured_sections(&captured.inventories)
            .await;
        assert!(self.staged().is_empty());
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
    let execution = test_execution_reference();
    let capture = running
        .service()
        .capture_live_domain(&execution, &running.domain);
    let change = async {
        running.wait_for_held_owner().await;
        running.change().await;
        running.release_owner();
    };

    let (captured, ()) = join(capture, change).await;

    let captured = captured.assured("the domain held still for the second attempt");
    running.assert_captured_after_the_change(&captured).await;
    running.stop();
}

#[nervix_primitives::test]
async fn an_owners_failure_does_not_count_when_its_domain_changed_meanwhile() {
    let running = RunningDomain::start().await;
    running.hold_owner();
    let execution = test_execution_reference();
    let capture = Box::pin(
        running
            .service()
            .capture_live_domain(&execution, &running.domain),
    );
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
    running.assert_captured_after_the_change(&captured).await;
    running.stop();
}

#[nervix_primitives::test]
async fn an_owners_failure_ends_a_live_cut_whose_domain_held_still() {
    let running = RunningDomain::start().await;
    let room = running.take_staging_room().await;

    let captured = running
        .service()
        .capture_live_domain(&test_execution_reference(), &running.domain)
        .await;

    let Err(failure) = captured else {
        panic!("an owner without staging room captures nothing");
    };
    assert!(
        matches!(
            failure.current_context(),
            BackupError::CaptureDomain { domain, .. } if *domain == running.domain
        ),
        "{failure:#}"
    );
    let cause = format!("{failure:#}");
    assert!(cause.contains("state staging quota is full"), "{cause}");
    assert!(running.staged().is_empty());
    drop(room);
    running.stop();
}
