//! Steps that restore archives into a cluster, replace a scenario's cluster with a fresh one, and
//! compare what a restore recreated with what the archive's source held.
//!
//! Layer: test harness.
//! - **Owns.** Restores the CLI runs and the checks of their reports, restore streams a scenario
//!   shapes itself, outcome recovery for explicit completion probes, archives altered to probe a
//!   restore's refusals, restore step pauses, the model
//!   and resource descriptions a scenario saves to compare across clusters and domains, and
//!   replacing a scenario's cluster with a fresh one.
//! - **Depends on.** The public CLI, the harness's own restore streams and sessions, the archive
//!   format's reader and writer, the fault injection a scenario arms, and the language layer to
//!   read an archive's Plexus.
//! - **Must not know.** How the server stages, plans or applies a restore.

#[path = "../runtime/native_restore_inspection.rs"]
mod native_restore_inspection;

#[path = "../cluster_parameters/restore_policy.rs"]
mod restore_policy;

use std::os::unix::fs::OpenOptionsExt as _;

use bytes::Bytes;
use nervix_backup::{
    ArchiveLayout, ArchiveRecord, BackupManifest, BranchLifecycleRecord, SectionDigester,
    SectionPath, WasmStateDescriptor, WindowStateDescriptor,
};
use nervix_client_wire::{
    CommandDisposition, CommandOutcome as WireCommandOutcome, NodeEndpoints, OutcomeOrigin,
    RestoreDisposition, RestoreUploadFailure, UnknownOutcomeCause,
};
use nervix_models::{ResourceName, RestoreStep, SchemaFingerprint};
use nervix_primitives::task::AbortOnDropHandle;
use nervix_server::RestoreStagingKind;

use super::*;
use crate::common::{
    backup_phase::BackupPhase,
    cluster::node_name,
    command_recovery::LeaderRoutes,
    phase_deadline::PhaseDeadline,
    raw_session::{TestRestore, TestRestoreEnd, send_restore},
};

/// How long a restore waits at an armed pause before a scenario gives up on reaching it.
const RESTORE_PAUSE_TIMEOUT: Duration = Duration::from_secs(120);
/// The interval between attempts of one immutable restore request.
const RESTORE_RETRY_INTERVAL: Duration = Duration::from_millis(100);

/// A background request retains its immutable execution identity with the task that owns it.
#[derive(Debug)]
pub(crate) struct BackgroundRestore {
    reference: CommandExecutionReference,
    pub(super) task: AbortOnDropHandle<TestRestoreEnd>,
    observation: BackgroundRestoreObservation,
}

/// Raw replies and an explicitly requested completion observer have different assertion owners.
#[derive(Debug)]
enum BackgroundRestoreObservation {
    Raw {
        request: RestoreStreamRequest,
        pause_observed: bool,
    },
    OutcomeRecovery,
}

impl BackgroundRestore {
    /// How the background stream ended: a raw stream's own end, with the request a step may send
    /// again under its reference, or the outcome its completion probe learned.
    async fn ended(self) -> RestoreStreamEnd {
        let end = self
            .task
            .await
            .assured("the background restore task does not panic");
        match self.observation {
            BackgroundRestoreObservation::Raw { request, .. } => {
                RestoreStreamEnd::sent(end, request)
            }
            BackgroundRestoreObservation::OutcomeRecovery => {
                RestoreStreamEnd::learned_by_probe(end)
            }
        }
    }

    /// Reaches an execution pause without replacing the raw stream's received answer. A redirect
    /// can precede its first pause; a leadership-loss reply remains raw while setup alone recovers.
    async fn wait_for_pause(
        &mut self,
        paused: impl std::future::Future<Output = ()>,
        routes: LeaderRoutes,
    ) {
        let mut paused = std::pin::pin!(paused);
        let raw_end = nervix_primitives::time::timeout(RESTORE_PAUSE_TIMEOUT, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let ended = nervix_primitives::select! {
                    biased;
                    () = &mut paused => return None,
                    ended = &mut self.task => {
                        ended.assured("the background restore task does not panic")
                    }
                };
                let TestRestoreEnd::Replied(reply) = &ended else {
                    panic!("restore ended before its armed pause: {ended:?}");
                };
                let RestoreDisposition::Outcome(outcome) = &reply.disposition else {
                    panic!("restore upload was refused before its armed pause: {ended:?}");
                };
                assert_eq!(
                    outcome.execution_reference, self.reference,
                    "every pre-boundary attempt answers the original restore execution"
                );
                let BackgroundRestoreObservation::Raw {
                    request,
                    pause_observed,
                } = &mut self.observation
                else {
                    panic!("restore completion observer ended before its armed pause: {ended:?}");
                };
                if let CommandDisposition::NotLeader(redirect) = &outcome.disposition {
                    assert!(
                        !*pause_observed,
                        "a raw restore is not redirected after reaching its first pause: {ended:?}"
                    );
                    request.route_to(&routes, redirect.leader.as_ref());
                    append_cucumber_log_line(&format!(
                        "restore probe retry before pause: reference={}, route={}, end={ended:?}",
                        self.reference, request.server
                    ));
                    nervix_primitives::time::sleep(RESTORE_RETRY_INTERVAL).await;
                    let request = request.clone();
                    self.task = AbortOnDropHandle::new(nervix_primitives::task::spawn(async move {
                        stream_restore(&request, None, None).await
                    }));
                    continue;
                }
                assert!(
                    matches!(
                        &outcome.disposition,
                        CommandDisposition::OutcomeUnknown(UnknownOutcomeCause::LeadershipLost)
                    ),
                    "restore ended before its armed pause: {ended:?}"
                );
                append_cucumber_log_line(&format!(
                    "restore probe retains raw reply while approaching pause: reference={}, \
                     end={ended:?}",
                    self.reference
                ));
                let mut observer = AbortOnDropHandle::new(nervix_primitives::task::spawn(
                    request.clone().complete(routes.clone()),
                ));
                nervix_primitives::select! {
                    biased;
                    () = &mut paused => return Some(ended),
                    observed = &mut observer => {
                        let observed = observed.assured("the restore setup observer does not panic");
                        panic!(
                            "restore setup ended before its armed pause: {observed:?}; \
                             retained raw reply: {ended:?}"
                        );
                    }
                }
            }
        })
        .await
        .assured("restore reaches its armed pause within the original observation budget");
        if let Some(ended) = raw_end {
            // The observer advances only setup. Assertions still receive the exact wire reply.
            self.task =
                AbortOnDropHandle::new(nervix_primitives::task::spawn(async move { ended }));
        }
        if let BackgroundRestoreObservation::Raw { pause_observed, .. } = &mut self.observation {
            *pause_observed = true;
        }
    }
}

#[given("the restore coordinator uses remote placement in a multi-node cluster")]
async fn given_restore_uses_remote_placement(world: &mut ScenarioWorld) {
    if world.cluster().node_ids().len() > 1 {
        let leader = current_leader_node(world).await;
        world
            .cluster()
            .run_command(&leader, &world.domain, &format!("CORDON NODE {leader};"))
            .await
            .assured("the multi-node restore coordinator is excluded from execution placement");
    }
}

fn restored_work_placements(world: &ScenarioWorld) -> BTreeSet<String> {
    let status = world
        .last_command_output
        .as_deref()
        .assured("cluster status is read before inspecting restored placements");
    let mut placements = BTreeSet::new();
    for placement in scheduled_placements_for_domain(status, &world.domain) {
        let ScheduledPlacement {
            owner,
            mut replicas,
        } = ScheduledPlacement::from_status(
            status,
            &world.domain,
            &placement.kind,
            &placement.name,
        )
        .assured("each scheduled entry has its public placement");
        replicas.sort_unstable();
        // The fingerprint writes a unit no node owns the way the status does.
        let owner = owner.unwrap_or("-");
        placements.insert(format!(
            "kind={} name={} owner={} replicas={}",
            placement.kind,
            placement.name,
            owner,
            replicas.join(",")
        ));
    }
    placements
}

#[then(
    expr = "the last cluster status placements of restored work are saved as placeholder {string}"
)]
fn then_save_restored_work_placements(world: &mut ScenarioWorld, placeholder: String) {
    let placements = restored_work_placements(world);
    assert!(!placements.is_empty(), "restore installed scheduled work");
    world.placeholders.insert(
        placeholder,
        placements.into_iter().collect::<Vec<_>>().join("\n"),
    );
}

#[then(
    expr = "the last cluster status preserves restored work placements from placeholder {string}"
)]
fn then_restored_work_placements_are_preserved(world: &mut ScenarioWorld, placeholder: String) {
    let current = restored_work_placements(world);
    let expected = world
        .placeholders
        .get(&placeholder)
        .assured("the restored placements are saved before restart");
    for placement in expected.lines() {
        assert!(
            current.contains(placement),
            "restart changed restored ownership or replicas: expected {placement}; got {current:?}"
        );
    }
}

#[given(
    expr = "node {string} has a state-counting WASM fixture with {int} MiB saves in resource \
            directory {string}"
)]
async fn given_large_guest_save(
    world: &mut ScenarioWorld,
    node: String,
    mebibytes: usize,
    placeholder: String,
) {
    assert!(
        (1..=48).contains(&mebibytes),
        "the fixture fits the guest memory limit"
    );
    let bytes = mebibytes
        .checked_mul(1024 * 1024)
        .assured("the fixture size is bounded");
    crate::place_generated_wasm_processor_fixture(
        world,
        &node,
        &placeholder,
        crate::state_counting_wasm_fixture_with_size("filtered_metrics", bytes),
    )
    .await;
}

#[when(
    expr = "round {int} of Kafka messages for {int} restore tenants is published to topic {string}"
)]
async fn when_restore_tenant_round_is_published(
    world: &mut ScenarioWorld,
    round: u32,
    tenants: usize,
    topic: String,
) {
    let topic = expand_placeholders(world, &topic);
    for tenant in 0..tenants {
        let payload =
            serde_json::json!({ "value": round, "tenant": format!("restore-tenant-{tenant}") })
                .to_string();
        world
            .cluster()
            .publish_kafka(&topic, &payload)
            .await
            .assured("one interleaved tenant input is accepted");
    }
}

#[then(
    expr = "within {string} the restore subscription receives one isolated even row for each of \
            {int} tenants"
)]
async fn then_restore_tenants_remain_isolated(
    world: &mut ScenarioWorld,
    duration: String,
    tenants: usize,
) {
    let duration = parse_duration_text(&duration).assured("the scenario duration is valid");
    let deadline = Instant::now() + duration;
    let expected = (0..tenants)
        .map(|tenant| format!("restore-tenant-{tenant}"))
        .collect::<BTreeSet<_>>();
    let mut pending = expected.clone();
    let mut observed = BTreeSet::new();
    let session = world
        .active_session
        .as_mut()
        .assured("the restored output has a subscription");
    while !pending.is_empty() {
        nervix_primitives::task::consume_budget().await;
        let now = Instant::now();
        assert!(
            now < deadline,
            "missing isolated restored rows: {pending:?}"
        );
        let event = session
            .try_next_subscription(deadline.saturating_duration_since(now))
            .await
            .assured("the subscription remains connected");
        let Some(event) = event else {
            let server_error = session
                .try_next_server_error(Duration::ZERO)
                .await
                .assured("the subscription's filed server errors remain readable");
            panic!(
                "missing isolated restored rows: {pending:?}; observed: {observed:?}; server \
                 error: {server_error:?}; delivered rows: {:?}; frames outside subscription \
                 lifetime: {:?}",
                session.delivered_payloads(),
                session.frames_outside_lifetime(),
            );
        };
        observed.insert(event.payload.clone());
        world.last_subscription_payload = Some(event.payload.clone());
        // Domain offsets recover at least once, so a valid row may repeat while another branch
        // is still pending. Every observed row must still belong to an expected branch.
        let matched = expected
            .iter()
            .find(|tenant| {
                event
                    .payload
                    .contains(&format!("key={{\"tenant\":\"{tenant}\"}}"))
            })
            .cloned()
            .unwrap_or_else(|| {
                panic!(
                    "an emitted row belongs to an expected tenant: expected={expected:?}, \
                     payload={}",
                    event.payload
                )
            });
        assert!(
            event.payload.contains(&format!("\"tenant\":\"{matched}\"")),
            "the row's tenant agrees with its branch: {}",
            event.payload
        );
        assert!(
            event.payload.contains("\"note\":\"even\""),
            "the row resumes the saved even batch count: {}",
            event.payload
        );
        pending.retain(|tenant| tenant != &matched);
    }
}

/// Arms a failure that every durable publication of the domain's restored state meets until a
/// step clears it, so a restore that recovery resumes under the same execution reference fails
/// again rather than completing after a failure that was never recorded.
#[given(expr = "durable state publications of restoring domain {string} fail")]
fn given_restore_state_publications_fail(world: &mut ScenarioWorld, domain: String) {
    world
        .fault_injection
        .fail_restore_state_publications(scenario_domain(world, &domain));
}

#[when(expr = "the durable state publication failure of restoring domain {string} is cleared")]
fn when_restore_state_publication_failure_is_cleared(world: &mut ScenarioWorld, domain: String) {
    world
        .fault_injection
        .clear_restore_state_publication_failure(&scenario_domain(world, &domain));
}

#[then(expr = "restoring domain {string} has durable state publication failure state {word}")]
fn then_restore_state_publication_failure_state(
    world: &mut ScenarioWorld,
    domain: String,
    state: String,
) {
    assert_eq!(
        world
            .fault_injection
            .restore_state_publication_failure_delivered(&scenario_domain(world, &domain)),
        injected_restore_failure_delivery(&state),
        "the durable state publication failure of restoring domain '{domain}' is {state}"
    );
}

/// Arms a failure that every staging of the domain's restored checkpoints of one kind meets until
/// a step clears it, so a restore that recovery resumes under the same execution reference fails
/// again rather than completing after a failure that was never recorded.
#[given(
    regex = "^(WASM|materialized|deduplicator and window) checkpoint stagings of restoring domain \
             \"([^\"]*)\" fail$"
)]
fn given_restore_checkpoint_stagings_fail(world: &mut ScenarioWorld, kind: String, domain: String) {
    world.fault_injection.fail_restore_checkpoint_stagings(
        scenario_domain(world, &domain),
        restore_staging_kind(&kind),
    );
}

#[when(
    regex = "^the (WASM|materialized|deduplicator and window) checkpoint staging failure of \
             restoring domain \"([^\"]*)\" is cleared$"
)]
fn when_restore_checkpoint_staging_failure_is_cleared(
    world: &mut ScenarioWorld,
    kind: String,
    domain: String,
) {
    world
        .fault_injection
        .clear_restore_checkpoint_staging_failure(
            &scenario_domain(world, &domain),
            restore_staging_kind(&kind),
        );
}

#[then(
    regex = "^restoring domain \"([^\"]*)\" has (WASM|materialized|deduplicator and window) \
             checkpoint staging failure state (\\w+)$"
)]
fn then_restore_checkpoint_staging_failure_state(
    world: &mut ScenarioWorld,
    domain: String,
    kind: String,
    state: String,
) {
    assert_eq!(
        world
            .fault_injection
            .restore_checkpoint_staging_failure_delivered(
                &scenario_domain(world, &domain),
                restore_staging_kind(&kind),
            ),
        injected_restore_failure_delivery(&state),
        "the {kind} checkpoint staging failure of restoring domain '{domain}' is {state}"
    );
}

/// The checkpoint kind a staging failure step names.
fn restore_staging_kind(kind: &str) -> RestoreStagingKind {
    match kind {
        "WASM" => RestoreStagingKind::Guest,
        "materialized" => RestoreStagingKind::Materialized,
        "deduplicator and window" => RestoreStagingKind::BranchState,
        _ => panic!("unknown restore checkpoint staging kind: {kind}"),
    }
}

/// The delivery an injected restore failure control reports in the state a step names: pending
/// once armed, delivered once a restore met it, and disabled while nothing arms it.
fn injected_restore_failure_delivery(state: &str) -> Option<bool> {
    match state {
        "pending" => Some(false),
        "delivered" => Some(true),
        "disabled" => None,
        _ => panic!("unknown injected restore failure state: {state}"),
    }
}

#[then(expr = "client {string} observes resumed clock progress beyond backup {string}'s frontier")]
async fn then_resumed_clock_projects_downtime(
    world: &mut ScenarioWorld,
    client: String,
    file: String,
) {
    let archive = described_archive(archive_path(world, &file)).await;
    let domain = scenario_domain(world, &world.domain);
    let archived = archive
        .domains
        .iter()
        .find(|entry| entry.record.domain == domain)
        .assured("archived domain exists");
    let frontier = archived
        .record
        .logical_frontier
        .assured("paced cut has a frontier");
    let clock = world
        .transaction_clients
        .get(&client)
        .assured("clock client is connected")
        .domain_clock(&domain)
        .assured("client attached the restored domain clock");
    assert!(
        clock.frontier().assured("resumed clock has progressed") > frontier,
        "the archived mapping projects elapsed downtime beyond the saved cut"
    );
}

#[given(expr = "restoring domain {string} by coordinator {string} pauses before state publication")]
fn given_restore_publication_pauses(
    world: &mut ScenarioWorld,
    domain: String,
    coordinator: String,
) {
    world.fault_injection.pause_restore_state_publication(
        scenario_domain(world, &domain),
        node_name(&expand_placeholders(world, &coordinator)),
    );
}

/// Arms the existing node-specific hooks before a request learns its current leader. Only the
/// coordinator that actually reaches publication remains held across the later authority change.
#[given(expr = "restoring domain {string} pauses on its first coordinator")]
fn given_first_restore_coordinator_pauses(world: &mut ScenarioWorld, domain: String) {
    let domain = scenario_domain(world, &domain);
    for coordinator in world.cluster().node_ids() {
        world
            .fault_injection
            .pause_restore_state_publication(domain.clone(), node_name(&coordinator));
    }
}

#[then(
    expr = "the first publication coordinator for restoring domain {string} is saved as \
            placeholder {string}"
)]
async fn then_first_restore_coordinator_is_saved(
    world: &mut ScenarioWorld,
    domain: String,
    placeholder: String,
) {
    let domain = scenario_domain(world, &domain);
    let candidates = world.cluster().node_ids();
    let mut pauses = Vec::new();
    for coordinator in &candidates {
        let coordinator = coordinator.clone();
        let fault_injection = world.fault_injection.clone();
        let domain = domain.clone();
        pauses.push(Box::pin(async move {
            fault_injection
                .wait_for_restore_state_publication(&domain, &node_name(&coordinator))
                .await;
            coordinator
        }));
    }
    let mut background = world
        .background_restore
        .take()
        .assured("the restore request is running before its publication barrier");
    let phase = BackupPhase::new(
        format!(
            "restore publication domain={domain}, reference={}, candidates={candidates:?}",
            background.reference
        ),
        RESTORE_PAUSE_TIMEOUT,
    );
    append_cucumber_log_line(&format!(
        "restore publication observation started: domain={domain}, reference={}, \
         candidates={candidates:?}",
        background.reference
    ));
    let (coordinator, background) = phase
        .observe(async move {
            let coordinator = nervix_primitives::select! {
                biased;
                (coordinator, _, _) = futures_util::future::select_all(pauses) => coordinator,
                ended = &mut background.task => {
                    let ended = ended.assured("the background restore task does not panic");
                    panic!("restore ended before its publication barrier: {ended:?}");
                }
            };
            (coordinator, background)
        })
        .await;
    append_cucumber_log_line(&format!(
        "restore publication reached: domain={domain}, reference={}, coordinator={coordinator}",
        background.reference
    ));
    world.background_restore = Some(background);
    for candidate in candidates {
        if candidate != coordinator {
            world
                .fault_injection
                .release_restore_state_publication(&domain, &node_name(&candidate));
        }
    }
    println!("restore publication is held on coordinator '{coordinator}'");
    world.placeholders.insert(placeholder, coordinator);
}

#[then(expr = "restoring domain {string} by coordinator {string} has reached state publication")]
async fn then_restore_publication_pauses(
    world: &mut ScenarioWorld,
    domain: String,
    coordinator: String,
) {
    nervix_primitives::time::timeout(
        RESTORE_PAUSE_TIMEOUT,
        world.fault_injection.wait_for_restore_state_publication(
            &scenario_domain(world, &domain),
            &node_name(&expand_placeholders(world, &coordinator)),
        ),
    )
    .await
    .assured("restore reached its publication boundary");
}

#[when(expr = "state publication of domain {string} by coordinator {string} is released")]
fn when_restore_publication_released(
    world: &mut ScenarioWorld,
    domain: String,
    coordinator: String,
) {
    world.fault_injection.release_restore_state_publication(
        &scenario_domain(world, &domain),
        &node_name(&expand_placeholders(world, &coordinator)),
    );
}

#[when(expr = "restore coordinator {string} yields leadership in a multi-node cluster")]
async fn when_restore_coordinator_yields_leadership(
    world: &mut ScenarioWorld,
    coordinator: String,
) {
    let coordinator = expand_placeholders(world, &coordinator);
    let nodes = world.cluster().node_ids();
    if nodes.len() == 1 {
        return;
    }
    let successor = nodes
        .into_iter()
        .find(|node| node != &coordinator)
        .assured("a multi-node cluster has another voter");
    world
        .cluster()
        .move_leadership(&coordinator, &successor)
        .await
        .assured("the successor leads before the restore resumes");
    world
        .cluster()
        .wait_for_leader(&coordinator, Some(&successor))
        .await
        .assured("the paused coordinator observes its lost leadership");
}

#[then(expr = "state publication of domain {string} by coordinator {string} is refused")]
async fn then_restore_publication_refused(
    world: &mut ScenarioWorld,
    domain: String,
    coordinator: String,
) {
    nervix_primitives::time::timeout(
        RESTORE_PAUSE_TIMEOUT,
        world
            .fault_injection
            .wait_for_restore_state_publication_refusal(
                &scenario_domain(world, &domain),
                &node_name(&expand_placeholders(world, &coordinator)),
            ),
    )
    .await
    .assured("the stale storage mutation was refused");
}

#[then(
    expr = "restore {string} of backup archive {string} completes on node {string} under \
            execution reference {string}"
)]
async fn then_restore_eventually_completes(
    world: &mut ScenarioWorld,
    restore: String,
    file: String,
    node: String,
    reference: String,
) {
    let request = restore_stream_request(world, &restore, &file, &node, &reference).await;
    let end = nervix_primitives::time::timeout(
        RESTORE_PAUSE_TIMEOUT,
        request.complete(restore_outcome_routes(world)),
    )
    .await
    .assured("restore completes under the new coordinator");
    assert_restore_completed(&end);
    world.last_restore_end = Some(RestoreStreamEnd::learned_by_probe(end));
}

#[then(
    expr = "backup archives {string} and {string} have identical guest checkpoints and source \
            offsets"
)]
async fn then_restored_checkpoints_match(world: &mut ScenarioWorld, before: String, after: String) {
    fn checkpoints(path: &Path) -> BTreeMap<String, Vec<u8>> {
        let copy = copy_of_archive(path);
        let entries = copy
            .sections
            .into_iter()
            .filter(|(path, _)| path.ends_with("/guest.bin") || path.ends_with("/offsets.rkyv"))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            entries.len(),
            3,
            "two guest saves and domain offsets are visible"
        );
        entries
    }
    let before = archive_path(world, &before);
    let after = archive_path(world, &after);
    off_the_runner(move || {
        assert_eq!(
            checkpoints(&before),
            checkpoints(&after),
            "a stale installer did not change published state"
        );
    })
    .await;
}

/// How one state section differs between two archives, named by its path and sizes rather than by
/// its bytes, which can run to tens of megabytes.
#[derive(Debug, PartialEq, Eq)]
enum StateSectionDifference {
    /// Only the first archive holds the section.
    OnlyBefore { path: String, length: usize },
    /// Only the second archive holds the section.
    OnlyAfter { path: String, length: usize },
    /// Both archives hold the section, and its bytes first differ at `offset`.
    Changed {
        path: String,
        before_length: usize,
        after_length: usize,
        offset: usize,
    },
}

impl std::fmt::Display for StateSectionDifference {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OnlyBefore { path, length } => {
                write!(formatter, "only before: {path} ({length} bytes)")
            }
            Self::OnlyAfter { path, length } => {
                write!(formatter, "only after: {path} ({length} bytes)")
            }
            Self::Changed {
                path,
                before_length,
                after_length,
                offset,
            } => write!(
                formatter,
                "changed: {path} ({before_length} bytes before, {after_length} after, first \
                 difference at byte {offset})"
            ),
        }
    }
}

/// The offset of the first byte at which `before` and `after` differ, or the length of the
/// shorter one when it is a prefix of the other.
fn first_differing_byte(before: &[u8], after: &[u8]) -> usize {
    for (offset, (left, right)) in before.iter().zip(after).enumerate() {
        if left != right {
            return offset;
        }
    }
    before.len().min(after.len())
}

/// Every section that differs between `before` and `after`, in path order: first the sections
/// `before` holds, then those only `after` holds.
fn state_section_differences(
    before: &BTreeMap<String, Vec<u8>>,
    after: &BTreeMap<String, Vec<u8>>,
) -> Vec<StateSectionDifference> {
    let mut differences = Vec::new();
    for (path, before_bytes) in before {
        let Some(after_bytes) = after.get(path) else {
            differences.push(StateSectionDifference::OnlyBefore {
                path: path.clone(),
                length: before_bytes.len(),
            });
            continue;
        };
        if before_bytes != after_bytes {
            differences.push(StateSectionDifference::Changed {
                path: path.clone(),
                before_length: before_bytes.len(),
                after_length: after_bytes.len(),
                offset: first_differing_byte(before_bytes, after_bytes),
            });
        }
    }
    for (path, after_bytes) in after {
        if !before.contains_key(path) {
            differences.push(StateSectionDifference::OnlyAfter {
                path: path.clone(),
                length: after_bytes.len(),
            });
        }
    }
    differences
}

/// Asserts that archives `before` and `after` hold the same bytes in every section under one of
/// `directories` of their domains' state, reading both on a blocking task. A difference names each
/// section that differs and where, never the bytes.
async fn assert_same_state_sections(
    before: PathBuf,
    after: PathBuf,
    directories: &'static [&'static str],
    state: &'static str,
) {
    off_the_runner(move || {
        let before_sections = state_sections(&before, directories);
        let after_sections = state_sections(&after, directories);
        assert_no_state_section_differences(
            &before,
            &after,
            &before_sections,
            &after_sections,
            state,
        );
    })
    .await;
}

/// Fails naming every section that differs between the sections of the archives at `before` and
/// `after`.
fn assert_no_state_section_differences(
    before: &Path,
    after: &Path,
    before_sections: &BTreeMap<String, Vec<u8>>,
    after_sections: &BTreeMap<String, Vec<u8>>,
    state: &str,
) {
    let differences = state_section_differences(before_sections, after_sections);
    let mut report = String::new();
    for difference in &differences {
        std::fmt::Write::write_fmt(&mut report, format_args!("\n  {difference}"))
            .assured("writing to a String cannot fail");
    }
    assert!(
        differences.is_empty(),
        "backup archives {} and {} hold different {state}: {} of {} and {} sections \
         differ:{report}",
        before.display(),
        after.display(),
        differences.len(),
        before_sections.len(),
        after_sections.len(),
    );
}

/// Checks that each window descriptor of `after` is its counterpart in `before` published once
/// more, and makes it that counterpart's bytes so the comparison of every other section follows.
///
/// A quiesced cut archives a running window as a final copy while the branch keeps its running copy,
/// and the STOP that follows publishes the unchanged window once more as its final copy: the same
/// rows, aggregates, sequences, lifetime and copy kind, one generation later. Returns how many
/// windows it checked.
fn align_final_window_publications(
    before_sections: &BTreeMap<String, Vec<u8>>,
    after_sections: &mut BTreeMap<String, Vec<u8>>,
) -> usize {
    let mut windows = 0_usize;
    for (path, after_bytes) in after_sections.iter_mut() {
        if !(path.ends_with("/descriptor.rkyv") && path.contains("/state/window_processor/")) {
            continue;
        }
        // A window only one archive holds is reported with the other sections.
        let Some(before_bytes) = before_sections.get(path) else {
            continue;
        };
        let before_window = WindowStateDescriptor::decode(path, before_bytes)
            .expect("the first archive's window descriptor decodes");
        let mut after_window = WindowStateDescriptor::decode(path, after_bytes)
            .expect("the second archive's window descriptor decodes");
        let published_once_more = before_window
            .revision
            .checked_add(1)
            .expect("an archived window's revision is below the largest one");
        assert_eq!(
            after_window.revision, published_once_more,
            "{path}: the STOP publishes the window once more as its final copy, one generation \
             after the copy the quiesced cut archived"
        );
        after_window.revision = before_window.revision;
        assert_eq!(
            after_window, before_window,
            "{path}: apart from its final publication the stopped window is the window the \
             quiesced cut archived"
        );
        after_bytes.clone_from(before_bytes);
        windows = windows
            .checked_add(1)
            .expect("an archive holds fewer windows than usize counts");
    }
    windows
}

/// The bytes of every section an archive holds under one of `directories` of its domains' state.
fn state_sections(path: &Path, directories: &[&str]) -> BTreeMap<String, Vec<u8>> {
    let mut entries = BTreeMap::new();
    for (section, bytes) in copy_of_archive(path).sections {
        let mut selected = false;
        for directory in directories {
            if section.contains(&format!("/state/{directory}/")) {
                selected = true;
            }
        }
        if selected {
            entries.insert(section, bytes);
        }
    }
    assert!(
        !entries.is_empty(),
        "backup archive {} holds no section under {directories:?} of its domains' state",
        path.display()
    );
    entries
}

#[then(expr = "backup archives {string} and {string} have identical materialized generations")]
async fn then_restored_materialized_generations_match(
    world: &mut ScenarioWorld,
    before: String,
    after: String,
) {
    assert_same_state_sections(
        archive_path(world, &before),
        archive_path(world, &after),
        &["materialized_relay"],
        "materialized generations",
    )
    .await;
}

#[then(expr = "backup archives {string} and {string} have identical deduplicator and window state")]
async fn then_restored_branch_states_match(
    world: &mut ScenarioWorld,
    before: String,
    after: String,
) {
    assert_same_state_sections(
        archive_path(world, &before),
        archive_path(world, &after),
        &["deduplicator", "window_processor"],
        "deduplicator keys or windows",
    )
    .await;
}

#[then(
    expr = "backup archives {string} and {string} have identical deduplicator and window state, \
            each window published once more as the stop's final copy"
)]
async fn then_stopped_branch_states_match_with_final_window_publications(
    world: &mut ScenarioWorld,
    before: String,
    after: String,
) {
    let before = archive_path(world, &before);
    let after = archive_path(world, &after);
    off_the_runner(move || {
        let directories = &["deduplicator", "window_processor"];
        let before_sections = state_sections(&before, directories);
        let mut after_sections = state_sections(&after, directories);
        let windows = align_final_window_publications(&before_sections, &mut after_sections);
        assert!(
            windows > 0,
            "backup archives {} and {} hold no window in common to compare",
            before.display(),
            after.display(),
        );
        assert_no_state_section_differences(
            &before,
            &after,
            &before_sections,
            &after_sections,
            "deduplicator keys or windows",
        );
    })
    .await;
}

#[then(expr = "backup archives {string} and {string} have identical deduplicator state")]
async fn then_restored_deduplicator_states_match(
    world: &mut ScenarioWorld,
    before: String,
    after: String,
) {
    assert_same_state_sections(
        archive_path(world, &before),
        archive_path(world, &after),
        &["deduplicator"],
        "deduplicator keys",
    )
    .await;
}

/// A restore step pause a scenario armed, which it releases by the node it named.
#[derive(Debug, Clone)]
pub(crate) struct ArmedRestorePause {
    node: String,
    step: RestoreStep,
}

/// Every section of an archive: its manifest, each section's bytes by path, and where each section
/// begins in the archive.
#[derive(Default)]
pub(super) struct ArchiveCopy {
    manifest: Option<BackupManifest>,
    pub(super) sections: BTreeMap<String, Vec<u8>>,
    offsets: BTreeMap<String, u64>,
}

impl SectionVisitor for ArchiveCopy {
    fn manifest(
        &mut self,
        manifest: &BackupManifest,
    ) -> Result<(), error_stack::Report<nervix_backup::ArchiveReadError>> {
        self.manifest = Some(manifest.clone());
        Ok(())
    }

    fn section(
        &mut self,
        entry: &SectionEntry,
        content: &mut SectionReader<'_>,
    ) -> Result<(), error_stack::Report<nervix_backup::ArchiveReadError>> {
        let path = entry.path.to_string();
        self.offsets.insert(path.clone(), content.archive_offset());
        let bytes = content.read_all(entry, MODELS_LIMIT)?;
        self.sections.insert(path, bytes);
        Ok(())
    }
}

/// Reads and verifies every section of the archive at `path`. A step calls it inside a job it hands
/// off the runner task.
pub(super) fn copy_of_archive(path: &Path) -> ArchiveCopy {
    let file = std::fs::File::open(path).expect("the archive exists");
    let mut copy = ArchiveCopy::default();
    read_archive(std::io::BufReader::new(file), &mut copy)
        .unwrap_or_else(|report| panic!("the archive verifies: {report:?}"));
    copy
}

/// Copies the directory tree at `source` to `target`.
fn copy_directory(source: &Path, target: &Path) {
    std::fs::create_dir_all(target).expect("the copied directory is created");
    let entries = std::fs::read_dir(source).expect("the directory to keep is readable");
    for entry in entries {
        let entry = entry.expect("a directory entry is readable");
        let from = entry.path();
        let to = target.join(entry.file_name());
        if entry
            .file_type()
            .expect("a directory entry has a type")
            .is_dir()
        {
            copy_directory(&from, &to);
        } else {
            std::fs::copy(&from, &to).expect("a file of the directory is copied");
        }
    }
}

#[given(expr = "resource directory {string} is kept beside the scenario's archives")]
fn given_resource_directory_is_kept(world: &mut ScenarioWorld, placeholder: String) {
    let source = resource_directory_path(world, &placeholder);
    let target = archive_path(world, &format!("fixtures/{placeholder}"));
    copy_directory(&source, &target);
    world
        .placeholders
        .insert(placeholder, target.display().to_string());
}

#[given(
    expr = "the cluster is replaced by a fresh {int} node cluster whose nodes are named {string}"
)]
async fn given_cluster_is_replaced(world: &mut ScenarioWorld, node_count: usize, prefix: String) {
    let mut cluster = world
        .cluster
        .take()
        .expect("the scenario runs the cluster it replaces");
    world.transaction_clients.clear();
    let deadline = PhaseDeadline::after(CLUSTER_TEARDOWN_BUDGET);
    let teardown = cluster.shutdown_for_teardown(deadline).await;
    let panics = teardown
        .panics()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    assert!(
        panics.is_empty(),
        "the replaced cluster stopped cleanly: {panics:?}"
    );
    // A node that is still stopping keeps running beside the cluster that replaces it, so the
    // replacement has not happened yet.
    let still_stopping = teardown
        .still_stopping()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    assert!(
        still_stopping.is_empty(),
        "the replaced cluster stopped within its cleanup budget: {still_stopping:?}"
    );
    // Dropping the cluster gives back the storage and fixtures its nodes wrote to.
    drop(cluster);
    world.cluster_config.node_name_prefix = prefix;
    crate::given_cluster_is_started(world, node_count).await;
}

#[given(expr = "the path of backup archive {string} is saved as placeholder {string}")]
fn given_archive_path_is_saved(world: &mut ScenarioWorld, file: String, placeholder: String) {
    let path = archive_path(world, &file);
    world
        .placeholders
        .insert(placeholder, path.display().to_string());
}

/// The `SHOW CREATE` statement of every model the archive at `path` holds for `domain`, in
/// archive order.
async fn show_create_statements(path: PathBuf, domain: DomainName) -> Vec<String> {
    let archived = archived_models(path, domain).await;
    let statements = parse_client_statements(&archived)
        .unwrap_or_else(|error| panic!("models.plexus parses: {error:?}\n{archived}"));
    let mut shows = Vec::with_capacity(statements.len());
    for statement in statements {
        let ClientStatement::Server(Statement::Create(create)) = statement else {
            panic!("models.plexus holds only model creations:\n{archived}");
        };
        shows.push(format!(
            "SHOW CREATE {} {};",
            create.body.kind().keyword_phrase(),
            create.body.name()
        ));
    }
    shows
}

#[when(
    expr = "the SHOW CREATE output of every model backup archive {string} holds for domain \
            {string} is saved as {string} from node {string}"
)]
async fn when_show_create_output_is_saved(
    world: &mut ScenarioWorld,
    file: String,
    domain: String,
    name: String,
    node: String,
) {
    let path = archive_path(world, &file);
    let domain = scenario_domain(world, &domain);
    let node = expand_placeholders(world, &node);
    let mut outputs = BTreeMap::new();
    for show in show_create_statements(path, domain.clone()).await {
        let output = world
            .cluster()
            .run_command(&node, domain.as_str(), &show)
            .await
            .unwrap_or_else(|error| panic!("{show} runs in domain '{domain}': {error}"));
        outputs.insert(show, output);
    }
    assert!(
        !outputs.is_empty(),
        "the archive holds models of '{domain}'"
    );
    world.saved_model_definitions.insert(name, outputs);
}

#[then(
    expr = "the SHOW CREATE output of every model saved as {string} is the same in domain \
            {string} on node {string}"
)]
async fn then_show_create_output_is_the_same(
    world: &mut ScenarioWorld,
    name: String,
    domain: String,
    node: String,
) {
    let domain = expand_placeholders(world, &domain);
    let node = expand_placeholders(world, &node);
    let saved = world
        .saved_model_definitions
        .get(&name)
        .unwrap_or_else(|| panic!("a preceding step saved the models as '{name}'"))
        .clone();
    for (show, expected) in saved {
        let output = world
            .cluster()
            .run_command(&node, &domain, &show)
            .await
            .unwrap_or_else(|error| panic!("{show} runs in domain '{domain}': {error}"));
        assert_eq!(output, expected, "{show} in domain '{domain}'");
    }
}

/// The line `DESCRIBE RESOURCE` prints for each of `versions`.
fn version_details(output: &str, versions: &[u64]) -> BTreeMap<u64, String> {
    let mut details = BTreeMap::new();
    for version in versions {
        let prefix = format!("- version={version} ");
        let mut found = None;
        for line in output.lines() {
            let line = line.trim();
            if line.starts_with(&prefix) {
                found = Some(line.to_string());
            }
        }
        let Some(line) = found else {
            panic!("DESCRIBE RESOURCE details version {version}:\n{output}");
        };
        details.insert(*version, line);
    }
    details
}

async fn describe_resource(
    world: &ScenarioWorld,
    resource: &str,
    domain: &str,
    node: &str,
) -> String {
    world
        .cluster()
        .run_command(node, domain, &format!("DESCRIBE RESOURCE {resource};"))
        .await
        .unwrap_or_else(|error| panic!("DESCRIBE RESOURCE {resource} runs: {error}"))
}

#[when(
    expr = "the details DESCRIBE RESOURCE {string} prints for versions {string} in domain \
            {string} on node {string} are saved as {string}"
)]
async fn when_resource_details_are_saved(
    world: &mut ScenarioWorld,
    resource: String,
    versions: String,
    domain: String,
    node: String,
    name: String,
) {
    let domain = expand_placeholders(world, &domain);
    let node = expand_placeholders(world, &node);
    let mut numbers = Vec::new();
    for version in versions.split(',') {
        numbers.push(
            version
                .trim()
                .parse::<u64>()
                .expect("the scenario names version numbers"),
        );
    }
    let output = describe_resource(world, &resource, &domain, &node).await;
    let details = version_details(&output, &numbers);
    world.saved_resource_details.insert(name, details);
}

#[then(
    expr = "DESCRIBE RESOURCE {string} in domain {string} on node {string} prints the details \
            saved as {string}"
)]
async fn then_resource_details_are_the_same(
    world: &mut ScenarioWorld,
    resource: String,
    domain: String,
    node: String,
    name: String,
) {
    let domain = expand_placeholders(world, &domain);
    let node = expand_placeholders(world, &node);
    let saved = world
        .saved_resource_details
        .get(&name)
        .unwrap_or_else(|| panic!("a preceding step saved resource details as '{name}'"))
        .clone();
    let output = describe_resource(world, &resource, &domain, &node).await;
    let numbers = saved.keys().copied().collect::<Vec<_>>();
    assert_eq!(
        version_details(&output, &numbers),
        saved,
        "DESCRIBE RESOURCE {resource} in domain '{domain}':\n{output}"
    );
}

#[when(expr = "the CLI restores {string} from {string} on node {string} reporting JSON")]
async fn when_cli_restores(world: &mut ScenarioWorld, scope: String, file: String, node: String) {
    let arguments = cli_restore_arguments(world, &scope, &file);
    run_cli(world, &node, arguments).await;
}

#[when(
    expr = "the CLI restores {string} from {string} on node {string} reporting JSON as user \
            {string} with password {string}"
)]
async fn when_cli_restores_as(
    world: &mut ScenarioWorld,
    scope: String,
    file: String,
    node: String,
    user: String,
    password: String,
) {
    let arguments = cli_restore_arguments(world, &scope, &file);
    run_cli_as(world, &node, arguments, &user, &password).await;
}

fn cli_restore_arguments(world: &mut ScenarioWorld, scope: &str, file: &str) -> Vec<String> {
    let archive = archive_path(world, file);
    let mut arguments = vec!["restore".to_string()];
    for argument in expand_placeholders(world, scope).split_whitespace() {
        arguments.push(argument.to_string());
    }
    arguments.extend([
        "--input".to_string(),
        archive.display().to_string(),
        "--format".to_string(),
        "json".to_string(),
    ]);
    arguments
}

/// Samples public executor gauges and process heap statistics only while the public CLI restores.
/// Heap statistics include every cluster in this harness process; run one example at a time for
/// attributable measurements. Executor peaks are per node and sampled, rather than continuous.
#[when(
    expr = "the CLI restores {string} from {string} on node {string} reporting JSON with memory \
            measurements"
)]
async fn when_cli_restores_with_memory_measurements(
    world: &mut ScenarioWorld,
    scope: String,
    file: String,
    node: String,
) {
    let nodes = world.cluster().node_ids().len();
    let sampler = super::memory::MemorySampler::start(world).await;
    let began = Instant::now();
    when_cli_restores(world, scope, file.clone(), node).await;
    let elapsed = began.elapsed();
    let sampled = sampler.finish().await;
    sampled.assert_no_data_refusal("valid restored state incurs no Data refusal");
    assert_eq!(
        sampled.held_peaks.len(),
        nodes,
        "each restore target was sampled"
    );
    let archive_bytes = std::fs::metadata(archive_path(world, &file))
        .assured("the archive remains available")
        .len();
    eprintln!(
        "restore generation measurement: {}",
        sampled.evidence(world, archive_bytes, elapsed)
    );
}

/// The report the last restore the CLI ran printed: the whole document of a restore that
/// completed, or the report a failed step's error carries.
fn cli_restore_report(world: &ScenarioWorld) -> serde_json::Value {
    let document = cli_json(last_cli_output(world));
    if document["error"].is_object() {
        let report = document["error"]["report"].clone();
        assert!(report.is_object(), "the error carries a report: {document}");
        return report;
    }
    document
}

#[then(expr = "the CLI restore execution reference is saved as placeholder {string}")]
fn then_cli_restore_reference_is_saved(world: &mut ScenarioWorld, placeholder: String) {
    let report = cli_restore_report(world);
    let reference = report["execution_reference"]
        .as_str()
        .assured("the CLI restore report carries its exact execution reference");
    world
        .placeholders
        .insert(placeholder, reference.to_string());
}

#[then(expr = "the CLI reports an uncertain restore and saves the execution reference as {string}")]
fn then_cli_restore_is_uncertain(world: &mut ScenarioWorld, placeholder: String) {
    let output = last_cli_output(world);
    let document = cli_json(output);
    assert_eq!(output.status.code(), Some(3), "the CLI report: {document}");
    assert_eq!(document["error"]["code"], "RESTORE_OUTCOME_UNKNOWN");
    let reference = document["error"]["execution_reference"]
        .as_str()
        .assured("the uncertain restore report carries its execution reference");
    let reference = CommandExecutionReference::parse(reference)
        .assured("the reported reference is a valid recovery identity");
    world
        .placeholders
        .insert(placeholder, reference.to_string());
}

#[then(expr = "the CLI restore report uses execution reference {string}")]
fn then_cli_restore_report_uses_reference(world: &mut ScenarioWorld, expected: String) {
    let expected = expand_placeholders(world, &expected);
    let report = cli_restore_report(world);
    assert_eq!(report["execution_reference"], expected);
}

fn succeeded_restore(world: &ScenarioWorld) -> serde_json::Value {
    let output = last_cli_output(world);
    assert!(
        output.status.success(),
        "the restore failed: status {}; stdout: {}; stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    cli_json(output)
}

/// The entry of `report` for the domain restored as `domain`.
fn reported_domain(report: &serde_json::Value, domain: &str) -> serde_json::Value {
    let domains = report["domains"]
        .as_array()
        .unwrap_or_else(|| panic!("the report lists its domains: {report}"));
    for entry in domains {
        if entry["domain"] == domain {
            return entry.clone();
        }
    }
    panic!("the report restores domain '{domain}': {report}");
}

/// Checks that every step of `report` ended as `outcome`.
fn assert_every_step(report: &serde_json::Value, outcome: &str) {
    let steps = report["steps"]
        .as_array()
        .unwrap_or_else(|| panic!("the report lists its steps: {report}"));
    assert!(!steps.is_empty(), "the report lists its steps: {report}");
    for step in steps {
        assert_eq!(step["outcome"], outcome, "the report: {report}");
    }
}

#[then(
    expr = "the CLI restore succeeded, restoring domain {string} with {int} resource versions and \
            {int} models"
)]
fn then_cli_restore_succeeded(
    world: &mut ScenarioWorld,
    domain: String,
    versions: u64,
    models: u64,
) {
    let domain = expand_placeholders(world, &domain);
    let report = succeeded_restore(world);
    assert_eq!(report["mode"], "apply", "the report: {report}");
    assert_every_step(&report, "applied");
    let restored = reported_domain(&report, &domain);
    assert_eq!(
        restored["resource_versions"], versions,
        "the report: {report}"
    );
    assert_eq!(restored["models"], models, "the report: {report}");
}

#[then(expr = "the CLI restore reports domain {string} as {string} at start version {int}")]
fn then_cli_restore_lifecycle(
    world: &mut ScenarioWorld,
    domain: String,
    status: String,
    version: u64,
) {
    let domain = expand_placeholders(world, &domain);
    let report = succeeded_restore(world);
    let restored = reported_domain(&report, &domain);
    assert_eq!(restored["status"], status, "the report: {report}");
    assert_eq!(restored["start_version"], version, "the report: {report}");
    assert_every_step(
        &report,
        if report["mode"] == "dry_run" {
            "planned"
        } else {
            "applied"
        },
    );
}

#[then(expr = "every node reports the resumed lifecycle archived in {string}")]
async fn then_every_node_reports_the_archived_lifecycle(world: &mut ScenarioWorld, file: String) {
    let description = described_archive(archive_path(world, &file)).await;
    let archived = &description
        .domains
        .iter()
        .find(|domain| domain.record.domain.as_str() == world.domain)
        .expect("the archive contains the active domain")
        .record;
    for node in world.cluster().node_ids() {
        let output = world
            .cluster()
            .run_command(&node, &world.domain, "DESCRIBE DOMAIN;")
            .await
            .expect("the restored domain describes");
        assert!(output.contains("status: running"), "{node}: {output}");
        assert!(
            output.contains(&format!("start version: {}", archived.start_version)),
            "{node}: {output}"
        );
        assert!(
            output.contains(&format!("start point: {:?}", archived.start_point)),
            "{node}: {output}"
        );
        let state = match &archived.clock {
            Some(mapping) => {
                let nervix_models::DomainPace::Paced { period, skew } = archived.pace else {
                    panic!("a mapped archive is paced");
                };
                nervix_models::DomainClockObservedState::Paced(nervix_models::PacedDomainClock {
                    period,
                    skew,
                    mapping: mapping.clone(),
                })
            }
            None => nervix_models::DomainClockObservedState::Unpaced,
        };
        let expected = nervix_models::DomainClockObservation {
            generation: archived.start_version,
            state,
        };
        let deadline = nervix_primitives::time::Instant::now() + Duration::from_secs(60);
        loop {
            let clock = world
                .cluster()
                .run_command(&node, &world.domain, "ATTACH DOMAIN CLOCK;")
                .await
                .expect("the restored clock attaches");
            if clock.contains(&expected.to_string()) {
                break;
            }
            assert!(
                nervix_primitives::time::Instant::now() < deadline,
                "{node}: {clock}; expected {expected}"
            );
            nervix_primitives::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[then(expr = "the CLI restore warns that saved state has a mismatched schema")]
fn then_cli_restore_warns_about_state_schema(world: &mut ScenarioWorld) {
    let report = succeeded_restore(world);
    let warnings = report["warnings"]
        .as_array()
        .unwrap_or_else(|| panic!("the restore report lists warnings: {report}"));
    assert!(
        warnings.iter().any(|warning| warning
            .as_str()
            .is_some_and(|message| message.contains("archived schema fingerprint does not match"))),
        "the restore reports the skipped state: {report}"
    );
}

/// The warnings a successful restore the CLI ran reported.
fn restore_warnings(world: &ScenarioWorld) -> Vec<String> {
    let report = succeeded_restore(world);
    let warnings = report["warnings"]
        .as_array()
        .unwrap_or_else(|| panic!("the restore report lists warnings: {report}"));
    warnings
        .iter()
        .map(|warning| {
            warning
                .as_str()
                .unwrap_or_else(|| panic!("a warning is text: {report}"))
                .to_string()
        })
        .collect()
}

#[then(expr = "the CLI restore warns {string}")]
fn then_cli_restore_warns(world: &mut ScenarioWorld, expected: String) {
    let expected = expand_placeholders(world, &expected);
    let warnings = restore_warnings(world);
    assert!(
        warnings.iter().any(|warning| warning.contains(&expected)),
        "no restore warning contains {expected:?}: {warnings:?}"
    );
}

#[then(expr = "the CLI restore reports no warnings")]
fn then_cli_restore_reports_no_warnings(world: &mut ScenarioWorld) {
    let warnings = restore_warnings(world);
    assert!(warnings.is_empty(), "the restore warned: {warnings:?}");
}

#[then(
    expr = "the CLI restore succeeded with users {int} created, {int} skipped and {int} replaced"
)]
fn then_cli_restore_succeeded_with_users(
    world: &mut ScenarioWorld,
    created: u64,
    skipped: u64,
    replaced: u64,
) {
    let report = succeeded_restore(world);
    assert_every_step(&report, "applied");
    let users = &report["users"];
    assert_eq!(users["created"], created, "the report: {report}");
    assert_eq!(users["skipped"], skipped, "the report: {report}");
    assert_eq!(users["replaced"], replaced, "the report: {report}");
}

#[then(
    expr = "the CLI dry run planned domain {string} with {int} resource versions and {int} models"
)]
fn then_cli_dry_run_planned(world: &mut ScenarioWorld, domain: String, versions: u64, models: u64) {
    let domain = expand_placeholders(world, &domain);
    let report = succeeded_restore(world);
    assert_eq!(report["mode"], "dry_run", "the report: {report}");
    assert_every_step(&report, "planned");
    let planned = reported_domain(&report, &domain);
    assert_eq!(
        planned["resource_versions"], versions,
        "the report: {report}"
    );
    assert_eq!(planned["models"], models, "the report: {report}");
    assert!(
        planned["planned_models"].is_object(),
        "a dry run reports the domain's model run: {report}"
    );
}

/// Reads what the report of a successful restore the CLI ran says about one domain, by `pointer =
/// literal` lines.
#[then(expr = "the CLI restore reports domain {string} where")]
fn then_cli_restore_reports_domain_where(
    world: &mut ScenarioWorld,
    domain: String,
    #[step] step: &Step,
) {
    let domain = expand_placeholders(world, &domain);
    let expected = expand_placeholders(world, docstring(step));
    let report = succeeded_restore(world);
    crate::assert_json_values(&expected, &reported_domain(&report, &domain));
}

#[then(
    expr = "the CLI restore failed with JSON error code {string} and a message containing {string}"
)]
fn then_cli_restore_failed(world: &mut ScenarioWorld, code: String, message: String) {
    let message = expand_placeholders(world, &message);
    let output = last_cli_output(world);
    assert!(
        !output.status.success(),
        "the restore succeeded: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let document = cli_json(output);
    assert_eq!(
        document["error"]["code"],
        code.as_str(),
        "the report: {document}"
    );
    let reported = document["error"]["message"]
        .as_str()
        .unwrap_or_else(|| panic!("the error has a message: {document}"));
    assert!(
        reported.contains(&message),
        "the error message contains '{message}': {reported}"
    );
}

#[then(expr = "the CLI restore report shows step {string} as {string}")]
fn then_cli_restore_report_shows_step(
    world: &mut ScenarioWorld,
    step_name: String,
    outcome: String,
) {
    let step = expand_placeholders(world, &step_name);
    let report = cli_restore_report(world);
    let steps = report["steps"]
        .as_array()
        .unwrap_or_else(|| panic!("the report lists its steps: {report}"));
    let mut reported = None;
    for entry in steps {
        if entry["step"] == step.as_str() {
            reported = Some(entry["outcome"].clone());
        }
    }
    let Some(reported) = reported else {
        panic!("the report lists step '{step}': {report}");
    };
    assert_eq!(reported, outcome.as_str(), "step '{step}' in {report}");
}

/// What one restore stream a scenario shapes carries, owned so it can be sent from a task.
#[derive(Clone, Debug)]
pub(crate) struct RestoreStreamRequest {
    /// The node the stream goes to, whose endpoint `server` is.
    node: String,
    server: String,
    reference: CommandExecutionReference,
    statement: String,
    archive: Bytes,
}

/// Every current route is eligible to teach a probe the outcome of its immutable execution.
fn restore_outcome_routes(world: &ScenarioWorld) -> LeaderRoutes {
    world.cluster().leader_routes()
}

/// What the end of one restore stream says about the restore it carried.
enum StreamAnswer {
    /// A node decided the restore or refused the stream itself, or the stream was abandoned.
    Decided,
    /// A node redirected the stream, before it looked up the stream's reference, to the leader it
    /// names when it knows one.
    Redirected { leader: Option<NodeEndpoints> },
    /// The node that looked up the reference does not know the outcome yet, or the call ended
    /// without an answer in a way that sending the stream again can still learn the outcome after.
    Undecided,
}

impl StreamAnswer {
    fn of(end: &TestRestoreEnd) -> Self {
        match end {
            TestRestoreEnd::Replied(reply) => match &reply.disposition {
                RestoreDisposition::Outcome(outcome) => match &outcome.disposition {
                    CommandDisposition::NotLeader(redirect) => Self::Redirected {
                        leader: redirect.leader.clone(),
                    },
                    CommandDisposition::OutcomeUnknown(_) => Self::Undecided,
                    _ => Self::Decided,
                },
                RestoreDisposition::UploadFailed { .. } => Self::Decided,
            },
            TestRestoreEnd::Status(status) => match status.code() {
                tonic::Code::Cancelled
                | tonic::Code::DeadlineExceeded
                | tonic::Code::Unavailable
                | tonic::Code::Unknown => Self::Undecided,
                _ => Self::Decided,
            },
            TestRestoreEnd::Abandoned => Self::Decided,
        }
    }
}

/// The origin of `end` when a node that looked up the stream's reference answered it. A redirect
/// is answered before that lookup, so it tells nothing about who executed the restore.
fn looked_up_origin(end: &TestRestoreEnd) -> Option<OutcomeOrigin> {
    let TestRestoreEnd::Replied(reply) = end else {
        return None;
    };
    let RestoreDisposition::Outcome(outcome) = &reply.disposition else {
        return None;
    };
    if let CommandDisposition::NotLeader(_) = outcome.disposition {
        return None;
    }
    Some(outcome.origin)
}

/// The outcome a restore stream's request learned under its reference.
struct LearnedRestore {
    /// The end that decided the restore.
    end: TestRestoreEnd,
    /// The origin of the first answer to the request from a node that looked its reference up.
    origin: Option<OutcomeOrigin>,
}

impl RestoreStreamRequest {
    /// Repeats one immutable restore request until a node knows its outcome. Only the destination
    /// changes; a refusal or definitive failure returns with its actual origin and report.
    async fn complete(self, routes: LeaderRoutes) -> TestRestoreEnd {
        let first = stream_restore(&self, None, None).await;
        self.learn(first, &routes).await.end
    }

    /// Learns the outcome of the restore this request carries, starting from `end`, an answer to
    /// it. While an end decides nothing, the same request goes again to the node
    /// [`LeaderRoutes::after`] names, and no attempt starts once [`RESTORE_PAUSE_TIMEOUT`] has
    /// passed.
    async fn learn(mut self, mut end: TestRestoreEnd, routes: &LeaderRoutes) -> LearnedRestore {
        let deadline = PhaseDeadline::after(RESTORE_PAUSE_TIMEOUT);
        let mut origin = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            append_cucumber_log_line(&format!(
                "restore probe reply: reference={}, route={}, end={end:?}, remaining={:?}",
                self.reference,
                self.server,
                deadline.remaining()
            ));
            if let TestRestoreEnd::Replied(reply) = &end
                && let RestoreDisposition::Outcome(outcome) = &reply.disposition
            {
                assert_eq!(
                    outcome.execution_reference, self.reference,
                    "each attempt answers the same restore execution"
                );
            }
            if origin.is_none() {
                origin = looked_up_origin(&end);
            }
            let leader = match StreamAnswer::of(&end) {
                StreamAnswer::Decided => return LearnedRestore { end, origin },
                StreamAnswer::Redirected { leader } => leader,
                StreamAnswer::Undecided => None,
            };
            tracing::debug!(reference = %self.reference, ?end, "learning a restore probe's outcome");
            deadline.pause(RESTORE_RETRY_INTERVAL).await;
            assert!(
                !deadline.has_passed(),
                "restore {} did not reach a known outcome: {end:?}",
                self.reference
            );
            self.route_to(routes, leader.as_ref());
            end = stream_restore(&self, None, None).await;
        }
    }

    /// Sends the request to the node [`LeaderRoutes::after`] names after its current node answered
    /// it without deciding it, naming `leader` or no leader.
    fn route_to(&mut self, routes: &LeaderRoutes, leader: Option<&NodeEndpoints>) {
        let next = routes.after(&self.node, leader).to_string();
        self.server = routes
            .endpoint(&next)
            .assured("LeaderRoutes::after names only nodes it has an endpoint for")
            .to_string();
        self.node = next;
    }
}

/// How the last restore stream a scenario shaped itself ended.
#[derive(Debug)]
pub(crate) enum RestoreStreamEnd {
    /// The stream's own end, with the request a step sends again under its reference when the end
    /// decided nothing and the scenario names a definitive outcome.
    Sent {
        end: TestRestoreEnd,
        request: RestoreStreamRequest,
    },
    /// An outcome learned under the stream's reference: by a completion probe, whose assertions
    /// read the origin of the attempt that answered, or by a step, whose assertions read the
    /// origin the stream's own request was answered with.
    Learned {
        end: TestRestoreEnd,
        origin: Option<OutcomeOrigin>,
    },
}

impl RestoreStreamEnd {
    fn sent(end: TestRestoreEnd, request: RestoreStreamRequest) -> Self {
        Self::Sent { end, request }
    }

    /// The outcome a completion probe learned, read with the origin of the attempt that answered.
    fn learned_by_probe(end: TestRestoreEnd) -> Self {
        let origin = restore_outcome_origin(&end);
        Self::Learned { end, origin }
    }

    /// The end a scenario's assertions read.
    fn end(&self) -> &TestRestoreEnd {
        match self {
            Self::Sent { end, .. } | Self::Learned { end, .. } => end,
        }
    }

    /// The origin a scenario's assertions read.
    fn origin(&self) -> Option<OutcomeOrigin> {
        match self {
            Self::Sent { end, .. } => restore_outcome_origin(end),
            Self::Learned { origin, .. } => *origin,
        }
    }

    /// What the stream observed for a scenario that names `named`.
    ///
    /// The stream's own end is what the scenario asserts when it decided the restore, and when the
    /// scenario names an answer that decides nothing itself. When the scenario names a definitive
    /// outcome and the stream's own end decided nothing, the step learns the outcome the way a
    /// client must: it sends the same request again under its reference, statement and archive
    /// until a node decides the restore. The outcome is then the learned one, and its origin stays
    /// the stream's own, from the first node that looked its reference up.
    async fn observe(self, named: NamedDisposition, routes: &LeaderRoutes) -> Self {
        let Self::Sent { end, request } = self else {
            return self;
        };
        if !named.is_definitive() || matches!(StreamAnswer::of(&end), StreamAnswer::Decided) {
            return Self::Sent { end, request };
        }
        let learned = request.learn(end, routes).await;
        Self::Learned {
            end: learned.end,
            origin: learned.origin,
        }
    }
}

/// A restore stream's disposition, as a scenario names it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, strum::Display, strum::EnumString)]
enum NamedDisposition {
    #[strum(serialize = "completed")]
    Completed,
    #[strum(serialize = "failed")]
    Failed,
    #[strum(serialize = "redirected")]
    Redirected,
    #[strum(serialize = "reference conflict")]
    ReferenceConflict,
    #[strum(serialize = "still applying")]
    StillApplying,
    #[strum(serialize = "leadership lost")]
    LeadershipLost,
}

impl NamedDisposition {
    fn named(name: &str) -> Self {
        let Ok(named) = name.parse() else {
            panic!("a restore stream has no outcome '{name}'");
        };
        named
    }

    /// Whether this disposition decides the restore, so no answer that decides nothing is it.
    fn is_definitive(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::ReferenceConflict
        )
    }

    fn matches(self, disposition: &CommandDisposition) -> bool {
        match self {
            Self::Completed => matches!(disposition, CommandDisposition::Completed { .. }),
            Self::Failed => matches!(disposition, CommandDisposition::Failed),
            Self::Redirected => matches!(disposition, CommandDisposition::NotLeader(_)),
            Self::ReferenceConflict => {
                matches!(
                    disposition,
                    CommandDisposition::ExecutionReferenceConflict(_)
                )
            }
            Self::StillApplying => matches!(
                disposition,
                CommandDisposition::OutcomeUnknown(UnknownOutcomeCause::StillApplying)
            ),
            Self::LeadershipLost => matches!(
                disposition,
                CommandDisposition::OutcomeUnknown(UnknownOutcomeCause::LeadershipLost)
            ),
        }
    }
}

async fn restore_stream_request(
    world: &mut ScenarioWorld,
    restore: &str,
    file: &str,
    node: &str,
    reference: &str,
) -> RestoreStreamRequest {
    let path = archive_path(world, file);
    let archived = path.clone();
    let archive =
        off_the_runner(move || std::fs::read(archived).expect("the archive exists")).await;
    let scope = expand_placeholders(world, restore);
    let (scope, lifecycle) = scope
        .strip_suffix(" RESUME")
        .map_or((scope.as_str(), ""), |scope| (scope, " RESUME"));
    let node = expand_placeholders(world, node);
    let reference = crate::command_execution_reference(world, reference);
    RestoreStreamRequest {
        server: world
            .cluster()
            .grpc_uri(&node)
            .expect("the scenario names a cluster node"),
        node,
        reference: CommandExecutionReference::parse(reference)
            .expect("scenario execution references are valid"),
        statement: format!("RESTORE {scope} FROM '{}'{lifecycle};", path.display()),
        archive: Bytes::from(archive),
    }
}

async fn stream_restore(
    request: &RestoreStreamRequest,
    declared_digest: Option<[u8; 32]>,
    abandon_after_chunks: Option<usize>,
) -> TestRestoreEnd {
    append_cucumber_log_line(&format!(
        "restore probe sending: reference={}, route={}, bytes={}, statement={}",
        request.reference,
        request.server,
        request.archive.len(),
        request.statement
    ));
    send_restore(
        &request.server,
        TestRestore {
            reference: &request.reference,
            statement: &request.statement,
            archive: &request.archive,
            declared_digest,
            abandon_after_chunks,
        },
    )
    .await
    .expect("the restore stream is sent")
}

#[when(
    expr = "restore {string} of backup archive {string} is streamed to node {string} under \
            execution reference {string}"
)]
async fn when_restore_is_streamed(
    world: &mut ScenarioWorld,
    restore: String,
    file: String,
    node: String,
    reference: String,
) {
    let request = restore_stream_request(world, &restore, &file, &node, &reference).await;
    let end = stream_restore(&request, None, None).await;
    world.last_restore_end = Some(RestoreStreamEnd::sent(end, request));
}

#[when(
    expr = "restore {string} of backup archive {string} is streamed to node {string} under a \
            fresh execution reference"
)]
async fn when_restore_is_streamed_under_a_fresh_reference(
    world: &mut ScenarioWorld,
    restore: String,
    file: String,
    node: String,
) {
    let reference = crate::common::raw_session::fresh_execution_reference();
    let request = restore_stream_request(world, &restore, &file, &node, &reference).await;
    let end = stream_restore(&request, None, None).await;
    world.last_restore_end = Some(RestoreStreamEnd::sent(end, request));
}

#[when(
    expr = "restore {string} of backup archive {string} is streamed to node {string} under \
            execution reference {string} and abandoned after {int} chunks"
)]
async fn when_restore_is_streamed_and_abandoned(
    world: &mut ScenarioWorld,
    restore: String,
    file: String,
    node: String,
    reference: String,
    chunks: usize,
) {
    let request = restore_stream_request(world, &restore, &file, &node, &reference).await;
    let end = stream_restore(&request, None, Some(chunks)).await;
    world.last_restore_end = Some(RestoreStreamEnd::sent(end, request));
}

#[when(
    expr = "restore {string} of backup archive {string} is streamed to node {string} declaring \
            the digest of {string}"
)]
async fn when_restore_is_streamed_declaring_another_digest(
    world: &mut ScenarioWorld,
    restore: String,
    file: String,
    node: String,
    other: String,
) {
    let other = archive_path(world, &other);
    let reference = crate::common::raw_session::fresh_execution_reference();
    let request = restore_stream_request(world, &restore, &file, &node, &reference).await;
    let streamed_length = request.archive.len();
    let digest = off_the_runner(move || {
        let other = std::fs::read(other).expect("the other archive exists");
        assert_eq!(
            other.len(),
            streamed_length,
            "the declared digest belongs to an archive of the same size"
        );
        *blake3::hash(&other).as_bytes()
    })
    .await;
    let end = stream_restore(&request, Some(digest), None).await;
    world.last_restore_end = Some(RestoreStreamEnd::sent(end, request));
}

#[when(
    expr = "restore {string} of backup archive {string} is streamed to node {string} under \
            execution reference {string} in the background"
)]
async fn when_restore_is_streamed_in_the_background(
    world: &mut ScenarioWorld,
    restore: String,
    file: String,
    node: String,
    reference: String,
) {
    assert!(
        world.background_restore.is_none(),
        "a background restore stream is already running"
    );
    let request = restore_stream_request(world, &restore, &file, &node, &reference).await;
    world.background_restore = Some(BackgroundRestore {
        reference: request.reference.clone(),
        observation: BackgroundRestoreObservation::Raw {
            request: request.clone(),
            pause_observed: false,
        },
        task: AbortOnDropHandle::new(nervix_primitives::task::spawn(async move {
            stream_restore(&request, None, None).await
        })),
    });
}

#[when(
    expr = "restore {string} of backup archive {string} is streamed to node {string} under \
            execution reference {string} in the background with outcome recovery"
)]
async fn when_restore_is_streamed_with_outcome_recovery(
    world: &mut ScenarioWorld,
    restore: String,
    file: String,
    node: String,
    reference: String,
) {
    assert!(
        world.background_restore.is_none(),
        "a background restore stream is already running"
    );
    let request = restore_stream_request(world, &restore, &file, &node, &reference).await;
    let routes = restore_outcome_routes(world);
    world.background_restore = Some(BackgroundRestore {
        reference: request.reference.clone(),
        observation: BackgroundRestoreObservation::OutcomeRecovery,
        task: AbortOnDropHandle::new(nervix_primitives::task::spawn(request.complete(routes))),
    });
}

#[when(
    expr = "restore {string} of backup archive {string} is streamed to node {string} under \
            execution reference {string} with outcome recovery"
)]
async fn when_restore_is_streamed_until_its_outcome_is_known(
    world: &mut ScenarioWorld,
    restore: String,
    file: String,
    node: String,
    reference: String,
) {
    let request = restore_stream_request(world, &restore, &file, &node, &reference).await;
    let end = nervix_primitives::time::timeout(
        RESTORE_PAUSE_TIMEOUT,
        request.complete(restore_outcome_routes(world)),
    )
    .await
    .assured("restore recovery learns the outcome of its execution reference");
    world.last_restore_end = Some(RestoreStreamEnd::learned_by_probe(end));
}

/// A restore that waits for something the scenario holds answers nothing meanwhile. An answer ends
/// the step at once and is named.
#[then(expr = "the background restore stream remains pending for {string}")]
async fn then_background_restore_remains_pending(world: &mut ScenarioWorld, duration: String) {
    let duration =
        nervix_models::parse_duration_text(&duration).assured("the scenario names a duration");
    let background = world
        .background_restore
        .as_mut()
        .assured("a preceding step streamed a restore in the background");
    let ended = nervix_primitives::time::timeout(duration, &mut background.task).await;
    if let Ok(ended) = ended {
        panic!("the restore was answered while the scenario held it back: {ended:?}");
    }
}

/// Holds the initial admission across a scenario-controlled leadership transfer.
#[then(
    expr = "the background restore's reference lookup is held on node {string} before admission"
)]
async fn then_background_restore_reference_lookup_is_held(world: &mut ScenarioWorld, node: String) {
    let node = node_name(&expand_placeholders(world, &node));
    let fault_injection = world.fault_injection.clone();
    let background = world
        .background_restore
        .as_mut()
        .assured("a restore stream runs in the background before admission");
    nervix_primitives::time::timeout(RESTORE_PAUSE_TIMEOUT, async {
        nervix_primitives::select! {
            biased;
            () = fault_injection.wait_for_command_reference_lookup_pause(&node) => {},
            ended = &mut background.task => {
                panic!("restore ended before its reference lookup was held: {ended:?}");
            }
        }
    })
    .await
    .assured("restore reaches its reference lookup before admission");
}

/// Holds a restore the web console sent before its node can answer it, so a later step takes its
/// connection away while the restore is certainly still under way. Only the page shows its answer,
/// so the step waits for the pause alone.
#[then(
    expr = "the web console restore's reference lookup is held on node {string} before admission"
)]
async fn then_console_restore_reference_lookup_is_held(world: &mut ScenarioWorld, node: String) {
    let node = node_name(&expand_placeholders(world, &node));
    nervix_primitives::time::timeout(
        RESTORE_PAUSE_TIMEOUT,
        world
            .fault_injection
            .wait_for_command_reference_lookup_pause(&node),
    )
    .await
    .assured("the restore the page sent reaches its reference lookup before admission");
}

/// Reaches finalization under the same execution identity while preserving the raw stream's reply.
#[then(expr = "the background restore's outcome is held on node {string} before it is recorded")]
async fn then_background_restore_outcome_is_held(world: &mut ScenarioWorld, node: String) {
    let node = node_name(&expand_placeholders(world, &node));
    let fault_injection = world.fault_injection.clone();
    let mut background = world
        .background_restore
        .take()
        .assured("a restore stream runs in the background before its outcome is held");
    background
        .wait_for_pause(
            fault_injection.wait_for_command_finalization_pause(&node),
            restore_outcome_routes(world),
        )
        .await;
    world.background_restore = Some(background);
}

/// The command outcome a restore stream was answered with.
fn restore_outcome(end: &TestRestoreEnd) -> &WireCommandOutcome {
    let reply = match end {
        TestRestoreEnd::Replied(reply) => reply,
        TestRestoreEnd::Abandoned => panic!("the restore stream was abandoned before its answer"),
        TestRestoreEnd::Status(status) => panic!("the restore call failed: {status}"),
    };
    let RestoreDisposition::Outcome(outcome) = &reply.disposition else {
        panic!(
            "the restore stream was answered with an outcome: {:?}",
            reply.disposition
        );
    };
    outcome
}

/// The origin of the command outcome a restore stream was answered with, when it was answered
/// with one.
fn restore_outcome_origin(end: &TestRestoreEnd) -> Option<OutcomeOrigin> {
    let TestRestoreEnd::Replied(reply) = end else {
        return None;
    };
    let RestoreDisposition::Outcome(outcome) = &reply.disposition else {
        return None;
    };
    Some(outcome.origin)
}

fn assert_restore_outcome(stream: &RestoreStreamEnd, named: NamedDisposition, origin: &str) {
    let outcome = restore_outcome(stream.end());
    assert!(
        named.matches(&outcome.disposition),
        "the restore stream's outcome is '{named}': {:?} {}",
        outcome.disposition,
        outcome.message
    );
    let expected = match origin {
        "executed" => OutcomeOrigin::Executed,
        "recovered" => OutcomeOrigin::Recovered,
        other => panic!("an outcome has no origin '{other}'"),
    };
    assert_eq!(stream.origin(), Some(expected), "{}", outcome.message);
}

/// Requires the known outcome of a restore to have completed it. Its origin is the answering
/// attempt's own, so an outcome a later attempt learned for a restore an earlier attempt admitted
/// is recovered.
fn assert_restore_completed(end: &TestRestoreEnd) {
    let outcome = restore_outcome(end);
    assert!(
        matches!(outcome.disposition, CommandDisposition::Completed { .. }),
        "the restore completes: {:?}: {}",
        outcome.disposition,
        outcome.message
    );
}

#[then(expr = "the restore stream's outcome is {string} as {string}")]
async fn then_restore_stream_outcome(
    world: &mut ScenarioWorld,
    disposition: String,
    origin: String,
) {
    let named = NamedDisposition::named(&disposition);
    let stream = world
        .last_restore_end
        .take()
        .expect("a preceding step streamed a restore");
    let stream = stream.observe(named, &restore_outcome_routes(world)).await;
    assert_restore_outcome(&stream, named, &origin);
    world.last_restore_end = Some(stream);
}

#[then(expr = "the background restore stream's outcome is {string} as {string}")]
async fn then_background_restore_stream_outcome(
    world: &mut ScenarioWorld,
    disposition: String,
    origin: String,
) {
    let named = NamedDisposition::named(&disposition);
    let background = world
        .background_restore
        .take()
        .expect("a preceding step streamed a restore in the background");
    let stream = background.ended().await;
    let stream = stream.observe(named, &restore_outcome_routes(world)).await;
    assert_restore_outcome(&stream, named, &origin);
    world.last_restore_end = Some(stream);
}

#[then("the background restore stream completes with a known outcome")]
async fn then_background_restore_stream_completes(world: &mut ScenarioWorld) {
    let background = world
        .background_restore
        .take()
        .assured("a preceding step streamed a restore in the background");
    let stream = background.ended().await;
    let stream = stream
        .observe(NamedDisposition::Completed, &restore_outcome_routes(world))
        .await;
    assert_restore_completed(stream.end());
    world.last_restore_end = Some(stream);
}

#[then(expr = "the restore stream's outcome message contains {string}")]
fn then_restore_stream_outcome_message_contains(world: &mut ScenarioWorld, fragment: String) {
    let stream = world
        .last_restore_end
        .as_ref()
        .assured("a preceding step streamed a restore");
    let outcome = restore_outcome(stream.end());
    assert!(
        outcome.message.contains(&fragment),
        "the restore outcome names '{fragment}': {}",
        outcome.message
    );
}

#[then("the restore stream's report shows every step applied")]
fn then_restore_stream_report_shows_every_step_applied(world: &mut ScenarioWorld) {
    let stream = world
        .last_restore_end
        .as_ref()
        .expect("a preceding step streamed a restore");
    let outcome = restore_outcome(stream.end());
    let Some(report) = outcome.restore.as_deref() else {
        panic!("the outcome carries a restore report: {}", outcome.message);
    };
    assert!(!report.steps.is_empty(), "the report lists its steps");
    for step in &report.steps {
        assert_eq!(
            step.outcome,
            nervix_models::RestoreStepOutcome::Applied,
            "step {} of {report:?}",
            step.step
        );
    }
}

#[then(expr = "the restore stream is refused as {string}")]
fn then_restore_stream_is_refused(world: &mut ScenarioWorld, failure: String) {
    let end = world
        .last_restore_end
        .as_ref()
        .expect("a preceding step streamed a restore")
        .end();
    let TestRestoreEnd::Replied(reply) = end else {
        panic!("the restore stream was answered: {end:?}");
    };
    let RestoreDisposition::UploadFailed {
        failure: refused, ..
    } = &reply.disposition
    else {
        panic!("the restore stream was refused: {:?}", reply.disposition);
    };
    let expected = match failure.as_str() {
        "InvalidStream" => RestoreUploadFailure::InvalidStream,
        "InvalidStatement" => RestoreUploadFailure::InvalidStatement,
        "SizeMismatch" => RestoreUploadFailure::SizeMismatch,
        "DigestMismatch" => RestoreUploadFailure::DigestMismatch,
        "QuotaExceeded" => RestoreUploadFailure::QuotaExceeded,
        "StagingFailed" => RestoreUploadFailure::StagingFailed,
        other => panic!("a restore stream has no failure '{other}'"),
    };
    assert_eq!(*refused, expected, "{:?}", reply.disposition);
}

#[then("the restore stream was abandoned")]
fn then_restore_stream_was_abandoned(world: &mut ScenarioWorld) {
    let end = world
        .last_restore_end
        .as_ref()
        .expect("a preceding step streamed a restore")
        .end();
    assert!(
        matches!(end, TestRestoreEnd::Abandoned),
        "the node did not answer the abandoned stream: {end:?}"
    );
}

/// The step of a restore a scenario names for `domain`.
fn restore_step(world: &ScenarioWorld, kind: &str, domain: &str) -> RestoreStep {
    let domain = scenario_domain(world, domain);
    match kind {
        "create domain" => RestoreStep::CreateDomain(domain),
        "import resources" => RestoreStep::ImportResources(domain),
        "apply models" => RestoreStep::ApplyModels(domain),
        other => panic!("a domain has no restore step '{other}'"),
    }
}

#[given(
    expr = "restore step {string} of domain {string} on node {string} pauses before it applies"
)]
fn given_restore_step_pauses(
    world: &mut ScenarioWorld,
    kind: String,
    domain: String,
    node: String,
) {
    let step = restore_step(world, &kind, &domain);
    let node = expand_placeholders(world, &node);
    world
        .fault_injection
        .pause_restore_step_on(node_name(&node), step.clone());
    world.restore_step_pause = Some(ArmedRestorePause { node, step });
}

#[then(expr = "the restore pauses at step {string} of domain {string} on node {string}")]
async fn then_restore_pauses_at_step(
    world: &mut ScenarioWorld,
    kind: String,
    domain: String,
    node: String,
) {
    let step = restore_step(world, &kind, &domain);
    let node = expand_placeholders(world, &node);
    let fault_injection = world.fault_injection.clone();
    let node_name = node_name(&node);
    let paused = fault_injection.wait_for_restore_step_pause(&node_name, &step);
    if let Some(mut background) = world.background_restore.take() {
        background
            .wait_for_pause(paused, restore_outcome_routes(world))
            .await;
        world.background_restore = Some(background);
        return;
    }
    if let Some(started) = world.started_cli.as_mut() {
        let reached = started.keeps_running_until(paused, "its restore reached the step pause");
        nervix_primitives::time::timeout(RESTORE_PAUSE_TIMEOUT, reached)
            .await
            .unwrap_or_else(|_| panic!("the restore did not reach step {step} on node '{node}'"));
        return;
    }
    nervix_primitives::time::timeout(RESTORE_PAUSE_TIMEOUT, paused)
        .await
        .unwrap_or_else(|_| panic!("the restore did not reach step {step} on node '{node}'"));
}

#[when(expr = "the restore step pause on node {string} is released")]
fn when_restore_step_pause_is_released(world: &mut ScenarioWorld, node: String) {
    let node = expand_placeholders(world, &node);
    let pause = world
        .restore_step_pause
        .take()
        .expect("a preceding step armed a restore step pause");
    assert_eq!(pause.node, node, "the pause was armed on another node");
    world
        .fault_injection
        .release_restore_step_pause(&node_name(&pause.node), &pause.step);
}

/// How many deduplicator or window states a restore converts before the one a step names by its
/// place.
fn states_converted_before(place: &str) -> usize {
    match place {
        "first" => 0,
        "second" => 1,
        _ => panic!("a restore pauses before its first or second state, not its '{place}'"),
    }
}

#[given(
    expr = "restoring domain {string} pauses before it converts its {word} deduplicator or window \
            state"
)]
fn given_restore_conversion_pauses(world: &mut ScenarioWorld, domain: String, place: String) {
    world.fault_injection.pause_restore_branch_state_conversion(
        scenario_domain(world, &domain),
        states_converted_before(&place),
    );
}

#[then(
    expr = "the restore of domain {string} pauses before it converts its {word} deduplicator or \
            window state"
)]
async fn then_restore_conversion_pauses(world: &mut ScenarioWorld, domain: String, place: String) {
    let domain = scenario_domain(world, &domain);
    nervix_primitives::time::timeout(
        RESTORE_PAUSE_TIMEOUT,
        world
            .fault_injection
            .wait_for_restore_branch_state_conversion_pause(&domain),
    )
    .await
    .unwrap_or_else(|_| {
        panic!("the restore of '{domain}' did not reach its {place} deduplicator or window state")
    });
}

#[when(expr = "the paused restore conversion of domain {string} is released")]
fn when_restore_conversion_is_released(world: &mut ScenarioWorld, domain: String) {
    let domain = scenario_domain(world, &domain);
    world
        .fault_injection
        .release_restore_branch_state_conversion_pause(&domain);
}

/// Writes `copy` to `target` with `sections` in place of the sections of the same path. A step
/// calls it inside a job it hands off the runner task.
pub(super) fn write_archive(
    copy: &ArchiveCopy,
    replaced: &BTreeMap<String, Vec<u8>>,
    target: &Path,
) {
    let mut manifest = copy
        .manifest
        .clone()
        .expect("a verified archive has a manifest");
    for entry in &mut manifest.sections {
        if let Some(bytes) = replaced.get(entry.path.as_str()) {
            entry.length = u64::try_from(bytes.len()).expect("a section length fits 64 bits");
            entry.digest = SectionDigester::digest_of(bytes);
        }
    }
    let layout = ArchiveLayout::new(manifest).expect("the altered manifest lays out");
    // An altered archive is as sensitive as the one it was copied from: only its owner reads it.
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(target)
        .expect("the altered archive is created");
    layout
        .write_to(&mut file, |entry, connector| {
            let path = entry.path.as_str();
            let bytes = match replaced.get(path) {
                Some(bytes) => bytes,
                None => &copy.sections[path],
            };
            connector.write_all(bytes)
        })
        .unwrap_or_else(|report| panic!("the altered archive is written: {report:?}"));
}

/// Returns `stream` with the body length its first record batch message declares set to
/// `declared`, leaving every other byte, and so the stream's actual body, as it was written.
fn with_declared_record_batch_body(mut stream: Vec<u8>, declared: i64) -> Vec<u8> {
    let mut offset = 0_usize;
    loop {
        let length_start = offset
            .checked_add(4)
            .assured("the archived stream is small");
        let metadata_start = offset
            .checked_add(8)
            .assured("the archived stream is small");
        assert_eq!(
            stream[offset..length_start],
            [0xff; 4],
            "every archived message starts with the continuation marker"
        );
        let length_word: [u8; 4] = stream[length_start..metadata_start]
            .try_into()
            .assured("the length word is the four bytes after the continuation marker");
        let metadata_length = usize::try_from(i32::from_le_bytes(length_word))
            .assured("a written message declares a nonnegative metadata length");
        assert_ne!(
            metadata_length, 0,
            "the archived section reaches a record batch before its end-of-stream marker"
        );
        let metadata_end = metadata_start
            .checked_add(metadata_length)
            .assured("the archived stream is small");
        let message = arrow_ipc::root_as_message(&stream[metadata_start..metadata_end])
            .assured("the archived message verifies before its declaration is altered");
        if message.header_type() == arrow_ipc::MessageHeader::RecordBatch {
            let field = message._tab.vtable().get(arrow_ipc::Message::VT_BODYLENGTH);
            assert_ne!(
                field, 0,
                "the archived record batch declares its body length"
            );
            let table = metadata_start
                .checked_add(message._tab.loc())
                .assured("the message table lies within its metadata");
            let field_start = table
                .checked_add(usize::from(field))
                .assured("the body length field lies within its metadata");
            let field_end = field_start
                .checked_add(8)
                .assured("the body length field lies within its metadata");
            stream[field_start..field_end].copy_from_slice(&declared.to_le_bytes());
            return stream;
        }
        let body_length = usize::try_from(message.bodyLength())
            .assured("a written message declares a nonnegative body length");
        offset = metadata_end
            .checked_add(body_length)
            .assured("the archived stream is small");
    }
}

#[given(
    expr = "backup archive {string} is copied to {string} with a materialized Arrow body \
            declaring {int} bytes"
)]
async fn given_archive_with_declared_arrow_body(
    world: &mut ScenarioWorld,
    source: String,
    target: String,
    declared: i64,
) {
    let source = archive_path(world, &source);
    let target = archive_path(world, &target);
    off_the_runner(move || with_declared_arrow_body(&source, &target, declared)).await;
}

/// Copies the archive at `source` to `target` with its materialized Arrow section's first record
/// batch declaring a body of `declared` bytes.
fn with_declared_arrow_body(source: &Path, target: &Path, declared: i64) {
    let copy = copy_of_archive(source);
    let manifest = copy
        .manifest
        .as_ref()
        .assured("a verified archive has a manifest");
    let entry = manifest
        .sections
        .iter()
        .find(|entry| entry.content == SectionContent::MaterializedColumns)
        .assured("the backed-up materialized relay has an Arrow column section");
    let section = copy
        .sections
        .get(entry.path.as_str())
        .assured("the verified archive holds every section its manifest lists");
    let altered = with_declared_record_batch_body(section.clone(), declared);
    // The rewritten manifest carries the altered section's own digest, so only the Arrow scan
    // can refuse it.
    let replaced = BTreeMap::from([(entry.path.to_string(), altered)]);
    write_archive(&copy, &replaced, target);
}

#[then("every node still answers cluster status")]
async fn then_every_node_answers_cluster_status(world: &mut ScenarioWorld) {
    for node in world.cluster().node_ids() {
        let status = world
            .cluster()
            .status_text(&node, PhaseDeadline::after(STATUS_REQUEST_TIMEOUT))
            .await
            .unwrap_or_else(|report| panic!("node '{node}' answers cluster status: {report:?}"));
        assert!(
            !status.is_empty(),
            "node '{node}' returned an empty cluster status"
        );
    }
}

#[given(
    expr = "backup archive {string} is copied to {string} with native metadata above the bulk \
            budget"
)]
async fn given_large_native_metadata(world: &mut ScenarioWorld, source: String, target: String) {
    let source = archive_path(world, &source);
    let target = archive_path(world, &target);
    off_the_runner(move || with_large_native_metadata(&source, &target)).await;
}

/// Copies the archive at `source` to `target` with its parametrizer, ingestor, and processor
/// branch lifecycles and its Kafka offsets each enlarged above 32 MiB.
fn with_large_native_metadata(source: &Path, target: &Path) {
    use nervix_backup::{
        BranchLifecycleEntry, KafkaOffsetsRecord, KafkaPartitionOffset, StateField, StateValue,
    };

    let copy = copy_of_archive(source);
    let mut replaced = BTreeMap::new();
    for (path, bytes) in &copy.sections {
        if path.contains("/state/branch_lifecycle/ingestor/metric_ingestor/")
            || path.contains("/state/branch_lifecycle/parametrizer/by_tenant/")
            || path.contains("/state/branch_lifecycle/wasm_processor/filter_even_rows/")
        {
            let mut record = BranchLifecycleRecord::decode(path, bytes)
                .assured("the fixture lifecycle is current");
            let last_ingestion = record
                .branches
                .last()
                .assured("the owner captured an active branch")
                .last_ingestion
                .checked_add(Duration::from_millis(1))
                .assured("synthetic lifecycle timestamp stays in range");
            for index in 0..1024_u64 {
                record.branches.push(BranchLifecycleEntry {
                    key: nervix_models::BranchKeyFields::Direct(
                        vec![StateField {
                            name: "tenant".to_string(),
                            value: StateValue::String(format!(
                                "metadata-{index:04}-{}",
                                "x".repeat(34 * 1024)
                            )),
                        }]
                        .into_boxed_slice(),
                    ),
                    last_ingestion,
                    incarnation: 1000 + index,
                });
            }
            let encoded = record
                .encode()
                .assured("valid large lifecycle metadata encodes");
            assert!(encoded.len() > 32 * 1024 * 1024);
            replaced.insert(path.clone(), encoded);
        }
        if path.contains("/state/kafka_offset/") {
            let mut record =
                KafkaOffsetsRecord::decode(path, bytes).assured("the fixture offsets are current");
            for partition in 0..350_000_i32 {
                record.offsets.push(KafkaPartitionOffset {
                    topic: format!("metadata-{}", "z".repeat(100)),
                    partition,
                    next_offset: i64::from(partition) + 17,
                });
            }
            let encoded = record
                .encode()
                .assured("valid large offset metadata encodes");
            assert!(encoded.len() > 32 * 1024 * 1024);
            replaced.insert(path.clone(), encoded);
        }
    }
    assert_eq!(
        replaced.len(),
        4,
        "parametrizer, ingestor, processor lifecycles, and Kafka offsets records were enlarged"
    );
    write_archive(&copy, &replaced, target);
}

#[then(
    expr = "stopped restored nodes preserve every native metadata value from backup archive \
            {string}"
)]
async fn then_native_metadata_matches(world: &mut ScenarioWorld, source: String) {
    use nervix_backup::KafkaOffsetsRecord;

    /// The native metadata records the source archive holds.
    struct IngestorMetadata {
        lifecycles: Vec<BranchLifecycleRecord>,
        offsets: KafkaOffsetsRecord,
    }

    /// The source lifecycles, and how many stopped nodes hold each of them and the source offsets.
    struct NativeCopies {
        lifecycles: Vec<BranchLifecycleRecord>,
        lifecycle_copies: Vec<usize>,
        offset_copies: usize,
    }

    let source = archive_path(world, &source);
    let IngestorMetadata {
        lifecycles,
        offsets,
    } = off_the_runner(move || {
        let source = copy_of_archive(&source);
        let mut lifecycles = Vec::new();
        let mut offsets = None;
        for (path, bytes) in &source.sections {
            if path.contains("/state/branch_lifecycle/") {
                lifecycles.push(
                    BranchLifecycleRecord::decode(path, bytes).assured("source lifecycle verifies"),
                );
            }
            if path.contains("/state/kafka_offset/") {
                offsets =
                    Some(KafkaOffsetsRecord::decode(path, bytes).assured("source offsets verify"));
            }
        }
        assert!(
            !lifecycles.is_empty(),
            "the fixture holds lifecycle records"
        );
        let offsets = offsets.assured("the fixture holds Kafka offsets");
        IngestorMetadata {
            lifecycles,
            offsets,
        }
    })
    .await;
    let domain = scenario_domain(world, &world.domain);
    let nodes = world.cluster().node_ids();
    world
        .cluster_mut()
        .shutdown()
        .await
        .assured("all test node databases close before inspection");
    let mut databases = Vec::with_capacity(nodes.len());
    for node in &nodes {
        let path = world
            .cluster()
            .node_base_dir(node)
            .assured("the node directory exists")
            .join("db");
        databases.push((node.clone(), path));
    }
    // Each stopped node's database is opened and decoded on a blocking task: with records above
    // 32 MiB, inspecting three nodes takes tens of seconds.
    let lifecycle_count = lifecycles.len();
    let NativeCopies {
        lifecycles,
        lifecycle_copies,
        offset_copies,
    } = off_the_runner(move || {
        let mut lifecycle_copies = vec![0; lifecycle_count];
        let mut offset_copies = 0;
        for (node, path) in &databases {
            let (found, offsets_found) = native_restore_inspection::assert_native_checkpoint_values(
                path,
                &domain,
                &lifecycles,
                &offsets,
            );
            println!(
                "Native checkpoint copies on {node}: lifecycles={found:?}, offsets={offsets_found}"
            );
            for (copies, found) in lifecycle_copies.iter_mut().zip(found) {
                *copies += usize::from(found);
            }
            offset_copies += usize::from(offsets_found);
        }
        NativeCopies {
            lifecycles,
            lifecycle_copies,
            offset_copies,
        }
    })
    .await;
    let required_copies = if nodes.len() > 1 { 2 } else { 1 };
    for (lifecycle, copies) in lifecycles.iter().zip(lifecycle_copies) {
        assert!(
            copies >= required_copies,
            "every complete lifecycle exists on its primary and replicas: {} {} has {copies}, \
             required {required_copies}",
            lifecycle.owner_kind.as_str(),
            lifecycle.entity
        );
    }
    assert!(
        offset_copies >= required_copies,
        "the complete offset set exists on its primary and replicas"
    );
}

#[given(expr = "backup archive {string} is copied to {string} with mismatched WASM state schemas")]
async fn given_archive_with_mismatched_wasm_schemas(
    world: &mut ScenarioWorld,
    source: String,
    target: String,
) {
    let source = archive_path(world, &source);
    let target = archive_path(world, &target);
    off_the_runner(move || with_mismatched_wasm_schemas(&source, &target)).await;
}

/// Copies the archive at `source` to `target` with every WASM state descriptor naming a schema the
/// archive does not hold.
fn with_mismatched_wasm_schemas(source: &Path, target: &Path) {
    let copy = copy_of_archive(source);
    let mut replaced = BTreeMap::new();
    for (path, bytes) in &copy.sections {
        if path.contains("/state/wasm_processor/") && path.ends_with("/descriptor.rkyv") {
            let mut descriptor = WasmStateDescriptor::decode(path, bytes)
                .expect("the saved WASM descriptor decodes");
            descriptor.schema = SchemaFingerprint::from_digest([0xAA; 32]);
            replaced.insert(
                path.clone(),
                descriptor.encode().expect("the altered descriptor encodes"),
            );
        }
    }
    assert!(
        !replaced.is_empty(),
        "the archive contains WASM guest state"
    );
    write_archive(&copy, &replaced, target);
}

#[given(
    expr = "backup archive {string} is copied to {string} with an unsupported Kafka state version"
)]
async fn given_archive_with_unsupported_kafka_state(
    world: &mut ScenarioWorld,
    source: String,
    target: String,
) {
    let source = archive_path(world, &source);
    let target = archive_path(world, &target);
    off_the_runner(move || with_unsupported_kafka_state(&source, &target)).await;
}

/// Copies the archive at `source` to `target` with its Kafka domain offsets declaring a record
/// version no reader supports.
fn with_unsupported_kafka_state(source: &Path, target: &Path) {
    let copy = copy_of_archive(source);
    let mut replaced = BTreeMap::new();
    for (path, bytes) in &copy.sections {
        if path.contains("/state/kafka_offset/") && path.ends_with("/offsets.rkyv") {
            let mut changed = bytes.clone();
            changed[10..12].copy_from_slice(&999_u16.to_le_bytes());
            replaced.insert(path.clone(), changed);
        }
    }
    assert!(
        !replaced.is_empty(),
        "the archive contains Kafka domain offsets"
    );
    write_archive(&copy, &replaced, target);
}

#[given(
    expr = "backup archive {string} is copied to {string} with the archived branch incarnations \
            of {word} {string} advanced"
)]
async fn given_archive_with_advanced_incarnations(
    world: &mut ScenarioWorld,
    source: String,
    target: String,
    kind: String,
    processor: String,
) {
    let source = archive_path(world, &source);
    let target = archive_path(world, &target);
    off_the_runner(move || with_advanced_incarnations(&source, &target, &kind, &processor)).await;
}

/// Copies the archive at `source` to `target` with each branch incarnation in the archived
/// lifecycle of `processor`, a processor of `kind` as the archive spells it, advanced by one.
fn with_advanced_incarnations(source: &Path, target: &Path, kind: &str, processor: &str) {
    let copy = copy_of_archive(source);
    let prefix = format!("/state/branch_lifecycle/{kind}/{processor}/");
    let mut replaced = BTreeMap::new();
    for (path, bytes) in &copy.sections {
        if !path.contains(&prefix) || !path.ends_with("/branches.rkyv") {
            continue;
        }
        let mut lifecycle = BranchLifecycleRecord::decode(path, bytes)
            .expect("the archived branch lifecycle decodes");
        for branch in &mut lifecycle.branches {
            branch.incarnation = branch
                .incarnation
                .checked_add(1)
                .expect("an archived incarnation is below the largest u64");
        }
        replaced.insert(
            path.clone(),
            lifecycle.encode().expect("the advanced lifecycle encodes"),
        );
    }
    assert!(
        !replaced.is_empty(),
        "the archive holds the branch lifecycle of {kind} '{processor}'"
    );
    write_archive(&copy, &replaced, target);
}

#[then(expr = "backup archives {string} and {string} keep the WASM processor branch incarnations")]
async fn then_wasm_branch_incarnations_match(
    world: &mut ScenarioWorld,
    source: String,
    restored: String,
) {
    let source = archive_path(world, &source);
    let restored = archive_path(world, &restored);
    off_the_runner(move || {
        assert_eq!(
            wasm_branch_incarnations(&source, 2),
            wasm_branch_incarnations(&restored, 2),
            "the restored WASM branches keep their incarnations"
        );
    })
    .await;
}

fn wasm_branch_incarnations(path: &Path, expected: usize) -> BTreeMap<String, u64> {
    let copy = copy_of_archive(path);
    let mut values = BTreeMap::new();
    for (path, bytes) in &copy.sections {
        if path.contains("/state/branch_lifecycle/wasm_processor/filter_even_rows/")
            && path.ends_with("/branches.rkyv")
        {
            let lifecycle = BranchLifecycleRecord::decode(path, bytes)
                .expect("the archived branch lifecycle decodes");
            for branch in lifecycle.branches {
                values.insert(format!("{:?}", branch.key), branch.incarnation);
            }
        }
    }
    assert_eq!(
        values.len(),
        expected,
        "all expected WASM branches were captured"
    );
    values
}

#[then(
    expr = "backup archives {string} and {string} keep all {int} WASM processor branch \
            incarnations"
)]
async fn then_all_wasm_branch_incarnations_match(
    world: &mut ScenarioWorld,
    source: String,
    restored: String,
    expected: usize,
) {
    let source = archive_path(world, &source);
    let restored = archive_path(world, &restored);
    off_the_runner(move || {
        assert_eq!(
            wasm_branch_incarnations(&source, expected),
            wasm_branch_incarnations(&restored, expected),
            "every restored WASM branch keeps its incarnation"
        );
    })
    .await;
}

#[given(
    expr = "backup archive {string} is copied to {string} with {string} replaced by {string} in \
            the models of domain {string}"
)]
async fn given_archive_with_models_replaced(
    world: &mut ScenarioWorld,
    source: String,
    target: String,
    needle: String,
    replacement: String,
    domain: String,
) {
    let source = archive_path(world, &source);
    let target = archive_path(world, &target);
    let domain = scenario_domain(world, &domain);
    off_the_runner(move || {
        let copy = copy_of_archive(&source);
        let models_path = SectionPath::domain_models(&domain).to_string();
        let text =
            String::from_utf8(copy.sections[&models_path].clone()).expect("models.plexus is UTF-8");
        assert!(
            text.contains(&needle),
            "the models of '{domain}' hold '{needle}':\n{text}"
        );
        let altered = text.replace(&needle, &replacement);
        let replaced = BTreeMap::from([(models_path, altered.into_bytes())]);
        write_archive(&copy, &replaced, &target);
    })
    .await;
}

#[given(
    expr = "backup archive {string} is copied to {string} with one byte of version {int} of \
            resource {string} in domain {string} changed"
)]
async fn given_archive_with_a_resource_byte_changed(
    world: &mut ScenarioWorld,
    source: String,
    target: String,
    version: u64,
    resource: String,
    domain: String,
) {
    let source = archive_path(world, &source);
    let target = archive_path(world, &target);
    let domain = scenario_domain(world, &domain);
    let resource = ResourceName::parse(&resource).expect("scenario resources are valid names");
    let version = std::num::NonZeroU64::new(version).expect("versions are numbered from 1");
    let path = SectionPath::resource_archive(&domain, &resource, version).to_string();
    off_the_runner(move || {
        let copy = copy_of_archive(&source);
        let offset =
            usize::try_from(copy.offsets[&path]).expect("an offset fits the address space");
        let length = copy.sections[&path].len();
        let mut bytes = std::fs::read(&source).expect("the archive is readable");
        bytes[offset + length / 2] ^= 0xff;
        std::fs::write(&target, bytes).expect("the altered archive is written");
    })
    .await;
}

fn streamed_restore_report(world: &ScenarioWorld) -> &nervix_models::RestoreReport {
    let stream = world
        .last_restore_end
        .as_ref()
        .assured("a preceding step streamed a restore");
    restore_outcome(stream.end())
        .restore
        .as_deref()
        .assured("the completed outcome carries its full report")
}

#[then(expr = "the restore stream's complete report is saved as placeholder {string}")]
fn then_complete_restore_report_is_saved(world: &mut ScenarioWorld, placeholder: String) {
    let report = serde_json::to_string(streamed_restore_report(world))
        .assured("the current complete report serializes");
    world.placeholders.insert(placeholder, report);
}

#[then(expr = "the restore stream's complete report matches placeholder {string}")]
fn then_complete_restore_report_matches(world: &mut ScenarioWorld, placeholder: String) {
    let saved = world
        .placeholders
        .get(&placeholder)
        .assured("a complete report was saved before restart");
    let expected: nervix_models::RestoreReport =
        serde_json::from_str(saved).assured("the saved current report decodes");
    assert_eq!(streamed_restore_report(world), &expected);
}
