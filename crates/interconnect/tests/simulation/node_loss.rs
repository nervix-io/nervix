//! Judging a node's run lost by the production probes while gossip stops, a node's async workers
//! run cooperative data work, links partition, leadership moves and the whole cluster restarts.
//!
//! Layer: test harness outside the product layer order.
//! - **Owns.** Judges that probe the recorded runs of other hosts as a health round does and, while
//!   they lead, record and withdraw verdicts by the production ruling, the hosts that answer them,
//!   and when each verdict came and went.
//! - **Depends on.** The authenticated transport fixture and the production probe, its history and
//!   its ruling.
//! - **Must not know.** Raft, Chitchat, schedules, or how a server proposes a verdict.

use std::collections::BTreeMap;

use futures_util::future::join_all;
use nervix_execution::{COOPERATIVE_UNIT_ITEMS, yield_unit};
use nervix_interconnect::{
    ApplicationHealthProbe, HealthProbeAnswer, LossRuling, RunProbes, RunStanding,
};
use nervix_models::ClusterParameterValues;
use nervix_primitives::{sync::CancellationToken, task::JoinHandle};

use super::*;

const LEADER: &str = "leader";
const SUCCESSOR: &str = "successor";
const NODE: &str = "node";
const RETURNING: &str = "returning";
const ABSENT: &str = "absent";
const DIRECTOR: &str = "director";

/// How long a judge waits between two rounds, the default health probe interval.
const ROUND_INTERVAL: Duration = Duration::from_secs(1);
/// How long a judge's gossip with one node waits before it begins another exchange, the default
/// gossip interval.
const GOSSIP_INTERVAL: Duration = Duration::from_millis(500);
/// How long the director waits for one step of a run. A repaired partition can take most of the
/// liveness recovery budget before the transport carries probes again, so a step spans it.
const STEP_DEADLINE: Duration = Duration::from_secs(75);
/// How long a run without a verdict is watched: three times the interval that would record one.
const WATCHED: Duration = Duration::from_secs(30);

/// The 64-bit words one batch of the busy node's cooperative load hashes: two units of
/// [`COOPERATIVE_UNIT_ITEMS`] words, 16 KiB, in each simulated tick.
const LOAD_WORDS_PER_TICK: usize = 2 * COOPERATIVE_UNIT_ITEMS;
/// How long the busy node's load waits between two batches: one tick of the simulation.
const LOAD_TICK: Duration = Duration::from_millis(1);

fn interval() -> Duration {
    ClusterParameterValues::default().node_unavailability_timeout()
}

fn node_name(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("fixture node names are valid")
}

fn run_of(name: &str, incarnation: u64) -> ClusterNodeIdentity {
    ClusterNodeIdentity::new(node_name(name), ClusterNodeIncarnation::new(incarnation))
}

fn elapsed() -> Duration {
    turmoil::sim_elapsed().assured("the fixture reads the clock inside its simulation")
}

/// A verdict as the simulated cluster recorded it: by which judge, and when.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Loss {
    by: &'static str,
    at: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RecordedRun {
    incarnation: u64,
    loss: Option<Loss>,
}

/// What the simulated cluster has recorded, which every host applies at once. It stands in for the
/// replicated state, whose own protocol this simulation does not model.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Recorded {
    leader: &'static str,
    runs: BTreeMap<&'static str, RecordedRun>,
}

impl Recorded {
    /// Run 1 of each of `nodes` recorded, with `LEADER` leading.
    fn of(nodes: &[&'static str]) -> Self {
        let runs = nodes
            .iter()
            .map(|node| {
                let run = RecordedRun {
                    incarnation: 1,
                    loss: None,
                };
                (*node, run)
            })
            .collect();
        Self {
            leader: LEADER,
            runs,
        }
    }

    fn loss(&self, node: &str) -> Option<Loss> {
        self.runs
            .get(node)
            .assured("the fixture recorded the node")
            .loss
    }
}

/// Which run of a host is up, if any.
type Power = Option<u64>;

/// One gossip exchange, which a host that lost its gossip never answers.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct SimulatedGossip;

impl InterconnectRequest for SimulatedGossip {
    type Response = ();
    const NAME: &'static str = "simulation_gossip";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Discovery;
    const REQUIRES_LIVE_TARGET: bool = false;
}

/// One host that probes the recorded runs of the others, and judges them while it leads.
struct Judge {
    name: &'static str,
    transport: Transport,
    probes: RunProbes,
    recorded: watch::Sender<Recorded>,
    standings: watch::Sender<BTreeMap<&'static str, RunStanding>>,
}

impl Judge {
    /// One health round over members no gossip lists: a member whose recorded run is present is
    /// live and keeps its target, one whose recorded run this judge has not probed yet is live and
    /// has a target for its probe alone, and any other has a target for its probe alone.
    async fn round(&mut self) {
        let recorded = self.recorded.borrow().clone();
        let followed = recorded
            .runs
            .iter()
            .map(|(node, run)| {
                let incarnation = ClusterNodeIncarnation::new(run.incarnation);
                (node_name(node), Some(incarnation))
            })
            .collect();
        self.probes.follow(&followed);

        let present = self
            .probes
            .present_runs(nervix_primitives::time::Instant::now(), interval());
        let unprobed = self.probes.unprobed_runs();
        let mut live = BTreeSet::from([self.transport.node_id().clone()]);
        let mut answering = BTreeMap::new();
        let mut unanswering = BTreeMap::new();
        for (node, run) in &recorded.runs {
            let endpoint = NodeEndpoint::new(*node, PORT);
            let run = run_of(node, run.incarnation);
            if present.contains(&run) {
                live.insert(node_name(node));
                answering.insert(node_name(node), endpoint);
            } else {
                if unprobed.contains(&run) {
                    live.insert(node_name(node));
                }
                unanswering.insert(node_name(node), endpoint);
            }
        }
        self.transport.keep_outbound_targets(&unanswering);
        self.transport.replace_live_nodes(&live);
        self.transport.replace_outbound_targets(&answering);

        let transport = &self.transport;
        let ended = join_all(recorded.runs.iter().map(|(node, run)| async move {
            let answered = transport.probe_health(&node_name(node)).await;
            let observed_at = nervix_primitives::time::Instant::now();
            (*node, *run, HealthProbeAnswer::of(&answered), observed_at)
        }))
        .await;
        for (node, run, answer, observed_at) in ended {
            self.probes.record(
                &node_name(node),
                Some(ClusterNodeIncarnation::new(run.incarnation)),
                &answer,
                observed_at,
                interval(),
            );
        }
        self.judge();
        let standings = recorded
            .runs
            .iter()
            .map(|(node, run)| (*node, self.standing(node, run.incarnation)))
            .collect();
        self.standings.send_replace(standings);
    }

    fn standing(&self, node: &str, incarnation: u64) -> RunStanding {
        self.probes.standing(
            &node_name(node),
            Some(ClusterNodeIncarnation::new(incarnation)),
            nervix_primitives::time::Instant::now(),
            interval(),
        )
    }

    /// Records and withdraws the verdicts this judge's probes call for, while it leads.
    fn judge(&self) {
        let recorded = self.recorded.borrow().clone();
        if recorded.leader != self.name {
            return;
        }
        for (node, run) in recorded.runs {
            let ruling = self.probes.ruling(
                &run_of(node, run.incarnation),
                run.loss.is_some(),
                nervix_primitives::time::Instant::now(),
                interval(),
            );
            let loss = match ruling {
                Some(LossRuling::Record) => Some(Loss {
                    by: self.name,
                    at: elapsed(),
                }),
                Some(LossRuling::Withdraw) => None,
                None => continue,
            };
            self.recorded.send_modify(|recorded| {
                let judged = recorded
                    .runs
                    .get_mut(node)
                    .assured("a fixture node stays recorded");
                if judged.incarnation == run.incarnation {
                    judged.loss = loss;
                }
            });
        }
    }
}

/// What every host of one run shares.
#[derive(Clone)]
struct Run {
    seed: u64,
    recorded: watch::Sender<Recorded>,
    done: watch::Sender<bool>,
    finished: watch::Sender<usize>,
}

impl Run {
    fn new(seed: u64, nodes: &[&'static str]) -> Self {
        Self {
            seed,
            recorded: watch::channel(Recorded::of(nodes)).0,
            done: watch::channel(false).0,
            finished: watch::channel(0).0,
        }
    }

    fn seed_of(&self, host: u64, incarnation: u64) -> u64 {
        self.seed
            .checked_mul(100)
            .and_then(|seed| seed.checked_add(host * 10))
            .and_then(|seed| seed.checked_add(incarnation))
            .assured("fixture seeds fit u64")
    }

    fn host_finished(&self) {
        self.finished.send_modify(|count| {
            *count = count
                .checked_add(1)
                .assured("a fixture has a handful of hosts");
        });
    }

    /// Adds a host that answers every probe as its running run, for as long as `power` names one,
    /// and never answers a gossip exchange.
    fn add_node(
        &self,
        simulation: &mut turmoil::Sim<'_>,
        name: &'static str,
        host: u64,
        credentials: Credentials,
        power: &watch::Sender<Power>,
    ) {
        self.add_node_with_load(simulation, name, host, credentials, power, None);
    }

    /// Adds a node as [`Self::add_node`] does whose async runtime also runs [`cooperative_load`]
    /// from its start to the end of the run, and returns how many units of it the node has done.
    fn add_busy_node(
        &self,
        simulation: &mut turmoil::Sim<'_>,
        name: &'static str,
        host: u64,
        credentials: Credentials,
        power: &watch::Sender<Power>,
    ) -> watch::Receiver<u64> {
        let (units, units_rx) = watch::channel(0);
        self.add_node_with_load(simulation, name, host, credentials, power, Some(units));
        units_rx
    }

    fn add_node_with_load(
        &self,
        simulation: &mut turmoil::Sim<'_>,
        name: &'static str,
        host: u64,
        credentials: Credentials,
        power: &watch::Sender<Power>,
        load: Option<watch::Sender<u64>>,
    ) {
        let run = self.clone();
        let power = power.subscribe();
        simulation.host(name, move || {
            let run = run.clone();
            let credentials = credentials.clone();
            let mut power = power.clone();
            let mut done = run.done.subscribe();
            let load = load.clone();
            async move {
                HostSupervisor::run(async move {
                    let load =
                        load.map(|units| nervix_primitives::task::spawn(cooperative_load(units)));
                    while !*done.borrow_and_update() {
                        nervix_primitives::task::consume_budget().await;
                        let running = *power.borrow_and_update();
                        let Some(incarnation) = running else {
                            nervix_primitives::select! {
                                changed = power.changed() => changed
                                    .assured("the director keeps the power switch"),
                                changed = done.changed() => changed
                                    .assured("the run keeps its end signal"),
                            }
                            continue;
                        };
                        let transport =
                            bind(name, credentials.clone(), run.seed_of(host, incarnation)).await;
                        transport
                            .register_handler::<ApplicationHealthProbe, _, _>(move |_, _| {
                                let identity = run_of(name, incarnation);
                                async move { identity }
                            })
                            .assured("the fixture registers its probe handler once");
                        transport
                            .register_handler::<SimulatedGossip, _, _>(|_, _| async move {
                                std::future::pending::<()>().await;
                            })
                            .assured("the fixture registers its gossip handler once");
                        nervix_primitives::select! {
                            changed = power.changed() => changed
                                .assured("the director keeps the power switch"),
                            changed = done.changed() => changed
                                .assured("the run keeps its end signal"),
                        }
                        transport.shutdown(super::teardown_ceiling()).await;
                        assert_stopped(&transport).await;
                    }
                    if let Some(load) = load {
                        load.abort();
                    }
                    run.host_finished();
                    Ok::<(), io::Error>(())
                })
                .await
            }
        });
    }

    /// Adds a host that probes the recorded runs in rounds for as long as `power` names its run, and
    /// judges them while it leads. Each run starts without observations, and gossips with every
    /// recorded node from before its first round.
    fn add_judge(
        &self,
        simulation: &mut turmoil::Sim<'_>,
        name: &'static str,
        host: u64,
        credentials: Credentials,
        power: &watch::Sender<Power>,
    ) -> watch::Receiver<BTreeMap<&'static str, RunStanding>> {
        let (standings, standings_rx) = watch::channel(BTreeMap::new());
        let run = self.clone();
        let power = power.subscribe();
        simulation.host(name, move || {
            let run = run.clone();
            let credentials = credentials.clone();
            let standings = standings.clone();
            let mut power = power.clone();
            let mut done = run.done.subscribe();
            async move {
                HostSupervisor::run(async move {
                    while !*done.borrow_and_update() {
                        nervix_primitives::task::consume_budget().await;
                        let running = *power.borrow_and_update();
                        let Some(incarnation) = running else {
                            nervix_primitives::select! {
                                changed = power.changed() => changed
                                    .assured("the director keeps the power switch"),
                                changed = done.changed() => changed
                                    .assured("the run keeps its end signal"),
                            }
                            continue;
                        };
                        let transport =
                            bind(name, credentials.clone(), run.seed_of(host, incarnation)).await;
                        let mut judge = Judge {
                            name,
                            transport: transport.clone(),
                            probes: RunProbes::default(),
                            recorded: run.recorded.clone(),
                            standings: standings.clone(),
                        };
                        let gossip = Gossip::with_every_node(&transport, &run.recorded.borrow());
                        nervix_primitives::time::sleep(ROUND_INTERVAL).await;
                        while *power.borrow() == running && !*done.borrow() {
                            nervix_primitives::task::consume_budget().await;
                            judge.round().await;
                            nervix_primitives::time::sleep(ROUND_INTERVAL).await;
                        }
                        gossip.end().await;
                        standings.send_replace(BTreeMap::new());
                        transport.shutdown(super::teardown_ceiling()).await;
                        assert_stopped(&transport).await;
                    }
                    run.host_finished();
                    Ok::<(), io::Error>(())
                })
                .await
            }
        });
        standings_rx
    }

    /// Ends every host and waits for `hosts` of them.
    async fn end(&self, hosts: usize) {
        self.done.send_replace(true);
        let mut finished = self.finished.subscribe();
        wait_for_count(&mut finished, hosts).await;
    }
}

/// One judge's gossip: an exchange in flight with every recorded node, over whatever connection
/// reaches it. No fixture node answers one, so each lasts as long as its connection does.
struct Gossip {
    ended: CancellationToken,
    workers: Vec<JoinHandle<()>>,
}

impl Gossip {
    fn with_every_node(transport: &Transport, recorded: &Recorded) -> Self {
        let ended = CancellationToken::new();
        let mut workers = Vec::new();
        for node in recorded.runs.keys().copied() {
            let transport = transport.clone();
            let ended = ended.clone();
            workers.push(nervix_primitives::task::spawn(async move {
                ended
                    .run_until_cancelled(Self::exchange_with(&transport, node))
                    .await;
            }));
        }
        Self { ended, workers }
    }

    /// Begins one exchange after another with `node`, restoring its target as gossip does.
    async fn exchange_with(transport: &Transport, node: &'static str) {
        loop {
            nervix_primitives::task::consume_budget().await;
            transport.restore_outbound_target(node_name(node), NodeEndpoint::new(node, PORT));
            let exchanged = transport.request(&node_name(node), SimulatedGossip).await;
            assert!(exchanged.is_err(), "a deaf node answered a gossip exchange");
            nervix_primitives::time::sleep(GOSSIP_INTERVAL).await;
        }
    }

    async fn end(self) {
        self.ended.cancel();
        for worker in self.workers {
            worker
                .await
                .assured("a gossip worker ends only by its cancellation");
        }
    }
}

/// Data work that cannot finish in one poll, run cooperatively on a node's async runtime until its
/// host ends: it hashes a 16 KiB buffer in units of [`COOPERATIVE_UNIT_ITEMS`] 64-bit words, and
/// [`yield_unit`] ends each unit. `units` counts the units done.
///
/// Turmoil charges CPU work no simulated time and advances a host's paused clock only once its
/// runtime is idle, so a load that never stopped would stop the simulation's clock. The load
/// therefore hashes the whole buffer in each simulated tick and then waits for the next tick; within
/// a batch, the node's other tasks, its transport and probe handler among them, run only at the
/// yields that end its units.
async fn cooperative_load(units: watch::Sender<u64>) {
    let mut words = vec![0u64; LOAD_WORDS_PER_TICK];
    // FNV-1a's offset basis and prime: a hash mixer, whose arithmetic wraps by definition.
    let mut digest: u64 = 0xcbf2_9ce4_8422_2325;
    loop {
        nervix_primitives::task::consume_budget().await;
        for unit in words.chunks_mut(COOPERATIVE_UNIT_ITEMS) {
            nervix_primitives::task::consume_budget().await;
            for word in unit {
                digest = (digest ^ *word).wrapping_mul(0x0100_0000_01b3);
                *word = digest;
            }
            yield_unit().await;
            units.send_modify(|done| {
                *done = done.checked_add(1).assured("a run's units fit u64");
            });
        }
        nervix_primitives::time::sleep(LOAD_TICK).await;
    }
}

/// Waits until `holds` accepts what `receiver` holds, within the bound of one step.
async fn wait_until<T>(
    receiver: &mut watch::Receiver<T>,
    what: &str,
    holds: impl FnMut(&T) -> bool,
) {
    let waited = nervix_primitives::time::timeout(STEP_DEADLINE, receiver.wait_for(holds)).await;
    match waited {
        Ok(Ok(_)) => {}
        Ok(Err(_)) => panic!("the fixture ended before {what}"),
        Err(_) => panic!("the step deadline passed before {what}"),
    }
}

/// The bounds of a run that waits through partitions and restarts.
fn loss_config(seed: u64) -> SimulationConfig {
    let mut simulation = fault_config(seed);
    simulation.bounds.simulated_duration = Duration::from_secs(240);
    simulation.bounds.max_steps = NonZeroUsize::new(400_000).assured("the step bound is nonzero");
    simulation.bounds.wall_duration = Duration::from_secs(120);
    simulation
}

#[test]
fn a_node_that_answers_probes_while_gossip_never_reaches_it_is_never_lost() {
    Scenario {
        name: "a node that answers probes while gossip never reaches it is never lost",
        fault_plan: "every gossip exchange to the node goes unanswered for three times the \
                     unavailability interval, over the connection its probes travel; no link is \
                     cut, and membership lists the node live only while it answers",
        seeds: &[601, 603],
    }
    .check(loss_config, gossip_never_reaches_the_node);
}

fn gossip_never_reaches_the_node(scenario: ScenarioRun) -> Result<(), SimulationError> {
    let run = Run::new(scenario.seed(), &[NODE]);
    let trace = scenario.trace();
    let authority = Authority::new();
    let leader_credentials = authority.issue(LEADER);
    let node_credentials = authority.issue(NODE);
    scenario.simulate(move |simulation| {
        let (power, _) = watch::channel(Some(1));
        run.add_node(simulation, NODE, 1, node_credentials, &power);
        let mut standings = run.add_judge(simulation, LEADER, 2, leader_credentials, &power);
        let run = run.clone();
        simulation.client(DIRECTOR, async move {
            let _power = power;
            wait_until(&mut standings, "the node answered", |standings| {
                standings.get(NODE) == Some(&RunStanding::Answering)
            })
            .await;
            trace.record(DIRECTOR, "the node answers its probes");
            let mut recorded = run.recorded.subscribe();
            let watched_until = elapsed() + WATCHED;
            while elapsed() < watched_until {
                nervix_primitives::task::consume_budget().await;
                assert_eq!(recorded.borrow_and_update().loss(NODE), None);
                assert_eq!(
                    standings.borrow_and_update().get(NODE),
                    Some(&RunStanding::Answering),
                    "an unanswered gossip exchange changed what the probes found"
                );
                nervix_primitives::time::sleep(ROUND_INTERVAL).await;
            }
            trace.record(
                DIRECTOR,
                "gossip stayed unanswered and nothing was recorded",
            );
            run.end(2).await;
            Ok(())
        });
    })
}

#[test]
fn a_node_whose_async_workers_run_cooperative_data_work_is_never_lost() {
    Scenario {
        name: "a node whose async workers run cooperative data work is never lost",
        fault_plan: "the node runs cooperative CPU work on its async runtime from its start to \
                     the end of the run, a batch of units in every simulated tick, while the \
                     leader probes it for three times the unavailability interval; no link is \
                     cut, and no gossip exchange is answered",
        seeds: &[641, 643],
    }
    .check(loss_config, busy_node);
}

fn busy_node(scenario: ScenarioRun) -> Result<(), SimulationError> {
    let run = Run::new(scenario.seed(), &[NODE]);
    let trace = scenario.trace();
    let authority = Authority::new();
    let leader_credentials = authority.issue(LEADER);
    let node_credentials = authority.issue(NODE);
    scenario.simulate(move |simulation| {
        let (power, _) = watch::channel(Some(1));
        let mut units = run.add_busy_node(simulation, NODE, 1, node_credentials, &power);
        let mut standings = run.add_judge(simulation, LEADER, 2, leader_credentials, &power);
        let run = run.clone();
        simulation.client(DIRECTOR, async move {
            let _power = power;
            wait_until(&mut standings, "the busy node answered", |standings| {
                standings.get(NODE) == Some(&RunStanding::Answering)
            })
            .await;
            trace.record(DIRECTOR, "the busy node answers its probes");
            let mut recorded = run.recorded.subscribe();
            let mut done = *units.borrow_and_update();
            let watched_until = elapsed() + WATCHED;
            while elapsed() < watched_until {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::time::sleep(ROUND_INTERVAL).await;
                assert_eq!(recorded.borrow_and_update().loss(NODE), None);
                assert_eq!(
                    standings.borrow_and_update().get(NODE),
                    Some(&RunStanding::Answering),
                    "the node's cooperative load changed what the probes found"
                );
                let now = *units.borrow_and_update();
                assert!(
                    now > done,
                    "the node's load ran throughout the round: {done} units then {now}"
                );
                done = now;
            }
            trace.record(
                DIRECTOR,
                "the node stayed busy, answered every probe and nothing was recorded",
            );
            run.end(2).await;
            Ok(())
        });
    })
}

#[test]
fn a_partitioned_node_is_lost_after_the_interval_and_found_again_after_repair() {
    Scenario {
        name: "a partitioned node is lost after the interval and found again after repair",
        fault_plan: "partition the leader from the node until its run is recorded lost, then \
                     repair the link until the same run withdraws the verdict",
        seeds: &[611, 613],
    }
    .check(loss_config, interconnect_partition);
}

fn interconnect_partition(scenario: ScenarioRun) -> Result<(), SimulationError> {
    let run = Run::new(scenario.seed(), &[NODE]);
    let trace = scenario.trace();
    let authority = Authority::new();
    let leader_credentials = authority.issue(LEADER);
    let node_credentials = authority.issue(NODE);
    scenario.simulate(move |simulation| {
        let (power, _) = watch::channel(Some(1));
        run.add_node(simulation, NODE, 1, node_credentials, &power);
        let mut standings = run.add_judge(simulation, LEADER, 2, leader_credentials, &power);
        let run = run.clone();
        simulation.client(DIRECTOR, async move {
            let _power = power;
            let mut recorded = run.recorded.subscribe();
            wait_until(&mut standings, "the node answered", |standings| {
                standings.get(NODE) == Some(&RunStanding::Answering)
            })
            .await;
            turmoil::partition(LEADER, NODE);
            let partitioned_at = elapsed();
            wait_until(&mut recorded, "the node was recorded lost", |recorded| {
                recorded.loss(NODE).is_some()
            })
            .await;
            let loss = recorded
                .borrow()
                .loss(NODE)
                .assured("the wait accepts only a recorded loss");
            let judged_after = loss
                .at
                .checked_sub(partitioned_at)
                .assured("a verdict follows its partition");
            assert!(
                judged_after >= interval(),
                "the run was recorded lost {judged_after:?} after its link was cut"
            );
            trace.record(DIRECTOR, "the partitioned run was recorded lost");

            turmoil::repair(LEADER, NODE);
            wait_until(&mut recorded, "the verdict was withdrawn", |recorded| {
                recorded.loss(NODE).is_none()
            })
            .await;
            assert_eq!(
                recorded.borrow().runs.get(NODE).map(|run| run.incarnation),
                Some(1),
                "the same run answered again"
            );
            trace.record(
                DIRECTOR,
                "the verdict was withdrawn once the run answered again",
            );
            run.end(2).await;
            Ok(())
        });
    })
}

#[test]
fn a_new_leader_withdraws_a_verdict_its_probes_refute_and_keeps_one_they_bear_out() {
    Scenario {
        name: "a new leader withdraws a verdict its probes refute and keeps one they bear out",
        fault_plan: "partition only the first leader from the node until it records it lost, move \
                     leadership to a successor that reaches the node, partition the successor \
                     too, move leadership back while the verdict stands, then repair both links",
        seeds: &[621, 623],
    }
    .check(loss_config, leadership_moves_while_a_verdict_is_recorded);
}

fn leadership_moves_while_a_verdict_is_recorded(
    scenario: ScenarioRun,
) -> Result<(), SimulationError> {
    let run = Run::new(scenario.seed(), &[NODE]);
    let trace = scenario.trace();
    let authority = Authority::new();
    let leader_credentials = authority.issue(LEADER);
    let successor_credentials = authority.issue(SUCCESSOR);
    let node_credentials = authority.issue(NODE);
    scenario.simulate(move |simulation| {
        let (power, _) = watch::channel(Some(1));
        run.add_node(simulation, NODE, 1, node_credentials, &power);
        let mut leader_standings = run.add_judge(simulation, LEADER, 2, leader_credentials, &power);
        let mut successor_standings =
            run.add_judge(simulation, SUCCESSOR, 3, successor_credentials, &power);
        let run = run.clone();
        simulation.client(DIRECTOR, async move {
            let _power = power;
            let mut recorded = run.recorded.subscribe();
            for standings in [&mut leader_standings, &mut successor_standings] {
                wait_until(standings, "both judges reached the node", |standings| {
                    standings.get(NODE) == Some(&RunStanding::Answering)
                })
                .await;
            }
            turmoil::partition(LEADER, NODE);
            wait_until(
                &mut recorded,
                "the leader recorded the node lost",
                |recorded| recorded.loss(NODE).is_some_and(|loss| loss.by == LEADER),
            )
            .await;
            assert_eq!(
                successor_standings.borrow_and_update().get(NODE),
                Some(&RunStanding::Answering),
                "only the leader lost the node"
            );
            trace.record(DIRECTOR, "the leader recorded the node lost");

            run.recorded
                .send_modify(|recorded| recorded.leader = SUCCESSOR);
            wait_until(
                &mut recorded,
                "the successor withdrew the verdict",
                |recorded| recorded.loss(NODE).is_none(),
            )
            .await;
            trace.record(
                DIRECTOR,
                "the successor withdrew the verdict its probes refute",
            );

            turmoil::partition(SUCCESSOR, NODE);
            let partitioned_at = elapsed();
            wait_until(
                &mut recorded,
                "the successor recorded the node lost",
                |recorded| recorded.loss(NODE).is_some_and(|loss| loss.by == SUCCESSOR),
            )
            .await;
            let standing_verdict = recorded.borrow().loss(NODE);
            assert!(
                standing_verdict.is_some_and(|loss| {
                    loss.at
                        .checked_sub(partitioned_at)
                        .is_some_and(|judged_after| judged_after >= interval())
                }),
                "the successor judged by its own probes alone: {standing_verdict:?}"
            );

            run.recorded
                .send_modify(|recorded| recorded.leader = LEADER);
            let kept_until = elapsed() + interval();
            while elapsed() < kept_until {
                nervix_primitives::task::consume_budget().await;
                assert_eq!(
                    recorded.borrow_and_update().loss(NODE),
                    standing_verdict,
                    "a new leader whose probes fail too keeps the verdict it found"
                );
                nervix_primitives::time::sleep(ROUND_INTERVAL).await;
            }
            trace.record(DIRECTOR, "the next leader kept the verdict it found");

            turmoil::repair(LEADER, NODE);
            turmoil::repair(SUCCESSOR, NODE);
            wait_until(&mut recorded, "the verdict was withdrawn", |recorded| {
                recorded.loss(NODE).is_none()
            })
            .await;
            trace.record(DIRECTOR, "the verdict was withdrawn after repair");
            run.end(3).await;
            Ok(())
        });
    })
}

#[test]
fn a_restarted_cluster_loses_only_a_node_that_stays_silent_for_the_interval() {
    Scenario {
        name: "a restarted cluster loses only a node that stays silent for the interval",
        fault_plan: "stop the leader and both nodes, start the leader as a new process that has \
                     probed nobody, start one node as a new run within the interval and record \
                     that run, and leave the other node down",
        seeds: &[631, 633],
    }
    .check(loss_config, whole_cluster_restart);
}

fn whole_cluster_restart(scenario: ScenarioRun) -> Result<(), SimulationError> {
    let run = Run::new(scenario.seed(), &[RETURNING, ABSENT]);
    let trace = scenario.trace();
    let authority = Authority::new();
    let leader_credentials = authority.issue(LEADER);
    let returning_credentials = authority.issue(RETURNING);
    let absent_credentials = authority.issue(ABSENT);
    scenario.simulate(move |simulation| {
        let (leader_power, _) = watch::channel(Some(1));
        let (returning_power, _) = watch::channel(Some(1));
        let (absent_power, _) = watch::channel(Some(1));
        run.add_node(
            simulation,
            RETURNING,
            1,
            returning_credentials,
            &returning_power,
        );
        run.add_node(simulation, ABSENT, 2, absent_credentials, &absent_power);
        let mut standings = run.add_judge(simulation, LEADER, 3, leader_credentials, &leader_power);
        let run = run.clone();
        simulation.client(DIRECTOR, async move {
            let mut recorded = run.recorded.subscribe();
            wait_until(&mut standings, "both nodes answered", |standings| {
                [RETURNING, ABSENT]
                    .iter()
                    .all(|node| standings.get(node) == Some(&RunStanding::Answering))
            })
            .await;
            for power in [&leader_power, &returning_power, &absent_power] {
                power.send_replace(None);
            }
            nervix_primitives::time::sleep(Duration::from_secs(5)).await;
            assert_eq!(recorded.borrow_and_update().loss(RETURNING), None);
            assert_eq!(recorded.borrow_and_update().loss(ABSENT), None);

            leader_power.send_replace(Some(2));
            let leader_started_at = elapsed();
            trace.record(DIRECTOR, "the leader restarted before either node");
            let returns_at = leader_started_at + interval() / 2;
            while elapsed() < returns_at {
                nervix_primitives::task::consume_budget().await;
                assert_eq!(
                    recorded.borrow_and_update().runs,
                    Recorded::of(&[RETURNING, ABSENT]).runs,
                    "a leader that has just started recorded a node lost"
                );
                nervix_primitives::time::sleep(Duration::from_millis(250)).await;
            }
            returning_power.send_replace(Some(2));
            wait_until(
                &mut standings,
                "the new run answered unrecorded",
                |standings| {
                    standings.get(RETURNING)
                        == Some(&RunStanding::Unrecorded(ClusterNodeIncarnation::new(2)))
                },
            )
            .await;
            trace.record(DIRECTOR, "a node's new run answered before it was recorded");
            wait_until(
                &mut recorded,
                "the absent node was recorded lost",
                |recorded| recorded.loss(ABSENT).is_some(),
            )
            .await;
            let loss = recorded
                .borrow()
                .loss(ABSENT)
                .assured("the wait accepts only a recorded loss");
            let judged_after = loss
                .at
                .checked_sub(leader_started_at)
                .assured("the verdict follows the leader's start");
            assert!(
                judged_after >= interval(),
                "the absent node was recorded lost {judged_after:?} after its leader started"
            );
            assert_eq!(
                recorded.borrow().loss(RETURNING),
                None,
                "a node whose new run answers is never lost"
            );
            trace.record(DIRECTOR, "only the absent node was recorded lost");

            run.recorded.send_modify(|recorded| {
                recorded.runs.insert(
                    RETURNING,
                    RecordedRun {
                        incarnation: 2,
                        loss: None,
                    },
                );
            });
            wait_until(
                &mut standings,
                "the recorded new run answered",
                |standings| standings.get(RETURNING) == Some(&RunStanding::Answering),
            )
            .await;
            assert_eq!(recorded.borrow().loss(RETURNING), None);
            assert_eq!(recorded.borrow().loss(ABSENT), Some(loss));
            trace.record(DIRECTOR, "the new run is recorded and answers");
            run.end(3).await;
            Ok(())
        });
    })
}
