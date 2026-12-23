//! The stops an entity swap makes before its main hold, run on a whole domain.
//!
//! Layer: test harness.
//! - **Owns.** Tests that a chain of parts of every reading kind, all of which one swap replaces,
//!   sends on what each of them holds as it stops, once and out of the domain, and that the parts
//!   the stops ended read on once a restore put them back.
//! - **Depends on.** The production entity swap and its restore, the client emitter an application
//!   reads, the graph the runtime's fixtures run on one node.
//! - **Must not know.** Control-plane orchestration or a client session's transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_primitives::{
    task::{JoinHandle, consume_budget, spawn},
    time::timeout,
};

use super::{running_graph::RunningGraph, *};

/// Far longer than a swap of a few idle parts takes, and far shorter than the hour each route of
/// the chain rests its rows.
const CHAIN_BOUND: Duration = Duration::from_secs(30);

/// Four parts in a row. The junction `z_first`, the reingestor `second` that reads what it writes
/// and the junction `a_third` that reads what the reingestor writes each rest a row for an hour
/// before they send it on. The emitter `audit` hands what the last of them writes to an
/// application.
///
/// The names of the junctions sort against the order rows flow, so a swap that stopped them by name
/// would stop `z_first` once it already holds what `z_first` writes.
const RESTING_CHAIN: &str = "
    CREATE UNPACED DOMAIN stops;
    CREATE SCHEMA rec ( k STRING );
    CREATE RELAY entered SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY after_first SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY after_second SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY after_third SCHEMA rec UNPARAMETRIZED;
    CREATE JUNCTION z_first FROM entered UNPARAMETRIZED
      TO after_first INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
    CREATE REINGESTOR second FROM after_first
      TO after_second INHERIT ALL UNPARAMETRIZED FLUSH EACH 1h MAX BATCH SIZE 1MiB;
    CREATE JUNCTION a_third FROM after_second UNPARAMETRIZED
      TO after_third INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
    CREATE CLIENT CONSUMER EMITTER audit FROM after_third
      TO SCHEMA rec MODE ACK SEQUENTIAL ACK TIMEOUT 1m RETRY POLICY BACKOFF 100ms MAX 1s
      INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
";

/// Every part of the chain, in node order.
fn chain_parts() -> Vec<NodeRef> {
    let parts = vec![
        NodeRef::new(ModelKind::Junction, named::<ModelName>("z_first")),
        NodeRef::new(ModelKind::Reingestor, named::<ModelName>("second")),
        NodeRef::new(ModelKind::Junction, named::<ModelName>("a_third")),
        NodeRef::new(ModelKind::Emitter, named::<ModelName>("audit")),
    ];
    SortedSet::from_unsorted(parts).into_vec()
}

/// The resting chain running on a cluster of one node.
struct RunningChain {
    graph: RunningGraph,
}

impl RunningChain {
    async fn start() -> Self {
        Self {
            graph: RunningGraph::start("resting chain", RESTING_CHAIN).await,
        }
    }

    /// Sends one row into the chain and returns what its source hears once the row left it.
    async fn enter(&self) -> AckCompletion {
        let row = test_runtime_row([("k".to_string(), RuntimeValue::String("row".to_string()))]);
        self.graph.enter("entered", row).await
    }

    fn desired_revision(&self) -> Arc<ExecutionRevision> {
        ExecutionRevision::from_scheduled(&self.graph.scheduled)
            .assured("the chain schedules a complete revision")
    }

    /// The change that replaces every part, with the stop order the registry decides for it.
    fn change_of_every_part(&self) -> EntitySwapExecution {
        let schedule = &self.graph.scheduled.schedule;
        let entities = chain_parts();
        let held = crate::registry::entity_pause_relays_for_schedule(schedule, &entities);
        EntitySwapExecution {
            stop_order: SwapStopOrder::plan(schedule, &entities, &held),
            entities,
            reassignments: Vec::new(),
            dynamic_updates: Vec::new(),
            state_purges: BTreeMap::new(),
            gate_relays: Vec::new(),
            forced_recovery_relays: Vec::new(),
        }
    }

    async fn swap_every_part(&self) {
        let change = self.change_of_every_part();
        let RunningGraph {
            runtime, domain, ..
        } = &self.graph;
        timeout(
            CHAIN_BOUND,
            runtime.swap_scheduled_nodes(domain, self.desired_revision(), &change),
        )
        .await
        .expect("no part the swap stops waits for a relay the same swap holds")
        .expect("the swap replaces every part");
    }

    /// Stops every part as a swap of all of them does before its main hold, and puts back what the
    /// stops ended.
    async fn stop_and_put_back_every_part(&self) {
        let change = self.change_of_every_part();
        let explicitly_replaced = change.entities.iter().cloned().collect::<BTreeSet<_>>();
        let targets = EntityGateTargets::Entities(change.entities.clone());
        let local_node = RunningGraph::node();
        let RunningGraph {
            runtime, domain, ..
        } = &self.graph;
        let installed = runtime
            .inner
            .executions
            .get(domain)
            .assured("the chain keeps its execution installed")
            .revision
            .clone();
        let desired = self.desired_revision();
        let mut journal =
            EntitySwapJournal::new(Some(installed), runtime.keep_domain_readers(domain));
        let ReaderStops { holds, outcome } = timeout(
            CHAIN_BOUND,
            runtime.stop_swapped_readers(
                domain,
                &desired,
                UpstreamStops {
                    entities: &change.entities,
                    explicitly_replaced: &explicitly_replaced,
                    reassignments: &[],
                    stop_order: &change.stop_order,
                    state_purges: &change.state_purges,
                    targets: &targets,
                    local_node_id: Some(&local_node),
                },
                &mut journal,
            ),
        )
        .await
        .expect("no part waits for a relay the stops already hold");
        outcome.expect("every part stops");
        assert!(
            runtime.restore_entity_swap(domain, journal).await,
            "every part the stops ended comes back"
        );
        for hold in holds {
            hold.release();
        }
    }
}

/// An application that reads the chain's emitter and acknowledges whatever it is given.
struct Application {
    /// Ends with the emitter's instance, and says how many rows that instance delivered.
    reading: JoinHandle<usize>,
}

impl Application {
    /// Attaches to the instance of the emitter that `chain` runs now, once it serves applications.
    async fn attach(chain: &RunningChain) -> Self {
        let emitter = named::<EmitterName>("audit");
        let RunningGraph {
            runtime, domain, ..
        } = &chain.graph;
        let mut starts = runtime.subscribe_client_endpoint_starts();
        loop {
            consume_budget().await;
            starts.borrow_and_update();
            if runtime.executes_client_emitter(domain, &emitter) {
                break;
            }
            timeout(CHAIN_BOUND, starts.changed())
                .await
                .expect("the emitter starts serving applications")
                .assured("the runtime outlives the wait");
        }
        let fields = [nervix_models::SchemaField {
            name: named("k"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        }];
        let window_bytes =
            NonZeroU64::new(1024 * 1024).assured("the window holds the emitter's largest payload");
        let (_, consumer) = runtime
            .open_client_consumer(domain, &emitter, &fields, 1, window_bytes, false)
            .await
            .expect("the emitter serves the application");
        let (responder, mut attempts) = consumer.split();
        let reading = spawn(async move {
            let mut rows = 0;
            while let Some(delivery) = attempts.next().await {
                consume_budget().await;
                rows += delivery.payload.members;
                responder
                    .answer(delivery.reference, ClientEmitterAnswer::Ack)
                    .await
                    .expect("the emitter takes the answer to the delivery in hand");
            }
            rows
        });
        Self { reading }
    }

    /// Asserts that the instance the application read has ended, that it delivered exactly the one
    /// row `source` waits for, and that the source heard so.
    async fn assert_took_one_row(self, source: AckCompletion) {
        let answer = timeout(CHAIN_BOUND, source.wait())
            .await
            .expect("every part of the chain answers for the row");
        assert_eq!(
            answer,
            AckOutcome::Ack,
            "the source hears that its row left the chain"
        );
        let rows = timeout(CHAIN_BOUND, self.reading)
            .await
            .expect("the instance the application read ends with the stop")
            .assured("the application's task runs to its end");
        assert_eq!(rows, 1, "the row leaves the chain once");
    }
}

/// Each part of the chain delivers what it holds before it ends, so the row passes the whole chain
/// while the swap stops it. The parts the swap starts do the same at the next swap.
#[nervix_primitives::test]
async fn a_swap_of_a_whole_chain_sends_on_what_each_part_holds() {
    let chain = RunningChain::start().await;
    for _ in 0..2 {
        consume_budget().await;
        let application = Application::attach(&chain).await;
        let source = chain.enter().await;

        chain.swap_every_part().await;

        application.assert_took_one_row(source).await;
    }
}

/// The parts a swap stopped before its main hold had already sent on what they held. Once they are
/// put back they read on: they send the next row once and the former one not again.
#[nervix_primitives::test]
async fn the_parts_a_swap_stopped_first_read_on_once_they_are_put_back() {
    let chain = RunningChain::start().await;
    let application = Application::attach(&chain).await;
    let source = chain.enter().await;

    chain.stop_and_put_back_every_part().await;

    application.assert_took_one_row(source).await;

    let application = Application::attach(&chain).await;
    let source = chain.enter().await;

    chain.swap_every_part().await;

    application.assert_took_one_row(source).await;
}
