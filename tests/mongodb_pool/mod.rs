//! The public check of MongoDB emitter waits against a real server with one leased connection.
//!
//! Outside the layer order: a harness.
//! - **Owns.** A scenario's private MongoDB instance, its write lock, and observation of the
//!   insert that is holding the shared pool's only connection.
//! - **Depends on.** The test environment, the MongoDB driver and the shared scenario world.
//! - **Must not know.** How Nervix acquires or monitors a connection.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the scenario's MongoDB fixture")
)]

use std::{io, time::Duration};

use cucumber::{given, then, when};
use futures_util::TryStreamExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use mongodb::{
    Client, Collection,
    bson::{Document, doc},
};
use nervix_primitives::time::{sleep, timeout};
use nervix_test_environment::{
    ContainerMode, DependencyEnvironment, MONGODB_ADDR, TeardownFailures,
};

use crate::{ScenarioWorld, expand_placeholders};

const OBSERVATION_BOUND: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub(crate) struct Fixture {
    server: DependencyEnvironment,
    client: Client,
    collection: String,
    locked: bool,
}

impl Fixture {
    fn documents(&self) -> Collection<Document> {
        self.client.database("nervix").collection(&self.collection)
    }

    pub(crate) async fn unlock(&mut self) -> io::Result<()> {
        if self.locked {
            timeout(
                OBSERVATION_BOUND,
                self.client
                    .database("admin")
                    .run_command(doc! { "fsyncUnlock": 1 })
                    .into_future(),
            )
            .await
            .map_err(io::Error::other)?
            .map_err(io::Error::other)?;
            self.locked = false;
        }
        Ok(())
    }

    pub(crate) async fn shutdown(mut self) -> Result<(), TeardownFailures> {
        self.server.shutdown().await
    }
}

#[given(expr = "a dedicated MongoDB server with collection {string} is running")]
async fn start(world: &mut ScenarioWorld, collection: String) {
    let collection = expand_placeholders(world, &collection);
    let mut server = DependencyEnvironment::new(&world.test_id, ContainerMode::Ephemeral);
    server
        .start_mongodb()
        .await
        .assured("the scenario's private MongoDB server starts");
    let address = server
        .endpoints()
        .get(MONGODB_ADDR)
        .assured("MongoDB publishes its endpoint");
    let client = Client::with_uri_str(address)
        .await
        .assured("the scenario connects to MongoDB");
    world
        .placeholders
        .insert("mongodb_pool_addr".to_owned(), address.to_owned());
    let fixture = Fixture {
        server,
        client,
        collection,
        locked: false,
    };
    fixture
        .client
        .database("nervix")
        .create_collection(&fixture.collection)
        .await
        .assured("the fixture creates the collection before it locks writes");
    world.mongodb_pool = Some(fixture);
}

#[given("the dedicated MongoDB server has locked writes")]
async fn lock(world: &mut ScenarioWorld) {
    let fixture = world
        .mongodb_pool
        .as_mut()
        .assured("the scenario started its MongoDB server");
    assert!(!fixture.locked);
    fixture
        .client
        .database("admin")
        .run_command(doc! { "fsync": 1, "lock": true })
        .await
        .assured("MongoDB locks only this scenario's writes");
    fixture.locked = true;
}

#[then("the dedicated MongoDB server sees the first insert waiting to write")]
async fn sees_blocked_insert(world: &mut ScenarioWorld) {
    let fixture = world
        .mongodb_pool
        .as_ref()
        .assured("the scenario started its MongoDB server");
    let admin = fixture.client.database("admin");
    let pipeline = [
        doc! { "$currentOp": { "allUsers": true, "localOps": true } },
        doc! { "$match": {
            "op": "insert",
            "command.insert": &fixture.collection,
            "waitingForLock": true,
        } },
    ];
    timeout(OBSERVATION_BOUND, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut operations = admin.aggregate(pipeline.clone()).await?;
            if operations.try_next().await?.is_some() {
                return Ok::<(), mongodb::error::Error>(());
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .assured(
        "the first emitter reached MongoDB and holds the connection while its insert is blocked",
    )
    .assured("the fixture can observe an insert without releasing the MongoDB write lock");
}

#[when("the dedicated MongoDB server unlocks writes")]
async fn unlock(world: &mut ScenarioWorld) {
    world
        .mongodb_pool
        .as_mut()
        .assured("the scenario started its MongoDB server")
        .unlock()
        .await
        .assured("MongoDB unlocks writes");
}

#[then(expr = "both MongoDB emitters eventually write one document for user {int}")]
async fn sees_both_writes(world: &mut ScenarioWorld, user_id: i64) {
    let fixture = world
        .mongodb_pool
        .as_ref()
        .assured("the scenario started its MongoDB server");
    let expected = [doc! { "writer": "first" }, doc! { "writer": "second" }];
    let collection = fixture.documents();
    timeout(OBSERVATION_BOUND, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let observed = collection
                .find(doc! { "user_id": user_id })
                .sort(doc! { "writer": 1 })
                .projection(doc! { "_id": 0, "writer": 1 })
                .await?
                .try_collect::<Vec<_>>()
                .await?;
            if observed.len() >= expected.len() {
                assert_eq!(observed, expected);
                return Ok::<(), mongodb::error::Error>(());
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .assured("both emitters finish writing after the connection becomes available")
    .assured("the fixture can read both emitters' documents");
}
