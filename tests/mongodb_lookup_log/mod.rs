//! Counts the lookups a MongoDB emitter sends for its collection, from MongoDB's slow-query log.
//!
//! Outside the layer order: a harness.
//! - **Owns.** Following the shared standalone server's in-memory log from a scenario's start
//!   marker on, and the count of `listCollections` lookups naming the scenario's collection.
//! - **Depends on.** The MongoDB driver, the server's `getLog` command and the primitives' tasks.
//! - **Must not know.** When or why Nervix looks its collection up.
//!
//! `getLog` returns only the last 1,024 lines, and every scenario sharing the server writes
//! connection lines there, so one read at the end of a scenario can miss its start. The collector
//! reads the log every [`POLL_INTERVAL`] from the scenario's start and keeps each line once, by
//! its position in `totalLinesWritten`. A read whose oldest line is newer than the last one kept
//! records a gap, and the count then fails instead of reporting fewer lookups than were sent.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the scenario's MongoDB lookup observation")
)]

use std::time::Duration;

use meticulous::ResultExt as _;
use mongodb::{
    Client,
    bson::{Bson, Document, doc},
};
use nervix_primitives::{
    sync::{StdArc, blocking::Mutex as BlockingMutex},
    task::{AbortOnDropHandle, spawn},
    time::sleep,
};

const POLL_INTERVAL: Duration = Duration::from_millis(25);

/// What the collector has read so far.
#[derive(Debug, Default)]
struct Observed {
    /// The number of log lines written before the first line not yet read.
    read_through: i64,
    /// Whether the scenario's start marker has been read.
    marked: bool,
    lookups: u64,
    /// The first lines the collector could not read, as `(first lost, first returned)`.
    gap: Option<(i64, i64)>,
}

impl Observed {
    fn read(&mut self, collection: &str, snapshot: &Document) {
        let Some(total) = total_lines(snapshot) else {
            return;
        };
        let lines = snapshot.get_array("log").map(Vec::as_slice).unwrap_or(&[]);
        let Ok(returned) = i64::try_from(lines.len()) else {
            return;
        };
        let first = total - returned;
        if first > self.read_through && self.gap.is_none() {
            self.gap = Some((self.read_through, first));
        }
        for (position, line) in (first..).zip(lines) {
            if position < self.read_through {
                continue;
            }
            if let Some(line) = line.as_str() {
                self.count(collection, line);
            }
        }
        self.read_through = self.read_through.max(total);
    }

    fn count(&mut self, collection: &str, line: &str) {
        let Ok(entry) = serde_json::from_str::<serde_json::Value>(line) else {
            return;
        };
        let command = &entry["attr"]["command"];
        if command["find"].as_str() == Some(collection)
            && command["comment"].as_str() == Some(collection)
        {
            self.marked = true;
        }
        if self.marked
            && command["listCollections"].as_u64() == Some(1)
            && command["filter"]["name"].as_str() == Some(collection)
        {
            self.lookups += 1;
        }
    }
}

fn total_lines(snapshot: &Document) -> Option<i64> {
    match snapshot.get("totalLinesWritten")? {
        Bson::Int32(value) => Some(i64::from(*value)),
        Bson::Int64(value) => Some(*value),
        _ => None,
    }
}

async fn snapshot(client: &Client) -> Document {
    client
        .database("admin")
        .run_command(doc! { "getLog": "global" })
        .await
        .assured("the fixture administrator can read the server log")
}

/// Follows the log for one collection for as long as the scenario keeps it.
#[derive(Debug)]
pub(crate) struct Collector {
    client: Client,
    collection: String,
    observed: StdArc<BlockingMutex<Observed>>,
    _poller: AbortOnDropHandle<()>,
}

impl Collector {
    /// Starts reading at the log's current end, then writes the scenario's start marker: a
    /// `find` on the collection whose comment names it.
    pub(crate) async fn start(client: Client, collection: String) -> Self {
        let first = Observed {
            read_through: total_lines(&snapshot(&client).await)
                .expect("getLog reports how many lines the server wrote"),
            ..Observed::default()
        };
        let observed = StdArc::new(BlockingMutex::new(first));
        let poller = {
            let client = client.clone();
            let collection = collection.clone();
            let observed = observed.clone();
            spawn(async move {
                loop {
                    let snapshot = snapshot(&client).await;
                    observed.lock().read(&collection, &snapshot);
                    sleep(POLL_INTERVAL).await;
                }
            })
        };
        client
            .database("nervix")
            .run_command(doc! {
                "find": &collection,
                "limit": 1,
                "comment": &collection,
            })
            .await
            .assured("the server logs a marker before the writer starts");
        Self {
            client,
            collection,
            observed,
            _poller: AbortOnDropHandle::new(poller),
        }
    }

    /// The lookups read since the marker, after one more read of the log.
    pub(crate) async fn lookups(&self) -> u64 {
        let snapshot = snapshot(&self.client).await;
        let mut observed = self.observed.lock();
        observed.read(&self.collection, &snapshot);
        assert!(
            observed.gap.is_none(),
            "the server log lost lines {:?} of {} between two reads",
            observed.gap,
            self.collection
        );
        assert!(
            observed.marked,
            "the server log never showed the start marker for {}",
            self.collection
        );
        observed.lookups
    }
}
