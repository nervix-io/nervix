//! Which row of a key a materialized relay's unit goes on from when several units have one, and when
//! the other units forget theirs.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a key whose external partition changed with each of two changes: the row its
//!   unit claims, the one it falls back to when that row is gone, what becomes of an older row of
//!   its own, in which order the units with the other rows are asked to forget them, and what a
//!   statement that looks for the key finds meanwhile.
//! - **Depends on.** The relay of the claim tests, whose units run and save as on their node.
//! - **Must not know.** How a lookup tells the age of a row, or how a unit forgets one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_primitives::sync::oneshot;

use super::*;
use crate::runtime::{
    materialized_state::PublishedMaterializedRow,
    state_change::{
        lookup::{PageLookup, StatePlace},
        moves::{RangeVisits, VisitedKeys},
        records::RecordsChange,
    },
};

/// The epochs of the parametrizer. Its topic had two partitions in the first one, three in the
/// second, and has five in the third.
const FIRST: PartitionEpochNumber = PartitionEpochNumber::FIRST;

fn second() -> PartitionEpochNumber {
    FIRST.next()
}

fn third() -> PartitionEpochNumber {
    second().next()
}

/// The tenant `zeta`, whose record came from the topic's partition `partition` in `epoch`. That
/// places it in the unit of the same number.
fn zeta(partition: u32, epoch: PartitionEpochNumber) -> BranchKey {
    inherited_tenant_key("zeta", partition, epoch)
}

/// The value of `zeta`'s row in the unit behind `read`.
fn value_in(read: &MaterializedRelayStateRead) -> Option<RuntimeValue> {
    value_of(read, &zeta(1, third()))
}

/// The relay of a topic that grew again before every unit had forgotten the rows it gave away after
/// the topic had grown the first time.
async fn grown_twice() -> ChangingRelay {
    let [two, three, five] = [2_u16, 3, 5].map(|partitions| {
        ResolvedParametrizerPartitions::Inherited(
            std::num::NonZeroU16::new(partitions)
                .assured("the fixture uses positive partition counts"),
        )
    });
    let grown = ParametrizerPartitionEpoch::changed(None, two, three);
    let relay = ChangingRelay::in_epoch(ParametrizerPartitionEpoch::changed(
        Some(&grown),
        three,
        five,
    ))
    .await;
    for unit in relay.transition(Unit::partition(0)).units() {
        relay.runtime.install_test_owned_branch_partition_of_epoch(
            &relay.domain,
            &named("by_tenant"),
            unit,
            relay.epoch.number,
            named(LOCAL),
        );
    }
    relay
}

impl ChangingUnit {
    /// Sends the unit `row` as a record of `zeta` that its topic's partition 1 has in the present
    /// epoch.
    async fn write(&self, schema: &Arc<CompiledSchema>, row: RuntimeRow) {
        let batch =
            RelayRecordBatch::single(schema.clone(), Some(zeta(1, third())), row, AckSet::empty())
                .assured("the record builds");
        self.input
            .broadcast(batch)
            .await
            .assured("the unit takes the record");
    }

    /// Waits until `zeta`'s row in the unit has `value`. A row that takes the place of another
    /// announces nothing, so the test reads it.
    async fn until_it_has(&self, value: i64) {
        timeout(Duration::from_secs(30), async {
            while value_in(&self.read) != Some(RuntimeValue::I64(value)) {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .assured("the unit goes on from the expected row");
    }

    /// Has a statement look for `zeta`'s record in the unit. The answer comes once no older row of
    /// the key can be read in its place any more.
    async fn seek(&self) -> oneshot::Receiver<Vec<StatePlace<PublishedMaterializedRow>>> {
        let (response, found) = oneshot::channel();
        let nobody_visited = VisitedKeys::Placed(Arc::new(RangeVisits::default()));
        let lookup = PageLookup::new(nobody_visited, [Some(zeta(1, third()))], response);
        let sent = self
            .commands
            .send(RelayStateCommand::ChangeRecords(RecordsChange::Find(
                lookup,
            )))
            .await;
        assert!(sent.is_ok(), "the unit takes the statement's question");
        found
    }
}

/// Each of a key's rows can be the newest one that survives the loss of a server, so all of them
/// stay until the claimant's replica has the newest. Then the oldest goes first: a reader that finds
/// no row in the key's own unit never falls back to a row older than one it could read before.
#[nervix_primitives::test]
async fn every_row_of_a_claimed_key_stays_until_the_replica_has_it_and_the_oldest_goes_first() {
    let relay = grown_twice().await;
    let oldest = relay
        .start_over(BYSTANDER, vec![(zeta(0, FIRST), relay_row(10, 1))], &[])
        .await;
    let newest = relay
        .start_over(HOLDER, vec![(zeta(2, second()), relay_row(20, 3))], &[])
        .await;
    let _newcomer = relay.start(NEWCOMER, &[]).await;
    let both = relay.start_over(BOTH, Vec::new(), &[REPLICA]).await;
    // A record from between the two rows tells which of them the unit claimed.
    both.write(&relay.schema, relay_row(30, 2)).await;
    both.until_held("zeta").await;
    MovingRows::settle().await;
    assert_eq!(value_in(&both.read), Some(RuntimeValue::I64(20)));

    let claimed = both.read.current_lsm();
    both.writer.write_last();
    for unit in [&oldest, &newest] {
        unit.still_holds("zeta", "the replica has yet to take the claimed row")
            .await;
    }

    relay.replica_has(BOTH, claimed);
    newest.until_forgotten("zeta").await;
    assert!(!oldest.holds("zeta"), "the oldest row goes first");
}

/// The unit with the oldest row deletes it, and its node never gets to store that. A crash of the
/// node could bring the row back, so the newer one stays too.
#[nervix_primitives::test]
async fn a_row_whose_end_is_not_stored_keeps_the_newer_one_beside_it() {
    let relay = grown_twice().await;
    let oldest = relay
        .start_over(BYSTANDER, vec![(zeta(0, FIRST), relay_row(10, 1))], &[])
        .await;
    let newest = relay
        .start_over(HOLDER, vec![(zeta(2, second()), relay_row(20, 3))], &[])
        .await;
    let _newcomer = relay.start(NEWCOMER, &[]).await;
    let both = relay.start(BOTH, &[]).await;
    let asked = oldest.read.clone();
    oldest.writer.abort().await;

    both.write(&relay.schema, relay_row(30, 2)).await;
    both.until_held("zeta").await;
    both.writer.write_last();
    until_rows(&asked, || value_in(&asked).is_none()).await;
    newest
        .still_holds("zeta", "a crash can still bring the oldest row back")
        .await;
}

/// The unit a key belongs in can have its newest row already. The key's records go on there at once,
/// and the older row elsewhere stays until the replica has the rows here. A statement that changes
/// the key's record waits that long too. Were it to drop the record sooner, a reader would find the
/// older row in its place.
#[nervix_primitives::test]
async fn the_older_row_of_a_key_that_goes_on_here_stays_until_the_replica_has_the_newest() {
    let relay = grown_twice().await;
    let older = relay
        .start_over(BYSTANDER, vec![(zeta(0, FIRST), relay_row(10, 1))], &[])
        .await;
    let _former = relay.start(HOLDER, &[]).await;
    let _newcomer = relay.start(NEWCOMER, &[]).await;
    let both = relay
        .start_over(
            BOTH,
            vec![(zeta(1, second()), relay_row(20, 2))],
            &[REPLICA],
        )
        .await;
    // The key's record waits for no replica.
    both.write(&relay.schema, relay_row(30, 3)).await;
    both.until_it_has(30).await;

    let mut found = both.seek().await;
    let newest = both.read.current_lsm();
    both.writer.write_last();
    older
        .still_holds("zeta", "the replica has yet to take the newest row")
        .await;
    assert!(
        found.try_recv().is_err(),
        "an older row can still be read in the record's place"
    );

    relay.replica_has(BOTH, newest);
    older.until_forgotten("zeta").await;
    let found = timeout(Duration::from_secs(30), found)
        .await
        .assured("the statement goes on once the older row is gone")
        .assured("the unit answers the statement");
    assert!(matches!(
        found.as_slice(),
        [StatePlace::Here { own: true, .. }]
    ));
}

/// A key can come back to a unit that still has the row from before the key left it. The unit goes
/// on from the newest row all the same, which it keeps as its own, and only the unit it took that
/// one from is to forget anything.
#[nervix_primitives::test]
async fn a_key_that_comes_back_to_a_unit_goes_on_from_its_newest_row() {
    let relay = grown_twice().await;
    let _bystander = relay.start(BYSTANDER, &[]).await;
    let newest = relay
        .start_over(HOLDER, vec![(zeta(2, second()), relay_row(20, 3))], &[])
        .await;
    let _newcomer = relay.start(NEWCOMER, &[]).await;
    let both = relay
        .start_over(BOTH, vec![(zeta(1, FIRST), relay_row(10, 1))], &[])
        .await;
    both.write(&relay.schema, relay_row(30, 2)).await;
    both.until_it_has(20).await;

    both.writer.write_last();
    newest.until_forgotten("zeta").await;
    MovingRows::settle().await;
    let kept = both
        .read
        .published_record(&Some(zeta(1, third())))
        .assured("the unit keeps the row it took over");
    assert!(
        BranchKey::same_origin(kept.branch(), &Some(zeta(1, third()))),
        "the row is the key's newest from here on, wherever another one appears"
    );
}

/// The newest row can go between the moment a unit finds it and the one it claims it, as it does
/// when its server is lost before that server's replicas had it. The key goes on from the next
/// newest row then.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_key_whose_newest_row_is_gone_goes_on_from_the_next_newest() {
    let relay = grown_twice().await;
    let older = relay
        .start_over(BYSTANDER, vec![(zeta(0, FIRST), relay_row(10, 3))], &[])
        .await;
    let newest = relay
        .start_over(HOLDER, vec![(zeta(2, second()), relay_row(20, 4))], &[])
        .await;
    let _newcomer = relay.start(NEWCOMER, &[]).await;
    let both = relay.start(BOTH, &[]).await;
    let entity = NodeRef::new(ModelKind::Relay, &relay.relay).in_domain(&relay.domain);
    let faults = relay.runtime.fault_injection();
    faults.hold_partition_takeovers(entity.clone());
    both.write(&relay.schema, relay_row(30, 2)).await;
    timeout(
        Duration::from_secs(30),
        faults.wait_for_held_partition_takeover(&entity),
    )
    .await
    .assured("the unit found the newest row and is about to claim it");
    relay.forget(HOLDER, BOTH, "zeta").await;
    assert!(!newest.holds("zeta"));

    faults.release_partition_takeovers(&entity);
    both.until_it_has(10).await;
    both.writer.write_last();
    older.until_forgotten("zeta").await;
}
