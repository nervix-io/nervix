//! Placement publication and proposal progress through the Raft storage traits.

use super::*;

#[nervix_primitives::test]
async fn placement_publication_skips_unrelated_changes_and_duplicate_cordons() -> TestResult {
    let mut harness = Harness::new().await?;
    let mut placement = harness.store.inner.placement_tx.subscribe();
    let cordon = |cordoned| ConsensusCommand::SetNodeCordoned {
        node_id: Harness::node(),
        cordoned,
    };
    for index in 1..=16 {
        harness.apply(index, Harness::admission(index, 1)?).await?;
        assert!(!placement.has_changed()?);
    }
    harness.apply(17, cordon(true)).await?;
    assert!(placement.has_changed()?);
    assert_eq!(*placement.borrow_and_update(), 17);
    assert!(
        harness
            .store
            .inner
            .state()
            .cordoned_node_ids
            .contains_key(&Harness::node())
    );

    for index in 18..=33 {
        harness.apply(index, cordon(true)).await?;
        assert!(!placement.has_changed()?);
    }
    for index in 34..=49 {
        harness.apply(index, cordon(index % 2 != 0)).await?;
    }
    assert!(placement.has_changed()?);
    assert_eq!(*placement.borrow_and_update(), 49);
    assert!(!placement.has_changed()?);

    let mut harness = harness.reopen().await?;
    assert_eq!(*harness.store.inner.placement_tx.borrow(), 49);
    assert!(
        harness
            .store
            .inner
            .state()
            .cordoned_node_ids
            .contains_key(&Harness::node())
    );
    let snapshot = harness.store.build_snapshot().await?;
    let mut restored = Harness::new().await?;
    let mut placement = restored.store.inner.placement_tx.subscribe();
    let staged = restored.receive(&snapshot.snapshot).await?;
    restored
        .store
        .install_snapshot(&snapshot.meta, staged)
        .await?;
    assert!(placement.has_changed()?);
    assert_eq!(*placement.borrow_and_update(), 49);
    Ok(())
}

#[nervix_primitives::test]
async fn placement_publication_reports_the_index_of_each_committed_record() -> TestResult {
    use nervix_arbitrary::{Arbitrary, Domain};

    let mut harness = Harness::new().await?;
    let mut placement = harness.store.inner.placement_tx.subscribe();
    let node = Harness::node();
    let membership = openraft::Membership::new(
        vec![BTreeSet::from([node.clone()])],
        BTreeMap::from([(node.clone(), crate::Node::new("https://node-1.invalid"))]),
    )?;
    let entry = EntryOf::<TypeConfig> {
        log_id: Harness::log_id(1),
        payload: EntryPayload::Membership(membership),
    };
    harness
        .store
        .apply(futures_util::stream::iter([Ok((entry, None))]))
        .await?;
    assert!(!placement.has_changed()?);

    let mut record = Arbitrary::new(&[], Domain::Vocabulary).node_record();
    for index in 2..=17 {
        record.claim.identity =
            ClusterNodeIdentity::new(node.clone(), ClusterNodeIncarnation::new(index));
        let announce = || ConsensusCommand::AnnounceNodeRecord {
            record: Box::new(record.clone()),
        };
        harness.apply(index, announce()).await?;
        assert!(placement.has_changed()?);
        assert_eq!(*placement.borrow_and_update(), index);
    }
    harness
        .apply(
            18,
            ConsensusCommand::AnnounceNodeRecord {
                record: Box::new(record),
            },
        )
        .await?;
    assert!(!placement.has_changed()?);
    Ok(())
}

#[nervix_primitives::test]
async fn a_placement_write_waits_until_a_durable_purge_makes_room() -> TestResult {
    use futures_util::FutureExt as _;
    use openraft::{metrics::RaftMetrics, type_config::async_runtime::watch::WatchSender as _};

    use crate::{PlacementProposalBlock, PlacementProposalProgress};

    let mut harness = Harness::new().await?;
    harness.append(6).await?;
    let cap = harness.store.retained_log_bytes() / 2;
    let (published, metrics) = TypeConfig::watch_channel(RaftMetrics::new_initial(Harness::node()));
    let mut progress = PlacementProposalProgress::new(metrics, harness.store.clone(), cap);
    progress.before_attempt();
    let wait = progress.changed(PlacementProposalBlock::LogRoom);
    tokio::pin!(wait);
    assert!(wait.as_mut().now_or_never().is_none());

    let first_purge = Harness::log_id(2);
    harness.store.purge(first_purge.clone()).await?;
    assert!(harness.store.retained_log_bytes() > cap);
    published.send_if_modified(|metrics| {
        metrics.purged = Some(first_purge);
        true
    });
    assert!(wait.as_mut().now_or_never().is_none());

    let final_purge = Harness::log_id(6);
    harness.store.purge(final_purge.clone()).await?;
    assert!(harness.store.retained_log_bytes() <= cap);
    assert!(wait.as_mut().now_or_never().is_none());
    published.send_if_modified(|metrics| {
        metrics.purged = Some(final_purge);
        true
    });
    assert_eq!(wait.now_or_never(), Some(true));
    Ok(())
}
