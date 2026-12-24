//! Placement publication and proposal progress through the Raft storage traits.

use nervix_primitives::sync::StdArc;
use openraft::{
    ServerState,
    metrics::{RaftMetrics, SerdeInstant},
    type_config::async_runtime::watch::WatchSender as _,
};

use super::*;
use crate::{Node, PlacementProposalBlock, PlacementProposalProgress, StoredMembershipOf};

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

/// The voters of a cluster, as Raft reports them.
fn reported_voters(
    voters: &[&str],
) -> Result<StdArc<StoredMembershipOf>, Box<dyn std::error::Error>> {
    let mut ids = BTreeSet::new();
    let mut nodes = BTreeMap::new();
    for voter in voters {
        let id = ClusterNodeName::parse(voter)?;
        nodes.insert(id.clone(), Node::new(format!("https://{voter}.invalid")));
        ids.insert(id);
    }
    let membership = openraft::Membership::new(vec![ids], nodes)?;
    Ok(StdArc::new(StoredMembership::new(None, membership)))
}

/// What Raft reports of this node while it leads `voters` and no majority has acknowledged it yet.
fn leading(voters: &[&str]) -> Result<RaftMetrics<TypeConfig>, Box<dyn std::error::Error>> {
    let mut metrics = RaftMetrics::<TypeConfig>::new_initial(Harness::node());
    metrics.current_term = 1;
    metrics.current_leader = Some(Harness::node());
    metrics.state = ServerState::Leader;
    metrics.membership_config = reported_voters(voters)?;
    Ok(metrics)
}

/// A sole voter is a majority by itself. Nobody acknowledges its lease, so a wait for an
/// acknowledgement would never end.
#[nervix_primitives::test]
async fn a_sole_voters_refused_write_may_be_proposed_again_at_once() -> TestResult {
    let harness = Harness::new().await?;
    let (_published, metrics) = TypeConfig::watch_channel(leading(&["node-1"])?);
    let mut progress = PlacementProposalProgress::new(metrics, harness.store.clone(), u64::MAX);

    let wait = progress.changed(PlacementProposalBlock::Quorum);
    assert_eq!(wait.now_or_never(), Some(true));
    Ok(())
}

#[nervix_primitives::test]
async fn a_write_refused_among_several_voters_waits_for_a_later_acknowledgement() -> TestResult {
    let harness = Harness::new().await?;
    let refused_under = TypeConfig::now();
    let mut metrics = leading(&["node-1", "node-2", "node-3"])?;
    metrics.last_quorum_acked = Some(SerdeInstant::new(refused_under));
    let (published, metrics) = TypeConfig::watch_channel(metrics);
    let mut progress = PlacementProposalProgress::new(metrics, harness.store.clone(), u64::MAX);

    let wait = progress.changed(PlacementProposalBlock::Quorum);
    tokio::pin!(wait);
    assert!(wait.as_mut().now_or_never().is_none());
    published.send_if_modified(|metrics| {
        metrics.last_log_index = Some(7);
        true
    });
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "the acknowledgement the refusal was made under does not clear it"
    );

    published.send_if_modified(|metrics| {
        let later = refused_under + Duration::from_millis(1);
        metrics.last_quorum_acked = Some(SerdeInstant::new(later));
        true
    });
    assert_eq!(wait.now_or_never(), Some(true));
    Ok(())
}

/// The voters that no longer acknowledged a leader can leave the cluster. The leader is then the
/// only voter, and no later acknowledgement follows.
#[nervix_primitives::test]
async fn a_leader_left_as_the_only_voter_may_propose_its_refused_write_again() -> TestResult {
    let harness = Harness::new().await?;
    let mut metrics = leading(&["node-1", "node-2"])?;
    metrics.last_quorum_acked = Some(SerdeInstant::new(TypeConfig::now()));
    let (published, metrics) = TypeConfig::watch_channel(metrics);
    let mut progress = PlacementProposalProgress::new(metrics, harness.store.clone(), u64::MAX);

    let wait = progress.changed(PlacementProposalBlock::Quorum);
    tokio::pin!(wait);
    assert!(wait.as_mut().now_or_never().is_none());

    let only_this_node = reported_voters(&["node-1"])?;
    published.send_if_modified(|metrics| {
        metrics.membership_config = only_this_node.clone();
        true
    });
    assert_eq!(wait.now_or_never(), Some(true));
    Ok(())
}
