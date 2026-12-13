//! A leader's wait for a renewed lease, against scripted reports.
//!
//! Outside the layer order: a harness.
//! - **Owns.** The rule's cases and every ending of the wait: a later acknowledgement or a majority
//!   alone renews the lease, the refused acknowledgement never does, and the wait ends with the
//!   tenure and with the node's consensus.
//! - **Depends on.** The production wait.
//! - **Must not know.** OpenRaft or what a leader proposes once its lease is renewed.

use meticulous::ResultExt as _;

use super::*;

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the literal follows the node-name grammar")
}

fn tenure(leader: &str, term: u64) -> LeaderTenure {
    LeaderTenure {
        leader_id: node(leader),
        term,
    }
}

/// The tenure `node-2` leads in every script.
fn own_tenure() -> LeaderTenure {
    tenure("node-2", 4)
}

/// A report of `node-2` leading its tenure with acknowledgement `acknowledged`, among other voters.
fn leading(acknowledged: Option<u64>) -> LeaseReport<u64> {
    LeaseReport {
        leadership: Some(own_tenure()),
        acknowledgement: acknowledged,
        alone_a_majority: false,
    }
}

/// A node that moves from one report to the next whenever the wait asks for a change, and whose
/// consensus stops after the last one.
struct Script {
    now: LeaseReport<u64>,
    rest: std::vec::IntoIter<LeaseReport<u64>>,
}

impl Script {
    fn new(reports: Vec<LeaseReport<u64>>) -> Self {
        let mut rest = reports.into_iter();
        let Some(now) = rest.next() else {
            panic!("a script has a first report");
        };
        Self { now, rest }
    }
}

impl LeaseObservations for Script {
    type Acknowledgement = u64;

    fn report(&self) -> LeaseReport<u64> {
        self.now.clone()
    }

    async fn changed(&mut self) -> bool {
        match self.rest.next() {
            Some(next) => {
                self.now = next;
                true
            }
            None => false,
        }
    }
}

/// How the wait of `node-2` for a lease renewed after `refused` ends over `reports`, and how many
/// of the reports it never reached.
async fn waited(reports: Vec<LeaseReport<u64>>, refused: Option<u64>) -> (LeaseRenewal, usize) {
    let mut script = Script::new(reports);
    let ended = renewal(
        &mut script,
        &node("node-2"),
        &own_tenure(),
        refused.as_ref(),
    )
    .await;
    (ended, script.rest.len())
}

#[nervix_primitives::test]
async fn a_later_acknowledgement_renews_the_lease_at_once() {
    assert_eq!(
        waited(vec![leading(Some(8)), leading(Some(9))], Some(7)).await,
        (LeaseRenewal::Renewed, 1)
    );
}

#[nervix_primitives::test]
async fn a_lease_refused_under_an_acknowledgement_waits_for_a_later_one() {
    let reports = vec![
        leading(Some(7)),
        leading(Some(7)),
        leading(Some(8)),
        leading(Some(9)),
    ];
    assert_eq!(
        waited(reports, Some(7)).await,
        (LeaseRenewal::Renewed, 1),
        "reports under the refused acknowledgement renew nothing"
    );
}

#[nervix_primitives::test]
async fn a_lease_refused_before_any_acknowledgement_is_renewed_by_the_first() {
    let reports = vec![leading(None), leading(Some(1))];
    assert_eq!(waited(reports, None).await, (LeaseRenewal::Renewed, 0));
}

#[nervix_primitives::test]
async fn a_leader_that_is_a_majority_alone_needs_no_acknowledgement() {
    let alone = LeaseReport {
        alone_a_majority: true,
        ..leading(Some(7))
    };
    assert_eq!(
        waited(vec![alone], Some(7)).await,
        (LeaseRenewal::Renewed, 0)
    );
}

#[nervix_primitives::test]
async fn a_wait_ends_with_its_tenure_and_names_the_successor() {
    let replaced = LeaseReport {
        leadership: Some(tenure("node-3", 5)),
        acknowledgement: None,
        alone_a_majority: false,
    };
    assert_eq!(
        waited(vec![leading(Some(7)), replaced], Some(7)).await,
        (
            LeaseRenewal::NotLeading(LeadershipObservation::Leader(node("node-3"))),
            0
        )
    );
}

#[nervix_primitives::test]
async fn a_node_that_does_not_lead_the_tenure_never_waits() {
    let follower = LeaseReport {
        leadership: Some(tenure("node-1", 4)),
        acknowledgement: None,
        alone_a_majority: false,
    };
    assert_eq!(
        waited(vec![follower, leading(Some(8))], Some(7)).await,
        (
            LeaseRenewal::NotLeading(LeadershipObservation::Leader(node("node-1"))),
            1
        )
    );
}

#[nervix_primitives::test]
async fn a_wait_ends_once_the_nodes_consensus_stopped() {
    assert_eq!(
        waited(vec![leading(Some(7)), leading(Some(7))], Some(7)).await,
        (LeaseRenewal::NotLeading(LeadershipObservation::NoLeader), 0)
    );
}
