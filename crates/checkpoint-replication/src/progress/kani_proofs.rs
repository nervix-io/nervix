//! Prove the production bookkeeping under the map and set contracts for three identities.

use super::RevisionLedger;

const REPLICAS: [usize; 3] = [0, 1, 2];
const MAX_REPORTS: u8 = 4;
type Revisions = [Option<u64>; REPLICAS.len()];

// A distinct index represents each replica name. The slots model an independent map entry per
// identity. A missing entry and a stored revision of zero are different states.
impl RevisionLedger for Revisions {
    type Replica = usize;

    fn held(&self, replica: &usize) -> Option<u64> {
        self[*replica]
    }

    fn held_mut(&mut self, replica: &usize) -> Option<&mut u64> {
        self[*replica].as_mut()
    }

    fn insert_report(&mut self, replica: &usize, revision: u64) {
        self[*replica] = Some(revision);
    }
}

fn arbitrary_replica() -> usize {
    let index: u8 = kani::any_where(|index| usize::from(*index) < REPLICAS.len());
    usize::from(index)
}

struct Query {
    maxima: Revisions,
    selected: [bool; REPLICAS.len()],
    requested: u64,
}

impl Query {
    fn arbitrary() -> Self {
        // Any optional maxima are reachable from an empty ledger in at most three reports.
        Self {
            maxima: kani::any(),
            selected: kani::any(),
            requested: kani::any(),
        }
    }

    fn holds(&self, index: usize) -> bool {
        matches!(self.maxima[index], Some(revision) if revision >= self.requested)
    }

    fn selected_count(&self, holds_requested: bool) -> usize {
        self.selected
            .iter()
            .enumerate()
            .filter(|(index, selected)| **selected && self.holds(*index) == holds_requested)
            .count()
    }

    fn members(&self) -> impl Iterator<Item = &'static usize> + '_ {
        // Model the set's iterator by yielding each chosen identity once.
        REPLICAS.iter().filter(|&&index| self.selected[index])
    }
}

#[kani::proof]
#[kani::unwind(5)]
fn a_report_preserves_the_per_replica_maxima() {
    let report_count: u8 = kani::any_where(|count| *count <= MAX_REPORTS);
    let mut progress: Revisions = [None; REPLICAS.len()];
    let mut expected: Revisions = [None; REPLICAS.len()];
    let mut first_zero = false;
    let mut repeated = false;
    let mut older = false;
    let mut advanced_to_max = false;
    let mut fourth_after_three_distinct = false;

    for report in 0..report_count {
        let source = arbitrary_replica();
        let revision: u64 = kani::any();
        let previous = expected[source];
        first_zero |= previous.is_none() && revision == 0;
        repeated |= previous == Some(revision);
        older |= matches!(previous, Some(previous) if revision < previous);
        advanced_to_max |=
            matches!(previous, Some(previous) if previous < revision) && revision == u64::MAX;
        fourth_after_three_distinct |=
            report == 3 && matches!(expected, [Some(_), Some(_), Some(_)]);

        let maximum = previous.map_or(revision, |previous| previous.max(revision));
        let changed = progress.record(&source, revision);
        kani::assert(
            changed == (previous != Some(maximum)),
            "whether the report raises progress",
        );
        expected[source] = Some(maximum);
        for replica in REPLICAS {
            kani::assert(
                progress.held(&replica) == expected[replica],
                "each replica holds exactly its highest reported revision",
            );
        }
    }

    kani::cover!(first_zero, "first report at revision zero");
    kani::cover!(repeated, "repeated report");
    kani::cover!(older, "older report");
    kani::cover!(
        advanced_to_max,
        "an existing replica advances to the largest revision"
    );
    kani::cover!(
        fourth_after_three_distinct,
        "fourth report after three distinct reports"
    );
}

#[kani::proof]
#[kani::unwind(5)]
fn holding_counts_each_selected_replica_with_the_requested_revision() {
    let query = Query::arbitrary();
    let expected = query.selected_count(true);

    kani::cover!(
        query.selected == [false; REPLICAS.len()],
        "empty membership"
    );
    kani::cover!(
        expected == REPLICAS.len(),
        "all three replicas hold the revision"
    );
    kani::cover!(!query.selected[0] && query.holds(0), "up-to-date outsider");
    kani::cover!(
        query.selected[0]
            && query.selected[1]
            && query.maxima[0] == Some(0)
            && query.maxima[1].is_none()
            && query.requested == 0,
        "revision zero distinguishes a report from its absence"
    );
    kani::cover!(
        query.selected[0] && query.maxima[0] == Some(u64::MAX) && query.requested == u64::MAX,
        "selected replica holds the largest requested revision"
    );

    kani::assert(
        query.maxima.holding(query.members(), query.requested) == expected,
        "holding counts each selected replica whose report meets the request",
    );
}

#[kani::proof]
#[kani::unwind(5)]
fn awaiting_is_exactly_the_selected_replicas_without_the_revision() {
    let query = Query::arbitrary();
    let observed = arbitrary_replica();
    let holds = query.holds(observed);
    let selected = query.selected[observed];

    kani::cover!(
        selected && query.maxima[observed].is_none(),
        "selected replica has never reported"
    );
    kani::cover!(
        selected && matches!(query.maxima[observed], Some(revision) if revision < query.requested),
        "selected replica reported an earlier revision"
    );
    kani::cover!(
        selected && holds,
        "selected replica already holds the revision"
    );
    kani::cover!(
        !selected && holds,
        "up-to-date replica outside the selected set"
    );

    let mut awaiting = [false; REPLICAS.len()];
    query
        .maxima
        .visit_awaiting(query.members(), query.requested, |replica| {
            awaiting[*replica] = true;
        });
    kani::assert(
        query.maxima.holds(&observed, query.requested) == holds,
        "holds tests the observed replica's reported maximum",
    );
    kani::assert(
        awaiting[observed] == (selected && !holds),
        "only selected replicas that lack the revision are awaiting it",
    );
    kani::assert(
        awaiting.into_iter().filter(|waiting| *waiting).count() == query.selected_count(false),
        "awaiting has the exact size of the reference complement",
    );
}
