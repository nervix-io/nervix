//! Reads whose reply ended before anything could be looked at and how they go on later, and lists of
//! branches that stay as they are.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Asking every node for a state read while nothing can answer it, going on with each of
//!   those reads afterwards, and when the nodes take no news of the lists of branches they go by.
//! - **Depends on.** The scenario world, native clients and typed state tables.
//! - **Must not know.** What keeps a page from being read, what a continuation holds or how a node
//!   counts the time of a read.

use cucumber::when;

use super::*;

/// A read whose reply ended where the read began.
#[derive(Debug)]
pub(super) struct HeldUpRead {
    node: String,
    statement: String,
    continuation: String,
}

/// Every node goes on with the lists of branches it has, as a node does that was out of reach while
/// a branch began and has not heard of it yet.
#[when("no node hears of a change in a list of branches")]
fn no_node_hears_of_branches(world: &mut ScenarioWorld) {
    world.fault_injection.refuse_branch_news();
}

#[when("the nodes hear of the lists of branches again")]
fn nodes_hear_of_branches_again(world: &mut ScenarioWorld) {
    world.fault_injection.take_branch_news_again();
}

/// Asks every remote reader in turn for the read of the docstring. The request cannot reach its page, so
/// each reply ends at the time limit of its node, without a row and with the place to go on from.
#[then(
    expr = "within {string} the reply to this state read ends without a row on every reader away \
            from {string} and can go on"
)]
async fn replies_end_without_a_row(
    world: &mut ScenarioWorld,
    within: String,
    owner: String,
    #[step] step: &Step,
) {
    let deadline = deadline_in(&within);
    let statement = expand_placeholders(world, docstring(step))
        .trim()
        .to_owned();
    for node in world.cluster().node_ids() {
        if node.as_str() == owner {
            continue;
        }
        let client = client_of(world, &node).await;
        let state = state_read(&client, format!("{statement} FORMAT JSON;")).await;
        assert!(
            Instant::now() < deadline,
            "the reply through {node} came later than {within} after the first was asked for"
        );
        assert_eq!(
            complete_rows(&state),
            Vec::<String>::new(),
            "nothing could be looked at for the reply through {node}"
        );
        let Some(continuation) = state_table(&state).continuation.clone() else {
            panic!("the reply through {node} ends the read, and nothing was looked at");
        };
        world.state_read_observations.held_up.push(HeldUpRead {
            node,
            statement: statement.clone(),
            continuation,
        });
    }
}

/// Goes on with each of the reads that were held up, through the node that ended its reply, until
/// the read ends.
#[then(
    expr = "within {string} each of those reads goes on and returns the rows of these branches in \
            this order"
)]
async fn held_up_reads_go_on(world: &mut ScenarioWorld, within: String, #[step] step: &Step) {
    let deadline = deadline_in(&within);
    let expected = listed_branches(world, step);
    let held_up = std::mem::take(&mut world.state_read_observations.held_up);
    assert!(
        !held_up.is_empty(),
        "a step before this one began the reads"
    );
    for read in held_up {
        let HeldUpRead {
            node,
            statement,
            continuation,
        } = read;
        let client = client_of(world, &node).await;
        let mut returned = Vec::new();
        let mut after = Some(continuation);
        while let Some(token) = after {
            nervix_primitives::task::consume_budget().await;
            assert!(
                Instant::now() < deadline,
                "the read through {node} ends within {within}, it returned {returned:?}"
            );
            let clause = after_clause(Some(&token));
            let state = state_read(&client, format!("{statement}{clause} FORMAT JSON;")).await;
            returned.extend(branches_of_rows(&state));
            after = state_table(&state).continuation.clone();
        }
        assert_eq!(returned, expected, "the read through {node}");
    }
}
