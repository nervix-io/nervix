//! Steps that wait until the owner of a graph node has heard its replica refuse the node's copies.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Which runtime state a scenario's words for a graph node name, and the wait for its
//!   owner to hear the refusal.
//! - **Depends on.** The scenario's injector, which sees what owners hear, and vocabulary
//!   identities.
//! - **Must not know.** Why the replica refuses a copy, or what its owner makes of the answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the public scenario boundary declared above")
)]

use cucumber::then;
use nervix_interconnect::RuntimeStateKind;
use nervix_models::{DomainName, DomainNodeRef, ModelKind, ModelName};

use super::{ScenarioWorld, expand_placeholders, parse_duration_text};

/// The state of a graph node that a replica copies, in the words a scenario uses.
struct CopiedState {
    node: ModelKind,
    state: RuntimeStateKind,
}

impl CopiedState {
    fn of(node: &str) -> Self {
        match node {
            // A replica answers for every branch of a window at once, by the list that names them.
            "window processor" => Self {
                node: ModelKind::WindowProcessor,
                state: RuntimeStateKind::BranchLru,
            },
            "ingestor" => Self {
                node: ModelKind::Ingestor,
                state: RuntimeStateKind::KafkaOffset,
            },
            _ => unreachable!("the step's expression names the graph nodes above"),
        }
    }
}

/// Waits until the owner of a graph node has heard that `replica` can't take the node's copies. From
/// then on the owner tells that node about no newer one.
#[then(
    regex = r#"^within "([^"]+)" the owner of (window processor|ingestor) "([^"]+)" has heard that node "([^"]+)" can't take its copies yet$"#
)]
async fn then_owner_has_heard_a_refusal(
    world: &mut ScenarioWorld,
    duration: String,
    kind: String,
    name: String,
    replica: String,
) {
    let duration = parse_duration_text(&duration).expect("the step names a valid duration");
    let copied = CopiedState::of(&kind);
    let domain = DomainName::try_from(world.domain.as_str())
        .expect("the scenario's domain has a valid name");
    let name = ModelName::try_from(expand_placeholders(world, &name).as_str())
        .expect("the step names a valid graph node");
    let node = DomainNodeRef::node_in(domain, copied.node, name);
    let replica = crate::common::cluster::node_name(&expand_placeholders(world, &replica));
    nervix_primitives::time::timeout(
        duration,
        world
            .fault_injection
            .wait_for_heard_replica_refusal(&replica, &node, copied.state),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the owner of {kind} '{}' heard no refusal from node '{}' within {duration:?}",
            node.identifier().as_str(),
            replica.as_str()
        )
    });
}
