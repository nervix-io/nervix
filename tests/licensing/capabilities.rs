//! Public observations of a license's capabilities and of the grace a removed capability keeps.
//!
//! Layer: test harness.
//! - **Owns.** Plan changes that enable, disable and grace a capability, and per-node assertions
//!   over the typed `summary`, `capabilities` and `transitions` sections of `DESCRIBE LICENSE`.
//! - **Depends on.** The scenario fixture, the licensing test service and the public native client.
//! - **Must not know.** Policy evaluation, committed records or transition arithmetic.

use std::{collections::BTreeMap, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use cucumber::{gherkin::Step, given, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::Client;
use nervix_licensing_protocol::conditions::{
    CAPABILITY_GRACE, Capability, ConditionDuration, ConditionValue,
};
use nervix_primitives::time::{sleep, timeout};

use super::{
    STATUS_WAIT_BUDGET, ScenarioWorld, current_license, observe_license, public_license_timestamp,
};

/// One row of a `DESCRIBE LICENSE` section: each column's name and the value its typed cell
/// carries, a time in RFC 3339 and a null cell as `none`.
type SectionRow = BTreeMap<String, String>;

/// The typed sections of one `DESCRIBE LICENSE` answer.
struct DescribedLicense {
    summary: SectionRow,
    capabilities: Vec<SectionRow>,
    transitions: Vec<SectionRow>,
}

impl DescribedLicense {
    /// The row the `capabilities` section reports for `name`.
    fn capability(&self, name: &str) -> Option<&SectionRow> {
        self.capabilities
            .iter()
            .find(|row| row.get("condition").map(String::as_str) == Some(name))
    }

    /// The state the `capabilities` section reports for `name`.
    fn capability_state(&self, name: &str) -> Option<&str> {
        let row = self.capability(name)?;
        let state = row.get("state")?;
        Some(state.as_str())
    }

    /// The rows of the `transitions` section that name `condition`.
    fn transitions_of(&self, condition: &str) -> Vec<&SectionRow> {
        self.transitions
            .iter()
            .filter(|row| row.get("condition").map(String::as_str) == Some(condition))
            .collect()
    }

    /// The one transition that names `condition`, when exactly one does.
    fn only_transition_of(&self, condition: &str) -> Option<&SectionRow> {
        let transitions = self.transitions_of(condition);
        match transitions.as_slice() {
            [only] => Some(*only),
            _ => None,
        }
    }

    /// Whether the license permits `capability` under exactly one transition.
    fn permits_under_one_transition(&self, capability: &str) -> bool {
        self.capability_state(capability) == Some("permitted")
            && self.only_transition_of(capability).is_some()
    }

    /// Whether the license permits every one of `capabilities` under exactly one transition, the
    /// same one for all of them.
    fn permits_all_under_one_transition(&self, capabilities: &[String]) -> bool {
        let mut shared: Option<&String> = None;
        for capability in capabilities {
            if !self.permits_under_one_transition(capability) {
                return false;
            }
            let Some(transition) = self.only_transition_of(capability) else {
                return false;
            };
            let Some(id) = transition.get("transition_id") else {
                return false;
            };
            match shared {
                Some(first) if first != id => return false,
                Some(_) => {}
                None => shared = Some(id),
            }
        }
        true
    }
}

/// The text of one typed cell, as the licensing steps compare it.
fn cell_text(cell: Option<nervix_client_wire::CellView<'_>>) -> Option<String> {
    match cell {
        Some(nervix_client_wire::CellView::Datetime(value)) => {
            Some(value.into_datetime().to_rfc3339())
        }
        Some(nervix_client_wire::CellView::U64(value)) => Some(value.to_string()),
        Some(nervix_client_wire::CellView::String(value)) => Some(value.to_owned()),
        Some(nervix_client_wire::CellView::Bool(value)) => Some(value.to_string()),
        Some(nervix_client_wire::CellView::Null) => Some("none".to_owned()),
        _ => None,
    }
}

/// Reads the typed sections of one `DESCRIBE LICENSE` answer of `client`.
async fn describe(client: &Client) -> DescribedLicense {
    let outcome = client
        .execute("DESCRIBE LICENSE;")
        .await
        .assured("public license inspection completes");
    assert!(outcome.succeeded(), "{}", outcome.message);
    let state = outcome
        .state
        .as_ref()
        .verified("license inspection includes its typed rows");
    let nervix_client_wire::StateInspectionResult::Page(page) = &state.result else {
        panic!("license inspection returned a page: {}", outcome.message);
    };
    let mut described = DescribedLicense {
        summary: SectionRow::new(),
        capabilities: Vec::new(),
        transitions: Vec::new(),
    };
    for unit in &page.units {
        for section in &unit.sections {
            for frame in &section.frames {
                for row in frame.batch().rows() {
                    let mut values = SectionRow::new();
                    for (index, field) in section.schema.fields.iter().enumerate() {
                        if let Some(value) = cell_text(row.get(index)) {
                            values.insert(field.name.as_str().to_owned(), value);
                        }
                    }
                    match section.name.as_str() {
                        "summary" => described.summary = values,
                        "capabilities" => described.capabilities.push(values),
                        "transitions" => described.transitions.push(values),
                        other => panic!("license inspection has no section {other}"),
                    }
                }
            }
        }
    }
    described
}

/// A public native session on `node`, which selects no domain.
async fn node_client(world: &ScenarioWorld, node: &str) -> Client {
    let uri = world
        .cluster()
        .grpc_uri(node)
        .assured("the scenario started this node");
    Client::connect_with_options(
        &uri,
        None,
        super::super::client_connect_options(&uri).assured("the fixture provides native TLS"),
    )
    .await
    .assured("the public native client connects without selecting a domain")
}

/// Describes the license on `node` until `holds` accepts the answer, and returns that answer.
async fn describe_until(
    world: &ScenarioWorld,
    node: &str,
    what: &str,
    holds: impl Fn(&DescribedLicense) -> bool,
) -> DescribedLicense {
    let client = node_client(world, node).await;
    let mut last = None;
    let reached = timeout(STATUS_WAIT_BUDGET, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let described = describe(&client).await;
            let matched = holds(&described);
            last = Some(described);
            if matched {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    let described = last.verified("at least one bounded description completed");
    assert!(
        reached.is_ok(),
        "node '{node}' never described {what}: summary {:?}, capabilities {:?}, transitions {:?}",
        described.summary,
        described.capabilities,
        described.transitions
    );
    described
}

/// A time a typed row carries under `column`.
fn row_time(row: &SectionRow, column: &str) -> DateTime<Utc> {
    let Some(value) = row.get(column) else {
        panic!("the row has no {column}: {row:?}");
    };
    public_license_timestamp(value)
}

/// The capability removal grace the licensing service signs into its plan.
async fn signed_capability_grace(world: &ScenarioWorld) -> TimeDelta {
    let conditions = world
        .licensing_service
        .as_ref()
        .verified("the fixture started its HTTPS licensing service")
        .configure(|model| model.conditions())
        .await;
    let ConditionDuration::Bounded { seconds } = conditions
        .operating
        .duration(CAPABILITY_GRACE)
        .assured("the fixture plan is complete")
    else {
        panic!("the fixture plan bounds the capability removal grace");
    };
    TimeDelta::try_seconds(i64::try_from(seconds).assured("a fixture grace fits i64"))
        .verified("a fixture grace fits chrono")
}

/// A removal grace every node reported: the transition that keeps the capability and its deadline
/// in RFC 3339.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Debug)]
struct SavedGrace {
    transition_id: String,
    deadline: String,
}

impl SavedGrace {
    fn deadline(&self) -> DateTime<Utc> {
        public_license_timestamp(&self.deadline)
    }
}

fn saved_grace(world: &ScenarioWorld, name: &str) -> SavedGrace {
    serde_json::from_str(
        world
            .placeholders
            .get(name)
            .verified("the grace was saved by an earlier step"),
    )
    .assured("a saved grace parses")
}

#[given(expr = "the licensing service disables the capability {string}")]
#[when(expr = "the licensing service disables the capability {string}")]
async fn disable_capability(world: &mut ScenarioWorld, name: String) {
    world
        .licensing_service
        .as_ref()
        .verified("the fixture started its HTTPS licensing service")
        .configure(|model| {
            let mut plan = model.conditions();
            plan.usage
                .capabilities
                .insert(name, ConditionValue::Known(Capability::Disabled));
            model.plan(plan);
        })
        .await;
}

/// The capabilities a step's table names, one per row under its `capability` heading.
fn tabled_capabilities(step: &Step) -> Vec<String> {
    let table = step
        .table
        .as_ref()
        .verified("the step lists its capabilities in a table");
    let Some((heading, rows)) = table.rows.split_first() else {
        panic!("the capability table has a heading row");
    };
    assert_eq!(
        heading.as_slice(),
        ["capability"],
        "the table has one capability column"
    );
    let mut capabilities = Vec::with_capacity(rows.len());
    for row in rows {
        let [capability] = row.as_slice() else {
            panic!("each capability row has one cell: {row:?}");
        };
        capabilities.push(capability.clone());
    }
    assert!(
        !capabilities.is_empty(),
        "the table names at least one capability"
    );
    capabilities
}

/// Disables every capability the table names in one plan change, so one decision removes them all.
#[when("the licensing service disables these capabilities in one change")]
async fn disable_capabilities(world: &mut ScenarioWorld, #[step] step: &Step) {
    let names = tabled_capabilities(step);
    world
        .licensing_service
        .as_ref()
        .verified("the fixture started its HTTPS licensing service")
        .configure(|model| {
            let mut plan = model.conditions();
            for name in names {
                plan.usage
                    .capabilities
                    .insert(name, ConditionValue::Known(Capability::Disabled));
            }
            model.plan(plan);
        })
        .await;
}

#[given(expr = "the licensing service grants {int} seconds of grace when a capability is removed")]
#[when(expr = "the licensing service grants {int} seconds of grace when a capability is removed")]
async fn capability_removal_grace(world: &mut ScenarioWorld, seconds: u64) {
    world
        .licensing_service
        .as_ref()
        .verified("the fixture started its HTTPS licensing service")
        .configure(|model| {
            let mut plan = model.conditions();
            plan.operating.durations.insert(
                CAPABILITY_GRACE.to_owned(),
                ConditionValue::Known(ConditionDuration::Bounded { seconds }),
            );
            model.plan(plan);
        })
        .await;
}

#[then("every node eventually describes this license without a selected domain")]
async fn every_node_describes(world: &mut ScenarioWorld, #[step] step: &Step) {
    for node in world.cluster().node_ids() {
        observe_license(world, node, step).await;
    }
}

#[then(expr = "the cluster licensing time is saved as placeholder {string}")]
#[when(expr = "the cluster licensing time is saved as placeholder {string}")]
async fn save_licensing_time(world: &mut ScenarioWorld, name: String) {
    let license = current_license(world).await;
    let time = license
        .get("licensing time")
        .verified("every initialized license reports its licensing time")
        .clone();
    world.placeholders.insert(name, time);
}

#[then(expr = "the {string} deadline of the committed decision is saved as placeholder {string}")]
async fn save_decision_deadline(world: &mut ScenarioWorld, deadline: String, name: String) {
    let field = match deadline.as_str() {
        "refresh_after" => "refresh after",
        "overdue" => "overdue at",
        _ => panic!("undeclared licensing deadline {deadline}"),
    };
    let license = current_license(world).await;
    let time = license
        .get(field)
        .verified("a verified decision reports its signed deadlines")
        .clone();
    world.placeholders.insert(name, time);
}

/// Every node keeps `capability` permitted under one transition whose grace, exactly the signed
/// capability removal grace, began no earlier than the instant saved as `after`: the removal took
/// effect when the cluster received it, not before.
#[then(
    expr = "every node permits the capability {string} for a full grace that began after \
            placeholder {string}, saved as placeholder {string}"
)]
async fn permits_for_full_grace(
    world: &mut ScenarioWorld,
    capability: String,
    after: String,
    saved: String,
) {
    permit_for_full_grace(world, &[capability], &after, saved).await;
}

/// Every node keeps every capability the table names permitted under one transition, the same one
/// for all of them, whose grace is exactly the signed capability removal grace and began no
/// earlier than the instant saved as `after`: one decision removed them together.
#[then(
    expr = "every node permits these capabilities under one transition for a full grace that \
            began after placeholder {string}, saved as placeholder {string}"
)]
async fn permits_all_for_full_grace(
    world: &mut ScenarioWorld,
    after: String,
    saved: String,
    #[step] step: &Step,
) {
    let capabilities = tabled_capabilities(step);
    permit_for_full_grace(world, &capabilities, &after, saved).await;
}

/// Asserts on every node that one transition keeps all of `capabilities` permitted for exactly the
/// signed grace, which began no earlier than the instant saved as `after`, and saves that
/// transition and its deadline as `saved`.
async fn permit_for_full_grace(
    world: &mut ScenarioWorld,
    capabilities: &[String],
    after: &str,
    saved: String,
) {
    let after = public_license_timestamp(
        world
            .placeholders
            .get(after)
            .verified("an earlier step saved the instant the grace follows"),
    );
    let grace = signed_capability_grace(world).await;
    let mut agreed: Option<SavedGrace> = None;
    for node in world.cluster().node_ids() {
        let described = describe_until(world, &node, "permitted capabilities", |described| {
            described.permits_all_under_one_transition(capabilities)
        })
        .await;
        for capability in capabilities {
            let permitted = described
                .capability(capability)
                .verified("the description above lists the capability");
            let transition = described
                .only_transition_of(capability)
                .verified("the description above holds one transition of the capability");
            let started_at = row_time(transition, "started_at");
            let deadline = row_time(transition, "deadline");
            assert!(
                started_at >= after,
                "node '{node}' started the grace of {capability} at {started_at}, before {after}"
            );
            assert_eq!(
                deadline.signed_duration_since(started_at),
                grace,
                "node '{node}' committed a grace other than the signed one: {transition:?}"
            );
            assert_eq!(
                row_time(permitted, "permitted_until"),
                row_time(transition, "effective_until"),
                "node '{node}' permits {capability} until another instant than its transition"
            );
            let observed = SavedGrace {
                transition_id: transition
                    .get("transition_id")
                    .verified("every transition row names its transition")
                    .clone(),
                deadline: deadline.to_rfc3339(),
            };
            match &agreed {
                Some(first) => assert_eq!(
                    &observed, first,
                    "node '{node}' disagrees on the grace of {capability}"
                ),
                None => agreed = Some(observed),
            }
        }
    }
    let agreed = agreed.verified("the cluster has at least one node");
    world.placeholders.insert(
        saved,
        serde_json::to_string(&agreed).assured("a grace serializes"),
    );
}

/// Moves the cluster's licensing clock just past the deadline of the grace saved as `saved`.
#[when(expr = "the cluster licensing clock passes the deadline of placeholder {string}")]
fn pass_saved_grace(world: &mut ScenarioWorld, saved: String) {
    let deadline = saved_grace(world, &saved).deadline();
    super::set_licensing_clock_after(world, deadline);
}

/// Every node keeps `capability` permitted until the deadline saved earlier, under the same
/// transition: `acknowledged` also requires the service's signed acknowledgement of it.
#[then(
    expr = "every node permits the capability {string} until the {word} deadline of placeholder \
            {string}"
)]
async fn permits_until_saved_deadline(
    world: &mut ScenarioWorld,
    capability: String,
    stage: String,
    saved: String,
) {
    let acknowledged = match stage.as_str() {
        "committed" => false,
        "acknowledged" => true,
        _ => panic!("undeclared transition stage {stage}"),
    };
    let saved = saved_grace(world, &saved);
    for node in world.cluster().node_ids() {
        let described = describe_until(world, &node, "the saved grace", |described| {
            if described.capability_state(&capability) != Some("permitted") {
                return false;
            }
            let Some(transition) = described.only_transition_of(&capability) else {
                return false;
            };
            let same = transition.get("transition_id") == Some(&saved.transition_id);
            let stage_reached =
                !acknowledged || transition.get("acknowledged").map(String::as_str) == Some("true");
            same && stage_reached
        })
        .await;
        let transition = described
            .only_transition_of(&capability)
            .verified("the description above holds one transition of the capability");
        let permitted = described
            .capability(&capability)
            .verified("the description above lists the capability");
        assert_eq!(
            row_time(transition, "deadline"),
            saved.deadline(),
            "node '{node}' moved the deadline of transition {}",
            saved.transition_id
        );
        assert_eq!(
            row_time(permitted, "permitted_until"),
            saved.deadline(),
            "node '{node}' permits the capability until another instant"
        );
    }
}

/// Every node records `capability`'s removal as a transition that ends where it starts, and does
/// not permit the capability.
#[then(expr = "every node records the removal of the capability {string} without grace")]
async fn removal_without_grace(world: &mut ScenarioWorld, capability: String) {
    for node in world.cluster().node_ids() {
        let described = describe_until(world, &node, "a removal without grace", |described| {
            described.only_transition_of(&capability).is_some()
        })
        .await;
        let transition = described
            .only_transition_of(&capability)
            .verified("the description above holds one transition of the capability");
        assert_eq!(
            row_time(transition, "deadline"),
            row_time(transition, "started_at"),
            "node '{node}' granted a removal without grace a period: {transition:?}"
        );
        assert_eq!(
            described.capability_state(&capability),
            Some("disabled"),
            "node '{node}' still permits a capability removed without grace"
        );
    }
}

#[then(expr = "every node holds no transition of the capability {string}")]
async fn no_transition_of(world: &mut ScenarioWorld, capability: String) {
    for node in world.cluster().node_ids() {
        describe_until(
            world,
            &node,
            "no transition of the capability",
            |described| described.transitions_of(&capability).is_empty(),
        )
        .await;
    }
}

/// Every node keeps `capability` permitted while the cluster's release grants last: one
/// transition, started at the release, whose grace is exactly the signed capability removal grace
/// and whose deadline is when the grants end.
#[then(expr = "every node permits the capability {string} until the grace of the release ends")]
async fn permits_until_release_grace(world: &mut ScenarioWorld, capability: String) {
    let grace = signed_capability_grace(world).await;
    for node in world.cluster().node_ids() {
        let described = describe_until(
            world,
            &node,
            "a released, permitted capability",
            |described| {
                described.summary.get("mode").map(String::as_str) == Some("released")
                    && described.permits_under_one_transition(&capability)
            },
        )
        .await;
        let transition = described
            .only_transition_of(&capability)
            .verified("the description above holds one transition of the capability");
        let permitted = described
            .capability(&capability)
            .verified("the description above lists the capability");
        let started_at = row_time(transition, "started_at");
        assert_eq!(
            started_at,
            row_time(&described.summary, "released_at"),
            "node '{node}' started the release grace elsewhere than at the release"
        );
        assert_eq!(
            row_time(transition, "deadline").signed_duration_since(started_at),
            grace,
            "node '{node}' committed a release grace other than the signed one"
        );
        assert_eq!(
            row_time(permitted, "permitted_until"),
            row_time(&described.summary, "grants_until"),
            "node '{node}' permits the capability until another instant than the release grants"
        );
    }
}
