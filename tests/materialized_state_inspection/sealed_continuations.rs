//! Public observations of a sealed continuation: a client hands it back and learns nothing else.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Saving a continuation as a placeholder, handing a changed or shortened copy of it
//!   back, and checking what a client can read from it.
//! - **Depends on.** The materialized inspection steps' saved continuation, refusal check and
//!   resumed read, and the scenario's nodes and clients.
//! - **Must not know.** How a continuation is sealed, the cluster's secret or the keys derived
//!   from it.

use base64::Engine as _;
use cucumber::{then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::StateInspectionResult;

use super::{last_state, refused, resume_with};
use crate::{ScenarioWorld, expand_placeholders};

/// The characters of unpadded URL-safe base64, the alphabet a continuation is written in.
const TOKEN_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// The field names an unsealed continuation spelled in clear, each naming part of its position or
/// of the read it fenced.
const POSITION_FIELDS: [&str; 6] = [
    "position",
    "offset",
    "control_revision",
    "generations",
    "selection",
    "domain",
];

fn saved_token(world: &ScenarioWorld) -> String {
    world
        .inspection_observations
        .cursor
        .as_ref()
        .assured("a prior page saved its continuation")
        .token
        .clone()
}

/// `token` with the character at byte `index` replaced by the next character of its alphabet, so
/// the copy is still written in that alphabet and differs from `token` in exactly that character.
fn with_changed_character(token: &str, index: usize) -> String {
    let original = token.as_bytes()[index];
    let replacement = match TOKEN_ALPHABET.iter().position(|&byte| byte == original) {
        Some(position) => TOKEN_ALPHABET[(position + 1) % TOKEN_ALPHABET.len()],
        None => TOKEN_ALPHABET[0],
    };
    let mut changed = token.as_bytes().to_vec();
    changed[index] = replacement;
    String::from_utf8(changed).assured("the alphabet is ASCII, so the copy stays UTF-8")
}

#[then(expr = "the inspection continuation is saved as placeholder {string}")]
fn save_placeholder(world: &mut ScenarioWorld, placeholder: String) {
    let token = saved_token(world);
    world.placeholders.insert(placeholder, token);
}

#[then("the saved continuation reveals no position to a client")]
fn reveals_no_position(world: &mut ScenarioWorld) {
    let token = saved_token(world);
    // A client that decodes the text the way it is written finds no readable position in it.
    let Ok(decoded) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(&token) else {
        return;
    };
    assert!(
        serde_json::from_slice::<serde_json::Value>(&decoded).is_err(),
        "a continuation decodes to no readable document: {token}"
    );
    let decoded = String::from_utf8_lossy(&decoded);
    for field in POSITION_FIELDS {
        assert!(
            !decoded.contains(field),
            "a continuation spells no position field in clear, found {field:?} in {decoded:?}"
        );
    }
}

#[then(
    expr = "every one-character change of the saved continuation is refused as stale by client \
            {string} reading relay {string}"
)]
async fn every_changed_character_is_refused(
    world: &mut ScenarioWorld,
    client: String,
    relay: String,
) {
    let token = saved_token(world);
    for index in 0..token.len() {
        let changed = with_changed_character(&token, index);
        resume_with(world, &client, &relay, &changed).await;
        let outcome = world
            .last_client_outcome
            .as_ref()
            .assured("the resumed read completed");
        assert!(
            !outcome.succeeded(),
            "a continuation changed at character {index} of {} was accepted: {}",
            token.len(),
            outcome.message
        );
        refused(world, "stale_continuation".to_owned());
    }
}

#[when(
    expr = "inspection client {string} resumes relay {string} with the saved continuation missing \
            its last {int} characters"
)]
async fn resume_shortened(
    world: &mut ScenarioWorld,
    client: String,
    relay: String,
    missing: usize,
) {
    let token = saved_token(world);
    let kept = token
        .len()
        .checked_sub(missing)
        .assured("the scenario removes fewer characters than the continuation holds");
    resume_with(world, &client, &relay, &token[..kept]).await;
}

#[when(
    expr = "a node other than {string}, when the cluster has one, is saved as placeholder {string}"
)]
fn another_node(world: &mut ScenarioWorld, excluded: String, placeholder: String) {
    let excluded = expand_placeholders(world, &excluded);
    let nodes = world.cluster().node_ids();
    let node = match nodes.iter().find(|node| **node != excluded) {
        Some(node) => node.clone(),
        None => nodes
            .first()
            .assured("a started cluster has at least one node")
            .clone(),
    };
    world.placeholders.insert(placeholder, node);
}

#[then("the last typed inspection carries no continuation")]
fn carries_no_continuation(world: &mut ScenarioWorld) {
    match &last_state(world).result {
        StateInspectionResult::Table(table) => assert!(
            table.continuation.is_none(),
            "the last table page of a read carries no continuation"
        ),
        StateInspectionResult::Page(page) => assert!(
            page.continuation.is_none(),
            "the last page of a read carries no continuation"
        ),
        other => panic!("the last read returned neither a table nor a page: {other:?}"),
    }
}
