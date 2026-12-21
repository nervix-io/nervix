//! Key documents a scenario writes for its nodes, and what each node's key provider does with them.
//!
//! Layer: test harness.
//! - **Owns.** The scenario's key documents and secret files, their replacements, and comparing
//!   what each node's provider derives, wraps and unwraps.
//! - **Depends on.** The scenario world, the in-process cluster, each node's published key provider
//!   and the provider's public contract.
//! - **Must not know.** How a node reads, watches or adopts its document.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the storage key scenario fixture")
)]

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};

use base64::Engine as _;
use cucumber::{given, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_storage_keys::{
    KeyProvider as _, KeySelection, Name, Selector, SelectorComponent, SelectorValue, StorageKeys,
};
use tempfile::TempDir;

use super::{ScenarioWorld, expand_placeholders};
use crate::common::cluster::node_name;

/// The secrets one document names, by role, each in its own file.
const SECRETS: [(&str, u8); 3] = [("metadata", 1), ("billing-default", 3), ("customers", 5)];

/// One key document a scenario writes, with the directory holding it and its secrets.
pub(super) struct StorageKeyDocument {
    directory: TempDir,
    scope: String,
}

impl StorageKeyDocument {
    fn path(&self) -> PathBuf {
        self.directory.path().join("keys.json")
    }

    fn secret_path(&self, role: &str) -> PathBuf {
        self.directory.path().join(role)
    }

    fn secret_text(byte: u8) -> String {
        base64::engine::general_purpose::STANDARD.encode([byte; 32])
    }

    fn write_secret(&self, role: &str) {
        let byte = SECRETS
            .iter()
            .find(|(name, _)| *name == role)
            .map(|(_, byte)| *byte)
            .assured("the fixture names three secrets");
        replace_atomically(
            &self.secret_path(role),
            format!("{}\n", Self::secret_text(byte)).as_bytes(),
        );
    }

    fn text(&self, with_dictionary_entry: bool) -> String {
        let file = |role: &str| serde_json::json!({"secret": {"file": self.secret_path(role).display().to_string()}});
        let mut document = serde_json::json!({
            "scope": self.scope,
            "metadata": file("metadata"),
            "roots": {"customers": {"active": "r1", "generations": {"r1": file("customers")}}},
        });
        if with_dictionary_entry {
            document["dictionary"] = serde_json::json!({
                "billing-default": {"active": "v1", "generations": {"v1": file("billing-default")}}
            });
        }
        serde_json::to_string_pretty(&document).assured("a JSON value serializes")
    }

    fn write(&self, with_dictionary_entry: bool) {
        replace_atomically(&self.path(), self.text(with_dictionary_entry).as_bytes());
    }
}

/// Replace a file as a mounted secret is replaced: write a sibling, then rename it over the file.
fn replace_atomically(path: &Path, contents: &[u8]) {
    let staged = path.with_extension("staged");
    std::fs::write(&staged, contents).assured("the scenario's directory is writable");
    std::fs::rename(&staged, path).assured("the scenario's directory is writable");
}

/// The path of the key document `name` that a scenario wrote.
pub(super) fn document_path(world: &ScenarioWorld, name: &str) -> PathBuf {
    document(world, name).path()
}

/// The whole text of the key document `name`, with its dictionary entry, as a scenario writes it.
pub(super) fn whole_document_text(world: &ScenarioWorld, name: &str) -> String {
    document(world, name).text(true)
}

/// The directories that hold the scenario's key documents and their secrets.
pub(super) fn document_directories(world: &ScenarioWorld) -> Vec<PathBuf> {
    world
        .storage_key_documents
        .values()
        .map(|document| document.directory.path().to_path_buf())
        .collect()
}

fn document<'world>(world: &'world ScenarioWorld, name: &str) -> &'world StorageKeyDocument {
    world
        .storage_key_documents
        .get(name)
        .verified("the scenario wrote this key document first")
}

fn new_document(world: &mut ScenarioWorld, name: String, scope: String) -> &StorageKeyDocument {
    let directory = tempfile::Builder::new()
        .prefix("nervix-storage-keys-")
        .tempdir()
        .assured("a temporary directory");
    let document = StorageKeyDocument { directory, scope };
    for (role, _) in SECRETS {
        document.write_secret(role);
    }
    world.storage_key_documents.insert(name.clone(), document);
    self::document(world, &name)
}

#[given(expr = "a storage key document {string} with scope {string}")]
fn given_storage_key_document(world: &mut ScenarioWorld, name: String, scope: String) {
    new_document(world, name, scope).write(true);
}

#[given(expr = "storage key document {string} will be written later with scope {string}")]
fn given_storage_key_document_later(world: &mut ScenarioWorld, name: String, scope: String) {
    new_document(world, name, scope);
}

#[given(expr = "every node reads storage keys from document {string}")]
fn given_every_node_reads_storage_keys(world: &mut ScenarioWorld, name: String) {
    let path = document(world, &name).path();
    world.cluster_config.storage_keys_file = Some(path);
}

#[when(expr = "storage key document {string} is half written")]
fn when_document_is_half_written(world: &mut ScenarioWorld, name: String) {
    let document = document(world, &name);
    let text = document.text(true);
    let half = &text.as_bytes()[..text.len() / 2];
    replace_atomically(&document.path(), half);
}

#[when(expr = "storage key document {string} is written whole again")]
fn when_document_is_written_whole(world: &mut ScenarioWorld, name: String) {
    document(world, &name).write(true);
}

#[when(expr = "storage key document {string} is written without dictionary entry {string}")]
fn when_document_is_written_without_entry(world: &mut ScenarioWorld, name: String, entry: String) {
    assert_eq!(
        entry, "billing-default",
        "the fixture's one dictionary entry"
    );
    document(world, &name).write(false);
}

#[when(expr = "storage key document {string} is removed")]
fn when_document_is_removed(world: &mut ScenarioWorld, name: String) {
    std::fs::remove_file(document(world, &name).path()).assured("the document exists");
}

#[when(
    expr = "the secret of dictionary entry {string} in storage key document {string} is removed"
)]
fn when_secret_is_removed(world: &mut ScenarioWorld, entry: String, name: String) {
    std::fs::remove_file(document(world, &name).secret_path(&entry)).assured("the secret exists");
}

#[when(
    expr = "the secret of dictionary entry {string} in storage key document {string} is restored"
)]
fn when_secret_is_restored(world: &mut ScenarioWorld, entry: String, name: String) {
    document(world, &name).write_secret(&entry);
}

fn provider(world: &ScenarioWorld, node_id: &str) -> StorageKeys {
    let node_id = expand_placeholders(world, node_id);
    world
        .fault_injection
        .storage_keys(&node_name(&node_id))
        .verified("every started node publishes its key provider")
}

fn customer(id: i64) -> Selector {
    Selector::new(vec![SelectorComponent {
        field: Name::new("customer").assured("a valid field name"),
        value: SelectorValue::Signed(id),
    }])
    .assured("a one-component selector is valid")
}

fn name(text: &str) -> Name {
    Name::new(text).assured("the fixture's names follow the name rule")
}

#[then(
    expr = "every node derives the same wrapping key and lookup token for root {string} and \
            customer {int}"
)]
async fn then_every_node_derives_the_same(world: &mut ScenarioWorld, root: String, id: i64) {
    let root = name(&root);
    let selector = customer(id);
    let selection = KeySelection::Derived {
        root: &root,
        selector: &selector,
    };
    let node_ids = world.cluster().node_ids();
    let first = provider(world, &node_ids[0]);
    let generated = first
        .generate_data_key(selection)
        .await
        .assured("the root and the metadata authority are adopted");
    let mut tokens = Vec::new();
    for node_id in &node_ids {
        let keys = provider(world, node_id);
        let unwrapped = keys
            .unwrap_data_key(selection, &generated.wrapped)
            .await
            .assured("every node derives the same wrapping key for the same selector");
        assert!(unwrapped.constant_time_eq(&generated.data_key));
        let lease = keys.lease();
        let metadata = lease
            .keys()
            .assured("the document is adopted")
            .metadata()
            .assured("the metadata authority is adopted");
        tokens.push(metadata.lookup_token(&selector));
    }
    assert!(
        tokens.windows(2).all(|pair| pair[0] == pair[1]),
        "every node computes the same lookup token"
    );
    world.storage_key_tokens.insert(id, tokens[0]);
    world
        .storage_key_wrapped
        .insert(id, (root.to_string(), generated.wrapped));
}

#[then(expr = "no node derives customer {int}'s wrapping key or lookup token for customer {int}")]
async fn then_no_node_derives_for_another(world: &mut ScenarioWorld, derived: i64, other: i64) {
    let (root, wrapped) = world
        .storage_key_wrapped
        .get(&derived)
        .cloned()
        .verified("a previous step derived this customer's key");
    let token = *world
        .storage_key_tokens
        .get(&derived)
        .verified("a previous step derived this customer's token");
    let root = name(&root);
    let selector = customer(other);
    let selection = KeySelection::Derived {
        root: &root,
        selector: &selector,
    };
    for node_id in world.cluster().node_ids() {
        let keys = provider(world, &node_id);
        assert!(
            keys.unwrap_data_key(selection, &wrapped).await.is_err(),
            "another customer derives another wrapping key"
        );
        let lease = keys.lease();
        let metadata = lease
            .keys()
            .assured("the document is adopted")
            .metadata()
            .assured("the metadata authority is adopted");
        assert_ne!(metadata.lookup_token(&selector), token);
    }
}

#[then(
    expr = "a data key node {string} wraps under dictionary entry {string} unwraps on every node"
)]
async fn then_dictionary_key_unwraps_everywhere(
    world: &mut ScenarioWorld,
    node_id: String,
    entry: String,
) {
    let entry = name(&entry);
    let generated = provider(world, &node_id)
        .generate_data_key(KeySelection::Lookup(&entry))
        .await
        .assured("the dictionary entry is adopted");
    for node_id in world.cluster().node_ids() {
        let unwrapped = provider(world, &node_id)
            .unwrap_data_key(KeySelection::Lookup(&entry), &generated.wrapped)
            .await
            .assured("every node holds the same generation");
        assert!(unwrapped.constant_time_eq(&generated.data_key));
    }
}

#[then(expr = "no secret of storage key document {string} appears in any node's metrics")]
async fn then_no_secret_in_metrics(world: &mut ScenarioWorld, name: String) {
    let mut forbidden = Vec::new();
    for (_, byte) in SECRETS {
        forbidden.push(StorageKeyDocument::secret_text(byte));
        let hex: String = [byte; 32]
            .iter()
            .map(|value| format!("{value:02x}"))
            .collect();
        forbidden.push(hex);
    }
    assert!(
        document(world, &name).path().exists(),
        "the document is in place"
    );
    for node_id in world.cluster().node_ids() {
        let text = world
            .cluster()
            .observability_metrics_text(&node_id)
            .await
            .assured("the node's observability endpoint answers");
        assert!(text.contains("nervix_storage_keys_state"));
        for secret in &forbidden {
            assert!(
                !text.contains(secret.as_str()),
                "node {node_id} reports a secret"
            );
        }
    }
}

/// Whether `node_id` can wrap and unwrap a data key under `selection`, or the class it reports.
async fn usable(keys: &StorageKeys, selection: KeySelection<'_>) -> Result<(), String> {
    match keys.generate_data_key(selection).await {
        Ok(generated) => match keys.unwrap_data_key(selection, &generated.wrapped).await {
            Ok(_) => Ok(()),
            Err(report) => Err(format!("{report:#}")),
        },
        Err(report) => match report.current_context().unavailability() {
            Some(class) => Err(class.as_ref().to_owned()),
            None => Err(format!("{report:#}")),
        },
    }
}

async fn wait_until_usable(
    world: &ScenarioWorld,
    node_id: &str,
    selection: KeySelection<'_>,
    expected: Result<(), String>,
    wait: Duration,
) {
    let keys = provider(world, node_id);
    let deadline = nervix_primitives::time::Instant::now()
        .checked_add(wait)
        .assured("a scenario wait fits a monotonic instant");
    loop {
        nervix_primitives::task::consume_budget().await;
        let observed = usable(&keys, selection).await;
        if observed == expected {
            return;
        }
        assert!(
            nervix_primitives::time::Instant::now() < deadline,
            "node {node_id} reports {observed:?}, expected {expected:?}"
        );
        nervix_primitives::time::sleep(Duration::from_millis(100)).await;
    }
}

const DEFAULT_WAIT: Duration = Duration::from_secs(30);

fn selection_of<'name>(
    kind: &str,
    name: &'name Name,
    selector: &'name Selector,
) -> KeySelection<'name> {
    match kind {
        "dictionary entry" => KeySelection::Lookup(name),
        "root" => KeySelection::Derived {
            root: name,
            selector,
        },
        _ => panic!("unknown key kind {kind}"),
    }
}

#[then(regex = r#"^(?:within "(\S+)" )?node "(\S+)" can use (dictionary entry|root) "(\S+)"$"#)]
async fn then_node_can_use(
    world: &mut ScenarioWorld,
    within: String,
    node_id: String,
    kind: String,
    key: String,
) {
    let wait = wait_of(&within);
    let key = name(&key);
    let selector = customer(1);
    wait_until_usable(
        world,
        &node_id,
        selection_of(&kind, &key, &selector),
        Ok(()),
        wait,
    )
    .await;
}

#[then(
    regex = r#"^(?:within "(\S+)" )?node "(\S+)" cannot use (dictionary entry|root) "(\S+)" because it is "(\S+)"$"#
)]
async fn then_node_cannot_use(
    world: &mut ScenarioWorld,
    within: String,
    node_id: String,
    kind: String,
    key: String,
    class: String,
) {
    let wait = wait_of(&within);
    let key = name(&key);
    let selector = customer(1);
    wait_until_usable(
        world,
        &node_id,
        selection_of(&kind, &key, &selector),
        Err(class),
        wait,
    )
    .await;
}

fn wait_of(within: &str) -> Duration {
    if within.is_empty() {
        return DEFAULT_WAIT;
    }
    super::parse_duration_text(within).assured("the scenario names a valid duration")
}

/// Every token and wrapped key a scenario derived, by customer, for later comparisons.
pub(super) type DerivedTokens = BTreeMap<i64, nervix_storage_keys::LookupToken>;
pub(super) type DerivedWrapped = BTreeMap<i64, (String, nervix_storage_keys::WrappedDataKey)>;
