//! The provider's owner tests: adoption and replacement rules, derivation across independent
//! nodes, the metadata authority and every failure class.

use std::path::Path;

use base64::Engine as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::secret::SecretBytes;
use nervix_primitives::sync::Arc;

use crate::{
    CheckOutcome, DocumentLimits, KeyError, KeyProvider as _, KeySelection, KeySource, Loader,
    Name, ProviderState, ReloadApplied, ReloadRefusal, Selector, SelectorComponent, SelectorValue,
    StorageKeys, Subject, Unavailability,
    derivation::KeyKind,
    document::DocumentError,
    keyset::{KeySet, Refusal, Resolved},
};

const LIMITS: DocumentLimits = DocumentLimits {
    max_document_bytes: 1 << 20,
    max_entries: 1000,
};

fn secret_text(byte: u8) -> String {
    base64::engine::general_purpose::STANDARD.encode([byte; 32])
}

fn name(text: &str) -> Name {
    Name::new(text).assured("test names follow the name rule")
}

fn customer(id: i64) -> Selector {
    Selector::new(vec![SelectorComponent {
        field: name("customer"),
        value: SelectorValue::Signed(id),
    }])
    .assured("a one-component selector is valid")
}

/// A document with inline secrets: a single key, a dictionary entry with two generations, a root
/// and the metadata authority.
fn document(scope: &str, active: &str) -> String {
    format!(
        r#"{{
  "scope": "{scope}",
  "metadata": {{"secret": {{"base64": "{metadata}"}}}},
  "single": {{"archive": {{"active": "g1", "generations": {{"g1": {{"secret": {{"base64": "{single}"}}}}}}}}}},
  "dictionary": {{"billing-default": {{"active": "{active}", "generations": {{
    "v1": {{"secret": {{"base64": "{v1}"}}}},
    "v2": {{"secret": {{"base64": "{v2}"}}}}
  }}}}}},
  "roots": {{"customers": {{"active": "r1", "generations": {{"r1": {{"secret": {{"base64": "{root}"}}}}}}}}}}
}}"#,
        metadata = secret_text(1),
        single = secret_text(2),
        v1 = secret_text(3),
        v2 = secret_text(4),
        root = secret_text(5),
    )
}

async fn node(text: &str) -> StorageKeys {
    let keys = StorageKeys::new(ProviderState::NoSource);
    let loader = Loader::new(
        KeySource::Inline(zeroize::Zeroizing::new(text.to_owned())),
        LIMITS,
    );
    let outcome = loader.start(&keys).await;
    assert!(
        matches!(outcome, CheckOutcome::Adopted { .. }),
        "{outcome:?}"
    );
    keys
}

fn class(error: &error_stack::Report<KeyError>) -> Option<Unavailability> {
    error.current_context().unavailability()
}

#[nervix_primitives::test]
async fn three_nodes_derive_the_same_keys_tokens_and_identities_from_one_document() {
    let text = document("acme-prod", "v2");
    let nodes = [node(&text).await, node(&text).await, node(&text).await];
    let root = name("customers");
    let selector = customer(42);
    let selection = KeySelection::Derived {
        root: &root,
        selector: &selector,
    };
    let generated = nodes[0]
        .generate_data_key(selection)
        .await
        .assured("the root and metadata are available");
    let mut tokens = Vec::new();
    for keys in &nodes {
        let unwrapped = keys
            .unwrap_data_key(selection, &generated.wrapped)
            .await
            .assured("every node derives the same wrapping key");
        assert!(unwrapped.constant_time_eq(&generated.data_key));
        let lease = keys.lease();
        let metadata = lease
            .keys()
            .assured("adopted")
            .metadata()
            .assured("configured");
        tokens.push(metadata.lookup_token(&selector));
    }
    assert!(tokens.windows(2).all(|pair| pair[0] == pair[1]));

    let other_customer = customer(43);
    let other = KeySelection::Derived {
        root: &root,
        selector: &other_customer,
    };
    assert!(
        nodes[1]
            .unwrap_data_key(other, &generated.wrapped)
            .await
            .is_err(),
        "another selector derives another wrapping key"
    );
    let lease = nodes[2].lease();
    let metadata = lease
        .keys()
        .assured("adopted")
        .metadata()
        .assured("configured");
    assert_ne!(metadata.lookup_token(&other_customer), tokens[0]);

    let other_scope = node(&document("acme-staging", "v2")).await;
    assert!(
        other_scope
            .unwrap_data_key(selection, &generated.wrapped)
            .await
            .is_err(),
        "another scope names other identities and derives other keys"
    );
    let lease = other_scope.lease();
    let metadata = lease
        .keys()
        .assured("adopted")
        .metadata()
        .assured("configured");
    assert_ne!(metadata.lookup_token(&selector), tokens[0]);
}

#[nervix_primitives::test]
async fn header_keys_are_per_object_and_open_on_every_node() {
    let text = document("acme-prod", "v2");
    let writer = node(&text).await;
    let reader = node(&text).await;
    let object = crate::ObjectId::fresh();
    let writer_lease = writer.lease();
    let mut sealer = writer_lease
        .keys()
        .assured("adopted")
        .metadata()
        .assured("configured")
        .header_sealer(&object);
    let mut header = b"private header".to_vec();
    let nonce = sealer
        .seal_in_place_append_tag(b"object", &mut header)
        .assured("a short header seals");
    let reader_lease = reader.lease();
    let metadata = reader_lease
        .keys()
        .assured("adopted")
        .metadata()
        .assured("configured");
    let mut opened = header.clone();
    assert_eq!(
        metadata
            .header_key(&object)
            .open_in_place(nonce, b"object", &mut opened)
            .ok()
            .map(|plain| plain.to_vec()),
        Some(b"private header".to_vec())
    );
    let mut other = header.clone();
    assert!(
        metadata
            .header_key(&crate::ObjectId::fresh())
            .open_in_place(nonce, b"object", &mut other)
            .is_err(),
        "another object's header key does not open it"
    );
}

#[nervix_primitives::test]
async fn historical_generations_stay_readable_and_the_active_one_writes() {
    let keys = node(&document("acme-prod", "v1")).await;
    let entry = name("billing-default");
    let written_under_v1 = keys
        .generate_data_key(KeySelection::Lookup(&entry))
        .await
        .assured("v1 is active");

    // Rotate: the same document with v2 active, adopted as a replacement.
    let lease = keys.lease();
    let current = lease.keys().assured("adopted");
    let rotated = adopt_text(&document("acme-prod", "v2"), Some(current)).await;
    keys.publish(ProviderState::Adopted {
        keys: nervix_primitives::sync::Arc::new(rotated),
        refused: None,
    });
    let written_under_v2 = keys
        .generate_data_key(KeySelection::Lookup(&entry))
        .await
        .assured("v2 is active");
    assert_ne!(
        written_under_v1.wrapped.generation, written_under_v2.wrapped.generation,
        "new writes name the active generation"
    );
    for written in [&written_under_v1, &written_under_v2] {
        let unwrapped = keys
            .unwrap_data_key(KeySelection::Lookup(&entry), &written.wrapped)
            .await
            .assured("both generations are configured");
        assert!(unwrapped.constant_time_eq(&written.data_key));
    }

    // The single key cannot unwrap what the dictionary entry wrapped.
    let single = name("archive");
    let mismatch = keys
        .unwrap_data_key(KeySelection::Single(&single), &written_under_v1.wrapped)
        .await;
    assert!(matches!(
        mismatch
            .map(|_| ())
            .map_err(|report| report.current_context().clone()),
        Err(KeyError::IdentityMismatch { .. })
    ));
}

async fn adopt_text(text: &str, current: Option<&KeySet>) -> KeySet {
    let document = crate::document::Document::parse(text.as_bytes(), &LIMITS)
        .assured("the test document is valid");
    KeySet::adopt(Resolved::resolve(document).await, current).assured("the replacement adopts")
}

#[nervix_primitives::test]
async fn removed_keys_and_unknown_generations_are_authoritatively_missing() {
    let keys = node(&document("acme-prod", "v2")).await;
    let entry = name("billing-default");
    let written = keys
        .generate_data_key(KeySelection::Lookup(&entry))
        .await
        .assured("v2 is active");
    let without_entry = format!(
        r#"{{"scope": "acme-prod", "metadata": {{"secret": {{"base64": "{}"}}}}}}"#,
        secret_text(1)
    );
    let lease = keys.lease();
    let replaced = adopt_text(&without_entry, Some(lease.keys().assured("adopted"))).await;
    keys.publish(ProviderState::Adopted {
        keys: nervix_primitives::sync::Arc::new(replaced),
        refused: None,
    });
    let missing = keys
        .unwrap_data_key(KeySelection::Lookup(&entry), &written.wrapped)
        .await
        .map(|_| ());
    let missing = missing.map_err(|report| class(&report));
    assert_eq!(missing, Err(Some(Unavailability::NotConfigured)));
    let generate = keys
        .generate_data_key(KeySelection::Lookup(&entry))
        .await
        .map(|_| ());
    assert_eq!(
        generate.map_err(|report| class(&report)),
        Err(Some(Unavailability::NotConfigured))
    );

    let fresh = node(&document("acme-prod", "v2")).await;
    let mut unknown = written.wrapped.clone();
    unknown.generation = crate::ConfigurationIdentity::from_bytes([9; 32]);
    let refused = fresh
        .unwrap_data_key(KeySelection::Lookup(&entry), &unknown)
        .await
        .map(|_| ())
        .map_err(|report| report.current_context().clone());
    assert_eq!(
        refused,
        Err(KeyError::Unavailable {
            subject: Subject::Identity(unknown.generation),
            class: Unavailability::NotConfigured,
        })
    );
    let mut tampered = written.wrapped.clone();
    tampered.blob[0] ^= 1;
    let refused = fresh
        .unwrap_data_key(KeySelection::Lookup(&entry), &tampered)
        .await
        .map(|_| ())
        .map_err(|report| report.current_context().clone());
    assert!(matches!(refused, Err(KeyError::UnwrapRefused { .. })));
}

#[nervix_primitives::test]
async fn a_replacement_changing_a_generation_scope_or_metadata_is_refused_whole() {
    let current = adopt_text(&document("acme-prod", "v2"), None).await;
    let changed_generation = document("acme-prod", "v2").replace(&secret_text(3), &secret_text(7));
    let changed_metadata = document("acme-prod", "v2").replace(&secret_text(1), &secret_text(8));
    let changed_scope = document("acme-staging", "v2");
    for (text, expected) in [
        (
            changed_generation,
            Refusal::GenerationChanged {
                kind: crate::KeyKind::Dictionary,
                name: name("billing-default"),
                generation: name("v1"),
            },
        ),
        (changed_metadata, Refusal::MetadataChanged),
        (
            changed_scope,
            Refusal::ScopeChanged {
                current: name("acme-prod"),
                replacement: name("acme-staging"),
            },
        ),
    ] {
        let document = crate::document::Document::parse(text.as_bytes(), &LIMITS)
            .assured("the test document is valid");
        let refused = KeySet::adopt(Resolved::resolve(document).await, Some(&current))
            .map(|_| ())
            .map_err(|report| report.current_context().clone());
        assert_eq!(refused, Err(expected));
    }
}

fn file_document(metadata: &Path, generation: &Path) -> String {
    format!(
        r#"{{"scope": "acme-prod",
  "metadata": {{"secret": {{"file": {metadata:?}}}}},
  "dictionary": {{"billing-default": {{"active": "v1", "generations": {{"v1": {{"secret": {{"file": {generation:?}}}}}}}}}}}}}"#,
        metadata = metadata.display().to_string(),
        generation = generation.display().to_string(),
    )
}

/// The files of one key document whose dictionary entry has one generation.
struct KeyFiles {
    _directory: tempfile::TempDir,
    metadata: std::path::PathBuf,
    generation: std::path::PathBuf,
    document: std::path::PathBuf,
}

impl KeyFiles {
    fn written() -> Self {
        let directory = tempfile::tempdir().assured("a temporary directory");
        let metadata = directory.path().join("metadata");
        let generation = directory.path().join("v1");
        let document = directory.path().join("keys.json");
        std::fs::write(&metadata, secret_text(1)).assured("write the metadata secret");
        std::fs::write(&generation, format!("{}\n", secret_text(3)))
            .assured("write the dictionary secret");
        std::fs::write(&document, file_document(&metadata, &generation))
            .assured("write the key document");
        Self {
            _directory: directory,
            metadata,
            generation,
            document,
        }
    }
}

/// Checks a reload and applies what it found, as a node file reload does when every other
/// participant passes too.
async fn reload(loader: &Loader, keys: &StorageKeys) -> Result<ReloadApplied, ReloadRefusal> {
    match loader.check_reload(keys).await {
        Ok(candidate) => Ok(loader.apply_reload(keys, candidate)),
        Err(report) => Err(report.current_context().clone()),
    }
}

fn entry() -> Name {
    name("billing-default")
}

fn state(keys: &StorageKeys) -> &'static str {
    match &*keys.lease() {
        ProviderState::NoSource => "no source",
        ProviderState::Unavailable(_) => "unavailable",
        ProviderState::Adopted { refused: None, .. } => "adopted",
        ProviderState::Adopted {
            refused: Some(_), ..
        } => "kept",
    }
}

#[nervix_primitives::test]
async fn a_reload_of_the_same_files_changes_nothing_and_a_reload_reads_every_file_again() {
    let files = KeyFiles::written();
    let loader = Loader::new(KeySource::File(files.document.clone()), LIMITS);
    let keys = StorageKeys::new(loader.initial_state());
    assert!(matches!(
        loader.start(&keys).await,
        CheckOutcome::Adopted { .. }
    ));
    let adopted = match &*keys.lease() {
        ProviderState::Adopted { keys, .. } => Arc::clone(keys),
        ProviderState::NoSource | ProviderState::Unavailable(_) => {
            panic!("the first read adopted the document")
        }
    };
    assert_eq!(reload(&loader, &keys).await, Ok(ReloadApplied::Unchanged));
    let kept = match &*keys.lease() {
        ProviderState::Adopted { keys, .. } => Arc::clone(keys),
        ProviderState::NoSource | ProviderState::Unavailable(_) => {
            panic!("an unchanged reload keeps the set")
        }
    };
    assert!(
        Arc::ptr_eq(&adopted, &kept),
        "an unchanged reload publishes nothing new"
    );

    // A replacement whose modification time is set back to the original's is read all the same.
    let modified = std::fs::metadata(&files.document)
        .and_then(|metadata| metadata.modified())
        .assured("the document has a modification time");
    let without_entry = serde_json::json!({
        "scope": "acme-prod",
        "metadata": {"secret": {"file": &files.metadata}},
    })
    .to_string();
    std::fs::write(&files.document, &without_entry).assured("replace the key document");
    std::fs::File::options()
        .write(true)
        .open(&files.document)
        .and_then(|file| file.set_modified(modified))
        .assured("restore the modification time");
    let applied = reload(&loader, &keys).await;
    assert!(
        matches!(applied, Ok(ReloadApplied::Adopted { .. })),
        "{applied:?}"
    );
    let entry = entry();
    let removed = keys
        .generate_data_key(KeySelection::Lookup(&entry))
        .await
        .map(|_| ())
        .map_err(|report| class(&report));
    assert_eq!(removed, Err(Some(Unavailability::NotConfigured)));
}

#[nervix_primitives::test]
async fn a_reload_refuses_a_missing_unreadable_or_invalid_input_and_keeps_the_keys_in_use() {
    let files = KeyFiles::written();
    let loader = Loader::new(KeySource::File(files.document.clone()), LIMITS);
    let keys = StorageKeys::new(loader.initial_state());
    assert!(matches!(
        loader.start(&keys).await,
        CheckOutcome::Adopted { .. }
    ));
    let entry = entry();
    let written = keys
        .generate_data_key(KeySelection::Lookup(&entry))
        .await
        .assured("v1 is readable");
    let generation = Subject::Generation {
        kind: KeyKind::Dictionary,
        name: entry.clone(),
        generation: name("v1"),
    };

    // A half-written document.
    std::fs::write(&files.document, "{\"scope\": \"acme-pr").assured("write");
    let refused = loader.check_reload(&keys).await.map(|_| ());
    let Err(report) = refused else {
        panic!("a half-written document is refused")
    };
    assert!(
        matches!(
            report.current_context(),
            ReloadRefusal::DocumentInvalid {
                error: DocumentError::Syntax { .. }
            }
        ),
        "{report:?}"
    );
    loader.record_refused_reload(&keys, report.current_context());
    assert_eq!(state(&keys), "kept");
    std::fs::write(
        &files.document,
        file_document(&files.metadata, &files.generation),
    )
    .assured("write");

    // A secret file holding invalid material: refused, though the held bytes are still right.
    std::fs::write(&files.generation, "garbage").assured("write");
    assert_eq!(
        reload(&loader, &keys).await,
        Err(ReloadRefusal::SecretUnavailable {
            subject: generation.clone(),
            class: Unavailability::InvalidMaterial
        })
    );

    // A missing secret file: refused, the first time and every time after.
    std::fs::remove_file(&files.generation).assured("remove");
    for _ in 0..2 {
        assert_eq!(
            reload(&loader, &keys).await,
            Err(ReloadRefusal::SecretUnavailable {
                subject: generation.clone(),
                class: Unavailability::SourceUnreachable
            })
        );
    }

    // A missing document: refused, and the keys stay in use.
    std::fs::write(&files.generation, secret_text(3)).assured("write");
    std::fs::remove_file(&files.document).assured("remove");
    assert_eq!(
        reload(&loader, &keys).await,
        Err(ReloadRefusal::DocumentUnavailable {
            class: Unavailability::SourceUnreachable
        })
    );
    assert!(
        keys.unwrap_data_key(KeySelection::Lookup(&entry), &written.wrapped)
            .await
            .is_ok(),
        "no refused reload drops a key"
    );

    // The corrected files: the reload applies them, and the kept mark is cleared.
    std::fs::write(
        &files.document,
        file_document(&files.metadata, &files.generation),
    )
    .assured("write");
    assert_eq!(reload(&loader, &keys).await, Ok(ReloadApplied::Unchanged));
    assert_eq!(state(&keys), "adopted");
    assert!(
        keys.unwrap_data_key(KeySelection::Lookup(&entry), &written.wrapped)
            .await
            .is_ok()
    );
}

#[nervix_primitives::test]
async fn a_node_that_started_without_its_document_adopts_it_on_a_reload_once_it_is_whole() {
    let files = KeyFiles::written();
    let document = std::fs::read_to_string(&files.document).assured("read the key document");
    std::fs::remove_file(&files.document).assured("remove");
    let loader = Loader::new(KeySource::File(files.document.clone()), LIMITS);
    let keys = StorageKeys::new(loader.initial_state());
    assert_eq!(
        loader.start(&keys).await,
        CheckOutcome::Unavailable {
            class: Unavailability::SourceUnreachable
        }
    );
    assert_eq!(
        reload(&loader, &keys).await,
        Err(ReloadRefusal::DocumentUnavailable {
            class: Unavailability::SourceUnreachable
        })
    );
    assert_eq!(state(&keys), "unavailable");
    std::fs::write(&files.document, document).assured("write");
    let applied = reload(&loader, &keys).await;
    assert!(
        matches!(applied, Ok(ReloadApplied::Adopted { .. })),
        "{applied:?}"
    );
    assert!(
        keys.generate_data_key(KeySelection::Lookup(&entry()))
            .await
            .is_ok()
    );
}

#[nervix_primitives::test]
async fn a_node_without_a_source_or_document_reports_why() {
    let keys = StorageKeys::new(ProviderState::NoSource);
    let entry = name("billing-default");
    let none = keys
        .generate_data_key(KeySelection::Lookup(&entry))
        .await
        .map(|_| ())
        .map_err(|report| class(&report));
    assert_eq!(none, Err(Some(Unavailability::NoKeySource)));

    let directory = tempfile::tempdir().assured("a temporary directory");
    let loader = Loader::new(
        KeySource::File(directory.path().join("absent.json")),
        LIMITS,
    );
    let keys = StorageKeys::new(loader.initial_state());
    assert_eq!(
        loader.start(&keys).await,
        CheckOutcome::Unavailable {
            class: Unavailability::SourceUnreachable
        }
    );
    let invalid = Loader::new(
        KeySource::Inline(zeroize::Zeroizing::new("[]".to_owned())),
        LIMITS,
    );
    let keys = StorageKeys::new(invalid.initial_state());
    assert!(matches!(
        invalid.start(&keys).await,
        CheckOutcome::Refused { .. }
    ));
    let refused = keys
        .generate_data_key(KeySelection::Lookup(&entry))
        .await
        .map(|_| ())
        .map_err(|report| class(&report));
    assert_eq!(refused, Err(Some(Unavailability::InvalidMaterial)));
}

#[test]
fn documents_refuse_duplicates_unknown_fields_and_undefined_active_generations() {
    let duplicate = format!(
        r#"{{"scope": "s", "single": {{"a": {{"active": "g", "generations": {{"g": {{"secret": {{"base64": "{s}"}}}}, "g": {{"secret": {{"base64": "{s}"}}}}}}}}}}}}"#,
        s = secret_text(1)
    );
    let unknown_field = r#"{"scope": "s", "keys": {}}"#.to_owned();
    let undefined_active =
        r#"{"scope": "s", "roots": {"r": {"active": "missing", "generations": {"g": {"secret": {"env": "X"}}}}}}"#
            .to_owned();
    let no_generations =
        r#"{"scope": "s", "roots": {"r": {"active": "g", "generations": {}}}}"#.to_owned();
    let bad_scope = r#"{"scope": ""}"#.to_owned();
    /// One refused document and the refusal it must produce.
    struct Case {
        text: String,
        refusal: fn(&DocumentError) -> bool,
    }
    let cases = [
        Case {
            text: duplicate,
            refusal: |error| matches!(error, DocumentError::Duplicate { .. }),
        },
        Case {
            text: unknown_field,
            refusal: |error| matches!(error, DocumentError::Syntax { .. }),
        },
        Case {
            text: undefined_active,
            refusal: |error| matches!(error, DocumentError::UnknownActive { .. }),
        },
        Case {
            text: no_generations,
            refusal: |error| matches!(error, DocumentError::NoGenerations { .. }),
        },
        Case {
            text: bad_scope,
            refusal: |error| matches!(error, DocumentError::InvalidName { .. }),
        },
    ];
    for Case { text, refusal } in cases {
        let refused = crate::document::Document::parse(text.as_bytes(), &LIMITS)
            .map(|_| ())
            .map_err(|report| report.current_context().clone());
        let Err(error) = refused else {
            panic!("{text} was accepted");
        };
        assert!(refusal(&error), "{text}: {error:?}");
    }
}

#[test]
fn syntax_refusals_carry_no_document_text() {
    let secret = secret_text(6);
    let text = format!(r#"{{"scope": "s", "metadata": {{"secret": {{"base64": {secret:?}, }}}}}}"#);
    let refused = crate::document::Document::parse(text.as_bytes(), &LIMITS)
        .map(|_| ())
        .map_err(|report| format!("{report:#}"));
    let message = refused.err().assured("a trailing comma is invalid JSON");
    assert!(!message.contains(&secret), "{message}");
}

#[test]
fn debug_output_of_a_secret_source_hides_inline_secrets() {
    let secret = secret_text(6);
    let source = crate::document::SecretSource::Base64(zeroize::Zeroizing::new(secret.clone()));
    assert!(!format!("{source:?}{source}").contains(&secret));
    let held = SecretBytes::copy_from(&[6; 32]);
    assert!(!format!("{held:?}").contains('6'));
}

#[test]
fn failures_name_their_subject_and_an_identity_shows_only_its_prefix() {
    let mut bytes = [0xee; 32];
    bytes[..8].copy_from_slice(&[0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef]);
    let identity = crate::ConfigurationIdentity::from_bytes(bytes);
    assert_eq!(identity.to_bytes(), bytes);
    assert_eq!(identity.to_string(), "0123456789abcdef");
    assert_eq!(
        format!("{identity:?}"),
        "ConfigurationIdentity(0123456789abcdef)"
    );

    let cases = [
        (
            Subject::Source,
            "the key source is unavailable: source unreachable",
        ),
        (
            Subject::Metadata,
            "the metadata authority is unavailable: source unreachable",
        ),
        (
            Subject::Key {
                kind: crate::KeyKind::Dictionary,
                name: name("billing"),
            },
            "dictionary key \"billing\" is unavailable: source unreachable",
        ),
        (
            Subject::Generation {
                kind: crate::KeyKind::Root,
                name: name("customers"),
                generation: name("g1"),
            },
            "root key \"customers\" generation \"g1\" is unavailable: source unreachable",
        ),
        (
            Subject::Identity(identity),
            "generation 0123456789abcdef is unavailable: source unreachable",
        ),
    ];
    for (subject, expected) in cases {
        let error = KeyError::Unavailable {
            subject,
            class: Unavailability::SourceUnreachable,
        };
        assert_eq!(error.to_string(), expected);
        assert_eq!(
            error.unavailability(),
            Some(Unavailability::SourceUnreachable)
        );
    }
    let refused = KeyError::UnwrapRefused {
        subject: Subject::Identity(identity),
    };
    assert_eq!(refused.unavailability(), None);
}
