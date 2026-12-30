//! The provisioning owner tests: the wrapped document and its refusals, the local authority and the
//! conformance suite with the controlled authorities that prove it finds each defect, the
//! operations and their binding, the providers configuration, the provisioner and publication.

use std::{
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
};

use base64::Engine as _;
use error_stack::{Report, Result};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::secret::SecretBytes;
use nervix_primitives::sync::Arc;

use super::{
    authority::{AuthorityError, GeneratedSecret, WrappingAuthority},
    config::{ConfigLocation, LookupError, ProvidersConfig, ProvidersConfigError},
    conformance::{self, ConformanceFailure, Fixture},
    local::LocalAuthority,
    operation::{Provisioner, ProvisioningError},
    output::{Existing, Output, OutputError},
    wrapped::{
        Association, AuthorityKind, AuthorityRecord, Binding, LocalAlgorithm, MAX_DOCUMENT_BYTES,
        MAX_WRAPPED_SECRET_BYTES, Member, WrappedMetadata, WrappedMetadataError, WrappedSecret,
    },
};
use crate::{
    DocumentLimits, MetadataAuthority, Name, Selector, SelectorComponent, SelectorValue,
    Unavailability, document::SyntaxCategory, secrets::SECRET_LEN,
};

const LIMITS: DocumentLimits = DocumentLimits {
    max_document_bytes: 1 << 20,
    max_entries: 1000,
};

fn name(text: &str) -> Name {
    Name::new(text).assured("test names follow the name rule")
}

fn secret(byte: u8) -> SecretBytes<SECRET_LEN> {
    SecretBytes::copy_from(&[byte; SECRET_LEN])
}

fn base64_text(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn local(provider: &str, key: &str, byte: u8) -> LocalAuthority {
    LocalAuthority::new(name(provider), name(key), secret(byte))
}

fn local_record(provider: &str, key: &str) -> AuthorityRecord {
    AuthorityRecord::Local {
        provider: name(provider),
        key: name(key),
        algorithm: LocalAlgorithm::Aes256Kw,
    }
}

fn context<T, C: error_stack::Context + Clone>(result: Result<T, C>) -> Option<C> {
    match result {
        Ok(_) => None,
        Err(report) => Some(report.current_context().clone()),
    }
}

/// A document's JSON with one member replaced, as an editor would leave it.
fn edited(document: &WrappedMetadata, edit: impl FnOnce(&mut serde_json::Value)) -> Vec<u8> {
    let mut value: serde_json::Value =
        serde_json::from_slice(&document.encode()).assured("an encoded document is JSON");
    edit(&mut value);
    serde_json::to_vec(&value).assured("a JSON value serializes")
}

async fn generated(scope: &str, authority: &LocalAuthority) -> WrappedMetadata {
    WrappedMetadata::generate(name(scope), authority)
        .await
        .assured("a local key generates")
}

#[nervix_primitives::test]
async fn a_document_encodes_to_pretty_json_and_parses_to_itself() {
    let authority = local("site", "primary", 1);
    let document = generated("acme-prod", &authority).await;
    let encoded = document.encode();
    let value: serde_json::Value = serde_json::from_slice(&encoded).assured("JSON");
    assert_eq!(value["scope"], "acme-prod");
    assert_eq!(value["authority"]["kind"], "local");
    assert_eq!(value["authority"]["provider"], "site");
    assert_eq!(value["authority"]["key"], "primary");
    assert_eq!(value["authority"]["algorithm"], "aes-256-kw");
    assert_eq!(encoded.last(), Some(&b'\n'));
    assert_eq!(
        WrappedMetadata::parse(&encoded).map_err(|report| report.current_context().clone()),
        Ok(document)
    );
}

#[test]
fn the_largest_document_fits_its_bound_and_parses_to_itself() {
    let quoted = "\"".repeat(crate::names::MAX_NAME_BYTES);
    let record = AuthorityRecord::Local {
        provider: name(&quoted),
        key: name(&quoted),
        algorithm: LocalAlgorithm::Aes256Kw,
    };
    let document = WrappedMetadata::new(
        Association::new(name(&quoted), record),
        WrappedSecret::new(vec![0xff; MAX_WRAPPED_SECRET_BYTES]).assured("at the bound"),
        Binding::from_bytes([7; 32]),
    );
    let encoded = document.encode();
    assert!(encoded.len() <= MAX_DOCUMENT_BYTES, "{}", encoded.len());
    assert_eq!(
        WrappedMetadata::parse(&encoded).map_err(|report| report.current_context().clone()),
        Ok(document)
    );
}

#[nervix_primitives::test]
async fn each_malformed_document_is_refused_with_its_class() {
    let document = generated("acme-prod", &local("site", "primary", 1)).await;
    let parse = |bytes: &[u8]| context(WrappedMetadata::parse(bytes));

    assert_eq!(
        parse(&vec![b' '; MAX_DOCUMENT_BYTES + 1]),
        Some(WrappedMetadataError::TooLarge {
            length: u64::try_from(MAX_DOCUMENT_BYTES + 1).assured("16 KiB fits")
        })
    );
    let encoded = document.encode();
    assert!(matches!(
        parse(&encoded[..encoded.len() / 2]),
        Some(WrappedMetadataError::Syntax {
            category: SyntaxCategory::Truncated,
            ..
        })
    ));
    /// One edit of a document's JSON and the refusal it earns.
    struct Edit {
        change: fn(&mut serde_json::Value),
        refusal: WrappedMetadataError,
    }
    let edit = |change: fn(&mut serde_json::Value), refusal| Edit { change, refusal };
    let cases = [
        edit(
            |value| value["extra"] = serde_json::json!(1),
            WrappedMetadataError::Syntax {
                category: SyntaxCategory::Shape,
                line: 1,
                column: 0,
            },
        ),
        edit(
            |value| value["scope"] = serde_json::json!(""),
            WrappedMetadataError::InvalidName {
                member: Member::Scope,
            },
        ),
        edit(
            |value| value["authority"]["key"] = serde_json::json!("tab\there"),
            WrappedMetadataError::InvalidName {
                member: Member::Key,
            },
        ),
        edit(
            |value| value["authority"]["kind"] = serde_json::json!("pkcs11"),
            WrappedMetadataError::UnsupportedKind {
                kind: "pkcs11".to_owned(),
            },
        ),
        edit(
            |value| value["authority"]["algorithm"] = serde_json::json!("aes-128-kw"),
            WrappedMetadataError::UnsupportedAlgorithm {
                kind: super::AuthorityKind::Local,
                algorithm: "aes-128-kw".to_owned(),
            },
        ),
        edit(
            |value| value["wrapped"] = serde_json::json!("not base64!"),
            WrappedMetadataError::NotBase64 {
                member: Member::Wrapped,
            },
        ),
        edit(
            |value| value["wrapped"] = serde_json::json!(""),
            WrappedMetadataError::WrappedSecretLength { length: 0 },
        ),
        edit(
            |value| {
                value["wrapped"] =
                    serde_json::json!(base64_text(&vec![1; MAX_WRAPPED_SECRET_BYTES + 1]));
            },
            WrappedMetadataError::WrappedSecretLength {
                length: MAX_WRAPPED_SECRET_BYTES + 1,
            },
        ),
        edit(
            |value| value["binding"] = serde_json::json!(base64_text(&[1; 31])),
            WrappedMetadataError::BindingLength { length: 31 },
        ),
    ];
    for Edit {
        change,
        refusal: expected,
    } in cases
    {
        let refused = parse(&edited(&document, change));
        match (&refused, &expected) {
            (
                Some(WrappedMetadataError::Syntax { category, .. }),
                WrappedMetadataError::Syntax {
                    category: expected, ..
                },
            ) => assert_eq!(category, expected),
            _ => assert_eq!(refused.as_ref(), Some(&expected)),
        }
    }
}

#[nervix_primitives::test]
async fn documents_and_configurations_are_read_from_files_within_their_bounds() {
    let site = Site::new();
    let document = generated("acme-prod", &local("site", "primary", 1)).await;
    let path = site.write("metadata.json", &document.encode());
    assert_eq!(
        WrappedMetadata::read(&path)
            .await
            .map_err(|report| report.current_context().clone()),
        Ok(document)
    );
    let large = site.write("large.json", &vec![b' '; MAX_DOCUMENT_BYTES + 5]);
    assert_eq!(
        context(WrappedMetadata::read(&large).await),
        Some(WrappedMetadataError::TooLarge {
            length: u64::try_from(MAX_DOCUMENT_BYTES + 1).assured("16 KiB fits")
        })
    );
    assert_eq!(
        context(WrappedMetadata::read(&site.path("absent.json")).await),
        Some(WrappedMetadataError::Unreadable {
            class: Unavailability::SourceUnreachable
        })
    );
    let config = site.write(
        "providers.json",
        br#"{"scope": "acme-prod", "providers": {"site": {"kind": "local", "keys": {"k": {"secret": {"env": "E"}}}}}}"#,
    );
    let read = ProvidersConfig::read(&config, &LIMITS)
        .await
        .assured("a valid file");
    assert_eq!(read.scope(), &name("acme-prod"));
    let small = DocumentLimits {
        max_document_bytes: 10,
        max_entries: 10,
    };
    assert_eq!(
        context(ProvidersConfig::read(&config, &small).await),
        Some(ProvidersConfigError::TooLarge {
            length: 11,
            limit: 10
        })
    );
    assert_eq!(
        context(ProvidersConfig::read(&site.path("absent.json"), &LIMITS).await),
        Some(ProvidersConfigError::Unreadable {
            class: Unavailability::SourceUnreachable
        })
    );
}

#[nervix_primitives::test]
async fn a_local_key_opens_only_what_it_wrapped() {
    let association = Association::new(name("acme-prod"), local_record("site", "primary"));
    let authority = local("site", "primary", 1);
    let wrapped = authority
        .wrap(&secret(9), &association)
        .await
        .assured("a local key wraps");
    assert_eq!(
        wrapped.as_bytes().len(),
        nervix_crypto::key_wrap::WRAPPED_LEN
    );
    let opened = authority
        .unwrap(&wrapped, &association)
        .await
        .assured("the key opens what it wrapped");
    assert_eq!(opened.expose(), &[9; SECRET_LEN]);
    assert_eq!(
        context(
            local("site", "primary", 2)
                .unwrap(&wrapped, &association)
                .await
        ),
        Some(AuthorityError::DidNotOpen)
    );
    let short = WrappedSecret::new(wrapped.as_bytes()[..39].to_vec()).assured("non-empty");
    assert_eq!(
        context(authority.unwrap(&short, &association).await),
        Some(AuthorityError::MalformedWrappedSecret { length: 39 })
    );
}

/// Two keys made by one constructor, which the conformance suite exercises.
struct Keys<A, M: Fn(u8) -> A + Sync> {
    make: M,
}

impl<A: WrappingAuthority, M: Fn(u8) -> A + Sync> Fixture for Keys<A, M> {
    type Authority = A;

    async fn authority(&self) -> A {
        (self.make)(1)
    }

    async fn other_authority(&self) -> A {
        (self.make)(2)
    }
}

async fn conformance_of<A: WrappingAuthority, M: Fn(u8) -> A + Sync>(
    make: M,
) -> Option<ConformanceFailure> {
    context(conformance::run(&Keys { make }).await)
}

#[nervix_primitives::test]
async fn the_local_authority_conforms() {
    assert_eq!(
        conformance_of(|byte| local("site", "primary", byte)).await,
        None
    );
}

/// A controlled authority: a local key whose behavior a test changes in one respect.
struct Controlled {
    local: LocalAuthority,
    byte: u8,
    defect: Defect,
}

#[derive(Clone, Copy)]
enum Defect {
    /// The wrapped form is the secret itself.
    ShowsTheSecret,
    /// Opening returns a secret of zeros.
    ForgetsTheSecret,
    /// Every generation returns the same secret.
    RepeatsTheSecret,
    /// Any key opens what any key wrapped.
    IgnoresTheKey,
    /// The wrapped form carries the key's byte and the secret masked by it, with no integrity.
    IgnoresAlterations,
    /// What another key wrapped is refused as denied access.
    MisreportsAnotherKey,
    /// Every operation is refused, as a key service that cannot be reached refuses it.
    Unreachable,
}

impl Controlled {
    fn new(byte: u8, defect: Defect) -> Self {
        Self {
            local: local("site", "primary", byte),
            byte,
            defect,
        }
    }
}

fn masked(secret: &[u8], byte: u8) -> Vec<u8> {
    secret.iter().map(|value| value ^ byte).collect()
}

impl WrappingAuthority for Controlled {
    fn record(&self) -> AuthorityRecord {
        self.local.record()
    }

    async fn wrap(
        &self,
        secret: &SecretBytes<SECRET_LEN>,
        association: &Association,
    ) -> Result<WrappedSecret, AuthorityError> {
        match self.defect {
            Defect::ShowsTheSecret => {
                Ok(WrappedSecret::new(secret.expose().to_vec()).assured("32 bytes"))
            }
            Defect::IgnoresTheKey => {
                Ok(WrappedSecret::new(masked(secret.expose(), 0x5a)).assured("32 bytes"))
            }
            Defect::IgnoresAlterations => {
                let mut wrapped = vec![self.byte];
                wrapped.extend(masked(secret.expose(), self.byte));
                Ok(WrappedSecret::new(wrapped).assured("33 bytes"))
            }
            Defect::ForgetsTheSecret | Defect::RepeatsTheSecret | Defect::MisreportsAnotherKey => {
                self.local.wrap(secret, association).await
            }
            Defect::Unreachable => Err(Report::new(AuthorityError::Unavailable {
                class: Unavailability::SourceUnreachable,
            })),
        }
    }

    async fn unwrap(
        &self,
        wrapped: &WrappedSecret,
        association: &Association,
    ) -> Result<SecretBytes<SECRET_LEN>, AuthorityError> {
        let bytes = wrapped.as_bytes();
        let fixed = |bytes: &[u8]| {
            <[u8; SECRET_LEN]>::try_from(bytes).map_err(|_| {
                Report::new(AuthorityError::MalformedWrappedSecret {
                    length: bytes.len(),
                })
            })
        };
        match self.defect {
            Defect::ShowsTheSecret => Ok(SecretBytes::copy_from(&fixed(bytes)?)),
            Defect::IgnoresTheKey => Ok(SecretBytes::copy_from(&fixed(&masked(bytes, 0x5a))?)),
            Defect::IgnoresAlterations => match bytes.split_first() {
                Some((owner, rest)) if *owner == self.byte => {
                    Ok(SecretBytes::copy_from(&fixed(&masked(rest, self.byte))?))
                }
                _ => Err(Report::new(AuthorityError::DidNotOpen)),
            },
            Defect::ForgetsTheSecret => {
                self.local.unwrap(wrapped, association).await?;
                Ok(secret(0))
            }
            Defect::RepeatsTheSecret => self.local.unwrap(wrapped, association).await,
            Defect::MisreportsAnotherKey => {
                self.local
                    .unwrap(wrapped, association)
                    .await
                    .map_err(|report| {
                        report.change_context(AuthorityError::Unavailable {
                            class: Unavailability::AccessDenied,
                        })
                    })
            }
            Defect::Unreachable => Err(Report::new(AuthorityError::Unavailable {
                class: Unavailability::SourceUnreachable,
            })),
        }
    }

    async fn generate(&self, association: &Association) -> Result<GeneratedSecret, AuthorityError> {
        let secret = match self.defect {
            Defect::RepeatsTheSecret => secret(7),
            _ => SecretBytes::random(),
        };
        let wrapped = self.wrap(&secret, association).await?;
        Ok(GeneratedSecret { secret, wrapped })
    }
}

#[nervix_primitives::test]
async fn the_conformance_suite_finds_each_defect_of_a_controlled_authority() {
    let cases = [
        (
            Defect::ShowsTheSecret,
            ConformanceFailure::SecretShown {
                check: conformance::Check::Concealment,
            },
        ),
        (
            Defect::ForgetsTheSecret,
            ConformanceFailure::WrongSecret {
                check: conformance::Check::RoundTrip,
            },
        ),
        (Defect::RepeatsTheSecret, ConformanceFailure::RepeatedSecret),
        (Defect::IgnoresTheKey, ConformanceFailure::OtherKeyOpened),
        (
            Defect::IgnoresAlterations,
            ConformanceFailure::AlteredOpened,
        ),
        (
            Defect::MisreportsAnotherKey,
            ConformanceFailure::OtherKeyRefusedWrongly {
                refusal: AuthorityError::Unavailable {
                    class: Unavailability::AccessDenied,
                },
            },
        ),
    ];
    for (defect, expected) in cases {
        assert_eq!(
            conformance_of(|byte| Controlled::new(byte, defect)).await,
            Some(expected)
        );
    }
}

#[nervix_primitives::test]
async fn generated_secrets_are_fresh_and_open_through_their_key() {
    let authority = local("site", "primary", 1);
    let first = generated("acme-prod", &authority).await;
    let second = generated("acme-prod", &authority).await;
    let first_secret = first.open(&authority).await.assured("opens");
    let second_secret = second.open(&authority).await.assured("opens");
    assert!(!first_secret.constant_time_eq(&second_secret));
    assert_ne!(first.binding(), second.binding());
}

fn lookup_token(scope: &str, secret: SecretBytes<SECRET_LEN>) -> crate::LookupToken {
    let selector = Selector::new(vec![SelectorComponent {
        field: name("customer"),
        value: SelectorValue::Signed(42),
    }])
    .assured("a one-component selector is valid");
    MetadataAuthority::new(name(scope), Arc::new(secret)).lookup_token(&selector)
}

#[nervix_primitives::test]
async fn wrapping_and_rewrapping_keep_the_exact_secret_and_its_lookup_tokens() {
    let before = local("before", "old", 1);
    let after = local("after", "new", 2);
    let document = WrappedMetadata::wrap(name("acme-prod"), &secret(42), &before)
        .await
        .assured("a local key wraps");
    let rewrapped = document.rewrap(&before, &after).await.assured("rewraps");
    assert_eq!(rewrapped.association().scope(), &name("acme-prod"));
    assert_eq!(
        rewrapped.association().authority(),
        &local_record("after", "new")
    );
    let moved = rewrapped
        .open(&after)
        .await
        .assured("opens through the new key");
    assert_eq!(moved.expose(), &[42; SECRET_LEN]);
    assert_eq!(
        lookup_token("acme-prod", moved),
        lookup_token("acme-prod", secret(42))
    );
    assert_eq!(
        document
            .open(&before)
            .await
            .assured("the original still opens")
            .expose(),
        &[42; SECRET_LEN]
    );
}

#[nervix_primitives::test]
async fn opening_refuses_another_authority_a_changed_document_and_a_misbehaving_key() {
    let authority = local("site", "primary", 1);
    let document = generated("acme-prod", &authority).await;

    assert_eq!(
        context(document.open(&local("site", "secondary", 1)).await),
        Some(ProvisioningError::WrongAuthority {
            document: local_record("site", "primary"),
            given: local_record("site", "secondary"),
        })
    );
    assert_eq!(
        context(document.open(&local("site", "primary", 2)).await),
        Some(ProvisioningError::Open {
            authority: local_record("site", "primary"),
        })
    );

    let rescoped = WrappedMetadata::parse(&edited(&document, |value| {
        value["scope"] = serde_json::json!("acme-staging");
    }))
    .assured("an edited scope is still a document");
    assert_eq!(
        context(rescoped.open(&authority).await),
        Some(ProvisioningError::BindingMismatch {
            scope: name("acme-staging"),
            authority: local_record("site", "primary"),
        })
    );

    let other = generated("acme-prod", &authority).await;
    let exchanged = WrappedMetadata::parse(&edited(&document, |value| {
        value["wrapped"] = serde_json::json!(base64_text(other.wrapped().as_bytes()));
    }))
    .assured("an exchanged wrapped secret is still a document");
    assert!(matches!(
        context(exchanged.open(&authority).await),
        Some(ProvisioningError::BindingMismatch { .. })
    ));

    let forgetful = Controlled::new(1, Defect::ForgetsTheSecret);
    assert!(matches!(
        context(document.open(&forgetful).await),
        Some(ProvisioningError::BindingMismatch { .. })
    ));
}

/// A directory holding a providers configuration and the files it names.
struct Site {
    directory: tempfile::TempDir,
}

impl Site {
    fn new() -> Self {
        Self {
            directory: tempfile::tempdir().assured("a temporary directory"),
        }
    }

    fn path(&self, file: &str) -> PathBuf {
        self.directory.path().join(file)
    }

    fn write(&self, file: &str, contents: &[u8]) -> PathBuf {
        let path = self.path(file);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).assured("the test's directory is writable");
        }
        std::fs::write(&path, contents).assured("the test's directory is writable");
        path
    }

    fn write_secret(&self, file: &str, byte: u8) -> PathBuf {
        self.write(
            file,
            format!("{}\n", base64_text(&[byte; SECRET_LEN])).as_bytes(),
        )
    }

    fn config(&self, scope: &str, keys: &[(&str, &str, &Path)]) -> ProvidersConfig {
        let mut providers = serde_json::Map::new();
        for (provider, key, file) in keys {
            let entry = providers
                .entry((*provider).to_owned())
                .or_insert_with(|| serde_json::json!({"kind": "local", "keys": {}}));
            entry["keys"][*key] = serde_json::json!({"secret": {"file": file}});
        }
        let text = serde_json::json!({"scope": scope, "providers": providers}).to_string();
        ProvidersConfig::parse(text.as_bytes(), &LIMITS).assured("a valid configuration")
    }

    fn entries(&self) -> Vec<String> {
        let mut entries: Vec<String> = std::fs::read_dir(self.directory.path())
            .assured("the test's directory is readable")
            .map(|entry| {
                entry
                    .assured("a directory entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        entries.sort();
        entries
    }
}

/// Whether file permissions bind this process: a root process reads every file.
fn permissions_apply(site: &Site) -> bool {
    let probe = site.write("probe", b"x");
    std::fs::set_permissions(&probe, std::fs::Permissions::from_mode(0o000)).assured("chmod");
    let applies = std::fs::read(&probe).is_err();
    std::fs::remove_file(&probe).assured("remove the probe");
    applies
}

#[nervix_primitives::test]
async fn a_configuration_declares_local_keys_by_name_and_refuses_what_it_cannot_use() {
    let parse = |text: &str| context(ProvidersConfig::parse(text.as_bytes(), &LIMITS));
    let parsed = ProvidersConfig::parse(
        br#"{"scope": "acme-prod", "providers": {"site": {"kind": "local", "keys": {
            "primary": {"secret": {"file": "/keys/primary"}},
            "secondary": {"secret": {"env": "NERVIX_KEK"}}}}}}"#,
        &LIMITS,
    )
    .assured("a valid configuration");
    assert_eq!(parsed.scope(), &name("acme-prod"));
    assert_eq!(parsed.providers().len(), 1);

    assert_eq!(
        parse(
            r#"{"scope": "s", "providers": {"hsm-site": {"kind": "pkcs11", "module": "/usr/lib/hsm.so"}}}"#
        ),
        Some(ProvidersConfigError::UnsupportedKind {
            provider: "hsm-site".to_owned(),
            kind: "pkcs11".to_owned(),
        })
    );
    let refusals = [
        (
            r#"{"scope": "s", "providers": {"p": {"kind": "local", "keys": {"k": {"secret": {"env": "E"}}}, "extra": 1}}}"#,
            None,
        ),
        (
            r#"{"scope": "", "providers": {}}"#,
            Some(ProvidersConfigError::InvalidName {
                location: ConfigLocation::Scope,
            }),
        ),
        (
            r#"{"scope": "s", "providers": {"p": {"kind": "local", "keys": {}}}}"#,
            Some(ProvidersConfigError::NoKeys {
                kind: AuthorityKind::Local,
                location: ConfigLocation::Provider {
                    name: "p".to_owned(),
                },
            }),
        ),
        (
            r#"{"scope": "s", "providers": {"p": {"kind": "local", "keys": {"k": {"secret": {"env": "E"}}}},
                "p": {"kind": "local", "keys": {"k": {"secret": {"env": "E"}}}}}}"#,
            Some(ProvidersConfigError::Duplicate {
                location: ConfigLocation::Provider {
                    name: "p".to_owned(),
                },
            }),
        ),
        (
            r#"{"scope": "s", "providers": {"p": {"kind": "local", "keys": {
                "k": {"secret": {"env": "E"}}, "k": {"secret": {"env": "F"}}}}}}"#,
            Some(ProvidersConfigError::Duplicate {
                location: ConfigLocation::Key {
                    provider: "p".to_owned(),
                    key: "k".to_owned(),
                },
            }),
        ),
    ];
    for (text, expected) in refusals {
        let refused = parse(text);
        match expected {
            Some(expected) => assert_eq!(refused, Some(expected), "{text}"),
            None => assert!(
                matches!(
                    refused,
                    Some(ProvidersConfigError::Syntax {
                        category: SyntaxCategory::Shape,
                        ..
                    })
                ),
                "{text}: {refused:?}"
            ),
        }
    }
    let small = DocumentLimits {
        max_document_bytes: 10,
        max_entries: 1,
    };
    assert_eq!(
        context(ProvidersConfig::parse(&[b' '; 11], &small)),
        Some(ProvidersConfigError::TooLarge {
            length: 11,
            limit: 10
        })
    );
    let two_keys = br#"{"scope": "s", "providers": {"p": {"kind": "local", "keys": {
        "k": {"secret": {"env": "E"}}, "l": {"secret": {"env": "F"}}}}}}"#;
    assert_eq!(
        context(ProvidersConfig::parse(
            two_keys,
            &DocumentLimits {
                max_document_bytes: 1 << 20,
                max_entries: 1,
            }
        )),
        Some(ProvidersConfigError::TooManyEntries { count: 2, limit: 1 })
    );
}

#[test]
fn a_refused_configuration_never_quotes_an_inline_secret() {
    let inline = base64_text(&[3; SECRET_LEN]);
    let text = format!(
        r#"{{"scope": "s", "providers": {{"p": {{"kind": "local", "keys": {{"k": {{"secret": {{"base64": "{inline}"}}}}}},}}}}}}"#
    );
    let refused = ProvidersConfig::parse(text.as_bytes(), &LIMITS)
        .map(|_| ())
        .map_err(|report| format!("{report:?}{report:#}"));
    let message = refused.err().assured("a trailing comma is invalid JSON");
    assert!(!message.contains(&inline), "{message}");
}

#[nervix_primitives::test]
async fn the_provisioner_generates_wraps_and_rewraps_by_name() {
    let site = Site::new();
    let primary = site.write_secret("primary.kek", 1);
    let secondary = site.write_secret("secondary.kek", 2);
    let metadata = site.write_secret("metadata.secret", 42);
    let provisioner = Provisioner::new(site.config(
        "acme-prod",
        &[
            ("site", "primary", &primary),
            ("site", "secondary", &secondary),
        ],
    ));

    let generated = provisioner
        .generate(&name("site"), &name("primary"))
        .await
        .assured("generates");
    assert_eq!(generated.association().scope(), &name("acme-prod"));
    generated
        .open(&local("site", "primary", 1))
        .await
        .assured("opens through the key its file holds");

    let wrapped = provisioner
        .wrap(&metadata, &name("site"), &name("primary"))
        .await
        .assured("wraps");
    let rewrapped = provisioner
        .rewrap(&wrapped, &name("site"), &name("secondary"))
        .await
        .assured("rewraps");
    let opened = rewrapped
        .open(&local("site", "secondary", 2))
        .await
        .assured("opens through the new key");
    assert_eq!(opened.expose(), &[42; SECRET_LEN]);
    let again = provisioner
        .rewrap(&wrapped, &name("site"), &name("primary"))
        .await
        .assured("rewraps under its own key");
    assert_eq!(again.association(), wrapped.association());
}

#[nervix_primitives::test]
async fn the_provisioner_refuses_unknown_names_unusable_material_and_another_scope() {
    let site = Site::new();
    let primary = site.write_secret("primary.kek", 1);
    let short = site.write(
        "short.kek",
        format!("{}\n", base64_text(&[1; 31])).as_bytes(),
    );
    let missing = site.path("missing.kek");
    let provisioner = Provisioner::new(site.config(
        "acme-prod",
        &[
            ("site", "primary", &primary),
            ("site", "short", &short),
            ("site", "missing", &missing),
        ],
    ));
    let lookup = |result: Result<WrappedMetadata, ProvisioningError>| match result {
        Ok(_) => None,
        Err(report) => report.downcast_ref::<LookupError>().cloned(),
    };

    assert_eq!(
        lookup(
            provisioner
                .generate(&name("elsewhere"), &name("primary"))
                .await
        ),
        Some(LookupError::UnknownProvider {
            provider: name("elsewhere")
        })
    );
    assert_eq!(
        lookup(provisioner.generate(&name("site"), &name("absent")).await),
        Some(LookupError::UnknownKey {
            provider: name("site"),
            key: name("absent")
        })
    );
    for (key, class) in [
        ("short", Unavailability::InvalidMaterial),
        ("missing", Unavailability::SourceUnreachable),
    ] {
        assert_eq!(
            lookup(provisioner.generate(&name("site"), &name(key)).await),
            Some(LookupError::Unavailable {
                provider: name("site"),
                key: name(key),
                class
            })
        );
    }
    if permissions_apply(&site) {
        std::fs::set_permissions(&primary, std::fs::Permissions::from_mode(0o000)).assured("chmod");
        assert_eq!(
            lookup(provisioner.generate(&name("site"), &name("primary")).await),
            Some(LookupError::Unavailable {
                provider: name("site"),
                key: name("primary"),
                class: Unavailability::AccessDenied
            })
        );
        std::fs::set_permissions(&primary, std::fs::Permissions::from_mode(0o600)).assured("chmod");
    }

    for (file, contents) in [
        ("thirty-one", format!("{}\n", base64_text(&[1; 31]))),
        ("thirty-three", format!("{}\n", base64_text(&[1; 33]))),
        ("not-base64", "this is not base64 at all, !!\n".to_owned()),
    ] {
        let path = site.write(file, contents.as_bytes());
        assert_eq!(
            context(
                provisioner
                    .wrap(&path, &name("site"), &name("primary"))
                    .await
            ),
            Some(ProvisioningError::SecretFile {
                path,
                class: Unavailability::InvalidMaterial
            })
        );
    }

    let elsewhere = Provisioner::new(site.config("acme-staging", &[("site", "primary", &primary)]));
    let document = provisioner
        .generate(&name("site"), &name("primary"))
        .await
        .assured("generates");
    assert_eq!(
        context(
            elsewhere
                .rewrap(&document, &name("site"), &name("primary"))
                .await
        ),
        Some(ProvisioningError::ScopeMismatch {
            document: name("acme-prod"),
            configured: name("acme-staging"),
        })
    );
}

fn refusal_without_path(message: &str, path: &Path) -> String {
    let path_text = path.display().to_string();
    assert!(message.contains(&path_text), "{message}");
    message.replace(&path_text, "<path>")
}

#[nervix_primitives::test]
async fn a_refusal_of_a_secret_file_never_shows_its_characters() {
    let site = Site::new();
    let text = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh!=";
    for file in ["metadata.secret", "dir-33/metadata.secret"] {
        let path = site.write(file, text.as_bytes());
        let refused = super::read_secret_file(&path)
            .await
            .map(|_| ())
            .map_err(|report| format!("{report:?}{report:#}"));
        let message = refused.err().assured("an invalid character is refused");
        let without_path = refusal_without_path(&message, &path);
        assert!(without_path.contains("offset 42"), "{message}");
        assert!(!without_path.contains(text), "{message}");
        assert!(!without_path.contains('!'), "{message}");
        assert!(!without_path.contains("33"), "{message}");

        let leaked = format!("{message}: Invalid symbol 33, offset 42.");
        assert!(refusal_without_path(&leaked, &path).contains("33"));
    }
}

#[nervix_primitives::test]
async fn publishing_writes_an_owner_only_file_and_refuses_an_existing_one_unless_replacing() {
    let site = Site::new();
    let target = site.path("metadata.json");
    let output = Output::new(target.clone(), Existing::Refuse);
    output.check().await.assured("a free name passes the check");
    output.publish(b"first").await.assured("publishes");
    assert_eq!(std::fs::read(&target).assured("published"), b"first");
    let mode = std::fs::metadata(&target)
        .assured("stat")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);

    assert_eq!(
        context(output.check().await),
        Some(OutputError::Exists {
            path: target.clone()
        })
    );
    assert_eq!(
        context(output.publish(b"second").await),
        Some(OutputError::Exists {
            path: target.clone()
        })
    );
    assert_eq!(std::fs::read(&target).assured("kept"), b"first");

    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).assured("chmod");
    let replacing = Output::new(target.clone(), Existing::Replace);
    replacing
        .check()
        .await
        .assured("replacing passes the check");
    replacing.publish(b"third").await.assured("replaces");
    assert_eq!(std::fs::read(&target).assured("replaced"), b"third");
    let mode = std::fs::metadata(&target)
        .assured("stat")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);
    assert_eq!(site.entries(), ["metadata.json"]);
}

#[nervix_primitives::test]
async fn a_name_taken_after_the_check_is_never_replaced() {
    let site = Site::new();
    let target = site.path("metadata.json");
    let output = Output::new(target.clone(), Existing::Refuse);
    output.check().await.assured("a free name passes the check");
    let staged = output.stage(b"mine").await.assured("stages");
    std::fs::write(&target, b"theirs").assured("another writer takes the name");
    assert_eq!(
        context(staged.commit().await),
        Some(OutputError::Exists {
            path: target.clone()
        })
    );
    assert_eq!(std::fs::read(&target).assured("kept"), b"theirs");
    assert_eq!(site.entries(), ["metadata.json"]);
}

#[nervix_primitives::test]
async fn an_abandoned_or_failed_publication_leaves_the_previous_file_as_it_was() {
    let site = Site::new();
    let target = site.write("metadata.json", b"previous");
    let output = Output::new(target.clone(), Existing::Replace);
    let staged = output.stage(b"next").await.assured("stages");
    let entries = site.entries();
    let [staged_name, published] = entries.as_slice() else {
        panic!("one staged file beside the output: {entries:?}");
    };
    assert_eq!(published, "metadata.json");
    assert!(staged_name.starts_with(".metadata.json.") && staged_name.ends_with(".staged"));
    let staged_path = site.path(staged_name);
    let mode = std::fs::metadata(&staged_path)
        .assured("stat")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);
    assert_eq!(std::fs::read(&staged_path).assured("staged"), b"next");
    drop(staged);
    assert!(!staged_path.exists());
    assert_eq!(std::fs::read(&target).assured("kept"), b"previous");
    assert_eq!(site.entries(), ["metadata.json"]);

    if permissions_apply(&site) {
        std::fs::set_permissions(
            site.directory.path(),
            std::fs::Permissions::from_mode(0o500),
        )
        .assured("chmod");
        let refused = context(output.publish(b"next").await);
        std::fs::set_permissions(
            site.directory.path(),
            std::fs::Permissions::from_mode(0o700),
        )
        .assured("chmod");
        assert_eq!(
            refused,
            Some(OutputError::Stage {
                directory: site.directory.path().to_path_buf()
            })
        );
        assert_eq!(std::fs::read(&target).assured("kept"), b"previous");
        assert_eq!(site.entries(), ["metadata.json"]);
    }
}

#[nervix_primitives::test]
async fn an_output_without_a_directory_or_a_file_name_is_refused_before_anything_is_written() {
    let site = Site::new();
    let missing = site.path("absent").join("metadata.json");
    assert_eq!(
        context(Output::new(missing, Existing::Refuse).check().await),
        Some(OutputError::MissingDirectory {
            directory: site.path("absent")
        })
    );
    let directory = site.path("directory");
    std::fs::create_dir(&directory).assured("mkdir");
    assert_eq!(
        context(
            Output::new(directory.clone(), Existing::Replace)
                .check()
                .await
        ),
        Some(OutputError::NotAFile { path: directory })
    );
    assert_eq!(site.entries(), ["directory"]);
}

#[test]
fn an_association_encodes_its_scope_and_every_field_of_its_authority() {
    let association = Association::new(name("acme-prod"), local_record("site", "primary"));
    let mut expected = vec![9];
    expected.extend_from_slice(b"acme-prod");
    expected.push(1);
    expected.push(4);
    expected.extend_from_slice(b"site");
    expected.push(7);
    expected.extend_from_slice(b"primary");
    expected.push(1);
    assert_eq!(association.encoded(), expected);
    assert_eq!(
        local_record("site", "primary").to_string(),
        r#"key "primary" of local provider "site""#
    );
}

#[nervix_primitives::test]
async fn an_unreachable_authority_refuses_each_operation_with_its_class() {
    let unreachable = Controlled::new(1, Defect::Unreachable);
    let refused = WrappedMetadata::generate(name("acme-prod"), &unreachable).await;
    let Err(report) = refused else {
        panic!("an unreachable authority generates nothing");
    };
    assert_eq!(
        report.current_context(),
        &ProvisioningError::Generate {
            authority: local_record("site", "primary")
        }
    );
    assert_eq!(
        report.downcast_ref::<AuthorityError>().copied(),
        Some(AuthorityError::Unavailable {
            class: Unavailability::SourceUnreachable
        })
    );
    let wrapped = WrappedMetadata::wrap(name("acme-prod"), &secret(5), &unreachable).await;
    assert_eq!(
        context(wrapped),
        Some(ProvisioningError::Wrap {
            authority: local_record("site", "primary")
        })
    );
    let document = generated("acme-prod", &local("site", "primary", 1)).await;
    assert_eq!(
        context(document.open(&unreachable).await),
        Some(ProvisioningError::Open {
            authority: local_record("site", "primary")
        })
    );
}

#[nervix_primitives::test]
async fn each_malformed_secret_text_is_described_without_its_characters() {
    let site = Site::new();
    for (text, description) in [
        ("AAAAA", "5 base64 symbols, a length no base64 text has"),
        (
            "AB==",
            "a last symbol at offset 1 that no whole number of bytes encodes to",
        ),
        ("AA", "padding other than standard base64's"),
        (
            "AAAA*AAA",
            "a character outside standard base64 at offset 4",
        ),
    ] {
        let path = site.write("metadata.secret", text.as_bytes());
        let refused = super::read_secret_file(&path)
            .await
            .map(|_| ())
            .map_err(|report| format!("{report:?}{report:#}"));
        let message = refused.err().assured("malformed text is refused");
        assert!(message.contains(description), "{text}: {message}");
        assert!(!message.contains("Invalid"), "{text}: {message}");
    }
    let inline = crate::document::SecretSource::Base64(zeroize::Zeroizing::new("A".repeat(80)));
    let refused = crate::secrets::resolve(inline)
        .await
        .map(|_| ())
        .map_err(|report| format!("{report:?}"));
    let message = refused
        .err()
        .assured("an oversized inline secret is refused");
    assert!(
        message.contains("more than the base64 of 32 bytes"),
        "{message}"
    );
}

#[test]
fn a_configuration_refuses_an_invalid_provider_or_key_name_and_says_where() {
    let refused = |text: &str| context(ProvidersConfig::parse(text.as_bytes(), &LIMITS));
    let provider = refused(
        r#"{"scope": "s", "providers": {"": {"kind": "local", "keys": {"k": {"secret": {"env": "E"}}}}}}"#,
    );
    assert_eq!(
        provider,
        Some(ProvidersConfigError::InvalidName {
            location: ConfigLocation::Provider {
                name: String::new()
            }
        })
    );
    let key = refused(
        r#"{"scope": "s", "providers": {"p": {"kind": "local", "keys": {"tab\tkey": {"secret": {"env": "E"}}}}}}"#,
    );
    let expected = ProvidersConfigError::InvalidName {
        location: ConfigLocation::Key {
            provider: "p".to_owned(),
            key: "tab\tkey".to_owned(),
        },
    };
    assert_eq!(key, Some(expected.clone()));
    assert_eq!(
        expected.to_string(),
        r#"the key "tab\tkey" of provider "p" has an invalid name"#
    );
    assert_eq!(
        ProvidersConfigError::NoKeys {
            kind: AuthorityKind::Local,
            location: ConfigLocation::Provider {
                name: "p".to_owned()
            }
        }
        .to_string(),
        r#"the local provider "p" declares no keys"#
    );
    assert_eq!(
        ProvidersConfigError::InvalidName {
            location: ConfigLocation::Scope
        }
        .to_string(),
        "the scope has an invalid name"
    );
}
