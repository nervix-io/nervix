//! Owner tests of the Google Cloud KMS authority's parts that need no service: resource names, the
//! declaration, key lookup, the checks of every answer, what each refusal means, the bounded
//! attempts, and the documents a Cloud KMS key wraps.

use std::{num::NonZeroU32, time::Duration};

use error_stack::Report;
use googleapis_tonic_google_cloud_kms_v1::google::cloud::kms::v1::{
    DecryptResponse, EncryptResponse, ProtectionLevel,
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::secret::SecretBytes;
use nervix_primitives::sync::atomic::{AtomicU32, Ordering};
use tonic::{Code, Status};

use super::{
    answer::{self, AnswerFault, Field},
    declaration::{Bounds, Credentials, Member, TokenSource},
    names::{CryptoKeyName, Part, ProjectId, ResourceNameError},
    service::{self, Failed, KmsError, Operation},
};
use crate::{
    DocumentLimits,
    names::Name,
    provider::Unavailability,
    provisioning::{
        authority::AuthorityError,
        config::{
            ConfigLocation, LookupError, ProviderDeclaration, ProvidersConfig, ProvidersConfigError,
        },
        outward::Outward,
        wrapped::{
            Association, AuthorityKind, AuthorityRecord, Binding, GoogleAlgorithm, KeyVersion,
            WrappedMetadata, WrappedMetadataError, WrappedSecret,
        },
    },
};

const KEY: &str =
    "projects/acme-prod/locations/europe-west3/keyRings/production/cryptoKeys/ledger-b9";

const LIMITS: DocumentLimits = DocumentLimits {
    max_document_bytes: 16 * 1024 * 1024,
    max_entries: 100_000,
};

fn name(text: &str) -> Name {
    Name::new(text).assured("the test's names follow the name rule")
}

fn key() -> CryptoKeyName {
    CryptoKeyName::new(name(KEY)).assured("a full CryptoKey resource name")
}

fn refusal<T>(result: error_stack::Result<T, ResourceNameError>) -> Option<ResourceNameError> {
    match result {
        Ok(_) => None,
        Err(report) => Some(*report.current_context()),
    }
}

#[test]
fn a_cryptokey_is_named_by_its_full_resource_name_only() {
    let key = key();
    assert_eq!(key.as_str(), KEY);
    assert_eq!(key.project().as_str(), "acme-prod");
    for text in [
        "projects/acme-prod/locations/global/keyRings/r/cryptoKeys/k",
        "projects/123456789012/locations/us/keyRings/ring_1/cryptoKeys/KEY-2",
    ] {
        let read = CryptoKeyName::new(name(text)).map(|key| key.as_str().to_owned());
        if text.starts_with("projects/123456789012") {
            // A project number is not a project ID, which is what the provider names.
            assert_eq!(
                refusal(CryptoKeyName::new(name(text))),
                Some(ResourceNameError::Identifier {
                    part: Part::Project
                })
            );
        } else {
            assert_eq!(read.ok().as_deref(), Some(text));
        }
    }
    let not_a_key = [
        "ledger-b9",
        "keyRings/production/cryptoKeys/ledger-b9",
        "/projects/acme-prod/locations/europe-west3/keyRings/production/cryptoKeys/ledger-b9",
        "projects/acme-prod/locations/europe-west3/keyRings/production/cryptoKeys/ledger-b9/",
        "projects/acme-prod/locations/europe-west3/keyRings/production/cryptoKeys/ledger-b9/cryptoKeyVersions/1",
        "projects/acme-prod/locations/europe-west3/keyrings/production/cryptoKeys/ledger-b9",
        "projects/acme-prod/locations/europe-west3/keyRings/production/../cryptoKeys/ledger-b9",
        "projects/acme-prod/locations/europe-west3/keyRings/production/cryptoKeys/ledger-b9?x=1",
        "projects/acme-prod/locations/europe-west3/keyRings/production/cryptoKeys/ledger-b9#k",
        "https://cloudkms.googleapis.com/v1/projects/acme-prod/locations/europe-west3/keyRings/production/cryptoKeys/ledger-b9",
        "//projects/acme-prod/locations/europe-west3/keyRings/production/cryptoKeys/ledger-b9",
    ];
    for text in not_a_key {
        assert_eq!(
            refusal(CryptoKeyName::new(name(text))),
            Some(ResourceNameError::NotACryptoKey),
            "{text}"
        );
    }
    let bad_identifiers = [
        (
            "projects/Acme/locations/europe-west3/keyRings/production/cryptoKeys/ledger-b9",
            Part::Project,
        ),
        (
            "projects/acme-prod/locations/Europe/keyRings/production/cryptoKeys/ledger-b9",
            Part::Location,
        ),
        (
            "projects/acme-prod/locations/europe-west3/keyRings/prod.ring/cryptoKeys/ledger-b9",
            Part::KeyRing,
        ),
        (
            "projects/acme-prod/locations/europe-west3/keyRings/production/cryptoKeys/ledger%20b9",
            Part::CryptoKey,
        ),
    ];
    for (text, part) in bad_identifiers {
        let refused = refusal(CryptoKeyName::new(name(text)));
        assert!(
            refused == Some(ResourceNameError::Identifier { part })
                || refused == Some(ResourceNameError::NotACryptoKey),
            "{text}: {refused:?}"
        );
    }
    let long_id = "k".repeat(64);
    let long = format!("projects/acme-prod/locations/global/keyRings/r/cryptoKeys/{long_id}");
    assert_eq!(
        refusal(CryptoKeyName::new(name(&long))),
        Some(ResourceNameError::Identifier {
            part: Part::CryptoKey
        })
    );
}

#[test]
fn a_version_is_one_of_its_keys_versions_named_by_a_positive_number() {
    let key = key();
    let version = key
        .version(&format!("{KEY}/cryptoKeyVersions/3"))
        .assured("a version of the key");
    assert_eq!(version.as_str(), format!("{KEY}/cryptoKeyVersions/3"));
    let longest = format!("{KEY}/cryptoKeyVersions/{}", "9".repeat(20));
    assert!(key.version(&longest).is_ok());
    let foreign = [
        format!("{KEY}-2/cryptoKeyVersions/3"),
        "projects/other/locations/europe-west3/keyRings/production/cryptoKeys/ledger-b9/\
         cryptoKeyVersions/3"
            .to_owned(),
        format!("{KEY}/versions/3"),
        format!("{KEY}/cryptoKeyVersions"),
        KEY.to_owned(),
        format!("{KEY}/cryptoKeyVersions/3/extra"),
    ];
    for text in foreign {
        assert_eq!(
            refusal(key.version(&text)),
            Some(ResourceNameError::NotAVersion),
            "{text}"
        );
    }
    for id in ["0", "03", "-1", "1a", &"9".repeat(21)] {
        assert_eq!(
            refusal(key.version(&format!("{KEY}/cryptoKeyVersions/{id}"))),
            Some(ResourceNameError::Identifier {
                part: Part::Version
            }),
            "{id}"
        );
    }
}

#[test]
fn a_project_id_follows_googles_rule() {
    for valid in ["acme-prod", "a12345", "abcdefghijklmnopqrstuvwxyz0123"] {
        assert!(ProjectId::new(valid).is_ok(), "{valid}");
    }
    for invalid in [
        "acme",
        "Acme-prod",
        "1acme-prod",
        "acme-prod-",
        "acme_prod",
        "",
        &"a".repeat(31),
    ] {
        assert_eq!(
            refusal(ProjectId::new(invalid)),
            Some(ResourceNameError::Identifier {
                part: Part::Project
            }),
            "{invalid}"
        );
    }
}

fn providers(google: &serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "scope": "acme-prod",
        "providers": {"analytics-google": google}
    })
}

fn declaration() -> serde_json::Value {
    serde_json::json!({
        "kind": "google_cloud_kms",
        "endpoint": "https://cloudkms.googleapis.com",
        "project": "acme-prod",
        "credentials": {"metadata": {}},
        "timeout_ms": 30_000,
        "attempts": 3,
        "retry_delay_ms": 1_000
    })
}

fn parsed(value: &serde_json::Value) -> error_stack::Result<ProvidersConfig, ProvidersConfigError> {
    let bytes = serde_json::to_vec(value).assured("a JSON value serializes");
    ProvidersConfig::parse(&bytes, &LIMITS)
}

#[test]
fn a_google_cloud_kms_provider_declares_its_endpoint_project_credentials_and_bounds() {
    let config = parsed(&providers(&declaration())).assured("a valid declaration");
    let declared = config
        .providers()
        .get(&name("analytics-google"))
        .verified("the provider was declared");
    let ProviderDeclaration::GoogleCloudKms(declared) = declared else {
        panic!("a Google Cloud KMS provider");
    };
    assert_eq!(
        declared.endpoint().as_str(),
        "https://cloudkms.googleapis.com/"
    );
    assert_eq!(declared.project().as_str(), "acme-prod");
    assert_eq!(
        declared.credentials(),
        &Credentials::Metadata {
            token_url: url::Url::parse(
                "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"
            )
            .assured("the documented endpoint")
        }
    );
    assert_eq!(declared.ca_file(), None);
    assert_eq!(
        declared.bounds(),
        Bounds {
            timeout: Duration::from_secs(30),
            attempts: NonZeroU32::new(3).verified("three"),
            retry_delay: Duration::from_secs(1),
        }
    );

    let mut other = declaration();
    other["credentials"] = serde_json::json!({"access_token": {"file": "/run/secrets/kms-token"}});
    other["ca_file"] = serde_json::json!("/etc/nervix/kms-ca.pem");
    other["endpoint"] = serde_json::json!("https://kms.internal.example:8443");
    let config = parsed(&providers(&other)).assured("a valid declaration");
    let Some(ProviderDeclaration::GoogleCloudKms(declared)) =
        config.providers().get(&name("analytics-google"))
    else {
        panic!("a Google Cloud KMS provider");
    };
    assert_eq!(
        declared.credentials(),
        &Credentials::AccessToken(TokenSource::File("/run/secrets/kms-token".into()))
    );
    assert_eq!(declared.endpoint().port(), Some(8443));
    assert_eq!(
        declared.ca_file().map(|path| path.display().to_string()),
        Some("/etc/nervix/kms-ca.pem".to_owned())
    );

    let mut metadata = declaration();
    metadata["credentials"] =
        serde_json::json!({"metadata": {"endpoint": "http://127.0.0.1:8970"}});
    let config = parsed(&providers(&metadata)).assured("a valid declaration");
    let Some(ProviderDeclaration::GoogleCloudKms(declared)) =
        config.providers().get(&name("analytics-google"))
    else {
        panic!("a Google Cloud KMS provider");
    };
    assert_eq!(
        declared.credentials(),
        &Credentials::Metadata {
            token_url: url::Url::parse(
                "http://127.0.0.1:8970/computeMetadata/v1/instance/service-accounts/default/token"
            )
            .assured("a metadata server's token endpoint")
        }
    );
}

#[test]
fn an_invalid_google_cloud_kms_declaration_is_refused_naming_its_provider() {
    let changes: [(&str, serde_json::Value); 11] = [
        (
            "endpoint",
            serde_json::json!("http://cloudkms.googleapis.com"),
        ),
        (
            "endpoint",
            serde_json::json!("https://cloudkms.googleapis.com/v1"),
        ),
        (
            "endpoint",
            serde_json::json!("https://user@cloudkms.googleapis.com"),
        ),
        (
            "endpoint",
            serde_json::json!("https://cloudkms.googleapis.com?x=1"),
        ),
        ("endpoint", serde_json::json!("cloudkms.googleapis.com")),
        ("project", serde_json::json!("Acme")),
        ("timeout_ms", serde_json::json!(0)),
        ("attempts", serde_json::json!(0)),
        (
            "credentials",
            serde_json::json!({"metadata": {"endpoint": "https://169.254.169.254"}}),
        ),
        (
            "credentials",
            serde_json::json!({"metadata": {"endpoint": "http://169.254.169.254/x"}}),
        ),
        (
            "credentials",
            serde_json::json!({"service_account": {"file": "/key.json"}}),
        ),
    ];
    for (member, value) in changes {
        let mut changed = declaration();
        changed[member] = value.clone();
        let refused =
            parsed(&providers(&changed)).map_err(|report| report.current_context().clone());
        let refused = refused.err();
        assert!(
            matches!(
                &refused,
                Some(ProvidersConfigError::InvalidSettings {
                    kind: AuthorityKind::GoogleCloudKms,
                    location: ConfigLocation::Provider { name },
                }) if name == "analytics-google"
            ) || matches!(&refused, Some(ProvidersConfigError::Syntax { .. })),
            "{member} = {value}: {refused:?}"
        );
    }
    for missing in [
        "endpoint",
        "project",
        "credentials",
        "timeout_ms",
        "attempts",
        "retry_delay_ms",
    ] {
        let mut changed = declaration();
        changed
            .as_object_mut()
            .verified("a declaration is an object")
            .remove(missing);
        assert!(
            matches!(
                parsed(&providers(&changed)).map_err(|report| report.current_context().clone()),
                Err(ProvidersConfigError::Syntax { .. })
            ),
            "{missing}"
        );
    }
    let mut unknown = declaration();
    unknown["region"] = serde_json::json!("europe-west3");
    assert!(matches!(
        parsed(&providers(&unknown)).map_err(|report| report.current_context().clone()),
        Err(ProvidersConfigError::Syntax { .. })
    ));
}

#[test]
fn a_declaration_refusal_names_the_member_it_concerns() {
    let mut changed = declaration();
    changed["attempts"] = serde_json::json!(0);
    let Err(report) = parsed(&providers(&changed)) else {
        panic!("zero attempts are refused");
    };
    let rendered = format!("{report:#}");
    assert!(
        rendered.contains("provider \"analytics-google\""),
        "{rendered}"
    );
    assert!(
        rendered.contains(&Member::Attempts.to_string()),
        "{rendered}"
    );
}

fn outward() -> Outward {
    Outward::new(nervix_dns::DnsConfiguration::system())
}

#[nervix_primitives::test]
async fn a_key_that_is_not_a_full_cryptokey_of_the_providers_project_is_refused_before_any_request()
{
    let config = parsed(&providers(&declaration())).assured("a valid declaration");
    let provider = name("analytics-google");
    let short = config
        .resolve_authority(&provider, &name("ledger-b9"), None, Some(&outward()))
        .await;
    assert!(matches!(
        short.map_err(|report| report.current_context().clone()),
        Err(LookupError::NotACryptoKey { .. })
    ));
    let elsewhere = config
        .resolve_authority(
            &provider,
            &name("projects/other-prod/locations/global/keyRings/r/cryptoKeys/k"),
            None,
            Some(&outward()),
        )
        .await;
    let Err(report) = elsewhere else {
        panic!("a key of another project is refused");
    };
    let LookupError::OutsideProject {
        key_project,
        project,
        ..
    } = report.current_context()
    else {
        panic!("refused as outside the project: {report:?}");
    };
    assert_eq!(key_project.as_str(), "other-prod");
    assert_eq!(project.as_str(), "acme-prod");
    assert!(format!("{report:#}").contains("belongs to project other-prod"));
}

#[test]
fn crc32c_is_the_castagnoli_checksum_cloud_kms_documents() {
    // The CRC-32C check value of "123456789", RFC 3720's iSCSI polynomial.
    assert_eq!(answer::crc32c(b"123456789"), 0xE306_9283);
    assert_eq!(answer::crc32c(b""), 0);
}

fn encrypt_answer(ciphertext: &[u8]) -> EncryptResponse {
    EncryptResponse {
        name: format!("{KEY}/cryptoKeyVersions/2"),
        ciphertext: ciphertext.to_vec(),
        ciphertext_crc32c: Some(answer::crc32c(ciphertext)),
        verified_plaintext_crc32c: true,
        verified_additional_authenticated_data_crc32c: true,
        protection_level: i32::from(ProtectionLevel::Software),
    }
}

fn encrypt_fault(answer: EncryptResponse) -> Option<AnswerFault> {
    match answer::encrypted(&key(), answer) {
        Ok(_) => None,
        Err(report) => Some(*report.current_context()),
    }
}

#[test]
fn an_encrypt_answer_is_used_only_when_every_check_holds() {
    let ciphertext = b"\x0a\x24ciphertext of a 32-byte secret";
    let used = answer::encrypted(&key(), encrypt_answer(ciphertext)).assured("a sound answer");
    assert_eq!(used.ciphertext, ciphertext);
    assert_eq!(used.version.as_str(), format!("{KEY}/cryptoKeyVersions/2"));
    for level in [ProtectionLevel::Hsm, ProtectionLevel::HsmSingleTenant] {
        let mut answer = encrypt_answer(ciphertext);
        answer.protection_level = i32::from(level);
        assert_eq!(encrypt_fault(answer), None, "{level:?}");
    }

    let mut unverified = encrypt_answer(ciphertext);
    unverified.verified_plaintext_crc32c = false;
    assert_eq!(
        encrypt_fault(unverified),
        Some(AnswerFault::Unverified {
            field: Field::Plaintext
        })
    );
    let mut unverified = encrypt_answer(ciphertext);
    unverified.verified_additional_authenticated_data_crc32c = false;
    assert_eq!(
        encrypt_fault(unverified),
        Some(AnswerFault::Unverified {
            field: Field::AdditionalAuthenticatedData
        })
    );
    let mut missing = encrypt_answer(ciphertext);
    missing.ciphertext_crc32c = None;
    assert_eq!(
        encrypt_fault(missing),
        Some(AnswerFault::MissingChecksum {
            field: Field::Ciphertext
        })
    );
    let mut damaged = encrypt_answer(ciphertext);
    if let Some(byte) = damaged.ciphertext.get_mut(3) {
        *byte ^= 0x10;
    }
    let fault = encrypt_fault(damaged);
    assert_eq!(
        fault,
        Some(AnswerFault::Damaged {
            field: Field::Ciphertext
        })
    );
    assert!(fault.is_some_and(AnswerFault::is_transient));
    let mut foreign = encrypt_answer(ciphertext);
    foreign.name = "projects/acme-prod/locations/europe-west3/keyRings/production/cryptoKeys/\
                    other/cryptoKeyVersions/2"
        .to_owned();
    assert_eq!(encrypt_fault(foreign), Some(AnswerFault::ForeignVersion));
    for level in [
        ProtectionLevel::Unspecified,
        ProtectionLevel::External,
        ProtectionLevel::ExternalVpc,
    ] {
        let mut answer = encrypt_answer(ciphertext);
        answer.protection_level = i32::from(level);
        assert_eq!(
            encrypt_fault(answer),
            Some(AnswerFault::Protection {
                level: i32::from(level)
            })
        );
    }
    assert_eq!(
        encrypt_fault(encrypt_answer(&[])),
        Some(AnswerFault::CiphertextLength { length: 0 })
    );
    let long = vec![7_u8; 8 * 1024 + 1];
    assert_eq!(
        encrypt_fault(encrypt_answer(&long)),
        Some(AnswerFault::CiphertextLength { length: long.len() })
    );
}

fn decrypt_answer(plaintext: &[u8]) -> DecryptResponse {
    DecryptResponse {
        plaintext: plaintext.to_vec(),
        plaintext_crc32c: Some(answer::crc32c(plaintext)),
        used_primary: true,
        protection_level: i32::from(ProtectionLevel::Software),
    }
}

fn decrypt_fault(answer: DecryptResponse) -> Option<AnswerFault> {
    match answer::decrypted(answer) {
        Ok(_) => None,
        Err(report) => Some(*report.current_context()),
    }
}

#[test]
fn a_decrypt_answer_is_used_only_when_its_checksum_matches_and_it_holds_a_secret() {
    let secret = [42_u8; 32];
    let opened = answer::decrypted(decrypt_answer(&secret)).assured("a sound answer");
    assert_eq!(opened.expose(), &secret);
    let mut damaged = decrypt_answer(&secret);
    if let Some(byte) = damaged.plaintext.get_mut(0) {
        *byte ^= 1;
    }
    assert_eq!(
        decrypt_fault(damaged),
        Some(AnswerFault::Damaged {
            field: Field::Plaintext
        })
    );
    let mut missing = decrypt_answer(&secret);
    missing.plaintext_crc32c = None;
    assert_eq!(
        decrypt_fault(missing),
        Some(AnswerFault::MissingChecksum {
            field: Field::Plaintext
        })
    );
    assert_eq!(
        decrypt_fault(decrypt_answer(&[1; 31])),
        Some(AnswerFault::PlaintextLength { length: 31 })
    );
}

fn final_refusal(failed: Failed) -> Option<AuthorityError> {
    match failed {
        Failed::Final(report) => Some(*report.current_context()),
        Failed::Transient { .. } => None,
    }
}

#[test]
fn each_refusal_of_the_service_means_one_thing_for_the_authority() {
    let transient = [
        Code::Unavailable,
        Code::DeadlineExceeded,
        Code::ResourceExhausted,
        Code::Internal,
        Code::Aborted,
        Code::Unknown,
        Code::Cancelled,
    ];
    for code in transient {
        for operation in [Operation::Encrypt, Operation::Decrypt] {
            assert_eq!(
                final_refusal(service::refused(Status::new(code, "x"), operation)),
                None,
                "{code:?} {operation}"
            );
        }
    }
    let unavailable = |class| Some(AuthorityError::Unavailable { class });
    let cases = [
        (
            Code::InvalidArgument,
            Operation::Decrypt,
            Some(AuthorityError::DidNotOpen),
        ),
        (
            Code::InvalidArgument,
            Operation::Encrypt,
            unavailable(Unavailability::InvalidMaterial),
        ),
        (
            Code::PermissionDenied,
            Operation::Encrypt,
            unavailable(Unavailability::AccessDenied),
        ),
        (
            Code::Unauthenticated,
            Operation::Decrypt,
            unavailable(Unavailability::AccessDenied),
        ),
        (
            Code::FailedPrecondition,
            Operation::Decrypt,
            unavailable(Unavailability::AccessDenied),
        ),
        (
            Code::NotFound,
            Operation::Encrypt,
            unavailable(Unavailability::NotConfigured),
        ),
        (
            Code::Unimplemented,
            Operation::Decrypt,
            unavailable(Unavailability::InvalidMaterial),
        ),
    ];
    for (code, operation, expected) in cases {
        assert_eq!(
            final_refusal(service::refused(Status::new(code, "x"), operation)),
            expected,
            "{code:?} {operation}"
        );
    }
    let damaged = Report::new(AnswerFault::Damaged {
        field: Field::Ciphertext,
    });
    assert_eq!(
        final_refusal(service::answer_failure(damaged, Operation::Encrypt)),
        None
    );
    let cases = [
        (
            AnswerFault::PlaintextLength { length: 31 },
            AuthorityError::DidNotOpen,
        ),
        (
            AnswerFault::Protection { level: 3 },
            AuthorityError::Unavailable {
                class: Unavailability::InvalidMaterial,
            },
        ),
        (AnswerFault::ForeignVersion, AuthorityError::Unverified),
        (
            AnswerFault::Unverified {
                field: Field::Plaintext,
            },
            AuthorityError::Unverified,
        ),
    ];
    for (fault, expected) in cases {
        assert_eq!(
            final_refusal(service::answer_failure(
                Report::new(fault),
                Operation::Decrypt
            )),
            Some(expected),
            "{fault:?}"
        );
    }
}

fn bounds(attempts: u32) -> Bounds {
    Bounds {
        timeout: Duration::from_secs(1),
        attempts: NonZeroU32::new(attempts).verified("a positive count"),
        retry_delay: Duration::ZERO,
    }
}

fn transient() -> Failed {
    service::refused(Status::unavailable("busy"), Operation::Encrypt)
}

#[nervix_primitives::test]
async fn an_operation_is_tried_again_only_while_its_failures_are_transient_and_its_attempts_last() {
    let made = AtomicU32::new(0);
    let done = service::attempts(bounds(3), Operation::Encrypt, || async {
        let attempt = made.fetch_add(1, Ordering::SeqCst);
        if attempt < 2 {
            Err(transient())
        } else {
            Ok(attempt)
        }
    })
    .await;
    assert_eq!(done.ok(), Some(2));
    assert_eq!(made.load(Ordering::SeqCst), 3);

    let made = AtomicU32::new(0);
    let exhausted = service::attempts(bounds(3), Operation::Encrypt, || async {
        made.fetch_add(1, Ordering::SeqCst);
        Err::<(), _>(transient())
    })
    .await;
    assert_eq!(made.load(Ordering::SeqCst), 3);
    let Err(report) = exhausted else {
        panic!("three transient failures exhaust three attempts");
    };
    assert_eq!(
        *report.current_context(),
        AuthorityError::Unavailable {
            class: Unavailability::SourceUnreachable
        }
    );
    assert_eq!(
        report.downcast_ref::<KmsError>(),
        Some(&KmsError::Exhausted {
            operation: Operation::Encrypt,
            attempts: 3
        })
    );

    let made = AtomicU32::new(0);
    let refused = service::attempts(bounds(5), Operation::Decrypt, || async {
        made.fetch_add(1, Ordering::SeqCst);
        Err::<(), _>(service::refused(
            Status::invalid_argument("not ours"),
            Operation::Decrypt,
        ))
    })
    .await;
    assert_eq!(
        made.load(Ordering::SeqCst),
        1,
        "a final refusal is not tried again"
    );
    assert_eq!(
        refused.map_err(|report| *report.current_context()).err(),
        Some(AuthorityError::DidNotOpen)
    );
}

fn google_record() -> AuthorityRecord {
    AuthorityRecord::GoogleCloudKms {
        provider: name("analytics-google"),
        key: key(),
        algorithm: GoogleAlgorithm::GoogleSymmetricEncryption,
    }
}

fn version(id: u32) -> KeyVersion {
    key()
        .version(&format!("{KEY}/cryptoKeyVersions/{id}"))
        .assured("a version of the key")
}

fn google_document(secret: &SecretBytes<32>, version: KeyVersion) -> WrappedMetadata {
    let association = Association::new(name("acme-prod"), google_record());
    let wrapped = WrappedSecret::with_version(b"opaque ciphertext".to_vec(), version)
        .assured("within the bound");
    let binding = Binding::derive(secret, &association, wrapped.version());
    WrappedMetadata::new(association, wrapped, binding)
}

#[test]
fn a_cloud_kms_document_names_its_key_and_the_version_that_wrapped_it_and_binds_both() {
    let secret = SecretBytes::<32>::random();
    let document = google_document(&secret, version(2));
    let encoded = document.encode();
    let value: serde_json::Value = serde_json::from_slice(&encoded).assured("JSON");
    assert_eq!(value["authority"]["kind"], "google_cloud_kms");
    assert_eq!(value["authority"]["key"], KEY);
    assert_eq!(
        value["authority"]["algorithm"],
        "google-symmetric-encryption"
    );
    assert_eq!(value["version"], format!("{KEY}/cryptoKeyVersions/2"));
    let decoded = WrappedMetadata::parse(&encoded).assured("a valid document");
    assert_eq!(decoded, document);
    assert!(
        decoded
            .binding()
            .binds(&secret, decoded.association(), decoded.wrapped().version())
    );
    assert!(
        !decoded
            .binding()
            .binds(&secret, decoded.association(), Some(&version(3))),
        "the binding covers the version"
    );
    assert!(
        !decoded
            .binding()
            .binds(&secret, decoded.association(), None),
        "the binding covers the version's presence"
    );
}

fn document_refusal(value: &serde_json::Value) -> Option<WrappedMetadataError> {
    let bytes = serde_json::to_vec(value).assured("serializes");
    match WrappedMetadata::parse(&bytes) {
        Ok(_) => None,
        Err(report) => Some(report.current_context().clone()),
    }
}

#[test]
fn a_document_names_a_version_exactly_when_its_kind_reports_one() {
    let secret = SecretBytes::<32>::random();
    let document = google_document(&secret, version(2));
    let value: serde_json::Value = serde_json::from_slice(&document.encode()).assured("JSON");

    let mut missing = value.clone();
    missing
        .as_object_mut()
        .verified("an object")
        .remove("version");
    assert!(matches!(
        document_refusal(&missing),
        Some(WrappedMetadataError::MissingVersion { .. })
    ));

    let mut foreign = value.clone();
    foreign["version"] = serde_json::json!(
        "projects/acme-prod/locations/europe-west3/keyRings/production/cryptoKeys/other/\
         cryptoKeyVersions/2"
    );
    assert!(matches!(
        document_refusal(&foreign),
        Some(WrappedMetadataError::InvalidResource { .. })
    ));

    let mut short_key = value.clone();
    short_key["authority"]["key"] = serde_json::json!("ledger-b9");
    assert!(matches!(
        document_refusal(&short_key),
        Some(WrappedMetadataError::InvalidResource { .. })
    ));

    let mut local = value.clone();
    local["authority"]["kind"] = serde_json::json!("local");
    local["authority"]["algorithm"] = serde_json::json!("aes-256-kw");
    local["authority"]["key"] = serde_json::json!("primary");
    assert!(matches!(
        document_refusal(&local),
        Some(WrappedMetadataError::UnexpectedVersion { .. })
    ));
}

#[test]
fn a_document_of_another_kind_carrying_azure_key_vault_members_is_refused() {
    let secret = SecretBytes::<32>::random();
    let document = google_document(&secret, version(2));
    let value: serde_json::Value = serde_json::from_slice(&document.encode()).assured("JSON");
    let azure_members = [
        (
            "tenant",
            serde_json::json!("b006cc57-2052-4c09-8d66-63d271fe7703"),
        ),
        (
            "kid",
            serde_json::json!("https://vault.example.test/keys/metadata/0123456789abcdef"),
        ),
    ];
    for (member, written) in &azure_members {
        let mut google = value.clone();
        google["authority"][member] = written.clone();
        assert_eq!(
            document_refusal(&google),
            Some(WrappedMetadataError::ForeignMember {
                kind: AuthorityKind::GoogleCloudKms
            }),
            "a Cloud KMS document with {member}"
        );

        let mut local = value.clone();
        local
            .as_object_mut()
            .verified("an object")
            .remove("version");
        local["authority"]["kind"] = serde_json::json!("local");
        local["authority"]["algorithm"] = serde_json::json!("aes-256-kw");
        local["authority"]["key"] = serde_json::json!("primary");
        local["authority"][member] = written.clone();
        assert_eq!(
            document_refusal(&local),
            Some(WrappedMetadataError::ForeignMember {
                kind: AuthorityKind::Local
            }),
            "a local document with {member}"
        );
    }
}
