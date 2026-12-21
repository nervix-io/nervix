//! The AWS KMS authority's owner tests: the provider declaration and its refusals, the record in the
//! wrapped document, the checks of every answer, the class of every failure, the encryption context,
//! the CA trust, and the authority against the AWS KMS emulator: the conformance suite, a key
//! declared by an alias that moves, pinning to a recorded key, and the account and state checks.

use std::collections::BTreeMap;

use aws_credential_types::provider::error::CredentialsError;
use aws_sdk_kms::{
    Client,
    config::{BehaviorVersion, Credentials, Region, retry::RetryConfig},
    error::{ConnectorError, ErrorMetadata, SdkError},
    operation::decrypt::DecryptError,
    primitives::Blob,
    types::{KeyManagerType, KeySpec, KeyState, KeyUsageType},
};
use base64::Engine as _;
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_test_environment::{
    AWS_KMS_ACCOUNT, AWS_KMS_ENDPOINT, ContainerMode, DependencyEnvironment,
};

use super::{
    AwsKmsAuthority, CONTEXT_MEMBER,
    answer::{self, DescribedKey},
    client::{ClientError, ca_trust},
    declaration::{AwsAccount, AwsKeyId, AwsKmsMember, AwsKmsProvider, AwsRegion, AwsTrust},
    encryption_context,
    failure::{AnswerProblem, KmsCode, KmsFailure, KmsRequest, Outcome, ServiceCode, Unanswered},
};
use crate::{
    DocumentLimits, Name, Unavailability,
    provisioning::{
        authority::{AuthorityError, WrappingAuthority},
        config::{ConfigLocation, ProviderDeclaration, ProvidersConfig, ProvidersConfigError},
        conformance::{self, Fixture},
        wrapped::{
            Association, AuthorityKind, AuthorityRecord, AwsKmsAlgorithm, Binding, KeyArn,
            WrappedMetadata, WrappedMetadataError, WrappedSecret,
        },
    },
};

const LIMITS: DocumentLimits = DocumentLimits {
    max_document_bytes: 1 << 20,
    max_entries: 1000,
};

const ARN: &str = "arn:aws:kms:eu-central-1:123456789012:key/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";

fn name(text: &str) -> Name {
    Name::new(text).assured("test names follow the name rule")
}

fn key_arn(text: &str) -> KeyArn {
    KeyArn::new(text).assured("test ARNs are valid key ARNs")
}

fn aws_record(provider: &str, key: &str, arn: &str) -> AuthorityRecord {
    AuthorityRecord::AwsKms {
        provider: name(provider),
        key: name(key),
        key_arn: key_arn(arn),
        algorithm: AwsKmsAlgorithm::SymmetricDefault,
    }
}

fn context<T, C: error_stack::Context + Clone>(result: error_stack::Result<T, C>) -> Option<C> {
    match result {
        Ok(_) => None,
        Err(report) => Some(report.current_context().clone()),
    }
}

fn parse(text: &str) -> Option<ProvidersConfigError> {
    context(ProvidersConfig::parse(text.as_bytes(), &LIMITS))
}

#[test]
fn an_aws_kms_declaration_reads_back_every_member() {
    let text = r#"{"scope": "acme-prod", "providers": {"finance": {
        "kind": "aws_kms",
        "region": "eu-central-1",
        "account": "123456789012",
        "profile": "provisioning",
        "endpoint": "https://kms-fips.eu-central-1.amazonaws.com:443",
        "trust": {"ca_file": "/etc/nervix/aws-ca.pem"},
        "timeout_ms": 2500,
        "keys": {
            "billing": {"key_id": "alias/billing-metadata"},
            "billing-2026": {"key_id": "arn:aws:kms:eu-central-1:123456789012:key/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"}
        }
    }}}"#;
    let config = ProvidersConfig::parse(text.as_bytes(), &LIMITS).assured("a valid declaration");
    let Some(ProviderDeclaration::AwsKms(declared)) = config.providers().get(&name("finance"))
    else {
        panic!("the provider is an AWS KMS provider");
    };
    assert_eq!(declared.region().as_str(), "eu-central-1");
    assert_eq!(declared.account().as_str(), "123456789012");
    assert_eq!(declared.profile(), Some(&name("provisioning")));
    assert_eq!(
        declared.endpoint().map(ToString::to_string).as_deref(),
        Some("https://kms-fips.eu-central-1.amazonaws.com")
    );
    assert_eq!(
        declared.trust(),
        &AwsTrust::CaFile("/etc/nervix/aws-ca.pem".into())
    );
    assert_eq!(
        declared.timeout(),
        Some(std::time::Duration::from_millis(2500))
    );
    assert_eq!(declared.keys().len(), 2);
    assert_eq!(
        declared.keys().get(&name("billing")).map(AwsKeyId::as_str),
        Some("alias/billing-metadata")
    );

    let minimal = r#"{"scope": "s", "providers": {"p": {"kind": "aws_kms", "region": "us-east-1",
        "account": "000000000000", "keys": {"k": {"key_id": "1234abcd-12ab-34cd-56ef-1234567890ab"}}}}}"#;
    let config =
        ProvidersConfig::parse(minimal.as_bytes(), &LIMITS).assured("a minimal declaration");
    let Some(ProviderDeclaration::AwsKms(declared)) = config.providers().get(&name("p")) else {
        panic!("the provider is an AWS KMS provider");
    };
    assert_eq!(declared.profile(), None);
    assert_eq!(declared.endpoint(), None);
    assert_eq!(declared.trust(), &AwsTrust::Platform);
    assert_eq!(declared.timeout(), None);
}

#[test]
fn an_aws_kms_declaration_refuses_each_invalid_member_by_name() {
    let declaration = |members: &str| {
        format!(r#"{{"scope": "s", "providers": {{"p": {{"kind": "aws_kms", {members}}}}}}}"#)
    };
    let valid =
        r#""region": "us-east-1", "account": "123456789012", "keys": {"k": {"key_id": "alias/m"}}"#;
    let provider = ConfigLocation::Provider {
        name: "p".to_owned(),
    };
    let cases = [
        (
            r#""region": "US-EAST-1", "account": "123456789012", "keys": {"k": {"key_id": "alias/m"}}"#,
            AwsKmsMember::Region,
        ),
        (
            r#""region": "", "account": "123456789012", "keys": {"k": {"key_id": "alias/m"}}"#,
            AwsKmsMember::Region,
        ),
        (
            r#""region": "us-east-1-", "account": "123456789012", "keys": {"k": {"key_id": "alias/m"}}"#,
            AwsKmsMember::Region,
        ),
        (
            r#""region": "us-east-1", "account": "12345678901", "keys": {"k": {"key_id": "alias/m"}}"#,
            AwsKmsMember::Account,
        ),
        (
            r#""region": "us-east-1", "account": "12345678901x", "keys": {"k": {"key_id": "alias/m"}}"#,
            AwsKmsMember::Account,
        ),
        (
            r#""region": "us-east-1", "account": "123456789012", "profile": "", "keys": {"k": {"key_id": "alias/m"}}"#,
            AwsKmsMember::Profile,
        ),
        (
            r#""region": "us-east-1", "account": "123456789012", "endpoint": "http://kms.example.test", "keys": {"k": {"key_id": "alias/m"}}"#,
            AwsKmsMember::Endpoint,
        ),
        (
            r#""region": "us-east-1", "account": "123456789012", "endpoint": "https://kms.example.test/path", "keys": {"k": {"key_id": "alias/m"}}"#,
            AwsKmsMember::Endpoint,
        ),
        (
            r#""region": "us-east-1", "account": "123456789012", "endpoint": "https://user@kms.example.test", "keys": {"k": {"key_id": "alias/m"}}"#,
            AwsKmsMember::Endpoint,
        ),
        (
            r#""region": "us-east-1", "account": "123456789012", "endpoint": "kms.example.test", "keys": {"k": {"key_id": "alias/m"}}"#,
            AwsKmsMember::Endpoint,
        ),
        (
            r#""region": "us-east-1", "account": "123456789012", "trust": {"ca_file": ""}, "keys": {"k": {"key_id": "alias/m"}}"#,
            AwsKmsMember::Trust,
        ),
        (
            r#""region": "us-east-1", "account": "123456789012", "timeout_ms": 0, "keys": {"k": {"key_id": "alias/m"}}"#,
            AwsKmsMember::TimeoutMs,
        ),
    ];
    for (members, member) in cases {
        let text = declaration(members);
        assert_eq!(
            parse(&text),
            Some(ProvidersConfigError::InvalidMember {
                kind: AuthorityKind::AwsKms,
                location: provider.clone(),
                member,
            }),
            "{text}"
        );
    }
    let text = declaration(
        r#""region": "us-east-1", "account": "123456789012", "keys": {"k": {"key_id": "alias/with space"}}"#,
    );
    assert_eq!(
        parse(&text),
        Some(ProvidersConfigError::InvalidMember {
            kind: AuthorityKind::AwsKms,
            location: ConfigLocation::Key {
                provider: "p".to_owned(),
                key: "k".to_owned(),
            },
            member: AwsKmsMember::KeyId,
        })
    );
    assert_eq!(
        parse(&declaration(
            r#""region": "us-east-1", "account": "123456789012", "keys": {}"#
        )),
        Some(ProvidersConfigError::NoKeys {
            kind: AuthorityKind::AwsKms,
            location: provider.clone(),
        })
    );
    for shape in [
        r#""region": "us-east-1", "account": "123456789012", "address": "x", "keys": {"k": {"key_id": "alias/m"}}"#,
        r#""region": "us-east-1", "keys": {"k": {"key_id": "alias/m"}}"#,
        r#""region": "us-east-1", "account": "123456789012", "keys": {"k": {"secret": {"env": "E"}}}"#,
        r#""region": "us-east-1", "account": "123456789012", "timeout_ms": -1, "keys": {"k": {"key_id": "alias/m"}}"#,
    ] {
        let text = declaration(shape);
        assert!(
            matches!(parse(&text), Some(ProvidersConfigError::Syntax { .. })),
            "{text}"
        );
    }
    assert!(parse(&declaration(valid)).is_none());
    assert_eq!(
        ProvidersConfigError::InvalidMember {
            kind: AuthorityKind::AwsKms,
            location: provider,
            member: AwsKmsMember::Endpoint,
        }
        .to_string(),
        r#"the aws_kms provider "p" has an invalid endpoint"#
    );
}

#[test]
fn a_local_provider_keeps_refusing_aws_kms_members() {
    let text = r#"{"scope": "s", "providers": {"p": {"kind": "local", "region": "us-east-1",
        "keys": {"k": {"secret": {"env": "E"}}}}}}"#;
    assert!(matches!(
        parse(text),
        Some(ProvidersConfigError::Syntax { .. })
    ));
}

#[test]
fn an_aws_kms_document_records_its_key_arn_and_reads_back_exactly() {
    let association = Association::new(name("acme-prod"), aws_record("finance", "billing", ARN));
    let document = WrappedMetadata::new(
        association,
        WrappedSecret::new(vec![7; 184]).assured("a wrapped secret within its bound"),
        Binding::from_bytes([9; 32]),
    );
    let encoded = document.encode();
    let json: serde_json::Value = serde_json::from_slice(&encoded).assured("the document is JSON");
    assert_eq!(
        json["authority"],
        serde_json::json!({
            "kind": "aws_kms",
            "provider": "finance",
            "key": "billing",
            "key_arn": ARN,
            "algorithm": "symmetric-default",
        })
    );
    assert_eq!(
        WrappedMetadata::parse(&encoded).map_err(|report| report.current_context().clone()),
        Ok(document.clone())
    );
    assert_eq!(
        document.association().authority().to_string(),
        r#"key "billing" of aws_kms provider "finance""#
    );

    let edited = |edit: &dyn Fn(&mut serde_json::Value)| {
        let mut json = json.clone();
        edit(&mut json);
        context(WrappedMetadata::parse(
            &serde_json::to_vec(&json).assured("serializes"),
        ))
    };
    assert_eq!(
        edited(&|json| json["authority"]["key_arn"] = serde_json::json!("arn with spaces")),
        Some(WrappedMetadataError::InvalidAwsKmsAuthority)
    );
    assert_eq!(
        edited(&|json| json["authority"]["key_arn"] = serde_json::json!("")),
        Some(WrappedMetadataError::InvalidAwsKmsAuthority)
    );
    assert_eq!(
        edited(&|json| json["authority"]["algorithm"] = serde_json::json!("rsaes-oaep-sha-256")),
        Some(WrappedMetadataError::UnsupportedAlgorithm {
            kind: AuthorityKind::AwsKms,
            algorithm: "rsaes-oaep-sha-256".to_owned(),
        })
    );
    let without_arn = edited(&|json| {
        json["authority"]
            .as_object_mut()
            .verified("the authority is an object")
            .remove("key_arn");
    });
    let local_with_arn = edited(&|json| {
        json["authority"]["kind"] = serde_json::json!("local");
        json["authority"]["algorithm"] = serde_json::json!("aes-256-kw");
    });
    let with_tenant = edited(&|json| {
        json["authority"]["tenant"] = serde_json::json!("cdf37f86-f193-4da3-9a9d-24ea52da81c0");
    });
    assert_eq!(
        without_arn,
        Some(WrappedMetadataError::InvalidAwsKmsAuthority)
    );
    assert_eq!(
        local_with_arn,
        Some(WrappedMetadataError::ForeignMember {
            kind: AuthorityKind::Local
        })
    );
    assert_eq!(
        with_tenant,
        Some(WrappedMetadataError::ForeignMember {
            kind: AuthorityKind::AwsKms
        })
    );
    assert!(matches!(
        edited(&|json| json["authority"]["region"] = serde_json::json!("x")),
        Some(WrappedMetadataError::Syntax { .. })
    ));
    assert_eq!(
        edited(&|json| json["authority"]["kind"] = serde_json::json!("pkcs11")),
        Some(WrappedMetadataError::UnsupportedKind {
            kind: "pkcs11".to_owned()
        })
    );
    assert_eq!(
        edited(&|json| {
            json["authority"]["kind"] = serde_json::json!("vault");
            json["authority"]["mount"] = serde_json::json!("transit");
            json["authority"]["algorithm"] = serde_json::json!("aes256-gcm96");
        }),
        Some(WrappedMetadataError::ForeignMember {
            kind: AuthorityKind::Vault,
        })
    );
}

#[test]
fn a_key_arn_is_bounded_and_written_in_arn_characters() {
    assert!(KeyArn::new(ARN).is_ok());
    assert!(KeyArn::new(&"a".repeat(256)).is_ok());
    for refused in [
        "",
        "arn:aws:kms:eu-central-1:1:key/a b",
        "arn\"",
        "arn\\x",
        "ärn",
    ] {
        assert!(KeyArn::new(refused).is_err(), "{refused:?}");
    }
    assert!(KeyArn::new(&"a".repeat(257)).is_err());
}

#[test]
fn the_record_encoding_carries_the_key_arn_with_its_length() {
    let first = Association::new(name("s"), aws_record("p", "k", ARN)).encoded();
    let other = Association::new(
        name("s"),
        aws_record("p", "k", "arn:aws:kms:eu-central-1:123456789012:key/other"),
    )
    .encoded();
    assert_ne!(first, other);
    let mut expected = vec![1, b's', 3, 1, b'p', 1, b'k', 1];
    let length = u16::try_from(ARN.len()).assured("a test ARN fits two bytes");
    expected.extend_from_slice(&length.to_be_bytes());
    expected.extend_from_slice(ARN.as_bytes());
    assert_eq!(first, expected);
}

#[test]
fn the_encryption_context_is_a_digest_of_the_association_and_names_nothing() {
    assert_eq!(CONTEXT_MEMBER, "nervix-metadata");
    let association = Association::new(name("acme-prod"), aws_record("finance", "billing", ARN));
    let value = encryption_context(&association);
    let expected = base64::engine::general_purpose::STANDARD
        .encode(nervix_crypto::digest::sha256(&association.encoded()));
    assert_eq!(value, expected);
    for named in ["acme-prod", "finance", "billing", ARN] {
        assert!(!value.contains(named));
    }
    let rescoped = Association::new(name("acme-staging"), aws_record("finance", "billing", ARN));
    assert_ne!(encryption_context(&rescoped), value);
}

fn described() -> DescribedKey {
    DescribedKey {
        arn: Some(ARN.to_owned()),
        account: Some("123456789012".to_owned()),
        spec: Some(KeySpec::SymmetricDefault),
        usage: Some(KeyUsageType::EncryptDecrypt),
        manager: Some(KeyManagerType::Customer),
        state: Some(KeyState::Enabled),
    }
}

#[test]
fn a_described_key_is_usable_only_as_an_enabled_customer_symmetric_key_of_the_account() {
    let account = AwsAccount::new("123456789012").assured("a valid account");
    assert_eq!(
        described()
            .usable(&account)
            .map_err(|report| report.current_context().clone()),
        Ok(key_arn(ARN))
    );
    let without_usage = DescribedKey {
        usage: None,
        ..described()
    };
    assert!(without_usage.usable(&account).is_ok());
    let other_account = AwsAccount::new("210987654321").assured("a valid account");
    let cases = [
        (
            DescribedKey {
                arn: None,
                ..described()
            },
            &account,
            KmsFailure::Answer {
                request: KmsRequest::DescribeKey,
                problem: AnswerProblem::NoKeyArn,
            },
        ),
        (
            described(),
            &other_account,
            KmsFailure::AccountMismatch {
                key_account: "123456789012".to_owned(),
                configured: "210987654321".to_owned(),
            },
        ),
        (
            DescribedKey {
                spec: Some(KeySpec::Rsa2048),
                ..described()
            },
            &account,
            KmsFailure::Unsuitable {
                reason: super::Unsuitability::Spec("RSA_2048".to_owned()),
            },
        ),
        (
            DescribedKey {
                usage: Some(KeyUsageType::GenerateVerifyMac),
                ..described()
            },
            &account,
            KmsFailure::Unsuitable {
                reason: super::Unsuitability::Usage("GENERATE_VERIFY_MAC".to_owned()),
            },
        ),
        (
            DescribedKey {
                manager: Some(KeyManagerType::Aws),
                ..described()
            },
            &account,
            KmsFailure::Unsuitable {
                reason: super::Unsuitability::Manager("AWS".to_owned()),
            },
        ),
        (
            DescribedKey {
                state: Some(KeyState::Disabled),
                ..described()
            },
            &account,
            KmsFailure::KeyNotEnabled {
                state: "Disabled".to_owned(),
            },
        ),
        (
            DescribedKey {
                state: Some(KeyState::PendingDeletion),
                ..described()
            },
            &account,
            KmsFailure::KeyNotEnabled {
                state: "PendingDeletion".to_owned(),
            },
        ),
    ];
    for (key, configured, expected) in cases {
        assert_eq!(context(key.usable(configured)), Some(expected));
    }
}

#[test]
fn every_answer_is_read_exactly_or_refused_and_its_plaintext_never_kept() {
    let expected = key_arn(ARN);
    let secret = [5_u8; 32];
    let (opened, wrapped) = answer::data_key(
        Some(ARN.to_owned()),
        Some(Blob::new(secret.to_vec())),
        Some(Blob::new(vec![1, 2, 3])),
        &expected,
    )
    .assured("a complete answer for the key");
    assert_eq!(opened.expose(), &secret);
    assert_eq!(wrapped.as_bytes(), &[1, 2, 3]);
    assert_eq!(
        context(answer::data_key(
            Some(ARN.to_owned()),
            Some(Blob::new(vec![5; 31])),
            Some(Blob::new(vec![1])),
            &expected
        )),
        Some(KmsFailure::Answer {
            request: KmsRequest::GenerateDataKey,
            problem: AnswerProblem::PlaintextLength { length: 31 },
        })
    );
    assert_eq!(
        context(answer::data_key(
            Some("arn:aws:kms:eu-central-1:123456789012:key/other".to_owned()),
            Some(Blob::new(secret.to_vec())),
            Some(Blob::new(vec![1])),
            &expected
        )),
        Some(KmsFailure::Answer {
            request: KmsRequest::GenerateDataKey,
            problem: AnswerProblem::OtherKey {
                answered: "arn:aws:kms:eu-central-1:123456789012:key/other".to_owned()
            },
        })
    );
    assert_eq!(
        context(answer::encrypted(
            Some(ARN.to_owned()),
            Some(Blob::new(vec![0; 8193])),
            &expected
        )),
        Some(KmsFailure::Answer {
            request: KmsRequest::Encrypt,
            problem: AnswerProblem::CiphertextLength { length: 8193 },
        })
    );
    assert_eq!(
        context(answer::encrypted(None, Some(Blob::new(vec![1])), &expected)),
        Some(KmsFailure::Answer {
            request: KmsRequest::Encrypt,
            problem: AnswerProblem::NoKeyArn,
        })
    );
    assert_eq!(
        context(answer::decrypted(Some(ARN.to_owned()), None, &expected)),
        Some(KmsFailure::Answer {
            request: KmsRequest::Decrypt,
            problem: AnswerProblem::NoPlaintext,
        })
    );
    let opened = answer::decrypted(
        Some(ARN.to_owned()),
        Some(Blob::new(secret.to_vec())),
        &expected,
    )
    .assured("a complete answer for the key");
    assert_eq!(opened.expose(), &secret);
}

fn refused(request: KmsRequest, code: &str) -> Report<KmsFailure> {
    let error = DecryptError::generic(
        ErrorMetadata::builder()
            .code(code)
            .message("the request carried arn:aws:kms:secret-looking-text")
            .build(),
    );
    KmsFailure::of(
        request,
        SdkError::<DecryptError, ()>::service_error(error, ()),
    )
}

#[test]
fn each_service_code_has_its_outcome_and_no_service_message_is_shown() {
    let outcomes = [
        (
            KmsRequest::Decrypt,
            "IncorrectKeyException",
            Outcome::DidNotOpen,
        ),
        (
            KmsRequest::Decrypt,
            "InvalidCiphertextException",
            Outcome::DidNotOpen,
        ),
        (
            KmsRequest::Encrypt,
            "InvalidCiphertextException",
            Outcome::Unavailable(Unavailability::InvalidMaterial),
        ),
        (
            KmsRequest::DescribeKey,
            "NotFoundException",
            Outcome::Unavailable(Unavailability::NotConfigured),
        ),
        (
            KmsRequest::Decrypt,
            "AccessDeniedException",
            Outcome::Unavailable(Unavailability::AccessDenied),
        ),
        (
            KmsRequest::Encrypt,
            "DisabledException",
            Outcome::Unavailable(Unavailability::AccessDenied),
        ),
        (
            KmsRequest::GenerateDataKey,
            "KMSInvalidStateException",
            Outcome::Unavailable(Unavailability::AccessDenied),
        ),
        (
            KmsRequest::Decrypt,
            "ExpiredTokenException",
            Outcome::Unavailable(Unavailability::AccessDenied),
        ),
        (
            KmsRequest::Decrypt,
            "UnrecognizedClientException",
            Outcome::Unavailable(Unavailability::AccessDenied),
        ),
        (
            KmsRequest::Encrypt,
            "ThrottlingException",
            Outcome::Unavailable(Unavailability::SourceUnreachable),
        ),
        (
            KmsRequest::Encrypt,
            "KMSInternalException",
            Outcome::Unavailable(Unavailability::SourceUnreachable),
        ),
        (
            KmsRequest::Decrypt,
            "KeyUnavailableException",
            Outcome::Unavailable(Unavailability::SourceUnreachable),
        ),
        (
            KmsRequest::Decrypt,
            "SomeFutureException",
            Outcome::Unavailable(Unavailability::SourceUnreachable),
        ),
    ];
    for (request, code, outcome) in outcomes {
        let report = refused(request, code);
        assert_eq!(report.current_context().outcome(), outcome, "{code}");
        let rendered = format!("{report:#}");
        assert!(rendered.contains(code), "{rendered}");
        assert!(!rendered.contains("secret-looking-text"), "{rendered}");
    }
    assert_eq!(
        refused(KmsRequest::Decrypt, "IncorrectKeyException").current_context(),
        &KmsFailure::Refused {
            request: KmsRequest::Decrypt,
            code: ServiceCode::Known(KmsCode::IncorrectKeyException),
        }
    );
    assert_eq!(
        refused(KmsRequest::Decrypt, &"X".repeat(200)).current_context(),
        &KmsFailure::Refused {
            request: KmsRequest::Decrypt,
            code: ServiceCode::None,
        }
    );
}

#[test]
fn a_request_no_answer_reached_names_why() {
    let timed_out = KmsFailure::of(
        KmsRequest::Decrypt,
        SdkError::<DecryptError, ()>::timeout_error("the operation ran out of its bound"),
    );
    assert_eq!(
        timed_out.current_context(),
        &KmsFailure::Unanswered {
            request: KmsRequest::Decrypt,
            cause: Unanswered::TimedOut,
        }
    );
    let no_credentials = KmsFailure::of(
        KmsRequest::GenerateDataKey,
        SdkError::<DecryptError, ()>::dispatch_failure(ConnectorError::other(
            Box::new(CredentialsError::not_loaded(
                "no provider in the chain had credentials",
            )),
            None,
        )),
    );
    assert_eq!(
        no_credentials.current_context(),
        &KmsFailure::Unanswered {
            request: KmsRequest::GenerateDataKey,
            cause: Unanswered::NoCredentials,
        }
    );
    assert_eq!(
        no_credentials.current_context().outcome(),
        Outcome::Unavailable(Unavailability::AccessDenied)
    );
    let refused_connection = KmsFailure::of(
        KmsRequest::DescribeKey,
        SdkError::<DecryptError, ()>::dispatch_failure(ConnectorError::io(Box::new(
            std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
        ))),
    );
    assert_eq!(
        refused_connection.current_context(),
        &KmsFailure::Unanswered {
            request: KmsRequest::DescribeKey,
            cause: Unanswered::Connection,
        }
    );
    assert_eq!(
        refused_connection.current_context().outcome(),
        Outcome::Unavailable(Unavailability::SourceUnreachable)
    );
    let described = refused_connection
        .frames()
        .find_map(|frame| frame.downcast_ref::<String>())
        .verified("a request no answer reached keeps its connection's description");
    assert!(described.contains("refused"), "{described}");
}

#[nervix_primitives::test]
async fn a_ca_file_is_trusted_only_when_it_holds_a_certificate() {
    let directory = tempfile::tempdir().assured("a temporary directory");
    let empty = directory.path().join("empty.pem");
    std::fs::write(&empty, b"").assured("writable");
    let garbage = directory.path().join("garbage.pem");
    std::fs::write(
        &garbage,
        b"-----BEGIN CERTIFICATE-----\nnot base64\n-----END CERTIFICATE-----\n",
    )
    .assured("writable");
    for path in [&empty, &garbage] {
        assert_eq!(
            context(ca_trust(path).await),
            Some(ClientError::InvalidCaFile { path: path.clone() })
        );
    }
    let missing = directory.path().join("missing.pem");
    assert_eq!(
        context(ca_trust(&missing).await),
        Some(ClientError::UnreadableCaFile {
            path: missing.clone(),
            class: Unavailability::SourceUnreachable,
        })
    );
}

fn declaration(account: &str) -> AwsKmsProvider {
    AwsKmsProvider {
        region: AwsRegion::new("us-east-1").assured("a valid region"),
        account: AwsAccount::new(account).assured("a valid account"),
        profile: None,
        endpoint: None,
        trust: AwsTrust::Platform,
        timeout: None,
        keys: BTreeMap::new(),
    }
}

/// A client of the emulator's plain endpoint with fixed credentials of its default account.
fn emulator_client(endpoint: &str) -> Client {
    let config = aws_sdk_kms::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .endpoint_url(endpoint)
        .credentials_provider(Credentials::new(
            "AKIANERVIXSTORAGEKEY",
            "nervix-storage-keys-tests",
            None,
            None,
            "nervix-storage-keys-tests",
        ))
        .retry_config(RetryConfig::disabled())
        .build();
    Client::from_conf(config)
}

async fn create_key(client: &Client) -> KeyArn {
    let created = client
        .create_key()
        .send()
        .await
        .unwrap_or_else(|error| panic!("the emulator creates a key: {error:?}"));
    let arn = created
        .key_metadata()
        .and_then(|metadata| metadata.arn())
        .verified("CreateKey answers with the key's ARN");
    key_arn(arn)
}

struct EmulatorKeys {
    client: Client,
    first: KeyArn,
    second: KeyArn,
}

impl EmulatorKeys {
    async fn resolve(&self, key: &KeyArn) -> AwsKmsAuthority {
        AwsKmsAuthority::resolve(
            name("site"),
            name("primary"),
            &AwsKeyId::new(key.as_str()).assured("an ARN is a key ID"),
            &declaration(AWS_KMS_ACCOUNT),
            self.client.clone(),
        )
        .await
        .assured("the emulator's key resolves")
    }
}

impl Fixture for EmulatorKeys {
    type Authority = AwsKmsAuthority;

    async fn authority(&self) -> AwsKmsAuthority {
        self.resolve(&self.first).await
    }

    async fn other_authority(&self) -> AwsKmsAuthority {
        self.resolve(&self.second).await
    }
}

#[nervix_primitives::test]
async fn the_aws_kms_authority_conforms_and_opens_through_the_key_it_records() {
    let mut environment =
        DependencyEnvironment::new("storage-keys-aws-kms", ContainerMode::Ephemeral);
    environment
        .start_aws_kms()
        .await
        .assured("the AWS KMS emulator starts");
    let endpoint = environment
        .endpoints()
        .get(AWS_KMS_ENDPOINT)
        .assured("the emulator publishes its endpoint")
        .to_owned();
    let client = emulator_client(&endpoint);
    let keys = EmulatorKeys {
        first: create_key(&client).await,
        second: create_key(&client).await,
        client: client.clone(),
    };
    conformance::run(&keys)
        .await
        .assured("the AWS KMS authority conforms");

    // A key declared by an alias records the key the alias names when it wraps.
    let alias = format!(
        "alias/nervix-storage-keys-{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(nervix_crypto::random::bytes::<8>())
    );
    client
        .create_alias()
        .alias_name(&alias)
        .target_key_id(keys.first.as_str())
        .send()
        .await
        .assured("the emulator creates the alias");
    let alias_id = AwsKeyId::new(&alias).assured("an alias is a key ID");
    let account = declaration(AWS_KMS_ACCOUNT);
    let through_alias = AwsKmsAuthority::resolve(
        name("site"),
        name("metadata"),
        &alias_id,
        &account,
        client.clone(),
    )
    .await
    .assured("the alias resolves");
    assert_eq!(
        through_alias.record(),
        AuthorityRecord::AwsKms {
            provider: name("site"),
            key: name("metadata"),
            key_arn: keys.first.clone(),
            algorithm: AwsKmsAlgorithm::SymmetricDefault,
        }
    );
    let first = WrappedMetadata::generate(name("acme-prod"), &through_alias)
        .await
        .assured("generates through the alias");
    client
        .update_alias()
        .alias_name(&alias)
        .target_key_id(keys.second.as_str())
        .send()
        .await
        .assured("the emulator moves the alias");
    let moved = AwsKmsAuthority::resolve(
        name("site"),
        name("metadata"),
        &alias_id,
        &account,
        client.clone(),
    )
    .await
    .assured("the moved alias resolves");
    assert!(matches!(
        moved.record(),
        AuthorityRecord::AwsKms { ref key_arn, .. } if key_arn == &keys.second
    ));
    assert_eq!(
        context(first.open(&moved).await),
        Some(crate::provisioning::ProvisioningError::WrongAuthority {
            document: first.association().authority().clone(),
            given: moved.record(),
        })
    );
    let pinned = AwsKmsAuthority::pin(
        name("site"),
        name("metadata"),
        keys.first.clone(),
        &account,
        client.clone(),
    )
    .await
    .assured("the recorded key pins");
    first
        .open(&pinned)
        .await
        .assured("a document opens through the key it records after its alias moved");

    // The provider's account and the key's state are checked before anything is wrapped.
    let elsewhere = AwsKmsAuthority::resolve(
        name("site"),
        name("primary"),
        &AwsKeyId::new(keys.first.as_str()).assured("an ARN is a key ID"),
        &declaration("210987654321"),
        client.clone(),
    )
    .await;
    assert_eq!(
        context(elsewhere),
        Some(KmsFailure::AccountMismatch {
            key_account: AWS_KMS_ACCOUNT.to_owned(),
            configured: "210987654321".to_owned(),
        })
    );
    let missing = AwsKmsAuthority::resolve(
        name("site"),
        name("primary"),
        &AwsKeyId::new(
            "arn:aws:kms:us-east-1:123456789012:key/00000000-0000-0000-0000-000000000000",
        )
        .assured("an ARN is a key ID"),
        &account,
        client.clone(),
    )
    .await;
    assert_eq!(
        context(missing),
        Some(KmsFailure::KeyNotFound {
            region: "us-east-1".to_owned()
        })
    );
    client
        .disable_key()
        .key_id(keys.first.as_str())
        .send()
        .await
        .assured("the emulator disables the key");
    let disabled = AwsKmsAuthority::pin(
        name("site"),
        name("metadata"),
        keys.first.clone(),
        &account,
        client.clone(),
    )
    .await;
    let Err(report) = disabled else {
        panic!("a disabled key does not pin");
    };
    assert_eq!(
        report.current_context(),
        &KmsFailure::KeyNotEnabled {
            state: "Disabled".to_owned()
        }
    );
    assert_eq!(
        report.current_context().outcome(),
        Outcome::Unavailable(Unavailability::AccessDenied)
    );
    let refusal = first.open(&pinned).await;
    let Err(report) = refusal else {
        panic!("a disabled key opens nothing");
    };
    assert_eq!(
        report.downcast_ref::<AuthorityError>().copied(),
        Some(AuthorityError::Unavailable {
            class: Unavailability::AccessDenied
        })
    );
}
