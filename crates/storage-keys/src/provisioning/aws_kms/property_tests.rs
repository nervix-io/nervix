//! Bounded properties of the AWS KMS authority's answer checks: every answer a service could give is
//! read exactly when it is complete and names the requested key, and is otherwise refused with the
//! first problem it has; every key description is usable exactly when it is an enabled
//! customer-managed symmetric encryption key of the provider's account.

use aws_sdk_kms::{
    primitives::Blob,
    types::{KeyManagerType, KeySpec, KeyState, KeyUsageType},
};
use meticulous::ResultExt as _;

use super::{
    answer::{self, DescribedKey},
    declaration::AwsAccount,
    failure::{AnswerProblem, KmsFailure, KmsRequest, Unsuitability},
};
use crate::provisioning::wrapped::{KeyArn, MAX_WRAPPED_SECRET_BYTES};

const ARN: &str = "arn:aws:kms:eu-central-1:123456789012:key/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
const OTHER_ARN: &str =
    "arn:aws:kms:eu-central-1:123456789012:key/ffffffff-bbbb-cccc-dddd-eeeeeeeeeeee";
const ACCOUNT: &str = "123456789012";

/// Which key an answer names: none, the requested one or another.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum Named {
    Nothing,
    Requested,
    Other,
}

impl Named {
    fn answered(self) -> Option<String> {
        match self {
            Self::Nothing => None,
            Self::Requested => Some(ARN.to_owned()),
            Self::Other => Some(OTHER_ARN.to_owned()),
        }
    }

    fn problem(self) -> Option<AnswerProblem> {
        match self {
            Self::Nothing => Some(AnswerProblem::NoKeyArn),
            Self::Requested => None,
            Self::Other => Some(AnswerProblem::OtherKey {
                answered: OTHER_ARN.to_owned(),
            }),
        }
    }
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedAnswer {
    named: Named,
    plaintext: Option<Vec<u8>>,
    ciphertext: Option<Vec<u8>>,
}

fn plaintext_problem(plaintext: Option<&Vec<u8>>) -> Option<AnswerProblem> {
    match plaintext {
        None => Some(AnswerProblem::NoPlaintext),
        Some(bytes) if bytes.len() != 32 => Some(AnswerProblem::PlaintextLength {
            length: bytes.len(),
        }),
        Some(_) => None,
    }
}

fn ciphertext_problem(ciphertext: Option<&Vec<u8>>) -> Option<AnswerProblem> {
    match ciphertext {
        None => Some(AnswerProblem::NoCiphertext),
        Some(bytes) if bytes.is_empty() || bytes.len() > MAX_WRAPPED_SECRET_BYTES => {
            Some(AnswerProblem::CiphertextLength {
                length: bytes.len(),
            })
        }
        Some(_) => None,
    }
}

/// The first of `problems` that is present: the one a check in that order refuses with.
fn first<const N: usize>(problems: [Option<AnswerProblem>; N]) -> Option<AnswerProblem> {
    for problem in problems {
        if problem.is_some() {
            return problem;
        }
    }
    None
}

fn blob(bytes: Option<&Vec<u8>>) -> Option<Blob> {
    bytes.map(|bytes| Blob::new(bytes.clone()))
}

fn problem_of<T>(
    result: error_stack::Result<T, KmsFailure>,
) -> Option<(KmsRequest, AnswerProblem)> {
    match result {
        Ok(_) => None,
        Err(report) => match report.current_context() {
            KmsFailure::Answer { request, problem } => Some((*request, problem.clone())),
            other => panic!("an answer check refuses only with an answer problem, not {other:?}"),
        },
    }
}

#[test]
fn bolero_aws_kms_answers_are_read_exactly_or_refused_with_their_first_problem() {
    let expected_key = KeyArn::new(ARN).assured("the test ARN is a key ARN");
    bolero::check!()
        .with_type::<GeneratedAnswer>()
        .with_iterations(256)
        .with_max_len(2 * MAX_WRAPPED_SECRET_BYTES)
        .for_each(|generated| {
            let plaintext = generated.plaintext.as_ref();
            let ciphertext = generated.ciphertext.as_ref();

            let data_key = answer::data_key(
                generated.named.answered(),
                blob(plaintext),
                blob(ciphertext),
                &expected_key,
            );
            let expected = first([
                plaintext_problem(plaintext),
                generated.named.problem(),
                ciphertext_problem(ciphertext),
            ]);
            match data_key {
                Ok((secret, wrapped)) => {
                    assert_eq!(expected, None);
                    assert_eq!(Some(&secret.expose().to_vec()), plaintext);
                    assert_eq!(Some(&wrapped.as_bytes().to_vec()), ciphertext);
                }
                refused => assert_eq!(
                    problem_of(refused),
                    expected.map(|problem| (KmsRequest::GenerateDataKey, problem))
                ),
            }

            let encrypted =
                answer::encrypted(generated.named.answered(), blob(ciphertext), &expected_key);
            let expected = first([generated.named.problem(), ciphertext_problem(ciphertext)]);
            match encrypted {
                Ok(wrapped) => {
                    assert_eq!(expected, None);
                    assert_eq!(Some(&wrapped.as_bytes().to_vec()), ciphertext);
                }
                refused => assert_eq!(
                    problem_of(refused),
                    expected.map(|problem| (KmsRequest::Encrypt, problem))
                ),
            }

            let decrypted =
                answer::decrypted(generated.named.answered(), blob(plaintext), &expected_key);
            let expected = first([plaintext_problem(plaintext), generated.named.problem()]);
            match decrypted {
                Ok(secret) => {
                    assert_eq!(expected, None);
                    assert_eq!(Some(&secret.expose().to_vec()), plaintext);
                }
                refused => assert_eq!(
                    problem_of(refused),
                    expected.map(|problem| (KmsRequest::Decrypt, problem))
                ),
            }
        });
}

/// One field of a generated description: absent, or a value chosen by its index.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
struct Choice(Option<u8>);

impl Choice {
    fn of<T: Clone>(self, values: &[T]) -> Option<T> {
        let index = usize::from(self.0?) % values.len();
        values.get(index).cloned()
    }
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedDescription {
    arn: Choice,
    account: Choice,
    spec: Choice,
    usage: Choice,
    manager: Choice,
    state: Choice,
}

const ARNS: [&str; 3] = [ARN, "not an ARN", ""];
const ACCOUNTS: [&str; 2] = [ACCOUNT, "210987654321"];

impl GeneratedDescription {
    fn described(&self) -> DescribedKey {
        DescribedKey {
            arn: self.arn.of(&ARNS).map(str::to_owned),
            account: self.account.of(&ACCOUNTS).map(str::to_owned),
            spec: self.spec.of(&[
                KeySpec::SymmetricDefault,
                KeySpec::Rsa2048,
                KeySpec::Hmac256,
                KeySpec::EccNistP256,
            ]),
            usage: self.usage.of(&[
                KeyUsageType::EncryptDecrypt,
                KeyUsageType::SignVerify,
                KeyUsageType::GenerateVerifyMac,
            ]),
            manager: self
                .manager
                .of(&[KeyManagerType::Customer, KeyManagerType::Aws]),
            state: self.state.of(&[
                KeyState::Enabled,
                KeyState::Disabled,
                KeyState::PendingDeletion,
                KeyState::Unavailable,
            ]),
        }
    }
}

/// The refusal a description earns, by the authority's rules in their order, or `None` when the
/// key is usable.
fn oracle(described: &DescribedKey) -> Option<KmsFailure> {
    let answer = |problem| KmsFailure::Answer {
        request: KmsRequest::DescribeKey,
        problem,
    };
    let Some(arn) = &described.arn else {
        return Some(answer(AnswerProblem::NoKeyArn));
    };
    if KeyArn::new(arn).is_err() {
        return Some(answer(AnswerProblem::InvalidKeyArn));
    }
    let Some(account) = &described.account else {
        return Some(answer(AnswerProblem::NoAccount));
    };
    if account != ACCOUNT {
        return Some(KmsFailure::AccountMismatch {
            key_account: account.clone(),
            configured: ACCOUNT.to_owned(),
        });
    }
    let unsuitable = |reason| Some(KmsFailure::Unsuitable { reason });
    match &described.spec {
        Some(KeySpec::SymmetricDefault) => {}
        Some(spec) => return unsuitable(Unsuitability::Spec(spec.as_str().to_owned())),
        None => return unsuitable(Unsuitability::Spec("unnamed".to_owned())),
    }
    if let Some(usage) = &described.usage
        && usage != &KeyUsageType::EncryptDecrypt
    {
        return unsuitable(Unsuitability::Usage(usage.as_str().to_owned()));
    }
    match &described.manager {
        Some(KeyManagerType::Customer) => {}
        Some(manager) => return unsuitable(Unsuitability::Manager(manager.as_str().to_owned())),
        None => return unsuitable(Unsuitability::Manager("unnamed".to_owned())),
    }
    match &described.state {
        Some(KeyState::Enabled) => None,
        Some(state) => Some(KmsFailure::KeyNotEnabled {
            state: state.as_str().to_owned(),
        }),
        None => Some(answer(AnswerProblem::NoState)),
    }
}

#[test]
fn bolero_aws_kms_descriptions_are_usable_exactly_when_suitable() {
    let account = AwsAccount::new(ACCOUNT).assured("a valid account");
    bolero::check!()
        .with_type::<GeneratedDescription>()
        .with_iterations(256)
        .with_max_len(64)
        .for_each(|generated| {
            let described = generated.described();
            let expected = oracle(&described);
            match described.clone().usable(&account) {
                Ok(arn) => {
                    assert_eq!(expected, None, "{described:?}");
                    assert_eq!(Some(arn.as_str()), described.arn.as_deref());
                }
                Err(report) => {
                    assert_eq!(Some(report.current_context().clone()), expected);
                }
            }
        });
}
