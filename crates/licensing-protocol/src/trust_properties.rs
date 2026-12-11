//! Bounded malformed-wire and threshold-chain checks with real signatures.

use meticulous::{OptionExt as _, ResultExt as _};

use crate::{
    document::*, documents::*, keys::PublicKey, representation_properties::number, requests::*,
    test_fixture::*, trust::*,
};

#[test]
fn bolero_jws_malformed() {
    let fixture = Fixture::new();
    let compact = fixture.sign(&fixture.decision());
    let key = serde_json::to_value(fixture.cluster.public_key()).assured("public ML-DSA-65 JWK");
    let creation = fixture.requests().remove(0);
    let request = fixture
        .cluster
        .sign(&creation, limits())
        .assured("bounded current request");
    bolero::check!()
        .with_iterations(128)
        .with_max_len(256)
        .for_each(|input| {
            // Any framing/payload/header mutation must either refuse or verify the exact original
            // logical decision. Arbitrary bytes independently exercise bounded no-panic decoding.
            if let Ok(text) = std::str::from_utf8(input) {
                assert!(verify::<Decision>(text, fixture.working.public_key(), limits()).is_err());
                assert!(Request::verify(text, RequestSigner::CarriedClusterKey, limits()).is_err());
            }
            let selector = usize::from(u16::from_le_bytes([
                input.first().copied().unwrap_or(0),
                input.get(1).copied().unwrap_or(0),
            ]));
            let mut wrong_key = key.clone();
            match selector % 3 {
                0 => wrong_key["alg"] = serde_json::json!("ML-DSA-44"),
                1 => wrong_key["pub"] = serde_json::json!("AQ"),
                _ => wrong_key["priv"] = serde_json::Value::Null,
            }
            assert!(serde_json::from_value::<PublicKey>(wrong_key).is_err());
            let mut framing = CompactFixture::parse(&compact);
            let index = selector % framing.signature.len();
            framing.signature[index] ^= 1;
            assert!(
                verify::<Decision>(&framing.encode(), fixture.working.public_key(), limits())
                    .is_err()
            );
            framing.signature.truncate(index);
            assert!(
                verify::<Decision>(&framing.encode(), fixture.working.public_key(), limits())
                    .is_err()
            );
            let original: Decision = verify(&compact, fixture.working.public_key(), limits())
                .assured("original signature");
            assert_eq!(original, fixture.decision());
            // A self-signed request is read for its carried key before its signature verifies,
            // so a mutated signature or payload byte must still be refused.
            let mut framing = CompactFixture::parse(&request);
            let index = selector % framing.signature.len();
            framing.signature[index] ^= 1;
            assert!(
                Request::verify(
                    &framing.encode(),
                    RequestSigner::CarriedClusterKey,
                    limits()
                )
                .is_err()
            );
            framing.signature.truncate(index);
            let error = Request::verify(
                &framing.encode(),
                RequestSigner::CarriedClusterKey,
                limits(),
            )
            .err()
            .assured("a request must carry a full-width signature");
            assert_eq!(
                error.current_context(),
                &RequestVerificationError::Signature
            );
            let mut framing = CompactFixture::parse(&request);
            let index = selector % framing.payload.len();
            framing.payload[index] ^= input.get(2).copied().unwrap_or(1).max(1);
            assert!(
                Request::verify(
                    &framing.encode(),
                    RequestSigner::CarriedClusterKey,
                    limits()
                )
                .is_err()
            );
            assert_eq!(
                Request::verify(&request, RequestSigner::CarriedClusterKey, limits())
                    .assured("original self-signed request"),
                creation
            );
        });
}

#[test]
fn bolero_trust_chain() {
    let fixture = Fixture::new();
    bolero::check!()
        .with_iterations(128)
        .with_max_len(256)
        .for_each(|input| {
            let mut authorization = fixture.authorization();
            authorization.serial = number(input);
            let set = fixture.root_sign(&authorization);
            let documents = TrustDocuments {
                documents: vec![SignedTrustDocument::Signatures(set.clone())],
            };
            round_trip(&documents);
            let trust = TrustState::build(&fixture.embedded(), &documents, limits())
                .assured("distinct root threshold");
            let compact = fixture.sign(&fixture.decision());
            assert_eq!(
                trust
                    .verify_decision(&compact, DecisionVerification::Apply, limits())
                    .assured("authorized working key")
                    .decision(),
                &fixture.decision()
            );
            // The verified state states exactly what was signed, lacks nothing for a holder of it
            // and publishes it in its signed form.
            let verified: Vec<TrustDocumentContent> = trust
                .documents()
                .iter()
                .map(|document| document.content().clone())
                .collect();
            assert_eq!(
                verified,
                vec![TrustDocumentContent::Authorization(authorization.clone())]
            );
            assert_eq!(
                trust.authorization(fixture.working.key_id(), now()),
                Some(&authorization)
            );
            let nothing = TrustHeld {
                working_keys: Vec::new(),
                revocation_serials: Vec::new(),
                succession_serials: Vec::new(),
            };
            assert_eq!(trust.missing(&nothing, fixture.working.key_id()), documents);
            let held = TrustHeld {
                working_keys: vec![fixture.working.key_id().clone()],
                revocation_serials: Vec::new(),
                succession_serials: Vec::new(),
            };
            assert!(
                trust
                    .missing(&held, fixture.working.key_id())
                    .documents
                    .is_empty()
            );
            let publication = trust.publication();
            round_trip(&publication);
            assert_eq!(publication.documents(), documents);
            let mut insufficient = set;
            insufficient.signatures.pop();
            let documents = TrustDocuments {
                documents: vec![SignedTrustDocument::Signatures(insufficient.clone())],
            };
            assert!(TrustState::build(&fixture.embedded(), &documents, limits()).is_err());
            insufficient.signatures.push(
                insufficient
                    .signatures
                    .first()
                    .assured("one signature remains")
                    .clone(),
            );
            assert!(
                insufficient
                    .parse(DocumentType::WorkingKey, limits())
                    .is_err()
            );
            let mut revoked = trust.original_documents().clone();
            let revocation = WorkingKeyRevocation {
                doc: RevocationKind::WorkingKeyRevocation,
                protocol: 1,
                serial: number(input),
                issued_at: now(),
                root_epoch: 0,
                kid: fixture.working.key_id().clone(),
                revoked_at: now(),
                reason: "property".to_owned(),
            };
            revoked.documents.push(SignedTrustDocument::Signatures(
                fixture.root_sign(&revocation),
            ));
            let trust = TrustState::build(&fixture.embedded(), &revoked, limits())
                .assured("verified revocation");
            assert!(trust.is_revoked(fixture.working.key_id()));
            assert_eq!(
                trust
                    .documents()
                    .last()
                    .assured("the revocation was supplied last")
                    .content(),
                &TrustDocumentContent::Revocation(revocation.clone())
            );
            assert_eq!(trust.publication().revocations.len(), 1);
            assert!(
                trust
                    .verify_decision(&compact, DecisionVerification::Apply, limits())
                    .is_err()
            );
            assert!(
                trust
                    .verify_decision(&compact, DecisionVerification::Reload, limits())
                    .assured("reload verifies and records revocation")
                    .signing_key_revoked()
            );
        });
}
