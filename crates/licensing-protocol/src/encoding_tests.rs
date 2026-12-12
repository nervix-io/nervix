//! Exact fixed structures, original signing bytes and operation-specific request shapes.

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use meticulous::{OptionExt as _, ResultExt as _};

use crate::{document::*, documents::*, requests::*, test_fixture::*, trust::*};

#[test]
fn licensed_decisions_use_the_ml_dsa_65_jose_profile() {
    use meticulous::OptionExt as _;

    let fixture = Fixture::new();
    let key = serde_json::to_value(fixture.working.public_key()).assured("encode the public key");
    assert_eq!(key["kty"], "AKP");
    assert_eq!(key["alg"], "ML-DSA-65");
    let public = key["pub"].as_str().assured("the public key is base64url");
    let public = URL_SAFE_NO_PAD
        .decode(public)
        .assured("canonical public key bytes");
    assert_eq!(public.len(), 1952);

    let decision = fixture.decision();
    let compact = fixture.sign(&decision);
    let framing = CompactFixture::parse(&compact);
    let header: serde_json::Value =
        serde_json::from_slice(&framing.protected).assured("decode the protected header");
    assert_eq!(
        header,
        serde_json::json!({
            "alg": "ML-DSA-65",
            "kid": fixture.working.key_id(),
            "typ": DocumentType::Decision,
        })
    );
    assert_eq!(framing.signature.len(), 3309);
    let verified: Decision = verify(&compact, fixture.working.public_key(), limits())
        .assured("the declared public key verifies the original decision");
    assert_eq!(verified, decision);
}

#[test]
fn an_external_custodian_signs_the_exact_trust_document_input() {
    let fixture = Fixture::new();
    let authorization = fixture.authorization();
    let root = &fixture.roots[0];
    let input = ExternalSigningInput::prepare(&authorization, root.public_key(), limits())
        .assured("the public root prepares a bounded signing input");
    let signed = root
        .sign(&authorization, limits())
        .assured("the independent signer signs the same document");
    let (signed_input, _) = signed
        .rsplit_once('.')
        .assured("a compact JWS has a signature");
    assert_eq!(input.as_bytes(), signed_input.as_bytes());
    let signature = nervix_crypto::jws::CompactJws::parse(signed.as_bytes())
        .assured("the signer made a compact JWS")
        .decode_signature()
        .assured("the signature is raw ML-DSA-65");
    let completed = input
        .complete(&signature)
        .assured("the external signature verifies under its public root");
    assert_eq!(completed, signed);

    let mut changed = signature.clone();
    changed[0] ^= 1;
    assert!(input.complete(&changed).is_err());
    assert!(
        ExternalSigningInput::prepare(&authorization, fixture.roots[1].public_key(), limits())
            .assured("a second public root prepares the same typed document")
            .complete(&signature)
            .is_err()
    );
    let mut changed_document = authorization.clone();
    changed_document.serial += 1;
    assert!(
        ExternalSigningInput::prepare(&changed_document, root.public_key(), limits())
            .assured("changed typed document prepares an input")
            .complete(&signature)
            .is_err()
    );
    assert!(input.complete(&signature[..1]).is_err());
}

#[test]
fn every_signed_document_and_response_round_trips_through_its_owner() {
    let fixture = Fixture::new();
    signed_round_trip(&fixture.working, &fixture.decision());
    signed_round_trip(&fixture.roots[0], &fixture.authorization());
    for request in fixture.requests() {
        signed_round_trip(&fixture.cluster, &request);
    }
    let ticket = StreamTicket {
        common: fixture.common(),
        activation_id: id(1),
        state: fixture.committed(),
    };
    signed_round_trip(&fixture.cluster, &ticket);
    let proof = KeyRotationProof {
        challenge: Secret::new("proof-challenge".to_owned()),
        cluster_uid: id(2),
        activation_id: id(1),
        new_kid: fixture.working.key_id().clone(),
    };
    signed_round_trip(&fixture.working, &proof);
    round_trip(&DecisionResponse {
        decision: fixture.sign(&fixture.decision()),
        trust: fixture.documents(),
        server_time: now(),
    });
    round_trip(&fixture.embedded());
    round_trip(&ChallengeRequest { cluster_uid: id(2) });
    round_trip(&ChallengeResponse {
        challenge: Secret::new("challenge".to_owned()),
        expires_at: at(60),
    });
}

#[test]
fn fixed_request_shapes_refuse_extras_and_partial_committed_state() {
    let fixture = Fixture::new();
    for request in fixture.requests() {
        let mut value = serde_json::to_value(&request).assured("current request");
        value["extra"] = serde_json::Value::Null;
        assert!(serde_json::from_value::<Request>(value).is_err());
    }
    let request = Request::Refresh {
        common: fixture.common(),
        activation_id: id(1),
        state: RefreshState::Adoption,
        transitions: Vec::new(),
    };
    let mut value = serde_json::to_value(&request).assured("adoption request");
    value["applied_decision_revision"] = serde_json::json!(2);
    assert!(serde_json::from_value::<Request>(value).is_err());
    let secret = Secret::new("never-log-this-value".to_owned());
    assert!(!format!("{secret:?}").contains(secret.expose()));
}

#[test]
fn raw_header_profile_refuses_every_additional_member_even_null() {
    use meticulous::OptionExt as _;

    let fixture = Fixture::new();
    for name in [
        "jku",
        "jwk",
        "x5u",
        "x5c",
        "x5t",
        "x5t#S256",
        "crit",
        "b64",
        "unexpected",
    ] {
        let mut header = serde_json::json!({"alg":"ML-DSA-65", "kid":fixture.working.key_id(), "typ":DocumentType::Decision});
        header[name] = serde_json::Value::Null;
        let header = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header).assured("header fixture"));
        let compact = format!("{header}.e30.AA");
        let error = UnverifiedDocument::parse(&compact, DocumentType::Decision, limits())
            .err()
            .assured("unknown header member");
        assert!(
            matches!(error.current_context(), DocumentError::Header),
            "{name}"
        );
    }
    let compact = fixture.sign(&fixture.decision());
    assert!(UnverifiedDocument::parse(&compact, DocumentType::Request, limits()).is_err());
    let mut short = limits();
    short.bytes = std::num::NonZeroUsize::MIN;
    assert!(UnverifiedDocument::parse(&compact, DocumentType::Decision, short).is_err());
    assert!(fixture.working.sign(&fixture.decision(), short).is_err());
}

#[test]
fn signature_is_checked_before_payload_json_and_original_input_is_not_reserialized() {
    let fixture = Fixture::new();
    let compact = fixture.sign(&fixture.decision());
    let mut framing = CompactFixture::parse(&compact);
    framing.payload = Vec::from(b"not JSON".as_slice());
    let malformed = framing.encode();
    let error = verify::<Decision>(&malformed, fixture.working.public_key(), limits())
        .err()
        .assured("tampered original bytes");
    assert!(matches!(
        error.current_context(),
        DocumentError::Verification
    ));
    assert!(error.contains::<nervix_crypto::jws::JwsError>());
    use meticulous::OptionExt as _;
    let source = error
        .downcast_ref::<nervix_crypto::jws::LibraryError>()
        .assured("native typed source retained");
    assert_eq!(
        source.kind(),
        &nervix_crypto::jws::LibraryErrorKind::InvalidSignature
    );
    // Reformatting an otherwise equal JSON payload also invalidates the received signature.
    let payload =
        serde_json::to_vec_pretty(&fixture.decision()).assured("same payload with whitespace");
    framing.payload = payload;
    assert!(verify::<Decision>(&framing.encode(), fixture.working.public_key(), limits()).is_err());
}

#[test]
fn production_trust_bundle_installs_its_root_epoch() {
    let bundle = EmbeddedTrustBundle::production();
    // The embedded JSON is parsed once per process; every call shares that one bundle.
    assert!(std::ptr::eq(bundle, EmbeddedTrustBundle::production()));
    assert!(bundle.successions.is_empty());
    let [epoch] = bundle.epochs.as_slice() else {
        panic!("the production bundle embeds exactly root epoch 0");
    };
    assert_eq!(epoch.epoch, 0);
    assert_eq!(epoch.roots.len(), 3);
    assert_eq!(epoch.threshold.get(), 2);
    let documents = TrustDocuments {
        documents: Vec::new(),
    };
    let state = TrustState::build(bundle, &documents, limits())
        .assured("the production root set has distinct roots and a reachable threshold");
    assert_eq!(state.root_sets().collect::<Vec<_>>(), vec![epoch]);
}

#[test]
fn inconsistent_trust_bundles_fail_closed() {
    let fixture = Fixture::new();
    let mut embedded = fixture.embedded();
    embedded.epochs.clear();
    assert!(TrustState::build(&embedded, &fixture.documents(), limits()).is_err());
    let mut embedded = fixture.embedded();
    embedded.epochs[0].roots[1] = embedded.epochs[0].roots[0].clone();
    assert!(TrustState::build(&embedded, &fixture.documents(), limits()).is_err());
    let mut authorization = fixture.authorization();
    authorization.kid = fixture.cluster.key_id().clone();
    let documents = TrustDocuments {
        documents: vec![SignedTrustDocument::Signatures(
            fixture.root_sign(&authorization),
        )],
    };
    assert!(TrustState::build(&fixture.embedded(), &documents, limits()).is_err());
}

#[test]
fn compact_single_root_trust_and_public_key_profiles_are_exact() {
    use meticulous::OptionExt as _;

    let fixture = Fixture::new();
    let mut embedded = fixture.embedded();
    embedded.epochs[0].threshold = std::num::NonZeroUsize::MIN;
    let compact = fixture.roots[0]
        .sign(&fixture.authorization(), limits())
        .assured("single-root authorization");
    let documents = TrustDocuments {
        documents: vec![SignedTrustDocument::Compact(compact)],
    };
    round_trip(&documents);
    assert!(TrustState::build(&embedded, &documents, limits()).is_ok());
    let key = fixture.working.public_key();
    round_trip(key);
    assert_eq!(
        key.as_bytes().len(),
        nervix_crypto::ml_dsa::PUBLIC_KEY_BYTES
    );
    for field in ["priv", "d", "kid", "unexpected"] {
        let mut value = serde_json::to_value(key).assured("public JWK");
        value[field] = serde_json::json!("private-or-extra");
        assert!(serde_json::from_value::<crate::keys::PublicKey>(value).is_err());
    }
    for invalid_key in ["", "AA", "AA=="] {
        let mut value = serde_json::to_value(key).assured("public JWK");
        value["pub"] = serde_json::json!(invalid_key);
        assert!(serde_json::from_value::<crate::keys::PublicKey>(value).is_err());
    }
    let mut invalid_encoding = serde_json::to_value(key).assured("public JWK");
    let mut encoded_key = URL_SAFE_NO_PAD.encode(key.as_bytes());
    encoded_key.replace_range(0..1, "*");
    invalid_encoding["pub"] = serde_json::json!(encoded_key);
    let error = serde_json::from_value::<crate::keys::PublicKey>(invalid_encoding)
        .err()
        .assured("an invalid base64url character fails even at the expected length");
    assert!(error.to_string().contains("canonical base64url"));
    assert!(matches!(
        crate::keys::KeyId::try_from("AQ".to_owned())
            .err()
            .assured("one byte cannot be a SHA-256 thumbprint")
            .current_context(),
        crate::keys::PublicKeyError::Width { bytes: 32 }
    ));
    for (field, value) in [("kty", "EC"), ("alg", "ML-DSA-44"), ("alg", "ES256")] {
        let mut jwk = serde_json::to_value(key).assured("public JWK");
        jwk[field] = serde_json::json!(value);
        assert!(serde_json::from_value::<crate::keys::PublicKey>(jwk).is_err());
    }
}

#[test]
fn trust_input_bounds_precede_root_preparation_and_owned_copies() {
    use meticulous::OptionExt as _;
    let fixture = Fixture::new();
    let mut embedded = fixture.embedded();
    embedded.epochs[0].threshold =
        std::num::NonZeroUsize::new(4).assured("nonzero invalid threshold");
    let documents = fixture.documents();
    let mut tiny = limits();
    tiny.bytes = std::num::NonZeroUsize::MIN;
    let error = TrustState::build(&embedded, &documents, tiny)
        .err()
        .assured("oversized input must be refused before deriving root identities");
    assert!(matches!(error.current_context(), TrustError::Document));
    assert!(matches!(
        error.downcast_ref::<DocumentError>(),
        Some(DocumentError::Size { .. })
    ));
    let [document] = documents.documents.as_slice() else {
        panic!("the fixture supplies one signed authorization");
    };
    let mut one_set = limits();
    one_set.bytes = std::num::NonZeroUsize::new(
        document
            .check_bounds(limits())
            .assured("one fixture signature set is bounded"),
    )
    .assured("the authorization has two compact signatures");
    let repeated = TrustDocuments {
        documents: vec![document.clone(), document.clone()],
    };
    let error = TrustState::build(&embedded, &repeated, one_set)
        .err()
        .assured("two sets exceed the shared byte allowance before root preparation");
    assert!(matches!(
        error.downcast_ref::<DocumentError>(),
        Some(DocumentError::Size { limit }) if *limit == one_set.bytes
    ));
    let mut tiny = limits();
    tiny.signatures = std::num::NonZeroUsize::MIN;
    let error = TrustState::build(&embedded, &documents, tiny)
        .err()
        .assured("signature count must be bounded before copies");
    assert!(matches!(
        error.downcast_ref::<DocumentError>(),
        Some(DocumentError::SignatureCount { .. })
    ));
    assert!(matches!(
        TrustState::build(&embedded, &documents, limits())
            .err()
            .assured("valid input still checks the root threshold")
            .current_context(),
        TrustError::RootSet
    ));
}
