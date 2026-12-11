//! Focused qualification of maintained JWS owners before defining the licensing profile.

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::{jws, ml_dsa::MlDsa65KeyPair};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Payload {
    value: String,
}

#[test]
fn maintained_jws_preserves_exact_signed_payload_and_raw_header() {
    let private = MlDsa65KeyPair::generate_pkcs8().assured("AWS-LC key generation succeeds");
    let signer = jws::SigningKey::from_pkcs8(private.as_ref()).assured("generated ML-DSA-65 key");
    let public = signer.public_key();
    let kid = jws::thumbprint(public).assured("valid public JWK");
    let original = Payload {
        value: "complete Unicode payload: λ\n".to_owned(),
    };
    let token = signer
        .sign("nervix.licensing.decision", &kid, &original)
        .assured("valid ML-DSA-65 payload");
    let parsed = jws::CompactJws::parse(token.as_bytes()).assured("maintained compact parser");
    let protected = parsed
        .decode_protected()
        .assured("compact JWS carries a protected header");
    let header: serde_json::Value = serde_json::from_slice(protected.as_ref())
        .assured("maintained decoder retains the original protected JSON");
    assert_eq!(header.as_object().assured("header is an object").len(), 3);
    assert_eq!(header["kid"], kid);
    let received: Payload = jws::verify(&token, public).assured("signature verifies");
    assert_eq!(received, original);
}
