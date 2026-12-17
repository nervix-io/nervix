//! Published vectors and bounded properties for the boundary's symmetric operations: AES-256-GCM,
//! AES-256 key wrapping, HMAC-SHA-256 and SP 800-108 counter-mode derivation.
//!
//! Vector sources:
//! - AES-256-GCM: McGrew and Viega, "The Galois/Counter Mode of Operation (GCM)", test cases 13
//!   to 16, the AES-256 cases the NIST GCM validation also uses.
//! - Key wrap: RFC 3394 section 4.6 (256-bit KEK wrapping 256 bits of key data).
//! - HMAC-SHA-256: RFC 4231 test cases 1 and 2.
//! - KBKDF: NIST ACVP KDF-1.0 counter mode, HMAC-SHA2-256, 32-bit counter before the fixed data,
//!   test cases 1283 and 1291 of the published internal projection.

use meticulous::{OptionExt as _, ResultExt as _};

use crate::{
    aead::{AeadError, Key, MAX_INVOCATIONS, Nonce, RandomNonceSealer, Sealer},
    kdf,
    key_wrap::{KeyWrapError, WrappedKey, WrappingKey},
    mac::LookupKey,
    secret::SecretBytes,
};

fn hex(text: &str) -> Vec<u8> {
    let mut bytes = vec![0; text.len() / 2];
    faster_hex::hex_decode(text.as_bytes(), &mut bytes).assured("test vectors are valid hex");
    bytes
}

fn secret32(text: &str) -> SecretBytes<32> {
    let bytes: [u8; 32] = hex(text)
        .try_into()
        .ok()
        .assured("the vector key is 32 bytes");
    SecretBytes::copy_from(&bytes)
}

struct GcmVector {
    key: &'static str,
    nonce: &'static str,
    plaintext: &'static str,
    associated_data: &'static str,
    ciphertext: &'static str,
    tag: &'static str,
}

const GCM_KEY_ZERO: &str = "0000000000000000000000000000000000000000000000000000000000000000";
const GCM_KEY: &str = "feffe9928665731c6d6a8f9467308308feffe9928665731c6d6a8f9467308308";
const GCM_PLAINTEXT: &str = "d9313225f88406e5a55909c5aff5269a86a7a9531534f7da2e4c303d8a318a721c3c0c95956809532fcf0e2449a6b525b16aedf5aa0de657ba637b391aafd255";
const GCM_CIPHERTEXT: &str = "522dc1f099567d07f47f37a32a84427d643a8cdcbfe5c0c97598a2bd2555d1aa8cb08e48590dbb3da7b08b1056828838c5f61e6393ba7a0abcc9f662898015ad";

const GCM_VECTORS: [GcmVector; 4] = [
    GcmVector {
        key: GCM_KEY_ZERO,
        nonce: "000000000000000000000000",
        plaintext: "",
        associated_data: "",
        ciphertext: "",
        tag: "530f8afbc74536b9a963b4f1c4cb738b",
    },
    GcmVector {
        key: GCM_KEY_ZERO,
        nonce: "000000000000000000000000",
        plaintext: "00000000000000000000000000000000",
        associated_data: "",
        ciphertext: "cea7403d4d606b6e074ec5d3baf39d18",
        tag: "d0d1c8a799996bf0265b98b5d48ab919",
    },
    GcmVector {
        key: GCM_KEY,
        nonce: "cafebabefacedbaddecaf888",
        plaintext: GCM_PLAINTEXT,
        associated_data: "",
        ciphertext: GCM_CIPHERTEXT,
        tag: "b094dac5d93471bdec1a502270e3cc6c",
    },
    GcmVector {
        key: GCM_KEY,
        nonce: "cafebabefacedbaddecaf888",
        plaintext: "d9313225f88406e5a55909c5aff5269a86a7a9531534f7da2e4c303d8a318a721c3c0c95956809532fcf0e2449a6b525b16aedf5aa0de657ba637b39",
        associated_data: "feedfacedeadbeeffeedfacedeadbeefabaddad2",
        ciphertext: "522dc1f099567d07f47f37a32a84427d643a8cdcbfe5c0c97598a2bd2555d1aa8cb08e48590dbb3da7b08b1056828838c5f61e6393ba7a0abcc9f662",
        tag: "76fc6ece0f4e1768cddf8853bb2d551b",
    },
];

#[test]
fn gcm_opens_the_published_vectors_and_refuses_them_altered() {
    for vector in GCM_VECTORS {
        let key = Key::new(&secret32(vector.key));
        let nonce = Nonce::from_bytes(
            hex(vector.nonce)
                .try_into()
                .ok()
                .assured("the vector nonce is 12 bytes"),
        );
        let associated_data = hex(vector.associated_data);
        let mut sealed = hex(vector.ciphertext);
        sealed.extend_from_slice(&hex(vector.tag));
        let mut altered = sealed.clone();
        let opened = key
            .open_in_place(nonce, &associated_data, &mut sealed)
            .assured("the published vector authenticates");
        assert_eq!(opened, hex(vector.plaintext).as_slice());

        let last = altered.len() - 1;
        altered[last] ^= 1;
        let refused = key.open_in_place(nonce, &associated_data, &mut altered);
        assert_eq!(
            refused.map_err(|report| *report.current_context()),
            Err(AeadError::AuthenticationFailed)
        );
    }
}

#[test]
fn gcm_seals_the_published_vector_under_the_nonce_its_counter_names() {
    // A sealer numbers its nonces as a zero 32-bit field and a 64-bit big-endian counter, so the
    // first invocation's nonce is all zeros: test case 14's nonce.
    let mut sealer = Key::new(&secret32(GCM_KEY_ZERO)).into_sealer();
    let mut buffer = vec![0; 16];
    let nonce = sealer
        .seal_in_place_append_tag(&[], &mut buffer)
        .assured("a 16-byte plaintext is far below the limit");
    assert_eq!(nonce.to_bytes(), [0; 12]);
    assert_eq!(
        buffer,
        hex("cea7403d4d606b6e074ec5d3baf39d18d0d1c8a799996bf0265b98b5d48ab919")
    );
    let second = sealer
        .seal_in_place_append_tag(&[], &mut Vec::new())
        .assured("an empty plaintext is far below the limit");
    assert_eq!(second.to_bytes(), [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    assert_eq!(sealer.invocations(), 2);
}

#[test]
fn gcm_refuses_the_invocation_after_its_limit() {
    let key = Key::new(&secret32(GCM_KEY));
    let mut sealer = Sealer::at_invocation(key, MAX_INVOCATIONS - 1);
    let mut last = b"last".to_vec();
    let nonce = sealer
        .seal_in_place_append_tag(b"aad", &mut last)
        .assured("the final permitted invocation seals");
    assert_eq!(&nonce.to_bytes()[4..], &(MAX_INVOCATIONS - 1).to_be_bytes());
    let mut refused = b"refused".to_vec();
    let result = sealer.seal_in_place_append_tag(b"aad", &mut refused);
    assert_eq!(
        result.map_err(|report| *report.current_context()),
        Err(AeadError::InvocationLimitReached)
    );
    assert_eq!(
        refused, b"refused",
        "a refused invocation leaves its plaintext untouched"
    );
}

#[test]
fn gcm_refuses_a_value_shorter_than_its_tag() {
    let key = Key::new(&secret32(GCM_KEY));
    let mut short = vec![0; 15];
    let result = key.open_in_place(Nonce::from_bytes([0; 12]), &[], &mut short);
    assert_eq!(
        result.map_err(|report| *report.current_context()),
        Err(AeadError::SealedValueTooShort { length: 15 })
    );
}

#[test]
fn gcm_with_module_nonces_opens_under_the_nonce_it_returns() {
    // Every published vector opens under the key a random-nonce sealer seals with, so its values
    // are the same AES-256-GCM the vectors pin; the nonce is the module's, not the caller's.
    let secret = secret32(GCM_KEY);
    let mut sealer = RandomNonceSealer::new(&secret);
    let key = Key::new(&secret);
    let plaintext = hex(GCM_PLAINTEXT);
    let mut first = plaintext.clone();
    let first_nonce = sealer
        .seal_in_place_append_tag(b"aad", &mut first)
        .assured("a vector plaintext is far below the limit");
    let mut second = plaintext.clone();
    let second_nonce = sealer
        .seal_in_place_append_tag(b"aad", &mut second)
        .assured("a vector plaintext is far below the limit");
    assert_ne!(
        first_nonce, second_nonce,
        "the module draws a fresh nonce for each invocation"
    );
    assert_ne!(first, second, "two invocations never seal the same bytes");
    assert_eq!(sealer.invocations(), 2);
    for (nonce, mut sealed) in [(first_nonce, first), (second_nonce, second)] {
        let opened = key
            .open_in_place(nonce, b"aad", &mut sealed)
            .assured("a sealed value opens under its key and returned nonce");
        assert_eq!(opened, plaintext.as_slice());
    }
}

#[test]
fn gcm_with_module_nonces_refuses_the_invocation_after_its_limit() {
    let secret = secret32(GCM_KEY);
    let mut sealer = RandomNonceSealer::at_invocation(&secret, MAX_INVOCATIONS - 1);
    let mut last = b"last".to_vec();
    let nonce = sealer
        .seal_in_place_append_tag(b"aad", &mut last)
        .assured("the final permitted invocation seals");
    let opened = Key::new(&secret)
        .open_in_place(nonce, b"aad", &mut last)
        .assured("the final permitted invocation opens");
    assert_eq!(opened, b"last");
    let mut refused = b"refused".to_vec();
    let result = sealer.seal_in_place_append_tag(b"aad", &mut refused);
    assert_eq!(
        result.map_err(|report| *report.current_context()),
        Err(AeadError::InvocationLimitReached)
    );
    assert_eq!(
        refused, b"refused",
        "a refused invocation leaves its plaintext untouched"
    );
    assert_eq!(sealer.invocations(), MAX_INVOCATIONS);
}

#[test]
fn key_wrap_matches_rfc_3394_and_refuses_an_altered_value() {
    let kek = WrappingKey::new(secret32(
        "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
    ));
    let data_key = secret32("00112233445566778899aabbccddeeff000102030405060708090a0b0c0d0e0f");
    let wrapped = kek.wrap(&data_key);
    assert_eq!(
        wrapped.to_bytes().as_slice(),
        hex("28c9f404c4b810f4cbccb35cfb87f8263f5786e2d80ed326cbc7f0e71a99f43bfb988b9b7a02dd21")
            .as_slice()
    );
    let unwrapped = kek.unwrap(&wrapped).assured("the RFC 3394 vector unwraps");
    assert!(unwrapped.constant_time_eq(&data_key));

    let mut altered = wrapped.to_bytes();
    altered[0] ^= 0x80;
    let refused = kek.unwrap(&WrappedKey::from_bytes(altered));
    assert_eq!(
        refused
            .map(|_| ())
            .map_err(|report| *report.current_context()),
        Err(KeyWrapError::IntegrityCheckFailed)
    );
}

#[test]
fn key_wrap_refuses_a_value_wrapped_under_another_key() {
    let wrapped =
        WrappingKey::new(SecretBytes::copy_from(&[1; 32])).wrap(&SecretBytes::copy_from(&[9; 32]));
    let other = WrappingKey::new(SecretBytes::copy_from(&[2; 32]));
    assert!(other.unwrap(&wrapped).is_err());
}

#[test]
fn hmac_matches_rfc_4231() {
    // RFC 4231's keys are 20 and 4 bytes, so the vectors check AWS-LC's HMAC on the RFC's own
    // key bytes first.
    let cases: [(&str, &[u8], &str); 2] = [
        (
            "0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b",
            b"Hi There",
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
        ),
        (
            "4a656665",
            b"what do ya want for nothing?",
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
        ),
    ];
    for (key, message, expected) in cases {
        let tag = aws_lc_rs::hmac::sign(
            &aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA256, &hex(key)),
            message,
        );
        assert_eq!(tag.as_ref(), hex(expected).as_slice());
    }
    // HMAC zero-pads a key shorter than its 64-byte block, so case 1's key zero-extended to the
    // boundary's 32-byte width is the same HMAC key and yields the published tag.
    let mut key = [0; 32];
    key[..20].copy_from_slice(&hex("0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b"));
    let lookup = LookupKey::new(&SecretBytes::copy_from(&key));
    let tag = lookup.tag(b"Hi There");
    assert_eq!(
        tag.as_slice(),
        hex("b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7").as_slice()
    );
    assert!(lookup.verify(b"Hi There", &tag));
    assert!(!lookup.verify(b"Hi there", &tag));
}

#[test]
fn kbkdf_matches_the_nist_acvp_vectors() {
    let short = kdf::derive::<32>(
        &hex("41CEF7C2ACF19D2C47096534FD4AC88A923B9F3C25DFEEF394D9CCDF81AA5B4B"),
        &hex("0D87519FAFD842D87B4F35D0F5E69D20"),
    )
    .assured("the vector secret and output are nonempty");
    assert_eq!(
        short.expose().as_slice(),
        hex("2C355378536935821C7566E1DDDAAEB1CACA0442471BAE0178385591436272CD").as_slice()
    );
    let long = kdf::derive::<128>(
        &hex("40DED4EB53E4D65178644B03C80D0805C06DBF8D609342FD5958FFD0B64E0CD3"),
        &hex("A9A20A1A0BCBE3D144AF117018EE5364"),
    )
    .assured("the vector secret and output are nonempty");
    assert_eq!(
        long.expose().as_slice(),
        hex("138E6019530F122A8B2833CD553FFD4A4A36A1CE544CA990D0131F2B015351806958CFA42AB5E4EC3D32151F4A69A7B490562CEA046923E4ACB68120C078E1BCF5DF7BE0322CF317BA1D02CC16B56AD050310EA20BDDE0EF7C60B615F139DE68DD743BBA15BFBC1ED2540C58C4DEDFEC594403E7B3757A7BAB1EFF4C2CBD6D23").as_slice()
    );
}

#[test]
fn kbkdf_refuses_an_empty_secret_or_output() {
    assert_eq!(
        kdf::derive::<32>(&[], b"input")
            .map(|_| ())
            .map_err(|report| *report.current_context()),
        Err(kdf::KdfError::EmptySecret)
    );
    assert_eq!(
        kdf::derive::<0>(b"secret", b"input")
            .map(|_| ())
            .map_err(|report| *report.current_context()),
        Err(kdf::KdfError::EmptyOutput)
    );
}

#[derive(Debug, bolero::TypeGenerator)]
struct SealCase {
    key: [u8; 32],
    plaintexts: Vec<Vec<u8>>,
    associated_data: Vec<u8>,
    flip: u16,
}

#[test]
fn bolero_gcm_opens_exactly_what_it_sealed_under_distinct_nonces() {
    bolero::check!()
        .with_type::<SealCase>()
        .with_iterations(128)
        .with_max_len(4096)
        .for_each(|case| {
            let mut sealer = Key::new(&SecretBytes::copy_from(&case.key)).into_sealer();
            let mut nonces = std::collections::BTreeSet::new();
            for plaintext in &case.plaintexts {
                let mut buffer = plaintext.clone();
                let nonce = sealer
                    .seal_in_place_append_tag(&case.associated_data, &mut buffer)
                    .assured("bounded generated plaintexts are far below the limit");
                assert!(
                    nonces.insert(nonce.to_bytes()),
                    "a sealer never repeats a nonce"
                );
                let mut altered = buffer.clone();
                let opened = sealer
                    .key()
                    .open_in_place(nonce, &case.associated_data, &mut buffer)
                    .assured("a value opens under the key and nonce that sealed it");
                assert_eq!(opened, plaintext.as_slice());

                let bit = usize::from(case.flip) % (altered.len() * 8);
                altered[bit / 8] ^= 1 << (bit % 8);
                assert!(
                    sealer
                        .key()
                        .open_in_place(nonce, &case.associated_data, &mut altered)
                        .is_err(),
                    "flipping any sealed bit is refused"
                );
                let mut other_data = case.associated_data.clone();
                other_data.push(0);
                let mut original = plaintext.clone();
                let nonce_again = sealer
                    .seal_in_place_append_tag(&case.associated_data, &mut original)
                    .assured("bounded generated plaintexts are far below the limit");
                assert!(nonces.insert(nonce_again.to_bytes()));
                assert!(
                    sealer
                        .key()
                        .open_in_place(nonce_again, &other_data, &mut original)
                        .is_err(),
                    "different associated data is refused"
                );
            }
        });
}

#[test]
fn bolero_gcm_with_module_nonces_opens_exactly_what_it_sealed() {
    bolero::check!()
        .with_type::<SealCase>()
        .with_iterations(128)
        .with_max_len(4096)
        .for_each(|case| {
            let secret = SecretBytes::copy_from(&case.key);
            let mut sealer = RandomNonceSealer::new(&secret);
            let key = Key::new(&secret);
            for (sealed_before, plaintext) in (0_u64..).zip(&case.plaintexts) {
                assert_eq!(sealer.invocations(), sealed_before);
                let mut buffer = plaintext.clone();
                let nonce = sealer
                    .seal_in_place_append_tag(&case.associated_data, &mut buffer)
                    .assured("bounded generated plaintexts are far below the limit");
                let mut altered = buffer.clone();
                let mut other_data = buffer.clone();
                let opened = key
                    .open_in_place(nonce, &case.associated_data, &mut buffer)
                    .assured("a value opens under its key and the nonce the module returned");
                assert_eq!(opened, plaintext.as_slice());

                let bit = usize::from(case.flip) % (altered.len() * 8);
                altered[bit / 8] ^= 1 << (bit % 8);
                assert!(
                    key.open_in_place(nonce, &case.associated_data, &mut altered)
                        .is_err(),
                    "flipping any sealed bit is refused"
                );
                let mut longer = case.associated_data.clone();
                longer.push(0);
                assert!(
                    key.open_in_place(nonce, &longer, &mut other_data).is_err(),
                    "different associated data is refused"
                );
            }
        });
}

#[derive(Debug, bolero::TypeGenerator)]
struct WrapCase {
    kek: [u8; 32],
    data_key: [u8; 32],
    flip: u16,
}

#[test]
fn bolero_key_wrap_restores_the_complete_key_and_refuses_any_altered_bit() {
    bolero::check!()
        .with_type::<WrapCase>()
        .with_iterations(128)
        .with_max_len(128)
        .for_each(|case| {
            let kek = WrappingKey::new(SecretBytes::copy_from(&case.kek));
            let data_key = SecretBytes::copy_from(&case.data_key);
            let wrapped = kek.wrap(&data_key);
            let unwrapped = kek
                .unwrap(&wrapped)
                .assured("a key unwraps under its own KEK");
            assert_eq!(unwrapped.expose(), &case.data_key);

            let mut altered = wrapped.to_bytes();
            let bit = usize::from(case.flip) % (altered.len() * 8);
            altered[bit / 8] ^= 1 << (bit % 8);
            assert!(kek.unwrap(&WrappedKey::from_bytes(altered)).is_err());
        });
}

#[derive(Debug, bolero::TypeGenerator)]
struct DeriveCase {
    secret: Vec<u8>,
    fixed_input: Vec<u8>,
    other_input: Vec<u8>,
}

#[test]
fn bolero_kbkdf_and_hmac_are_deterministic_and_bind_their_input() {
    bolero::check!()
        .with_type::<DeriveCase>()
        .with_iterations(128)
        .with_max_len(4096)
        .for_each(|case| {
            if case.secret.is_empty() {
                assert!(kdf::derive::<32>(&case.secret, &case.fixed_input).is_err());
                return;
            }
            let first = kdf::derive::<32>(&case.secret, &case.fixed_input)
                .assured("a nonempty secret derives");
            let again = kdf::derive::<32>(&case.secret, &case.fixed_input)
                .assured("a nonempty secret derives");
            assert!(first.constant_time_eq(&again));
            let other = kdf::derive::<32>(&case.secret, &case.other_input)
                .assured("a nonempty secret derives");
            assert_eq!(
                first.constant_time_eq(&other),
                case.fixed_input == case.other_input
            );

            let lookup = LookupKey::new(&first);
            let tag = lookup.tag(&case.fixed_input);
            assert!(lookup.verify(&case.fixed_input, &tag));
            assert_eq!(
                lookup.verify(&case.other_input, &tag),
                case.fixed_input == case.other_input
            );
        });
}
