//! Bounded properties of the provider: the canonical derivation input, the document's limits and
//! the exact failure class of each generation a replacement adopts, keeps, drops or refuses.

use std::collections::{BTreeMap, BTreeSet};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::secret::SecretBytes;
use nervix_primitives::sync::Arc;

use crate::{
    DocumentError, DocumentLimits, KeyKind, Name, Selector, SelectorComponent, SelectorValue,
    Unavailability,
    document::{Document, KeyAddress},
    keyset::{KeySet, Material, Refusal, Resolved, ResolvedKey},
};

#[derive(Debug, Clone, bolero::TypeGenerator)]
enum GeneratedValue {
    Text(String),
    Bytes(Vec<u8>),
    Signed(i64),
    Unsigned(u64),
    Boolean(bool),
}

fn selector(components: &[(String, GeneratedValue)]) -> Option<Selector> {
    let mut typed = Vec::new();
    for (field, value) in components {
        let field = Name::new(field).ok()?;
        let value = match value.clone() {
            GeneratedValue::Text(text) => SelectorValue::Text(text),
            GeneratedValue::Bytes(bytes) => SelectorValue::Bytes(bytes),
            GeneratedValue::Signed(value) => SelectorValue::Signed(value),
            GeneratedValue::Unsigned(value) => SelectorValue::Unsigned(value),
            GeneratedValue::Boolean(value) => SelectorValue::Boolean(value),
        };
        typed.push(SelectorComponent { field, value });
    }
    Selector::new(typed).ok()
}

/// The test-only reader of the canonical encoding: every byte is consumed and every component is
/// returned with its exact type, so an encoding is lossless when this returns the original.
fn decode(mut encoded: &[u8]) -> Option<Vec<SelectorComponent>> {
    fn take<'bytes>(encoded: &mut &'bytes [u8], length: usize) -> Option<&'bytes [u8]> {
        let (taken, rest) = encoded.split_at_checked(length)?;
        *encoded = rest;
        Some(taken)
    }
    let count = *take(&mut encoded, 1)?.first()?;
    let mut components = Vec::new();
    for _ in 0..count {
        let field_length = usize::from(*take(&mut encoded, 1)?.first()?);
        let field = Name::new(std::str::from_utf8(take(&mut encoded, field_length)?).ok()?).ok()?;
        let tag = *take(&mut encoded, 1)?.first()?;
        let value = match tag {
            1 | 2 => {
                let length: [u8; 2] = take(&mut encoded, 2)?.try_into().ok()?;
                let bytes = take(&mut encoded, usize::from(u16::from_be_bytes(length)))?.to_vec();
                if tag == 1 {
                    SelectorValue::Text(String::from_utf8(bytes).ok()?)
                } else {
                    SelectorValue::Bytes(bytes)
                }
            }
            3 => SelectorValue::Signed(i64::from_be_bytes(take(&mut encoded, 8)?.try_into().ok()?)),
            4 => {
                SelectorValue::Unsigned(u64::from_be_bytes(take(&mut encoded, 8)?.try_into().ok()?))
            }
            5 => match take(&mut encoded, 1)?.first()? {
                0 => SelectorValue::Boolean(false),
                1 => SelectorValue::Boolean(true),
                _ => return None,
            },
            _ => return None,
        };
        components.push(SelectorComponent { field, value });
    }
    encoded.is_empty().then_some(components)
}

#[test]
fn bolero_selector_encoding_is_lossless_and_canonical() {
    bolero::check!()
        .with_type::<(Vec<(String, GeneratedValue)>, Vec<(String, GeneratedValue)>)>()
        .with_iterations(256)
        .with_max_len(4096)
        .for_each(|(left, right)| {
            let (Some(left), Some(right)) = (selector(left), selector(right)) else {
                return;
            };
            assert_eq!(
                decode(left.encoded()).as_deref(),
                Some(left.components()),
                "the encoding returns every component with its exact type"
            );
            assert!(left.encoded().len() <= crate::derivation::MAX_SELECTOR_BYTES);
            assert_eq!(
                left.encoded() == right.encoded(),
                left.components() == right.components(),
                "equal encodings exactly for equal selectors"
            );
        });
}

#[derive(Debug, bolero::TypeGenerator)]
struct LimitCase {
    keys: u8,
    generations_per_key: u8,
    metadata: bool,
    max_entries: u16,
    max_document_bytes: u16,
}

#[test]
fn bolero_document_limits_refuse_exactly_beyond_their_bounds() {
    bolero::check!()
        .with_type::<LimitCase>()
        .with_iterations(256)
        .with_max_len(64)
        .for_each(|case| {
            let keys = case.keys % 8;
            let generations = case.generations_per_key % 8 + 1;
            let mut members = Vec::new();
            for key in 0..keys {
                let mut generation_members = Vec::new();
                for generation in 0..generations {
                    generation_members
                        .push(format!(r#""g{generation}": {{"secret": {{"env": "E"}}}}"#));
                }
                members.push(format!(
                    r#""k{key}": {{"active": "g0", "generations": {{{}}}}}"#,
                    generation_members.join(", ")
                ));
            }
            let metadata = if case.metadata {
                r#""metadata": {"secret": {"env": "M"}}, "#
            } else {
                ""
            };
            let text = format!(
                r#"{{"scope": "s", {metadata}"dictionary": {{{}}}}}"#,
                members.join(", ")
            );
            let limits = DocumentLimits {
                max_document_bytes: u64::from(case.max_document_bytes),
                max_entries: u64::from(case.max_entries % 80),
            };
            let entries = u64::from(keys) * u64::from(generations) + u64::from(case.metadata);
            let length = u64::try_from(text.len()).assured("a short document");
            let parsed = Document::parse(text.as_bytes(), &limits)
                .map(|document| document.keys.len())
                .map_err(|report| report.current_context().clone());
            if length > limits.max_document_bytes {
                assert_eq!(
                    parsed,
                    Err(DocumentError::TooLarge {
                        length,
                        limit: limits.max_document_bytes
                    })
                );
            } else if entries > limits.max_entries {
                assert_eq!(
                    parsed,
                    Err(DocumentError::TooManyEntries {
                        count: entries,
                        limit: limits.max_entries
                    })
                );
            } else {
                assert_eq!(parsed, Ok(usize::from(keys)));
            }
        });
}

/// What a check reads for one generation.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum Read {
    Secret(bool),
    Missing,
    Denied,
    Invalid,
}

#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
struct GenerationCase {
    held: Option<bool>,
    read: Read,
}

fn material(secret: bool) -> Material {
    Material::Available(Arc::new(SecretBytes::copy_from(
        &[if secret { 0xb } else { 0xa }; 32],
    )))
}

fn read_material(read: Read) -> Material {
    match read {
        Read::Secret(secret) => material(secret),
        Read::Missing => Material::Unavailable(Unavailability::SourceUnreachable),
        Read::Denied => Material::Unavailable(Unavailability::AccessDenied),
        Read::Invalid => Material::Unavailable(Unavailability::InvalidMaterial),
    }
}

fn resolved(generations: BTreeMap<Name, Material>) -> Resolved {
    let mut keys = BTreeMap::new();
    let active = generations
        .keys()
        .next()
        .cloned()
        .assured("the generator makes at least one generation");
    keys.insert(
        KeyAddress {
            kind: KeyKind::Dictionary,
            name: Name::new("entry").assured("valid"),
        },
        ResolvedKey {
            active,
            generations,
        },
    );
    Resolved {
        scope: Name::new("scope").assured("valid"),
        metadata: Some(Material::Available(Arc::new(SecretBytes::copy_from(
            &[1; 32],
        )))),
        keys,
        files: BTreeSet::new(),
    }
}

/// The model of one generation after a replacement: its bytes, or why it is unavailable, or
/// `None` when the replacement is refused whole.
fn model(case: GenerationCase) -> Option<Result<bool, Unavailability>> {
    match (case.read, case.held) {
        (Read::Secret(secret), Some(held)) if secret != held => None,
        (Read::Secret(secret), _) => Some(Ok(secret)),
        (Read::Invalid, Some(held)) => Some(Ok(held)),
        (Read::Invalid, None) => Some(Err(Unavailability::InvalidMaterial)),
        (Read::Missing, _) => Some(Err(Unavailability::SourceUnreachable)),
        (Read::Denied, _) => Some(Err(Unavailability::AccessDenied)),
    }
}

#[test]
fn bolero_replacement_keeps_drops_or_refuses_each_generation_by_its_class() {
    bolero::check!()
        .with_type::<Vec<GenerationCase>>()
        .with_iterations(256)
        .with_max_len(256)
        .for_each(|cases| {
            let cases = &cases[..cases.len().min(8)];
            if cases.is_empty() {
                return;
            }
            let names: Vec<Name> = (0..cases.len())
                .map(|index| Name::new(&format!("g{index}")).assured("valid"))
                .collect();
            let mut held = BTreeMap::new();
            for (name, case) in names.iter().zip(cases) {
                let held_material = match case.held {
                    Some(secret) => material(secret),
                    None => Material::Unavailable(Unavailability::InvalidMaterial),
                };
                held.insert(name.clone(), held_material);
            }
            let current = KeySet::adopt(resolved(held), None).assured("the first set adopts");
            let mut replacement = BTreeMap::new();
            for (name, case) in names.iter().zip(cases) {
                replacement.insert(name.clone(), read_material(case.read));
            }
            let adopted = KeySet::adopt(resolved(replacement), Some(&current));
            let expected: Option<Vec<_>> = cases.iter().copied().map(model).collect();
            let Some(expected) = expected else {
                assert!(matches!(
                    adopted
                        .map(|_| ())
                        .map_err(|report| report.current_context().clone()),
                    Err(Refusal::GenerationChanged { .. })
                ));
                return;
            };
            let adopted = adopted.assured("no generation changed its bytes");
            let entry = Name::new("entry").assured("valid");
            for (name, outcome) in names.iter().zip(expected) {
                let observed = adopted.generation_material(&entry, name);
                match outcome {
                    Ok(secret) => {
                        let bytes = observed
                            .available()
                            .assured("the model keeps or reads the bytes");
                        let expected = material(secret);
                        let expected = expected.available().assured("constructed available");
                        assert!(bytes.constant_time_eq(expected));
                    }
                    Err(class) => assert_eq!(observed.class(), Some(class)),
                }
            }
        });
}
