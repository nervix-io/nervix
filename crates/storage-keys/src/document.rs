//! The operator's key document: one JSON object naming the scope, the metadata authority, single
//! keys, dictionary entries and derivation roots, each with immutable generations and an active
//! one, and where each secret lives.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Decoding the document with serde_json, its bounds and its validation into typed
//!   definitions with unresolved secret sources.
//! - **Depends on.** serde_json, validated names and typed reports.
//! - **Must not know.** Secret bytes, files, environments, providers or runtime policy.
//!
//! A refusal never carries text of the document: serde_json reports only its category and
//! position, since an error message could quote a value, and every other refusal names only the
//! section, key and generation it concerns.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    path::PathBuf,
};

use error_stack::{Report, Result};
use meticulous::{OptionExt as _, ResultExt as _};
use serde::{
    Deserialize, Deserializer,
    de::{MapAccess, Visitor},
};
use thiserror::Error;
use zeroize::Zeroizing;

use crate::{derivation::KeyKind, names::Name};

/// The bounds one node applies to the documents it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DocumentLimits {
    /// The largest document, in bytes, read before parsing.
    pub max_document_bytes: u64,
    /// The most secrets one document names: every generation, and the metadata secret.
    pub max_entries: u64,
}

/// Where one secret lives. Effective configuration shows the reference, never the value.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum SecretSource {
    /// The secret written inline, as standard base64 of its 32 bytes. Every copy of the text is
    /// cleared when it is dropped.
    Base64(#[serde(deserialize_with = "zeroizing_text")] Zeroizing<String>),
    /// An environment variable holding the base64 secret, read when the process started.
    Env(String),
    /// A file holding the base64 secret, optionally followed by one line ending.
    File(PathBuf),
}

/// Read an inline secret's text into a cell that clears it when dropped.
fn zeroizing_text<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Zeroizing<String>, D::Error> {
    String::deserialize(deserializer).map(Zeroizing::new)
}

impl fmt::Debug for SecretSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Base64(_) => formatter.write_str("Base64(redacted)"),
            Self::Env(name) => formatter.debug_tuple("Env").field(name).finish(),
            Self::File(path) => formatter.debug_tuple("File").field(path).finish(),
        }
    }
}

impl fmt::Display for SecretSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Base64(_) => formatter.write_str("inline (redacted)"),
            Self::Env(name) => write!(formatter, "env:{name}"),
            Self::File(path) => write!(formatter, "file:{}", path.display()),
        }
    }
}

/// One object's members in written order, duplicates included, so validation refuses a
/// duplicate name instead of serde keeping the last.
pub(crate) struct Members<V>(pub(crate) Vec<(String, V)>);

impl<V> Default for Members<V> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<'de, V: Deserialize<'de>> Deserialize<'de> for Members<V> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct MembersVisitor<V>(std::marker::PhantomData<V>);

        impl<'de, V: Deserialize<'de>> Visitor<'de> for MembersVisitor<V> {
            type Value = Members<V>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an object of named members")
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                mut access: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut members = Vec::new();
                while let Some(member) = access.next_entry::<String, V>()? {
                    members.push(member);
                }
                Ok(Members(members))
            }
        }

        deserializer.deserialize_map(MembersVisitor(std::marker::PhantomData))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDocument {
    scope: String,
    #[serde(default)]
    metadata: Option<RawSecretHolder>,
    #[serde(default)]
    single: Members<RawKey>,
    #[serde(default)]
    dictionary: Members<RawKey>,
    #[serde(default)]
    roots: Members<RawKey>,
}

/// One `{"secret": ...}` member: where a key's secret lives.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawSecretHolder {
    pub(crate) secret: SecretSource,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawKey {
    active: String,
    generations: Members<RawSecretHolder>,
}

/// Which part of the document a refusal concerns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Location {
    Scope,
    Key {
        kind: KeyKind,
        name: String,
    },
    Generation {
        kind: KeyKind,
        key: String,
        generation: String,
    },
}

impl fmt::Display for Location {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Scope => formatter.write_str("scope"),
            Self::Key { kind, name } => write!(formatter, "{} {name:?}", kind.as_ref()),
            Self::Generation {
                kind,
                key,
                generation,
            } => write!(
                formatter,
                "{} {key:?} generation {generation:?}",
                kind.as_ref()
            ),
        }
    }
}

/// serde_json's category of a syntax or shape error, without its message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum SyntaxCategory {
    Syntax,
    Shape,
    Truncated,
}

impl SyntaxCategory {
    /// The category of one serde_json refusal. serde_json's message can quote the text it read,
    /// which may hold a secret, so a refusal keeps only this category and the error's position.
    pub(crate) fn of(error: &serde_json::Error) -> Self {
        match error.classify() {
            serde_json::error::Category::Eof => Self::Truncated,
            serde_json::error::Category::Data => Self::Shape,
            serde_json::error::Category::Syntax | serde_json::error::Category::Io => Self::Syntax,
        }
    }
}

/// Why a document was refused.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DocumentError {
    #[error("a key document of {length} bytes exceeds the {limit}-byte limit")]
    TooLarge { length: u64, limit: u64 },
    #[error("the key document is not valid JSON of the key document's shape ({}) at line {line}, column {column}", category.as_ref())]
    Syntax {
        category: SyntaxCategory,
        line: usize,
        column: usize,
    },
    #[error("the key document names {count} secrets, more than the {limit} allowed")]
    TooManyEntries { count: u64, limit: u64 },
    #[error("the {location} has an invalid name")]
    InvalidName { location: Location },
    #[error("the {location} is named twice")]
    Duplicate { location: Location },
    #[error("the {location} has no generations")]
    NoGenerations { location: Location },
    #[error("the {location} names active generation {active:?}, which it does not define")]
    UnknownActive { location: Location, active: String },
}

/// The address of one configured key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyAddress {
    pub kind: KeyKind,
    pub name: Name,
}

/// One configured key: its immutable generations and the one new writes use.
#[derive(Debug)]
pub struct KeyDefinition {
    pub active: Name,
    pub generations: BTreeMap<Name, SecretSource>,
}

/// A validated document whose secrets are still references.
#[derive(Debug)]
pub struct Document {
    pub scope: Name,
    pub metadata: Option<SecretSource>,
    pub keys: BTreeMap<KeyAddress, KeyDefinition>,
}

impl Document {
    /// The files that supply this document's secrets.
    pub(crate) async fn secret_files(&self) -> BTreeSet<PathBuf> {
        let mut files = BTreeSet::new();
        if let Some(SecretSource::File(path)) = &self.metadata {
            files.insert(path.clone());
        }
        for key in self.keys.values() {
            for source in key.generations.values() {
                nervix_primitives::task::consume_budget().await;
                if let SecretSource::File(path) = source {
                    files.insert(path.clone());
                }
            }
        }
        files
    }

    /// Decode and validate one document's complete bytes against the node's limits.
    pub fn parse(bytes: &[u8], limits: &DocumentLimits) -> Result<Self, DocumentError> {
        let length = u64::try_from(bytes.len())
            .assured("every supported target addresses memory with at most 64 bits");
        if length > limits.max_document_bytes {
            return Err(Report::new(DocumentError::TooLarge {
                length,
                limit: limits.max_document_bytes,
            }));
        }
        let error = match serde_json::from_slice::<RawDocument>(bytes) {
            Ok(raw) => return raw.validate(limits),
            Err(error) => error,
        };
        Err(Report::new(DocumentError::Syntax {
            category: SyntaxCategory::of(&error),
            line: error.line(),
            column: error.column(),
        }))
    }
}

impl RawDocument {
    fn validate(self, limits: &DocumentLimits) -> Result<Document, DocumentError> {
        let count = self.entry_count();
        if count > limits.max_entries {
            return Err(Report::new(DocumentError::TooManyEntries {
                count,
                limit: limits.max_entries,
            }));
        }
        let scope = Name::new(&self.scope).map_err(|report| {
            report.change_context(DocumentError::InvalidName {
                location: Location::Scope,
            })
        })?;
        let mut keys = BTreeMap::new();
        for (kind, section) in [
            (KeyKind::Single, self.single),
            (KeyKind::Dictionary, self.dictionary),
            (KeyKind::Root, self.roots),
        ] {
            for (name, key) in section.0 {
                let location = Location::Key {
                    kind,
                    name: name.clone(),
                };
                let validated = Name::new(&name).map_err(|report| {
                    report.change_context(DocumentError::InvalidName {
                        location: location.clone(),
                    })
                })?;
                let definition = key.validate(kind, &name)?;
                let address = KeyAddress {
                    kind,
                    name: validated,
                };
                if keys.insert(address, definition).is_some() {
                    return Err(Report::new(DocumentError::Duplicate { location }));
                }
            }
        }
        Ok(Document {
            scope,
            metadata: self.metadata.map(|holder| holder.secret),
            keys,
        })
    }

    fn entry_count(&self) -> u64 {
        let mut count = u64::from(self.metadata.is_some());
        for section in [&self.single, &self.dictionary, &self.roots] {
            for (_, key) in &section.0 {
                let generations = u64::try_from(key.generations.0.len())
                    .assured("every supported target addresses memory with at most 64 bits");
                count = count
                    .checked_add(generations)
                    .assured("a parsed document's members each occupy memory, far fewer than 2^64");
            }
        }
        count
    }
}

impl RawKey {
    fn validate(self, kind: KeyKind, key: &str) -> Result<KeyDefinition, DocumentError> {
        let key_location = Location::Key {
            kind,
            name: key.to_owned(),
        };
        if self.generations.0.is_empty() {
            return Err(Report::new(DocumentError::NoGenerations {
                location: key_location,
            }));
        }
        let mut generations = BTreeMap::new();
        for (generation, holder) in self.generations.0 {
            let location = Location::Generation {
                kind,
                key: key.to_owned(),
                generation: generation.clone(),
            };
            let name = Name::new(&generation).map_err(|report| {
                report.change_context(DocumentError::InvalidName {
                    location: location.clone(),
                })
            })?;
            if generations.insert(name, holder.secret).is_some() {
                return Err(Report::new(DocumentError::Duplicate { location }));
            }
        }
        let active = match Name::new(&self.active) {
            Ok(active) if generations.contains_key(&active) => active,
            _ => {
                return Err(Report::new(DocumentError::UnknownActive {
                    location: key_location,
                    active: self.active,
                }));
            }
        };
        Ok(KeyDefinition {
            active,
            generations,
        })
    }
}
