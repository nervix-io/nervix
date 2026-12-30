//! The provisioned index and its effective document mappings.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Checking a single exact index target and how it preserves the emitter's typed values.
//! - **Depends on.** Elasticsearch's resolve-index and get-index replies and Arrow field types.
//! - **Must not know.** How the metadata was fetched, how Arrow values are encoded, or graph policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "checks the external index contract before any bulk create"
    )
)]

use std::collections::BTreeMap;

use arrow_schema::{DataType, TimeUnit};
use error_stack::Report;
use serde::Deserialize;
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Error)]
pub(super) enum MappingError {
    #[error("Elasticsearch returned unreadable index metadata at line {line}, column {column}")]
    Decode { line: usize, column: usize },
    #[error("the Elasticsearch target must be one open ordinary index")]
    WrongTarget,
    #[error("the Elasticsearch index must preserve its original document source")]
    Source,
    #[error("the Elasticsearch index has an ingest pipeline that can change its documents")]
    Pipeline,
    #[error("the Elasticsearch index does not map field '{field}'")]
    MissingField { field: String },
    #[error("Elasticsearch field '{field}' cannot preserve the mapped Plexus type")]
    IncompatibleField { field: String },
}

/// The external distinctions that the document encoder needs after verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FieldEncoding {
    Scalar,
    Keyword { maximum_chars: Option<usize> },
    Date,
    DateNanos,
}

#[derive(Deserialize)]
struct Resolved {
    indices: Vec<ResolvedIndex>,
    aliases: Vec<de::IgnoredAny>,
    data_streams: Vec<de::IgnoredAny>,
}

use serde::de;

#[derive(Deserialize)]
struct ResolvedIndex {
    name: String,
    attributes: Vec<String>,
    data_stream: Option<String>,
}

pub(super) fn verify_target(index: &str, bytes: &[u8]) -> error_stack::Result<(), MappingError> {
    let resolved: Resolved = serde_json::from_slice(bytes).map_err(decode_error)?;
    let [candidate] = resolved.indices.as_slice() else {
        return Err(Report::new(MappingError::WrongTarget));
    };
    if candidate.name != index
        || candidate.data_stream.is_some()
        || !resolved.aliases.is_empty()
        || !resolved.data_streams.is_empty()
        || !candidate
            .attributes
            .iter()
            .any(|attribute| attribute == "open")
    {
        return Err(Report::new(MappingError::WrongTarget));
    }
    Ok(())
}

#[derive(Deserialize)]
struct IndexMetadata {
    mappings: Mappings,
    settings: BTreeMap<String, Value>,
    #[serde(default)]
    defaults: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
struct Mappings {
    #[serde(default, rename = "_source")]
    source: Source,
    #[serde(default, rename = "_routing")]
    routing: Routing,
    #[serde(default)]
    properties: BTreeMap<String, Mapping>,
}

#[derive(Default, Deserialize)]
struct Routing {
    required: bool,
}

#[derive(Default, Deserialize)]
struct Source {
    enabled: Option<bool>,
    mode: Option<String>,
    includes: Option<Value>,
    excludes: Option<Value>,
}

fn decode_error(error: serde_json::Error) -> Report<MappingError> {
    Report::new(MappingError::Decode {
        line: error.line(),
        column: error.column(),
    })
}

impl Source {
    fn stores_original(&self) -> bool {
        self.enabled != Some(false)
            && self
                .mode
                .as_deref()
                .is_none_or(|mode| mode.eq_ignore_ascii_case("stored"))
            && !has_entries(self.includes.as_ref())
            && !has_entries(self.excludes.as_ref())
    }
}

fn has_entries(filter: Option<&Value>) -> bool {
    match filter {
        None => false,
        Some(Value::Array(values)) => !values.is_empty(),
        Some(_) => true,
    }
}

#[derive(Deserialize)]
struct Mapping {
    #[serde(rename = "type")]
    kind: Option<Kind>,
    format: Option<String>,
    ignore_above: Option<usize>,
    ignore_malformed: Option<bool>,
    null_value: Option<Value>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Boolean,
    Binary,
    Keyword,
    Text,
    Byte,
    Short,
    Integer,
    Long,
    UnsignedLong,
    Float,
    Double,
    Date,
    DateNanos,
    #[serde(other)]
    Unsupported,
}

impl IndexMetadata {
    fn setting(&self, name: &str) -> Option<&str> {
        let value = self.settings.get(name).or_else(|| self.defaults.get(name));
        value.and_then(Value::as_str)
    }

    fn verify(&self) -> error_stack::Result<(), MappingError> {
        if self
            .setting("index.mode")
            .is_some_and(|mode| mode != "standard")
            || self.mappings.routing.required
        {
            return Err(Report::new(MappingError::WrongTarget));
        }
        if !self.mappings.source.stores_original()
            || self
                .setting("index.mapping.source.mode")
                .is_some_and(|mode| !mode.eq_ignore_ascii_case("stored"))
        {
            return Err(Report::new(MappingError::Source));
        }
        for key in ["index.default_pipeline", "index.final_pipeline"] {
            if self
                .setting(key)
                .is_some_and(|pipeline| pipeline != "_none")
            {
                return Err(Report::new(MappingError::Pipeline));
            }
        }
        Ok(())
    }

    fn field(
        &self,
        name: &str,
        data_type: &DataType,
    ) -> error_stack::Result<FieldEncoding, MappingError> {
        let Some(mapping) = self.mappings.properties.get(name) else {
            return Err(Report::new(MappingError::MissingField {
                field: name.to_owned(),
            }));
        };
        let ignore_malformed = mapping
            .ignore_malformed
            .unwrap_or_else(|| self.setting("index.mapping.ignore_malformed") == Some("true"));
        if ignore_malformed || mapping.null_value.is_some() {
            return Err(Report::new(MappingError::IncompatibleField {
                field: name.to_owned(),
            }));
        }
        let global_keyword_limit = self
            .setting("index.mapping.ignore_above")
            .and_then(|limit| limit.parse::<usize>().ok());
        let Some(encoding) = mapping.encoding(data_type, global_keyword_limit) else {
            return Err(Report::new(MappingError::IncompatibleField {
                field: name.to_owned(),
            }));
        };
        Ok(encoding)
    }
}

impl Mapping {
    fn encoding(
        &self,
        mut data_type: &DataType,
        global_keyword_limit: Option<usize>,
    ) -> Option<FieldEncoding> {
        while let DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _) = data_type
        {
            data_type = field.data_type();
        }
        match (self.kind?, data_type) {
            (Kind::Boolean, DataType::Boolean)
            | (Kind::Binary, DataType::Binary | DataType::LargeBinary | DataType::BinaryView)
            | (Kind::Text, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
            | (Kind::Byte, DataType::Int8)
            | (Kind::Short, DataType::Int16 | DataType::UInt8)
            | (Kind::Integer, DataType::Int32 | DataType::UInt16)
            | (Kind::Long, DataType::Int64 | DataType::UInt32)
            | (Kind::UnsignedLong, DataType::UInt64)
            | (Kind::Float, DataType::Float32)
            | (Kind::Double, DataType::Float64)
            | (_, DataType::Null) => Some(FieldEncoding::Scalar),
            (Kind::Keyword, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => {
                Some(FieldEncoding::Keyword {
                    maximum_chars: self.ignore_above.or(global_keyword_limit),
                })
            }
            (Kind::Date, DataType::Timestamp(TimeUnit::Nanosecond, _))
                if self.accepts_iso_date() =>
            {
                Some(FieldEncoding::Date)
            }
            (Kind::DateNanos, DataType::Timestamp(TimeUnit::Nanosecond, _))
                if self.accepts_iso_date_nanos() =>
            {
                Some(FieldEncoding::DateNanos)
            }
            _ => None,
        }
    }

    fn accepts_iso_date(&self) -> bool {
        self.format.as_deref().is_none_or(|format| {
            format.split("||").any(|value| {
                matches!(
                    value,
                    "strict_date_optional_time" | "strict_date_optional_time_nanos"
                )
            })
        })
    }

    fn accepts_iso_date_nanos(&self) -> bool {
        self.format.as_deref().is_none_or(|format| {
            format
                .split("||")
                .any(|value| value == "strict_date_optional_time_nanos")
        })
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "compares each name and type in the host-projected Arrow schema")
)]
pub(super) fn verify_mappings<'a>(
    index: &str,
    fields: impl IntoIterator<Item = (&'a str, &'a DataType)>,
    bytes: &[u8],
) -> error_stack::Result<Vec<FieldEncoding>, MappingError> {
    let indices: BTreeMap<String, IndexMetadata> =
        serde_json::from_slice(bytes).map_err(decode_error)?;
    let Some(metadata) = indices.get(index).filter(|_| indices.len() == 1) else {
        return Err(Report::new(MappingError::WrongTarget));
    };
    metadata.verify()?;
    fields
        .into_iter()
        .map(|(name, data_type)| metadata.field(name, data_type))
        .collect()
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks metadata compatibility before a create")
)]
mod tests {
    use meticulous::ResultExt as _;
    use serde_json::json;

    use super::*;

    #[test]
    fn a_metadata_answer_must_name_one_concrete_open_target() {
        let concrete = json!({"indices": [{"name":"readings", "attributes":["open"]}], "aliases":[], "data_streams":[]});
        verify_target(
            "readings",
            &serde_json::to_vec(&concrete).assured("the test result is JSON"),
        )
        .assured("the expected concrete target is open");
        for indices in [
            json!([{"name":"readings", "attributes":["closed"]}]),
            json!([{"name":"readings", "attributes":["open"], "data_stream":"stream"}]),
            json!([{"name":"unrelated", "attributes":["open"]}]),
            json!([{"name":"readings", "attributes":["open"]}, {"name":"other", "attributes":["open"]}]),
        ] {
            let reply = json!({"indices": indices, "aliases":[], "data_streams":[]});
            assert!(
                verify_target("readings", &serde_json::to_vec(&reply).assured("JSON")).is_err()
            );
        }
    }

    #[test]
    fn mapping_verification_refuses_wrong_types_and_configuration_that_changes_source() {
        let valid = json!({"readings": {
            "mappings": {"properties": {
                "number": {"type": "unsigned_long"},
                "instant": {"type": "date_nanos"},
            }},
            "settings": {"index.mode":"standard"},
            "defaults": {"index.default_pipeline":"_none", "index.mapping.source.mode":"STORED"},
        }});
        let date = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
        let fields = [("number", &DataType::UInt64), ("instant", &date)];
        let metadata =
            |value: &Value| serde_json::to_vec(value).assured("the test metadata is JSON");
        assert_eq!(
            verify_mappings("readings", fields, &metadata(&valid))
                .assured("the stored types are compatible"),
            [FieldEncoding::Scalar, FieldEncoding::DateNanos]
        );
        for (key, value) in [
            ("index.mapping.source.mode", "synthetic"),
            ("index.final_pipeline", "rewrites_fields"),
            ("index.mode", "time_series"),
            ("index.mapping.ignore_malformed", "true"),
        ] {
            let mut changed = valid.clone();
            changed["readings"]["settings"][key] = json!(value);
            assert!(verify_mappings("readings", fields, &metadata(&changed)).is_err());
        }
        assert!(
            verify_mappings(
                "readings",
                [("number", &DataType::Int64)],
                &metadata(&valid)
            )
            .is_err()
        );
        assert!(
            verify_mappings(
                "readings",
                [("missing", &DataType::Boolean)],
                &metadata(&valid)
            )
            .is_err()
        );
    }
}
