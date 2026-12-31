//! Backing-index evidence for a standard Elasticsearch data stream.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The exact stream identity and the backing indices reported by Elasticsearch.
//! - **Depends on.** The read-only get-data-stream API and the maintained JSON decoder.
//! - **Must not know.** HTTP transport, bulk outcomes or graph lifecycle.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "checks the external data stream identity")
)]

use std::collections::BTreeSet;

use error_stack::Report;
use nervix_connector_elasticsearch_declarations::DATA_STREAM_TIMESTAMP;
use nervix_models::ElasticsearchIndexName;
use serde::Deserialize;
use thiserror::Error;

#[derive(Debug, Error)]
pub(super) enum StreamError {
    #[error(
        "Elasticsearch returned unreadable data stream metadata at line {line}, column {column}"
    )]
    Decode { line: usize, column: usize },
    #[error("the Elasticsearch target must be one standard data stream")]
    WrongTarget,
    #[error("the Elasticsearch data stream did not identify distinct standard backing indices")]
    BackingIndices,
    #[error("the new Elasticsearch write index has different field encodings")]
    ChangedMapping,
}

#[derive(Deserialize)]
struct StreamResponse {
    data_streams: Vec<Stream>,
}

#[derive(Deserialize)]
struct Stream {
    name: String,
    timestamp_field: TimestampField,
    index_mode: Option<IndexMode>,
    indices: Vec<BackingIndex>,
}

#[derive(Deserialize)]
struct TimestampField {
    name: String,
}

#[derive(Deserialize)]
struct BackingIndex {
    index_name: String,
    index_mode: Option<IndexMode>,
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum IndexMode {
    Standard,
    #[serde(other)]
    Unsupported,
}

/// A point-in-time response only. It can corroborate a bulk reply but cannot establish that an
/// index absent from a later response never belonged to the stream.
pub(super) struct StreamSnapshot {
    write_index: String,
    backing_indices: BTreeSet<String>,
}

impl StreamSnapshot {
    pub(super) fn decode(stream: &str, bytes: &[u8]) -> error_stack::Result<Self, StreamError> {
        let response: StreamResponse = serde_json::from_slice(bytes).map_err(|error| {
            Report::new(StreamError::Decode {
                line: error.line(),
                column: error.column(),
            })
        })?;
        let mut streams = response.data_streams.into_iter();
        let (Some(candidate), None) = (streams.next(), streams.next()) else {
            return Err(Report::new(StreamError::WrongTarget));
        };
        if candidate.name != stream
            || candidate.timestamp_field.name != DATA_STREAM_TIMESTAMP.key
            || candidate.index_mode == Some(IndexMode::Unsupported)
        {
            return Err(Report::new(StreamError::WrongTarget));
        }
        // Elasticsearch documents the final entry as the write index. The names do not encode
        // ordering that a client can rely on.
        let Some(write_index) = candidate.indices.last() else {
            return Err(Report::new(StreamError::BackingIndices));
        };
        let write_index = write_index.index_name.clone();
        let mut backing_indices = BTreeSet::new();
        for backing in candidate.indices {
            if backing.index_mode == Some(IndexMode::Unsupported)
                || ElasticsearchIndexName::parse(&backing.index_name).is_err()
                || !backing_indices.insert(backing.index_name)
            {
                return Err(Report::new(StreamError::BackingIndices));
            }
        }
        Ok(Self {
            write_index,
            backing_indices,
        })
    }

    pub(super) fn into_write_index(self) -> String {
        self.write_index
    }

    pub(super) fn contains(&self, index: &str) -> bool {
        self.backing_indices.contains(index)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "exercises stream metadata validation")
)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};

    use super::*;

    #[test]
    fn the_final_metadata_entry_is_the_write_index_even_if_its_name_sorts_first() {
        let metadata =
            br#"{"data_streams":[{"name":"readings","timestamp_field":{"name":"@timestamp"},
            "index_mode":"standard","indices":[{"index_name":".renamed-z"},
            {"index_name":".renamed-a","index_mode":"standard"}]}]}"#;
        let snapshot = StreamSnapshot::decode("readings", metadata)
            .assured("the exact stream has two distinct backing indices");
        assert_eq!(snapshot.write_index, ".renamed-a");
        assert!(snapshot.contains(".renamed-z"));
        assert!(!snapshot.contains(".ds-readings-unverified"));
    }

    #[test]
    fn missing_ambiguous_incompatible_and_other_streams_are_refused() {
        for metadata in [
            r#"{"data_streams":[]}"#,
            r#"{"data_streams":[{"name":"other","timestamp_field":{"name":"@timestamp"},"indices":[{"index_name":"backing"}]}]}"#,
            r#"{"data_streams":[{"name":"readings","timestamp_field":{"name":"received"},"indices":[{"index_name":"backing"}]}]}"#,
            r#"{"data_streams":[{"name":"readings","timestamp_field":{"name":"@timestamp"},"index_mode":"time_series","indices":[{"index_name":"backing"}]}]}"#,
            r#"{"data_streams":[{"name":"readings","timestamp_field":{"name":"@timestamp"},"indices":[{"index_name":"backing","index_mode":"logsdb"}]}]}"#,
            r#"{"data_streams":[{"name":"readings","timestamp_field":{"name":"@timestamp"},"indices":[]}]}"#,
            r#"{"data_streams":[{"name":"readings","timestamp_field":{"name":"@timestamp"},"indices":[{"index_name":"backing"},{"index_name":"backing"}]}]}"#,
            r#"{"data_streams":[{"name":"readings","timestamp_field":{"name":"@timestamp"},"indices":[{"index_name":"a,b"}]}]}"#,
        ] {
            assert!(StreamSnapshot::decode("readings", metadata.as_bytes()).is_err());
        }
    }

    #[test]
    fn bolero_an_accepted_metadata_reply_proves_only_its_exact_backing_indices() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(4096)
            .for_each(|bytes: &[u8]| {
                let Ok(snapshot) = StreamSnapshot::decode("readings", bytes) else {
                    return;
                };
                let reply: serde_json::Value = serde_json::from_slice(bytes)
                    .assured("accepted metadata is one complete JSON reply");
                let streams = reply["data_streams"]
                    .as_array()
                    .assured("metadata enumerates streams");
                assert_eq!(streams.len(), 1);
                let stream = &streams[0];
                assert_eq!(stream["name"], "readings");
                assert_eq!(stream["timestamp_field"]["name"], "@timestamp");
                assert!(stream["index_mode"].is_null() || stream["index_mode"] == "standard");
                let backing = stream["indices"]
                    .as_array()
                    .assured("the stream enumerates its backing indices");
                let expected = backing.last().assured("a stream has a write index");
                assert_eq!(
                    expected["index_name"].as_str(),
                    Some(snapshot.write_index.as_str())
                );
                assert_eq!(snapshot.backing_indices.len(), backing.len());
                for index in backing {
                    assert!(index["index_mode"].is_null() || index["index_mode"] == "standard");
                    let name = index["index_name"]
                        .as_str()
                        .assured("a backing index supplies an exact name");
                    assert!(snapshot.contains(name));
                    assert!(!name.contains(['*', '?', ',', ' ']) && !name.is_empty());
                }
            });
    }
}
