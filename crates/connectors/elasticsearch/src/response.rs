//! Per-document outcomes from Elasticsearch's Bulk API.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Checking each bulk item against the create that occupies its request position,
//!   retaining the verified prefix of an interrupted answer and interpreting stable service codes.
//! - **Depends on.** Serde's JSON decoder and the Elasticsearch Bulk API's typed result fields.
//! - **Must not know.** Arrow, the HTTP connection, retries, graph state or producer settlement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "checks answers from Elasticsearch's create transport"
    )
)]

use std::fmt;

use nervix_connector_elasticsearch_declarations::admits_document_id_size;
use serde::{Deserialize, de};

/// Reasons an upstream bulk answer could not settle every position it was expected to answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReplyShape {
    Complete,
    Incomplete,
    Invalid,
}

/// An item's independently confirmed fate. A shortfall still means its create was applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ItemOutcome {
    Created { shard_shortfall: bool },
    Refused(ServiceFailure),
}

/// What Elasticsearch said about one item, or the request that it could not begin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ServiceFailure {
    pub(super) status: u16,
    code: String,
}

/// Stable error classes at the Elasticsearch boundary. An unrecognized answer is uncertain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FailureKind {
    Rejected,
    Misconfigured,
    Retry,
    DestinationLimit,
    Uncertain,
}

impl ServiceFailure {
    fn from_wire(status: u16, error: ErrorObject) -> Option<Self> {
        let code = error.code;
        if code.is_empty() || code.len() > 96 {
            return None;
        }
        if !code
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        {
            return None;
        }
        Some(Self { status, code })
    }

    /// A stable identifier intended for telemetry. Elasticsearch's reason and document values
    /// never leave the decoder.
    pub(super) fn code(&self) -> &str {
        &self.code
    }

    pub(super) fn kind(&self) -> FailureKind {
        match (self.status, self.code.as_str()) {
            (409, "version_conflict_engine_exception")
            | (400, "document_parsing_exception" | "mapper_parsing_exception") => {
                FailureKind::Rejected
            }
            (401 | 403, "security_exception")
            | (404, "index_not_found_exception" | "resource_not_found_exception")
            | (400, "strict_dynamic_mapping_exception" | "invalid_index_name_exception")
            | (403, "cluster_block_exception") => FailureKind::Misconfigured,
            (
                429,
                "es_rejected_execution_exception"
                | "too_many_requests_exception"
                | "circuit_breaking_exception",
            )
            | (503, "unavailable_shards_exception") => FailureKind::Retry,
            (413, "content_too_long_exception" | "request_entity_too_large_exception") => {
                FailureKind::DestinationLimit
            }
            _ => FailureKind::Uncertain,
        }
    }

    pub(super) fn decode_request_error(status: u16, bytes: &[u8]) -> Option<Self> {
        let response: ErrorReply = serde_json::from_slice(bytes).ok()?;
        if response.status != status {
            return None;
        }
        Self::from_wire(status, response.error)
    }
}

#[derive(Deserialize)]
struct ErrorReply {
    status: u16,
    error: ErrorObject,
}

#[derive(Deserialize)]
struct ErrorObject {
    #[serde(rename = "type")]
    code: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BulkItem {
    create: CreateItem,
}

#[derive(Deserialize)]
struct CreateItem {
    #[serde(rename = "_index")]
    index: String,
    #[serde(rename = "_id")]
    id: Option<String>,
    status: u16,
    result: Option<CreateResult>,
    #[serde(rename = "_shards")]
    shards: Option<Shards>,
    error: Option<ErrorObject>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum CreateResult {
    Created,
}

#[derive(Deserialize)]
struct Shards {
    total: u32,
    successful: u32,
    failed: u32,
}

impl CreateItem {
    fn verify(self, index: &str, expected_id: Option<&str>) -> Option<ItemOutcome> {
        if self.index != index {
            return None;
        }
        if let Some(expected) = expected_id
            && self.id.as_deref() != Some(expected)
        {
            return None;
        }
        match (self.status, self.result, self.shards, self.error) {
            (201, Some(CreateResult::Created), Some(shards), None) => {
                let accounted = shards.successful.checked_add(shards.failed)?;
                if shards.successful == 0 || accounted > shards.total {
                    return None;
                }
                if !self.id.is_some_and(|id| admits_document_id_size(id.len())) {
                    return None;
                }
                Some(ItemOutcome::Created {
                    shard_shortfall: shards.successful < shards.total,
                })
            }
            (400..=599, None, _, Some(error)) => {
                ServiceFailure::from_wire(self.status, error).map(ItemOutcome::Refused)
            }
            _ => None,
        }
    }
}

/// The checked prefix and the shape of the bulk reply that carried it.
pub(super) struct BulkReply {
    pub(super) items: Vec<ItemOutcome>,
    pub(super) shape: ReplyShape,
}

struct ReplyVisitor<'a, 'answer> {
    index: &'a str,
    ids: &'a [Option<&'a str>],
    items: &'answer mut Vec<ItemOutcome>,
}

impl<'de> de::Visitor<'de> for ReplyVisitor<'_, '_> {
    type Value = bool;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an Elasticsearch bulk reply with an items array and errors flag")
    }

    fn visit_map<M: de::MapAccess<'de>>(self, mut fields: M) -> Result<Self::Value, M::Error> {
        let mut saw_items = false;
        let mut errors = None;
        while let Some(field) = fields.next_key::<ReplyField>()? {
            match field {
                ReplyField::Items => {
                    if saw_items {
                        return Err(de::Error::duplicate_field("items"));
                    }
                    saw_items = true;
                    fields.next_value_seed(ItemParser {
                        index: self.index,
                        ids: self.ids,
                        items: self.items,
                    })?;
                }
                ReplyField::Errors => {
                    if errors.is_some() {
                        return Err(de::Error::duplicate_field("errors"));
                    }
                    errors = Some(fields.next_value::<bool>()?);
                }
                ReplyField::Other => {
                    fields.next_value::<de::IgnoredAny>()?;
                }
            }
        }
        if !saw_items {
            return Err(de::Error::missing_field("items"));
        }
        errors.ok_or_else(|| de::Error::missing_field("errors"))
    }
}

#[derive(Deserialize)]
#[serde(field_identifier, rename_all = "lowercase")]
enum ReplyField {
    Items,
    Errors,
    #[serde(other)]
    Other,
}

struct ItemParser<'a, 'answer> {
    index: &'a str,
    ids: &'a [Option<&'a str>],
    items: &'answer mut Vec<ItemOutcome>,
}

impl<'de> de::DeserializeSeed<'de> for ItemParser<'_, '_> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(self, source: D) -> Result<Self::Value, D::Error> {
        source.deserialize_seq(self)
    }
}

impl<'de> de::Visitor<'de> for ItemParser<'_, '_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("bulk create items in request order")
    }

    fn visit_seq<S: de::SeqAccess<'de>>(self, mut sequence: S) -> Result<Self::Value, S::Error> {
        for expected_id in self.ids {
            let Some(item) = sequence.next_element::<BulkItem>()? else {
                return Ok(());
            };
            let Some(outcome) = item.create.verify(self.index, *expected_id) else {
                return Err(de::Error::custom("bulk item disagrees with its create"));
            };
            self.items.push(outcome);
        }
        if sequence.next_element::<de::IgnoredAny>()?.is_some() {
            return Err(de::Error::custom("bulk reply contains additional items"));
        }
        Ok(())
    }
}

impl BulkReply {
    pub(super) fn decode(index: &str, ids: &[Option<&str>], bytes: &[u8]) -> Self {
        let mut items = Vec::with_capacity(ids.len());
        let mut decoder = serde_json::Deserializer::from_slice(bytes);
        let parsed = de::Deserializer::deserialize_map(
            &mut decoder,
            ReplyVisitor {
                index,
                ids,
                items: &mut items,
            },
        );
        let shape = match parsed {
            Ok(errors) => match decoder.end() {
                Ok(()) if items.len() < ids.len() => ReplyShape::Incomplete,
                Ok(())
                    if errors
                        == items
                            .iter()
                            .any(|item| matches!(item, ItemOutcome::Refused(_))) =>
                {
                    ReplyShape::Complete
                }
                Ok(()) | Err(_) => ReplyShape::Invalid,
            },
            Err(error) if error.is_eof() => ReplyShape::Incomplete,
            Err(_) => ReplyShape::Invalid,
        };
        Self { items, shape }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn created(id: &str) -> serde_json::Value {
        serde_json::json!({"create": {
            "_id": id, "_index": "readings", "status": 201, "result": "created",
            "_shards": {"total": 2, "successful": 1, "failed": 0}
        }})
    }

    #[test]
    fn a_refused_create_leaves_its_sibling_confirmed_with_replication_information() {
        let value = serde_json::json!({"errors": true, "items": [created("a"), {"create": {
            "_id": "b", "_index": "readings", "status": 409,
            "error": {"type": "version_conflict_engine_exception", "reason": "private value"}
        }}]});
        let bytes = serde_json::to_vec(&value).expect("the fixture serializes");
        let reply = BulkReply::decode("readings", &[Some("a"), Some("b")], &bytes);
        assert_eq!(reply.shape, ReplyShape::Complete);
        assert_eq!(
            reply.items[0],
            ItemOutcome::Created {
                shard_shortfall: true
            }
        );
        let ItemOutcome::Refused(failure) = &reply.items[1] else {
            panic!("the conflicting document is refused");
        };
        assert_eq!(failure.kind(), FailureKind::Rejected);
        assert_eq!(failure.code(), "version_conflict_engine_exception");
    }

    #[test]
    fn short_truncated_and_misaligned_replies_keep_the_verified_prefix() {
        let first = created("a");
        let truncated = format!(r#"{{"errors":false,"items":[{first},{{"create":{{"_id":"b""#);
        let short = serde_json::json!({"errors": false, "items": [first.clone()]});
        let misaligned =
            serde_json::json!({"errors": false, "items": [first, created("unexpected")]});
        for (bytes, shape) in [
            (truncated.into_bytes(), ReplyShape::Incomplete),
            (
                serde_json::to_vec(&short).expect("the fixture serializes"),
                ReplyShape::Incomplete,
            ),
            (
                serde_json::to_vec(&misaligned).expect("the fixture serializes"),
                ReplyShape::Invalid,
            ),
        ] {
            let reply = BulkReply::decode("readings", &[Some("a"), Some("b")], &bytes);
            assert_eq!(reply.shape, shape);
            assert_eq!(
                reply.items,
                vec![ItemOutcome::Created {
                    shard_shortfall: true
                }]
            );
        }
    }

    #[test]
    fn bolero_only_the_matching_bulk_item_prefix_can_confirm_an_upload() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let ids = [Some("one"), Some("two"), Some("three"), Some("four")];
                let valid = [
                    created("one"),
                    created("two"),
                    created("three"),
                    created("four"),
                ];
                for stop in 0..ids.len() {
                    let mut reply = valid.clone();
                    reply[stop] = created("wrong");
                    let reply =
                        serde_json::to_vec(&serde_json::json!({"errors":false,"items":reply}))
                            .expect("the fixture answer serializes");
                    let checked = BulkReply::decode("readings", &ids, &reply);
                    assert_eq!(checked.shape, ReplyShape::Invalid);
                    assert_eq!(checked.items.len(), stop);
                }
                let candidate = BulkReply::decode("readings", &ids, bytes);
                if candidate
                    .items
                    .iter()
                    .any(|item| matches!(item, ItemOutcome::Created { .. }))
                {
                    let source: serde_json::Value = match serde_json::from_slice(bytes) {
                        Ok(value) => value,
                        // A truncated reply can still have ended all or part of its item array.
                        Err(_) => return,
                    };
                    for (position, item) in candidate.items.iter().enumerate() {
                        if matches!(item, ItemOutcome::Created { .. }) {
                            assert_eq!(
                                source["items"][position]["create"]["_id"].as_str(),
                                ids[position]
                            );
                            assert_eq!(source["items"][position]["create"]["_index"], "readings");
                        }
                    }
                }
            });
    }
}
