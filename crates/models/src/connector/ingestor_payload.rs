//! The immutable payload facts an ingestor entity exposes.
//!
//! Layer: vocabulary.
//! - **Owns.** Declared payload fields and their required, non-sensitive `U64` schema.
//! - **Depends on.** Typed field names and internal schema fields.
//! - **Must not know.** Connector messages, decoding, expression execution or column projection.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the payload declaration boundary above")
)]

use meticulous::ResultExt as _;

use crate::{FieldName, IngestorMetadataType, SchemaField};

/// One immutable measure of the original payload, shared by all its decoded rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestorPayloadField {
    Bytes,
    Rows,
}

impl IngestorPayloadField {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Bytes => "bytes",
            Self::Rows => "rows",
        }
    }

    pub const fn ty(self) -> IngestorMetadataType {
        IngestorMetadataType::U64
    }

    pub fn schema_field(self) -> SchemaField {
        SchemaField {
            name: FieldName::parse(self.name())
                .assured("payload field names are fixed valid field-name literals"),
            ty: self.ty().parse_as_type(),
            optional: false,
            sensitive: false,
        }
    }
}

/// How an entity's payloads reach its codec.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadArrival {
    /// Every payload reaches its codec whole, so its facts are known before its messages flow.
    Whole,
    /// A payload reaches a codec that decodes value by value as it arrives, and any other codec
    /// whole. Its size is not known while the messages of a payload read value by value flow, so
    /// `payload.bytes` is refused with such a codec.
    AsItArrives,
}

/// The payload facts an entity exposes, in the order its owner hands over their values, and how
/// its payloads reach its codec.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestorPayloadDeclaration {
    fields: &'static [IngestorPayloadField],
    arrival: PayloadArrival,
}

impl IngestorPayloadDeclaration {
    pub const BYTES: Self = Self {
        fields: &[IngestorPayloadField::Bytes],
        arrival: PayloadArrival::Whole,
    };
    pub const BATCH: Self = Self {
        fields: &[IngestorPayloadField::Bytes, IngestorPayloadField::Rows],
        arrival: PayloadArrival::Whole,
    };
    /// The byte count of a payload that a codec reading value by value takes in as it arrives.
    pub const ARRIVING_BYTES: Self = Self {
        fields: &[IngestorPayloadField::Bytes],
        arrival: PayloadArrival::AsItArrives,
    };

    pub const fn fields(self) -> &'static [IngestorPayloadField] {
        self.fields
    }

    /// How the entity's payloads reach its codec.
    pub const fn arrival(self) -> PayloadArrival {
        self.arrival
    }

    /// Whether a program may read `field` of a payload that a codec decodes, which
    /// `decodes_value_by_value` says reads value by value: a payload read as it arrives has no
    /// size while its messages flow.
    pub fn offers_with(self, field: IngestorPayloadField, decodes_value_by_value: bool) -> bool {
        match (self.arrival, field) {
            (PayloadArrival::AsItArrives, IngestorPayloadField::Bytes) => !decodes_value_by_value,
            (PayloadArrival::Whole, _)
            | (PayloadArrival::AsItArrives, IngestorPayloadField::Rows) => true,
        }
    }

    pub fn position(self, name: &str) -> Option<usize> {
        self.fields.iter().position(|field| field.name() == name)
    }

    pub fn field(self, name: &str) -> Option<IngestorPayloadField> {
        self.position(name)
            .and_then(|position| self.fields.get(position))
            .copied()
    }

    pub fn schema_fields(self) -> Vec<SchemaField> {
        self.fields
            .iter()
            .map(|field| field.schema_field())
            .collect()
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "declaration conformance checks")
)]
mod tests {
    //! Payload declaration conformance.
    //!
    //! Layer: test harness.
    //! - **Owns.** The universal byte count and the client-only batch-row declaration.
    //! - **Depends on.** Vocabulary declarations and their schema projection.
    //! - **Must not know.** Message drivers, host projection or registry state.

    use super::*;
    use crate::{ClientProducerIngestor, IngestorDeclaration, IngestorEntityKind, ParseAsType};

    #[test]
    fn every_entity_declares_required_unsigned_bytes() {
        for kind in IngestorEntityKind::all() {
            let declaration = crate::IngestorEntityCapabilities::of(kind).payload;
            assert_eq!(
                declaration.field("bytes"),
                Some(IngestorPayloadField::Bytes)
            );
            let fields = declaration.schema_fields();
            assert!(
                fields.iter().all(|field| field.ty == ParseAsType::U64
                    && !field.optional
                    && !field.sensitive)
            );
            let names = fields
                .iter()
                .map(|field| field.name.as_str())
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(names.len(), fields.len());
        }
    }

    #[test]
    fn a_payload_read_as_it_arrives_withholds_its_size_from_a_codec_reading_value_by_value() {
        let arriving = IngestorPayloadDeclaration::ARRIVING_BYTES;
        assert_eq!(arriving.arrival(), PayloadArrival::AsItArrives);
        assert!(!arriving.offers_with(IngestorPayloadField::Bytes, true));
        assert!(arriving.offers_with(IngestorPayloadField::Bytes, false));
        for whole in [
            IngestorPayloadDeclaration::BYTES,
            IngestorPayloadDeclaration::BATCH,
        ] {
            assert_eq!(whole.arrival(), PayloadArrival::Whole);
            assert!(whole.offers_with(IngestorPayloadField::Bytes, true));
        }
    }

    #[test]
    fn a_client_batch_declares_its_original_rows() {
        assert_eq!(
            ClientProducerIngestor::CAPABILITIES.payload,
            IngestorPayloadDeclaration::BATCH
        );
        assert_eq!(IngestorPayloadDeclaration::BYTES.field("rows"), None);
        assert_eq!(
            IngestorPayloadDeclaration::BATCH.field("rows"),
            Some(IngestorPayloadField::Rows)
        );
    }
}
