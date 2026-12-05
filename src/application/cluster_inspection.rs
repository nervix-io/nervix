//! The inspection envelope of a fact about the whole cluster: Arrow sections of one single unit.
//!
//! Layer: edges.
//! - **Owns.** Encoding a cluster observation's Arrow batches as Row sections, the fingerprint of
//!   the cut they were read from, and the command result that carries the envelope and its text.
//! - **Depends on.** The shared Row encoder and inspection vocabulary.
//! - **Must not know.** What an observation is about, or where its facts come from.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the envelope of cluster observations")
)]

use arrow_array::RecordBatch;
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    RowSchema, SessionLimits, StateInspection, StateInspectionEntity, StateInspectionPage,
    StateInspectionResult, StateInspectionSection, StateInspectionUnit, StateRowsEncoder,
    WireEncodeError,
};
use nervix_crypto::digest::Sha256;
use nervix_models::{
    ClusterNodeIdentity, InspectionFormat, SchemaField, StateInspectionCounts,
    StateInspectionOrigin, StateInspectionStage, Unit,
};

use super::{
    command_result::{CommandResult, RenderedStateInspection},
    model_mutation::{command_error, command_ok},
};
use crate::{
    client_row::ArrowRowBatch,
    runtime_schema::{batch_payload_bytes, parse_as_type_from_arrow},
};

/// A named batch of a cluster observation.
pub(super) struct ObservedSection<'a> {
    pub(super) name: &'a str,
    pub(super) batch: &'a RecordBatch,
}

/// The page of the observation `sections`, which `origin` read at `revision`.
pub(super) fn observed_page(
    origin: ClusterNodeIdentity,
    revision: u64,
    stage: StateInspectionStage,
    sections: &[ObservedSection<'_>],
) -> Result<StateInspectionPage, Report<WireEncodeError>> {
    let mut rows = 0_u64;
    let mut bytes = 0_u64;
    let mut encoded = Vec::with_capacity(sections.len());
    for observed in sections {
        let section_rows =
            u64::try_from(observed.batch.num_rows()).assured("bounded observed rows fit u64");
        rows = rows
            .checked_add(section_rows)
            .verified("bounded observed rows fit u64");
        encoded.push(section(observed.name, observed.batch)?);
        bytes = bytes
            .checked_add(batch_payload_bytes(observed.batch))
            .verified("bounded observed sections fit the payload count");
    }
    let counts = StateInspectionCounts {
        branches: 0,
        rows,
        bytes,
    };
    let fingerprint = fingerprint(revision, &encoded);
    Ok(StateInspectionPage {
        counts,
        unit_count: 1,
        units: vec![StateInspectionUnit {
            unit: Unit::SINGLE,
            owner: origin.node_id().clone(),
            replicas: Vec::new(),
            origin: StateInspectionOrigin {
                node: origin,
                fingerprint,
                generation: revision,
                revision,
                stage,
            },
            counts,
            sections: encoded,
            wasm: None,
        }],
        continuation: None,
        wasm_binding: None,
    })
}

/// The answer that carries `inspected` about `entity`, with its text.
pub(super) fn observed_answer(
    entity: StateInspectionEntity,
    inspected: StateInspectionResult,
) -> CommandResult {
    let state = StateInspection {
        entity,
        result: inspected,
    };
    let text = match state.display_text() {
        Ok(text) => text,
        Err(error) => return command_error(format!("{error:#}")),
    };
    let mut result = if matches!(state.result, StateInspectionResult::Page(_)) {
        command_ok(text)
    } else {
        command_error(text)
    };
    result.state = Some(Box::new(RenderedStateInspection {
        inspection: state,
        format: InspectionFormat::Text,
    }));
    result
}

fn fingerprint(revision: u64, sections: &[StateInspectionSection]) -> [u8; 32] {
    let mut fingerprint = Sha256::new();
    fingerprint.update(&revision.to_le_bytes());
    for section in sections {
        fingerprint.update(
            &u64::try_from(section.name.len())
                .assured("fixed section names fit u64")
                .to_le_bytes(),
        );
        fingerprint.update(section.name.as_bytes());
        let schema =
            serde_json::to_vec(&section.schema.fields).assured("fixed schema fields serialize");
        fingerprint.update(
            &u64::try_from(schema.len())
                .assured("fixed schema fits u64")
                .to_le_bytes(),
        );
        fingerprint.update(&schema);
        for frame in &section.frames {
            fingerprint.update(
                &u64::try_from(frame.bytes().len())
                    .assured("bounded frames fit u64")
                    .to_le_bytes(),
            );
            fingerprint.update(frame.bytes());
        }
    }
    fingerprint.finish()
}

fn section(
    name: &str,
    batch: &RecordBatch,
) -> Result<StateInspectionSection, Report<WireEncodeError>> {
    let schema = RowSchema {
        fields: batch
            .schema()
            .fields()
            .iter()
            .map(|field| SchemaField {
                name: field
                    .name()
                    .parse()
                    .assured("fixed observed field names follow the name rule"),
                ty: parse_as_type_from_arrow(field.data_type())
                    .assured("a cluster observation uses shared scalar types"),
                optional: field.is_nullable(),
                sensitive: false,
            })
            .collect(),
        parametrization: None,
    };
    let columns = ArrowRowBatch::new(&schema, batch)
        .assured("the Row schema derives from these exact Arrow columns");
    let limits = SessionLimits::DEFAULT;
    let mut encoder = StateRowsEncoder::unparametrized(&limits);
    for index in 0..batch.num_rows() {
        encoder.push_row(|writer| columns.write_row(index, writer))?;
    }
    let frames = if batch.num_rows() == 0 {
        Vec::new()
    } else {
        vec![encoder.finish(&limits)?]
    };
    Ok(StateInspectionSection {
        name: name.to_string(),
        schema,
        frames,
        omitted_rows: 0,
        watermarks: None,
    })
}
